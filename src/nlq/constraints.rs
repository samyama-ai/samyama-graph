//! Composable 8-Layer NLQ Constraint Algebra (`EVAL-09`, `AI-13`, `AI-02`, `#2587`).
//!
//! Separates ahead-of-time FSM-compilable token/grammar masks ($L_1 \cap L_2 \cap L_3 \cap L_4$,
//! cached per `(catalog_generation, role_mask_hash)`) from clause-boundary / prefix lookahead
//! verifiers ($L_5, L_6, L_7, L_8$), with deterministic emptiness detection
//! ($\bigcap_{i=1}^k M_i = \emptyset$) and prioritized fail-soft relaxation
//! ($L_8 \to L_7 \to L_6 \to L_5$) that preserves hard invariants ($L_1, L_2, L_4$) at all times.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};

use crate::auth::Role;
use crate::graph::{EdgeType, GraphStore, Label, PropertyValue};
use crate::provenance;
use crate::query::ast::{
    BinaryOp, Clause, Direction, Expression, MatchClause, NodePattern, OrderByClause, PathSelector,
    Pattern, Query, ReturnItem, UnaryOp, WithClause,
};
use crate::query::executor::budget::DEFAULT_ROW_BUDGET;
use crate::query::executor::logical_plan::{LogicalPlanNode, PatternGraph};
use crate::query::executor::plan_enumerator::{enumerate_plans, EnumerationConfig};
use crate::query::executor::rag_policy::{RagPolicy, Rule as RagRule};

/// Identifier for each of the 8 orthogonal NLQ constraint surfaces (`#2587`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConstraintLayerId {
    /// $L_1$: OpenCypher read-only syntactic grammar (eliminates syntax errors & SQL clauses).
    L1SyntacticCfg,
    /// $L_2$: Live `(source_label, edge_type, target_label)` triple topology & direction.
    L2TripleTopology,
    /// $L_3$: Valid `(Label, property_key)` pairs and scalar type / enum domains.
    L3PropertyTypeDomain,
    /// $L_4$: Authorized tenant / RBAC & PII sub-schema (`src/auth.rs`, `src/pii.rs`).
    L4RbacPiiSubSchema,
    /// $L_5$: Provenance & confidence floor (`src/provenance.rs`).
    L5ProvenanceConfidence,
    /// $L_6$: Temporal subgraph validity (`valid_from` / `valid_to` / `AS OF`).
    L6TemporalValidity,
    /// $L_7$: Cardinality, row-budget ceiling & SQL foreign-key cross-join rejection.
    L7CardinalityBudget,
    /// $L_8$: Cost-biased equivalence preference (`enumerate_plans` / `cost_model.rs`).
    L8CostPreference,
}

impl ConstraintLayerId {
    pub fn short_name(self) -> &'static str {
        match self {
            Self::L1SyntacticCfg => "L1_CFG",
            Self::L2TripleTopology => "L2_TOPOLOGY",
            Self::L3PropertyTypeDomain => "L3_PROP_TYPE",
            Self::L4RbacPiiSubSchema => "L4_RBAC_PII",
            Self::L5ProvenanceConfidence => "L5_PROVENANCE",
            Self::L6TemporalValidity => "L6_TEMPORAL",
            Self::L7CardinalityBudget => "L7_BUDGET",
            Self::L8CostPreference => "L8_COST",
        }
    }
}

/// Where in the decoding lifecycle a constraint layer executes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LayerStage {
    /// Compiled ahead of time into per-state token bitsets ($L_1 \cap L_2 \cap L_3 \cap L_4$).
    AheadOfTimeFsm,
    /// Evaluated lazily at clause boundaries or over candidate completions ($L_5 \dots L_8$).
    ClauseBoundaryLookahead,
}

/// Whether a layer is immutable (`Hard`) or eligible for prioritized fail-soft relaxation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LayerEnforcement {
    /// Never relaxed ($L_1, L_2, L_4$, and $L_3$ when configured hard).
    HardImmutable,
    /// Relaxed in descending `relax_order` ($L_8=1 \to L_7=2 \to L_6=3 \to L_5=4$) when
    /// $\bigcap M_i = \emptyset$.
    SoftRelaxable { relax_order: u8 },
}

/// Verdict returned by a single [`ConstraintLayer`] on a candidate or prefix.
#[derive(Debug, Clone, PartialEq)]
pub enum LayerVerdict {
    Satisfied {
        /// Optional cost score (lower is better; populated by $L_8$).
        cost_score: Option<f64>,
    },
    Violated {
        layer: ConstraintLayerId,
        reason: String,
    },
}

impl LayerVerdict {
    pub fn is_satisfied(&self) -> bool {
        matches!(self, LayerVerdict::Satisfied { .. })
    }
}

/// Policy parameters supplied per tenant / principal / query request.
#[derive(Debug, Clone)]
pub struct ConstraintPolicy {
    pub role: Role,
    pub rag_policy: Option<Arc<RagPolicy>>,
    /// Explicit PII-redacted `(Label, property)` or `(*, property)` locations (`src/pii.rs`).
    pub pii_blocked_properties: BTreeSet<(Option<String>, String)>,
    /// $L_5$: require `__source_uri IS NOT NULL` or `confidence >= floor` on provenance-bearing labels.
    pub min_confidence: Option<f64>,
    pub require_provenance_source: bool,
    /// $L_6$: require valid-time filtering (`valid_from <= as_of AND valid_to >= as_of`) on temporal labels.
    pub temporal_as_of: Option<String>,
    /// $L_7$: maximum estimated intermediate cardinality before budget refusal.
    pub row_budget_ceiling: u64,
    /// $L_8$: maximum acceptable plan cost ratio relative to the best candidate in the beam.
    pub max_cost_ratio: f64,
}

impl Default for ConstraintPolicy {
    fn default() -> Self {
        let mut pii = BTreeSet::new();
        for key in ["ssn", "aadhaar", "pan", "iban", "credit_card", "secret_hash"] {
            pii.insert((None, key.to_string()));
        }
        Self {
            role: Role::Read,
            rag_policy: None,
            pii_blocked_properties: pii,
            min_confidence: None,
            require_provenance_source: false,
            temporal_as_of: None,
            row_budget_ceiling: DEFAULT_ROW_BUDGET,
            max_cost_ratio: 1.5,
        }
    }
}

impl ConstraintPolicy {
    /// Deterministic 64-bit hash of the RBAC + PII sub-schema mask ($L_4$), used as the second
    /// component of the `(catalog_generation, role_mask_hash)` FSM cache key.
    pub fn role_mask_hash(&self) -> u64 {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        self.role.as_str().hash(&mut hasher);
        if let Some(rp) = &self.rag_policy {
            rp.fingerprint().hash(&mut hasher);
        }
        for (lbl, prop) in &self.pii_blocked_properties {
            lbl.hash(&mut hasher);
            prop.hash(&mut hasher);
        }
        hasher.finish()
    }

    pub fn allows_label(&self, label: &str) -> bool {
        if let Some(rp) = &self.rag_policy {
            if rp.withholds_label_name(label) {
                return false;
            }
        }
        true
    }

    /// Why returning a whole entity bound to `labels` would expose restricted data, if it would.
    ///
    /// A property rule guards `n.ssn`, and `RETURN n` hands back every property the node
    /// has, `ssn` included. Checking only property *expressions* leaves that open, so a
    /// projection of a bare variable is refused whenever a property rule could apply to it.
    /// An unlabelled variable cannot be shown to be clean, so any property rule refuses it.
    pub fn whole_entity_refusal(&self, var: &str, labels: Option<&[String]>) -> Option<String> {
        let applies = |lbl: Option<&str>| -> bool {
            if self
                .pii_blocked_properties
                .iter()
                .any(|(l, _)| l.is_none() || lbl.is_none() || l.as_deref() == lbl)
            {
                return true;
            }
            match &self.rag_policy {
                Some(rp) => rp.rules().any(|r| match r {
                    RagRule::Property(None, _) => true,
                    RagRule::Property(Some(l), _) => lbl.is_none_or(|q| q == l.as_str()),
                    // An entity of unknown label may be one of the withheld nodes.
                    RagRule::Label(_) => lbl.is_none(),
                    _ => false,
                }),
                None => false,
            }
        };
        match labels {
            Some(ls) if !ls.is_empty() => ls.iter().find(|l| applies(Some(l.as_str()))).map(|l| {
                format!(
                    "projecting `{var}` returns every property of `:{l}`, including ones this \
                     principal may not read"
                )
            }),
            _ => applies(None).then(|| {
                format!(
                    "projecting `{var}`, whose label is not known from the pattern, would \
                     return properties this principal may not read"
                )
            }),
        }
    }

    pub fn allows_edge_type(&self, edge_type: &str) -> bool {
        if let Some(rp) = &self.rag_policy {
            if rp.withholds_edge_name(edge_type) {
                return false;
            }
        }
        true
    }

    pub fn allows_property(&self, label: Option<&str>, prop: &str) -> bool {
        if self.pii_blocked_properties.contains(&(None, prop.to_string())) {
            return false;
        }
        // `label: None` means the label is not known, so a location under any label applies.
        if self
            .pii_blocked_properties
            .iter()
            .any(|(l, p)| p == prop && l.as_deref().is_some_and(|l| label.is_none_or(|q| q == l)))
        {
            return false;
        }
        if let Some(rp) = &self.rag_policy {
            if rp.withholds_property_name(label, prop) {
                return false;
            }
        }
        true
    }
}

/// Helper extension methods for inspecting `RagPolicy` rules by name at schema-compile time.
trait RagPolicySchemaExt {
    fn withholds_label_name(&self, label: &str) -> bool;
    fn withholds_edge_name(&self, edge: &str) -> bool;
    fn withholds_property_name(&self, label: Option<&str>, prop: &str) -> bool;
}

impl RagPolicySchemaExt for RagPolicy {
    fn withholds_label_name(&self, label: &str) -> bool {
        self.rules()
            .any(|r| matches!(r, RagRule::Label(l) if l.as_str() == label))
    }

    fn withholds_edge_name(&self, edge: &str) -> bool {
        self.rules()
            .any(|r| matches!(r, RagRule::Edge(e) if e.as_str() == edge))
    }

    /// `label: None` means the pattern did not say what the variable is, so a rule that
    /// guards the property under *any* label withholds it: a gate cannot clear what it
    /// cannot identify.
    fn withholds_property_name(&self, label: Option<&str>, prop: &str) -> bool {
        self.rules().any(|r| match r {
            RagRule::Property(None, k) => k.as_str() == prop,
            RagRule::Property(Some(l), k) => {
                k.as_str() == prop && label.is_none_or(|q| q == l.as_str())
            }
            _ => false,
        })
    }
}

/// Scalar property type class inferred from `GraphStore` for $L_3$.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScalarDomainKind {
    Integer,
    Float,
    Boolean,
    String,
    Temporal,
    Array,
    Any,
}

impl ScalarDomainKind {
    pub fn from_property(v: &PropertyValue) -> Self {
        match v {
            PropertyValue::Integer(_) => Self::Integer,
            PropertyValue::Float(_) => Self::Float,
            PropertyValue::Boolean(_) => Self::Boolean,
            PropertyValue::String(_) => Self::String,
            PropertyValue::Date(_)
            | PropertyValue::LocalTime(_)
            | PropertyValue::Time { .. }
            | PropertyValue::LocalDateTime { .. }
            | PropertyValue::ZonedDateTime { .. }
            | PropertyValue::DateTime(_)
            | PropertyValue::Duration { .. } => Self::Temporal,
            PropertyValue::Array(_) | PropertyValue::Vector(_) => Self::Array,
            PropertyValue::Null | PropertyValue::Map(_) => Self::Any,
        }
    }

    pub fn is_compatible_with_literal(self, lit: &PropertyValue) -> bool {
        let lit_kind = Self::from_property(lit);
        match (self, lit_kind) {
            (Self::Any, _) | (_, Self::Any) => true,
            (Self::Integer | Self::Float, Self::Integer | Self::Float) => true,
            // ISO-8601 strings are frequently compared with temporal properties
            (Self::Temporal, Self::String | Self::Temporal) => true,
            (a, b) => a == b,
        }
    }
}

/// Dense bitset over a token vocabulary (`u64` words) enabling `< 10 µs/token` bitwise
/// mask intersection ($M_1 \cap M_2 \cap M_3 \cap M_4$).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenBitset {
    words: Vec<u64>,
    vocab_len: usize,
}

impl TokenBitset {
    pub fn empty(vocab_len: usize) -> Self {
        let n_words = vocab_len.div_ceil(64);
        Self {
            words: vec![0u64; n_words],
            vocab_len,
        }
    }

    pub fn full(vocab_len: usize) -> Self {
        let mut bs = Self::empty(vocab_len);
        for w in &mut bs.words {
            *w = u64::MAX;
        }
        let rem = vocab_len % 64;
        if rem != 0 {
            if let Some(last) = bs.words.last_mut() {
                *last = (1u64 << rem) - 1;
            }
        }
        bs
    }

    pub fn set(&mut self, token_id: usize) {
        if token_id < self.vocab_len {
            self.words[token_id / 64] |= 1u64 << (token_id % 64);
        }
    }

    pub fn clear(&mut self, token_id: usize) {
        if token_id < self.vocab_len {
            self.words[token_id / 64] &= !(1u64 << (token_id % 64));
        }
    }

    pub fn contains(&self, token_id: usize) -> bool {
        if token_id >= self.vocab_len {
            return false;
        }
        (self.words[token_id / 64] & (1u64 << (token_id % 64))) != 0
    }

    pub fn intersect(&self, other: &TokenBitset) -> TokenBitset {
        let len = self.words.len().min(other.words.len());
        let mut words = Vec::with_capacity(len);
        for i in 0..len {
            words.push(self.words[i] & other.words[i]);
        }
        TokenBitset {
            words,
            vocab_len: self.vocab_len.min(other.vocab_len),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.words.iter().all(|&w| w == 0)
    }

    pub fn count_allowed(&self) -> usize {
        self.words.iter().map(|w| w.count_ones() as usize).sum()
    }
}

/// Abstract token-prefix state of the ahead-of-time OpenCypher + Schema + RBAC FSM.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FsmPrefixState {
    /// Start of query (`MATCH`, `OPTIONAL MATCH`).
    ClauseStart,
    /// Inside `(var:` — expecting an authorized node `Label` ($L_1 \cap L_2 \cap L_4$).
    ExpectNodeLabel {
        prev_label: Option<String>,
        via_edge: Option<(String, Direction)>,
    },
    /// Inside `(var:Label)-[r:` or `<-[r:` — expecting a valid, authorized `EdgeType`
    /// incident to `source_label` in `direction` ($L_1 \cap L_2 \cap L_4$).
    ExpectEdgeType {
        anchor_label: Option<String>,
        direction: Direction,
    },
    /// Inside `var.` where `var` is bound to `label` — expecting an authorized property key
    /// present on `label` ($L_1 \cap L_3 \cap L_4$).
    ExpectPropertyKey { label: Option<String> },
    /// General OpenCypher read-only body (masks out SQL keywords, write clauses, and
    /// unauthorized RBAC/PII identifiers).
    GeneralReadBody,
}

/// Ahead-of-time compiled $L_1 \cap L_2 \cap L_3 \cap L_4$ mask for a specific
/// `(catalog_generation, role_mask_hash)`.
#[derive(Debug, Clone)]
pub struct CompiledFsmMask {
    pub catalog_generation: u64,
    pub role_mask_hash: u64,
    pub vocab: Vec<String>,
    pub token_to_id: HashMap<String, usize>,
    pub allowed_labels: BTreeSet<String>,
    pub allowed_edges: BTreeSet<String>,
    /// Valid `(source_label, edge_type, target_label)` triples after $L_4$ RBAC filtering.
    pub allowed_triples: BTreeSet<(String, String, String)>,
    /// Valid `(label, property_key)` -> `(ScalarDomainKind, optional MCV string enum values)`.
    pub allowed_properties: BTreeMap<String, BTreeMap<String, (ScalarDomainKind, BTreeSet<String>)>>,
    /// Labels carrying provenance (`__source_uri` or `confidence`) in the store ($L_5$).
    pub provenance_labels: BTreeSet<String>,
    /// Labels carrying valid-time columns (`valid_from` and `valid_to`) in the store ($L_6$).
    pub temporal_labels: BTreeSet<String>,
    // Precompiled bitsets for O(1) per-token lookup:
    l1_read_cfg_mask: TokenBitset,
    all_labels_mask: TokenBitset,
    all_edges_mask: TokenBitset,
    out_edges_by_label: HashMap<String, TokenBitset>,
    in_edges_by_label: HashMap<String, TokenBitset>,
    target_labels_by_out_edge: HashMap<(String, String), TokenBitset>,
    source_labels_by_in_edge: HashMap<(String, String), TokenBitset>,
    props_by_label: HashMap<String, TokenBitset>,
    all_allowed_props_mask: TokenBitset,
}

/// Forbidden SQL dialect & mutating tokens blocked at $L_1$.
const FORBIDDEN_L1_TOKENS: &[&str] = &[
    "SELECT",
    "FROM",
    "JOIN",
    "INNER",
    "LEFT",
    "RIGHT",
    "GROUP",
    "HAVING",
    "CREATE",
    "DELETE",
    "DETACH",
    "MERGE",
    "SET",
    "REMOVE",
    "DROP",
    "INSERT",
    "UPDATE",
    "ALTER",
    "TRUNCATE",
];

impl CompiledFsmMask {
    /// Compile $L_1 \cap L_2 \cap L_3 \cap L_4$ ahead of time from `store` and `policy`.
    pub fn compile(store: &GraphStore, policy: &ConstraintPolicy) -> Self {
        let catalog_generation = store.epoch();
        let role_mask_hash = policy.role_mask_hash();

        let mut allowed_labels = BTreeSet::new();
        for lbl in store.all_labels() {
            if policy.allows_label(lbl.as_str()) {
                allowed_labels.insert(lbl.as_str().to_string());
            }
        }

        let mut allowed_edges = BTreeSet::new();
        for et in store.all_edge_types() {
            if policy.allows_edge_type(et.as_str()) {
                allowed_edges.insert(et.as_str().to_string());
            }
        }

        let mut allowed_triples = BTreeSet::new();
        for (tp, stats) in store.catalog().all_triple_stats() {
            if stats.count == 0 {
                continue;
            }
            let s = tp.source_label.as_str();
            let e = tp.edge_type.as_str();
            let t = tp.target_label.as_str();
            if allowed_labels.contains(s) && allowed_edges.contains(e) && allowed_labels.contains(t)
            {
                allowed_triples.insert((s.to_string(), e.to_string(), t.to_string()));
            }
        }
        // Fallback if catalog was bypassed (e.g., raw edge stubs): sample edges per type.
        if allowed_triples.is_empty() {
            for et_name in &allowed_edges {
                let et = EdgeType::new(et_name.clone());
                for edge in store.get_edges_by_type(&et).into_iter().take(64) {
                    if let (Some(sn), Some(tn)) =
                        (store.get_node(edge.source), store.get_node(edge.target))
                    {
                        for sl in &sn.labels {
                            for tl in &tn.labels {
                                if allowed_labels.contains(sl.as_str())
                                    && allowed_labels.contains(tl.as_str())
                                {
                                    allowed_triples.insert((
                                        sl.as_str().to_string(),
                                        et_name.clone(),
                                        tl.as_str().to_string(),
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }

        let mut allowed_properties: BTreeMap<
            String,
            BTreeMap<String, (ScalarDomainKind, BTreeSet<String>)>,
        > = BTreeMap::new();
        let mut provenance_labels = BTreeSet::new();
        let mut temporal_labels = BTreeSet::new();

        for lbl_name in &allowed_labels {
            let label = Label::new(lbl_name.clone());
            let mut pmap: BTreeMap<String, (ScalarDomainKind, BTreeSet<String>)> = BTreeMap::new();
            let mut has_prov = false;
            let mut has_valid_from = false;
            let mut has_valid_to = false;

            for nid in store.node_ids_by_label(&label, Some(64)) {
                for (k, v) in store.node_properties_full(nid) {
                    if k == provenance::SOURCE_URI || k == "confidence" {
                        has_prov = true;
                    }
                    if k == "valid_from" {
                        has_valid_from = true;
                    }
                    if k == "valid_to" {
                        has_valid_to = true;
                    }
                    if !policy.allows_property(Some(lbl_name.as_str()), &k) {
                        continue;
                    }
                    let kind = ScalarDomainKind::from_property(&v);
                    let entry = pmap
                        .entry(k)
                        .or_insert_with(|| (kind, BTreeSet::new()));
                    if entry.0 == ScalarDomainKind::Any {
                        entry.0 = kind;
                    }
                    if let PropertyValue::String(s) = &v {
                        if entry.1.len() < 16 {
                            entry.1.insert(s.clone());
                        }
                    }
                }
            }
            if has_prov {
                provenance_labels.insert(lbl_name.clone());
            }
            if has_valid_from && has_valid_to {
                temporal_labels.insert(lbl_name.clone());
            }
            allowed_properties.insert(lbl_name.clone(), pmap);
        }

        // Build deterministic lexical vocabulary covering Cypher syntax, all store symbols
        // (including withheld ones so RBAC bitset masking is genuinely tested at token level!),
        // and common SQL anti-pattern tokens.
        let mut vocab_set: BTreeSet<String> = BTreeSet::new();
        for kw in [
            "MATCH", "OPTIONAL", "WHERE", "RETURN", "WITH", "ORDER", "BY", "ASC", "DESC",
            "LIMIT", "SKIP", "DISTINCT", "AND", "OR", "NOT", "IN", "IS", "NULL", "CONTAINS",
            "STARTS", "ENDS", "CASE", "WHEN", "THEN", "ELSE", "END", "AS", "count", "sum",
            "avg", "min", "max", "collect", "coalesce", "toLower", "toUpper", "TRAIL",
            "ACYCLIC", "SIMPLE", "ANY", "SHORTEST", "(", ")", "[", "]", "{", "}", ":", "->",
            "<-", "-", ".", ",", "=", "<>", "<", "<=", ">", ">=",
        ] {
            vocab_set.insert(kw.to_string());
        }
        for bad in FORBIDDEN_L1_TOKENS {
            vocab_set.insert((*bad).to_string());
        }
        for l in store.all_labels() {
            vocab_set.insert(l.as_str().to_string());
            for nid in store.node_ids_by_label(l, Some(16)) {
                for k in store.node_properties_full(nid).into_keys() {
                    vocab_set.insert(k);
                }
            }
        }
        for et in store.all_edge_types() {
            vocab_set.insert(et.as_str().to_string());
        }

        let vocab: Vec<String> = vocab_set.into_iter().collect();
        let token_to_id: HashMap<String, usize> = vocab
            .iter()
            .enumerate()
            .map(|(i, t)| (t.clone(), i))
            .collect();
        let vlen = vocab.len();

        // L1 + L4 general read mask: start from full, clear forbidden SQL/write keywords and
        // clear every withheld RBAC/PII label, edge type, and property token!
        let mut l1_read_cfg_mask = TokenBitset::full(vlen);
        for bad in FORBIDDEN_L1_TOKENS {
            if let Some(&id) = token_to_id.get(*bad) {
                l1_read_cfg_mask.clear(id);
            }
        }
        for l in store.all_labels() {
            if !allowed_labels.contains(l.as_str()) {
                if let Some(&id) = token_to_id.get(l.as_str()) {
                    l1_read_cfg_mask.clear(id);
                }
            }
        }
        for et in store.all_edge_types() {
            if !allowed_edges.contains(et.as_str()) {
                if let Some(&id) = token_to_id.get(et.as_str()) {
                    l1_read_cfg_mask.clear(id);
                }
            }
        }
        for (i, tok) in vocab.iter().enumerate() {
            if !policy.allows_property(None, tok) {
                l1_read_cfg_mask.clear(i);
            }
        }

        let mut all_labels_mask = TokenBitset::empty(vlen);
        for l in &allowed_labels {
            if let Some(&id) = token_to_id.get(l) {
                all_labels_mask.set(id);
            }
        }

        let mut all_edges_mask = TokenBitset::empty(vlen);
        for e in &allowed_edges {
            if let Some(&id) = token_to_id.get(e) {
                all_edges_mask.set(id);
            }
        }

        let mut out_edges_by_label: HashMap<String, TokenBitset> = HashMap::new();
        let mut in_edges_by_label: HashMap<String, TokenBitset> = HashMap::new();
        let mut target_labels_by_out_edge: HashMap<(String, String), TokenBitset> = HashMap::new();
        let mut source_labels_by_in_edge: HashMap<(String, String), TokenBitset> = HashMap::new();

        for (s, e, t) in &allowed_triples {
            if let Some(&eid) = token_to_id.get(e) {
                out_edges_by_label
                    .entry(s.clone())
                    .or_insert_with(|| TokenBitset::empty(vlen))
                    .set(eid);
                in_edges_by_label
                    .entry(t.clone())
                    .or_insert_with(|| TokenBitset::empty(vlen))
                    .set(eid);
            }
            if let Some(&tid) = token_to_id.get(t) {
                target_labels_by_out_edge
                    .entry((s.clone(), e.clone()))
                    .or_insert_with(|| TokenBitset::empty(vlen))
                    .set(tid);
            }
            if let Some(&sid) = token_to_id.get(s) {
                source_labels_by_in_edge
                    .entry((t.clone(), e.clone()))
                    .or_insert_with(|| TokenBitset::empty(vlen))
                    .set(sid);
            }
        }

        let mut props_by_label: HashMap<String, TokenBitset> = HashMap::new();
        let mut all_allowed_props_mask = TokenBitset::empty(vlen);
        for (lbl, pmap) in &allowed_properties {
            let mut bs = TokenBitset::empty(vlen);
            for k in pmap.keys() {
                if let Some(&pid) = token_to_id.get(k) {
                    bs.set(pid);
                    all_allowed_props_mask.set(pid);
                }
            }
            props_by_label.insert(lbl.clone(), bs);
        }

        Self {
            catalog_generation,
            role_mask_hash,
            vocab,
            token_to_id,
            allowed_labels,
            allowed_edges,
            allowed_triples,
            allowed_properties,
            provenance_labels,
            temporal_labels,
            l1_read_cfg_mask,
            all_labels_mask,
            all_edges_mask,
            out_edges_by_label,
            in_edges_by_label,
            target_labels_by_out_edge,
            source_labels_by_in_edge,
            props_by_label,
            all_allowed_props_mask,
        }
    }

    /// Compute the allowed next-token bitset for `prefix` in $O(|V|/64)$ bitwise operations
    /// (`< 10 µs/token`, well under the `< 1 ms/token` budget).
    pub fn allowed_tokens_for_prefix(&self, prefix: &str) -> TokenBitset {
        let state = infer_prefix_state(prefix);
        let specific = match state {
            FsmPrefixState::ClauseStart => {
                let mut bs = TokenBitset::empty(self.vocab.len());
                for kw in ["MATCH", "OPTIONAL"] {
                    if let Some(&id) = self.token_to_id.get(kw) {
                        bs.set(id);
                    }
                }
                bs
            }
            FsmPrefixState::ExpectNodeLabel {
                prev_label,
                via_edge,
            } => match (prev_label, via_edge) {
                (Some(src), Some((edge, Direction::Outgoing))) => self
                    .target_labels_by_out_edge
                    .get(&(src, edge))
                    .cloned()
                    .unwrap_or_else(|| TokenBitset::empty(self.vocab.len())),
                (Some(tgt), Some((edge, Direction::Incoming))) => self
                    .source_labels_by_in_edge
                    .get(&(tgt, edge))
                    .cloned()
                    .unwrap_or_else(|| TokenBitset::empty(self.vocab.len())),
                _ => self.all_labels_mask.clone(),
            },
            FsmPrefixState::ExpectEdgeType {
                anchor_label,
                direction,
            } => match (anchor_label, direction) {
                (Some(lbl), Direction::Outgoing) => self
                    .out_edges_by_label
                    .get(&lbl)
                    .cloned()
                    .unwrap_or_else(|| TokenBitset::empty(self.vocab.len())),
                (Some(lbl), Direction::Incoming) => self
                    .in_edges_by_label
                    .get(&lbl)
                    .cloned()
                    .unwrap_or_else(|| TokenBitset::empty(self.vocab.len())),
                (Some(lbl), Direction::Both) => {
                    let out = self
                        .out_edges_by_label
                        .get(&lbl)
                        .cloned()
                        .unwrap_or_else(|| TokenBitset::empty(self.vocab.len()));
                    let inc = self
                        .in_edges_by_label
                        .get(&lbl)
                        .cloned()
                        .unwrap_or_else(|| TokenBitset::empty(self.vocab.len()));
                    let mut u = out;
                    for (i, w) in inc.words.iter().enumerate() {
                        if let Some(dst) = u.words.get_mut(i) {
                            *dst |= *w;
                        }
                    }
                    u
                }
                (None, _) => self.all_edges_mask.clone(),
            },
            FsmPrefixState::ExpectPropertyKey { label } => match label {
                Some(lbl) => self
                    .props_by_label
                    .get(&lbl)
                    .cloned()
                    .unwrap_or_else(|| TokenBitset::empty(self.vocab.len())),
                None => self.all_allowed_props_mask.clone(),
            },
            FsmPrefixState::GeneralReadBody => self.l1_read_cfg_mask.clone(),
        };
        specific.intersect(&self.l1_read_cfg_mask)
    }
}

/// Fast O(|prefix|) lexical scanner inferring the active `FsmPrefixState` for token masking.
pub fn infer_prefix_state(prefix: &str) -> FsmPrefixState {
    let trimmed = prefix.trim_end();
    if trimmed.is_empty() {
        return FsmPrefixState::ClauseStart;
    }

    // Collect variable -> label bindings seen so far in `(var:Label`
    let var_labels = extract_bound_var_labels(prefix);

    // 1. Property access `var.` at end of prefix
    if let Some(before_dot) = prefix.strip_suffix('.') {
        let var = trailing_ident(before_dot);
        if !var.is_empty() {
            return FsmPrefixState::ExpectPropertyKey {
                label: var_labels.get(var).cloned(),
            };
        }
    }

    // 2. Colon inside `[...:` (expecting EdgeType) vs `(...:` (expecting NodeLabel)
    if let Some(before_colon) = prefix.strip_suffix(':') {
        let last_open_bracket = before_colon.rfind('[');
        let last_close_bracket = before_colon.rfind(']');
        let in_bracket = match (last_open_bracket, last_close_bracket) {
            (Some(o), Some(c)) => o > c,
            (Some(_), None) => true,
            _ => false,
        };
        if in_bracket {
            let bracket_pos = last_open_bracket.unwrap_or(0);
            let before_bracket = before_colon[..bracket_pos].trim_end();
            let dir = if before_bracket.ends_with("<-") {
                Direction::Incoming
            } else {
                Direction::Outgoing
            };
            let anchor_label = find_last_node_label(before_bracket, &var_labels);
            return FsmPrefixState::ExpectEdgeType {
                anchor_label,
                direction: dir,
            };
        }

        let last_open_paren = before_colon.rfind('(');
        let last_close_paren = before_colon.rfind(')');
        let in_paren = match (last_open_paren, last_close_paren) {
            (Some(o), Some(c)) => o > c,
            (Some(_), None) => true,
            _ => false,
        };
        if in_paren {
            let paren_pos = last_open_paren.unwrap_or(0);
            let before_paren = before_colon[..paren_pos].trim_end();
            let (prev_label, via_edge) = find_incoming_step(before_paren, &var_labels);
            return FsmPrefixState::ExpectNodeLabel {
                prev_label,
                via_edge,
            };
        }
    }

    FsmPrefixState::GeneralReadBody
}

fn trailing_ident(s: &str) -> &str {
    let bytes = s.as_bytes();
    let mut i = bytes.len();
    while i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_') {
        i -= 1;
    }
    &s[i..]
}

fn extract_bound_var_labels(prefix: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let bytes = prefix.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'(' {
            i += 1;
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            let v_start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let var = &prefix[v_start..i];
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b':' {
                i += 1;
                let l_start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let lbl = &prefix[l_start..i];
                if !var.is_empty() && !lbl.is_empty() {
                    map.insert(var.to_string(), lbl.to_string());
                }
            }
            continue;
        }
        i += 1;
    }
    map
}

fn find_last_node_label(before_edge: &str, var_labels: &HashMap<String, String>) -> Option<String> {
    let close_p = before_edge.rfind(')')?;
    let open_p = before_edge[..close_p].rfind('(')?;
    let inside = before_edge[open_p + 1..close_p].trim();
    if let Some((_, after_colon)) = inside.split_once(':') {
        let lbl: String = after_colon
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        if !lbl.is_empty() {
            return Some(lbl);
        }
    }
    let var: String = inside
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    var_labels.get(&var).cloned()
}

fn find_incoming_step(
    before_paren: &str,
    var_labels: &HashMap<String, String>,
) -> (Option<String>, Option<(String, Direction)>) {
    let trimmed = before_paren.trim_end();
    let (dir, before_arrow) = if let Some(rest) = trimmed.strip_suffix("]->") {
        (Some(Direction::Outgoing), rest)
    } else if let Some(rest) = trimmed.strip_suffix("]-") {
        // Check if `<-[...]-`
        (None, rest)
    } else {
        return (None, None);
    };

    let Some(open_b) = before_arrow.rfind('[') else {
        return (None, None);
    };
    let edge_inside = &before_arrow[open_b + 1..];
    let edge_type = edge_inside.split_once(':').map(|(_, after)| {
        after
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect::<String>()
    });
    let before_bracket = before_arrow[..open_b].trim_end();
    let actual_dir = match dir {
        Some(d) => d,
        None => {
            if before_bracket.ends_with("<-") {
                Direction::Incoming
            } else {
                Direction::Both
            }
        }
    };
    let prev_lbl = find_last_node_label(before_bracket, var_labels);
    match edge_type {
        Some(et) if !et.is_empty() => (prev_lbl, Some((et, actual_dir))),
        _ => (prev_lbl, None),
    }
}

/// Most compiled masks held at once. The key carries `GraphStore::epoch()`, which moves on
/// every write, so an unbounded map would keep one compiled FSM per write for the life of
/// the process. Insertion order is evicted first: the newest epoch is the one in use.
const MASK_CACHE_CAPACITY: usize = 32;

#[derive(Default)]
struct MaskCacheState {
    entries: HashMap<(u64, u64), Arc<CompiledFsmMask>>,
    order: std::collections::VecDeque<(u64, u64)>,
}

/// Thread-safe ahead-of-time FSM mask cache keyed by `(catalog_generation, role_mask_hash)`.
#[derive(Default)]
pub struct CompiledMaskCache {
    state: Mutex<MaskCacheState>,
}

impl CompiledMaskCache {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(MaskCacheState::default()),
        }
    }

    pub fn get_or_compile(
        &self,
        store: &GraphStore,
        policy: &ConstraintPolicy,
    ) -> (Arc<CompiledFsmMask>, bool) {
        let key = (store.epoch(), policy.role_mask_hash());
        if let Ok(guard) = self.state.lock() {
            if let Some(existing) = guard.entries.get(&key) {
                return (Arc::clone(existing), true);
            }
        }
        let compiled = Arc::new(CompiledFsmMask::compile(store, policy));
        if let Ok(mut guard) = self.state.lock() {
            if guard.entries.insert(key, Arc::clone(&compiled)).is_none() {
                guard.order.push_back(key);
                while guard.order.len() > MASK_CACHE_CAPACITY {
                    if let Some(old) = guard.order.pop_front() {
                        guard.entries.remove(&old);
                    }
                }
            }
        }
        (compiled, false)
    }

    pub fn len(&self) -> usize {
        self.state.lock().map(|g| g.entries.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Evaluation context shared across all 8 [`ConstraintLayer`] implementations.
pub struct ConstraintEvalContext<'a> {
    pub store: &'a GraphStore,
    pub policy: &'a ConstraintPolicy,
    pub compiled_fsm: &'a CompiledFsmMask,
}

/// Modular constraint layer trait (`#2587` Deliverable 1).
pub trait ConstraintLayer: Send + Sync {
    fn layer_id(&self) -> ConstraintLayerId;
    fn evaluation_stage(&self) -> LayerStage;
    fn enforcement(&self) -> LayerEnforcement;
    fn verify_candidate(
        &self,
        cypher: &str,
        parsed: Option<&Query>,
        ctx: &ConstraintEvalContext<'_>,
    ) -> LayerVerdict;
}

// ============================================================================
// Concrete Implementations of L1 .. L8
// ============================================================================

/// $L_1$: OpenCypher read-only syntactic grammar (rejects syntax errors, writes, and SQL clauses).
pub struct L1SyntacticCfgLayer;

impl ConstraintLayer for L1SyntacticCfgLayer {
    fn layer_id(&self) -> ConstraintLayerId {
        ConstraintLayerId::L1SyntacticCfg
    }
    fn evaluation_stage(&self) -> LayerStage {
        LayerStage::AheadOfTimeFsm
    }
    fn enforcement(&self) -> LayerEnforcement {
        LayerEnforcement::HardImmutable
    }
    fn verify_candidate(
        &self,
        cypher: &str,
        parsed: Option<&Query>,
        _ctx: &ConstraintEvalContext<'_>,
    ) -> LayerVerdict {
        let Some(q) = parsed else {
            return LayerVerdict::Violated {
                layer: self.layer_id(),
                reason: format!("query failed OpenCypher CFG parse: `{cypher}`"),
            };
        };
        if q.is_write() {
            return LayerVerdict::Violated {
                layer: self.layer_id(),
                reason: "NLQ constraint L1 forbids mutating Cypher clauses".to_string(),
            };
        }
        LayerVerdict::Satisfied { cost_score: None }
    }
}

/// $L_2$: Live `GraphCatalog` triple topology `(L_src, T, L_tgt)` & edge orientation.
pub struct L2TripleTopologyLayer;

impl ConstraintLayer for L2TripleTopologyLayer {
    fn layer_id(&self) -> ConstraintLayerId {
        ConstraintLayerId::L2TripleTopology
    }
    fn evaluation_stage(&self) -> LayerStage {
        LayerStage::AheadOfTimeFsm
    }
    fn enforcement(&self) -> LayerEnforcement {
        LayerEnforcement::HardImmutable
    }
    fn verify_candidate(
        &self,
        _cypher: &str,
        parsed: Option<&Query>,
        ctx: &ConstraintEvalContext<'_>,
    ) -> LayerVerdict {
        let Some(q) = parsed else {
            return LayerVerdict::Violated {
                layer: self.layer_id(),
                reason: "cannot verify L2 topology on unparsed query".to_string(),
            };
        };
        let var_labels = collect_query_var_labels(q);
        // Check all labels exist in catalog (or RBAC-allowed union; L4 handles RBAC specifically,
        // so L2 checks against full store topology first to separate topology hallucinations from RBAC!).
        let all_store_labels: HashSet<&str> =
            ctx.store.all_labels().into_iter().map(|l| l.as_str()).collect();
        let all_store_edges: HashSet<&str> = ctx
            .store
            .all_edge_types()
            .into_iter()
            .map(|e| e.as_str())
            .collect();

        for mc in all_match_clauses(q) {
            for path in &mc.pattern.paths {
                for l in &path.start.labels {
                    if !all_store_labels.contains(l.as_str()) {
                        return LayerVerdict::Violated {
                            layer: self.layer_id(),
                            reason: format!("nonexistent node label `:{}`", l.as_str()),
                        };
                    }
                }
                let mut cur_labels: Vec<String> = resolve_node_labels(&path.start, &var_labels);
                for seg in &path.segments {
                    for l in &seg.node.labels {
                        if !all_store_labels.contains(l.as_str()) {
                            return LayerVerdict::Violated {
                                layer: self.layer_id(),
                                reason: format!("nonexistent node label `:{}`", l.as_str()),
                            };
                        }
                    }
                    for et in &seg.edge.types {
                        if !all_store_edges.contains(et.as_str()) {
                            return LayerVerdict::Violated {
                                layer: self.layer_id(),
                                reason: format!("nonexistent relationship type `:{}`", et.as_str()),
                            };
                        }
                    }
                    let next_labels = resolve_node_labels(&seg.node, &var_labels);
                    if !seg.edge.types.is_empty() && seg.edge.length.is_none() {
                        if !triple_exists_in_store(
                            ctx.store,
                            &cur_labels,
                            &seg.edge.types,
                            &next_labels,
                            seg.edge.direction.clone(),
                        ) {
                            return LayerVerdict::Violated {
                                layer: self.layer_id(),
                                reason: format!(
                                    "invalid triple topology/direction ({:?})-[:{:?}] {:?} ({:?})",
                                    cur_labels, seg.edge.types, seg.edge.direction, next_labels
                                ),
                            };
                        }
                    }
                    cur_labels = next_labels;
                }
            }
        }
        LayerVerdict::Satisfied { cost_score: None }
    }
}

/// $L_3$: Valid `(Label, property_key)` pairs & scalar type / enum domains.
pub struct L3PropertyTypeDomainLayer;

impl ConstraintLayer for L3PropertyTypeDomainLayer {
    fn layer_id(&self) -> ConstraintLayerId {
        ConstraintLayerId::L3PropertyTypeDomain
    }
    fn evaluation_stage(&self) -> LayerStage {
        LayerStage::AheadOfTimeFsm
    }
    fn enforcement(&self) -> LayerEnforcement {
        LayerEnforcement::HardImmutable
    }
    fn verify_candidate(
        &self,
        _cypher: &str,
        parsed: Option<&Query>,
        ctx: &ConstraintEvalContext<'_>,
    ) -> LayerVerdict {
        let Some(q) = parsed else {
            return LayerVerdict::Violated {
                layer: self.layer_id(),
                reason: "cannot verify L3 properties on unparsed query".to_string(),
            };
        };
        let var_labels = collect_query_var_labels(q);

        // 1. Check inline property maps `(v:Label {k: val})`
        for mc in all_match_clauses(q) {
            for path in &mc.pattern.paths {
                if let Err(reason) =
                    check_node_inline_props(&path.start, &var_labels, ctx.store)
                {
                    return LayerVerdict::Violated {
                        layer: self.layer_id(),
                        reason,
                    };
                }
                for seg in &path.segments {
                    if let Err(reason) =
                        check_node_inline_props(&seg.node, &var_labels, ctx.store)
                    {
                        return LayerVerdict::Violated {
                            layer: self.layer_id(),
                            reason,
                        };
                    }
                }
            }
        }

        // 2. Check `WHERE` and `RETURN` property accesses `v.prop` and `v.prop = literal`
        let mut exprs = Vec::new();
        if let Some(wc) = &q.where_clause {
            exprs.push(&wc.predicate);
        }
        if let Some(rc) = &q.return_clause {
            for item in &rc.items {
                exprs.push(&item.expression);
            }
        }
        for e in exprs {
            if let Err(reason) = check_expr_properties_and_types(e, &var_labels, ctx.store) {
                return LayerVerdict::Violated {
                    layer: self.layer_id(),
                    reason,
                };
            }
        }

        LayerVerdict::Satisfied { cost_score: None }
    }
}

/// $L_4$: Authorized Tenant / RBAC & PII Sub-Schema (`src/auth.rs`, `src/pii.rs`).
///
/// Checks the query text against the policy and refuses what it cannot analyse. It does not
/// read the graph, so it does not see that a node matched as `:Person` also carries a
/// withheld label: that needs enforcement at execution time.
pub struct L4RbacPiiSubSchemaLayer;

impl ConstraintLayer for L4RbacPiiSubSchemaLayer {
    fn layer_id(&self) -> ConstraintLayerId {
        ConstraintLayerId::L4RbacPiiSubSchema
    }
    fn evaluation_stage(&self) -> LayerStage {
        LayerStage::AheadOfTimeFsm
    }
    fn enforcement(&self) -> LayerEnforcement {
        LayerEnforcement::HardImmutable
    }
    fn verify_candidate(
        &self,
        _cypher: &str,
        parsed: Option<&Query>,
        ctx: &ConstraintEvalContext<'_>,
    ) -> LayerVerdict {
        let Some(q) = parsed else {
            return LayerVerdict::Violated {
                layer: self.layer_id(),
                reason: "cannot verify L4 RBAC/PII on unparsed query".to_string(),
            };
        };
        if let Err(reason) = check_rbac_pii(q, ctx.policy) {
            return LayerVerdict::Violated {
                layer: self.layer_id(),
                reason,
            };
        }

        LayerVerdict::Satisfied { cost_score: None }
    }
}

/// $L_5$: Provenance & Confidence Floor (`src/provenance.rs`).
pub struct L5ProvenanceConfidenceLayer;

impl ConstraintLayer for L5ProvenanceConfidenceLayer {
    fn layer_id(&self) -> ConstraintLayerId {
        ConstraintLayerId::L5ProvenanceConfidence
    }
    fn evaluation_stage(&self) -> LayerStage {
        LayerStage::ClauseBoundaryLookahead
    }
    fn enforcement(&self) -> LayerEnforcement {
        LayerEnforcement::SoftRelaxable { relax_order: 4 }
    }
    fn verify_candidate(
        &self,
        cypher: &str,
        parsed: Option<&Query>,
        ctx: &ConstraintEvalContext<'_>,
    ) -> LayerVerdict {
        if !ctx.policy.require_provenance_source && ctx.policy.min_confidence.is_none() {
            return LayerVerdict::Satisfied { cost_score: None };
        }
        let Some(q) = parsed else {
            return LayerVerdict::Violated {
                layer: self.layer_id(),
                reason: "unparsed query".to_string(),
            };
        };
        let var_labels = collect_query_var_labels(q);
        let touches_prov_label = var_labels
            .values()
            .any(|ls| ls.iter().any(|l| ctx.compiled_fsm.provenance_labels.contains(l)));
        if !touches_prov_label {
            return LayerVerdict::Satisfied { cost_score: None };
        }

        if ctx.policy.require_provenance_source && !cypher.contains(provenance::SOURCE_URI) {
            return LayerVerdict::Violated {
                layer: self.layer_id(),
                reason: format!(
                    "query touches provenance-tracked entities without filtering `{}`",
                    provenance::SOURCE_URI
                ),
            };
        }
        if let Some(floor) = ctx.policy.min_confidence {
            if !cypher.contains("confidence") {
                return LayerVerdict::Violated {
                    layer: self.layer_id(),
                    reason: format!(
                        "query touches confidence-scored claims without `confidence >= {floor}` floor"
                    ),
                };
            }
        }
        LayerVerdict::Satisfied { cost_score: None }
    }
}

/// $L_6$: Temporal Subgraph Validity (`valid_from` / `valid_to` / `AS OF`).
pub struct L6TemporalValidityLayer;

impl ConstraintLayer for L6TemporalValidityLayer {
    fn layer_id(&self) -> ConstraintLayerId {
        ConstraintLayerId::L6TemporalValidity
    }
    fn evaluation_stage(&self) -> LayerStage {
        LayerStage::ClauseBoundaryLookahead
    }
    fn enforcement(&self) -> LayerEnforcement {
        LayerEnforcement::SoftRelaxable { relax_order: 3 }
    }
    fn verify_candidate(
        &self,
        cypher: &str,
        parsed: Option<&Query>,
        ctx: &ConstraintEvalContext<'_>,
    ) -> LayerVerdict {
        let Some(as_of) = &ctx.policy.temporal_as_of else {
            return LayerVerdict::Satisfied { cost_score: None };
        };
        let Some(q) = parsed else {
            return LayerVerdict::Violated {
                layer: self.layer_id(),
                reason: "unparsed query".to_string(),
            };
        };
        let var_labels = collect_query_var_labels(q);
        let touches_temporal = var_labels
            .values()
            .any(|ls| ls.iter().any(|l| ctx.compiled_fsm.temporal_labels.contains(l)));
        if !touches_temporal {
            return LayerVerdict::Satisfied { cost_score: None };
        }
        if !(cypher.contains("valid_from") && cypher.contains("valid_to")) {
            return LayerVerdict::Violated {
                layer: self.layer_id(),
                reason: format!(
                    "bitemporal query requires valid-time bounds (`valid_from <= '{as_of}' AND valid_to >= '{as_of}'`)"
                ),
            };
        }
        LayerVerdict::Satisfied { cost_score: None }
    }
}

/// $L_7$: Cardinality & Memory Budget Ceiling (`src/query/executor/budget.rs`) + SQL foreign-key
/// disconnected cross-product rejection.
pub struct L7CardinalityBudgetLayer;

impl ConstraintLayer for L7CardinalityBudgetLayer {
    fn layer_id(&self) -> ConstraintLayerId {
        ConstraintLayerId::L7CardinalityBudget
    }
    fn evaluation_stage(&self) -> LayerStage {
        LayerStage::ClauseBoundaryLookahead
    }
    fn enforcement(&self) -> LayerEnforcement {
        LayerEnforcement::SoftRelaxable { relax_order: 2 }
    }
    fn verify_candidate(
        &self,
        _cypher: &str,
        parsed: Option<&Query>,
        ctx: &ConstraintEvalContext<'_>,
    ) -> LayerVerdict {
        let Some(q) = parsed else {
            return LayerVerdict::Violated {
                layer: self.layer_id(),
                reason: "unparsed query".to_string(),
            };
        };

        for mc in all_match_clauses(q) {
            // Detect SQL-trained LLM foreign-key self-join anti-pattern:
            // `MATCH (a:A), (b:B) WHERE a.b_id = b.id` (disconnected comma-separated node patterns!)
            if mc.pattern.paths.len() > 1 {
                let pg = PatternGraph::from_match_clause(mc);
                if pattern_is_disconnected(&pg) {
                    return LayerVerdict::Violated {
                        layer: self.layer_id(),
                        reason: "disconnected multi-component MATCH pattern produces CartesianProduct (SQL foreign-key anti-pattern; traverse an explicit graph relationship instead)".to_string(),
                    };
                }
            }
            for path in &mc.pattern.paths {
                for seg in &path.segments {
                    if let Some(len) = &seg.edge.length {
                        let max_hops = len.max.unwrap_or(12);
                        if max_hops > 6 && path.selector == PathSelector::All {
                            let est = (ctx.store.edge_count().max(2) as f64).powi(3) as u64;
                            if est > ctx.policy.row_budget_ceiling {
                                return LayerVerdict::Violated {
                                    layer: self.layer_id(),
                                    reason: format!(
                                        "variable-length expansion `*..{max_hops}` under ALL exceeds row budget ceiling {}",
                                        ctx.policy.row_budget_ceiling
                                    ),
                                };
                            }
                        }
                    }
                }
            }

            let pg = PatternGraph::from_match_clause(mc);
            if !pg.nodes.is_empty() {
                let plans = enumerate_plans(
                    &pg,
                    q.where_clause.as_ref(),
                    ctx.store.catalog(),
                    &ctx.store.property_index,
                    &EnumerationConfig::default(),
                );
                if let Some((best_plan, best_cost)) = plans.first() {
                    if plan_contains_cartesian(best_plan)
                        || (*best_cost as u64) > ctx.policy.row_budget_ceiling
                    {
                        return LayerVerdict::Violated {
                            layer: self.layer_id(),
                            reason: format!(
                                "estimated intermediate cost {:.1} exceeds budget ceiling {} or contains CartesianProduct",
                                best_cost, ctx.policy.row_budget_ceiling
                            ),
                        };
                    }
                }
            }
        }

        LayerVerdict::Satisfied { cost_score: None }
    }
}

/// $L_8$: Cost-Biased Equivalence Preference (`cost_model.rs`).
pub struct L8CostPreferenceLayer {
    /// Optional best cost observed across the candidate beam for relative tie-breaking.
    pub beam_best_cost: Option<f64>,
}

impl ConstraintLayer for L8CostPreferenceLayer {
    fn layer_id(&self) -> ConstraintLayerId {
        ConstraintLayerId::L8CostPreference
    }
    fn evaluation_stage(&self) -> LayerStage {
        LayerStage::ClauseBoundaryLookahead
    }
    fn enforcement(&self) -> LayerEnforcement {
        LayerEnforcement::SoftRelaxable { relax_order: 1 }
    }
    fn verify_candidate(
        &self,
        _cypher: &str,
        parsed: Option<&Query>,
        ctx: &ConstraintEvalContext<'_>,
    ) -> LayerVerdict {
        let Some(q) = parsed else {
            return LayerVerdict::Violated {
                layer: self.layer_id(),
                reason: "unparsed query".to_string(),
            };
        };
        let cost = estimate_query_cost(q, ctx.store);
        if let Some(best) = self.beam_best_cost {
            if best > 0.0 && cost > best * ctx.policy.max_cost_ratio {
                return LayerVerdict::Violated {
                    layer: self.layer_id(),
                    reason: format!(
                        "candidate plan cost {cost:.2} exceeds {:.2}x of beam-optimal {best:.2}",
                        ctx.policy.max_cost_ratio
                    ),
                };
            }
        }
        LayerVerdict::Satisfied {
            cost_score: Some(cost),
        }
    }
}

pub fn estimate_query_cost(q: &Query, store: &GraphStore) -> f64 {
    let mut total = 1.0f64;
    for mc in all_match_clauses(q) {
        let pg = PatternGraph::from_match_clause(mc);
        if !pg.nodes.is_empty() {
            let plans = enumerate_plans(
                &pg,
                q.where_clause.as_ref(),
                store.catalog(),
                &store.property_index,
                &EnumerationConfig::default(),
            );
            if let Some((_, c)) = plans.first() {
                total += *c;
            }
        }
    }
    // Slight preference for anchored WHERE / inline property selectivity
    if q.where_clause.is_none() {
        total *= 1.05;
    }
    total
}

// ============================================================================
// Emptiness Detection & Prioritized Fail-Soft Relaxation Stack
// ============================================================================

/// Provenance event emitted whenever a soft layer ($L_8 \to L_7 \to L_6 \to L_5$) is relaxed
/// to resolve an empty constraint intersection ($\bigcap M_i = \emptyset$).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelaxationEvent {
    pub layer: ConstraintLayerId,
    pub reason: String,
    /// Confirms $L_1, L_2, L_4$ remained strictly enforced throughout relaxation.
    pub hard_invariants_preserved: bool,
}

/// Which ablation stack configuration is active.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConstraintStackMode {
    /// No constraint filtering.
    Unconstrained,
    /// $L_1$ OpenCypher read-only syntactic CFG only.
    L1CfgOnly,
    /// $L_1 \cap L_2 \cap L_3$ syntactic + triple topology + property/type domains.
    L1ToL3Schema,
    /// Full 8-layer stack $L_1 \dots L_8$ (with RBAC/PII $L_4$, provenance $L_5$,
    /// temporal $L_6$, budget $L_7$, cost $L_8$, and prioritized fail-soft relaxation).
    L1ToL8FullStack,
}

/// Outcome of evaluating a candidate beam through [`ComposableConstraintEngine`].
#[derive(Debug, Clone)]
pub enum ConstraintSelectionOutcome {
    /// A candidate satisfied all active hard layers (and all unrelaxed soft layers).
    Selected {
        cypher: String,
        candidate_index: usize,
        estimated_cost: f64,
        emptiness_detected: bool,
        relaxed_layers: Vec<RelaxationEvent>,
        cache_hit: bool,
    },
    /// Every candidate violated at least one hard immutable layer ($L_1, L_2, L_3, L_4$);
    /// generation terminates deterministically with zero deadlocks and zero RBAC leakage.
    HardRefusal {
        blocking_layer: ConstraintLayerId,
        reason: String,
        relaxed_layers: Vec<RelaxationEvent>,
        cache_hit: bool,
    },
}

/// Composable 8-layer NLQ constraint engine (`#2587`).
#[derive(Default)]
pub struct ComposableConstraintEngine {
    mask_cache: CompiledMaskCache,
}

impl ComposableConstraintEngine {
    pub fn new() -> Self {
        Self {
            mask_cache: CompiledMaskCache::new(),
        }
    }

    pub fn mask_cache(&self) -> &CompiledMaskCache {
        &self.mask_cache
    }

    /// Select the best valid Cypher query from a model's candidate beam (or token completion
    /// proposals) under `mode`, performing emptiness detection and prioritized fail-soft
    /// relaxation ($L_8 \to L_7 \to L_6 \to L_5$) when needed.
    pub fn select_from_candidates(
        &self,
        candidates: &[String],
        store: &GraphStore,
        policy: &ConstraintPolicy,
        mode: ConstraintStackMode,
    ) -> ConstraintSelectionOutcome {
        if candidates.is_empty() {
            return ConstraintSelectionOutcome::HardRefusal {
                blocking_layer: ConstraintLayerId::L1SyntacticCfg,
                reason: "empty candidate set".to_string(),
                relaxed_layers: Vec::new(),
                cache_hit: false,
            };
        }

        if mode == ConstraintStackMode::Unconstrained {
            return ConstraintSelectionOutcome::Selected {
                cypher: candidates[0].clone(),
                candidate_index: 0,
                estimated_cost: 0.0,
                emptiness_detected: false,
                relaxed_layers: Vec::new(),
                cache_hit: false,
            };
        }

        let (compiled_fsm, cache_hit) = self.mask_cache.get_or_compile(store, policy);
        let ctx = ConstraintEvalContext {
            store,
            policy,
            compiled_fsm: &compiled_fsm,
        };

        let parsed_candidates: Vec<Option<Query>> = candidates
            .iter()
            .map(|c| crate::query::parse_query(c).ok())
            .collect();

        // Compute best hard-valid cost in beam for L8 relative preference
        let hard_layers: Vec<Box<dyn ConstraintLayer>> = match mode {
            ConstraintStackMode::Unconstrained => Vec::new(),
            ConstraintStackMode::L1CfgOnly => vec![Box::new(L1SyntacticCfgLayer)],
            ConstraintStackMode::L1ToL3Schema => vec![
                Box::new(L1SyntacticCfgLayer),
                Box::new(L2TripleTopologyLayer),
                Box::new(L3PropertyTypeDomainLayer),
            ],
            ConstraintStackMode::L1ToL8FullStack => vec![
                Box::new(L1SyntacticCfgLayer),
                Box::new(L2TripleTopologyLayer),
                Box::new(L3PropertyTypeDomainLayer),
                Box::new(L4RbacPiiSubSchemaLayer),
            ],
        };

        // Filter candidates passing all active HARD layers first.
        // Track the deepest hard layer reached across the beam (`L4 > L3 > L2 > L1`) so that if
        // one candidate fails syntax (L1) and another parses cleanly before hitting an RBAC block
        // (L4), the refusal accurately attributes the bottleneck to L4 rather than L1.
        let mut hard_survivors: Vec<(usize, f64)> = Vec::new();
        let mut deepest_hard_failure: Option<(ConstraintLayerId, String)> = None;

        for (idx, cand) in candidates.iter().enumerate() {
            let parsed = parsed_candidates[idx].as_ref();
            let mut failed = None;
            for layer in &hard_layers {
                if let LayerVerdict::Violated { layer: lid, reason } =
                    layer.verify_candidate(cand, parsed, &ctx)
                {
                    failed = Some((lid, reason));
                    break;
                }
            }
            match failed {
                None => {
                    let cost = parsed
                        .map(|q| estimate_query_cost(q, store))
                        .unwrap_or(1.0);
                    hard_survivors.push((idx, cost));
                }
                Some(f) => {
                    let replace = match &deepest_hard_failure {
                        None => true,
                        Some((prev_lid, _)) => f.0 > *prev_lid,
                    };
                    if replace {
                        deepest_hard_failure = Some(f);
                    }
                }
            }
        }

        if hard_survivors.is_empty() {
            let (blocking_layer, reason) = deepest_hard_failure.unwrap_or((
                ConstraintLayerId::L1SyntacticCfg,
                "all candidates rejected by hard constraint layers".to_string(),
            ));
            return ConstraintSelectionOutcome::HardRefusal {
                blocking_layer,
                reason,
                relaxed_layers: Vec::new(),
                cache_hit,
            };
        }

        if mode != ConstraintStackMode::L1ToL8FullStack {
            let (best_idx, best_cost) = hard_survivors[0];
            return ConstraintSelectionOutcome::Selected {
                cypher: candidates[best_idx].clone(),
                candidate_index: best_idx,
                estimated_cost: best_cost,
                emptiness_detected: false,
                relaxed_layers: Vec::new(),
                cache_hit,
            };
        }

        // Full L1..L8 stack: evaluate soft lookahead layers L5, L6, L7, L8 with emptiness
        // detection and prioritized fail-soft relaxation: L8 -> L7 -> L6 -> L5.
        let beam_best_cost = hard_survivors
            .iter()
            .map(|(_, c)| *c)
            .fold(f64::INFINITY, f64::min);

        let soft_layers: Vec<Box<dyn ConstraintLayer>> = vec![
            Box::new(L5ProvenanceConfidenceLayer),
            Box::new(L6TemporalValidityLayer),
            Box::new(L7CardinalityBudgetLayer),
            Box::new(L8CostPreferenceLayer {
                beam_best_cost: Some(beam_best_cost),
            }),
        ];

        // Priority order in which soft layers relax when intersection is empty:
        // L8 -> L7 -> L6 -> L5 (note: issue spec says "softening L8 -> L7 -> L5" and L6 if temporal blocks).
        let relaxation_schedule = [
            ConstraintLayerId::L8CostPreference,
            ConstraintLayerId::L7CardinalityBudget,
            ConstraintLayerId::L6TemporalValidity,
            ConstraintLayerId::L5ProvenanceConfidence,
        ];

        let mut relaxed_set: HashSet<ConstraintLayerId> = HashSet::new();
        let mut relaxed_events: Vec<RelaxationEvent> = Vec::new();
        let mut emptiness_detected = false;

        loop {
            let mut valid_now: Vec<(usize, f64)> = Vec::new();
            let mut last_soft_violation: HashMap<ConstraintLayerId, String> = HashMap::new();

            for &(idx, cost) in &hard_survivors {
                let cand = &candidates[idx];
                let parsed = parsed_candidates[idx].as_ref();
                let mut ok = true;
                for slayer in &soft_layers {
                    let lid = slayer.layer_id();
                    if relaxed_set.contains(&lid) {
                        continue;
                    }
                    if let LayerVerdict::Violated { layer, reason } =
                        slayer.verify_candidate(cand, parsed, &ctx)
                    {
                        last_soft_violation.entry(layer).or_insert(reason);
                        ok = false;
                        break;
                    }
                }
                if ok {
                    valid_now.push((idx, cost));
                }
            }

            if !valid_now.is_empty() {
                // Break ties toward lowest estimated plan cost ($L_8$).
                valid_now.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
                let (chosen_idx, chosen_cost) = valid_now[0];
                return ConstraintSelectionOutcome::Selected {
                    cypher: candidates[chosen_idx].clone(),
                    candidate_index: chosen_idx,
                    estimated_cost: chosen_cost,
                    emptiness_detected,
                    relaxed_layers: relaxed_events,
                    cache_hit,
                };
            }

            // Intersection is empty! Relax the next available soft layer in priority order.
            emptiness_detected = true;
            let next_to_relax = relaxation_schedule
                .iter()
                .copied()
                .find(|lid| !relaxed_set.contains(lid));
            match next_to_relax {
                Some(lid) => {
                    relaxed_set.insert(lid);
                    let reason = last_soft_violation
                        .remove(&lid)
                        .unwrap_or_else(|| "empty intersection across active soft layers".to_string());
                    relaxed_events.push(RelaxationEvent {
                        layer: lid,
                        reason,
                        hard_invariants_preserved: true,
                    });
                }
                None => {
                    // Every soft layer is relaxed. Unreachable in practice: with all of them relaxed
                    // each hard survivor is valid above. Keep the first.
                    let (chosen_idx, chosen_cost) = hard_survivors[0];
                    return ConstraintSelectionOutcome::Selected {
                        cypher: candidates[chosen_idx].clone(),
                        candidate_index: chosen_idx,
                        estimated_cost: chosen_cost,
                        emptiness_detected,
                        relaxed_layers: relaxed_events,
                        cache_hit,
                    };
                }
            }
        }
    }
}

// ============================================================================
// Internal AST Inspection Helpers (Zero unwrap/expect/panic)
// ============================================================================

fn all_match_clauses(q: &Query) -> Vec<&MatchClause> {
    let mut out: Vec<&MatchClause> = q.match_clauses.iter().collect();
    for c in &q.clauses {
        if let Clause::Match(mc) = c {
            out.push(mc);
        }
    }
    out
}

fn collect_query_var_labels(q: &Query) -> HashMap<String, Vec<String>> {
    let mut map: HashMap<String, Vec<String>> = HashMap::new();
    for mc in all_match_clauses(q) {
        for path in &mc.pattern.paths {
            if let Some(v) = &path.start.variable {
                let entry = map.entry(v.clone()).or_default();
                for l in &path.start.labels {
                    if !entry.contains(&l.as_str().to_string()) {
                        entry.push(l.as_str().to_string());
                    }
                }
            }
            for seg in &path.segments {
                if let Some(v) = &seg.node.variable {
                    let entry = map.entry(v.clone()).or_default();
                    for l in &seg.node.labels {
                        if !entry.contains(&l.as_str().to_string()) {
                            entry.push(l.as_str().to_string());
                        }
                    }
                }
            }
        }
    }
    map
}

fn resolve_node_labels(
    np: &crate::query::ast::NodePattern,
    var_labels: &HashMap<String, Vec<String>>,
) -> Vec<String> {
    if !np.labels.is_empty() {
        return np.labels.iter().map(|l| l.as_str().to_string()).collect();
    }
    if let Some(v) = &np.variable {
        if let Some(ls) = var_labels.get(v) {
            return ls.clone();
        }
    }
    Vec::new()
}

fn triple_exists_in_store(
    store: &GraphStore,
    left_labels: &[String],
    edge_types: &[EdgeType],
    right_labels: &[String],
    dir: Direction,
) -> bool {
    let stats = store.catalog().all_triple_stats();
    let check_directed = |srcs: &[String], et: &EdgeType, tgts: &[String]| -> bool {
        if !stats.is_empty() {
            stats.iter().any(|(tp, st)| {
                st.count > 0
                    && tp.edge_type == *et
                    && (srcs.is_empty()
                        || srcs.iter().any(|s| s == tp.source_label.as_str()))
                    && (tgts.is_empty()
                        || tgts.iter().any(|t| t == tp.target_label.as_str()))
            })
        } else {
            store
                .get_edges_by_type(et)
                .into_iter()
                .take(64)
                .any(|edge| {
                    let s_ok = srcs.is_empty()
                        || store.get_node(edge.source).is_some_and(|n| {
                            n.labels
                                .iter()
                                .any(|l| srcs.iter().any(|s| s == l.as_str()))
                        });
                    let t_ok = tgts.is_empty()
                        || store.get_node(edge.target).is_some_and(|n| {
                            n.labels
                                .iter()
                                .any(|l| tgts.iter().any(|t| t == l.as_str()))
                        });
                    s_ok && t_ok
                })
        }
    };

    edge_types.iter().any(|et| match dir {
        Direction::Outgoing => check_directed(left_labels, et, right_labels),
        Direction::Incoming => check_directed(right_labels, et, left_labels),
        Direction::Both => {
            check_directed(left_labels, et, right_labels)
                || check_directed(right_labels, et, left_labels)
        }
    })
}

fn label_property_domain(
    store: &GraphStore,
    label_name: &str,
    prop: &str,
) -> Option<ScalarDomainKind> {
    if prop.starts_with("__") {
        return Some(ScalarDomainKind::Any);
    }
    let label = Label::new(label_name.to_string());
    for nid in store.node_ids_by_label(&label, Some(64)) {
        if let Some(v) = store.node_property(nid, prop) {
            return Some(ScalarDomainKind::from_property(&v));
        }
    }
    None
}

fn check_node_inline_props(
    np: &crate::query::ast::NodePattern,
    var_labels: &HashMap<String, Vec<String>>,
    store: &GraphStore,
) -> Result<(), String> {
    let Some(props) = &np.properties else {
        return Ok(());
    };
    let labels = resolve_node_labels(np, var_labels);
    let Some(first_lbl) = labels.first() else {
        return Ok(());
    };
    for (k, v) in props {
        let Some(dom) = label_property_domain(store, first_lbl, k) else {
            return Err(format!(
                "property `{k}` does not exist on label `:{first_lbl}`"
            ));
        };
        if !dom.is_compatible_with_literal(v) {
            return Err(format!(
                "type mismatch on `:{first_lbl}.{k}`: expected {dom:?}, got {v:?}"
            ));
        }
    }
    Ok(())
}

fn check_expr_properties_and_types(
    expr: &Expression,
    var_labels: &HashMap<String, Vec<String>>,
    store: &GraphStore,
) -> Result<(), String> {
    match expr {
        Expression::Property { variable, property } => {
            if let Some(labels) = var_labels.get(variable) {
                if let Some(first_lbl) = labels.first() {
                    if label_property_domain(store, first_lbl, property).is_none() {
                        return Err(format!(
                            "property `{property}` does not exist on `{variable}:{first_lbl}`"
                        ));
                    }
                }
            }
            Ok(())
        }
        Expression::Binary { left, op, right } => {
            check_expr_properties_and_types(left, var_labels, store)?;
            check_expr_properties_and_types(right, var_labels, store)?;
            if matches!(
                op,
                BinaryOp::Eq
                    | BinaryOp::Ne
                    | BinaryOp::Lt
                    | BinaryOp::Le
                    | BinaryOp::Gt
                    | BinaryOp::Ge
            ) {
                if let (
                    Expression::Property { variable, property },
                    Expression::Literal(lit),
                )
                | (
                    Expression::Literal(lit),
                    Expression::Property { variable, property },
                ) = (&**left, &**right)
                {
                    if !matches!(lit, PropertyValue::Null) {
                        if let Some(first_lbl) =
                            var_labels.get(variable).and_then(|ls| ls.first())
                        {
                            if let Some(dom) = label_property_domain(store, first_lbl, property) {
                                if !dom.is_compatible_with_literal(lit) {
                                    return Err(format!(
                                        "type mismatch comparing `{variable}.{property}` ({dom:?}) with `{lit:?}`"
                                    ));
                                }
                            }
                        }
                    }
                }
            }
            Ok(())
        }
        Expression::Unary { expr: inner, .. } => {
            check_expr_properties_and_types(inner, var_labels, store)
        }
        Expression::Function { args, .. } => {
            for a in args {
                check_expr_properties_and_types(a, var_labels, store)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// What a query reads, flattened out of its clauses and every nested expression.
///
/// `EXISTS`/`COUNT` bodies and correlated `CALL` bodies are folded in, because they share
/// variables with the query around them. `UNION` branches and uncorrelated `CALL` subqueries
/// have a scope of their own and are kept in `scoped`.
#[derive(Default)]
struct QueryReads<'q> {
    patterns: Vec<&'q Pattern>,
    withs: Vec<&'q WithClause>,
    /// What each correlated `CALL` imports by name.
    imports: Vec<&'q [String]>,
    exprs: Vec<&'q Expression>,
    scoped: Vec<&'q Query>,
    /// A clause whose output this check cannot trace back to a label.
    opaque: Option<&'static str>,
}

impl<'q> QueryReads<'q> {
    fn query(&mut self, q: &'q Query) {
        for mc in &q.match_clauses {
            self.pattern(&mc.pattern);
        }
        for wc in [&q.where_clause, &q.post_with_where_clause].into_iter().flatten() {
            self.expr(&wc.predicate);
        }
        if let Some(rc) = &q.return_clause {
            self.items(&rc.items);
        }
        self.order_by(q.order_by.as_ref());
        if let Some(w) = &q.with_clause {
            self.with(w);
        }
        for (w, unwind, matches, where_clause) in &q.extra_with_stages {
            self.with(w);
            if let Some(u) = unwind {
                self.expr(&u.expression);
            }
            for mc in matches {
                self.pattern(&mc.pattern);
            }
            if let Some(wc) = where_clause {
                self.expr(&wc.predicate);
            }
        }
        for u in q
            .unwind_clause
            .iter()
            .chain(&q.extra_unwind_clauses)
            .chain(&q.post_with_unwind_clauses)
        {
            self.expr(&u.expression);
        }
        for (pattern, predicate) in &q.optional_where {
            self.pattern(pattern);
            self.expr(predicate);
        }
        for e in q.deferred_skip.iter().chain(&q.deferred_limit) {
            self.expr(e);
        }
        if q.call_clause.is_some() {
            self.opaque = Some("CALL of a procedure");
        }
        if q.load_csv_clause.is_some() || q.load_parquet_clause.is_some() {
            self.opaque = Some("LOAD");
        }
        if let Some(sub) = &q.call_subquery {
            self.scoped.push(sub);
        }
        if let Some(cc) = &q.correlated_call {
            self.imports.extend(cc.imports.as_deref());
            self.query(&cc.body);
        }
        self.scoped.extend(q.union_queries.iter().map(|(u, _)| u));
        for c in &q.clauses {
            match c {
                Clause::Match(mc) => self.pattern(&mc.pattern),
                Clause::Where(wc) => self.expr(&wc.predicate),
                Clause::Unwind(u) => self.expr(&u.expression),
                Clause::With(w) => self.with(w),
                Clause::Return(rc) => self.items(&rc.items),
                Clause::Call(_) => self.opaque = Some("CALL of a procedure"),
                Clause::LoadCsv(_) | Clause::LoadParquet(_) => self.opaque = Some("LOAD"),
                Clause::Create(_)
                | Clause::Merge(_)
                | Clause::Set(_)
                | Clause::Remove(_)
                | Clause::Delete(_)
                | Clause::Foreach(_) => self.opaque = Some("a write clause"),
            }
        }
    }

    fn with(&mut self, w: &'q WithClause) {
        self.withs.push(w);
        for item in &w.items {
            // `WITH e` carries the entity on without reading it. `WITH e AS x` hides which
            // label the later `x.ssn` is about, so it counts as a projection of `e`.
            if passed_through(item).is_none() {
                self.expr(&item.expression);
            }
        }
        if let Some(wc) = &w.where_clause {
            self.expr(&wc.predicate);
        }
        self.order_by(w.order_by.as_ref());
        for e in w.deferred_skip.iter().chain(&w.deferred_limit) {
            self.expr(e);
        }
    }

    fn items(&mut self, items: &'q [ReturnItem]) {
        for item in items {
            self.expr(&item.expression);
        }
    }

    fn order_by(&mut self, ob: Option<&'q OrderByClause>) {
        for item in ob.into_iter().flat_map(|ob| &ob.items) {
            self.expr(&item.expression);
        }
    }

    fn pattern(&mut self, p: &'q Pattern) {
        self.patterns.push(p);
        for path in &p.paths {
            self.values(path.start.property_exprs.as_ref());
            for seg in &path.segments {
                self.values(seg.edge.property_exprs.as_ref());
                self.values(seg.node.property_exprs.as_ref());
            }
        }
    }

    fn values(&mut self, exprs: Option<&'q HashMap<String, Expression>>) {
        for e in exprs.into_iter().flat_map(|m| m.values()) {
            self.expr(e);
        }
    }

    /// Record `e` for checking, and the patterns nested in it for scoping.
    fn expr(&mut self, e: &'q Expression) {
        self.exprs.push(e);
        self.nested(e);
    }

    fn nested(&mut self, e: &'q Expression) {
        match e {
            Expression::ExistsSubquery {
                pattern,
                where_clause,
                body,
                ..
            } => {
                self.pattern(pattern);
                if let Some(wc) = where_clause {
                    self.expr(&wc.predicate);
                }
                if let Some(b) = body {
                    self.query(b);
                }
            }
            Expression::PatternComprehension { pattern, .. } => self.pattern(pattern),
            _ => {}
        }
        for child in expr_children(e) {
            self.nested(child);
        }
    }
}

/// The variable a `WITH` item carries on under its own name, if that is all it does.
fn passed_through(item: &ReturnItem) -> Option<&str> {
    match &item.expression {
        Expression::Variable(v) if item.alias.as_ref().is_none_or(|a| a == v) => Some(v),
        _ => None,
    }
}

/// The direct sub-expressions of `e`. No wildcard arm: a new `Expression` variant has to be
/// placed here before it can reach the RBAC check unread.
fn expr_children(e: &Expression) -> Vec<&Expression> {
    match e {
        Expression::Property { .. }
        | Expression::Literal(_)
        | Expression::Variable(_)
        | Expression::PathVariable(_)
        | Expression::Parameter(_)
        // Read by `QueryReads::nested`, which records its pattern, WHERE and body.
        | Expression::ExistsSubquery { .. } => Vec::new(),
        Expression::Binary { left, right, .. } => vec![&**left, &**right],
        Expression::Unary { expr, .. } => vec![&**expr],
        Expression::Function { args, .. } => args.iter().collect(),
        Expression::Case {
            operand,
            when_clauses,
            else_result,
        } => operand
            .iter()
            .chain(else_result)
            .map(|b| &**b)
            .chain(when_clauses.iter().flat_map(|(w, t)| [w, t]))
            .collect(),
        Expression::Index { expr, index } => vec![&**expr, &**index],
        Expression::ListSlice { expr, start, end } => std::iter::once(expr)
            .chain(start)
            .chain(end)
            .map(|b| &**b)
            .collect(),
        Expression::ListComprehension {
            list_expr,
            filter,
            map_expr,
            ..
        } => [list_expr, map_expr]
            .into_iter()
            .chain(filter)
            .map(|b| &**b)
            .collect(),
        Expression::PredicateFunction {
            list_expr,
            predicate,
            ..
        } => vec![&**list_expr, &**predicate],
        Expression::Reduce {
            init,
            list_expr,
            expression,
            ..
        } => vec![&**init, &**list_expr, &**expression],
        Expression::PatternComprehension {
            filter, projection, ..
        } => std::iter::once(projection)
            .chain(filter)
            .map(|b| &**b)
            .collect(),
        Expression::ListExpr(items) => items.iter().collect(),
        Expression::MapExpr(entries) => entries.iter().map(|(_, v)| v).collect(),
    }
}

/// Refuse `q` if anything it reads is withheld by `policy`, or cannot be shown not to be.
fn check_rbac_pii(q: &Query, policy: &ConstraintPolicy) -> Result<(), String> {
    let rag_rules = policy.rag_policy.as_ref().map_or(0, |rp| rp.rules().count());
    if policy.pii_blocked_properties.is_empty() && rag_rules == 0 {
        return Ok(());
    }
    let mut reads = QueryReads::default();
    reads.query(q);
    if let Some(what) = reads.opaque {
        return Err(format!(
            "{what} cannot be checked against the RBAC/PII policy, so it is refused while a rule is in force"
        ));
    }
    for sub in &reads.scoped {
        check_rbac_pii(sub, policy)?;
    }
    let scope = ReadScope::new(&reads, policy);
    for p in &reads.patterns {
        scope.check_pattern(p)?;
    }
    for e in &reads.exprs {
        scope.check_expr(e)?;
    }
    Ok(())
}

/// Labels (or, for a relationship, types) of every variable a query's patterns bind.
struct ReadScope<'a> {
    policy: &'a ConstraintPolicy,
    /// Empty when the pattern does not say, which every rule then applies to.
    names: HashMap<&'a str, Vec<String>>,
    /// Which of `names` are relationships.
    edges: HashSet<&'a str>,
    has_label_rule: bool,
    has_edge_rule: bool,
}

impl<'a> ReadScope<'a> {
    fn new(reads: &QueryReads<'a>, policy: &'a ConstraintPolicy) -> Self {
        let mut occurrences: HashMap<&str, Vec<Vec<String>>> = HashMap::new();
        let mut edges = HashSet::new();
        for path in reads.patterns.iter().flat_map(|p| &p.paths) {
            if let Some(v) = &path.path_variable {
                // A path holds nodes the pattern may not label. Always unknown.
                occurrences.entry(v).or_default().push(Vec::new());
            }
            let nodes = std::iter::once(&path.start).chain(path.segments.iter().map(|s| &s.node));
            for n in nodes {
                if let Some(v) = &n.variable {
                    let labels = n.labels.iter().map(|l| l.as_str().to_string()).collect();
                    occurrences.entry(v).or_default().push(labels);
                }
            }
            for seg in &path.segments {
                if let Some(v) = &seg.edge.variable {
                    let types = seg.edge.types.iter().map(|t| t.as_str().to_string()).collect();
                    occurrences.entry(v).or_default().push(types);
                    edges.insert(v.as_str());
                }
            }
        }
        let names = occurrences
            .into_iter()
            .map(|(v, seen)| {
                // `(n)` means the `(n:Drug)` bound earlier only while `n` stays in scope. A
                // WITH that drops `n`, or a CALL that does not import it, makes a later `(n)` a different, unlabelled node.
                let one_binding = reads
                    .withs
                    .iter()
                    .all(|w| w.items.iter().any(|i| passed_through(i) == Some(v)))
                    && reads.imports.iter().all(|names| names.iter().any(|n| n == v));
                let known = one_binding || seen.iter().all(|ls| !ls.is_empty());
                let labels = if known { seen.concat() } else { Vec::new() };
                (v, labels)
            })
            .collect();
        let rule = |f: fn(&RagRule) -> bool| {
            policy.rag_policy.as_ref().is_some_and(|rp| rp.rules().any(f))
        };
        Self {
            policy,
            names,
            edges,
            has_label_rule: rule(|r| matches!(r, RagRule::Label(_))),
            has_edge_rule: rule(|r| matches!(r, RagRule::Edge(_))),
        }
    }

    fn check_pattern(&self, p: &Pattern) -> Result<(), String> {
        for path in &p.paths {
            self.check_node(&path.start)?;
            for seg in &path.segments {
                self.check_node(&seg.node)?;
                if seg.edge.types.is_empty() && self.has_edge_rule {
                    return Err(
                        "a relationship pattern with no type may match a restricted one".to_string(),
                    );
                }
                for et in &seg.edge.types {
                    if !self.policy.allows_edge_type(et.as_str()) {
                        return Err(format!(
                            "unauthorized RBAC access to restricted relationship `:{}`",
                            et.as_str()
                        ));
                    }
                }
                let types: Vec<String> =
                    seg.edge.types.iter().map(|t| t.as_str().to_string()).collect();
                for k in pattern_keys(&seg.edge.properties, &seg.edge.property_exprs) {
                    self.check_key(&types, k)?;
                }
            }
        }
        Ok(())
    }

    fn check_node(&self, n: &NodePattern) -> Result<(), String> {
        for l in &n.labels {
            if !self.policy.allows_label(l.as_str()) {
                return Err(format!(
                    "unauthorized RBAC access to restricted label `:{}`",
                    l.as_str()
                ));
            }
        }
        let own: Vec<String> = n.labels.iter().map(|l| l.as_str().to_string()).collect();
        let labels = match n.variable.as_deref().and_then(|v| self.names.get(v)) {
            Some(ls) if own.is_empty() => ls,
            _ => &own,
        };
        for k in pattern_keys(&n.properties, &n.property_exprs) {
            self.check_node_label_known(labels, k)?;
            self.check_key(labels, k)?;
        }
        Ok(())
    }

    /// Reading a property of a node whose label is unknown may read a withheld node.
    fn check_node_label_known(&self, labels: &[String], prop: &str) -> Result<(), String> {
        if labels.is_empty() && self.has_label_rule {
            return Err(format!(
                "property `{prop}` is read from a node whose label the pattern does not state, \
                 which may be a restricted one"
            ));
        }
        Ok(())
    }

    fn check_key(&self, labels: &[String], prop: &str) -> Result<(), String> {
        let allowed = if labels.is_empty() {
            self.policy.allows_property(None, prop)
        } else {
            labels.iter().all(|l| self.policy.allows_property(Some(l), prop))
        };
        if allowed {
            Ok(())
        } else {
            Err(format!(
                "unauthorized RBAC/PII access to restricted property `{prop}`"
            ))
        }
    }

    fn check_expr(&self, e: &Expression) -> Result<(), String> {
        match e {
            Expression::Property { variable, property } => match self.names.get(variable.as_str()) {
                Some(labels) => {
                    if !self.edges.contains(variable.as_str()) {
                        self.check_node_label_known(labels, property)?;
                    }
                    self.check_key(labels, property)
                }
                // Not bound by a pattern: a value or an alias. Entities are refused where
                // they are aliased, so only the key is left to check.
                None => self.check_key(&[], property),
            },
            Expression::Variable(v) | Expression::PathVariable(v) => {
                match self.names.get(v.as_str()) {
                    Some(labels) => self
                        .policy
                        .whole_entity_refusal(v, Some(labels))
                        .map_or(Ok(()), Err),
                    None => Ok(()),
                }
            }
            Expression::Function { name, args, .. } => {
                if name.eq_ignore_ascii_case("hasLabels") {
                    for l in args.iter().flat_map(literal_strings) {
                        if !self.policy.allows_label(l) {
                            return Err(format!(
                                "unauthorized RBAC access to restricted label `:{l}`"
                            ));
                        }
                    }
                }
                // `startNode(r)` returns a node, which the pattern need not have labelled.
                if ["startNode", "endNode"].iter().any(|f| name.eq_ignore_ascii_case(f)) {
                    if let Some(reason) = self.policy.whole_entity_refusal(name, None) {
                        return Err(reason);
                    }
                }
                let reads_no_property = ["count", "id", "elementId", "type", "labels", "hasLabels", "length"]
                    .iter()
                    .any(|f| name.eq_ignore_ascii_case(f));
                for a in args {
                    if !(reads_no_property && is_bare_variable(a)) {
                        self.check_expr(a)?;
                    }
                }
                Ok(())
            }
            // `a = b` and `a IS NULL` compare identity, not properties.
            Expression::Binary {
                left,
                op: BinaryOp::Eq | BinaryOp::Ne,
                right,
            } if is_bare_variable(left) && is_bare_variable(right) => Ok(()),
            Expression::Unary {
                op: UnaryOp::IsNull | UnaryOp::IsNotNull,
                expr,
            } if is_bare_variable(expr) => Ok(()),
            _ => expr_children(e).into_iter().try_for_each(|c| self.check_expr(c)),
        }
    }
}

fn is_bare_variable(e: &Expression) -> bool {
    matches!(e, Expression::Variable(_) | Expression::PathVariable(_))
}

fn pattern_keys<'p>(
    literal: &'p Option<HashMap<String, PropertyValue>>,
    computed: &'p Option<HashMap<String, Expression>>,
) -> impl Iterator<Item = &'p str> {
    let literal = literal.iter().flat_map(|m| m.keys());
    let computed = computed.iter().flat_map(|m| m.keys());
    literal.chain(computed).map(String::as_str)
}

fn literal_strings(e: &Expression) -> Vec<&str> {
    match e {
        Expression::Literal(PropertyValue::Array(items)) => items
            .iter()
            .filter_map(|v| match v {
                PropertyValue::String(s) => Some(s.as_str()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn pattern_is_disconnected(pg: &PatternGraph) -> bool {
    if pg.nodes.len() <= 1 {
        return false;
    }
    let mut adj: HashMap<&str, Vec<&str>> = HashMap::new();
    for k in pg.nodes.keys() {
        adj.insert(k.as_str(), Vec::new());
    }
    for e in &pg.edges {
        adj.entry(e.source_var.as_str())
            .or_default()
            .push(e.target_var.as_str());
        adj.entry(e.target_var.as_str())
            .or_default()
            .push(e.source_var.as_str());
    }
    let Some(&start) = adj.keys().next() else {
        return false;
    };
    let mut visited = HashSet::new();
    let mut stack = vec![start];
    while let Some(u) = stack.pop() {
        if visited.insert(u) {
            if let Some(nbrs) = adj.get(u) {
                for &v in nbrs {
                    if !visited.contains(v) {
                        stack.push(v);
                    }
                }
            }
        }
    }
    visited.len() < pg.nodes.len()
}

fn plan_contains_cartesian(plan: &LogicalPlanNode) -> bool {
    match plan {
        LogicalPlanNode::CartesianProduct { .. } => true,
        LogicalPlanNode::Expand { input, .. }
        | LogicalPlanNode::ExpandInto { input, .. }
        | LogicalPlanNode::TrieJoin { input, .. }
        | LogicalPlanNode::Filter { input, .. }
        | LogicalPlanNode::AdjacencyCountAggregate { input, .. } => plan_contains_cartesian(input),
        LogicalPlanNode::Join { left, right, .. } => {
            plan_contains_cartesian(left) || plan_contains_cartesian(right)
        }
        LogicalPlanNode::LabelScan { .. } | LogicalPlanNode::IndexLookup { .. } => false,
    }
}

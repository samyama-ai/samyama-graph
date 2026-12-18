//! Structured Query Intermediate Representation (`QueryIr` v0) and deterministic
//! OpenCypher compiler for the Natural Language Query (NLQ) pipeline.
//!
//! Instead of asking an LLM (Shoonya, Ollama, OpenAI, Anthropic, Gemini) to emit
//! free-form OpenCypher text—where post-`WITH` variable shadowing, `WHERE`
//! placed after `RETURN`, reversed relationship arrows, hallucinated labels or
//! property keys, and unbounded `*` variable-length walks can slip through JSON
//! `{"cypher": "..."}` wrappers—callers can request a compact, grammar-constrainable
//! [`QueryIr`] (`SignatureSpec` `"smriti.nlq_ir.v1"`), validate it against the
//! live [`IrSchema`] before execution, and deterministically compile it into
//! read-only parameterized (or safely escaped inline) OpenCypher.

use crate::graph::{GraphStore, PropertyValue};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use thiserror::Error;

/// Canonical signature ID for grammar-constrained / JSON-schema IR generation.
pub const NLQ_IR_SIGNATURE_ID: &str = "smriti.nlq_ir.v1";

/// Structured NLQ Query IR v0 covering the core read-only analytical surface.
///
/// Queries outside v0 scope (e.g., `CALL algo.*`, multi-stage `CALL { ... }`
/// subqueries, or weighted `reduce(...)` path comprehensions) set
/// `unsupported_reason` so [`crate::nlq::NLQPipeline::translate_via_ir`] can
/// fall back cleanly to direct Cypher generation and record the fallback rate.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct QueryIr {
    /// Bound node variables and their optional labels.
    #[serde(default)]
    pub nodes: Vec<NodeBinding>,
    /// Directed or undirected relationship hops between declared node variables.
    #[serde(default)]
    pub edges: Vec<EdgeBinding>,
    /// Pre-aggregation `WHERE` filter over bound node/edge properties.
    #[serde(default)]
    pub filter: Option<FilterExpr>,
    /// Projected columns (node properties, variables, or aggregations).
    #[serde(default)]
    pub projections: Vec<Projection>,
    /// Whether `RETURN DISTINCT` should be emitted.
    #[serde(default)]
    pub distinct: bool,
    /// Post-aggregation filter over projection aliases (deterministically
    /// lowered into `WITH <group_keys>, <aggs> WHERE <having> RETURN ...` so
    /// the LLM never has to manage Cypher `WITH` variable shadowing).
    #[serde(default)]
    pub having: Option<FilterExpr>,
    /// `ORDER BY` items referencing projection aliases or in-scope `var.prop`.
    #[serde(default)]
    pub order_by: Vec<OrderItem>,
    /// Optional row cap (`LIMIT`). Subject to [`CompilePolicy::max_limit`].
    #[serde(default)]
    pub limit: Option<u64>,
    /// Explicit signal that the natural-language question requires an operator
    /// outside IR v0 (e.g., `"requires CALL algo.pageRank"`).
    #[serde(default)]
    pub unsupported_reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeBinding {
    pub var: String,
    #[serde(default)]
    pub label: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeDir {
    #[default]
    Out,
    In,
    Undirected,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeBinding {
    #[serde(default)]
    pub var: Option<String>,
    pub src: String,
    #[serde(default)]
    pub rel_type: Option<String>,
    pub dst: String,
    #[serde(default)]
    pub direction: EdgeDir,
    #[serde(default)]
    pub min_hops: Option<u32>,
    #[serde(default)]
    pub max_hops: Option<u32>,
    /// When `true`, compiled as an `OPTIONAL MATCH` clause after required matches.
    #[serde(default)]
    pub optional: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FilterExpr {
    Cmp {
        left: Operand,
        op: FilterOp,
        #[serde(default)]
        right: Option<IrLiteral>,
    },
    And {
        items: Vec<FilterExpr>,
    },
    Or {
        items: Vec<FilterExpr>,
    },
    Not {
        item: Box<FilterExpr>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Operand {
    Prop { var: String, prop: String },
    Alias { name: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    In,
    Contains,
    StartsWith,
    EndsWith,
    IsNull,
    IsNotNull,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum IrLiteral {
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    List(Vec<IrLiteral>),
}

impl IrLiteral {
    pub fn to_property_value(&self) -> PropertyValue {
        match self {
            IrLiteral::Bool(b) => PropertyValue::Boolean(*b),
            IrLiteral::Int(i) => PropertyValue::Integer(*i),
            IrLiteral::Float(f) => PropertyValue::Float(*f),
            IrLiteral::Str(s) => PropertyValue::String(s.clone()),
            IrLiteral::List(items) => {
                PropertyValue::Array(items.iter().map(Self::to_property_value).collect())
            }
        }
    }

    fn render_inline(&self) -> String {
        match self {
            IrLiteral::Bool(b) => {
                if *b {
                    "true".to_string()
                } else {
                    "false".to_string()
                }
            }
            IrLiteral::Int(i) => i.to_string(),
            IrLiteral::Float(f) => {
                if f.fract() == 0.0 {
                    format!("{f:.1}")
                } else {
                    f.to_string()
                }
            }
            IrLiteral::Str(s) => {
                let escaped = s.replace('\\', "\\\\").replace('\'', "\\'");
                format!("'{escaped}'")
            }
            IrLiteral::List(items) => {
                let inner: Vec<String> = items.iter().map(Self::render_inline).collect();
                format!("[{}]", inner.join(", "))
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AggFunc {
    Count,
    CountDistinct,
    Sum,
    Avg,
    Min,
    Max,
    Collect,
    CollectDistinct,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProjExpr {
    Prop {
        var: String,
        prop: String,
    },
    Var {
        var: String,
    },
    CountStar,
    Agg {
        func: AggFunc,
        var: String,
        #[serde(default)]
        prop: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Projection {
    pub expr: ProjExpr,
    #[serde(default)]
    pub alias: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderItem {
    pub target: Operand,
    #[serde(default)]
    pub descending: bool,
}

/// Live graph schema catalog for pre-compilation IR validation and repair hints.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IrSchema {
    pub labels: BTreeSet<String>,
    /// Directed `(src_label, rel_type, dst_label)` triples observed in the graph.
    pub edge_patterns: BTreeSet<(String, String, String)>,
    pub rel_types: BTreeSet<String>,
    /// Known property keys per node label.
    pub label_properties: BTreeMap<String, BTreeSet<String>>,
    /// Whether `label_properties` holds an exhaustive property set (true when
    /// extracted from [`GraphStore`], false when parsed from `schema_summary()`
    /// which truncates each label's sample to 5 keys).
    pub exhaustive_properties: bool,
}

impl IrSchema {
    /// Extract the complete schema catalog directly from a [`GraphStore`].
    pub fn from_store(store: &GraphStore) -> Self {
        let mut schema = IrSchema {
            exhaustive_properties: true,
            ..Default::default()
        };
        for label in store.all_labels() {
            let name = label.as_str().to_string();
            schema.labels.insert(name.clone());
            let mut props = BTreeSet::new();
            for node_id in store.node_ids_by_label(label, Some(64)) {
                for k in store.node_properties_full(node_id).into_keys() {
                    props.insert(k);
                }
            }
            schema.label_properties.insert(name, props);
        }
        for et in store.all_edge_types() {
            let rel = et.as_str().to_string();
            schema.rel_types.insert(rel.clone());
            for edge in store.get_edges_by_type(et).into_iter().take(64) {
                let src_labels: Vec<String> = store
                    .get_node(edge.source)
                    .map(|n| n.labels.iter().map(|l| l.as_str().to_string()).collect())
                    .unwrap_or_default();
                let dst_labels: Vec<String> = store
                    .get_node(edge.target)
                    .map(|n| n.labels.iter().map(|l| l.as_str().to_string()).collect())
                    .unwrap_or_default();
                for s in &src_labels {
                    for d in &dst_labels {
                        schema
                            .edge_patterns
                            .insert((s.clone(), rel.clone(), d.clone()));
                    }
                }
            }
        }
        schema
    }

    /// Parse [`GraphStore::schema_summary()`] text into an [`IrSchema`].
    pub fn from_summary(summary: &str) -> Self {
        let mut schema = IrSchema {
            exhaustive_properties: false,
            ..Default::default()
        };
        enum Section {
            None,
            Labels,
            Patterns,
            Properties,
        }
        let mut section = Section::None;
        for raw_line in summary.lines() {
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }
            if line.starts_with("Node Labels:") {
                section = Section::Labels;
                continue;
            } else if line.starts_with("Relationship Patterns:") {
                section = Section::Patterns;
                continue;
            } else if line.starts_with("Key Properties:") {
                section = Section::Properties;
                continue;
            }
            match section {
                Section::Labels => {
                    if let Some(rest) = line.strip_prefix(':') {
                        let label = rest.split_whitespace().next().unwrap_or("").trim();
                        if !label.is_empty() {
                            schema.labels.insert(label.to_string());
                        }
                    }
                }
                Section::Patterns => {
                    // Format: `(Src)-[:REL]->(Dst) (N edges)`
                    if let Some((pat, _)) = line.rsplit_once(" (") {
                        if let Some((lhs, rhs)) = pat.split_once(")-[:") {
                            let src = lhs.trim_start_matches('(').trim();
                            if let Some((rel, dst_part)) = rhs.split_once("]->(") {
                                let dst = dst_part.trim_end_matches(')').trim();
                                if !src.is_empty() && !rel.is_empty() && !dst.is_empty() {
                                    schema.labels.insert(src.to_string());
                                    schema.labels.insert(dst.to_string());
                                    schema.rel_types.insert(rel.to_string());
                                    schema.edge_patterns.insert((
                                        src.to_string(),
                                        rel.to_string(),
                                        dst.to_string(),
                                    ));
                                }
                            }
                        }
                    }
                }
                Section::Properties => {
                    // Format: `:Label has properties: a, b, c`
                    if let Some(rest) = line.strip_prefix(':') {
                        if let Some((label, props_csv)) = rest.split_once(" has properties:") {
                            let set = schema
                                .label_properties
                                .entry(label.trim().to_string())
                                .or_default();
                            for p in props_csv.split(',') {
                                let key = p.trim();
                                if !key.is_empty() {
                                    set.insert(key.to_string());
                                }
                            }
                        }
                    }
                }
                Section::None => {}
            }
        }
        schema
    }
}

/// Compiler safety, resource, and repair policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompilePolicy {
    /// Maximum upper hop bound allowed on `*min..max` variable-length edges.
    pub max_varlen_hops: u32,
    /// Hard ceiling applied to `LIMIT` (clamps larger requested limits; if
    /// `default_limit` is set, also injects a limit when omitted).
    pub max_limit: Option<u64>,
    /// Optional default `LIMIT` injected when `ir.limit` is `None`.
    pub default_limit: Option<u64>,
    /// When `(src_label)-[:REL]->(dst_label)` is absent from [`IrSchema`] but
    /// `(dst_label)-[:REL]->(src_label)` uniquely exists, deterministically flip
    /// the arrow instead of failing on the LLM's inverted direction.
    pub auto_orient_unique_edges: bool,
    /// Reject node property accesses not present in [`IrSchema::label_properties`]
    /// even when `schema.exhaustive_properties` is `false` (provided the label
    /// has at least one listed property).
    pub strict_properties: bool,
}

impl Default for CompilePolicy {
    fn default() -> Self {
        Self {
            max_varlen_hops: 5,
            max_limit: Some(1_000),
            default_limit: None,
            auto_orient_unique_edges: true,
            strict_properties: true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IrValidationError {
    pub code: &'static str,
    pub span: String,
    pub message: String,
    pub suggestion: String,
}

impl std::fmt::Display for IrValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[{}] at `{}`: {} (hint: {})",
            self.code, self.span, self.message, self.suggestion
        )
    }
}

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum IrError {
    #[error("Unsupported IR v0 query shape: {0}")]
    UnsupportedShape(String),
    #[error("IR schema/semantic validation failed: {0}")]
    Validation(IrValidationError),
    #[error("IR policy violation: {0}")]
    PolicyViolation(String),
}

/// Deterministically compiled read-only OpenCypher query + bound parameters.
#[derive(Clone, Debug, PartialEq)]
pub struct CompiledQuery {
    pub cypher: String,
    pub params: BTreeMap<String, IrLiteral>,
    /// Count of inverted single-direction edges automatically re-oriented
    /// against [`IrSchema`].
    pub auto_oriented_edges: usize,
}

impl CompiledQuery {
    /// Convert bound [`IrLiteral`] parameters into [`PropertyValue`]s ready for
    /// [`crate::query::executor::QueryExecutor::with_params`].
    pub fn property_params(&self) -> HashMap<String, PropertyValue> {
        self.params
            .iter()
            .map(|(k, v)| (k.clone(), v.to_property_value()))
            .collect()
    }
}

impl QueryIr {
    /// JSON Schema Draft-07 / OpenAI Structured Outputs compatible schema for
    /// `SignatureSpec` (`"smriti.nlq_ir.v1"`).
    pub fn json_schema() -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["nodes", "edges", "projections"],
            "properties": {
                "nodes": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "additionalProperties": false,
                        "required": ["var"],
                        "properties": {
                            "var": { "type": "string" },
                            "label": { "type": ["string", "null"] }
                        }
                    }
                },
                "edges": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "additionalProperties": false,
                        "required": ["src", "dst"],
                        "properties": {
                            "var": { "type": ["string", "null"] },
                            "src": { "type": "string" },
                            "rel_type": { "type": ["string", "null"] },
                            "dst": { "type": "string" },
                            "direction": { "type": "string", "enum": ["out", "in", "undirected"] },
                            "min_hops": { "type": ["integer", "null"] },
                            "max_hops": { "type": ["integer", "null"] },
                            "optional": { "type": "boolean" }
                        }
                    }
                },
                "filter": { "type": ["object", "null"] },
                "projections": { "type": "array", "items": { "type": "object" } },
                "distinct": { "type": "boolean" },
                "having": { "type": ["object", "null"] },
                "order_by": { "type": "array", "items": { "type": "object" } },
                "limit": { "type": ["integer", "null"] },
                "unsupported_reason": { "type": ["string", "null"] }
            }
        })
    }
}

fn is_valid_ident(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return false;
    }
    !matches!(
        s.to_ascii_uppercase().as_str(),
        "MATCH"
            | "RETURN"
            | "WHERE"
            | "WITH"
            | "CREATE"
            | "DELETE"
            | "DETACH"
            | "SET"
            | "REMOVE"
            | "MERGE"
            | "DROP"
            | "CALL"
    )
}

fn check_ident(name: &str, span: &str) -> Result<(), IrError> {
    if is_valid_ident(name) {
        Ok(())
    } else {
        Err(IrError::Validation(IrValidationError {
            code: "INVALID_IDENTIFIER",
            span: span.to_string(),
            message: format!("`{name}` is not a safe OpenCypher identifier"),
            suggestion: "Use alphanumeric/underscore identifiers starting with a letter or `_`."
                .to_string(),
        }))
    }
}

/// Compile [`QueryIr`] into parameterized OpenCypher (`$p0, $p1, ...`).
pub fn compile_parameterized(
    ir: &QueryIr,
    schema: Option<&IrSchema>,
    policy: &CompilePolicy,
) -> Result<CompiledQuery, IrError> {
    compile_inner(ir, schema, policy, true)
}

/// Compile [`QueryIr`] into inline literal OpenCypher (suitable for surfaces
/// like `POST /api/nlq` and `GRAPH.NLQ` that return a standalone `cypher` string).
pub fn compile_inline(
    ir: &QueryIr,
    schema: Option<&IrSchema>,
    policy: &CompilePolicy,
) -> Result<CompiledQuery, IrError> {
    compile_inner(ir, schema, policy, false)
}

fn compile_inner(
    ir: &QueryIr,
    schema: Option<&IrSchema>,
    policy: &CompilePolicy,
    parameterize: bool,
) -> Result<CompiledQuery, IrError> {
    if let Some(reason) = ir
        .unsupported_reason
        .as_deref()
        .map(str::trim)
        .filter(|r| !r.is_empty())
    {
        return Err(IrError::UnsupportedShape(reason.to_string()));
    }
    if ir.nodes.is_empty() {
        return Err(IrError::Validation(IrValidationError {
            code: "EMPTY_NODES",
            span: "nodes".to_string(),
            message: "QueryIr must declare at least one node binding".to_string(),
            suggestion: "Add at least one `{ \"var\": \"n\", \"label\": \"...\" }` entry."
                .to_string(),
        }));
    }
    if ir.projections.is_empty() {
        return Err(IrError::Validation(IrValidationError {
            code: "EMPTY_PROJECTIONS",
            span: "projections".to_string(),
            message: "QueryIr must declare at least one projection".to_string(),
            suggestion: "Add at least one projection to `projections`.".to_string(),
        }));
    }

    // 1. Validate node bindings & labels against schema.
    let mut node_labels: BTreeMap<String, Option<String>> = BTreeMap::new();
    for (idx, nb) in ir.nodes.iter().enumerate() {
        check_ident(&nb.var, &format!("nodes[{idx}].var"))?;
        if node_labels.contains_key(&nb.var) {
            return Err(IrError::Validation(IrValidationError {
                code: "DUPLICATE_NODE_VAR",
                span: format!("nodes[{idx}].var"),
                message: format!("Duplicate node variable `{}`", nb.var),
                suggestion: "Give each distinct node binding a unique `var`.".to_string(),
            }));
        }
        if let Some(lbl) = &nb.label {
            check_ident(lbl, &format!("nodes[{idx}].label"))?;
            if let Some(sch) = schema {
                if !sch.labels.is_empty() && !sch.labels.contains(lbl) {
                    let valid: Vec<&str> = sch.labels.iter().map(String::as_str).collect();
                    return Err(IrError::Validation(IrValidationError {
                        code: "UNKNOWN_LABEL",
                        span: format!("nodes[{idx}].label"),
                        message: format!("Label `:{lbl}` does not exist in graph schema"),
                        suggestion: format!("Valid labels: {}", valid.join(", ")),
                    }));
                }
            }
        }
        node_labels.insert(nb.var.clone(), nb.label.clone());
    }

    // 2. Validate edge bindings, variable-length hop caps, and topology orientation.
    let mut edge_vars: BTreeSet<String> = BTreeSet::new();
    let mut normalized_edges: Vec<EdgeBinding> = Vec::with_capacity(ir.edges.len());
    let mut auto_oriented_edges = 0usize;

    for (idx, eb) in ir.edges.iter().enumerate() {
        let span = format!("edges[{idx}]");
        if !node_labels.contains_key(&eb.src) {
            return Err(IrError::Validation(IrValidationError {
                code: "UNBOUND_EDGE_ENDPOINT",
                span: format!("{span}.src"),
                message: format!("Edge source `{}` is not declared in `nodes`", eb.src),
                suggestion: "Declare every endpoint variable in `nodes`.".to_string(),
            }));
        }
        if !node_labels.contains_key(&eb.dst) {
            return Err(IrError::Validation(IrValidationError {
                code: "UNBOUND_EDGE_ENDPOINT",
                span: format!("{span}.dst"),
                message: format!("Edge target `{}` is not declared in `nodes`", eb.dst),
                suggestion: "Declare every endpoint variable in `nodes`.".to_string(),
            }));
        }
        if let Some(ev) = &eb.var {
            check_ident(ev, &format!("{span}.var"))?;
            if node_labels.contains_key(ev) || !edge_vars.insert(ev.clone()) {
                return Err(IrError::Validation(IrValidationError {
                    code: "DUPLICATE_EDGE_VAR",
                    span: format!("{span}.var"),
                    message: format!("Relationship variable `{ev}` collides with another binding"),
                    suggestion: "Use distinct variable names for nodes and relationships."
                        .to_string(),
                }));
            }
        }
        if let Some(rt) = &eb.rel_type {
            check_ident(rt, &format!("{span}.rel_type"))?;
            if let Some(sch) = schema {
                if !sch.rel_types.is_empty() && !sch.rel_types.contains(rt) {
                    let valid: Vec<&str> = sch.rel_types.iter().map(String::as_str).collect();
                    return Err(IrError::Validation(IrValidationError {
                        code: "UNKNOWN_REL_TYPE",
                        span: format!("{span}.rel_type"),
                        message: format!("Relationship type `[:{rt}]` does not exist in schema"),
                        suggestion: format!("Valid relationship types: {}", valid.join(", ")),
                    }));
                }
            }
        }

        if eb.min_hops.is_some() || eb.max_hops.is_some() {
            let min_h = eb.min_hops.unwrap_or(1);
            let Some(max_h) = eb.max_hops else {
                return Err(IrError::PolicyViolation(format!(
                    "`{span}` specifies unbounded variable-length traversal; explicit `max_hops <= {}` is required",
                    policy.max_varlen_hops
                )));
            };
            if min_h > max_h || max_h == 0 {
                return Err(IrError::Validation(IrValidationError {
                    code: "INVALID_HOP_RANGE",
                    span,
                    message: format!("Invalid variable-length hop bounds `*{min_h}..{max_h}`"),
                    suggestion: "Ensure `1 <= min_hops <= max_hops`.".to_string(),
                }));
            }
            if max_h > policy.max_varlen_hops {
                return Err(IrError::PolicyViolation(format!(
                    "`{span}` requests `max_hops={max_h}`, exceeding policy cap `max_varlen_hops={}`",
                    policy.max_varlen_hops
                )));
            }
        }

        let mut norm = eb.clone();
        if let (Some(sch), Some(rt)) = (schema, &eb.rel_type) {
            if !sch.edge_patterns.is_empty() && eb.direction != EdgeDir::Undirected {
                let (logical_from, logical_to) = match eb.direction {
                    EdgeDir::Out => (&eb.src, &eb.dst),
                    EdgeDir::In => (&eb.dst, &eb.src),
                    EdgeDir::Undirected => unreachable!(),
                };
                if let (Some(Some(from_lbl)), Some(Some(to_lbl))) = (
                    node_labels.get(logical_from),
                    node_labels.get(logical_to),
                ) {
                    let forward_ok = sch.edge_patterns.contains(&(
                        from_lbl.clone(),
                        rt.clone(),
                        to_lbl.clone(),
                    ));
                    let reverse_ok = sch.edge_patterns.contains(&(
                        to_lbl.clone(),
                        rt.clone(),
                        from_lbl.clone(),
                    ));
                    if !forward_ok {
                        if reverse_ok && policy.auto_orient_unique_edges {
                            norm.direction = match eb.direction {
                                EdgeDir::Out => EdgeDir::In,
                                EdgeDir::In => EdgeDir::Out,
                                EdgeDir::Undirected => EdgeDir::Undirected,
                            };
                            auto_oriented_edges += 1;
                        } else {
                            let valid_for_rel: Vec<String> = sch
                                .edge_patterns
                                .iter()
                                .filter(|(_, r, _)| r == rt)
                                .map(|(s, r, d)| format!("(:{s})-[:{r}]->(:{d})"))
                                .collect();
                            return Err(IrError::Validation(IrValidationError {
                                code: "INVALID_EDGE_TOPOLOGY",
                                span,
                                message: format!(
                                    "Pattern `(:{from_lbl})-[:{rt}]->(:{to_lbl})` does not match schema topology"
                                ),
                                suggestion: format!(
                                    "Allowed endpoint patterns for `:{rt}`: {}",
                                    valid_for_rel.join(", ")
                                ),
                            }));
                        }
                    }
                }
            }
        }
        normalized_edges.push(norm);
    }

    // Helper validating a `var.prop` reference against bound variables & schema properties.
    let validate_prop = |var: &str, prop: &str, span: &str| -> Result<(), IrError> {
        check_ident(var, span)?;
        check_ident(prop, span)?;
        if let Some(maybe_lbl) = node_labels.get(var) {
            if let (Some(sch), Some(lbl)) = (schema, maybe_lbl) {
                if (sch.exhaustive_properties || policy.strict_properties)
                    && sch
                        .label_properties
                        .get(lbl)
                        .is_some_and(|props| !props.is_empty() && !props.contains(prop))
                {
                    let valid: Vec<&str> = sch.label_properties[lbl]
                        .iter()
                        .map(String::as_str)
                        .collect();
                    return Err(IrError::Validation(IrValidationError {
                        code: "UNKNOWN_PROPERTY",
                        span: span.to_string(),
                        message: format!(
                            "Property `{var}.{prop}` is not listed on label `:{lbl}`"
                        ),
                        suggestion: format!(
                            "Known properties on `:{lbl}`: {}",
                            valid.join(", ")
                        ),
                    }));
                }
            }
            Ok(())
        } else if edge_vars.contains(var) {
            Ok(())
        } else {
            Err(IrError::Validation(IrValidationError {
                code: "UNBOUND_VARIABLE",
                span: span.to_string(),
                message: format!("Variable `{var}` is not declared in `nodes` or `edges`"),
                suggestion: "Reference only bound node or relationship variables.".to_string(),
            }))
        }
    };

    // 3. Validate projections and compute aliases for `HAVING` / `ORDER BY`.
    let mut has_agg = false;
    let mut proj_aliases: BTreeSet<String> = BTreeSet::new();
    let mut rendered_projections: Vec<(String, String, bool)> =
        Vec::with_capacity(ir.projections.len());

    for (idx, p) in ir.projections.iter().enumerate() {
        let span = format!("projections[{idx}]");
        if let Some(alias) = &p.alias {
            check_ident(alias, &format!("{span}.alias"))?;
        }
        let (expr_cypher, default_alias, is_agg) = match &p.expr {
            ProjExpr::Prop { var, prop } => {
                validate_prop(var, prop, &span)?;
                (format!("{var}.{prop}"), format!("{var}_{prop}"), false)
            }
            ProjExpr::Var { var } => {
                check_ident(var, &span)?;
                if !node_labels.contains_key(var) && !edge_vars.contains(var) {
                    return Err(IrError::Validation(IrValidationError {
                        code: "UNBOUND_VARIABLE",
                        span,
                        message: format!("Projected variable `{var}` is not bound"),
                        suggestion: "Declare projected variables in `nodes` or `edges`."
                            .to_string(),
                    }));
                }
                (var.clone(), var.clone(), false)
            }
            ProjExpr::CountStar => ("count(*)".to_string(), "count_all".to_string(), true),
            ProjExpr::Agg { func, var, prop } => {
                let target = if let Some(pr) = prop {
                    validate_prop(var, pr, &span)?;
                    format!("{var}.{pr}")
                } else {
                    check_ident(var, &span)?;
                    if !node_labels.contains_key(var) && !edge_vars.contains(var) {
                        return Err(IrError::Validation(IrValidationError {
                            code: "UNBOUND_VARIABLE",
                            span,
                            message: format!("Aggregated variable `{var}` is not bound"),
                            suggestion: "Declare aggregated variables in `nodes` or `edges`."
                                .to_string(),
                        }));
                    }
                    var.clone()
                };
                let expr_str = match func {
                    AggFunc::Count => format!("count({target})"),
                    AggFunc::CountDistinct => format!("count(DISTINCT {target})"),
                    AggFunc::Sum => format!("sum({target})"),
                    AggFunc::Avg => format!("avg({target})"),
                    AggFunc::Min => format!("min({target})"),
                    AggFunc::Max => format!("max({target})"),
                    AggFunc::Collect => format!("collect({target})"),
                    AggFunc::CollectDistinct => format!("collect(DISTINCT {target})"),
                };
                let def_alias = format!("{func:?}_{var}").to_ascii_lowercase();
                (expr_str, def_alias, true)
            }
        };
        if is_agg {
            has_agg = true;
        }
        let final_alias = p.alias.clone().unwrap_or(default_alias);
        if p.alias.is_some() || ir.having.is_some() {
            proj_aliases.insert(final_alias.clone());
        }
        rendered_projections.push((expr_cypher, final_alias, p.alias.is_some()));
    }

    if ir.having.is_some() && !has_agg {
        return Err(IrError::Validation(IrValidationError {
            code: "HAVING_WITHOUT_AGGREGATION",
            span: "having".to_string(),
            message: "`having` requires at least one aggregation in `projections`".to_string(),
            suggestion: "Move non-aggregated predicates into `filter`.".to_string(),
        }));
    }

    // 4. Emit `MATCH` and `OPTIONAL MATCH` clauses.
    let mut params: BTreeMap<String, IrLiteral> = BTreeMap::new();
    let mut emitted_nodes: BTreeSet<String> = BTreeSet::new();
    let format_node = |var: &str, emitted: &mut BTreeSet<String>| -> String {
        if emitted.insert(var.to_string()) {
            match node_labels.get(var).and_then(|l| l.as_deref()) {
                Some(lbl) => format!("({var}:{lbl})"),
                None => format!("({var})"),
            }
        } else {
            format!("({var})")
        }
    };

    let format_edge = |eb: &EdgeBinding, emitted: &mut BTreeSet<String>| -> String {
        let lhs = format_node(&eb.src, emitted);
        let rhs = format_node(&eb.dst, emitted);
        let mut bracket = String::new();
        if let Some(ev) = &eb.var {
            bracket.push_str(ev);
        }
        if let Some(rt) = &eb.rel_type {
            bracket.push(':');
            bracket.push_str(rt);
        }
        if eb.min_hops.is_some() || eb.max_hops.is_some() {
            let min_h = eb.min_hops.unwrap_or(1);
            let max_h = eb.max_hops.expect("validated max_hops");
            bracket.push_str(&format!("*{min_h}..{max_h}"));
        }
        match eb.direction {
            EdgeDir::Out => format!("{lhs}-[{bracket}]->{rhs}"),
            EdgeDir::In => format!("{lhs}<-[{bracket}]-{rhs}"),
            EdgeDir::Undirected => format!("{lhs}-[{bracket}]-{rhs}"),
        }
    };

    let required_edges: Vec<&EdgeBinding> =
        normalized_edges.iter().filter(|e| !e.optional).collect();
    let optional_edges: Vec<&EdgeBinding> =
        normalized_edges.iter().filter(|e| e.optional).collect();

    // Determine nodes referenced only by optional edges so we don't prematurely
    // bind them as Cartesian standalone nodes in the required `MATCH`.
    let required_edge_nodes: BTreeSet<&str> = required_edges
        .iter()
        .flat_map(|e| [e.src.as_str(), e.dst.as_str()])
        .collect();
    let optional_only_nodes: BTreeSet<&str> = optional_edges
        .iter()
        .flat_map(|e| [e.src.as_str(), e.dst.as_str()])
        .filter(|v| !required_edge_nodes.contains(v))
        .collect();

    let mut match_parts: Vec<String> = Vec::new();
    for eb in &required_edges {
        match_parts.push(format_edge(eb, &mut emitted_nodes));
    }
    for nb in &ir.nodes {
        if !emitted_nodes.contains(&nb.var)
            && (!optional_only_nodes.contains(nb.var.as_str()) || required_edges.is_empty() && match_parts.is_empty())
        {
            // Keep at least the anchor node of an all-optional query in the outer MATCH.
            if optional_only_nodes.contains(nb.var.as_str()) && !match_parts.is_empty() {
                continue;
            }
            match_parts.push(format_node(&nb.var, &mut emitted_nodes));
        }
    }

    let mut clauses: Vec<String> = vec![format!("MATCH {}", match_parts.join(", "))];

    // 5. Render pre-aggregation `WHERE` filter (before `OPTIONAL MATCH` if filter
    // only touches already-emitted nodes, else after `OPTIONAL MATCH`).
    let where_str = if let Some(f) = &ir.filter {
        Some(render_filter(
            f,
            false,
            &proj_aliases,
            &validate_prop,
            &mut params,
            parameterize,
            "filter",
        )?)
    } else {
        None
    };

    if optional_edges.is_empty() {
        if let Some(w) = where_str {
            clauses.push(format!("WHERE {w}"));
        }
    } else {
        let filter_touches_unemitted = ir
            .filter
            .as_ref()
            .is_some_and(|f| filter_mentions_unemitted(f, &emitted_nodes));
        if !filter_touches_unemitted {
            if let Some(ref w) = where_str {
                clauses.push(format!("WHERE {w}"));
            }
        }
        let opt_parts: Vec<String> = optional_edges
            .iter()
            .map(|eb| format_edge(eb, &mut emitted_nodes))
            .collect();
        clauses.push(format!("OPTIONAL MATCH {}", opt_parts.join(", ")));
        if filter_touches_unemitted {
            if let Some(w) = where_str {
                clauses.push(format!("WHERE {w}"));
            }
        }
    }

    // 6. Emit `WITH ... WHERE ... RETURN ...` when `having` is present; else direct `RETURN`.
    let distinct_kw = if ir.distinct { "DISTINCT " } else { "" };
    if let Some(having_expr) = &ir.having {
        let with_items: Vec<String> = rendered_projections
            .iter()
            .map(|(expr, alias, _)| format!("{expr} AS {alias}"))
            .collect();
        clauses.push(format!("WITH {}", with_items.join(", ")));
        let having_cypher = render_filter(
            having_expr,
            true,
            &proj_aliases,
            &validate_prop,
            &mut params,
            parameterize,
            "having",
        )?;
        clauses.push(format!("WHERE {having_cypher}"));
        let return_items: Vec<String> = rendered_projections
            .iter()
            .map(|(_, alias, _)| alias.clone())
            .collect();
        clauses.push(format!("RETURN {distinct_kw}{}", return_items.join(", ")));
    } else {
        let return_items: Vec<String> = rendered_projections
            .iter()
            .map(|(expr, alias, explicit_alias)| {
                if *explicit_alias {
                    format!("{expr} AS {alias}")
                } else {
                    expr.clone()
                }
            })
            .collect();
        clauses.push(format!("RETURN {distinct_kw}{}", return_items.join(", ")));
    }

    // 7. `ORDER BY`.
    if !ir.order_by.is_empty() {
        let mut ob_items = Vec::with_capacity(ir.order_by.len());
        for (idx, item) in ir.order_by.iter().enumerate() {
            let span = format!("order_by[{idx}]");
            let target_str = match &item.target {
                Operand::Alias { name } => {
                    check_ident(name, &span)?;
                    if !proj_aliases.contains(name) {
                        return Err(IrError::Validation(IrValidationError {
                            code: "UNKNOWN_ORDER_ALIAS",
                            span,
                            message: format!(
                                "`ORDER BY` alias `{name}` does not match any projection alias"
                            ),
                            suggestion:
                                "Set `alias` on the corresponding projection and reference that alias."
                                    .to_string(),
                        }));
                    }
                    name.clone()
                }
                Operand::Prop { var, prop } => {
                    if ir.having.is_some() {
                        let synthesized = format!("{var}_{prop}");
                        if proj_aliases.contains(&synthesized) {
                            synthesized
                        } else {
                            return Err(IrError::Validation(IrValidationError {
                                code: "SHADOWED_ORDER_PROP",
                                span,
                                message: format!(
                                    "Cannot order by `{var}.{prop}` after `having` because `WITH` projects aliases only"
                                ),
                                suggestion: "Order by one of the projected aliases.".to_string(),
                            }));
                        }
                    } else {
                        validate_prop(var, prop, &span)?;
                        format!("{var}.{prop}")
                    }
                }
            };
            let dir_kw = if item.descending { " DESC" } else { " ASC" };
            ob_items.push(format!("{target_str}{dir_kw}"));
        }
        clauses.push(format!("ORDER BY {}", ob_items.join(", ")));
    }

    // 8. `LIMIT` enforcement.
    let effective_limit = match (ir.limit, policy.default_limit, policy.max_limit) {
        (Some(req), _, Some(cap)) => Some(req.min(cap)),
        (Some(req), _, None) => Some(req),
        (None, Some(def), Some(cap)) => Some(def.min(cap)),
        (None, Some(def), None) => Some(def),
        (None, None, _) => None,
    };
    if let Some(lim) = effective_limit {
        clauses.push(format!("LIMIT {lim}"));
    }

    let cypher = clauses.join(" ");

    // Final fail-closed AST parse & read-only invariant check.
    let parsed = crate::query::parse_query(&cypher).map_err(|e| {
        IrError::Validation(IrValidationError {
            code: "COMPILER_AST_INVARIANT",
            span: "query".to_string(),
            message: format!("Compiled Cypher failed parser check: {e}"),
            suggestion: "Inspect QueryIr operands and literals.".to_string(),
        })
    })?;
    if parsed.is_write() {
        return Err(IrError::PolicyViolation(
            "Compiled query unexpectedly contained a write clause".to_string(),
        ));
    }

    Ok(CompiledQuery {
        cypher,
        params,
        auto_oriented_edges,
    })
}

fn filter_mentions_unemitted(f: &FilterExpr, emitted: &BTreeSet<String>) -> bool {
    match f {
        FilterExpr::Cmp { left, .. } => match left {
            Operand::Prop { var, .. } => !emitted.contains(var),
            Operand::Alias { .. } => false,
        },
        FilterExpr::And { items } | FilterExpr::Or { items } => {
            items.iter().any(|i| filter_mentions_unemitted(i, emitted))
        }
        FilterExpr::Not { item } => filter_mentions_unemitted(item, emitted),
    }
}

fn render_filter<F>(
    expr: &FilterExpr,
    in_having: bool,
    proj_aliases: &BTreeSet<String>,
    validate_prop: &F,
    params: &mut BTreeMap<String, IrLiteral>,
    parameterize: bool,
    span: &str,
) -> Result<String, IrError>
where
    F: Fn(&str, &str, &str) -> Result<(), IrError>,
{
    match expr {
        FilterExpr::Cmp { left, op, right } => {
            let lhs = match left {
                Operand::Prop { var, prop } => {
                    if in_having {
                        return Err(IrError::Validation(IrValidationError {
                            code: "HAVING_PROP_NOT_ALLOWED",
                            span: span.to_string(),
                            message: format!(
                                "`having` must reference projection aliases, not `{var}.{prop}`"
                            ),
                            suggestion:
                                "Use `{\"kind\": \"alias\", \"name\": \"...\"}` in `having`."
                                    .to_string(),
                        }));
                    }
                    validate_prop(var, prop, span)?;
                    format!("{var}.{prop}")
                }
                Operand::Alias { name } => {
                    check_ident(name, span)?;
                    if !in_having {
                        return Err(IrError::Validation(IrValidationError {
                            code: "FILTER_ALIAS_NOT_IN_SCOPE",
                            span: span.to_string(),
                            message: format!(
                                "Pre-aggregation `filter` cannot reference projection alias `{name}`"
                            ),
                            suggestion:
                                "Move post-aggregation alias filters into `having`.".to_string(),
                        }));
                    }
                    if !proj_aliases.contains(name) {
                        return Err(IrError::Validation(IrValidationError {
                            code: "UNKNOWN_HAVING_ALIAS",
                            span: span.to_string(),
                            message: format!(
                                "`having` alias `{name}` does not match any projection"
                            ),
                            suggestion:
                                "Set `alias` on the aggregate projection and use that name."
                                    .to_string(),
                        }));
                    }
                    name.clone()
                }
            };

            match op {
                FilterOp::IsNull => return Ok(format!("{lhs} IS NULL")),
                FilterOp::IsNotNull => return Ok(format!("{lhs} IS NOT NULL")),
                _ => {}
            }

            let lit = right.as_ref().ok_or_else(|| {
                IrError::Validation(IrValidationError {
                    code: "MISSING_FILTER_LITERAL",
                    span: span.to_string(),
                    message: format!("Operator `{op:?}` requires a `right` literal value"),
                    suggestion: "Supply a `right` literal value.".to_string(),
                })
            })?;

            if *op == FilterOp::In && !matches!(lit, IrLiteral::List(_)) {
                return Err(IrError::Validation(IrValidationError {
                    code: "IN_REQUIRES_LIST",
                    span: span.to_string(),
                    message: "`in` operator requires a list literal".to_string(),
                    suggestion: "Pass an array literal such as `[\"a\", \"b\"]`.".to_string(),
                }));
            }

            let rhs = if parameterize {
                let key = format!("p{}", params.len());
                params.insert(key.clone(), lit.clone());
                format!("${key}")
            } else {
                lit.render_inline()
            };

            let op_str = match op {
                FilterOp::Eq => "=",
                FilterOp::Ne => "<>",
                FilterOp::Lt => "<",
                FilterOp::Le => "<=",
                FilterOp::Gt => ">",
                FilterOp::Ge => ">=",
                FilterOp::In => "IN",
                FilterOp::Contains => "CONTAINS",
                FilterOp::StartsWith => "STARTS WITH",
                FilterOp::EndsWith => "ENDS WITH",
                FilterOp::IsNull | FilterOp::IsNotNull => unreachable!(),
            };
            Ok(format!("{lhs} {op_str} {rhs}"))
        }
        FilterExpr::And { items } => {
            if items.is_empty() {
                return Err(IrError::Validation(IrValidationError {
                    code: "EMPTY_BOOLEAN_GROUP",
                    span: span.to_string(),
                    message: "`and` filter group must contain at least one item".to_string(),
                    suggestion: "Provide non-empty `items`.".to_string(),
                }));
            }
            let mut parts = Vec::with_capacity(items.len());
            for (i, item) in items.iter().enumerate() {
                parts.push(render_filter(
                    item,
                    in_having,
                    proj_aliases,
                    validate_prop,
                    params,
                    parameterize,
                    &format!("{span}.and[{i}]"),
                )?);
            }
            Ok(format!("({})", parts.join(" AND ")))
        }
        FilterExpr::Or { items } => {
            if items.is_empty() {
                return Err(IrError::Validation(IrValidationError {
                    code: "EMPTY_BOOLEAN_GROUP",
                    span: span.to_string(),
                    message: "`or` filter group must contain at least one item".to_string(),
                    suggestion: "Provide non-empty `items`.".to_string(),
                }));
            }
            let mut parts = Vec::with_capacity(items.len());
            for (i, item) in items.iter().enumerate() {
                parts.push(render_filter(
                    item,
                    in_having,
                    proj_aliases,
                    validate_prop,
                    params,
                    parameterize,
                    &format!("{span}.or[{i}]"),
                )?);
            }
            Ok(format!("({})", parts.join(" OR ")))
        }
        FilterExpr::Not { item } => {
            let inner = render_filter(
                item,
                in_having,
                proj_aliases,
                validate_prop,
                params,
                parameterize,
                &format!("{span}.not"),
            )?;
            Ok(format!("NOT ({inner})"))
        }
    }
}

/// Result of [`crate::nlq::NLQPipeline::translate_via_ir`], preserving telemetry
/// and indicating whether the pipeline compiled structured IR or fell back to
/// direct Cypher generation.
#[derive(Clone, Debug)]
pub struct IrTranslationOutcome {
    pub cypher: String,
    pub compiled: Option<CompiledQuery>,
    pub used_fallback: bool,
    pub fallback_reason: Option<String>,
    pub usage: crate::nlq::client::TokenUsage,
    pub llm_latency: std::time::Duration,
    pub cached: bool,
}

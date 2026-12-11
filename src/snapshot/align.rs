//! Declarative alignment manifests: SSSOM concordance and Merge-vs-Link rules (#2474).
//!
//! Two knowledge graphs keyed by disjoint identifier authorities (HGNC ids in
//! one, NCBI Gene ids in another) share no identifier string, so dedup on a
//! property cannot join them. A concordance — an SSSOM table of mappings
//! between the authorities — can. But not every mapping is identity: a gene
//! and the protein it encodes are related, not the same node, and a term and
//! its broader term are a hierarchy, not a merge.
//!
//! An `.sgalign.yaml` manifest says, in one reviewable file:
//!
//! - which **authorities** are in play, in priority order. The first is the
//!   *primary* authority: an equivalence class may hold at most one of its
//!   codes (see below), and a class is named after its highest-ranked code;
//! - which **concordance** files (SSSOM TSV) to read;
//! - which **sources** carry which authority's codes, as `(snapshot, label,
//!   key)`. A node value may be written as a CURIE (`HGNC:11998`) or as a local
//!   id (`11998`); both read as the same code;
//! - per-predicate **rules**: `merge`, `link` or `ignore`.
//!
//! # The relation algebra
//!
//! - `merge` is allowed only for `skos:exactMatch`. Codes joined by exact
//!   matches form equivalence classes; a node whose code is in a class is
//!   stamped with the class's canonical id in
//!   [`CANONICAL_PROPERTY`](super::mapping::CANONICAL_PROPERTY), which is passed
//!   as one more dedup key — the same path a reviewed entity mapping takes
//!   (#319). Dedup is per label, so a class spanning two sorts merges each sort
//!   with itself and never one sort into another.
//! - `link` materializes a typed edge instead. For `skos:exactMatch` it needs
//!   distinct `from_label` and `to_label` (a bridge between sorts, such as a
//!   foreign key from an episode to the concept it is coded as); every node of
//!   one with a code in a class is linked to every node of the other with a
//!   code in the same class. For other predicates each mapping row links the
//!   nodes of its subject (and the subject's exact class) to those of its
//!   object, subject to object.
//! - `ignore`, and any predicate without a rule, does nothing.
//!
//! # The primary-authority guard
//!
//! Exact matches are transitive, and real concordances contain errors: one bad
//! row can chain two distinct genes into one class, and from there a hairball.
//! While the classes are built, a union that would put two distinct codes of
//! the primary authority into one class is refused and recorded as an
//! [`AlignConflict`] instead. Rows are taken in manifest order, then file
//! order, so the outcome is deterministic.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::path::Path;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::format::SnapshotNode;
use super::mapping::CANONICAL_PROPERTY;
use crate::crosswalk::{Code, CrosswalkTable, Mapping, MappingPredicate};
use crate::graph::{EdgeType, GraphStore, Label, NodeId, PropertyValue};

/// The manifest format version this code reads.
pub const ALIGN_VERSION: u32 = 1;

/// An error in a manifest, a concordance file, or applying them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlignError(pub String);

impl fmt::Display for AlignError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for AlignError {}

fn err<T>(msg: impl Into<String>) -> Result<T, AlignError> {
    Err(AlignError(msg.into()))
}

// ───────────────────────────── the manifest ─────────────────────────────

/// One SSSOM file. `path` is relative to the manifest's directory.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConcordanceSpec {
    pub path: String,
    /// Stamped on every link made from this file.
    pub version: String,
    /// SPDX id of the file's licence (`CC0-1.0`). Recorded, not enforced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub license: Option<String>,
}

/// Nodes of `label` in snapshot `name` whose `key` holds a code of `authority`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceSpec {
    /// The import's name, compared case-insensitively; `*` for any snapshot.
    pub name: String,
    pub label: String,
    pub key: String,
    pub authority: String,
    /// Whether the code is the node's identity. `false` for records that only
    /// refer to a concept (a drug exposure, a variant): they are linked by an
    /// exactMatch `link` rule but never stamped, or two exposures of one drug
    /// would merge into one.
    #[serde(default = "yes", skip_serializing_if = "is_true")]
    pub merge: bool,
}

fn yes() -> bool {
    true
}

fn is_true(b: &bool) -> bool {
    *b
}

/// What a rule does with the mappings of its predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AlignAction {
    Merge,
    Link,
    Ignore,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleSpec {
    /// `skos:exactMatch`, `skos:closeMatch`, ... (or the bare word).
    pub predicate: String,
    pub action: AlignAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edge_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_label: Option<String>,
}

/// A parsed `.sgalign.yaml`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlignManifest {
    pub version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Priority order; the first is the primary authority.
    pub authorities: Vec<String>,
    pub concordance: Vec<ConcordanceSpec>,
    pub sources: Vec<SourceSpec>,
    pub rules: Vec<RuleSpec>,
}

/// A rule after validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rule {
    pub predicate: MappingPredicate,
    pub action: AlignAction,
    pub edge_type: Option<String>,
    pub from_label: Option<String>,
    pub to_label: Option<String>,
}

fn valid_edge_type(s: &str) -> bool {
    let mut chars = s.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

impl AlignManifest {
    /// Parse and check a manifest.
    pub fn from_yaml(text: &str) -> Result<Self, AlignError> {
        let m: AlignManifest = serde_yaml::from_str(text)
            .map_err(|e| AlignError(format!("alignment manifest is not valid: {e}")))?;
        m.rules()?;
        Ok(m)
    }

    /// The manifest's rules, checked against the relation algebra.
    pub fn rules(&self) -> Result<Vec<Rule>, AlignError> {
        if self.version != ALIGN_VERSION {
            return err(format!(
                "unsupported alignment manifest version {} (this build reads {ALIGN_VERSION})",
                self.version
            ));
        }
        if self.authorities.is_empty() {
            return err("`authorities` is empty: name at least the primary authority");
        }
        let mut seen = HashSet::new();
        for a in &self.authorities {
            let a = a.trim().to_uppercase();
            if a.is_empty() || a.contains(':') {
                return err(format!("authority {a:?} is not a CURIE prefix"));
            }
            if !seen.insert(a.clone()) {
                return err(format!("authority {a:?} is listed twice"));
            }
        }
        for c in &self.concordance {
            if c.path.trim().is_empty() || c.version.trim().is_empty() {
                return err("every concordance file needs a `path` and a `version`");
            }
        }
        let mut source_keys = HashSet::new();
        for s in &self.sources {
            if s.name.trim().is_empty() || s.label.trim().is_empty() || s.key.trim().is_empty() {
                return err("every source needs a `name`, a `label` and a `key`");
            }
            if !seen.contains(&s.authority.trim().to_uppercase()) {
                return err(format!(
                    "source {}:{}.{} names authority {:?}, which is not in `authorities`",
                    s.name, s.label, s.key, s.authority
                ));
            }
            if !source_keys.insert((s.name.trim().to_lowercase(), s.label.clone(), s.key.clone())) {
                return err(format!(
                    "source {}:{}.{} is declared twice",
                    s.name, s.label, s.key
                ));
            }
        }
        let mut rules = Vec::new();
        let mut merges = HashSet::new();
        for r in &self.rules {
            let Some(predicate) = MappingPredicate::parse(&r.predicate) else {
                return err(format!("rule names unknown predicate {:?}", r.predicate));
            };
            let p = predicate.as_str();
            match r.action {
                AlignAction::Merge => {
                    if predicate != MappingPredicate::Exact {
                        return err(format!(
                            "rule `{p}: merge` is refused: only skos:exactMatch is identity; \
                             use `link` for a related, broader or narrower concept"
                        ));
                    }
                    if r.edge_type.is_some() || r.from_label.is_some() || r.to_label.is_some() {
                        return err(format!(
                            "rule `{p}: merge` takes no edge_type, from_label or to_label"
                        ));
                    }
                    if !merges.insert(predicate) {
                        return err(format!("`{p}: merge` is declared twice"));
                    }
                }
                AlignAction::Link => {
                    match r.edge_type.as_deref() {
                        Some(t) if valid_edge_type(t) => {}
                        Some(t) => return err(format!("rule `{p}: link`: bad edge_type {t:?}")),
                        None => return err(format!("rule `{p}: link` needs an edge_type")),
                    }
                    if predicate == MappingPredicate::Exact {
                        match (&r.from_label, &r.to_label) {
                            (Some(a), Some(b)) if a != b => {}
                            _ => {
                                return err(
                                    "rule `skos:exactMatch: link` needs distinct from_label and \
                                     to_label: an exact match within one sort is a merge",
                                )
                            }
                        }
                    }
                }
                AlignAction::Ignore => {
                    if r.edge_type.is_some() {
                        return err(format!("rule `{p}: ignore` takes no edge_type"));
                    }
                }
            }
            rules.push(Rule {
                predicate,
                action: r.action,
                edge_type: r.edge_type.clone(),
                from_label: r.from_label.clone(),
                to_label: r.to_label.clone(),
            });
        }
        Ok(rules)
    }

    fn rank(&self, system: &str) -> usize {
        self.authorities
            .iter()
            .position(|a| a.trim().eq_ignore_ascii_case(system))
            .unwrap_or(usize::MAX)
    }
}

// ─────────────────────── concordance classes with the guard ───────────────────────

/// A union the primary-authority guard refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlignConflict {
    /// Concordance file the row came from.
    pub file: String,
    pub subject: Code,
    pub object: Code,
    /// The two primary-authority codes the union would have put in one class.
    pub primaries: (Code, Code),
}

impl fmt::Display for AlignConflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: {} exactMatch {} refused: it would join {} and {}",
            self.file, self.subject, self.object, self.primaries.0, self.primaries.1
        )
    }
}

/// Union-find over codes, refusing to join two primary-authority codes.
#[derive(Debug, Default)]
struct GuardedClasses {
    index: HashMap<Code, usize>,
    codes: Vec<Code>,
    parent: Vec<usize>,
    /// At each root: the class's primary-authority code, if it has one.
    primary: Vec<Option<Code>>,
}

impl GuardedClasses {
    fn intern(&mut self, c: &Code, primary: &str) -> usize {
        if let Some(&i) = self.index.get(c) {
            return i;
        }
        let i = self.codes.len();
        self.index.insert(c.clone(), i);
        self.codes.push(c.clone());
        self.parent.push(i);
        self.primary.push((c.system == primary).then(|| c.clone()));
        i
    }

    fn root(&mut self, mut i: usize) -> usize {
        while self.parent[i] != i {
            self.parent[i] = self.parent[self.parent[i]];
            i = self.parent[i];
        }
        i
    }

    /// Join the classes of `a` and `b`, or return the two primaries that forbid it.
    fn union(&mut self, a: &Code, b: &Code, primary: &str) -> Result<(), (Code, Code)> {
        let (ia, ib) = (self.intern(a, primary), self.intern(b, primary));
        let (ra, rb) = (self.root(ia), self.root(ib));
        if ra == rb {
            return Ok(());
        }
        match (&self.primary[ra], &self.primary[rb]) {
            (Some(pa), Some(pb)) if pa != pb => return Err((pa.clone(), pb.clone())),
            _ => {}
        }
        let (keep, gone) = if ra < rb { (ra, rb) } else { (rb, ra) };
        self.parent[gone] = keep;
        if self.primary[keep].is_none() {
            self.primary[keep] = self.primary[gone].take();
        }
        Ok(())
    }
}

/// A [`Mapping`] together with the concordance file version it came from.
#[derive(Debug, Clone)]
struct LinkRow {
    mapping: Mapping,
    version: String,
}

/// A manifest compiled against its concordance files, ready to apply.
#[derive(Debug, Clone)]
pub struct Alignment {
    manifest: AlignManifest,
    rules: Vec<Rule>,
    /// code -> class id
    class_of: HashMap<Code, usize>,
    /// class id -> sorted members
    members: Vec<Vec<Code>>,
    /// class id -> canonical code
    canonical: Vec<Code>,
    /// Non-exact rows some `link` rule applies to.
    link_rows: Vec<LinkRow>,
    conflicts: Vec<AlignConflict>,
    digest: String,
    mappings_read: usize,
}

/// What [`Alignment`] compiled, for a log line.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AlignSummary {
    pub mappings_read: usize,
    pub classes: usize,
    pub link_rows: usize,
    pub conflicts: usize,
}

impl Alignment {
    /// Read the manifest at `path` and the concordance files it names
    /// (relative to the manifest's directory).
    pub fn load(path: &Path) -> Result<Self, AlignError> {
        let read = |p: &Path| {
            std::fs::read_to_string(p)
                .map_err(|e| AlignError(format!("cannot read {}: {e}", p.display())))
        };
        let text = read(path)?;
        let manifest = AlignManifest::from_yaml(&text)
            .map_err(|e| AlignError(format!("{}: {e}", path.display())))?;
        let dir = path.parent().unwrap_or_else(|| Path::new("."));
        let mut files = Vec::new();
        for c in &manifest.concordance {
            files.push(read(&dir.join(&c.path))?);
        }
        Self::build(&text, &files)
    }

    /// Compile from the manifest text and the text of each concordance file,
    /// in the order the manifest lists them.
    pub fn build(manifest_text: &str, concordance: &[String]) -> Result<Self, AlignError> {
        let manifest = AlignManifest::from_yaml(manifest_text)?;
        let rules = manifest.rules()?;
        if concordance.len() != manifest.concordance.len() {
            return err(format!(
                "manifest names {} concordance file(s), {} given",
                manifest.concordance.len(),
                concordance.len()
            ));
        }
        let primary = manifest.authorities[0].trim().to_uppercase();
        let merge_exact = rules
            .iter()
            .any(|r| r.predicate == MappingPredicate::Exact && r.action != AlignAction::Ignore);
        let linked: BTreeSet<MappingPredicate> = rules
            .iter()
            .filter(|r| r.action == AlignAction::Link && r.predicate != MappingPredicate::Exact)
            .map(|r| r.predicate)
            .collect();

        let mut all = Sha256::new();
        all.update(format!("{:x}\n", Sha256::digest(manifest_text.as_bytes())).as_bytes());
        let mut classes = GuardedClasses::default();
        let mut conflicts = Vec::new();
        let mut link_rows = Vec::new();
        let mut mappings_read = 0;
        for (spec, text) in manifest.concordance.iter().zip(concordance) {
            all.update(format!("{:x}\n", Sha256::digest(text.as_bytes())).as_bytes());
            let table = CrosswalkTable::from_tsv(spec.version.clone(), text)
                .map_err(|e| AlignError(format!("{}: {e}", spec.path)))?;
            for m in table.mappings() {
                mappings_read += 1;
                if m.predicate == MappingPredicate::Exact {
                    if !merge_exact {
                        continue;
                    }
                    if let Err(primaries) = classes.union(&m.subject, &m.object, &primary) {
                        conflicts.push(AlignConflict {
                            file: spec.path.clone(),
                            subject: m.subject.clone(),
                            object: m.object.clone(),
                            primaries,
                        });
                    }
                } else if linked.contains(&m.predicate) {
                    link_rows.push(LinkRow {
                        mapping: m.clone(),
                        version: spec.version.clone(),
                    });
                }
            }
        }

        // Number classes by their smallest member, so ids do not depend on hash order.
        let mut by_root: BTreeMap<usize, Vec<Code>> = BTreeMap::new();
        for i in 0..classes.codes.len() {
            let r = classes.root(i);
            by_root.entry(r).or_default().push(classes.codes[i].clone());
        }
        let mut groups: Vec<Vec<Code>> = by_root
            .into_values()
            .map(|mut v| {
                v.sort();
                v
            })
            .collect();
        groups.sort();
        let mut class_of = HashMap::new();
        let mut canonical = Vec::new();
        for (id, group) in groups.iter().enumerate() {
            for c in group {
                class_of.insert(c.clone(), id);
            }
            let best = group
                .iter()
                .min_by(|a, b| {
                    manifest
                        .rank(&a.system)
                        .cmp(&manifest.rank(&b.system))
                        .then_with(|| a.cmp(b))
                })
                .cloned()
                .unwrap_or_else(|| group[0].clone());
            canonical.push(best);
        }

        Ok(Alignment {
            manifest,
            rules,
            class_of,
            members: groups,
            canonical,
            link_rows,
            conflicts,
            digest: format!("sha256:{:x}", all.finalize()),
            mappings_read,
        })
    }

    pub fn manifest(&self) -> &AlignManifest {
        &self.manifest
    }

    pub fn rules(&self) -> &[Rule] {
        &self.rules
    }

    /// Unions the primary-authority guard refused.
    pub fn conflicts(&self) -> &[AlignConflict] {
        &self.conflicts
    }

    /// One hash over the manifest and every concordance file, in order. Record
    /// it with any number the aligned graph produces.
    pub fn digest(&self) -> &str {
        &self.digest
    }

    pub fn summary(&self) -> AlignSummary {
        AlignSummary {
            mappings_read: self.mappings_read,
            classes: self.members.len(),
            link_rows: self.link_rows.len(),
            conflicts: self.conflicts.len(),
        }
    }

    fn merges(&self) -> bool {
        self.rules
            .iter()
            .any(|r| r.predicate == MappingPredicate::Exact && r.action == AlignAction::Merge)
    }

    /// The canonical id of the class `code` is in, if a concordance names it.
    pub fn canonical(&self, code: &Code) -> Option<&Code> {
        self.class_of.get(code).map(|&i| &self.canonical[i])
    }

    /// The caller's dedup keys plus [`CANONICAL_PROPERTY`], when the manifest merges.
    pub fn dedup_keys<'a>(&self, keys: &[&'a str]) -> Vec<&'a str> {
        let mut out = keys.to_vec();
        if self.merges() && !out.contains(&CANONICAL_PROPERTY) {
            out.push(CANONICAL_PROPERTY);
        }
        out
    }

    /// The rewrite to pass to [`super::import_tenant_with_node_rewrite`] for the
    /// snapshot called `source`. Does nothing unless an exactMatch rule merges.
    pub fn rewriter(&self, source: &str) -> AlignRewriter<'_> {
        let source = source.trim().to_lowercase();
        let specs = if self.merges() {
            self.manifest
                .sources
                .iter()
                .filter(|s| {
                    let n = s.name.trim().to_lowercase();
                    s.merge && (n == source || n == "*")
                })
                .collect()
        } else {
            Vec::new()
        };
        AlignRewriter {
            alignment: self,
            specs,
            stamped: Cell::new(0),
            ambiguous: Cell::new(0),
        }
    }
}

/// The code a property value names under `authority`, or `None` if it names
/// none or names another authority's.
fn code_of(authority: &str, value: &str) -> Option<Code> {
    if value.trim().is_empty() {
        return None;
    }
    let code = Code::new(authority, value);
    // `Code::new` strips a repeated prefix; one still there is another
    // authority's (`MESH:D003924` under `MONDO`).
    if let Some(inner) = Code::parse(&code.value) {
        if inner.system != code.system {
            return None;
        }
    }
    Some(code)
}

fn json_text(v: &serde_json::Value) -> Option<String> {
    match v {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn property_text(v: &PropertyValue) -> Option<String> {
    match v {
        PropertyValue::String(s) => Some(s.clone()),
        PropertyValue::Integer(i) => Some(i.to_string()),
        _ => None,
    }
}

/// Stamps nodes whose code is in an exact class with the class's canonical id.
pub struct AlignRewriter<'a> {
    alignment: &'a Alignment,
    specs: Vec<&'a SourceSpec>,
    stamped: Cell<u64>,
    ambiguous: Cell<u64>,
}

/// What an [`AlignRewriter`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AlignRewriteStats {
    pub stamped: u64,
    /// Nodes whose codes name two classes, or that already carried a different
    /// canonical id (from a reviewed mapping file); left as they were.
    pub ambiguous: u64,
}

impl AlignRewriter<'_> {
    pub fn apply(&self, node: &mut SnapshotNode) {
        let mut found: BTreeSet<&Code> = BTreeSet::new();
        for spec in &self.specs {
            if !node.labels.iter().any(|l| l == &spec.label) {
                continue;
            }
            let Some(text) = node.props.get(&spec.key).and_then(json_text) else {
                continue;
            };
            if let Some(c) = code_of(&spec.authority, &text)
                .as_ref()
                .and_then(|c| self.alignment.canonical(c))
            {
                found.insert(c);
            }
        }
        if found.is_empty() {
            return;
        }
        let canonical = match found.len() {
            1 => found
                .into_iter()
                .next()
                .map(|c| c.to_string())
                .unwrap_or_default(),
            _ => {
                self.ambiguous.set(self.ambiguous.get() + 1);
                return;
            }
        };
        match node.props.get(CANONICAL_PROPERTY) {
            Some(serde_json::Value::String(s)) if s == &canonical => {}
            Some(_) => {
                self.ambiguous.set(self.ambiguous.get() + 1);
                return;
            }
            None => {
                node.props.insert(
                    CANONICAL_PROPERTY.to_string(),
                    serde_json::Value::String(canonical),
                );
            }
        }
        self.stamped.set(self.stamped.get() + 1);
    }

    pub fn stats(&self) -> AlignRewriteStats {
        AlignRewriteStats {
            stamped: self.stamped.get(),
            ambiguous: self.ambiguous.get(),
        }
    }
}

// ───────────────────────────── links ─────────────────────────────

/// What [`Alignment::materialize_links`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LinkReport {
    /// Edges created, by edge type.
    pub edges: BTreeMap<String, usize>,
    /// Edges skipped because the store already had one of that type between the pair.
    pub existing: usize,
}

impl LinkReport {
    pub fn total(&self) -> usize {
        self.edges.values().sum()
    }
}

impl Alignment {
    /// Nodes carrying each code, through the manifest's sources.
    fn node_codes(&self, store: &GraphStore) -> HashMap<Code, Vec<(NodeId, String)>> {
        let mut out: HashMap<Code, Vec<(NodeId, String)>> = HashMap::new();
        let mut seen = HashSet::new();
        for s in &self.manifest.sources {
            // Sources are told apart by name only at import; afterwards a
            // (label, key, authority) triple is what identifies a code.
            if !seen.insert((&s.label, &s.key, s.authority.trim().to_uppercase())) {
                continue;
            }
            let Some(ids) = store.nodes_with_label(&Label::new(s.label.as_str())) else {
                continue;
            };
            let mut ids: Vec<NodeId> = ids.iter().copied().collect();
            ids.sort();
            for id in ids {
                let Some(text) = store
                    .node_property(id, &s.key)
                    .as_ref()
                    .and_then(property_text)
                else {
                    continue;
                };
                if let Some(c) = code_of(&s.authority, &text) {
                    out.entry(c).or_default().push((id, s.label.clone()));
                }
            }
        }
        for v in out.values_mut() {
            v.sort();
            v.dedup();
        }
        out
    }

    /// Codes standing for the same concept as `code`: its exact class, or itself.
    fn class_codes<'a>(&'a self, code: &'a Code) -> Vec<&'a Code> {
        match self.class_of.get(code) {
            Some(&i) => self.members[i].iter().collect(),
            None => vec![code],
        }
    }

    /// Materialize every `link` rule's edges into `store`. Run after import, so
    /// that merged nodes are linked once. Deterministic, and idempotent: an
    /// edge of the rule's type already between a pair is not created again.
    pub fn materialize_links(
        &self,
        store: &mut GraphStore,
    ) -> Result<LinkReport, crate::graph::GraphError> {
        let mut report = LinkReport::default();
        let links: Vec<&Rule> = self
            .rules
            .iter()
            .filter(|r| r.action == AlignAction::Link)
            .collect();
        if links.is_empty() {
            return Ok(report);
        }
        let nodes = self.node_codes(store);
        let pick = |codes: &[&Code], label: &Option<String>| -> Vec<NodeId> {
            let mut v: Vec<NodeId> = codes
                .iter()
                .filter_map(|c| nodes.get(*c))
                .flatten()
                .filter(|(_, l)| label.as_ref().is_none_or(|want| want == l))
                .map(|(id, _)| *id)
                .collect();
            v.sort();
            v.dedup();
            v
        };

        // (from, to, edge type, predicate, justification, version)
        let mut planned: Vec<(NodeId, NodeId, String, &'static str, String, String)> = Vec::new();
        for rule in &links {
            let Some(edge_type) = rule.edge_type.clone() else {
                continue;
            };
            if rule.predicate == MappingPredicate::Exact {
                let version = self
                    .manifest
                    .concordance
                    .iter()
                    .map(|c| c.version.as_str())
                    .collect::<Vec<_>>()
                    .join(",");
                for class in &self.members {
                    let codes: Vec<&Code> = class.iter().collect();
                    let from = pick(&codes, &rule.from_label);
                    let to = pick(&codes, &rule.to_label);
                    for &f in &from {
                        for &t in &to {
                            planned.push((
                                f,
                                t,
                                edge_type.clone(),
                                rule.predicate.as_str(),
                                String::new(),
                                version.clone(),
                            ));
                        }
                    }
                }
            } else {
                for row in self
                    .link_rows
                    .iter()
                    .filter(|r| r.mapping.predicate == rule.predicate)
                {
                    let from = pick(&self.class_codes(&row.mapping.subject), &rule.from_label);
                    let to = pick(&self.class_codes(&row.mapping.object), &rule.to_label);
                    for &f in &from {
                        for &t in &to {
                            planned.push((
                                f,
                                t,
                                edge_type.clone(),
                                rule.predicate.as_str(),
                                row.mapping.source.clone(),
                                row.version.clone(),
                            ));
                        }
                    }
                }
            }
        }

        let mut made: HashSet<(NodeId, NodeId, String)> = HashSet::new();
        for (from, to, edge_type, predicate, justification, version) in planned {
            if from == to || !made.insert((from, to, edge_type.clone())) {
                continue;
            }
            let et = EdgeType::new(edge_type.as_str());
            if !store.edges_between(from, to, Some(&et)).is_empty() {
                report.existing += 1;
                continue;
            }
            let e = store.create_edge(from, to, et)?;
            store.set_edge_property(e, "mapping_predicate", predicate)?;
            if !justification.is_empty() {
                store.set_edge_property(e, "mapping_justification", justification.as_str())?;
            }
            store.set_edge_property(e, "concordance_version", version.as_str())?;
            store.set_edge_property(e, crate::provenance::SOURCE_VERSION, version.as_str())?;
            store.set_edge_property(e, "alignment_digest", self.digest.as_str())?;
            *report.edges.entry(edge_type).or_default() += 1;
        }
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{export_tenant, import_tenant_with_node_rewrite, MergeEdges};

    const MANIFEST: &str = include_str!("../../tests/fixtures/align/genes.sgalign.yaml");
    const SSSOM: &str = include_str!("../../tests/fixtures/align/hgnc_ncbigene_mesh.sssom.tsv");

    fn alignment() -> Alignment {
        Alignment::build(MANIFEST, &[SSSOM.to_string()]).unwrap()
    }

    fn c(s: &str) -> Code {
        Code::parse(s).unwrap()
    }

    enum V<'a> {
        S(&'a str),
        I(i64),
    }

    fn snapshot(nodes: &[(&str, &[(&str, V<'_>)])]) -> Vec<u8> {
        let mut store = GraphStore::new();
        for (label, props) in nodes {
            let id = store.create_node(*label);
            let n = store.get_node_mut(id).unwrap();
            for (k, v) in *props {
                let v = match v {
                    V::S(s) => PropertyValue::String(s.to_string()),
                    V::I(i) => PropertyValue::Integer(*i),
                };
                n.set_property(*k, v);
            }
        }
        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();
        buf
    }

    fn hgnc() -> Vec<u8> {
        snapshot(&[
            (
                "Gene",
                &[("hgnc_id", V::S("HGNC:11998")), ("symbol", V::S("TP53"))],
            ),
            (
                "Gene",
                &[("hgnc_id", V::S("HGNC:1100")), ("symbol", V::S("BRCA1"))],
            ),
        ])
    }

    /// NCBI Gene ids as bare integers: no string overlap with HGNC at all.
    fn ncbi() -> Vec<u8> {
        snapshot(&[
            ("Gene", &[("gene_id", V::I(7157))]),
            ("Gene", &[("gene_id", V::I(672))]),
            ("Gene", &[("gene_id", V::I(999999))]),
        ])
    }

    fn proteins() -> Vec<u8> {
        snapshot(&[
            ("Protein", &[("accession", V::S("P04637"))]),
            ("Protein", &[("accession", V::S("P38398"))]),
        ])
    }

    fn mesh() -> Vec<u8> {
        snapshot(&[
            (
                "MeSHTerm",
                &[
                    ("mesh_id", V::S("D003924")),
                    ("name", V::S("Diabetes Mellitus, Type 2")),
                ],
            ),
            (
                "MeSHTerm",
                &[
                    ("mesh_id", V::S("D003920")),
                    ("name", V::S("Diabetes Mellitus")),
                ],
            ),
        ])
    }

    fn load(a: &Alignment, sources: &[(&str, Vec<u8>)]) -> (GraphStore, Vec<AlignRewriteStats>) {
        let keys = a.dedup_keys(&["hgnc_id"]);
        let mut store = GraphStore::new();
        let mut stats = Vec::new();
        for (name, bytes) in sources {
            let rw = a.rewriter(name);
            import_tenant_with_node_rewrite(
                &mut store,
                &bytes[..],
                &keys,
                false,
                MergeEdges::default(),
                &|n| rw.apply(n),
            )
            .unwrap();
            stats.push(rw.stats());
        }
        (store, stats)
    }

    fn count(store: &GraphStore, label: &str) -> usize {
        store
            .nodes_with_label(&Label::new(label))
            .map(|s| s.len())
            .unwrap_or(0)
    }

    fn edges_of_type(store: &GraphStore, t: &str) -> Vec<(NodeId, NodeId)> {
        let mut out = Vec::new();
        for n in store.all_nodes() {
            for e in store.get_outgoing_edges(n.id) {
                if e.edge_type.as_str() == t {
                    out.push((e.source, e.target));
                }
            }
        }
        out.sort();
        out
    }

    #[test]
    fn the_fixture_manifest_parses() {
        let a = alignment();
        assert_eq!(a.manifest().authorities[0], "HGNC");
        let s = a.summary();
        assert_eq!(s.mappings_read, 8);
        assert_eq!(s.link_rows, 3);
        assert_eq!(
            s.conflicts,
            1,
            "the fixture carries one bad row: {:?}",
            a.conflicts()
        );
    }

    #[test]
    fn exact_matches_merge_disjoint_authorities() {
        let a = alignment();
        let (store, stats) = load(&a, &[("HGNC", hgnc()), ("NCBI", ncbi())]);
        // TP53 and BRCA1 meet across HGNC and NCBI Gene; 999999 has no mapping.
        assert_eq!(count(&store, "Gene"), 3);
        assert_eq!(stats[0].stamped, 2);
        assert_eq!(stats[1].stamped, 2);
        let tp53 = store
            .all_nodes()
            .into_iter()
            .find(|n| {
                store.node_property(n.id, CANONICAL_PROPERTY)
                    == Some(PropertyValue::String("HGNC:11998".into()))
            })
            .map(|n| n.id)
            .expect("TP53 is named after its primary-authority code");
        assert_eq!(
            store.node_property(tp53, "symbol"),
            Some(PropertyValue::String("TP53".into()))
        );
        assert_eq!(
            store.node_property(tp53, "gene_id"),
            Some(PropertyValue::Integer(7157))
        );
    }

    #[test]
    fn the_primary_authority_guard_refuses_a_hairball() {
        let a = alignment();
        let conflict = &a.conflicts()[0];
        assert_eq!(conflict.primaries, (c("HGNC:1100"), c("HGNC:11998")));
        // The bad row did not join the two genes.
        assert_ne!(
            a.canonical(&c("NCBIGENE:672")),
            a.canonical(&c("NCBIGENE:7157"))
        );
        assert_eq!(
            a.canonical(&c("ENSEMBL:ENSG00000141510")),
            Some(&c("HGNC:11998"))
        );
    }

    #[test]
    fn exact_link_bridges_sorts_without_merging_them() {
        let a = alignment();
        let (mut store, _) = load(
            &a,
            &[("HGNC", hgnc()), ("NCBI", ncbi()), ("UniProt", proteins())],
        );
        assert_eq!(count(&store, "Gene"), 3);
        assert_eq!(count(&store, "Protein"), 2);
        let report = a.materialize_links(&mut store).unwrap();
        assert_eq!(report.edges.get("ENCODES"), Some(&2));
        let encodes = edges_of_type(&store, "ENCODES");
        for (from, to) in &encodes {
            assert!(store
                .get_node(*from)
                .unwrap()
                .has_label(&Label::new("Gene")));
            assert!(store
                .get_node(*to)
                .unwrap()
                .has_label(&Label::new("Protein")));
        }
        // Running it again adds nothing.
        let again = a.materialize_links(&mut store).unwrap();
        assert_eq!(again.total(), 0);
        assert_eq!(again.existing, 2);
        assert_eq!(edges_of_type(&store, "ENCODES"), encodes);
    }

    #[test]
    fn exact_link_is_a_foreign_key_and_never_merges_the_referrers() {
        let a = alignment();
        let variants = snapshot(&[
            (
                "Variant",
                &[("rsid", V::S("rs28934578")), ("gene_id", V::I(7157))],
            ),
            (
                "Variant",
                &[
                    ("rsid", V::S("rs11540652")),
                    ("gene_id", V::S("NCBIGene:7157")),
                ],
            ),
            (
                "Variant",
                &[("rsid", V::S("rs80357906")), ("gene_id", V::I(672))],
            ),
        ]);
        let (mut store, stats) = load(
            &a,
            &[("HGNC", hgnc()), ("NCBI", ncbi()), ("ClinVar", variants)],
        );
        // Two variants of TP53 stay two variants: `merge: false`.
        assert_eq!(count(&store, "Variant"), 3);
        assert_eq!(stats[2].stamped, 0);
        let report = a.materialize_links(&mut store).unwrap();
        assert_eq!(report.edges.get("IN_GENE"), Some(&3));
        let in_gene = edges_of_type(&store, "IN_GENE");
        let targets: BTreeSet<Option<PropertyValue>> = in_gene
            .iter()
            .map(|(_, to)| store.node_property(*to, "hgnc_id"))
            .collect();
        assert_eq!(
            targets,
            BTreeSet::from([
                Some(PropertyValue::String("HGNC:11998".into())),
                Some(PropertyValue::String("HGNC:1100".into())),
            ])
        );
    }

    #[test]
    fn broad_match_links_and_never_merges() {
        let a = alignment();
        let (mut store, _) = load(&a, &[("MeSH", mesh())]);
        assert_eq!(count(&store, "MeSHTerm"), 2);
        let report = a.materialize_links(&mut store).unwrap();
        assert_eq!(report.edges.get("IS_A"), Some(&1));
        let (from, to) = edges_of_type(&store, "IS_A")[0];
        assert_eq!(
            store.node_property(from, "mesh_id"),
            Some(PropertyValue::String("D003924".into()))
        );
        assert_eq!(
            store.node_property(to, "mesh_id"),
            Some(PropertyValue::String("D003920".into()))
        );
        let e = store.edges_between(from, to, Some(&EdgeType::new("IS_A")))[0];
        assert_eq!(
            store.edge_property(e, "mapping_predicate"),
            Some(PropertyValue::String("skos:broadMatch".into()))
        );
        assert_eq!(
            store.edge_property(e, "concordance_version"),
            Some(PropertyValue::String("fixture-2026-12".into()))
        );
    }

    #[test]
    fn the_same_inputs_give_the_same_graph() {
        let run = || {
            let a = alignment();
            let (mut store, _) = load(
                &a,
                &[
                    ("HGNC", hgnc()),
                    ("NCBI", ncbi()),
                    ("UniProt", proteins()),
                    ("MeSH", mesh()),
                ],
            );
            a.materialize_links(&mut store).unwrap();
            (
                a.digest().to_string(),
                store.all_nodes().len(),
                edges_of_type(&store, "ENCODES"),
            )
        };
        assert_eq!(run(), run());
    }

    #[test]
    fn without_a_merge_rule_nothing_is_stamped() {
        let manifest = MANIFEST.replace("action: merge", "action: ignore");
        let a = Alignment::build(&manifest, &[SSSOM.to_string()]).unwrap();
        assert_eq!(a.dedup_keys(&["hgnc_id"]), vec!["hgnc_id"]);
        let (store, stats) = load(&a, &[("HGNC", hgnc()), ("NCBI", ncbi())]);
        assert_eq!(count(&store, "Gene"), 5);
        assert_eq!(stats[0].stamped + stats[1].stamped, 0);
    }

    fn manifest_with_rules(rules: &str) -> String {
        format!("version: 1\nauthorities: [HGNC]\nconcordance: []\nsources: []\nrules:\n{rules}")
    }

    #[test]
    fn the_relation_algebra_is_enforced() {
        let refused = [
            // Only exactMatch is identity.
            "  - {predicate: skos:broadMatch, action: merge}\n",
            "  - {predicate: skos:closeMatch, action: merge}\n",
            // An exact match within one sort is a merge, not a link.
            "  - {predicate: skos:exactMatch, action: link, edge_type: SAME}\n",
            "  - {predicate: skos:exactMatch, action: link, edge_type: X, from_label: A, to_label: A}\n",
            // A link needs a well-formed edge type.
            "  - {predicate: skos:closeMatch, action: link}\n",
            "  - {predicate: skos:closeMatch, action: link, edge_type: 'CLOSE MATCH'}\n",
            "  - {predicate: skos:wibbleMatch, action: link, edge_type: X}\n",
            "  - {predicate: skos:exactMatch, action: merge, edge_type: X}\n",
        ];
        for r in refused {
            assert!(
                AlignManifest::from_yaml(&manifest_with_rules(r)).is_err(),
                "should refuse {r}"
            );
        }
        let ok = "  - {predicate: skos:exactMatch, action: merge}\n  - {predicate: closeMatch, action: link, edge_type: CLOSE_MATCH}\n";
        assert!(AlignManifest::from_yaml(&manifest_with_rules(ok)).is_ok());
    }

    #[test]
    fn bad_manifests_are_refused() {
        // Unknown field: a typo must not be silently ignored.
        assert!(AlignManifest::from_yaml(
            "version: 1\nauthorities: [HGNC]\nconcordance: []\nsources: []\nrules: []\nrulez: []\n"
        )
        .is_err());
        assert!(AlignManifest::from_yaml(
            "version: 2\nauthorities: [HGNC]\nconcordance: []\nsources: []\nrules: []\n"
        )
        .is_err());
        assert!(AlignManifest::from_yaml(
            "version: 1\nauthorities: []\nconcordance: []\nsources: []\nrules: []\n"
        )
        .is_err());
        // A source's authority must be ranked.
        assert!(AlignManifest::from_yaml(
            "version: 1\nauthorities: [HGNC]\nconcordance: []\nsources:\n  - {name: x, label: Gene, key: id, authority: ENSEMBL}\nrules: []\n"
        )
        .is_err());
        // The concordance files given must match the manifest.
        assert!(Alignment::build(MANIFEST, &[]).is_err());
    }

    #[test]
    fn values_read_as_curie_or_local_id() {
        assert_eq!(code_of("HGNC", "HGNC:11998"), Some(c("HGNC:11998")));
        assert_eq!(code_of("HGNC", "11998"), Some(c("HGNC:11998")));
        assert_eq!(code_of("hgnc", " hgnc:11998 "), Some(c("HGNC:11998")));
        assert_eq!(code_of("MONDO", "MESH:D003924"), None);
        assert_eq!(code_of("HGNC", "  "), None);
    }
}

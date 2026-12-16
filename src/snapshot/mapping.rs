//! Reviewable entity mappings: a prep phase that proposes, a merge phase that applies (#319).
//!
//! Matching entities across vocabularies is semantic (`Diabetes Mellitus, Type 2`
//! against `type 2 diabetes mellitus`, a FAERS drug name against a ChEMBL id), but a
//! federated benchmark graph has to be reproducible. So the two are split:
//!
//! - **Prep** reads the *distinct values* of chosen properties from the snapshots
//!   (not the nodes: millions of `Condition` nodes are ~1e5 condition strings),
//!   groups them with deterministic matchers, optionally asks a pluggable
//!   [`MappingProposer`] (an LLM, say) about the values left over, and writes a
//!   [`MappingFile`]. Every entry carries its provenance (method, confidence,
//!   model, evidence) and a `decision` that starts as `pending`.
//! - A person reviews the file and sets `decision: accepted` or `rejected`.
//! - **Merge** loads one or more files ([`MappingSet`]), keeps only `accepted`
//!   entries, and stamps matching nodes with [`CANONICAL_PROPERTY`] during import
//!   ([`NodeRewriter`]). That property is passed as one more dedup key, so the
//!   existing dedup path does the merging. Nothing in the merge phase calls a
//!   model or depends on anything but the snapshots, the mapping files, the dedup
//!   keys and the import order.
//!
//! The file is YAML, written in a canonical order (entries sorted, members sorted)
//! so a regenerated file diffs cleanly against the reviewed one, and
//! [`MappingFile::carry_over_reviews`] keeps the decisions already made on entries
//! that did not change.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::io::{BufReader, Read, Write};
use std::path::Path;

use flate2::read::GzDecoder;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::format::SnapshotNode;
use super::{BoundedLines, MAX_LINE_BYTES};

/// The mapping file format version this code reads and writes.
pub const MAPPING_VERSION: u32 = 1;

/// The node property an accepted mapping stamps with the cluster's canonical id.
///
/// Add it to the dedup keys of the import (see [`MappingIndex::dedup_keys`]); it
/// stays on the merged node, so `MATCH (n {__canonical: 'CHEMBL1431'})` finds the
/// node a mapping produced.
pub const CANONICAL_PROPERTY: &str = "__canonical";

/// Member `source` that matches a node from any snapshot.
pub const ANY_SOURCE: &str = "*";

/// An error in a mapping file or in applying one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappingError(pub String);

impl fmt::Display for MappingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for MappingError {}

fn err<T>(msg: impl Into<String>) -> Result<T, MappingError> {
    Err(MappingError(msg.into()))
}

/// What a reviewer decided about one entry. Only `accepted` entries are merged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Decision {
    #[default]
    Pending,
    Accepted,
    Rejected,
}

/// Where an entry came from and how sure its producer was.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Provenance {
    /// `exact_value`, `normalized_name`, `llm`, `manual`, `umls`, ...
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confidence: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<String>,
}

impl Provenance {
    pub fn manual() -> Self {
        Provenance {
            method: "manual".into(),
            confidence: None,
            model: None,
            evidence: None,
        }
    }
}

/// How the file as a whole was produced.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Generated {
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_version: Option<u32>,
    /// Left to the caller: a timestamp written by default would make every
    /// regeneration differ from the last one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
}

/// A schema-level entry: nodes labelled with any alias also get `canonical` (#317).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LabelEquivalence {
    pub canonical: String,
    pub aliases: Vec<String>,
    pub provenance: Provenance,
    #[serde(default)]
    pub decision: Decision,
    #[serde(default)]
    pub reviewed_by: Option<String>,
}

/// One source value that belongs to a cluster: nodes of `source` carrying the
/// cluster's label whose `key` equals `value` (trimmed, case-folded, as dedup
/// compares values).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Member {
    pub source: String,
    pub key: String,
    pub value: String,
}

/// An instance-level entry: one concept, one canonical id, many source members.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EntityMapping {
    /// Prefer a real ontology id (`MONDO:0005148`, `CHEMBL1431`) where one exists.
    pub canonical: String,
    pub label: String,
    pub members: Vec<Member>,
    pub provenance: Provenance,
    #[serde(default)]
    pub decision: Decision,
    #[serde(default)]
    pub reviewed_by: Option<String>,
}

impl EntityMapping {
    /// Same concept, same members: the identity regeneration compares on.
    fn same_cluster(&self, other: &EntityMapping) -> bool {
        self.label == other.label && self.canonical == other.canonical && {
            let a: BTreeSet<&Member> = self.members.iter().collect();
            let b: BTreeSet<&Member> = other.members.iter().collect();
            a == b
        }
    }
}

/// The mapping artifact: what prep writes, a person reviews, and merge reads.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MappingFile {
    pub version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated: Option<Generated>,
    #[serde(default)]
    pub label_equivalences: Vec<LabelEquivalence>,
    #[serde(default)]
    pub entity_mappings: Vec<EntityMapping>,
}

impl Default for MappingFile {
    fn default() -> Self {
        MappingFile {
            version: MAPPING_VERSION,
            generated: None,
            label_equivalences: Vec::new(),
            entity_mappings: Vec::new(),
        }
    }
}

fn round_confidence(c: f64) -> f64 {
    (c * 10_000.0).round() / 10_000.0
}

impl MappingFile {
    /// Parse and check a mapping file.
    pub fn from_yaml(text: &str) -> Result<Self, MappingError> {
        let file: MappingFile = serde_yaml::from_str(text)
            .map_err(|e| MappingError(format!("mapping file is not valid: {e}")))?;
        file.check()?;
        Ok(file)
    }

    pub fn read(path: &Path) -> Result<Self, MappingError> {
        let text = std::fs::read_to_string(path).map_err(|e| {
            MappingError(format!("cannot read mapping file {}: {e}", path.display()))
        })?;
        Self::from_yaml(&text).map_err(|e| MappingError(format!("{}: {e}", path.display())))
    }

    /// The file in canonical order, as YAML.
    pub fn to_yaml(&self) -> Result<String, MappingError> {
        let mut file = self.clone();
        file.canonicalize();
        serde_yaml::to_string(&file)
            .map_err(|e| MappingError(format!("cannot write mapping file: {e}")))
    }

    pub fn write(&self, path: &Path) -> Result<(), MappingError> {
        let text = self.to_yaml()?;
        std::fs::write(path, text)
            .map_err(|e| MappingError(format!("cannot write mapping file {}: {e}", path.display())))
    }

    fn check(&self) -> Result<(), MappingError> {
        if self.version != MAPPING_VERSION {
            return err(format!(
                "unsupported mapping version {} (this build reads {MAPPING_VERSION})",
                self.version
            ));
        }
        for eq in &self.label_equivalences {
            if eq.canonical.trim().is_empty() || eq.aliases.iter().any(|a| a.trim().is_empty()) {
                return err(format!(
                    "label equivalence {:?} has an empty label",
                    eq.canonical
                ));
            }
            check_confidence(&eq.provenance, &eq.canonical)?;
        }
        for m in &self.entity_mappings {
            if m.canonical.trim().is_empty() || m.label.trim().is_empty() {
                return err(format!(
                    "entity mapping {:?} needs a canonical id and a label",
                    m.canonical
                ));
            }
            if m.members.is_empty() {
                return err(format!("entity mapping {:?} has no members", m.canonical));
            }
            if m.members
                .iter()
                .any(|x| x.source.trim().is_empty() || x.key.trim().is_empty())
            {
                return err(format!(
                    "entity mapping {:?} has a member without source or key",
                    m.canonical
                ));
            }
            check_confidence(&m.provenance, &m.canonical)?;
        }
        Ok(())
    }

    /// Sort everything into the order the file is written in, so two files with
    /// the same content are byte-identical and a regeneration diffs by entry.
    pub fn canonicalize(&mut self) {
        for eq in &mut self.label_equivalences {
            eq.aliases.sort();
            eq.aliases.dedup();
            eq.provenance.confidence = eq.provenance.confidence.map(round_confidence);
        }
        self.label_equivalences.sort_by(|a, b| {
            a.canonical
                .cmp(&b.canonical)
                .then_with(|| a.aliases.cmp(&b.aliases))
        });
        for m in &mut self.entity_mappings {
            m.members.sort();
            m.members.dedup();
            m.provenance.confidence = m.provenance.confidence.map(round_confidence);
        }
        self.entity_mappings.sort_by(|a, b| {
            (a.label.as_str(), a.canonical.as_str(), &a.members).cmp(&(
                b.label.as_str(),
                b.canonical.as_str(),
                &b.members,
            ))
        });
    }

    /// Keep the review of a previous version of this file (#319).
    ///
    /// Every entry here that is the same cluster as an entry in `previous`
    /// (same label, canonical and members) takes that entry's decision and
    /// reviewer. Entries `previous` had with `method: manual` and that prep did
    /// not produce again are kept as they were: they are someone's work, not a
    /// generated proposal. Returns how many decisions were carried over.
    pub fn carry_over_reviews(&mut self, previous: &MappingFile) -> usize {
        let mut carried = 0;
        for m in &mut self.entity_mappings {
            if let Some(old) = previous.entity_mappings.iter().find(|o| o.same_cluster(m)) {
                if old.decision != Decision::Pending {
                    m.decision = old.decision;
                    m.reviewed_by = old.reviewed_by.clone();
                    carried += 1;
                }
            }
        }
        for eq in &mut self.label_equivalences {
            if let Some(old) = previous
                .label_equivalences
                .iter()
                .find(|o| o.canonical == eq.canonical && sorted(&o.aliases) == sorted(&eq.aliases))
            {
                if old.decision != Decision::Pending {
                    eq.decision = old.decision;
                    eq.reviewed_by = old.reviewed_by.clone();
                    carried += 1;
                }
            }
        }
        for old in &previous.entity_mappings {
            if old.provenance.method == "manual"
                && !self.entity_mappings.iter().any(|m| m.same_cluster(old))
            {
                self.entity_mappings.push(old.clone());
            }
        }
        for old in &previous.label_equivalences {
            if old.provenance.method == "manual"
                && !self.label_equivalences.iter().any(|e| {
                    e.canonical == old.canonical && sorted(&e.aliases) == sorted(&old.aliases)
                })
            {
                self.label_equivalences.push(old.clone());
            }
        }
        carried
    }
}

fn sorted(v: &[String]) -> Vec<&String> {
    let mut v: Vec<&String> = v.iter().collect();
    v.sort();
    v
}

fn check_confidence(p: &Provenance, what: &str) -> Result<(), MappingError> {
    match p.confidence {
        Some(c) if !(0.0..=1.0).contains(&c) => {
            err(format!("{what:?}: confidence {c} is outside 0..1"))
        }
        _ => Ok(()),
    }
}

/// Values compare as dedup compares them: strings trimmed and case-folded,
/// numbers by their decimal form.
fn normalize_value(v: &serde_json::Value) -> Option<String> {
    match v {
        serde_json::Value::String(s) => Some(normalize_str(s)),
        serde_json::Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn normalize_str(s: &str) -> String {
    s.trim().to_lowercase()
}

// ───────────────────────────── merge phase ─────────────────────────────

/// Mapping files given for one merge, in precedence order.
///
/// A later file overrides an earlier one entry by entry: an entity mapping with
/// the same label and canonical id, or a label equivalence with the same
/// canonical label, replaces the earlier entry entirely, decision included. So
/// `--mapping base.yaml --mapping overrides.yaml` lets the second file reject
/// or rewrite what the first accepted.
#[derive(Debug, Clone)]
pub struct MappingSet {
    files: Vec<(String, MappingFile)>,
    digest: String,
}

impl MappingSet {
    pub fn from_paths(paths: &[impl AsRef<Path>]) -> Result<Self, MappingError> {
        let mut named = Vec::new();
        for p in paths {
            let p = p.as_ref();
            let text = std::fs::read_to_string(p).map_err(|e| {
                MappingError(format!("cannot read mapping file {}: {e}", p.display()))
            })?;
            named.push((p.display().to_string(), text));
        }
        Self::from_texts(&named)
    }

    /// `(name, yaml)` pairs, in precedence order.
    pub fn from_texts(texts: &[(String, String)]) -> Result<Self, MappingError> {
        let mut files = Vec::new();
        let mut all = Sha256::new();
        for (name, text) in texts {
            let file =
                MappingFile::from_yaml(text).map_err(|e| MappingError(format!("{name}: {e}")))?;
            all.update(format!("{:x}\n", Sha256::digest(text.as_bytes())).as_bytes());
            files.push((name.clone(), file));
        }
        Ok(MappingSet {
            files,
            digest: format!("sha256:{:x}", all.finalize()),
        })
    }

    /// One hash over the bytes of every file, in order. Record it with any
    /// number the merged graph produces: it names the exact mappings behind it.
    pub fn digest(&self) -> &str {
        &self.digest
    }

    pub fn file_names(&self) -> Vec<&str> {
        self.files.iter().map(|(n, _)| n.as_str()).collect()
    }

    /// The entries in force after later files override earlier ones.
    pub fn effective(&self) -> MappingFile {
        let mut labels: BTreeMap<String, LabelEquivalence> = BTreeMap::new();
        let mut entities: BTreeMap<(String, String), EntityMapping> = BTreeMap::new();
        for (_, file) in &self.files {
            for eq in &file.label_equivalences {
                labels.insert(eq.canonical.clone(), eq.clone());
            }
            for m in &file.entity_mappings {
                entities.insert((m.label.clone(), m.canonical.clone()), m.clone());
            }
        }
        let mut out = MappingFile {
            label_equivalences: labels.into_values().collect(),
            entity_mappings: entities.into_values().collect(),
            ..MappingFile::default()
        };
        out.canonicalize();
        out
    }

    /// The accepted entries, indexed for the import.
    ///
    /// A value claimed by two accepted clusters with different canonical ids, or
    /// a label aliased to two canonical labels, is an error rather than a silent
    /// first-wins: which one applied would depend on file order in a way the
    /// reviewer never saw.
    pub fn index(&self) -> Result<MappingIndex, MappingError> {
        MappingIndex::build(&self.effective())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct MemberKey {
    source: String,
    label: String,
    key: String,
    value: String,
}

/// Accepted mappings, ready to apply to nodes.
#[derive(Debug, Clone, Default)]
pub struct MappingIndex {
    /// alias label -> canonical label
    label_alias: HashMap<String, String>,
    /// (label, canonical, members) of every accepted entity mapping.
    entities: Vec<(String, String, Vec<MemberKey>)>,
    members: HashMap<MemberKey, usize>,
    /// label -> member keys to look at on nodes with that label.
    keys_by_label: BTreeMap<String, BTreeSet<String>>,
    pub pending: usize,
    pub rejected: usize,
}

impl MappingIndex {
    pub fn build(file: &MappingFile) -> Result<Self, MappingError> {
        let mut index = MappingIndex::default();
        let mut conflicts: Vec<String> = Vec::new();
        for eq in &file.label_equivalences {
            match eq.decision {
                Decision::Pending => index.pending += 1,
                Decision::Rejected => index.rejected += 1,
                Decision::Accepted => {
                    for alias in &eq.aliases {
                        if alias == &eq.canonical {
                            continue;
                        }
                        if let Some(prev) = index
                            .label_alias
                            .insert(alias.clone(), eq.canonical.clone())
                        {
                            if prev != eq.canonical {
                                conflicts.push(format!(
                                    "label {alias:?} is an alias of both {prev:?} and {:?}",
                                    eq.canonical
                                ));
                            }
                        }
                    }
                }
            }
        }
        for m in &file.entity_mappings {
            match m.decision {
                Decision::Pending => index.pending += 1,
                Decision::Rejected => index.rejected += 1,
                Decision::Accepted => {
                    let idx = index.entities.len();
                    let mut keys = Vec::new();
                    for member in &m.members {
                        let key = MemberKey {
                            source: member.source.trim().to_lowercase(),
                            label: m.label.clone(),
                            key: member.key.clone(),
                            value: normalize_str(&member.value),
                        };
                        if let Some(&prev) = index.members.get(&key) {
                            let (_, prev_canonical, _) = &index.entities[prev];
                            if prev_canonical != &m.canonical {
                                conflicts.push(format!(
                                    "{}.{} = {:?} from {:?} is in two accepted clusters: {:?} and {:?}",
                                    m.label, member.key, member.value, member.source, prev_canonical, m.canonical
                                ));
                            }
                            continue;
                        }
                        index.members.insert(key.clone(), idx);
                        index
                            .keys_by_label
                            .entry(m.label.clone())
                            .or_default()
                            .insert(member.key.clone());
                        keys.push(key);
                    }
                    index
                        .entities
                        .push((m.label.clone(), m.canonical.clone(), keys));
                }
            }
        }
        if !conflicts.is_empty() {
            conflicts.sort();
            let shown: Vec<&str> = conflicts.iter().take(10).map(String::as_str).collect();
            return err(format!(
                "{} conflicting accepted mapping(s); resolve them in review:\n  {}",
                conflicts.len(),
                shown.join("\n  ")
            ));
        }
        Ok(index)
    }

    pub fn accepted_entities(&self) -> usize {
        self.entities.len()
    }

    pub fn accepted_label_aliases(&self) -> usize {
        self.label_alias.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entities.is_empty() && self.label_alias.is_empty()
    }

    /// The caller's dedup keys plus [`CANONICAL_PROPERTY`], when anything is accepted.
    pub fn dedup_keys<'a>(&self, keys: &[&'a str]) -> Vec<&'a str> {
        let mut out = keys.to_vec();
        if !self.entities.is_empty() && !out.contains(&CANONICAL_PROPERTY) {
            out.push(CANONICAL_PROPERTY);
        }
        out
    }

    /// Labels to add to a node so that equivalent labels can meet in dedup.
    fn labels_to_add(&self, labels: &[String]) -> Vec<String> {
        let mut add: Vec<String> = Vec::new();
        for l in labels {
            if let Some(c) = self.label_alias.get(l) {
                if !labels.contains(c) && !add.contains(c) {
                    add.push(c.clone());
                }
            }
        }
        add
    }

    /// Every accepted member a node with these labels and properties matches.
    /// Sorted, so the result does not depend on hash order.
    fn hits(
        &self,
        source: &str,
        labels: &[String],
        props: &HashMap<String, serde_json::Value>,
    ) -> Vec<(MemberKey, usize)> {
        let mut out = Vec::new();
        for label in labels {
            let Some(keys) = self.keys_by_label.get(label) else {
                continue;
            };
            for key in keys {
                let Some(value) = props.get(key).and_then(normalize_value) else {
                    continue;
                };
                for src in [source, ANY_SOURCE] {
                    let probe = MemberKey {
                        source: src.to_string(),
                        label: label.clone(),
                        key: key.clone(),
                        value: value.clone(),
                    };
                    if let Some(&idx) = self.members.get(&probe) {
                        out.push((probe, idx));
                    }
                }
            }
        }
        out.sort();
        out
    }

    /// The rewrite to pass to [`super::import_tenant_with_node_rewrite`] for the
    /// snapshot called `source` (the name members' `source` refers to; compared
    /// case-insensitively).
    pub fn rewriter(&self, source: &str) -> NodeRewriter<'_> {
        NodeRewriter {
            index: self,
            source: source.trim().to_lowercase(),
            stamped: Cell::new(0),
            labels_added: Cell::new(0),
            ambiguous: Cell::new(0),
        }
    }
}

/// Applies accepted mappings to node records during one import.
pub struct NodeRewriter<'a> {
    index: &'a MappingIndex,
    source: String,
    stamped: Cell<u64>,
    labels_added: Cell<u64>,
    ambiguous: Cell<u64>,
}

/// What a [`NodeRewriter`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RewriteStats {
    /// Nodes given a canonical id.
    pub stamped: u64,
    /// Nodes given an equivalent label.
    pub labels_added: u64,
    /// Nodes matching accepted clusters with different canonical ids, left unstamped.
    pub ambiguous: u64,
}

impl NodeRewriter<'_> {
    pub fn apply(&self, node: &mut SnapshotNode) {
        let add = self.index.labels_to_add(&node.labels);
        if !add.is_empty() {
            node.labels.extend(add);
            self.labels_added.set(self.labels_added.get() + 1);
        }
        let hits = self.index.hits(&self.source, &node.labels, &node.props);
        let canonicals: BTreeSet<&str> = hits
            .iter()
            .map(|(_, i)| self.index.entities[*i].1.as_str())
            .collect();
        match canonicals.len() {
            0 => {}
            1 => {
                let c = canonicals
                    .into_iter()
                    .next()
                    .unwrap_or_default()
                    .to_string();
                node.props
                    .insert(CANONICAL_PROPERTY.to_string(), serde_json::Value::String(c));
                self.stamped.set(self.stamped.get() + 1);
            }
            _ => self.ambiguous.set(self.ambiguous.get() + 1),
        }
    }

    pub fn stats(&self) -> RewriteStats {
        RewriteStats {
            stamped: self.stamped.get(),
            labels_added: self.labels_added.get(),
            ambiguous: self.ambiguous.get(),
        }
    }
}

// ───────────────────────────── reading snapshots ─────────────────────────────

/// Call `f` on every node record of an (unencrypted) `.sgsnap` stream.
/// Returns how many node records were read.
pub fn for_each_node(
    reader: impl Read,
    mut f: impl FnMut(&SnapshotNode),
) -> Result<u64, Box<dyn std::error::Error>> {
    let mut lines = BoundedLines::new(BufReader::new(GzDecoder::new(reader)), MAX_LINE_BYTES);
    lines
        .next()
        .ok_or("empty snapshot file: missing header")??;
    let mut n = 0u64;
    for line in lines {
        let line = line?;
        if line.contains("\"t\":\"n\"") {
            let node: SnapshotNode = serde_json::from_str(&line)?;
            f(&node);
            n += 1;
        }
    }
    Ok(n)
}

// ───────────────────────────── validation ─────────────────────────────

/// A dry run of a mapping against snapshots: what it would do, without importing.
pub struct Validator<'a> {
    index: &'a MappingIndex,
    member_hits: HashMap<MemberKey, u64>,
    nodes_per_cluster: BTreeMap<usize, u64>,
    nodes_read: u64,
    labels_added: u64,
    ambiguous: u64,
}

/// What [`Validator`] found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ValidationReport {
    pub nodes_read: u64,
    pub accepted_entities: usize,
    pub pending: usize,
    pub rejected: usize,
    /// Accepted clusters with at least one member found on a node.
    pub entities_matched: usize,
    /// Nodes that would be stamped with a canonical id.
    pub nodes_stamped: u64,
    /// Nodes that would disappear into another one through the mapping alone:
    /// for each cluster, stamped nodes minus one. Identifier dedup may merge
    /// some of them anyway; this is an upper bound on what the mapping adds.
    pub would_collapse: u64,
    /// Nodes that would get an equivalent label.
    pub labels_added: u64,
    /// Nodes matching two accepted clusters, which the merge leaves unstamped.
    pub ambiguous_nodes: u64,
    /// Accepted clusters none of whose members matched any node:
    /// `(label, canonical)`.
    pub stale_entities: Vec<(String, String)>,
    /// Members of matched clusters that matched no node: `label source.key = value`.
    pub stale_members: Vec<String>,
}

impl<'a> Validator<'a> {
    pub fn new(index: &'a MappingIndex) -> Self {
        Validator {
            index,
            member_hits: HashMap::new(),
            nodes_per_cluster: BTreeMap::new(),
            nodes_read: 0,
            labels_added: 0,
            ambiguous: 0,
        }
    }

    /// Account for one node of the snapshot called `source`.
    pub fn add_node(&mut self, source: &str, node: &SnapshotNode) {
        self.nodes_read += 1;
        let source = source.trim().to_lowercase();
        let mut labels = node.labels.clone();
        let add = self.index.labels_to_add(&labels);
        if !add.is_empty() {
            self.labels_added += 1;
            labels.extend(add);
        }
        let hits = self.index.hits(&source, &labels, &node.props);
        let clusters: BTreeSet<usize> = hits.iter().map(|(_, i)| *i).collect();
        let canonicals: BTreeSet<&str> = clusters
            .iter()
            .map(|i| self.index.entities[*i].1.as_str())
            .collect();
        for (key, _) in hits {
            *self.member_hits.entry(key).or_insert(0) += 1;
        }
        match canonicals.len() {
            0 => {}
            1 => {
                if let Some(&first) = clusters.iter().next() {
                    *self.nodes_per_cluster.entry(first).or_insert(0) += 1;
                }
            }
            _ => self.ambiguous += 1,
        }
    }

    pub fn add_snapshot(
        &mut self,
        source: &str,
        reader: impl Read,
    ) -> Result<u64, Box<dyn std::error::Error>> {
        for_each_node(reader, |n| self.add_node(source, n))
    }

    pub fn report(&self) -> ValidationReport {
        let mut r = ValidationReport {
            nodes_read: self.nodes_read,
            accepted_entities: self.index.entities.len(),
            pending: self.index.pending,
            rejected: self.index.rejected,
            labels_added: self.labels_added,
            ambiguous_nodes: self.ambiguous,
            ..ValidationReport::default()
        };
        // Clusters with the same label and canonical id merge with each other too.
        let mut per_canonical: BTreeMap<(String, String), u64> = BTreeMap::new();
        for (&i, &n) in &self.nodes_per_cluster {
            let (label, canonical, _) = &self.index.entities[i];
            *per_canonical
                .entry((label.clone(), normalize_str(canonical)))
                .or_insert(0) += n;
            r.nodes_stamped += n;
        }
        r.would_collapse = per_canonical.values().map(|n| n.saturating_sub(1)).sum();
        for (label, canonical, members) in &self.index.entities {
            let matched: Vec<bool> = members
                .iter()
                .map(|k| self.member_hits.contains_key(k))
                .collect();
            if matched.iter().any(|m| *m) {
                r.entities_matched += 1;
                for (k, m) in members.iter().zip(matched) {
                    if !m {
                        r.stale_members
                            .push(format!("{label} {}.{} = {:?}", k.source, k.key, k.value));
                    }
                }
            } else {
                r.stale_entities.push((label.clone(), canonical.clone()));
            }
        }
        r.stale_entities.sort();
        r.stale_members.sort();
        r
    }
}

impl fmt::Display for ValidationReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "nodes read:              {}", self.nodes_read)?;
        writeln!(
            f,
            "entries:                 {} accepted, {} pending, {} rejected",
            self.accepted_entities, self.pending, self.rejected
        )?;
        writeln!(
            f,
            "accepted entries matched: {} of {}",
            self.entities_matched, self.accepted_entities
        )?;
        writeln!(f, "nodes stamped:           {}", self.nodes_stamped)?;
        writeln!(
            f,
            "nodes that would collapse: {} (upper bound beyond identifier dedup)",
            self.would_collapse
        )?;
        writeln!(f, "nodes given a label:     {}", self.labels_added)?;
        writeln!(f, "ambiguous nodes:         {}", self.ambiguous_nodes)?;
        writeln!(f, "stale entries:           {}", self.stale_entities.len())?;
        for (label, canonical) in self.stale_entities.iter().take(20) {
            writeln!(f, "  {label} {canonical}")?;
        }
        writeln!(f, "stale members:           {}", self.stale_members.len())?;
        for m in self.stale_members.iter().take(20) {
            writeln!(f, "  {m}")?;
        }
        Ok(())
    }
}

// ───────────────────────────── prep phase ─────────────────────────────

/// A property prep reads: `Label.key`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct FieldSpec {
    pub label: String,
    pub key: String,
}

impl FieldSpec {
    pub fn parse(s: &str) -> Result<Self, MappingError> {
        match s.split_once('.') {
            Some((l, k)) if !l.trim().is_empty() && !k.trim().is_empty() => Ok(FieldSpec {
                label: l.trim().to_string(),
                key: k.trim().to_string(),
            }),
            _ => err(format!("field must be Label.key, got {s:?}")),
        }
    }
}

/// One distinct value of one field in one source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VocabTerm {
    pub source: String,
    pub label: String,
    pub key: String,
    /// The first spelling met; values that differ only in case or surrounding
    /// space are one term, as they are one dedup value.
    pub value: String,
    /// Nodes carrying it.
    pub count: u64,
}

/// The distinct values prep resolves: concepts, not instances.
#[derive(Debug, Clone, Default)]
pub struct Vocabulary {
    terms: BTreeMap<MemberKey, VocabTerm>,
}

impl Vocabulary {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_node(&mut self, source: &str, node: &SnapshotNode, fields: &[FieldSpec]) {
        for field in fields {
            if !node.labels.iter().any(|l| l == &field.label) {
                continue;
            }
            let Some(v) = node.props.get(&field.key) else {
                continue;
            };
            let raw = match v {
                serde_json::Value::String(s) => s.trim().to_string(),
                serde_json::Value::Number(n) => n.to_string(),
                _ => continue,
            };
            if raw.is_empty() {
                continue;
            }
            let key = MemberKey {
                source: source.to_string(),
                label: field.label.clone(),
                key: field.key.clone(),
                value: normalize_str(&raw),
            };
            self.terms
                .entry(key)
                .or_insert_with(|| VocabTerm {
                    source: source.to_string(),
                    label: field.label.clone(),
                    key: field.key.clone(),
                    value: raw,
                    count: 0,
                })
                .count += 1;
        }
    }

    pub fn add_snapshot(
        &mut self,
        source: &str,
        reader: impl Read,
        fields: &[FieldSpec],
    ) -> Result<u64, Box<dyn std::error::Error>> {
        for_each_node(reader, |n| self.add_node(source, n, fields))
    }

    pub fn len(&self) -> usize {
        self.terms.len()
    }

    pub fn is_empty(&self) -> bool {
        self.terms.is_empty()
    }

    pub fn terms(&self) -> impl Iterator<Item = &VocabTerm> {
        self.terms.values()
    }
}

/// A name with case, punctuation and word order removed:
/// `Diabetes Mellitus, Type 2` and `type 2 diabetes mellitus` give the same key.
pub fn name_key(s: &str) -> String {
    let cleaned: String = s
        .chars()
        .map(|c| {
            if c.is_alphanumeric() {
                c.to_lowercase().next().unwrap_or(c)
            } else {
                ' '
            }
        })
        .collect();
    let mut tokens: Vec<&str> = cleaned.split_whitespace().collect();
    tokens.sort_unstable();
    tokens.join(" ")
}

/// A cluster a [`MappingProposer`] suggests.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Proposal {
    pub canonical: String,
    pub members: Vec<Member>,
    #[serde(default)]
    pub confidence: Option<f64>,
    #[serde(default)]
    pub evidence: Option<String>,
}

/// Suggests clusters for the values the deterministic matchers left alone.
///
/// This is where an LLM plugs in. Whatever it returns is only a proposal: it
/// lands in the file as `pending` with its method and model recorded, and the
/// merge never sees it until someone accepts it.
pub trait MappingProposer {
    /// Written as the entries' `provenance.method`.
    fn method(&self) -> String {
        "llm".to_string()
    }
    fn model(&self) -> Option<String> {
        None
    }
    fn prompt_version(&self) -> Option<u32> {
        None
    }
    /// Clusters among `terms`, all of one label. Members must be taken from
    /// `terms`; anything else is dropped.
    fn propose(&self, label: &str, terms: &[VocabTerm]) -> Result<Vec<Proposal>, MappingError>;
}

/// A [`MappingProposer`] that runs an external command per batch.
///
/// The command gets `{"label": ..., "terms": [{source, label, key, value, count}, ...]}`
/// on stdin and must print a JSON array of [`Proposal`]s on stdout. Any model
/// client can sit behind it; this crate makes no network calls of its own.
/// Terms are sent in batches of `batch_size`, so values in different batches are
/// never compared with each other.
pub struct CommandProposer {
    pub program: String,
    pub args: Vec<String>,
    pub model: Option<String>,
    pub prompt_version: Option<u32>,
    pub batch_size: usize,
}

impl MappingProposer for CommandProposer {
    fn model(&self) -> Option<String> {
        self.model.clone()
    }

    fn prompt_version(&self) -> Option<u32> {
        self.prompt_version
    }

    fn propose(&self, label: &str, terms: &[VocabTerm]) -> Result<Vec<Proposal>, MappingError> {
        let mut out = Vec::new();
        for batch in terms.chunks(self.batch_size.max(1)) {
            let input = serde_json::json!({ "label": label, "terms": batch }).to_string();
            let mut child = std::process::Command::new(&self.program)
                .args(&self.args)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()
                .map_err(|e| {
                    MappingError(format!("cannot run proposer {:?}: {e}", self.program))
                })?;
            let mut stdin = child
                .stdin
                .take()
                .ok_or_else(|| MappingError("proposer has no stdin".into()))?;
            // Written from another thread: a command that prints before it has
            // read all of its input would otherwise deadlock against us.
            let writer = std::thread::spawn(move || stdin.write_all(input.as_bytes()));
            let output = child
                .wait_with_output()
                .map_err(|e| MappingError(format!("proposer {:?} failed: {e}", self.program)))?;
            let _ = writer.join();
            if !output.status.success() {
                return err(format!(
                    "proposer {:?} exited with {}",
                    self.program, output.status
                ));
            }
            let batch_out: Vec<Proposal> = serde_json::from_slice(&output.stdout).map_err(|e| {
                MappingError(format!(
                    "proposer {:?} printed something that is not a proposal list: {e}",
                    self.program
                ))
            })?;
            out.extend(batch_out);
        }
        Ok(out)
    }
}

/// Confidence written for a cluster whose members are the same value in
/// different sources or fields.
pub const EXACT_VALUE_CONFIDENCE: f64 = 1.0;
/// Confidence written for a cluster whose members differ only in case,
/// punctuation or word order. A placeholder until calibrated on reviewed data.
pub const NORMALIZED_NAME_CONFIDENCE: f64 = 0.9;

/// What [`prepare`] produced.
#[derive(Debug, Clone)]
pub struct PrepOutput {
    pub file: MappingFile,
    /// Terms no cluster took, after the proposer (if any) had its turn.
    pub residual: usize,
    /// Proposed members that were not among the terms offered, or were
    /// already taken, and so were dropped.
    pub dropped_members: usize,
}

/// The prep phase over a vocabulary: deterministic matchers first, then the
/// optional proposer for what is left. Every entry is written `pending`.
pub fn prepare(
    vocab: &Vocabulary,
    proposer: Option<&dyn MappingProposer>,
) -> Result<PrepOutput, MappingError> {
    let mut groups: BTreeMap<(String, String), Vec<&VocabTerm>> = BTreeMap::new();
    for t in vocab.terms() {
        let k = name_key(&t.value);
        if k.is_empty() {
            continue;
        }
        groups.entry((t.label.clone(), k)).or_default().push(t);
    }
    let mut file = MappingFile {
        generated: Some(Generated {
            method: "prep".into(),
            model: proposer.and_then(|p| p.model()),
            prompt_version: proposer.and_then(|p| p.prompt_version()),
            at: None,
        }),
        ..MappingFile::default()
    };
    let mut residual: BTreeMap<String, Vec<VocabTerm>> = BTreeMap::new();
    for ((label, _), terms) in &groups {
        if terms.len() < 2 {
            residual
                .entry(label.clone())
                .or_default()
                .extend(terms.iter().map(|t| (*t).clone()));
            continue;
        }
        let same_value = terms
            .iter()
            .all(|t| normalize_str(&t.value) == normalize_str(&terms[0].value));
        let (method, confidence) = if same_value {
            ("exact_value", EXACT_VALUE_CONFIDENCE)
        } else {
            ("normalized_name", NORMALIZED_NAME_CONFIDENCE)
        };
        // The most common spelling names the cluster; ties go to the smaller string.
        let canonical = terms
            .iter()
            .max_by(|a, b| a.count.cmp(&b.count).then_with(|| b.value.cmp(&a.value)))
            .map(|t| t.value.clone())
            .unwrap_or_default();
        let sources: BTreeSet<&str> = terms.iter().map(|t| t.source.as_str()).collect();
        let nodes: u64 = terms.iter().map(|t| t.count).sum();
        file.entity_mappings.push(EntityMapping {
            canonical,
            label: label.clone(),
            members: terms
                .iter()
                .map(|t| Member {
                    source: t.source.clone(),
                    key: t.key.clone(),
                    value: t.value.clone(),
                })
                .collect(),
            provenance: Provenance {
                method: method.into(),
                confidence: Some(confidence),
                model: None,
                evidence: Some(format!(
                    "{} values, {} sources, {} nodes",
                    terms.len(),
                    sources.len(),
                    nodes
                )),
            },
            decision: Decision::Pending,
            reviewed_by: None,
        });
    }

    let mut dropped_members = 0usize;
    let mut left = residual.values().map(Vec::len).sum::<usize>();
    if let Some(p) = proposer {
        for (label, terms) in &residual {
            let offered: HashMap<(String, String, String), &VocabTerm> = terms
                .iter()
                .map(|t| {
                    (
                        (t.source.clone(), t.key.clone(), normalize_str(&t.value)),
                        t,
                    )
                })
                .collect();
            let mut taken: HashSet<(String, String, String)> = HashSet::new();
            for prop in p.propose(label, terms)? {
                let mut members = Vec::new();
                for m in prop.members {
                    let k = (m.source.clone(), m.key.clone(), normalize_str(&m.value));
                    match offered.get(&k) {
                        Some(t) if !taken.contains(&k) => {
                            taken.insert(k);
                            members.push(Member {
                                source: t.source.clone(),
                                key: t.key.clone(),
                                value: t.value.clone(),
                            });
                        }
                        _ => dropped_members += 1,
                    }
                }
                if members.len() < 2 || prop.canonical.trim().is_empty() {
                    // A cluster of one merges nothing; give its member back.
                    for m in &members {
                        taken.remove(&(m.source.clone(), m.key.clone(), normalize_str(&m.value)));
                    }
                    continue;
                }
                left -= members.len();
                file.entity_mappings.push(EntityMapping {
                    canonical: prop.canonical,
                    label: label.clone(),
                    members,
                    provenance: Provenance {
                        method: p.method(),
                        confidence: prop.confidence.map(|c| c.clamp(0.0, 1.0)),
                        model: p.model(),
                        evidence: prop.evidence,
                    },
                    decision: Decision::Pending,
                    reviewed_by: None,
                });
            }
        }
    }
    file.canonicalize();
    Ok(PrepOutput {
        file,
        residual: left,
        dropped_members,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::property::PropertyValue;
    use crate::graph::store::GraphStore;
    use crate::snapshot::{
        export_tenant, import_tenant_with_merge_policy, import_tenant_with_node_rewrite, MergeEdges,
    };

    fn snapshot(nodes: &[(&str, &[(&str, &str)])]) -> Vec<u8> {
        let mut store = GraphStore::new();
        for (label, props) in nodes {
            let id = store.create_node(*label);
            let n = store.get_node_mut(id).unwrap();
            for (k, v) in *props {
                n.set_property(*k, PropertyValue::String(v.to_string()));
            }
        }
        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();
        buf
    }

    fn faers() -> Vec<u8> {
        snapshot(&[
            ("Drug", &[("name", "METFORMIN HYDROCHLORIDE")]),
            ("Drug", &[("name", "Aspirin")]),
        ])
    }

    fn chembl() -> Vec<u8> {
        snapshot(&[
            (
                "Drug",
                &[("chembl_id", "CHEMBL1431"), ("pref_name", "METFORMIN")],
            ),
            (
                "Drug",
                &[("chembl_id", "CHEMBL25"), ("pref_name", "ASPIRIN")],
            ),
        ])
    }

    const REVIEWED: &str = r#"
version: 1
entity_mappings:
  - canonical: CHEMBL1431
    label: Drug
    members:
      - {source: faers, key: name, value: "METFORMIN HYDROCHLORIDE"}
      - {source: chembl, key: chembl_id, value: "CHEMBL1431"}
    provenance: {method: llm, confidence: 0.93, model: test-model}
    decision: accepted
    reviewed_by: alice
  - canonical: CHEMBL25
    label: Drug
    members:
      - {source: faers, key: name, value: "aspirin"}
      - {source: chembl, key: chembl_id, value: "CHEMBL25"}
    provenance: {method: llm, confidence: 0.6}
    decision: rejected
"#;

    fn merge(set: &MappingSet, sources: &[(&str, Vec<u8>)]) -> (GraphStore, Vec<RewriteStats>) {
        let index = set.index().unwrap();
        let keys = index.dedup_keys(&["chembl_id"]);
        let mut store = GraphStore::new();
        let mut stats = Vec::new();
        for (name, bytes) in sources {
            let rw = index.rewriter(name);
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

    fn set(texts: &[&str]) -> MappingSet {
        let named: Vec<(String, String)> = texts
            .iter()
            .enumerate()
            .map(|(i, t)| (format!("m{i}.yaml"), t.to_string()))
            .collect();
        MappingSet::from_texts(&named).unwrap()
    }

    #[test]
    fn only_accepted_mappings_merge() {
        let (store, stats) = merge(
            &set(&[REVIEWED]),
            &[("FAERS", faers()), ("ChEMBL", chembl())],
        );
        // Metformin merged across the two sources; aspirin was rejected, so it did not.
        assert_eq!(store.all_nodes().len(), 3);
        assert_eq!(stats[0].stamped, 1);
        assert_eq!(stats[1].stamped, 1);
        let merged = store
            .all_nodes()
            .into_iter()
            .find(|n| store.node_property(n.id, CANONICAL_PROPERTY).is_some())
            .map(|n| n.id)
            .unwrap();
        assert_eq!(
            store.node_property(merged, "name"),
            Some(PropertyValue::String("METFORMIN HYDROCHLORIDE".into()))
        );
        assert_eq!(
            store.node_property(merged, "chembl_id"),
            Some(PropertyValue::String("CHEMBL1431".into()))
        );
    }

    #[test]
    fn no_mapping_is_the_old_import() {
        let empty = set(&["version: 1\n"]);
        let (with_empty, _) = merge(&empty, &[("FAERS", faers()), ("ChEMBL", chembl())]);
        let mut plain = GraphStore::new();
        for bytes in [faers(), chembl()] {
            import_tenant_with_merge_policy(
                &mut plain,
                &bytes[..],
                &["chembl_id"],
                false,
                MergeEdges::default(),
            )
            .unwrap();
        }
        assert_eq!(with_empty.all_nodes().len(), plain.all_nodes().len());
        assert_eq!(with_empty.all_nodes().len(), 4);
    }

    #[test]
    fn the_merge_is_the_same_every_time() {
        let a = merge(
            &set(&[REVIEWED]),
            &[("FAERS", faers()), ("ChEMBL", chembl())],
        )
        .0;
        let b = merge(
            &set(&[REVIEWED]),
            &[("FAERS", faers()), ("ChEMBL", chembl())],
        )
        .0;
        let dump = |s: &GraphStore| {
            let mut buf = Vec::new();
            for n in s.all_nodes() {
                let props: Vec<String> = ["name", "chembl_id", "pref_name", CANONICAL_PROPERTY]
                    .iter()
                    .map(|k| format!("{k}={:?}", s.node_property(n.id, k)))
                    .collect();
                buf.push(props.join(","));
            }
            buf.sort();
            buf
        };
        assert_eq!(dump(&a), dump(&b));
    }

    #[test]
    fn a_later_file_overrides_an_earlier_one() {
        let overrides = r#"
version: 1
entity_mappings:
  - canonical: CHEMBL1431
    label: Drug
    members:
      - {source: faers, key: name, value: "METFORMIN HYDROCHLORIDE"}
      - {source: chembl, key: chembl_id, value: "CHEMBL1431"}
    provenance: {method: manual}
    decision: rejected
    reviewed_by: bob
"#;
        let (store, _) = merge(
            &set(&[REVIEWED, overrides]),
            &[("FAERS", faers()), ("ChEMBL", chembl())],
        );
        assert_eq!(store.all_nodes().len(), 4);
        // And the digest names the pair, in order.
        assert_ne!(
            set(&[REVIEWED, overrides]).digest(),
            set(&[overrides, REVIEWED]).digest()
        );
        assert_eq!(set(&[REVIEWED]).digest(), set(&[REVIEWED]).digest());
    }

    #[test]
    fn a_value_in_two_accepted_clusters_is_an_error() {
        let clash = r#"
version: 1
entity_mappings:
  - canonical: OTHER
    label: Drug
    members:
      - {source: faers, key: name, value: "metformin hydrochloride"}
      - {source: chembl, key: chembl_id, value: "CHEMBL9"}
    provenance: {method: manual}
    decision: accepted
"#;
        let e = set(&[REVIEWED, clash]).index().unwrap_err();
        assert!(e.0.contains("two accepted clusters"), "{e}");
    }

    #[test]
    fn label_equivalences_let_aliased_labels_meet() {
        let uniprot = snapshot(&[("Protein", &[("uniprot_id", "P04637")])]);
        let chembl_t = snapshot(&[("ChemblTarget", &[("uniprot_id", "P04637")])]);
        let text = r#"
version: 1
label_equivalences:
  - canonical: Protein
    aliases: [ChemblTarget]
    provenance: {method: manual}
    decision: accepted
"#;
        let index = set(&[text]).index().unwrap();
        let mut store = GraphStore::new();
        for (name, bytes) in [("uniprot", &uniprot), ("chembl", &chembl_t)] {
            let rw = index.rewriter(name);
            import_tenant_with_node_rewrite(
                &mut store,
                &bytes[..],
                &index.dedup_keys(&["uniprot_id"]),
                false,
                MergeEdges::default(),
                &|n| rw.apply(n),
            )
            .unwrap();
        }
        assert_eq!(store.all_nodes().len(), 1);
    }

    #[test]
    fn the_file_round_trips_in_canonical_order() {
        let file = MappingFile::from_yaml(REVIEWED).unwrap();
        let text = file.to_yaml().unwrap();
        let again = MappingFile::from_yaml(&text).unwrap();
        assert_eq!(again.to_yaml().unwrap(), text);
        // Entries and members are sorted, so the output does not depend on input order.
        let mut shuffled = file.clone();
        shuffled.entity_mappings.reverse();
        for m in &mut shuffled.entity_mappings {
            m.members.reverse();
        }
        assert_eq!(shuffled.to_yaml().unwrap(), text);
        assert!(text.contains("decision: accepted"));
        assert!(text.contains("reviewed_by: alice"));
    }

    #[test]
    fn bad_files_are_refused() {
        assert!(MappingFile::from_yaml("version: 2\n").is_err());
        let no_members = "version: 1\nentity_mappings:\n  - {canonical: X, label: Drug, members: [], provenance: {method: manual}}\n";
        assert!(MappingFile::from_yaml(no_members).is_err());
        let conf = "version: 1\nentity_mappings:\n  - {canonical: X, label: Drug, members: [{source: a, key: k, value: v}], provenance: {method: llm, confidence: 1.5}}\n";
        assert!(MappingFile::from_yaml(conf).is_err());
        let decision = "version: 1\nentity_mappings:\n  - {canonical: X, label: Drug, members: [{source: a, key: k, value: v}], provenance: {method: manual}, decision: maybe}\n";
        assert!(MappingFile::from_yaml(decision).is_err());
    }

    #[test]
    fn name_key_ignores_case_punctuation_and_order() {
        assert_eq!(
            name_key("Diabetes Mellitus, Type 2"),
            name_key("type 2 diabetes mellitus")
        );
        assert_ne!(name_key("Type 1 diabetes"), name_key("Type 2 diabetes"));
        assert_eq!(name_key(" -- "), "");
    }

    fn conditions_vocab() -> Vocabulary {
        let aact = snapshot(&[
            ("Condition", &[("name", "Diabetes Mellitus, Type 2")]),
            ("Condition", &[("name", "Diabetes Mellitus, Type 2")]),
            ("Condition", &[("name", "T2DM")]),
            ("Condition", &[("name", "Asthma")]),
        ]);
        let pubmed = snapshot(&[
            ("Condition", &[("name", "type 2 diabetes mellitus")]),
            ("Condition", &[("name", "asthma")]),
            ("Condition", &[("name", "Type 2 DM")]),
        ]);
        let fields = vec![FieldSpec::parse("Condition.name").unwrap()];
        let mut v = Vocabulary::new();
        v.add_snapshot("aact", &aact[..], &fields).unwrap();
        v.add_snapshot("pubmed", &pubmed[..], &fields).unwrap();
        v
    }

    #[test]
    fn prep_reads_distinct_values_and_clusters_them() {
        let v = conditions_vocab();
        // 7 nodes, 6 distinct (source, value) terms.
        assert_eq!(v.len(), 6);
        let out = prepare(&v, None).unwrap();
        let f = &out.file;
        assert_eq!(f.entity_mappings.len(), 2);
        let asthma = f
            .entity_mappings
            .iter()
            .find(|m| m.provenance.method == "exact_value")
            .unwrap();
        assert_eq!(asthma.members.len(), 2);
        assert_eq!(asthma.provenance.confidence, Some(1.0));
        let dm = f
            .entity_mappings
            .iter()
            .find(|m| m.provenance.method == "normalized_name")
            .unwrap();
        assert_eq!(dm.canonical, "Diabetes Mellitus, Type 2");
        assert_eq!(dm.members.len(), 2);
        assert!(f
            .entity_mappings
            .iter()
            .all(|m| m.decision == Decision::Pending));
        // T2DM and Type 2 DM are left for a proposer.
        assert_eq!(out.residual, 2);
        // Prep is deterministic.
        assert_eq!(
            prepare(&v, None).unwrap().file.to_yaml().unwrap(),
            f.to_yaml().unwrap()
        );
    }

    struct FakeLlm;

    impl MappingProposer for FakeLlm {
        fn model(&self) -> Option<String> {
            Some("fake-model".into())
        }
        fn propose(&self, label: &str, terms: &[VocabTerm]) -> Result<Vec<Proposal>, MappingError> {
            assert_eq!(label, "Condition");
            assert_eq!(terms.len(), 2, "only the residual is offered");
            Ok(vec![Proposal {
                canonical: "MONDO:0005148".into(),
                members: vec![
                    Member {
                        source: "aact".into(),
                        key: "name".into(),
                        value: "t2dm".into(),
                    },
                    Member {
                        source: "pubmed".into(),
                        key: "name".into(),
                        value: "Type 2 DM".into(),
                    },
                    Member {
                        source: "pubmed".into(),
                        key: "name".into(),
                        value: "invented".into(),
                    },
                ],
                confidence: Some(0.87),
                evidence: Some("abbreviation".into()),
            }])
        }
    }

    #[test]
    fn a_proposer_sees_only_the_residual_and_its_output_stays_pending() {
        let out = prepare(&conditions_vocab(), Some(&FakeLlm)).unwrap();
        let llm = out
            .file
            .entity_mappings
            .iter()
            .find(|m| m.provenance.method == "llm")
            .unwrap();
        assert_eq!(llm.decision, Decision::Pending);
        assert_eq!(llm.provenance.model.as_deref(), Some("fake-model"));
        assert_eq!(llm.provenance.confidence, Some(0.87));
        // The member it invented was dropped; the spelling is the source's own.
        assert_eq!(out.dropped_members, 1);
        assert!(llm.members.iter().any(|m| m.value == "T2DM"));
        assert_eq!(out.residual, 0);
        assert_eq!(
            out.file.generated.as_ref().and_then(|g| g.model.as_deref()),
            Some("fake-model")
        );
    }

    #[test]
    fn regeneration_keeps_the_review() {
        let first = prepare(&conditions_vocab(), None).unwrap().file;
        let mut reviewed = first.clone();
        reviewed.entity_mappings[0].decision = Decision::Accepted;
        reviewed.entity_mappings[0].reviewed_by = Some("alice".into());
        reviewed.entity_mappings[1].decision = Decision::Rejected;
        reviewed.entity_mappings.push(EntityMapping {
            canonical: "MONDO:0005148".into(),
            label: "Condition".into(),
            members: vec![
                Member {
                    source: "aact".into(),
                    key: "name".into(),
                    value: "T2DM".into(),
                },
                Member {
                    source: "pubmed".into(),
                    key: "name".into(),
                    value: "Type 2 DM".into(),
                },
            ],
            provenance: Provenance::manual(),
            decision: Decision::Accepted,
            reviewed_by: Some("alice".into()),
        });
        let mut again = prepare(&conditions_vocab(), None).unwrap().file;
        assert_eq!(again.carry_over_reviews(&reviewed), 2);
        again.canonicalize();
        reviewed.canonicalize();
        assert_eq!(again.to_yaml().unwrap(), reviewed.to_yaml().unwrap());
    }

    #[test]
    fn validation_reports_matches_collapses_and_stale_entries() {
        let text = r#"
version: 1
entity_mappings:
  - canonical: CHEMBL1431
    label: Drug
    members:
      - {source: faers, key: name, value: "METFORMIN HYDROCHLORIDE"}
      - {source: chembl, key: chembl_id, value: "CHEMBL1431"}
      - {source: sider, key: name, value: "metformin"}
    provenance: {method: manual}
    decision: accepted
  - canonical: CHEMBL0
    label: Drug
    members:
      - {source: faers, key: name, value: "no such drug"}
    provenance: {method: manual}
    decision: accepted
  - canonical: CHEMBL25
    label: Drug
    members:
      - {source: faers, key: name, value: "aspirin"}
    provenance: {method: manual}
"#;
        let index = set(&[text]).index().unwrap();
        let mut v = Validator::new(&index);
        v.add_snapshot("FAERS", &faers()[..]).unwrap();
        v.add_snapshot("ChEMBL", &chembl()[..]).unwrap();
        let r = v.report();
        assert_eq!(r.nodes_read, 4);
        assert_eq!(r.accepted_entities, 2);
        assert_eq!(r.pending, 1);
        assert_eq!(r.entities_matched, 1);
        assert_eq!(r.nodes_stamped, 2);
        assert_eq!(r.would_collapse, 1);
        assert_eq!(
            r.stale_entities,
            vec![("Drug".to_string(), "CHEMBL0".to_string())]
        );
        assert_eq!(r.stale_members.len(), 1);
        assert!(r.to_string().contains("CHEMBL0"));
    }

    #[test]
    fn any_source_matches_every_snapshot_and_numbers_match_as_dedup_compares_them() {
        let text = r#"
version: 1
entity_mappings:
  - canonical: SNOMED:44054006
    label: Disease
    members:
      - {source: "*", key: snomed_code, value: "44054006"}
    provenance: {method: umls, confidence: 1.0}
    decision: accepted
"#;
        let index = set(&[text]).index().unwrap();
        let rw = index.rewriter("omop");
        let mut node: SnapshotNode = serde_json::from_str(
            r#"{"t":"n","id":1,"labels":["Disease"],"props":{"snomed_code":44054006}}"#,
        )
        .unwrap();
        rw.apply(&mut node);
        assert_eq!(
            node.props.get(CANONICAL_PROPERTY),
            Some(&serde_json::json!("SNOMED:44054006"))
        );
        assert_eq!(rw.stats().stamped, 1);
    }

    #[cfg(unix)]
    #[test]
    fn a_command_proposer_speaks_json_over_stdio() {
        let reply = r#"[{"canonical":"MONDO:0005148","members":[{"source":"aact","key":"name","value":"T2DM"},{"source":"pubmed","key":"name","value":"Type 2 DM"}],"confidence":0.8}]"#;
        let p = CommandProposer {
            program: "sh".into(),
            args: vec![
                "-c".into(),
                format!("cat > /dev/null; printf '%s' '{reply}'"),
            ],
            model: Some("cmd".into()),
            prompt_version: Some(3),
            batch_size: 100,
        };
        let out = prepare(&conditions_vocab(), Some(&p)).unwrap();
        assert_eq!(out.residual, 0);
        assert_eq!(
            out.file.generated.as_ref().and_then(|g| g.prompt_version),
            Some(3)
        );
        let failing = CommandProposer {
            program: "sh".into(),
            args: vec!["-c".into(), "exit 3".into()],
            model: None,
            prompt_version: None,
            batch_size: 10,
        };
        assert!(prepare(&conditions_vocab(), Some(&failing)).is_err());
    }
}

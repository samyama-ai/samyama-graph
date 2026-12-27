//! Structure without content: properties a snapshot carries that say nothing
//! (#1815).
//!
//! A loader can write every label, every key and the right node counts and
//! still publish nothing useful. Three such defects reached published
//! snapshots, and every check passed over them, because every check asked about
//! structure:
//!
//! * **sider**: `SideEffect.name` on 5,805 nodes held two values, `PT` and
//!   `LLT`. Those are MedDRA term *types*; the loader read the type column
//!   where the name is, so no side-effect name was in the snapshot at all.
//! * **health-systems**: `Country.who_region` and `Country.income_level` were
//!   on all 233 countries and non-empty on none. `exists(c.who_region)` said
//!   true; grouping by region made one empty bucket.
//! * **`mondo_id`** held `BFO:` identifiers beside the `MONDO:` ones. It is a
//!   dedup key, so two sources carrying the same upper-ontology class as a
//!   disease would merge them.
//!
//! This reads any `.sgsnap` and counts, per label and property, the nodes
//! carrying the key, those where it is non-empty, and its distinct values. A
//! property is reported when the counts show it cannot mean what its name says.
//!
//! **Precision over recall**, as in `publish_gate`: a check that cries wolf is
//! switched off. So a *defect* is only one of the three shapes above, each
//! narrow enough that a correct snapshot does not produce it by accident. A
//! property with the same value on every node is reported as a *note* instead:
//! sometimes it is a loader bug (dbms-research's `System.kind`, `production`
//! everywhere), sometimes a legitimately constant flag, and telling them apart
//! takes a person.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};

use serde::Serialize;
use serde_json::Value;

/// Distinct values are counted exactly up to here, then reported as "at least".
pub const DISTINCT_CAP: usize = 100_000;
/// Below this many non-empty values, too few distinct ones proves nothing.
pub const MIN_NODES: u64 = 50;
/// A name with at most this many distinct values over `MIN_NODES` or more
/// nodes is not a name.
pub const NAME_MAX_DISTINCT: usize = 5;
/// The keys that name or describe a node, so that a handful of values across
/// many nodes means the content is missing.
pub const NAME_KEYS: &[&str] = &["name", "title", "label", "description", "text", "summary", "term"];
/// An `<ns>_id` field is judged on its prefixes only when at least this many
/// of its values carry one.
pub const MIN_PREFIXED: u64 = 20;
/// Values kept per property to show in a finding.
const SAMPLES: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    /// The property cannot mean what its name says.
    Defect,
    /// Worth a look; often deliberate.
    Note,
}

/// One property the audit reports.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ContentFinding {
    pub severity: Severity,
    /// `empty_on_every_node`, `name_without_content`, `foreign_namespace` or
    /// `constant_value`.
    pub kind: &'static str,
    pub label: String,
    pub property: String,
    /// Nodes with the label.
    pub label_nodes: u64,
    /// Nodes carrying the key with a non-null value.
    pub present: u64,
    /// Of those, the ones where it is not empty.
    pub non_empty: u64,
    /// Distinct non-empty values, capped at `DISTINCT_CAP`.
    pub distinct: usize,
    /// What was found, in a sentence.
    pub detail: String,
}

/// What the audit read and found in one snapshot.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ContentReport {
    pub file: String,
    pub nodes: u64,
    pub labels: usize,
    /// (label, property) pairs examined.
    pub properties: usize,
    pub defects: usize,
    pub notes: usize,
    pub findings: Vec<ContentFinding>,
}

#[derive(Default)]
struct Stat {
    present: u64,
    non_empty: u64,
    hashes: HashSet<u64>,
    /// The first few distinct values and how often each occurs, while there
    /// are few enough to list.
    few: Vec<(String, u64)>,
    /// For `<ns>_id` keys: the prefix before `:` and how many values carry it.
    prefixes: HashMap<String, u64>,
    prefix_sample: HashMap<String, String>,
}

fn text(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(s) => Some(s.trim().to_string()),
        Value::Array(a) if a.is_empty() => Some(String::new()),
        Value::Object(o) if o.is_empty() => Some(String::new()),
        other => Some(other.to_string()),
    }
}

/// `mondo_id` → `MONDO`: the namespace the key's own name promises.
fn promised_namespace(key: &str) -> Option<String> {
    let ns = key.strip_suffix("_id")?;
    (!ns.is_empty() && ns.chars().all(|c| c.is_ascii_alphanumeric())).then(|| ns.to_ascii_uppercase())
}

impl Stat {
    fn add(&mut self, key: &str, value: &Value) {
        let Some(t) = text(value) else { return };
        self.present += 1;
        if t.is_empty() {
            return;
        }
        self.non_empty += 1;
        let mut h = DefaultHasher::new();
        t.hash(&mut h);
        let fresh = self.hashes.len() < DISTINCT_CAP && self.hashes.insert(h.finish());
        if let Some(slot) = self.few.iter_mut().find(|(v, _)| *v == t) {
            slot.1 += 1;
        } else if fresh && self.few.len() <= SAMPLES {
            self.few.push((t.clone(), 1));
        }
        if promised_namespace(key).is_some() {
            if let Some((prefix, _)) = t.split_once(':') {
                let prefix = prefix.trim().to_ascii_uppercase();
                if !prefix.is_empty() && prefix.chars().all(|c| c.is_ascii_alphanumeric()) {
                    *self.prefixes.entry(prefix.clone()).or_insert(0) += 1;
                    self.prefix_sample.entry(prefix).or_insert(t);
                }
            }
        }
    }
}

fn listed(few: &[(String, u64)]) -> String {
    let mut few = few.to_vec();
    few.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    few.iter()
        .map(|(v, n)| {
            let v: String = v.chars().take(40).collect();
            format!("`{v}` ({n})")
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn judge(label: &str, key: &str, label_nodes: u64, s: &Stat) -> Option<ContentFinding> {
    let distinct = s.hashes.len();
    let finding = |severity, kind, detail: String| ContentFinding {
        severity,
        kind,
        label: label.to_string(),
        property: key.to_string(),
        label_nodes,
        present: s.present,
        non_empty: s.non_empty,
        distinct,
        detail,
    };
    if s.present > 0 && s.non_empty == 0 {
        return Some(finding(
            Severity::Defect,
            "empty_on_every_node",
            format!(
                "`{label}.{key}` is on {} of {label_nodes} nodes and empty on every one: \
                 `exists()` answers true where there is nothing",
                s.present
            ),
        ));
    }
    if NAME_KEYS.contains(&key.to_ascii_lowercase().as_str())
        && s.non_empty >= MIN_NODES
        && distinct <= NAME_MAX_DISTINCT
    {
        return Some(finding(
            Severity::Defect,
            "name_without_content",
            format!(
                "`{label}.{key}` has {distinct} distinct value(s) across {} nodes, {}: \
                 a value that names nothing, often another column read in its place",
                s.non_empty,
                listed(&s.few)
            ),
        ));
    }
    if let Some(ns) = promised_namespace(key) {
        let prefixed: u64 = s.prefixes.values().sum();
        let own = s.prefixes.get(&ns).copied().unwrap_or(0);
        if prefixed >= MIN_PREFIXED && own * 2 >= prefixed && own < prefixed {
            let mut foreign: Vec<(&String, &u64)> = s.prefixes.iter().filter(|(p, _)| **p != ns).collect();
            foreign.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
            let listed = foreign
                .iter()
                .map(|(p, n)| format!("{p}: {n} (e.g. `{}`)", s.prefix_sample[*p]))
                .collect::<Vec<_>>()
                .join(", ");
            return Some(finding(
                Severity::Defect,
                "foreign_namespace",
                format!(
                    "`{label}.{key}` promises {ns} identifiers; {own} of {prefixed} prefixed values \
                     are, the rest are not: {listed}. As a dedup key, a foreign value can merge \
                     two unrelated nodes"
                ),
            ));
        }
    }
    if s.non_empty >= MIN_NODES && s.present == label_nodes && distinct == 1 {
        return Some(finding(
            Severity::Note,
            "constant_value",
            format!(
                "`{label}.{key}` is {} on all {label_nodes} nodes: it tells them apart by nothing",
                listed(&s.few)
            ),
        ));
    }
    None
}

/// Audit one snapshot.
pub fn audit_snapshot_content(path: &Path) -> Result<ContentReport, Box<dyn std::error::Error>> {
    let mut label_nodes: BTreeMap<String, u64> = BTreeMap::new();
    let mut stats: BTreeMap<(String, String), Stat> = BTreeMap::new();
    let mut nodes = 0u64;
    super::keys::visit_snapshot_nodes(path, |node, _version| {
        nodes += 1;
        for label in &node.labels {
            *label_nodes.entry(label.clone()).or_insert(0) += 1;
            for (key, value) in &node.props {
                stats.entry((label.clone(), key.clone())).or_default().add(key, value);
            }
        }
    })?;
    let mut findings: Vec<ContentFinding> = stats
        .iter()
        .filter_map(|((label, key), s)| judge(label, key, label_nodes[label], s))
        .collect();
    findings.sort_by(|a, b| {
        (a.severity != Severity::Defect)
            .cmp(&(b.severity != Severity::Defect))
            .then_with(|| a.label.cmp(&b.label))
            .then_with(|| a.property.cmp(&b.property))
    });
    let defects = findings.iter().filter(|f| f.severity == Severity::Defect).count();
    Ok(ContentReport {
        file: path.display().to_string(),
        nodes,
        labels: label_nodes.len(),
        properties: stats.len(),
        defects,
        notes: findings.len() - defects,
        findings,
    })
}

/// Audit several snapshots, in order.
pub fn audit_snapshots(files: &[PathBuf]) -> Result<Vec<ContentReport>, Box<dyn std::error::Error>> {
    files.iter().map(|f| audit_snapshot_content(f)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Write;

    /// A snapshot file holding `nodes` as `(labels, props)`.
    fn snapshot(nodes: &[(Vec<&str>, Value)]) -> tempfile::NamedTempFile {
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut gz = flate2::write::GzEncoder::new(file.reopen().unwrap(), flate2::Compression::fast());
        let header = json!({
            "format": "sgsnap", "version": 2, "tenant": "t", "node_count": nodes.len(),
            "edge_count": 0, "labels": [], "edge_types": [], "created_at": "2026-12-01T00:00:00Z",
            "samyama_version": "test"
        });
        writeln!(gz, "{header}").unwrap();
        for (i, (labels, props)) in nodes.iter().enumerate() {
            writeln!(gz, "{}", json!({"t": "n", "id": i, "labels": labels, "props": props})).unwrap();
        }
        gz.finish().unwrap();
        file
    }

    fn kinds(report: &ContentReport) -> Vec<(&'static str, String, String)> {
        report.findings.iter().map(|f| (f.kind, f.label.clone(), f.property.clone())).collect()
    }

    #[test]
    fn sider_shape_a_name_that_is_a_term_type() {
        // 5,805 side effects named PT or LLT, with a distinct CUI each.
        let nodes: Vec<_> = (0..200)
            .map(|i| (vec!["SideEffect"], json!({"name": if i % 2 == 0 { "PT" } else { "LLT" }, "umls_cui": format!("C{i:07}")})))
            .collect();
        let r = audit_snapshot_content(snapshot(&nodes).path()).unwrap();
        assert_eq!(kinds(&r), vec![("name_without_content", "SideEffect".into(), "name".into())]);
        assert_eq!(r.findings[0].distinct, 2);
        assert!(r.findings[0].detail.contains("`PT` (100)"), "{}", r.findings[0].detail);
        assert_eq!(r.defects, 1);
    }

    #[test]
    fn health_systems_shape_present_everywhere_empty_everywhere() {
        let nodes: Vec<_> = (0..233)
            .map(|i| (vec!["Country"], json!({"iso_code": format!("C{i}"), "who_region": "", "income_level": "  "})))
            .collect();
        let r = audit_snapshot_content(snapshot(&nodes).path()).unwrap();
        assert_eq!(
            kinds(&r),
            vec![
                ("empty_on_every_node", "Country".into(), "income_level".into()),
                ("empty_on_every_node", "Country".into(), "who_region".into()),
            ]
        );
    }

    #[test]
    fn mondo_shape_a_foreign_namespace_in_an_id_field() {
        let mut nodes: Vec<_> = (0..60).map(|i| (vec!["Disease"], json!({"mondo_id": format!("MONDO:{i:07}")}))).collect();
        nodes.push((vec!["Disease"], json!({"mondo_id": "BFO:0000016"})));
        nodes.push((vec!["Disease"], json!({"mondo_id": "BFO:0000017"})));
        let r = audit_snapshot_content(snapshot(&nodes).path()).unwrap();
        assert_eq!(kinds(&r), vec![("foreign_namespace", "Disease".into(), "mondo_id".into())]);
        assert!(r.findings[0].detail.contains("BFO: 2"), "{}", r.findings[0].detail);
    }

    #[test]
    fn a_constant_is_a_note_not_a_defect() {
        let nodes: Vec<_> = (0..80).map(|i| (vec!["System"], json!({"kind": "production", "name": format!("db{i}")}))).collect();
        let r = audit_snapshot_content(snapshot(&nodes).path()).unwrap();
        assert_eq!(kinds(&r), vec![("constant_value", "System".into(), "kind".into())]);
        assert_eq!((r.defects, r.notes), (0, 1));
    }

    #[test]
    fn healthy_and_small_properties_are_not_reported() {
        let mut nodes: Vec<_> = (0..120)
            .map(|i| {
                (vec!["Drug"], json!({
                    "name": format!("drug {i}"),                    // distinct names
                    "status": if i % 2 == 0 { "approved" } else { "withdrawn" }, // low cardinality, not a name
                    "chembl_id": format!("CHEMBL{i}"),              // no prefixes: not judged
                    "mondo_id": if i < 10 { json!(format!("MONDO:{i}")) } else { Value::Null }, // too few prefixed
                    "flag": i % 3 == 0,
                }))
            })
            .collect();
        // Few nodes: a repeated name proves nothing below MIN_NODES.
        nodes.extend((0..10).map(|_| (vec!["Tiny"], json!({"name": "same"}))));
        let r = audit_snapshot_content(snapshot(&nodes).path()).unwrap();
        assert!(r.findings.is_empty(), "{:?}", r.findings);
        assert_eq!(r.nodes, 130);
        assert_eq!(r.labels, 2);
    }
}

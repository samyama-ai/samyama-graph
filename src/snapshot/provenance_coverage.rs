//! How much of a published knowledge graph traces to a source record
//! (TRUST-04 #1703, KG-04 #1765).
//!
//! Both requirements ask for a number per KG, measured over the published
//! snapshot rather than assumed: the share of nodes and edges that can be
//! followed back to the file they came from, its version, when it was
//! retrieved and how it was transformed. Until this, nothing computed it.
//!
//! ## What counts as traceable
//!
//! A row is traced to a source in one of two ways, and both are counted:
//!
//! * **On the row.** It carries the engine's reserved keys itself:
//!   `__source_uri`, `__source_version`, `__retrieved_at` (see
//!   `crate::provenance` and docs/DATA-PROVENANCE.md).
//! * **By reference.** It carries `source` (or `__source`) naming the `id` of
//!   a `:Source` node, and that node -- the source record -- holds the
//!   details: `uri`, `version`, `retrieved_at`. This is how cybersec-kg does
//!   it: every one of its 1.2M nodes and 2.9M edges names one of ten source
//!   records, so the details are stored once per source, not once per row.
//!
//! A source record is a row of the graph too and is traced by being one.
//!
//! Each of the four facts KG-04 names is measured on its own, so a KG that
//! records URLs and dates but no versions says exactly that:
//!
//! | fact | on the row | on the source record |
//! |---|---|---|
//! | source file | `__source_uri` | `uri` |
//! | version | `__source_version` | `version` |
//! | retrieval date | `__retrieved_at` | `retrieved_at` |
//! | transformation step | `__transform` | `transform` |
//!
//! A row is **traceable** (TRUST-04's ratio) when the first three are known;
//! **fully traceable** (KG-04's) when all four are.
//!
//! A `source` that names no record is reported by name, with how many rows
//! carry it: the row says where it came from, but nothing says what that is.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use flate2::read::GzDecoder;
use serde::Serialize;
use serde_json::Value;

use super::format::SnapshotHeader;

/// The label of a source record.
pub const SOURCE_LABEL: &str = "Source";
/// Keys a row may name its source record by, in the order they are read.
pub const SOURCE_REF_KEYS: [&str; 2] = ["__source", "source"];

/// The four facts, by where each is read on a row and on a source record.
const FACTS: [(&str, &str, &str); 4] = [
    ("source_file", crate::provenance::SOURCE_URI, "uri"),
    ("version", crate::provenance::SOURCE_VERSION, "version"),
    ("retrieved_at", crate::provenance::RETRIEVED_AT, "retrieved_at"),
    ("transformation", "__transform", "transform"),
];

/// Rows, and how many of them each fact reaches.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Coverage {
    pub total: u64,
    /// The first three facts known.
    pub traceable: u64,
    /// All four.
    pub fully_traceable: u64,
    /// `traceable / total`; 1.0 for an empty graph.
    pub traceable_ratio: f64,
    pub fully_traceable_ratio: f64,
    /// Per fact: rows for which it is known.
    pub by_fact: BTreeMap<String, u64>,
}

/// One source name rows refer to.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SourceUse {
    pub name: String,
    pub nodes: u64,
    pub edges: u64,
    /// Whether a `:Source` node with this `id` exists.
    pub has_record: bool,
    /// Facts its record lacks (all four when there is no record).
    pub record_lacks: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ProvenanceCoverage {
    pub file: String,
    pub nodes: Coverage,
    pub edges: Coverage,
    pub source_records: usize,
    /// Every source name rows use, most rows first.
    pub sources: Vec<SourceUse>,
    /// Rows naming no source and carrying none of the facts.
    pub nodes_with_no_provenance: u64,
    pub edges_with_no_provenance: u64,
}

fn known(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) => false,
        Some(Value::String(s)) => !s.trim().is_empty(),
        Some(Value::Array(a)) => !a.is_empty(),
        Some(Value::Object(o)) => !o.is_empty(),
        Some(_) => true,
    }
}

fn source_name(props: &HashMap<String, Value>) -> Option<String> {
    SOURCE_REF_KEYS.iter().find_map(|k| match props.get(*k) {
        Some(Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_string()),
        _ => None,
    })
}

/// What one row says itself: which facts it carries, and the source it names.
#[derive(Default)]
struct Tally {
    /// (facts carried on the row as a bitmask, source name) -> rows.
    by_shape: HashMap<(u8, Option<String>), u64>,
    total: u64,
}

impl Tally {
    fn add(&mut self, props: &HashMap<String, Value>) {
        let mut mask = 0u8;
        for (i, (_, row_key, _)) in FACTS.iter().enumerate() {
            if known(props.get(*row_key)) {
                mask |= 1 << i;
            }
        }
        *self.by_shape.entry((mask, source_name(props))).or_insert(0) += 1;
        self.total += 1;
    }

    /// Resolve against the source records: a fact is known when the row or
    /// its record carries it.
    fn coverage(&self, records: &HashMap<String, u8>, extra_traced: u64) -> (Coverage, u64) {
        let mut c = Coverage { total: self.total + extra_traced, ..Default::default() };
        let mut none = 0;
        let mut facts = [0u64; 4];
        for ((row_mask, name), &n) in &self.by_shape {
            let record_mask = name.as_ref().and_then(|s| records.get(s)).copied().unwrap_or(0);
            let mask = row_mask | record_mask;
            for (i, slot) in facts.iter_mut().enumerate() {
                if mask & (1 << i) != 0 {
                    *slot += n;
                }
            }
            if mask & 0b0111 == 0b0111 {
                c.traceable += n;
            }
            if mask == 0b1111 {
                c.fully_traceable += n;
            }
            if *row_mask == 0 && name.is_none() {
                none += n;
            }
        }
        // Source records are traced by being them.
        c.traceable += extra_traced;
        c.fully_traceable += extra_traced;
        for (i, (fact, _, _)) in FACTS.iter().enumerate() {
            c.by_fact.insert(fact.to_string(), facts[i] + extra_traced);
        }
        let ratio = |x: u64| if c.total == 0 { 1.0 } else { x as f64 / c.total as f64 };
        c.traceable_ratio = ratio(c.traceable);
        c.fully_traceable_ratio = ratio(c.fully_traceable);
        (c, none)
    }
}

/// Measure one snapshot.
pub fn provenance_coverage(path: &Path) -> Result<ProvenanceCoverage, Box<dyn std::error::Error>> {
    let file = File::open(path)?;
    let mut lines = BufReader::new(GzDecoder::new(file)).lines();
    let header: SnapshotHeader =
        serde_json::from_str(&lines.next().ok_or("empty snapshot file: missing header")??)?;
    if header.format != "sgsnap" {
        return Err(format!("{} is not an sgsnap file", path.display()).into());
    }

    let (mut nodes, mut edges) = (Tally::default(), Tally::default());
    // Source record id -> the facts it carries, as a bitmask.
    let mut records: HashMap<String, u8> = HashMap::new();
    let mut record_nodes = 0u64;
    // Source name -> (nodes, edges) naming it.
    let mut uses: HashMap<String, (u64, u64)> = HashMap::new();

    for line in lines {
        let line = line?;
        let row: Value = serde_json::from_str(&line)?;
        let kind = row.get("t").and_then(Value::as_str);
        let props: HashMap<String, Value> = match row.get("props") {
            Some(Value::Object(m)) => m.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            _ => HashMap::new(),
        };
        match kind {
            Some("n") => {
                let is_record = row
                    .get("labels")
                    .and_then(Value::as_array)
                    .is_some_and(|ls| ls.iter().any(|l| l.as_str() == Some(SOURCE_LABEL)));
                if is_record {
                    if let Some(id) = props.get("id").and_then(Value::as_str) {
                        let mut mask = 0u8;
                        for (i, (_, _, record_key)) in FACTS.iter().enumerate() {
                            if known(props.get(*record_key)) {
                                mask |= 1 << i;
                            }
                        }
                        records.insert(id.to_string(), mask);
                    }
                    record_nodes += 1;
                    continue;
                }
                if let Some(name) = source_name(&props) {
                    uses.entry(name).or_default().0 += 1;
                }
                nodes.add(&props);
            }
            Some("e") => {
                if let Some(name) = source_name(&props) {
                    uses.entry(name).or_default().1 += 1;
                }
                edges.add(&props);
            }
            _ => {}
        }
    }

    let (node_cov, nodes_none) = nodes.coverage(&records, record_nodes);
    let (edge_cov, edges_none) = edges.coverage(&records, 0);
    let mut sources: Vec<SourceUse> = uses
        .into_iter()
        .map(|(name, (n, e))| {
            let mask = records.get(&name).copied();
            SourceUse {
                has_record: mask.is_some(),
                record_lacks: FACTS
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mask.unwrap_or(0) & (1 << i) == 0)
                    .map(|(_, (fact, _, _))| fact.to_string())
                    .collect(),
                name,
                nodes: n,
                edges: e,
            }
        })
        .collect();
    sources.sort_by(|a, b| (b.nodes + b.edges).cmp(&(a.nodes + a.edges)).then_with(|| a.name.cmp(&b.name)));

    Ok(ProvenanceCoverage {
        file: path.display().to_string(),
        nodes: node_cov,
        edges: edge_cov,
        source_records: records.len(),
        sources,
        nodes_with_no_provenance: nodes_none,
        edges_with_no_provenance: edges_none,
    })
}

/// Measure several snapshots, in order.
pub fn provenance_coverage_all(files: &[PathBuf]) -> Result<Vec<ProvenanceCoverage>, Box<dyn std::error::Error>> {
    files.iter().map(|f| provenance_coverage(f)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Write;

    fn snapshot(rows: &[Value]) -> tempfile::NamedTempFile {
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut gz = flate2::write::GzEncoder::new(file.reopen().unwrap(), flate2::Compression::fast());
        let header = json!({
            "format": "sgsnap", "version": 2, "tenant": "t", "node_count": 0, "edge_count": 0,
            "labels": [], "edge_types": [], "created_at": "2026-12-03T00:00:00Z", "samyama_version": "test"
        });
        writeln!(gz, "{header}").unwrap();
        for r in rows {
            writeln!(gz, "{r}").unwrap();
        }
        gz.finish().unwrap();
        file
    }

    fn node(id: u64, labels: &[&str], props: Value) -> Value {
        json!({"t": "n", "id": id, "labels": labels, "props": props})
    }

    fn edge(id: u64, props: Value) -> Value {
        json!({"t": "e", "id": id, "src": 0, "tgt": 1, "type": "R", "props": props})
    }

    #[test]
    fn rows_that_name_a_complete_source_record_are_traceable() {
        // The cybersec-kg shape: a short name on every row, the details once.
        let file = snapshot(&[
            node(0, &["Source"], json!({"id": "nvd", "uri": ["https://nvd"], "version": "2.0", "retrieved_at": "2026-11-18"})),
            node(1, &["CVE"], json!({"id": "CVE-1", "source": "nvd"})),
            node(2, &["CVE"], json!({"id": "CVE-2", "source": "nvd"})),
            edge(0, json!({"source": "nvd"})),
        ]);
        let r = provenance_coverage(file.path()).unwrap();
        assert_eq!((r.nodes.total, r.nodes.traceable), (3, 3), "two rows and their record");
        assert_eq!(r.nodes.traceable_ratio, 1.0);
        assert_eq!((r.edges.total, r.edges.traceable), (1, 1));
        // No transformation step recorded anywhere: traceable, not fully.
        assert_eq!(r.nodes.fully_traceable, 1, "only the record itself");
        assert_eq!(r.sources[0].record_lacks, vec!["transformation".to_string()]);
        assert_eq!(r.source_records, 1);
    }

    #[test]
    fn a_source_name_with_no_record_is_named_and_not_traced() {
        let file = snapshot(&[
            node(0, &["Source"], json!({"id": "nvd", "uri": "u", "version": "v", "retrieved_at": "d"})),
            node(1, &["CVE"], json!({"source": "nvd"})),
            node(2, &["Asset"], json!({"source": "opensecops-twin"})),
            node(3, &["Asset"], json!({"source": "opensecops-twin"})),
        ]);
        let r = provenance_coverage(file.path()).unwrap();
        assert_eq!((r.nodes.total, r.nodes.traceable), (4, 2));
        assert_eq!(r.nodes.traceable_ratio, 0.5);
        let twin = r.sources.iter().find(|s| s.name == "opensecops-twin").unwrap();
        assert!(!twin.has_record);
        assert_eq!(twin.nodes, 2);
        assert_eq!(twin.record_lacks.len(), 4);
        assert_eq!(r.nodes_with_no_provenance, 0, "they name a source, just an unrecorded one");
    }

    #[test]
    fn the_engines_reserved_keys_on_the_row_count_too() {
        let file = snapshot(&[
            node(0, &["Fact"], json!({"__source_uri": "u", "__source_version": "v", "__retrieved_at": "d", "__transform": "etl@abc"})),
            node(1, &["Fact"], json!({"__source_uri": "u", "__retrieved_at": "d"})),
            node(2, &["Fact"], json!({"name": "nothing"})),
        ]);
        let r = provenance_coverage(file.path()).unwrap();
        assert_eq!((r.nodes.traceable, r.nodes.fully_traceable), (1, 1));
        assert_eq!(r.nodes.by_fact["source_file"], 2);
        assert_eq!(r.nodes.by_fact["version"], 1);
        assert_eq!(r.nodes_with_no_provenance, 1);
    }

    #[test]
    fn a_record_missing_a_fact_leaves_its_rows_short_of_it() {
        // A record with no version: its rows know the file and date only.
        let file = snapshot(&[
            node(0, &["Source"], json!({"id": "s", "uri": "u", "retrieved_at": "d", "transform": "etl"})),
            node(1, &["X"], json!({"source": "s"})),
            node(2, &["X"], json!({"source": "s", "__source_version": "1.0"})),
        ]);
        let r = provenance_coverage(file.path()).unwrap();
        // Row 1 lacks a version; row 2 carries its own, so it is complete.
        assert_eq!(r.nodes.by_fact["version"], 2, "row 2 and the record");
        assert_eq!(r.nodes.traceable, 2);
        assert_eq!(r.nodes.fully_traceable, 2);
        assert_eq!(r.sources[0].record_lacks, vec!["version".to_string()]);
    }

    #[test]
    fn a_graph_with_no_provenance_reads_zero_not_unknown() {
        let file = snapshot(&[node(0, &["Movie"], json!({"title": "A"})), edge(0, json!({}))]);
        let r = provenance_coverage(file.path()).unwrap();
        assert_eq!((r.nodes.traceable_ratio, r.edges.traceable_ratio), (0.0, 0.0));
        assert_eq!((r.nodes_with_no_provenance, r.edges_with_no_provenance), (1, 1));
        assert!(r.sources.is_empty());
    }
}

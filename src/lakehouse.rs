//! Table-to-graph projection from Parquet (#2101, INT-05).
//!
//! `LOAD PARQUET` maps a file in Cypher, one query per file. This maps a
//! whole set of tables in one declaration -- which files are which labels,
//! which column is each node's key, which files are relationships and which
//! columns name their ends -- and loads it in one call:
//!
//! ```yaml
//! nodes:
//!   - file: people.parquet
//!     label: Person
//!     id: person_id            # the column edges refer to; unique per label
//!     properties: [person_id, name, emb]   # optional; default every column
//!     rename: {person_id: id}  # optional
//! edges:
//!   - file: knows.parquet
//!     type: KNOWS
//!     source: {label: Person, column: src}
//!     target: {label: Person, column: dst}
//!     properties: [since]      # optional; default every other column
//!     on_missing: fail         # or skip: an end no node has
//! ```
//!
//! Used by `CALL db.lakehouse.project(mapping)` (files under the import
//! directory, as `LOAD CSV`) and `samyama import parquet --mapping m.yaml`
//! (files beside the mapping). Columns keep their Arrow types as
//! `LOAD PARQUET` reads them, embeddings as vectors. Every node file is
//! loaded before any edge file, so an edge may name a node from any file.
//!
//! Nothing is half-done: the files' schemas, the mapping's columns, every
//! node key and every edge end are checked as they are read, and the first
//! problem refuses the whole projection with the file and column named,
//! after deleting what it had created.

use std::collections::BTreeMap;
#[cfg(feature = "arrow")]
use std::collections::HashMap;
use std::path::{Path, PathBuf};
#[cfg(feature = "arrow")]
use std::time::Instant;

use serde::Deserialize;

#[cfg(feature = "arrow")]
use crate::export::import::{cell, converts};
use crate::graph::{GraphStore, NodeId};
#[cfg(feature = "arrow")]
use crate::graph::{EdgeType, Label, PropertyMap, PropertyValue};

/// One projection: node tables, then relationship tables.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Mapping {
    pub nodes: Vec<NodeTable>,
    #[serde(default)]
    pub edges: Vec<EdgeTable>,
}

/// A Parquet file whose rows are nodes of one label.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct NodeTable {
    pub file: String,
    pub label: String,
    /// The column that identifies a row, for edges to refer to.
    pub id: String,
    /// The columns kept as properties; every column when absent.
    #[serde(default)]
    pub properties: Option<Vec<String>>,
    /// Column -> property name, for the columns kept.
    #[serde(default)]
    pub rename: BTreeMap<String, String>,
}

/// One end of a relationship: a node label, and the column holding its key.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct EndRef {
    pub label: String,
    pub column: String,
}

/// What to do with a row whose end matches no node.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum OnMissing {
    /// Refuse the projection, naming the file and the key.
    #[default]
    Fail,
    /// Skip the row and count it.
    Skip,
}

/// A Parquet file whose rows are relationships of one type.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct EdgeTable {
    pub file: String,
    #[serde(rename = "type")]
    pub edge_type: String,
    pub source: EndRef,
    pub target: EndRef,
    /// The columns kept as properties; every column but the two ends when
    /// absent.
    #[serde(default)]
    pub properties: Option<Vec<String>>,
    #[serde(default)]
    pub on_missing: OnMissing,
}

/// What a projection did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Projected {
    pub nodes_projected: usize,
    pub edges_projected: usize,
    /// Rows skipped under `on_missing: skip`.
    pub edges_skipped: usize,
    pub files: usize,
    pub elapsed_ms: u64,
}

/// Why a projection was refused.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectError(pub String);

impl std::fmt::Display for ProjectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ProjectError {}

fn fail<T>(msg: impl Into<String>) -> Result<T, ProjectError> {
    Err(ProjectError(msg.into()))
}

impl Mapping {
    /// A mapping from YAML or JSON text (JSON is YAML).
    pub fn parse(text: &str) -> Result<Self, ProjectError> {
        serde_yaml::from_str(text).map_err(|e| ProjectError(format!("bad mapping: {e}")))
    }

    /// Refuse a mapping that cannot be loaded before opening any file.
    fn check(&self) -> Result<(), ProjectError> {
        if self.nodes.is_empty() {
            return fail("the mapping has no node tables");
        }
        let mut labels = std::collections::BTreeSet::new();
        for n in &self.nodes {
            if n.label.trim().is_empty() || n.id.trim().is_empty() {
                return fail(format!("node table {}: label and id are required", n.file));
            }
            if !labels.insert(n.label.as_str()) {
                return fail(format!(
                    "two node tables have label {}; keys are unique per label, so give each table its own",
                    n.label
                ));
            }
        }
        for e in &self.edges {
            if e.edge_type.trim().is_empty() {
                return fail(format!("edge table {}: type is required", e.file));
            }
            for end in [&e.source, &e.target] {
                if !labels.contains(end.label.as_str()) {
                    return fail(format!(
                        "edge table {} refers to label {}, which no node table loads",
                        e.file, end.label
                    ));
                }
            }
        }
        Ok(())
    }
}

/// A key a node is found by: its type and value, so `1` and `"1"` differ.
#[cfg(feature = "arrow")]
fn key(v: &PropertyValue) -> String {
    format!("{v:?}")
}

/// Every record batch of the Parquet file at `path`, after checking each
/// column of `wanted` exists and converts.
#[cfg(feature = "arrow")]
fn batches(path: &Path, file: &str, wanted: &[String]) -> Result<Vec<arrow::record_batch::RecordBatch>, ProjectError> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let f = std::fs::File::open(path).map_err(|e| ProjectError(format!("{file}: {e}")))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(f).map_err(|e| ProjectError(format!("{file}: {e}")))?;
    let schema = builder.schema().clone();
    for col in wanted {
        let Ok(field) = schema.field_with_name(col) else {
            let have: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            return fail(format!("{file} has no column {col}; it has {}", have.join(", ")));
        };
        if !converts(field.data_type()) {
            return fail(format!("{file}: no property type for column {col} ({})", field.data_type()));
        }
    }
    let reader = builder.build().map_err(|e| ProjectError(format!("{file}: {e}")))?;
    reader
        .map(|b| b.map_err(|e| ProjectError(format!("{file}: {e}"))))
        .collect()
}

#[cfg(feature = "arrow")]
fn column_names(path: &Path, file: &str) -> Result<Vec<String>, ProjectError> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let f = std::fs::File::open(path).map_err(|e| ProjectError(format!("{file}: {e}")))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(f).map_err(|e| ProjectError(format!("{file}: {e}")))?;
    Ok(builder.schema().fields().iter().map(|f| f.name().clone()).collect())
}

/// Load `mapping` into `store` for `tenant`, opening each file through
/// `open` (which resolves and may refuse a path: the import gate for the
/// procedure, the mapping's directory for the CLI).
///
/// All or nothing: a projection refused part-way deletes the nodes it had
/// created, and their relationships with them, before returning the error.
pub fn project(
    store: &mut GraphStore,
    tenant: &str,
    mapping: &Mapping,
    open: &dyn Fn(&str) -> Result<PathBuf, ProjectError>,
) -> Result<Projected, ProjectError> {
    let mut created: Vec<NodeId> = Vec::new();
    let out = project_inner(store, tenant, mapping, open, &mut created);
    if out.is_err() {
        // Reverse order; deleting a node deletes its relationships.
        for id in created.iter().rev() {
            let _ = store.delete_node(tenant, *id);
        }
    }
    out
}

/// Reading Parquet is not in a build without the `arrow` feature.
#[cfg(not(feature = "arrow"))]
fn project_inner(
    _store: &mut GraphStore,
    _tenant: &str,
    mapping: &Mapping,
    _open: &dyn Fn(&str) -> Result<PathBuf, ProjectError>,
    _created: &mut Vec<NodeId>,
) -> Result<Projected, ProjectError> {
    mapping.check()?;
    fail("projecting Parquet files is not in this build: it was built without the `arrow` feature, as the Edge build is")
}

#[cfg(feature = "arrow")]
fn project_inner(
    store: &mut GraphStore,
    tenant: &str,
    mapping: &Mapping,
    open: &dyn Fn(&str) -> Result<PathBuf, ProjectError>,
    created: &mut Vec<NodeId>,
) -> Result<Projected, ProjectError> {
    let started = Instant::now();
    mapping.check()?;
    let mut stats = Projected::default();
    // label -> key -> node
    let mut nodes: HashMap<String, HashMap<String, NodeId>> = HashMap::new();

    for table in &mapping.nodes {
        let path = open(&table.file)?;
        let columns = match &table.properties {
            Some(p) => p.clone(),
            None => column_names(&path, &table.file)?,
        };
        let mut wanted = columns.clone();
        if !wanted.contains(&table.id) {
            wanted.push(table.id.clone());
        }
        let data = batches(&path, &table.file, &wanted)?;
        let rows: usize = data.iter().map(|b| b.num_rows()).sum();
        store
            .admits_bulk(rows as u64, 0)
            .map_err(|e| ProjectError(format!("{}: {e}", table.file)))?;
        let keys = nodes.entry(table.label.clone()).or_default();
        let label = Label::new(&table.label);
        for batch in &data {
            let schema = batch.schema();
            let index = |c: &str| schema.index_of(c).expect("checked in batches()");
            let id_col = batch.column(index(&table.id));
            let cols: Vec<(String, usize)> = columns
                .iter()
                .map(|c| (table.rename.get(c).cloned().unwrap_or_else(|| c.clone()), index(c)))
                .collect();
            for row in 0..batch.num_rows() {
                let Some(id) = cell(id_col.as_ref(), row) else {
                    return fail(format!("{}: row {} has no {}", table.file, stats.nodes_projected, table.id));
                };
                let k = key(&id);
                if keys.contains_key(&k) {
                    return fail(format!(
                        "{}: {} {id:?} appears twice; the id column must be unique per label",
                        table.file, table.id
                    ));
                }
                let mut props = PropertyMap::new();
                for (name, i) in &cols {
                    if let Some(v) = cell(batch.column(*i).as_ref(), row) {
                        props.insert(name.clone(), v);
                    }
                }
                let n = store.create_node_with_properties(tenant, vec![label.clone()], props);
                created.push(n);
                keys.insert(k, n);
                stats.nodes_projected += 1;
            }
        }
        stats.files += 1;
    }

    for table in &mapping.edges {
        let path = open(&table.file)?;
        let ends = [table.source.column.clone(), table.target.column.clone()];
        let columns = match &table.properties {
            Some(p) => p.clone(),
            None => column_names(&path, &table.file)?.into_iter().filter(|c| !ends.contains(c)).collect(),
        };
        let mut wanted = columns.clone();
        wanted.extend(ends.iter().cloned());
        let data = batches(&path, &table.file, &wanted)?;
        let rows: usize = data.iter().map(|b| b.num_rows()).sum();
        store
            .admits_bulk(0, rows as u64)
            .map_err(|e| ProjectError(format!("{}: {e}", table.file)))?;
        let edge_type = EdgeType::new(&table.edge_type);
        for batch in &data {
            let schema = batch.schema();
            let index = |c: &str| schema.index_of(c).expect("checked in batches()");
            let lookup = |end: &EndRef, row: usize| -> Result<Option<NodeId>, ProjectError> {
                let Some(v) = cell(batch.column(index(&end.column)).as_ref(), row) else {
                    return Ok(None);
                };
                Ok(nodes.get(&end.label).and_then(|m| m.get(&key(&v))).copied())
            };
            for row in 0..batch.num_rows() {
                let (s, t) = (lookup(&table.source, row)?, lookup(&table.target, row)?);
                let (Some(s), Some(t)) = (s, t) else {
                    match table.on_missing {
                        OnMissing::Skip => {
                            stats.edges_skipped += 1;
                            continue;
                        }
                        OnMissing::Fail => {
                            let show = |end: &EndRef| {
                                cell(batch.column(index(&end.column)).as_ref(), row)
                                    .map_or("null".to_string(), |v| format!("{v:?}"))
                            };
                            return fail(format!(
                                "{}: row {} names {} {} -> {} {}, and no node has that key \
                                 (on_missing: skip to leave such rows out)",
                                table.file,
                                row,
                                table.source.label,
                                show(&table.source),
                                table.target.label,
                                show(&table.target)
                            ));
                        }
                    }
                };
                let mut props = PropertyMap::new();
                for c in &columns {
                    if let Some(v) = cell(batch.column(index(c)).as_ref(), row) {
                        props.insert(c.clone(), v);
                    }
                }
                store
                    .create_edge_with_properties(s, t, edge_type.clone(), props)
                    .map_err(|e| ProjectError(format!("{}: {e}", table.file)))?;
                stats.edges_projected += 1;
            }
        }
        stats.files += 1;
    }
    if stats.nodes_projected > 0 || stats.edges_projected > 0 {
        store.finish_bulk_load();
    }
    stats.elapsed_ms = started.elapsed().as_millis() as u64;
    Ok(stats)
}

/// `open` for a mapping file's own directory: a relative `file` is beside
/// the mapping; an absolute one is taken as it is (the CLI's user owns both).
pub fn beside(base: &Path) -> impl Fn(&str) -> Result<PathBuf, ProjectError> + '_ {
    move |file: &str| {
        let p = Path::new(file.strip_prefix("file://").unwrap_or(file));
        let path = if p.is_absolute() { p.to_path_buf() } else { base.join(p) };
        if path.is_file() {
            Ok(path)
        } else {
            fail(format!("{file}: no such file ({})", path.display()))
        }
    }
}

/// `open` under the server's import directory, with `LOAD CSV`'s rules.
pub fn under_import_root(file: &str) -> Result<PathBuf, ProjectError> {
    crate::query::csv_source::resolve(file)
        .map_err(|e| ProjectError(e.to_string().replace("LOAD CSV", "db.lakehouse.project")))
}

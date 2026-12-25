//! Incremental backup (`.sgsnap` delta) and Point-in-Time Restore (`PITR`) (`REL-05`, `#1653`, `CH-BACKUP`).
//!
//! Provides:
//! 1. Timestamp parsing (`RFC 3339`, `YYYY-MM-DD`, `YYYY-MM-DD HH:MM:SS`, or Unix seconds/millis).
//! 2. Incremental `.sgsnap` delta export (`SnapshotHeader { incremental: true, since, ... }`)
//!    carrying upserted nodes (`"t":"n"`), upserted edges (`"t":"e"`), deleted node tombstones
//!    (`"t":"dn"`), and deleted edge tombstones (`"t":"de"`).
//! 3. Non-destructive point-in-time `.sgsnap` export (`?at=<ts>`) and in-place PITR restore
//!    (`?to=<ts>`, `CALL db.restoreToPointInTime`, `RESTORE DATABASE TO TIMESTAMP`, `samyama pitr`).
//! 4. Durable `<data_path>/last_backup.json` & `<data_path>/pitr.jsonl` metadata for offline CLI
//!    `samyama backup`, `samyama restore`, and `samyama pitr` across restarts.

use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, TimeZone, Utc};
use flate2::write::GzEncoder;
use flate2::Compression;
use serde::{Deserialize, Serialize};

use crate::graph::store::IncrementalDelta;
use crate::graph::{Edge, EdgeId, EdgeType, GraphStore, Label, Node, NodeId};

use super::encryption::{self, KEY_BYTES};
use super::format::{
    ExportStats, SnapshotDeletedEdge, SnapshotDeletedNode, SnapshotEdge, SnapshotHeader,
    SnapshotIndexCatalog, SnapshotNode, SNAPSHOT_VERSION,
};
use super::{json_to_property, property_to_json, WriteOptions};

/// Default PITR retention window: 7 days (`604,800` seconds).
pub const DEFAULT_PITR_RETENTION_SECS: u64 = 7 * 24 * 3600;

/// Configured PITR retention window in milliseconds, from `SAMYAMA_PITR_RETENTION_SECS`
/// (defaults to 7 days; minimum 1 second).
pub fn configured_pitr_retention_ms() -> i64 {
    let secs = std::env::var("SAMYAMA_PITR_RETENTION_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&s| s > 0)
        .unwrap_or(DEFAULT_PITR_RETENTION_SECS);
    (secs.saturating_mul(1_000)).min(i64::MAX as u64) as i64
}

/// Parse a timestamp accepted by `since` / `at` / `to` / `AS OF SYSTEM TIME` into
/// milliseconds since the Unix epoch.
///
/// Accepts:
/// - RFC 3339 (`2026-12-25T13:20:05Z`, `2026-12-25T13:20:05.123+05:30`)
/// - ISO date (`2000-01-01` -> `2000-01-01T00:00:00Z`)
/// - UTC datetime without zone (`2026-12-25 13:20:05` or `2026-12-25T13:20:05`)
/// - Unix epoch seconds (`<= 10` digits) or milliseconds (`>= 11` digits)
pub fn parse_timestamp_ms(raw: &str) -> Result<i64, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("timestamp must not be empty".to_string());
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.timestamp_millis());
    }
    if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        if let Some(ndt) = d.and_hms_opt(0, 0, 0) {
            return Ok(Utc.from_utc_datetime(&ndt).timestamp_millis());
        }
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Ok(Utc.from_utc_datetime(&ndt).timestamp_millis());
        }
    }
    if s.bytes().all(|b| b.is_ascii_digit()) {
        if let Ok(n) = s.parse::<i64>() {
            return Ok(if s.len() <= 10 {
                n.saturating_mul(1_000)
            } else {
                n
            });
        }
    }
    Err(format!(
        "invalid timestamp {raw:?}; expected RFC 3339 (e.g. '2026-01-02T15:04:05Z'), 'YYYY-MM-DD', or Unix epoch"
    ))
}

/// Format epoch milliseconds as canonical RFC 3339 UTC (`...Z`).
pub fn format_timestamp_ms(ms: i64) -> String {
    Utc.timestamp_millis_opt(ms)
        .single()
        .unwrap_or_else(Utc::now)
        .to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// Export an incremental `.sgsnap` delta containing only entities added, updated,
/// or deleted since `since_ms` (`REL-05`, `#1653`).
pub fn export_incremental_with_key(
    store: &GraphStore,
    delta: &IncrementalDelta,
    since_ms: i64,
    writer: impl Write,
    key: Option<&[u8; KEY_BYTES]>,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    match key {
        None => export_incremental_plain(store, delta, since_ms, writer),
        Some(k) => {
            let mut enc = encryption::EncryptingWriter::new(writer, k)?;
            let stats = export_incremental_plain(store, delta, since_ms, &mut enc)?;
            enc.finish()?;
            Ok(stats)
        }
    }
}

fn export_incremental_plain(
    store: &GraphStore,
    delta: &IncrementalDelta,
    since_ms: i64,
    writer: impl Write,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    let mut label_set: HashSet<String> = HashSet::new();
    for node in &delta.upserted_nodes {
        for l in &node.labels {
            label_set.insert(l.as_str().to_string());
        }
    }
    let mut edge_type_set: HashSet<String> = HashSet::new();
    for edge in &delta.upserted_edges {
        edge_type_set.insert(edge.edge_type.as_str().to_string());
    }
    let mut labels: Vec<String> = label_set.into_iter().collect();
    labels.sort();
    let mut edge_types: Vec<String> = edge_type_set.into_iter().collect();
    edge_types.sort();

    let node_count = delta.upserted_nodes.len() as u64;
    let edge_count = delta.upserted_edges.len() as u64;
    let deleted_node_count = delta.deleted_nodes.len() as u64;
    let deleted_edge_count = delta.deleted_edges.len() as u64;

    let mut counting = CountingWriter {
        inner: writer,
        bytes: 0,
    };
    {
        let mut gz = GzEncoder::new(&mut counting, Compression::default());
        let header = SnapshotHeader {
            format: "sgsnap".to_string(),
            version: SNAPSHOT_VERSION,
            tenant: "default".to_string(),
            node_count,
            edge_count,
            labels: labels.clone(),
            edge_types: edge_types.clone(),
            created_at: Utc::now().to_rfc3339(),
            samyama_version: crate::VERSION.to_string(),
            dropped: Vec::new(),
            queries: None,
            read_only: false,
            results: None,
            sources: Vec::new(),
            structures: store.structure_registry.list(),
            icons: store.icon_style().cloned(),
            incremental: true,
            since: Some(format_timestamp_ms(since_ms)),
            as_of: None,
            deleted_node_count,
            deleted_edge_count,
        };
        serde_json::to_writer(&mut gz, &header)?;
        gz.write_all(b"\n")?;

        let catalog = SnapshotIndexCatalog {
            t: "i".to_string(),
            definitions: store
                .index_catalog()
                .definitions
                .into_iter()
                .filter(|d| {
                    !matches!(
                        d,
                        crate::index::catalog::IndexDefinition::Hierarchy { .. }
                    )
                })
                .collect(),
        };
        serde_json::to_writer(&mut gz, &catalog)?;
        gz.write_all(b"\n")?;

        for node in &delta.upserted_nodes {
            let props: HashMap<String, serde_json::Value> = node
                .properties
                .iter()
                .map(|(k, v)| (k.clone(), property_to_json(v)))
                .collect();
            let mut n_labels: Vec<String> =
                node.labels.iter().map(|l| l.as_str().to_string()).collect();
            n_labels.sort();
            let snap_node = SnapshotNode {
                t: "n".to_string(),
                id: node.id.as_u64(),
                labels: n_labels,
                props,
                created_at: node.created_at,
                updated_at: node.updated_at,
            };
            serde_json::to_writer(&mut gz, &snap_node)?;
            gz.write_all(b"\n")?;
        }

        for edge in &delta.upserted_edges {
            let props: HashMap<String, serde_json::Value> = edge
                .properties
                .iter()
                .map(|(k, v)| (k.clone(), property_to_json(v)))
                .collect();
            let snap_edge = SnapshotEdge {
                t: "e".to_string(),
                id: edge.id.as_u64(),
                src: edge.source.as_u64(),
                tgt: edge.target.as_u64(),
                edge_type: edge.edge_type.as_str().to_string(),
                props,
            };
            serde_json::to_writer(&mut gz, &snap_edge)?;
            gz.write_all(b"\n")?;
        }

        // Delete edges before nodes so endpoints exist until their edges are removed.
        for &eid in &delta.deleted_edges {
            let rec = SnapshotDeletedEdge {
                t: "de".to_string(),
                id: eid,
            };
            serde_json::to_writer(&mut gz, &rec)?;
            gz.write_all(b"\n")?;
        }
        for &nid in &delta.deleted_nodes {
            let rec = SnapshotDeletedNode {
                t: "dn".to_string(),
                id: nid,
            };
            serde_json::to_writer(&mut gz, &rec)?;
            gz.write_all(b"\n")?;
        }

        gz.finish()?;
    }

    Ok(ExportStats {
        node_count,
        edge_count,
        bytes_written: counting.bytes,
        labels,
        edge_types,
        dropped: Vec::new(),
    })
}

/// Non-destructively export the graph as it existed at `at_ms` (`POST /api/snapshot/export?at=`).
pub fn export_at_timestamp_with_key(
    store: &GraphStore,
    at_ms: i64,
    opts: &WriteOptions,
    writer: impl Write,
    key: Option<&[u8; KEY_BYTES]>,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    let at_store = store.snapshot_store_at_timestamp(at_ms)?;
    match key {
        None => super::export_tenant_with_options(&at_store, writer, opts),
        Some(k) => super::export_tenant_encrypted_with_options(&at_store, writer, k, opts),
    }
}

struct CountingWriter<W> {
    inner: W,
    bytes: u64,
}

impl<W: Write> Write for CountingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.bytes += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

// ── Durable `<data_path>` Backup & PITR Metadata for CLI (`samyama backup|restore|pitr`) ──

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LastBackupMeta {
    pub timestamp_ms: i64,
    pub timestamp: String,
    pub path: String,
    pub incremental: bool,
    pub node_count: u64,
    pub edge_count: u64,
}

pub fn last_backup_meta_path(data_dir: &Path) -> PathBuf {
    data_dir.join("last_backup.json")
}

pub fn read_last_backup_meta(data_dir: &Path) -> Option<LastBackupMeta> {
    let raw = std::fs::read_to_string(last_backup_meta_path(data_dir)).ok()?;
    serde_json::from_str(&raw).ok()
}

pub fn write_last_backup_meta(data_dir: &Path, meta: &LastBackupMeta) -> std::io::Result<()> {
    let json = serde_json::to_string_pretty(meta).map_err(std::io::Error::other)?;
    std::fs::write(last_backup_meta_path(data_dir), json)
}

/// One persisted PITR undo/redo commit entry in `<data_path>/pitr.jsonl` so
/// offline `samyama pitr --data-path <dir> --to <ts>` and `samyama backup --incremental`
/// work across server restarts.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DurablePitrCommit {
    pub ts_ms: i64,
    pub before_nodes: Vec<SnapshotNode>,
    pub after_nodes: Vec<SnapshotNode>,
    pub deleted_nodes: Vec<u64>,
    pub before_edges: Vec<SnapshotEdge>,
    pub after_edges: Vec<SnapshotEdge>,
    pub deleted_edges: Vec<u64>,
}

pub fn pitr_journal_path(data_dir: &Path) -> PathBuf {
    data_dir.join("pitr.jsonl")
}

pub fn node_to_snapshot_node(node: &Node) -> SnapshotNode {
    let mut labels: Vec<String> = node.labels.iter().map(|l| l.as_str().to_string()).collect();
    labels.sort();
    let props = node
        .properties
        .iter()
        .map(|(k, v)| (k.clone(), property_to_json(v)))
        .collect();
    SnapshotNode {
        t: "n".to_string(),
        id: node.id.as_u64(),
        labels,
        props,
        created_at: node.created_at,
        updated_at: node.updated_at,
    }
}

pub fn edge_to_snapshot_edge(edge: &Edge) -> SnapshotEdge {
    let props = edge
        .properties
        .iter()
        .map(|(k, v)| (k.clone(), property_to_json(v)))
        .collect();
    SnapshotEdge {
        t: "e".to_string(),
        id: edge.id.as_u64(),
        src: edge.source.as_u64(),
        tgt: edge.target.as_u64(),
        edge_type: edge.edge_type.as_str().to_string(),
        props,
    }
}

pub fn snapshot_node_to_node(sn: &SnapshotNode) -> Node {
    let mut n = Node::with_labels(
        NodeId::new(sn.id),
        sn.labels.iter().map(|l| Label::new(l.as_str())),
    );
    n.created_at = sn.created_at;
    n.updated_at = sn.updated_at;
    for (k, v) in &sn.props {
        n.properties.insert(k.clone(), json_to_property(v));
    }
    n
}

pub fn snapshot_edge_to_edge(se: &SnapshotEdge) -> Edge {
    let mut e = Edge::new(
        EdgeId::new(se.id),
        NodeId::new(se.src),
        NodeId::new(se.tgt),
        EdgeType::new(se.edge_type.as_str()),
    );
    for (k, v) in &se.props {
        e.properties.insert(k.clone(), json_to_property(v));
    }
    e
}

pub fn append_durable_pitr_commit(data_dir: &Path, entry: &DurablePitrCommit) {
    if entry.before_nodes.is_empty()
        && entry.after_nodes.is_empty()
        && entry.deleted_nodes.is_empty()
        && entry.before_edges.is_empty()
        && entry.after_edges.is_empty()
        && entry.deleted_edges.is_empty()
    {
        return;
    }
    if let Ok(mut f) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(pitr_journal_path(data_dir))
    {
        if let Ok(line) = serde_json::to_string(entry) {
            let _ = writeln!(f, "{line}");
        }
    }
}

pub fn read_durable_pitr_commits(data_dir: &Path) -> Vec<DurablePitrCommit> {
    let Ok(f) = File::open(pitr_journal_path(data_dir)) else {
        return Vec::new();
    };
    BufReader::new(f)
        .lines()
        .map_while(Result::ok)
        .filter(|l| !l.trim().is_empty())
        .filter_map(|l| serde_json::from_str::<DurablePitrCommit>(&l).ok())
        .collect()
}

/// Apply offline PITR undo from `<data_dir>/pitr.jsonl` onto `store` down to `target_ms`.
pub fn rewind_store_from_journal(
    store: &mut GraphStore,
    commits: &[DurablePitrCommit],
    target_ms: i64,
) {
    for commit in commits.iter().rev() {
        if commit.ts_ms <= target_ms {
            break;
        }
        let before_node_map: HashMap<u64, &SnapshotNode> =
            commit.before_nodes.iter().map(|n| (n.id, n)).collect();
        let before_edge_map: HashMap<u64, &SnapshotEdge> =
            commit.before_edges.iter().map(|e| (e.id, e)).collect();

        // 1. Delete edges created in `commit`
        for ae in &commit.after_edges {
            if !before_edge_map.contains_key(&ae.id) {
                let _ = store.delete_edge(EdgeId::new(ae.id));
            }
        }
        // 2. Delete nodes created in `commit`
        for an in &commit.after_nodes {
            if !before_node_map.contains_key(&an.id) {
                let _ = store.delete_node("default", NodeId::new(an.id));
            }
        }
        // 3. Restore nodes that existed before `commit` (deleted or modified)
        for bn in &commit.before_nodes {
            let _ = store.apply_incremental_node_upsert(snapshot_node_to_node(bn));
        }
        // 4. Restore edges that existed before `commit` (deleted or modified)
        for be in &commit.before_edges {
            let _ = store.apply_incremental_edge_upsert(snapshot_edge_to_edge(be));
        }
    }
}

/// Build an [`IncrementalDelta`] from `store` and `<data_dir>/pitr.jsonl` since `since_ms`.
pub fn incremental_delta_from_journal(
    store: &GraphStore,
    commits: &[DurablePitrCommit],
    since_ms: i64,
) -> IncrementalDelta {
    if commits.is_empty() {
        return store
            .incremental_delta_since_timestamp(since_ms)
            .unwrap_or_default();
    }
    let mut touched_nodes: HashSet<u64> = HashSet::new();
    let mut touched_edges: HashSet<u64> = HashSet::new();
    let mut existed_before_nodes: HashSet<u64> = HashSet::new();
    let mut existed_before_edges: HashSet<u64> = HashSet::new();

    for c in commits {
        if c.ts_ms <= since_ms {
            continue;
        }
        for bn in &c.before_nodes {
            if !touched_nodes.contains(&bn.id) {
                existed_before_nodes.insert(bn.id);
            }
            touched_nodes.insert(bn.id);
        }
        for an in &c.after_nodes {
            touched_nodes.insert(an.id);
        }
        for &dn in &c.deleted_nodes {
            touched_nodes.insert(dn);
        }
        for be in &c.before_edges {
            if !touched_edges.contains(&be.id) {
                existed_before_edges.insert(be.id);
            }
            touched_edges.insert(be.id);
        }
        for ae in &c.after_edges {
            touched_edges.insert(ae.id);
        }
        for &de in &c.deleted_edges {
            touched_edges.insert(de);
        }
    }

    let mut delta = IncrementalDelta::default();
    let mut sorted_n: Vec<u64> = touched_nodes.into_iter().collect();
    sorted_n.sort_unstable();
    for nid in sorted_n {
        if let Some(node) = store.node_materialized(NodeId::new(nid)) {
            delta.upserted_nodes.push(node);
        } else if existed_before_nodes.contains(&nid) {
            delta.deleted_nodes.push(nid);
        }
    }

    let mut sorted_e: Vec<u64> = touched_edges.into_iter().collect();
    sorted_e.sort_unstable();
    for eid in sorted_e {
        if let Some(edge) = store.get_edge(EdgeId::new(eid)) {
            delta.upserted_edges.push(edge);
        } else if existed_before_edges.contains(&eid) {
            delta.deleted_edges.push(eid);
        }
    }
    delta
}

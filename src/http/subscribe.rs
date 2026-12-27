//! Unified Subgraph Change-Feed & Continuous Query Subscriptions (`VIS-14` / `API-07`, #2647):
//! `GET /api/subscribe` and `POST /api/subscribe` over Server-Sent Events (`text/event-stream`)
//! and RFC 6455 WebSocket (`Upgrade: websocket`).
//!
//! ## Capabilities
//! - **Mode A (`watch_subgraph`)**: Watches an explicit `(node_ids, edge_ids)` working set,
//!   a $k$-hop seed neighborhood (`seed_nodes`, `hops`), a WGS84 bounding box
//!   (`bbox: [min_lat, min_lon, max_lat, max_lon]`, compared with numeric `lat`/`lon` or
//!   `latitude`/`longitude` properties by a scan; `point()` values and the point index are
//!   not read), or an `OEH` hierarchy subtree
//!   (`hierarchy_index`, `hierarchy_root`).
//! - **Mode B (`watch_query`)**: Watches a parameterized read-only Cypher projection
//!   (`query`, `params`), emitting an initial consistent snapshot stamped with `mvcc_seq`,
//!   followed by coalesced incremental diff frames `(nodes_added, nodes_updated,
//!   nodes_evicted, edges_added, edges_updated, edges_evicted, rows)`.
//! - **Frame Coalescing, Backpressure & Resumability (`API-07`)**:
//!   * Configurable `frame_interval_ms` (`default = 100`, `min = 16`, `max = 5000`).
//!   * Server-side watermark history, at most `RETENTION_CAPACITY` checkpoints per
//!     subscription and `HISTORY_MAX_BYTES` over all of them (oldest dropped first), so SSE
//!     `Last-Event-ID: <mvcc_seq>` (or `since_mvcc_seq`) resumes with a `delta` frame, or
//!     gets a `snapshot_reset` when the checkpoint is gone.
//!   * A stream, SSE or WebSocket, holds one of the tenant's `max_connections`, and each
//!     evaluation runs under the tenant's `max_query_time_ms`. An evaluation that fails
//!     after the stream opened ends the stream.
//! - **Multi-Tenant RBAC & PII Redaction**:
//!   * Enforces `Subject::authorize_statement(&graph, false)` and `rag_policy_of`,
//!     and applies `crate::pii::{classify, redact}` on streamed string values when
//!     `redact_pii = true`.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{Extension, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures::stream::Stream;
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as JsonValue};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::graph::{EdgeId, GraphStore, NodeId, PropertyValue};
use crate::http::server::{AllowedOrigins, AppState, HeldConnectionSlot, Subject};
use crate::query::executor::record::Value as QueryValue;

pub const DEFAULT_FRAME_INTERVAL_MS: u64 = 100;
pub const MIN_FRAME_INTERVAL_MS: u64 = 16;
pub const MAX_FRAME_INTERVAL_MS: u64 = 5_000;
/// Checkpoints kept for one subscription.
const RETENTION_CAPACITY: usize = 64;
/// Bytes kept over every subscription's checkpoints together.
const HISTORY_MAX_BYTES: usize = 64 * 1024 * 1024;
const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

fn default_graph() -> String {
    "default".to_string()
}

fn default_frame_interval() -> u64 {
    DEFAULT_FRAME_INTERVAL_MS
}

fn default_hops() -> usize {
    1
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscribeRequest {
    /// `"watch_subgraph"` (default unless `query` is provided) or `"watch_query"`.
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default = "default_graph")]
    pub graph: String,
    /// Watched explicit node IDs (`WatchSubgraph`).
    #[serde(default)]
    pub node_ids: Vec<u64>,
    /// Watched explicit edge IDs (`WatchSubgraph`).
    #[serde(default)]
    pub edge_ids: Vec<u64>,
    /// $k$-hop seed node IDs (`WatchSubgraph`).
    #[serde(default)]
    pub seed_nodes: Vec<u64>,
    #[serde(default = "default_hops")]
    pub hops: usize,
    /// WGS84 `[min_lat, min_lon, max_lat, max_lon]` (`WatchSubgraph`).
    #[serde(default)]
    pub bbox: Option<[f64; 4]>,
    /// Named `OEH` hierarchy index + subtree root node ID (`WatchSubgraph`).
    #[serde(default)]
    pub hierarchy_index: Option<String>,
    #[serde(default)]
    pub hierarchy_root: Option<u64>,
    /// Read-only parameterized Cypher query (`WatchQuery`).
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub params: HashMap<String, JsonValue>,
    /// Coalescing tick interval in ms (`16..=5000`, default `100`).
    #[serde(default = "default_frame_interval")]
    pub frame_interval_ms: u64,
    /// Resume watermark (`Last-Event-ID` header overrides when present).
    #[serde(default)]
    pub since_mvcc_seq: Option<u64>,
    /// Redact detected PII tokens via `crate::pii::{classify, redact}`.
    #[serde(default)]
    pub redact_pii: bool,
    /// Optional finite frame cap (useful for bounded snapshots, CLI probes & conformance tests).
    #[serde(default)]
    pub max_frames: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamedNode {
    pub id: u64,
    pub labels: Vec<String>,
    pub properties: BTreeMap<String, JsonValue>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamedEdge {
    pub id: u64,
    pub source: u64,
    pub target: u64,
    #[serde(rename = "type")]
    pub edge_type: String,
    pub properties: BTreeMap<String, JsonValue>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphDeltaFrame {
    /// `"snapshot"` | `"delta"` | `"snapshot_reset"`
    pub frame_type: &'static str,
    pub mvcc_seq: u64,
    pub from_mvcc_seq: Option<u64>,
    pub server_time_ms: i64,
    pub nodes_added: Vec<StreamedNode>,
    pub nodes_updated: Vec<StreamedNode>,
    pub nodes_evicted: Vec<u64>,
    pub edges_added: Vec<StreamedEdge>,
    pub edges_updated: Vec<StreamedEdge>,
    pub edges_evicted: Vec<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows: Option<Vec<Vec<JsonValue>>>,
}

impl GraphDeltaFrame {
    pub fn is_non_empty_delta(&self) -> bool {
        !self.nodes_added.is_empty()
            || !self.nodes_updated.is_empty()
            || !self.nodes_evicted.is_empty()
            || !self.edges_added.is_empty()
            || !self.edges_updated.is_empty()
            || !self.edges_evicted.is_empty()
            || self.rows.is_some()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct WorkingSetSnapshot {
    nodes: BTreeMap<u64, StreamedNode>,
    edges: BTreeMap<u64, StreamedEdge>,
    rows: Option<Vec<Vec<JsonValue>>>,
}

impl WorkingSetSnapshot {
    fn to_initial_frame(&self, frame_type: &'static str, mvcc_seq: u64) -> GraphDeltaFrame {
        GraphDeltaFrame {
            frame_type,
            mvcc_seq,
            from_mvcc_seq: None,
            server_time_ms: chrono::Utc::now().timestamp_millis(),
            nodes_added: self.nodes.values().cloned().collect(),
            nodes_updated: Vec::new(),
            nodes_evicted: Vec::new(),
            edges_added: self.edges.values().cloned().collect(),
            edges_updated: Vec::new(),
            edges_evicted: Vec::new(),
            rows: self.rows.clone(),
        }
    }

    fn diff_from(&self, prev: &Self, from_seq: u64, to_seq: u64) -> GraphDeltaFrame {
        let mut nodes_added = Vec::new();
        let mut nodes_updated = Vec::new();
        let mut nodes_evicted = Vec::new();

        for (id, cur) in &self.nodes {
            match prev.nodes.get(id) {
                None => nodes_added.push(cur.clone()),
                Some(old) if old != cur => nodes_updated.push(cur.clone()),
                Some(_) => {}
            }
        }
        for id in prev.nodes.keys() {
            if !self.nodes.contains_key(id) {
                nodes_evicted.push(*id);
            }
        }

        let mut edges_added = Vec::new();
        let mut edges_updated = Vec::new();
        let mut edges_evicted = Vec::new();

        for (id, cur) in &self.edges {
            match prev.edges.get(id) {
                None => edges_added.push(cur.clone()),
                Some(old) if old != cur => edges_updated.push(cur.clone()),
                Some(_) => {}
            }
        }
        for id in prev.edges.keys() {
            if !self.edges.contains_key(id) {
                edges_evicted.push(*id);
            }
        }

        let rows_changed = if self.rows != prev.rows {
            self.rows.clone()
        } else {
            None
        };

        GraphDeltaFrame {
            frame_type: "delta",
            mvcc_seq: to_seq,
            from_mvcc_seq: Some(from_seq),
            server_time_ms: chrono::Utc::now().timestamp_millis(),
            nodes_added,
            nodes_updated,
            nodes_evicted,
            edges_added,
            edges_updated,
            edges_evicted,
            rows: rows_changed,
        }
    }
}

impl WorkingSetSnapshot {
    /// Roughly the heap this snapshot holds. An estimate: it has to grow with
    /// the data, not to match the allocator.
    fn approx_bytes(&self) -> usize {
        fn json(v: &JsonValue) -> usize {
            std::mem::size_of::<JsonValue>()
                + match v {
                    JsonValue::String(s) => s.len(),
                    JsonValue::Array(xs) => xs.iter().map(json).sum(),
                    JsonValue::Object(m) => m.iter().map(|(k, x)| 48 + k.len() + json(x)).sum(),
                    _ => 0,
                }
        }
        let props = |p: &BTreeMap<String, JsonValue>| -> usize {
            p.iter().map(|(k, v)| 48 + k.len() + json(v)).sum()
        };
        let nodes: usize = self
            .nodes
            .values()
            .map(|n| 96 + n.labels.iter().map(|l| 24 + l.len()).sum::<usize>() + props(&n.properties))
            .sum();
        let edges: usize = self
            .edges
            .values()
            .map(|e| 112 + e.edge_type.len() + props(&e.properties))
            .sum();
        let rows: usize = self
            .rows
            .iter()
            .flatten()
            .map(|r| 24 + r.iter().map(json).sum::<usize>())
            .sum();
        std::mem::size_of::<Self>() + nodes + edges + rows
    }
}

/// One checkpoint a client may resume from.
struct Checkpoint {
    seq: u64,
    snapshot: Arc<WorkingSetSnapshot>,
    bytes: usize,
    /// When it was recorded, in recording order.
    stamp: u64,
}

/// Checkpoints by subscription signature, so a client reconnecting with
/// `Last-Event-ID: <mvcc_seq>` can resume. Bounded in total: a signature holds
/// whatever text the client sent, so a limit per signature alone would let one
/// client grow this for ever.
struct WatermarkHistory {
    by_key: HashMap<String, VecDeque<Checkpoint>>,
    /// Every checkpoint, oldest first. Stamps rise, so the oldest of a key is
    /// always the front of its ring.
    by_age: BTreeMap<u64, String>,
    bytes: usize,
    next_stamp: u64,
    max_bytes: usize,
}

impl WatermarkHistory {
    fn new(max_bytes: usize) -> Self {
        Self {
            by_key: HashMap::new(),
            by_age: BTreeMap::new(),
            bytes: 0,
            next_stamp: 0,
            max_bytes,
        }
    }

    fn record(&mut self, key: &str, seq: u64, snap: &Arc<WorkingSetSnapshot>) {
        let known = self.by_key.get(key);
        if known.and_then(VecDeque::back).is_some_and(|last| last.seq == seq) {
            return;
        }
        // The key is held twice, by signature and by age.
        let bytes = snap.approx_bytes() + 2 * key.len() + 128;
        if bytes > self.max_bytes {
            return;
        }
        if known.is_some_and(|ring| ring.len() >= RETENTION_CAPACITY) {
            self.drop_oldest_of(key);
        }
        while self.bytes + bytes > self.max_bytes {
            let Some(oldest) = self.by_age.values().next().cloned() else {
                break;
            };
            self.drop_oldest_of(&oldest);
        }
        let stamp = self.next_stamp;
        self.next_stamp += 1;
        self.bytes += bytes;
        self.by_age.insert(stamp, key.to_string());
        self.by_key.entry(key.to_string()).or_default().push_back(Checkpoint {
            seq,
            snapshot: Arc::clone(snap),
            bytes,
            stamp,
        });
    }

    fn drop_oldest_of(&mut self, key: &str) {
        let Some(ring) = self.by_key.get_mut(key) else {
            return;
        };
        if let Some(old) = ring.pop_front() {
            self.bytes -= old.bytes;
            self.by_age.remove(&old.stamp);
        }
        if ring.is_empty() {
            self.by_key.remove(key);
        }
    }

    fn lookup(&self, key: &str, seq: u64) -> Option<Arc<WorkingSetSnapshot>> {
        let ring = self.by_key.get(key)?;
        ring.iter().find(|c| c.seq == seq).map(|c| Arc::clone(&c.snapshot))
    }
}

fn watermark_history() -> &'static Mutex<WatermarkHistory> {
    static HIST: OnceLock<Mutex<WatermarkHistory>> = OnceLock::new();
    HIST.get_or_init(|| Mutex::new(WatermarkHistory::new(HISTORY_MAX_BYTES)))
}

/// The `mvcc_seq` of a store's current state.
///
/// `data_changes` starts again from zero in every process, so on its own an
/// old `Last-Event-ID` could name a different state after a restart and the
/// client would apply a delta to the wrong base. The start time in seconds goes
/// above it, 2^20 changes per second apart; the sum stays below 2^53, so
/// JavaScript clients read it exactly.
fn watermark(store: &GraphStore) -> u64 {
    static BASE: OnceLock<u64> = OnceLock::new();
    let base = BASE.get_or_init(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() << 20)
    });
    base + store.data_changes()
}

fn json_error(status: StatusCode, msg: impl Into<String>) -> Response {
    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({ "error": msg.into() })),
    )
        .into_response()
}

fn redact_json_value(v: JsonValue, redact_pii: bool) -> JsonValue {
    if !redact_pii {
        return v;
    }
    match v {
        JsonValue::String(s) => {
            if crate::pii::classify(&s).is_some() {
                JsonValue::String(crate::pii::redact(&s))
            } else {
                JsonValue::String(s)
            }
        }
        JsonValue::Array(items) => JsonValue::Array(
            items
                .into_iter()
                .map(|x| redact_json_value(x, true))
                .collect(),
        ),
        JsonValue::Object(map) => JsonValue::Object(
            map.into_iter()
                .map(|(k, x)| (k, redact_json_value(x, true)))
                .collect(),
        ),
        other => other,
    }
}

fn serialize_node(store: &GraphStore, nid: NodeId, redact_pii: bool) -> Option<StreamedNode> {
    let node = store.get_node(nid)?;
    let mut labels: Vec<String> = node.labels.iter().map(|l| l.as_str().to_string()).collect();
    labels.sort();
    let raw_props = store.node_properties_full(nid);
    let mut properties = BTreeMap::new();
    for (k, pv) in raw_props {
        properties.insert(k, redact_json_value(pv.to_json(), redact_pii));
    }
    Some(StreamedNode {
        id: nid.as_u64(),
        labels,
        properties,
    })
}

fn serialize_edge(store: &GraphStore, eid: EdgeId, redact_pii: bool) -> Option<StreamedEdge> {
    let edge = store.get_edge(eid)?;
    let mut properties = BTreeMap::new();
    for (k, pv) in edge.properties {
        properties.insert(k, redact_json_value(pv.to_json(), redact_pii));
    }
    Some(StreamedEdge {
        id: eid.as_u64(),
        source: edge.source.as_u64(),
        target: edge.target.as_u64(),
        edge_type: edge.edge_type.as_str().to_string(),
        properties,
    })
}

fn node_num(store: &GraphStore, nid: NodeId, key: &str) -> Option<f64> {
    match store.node_property(nid, key)? {
        PropertyValue::Float(f) if f.is_finite() => Some(f),
        PropertyValue::Integer(i) => Some(i as f64),
        _ => None,
    }
}

#[derive(Debug, Clone)]
enum ValidatedMode {
    Subgraph {
        node_ids: Vec<u64>,
        edge_ids: Vec<u64>,
        seed_nodes: Vec<u64>,
        hops: usize,
        bbox: Option<[f64; 4]>,
        hierarchy: Option<(String, u64)>,
    },
    Query {
        cypher: String,
        bound_params: HashMap<String, PropertyValue>,
    },
}

impl ValidatedMode {
    fn signature_key(&self, graph: &str, redact_pii: bool) -> String {
        match self {
            Self::Subgraph {
                node_ids,
                edge_ids,
                seed_nodes,
                hops,
                bbox,
                hierarchy,
            } => format!(
                "sub:{graph}:{redact_pii}:{node_ids:?}:{edge_ids:?}:{seed_nodes:?}:{hops}:{bbox:?}:{hierarchy:?}"
            ),
            Self::Query {
                cypher,
                bound_params,
            } => {
                let mut pkeys: Vec<(&String, String)> = bound_params
                    .iter()
                    .map(|(k, v)| (k, format!("{v:?}")))
                    .collect();
                pkeys.sort_by_key(|(k, _)| *k);
                format!("qry:{graph}:{redact_pii}:{cypher}:{pkeys:?}")
            }
        }
    }
}

fn query_value_to_json(
    store: &GraphStore,
    v: &QueryValue,
    redact_pii: bool,
    nodes_out: &mut BTreeMap<u64, StreamedNode>,
    edges_out: &mut BTreeMap<u64, StreamedEdge>,
) -> JsonValue {
    match v {
        QueryValue::Null => JsonValue::Null,
        QueryValue::Property(pv) => redact_json_value(pv.to_json(), redact_pii),
        QueryValue::Node(nid, _) | QueryValue::NodeRef(nid) => {
            if let Some(sn) = serialize_node(store, *nid, redact_pii) {
                let j = serde_json::to_value(&sn).unwrap_or(JsonValue::Null);
                nodes_out.insert(nid.as_u64(), sn);
                j
            } else {
                JsonValue::Null
            }
        }
        QueryValue::Edge(eid, _) | QueryValue::EdgeRef(eid, _, _, _) => {
            if let Some(se) = serialize_edge(store, *eid, redact_pii) {
                if let Some(sn) = serialize_node(store, NodeId::new(se.source), redact_pii) {
                    nodes_out.insert(se.source, sn);
                }
                if let Some(tn) = serialize_node(store, NodeId::new(se.target), redact_pii) {
                    nodes_out.insert(se.target, tn);
                }
                let j = serde_json::to_value(&se).unwrap_or(JsonValue::Null);
                edges_out.insert(eid.as_u64(), se);
                j
            } else {
                JsonValue::Null
            }
        }
        QueryValue::Path { nodes, edges } => {
            for &nid in nodes {
                if let Some(sn) = serialize_node(store, nid, redact_pii) {
                    nodes_out.insert(nid.as_u64(), sn);
                }
            }
            for &eid in edges {
                if let Some(se) = serialize_edge(store, eid, redact_pii) {
                    edges_out.insert(eid.as_u64(), se);
                }
            }
            json!({
                "nodes": nodes.iter().map(|n| n.as_u64()).collect::<Vec<_>>(),
                "edges": edges.iter().map(|e| e.as_u64()).collect::<Vec<_>>(),
            })
        }
        QueryValue::List(items) => JsonValue::Array(
            items
                .iter()
                .map(|it| query_value_to_json(store, it, redact_pii, nodes_out, edges_out))
                .collect(),
        ),
        QueryValue::Map(map) => {
            let mut obj = serde_json::Map::with_capacity(map.len());
            for (k, val) in map {
                obj.insert(
                    k.clone(),
                    query_value_to_json(store, val, redact_pii, nodes_out, edges_out),
                );
            }
            JsonValue::Object(obj)
        }
    }
}

fn evaluate_working_set(
    state: &AppState,
    store: &GraphStore,
    mode: &ValidatedMode,
    rag_policy: Arc<crate::query::executor::rag_policy::RagPolicy>,
    redact_pii: bool,
    time_limit: Option<Duration>,
) -> Result<WorkingSetSnapshot, String> {
    let stop_at = time_limit.map(|l| std::time::Instant::now() + l);
    let in_time = || match stop_at {
        Some(t) if std::time::Instant::now() >= t => {
            Err("the subscription's working set took longer than the tenant's query time limit")
        }
        _ => Ok(()),
    };
    match mode {
        ValidatedMode::Subgraph {
            node_ids,
            edge_ids,
            seed_nodes,
            hops,
            bbox,
            hierarchy,
        } => {
            let mut watched_nids: BTreeSet<NodeId> =
                node_ids.iter().map(|&id| NodeId::new(id)).collect();
            let mut watched_eids: BTreeSet<EdgeId> =
                edge_ids.iter().map(|&id| EdgeId::new(id)).collect();

            // 1. Expand k-hop seed neighborhood (capped at 4 hops)
            if !seed_nodes.is_empty() {
                let max_h = (*hops).min(4);
                let mut frontier: Vec<NodeId> = seed_nodes
                    .iter()
                    .map(|&id| NodeId::new(id))
                    .filter(|&nid| store.has_node(nid))
                    .collect();
                for &nid in &frontier {
                    watched_nids.insert(nid);
                }
                for _ in 0..max_h {
                    let mut next = Vec::new();
                    for uid in frontier {
                        in_time()?;
                        for e in store.get_outgoing_edges(uid) {
                            watched_eids.insert(e.id);
                            if watched_nids.insert(e.target) {
                                next.push(e.target);
                            }
                        }
                        for e in store.get_incoming_edges(uid) {
                            watched_eids.insert(e.id);
                            if watched_nids.insert(e.source) {
                                next.push(e.source);
                            }
                        }
                    }
                    frontier = next;
                    if frontier.is_empty() {
                        break;
                    }
                }
            }

            // 2. NDS-04 WGS84 bounding box `[min_lat, min_lon, max_lat, max_lon]`
            if let Some([min_lat, min_lon, max_lat, max_lon]) = *bbox {
                for node in store.all_nodes() {
                    in_time()?;
                    let nid = node.id;
                    if let (Some(lat), Some(lon)) = (
                        node_num(store, nid, "lat").or_else(|| node_num(store, nid, "latitude")),
                        node_num(store, nid, "lon").or_else(|| node_num(store, nid, "longitude")),
                    ) {
                        if lat >= min_lat && lat <= max_lat && lon >= min_lon && lon <= max_lon {
                            watched_nids.insert(nid);
                        }
                    }
                }
            }

            // 3. OEH hierarchy subtree
            if let Some((ref idx_name, root_raw)) = hierarchy {
                if let Some(entry_arc) = store.hierarchy_index.usable_named(idx_name) {
                    if let Ok(guard) = entry_arc.read() {
                        if let Some(ref oeh) = guard.index {
                            let root_nid = NodeId::new(*root_raw);
                            if let Some(root_pos) = oeh.poset().idx(root_nid) {
                                watched_nids.insert(root_nid);
                                for desc_pos in oeh.descendants(root_pos) {
                                    watched_nids.insert(oeh.poset().node_at(desc_pos));
                                }
                            }
                        }
                    }
                }
            }

            // Include internal edges connecting watched nodes
            for &uid in &watched_nids {
                in_time()?;
                if store.has_node(uid) {
                    for e in store.get_outgoing_edges(uid) {
                        if watched_nids.contains(&e.target) {
                            watched_eids.insert(e.id);
                        }
                    }
                }
            }

            let mut nodes = BTreeMap::new();
            for nid in watched_nids {
                in_time()?;
                if let Some(sn) = serialize_node(store, nid, redact_pii) {
                    nodes.insert(nid.as_u64(), sn);
                }
            }
            let mut edges = BTreeMap::new();
            for eid in watched_eids {
                in_time()?;
                if let Some(se) = serialize_edge(store, eid, redact_pii) {
                    edges.insert(eid.as_u64(), se);
                }
            }

            Ok(WorkingSetSnapshot {
                nodes,
                edges,
                rows: None,
            })
        }
        ValidatedMode::Query {
            cypher,
            bound_params,
        } => {
            let engine = &state.engine;
            let batch_res = crate::query::executor::rag_policy::with(rag_policy, || {
                engine.execute_with_params_within(cypher, store, bound_params, time_limit)
            });
            let batch = batch_res.map_err(|e| e.to_string())?;
            let mut nodes = BTreeMap::new();
            let mut edges = BTreeMap::new();
            let mut rows = Vec::with_capacity(batch.records.len());

            for rec in &batch.records {
                let mut row = Vec::with_capacity(batch.columns.len());
                if batch.columns.is_empty() {
                    for (_, val) in rec.bindings() {
                        row.push(query_value_to_json(
                            store, val, redact_pii, &mut nodes, &mut edges,
                        ));
                    }
                } else {
                    for col in &batch.columns {
                        let j = match rec.get(col) {
                            Some(val) => {
                                query_value_to_json(store, val, redact_pii, &mut nodes, &mut edges)
                            }
                            None => JsonValue::Null,
                        };
                        row.push(j);
                    }
                }
                rows.push(row);
            }

            Ok(WorkingSetSnapshot {
                nodes,
                edges,
                rows: Some(rows),
            })
        }
    }
}

fn parse_csv_u64(raw: &str, name: &str) -> Result<Vec<u64>, Response> {
    if raw.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for part in raw.split(',') {
        let v = part.trim().parse::<u64>().map_err(|_| {
            json_error(
                StatusCode::BAD_REQUEST,
                format!("`{name}` must be comma-separated non-negative integers, got {raw:?}"),
            )
        })?;
        out.push(v);
    }
    Ok(out)
}

fn parse_get_request(params: &HashMap<String, String>) -> Result<SubscribeRequest, Response> {
    let parse_u64 = |key: &str| -> Result<Option<u64>, Response> {
        match params.get(key) {
            None => Ok(None),
            Some(v) => v.parse::<u64>().map(Some).map_err(|_| {
                json_error(
                    StatusCode::BAD_REQUEST,
                    format!("`{key}` must be a non-negative integer, got {v:?}"),
                )
            }),
        }
    };

    let bbox = match params.get("bbox") {
        None => None,
        Some(raw) => {
            let parts: Vec<&str> = raw.split(',').collect();
            if parts.len() != 4 {
                return Err(json_error(
                    StatusCode::BAD_REQUEST,
                    "`bbox` must have 4 comma-separated numbers `min_lat,min_lon,max_lat,max_lon`",
                ));
            }
            let mut arr = [0.0_f64; 4];
            for (i, p) in parts.iter().enumerate() {
                let val = p.trim().parse::<f64>().map_err(|_| {
                    json_error(
                        StatusCode::BAD_REQUEST,
                        format!("`bbox` coordinate #{i} is not a valid number: {p:?}"),
                    )
                })?;
                if !val.is_finite() {
                    return Err(json_error(
                        StatusCode::BAD_REQUEST,
                        "`bbox` coordinates must be finite",
                    ));
                }
                arr[i] = val;
            }
            Some(arr)
        }
    };

    let parsed_params = match params.get("params") {
        None => HashMap::new(),
        Some(raw) => serde_json::from_str::<HashMap<String, JsonValue>>(raw).map_err(|e| {
            json_error(
                StatusCode::BAD_REQUEST,
                format!("`params` query argument must be a JSON object: {e}"),
            )
        })?,
    };

    let redact_pii = matches!(
        params.get("redact_pii").map(|s| s.to_ascii_lowercase()).as_deref(),
        Some("1" | "true" | "yes")
    );

    Ok(SubscribeRequest {
        mode: params.get("mode").cloned(),
        graph: params
            .get("graph")
            .cloned()
            .unwrap_or_else(default_graph),
        node_ids: match params.get("node_ids") {
            Some(s) => parse_csv_u64(s, "node_ids")?,
            None => Vec::new(),
        },
        edge_ids: match params.get("edge_ids") {
            Some(s) => parse_csv_u64(s, "edge_ids")?,
            None => Vec::new(),
        },
        seed_nodes: match params.get("seed_nodes") {
            Some(s) => parse_csv_u64(s, "seed_nodes")?,
            None => Vec::new(),
        },
        hops: parse_u64("hops")?.unwrap_or(1) as usize,
        bbox,
        hierarchy_index: params.get("hierarchy_index").cloned(),
        hierarchy_root: parse_u64("hierarchy_root")?,
        query: params.get("query").cloned(),
        params: parsed_params,
        frame_interval_ms: parse_u64("frame_interval_ms")?.unwrap_or(DEFAULT_FRAME_INTERVAL_MS),
        since_mvcc_seq: parse_u64("since_mvcc_seq")?,
        redact_pii,
        max_frames: match parse_u64("max_frames")? {
            Some(0) => {
                return Err(json_error(
                    StatusCode::BAD_REQUEST,
                    "`max_frames` must be at least 1",
                ))
            }
            Some(n) => Some(n as usize),
            None => None,
        },
    })
}

// ============================================================================
// Minimal Zero-Dependency RFC 6455 WebSocket Upgrade & Framing
// ============================================================================

const B64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64_ALPHABET[((triple >> 18) & 0x3F) as usize] as char);
        out.push(B64_ALPHABET[((triple >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(B64_ALPHABET[((triple >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(B64_ALPHABET[(triple & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn ws_accept_key(sec_ws_key: &str) -> String {
    let mut combined = String::with_capacity(sec_ws_key.trim().len() + WS_GUID.len());
    combined.push_str(sec_ws_key.trim());
    combined.push_str(WS_GUID);
    let digest = ring::digest::digest(
        &ring::digest::SHA1_FOR_LEGACY_USE_ONLY,
        combined.as_bytes(),
    );
    base64_encode(digest.as_ref())
}

fn encode_ws_frame(opcode: u8, payload: &[u8]) -> Vec<u8> {
    let len = payload.len();
    let mut out = Vec::with_capacity(10 + len);
    out.push(0x80 | (opcode & 0x0F));
    if len <= 125 {
        out.push(len as u8);
    } else if len <= 65_535 {
        out.push(126);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(127);
        out.extend_from_slice(&(len as u64).to_be_bytes());
    }
    out.extend_from_slice(payload);
    out
}

fn is_websocket_upgrade(headers: &HeaderMap) -> Option<String> {
    let is_ws = headers
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| s.eq_ignore_ascii_case("websocket"));
    if !is_ws {
        return None;
    }
    headers
        .get("sec-websocket-key")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

// ============================================================================
// Unified Subscription Validation & Coalesced Producer Loop
// ============================================================================

struct PreparedSubscription {
    state: AppState,
    mode: ValidatedMode,
    sig_key: String,
    rag_policy: Arc<crate::query::executor::rag_policy::RagPolicy>,
    redact_pii: bool,
    frame_interval: Duration,
    max_frames: Option<usize>,
    initial_frame: GraphDeltaFrame,
    initial_seq: u64,
    initial_snapshot: Arc<WorkingSetSnapshot>,
    time_limit: Option<Duration>,
}

async fn prepare_subscription(
    state: AppState,
    subject: Option<Extension<Subject>>,
    headers: &HeaderMap,
    mut req: SubscribeRequest,
) -> Result<PreparedSubscription, Response> {
    if !(MIN_FRAME_INTERVAL_MS..=MAX_FRAME_INTERVAL_MS).contains(&req.frame_interval_ms) {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            format!(
                "`frame_interval_ms` must be between {MIN_FRAME_INTERVAL_MS} and {MAX_FRAME_INTERVAL_MS} ms, got {}",
                req.frame_interval_ms
            ),
        ));
    }
    if req.max_frames == Some(0) {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            "`max_frames` must be at least 1",
        ));
    }

    // Header `Last-Event-ID` takes precedence when reconnecting over SSE (`API-07`)
    if let Some(raw_hdr) = headers.get("last-event-id") {
        let txt = raw_hdr.to_str().map_err(|_| {
            json_error(
                StatusCode::BAD_REQUEST,
                "`Last-Event-ID` header must be UTF-8 integer watermark",
            )
        })?;
        let seq = txt.trim().parse::<u64>().map_err(|_| {
            json_error(
                StatusCode::BAD_REQUEST,
                format!("`Last-Event-ID` must be a non-negative integer mvcc_seq, got {txt:?}"),
            )
        })?;
        req.since_mvcc_seq = Some(seq);
    }

    // Enforce RBAC (`Subject::authorize_statement`) & tenant graph check
    if let Some(Extension(Subject(ref user))) = subject {
        if let Err(e) = user.authorize_statement::<()>(&req.graph, Ok(false)) {
            return Err(json_error(StatusCode::FORBIDDEN, e));
        }
    }
    if req.graph != "default" {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            format!(
                "This build serves a single graph ('default'); requested graph {:?} does not exist.",
                req.graph
            ),
        ));
    }

    let rag_policy = crate::auth::rag_policy_of(subject.as_ref().map(|Extension(Subject(u))| u));

    let mode_str = req
        .mode
        .as_deref()
        .unwrap_or(if req.query.is_some() {
            "watch_query"
        } else {
            "watch_subgraph"
        })
        .to_ascii_lowercase();

    let validated_mode = match mode_str.as_str() {
        "watch_query" | "query" => {
            let cypher = req.query.clone().unwrap_or_default();
            if cypher.trim().is_empty() {
                return Err(json_error(
                    StatusCode::BAD_REQUEST,
                    "`watch_query` mode requires a non-empty `query` string",
                ));
            }
            if state.engine.statement_is_write(&cypher).unwrap_or(false) {
                return Err(json_error(
                    StatusCode::FORBIDDEN,
                    "`/api/subscribe` only accepts read-only Cypher projections; write statements are refused",
                ));
            }
            let bound_params =
                crate::query::bind::properties_from_json(&req.params).map_err(|e| {
                    json_error(StatusCode::BAD_REQUEST, e)
                })?;
            ValidatedMode::Query {
                cypher,
                bound_params,
            }
        }
        "watch_subgraph" | "subgraph" => {
            let hierarchy = match (&req.hierarchy_index, req.hierarchy_root) {
                (Some(idx), Some(root)) => Some((idx.clone(), root)),
                (Some(_), None) | (None, Some(_)) => {
                    return Err(json_error(
                        StatusCode::BAD_REQUEST,
                        "OEH subtree subscription requires both `hierarchy_index` and `hierarchy_root`",
                    ))
                }
                (None, None) => None,
            };
            if req.node_ids.is_empty()
                && req.edge_ids.is_empty()
                && req.seed_nodes.is_empty()
                && req.bbox.is_none()
                && hierarchy.is_none()
            {
                return Err(json_error(
                    StatusCode::BAD_REQUEST,
                    "`watch_subgraph` requires at least one of `node_ids`, `edge_ids`, `seed_nodes`, `bbox`, or (`hierarchy_index`, `hierarchy_root`)",
                ));
            }
            ValidatedMode::Subgraph {
                node_ids: req.node_ids,
                edge_ids: req.edge_ids,
                seed_nodes: req.seed_nodes,
                hops: req.hops,
                bbox: req.bbox,
                hierarchy,
            }
        }
        other => {
            return Err(json_error(
                StatusCode::BAD_REQUEST,
                format!("unknown subscription `mode` {other:?}; expected 'watch_subgraph' or 'watch_query'"),
            ))
        }
    };

    // One process can serve several stores (tests do); a checkpoint belongs to one.
    let sig_key = format!(
        "{:p}:{}",
        Arc::as_ptr(&state.store),
        validated_mode.signature_key(&req.graph, req.redact_pii)
    );
    let time_limit = state.query_time_limit(&req.graph);

    // Evaluate initial snapshot synchronously before opening stream so any Cypher syntax/type
    // error is reported immediately as a clean JSON 400 (`API-01`)!
    let (initial_seq, initial_snapshot) = {
        let store = crate::store_lock::read(&state.store).await;
        let seq = watermark(&store);
        let snap = evaluate_working_set(
            &state,
            &store,
            &validated_mode,
            rag_policy.clone(),
            req.redact_pii,
            time_limit,
        )
        .map_err(|e| json_error(StatusCode::BAD_REQUEST, e))?;
        (seq, Arc::new(snap))
    };

    let initial_frame = match req.since_mvcc_seq {
        None => initial_snapshot.to_initial_frame("snapshot", initial_seq),
        Some(since_seq) => {
            let retained = watermark_history()
                .lock()
                .ok()
                .and_then(|h| h.lookup(&sig_key, since_seq));
            match retained {
                Some(prev_snap) => initial_snapshot.diff_from(&prev_snap, since_seq, initial_seq),
                None => initial_snapshot.to_initial_frame("snapshot_reset", initial_seq),
            }
        }
    };

    if let Ok(mut hist) = watermark_history().lock() {
        hist.record(&sig_key, initial_seq, &initial_snapshot);
    }

    Ok(PreparedSubscription {
        state,
        mode: validated_mode,
        sig_key,
        rag_policy,
        redact_pii: req.redact_pii,
        frame_interval: Duration::from_millis(req.frame_interval_ms),
        max_frames: req.max_frames,
        initial_frame,
        initial_seq,
        initial_snapshot,
        time_limit,
    })
}

fn spawn_delta_channel(prep: PreparedSubscription) -> mpsc::Receiver<GraphDeltaFrame> {
    // At most 32 frames wait for a slow client; past that the evaluation loop waits.
    let (tx, rx) = mpsc::channel::<GraphDeltaFrame>(32);

    tokio::spawn(async move {
        let mut emitted = 0usize;
        if tx.send(prep.initial_frame).await.is_err() {
            return;
        }
        emitted += 1;
        if prep.max_frames.is_some_and(|cap| emitted >= cap) {
            return;
        }

        let mut last_seq = prep.initial_seq;
        let mut last_snap = prep.initial_snapshot;
        let mut ticker = tokio::time::interval(prep.frame_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Consume immediate first tick
        ticker.tick().await;

        loop {
            ticker.tick().await;
            if tx.is_closed() {
                return;
            }

            let maybe_next = {
                let store = crate::store_lock::read(&prep.state.store).await;
                let cur_seq = watermark(&store);
                if cur_seq == last_seq {
                    None
                } else {
                    match evaluate_working_set(
                        &prep.state,
                        &store,
                        &prep.mode,
                        prep.rag_policy.clone(),
                        prep.redact_pii,
                        prep.time_limit,
                    ) {
                        Ok(snap) => Some((cur_seq, Arc::new(snap))),
                        // End the stream rather than go quiet: a client that
                        // hears nothing takes its old view for the current one.
                        // Reconnecting answers 400 with this reason.
                        Err(e) => {
                            tracing::warn!("ending a subscription: {e}");
                            return;
                        }
                    }
                }
            };

            let Some((cur_seq, cur_snap)) = maybe_next else {
                continue;
            };

            if let Ok(mut hist) = watermark_history().lock() {
                hist.record(&prep.sig_key, cur_seq, &cur_snap);
            }

            let delta = cur_snap.diff_from(&last_snap, last_seq, cur_seq);
            last_seq = cur_seq;
            last_snap = cur_snap;

            if !delta.is_non_empty_delta() {
                continue;
            }
            if tx.send(delta).await.is_err() {
                return;
            }
            emitted += 1;
            if prep.max_frames.is_some_and(|cap| emitted >= cap) {
                return;
            }
        }
    });

    rx
}

type SseBoxStream = Pin<Box<dyn Stream<Item = Result<Event, Infallible>> + Send>>;

fn into_sse_response(rx: mpsc::Receiver<GraphDeltaFrame>) -> Response {
    use tokio_stream::StreamExt;
    let stream = ReceiverStream::new(rx).map(|frame| {
        let id_str = frame.mvcc_seq.to_string();
        let payload = serde_json::to_string(&frame).unwrap_or_else(|_| "{}".to_string());
        Ok(Event::default()
            .event(frame.frame_type)
            .id(id_str)
            .data(payload))
    });
    let mut resp = Sse::new(Box::pin(stream) as SseBoxStream)
        .keep_alive(KeepAlive::default())
        .into_response();
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    resp
}

/// Whether a page at `Origin` may open a WebSocket here.
///
/// The browser does not apply CORS to WebSocket, so this is the server's own
/// check: the page is served by this host, or its origin is one the operator
/// listed. A client that is not a browser sends no `Origin`.
fn websocket_origin_allowed(headers: &HeaderMap, allowed: &[String]) -> bool {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    let Ok(origin) = origin.to_str() else {
        return false;
    };
    if allowed.iter().any(|a| a == origin) {
        return true;
    }
    let host = headers.get(header::HOST).and_then(|h| h.to_str().ok());
    let from = origin.strip_prefix("http://").or_else(|| origin.strip_prefix("https://"));
    matches!((from, host), (Some(o), Some(h)) if o.eq_ignore_ascii_case(h))
}

/// A control frame from the client.
#[derive(Debug, PartialEq, Eq)]
enum ClientControl {
    Ping(Vec<u8>),
    Close,
}

/// Client frames, reassembled from however the bytes arrive. Data frames carry
/// nothing this protocol reads, so their payload is skipped, not stored.
#[derive(Default)]
struct ClientFrames {
    pending: Vec<u8>,
    skip: u64,
}

impl ClientFrames {
    /// `Err` when the client breaks the protocol and the connection must close.
    fn push(&mut self, mut bytes: &[u8]) -> Result<Vec<ClientControl>, ()> {
        let mut out = Vec::new();
        loop {
            let skipped = self.skip.min(bytes.len() as u64);
            self.skip -= skipped;
            bytes = &bytes[skipped as usize..];
            if self.skip > 0 {
                return Ok(out);
            }
            self.pending.extend_from_slice(bytes);
            bytes = &[];
            let Some((opcode, len, body)) = Self::header(&self.pending)? else {
                return Ok(out);
            };
            if opcode < 0x8 {
                let rest = self.pending.split_off(body);
                self.pending.clear();
                let here = len.min(rest.len() as u64);
                self.skip = len - here;
                self.pending = rest[here as usize..].to_vec();
                continue;
            }
            let end = body + len as usize;
            if self.pending.len() < end {
                return Ok(out);
            }
            let rest = self.pending.split_off(end);
            let frame = std::mem::replace(&mut self.pending, rest);
            let (key, payload) = (&frame[body - 4..body], &frame[body..]);
            match opcode {
                0x8 => out.push(ClientControl::Close),
                0x9 => out.push(ClientControl::Ping(
                    payload.iter().enumerate().map(|(i, b)| b ^ key[i % 4]).collect(),
                )),
                _ => {}
            }
        }
    }

    /// `(opcode, payload length, where the payload starts)`, or `None` until
    /// the whole header is here.
    fn header(buf: &[u8]) -> Result<Option<(u8, u64, usize)>, ()> {
        let (Some(&b0), Some(&b1)) = (buf.first(), buf.get(1)) else {
            return Ok(None);
        };
        let opcode = b0 & 0x0F;
        // A client masks every frame, and a control frame is short (RFC 6455
        // 5.1 and 5.5).
        if b1 & 0x80 == 0 || (opcode >= 0x8 && b1 & 0x7F > 125) {
            return Err(());
        }
        let ext = match b1 & 0x7F {
            126 => 2,
            127 => 8,
            _ => 0,
        };
        if buf.len() < 2 + ext + 4 {
            return Ok(None);
        }
        let len = if ext == 0 {
            u64::from(b1 & 0x7F)
        } else {
            buf[2..2 + ext].iter().fold(0u64, |n, b| (n << 8) | u64::from(*b))
        };
        Ok(Some((opcode, len, 2 + ext + 4)))
    }
}

fn into_websocket_response(
    sec_ws_key: &str,
    on_upgrade: Option<OnUpgrade>,
    mut rx: mpsc::Receiver<GraphDeltaFrame>,
    slot: Option<HeldConnectionSlot>,
) -> Response {
    let Some(upgrade) = on_upgrade else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "WebSocket upgrade requested without an upgradable HTTP/1.1 connection",
        );
    };
    let accept_val = ws_accept_key(sec_ws_key);

    tokio::spawn(async move {
        // The 101 answer ends the request, not the connection it stands for.
        let _slot = slot;
        let Ok(upgraded) = upgrade.await else {
            return;
        };
        let mut io = TokioIo::new(upgraded);
        let mut read_buf = [0u8; 512];
        let mut inbound = ClientFrames::default();

        loop {
            tokio::select! {
                maybe_frame = rx.recv() => {
                    match maybe_frame {
                        Some(frame) => {
                            let Ok(json_txt) = serde_json::to_string(&frame) else {
                                continue;
                            };
                            let wire = encode_ws_frame(0x1, json_txt.as_bytes());
                            if io.write_all(&wire).await.is_err() || io.flush().await.is_err() {
                                return;
                            }
                        }
                        None => break,
                    }
                }
                read_res = io.read(&mut read_buf) => {
                    let Ok(n @ 1..) = read_res else {
                        return;
                    };
                    let Ok(controls) = inbound.push(&read_buf[..n]) else {
                        break;
                    };
                    let mut closing = false;
                    for control in controls {
                        match control {
                            ClientControl::Close => {
                                closing = true;
                                break;
                            }
                            ClientControl::Ping(payload) => {
                                let pong = encode_ws_frame(0xA, &payload);
                                if io.write_all(&pong).await.is_err() || io.flush().await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                    if closing {
                        break;
                    }
                }
            }
        }
        let _ = io.write_all(&encode_ws_frame(0x8, &[])).await;
        let _ = io.flush().await;
    });

    let mut resp = Response::new(axum::body::Body::empty());
    *resp.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    let h = resp.headers_mut();
    h.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    h.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
    if let Ok(hv) = HeaderValue::from_str(&accept_val) {
        h.insert("sec-websocket-accept", hv);
    }
    resp
}

/// `GET /api/subscribe` — supports both SSE (`Accept: text/event-stream` or default)
/// and RFC 6455 WebSocket (`Upgrade: websocket`).
pub async fn subscribe_get_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Query(params): Query<HashMap<String, String>>,
    mut req: axum::extract::Request,
) -> Response {
    let parsed = match parse_get_request(&params) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let ws_key = is_websocket_upgrade(req.headers());
    if ws_key.is_some() {
        let allowed = req.extensions().get::<AllowedOrigins>();
        if !websocket_origin_allowed(req.headers(), allowed.map_or(&[], |a| a.0.as_slice())) {
            return json_error(
                StatusCode::FORBIDDEN,
                "a WebSocket from this Origin is not allowed; start the server with --cors-origin <origin> to allow it",
            );
        }
    }
    let slot = req.extensions_mut().remove::<HeldConnectionSlot>();
    let on_upgrade = if ws_key.is_some() {
        req.extensions_mut().remove::<OnUpgrade>()
    } else {
        None
    };

    let prep = match prepare_subscription(state, subject, req.headers(), parsed).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let rx = spawn_delta_channel(prep);

    if let Some(key) = ws_key {
        into_websocket_response(&key, on_upgrade, rx, slot)
    } else {
        into_sse_response(rx)
    }
}

/// `POST /api/subscribe` — JSON subscription body streaming SSE `GraphDeltaFrame` events.
pub async fn subscribe_post_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let ct_ok = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| {
            ct.split(';')
                .next()
                .is_some_and(|m| m.trim().eq_ignore_ascii_case("application/json"))
        });
    if !ct_ok {
        return json_error(
            StatusCode::BAD_REQUEST,
            "POST /api/subscribe requires Content-Type: application/json",
        );
    }

    let parsed: SubscribeRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            return json_error(
                StatusCode::BAD_REQUEST,
                format!("invalid /api/subscribe JSON body: {e}"),
            )
        }
    };

    let prep = match prepare_subscription(state, subject, &headers, parsed).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let rx = spawn_delta_channel(prep);
    into_sse_response(rx)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(text: &str) -> Arc<WorkingSetSnapshot> {
        Arc::new(WorkingSetSnapshot {
            rows: Some(vec![vec![JsonValue::String(text.to_string())]]),
            ..WorkingSetSnapshot::default()
        })
    }

    #[test]
    fn history_is_bounded_over_all_subscriptions() {
        let max = 256 * 1024;
        let mut h = WatermarkHistory::new(max);
        // Every query text is a new key, which is what a client controls.
        for i in 0..5_000u64 {
            h.record(&format!("RETURN {i}"), i, &snapshot(&"x".repeat(1_000)));
            assert!(h.bytes <= max, "{} bytes after {i}", h.bytes);
        }
        let held: usize = h.by_key.values().flatten().map(|c| c.bytes).sum();
        assert_eq!(held, h.bytes);
        assert_eq!(h.by_age.len(), h.by_key.values().map(VecDeque::len).sum::<usize>());
        assert!(h.by_key.len() < 300, "{} keys kept", h.by_key.len());
        assert!(h.lookup("RETURN 0", 0).is_none(), "the oldest should have gone");
        assert!(h.lookup("RETURN 4999", 4_999).is_some(), "the newest should be here");

        // One that cannot fit is not kept, and does not empty the rest.
        let before = h.by_key.len();
        h.record("big", 1, &snapshot(&"x".repeat(max)));
        assert!(h.lookup("big", 1).is_none());
        assert_eq!(h.by_key.len(), before);
    }

    #[test]
    fn one_subscription_keeps_its_newest_checkpoints() {
        let mut h = WatermarkHistory::new(HISTORY_MAX_BYTES);
        for seq in 0..200 {
            h.record("k", seq, &snapshot("x"));
        }
        assert_eq!(h.by_key["k"].len(), RETENTION_CAPACITY);
        assert!(h.lookup("k", 199).is_some() && h.lookup("k", 100).is_none());
    }

    #[test]
    fn client_frames_do_not_depend_on_read_boundaries() {
        let key = [1u8, 2, 3, 4];
        let mut wire = vec![0x82, 0x80 | 126];
        wire.extend_from_slice(&300u16.to_be_bytes());
        wire.extend_from_slice(&key);
        // 0x88 is a Close opcode if a payload is mistaken for a header.
        wire.extend(std::iter::repeat_n(0x88, 300));
        wire.extend_from_slice(&[0x89, 0x82, 1, 2, 3, 4, b'h' ^ 1, b'i' ^ 2]);
        wire.extend_from_slice(&[0x88, 0x80, 1, 2, 3, 4]);
        let want = vec![ClientControl::Ping(b"hi".to_vec()), ClientControl::Close];
        for chunk in [1, 2, 7, 301, wire.len()] {
            let mut frames = ClientFrames::default();
            let mut got = Vec::new();
            for part in wire.chunks(chunk) {
                got.extend(frames.push(part).expect("valid frames"));
            }
            assert_eq!(got, want, "in chunks of {chunk}");
        }
        assert!(ClientFrames::default().push(&[0x89, 0x00]).is_err(), "unmasked");
    }
}

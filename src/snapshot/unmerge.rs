//! What a dedup merge did, kept on the node it merged into, and the way back
//! (KG-10, #1796).
//!
//! `import_tenant_with_dedup` folds an incoming node into an existing one when
//! they share a dedup key. Before this module the result was one flat node:
//! both sides' properties in a single map, with nothing saying which came from
//! where, which snapshot node was absorbed, or that a merge had happened at
//! all. So a wrong merge (two different drugs that share a name) could not be
//! taken back.
//!
//! Now every merge appends one [`MergeRecord`] to the surviving node's
//! [`MERGE_PROVENANCE_KEY`] property. It is a list of JSON strings, oldest
//! first, because a property holds scalars or lists of scalars and a list of
//! maps is refused (`property_is_storable`). Being an ordinary property, it is
//! persisted, exported and readable from Cypher like any other:
//!
//! ```cypher
//! MATCH (n) WHERE n._merged_from IS NOT NULL RETURN n.name, size(n._merged_from)
//! ```
//!
//! [`unmerge`] reads the last record and reverses it: the absorbed node comes
//! back as a node of its own, with its labels, its properties (including any
//! the survivor's values had overruled), and the edges the import attached
//! through it. The survivor loses exactly what the merge added.
//!
//! Merges come off in reverse order, newest first. A later merge can depend on
//! an earlier one: a property the first merge added is "already there" to the
//! second, which therefore records it as shared rather than added. Undoing the
//! first while the second stays would take that property from under it.

use serde::{Deserialize, Serialize};

use crate::graph::property::{PropertyMap, PropertyValue};
use crate::graph::store::GraphStore;
use crate::graph::types::{EdgeId, NodeId};
use crate::graph::Label;

use super::codec::json_to_property;

/// The node property that holds a node's merge records.
pub const MERGE_PROVENANCE_KEY: &str = "_merged_from";

/// One incoming node folded into an existing one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MergeRecord {
    /// The tenant the snapshot was exported from: its header's `tenant`.
    pub source: String,
    /// When that snapshot was written (its header's `created_at`).
    pub snapshot_created_at: String,
    /// When the import that merged it ran.
    pub imported_at: String,
    /// The absorbed node's id inside the snapshot.
    pub absorbed_id: u64,
    /// The dedup key that matched.
    pub key: String,
    /// Every label the absorbed node carried.
    pub labels: Vec<String>,
    /// The labels the survivor gained from it.
    pub labels_added: Vec<String>,
    /// Properties the survivor did not have and took from it.
    pub properties_added: Vec<String>,
    /// Properties both held with exactly the same value.
    pub properties_shared: Vec<String>,
    /// Properties both held where the survivor's value was kept: the absorbed
    /// node's value, as the snapshot encoded it.
    pub properties_discarded: serde_json::Map<String, serde_json::Value>,
    /// Edges the import created through the absorbed node: `(edge id, end,
    /// type)`, where `end` is `"src"`, `"tgt"` or `"both"` -- which of the
    /// edge's ends was the absorbed node.
    ///
    /// Ids are this store's. A record that travelled to another store in an
    /// export still names the old ids; an edge whose type or ends no longer
    /// match is left alone and counted in `edges_missing`.
    #[serde(default)]
    pub edges: Vec<(u64, String, String)>,
    /// Edges the import did *not* create because the survivor already had a
    /// parallel one (`merge_edges`): enough to create them again.
    #[serde(default)]
    pub edges_collapsed: Vec<CollapsedEdge>,
}

/// An incoming edge a merge collapsed into an existing parallel one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CollapsedEdge {
    pub edge_type: String,
    /// The node at the other end, as a store id.
    pub other: u64,
    /// `true` when the absorbed node was the source.
    pub outgoing: bool,
    #[serde(default)]
    pub properties: serde_json::Map<String, serde_json::Value>,
}

/// Why an un-merge did not happen.
#[derive(Debug, Clone, PartialEq)]
pub enum UnmergeError {
    NodeNotFound(u64),
    /// The node has no merge record, so there is nothing to reverse.
    NotMerged(u64),
    /// A record that does not parse: written by something else, or edited.
    CorruptRecord { node: u64, detail: String },
    /// The store refused a write: a unique constraint, a quota.
    Refused(String),
}

impl std::fmt::Display for UnmergeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NodeNotFound(id) => write!(f, "node {id} does not exist"),
            Self::NotMerged(id) => write!(
                f,
                "node {id} has no merge record (`{MERGE_PROVENANCE_KEY}`), so there is no merge to undo"
            ),
            Self::CorruptRecord { node, detail } => {
                write!(f, "node {node}: its last merge record does not parse: {detail}")
            }
            Self::Refused(e) => write!(f, "the store refused the un-merge: {e}"),
        }
    }
}

impl std::error::Error for UnmergeError {}

/// What one un-merge did.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct UnmergeReport {
    /// The node the merge had folded the absorbed one into.
    pub survivor: u64,
    /// The absorbed node, back as a node of its own.
    pub restored: u64,
    /// The record that was reversed.
    pub record: MergeRecord,
    /// Labels taken off the survivor.
    pub labels_removed: Vec<String>,
    /// Properties moved from the survivor to the restored node.
    pub properties_moved: Vec<String>,
    /// Edges moved to the restored node (they get new ids).
    pub edges_moved: u64,
    /// Recorded edges that no longer exist, so there was nothing to move.
    pub edges_missing: u64,
    /// Collapsed edges created again on the restored node.
    pub edges_recreated: u64,
    /// Merge records still on the survivor.
    pub merges_remaining: u64,
}

/// The node's merge records, oldest first. Ones that do not parse are skipped.
pub fn merge_records(store: &GraphStore, node: NodeId) -> Vec<MergeRecord> {
    raw_records(store, node)
        .iter()
        .filter_map(|s| serde_json::from_str(s).ok())
        .collect()
}

fn raw_records(store: &GraphStore, node: NodeId) -> Vec<String> {
    match store.node_property(node, MERGE_PROVENANCE_KEY) {
        Some(PropertyValue::Array(items)) => items
            .into_iter()
            .filter_map(|v| match v {
                PropertyValue::String(s) => Some(s),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Every node carrying a merge record whose properties include all of
/// `selector`'s, in id order. An empty selector matches every merged node.
pub fn merged_nodes_matching(
    store: &GraphStore,
    selector: &PropertyMap,
) -> Vec<NodeId> {
    let mut out: Vec<NodeId> = store
        .all_nodes()
        .into_iter()
        .map(|n| n.id)
        .filter(|&id| store.node_property(id, MERGE_PROVENANCE_KEY).is_some())
        .filter(|&id| {
            selector
                .iter()
                .all(|(k, v)| store.node_property(id, k).as_ref() == Some(v))
        })
        .collect();
    out.sort();
    out
}

/// Reverse the most recent merge into `survivor`.
///
/// Atomic as far as the store lets it be: if a write is refused before the
/// edges move, what was done is put back and the error returned.
pub fn unmerge(store: &mut GraphStore, survivor: NodeId) -> Result<UnmergeReport, UnmergeError> {
    let sid = survivor.as_u64();
    if store.get_node(survivor).is_none() {
        return Err(UnmergeError::NodeNotFound(sid));
    }
    let mut raw = raw_records(store, survivor);
    let last = raw.pop().ok_or(UnmergeError::NotMerged(sid))?;
    let record: MergeRecord = serde_json::from_str(&last)
        .map_err(|e| UnmergeError::CorruptRecord { node: sid, detail: e.to_string() })?;

    // The absorbed node's properties: what it gave the survivor, what it
    // shared with it, and what the survivor's values overruled.
    let mut moved: Vec<(String, PropertyValue)> = Vec::new();
    for key in &record.properties_added {
        if let Some(v) = store.node_property(survivor, key) {
            moved.push((key.clone(), v));
        }
    }
    let mut props: Vec<(String, PropertyValue)> = moved.clone();
    for key in &record.properties_shared {
        if let Some(v) = store.node_property(survivor, key) {
            props.push((key.clone(), v));
        }
    }
    for (key, v) in &record.properties_discarded {
        props.push((key.clone(), json_to_property(v)));
    }

    // Off the survivor first: under a unique constraint the restored node
    // cannot take a value the survivor still holds.
    for (key, _) in &moved {
        store.remove_node_property(survivor, key);
    }
    store.admit_node().map_err(|e| {
        put_back(store, survivor, &moved);
        UnmergeError::Refused(e.to_string())
    })?;
    let restored = store.create_node_with_labels(record.labels.iter().map(|l| Label::new(l.as_str())));
    for (key, v) in props {
        if let Err(e) = store.set_node_property("default", restored, key.clone(), v) {
            let _ = store.delete_node("default", restored);
            put_back(store, survivor, &moved);
            return Err(UnmergeError::Refused(format!("property `{key}`: {e}")));
        }
    }

    let mut labels_removed = Vec::new();
    for label in &record.labels_added {
        if let Ok(true) = store.remove_label_from_node(survivor, &Label::new(label.as_str())) {
            labels_removed.push(label.clone());
        }
    }

    let mut edges_moved = 0u64;
    let mut edges_missing = 0u64;
    for (id, end, edge_type) in &record.edges {
        let eid = EdgeId::new(*id);
        let Some(edge) = store.get_edge(eid) else {
            edges_missing += 1;
            continue;
        };
        let (src_moves, tgt_moves) = match end.as_str() {
            "src" => (true, false),
            "tgt" => (false, true),
            _ => (true, true),
        };
        // Only an end that is still the survivor moves. Anything else means
        // the edge was rewired since, and is not this merge's to take.
        if edge.edge_type.as_str() != edge_type
            || (src_moves && edge.source != survivor)
            || (tgt_moves && edge.target != survivor)
        {
            edges_missing += 1;
            continue;
        }
        let props = store.edge_properties_merged(eid);
        let src = if src_moves { restored } else { edge.source };
        let tgt = if tgt_moves { restored } else { edge.target };
        store.delete_edge(eid).map_err(|e| UnmergeError::Refused(e.to_string()))?;
        create_edge(store, src, tgt, edge.edge_type.as_str(), props)?;
        edges_moved += 1;
    }

    let mut edges_recreated = 0u64;
    for c in &record.edges_collapsed {
        let other = NodeId::new(c.other);
        if store.get_node(other).is_none() {
            edges_missing += 1;
            continue;
        }
        let (src, tgt) = if c.outgoing { (restored, other) } else { (other, restored) };
        let props = c
            .properties
            .iter()
            .map(|(k, v)| (k.clone(), json_to_property(v)))
            .collect();
        create_edge(store, src, tgt, &c.edge_type, props)?;
        edges_recreated += 1;
    }

    let merges_remaining = raw.len() as u64;
    if raw.is_empty() {
        store.remove_node_property(survivor, MERGE_PROVENANCE_KEY);
    } else {
        let list = PropertyValue::Array(raw.into_iter().map(PropertyValue::String).collect());
        store
            .set_node_property("default", survivor, MERGE_PROVENANCE_KEY, list)
            .map_err(|e| UnmergeError::Refused(e.to_string()))?;
    }

    Ok(UnmergeReport {
        survivor: sid,
        restored: restored.as_u64(),
        labels_removed,
        properties_moved: moved.into_iter().map(|(k, _)| k).collect(),
        edges_moved,
        edges_missing,
        edges_recreated,
        merges_remaining,
        record,
    })
}

fn put_back(store: &mut GraphStore, survivor: NodeId, moved: &[(String, PropertyValue)]) {
    for (key, v) in moved {
        let _ = store.set_node_property("default", survivor, key.clone(), v.clone());
    }
}

fn create_edge(
    store: &mut GraphStore,
    src: NodeId,
    tgt: NodeId,
    edge_type: &str,
    props: PropertyMap,
) -> Result<(), UnmergeError> {
    store.admit_edge().map_err(|e| UnmergeError::Refused(e.to_string()))?;
    let made = if props.is_empty() {
        store.create_edge(src, tgt, edge_type)
    } else {
        store.create_edge_with_properties(src, tgt, edge_type, props)
    };
    made.map(|_| ()).map_err(|e| UnmergeError::Refused(e.to_string()))
}

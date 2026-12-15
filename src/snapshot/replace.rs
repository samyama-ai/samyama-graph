//! Replace a graph's reference data with a new snapshot of it, in place
//! (#2217, hub-and-spoke: hub -> edge).
//!
//! An edge node holds two kinds of data in its one graph: reference data the
//! hub sends down (assets, SOPs) and data written locally (incidents,
//! anomalies), often linked to it: `(:Incident)-[:ON]->(:Asset)`. A new
//! reference snapshot has to replace the first without touching the second,
//! and without cutting those links.
//!
//! So the snapshot's nodes are matched to the store's on one key property:
//!
//! - a node in both keeps its id, so local links to it survive, and takes the
//!   snapshot's labels and properties exactly;
//! - a node only in the snapshot is added;
//! - a node only in the store is removed, with its relationships;
//! - the relationships between reference nodes are replaced by the snapshot's.
//!
//! "Reference" means carrying a label the snapshot uses. A node with none of
//! them is local and is not read or written.
//!
//! The snapshot is read and checked whole before this runs (the caller imports
//! it into a scratch store), and the change runs in `GraphStore::atomically`:
//! a reader sees the old reference data or the new, never a mix.
//!
//! Afterwards the snapshot's labels are the graph's reference labels: their
//! nodes, and the relationships between them, are read-only to local writes
//! (`GraphStore::check_reference_node`) until the next replace. A label the
//! next snapshot no longer uses is local data again.

use std::collections::{HashMap, HashSet};

use crate::graph::{EdgeId, GraphStore, Label, NodeId, PropertyValue};

/// What a replace changed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ReplaceStats {
    /// Reference nodes kept (same id), with the snapshot's labels and properties.
    pub nodes_updated: u64,
    pub nodes_added: u64,
    /// Reference nodes the snapshot no longer has.
    pub nodes_removed: u64,
    /// Relationships between reference nodes removed, then re-created from the snapshot.
    pub edges_removed: u64,
    pub edges_added: u64,
    /// Local relationships cut because the reference node they pointed at was removed.
    pub local_edges_cut: u64,
}

/// A key value nodes are matched on. Strings and integers only: a float or a
/// list is not an identifier, and `1` and `"1"` are different keys.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Key {
    Str(String),
    Int(i64),
}

fn key_of(store: &GraphStore, id: NodeId, key: &str) -> Option<Key> {
    match store.node_property(id, key)? {
        PropertyValue::String(s) => Some(Key::Str(s)),
        PropertyValue::Integer(i) => Some(Key::Int(i)),
        _ => None,
    }
}

fn show(k: &Key) -> String {
    match k {
        Key::Str(s) => format!("{s:?}"),
        Key::Int(i) => i.to_string(),
    }
}

/// Every node carrying one of `labels`, by its key. Refused when one has no
/// usable key or two share one: which of them the snapshot means is then a
/// guess.
fn index_by_key(
    store: &GraphStore,
    labels: &HashSet<Label>,
    key: &str,
    side: &str,
) -> Result<HashMap<Key, NodeId>, String> {
    let mut ids: HashSet<NodeId> = HashSet::new();
    for label in labels {
        if let Some(set) = store.nodes_with_label(label) {
            ids.extend(set.iter().copied());
        }
    }
    let mut ids: Vec<NodeId> = ids.into_iter().collect();
    ids.sort_by_key(|id| id.as_u64());
    let mut out = HashMap::with_capacity(ids.len());
    for id in ids {
        let k = key_of(store, id, key).ok_or_else(|| {
            format!(
                "{side} node {} has no string or integer `{key}` to match on",
                id.as_u64()
            )
        })?;
        if let Some(other) = out.insert(k.clone(), id) {
            return Err(format!(
                "{side} nodes {} and {} share `{key}` = {}",
                other.as_u64(),
                id.as_u64(),
                show(&k)
            ));
        }
    }
    Ok(out)
}

/// Replace the reference data in `store` with `incoming`'s, matching nodes on
/// `key`. Nothing changes when this returns `Err`.
///
/// The one local writer allowed to change reference data, and the one that
/// says which labels are reference data from now on: the snapshot's.
pub fn replace_reference(
    store: &mut GraphStore,
    incoming: &GraphStore,
    key: &str,
) -> Result<ReplaceStats, String> {
    store.with_reference_unlocked(|store| replace_unlocked(store, incoming, key))
}

fn replace_unlocked(
    store: &mut GraphStore,
    incoming: &GraphStore,
    key: &str,
) -> Result<ReplaceStats, String> {
    if key.is_empty() {
        return Err("the replace key is empty".into());
    }
    let incoming_nodes = incoming.all_nodes();
    let labels: HashSet<Label> = incoming_nodes
        .iter()
        .flat_map(|n| n.labels.iter().cloned())
        .collect();
    if incoming_nodes.iter().any(|n| n.labels.is_empty()) {
        return Err(
            "the snapshot has a node with no label, which cannot be told from local data".into(),
        );
    }

    // Both sides are checked before anything is written.
    let new_by_key = index_by_key(incoming, &labels, key, "snapshot")?;
    let old_by_key = index_by_key(store, &labels, key, "stored")?;
    let old_ids: HashSet<NodeId> = old_by_key.values().copied().collect();

    store.atomically(|s| {
        let mut stats = ReplaceStats::default();

        // The relationships between reference nodes go first: the snapshot's
        // replace them, and a removed node would take them anyway.
        let mut between: Vec<EdgeId> = Vec::new();
        for &id in &old_ids {
            for e in s.get_outgoing_edges(id) {
                if old_ids.contains(&e.target) {
                    between.push(e.id);
                }
            }
        }
        between.sort_by_key(|e| e.as_u64());
        for e in between {
            s.delete_edge(e).map_err(|e| e.to_string())?;
            stats.edges_removed += 1;
        }

        let mut gone: Vec<NodeId> = old_by_key
            .iter()
            .filter(|(k, _)| !new_by_key.contains_key(*k))
            .map(|(_, &id)| id)
            .collect();
        gone.sort_by_key(|id| id.as_u64());
        for id in gone {
            stats.local_edges_cut +=
                (s.get_outgoing_edges(id).len() + s.get_incoming_edges(id).len()) as u64;
            s.delete_node("default", id).map_err(|e| e.to_string())?;
            stats.nodes_removed += 1;
        }

        // Snapshot id -> store id, for the relationships below.
        let mut remap: HashMap<NodeId, NodeId> = HashMap::with_capacity(new_by_key.len());
        let mut incoming_ids: Vec<(&Key, &NodeId)> = new_by_key.iter().collect();
        incoming_ids.sort_by_key(|(_, id)| id.as_u64());
        for (k, &src) in incoming_ids {
            let node = incoming.get_node(src).ok_or("snapshot node vanished")?;
            let props = incoming.node_properties_full(src);
            let id = match old_by_key.get(k) {
                Some(&id) => {
                    let held: Vec<Label> = s
                        .get_node(id)
                        .map(|n| n.labels.iter().cloned().collect())
                        .unwrap_or_default();
                    for l in held.iter().filter(|l| !node.labels.contains(*l)) {
                        s.remove_label_from_node(id, l).map_err(|e| e.to_string())?;
                    }
                    for l in node.labels.iter().filter(|l| !held.contains(*l)) {
                        s.add_label_to_node("default", id, l.clone())
                            .map_err(|e| e.to_string())?;
                    }
                    let held_keys: Vec<String> = s.node_properties_full(id).into_keys().collect();
                    for p in held_keys.iter().filter(|p| !props.contains_key(*p)) {
                        s.remove_node_property(id, p);
                    }
                    stats.nodes_updated += 1;
                    id
                }
                None => {
                    s.admit_node().map_err(|e| e.to_string())?;
                    let id = s.create_node_with_labels(node.labels.iter().cloned());
                    stats.nodes_added += 1;
                    id
                }
            };
            let mut props: Vec<(String, PropertyValue)> = props.into_iter().collect();
            props.sort_by(|a, b| a.0.cmp(&b.0));
            for (p, v) in props {
                s.set_node_property("default", id, p, v)
                    .map_err(|e| e.to_string())?;
            }
            remap.insert(src, id);
        }

        let mut edges = incoming.all_edges();
        edges.sort_by_key(|e| e.id.as_u64());
        for e in edges {
            let (Some(&from), Some(&to)) = (remap.get(&e.source), remap.get(&e.target)) else {
                return Err(format!(
                    "snapshot relationship {} has an endpoint outside it",
                    e.id.as_u64()
                ));
            };
            s.create_edge_with_properties(from, to, e.edge_type.clone(), e.properties.clone())
                .map_err(|e| e.to_string())?;
            stats.edges_added += 1;
        }
        s.set_reference_labels(labels.clone());
        Ok(stats)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asset(s: &mut GraphStore, id: impl Into<PropertyValue>) -> NodeId {
        let n = s.create_node("Asset");
        s.set_node_property("default", n, "id", id.into()).unwrap();
        n
    }

    #[test]
    fn integer_keys_match_and_a_string_of_the_same_digits_is_another_key() {
        let mut store = GraphStore::new();
        let kept = asset(&mut store, 1i64);
        let mut incoming = GraphStore::new();
        asset(&mut incoming, 1i64);
        asset(&mut incoming, "1");
        let stats = replace_reference(&mut store, &incoming, "id").unwrap();
        assert_eq!(
            (stats.nodes_updated, stats.nodes_added, stats.nodes_removed),
            (1, 1, 0)
        );
        assert!(
            store.get_node(kept).is_some(),
            "the integer key kept its node"
        );
    }

    #[test]
    fn a_shared_key_is_refused_naming_the_value() {
        for (a, b, shown) in [
            (PropertyValue::Integer(7), PropertyValue::Integer(7), "= 7"),
            (
                PropertyValue::String("A".into()),
                PropertyValue::String("A".into()),
                "= \"A\"",
            ),
        ] {
            let mut incoming = GraphStore::new();
            asset(&mut incoming, a);
            asset(&mut incoming, b);
            let e = replace_reference(&mut GraphStore::new(), &incoming, "id").unwrap_err();
            assert!(e.contains(&format!("share `id` {shown}")), "{e}");
        }
    }

    #[test]
    fn every_count_is_reported() {
        // Stored: A -> B between reference nodes, B with one local link out
        // and two in. Incoming: A and C, C -> A.
        let mut store = GraphStore::new();
        let a = asset(&mut store, "A");
        let b = asset(&mut store, "B");
        store.create_edge(a, b, "FEEDS").unwrap();
        let note = store.create_node("Note");
        store.create_edge(b, note, "HAS").unwrap();
        for _ in 0..2 {
            let i = store.create_node("Incident");
            store.create_edge(i, b, "ON").unwrap();
        }
        let mut incoming = GraphStore::new();
        let a2 = asset(&mut incoming, "A");
        let c = asset(&mut incoming, "C");
        incoming.create_edge(c, a2, "FEEDS").unwrap();

        let stats = replace_reference(&mut store, &incoming, "id").unwrap();
        assert_eq!(
            stats,
            ReplaceStats {
                nodes_updated: 1,
                nodes_added: 1,
                nodes_removed: 1,
                edges_removed: 1,
                edges_added: 1,
                local_edges_cut: 3,
            }
        );
    }
}

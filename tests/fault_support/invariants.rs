//! What must hold of a graph after any fault and any recovery (#2208).
//!
//! Shared by the fault suites through `#[path]`, so it is not a test target of
//! its own. Every check reads the store through a public surface and returns
//! what it found wrong rather than panicking at the first problem, so a fault
//! test can print every broken invariant of one seed at once.
//!
//! The invariants are the ones a crash or a half-applied write is most likely
//! to break, and that no single query would notice:
//!
//! - **Referential integrity.** Every relationship's endpoints are nodes the
//!   store has, and the adjacency lists agree with the relationships: an
//!   outgoing entry of `n` has `n` as its source, an incoming one as its target.
//! - **Counts.** The degree sums equal the relationship count, and Cypher's
//!   `count(n)` / `count(r)` agree with the store's own counts, so the planner's
//!   statistics and the data cannot have drifted apart.
//! - **Index-to-property parity.** For each property index, the nodes it lists
//!   under each value are exactly the nodes with that label holding that value.
//!   An index that missed a recovered row answers `MATCH (n:L {p: v})` with
//!   nothing while a scan finds the node.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

use samyama::graph::{GraphStore, NodeId, PropertyValue};
use samyama::query::executor::Value;
use samyama::query::QueryEngine;

/// Every invariant; empty when the graph is whole.
pub fn violations(store: &GraphStore) -> Vec<String> {
    let mut out = Vec::new();
    referential_integrity(store, &mut out);
    counts(store, &mut out);
    index_parity(store, &mut out);
    out
}

/// Panic with every violation, labelled with `context` (a seed, a point).
pub fn assert_whole(store: &GraphStore, context: &str) {
    let v = violations(store);
    assert!(
        v.is_empty(),
        "{context}: the recovered graph is not whole:\n  {}",
        v.join("\n  ")
    );
}

fn live_node_ids(store: &GraphStore) -> BTreeSet<u64> {
    store.all_nodes().iter().map(|n| n.id.as_u64()).collect()
}

fn referential_integrity(store: &GraphStore, out: &mut Vec<String>) {
    let nodes = live_node_ids(store);
    for e in store.all_edges() {
        for (end, id) in [("source", e.source), ("target", e.target)] {
            if !nodes.contains(&id.as_u64()) || store.get_node(id).is_none() {
                out.push(format!(
                    "edge {} ({}) has a missing {end} {}",
                    e.id.as_u64(),
                    e.edge_type.as_str(),
                    id.as_u64()
                ));
            }
        }
    }
    let (mut outs, mut ins) = (0usize, 0usize);
    for &n in &nodes {
        let id = NodeId::new(n);
        for e in store.get_outgoing_edges(id) {
            outs += 1;
            if e.source != id {
                out.push(format!(
                    "node {n} lists edge {} as outgoing, whose source is {}",
                    e.id.as_u64(),
                    e.source.as_u64()
                ));
            }
        }
        for e in store.get_incoming_edges(id) {
            ins += 1;
            if e.target != id {
                out.push(format!(
                    "node {n} lists edge {} as incoming, whose target is {}",
                    e.id.as_u64(),
                    e.target.as_u64()
                ));
            }
        }
    }
    let edges = store.edge_count();
    if outs != edges || ins != edges {
        out.push(format!(
            "degree sums out={outs} in={ins} disagree with edge_count={edges}"
        ));
    }
}

fn int(store: &GraphStore, q: &str) -> Result<i64, String> {
    let r = QueryEngine::new()
        .execute(q, store)
        .map_err(|e| format!("{q}: {e}"))?;
    match r.records.first().and_then(|rec| rec.get("c")) {
        Some(Value::Property(PropertyValue::Integer(n))) => Ok(*n),
        other => Err(format!("{q}: expected an integer, got {other:?}")),
    }
}

fn counts(store: &GraphStore, out: &mut Vec<String>) {
    let nodes = live_node_ids(store).len() as i64;
    match int(store, "MATCH (n) RETURN count(n) AS c") {
        Ok(c) if c == nodes => {}
        Ok(c) => out.push(format!("count(n) = {c}, but the store holds {nodes} nodes")),
        Err(e) => out.push(e),
    }
    let edges = store.edge_count() as i64;
    match int(store, "MATCH ()-[r]->() RETURN count(r) AS c") {
        Ok(c) if c == edges => {}
        Ok(c) => out.push(format!("count(r) = {c}, but edge_count is {edges}")),
        Err(e) => out.push(e),
    }
}

fn index_parity(store: &GraphStore, out: &mut Vec<String>) {
    for (label, prop) in store.property_index.list_indexes() {
        let Some(index) = store.property_index.get_index(&label, &prop) else {
            out.push(format!(
                "index :{}({prop}) is listed and cannot be opened",
                label.as_str()
            ));
            continue;
        };
        let index = index.read().unwrap();
        let mut expected: BTreeMap<PropertyValue, BTreeSet<u64>> = BTreeMap::new();
        for n in store.get_nodes_by_label(&label) {
            if let Some(v) = store.node_property(n.id, &prop) {
                if !matches!(v, PropertyValue::Null) {
                    expected.entry(v).or_default().insert(n.id.as_u64());
                }
            }
        }
        let mut total = 0usize;
        for (value, ids) in &expected {
            total += ids.len();
            let got: BTreeSet<u64> = index.get(value).iter().map(|id| id.as_u64()).collect();
            if &got != ids {
                out.push(format!(
                    "index :{}({prop}) under {value:?} lists {got:?}; the nodes holding it are {ids:?}",
                    label.as_str()
                ));
            }
        }
        let listed = index.range::<std::ops::RangeFull>(..).len();
        if listed != total {
            out.push(format!(
                "index :{}({prop}) lists {listed} entries; {total} nodes hold the property",
                label.as_str()
            ));
        }
    }
}

/// The integer property `key` of every node labelled `label`, with how many
/// nodes hold each value: what a fault test compares with the writes it had
/// acknowledged.
pub fn values(store: &GraphStore, label: &str, key: &str) -> BTreeMap<i64, usize> {
    let mut out = BTreeMap::new();
    for n in store.get_nodes_by_label(&samyama::graph::Label::new(label)) {
        if let Some(PropertyValue::Integer(v)) = store.node_property(n.id, key) {
            *out.entry(v).or_insert(0) += 1;
        }
    }
    out
}

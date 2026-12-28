//! The label index as Roaring bitmaps answers exactly what the `HashSet` did
//! (#2488).
//!
//! The index used to be `HashMap<Label, HashSet<NodeId>>` plus a dense bitset
//! derived from it. Each test here builds the answer the old structure gave
//! from first principles -- the labels each live node carries -- and compares
//! every reader of the index against it: membership, count, ascending scan
//! with and without a limit, `get_nodes_by_label`, multi-label intersection in
//! the store and through Cypher. Under random creates, deletes and label
//! changes, across a session rollback, `clear`, and a snapshot round trip.

use std::collections::{BTreeMap, BTreeSet};

use samyama::graph::{GraphStore, Label, NodeId, PropertyValue};
use samyama::query::QueryEngine;

const LABELS: [&str; 5] = ["A", "B", "C", "D", "E"];

/// What the old `label_index` held: label -> ascending live members, built
/// from the nodes themselves rather than from the index under test.
fn oracle(store: &GraphStore) -> BTreeMap<String, BTreeSet<NodeId>> {
    let mut out: BTreeMap<String, BTreeSet<NodeId>> = BTreeMap::new();
    for node in store.all_nodes() {
        for label in &node.labels {
            out.entry(label.as_str().to_string())
                .or_default()
                .insert(node.id);
        }
    }
    out
}

fn members(oracle: &BTreeMap<String, BTreeSet<NodeId>>, label: &str) -> Vec<NodeId> {
    oracle
        .get(label)
        .map(|s| s.iter().copied().collect())
        .unwrap_or_default()
}

/// Every reader of the label index agrees with the oracle.
fn assert_index_matches(store: &GraphStore, ctx: &str) {
    let want = oracle(store);
    let max_id = store
        .all_nodes()
        .iter()
        .map(|n| n.id.as_u64())
        .max()
        .unwrap_or(0);
    for name in LABELS {
        let label = Label::new(name);
        let expect = members(&want, name);

        let set: Vec<NodeId> = store
            .nodes_with_label(&label)
            .map(|s| s.iter().collect())
            .unwrap_or_default();
        assert_eq!(set, expect, "{ctx}: nodes_with_label({name})");
        assert_eq!(
            store.label_node_count(&label),
            expect.len(),
            "{ctx}: count({name})"
        );
        assert_eq!(
            store.node_ids_by_label(&label, None),
            expect,
            "{ctx}: scan({name})"
        );
        for limit in [0usize, 1, 3, expect.len(), expect.len() + 5] {
            let got = store.node_ids_by_label(&label, Some(limit));
            let exp: Vec<NodeId> = expect.iter().copied().take(limit).collect();
            assert_eq!(got, exp, "{ctx}: scan({name}) LIMIT {limit}");
        }
        let nodes: Vec<NodeId> = store
            .get_nodes_by_label(&label)
            .iter()
            .map(|n| n.id)
            .collect();
        assert_eq!(nodes, expect, "{ctx}: get_nodes_by_label({name})");

        if let Some(set) = store.nodes_with_label(&label) {
            for raw in 0..=max_id + 2 {
                let id = NodeId::new(raw);
                assert_eq!(
                    set.contains(&id),
                    expect.binary_search(&id).is_ok(),
                    "{ctx}: {name} contains {raw}"
                );
            }
        }
    }

    for (i, a) in LABELS.iter().enumerate() {
        for b in &LABELS[i + 1..] {
            let ab: Vec<NodeId> = members(&want, a)
                .into_iter()
                .filter(|id| want.get(*b).is_some_and(|s| s.contains(id)))
                .collect();
            let labels = [Label::new(*a), Label::new(*b)];
            assert_eq!(
                store.node_ids_with_all_labels(&labels, None),
                ab,
                "{ctx}: {a}&{b}"
            );
            assert_eq!(
                store.node_ids_with_all_labels(&labels, Some(2)),
                ab.iter().copied().take(2).collect::<Vec<_>>(),
                "{ctx}: {a}&{b} LIMIT 2"
            );
        }
    }
    let abc: Vec<NodeId> = members(&want, "A")
        .into_iter()
        .filter(|id| {
            ["B", "C"]
                .iter()
                .all(|l| want.get(*l).is_some_and(|s| s.contains(id)))
        })
        .collect();
    let three = [Label::new("A"), Label::new("B"), Label::new("C")];
    assert_eq!(
        store.node_ids_with_all_labels(&three, None),
        abc,
        "{ctx}: A&B&C"
    );
    let absent = [Label::new("A"), Label::new("NoSuchLabel")];
    assert!(
        store.node_ids_with_all_labels(&absent, None).is_empty(),
        "{ctx}: absent label"
    );
}

fn ids_of(store: &GraphStore, query: &str) -> Vec<u64> {
    QueryEngine::new()
        .execute(query, store)
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .records
        .iter()
        .map(|r| match &r.bindings()[0].1 {
            samyama::query::executor::record::Value::Property(PropertyValue::Integer(i)) => {
                *i as u64
            }
            other => panic!("expected an integer, got {other:?}"),
        })
        .collect()
}

/// A tiny deterministic generator, so a failure replays.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn random_labels(rng: &mut Rng) -> Vec<Label> {
    let mut v: Vec<Label> = LABELS
        .iter()
        .filter(|_| rng.below(3) == 0)
        .map(|l| Label::new(*l))
        .collect();
    if v.is_empty() {
        v.push(Label::new(LABELS[rng.below(LABELS.len() as u64) as usize]));
    }
    v
}

/// Random creates, deletes (freeing ids for reuse), and label adds and
/// removes, checked against the oracle as they go.
fn churn(store: &mut GraphStore, rng: &mut Rng, steps: usize) {
    for _ in 0..steps {
        let live: Vec<NodeId> = store.all_nodes().iter().map(|n| n.id).collect();
        match rng.below(10) {
            0..=3 => {
                let labels = random_labels(rng);
                store.create_node_with_labels(labels);
            }
            4 if !live.is_empty() => {
                let id = live[rng.below(live.len() as u64) as usize];
                store.delete_node("default", id).expect("delete");
            }
            5..=6 if !live.is_empty() => {
                let id = live[rng.below(live.len() as u64) as usize];
                let label = LABELS[rng.below(LABELS.len() as u64) as usize];
                store
                    .add_label_to_node("default", id, label)
                    .expect("add label");
            }
            7..=8 if !live.is_empty() => {
                let id = live[rng.below(live.len() as u64) as usize];
                let label = Label::new(LABELS[rng.below(LABELS.len() as u64) as usize]);
                store
                    .remove_label_from_node(id, &label)
                    .expect("remove label");
            }
            _ => {
                store.create_node(LABELS[rng.below(LABELS.len() as u64) as usize]);
            }
        }
    }
}

#[test]
fn every_reader_agrees_with_the_hash_set_answer_under_churn() {
    let mut store = GraphStore::new();
    let mut rng = Rng(0x2488_2488_2488_2488);
    for round in 0..12 {
        churn(&mut store, &mut rng, 60);
        assert_index_matches(&store, &format!("round {round}"));
    }
}

#[test]
fn multi_label_match_returns_the_intersection_in_ascending_id() {
    let mut store = GraphStore::new();
    let mut rng = Rng(0xDEAD_BEEF_0000_2488);
    churn(&mut store, &mut rng, 400);
    let want = oracle(&store);
    let ab: Vec<u64> = members(&want, "A")
        .into_iter()
        .filter(|id| want.get("B").is_some_and(|s| s.contains(id)))
        .map(|id| id.as_u64())
        .collect();
    assert!(!ab.is_empty(), "the fixture should have A:B nodes");
    assert_eq!(ids_of(&store, "MATCH (n:A:B) RETURN id(n) AS i"), ab);
    assert_eq!(ids_of(&store, "MATCH (n:B:A) RETURN id(n) AS i"), ab);
    assert_eq!(
        ids_of(&store, "MATCH (n:A:B) RETURN id(n) AS i LIMIT 3"),
        ab.iter().copied().take(3).collect::<Vec<_>>()
    );
    assert!(ids_of(&store, "MATCH (n:A:NoSuchLabel) RETURN id(n) AS i").is_empty());
    // The expand's target-label probe reads the same bitmaps.
    let a = members(&want, "A");
    let b = members(&want, "B");
    for (i, &x) in a.iter().enumerate() {
        let y = b[i % b.len()];
        store.create_edge(x, y, "R").expect("edge");
    }
    let mut expected: Vec<u64> = a.iter().map(|x| x.as_u64()).collect();
    expected.sort_unstable();
    let mut got = ids_of(&store, "MATCH (x:A)-[:R]->(y:B) RETURN id(x) AS i");
    got.sort_unstable();
    assert_eq!(got, expected);
    assert!(ids_of(
        &store,
        "MATCH (x:A)-[:R]->(y:NoSuchLabel) RETURN id(x) AS i"
    )
    .is_empty());
}

#[test]
fn a_rolled_back_session_leaves_the_index_as_it_was() {
    let mut store = GraphStore::new();
    let mut rng = Rng(0x0BAD_CAFE_2488_0001);
    churn(&mut store, &mut rng, 150);
    let before = oracle(&store);

    store.begin_session_transaction().expect("begin");
    let live: Vec<NodeId> = store.all_nodes().iter().map(|n| n.id).collect();
    for (i, id) in live.iter().enumerate().take(24) {
        match i % 4 {
            0 => store.add_label_to_node("default", *id, "E").expect("add"),
            1 => {
                store
                    .remove_label_from_node(*id, &Label::new("A"))
                    .expect("remove");
            }
            2 => {
                store.create_node_with_labels(vec![Label::new("A"), Label::new("C")]);
            }
            // A delete inside the session comes back through the recovery
            // path, which once forgot to drop the derived label bitsets.
            _ => {
                store.delete_node("default", *id).expect("delete");
            }
        }
    }
    store.rollback_session_transaction().expect("rollback");

    assert_eq!(oracle(&store), before, "rollback restored the nodes");
    assert_index_matches(&store, "after rollback");
}

/// A `CREATE` after a `DELETE` in one session transaction must not take the
/// deleted node's id. It did: `delete_node` put the id on the free list at
/// once, the create popped it, and ROLLBACK then restored the deleted node
/// into the slot and removed the slot as born, so the deleted node came back
/// with the created node's labels, or not at all. The ids a transaction frees
/// are now held back until it ends.
#[test]
fn a_delete_then_create_in_one_session_rolls_back_to_the_deleted_node() {
    let mut store = GraphStore::new();
    let keep = store.create_node_with_labels(vec![Label::new("B"), Label::new("D")]);
    let other = store.create_node_with_labels(vec![Label::new("A")]);
    let before = oracle(&store);

    store.begin_session_transaction().expect("begin");
    store.delete_node("default", keep).expect("delete");
    let created = store.create_node_with_labels(vec![Label::new("A"), Label::new("C")]);
    assert_ne!(created, keep, "a transaction reused an id it freed");
    store.rollback_session_transaction().expect("rollback");

    assert_eq!(oracle(&store), before);
    assert!(store.get_node(created).is_none());
    assert!(store.get_node(other).is_some());
    assert_index_matches(&store, "after rollback");

    // And once committed, the freed id is free again.
    store.begin_session_transaction().expect("begin");
    store.delete_node("default", keep).expect("delete");
    store.commit_session_transaction().expect("commit");
    let reused = store.create_node_with_labels(vec![Label::new("E")]);
    assert!(
        reused == keep || reused == created,
        "a freed id is reused after commit: got {reused:?}"
    );
    assert_index_matches(&store, "after commit");
}

#[test]
fn clear_empties_the_index_and_it_refills() {
    let mut store = GraphStore::new();
    let mut rng = Rng(0x1234_5678_9ABC_DEF0);
    churn(&mut store, &mut rng, 100);
    store.clear();
    for name in LABELS {
        assert!(
            store.nodes_with_label(&Label::new(name)).is_none(),
            "{name} after clear"
        );
        assert_eq!(store.label_node_count(&Label::new(name)), 0);
    }
    churn(&mut store, &mut rng, 100);
    assert_index_matches(&store, "after clear and refill");
}

#[test]
fn a_snapshot_round_trip_rebuilds_the_same_label_sets() {
    let mut store = GraphStore::new();
    let mut rng = Rng(0x5A5A_2488_A5A5_0002);
    churn(&mut store, &mut rng, 300);
    // Key each node so the two stores can be compared whatever ids import
    // hands out.
    let live: Vec<NodeId> = store.all_nodes().iter().map(|n| n.id).collect();
    for id in &live {
        store
            .set_node_property("default", *id, "k", id.as_u64() as i64)
            .expect("set k");
    }
    let by_key = |s: &GraphStore| -> BTreeMap<String, BTreeSet<i64>> {
        let mut out: BTreeMap<String, BTreeSet<i64>> = BTreeMap::new();
        for name in LABELS {
            let ks = s
                .node_ids_by_label(&Label::new(name), None)
                .into_iter()
                .map(|id| match s.node_properties_merged(id).get("k") {
                    Some(PropertyValue::Integer(k)) => *k,
                    other => panic!("node {id:?} has k = {other:?}"),
                })
                .collect();
            out.insert(name.to_string(), ks);
        }
        out
    };

    let mut buf = Vec::new();
    samyama::snapshot::export_tenant(&store, &mut buf).expect("export");
    let mut back = GraphStore::new();
    samyama::snapshot::import_tenant(&mut back, &buf[..]).expect("import");

    assert_eq!(by_key(&back), by_key(&store));
    assert_index_matches(&back, "after import");
    // Import ends with `finish_bulk_load`, which run-encodes the bitmaps; the
    // store must still take single-bit updates afterwards.
    churn(&mut back, &mut rng, 80);
    assert_index_matches(&back, "after import and churn");
}

#[test]
fn a_band_loaded_label_is_smaller_after_optimize_and_answers_the_same() {
    let mut store = GraphStore::new();
    for _ in 0..140_000 {
        store.create_node("Band");
    }
    let label = Label::new("Band");
    let before = store.memory_report().label_index;
    let ids = store.node_ids_by_label(&label, None);
    store.optimize_label_index();
    assert!(
        store.memory_report().label_index < before,
        "{} !< {before}",
        store.memory_report().label_index
    );
    assert_eq!(store.node_ids_by_label(&label, None), ids);
    assert_eq!(store.label_node_count(&label), 140_000);
    let mid = ids[70_000];
    store.delete_node("default", mid).expect("delete");
    assert!(!store.nodes_with_label(&label).unwrap().contains(&mid));
    assert_eq!(store.label_node_count(&label), 139_999);
}

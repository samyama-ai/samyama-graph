//! Verification suite for #2419 (ADR-028 / PERF-10):
//! Node label (`LabelId(u16)` + inline `[LabelId; 2]` `NodeLabelSet`) and
//! property-key (`PropertyKeyId(u16)` across MVCC undo logs & `&str` setters) interning.

use std::collections::HashSet;
use std::io::Cursor;

use samyama::graph::{
    GraphStore, IsolationLevel, Label, LabelId, Node, NodeId, NodeLabelSet, PropertyKeyId,
    PropertyValue, SymbolTable, MAX_U16_INTERNED_SYMBOLS,
};
use samyama::query::executor::Value;
use samyama::query::QueryEngine;
use samyama::snapshot::{export_tenant, import_tenant};

#[test]
fn inline_sizes_and_zero_heap_allocations_for_one_and_two_labels() {
    assert_eq!(std::mem::size_of::<LabelId>(), 2);
    assert_eq!(std::mem::size_of::<PropertyKeyId>(), 2);
    assert!(
        std::mem::size_of::<NodeLabelSet>() <= 16,
        "NodeLabelSet must fit in 16 bytes (was 48 bytes for HashSet<Label>), got {}",
        std::mem::size_of::<NodeLabelSet>()
    );
    assert!(
        std::mem::size_of::<Node>() <= 96,
        "Node inline width must drop from 128 B to <= 96 B, got {}",
        std::mem::size_of::<Node>()
    );

    // 0, 1, and 2 labels must allocate zero heap bytes inside NodeLabelSet
    let empty = Node::with_labels(NodeId::new(1), std::iter::empty());
    assert_eq!(empty.labels.heap_bytes(), 0);
    assert!(empty.labels.is_empty());

    let mut n = Node::new(NodeId::new(2), "Person");
    assert_eq!(n.labels.len(), 1);
    assert_eq!(n.labels.heap_bytes(), 0);
    assert!(n.has_label(&Label::new("Person")));

    n.add_label("Employee");
    assert_eq!(n.labels.len(), 2);
    assert_eq!(n.labels.heap_bytes(), 0, "2 labels must stay 100% inline");
    assert!(n.has_label(&Label::new("Employee")));
    // Re-inserting an existing label is a no-op
    assert!(!n.labels.insert(Label::new("Person")));
    assert_eq!(n.labels.len(), 2);

    // 3rd label spills to overflow; removing back down to <=2 returns heap_bytes to 0
    n.add_label("Manager");
    assert_eq!(n.labels.len(), 3);
    assert!(n.labels.heap_bytes() > 0);
    assert!(n.has_label(&Label::new("Manager")));

    assert!(n.remove_label(&Label::new("Person")));
    assert_eq!(n.labels.len(), 2);
    assert_eq!(
        n.labels.heap_bytes(),
        0,
        "promoting spilled label back inline must free overflow Vec"
    );
    assert!(n.has_label(&Label::new("Employee")));
    assert!(n.has_label(&Label::new("Manager")));
}

#[test]
fn u16_max_overflow_guard_is_enforced_deterministically() {
    assert_eq!(MAX_U16_INTERNED_SYMBOLS, u16::MAX as usize);

    // Verify bounded ceiling enforcement without exhausting process-global tables
    let mut bounded = SymbolTable::with_limit("LabelId", 4);
    for i in 0..4 {
        let id = bounded.try_intern(&format!("L{i}")).expect("within limit");
        assert_eq!(id, i as u16);
    }
    // Re-interning an existing symbol at capacity must still succeed in O(1)
    assert_eq!(bounded.try_intern("L2"), Ok(2));

    // Minting a 5th distinct symbol must fail with InternOverflowError
    let err = bounded.try_intern("L4").expect_err("must refuse past ceiling");
    assert_eq!(err.kind, "LabelId");
    assert_eq!(err.limit, 4);
    assert_eq!(err.symbol, "L4");

    // Also verify full 65,535 (`u16::MAX`) SymbolTable ceiling
    let mut full = SymbolTable::new("PropertyKeyId");
    for i in 0..MAX_U16_INTERNED_SYMBOLS {
        let id = full.try_intern(&format!("k_{i}")).expect("slot < 65535");
        assert_eq!(id as usize, i);
    }
    let overflow = full
        .try_intern("k_65535_overflow")
        .expect_err("65,536th distinct key must trigger u16::MAX overflow guard");
    assert_eq!(overflow.limit, u16::MAX as usize);
}

#[test]
fn mvcc_undo_logs_and_transactions_roundtrip_property_key_ids() {
    let mut store = GraphStore::new();
    let nid = store.create_node("Account");
    store
        .set_node_property("default", nid, "balance", 100_i64)
        .expect("initial balance");
    let n2 = store.create_node("Account");
    let eid = store.create_edge(nid, n2, "TRANSFER").expect("edge");
    store
        .set_edge_property(eid, "amount", 25_i64)
        .expect("initial edge amount");

    // Open a SnapshotIsolation reader pinned at v1
    let reader_tx = store.begin_transaction(IsolationLevel::SnapshotIsolation);

    // Advance version via a writer transaction updating node + session write updating edge
    let writer_tx = store.begin_transaction(IsolationLevel::SnapshotIsolation);
    store
        .txn_set_node_property(writer_tx, nid, "balance", 250_i64)
        .expect("txn_set_node_property");
    store
        .txn_set_node_property(writer_tx, nid, "note", "updated")
        .expect("txn_set_node_property note");
    let v2 = store
        .commit_transaction(writer_tx)
        .expect("commit writer_tx");
    assert!(v2 > 1);

    // Update edge property at v2 -> records EdgeUndo::Property with PropertyKeyId(u16)
    store
        .set_edge_property(eid, "amount", 99_i64)
        .expect("update edge amount");

    // Snapshot reader at v1 must still reconstruct `balance = 100` (no `note`) and `amount = 25`
    let snap_node = store
        .get_node_for_txn(reader_tx, nid)
        .expect("node visible at v1");
    assert_eq!(
        snap_node.properties.get("balance"),
        Some(&PropertyValue::Integer(100))
    );
    assert!(!snap_node.properties.contains_key("note"));

    let snap_edge = store
        .get_edge_for_txn(reader_tx, eid)
        .expect("edge visible at v1");
    assert_eq!(
        snap_edge.properties.get("amount"),
        Some(&PropertyValue::Integer(25))
    );

    // Current store sees v2 values
    assert_eq!(
        store.node_property(nid, "balance"),
        Some(PropertyValue::Integer(250))
    );
    assert_eq!(
        store.edge_property(eid, "amount"),
        Some(PropertyValue::Integer(99))
    );
    store.abort_transaction(reader_tx).expect("close reader_tx");
}

#[test]
fn sgsnap_bincode_and_cypher_roundtrip_labels_and_property_keys_identically() {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();
    engine
        .execute_mut(
            "CREATE (a:Person:Researcher:Reviewer {name: 'Ada', h_index: 42})-[:MENTORS {since: 2021}]->(b:Person {name: 'Grace'})",
            &mut store,
            "default",
        )
        .expect("create multi-label subgraph");

    // 1. Memory report: 10,000 single-label nodes should pay 0 per-node label heap bytes
    let mut bulk = GraphStore::new();
    for _ in 0..10_000 {
        bulk.create_node("Sensor");
    }
    let rep = bulk.memory_report();
    assert!(
        rep.node_labels < 1_024,
        "10,000 single-label nodes must pay <1 KB total node_labels heap (was ~800 KB), got {} B",
        rep.node_labels
    );

    // 2. Bincode wire compatibility with legacy `HashSet<String>`-serialized Node bytes
    let ada = store.all_nodes().into_iter().find(|n| n.labels.len() == 3).cloned().expect("Ada");
    let bincode_bytes = bincode::serialize(&ada).expect("bincode serialize Node");
    let decoded: Node = bincode::deserialize(&bincode_bytes).expect("bincode deserialize Node");
    assert_eq!(decoded.labels.len(), 3);
    assert!(decoded.has_label(&Label::new("Person")));
    assert!(decoded.has_label(&Label::new("Researcher")));
    assert!(decoded.has_label(&Label::new("Reviewer")));

    // Also verify deserializing a legacy struct that held `HashSet<String>` directly via bincode!
    #[derive(serde::Serialize)]
    struct LegacyWireNode {
        id: NodeId,
        version: u64,
        labels: HashSet<String>,
        properties: samyama::graph::PropertyMap,
        created_at: i64,
        updated_at: i64,
    }
    let legacy = LegacyWireNode {
        id: NodeId::new(99),
        version: 3,
        labels: ["Alpha".to_string(), "Beta".to_string()].into_iter().collect(),
        properties: Default::default(),
        created_at: 1000,
        updated_at: 2000,
    };
    let legacy_bytes = bincode::serialize(&legacy).expect("serialize legacy node");
    let migrated: Node =
        bincode::deserialize(&legacy_bytes).expect("deserialize legacy bincode into interned Node");
    assert_eq!(migrated.labels.len(), 2);
    assert_eq!(migrated.labels.heap_bytes(), 0);
    assert!(migrated.has_label(&Label::new("Alpha")));
    assert!(migrated.has_label(&Label::new("Beta")));

    // 3. `.sgsnap` export/import + Cypher `labels(n)` & `keys(n)` protocol check
    let mut snap = Vec::new();
    export_tenant(&store, &mut snap).expect("export .sgsnap");
    let mut restored = GraphStore::new();
    import_tenant(&mut restored, Cursor::new(&snap)).expect("import .sgsnap");

    let res = engine
        .execute(
            "MATCH (a:Person:Researcher:Reviewer)-[r:MENTORS]->(b:Person) \
             RETURN a.name AS mentor, size(labels(a)) AS n_labels, r.since AS since, b.name AS mentee",
            &restored,
        )
        .expect("query restored graph");
    assert_eq!(res.records.len(), 1);
    assert_eq!(res.records[0].get("mentor"), Some(&Value::Property("Ada".into())));
    assert_eq!(res.records[0].get("n_labels"), Some(&Value::Property(3_i64.into())));
    assert_eq!(res.records[0].get("since"), Some(&Value::Property(2021_i64.into())));
    assert_eq!(res.records[0].get("mentee"), Some(&Value::Property("Grace".into())));
}

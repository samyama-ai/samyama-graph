//! KG-10 (#1796): a dedup merge says what it did, on the node it merged into,
//! and can be undone.
//!
//! The fixture is the one CH-KG-DEDUP merges: two stores that both hold a
//! `:Drug {name: 'Pregabalin'}`, each with a property the other lacks.

use samyama::graph::{GraphStore, NodeId, PropertyValue};
use samyama::query::executor::Value;
use samyama::query::QueryEngine;
use samyama::snapshot::unmerge::{self, UnmergeError, MERGE_PROVENANCE_KEY};
use samyama::snapshot::{
    export_tenant, import_tenant_with_dedup, import_tenant_with_merge_options, MergeEdges,
};

fn store(cypher: &str) -> GraphStore {
    let mut g = GraphStore::new();
    QueryEngine::new()
        .execute_mut(cypher, &mut g, "default")
        .expect("fixture");
    g
}

fn snapshot_of(cypher: &str) -> Vec<u8> {
    let g = store(cypher);
    let mut bytes = Vec::new();
    export_tenant(&g, &mut bytes).unwrap();
    bytes
}

fn rows(g: &GraphStore, q: &str) -> Vec<Vec<Value>> {
    let batch = QueryEngine::new().execute(q, g).expect(q);
    batch
        .records
        .iter()
        .map(|r| batch.columns.iter().map(|c| r.get(c).cloned().unwrap()).collect())
        .collect()
}

fn int(v: &Value) -> i64 {
    match v {
        Value::Property(PropertyValue::Integer(i)) => *i,
        other => panic!("expected an integer, got {other:?}"),
    }
}

fn count(g: &GraphStore, q: &str) -> i64 {
    int(&rows(g, q)[0][0])
}

fn prop(g: &GraphStore, id: NodeId, key: &str) -> Option<PropertyValue> {
    g.node_property(id, key)
}

fn node_named(g: &GraphStore, name: &str) -> Vec<NodeId> {
    let mut ids: Vec<NodeId> = g
        .all_nodes()
        .into_iter()
        .filter(|n| g.node_property(n.id, "name") == Some(PropertyValue::String(name.into())))
        .map(|n| n.id)
        .collect();
    ids.sort();
    ids
}

const KG_A: &str = "CREATE (p:Drug:Anticonvulsant {name: 'Pregabalin', kgA_prop: 'side-effects', phase: 'III'}), \
                    (:Drug {name: 'Aspirin'}), (s:SideEffect {name: 'Dizziness'}), \
                    (p)-[:CAUSES {freq: 0.3}]->(s)";
const KG_B: &str = "CREATE (:Drug {name: 'Pregabalin', kgB_prop: 'trials', phase: 'II'}), (:Drug {name: 'Ibuprofen'})";

fn merged() -> (GraphStore, NodeId) {
    let mut g = store(KG_B);
    let stats = import_tenant_with_dedup(&mut g, &snapshot_of(KG_A)[..], &["name"]).unwrap();
    assert_eq!(stats.merged_count, 1, "the fixture merges exactly one node");
    let ids = node_named(&g, "Pregabalin");
    assert_eq!(ids.len(), 1);
    (g, ids[0])
}

#[test]
fn a_merge_records_what_it_absorbed_on_the_surviving_node() {
    let (g, p) = merged();
    let records = unmerge::merge_records(&g, p);
    assert_eq!(records.len(), 1);
    let r = &records[0];
    assert_eq!(r.source, "default");
    assert_eq!(r.key, "name");
    assert_eq!(r.labels_added, vec!["Anticonvulsant".to_string()]);
    assert_eq!(r.properties_added, vec!["kgA_prop".to_string()]);
    assert_eq!(r.properties_shared, vec!["name".to_string()]);
    assert_eq!(r.properties_discarded.get("phase"), Some(&serde_json::json!("III")));
    assert_eq!(r.edges.len(), 1, "the CAUSES edge came through the absorbed node");
    assert_eq!(r.edges[0].1, "src");
    assert_eq!(r.edges[0].2, "CAUSES");

    // Readable from Cypher like any other property: the probe CH-KG-DEDUP runs.
    assert_eq!(count(&g, "MATCH (n) WHERE n._merged_from IS NOT NULL RETURN count(n)"), 1);
    // Only the merged node carries one.
    assert_eq!(prop(&g, node_named(&g, "Ibuprofen")[0], MERGE_PROVENANCE_KEY), None);
    assert_eq!(prop(&g, node_named(&g, "Aspirin")[0], MERGE_PROVENANCE_KEY), None);
}

#[test]
fn unmerge_gives_back_both_nodes_as_they_were() {
    let (mut g, p) = merged();
    assert_eq!(count(&g, "MATCH (n:Drug) RETURN count(n)"), 3);

    let report = unmerge::unmerge(&mut g, p).unwrap();
    assert_eq!(report.survivor, p.as_u64());
    assert_eq!(report.labels_removed, vec!["Anticonvulsant".to_string()]);
    assert_eq!(report.properties_moved, vec!["kgA_prop".to_string()]);
    assert_eq!(report.edges_moved, 1);
    assert_eq!(report.merges_remaining, 0);
    assert_eq!(count(&g, "MATCH (n:Drug) RETURN count(n)"), 4);

    let restored = NodeId::new(report.restored);
    // The survivor is what it was before the import.
    assert_eq!(prop(&g, p, "kgB_prop"), Some(PropertyValue::String("trials".into())));
    assert_eq!(prop(&g, p, "phase"), Some(PropertyValue::String("II".into())));
    assert_eq!(prop(&g, p, "kgA_prop"), None);
    assert_eq!(prop(&g, p, MERGE_PROVENANCE_KEY), None);
    let p_labels: Vec<String> = g.get_node(p).unwrap().labels.iter().map(|l| l.as_str().to_string()).collect();
    assert_eq!(p_labels, vec!["Drug".to_string()]);
    // The restored node is what the snapshot had, including the value the
    // merge had overruled.
    assert_eq!(prop(&g, restored, "name"), Some(PropertyValue::String("Pregabalin".into())));
    assert_eq!(prop(&g, restored, "kgA_prop"), Some(PropertyValue::String("side-effects".into())));
    assert_eq!(prop(&g, restored, "phase"), Some(PropertyValue::String("III".into())));
    assert_eq!(prop(&g, restored, "kgB_prop"), None);
    assert_eq!(count(&g, "MATCH (n:Anticonvulsant) RETURN count(n)"), 1);
    assert!(g.get_node(restored).unwrap().labels.iter().any(|l| l.as_str() == "Anticonvulsant"));

    // The edge went with it, properties and all.
    let out = rows(
        &g,
        "MATCH (d:Anticonvulsant)-[r:CAUSES]->(s:SideEffect) RETURN d.kgA_prop, r.freq, s.name",
    );
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], Value::Property(PropertyValue::Float(0.3)));
    assert_eq!(count(&g, "MATCH (d:Drug {kgB_prop: 'trials'})-[:CAUSES]->() RETURN count(*)"), 0);
}

#[test]
fn a_case_only_difference_comes_back_exactly() {
    // The two spellings match as the same name, so they merge, but the
    // absorbed node's own spelling is what an un-merge gives back.
    let mut g = store("CREATE (:Drug {name: 'Pregabalin'})");
    import_tenant_with_dedup(&mut g, &snapshot_of("CREATE (:Drug {name: 'pregabalin'})")[..], &["name"])
        .unwrap();
    let p = node_named(&g, "Pregabalin")[0];
    let report = unmerge::unmerge(&mut g, p).unwrap();
    assert_eq!(
        prop(&g, NodeId::new(report.restored), "name"),
        Some(PropertyValue::String("pregabalin".into()))
    );
}

#[test]
fn merges_come_off_newest_first_until_none_is_left() {
    let mut g = store(KG_B);
    import_tenant_with_dedup(&mut g, &snapshot_of(KG_A)[..], &["name"]).unwrap();
    import_tenant_with_dedup(
        &mut g,
        &snapshot_of("CREATE (:Drug {name: 'Pregabalin', kgC_prop: 'labels'})")[..],
        &["name"],
    )
    .unwrap();
    let p = node_named(&g, "Pregabalin")[0];
    assert_eq!(unmerge::merge_records(&g, p).len(), 2);

    let second = unmerge::unmerge(&mut g, p).unwrap();
    assert_eq!(second.properties_moved, vec!["kgC_prop".to_string()]);
    assert_eq!(second.merges_remaining, 1);
    let first = unmerge::unmerge(&mut g, p).unwrap();
    assert_eq!(first.properties_moved, vec!["kgA_prop".to_string()]);
    assert_eq!(first.merges_remaining, 0);

    assert_eq!(unmerge::unmerge(&mut g, p), Err(UnmergeError::NotMerged(p.as_u64())));
    assert_eq!(count(&g, "MATCH (n:Drug {name: 'Pregabalin'}) RETURN count(n)"), 3);
}

#[test]
fn an_edge_the_merge_collapsed_is_created_again() {
    // Both sides hold Pregabalin-[:TREATS]->Epilepsy. Merging on name folds
    // both nodes and drops the incoming parallel edge (the default policy).
    let a = "CREATE (:Drug {name: 'Pregabalin', src: 'a'})-[:TREATS]->(:Disease {name: 'Epilepsy'})";
    let b = "CREATE (:Drug {name: 'Pregabalin'})-[:TREATS]->(:Disease {name: 'Epilepsy'})";
    let mut g = store(b);
    let stats = import_tenant_with_merge_options(
        &mut g, &snapshot_of(a)[..], &["name"], false, MergeEdges::Unpropertied, true,
    )
    .unwrap();
    assert_eq!(stats.edges_deduplicated, 1);
    assert_eq!(g.edge_count(), 1);

    let p = node_named(&g, "Pregabalin")[0];
    let report = unmerge::unmerge(&mut g, p).unwrap();
    assert_eq!(report.edges_recreated, 1);
    assert_eq!(g.edge_count(), 2);
    assert_eq!(
        count(&g, "MATCH (:Drug {src: 'a'})-[:TREATS]->(:Disease {name: 'Epilepsy'}) RETURN count(*)"),
        1
    );
}

#[test]
fn a_store_without_records_has_nothing_to_undo() {
    let mut g = store(KG_B);
    import_tenant_with_merge_options(
        &mut g, &snapshot_of(KG_A)[..], &["name"], false, MergeEdges::default(), false,
    )
    .unwrap();
    let p = node_named(&g, "Pregabalin")[0];
    assert_eq!(prop(&g, p, MERGE_PROVENANCE_KEY), None);
    assert_eq!(unmerge::unmerge(&mut g, p), Err(UnmergeError::NotMerged(p.as_u64())));
    assert_eq!(
        unmerge::unmerge(&mut g, NodeId::new(9_999)),
        Err(UnmergeError::NodeNotFound(9_999))
    );
}

#[test]
fn a_merged_node_carries_its_own_history_into_the_next_store() {
    // Store B's merged Pregabalin is exported and merged again into store C.
    // Its record is not mixed into C's node: it rides in C's record and comes
    // back with the node when C's merge is undone.
    let (b, _) = merged();
    let mut bytes = Vec::new();
    export_tenant(&b, &mut bytes).unwrap();

    let mut c = store("CREATE (:Drug {name: 'Pregabalin', kgC_prop: 'c'})");
    import_tenant_with_dedup(&mut c, &bytes[..], &["name"]).unwrap();
    let p = node_named(&c, "Pregabalin")[0];
    let records = unmerge::merge_records(&c, p);
    assert_eq!(records.len(), 1, "C records its own merge, not B's");
    assert!(records[0].properties_discarded.contains_key(MERGE_PROVENANCE_KEY));

    let report = unmerge::unmerge(&mut c, p).unwrap();
    let restored = NodeId::new(report.restored);
    assert_eq!(unmerge::merge_records(&c, restored).len(), 1, "B's record came back with the node");
    assert_eq!(prop(&c, p, MERGE_PROVENANCE_KEY), None);
}

#[test]
fn a_refused_import_leaves_no_record_behind() {
    let mut g = store(KG_B);
    let mut bytes = snapshot_of(KG_A);
    bytes.truncate(bytes.len() / 2);
    assert!(import_tenant_with_dedup(&mut g, &bytes[..], &["name"]).is_err());
    assert_eq!(count(&g, "MATCH (n) WHERE n._merged_from IS NOT NULL RETURN count(n)"), 0);
}

#[test]
fn merged_nodes_are_found_by_their_properties() {
    let (g, p) = merged();
    let mut by_name = samyama::graph::property::PropertyMap::new();
    by_name.insert("name".into(), PropertyValue::String("Pregabalin".into()));
    assert_eq!(unmerge::merged_nodes_matching(&g, &by_name), vec![p]);
    by_name.insert("name".into(), PropertyValue::String("Ibuprofen".into()));
    assert!(unmerge::merged_nodes_matching(&g, &by_name).is_empty(), "never merged");
}

//! Observability data → `.sgsnap` (INT-13, #1622).
//!
//! `samyama-observability` reads traces, metrics, Kubernetes objects and
//! alerts into one graph and writes it as Neo4j JSON lines; this converter
//! turns that into a snapshot. The test is here rather than in that crate so
//! its parsing tests do not have to build the engine.
//!
//! The check is that nothing changes on the way: every label and relationship
//! type has the count it had in the loader's graph, reading the file reports
//! nothing dropped, and the values the call graph and the topology carry
//! arrive with their types.

use std::collections::BTreeMap;
use std::path::Path;

use samyama::graph::{GraphStore, PropertyValue};
use samyama_convert::{convert, Options};
use samyama_observability::{export::write_neo4j_jsonl, load_dir};

fn shop() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../samyama-observability/tests/fixtures/shop")
}

#[test]
fn the_four_sources_convert_to_a_snapshot_with_their_counts_and_values() {
    let (graph, report) = load_dir(&shop());
    assert!(report.spans > 0 && report.samples > 0 && report.alerts > 0 && report.k8s_objects > 0);

    let dir = tempfile::tempdir().unwrap();
    let json = dir.path().join("shop.json");
    let written = write_neo4j_jsonl(&graph, std::fs::File::create(&json).unwrap()).unwrap();
    assert_eq!(written.non_finite_values, 0, "the fixture has no NaN");
    let snap = dir.path().join("shop.sgsnap");
    let conv = convert(&json, &snap, &Options::default()).unwrap();
    // Reading the loader's file loses nothing. Writing `.sgsnap` reports one
    // loss for any input: edges' creation times, which the format does not
    // hold. Here they would only be the time of the conversion.
    assert!(
        conv.input.dropped().is_empty(),
        "{:?}",
        conv.input.dropped()
    );
    let out: Vec<&str> = conv
        .output
        .dropped()
        .iter()
        .map(|d| d.what.as_str())
        .collect();
    assert_eq!(out, ["edge_creation_timestamps"]);
    assert_eq!(conv.input.node_count(), graph.nodes.len() as u64);
    assert_eq!(conv.input.edge_count(), graph.edges.len() as u64);

    let mut store = GraphStore::new();
    samyama::snapshot::import_tenant(&mut store, std::fs::File::open(&snap).unwrap()).unwrap();

    let mut want_labels: BTreeMap<String, usize> = BTreeMap::new();
    for n in graph.nodes.values() {
        *want_labels.entry(n.label.clone()).or_default() += 1;
    }
    let mut want_types: BTreeMap<String, usize> = BTreeMap::new();
    for e in &graph.edges {
        *want_types.entry(e.kind.clone()).or_default() += 1;
    }
    let mut labels: BTreeMap<String, usize> = BTreeMap::new();
    for n in store.all_nodes() {
        for l in &n.labels {
            *labels.entry(l.as_str().to_string()).or_default() += 1;
        }
    }
    let mut types: BTreeMap<String, usize> = BTreeMap::new();
    for e in store.all_edges() {
        *types.entry(e.edge_type.as_str().to_string()).or_default() += 1;
    }
    assert_eq!(labels, want_labels);
    assert_eq!(types, want_types);

    // The loader's key is on every node, so a query can name an entity the
    // way every source did.
    let key_of = |id| {
        store
            .node_materialized(id)
            .and_then(|n| n.properties.get("key").cloned())
    };
    let pod = store
        .all_nodes()
        .iter()
        .find(|n| key_of(n.id) == Some(PropertyValue::String("Pod/shop/cart-7d-x1".into())))
        .map(|n| n.id)
        .expect("the cart pod");

    // The call graph's aggregate, with its types. `get_edge` merges
    // column-stored properties into the edge.
    let calls: Vec<_> = store
        .all_edges()
        .into_iter()
        .filter(|e| e.edge_type.as_str() == "CALLS")
        .filter_map(|e| store.get_edge(e.id))
        .collect();
    assert_eq!(calls.len(), 1);
    let c = &calls[0];
    assert_eq!(c.properties.get("calls"), Some(&PropertyValue::Integer(2)));
    assert_eq!(c.properties.get("errors"), Some(&PropertyValue::Integer(1)));
    assert_eq!(
        c.properties.get("total_duration_ms"),
        Some(&PropertyValue::Float(820.0))
    );
    assert_eq!(
        key_of(c.target),
        Some(PropertyValue::String("Service/shop/cart".into()))
    );

    // The pod is one node, reached from the manifest, the traces, a sample
    // and an alert.
    let into_pod: BTreeMap<String, usize> = store
        .all_edges()
        .into_iter()
        .filter(|e| e.target == pod)
        .fold(BTreeMap::new(), |mut m, e| {
            *m.entry(e.edge_type.as_str().to_string()).or_default() += 1;
            m
        });
    for kind in ["SELECTS", "HAS_INSTANCE", "ABOUT", "FIRED_ON"] {
        assert_eq!(into_pod.get(kind), Some(&1), "{kind}: {into_pod:?}");
    }
}

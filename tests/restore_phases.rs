//! `import_tenant_profiled` (#1174): the same import as `import_tenant`, with
//! a clock around each phase.

use samyama::graph::{GraphStore, Label, PropertyMap, PropertyValue};
use samyama::query::QueryEngine;
use samyama::snapshot::{export_tenant, import_tenant, import_tenant_profiled, ImportPhases};

/// `nodes` people, each knowing the next few, with an index on `name`.
fn snapshot(nodes: usize) -> Vec<u8> {
    let mut store = GraphStore::new();
    let ids: Vec<_> = (0..nodes)
        .map(|i| {
            let mut p = PropertyMap::new();
            p.insert("name".into(), PropertyValue::String(format!("p{i}")));
            p.insert("age".into(), PropertyValue::Integer((i % 90) as i64));
            store.create_node_with_properties("default", vec![Label::new("Person")], p)
        })
        .collect();
    for i in 0..nodes {
        for k in 1..=3 {
            store.create_edge(ids[i], ids[(i * 7 + k) % nodes], "KNOWS").unwrap();
        }
    }
    QueryEngine::new().execute_mut("CREATE INDEX ON :Person(name)", &mut store, "default").unwrap();
    let mut buf = Vec::new();
    export_tenant(&store, &mut buf).unwrap();
    buf
}

fn count(store: &GraphStore, q: &str) -> i64 {
    let b = QueryEngine::new().execute(q, store).unwrap();
    samyama::snapshot::results::rows_json(&b)[0]["c"].as_i64().unwrap()
}

#[test]
fn the_profiled_import_restores_the_same_graph() {
    let file = snapshot(5_000);
    let mut plain = GraphStore::new();
    let stats = import_tenant(&mut plain, &file[..]).unwrap();
    let mut timed = GraphStore::new();
    let (timed_stats, _) = import_tenant_profiled(&mut timed, &file[..]).unwrap();
    assert_eq!((timed_stats.node_count, timed_stats.edge_count), (stats.node_count, stats.edge_count));
    assert_eq!((stats.node_count, stats.edge_count), (5_000, 15_000));
    for q in [
        "MATCH (n:Person) RETURN count(n) AS c",
        "MATCH ()-[r:KNOWS]->() RETURN count(r) AS c",
        "MATCH (n:Person {name: 'p4321'})-[:KNOWS]->(m) RETURN count(m) AS c",
        "MATCH (n:Person) WHERE n.age = 42 RETURN count(n) AS c",
    ] {
        assert_eq!(count(&timed, q), count(&plain, q), "{q}");
    }
    assert_eq!(
        timed.index_catalog().definitions,
        plain.index_catalog().definitions,
        "the declared index is rebuilt the same way"
    );
}

#[test]
fn the_phases_add_up_to_the_whole_import_and_each_was_timed() {
    let file = snapshot(20_000);
    let mut store = GraphStore::new();
    let (_, p) = import_tenant_profiled(&mut store, &file[..]).unwrap();
    let sum: std::time::Duration = p.named().iter().map(|(_, d)| *d).sum();
    // `other` is defined as the rest, so the named phases are the total.
    assert_eq!(sum, p.total, "{p:?}");
    for (name, d) in [("read_decompress", p.read_decompress), ("parse", p.parse),
                      ("nodes", p.nodes), ("edges", p.edges)] {
        assert!(d > std::time::Duration::ZERO, "{name} was not timed: {p:?}");
    }
    // Every phase is part of the whole; none is counted twice.
    let covered = p.read_decompress + p.parse + p.nodes + p.edges + p.finish_bulk_load + p.indexes;
    assert!(covered <= p.total, "{p:?}");
    let names: Vec<&str> = p.named().iter().map(|(n, _)| *n).collect();
    assert_eq!(names, ["read_decompress", "parse", "nodes", "edges", "finish_bulk_load", "indexes", "other"]);
}

#[test]
fn a_failed_profiled_import_leaves_the_store_as_it_was() {
    let mut file = snapshot(2_000);
    // Cut the stream in half: the gzip body ends early.
    file.truncate(file.len() / 2);
    let mut store = GraphStore::new();
    assert!(import_tenant_profiled(&mut store, &file[..]).is_err());
    assert_eq!(count(&store, "MATCH (n) RETURN count(n) AS c"), 0, "the import was undone");
}

#[test]
fn phases_start_at_zero() {
    assert_eq!(ImportPhases::default().total, std::time::Duration::ZERO);
}

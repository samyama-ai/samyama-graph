//! The engine built without the `rocksdb` feature (#1692): in-memory queries
//! and snapshots work, and a data directory is refused without being touched.
//!
//! Compiles to nothing in a default build. Run it as
//! `cargo test -p samyama --no-default-features --test without_rocksdb`.
//! Without `-p samyama` the examples crate is selected too, and its default
//! features turn RocksDB back on: 0 tests run.
#![cfg(not(feature = "rocksdb"))]

use samyama::graph::GraphStore;
use samyama::persistence::PersistenceManager;
use samyama::query::QueryEngine;

#[test]
fn a_data_directory_is_refused_by_name_and_nothing_is_created() {
    let parent = tempfile::tempdir().unwrap();
    let dir = parent.path().join("data");
    let Err(e) = PersistenceManager::new(&dir) else {
        panic!("a build without RocksDB opened a data directory");
    };
    assert!(e.to_string().contains("`rocksdb` feature"), "{e}");
    assert!(!dir.exists(), "a refused open left {} behind", dir.display());
}

#[test]
fn a_snapshot_loads_into_memory_and_answers_queries() {
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    engine
        .execute_mut(
            "UNWIND range(1, 50) AS i CREATE (:P {id: i})-[:K]->(:Q {id: i * 2})",
            &mut store,
            "default",
        )
        .unwrap();
    let mut file = Vec::new();
    samyama::snapshot::export_tenant(&store, &mut file).unwrap();

    let mut loaded = GraphStore::new();
    samyama::snapshot::import_tenant(&mut loaded, &file[..]).unwrap();
    let rows = engine
        .execute("MATCH (p:P {id: 21})-[:K]->(q:Q) RETURN q.id AS id", &loaded)
        .unwrap();
    assert_eq!(rows.records.len(), 1);
    assert_eq!(loaded.node_count(), 100);
    assert_eq!(loaded.edge_count(), 50);
}

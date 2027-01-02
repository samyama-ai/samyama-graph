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

/// std's clocks compile for a browser and panic when read there, so engine code
/// takes them from `src/clock.rs`. The server modules, and reading Parquet
/// (`lakehouse.rs`, #2101), never reach a browser.
#[test]
fn the_engine_reads_no_clock_a_browser_lacks() {
    const NATIVE_ONLY: [&str; 10] = [
        "clock.rs", "main.rs", "main_cov_tests.rs", "healthcheck.rs", "otel.rs",
        "http/", "protocol/", "raft/", "sharding/", "lakehouse.rs",
    ];
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let (mut dirs, mut found, mut read) = (vec![src.clone()], Vec::new(), 0);
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.strip_prefix(&src).unwrap().to_string_lossy().replace('\\', "/");
            if path.is_dir() {
                dirs.push(path);
            } else if name.ends_with(".rs") && !NATIVE_ONLY.iter().any(|n| name.starts_with(n)) {
                read += 1;
                for (i, line) in std::fs::read_to_string(&path).unwrap().lines().enumerate() {
                    // `std::time::Duration` is only a number, and is fine.
                    let native = ["Instant", "SystemTime"].iter().any(|c| {
                        line.contains(&format!("std::time::{c}"))
                            || (line.contains("use std::time::{") && line.contains(c))
                    });
                    if native {
                        found.push(format!("src/{name}:{}: {}", i + 1, line.trim()));
                    }
                }
            }
        }
    }
    assert!(read > 100, "scanned only {read} files");
    assert!(found.is_empty(), "use `crate::clock` instead:\n{}", found.join("\n"));
}

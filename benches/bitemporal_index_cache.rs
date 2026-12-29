//! What an `AS OF VALID` read costs right after a write (#2777).
//!
//! The bi-temporal interval index is built per label / edge type on first use
//! and cached. It used to be keyed on the store epoch, which every write moves,
//! so in a workload that alternates writes and temporal reads every read
//! rebuilt the whole partition: `O(E log E)` per query, whatever the write was.
//!
//! This alternates `ops` single-row writes with an `AS OF VALID` read over
//! `edges` temporal edges, for three kinds of write:
//!
//!   * **elsewhere**: a property on a node of an unrelated label;
//!   * **same type, other key**: a non-temporal property on one indexed edge;
//!   * **same type, temporal key**: `valid_to` on one indexed edge (a control:
//!     this one must rebuild, before and after).
//!
//! It reports the time per write+read pair and the index builds per pair.
//!
//!   cargo bench --bench bitemporal_index_cache
//!   cargo bench --bench bitemporal_index_cache -- --edges 50000 --ops 200

use std::time::Instant;

use samyama::graph::GraphStore;
use samyama::query::QueryEngine;

fn arg(name: &str, default: usize) -> usize {
    let args: Vec<String> = std::env::args().collect();
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let edges = arg("--edges", 20_000);
    let ops = arg("--ops", 200);
    let engine = QueryEngine::new();

    let mut store = GraphStore::new();
    let hubs: Vec<_> = (0..100).map(|_| store.create_node("P")).collect();
    let mut ids = Vec::with_capacity(edges);
    for i in 0..edges {
        let (a, b) = (hubs[i % hubs.len()], hubs[(i * 7 + 3) % hubs.len()]);
        let e = store.create_edge(a, b, "R").expect("edge");
        store.set_edge_property_sparse(e, "valid_from", (i % 1000) as i64);
        store.set_edge_property_sparse(e, "valid_to", (i % 1000 + 50) as i64);
        store.set_edge_property_sparse(e, "k", i as i64);
        ids.push(e);
    }
    engine
        .execute_mut("CREATE (:Other {x: 0})", &mut store, "default")
        .expect("other");
    let read = "MATCH ()-[r:R]->() AS OF VALID 500 RETURN count(r) AS c";
    let expected = engine.execute(read, &store).expect("warm").records.len();
    assert_eq!(expected, 1);

    println!("bitemporal_index_cache: edges={edges} ops={ops}");
    for (name, write) in [
        ("elsewhere", "MATCH (o:Other) SET o.x = $i"),
        (
            "same type, other key",
            "MATCH ()-[r:R {k: 7}]->() SET r.note = $i",
        ),
        (
            "same type, temporal key",
            "MATCH ()-[r:R {k: 7}]->() SET r.valid_to = 60 + $i % 5",
        ),
    ] {
        engine.execute(read, &store).expect("warm");
        let builds0 = store.bitemporal.index_builds();
        let t0 = Instant::now();
        for i in 0..ops {
            let q = write.replace("$i", &i.to_string());
            engine
                .execute_mut(&q, &mut store, "default")
                .expect("write");
            engine.execute(read, &store).expect("read");
        }
        let per = t0.elapsed().as_secs_f64() * 1e6 / ops as f64;
        let builds = (store.bitemporal.index_builds() - builds0) as f64 / ops as f64;
        println!("  {name:<26} {per:>10.1} us per write+read   {builds:.2} index builds per pair");
    }
}

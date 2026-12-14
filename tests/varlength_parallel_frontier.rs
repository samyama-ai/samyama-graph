//! A wide variable-length BFS level reads its neighbours across the rayon
//! pool, and must answer exactly what the serial walk answers (#479, PERF-06).
//!
//! "Exactly" means the same rows **in the same order**, not the same set. The
//! BFS records the first node to discover each neighbour as its parent, and
//! that parent is the route a path variable reports and the edges a later
//! segment of the clause may not retake. A parallel level that let whichever
//! thread finished first claim a node would return the same set of endpoints
//! with different paths, and differently from run to run.
//!
//! Every query below runs four ways and all four must agree with the serial
//! path on a one-thread pool:
//!
//! * serial, one thread;
//! * parallel forced on every level, one thread;
//! * parallel forced on every level, four threads;
//! * parallel from a frontier of two, four threads.
//!
//! The parallel runs also have to show that the parallel path actually ran:
//! a comparison between two runs of the serial path proves nothing. Nothing
//! here times anything; whether the parallel path is faster is a question for
//! `benches/traversal_parallelism.rs`, not for a test.

use samyama::graph::{GraphStore, NodeId};
use samyama::query::executor::operator::{varlen_parallel_levels, with_varlen_parallel_frontier};
use samyama::query::executor::{MutQueryExecutor, QueryExecutor};
use samyama::query::parser::parse_query;

fn write(store: &mut GraphStore, cypher: &str) {
    let q = parse_query(cypher).expect("query should parse");
    MutQueryExecutor::new(store, "default".to_string())
        .execute(&q)
        .expect("query should run");
}

/// Rows rendered as sorted `key=value` strings, **in result order**.
fn rows(store: &GraphStore, cypher: &str) -> Vec<String> {
    let q = parse_query(cypher).expect("query should parse");
    let batch = QueryExecutor::new(store)
        .execute(&q)
        .unwrap_or_else(|e| panic!("query should run: {cypher}: {e:?}"));
    batch
        .records
        .iter()
        .map(|r| {
            let mut cells: Vec<String> = r
                .bindings()
                .iter()
                .map(|(k, v)| format!("{k}={v:?}"))
                .collect();
            cells.sort();
            cells.join(",")
        })
        .collect()
}

/// A graph with many routes to most nodes, so the first discoverer of a node
/// is a real choice: 400 `:N` nodes, four `:R` edges out of each to
/// pseudo-random targets, a sprinkling of `:S` edges, a `w` property on the
/// `:R` edges, one pinned target and a hub linking to a subset.
fn fixture() -> GraphStore {
    const N: u64 = 400;
    let mut store = GraphStore::new();
    let mut ids: Vec<NodeId> = Vec::new();
    for k in 0..N {
        let id = store.create_node("N");
        store
            .set_node_property("default", id, "k", k as i64)
            .expect("set k");
        if k == 397 {
            store
                .set_node_property("default", id, "key", "TARGET")
                .expect("set key");
        }
        ids.push(id);
    }
    // A fixed linear congruential sequence: the same graph every run.
    let mut x: u64 = 0x2545_F491_4F6C_DD1D;
    let mut step = || {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        x >> 33
    };
    for (i, &from) in ids.iter().enumerate() {
        for j in 0..4 {
            let to = ids[(step() % N) as usize];
            let e = store.create_edge(from, to, "R").expect("edge R");
            store
                .set_edge_property(e, "w", ((i + j) % 3) as i64)
                .expect("set w");
        }
        if i % 5 == 0 {
            let to = ids[(step() % N) as usize];
            store.create_edge(from, to, "S").expect("edge S");
        }
    }
    let hub = store.create_node("H");
    for &n in ids.iter().step_by(7) {
        store.create_edge(hub, n, "LINK").expect("edge LINK");
    }
    write(&mut store, "CREATE INDEX ON :N(key)");
    write(&mut store, "CREATE INDEX ON :N(k)");
    store
}

const QUERIES: &[&str] = &[
    // The first-reach BFS from one anchor, out and in both directions.
    "MATCH (a:N {k: 0})-[:R*1..4]->(b) RETURN DISTINCT b.k AS k",
    "MATCH (a:N {k: 0})-[:R*1..3]-(b) RETURN DISTINCT b.k AS k",
    // From every node: many BFSs, output order compared as well as content.
    "MATCH (a:N)-[:R*1..2]->(b) RETURN DISTINCT a.k AS a, b.k AS b",
    // The route matters here: the path is built from the parent map.
    "MATCH p = (a:N {k: 3})-[:R*1..3]->(b) RETURN DISTINCT b.k AS k, [n IN nodes(p) | n.k] AS route",
    "MATCH (a:N {k: 5})-[r:R*1..3]->(b) RETURN DISTINCT b.k AS k, [e IN r | id(e)] AS rels",
    // An inline relationship property applies to every hop.
    "MATCH (a:N {k: 0})-[:R* {w: 1}]->(b) RETURN DISTINCT b.k AS k",
    // No type filter: the walk reads the adjacency, not a type index.
    "MATCH (a:N {k: 0})-[*1..3]->(b) RETURN DISTINCT b.k AS k",
    // A zero lower bound.
    "MATCH (a:N {k: 11})-[:R*0..3]->(b) RETURN DISTINCT b.k AS k",
    // A second segment of the clause may not retake the first's edge.
    "MATCH (a:N {k: 0})-[:R]->(m)-[:R*1..3]->(b) RETURN DISTINCT m.k AS m, b.k AS b",
    // The IC6 shape: a target pinned to one node, walked toward from each
    // candidate, answered by one reversed BFS.
    "MATCH (h:H)-[:LINK]->(n:N)-[:R*1..3]->(p:N {key: 'TARGET'}) RETURN DISTINCT n.k AS k",
    // Counted, so a lost or duplicated row changes the number.
    "MATCH (a:N {k: 0})-[:R*1..5]->(b) RETURN count(DISTINCT b) AS c",
];

/// Run every query on a pool of `threads` with the threshold `threshold`
/// (`None` is the serial path), returning the rows and how many levels went
/// parallel.
fn run(store: &GraphStore, threads: usize, threshold: Option<usize>) -> (Vec<Vec<String>>, u64) {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .expect("pool");
    // Inside `install`: the override and the counter are per thread, and the
    // query is driven from the pool's thread.
    pool.install(|| {
        with_varlen_parallel_frontier(threshold, || {
            let before = varlen_parallel_levels();
            let out = QUERIES.iter().map(|q| rows(store, q)).collect();
            (out, varlen_parallel_levels() - before)
        })
    })
}

#[test]
fn parallel_levels_return_the_serial_rows_in_the_serial_order() {
    let store = fixture();
    let (serial, serial_levels) = run(&store, 1, None);
    assert_eq!(serial_levels, 0, "the serial path ran a parallel level");
    for (i, q) in QUERIES.iter().enumerate() {
        assert!(
            !serial[i].is_empty(),
            "query matched nothing, so compares nothing: {q}"
        );
    }

    for (threads, threshold) in [(1, Some(0)), (4, Some(0)), (4, Some(2))] {
        let (parallel, levels) = run(&store, threads, threshold);
        assert!(
            levels > 0,
            "{threads} threads, threshold {threshold:?}: no level went parallel, \
             so this compared the serial path with itself"
        );
        for (i, q) in QUERIES.iter().enumerate() {
            assert_eq!(
                parallel[i], serial[i],
                "{threads} threads, threshold {threshold:?} differs from serial: {q}"
            );
        }
    }
}

#[test]
fn the_parallel_path_is_stable_across_repeated_runs() {
    // Scheduling varies between runs on a multi-thread pool; the answer may
    // not.
    let store = fixture();
    let (first, _) = run(&store, 4, Some(0));
    for _ in 0..5 {
        assert_eq!(run(&store, 4, Some(0)).0, first);
    }
}

#[test]
fn a_narrow_frontier_stays_serial_at_the_default_threshold() {
    // PERF-04: a point read must not pay for dispatch. A chain has a frontier
    // of one at every level, far under any sensible threshold.
    let mut store = GraphStore::new();
    let mut prev = store.create_node("C");
    store
        .set_node_property("default", prev, "k", 0i64)
        .expect("set k");
    for k in 1..50i64 {
        let n = store.create_node("C");
        store
            .set_node_property("default", n, "k", k)
            .expect("set k");
        store.create_edge(prev, n, "NEXT").expect("edge");
        prev = n;
    }
    let q = "MATCH (a:C {k: 0})-[:NEXT*1..10]->(b) RETURN b.k AS k";
    let threshold = Some(samyama::query::executor::operator::VARLEN_PARALLEL_FRONTIER);
    let before = varlen_parallel_levels();
    let got = with_varlen_parallel_frontier(threshold, || rows(&store, q));
    assert_eq!(
        varlen_parallel_levels(),
        before,
        "a frontier of one went parallel"
    );
    assert_eq!(got.len(), 10);
    assert_eq!(got, with_varlen_parallel_frontier(None, || rows(&store, q)));
}

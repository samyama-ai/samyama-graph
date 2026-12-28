//! A variable-length expand walks many sources at once, and must answer exactly
//! what walking them one by one answers (HW-13, #1690).
//!
//! "Exactly" means the same rows in the same order and the same errors. (That
//! notifications survive too is a unit test beside the operator, which is where
//! they can be read.) Nothing here times anything: whether it is faster is for
//! `benches/traversal_parallelism.rs`.

use samyama::graph::{GraphStore, NodeId};
use samyama::query::executor::operator::{varlen_source_morsels, with_varlen_sources, VarlenSources};
use samyama::query::executor::{MutQueryExecutor, QueryExecutor};
use samyama::query::parser::parse_query;

const N: u64 = 600;

/// Many routes to most nodes, so which route is found first is a real choice.
fn fixture() -> GraphStore {
    let mut store = GraphStore::new();
    let ids: Vec<NodeId> = (0..N)
        .map(|k| {
            let id = store.create_node(if k % 3 == 0 { "M" } else { "N" });
            store.set_node_property("default", id, "k", k as i64).expect("set k");
            id
        })
        .collect();
    let mut x = 7u64;
    for (k, &from) in ids.iter().enumerate() {
        for _ in 0..3 {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            store.create_edge(from, ids[((x >> 33) % N) as usize], "R").expect("edge");
        }
        store.create_edge(from, ids[(k + 1) % N as usize], "S").expect("edge");
    }
    store
}

fn answer(store: &GraphStore, cypher: &str) -> Result<Vec<String>, String> {
    let q = parse_query(cypher).expect("query should parse");
    match QueryExecutor::new(store).execute(&q) {
        Ok(batch) => Ok(batch.records.iter().map(|r| format!("{:?}", r.bindings())).collect()),
        Err(e) => Err(e.to_string()),
    }
}

fn on_threads<R: Send>(n: usize, f: impl FnOnce() -> R + Send) -> R {
    rayon::ThreadPoolBuilder::new().num_threads(n).build().expect("pool").install(f)
}

const QUERIES: &[&str] = &[
    "MATCH (a:M)-[:R*1..3]->(b) RETURN a.k, b.k",
    "MATCH p=(a:M)-[:R*1..2]->(b:N) RETURN p",
    "MATCH (a)-[:S*0..4]->(b) RETURN a.k, b.k",
    "MATCH (a:M)-[r:R*2..2]->(b) RETURN a.k, r, b.k",
    "MATCH (a:M)-[*1..2]-(b:N) RETURN a.k, b.k",
    "MATCH (a:M)<-[:R|S*1..2]-(b) RETURN a.k, b.k",
    "MATCH (a:M)-[:S]->(b)-[:S*1..2]-(c) RETURN a.k, b.k, c.k",
    "MATCH p = ANY SHORTEST (a:M)-[:R*1..3]->(b) RETURN p",
    "MATCH p = ALL SHORTEST (a:M)-[:R*1..3]->(b) RETURN p",
    "MATCH p = ACYCLIC (a:M)-[:R*1..3]->(b) RETURN p",
    "MATCH (a)-[:R*1..3]->(a) RETURN a.k",
    "MATCH (a) OPTIONAL MATCH (a)-[:R*1..2]->(b:M) RETURN a.k, b.k",
    "MATCH (a:M) WHERE EXISTS { MATCH (a)-[:R*1..2]->(:M) } RETURN a.k",
    "MATCH (a:M)-[:R*1..3]->(b) RETURN a.k, b.k LIMIT 7",
    "MATCH (a:M)-[:R*1..3]->(b) RETURN DISTINCT b.k LIMIT 50",
    "MATCH (a)-[:R*1..3]->(b) RETURN count(b), sum(b.k)",
];

#[test]
fn every_way_of_dividing_the_sources_answers_the_same_rows_in_order() {
    let store = fixture();
    for q in QUERIES {
        let serial = with_varlen_sources(VarlenSources::Serial, || answer(&store, q));
        assert!(serial.as_ref().is_ok_and(|r| !r.is_empty()), "{q} should answer rows: {serial:?}");
        for threads in [1, 4] {
            for mode in [VarlenSources::Auto, VarlenSources::Every(1), VarlenSources::Every(7), VarlenSources::Every(10_000)] {
                let got = on_threads(threads, || with_varlen_sources(mode, || answer(&store, q)));
                assert!(got == serial, "{q} differs from serial under {mode:?} on {threads} threads");
            }
        }
    }
}

/// Without this the test above could be comparing serial with serial.
#[test]
fn many_sources_do_take_the_parallel_path_and_few_do_not() {
    let store = fixture();
    let morsels = |mode, q| {
        on_threads(4, || {
            with_varlen_sources(mode, || {
                let before = varlen_source_morsels();
                answer(&store, q).expect("answers");
                varlen_source_morsels() - before
            })
        })
    };
    let all = "MATCH (a)-[:R*1..3]->(b) RETURN count(b)";
    assert!(morsels(VarlenSources::Auto, all) > 0);
    assert_eq!(morsels(VarlenSources::Serial, all), 0);
    assert_eq!(morsels(VarlenSources::Every(8), all), N.div_ceil(8));
    // It stops at its first row, so nothing past it may be walked.
    assert_eq!(morsels(VarlenSources::Auto, "MATCH (a)-[:S*1..2]->(b) RETURN b.k LIMIT 1"), 0);
}

/// Rows created for one source must be visible to the walk of the next, so a
/// writing query may not walk ahead.
#[test]
fn a_query_that_writes_walks_one_source_at_a_time() {
    let run = |mode| {
        on_threads(4, || {
            with_varlen_sources(mode, || {
                let mut store = fixture();
                let before = varlen_source_morsels();
                let q = parse_query("MATCH (a:M)-[:S*1..2]->(b) SET b.k = b.k + a.k").expect("parse");
                MutQueryExecutor::new(&mut store, "default".to_string()).execute(&q).expect("runs");
                (answer(&store, "MATCH (n) RETURN n.k"), varlen_source_morsels() - before)
            })
        })
    };
    let (serial, _) = run(VarlenSources::Serial);
    let (forced, morsels) = run(VarlenSources::Every(64));
    assert_eq!(morsels, 0);
    assert_eq!(serial, forced);
}

/// One source has more trails than a pattern may produce. The query fails with
/// the same error, and one that stops before that source still answers.
#[test]
fn a_failing_source_fails_in_its_place() {
    let mut store = GraphStore::new();
    for k in 0..40i64 {
        let (a, b) = (store.create_node("A"), store.create_node("B"));
        store.set_node_property("default", a, "k", k).expect("set");
        store.create_edge(a, b, "E").expect("edge");
        if k == 20 {
            // 101 * 100 * 99 trails and more, through parallel edges and back.
            for _ in 0..100 {
                store.create_edge(a, b, "E").expect("edge");
            }
        }
    }
    let q = "MATCH (a:A)-[:E*1..4]-(b) RETURN a.k";
    let early = "MATCH (a:A)-[:E*1..4]-(b) RETURN a.k LIMIT 5";
    let serial = with_varlen_sources(VarlenSources::Serial, || (answer(&store, q), answer(&store, early)));
    assert!(serial.0.as_ref().is_err_and(|e| e.contains("paths")), "{:?}", serial.0.map(|r| r.len()));
    assert_eq!(serial.1.as_ref().map(Vec::len), Ok(5));
    let forced = on_threads(4, || {
        with_varlen_sources(VarlenSources::Every(64), || (answer(&store, q), answer(&store, early)))
    });
    assert!(serial == forced, "the error or the rows before it moved");
}

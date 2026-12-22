//! How fast the teleprompter picks examples (#2131 part 2).
//!
//! The issue asks for `< 5 ms` p95. This measures `select_demos` over growing
//! numbers of judged runs, two ways, with the calibration line first (#529).
//! Release only, quiet host.
//!
//! - **warm**: no write since the last selection, so the prepared runs are
//!   kept (`DemoPool::of`) and only the scoring is paid;
//! - **cold**: a write before every selection -- an agent loop, where each
//!   answered question writes telemetry -- so the agent memory is scanned
//!   and prepared again each time.
//!
//! `cargo bench --bench teleprompter_select_benchmark -- [--sizes 1000,10000,50000]`

use std::time::Instant;

use samyama::agent::memory_labels::{AGENT_QUESTION, AGENT_TOOL};
use samyama::agent::optimizer::{judged_runs, select_demos, DemoPool, SelectQuery};
use samyama::graph::{GraphStore, Label, PropertyMap, PropertyValue};

#[path = "common/bench_setup.rs"]
mod bench_setup;

const WORDS: [&str; 16] = [
    "doctors",
    "treat",
    "diabetes",
    "papers",
    "about",
    "invoices",
    "march",
    "weather",
    "delhi",
    "which",
    "list",
    "patients",
    "drugs",
    "trials",
    "cancer",
    "hospitals",
];
const TOOLS: [&str; 5] = [
    "graph_query",
    "vector_search",
    "lookup",
    "hybrid_search",
    "algorithm",
];

/// `n` judged, attested runs of two calls each, written as the executor and
/// `record_outcome` would.
fn telemetry(n: usize) -> GraphStore {
    let mut s = GraphStore::new();
    let tools: Vec<_> = TOOLS
        .iter()
        .map(|t| {
            let mut p = PropertyMap::new();
            p.insert("tid".into(), PropertyValue::String(t.to_string()));
            s.create_node_with_properties("default", vec![Label::new(AGENT_TOOL)], p)
        })
        .collect();
    for i in 0..n {
        let text: Vec<&str> = (0..6)
            .map(|k| WORDS[(i * 7 + k * 5) % WORDS.len()])
            .collect();
        let mut p = PropertyMap::new();
        p.insert("qid".into(), PropertyValue::String(format!("q{i}")));
        p.insert("text".into(), PropertyValue::String(text.join(" ")));
        let q = s.create_node_with_properties("default", vec![Label::new(AGENT_QUESTION)], p);
        for slot in 0..2 {
            let mut e = PropertyMap::new();
            e.insert("slot".into(), PropertyValue::Integer(slot));
            e.insert("trace_id".into(), PropertyValue::String(format!("t{i}")));
            e.insert(
                "token_cost".into(),
                PropertyValue::Integer(((i * 13) % 500) as i64),
            );
            e.insert(
                "reward".into(),
                PropertyValue::Float(0.6 + ((i % 5) as f64) * 0.1),
            );
            e.insert("used".into(), PropertyValue::Boolean(true));
            e.insert("attested".into(), PropertyValue::Boolean(i % 3 != 0));
            let t = tools[(i + slot as usize) % tools.len()];
            s.create_edge_with_properties(q, t, "USED_TOOL", e).unwrap();
        }
    }
    s
}

fn main() {
    bench_setup::init();
    let args: Vec<String> = std::env::args().collect();
    let sizes: Vec<usize> = args
        .iter()
        .position(|a| a == "--sizes")
        .and_then(|i| args.get(i + 1))
        .map_or("1000,10000,50000".into(), |s| s.clone())
        .split(',')
        .map(|s| s.trim().parse().expect("--sizes takes numbers"))
        .collect();
    let calibration = bench_setup::report_calibration();
    println!(
        "| judged runs | warm p50 ms | warm p95 ms | warm p99 ms | cold p50 ms | cold p95 ms | cold p99 ms | scan ms | prepare ms |\n\
         |---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    );
    for n in sizes {
        let store = telemetry(n);
        let q = SelectQuery {
            text: "which doctors treat diabetes in delhi".into(),
            tools_in_scope: TOOLS.iter().map(|t| t.to_string()).collect(),
            k: 5,
            ..SelectQuery::default()
        };
        let time = |cold: bool| {
            let mut v: Vec<f64> = (0..100)
                .map(|_| {
                    if cold {
                        // Any write moves the epoch; this one changes no data.
                        store.bump_epoch();
                    }
                    let t = Instant::now();
                    std::hint::black_box(select_demos(&store, &q).unwrap());
                    t.elapsed().as_secs_f64() * 1000.0
                })
                .collect();
            v.sort_by(f64::total_cmp);
            let p = |x: f64| v[((v.len() - 1) as f64 * x).round() as usize];
            (p(0.5), p(0.95), p(0.99))
        };
        select_demos(&store, &q).unwrap(); // prepare once before the warm run
        let (w50, w95, w99) = time(false);
        let (c50, c95, c99) = time(true);
        // Where a cold selection's time goes: reading the runs from the
        // graph, then splitting their questions into words (median of 10).
        let median = |f: &dyn Fn() -> f64| {
            let mut v: Vec<f64> = (0..10).map(|_| f()).collect();
            v.sort_by(f64::total_cmp);
            v[5]
        };
        let scan = median(&|| {
            let t = Instant::now();
            std::hint::black_box(judged_runs(&store));
            t.elapsed().as_secs_f64() * 1000.0
        });
        let runs = judged_runs(&store);
        let prepare = median(&|| {
            let r = runs.clone();
            let t = Instant::now();
            std::hint::black_box(DemoPool::new(r));
            t.elapsed().as_secs_f64() * 1000.0
        });
        println!("| {n} | {w50:.3} | {w95:.3} | {w99:.3} | {c50:.3} | {c95:.3} | {c99:.3} | {scan:.2} | {prepare:.2} |");
    }
    bench_setup::report_drift(calibration);
}

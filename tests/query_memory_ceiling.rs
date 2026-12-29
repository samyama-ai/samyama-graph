//! Regression tests for #2276: per-query memory budget and server-wide
//! in-flight concurrent query memory ceiling, measured with the counting
//! allocator (`PeakAlloc`) from #2271.
//!
//! 1. A query exceeding its per-query byte budget is refused while building its
//!    intermediate with `Samyama.ClientError.Statement.MemoryBudgetExceeded`,
//!    peaks far below its unbounded peak, and retains 0 leaked bytes.
//! 2. With a server-wide in-flight memory cap set (`with_in_flight_memory_cap`),
//!    8 concurrent full sorts stay within the cap plus the one result a caller
//!    may still hold, as measured by `PeakAlloc`; all 8 queries complete
//!    accurately, and a single query that alone exceeds the cap is refused
//!    without deadlocking.

#[path = "../benches/common/peak_alloc.rs"]
mod peak_alloc;

use std::sync::{Barrier, Mutex};

use peak_alloc::{measure, Cost};
use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::{error_code, BoundParams, QueryEngine};

static SERIAL: Mutex<()> = Mutex::new(());

const NODES: usize = 25_000;
const RETAINED_TOLERANCE: isize = 16 * 1024;
/// How many times the uncapped control may run before it counts as a failure.
const MAX_ROUNDS: usize = 50;

fn build_graph(nodes: usize) -> GraphStore {
    let mut g = GraphStore::new();
    let ids: Vec<_> = (0..nodes)
        .map(|i| {
            let id = g.create_node("P");
            g.set_node_property("default", id, "i", PropertyValue::Integer(i as i64))
                .unwrap();
            g.set_node_property(
                "default",
                id,
                "name",
                PropertyValue::String(format!("person_node_{i:06}")),
            )
            .unwrap();
            id
        })
        .collect();
    for k in 1..=3 {
        for i in 0..nodes {
            g.create_edge(ids[i], ids[(i * k + 1) % nodes], "R")
                .unwrap();
        }
    }
    g
}

fn run(e: &QueryEngine, g: &GraphStore, q: &str) -> (Cost, Result<usize, ()>) {
    measure(|| e.execute_with_params(q, g, &BoundParams::new()))
}

/// Run `q` on eight threads at once; every one must return all the rows.
/// Returns the combined peak and what was still held afterwards, in bytes.
fn eight_sorts(e: &QueryEngine, g: &GraphStore, q: &str) -> (isize, isize) {
    let before = peak_alloc::live();
    peak_alloc::reset_peak();
    let barrier = Barrier::new(8);
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                barrier.wait();
                let batch = e
                    .execute_with_params(q, g, &BoundParams::new())
                    .expect("a concurrent sort should wait for room and succeed");
                assert_eq!(batch.len(), NODES);
            });
        }
    });
    (peak_alloc::peak() - before, peak_alloc::live() - before)
}

#[test]
fn query_past_its_per_query_memory_budget_is_refused_with_client_error_before_growing() {
    let _guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let g = build_graph(NODES);
    let unbounded = QueryEngine::new();

    for q in [
        "MATCH (a:P) RETURN a.name AS n ORDER BY n DESC",
        "MATCH (a:P)-[:R]->(b) RETURN a.i AS a, collect(b.name) AS bs",
        "MATCH (a:P)-[:R]->(b) RETURN a.name AS a, b.name AS b",
    ] {
        // Warm parse cache
        let _ = run(&unbounded, &g, q);
        let (free_cost, free_rows) = run(&unbounded, &g, q);
        assert!(free_rows.is_ok_and(|n| n > 0), "{q}: {free_rows:?}");
        assert!(free_cost.peak_bytes > 2 * 1024 * 1024, "{q}: {free_cost:?}");

        let budget = (free_cost.peak_bytes as usize) / 3;
        let budgeted = QueryEngine::new().with_memory_budget(budget);
        let _ = budgeted.execute_with_params(q, &g, &BoundParams::new());

        let err = budgeted
            .execute_with_params(q, &g, &BoundParams::new())
            .expect_err("query past budget must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains(error_code::MEMORY_BUDGET_EXCEEDED),
            "{q}: expected {}, got: {msg}",
            error_code::MEMORY_BUDGET_EXCEEDED
        );

        let (cut_cost, cut_out) = run(&budgeted, &g, q);
        assert!(cut_out.is_err(), "{q}");
        let ratio = cut_cost.peak_bytes as f64 / free_cost.peak_bytes as f64;
        assert!(
            ratio < 0.65,
            "{q}: refused query still peaked at {} bytes ({ratio:.2}x unbounded {} bytes)",
            cut_cost.peak_bytes,
            free_cost.peak_bytes
        );
        assert!(
            cut_cost.retained_bytes <= RETAINED_TOLERANCE,
            "{q}: refused query retained {} bytes",
            cut_cost.retained_bytes
        );
    }
}

#[test]
fn server_wide_in_flight_cap_bounds_combined_peak_of_eight_concurrent_sorts() {
    let _guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let g = build_graph(NODES);
    let q = "MATCH (a:P) RETURN a.name AS n ORDER BY n DESC";

    let baseline = QueryEngine::new();
    let _ = run(&baseline, &g, q);
    let (single, rows) = run(&baseline, &g, q);
    assert_eq!(rows, Ok(NODES));
    assert!(single.peak_bytes > 2 * 1024 * 1024, "{single:?}");

    // What a caller holds once the query has returned. The reservation ends with
    // the query, so the cap does not count it (docs/QUERY-MEMORY.md).
    let before = peak_alloc::live();
    let batch = baseline
        .execute_with_params(q, &g, &BoundParams::new())
        .unwrap();
    let result_bytes = peak_alloc::live() - before;
    drop(batch);

    let cap = (single.peak_bytes as usize) * 3;
    // The cap keeps 15% free for results not yet dropped. A caller the scheduler
    // pauses at that moment can need more, so allow for one whole result. That is
    // about 1.2x the cap; without a cap the same sorts reach more than 2x.
    let limit = cap as isize + result_bytes;

    // The control: without a cap, eight sorts together do pass the limit. How far
    // they overlap is up to the scheduler, and on a small or busy machine one
    // round can fall short, so repeat until a round passes it.
    let mut uncapped_peaks = Vec::new();
    while uncapped_peaks.iter().all(|&p| p <= limit) {
        assert!(
            uncapped_peaks.len() < MAX_ROUNDS,
            "no uncapped round passed the limit ({limit} bytes): {uncapped_peaks:?}"
        );
        uncapped_peaks.push(eight_sorts(&baseline, &g, q).0);
    }

    let capped = QueryEngine::new().with_in_flight_memory_cap(cap);
    // Warm AST cache on `capped` before measuring peak execution bytes
    let warm = capped
        .execute_with_params("RETURN 1", &g, &BoundParams::new())
        .unwrap();
    drop(warm);

    // At least as many rounds as the control needed, so that a round in which
    // the sorts barely overlapped is not the only evidence that the cap holds.
    for round in 0..uncapped_peaks.len().max(3) {
        let (capped_peak, retained) = eight_sorts(&capped, &g, q);
        assert!(
            capped_peak <= limit,
            "round {round}: combined k=8 peak ({capped_peak} bytes) exceeded {limit} bytes \
             (cap {cap} + one result {result_bytes}); single={}, uncapped={uncapped_peaks:?}",
            single.peak_bytes
        );
        assert!(
            retained <= RETAINED_TOLERANCE,
            "round {round}: 8 concurrent sorts retained {retained} bytes"
        );
    }

    // A single query whose own footprint exceeds the server-wide cap must be
    // refused immediately with MEMORY_BUDGET_EXCEEDED rather than deadlocking.
    let too_small_cap = (single.peak_bytes as usize) / 2;
    let tight_pool = QueryEngine::new().with_in_flight_memory_cap(too_small_cap);
    let err = tight_pool
        .execute_with_params(q, &g, &BoundParams::new())
        .expect_err("single query larger than server cap must be refused");
    assert!(
        err.to_string().contains(error_code::MEMORY_BUDGET_EXCEEDED),
        "expected {}, got: {err}",
        error_code::MEMORY_BUDGET_EXCEEDED
    );
}

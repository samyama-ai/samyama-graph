//! Regression tests for #2276: per-query memory budget and server-wide
//! in-flight concurrent query memory ceiling, measured with the counting
//! allocator (`PeakAlloc`) from #2271.
//!
//! 1. A query exceeding its per-query byte budget is refused while building its
//!    intermediate with `Samyama.ClientError.Statement.MemoryBudgetExceeded`,
//!    peaks far below its unbounded peak, and retains 0 leaked bytes.
//! 2. With a server-wide in-flight memory cap set (`with_in_flight_memory_cap`),
//!    8 concurrent full sorts stay strictly under the cap as measured by
//!    `PeakAlloc`, all 8 queries complete accurately, and a single query that
//!    alone exceeds the cap is refused without deadlocking.

#[path = "../benches/common/peak_alloc.rs"]
mod peak_alloc;

use std::sync::{Barrier, Mutex};

use peak_alloc::{measure, Cost};
use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::{error_code, BoundParams, QueryEngine};

static SERIAL: Mutex<()> = Mutex::new(());

const NODES: usize = 25_000;
const RETAINED_TOLERANCE: isize = 16 * 1024;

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

    // Verify 8 uncapped concurrent sorts exceed 4x a single sort's peak
    let before_uncapped = peak_alloc::live();
    peak_alloc::reset_peak();
    let barrier_uncapped = Barrier::new(8);
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                barrier_uncapped.wait();
                let res = baseline.execute_with_params(q, &g, &BoundParams::new()).unwrap();
                assert_eq!(res.len(), NODES);
            });
        }
    });
    let uncapped_peak = peak_alloc::peak() - before_uncapped;
    assert!(
        uncapped_peak > single.peak_bytes * 4,
        "uncapped k=8 peak ({uncapped_peak}) should be > 4x single ({})",
        single.peak_bytes
    );

    // Now enforce a server-wide cap of 3x one query's peak (~37% of the 8-thread uncapped peak).
    let cap = (single.peak_bytes as usize) * 3;
    let capped = QueryEngine::new().with_in_flight_memory_cap(cap);
    // Warm AST cache on `capped` before measuring peak execution bytes
    let warm = capped.execute_with_params("RETURN 1", &g, &BoundParams::new()).unwrap();
    drop(warm);

    let before_capped = peak_alloc::live();
    peak_alloc::reset_peak();
    let barrier_capped = Barrier::new(8);
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                barrier_capped.wait();
                let batch = capped
                    .execute_with_params(q, &g, &BoundParams::new())
                    .expect("concurrent sort under server-wide cap should queue and succeed");
                assert_eq!(batch.len(), NODES);
            });
        }
    });
    let capped_peak = peak_alloc::peak() - before_capped;
    let retained = peak_alloc::live() - before_capped;

    assert!(
        (capped_peak as usize) <= cap,
        "combined k=8 peak ({capped_peak} bytes) exceeded server-wide cap ({cap} bytes); single={}",
        single.peak_bytes
    );
    assert!(
        retained <= RETAINED_TOLERANCE,
        "8 concurrent sorts retained {retained} bytes"
    );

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

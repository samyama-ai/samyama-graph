//! What the vectorized kernels save a whole query (HW-12, #1688): a scan's
//! filter, and an ungrouped aggregate over it, from columns against row by row.
//!
//! `simd_column_kernels` times the kernels on their own; this times
//! `MATCH ... WHERE ... RETURN`, parsing aside. Both sides run **interleaved in
//! one process**, switched by `SAMYAMA_COLUMN_KERNELS` (#529), and the figure
//! is the fastest run of each.
//!
//!   cargo bench --bench scan_column_kernels
//!   cargo bench --bench scan_column_kernels -- --rows 2000000
//!   cargo bench --bench scan_column_kernels -- --check   # filters at least 2x, none slower

use std::time::Instant;

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::executor::QueryExecutor;
use samyama::query::parser::parse_query;

#[path = "common/bench_setup.rs"]
mod bench_setup;

fn fixture(rows: usize) -> GraphStore {
    let mut store = GraphStore::new();
    for i in 0..rows {
        let id = store.create_node("P");
        let r = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40;
        let mut set = |key: &str, v| store.set_node_property("default", id, key, v).unwrap();
        set("v", PropertyValue::Integer((r % 1000) as i64));
        set("f", PropertyValue::Float((r % 10_000) as f64 * 0.01));
        set("city", PropertyValue::String(["a", "b", "c", "d"][i % 4].into()));
    }
    store
}

fn main() {
    bench_setup::init();
    let calibration = bench_setup::report_calibration();
    let args: Vec<String> = std::env::args().collect();
    let arg = |flag: &str| {
        let at = args.iter().position(|a| a == flag)?;
        args.get(at + 1)?.parse().ok()
    };
    let rows: usize = arg("--rows").unwrap_or(1_000_000);
    let runs: usize = arg("--runs").unwrap_or(7);

    eprintln!("Building {rows} rows…");
    let store = fixture(rows);

    // (what, query, least ratio `--check` accepts)
    let cases = [
        ("filter int, 1% pass", "WHERE p.v < 10 RETURN count(*)", 2.0),
        ("filter int, 50% pass", "WHERE p.v < 500 RETURN count(*)", 2.0),
        ("filter float, 1% pass", "WHERE p.f < 1.0 RETURN count(*)", 2.0),
        ("two filters", "WHERE p.v < 500 AND p.f > 50.0 RETURN count(*)", 2.0),
        ("filter, ids returned, 1%", "WHERE p.v < 10 RETURN id(p)", 2.0),
        ("filter, grouped, 50% pass", "WHERE p.v < 500 RETURN p.city, count(*)", 0.9),
        ("int filter and a string one", "WHERE p.v < 500 AND p.city = 'a' RETURN count(*)", 0.9),
        ("sum int, filtered", "WHERE p.v < 500 RETURN sum(p.v)", 2.0),
        ("sum float, filtered", "WHERE p.v < 500 RETURN sum(p.f)", 2.0),
        ("min and max, unfiltered", "RETURN min(p.v), max(p.f)", 2.0),
        ("LIMIT 10 (row path)", "WHERE p.v < 500 RETURN id(p) LIMIT 10", 0.0),
    ];
    println!("{rows} rows, fastest of {runs}, interleaved. Kernels: {}.\n", samyama::graph::storage::simd::active_kernels());
    println!("{:<30} {:>10} {:>10} {:>8}", "query", "rows ms", "columns ms", "ratio");
    let mut slow = Vec::new();
    for (what, rest, least) in cases {
        let query = parse_query(&format!("MATCH (p:P) {rest}")).expect("query should parse");
        let time = |columns: bool| {
            if columns {
                std::env::remove_var("SAMYAMA_COLUMN_KERNELS");
            } else {
                std::env::set_var("SAMYAMA_COLUMN_KERNELS", "off");
            }
            let started = Instant::now();
            let out = QueryExecutor::new(&store).execute(&query).expect("query should run");
            std::hint::black_box(out);
            started.elapsed().as_secs_f64() * 1000.0
        };
        let (mut by_row, mut by_column) = (f64::INFINITY, f64::INFINITY);
        for _ in 0..runs {
            by_row = by_row.min(time(false));
            by_column = by_column.min(time(true));
        }
        let ratio = by_row / by_column;
        println!("{what:<30} {by_row:>10.3} {by_column:>10.3} {ratio:>7.1}x");
        if ratio < least {
            slow.push(format!("{what}: {ratio:.2}x, needs {least}x"));
        }
    }
    std::env::remove_var("SAMYAMA_COLUMN_KERNELS");
    bench_setup::report_drift(calibration);

    if args.iter().any(|a| a == "--check") && !slow.is_empty() {
        eprintln!("\n{}", slow.join("\n"));
        std::process::exit(1);
    }
}

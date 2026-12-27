//! PageRank, WCC, Louvain and sampled betweenness at a billion edges
//! (ALGO-07, #1685), each against the time budget in docs/ALGORITHM-SCALE.md.
//!
//! ```sh
//! cargo bench --bench algorithm_scale_benchmark -- --edges 1000000000 --json out.json
//! ```
//!
//! | option | default | |
//! |---|---|---|
//! | `--edges N` | 10000000 | directed edges |
//! | `--scale S` | about 60 edges a node | 2^S nodes |
//! | `--algos a,b` | all four | `pagerank`, `wcc`, `louvain`, `betweenness` |
//! | `--json PATH` | none | the results as JSON |
//! | `--host TEXT` | none | what this ran on, copied into the JSON |
//! | `--skip-memory-check` | off | run even if it looks too big for this host |
//!
//! The graph is made here, so nothing is downloaded, and it is the same graph
//! for the same arguments. It runs the algorithms on a `GraphView`, not
//! through a server. The exit code is 1 when a check fails, or when a run of
//! 1B edges or more misses its budget.

use std::time::Instant;

use samyama_graph_algorithms::{
    betweenness_centrality_sampled, betweenness_sources, louvain, modularity, page_rank,
    weakly_connected_component_labels, PageRankConfig,
};

#[path = "common/bench_setup.rs"]
#[allow(dead_code)]
mod bench_setup;

#[path = "vector_scale_common/mod.rs"]
#[allow(dead_code)]
mod vector_scale_common;
use vector_scale_common::{available_bytes, gib, memory_fit, Fit};

mod algorithm_scale_common;
use algorithm_scale_common::*;

const GRAPH_SEED: u64 = 1685;

/// The most a run may need on a host that does not say what it has: 8 GiB.
const UNCHECKED_BYTES: u128 = 8 << 30;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).filter(|a| a != "--bench").collect();
    if let Err(message) = run(&args) {
        eprintln!("error: {message}");
        std::process::exit(1);
    }
}

fn value<'a>(args: &'a [String], name: &str) -> Result<Option<&'a str>, String> {
    match args.iter().position(|a| a == name) {
        None => Ok(None),
        Some(i) => args.get(i + 1).map(|v| Some(v.as_str())).ok_or(format!("{name} needs a value")),
    }
}

fn number(args: &[String], name: &str) -> Result<Option<usize>, String> {
    value(args, name)?
        .map(|v| v.replace('_', "").parse().map_err(|_| format!("{name} needs a whole number, got {v}")))
        .transpose()
}

/// The most this process has held, in bytes.
#[cfg(unix)]
fn peak_rss() -> Option<u64> {
    // SAFETY: `getrusage` fills the struct it is given and keeps no pointer.
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut usage) != 0 {
            return None;
        }
        usage
    };
    // Bytes on macOS, kilobytes elsewhere.
    Some(usage.ru_maxrss as u64 * if cfg!(target_os = "macos") { 1 } else { 1024 })
}

#[cfg(not(unix))]
fn peak_rss() -> Option<u64> {
    None
}

fn run(args: &[String]) -> Result<(), String> {
    let edges = number(args, "--edges")?.unwrap_or(10_000_000);
    // 60 edges a node: 2^24 nodes at a billion edges.
    let scale = match number(args, "--scale")? {
        Some(s @ 1..=32) => s as u32,
        Some(s) => return Err(format!("--scale must be from 1 to 32, got {s}")),
        None => (edges as f64 / 60.0).log2().round().max(1.0) as u32,
    };
    let nodes = 1usize << scale;
    let algos: Vec<&str> = match value(args, "--algos")? {
        Some(list) => list.split(',').collect(),
        None => BUDGETS.iter().map(|b| b.algorithm).collect(),
    };
    if let Some(unknown) = algos.iter().find(|a| budget(a).is_none()) {
        return Err(format!("unknown algorithm {unknown}"));
    }

    let threads = rayon::current_num_threads();
    let need = run_bytes(nodes, edges);
    println!("{nodes} nodes, {edges} edges, {threads} threads; needs about {:.1} GiB", gib(need));
    if !args.iter().any(|a| a == "--skip-memory-check") {
        let available = available_bytes();
        let has = match memory_fit(need, available, 0.1) {
            Fit::Fits => None,
            Fit::TooBig => Some(format!("{:.1} GiB available", available.map_or(0.0, |b| gib(b.into())))),
            // A small run is harmless wherever it lands. A large one could
            // swap a desktop to a standstill, so it has to be asked for.
            Fit::Unknown if need <= UNCHECKED_BYTES => None,
            Fit::Unknown => Some("an amount of memory this system does not report".to_string()),
        };
        if let Some(has) = has {
            return Err(format!("this host has {has}. Use a larger one, or --skip-memory-check to run anyway"));
        }
    }
    let calibration = bench_setup::calibrate();

    let started = Instant::now();
    let view = build_graph(scale, edges, GRAPH_SEED);
    let build = started.elapsed().as_secs_f64();
    println!("graph built in {build:.1} s, {:.1} GiB", gib(view.heap_bytes() as u128));

    let mut rows = Vec::new();
    let mut failed = Vec::new();
    for algo in algos {
        let started = Instant::now();
        // The clock stops before the check: checking is not the algorithm.
        let (seconds, check) = match algo {
            "pagerank" => {
                let scores = page_rank(&view, PageRankConfig { tolerance: 0.0, ..Default::default() });
                (started.elapsed(), check_pagerank(nodes, &scores))
            }
            "wcc" => {
                let labels = weakly_connected_component_labels(&view);
                (started.elapsed(), check_wcc(&view, &labels))
            }
            "louvain" => {
                let communities = louvain(&view, LOUVAIN_PASSES);
                let seconds = started.elapsed();
                (seconds, check_louvain(nodes, &communities, modularity(&view, &communities)))
            }
            _ => {
                let scores = betweenness_centrality_sampled(&view, true, BETWEENNESS_SOURCES, BETWEENNESS_SEED);
                let seconds = started.elapsed();
                let drawn = betweenness_sources(&view, true, BETWEENNESS_SOURCES, BETWEENNESS_SEED);
                let check = check_betweenness(nodes, &scores)
                    .map(|c| format!("{} of {} sources, {c}", drawn.sources.len(), drawn.eligible));
                (seconds, check)
            }
        };
        let seconds = seconds.as_secs_f64();
        let limit = budget(algo).expect("checked above");
        let verdict = Verdict::of(edges, seconds, limit, check.is_ok());
        let (ok, detail) = match check {
            Ok(detail) => (true, detail),
            Err(detail) => (false, format!("CHECK FAILED: {detail}")),
        };
        let peak = peak_rss();
        println!(
            "{algo:<12} {seconds:>9.2} s  budget at 1B {limit:>6.0} s  {:<12}  peak {}  {detail}",
            verdict.as_str(),
            peak.map_or("unknown".to_string(), |b| format!("{:.1} GiB", gib(b.into()))),
        );
        if !ok || verdict == Verdict::NotMet {
            failed.push(algo);
        }
        rows.push(serde_json::json!({
            "algorithm": algo, "seconds": seconds, "budget_seconds_at_1b": limit,
            "check_passed": ok, "check": detail, "verdict": verdict.as_str(), "peak_rss_bytes": peak,
        }));
    }

    if let Some(path) = value(args, "--json")? {
        let met = rows.iter().filter(|r| r["verdict"] == "MET").count();
        let report = serde_json::json!({
            "requirement": "ALGO-07", "nodes": nodes, "edges": edges, "graph_seed": GRAPH_SEED,
            "threads": threads, "host": value(args, "--host")?, "arch": std::env::consts::ARCH,
            "engine_version": env!("CARGO_PKG_VERSION"), "calibration_ms": calibration.as_secs_f64() * 1e3,
            "graph_build_seconds": build, "graph_bytes": view.heap_bytes(),
            "betweenness_sources": BETWEENNESS_SOURCES,
            "algorithms_complete_at_1b_edges": met, "results": rows,
        });
        let text = serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?;
        std::fs::write(path, text + "\n").map_err(|e| format!("{path}: {e}"))?;
    }
    if failed.is_empty() {
        Ok(())
    } else {
        Err(format!("failed: {}", failed.join(", ")))
    }
}

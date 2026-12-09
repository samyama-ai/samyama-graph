//! CPU vs GPU for the four pull-step kernels (ALGO-10, #1691): ArticleRank,
//! Katz, personalised PageRank, HITS.
//!
//! ```text
//! cargo run --release -p samyama-graph-algorithms --features gpu \
//!     --example gpu_spmv_speedup -- 250000 1000000
//! ```
//!
//! Same graph shape as ADR-025's table: a deterministic random graph at average
//! out-degree 10, here with every seventh node a sink. Each kernel is timed
//! against its CPU function on one `GraphView`, CPU first, median of five runs
//! after one warm-up. The CPU versions of these four are single-threaded, so
//! the ratio is against one core; the device is whatever wgpu picks.

use std::collections::HashMap;
use std::time::Instant;

use samyama_graph_algorithms::{
    article_rank, hits, katz_centrality, personalised_page_rank, GraphView, NodeId,
};

const RUNS: usize = 5;

fn graph(n: usize) -> GraphView {
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = move || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) as usize
    };
    let mut outgoing = vec![Vec::new(); n];
    for (u, out) in outgoing.iter_mut().enumerate() {
        if u % 7 == 0 {
            continue;
        }
        for _ in 0..10 {
            let v = next() % n;
            if v != u {
                out.push(v);
            }
        }
    }
    let mut incoming = vec![Vec::new(); n];
    for (u, out) in outgoing.iter().enumerate() {
        for &v in out {
            incoming[v].push(u);
        }
    }
    let ids: Vec<NodeId> = (0..n).map(|i| i as NodeId).collect();
    let index: HashMap<NodeId, usize> = ids.iter().enumerate().map(|(i, &id)| (id, i)).collect();
    GraphView::from_adjacency_list(n, ids, index, outgoing, incoming, None)
}

/// Median wall time in milliseconds of `RUNS` calls, after one warm-up.
fn median_ms(mut f: impl FnMut()) -> f64 {
    f();
    let mut t: Vec<f64> = (0..RUNS)
        .map(|_| {
            let start = Instant::now();
            f();
            start.elapsed().as_secs_f64() * 1e3
        })
        .collect();
    t.sort_by(|a, b| a.partial_cmp(b).unwrap());
    t[RUNS / 2]
}

fn row(name: &str, n: usize, cpu: f64, gpu: f64) {
    println!(
        "| {name} | {} | {cpu:.2} | {gpu:.2} | {:.2}× |",
        label(n),
        cpu / gpu
    );
}

fn label(n: usize) -> String {
    if n >= 1_000_000 && n.is_multiple_of(1_000_000) {
        format!("{}M", n / 1_000_000)
    } else {
        format!("{}k", n / 1000)
    }
}

fn main() {
    let sizes: Vec<usize> = std::env::args()
        .skip(1)
        .map(|a| a.parse().expect("node counts"))
        .collect();
    let sizes = if sizes.is_empty() {
        vec![250_000, 1_000_000]
    } else {
        sizes
    };
    assert!(samyama_gpu::gpu_available(), "no GPU: nothing to compare");
    let ctx = samyama_gpu::GpuContext::try_global().expect("a wgpu device");
    println!("device: {} ({:?})", ctx.adapter_name(), ctx.backend());
    println!("| Algorithm | Size | CPU, 1 core (ms) | wgpu (ms) | Speedup |");
    println!("|---|---:|---:|---:|---:|");
    for n in sizes {
        let v = graph(n);
        let sources = [1usize, 2, 3];
        let mut teleport = vec![0.0; n];
        for &s in &sources {
            teleport[s] += 1.0 / 3.0;
        }

        let cpu = median_ms(|| drop(article_rank(&v, 0.85, 20)));
        let gpu = median_ms(|| {
            drop(
                samyama_gpu::gpu_article_rank(
                    n,
                    &v.out_offsets,
                    &v.in_offsets,
                    &v.in_sources,
                    0.85,
                    20,
                )
                .unwrap(),
            )
        });
        row("ArticleRank (20 it.)", n, cpu, gpu);

        let cpu = median_ms(|| drop(katz_centrality(&v, 0.05, 1.0, 1000, 1e-6).unwrap()));
        let gpu = median_ms(|| {
            drop(
                samyama_gpu::gpu_katz(n, &v.in_offsets, &v.in_sources, 0.05, 1.0, 1000, 1e-6)
                    .unwrap()
                    .unwrap(),
            )
        });
        row("Katz (to 1e-6)", n, cpu, gpu);

        let cpu = median_ms(|| drop(personalised_page_rank(&v, &sources, 0.85, 100, 1e-10)));
        let gpu = median_ms(|| {
            drop(
                samyama_gpu::gpu_personalised_page_rank(
                    n,
                    &v.out_offsets,
                    &v.in_offsets,
                    &v.in_sources,
                    &teleport,
                    0.85,
                    100,
                    1e-10,
                )
                .unwrap(),
            )
        });
        row("Personalised PageRank", n, cpu, gpu);

        // 1e-5: the engine's default 1e-8 is below what f32 resolves and stays on the CPU.
        let cpu = median_ms(|| drop(hits(&v, 500, 1e-5)));
        let gpu = median_ms(|| {
            drop(
                samyama_gpu::gpu_hits(
                    n,
                    &v.out_offsets,
                    &v.out_targets,
                    &v.in_offsets,
                    &v.in_sources,
                    500,
                    1e-5,
                )
                .unwrap(),
            )
        });
        row("HITS (to 1e-5)", n, cpu, gpu);
    }
}

//! CPU vs GPU for every algorithm with a GPU dispatch site (ALGO-10 #1691,
//! HW-08 #1680): PageRank, CDLP, LCC, triangle count, ArticleRank, Katz,
//! personalised PageRank, HITS.
//!
//! ```text
//! cargo run --release -p samyama-graph-algorithms --features gpu \
//!     --example gpu_speedup_table -- 250000 1000000 2000000
//! ```
//!
//! **The CPU column is the CPU.** The CPU functions themselves dispatch to the
//! GPU above `SAMYAMA_GPU_MIN_NODES` (1M nodes by default on Metal), so this
//! sets that variable out of reach for the whole process before anything runs;
//! the GPU column calls the `samyama_gpu` kernels directly, which do not read
//! it. Without that, rows above the threshold would time the GPU against
//! itself.
//!
//! Graph: deterministic random, average out-degree 10, every seventh node a
//! sink -- the shape of ADR-025's table. Each pair is timed on one
//! `GraphView`, median of five runs after one warm-up, and the two results are
//! compared before the row is printed, so no row times a wrong answer. The CPU
//! baseline is the crate's own function as shipped: PageRank, CDLP, LCC and
//! triangle count use rayon across all cores; the other four are
//! single-threaded. The table says which.

use std::collections::HashMap;
use std::time::Instant;

use samyama_graph_algorithms::{
    article_rank, cdlp, count_triangles, hits, katz_centrality, local_clustering_coefficient,
    page_rank, personalised_page_rank, CdlpConfig, GraphView, NodeId, PageRankConfig,
};

const RUNS: usize = 5;
const TOL: f64 = 1e-6;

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

/// Median wall time in milliseconds of `RUNS` calls after one warm-up, and the
/// warm-up's result.
fn timed<T>(mut f: impl FnMut() -> T) -> (f64, T) {
    let first = f();
    let mut t: Vec<f64> = (0..RUNS)
        .map(|_| {
            let start = Instant::now();
            drop(f());
            start.elapsed().as_secs_f64() * 1e3
        })
        .collect();
    t.sort_by(|a, b| a.partial_cmp(b).unwrap());
    (t[RUNS / 2], first)
}

fn assert_close(what: &str, a: &[f64], b: &[f64]) {
    assert_eq!(a.len(), b.len());
    let worst = a
        .iter()
        .zip(b)
        .map(|(x, y)| (x - y).abs())
        .fold(0.0, f64::max);
    assert!(worst < TOL, "{what}: CPU and GPU differ by {worst}");
}

fn label(n: usize) -> String {
    if n >= 1_000_000 && n.is_multiple_of(1_000_000) {
        format!("{}M", n / 1_000_000)
    } else {
        format!("{}k", n / 1000)
    }
}

fn row(name: &str, cpu_kind: &str, n: usize, cpu: f64, gpu: f64) {
    println!(
        "| {name} | {} | {cpu_kind} | {cpu:.1} | {gpu:.1} | {:.2}× |",
        label(n),
        cpu / gpu
    );
}

fn main() {
    // Keep every CPU function on the CPU; see the module note.
    std::env::set_var("SAMYAMA_GPU_MIN_NODES", usize::MAX.to_string());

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
    let all = format!("rayon, {} threads", rayon::current_num_threads());
    let one = "1 thread";
    println!("device: {} ({:?})", ctx.adapter_name(), ctx.backend());
    println!("| Algorithm | Nodes | CPU baseline | CPU (ms) | wgpu (ms) | Speedup |");
    println!("|---|---:|---|---:|---:|---:|");
    for n in sizes {
        let v = graph(n);
        let dense = |m: &HashMap<NodeId, f64>| -> Vec<f64> {
            (0..n).map(|i| m[&v.index_to_node[i]]).collect()
        };

        // PageRank: 20 fixed iterations, no dangling redistribution -- the GPU
        // kernel's mode, and ADR-025's.
        let (cpu, c) = timed(|| {
            page_rank(
                &v,
                PageRankConfig {
                    damping_factor: 0.85,
                    iterations: 20,
                    tolerance: 0.0,
                    dangling_redistribution: false,
                },
            )
        });
        let gpr = samyama_gpu::pagerank::GpuPageRankConfig {
            damping_factor: 0.85,
            iterations: 20,
            tolerance: 0.0,
            check_interval: 10,
        };
        let (gpu, g) = timed(|| {
            samyama_gpu::gpu_page_rank(n, &v.in_offsets, &v.in_sources, &v.out_offsets, &gpr)
                .unwrap()
        });
        assert_close("PageRank", &dense(&c), &g);
        row("PageRank (20 it.)", &all, n, cpu, gpu);

        let (cpu, c) = timed(|| cdlp(&v, &CdlpConfig { max_iterations: 10 }));
        let ids: Vec<u32> = (0..n).map(|i| v.index_to_node[i] as u32).collect();
        let (gpu, g) = timed(|| {
            samyama_gpu::gpu_cdlp(
                n,
                &v.out_offsets,
                &v.out_targets,
                &v.in_offsets,
                &v.in_sources,
                10,
                Some(&ids),
            )
            .unwrap()
        });
        let differ = (0..n)
            .filter(|&i| c.labels[&v.index_to_node[i]] != u64::from(g.labels[i]))
            .count();
        assert_eq!(differ, 0, "CDLP: {differ} labels differ");
        row("CDLP (10 it.)", &all, n, cpu, gpu);

        let (cpu, c) = timed(|| local_clustering_coefficient(&v));
        let (gpu, g) = timed(|| {
            samyama_gpu::gpu_lcc(
                n,
                &v.out_offsets,
                &v.out_targets,
                &v.in_offsets,
                &v.in_sources,
                false,
            )
            .unwrap()
        });
        assert_close("LCC", &dense(&c.coefficients), &g.coefficients);
        row("LCC", &all, n, cpu, gpu);

        let triangles = || {
            samyama_gpu::gpu_count_triangles(
                n,
                &v.out_offsets,
                &v.out_targets,
                &v.in_offsets,
                &v.in_sources,
            )
        };
        // One workgroup per edge: above ~16.7M edges the device refuses, and
        // the engine runs it on the CPU. Say so rather than time a refusal.
        match triangles() {
            Err(e) => println!(
                "| Triangle count | {} | {all} | — | — | GPU refused: {e} |",
                label(n)
            ),
            Ok(_) => {
                let (cpu, c) = timed(|| count_triangles(&v));
                let (gpu, g) = timed(|| triangles().unwrap());
                assert_eq!(c, g, "triangle count disagrees");
                row("Triangle count", &all, n, cpu, gpu);
            }
        }

        let (cpu, c) = timed(|| article_rank(&v, 0.85, 20));
        let (gpu, g) = timed(|| {
            samyama_gpu::gpu_article_rank(n, &v.out_offsets, &v.in_offsets, &v.in_sources, 0.85, 20)
                .unwrap()
        });
        assert_close("ArticleRank", &c, &g);
        row("ArticleRank (20 it.)", one, n, cpu, gpu);

        let (cpu, c) = timed(|| katz_centrality(&v, 0.05, 1.0, 1000, 1e-6).unwrap());
        let (gpu, g) = timed(|| {
            samyama_gpu::gpu_katz(n, &v.in_offsets, &v.in_sources, 0.05, 1.0, 1000, 1e-6)
                .unwrap()
                .unwrap()
        });
        assert_close("Katz", &c, &g);
        row("Katz (to 1e-6)", one, n, cpu, gpu);

        let sources = [1usize, 2, 3];
        let mut teleport = vec![0.0; n];
        for &s in &sources {
            teleport[s] += 1.0 / 3.0;
        }
        let (cpu, c) = timed(|| personalised_page_rank(&v, &sources, 0.85, 100, 1e-10));
        let (gpu, g) = timed(|| {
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
            .unwrap()
        });
        assert_close("personalised PageRank", &c, &g);
        row("Personalised PageRank", one, n, cpu, gpu);

        // 1e-5: the engine's default 1e-8 is below what f32 resolves and stays
        // on the CPU (HITS_MIN_TOLERANCE).
        let (cpu, c) = timed(|| hits(&v, 500, 1e-5).unwrap());
        let (gpu, g) = timed(|| {
            samyama_gpu::gpu_hits(
                n,
                &v.out_offsets,
                &v.out_targets,
                &v.in_offsets,
                &v.in_sources,
                500,
                1e-5,
            )
            .unwrap()
            .unwrap()
        });
        assert_close("HITS hubs", &c.0, &g.0);
        row("HITS (to 1e-5)", one, n, cpu, gpu);
    }
}

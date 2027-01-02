//! PageRank algorithm implementation
//!
//! Node centrality. Counted towards ALGO-01 (algorithms callable from Cypher).

use super::common::{GraphView, NodeId};
use super::progress::{NoProgress, Progress, Stopped};
use std::collections::HashMap;
use rayon::prelude::*;

/// PageRank configuration
pub struct PageRankConfig {
    /// Damping factor (usually 0.85)
    pub damping_factor: f64,
    /// Number of iterations
    pub iterations: usize,
    /// Tolerance for convergence (0.0 = run all iterations)
    pub tolerance: f64,
    /// Whether to redistribute dangling node mass.
    /// Set to false for LDBC Graphalytics compatibility (reference outputs
    /// are generated without dangling redistribution).
    pub dangling_redistribution: bool,
}

impl Default for PageRankConfig {
    fn default() -> Self {
        Self {
            damping_factor: 0.85,
            iterations: 20,
            tolerance: 0.0001,
            dangling_redistribution: true,
        }
    }
}

/// Nodes per chunk of a PageRank sum: each chunk is added up in index order
/// by one worker, then the chunk totals in chunk order. Fixed, so that the
/// grouping -- and the last bit of the total -- never depends on threads. A
/// graph smaller than one chunk is summed exactly as a plain loop would.
const SUM_CHUNK: usize = 4096;

/// `sum(range)` over `0..n` in [`SUM_CHUNK`]-sized ranges, chunks in parallel,
/// totals added in chunk order.
fn chunked_sum(n: usize, sum: impl Fn(std::ops::Range<usize>) -> f64 + Sync) -> f64 {
    let totals: Vec<f64> = (0..n.div_ceil(SUM_CHUNK))
        .into_par_iter()
        .map(|c| sum(c * SUM_CHUNK..((c + 1) * SUM_CHUNK).min(n)))
        .collect();
    totals.iter().sum()
}

/// Calculate PageRank for the graph view
pub fn page_rank(
    view: &GraphView,
    config: PageRankConfig,
) -> HashMap<NodeId, f64> {
    match page_rank_with(view, config, &NoProgress) {
        Ok(scores) => scores,
        Err(_) => unreachable!("NoProgress never stops a run"),
    }
}

/// [`page_rank`], reporting each finished iteration to `progress` and stopping
/// when it answers `false` (ALGO-12, #1693). The total is `config.iterations`;
/// a run that converges early stops reporting there, short of the total.
///
/// The GPU path runs its iterations inside one kernel call, so it reports
/// only before it starts and once it is done.
pub fn page_rank_with(
    view: &GraphView,
    config: PageRankConfig,
    progress: &dyn Progress,
) -> Result<HashMap<NodeId, f64>, Stopped> {
    let n = view.node_count;
    let total = config.iterations;

    if n == 0 {
        return Ok(HashMap::new());
    }
    if !progress.step(0, total) {
        return Err(Stopped { done: 0, total });
    }

    // GPU acceleration gate (opt-in via --features gpu; transparent CPU fallback).
    // Every path that stays on the CPU says why (HW-10, #1684).
    #[cfg(not(feature = "gpu"))]
    crate::cpu_fallback::note_not_compiled(crate::cpu_fallback::GpuAlgorithm::PageRank);
    // The GPU kernel does not implement dangling redistribution, so skip GPU when
    // that is requested (CPU path stays the source of truth).
    #[cfg(feature = "gpu")]
    {
        let route = if config.dangling_redistribution {
            Err(crate::cpu_fallback::CpuFallbackReason::UnsupportedOption(
                "dangling redistribution",
            ))
        } else {
            crate::gpu_dispatch::gpu_route(n)
        };
        if let Err(reason) = &route {
            crate::cpu_fallback::note_cpu_fallback(crate::cpu_fallback::GpuAlgorithm::PageRank, reason);
        } else {
            {
                let gpu_config = samyama_gpu::pagerank::GpuPageRankConfig {
                    damping_factor: config.damping_factor,
                    iterations: config.iterations,
                    tolerance: config.tolerance,
                    check_interval: 10,
                };
                match samyama_gpu::gpu_page_rank(
                    n,
                    &view.in_offsets,
                    &view.in_sources,
                    &view.out_offsets,
                    &gpu_config,
                ) {
                    Ok(scores) => {
                        let mut result = HashMap::with_capacity(n);
                        for (idx, score) in scores.into_iter().enumerate() {
                            result.insert(view.index_to_node[idx], score);
                        }
                        // Finished, so a `false` here has nothing left to stop.
                        progress.step(total, total);
                        return Ok(result);
                    }
                    Err(e) => crate::cpu_fallback::note_cpu_fallback(
                        crate::cpu_fallback::GpuAlgorithm::PageRank,
                        &crate::cpu_fallback::CpuFallbackReason::KernelFailed(e.to_string()),
                    ),
                }
            }
        }
    }

    // 2. Initialize scores
    // LDBC Graphalytics spec: initial score is 1/N
    let initial_score = 1.0 / n as f64;
    let mut scores = vec![initial_score; n];
    let mut next_scores = vec![0.0; n];
    // What each node sends along each of its out-edges this iteration:
    // `scores[u] / out_degree(u)`, or nothing from a dangling node. Computed
    // once per node instead of once per *edge*, so the gather below reads one
    // value per in-edge rather than a score plus two offsets and a divide
    // (ALGO-09, #1689). Same division, same order of additions: the scores are
    // bit-for-bit what the per-edge form gave.
    let mut contrib = vec![0.0; n];

    // 3. Iteration
    // LDBC Graphalytics spec: PR(v) = (1-d)/N + d * sum(PR(u)/out_degree(u))
    let d = config.damping_factor;
    let base_score = (1.0 - d) / n as f64;

    for iter in 0..config.iterations {
        // Compute dangling node mass if enabled. Summed in fixed chunks, in
        // order, so the total -- and every score after it -- is the same at
        // any thread count. Before #1689 this was rayon's `sum()`, whose
        // grouping follows work-stealing: the last bits of the scores moved
        // with the thread count and from run to run.
        let dangling_contrib = if config.dangling_redistribution {
            let dangling_sum = chunked_sum(n, |range| {
                range
                    .filter(|&i| view.out_degree(i) == 0)
                    .map(|i| scores[i])
                    .sum()
            });
            dangling_sum / n as f64
        } else {
            0.0
        };

        contrib
            .par_iter_mut()
            .enumerate()
            .with_min_len(SUM_CHUNK)
            .for_each(|(u, c)| {
                let out_degree = view.out_degree(u);
                *c = if out_degree > 0 {
                    scores[u] / out_degree as f64
                } else {
                    0.0
                };
            });
        // A dangling source adds 0.0 where the per-edge form skipped it, and
        // adding +0.0 to a non-negative sum leaves every bit alone.
        let gather = |i: usize| -> f64 {
            let mut sum_incoming = 0.0;
            for &source_idx in view.predecessors(i) {
                sum_incoming += contrib[source_idx];
            }
            base_score + d * (sum_incoming + dangling_contrib)
        };

        // New scores, and the convergence diff summed the same fixed-chunk
        // way, so when a run stops does not depend on the thread count either.
        let chunk_diffs: Vec<f64> = next_scores
            .par_chunks_mut(SUM_CHUNK)
            .enumerate()
            .map(|(c, chunk)| {
                let offset = c * SUM_CHUNK;
                let mut diff = 0.0;
                for (j, next_score) in chunk.iter_mut().enumerate() {
                    let i = offset + j;
                    *next_score = gather(i);
                    diff += (*next_score - scores[i]).abs();
                }
                diff
            })
            .collect();
        let total_diff: f64 = chunk_diffs.iter().sum();

        // Swap buffers: the old scores are overwritten next iteration anyway,
        // so exchanging the two is the copy without the n writes.
        std::mem::swap(&mut scores, &mut next_scores);

        // Check convergence
        if total_diff < config.tolerance {
            break;
        }

        // One iteration done. Asked to stop with more to do, the scores are
        // half-iterated and not an answer; after the last one they are.
        let done = iter + 1;
        if !progress.step(done, total) && done < total {
            return Err(Stopped { done, total });
        }
    }

    // 4. Map back to NodeIds
    let mut result = HashMap::with_capacity(n);
    for (idx, score) in scores.into_iter().enumerate() {
        result.insert(view.index_to_node[idx], score);
    }

    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::GraphView;

    fn build_triangle_graph() -> GraphView {
        // Triangle: 1->2, 2->3, 3->1
        let node_count = 3;
        let index_to_node = vec![1, 2, 3];
        let mut node_to_index = HashMap::new();
        for (i, &id) in index_to_node.iter().enumerate() {
            node_to_index.insert(id, i);
        }
        let outgoing = vec![vec![1], vec![2], vec![0]]; // 1->2, 2->3, 3->1
        let incoming = vec![vec![2], vec![0], vec![1]]; // 1<-3, 2<-1, 3<-2
        GraphView::from_adjacency_list(node_count, index_to_node, node_to_index, outgoing, incoming, None)
    }

    fn build_star_graph() -> GraphView {
        // Star: 1->2, 1->3, 1->4 (node 1 is hub)
        let node_count = 4;
        let index_to_node = vec![1, 2, 3, 4];
        let mut node_to_index = HashMap::new();
        for (i, &id) in index_to_node.iter().enumerate() {
            node_to_index.insert(id, i);
        }
        let outgoing = vec![vec![1, 2, 3], vec![], vec![], vec![]];
        let incoming = vec![vec![], vec![0], vec![0], vec![0]];
        GraphView::from_adjacency_list(node_count, index_to_node, node_to_index, outgoing, incoming, None)
    }

    #[test]
    fn test_pagerank_empty_graph() {
        let view = GraphView::from_adjacency_list(
            0, vec![], HashMap::new(), vec![], vec![], None,
        );
        let result = page_rank(&view, PageRankConfig::default());
        assert!(result.is_empty());
    }

    #[test]
    fn test_pagerank_single_node() {
        let mut node_to_index = HashMap::new();
        node_to_index.insert(1u64, 0);
        let view = GraphView::from_adjacency_list(
            1, vec![1], node_to_index, vec![vec![]], vec![vec![]], None,
        );
        let result = page_rank(&view, PageRankConfig {
            damping_factor: 0.85,
            iterations: 20,
            tolerance: 0.0001,
            dangling_redistribution: true,
        });
        assert_eq!(result.len(), 1);
        // Single node with dangling redistribution: score should be ~1.0
        let score = result[&1];
        assert!((score - 1.0).abs() < 0.01, "Single node score should be ~1.0, got {}", score);
    }

    #[test]
    fn test_pagerank_triangle_symmetric() {
        let view = build_triangle_graph();
        let result = page_rank(&view, PageRankConfig {
            damping_factor: 0.85,
            iterations: 100,
            tolerance: 1e-10,
            dangling_redistribution: true,
        });

        assert_eq!(result.len(), 3);
        // In a symmetric triangle, all nodes should have equal PageRank
        let scores: Vec<f64> = vec![result[&1], result[&2], result[&3]];
        let avg = scores.iter().sum::<f64>() / 3.0;
        for s in &scores {
            assert!((s - avg).abs() < 0.001, "Triangle nodes should have equal rank, got {:?}", scores);
        }
    }

    #[test]
    fn test_pagerank_star_hub_has_lowest_rank() {
        // In a star where hub points outward, the hub sends rank but receives none
        let view = build_star_graph();
        let result = page_rank(&view, PageRankConfig {
            damping_factor: 0.85,
            iterations: 50,
            tolerance: 1e-10,
            dangling_redistribution: false,
        });

        assert_eq!(result.len(), 4);
        // Without dangling redistribution, hub (node 1) that only sends should have lowest rank
        // Leaf nodes (2,3,4) receive from hub but are dangling
        let hub_score = result[&1];
        let leaf_score = result[&2];
        // Hub sends all its rank out, leaf receives rank from hub
        assert!(leaf_score > hub_score,
            "Leaf ({}) should have higher rank than hub ({}) without dangling redistribution",
            leaf_score, hub_score);
    }

    #[test]
    fn test_pagerank_scores_sum_to_one() {
        let view = build_triangle_graph();
        let result = page_rank(&view, PageRankConfig {
            damping_factor: 0.85,
            iterations: 100,
            tolerance: 1e-10,
            dangling_redistribution: true,
        });

        let total: f64 = result.values().sum();
        assert!((total - 1.0).abs() < 0.01,
            "PageRank scores should sum to ~1.0 with dangling redistribution, got {}", total);
    }

    #[test]
    fn test_pagerank_convergence() {
        let view = build_triangle_graph();
        // With very high tolerance, should converge in 1 iteration
        let result_1 = page_rank(&view, PageRankConfig {
            damping_factor: 0.85,
            iterations: 1,
            tolerance: 0.0,
            dangling_redistribution: true,
        });
        let result_100 = page_rank(&view, PageRankConfig {
            damping_factor: 0.85,
            iterations: 100,
            tolerance: 0.0,
            dangling_redistribution: true,
        });

        // More iterations should give more accurate result
        // In a symmetric triangle, converged score is 1/3
        let target = 1.0 / 3.0;
        let diff_1 = (result_1[&1] - target).abs();
        let diff_100 = (result_100[&1] - target).abs();
        assert!(diff_100 <= diff_1,
            "100 iterations should be closer to target than 1: diff_1={}, diff_100={}", diff_1, diff_100);
    }

    #[test]
    fn test_pagerank_dangling_redistribution_flag() {
        let view = build_star_graph(); // Nodes 2,3,4 are dangling
        let with_dangling = page_rank(&view, PageRankConfig {
            damping_factor: 0.85,
            iterations: 50,
            tolerance: 1e-10,
            dangling_redistribution: true,
        });
        let without_dangling = page_rank(&view, PageRankConfig {
            damping_factor: 0.85,
            iterations: 50,
            tolerance: 1e-10,
            dangling_redistribution: false,
        });

        // With dangling redistribution, scores should sum to ~1.0
        let total_with: f64 = with_dangling.values().sum();
        assert!((total_with - 1.0).abs() < 0.01,
            "With dangling redistribution, sum should be ~1.0, got {}", total_with);

        // Without redistribution, total will be < 1.0 (rank leaks through dangling nodes)
        let total_without: f64 = without_dangling.values().sum();
        assert!(total_without < 0.9,
            "Without dangling redistribution, rank should leak, got sum={}", total_without);
    }

    #[test]
    fn test_pagerank_damping_factor_effect() {
        let view = build_triangle_graph();
        let low_damping = page_rank(&view, PageRankConfig {
            damping_factor: 0.5,
            iterations: 100,
            tolerance: 1e-10,
            dangling_redistribution: true,
        });
        let high_damping = page_rank(&view, PageRankConfig {
            damping_factor: 0.99,
            iterations: 100,
            tolerance: 1e-10,
            dangling_redistribution: true,
        });

        // Both should produce valid scores summing to 1
        let total_low: f64 = low_damping.values().sum();
        let total_high: f64 = high_damping.values().sum();
        assert!((total_low - 1.0).abs() < 0.01);
        assert!((total_high - 1.0).abs() < 0.01);
    }

    // --- ALGO-12 (#1693): progress and stopping ---------------------------

    /// Records every `step` it is told about, and answers `false` once `done`
    /// reaches `stop_at`.
    struct Recorder {
        steps: std::cell::RefCell<Vec<(usize, usize)>>,
        stop_at: Option<usize>,
    }

    impl Recorder {
        fn new(stop_at: Option<usize>) -> Self {
            Self { steps: std::cell::RefCell::new(Vec::new()), stop_at }
        }
        fn steps(&self) -> Vec<(usize, usize)> {
            self.steps.borrow().clone()
        }
    }

    impl Progress for Recorder {
        fn step(&self, done: usize, total: usize) -> bool {
            self.steps.borrow_mut().push((done, total));
            !self.stop_at.is_some_and(|s| done >= s)
        }
    }

    /// Tolerance 0 so the run never converges early and does every iteration.
    fn five_iterations() -> PageRankConfig {
        PageRankConfig { iterations: 5, tolerance: 0.0, ..PageRankConfig::default() }
    }

    #[test]
    fn progress_is_reported_before_the_first_iteration_and_after_each_one() {
        let view = build_star_graph();
        let rec = Recorder::new(None);
        page_rank_with(&view, five_iterations(), &rec).unwrap();
        assert_eq!(rec.steps(), vec![(0, 5), (1, 5), (2, 5), (3, 5), (4, 5), (5, 5)]);
    }

    #[test]
    fn a_run_stopped_part_way_returns_stopped_not_half_iterated_scores() {
        let view = build_star_graph();
        let rec = Recorder::new(Some(2));
        let err = page_rank_with(&view, five_iterations(), &rec).unwrap_err();
        assert_eq!(err, Stopped { done: 2, total: 5 });
        assert_eq!(rec.steps(), vec![(0, 5), (1, 5), (2, 5)], "no iteration after the stop");
    }

    #[test]
    fn a_run_stopped_before_it_starts_does_no_iteration() {
        let view = build_star_graph();
        let rec = Recorder::new(Some(0));
        let err = page_rank_with(&view, five_iterations(), &rec).unwrap_err();
        assert_eq!(err, Stopped { done: 0, total: 5 });
        assert_eq!(rec.steps(), vec![(0, 5)]);
    }

    /// A stop that arrives with the last iteration finished has nothing left
    /// to stop: the scores are complete, so they are returned.
    #[test]
    fn a_stop_after_the_last_iteration_still_returns_the_scores() {
        let view = build_star_graph();
        let rec = Recorder::new(Some(5));
        let with = page_rank_with(&view, five_iterations(), &rec).unwrap();
        assert_eq!(with, page_rank(&view, five_iterations()));
    }

    /// The hook observes; it does not change the answer.
    #[test]
    fn reporting_progress_does_not_change_the_scores() {
        let view = build_triangle_graph();
        let plain = page_rank(&view, PageRankConfig::default());
        let rec = Recorder::new(None);
        let watched = page_rank_with(&view, PageRankConfig::default(), &rec).unwrap();
        assert_eq!(plain, watched);
        assert!(!rec.steps().is_empty());
    }
}

#[cfg(test)]
mod contribution_tests {
    //! ALGO-09 (#1689): PageRank precomputes each node's per-edge contribution
    //! and swaps its buffers instead of copying. The reference below is the
    //! per-edge loop as it was before; the answers must match to the bit.
    use super::*;

    fn view(n: usize, edges: &[(usize, usize)]) -> GraphView {
        let index_to_node: Vec<NodeId> = (0..n as NodeId).map(|i| i * 10 + 7).collect();
        let node_to_index: HashMap<NodeId, usize> = index_to_node
            .iter()
            .enumerate()
            .map(|(i, &id)| (id, i))
            .collect();
        let (mut out, mut inc) = (vec![Vec::new(); n], vec![Vec::new(); n]);
        for &(a, b) in edges {
            out[a].push(b);
            inc[b].push(a);
        }
        GraphView::from_adjacency_list(n, index_to_node, node_to_index, out, inc, None)
    }

    /// Pseudo-random edges with repeats and self-loops, no RNG dependency.
    fn random_edges(n: usize, m: usize, seed: u64) -> Vec<(usize, usize)> {
        let mut x = seed | 1;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as usize
        };
        (0..m).map(|_| (next() % n, next() % n)).collect()
    }

    fn pool(threads: usize) -> rayon::ThreadPool {
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .unwrap()
    }

    /// The CPU iteration as it was before #1689, sequential, except for the
    /// dangling sum, which is grouped in fixed chunks (see `SUM_CHUNK`).
    fn reference(view: &GraphView, config: &PageRankConfig) -> Vec<f64> {
        let n = view.node_count;
        let mut scores = vec![1.0 / n as f64; n];
        let mut next = vec![0.0; n];
        let d = config.damping_factor;
        let base = (1.0 - d) / n as f64;
        for _ in 0..config.iterations {
            // Chunked as the engine now sums (#1689); one chunk below 4096
            // nodes, which is the plain sequential sum.
            let dangling = if config.dangling_redistribution {
                let mut totals = Vec::new();
                for (c, chunk) in scores.chunks(4096).enumerate() {
                    let mut t = 0.0;
                    for (j, &score) in chunk.iter().enumerate() {
                        if view.out_degree(c * 4096 + j) == 0 {
                            t += score;
                        }
                    }
                    totals.push(t);
                }
                totals.iter().sum::<f64>() / n as f64
            } else {
                0.0
            };
            for (i, slot) in next.iter_mut().enumerate() {
                let mut sum = 0.0;
                for &s in view.predecessors(i) {
                    let deg = view.out_degree(s);
                    if deg > 0 {
                        sum += scores[s] / deg as f64;
                    }
                }
                *slot = base + d * (sum + dangling);
            }
            scores.copy_from_slice(&next);
        }
        scores
    }

    fn bits_by_index(view: &GraphView, scores: &HashMap<NodeId, f64>) -> Vec<u64> {
        view.index_to_node
            .iter()
            .map(|id| scores[id].to_bits())
            .collect()
    }

    #[test]
    fn scores_are_bit_identical_to_the_per_edge_loop() {
        // The CPU loop is what is bit-identical; the graphs above 1,000 nodes
        // would otherwise go to the GPU, which works in f32.
        #[cfg(feature = "gpu")]
        let _cpu = crate::gpu_dispatch::PinnedThreshold::new(
            crate::gpu_dispatch::PinnedThreshold::CPU_ONLY,
        );
        // 500 nodes is one sum chunk, 5000 and 20000 are several; the sparse
        // graphs have dangling nodes and self-loops.
        for (n, m) in [
            (500, 1500),
            (500, 400),
            (5000, 20_000),
            (5000, 3000),
            (20_000, 30_000),
        ] {
            let g = view(n, &random_edges(n, m, n as u64 + m as u64));
            for dangling in [true, false] {
                // Tolerance 0: every iteration runs, so the comparison does not
                // hinge on where the (parallel, order-free) convergence sum stops.
                let config = || PageRankConfig {
                    damping_factor: 0.85,
                    iterations: 25,
                    tolerance: 0.0,
                    dangling_redistribution: dangling,
                };
                let want: Vec<u64> = reference(&g, &config())
                    .iter()
                    .map(|x| x.to_bits())
                    .collect();
                for t in [1, 2, 3, 8, 16] {
                    let got = pool(t).install(|| page_rank(&g, config()));
                    assert_eq!(
                        bits_by_index(&g, &got),
                        want,
                        "n={n} m={m} dangling={dangling} threads={t}"
                    );
                }
            }
        }
    }

    #[test]
    fn an_odd_and_an_even_number_of_iterations_both_return_the_latest_scores() {
        // The buffers swap every iteration; after an odd count the answer sits
        // in what began as the second buffer. Both must give the reference.
        let g = view(300, &random_edges(300, 900, 5));
        for iterations in [1, 2, 3, 4] {
            let config = || PageRankConfig {
                damping_factor: 0.85,
                iterations,
                tolerance: 0.0,
                dangling_redistribution: true,
            };
            let want: Vec<u64> = reference(&g, &config())
                .iter()
                .map(|x| x.to_bits())
                .collect();
            assert_eq!(
                bits_by_index(&g, &page_rank(&g, config())),
                want,
                "iterations={iterations}"
            );
        }
    }

    #[test]
    fn a_converging_run_stops_at_the_same_iteration_at_any_thread_count() {
        // The default tolerance stops early, on a diff summed over all nodes:
        // that sum is now fixed-order, so where it stops is too.
        let g = view(20_000, &random_edges(20_000, 30_000, 21));
        let want = bits_by_index(
            &g,
            &pool(1).install(|| page_rank(&g, PageRankConfig::default())),
        );
        for t in [2, 3, 8, 16] {
            for _ in 0..3 {
                let got = pool(t).install(|| page_rank(&g, PageRankConfig::default()));
                assert_eq!(bits_by_index(&g, &got), want, "threads={t}");
            }
        }
    }

    #[test]
    fn chunked_sum_covers_every_index_once() {
        for n in [0, 1, 4095, 4096, 4097, 10_000] {
            let got = chunked_sum(n, |r| r.map(|i| i as f64).sum());
            assert_eq!(got, (0..n).map(|i| i as f64).sum::<f64>(), "n={n}");
        }
    }
}

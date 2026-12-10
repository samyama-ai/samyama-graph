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

    // 3. Iteration
    // LDBC Graphalytics spec: PR(v) = (1-d)/N + d * sum(PR(u)/out_degree(u))
    let d = config.damping_factor;
    let base_score = (1.0 - d) / n as f64;

    // Use parallel iteration for graphs with 1000+ nodes
    let use_parallel = n >= 1000;

    for iter in 0..config.iterations {
        // Compute dangling node mass if enabled
        let dangling_contrib = if config.dangling_redistribution {
            let dangling_sum: f64 = if use_parallel {
                (0..n).into_par_iter()
                    .filter(|&i| view.out_degree(i) == 0)
                    .map(|i| scores[i])
                    .sum()
            } else {
                (0..n).filter(|&i| view.out_degree(i) == 0)
                    .map(|i| scores[i])
                    .sum()
            };
            dangling_sum / n as f64
        } else {
            0.0
        };

        // Compute new scores and convergence diff in parallel
        let total_diff = if use_parallel {
            next_scores.par_iter_mut().enumerate().map(|(i, next_score)| {
                let mut sum_incoming = 0.0;
                for &source_idx in view.predecessors(i) {
                    let out_degree = view.out_degree(source_idx);
                    if out_degree > 0 {
                        sum_incoming += scores[source_idx] / out_degree as f64;
                    }
                }
                *next_score = base_score + d * (sum_incoming + dangling_contrib);
                (*next_score - scores[i]).abs()
            }).sum::<f64>()
        } else {
            let mut diff = 0.0;
            for i in 0..n {
                let mut sum_incoming = 0.0;
                for &source_idx in view.predecessors(i) {
                    let out_degree = view.out_degree(source_idx);
                    if out_degree > 0 {
                        sum_incoming += scores[source_idx] / out_degree as f64;
                    }
                }
                next_scores[i] = base_score + d * (sum_incoming + dangling_contrib);
                diff += (next_scores[i] - scores[i]).abs();
            }
            diff
        };

        // Swap buffers
        scores.copy_from_slice(&next_scores);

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

/// Symmetrised undirected adjacency with reciprocal/parallel pairs collapsed once
/// by `max` weight (matching `community_detect::adjacency`, #53) and self-loops dropped.
fn undirected_adjacency(view: &GraphView) -> Vec<Vec<(usize, f64)>> {
    let n = view.node_count;
    let mut adj: Vec<HashMap<usize, f64>> = vec![HashMap::new(); n];
    for u in 0..n {
        let lo = view.out_offsets[u];
        let hi = view.out_offsets[u + 1];
        for slot in lo..hi {
            let v = view.out_targets[slot];
            if u == v {
                continue;
            }
            let w = view.weights.as_ref().map_or(1.0, |ws| ws[slot]);
            let e = adj[u].entry(v).or_insert(0.0);
            *e = e.max(w);
            let e = adj[v].entry(u).or_insert(0.0);
            *e = e.max(w);
        }
    }
    adj.into_iter()
        .map(|m| {
            let mut v: Vec<(usize, f64)> = m.into_iter().collect();
            v.sort_unstable_by_key(|&(t, _)| t);
            v
        })
        .collect()
}

/// Undirected PageRank (#53): treats each edge as bidirectional and collapses
/// reciprocal pairs once using the `max` rule of `community_detect::adjacency`.
pub fn page_rank_undirected(
    view: &GraphView,
    config: PageRankConfig,
) -> HashMap<NodeId, f64> {
    match page_rank_undirected_with(view, config, &NoProgress) {
        Ok(scores) => scores,
        Err(_) => unreachable!("NoProgress never stops a run"),
    }
}

/// [`page_rank_undirected`], reporting progress after each iteration (#53).
pub fn page_rank_undirected_with(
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

    let adj = undirected_adjacency(view);
    let deg_weight: Vec<f64> = adj.iter().map(|nbrs| nbrs.iter().map(|&(_, w)| w).sum()).collect();

    let initial_score = 1.0 / n as f64;
    let mut scores = vec![initial_score; n];
    let mut next_scores = vec![0.0; n];

    let d = config.damping_factor;
    let base_score = (1.0 - d) / n as f64;
    let use_parallel = n >= 1000;

    for iter in 0..config.iterations {
        let dangling_contrib = if config.dangling_redistribution {
            let dangling_sum: f64 = if use_parallel {
                (0..n)
                    .into_par_iter()
                    .filter(|&i| deg_weight[i] == 0.0)
                    .map(|i| scores[i])
                    .sum()
            } else {
                (0..n)
                    .filter(|&i| deg_weight[i] == 0.0)
                    .map(|i| scores[i])
                    .sum()
            };
            dangling_sum / n as f64
        } else {
            0.0
        };

        let total_diff = if use_parallel {
            next_scores
                .par_iter_mut()
                .enumerate()
                .map(|(i, next_score)| {
                    let mut sum_incoming = 0.0;
                    for &(nbr, w) in &adj[i] {
                        let denom = deg_weight[nbr];
                        if denom > 0.0 {
                            sum_incoming += scores[nbr] * (w / denom);
                        }
                    }
                    *next_score = base_score + d * (sum_incoming + dangling_contrib);
                    (*next_score - scores[i]).abs()
                })
                .sum::<f64>()
        } else {
            let mut diff = 0.0;
            for i in 0..n {
                let mut sum_incoming = 0.0;
                for &(nbr, w) in &adj[i] {
                    let denom = deg_weight[nbr];
                    if denom > 0.0 {
                        sum_incoming += scores[nbr] * (w / denom);
                    }
                }
                next_scores[i] = base_score + d * (sum_incoming + dangling_contrib);
                diff += (next_scores[i] - scores[i]).abs();
            }
            diff
        };

        scores.copy_from_slice(&next_scores);

        if total_diff < config.tolerance {
            break;
        }

        let done = iter + 1;
        if !progress.step(done, total) && done < total {
            return Err(Stopped { done, total });
        }
    }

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
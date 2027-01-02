//! Betweenness estimated from a sample of sources (ALGO-07, #1685).
//!
//! Exact betweenness walks the graph once from **every** node. On a graph of
//! 16 million nodes and a billion edges that is 16 million walks of a billion
//! edges each, which finishes on no machine. Brandes and Pich's estimate walks
//! from `k` sources and scales the sum up.
//!
//! # Which sources
//!
//! Drawn without replacement, uniformly, from the nodes with at least one edge
//! to leave by, and scaled by how many of those there are. A node with no way
//! out reaches nothing, so its contribution is exactly zero: leaving it out
//! keeps the estimate unbiased and wastes no walk on it. In a power-law graph
//! that can be half the nodes.
//!
//! # Parallel within one walk
//!
//! [`betweenness_centrality`] runs one walk per core and holds a vector of
//! scores for each. At this size a handful of sources is all a caller asks
//! for, and a private copy per core of everything a walk needs is memory the
//! graph wants. So here one walk uses every core, a level at a time, in 28
//! bytes a node, whatever the number of sources.
//!
//! Every sum is taken by one worker over one node's neighbours in the view's
//! own order, so the answer is the same bits at any thread count.

use crate::centrality::{betweenness_centrality, Scores};
use crate::common::GraphView;
use crate::frontier::{neighbours, Direction};
use crate::neighbour_sampling::SplitMix64;
use crate::progress::{NoProgress, Progress, Stopped};
use rayon::prelude::*;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};

/// Depth of a node this walk has not reached.
const UNREACHED: u32 = u32::MAX;

/// Fewest nodes worth handing to another core.
const NODES_PER_TASK: usize = 256;

/// Walk back from the unreached nodes, instead of forward from the frontier,
/// once the frontier has more than this fraction (1 / n) of the edges left.
const BACKWARD_WHEN: usize = 4;

/// [`betweenness_centrality`] estimated from `sources` walks, chosen by `seed`.
///
/// The same scale and normalisation as the exact score. With as many sources
/// as there are nodes to walk from, it **is** the exact score.
///
/// The error falls as `1 / sqrt(sources)` and is relative to the busiest
/// nodes: the top of the ranking settles first, and the many nodes that carry
/// almost no paths are the last to be told apart.
pub fn betweenness_centrality_sampled(view: &GraphView, bidirectional: bool, sources: usize, seed: u64) -> Scores {
    betweenness_centrality_sampled_with(view, bidirectional, sources, seed, &NoProgress)
        .expect("NoProgress never stops a run")
}

/// [`betweenness_centrality_sampled`], reporting each finished walk to
/// `progress` and stopping when it answers `false`. It is also asked between
/// the levels of a walk, without advancing, because one walk of a very large
/// graph takes many seconds.
pub fn betweenness_centrality_sampled_with(
    view: &GraphView,
    bidirectional: bool,
    sources: usize,
    seed: u64,
    progress: &dyn Progress,
) -> Result<Scores, Stopped> {
    let n = view.node_count;
    let picked = betweenness_sources(view, bidirectional, sources, seed);
    let total = picked.sources.len();
    if !progress.step(0, total) {
        return Err(Stopped { done: 0, total });
    }
    if n <= 2 || total == 0 {
        return Ok(vec![0.0; n]);
    }
    if total == picked.eligible {
        let scores = betweenness_centrality(view, bidirectional);
        progress.step(total, total);
        return Ok(scores);
    }

    let mut walk = Walk::new(n);
    let mut scores = vec![0.0; n];
    for (done, &s) in picked.sources.iter().enumerate() {
        if !walk.run(view, bidirectional, s, &|| progress.step(done, total)) {
            return Err(Stopped { done, total });
        }
        walk.add_to(s, &mut scores);
        if !progress.step(done + 1, total) && done + 1 < total {
            return Err(Stopped { done: done + 1, total });
        }
    }

    let scale = picked.eligible as f64 / total as f64 / ((n - 1) as f64 * (n - 2) as f64);
    scores.par_iter_mut().for_each(|b| *b *= scale);
    Ok(scores)
}

/// The sources a sampled run walks from.
pub struct BetweennessSources {
    /// Dense indices, ascending, no repeats.
    pub sources: Vec<usize>,
    /// How many nodes had an edge to leave by, and so could have been drawn.
    pub eligible: usize,
}

/// The sources [`betweenness_centrality_sampled`] uses for these arguments.
pub fn betweenness_sources(view: &GraphView, bidirectional: bool, sources: usize, seed: u64) -> BetweennessSources {
    let can_leave =
        |u: &usize| view.out_degree(*u) > 0 || (bidirectional && view.in_degree(*u) > 0);
    let eligible = (0..view.node_count).into_par_iter().filter(can_leave).count();
    // Selection sampling (Knuth's algorithm S): one pass, uniform, no list of
    // every candidate held.
    let mut wanted = sources.min(eligible);
    let mut left = eligible;
    let mut rng = SplitMix64(seed);
    let mut picked = Vec::with_capacity(wanted);
    for u in (0..view.node_count).filter(can_leave) {
        if wanted == 0 {
            break;
        }
        if rng.below(left) < wanted {
            picked.push(u);
            wanted -= 1;
        }
        left -= 1;
    }
    BetweennessSources { sources: picked, eligible }
}

/// One breadth-first walk and its dependencies, reused from source to source.
///
/// The floats are stored as bits in atomics so that workers can fill one level
/// of a shared array. No two write the same node, and a level is read only
/// after the workers that wrote it have been joined.
struct Walk {
    depth: Vec<AtomicU32>,
    /// Shortest routes from the source to each node.
    routes: Vec<AtomicU64>,
    /// Brandes' dependency of the source on each node.
    dependency: Vec<AtomicU64>,
    /// Every reached node, level after level.
    reached: Vec<usize>,
    /// Where each level starts in `reached`, and where the last ends.
    levels: Vec<usize>,
}

fn load(cell: &AtomicU64) -> f64 {
    f64::from_bits(cell.load(Relaxed))
}

fn store(cell: &AtomicU64, value: f64) {
    cell.store(value.to_bits(), Relaxed);
}

impl Walk {
    fn new(n: usize) -> Self {
        let zeros = || (0..n).into_par_iter().map(|_| AtomicU64::new(0)).collect();
        Walk {
            depth: (0..n).into_par_iter().map(|_| AtomicU32::new(UNREACHED)).collect(),
            routes: zeros(),
            dependency: zeros(),
            reached: Vec::new(),
            levels: Vec::new(),
        }
    }

    /// Walk from `source` and settle every dependency. `false` when `go_on`
    /// said to stop.
    fn run(&mut self, view: &GraphView, bidirectional: bool, source: usize, go_on: &dyn Fn() -> bool) -> bool {
        let forward = Direction::undirected_if(bidirectional);
        let backward = Direction::into_node_unless(bidirectional);
        let ends = |u: usize| {
            view.out_degree(u) + if bidirectional { view.in_degree(u) } else { 0 }
        };

        let Walk { depth, routes, dependency, reached, levels } = self;
        reached.par_iter().with_min_len(NODES_PER_TASK).for_each(|&v| depth[v].store(UNREACHED, Relaxed));
        reached.clear();
        levels.clear();

        depth[source].store(0, Relaxed);
        store(&routes[source], 1.0);
        reached.push(source);
        levels.extend([0, 1]);
        let mut edges_left = view.edge_count() * if bidirectional { 2 } else { 1 };

        // Out from the source, one level at a time. A node's route count is
        // the sum over its neighbours one level nearer, a parallel edge
        // counting as another route, as in the exact algorithm.
        let count_routes = |v: usize, d: u32| -> f64 {
            neighbours(view, v, backward)
                .filter(|&w| depth[w].load(Relaxed) == d)
                .map(|w| load(&routes[w]))
                .sum()
        };
        for d in 0.. {
            let level = &reached[levels[d as usize]..];
            let level_edges: usize = level.par_iter().with_min_len(NODES_PER_TASK).map(|&u| ends(u)).sum();
            edges_left = edges_left.saturating_sub(level_edges);
            let next: Vec<usize> = if level_edges > edges_left / BACKWARD_WHEN {
                // Most edges lead out of this level, so ask each unreached
                // node whether it is next instead: that reads each remaining
                // edge once, and counts its routes in the same pass. The depth
                // is written afterwards, or a neighbour could read it early.
                let next: Vec<usize> = (0..view.node_count)
                    .into_par_iter()
                    .with_min_len(NODES_PER_TASK)
                    .filter(|&v| {
                        if depth[v].load(Relaxed) != UNREACHED {
                            return false;
                        }
                        let count = count_routes(v, d);
                        if count > 0.0 {
                            store(&routes[v], count);
                        }
                        count > 0.0
                    })
                    .collect();
                next.par_iter().with_min_len(NODES_PER_TASK).for_each(|&v| depth[v].store(d + 1, Relaxed));
                next
            } else {
                let next: Vec<usize> = level
                    .par_iter()
                    .with_min_len(NODES_PER_TASK)
                    .flat_map_iter(|&u| {
                        neighbours(view, u, forward).filter(|&v| {
                            depth[v].load(Relaxed) == UNREACHED
                                && depth[v].compare_exchange(UNREACHED, d + 1, Relaxed, Relaxed).is_ok()
                        })
                    })
                    .collect();
                next.par_iter()
                    .with_min_len(NODES_PER_TASK)
                    .for_each(|&v| store(&routes[v], count_routes(v, d)));
                next
            };
            if !go_on() {
                return false;
            }
            if next.is_empty() {
                break;
            }
            reached.extend_from_slice(&next);
            levels.push(reached.len());
        }

        // Back towards it. Each node gathers from the neighbours one level
        // further on, whose own dependencies are settled by then.
        for (d, bounds) in levels.windows(2).enumerate().rev() {
            let further = d as u32 + 1;
            reached[bounds[0]..bounds[1]].par_iter().with_min_len(NODES_PER_TASK).for_each(|&w| {
                let own = load(&routes[w]);
                let sum: f64 = neighbours(view, w, forward)
                    .filter(|&v| depth[v].load(Relaxed) == further)
                    .map(|v| own / load(&routes[v]) * (1.0 + load(&dependency[v])))
                    .sum();
                store(&dependency[w], sum);
            });
            if !go_on() {
                return false;
            }
        }
        true
    }

    /// Add this walk's dependencies to `scores`. The source's own is left out:
    /// it lies between no pair of others on a path that starts from it.
    fn add_to(&self, source: usize, scores: &mut [f64]) {
        scores.par_iter_mut().with_min_len(NODES_PER_TASK).enumerate().for_each(|(v, score)| {
            if v != source && self.depth[v].load(Relaxed) != UNREACHED {
                *score += load(&self.dependency[v]);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::NodeId;

    fn view(n: usize, edges: &[(usize, usize)]) -> GraphView {
        let (mut out, mut inc) = (vec![vec![]; n], vec![vec![]; n]);
        for &(u, v) in edges {
            out[u].push(v);
            inc[v].push(u);
        }
        let ids: Vec<NodeId> = (0..n as NodeId).collect();
        let index = ids.iter().map(|&id| (id, id as usize)).collect();
        GraphView::from_adjacency_list(n, ids, index, out, inc, None)
    }

    /// Hubs, parallel edges, self-loops and isolated nodes.
    fn random_edges(n: usize, m: usize, seed: u64) -> Vec<(usize, usize)> {
        let mut rng = SplitMix64(seed);
        (0..m)
            .map(|_| {
                let hub = rng.below(n) * rng.below(n) / n;
                (hub, rng.below(n))
            })
            .collect()
    }

    fn assert_close(got: &[f64], want: &[f64], context: &str) {
        for (i, (g, w)) in got.iter().zip(want).enumerate() {
            assert!((g - w).abs() <= 1e-12 + w.abs() * 1e-10, "{context}, node {i}: {g} vs {w}");
        }
    }

    /// The level-by-level walk against the exact algorithm's own machinery:
    /// every eligible source walked, one by one, must add up to it.
    #[test]
    fn walking_every_source_adds_up_to_the_exact_score() {
        for seed in 0..40 {
            let n = 3 + (seed as usize * 13) % 120;
            // From sparse (long, thin walks) to dense (both directions used).
            let v = view(n, &random_edges(n, n * (1 + seed as usize % 9) / 2, seed));
            for bidirectional in [true, false] {
                let picked = betweenness_sources(&v, bidirectional, n, 0);
                assert_eq!(picked.sources.len(), picked.eligible);
                let mut walk = Walk::new(n);
                let mut scores = vec![0.0; n];
                for &s in &picked.sources {
                    assert!(walk.run(&v, bidirectional, s, &|| true));
                    walk.add_to(s, &mut scores);
                }
                let scale = 1.0 / ((n - 1) as f64 * (n - 2) as f64);
                scores.iter_mut().for_each(|s| *s *= scale);
                let exact = betweenness_centrality(&v, bidirectional);
                assert_close(&scores, &exact, &format!("seed {seed}, bidirectional {bidirectional}"));
            }
        }
    }

    #[test]
    fn as_many_sources_as_nodes_is_the_exact_score() {
        let v = view(50, &random_edges(50, 120, 3));
        for k in [50, 51, usize::MAX] {
            assert_eq!(betweenness_centrality_sampled(&v, true, k, 1), betweenness_centrality(&v, true));
        }
    }

    /// Averaged over every possible single source, the estimate is the exact
    /// score. This is what "unbiased" means, and it is what the scale by
    /// eligible sources (not by all nodes) has to get right.
    #[test]
    fn the_estimate_is_unbiased_when_some_nodes_reach_nothing() {
        // 5, 6 and 7 are isolated; directed, 4 has no way out either.
        let v = view(8, &[(0, 1), (1, 2), (2, 3), (3, 4), (0, 2), (1, 4)]);
        for bidirectional in [true, false] {
            let exact = betweenness_centrality(&v, bidirectional);
            let eligible = betweenness_sources(&v, bidirectional, 0, 0).eligible;
            assert_eq!(eligible, if bidirectional { 5 } else { 4 });
            let mut by_source: std::collections::BTreeMap<usize, Scores> = Default::default();
            for seed in 0..200 {
                let s = betweenness_sources(&v, bidirectional, 1, seed).sources[0];
                by_source.entry(s).or_insert_with(|| betweenness_centrality_sampled(&v, bidirectional, 1, seed));
            }
            assert_eq!(by_source.len(), eligible, "every eligible source is drawn by some seed");
            let mean: Vec<f64> =
                (0..8).map(|i| by_source.values().map(|s| s[i]).sum::<f64>() / eligible as f64).collect();
            assert_close(&mean, &exact, "mean over sources");
        }
    }

    #[test]
    fn sources_are_distinct_seeded_and_able_to_leave() {
        let v = view(300, &random_edges(300, 200, 9));
        let a = betweenness_sources(&v, false, 20, 1);
        assert_eq!(a.sources.len(), 20);
        assert!(a.sources.windows(2).all(|w| w[0] < w[1]));
        assert!(a.sources.iter().all(|&s| v.out_degree(s) > 0));
        assert_eq!(a.sources, betweenness_sources(&v, false, 20, 1).sources);
        assert_ne!(a.sources, betweenness_sources(&v, false, 20, 2).sources);
    }

    #[test]
    fn the_same_bits_at_any_thread_count() {
        let v = view(3000, &random_edges(3000, 24_000, 4));
        let run = |threads: usize| {
            let pool = rayon::ThreadPoolBuilder::new().num_threads(threads).build().unwrap();
            let scores = pool.install(|| betweenness_centrality_sampled(&v, true, 12, 5));
            scores.into_iter().map(f64::to_bits).collect::<Vec<_>>()
        };
        let one = run(1);
        assert_eq!(run(4), one);
        assert_eq!(run(13), one);
    }

    #[test]
    fn a_sample_finds_the_bridge() {
        // Two cliques of 20 joined through node 40 only.
        let mut edges = vec![(0, 40), (40, 20)];
        for c in [0, 20] {
            for i in 0..20 {
                edges.extend((i + 1..20).map(|j| (c + i, c + j)));
            }
        }
        let scores = betweenness_centrality_sampled(&view(41, &edges), true, 8, 42);
        let top = (0..41).max_by(|&a, &b| scores[a].total_cmp(&scores[b])).unwrap();
        assert!([0, 20, 40].contains(&top), "{scores:?}");
        assert!(scores[40] > 10.0 * scores[1], "{scores:?}");
    }

    #[test]
    fn nothing_to_walk_scores_zero() {
        assert_eq!(betweenness_centrality_sampled(&view(0, &[]), true, 5, 1), Vec::<f64>::new());
        assert_eq!(betweenness_centrality_sampled(&view(4, &[]), true, 5, 1), vec![0.0; 4]);
        assert_eq!(betweenness_centrality_sampled(&view(4, &[(0, 1)]), true, 0, 1), vec![0.0; 4]);
    }

    /// Answers `false` from the `stop_on`-th report on.
    struct StopOn(std::cell::Cell<usize>);
    impl Progress for StopOn {
        fn step(&self, _: usize, _: usize) -> bool {
            self.0.set(self.0.get().saturating_sub(1));
            self.0.get() > 0
        }
    }

    #[test]
    fn a_run_stops_before_between_and_inside_walks() {
        // A path: one walk has many levels, so many places to stop.
        let path: Vec<_> = (0..30).map(|i| (i, i + 1)).collect();
        let v = view(31, &path);
        let stopped = |on| betweenness_centrality_sampled_with(&v, true, 3, 1, &StopOn(std::cell::Cell::new(on)));
        assert_eq!(stopped(1), Err(Stopped { done: 0, total: 3 }));
        assert_eq!(stopped(4), Err(Stopped { done: 0, total: 3 }), "inside the first walk");
        assert!(matches!(stopped(80), Err(Stopped { done: 1.., total: 3 })), "{:?}", stopped(80));
        assert!(stopped(usize::MAX).is_ok());
    }
}

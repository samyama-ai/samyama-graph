//! Degree, closeness and betweenness centrality (ALGO-01).
//!
//! Three answers to "which nodes matter", and they disagree on purpose:
//!
//! * **degree** — how many neighbours. Local, O(1) per node, and often
//!   enough.
//! * **closeness** — how near everything else is. Finds the well-placed node.
//! * **betweenness** — how much traffic must pass through. Finds the
//!   *bottleneck*, which is frequently a low-degree node the other two miss:
//!   the single bridge between two clusters has degree 2.
//!
//! All three are computed against NetworkX's own definitions and checked
//! against its recorded answers, because "betweenness" without a normalisation
//! convention is not a number anyone can compare.
//!
//! # Shared machinery
//!
//! Closeness and betweenness both need single-source shortest paths from every
//! node; `bfs_sssp` is that one traversal, and betweenness additionally uses
//! the shortest-path *counts* and predecessor lists it already computes.
//! Writing a second BFS for the second algorithm is how two algorithms come to
//! disagree about whether an unreachable node is at distance infinity or zero.
//!
//! # The `bidirectional` flag, which is easy to get wrong
//!
//! A `GraphView` can represent an undirected graph two ways, and the caller
//! knows which one it built:
//!
//! * **each edge stored once** -- pass `true`, and the traversal walks
//!   successors *and* predecessors to recover both directions.
//! * **each edge stored twice**, once per direction -- pass `false`, because
//!   the successors already are the full neighbourhood.
//!
//! Passing `true` to a view that already stores both directions visits every
//! neighbour twice. Distances survive that; **shortest-path counts do not**,
//! so betweenness comes back wrong while degree and closeness look fine. The
//! flag is named for the *traversal* rather than for the graph for exactly
//! that reason.
//!
//! **Two functions here ignore it.** `degree_centrality` always sums out-degree
//! and in-degree, and `core_number` always peels on that same combined degree;
//! both take the parameter and discard it (`let _ = bidirectional;`). Passing
//! either value changes nothing, so a caller tuning the flag to fix a degree
//! result is tuning something that is not read.

use crate::common::{GraphView, NodeId};
use crate::frontier::{self, Bfs, Direction, Visit};
use rayon::prelude::*;

/// A centrality score per node, in the view's dense index order.
pub type Scores = Vec<f64>;

/// Single-source shortest paths on an unweighted graph, for Brandes.
///
/// `sigma` is the number of shortest paths from the source to each node and
/// `preds` each node's predecessors on them; `bfs.reached()` is the discovery
/// order betweenness walks backwards. Every edge the walk examines is seen, so
/// a second route of the same length -- a parallel edge included -- adds to
/// `sigma` rather than being skipped as a duplicate.
struct Sssp {
    sigma: Vec<f64>,
    preds: Vec<Vec<usize>>,
}

impl Sssp {
    fn new(n: usize) -> Self {
        Sssp {
            sigma: vec![0.0; n],
            preds: vec![Vec::new(); n],
        }
    }

    /// Back to all-zero, touching only the nodes the last walk reached.
    ///
    /// Reusing one `Sssp` per worker instead of allocating `n` vectors per
    /// source is what lets betweenness scale (#1689): with a fresh allocation
    /// per source the workers queue on the allocator, not on the graph. The
    /// predecessor lists keep their capacity, so the next source pushes into
    /// memory it already owns.
    fn reset(&mut self, reached: &[usize]) {
        for &v in reached {
            self.sigma[v] = 0.0;
            self.preds[v].clear();
        }
    }
}

/// Fill `s`, which must be all-zero (fresh, or [`Sssp::reset`] since its last
/// use), with the shortest paths from `source`.
fn bfs_sssp(view: &GraphView, bfs: &mut Bfs, s: &mut Sssp, source: usize, bidirectional: bool) {
    s.sigma[source] = 1.0;
    // An undirected reading walks both directions. The CSR stores each
    // undirected edge once, in whichever direction it was created, so
    // ignoring `in_sources` would silently make the graph directed and every
    // score would be of a different graph.
    let dir = Direction::undirected_if(bidirectional);
    bfs.walk(&[source], |v, _| frontier::neighbours(view, v, dir), |e| {
        if e.is_shortest() {
            s.sigma[e.to] += s.sigma[e.from];
            s.preds[e.to].push(e.from);
        }
        Visit::Continue
    });
}

/// Degree centrality: neighbours divided by the most a node could have.
///
/// NetworkX normalises by `n - 1` for both directed and undirected, so a
/// complete graph scores 1.0 everywhere.
pub fn degree_centrality(view: &GraphView, bidirectional: bool) -> Scores {
    let n = view.node_count;
    if n <= 1 {
        return vec![0.0; n];
    }
    let denom = (n - 1) as f64;
    // In *plus* out, whichever way the flag reads, because that is the set of
    // neighbours the traversal would visit -- and it is also NetworkX's
    // `degree_centrality`, which is total degree on a directed graph too
    // (`in_degree_centrality` and `out_degree_centrality` are separate
    // functions). Using out-degree alone produced a plausible ranking of a
    // different quantity, and only the parity check said so.
    //
    // A view that stores each undirected edge *twice* would double this, and
    // there is deliberately no attempt to detect that: the only signal
    // available is that every node has equal in- and out-degree, which is also
    // true of a perfectly balanced directed graph. Sniffing it would silently
    // halve that graph's scores. The storage convention is the caller's to
    // state -- see the note on `bidirectional` at the top of this module --
    // and a view built by `build_view` stores each edge once.
    let _ = bidirectional;
    (0..n)
        .map(|i| (view.out_degree(i) + view.in_degree(i)) as f64 / denom)
        .collect()
}

/// Closeness centrality, with NetworkX's disconnected-graph convention.
///
/// The convention is the whole subtlety. For a node that cannot reach
/// everything, NetworkX scales by the fraction of the graph it *can* reach:
///
/// ```text
/// C(v) = (reachable - 1) / total_distance  *  (reachable - 1) / (n - 1)
/// ```
///
/// Without the second factor a node in a tiny isolated component scores
/// **1.0** -- perfectly central, in a component of two -- and outranks a
/// genuinely central node in the main component. That is not a rounding
/// difference; it inverts the answer.
///
/// Note NetworkX measures *incoming* distance on a directed graph: how easily
/// the node is reached, not how easily it reaches. Getting that backwards
/// produces a plausible ranking of the wrong quantity.
pub fn closeness_centrality(view: &GraphView, bidirectional: bool) -> Scores {
    let n = view.node_count;
    let mut out = vec![0.0; n];
    if n <= 1 {
        return out;
    }
    // Distances *into* v: the reversed traversal on a directed view.
    let dir = Direction::into_node_unless(bidirectional);
    // Each node's score reads only its own BFS, so the nodes are independent
    // and run on every core (ALGO-09, #1689). One `Bfs` per worker, reused
    // across the nodes that worker takes, as the sequential loop reused one.
    // Integer sums and a fixed formula per node: the answer is bit-for-bit the
    // sequential one, whatever the thread count.
    out.par_iter_mut().enumerate().for_each_init(
        || frontier::Bfs::new(n),
        |bfs, (v, slot)| {
            bfs.distances(view, v, dir);
            let (mut total, mut reachable) = (0usize, 0usize);
            for u in (0..n).filter(|&u| u != v) {
                if let Some(d) = bfs.depth(u) {
                    total += d;
                    reachable += 1;
                }
            }
            if total > 0 && reachable > 0 {
                let closeness = reachable as f64 / total as f64;
                *slot = closeness * (reachable as f64 / (n - 1) as f64);
            }
        },
    );
    out
}

/// Betweenness centrality by Brandes' algorithm, normalised as NetworkX does.
///
/// The fraction of shortest paths between all other pairs that run through
/// each node. Brandes computes it in O(VE) rather than the O(V^3) of counting
/// pairs directly, by accumulating a dependency backwards along each BFS:
///
/// ```text
/// delta[v] = sum over w with v as predecessor of
///              (sigma[v] / sigma[w]) * (1 + delta[w])
/// ```
///
/// Normalisation follows NetworkX exactly: divide by `(n-1)(n-2)`, **and do
/// not halve for an undirected graph.**
///
/// That last point is worth stating because it is not the natural reading. An
/// undirected BFS from every source visits each pair from both ends, so
/// halving looks obviously right, and I wrote it that way first. NetworkX's
/// normalised undirected score is therefore twice the fraction-of-pairs
/// quantity -- their convention, and the one a user comparing against them
/// expects. Only the parity check found it: the two differ by exactly 2, which
/// is a factor no eyeball on a plausible-looking ranking would catch.
///
/// An unnormalised score differs by a factor of tens of thousands on a graph
/// of any size, so "betweenness" without a stated convention is not comparable
/// to anything.
pub fn betweenness_centrality(view: &GraphView, bidirectional: bool) -> Scores {
    betweenness_in_batches(view, bidirectional, sources_per_batch(view.node_count))
}

/// [`betweenness_centrality`] holding `batch` sources' vectors at a time.
/// Separate so the tests can prove the batch size never reaches the answer.
fn betweenness_in_batches(view: &GraphView, bidirectional: bool, batch: usize) -> Scores {
    let n = view.node_count;
    let mut bc = vec![0.0; n];
    if n <= 2 {
        return bc;
    }

    // Parallel over sources, in batches (ALGO-09, #1689). Each source's
    // dependency vector is independent of every other source's, so a batch of
    // them is computed on every core at once.
    //
    // The sum is where parallelism usually costs exactness. `bc[w]` is a float
    // total over sources, and adding the same terms in a different order gives
    // a different last bit -- which `frontier_parity_tests` would catch, and a
    // caller comparing two runs would see as a changed answer. So the terms are
    // never reordered: the batch's vectors are kept, and each `bc[w]` adds its
    // terms in source order, `s = 0, 1, 2, ...`, exactly as the sequential loop
    // did. Parallelism there is over `w`, which no two workers share. The batch
    // size changes only memory, never the answer.
    //
    // Every buffer is allocated once: the batch's dependency vectors here, and
    // one BFS plus one `Sssp` per worker, reused for every source it takes.
    let batch = batch.max(1).min(n);
    let mut deltas: Vec<Vec<f64>> = vec![vec![0.0; n]; batch];
    let mut start = 0;
    while start < n {
        let end = (start + batch).min(n);
        let used = &mut deltas[..end - start];
        used.par_iter_mut().zip(start..end).for_each_init(
            || (frontier::Bfs::new(n), Sssp::new(n)),
            |(bfs, sssp), (delta, s)| source_dependency(view, bfs, sssp, s, bidirectional, delta),
        );
        let used = &deltas[..end - start];
        bc.par_iter_mut().enumerate().for_each(|(w, b)| {
            for delta in used {
                *b += delta[w];
            }
        });
        start = end;
    }

    let scale = 1.0 / ((n - 1) as f64 * (n - 2) as f64);
    for b in bc.iter_mut() {
        *b *= scale;
    }
    bc
}

/// Upper bound on the floats one betweenness batch holds: 32M, 256 MiB.
const BATCH_FLOATS: usize = 32 * 1024 * 1024;

/// How many sources' dependency vectors to hold at once.
///
/// Enough to keep every worker busy several times over, and no more than
/// [`BATCH_FLOATS`] allows for a graph of `n` nodes. It only bounds memory:
/// the answer does not depend on it (see [`betweenness_centrality`]).
fn sources_per_batch(n: usize) -> usize {
    let wanted = rayon::current_num_threads().max(1) * 4;
    wanted.min(BATCH_FLOATS / n.max(1)).max(1)
}

/// One source's Brandes dependency on every node, written into `delta`:
/// `delta[w]` is `delta_s(w)`, and the source's own entry is zero because a
/// node lies on no path from itself.
///
/// A node the source does not reach gets `0.0`; adding it changes no sum,
/// which is what lets the caller add whole vectors where the sequential loop
/// added only reached nodes. `sssp` must be all-zero on entry and is left
/// all-zero on return.
fn source_dependency(
    view: &GraphView,
    bfs: &mut Bfs,
    sssp: &mut Sssp,
    s: usize,
    bidirectional: bool,
    delta: &mut [f64],
) {
    bfs_sssp(view, bfs, sssp, s, bidirectional);
    delta.fill(0.0);
    // Backwards through the BFS order: a node's dependency is complete only
    // once every node further from the source has been settled.
    for &w in bfs.reached().iter().rev() {
        let coeff = (1.0 + delta[w]) / sssp.sigma[w];
        for &v in &sssp.preds[w] {
            delta[v] += sssp.sigma[v] * coeff;
        }
    }
    delta[s] = 0.0;
    sssp.reset(bfs.reached());
}

/// Pair a score vector with node ids, largest first.
///
/// Ties break by node id so two runs agree; an unstable order here shows up as
/// a different "most central node" on each run.
pub fn ranked(view: &GraphView, scores: &Scores) -> Vec<(NodeId, f64)> {
    let mut out: Vec<(NodeId, f64)> = scores
        .iter()
        .enumerate()
        .map(|(i, &s)| (view.index_to_node[i], s))
        .collect();
    out.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal).then(a.0.cmp(&b.0)));
    out
}

/// Harmonic centrality: the sum of reciprocal distances to every other node.
///
/// The repair for closeness on a disconnected graph. Closeness divides by a
/// *total* distance, so an unreachable node makes the sum infinite and the
/// whole score collapses -- which is why [`closeness_centrality`] needs
/// NetworkX's reachable-fraction convention to say anything at all. Harmonic
/// sums `1/d` instead, and an unreachable node contributes `1/inf = 0`. No
/// convention needed, and no special case.
///
/// Unnormalised, as NetworkX leaves it: the raw sum, not divided by `n - 1`.
///
/// Direction follows closeness: distances *into* the node on a directed graph.
pub fn harmonic_centrality(view: &GraphView, bidirectional: bool) -> Scores {
    let n = view.node_count;
    let mut out = vec![0.0; n];
    let dir = Direction::into_node_unless(bidirectional);
    let mut bfs = frontier::Bfs::new(n);
    for (v, score) in out.iter_mut().enumerate() {
        bfs.distances(view, v, dir);
        // In index order, as before: the order of a float sum is part of
        // the answer.
        *score = (0..n)
            .filter(|&u| u != v)
            .filter_map(|u| bfs.depth(u))
            .filter(|&d| d > 0)
            .map(|d| 1.0 / d as f64)
            .sum();
    }
    out
}

/// Core number: the largest `k` for which a node survives in the k-core.
///
/// Computed by peeling. Repeatedly remove the lowest-degree node; its core
/// number is the highest degree seen so far, which is what makes this O(E)
/// rather than a search over `k`. The running maximum is the subtle part: a
/// node removed later cannot have a *lower* core number than one removed
/// earlier, so the value is the max of its degree-at-removal and everything
/// peeled before it.
///
/// Undirected by definition: a k-core is defined on degree, and NetworkX takes
/// that as in- **plus** out-degree even on a directed graph. So both
/// directions are always walked, and `bidirectional` is not consulted at all.
///
/// Following the flag instead -- successors only, on a directed view -- gave a
/// core number three too low on the reference graph. The doc comment said
/// "undirected by definition" while the code branched on direction anyway,
/// which is the sort of disagreement a parity check exists to find.
///
/// Like `degree_centrality`, this counts `out + in` without deduplicating, so
/// the caller's storage convention matters: a view holding each undirected
/// edge twice would double every degree. `build_view` stores each edge once.
pub fn core_number(view: &GraphView, _bidirectional: bool) -> Vec<usize> {
    let n = view.node_count;
    let neighbours = |i: usize| -> Vec<usize> {
        let mut v: Vec<usize> = view.successors(i).to_vec();
        v.extend_from_slice(view.predecessors(i));
        // **Not** deduplicated. NetworkX's degree on a directed graph is
        // in-degree *plus* out-degree, so a reciprocal pair `a -> b` and
        // `b -> a` counts as two, not one. Collapsing them to a single
        // neighbour gave a core number one too low on the directed reference
        // graph while agreeing on both undirected ones -- exactly the shape of
        // a bug that a single-graph check would have missed.
        //
        // The peel is consistent with that: a multi-edge neighbour appears
        // twice in this list and is decremented twice when the far end is
        // removed, which is what it means for two edges to disappear.
        //
        // A self-loop is not a neighbour under any reading, and NetworkX
        // refuses a graph containing one outright.
        v.retain(|&u| u != i);
        v
    };

    let mut deg: Vec<usize> = (0..n).map(|i| neighbours(i).len()).collect();
    let mut core = vec![0usize; n];
    let mut removed = vec![false; n];

    // Batagelj-Zaversnik, exactly. Repeatedly remove a node of minimum current
    // degree; its core number is the running maximum of the degrees at
    // removal. Because the minimum is always taken, that sequence is
    // non-decreasing, and the running maximum is what makes a node peeled
    // later inherit the level rather than reporting its own reduced degree.
    //
    // An earlier version also pushed `core[v]` onto each surviving neighbour.
    // That is not part of the algorithm, and it inflated the answer on a
    // directed graph while agreeing on every undirected one -- so the
    // undirected reference agreed and only the directed graph disagreed.
    let mut k = 0usize;
    for _ in 0..n {
        let Some(v) = (0..n).filter(|&i| !removed[i]).min_by_key(|&i| deg[i]) else {
            break;
        };
        k = k.max(deg[v]);
        core[v] = k;
        removed[v] = true;
        for u in neighbours(v) {
            if !removed[u] {
                deg[u] = deg[u].saturating_sub(1);
            }
        }
    }
    core
}

/// Eigenvector centrality by power iteration.
///
/// A node is important in proportion to the importance of what points at it,
/// which is PageRank without the damping factor or the teleport. That makes it
/// sharper on a well-connected graph and undefined on some others -- a graph
/// with no edges has no principal eigenvector, and power iteration on it
/// simply does not converge.
///
/// Returns `None` rather than a plausible-looking vector when it does not
/// converge in `max_iter`. A non-converged iterate is still a normalised
/// vector of the right shape, and handing it back is how a number that means
/// nothing gets published.
///
/// Normalised to unit L2 norm, as NetworkX does.
pub fn eigenvector_centrality(
    view: &GraphView,
    bidirectional: bool,
    max_iter: usize,
    tol: f64,
) -> Option<Scores> {
    let n = view.node_count;
    if n == 0 {
        return Some(Vec::new());
    }
    let mut x = vec![1.0 / (n as f64).sqrt(); n];
    for _ in 0..max_iter {
        let mut next = vec![0.0; n];
        // x[v] gets the mass of everything pointing *at* v, which is the
        // convention NetworkX uses for a directed graph.
        for u in 0..n {
            for &v in view.successors(u) {
                next[v] += x[u];
            }
            if bidirectional {
                for &v in view.predecessors(u) {
                    next[v] += x[u];
                }
            }
        }
        let norm = next.iter().map(|v| v * v).sum::<f64>().sqrt();
        if norm == 0.0 {
            return None;
        }
        for v in next.iter_mut() {
            *v /= norm;
        }
        let delta: f64 = next.iter().zip(&x).map(|(a, b)| (a - b).abs()).sum();
        x = next;
        // NetworkX's test is `sum |x_i - x_last_i| < n * tol`.
        if delta < n as f64 * tol {
            return Some(x);
        }
    }
    None
}

#[cfg(test)]
mod parallel_tests {
    //! ALGO-09 (#1689): closeness and betweenness now run on every core. These
    //! prove the parallel versions give the *same bits* as the sequential loops
    //! they replaced, whatever the thread count or batch size.
    use super::*;
    use std::collections::HashMap;

    fn view(n: usize, edges: &[(usize, usize)]) -> GraphView {
        let index_to_node: Vec<NodeId> = (0..n as NodeId).collect();
        let node_to_index: HashMap<NodeId, usize> = (0..n).map(|i| (i as NodeId, i)).collect();
        let (mut out, mut inc) = (vec![Vec::new(); n], vec![Vec::new(); n]);
        for &(a, b) in edges {
            out[a].push(b);
            inc[b].push(a);
        }
        GraphView::from_adjacency_list(n, index_to_node, node_to_index, out, inc, None)
    }

    /// Pseudo-random edges with repeats, self-loops and isolated nodes.
    fn random_view(n: usize, m: usize, seed: u64) -> GraphView {
        let mut x = seed | 1;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as usize
        };
        let edges: Vec<(usize, usize)> = (0..m).map(|_| (next() % n, next() % n)).collect();
        view(n, &edges)
    }

    fn graphs() -> Vec<GraphView> {
        vec![
            random_view(40, 90, 3),
            random_view(60, 70, 11), // sparse: several components
            random_view(25, 200, 5), // dense, many parallel edges
            view(5, &[(0, 1), (1, 2), (2, 3), (3, 4)]),
            view(3, &[]),
        ]
    }

    /// The sequential closeness loop as it was before #1689.
    fn closeness_sequential(view: &GraphView, bidirectional: bool) -> Scores {
        let n = view.node_count;
        let mut out = vec![0.0; n];
        if n <= 1 {
            return out;
        }
        let dir = Direction::into_node_unless(bidirectional);
        let mut bfs = frontier::Bfs::new(n);
        for (v, slot) in out.iter_mut().enumerate() {
            bfs.distances(view, v, dir);
            let (mut total, mut reachable) = (0usize, 0usize);
            for u in (0..n).filter(|&u| u != v) {
                if let Some(d) = bfs.depth(u) {
                    total += d;
                    reachable += 1;
                }
            }
            if total > 0 && reachable > 0 {
                let closeness = reachable as f64 / total as f64;
                *slot = closeness * (reachable as f64 / (n - 1) as f64);
            }
        }
        out
    }

    /// The sequential Brandes loop as it was before #1689.
    fn betweenness_sequential(view: &GraphView, bidirectional: bool) -> Scores {
        let n = view.node_count;
        let mut bc = vec![0.0; n];
        if n <= 2 {
            return bc;
        }
        let mut bfs = frontier::Bfs::new(n);
        for s in 0..n {
            let mut sssp = Sssp::new(n);
            bfs_sssp(view, &mut bfs, &mut sssp, s, bidirectional);
            let mut delta = vec![0.0; n];
            for &w in bfs.reached().iter().rev() {
                let coeff = (1.0 + delta[w]) / sssp.sigma[w];
                for &v in &sssp.preds[w] {
                    delta[v] += sssp.sigma[v] * coeff;
                }
                if w != s {
                    bc[w] += delta[w];
                }
            }
        }
        let scale = 1.0 / ((n - 1) as f64 * (n - 2) as f64);
        for b in bc.iter_mut() {
            *b *= scale;
        }
        bc
    }

    fn bits(v: &[f64]) -> Vec<u64> {
        v.iter().map(|x| x.to_bits()).collect()
    }

    fn pool(threads: usize) -> rayon::ThreadPool {
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .unwrap()
    }

    #[test]
    fn closeness_is_bit_identical_to_the_sequential_loop_at_any_thread_count() {
        for g in graphs() {
            for b in [true, false] {
                let want = bits(&closeness_sequential(&g, b));
                for t in [1, 2, 3, 8] {
                    let got = pool(t).install(|| closeness_centrality(&g, b));
                    assert_eq!(bits(&got), want, "threads={t} bidirectional={b}");
                }
            }
        }
    }

    #[test]
    fn betweenness_is_bit_identical_to_the_sequential_loop_at_any_thread_count() {
        for g in graphs() {
            for b in [true, false] {
                let want = bits(&betweenness_sequential(&g, b));
                for t in [1, 2, 3, 8] {
                    let got = pool(t).install(|| betweenness_centrality(&g, b));
                    assert_eq!(bits(&got), want, "threads={t} bidirectional={b}");
                }
            }
        }
    }

    #[test]
    fn betweenness_batch_size_never_changes_the_answer() {
        for g in graphs() {
            let n = g.node_count;
            for b in [true, false] {
                let want = bits(&betweenness_sequential(&g, b));
                // 0 is clamped to 1; n + 5 is one batch larger than the graph.
                for batch in [0, 1, 2, 7, n, n + 5] {
                    let got = betweenness_in_batches(&g, b, batch);
                    assert_eq!(bits(&got), want, "batch={batch} bidirectional={b}");
                }
            }
        }
    }

    #[test]
    fn source_dependency_leaves_the_source_and_unreached_nodes_at_zero() {
        // 0 -> 1 -> 2, and 3 unreachable from 0.
        let g = view(4, &[(0, 1), (1, 2)]);
        let mut bfs = frontier::Bfs::new(4);
        let mut sssp = Sssp::new(4);
        // A stale buffer: every entry must be overwritten, not added to.
        let mut d = vec![9.0; 4];
        source_dependency(&g, &mut bfs, &mut sssp, 0, false, &mut d);
        assert_eq!(
            d,
            vec![0.0, 1.0, 0.0, 0.0],
            "source, unreached and leaf are zero"
        );
    }

    #[test]
    fn a_reused_sssp_is_left_all_zero_so_the_next_source_starts_clean() {
        let g = random_view(30, 80, 13);
        let mut bfs = frontier::Bfs::new(30);
        let mut sssp = Sssp::new(30);
        let mut d = vec![0.0; 30];
        for s in 0..30 {
            source_dependency(&g, &mut bfs, &mut sssp, s, true, &mut d);
            assert!(
                sssp.sigma.iter().all(|&x| x == 0.0),
                "sigma left dirty after {s}"
            );
            assert!(
                sssp.preds.iter().all(Vec::is_empty),
                "preds left dirty after {s}"
            );
        }
    }

    #[test]
    fn batch_size_respects_the_memory_cap_and_is_never_zero() {
        assert!(sources_per_batch(10) >= 1);
        assert!(sources_per_batch(0) >= 1);
        let huge = BATCH_FLOATS * 4;
        assert_eq!(
            sources_per_batch(huge),
            1,
            "past the cap, one source at a time"
        );
        let n = 1_000_000;
        assert!(sources_per_batch(n) * n <= BATCH_FLOATS);
    }
}

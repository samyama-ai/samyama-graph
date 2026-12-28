//! Community detection: Louvain, label propagation, and modularity (ALGO-01).
//!
//! `cdlp` already exists and is LDBC's *deterministic* label propagation,
//! specified so Graphalytics can compare engines. These are the two a user
//! reaches for instead:
//!
//! * **Louvain** optimises modularity directly and finds the community
//!   structure people mean when they say "communities". It is the standard.
//! * **Modularity** scores a partition, whoever produced it — so a caller can
//!   compare Louvain's answer against their own labels.
//!
//! There is deliberately **no second label-propagation implementation here.**
//! One was written and then deleted: a deterministic label propagation
//! collapses every connected graph to a single community, which is inherent
//! to the variant rather than a bug, and it scored Q = 0 where Louvain scored
//! 0.357 on the same graph. `cdlp` already is label propagation — LDBC's,
//! specified so Graphalytics can compare engines — so `algo.labelPropagation`
//! is routed there. Shipping a second, worse one to raise an algorithm count
//! would be padding.
//!
//! # Determinism
//!
//! Louvain is order-sensitive: the community a node lands in can
//! depend on which neighbour it examined first. Left to a hash set's
//! iteration order that makes two runs over the same graph disagree, which
//! reads to a user as the data having changed.
//!
//! So node order is the view's index order everywhere, and ties break by the
//! smallest community id. That costs nothing and makes the result
//! reproducible, which matters more here than in most algorithms because the
//! answer is a *labelling* and any relabelling looks like a different answer.

use std::collections::HashMap;

use crate::common::{GraphView, NodeId};
use crate::progress::{NoProgress, Progress, Stopped};
use crate::undirected::{narrow, RowBuffer, Seen, Tally, Undirected};
use rayon::prelude::*;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A partition: community id per node, in the view's index order.
pub type Communities = Vec<usize>;

/// Modularity of a partition, Newman's Q.
///
/// The fraction of edges inside communities, minus what that fraction would be
/// if the same degrees were wired at random. Positive means the partition finds
/// more internal structure than chance; around zero means it finds none.
///
/// Scoring a partition rather than producing one, so a caller can compare
/// Louvain's answer against labels they already have — which is the only way
/// to tell whether a community algorithm is telling them something they did
/// not know.
pub fn modularity(view: &GraphView, communities: &[usize]) -> Option<f64> {
    if communities.len() != view.node_count {
        return None;
    }
    let graph = Undirected::of(view);
    let (deg, two_m) = graph.degrees();
    let within = |u: usize, buffer: &mut RowBuffer, add: &mut dyn FnMut(f64)| {
        graph.for_each_sorted(u, buffer, |v, w| {
            if communities[v] == communities[u] {
                add(w);
            }
        });
    };
    let inside: f64 = if view.weights.is_none() {
        // Whole numbers, so the order they are added in cannot show.
        (0..deg.len())
            .into_par_iter()
            .with_min_len(256)
            .map_init(RowBuffer::default, |buffer, u| {
                let mut count = 0u64;
                within(u, buffer, &mut |_| count += 1);
                count
            })
            .sum::<u64>() as f64
    } else {
        let (mut sum, mut buffer) = (0.0, RowBuffer::default());
        for u in 0..deg.len() {
            within(u, &mut buffer, &mut |w| sum += w);
        }
        sum
    };
    let mut tot: HashMap<usize, f64> = HashMap::new();
    for (&c, d) in communities.iter().zip(&deg) {
        *tot.entry(c).or_insert(0.0) += d;
    }
    if two_m == 0.0 {
        return None; // no edges: modularity is 0/0, not 0
    }
    // Summed over communities in id order, not `HashMap` order. Rust seeds its
    // hasher per process, floating-point addition is not associative, and the
    // 120-node reference graph produced a Q differing in the last bit between
    // runs. Q is compared against a recorded reference with a 1e-9 tolerance,
    // so nothing was going to catch this by comparing answers -- only by
    // running the same input twice and diffing bit for bit.
    let mut communities: Vec<(usize, f64)> = tot.into_iter().collect();
    communities.sort_unstable_by_key(|&(c, _)| c);
    let q: f64 = inside / two_m
        - communities.iter().map(|&(_, t)| (t / two_m) * (t / two_m)).sum::<f64>();
    Some(q)
}

/// Louvain: greedily move nodes to the neighbouring community that gains the
/// most modularity, then contract and repeat.
///
/// Returns the partition of the *original* nodes, with community ids
/// renumbered from zero in order of first appearance so two runs produce
/// identical labels rather than a relabelling of the same partition.
pub fn louvain(view: &GraphView, max_passes: usize) -> Communities {
    louvain_with(view, max_passes, &NoProgress).expect("NoProgress never stops a run")
}

/// Local-move sweeps Louvain makes per pass, at most; it stops a pass early
/// once a sweep moves no node.
const SWEEPS_PER_PASS: usize = 10;

/// Nodes visited between progress reports inside one sweep. A sweep over a
/// large graph is the long part of a pass, so waiting for it to end before
/// asking whether to go on would let a cancelled run keep going for seconds.
const NODES_PER_REPORT: usize = 1024;

/// [`louvain`], reporting progress and stoppable (ALGO-12, #1693).
///
/// A step is one local-move sweep; `total` is the most the run can make,
/// `max_passes` x 10, and a run that converges sooner finishes below it. The
/// count is reported before the first sweep and after each one, and again
/// every 1,024 nodes within a sweep without advancing, so a stop is seen
/// part-way through a sweep. Stopped, it returns [`Stopped`]: a partition
/// half-way through a pass is not an answer.
///
/// An unweighted graph is read in place and never copied (ALGO-07, #1685):
/// the run needs about 40 bytes a node, plus the contracted graph.
pub fn louvain_with(view: &GraphView, max_passes: usize, progress: &dyn Progress) -> Result<Communities, Stopped> {
    louvain_in_blocks(view, max_passes, progress, read_ahead)
}

/// Fewest nodes worth reading ahead of the sweep on every core.
const MIN_BLOCK: usize = 256;

/// How many nodes a sweep reads ahead, or 1 to read each as it comes.
///
/// A node read ahead is read again if a neighbour earlier in its block has
/// moved since. Blocks this size keep that to a few nodes in a hundred, and
/// on a small graph that leaves blocks too short to be worth sharing out.
fn read_ahead(nodes: usize, ends: usize) -> usize {
    let block = nodes / (16 * (ends / nodes.max(1)).max(1));
    if block < MIN_BLOCK || rayon::current_num_threads() == 1 {
        1
    } else {
        block.min(1 << 16)
    }
}

/// What one task read ahead for its run of nodes.
#[derive(Default)]
struct Ahead {
    /// Each node's links into communities, run together.
    links: Vec<(u32, f64)>,
    /// Neighbours that come earlier in the same block, run together.
    earlier: Vec<u32>,
    /// Where each node's `links` and `earlier` end.
    ends: Vec<(usize, usize)>,
}

/// [`louvain_with`], with the block size a parameter so that the tests can
/// show it never reaches the answer.
///
/// Louvain is sequential by definition: each move changes what the next node
/// sees. Nearly all of its time, though, goes on looking up the community of
/// each neighbour, and at 2 million nodes nearly every lookup waits for main
/// memory. So a block of nodes has its lookups done on every core, and then
/// the moves are decided one node at a time in the usual order. Only a move
/// by a neighbour earlier in the block can make a node's lookups stale, and
/// such a node is read again when its turn comes.
fn louvain_in_blocks(
    view: &GraphView,
    max_passes: usize,
    progress: &dyn Progress,
    block_size: impl Fn(usize, usize) -> usize,
) -> Result<Communities, Stopped> {
    let total = max_passes.saturating_mul(SWEEPS_PER_PASS);
    let mut done = 0usize;
    if !progress.step(done, total) {
        return Err(Stopped { done, total });
    }
    let mut graph = Undirected::of(view);

    // The graph gets contracted each pass; `level` maps original node -> its
    // community in the current contracted graph.
    let mut level: Vec<u32> = (0..view.node_count).map(narrow).collect();

    for _ in 0..max_passes {
        let n = graph.node_count();
        let (deg, two_m) = graph.degrees();
        if two_m == 0.0 {
            break;
        }
        let mut comm: Vec<u32> = (0..n).map(narrow).collect();
        let mut tot = deg.clone();

        // Decide where `u` goes, given its links into each neighbouring
        // community. Those come sorted, so a tie goes to the smallest
        // community id rather than to whichever neighbour happened to come
        // first. Returns whether it moved.
        let mut settle = |u: usize, comm: &mut [u32], links: &[(u32, f64)]| -> bool {
            let cu = comm[u];
            tot[cu as usize] -= deg[u];
            let own = links.binary_search_by_key(&cu, |&(c, _)| c).map_or(0.0, |i| links[i].1);
            let base = own - tot[cu as usize] * deg[u] / two_m;
            let (mut best, mut best_gain) = (cu, base);
            for &(c, w) in links {
                let gain = w - tot[c as usize] * deg[u] / two_m;
                if gain > best_gain + 1e-12 {
                    best_gain = gain;
                    best = c;
                }
            }
            tot[best as usize] += deg[u];
            comm[u] = best;
            best != cu
        };

        let block = block_size(n, graph.ends()).max(1);
        // Marks and a tally are one entry a node, so only the sequential path
        // has them; the parallel one sorts each row instead.
        let (mut seen, mut tally) =
            if block == 1 { (graph.seen(), Tally::new(n)) } else { (Seen::new(0), Tally::new(0)) };
        let mut buffer = RowBuffer::default();
        let mut links: Vec<(u32, f64)> = Vec::new();
        let mut moved_in_block = vec![false; if block == 1 { 0 } else { block }];

        let mut improved = false;
        // Up to ten sweeps in index order, stopping early when no node moved.
        // The comment here used to say one sweep, directly above a loop that
        // does ten -- a reader budgeting the cost of a pass would have been out
        // by an order of magnitude.
        for _sweep in 0..SWEEPS_PER_PASS {
            let mut moved = false;
            for start in (0..n).step_by(block) {
                let end = (start + block).min(n);
                if block == 1 {
                    if start > 0 && start % NODES_PER_REPORT == 0 && !progress.step(done, total) {
                        return Err(Stopped { done, total });
                    }
                    // A self-loop is weight *inside* the node, not weight from
                    // it to any community, so it must not count toward the
                    // gain of joining one. It still counts toward its degree,
                    // which is what makes a heavy super-node resist being
                    // absorbed.
                    graph.for_each(start, &mut seen, |v, w| {
                        if v != start {
                            tally.add(comm[v], w);
                        }
                    });
                    links.clear();
                    tally.drain_sorted(|c, w| links.push((c, w)));
                    moved |= settle(start, &mut comm, &links);
                    continue;
                }

                let task = (end - start).div_ceil(rayon::current_num_threads() * 8);
                let ahead: Vec<Ahead> = (start..end)
                    .into_par_iter()
                    .step_by(task)
                    .map_init(RowBuffer::default, |buffer, first| {
                        let mut a = Ahead::default();
                        for u in first..(first + task).min(end) {
                            let Ahead { links, earlier, .. } = &mut a;
                            graph.links(u, &comm, buffer, links, |v| {
                                if (start..u).contains(&v) {
                                    earlier.push(v as u32);
                                }
                            });
                            a.ends.push((a.links.len(), a.earlier.len()));
                        }
                        a
                    })
                    .collect();

                moved_in_block.fill(false);
                let mut u = start;
                for a in &ahead {
                    let (mut links_from, mut earlier_from) = (0, 0);
                    for &(links_to, earlier_to) in &a.ends {
                        if u > 0 && u % NODES_PER_REPORT == 0 && !progress.step(done, total) {
                            return Err(Stopped { done, total });
                        }
                        let stale =
                            a.earlier[earlier_from..earlier_to].iter().any(|&v| moved_in_block[v as usize - start]);
                        let went = if stale {
                            links.clear();
                            graph.links(u, &comm, &mut buffer, &mut links, |_| {});
                            settle(u, &mut comm, &links)
                        } else {
                            settle(u, &mut comm, &a.links[links_from..links_to])
                        };
                        moved_in_block[u - start] = went;
                        moved |= went;
                        (links_from, earlier_from) = (links_to, earlier_to);
                        u += 1;
                    }
                }
            }
            improved |= moved;
            done += 1;
            if !progress.step(done, total) {
                return Err(Stopped { done, total });
            }
            if !moved {
                break;
            }
        }
        if !improved {
            break;
        }
        // Not needed to contract, and at a billion edges the graph being
        // built wants the room.
        drop((deg, tot, seen, tally));

        let k = renumber_in_place(&mut comm);
        for l in level.iter_mut() {
            *l = comm[*l as usize];
        }
        if k == 1 {
            break;
        }
        graph = contract(&graph, &comm, k);
    }
    let labels: Vec<usize> = level.into_iter().map(|c| c as usize).collect();
    Ok(renumber(&labels))
}

/// Renumber `comm`, whose ids are below its length, from zero in order of
/// first appearance; returns how many there are.
fn renumber_in_place(comm: &mut [u32]) -> usize {
    const NEW: u32 = u32::MAX;
    let mut remap = vec![NEW; comm.len()];
    let mut k = 0u32;
    for c in comm.iter_mut() {
        let slot = &mut remap[*c as usize];
        if *slot == NEW {
            *slot = k;
            k += 1;
        }
        *c = *slot;
    }
    k as usize
}

/// Fewest ends of edges for which merging on every core pays.
const PARALLEL_ENDS: usize = 1 << 20;

/// Consecutive rows of a merged graph.
#[derive(Default)]
struct Rows {
    targets: Vec<u32>,
    weights: Vec<f64>,
    /// Where each row ends in the two above.
    lengths: Vec<usize>,
}

/// `graph` with each of the `k` communities in `comm` merged into one node.
///
/// Intra-community weight becomes a **self-loop**, it is not dropped. That
/// weight is what makes a community heavy and resistant to being merged
/// further; without it every super-node carries only its external degree and
/// the next pass finds a merge profitable every time.
///
/// On two triangles joined by one edge, pass 1 found the right partition --
/// Q = 0.3571, exactly NetworkX's -- and pass 2 collapsed it to a single
/// community at Q = 0. The symptom was an algorithm that got *worse* the longer
/// it ran.
///
/// Each edge is visited twice here, once from each endpoint, so an internal
/// edge of weight w accumulates 2w on the self-loop. That is exactly what a
/// self-loop should contribute to the super-node's degree.
fn contract(graph: &Undirected, comm: &[u32], k: usize) -> Undirected<'static> {
    // Members of each community together, in index order: a counting sort. Each
    // merged row can then be added up in one tally and written once.
    let mut ends = vec![0usize; k + 1];
    for &c in comm {
        ends[c as usize + 1] += 1;
    }
    for c in 0..k {
        ends[c + 1] += ends[c];
    }
    let mut next = ends[..k].to_vec();
    let mut members = vec![0u32; comm.len()];
    for (u, &c) in comm.iter().enumerate() {
        members[next[c as usize]] = u as u32;
        next[c as usize] += 1;
    }
    drop(next);

    // Each merged row is one worker's, added in member order, so its bits do
    // not depend on the thread count. Tasks are cut by members rather than by
    // communities, whose sizes differ by orders of magnitude.
    let tasks = if graph.ends() < PARALLEL_ENDS { 1 } else { rayon::current_num_threads() };
    let share = comm.len().div_ceil(tasks * 4).max(1);
    let mut runs: Vec<std::ops::Range<usize>> = Vec::new();
    let mut from = 0;
    for c in 0..k {
        if ends[c + 1] - ends[from] >= share || c + 1 == k {
            runs.push(from..c + 1);
            from = c + 1;
        }
    }
    // A tally is one entry a community, so there are only as many as `tasks`:
    // a worker keeps its own and takes the next run when it is free.
    let next_run = AtomicUsize::new(0);
    let mut merged: Vec<(usize, Rows)> = (0..tasks)
        .into_par_iter()
        .with_max_len(1)
        .flat_map_iter(|_| {
            let mut tally = Tally::new(k);
            let mut buffer = RowBuffer::default();
            let mut mine = Vec::new();
            while let Some((i, run)) = Some(next_run.fetch_add(1, Ordering::Relaxed)).and_then(|i| Some((i, runs.get(i)?))) {
                let mut rows = Rows::default();
                for c in run.clone() {
                    for &u in &members[ends[c]..ends[c + 1]] {
                        graph.for_each_sorted(u as usize, &mut buffer, |v, w| tally.add(comm[v], w));
                    }
                    tally.drain_sorted(|to, w| {
                        rows.targets.push(to);
                        rows.weights.push(w);
                    });
                    rows.lengths.push(rows.targets.len());
                }
                mine.push((i, rows));
            }
            mine
        })
        .collect();
    merged.sort_unstable_by_key(|&(i, _)| i);

    let size = merged.iter().map(|(_, rows)| rows.targets.len()).sum();
    let mut offsets = Vec::with_capacity(k + 1);
    offsets.push(0);
    let (mut targets, mut weights) = (Vec::with_capacity(size), Vec::with_capacity(size));
    for (_, rows) in merged {
        let base = targets.len();
        offsets.extend(rows.lengths.iter().map(|end| base + end));
        targets.extend(rows.targets);
        weights.extend(rows.weights);
    }
    Undirected::Flat { offsets, targets, weights }
}

/// Renumber community ids from zero in order of first appearance.
///
/// Two runs that find the same partition must produce the same labels. Without
/// this they differ by a permutation, which compares unequal and reads as a
/// different answer.
fn renumber(labels: &[usize]) -> Communities {
    let mut remap: HashMap<usize, usize> = HashMap::new();
    labels
        .iter()
        .map(|&l| {
            let next = remap.len();
            *remap.entry(l).or_insert(next)
        })
        .collect()
}

/// Pair communities with node ids.
pub fn with_ids(view: &GraphView, comms: &[usize]) -> Vec<(NodeId, usize)> {
    comms
        .iter()
        .enumerate()
        .map(|(i, &c)| (view.index_to_node[i], c))
        .collect()
}

/// The Louvain and modularity this module used before #1685, one hash map per
/// node, kept as the reference the flat ones must match exactly.
#[cfg(test)]
mod per_node_map_parity {
    use super::*;
    use crate::neighbour_sampling::SplitMix64;

    /// Undirected neighbours with their edge weights, deduplicated by target.
    ///
    /// Community detection is defined on the undirected graph, and a reciprocal
    /// pair is one relationship rather than two — the same collapse the shape
    /// metrics use.
    fn adjacency(view: &GraphView) -> Vec<Vec<(usize, f64)>> {
        let n = view.node_count;
        let mut adj: Vec<HashMap<usize, f64>> = vec![HashMap::new(); n];
        for u in 0..n {
            let lo = view.out_offsets[u];
            let hi = view.out_offsets[u + 1];
            for slot in lo..hi {
                let v = view.out_targets[slot];
                if u == v {
                    continue; // a self-loop joins no two communities
                }
                let w = view.weights.as_ref().map_or(1.0, |ws| ws[slot]);
                // `max` rather than `+`: a reciprocal pair is one relationship,
                // and summing would weight it double against every other edge.
                let e = adj[u].entry(v).or_insert(0.0);
                *e = e.max(w);
                let e = adj[v].entry(u).or_insert(0.0);
                *e = e.max(w);
            }
        }
        adj.into_iter()
            .map(|m| {
                let mut v: Vec<(usize, f64)> = m.into_iter().collect();
                v.sort_by_key(|&(t, _)| t); // deterministic order
                v
            })
            .collect()
    }

    fn reference_modularity(view: &GraphView, communities: &[usize]) -> Option<f64> {
        let adj = adjacency(view);
        let n = view.node_count;
        if communities.len() != n {
            return None;
        }
        let two_m: f64 = adj.iter().flat_map(|a| a.iter().map(|&(_, w)| w)).sum();
        if two_m == 0.0 {
            return None; // no edges: modularity is 0/0, not 0
        }
        let mut deg = vec![0.0; n];
        for (u, a) in adj.iter().enumerate() {
            deg[u] = a.iter().map(|&(_, w)| w).sum();
        }
        let mut inside = 0.0;
        let mut tot: HashMap<usize, f64> = HashMap::new();
        for (u, a) in adj.iter().enumerate() {
            *tot.entry(communities[u]).or_insert(0.0) += deg[u];
            for &(v, w) in a {
                if communities[u] == communities[v] {
                    inside += w;
                }
            }
        }
        // Summed over communities in id order, not `HashMap` order. Rust seeds its
        // hasher per process, floating-point addition is not associative, and the
        // 120-node reference graph produced a Q differing in the last bit between
        // runs. Q is compared against a recorded reference with a 1e-9 tolerance,
        // so nothing was going to catch this by comparing answers -- only by
        // running the same input twice and diffing bit for bit.
        let mut communities: Vec<(usize, f64)> = tot.into_iter().collect();
        communities.sort_unstable_by_key(|&(c, _)| c);
        let q: f64 = inside / two_m
            - communities.iter().map(|&(_, t)| (t / two_m) * (t / two_m)).sum::<f64>();
        Some(q)
    }

    fn reference_louvain_with(view: &GraphView, max_passes: usize, progress: &dyn Progress) -> Result<Communities, Stopped> {
        let total = max_passes.saturating_mul(SWEEPS_PER_PASS);
        let mut done = 0usize;
        if !progress.step(done, total) {
            return Err(Stopped { done, total });
        }
        let n = view.node_count;
        let adj = adjacency(view);
        let mut node_to_comm: Vec<usize> = (0..n).collect();

        // The graph gets contracted each pass; `level` maps original node -> its
        // community in the current contracted graph.
        let mut level: Vec<usize> = (0..n).collect();
        let mut cur_adj = adj;
        let mut cur_n = n;

        for _ in 0..max_passes {
            let two_m: f64 = cur_adj.iter().flat_map(|a| a.iter().map(|&(_, w)| w)).sum();
            if two_m == 0.0 {
                break;
            }
            let mut comm: Vec<usize> = (0..cur_n).collect();
            let mut deg = vec![0.0; cur_n];
            for (u, a) in cur_adj.iter().enumerate() {
                deg[u] = a.iter().map(|&(_, w)| w).sum();
            }
            let mut tot = deg.clone();

            let mut improved = false;
            // Up to ten sweeps in index order, stopping early when no node moved.
            // The comment here used to say one sweep, directly above a loop that
            // does ten -- a reader budgeting the cost of a pass would have been out
            // by an order of magnitude.
            for _sweep in 0..SWEEPS_PER_PASS {
                let mut moved = false;
                for u in 0..cur_n {
                    if u > 0 && u % NODES_PER_REPORT == 0 && !progress.step(done, total) {
                        return Err(Stopped { done, total });
                    }
                    let cu = comm[u];
                    // Weight from u into each neighbouring community.
                    let mut links: HashMap<usize, f64> = HashMap::new();
                    for &(v, w) in &cur_adj[u] {
                        // A self-loop is weight *inside* u, not weight from u to
                        // any community, so it must not count toward the gain of
                        // joining one. It still counts toward `deg[u]`, which is
                        // what makes a heavy super-node resist being absorbed.
                        if v == u {
                            continue;
                        }
                        *links.entry(comm[v]).or_insert(0.0) += w;
                    }
                    tot[cu] -= deg[u];
                    let base = links.get(&cu).copied().unwrap_or(0.0) - tot[cu] * deg[u] / two_m;
                    let (mut best, mut best_gain) = (cu, base);
                    // Sorted, so a tie goes to the smallest community id rather
                    // than to whichever the hash map happened to yield first.
                    let mut cands: Vec<(usize, f64)> = links.into_iter().collect();
                    cands.sort_by_key(|&(c, _)| c);
                    for (c, w) in cands {
                        let gain = w - tot[c] * deg[u] / two_m;
                        if gain > best_gain + 1e-12 {
                            best_gain = gain;
                            best = c;
                        }
                    }
                    tot[best] += deg[u];
                    if best != cu {
                        comm[u] = best;
                        moved = true;
                        improved = true;
                    }
                }
                done += 1;
                if !progress.step(done, total) {
                    return Err(Stopped { done, total });
                }
                if !moved {
                    break;
                }
            }
            if !improved {
                break;
            }

            // Renumber and contract.
            let mut remap: HashMap<usize, usize> = HashMap::new();
            for &c in comm.iter().take(cur_n) {
                let next = remap.len();
                remap.entry(c).or_insert(next);
            }
            for l in level.iter_mut() {
                *l = remap[&comm[*l]];
            }
            let k = remap.len();
            let mut next_adj: Vec<HashMap<usize, f64>> = vec![HashMap::new(); k];
            for (u, a) in cur_adj.iter().enumerate() {
                for &(v, w) in a {
                    let (cu, cv) = (remap[&comm[u]], remap[&comm[v]]);
                    // Intra-community weight becomes a **self-loop**, it is not
                    // dropped. That weight is what makes a community heavy and
                    // resistant to being merged further; without it every
                    // super-node carries only its external degree and the next
                    // pass finds a merge profitable every time.
                    //
                    // On two triangles joined by one edge, pass 1 found the right
                    // partition -- Q = 0.3571, exactly NetworkX's -- and pass 2
                    // collapsed it to a single community at Q = 0. The symptom was
                    // an algorithm that got *worse* the longer it ran.
                    //
                    // Each edge is visited twice here, once from each endpoint,
                    // so an internal edge of weight w accumulates 2w on the
                    // self-loop. That is exactly what a self-loop should
                    // contribute to the super-node's degree.
                    *next_adj[cu].entry(cv).or_insert(0.0) += w;
                }
            }
            cur_adj = next_adj
                .into_iter()
                .map(|m| {
                    let mut v: Vec<(usize, f64)> = m.into_iter().collect();
                    v.sort_by_key(|&(t, _)| t);
                    v
                })
                .collect();
            cur_n = k;
            if k == 1 {
                break;
            }
        }
        node_to_comm.copy_from_slice(&level);
        Ok(renumber(&node_to_comm))
    }

    /// A random multigraph: parallel edges, reciprocal pairs and self-loops
    /// included, half its edges inside planted groups so that there is
    /// something to find.
    fn random_view(n: usize, m: usize, weighted: bool, seed: u64) -> GraphView {
        let mut rng = SplitMix64(seed);
        let (mut out, mut inc) = (vec![vec![]; n], vec![vec![]; n]);
        let mut weights = vec![vec![]; n];
        for _ in 0..m {
            let u = rng.below(n);
            let v = if rng.below(2) == 0 { rng.below(n) } else { (u / 8 * 8 + rng.below(8)).min(n - 1) };
            out[u].push(v);
            inc[v].push(u);
            // Zero and negative weights too: both count as no weight.
            weights[u].push((rng.below(1000) as f64 - 50.0) / 7.0);
        }
        let ids: Vec<NodeId> = (0..n as NodeId).map(|i| i * 3 + 5).collect();
        let index = ids.iter().enumerate().map(|(i, &id)| (id, i)).collect();
        GraphView::from_adjacency_list(n, ids, index, out, inc, weighted.then_some(weights))
    }

    #[test]
    fn louvain_and_modularity_are_what_the_per_node_maps_gave() {
        let (mut merged, mut passes) = (0, 0);
        for seed in 0..60u64 {
            for weighted in [false, true] {
                let n = 2 + (seed as usize * 37) % 400;
                let v = random_view(n, n * (1 + seed as usize % 6), weighted, seed);
                for max_passes in [1, 20] {
                    let want = reference_louvain_with(&v, max_passes, &NoProgress).unwrap();
                    let got = louvain(&v, max_passes);
                    assert_eq!(got, want, "seed {seed}, weighted {weighted}, {max_passes} passes");
                    let q = modularity(&v, &got).map(f64::to_bits);
                    assert_eq!(q, reference_modularity(&v, &got).map(f64::to_bits), "seed {seed}, weighted {weighted}");
                    merged += usize::from(got.iter().max().unwrap() + 1 < n);
                }
                passes += usize::from(louvain(&v, 1) != louvain(&v, 20));
            }
        }
        // The comparison means something only if the runs found communities,
        // and some of them on a contracted graph.
        assert!(merged > 200, "{merged} of 240 runs merged anything");
        assert!(passes > 20, "{passes} graphs needed a second pass");
    }

    /// Blocks from "every node alone" to "the whole graph at once": the
    /// longer the block, the more nodes are read too early and again.
    #[test]
    fn reading_ahead_never_reaches_the_answer() {
        for seed in 0..40u64 {
            for weighted in [false, true] {
                let n = 40 + (seed as usize * 53) % 500;
                let v = random_view(n, n * (1 + seed as usize % 5), weighted, seed);
                let want = louvain_in_blocks(&v, 20, &NoProgress, |_, _| 1).unwrap();
                for block in [2, 7, 64, 1000] {
                    let got = louvain_in_blocks(&v, 20, &NoProgress, |_, _| block).unwrap();
                    assert_eq!(got, want, "seed {seed}, weighted {weighted}, blocks of {block}");
                }
            }
        }
    }

    /// Large enough that `louvain` itself reads ahead and merges in parallel.
    #[test]
    fn a_graph_large_enough_to_share_out_gives_the_same_answer() {
        for weighted in [false, true] {
            let n = 100_000;
            let v = random_view(n, 8 * n, weighted, 11);
            assert!(Undirected::of(&v).ends() >= PARALLEL_ENDS);
            let run = |threads| {
                let pool = rayon::ThreadPoolBuilder::new().num_threads(threads).build().unwrap();
                pool.install(|| {
                    assert_eq!(read_ahead(n, 2 * v.edge_count()) > 1, threads > 1);
                    // Two passes: one on the view, one on the merged graph.
                    let c = louvain(&v, 2);
                    let q = modularity(&v, &c).unwrap();
                    (c, q.to_bits())
                })
            };
            let one = run(1);
            assert!(one == run(8), "weighted {weighted}: 8 threads gave a different partition");
        }
    }

    #[test]
    fn marks_survive_their_counter_wrapping() {
        let v = random_view(50, 200, false, 7);
        let graph = Undirected::of(&v);
        let read = |seen: &mut Seen| -> Vec<Vec<usize>> {
            (0..50)
                .map(|u| {
                    let mut row = Vec::new();
                    graph.for_each(u, seen, |x, _| row.push(x));
                    row
                })
                .collect()
        };
        let want = read(&mut graph.seen());
        assert_eq!(read(&mut Seen::about_to_wrap(50)), want);
    }
}

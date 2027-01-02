//! The undirected simple graph community detection runs on, without a hash map
//! per node (ALGO-07, #1685).
//!
//! Louvain and modularity read a graph as undirected, with a reciprocal pair
//! or a parallel edge as **one** relationship. That was a `HashMap` per node,
//! then a sorted `Vec` per node: tens of bytes for each end of each edge,
//! which at a billion edges is more memory than the graph itself several times
//! over.
//!
//! * [`Undirected::View`] reads an **unweighted** view in place. Nothing is
//!   copied: repeated neighbours are skipped with one 4-byte mark per node.
//! * [`Undirected::Flat`] is one array of neighbours and one of weights, 12
//!   bytes for each end of an edge. A weighted view needs it, because a
//!   weight is stored beside the out-edge only; so does a contracted graph.
//!
//! Both give each node's neighbours and weights exactly as the per-node maps
//! did. The order differs in `View`, where every weight is 1.0 and the sums
//! are whole numbers, so the order cannot reach the answer.

use crate::common::GraphView;
use rayon::prelude::*;

/// Marks the neighbours already seen from the node being read.
pub(crate) struct Seen {
    mark: Vec<u32>,
    now: u32,
}

impl Seen {
    pub(crate) fn new(n: usize) -> Self {
        Seen { mark: vec![0; n], now: 0 }
    }

    /// Every mark set, by a counter two reads from its end.
    #[cfg(test)]
    pub(crate) fn about_to_wrap(n: usize) -> Self {
        Seen { mark: (0..n as u32).map(|i| i % 4).collect(), now: u32::MAX - 2 }
    }

    /// Forget every mark. Free, except once in 2^32 calls.
    fn next(&mut self) {
        if self.now == u32::MAX {
            self.mark.fill(0);
            self.now = 0;
        }
        self.now += 1;
    }

    /// `true` the first time `v` is offered since [`Seen::next`].
    #[inline]
    fn first(&mut self, v: usize) -> bool {
        let slot = &mut self.mark[v];
        let new = *slot != self.now;
        *slot = self.now;
        new
    }
}

pub(crate) enum Undirected<'a> {
    /// An unweighted view, read in place.
    View(&'a GraphView),
    /// Neighbours of `u` are `targets[offsets[u]..offsets[u + 1]]`, ascending.
    Flat { offsets: Vec<usize>, targets: Vec<u32>, weights: Vec<f64> },
}

/// A node index as stored per edge.
///
/// # Panics
/// Past 2^32 nodes. A view that size needs over 100 GiB for its node arrays
/// alone, before any edge.
#[inline]
pub(crate) fn narrow(i: usize) -> u32 {
    u32::try_from(i).expect("community detection supports up to 2^32 nodes")
}

impl<'a> Undirected<'a> {
    /// The undirected reading of `view`: self-loops dropped, each pair once at
    /// its heaviest weight.
    pub(crate) fn of(view: &'a GraphView) -> Self {
        if view.node_count > 0 {
            narrow(view.node_count - 1);
        }
        match &view.weights {
            None => Undirected::View(view),
            Some(weights) => Self::flatten(view, weights),
        }
    }

    fn flatten(view: &GraphView, weights: &[f64]) -> Self {
        let n = view.node_count;
        // Room for every edge at both of its ends.
        let mut offsets = vec![0usize; n + 1];
        for u in 0..n {
            for &v in view.successors(u) {
                if u != v {
                    offsets[u + 1] += 1;
                    offsets[v + 1] += 1;
                }
            }
        }
        for i in 0..n {
            offsets[i + 1] += offsets[i];
        }
        let mut next = offsets[..n].to_vec();
        let mut targets = vec![0u32; offsets[n]];
        let mut values = vec![0f64; offsets[n]];
        for u in 0..n {
            let own = &weights[view.out_offsets[u]..view.out_offsets[u + 1]];
            for (&v, &w) in view.successors(u).iter().zip(own) {
                if u == v {
                    continue; // a self-loop joins no two communities
                }
                for (from, to) in [(u, v), (v, u)] {
                    targets[next[from]] = to as u32;
                    values[next[from]] = w;
                    next[from] += 1;
                }
            }
        }
        drop(next);

        // Sort each row and keep a repeated neighbour once, at its heaviest:
        // a reciprocal pair is one relationship, and summing would weight it
        // double against every other edge. Compacted in place, since the
        // write position never passes the read position.
        let mut row: Vec<(u32, f64)> = Vec::new();
        let (mut start, mut kept) = (0, 0);
        for u in 0..n {
            let end = offsets[u + 1];
            row.clear();
            row.extend((start..end).map(|i| (targets[i], values[i])));
            row.sort_unstable_by_key(|&(t, _)| t);
            let first = kept;
            for &(t, w) in &row {
                if kept > first && targets[kept - 1] == t {
                    values[kept - 1] = values[kept - 1].max(w);
                } else {
                    targets[kept] = t;
                    // From 0.0, so a negative weight counts as none.
                    values[kept] = 0f64.max(w);
                    kept += 1;
                }
            }
            start = end;
            offsets[u + 1] = kept;
        }
        targets.truncate(kept);
        values.truncate(kept);
        targets.shrink_to_fit();
        values.shrink_to_fit();
        Undirected::Flat { offsets, targets, weights: values }
    }

    pub(crate) fn node_count(&self) -> usize {
        match self {
            Undirected::View(view) => view.node_count,
            Undirected::Flat { offsets, .. } => offsets.len() - 1,
        }
    }

    /// `f(neighbour, weight)` for each distinct neighbour of `u`. A contracted
    /// graph's self-loop is yielded; an original one never is.
    #[inline]
    pub(crate) fn for_each(&self, u: usize, seen: &mut Seen, mut f: impl FnMut(usize, f64)) {
        match self {
            Undirected::View(view) => {
                seen.next();
                for &v in view.successors(u).iter().chain(view.predecessors(u)) {
                    if v != u && seen.first(v) {
                        f(v, 1.0);
                    }
                }
            }
            Undirected::Flat { offsets, targets, weights } => {
                let row = offsets[u]..offsets[u + 1];
                for (&v, &w) in targets[row.clone()].iter().zip(&weights[row]) {
                    f(v as usize, w);
                }
            }
        }
    }

    /// The marks [`Self::for_each`] needs: none for a flat graph.
    pub(crate) fn seen(&self) -> Seen {
        Seen::new(match self {
            Undirected::View(view) => view.node_count,
            Undirected::Flat { .. } => 0,
        })
    }

    /// Each node's weighted degree, and their total (twice the edge weight).
    ///
    /// The total is added edge by edge, not degree by degree: with fractional
    /// weights the two differ in the last bit. Without weights every sum is a
    /// whole number, so it is counted on every core.
    pub(crate) fn degrees(&self) -> (Vec<f64>, f64) {
        match self {
            Undirected::View(view) => {
                let degrees: Vec<f64> = (0..view.node_count)
                    .into_par_iter()
                    .with_min_len(256)
                    .map_init(Vec::new, |ids, u| {
                        self.distinct(u, ids);
                        ids.len() as f64
                    })
                    .collect();
                let total = degrees.par_iter().map(|&d| d as u64).sum::<u64>() as f64;
                (degrees, total)
            }
            Undirected::Flat { offsets, weights, .. } => {
                let mut total = 0.0;
                let degrees = offsets
                    .windows(2)
                    .map(|row| {
                        let mut degree = 0.0;
                        for w in &weights[row[0]..row[1]] {
                            degree += w;
                            total += w;
                        }
                        degree
                    })
                    .collect();
                (degrees, total)
            }
        }
    }
}

/// Buffers for reading rows without a mark or a tally per node, so that every
/// core can have its own: they hold one row, not one graph.
#[derive(Default)]
pub(crate) struct RowBuffer {
    ids: Vec<u32>,
    pairs: Vec<(u32, f64)>,
}

impl Undirected<'_> {
    /// `f(neighbour, weight)` for each distinct neighbour of `u`, ascending:
    /// what [`Self::for_each`] yields, from a buffer in place of marks.
    pub(crate) fn for_each_sorted(&self, u: usize, buffer: &mut RowBuffer, mut f: impl FnMut(usize, f64)) {
        match self {
            Undirected::View(_) => {
                self.distinct(u, &mut buffer.ids);
                for &v in &buffer.ids {
                    f(v as usize, 1.0);
                }
            }
            Undirected::Flat { .. } => self.for_each(u, &mut Seen::new(0), f),
        }
    }

    /// An unweighted view's distinct neighbours of `u`, ascending.
    fn distinct(&self, u: usize, ids: &mut Vec<u32>) {
        let Undirected::View(view) = self else { unreachable!("a flat graph's rows are distinct") };
        ids.clear();
        ids.extend(view.successors(u).iter().chain(view.predecessors(u)).filter(|&&v| v != u).map(|&v| v as u32));
        // The stable sort, because it finds runs: two halves that are each
        // ascending already, as they mostly are, cost one merge.
        ids.sort();
        ids.dedup();
    }

    /// Append `(community, weight)` for every community `u` has an edge into,
    /// ascending, its own self-loop left out. Calls `neighbour(v)` for each
    /// neighbour on the way.
    ///
    /// The weights are the bits a [`Tally`] would give: equal communities are
    /// added in the order `for_each` yields them.
    pub(crate) fn links(
        &self,
        u: usize,
        comm: &[u32],
        buffer: &mut RowBuffer,
        links: &mut Vec<(u32, f64)>,
        mut neighbour: impl FnMut(usize),
    ) {
        let from = links.len();
        let mut add = |c: u32, w: f64| match links[from..].last_mut() {
            Some((last, sum)) if *last == c => *sum += w,
            _ => links.push((c, 0.0 + w)),
        };
        match self {
            Undirected::View(_) => {
                self.distinct(u, &mut buffer.ids);
                for v in buffer.ids.iter_mut() {
                    neighbour(*v as usize);
                    *v = comm[*v as usize];
                }
                buffer.ids.sort_unstable();
                buffer.ids.iter().for_each(|&c| add(c, 1.0));
            }
            Undirected::Flat { offsets, targets, weights } => {
                let row = offsets[u]..offsets[u + 1];
                buffer.pairs.clear();
                for (&v, &w) in targets[row.clone()].iter().zip(&weights[row]) {
                    if v as usize != u {
                        neighbour(v as usize);
                        buffer.pairs.push((comm[v as usize], w));
                    }
                }
                buffer.pairs.sort_by_key(|&(c, _)| c); // stable: keeps the order of addition
                buffer.pairs.iter().for_each(|&(c, w)| add(c, w));
            }
        }
    }

    /// Ends of edges stored: each edge counts at both of its nodes.
    pub(crate) fn ends(&self) -> usize {
        match self {
            Undirected::View(view) => 2 * view.edge_count(),
            Undirected::Flat { targets, .. } => targets.len(),
        }
    }
}

/// A weight per community, zeroed in the time it took to fill rather than the
/// time it would take to clear.
pub(crate) struct Tally {
    /// Negative where nothing was added: an edge weight here is never below 0.
    weight: Vec<f64>,
    touched: Vec<u32>,
}

const UNTOUCHED: f64 = -1.0;

impl Tally {
    pub(crate) fn new(n: usize) -> Self {
        Tally { weight: vec![UNTOUCHED; n], touched: Vec::new() }
    }

    #[inline]
    pub(crate) fn add(&mut self, c: u32, w: f64) {
        let slot = &mut self.weight[c as usize];
        if *slot < 0.0 {
            *slot = 0.0;
            self.touched.push(c);
        }
        *slot += w;
    }

    /// `f(community, weight)` in ascending community order, then empty.
    #[inline]
    pub(crate) fn drain_sorted(&mut self, mut f: impl FnMut(u32, f64)) {
        self.touched.sort_unstable();
        for &c in &self.touched {
            f(c, self.weight[c as usize]);
            self.weight[c as usize] = UNTOUCHED;
        }
        self.touched.clear();
    }
}

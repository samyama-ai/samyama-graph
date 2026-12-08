//! Community detection algorithms
//!
//! Weakly connected components. Counted towards ALGO-01 (algorithms callable
//! from Cypher).

use super::common::{GraphView, NodeId};
use rayon::prelude::*;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Result of WCC algorithm
pub struct WccResult {
    /// Map of Component ID -> List of NodeIds
    pub components: HashMap<usize, Vec<NodeId>>,
    /// Map of NodeId -> Component ID
    pub node_component: HashMap<NodeId, usize>,
}

/// Union-Find data structure, used by the incremental WCC (ALGO-14).
///
/// Each set also remembers its smallest element, [`UnionFind::min_of`], which
/// is the component id [`weakly_connected_components`] reports. The tree's
/// root depends on the order of unions; the smallest element does not, so the
/// incremental state and the batch run agree on ids however each got there.
pub(crate) struct UnionFind {
    parent: Vec<usize>,
    rank: Vec<usize>,
    /// Smallest element of the set, valid at roots only.
    min: Vec<usize>,
}

impl UnionFind {
    pub(crate) fn new(size: usize) -> Self {
        UnionFind {
            parent: (0..size).collect(),
            rank: vec![0; size],
            min: (0..size).collect(),
        }
    }

    /// Add one element, in a set of its own; returns its index.
    pub(crate) fn push(&mut self) -> usize {
        let i = self.parent.len();
        self.parent.push(i);
        self.rank.push(0);
        self.min.push(i);
        i
    }

    /// The smallest element in `i`'s set: the set's component id.
    pub(crate) fn min_of(&mut self, i: usize) -> usize {
        let root = self.find(i);
        self.min[root]
    }

    pub(crate) fn find(&mut self, i: usize) -> usize {
        if self.parent[i] != i {
            self.parent[i] = self.find(self.parent[i]); // Path compression
        }
        self.parent[i]
    }

    pub(crate) fn union(&mut self, i: usize, j: usize) {
        let root_i = self.find(i);
        let root_j = self.find(j);

        if root_i != root_j {
            let lowest = self.min[root_i].min(self.min[root_j]);
            self.min[root_i] = lowest;
            self.min[root_j] = lowest;
            if self.rank[root_i] < self.rank[root_j] {
                self.parent[root_i] = root_j;
            } else if self.rank[root_i] > self.rank[root_j] {
                self.parent[root_j] = root_i;
            } else {
                self.parent[root_j] = root_i;
                self.rank[root_i] += 1;
            }
        }
    }
}

/// Weakly Connected Components (WCC)
///
/// Finds all disjoint subgraphs in the graph.
/// Ignores edge direction.
///
/// A component's id is the **smallest dense index** of a node in it, so the
/// same graph gives the same ids at any thread count. Before #1689 the id was
/// whichever node a sequential union-by-rank happened to leave as the root:
/// also a dense index, but one that depended on the order edges were visited.
pub fn weakly_connected_components(view: &GraphView) -> WccResult {
    let labels = weakly_connected_component_labels(view);

    let mut components: HashMap<usize, Vec<NodeId>> = HashMap::new();
    let mut node_component = HashMap::with_capacity(labels.len());
    for (i, &c) in labels.iter().enumerate() {
        let node_id = view.index_to_node[i];
        components.entry(c).or_default().push(node_id);
        node_component.insert(node_id, c);
    }

    WccResult {
        components,
        node_component,
    }
}

/// Every node's WCC component id, by dense index: `labels[i]` is the smallest
/// index in `i`'s component. What [`weakly_connected_components`] computes,
/// without building its two maps, for a caller that only walks the answer.
///
/// Runs on every core (ALGO-09, #1689) with a lock-free union-find. A union
/// always links the larger root under the smaller, so a root never has a
/// smaller node below it and each component's root is its minimum: which
/// thread did which union first changes the trees, never the answer.
pub fn weakly_connected_component_labels(view: &GraphView) -> Vec<usize> {
    let n = view.node_count;
    let parent: Vec<AtomicUsize> = (0..n).into_par_iter().map(AtomicUsize::new).collect();

    (0..n).into_par_iter().with_min_len(256).for_each(|u| {
        for &v in view.successors(u) {
            concurrent_union(&parent, u, v);
        }
    });

    (0..n)
        .into_par_iter()
        .map(|i| concurrent_find(&parent, i))
        .collect()
}

/// Root of `x`, halving the path on the way: each node visited is pointed at
/// its grandparent, which is still an ancestor whatever another thread is
/// doing, so the halving can lose a race but never break a tree.
fn concurrent_find(parent: &[AtomicUsize], mut x: usize) -> usize {
    loop {
        let p = parent[x].load(Ordering::Acquire);
        if p == x {
            return x;
        }
        let gp = parent[p].load(Ordering::Acquire);
        if gp != p {
            let _ = parent[x].compare_exchange_weak(p, gp, Ordering::AcqRel, Ordering::Relaxed);
        }
        x = gp;
    }
}

/// Join `a`'s and `b`'s sets, linking the larger root under the smaller. The
/// link is a compare-and-swap on a node that must still be a root; if another
/// thread linked it first, the roots are found again and the union retried.
fn concurrent_union(parent: &[AtomicUsize], a: usize, b: usize) {
    let (mut a, mut b) = (a, b);
    loop {
        a = concurrent_find(parent, a);
        b = concurrent_find(parent, b);
        if a == b {
            return;
        }
        let (hi, lo) = if a > b { (a, b) } else { (b, a) };
        if parent[hi]
            .compare_exchange(hi, lo, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return;
        }
    }
}

/// Result of SCC algorithm
pub struct SccResult {
    /// Map of Component ID -> List of NodeIds
    pub components: HashMap<usize, Vec<NodeId>>,
    /// Map of NodeId -> Component ID
    pub node_component: HashMap<NodeId, usize>,
}

/// Strongly Connected Components (SCC) using Tarjan's algorithm
///
/// Iterative, not recursive (#2043). The recursive form made one call per node
/// deeper in the search, so a large enough component overflowed the thread
/// stack -- 20,000 nodes with 10 edges each did it on a 2 MB server worker --
/// and a stack overflow cannot be caught: it aborted the whole server. The
/// search state now lives in `frames` on the heap. The steps, and so the
/// component numbering and the order of nodes within each component, are
/// exactly those of the recursive version.
pub fn strongly_connected_components(view: &GraphView) -> SccResult {
    let n = view.node_count;
    let mut ids = vec![-1; n];
    let mut low = vec![0; n];
    let mut on_stack = vec![false; n];
    let mut stack = Vec::new();
    let mut id_counter = 0;
    let mut scc_count = 0;

    let mut node_component = HashMap::new();
    let mut components = HashMap::new();

    // One frame per node being visited: the node, and the index of the next
    // successor to look at. The recursive version kept the same two things in
    // its call stack.
    let mut frames: Vec<(usize, usize)> = Vec::new();

    // Entering `u`: what the recursive call did first.
    macro_rules! visit {
        ($u:expr) => {{
            let u = $u;
            stack.push(u);
            on_stack[u] = true;
            ids[u] = id_counter;
            low[u] = id_counter as usize;
            id_counter += 1;
            frames.push((u, 0));
        }};
    }

    for root in 0..n {
        if ids[root] != -1 {
            continue;
        }
        visit!(root);
        while let Some(&mut (u, ref mut next)) = frames.last_mut() {
            let successors = view.successors(u);
            // Skip ahead to the next unvisited successor, folding in the
            // `low` of every successor already on the stack on the way.
            let mut descend = None;
            while *next < successors.len() {
                let v = successors[*next];
                *next += 1;
                if ids[v] == -1 {
                    descend = Some(v);
                    break;
                } else if on_stack[v] {
                    low[u] = low[u].min(ids[v] as usize);
                }
            }
            if let Some(v) = descend {
                // The recursive call. `next` is already past `v`, so `u`
                // resumes at its next successor once `v` is finished.
                visit!(v);
                continue;
            }

            // Every successor of `u` is done: what the recursive call did
            // before returning.
            frames.pop();
            if ids[u] == low[u] as i32 {
                while let Some(node_idx) = stack.pop() {
                    on_stack[node_idx] = false;
                    low[node_idx] = ids[u] as usize;

                    let node_id = view.index_to_node[node_idx];
                    node_component.insert(node_id, scc_count);
                    components.entry(scc_count).or_insert_with(Vec::new).push(node_id);

                    if node_idx == u { break; }
                }
                scc_count += 1;
            }
            // Back in the caller: `low[u] = low[u].min(low[v])`.
            if let Some(&(parent, _)) = frames.last() {
                low[parent] = low[parent].min(low[u]);
            }
        }
    }

    SccResult {
        components,
        node_component,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn test_wcc() {
        // ... (existing test)
    }

    #[test]
    fn test_scc() {
        // Graph with cycle: 1->2->3->1, and 4 (isolated)
        let node_count = 4;
        let index_to_node = vec![1, 2, 3, 4];
        let mut node_to_index = HashMap::new();
        for (i, &id) in index_to_node.iter().enumerate() { node_to_index.insert(id, i); }

        let mut outgoing = vec![vec![]; 4];
        outgoing[0].push(1); // 1->2
        outgoing[1].push(2); // 2->3
        outgoing[2].push(0); // 3->1

        let view = GraphView::from_adjacency_list(
            node_count,
            index_to_node,
            node_to_index,
            outgoing,
            vec![vec![]; 4],
            None,
        );

        let result = strongly_connected_components(&view);
        assert_eq!(result.components.len(), 2);
        
        let c1 = result.node_component[&1];
        let c2 = result.node_component[&2];
        let c3 = result.node_component[&3];
        let c4 = result.node_component[&4];
        
        assert_eq!(c1, c2);
        assert_eq!(c2, c3);
        assert_ne!(c1, c4);
    }

    // --- #2043: iterative SCC ----------------------------------------------

    /// The recursive Tarjan this module used before #2043, kept as the
    /// reference the iterative one must match exactly. Verbatim but for
    /// `or_default()` in place of `or_insert_with(Vec::new)`, the same thing.
    fn recursive_scc(view: &GraphView) -> SccResult {
        let n = view.node_count;
        let mut ids = vec![-1; n];
        let mut low = vec![0; n];
        let mut on_stack = vec![false; n];
        let mut stack = Vec::new();
        let mut id_counter = 0;
        let mut scc_count = 0;
        let mut node_component = HashMap::new();
        let mut components = HashMap::new();

        #[allow(clippy::too_many_arguments)]
        fn dfs(
            u: usize,
            id_counter: &mut i32,
            scc_count: &mut usize,
            ids: &mut Vec<i32>,
            low: &mut Vec<usize>,
            on_stack: &mut Vec<bool>,
            stack: &mut Vec<usize>,
            view: &GraphView,
            node_component: &mut HashMap<NodeId, usize>,
            components: &mut HashMap<usize, Vec<NodeId>>,
        ) {
            stack.push(u);
            on_stack[u] = true;
            ids[u] = *id_counter;
            low[u] = *id_counter as usize;
            *id_counter += 1;
            for &v in view.successors(u) {
                if ids[v] == -1 {
                    dfs(v, id_counter, scc_count, ids, low, on_stack, stack, view, node_component, components);
                    low[u] = low[u].min(low[v]);
                } else if on_stack[v] {
                    low[u] = low[u].min(ids[v] as usize);
                }
            }
            if ids[u] == low[u] as i32 {
                while let Some(node_idx) = stack.pop() {
                    on_stack[node_idx] = false;
                    low[node_idx] = ids[u] as usize;
                    let node_id = view.index_to_node[node_idx];
                    node_component.insert(node_id, *scc_count);
                    components.entry(*scc_count).or_default().push(node_id);
                    if node_idx == u { break; }
                }
                *scc_count += 1;
            }
        }

        for i in 0..n {
            if ids[i] == -1 {
                dfs(i, &mut id_counter, &mut scc_count, &mut ids, &mut low, &mut on_stack, &mut stack, view, &mut node_component, &mut components);
            }
        }
        SccResult { components, node_component }
    }

    /// A view over `n` nodes (ids `100 + index`, so ids and indexes differ)
    /// with the given directed edges.
    fn view_of(n: usize, edges: &[(usize, usize)]) -> GraphView {
        let index_to_node: Vec<NodeId> = (0..n as u64).map(|i| 100 + i).collect();
        let node_to_index = index_to_node.iter().enumerate().map(|(i, &id)| (id, i)).collect();
        let mut outgoing = vec![Vec::new(); n];
        let mut incoming = vec![Vec::new(); n];
        for &(a, b) in edges {
            outgoing[a].push(b);
            incoming[b].push(a);
        }
        GraphView::from_adjacency_list(n, index_to_node, node_to_index, outgoing, incoming, None)
    }

    /// Exactly the same answer, not only the same partition: component
    /// numbers and the order of nodes inside each component are what callers
    /// see (`componentId`, CH-ALGO-PARITY), so they must not move.
    fn assert_same(view: &GraphView, what: &str) {
        let (a, b) = (strongly_connected_components(view), recursive_scc(view));
        assert_eq!(a.components, b.components, "{what}: components");
        assert_eq!(a.node_component, b.node_component, "{what}: node_component");
    }

    #[test]
    fn iterative_scc_matches_the_recursive_one_exactly() {
        // Hand-made shapes: empty, a self-loop, two cycles joined one way,
        // nested cycles, a node reached from two components.
        assert_same(&view_of(0, &[]), "empty");
        assert_same(&view_of(1, &[(0, 0)]), "self-loop");
        assert_same(&view_of(6, &[(0, 1), (1, 2), (2, 0), (2, 3), (3, 4), (4, 5), (5, 3)]), "two cycles");
        assert_same(&view_of(5, &[(0, 1), (1, 2), (2, 1), (2, 3), (3, 0), (1, 4)]), "nested");
        assert_same(&view_of(5, &[(0, 1), (1, 0), (2, 3), (3, 2), (0, 4), (2, 4)]), "shared sink");

        // And many pseudo-random graphs, sparse to dense, with parallel edges
        // and self-loops left in.
        let mut x: u64 = 0x2545_F491_4F6C_DD1D;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for case in 0..300 {
            let n = 1 + (next() % 60) as usize;
            let m = (next() % (3 * n as u64 + 1)) as usize;
            let edges: Vec<_> = (0..m)
                .map(|_| ((next() % n as u64) as usize, (next() % n as u64) as usize))
                .collect();
            assert_same(&view_of(n, &edges), &format!("random case {case} (n={n}, m={m})"));
        }
    }

    /// Run `f` on a thread with a deliberately small stack. The recursive
    /// version needs a frame per node of depth, so it overflows here long
    /// before the graphs below are done; the iterative one needs none.
    fn on_small_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
        std::thread::Builder::new()
            .stack_size(64 * 1024)
            .spawn(f)
            .unwrap()
            .join()
            .unwrap()
    }

    const DEEP: usize = 200_000;

    #[test]
    fn a_cycle_deeper_than_the_stack_is_one_component_not_a_crash() {
        let result = on_small_stack(|| {
            let edges: Vec<_> = (0..DEEP).map(|i| (i, (i + 1) % DEEP)).collect();
            strongly_connected_components(&view_of(DEEP, &edges))
        });
        assert_eq!(result.components.len(), 1);
        assert_eq!(result.components[&0].len(), DEEP);
    }

    #[test]
    fn a_chain_deeper_than_the_stack_is_one_component_per_node() {
        let result = on_small_stack(|| {
            let edges: Vec<_> = (0..DEEP - 1).map(|i| (i, i + 1)).collect();
            strongly_connected_components(&view_of(DEEP, &edges))
        });
        assert_eq!(result.components.len(), DEEP);
        // The search finishes the far end of the chain first.
        assert_eq!(result.node_component[&(100 + DEEP as u64 - 1)], 0);
        assert_eq!(result.node_component[&100], DEEP - 1);
    }
}

#[cfg(test)]
mod parallel_tests {
    //! ALGO-09 (#1689): WCC runs on every core with a lock-free union-find.
    //! The reference below is a plain BFS, written independently of any
    //! union-find, that names each component by its smallest index.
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

    /// Component of every node by BFS over both directions; id = smallest index.
    fn reference_labels(v: &GraphView) -> Vec<usize> {
        let n = v.node_count;
        let mut label = vec![usize::MAX; n];
        for start in 0..n {
            if label[start] != usize::MAX {
                continue;
            }
            // `start` is the smallest unlabelled index, so the smallest in its component.
            label[start] = start;
            let mut queue = vec![start];
            while let Some(u) = queue.pop() {
                for &w in v.successors(u).iter().chain(v.predecessors(u)) {
                    if label[w] == usize::MAX {
                        label[w] = start;
                        queue.push(w);
                    }
                }
            }
        }
        label
    }

    fn graphs() -> Vec<GraphView> {
        // Edges added from high index to low, so a "link the first argument
        // under the second" union would make the largest node the root.
        let reverse_chain: Vec<(usize, usize)> = (1..3000).rev().map(|i| (i, i - 1)).collect();
        vec![
            view(20_000, &random_edges(20_000, 15_000, 3)), // many components
            view(20_000, &random_edges(20_000, 60_000, 7)), // one giant component
            view(3000, &reverse_chain),
            view(50, &[]),
            view(0, &[]),
        ]
    }

    #[test]
    fn labels_match_a_bfs_reference_at_any_thread_count_run_after_run() {
        for g in graphs() {
            let want = reference_labels(&g);
            for t in [1, 2, 3, 8, 16] {
                // Repeated: a race would show up as a run that disagrees.
                for _ in 0..5 {
                    let got = pool(t).install(|| weakly_connected_component_labels(&g));
                    assert_eq!(got, want, "threads={t}");
                }
            }
        }
    }

    #[test]
    fn the_maps_agree_with_the_labels() {
        for g in graphs() {
            let labels = reference_labels(&g);
            let r = weakly_connected_components(&g);
            assert_eq!(r.node_component.len(), g.node_count);
            for (i, &c) in labels.iter().enumerate() {
                assert_eq!(r.node_component[&g.index_to_node[i]], c);
            }
            let mut members: usize = 0;
            for (c, nodes) in &r.components {
                members += nodes.len();
                // Listed in index order, the smallest first, and it is the id.
                assert_eq!(g.node_to_index[&nodes[0]], *c);
                let idx: Vec<usize> = nodes.iter().map(|id| g.node_to_index[id]).collect();
                assert!(
                    idx.windows(2).all(|w| w[0] < w[1]),
                    "members out of index order"
                );
            }
            assert_eq!(members, g.node_count, "every node in exactly one component");
        }
    }

    #[test]
    fn direction_is_ignored_and_a_component_is_named_by_its_smallest_node() {
        // 4 -> 2 <- 3, and 1 -> 0; 5 alone.
        let g = view(6, &[(4, 2), (3, 2), (1, 0)]);
        assert_eq!(
            weakly_connected_component_labels(&g),
            vec![0, 0, 2, 2, 2, 5]
        );
    }

    #[test]
    fn union_and_find_leave_every_node_under_its_components_minimum() {
        let n = 1000;
        let parent: Vec<AtomicUsize> = (0..n).map(AtomicUsize::new).collect();
        // Join everything to its neighbour from many threads at once, high
        // index first, in an order chosen to make the CAS races likely.
        pool(8).install(|| {
            (0..n - 1).into_par_iter().rev().for_each(|i| {
                concurrent_union(&parent, i + 1, i);
            });
        });
        for i in 0..n {
            assert_eq!(concurrent_find(&parent, i), 0);
        }
        // A link only ever points at a smaller index.
        assert!((0..n).all(|i| parent[i].load(Ordering::Relaxed) <= i));
    }
}

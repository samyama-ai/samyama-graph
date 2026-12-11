//! The cheapest set of nodes and edges whose removal separates sources from
//! targets (OPT-06, #2213).
//!
//! The attack-graph question: an attacker starts at the `sources` (the
//! internet, the exposed hosts) and moves along edges; which fixes, at the
//! least total cost, leave no way to reach any `target` (a crown jewel)? A
//! node's cost is what it takes to remove it from the attack graph -- patch
//! the host, upgrade the component -- and an edge's cost is what it takes to
//! close that link -- a firewall rule, a segmentation change. A node or edge
//! with no cost cannot be cut.
//!
//! Solved exactly as a minimum cut. Each node `v` becomes two, `v_in` and
//! `v_out`, joined by an arc whose capacity is the node's cost; an edge
//! `u -> v` becomes an arc `u_out -> v_in` whose capacity is the edge's cost.
//! A super-source feeds every source's `v_in` and every target's `v_out`
//! drains to a super-sink, both uncuttable, so a source or target can itself
//! be cut when it has a cost. By max-flow/min-cut, the maximum flow equals the
//! cheapest cut, and the arcs from the residual-reachable side to the rest are
//! one such cut. Dinic's algorithm finds the flow.
//!
//! "Cannot be cut" is a capacity larger than the sum of every finite cost, so
//! a flow that reaches it means no finite cut exists: the answer is
//! infeasible, not a large number.
//!
//! Among cuts of equal cost the one returned is the one nearest the sources
//! (the residual graph's reachable side is the smallest possible), so the same
//! input always gives the same cut.

use std::collections::VecDeque;

/// The network: nodes `0..node_count`, a cost per node and per edge.
#[derive(Debug, Clone, Default)]
pub struct CutNetwork {
    pub node_count: usize,
    /// Cost to cut each node; `None` means it cannot be cut. One per node.
    pub node_cost: Vec<Option<f64>>,
    /// `(from, to, cost)`: a directed edge and its cost to cut, `None` for
    /// one that cannot be cut.
    pub edges: Vec<(usize, usize, Option<f64>)>,
    pub sources: Vec<usize>,
    pub targets: Vec<usize>,
}

/// The cheapest separation found.
#[derive(Debug, Clone, PartialEq)]
pub struct RemediationCut {
    /// The total cost, or `None` when nothing finite separates them.
    pub cost: Option<f64>,
    /// Indexes of the nodes cut, ascending.
    pub nodes: Vec<usize>,
    /// Positions in `CutNetwork::edges` of the edges cut, ascending.
    pub edges: Vec<usize>,
    /// Augmenting paths Dinic pushed flow along: the search's iterations.
    pub augmentations: usize,
}

/// Why no answer could be computed. An uncuttable network is not one of
/// these: that is `cost: None`.
#[derive(Debug, Clone, PartialEq)]
pub enum CutError {
    NoSources,
    NoTargets,
    /// A source or target index past `node_count`, or an edge endpoint.
    NodeOutOfRange(usize),
    /// `node_cost` does not have one entry per node.
    Misaligned { nodes: usize, costs: usize },
    /// A cost below zero, NaN or infinite.
    BadCost(f64),
    /// `interrupted` answered `true`.
    Interrupted,
}

impl std::fmt::Display for CutError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoSources => write!(f, "no sources were given"),
            Self::NoTargets => write!(f, "no targets were given"),
            Self::NodeOutOfRange(i) => write!(f, "node index {i} is not in the graph"),
            Self::Misaligned { nodes, costs } => {
                write!(f, "{costs} node costs for {nodes} nodes")
            }
            Self::BadCost(c) => write!(
                f,
                "a cost of {c}: costs must be finite and not negative, because a negative one \
                 would make cutting more pay for itself"
            ),
            Self::Interrupted => write!(f, "interrupted"),
        }
    }
}

impl std::error::Error for CutError {}

struct Arc {
    to: usize,
    cap: f64,
    /// Index of the reverse arc in `arcs`.
    rev: usize,
    /// What cutting this arc means: `Some(Node(v))`, `Some(Edge(i))`, or
    /// `None` for the uncuttable arcs the construction adds.
    what: Option<Cuttable>,
}

#[derive(Clone, Copy)]
enum Cuttable {
    Node(usize),
    Edge(usize),
}

struct Flow {
    arcs: Vec<Arc>,
    out: Vec<Vec<usize>>,
}

impl Flow {
    fn new(n: usize) -> Self {
        Flow { arcs: Vec::new(), out: vec![Vec::new(); n] }
    }

    fn add(&mut self, from: usize, to: usize, cap: f64, what: Option<Cuttable>) {
        let a = self.arcs.len();
        self.arcs.push(Arc { to, cap, rev: a + 1, what });
        self.arcs.push(Arc { to: from, cap: 0.0, rev: a, what: None });
        self.out[from].push(a);
        self.out[to].push(a + 1);
    }

    /// Nodes reachable from `s` over arcs with capacity left.
    fn reachable(&self, s: usize, eps: f64) -> Vec<bool> {
        let mut seen = vec![false; self.out.len()];
        let mut queue = VecDeque::from([s]);
        seen[s] = true;
        while let Some(u) = queue.pop_front() {
            for &a in &self.out[u] {
                let arc = &self.arcs[a];
                if arc.cap > eps && !seen[arc.to] {
                    seen[arc.to] = true;
                    queue.push_back(arc.to);
                }
            }
        }
        seen
    }

    fn levels(&self, s: usize, eps: f64) -> Vec<i64> {
        let mut level = vec![-1; self.out.len()];
        let mut queue = VecDeque::from([s]);
        level[s] = 0;
        while let Some(u) = queue.pop_front() {
            for &a in &self.out[u] {
                let arc = &self.arcs[a];
                if arc.cap > eps && level[arc.to] < 0 {
                    level[arc.to] = level[u] + 1;
                    queue.push_back(arc.to);
                }
            }
        }
        level
    }

    /// One blocking-flow augmentation along level-increasing arcs, iterative
    /// so a long chain cannot overflow the stack. Returns the amount pushed.
    fn augment(&mut self, s: usize, t: usize, level: &[i64], next: &mut [usize], eps: f64) -> f64 {
        let mut path: Vec<usize> = Vec::new();
        let mut u = s;
        loop {
            if u == t {
                let pushed = path.iter().map(|&a| self.arcs[a].cap).fold(f64::INFINITY, f64::min);
                for &a in &path {
                    self.arcs[a].cap -= pushed;
                    let r = self.arcs[a].rev;
                    self.arcs[r].cap += pushed;
                }
                return pushed;
            }
            let mut advanced = false;
            while next[u] < self.out[u].len() {
                let a = self.out[u][next[u]];
                let arc = &self.arcs[a];
                if arc.cap > eps && level[arc.to] == level[u] + 1 {
                    path.push(a);
                    u = arc.to;
                    advanced = true;
                    break;
                }
                next[u] += 1;
            }
            if !advanced {
                // Dead end: retreat, and never try this arc again this phase.
                match path.pop() {
                    None => return 0.0,
                    Some(a) => {
                        let back = self.arcs[self.arcs[a].rev].to;
                        next[back] += 1;
                        u = back;
                    }
                }
            }
        }
    }
}

fn check_cost(c: Option<f64>) -> Result<(), CutError> {
    match c {
        Some(v) if !v.is_finite() || v < 0.0 => Err(CutError::BadCost(v)),
        _ => Ok(()),
    }
}

/// The cheapest cut separating `sources` from `targets`. Exact.
///
/// `interrupted` is asked between phases and ends the search when it answers
/// `true` (the query deadline).
pub fn min_remediation_cut(
    net: &CutNetwork,
    interrupted: &dyn Fn() -> bool,
) -> Result<RemediationCut, CutError> {
    let n = net.node_count;
    if net.node_cost.len() != n {
        return Err(CutError::Misaligned { nodes: n, costs: net.node_cost.len() });
    }
    if net.sources.is_empty() {
        return Err(CutError::NoSources);
    }
    if net.targets.is_empty() {
        return Err(CutError::NoTargets);
    }
    for &v in net.sources.iter().chain(&net.targets) {
        if v >= n {
            return Err(CutError::NodeOutOfRange(v));
        }
    }
    for &(u, v, c) in &net.edges {
        if u >= n {
            return Err(CutError::NodeOutOfRange(u));
        }
        if v >= n {
            return Err(CutError::NodeOutOfRange(v));
        }
        check_cost(c)?;
    }
    for &c in &net.node_cost {
        check_cost(c)?;
    }

    // "Cannot be cut": more than every finite cost together, so any cut that
    // has to use one costs more than every cut that does not.
    let finite: f64 = net
        .node_cost
        .iter()
        .flatten()
        .chain(net.edges.iter().filter_map(|e| e.2.as_ref()))
        .sum();
    let uncuttable = finite * 2.0 + 1.0;
    // Below this, capacity left on an arc is rounding, not capacity.
    let eps = 1e-9 * (finite + 1.0);

    let (s, t) = (2 * n, 2 * n + 1);
    let mut g = Flow::new(2 * n + 2);
    for v in 0..n {
        let cap = net.node_cost[v].unwrap_or(uncuttable);
        let what = net.node_cost[v].map(|_| Cuttable::Node(v));
        g.add(2 * v, 2 * v + 1, cap, what);
    }
    for (i, &(u, v, c)) in net.edges.iter().enumerate() {
        g.add(2 * u + 1, 2 * v, c.unwrap_or(uncuttable), c.map(|_| Cuttable::Edge(i)));
    }
    let mut sources = net.sources.clone();
    sources.sort_unstable();
    sources.dedup();
    let mut targets = net.targets.clone();
    targets.sort_unstable();
    targets.dedup();
    for &v in &sources {
        g.add(s, 2 * v, uncuttable, None);
    }
    for &v in &targets {
        g.add(2 * v + 1, t, uncuttable, None);
    }

    let mut flow = 0.0;
    let mut augmentations = 0usize;
    loop {
        if interrupted() {
            return Err(CutError::Interrupted);
        }
        let level = g.levels(s, eps);
        if level[t] < 0 {
            break;
        }
        let mut next = vec![0usize; g.out.len()];
        loop {
            let pushed = g.augment(s, t, &level, &mut next, eps);
            if pushed <= eps {
                break;
            }
            flow += pushed;
            augmentations += 1;
            if flow >= uncuttable {
                // An uncuttable path: no finite cut exists. Stop rather than
                // push the rest of an "infinite" flow.
                return Ok(RemediationCut { cost: None, nodes: Vec::new(), edges: Vec::new(), augmentations });
            }
        }
    }

    let side = g.reachable(s, eps);
    let (mut nodes, mut edges) = (Vec::new(), Vec::new());
    let mut cost = 0.0;
    for (from, arcs) in g.out.iter().enumerate() {
        if !side[from] {
            continue;
        }
        for &a in arcs {
            let arc = &g.arcs[a];
            if side[arc.to] {
                continue;
            }
            match arc.what {
                Some(Cuttable::Node(v)) => {
                    nodes.push(v);
                    cost += net.node_cost[v].unwrap_or(0.0);
                }
                Some(Cuttable::Edge(i)) => {
                    edges.push(i);
                    cost += net.edges[i].2.unwrap_or(0.0);
                }
                None => {}
            }
        }
    }
    nodes.sort_unstable();
    edges.sort_unstable();
    Ok(RemediationCut { cost: Some(cost), nodes, edges, augmentations })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn never() -> bool {
        false
    }

    /// Whether any target is reachable from any source once `cut_nodes` and
    /// `cut_edges` are removed.
    fn connected(net: &CutNetwork, cut_nodes: &[usize], cut_edges: &[usize]) -> bool {
        let gone = |v: usize| cut_nodes.contains(&v);
        let mut seen = vec![false; net.node_count];
        let mut queue: VecDeque<usize> = net.sources.iter().copied().filter(|&v| !gone(v)).collect();
        for &v in &queue {
            seen[v] = true;
        }
        while let Some(u) = queue.pop_front() {
            if net.targets.contains(&u) {
                return true;
            }
            for (i, &(a, b, _)) in net.edges.iter().enumerate() {
                if a == u && !cut_edges.contains(&i) && !gone(b) && !seen[b] {
                    seen[b] = true;
                    queue.push_back(b);
                }
            }
        }
        false
    }

    /// The cheapest cut by trying every subset of cuttable items.
    fn brute(net: &CutNetwork) -> Option<f64> {
        let items: Vec<(bool, usize, f64)> = net
            .node_cost
            .iter()
            .enumerate()
            .filter_map(|(v, c)| c.map(|c| (true, v, c)))
            .chain(net.edges.iter().enumerate().filter_map(|(i, e)| e.2.map(|c| (false, i, c))))
            .collect();
        let mut best: Option<f64> = None;
        for mask in 0u32..(1 << items.len()) {
            let (mut ns, mut es, mut cost) = (Vec::new(), Vec::new(), 0.0);
            for (bit, &(is_node, idx, c)) in items.iter().enumerate() {
                if mask & (1 << bit) != 0 {
                    if is_node { ns.push(idx) } else { es.push(idx) }
                    cost += c;
                }
            }
            if !connected(net, &ns, &es) && best.is_none_or(|b| cost < b) {
                best = Some(cost);
            }
        }
        best
    }

    #[test]
    fn a_chain_is_cut_at_its_cheapest_link() {
        // 0 -> 1 -> 2 -> 3; node 2 costs 3, edge 0->1 costs 5, edge 2->3 costs 2.
        let net = CutNetwork {
            node_count: 4,
            node_cost: vec![None, None, Some(3.0), None],
            edges: vec![(0, 1, Some(5.0)), (1, 2, None), (2, 3, Some(2.0))],
            sources: vec![0],
            targets: vec![3],
        };
        let cut = min_remediation_cut(&net, &never).unwrap();
        assert_eq!(cut.cost, Some(2.0));
        assert_eq!(cut.edges, vec![2]);
        assert!(cut.nodes.is_empty());
    }

    #[test]
    fn one_node_on_every_path_is_cheaper_than_each_path() {
        // Two entries reach a shared hub, which reaches the target two ways.
        let net = CutNetwork {
            node_count: 5,
            node_cost: vec![None, None, Some(4.0), None, None],
            edges: vec![
                (0, 2, Some(3.0)),
                (1, 2, Some(3.0)),
                (2, 3, Some(3.0)),
                (2, 4, Some(3.0)),
                (3, 4, None),
            ],
            sources: vec![0, 1],
            targets: vec![4],
        };
        let cut = min_remediation_cut(&net, &never).unwrap();
        assert_eq!(cut.cost, Some(4.0));
        assert_eq!(cut.nodes, vec![2]);
    }

    #[test]
    fn nothing_finite_separates_an_uncuttable_path() {
        let net = CutNetwork {
            node_count: 3,
            node_cost: vec![None, None, None],
            edges: vec![(0, 1, None), (1, 2, None), (0, 2, Some(1.0))],
            sources: vec![0],
            targets: vec![2],
        };
        assert_eq!(min_remediation_cut(&net, &never).unwrap().cost, None);
    }

    #[test]
    fn already_separated_costs_nothing() {
        let net = CutNetwork {
            node_count: 2,
            node_cost: vec![Some(1.0), Some(1.0)],
            edges: vec![(1, 0, None)],
            sources: vec![0],
            targets: vec![1],
        };
        let cut = min_remediation_cut(&net, &never).unwrap();
        assert_eq!(cut.cost, Some(0.0));
        assert!(cut.nodes.is_empty() && cut.edges.is_empty());
    }

    #[test]
    fn a_target_that_is_a_source_is_cut_at_itself() {
        let net = CutNetwork {
            node_count: 1,
            node_cost: vec![Some(7.0)],
            edges: vec![],
            sources: vec![0],
            targets: vec![0],
        };
        let cut = min_remediation_cut(&net, &never).unwrap();
        assert_eq!((cut.cost, cut.nodes), (Some(7.0), vec![0]));
    }

    #[test]
    fn bad_input_is_refused() {
        let base = CutNetwork {
            node_count: 2,
            node_cost: vec![None, None],
            edges: vec![(0, 1, Some(1.0))],
            sources: vec![0],
            targets: vec![1],
        };
        let with = |f: &dyn Fn(&mut CutNetwork)| {
            let mut n = base.clone();
            f(&mut n);
            min_remediation_cut(&n, &never)
        };
        assert_eq!(with(&|n| n.sources.clear()), Err(CutError::NoSources));
        assert_eq!(with(&|n| n.targets.clear()), Err(CutError::NoTargets));
        assert_eq!(with(&|n| n.targets = vec![9]), Err(CutError::NodeOutOfRange(9)));
        assert_eq!(with(&|n| n.edges[0].2 = Some(-1.0)), Err(CutError::BadCost(-1.0)));
        assert!(matches!(with(&|n| n.node_cost[0] = Some(f64::NAN)), Err(CutError::BadCost(_))));
        assert_eq!(
            with(&|n| n.node_cost.push(None)),
            Err(CutError::Misaligned { nodes: 2, costs: 3 })
        );
        assert_eq!(min_remediation_cut(&base, &|| true), Err(CutError::Interrupted));
    }

    /// Checked against every subset of cuttable items, on random graphs.
    #[test]
    fn agrees_with_brute_force_on_random_graphs() {
        // A small LCG: deterministic, no dependency.
        let mut seed: u64 = 0x2213;
        let mut rand = move |m: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) % m
        };
        for _ in 0..1500 {
            let n = 2 + rand(5) as usize;
            let node_cost: Vec<Option<f64>> =
                (0..n).map(|_| (rand(3) > 0).then(|| rand(6) as f64)).collect();
            let m = rand(8) as usize;
            let edges: Vec<(usize, usize, Option<f64>)> = (0..m)
                .map(|_| (rand(n as u64) as usize, rand(n as u64) as usize, (rand(3) > 0).then(|| rand(6) as f64)))
                .collect();
            let cuttable = node_cost.iter().flatten().count() + edges.iter().filter(|e| e.2.is_some()).count();
            if cuttable > 12 {
                continue;
            }
            let net = CutNetwork {
                node_count: n,
                node_cost,
                edges,
                sources: vec![rand(n as u64) as usize],
                targets: vec![rand(n as u64) as usize, rand(n as u64) as usize],
            };
            let cut = min_remediation_cut(&net, &never).unwrap();
            assert_eq!(cut.cost, brute(&net), "{net:?}");
            if cut.cost.is_some() {
                assert!(!connected(&net, &cut.nodes, &cut.edges), "the cut leaves a path: {net:?} {cut:?}");
            }
        }
    }
}

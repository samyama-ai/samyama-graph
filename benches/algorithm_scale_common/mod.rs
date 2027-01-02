//! What `benches/algorithm_scale_benchmark.rs` works out for itself: the graph
//! it runs on, the budget each run is held to, and the checks a result has to
//! pass (ALGO-07, #1685). Tested on small graphs by `tests/algorithm_scale.rs`.

// The benchmark uses all of it; the test only part.
#![allow(dead_code)]

use rayon::prelude::*;
use samyama_graph_algorithms::common::{GraphView, NodeId};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

/// The size ALGO-07 asks for.
pub const TARGET_EDGES: usize = 1_000_000_000;

/// Sources a sampled betweenness run walks from.
pub const BETWEENNESS_SOURCES: usize = 32;
pub const BETWEENNESS_SEED: u64 = 42;

/// Louvain's pass limit, as `algo.louvain` sets it.
pub const LOUVAIN_PASSES: usize = 20;

/// An algorithm ALGO-07 names, and the seconds it may take at 1B edges on a
/// Server-tier host. `docs/ALGORITHM-SCALE.md` publishes the same figures, and
/// a test holds the two together.
pub struct Budget {
    pub algorithm: &'static str,
    pub seconds: f64,
}

pub const BUDGETS: [Budget; 4] = [
    Budget { algorithm: "pagerank", seconds: 300.0 },
    Budget { algorithm: "wcc", seconds: 60.0 },
    Budget { algorithm: "louvain", seconds: 1800.0 },
    Budget { algorithm: "betweenness", seconds: 1800.0 },
];

pub fn budget(algorithm: &str) -> Option<f64> {
    BUDGETS.iter().find(|b| b.algorithm == algorithm).map(|b| b.seconds)
}

/// What a finished run says about ALGO-07.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// At 1B edges or more, its checks passed, inside its budget.
    Met,
    /// At 1B edges or more, and too slow or wrong.
    NotMet,
    /// Below 1B edges: no evidence either way, however fast it was.
    NotEvidence,
}

impl Verdict {
    pub fn of(edges: usize, seconds: f64, budget: f64, checks_passed: bool) -> Self {
        if edges < TARGET_EDGES {
            Verdict::NotEvidence
        } else if checks_passed && seconds <= budget {
            Verdict::Met
        } else {
            Verdict::NotMet
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Verdict::Met => "MET",
            Verdict::NotMet => "NOT MET",
            Verdict::NotEvidence => "NOT EVIDENCE",
        }
    }
}

// ------------------------------------------------------------------ memory

/// Bytes the graph itself takes: both CSR halves, the id list and the id map.
pub fn graph_bytes(nodes: usize, edges: usize) -> u128 {
    // A std `HashMap` holds a power of two of slots, at most 7/8 full, each a
    // key, a value and a control byte.
    let slots = (nodes as u128 * 8 / 7 + 1).next_power_of_two();
    2 * 8 * edges as u128 + 3 * 8 * nodes as u128 + slots * 17
}

/// Bytes a run needs at its peak: the graph, and the hungriest algorithm.
///
/// That is Louvain: 44 bytes a node, then the contracted graph, whose size
/// depends on the communities found and is allowed 4 bytes an edge here.
pub fn run_bytes(nodes: usize, edges: usize) -> u128 {
    graph_bytes(nodes, edges) + 44 * nodes as u128 + 4 * edges as u128
}

// ------------------------------------------------------------------- graph

/// Graph500's Kronecker probabilities: a power-law graph with a few very
/// large hubs, the shape that makes these algorithms hard to run evenly.
const A: u64 = 57;
const B: u64 = 19;
const C: u64 = 19;

fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Shuffle node numbers within `scale` bits, one to one. Without it the hubs
/// are the lowest numbers and share cache lines, which flatters every timing.
pub fn shuffled(x: usize, scale: u32) -> usize {
    let mask = (1usize << scale) - 1;
    let shift = (scale / 2).max(1);
    let x = x.wrapping_mul(0x9E37_79B1) & mask;
    let x = x ^ (x >> shift);
    let x = x.wrapping_mul(0x85EB_CA6B) & mask;
    x ^ (x >> shift)
}

/// The `i`-th edge of the graph for `seed`: the same whichever thread asks.
pub fn edge(i: usize, scale: u32, seed: u64) -> (usize, usize) {
    let (mut u, mut v) = (0, 0);
    let mut bits = 0;
    for level in 0..scale {
        if level % 4 == 0 {
            // 16 bits a level, so one draw covers four.
            bits = mix(seed ^ mix((i as u64) << 6 | u64::from(level / 4)));
        }
        let r = ((bits & 0xFFFF) * 100) >> 16;
        bits >>= 16;
        let (down, right) = match r {
            r if r < A => (0, 0),
            r if r < A + B => (0, 1),
            r if r < A + B + C => (1, 0),
            _ => (1, 1),
        };
        u = u << 1 | down;
        v = v << 1 | right;
    }
    (shuffled(u, scale), shuffled(v, scale))
}

/// A graph of `2^scale` nodes and `edges` directed edges.
///
/// Built in place. Holding a list of a billion edges beside the CSR would
/// double the memory, so the edges are made three times instead: to count
/// them, to place them out, and to place them in. Self-loops and parallel
/// edges are kept, as Graph500 keeps them.
pub fn build_graph(scale: u32, edges: usize, seed: u64) -> GraphView {
    let n = 1usize << scale;
    let atomics = |len: usize| -> Vec<AtomicUsize> { (0..len).into_par_iter().map(|_| AtomicUsize::new(0)).collect() };

    let out_counts = atomics(n + 1);
    let in_counts = atomics(n + 1);
    (0..edges).into_par_iter().for_each(|i| {
        let (u, v) = edge(i, scale, seed);
        out_counts[u + 1].fetch_add(1, Relaxed);
        in_counts[v + 1].fetch_add(1, Relaxed);
    });
    let half = |counts: Vec<AtomicUsize>, outgoing: bool| {
        let mut offsets: Vec<usize> = counts.into_iter().map(AtomicUsize::into_inner).collect();
        for i in 0..n {
            offsets[i + 1] += offsets[i];
        }
        let next: Vec<AtomicUsize> = offsets[..n].par_iter().map(|&o| AtomicUsize::new(o)).collect();
        let slots = atomics(edges);
        (0..edges).into_par_iter().for_each(|i| {
            let (u, v) = edge(i, scale, seed);
            let (from, to) = if outgoing { (u, v) } else { (v, u) };
            slots[next[from].fetch_add(1, Relaxed)].store(to, Relaxed);
        });
        // Collected in place: a `Vec` of the same layout reuses its memory.
        let mut slots: Vec<usize> = slots.into_iter().map(AtomicUsize::into_inner).collect();
        sort_rows(&offsets, &mut slots);
        (offsets, slots)
    };
    let (out_offsets, out_targets) = half(out_counts, true);
    let (in_offsets, in_sources) = half(in_counts, false);

    let index_to_node: Vec<NodeId> = (0..n as NodeId).collect();
    let mut node_to_index = HashMap::with_capacity(n);
    node_to_index.extend(index_to_node.iter().map(|&id| (id, id as usize)));
    GraphView { node_count: n, index_to_node, node_to_index, out_offsets, out_targets, in_offsets, in_sources, weights: None }
}

/// Put each row in ascending order: threads placed them in any order, and the
/// graph has to be the same one every time.
fn sort_rows(offsets: &[usize], slots: &mut [usize]) {
    const ROWS: usize = 1024;
    let mut blocks = Vec::new();
    let mut rest = slots;
    for block in 0..(offsets.len() - 1).div_ceil(ROWS) {
        let first = block * ROWS;
        let last = (first + ROWS).min(offsets.len() - 1);
        let (head, tail) = std::mem::take(&mut rest).split_at_mut(offsets[last] - offsets[first]);
        blocks.push((first, last, head));
        rest = tail;
    }
    blocks.into_par_iter().for_each(|(first, last, slots)| {
        for u in first..last {
            slots[offsets[u] - offsets[first]..offsets[u + 1] - offsets[first]].sort_unstable();
        }
    });
}

// ------------------------------------------------------------------ checks
//
// A run "completes" when its answer holds up, not when it returns.

/// Every node scored, and the scores a probability distribution.
pub fn check_pagerank(nodes: usize, scores: &HashMap<NodeId, f64>) -> Result<String, String> {
    if scores.len() != nodes {
        return Err(format!("{} scores for {nodes} nodes", scores.len()));
    }
    if let Some((id, s)) = scores.iter().find(|(_, s)| !(s.is_finite() && **s > 0.0)) {
        return Err(format!("node {id} scored {s}"));
    }
    let sum: f64 = scores.values().sum();
    if (sum - 1.0).abs() > 1e-6 {
        return Err(format!("scores sum to {sum}, not 1"));
    }
    Ok(format!("scores sum to {sum:.9}"))
}

/// Both ends of every edge in one component, and each component named by its
/// smallest member. Together with a count that is the whole definition, but
/// for two components wrongly joined, which the edge test cannot see.
pub fn check_wcc(view: &GraphView, labels: &[usize]) -> Result<String, String> {
    if labels.len() != view.node_count {
        return Err(format!("{} labels for {} nodes", labels.len(), view.node_count));
    }
    let bad = (0..view.node_count).into_par_iter().find_any(|&u| {
        labels[u] > u || labels[labels[u]] != labels[u] || view.successors(u).iter().any(|&v| labels[u] != labels[v])
    });
    if let Some(u) = bad {
        return Err(format!("node {u} is in component {}, and that does not hold", labels[u]));
    }
    let components = labels.par_iter().enumerate().filter(|&(u, &c)| u == c).count();
    Ok(format!("{components} components"))
}

/// A partition better than leaving every node alone.
pub fn check_louvain(nodes: usize, communities: &[usize], modularity: Option<f64>) -> Result<String, String> {
    if communities.len() != nodes {
        return Err(format!("{} communities for {nodes} nodes", communities.len()));
    }
    let count = communities.iter().max().map_or(0, |m| m + 1);
    match modularity {
        Some(q) if q > 0.0 && q <= 1.0 => Ok(format!("{count} communities, modularity {q:.4}")),
        other => Err(format!("{count} communities, modularity {other:?}")),
    }
}

/// Finite, non-negative scores, some of them above zero.
pub fn check_betweenness(nodes: usize, scores: &[f64]) -> Result<String, String> {
    if scores.len() != nodes {
        return Err(format!("{} scores for {nodes} nodes", scores.len()));
    }
    if let Some(u) = scores.iter().position(|s| !(s.is_finite() && *s >= 0.0)) {
        return Err(format!("node {u} scored {}", scores[u]));
    }
    let between = scores.iter().filter(|s| **s > 0.0).count();
    if between == 0 {
        return Err("no node lies between any two others".to_string());
    }
    Ok(format!("{between} nodes scored above zero"))
}

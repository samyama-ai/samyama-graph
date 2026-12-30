//! Vectorized Tropical-Counting Semiring GPML `WALK` Engine (#2596).
//!
//! Exploits Markovian Bellman Optimality on the epsilon-free Segment Product
//! Graph `G x A_P`:
//! - For `WALK` + `ALL SHORTEST` / `ANY SHORTEST` (bounded or unbounded) and
//!   `WALK` + `ANY` (bounded or unbounded), each product state `(NodeId, q)` is
//!   expanded at most once at its minimum BFS depth `d[node, q]`, running in
//!   `O(|Q_P| * (|V| + |E|))` per anchor without enumerating non-shortest walks.
//! - For bounded `WALK` + `ALL`, propagates 64-bit integer multiplicity vectors
//!   across layered product frontiers in `O(K * |Q_P| * |E|)` with zero path
//!   allocations whenever only endpoint bindings/counts are observed.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::graph::{EdgeId, EdgeType, GraphStore, Label, NodeId, PropertyValue};
use crate::query::ast::{Direction, PathSelector};
use crate::query::executor::operator::SubgraphScopeRef;
use crate::query::executor::{ExecutionError, ExecutionResult};

/// Cap on materialized row emission for unaggregated `WALK` queries so a cyclic
/// `RETURN y` without `COUNT(*)` fails cleanly rather than exhausting RAM.
pub const MAX_WALK_EMITTED_ROWS: u64 = 5_000_000;

/// Compiled specification of a single segment `(prev)-[edge]->{min..max}(target)`.
#[derive(Debug, Clone)]
pub struct GpmlSegmentSpec {
    pub edge_types: Vec<String>,
    pub type_ids: Option<Vec<u16>>,
    pub direction: Direction,
    pub min_hops: usize,
    pub max_hops: usize,
    pub edge_properties: HashMap<String, PropertyValue>,
    pub rel_variable: Option<Arc<str>>,
    pub rel_is_list: bool,
    pub target_var: Arc<str>,
    pub target_var_named: bool,
    pub target_labels: Vec<Label>,
    pub target_props: Vec<(String, PropertyValue)>,
    pub target_ids: Option<Arc<HashSet<NodeId>>>,
}

impl GpmlSegmentSpec {
    pub fn resolve_types(&mut self, store: &GraphStore) {
        if self.edge_types.is_empty() || self.type_ids.is_some() {
            return;
        }
        let ids = self
            .edge_types
            .iter()
            .filter_map(|t| store.edge_type_id(&EdgeType::new(t.as_str())))
            .collect();
        self.type_ids = Some(ids);
    }

    #[inline]
    pub fn node_ok(
        &self,
        node: NodeId,
        required: Option<NodeId>,
        subgraph: Option<&SubgraphScopeRef>,
        store: &GraphStore,
    ) -> bool {
        if let Some(req) = required {
            if node != req {
                return false;
            }
        }
        if subgraph.is_some_and(|s| !s.contains_node(store, node)) {
            return false;
        }
        if let Some(ids) = &self.target_ids {
            if !ids.contains(&node) {
                return false;
            }
        }
        if self.target_labels.is_empty() && self.target_props.is_empty() {
            return true;
        }
        match store.get_node(node) {
            Some(n) => {
                self.target_labels.iter().all(|l| n.has_label(l))
                    && self
                        .target_props
                        .iter()
                        .all(|(k, v)| store.node_property(n.id, k).as_ref() == Some(v))
            }
            None => false,
        }
    }

    pub fn for_each_neighbor(
        &self,
        node: NodeId,
        subgraph: Option<&SubgraphScopeRef>,
        store: &GraphStore,
        mut visit: impl FnMut(NodeId, EdgeId),
    ) {
        let type_filter = self.type_ids.as_deref();
        let single_type = match type_filter {
            Some([t]) => Some(*t),
            _ => None,
        };
        let mut with_edge = |nb: NodeId, eid: EdgeId| {
            if subgraph.is_some_and(|s| !s.contains_edge(store, eid)) {
                return;
            }
            if self.edge_properties.is_empty()
                || self
                    .edge_properties
                    .iter()
                    .all(|(k, v)| store.edge_property(eid, k).as_ref() == Some(v))
            {
                visit(nb, eid);
            }
        };
        let mut walk_dir = |outgoing: bool| {
            if let Some(t) = single_type {
                if let Some(idx) = store
                    .type_adjacency_if_built(t, outgoing)
                    .or_else(|| store.type_adjacency(t, outgoing))
                {
                    for &(nb, eid) in idx.neighbors(node) {
                        with_edge(nb, eid);
                    }
                    return;
                }
            }
            if outgoing {
                store.for_each_outgoing_neighbor(node, type_filter, &mut with_edge);
            } else {
                store.for_each_incoming_neighbor(node, type_filter, &mut with_edge);
            }
        };
        match self.direction {
            Direction::Outgoing => walk_dir(true),
            Direction::Incoming => walk_dir(false),
            Direction::Both => {
                walk_dir(true);
                walk_dir(false);
            }
        }
    }
}

/// One transition out of an automaton state `q`.
#[derive(Debug, Clone, Copy)]
pub struct AutomatonStep {
    pub seg_idx: usize,
    pub next_state: usize,
    pub completes_segment: bool,
}

/// Epsilon-free counter automaton `A_P` for `m >= 1` quantified segments.
#[derive(Debug, Clone)]
pub struct SegmentAutomaton {
    pub num_segments: usize,
    pub boundary_state: Vec<usize>,
    pub steps_from: Vec<Vec<AutomatonStep>>,
    pub aut_rem_lb: Vec<usize>,
    pub num_states: usize,
    pub accept_state: usize,
    pub empty_language: bool,
}

impl SegmentAutomaton {
    pub fn compile(segs: &[GpmlSegmentSpec], saturate_unbounded: bool, cap_unbounded: usize) -> Self {
        let m = segs.len();
        let mut boundary_state = vec![0usize; m + 1];
        let mut steps_from: Vec<Vec<AutomatonStep>> = Vec::new();
        let mut state_rem: Vec<usize> = Vec::new();

        if segs.iter().any(|s| s.min_hops > s.max_hops) {
            return Self {
                num_segments: m,
                boundary_state,
                steps_from,
                aut_rem_lb: Vec::new(),
                num_states: 0,
                accept_state: 0,
                empty_language: true,
            };
        }

        let mut suffix_min = vec![0usize; m + 1];
        for j in (0..m).rev() {
            suffix_min[j] = suffix_min[j + 1].saturating_add(segs[j].min_hops);
        }

        let mut idx = 0usize;
        for j in 0..=m {
            boundary_state[j] = idx;
            steps_from.push(Vec::new());
            state_rem.push(suffix_min[j]);
            idx += 1;
        }

        for (j, seg) in segs.iter().enumerate() {
            let (cap, saturates) = if saturate_unbounded && (seg.max_hops == usize::MAX || m == 1) {
                (seg.min_hops.max(1), true)
            } else if seg.max_hops == usize::MAX {
                (cap_unbounded, false)
            } else {
                (seg.max_hops, false)
            };
            let mut interior = Vec::with_capacity(cap);
            for r in 1..=cap {
                interior.push(idx);
                steps_from.push(Vec::new());
                let rem_in_seg = seg.min_hops.saturating_sub(r);
                state_rem.push(rem_in_seg.saturating_add(suffix_min[j + 1]));
                idx += 1;
            }
            if cap >= 1 {
                let b_j = boundary_state[j];
                steps_from[b_j].push(AutomatonStep {
                    seg_idx: j,
                    next_state: interior[0],
                    completes_segment: 1 >= seg.min_hops,
                });
                for r in 1..=cap {
                    let s_r = interior[r - 1];
                    if r < cap {
                        steps_from[s_r].push(AutomatonStep {
                            seg_idx: j,
                            next_state: interior[r],
                            completes_segment: (r + 1) >= seg.min_hops,
                        });
                    } else if saturates {
                        steps_from[s_r].push(AutomatonStep {
                            seg_idx: j,
                            next_state: s_r,
                            completes_segment: true,
                        });
                    }
                }
            }
        }

        let accept_state = boundary_state[m];
        Self {
            num_segments: m,
            boundary_state,
            steps_from,
            aut_rem_lb: state_rem,
            num_states: idx,
            accept_state,
            empty_language: false,
        }
    }

    /// Returns `(boundary_state, end_seg_exclusive)` reachable from `start_seg` via 0-hop segments at `node`.
    pub fn zero_hop_closure(
        &self,
        segs: &[GpmlSegmentSpec],
        node: NodeId,
        start_seg: usize,
        req_nodes: &[Option<NodeId>],
        subgraph: Option<&SubgraphScopeRef>,
        store: &GraphStore,
    ) -> Vec<(usize, usize)> {
        let mut out = vec![(self.boundary_state[start_seg], start_seg)];
        let mut cur = start_seg;
        while cur < self.num_segments {
            let seg = &segs[cur];
            if seg.min_hops == 0 && seg.node_ok(node, req_nodes[cur], subgraph, store) {
                cur += 1;
                out.push((self.boundary_state[cur], cur));
            } else {
                break;
            }
        }
        out
    }
}

/// Full Level-2 path + segment-binding witness for one matched path.
#[derive(Debug, Clone)]
pub struct EmittedGpmlMatch {
    pub end_node: NodeId,
    pub boundary_nodes: Vec<NodeId>,
    pub seg_edges: Vec<Vec<EdgeId>>,
    pub all_nodes: Vec<NodeId>,
    pub all_edges: Vec<EdgeId>,
}

/// Level-1 Tropical-Counting Semiring `WALK` evaluator returning `(end_node, length_hint, count)`.
///
/// Allocates zero path vectors or predecessor graphs during traversal.
pub fn eval_walk_counts_only(
    source_id: NodeId,
    segs: &[GpmlSegmentSpec],
    selector: PathSelector,
    req_nodes: &[Option<NodeId>],
    suppress_positive_self_cycle: bool,
    allow_factorized: bool,
    subgraph: Option<&SubgraphScopeRef>,
    store: &GraphStore,
) -> ExecutionResult<Vec<(NodeId, usize, u64)>> {
    let saturate = selector != PathSelector::All;
    let aut = SegmentAutomaton::compile(segs, saturate, 0);
    if aut.empty_language {
        return Ok(Vec::new());
    }

    if selector != PathSelector::All {
        // Bellman-Optimal Layered Product BFS: `O(|Q_P| * (|V| + |E|))`
        let single_per_end = selector.is_single();
        let mut dist: HashMap<(NodeId, usize), usize> = HashMap::new();
        let mut ways: HashMap<(NodeId, usize), u64> = HashMap::new();
        let mut best_end: HashMap<NodeId, (usize, u64)> = HashMap::new();
        let mut end_order: Vec<NodeId> = Vec::new();
        let mut layer: Vec<(NodeId, usize)> = Vec::new();

        for (b_state, _) in aut.zero_hop_closure(segs, source_id, 0, req_nodes, subgraph, store) {
            if b_state == aut.accept_state {
                let entry = best_end.entry(source_id).or_insert_with(|| {
                    end_order.push(source_id);
                    (0, 0)
                });
                entry.1 = entry.1.saturating_add(1);
            } else {
                let key = (source_id, b_state);
                if let std::collections::hash_map::Entry::Vacant(e) = dist.entry(key) {
                    e.insert(0);
                    layer.push(key);
                }
                *ways.entry(key).or_insert(0) += 1;
            }
        }

        let max_horizon: usize = if segs.iter().any(|s| s.max_hops == usize::MAX) {
            usize::MAX
        } else {
            segs.iter().map(|s| s.max_hops).sum()
        };
        let pinned_final = req_nodes[segs.len() - 1];
        let mut depth = 0usize;

        while !layer.is_empty() && depth < max_horizon {
            if let Some(pin) = pinned_final {
                if best_end.contains_key(&pin) {
                    break;
                }
            }
            depth += 1;
            let mut nxt: Vec<(NodeId, usize)> = Vec::new();
            for &(u, q) in &layer {
                let w_uq = ways[&(u, q)];
                for &step in &aut.steps_from[q] {
                    segs[step.seg_idx].for_each_neighbor(u, subgraph, store, |v, _eid| {
                        let mut record_target = |tq: usize| {
                            if tq == aut.accept_state {
                                if suppress_positive_self_cycle && v == source_id {
                                    return;
                                }
                                match best_end.get_mut(&v) {
                                    None => {
                                        end_order.push(v);
                                        best_end.insert(v, (depth, if single_per_end { 1 } else { w_uq }));
                                    }
                                    Some((best_d, cnt)) if !single_per_end && *best_d == depth => {
                                        *cnt = cnt.saturating_add(w_uq);
                                    }
                                    _ => {}
                                }
                                return;
                            }
                            let nkey = (v, tq);
                            match dist.get(&nkey).copied() {
                                None => {
                                    dist.insert(nkey, depth);
                                    ways.insert(nkey, if single_per_end { 1 } else { w_uq });
                                    nxt.push(nkey);
                                }
                                Some(d) if !single_per_end && d == depth => {
                                    if let Some(w) = ways.get_mut(&nkey) {
                                        *w = w.saturating_add(w_uq);
                                    }
                                }
                                _ => {}
                            }
                        };
                        record_target(step.next_state);
                        if step.completes_segment
                            && segs[step.seg_idx].node_ok(v, req_nodes[step.seg_idx], subgraph, store)
                        {
                            for (b_st, _) in aut.zero_hop_closure(
                                segs,
                                v,
                                step.seg_idx + 1,
                                req_nodes,
                                subgraph,
                                store,
                            ) {
                                record_target(b_st);
                            }
                        }
                    });
                }
            }
            layer = nxt;
        }

        let total_rows: u64 = end_order.iter().map(|v| best_end[v].1).sum();
        if !allow_factorized && total_rows > MAX_WALK_EMITTED_ROWS {
            return Err(ExecutionError::PlanningError(format!(
                "WALK pattern produced {total_rows} row multiplicities (> {MAX_WALK_EMITTED_ROWS}); \
                 tighten hop bounds or add selective filters"
            )));
        }
        return Ok(end_order
            .into_iter()
            .map(|v| {
                let (d, c) = best_end[&v];
                (v, d, c)
            })
            .collect());
    }

    // Bounded `WALK ALL`: Counting-Semiring frontier vector propagation `O(K * |Q_P| * |E|)`
    let max_horizon: usize = segs.iter().map(|s| s.max_hops).sum();
    let mut frontier: HashMap<(NodeId, usize), u64> = HashMap::new();
    let mut end_counts: HashMap<NodeId, (usize, u64)> = HashMap::new();
    let mut end_order: Vec<NodeId> = Vec::new();

    for (b_state, _) in aut.zero_hop_closure(segs, source_id, 0, req_nodes, subgraph, store) {
        if b_state == aut.accept_state {
            let entry = end_counts.entry(source_id).or_insert_with(|| {
                end_order.push(source_id);
                (0, 0)
            });
            entry.1 += 1;
        } else {
            *frontier.entry((source_id, b_state)).or_insert(0) += 1;
        }
    }

    for depth in 1..=max_horizon {
        if frontier.is_empty() {
            break;
        }
        let mut nxt: HashMap<(NodeId, usize), u64> = HashMap::new();
        for (&(u, q), &w_uq) in &frontier {
            for &step in &aut.steps_from[q] {
                if depth + aut.aut_rem_lb[step.next_state] > max_horizon
                    && !(step.completes_segment && depth + aut.aut_rem_lb[aut.boundary_state[step.seg_idx + 1]] <= max_horizon)
                {
                    continue;
                }
                segs[step.seg_idx].for_each_neighbor(u, subgraph, store, |v, _eid| {
                    if step.next_state != aut.accept_state
                        && depth + aut.aut_rem_lb[step.next_state] <= max_horizon
                    {
                        *nxt.entry((v, step.next_state)).or_insert(0) += w_uq;
                    }
                    if step.completes_segment
                        && segs[step.seg_idx].node_ok(v, req_nodes[step.seg_idx], subgraph, store)
                    {
                        for (b_st, _) in aut.zero_hop_closure(
                            segs,
                            v,
                            step.seg_idx + 1,
                            req_nodes,
                            subgraph,
                            store,
                        ) {
                            if b_st == aut.accept_state {
                                let entry = end_counts.entry(v).or_insert_with(|| {
                                    end_order.push(v);
                                    (depth, 0)
                                });
                                entry.1 = entry.1.saturating_add(w_uq);
                            } else if depth + aut.aut_rem_lb[b_st] <= max_horizon {
                                *nxt.entry((v, b_st)).or_insert(0) += w_uq;
                            }
                        }
                    }
                });
            }
        }
        frontier = nxt;
    }

    let total_rows: u64 = end_order.iter().map(|v| end_counts[v].1).sum();
    if !allow_factorized && total_rows > MAX_WALK_EMITTED_ROWS {
        return Err(ExecutionError::PlanningError(format!(
            "WALK pattern produced {total_rows} row multiplicities (> {MAX_WALK_EMITTED_ROWS}); \
             tighten hop bounds or add selective filters"
        )));
    }
    Ok(end_order
        .into_iter()
        .map(|v| {
            let (d, c) = end_counts[&v];
            (v, d, c)
        })
        .collect())
}

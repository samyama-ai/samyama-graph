//! Bellman-Optimal Predecessor-DAG Witness Reconstruction for GPML `WALK` (#2596).
//!
//! Reconstructs exact Level-2 `Value::Path`, per-segment relationship lists,
//! and intermediate boundary node bindings for `WALK` (`ANY`, `ANY SHORTEST`,
//! `ALL SHORTEST`) in `O(|Q_P| * (|V| + |E|))` search + optimal-witness output
//! size, without enumerating non-shortest walks.

use std::collections::HashMap;

use crate::graph::{EdgeId, GraphStore, NodeId};
use crate::query::ast::PathSelector;
use crate::query::executor::gpml_semiring::{
    EmittedGpmlMatch, GpmlSegmentSpec, SegmentAutomaton, MAX_WALK_EMITTED_ROWS,
};
use crate::query::executor::operator::SubgraphScopeRef;
use crate::query::executor::{ExecutionError, ExecutionResult};

#[derive(Default)]
pub struct DenseSlotMap {
    map: HashMap<u64, u32>,
}

impl DenseSlotMap {
    #[inline]
    pub fn slot(&mut self, raw: u64) -> u32 {
        let next = self.map.len() as u32;
        *self.map.entry(raw).or_insert(next)
    }
}

#[derive(Clone, Default)]
pub struct HybridBitmask {
    lo: u128,
    hi: Vec<u64>,
}

impl HybridBitmask {
    #[inline]
    pub fn contains(&self, slot: u32) -> bool {
        if slot < 128 {
            (self.lo & (1u128 << slot)) != 0
        } else {
            let idx = ((slot - 128) / 64) as usize;
            let bit = (slot - 128) % 64;
            self.hi.get(idx).is_some_and(|w| (*w & (1u64 << bit)) != 0)
        }
    }

    #[inline]
    pub fn contains_except(&self, slot: u32, exempt_slot: u32) -> bool {
        slot != exempt_slot && self.contains(slot)
    }

    #[inline]
    pub fn insert(&mut self, slot: u32) {
        if slot < 128 {
            self.lo |= 1u128 << slot;
        } else {
            let idx = ((slot - 128) / 64) as usize;
            let bit = (slot - 128) % 64;
            if self.hi.len() <= idx {
                self.hi.resize(idx + 1, 0);
            }
            self.hi[idx] |= 1u64 << bit;
        }
    }
}

#[derive(Clone, Copy)]
struct DagPred {
    prev_node: NodeId,
    prev_q: usize,
    edge_id: EdgeId,
    seg_idx: usize,
    completed_start: usize,
    completed_end: usize,
}

/// Level-2 Predecessor-DAG shortest-walk evaluator for `WALK` (`ANY`, `ANY SHORTEST`, `ALL SHORTEST`).
pub fn eval_walk_shortest_paths(
    source_id: NodeId,
    segs: &[GpmlSegmentSpec],
    selector: PathSelector,
    req_nodes: &[Option<NodeId>],
    suppress_positive_self_cycle: bool,
    subgraph: Option<&SubgraphScopeRef>,
    store: &GraphStore,
) -> ExecutionResult<Vec<EmittedGpmlMatch>> {
    let aut = SegmentAutomaton::compile(segs, true, 0);
    if aut.empty_language {
        return Ok(Vec::new());
    }
    let m = segs.len();
    let single_per_end = selector.is_single();
    let mut dist: HashMap<(NodeId, usize), usize> = HashMap::new();
    let mut preds: HashMap<(NodeId, usize), Vec<DagPred>> = HashMap::new();
    let mut init_ranges: HashMap<(NodeId, usize), Vec<usize>> = HashMap::new();
    let mut best_end_len: HashMap<NodeId, usize> = HashMap::new();
    let mut end_preds: HashMap<NodeId, Vec<Option<DagPred>>> = HashMap::new();
    let mut end_order: Vec<NodeId> = Vec::new();
    let mut layer: Vec<(NodeId, usize)> = Vec::new();

    for (b_state, end_seg) in aut.zero_hop_closure(segs, source_id, 0, req_nodes, subgraph, store) {
        if b_state == aut.accept_state {
            best_end_len.insert(source_id, 0);
            let entry = end_preds.entry(source_id).or_insert_with(|| {
                end_order.push(source_id);
                Vec::new()
            });
            if !single_per_end || entry.is_empty() {
                entry.push(None);
            }
        } else {
            let key = (source_id, b_state);
            if let std::collections::hash_map::Entry::Vacant(e) = dist.entry(key) {
                e.insert(0);
                preds.insert(key, Vec::new());
                layer.push(key);
            }
            let ir = init_ranges.entry(key).or_default();
            if !single_per_end || ir.is_empty() {
                ir.push(end_seg);
            }
        }
    }

    let max_horizon: usize = if segs.iter().any(|s| s.max_hops == usize::MAX) {
        usize::MAX
    } else {
        segs.iter().map(|s| s.max_hops).sum()
    };
    let pinned_final = req_nodes[m - 1];
    let mut depth = 0usize;

    while !layer.is_empty() && depth < max_horizon {
        if let Some(pin) = pinned_final {
            if best_end_len.contains_key(&pin) {
                break;
            }
        }
        depth += 1;
        let mut nxt: Vec<(NodeId, usize)> = Vec::new();
        for &(u, q) in &layer {
            for &step in &aut.steps_from[q] {
                segs[step.seg_idx].for_each_neighbor(u, subgraph, store, |v, eid| {
                    let mut add_transition = |tq: usize, c_start: usize, c_end: usize| {
                        let dp = DagPred {
                            prev_node: u,
                            prev_q: q,
                            edge_id: eid,
                            seg_idx: step.seg_idx,
                            completed_start: c_start,
                            completed_end: c_end,
                        };
                        if tq == aut.accept_state {
                            if suppress_positive_self_cycle && v == source_id {
                                return;
                            }
                            match best_end_len.get(&v).copied() {
                                None => {
                                    best_end_len.insert(v, depth);
                                    end_order.push(v);
                                    end_preds.insert(v, vec![Some(dp)]);
                                }
                                Some(bd) if !single_per_end && bd == depth => {
                                    end_preds.get_mut(&v).unwrap().push(Some(dp));
                                }
                                _ => {}
                            }
                            return;
                        }
                        let nkey = (v, tq);
                        match dist.get(&nkey).copied() {
                            None => {
                                dist.insert(nkey, depth);
                                preds.insert(nkey, vec![dp]);
                                nxt.push(nkey);
                            }
                            Some(d) if !single_per_end && d == depth => {
                                preds.get_mut(&nkey).unwrap().push(dp);
                            }
                            _ => {}
                        }
                    };

                    if step.next_state != aut.accept_state {
                        add_transition(step.next_state, step.seg_idx + 1, step.seg_idx + 1);
                    }
                    if step.completes_segment
                        && segs[step.seg_idx].node_ok(v, req_nodes[step.seg_idx], subgraph, store)
                    {
                        for (b_st, end_seg) in aut.zero_hop_closure(
                            segs,
                            v,
                            step.seg_idx + 1,
                            req_nodes,
                            subgraph,
                            store,
                        ) {
                            add_transition(b_st, step.seg_idx, end_seg);
                        }
                    }
                });
            }
        }
        layer = nxt;
    }

    #[allow(clippy::too_many_arguments)]
    fn backtrack(
        source_id: NodeId,
        m: usize,
        node: NodeId,
        q: usize,
        dist: &HashMap<(NodeId, usize), usize>,
        preds: &HashMap<(NodeId, usize), Vec<DagPred>>,
        init_ranges: &HashMap<(NodeId, usize), Vec<usize>>,
        out_cap: &mut u64,
    ) -> ExecutionResult<Vec<EmittedGpmlMatch>> {
        if dist[&(node, q)] == 0 {
            let mut base = Vec::new();
            if let Some(ends) = init_ranges.get(&(node, q)) {
                for &_end_seg in ends {
                    base.push(EmittedGpmlMatch {
                        end_node: source_id,
                        boundary_nodes: vec![source_id; m],
                        seg_edges: vec![Vec::new(); m],
                        all_nodes: vec![source_id],
                        all_edges: Vec::new(),
                    });
                }
            }
            return Ok(base);
        }
        let mut res = Vec::new();
        for dp in &preds[&(node, q)] {
            for mut p in backtrack(
                source_id,
                m,
                dp.prev_node,
                dp.prev_q,
                dist,
                preds,
                init_ranges,
                out_cap,
            )? {
                *out_cap += 1;
                if *out_cap > MAX_WALK_EMITTED_ROWS {
                    return Err(ExecutionError::PlanningError(format!(
                        "ALL SHORTEST WALK exceeded {MAX_WALK_EMITTED_ROWS} shortest paths"
                    )));
                }
                p.end_node = node;
                p.all_nodes.push(node);
                p.all_edges.push(dp.edge_id);
                p.seg_edges[dp.seg_idx].push(dp.edge_id);
                for s_idx in dp.completed_start..dp.completed_end {
                    p.boundary_nodes[s_idx] = node;
                }
                res.push(p);
            }
        }
        Ok(res)
    }

    let mut out = Vec::new();
    let mut cap_counter = 0u64;
    for end_v in end_order {
        for opt_dp in &end_preds[&end_v] {
            match opt_dp {
                None => {
                    out.push(EmittedGpmlMatch {
                        end_node: source_id,
                        boundary_nodes: vec![source_id; m],
                        seg_edges: vec![Vec::new(); m],
                        all_nodes: vec![source_id],
                        all_edges: Vec::new(),
                    });
                }
                Some(dp) => {
                    for mut p in backtrack(
                        source_id,
                        m,
                        dp.prev_node,
                        dp.prev_q,
                        &dist,
                        &preds,
                        &init_ranges,
                        &mut cap_counter,
                    )? {
                        p.end_node = end_v;
                        p.all_nodes.push(end_v);
                        p.all_edges.push(dp.edge_id);
                        p.seg_edges[dp.seg_idx].push(dp.edge_id);
                        for s_idx in dp.completed_start..dp.completed_end {
                            p.boundary_nodes[s_idx] = end_v;
                        }
                        out.push(p);
                    }
                }
            }
            if single_per_end {
                break;
            }
        }
    }
    Ok(out)
}

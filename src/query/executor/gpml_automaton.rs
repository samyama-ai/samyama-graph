//! Whole-Path Stratified Bitmask-Automaton Multi-Segment GPML Executor (#2596).
//!
//! Evaluates whole-path `TRAIL`, `ACYCLIC`, and closed-cycle `SIMPLE` (plus
//! Level-2 bounded `WALK ALL`) over multi-segment GPML patterns `N_0 . S_1 ... S_m`
//! using inline `u128` hybrid bitmasks, automaton remaining-hop lower-bound
//! pruning, and length-stratified BFS early-stopping.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use crate::graph::{EdgeId, GraphStore, NodeId};
use crate::query::ast::{PathRestrictor, PathSelector};
use crate::query::executor::gpml_dag_witness::{
    eval_walk_shortest_paths, DenseSlotMap, HybridBitmask,
};
use crate::query::executor::gpml_semiring::{
    eval_walk_counts_only, EmittedGpmlMatch, GpmlSegmentSpec, SegmentAutomaton,
};
use crate::query::executor::operator::{
    drain_input_for_write, edge_ref, scoped_edge_types, OperatorBox, OperatorDescription,
    PhysicalOperator, SubgraphScopeRef,
};
use crate::query::executor::{ExecutionError, ExecutionResult, Record, Value};

const MAX_AUTOMATON_PATHS: usize = 1_000_000;

#[derive(Clone)]
struct StratifiedState {
    u: NodeId,
    q: usize,
    emask: HybridBitmask,
    nmask: HybridBitmask,
    witness: EmittedGpmlMatch,
}

#[allow(clippy::too_many_arguments)]
pub fn eval_stratified_automaton(
    source_id: NodeId,
    segs: &[GpmlSegmentSpec],
    same_as_earlier: &[Option<usize>],
    restrictor: PathRestrictor,
    selector: PathSelector,
    req_nodes: &[Option<NodeId>],
    inherited_edges: &[EdgeId],
    subgraph: Option<&SubgraphScopeRef>,
    store: &GraphStore,
) -> ExecutionResult<Vec<EmittedGpmlMatch>> {
    let m = segs.len();
    let has_unbounded = segs.iter().any(|s| s.max_hops == usize::MAX);
    let cap_unb = if has_unbounded {
        match restrictor {
            PathRestrictor::Trail => store.edge_count().max(1),
            PathRestrictor::Acyclic | PathRestrictor::Simple => store.node_count().max(1),
            PathRestrictor::Walk => store.node_count().max(1) * (m + 2),
        }
    } else {
        0
    };
    let aut = SegmentAutomaton::compile(segs, false, cap_unb);
    if aut.empty_language {
        return Ok(Vec::new());
    }
    let max_total_hops: usize = if has_unbounded {
        cap_unb
    } else {
        segs.iter().map(|s| s.max_hops).sum()
    };

    let mut n_slots = DenseSlotMap::default();
    let mut e_slots = DenseSlotMap::default();
    let s_slot = n_slots.slot(source_id.as_u64());
    let mut init_nmask = HybridBitmask::default();
    init_nmask.insert(s_slot);
    let mut init_emask = HybridBitmask::default();
    if restrictor == PathRestrictor::Trail {
        for &e in inherited_edges {
            init_emask.insert(e_slots.slot(e.as_u64()));
        }
    }

    let is_shortest = selector.is_shortest();
    let is_single = selector.is_single();
    let pinned_final = req_nodes[m - 1];
    let mut best_end_len: HashMap<NodeId, usize> = HashMap::new();
    let mut collected: Vec<EmittedGpmlMatch> = Vec::new();
    let mut layer: Vec<StratifiedState> = Vec::new();

    for (b_st, _end_seg) in aut.zero_hop_closure(segs, source_id, 0, req_nodes, subgraph, store) {
        let w = EmittedGpmlMatch {
            end_node: source_id,
            boundary_nodes: vec![source_id; m],
            seg_edges: vec![Vec::new(); m],
            all_nodes: vec![source_id],
            all_edges: Vec::new(),
        };
        if b_st == aut.accept_state {
            best_end_len.insert(source_id, 0);
            collected.push(w);
        } else if aut.aut_rem_lb[b_st] <= max_total_hops {
            layer.push(StratifiedState {
                u: source_id,
                q: b_st,
                emask: init_emask.clone(),
                nmask: init_nmask.clone(),
                witness: w,
            });
        }
    }

    let mut depth = 0usize;
    while !layer.is_empty() && depth < max_total_hops {
        if let Some(pin) = pinned_final {
            if (is_shortest || is_single) && best_end_len.contains_key(&pin) {
                break;
            }
        }
        depth += 1;
        let mut nxt_layer: Vec<StratifiedState> = Vec::new();
        for st in layer {
            for &step in &aut.steps_from[st.q] {
                let can_stay = step.next_state != aut.accept_state
                    && depth + aut.aut_rem_lb[step.next_state] <= max_total_hops;
                let can_complete = step.completes_segment
                    && depth + aut.aut_rem_lb[aut.boundary_state[step.seg_idx + 1]] <= max_total_hops;
                if !can_stay && !can_complete {
                    continue;
                }
                segs[step.seg_idx].for_each_neighbor(st.u, subgraph, store, |v, eid| {
                    let e_slot = if restrictor == PathRestrictor::Trail {
                        let es = e_slots.slot(eid.as_u64());
                        if st.emask.contains(es) {
                            return;
                        }
                        es
                    } else {
                        0
                    };
                    let v_slot = match restrictor {
                        PathRestrictor::Acyclic => {
                            let vs = n_slots.slot(v.as_u64());
                            if st.nmask.contains(vs) {
                                return;
                            }
                            vs
                        }
                        PathRestrictor::Simple => {
                            let vs = n_slots.slot(v.as_u64());
                            if st.nmask.contains_except(vs, s_slot) {
                                return;
                            }
                            vs
                        }
                        _ => 0,
                    };

                    let closed_on_source = restrictor == PathRestrictor::Simple && v == source_id;
                    let mut new_emask = st.emask.clone();
                    if restrictor == PathRestrictor::Trail {
                        new_emask.insert(e_slot);
                    }
                    let mut new_nmask = st.nmask.clone();
                    if matches!(restrictor, PathRestrictor::Acyclic | PathRestrictor::Simple) {
                        new_nmask.insert(v_slot);
                    }

                    let mut base_w = st.witness.clone();
                    base_w.end_node = v;
                    base_w.all_nodes.push(v);
                    base_w.all_edges.push(eid);
                    base_w.seg_edges[step.seg_idx].push(eid);

                    if can_complete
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
                            let mut w_b = base_w.clone();
                            let mut ties_ok = true;
                            for j in step.seg_idx..end_seg {
                                w_b.boundary_nodes[j] = v;
                                if let Some(earlier) = same_as_earlier[j] {
                                    let expected = if earlier == 0 {
                                        source_id
                                    } else {
                                        w_b.boundary_nodes[earlier - 1]
                                    };
                                    if v != expected {
                                        ties_ok = false;
                                        break;
                                    }
                                }
                            }
                            if !ties_ok {
                                continue;
                            }
                            if b_st == aut.accept_state {
                                let keep = match best_end_len.get(&v).copied() {
                                    None => {
                                        best_end_len.insert(v, depth);
                                        true
                                    }
                                    Some(bd) => !is_shortest || depth <= bd,
                                };
                                if keep {
                                    collected.push(w_b);
                                }
                            } else if !closed_on_source
                                && depth < max_total_hops
                                && depth + aut.aut_rem_lb[b_st] <= max_total_hops
                            {
                                nxt_layer.push(StratifiedState {
                                    u: v,
                                    q: b_st,
                                    emask: new_emask.clone(),
                                    nmask: new_nmask.clone(),
                                    witness: w_b,
                                });
                            }
                        }
                    }

                    if can_stay && !closed_on_source && depth < max_total_hops {
                        nxt_layer.push(StratifiedState {
                            u: v,
                            q: step.next_state,
                            emask: new_emask,
                            nmask: new_nmask,
                            witness: base_w,
                        });
                    }
                });
                if collected.len() > MAX_AUTOMATON_PATHS {
                    return Err(ExecutionError::PlanningError(format!(
                        "GPML pattern produced more than {MAX_AUTOMATON_PATHS} paths; \
                         bound it with an upper hop limit or a more selective start"
                    )));
                }
            }
        }
        layer = nxt_layer;
    }

    if selector == PathSelector::All {
        return Ok(collected);
    }
    let mut best: HashMap<NodeId, usize> = HashMap::new();
    if is_shortest {
        for m_item in &collected {
            let len = m_item.all_edges.len();
            best.entry(m_item.end_node)
                .and_modify(|b| *b = (*b).min(len))
                .or_insert(len);
        }
    }
    let mut taken: HashSet<NodeId> = HashSet::new();
    Ok(collected
        .into_iter()
        .filter(|m_item| {
            let len_ok = !is_shortest || best.get(&m_item.end_node) == Some(&m_item.all_edges.len());
            len_ok && (!is_single || taken.insert(m_item.end_node))
        })
        .collect())
}

/// Fused multi-segment ISO/IEC 39075 GPML Physical Operator (#2596).
pub struct GpmlPathAutomatonOperator {
    input: OperatorBox,
    source_var: String,
    segments: Vec<GpmlSegmentSpec>,
    same_as_earlier: Vec<Option<usize>>,
    restrictor: PathRestrictor,
    selector: PathSelector,
    path_variable: Option<String>,
    track_edges: bool,
    starts_clause: bool,
    factorized_multiplicity: bool,
    subgraph: Option<SubgraphScopeRef>,
    pending: VecDeque<Record>,
}

impl GpmlPathAutomatonOperator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        input: OperatorBox,
        source_var: String,
        segments: Vec<GpmlSegmentSpec>,
        same_as_earlier: Vec<Option<usize>>,
        restrictor: PathRestrictor,
        selector: PathSelector,
        path_variable: Option<String>,
        track_edges: bool,
        starts_clause: bool,
    ) -> Self {
        Self {
            input,
            source_var,
            segments,
            same_as_earlier,
            restrictor,
            selector,
            path_variable,
            track_edges,
            starts_clause,
            factorized_multiplicity: false,
            subgraph: None,
            pending: VecDeque::new(),
        }
    }

    fn emit_witness(&mut self, base: &Record, w: EmittedGpmlMatch, store: &GraphStore) {
        let mut rec = base.clone();
        for (j, seg) in self.segments.iter().enumerate() {
            rec.bind(seg.target_var.clone(), Value::NodeRef(w.boundary_nodes[j]));
            if let Some(ref rv) = seg.rel_variable {
                if seg.rel_is_list {
                    let list = w.seg_edges[j]
                        .iter()
                        .map(|e| edge_ref(store, *e).unwrap_or(Value::Null))
                        .collect();
                    rec.bind(rv.clone(), Value::List(list));
                } else if let Some(&e) = w.seg_edges[j].first() {
                    rec.bind(rv.clone(), edge_ref(store, e).unwrap_or(Value::Null));
                }
            }
        }
        if self.track_edges {
            if self.starts_clause {
                rec.clear_used_edges();
            }
            for &e in &w.all_edges {
                rec.mark_edge_used(e);
            }
        }
        if let Some(ref pv) = self.path_variable {
            rec.bind(
                pv.clone(),
                Value::Path {
                    nodes: w.all_nodes,
                    edges: w.all_edges,
                },
            );
        }
        self.pending.push_back(rec);
    }

    fn expand_from(&mut self, record: &Record, store: &GraphStore) -> ExecutionResult<()> {
        let source_val = record
            .get(&self.source_var)
            .ok_or_else(|| ExecutionError::VariableNotFound(self.source_var.clone()))?;
        if matches!(source_val, Value::Null) {
            return Ok(());
        }
        let source_id = source_val.node_id().ok_or_else(|| {
            ExecutionError::TypeError(format!("{} is not a node", self.source_var))
        })?;
        for seg in &mut self.segments {
            seg.resolve_types(store);
        }
        let m = self.segments.len();
        let mut req_nodes = vec![None; m];
        let mut has_inter_tie = false;
        for j in 0..m {
            if let Some(bound_id) = record.get(&self.segments[j].target_var).and_then(|v| v.node_id()) {
                req_nodes[j] = Some(bound_id);
            } else if let Some(earlier) = self.same_as_earlier[j] {
                if earlier == 0 {
                    req_nodes[j] = Some(source_id);
                } else {
                    has_inter_tie = true;
                }
            }
        }

        let needs_witness = self.path_variable.is_some()
            || self.track_edges
            || self.segments.iter().any(|s| s.rel_variable.is_some())
            || self.segments[..m - 1].iter().any(|s| s.target_var_named)
            || has_inter_tie;

        if self.restrictor == PathRestrictor::Walk && !has_inter_tie {
            if !needs_witness {
                let counts = eval_walk_counts_only(
                    source_id,
                    &self.segments,
                    self.selector,
                    &req_nodes,
                    false,
                    self.factorized_multiplicity,
                    self.subgraph.as_ref(),
                    store,
                )?;
                let final_var = self.segments[m - 1].target_var.clone();
                let base_mult = record.multiplicity();
                for (end_node, _len, cnt) in counts {
                    if cnt == 0 {
                        continue;
                    }
                    let mut template = record.clone();
                    template.bind(final_var.clone(), Value::NodeRef(end_node));
                    if self.factorized_multiplicity {
                        template.set_multiplicity(base_mult.saturating_mul(cnt));
                        self.pending.push_back(template);
                    } else {
                        for _ in 1..cnt {
                            self.pending.push_back(template.clone());
                        }
                        self.pending.push_back(template);
                    }
                }
                return Ok(());
            }
            if self.selector != PathSelector::All {
                for w in eval_walk_shortest_paths(
                    source_id, &self.segments, self.selector, &req_nodes, false, self.subgraph.as_ref(), store,
                )? {
                    self.emit_witness(record, w, store);
                }
                return Ok(());
            }
        }

        let inherited: Vec<EdgeId> = if self.track_edges && !self.starts_clause && self.restrictor == PathRestrictor::Trail {
            record.used_edge_slice().to_vec()
        } else {
            Vec::new()
        };
        for w in eval_stratified_automaton(
            source_id, &self.segments, &self.same_as_earlier, self.restrictor, self.selector,
            &req_nodes, &inherited, self.subgraph.as_ref(), store,
        )? {
            self.emit_witness(record, w, store);
        }
        Ok(())
    }
}

impl PhysicalOperator for GpmlPathAutomatonOperator {
    fn enable_factorized_multiplicity(&mut self) -> bool {
        self.factorized_multiplicity = true;
        true
    }

    fn restrict_to_subgraph(&mut self, scope: &SubgraphScopeRef) -> bool {
        for seg in &mut self.segments {
            scoped_edge_types(&mut seg.edge_types, scope);
            seg.type_ids = None;
        }
        self.subgraph = Some(Arc::clone(scope));
        true
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        drain_input_for_write(&mut self.input, store, tenant_id)?;
        self.next(store)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        loop {
            if let Some(rec) = self.pending.pop_front() {
                return Ok(Some(rec));
            }
            match self.input.next(store)? {
                Some(rec) => self.expand_from(&rec, store)?,
                None => return Ok(None),
            }
        }
    }

    fn reset(&mut self) {
        self.input.reset();
        self.pending.clear();
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "GpmlPathAutomaton".to_string(),
            details: format!("{} {} ({}, {} segments)", self.selector.as_str(), self.restrictor.as_str(), self.source_var, self.segments.len()),
            children: vec![self.input.describe()],
        }
    }
}

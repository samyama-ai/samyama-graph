//! Physical operators & index planner for Native Bi-Temporal Property Graph Queries
//! (`NDS-03` H2/H3 & `EVAL-08`, Issue #2653):
//!
//! - `ExclusiveTemporalDdlOperator`: executes `EXCLUSIVE TEMPORAL [STRICT | SUPERSEDE] ON (:L1)-[:REL]->(:L2)`
//! - `BiTemporalIndexScanOperator`: answers `AS OF [VALID <tv>] [SYSTEM <ts>]` and
//!   `VALID BETWEEN <t1> AND <t2> [SYSTEM <ts>]` via `GraphStore.bitemporal`'s $O(\log N + k)$
//!   2D Centered Interval-Tree Index without full-label `NodeScan`!

use std::collections::HashMap;

use crate::graph::bitemporal::{
    extract_bounds_from_fn, property_to_instant_ns, BiTemporalEntry, ExclusivityMode,
    ExclusiveTemporalRule,
};
use crate::graph::{EdgeId, EdgeType, GraphStore, Label, NodeId, PropertyValue};
use crate::query::ast::{
    BiTemporalClause, BiTemporalValidBound, Direction as AstDirection, ExclusiveTemporalDdl,
    Expression, MatchClause, Pattern, WhereClause,
};

use super::operator::{eval_expression, FilterOperator, OperatorDescription, PhysicalOperator};
use super::record::{Record, Value};
use super::{ExecutionError, ExecutionResult};

/// Returns `true` when `pattern` is a single-node or single-relationship pattern
/// eligible for direct `BiTemporalIndexScanOperator` execution (no variable-length
/// quantifiers, single path, at most 1 hop).
pub fn can_index_scan_pattern(pattern: &Pattern) -> bool {
    if pattern.paths.len() != 1 {
        return false;
    }
    let p = &pattern.paths[0];
    if p.path_variable.is_some() || p.segments.len() > 1 {
        return false;
    }
    if let Some(seg) = p.segments.first() {
        if seg.edge.length.is_some() || seg.edge.types.len() > 1 {
            return false;
        }
        // Require either a typed edge or a labeled endpoint so an index partition exists
        let has_edge_type = !seg.edge.types.is_empty();
        let has_label = !p.start.labels.is_empty() || !seg.node.labels.is_empty();
        return has_edge_type || has_label;
    }
    // Single-node pattern: require at least one label so `label_index` partition exists
    !p.start.labels.is_empty()
}

fn eval_const_instant_ns(expr: &Expression, store: &GraphStore) -> ExecutionResult<Option<i128>> {
    let v = eval_expression(expr, &Record::new(), store)?;
    match v {
        Value::Property(pv) => Ok(property_to_instant_ns(&pv)),
        _ => Ok(None),
    }
}

#[derive(Debug, Clone, Copy)]
enum ResolvedValidProbe {
    Point(i128),
    Window { lo_ns: i128, hi_ns: i128 },
    AnyCurrent,
}

impl ResolvedValidProbe {
    fn entity_holds(&self, entry: &BiTemporalEntry<u64>, sys_opt: Option<i128>) -> bool {
        match *self {
            Self::Point(tv) => entry.holds_point(tv, sys_opt),
            Self::Window { lo_ns, hi_ns } => entry.overlaps_window(lo_ns, hi_ns, sys_opt),
            Self::AnyCurrent => entry.holds_system(sys_opt),
        }
    }
}

fn node_matches_inline(
    store: &GraphStore,
    nid: NodeId,
    labels: &[Label],
    props: Option<&HashMap<String, PropertyValue>>,
) -> bool {
    let Some(node) = store.get_node(nid) else {
        return false;
    };
    for lbl in labels {
        if !node.has_label(lbl) {
            return false;
        }
    }
    if let Some(pmap) = props {
        for (k, expected) in pmap {
            match store.node_property(nid, k) {
                Some(ref actual) if actual == expected => {}
                _ => return false,
            }
        }
    }
    true
}

fn edge_matches_inline(
    store: &GraphStore,
    eid: EdgeId,
    props: Option<&HashMap<String, PropertyValue>>,
) -> bool {
    if let Some(pmap) = props {
        for (k, expected) in pmap {
            match store.edge_property(eid, k) {
                Some(ref actual) if actual == expected => {}
                _ => return false,
            }
        }
    }
    true
}

fn node_holds_bitemporal(
    store: &GraphStore,
    nid: NodeId,
    valid: ResolvedValidProbe,
    sys_opt: Option<i128>,
) -> bool {
    let (vf, vt, sf, st, unbounded) = extract_bounds_from_fn(|k| store.node_property(nid, k));
    if unbounded {
        return true;
    }
    let entry = BiTemporalEntry {
        id: nid.as_u64(),
        valid_from_ns: vf,
        valid_to_ns: vt,
        system_from_ns: sf,
        system_to_ns: st,
    };
    valid.entity_holds(&entry, sys_opt)
}

/// Physical leaf operator executing bi-temporal `MATCH ... AS OF [VALID ...] [SYSTEM ...]`
/// and `MATCH ... VALID BETWEEN ... AND ...` directly against `GraphStore.bitemporal`
/// (`O(log N + k)`, zero full-label `NodeScan`!).
pub struct BiTemporalIndexScanOperator {
    match_clause: MatchClause,
    spec: BiTemporalClause,
    rows: Option<std::vec::IntoIter<Record>>,
}

impl BiTemporalIndexScanOperator {
    pub fn new(match_clause: MatchClause, spec: BiTemporalClause) -> Self {
        Self {
            match_clause,
            spec,
            rows: None,
        }
    }

    fn execute_scan(&self, store: &GraphStore) -> ExecutionResult<Vec<Record>> {
        let valid_probe = match &self.spec.valid {
            Some(BiTemporalValidBound::Point(e)) => {
                let Some(ns) = eval_const_instant_ns(e, store)? else {
                    return Ok(Vec::new());
                };
                ResolvedValidProbe::Point(ns)
            }
            Some(BiTemporalValidBound::Between { start, end }) => {
                let (Some(lo), Some(hi)) = (
                    eval_const_instant_ns(start, store)?,
                    eval_const_instant_ns(end, store)?,
                ) else {
                    return Ok(Vec::new());
                };
                ResolvedValidProbe::Window {
                    lo_ns: lo,
                    hi_ns: hi,
                }
            }
            None => ResolvedValidProbe::AnyCurrent,
        };

        let sys_opt = match &self.spec.system {
            Some(se) => {
                let Some(ns) = eval_const_instant_ns(se, store)? else {
                    return Ok(Vec::new());
                };
                Some(ns)
            }
            None => None,
        };

        let path = &self.match_clause.pattern.paths[0];
        if path.segments.is_empty() {
            // Single-node bi-temporal index scan: `(n:Label {props?})`
            let primary_label = &path.start.labels[0];
            let part = store.bitemporal.label_index(store, primary_label);
            let candidate_nids = match valid_probe {
                ResolvedValidProbe::Point(tv) => part.query_point(tv, sys_opt),
                ResolvedValidProbe::Window { lo_ns, hi_ns } => {
                    part.query_window(lo_ns, hi_ns, sys_opt)
                }
                ResolvedValidProbe::AnyCurrent => {
                    part.query_window(i128::MIN / 4, i128::MAX / 4, sys_opt)
                }
            };

            let mut out = Vec::with_capacity(candidate_nids.len());
            for nid in candidate_nids {
                if !node_matches_inline(
                    store,
                    nid,
                    &path.start.labels,
                    path.start.properties.as_ref(),
                ) {
                    continue;
                }
                let mut rec = Record::new();
                if let Some(ref var) = path.start.variable {
                    rec.bind(var.clone(), Value::NodeRef(nid));
                }
                out.push(rec);
            }
            return Ok(out);
        }

        // Single-hop relationship bi-temporal index scan: `(a)-[r:REL]->(b)`
        let seg = &path.segments[0];
        let mut records = Vec::new();

        if let Some(et) = seg.edge.types.first() {
            let part = store.bitemporal.edge_type_index(store, et);
            let candidate_eids = match valid_probe {
                ResolvedValidProbe::Point(tv) => part.query_point(tv, sys_opt),
                ResolvedValidProbe::Window { lo_ns, hi_ns } => {
                    part.query_window(lo_ns, hi_ns, sys_opt)
                }
                ResolvedValidProbe::AnyCurrent => {
                    part.query_window(i128::MIN / 4, i128::MAX / 4, sys_opt)
                }
            };

            for eid in candidate_eids {
                let Some(edge) = store.get_edge(eid) else {
                    continue;
                };
                if !edge_matches_inline(store, eid, seg.edge.properties.as_ref()) {
                    continue;
                }

                // Match directed or undirected endpoint assignments
                let pairs: [(NodeId, NodeId); 2];
                let pair_slice: &[(NodeId, NodeId)] = match seg.edge.direction {
                    AstDirection::Outgoing => {
                        pairs = [(edge.source, edge.target), (edge.source, edge.target)];
                        &pairs[..1]
                    }
                    AstDirection::Incoming => {
                        pairs = [(edge.target, edge.source), (edge.target, edge.source)];
                        &pairs[..1]
                    }
                    AstDirection::Both => {
                        if edge.source == edge.target {
                            pairs = [(edge.source, edge.target), (edge.source, edge.target)];
                            &pairs[..1]
                        } else {
                            pairs = [(edge.source, edge.target), (edge.target, edge.source)];
                            &pairs[..2]
                        }
                    }
                };

                for &(start_nid, end_nid) in pair_slice {
                    if !node_matches_inline(
                        store,
                        start_nid,
                        &path.start.labels,
                        path.start.properties.as_ref(),
                    ) || !node_matches_inline(
                        store,
                        end_nid,
                        &seg.node.labels,
                        seg.node.properties.as_ref(),
                    ) {
                        continue;
                    }
                    // Every NAMED node endpoint must also hold the bi-temporal period (`NDS-03` semantics!)
                    if path.start.variable.is_some()
                        && !node_holds_bitemporal(store, start_nid, valid_probe, sys_opt)
                    {
                        continue;
                    }
                    if seg.node.variable.is_some()
                        && !node_holds_bitemporal(store, end_nid, valid_probe, sys_opt)
                    {
                        continue;
                    }

                    let mut rec = Record::new();
                    if let Some(ref v) = path.start.variable {
                        rec.bind(v.clone(), Value::NodeRef(start_nid));
                    }
                    if let Some(ref v) = seg.edge.variable {
                        rec.bind(
                            v.clone(),
                            Value::EdgeRef(eid, edge.source, edge.target, edge.edge_type.clone()),
                        );
                    }
                    if let Some(ref v) = seg.node.variable {
                        if path.start.variable.as_deref() == Some(v.as_str()) {
                            if start_nid != end_nid {
                                continue;
                            }
                        } else {
                            rec.bind(v.clone(), Value::NodeRef(end_nid));
                        }
                    }
                    records.push(rec);
                }
            }
            return Ok(records);
        }

        // Untyped relationship with a labeled endpoint: drive from endpoint `label_index`
        let drive_from_start = !path.start.labels.is_empty();
        let anchor_label = if drive_from_start {
            &path.start.labels[0]
        } else {
            &seg.node.labels[0]
        };
        let part = store.bitemporal.label_index(store, anchor_label);
        let anchor_nids = match valid_probe {
            ResolvedValidProbe::Point(tv) => part.query_point(tv, sys_opt),
            ResolvedValidProbe::Window { lo_ns, hi_ns } => {
                part.query_window(lo_ns, hi_ns, sys_opt)
            }
            ResolvedValidProbe::AnyCurrent => {
                part.query_window(i128::MIN / 4, i128::MAX / 4, sys_opt)
            }
        };

        for anchor_nid in anchor_nids {
            let edges = if drive_from_start {
                match seg.edge.direction {
                    AstDirection::Outgoing => store.get_outgoing_edges(anchor_nid),
                    AstDirection::Incoming => store.get_incoming_edges(anchor_nid),
                    AstDirection::Both => {
                        let mut v = store.get_outgoing_edges(anchor_nid);
                        v.extend(
                            store
                                .get_incoming_edges(anchor_nid)
                                .into_iter()
                                .filter(|e| e.source != e.target),
                        );
                        v
                    }
                }
            } else {
                match seg.edge.direction {
                    AstDirection::Outgoing => store.get_incoming_edges(anchor_nid),
                    AstDirection::Incoming => store.get_outgoing_edges(anchor_nid),
                    AstDirection::Both => {
                        let mut v = store.get_outgoing_edges(anchor_nid);
                        v.extend(
                            store
                                .get_incoming_edges(anchor_nid)
                                .into_iter()
                                .filter(|e| e.source != e.target),
                        );
                        v
                    }
                }
            };

            for edge in edges {
                let (start_nid, end_nid) = if drive_from_start {
                    let other = if edge.source == anchor_nid {
                        edge.target
                    } else {
                        edge.source
                    };
                    (anchor_nid, other)
                } else {
                    let other = if edge.target == anchor_nid {
                        edge.source
                    } else {
                        edge.target
                    };
                    (other, anchor_nid)
                };

                if !node_matches_inline(
                    store,
                    start_nid,
                    &path.start.labels,
                    path.start.properties.as_ref(),
                ) || !node_matches_inline(
                    store,
                    end_nid,
                    &seg.node.labels,
                    seg.node.properties.as_ref(),
                ) || !edge_matches_inline(store, edge.id, seg.edge.properties.as_ref())
                {
                    continue;
                }

                if seg.edge.variable.is_some() {
                    let (vf, vt, sf, st, unb) =
                        extract_bounds_from_fn(|k| store.edge_property(edge.id, k));
                    if !unb {
                        let ent = BiTemporalEntry {
                            id: edge.id.as_u64(),
                            valid_from_ns: vf,
                            valid_to_ns: vt,
                            system_from_ns: sf,
                            system_to_ns: st,
                        };
                        if !valid_probe.entity_holds(&ent, sys_opt) {
                            continue;
                        }
                    }
                }
                if path.start.variable.is_some()
                    && !node_holds_bitemporal(store, start_nid, valid_probe, sys_opt)
                {
                    continue;
                }
                if seg.node.variable.is_some()
                    && !node_holds_bitemporal(store, end_nid, valid_probe, sys_opt)
                {
                    continue;
                }

                let mut rec = Record::new();
                if let Some(ref v) = path.start.variable {
                    rec.bind(v.clone(), Value::NodeRef(start_nid));
                }
                if let Some(ref v) = seg.edge.variable {
                    rec.bind(
                        v.clone(),
                        Value::EdgeRef(edge.id, edge.source, edge.target, edge.edge_type.clone()),
                    );
                }
                if let Some(ref v) = seg.node.variable {
                    rec.bind(v.clone(), Value::NodeRef(end_nid));
                }
                records.push(rec);
            }
        }

        Ok(records)
    }
}

impl PhysicalOperator for BiTemporalIndexScanOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.rows.is_none() {
            self.rows = Some(self.execute_scan(store)?.into_iter());
        }
        Ok(self.rows.as_mut().and_then(|it| it.next()))
    }

    fn reset(&mut self) {
        self.rows = None;
    }

    fn describe(&self) -> OperatorDescription {
        let mode = match (&self.spec.valid, &self.spec.system) {
            (Some(BiTemporalValidBound::Point(_)), Some(_)) => "AS OF VALID ... SYSTEM ...",
            (Some(BiTemporalValidBound::Point(_)), None) => "AS OF VALID ...",
            (Some(BiTemporalValidBound::Between { .. }), Some(_)) => {
                "VALID BETWEEN ... AND ... SYSTEM ..."
            }
            (Some(BiTemporalValidBound::Between { .. }), None) => "VALID BETWEEN ... AND ...",
            (None, Some(_)) => "AS OF SYSTEM ...",
            (None, None) => "AS OF ...",
        };
        OperatorDescription {
            name: "BiTemporalIndexScan".to_string(),
            details: format!("2d_interval_tree ({mode})"),
            children: Vec::new(),
        }
    }
}

/// Try to plan `match_clause` via `BiTemporalIndexScanOperator` when `bitemporal_matches`
/// carries a `BiTemporalClause` for `match_idx` and the temporal bounds evaluate to
/// indexable temporal/numeric instants.
pub fn try_plan_bitemporal_match(
    match_idx: usize,
    match_clause: &MatchClause,
    bitemporal_matches: &[(usize, BiTemporalClause)],
    where_clause: Option<&WhereClause>,
    store: &GraphStore,
) -> ExecutionResult<Option<Box<dyn PhysicalOperator>>> {
    let Some((_, spec)) = bitemporal_matches.iter().find(|(idx, _)| *idx == match_idx) else {
        return Ok(None);
    };
    if match_clause.optional || !can_index_scan_pattern(&match_clause.pattern) {
        return Ok(None);
    }

    // Verify all temporal bound expressions are indexable temporal/numeric instants
    match &spec.valid {
        Some(BiTemporalValidBound::Point(e)) => {
            if eval_const_instant_ns(e, store)?.is_none() {
                return Ok(None);
            }
        }
        Some(BiTemporalValidBound::Between { start, end }) => {
            if eval_const_instant_ns(start, store)?.is_none()
                || eval_const_instant_ns(end, store)?.is_none()
            {
                return Ok(None);
            }
        }
        None => {}
    }
    if let Some(se) = &spec.system {
        if eval_const_instant_ns(se, store)?.is_none() {
            return Ok(None);
        }
    }

    let mut op: Box<dyn PhysicalOperator> =
        Box::new(BiTemporalIndexScanOperator::new(match_clause.clone(), spec.clone()));
    if let Some(wc) = where_clause {
        op = Box::new(FilterOperator::new(op, wc.predicate.clone()));
    }
    Ok(Some(op))
}

/// DDL operator executing `EXCLUSIVE TEMPORAL [STRICT | SUPERSEDE] ON (:L1)-[:REL]->(:L2)`.
pub struct ExclusiveTemporalDdlOperator {
    ddl: ExclusiveTemporalDdl,
    done: bool,
}

impl ExclusiveTemporalDdlOperator {
    pub fn new(ddl: ExclusiveTemporalDdl) -> Self {
        Self { ddl, done: false }
    }
}

impl PhysicalOperator for ExclusiveTemporalDdlOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "EXCLUSIVE TEMPORAL requires write access".to_string(),
        ))
    }

    fn next_mut(
        &mut self,
        store: &mut GraphStore,
        _tenant: &str,
    ) -> ExecutionResult<Option<Record>> {
        if self.done {
            return Ok(None);
        }
        self.done = true;
        let mode = if self.ddl.strict {
            ExclusivityMode::Strict
        } else {
            ExclusivityMode::Supersede
        };
        store.register_exclusive_temporal_rule(ExclusiveTemporalRule {
            source_label: self.ddl.source_label.clone(),
            edge_type: EdgeType::new(&self.ddl.edge_type),
            target_label: self.ddl.target_label.clone(),
            mode,
        });
        Ok(None)
    }

    fn reset(&mut self) {
        self.done = false;
    }

    fn is_mutating(&self) -> bool {
        true
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "CreateExclusiveTemporalRule".to_string(),
            details: format!(
                ":{} (strict={})",
                self.ddl.edge_type, self.ddl.strict
            ),
            children: Vec::new(),
        }
    }
}

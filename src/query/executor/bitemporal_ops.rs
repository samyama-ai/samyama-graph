//! Physical operators & index planner for Native Bi-Temporal Property Graph Queries
//! (`NDS-03` H2/H3 & `EVAL-08`, Issue #2653):
//!
//! - `ExclusiveTemporalDdlOperator`: executes `EXCLUSIVE TEMPORAL [STRICT | SUPERSEDE] ON (:L1)-[:REL]->(:L2)`
//! - `BiTemporalIndexScanOperator`: answers `AS OF [VALID <tv>] [SYSTEM <ts>]` and
//!   `VALID BETWEEN <t1> AND <t2> [SYSTEM <ts>]` from `GraphStore.bitemporal`'s interval
//!   tree instead of a full-label `NodeScan`. The parser also puts the clause in the WHERE,
//!   which decides; this operator only narrows the candidates.

use std::collections::HashMap;

use crate::graph::bitemporal::{indexable_instant_ns, ExclusivityMode, ExclusiveTemporalRule};
use crate::graph::{EdgeId, EdgeType, GraphStore, Label, NodeId, PropertyValue};
use crate::query::ast::{
    BiTemporalClause, BiTemporalValidBound, BinaryOp, Direction as AstDirection,
    ExclusiveTemporalDdl, Expression, MatchClause, PathType, Pattern, WhereClause,
};

use super::operator::{eval_binary_op, eval_expression, FilterOperator, OperatorDescription, PhysicalOperator};
use super::record::{Record, Value};
use super::{ExecutionError, ExecutionResult};

/// Whether an index partition can stand in for the scan of `pattern`: one
/// labelled node, or one hop of one named, typed relationship. The index filters
/// the element it is over, and only elements the pattern names are filtered, so
/// that element must have a name.
pub fn can_index_scan_pattern(pattern: &Pattern) -> bool {
    let [p] = pattern.paths.as_slice() else {
        return false;
    };
    if p.path_variable.is_some()
        || p.path_type != PathType::Normal
        || p.start.property_exprs.is_some()
    {
        return false;
    }
    match p.segments.as_slice() {
        [] => p.start.variable.is_some() && !p.start.labels.is_empty(),
        [seg] => {
            seg.edge.variable.is_some()
                && seg.edge.types.len() == 1
                && seg.edge.length.is_none()
                && seg.edge.property_exprs.is_none()
                && seg.node.property_exprs.is_none()
        }
        _ => false,
    }
}

fn eval_const_instant_ns(expr: &Expression, store: &GraphStore) -> ExecutionResult<Option<i128>> {
    let v = eval_expression(expr, &Record::new(), store)?;
    match v {
        Value::Property(pv) => Ok(indexable_instant_ns(&pv)),
        _ => Ok(None),
    }
}

#[derive(Debug, Clone, Copy)]
enum ResolvedValidProbe {
    Point(i128),
    Window { lo_ns: i128, hi_ns: i128 },
    AnyCurrent,
}

/// `actual = expected` as Cypher answers it: `1` equals `1.0`.
fn equals(actual: Option<PropertyValue>, expected: &PropertyValue) -> bool {
    actual.is_some_and(|actual| {
        matches!(
            eval_binary_op(
                &BinaryOp::Eq,
                Value::Property(actual),
                Value::Property(expected.clone()),
            ),
            Ok(Value::Property(PropertyValue::Boolean(true)))
        )
    })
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
            if !equals(store.node_property(nid, k), expected) {
                return false;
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
            if !equals(store.edge_property(eid, k), expected) {
                return false;
            }
        }
    }
    true
}

/// Physical leaf operator executing bi-temporal `MATCH ... AS OF [VALID ...] [SYSTEM ...]`
/// and `MATCH ... VALID BETWEEN ... AND ...` against `GraphStore.bitemporal`. It returns
/// every row that can hold and possibly some that do not; the WHERE filters those.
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

/// Plan `match_clause` on the interval index, or `None` when the index cannot
/// answer: a bound that comes from a row, or is no instant the index orders by.
/// The WHERE answers those.
pub fn try_plan_bitemporal_match(
    match_idx: usize,
    match_clause: &MatchClause,
    bitemporal_matches: &[(usize, BiTemporalClause)],
    where_clause: Option<&WhereClause>,
    store: &GraphStore,
) -> Option<Box<dyn PhysicalOperator>> {
    let (_, spec) = bitemporal_matches.iter().find(|(idx, _)| *idx == match_idx)?;
    // The rows are only candidates without the WHERE that decides.
    let filter = where_clause?;
    if match_clause.optional || !can_index_scan_pattern(&match_clause.pattern) {
        return None;
    }
    let bounds: Vec<&Expression> = match &spec.valid {
        Some(BiTemporalValidBound::Point(e)) => vec![e],
        Some(BiTemporalValidBound::Between { start, end }) => vec![start, end],
        None => vec![],
    };
    let indexable = |e: &Expression| matches!(eval_const_instant_ns(e, store), Ok(Some(_)));
    if !bounds.into_iter().chain(&spec.system).all(indexable) {
        return None;
    }
    let scan = Box::new(BiTemporalIndexScanOperator::new(match_clause.clone(), spec.clone()));
    Some(Box::new(FilterOperator::new(scan, filter.predicate.clone())))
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
        // Rules and superseded beliefs are not in the WAL, the index catalog or
        // a snapshot. Accepting one here would drop it at the next restart, and
        // the data would go on being written without it.
        if store.write_log_enabled() {
            return Err(ExecutionError::RuntimeError(
                "EXCLUSIVE TEMPORAL rules are held in memory only and would be lost at a restart, \
                 so a server with a data directory does not accept them"
                    .to_string(),
            ));
        }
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

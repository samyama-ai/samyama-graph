//! OpenCypher `CALL algo.simulateCascade(disruptions, config)` operator (`ALGO-14` / `ALGO-15`, #2648).
//!
//! Supports `stream` (default read-only), `mutate` (ephemeral projection overlay via
//! `GraphProjections::mutate`), and `write` (persisting worst-horizon delay/state back onto
//! impacted graph edges/nodes).

use std::collections::BTreeMap;

use samyama_graph_algorithms::cascade::{
    simulate_cascade_until, CascadeConfig, CascadeDisruption, CascadeEdgeSpec, CascadeEntityKind,
    CascadeModel, CascadeNetwork, CascadePrediction, DisruptionKind,
};

use crate::graph::{EdgeId, EdgeType, GraphStore, Label, PropertyValue};
use crate::query::ast::{Expression, YieldItem};

use super::operator::{check_deadline, OperatorDescription, PhysicalOperator};
use super::record::{Record, Value};
use super::{ExecutionError, ExecutionResult};

/// The furthest horizon a call may ask for, 30 days: the simulation steps through
/// every interval up to it.
const MAX_HORIZON_SEC: i64 = 30 * 24 * 3_600;
/// The most horizons one call may ask for: each adds a row per affected edge.
const MAX_HORIZONS: usize = 256;
/// The most delay waves and result rows one `headway_knockon` call holds at a time.
const MAX_HELD: usize = 5_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CascadeExecMode {
    Stream,
    /// Write node worst-case predicted delay into a named `GraphProjection` (`graph`, `mutateProperty`).
    Mutate {
        projection: String,
        property: String,
    },
    /// Persist `writeProperty` (default `"predicted_delay_sec"`) onto impacted edges in `GraphStore`.
    Write {
        property: String,
    },
}

pub struct SimulateCascadeOperator {
    disruptions: Vec<CascadeDisruption>,
    config: CascadeConfig,
    mode: CascadeExecMode,
    label_filter: Option<String>,
    edge_type_filter: Option<String>,
    capacity_prop: String,
    flow_prop: String,
    base_cost_prop: String,
    storage_limit_prop: String,
    buffer_prop: String,
    yields: Vec<(String, String)>,
    rows: Option<std::vec::IntoIter<Record>>,
}

const KNOWN_YIELD_COLUMNS: [&str; 10] = [
    "entity_id",
    "entity_kind",
    "horizon_sec",
    "predicted_delay_sec",
    "utilization_pct",
    "queue_len",
    "state",
    "onset_sec",
    "affected_agents",
    "causal_path",
];

impl SimulateCascadeOperator {
    pub fn is_procedure(name: &str) -> bool {
        let lower = name.to_ascii_lowercase();
        matches!(
            lower.as_str(),
            "algo.simulatecascade" | "samyama.simulatecascade" | "simulatecascade"
        )
    }

    /// Does `CALL algo.simulateCascade(args...)` change anything? `mode: 'mutate'` does:
    /// it changes a projection later queries read, whether or not `mutateProperty` names
    /// the property.
    pub fn call_writes(name: &str, args: &[Expression]) -> bool {
        if !Self::is_procedure(name) {
            return false;
        }
        let Some(Expression::Literal(PropertyValue::Map(cfg))) = args.get(1) else {
            return false;
        };
        if cfg.contains_key("writeProperty") {
            return true;
        }
        matches!(
            cfg.get("mode"),
            Some(PropertyValue::String(m))
                if m.eq_ignore_ascii_case("write") || m.eq_ignore_ascii_case("mutate")
        )
    }

    pub fn from_call(args: &[Expression], yield_items: &[YieldItem]) -> ExecutionResult<Self> {
        if args.is_empty() || args.len() > 2 {
            return Err(ExecutionError::PlanningError(
                "algo.simulateCascade takes (disruptions[, config])".to_string(),
            ));
        }
        let disruptions = Self::parse_disruptions(&args[0])?;
        let empty_map = std::collections::HashMap::new();
        let cfg_map = match args.get(1) {
            None => &empty_map,
            Some(Expression::Literal(PropertyValue::Map(m))) => m,
            Some(_) => {
                return Err(ExecutionError::PlanningError(
                    "algo.simulateCascade: second argument `config` must be a literal map"
                        .to_string(),
                ))
            }
        };

        let mut config = CascadeConfig::default();
        if let Some(m) = cfg_map.get("model") {
            let PropertyValue::String(s) = m else {
                return Err(ExecutionError::PlanningError(
                    "algo.simulateCascade: `model` must be a string".to_string(),
                ));
            };
            config.model = CascadeModel::parse(s).map_err(ExecutionError::PlanningError)?;
        }
        if let Some(h) = cfg_map.get("horizons_sec").or_else(|| cfg_map.get("horizonsSec")) {
            let PropertyValue::Array(items) = h else {
                return Err(ExecutionError::PlanningError(
                    "algo.simulateCascade: `horizons_sec` must be a list of positive integers"
                        .to_string(),
                ));
            };
            if items.len() > MAX_HORIZONS {
                return Err(ExecutionError::PlanningError(format!(
                    "algo.simulateCascade: at most {MAX_HORIZONS} horizons, got {}",
                    items.len()
                )));
            }
            let mut hs = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    PropertyValue::Integer(i) if (1..=MAX_HORIZON_SEC).contains(i) => {
                        hs.push(*i as u64)
                    }
                    other => {
                        return Err(ExecutionError::PlanningError(format!(
                            "algo.simulateCascade: a horizon must be an integer from 1 to {MAX_HORIZON_SEC} seconds, got {other:?}"
                        )))
                    }
                }
            }
            if !hs.is_empty() {
                config.horizons_sec = hs;
            }
        }
        if let Some(st) = cfg_map.get("step_sec").or_else(|| cfg_map.get("stepSec")) {
            config.step_sec = Self::num_val(st, "step_sec")?;
        }
        if let Some(inc) = cfg_map
            .get("include_normal")
            .or_else(|| cfg_map.get("includeNormal"))
        {
            let PropertyValue::Boolean(b) = inc else {
                return Err(ExecutionError::PlanningError(
                    "algo.simulateCascade: `include_normal` must be a boolean".to_string(),
                ));
            };
            config.include_normal = *b;
        }

        let str_opt = |k1: &str, k2: &str| -> ExecutionResult<Option<String>> {
            match cfg_map.get(k1).or_else(|| cfg_map.get(k2)) {
                None => Ok(None),
                Some(PropertyValue::String(s)) if !s.trim().is_empty() => Ok(Some(s.clone())),
                Some(other) => Err(ExecutionError::PlanningError(format!(
                    "algo.simulateCascade: `{k1}` must be a non-empty string, got {other:?}"
                ))),
            }
        };

        let mode_str = str_opt("mode", "mode")?.unwrap_or_else(|| {
            if cfg_map.contains_key("writeProperty") {
                "write".to_string()
            } else if cfg_map.contains_key("mutateProperty") {
                "mutate".to_string()
            } else {
                "stream".to_string()
            }
        });
        let mode = match mode_str.to_ascii_lowercase().as_str() {
            "stream" => CascadeExecMode::Stream,
            "mutate" => {
                let projection = str_opt("graph", "projection")?.ok_or_else(|| {
                    ExecutionError::PlanningError(
                        "algo.simulateCascade: `mode: 'mutate'` requires `graph` naming a target projection"
                            .to_string(),
                    )
                })?;
                let property = str_opt("mutateProperty", "mutate_property")?
                    .unwrap_or_else(|| "predicted_delay_sec".to_string());
                CascadeExecMode::Mutate {
                    projection,
                    property,
                }
            }
            "write" => {
                let property = str_opt("writeProperty", "write_property")?
                    .unwrap_or_else(|| "predicted_delay_sec".to_string());
                CascadeExecMode::Write { property }
            }
            other => {
                return Err(ExecutionError::PlanningError(format!(
                    "algo.simulateCascade: unsupported mode {other:?}; expected 'stream', 'mutate', or 'write'"
                )))
            }
        };

        let label_filter = str_opt("label", "nodeLabel")?;
        let edge_type_filter = str_opt("edgeType", "relationshipType")?;
        let capacity_prop = str_opt("capacityProperty", "capacity_property")?
            .unwrap_or_else(|| "capacity".to_string());
        let flow_prop =
            str_opt("flowProperty", "flow_property")?.unwrap_or_else(|| "flow".to_string());
        let base_cost_prop = str_opt("baseCostProperty", "base_cost_property")?
            .unwrap_or_else(|| "base_cost_sec".to_string());
        let storage_limit_prop = str_opt("storageLimitProperty", "storage_limit_property")?
            .unwrap_or_else(|| "storage_limit".to_string());
        let buffer_prop = str_opt("bufferProperty", "headwayBufferProperty")?
            .unwrap_or_else(|| "buffer_sec".to_string());

        let yields = if yield_items.is_empty() {
            KNOWN_YIELD_COLUMNS
                .iter()
                .map(|c| (c.to_string(), c.to_string()))
                .collect()
        } else {
            let mut out = Vec::with_capacity(yield_items.len());
            for item in yield_items {
                if !KNOWN_YIELD_COLUMNS.contains(&item.name.as_str()) {
                    return Err(ExecutionError::PlanningError(format!(
                        "algo.simulateCascade yields {}, not `{}`",
                        KNOWN_YIELD_COLUMNS.join(", "),
                        item.name
                    )));
                }
                let alias = item.alias.clone().unwrap_or_else(|| item.name.clone());
                out.push((item.name.clone(), alias));
            }
            out
        };

        Ok(Self {
            disruptions,
            config,
            mode,
            label_filter,
            edge_type_filter,
            capacity_prop,
            flow_prop,
            base_cost_prop,
            storage_limit_prop,
            buffer_prop,
            yields,
            rows: None,
        })
    }

    fn num_val(pv: &PropertyValue, name: &str) -> ExecutionResult<f64> {
        match pv {
            PropertyValue::Float(f) if f.is_finite() => Ok(*f),
            PropertyValue::Integer(i) => Ok(*i as f64),
            other => Err(ExecutionError::PlanningError(format!(
                "algo.simulateCascade: `{name}` must be a finite number, got {other:?}"
            ))),
        }
    }

    fn parse_disruptions(expr: &Expression) -> ExecutionResult<Vec<CascadeDisruption>> {
        let items: Vec<PropertyValue> = match expr {
            Expression::Literal(PropertyValue::Array(arr)) => arr.clone(),
            Expression::ListExpr(exprs) => {
                let mut v = Vec::with_capacity(exprs.len());
                for e in exprs {
                    match e {
                        Expression::Literal(pv) => v.push(pv.clone()),
                        Expression::MapExpr(entries) => {
                            let mut m = std::collections::HashMap::with_capacity(entries.len());
                            for (k, val_expr) in entries {
                                match val_expr {
                                    Expression::Literal(lpv) => {
                                        m.insert(k.clone(), lpv.clone());
                                    }
                                    other => {
                                        return Err(ExecutionError::PlanningError(format!(
                                            "algo.simulateCascade: disruption field `{k}` must be a literal, got {other:?}"
                                        )))
                                    }
                                }
                            }
                            v.push(PropertyValue::Map(Box::new(m)));
                        }
                        other => {
                            return Err(ExecutionError::PlanningError(format!(
                                "algo.simulateCascade: disruption entry must be a literal map, got {other:?}"
                            )))
                        }
                    }
                }
                v
            }
            other => {
                return Err(ExecutionError::PlanningError(format!(
                    "algo.simulateCascade: first argument `disruptions` must be a list of maps, got {other:?}"
                )))
            }
        };

        let mut out = Vec::with_capacity(items.len());
        for (idx, item) in items.iter().enumerate() {
            let PropertyValue::Map(m) = item else {
                return Err(ExecutionError::PlanningError(format!(
                    "algo.simulateCascade: disruption #{idx} must be a map"
                )));
            };
            let target_id = match m.get("target").or_else(|| m.get("target_id")) {
                Some(PropertyValue::Integer(i)) if *i >= 0 => *i as u64,
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "algo.simulateCascade: disruption #{idx} requires non-negative integer `target`, got {other:?}"
                    )))
                }
            };
            let target_kind = match m.get("target_kind").or_else(|| m.get("entity_kind")) {
                None => CascadeEntityKind::Edge,
                Some(PropertyValue::String(s)) => {
                    CascadeEntityKind::parse(s).map_err(ExecutionError::PlanningError)?
                }
                Some(other) => {
                    return Err(ExecutionError::PlanningError(format!(
                        "algo.simulateCascade: disruption #{idx} `target_kind` must be 'node' or 'edge', got {other:?}"
                    )))
                }
            };
            let kind = match m.get("kind") {
                Some(PropertyValue::String(s)) => {
                    DisruptionKind::parse(s).map_err(ExecutionError::PlanningError)?
                }
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "algo.simulateCascade: disruption #{idx} requires string `kind` ('closed'|'capacity_factor'|'added_delay_sec'), got {other:?}"
                    )))
                }
            };
            let value = match m.get("value") {
                None => 0.0,
                Some(pv) => Self::num_val(pv, "value")?,
            };
            let start_ms = match m.get("start_ms") {
                None => 0,
                Some(PropertyValue::Integer(i)) => *i,
                Some(PropertyValue::Float(f)) if f.is_finite() => *f as i64,
                Some(other) => {
                    return Err(ExecutionError::PlanningError(format!(
                        "algo.simulateCascade: `start_ms` must be integer ms, got {other:?}"
                    )))
                }
            };
            let duration_ms = match m.get("duration_ms") {
                None => 0,
                Some(PropertyValue::Integer(i)) => *i,
                Some(PropertyValue::Float(f)) if f.is_finite() => *f as i64,
                Some(other) => {
                    return Err(ExecutionError::PlanningError(format!(
                        "algo.simulateCascade: `duration_ms` must be integer ms, got {other:?}"
                    )))
                }
            };
            out.push(CascadeDisruption {
                target_id,
                target_kind,
                kind,
                value,
                start_ms,
                duration_ms,
            });
        }
        Ok(out)
    }

    fn build_network(&self, store: &GraphStore) -> ExecutionResult<CascadeNetwork> {
        let allowed_nodes: Option<std::collections::HashSet<u64>> = self
            .label_filter
            .as_ref()
            .map(|lbl| {
                store
                    .get_nodes_by_label(&Label::new(lbl))
                    .into_iter()
                    .map(|n| n.id.as_u64())
                    .collect()
            });
        let wanted_et = self.edge_type_filter.as_ref().map(EdgeType::new);

        let nodes_vec: Vec<u64> = match &allowed_nodes {
            Some(set) => set.iter().copied().collect(),
            None => store.all_nodes().into_iter().map(|n| n.id.as_u64()).collect(),
        };

        let edge_f64 = |eid: EdgeId, key: &str, default: f64| -> f64 {
            match store.edge_property(eid, key) {
                Some(PropertyValue::Float(f)) if f.is_finite() => f,
                Some(PropertyValue::Integer(i)) => i as f64,
                _ => default,
            }
        };

        let mut specs = Vec::new();
        for (done, nid_raw) in nodes_vec.iter().enumerate() {
            if done % 4096 == 0 {
                check_deadline()?;
            }
            let uid = crate::graph::NodeId::new(*nid_raw);
            for edge in store.get_outgoing_edges(uid) {
                if let Some(ref et) = wanted_et {
                    if &edge.edge_type != et {
                        continue;
                    }
                }
                if let Some(ref set) = allowed_nodes {
                    if !set.contains(&edge.target.as_u64()) {
                        continue;
                    }
                }
                let eid = edge.id;
                specs.push(CascadeEdgeSpec {
                    edge_id: eid.as_u64(),
                    source_node_id: uid.as_u64(),
                    target_node_id: edge.target.as_u64(),
                    base_cost_sec: edge_f64(eid, &self.base_cost_prop, 60.0),
                    capacity_per_hr: edge_f64(eid, &self.capacity_prop, 1800.0),
                    flow_per_hr: edge_f64(eid, &self.flow_prop, 900.0),
                    storage_limit: edge_f64(eid, &self.storage_limit_prop, 100.0),
                    headway_buffer_sec: edge_f64(eid, &self.buffer_prop, 15.0),
                });
            }
        }

        Ok(CascadeNetwork::from_edges(&nodes_vec, &specs))
    }

    /// Build the network and run the simulation.
    fn simulate(&self, store: &GraphStore) -> ExecutionResult<(CascadeNetwork, Vec<CascadePrediction>)> {
        let net = self.build_network(store)?;
        for d in &self.disruptions {
            let known = match d.target_kind {
                CascadeEntityKind::Edge => net.edge_to_idx.contains_key(&d.target_id),
                CascadeEntityKind::Node => net.node_to_idx.contains_key(&d.target_id),
            };
            if !known {
                // Skipping it would report "no impact" for a mistyped id.
                return Err(ExecutionError::RuntimeError(format!(
                    "algo.simulateCascade: no {} {} in the simulated network",
                    d.target_kind.as_str(),
                    d.target_id
                )));
            }
        }
        let preds = simulate_cascade_until(&net, &self.disruptions, &self.config, &|held| {
            held > MAX_HELD || check_deadline().is_err()
        });
        let Some(preds) = preds else {
            check_deadline()?;
            return Err(ExecutionError::RuntimeError(format!(
                "algo.simulateCascade: more than {MAX_HELD} delay waves and rows; ask for fewer \
                 or shorter horizons, or fewer disruptions"
            )));
        };
        Ok((net, preds))
    }

    fn predictions_to_records(&self, preds: &[CascadePrediction]) -> Vec<Record> {
        let mut records = Vec::with_capacity(preds.len());
        for p in preds {
            let mut rec = Record::new();
            for (col, alias) in &self.yields {
                let v = match col.as_str() {
                    "entity_id" => Value::Property(PropertyValue::Integer(p.entity_id as i64)),
                    "entity_kind" => {
                        Value::Property(PropertyValue::String(p.entity_kind.as_str().to_string()))
                    }
                    "horizon_sec" => {
                        Value::Property(PropertyValue::Integer(p.horizon_sec as i64))
                    }
                    "predicted_delay_sec" => {
                        Value::Property(PropertyValue::Float(p.predicted_delay_sec))
                    }
                    "utilization_pct" => Value::Property(PropertyValue::Float(p.utilization_pct)),
                    "queue_len" => Value::Property(PropertyValue::Float(p.queue_len)),
                    "state" => Value::Property(PropertyValue::String(p.state.as_str().to_string())),
                    "onset_sec" => Value::Property(PropertyValue::Float(p.onset_sec)),
                    "affected_agents" => Value::Property(PropertyValue::Float(p.affected_agents)),
                    "causal_path" => Value::Property(PropertyValue::Array(
                        p.causal_path
                            .iter()
                            .map(|&id| PropertyValue::Integer(id as i64))
                            .collect(),
                    )),
                    _ => Value::Null,
                };
                rec.bind(alias.clone(), v);
            }
            records.push(rec);
        }
        records
    }

    fn apply_mutate(
        &self,
        store: &GraphStore,
        net: &CascadeNetwork,
        preds: &[CascadePrediction],
        projection: &str,
        property: &str,
    ) -> ExecutionResult<()> {
        let proj = store.graph_projections.get(projection).ok_or_else(|| {
            ExecutionError::RuntimeError(format!(
                "algo.simulateCascade: no graph projection named '{projection}'"
            ))
        })?;
        // Aggregate max predicted incoming/outgoing corridor delay onto each node in the projection.
        let mut node_delays: BTreeMap<u64, PropertyValue> = proj
            .view
            .index_to_node
            .iter()
            .map(|&nid| (nid, PropertyValue::Float(0.0)))
            .collect();
        for p in preds {
            if let Some(&eidx) = net.edge_to_idx.get(&p.entity_id) {
                for nid in [
                    net.node_ids[net.edge_source[eidx]],
                    net.node_ids[net.edge_target[eidx]],
                ] {
                    if let Some(PropertyValue::Float(cur)) = node_delays.get_mut(&nid) {
                        if p.predicted_delay_sec > *cur {
                            *cur = p.predicted_delay_sec;
                        }
                    }
                }
            }
        }
        store
            .graph_projections
            .mutate(projection, property, node_delays)
            .map_err(|e| ExecutionError::RuntimeError(format!("algo.simulateCascade: {e}")))?;
        Ok(())
    }
}

impl PhysicalOperator for SimulateCascadeOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.mode != CascadeExecMode::Stream {
            return Err(ExecutionError::RuntimeError(
                "algo.simulateCascade in `write` or `mutate` mode requires write access".to_string(),
            ));
        }
        if self.rows.is_none() {
            let (_, preds) = self.simulate(store)?;
            self.rows = Some(self.predictions_to_records(&preds).into_iter());
        }
        Ok(self.rows.as_mut().and_then(|it| it.next()))
    }

    fn next_mut(
        &mut self,
        store: &mut GraphStore,
        _tenant: &str,
    ) -> ExecutionResult<Option<Record>> {
        if self.rows.is_none() {
            let (net, preds) = self.simulate(store)?;
            match &self.mode {
                CascadeExecMode::Stream => {}
                CascadeExecMode::Mutate {
                    projection,
                    property,
                } => {
                    self.apply_mutate(store, &net, &preds, projection, property)?;
                }
                CascadeExecMode::Write { property } => {
                    let mut max_by_edge: BTreeMap<u64, (f64, &'static str)> = BTreeMap::new();
                    for p in &preds {
                        let entry = max_by_edge
                            .entry(p.entity_id)
                            .or_insert((p.predicted_delay_sec, p.state.as_str()));
                        if p.predicted_delay_sec >= entry.0 {
                            *entry = (p.predicted_delay_sec, p.state.as_str());
                        }
                    }
                    for (eid_raw, (max_delay, worst_state)) in max_by_edge {
                        let eid = EdgeId::new(eid_raw);
                        for (key, value) in [
                            (property.as_str(), PropertyValue::Float(max_delay)),
                            ("cascade_state", PropertyValue::String(worst_state.to_string())),
                        ] {
                            // An error fails the statement, which is then undone whole.
                            store.set_edge_property(eid, key, value).map_err(|e| {
                                ExecutionError::GraphError(format!(
                                    "algo.simulateCascade: failed to write `{key}` on relationship {eid_raw}: {e}"
                                ))
                            })?;
                        }
                    }
                }
            }
            self.rows = Some(self.predictions_to_records(&preds).into_iter());
        }
        Ok(self.rows.as_mut().and_then(|it| it.next()))
    }

    fn reset(&mut self) {
        self.rows = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "SimulateCascade".to_string(),
            details: format!(
                "model={}, disruptions={}",
                self.config.model.as_str(),
                self.disruptions.len()
            ),
            children: Vec::new(),
        }
    }
}

//! OpenCypher procedures for Time-Dependent A*, Suurballe Edge-Disjoint Paths, and
//! Capacitated Multi-Commodity / Multi-Objective Rerouting (`OPT-06` / `OPT-07` / `OPT-09` / `ALGO-14`, #2649):
//! - `CALL algo.tdAStar(source, target, depart_ms[, config])`
//! - `CALL algo.edgeDisjointPaths(source, target, k[, config])`
//! - `CALL opt.rerouteFlow(demands, disruptions[, config])` (`stream`, `mutate`, and `write` `:REROUTE_CANDIDATE`)

use std::collections::{BTreeMap, HashMap, HashSet};

use samyama_graph_algorithms::td_routing::{
    suurballe_edge_disjoint_paths_until, td_astar_until, EdgeTimeProfile, TdEdge, TdQueryConfig,
    TdRoutingGraph,
};
use samyama_optimization::reroute::{
    reroute_flow_until, EdgeDisruptionSpec, OdDemand, RerouteConfig, RerouteCorridorEdge,
    RerouteObjective, RerouteSolution,
};

use crate::graph::{EdgeId, EdgeType, GraphStore, Label, NodeId, PropertyValue};
use crate::query::ast::{Expression, YieldItem};

use super::operator::{check_deadline, stopped_error, OperatorDescription, PhysicalOperator};
use super::record::{Record, Value};
use super::{ExecutionError, ExecutionResult};

/// The type `opt.rerouteFlow` gives the relationships it writes. They run straight from origin
/// to destination and stand for a proposal, not for a corridor, so no procedure here routes
/// over them.
const CANDIDATE_TYPE: &str = "REROUTE_CANDIDATE";

/// How many nodes are read from the store between two looks at the query deadline.
const CHECK_EVERY: usize = 4_096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoutingProcedure {
    TdAStar,
    EdgeDisjointPaths,
    RerouteFlow,
}

impl RoutingProcedure {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "algo.tdastar" | "samyama.tdastar" | "tdastar" => Some(Self::TdAStar),
            "algo.edgedisjointpaths"
            | "samyama.edgedisjointpaths"
            | "edgedisjointpaths"
            | "algo.suurballe" => Some(Self::EdgeDisjointPaths),
            "opt.rerouteflow" | "algo.rerouteflow" | "samyama.rerouteflow" | "rerouteflow" => {
                Some(Self::RerouteFlow)
            }
            _ => None,
        }
    }
}

pub fn call_writes(name: &str, args: &[Expression]) -> bool {
    if RoutingProcedure::from_name(name) != Some(RoutingProcedure::RerouteFlow) {
        return false;
    }
    let Some(arg2) = args.get(2) else {
        return false;
    };
    let Ok(PropertyValue::Map(cfg)) = expr_to_property(arg2, "opt.rerouteFlow") else {
        return false;
    };
    matches!(
        cfg.get("mode"),
        // Mutate changes a projection later queries read, whether or not `mutateProperty`
        // names the property.
        Some(PropertyValue::String(m))
            if m.eq_ignore_ascii_case("write") || m.eq_ignore_ascii_case("mutate")
    )
}

fn expr_to_property(expr: &Expression, who: &str) -> ExecutionResult<PropertyValue> {
    match expr {
        Expression::Literal(pv) => Ok(pv.clone()),
        Expression::ListExpr(items) => {
            let mut v = Vec::with_capacity(items.len());
            for item in items {
                v.push(expr_to_property(item, who)?);
            }
            Ok(PropertyValue::Array(v))
        }
        Expression::MapExpr(entries) => {
            let mut m = HashMap::with_capacity(entries.len());
            for (k, val_e) in entries {
                m.insert(k.clone(), expr_to_property(val_e, who)?);
            }
            Ok(PropertyValue::Map(Box::new(m)))
        }
        other => Err(ExecutionError::PlanningError(format!(
            "`{who}` arguments must be literals, got {other:?}"
        ))),
    }
}

fn build_yields(
    known: &[&str],
    yield_items: &[YieldItem],
    who: &str,
) -> ExecutionResult<Vec<(String, String)>> {
    if yield_items.is_empty() {
        Ok(known.iter().map(|c| (c.to_string(), c.to_string())).collect())
    } else {
        let mut out = Vec::with_capacity(yield_items.len());
        for item in yield_items {
            if !known.contains(&item.name.as_str()) {
                return Err(ExecutionError::PlanningError(format!(
                    "`{who}` yields {}, not `{}`",
                    known.join(", "),
                    item.name
                )));
            }
            let alias = item.alias.clone().unwrap_or_else(|| item.name.clone());
            out.push((item.name.clone(), alias));
        }
        Ok(out)
    }
}

fn edge_num(store: &GraphStore, eid: EdgeId, key: &str) -> Option<f64> {
    match store.edge_property(eid, key)? {
        PropertyValue::Float(f) if f.is_finite() => Some(f),
        PropertyValue::Integer(i) => Some(i as f64),
        _ => None,
    }
}

fn node_num(store: &GraphStore, nid: NodeId, key: &str) -> Option<f64> {
    match store.node_property(nid, key)? {
        PropertyValue::Float(f) if f.is_finite() => Some(f),
        PropertyValue::Integer(i) => Some(i as f64),
        _ => None,
    }
}

// ============================================================================
// 1. `CALL algo.tdAStar(source, target, depart_ms[, config])`
// ============================================================================

pub struct TdAStarCallOperator {
    source: u64,
    target: u64,
    depart_ms: i64,
    cfg: TdQueryConfig,
    label: Option<String>,
    edge_type: Option<String>,
    base_cost_prop: String,
    yields: Vec<(String, String)>,
    executed: bool,
}

impl TdAStarCallOperator {
    pub fn from_call(args: &[Expression], yield_items: &[YieldItem]) -> ExecutionResult<Self> {
        if !(3..=4).contains(&args.len()) {
            return Err(ExecutionError::PlanningError(
                "algo.tdAStar takes (source, target, depart_ms[, config])".to_string(),
            ));
        }
        let as_u64 = |e: &Expression, name: &str| -> ExecutionResult<u64> {
            match expr_to_property(e, "algo.tdAStar")? {
                PropertyValue::Integer(i) if i >= 0 => Ok(i as u64),
                other => Err(ExecutionError::PlanningError(format!(
                    "algo.tdAStar: `{name}` must be a non-negative node id, got {other:?}"
                ))),
            }
        };
        let source = as_u64(&args[0], "source")?;
        let target = as_u64(&args[1], "target")?;
        let depart_ms = match expr_to_property(&args[2], "algo.tdAStar")? {
            PropertyValue::Integer(i) => i,
            PropertyValue::DateTime(ms) => ms,
            PropertyValue::ZonedDateTime { secs, nanos, .. } => {
                secs.saturating_mul(1_000) + (nanos as i64) / 1_000_000
            }
            other => {
                return Err(ExecutionError::PlanningError(format!(
                    "algo.tdAStar: `depart_ms` must be epoch ms or datetime, got {other:?}"
                )))
            }
        };

        let cfg_map = match args.get(3) {
            None => HashMap::new(),
            Some(e) => match expr_to_property(e, "algo.tdAStar")? {
                PropertyValue::Map(m) => *m,
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "algo.tdAStar: `config` must be a map, got {other:?}"
                    )))
                }
            },
        };

        let id_set = |key: &str| -> ExecutionResult<HashSet<u64>> {
            let mut s = HashSet::new();
            if let Some(pv) = cfg_map.get(key) {
                let PropertyValue::Array(items) = pv else {
                    return Err(ExecutionError::PlanningError(format!(
                        "algo.tdAStar: `{key}` must be a list of non-negative ids"
                    )));
                };
                for it in items {
                    match it {
                        PropertyValue::Integer(i) if *i >= 0 => {
                            s.insert(*i as u64);
                        }
                        other => {
                            return Err(ExecutionError::PlanningError(format!(
                                "algo.tdAStar: `{key}` element must be non-negative integer, got {other:?}"
                            )))
                        }
                    }
                }
            }
            Ok(s)
        };
        let opt_num = |k: &str| -> Option<f64> {
            match cfg_map.get(k)? {
                PropertyValue::Float(f) if f.is_finite() => Some(*f),
                PropertyValue::Integer(i) => Some(*i as f64),
                _ => None,
            }
        };
        let opt_str = |k: &str| -> Option<String> {
            match cfg_map.get(k)? {
                PropertyValue::String(s) if !s.trim().is_empty() => Some(s.clone()),
                _ => None,
            }
        };

        let cfg = TdQueryConfig {
            avoid_nodes: id_set("avoidNodes")?,
            avoid_edges: id_set("avoidEdges")?,
            required_draft_m: opt_num("max_draft_m").or_else(|| opt_num("draftM")),
            required_axle_load: opt_num("axle_load").or_else(|| opt_num("axleLoad")),
            electrified_only: matches!(
                cfg_map.get("electrified_only").or_else(|| cfg_map.get("electrifiedOnly")),
                Some(PropertyValue::Boolean(true))
            ),
            cold_chain_only: matches!(
                cfg_map.get("cold_chain").or_else(|| cfg_map.get("coldChainOnly")),
                Some(PropertyValue::Boolean(true))
            ),
        };

        let known = [
            "path",
            "edge_ids",
            "depart_ms",
            "arrive_ms",
            "travel_sec",
            "wait_sec",
            "expanded",
        ];
        let yields = build_yields(&known, yield_items, "algo.tdAStar")?;

        Ok(Self {
            source,
            target,
            depart_ms,
            cfg,
            label: opt_str("label"),
            edge_type: opt_str("edgeType"),
            base_cost_prop: opt_str("weightProperty")
                .or_else(|| opt_str("baseCostProperty"))
                .unwrap_or_else(|| "base_cost_sec".to_string()),
            yields,
            executed: false,
        })
    }

    fn build_td_graph(&self, store: &GraphStore) -> ExecutionResult<TdRoutingGraph> {
        let allowed_nodes: Option<HashSet<u64>> = self.label.as_ref().map(|l| {
            store
                .get_nodes_by_label(&Label::new(l))
                .into_iter()
                .map(|n| n.id.as_u64())
                .collect()
        });
        let node_ids: Vec<u64> = match &allowed_nodes {
            Some(s) => s.iter().copied().collect(),
            None => store.all_nodes().into_iter().map(|n| n.id.as_u64()).collect(),
        };
        let wanted_et = self.edge_type.as_ref().map(EdgeType::new);

        let mut coords = HashMap::new();
        for &nid_raw in &node_ids {
            let nid = NodeId::new(nid_raw);
            if let (Some(lat), Some(lon)) = (
                node_num(store, nid, "lat").or_else(|| node_num(store, nid, "latitude")),
                node_num(store, nid, "lon").or_else(|| node_num(store, nid, "longitude")),
            ) {
                coords.insert(nid_raw, (lat, lon));
            }
        }

        let mut edges = Vec::new();
        for (done, &nid_raw) in node_ids.iter().enumerate() {
            if done % CHECK_EVERY == 0 {
                check_deadline()?;
            }
            let uid = NodeId::new(nid_raw);
            for e in store.get_outgoing_edges(uid) {
                if e.edge_type.as_str() == CANDIDATE_TYPE {
                    continue;
                }
                if let Some(ref et) = wanted_et {
                    if &e.edge_type != et {
                        continue;
                    }
                }
                if let Some(ref set) = allowed_nodes {
                    if !set.contains(&e.target.as_u64()) {
                        continue;
                    }
                }
                let eid = e.id;
                let base_sec = edge_num(store, eid, &self.base_cost_prop)
                    .or_else(|| edge_num(store, eid, "cost"))
                    .unwrap_or(60.0)
                    .max(0.0);
                let added_delay = edge_num(store, eid, "predicted_delay_sec").unwrap_or(0.0);

                // Parse optional `timetable` `[[dep_ms, arr_ms], ...]`, periodic tidal/lock window,
                // or piecewise congestion curve `profile` `[[t_ms, sec], ...]`.
                let profile = if let Some(PropertyValue::Array(trips_raw)) =
                    store.edge_property(eid, "timetable")
                {
                    let mut trips = Vec::new();
                    for item in trips_raw {
                        if let PropertyValue::Array(pair) = item {
                            if pair.len() >= 2 {
                                if let (PropertyValue::Integer(d), PropertyValue::Integer(a)) =
                                    (&pair[0], &pair[1])
                                {
                                    trips.push((*d, *a));
                                }
                            }
                        }
                    }
                    trips.sort_by_key(|&(d, _)| d);
                    EdgeTimeProfile::TimetableTrips(trips)
                } else if let (Some(period), Some(open_dur)) = (
                    edge_num(store, eid, "window_period_ms"),
                    edge_num(store, eid, "window_open_ms"),
                ) {
                    let first_open = edge_num(store, eid, "window_first_open_ms").unwrap_or(0.0) as i64;
                    EdgeTimeProfile::PeriodicWindow {
                        first_open_ms: first_open,
                        period_ms: period as i64,
                        open_duration_ms: open_dur as i64,
                        traverse_sec: base_sec + added_delay,
                    }
                } else if let Some(PropertyValue::Array(pts_raw)) =
                    store.edge_property(eid, "congestion_profile")
                {
                    let mut pts = Vec::new();
                    for item in pts_raw {
                        if let PropertyValue::Array(pair) = item {
                            if pair.len() >= 2 {
                                let t_opt = match &pair[0] {
                                    PropertyValue::Integer(i) => Some(*i),
                                    PropertyValue::Float(f) => Some(*f as i64),
                                    _ => None,
                                };
                                let s_opt = match &pair[1] {
                                    PropertyValue::Float(f) => Some(*f),
                                    PropertyValue::Integer(i) => Some(*i as f64),
                                    _ => None,
                                };
                                if let (Some(tm), Some(sc)) = (t_opt, s_opt) {
                                    pts.push((tm, sc));
                                }
                            }
                        }
                    }
                    pts.sort_by_key(|&(tm, _)| tm);
                    let profile = EdgeTimeProfile::PiecewiseLinear(pts);
                    if !profile.is_fifo() {
                        return Err(ExecutionError::RuntimeError(format!(
                            "algo.tdAStar: `congestion_profile` on relationship {} falls by more than \
                             a second per second, so leaving later would arrive earlier",
                            eid.as_u64()
                        )));
                    }
                    profile
                } else {
                    EdgeTimeProfile::ConstantSec(base_sec + added_delay)
                };

                edges.push(TdEdge {
                    edge_id: eid.as_u64(),
                    source: uid.as_u64(),
                    target: e.target.as_u64(),
                    profile,
                    max_draft_m: edge_num(store, eid, "max_draft_m"),
                    max_axle_load: edge_num(store, eid, "max_axle_load"),
                    electrified: matches!(
                        store.edge_property(eid, "electrified"),
                        Some(PropertyValue::Boolean(true))
                    ),
                    cold_chain_capable: !matches!(
                        store.edge_property(eid, "cold_chain"),
                        Some(PropertyValue::Boolean(false))
                    ),
                });
            }
        }

        Ok(TdRoutingGraph::from_edges(&node_ids, edges, coords))
    }
}

impl PhysicalOperator for TdAStarCallOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }
        self.executed = true;
        let g = self.build_td_graph(store)?;
        let found = td_astar_until(&g, self.source, self.target, self.depart_ms, &self.cfg, &|| {
            check_deadline().is_err()
        })
        .map_err(|_| stopped_error())?;
        let Some(route) = found else {
            return Ok(None);
        };
        let mut rec = Record::new();
        for (col, alias) in &self.yields {
            let v = match col.as_str() {
                "path" => Value::Property(PropertyValue::Array(
                    route
                        .node_path
                        .iter()
                        .map(|&id| PropertyValue::Integer(id as i64))
                        .collect(),
                )),
                "edge_ids" => Value::Property(PropertyValue::Array(
                    route
                        .edge_path
                        .iter()
                        .map(|&id| PropertyValue::Integer(id as i64))
                        .collect(),
                )),
                "depart_ms" => Value::Property(PropertyValue::Integer(route.depart_ms)),
                "arrive_ms" => Value::Property(PropertyValue::Integer(route.arrive_ms)),
                "travel_sec" => Value::Property(PropertyValue::Float(route.total_travel_sec)),
                "wait_sec" => Value::Property(PropertyValue::Float(route.total_wait_sec)),
                "expanded" => Value::Property(PropertyValue::Integer(route.nodes_expanded as i64)),
                _ => Value::Null,
            };
            rec.bind(alias.clone(), v);
        }
        Ok(Some(rec))
    }

    fn reset(&mut self) {
        self.executed = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "TdAStarCall".to_string(),
            details: format!("{} -> {} @ {}", self.source, self.target, self.depart_ms),
            children: Vec::new(),
        }
    }
}

// ============================================================================
// 2. `CALL algo.edgeDisjointPaths(source, target, k[, config])`
// ============================================================================

pub struct EdgeDisjointPathsCallOperator {
    source: u64,
    target: u64,
    k: usize,
    edge_type: Option<String>,
    weight_prop: String,
    yields: Vec<(String, String)>,
    rows: Option<std::vec::IntoIter<Record>>,
}

impl EdgeDisjointPathsCallOperator {
    pub fn from_call(args: &[Expression], yield_items: &[YieldItem]) -> ExecutionResult<Self> {
        if !(3..=4).contains(&args.len()) {
            return Err(ExecutionError::PlanningError(
                "algo.edgeDisjointPaths takes (source, target, k[, config])".to_string(),
            ));
        }
        let as_i64 = |e: &Expression, name: &str| -> ExecutionResult<i64> {
            match expr_to_property(e, "algo.edgeDisjointPaths")? {
                PropertyValue::Integer(i) => Ok(i),
                other => Err(ExecutionError::PlanningError(format!(
                    "algo.edgeDisjointPaths: `{name}` must be an integer, got {other:?}"
                ))),
            }
        };
        let s = as_i64(&args[0], "source")?;
        let t = as_i64(&args[1], "target")?;
        let k = as_i64(&args[2], "k")?;
        if s < 0 || t < 0 || k <= 0 {
            return Err(ExecutionError::PlanningError(
                "algo.edgeDisjointPaths requires non-negative node ids and positive k".to_string(),
            ));
        }
        let cfg_map = match args.get(3) {
            None => HashMap::new(),
            Some(e) => match expr_to_property(e, "algo.edgeDisjointPaths")? {
                PropertyValue::Map(m) => *m,
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "algo.edgeDisjointPaths: `config` must be a map, got {other:?}"
                    )))
                }
            },
        };
        let opt_str = |key: &str| -> Option<String> {
            match cfg_map.get(key)? {
                PropertyValue::String(v) if !v.trim().is_empty() => Some(v.clone()),
                _ => None,
            }
        };
        let known = ["rank", "path", "edge_ids", "cost"];
        let yields = build_yields(&known, yield_items, "algo.edgeDisjointPaths")?;

        Ok(Self {
            source: s as u64,
            target: t as u64,
            k: k as usize,
            edge_type: opt_str("edgeType"),
            weight_prop: opt_str("weightProperty").unwrap_or_else(|| "base_cost_sec".to_string()),
            yields,
            rows: None,
        })
    }
}

impl PhysicalOperator for EdgeDisjointPathsCallOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.rows.is_none() {
            let wanted_et = self.edge_type.as_ref().map(EdgeType::new);
            let mut edges = Vec::new();
            for (done, node) in store.all_nodes().into_iter().enumerate() {
                if done % CHECK_EVERY == 0 {
                    check_deadline()?;
                }
                for e in store.get_outgoing_edges(node.id) {
                    if e.edge_type.as_str() == CANDIDATE_TYPE {
                        continue;
                    }
                    if let Some(ref et) = wanted_et {
                        if &e.edge_type != et {
                            continue;
                        }
                    }
                    let w = edge_num(store, e.id, &self.weight_prop)
                        .or_else(|| edge_num(store, e.id, "cost"))
                        .unwrap_or(1.0)
                        .max(0.0);
                    edges.push((e.id.as_u64(), node.id.as_u64(), e.target.as_u64(), w));
                }
            }
            let routes = suurballe_edge_disjoint_paths_until(
                &edges,
                self.source,
                self.target,
                self.k,
                &|| check_deadline().is_err(),
            )
            .ok_or_else(stopped_error)?;
            let mut built = Vec::with_capacity(routes.len());
            for r in routes {
                let mut rec = Record::new();
                for (col, alias) in &self.yields {
                    let v = match col.as_str() {
                        "rank" => Value::Property(PropertyValue::Integer(r.rank as i64)),
                        "path" => Value::Property(PropertyValue::Array(
                            r.node_path
                                .iter()
                                .map(|&id| PropertyValue::Integer(id as i64))
                                .collect(),
                        )),
                        "edge_ids" => Value::Property(PropertyValue::Array(
                            r.edge_path
                                .iter()
                                .map(|&id| PropertyValue::Integer(id as i64))
                                .collect(),
                        )),
                        "cost" => Value::Property(PropertyValue::Float(r.cost)),
                        _ => Value::Null,
                    };
                    rec.bind(alias.clone(), v);
                }
                built.push(rec);
            }
            self.rows = Some(built.into_iter());
        }
        Ok(self.rows.as_mut().and_then(|it| it.next()))
    }

    fn reset(&mut self) {
        self.rows = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "EdgeDisjointPathsCall".to_string(),
            details: format!("{} -> {} (k={})", self.source, self.target, self.k),
            children: Vec::new(),
        }
    }
}

// ============================================================================
// 3. `CALL opt.rerouteFlow(demands, disruptions[, config])`
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
enum RerouteMode {
    Stream,
    Mutate { projection: String, property: String },
    Write,
}

pub struct RerouteFlowCallOperator {
    demands: Vec<OdDemand>,
    disruptions: Vec<EdgeDisruptionSpec>,
    config: RerouteConfig,
    mode: RerouteMode,
    edge_type: Option<String>,
    yields: Vec<(String, String)>,
    rows: Option<std::vec::IntoIter<Record>>,
}

const REROUTE_COLUMNS: [&str; 17] = [
    "od_index",
    "origin",
    "destination",
    "pareto_profile",
    "path",
    "edge_ids",
    "assigned_flow",
    "share_pct",
    "path_travel_sec",
    "delta_eta_sec",
    "objective",
    "feasible",
    "max_utilization_pct",
    "naive_herd_delay_hrs",
    "rerouted_delay_hrs",
    "delay_saved_hrs",
    "total_time_ms",
];

impl RerouteFlowCallOperator {
    pub fn from_call(args: &[Expression], yield_items: &[YieldItem]) -> ExecutionResult<Self> {
        if !(2..=3).contains(&args.len()) {
            return Err(ExecutionError::PlanningError(
                "opt.rerouteFlow takes (demands, disruptions[, config])".to_string(),
            ));
        }
        let demands_pv = expr_to_property(&args[0], "opt.rerouteFlow")?;
        let PropertyValue::Array(dem_items) = demands_pv else {
            return Err(ExecutionError::PlanningError(
                "opt.rerouteFlow: `demands` must be a list of `{origin, destination, flow}` maps"
                    .to_string(),
            ));
        };
        let mut demands = Vec::with_capacity(dem_items.len());
        for (i, it) in dem_items.iter().enumerate() {
            let PropertyValue::Map(m) = it else {
                return Err(ExecutionError::PlanningError(format!(
                    "opt.rerouteFlow: demand #{i} must be a map"
                )));
            };
            let u = match m.get("origin").or_else(|| m.get("source")) {
                Some(PropertyValue::Integer(x)) if *x >= 0 => *x as u64,
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "opt.rerouteFlow: demand #{i} requires non-negative `origin`, got {other:?}"
                    )))
                }
            };
            let v = match m.get("destination").or_else(|| m.get("target")) {
                Some(PropertyValue::Integer(x)) if *x >= 0 => *x as u64,
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "opt.rerouteFlow: demand #{i} requires non-negative `destination`, got {other:?}"
                    )))
                }
            };
            let flow = match m.get("flow").or_else(|| m.get("demand")) {
                Some(PropertyValue::Float(f)) if *f > 0.0 && f.is_finite() => *f,
                Some(PropertyValue::Integer(x)) if *x > 0 => *x as f64,
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "opt.rerouteFlow: demand #{i} requires positive `flow`, got {other:?}"
                    )))
                }
            };
            let cc = match m.get("cold_chain_priority") {
                Some(PropertyValue::Float(f)) if f.is_finite() => *f,
                Some(PropertyValue::Integer(x)) => *x as f64,
                _ => 1.0,
            };
            demands.push(OdDemand {
                origin: u,
                destination: v,
                demand_flow: flow,
                cold_chain_priority: cc,
            });
        }

        let dis_pv = expr_to_property(&args[1], "opt.rerouteFlow")?;
        let PropertyValue::Array(dis_items) = dis_pv else {
            return Err(ExecutionError::PlanningError(
                "opt.rerouteFlow: `disruptions` must be a list of maps".to_string(),
            ));
        };
        let mut disruptions = Vec::with_capacity(dis_items.len());
        for (i, it) in dis_items.iter().enumerate() {
            let PropertyValue::Map(m) = it else {
                return Err(ExecutionError::PlanningError(format!(
                    "opt.rerouteFlow: disruption #{i} must be a map"
                )));
            };
            let eid = match m.get("edge_id").or_else(|| m.get("target")) {
                Some(PropertyValue::Integer(x)) if *x >= 0 => *x as u64,
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "opt.rerouteFlow: disruption #{i} requires `edge_id` / `target`, got {other:?}"
                    )))
                }
            };
            let kind_str = match m.get("kind") {
                Some(PropertyValue::String(s)) => s.to_ascii_lowercase(),
                _ => "closed".to_string(),
            };
            let val = match m.get("value") {
                Some(PropertyValue::Float(f)) if f.is_finite() => *f,
                Some(PropertyValue::Integer(x)) => *x as f64,
                _ => 0.0,
            };
            let (factor, added_delay) = match kind_str.as_str() {
                "closed" => (0.0, 0.0),
                "capacity_factor" => (val.clamp(0.0, 1.0), 0.0),
                "added_delay_sec" => (1.0, val.max(0.0)),
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "opt.rerouteFlow: disruption #{i} `kind` must be 'closed', 'capacity_factor' \
                         or 'added_delay_sec', got {other:?}"
                    )))
                }
            };
            disruptions.push(EdgeDisruptionSpec {
                edge_id: eid,
                remaining_capacity_factor: factor,
                added_delay_sec: added_delay,
            });
        }

        let cfg_map = match args.get(2) {
            None => HashMap::new(),
            Some(e) => match expr_to_property(e, "opt.rerouteFlow")? {
                PropertyValue::Map(m) => *m,
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "opt.rerouteFlow: `config` must be a map, got {other:?}"
                    )))
                }
            },
        };

        let mut config = RerouteConfig::default();
        if let Some(PropertyValue::String(s)) = cfg_map.get("objective") {
            config.objective = RerouteObjective::parse(s).map_err(ExecutionError::PlanningError)?;
        }
        if let Some(PropertyValue::Integer(k)) = cfg_map.get("candidatePathsK").or_else(|| cfg_map.get("k")) {
            if *k > 0 {
                config.candidate_paths_k = *k as usize;
            }
        }
        if let Some(PropertyValue::Integer(it)) = cfg_map.get("maxIterations") {
            if *it > 0 {
                config.max_iterations = *it as usize;
            }
        }

        let opt_str = |k: &str| -> Option<String> {
            match cfg_map.get(k)? {
                PropertyValue::String(s) if !s.trim().is_empty() => Some(s.clone()),
                _ => None,
            }
        };

        let mode_str = opt_str("mode").unwrap_or_else(|| "stream".to_string());
        let mode = match mode_str.to_ascii_lowercase().as_str() {
            "stream" => RerouteMode::Stream,
            "mutate" => {
                let projection = opt_str("graph").ok_or_else(|| {
                    ExecutionError::PlanningError(
                        "opt.rerouteFlow: `mode: 'mutate'` requires `graph` projection name"
                            .to_string(),
                    )
                })?;
                let property =
                    opt_str("mutateProperty").unwrap_or_else(|| "rerouted_flow".to_string());
                RerouteMode::Mutate {
                    projection,
                    property,
                }
            }
            "write" => RerouteMode::Write,
            other => {
                return Err(ExecutionError::PlanningError(format!(
                    "opt.rerouteFlow: unsupported mode {other:?}"
                )))
            }
        };

        let yields = build_yields(&REROUTE_COLUMNS, yield_items, "opt.rerouteFlow")?;

        Ok(Self {
            demands,
            disruptions,
            config,
            mode,
            edge_type: opt_str("edgeType"),
            yields,
            rows: None,
        })
    }

    fn collect_corridors(&self, store: &GraphStore) -> ExecutionResult<Vec<RerouteCorridorEdge>> {
        let wanted_et = self.edge_type.as_ref().map(EdgeType::new);
        let mut corridors = Vec::new();
        for (done, node) in store.all_nodes().into_iter().enumerate() {
            if done % CHECK_EVERY == 0 {
                check_deadline()?;
            }
            for e in store.get_outgoing_edges(node.id) {
                if let Some(ref et) = wanted_et {
                    if &e.edge_type != et {
                        continue;
                    }
                }
                if e.edge_type.as_str() == CANDIDATE_TYPE {
                    continue;
                }
                let eid = e.id;
                corridors.push(RerouteCorridorEdge {
                    edge_id: eid.as_u64(),
                    source: node.id.as_u64(),
                    target: e.target.as_u64(),
                    base_cost_sec: edge_num(store, eid, "base_cost_sec")
                        .or_else(|| edge_num(store, eid, "cost"))
                        .unwrap_or(600.0)
                        .max(1.0),
                    capacity_per_hr: edge_num(store, eid, "capacity")
                        .unwrap_or(1_000.0)
                        .max(1.0),
                    baseline_flow_per_hr: edge_num(store, eid, "flow").unwrap_or(0.0).max(0.0),
                    emissions_per_unit: edge_num(store, eid, "emissions")
                        .or_else(|| edge_num(store, eid, "fuel"))
                        .unwrap_or(10.0)
                        .max(0.0),
                    cold_chain_risk_rate: edge_num(store, eid, "cold_chain_risk")
                        .unwrap_or(0.02)
                        .max(0.0),
                });
            }
        }
        Ok(corridors)
    }

    fn solve(&self, store: &GraphStore) -> ExecutionResult<RerouteSolution> {
        let corridors = self.collect_corridors(store)?;
        for d in &self.disruptions {
            // Skipping it would plan over a corridor the caller said is closed.
            if !corridors.iter().any(|c| c.edge_id == d.edge_id) {
                return Err(ExecutionError::RuntimeError(format!(
                    "opt.rerouteFlow: no corridor relationship {} to disrupt",
                    d.edge_id
                )));
            }
        }
        reroute_flow_until(&corridors, &self.demands, &self.disruptions, &self.config, &|| {
            check_deadline().is_err()
        })
        .ok_or_else(stopped_error)
    }

    fn solution_to_records(&self, sol: &RerouteSolution) -> Vec<Record> {
        let mut out = Vec::with_capacity(sol.allocations.len());
        for a in &sol.allocations {
            let mut rec = Record::new();
            for (col, alias) in &self.yields {
                let v = match col.as_str() {
                    "od_index" => Value::Property(PropertyValue::Integer(a.od_index as i64)),
                    "origin" => Value::Property(PropertyValue::Integer(a.origin as i64)),
                    "destination" => Value::Property(PropertyValue::Integer(a.destination as i64)),
                    "pareto_profile" => {
                        Value::Property(PropertyValue::String(a.pareto_profile.clone()))
                    }
                    "path" => Value::Property(PropertyValue::Array(
                        a.node_path
                            .iter()
                            .map(|&id| PropertyValue::Integer(id as i64))
                            .collect(),
                    )),
                    "edge_ids" => Value::Property(PropertyValue::Array(
                        a.edge_path
                            .iter()
                            .map(|&id| PropertyValue::Integer(id as i64))
                            .collect(),
                    )),
                    "assigned_flow" => Value::Property(PropertyValue::Float(a.assigned_flow)),
                    "share_pct" => Value::Property(PropertyValue::Float(a.share_pct)),
                    "path_travel_sec" => Value::Property(PropertyValue::Float(a.path_travel_sec)),
                    "delta_eta_sec" => Value::Property(PropertyValue::Float(a.delta_eta_sec)),
                    "objective" => Value::Property(PropertyValue::Float(sol.objective_value)),
                    "feasible" => Value::Property(PropertyValue::Boolean(sol.feasible)),
                    "max_utilization_pct" => {
                        Value::Property(PropertyValue::Float(sol.max_utilization_pct))
                    }
                    "naive_herd_delay_hrs" => {
                        Value::Property(PropertyValue::Float(sol.naive_herd_delay_hrs))
                    }
                    "rerouted_delay_hrs" => {
                        Value::Property(PropertyValue::Float(sol.rerouted_delay_hrs))
                    }
                    "delay_saved_hrs" => {
                        Value::Property(PropertyValue::Float(sol.delay_saved_hrs))
                    }
                    "total_time_ms" => Value::Property(PropertyValue::Float(sol.wall_time_ms)),
                    _ => Value::Null,
                };
                rec.bind(alias.clone(), v);
            }
            out.push(rec);
        }
        out
    }

    fn apply_mutate(
        &self,
        store: &GraphStore,
        sol: &RerouteSolution,
        projection: &str,
        property: &str,
    ) -> ExecutionResult<()> {
        let proj = store.graph_projections.get(projection).ok_or_else(|| {
            ExecutionError::RuntimeError(format!(
                "opt.rerouteFlow: no graph projection named '{projection}'"
            ))
        })?;
        let mut node_flows: BTreeMap<u64, f64> = proj
            .view
            .index_to_node
            .iter()
            .map(|&nid| (nid, 0.0))
            .collect();
        for a in &sol.allocations {
            for &nid in &a.node_path {
                if let Some(v) = node_flows.get_mut(&nid) {
                    *v += a.assigned_flow;
                }
            }
        }
        let pv_map: BTreeMap<u64, PropertyValue> = node_flows
            .into_iter()
            .map(|(k, v)| (k, PropertyValue::Float(v)))
            .collect();
        store
            .graph_projections
            .mutate(projection, property, pv_map)
            .map_err(|e| ExecutionError::RuntimeError(format!("opt.rerouteFlow: {e}")))?;
        Ok(())
    }
}

impl PhysicalOperator for RerouteFlowCallOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.mode != RerouteMode::Stream {
            return Err(ExecutionError::RuntimeError(
                "opt.rerouteFlow in `write` or `mutate` mode requires write access".to_string(),
            ));
        }
        if self.rows.is_none() {
            let sol = self.solve(store)?;
            self.rows = Some(self.solution_to_records(&sol).into_iter());
        }
        Ok(self.rows.as_mut().and_then(|it| it.next()))
    }

    fn next_mut(
        &mut self,
        store: &mut GraphStore,
        _tenant: &str,
    ) -> ExecutionResult<Option<Record>> {
        if self.rows.is_none() {
            let sol = self.solve(store)?;
            match &self.mode {
                RerouteMode::Stream => {}
                RerouteMode::Mutate {
                    projection,
                    property,
                } => {
                    self.apply_mutate(store, &sol, projection, property)?;
                }
                RerouteMode::Write => {
                    // Materialize `:REROUTE_CANDIDATE {flow, delta_eta_sec, pareto_profile, path}` edges (OPT-07)!
                    // An error fails the statement, which is then undone whole.
                    let failed = |what: &str, e: crate::graph::GraphError| {
                        ExecutionError::GraphError(format!("opt.rerouteFlow: failed to write {what}: {e}"))
                    };
                    for a in &sol.allocations {
                        // No route, or nothing to travel: there is no candidate to record.
                        if a.edge_path.is_empty() {
                            continue;
                        }
                        let eid = store
                            .create_edge(
                                NodeId::new(a.origin),
                                NodeId::new(a.destination),
                                CANDIDATE_TYPE,
                            )
                            .map_err(|e| failed(CANDIDATE_TYPE, e))?;
                        let corridor = a.node_path.iter().map(|&n| PropertyValue::Integer(n as i64));
                        for (key, value) in [
                            ("flow", PropertyValue::Float(a.assigned_flow)),
                            ("delta_eta_sec", PropertyValue::Float(a.delta_eta_sec)),
                            ("pareto_profile", PropertyValue::String(a.pareto_profile.clone())),
                            ("corridor_nodes", PropertyValue::Array(corridor.collect())),
                        ] {
                            store
                                .set_edge_property(eid, key, value)
                                .map_err(|e| failed(key, e))?;
                        }
                    }
                }
            }
            self.rows = Some(self.solution_to_records(&sol).into_iter());
        }
        Ok(self.rows.as_mut().and_then(|it| it.next()))
    }

    fn reset(&mut self) {
        self.rows = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "RerouteFlowCall".to_string(),
            details: format!(
                "demands={}, disruptions={}, objective={:?}",
                self.demands.len(),
                self.disruptions.len(),
                self.config.objective
            ),
            children: Vec::new(),
        }
    }
}

pub fn plan_routing_call(
    proc_kind: RoutingProcedure,
    args: &[Expression],
    yield_items: &[YieldItem],
) -> ExecutionResult<Box<dyn PhysicalOperator>> {
    match proc_kind {
        RoutingProcedure::TdAStar => Ok(Box::new(TdAStarCallOperator::from_call(args, yield_items)?)),
        RoutingProcedure::EdgeDisjointPaths => Ok(Box::new(
            EdgeDisjointPathsCallOperator::from_call(args, yield_items)?,
        )),
        RoutingProcedure::RerouteFlow => Ok(Box::new(RerouteFlowCallOperator::from_call(
            args,
            yield_items,
        )?)),
    }
}

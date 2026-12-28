//! OpenCypher procedures for Zero-Leakage Continuous-Time Dynamic Graph (CTDG)
//! Neighbor Sampling, Point-in-Time Feature Materialization, and Temporal Split
//! Leakage Auditing (`ML-02` / `ML-05` / `ML-07` / `ML-08` / `ML-13`, Issue #2656):
//!
//! - `CALL algo.ctdg.sample(seeds, config)`
//! - `CALL algo.ctdg.verifySplit(config)`
//!
//! Every `YIELD` column of `algo.ctdg.sample` has a homogeneous numeric or
//! `List<Float64>` type so `samyama::export::to_ipc` (`POST /api/query/export` with
//! `Accept: application/vnd.apache.arrow.stream` and SDK `ExportFormat::Arrow`)
//! streams it directly as typed zero-copy Apache Arrow `RecordBatch`es into PyTorch / PyG / JAX.

use std::collections::HashMap;

use samyama_graph_algorithms::ctdg_sampler::{
    audit_temporal_split_and_samples, generate_temporal_purge_split, sample_ctdg_past_cone,
    CtdgDirection, CtdgGraph, CtdgInputEdge, CtdgSampleConfig, CtdgSamplingStrategy,
    TemporalNodeFeatureSnapshot, TemporalSignalPoint, TemporalSplitBucket, TemporalSplitConfig,
};

use crate::graph::{EdgeId, EdgeType, GraphStore, Label, NodeId, PropertyValue};
use crate::query::ast::{Expression, YieldItem};

use super::operator::{OperatorDescription, PhysicalOperator};
use super::record::{Record, Value};
use super::{ExecutionError, ExecutionResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CtdgProcedure {
    Sample,
    VerifySplit,
}

impl CtdgProcedure {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "algo.ctdg.sample" | "ctdg.sample" | "algo.ctdgsample" | "ml.ctdg.sample" => {
                Some(Self::Sample)
            }
            "algo.ctdg.verifysplit"
            | "ctdg.verifysplit"
            | "algo.ctdg.audit"
            | "ml.ctdg.verifysplit" => Some(Self::VerifySplit),
            _ => None,
        }
    }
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
            Ok(PropertyValue::Map(m))
        }
        other => Err(ExecutionError::PlanningError(format!(
            "`{who}` arguments must be literals, got {other:?}"
        ))),
    }
}

fn pv_as_epoch_ms(pv: &PropertyValue) -> Option<i64> {
    match pv {
        PropertyValue::Integer(i) => Some(*i),
        PropertyValue::DateTime(ms) => Some(*ms),
        PropertyValue::ZonedDateTime { secs, nanos, .. } => {
            Some(secs.saturating_mul(1_000) + (*nanos as i64) / 1_000_000)
        }
        PropertyValue::Float(f) if f.is_finite() => Some(*f as i64),
        _ => None,
    }
}

fn pv_as_f64(pv: &PropertyValue) -> Option<f64> {
    match pv {
        PropertyValue::Float(f) if f.is_finite() => Some(*f),
        PropertyValue::Integer(i) => Some(*i as f64),
        PropertyValue::Boolean(b) => Some(if *b { 1.0 } else { 0.0 }),
        _ => None,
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

const SAMPLE_COLUMNS: [&str; 14] = [
    "batch_idx",
    "seed_index",
    "seed_node",
    "t_query_ms",
    "hop",
    "src",
    "dst",
    "edge_id",
    "t_edge_ms",
    "delta_t_query_ms",
    "delta_t_parent_ms",
    "src_features",
    "dst_features",
    "edge_features",
];

const VERIFY_COLUMNS: [&str; 11] = [
    "passed",
    "train_count",
    "val_count",
    "test_count",
    "purged_count",
    "train_max_ms",
    "val_min_ms",
    "test_min_ms",
    "future_edge_leaks",
    "causal_chain_inversions",
    "window_overlap_leaks",
];

pub struct CtdgSampleCallOperator {
    seeds: Vec<(u64, i64)>,
    sample_cfg: CtdgSampleConfig,
    label: Option<String>,
    edge_type: Option<String>,
    timestamp_prop: String,
    node_feature_props: Vec<String>,
    edge_feature_props: Vec<String>,
    signal_prop: Option<String>,
    yields: Vec<(String, String)>,
    rows: Option<std::vec::IntoIter<Record>>,
}

impl CtdgSampleCallOperator {
    pub fn from_call(args: &[Expression], yield_items: &[YieldItem]) -> ExecutionResult<Self> {
        if !(1..=2).contains(&args.len()) {
            return Err(ExecutionError::PlanningError(
                "algo.ctdg.sample takes (seeds[, config])".to_string(),
            ));
        }
        let seeds_pv = expr_to_property(&args[0], "algo.ctdg.sample")?;
        let PropertyValue::Array(seed_items) = seeds_pv else {
            return Err(ExecutionError::PlanningError(
                "algo.ctdg.sample: `seeds` must be a list of `[node_id, t_query_ms]` or `{node, t_query}`".to_string(),
            ));
        };
        let mut seeds = Vec::with_capacity(seed_items.len());
        for (i, item) in seed_items.iter().enumerate() {
            match item {
                PropertyValue::Array(pair) if pair.len() >= 2 => {
                    let nid = match &pair[0] {
                        PropertyValue::Integer(x) if *x >= 0 => *x as u64,
                        other => {
                            return Err(ExecutionError::PlanningError(format!(
                                "algo.ctdg.sample: seed #{i} node id must be non-negative integer, got {other:?}"
                            )))
                        }
                    };
                    let ts = pv_as_epoch_ms(&pair[1]).ok_or_else(|| {
                        ExecutionError::PlanningError(format!(
                            "algo.ctdg.sample: seed #{i} timestamp must be epoch ms or datetime"
                        ))
                    })?;
                    seeds.push((nid, ts));
                }
                PropertyValue::Map(m) => {
                    let nid = match m.get("node").or_else(|| m.get("node_id")) {
                        Some(PropertyValue::Integer(x)) if *x >= 0 => *x as u64,
                        other => {
                            return Err(ExecutionError::PlanningError(format!(
                                "algo.ctdg.sample: seed #{i} requires non-negative `node` / `node_id`, got {other:?}"
                            )))
                        }
                    };
                    let ts_pv = m
                        .get("t_query")
                        .or_else(|| m.get("timestamp"))
                        .or_else(|| m.get("asOf"))
                        .ok_or_else(|| {
                            ExecutionError::PlanningError(format!(
                                "algo.ctdg.sample: seed #{i} requires `t_query` / `timestamp`"
                            ))
                        })?;
                    let ts = pv_as_epoch_ms(ts_pv).ok_or_else(|| {
                        ExecutionError::PlanningError(format!(
                            "algo.ctdg.sample: seed #{i} `t_query` must be epoch ms or datetime"
                        ))
                    })?;
                    seeds.push((nid, ts));
                }
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "algo.ctdg.sample: seed #{i} must be `[node_id, t_query]` or map, got {other:?}"
                    )))
                }
            }
        }

        let cfg_map = match args.get(1) {
            None => HashMap::new(),
            Some(e) => match expr_to_property(e, "algo.ctdg.sample")? {
                PropertyValue::Map(m) => m,
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "algo.ctdg.sample: `config` must be a map, got {other:?}"
                    )))
                }
            },
        };

        let mut sample_cfg = CtdgSampleConfig::default();
        if let Some(PropertyValue::Array(arr)) = cfg_map.get("fanouts") {
            let mut fanouts = Vec::with_capacity(arr.len());
            for f in arr {
                match f {
                    PropertyValue::Integer(k) if *k >= 0 => fanouts.push(*k as usize),
                    other => {
                        return Err(ExecutionError::PlanningError(format!(
                            "algo.ctdg.sample: `fanouts` elements must be non-negative integers, got {other:?}"
                        )))
                    }
                }
            }
            sample_cfg.fanouts = fanouts;
        }
        if let Some(PropertyValue::String(d)) = cfg_map.get("direction") {
            sample_cfg.direction =
                CtdgDirection::parse(d).map_err(ExecutionError::PlanningError)?;
        }
        let lambda = match cfg_map.get("lambda") {
            Some(pv) => pv_as_f64(pv).unwrap_or(0.01),
            None => 0.01,
        };
        if let Some(PropertyValue::String(s)) = cfg_map.get("strategy") {
            sample_cfg.strategy =
                CtdgSamplingStrategy::parse(s, lambda).map_err(ExecutionError::PlanningError)?;
        }
        if let Some(PropertyValue::Boolean(b)) = cfg_map.get("strictHopCausality") {
            sample_cfg.strict_hop_causality = *b;
        }
        if let Some(pv) = cfg_map.get("windowMs").or_else(|| cfg_map.get("signalWindowMs")) {
            if let Some(w) = pv_as_epoch_ms(pv) {
                if w > 0 {
                    sample_cfg.signal_window_ms = Some(w);
                }
            }
        }
        if let Some(PropertyValue::Integer(bs)) = cfg_map.get("batchSize") {
            if *bs > 0 {
                sample_cfg.batch_size = *bs as usize;
            }
        }
        if let Some(PropertyValue::Integer(sd)) = cfg_map.get("seed") {
            sample_cfg.seed = *sd as u64;
        }

        let opt_str = |k: &str| -> Option<String> {
            match cfg_map.get(k)? {
                PropertyValue::String(s) if !s.trim().is_empty() => Some(s.clone()),
                _ => None,
            }
        };
        let str_list = |k: &str| -> Vec<String> {
            match cfg_map.get(k) {
                Some(PropertyValue::Array(items)) => items
                    .iter()
                    .filter_map(|it| match it {
                        PropertyValue::String(s) => Some(s.clone()),
                        _ => None,
                    })
                    .collect(),
                _ => Vec::new(),
            }
        };

        let yields = build_yields(&SAMPLE_COLUMNS, yield_items, "algo.ctdg.sample")?;

        Ok(Self {
            seeds,
            sample_cfg,
            label: opt_str("label"),
            edge_type: opt_str("edgeType"),
            timestamp_prop: opt_str("timestampProperty").unwrap_or_else(|| "timestamp".to_string()),
            node_feature_props: str_list("nodeFeatures"),
            edge_feature_props: str_list("edgeFeatures"),
            signal_prop: opt_str("signalProperty"),
            yields,
            rows: None,
        })
    }

    fn build_ctdg_from_store(&self, store: &GraphStore) -> CtdgGraph {
        let nodes_raw: Vec<u64> = match &self.label {
            Some(lbl) => store
                .get_nodes_by_label(&Label::new(lbl))
                .into_iter()
                .map(|n| n.id.as_u64())
                .collect(),
            None => store.all_nodes().into_iter().map(|n| n.id.as_u64()).collect(),
        };
        let wanted_et = self.edge_type.as_ref().map(EdgeType::new);

        let extract_edge_feats = |eid: EdgeId| -> Vec<f64> {
            let mut v = Vec::with_capacity(self.edge_feature_props.len());
            for key in &self.edge_feature_props {
                let val = store
                    .edge_property(eid, key)
                    .and_then(|pv| pv_as_f64(&pv))
                    .unwrap_or(0.0);
                v.push(val);
            }
            v
        };

        let mut edges = Vec::new();
        for &nid_raw in &nodes_raw {
            let uid = NodeId::new(nid_raw);
            for e in store.get_outgoing_edges(uid) {
                if let Some(ref et) = wanted_et {
                    if &e.edge_type != et {
                        continue;
                    }
                }
                let eid = e.id;
                let ts_opt = store
                    .edge_property(eid, &self.timestamp_prop)
                    .or_else(|| store.edge_property(eid, "valid_from"))
                    .and_then(|pv| pv_as_epoch_ms(&pv));
                let Some(ts) = ts_opt else {
                    continue;
                };
                edges.push(CtdgInputEdge {
                    edge_id: eid.as_u64(),
                    src: uid.as_u64(),
                    dst: e.target.as_u64(),
                    timestamp_ms: ts,
                    features: extract_edge_feats(eid),
                });
            }
        }

        // Extract point-in-time node snapshots:
        // Supports either explicit historical array `feature_history: [[valid_from, valid_to, f1, f2...], ...]`
        // or node `valid_from` / `valid_to` + `nodeFeatures` properties (defaulting `valid_from = i64::MIN`
        // for static baseline attributes).
        let mut snapshots = Vec::new();
        let mut signals: HashMap<u64, Vec<TemporalSignalPoint>> = HashMap::new();

        for &nid_raw in &nodes_raw {
            let nid = NodeId::new(nid_raw);
            if let Some(PropertyValue::Array(hist_entries)) =
                store.node_property(nid, "feature_history")
            {
                for entry in hist_entries {
                    if let PropertyValue::Array(vals) = entry {
                        if vals.len() >= 3 {
                            let vf = pv_as_epoch_ms(&vals[0]).unwrap_or(i64::MIN);
                            let vt = pv_as_epoch_ms(&vals[1]).unwrap_or(i64::MAX);
                            let feats: Vec<f64> = vals[2..]
                                .iter()
                                .map(|pv| pv_as_f64(pv).unwrap_or(0.0))
                                .collect();
                            snapshots.push(TemporalNodeFeatureSnapshot {
                                node_id: nid_raw,
                                valid_from_ms: vf,
                                valid_to_ms: vt,
                                features: feats,
                            });
                        }
                    }
                }
            } else if !self.node_feature_props.is_empty() {
                let vf = store
                    .node_property(nid, "valid_from")
                    .and_then(|pv| pv_as_epoch_ms(&pv))
                    .unwrap_or(i64::MIN);
                let vt = store
                    .node_property(nid, "valid_to")
                    .and_then(|pv| pv_as_epoch_ms(&pv))
                    .unwrap_or(i64::MAX);
                let mut feats = Vec::with_capacity(self.node_feature_props.len());
                for key in &self.node_feature_props {
                    let val = store
                        .node_property(nid, key)
                        .and_then(|pv| pv_as_f64(&pv))
                        .unwrap_or(0.0);
                    feats.push(val);
                }
                snapshots.push(TemporalNodeFeatureSnapshot {
                    node_id: nid_raw,
                    valid_from_ms: vf,
                    valid_to_ms: vt,
                    features: feats,
                });
            }

            if let Some(ref sig_key) = self.signal_prop {
                if let Some(PropertyValue::Array(pts_raw)) = store.node_property(nid, sig_key) {
                    let mut pts = Vec::with_capacity(pts_raw.len());
                    for item in pts_raw {
                        if let PropertyValue::Array(pair) = item {
                            if pair.len() >= 2 {
                                if let (Some(ts), Some(val)) =
                                    (pv_as_epoch_ms(&pair[0]), pv_as_f64(&pair[1]))
                                {
                                    pts.push(TemporalSignalPoint {
                                        timestamp_ms: ts,
                                        value: val,
                                    });
                                }
                            }
                        }
                    }
                    if !pts.is_empty() {
                        signals.insert(nid_raw, pts);
                    }
                }
            }
        }

        CtdgGraph::build(&nodes_raw, edges, snapshots, signals)
    }
}

impl PhysicalOperator for CtdgSampleCallOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.rows.is_none() {
            let g = self.build_ctdg_from_store(store);
            let out = sample_ctdg_past_cone(&g, &self.seeds, &self.sample_cfg);
            let mut records = Vec::with_capacity(out.rows.len());
            for r in out.rows {
                let mut rec = Record::new();
                for (col, alias) in &self.yields {
                    let v = match col.as_str() {
                        "batch_idx" => Value::Property(PropertyValue::Integer(r.batch_idx as i64)),
                        "seed_index" => {
                            Value::Property(PropertyValue::Integer(r.seed_index as i64))
                        }
                        "seed_node" => Value::Property(PropertyValue::Integer(r.seed_node as i64)),
                        "t_query_ms" => Value::Property(PropertyValue::Integer(r.t_query_ms)),
                        "hop" => Value::Property(PropertyValue::Integer(r.hop as i64)),
                        "src" => Value::Property(PropertyValue::Integer(r.src as i64)),
                        "dst" => Value::Property(PropertyValue::Integer(r.dst as i64)),
                        "edge_id" => Value::Property(PropertyValue::Integer(r.edge_id as i64)),
                        "t_edge_ms" => Value::Property(PropertyValue::Integer(r.t_edge_ms)),
                        "delta_t_query_ms" => {
                            Value::Property(PropertyValue::Integer(r.delta_t_query_ms))
                        }
                        "delta_t_parent_ms" => {
                            Value::Property(PropertyValue::Integer(r.delta_t_parent_ms))
                        }
                        "src_features" => Value::Property(PropertyValue::Array(
                            r.src_features
                                .iter()
                                .map(|&f| PropertyValue::Float(f))
                                .collect(),
                        )),
                        "dst_features" => Value::Property(PropertyValue::Array(
                            r.dst_features
                                .iter()
                                .map(|&f| PropertyValue::Float(f))
                                .collect(),
                        )),
                        "edge_features" => Value::Property(PropertyValue::Array(
                            r.edge_features
                                .iter()
                                .map(|&f| PropertyValue::Float(f))
                                .collect(),
                        )),
                        _ => Value::Null,
                    };
                    rec.bind(alias.clone(), v);
                }
                records.push(rec);
            }
            self.rows = Some(records.into_iter());
        }
        Ok(self.rows.as_mut().and_then(|it| it.next()))
    }

    fn reset(&mut self) {
        self.rows = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "CtdgSampleCall".to_string(),
            details: format!(
                "seeds={}, fanouts={:?}, strategy={:?}",
                self.seeds.len(),
                self.sample_cfg.fanouts,
                self.sample_cfg.strategy
            ),
            children: Vec::new(),
        }
    }
}

pub struct CtdgVerifySplitCallOperator {
    split_cfg: TemporalSplitConfig,
    edge_type: Option<String>,
    timestamp_prop: String,
    split_prop: Option<String>,
    fanouts: Vec<usize>,
    yields: Vec<(String, String)>,
    executed: bool,
}

impl CtdgVerifySplitCallOperator {
    pub fn from_call(args: &[Expression], yield_items: &[YieldItem]) -> ExecutionResult<Self> {
        if args.len() > 1 {
            return Err(ExecutionError::PlanningError(
                "algo.ctdg.verifySplit takes ([config])".to_string(),
            ));
        }
        let cfg_map = match args.first() {
            None => HashMap::new(),
            Some(e) => match expr_to_property(e, "algo.ctdg.verifySplit")? {
                PropertyValue::Map(m) => m,
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "algo.ctdg.verifySplit: `config` must be a map, got {other:?}"
                    )))
                }
            },
        };

        let mut split_cfg = TemporalSplitConfig::default();
        if let Some(pv) = cfg_map.get("trainRatio") {
            if let Some(v) = pv_as_f64(pv) {
                split_cfg.train_ratio = v;
            }
        }
        if let Some(pv) = cfg_map.get("valRatio") {
            if let Some(v) = pv_as_f64(pv) {
                split_cfg.val_ratio = v;
            }
        }
        if let Some(pv) = cfg_map.get("purgeMs") {
            if let Some(v) = pv_as_epoch_ms(pv) {
                split_cfg.purge_ms = v;
            }
        }
        if let Some(pv) = cfg_map.get("embargoMs") {
            if let Some(v) = pv_as_epoch_ms(pv) {
                split_cfg.embargo_ms = v;
            }
        }
        if let Some(pv) = cfg_map.get("windowMs") {
            if let Some(v) = pv_as_epoch_ms(pv) {
                split_cfg.feature_window_ms = v;
            }
        }
        let opt_str = |k: &str| -> Option<String> {
            match cfg_map.get(k)? {
                PropertyValue::String(s) if !s.trim().is_empty() => Some(s.clone()),
                _ => None,
            }
        };
        let fanouts = match cfg_map.get("fanouts") {
            Some(PropertyValue::Array(arr)) => arr
                .iter()
                .filter_map(|p| match p {
                    PropertyValue::Integer(k) if *k > 0 => Some(*k as usize),
                    _ => None,
                })
                .collect(),
            _ => vec![10, 5],
        };

        let yields = build_yields(&VERIFY_COLUMNS, yield_items, "algo.ctdg.verifySplit")?;

        Ok(Self {
            split_cfg,
            edge_type: opt_str("edgeType"),
            timestamp_prop: opt_str("timestampProperty").unwrap_or_else(|| "timestamp".to_string()),
            split_prop: opt_str("splitProperty"),
            fanouts,
            yields,
            executed: false,
        })
    }
}

impl PhysicalOperator for CtdgVerifySplitCallOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }
        self.executed = true;

        let wanted_et = self.edge_type.as_ref().map(EdgeType::new);
        let mut events: Vec<(u64, i64)> = Vec::new();
        let mut explicit_assignments: Vec<(u64, i64, TemporalSplitBucket)> = Vec::new();
        let mut ctdg_edges: Vec<CtdgInputEdge> = Vec::new();
        let mut eval_seeds: Vec<(u64, i64)> = Vec::new();

        for node in store.all_nodes() {
            for e in store.get_outgoing_edges(node.id) {
                if let Some(ref et) = wanted_et {
                    if &e.edge_type != et {
                        continue;
                    }
                }
                let Some(ts) = store
                    .edge_property(e.id, &self.timestamp_prop)
                    .or_else(|| store.edge_property(e.id, "valid_from"))
                    .and_then(|pv| pv_as_epoch_ms(&pv))
                else {
                    continue;
                };
                events.push((e.id.as_u64(), ts));
                ctdg_edges.push(CtdgInputEdge {
                    edge_id: e.id.as_u64(),
                    src: node.id.as_u64(),
                    dst: e.target.as_u64(),
                    timestamp_ms: ts,
                    features: Vec::new(),
                });
                if eval_seeds.len() < 64 {
                    eval_seeds.push((node.id.as_u64(), ts));
                }
                if let Some(ref sp) = self.split_prop {
                    if let Some(PropertyValue::String(s)) = store.edge_property(e.id, sp) {
                        let b = match s.to_ascii_lowercase().as_str() {
                            "train" => TemporalSplitBucket::Train,
                            "val" | "valid" | "validation" => TemporalSplitBucket::Val,
                            "test" => TemporalSplitBucket::Test,
                            _ => TemporalSplitBucket::PurgedEmbargo,
                        };
                        explicit_assignments.push((e.id.as_u64(), ts, b));
                    }
                }
            }
        }

        let assignments = if self.split_prop.is_some() && !explicit_assignments.is_empty() {
            explicit_assignments
        } else {
            generate_temporal_purge_split(&events, &self.split_cfg)
        };

        let g = CtdgGraph::build(&[], ctdg_edges, Vec::new(), HashMap::new());
        let sample_out = sample_ctdg_past_cone(
            &g,
            &eval_seeds,
            &CtdgSampleConfig {
                fanouts: self.fanouts.clone(),
                ..CtdgSampleConfig::default()
            },
        );
        let report =
            audit_temporal_split_and_samples(&assignments, &sample_out.rows, &self.split_cfg, true);

        let mut rec = Record::new();
        for (col, alias) in &self.yields {
            let v = match col.as_str() {
                "passed" => Value::Property(PropertyValue::Boolean(report.passed)),
                "train_count" => {
                    Value::Property(PropertyValue::Integer(report.train_count as i64))
                }
                "val_count" => Value::Property(PropertyValue::Integer(report.val_count as i64)),
                "test_count" => Value::Property(PropertyValue::Integer(report.test_count as i64)),
                "purged_count" => {
                    Value::Property(PropertyValue::Integer(report.purged_count as i64))
                }
                "train_max_ms" => match report.train_max_ms {
                    Some(t) => Value::Property(PropertyValue::Integer(t)),
                    None => Value::Null,
                },
                "val_min_ms" => match report.val_min_ms {
                    Some(t) => Value::Property(PropertyValue::Integer(t)),
                    None => Value::Null,
                },
                "test_min_ms" => match report.test_min_ms {
                    Some(t) => Value::Property(PropertyValue::Integer(t)),
                    None => Value::Null,
                },
                "future_edge_leaks" => {
                    Value::Property(PropertyValue::Integer(report.future_edge_leaks as i64))
                }
                "causal_chain_inversions" => Value::Property(PropertyValue::Integer(
                    report.causal_chain_inversions as i64,
                )),
                "window_overlap_leaks" => {
                    Value::Property(PropertyValue::Integer(report.window_overlap_leaks as i64))
                }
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
            name: "CtdgVerifySplitCall".to_string(),
            details: format!(
                "train_ratio={:.2}, val_ratio={:.2}, purge_ms={}, embargo_ms={}",
                self.split_cfg.train_ratio,
                self.split_cfg.val_ratio,
                self.split_cfg.purge_ms,
                self.split_cfg.embargo_ms
            ),
            children: Vec::new(),
        }
    }
}

pub fn default_columns(proc_kind: CtdgProcedure) -> &'static [&'static str] {
    match proc_kind {
        CtdgProcedure::Sample => &SAMPLE_COLUMNS,
        CtdgProcedure::VerifySplit => &VERIFY_COLUMNS,
    }
}

pub fn plan_ctdg_call(
    proc_kind: CtdgProcedure,
    args: &[Expression],
    yield_items: &[YieldItem],
) -> ExecutionResult<Box<dyn PhysicalOperator>> {
    match proc_kind {
        CtdgProcedure::Sample => Ok(Box::new(CtdgSampleCallOperator::from_call(
            args,
            yield_items,
        )?)),
        CtdgProcedure::VerifySplit => Ok(Box::new(CtdgVerifySplitCallOperator::from_call(
            args,
            yield_items,
        )?)),
    }
}

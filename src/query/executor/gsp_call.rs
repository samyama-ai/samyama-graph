//! OpenCypher `CALL algo.gsp.{filter, anomalies, conformalForecast}` operators (`NDS-03b`, #2655).

use samyama_graph_algorithms::gsp::{
    gsp_anomalies, gsp_conformal_forecast, gsp_filter, GspAnomalyConfig, GspConformalConfig,
    GspFilterConfig,
};

use crate::algo::build_view;
use crate::graph::{GraphStore, NodeId, PropertyValue};
use crate::query::ast::{Expression, YieldItem};

use super::operator::{OperatorDescription, PhysicalOperator};
use super::record::{Record, Value};
use super::{ExecutionError, ExecutionResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GspProcedure {
    Filter,
    Anomalies,
    ConformalForecast,
}

impl GspProcedure {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "algo.gsp.filter" | "samyama.gsp.filter" | "gsp.filter" => Some(Self::Filter),
            "algo.gsp.anomalies" | "samyama.gsp.anomalies" | "gsp.anomalies" => {
                Some(Self::Anomalies)
            }
            "algo.gsp.conformalforecast"
            | "samyama.gsp.conformalforecast"
            | "gsp.conformalforecast" => Some(Self::ConformalForecast),
            _ => None,
        }
    }

    pub const fn known_columns(self) -> &'static [&'static str] {
        match self {
            Self::Filter => &[
                "node",
                "node_id",
                "raw_last",
                "filtered_last",
                "filtered_series",
                "repaired_count",
            ],
            Self::Anomalies => &[
                "node",
                "node_id",
                "step_idx",
                "raw_value",
                "neighbor_mean",
                "spectral_residual",
                "mad_z_score",
                "is_anomaly",
            ],
            Self::ConformalForecast => &[
                "node",
                "node_id",
                "lower_q",
                "point_est",
                "upper_q",
                "effective_alpha",
                "empirical_coverage",
                "evaluated_steps",
            ],
        }
    }
}

pub struct GspCallOperator {
    proc_kind: GspProcedure,
    property: String,
    label: Option<String>,
    edge_type: Option<String>,
    filter_cfg: GspFilterConfig,
    anomaly_cfg: GspAnomalyConfig,
    conformal_cfg: GspConformalConfig,
    yields: Vec<(String, String)>,
    rows: Option<std::vec::IntoIter<Record>>,
}

impl GspCallOperator {
    pub fn from_call(
        proc_kind: GspProcedure,
        args: &[Expression],
        yield_items: &[YieldItem],
    ) -> ExecutionResult<Self> {
        if args.len() > 2 {
            return Err(ExecutionError::PlanningError(
                "algo.gsp.* takes ({property, ...}) or (property[, config])".to_string(),
            ));
        }

        let empty_map = std::collections::HashMap::new();
        let (prop_arg, cfg) = match (args.first(), args.get(1)) {
            (Some(Expression::Literal(PropertyValue::String(p))), None) => (Some(p.clone()), &empty_map),
            (
                Some(Expression::Literal(PropertyValue::String(p))),
                Some(Expression::Literal(PropertyValue::Map(m))),
            ) => (Some(p.clone()), m),
            (Some(Expression::Literal(PropertyValue::Map(m))), None) => (None, m),
            (None, None) => (None, &empty_map),
            _ => {
                return Err(ExecutionError::PlanningError(
                    "algo.gsp.* expects `(property[, configMap])` or `({property: '...', ...})`"
                        .to_string(),
                ))
            }
        };

        let str_opt = |k: &str| -> ExecutionResult<Option<String>> {
            match cfg.get(k) {
                None => Ok(None),
                Some(PropertyValue::String(s)) if !s.trim().is_empty() => Ok(Some(s.clone())),
                Some(other) => Err(ExecutionError::PlanningError(format!(
                    "algo.gsp.*: `{k}` must be a non-empty string, got {other:?}"
                ))),
            }
        };
        let num_opt = |k: &str| -> ExecutionResult<Option<f64>> {
            match cfg.get(k) {
                None => Ok(None),
                Some(PropertyValue::Float(f)) if f.is_finite() => Ok(Some(*f)),
                Some(PropertyValue::Integer(i)) => Ok(Some(*i as f64)),
                Some(other) => Err(ExecutionError::PlanningError(format!(
                    "algo.gsp.*: `{k}` must be a finite number, got {other:?}"
                ))),
            }
        };
        let bool_opt = |k: &str| -> ExecutionResult<Option<bool>> {
            match cfg.get(k) {
                None => Ok(None),
                Some(PropertyValue::Boolean(b)) => Ok(Some(*b)),
                Some(other) => Err(ExecutionError::PlanningError(format!(
                    "algo.gsp.*: `{k}` must be a boolean, got {other:?}"
                ))),
            }
        };

        let property = match prop_arg.or(str_opt("property")?).or(str_opt("channel")?) {
            Some(p) => p,
            None => "signal".to_string(),
        };
        let label = str_opt("label")?;
        let edge_type = str_opt("edgeType")?;

        let mut filter_cfg = GspFilterConfig::default();
        if let Some(v) = num_opt("lambdaSpatial")? {
            filter_cfg.lambda_spatial = v.max(0.0);
        }
        if let Some(v) = num_opt("lambdaTemporal")? {
            filter_cfg.lambda_temporal = v.max(0.0);
        }
        if let Some(v) = num_opt("chebyshevOrder")? {
            filter_cfg.chebyshev_order = (v as usize).clamp(1, 16);
        }
        if let Some(b) = bool_opt("robustHuber")? {
            filter_cfg.robust_huber = b;
        }
        if let Some(v) = num_opt("huberDeltaMad")? {
            filter_cfg.huber_delta_mad = v.max(0.5);
        }

        let mut anomaly_cfg = GspAnomalyConfig::default();
        if let Some(v) = num_opt("zThreshold")? {
            anomaly_cfg.z_threshold = v.max(0.1);
        }
        if let Some(b) = bool_opt("onlyAnomalies")? {
            anomaly_cfg.only_anomalies = b;
        }
        if let Some(v) = num_opt("limit")? {
            anomaly_cfg.limit = (v as usize).max(1);
        }

        let mut conformal_cfg = GspConformalConfig::default();
        if let Some(v) = num_opt("alpha")? {
            conformal_cfg.alpha = v.clamp(0.005, 0.95);
        }
        if let Some(v) = num_opt("gamma")? {
            conformal_cfg.gamma_aci = v.clamp(0.001, 0.5);
        }
        if let Some(v) = num_opt("windowSize")? {
            conformal_cfg.window_size = (v as usize).max(8);
        }
        if let Some(v) = num_opt("neighborWeight")? {
            conformal_cfg.neighbor_weight = v.clamp(0.0, 1.0);
        }
        if let Some(v) = num_opt("trendWeight")? {
            conformal_cfg.trend_weight = v.clamp(0.0, 1.0);
        }
        if let Some(v) = num_opt("warmupSteps")? {
            conformal_cfg.warmup_steps = v as usize;
        }

        let known = proc_kind.known_columns();
        let yields = if yield_items.is_empty() {
            known.iter().map(|c| (c.to_string(), c.to_string())).collect()
        } else {
            let mut out = Vec::with_capacity(yield_items.len());
            for item in yield_items {
                if !known.contains(&item.name.as_str()) {
                    return Err(ExecutionError::PlanningError(format!(
                        "procedure yields {}, not `{}`",
                        known.join(", "),
                        item.name
                    )));
                }
                let alias = item.alias.clone().unwrap_or_else(|| item.name.clone());
                out.push((item.name.clone(), alias));
            }
            out
        };

        Ok(Self {
            proc_kind,
            property,
            label,
            edge_type,
            filter_cfg,
            anomaly_cfg,
            conformal_cfg,
            yields,
            rows: None,
        })
    }

    /// Extract a node's 1D numeric signal history `[x(0), ..., x(T-1)]` from `PropertyValue`:
    /// supports scalar `Float`/`Integer`, `Vector(Vec<f32>)`, `[v0, v1, ...]` numeric arrays,
    /// `[[ts0, v0], [ts1, v1], ...]` timestamped series arrays, and `Null` (`NaN`).
    fn extract_node_series(store: &GraphStore, nid: NodeId, prop: &str) -> Vec<f64> {
        match store.node_property(nid, prop) {
            None | Some(PropertyValue::Null) => vec![f64::NAN],
            Some(PropertyValue::Float(f)) => vec![f],
            Some(PropertyValue::Integer(i)) => vec![i as f64],
            Some(PropertyValue::Vector(v)) => v.iter().map(|&x| x as f64).collect(),
            Some(PropertyValue::Array(items)) => {
                if items.is_empty() {
                    return vec![f64::NAN];
                }
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    match item {
                        PropertyValue::Float(f) => out.push(f),
                        PropertyValue::Integer(i) => out.push(i as f64),
                        PropertyValue::Null => out.push(f64::NAN),
                        PropertyValue::Array(pair) if pair.len() >= 2 => match &pair[1] {
                            PropertyValue::Float(f) => out.push(*f),
                            PropertyValue::Integer(i) => out.push(*i as f64),
                            _ => out.push(f64::NAN),
                        },
                        PropertyValue::Vector(pair) if pair.len() >= 2 => {
                            out.push(pair[1] as f64);
                        }
                        _ => out.push(f64::NAN),
                    }
                }
                out
            }
            _ => vec![f64::NAN],
        }
    }
}

impl PhysicalOperator for GspCallOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.rows.is_none() {
            let view = build_view(
                store,
                self.label.as_deref(),
                self.edge_type.as_deref(),
                None,
            );
            let mut max_t = 1usize;
            let mut raw_series: Vec<Vec<f64>> = Vec::with_capacity(view.node_count);
            for &nid_raw in &view.index_to_node {
                let s = Self::extract_node_series(store, NodeId::new(nid_raw), &self.property);
                max_t = max_t.max(s.len());
                raw_series.push(s);
            }
            for s in &mut raw_series {
                if s.len() < max_t {
                    let pad = s.last().copied().unwrap_or(f64::NAN);
                    s.resize(max_t, pad);
                }
            }

            let mut records = Vec::new();
            match self.proc_kind {
                GspProcedure::Filter => {
                    let res = gsp_filter(&view, &raw_series, &self.filter_cfg);
                    for row in res {
                        let mut rec = Record::new();
                        for (col, alias) in &self.yields {
                            let v = match col.as_str() {
                                "node" => Value::NodeRef(NodeId::new(row.node_id)),
                                "node_id" => {
                                    Value::Property(PropertyValue::Integer(row.node_id as i64))
                                }
                                "raw_last" => {
                                    if row.raw_last.is_finite() {
                                        Value::Property(PropertyValue::Float(row.raw_last))
                                    } else {
                                        Value::Null
                                    }
                                }
                                "filtered_last" => {
                                    Value::Property(PropertyValue::Float(row.filtered_last))
                                }
                                "filtered_series" => Value::Property(PropertyValue::Array(
                                    row.filtered_series
                                        .iter()
                                        .map(|&x| PropertyValue::Float(x))
                                        .collect(),
                                )),
                                "repaired_count" => Value::Property(PropertyValue::Integer(
                                    row.imputed_or_clipped_count as i64,
                                )),
                                _ => Value::Null,
                            };
                            rec.bind(alias.clone(), v);
                        }
                        records.push(rec);
                    }
                }
                GspProcedure::Anomalies => {
                    let res = gsp_anomalies(&view, &raw_series, &self.anomaly_cfg);
                    for row in res {
                        let mut rec = Record::new();
                        for (col, alias) in &self.yields {
                            let v = match col.as_str() {
                                "node" => Value::NodeRef(NodeId::new(row.node_id)),
                                "node_id" => {
                                    Value::Property(PropertyValue::Integer(row.node_id as i64))
                                }
                                "step_idx" => {
                                    Value::Property(PropertyValue::Integer(row.step_idx as i64))
                                }
                                "raw_value" => {
                                    Value::Property(PropertyValue::Float(row.raw_value))
                                }
                                "neighbor_mean" => {
                                    Value::Property(PropertyValue::Float(row.neighbor_mean))
                                }
                                "spectral_residual" => {
                                    Value::Property(PropertyValue::Float(row.spectral_residual))
                                }
                                "mad_z_score" => {
                                    Value::Property(PropertyValue::Float(row.mad_z_score))
                                }
                                "is_anomaly" => {
                                    Value::Property(PropertyValue::Boolean(row.is_anomaly))
                                }
                                _ => Value::Null,
                            };
                            rec.bind(alias.clone(), v);
                        }
                        records.push(rec);
                    }
                }
                GspProcedure::ConformalForecast => {
                    let res = gsp_conformal_forecast(&view, &raw_series, &self.conformal_cfg);
                    for row in res {
                        let mut rec = Record::new();
                        for (col, alias) in &self.yields {
                            let v = match col.as_str() {
                                "node" => Value::NodeRef(NodeId::new(row.node_id)),
                                "node_id" => {
                                    Value::Property(PropertyValue::Integer(row.node_id as i64))
                                }
                                "lower_q" => Value::Property(PropertyValue::Float(row.lower_q)),
                                "point_est" => {
                                    Value::Property(PropertyValue::Float(row.point_est))
                                }
                                "upper_q" => Value::Property(PropertyValue::Float(row.upper_q)),
                                "effective_alpha" => {
                                    Value::Property(PropertyValue::Float(row.effective_alpha))
                                }
                                "empirical_coverage" => {
                                    Value::Property(PropertyValue::Float(row.empirical_coverage))
                                }
                                "evaluated_steps" => Value::Property(PropertyValue::Integer(
                                    row.evaluated_steps as i64,
                                )),
                                _ => Value::Null,
                            };
                            rec.bind(alias.clone(), v);
                        }
                        records.push(rec);
                    }
                }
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
            name: "GspCall".to_string(),
            details: format!("{:?} on `{}`", self.proc_kind, self.property),
            children: Vec::new(),
        }
    }
}

//! OpenCypher `CALL algo.gsp.{filter, anomalies, conformalForecast}` operators (`NDS-03b`, #2655).

use samyama_graph_algorithms::gsp::{
    gsp_anomalies_until, gsp_conformal_forecast_until, gsp_filter_until, GspAnomalyConfig,
    GspConformalConfig, GspFilterConfig,
};

use crate::algo::{build_view_with, Progress};
use crate::graph::{GraphStore, NodeId, PropertyValue};
use crate::query::ast::{Expression, YieldItem};

use super::operator::{check_deadline, stopped_error, OperatorDescription, PhysicalOperator};
use super::record::{Record, Value};
use super::{ExecutionError, ExecutionResult};

/// The most readings (nodes times steps, gaps included) one call takes in. Every
/// node's series is held as long as the longest one, several times over.
const MAX_CELLS: usize = 20_000_000;

/// Stops building the graph view at the query deadline.
struct UntilDeadline;

impl Progress for UntilDeadline {
    fn step(&self, _done: usize, _total: usize) -> bool {
        check_deadline().is_ok()
    }
}

/// One node's readings: in order, or each with the time it was taken.
enum Series {
    Plain(Vec<f64>),
    Timed(Vec<(i64, f64)>),
}

/// Null for a value that was not measured, rather than a `NaN` no client expects.
fn number(x: f64) -> Value {
    if x.is_finite() {
        Value::Property(PropertyValue::Float(x))
    } else {
        Value::Null
    }
}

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
            ) => (Some(p.clone()), &**m),
            (Some(Expression::Literal(PropertyValue::Map(m))), None) => (None, &**m),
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

    /// A node's readings: a number, a vector, a list of numbers, or a list of
    /// `[time, value]` pairs. `Null` or anything unreadable is a gap (`NaN`).
    fn node_series(store: &GraphStore, nid: NodeId, prop: &str) -> Series {
        let as_f64 = |v: &PropertyValue| match v {
            PropertyValue::Float(f) => *f,
            PropertyValue::Integer(i) => *i as f64,
            _ => f64::NAN,
        };
        match store.node_property(nid, prop) {
            Some(PropertyValue::Vector(v)) => Series::Plain(v.iter().map(|&x| x as f64).collect()),
            Some(PropertyValue::Array(items)) => {
                let timed: Vec<(i64, f64)> = items
                    .iter()
                    .filter_map(|item| match item {
                        PropertyValue::Array(pair) if pair.len() >= 2 => {
                            let at = match &pair[0] {
                                PropertyValue::Integer(t) | PropertyValue::DateTime(t) => *t,
                                PropertyValue::Float(t) if t.is_finite() => *t as i64,
                                _ => return None,
                            };
                            Some((at, as_f64(&pair[1])))
                        }
                        PropertyValue::Vector(pair) if pair.len() >= 2 => {
                            Some((pair[0] as i64, pair[1] as f64))
                        }
                        _ => None,
                    })
                    .collect();
                if !timed.is_empty() {
                    Series::Timed(timed)
                } else {
                    Series::Plain(items.iter().map(as_f64).collect())
                }
            }
            Some(v) => Series::Plain(vec![as_f64(&v)]),
            None => Series::Plain(Vec::new()),
        }
    }

    /// Every node's readings on one shared set of steps, gaps as `NaN`. A series
    /// without times may be shorter than the others.
    ///
    /// Series that carry times share the steps of all their times, so two sensors
    /// are compared at the same moment and not at the same position in the list.
    fn aligned_series(&self, store: &GraphStore, nodes: &[u64]) -> ExecutionResult<Vec<Vec<f64>>> {
        let mut raw = Vec::with_capacity(nodes.len());
        let mut times: std::collections::BTreeSet<i64> = std::collections::BTreeSet::new();
        let mut longest_plain = 0usize;
        for (done, &nid) in nodes.iter().enumerate() {
            if done % 4_096 == 0 {
                check_deadline()?;
            }
            let series = Self::node_series(store, NodeId::new(nid), &self.property);
            match &series {
                Series::Plain(v) => longest_plain = longest_plain.max(v.len()),
                Series::Timed(v) => times.extend(v.iter().map(|&(at, _)| at)),
            }
            raw.push(series);
        }
        if !times.is_empty() && longest_plain > 0 {
            return Err(ExecutionError::RuntimeError(format!(
                "algo.gsp.*: `{}` holds [time, value] pairs on some nodes and bare values on \
                 others, so they cannot be lined up; name one kind of node with `label`",
                self.property
            )));
        }
        let steps = longest_plain.max(times.len()).max(1);
        if nodes.len().saturating_mul(steps) > MAX_CELLS {
            return Err(ExecutionError::RuntimeError(format!(
                "algo.gsp.*: {} nodes over {steps} steps is more than the {MAX_CELLS} readings one \
                 call takes; narrow it with `label` or store a shorter series",
                nodes.len()
            )));
        }
        let step_of: std::collections::HashMap<i64, usize> =
            times.into_iter().enumerate().map(|(step, at)| (at, step)).collect();
        Ok(raw
            .into_iter()
            .map(|series| match series {
                Series::Plain(v) => v,
                Series::Timed(v) => {
                    let mut row = vec![f64::NAN; steps];
                    for (at, value) in v {
                        row[step_of[&at]] = value;
                    }
                    row
                }
            })
            .collect())
    }
}

impl PhysicalOperator for GspCallOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.rows.is_none() {
            let view = build_view_with(
                store,
                self.label.as_deref(),
                self.edge_type.as_deref(),
                None,
                &UntilDeadline,
            )
            .map_err(|_| stopped_error())?;
            let raw_series = self.aligned_series(store, &view.index_to_node)?;
            let should_stop = || check_deadline().is_err();

            let mut records = Vec::new();
            match self.proc_kind {
                GspProcedure::Filter => {
                    let res =
                        gsp_filter_until(&view, &raw_series, &self.filter_cfg, &should_stop)
                            .ok_or_else(stopped_error)?;
                    for row in res {
                        let mut rec = Record::new();
                        for (col, alias) in &self.yields {
                            let v = match col.as_str() {
                                "node" => Value::NodeRef(NodeId::new(row.node_id)),
                                "node_id" => {
                                    Value::Property(PropertyValue::Integer(row.node_id as i64))
                                }
                                "raw_last" => {
                                    number(row.raw_last)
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
                    let res =
                        gsp_anomalies_until(&view, &raw_series, &self.anomaly_cfg, &should_stop)
                            .ok_or_else(stopped_error)?;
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
                                "neighbor_mean" => number(row.neighbor_mean),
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
                    let res =
                        gsp_conformal_forecast_until(&view, &raw_series, &self.conformal_cfg, &should_stop)
                            .ok_or_else(stopped_error)?;
                    for row in res {
                        let mut rec = Record::new();
                        for (col, alias) in &self.yields {
                            let v = match col.as_str() {
                                "node" => Value::NodeRef(NodeId::new(row.node_id)),
                                "node_id" => {
                                    Value::Property(PropertyValue::Integer(row.node_id as i64))
                                }
                                "lower_q" => number(row.lower_q),
                                "point_est" => number(row.point_est),
                                "upper_q" => number(row.upper_q),
                                "effective_alpha" => {
                                    Value::Property(PropertyValue::Float(row.effective_alpha))
                                }
                                "empirical_coverage" => number(row.empirical_coverage),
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

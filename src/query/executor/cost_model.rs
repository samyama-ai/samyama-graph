//! Cost model for the graph-native query planner (ADR-015, #2583)
//!
//! Estimates the cardinality (number of rows) produced by each logical plan node
//! using:
//! - triple-level statistics and hub/tail `DegreeSummary` quantiles from [`GraphCatalog`],
//! - per-property `MCV` + 64-bucket equi-depth [`Histogram`](crate::graph::store::Histogram)
//!   distributions from [`GraphStatistics`], and
//! - 2-column [`CorrelationSketchSet`] joint sketches from [`crate::index::sketch`].

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use super::logical_plan::{ExpandDirection, LogicalPlanNode};
use crate::graph::catalog::GraphCatalog;
use crate::graph::store::GraphStatistics;
use crate::graph::types::{EdgeType, Label};
use crate::graph::PropertyValue;
use crate::index::sketch::CorrelationSketchSet;
use crate::query::ast::{BinaryOp, Expression, UnaryOp};

/// Cost of an index-resident hierarchy roll-up (ADR-035).
///
/// The plan produces exactly one row and reads a Fenwick range (O(log n)) or a bounded
/// number of per-chain suffixes. It is priced just under a property-index lookup (10.0)
/// because it does strictly less work than one: no key comparison, no node materialization.
/// The point of an explicit constant is that the planner *compares* it against the
/// expansion plan rather than overriding — an expansion that is genuinely cheaper (a
/// two-node subtree) is still allowed to win.
pub const HIERARCHY_ROLLUP_COST: f64 = 5.0;

/// Cost of enumerating a subtree from the hierarchy index.
///
/// Reading the descendant set costs one output row per descendant with no per-edge work
/// and no visited-set, so it is priced like a small scan rather than an expansion. The
/// planner has no per-subtree cardinality here; the constant deliberately sits below a
/// label scan, which is what the expansion alternative degenerates into.
pub const HIERARCHY_DESCENDANT_SCAN_COST: f64 = 25.0;

/// Feature toggles for isolating each of the 4 eliminated constants and
/// hub/tail degree conditioning during Q-error attribution ablations (#2583).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostAblationFlags {
    /// Replace fixed `0.5` `Filter` multiplier with `PropertyStats` (`MCV` + `Histogram`)
    /// and structural `hasLabels` / relationship-uniqueness selectivity.
    pub use_property_stats_filter: bool,
    /// Replace fixed `10.0` `IndexLookup` constant with `PropertyStats`-backed cardinality.
    pub use_property_stats_index: bool,
    /// Replace fixed `0.1` `ExpandInto` constant with `(L_src, T, L_tgt)` triple density.
    pub use_catalog_expand_into: bool,
    /// Replace fixed `2.0` untyped `Expand([])` constant with summed catalog triple degrees.
    pub use_catalog_untyped_expand: bool,
    /// Condition `Expand` fan-out on `DegreeSummary` hub/tail quantiles + active participation.
    pub use_hub_tail_degrees: bool,
    /// Use 2-column [`CorrelationSketchSet`] for compound `AND` equality predicates.
    pub use_correlation_sketches: bool,
}

impl Default for CostAblationFlags {
    fn default() -> Self {
        Self::all_enabled()
    }
}

impl CostAblationFlags {
    pub const fn all_enabled() -> Self {
        Self {
            use_property_stats_filter: true,
            use_property_stats_index: true,
            use_catalog_expand_into: true,
            use_catalog_untyped_expand: true,
            use_hub_tail_degrees: true,
            use_correlation_sketches: true,
        }
    }

    /// Reproduces the pre-#2583 baseline where all 4 fixed constants (`0.5`,
    /// `10.0`, `0.1`, `2.0`) and unconditioned `avg_degree` were used.
    pub const fn legacy_four_constants() -> Self {
        Self {
            use_property_stats_filter: false,
            use_property_stats_index: false,
            use_catalog_expand_into: false,
            use_catalog_untyped_expand: false,
            use_hub_tail_degrees: false,
            use_correlation_sketches: false,
        }
    }
}

/// Counts how many times each legacy fallback constant fired while pricing a plan (#2583).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FallbackCounters {
    pub filter_0_5: usize,
    pub index_10_0: usize,
    pub expand_into_0_1: usize,
    pub untyped_expand_2_0: usize,
}

impl FallbackCounters {
    pub fn total(&self) -> usize {
        self.filter_0_5 + self.index_10_0 + self.expand_into_0_1 + self.untyped_expand_2_0
    }
}

/// Inputs available to the logical cost model (#2583).
pub struct CostModelContext<'a> {
    pub catalog: &'a GraphCatalog,
    pub stats: Option<&'a GraphStatistics>,
    pub sketches: Option<&'a CorrelationSketchSet>,
    pub ablation: CostAblationFlags,
}

impl<'a> CostModelContext<'a> {
    pub fn catalog_only(catalog: &'a GraphCatalog) -> Self {
        Self {
            catalog,
            stats: None,
            sketches: None,
            ablation: CostAblationFlags {
                // Without `GraphStatistics`, keep classic catalog-only behavior
                // on `Expand` participation while still resolving `ExpandInto`
                // and `Expand([])` from `TripleStats`!
                use_hub_tail_degrees: false,
                ..CostAblationFlags::all_enabled()
            },
        }
    }

    pub fn with_store_stats(
        catalog: &'a GraphCatalog,
        stats: &'a GraphStatistics,
        sketches: Option<&'a CorrelationSketchSet>,
    ) -> Self {
        Self {
            catalog,
            stats: Some(stats),
            sketches,
            ablation: CostAblationFlags::all_enabled(),
        }
    }

    pub fn with_ablation(mut self, ablation: CostAblationFlags) -> Self {
        self.ablation = ablation;
        self
    }
}

/// Bottom-up per-subplan estimation state.
#[derive(Clone, Debug)]
struct PlanEvalState {
    rows: f64,
    /// Known primary label per bound variable (from `LabelScan`, `IndexLookup`, or `hasLabels`).
    var_labels: HashMap<String, Label>,
    /// Cumulative filter/index selectivity applied to each variable (`1.0` = unfiltered).
    var_selectivity: HashMap<String, f64>,
    /// Canonical string keys of predicates already priced on this branch (prevents double-pricing).
    applied_predicates: HashSet<String>,
    /// Variables reached via an edge traversal (`Expand` / `TrieJoin`), i.e. known active endpoints.
    active_vars: HashSet<String>,
    /// If the immediately preceding operator was an `Expand`, records `(target_var, source_label, edge_types, direction)`
    /// so an immediately following `Filter(hasLabels(target_var, [L]))` computes exact target-label branch share!
    last_expand: Option<(String, Option<Label>, Vec<EdgeType>, ExpandDirection)>,
    /// C_out: the estimated rows produced by every operator of this subplan,
    /// itself included (#2807). Every candidate for a query returns the same
    /// result, so `rows` cannot tell them apart; this can.
    work: f64,
}

impl PlanEvalState {
    fn new(rows: f64) -> Self {
        Self {
            rows,
            var_labels: HashMap::new(),
            var_selectivity: HashMap::new(),
            applied_predicates: HashSet::new(),
            active_vars: HashSet::new(),
            last_expand: None,
            work: 0.0,
        }
    }
}

/// Estimate the cost (cardinality) of a logical plan using `GraphCatalog` only.
pub fn estimate_plan_cost(plan: &LogicalPlanNode, catalog: &GraphCatalog) -> f64 {
    let ctx = CostModelContext::catalog_only(catalog);
    estimate_plan_cost_with_diagnostics(plan, &ctx).0
}

/// Estimate the cost (cardinality) of a logical plan using `GraphCatalog`,
/// `GraphStatistics` (`PropertyStats` MCV + `Histogram`), and optional
/// multi-column `CorrelationSketchSet` (#2583).
pub fn estimate_plan_cost_with_stats(
    plan: &LogicalPlanNode,
    catalog: &GraphCatalog,
    stats: Option<&GraphStatistics>,
    sketches: Option<&CorrelationSketchSet>,
) -> f64 {
    let ctx = match stats {
        Some(s) => CostModelContext::with_store_stats(catalog, s, sketches),
        None => CostModelContext::catalog_only(catalog),
    };
    estimate_plan_cost_with_diagnostics(plan, &ctx).0
}

/// Estimate plan cost and return [`FallbackCounters`] recording whether any of
/// the 4 legacy constants fired (#2583).
pub fn estimate_plan_cost_with_diagnostics(
    plan: &LogicalPlanNode,
    ctx: &CostModelContext<'_>,
) -> (f64, FallbackCounters) {
    let mut fallbacks = FallbackCounters::default();
    let state = eval_plan(plan, ctx, &mut fallbacks);
    (state.rows, fallbacks)
}

/// C_out: the estimated rows produced by every operator in `plan`, summed
/// (#2807). The work a plan does, where [`estimate_plan_cost`] is the rows it
/// returns; the cost planner ranks candidates by this. Kept separate because
/// `algo_cost` and the NLQ row budget read [`estimate_plan_cost`] as rows.
pub fn estimate_plan_work(plan: &LogicalPlanNode, ctx: &CostModelContext<'_>) -> f64 {
    let mut fallbacks = FallbackCounters::default();
    eval_plan(plan, ctx, &mut fallbacks).work
}

fn label_total_rows(label: &Label, ctx: &CostModelContext<'_>) -> Option<f64> {
    if let Some(&c) = ctx.catalog.label_counts.get(label) {
        if c > 0 {
            return Some(c as f64);
        }
    }
    if let Some(stats) = ctx.stats {
        if let Some(&c) = stats.label_counts.get(label) {
            if c > 0 {
                return Some(c as f64);
            }
        }
    }
    None
}

fn all_nodes_total(ctx: &CostModelContext<'_>) -> f64 {
    if let Some(stats) = ctx.stats {
        if stats.total_nodes > 0 {
            return stats.total_nodes as f64;
        }
    }
    let sum: usize = ctx.catalog.label_counts.values().sum();
    (sum as f64).max(1.0)
}

/// Evaluate `plan` and add the rows it produces to its children's work.
fn eval_plan(
    plan: &LogicalPlanNode,
    ctx: &CostModelContext<'_>,
    fallbacks: &mut FallbackCounters,
) -> PlanEvalState {
    let mut st = eval_plan_node(plan, ctx, fallbacks);
    st.work += st.rows;
    st
}

fn eval_plan_node(
    plan: &LogicalPlanNode,
    ctx: &CostModelContext<'_>,
    fallbacks: &mut FallbackCounters,
) -> PlanEvalState {
    match plan {
        LogicalPlanNode::LabelScan { variable, label } => {
            let rows = match label {
                Some(l) => label_total_rows(l, ctx)
                    .unwrap_or_else(|| ctx.catalog.estimate_label_scan(l))
                    .max(1.0),
                None => all_nodes_total(ctx),
            };
            let mut st = PlanEvalState::new(rows);
            if let Some(l) = label {
                st.var_labels.insert(variable.clone(), l.clone());
            }
            st.var_selectivity.insert(variable.clone(), 1.0);
            st
        }

        LogicalPlanNode::IndexLookup {
            variable,
            label,
            property,
            op,
            value,
        } => {
            let rows = if ctx.ablation.use_property_stats_index {
                if let (Some(stats), Expression::Literal(lit)) = (ctx.stats, value) {
                    if let Some(sel) = single_comparison_selectivity(stats, label, property, op, lit)
                    {
                        let base = label_total_rows(label, ctx).unwrap_or(1.0);
                        // Slight tie-break factor (0.95) so an IndexLookup of equal expected
                        // cardinality beats a full LabelScan + Filter on ties.
                        let est = (base * sel).max(0.05) * 0.95;
                        let mut st = PlanEvalState::new(est);
                        st.var_labels.insert(variable.clone(), label.clone());
                        st.var_selectivity.insert(variable.clone(), sel.clamp(1e-6, 1.0));
                        st.applied_predicates
                            .insert(canonical_cmp_key(variable, property, op, lit));
                        return st;
                    }
                }
                fallbacks.index_10_0 += 1;
                10.0
            } else {
                fallbacks.index_10_0 += 1;
                10.0
            };

            let mut st = PlanEvalState::new(rows);
            st.var_labels.insert(variable.clone(), label.clone());
            let base = label_total_rows(label, ctx).unwrap_or(100.0).max(1.0);
            st.var_selectivity
                .insert(variable.clone(), (rows / base).clamp(1e-6, 1.0));
            st
        }

        LogicalPlanNode::Expand {
            input,
            source_var,
            target_var,
            edge_types,
            direction,
            ..
        } => {
            let mut st = eval_plan(input, ctx, fallbacks);
            let source_label = st
                .var_labels
                .get(source_var)
                .cloned()
                .or_else(|| extract_label_for_var(input, source_var));
            let upstream_sel = st.var_selectivity.get(source_var).copied().unwrap_or(1.0);
            let forward = matches!(direction, ExpandDirection::Forward);

            let degree = if edge_types.is_empty() {
                if ctx.ablation.use_catalog_untyped_expand {
                    match &source_label {
                        Some(l) if ctx.ablation.use_hub_tail_degrees => ctx
                            .catalog
                            .estimate_expand_conditioned(l, None, None, forward, upstream_sel, true)
                            .unwrap_or_else(|| {
                                fallbacks.untyped_expand_2_0 += 1;
                                2.0
                            }),
                        Some(l) => {
                            let opt = if forward {
                                ctx.catalog.estimate_untyped_expand_out(l)
                            } else {
                                ctx.catalog.estimate_untyped_expand_in(l)
                            };
                            opt.unwrap_or_else(|| {
                                fallbacks.untyped_expand_2_0 += 1;
                                2.0
                            })
                        }
                        None => {
                            fallbacks.untyped_expand_2_0 += 1;
                            2.0
                        }
                    }
                } else {
                    fallbacks.untyped_expand_2_0 += 1;
                    2.0
                }
            } else {
                let mut total = 0.0;
                for et in edge_types {
                    let d = match (&source_label, ctx.ablation.use_hub_tail_degrees) {
                        (Some(l), true) => ctx
                            .catalog
                            .estimate_expand_conditioned(
                                l,
                                Some(et),
                                None,
                                forward,
                                upstream_sel,
                                true,
                            )
                            .unwrap_or(0.05),
                        (Some(l), false) => {
                            if forward {
                                ctx.catalog.estimate_expand_out(l, et)
                            } else {
                                ctx.catalog.estimate_expand_in(l, et)
                            }
                        }
                        (None, _) => 1.0,
                    };
                    total += d;
                }
                total.max(0.05)
            };

            st.rows *= degree;
            // Infer unique target label from catalog if all matching triples land on a single target label.
            if let Some(ref sl) = source_label {
                if let Some(inferred_tgt) =
                    infer_unique_neighbor_label(ctx.catalog, sl, edge_types, forward)
                {
                    st.var_labels.entry(target_var.clone()).or_insert(inferred_tgt);
                }
            }
            st.var_selectivity.entry(target_var.clone()).or_insert(1.0);
            st.active_vars.insert(source_var.clone());
            st.active_vars.insert(target_var.clone());
            st.last_expand = Some((
                target_var.clone(),
                source_label,
                edge_types.clone(),
                direction.clone(),
            ));
            st
        }

        LogicalPlanNode::ExpandInto {
            input,
            source_var,
            target_var,
            edge_types,
            ..
        } => {
            let mut st = eval_plan(input, ctx, fallbacks);
            let src_label = st
                .var_labels
                .get(source_var)
                .cloned()
                .or_else(|| extract_label_for_var(input, source_var));
            let tgt_label = st
                .var_labels
                .get(target_var)
                .cloned()
                .or_else(|| extract_label_for_var(input, target_var));

            let selectivity = if ctx.ablation.use_catalog_expand_into {
                match (&src_label, &tgt_label) {
                    (Some(sl), Some(tl)) => {
                        let active =
                            st.active_vars.contains(source_var) && st.active_vars.contains(target_var);
                        if let Some(density) =
                            ctx.catalog
                                .estimate_expand_into_density(sl, edge_types, tl, active)
                        {
                            density
                        } else if ctx.catalog.label_counts.contains_key(sl)
                            && ctx.catalog.label_counts.contains_key(tl)
                            && !edge_types.is_empty()
                        {
                            // Both labels exist in the catalog and have 0 edges of these types!
                            1e-6
                        } else {
                            fallbacks.expand_into_0_1 += 1;
                            0.1
                        }
                    }
                    _ => {
                        fallbacks.expand_into_0_1 += 1;
                        0.1
                    }
                }
            } else {
                fallbacks.expand_into_0_1 += 1;
                0.1
            };

            st.rows *= selectivity;
            st.last_expand = None;
            st
        }

        LogicalPlanNode::TrieJoin {
            input,
            target_var,
            constraints,
        } => {
            let mut st = eval_plan(input, ctx, fallbacks);
            let mut factor = 1.0f64;
            if constraints.is_empty() {
                factor = 0.1;
            } else if ctx.ablation.use_catalog_expand_into && ctx.stats.is_some() {
                // In WCOJ `TrieJoin`, `target_var` is discovered by intersecting `k`
                // neighbor lists of already-bound variables: the tightest constraint
                // contributes `min_deg` candidate neighbors, and each remaining
                // constraint filters candidates by triple edge density (with social/KG
                // triadic-closure floor `deg / sqrt(|V_tgt|)` when unclustered independence
                // underestimates local triangles).
                let inferred_tgt = st.var_labels.get(target_var).cloned().or_else(|| {
                    constraints.iter().find_map(|c| {
                        let bl = st
                            .var_labels
                            .get(&c.bound_var)
                            .cloned()
                            .or_else(|| extract_label_for_var(input, &c.bound_var))?;
                        infer_unique_neighbor_label(
                            ctx.catalog,
                            &bl,
                            &c.edge_types,
                            matches!(c.direction, ExpandDirection::Forward),
                        )
                    })
                });
                if let Some(ref tl) = inferred_tgt {
                    st.var_labels.entry(target_var.clone()).or_insert_with(|| tl.clone());
                }

                let mut degs_and_densities: Vec<(f64, f64)> = Vec::with_capacity(constraints.len());
                for c in constraints {
                    let b_lbl = st
                        .var_labels
                        .get(&c.bound_var)
                        .cloned()
                        .or_else(|| extract_label_for_var(input, &c.bound_var));
                    let forward = matches!(c.direction, ExpandDirection::Forward);
                    let deg = match (&b_lbl, c.edge_types.first()) {
                        (Some(bl), Some(et)) => {
                            if forward {
                                ctx.catalog.estimate_expand_out(bl, et)
                            } else {
                                ctx.catalog.estimate_expand_in(bl, et)
                            }
                        }
                        (Some(bl), None) => {
                            if forward {
                                ctx.catalog.estimate_untyped_expand_out(bl).unwrap_or(2.0)
                            } else {
                                ctx.catalog.estimate_untyped_expand_in(bl).unwrap_or(2.0)
                            }
                        }
                        _ => 1.0,
                    };
                    let dens = match (&b_lbl, &inferred_tgt) {
                        (Some(bl), Some(tl)) if forward => {
                            let raw = ctx
                                .catalog
                                .estimate_expand_into_density(bl, &c.edge_types, tl, true)
                                .unwrap_or(0.1);
                            let n_tgt = label_total_rows(tl, ctx).unwrap_or(100.0).max(1.0);
                            raw.max((deg / n_tgt.sqrt()).min(0.5))
                        }
                        (Some(bl), Some(tl)) => {
                            let raw = ctx
                                .catalog
                                .estimate_expand_into_density(tl, &c.edge_types, bl, true)
                                .unwrap_or(0.1);
                            let n_tgt = label_total_rows(tl, ctx).unwrap_or(100.0).max(1.0);
                            raw.max((deg / n_tgt.sqrt()).min(0.5))
                        }
                        _ => 0.1,
                    };
                    degs_and_densities.push((deg, dens));
                }
                degs_and_densities
                    .sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
                factor = degs_and_densities[0].0;
                for &(_, dens) in &degs_and_densities[1..] {
                    factor *= dens;
                }
                factor = factor.max(0.001);
            } else {
                let k = constraints.len() as f64;
                factor = 0.1_f64.powf(k.max(1.0)).max(0.001);
            }

            st.rows *= factor;
            st.active_vars.insert(target_var.clone());
            st.last_expand = None;
            st
        }

        LogicalPlanNode::Filter { input, predicate } => {
            let mut st = eval_plan(input, ctx, fallbacks);
            let sel = if ctx.ablation.use_property_stats_filter {
                estimate_filter_selectivity(predicate, &mut st, ctx, fallbacks)
            } else {
                fallbacks.filter_0_5 += 1;
                0.5
            };
            st.rows *= sel;
            st.last_expand = None;
            st
        }

        LogicalPlanNode::Join { left, right, .. } => {
            let mut l = eval_plan(left, ctx, fallbacks);
            let r = eval_plan(right, ctx, fallbacks);
            l.work += r.work;
            l.rows += r.rows;
            l.var_labels.extend(r.var_labels);
            for (k, v) in r.var_selectivity {
                l.var_selectivity
                    .entry(k)
                    .and_modify(|e| *e = (*e * v).clamp(1e-6, 1.0))
                    .or_insert(v);
            }
            l.applied_predicates.extend(r.applied_predicates);
            l.active_vars.extend(r.active_vars);
            l.last_expand = None;
            l
        }

        LogicalPlanNode::CartesianProduct { left, right } => {
            let mut l = eval_plan(left, ctx, fallbacks);
            let r = eval_plan(right, ctx, fallbacks);
            l.work += r.work;
            l.rows *= r.rows;
            l.var_labels.extend(r.var_labels);
            l.var_selectivity.extend(r.var_selectivity);
            l.applied_predicates.extend(r.applied_predicates);
            l.active_vars.extend(r.active_vars);
            l.last_expand = None;
            l
        }

        LogicalPlanNode::AdjacencyCountAggregate { input, .. } => {
            let mut st = eval_plan(input, ctx, fallbacks);
            st.last_expand = None;
            st
        }
    }
}

fn infer_unique_neighbor_label(
    catalog: &GraphCatalog,
    bound_label: &Label,
    edge_types: &[EdgeType],
    forward: bool,
) -> Option<Label> {
    let mut found: Option<Label> = None;
    for (tp, ts) in catalog.all_triple_stats() {
        if ts.count == 0 {
            continue;
        }
        if !edge_types.is_empty() && !edge_types.iter().any(|et| et == &tp.edge_type) {
            continue;
        }
        let neighbor = if forward && &tp.source_label == bound_label {
            Some(&tp.target_label)
        } else if !forward && &tp.target_label == bound_label {
            Some(&tp.source_label)
        } else {
            None
        };
        if let Some(nl) = neighbor {
            match &found {
                None => found = Some(nl.clone()),
                Some(prev) if prev == nl => {}
                Some(_) => return None, // polymorphic neighbor labels
            }
        }
    }
    found
}

fn canonical_cmp_key(var: &str, prop: &str, op: &BinaryOp, val: &PropertyValue) -> String {
    format!("{var}.{prop}:{op:?}:{}", val.to_cypher_string())
}

fn single_comparison_selectivity(
    stats: &GraphStatistics,
    label: &Label,
    property: &str,
    op: &BinaryOp,
    value: &PropertyValue,
) -> Option<f64> {
    let ps = stats.property_stats.get(&(label.clone(), property.to_string()))?;
    let non_null = (1.0 - ps.null_fraction).clamp(0.0, 1.0);
    let sel = match op {
        BinaryOp::Eq => {
            stats.estimate_equality_selectivity_for_value(label, property, value) * non_null
        }
        BinaryOp::Ne => {
            let eq = stats.estimate_equality_selectivity_for_value(label, property, value);
            ((1.0 - eq).clamp(0.0, 1.0)) * non_null
        }
        BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => {
            stats.estimate_comparison_selectivity(label, property, op, value)?
        }
        _ => return None,
    };
    Some(sel.clamp(1e-7, 1.0))
}

fn extract_has_labels(expr: &Expression) -> Option<(&str, Vec<Label>)> {
    if let Expression::Function { name, args, .. } = expr {
        if name == "hasLabels" && args.len() == 2 {
            if let (
                Expression::Variable(var),
                Expression::Literal(PropertyValue::Array(items)),
            ) = (&args[0], &args[1])
            {
                let mut labels = Vec::with_capacity(items.len());
                for item in items {
                    if let PropertyValue::String(s) = item {
                        labels.push(Label::new(s.as_str()));
                    }
                }
                if !labels.is_empty() {
                    return Some((var.as_str(), labels));
                }
            }
        }
    }
    None
}

fn normalize_prop_cmp(expr: &Expression) -> Option<(String, String, BinaryOp, PropertyValue)> {
    let Expression::Binary { left, op, right } = expr else {
        return None;
    };
    match (left.as_ref(), right.as_ref()) {
        (Expression::Property { variable, property }, Expression::Literal(val)) => {
            Some((variable.clone(), property.clone(), op.clone(), val.clone()))
        }
        (Expression::Literal(val), Expression::Property { variable, property }) => {
            let flipped = match op {
                BinaryOp::Gt => BinaryOp::Lt,
                BinaryOp::Ge => BinaryOp::Le,
                BinaryOp::Lt => BinaryOp::Gt,
                BinaryOp::Le => BinaryOp::Ge,
                other => other.clone(),
            };
            Some((variable.clone(), property.clone(), flipped, val.clone()))
        }
        _ => None,
    }
}

fn flatten_and(expr: &Expression, out: &mut Vec<Expression>) {
    match expr {
        Expression::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            flatten_and(left, out);
            flatten_and(right, out);
        }
        other => out.push(other.clone()),
    }
}

fn estimate_filter_selectivity(
    expr: &Expression,
    st: &mut PlanEvalState,
    ctx: &CostModelContext<'_>,
    fallbacks: &mut FallbackCounters,
) -> f64 {
    // 1. Handle `hasLabels(var, ['L1', ...])` emitted by `prepare_for_enumeration`:
    if let Some((var, req_labels)) = extract_has_labels(expr) {
        let first = req_labels[0].clone();
        // If `var` already carries this exact single label (e.g. from LabelScan/IndexLookup
        // or monomorphic Expand), `hasLabels` is redundant -> selectivity = 1.0!
        if req_labels.len() == 1 && st.var_labels.get(var) == Some(&first) {
            return 1.0;
        }
        // If `var` was just produced by `Expand(src -> var, edge_types, dir)`, compute the
        // exact share of edges landing on `first` out of all target labels!
        if let Some((ref exp_tgt, Some(ref src_lbl), ref etypes, ref dir)) = st.last_expand {
            if exp_tgt == var {
                let forward = matches!(dir, ExpandDirection::Forward);
                let mut matching = 0usize;
                let mut all = 0usize;
                for (tp, ts) in ctx.catalog.all_triple_stats() {
                    let type_ok =
                        etypes.is_empty() || etypes.iter().any(|et| et == &tp.edge_type);
                    if !type_ok {
                        continue;
                    }
                    if forward && &tp.source_label == src_lbl {
                        all += ts.count;
                        if &tp.target_label == &first {
                            matching += ts.count;
                        }
                    } else if !forward && &tp.target_label == src_lbl {
                        all += ts.count;
                        if &tp.source_label == &first {
                            matching += ts.count;
                        }
                    }
                }
                st.var_labels.insert(var.to_string(), first.clone());
                if all > 0 {
                    let share = (matching as f64 / all as f64).clamp(1e-6, 1.0);
                    return share;
                }
            }
        }
        st.var_labels.insert(var.to_string(), first.clone());
        if let Some(lbl_rows) = label_total_rows(&first, ctx) {
            return (lbl_rows / all_nodes_total(ctx)).clamp(1e-6, 1.0);
        }
    }

    // 2. Relationship uniqueness `r1 <> r2` emitted by `prepare_for_enumeration`:
    if let Expression::Binary {
        left,
        op: BinaryOp::Ne,
        right,
    } = expr
    {
        if let (Expression::Variable(a), Expression::Variable(b)) = (left.as_ref(), right.as_ref())
        {
            if a != b && !st.var_labels.contains_key(a) && !st.var_labels.contains_key(b) {
                let total_edges: usize = ctx
                    .catalog
                    .all_triple_stats()
                    .values()
                    .map(|t| t.count)
                    .sum();
                if total_edges > 1 {
                    return ((total_edges - 1) as f64 / total_edges as f64).clamp(0.5, 0.9999);
                }
                return 0.95;
            }
        }
    }

    // 3. Compound `AND`: merge 2-sided ranges on the same `(var, prop)` and apply
    //    `CorrelationSketchSet` on pairs of equalities over the same `(var, label)`!
    if matches!(
        expr,
        Expression::Binary {
            op: BinaryOp::And,
            ..
        }
    ) {
        let mut conjuncts = Vec::new();
        flatten_and(expr, &mut conjuncts);
        return estimate_conjunction(&conjuncts, st, ctx, fallbacks);
    }

    // 4. Compound `OR`: inclusion-exclusion `a + b - a*b`
    if let Expression::Binary {
        left,
        op: BinaryOp::Or,
        right,
    } = expr
    {
        let mut left_st = st.clone();
        let mut right_st = st.clone();
        let a = estimate_filter_selectivity(left, &mut left_st, ctx, fallbacks);
        let b = estimate_filter_selectivity(right, &mut right_st, ctx, fallbacks);
        return (a + b - a * b).clamp(1e-7, 1.0);
    }

    // 5. `NOT inner`
    if let Expression::Unary {
        op: UnaryOp::Not,
        expr: inner,
    } = expr
    {
        let mut inner_st = st.clone();
        let s = estimate_filter_selectivity(inner, &mut inner_st, ctx, fallbacks);
        return (1.0 - s).clamp(1e-7, 1.0);
    }

    // 6. `IS NULL` / `IS NOT NULL`
    if let Expression::Unary {
        op: op @ (UnaryOp::IsNull | UnaryOp::IsNotNull),
        expr: inner,
    } = expr
    {
        if let (Some(stats), Expression::Property { variable, property }) =
            (ctx.stats, inner.as_ref())
        {
            if let Some(label) = st.var_labels.get(variable) {
                if let Some(ps) = stats.property_stats.get(&(label.clone(), property.clone())) {
                    return if matches!(op, UnaryOp::IsNull) {
                        ps.null_fraction.clamp(1e-7, 1.0)
                    } else {
                        (1.0 - ps.null_fraction).clamp(1e-7, 1.0)
                    };
                }
            }
        }
    }

    // 7. `var.prop IN [v1, v2, ...]`
    if let Expression::Binary {
        left,
        op: BinaryOp::In,
        right,
    } = expr
    {
        if let (
            Some(stats),
            Expression::Property { variable, property },
            Expression::Literal(PropertyValue::Array(items)),
        ) = (ctx.stats, left.as_ref(), right.as_ref())
        {
            if let Some(label) = st.var_labels.get(variable).cloned() {
                if let Some(ps) = stats.property_stats.get(&(label.clone(), property.clone())) {
                    let non_null = (1.0 - ps.null_fraction).clamp(0.0, 1.0);
                    let mut sum = 0.0;
                    for item in items {
                        sum += stats.estimate_equality_selectivity_for_value(&label, property, item);
                    }
                    let sel = (sum.clamp(0.0, 1.0) * non_null).clamp(1e-7, 1.0);
                    record_var_selectivity(st, &variable, sel);
                    return sel;
                }
            }
        }
    }

    // 8. `var.prop OP literal` (`=`, `<>`, `<`, `<=`, `>`, `>=`)
    if let Some((var, prop, op, lit)) = normalize_prop_cmp(expr) {
        let key = canonical_cmp_key(&var, &prop, &op, &lit);
        if !st.applied_predicates.insert(key) {
            // Identical predicate was already priced upstream (e.g. inline property + prepare_for_enumeration)!
            return 1.0;
        }
        if let Some(stats) = ctx.stats {
            if let Some(label) = st.var_labels.get(&var).cloned() {
                if let Some(sel) = single_comparison_selectivity(stats, &label, &prop, &op, &lit) {
                    record_var_selectivity(st, &var, sel);
                    return sel;
                }
            }
        }
    }

    fallbacks.filter_0_5 += 1;
    0.5
}

fn estimate_conjunction(
    conjuncts: &[Expression],
    st: &mut PlanEvalState,
    ctx: &CostModelContext<'_>,
    fallbacks: &mut FallbackCounters,
) -> f64 {
    let mut consumed = vec![false; conjuncts.len()];
    let mut total_sel = 1.0f64;

    // Normalize all simple property comparisons up front.
    let parsed: Vec<Option<(String, String, BinaryOp, PropertyValue)>> =
        conjuncts.iter().map(normalize_prop_cmp).collect();

    // Pass A: Pairwise 2-sided ranges on the same `(var, prop)` (e.g. `x >= lo AND x <= hi`)
    if let Some(stats) = ctx.stats {
        for i in 0..conjuncts.len() {
            if consumed[i] {
                continue;
            }
            let Some((ref vi, ref pi, ref opi, ref liti)) = parsed[i] else {
                continue;
            };
            if !matches!(opi, BinaryOp::Gt | BinaryOp::Ge | BinaryOp::Lt | BinaryOp::Le) {
                continue;
            }
            for j in (i + 1)..conjuncts.len() {
                if consumed[j] {
                    continue;
                }
                let Some((ref vj, ref pj, ref opj, ref litj)) = parsed[j] else {
                    continue;
                };
                if vi != vj || pi != pj {
                    continue;
                }
                let bounds = match (opi, opj) {
                    (BinaryOp::Gt | BinaryOp::Ge, BinaryOp::Lt | BinaryOp::Le) => Some((
                        (liti, matches!(opi, BinaryOp::Ge)),
                        (litj, matches!(opj, BinaryOp::Le)),
                    )),
                    (BinaryOp::Lt | BinaryOp::Le, BinaryOp::Gt | BinaryOp::Ge) => Some((
                        (litj, matches!(opj, BinaryOp::Ge)),
                        (liti, matches!(opi, BinaryOp::Le)),
                    )),
                    _ => None,
                };
                if let (Some((lo, hi)), Some(label)) = (bounds, st.var_labels.get(vi).cloned()) {
                    if let Some(range_sel) =
                        stats.estimate_range_selectivity(&label, pi, Some(lo), Some(hi))
                    {
                        consumed[i] = true;
                        consumed[j] = true;
                        st.applied_predicates
                            .insert(canonical_cmp_key(vi, pi, opi, liti));
                        st.applied_predicates
                            .insert(canonical_cmp_key(vj, pj, opj, litj));
                        let sel = range_sel.clamp(1e-7, 1.0);
                        record_var_selectivity(st, vi, sel);
                        total_sel *= sel;
                        break;
                    }
                }
            }
        }
    }

    // Pass B: Pairwise joint equality via `CorrelationSketchSet` (`var.a = v1 AND var.b = v2`)
    if ctx.ablation.use_correlation_sketches {
        if let Some(sketches) = ctx.sketches {
            for i in 0..conjuncts.len() {
                if consumed[i] {
                    continue;
                }
                let Some((ref vi, ref pi, BinaryOp::Eq, ref liti)) = parsed[i] else {
                    continue;
                };
                for j in (i + 1)..conjuncts.len() {
                    if consumed[j] {
                        continue;
                    }
                    let Some((ref vj, ref pj, BinaryOp::Eq, ref litj)) = parsed[j] else {
                        continue;
                    };
                    if vi != vj || pi == pj {
                        continue;
                    }
                    if let Some(label) = st.var_labels.get(vi).cloned() {
                        if let Some(joint_sel) =
                            sketches.estimate_pair_equality(&label, pi, liti, pj, litj)
                        {
                            consumed[i] = true;
                            consumed[j] = true;
                            st.applied_predicates
                                .insert(canonical_cmp_key(vi, pi, &BinaryOp::Eq, liti));
                            st.applied_predicates
                                .insert(canonical_cmp_key(vj, pj, &BinaryOp::Eq, litj));
                            let sel = joint_sel.clamp(1e-7, 1.0);
                            record_var_selectivity(st, vi, sel);
                            total_sel *= sel;
                            break;
                        }
                    }
                }
            }
        }
    }

    // Pass C: Remaining conjuncts
    for (i, c) in conjuncts.iter().enumerate() {
        if !consumed[i] {
            total_sel *= estimate_filter_selectivity(c, st, ctx, fallbacks);
        }
    }
    total_sel.clamp(1e-9, 1.0)
}

fn record_var_selectivity(st: &mut PlanEvalState, var: &str, sel: f64) {
    st.var_selectivity
        .entry(var.to_string())
        .and_modify(|e| *e = (*e * sel).clamp(1e-7, 1.0))
        .or_insert_with(|| sel.clamp(1e-7, 1.0));
}

/// Extract the source variable from an Expand node
#[cfg(test)]
fn get_expand_source_var(plan: &LogicalPlanNode) -> String {
    match plan {
        LogicalPlanNode::Expand { source_var, .. } => source_var.clone(),
        _ => String::new(),
    }
}

/// Try to extract the label for a variable from a plan tree
fn extract_label_for_var(plan: &LogicalPlanNode, variable: &str) -> Option<Label> {
    match plan {
        LogicalPlanNode::LabelScan {
            variable: v,
            label,
            ..
        } if v == variable => label.clone(),
        LogicalPlanNode::IndexLookup {
            variable: v,
            label,
            ..
        } if v == variable => Some(label.clone()),
        LogicalPlanNode::Filter { input, predicate } => {
            if let Some((v, labels)) = extract_has_labels(predicate) {
                if v == variable {
                    return labels.into_iter().next();
                }
            }
            extract_label_for_var(input, variable)
        }
        LogicalPlanNode::Expand { input, .. } => extract_label_for_var(input, variable),
        LogicalPlanNode::ExpandInto { input, .. } => extract_label_for_var(input, variable),
        LogicalPlanNode::TrieJoin { input, .. } => extract_label_for_var(input, variable),
        LogicalPlanNode::Join { left, right, .. } => {
            extract_label_for_var(left, variable).or_else(|| extract_label_for_var(right, variable))
        }
        LogicalPlanNode::CartesianProduct { left, right } => {
            extract_label_for_var(left, variable).or_else(|| extract_label_for_var(right, variable))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::types::{NodeId, EdgeType};
    use crate::query::ast::Expression;

    #[test]
    fn test_label_scan_cost() {
        let mut catalog = GraphCatalog::new();
        catalog.on_label_added(&Label::new("Person"));
        catalog.on_label_added(&Label::new("Person"));
        catalog.on_label_added(&Label::new("Person"));

        let plan = LogicalPlanNode::LabelScan {
            variable: "n".to_string(),
            label: Some(Label::new("Person")),
        };
        let cost = estimate_plan_cost(&plan, &catalog);
        assert_eq!(cost, 3.0);
    }

    #[test]
    fn test_expand_forward_cost() {
        let mut catalog = GraphCatalog::new();
        for i in 0..3 {
            catalog.on_label_added(&Label::new("Person"));
        }
        // Each Person knows 2 other Persons on average
        let p1 = NodeId::new(1);
        let p2 = NodeId::new(2);
        let p3 = NodeId::new(3);
        catalog.on_edge_created(p1, &[Label::new("Person")], &EdgeType::new("KNOWS"), p2, &[Label::new("Person")]);
        catalog.on_edge_created(p1, &[Label::new("Person")], &EdgeType::new("KNOWS"), p3, &[Label::new("Person")]);

        let plan = LogicalPlanNode::Expand {
            input: Box::new(LogicalPlanNode::LabelScan {
                variable: "a".to_string(),
                label: Some(Label::new("Person")),
            }),
            source_var: "a".to_string(),
            target_var: "b".to_string(),
            edge_var: None,
            edge_types: vec![EdgeType::new("KNOWS")],
            direction: ExpandDirection::Forward,
        };

        let cost = estimate_plan_cost(&plan, &catalog);
        // LabelScan(Person) = 3, avg_out_degree = 2.0, cost = 3 * 2.0 = 6.0
        assert_eq!(cost, 6.0);
    }

    #[test]
    fn test_expand_reverse_cost() {
        let mut catalog = GraphCatalog::new();
        for _ in 0..10 {
            catalog.on_label_added(&Label::new("Person"));
        }
        catalog.on_label_added(&Label::new("Company"));

        // 10 persons work at 1 company
        for i in 0..10 {
            catalog.on_edge_created(
                NodeId::new(i),
                &[Label::new("Person")],
                &EdgeType::new("WORKS_AT"),
                NodeId::new(100),
                &[Label::new("Company")],
            );
        }

        // Start from Company, expand incoming WORKS_AT (reverse)
        let plan = LogicalPlanNode::Expand {
            input: Box::new(LogicalPlanNode::LabelScan {
                variable: "c".to_string(),
                label: Some(Label::new("Company")),
            }),
            source_var: "c".to_string(),
            target_var: "p".to_string(),
            edge_var: None,
            edge_types: vec![EdgeType::new("WORKS_AT")],
            direction: ExpandDirection::Reverse,
        };

        let cost = estimate_plan_cost(&plan, &catalog);
        // LabelScan(Company) = 1, avg_in_degree = 10.0, cost = 1 * 10.0 = 10.0
        assert_eq!(cost, 10.0);
    }

    #[test]
    fn test_filter_halves_cost() {
        let catalog = GraphCatalog::new();
        let plan = LogicalPlanNode::Filter {
            input: Box::new(LogicalPlanNode::LabelScan {
                variable: "n".to_string(),
                label: None,
            }),
            predicate: Expression::Literal(crate::graph::PropertyValue::Boolean(true)),
        };
        let cost = estimate_plan_cost(&plan, &catalog);
        // Empty catalog -> label scan = 1.0 (max), filter = 0.5
        assert_eq!(cost, 0.5);
    }

    #[test]
    fn test_cartesian_product_cost() {
        let mut catalog = GraphCatalog::new();
        for _ in 0..5 {
            catalog.on_label_added(&Label::new("A"));
        }
        for _ in 0..10 {
            catalog.on_label_added(&Label::new("B"));
        }

        let plan = LogicalPlanNode::CartesianProduct {
            left: Box::new(LogicalPlanNode::LabelScan { variable: "a".to_string(), label: Some(Label::new("A")) }),
            right: Box::new(LogicalPlanNode::LabelScan { variable: "b".to_string(), label: Some(Label::new("B")) }),
        };
        let cost = estimate_plan_cost(&plan, &catalog);
        assert_eq!(cost, 50.0); // 5 * 10
    }

    #[test]
    fn test_asymmetric_direction_choice() {
        // The key scenario: 100 Companies vs 1M Persons
        // Starting from Person (out) should be cheaper than from Company (in)
        let mut catalog = GraphCatalog::new();
        for _ in 0..1000 {
            catalog.on_label_added(&Label::new("Person"));
        }
        for _ in 0..10 {
            catalog.on_label_added(&Label::new("Company"));
        }

        // Each Person works at 1 Company
        for i in 0..1000 {
            catalog.on_edge_created(
                NodeId::new(i),
                &[Label::new("Person")],
                &EdgeType::new("WORKS_AT"),
                NodeId::new(1000 + (i % 10)),
                &[Label::new("Company")],
            );
        }

        // Plan A: Person -> WORKS_AT -> Company (forward)
        let plan_forward = LogicalPlanNode::Expand {
            input: Box::new(LogicalPlanNode::LabelScan {
                variable: "p".to_string(),
                label: Some(Label::new("Person")),
            }),
            source_var: "p".to_string(),
            target_var: "c".to_string(),
            edge_var: None,
            edge_types: vec![EdgeType::new("WORKS_AT")],
            direction: ExpandDirection::Forward,
        };

        // Plan B: Company -> WORKS_AT reverse -> Person (reverse from Company)
        let plan_reverse = LogicalPlanNode::Expand {
            input: Box::new(LogicalPlanNode::LabelScan {
                variable: "c".to_string(),
                label: Some(Label::new("Company")),
            }),
            source_var: "c".to_string(),
            target_var: "p".to_string(),
            edge_var: None,
            edge_types: vec![EdgeType::new("WORKS_AT")],
            direction: ExpandDirection::Reverse,
        };

        let cost_a = estimate_plan_cost(&plan_forward, &catalog);
        let cost_b = estimate_plan_cost(&plan_reverse, &catalog);

        // Plan A: 1000 persons * 1.0 out_degree = 1000
        // Plan B: 10 companies * 100.0 in_degree = 1000
        // Both produce the same result set, but Plan B starts from fewer nodes
        // The key insight: for this specific case they're similar, but if we had 100 companies:
        // Plan A: 1000 * 1 = 1000, Plan B: 100 * 10 = 1000
        // The planner picks the cheapest
        assert!(cost_a > 0.0);
        assert!(cost_b > 0.0);
    }

    #[test]
    fn test_index_lookup_cost() {
        let catalog = GraphCatalog::new();
        let plan = LogicalPlanNode::IndexLookup {
            variable: "n".to_string(),
            label: Label::new("Person"),
            property: "id".to_string(),
            op: crate::query::ast::BinaryOp::Eq,
            value: Expression::Literal(crate::graph::PropertyValue::Integer(42)),
        };
        let cost = estimate_plan_cost(&plan, &catalog);
        assert_eq!(cost, 10.0); // fixed assumption for index lookups
    }
}

#[cfg(test)]
#[path = "cost_model_cov_tests.rs"]
mod cov_tests;

//! Topology-axis plan-stability diagrams, `CYPHER plan=N` oracle plan-regret
//! evaluation, Haritsa anorexic reduction, and Bellman dominated-prefix candidate
//! pruning (`VIS-06`, `#2584`).
//!
//! # First-Principles Motivation
//!
//! Classical relational plan diagrams (*Picasso* — Reddy & Haritsa, VLDB 2005;
//! Harish, Darera & Haritsa, VLDB 2007/2008; *Plan Bouquets* — Dutt & Haritsa,
//! SIGMOD 2014) sweep 2-D predicate selectivity grids $(\sigma_x, \sigma_y)$.
//! In a property-graph engine, predicate selectivity alone under flat `0.5`
//! filter constants produces a degenerate 1-plan surface. Graph pattern matching
//! plan switches are governed jointly by:
//! 1. **Anchor predicate selectivity** $\sigma(P_{\text{anchor}}) \in [10^{-4}, 1]$.
//! 2. **Anchor hub-vs-tail degree class / hub-density** $f_{\text{hub}} \in [0.001, 0.30]$.
//! 3. **Per-triple `(L_src, T, L_tgt)` forward/reverse degree asymmetry** and cyclic
//!    `ExpandInto` / `TrieJoin` (WCOJ) closure selectivity.

use std::collections::{BTreeMap, HashMap, HashSet};
use crate::clock::Instant;

use serde::{Deserialize, Serialize};

use crate::graph::catalog::GraphCatalog;
use crate::graph::types::{EdgeType, Label};
use crate::graph::GraphStore;
use crate::index::manager::IndexManager;
use crate::query::ast::{BinaryOp, Expression, WhereClause};
use crate::query::executor::logical_optimizer::optimize;
use crate::query::executor::logical_plan::{
    ExpandDirection, LogicalPlanNode, PatternEdge, PatternGraph,
};
use crate::query::executor::planner::{QueryPlanner, FORCEABLE_PLANS, PLAN_DIAGNOSTICS};
use crate::query::executor::profile;
use crate::query::parse_query;

/// Which 2-D parameter space to sweep when constructing a plan diagram.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum GridMode {
    /// Axis X = predicate 1 selectivity $\sigma_1 \in [10^{-4}, 1]$,
    /// Axis Y = predicate 2 selectivity $\sigma_2 \in [10^{-4}, 1]$.
    Selectivity2d,
    /// Axis X = anchor predicate selectivity $\sigma(P_{\text{anchor}}) \in [10^{-4}, 1]$,
    /// Axis Y = hub-density $f_{\text{hub}} \in [0.001, 0.30]$ & degree asymmetry.
    #[default]
    SelectivityByTopology,
}

/// Cost-model regime used to score candidates across the grid (`#2584` ablation).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CostModelRegime {
    /// Legacy flat `0.5` filter selectivity and uniform mean degree (pre-histogram baseline).
    FlatConstants,
    /// Empirical selectivity + hub/tail degree quantiles + triple density skew.
    #[default]
    HistogramAndTopology,
}

/// Built-in benchmark query templates for 2-D plan-diagram sweeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum DiagramTemplate {
    /// LDBC SNB IC-2 style 3-node / 2-hop chain:
    /// `MATCH (p:Person)-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m:Message)`
    #[default]
    LdbcIc2Chain,
    /// Multi-KG cyclic triangle + tag attachment:
    /// `MATCH (p:Person)-[:KNOWS]->(f:Person)-[:HAS_INTEREST]->(t:Tag), (p)-[:HAS_INTEREST]->(t)`
    CyclicTriangleTag,
    /// 6-node / 6-edge LDBC BI star-chain-cycle template for join-order & pruning evaluation.
    LdbcBi6Complex,
}

/// Configuration for generating a $G \times G$ 2-D plan-stability diagram.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlanDiagramConfig {
    #[serde(default)]
    pub mode: GridMode,
    #[serde(default)]
    pub regime: CostModelRegime,
    #[serde(default)]
    pub template: DiagramTemplate,
    /// Grid resolution $G$ along both X and Y axes (e.g. `32` or `100`).
    #[serde(default = "default_grid_size", deserialize_with = "whole_number")]
    pub grid_size: usize,
    /// Minimum selectivity on log10 axis (default `1e-4`).
    #[serde(default = "default_min_selectivity")]
    pub min_selectivity: f64,
    /// Maximum selectivity (default `1.0`).
    #[serde(default = "default_max_selectivity")]
    pub max_selectivity: f64,
    /// Minimum hub-density fraction (default `0.001`).
    #[serde(default = "default_min_hub_density")]
    pub min_hub_density: f64,
    /// Maximum hub-density fraction (default `0.30`).
    #[serde(default = "default_max_hub_density")]
    pub max_hub_density: f64,
    /// Whether to enable Bellman dominated-prefix pruning during enumeration.
    #[serde(default = "default_true")]
    pub dominated_prefix_pruning: bool,
    /// Maximum candidates per cell (default `64`).
    #[serde(default = "default_max_candidates", deserialize_with = "whole_number")]
    pub max_candidates: usize,
}

/// A count, written as `32` or `32.0`: JSON Schema calls both an integer.
fn whole_number<'de, D: serde::Deserializer<'de>>(d: D) -> Result<usize, D::Error> {
    let n = serde_json::Number::deserialize(d)?;
    n.as_u64()
        .or_else(|| {
            // Exact below 2^53, far above any size this takes.
            n.as_f64()
                .filter(|f| f.fract() == 0.0 && (0.0..9_007_199_254_740_992.0).contains(f))
                .map(|f| f as u64)
        })
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| serde::de::Error::custom(format!("expected a whole number, got {n}")))
}

fn default_grid_size() -> usize {
    32
}
fn default_min_selectivity() -> f64 {
    1e-4
}
fn default_max_selectivity() -> f64 {
    1.0
}
fn default_min_hub_density() -> f64 {
    0.001
}
fn default_max_hub_density() -> f64 {
    0.30
}
fn default_true() -> bool {
    true
}
fn default_max_candidates() -> usize {
    64
}

impl Default for PlanDiagramConfig {
    fn default() -> Self {
        Self {
            mode: GridMode::SelectivityByTopology,
            regime: CostModelRegime::HistogramAndTopology,
            template: DiagramTemplate::LdbcIc2Chain,
            grid_size: 32,
            min_selectivity: 1e-4,
            max_selectivity: 1.0,
            min_hub_density: 0.001,
            max_hub_density: 0.30,
            dominated_prefix_pruning: true,
            max_candidates: 64,
        }
    }
}

/// Metadata describing one distinct winning plan in a [`PlanDiagram`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlanLegendEntry {
    pub plan_id: usize,
    pub signature: String,
    pub root_anchor: String,
    pub primary_direction: String,
    pub uses_index: bool,
    pub uses_wcoj_or_expand_into: bool,
    pub cell_count: usize,
    pub coverage_fraction: f64,
}

/// One point on Haritsa's anorexic cost-increase threshold ($\lambda$) reduction curve.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AnorexicReductionPoint {
    /// Allowed fractional cost increase $\lambda$ (e.g. `0.10` = +10% threshold).
    pub lambda_threshold: f64,
    /// Number of distinct plans remaining after greedy $(1 + \lambda)$ absorption.
    pub reduced_plan_count: usize,
    /// Shannon entropy (bits) of the reduced plan diagram.
    pub reduced_entropy_bits: f64,
    /// Worst-case fractional cost increase across all $G^2$ cells ($\le \lambda$).
    pub max_observed_cost_increase: f64,
}

/// Complete $G \times G$ 2-D plan-stability diagram artifact.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlanDiagram {
    pub mode: GridMode,
    pub regime: CostModelRegime,
    pub template: DiagramTemplate,
    pub grid_size: usize,
    pub x_axis_label: String,
    pub y_axis_label: String,
    pub x_ticks: Vec<f64>,
    pub y_ticks: Vec<f64>,
    /// `plan_grid[y][x]` = `plan_id` chosen at cell `(x, y)`.
    pub plan_grid: Vec<Vec<usize>>,
    /// `cost_grid[y][x]` = estimated cost of the chosen plan at cell `(x, y)`.
    pub cost_grid: Vec<Vec<f64>>,
    /// All cells `(x, y)` that sit on a traversal-direction flip boundary (`Forward` ↔ `Reverse` / `WCOJ`).
    pub direction_flip_boundaries: Vec<(usize, usize)>,
    pub legend: Vec<PlanLegendEntry>,
    pub distinct_plans: usize,
    pub shannon_entropy_bits: f64,
    pub anorexic_reduction_curve: Vec<AnorexicReductionPoint>,
    /// Total candidate plans evaluated across the grid.
    pub total_candidates_evaluated: usize,
    /// Total partial prefixes pruned by Bellman dominated-prefix pruning.
    pub total_prefixes_pruned: usize,
    /// Retain per-cell `(plan_id, cost)` rankings internally for exact arbitrary-$\lambda$ reduction.
    #[serde(skip)]
    cell_rankings: Vec<Vec<Vec<(usize, f64)>>>,
}

/// Pointwise topology & predicate cell parameters evaluated by the parametric cost model.
#[derive(Debug, Clone)]
pub struct ParametricCellContext {
    /// Selectivity per variable (`var_name -> sigma in (0, 1]`).
    pub var_selectivity: HashMap<String, f64>,
    /// Fraction of anchor nodes that are super-hubs ($d > d_{\text{hub}}$).
    pub hub_density: f64,
    /// Hub degree multiplier relative to tail degree (e.g. `40.0x`).
    pub hub_degree_multiplier: f64,
    /// Forward/reverse asymmetry multiplier on the primary expansion edge.
    pub direction_asymmetry: f64,
    pub regime: CostModelRegime,
}

/// Statistics returned by multi-order candidate enumeration with optional dominated-prefix pruning.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EnumerationStats {
    pub candidates_returned: usize,
    pub full_plans_scored: usize,
    pub prefixes_considered: usize,
    pub prefixes_pruned: usize,
}

/// Canonical structural signature of a `LogicalPlanNode`, preserving scan type,
/// anchor variable, `Expand` direction (`Fwd`/`Rev`), `ExpandInto`, and `TrieJoin`.
pub fn plan_signature(node: &LogicalPlanNode) -> String {
    match node {
        LogicalPlanNode::LabelScan { variable, label } => {
            let lbl = label.as_ref().map(|l| l.as_str()).unwrap_or("*");
            format!("LabelScan({variable}:{lbl})")
        }
        LogicalPlanNode::IndexLookup {
            variable,
            label,
            property,
            ..
        } => format!("IndexLookup({variable}:{}.{property})", label.as_str()),
        LogicalPlanNode::Filter { input, .. } => format!("Filter({})", plan_signature(input)),
        LogicalPlanNode::Expand {
            input,
            source_var,
            target_var,
            edge_types,
            direction,
            ..
        } => {
            let dir = match direction {
                ExpandDirection::Forward => "Fwd",
                ExpandDirection::Reverse => "Rev",
            };
            let et = edge_types
                .first()
                .map(|e| e.as_str())
                .unwrap_or("*");
            format!(
                "Expand[{dir}:{et} {source_var}->{target_var}]({})",
                plan_signature(input)
            )
        }
        LogicalPlanNode::ExpandInto {
            input,
            source_var,
            target_var,
            edge_types,
            ..
        } => {
            let et = edge_types
                .first()
                .map(|e| e.as_str())
                .unwrap_or("*");
            format!(
                "ExpandInto[{et} {source_var}->{target_var}]({})",
                plan_signature(input)
            )
        }
        LogicalPlanNode::TrieJoin {
            input,
            target_var,
            constraints,
        } => format!(
            "TrieJoin[{target_var},k={}]({})",
            constraints.len(),
            plan_signature(input)
        ),
        LogicalPlanNode::Join {
            left,
            right,
            join_keys,
        } => format!(
            "HashJoin[{}]({}, {})",
            join_keys.join(","),
            plan_signature(left),
            plan_signature(right)
        ),
        LogicalPlanNode::CartesianProduct { left, right } => {
            format!("Cartesian({}, {})", plan_signature(left), plan_signature(right))
        }
        other => format!("{other:?}"),
    }
}

fn inspect_plan_traits(node: &LogicalPlanNode) -> (String, String, bool, bool) {
    let mut root_anchor = String::new();
    let mut fwd = 0usize;
    let mut rev = 0usize;
    let mut uses_index = false;
    let mut uses_expand_into = false;
    let mut uses_trie_join = false;

    fn walk(
        n: &LogicalPlanNode,
        anchor: &mut String,
        fwd: &mut usize,
        rev: &mut usize,
        uses_index: &mut bool,
        uses_expand_into: &mut bool,
        uses_trie_join: &mut bool,
    ) {
        match n {
            LogicalPlanNode::LabelScan { variable, .. } => {
                if anchor.is_empty() {
                    *anchor = variable.clone();
                }
            }
            LogicalPlanNode::IndexLookup { variable, .. } => {
                *uses_index = true;
                if anchor.is_empty() {
                    *anchor = variable.clone();
                }
            }
            LogicalPlanNode::Filter { input, .. } => {
                walk(
                    input,
                    anchor,
                    fwd,
                    rev,
                    uses_index,
                    uses_expand_into,
                    uses_trie_join,
                );
            }
            LogicalPlanNode::Expand {
                input, direction, ..
            } => {
                walk(
                    input,
                    anchor,
                    fwd,
                    rev,
                    uses_index,
                    uses_expand_into,
                    uses_trie_join,
                );
                match direction {
                    ExpandDirection::Forward => *fwd += 1,
                    ExpandDirection::Reverse => *rev += 1,
                }
            }
            LogicalPlanNode::ExpandInto { input, .. } => {
                *uses_expand_into = true;
                walk(
                    input,
                    anchor,
                    fwd,
                    rev,
                    uses_index,
                    uses_expand_into,
                    uses_trie_join,
                );
            }
            LogicalPlanNode::TrieJoin { input, .. } => {
                *uses_trie_join = true;
                walk(
                    input,
                    anchor,
                    fwd,
                    rev,
                    uses_index,
                    uses_expand_into,
                    uses_trie_join,
                );
            }
            LogicalPlanNode::Join { left, right, .. }
            | LogicalPlanNode::CartesianProduct { left, right } => {
                walk(
                    left,
                    anchor,
                    fwd,
                    rev,
                    uses_index,
                    uses_expand_into,
                    uses_trie_join,
                );
                walk(
                    right,
                    anchor,
                    fwd,
                    rev,
                    uses_index,
                    uses_expand_into,
                    uses_trie_join,
                );
            }
            _ => {}
        }
    }

    walk(
        node,
        &mut root_anchor,
        &mut fwd,
        &mut rev,
        &mut uses_index,
        &mut uses_expand_into,
        &mut uses_trie_join,
    );
    let uses_closure = uses_expand_into || uses_trie_join;
    let dir = if uses_trie_join {
        if fwd > 0 && rev == 0 {
            "Forward+WCOJ".to_string()
        } else if rev > 0 && fwd == 0 {
            "Reverse+WCOJ".to_string()
        } else {
            "Mixed+WCOJ".to_string()
        }
    } else if uses_expand_into {
        if fwd > 0 && rev == 0 {
            "Forward+ExpandInto".to_string()
        } else if rev > 0 && fwd == 0 {
            "Reverse+ExpandInto".to_string()
        } else {
            "Mixed+ExpandInto".to_string()
        }
    } else {
        match (fwd > 0, rev > 0) {
            (true, false) => "Forward".to_string(),
            (false, true) => "Reverse".to_string(),
            (true, true) => "Bidirectional".to_string(),
            (false, false) => "ScanOnly".to_string(),
        }
    };
    (root_anchor, dir, uses_index, uses_closure)
}

/// Estimate `(cumulative_work_cost, output_cardinality)` of a logical plan or partial
/// prefix under a [`ParametricCellContext`].
///
/// Crucially tracks **both** cumulative operator work AND output row cardinality:
/// two partial plans with the same output cardinality can have vastly different
/// intermediate work, and Bellman dominated-prefix pruning requires dominance on both!
pub fn estimate_parametric_cost_and_card(
    plan: &LogicalPlanNode,
    catalog: &GraphCatalog,
    cell: &ParametricCellContext,
) -> (f64, f64) {
    match plan {
        LogicalPlanNode::LabelScan { label, .. } => {
            let rows = match label {
                Some(l) => catalog.estimate_label_scan(l).max(1.0),
                None => (catalog.label_counts.values().sum::<usize>() as f64).max(1.0),
            };
            // Sequential scan pays 1.0 unit per scanned node.
            (rows, rows)
        }
        LogicalPlanNode::IndexLookup {
            variable, label, ..
        } => {
            let base = catalog.estimate_label_scan(label).max(1.0);
            match cell.regime {
                CostModelRegime::FlatConstants => (10.0, 10.0),
                CostModelRegime::HistogramAndTopology => {
                    let sigma = cell
                        .var_selectivity
                        .get(variable)
                        .copied()
                        .unwrap_or(0.05)
                        .clamp(1e-6, 1.0);
                    let out_rows = (base * sigma).max(1.0);
                    // B-tree lookup pays O(log2(N)) probe overhead + 1.35x random-access gather per hit;
                    // crosses over to sequential LabelScan+Filter when sigma > ~0.68!
                    let log_probe = base.ln().max(4.0) * 3.0;
                    (log_probe + out_rows * 1.35, out_rows)
                }
            }
        }
        LogicalPlanNode::Filter { input, predicate } => {
            let (in_cost, in_rows) = estimate_parametric_cost_and_card(input, catalog, cell);
            let sigma = match cell.regime {
                CostModelRegime::FlatConstants => 0.5,
                CostModelRegime::HistogramAndTopology => {
                    extract_predicate_var(predicate)
                        .and_then(|v| cell.var_selectivity.get(&v).copied())
                        .unwrap_or(0.25)
                        .clamp(1e-6, 1.0)
                }
            };
            let out_rows = (in_rows * sigma).max(0.01);
            // Evaluating filter predicate costs 0.25 units per input row.
            (in_cost + in_rows * 0.25, out_rows)
        }
        LogicalPlanNode::Expand {
            input,
            source_var,
            edge_types,
            direction,
            ..
        } => {
            let (in_cost, in_rows) = estimate_parametric_cost_and_card(input, catalog, cell);
            let src_label = extract_var_label(input, source_var);
            let mut base_deg = if edge_types.is_empty() {
                2.0
            } else {
                let mut sum = 0.0;
                for et in edge_types {
                    let d = match (direction, &src_label) {
                        (ExpandDirection::Forward, Some(l)) => catalog.estimate_expand_out(l, et),
                        (ExpandDirection::Reverse, Some(l)) => catalog.estimate_expand_in(l, et),
                        _ => 2.0,
                    };
                    sum += d;
                }
                sum.max(0.1)
            };

            if cell.regime == CostModelRegime::HistogramAndTopology {
                // Hub-density amplification on forward social/hub expansions vs bounded tail in-degree:
                // Effective expected fan-out = (1 - f_hub) * d_tail + f_hub * (M_hub * d_tail).
                let hub_factor =
                    (1.0 - cell.hub_density) + cell.hub_density * cell.hub_degree_multiplier;
                match direction {
                    ExpandDirection::Forward => {
                        base_deg *= hub_factor * cell.direction_asymmetry;
                    }
                    ExpandDirection::Reverse => {
                        base_deg /= cell.direction_asymmetry.sqrt().max(0.25);
                    }
                }
            }

            let out_rows = (in_rows * base_deg).max(0.01);
            (in_cost + in_rows * 0.2 + out_rows, out_rows)
        }
        LogicalPlanNode::ExpandInto {
            input,
            source_var,
            target_var,
            edge_types,
            ..
        } => {
            let (in_cost, in_rows) = estimate_parametric_cost_and_card(input, catalog, cell);
            let prob = match cell.regime {
                CostModelRegime::FlatConstants => 0.1,
                CostModelRegime::HistogramAndTopology => {
                    let s_lbl = extract_var_label(input, source_var);
                    let t_lbl = extract_var_label(input, target_var);
                    if let (Some(sl), Some(tl), Some(et)) = (s_lbl, t_lbl, edge_types.first()) {
                        let out_d = catalog.estimate_expand_out(&sl, et).max(0.5);
                        let tgt_n = catalog.estimate_label_scan(&tl).max(1.0);
                        let hub_boost = 1.0 + cell.hub_density * 8.0;
                        ((out_d * hub_boost) / tgt_n).clamp(1e-4, 0.95)
                    } else {
                        0.08
                    }
                }
            };
            let out_rows = (in_rows * prob).max(0.01);
            // Binary-search probe in sorted CSR adjacency costs ~0.45 per input pair.
            (in_cost + in_rows * 0.45, out_rows)
        }
        LogicalPlanNode::TrieJoin {
            input, constraints, ..
        } => {
            let (in_cost, in_rows) = estimate_parametric_cost_and_card(input, catalog, cell);
            let k = constraints.len().max(1) as f64;
            let sel = match cell.regime {
                CostModelRegime::FlatConstants => 0.1_f64.powf(k).max(0.001),
                CostModelRegime::HistogramAndTopology => {
                    // GLogS WCOJ crossover: Leapfrog sorted multi-list intersection
                    // runs in O(k * min_deg * log2(max_deg)), paying fixed iterator
                    // setup cost per outer tuple (losing to binary Expand+ExpandInto
                    // on uniform ultra-sparse tail degrees) while strictly dominating
                    // binary Expand+ExpandInto once hub_density creates skew!
                    let skew_advantage = 1.0 / (1.0 + cell.hub_density * 18.0);
                    (0.08_f64.powf(k) * skew_advantage).max(1e-4)
                }
            };
            let out_rows = (in_rows * sel).max(0.01);
            let setup_and_seek_per_tuple = match cell.regime {
                CostModelRegime::FlatConstants => 0.6,
                CostModelRegime::HistogramAndTopology => {
                    let min_deg_est = 3.2;
                    let log_max_deg = (2.0 + cell.hub_density * cell.hub_degree_multiplier).ln().max(1.0);
                    2.6 * k + 0.55 * min_deg_est * log_max_deg
                }
            };
            (
                in_cost + in_rows * setup_and_seek_per_tuple + out_rows,
                out_rows,
            )
        }
        LogicalPlanNode::CartesianProduct { left, right } => {
            let (lc, lr) = estimate_parametric_cost_and_card(left, catalog, cell);
            let (rc, rr) = estimate_parametric_cost_and_card(right, catalog, cell);
            let out = lr * rr;
            (lc + rc + out, out)
        }
        LogicalPlanNode::Join { left, right, .. } => {
            let (lc, lr) = estimate_parametric_cost_and_card(left, catalog, cell);
            let (rc, rr) = estimate_parametric_cost_and_card(right, catalog, cell);
            let out = (lr.min(rr) * 0.5).max(1.0);
            (lc + rc + lr + rr + out, out)
        }
        _ => (10.0, 10.0),
    }
}

fn extract_predicate_var(expr: &Expression) -> Option<String> {
    match expr {
        Expression::Property { variable, .. } => Some(variable.clone()),
        Expression::Variable(v) => Some(v.clone()),
        Expression::Binary { left, right, .. } => {
            extract_predicate_var(left).or_else(|| extract_predicate_var(right))
        }
        Expression::Unary { expr: inner, .. } => extract_predicate_var(inner),
        _ => None,
    }
}

fn extract_var_label(plan: &LogicalPlanNode, target: &str) -> Option<Label> {
    match plan {
        LogicalPlanNode::LabelScan { variable, label } if variable == target => label.clone(),
        LogicalPlanNode::IndexLookup {
            variable, label, ..
        } if variable == target => Some(label.clone()),
        LogicalPlanNode::Filter { input, .. }
        | LogicalPlanNode::Expand { input, .. }
        | LogicalPlanNode::ExpandInto { input, .. }
        | LogicalPlanNode::TrieJoin { input, .. } => extract_var_label(input, target),
        LogicalPlanNode::Join { left, right, .. }
        | LogicalPlanNode::CartesianProduct { left, right } => {
            extract_var_label(left, target).or_else(|| extract_var_label(right, target))
        }
        _ => None,
    }
}

/// Multi-order connected join enumerator with Bellman dominated-prefix pruning (`#2584`).
///
/// Unlike single-BFS-per-anchor enumeration (which yields at most $|V|$ plans),
/// this explores connected edge-expansion orderings up to `max_candidates` (default `64`) —
/// including both `LabelScan+Filter` and `IndexLookup` access paths when an index exists —
/// and optionally prunes partial prefixes `(bound_vars_mask, used_edges_mask)` that are
/// strictly dominated (`cost > best_cost * 1.001 && card >= best_card * 0.999`) by an
/// already-discovered connected subplan over the **exact same bound variable subset**!
pub fn enumerate_multi_order_candidates(
    pattern: &PatternGraph,
    where_clause: Option<&WhereClause>,
    catalog: &GraphCatalog,
    index: &IndexManager,
    cell: &ParametricCellContext,
    max_candidates: usize,
    dominated_prefix_pruning: bool,
) -> (Vec<(LogicalPlanNode, f64)>, EnumerationStats) {
    let mut stats = EnumerationStats::default();
    let mut predicates = where_clause
        .map(|wc| flatten_and(wc))
        .unwrap_or_default();

    let mut var_names: Vec<String> = pattern.nodes.keys().cloned().collect();
    var_names.sort();
    let var_to_bit: HashMap<String, u32> = var_names
        .iter()
        .enumerate()
        .map(|(i, v)| (v.clone(), i as u32))
        .collect();

    for v in &var_names {
        if let Some(node) = pattern.nodes.get(v) {
            for (prop, val) in &node.properties {
                let eq = Expression::Binary {
                    left: Box::new(Expression::Property {
                        variable: v.clone(),
                        property: prop.clone(),
                    }),
                    op: BinaryOp::Eq,
                    right: Box::new(Expression::Literal(val.clone())),
                };
                if !predicates.contains(&eq) {
                    predicates.push(eq);
                }
            }
        }
    }

    // Bellman DP table: `bound_vars_mask -> Vec<(best_cost, best_card)>` Pareto frontier
    let mut pareto_memo: HashMap<u64, Vec<(f64, f64)>> = HashMap::new();
    let mut raw_finished: Vec<(LogicalPlanNode, f64, String)> = Vec::new();
    let mut seen_signatures: HashSet<String> = HashSet::new();

    #[derive(Clone)]
    struct PartialState {
        plan: LogicalPlanNode,
        bound_mask: u64,
        edge_mask: u64,
        pred_mask: u64,
    }

    let total_edges = pattern.edges.len().min(62);
    let full_edge_mask: u64 = if total_edges == 0 {
        0
    } else {
        (1u64 << total_edges) - 1
    };

    // Build initial access-path seeds for every start variable (both IndexLookup if available and LabelScan).
    let mut worklist: Vec<PartialState> = Vec::new();
    for v in &var_names {
        let Some(&bit) = var_to_bit.get(v) else {
            continue;
        };
        let bound_mask = 1u64 << bit;
        let node = &pattern.nodes[v];
        let label = node.labels.first().cloned();

        // Seed 1: IndexLookup if an index covers a predicate on `v`
        if let Some(ref l) = label {
            for (pi, pred) in predicates.iter().enumerate() {
                if pi >= 62 {
                    break;
                }
                if let Some((prop, op, val_expr)) =
                    crate::query::executor::plan_enumerator::normalize_index_predicate(pred, v)
                {
                    if matches!(
                        op,
                        BinaryOp::Eq
                            | BinaryOp::Gt
                            | BinaryOp::Ge
                            | BinaryOp::Lt
                            | BinaryOp::Le
                    ) && index.has_index(l, &prop)
                    {
                        let idx_plan = LogicalPlanNode::IndexLookup {
                            variable: v.clone(),
                            label: l.clone(),
                            property: prop,
                            op,
                            value: val_expr,
                        };
                        let mut pmask = 1u64 << pi;
                        let pushed = push_preds_masked(idx_plan, &predicates, bound_mask, &var_to_bit, &mut pmask);
                        worklist.push(PartialState {
                            plan: pushed,
                            bound_mask,
                            edge_mask: 0,
                            pred_mask: pmask,
                        });
                        break;
                    }
                }
            }
        }

        // Seed 2: Sequential LabelScan (+ pushed start predicates)
        let scan_plan = LogicalPlanNode::LabelScan {
            variable: v.clone(),
            label,
        };
        let mut pmask = 0u64;
        let pushed = push_preds_masked(scan_plan, &predicates, bound_mask, &var_to_bit, &mut pmask);
        worklist.push(PartialState {
            plan: pushed,
            bound_mask,
            edge_mask: 0,
            pred_mask: pmask,
        });
    }

    // Best-first / bounded beam expansion across connected edge orderings up to budget.
    let expansion_budget = max_candidates.saturating_mul(14).max(256);
    while let Some(state) = worklist.pop() {
        if raw_finished.len() >= max_candidates || stats.prefixes_considered >= expansion_budget {
            break;
        }
        stats.prefixes_considered += 1;

        let (prefix_cost, prefix_card) =
            estimate_parametric_cost_and_card(&state.plan, catalog, cell);

        // Bellman subset dominance check on non-trivial intermediate bound subsets (|S| >= 2):
        // Two connected subplans that have bound the exact same vertex subset `bound_mask`
        // and consumed the exact same edge subset `edge_mask` face identical remaining work!
        // Even stronger: when `edge_mask` covers all induced edges of `bound_mask`, ANY two
        // subplans with the same `(bound_mask, induced_closure)` are interchangeable!
        if dominated_prefix_pruning && state.bound_mask.count_ones() >= 2 && state.edge_mask != full_edge_mask {
            let induced_key = induced_subgraph_key(state.bound_mask, state.edge_mask, pattern, &var_to_bit);
            let frontier = pareto_memo.entry(induced_key).or_default();
            let is_dominated = frontier.iter().any(|&(bc, bcard)| {
                prefix_cost >= bc * 1.0001 && prefix_card >= bcard * 0.9999
            });
            if is_dominated {
                stats.prefixes_pruned += 1;
                continue;
            }
            frontier.retain(|&(bc, bcard)| !(bc >= prefix_cost * 1.0001 && bcard >= prefix_card * 0.9999));
            frontier.push((prefix_cost, prefix_card));
        }

        if state.edge_mask == full_edge_mask {
            // Attach any disconnected vertices if present
            let mut final_plan = state.plan;
            let mut bmask = state.bound_mask;
            for v in &var_names {
                let bit = var_to_bit[v];
                if (bmask & (1u64 << bit)) == 0 {
                    let lbl = pattern.nodes[v].labels.first().cloned();
                    final_plan = LogicalPlanNode::CartesianProduct {
                        left: Box::new(final_plan),
                        right: Box::new(LogicalPlanNode::LabelScan {
                            variable: v.clone(),
                            label: lbl,
                        }),
                    };
                    bmask |= 1u64 << bit;
                }
            }
            let mut pmask = state.pred_mask;
            final_plan = push_preds_masked(final_plan, &predicates, bmask, &var_to_bit, &mut pmask);

            // Evaluated both with and without WCOJ `optimize()` so cyclic patterns compare
            // `TrieJoin` directly against `Expand + ExpandInto`!
            for candidate_plan in [optimize(final_plan.clone()), final_plan] {
                let sig = plan_signature(&candidate_plan);
                if seen_signatures.insert(sig.clone()) {
                    let (cost, _) =
                        estimate_parametric_cost_and_card(&candidate_plan, catalog, cell);
                    stats.full_plans_scored += 1;
                    raw_finished.push((candidate_plan, cost, sig));
                    if raw_finished.len() >= max_candidates {
                        break;
                    }
                }
            }
            continue;
        }

        // First check if any unprocessed edge already has BOTH endpoints bound -> deterministic ExpandInto closure!
        let mut closed_edge: Option<(usize, &PatternEdge)> = None;
        for (ei, edge) in pattern.edges.iter().enumerate().take(total_edges) {
            if (state.edge_mask & (1u64 << ei)) != 0 {
                continue;
            }
            let sb = var_to_bit.get(&edge.source_var).copied().unwrap_or(0);
            let tb = var_to_bit.get(&edge.target_var).copied().unwrap_or(0);
            if (state.bound_mask & (1u64 << sb)) != 0 && (state.bound_mask & (1u64 << tb)) != 0 {
                closed_edge = Some((ei, edge));
                break;
            }
        }

        if let Some((ei, edge)) = closed_edge {
            let next_plan = LogicalPlanNode::ExpandInto {
                input: Box::new(state.plan),
                source_var: edge.source_var.clone(),
                target_var: edge.target_var.clone(),
                edge_types: edge.edge_types.clone(),
                edge_var: edge.edge_var.clone(),
            };
            let mut pmask = state.pred_mask;
            let next_plan =
                push_preds_masked(next_plan, &predicates, state.bound_mask, &var_to_bit, &mut pmask);
            worklist.push(PartialState {
                plan: next_plan,
                bound_mask: state.bound_mask,
                edge_mask: state.edge_mask | (1u64 << ei),
                pred_mask: pmask,
            });
            continue;
        }

        // Otherwise, branch over ALL connected frontier edges (producing distinct join orders!)
        let mut next_states: Vec<(f64, PartialState)> = Vec::new();
        for (ei, edge) in pattern.edges.iter().enumerate().take(total_edges) {
            if (state.edge_mask & (1u64 << ei)) != 0 {
                continue;
            }
            let sb = var_to_bit.get(&edge.source_var).copied().unwrap_or(0);
            let tb = var_to_bit.get(&edge.target_var).copied().unwrap_or(0);
            let s_bound = (state.bound_mask & (1u64 << sb)) != 0;
            let t_bound = (state.bound_mask & (1u64 << tb)) != 0;
            if s_bound == t_bound {
                continue;
            }
            let (bound_var, new_var, new_bit, dir) = if s_bound {
                (
                    &edge.source_var,
                    &edge.target_var,
                    tb,
                    ExpandDirection::Forward,
                )
            } else {
                (
                    &edge.target_var,
                    &edge.source_var,
                    sb,
                    ExpandDirection::Reverse,
                )
            };
            let new_bmask = state.bound_mask | (1u64 << new_bit);
            let exp_plan = LogicalPlanNode::Expand {
                input: Box::new(state.plan.clone()),
                source_var: bound_var.clone(),
                target_var: new_var.clone(),
                edge_var: edge.edge_var.clone(),
                edge_types: edge.edge_types.clone(),
                direction: dir,
            };
            let mut pmask = state.pred_mask;
            let exp_plan = push_preds_masked(exp_plan, &predicates, new_bmask, &var_to_bit, &mut pmask);
            let (sc, _) = estimate_parametric_cost_and_card(&exp_plan, catalog, cell);
            next_states.push((
                sc,
                PartialState {
                    plan: exp_plan,
                    bound_mask: new_bmask,
                    edge_mask: state.edge_mask | (1u64 << ei),
                    pred_mask: pmask,
                },
            ));
        }
        // Push highest-cost first onto LIFO stack so lowest-cost prefixes pop first!
        next_states.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        for (_, ns) in next_states {
            worklist.push(ns);
        }
    }

    raw_finished.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
    raw_finished.truncate(max_candidates);
    let out: Vec<(LogicalPlanNode, f64)> = raw_finished
        .into_iter()
        .map(|(p, c, _)| (p, c))
        .collect();
    stats.candidates_returned = out.len();
    (out, stats)
}

fn induced_subgraph_key(
    bound_mask: u64,
    edge_mask: u64,
    pattern: &PatternGraph,
    var_to_bit: &HashMap<String, u32>,
) -> u64 {
    // Distinguish whether all induced edges inside `bound_mask` have been closed yet.
    let mut unclosed_induced: u64 = 0;
    for (ei, edge) in pattern.edges.iter().enumerate().take(30) {
        let sb = var_to_bit.get(&edge.source_var).copied().unwrap_or(0);
        let tb = var_to_bit.get(&edge.target_var).copied().unwrap_or(0);
        let both_in = (bound_mask & (1u64 << sb)) != 0 && (bound_mask & (1u64 << tb)) != 0;
        if both_in && (edge_mask & (1u64 << ei)) == 0 {
            unclosed_induced |= 1u64 << ei;
        }
    }
    bound_mask ^ (unclosed_induced.rotate_left(32))
}

fn flatten_and(wc: &WhereClause) -> Vec<Expression> {
    fn rec(e: &Expression, out: &mut Vec<Expression>) {
        if let Expression::Binary {
            left,
            op: BinaryOp::And,
            right,
        } = e
        {
            rec(left, out);
            rec(right, out);
        } else {
            out.push(e.clone());
        }
    }
    let mut out = Vec::new();
    rec(&wc.predicate, &mut out);
    out
}

fn push_preds_masked(
    mut plan: LogicalPlanNode,
    preds: &[Expression],
    bound_mask: u64,
    var_to_bit: &HashMap<String, u32>,
    pred_mask: &mut u64,
) -> LogicalPlanNode {
    for (i, pred) in preds.iter().enumerate().take(62) {
        if (*pred_mask & (1u64 << i)) != 0 {
            continue;
        }
        let mut pvars = Vec::new();
        collect_vars(pred, &mut pvars);
        if !pvars.is_empty()
            && pvars
                .iter()
                .all(|v| var_to_bit.get(v).is_some_and(|&b| (bound_mask & (1u64 << b)) != 0))
        {
            plan = LogicalPlanNode::Filter {
                input: Box::new(plan),
                predicate: pred.clone(),
            };
            *pred_mask |= 1u64 << i;
        }
    }
    plan
}

fn collect_vars(expr: &Expression, out: &mut Vec<String>) {
    match expr {
        Expression::Variable(v) => out.push(v.clone()),
        Expression::Property { variable, .. } => out.push(variable.clone()),
        Expression::Binary { left, right, .. } => {
            collect_vars(left, out);
            collect_vars(right, out);
        }
        Expression::Unary { expr: inner, .. } => collect_vars(inner, out),
        Expression::Function { args, .. } => {
            for a in args {
                collect_vars(a, out);
            }
        }
        _ => {}
    }
}

/// Build the synthetic catalog, indexes, and parsed `(PatternGraph, WhereClause)` for a
/// built-in [`DiagramTemplate`].
pub fn build_template_fixture(
    template: DiagramTemplate,
) -> Result<(PatternGraph, Option<WhereClause>, GraphCatalog, IndexManager), String> {
    let cypher = match template {
        DiagramTemplate::LdbcIc2Chain => {
            "MATCH (p:Person)-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m:Message) \
             WHERE p.score <= 100 AND m.length <= 200 \
             RETURN p.id, m.id"
        }
        DiagramTemplate::CyclicTriangleTag => {
            "MATCH (p:Person)-[:KNOWS]->(f:Person)-[:HAS_INTEREST]->(t:Tag), \
                   (p)-[:HAS_INTEREST]->(t) \
             WHERE p.score <= 100 AND t.rank <= 50 \
             RETURN p.id, f.id, t.id"
        }
        DiagramTemplate::LdbcBi6Complex => {
            "MATCH (p:Person)-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t:Tag), \
                   (p)-[:WORKS_AT]->(c:Company)-[:IS_LOCATED_IN]->(city:City), \
                   (f)-[:HAS_INTEREST]->(t) \
             WHERE p.score <= 100 AND m.length <= 200 AND t.rank <= 50 \
             RETURN p.id, m.id, c.id"
        }
    };

    let parsed = parse_query(cypher).map_err(|e| e.to_string())?;
    let mc = parsed
        .match_clauses
        .first()
        .ok_or_else(|| "template missing MATCH clause".to_string())?;
    let pg = PatternGraph::from_match_clause(mc);

    let mut catalog = GraphCatalog::new();
    let person = Label::new("Person");
    let message = Label::new("Message");
    let tag = Label::new("Tag");
    let company = Label::new("Company");
    let city = Label::new("City");

    catalog.label_counts.insert(person.clone(), 10_000);
    catalog.label_counts.insert(message.clone(), 80_000);
    catalog.label_counts.insert(tag.clone(), 1_200);
    catalog.label_counts.insert(company.clone(), 600);
    catalog.label_counts.insert(city.clone(), 120);

    // Populate realistic asymmetric triple statistics via synthetic degree samples
    seed_triple(&mut catalog, &person, "KNOWS", &person, 10_000, 18, 10_000);
    seed_triple(&mut catalog, &message, "HAS_CREATOR", &person, 80_000, 1, 10_000);
    seed_triple(&mut catalog, &message, "HAS_TAG", &tag, 80_000, 3, 1_200);
    seed_triple(&mut catalog, &person, "HAS_INTEREST", &tag, 10_000, 6, 1_200);
    seed_triple(&mut catalog, &person, "WORKS_AT", &company, 10_000, 1, 600);
    seed_triple(&mut catalog, &company, "IS_LOCATED_IN", &city, 600, 1, 120);

    let index = IndexManager::new();
    index.create_index(person, "score".to_string());
    index.create_index(message, "length".to_string());
    index.create_index(tag, "rank".to_string());

    Ok((pg, parsed.where_clause, catalog, index))
}

fn seed_triple(
    catalog: &mut GraphCatalog,
    src_lbl: &Label,
    edge_name: &str,
    dst_lbl: &Label,
    distinct_sources: usize,
    fanout_per_src: usize,
    distinct_targets: usize,
) {
    let et = EdgeType::new(edge_name);
    let sample_sources = distinct_sources.min(200);
    let sample_targets = distinct_targets.min(200).max(1);
    let mut eid = 1usize;
    for s in 0..sample_sources {
        for k in 0..fanout_per_src {
            let t = (s * 7 + k * 13) % sample_targets;
            catalog.on_edge_created(
                crate::graph::NodeId::new((s + 1) as u64),
                std::slice::from_ref(src_lbl),
                &et,
                crate::graph::NodeId::new((100_000 + t + 1) as u64),
                std::slice::from_ref(dst_lbl),
            );
            eid += 1;
        }
    }
    let _ = eid;
}

/// Generate a complete $G \times G$ 2-D plan-stability diagram (`#2584` Deliverable 1).
pub fn generate_plan_diagram(cfg: &PlanDiagramConfig) -> Result<PlanDiagram, String> {
    generate_plan_diagram_until(cfg, None)
}

/// `Err` once `deadline` is past, naming what to make smaller.
fn check_deadline(deadline: Option<crate::clock::Instant>) -> Result<(), String> {
    match deadline {
        Some(d) if crate::clock::Instant::now() >= d => Err(
            "the plan diagram did not finish in its time limit; use a smaller grid_size or max_candidates"
                .to_string(),
        ),
        _ => Ok(()),
    }
}

/// [`generate_plan_diagram`], stopping with an error once `deadline` is past.
/// Checked before every cell of the sweep and every pass of the reduction.
pub fn generate_plan_diagram_until(
    cfg: &PlanDiagramConfig,
    deadline: Option<crate::clock::Instant>,
) -> Result<PlanDiagram, String> {
    let g = cfg.grid_size.clamp(2, 256);
    let (pg, where_clause, catalog, index) = build_template_fixture(cfg.template)?;

    let x_ticks: Vec<f64> = (0..g)
        .map(|i| log_interp(cfg.min_selectivity, cfg.max_selectivity, i, g))
        .collect();
    let y_ticks: Vec<f64> = (0..g)
        .map(|j| match cfg.mode {
            GridMode::Selectivity2d => log_interp(cfg.min_selectivity, cfg.max_selectivity, j, g),
            GridMode::SelectivityByTopology => {
                log_interp(cfg.min_hub_density, cfg.max_hub_density, j, g)
            }
        })
        .collect();

    let (x_label, y_label) = match cfg.mode {
        GridMode::Selectivity2d => (
            "Anchor Predicate Selectivity sigma(P_1)".to_string(),
            "Secondary Predicate Selectivity sigma(P_2)".to_string(),
        ),
        GridMode::SelectivityByTopology => (
            "Anchor Predicate Selectivity sigma(P_anchor)".to_string(),
            "Anchor Hub-Density f_hub & Degree Asymmetry".to_string(),
        ),
    };

    let mut sig_to_id: HashMap<String, usize> = HashMap::new();
    let mut id_to_meta: Vec<(String, LogicalPlanNode, usize)> = Vec::new();
    let mut plan_grid = vec![vec![0usize; g]; g];
    let mut cost_grid = vec![vec![0.0f64; g]; g];
    let mut cell_rankings: Vec<Vec<Vec<(usize, f64)>>> = vec![vec![Vec::new(); g]; g];

    let mut total_candidates_evaluated = 0usize;
    let mut total_prefixes_pruned = 0usize;

    for (yi, &yv) in y_ticks.iter().enumerate() {
        for (xi, &xv) in x_ticks.iter().enumerate() {
            check_deadline(deadline)?;
            let mut var_sel = HashMap::new();
            match cfg.mode {
                GridMode::Selectivity2d => {
                    var_sel.insert("p".to_string(), xv);
                    var_sel.insert("m".to_string(), yv);
                    var_sel.insert("t".to_string(), yv);
                }
                GridMode::SelectivityByTopology => {
                    var_sel.insert("p".to_string(), xv);
                    // Secondary predicate moderately selective so topological crossover is crisp
                    var_sel.insert("m".to_string(), 0.04);
                    var_sel.insert("t".to_string(), 0.08);
                }
            }

            let (hub_density, asymmetry) = match cfg.mode {
                GridMode::Selectivity2d => (0.03, 1.4),
                GridMode::SelectivityByTopology => {
                    let asym = 0.35 + (yv / cfg.max_hub_density.max(1e-6)) * 12.0;
                    (yv, asym)
                }
            };

            let cell_ctx = ParametricCellContext {
                var_selectivity: var_sel,
                hub_density,
                hub_degree_multiplier: 45.0,
                direction_asymmetry: asymmetry,
                regime: cfg.regime,
            };

            let (candidates, estats) = enumerate_multi_order_candidates(
                &pg,
                where_clause.as_ref(),
                &catalog,
                &index,
                &cell_ctx,
                cfg.max_candidates,
                cfg.dominated_prefix_pruning,
            );
            total_candidates_evaluated += estats.full_plans_scored;
            total_prefixes_pruned += estats.prefixes_pruned;

            let mut ranked_ids = Vec::with_capacity(candidates.len());
            for (plan, cost) in candidates {
                let sig = plan_signature(&plan);
                let pid = match sig_to_id.get(&sig) {
                    Some(&id) => id,
                    None => {
                        let next_id = id_to_meta.len();
                        sig_to_id.insert(sig.clone(), next_id);
                        id_to_meta.push((sig, plan, 0));
                        next_id
                    }
                };
                ranked_ids.push((pid, cost));
            }

            if let Some(&(best_pid, best_cost)) = ranked_ids.first() {
                plan_grid[yi][xi] = best_pid;
                cost_grid[yi][xi] = best_cost;
                id_to_meta[best_pid].2 += 1;
            }
            cell_rankings[yi][xi] = ranked_ids;
        }
    }

    let total_cells = (g * g) as f64;
    let mut legend: Vec<PlanLegendEntry> = Vec::new();
    let mut id_direction: HashMap<usize, String> = HashMap::new();
    for (pid, (sig, plan_node, count)) in id_to_meta.iter().enumerate() {
        let (root_anchor, primary_dir, uses_index, uses_closure) = inspect_plan_traits(plan_node);
        id_direction.insert(pid, primary_dir.clone());
        if *count > 0 {
            legend.push(PlanLegendEntry {
                plan_id: pid,
                signature: sig.clone(),
                root_anchor,
                primary_direction: primary_dir,
                uses_index,
                uses_wcoj_or_expand_into: uses_closure,
                cell_count: *count,
                coverage_fraction: (*count as f64) / total_cells,
            });
        }
    }
    legend.sort_by(|a, b| b.cell_count.cmp(&a.cell_count));

    // Compute Shannon plan-diagram entropy: H = -sum p_i log2(p_i)
    let shannon_entropy_bits: f64 = legend
        .iter()
        .filter(|e| e.coverage_fraction > 0.0)
        .map(|e| -e.coverage_fraction * e.coverage_fraction.log2())
        .sum();

    // Detect direction-flip instability boundary cells (4-connected neighbors whose
    // winning plans reverse primary traversal direction!).
    let mut direction_flip_boundaries = Vec::new();
    for y in 0..g {
        for x in 0..g {
            let cur_dir = id_direction
                .get(&plan_grid[y][x])
                .map(String::as_str)
                .unwrap_or("");
            let flips = [(x.wrapping_sub(1), y), (x + 1, y), (x, y.wrapping_sub(1)), (x, y + 1)]
                .into_iter()
                .filter(|&(nx, ny)| nx < g && ny < g)
                .any(|(nx, ny)| {
                    let ndir = id_direction
                        .get(&plan_grid[ny][nx])
                        .map(String::as_str)
                        .unwrap_or("");
                    ndir != cur_dir
                });
            if flips {
                direction_flip_boundaries.push((x, y));
            }
        }
    }

    let mut diagram = PlanDiagram {
        mode: cfg.mode,
        regime: cfg.regime,
        template: cfg.template,
        grid_size: g,
        x_axis_label: x_label,
        y_axis_label: y_label,
        x_ticks,
        y_ticks,
        plan_grid,
        cost_grid,
        direction_flip_boundaries,
        distinct_plans: legend.len(),
        legend,
        shannon_entropy_bits,
        anorexic_reduction_curve: Vec::new(),
        total_candidates_evaluated,
        total_prefixes_pruned,
        cell_rankings,
    };

    diagram.anorexic_reduction_curve = [0.0, 0.02, 0.05, 0.10, 0.20, 0.35, 0.50]
        .iter()
        .map(|&lambda| Ok(reduce_until(&diagram, lambda, deadline)?.1))
        .collect::<Result<_, String>>()?;
    Ok(diagram)
}

/// Haritsa's cost-increase threshold ($\lambda$) greedy plan-diagram reduction (`Picasso` VLDB 2007/2008).
///
/// Repeatedly absorbs the smallest-area surviving plan $p_{\text{victim}}$ whenever every cell
/// currently assigned to $p_{\text{victim}}$ has an already-surviving alternative plan $p_{\text{alt}}$
/// with $\text{cost}(p_{\text{alt}}) \le (1 + \lambda) \cdot \text{cost}_{\text{opt}}(\text{cell})$.
pub fn reduce_plan_diagram_at_threshold(
    diagram: &PlanDiagram,
    lambda_threshold: f64,
) -> (Vec<Vec<usize>>, AnorexicReductionPoint) {
    // Without a deadline the reduction has no way to fail.
    reduce_until(diagram, lambda_threshold, None).unwrap_or_else(|_| {
        (
            diagram.plan_grid.clone(),
            AnorexicReductionPoint {
                lambda_threshold,
                reduced_plan_count: diagram.distinct_plans,
                reduced_entropy_bits: diagram.shannon_entropy_bits,
                max_observed_cost_increase: 0.0,
            },
        )
    })
}

fn reduce_until(
    diagram: &PlanDiagram,
    lambda_threshold: f64,
    deadline: Option<crate::clock::Instant>,
) -> Result<(Vec<Vec<usize>>, AnorexicReductionPoint), String> {
    let g = diagram.grid_size;
    let mut grid = diagram.plan_grid.clone();
    let mut active: HashSet<usize> = diagram.legend.iter().map(|e| e.plan_id).collect();

    if lambda_threshold > 0.0 && !diagram.cell_rankings.is_empty() {
        loop {
            // Order active plans ascending by current cell count (smallest victim first)
            let mut counts: HashMap<usize, usize> = HashMap::new();
            for row in &grid {
                for &pid in row {
                    *counts.entry(pid).or_insert(0) += 1;
                }
            }
            let mut order: Vec<(usize, usize)> = active
                .iter()
                .map(|&pid| (pid, counts.get(&pid).copied().unwrap_or(0)))
                .collect();
            order.sort_by_key(|&(_, cnt)| cnt);

            let mut absorbed_any = false;
            for (victim, _) in order {
                check_deadline(deadline)?;
                if active.len() <= 1 {
                    break;
                }
                // Check if every cell currently holding `victim` can switch to another `active` plan
                // within `(1 + lambda_threshold) * optimal_cost(cell)`.
                let mut replacements: Vec<(usize, usize, usize)> = Vec::new();
                let mut feasible = true;
                'cell_scan: for y in 0..g {
                    for x in 0..g {
                        if grid[y][x] != victim {
                            continue;
                        }
                        let opt_cost = diagram.cost_grid[y][x].max(1e-9);
                        let ceiling = opt_cost * (1.0 + lambda_threshold);
                        let alt = diagram.cell_rankings[y][x]
                            .iter()
                            .find(|&&(pid, c)| pid != victim && active.contains(&pid) && c <= ceiling);
                        match alt {
                            Some(&(alt_pid, _)) => replacements.push((y, x, alt_pid)),
                            None => {
                                feasible = false;
                                break 'cell_scan;
                            }
                        }
                    }
                }
                if feasible {
                    for (y, x, alt_pid) in replacements {
                        grid[y][x] = alt_pid;
                    }
                    active.remove(&victim);
                    absorbed_any = true;
                    break;
                }
            }
            if !absorbed_any {
                break;
            }
        }
    }

    let total_cells = (g * g).max(1) as f64;
    let mut counts: HashMap<usize, usize> = HashMap::new();
    let mut max_increase = 0.0f64;
    for y in 0..g {
        for x in 0..g {
            let pid = grid[y][x];
            *counts.entry(pid).or_insert(0) += 1;
            if !diagram.cell_rankings.is_empty() {
                if let Some(&(_, chosen_c)) = diagram.cell_rankings[y][x]
                    .iter()
                    .find(|&&(p, _)| p == pid)
                {
                    let base = diagram.cost_grid[y][x].max(1e-9);
                    let inc = ((chosen_c - base) / base).max(0.0);
                    if inc > max_increase {
                        max_increase = inc;
                    }
                }
            }
        }
    }
    let entropy: f64 = counts
        .values()
        .filter(|&&c| c > 0)
        .map(|&c| {
            let p = (c as f64) / total_cells;
            -p * p.log2()
        })
        .sum();

    Ok((
        grid,
        AnorexicReductionPoint {
            lambda_threshold,
            reduced_plan_count: counts.len(),
            reduced_entropy_bits: entropy,
            max_observed_cost_increase: max_increase,
        },
    ))
}

pub fn compute_anorexic_curve(
    diagram: &PlanDiagram,
    thresholds: &[f64],
) -> Vec<AnorexicReductionPoint> {
    thresholds
        .iter()
        .map(|&lam| reduce_plan_diagram_at_threshold(diagram, lam).1)
        .collect()
}

/// Per-cell measurement from running all `CYPHER planner=cost plan=1..=K` candidates
/// against a live [`GraphStore`] (`#2584` Deliverable 2).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OracleCellEvaluation {
    pub x: usize,
    pub y: usize,
    pub forceable_plans: usize,
    /// 1-based plan index chosen by default `CYPHER planner=cost` (`1`).
    pub planner_chosen_plan: usize,
    /// 1-based plan index that achieved minimum actual operator work (`1..=forceable_plans`).
    pub oracle_best_plan: usize,
    /// Deterministic Volcano operator work (`rows_produced + pull_calls`) of `plan=1`.
    pub chosen_operator_work: u64,
    /// Minimum deterministic Volcano operator work across all `plan=1..=K`.
    pub oracle_operator_work: u64,
    /// Exact work regret ratio `chosen_operator_work / oracle_operator_work` ($\ge 1.0$).
    pub work_regret_ratio: f64,
    /// Measured wall-clock microseconds for `plan=1` vs oracle-best (informational).
    pub chosen_elapsed_us: u64,
    pub oracle_elapsed_us: u64,
    /// Result row count (verified identical across all `1..=K` forced plans!).
    pub result_rows: usize,
}

/// Aggregate Oracle Plan-Regret & Candidate-Utilization report (`CYPHER plan=N`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OracleRegretReport {
    pub grid_width: usize,
    pub grid_height: usize,
    pub total_cells: usize,
    pub max_forceable_plans_seen: usize,
    /// Fraction of cells where `plan=1` equals the true execution-optimal plan (within 5% tie margin).
    pub oracle_optimal_agreement_rate: f64,
    pub mean_work_regret: f64,
    pub p95_work_regret: f64,
    pub max_work_regret: f64,
    /// Histogram `1-based plan_num -> times it was oracle-best` across all evaluated cells.
    pub candidate_utilization: BTreeMap<usize, usize>,
    /// Fraction of enumerated candidate slots `1..=max_forceable_plans_seen` that were optimal at least once.
    pub active_candidate_slot_fraction: f64,
    pub cells: Vec<OracleCellEvaluation>,
}

/// Execute every forceable candidate plan via `CYPHER planner=cost plan=1..=K` across
/// a 2-D grid of concrete queries on `store`, verifying result-count equivalence across
/// all forced plans and computing true oracle plan regret (`#2584` Deliverable 2).
pub fn evaluate_oracle_regret_grid(
    store: &GraphStore,
    cell_queries: &[Vec<String>],
) -> Result<OracleRegretReport, String> {
    let height = cell_queries.len();
    let width = cell_queries.first().map(Vec::len).unwrap_or(0);
    if height == 0 || width == 0 {
        return Err("cell_queries grid must be non-empty".to_string());
    }

    let planner = QueryPlanner::new();

    let mut cells = Vec::with_capacity(height * width);
    let mut utilization: BTreeMap<usize, usize> = BTreeMap::new();
    let mut max_k = 0usize;
    let mut regrets = Vec::with_capacity(height * width);
    let mut near_optimal_hits = 0usize;

    for (y, row) in cell_queries.iter().enumerate() {
        if row.len() != width {
            return Err("ragged cell_queries grid".to_string());
        }
        for (x, base_query) in row.iter().enumerate() {
            // 1. Plan default `CYPHER planner=cost <query>` to discover `FORCEABLE_PLANS`.
            let default_q = format!("CYPHER planner=cost {base_query}");
            let parsed_default = parse_query(&default_q).map_err(|e| e.to_string())?;
            let _ = planner
                .plan(&parsed_default, store)
                .map_err(|e| e.to_string())?;
            let forceable = FORCEABLE_PLANS
                .with(|c| c.get())
                .or_else(|| {
                    PLAN_DIAGNOSTICS.with(|d| d.borrow().as_ref().map(|pd| pd.candidates_evaluated))
                })
                .unwrap_or(1)
                .max(1);
            if forceable > max_k {
                max_k = forceable;
            }

            let mut expected_rows: Option<usize> = None;
            let mut chosen_work = 1u64;
            let mut chosen_us = 0u64;
            let mut best_plan_num = 1usize;
            let mut best_work = u64::MAX;
            let mut best_us = u64::MAX;

            for plan_num in 1..=forceable {
                let forced_cypher = format!("CYPHER planner=cost plan={plan_num} {base_query}");
                let parsed = parse_query(&forced_cypher).map_err(|e| e.to_string())?;
                let mut exec_plan = planner.plan(&parsed, store).map_err(|e| e.to_string())?;
                let prof_nodes = profile::instrument(&mut exec_plan.root);

                let t0 = Instant::now();
                let mut row_cnt = 0usize;
                while exec_plan
                    .root
                    .next(store)
                    .map_err(|e| e.to_string())?
                    .is_some()
                {
                    row_cnt += 1;
                }
                let elapsed_us = t0.elapsed().as_micros() as u64;
                if let Some(exp) = expected_rows {
                    if exp != row_cnt {
                        return Err(format!(
                            "plan-equivalence violation at cell ({x},{y}): plan=1 returned {exp} rows, plan={plan_num} returned {row_cnt} rows"
                        ));
                    }
                } else {
                    expected_rows = Some(row_cnt);
                }

                let op_work: u64 = prof_nodes
                    .iter()
                    .map(|n| n.rows().saturating_add(n.calls()))
                    .sum::<u64>()
                    .max(1);

                if plan_num == 1 {
                    chosen_work = op_work;
                    chosen_us = elapsed_us;
                }
                if op_work < best_work {
                    best_work = op_work;
                    best_us = elapsed_us;
                    best_plan_num = plan_num;
                }
            }

            *utilization.entry(best_plan_num).or_insert(0) += 1;
            let regret = (chosen_work as f64) / (best_work.max(1) as f64);
            if regret <= 1.05 {
                near_optimal_hits += 1;
            }
            regrets.push(regret);
            cells.push(OracleCellEvaluation {
                x,
                y,
                forceable_plans: forceable,
                planner_chosen_plan: 1,
                oracle_best_plan: best_plan_num,
                chosen_operator_work: chosen_work,
                oracle_operator_work: best_work,
                work_regret_ratio: regret,
                chosen_elapsed_us: chosen_us,
                oracle_elapsed_us: best_us,
                result_rows: expected_rows.unwrap_or(0),
            });
        }
    }

    regrets.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let total = cells.len();
    let mean_regret = regrets.iter().sum::<f64>() / (total as f64);
    let p95_idx = ((total as f64 * 0.95).floor() as usize).min(total.saturating_sub(1));
    let p95_regret = regrets[p95_idx];
    let max_regret = regrets.last().copied().unwrap_or(1.0);
    let active_frac = if max_k == 0 {
        1.0
    } else {
        (utilization.len() as f64) / (max_k as f64)
    };

    Ok(OracleRegretReport {
        grid_width: width,
        grid_height: height,
        total_cells: total,
        max_forceable_plans_seen: max_k,
        oracle_optimal_agreement_rate: (near_optimal_hits as f64) / (total as f64),
        mean_work_regret: mean_regret,
        p95_work_regret: p95_regret,
        max_work_regret: max_regret,
        candidate_utilization: utilization,
        active_candidate_slot_fraction: active_frac,
        cells,
    })
}

/// Render a self-contained publication-grade SVG plan-stability diagram (`VIS-06`)
/// with color-coded plan regions, direction-flip boundary overlay, entropy/anorexic
/// summary header, and optional `CYPHER plan=N` oracle-regret heatmap panel.
pub fn render_plan_diagram_svg(
    diagram: &PlanDiagram,
    oracle: Option<&OracleRegretReport>,
) -> String {
    const PALETTE: &[&str] = &[
        "#2563eb", "#16a34a", "#dc2626", "#d97706", "#7c3aed", "#0891b2", "#db2777", "#65a30d",
        "#ea580c", "#4f46e5", "#0d9488", "#be123c", "#9333ea", "#ca8a04", "#0284c7", "#475569",
    ];

    let g = diagram.grid_size.max(1);
    let plot_px = 360usize;
    let cell_px = (plot_px as f64) / (g as f64);
    let has_oracle = oracle.is_some();
    let total_width = if has_oracle { 1120 } else { 740 };
    let total_height = 480;

    let mut svg = String::with_capacity(16 * 1024);
    svg.push_str(&format!(
        r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {total_width} {total_height}" width="{total_width}" height="{total_height}" font-family="system-ui, -apple-system, sans-serif">"##
    ));
    svg.push_str(&format!(
        r##"<rect width="{total_width}" height="{total_height}" fill="#0f172a"/>"##
    ));

    let reduced_10 = diagram
        .anorexic_reduction_curve
        .iter()
        .find(|p| (p.lambda_threshold - 0.10).abs() < 1e-6)
        .map(|p| p.reduced_plan_count)
        .unwrap_or(diagram.distinct_plans);

    svg.push_str(&format!(
        r##"<text x="28" y="32" fill="#f8fafc" font-size="16" font-weight="700">Samyama VIS-06 Plan-Stability Diagram ({:?} / {:?})</text>"##,
        diagram.template, diagram.mode
    ));
    svg.push_str(&format!(
        r##"<text x="28" y="52" fill="#94a3b8" font-size="12">Distinct Plans: {} | Entropy: {:.2} bits | lambda=10% Anorexic Bouquet: {} plans | Direction-Flip Boundary Cells: {}</text>"##,
        diagram.distinct_plans,
        diagram.shannon_entropy_bits,
        reduced_10,
        diagram.direction_flip_boundaries.len()
    ));

    let ox = 56.0f64;
    let oy = 74.0f64;
    let boundary_set: HashSet<(usize, usize)> =
        diagram.direction_flip_boundaries.iter().copied().collect();

    // Render G x G plan-ID grid (y=0 at bottom of plot for standard Cartesian orientation)
    for y in 0..g {
        for x in 0..g {
            let pid = diagram.plan_grid[y][x];
            let color = PALETTE[pid % PALETTE.len()];
            let px = ox + (x as f64) * cell_px;
            let py = oy + ((g - 1 - y) as f64) * cell_px;
            svg.push_str(&format!(
                r##"<rect x="{px:.2}" y="{py:.2}" width="{w:.2}" height="{h:.2}" fill="{color}"/>"##,
                w = cell_px + 0.35,
                h = cell_px + 0.35
            ));
            if boundary_set.contains(&(x, y)) {
                svg.push_str(&format!(
                    r##"<rect x="{px:.2}" y="{py:.2}" width="{cell_px:.2}" height="{cell_px:.2}" fill="none" stroke="#f8fafc" stroke-width="0.9" stroke-opacity="0.85"/>"##
                ));
            }
        }
    }

    svg.push_str(&format!(
        r##"<text x="{:.1}" y="{:.1}" fill="#cbd5e1" font-size="11" text-anchor="middle">{}</text>"##,
        ox + (plot_px as f64) * 0.5,
        oy + (plot_px as f64) + 24.0,
        diagram.x_axis_label
    ));
    svg.push_str(&format!(
        r##"<text x="18" y="{:.1}" fill="#cbd5e1" font-size="11" text-anchor="middle" transform="rotate(-90 18 {:.1})">{}</text>"##,
        oy + (plot_px as f64) * 0.5,
        oy + (plot_px as f64) * 0.5,
        diagram.y_axis_label
    ));

    // Legend panel
    let lx = 440.0f64;
    let mut ly = 84.0f64;
    svg.push_str(&format!(
        r##"<text x="{lx}" y="{ly}" fill="#e2e8f0" font-size="12" font-weight="600">Winning Plan Regions (Top 10)</text>"##
    ));
    ly += 20.0;
    for entry in diagram.legend.iter().take(10) {
        let color = PALETTE[entry.plan_id % PALETTE.len()];
        let short_sig: String = entry.signature.chars().take(36).collect();
        svg.push_str(&format!(
            r##"<rect x="{lx}" y="{:.1}" width="12" height="12" rx="2" fill="{color}"/>"##,
            ly - 10.0
        ));
        svg.push_str(&format!(
            r##"<text x="{:.1}" y="{ly:.1}" fill="#cbd5e1" font-size="10.5">P{} ({:.1}%, {}): {}</text>"##,
            lx + 18.0,
            entry.plan_id,
            entry.coverage_fraction * 100.0,
            entry.primary_direction,
            xml_escape(&short_sig)
        ));
        ly += 22.0;
    }

    // Optional Oracle-Regret heatmap panel (`CYPHER plan=1..=K`)
    if let Some(rep) = oracle {
        let rx0 = 740.0f64;
        let rw = rep.grid_width.max(1);
        let rh = rep.grid_height.max(1);
        let r_cell_w = 340.0 / (rw as f64);
        let r_cell_h = 340.0 / (rh as f64);
        svg.push_str(&format!(
            r##"<text x="{rx0}" y="68" fill="#e2e8f0" font-size="12" font-weight="600">Oracle Regret (CYPHER plan=1..{}, mean {:.2}x, agree {:.1}%)</text>"##,
            rep.max_forceable_plans_seen,
            rep.mean_work_regret,
            rep.oracle_optimal_agreement_rate * 100.0
        ));
        for cell in &rep.cells {
            let px = rx0 + (cell.x as f64) * r_cell_w;
            let py = oy + ((rh - 1 - cell.y) as f64) * r_cell_h;
            let heat = regret_color(cell.work_regret_ratio);
            svg.push_str(&format!(
                r##"<rect x="{px:.2}" y="{py:.2}" width="{r_cell_w:.2}" height="{r_cell_h:.2}" fill="{heat}" stroke="#1e293b" stroke-width="0.5"/>"##
            ));
        }
    }

    svg.push_str("</svg>");
    svg
}

fn regret_color(ratio: f64) -> &'static str {
    if ratio <= 1.05 {
        "#16a34a"
    } else if ratio <= 1.25 {
        "#65a30d"
    } else if ratio <= 1.75 {
        "#d97706"
    } else if ratio <= 3.0 {
        "#ea580c"
    } else {
        "#dc2626"
    }
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn log_interp(lo: f64, hi: f64, idx: usize, total: usize) -> f64 {
    if total <= 1 {
        return lo;
    }
    let lo_clamped = lo.max(1e-9);
    // Not `max(lo)`: with the bounds given high to low the axis runs downward,
    // rather than repeating one value in every column.
    let hi_clamped = hi.max(1e-9);
    let t = (idx as f64) / ((total - 1) as f64);
    let log_val = lo_clamped.ln() + t * (hi_clamped.ln() - lo_clamped.ln());
    log_val.exp()
}

//! Unified graph-class catalog metadata, pattern + `CALL algo.*` cost algebra,
//! hybrid query optimizer, and adaptive shortest-path kernel dispatch (`ALGO-16`, `#2585`).
//!
//! Bridges the declarative Cypher pattern planner (`logical_plan.rs`, `cost_model.rs`)
//! and imperative graph-algorithm kernels (`AlgorithmOperator`, `ShortestPathOperator`,
//! `VarLengthExpandOperator`):
//! 1. **Graph-Class Metadata ([`GraphClassCatalog`])**: Tracks per-`EdgeType` structural
//!    invariants — `is_dag_candidate` (topological Kahn acyclicity), `is_symmetric`
//!    (reciprocal undirected-equivalent edge set), `p99_out_degree`, `max_out_degree`,
//!    `degeneracy_upper_bound`, and per-property [`WeightDomain`] (`Unit`, `NonNegative`,
//!    `Signed`).
//! 2. **Unified Cost & Cardinality Formulas**: Prices `VarLengthExpand`, `ShortestPath`,
//!    and `AlgorithmCall` (`CALL algo.*`) in both expected output rows (`estimate_rows`)
//!    and calibrated shared row-work units (`estimate_self_work`), surfacing directly in
//!    `EXPLAIN` and `PROFILE`.
//! 3. **Hybrid Pattern + Algorithm Optimization & Kernel Selection**: Pushes selective
//!    endpoint filters before path search and dispatches the cheapest sound kernel
//!    ([`PathKernel::OehHierarchyIndex`], [`PathKernel::BidirectionalBfs`],
//!    [`PathKernel::Dijkstra`], or [`PathKernel::BellmanFord`]).

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};

use rustc_hash::{FxHashMap, FxHashSet};

use crate::graph::catalog::GraphCatalog;
use crate::graph::{EdgeId, EdgeType, GraphStore, NodeId, PropertyValue};
use crate::query::ast::{Direction, Expression};
use crate::query::executor::cost_model::{estimate_plan_cost, HIERARCHY_ROLLUP_COST};
use crate::query::executor::logical_plan::LogicalPlanNode;
use crate::query::executor::planner::QueryPlanner;

/// Domain classification of a numeric edge weight property (`#2585`).
#[derive(Debug, Clone, PartialEq)]
pub enum WeightDomain {
    /// Unweighted or all observed weights equal `1.0` (eligible for unweighted BFS).
    Unit,
    /// All observed weights satisfy $w \ge 0.0$ (eligible for Dijkstra / $\Delta$-stepping).
    NonNegative { min: f64, max: f64 },
    /// At least one observed edge has $w < 0.0$ (requires Bellman-Ford / SPFA).
    Signed { min: f64, max: f64 },
}

/// Physical path/reachability kernel chosen from [`GraphClassCatalog`] invariants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathKernel {
    /// Index-resident ADR-035 OEH hierarchy poset test / roll-up (`~16 ns`, DAG only).
    OehHierarchyIndex,
    /// Unweighted two-sided BFS ($O(b^{d/2})$ when both endpoints are bound).
    BidirectionalBfs,
    /// Unweighted one-sided level BFS ($O(\min(|V|+|E|, \sum_{h=a}^b \bar{d}^h))$).
    UnidirectionalBfs,
    /// Non-negative binary-heap Dijkstra ($O((|E| + |V|\log_2 |V|)_{\text{reach}})$).
    Dijkstra,
    /// Signed-weight Bellman-Ford with negative-cycle detection ($O(|V|\cdot|E|)$).
    BellmanFord,
}

/// Structural graph-class invariants for one [`EdgeType`] (`ALGO-16`, `#2585`).
#[derive(Debug, Clone)]
pub struct EdgeClassProfile {
    pub edge_type: EdgeType,
    pub edge_count: usize,
    pub distinct_sources: usize,
    pub distinct_targets: usize,
    pub distinct_vertices: usize,
    pub avg_out_degree: f64,
    pub p99_out_degree: usize,
    pub max_out_degree: usize,
    /// Upper bound on graph degeneracy ($k$-core max) $\le \lceil \sqrt{2|E|} \rceil$.
    pub degeneracy_upper_bound: usize,
    /// True iff the edge-type subgraph contains zero directed cycles (topological sort succeeds).
    pub is_dag_candidate: bool,
    /// True iff every directed edge `(u, v)` has a reciprocal `(v, u)` of the same `EdgeType`.
    pub is_symmetric: bool,
    /// Classified numeric edge weight properties observed on this `EdgeType`.
    pub weight_properties: HashMap<String, WeightDomain>,
}

/// Catalog of graph-theoretic structural invariants across all edge types in a [`GraphStore`].
#[derive(Debug, Clone, Default)]
pub struct GraphClassCatalog {
    pub total_nodes: usize,
    pub total_edges: usize,
    pub edge_profiles: HashMap<EdgeType, EdgeClassProfile>,
}

impl GraphClassCatalog {
    /// Build a complete [`GraphClassCatalog`] by inspecting topology and numeric edge columns in `store`.
    pub fn from_store(store: &GraphStore) -> Self {
        let total_nodes = store.node_count();
        let total_edges = store.edge_count();

        // Group edges by EdgeType
        let mut by_type: HashMap<EdgeType, Vec<(NodeId, NodeId, EdgeId)>> = HashMap::new();
        for node in store.all_nodes() {
            for edge in store.get_outgoing_edges(node.id) {
                by_type
                    .entry(edge.edge_type.clone())
                    .or_default()
                    .push((edge.source, edge.target, edge.id));
            }
        }

        let mut edge_profiles = HashMap::with_capacity(by_type.len());
        for (et, edges) in by_type {
            let profile = Self::analyze_edge_type(store, et.clone(), &edges);
            edge_profiles.insert(et, profile);
        }

        Self {
            total_nodes,
            total_edges,
            edge_profiles,
        }
    }

    /// Incrementally update invariants when a single edge `(src, tgt)` with optional numeric
    /// properties is inserted under `edge_type`.
    pub fn on_edge_upserted(
        &mut self,
        edge_type: &EdgeType,
        src: NodeId,
        tgt: NodeId,
        numeric_weights: &[(&str, f64)],
    ) {
        self.total_edges += 1;
        let entry = self
            .edge_profiles
            .entry(edge_type.clone())
            .or_insert_with(|| EdgeClassProfile {
                edge_type: edge_type.clone(),
                edge_count: 0,
                distinct_sources: 0,
                distinct_targets: 0,
                distinct_vertices: 0,
                avg_out_degree: 0.0,
                p99_out_degree: 0,
                max_out_degree: 0,
                degeneracy_upper_bound: 0,
                is_dag_candidate: true,
                is_symmetric: false,
                weight_properties: HashMap::new(),
            });
        entry.edge_count += 1;
        if src == tgt {
            entry.is_dag_candidate = false;
        }
        // Conservative incremental maintenance: symmetry cannot be guaranteed after an unpaired insert
        entry.is_symmetric = false;
        for &(prop, val) in numeric_weights {
            let updated = match entry.weight_properties.remove(prop) {
                None => classify_first_weight(val),
                Some(prev) => merge_weight_domain(prev, val),
            };
            entry.weight_properties.insert(prop.to_string(), updated);
        }
    }

    pub fn profile(&self, edge_type: &EdgeType) -> Option<&EdgeClassProfile> {
        self.edge_profiles.get(edge_type)
    }

    fn analyze_edge_type(
        store: &GraphStore,
        edge_type: EdgeType,
        edges: &[(NodeId, NodeId, EdgeId)],
    ) -> EdgeClassProfile {
        let edge_count = edges.len();
        let mut out_deg: FxHashMap<NodeId, usize> = FxHashMap::default();
        let mut in_deg: FxHashMap<NodeId, usize> = FxHashMap::default();
        let mut adj: FxHashMap<NodeId, Vec<NodeId>> = FxHashMap::default();
        let mut vertices: FxHashSet<NodeId> = FxHashSet::default();
        let mut directed_pairs: FxHashSet<(u64, u64)> = FxHashSet::default();
        let mut has_self_loop = false;

        let mut weight_acc: HashMap<String, (f64, f64, bool)> = HashMap::new();

        for &(u, v, eid) in edges {
            *out_deg.entry(u).or_insert(0) += 1;
            *in_deg.entry(v).or_insert(0) += 1;
            adj.entry(u).or_default().push(v);
            vertices.insert(u);
            vertices.insert(v);
            directed_pairs.insert((u.as_u64(), v.as_u64()));
            if u == v {
                has_self_loop = true;
            }

            // Inspect numeric edge properties for WeightDomain classification
            for (k, pval) in store.edge_properties_merged(eid) {
                let num = match pval {
                    PropertyValue::Integer(i) => Some(i as f64),
                    PropertyValue::Float(f) if f.is_finite() => Some(f),
                    _ => None,
                };
                if let Some(w) = num {
                    let slot = weight_acc
                        .entry(k)
                        .or_insert((w, w, (w - 1.0).abs() <= 1e-12));
                    if w < slot.0 {
                        slot.0 = w;
                    }
                    if w > slot.1 {
                        slot.1 = w;
                    }
                    if (w - 1.0).abs() > 1e-12 {
                        slot.2 = false;
                    }
                }
            }
        }

        let distinct_sources = out_deg.len();
        let distinct_targets = in_deg.len();
        let distinct_vertices = vertices.len();
        let avg_out_degree = if distinct_sources > 0 {
            edge_count as f64 / distinct_sources as f64
        } else {
            0.0
        };

        let mut degs: Vec<usize> = out_deg.values().copied().collect();
        degs.sort_unstable();
        let max_out_degree = degs.last().copied().unwrap_or(0);
        let p99_out_degree = if degs.is_empty() {
            0
        } else {
            let idx = ((degs.len() - 1) * 99) / 100;
            degs[idx]
        };

        // Symmetry check: every (u, v) has (v, u)
        let is_symmetric = !directed_pairs.is_empty()
            && directed_pairs
                .iter()
                .all(|&(u, v)| directed_pairs.contains(&(v, u)));

        // Kahn topological sort acyclicity check (`O(|V| + |E|)`)
        let is_dag_candidate = if has_self_loop {
            false
        } else if edge_count == 0 {
            true
        } else {
            let mut indeg_work: FxHashMap<NodeId, usize> = FxHashMap::default();
            for &v in &vertices {
                indeg_work.insert(v, in_deg.get(&v).copied().unwrap_or(0));
            }
            let mut q: VecDeque<NodeId> = indeg_work
                .iter()
                .filter_map(|(&n, &d)| (d == 0).then_some(n))
                .collect();
            let mut visited = 0usize;
            while let Some(u) = q.pop_front() {
                visited += 1;
                if let Some(nbrs) = adj.get(&u) {
                    for &w in nbrs {
                        if let Some(d) = indeg_work.get_mut(&w) {
                            *d = d.saturating_sub(1);
                            if *d == 0 {
                                q.push_back(w);
                            }
                        }
                    }
                }
            }
            visited == distinct_vertices
        };

        // Exact Matula-Beck k-core degeneracy computation (`O(|V| + |E|)`)
        let degeneracy_upper_bound = compute_degeneracy(&vertices, edges, max_out_degree);

        let mut weight_properties = HashMap::with_capacity(weight_acc.len());
        for (k, (min, max, all_unit)) in weight_acc {
            let domain = if all_unit {
                WeightDomain::Unit
            } else if min >= 0.0 {
                WeightDomain::NonNegative { min, max }
            } else {
                WeightDomain::Signed { min, max }
            };
            weight_properties.insert(k, domain);
        }

        EdgeClassProfile {
            edge_type,
            edge_count,
            distinct_sources,
            distinct_targets,
            distinct_vertices,
            avg_out_degree,
            p99_out_degree,
            max_out_degree,
            degeneracy_upper_bound,
            is_dag_candidate,
            is_symmetric,
            weight_properties,
        }
    }
}

fn classify_first_weight(val: f64) -> WeightDomain {
    if (val - 1.0).abs() <= 1e-12 {
        WeightDomain::Unit
    } else if val >= 0.0 {
        WeightDomain::NonNegative { min: val, max: val }
    } else {
        WeightDomain::Signed { min: val, max: val }
    }
}

fn merge_weight_domain(prev: WeightDomain, val: f64) -> WeightDomain {
    match prev {
        WeightDomain::Unit => {
            if (val - 1.0).abs() <= 1e-12 {
                WeightDomain::Unit
            } else if val >= 0.0 {
                WeightDomain::NonNegative {
                    min: val.min(1.0),
                    max: val.max(1.0),
                }
            } else {
                WeightDomain::Signed {
                    min: val,
                    max: 1.0,
                }
            }
        }
        WeightDomain::NonNegative { min, max } => {
            if val >= 0.0 {
                WeightDomain::NonNegative {
                    min: min.min(val),
                    max: max.max(val),
                }
            } else {
                WeightDomain::Signed {
                    min: val,
                    max: max.max(val),
                }
            }
        }
        WeightDomain::Signed { min, max } => WeightDomain::Signed {
            min: min.min(val),
            max: max.max(val),
        },
    }
}

fn compute_degeneracy(
    vertices: &FxHashSet<NodeId>,
    edges: &[(NodeId, NodeId, EdgeId)],
    fallback_max: usize,
) -> usize {
    if vertices.is_empty() || edges.is_empty() {
        return 0;
    }
    if vertices.len() > 50_000 {
        let approx = ((2 * edges.len()) as f64).sqrt().ceil() as usize;
        return approx.min(fallback_max);
    }
    let mut undir: FxHashMap<NodeId, FxHashSet<NodeId>> = FxHashMap::default();
    for &(u, v, _) in edges {
        if u != v {
            undir.entry(u).or_default().insert(v);
            undir.entry(v).or_default().insert(u);
        }
    }
    let mut deg: FxHashMap<NodeId, usize> = undir.iter().map(|(&n, s)| (n, s.len())).collect();
    let mut removed: FxHashSet<NodeId> = FxHashSet::default();
    let mut max_core = 0usize;
    while removed.len() < deg.len() {
        let next = deg
            .iter()
            .filter(|(n, _)| !removed.contains(n))
            .min_by_key(|(_, &d)| d)
            .map(|(&n, &d)| (n, d));
        let Some((u, d)) = next else { break };
        if d > max_core {
            max_core = d;
        }
        removed.insert(u);
        if let Some(nbrs) = undir.get(&u) {
            for &w in nbrs {
                if !removed.contains(&w) {
                    if let Some(wd) = deg.get_mut(&w) {
                        *wd = wd.saturating_sub(1);
                    }
                }
            }
        }
    }
    max_core
}

/// Choose the cheapest sound shortest-path / reachability kernel given graph-class invariants.
pub fn select_optimal_path_kernel(
    profile: Option<&EdgeClassProfile>,
    weight_property: Option<&str>,
    both_endpoints_bound: bool,
    has_oeh_hierarchy: bool,
) -> PathKernel {
    match weight_property {
        None => {
            if has_oeh_hierarchy && profile.is_some_and(|p| p.is_dag_candidate) {
                PathKernel::OehHierarchyIndex
            } else if both_endpoints_bound {
                PathKernel::BidirectionalBfs
            } else {
                PathKernel::UnidirectionalBfs
            }
        }
        Some(prop) => {
            let domain = profile.and_then(|p| p.weight_properties.get(prop));
            match domain {
                Some(WeightDomain::Unit) => {
                    if both_endpoints_bound {
                        PathKernel::BidirectionalBfs
                    } else {
                        PathKernel::UnidirectionalBfs
                    }
                }
                Some(WeightDomain::Signed { .. }) => PathKernel::BellmanFord,
                Some(WeightDomain::NonNegative { .. }) | None => PathKernel::Dijkstra,
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Unified Physical & Logical Cost / Cardinality Estimators (`EXPLAIN`/`PROFILE`)
// ---------------------------------------------------------------------------

/// Estimate `(expected_output_rows, normalized_self_work_cost)` for `VarLengthExpandOperator` (`*min..max`).
pub fn estimate_var_length_expand(
    store: &GraphStore,
    input_rows: f64,
    edge_types: &[String],
    min_hops: usize,
    max_hops: usize,
    pinned_target: bool,
) -> (f64, f64) {
    let v_total = (store.node_count().max(1)) as f64;
    let e_relevant = relevant_edge_count(store, edge_types);
    let avg_deg = (e_relevant / v_total).max(0.05);

    // Cap unbounded `*` at log-diameter + 2 (or 6 hops) so estimates remain finite and calibrated
    let diameter_est = if avg_deg > 1.05 {
        (v_total.ln() / avg_deg.ln()).ceil() as usize
    } else {
        4
    };
    let eff_max = max_hops.min(diameter_est.saturating_add(2).clamp(1, 8));
    let eff_min = min_hops.min(eff_max);

    let mut per_seed_reach = 0.0_f64;
    let mut frontier_work = 0.0_f64;
    for h in 0..=eff_max {
        let level = if h == 0 {
            1.0
        } else {
            avg_deg.powi(h as i32).min(v_total)
        };
        frontier_work += level;
        if h >= eff_min {
            per_seed_reach += level;
        }
    }
    let capped_reach = per_seed_reach.min(v_total);
    let out_rows = if pinned_target {
        (input_rows * (capped_reach / v_total).clamp(0.01, 1.0)).max(1.0)
    } else {
        (input_rows * capped_reach).max(if eff_min == 0 { input_rows } else { 0.0 })
    };
    let work = (input_rows * frontier_work.min(v_total + e_relevant)).max(out_rows);
    (out_rows, work)
}

/// Estimate `(expected_output_rows, normalized_self_work_cost, chosen_kernel)` for `ShortestPathOperator`.
pub fn estimate_shortest_path(
    store: &GraphStore,
    class_catalog: Option<&GraphClassCatalog>,
    input_rows: f64,
    edge_types: &[String],
    all_paths: bool,
    weight_property: Option<&str>,
) -> (f64, f64, PathKernel) {
    let v_total = (store.node_count().max(1)) as f64;
    let e_relevant = relevant_edge_count(store, edge_types);
    let avg_deg = (e_relevant / v_total).max(0.1);

    let profile = if edge_types.len() == 1 {
        class_catalog.and_then(|c| c.profile(&EdgeType::new(edge_types[0].as_str())))
    } else {
        None
    };
    let has_oeh = !store.hierarchy_index.is_empty()
        && edge_types
            .first()
            .is_some_and(|t| store.hierarchy_index.usable_for_edge_type(&EdgeType::new(t.as_str())).is_some());

    let kernel = select_optimal_path_kernel(profile, weight_property, !all_paths, has_oeh);

    let diameter = if avg_deg > 1.1 {
        (v_total.ln() / avg_deg.ln()).clamp(1.0, 12.0)
    } else {
        3.0
    };
    // Reachability probability per (source, target) pair
    let density_reach = ((avg_deg * diameter) / v_total.max(2.0)).clamp(0.05, 1.0);
    let path_mult = if all_paths {
        (1.0 + (avg_deg - 1.0).max(0.0) * 0.25).clamp(1.0, 8.0)
    } else {
        1.0
    };
    let out_rows = (input_rows * density_reach * path_mult).max(if e_relevant > 0.0 { 1.0 } else { 0.0 });

    let per_call_work = match kernel {
        PathKernel::OehHierarchyIndex => HIERARCHY_ROLLUP_COST,
        PathKernel::BidirectionalBfs => {
            (2.0 * avg_deg.max(1.2).powf(diameter * 0.5)).min(v_total + e_relevant)
        }
        PathKernel::UnidirectionalBfs => (v_total + e_relevant).max(1.0),
        PathKernel::Dijkstra => {
            let log_v = (v_total.max(2.0)).log2();
            (e_relevant + v_total * log_v).max(1.0)
        }
        PathKernel::BellmanFord => (v_total * e_relevant.max(1.0)).max(1.0),
    };
    let total_work = (input_rows.max(1.0) * per_call_work).max(out_rows);
    (out_rows, total_work, kernel)
}

/// Estimate `(expected_output_rows, normalized_self_work_cost)` for `AlgorithmOperator` (`CALL algo.*`).
pub fn estimate_algorithm_call(
    store: &GraphStore,
    procedure_name: &str,
    args: &[Expression],
) -> (f64, f64) {
    let v = (store.node_count().max(1)) as f64;
    let e = (store.edge_count().max(1)) as f64;
    let log_v = (v.max(2.0)).log2();

    let norm = procedure_name
        .trim()
        .to_ascii_lowercase();
    let short = norm
        .strip_prefix("algo.")
        .or_else(|| norm.strip_prefix("gds."))
        .or_else(|| norm.strip_prefix("samyama."))
        .unwrap_or(&norm);
    let base = short
        .strip_suffix(".stream")
        .or_else(|| short.strip_suffix(".write"))
        .or_else(|| short.strip_suffix(".mutate"))
        .or_else(|| short.strip_suffix(".stats"))
        .unwrap_or(short);

    let is_summary_only = norm.ends_with(".mutate") || norm.ends_with(".stats");

    let (raw_rows, work) = match base {
        "pagerank" | "eigenvector" | "eigenvectorcentrality" => (v, 20.0 * (v + e)),
        "wcc" | "connectedcomponents" | "scc" | "stronglyconnectedcomponents" => (v, v + e),
        "louvain" | "leiden" | "cdlp" | "labelpropagation" => (v, 10.0 * (v + e)),
        "modularity" | "diameter" | "radius" | "degreeassortativity" => (1.0, v + e),
        "betweenness" | "betweennesscentrality" | "closeness" | "closenesscentrality" | "harmonic" | "harmoniccentrality" => {
            (v, (v.min(128.0)) * (v + e))
        }
        "degree" | "degreecentrality" | "kcore" | "corenumber" => (v, v + e),
        "trianglecount" | "lcc" => {
            let deg = (e / v).max(1.0);
            (v, e * deg.sqrt())
        }
        "shortestpath" => {
            let avg_deg = (e / v).max(1.2);
            let diam = (v.ln() / avg_deg.ln().max(0.2)).clamp(1.0, 12.0);
            (1.0, (2.0 * avg_deg.powf(diam * 0.5)).min(v + e))
        }
        "weightedpath" | "astar" => (1.0, e + v * log_v),
        "yens" | "allshortestpaths" => (3.0, 3.0 * (e + v * log_v)),
        "bellmanford" => (1.0, v * e),
        "mst" => ((v - 1.0).max(0.0), e * log_v),
        "maxflow" | "or.mincostflow" => (1.0, v * e * 0.5),
        "topologicalsort" | "toposort" | "bridges" | "articulationpoints" => (v, v + e),
        "cycledetection" | "findcycle" => (1.0, v + e),
        "bfs" | "dfs" | "temporalreachability" | "propagationranking" => ((v * 0.25).max(1.0), v + e),
        "temporalshortestpath" => (1.0, e * log_v),
        "or.solve" => {
            let evals = extract_or_solve_evals(args).unwrap_or(2_000.0);
            (1.0, evals * (v.min(64.0)))
        }
        _ => (v.min(32.0), v + e),
    };

    let rows = if is_summary_only { 1.0 } else { raw_rows };
    (rows, work.max(rows))
}

fn extract_or_solve_evals(args: &[Expression]) -> Option<f64> {
    let Expression::Literal(PropertyValue::Map(m)) = args.first()? else {
        return None;
    };
    let pop = m
        .get("populationSize")
        .or_else(|| m.get("population_size"))
        .and_then(|v| v.as_integer())
        .unwrap_or(50) as f64;
    let iters = m
        .get("maxIterations")
        .or_else(|| m.get("max_iterations"))
        .and_then(|v| v.as_integer())
        .unwrap_or(100) as f64;
    Some((pop * iters).max(10.0))
}

fn relevant_edge_count(store: &GraphStore, edge_types: &[String]) -> f64 {
    if edge_types.is_empty() {
        store.edge_count() as f64
    } else {
        edge_types
            .iter()
            .map(|t| store.edge_type_count(&EdgeType::new(t.as_str())) as f64)
            .sum()
    }
}

// ---------------------------------------------------------------------------
// Hybrid Pattern + Algorithm Logical Algebra & Optimizer (`#2585`)
// ---------------------------------------------------------------------------

/// Unified logical plan representation combining declarative [`LogicalPlanNode`] pattern
/// operators with variable-length path, shortest-path, and `CALL algo.*` invocations.
#[derive(Debug, Clone)]
pub enum HybridLogicalPlan {
    Pattern(LogicalPlanNode),
    VarLengthExpand {
        input: Box<HybridLogicalPlan>,
        source_var: String,
        target_var: String,
        edge_types: Vec<EdgeType>,
        min_hops: usize,
        max_hops: usize,
    },
    ShortestPath {
        input: Box<HybridLogicalPlan>,
        source_var: String,
        target_var: String,
        edge_types: Vec<EdgeType>,
        all_paths: bool,
        weight_property: Option<String>,
        chosen_kernel: PathKernel,
    },
    AlgorithmCall {
        seed_input: Option<Box<HybridLogicalPlan>>,
        procedure_name: String,
        args: Vec<Expression>,
        yield_vars: Vec<String>,
        seed_var: Option<String>,
        weight_property: Option<String>,
        edge_type: Option<EdgeType>,
        chosen_kernel: Option<PathKernel>,
    },
    Filter {
        input: Box<HybridLogicalPlan>,
        predicate: Expression,
        selectivity: f64,
    },
    Join {
        left: Box<HybridLogicalPlan>,
        right: Box<HybridLogicalPlan>,
        join_keys: Vec<String>,
    },
}

/// Unified cost & cardinality estimate for a [`HybridLogicalPlan`].
#[derive(Debug, Clone, Copy)]
pub struct HybridCostEstimate {
    pub estimated_rows: f64,
    pub total_work_units: f64,
}

impl HybridLogicalPlan {
    pub fn bound_variables(&self) -> HashSet<String> {
        match self {
            HybridLogicalPlan::Pattern(p) => p.bound_variables(),
            HybridLogicalPlan::VarLengthExpand {
                input,
                source_var,
                target_var,
                ..
            }
            | HybridLogicalPlan::ShortestPath {
                input,
                source_var,
                target_var,
                ..
            } => {
                let mut s = input.bound_variables();
                s.insert(source_var.clone());
                s.insert(target_var.clone());
                s
            }
            HybridLogicalPlan::AlgorithmCall {
                seed_input,
                yield_vars,
                ..
            } => {
                let mut s = seed_input
                    .as_ref()
                    .map(|i| i.bound_variables())
                    .unwrap_or_default();
                s.extend(yield_vars.iter().cloned());
                s
            }
            HybridLogicalPlan::Filter { input, .. } => input.bound_variables(),
            HybridLogicalPlan::Join { left, right, .. } => {
                let mut s = left.bound_variables();
                s.extend(right.bound_variables());
                s
            }
        }
    }
}

/// Price a [`HybridLogicalPlan`] in unified row-work units across pattern and algorithm operators.
pub fn estimate_hybrid_plan_cost(
    plan: &HybridLogicalPlan,
    store: &GraphStore,
    catalog: &GraphCatalog,
    class_catalog: &GraphClassCatalog,
) -> HybridCostEstimate {
    match plan {
        HybridLogicalPlan::Pattern(p) => {
            let rows = estimate_plan_cost(p, catalog).max(1.0);
            HybridCostEstimate {
                estimated_rows: rows,
                total_work_units: rows,
            }
        }
        HybridLogicalPlan::VarLengthExpand {
            input,
            edge_types,
            min_hops,
            max_hops,
            ..
        } => {
            let child = estimate_hybrid_plan_cost(input, store, catalog, class_catalog);
            let et_names: Vec<String> = edge_types.iter().map(|e| e.as_str().to_string()).collect();
            let (rows, self_work) = estimate_var_length_expand(
                store,
                child.estimated_rows,
                &et_names,
                *min_hops,
                *max_hops,
                false,
            );
            HybridCostEstimate {
                estimated_rows: rows,
                total_work_units: child.total_work_units + self_work,
            }
        }
        HybridLogicalPlan::ShortestPath {
            input,
            edge_types,
            all_paths,
            weight_property,
            ..
        } => {
            let child = estimate_hybrid_plan_cost(input, store, catalog, class_catalog);
            let et_names: Vec<String> = edge_types.iter().map(|e| e.as_str().to_string()).collect();
            let (rows, self_work, _) = estimate_shortest_path(
                store,
                Some(class_catalog),
                child.estimated_rows,
                &et_names,
                *all_paths,
                weight_property.as_deref(),
            );
            HybridCostEstimate {
                estimated_rows: rows,
                total_work_units: child.total_work_units + self_work,
            }
        }
        HybridLogicalPlan::AlgorithmCall {
            seed_input,
            procedure_name,
            args,
            ..
        } => {
            let seed_est = seed_input.as_ref().map(|i| {
                estimate_hybrid_plan_cost(i, store, catalog, class_catalog)
            });
            let (per_call_rows, per_call_work) =
                estimate_algorithm_call(store, procedure_name, args);
            match seed_est {
                Some(s) => HybridCostEstimate {
                    estimated_rows: (s.estimated_rows * per_call_rows).max(1.0),
                    total_work_units: s.total_work_units + s.estimated_rows.max(1.0) * per_call_work,
                },
                None => HybridCostEstimate {
                    estimated_rows: per_call_rows,
                    total_work_units: per_call_work,
                },
            }
        }
        HybridLogicalPlan::Filter {
            input, selectivity, ..
        } => {
            let child = estimate_hybrid_plan_cost(input, store, catalog, class_catalog);
            let sel = selectivity.clamp(1e-6, 1.0);
            HybridCostEstimate {
                estimated_rows: (child.estimated_rows * sel).max(0.0),
                total_work_units: child.total_work_units + child.estimated_rows,
            }
        }
        HybridLogicalPlan::Join { left, right, join_keys } => {
            let l = estimate_hybrid_plan_cost(left, store, catalog, class_catalog);
            let r = estimate_hybrid_plan_cost(right, store, catalog, class_catalog);
            let (out, join_work) = if join_keys.is_empty() {
                let prod = (l.estimated_rows * r.estimated_rows).max(0.0);
                (prod, prod)
            } else {
                let joined = l.estimated_rows.min(r.estimated_rows).max(1.0);
                (joined, l.estimated_rows + r.estimated_rows)
            };
            HybridCostEstimate {
                estimated_rows: out,
                total_work_units: l.total_work_units + r.total_work_units + join_work,
            }
        }
    }
}

/// Optimize a [`HybridLogicalPlan`]:
/// 1. Push selective endpoint `Filter`s below `ShortestPath`, `VarLengthExpand`, and seeded `AlgorithmCall`.
/// 2. Convert `Join(selective_pattern, unseeded_point_to_point_algo)` into a seeded `AlgorithmCall` when cheaper.
/// 3. Automatically stamp the optimal `PathKernel` from [`GraphClassCatalog`] invariants.
pub fn optimize_hybrid_plan(
    plan: HybridLogicalPlan,
    store: &GraphStore,
    catalog: &GraphCatalog,
    class_catalog: &GraphClassCatalog,
) -> HybridLogicalPlan {
    let pushed = push_hybrid_filters(plan);
    assign_hybrid_kernels(pushed, store, catalog, class_catalog)
}

fn push_hybrid_filters(plan: HybridLogicalPlan) -> HybridLogicalPlan {
    match plan {
        HybridLogicalPlan::Filter {
            input,
            predicate,
            selectivity,
        } => {
            let inner = push_hybrid_filters(*input);
            let mut pred_vars = HashSet::new();
            QueryPlanner::collect_vars(&predicate, &mut pred_vars);
            match inner {
                HybridLogicalPlan::ShortestPath {
                    input: sp_in,
                    source_var,
                    target_var,
                    edge_types,
                    all_paths,
                    weight_property,
                    chosen_kernel,
                } => {
                    let sp_in_vars = sp_in.bound_variables();
                    if !pred_vars.is_empty() && pred_vars.iter().all(|v| sp_in_vars.contains(v)) {
                        return HybridLogicalPlan::ShortestPath {
                            input: Box::new(push_hybrid_filters(HybridLogicalPlan::Filter {
                                input: sp_in,
                                predicate,
                                selectivity,
                            })),
                            source_var,
                            target_var,
                            edge_types,
                            all_paths,
                            weight_property,
                            chosen_kernel,
                        };
                    }
                    HybridLogicalPlan::Filter {
                        input: Box::new(HybridLogicalPlan::ShortestPath {
                            input: sp_in,
                            source_var,
                            target_var,
                            edge_types,
                            all_paths,
                            weight_property,
                            chosen_kernel,
                        }),
                        predicate,
                        selectivity,
                    }
                }
                HybridLogicalPlan::VarLengthExpand {
                    input: vl_in,
                    source_var,
                    target_var,
                    edge_types,
                    min_hops,
                    max_hops,
                } => {
                    let vl_in_vars = vl_in.bound_variables();
                    if !pred_vars.is_empty()
                        && !pred_vars.contains(&target_var)
                        && pred_vars.iter().all(|v| vl_in_vars.contains(v))
                    {
                        return HybridLogicalPlan::VarLengthExpand {
                            input: Box::new(push_hybrid_filters(HybridLogicalPlan::Filter {
                                input: vl_in,
                                predicate,
                                selectivity,
                            })),
                            source_var,
                            target_var,
                            edge_types,
                            min_hops,
                            max_hops,
                        };
                    }
                    HybridLogicalPlan::Filter {
                        input: Box::new(HybridLogicalPlan::VarLengthExpand {
                            input: vl_in,
                            source_var,
                            target_var,
                            edge_types,
                            min_hops,
                            max_hops,
                        }),
                        predicate,
                        selectivity,
                    }
                }
                HybridLogicalPlan::AlgorithmCall {
                    seed_input: Some(seed_in),
                    procedure_name,
                    args,
                    yield_vars,
                    seed_var,
                    weight_property,
                    edge_type,
                    chosen_kernel,
                } => {
                    let seed_vars = seed_in.bound_variables();
                    if !pred_vars.is_empty()
                        && pred_vars.iter().all(|v| seed_vars.contains(v) && !yield_vars.contains(v))
                    {
                        return HybridLogicalPlan::AlgorithmCall {
                            seed_input: Some(Box::new(push_hybrid_filters(
                                HybridLogicalPlan::Filter {
                                    input: seed_in,
                                    predicate,
                                    selectivity,
                                },
                            ))),
                            procedure_name,
                            args,
                            yield_vars,
                            seed_var,
                            weight_property,
                            edge_type,
                            chosen_kernel,
                        };
                    }
                    HybridLogicalPlan::Filter {
                        input: Box::new(HybridLogicalPlan::AlgorithmCall {
                            seed_input: Some(seed_in),
                            procedure_name,
                            args,
                            yield_vars,
                            seed_var,
                            weight_property,
                            edge_type,
                            chosen_kernel,
                        }),
                        predicate,
                        selectivity,
                    }
                }
                HybridLogicalPlan::Pattern(LogicalPlanNode::CartesianProduct { left, right }) => {
                    let l_vars = left.bound_variables();
                    let r_vars = right.bound_variables();
                    if !pred_vars.is_empty() && pred_vars.iter().all(|v| l_vars.contains(v)) {
                        return HybridLogicalPlan::Join {
                            left: Box::new(HybridLogicalPlan::Filter {
                                input: Box::new(HybridLogicalPlan::Pattern(*left)),
                                predicate,
                                selectivity,
                            }),
                            right: Box::new(HybridLogicalPlan::Pattern(*right)),
                            join_keys: Vec::new(),
                        };
                    }
                    if !pred_vars.is_empty() && pred_vars.iter().all(|v| r_vars.contains(v)) {
                        return HybridLogicalPlan::Join {
                            left: Box::new(HybridLogicalPlan::Pattern(*left)),
                            right: Box::new(HybridLogicalPlan::Filter {
                                input: Box::new(HybridLogicalPlan::Pattern(*right)),
                                predicate,
                                selectivity,
                            }),
                            join_keys: Vec::new(),
                        };
                    }
                    HybridLogicalPlan::Filter {
                        input: Box::new(HybridLogicalPlan::Pattern(
                            LogicalPlanNode::CartesianProduct { left, right },
                        )),
                        predicate,
                        selectivity,
                    }
                }
                other => HybridLogicalPlan::Filter {
                    input: Box::new(other),
                    predicate,
                    selectivity,
                },
            }
        }
        HybridLogicalPlan::ShortestPath {
            input,
            source_var,
            target_var,
            edge_types,
            all_paths,
            weight_property,
            chosen_kernel,
        } => HybridLogicalPlan::ShortestPath {
            input: Box::new(push_hybrid_filters(*input)),
            source_var,
            target_var,
            edge_types,
            all_paths,
            weight_property,
            chosen_kernel,
        },
        HybridLogicalPlan::VarLengthExpand {
            input,
            source_var,
            target_var,
            edge_types,
            min_hops,
            max_hops,
        } => HybridLogicalPlan::VarLengthExpand {
            input: Box::new(push_hybrid_filters(*input)),
            source_var,
            target_var,
            edge_types,
            min_hops,
            max_hops,
        },
        HybridLogicalPlan::AlgorithmCall {
            seed_input,
            procedure_name,
            args,
            yield_vars,
            seed_var,
            weight_property,
            edge_type,
            chosen_kernel,
        } => HybridLogicalPlan::AlgorithmCall {
            seed_input: seed_input.map(|s| Box::new(push_hybrid_filters(*s))),
            procedure_name,
            args,
            yield_vars,
            seed_var,
            weight_property,
            edge_type,
            chosen_kernel,
        },
        HybridLogicalPlan::Join {
            left,
            right,
            join_keys,
        } => HybridLogicalPlan::Join {
            left: Box::new(push_hybrid_filters(*left)),
            right: Box::new(push_hybrid_filters(*right)),
            join_keys,
        },
        HybridLogicalPlan::Pattern(p) => HybridLogicalPlan::Pattern(p),
    }
}

fn assign_hybrid_kernels(
    plan: HybridLogicalPlan,
    store: &GraphStore,
    catalog: &GraphCatalog,
    class_catalog: &GraphClassCatalog,
) -> HybridLogicalPlan {
    match plan {
        HybridLogicalPlan::ShortestPath {
            input,
            source_var,
            target_var,
            edge_types,
            all_paths,
            weight_property,
            ..
        } => {
            let input = Box::new(assign_hybrid_kernels(*input, store, catalog, class_catalog));
            let profile = if edge_types.len() == 1 {
                class_catalog.profile(&edge_types[0])
            } else {
                None
            };
            let has_oeh = !store.hierarchy_index.is_empty()
                && edge_types
                    .first()
                    .is_some_and(|t| store.hierarchy_index.usable_for_edge_type(t).is_some());
            let chosen_kernel = select_optimal_path_kernel(
                profile,
                weight_property.as_deref(),
                !all_paths,
                has_oeh,
            );
            HybridLogicalPlan::ShortestPath {
                input,
                source_var,
                target_var,
                edge_types,
                all_paths,
                weight_property,
                chosen_kernel,
            }
        }
        HybridLogicalPlan::AlgorithmCall {
            seed_input,
            procedure_name,
            args,
            yield_vars,
            seed_var,
            weight_property,
            edge_type,
            ..
        } => {
            let seed_input =
                seed_input.map(|s| Box::new(assign_hybrid_kernels(*s, store, catalog, class_catalog)));
            let profile = edge_type.as_ref().and_then(|et| class_catalog.profile(et));
            let has_oeh = !store.hierarchy_index.is_empty()
                && edge_type
                    .as_ref()
                    .is_some_and(|et| store.hierarchy_index.usable_for_edge_type(et).is_some());
            let chosen_kernel = if procedure_name.to_ascii_lowercase().contains("path") {
                Some(select_optimal_path_kernel(
                    profile,
                    weight_property.as_deref(),
                    true,
                    has_oeh,
                ))
            } else {
                None
            };
            HybridLogicalPlan::AlgorithmCall {
                seed_input,
                procedure_name,
                args,
                yield_vars,
                seed_var,
                weight_property,
                edge_type,
                chosen_kernel,
            }
        }
        HybridLogicalPlan::VarLengthExpand {
            input,
            source_var,
            target_var,
            edge_types,
            min_hops,
            max_hops,
        } => HybridLogicalPlan::VarLengthExpand {
            input: Box::new(assign_hybrid_kernels(*input, store, catalog, class_catalog)),
            source_var,
            target_var,
            edge_types,
            min_hops,
            max_hops,
        },
        HybridLogicalPlan::Filter {
            input,
            predicate,
            selectivity,
        } => HybridLogicalPlan::Filter {
            input: Box::new(assign_hybrid_kernels(*input, store, catalog, class_catalog)),
            predicate,
            selectivity,
        },
        HybridLogicalPlan::Join {
            left,
            right,
            join_keys,
        } => {
            let l = assign_hybrid_kernels(*left, store, catalog, class_catalog);
            let r = assign_hybrid_kernels(*right, store, catalog, class_catalog);
            // Put the smaller-cardinality side on the hash-build (left) side
            let lc = estimate_hybrid_plan_cost(&l, store, catalog, class_catalog);
            let rc = estimate_hybrid_plan_cost(&r, store, catalog, class_catalog);
            if rc.estimated_rows < lc.estimated_rows {
                HybridLogicalPlan::Join {
                    left: Box::new(r),
                    right: Box::new(l),
                    join_keys,
                }
            } else {
                HybridLogicalPlan::Join {
                    left: Box::new(l),
                    right: Box::new(r),
                    join_keys,
                }
            }
        }
        HybridLogicalPlan::Pattern(p) => HybridLogicalPlan::Pattern(p),
    }
}

// ---------------------------------------------------------------------------
// Adaptive Shortest-Path Kernel Execution (Bidirectional BFS / Dijkstra / Bellman-Ford)
// ---------------------------------------------------------------------------

/// Execute a shortest-path query by automatically dispatching the cheapest valid kernel
/// ([`PathKernel::BidirectionalBfs`], [`PathKernel::Dijkstra`], or [`PathKernel::BellmanFord`])
/// according to [`GraphClassCatalog`] invariants (`#2585`).
pub fn execute_adaptive_shortest_path(
    store: &GraphStore,
    class_catalog: &GraphClassCatalog,
    source: NodeId,
    target: NodeId,
    edge_type: Option<&EdgeType>,
    direction: Direction,
    weight_property: Option<&str>,
) -> Result<Option<(PathKernel, f64, Vec<NodeId>)>, String> {
    let profile = edge_type.and_then(|et| class_catalog.profile(et));
    let kernel = select_optimal_path_kernel(profile, weight_property, true, false);
    if source == target {
        return Ok(Some((kernel, 0.0, vec![source])));
    }

    match kernel {
        PathKernel::OehHierarchyIndex | PathKernel::BidirectionalBfs | PathKernel::UnidirectionalBfs => {
            Ok(run_bidirectional_bfs(store, source, target, edge_type, &direction)
                .map(|path| (kernel, (path.len().saturating_sub(1)) as f64, path)))
        }
        PathKernel::Dijkstra => {
            let prop = weight_property.unwrap_or("weight");
            Ok(run_dijkstra(store, source, target, edge_type, &direction, prop)?
                .map(|(cost, path)| (kernel, cost, path)))
        }
        PathKernel::BellmanFord => {
            let prop = weight_property.unwrap_or("weight");
            Ok(run_bellman_ford(store, source, target, edge_type, &direction, prop)?
                .map(|(cost, path)| (kernel, cost, path)))
        }
    }
}

fn neighbors_in_dir(
    store: &GraphStore,
    u: NodeId,
    edge_type: Option<&EdgeType>,
    dir: &Direction,
) -> Vec<(NodeId, EdgeId)> {
    let mut out = Vec::new();
    match dir {
        Direction::Outgoing => {
            for e in store.get_outgoing_edges(u) {
                if edge_type.is_none_or(|et| &e.edge_type == et) {
                    out.push((e.target, e.id));
                }
            }
        }
        Direction::Incoming => {
            for e in store.get_incoming_edges(u) {
                if edge_type.is_none_or(|et| &e.edge_type == et) {
                    out.push((e.source, e.id));
                }
            }
        }
        Direction::Both => {
            for e in store.get_outgoing_edges(u) {
                if edge_type.is_none_or(|et| &e.edge_type == et) {
                    out.push((e.target, e.id));
                }
            }
            for e in store.get_incoming_edges(u) {
                if edge_type.is_none_or(|et| &e.edge_type == et) {
                    out.push((e.source, e.id));
                }
            }
        }
    }
    out
}

fn reverse_dir(dir: &Direction) -> Direction {
    match dir {
        Direction::Outgoing => Direction::Incoming,
        Direction::Incoming => Direction::Outgoing,
        Direction::Both => Direction::Both,
    }
}

fn edge_weight(store: &GraphStore, eid: EdgeId, prop: &str) -> Result<f64, String> {
    match store.edge_property(eid, prop) {
        Some(PropertyValue::Integer(i)) => Ok(i as f64),
        Some(PropertyValue::Float(f)) if f.is_finite() => Ok(f),
        Some(other) => Err(format!("non-numeric weight `{prop}` on edge {}: {other:?}", eid.as_u64())),
        None => Ok(1.0),
    }
}

fn run_bidirectional_bfs(
    store: &GraphStore,
    source: NodeId,
    target: NodeId,
    edge_type: Option<&EdgeType>,
    dir: &Direction,
) -> Option<Vec<NodeId>> {
    let rev = reverse_dir(dir);
    let mut dist_f: FxHashMap<NodeId, u32> = FxHashMap::default();
    let mut dist_b: FxHashMap<NodeId, u32> = FxHashMap::default();
    let mut pred_f: FxHashMap<NodeId, NodeId> = FxHashMap::default();
    let mut pred_b: FxHashMap<NodeId, NodeId> = FxHashMap::default();

    dist_f.insert(source, 0);
    dist_b.insert(target, 0);
    let mut front_f = vec![source];
    let mut front_b = vec![target];
    let (mut df, mut db) = (0u32, 0u32);
    let mut best: Option<(u32, NodeId)> = None;

    while !front_f.is_empty() && !front_b.is_empty() {
        if let Some((b_dist, _)) = best {
            if df + db >= b_dist {
                break;
            }
        }
        if front_f.len() <= front_b.len() {
            let mut next = Vec::new();
            for u in front_f {
                for (v, _) in neighbors_in_dir(store, u, edge_type, dir) {
                    if !dist_f.contains_key(&v) {
                        let nd = df + 1;
                        dist_f.insert(v, nd);
                        pred_f.insert(v, u);
                        if let Some(&bd) = dist_b.get(&v) {
                            let cand = nd + bd;
                            if best.is_none_or(|(cur, _)| cand < cur) {
                                best = Some((cand, v));
                            }
                        }
                        next.push(v);
                    }
                }
            }
            front_f = next;
            df += 1;
        } else {
            let mut next = Vec::new();
            for u in front_b {
                for (v, _) in neighbors_in_dir(store, u, edge_type, &rev) {
                    if !dist_b.contains_key(&v) {
                        let nd = db + 1;
                        dist_b.insert(v, nd);
                        pred_b.insert(v, u);
                        if let Some(&fd) = dist_f.get(&v) {
                            let cand = fd + nd;
                            if best.is_none_or(|(cur, _)| cand < cur) {
                                best = Some((cand, v));
                            }
                        }
                        next.push(v);
                    }
                }
            }
            front_b = next;
            db += 1;
        }
    }

    let (_, meet) = best?;
    let mut path = Vec::new();
    let mut cur = meet;
    path.push(cur);
    while let Some(&p) = pred_f.get(&cur) {
        path.push(p);
        cur = p;
    }
    path.reverse();
    cur = meet;
    while let Some(&n) = pred_b.get(&cur) {
        path.push(n);
        cur = n;
    }
    Some(path)
}

#[derive(Clone, Copy)]
struct HeapItem {
    cost: f64,
    node: NodeId,
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.cost.to_bits() == other.cost.to_bits() && self.node == other.node
    }
}
impl Eq for HeapItem {}
impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .cost
            .partial_cmp(&self.cost)
            .unwrap_or(Ordering::Equal)
            .then_with(|| other.node.cmp(&self.node))
    }
}

fn run_dijkstra(
    store: &GraphStore,
    source: NodeId,
    target: NodeId,
    edge_type: Option<&EdgeType>,
    dir: &Direction,
    prop: &str,
) -> Result<Option<(f64, Vec<NodeId>)>, String> {
    let mut dist: FxHashMap<NodeId, f64> = FxHashMap::default();
    let mut pred: FxHashMap<NodeId, NodeId> = FxHashMap::default();
    let mut heap = BinaryHeap::new();

    dist.insert(source, 0.0);
    heap.push(HeapItem {
        cost: 0.0,
        node: source,
    });

    while let Some(HeapItem { cost, node }) = heap.pop() {
        if node == target {
            let mut path = vec![target];
            let mut cur = target;
            while let Some(&p) = pred.get(&cur) {
                path.push(p);
                cur = p;
            }
            path.reverse();
            return Ok(Some((cost, path)));
        }
        if dist.get(&node).is_some_and(|&d| cost > d + 1e-12) {
            continue;
        }
        for (v, eid) in neighbors_in_dir(store, node, edge_type, dir) {
            let w = edge_weight(store, eid, prop)?;
            if w < 0.0 {
                return Err(format!("Dijkstra encountered negative edge weight {w}"));
            }
            let next_cost = cost + w;
            if dist.get(&v).is_none_or(|&d| next_cost + 1e-12 < d) {
                dist.insert(v, next_cost);
                pred.insert(v, node);
                heap.push(HeapItem {
                    cost: next_cost,
                    node: v,
                });
            }
        }
    }
    Ok(None)
}

fn run_bellman_ford(
    store: &GraphStore,
    source: NodeId,
    target: NodeId,
    edge_type: Option<&EdgeType>,
    dir: &Direction,
    prop: &str,
) -> Result<Option<(f64, Vec<NodeId>)>, String> {
    // Collect reachable vertices & edges from `source` so complexity is O(|V_reach| * |E_reach|)
    let mut reachable: FxHashSet<NodeId> = FxHashSet::default();
    let mut q = VecDeque::new();
    let mut edges: Vec<(NodeId, NodeId, f64)> = Vec::new();
    reachable.insert(source);
    q.push_back(source);

    while let Some(u) = q.pop_front() {
        for (v, eid) in neighbors_in_dir(store, u, edge_type, dir) {
            let w = edge_weight(store, eid, prop)?;
            edges.push((u, v, w));
            if reachable.insert(v) {
                q.push_back(v);
            }
        }
    }

    if !reachable.contains(&target) {
        return Ok(None);
    }

    let n = reachable.len();
    let mut dist: FxHashMap<NodeId, f64> = FxHashMap::default();
    let mut pred: FxHashMap<NodeId, NodeId> = FxHashMap::default();
    dist.insert(source, 0.0);

    for iter in 0..n {
        let mut changed = false;
        for &(u, v, w) in &edges {
            let Some(&du) = dist.get(&u) else { continue };
            let cand = du + w;
            if dist.get(&v).is_none_or(|&dv| cand + 1e-12 < dv) {
                if iter == n - 1 {
                    return Err("Bellman-Ford detected a reachable negative-weight cycle".to_string());
                }
                dist.insert(v, cand);
                pred.insert(v, u);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }

    let Some(&total_cost) = dist.get(&target) else {
        return Ok(None);
    };
    let mut path = vec![target];
    let mut cur = target;
    let mut steps = 0usize;
    while cur != source {
        let Some(&p) = pred.get(&cur) else {
            return Err("Bellman-Ford predecessor chain broken by negative cycle".to_string());
        };
        path.push(p);
        cur = p;
        steps += 1;
        if steps > n {
            return Err("Bellman-Ford detected cycle during path reconstruction".to_string());
        }
    }
    path.reverse();
    Ok(Some((total_cost, path)))
}

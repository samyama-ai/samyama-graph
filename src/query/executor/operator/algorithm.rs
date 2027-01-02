//! `AlgorithmOperator` (`CALL algo.*`) and the types it uses, including the
//! optimisation problem wrapper.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// Whole-graph shape metrics. Separate from `Centrality` because two of them
/// return a single scalar rather than a score per node.
#[derive(Debug, Clone, Copy)]
pub(super) enum Metric {
    Eccentricity,
    Diameter,
    Radius,
    AvgNeighbourDegree,
    Assortativity,
}

/// A float column as something orderable, for the deterministic sort.
///
/// `f64` is not `Ord` because of NaN. A missing or non-numeric column sorts
/// last rather than panicking: an algorithm that failed to bind a score has a
/// bug, and crashing the sort would hide which row it was.
pub(super) fn ordered_float(r: &Record, column: &str) -> ordered_float_shim::F {
    ordered_float_shim::F(
        r.get(column)
            .and_then(|v| v.as_property())
            .and_then(|p| p.as_float())
            .unwrap_or(f64::NEG_INFINITY),
    )
}

/// A tiny `PartialOrd` wrapper so `Reverse` can be used on a float key.
pub(super) mod ordered_float_shim {
    #[derive(PartialEq, PartialOrd)]
    pub struct F(pub f64);
}

/// Which path enumeration `execute_path_enum` should run.
#[derive(Debug, Clone, Copy)]
pub(super) enum PathKind {
    All,
    AStar,
    Yens,
}

/// The seed `algo.betweenness({samplingSize: k})` picks its sources by when
/// none is given, so that the same call gives the same answer twice.
const BETWEENNESS_SEED: u64 = 42;

/// Which centrality `execute_centrality` should compute.
#[derive(Debug, Clone, Copy)]
pub(super) enum Centrality {
    Degree,
    Closeness,
    Betweenness,
    Harmonic,
    Eigenvector,
    CoreNumber,
}

/// Optimization problem wrapper for GraphStore
pub(super) struct GraphOptimizationProblem {
    /// Static cost coefficients (e.g. price per unit) for single objective
    pub(super) costs: Vec<f64>,
    /// Multiple cost coefficient vectors for multi-objective
    pub(super) multi_costs: Vec<Vec<f64>>,
    /// Budget constraint (optional)
    pub(super) budget: Option<f64>,
    /// Minimum total sum constraint (optional)
    pub(super) min_total: Option<f64>,
    /// Dimensions
    pub(super) dim: usize,
    /// Bounds
    pub(super) lower: f64,
    pub(super) upper: f64,
}

impl Problem for GraphOptimizationProblem {
    fn dim(&self) -> usize {
        self.dim
    }

    fn bounds(&self) -> (Array1<f64>, Array1<f64>) {
        (
            Array1::from_elem(self.dim, self.lower),
            Array1::from_elem(self.dim, self.upper)
        )
    }

    fn objective(&self, variables: &Array1<f64>) -> f64 {
        // Minimize sum(variable * cost)
        let mut sum = 0.0;
        for i in 0..self.dim {
            sum += variables[i] * self.costs[i];
        }
        sum
    }

    fn penalty(&self, variables: &Array1<f64>) -> f64 {
        let mut penalty = 0.0;
        
        // 1. Budget Constraint: sum(x * cost) <= budget
        if let Some(budget) = self.budget {
            let mut total_cost = 0.0;
            for i in 0..self.dim {
                total_cost += variables[i] * self.costs[i];
            }
            if total_cost > budget {
                penalty += (total_cost - budget).powi(2);
            }
        }

        // 2. Minimum Total Constraint: sum(x) >= min_total
        if let Some(min_total) = self.min_total {
            let mut total_val = 0.0;
            for i in 0..self.dim {
                total_val += variables[i];
            }
            if total_val < min_total {
                penalty += (min_total - total_val).powi(2) * 100.0; // High weight for feasibility
            }
        }

        penalty
    }

    fn can_repair(&self) -> bool {
        true
    }

    fn repair(&self, variables: &Array1<f64>) -> Option<Array1<f64>> {
        Some(self.repair_point(variables))
    }
}

impl GraphOptimizationProblem {
    /// The repair behind `constraintHandling: 'repair'` (OPT-10, #2266).
    ///
    /// Greedy, deterministic, and a no-op on a feasible point:
    ///
    /// 1. clamp each variable to `[lower, upper]` (a NaN goes to `lower`);
    /// 2. short of `minTotal`: raise the cheapest variables first, to `upper`;
    /// 3. over `budget`: lower the most expensive first, but only by the
    ///    surplus above `minTotal`;
    /// 4. still over: move quantity from the most expensive variable to the
    ///    cheapest one with room, which keeps the total and lowers the cost.
    ///
    /// Each limit is aimed at from a hair inside (1e-9 relative): feasibility
    /// is checked strictly, and a point repaired exactly onto the boundary can
    /// land 1e-15 outside it by rounding. When the constraints cannot all be
    /// met within the bounds the result is as close as these steps get, and it
    /// is reported infeasible like any other.
    fn repair_point(&self, x: &Array1<f64>) -> Array1<f64> {
        let (lo, hi) = (self.lower, self.upper);
        let mut y = x.mapv(|v| if v.is_nan() { lo } else { v.clamp(lo, hi) });
        let n = self.dim.min(y.len());
        let costs: Vec<f64> = (0..n).map(|i| self.costs.get(i).copied().unwrap_or(1.0)).collect();
        let inside = |limit: f64| 1e-9 * limit.abs().max(1.0);
        let cost_of = |y: &Array1<f64>| (0..n).map(|i| y[i] * costs[i]).sum::<f64>();
        let by_cost = |descending: bool| {
            let mut order: Vec<usize> = (0..n).collect();
            order.sort_by(|&a, &b| {
                let o = costs[a].total_cmp(&costs[b]).then(a.cmp(&b));
                if descending { o.reverse() } else { o }
            });
            order
        };

        if let Some(min_total) = self.min_total {
            let mut short = min_total + inside(min_total) - y.sum();
            for i in by_cost(false) {
                if short <= 0.0 {
                    break;
                }
                let d = (hi - y[i]).min(short).max(0.0);
                y[i] += d;
                short -= d;
            }
        }

        if let Some(budget) = self.budget {
            let target = budget - inside(budget);
            let mut over = cost_of(&y) - target;
            if over > 0.0 {
                let mut surplus = self
                    .min_total
                    .map_or(f64::INFINITY, |m| (y.sum() - m - inside(m)).max(0.0));
                for i in by_cost(true) {
                    if over <= 0.0 || surplus <= 0.0 {
                        break;
                    }
                    if costs[i] <= 0.0 {
                        continue;
                    }
                    let d = (y[i] - lo).min(surplus).min(over / costs[i]).max(0.0);
                    y[i] -= d;
                    surplus -= d;
                    over -= d * costs[i];
                }
                // Each step saturates a variable or closes the gap, so 2n
                // steps are enough; the cap is a guard against rounding.
                for _ in 0..(2 * n + 2) {
                    if over <= 0.0 {
                        break;
                    }
                    let from = by_cost(true).into_iter().find(|&i| y[i] > lo);
                    let to = by_cost(false).into_iter().find(|&j| y[j] < hi);
                    let (Some(i), Some(j)) = (from, to) else { break };
                    let saving = costs[i] - costs[j];
                    if saving <= 0.0 {
                        break;
                    }
                    let d = (y[i] - lo).min(hi - y[j]).min(over / saving).max(0.0);
                    if d <= 0.0 {
                        break;
                    }
                    y[i] -= d;
                    y[j] += d;
                    over -= d * saving;
                }
            }
        }
        y
    }
}

impl MultiObjectiveProblem for GraphOptimizationProblem {
    fn num_objectives(&self) -> usize {
        self.multi_costs.len()
    }

    fn objectives(&self, variables: &Array1<f64>) -> Vec<f64> {
        let mut results = Vec::with_capacity(self.multi_costs.len());
        for costs in &self.multi_costs {
            let mut sum = 0.0;
            for i in 0..self.dim {
                sum += variables[i] * costs[i];
            }
            results.push(sum);
        }
        results
    }

    /// The budget and minimum-total violation, as one constraint (OPT-10).
    /// Without it the multi-objective solvers ran with no constraint at all:
    /// a budget was only checked after the run, to report `feasible`.
    fn penalties(&self, variables: &Array1<f64>) -> Vec<f64> {
        vec![Problem::penalty(self, variables)]
    }

    fn dim(&self) -> usize { self.dim }
    fn bounds(&self) -> (Array1<f64>, Array1<f64>) {
        (
            Array1::from_elem(self.dim, self.lower),
            Array1::from_elem(self.dim, self.upper)
        )
    }

    fn can_repair(&self) -> bool {
        true
    }

    fn repair(&self, variables: &Array1<f64>) -> Option<Array1<f64>> {
        Some(self.repair_point(variables))
    }
}

/// Algorithm operator: CALL algo.pageRank(...)
/// The five subgraph samplers behind `algo.sample.*` (ML-03, #1720).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SubgraphMethod {
    ForestFire,
    Snowball,
    EgoNetwork,
    RandomWalk,
    Stratified,
}

pub struct AlgorithmOperator {
    /// Procedure name
    name: String,
    /// Arguments
    pub(super) args: Vec<crate::query::ast::Expression>,
    /// Result records
    pub(super) results: Vec<Record>,
    /// Current index
    current: usize,
    /// Whether algorithm has run
    executed: bool,
    /// `YIELD col AS alias` renames, source column -> alias.
    ///
    /// The operator binds the column names each algorithm produces (`node`,
    /// `score`, `community`, ...). Without these the aliases parsed fine and
    /// bound nothing, so `YIELD node AS a ... RETURN a` failed VariableNotBound
    /// while `... RETURN count(*)` succeeded -- the form looked supported right
    /// up to the point of using it (samyama-graph#1318).
    aliases: Vec<(String, String)>,
    /// Whether the algorithm took its graph from the projection `graph` named
    /// (ALGO-05). Checked after it runs, so a `graph` an algorithm never asked
    /// for is refused instead of silently ignored. A `Cell` because the view
    /// is handed out from `&self`.
    pub(super) projection_used: std::cell::Cell<bool>,
    /// Called as `gds.<name>.mutate`: answer with GDS's one summary row
    /// rather than the per-node rows (ALGO-06, #2263).
    gds_mutate_summary: bool,
}

/// The graph an algorithm runs on: built for this call, or a named projection's.
///
/// Dereferences to the view, so every algorithm takes `&view` as before and
/// cannot tell the two apart -- which is the point: a projection must give the
/// same answer the view it was built from would.
pub(crate) enum AlgoView {
    /// Built from the store for this call, dropped after it.
    Built(crate::algo::GraphView),
    /// A projection's view, shared; it outlives a refresh or drop that happens
    /// while the algorithm runs.
    Projected(std::sync::Arc<crate::algo::GraphView>),
}

impl std::ops::Deref for AlgoView {
    type Target = crate::algo::GraphView;

    fn deref(&self) -> &Self::Target {
        match self {
            AlgoView::Built(view) => view,
            AlgoView::Projected(view) => view,
        }
    }
}

impl AlgorithmOperator {
    /// Every algorithm this operator dispatches, read from the catalog.
    ///
    /// `Unknown algorithm: algo.bfs` gave the caller nothing to go on -- the
    /// name they wanted (`algo.shortestPath`) is not guessable from it, and
    /// the procedures do not share an argument shape either, so even the right
    /// name fails on the first attempt. The list used to be typed here by hand
    /// and had fallen to 11 of the names that dispatch; reading the catalog
    /// keeps it whole as algorithms are added. The argument shapes that list
    /// carried are kept for those 11, and the endpoint has the rest.
    fn available() -> String {
        const SIGNATURES: &[(&str, &str)] = &[
            ("pageRank", "pageRank({config})"),
            ("shortestPath", "shortestPath(source, target)"),
            ("weightedPath", "weightedPath(source, target, weightProperty)"),
            ("maxFlow", "maxFlow(source, sink [, capacityProperty])"),
            ("mst", "mst([weightProperty])"),
            ("cdlp", "cdlp([label, edgeType, config])"),
            ("lcc", "lcc([label, edgeType])"),
            ("wcc", "wcc()"),
            ("scc", "scc()"),
            ("triangleCount", "triangleCount()"),
            ("or.solve", "or.solve({config})"),
        ];
        let names: Vec<&str> = crate::query::executor::algorithm_catalog::ALGORITHM_CATALOG
            .iter()
            .map(|e| {
                let name = e.name.strip_prefix("algo.").unwrap_or(e.name);
                SIGNATURES
                    .iter()
                    .find(|(n, _)| *n == name)
                    .map_or(name, |(_, sig)| *sig)
            })
            .collect();
        format!(
            "{} (arguments and columns: GET /api/algorithms/catalog)",
            names.join(", ")
        )
    }

    /// Error for a procedure name that does not dispatch, naming what does.
    fn unknown_algorithm(name: &str) -> ExecutionError {
        let hint = match name.to_lowercase().replace("algo.", "").as_str() {
            "bfs" | "breadthfirstsearch" => " -- for an unweighted path, use algo.shortestPath",
            "dijkstra" | "shortestpathweighted" => " -- for a weighted path, use algo.weightedPath",
            "pagerank2" | "prank" => " -- did you mean algo.pageRank?",
            // `louvain` and `labelPropagation` used to be redirected here.
            // Both now dispatch -- louvain is implemented, labelPropagation
            // routes to cdlp -- so the redirect is dead and would be wrong:
            // it would tell a caller that a procedure they can call does not
            // exist. A hint outlives the gap it was written for unless it is
            // removed with the fix.
            "connectedcomponents" | "components" => " -- use algo.wcc or algo.scc",
            _ => "",
        };
        ExecutionError::unknown_algorithm(format!(
            "Unknown algorithm: {name}{hint}. Available: {}",
            Self::available()
        ))
    }

    pub fn new(name: String, args: Vec<crate::query::ast::Expression>) -> Self {
        Self { name, args, results: Vec::new(), current: 0, executed: false,
               aliases: Vec::new(), projection_used: std::cell::Cell::new(false),
               gds_mutate_summary: false }
    }

    /// Answer as `gds.<name>.mutate` does: one summary row (ALGO-06, #2263).
    pub fn with_gds_mutate_summary(mut self) -> Self {
        self.gds_mutate_summary = true;
        self
    }

    /// Record the `YIELD` aliases so the produced records carry them.
    pub fn with_aliases(mut self, items: &[crate::query::ast::YieldItem]) -> Self {
        self.aliases = items
            .iter()
            .filter_map(|i| i.alias.clone().map(|a| (i.name.clone(), a)))
            .collect();
        self
    }

    /// Rename the bound columns to their aliases, once, after the algorithm has
    /// produced its records.
    ///
    /// Applied here rather than in each of the sixty-odd `execute_*` functions:
    /// they all bind their own column names and every one of them would have to
    /// remember. A rename at the single point they converge on cannot be
    /// forgotten by the next algorithm added.
    /// The next result row, if any, moving past it.
    fn next_result(&mut self) -> Option<Record> {
        let record = self.results.get(self.current).cloned()?;
        self.current += 1;
        Some(record)
    }

    fn apply_yield_aliases(&mut self) {
        if self.aliases.is_empty() {
            return;
        }
        for record in &mut self.results {
            for (from, to) in &self.aliases {
                if let Some(value) = record.get(from).cloned() {
                    record.bind(to.clone(), value);
                }
            }
        }
    }


    /// Refuse a config key the algorithm does not read.
    ///
    /// Every algorithm's config parser asks the map for the keys it knows and
    /// ignores the rest, so `algo.pageRank({writeProperty: 'pr'})` is accepted,
    /// streams, writes nothing, and reports success -- and so is
    /// `{iteratons: 100}`, which runs at the default and says nothing
    /// (samyama-graph#1316). A request the engine discards should not look like
    /// a request it honoured.
    ///
    /// The allowed list is the keys the function actually reads. `writeProperty`
    /// is accepted by every algorithm that can store one value per node, and
    /// validated in `write_back_plan` (ALGO-06); `mutate` is refused with the
    /// reason: a graph projection (ALGO-05) holds topology and one weight, and
    /// has nowhere yet to keep a property an algorithm writes into it.
    /// `graph` is accepted everywhere and checked by the projection checks.
    /// Every solver `or.solve` can actually run.
    ///
    /// Fourteen of the twenty-nine in `samyama-optimization` used to be absent
    /// from the dispatch while shipping in the crate, so a caller asking for
    /// `PSO` got Jaya under a `PSO` label. The list is here rather than implied
    /// by a `match`, so the refusal message and the dispatch cannot drift
    /// apart (#1341).
    const SOLVERS: &'static [&'static str] = &[
        "Rao1", "Rao2", "Rao3", "QORao", "TLBO", "ITLBO", "GOTLBO", "MOTLBO",
        "Jaya", "QOJaya", "SAMPJaya", "EHRJaya",
        "BMR", "BWR", "BMWR", "MOBMWR",
        "PSO", "DE", "LSHADE", "CMAES", "GA", "SA", "ABC", "GSA", "HS", "FPA",
        "Firefly", "Cuckoo", "GWO", "Bat",
        "NSGA2", "MORaoDE", "SPEA2", "MOEAD", "SAPHR",
    ];

    /// The subset of `SOLVERS` that optimise more than one objective.
    ///
    /// A multi-objective algorithm is routed to the Pareto branch whatever the
    /// caller's cost count, which is what the two hardcoded names in the route
    /// condition used to do for `NSGA2` and `MOTLBO` alone (#1499). Naming the
    /// set once means a new multi-objective solver is routed by being added
    /// here rather than by remembering to edit an `||` chain — the omission
    /// that made `MOBMWR` and `MORaoDE` report a dispatch bug.
    pub(super) const MULTI_OBJECTIVE_SOLVERS: &'static [&'static str] =
        &["MOTLBO", "MOBMWR", "NSGA2", "MORaoDE", "SPEA2", "MOEAD"];

    /// Procedures that need `&mut GraphStore`, and the refusal the read path owes
    /// a caller who asks for one there.
    ///
    /// One list, read by everything that has to agree about it: the read path's
    /// refusal below, [`AlgorithmOperator::is_mutating`], and — the reason it is
    /// public — `Query::is_write()`, which decides which executor a statement
    /// reaches. Those had drifted: the operator knew `or.solve` writes and the
    /// router classified by clause only, so every `CALL algo.or.solve(...)` was
    /// routed to the read executor and refused. All 31 solvers were unreachable
    /// from HTTP and RESP while working in-process (#1468).
    ///
    /// A second hand-maintained list is how the two drifted in the first place,
    /// so a procedure added here is routed correctly the same day.
    pub const MUTATING_PROCEDURES: &'static [(&'static str, &'static str)] = &[
        ("or.solve", "algo.or.solve requires write access (MutQueryExecutor)"),
        (
            "fastrp",
            "algo.fastRP requires write access (MutQueryExecutor): it writes the embedding as a node property",
        ),
        (
            "node2vec",
            "algo.node2vec requires write access (MutQueryExecutor): it writes the embedding as a node property",
        ),
    ];

    /// The refusal for a mutating procedure asked of the read executor, or `None`
    /// if the procedure does not write. Matched on the canonical name, so
    /// `algo.or.solve`, `samyama.OR.Solve` and a bare `or.solve` answer alike.
    pub fn mutating_procedure_refusal(name: &str) -> Option<&'static str> {
        let canonical = Self::canonical_name(name);
        Self::MUTATING_PROCEDURES
            .iter()
            .find(|(proc_name, _)| *proc_name == canonical)
            .map(|(_, why)| *why)
    }

    /// Does a `CALL` to this procedure name write to the graph?
    pub fn procedure_is_mutating(name: &str) -> bool {
        Self::mutating_procedure_refusal(name).is_some()
    }

    /// The config key that asks an algorithm to store its result on each node
    /// (ALGO-06, #1683): `CALL algo.pageRank({writeProperty: 'rank'})`.
    pub const WRITE_PROPERTY_KEY: &'static str = "writeProperty";

    /// The config key naming a graph projection to run on (ALGO-05, #1681):
    /// `CALL algo.pageRank({graph: 'social'})`.
    pub const GRAPH_KEY: &'static str = "graph";

    /// The config key that asks an algorithm to keep its result in the graph
    /// projection it ran on, and nowhere else: GDS's mutate mode (ALGO-06,
    /// #2263). `CALL algo.pageRank({graph: 'social', mutateProperty: 'rank'})`.
    pub const MUTATE_PROPERTY_KEY: &'static str = "mutateProperty";

    /// The procedure that reads a mutated property back out of a projection:
    /// `CALL algo.graph.nodeProperty('social', 'rank') YIELD node, value`.
    /// Not an algorithm, so it is not in the catalogue; matched on the
    /// canonical name before dispatch.
    const PROJECTION_NODE_PROPERTY: &'static str = "graph.nodeproperty";
    /// The config key that keeps an algorithm's state with the graph between
    /// calls and updates it from what was added (ALGO-14, #1697):
    /// `CALL algo.pageRank({incremental: true})`. Read by `algo.pageRank`,
    /// `algo.wcc` and `algo.degree`; see `crate::algo::incremental`.
    pub const INCREMENTAL_KEY: &'static str = "incremental";

    /// Whether this call asked for `incremental: true`.
    ///
    /// The value must be a boolean: `incremental: 'yes'` is refused rather
    /// than read as false and run from scratch, which would look like it
    /// worked. A projection is refused alongside it: a projection is fixed
    /// when it is made, and the incremental state follows the live graph, so
    /// the two would answer about different graphs.
    fn incremental_requested(&self) -> ExecutionResult<bool> {
        let mut on = false;
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                match m.get(Self::INCREMENTAL_KEY) {
                    None => {}
                    Some(PropertyValue::Boolean(b)) => on = *b,
                    Some(other) => {
                        return Err(ExecutionError::bad_argument(format!(
                            "{}: `{}` must be true or false, got {other:?}",
                            self.name,
                            Self::INCREMENTAL_KEY
                        )))
                    }
                }
            }
        }
        if on && Self::config_has_key(&self.args, Self::GRAPH_KEY) {
            return Err(ExecutionError::bad_argument(format!(
                "{}: `{}` follows the live graph and a graph projection is fixed when it \
                 is made, so `{}` and `{}` cannot be given together",
                self.name,
                Self::INCREMENTAL_KEY,
                Self::INCREMENTAL_KEY,
                Self::GRAPH_KEY
            )));
        }
        Ok(on)
    }

    /// The query error for a failed incremental call, worded as the plain
    /// call's errors are: a deadline stop is still `Query timed out`.
    fn incremental_failed(&self, e: crate::algo::incremental::IncrementalError) -> ExecutionError {
        use crate::algo::incremental::IncrementalError as E;
        match e {
            // `Query cancelled` or `Query timed out`, as every other
            // algorithm stop is worded (ALGO-12, #1693).
            E::ViewStopped(s) => ExecutionError::RuntimeError(format!(
                "{}: {} stopped building its graph view after {} of {} nodes",
                stop_reason(),
                self.name, s.done, s.total
            )),
            E::RunStopped(s) => ExecutionError::RuntimeError(format!(
                "{}: {} stopped after {} of {} sweeps",
                stop_reason(),
                self.name, s.done, s.total
            )),
            E::Damping(d) => ExecutionError::bad_argument(format!(
                "{}: with `{}: true`, damping must be above 0 and below 1, got {d}",
                self.name,
                Self::INCREMENTAL_KEY
            )),
        }
    }

    /// Algorithms that cannot run on a projection, and why. A projection keeps
    /// topology and one weight; these read more of the graph than that, or no
    /// graph view at all. Matched on the canonical name.
    const NOT_ON_A_PROJECTION: &'static [(&'static str, &'static str)] = &[
        ("temporalreachability", "it reads each relationship's time, which a projection does not keep"),
        ("propagationranking", "it reads each relationship's time, which a projection does not keep"),
        ("temporalshortestpath", "it reads each relationship's time, which a projection does not keep"),
        ("symptomexplanation", "it reads each relationship's time, which a projection does not keep"),
        ("pca", "it reads node properties, which a projection does not keep"),
        ("or.solve", "it optimises over node properties, not over a graph view"),
        ("split", "it can read node properties (time, source), which a projection does not keep"),
        ("traintestsplit", "it can read node properties (time, source), which a projection does not keep"),
        ("splitleakage", "it reads the stored split from node properties, which a projection does not keep"),
        ("leakagecheck", "it reads the stored split from node properties, which a projection does not keep"),
        ("sample.stratified", "it groups nodes by their labels, which a projection does not keep"),
        ("stratifiedsample", "it groups nodes by their labels, which a projection does not keep"),
        ("stratifiedsampling", "it groups nodes by their labels, which a projection does not keep"),
        ("contamination", "it compares node text properties, which a projection does not keep"),
        ("ngramoverlap", "it compares node text properties, which a projection does not keep"),
        ("contaminationcheck", "it compares node text properties, which a projection does not keep"),
        ("or.constrainedshortestpath", "it reads two relationship properties, a cost and a resource, and a projection keeps one weight"),
        ("or.shortestpathwithconstraints", "it reads two relationship properties, a cost and a resource, and a projection keeps one weight"),
        ("or.lp", "it solves the linear program in its config and reads no graph"),
        ("or.milp", "it solves the linear program in its config and reads no graph"),
        ("or.linearprogram", "it solves the linear program in its config and reads no graph"),
        ("or.remediationcut", "it reads a cost on nodes as well as on relationships, and a projection keeps neither node properties nor which relationships have no cost"),
        ("or.facilitylocation", "it reads labelled nodes and their properties, which a projection does not keep"),
        ("or.pmedian", "it reads labelled nodes and their properties, which a projection does not keep"),
        ("or.setcover", "it reads labelled nodes and their properties, which a projection does not keep"),
        ("or.maxcoverage", "it reads labelled nodes and their properties, which a projection does not keep"),
        ("or.assignment", "it reads labelled nodes and relationship properties, which a projection does not keep"),
        ("or.mincostflow", "it reads node supplies and two relationship properties, which a projection does not keep"),
    ];

    /// The projection `graph` names, or `None` when the call names none.
    fn requested_projection(
        &self,
        store: &GraphStore,
    ) -> ExecutionResult<Option<std::sync::Arc<crate::graph::projection::GraphProjection>>> {
        let mut name = None;
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                match m.get(Self::GRAPH_KEY) {
                    None => {}
                    Some(PropertyValue::String(n)) if !n.trim().is_empty() => name = Some(n.clone()),
                    Some(other) => {
                        return Err(ExecutionError::bad_argument(format!(
                            "{}: `{}` must be a graph projection's name, got {other:?}",
                            self.name,
                            Self::GRAPH_KEY
                        )))
                    }
                }
            }
        }
        let Some(name) = name else {
            return Ok(None);
        };
        match store.graph_projections.get(&name) {
            Some(projection) => Ok(Some(projection)),
            None => Err(ExecutionError::bad_argument(format!(
                "{}: {}",
                self.name,
                crate::graph::projection::ProjectionError::NotFound(name)
            ))),
        }
    }

    /// Refuse `graph` on an algorithm in [`Self::NOT_ON_A_PROJECTION`], before
    /// it runs.
    fn check_projection_support(&self) -> ExecutionResult<()> {
        if !Self::config_has_key(&self.args, Self::GRAPH_KEY) {
            return Ok(());
        }
        let canonical = Self::canonical_name(&self.name);
        match Self::NOT_ON_A_PROJECTION.iter().find(|(name, _)| *name == canonical) {
            Some((_, why)) => Err(ExecutionError::bad_argument(format!(
                "{} cannot run on a graph projection: {why}",
                self.name
            ))),
            None => Ok(()),
        }
    }

    /// After the algorithm ran: a `graph` it never took a view from is an
    /// error, not a silent no-op. Catches an algorithm missing from
    /// [`Self::NOT_ON_A_PROJECTION`], including one added later.
    pub(super) fn check_projection_used(&self) -> ExecutionResult<()> {
        if Self::config_has_key(&self.args, Self::GRAPH_KEY) && !self.projection_used.get() {
            Err(ExecutionError::bad_argument(format!(
                "{} does not build a graph view, so `{}` cannot apply to it",
                self.name,
                Self::GRAPH_KEY
            )))
        } else {
            Ok(())
        }
    }

    /// The graph for this call: the projection `graph` names, or a view built
    /// from the store with these filters, exactly as before projections.
    ///
    /// A projection already fixes the nodes, relationships and weight, so a
    /// filter given alongside `graph` is refused rather than quietly ignored or
    /// quietly applied to a different graph than the one named.
    fn view(
        &self,
        store: &GraphStore,
        label: Option<&str>,
        edge_type: Option<&str>,
        weight_property: Option<&str>,
    ) -> ExecutionResult<AlgoView> {
        let Some(projection) = self.requested_projection(store)? else {
            let view = crate::algo::build_view_with(store, label, edge_type, weight_property, &VIEW_PROGRESS)
                .map_err(|stopped| ExecutionError::RuntimeError(format!(
                    "{}: {} stopped building its graph view after {} of {} nodes",
                    stop_reason(), self.name, stopped.done, stopped.total
                )))?;
            return Ok(AlgoView::Built(view));
        };
        let given: Vec<&str> = [("a label", label), ("a relationship type", edge_type), ("a weight", weight_property)]
            .into_iter()
            .filter_map(|(what, value)| value.map(|_| what))
            .collect();
        if !given.is_empty() {
            return Err(ExecutionError::bad_argument(format!(
                "{}: the graph projection `{}` already decides the nodes, relationships and weight \
                 the algorithm sees, so {} cannot also be given",
                self.name,
                projection.name,
                given.join(" and ")
            )));
        }
        self.projection_used.set(true);
        Ok(AlgoView::Projected(std::sync::Arc::clone(&projection.view)))
    }

    /// Does this `CALL` write to the graph, given its arguments as well as its
    /// name?
    ///
    /// A name alone is not enough any more: `algo.pageRank()` reads and
    /// `algo.pageRank({writeProperty: 'rank'})` writes. `Query::is_write()`
    /// asks this, so a write-back call is routed to the write executor (and
    /// persisted, and refused by `GRAPH.RO_QUERY` and `read_only`) the same as
    /// a `SET`. Any `writeProperty`, even an invalid one, counts: the refusal
    /// for an invalid one then comes from the write path, with its reason,
    /// instead of a read executor saying only that it cannot write.
    ///
    /// An embedding procedure with `write: false` streams (#1736), so it reads
    /// -- unless it also names a `writeProperty`, which is then refused on the
    /// write path for asking both.
    pub fn call_writes(name: &str, args: &[Expression]) -> bool {
        (Self::procedure_is_mutating(name) && !Self::embedding_streams(name, args))
            || Self::config_has_key(args, Self::WRITE_PROPERTY_KEY)
            // Mutate changes no data, but it changes a projection that later
            // queries read, as `REFRESH GRAPH PROJECTION` does, and takes the
            // same path.
            || Self::config_has_key(args, Self::MUTATE_PROPERTY_KEY)
            || crate::query::executor::cascade_call::SimulateCascadeOperator::call_writes(
                name, args,
            )
    }

    /// Whether any literal config map among `args` holds `key`.
    ///
    /// Config is read from literal maps only, everywhere in this operator, so
    /// this sees exactly what the algorithm will see.
    fn config_has_key(args: &[Expression], key: &str) -> bool {
        args.iter().any(|arg| {
            matches!(arg, Expression::Literal(PropertyValue::Map(m)) if m.contains_key(key))
        })
    }

    /// Every algorithm that returns exactly one value per node, by canonical
    /// name and alias, and the column whose value `writeProperty` stores.
    ///
    /// The names are the dispatch's own spellings. Paths, pairs, node sets and
    /// whole-graph numbers are deliberately absent: they have no single value
    /// for a node to hold. `fastRP` and `node2vec` are absent too, because
    /// they write their own embedding. Public so the write-back tests drive
    /// every entry rather than a copy of the list.
    pub const WRITE_BACK: &'static [(&'static [&'static str], &'static str)] = &[
        (&["pagerank"], "score"),
        (&["articlerank"], "score"),
        (&["katz", "katzcentrality"], "score"),
        (&["personalizedpagerank", "personalisedpagerank"], "score"),
        (&["degree", "degreecentrality"], "score"),
        (&["closeness", "closenesscentrality"], "score"),
        (&["betweenness", "betweennesscentrality"], "score"),
        (&["harmonic", "harmoniccentrality"], "score"),
        (&["eigenvector", "eigenvectorcentrality"], "score"),
        (&["kcore", "corenumber"], "score"),
        (&["averageneighbordegree", "averageneighbourdegree"], "score"),
        (&["wcc"], "componentId"),
        (&["scc"], "componentId"),
        (&["cdlp", "labelpropagation"], "communityId"),
        (&["louvain"], "communityId"),
        (&["lcc"], "coefficient"),
        (&["squareclustering"], "coefficient"),
        (&["eccentricity"], "eccentricity"),
        (&["bipartite", "bipartitesets"], "side"),
        (&["colouring", "coloring", "greedycolouring"], "colour"),
        (&["effectivesize"], "value"),
        (&["constraint", "burtconstraint"], "value"),
        (&["bellmanford"], "distance"),
        (&["split", "traintestsplit"], "split"),
    ];

    /// Whether this algorithm can run on a named projection: not one of
    /// [`Self::NOT_ON_A_PROJECTION`]. For the catalogue (#2013).
    pub fn runs_on_projection(name: &str) -> bool {
        let canonical = Self::canonical_name(name);
        !Self::NOT_ON_A_PROJECTION.iter().any(|(n, _)| *n == canonical)
    }

    /// [`Self::write_back_column`] by procedure name, for the catalogue (#2013).
    pub fn write_back_column_for(name: &str) -> Option<&'static str> {
        Self::write_back_column(&Self::canonical_name(name))
    }

    /// The column `writeProperty` stores for this canonical name, if any.
    fn write_back_column(canonical: &str) -> Option<&'static str> {
        Self::WRITE_BACK
            .iter()
            .find(|(names, _)| names.contains(&canonical))
            .map(|(_, column)| *column)
    }

    /// The property to write and the column it comes from, when this call
    /// asks for a write-back; `None` when it does not.
    ///
    /// Refused, before anything runs, when the request cannot be honoured: a
    /// `writeProperty` that is not a non-empty string, a GDS `.stream` call
    /// (stream mode does not write), and an algorithm with no one value per
    /// node. Each of those used to be accepted by some algorithm and ignored.
    fn write_back_plan(&self) -> ExecutionResult<Option<(String, &'static str)>> {
        if Self::procedure_is_mutating(&self.name) {
            return Ok(None);
        }
        let mut requested = None;
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                match m.get(Self::WRITE_PROPERTY_KEY) {
                    None => {}
                    Some(PropertyValue::String(p)) if !p.trim().is_empty() => {
                        requested = Some(p.clone())
                    }
                    Some(other) => {
                        return Err(ExecutionError::bad_argument(format!(
                            "{}: `{}` must be a non-empty property name, got {other:?}",
                            self.name,
                            Self::WRITE_PROPERTY_KEY
                        )))
                    }
                }
            }
        }
        let Some(property) = requested else {
            return Ok(None);
        };
        let lower = self.name.to_lowercase();
        if lower.starts_with("gds.") && lower.ends_with(&format!(".{}", Self::GDS_STREAMING_MODE)) {
            return Err(ExecutionError::bad_argument(format!(
                "`{}` is a stream call, and GDS's stream mode does not write. Call `algo.{}` with \
                 `{}` to store the result on each node.",
                self.name,
                Self::canonical_name(&self.name),
                Self::WRITE_PROPERTY_KEY
            )));
        }
        match Self::write_back_column(&Self::canonical_name(&self.name)) {
            Some(column) => Ok(Some((property, column))),
            None => Err(ExecutionError::bad_argument(format!(
                "{} does not support `{}`: it does not return one value per node, so there is \
                 no value to store on each node. Write its rows yourself with SET.",
                self.name,
                Self::WRITE_PROPERTY_KEY
            ))),
        }
    }

    /// The projection, property and column for a mutate-mode call; `None`
    /// when it is not one.
    ///
    /// Refused before anything runs when it cannot be honoured: a
    /// `mutateProperty` that is not a non-empty string, no `graph` to keep it
    /// in (mutate is projection-only, so without one there is nowhere for it
    /// to go), `writeProperty` alongside it (two modes at once), a GDS
    /// `.stream` call, and an algorithm with no one value per node.
    fn mutate_plan(&self) -> ExecutionResult<Option<(String, String, &'static str)>> {
        if Self::procedure_is_mutating(&self.name) {
            // fastRP, node2vec and or.solve write the store by design. The key
            // is allowed for every algorithm, so without this it would be
            // accepted here and quietly ignored.
            if Self::config_has_key(&self.args, Self::MUTATE_PROPERTY_KEY) {
                return Err(ExecutionError::bad_argument(format!(
                    "{} does not support `{}`: it writes its result to the nodes in the store, \
                     not into a projection",
                    self.name,
                    Self::MUTATE_PROPERTY_KEY
                )));
            }
            return Ok(None);
        }
        let config_string = |key: &str| -> ExecutionResult<Option<String>> {
            let mut found = None;
            for arg in &self.args {
                if let Expression::Literal(PropertyValue::Map(m)) = arg {
                    match m.get(key) {
                        None => {}
                        Some(PropertyValue::String(p)) if !p.trim().is_empty() => {
                            found = Some(p.clone())
                        }
                        Some(other) => {
                            return Err(ExecutionError::bad_argument(format!(
                                "{}: `{key}` must be a non-empty name, got {other:?}",
                                self.name
                            )))
                        }
                    }
                }
            }
            Ok(found)
        };
        let Some(property) = config_string(Self::MUTATE_PROPERTY_KEY)? else {
            return Ok(None);
        };
        let Some(graph) = config_string(Self::GRAPH_KEY)? else {
            return Err(ExecutionError::bad_argument(format!(
                "{}: `{}` keeps the result in a graph projection, and no projection is named. \
                 Add `{}: '<name>'` (CREATE GRAPH PROJECTION makes one), or use `{}` to store \
                 it on the nodes instead.",
                self.name,
                Self::MUTATE_PROPERTY_KEY,
                Self::GRAPH_KEY,
                Self::WRITE_PROPERTY_KEY
            )));
        };
        if Self::config_has_key(&self.args, Self::WRITE_PROPERTY_KEY) {
            return Err(ExecutionError::bad_argument(format!(
                "{}: `{}` and `{}` are two modes; pick one. `{}` stores the result on the nodes, \
                 `{}` only in the projection.",
                self.name,
                Self::WRITE_PROPERTY_KEY,
                Self::MUTATE_PROPERTY_KEY,
                Self::WRITE_PROPERTY_KEY,
                Self::MUTATE_PROPERTY_KEY
            )));
        }
        let lower = self.name.to_lowercase();
        if lower.starts_with("gds.") && lower.ends_with(&format!(".{}", Self::GDS_STREAMING_MODE)) {
            return Err(ExecutionError::bad_argument(format!(
                "`{}` is a stream call, and GDS's stream mode does not mutate. Call \
                 `gds.{}.mutate` or `algo.{}` with `{}`.",
                self.name,
                Self::canonical_name(&self.name),
                Self::canonical_name(&self.name),
                Self::MUTATE_PROPERTY_KEY
            )));
        }
        match Self::write_back_column(&Self::canonical_name(&self.name)) {
            Some(column) => Ok(Some((graph, property, column))),
            None => Err(ExecutionError::bad_argument(format!(
                "{} does not support `{}`: it does not return one value per node, so there is \
                 no value for each node of the projection to hold.",
                self.name,
                Self::MUTATE_PROPERTY_KEY
            ))),
        }
    }

    /// Keep each result row's `column` value in projection `graph` as its
    /// node property `property`. The store is not touched.
    ///
    /// The same per-row checks as `write_back`: every row names a node, has
    /// the column, holds a property value, and no node appears twice.
    fn mutate(&self, store: &GraphStore, graph: &str, property: &str, column: &str) -> ExecutionResult<()> {
        let mut values = std::collections::BTreeMap::new();
        for record in &self.results {
            let id = match record.get("node") {
                Some(Value::Node(id, _)) | Some(Value::NodeRef(id)) => *id,
                _ => {
                    return Err(ExecutionError::RuntimeError(format!(
                        "{}: a result row has no `node` to keep `{property}` for",
                        self.name
                    )))
                }
            };
            let value = match record.get(column) {
                Some(Value::Property(p)) => p.clone(),
                Some(Value::Null) => PropertyValue::Null,
                None => {
                    return Err(ExecutionError::RuntimeError(format!(
                        "{}: a result row has no `{column}` column to keep as `{property}`",
                        self.name
                    )))
                }
                Some(other) => {
                    return Err(ExecutionError::RuntimeError(format!(
                        "{}: `{column}` is not a property value ({other:?}), so it cannot be \
                         kept as `{property}`",
                        self.name
                    )))
                }
            };
            if values.insert(id.as_u64(), value).is_some() {
                return Err(ExecutionError::RuntimeError(format!(
                    "{}: node {} appears in two result rows, so `{property}` has no single \
                     value to hold",
                    self.name,
                    id.as_u64()
                )));
            }
        }
        store
            .graph_projections
            .mutate(graph, property, values)
            .map(|_| ())
            .map_err(|e| ExecutionError::bad_argument(format!("{}: {e}", self.name)))
    }

    /// `algo.graph.nodeProperty(graph, property)`: a node property mutate mode
    /// kept in a projection, one row per node, in node id order. A node
    /// deleted from the store since has no row: there is nothing to bind.
    fn execute_projection_node_property(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let call = "algo.graph.nodeProperty";
        let names: Vec<String> = self
            .args
            .iter()
            .filter_map(|a| match a {
                Expression::Literal(PropertyValue::String(s)) => Some(s.clone()),
                _ => None,
            })
            .collect();
        if self.args.len() != 2 || names.len() != 2 {
            return Err(ExecutionError::bad_argument(format!(
                "{call} takes (graph, property): the projection's name and the property a \
                 `{}` call kept in it, both strings",
                Self::MUTATE_PROPERTY_KEY
            )));
        }
        let values = store
            .graph_projections
            .node_property(&names[0], &names[1])
            .map_err(|e| ExecutionError::bad_argument(format!("{call}: {e}")))?;
        for (&id, value) in values.iter() {
            let nid = NodeId::new(id);
            let Some(node) = store.get_node(nid) else { continue };
            let mut rec = Record::new();
            rec.bind("node".to_string(), Value::Node(nid, Box::new(node.clone())));
            rec.bind("value".to_string(), Value::Property(value.clone()));
            self.results.push(rec);
        }
        Ok(())
    }

    /// Store each result row's `column` value on its node as `property`.
    ///
    /// Runs after the algorithm has finished, so the result is computed from
    /// the graph as it was and is never read back mid-way. Each value goes
    /// through `set_node_property`, the call `SET` makes, so indexes,
    /// constraints, the write log and the statement's undo all apply: a
    /// value the store refuses (a unique constraint, say) fails the statement,
    /// and the statement is undone whole, with no node half-written.
    ///
    /// A null value removes the property, as `SET n.p = null` does: a node
    /// with no eccentricity keeps no stale one from an earlier run.
    ///
    /// The `node` values in the rows are then re-read with their properties,
    /// so a row's node carries what was written, `RETURN node` as well as
    /// `RETURN node.<property>`.
    pub(super) fn write_back(
        &mut self,
        store: &mut GraphStore,
        tenant_id: &str,
        property: &str,
        column: &str,
    ) -> ExecutionResult<()> {
        let mut written = std::collections::HashSet::new();
        for record in &self.results {
            let id = match record.get("node") {
                Some(Value::Node(id, _)) | Some(Value::NodeRef(id)) => *id,
                _ => {
                    return Err(ExecutionError::RuntimeError(format!(
                        "{}: a result row has no `node` to write `{property}` on",
                        self.name
                    )))
                }
            };
            let value = match record.get(column) {
                Some(Value::Property(p)) => p.clone(),
                Some(Value::Null) => PropertyValue::Null,
                // A missing column is a `WRITE_BACK` entry naming the wrong
                // one. Writing null for it would remove the property from
                // every node, silently, so it is refused instead.
                None => {
                    return Err(ExecutionError::RuntimeError(format!(
                        "{}: a result row has no `{column}` column to store as `{property}`",
                        self.name
                    )))
                }
                Some(other) => {
                    return Err(ExecutionError::RuntimeError(format!(
                        "{}: `{column}` is not a property value ({other:?}), so it cannot be \
                         stored as `{property}`",
                        self.name
                    )))
                }
            };
            if !written.insert(id) {
                return Err(ExecutionError::RuntimeError(format!(
                    "{}: node {} appears in two result rows, so `{property}` has no single \
                     value to hold",
                    self.name,
                    id.as_u64()
                )));
            }
            store
                .set_node_property(tenant_id, id, property, value)
                .map_err(|e| {
                    ExecutionError::GraphError(format!(
                        "{}: failed to write `{property}` on node {}: {e}",
                        self.name,
                        id.as_u64()
                    ))
                })?;
        }
        for record in &mut self.results {
            if let Some(Value::Node(id, _)) = record.get("node").cloned() {
                if let Some(node) = store.get_node(id) {
                    // `get_node` alone carries no properties (they live in
                    // the property store), so they are merged in, as `MATCH`
                    // does when it returns a node.
                    let mut node = node.clone();
                    node.properties = store.node_properties_merged(id);
                    record.bind("node".to_string(), Value::Node(id, Box::new(node)));
                }
            }
        }
        Ok(())
    }

    /// Is this a name `or.solve` will run, rather than quietly substitute?
    pub(super) fn is_known_solver(name: &str) -> bool {
        Self::SOLVERS.iter().any(|s| s.eq_ignore_ascii_case(name))
    }

    pub(super) fn reject_unknown_config_keys(
        args: &[Expression],
        call: &str,
        allowed: &[&str],
    ) -> ExecutionResult<()> {
        for arg in args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                // `writeProperty` is every write-back algorithm's key, and
                // `write_back_plan` has already refused it where it cannot
                // be honoured, so it is not repeated in each list.
                let mut unknown: Vec<&String> = m
                    .keys()
                    .filter(|k| {
                        k.as_str() != Self::WRITE_PROPERTY_KEY
                            && k.as_str() != Self::MUTATE_PROPERTY_KEY
                            && k.as_str() != Self::GRAPH_KEY
                            && !allowed.contains(&k.as_str())
                    })
                    .collect();
                unknown.sort();
                if let Some(first) = unknown.first() {
                    return Err(ExecutionError::bad_argument(format!(
                        "{call}: unknown config key `{first}`{}. This algorithm reads: {}. \
                         Keys it does not read were previously accepted and ignored, so a \
                         request like `iteratons` looked like it worked.{}",
                        if unknown.len() > 1 {
                            format!(" (and {} more: {})", unknown.len() - 1,
                                    unknown[1..].iter().map(|k| k.as_str())
                                        .collect::<Vec<_>>().join(", "))
                        } else {
                            String::new()
                        },
                        allowed.join(", "),
                        if unknown.iter().any(|k| k.starts_with("mutate")) {
                            " Mutate mode's key is `mutateProperty`, with `graph` naming the \
                             projection to keep the result in."
                        } else {
                            ""
                        },
                    )));
                }
            }
        }
        Ok(())
    }

    fn execute_pagerank(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        Self::reject_unknown_config_keys(&self.args, "pageRank", &["damping", "incremental", "iterations"])?;
        let incremental = self.incremental_requested()?;
        if incremental && Self::config_has_key(&self.args, "iterations") {
            return Err(ExecutionError::bad_argument(format!(
                "{}: `iterations` has no meaning with `{}: true`, which updates its scores \
                 until every residual is below {} rather than for a number of iterations",
                self.name,
                Self::INCREMENTAL_KEY,
                crate::algo::RESIDUAL_TOLERANCE
            )));
        }
        // Arguments: (label?, edge_type?, config_map?)
        let mut label = None;
        let mut edge_type = None;
        let mut config = crate::algo::PageRankConfig::default();

        if self.args.len() > 0 {
            if let Expression::Literal(PropertyValue::String(s)) = &self.args[0] {
                label = Some(s.clone());
            }
        }
        if self.args.len() > 1 {
            if let Expression::Literal(PropertyValue::String(s)) = &self.args[1] {
                edge_type = Some(s.clone());
            }
        }
        
        // Parse optional config map
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::Integer(i)) = m.get("iterations") {
                    config.iterations = *i as usize;
                }
                if let Some(PropertyValue::Float(f)) = m.get("damping") {
                    config.damping_factor = *f;
                }
            }
        }

        if incremental {
            let (scores, _) = crate::algo::incremental::page_rank(
                store,
                label.as_deref(),
                edge_type.as_deref(),
                config.damping_factor,
                &VIEW_PROGRESS,
                &RUN_PROGRESS,
            )
            .map_err(|e| self.incremental_failed(e))?;
            return self.push_pagerank_rows(store, scores);
        }

        // Build view and run
        let view = self.view(store, label.as_deref(), edge_type.as_deref(), None)?;
        let scores = crate::algo::page_rank_with(&view, config, &RUN_PROGRESS)
            .map_err(|stopped| algorithm_stopped("algo.pageRank", "iterations", stopped))?;
        self.push_pagerank_rows(store, scores)
    }

    /// One `(node, score)` row per scored node, highest score first.
    fn push_pagerank_rows(
        &mut self,
        store: &GraphStore,
        scores: impl IntoIterator<Item = (u64, f64)>,
    ) -> ExecutionResult<()> {
        // Convert to records. One per node, with a copy of the node, so on a
        // large graph this is not free either: checked like the iterations.
        for (i, (algo_id, score)) in scores.into_iter().enumerate() {
            if i % 4096 == 0 {
                check_deadline()?;
            }
            let node_id = NodeId::new(algo_id);
            let mut record = Record::new();
            if let Some(node) = store.get_node(node_id) {
                record.bind("node".to_string(), Value::Node(node_id, Box::new(node.clone())));
                record.bind("score".to_string(), Value::Property(PropertyValue::Float(score)));
                self.results.push(record);
            }
        }
        
        // Score descending, then node id -- see `sort_results_deterministically`.
        self.sort_results_deterministically(|r| {
            std::cmp::Reverse(ordered_float(r, "score"))
        });

        Ok(())
    }

    fn execute_shortest_path(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        // Arguments: (source_node, target_node, config?)
        if self.args.len() < 2 {
            return Err(ExecutionError::RuntimeError("shortestPath requires source and target".to_string()));
        }

        let source_id = match &self.args[0] {
            Expression::Literal(PropertyValue::Integer(id)) => *id as u64,
            _ => return Err(ExecutionError::TypeError("Source must be integer ID".to_string())),
        };

        let target_id = match &self.args[1] {
            Expression::Literal(PropertyValue::Integer(id)) => *id as u64,
            _ => return Err(ExecutionError::TypeError("Target must be integer ID".to_string())),
        };

        let mut weight_prop = None;
        if self.args.len() > 2 {
            if let Expression::Literal(PropertyValue::Map(m)) = &self.args[2] {
                if let Some(PropertyValue::String(s)) = m.get("weight_property") {
                    weight_prop = Some(s.clone());
                }
            }
        }
        
        // Build view
        let view = self.view(store, None, None, weight_prop.as_deref())?;
        
        // Run Algorithm
        let result = if let Some(prop) = weight_prop.as_deref() {
            Self::refuse_negative_weights(&view, "shortestPath", prop)?;
            // The library refuses too now, so the guard above is belt and
            // braces rather than the only thing standing there (#1303).
            crate::algo::dijkstra(&view, source_id, target_id)
                .map_err(|e| ExecutionError::RuntimeError(format!("shortestPath: {e}")))?
        } else {
            crate::algo::bfs(&view, source_id, target_id)
        };

        if let Some(result) = result {
             let mut record = Record::new();
             record.bind("cost".to_string(), Value::Property(PropertyValue::Float(result.cost)));
             
             // Construct path list
             let mut path_nodes = Vec::new();
             for nid_u64 in result.path {
                 path_nodes.push(PropertyValue::Integer(nid_u64 as i64));
             }
             record.bind("path".to_string(), Value::Property(PropertyValue::Array(path_nodes)));
             
             self.results.push(record);
        }

        Ok(())
    }

    fn execute_wcc(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        // `startTime` and `timeProperty` were allowed here and read by nothing,
        // so `{label: ...}` and `{startTime: ...}` both ran on the whole graph
        // and reported success -- the silent drop `reject_unknown_config_keys`
        // exists to refuse. The filters are read from the map as well as
        // positionally, as the centrality procedures read them.
        Self::reject_unknown_config_keys(&self.args, "wcc", &["edgeType", "incremental", "label"])?;
        // Arguments: (label?, edge_type?) or ({label, edgeType})
        let mut label = None;
        let mut edge_type = None;

        if self.args.len() > 0 {
            if let Expression::Literal(PropertyValue::String(s)) = &self.args[0] {
                label = Some(s.clone());
            }
        }
        if self.args.len() > 1 {
            if let Expression::Literal(PropertyValue::String(s)) = &self.args[1] {
                edge_type = Some(s.clone());
            }
        }
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::String(v)) = m.get("label") {
                    label = Some(v.clone());
                }
                if let Some(PropertyValue::String(v)) = m.get("edgeType") {
                    edge_type = Some(v.clone());
                }
            }
        }

        if self.incremental_requested()? {
            let (components, _) =
                crate::algo::incremental::wcc(store, label.as_deref(), edge_type.as_deref(), &VIEW_PROGRESS)
                    .map_err(|e| self.incremental_failed(e))?;
            return self.push_component_rows(store, components);
        }

        // Build view and run WCC
        let view = self.view(store, label.as_deref(), edge_type.as_deref(), None)?;
        // Labels by dense index: the rows are built straight from them, so
        // the two maps `weakly_connected_components` returns are not built.
        let labels = crate::algo::weakly_connected_component_labels(&view);
        let rows = labels.into_iter().enumerate().map(|(i, c)| (view.index_to_node[i], c));
        self.push_component_rows(store, rows)
    }

    /// One `(node, componentId)` row per node, by component then node id.
    fn push_component_rows(
        &mut self,
        store: &GraphStore,
        components: impl IntoIterator<Item = (u64, usize)>,
    ) -> ExecutionResult<()> {
        for (node_id, component_id) in components {
            let nid = NodeId::new(node_id);
            let mut record = Record::new();
            if let Some(node) = store.get_node(nid) {
                record.bind("node".to_string(), Value::Node(nid, Box::new(node.clone())));
                record.bind("componentId".to_string(), Value::Property(PropertyValue::Integer(component_id as i64)));
                self.results.push(record);
            }
        }
        
        // Component id, then node id.
        self.sort_results_deterministically(|r| {
            r.get("componentId").and_then(|v| v.as_property()).and_then(|p| p.as_integer())
                .unwrap_or(i64::MAX)
        });

        Ok(())
    }

    /// CALL algo.cdlp(label?, edge_type?, {maxIterations}?) YIELD node, communityId
    ///
    /// Community detection by label propagation (LDBC CDLP). CPU-first; routes to the
    /// GPU automatically above the size threshold when built with `--features gpu`.
    /// Shared setup for the temporal primitives: build the view, collect the
    /// aligned edge times, and read the optional `{label, edgeType, timeProperty}`
    /// config.
    ///
    /// One place, because four algorithms reading the same config four times
    /// is four places for them to disagree about what `timeProperty` means.
    fn temporal_setup(
        &self,
        store: &GraphStore,
    ) -> ExecutionResult<(crate::algo::GraphView, crate::algo::TemporalEdges)> {
        let (mut label, mut edge_type, mut time_prop) = (None, None, None);
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::String(v)) = m.get("label") {
                    label = Some(v.clone());
                }
                if let Some(PropertyValue::String(v)) = m.get("edgeType") {
                    edge_type = Some(v.clone());
                }
                if let Some(PropertyValue::String(v)) = m.get("timeProperty") {
                    time_prop = Some(v.clone());
                }
            }
        }
        let (view, times) = crate::algo::build_temporal_view(
            store, label.as_deref(), edge_type.as_deref(), time_prop.as_deref(),
        );
        let edges = crate::algo::TemporalEdges::new(&view, times)
            .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;
        Ok((view, edges))
    }

    /// The node id in argument `i`, resolved to a dense view index.
    fn temporal_node_arg(
        &self,
        view: &crate::algo::GraphView,
        i: usize,
        what: &str,
    ) -> ExecutionResult<usize> {
        let raw = match self.args.get(i) {
            Some(Expression::Literal(PropertyValue::Integer(n))) => *n as u64,
            _ => {
                return Err(ExecutionError::RuntimeError(format!(
                    "{}() requires {what} as argument {} (a node id)",
                    self.name,
                    i + 1
                )))
            }
        };
        view.node_to_index.get(&raw).copied().ok_or_else(|| {
            // Not silently empty. A node id outside the projected subgraph is
            // almost always a `label` filter that excluded it, and answering
            // "nothing is reachable" would send the caller looking at the
            // wrong thing.
            ExecutionError::RuntimeError(format!(
                "node {raw} is not in the projected graph -- check the `label` \
                 and `edgeType` filters"
            ))
        })
    }

    /// The `startTime` from the config map, or `i64::MIN` for "from the
    /// beginning".
    fn temporal_start(&self) -> i64 {
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                match m.get("startTime") {
                    Some(PropertyValue::Integer(t)) => return *t,
                    Some(PropertyValue::DateTime(ms)) => return *ms,
                    _ => {}
                }
            }
        }
        i64::MIN
    }

    /// `algo.temporalReachability(source, {..})` and `algo.propagationRanking`.
    ///
    /// The same traversal under two names, because they answer two questions
    /// an operator asks differently: *what can this reach in time* and *what
    /// does this break, and in what order*. The ranking column is the
    /// difference, and it is the reason the second exists.
    fn execute_temporal_reachability(
        &mut self,
        store: &GraphStore,
        ranked: bool,
    ) -> ExecutionResult<()> {
        let (view, times) = self.temporal_setup(store)?;
        let source = self.temporal_node_arg(&view, 0, "a source")?;
        let reached = crate::algo::temporal_reachability(
            &view, &times, &[source], self.temporal_start(),
        )
        .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;

        for (rank, r) in reached.into_iter().enumerate() {
            let mut record = Record::new();
            let nid = NodeId::new(r.node);
            match store.get_node(nid) {
                Some(n) => record.bind("node".to_string(), Value::Node(nid, Box::new(n.clone()))),
                None => record.bind("node".to_string(), Value::NodeRef(nid)),
            }
            record.bind("time".to_string(), Value::Property(PropertyValue::Integer(r.arrival)));
            // The walk that got there that early. `node` and `time` say a
            // service broke and when; `path` is the only column that says why,
            // which is what ALGO-15 asks of a causal primitive.
            record.bind("path".to_string(), temporal_path_value(&r.path));
            // The times alongside, as `temporalShortestPath` already yields
            // them. Without these the path is a claim a caller has to take on
            // trust; with them they can check it against their own edges.
            record.bind("times".to_string(), temporal_times_value(&r.path));
            if ranked {
                record.bind(
                    "rank".to_string(),
                    Value::Property(PropertyValue::Integer(rank as i64 + 1)),
                );
            }
            self.results.push(record);
        }
        Ok(())
    }

    /// `algo.temporalShortestPath(source, target, {..})` -- earliest arrival.
    //
    // (`temporal_path_value` lives at module scope, below the operator.)
    fn execute_temporal_shortest_path(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let (view, times) = self.temporal_setup(store)?;
        let source = self.temporal_node_arg(&view, 0, "a source")?;
        let target = self.temporal_node_arg(&view, 1, "a target")?;
        let found = crate::algo::temporal_shortest_path(
            &view, &times, source, target, self.temporal_start(),
        )
        .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;

        // No time-respecting route is *no rows*, not an error and not a row of
        // nulls: it is the ordinary answer to "can this have caused that".
        if let Some(path) = found {
            let mut record = Record::new();
            record.bind(
                "path".to_string(),
                Value::Property(PropertyValue::Array(
                    path.nodes
                        .iter()
                        .map(|n| PropertyValue::Integer(*n as i64))
                        .collect(),
                )),
            );
            record.bind(
                "times".to_string(),
                Value::Property(PropertyValue::Array(
                    path.edge_times.iter().map(|t| PropertyValue::Integer(*t)).collect(),
                )),
            );
            record.bind("arrival".to_string(), Value::Property(PropertyValue::Integer(path.arrival)));
            self.results.push(record);
        }
        Ok(())
    }

    /// `algo.symptomExplanation([[node, seenAt], ...], {..})`.
    ///
    /// The backward direction, and the one an operator actually starts from:
    /// a page listing broken services and a time for each.
    fn execute_symptom_explanation(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let (view, times) = self.temporal_setup(store)?;
        let list = match self.args.first() {
            Some(Expression::Literal(PropertyValue::Array(a))) => a.clone(),
            _ => {
                return Err(ExecutionError::bad_argument(format!(
                    "{}() requires a list of [nodeId, seenAt] pairs as its first argument",
                    self.name
                )))
            }
        };
        let mut symptoms = Vec::with_capacity(list.len());
        for item in &list {
            let PropertyValue::Array(pair) = item else {
                return Err(ExecutionError::RuntimeError(
                    "each symptom must be a [nodeId, seenAt] pair".to_string(),
                ));
            };
            let (Some(PropertyValue::Integer(id)), Some(PropertyValue::Integer(at))) =
                (pair.first(), pair.get(1))
            else {
                return Err(ExecutionError::RuntimeError(
                    "each symptom must be a [nodeId, seenAt] pair of integers".to_string(),
                ));
            };
            let idx = view.node_to_index.get(&(*id as u64)).copied().ok_or_else(|| {
                ExecutionError::RuntimeError(format!(
                    "symptom node {id} is not in the projected graph"
                ))
            })?;
            symptoms.push((idx, *at));
        }

        let ranked = crate::algo::symptom_explanation(&view, &times, &symptoms)
            .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;
        for e in ranked {
            let mut record = Record::new();
            let nid = NodeId::new(e.node);
            match store.get_node(nid) {
                Some(n) => record.bind("node".to_string(), Value::Node(nid, Box::new(n.clone()))),
                None => record.bind("node".to_string(), Value::NodeRef(nid)),
            }
            record.bind(
                "explains".to_string(),
                Value::Property(PropertyValue::Integer(e.symptoms_explained as i64)),
            );
            record.bind(
                "onset".to_string(),
                Value::Property(PropertyValue::Integer(e.latest_onset)),
            );
            // The walk to the symptom whose constraint set that onset. A
            // candidate may explain five symptoms by five walks; this is the
            // binding one, so the path and the onset describe the same
            // journey rather than two different ones.
            match &e.supporting_path {
                Some(p) => {
                    record.bind("path".to_string(), temporal_path_value(p));
                    record.bind("times".to_string(), temporal_times_value(p));
                }
                None => {
                    record.bind("path".to_string(), Value::Property(PropertyValue::Null));
                    record.bind("times".to_string(), Value::Property(PropertyValue::Null));
                }
            }
            self.results.push(record);
        }
        Ok(())
    }

    /// Sort results by a key, always breaking ties on the node id.
    ///
    /// Every algorithm here sorts its output, and every one of them sorted on
    /// a key that is **not unique**: a component id, a community id, a score
    /// that ties. `sort_by` is free to leave equal keys in any arrangement, so
    /// the order within a tie came from whatever map iteration produced the
    /// rows, and two runs of the same query over the same graph returned the
    /// same answers in a different order.
    ///
    /// A single run always *looks* sorted, which is why five algorithms
    /// carried this and a comment saying "for deterministic output" (#1019).
    ///
    /// LANG-14 is "same query + same data => identical ordered output". This
    /// is the one place that has to be right for all of them.
    fn sort_results_deterministically<K, F>(&mut self, key: F)
    where
        K: PartialOrd,
        F: Fn(&Record) -> K,
    {
        self.results.sort_by(|a, b| {
            let node = |r: &Record| -> u64 {
                r.get("node").and_then(|v| v.node_id()).map(|n| n.as_u64()).unwrap_or(0)
            };
            key(a)
                .partial_cmp(&key(b))
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| node(a).cmp(&node(b)))
        });
    }

    /// Which centrality to compute. One dispatch, three algorithms, because
    /// they differ only in the scoring function and sharing the projection
    /// keeps them from disagreeing about what the graph is.
    fn execute_centrality(
        &mut self,
        store: &GraphStore,
        which: Centrality,
    ) -> ExecutionResult<()> {
        // Only degree has an incremental form: the others' scores depend on
        // paths through the whole graph, which one new relationship can change
        // anywhere.
        let keys: &[&str] = match which {
            Centrality::Degree => &["edgeType", "incremental", "label", "undirected"],
            Centrality::Betweenness => &["edgeType", "label", "samplingSeed", "samplingSize", "undirected"],
            _ => &["edgeType", "label", "undirected"],
        };
        Self::reject_unknown_config_keys(&self.args, &self.name, keys)?;
        let incremental = self.incremental_requested()?;
        let sampling = match which {
            Centrality::Betweenness => self.betweenness_sampling()?,
            _ => None,
        };
        let (mut label, mut edge_type, mut undirected) = (None, None, None);
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::String(v)) = m.get("label") {
                    label = Some(v.clone());
                }
                if let Some(PropertyValue::String(v)) = m.get("edgeType") {
                    edge_type = Some(v.clone());
                }
                if let Some(PropertyValue::Boolean(b)) = m.get("undirected") {
                    undirected = Some(*b);
                }
            }
        }
        // The first positional string is a label, as the other algorithms take
        // it, so `algo.betweenness('Person')` works like `algo.pageRank('Person')`.
        if label.is_none() {
            if let Some(Expression::Literal(PropertyValue::String(s))) = self.args.first() {
                label = Some(s.clone());
            }
        }
        if incremental {
            // `undirected` is accepted and, as in the plain call, changes
            // nothing: degree is in plus out either way.
            let (mut scores, _) =
                crate::algo::incremental::degree(store, label.as_deref(), edge_type.as_deref(), &VIEW_PROGRESS)
                    .map_err(|e| self.incremental_failed(e))?;
            // `ranked`'s order: score descending, then node id.
            scores.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal).then(a.0.cmp(&b.0)));
            self.push_centrality_rows(store, scores);
            return Ok(());
        }
        let view = self.view(store, label.as_deref(), edge_type.as_deref(), None)?;
        // Undirected by default: centrality on a social or dependency graph is
        // almost always asked of the undirected reading, and a caller who
        // wants the directed one says so. Stated here because the two give
        // different answers and neither is wrong.
        let und = undirected.unwrap_or(true);
        let scores = match which {
            Centrality::Degree => crate::algo::degree_centrality(&view, und),
            Centrality::Closeness => crate::algo::closeness_centrality(&view, und),
            Centrality::Betweenness => match sampling {
                None => crate::algo::betweenness_centrality(&view, und),
                Some((sources, seed)) => {
                    crate::algo::betweenness_centrality_sampled_with(&view, und, sources, seed, &RUN_PROGRESS)
                        .map_err(|stopped| algorithm_stopped("algo.betweenness", "sources", stopped))?
                }
            },
            Centrality::Harmonic => crate::algo::harmonic_centrality(&view, und),
            Centrality::CoreNumber => {
                crate::algo::core_number(&view, und).iter().map(|&c| c as f64).collect()
            }
            Centrality::Eigenvector => {
                // No convergence is an error, not a plausible vector. A
                // non-converged iterate is still normalised and the right
                // shape, so returning it would publish a number that means
                // nothing -- and a graph with no edges has no principal
                // eigenvector at all.
                crate::algo::eigenvector_centrality(&view, und, 1000, 1e-10).ok_or_else(|| {
                    ExecutionError::RuntimeError(
                        "eigenvector centrality did not converge in 1000 iterations; \
                         the graph may have no principal eigenvector (no edges, or a \
                         disconnected structure). Try algo.pageRank, which damps."
                            .to_string(),
                    )
                })?
            }
        };
        self.push_centrality_rows(store, crate::algo::ranked(&view, &scores));
        Ok(())
    }

    /// `samplingSize` and `samplingSeed` from `algo.betweenness`'s config, or
    /// `None` for the exact score (ALGO-07, #1685).
    ///
    /// A seed without a size is refused: it would read as a sampled run and be
    /// an exact one, which on a large graph is the difference between minutes
    /// and never.
    fn betweenness_sampling(&self) -> ExecutionResult<Option<(usize, u64)>> {
        let bad = |message: String| Err(ExecutionError::bad_argument(format!("algo.betweenness(): {message}")));
        let (mut size, mut seed) = (None, None);
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                match m.get("samplingSize") {
                    None => {}
                    Some(PropertyValue::Integer(k)) if *k >= 1 => size = Some(*k as usize),
                    Some(other) => return bad(format!("`samplingSize` must be an integer of at least 1, got {other:?}")),
                }
                match m.get("samplingSeed") {
                    None => {}
                    Some(PropertyValue::Integer(s)) => seed = Some(*s as u64),
                    Some(other) => return bad(format!("`samplingSeed` must be an integer, got {other:?}")),
                }
            }
        }
        match (size, seed) {
            (None, Some(_)) => bad("`samplingSeed` needs `samplingSize`; without it every node is a source".to_string()),
            (size, seed) => Ok(size.map(|k| (k, seed.unwrap_or(BETWEENNESS_SEED)))),
        }
    }

    /// One `(node, score)` row per entry, in the order given.
    fn push_centrality_rows(&mut self, store: &GraphStore, ranked: Vec<(u64, f64)>) {
        for (node_id, score) in ranked {
            let mut record = Record::new();
            let nid = NodeId::new(node_id);
            match store.get_node(nid) {
                Some(n) => record.bind("node".to_string(), Value::Node(nid, Box::new(n.clone()))),
                None => record.bind("node".to_string(), Value::NodeRef(nid)),
            }
            record.bind("score".to_string(), Value::Property(PropertyValue::Float(score)));
            self.results.push(record);
        }
    }

    /// `algo.jaccard({limit: 10})` and friends.
    ///
    /// Two shapes in one entry point, because a caller wants one of two
    /// questions answered and they take different arguments:
    ///
    ///   * with two node ids -- *how similar are these two?* -- one row.
    ///   * without -- *which unconnected pairs are most likely?* -- the top
    ///     `limit`, default 100.
    ///
    /// The ranking form excludes pairs that are **already connected**. Link
    /// prediction predicts links, and a list whose top entries are pairs
    /// already joined answers a question nobody asked.
    fn execute_link_prediction(
        &mut self,
        store: &GraphStore,
        which: crate::algo::LinkScore,
    ) -> ExecutionResult<()> {
        Self::reject_unknown_config_keys(&self.args, &self.name, &["edgeType", "label", "limit"])?;
        let (mut label, mut edge_type, mut limit) = (None, None, 100usize);
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::String(v)) = m.get("label") {
                    label = Some(v.clone());
                }
                if let Some(PropertyValue::String(v)) = m.get("edgeType") {
                    edge_type = Some(v.clone());
                }
                if let Some(PropertyValue::Integer(n)) = m.get("limit") {
                    limit = (*n).max(0) as usize;
                }
            }
        }
        let view = self.view(store, label.as_deref(), edge_type.as_deref(), None)?;

        let ids: Vec<u64> = self
            .args
            .iter()
            .filter_map(|a| match a {
                Expression::Literal(PropertyValue::Integer(n)) => Some(*n as u64),
                _ => None,
            })
            .collect();

        let mut bind = |rec: &mut Record, key: &str, id: u64| {
            let nid = NodeId::new(id);
            match store.get_node(nid) {
                Some(n) => rec.bind(key.to_string(), Value::Node(nid, Box::new(n.clone()))),
                None => rec.bind(key.to_string(), Value::NodeRef(nid)),
            }
        };

        if ids.len() >= 2 {
            let idx = |raw: u64| -> ExecutionResult<usize> {
                view.node_to_index.get(&raw).copied().ok_or_else(|| {
                    ExecutionError::RuntimeError(format!(
                        "node {raw} is not in the projected graph -- check the \
                         `label` and `edgeType` filters"
                    ))
                })
            };
            let (u, v) = (idx(ids[0])?, idx(ids[1])?);
            let score = crate::algo::score_one(&view, which, u, v).ok_or_else(|| {
                ExecutionError::RuntimeError("node index out of range".to_string())
            })?;
            let mut rec = Record::new();
            bind(&mut rec, "node1", ids[0]);
            bind(&mut rec, "node2", ids[1]);
            rec.bind("score".to_string(), Value::Property(PropertyValue::Float(score)));
            self.results.push(rec);
            return Ok(());
        }

        for p in crate::algo::predict_links(&view, which, limit) {
            let mut rec = Record::new();
            bind(&mut rec, "node1", p.a);
            bind(&mut rec, "node2", p.b);
            rec.bind("score".to_string(), Value::Property(PropertyValue::Float(p.score)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// The config keys every literal map argument holds, merged.
    fn config_map(&self) -> std::collections::HashMap<String, PropertyValue> {
        let mut out = std::collections::HashMap::new();
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                out.extend(m.iter().map(|(k, v)| (k.clone(), v.clone())));
            }
        }
        out
    }

    /// A string config value, or `None` when absent; anything else is refused.
    fn config_string(
        cfg: &std::collections::HashMap<String, PropertyValue>,
        call: &str,
        key: &str,
    ) -> ExecutionResult<Option<String>> {
        match cfg.get(key) {
            None | Some(PropertyValue::Null) => Ok(None),
            Some(PropertyValue::String(s)) if !s.trim().is_empty() => Ok(Some(s.clone())),
            Some(other) => Err(ExecutionError::bad_argument(format!(
                "{call}: `{key}` must be a non-empty string, got {other:?}"
            ))),
        }
    }

    /// `strategy`, required and one of the known ones. `random` is a split
    /// (the negative control) but has no boundary for the leakage check to test.
    fn split_strategy(
        cfg: &std::collections::HashMap<String, PropertyValue>,
        call: &str,
        allow_random: bool,
    ) -> ExecutionResult<String> {
        let known: &[&str] = if allow_random {
            &["entity", "community", "time", "source", "random"]
        } else {
            &["entity", "community", "time", "source"]
        };
        let strategy = Self::config_string(cfg, call, "strategy")?
            .map(|s| s.to_ascii_lowercase())
            .ok_or_else(|| {
                ExecutionError::bad_argument(format!(
                    "{call}: `strategy` is required: one of {}",
                    known.join(", ")
                ))
            })?;
        if !known.contains(&strategy.as_str()) {
            return Err(ExecutionError::bad_argument(format!(
                "{call}: unknown strategy `{strategy}`; expected one of {}{}",
                known.join(", "),
                if strategy == "random" {
                    ". A random split keeps nothing together, so there is no boundary to \
                     check it against: check it with the strategy it should have respected \
                     (entity, community, time or source) to measure the leak it makes"
                } else {
                    ""
                }
            )));
        }
        Ok(strategy)
    }

    /// A sortable time from a property: a number, or a date/datetime as epoch
    /// milliseconds. `true` marks a temporal value, so the two are not mixed.
    /// A time of day has no date and so no place on a timeline; it is refused.
    fn split_time_key(value: &PropertyValue) -> Option<(bool, f64)> {
        match value {
            PropertyValue::Integer(i) => Some((false, *i as f64)),
            PropertyValue::Float(f) if !f.is_nan() => Some((false, *f)),
            PropertyValue::Date(_)
            | PropertyValue::DateTime(_)
            | PropertyValue::LocalDateTime { .. }
            | PropertyValue::ZonedDateTime { .. } => {
                value.as_epoch_millis().map(|ms| (true, ms as f64))
            }
            _ => None,
        }
    }

    /// `property` read from every node in the view, refusing loudly when any
    /// node lacks it: a node with no timestamp or source cannot be placed, and
    /// dropping it silently would make the split smaller than the caller thinks.
    fn split_property_values(
        store: &GraphStore,
        view: &crate::algo::GraphView,
        call: &str,
        strategy: &str,
        property: &str,
    ) -> ExecutionResult<Vec<(u64, PropertyValue)>> {
        let mut ids = view.index_to_node.clone();
        ids.sort_unstable();
        let mut out = Vec::with_capacity(ids.len());
        let mut missing = Vec::new();
        for id in ids {
            match store.node_property(NodeId::new(id), property) {
                Some(v) if !matches!(v, PropertyValue::Null) => out.push((id, v)),
                _ => missing.push(id),
            }
        }
        if !missing.is_empty() {
            return Err(ExecutionError::bad_argument(format!(
                "{call}: {strategy} reads `{property}` from every node, and {} of {} \
                 node(s) have none (first: {:?}). Narrow the nodes with `label`, or set the \
                 property, so none is left out without anyone noticing",
                missing.len(),
                missing.len() + out.len(),
                &missing[..missing.len().min(5)]
            )));
        }
        Ok(out)
    }

    /// The times of every node, all numbers or all dates.
    fn split_times(
        values: &[(u64, PropertyValue)],
        call: &str,
        property: &str,
    ) -> ExecutionResult<Vec<(u64, f64)>> {
        let mut kind = None;
        let mut out = Vec::with_capacity(values.len());
        for (id, v) in values {
            let Some((temporal, t)) = Self::split_time_key(v) else {
                return Err(ExecutionError::bad_argument(format!(
                    "{call}: `{property}` on node {id} is {v:?}; a time split needs a number \
                     or a date/datetime on every node"
                )));
            };
            if *kind.get_or_insert(temporal) != temporal {
                return Err(ExecutionError::bad_argument(format!(
                    "{call}: `{property}` mixes numbers and dates (node {id}), which have no \
                     common order"
                )));
            }
            out.push((*id, t));
        }
        Ok(out)
    }

    /// A group key for a source value, keeping types apart: `1` and `'1'`
    /// are different sources.
    fn split_group_key(v: &PropertyValue) -> String {
        format!("{v:?}")
    }

    /// `algo.split({strategy, ...})` -- a train/validation/test split that
    /// keeps whole groups on one side of the boundary (ML-05, #1730).
    ///
    /// One row per node: `node`, `split` (`train`/`val`/`test`, or
    /// `train`/`test` for two ratios) and `group` -- the entity component,
    /// community, source value or time that decided it (null for `random`).
    /// `writeProperty` stores `split` on each node, which is what
    /// `algo.splitLeakage` reads back.
    fn execute_split(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        const CALL: &str = "algo.split";
        Self::reject_unknown_config_keys(
            &self.args,
            CALL,
            &[
                "edgeType", "label", "property", "ratios", "seed", "strategy",
            ],
        )?;
        let cfg = self.config_map();
        let strategy = Self::split_strategy(&cfg, CALL, true)?;
        let ratios: Vec<f64> = match cfg.get("ratios") {
            None => vec![0.8, 0.1, 0.1],
            Some(v) => {
                let items = v.as_list_items().unwrap_or_default();
                let nums: Vec<f64> = items
                    .iter()
                    .filter_map(|x| match x {
                        PropertyValue::Integer(i) => Some(*i as f64),
                        PropertyValue::Float(f) => Some(*f),
                        _ => None,
                    })
                    .collect();
                let sum: f64 = nums.iter().sum();
                if !(2..=3).contains(&items.len())
                    || nums.len() != items.len()
                    || nums.iter().any(|r| !r.is_finite() || *r < 0.0)
                    || (sum - 1.0).abs() > 1e-6
                    || nums[0] <= 0.0
                {
                    return Err(ExecutionError::bad_argument(format!(
                        "{CALL}: `ratios` must be [train, test] or [train, val, test]: \
                         non-negative numbers summing to 1, with train above 0; got {v:?}"
                    )));
                }
                nums
            }
        };
        let seed = match cfg.get("seed") {
            None => 42u64,
            Some(PropertyValue::Integer(n)) => *n as u64,
            Some(other) => {
                return Err(ExecutionError::bad_argument(format!(
                    "{CALL}: `seed` must be an integer, got {other:?}"
                )))
            }
        };
        let label = Self::config_string(&cfg, CALL, "label")?;
        let edge_type = Self::config_string(&cfg, CALL, "edgeType")?;
        let property = Self::config_string(&cfg, CALL, "property")?;
        if strategy == "entity" && edge_type.is_none() {
            return Err(ExecutionError::bad_argument(format!(
                "{CALL}: strategy `entity` needs `edgeType`, the relationship that links two \
                 records of one entity (SAME_AS, say). Without it every relationship would \
                 count as \"same entity\" and the split would keep whole connected components \
                 together"
            )));
        }
        let needs_property = strategy == "time" || strategy == "source";
        if needs_property != property.is_some() {
            return Err(ExecutionError::bad_argument(if needs_property {
                format!("{CALL}: strategy `{strategy}` needs `property`, the node property holding each record's {}",
                    if strategy == "time" { "timestamp" } else { "source" })
            } else {
                format!("{CALL}: strategy `{strategy}` does not read `property`; only time and source do")
            }));
        }
        let view = self.view(store, label.as_deref(), edge_type.as_deref(), None)?;

        // Groups, each sorted, ordered by their smallest node so the seed alone
        // decides placement; and each node's `group` value.
        let mut group_value: std::collections::HashMap<u64, PropertyValue> = Default::default();
        let grouped = |mut groups: Vec<Vec<u64>>| {
            for g in &mut groups {
                g.sort_unstable();
            }
            groups.sort_unstable_by_key(|g| g[0]);
            groups
        };
        let assigned: Vec<(u64, usize)> = match strategy.as_str() {
            "random" => {
                let groups = grouped(view.index_to_node.iter().map(|&n| vec![n]).collect());
                crate::algo::assign_groups(&groups, &ratios, seed)
            }
            "entity" => {
                let wcc = crate::algo::weakly_connected_components(&view);
                let groups = grouped(wcc.components.into_values().collect());
                for (i, g) in groups.iter().enumerate() {
                    for &n in g {
                        group_value.insert(n, PropertyValue::Integer(i as i64));
                    }
                }
                crate::algo::assign_groups(&groups, &ratios, seed)
            }
            "community" => {
                let comms = crate::algo::louvain(&view, 20);
                let mut by: std::collections::BTreeMap<usize, Vec<u64>> = Default::default();
                for (n, c) in crate::algo::with_ids(&view, &comms) {
                    group_value.insert(n, PropertyValue::Integer(c as i64));
                    by.entry(c).or_default().push(n);
                }
                crate::algo::assign_groups(&grouped(by.into_values().collect()), &ratios, seed)
            }
            "source" => {
                let property = property.as_deref().unwrap_or_default();
                let values = Self::split_property_values(
                    store,
                    &view,
                    CALL,
                    &format!("strategy `{strategy}`"),
                    property,
                )?;
                let mut by: std::collections::BTreeMap<String, Vec<u64>> = Default::default();
                for (n, v) in values {
                    by.entry(Self::split_group_key(&v)).or_default().push(n);
                    group_value.insert(n, v);
                }
                crate::algo::assign_groups(&grouped(by.into_values().collect()), &ratios, seed)
            }
            _ => {
                // time
                let property = property.as_deref().unwrap_or_default();
                let values = Self::split_property_values(
                    store,
                    &view,
                    CALL,
                    &format!("strategy `{strategy}`"),
                    property,
                )?;
                let times = Self::split_times(&values, CALL, property)?;
                group_value.extend(values);
                crate::algo::time_split(&times, &ratios)
            }
        };

        let names = crate::algo::split_names(ratios.len());
        let mut assigned = assigned;
        assigned.sort_unstable();
        for (id, s) in assigned {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", id);
            rec.bind(
                "split".to_string(),
                Value::Property(PropertyValue::String(names[s].to_string())),
            );
            rec.bind(
                "group".to_string(),
                Value::Property(group_value.remove(&id).unwrap_or(PropertyValue::Null)),
            );
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.splitLeakage({strategy, splitProperty, ...})` -- every leak across
    /// a stored split's boundary (ML-05, #1730). No rows means a clean split.
    ///
    /// Reads the split from `splitProperty` (default `split`), so it checks a
    /// split made anywhere -- `algo.split` with `writeProperty`, or a naive
    /// `SET n.split = CASE WHEN rand() < 0.8 ...`, which is the negative
    /// control. One row per leak: `node1, node2, split1, split2, reason`.
    ///
    /// * entity: two nodes within `hops` (default 3) over `edgeType`, in
    ///   different splits. Walked hop by hop, not read from components.
    /// * community: a Louvain community, recomputed on the graph as it is now,
    ///   found in two splits -- one row per pair of splits, with its two
    ///   smallest nodes and the count on each side in `reason`.
    /// * source: likewise, for a value of `property`.
    /// * time: a node whose time is after the earliest time of a later split,
    ///   paired with that earliest node.
    fn execute_split_leakage(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        const CALL: &str = "algo.splitLeakage";
        Self::reject_unknown_config_keys(
            &self.args,
            CALL,
            &[
                "edgeType",
                "hops",
                "label",
                "property",
                "splitProperty",
                "strategy",
            ],
        )?;
        let cfg = self.config_map();
        let strategy = Self::split_strategy(&cfg, CALL, false)?;
        let label = Self::config_string(&cfg, CALL, "label")?;
        let edge_type = Self::config_string(&cfg, CALL, "edgeType")?;
        let property = Self::config_string(&cfg, CALL, "property")?;
        let split_property = Self::config_string(&cfg, CALL, "splitProperty")?
            .unwrap_or_else(|| "split".to_string());
        let hops = match cfg.get("hops") {
            None => 3usize,
            Some(PropertyValue::Integer(n)) if *n >= 1 => *n as usize,
            Some(other) => {
                return Err(ExecutionError::bad_argument(format!(
                    "{CALL}: `hops` must be an integer of at least 1, got {other:?}"
                )))
            }
        };
        if strategy == "entity" && edge_type.is_none() {
            return Err(ExecutionError::bad_argument(format!(
                "{CALL}: strategy `entity` needs `edgeType`, the relationship that links two \
                 records of one entity (SAME_AS, say)"
            )));
        }
        let needs_property = strategy == "time" || strategy == "source";
        if needs_property != property.is_some() {
            return Err(ExecutionError::bad_argument(if needs_property {
                format!("{CALL}: strategy `{strategy}` needs `property`")
            } else {
                format!("{CALL}: strategy `{strategy}` does not read `property`; only time and source do")
            }));
        }
        if strategy != "entity" && cfg.contains_key("hops") {
            return Err(ExecutionError::bad_argument(format!(
                "{CALL}: `hops` bounds the entity walk; strategy `{strategy}` does not read it"
            )));
        }
        let view = self.view(store, label.as_deref(), edge_type.as_deref(), None)?;

        // The stored split of every node, refused when absent or not a split name.
        let names = crate::algo::split_names(3);
        let membership =
            Self::split_property_values(store, &view, CALL, "split membership", &split_property)?;
        let mut split_of = std::collections::HashMap::with_capacity(membership.len());
        for (id, v) in &membership {
            let s = match v {
                PropertyValue::String(s) => names.iter().position(|n| n == s),
                _ => None,
            };
            let Some(s) = s else {
                return Err(ExecutionError::bad_argument(format!(
                    "{CALL}: `{split_property}` on node {id} is {v:?}; expected one of {}",
                    names.join(", ")
                )));
            };
            split_of.insert(*id, s);
        }

        let push = |this: &mut Self, a: u64, b: u64, sa: usize, sb: usize, reason: String| {
            let mut rec = Record::new();
            this.bind_node(store, &mut rec, "node1", a);
            this.bind_node(store, &mut rec, "node2", b);
            rec.bind(
                "split1".to_string(),
                Value::Property(PropertyValue::String(names[sa].to_string())),
            );
            rec.bind(
                "split2".to_string(),
                Value::Property(PropertyValue::String(names[sb].to_string())),
            );
            rec.bind(
                "reason".to_string(),
                Value::Property(PropertyValue::String(reason)),
            );
            this.results.push(rec);
        };
        match strategy.as_str() {
            "entity" => {
                let edge = edge_type.as_deref().unwrap_or_default();
                for (a, b, d) in crate::algo::entity_leaks(&view, &split_of, hops) {
                    push(
                        self,
                        a,
                        b,
                        split_of[&a],
                        split_of[&b],
                        format!("same entity: {d} {edge} hop(s) apart"),
                    );
                }
            }
            "community" | "source" => {
                let keys: Vec<(u64, String)> = if strategy == "community" {
                    let comms = crate::algo::louvain(&view, 20);
                    crate::algo::with_ids(&view, &comms)
                        .into_iter()
                        .map(|(n, c)| (n, c.to_string()))
                        .collect()
                } else {
                    let property = property.as_deref().unwrap_or_default();
                    Self::split_property_values(
                        store,
                        &view,
                        CALL,
                        &format!("strategy `{strategy}`"),
                        property,
                    )?
                    .iter()
                    .map(|(n, v)| (*n, Self::split_group_key(v)))
                    .collect()
                };
                for l in crate::algo::group_leaks(&keys, &split_of) {
                    let what = if strategy == "community" {
                        format!("community {}", l.key)
                    } else {
                        format!("source {}", l.key)
                    };
                    push(
                        self,
                        l.node_a,
                        l.node_b,
                        l.split_a,
                        l.split_b,
                        format!(
                            "{what} is on both sides: {} node(s) in {}, {} in {}",
                            l.count_a, names[l.split_a], l.count_b, names[l.split_b]
                        ),
                    );
                }
            }
            _ => {
                let property = property.as_deref().unwrap_or_default();
                let values = Self::split_property_values(
                    store,
                    &view,
                    CALL,
                    &format!("strategy `{strategy}`"),
                    property,
                )?;
                let times = Self::split_times(&values, CALL, property)?;
                let time_of: std::collections::HashMap<u64, &PropertyValue> =
                    values.iter().map(|(n, v)| (*n, v)).collect();
                for (late, early, sl, se) in crate::algo::time_leaks(&times, &split_of, 3) {
                    push(
                        self,
                        late,
                        early,
                        sl,
                        se,
                        format!(
                            "{} {} is after {}'s earliest {}",
                            names[sl], time_of[&late], names[se], time_of[&early]
                        ),
                    );
                }
            }
        }
        Ok(())
    }

    /// `algo.contamination({corpusLabel, benchmarkLabel, ...})` -- which corpus
    /// texts contain a benchmark item, by word n-gram overlap (ML-12, #1762).
    ///
    /// The benchmark is whatever the caller loaded under `benchmarkLabel`: no
    /// benchmark ships with the engine. One row per (corpus text, benchmark
    /// item) pair whose overlap is at least `minOverlap`: `corpus`,
    /// `benchmark`, `shared` (benchmark n-grams found in the corpus text),
    /// `ngrams` (the benchmark item's n-grams) and `overlap` (their ratio).
    /// See `samyama_graph_algorithms::contamination` for normalisation, short
    /// items and the ordering.
    ///
    /// Refused rather than guessed: a label that matches no node (a typo would
    /// otherwise report a clean corpus), and a node of either label whose text
    /// property is missing or not a string.
    fn execute_contamination(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        const CALL: &str = "algo.contamination";
        Self::reject_unknown_config_keys(
            &self.args,
            CALL,
            &["benchmarkLabel", "benchmarkProperty", "corpusLabel", "minOverlap", "n", "property"],
        )?;
        let cfg = self.config_map();
        let required = |key: &str, what: &str| -> ExecutionResult<String> {
            Self::config_string(&cfg, CALL, key)?.ok_or_else(|| {
                ExecutionError::bad_argument(format!("{CALL}: `{key}` is required: {what}"))
            })
        };
        let n = match cfg.get("n") {
            None => crate::algo::DEFAULT_NGRAM,
            Some(PropertyValue::Integer(n)) if *n >= 1 => *n as usize,
            Some(other) => {
                return Err(ExecutionError::bad_argument(format!(
                    "{CALL}: `n` must be an integer of at least 1, got {other:?}"
                )))
            }
        };
        let min_overlap = match cfg.get("minOverlap") {
            None => 0.5,
            Some(PropertyValue::Float(f)) if *f > 0.0 && *f <= 1.0 => *f,
            Some(PropertyValue::Integer(1)) => 1.0,
            Some(other) => {
                return Err(ExecutionError::bad_argument(format!(
                    "{CALL}: `minOverlap` must be above 0 and at most 1, got {other:?}"
                )))
            }
        };
        let corpus_label = required("corpusLabel", "the label of the texts to check (training data)")?;
        let benchmark_label = required("benchmarkLabel", "the label of the benchmark items to look for")?;
        let property = Self::config_string(&cfg, CALL, "property")?.unwrap_or_else(|| "text".to_string());
        let benchmark_property = Self::config_string(&cfg, CALL, "benchmarkProperty")?
            .unwrap_or_else(|| property.clone());

        let texts = |label: &str, property: &str, side: &str| -> ExecutionResult<Vec<(u64, String)>> {
            let mut ids: Vec<u64> = store
                .get_nodes_by_label(&Label::new(label))
                .into_iter()
                .map(|n| n.id.as_u64())
                .collect();
            if ids.is_empty() {
                return Err(ExecutionError::bad_argument(format!(
                    "{CALL}: no node has the {side} label `{label}`; a misspelt label would \
                     otherwise report a clean corpus"
                )));
            }
            ids.sort_unstable();
            let mut out = Vec::with_capacity(ids.len());
            let mut missing = Vec::new();
            for id in ids {
                match store.node_property(NodeId::new(id), property) {
                    Some(PropertyValue::String(s)) => out.push((id, s)),
                    None | Some(PropertyValue::Null) => missing.push(id),
                    Some(other) => {
                        return Err(ExecutionError::bad_argument(format!(
                            "{CALL}: `{property}` on {side} node {id} is {other:?}, not a string"
                        )))
                    }
                }
            }
            if !missing.is_empty() {
                return Err(ExecutionError::bad_argument(format!(
                    "{CALL}: {} of {} :{label} node(s) have no `{property}` (first: {:?}); set it, \
                     or narrow the label, so no {side} text is left out without anyone noticing",
                    missing.len(),
                    missing.len() + out.len(),
                    &missing[..missing.len().min(5)]
                )));
            }
            Ok(out)
        };
        let corpus = texts(&corpus_label, &property, "corpus")?;
        let benchmark = texts(&benchmark_label, &benchmark_property, "benchmark")?;
        fn as_refs(v: &[(u64, String)]) -> Vec<(u64, &str)> {
            v.iter().map(|(id, s)| (*id, s.as_str())).collect()
        }

        let rows =
            crate::algo::ngram_contamination(&as_refs(&corpus), &as_refs(&benchmark), n, min_overlap);
        for c in rows {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "corpus", c.corpus);
            self.bind_node(store, &mut rec, "benchmark", c.benchmark);
            rec.bind("shared".to_string(), Value::Property(PropertyValue::Integer(c.shared as i64)));
            rec.bind("ngrams".to_string(), Value::Property(PropertyValue::Integer(c.ngrams as i64)));
            rec.bind("overlap".to_string(), Value::Property(PropertyValue::Float(c.overlap)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// The label/edgeType projection every structural algorithm shares.
    fn structural_view(&self, store: &GraphStore) -> ExecutionResult<AlgoView> {
        let (mut label, mut edge_type) = (None, None);
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::String(v)) = m.get("label") {
                    label = Some(v.clone());
                }
                if let Some(PropertyValue::String(v)) = m.get("edgeType") {
                    edge_type = Some(v.clone());
                }
            }
        }
        if label.is_none() {
            if let Some(Expression::Literal(PropertyValue::String(v))) = self.args.first() {
                label = Some(v.clone());
            }
        }
        self.view(store, label.as_deref(), edge_type.as_deref(), None)
    }

    fn bind_node(&self, store: &GraphStore, rec: &mut Record, key: &str, id: u64) {
        let nid = NodeId::new(id);
        match store.get_node(nid) {
            Some(n) => rec.bind(key.to_string(), Value::Node(nid, Box::new(n.clone()))),
            None => rec.bind(key.to_string(), Value::NodeRef(nid)),
        }
    }

    /// `algo.topologicalSort()` -- one row per node, in dependency order.
    ///
    /// A cyclic graph has no topological order, and that is an **error**
    /// naming the nodes the cycle runs through rather than a partial order.
    /// Returning the part that could be sorted would be a plausible answer to
    /// a question with no answer, and a build system acting on it would run
    /// steps out of order.
    fn execute_topological_sort(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        match crate::algo::topological_sort(&view) {
            crate::algo::TopoResult::Order(order) => {
                for (i, id) in order.into_iter().enumerate() {
                    let mut rec = Record::new();
                    self.bind_node(store, &mut rec, "node", id);
                    rec.bind(
                        "position".to_string(),
                        Value::Property(PropertyValue::Integer(i as i64)),
                    );
                    self.results.push(rec);
                }
                Ok(())
            }
            crate::algo::TopoResult::Cyclic(stuck) => Err(ExecutionError::RuntimeError(format!(
                "no topological order: the graph has a cycle through {} node(s), \
                 starting at {:?}. Use algo.findCycle() to see one.",
                stuck.len(),
                stuck.iter().take(5).collect::<Vec<_>>()
            ))),
        }
    }

    /// `algo.findCycle()` -- the nodes of one cycle, in order, or no rows.
    ///
    /// A witness rather than a boolean. "There is a cycle somewhere in your
    /// 200,000-node dependency graph" is not actionable; the four services in
    /// it are.
    fn execute_find_cycle(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        if let Some(cycle) = crate::algo::find_cycle(&view) {
            for (i, id) in cycle.into_iter().enumerate() {
                let mut rec = Record::new();
                self.bind_node(store, &mut rec, "node", id);
                rec.bind(
                    "position".to_string(),
                    Value::Property(PropertyValue::Integer(i as i64)),
                );
                self.results.push(rec);
            }
        }
        Ok(())
    }

    /// `algo.bridges()` and `algo.articulationPoints()`.
    ///
    /// The single points of failure in a topology, from an edge and from a
    /// node. Both are defined on the undirected graph: what breaks if this
    /// fails does not care which way the dependency was written down.
    fn execute_structural(&mut self, store: &GraphStore, want_bridges: bool) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        if want_bridges {
            for (a, b) in crate::algo::bridges(&view) {
                let mut rec = Record::new();
                self.bind_node(store, &mut rec, "source", a);
                self.bind_node(store, &mut rec, "target", b);
                self.results.push(rec);
            }
        } else {
            for id in crate::algo::articulation_points(&view) {
                let mut rec = Record::new();
                self.bind_node(store, &mut rec, "node", id);
                self.results.push(rec);
            }
        }
        Ok(())
    }

    /// `algo.diameter()`, `algo.eccentricity()` and friends.
    ///
    /// Two result shapes. Eccentricity and average neighbour degree are a
    /// score per node; diameter, radius and assortativity are one number about
    /// the whole graph, and come back as a single row.
    ///
    /// A disconnected graph has no diameter or radius, and that is an error
    /// rather than the diameter of the largest component. The latter is a
    /// smaller number indistinguishable from a real one, and a caller sizing a
    /// traversal budget from it would under-provision.
    fn execute_metric(&mut self, store: &GraphStore, which: Metric) -> ExecutionResult<()> {
        Self::reject_unknown_config_keys(&self.args, &self.name, &["edgeType", "label", "undirected"])?;
        let view = self.structural_view(store)?;
        // Undirected by default, as every one of these is a statement about
        // graph shape rather than about flow.
        let mut und = true;
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::Boolean(b)) = m.get("undirected") {
                    und = *b;
                }
            }
        }

        let scalar = |v: Option<i64>, what: &str| -> ExecutionResult<Value> {
            v.map(|x| Value::Property(PropertyValue::Integer(x))).ok_or_else(|| {
                ExecutionError::RuntimeError(format!(
                    "the graph is not connected, so it has no {what}. Use \
                     algo.wcc() to find the components, then ask about one."
                ))
            })
        };

        match which {
            Metric::Diameter | Metric::Radius => {
                let (v, what) = match which {
                    Metric::Diameter => (crate::algo::diameter(&view, und), "diameter"),
                    _ => (crate::algo::radius(&view, und), "radius"),
                };
                let mut rec = Record::new();
                rec.bind(what.to_string(), scalar(v, what)?);
                self.results.push(rec);
            }
            Metric::Assortativity => {
                let r = crate::algo::degree_assortativity(&view, und).ok_or_else(|| {
                    // Not NaN and not 0.0. Every edge joining nodes of equal
                    // degree makes the correlation 0/0, and reporting 0.0
                    // would claim "no assortativity" about a perfectly regular
                    // graph -- a real answer to a question with none.
                    ExecutionError::RuntimeError(
                        "degree assortativity is undefined: every edge joins nodes of \
                         the same degree, so the correlation has no denominator"
                            .to_string(),
                    )
                })?;
                let mut rec = Record::new();
                rec.bind("assortativity".to_string(), Value::Property(PropertyValue::Float(r)));
                self.results.push(rec);
            }
            Metric::Eccentricity => {
                for (id, e) in crate::algo::ranked_opt(&view, &crate::algo::eccentricity(&view, und)) {
                    let mut rec = Record::new();
                    self.bind_node(store, &mut rec, "node", id);
                    // Null, not omitted: a node that cannot reach the whole
                    // graph has no eccentricity, and dropping its row would
                    // silently shorten a result a caller is joining on.
                    rec.bind(
                        "eccentricity".to_string(),
                        match e {
                            Some(v) => Value::Property(PropertyValue::Integer(v)),
                            None => Value::Property(PropertyValue::Null),
                        },
                    );
                    self.results.push(rec);
                }
            }
            Metric::AvgNeighbourDegree => {
                let scores = crate::algo::average_neighbour_degree(&view, und);
                for (id, s) in crate::algo::ranked(&view, &scores) {
                    let mut rec = Record::new();
                    self.bind_node(store, &mut rec, "node", id);
                    rec.bind("score".to_string(), Value::Property(PropertyValue::Float(s)));
                    self.results.push(rec);
                }
            }
        }
        Ok(())
    }

    /// `algo.louvain()` -- community per node, ids renumbered from zero.
    fn execute_louvain(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        let comms = crate::algo::louvain_with(&view, 20, &RUN_PROGRESS)
            .map_err(|stopped| algorithm_stopped("algo.louvain", "sweeps", stopped))?;
        // Modularity of the partition just found, on every row. A community
        // id alone tells a caller nothing about whether the partition is any
        // good, and the score is what says so.
        let q = crate::algo::modularity(&view, &comms);
        for (id, c) in crate::algo::with_ids(&view, &comms) {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", id);
            // `communityId`, matching `cdlp` and GDS. Two community algorithms
            // yielding differently-named columns for the same concept makes a
            // caller rewrite the query to switch between them.
            rec.bind("communityId".to_string(), Value::Property(PropertyValue::Integer(c as i64)));
            rec.bind(
                "modularity".to_string(),
                match q {
                    Some(v) => Value::Property(PropertyValue::Float(v)),
                    None => Value::Property(PropertyValue::Null),
                },
            );
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.modularity([[nodeId, community], ...])` -- score a partition.
    ///
    /// Scores whoever's partition, not just Louvain's, which is the point: a
    /// caller wants to know whether the communities they already have --
    /// teams, tenants, regions -- describe the graph's structure better or
    /// worse than the ones an algorithm finds.
    fn execute_modularity(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        let list = match self.args.first() {
            Some(Expression::Literal(PropertyValue::Array(a))) => a.clone(),
            _ => {
                return Err(ExecutionError::bad_argument(format!(
                    "{}() requires a list of [nodeId, community] pairs. To score \
                     Louvain's own partition, use algo.louvain(), which returns it.",
                    self.name
                )))
            }
        };
        // Every node needs an assignment: a partition with a node missing is
        // not a partition, and defaulting the absentees into one community
        // would silently score a different partition than the caller gave.
        let mut comms = vec![usize::MAX; view.node_count];
        for item in &list {
            let PropertyValue::Array(pair) = item else {
                return Err(ExecutionError::RuntimeError(
                    "each entry must be a [nodeId, community] pair".to_string(),
                ));
            };
            let (Some(PropertyValue::Integer(id)), Some(PropertyValue::Integer(c))) =
                (pair.first(), pair.get(1))
            else {
                return Err(ExecutionError::RuntimeError(
                    "each entry must be a [nodeId, community] pair of integers".to_string(),
                ));
            };
            let idx = view.node_to_index.get(&(*id as u64)).copied().ok_or_else(|| {
                ExecutionError::RuntimeError(format!("node {id} is not in the projected graph"))
            })?;
            comms[idx] = *c as usize;
        }
        if let Some(missing) = comms.iter().position(|&c| c == usize::MAX) {
            return Err(ExecutionError::RuntimeError(format!(
                "node {} has no community. Modularity is a property of a *complete* \
                 partition; scoring one with nodes missing would answer about a \
                 different partition than the one given.",
                view.index_to_node[missing]
            )));
        }
        let q = crate::algo::modularity(&view, &comms).ok_or_else(|| {
            ExecutionError::RuntimeError(
                "modularity is undefined on a graph with no edges: the score is a \
                 fraction of edges, and there are none"
                    .to_string(),
            )
        })?;
        let mut rec = Record::new();
        rec.bind("modularity".to_string(), Value::Property(PropertyValue::Float(q)));
        self.results.push(rec);
        Ok(())
    }

    /// Dijkstra and A* are correct only on non-negative weights, and the crate's
    /// implementations *skip* a negative edge rather than refusing it. That answers
    /// with a shortest path over a different graph -- the one without those edges --
    /// and nothing in the result says so (#1303). `algo.bellmanFord` handles
    /// negative weights and detects a negative cycle, so a refusal here has
    /// somewhere to send the caller.
    fn refuse_negative_weights(
        view: &samyama_graph_algorithms::GraphView,
        call: &str,
        weight_property: &str,
    ) -> ExecutionResult<()> {
        match view.first_negative_weight() {
            Some(w) => Err(ExecutionError::RuntimeError(format!(
                "{call}: edge property `{weight_property}` holds a negative weight ({w}), \
                 which this algorithm cannot use -- it would skip the edge and return a \
                 path through a different graph. Use algo.bellmanFord, which handles \
                 negative weights and reports a negative cycle."
            ))),
            None => Ok(()),
        }
    }

    /// `algo.allShortestPaths(src, dst)`, `algo.aStar(...)`, `algo.yens(src, dst, k)`.
    ///
    /// One row per path, with its position and cost, because the *set* of
    /// paths is the answer. A pair joined by one route and a pair joined by
    /// forty look identical through `shortestPath`, and in a resilience review
    /// they are not.
    fn execute_path_enum(&mut self, store: &GraphStore, kind: PathKind) -> ExecutionResult<()> {
        Self::reject_unknown_config_keys(&self.args, &self.name, &["edgeType", "heuristicProperty", "k", "label", "limit", "weightProperty"])?;
        let (mut label, mut edge_type, mut weight, mut heuristic) = (None, None, None, None);
        let mut k = 3usize;
        let mut limit = 1000usize;
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::String(v)) = m.get("label") { label = Some(v.clone()); }
                if let Some(PropertyValue::String(v)) = m.get("edgeType") { edge_type = Some(v.clone()); }
                if let Some(PropertyValue::String(v)) = m.get("weightProperty") { weight = Some(v.clone()); }
                if let Some(PropertyValue::String(v)) = m.get("heuristicProperty") { heuristic = Some(v.clone()); }
                if let Some(PropertyValue::Integer(v)) = m.get("k") { k = (*v).max(1) as usize; }
                if let Some(PropertyValue::Integer(v)) = m.get("limit") { limit = (*v).max(1) as usize; }
            }
        }
        let view = self.view(
            store, label.as_deref(), edge_type.as_deref(), weight.as_deref())?;
        let ids: Vec<u64> = self.args.iter().filter_map(|a| match a {
            Expression::Literal(PropertyValue::Integer(n)) => Some(*n as u64),
            _ => None,
        }).collect();
        if ids.len() < 2 {
            return Err(ExecutionError::bad_argument(format!(
                "{}() requires a source and a target node id", self.name)));
        }
        let idx = |raw: u64| -> ExecutionResult<usize> {
            view.node_to_index.get(&raw).copied().ok_or_else(|| {
                ExecutionError::RuntimeError(format!(
                    "node {raw} is not in the projected graph -- check the `label` \
                     and `edgeType` filters"))
            })
        };
        let (s, t) = (idx(ids[0])?, idx(ids[1])?);
        if let Some(prop) = weight.as_deref() {
            // `allShortestPaths` counts hops and is unaffected; the other two
            // sum weights, so a negative one changes what they return.
            if !matches!(kind, PathKind::All) {
                Self::refuse_negative_weights(&view, &self.name, prop)?;
            }
        }
        // A third positional integer is `k`, so `algo.yens(a, b, 5)` reads the
        // way a user writes it rather than forcing a config map.
        if ids.len() >= 3 { k = (ids[2] as usize).max(1); }

        let paths: Vec<(Vec<u64>, Option<f64>)> = match kind {
            PathKind::All => crate::algo::all_shortest_paths(&view, s, t, limit)
                .into_iter().map(|p| (p, None)).collect(),
            PathKind::Yens => crate::algo::yens_k_shortest(&view, s, t, k)
                .map_err(|e| ExecutionError::RuntimeError(format!("yens: {e}")))?
                .into_iter().map(|(p, c)| (p, Some(c))).collect(),
            PathKind::AStar => {
                // An absent heuristic is all zeros, which makes this exactly
                // Dijkstra. Stated in the docs rather than hidden: A* without
                // an estimate *is* Dijkstra, and a name is not an algorithm.
                let h: Vec<f64> = (0..view.node_count).map(|i| {
                    heuristic.as_deref().and_then(|prop| {
                        store.node_property(NodeId::new(view.index_to_node[i]), prop)
                            .and_then(|v| match v {
                                PropertyValue::Integer(x) => Some(x as f64),
                                PropertyValue::Float(x) => Some(x),
                                _ => None,
                            })
                    }).unwrap_or(0.0)
                }).collect();
                crate::algo::a_star(&view, s, t, &h)
                    .map_err(|e| ExecutionError::RuntimeError(format!("aStar: {e}")))?
                    .map(|(p, c)| vec![(p, Some(c))]).unwrap_or_default()
            }
        };

        for (i, (path, cost)) in paths.into_iter().enumerate() {
            let mut rec = Record::new();
            rec.bind("path".to_string(), Value::Property(PropertyValue::Array(
                path.iter().map(|n| PropertyValue::Integer(*n as i64)).collect())));
            rec.bind("rank".to_string(), Value::Property(PropertyValue::Integer(i as i64 + 1)));
            rec.bind("cost".to_string(), match cost {
                Some(c) => Value::Property(PropertyValue::Float(c)),
                None => Value::Property(PropertyValue::Integer(
                    path.len().saturating_sub(1) as i64)),
            });
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.randomWalk(source, {steps, seed})`.
    ///
    /// The seed is a parameter, not the clock. A sampled result nobody can
    /// reproduce is not a result: someone who sees something surprising in a
    /// walk has to be able to get the same walk back.
    fn execute_random_walk(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        Self::reject_unknown_config_keys(&self.args, "randomWalk", &["edgeType", "label", "seed", "steps"])?;
        let (mut steps, mut seed) = (10usize, 42u64);
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::Integer(v)) = m.get("steps") { steps = (*v).max(0) as usize; }
                if let Some(PropertyValue::Integer(v)) = m.get("seed") { seed = *v as u64; }
            }
        }
        let view = self.structural_view(store)?;
        let src = match self.args.first() {
            Some(Expression::Literal(PropertyValue::Integer(n))) => *n as u64,
            _ => return Err(ExecutionError::bad_argument(format!(
                "{}() requires a source node id", self.name))),
        };
        let s = view.node_to_index.get(&src).copied().ok_or_else(|| {
            ExecutionError::RuntimeError(format!("node {src} is not in the projected graph"))
        })?;
        for (i, id) in crate::algo::random_walk(&view, s, steps, seed).into_iter().enumerate() {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", id);
            rec.bind("step".to_string(), Value::Property(PropertyValue::Integer(i as i64)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.graphRag({query, label, property, strategy, ...})`, also
    /// `algo.retrieve` -- GraphRAG retrieval in one call (AI-07, #1702).
    ///
    /// Composes the four things a GraphRAG pipeline used to stitch together
    /// outside the engine:
    ///
    /// 1. **Vector search** for the `k` nodes of `:label` whose `property`
    ///    is nearest `query` (the seeds), with the index's own similarity;
    /// 2. **Hierarchy**: `hierarchy` and `under` keep the seeds to the subtree
    ///    under one node of a hierarchy index;
    /// 3. **Time**: `timeProperty` with `since` and/or `until` keeps every
    ///    node -- seed or reached -- to that window, and the walk does not pass
    ///    through a node outside it;
    /// 4. **Graph expansion** by `strategy` (`local`, `global`, `drift`; see
    ///    `samyama_graph_algorithms::graphrag`), over `edgeType` if given.
    ///
    /// One row per retrieved node: `node, score, hops, seed, community, path`,
    /// highest score first. The question arrives as an embedding: the engine
    /// does not call a model, so the same call gives the same rows.
    fn execute_graphrag(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        use samyama_graph_algorithms::graphrag::{RetrievalConfig, Seed, Strategy};
        const DEFAULT_K: i64 = 5;
        const DEFAULT_HOPS: i64 = 2;
        const DEFAULT_DECAY: f64 = 0.5;
        const DEFAULT_COMMUNITIES: i64 = 3;
        const DEFAULT_LIMIT: i64 = 50;
        /// Past this the walk covers most of any real graph from every seed;
        /// a caller asking for more has made a mistake worth reporting.
        const MAX_HOPS: i64 = 10;
        /// A seed costs a walk; this bounds the work one call can ask for.
        const MAX_SEEDS: i64 = 1000;
        /// Louvain's pass limit, as `algo.louvain` uses it.
        const LOUVAIN_PASSES: usize = 20;
        let call = self.name.clone();
        Self::reject_unknown_config_keys(
            &self.args,
            &call,
            &[
                "communities", "decay", "edgeType", "hierarchy", "hops", "k", "label", "limit", "property",
                "query", "since", "strategy", "timeProperty", "under", "until",
            ],
        )?;
        let mut config: std::collections::HashMap<String, PropertyValue> = std::collections::HashMap::new();
        for arg in &self.args {
            match arg {
                Expression::Literal(PropertyValue::Map(m)) => config.extend(m.iter().map(|(k, v)| (k.clone(), v.clone()))),
                _ => {
                    return Err(ExecutionError::bad_argument(format!(
                        "{call}: takes one config map, e.g. {{query: [..], label: 'Chunk', property: 'embedding'}}"
                    )))
                }
            }
        }
        let bad = |key: &str, want: &str, got: &PropertyValue| {
            ExecutionError::bad_argument(format!("{call}: `{key}` must be {want}, got {got:?}"))
        };
        let string = |key: &str| -> ExecutionResult<Option<String>> {
            match config.get(key) {
                None => Ok(None),
                Some(PropertyValue::String(s)) if !s.trim().is_empty() => Ok(Some(s.clone())),
                Some(other) => Err(bad(key, "a non-empty string", other)),
            }
        };
        let integer = |key: &str, default: i64, min: i64, max: i64| -> ExecutionResult<i64> {
            match config.get(key) {
                None => Ok(default),
                Some(PropertyValue::Integer(i)) if (min..=max).contains(i) => Ok(*i),
                Some(other) => Err(bad(key, &format!("an integer from {min} to {max}"), other)),
            }
        };
        let number = |key: &str| -> ExecutionResult<Option<f64>> {
            match config.get(key) {
                None => Ok(None),
                Some(PropertyValue::Integer(i)) => Ok(Some(*i as f64)),
                Some(PropertyValue::Float(f)) if f.is_finite() => Ok(Some(*f)),
                Some(other) => Err(bad(key, "a finite number", other)),
            }
        };

        let query: Vec<f32> = match config.get("query") {
            Some(PropertyValue::Vector(v)) if !v.is_empty() => v.clone(),
            Some(PropertyValue::Array(items)) if !items.is_empty() => items
                .iter()
                .map(|x| match x {
                    PropertyValue::Float(f) if f.is_finite() => Ok(*f as f32),
                    PropertyValue::Integer(i) => Ok(*i as f32),
                    other => Err(bad("query", "a list of numbers (the question's embedding)", other)),
                })
                .collect::<ExecutionResult<_>>()?,
            Some(other) => return Err(bad("query", "a non-empty list of numbers (the question's embedding)", other)),
            None => {
                return Err(ExecutionError::bad_argument(format!(
                    "{call}: `query` is required: the question's embedding, as a list of numbers. \
                     The engine does not embed text; embed the question with the model that \
                     embedded `property`."
                )))
            }
        };
        let (Some(label), Some(property)) = (string("label")?, string("property")?) else {
            return Err(ExecutionError::bad_argument(format!(
                "{call}: `label` and `property` are required: the vector index to search, \
                 e.g. {{label: 'Chunk', property: 'embedding'}}"
            )));
        };
        let strategy_name = string("strategy")?.unwrap_or_else(|| Strategy::NAMES[0].to_string());
        let strategy = Strategy::parse(&strategy_name).ok_or_else(|| {
            ExecutionError::bad_argument(format!(
                "{call}: unknown strategy `{strategy_name}`; use one of {}",
                Strategy::NAMES.map(|s| format!("`{s}`")).join(", ")
            ))
        })?;
        let k = integer("k", DEFAULT_K, 1, MAX_SEEDS)? as usize;
        let hops = integer("hops", DEFAULT_HOPS, 0, MAX_HOPS)? as usize;
        let communities = integer("communities", DEFAULT_COMMUNITIES, 1, i64::MAX)? as usize;
        let limit = integer("limit", DEFAULT_LIMIT, 1, i64::MAX)? as usize;
        let decay = number("decay")?.unwrap_or(DEFAULT_DECAY);
        if !(decay > 0.0 && decay <= 1.0) {
            return Err(ExecutionError::bad_argument(format!(
                "{call}: `decay` must be above 0 and at most 1, got {decay}"
            )));
        }
        let edge_type = string("edgeType")?;

        // The time window, read off each node. A node without the property,
        // or with one that is not a time, is outside any window: "facts from
        // 2024 on" does not include facts with no date.
        let time_property = string("timeProperty")?;
        let (since, until) = (number("since")?, number("until")?);
        if time_property.is_some() != (since.is_some() || until.is_some()) {
            return Err(ExecutionError::bad_argument(format!(
                "{call}: `timeProperty` and a bound (`since`, `until` or both) go together: \
                 one names what to compare, the other what to compare it with"
            )));
        }
        let in_window = |id: NodeId| -> bool {
            let Some(prop) = &time_property else { return true };
            let t = match store.node_property(id, prop) {
                Some(PropertyValue::Integer(i)) => i as f64,
                Some(PropertyValue::Float(f)) => f,
                Some(PropertyValue::DateTime(ms)) => ms as f64,
                Some(PropertyValue::Date(days)) => days as f64,
                _ => return false,
            };
            since.is_none_or(|s| t >= s) && until.is_none_or(|u| t <= u)
        };

        // Seeds, restricted to a hierarchy subtree when one is named.
        let hierarchy = string("hierarchy")?;
        let under = match config.get("under") {
            None => None,
            Some(PropertyValue::Integer(i)) if *i >= 0 => Some(NodeId::new(*i as u64)),
            Some(other) => return Err(bad("under", "a node id", other)),
        };
        let seeds = match (&hierarchy, under) {
            (None, None) => store.vector_search_where(&label, &property, &query, k, None, in_window),
            (Some(name), Some(root)) => {
                let entry = store.hierarchy_index.usable_named(name).ok_or_else(|| {
                    ExecutionError::bad_argument(format!("{call}: no usable hierarchy index named `{name}`"))
                })?;
                let guard = entry.read().unwrap_or_else(|e| e.into_inner());
                let index = guard.index.as_ref().ok_or_else(|| {
                    ExecutionError::bad_argument(format!("{call}: hierarchy index `{name}` was not built"))
                })?;
                let root_idx = index.poset().idx(root).ok_or_else(|| {
                    ExecutionError::bad_argument(format!(
                        "{call}: node {} is not in hierarchy `{name}`",
                        root.as_u64()
                    ))
                })?;
                let candidates: Vec<NodeId> =
                    index.descendants(root_idx).into_iter().map(|i| index.poset().node_at(i)).collect();
                store.vector_search_among(&label, &property, &query, k, &candidates, in_window)
            }
            _ => {
                return Err(ExecutionError::bad_argument(format!(
                    "{call}: `hierarchy` and `under` go together: the index, and the node whose \
                     subtree the seeds must come from"
                )))
            }
        }
        .map_err(|e| ExecutionError::bad_argument(format!("{call}: {e}")))?;
        let metric = store.vector_index.metric(&label, &property).ok_or_else(|| {
            ExecutionError::bad_argument(format!("{call}: no vector index on :{label}({property})"))
        })?;

        let view = self.view(store, None, edge_type.as_deref(), None)?;
        let seeds: Vec<Seed> = seeds
            .into_iter()
            .filter_map(|(id, distance)| {
                let index = *view.node_to_index.get(&id.as_u64())?;
                Some(Seed { index, similarity: metric.score(distance) })
            })
            .collect();
        let partition = strategy.needs_communities().then(|| crate::algo::louvain(&view, LOUVAIN_PASSES));
        let admit = |i: usize| in_window(NodeId::new(view.index_to_node[i]));
        let hits = samyama_graph_algorithms::graphrag::retrieve(
            &view,
            &seeds,
            partition.as_deref(),
            &admit,
            &RetrievalConfig { strategy, hops, decay, communities, limit },
        );

        let id_of = |i: usize| view.index_to_node[i];
        let int_or_null =
            |v: Option<u64>| Value::Property(v.map_or(PropertyValue::Null, |x| PropertyValue::Integer(x as i64)));
        for hit in hits {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", id_of(hit.index));
            rec.bind("score".to_string(), Value::Property(PropertyValue::Float(hit.score)));
            rec.bind("hops".to_string(), int_or_null(hit.hops.map(|h| h as u64)));
            rec.bind("seed".to_string(), int_or_null(hit.seed.map(id_of)));
            rec.bind("community".to_string(), int_or_null(hit.community.map(|c| c as u64)));
            rec.bind(
                "path".to_string(),
                Value::Property(PropertyValue::Array(
                    hit.path.iter().map(|&i| PropertyValue::Integer(id_of(i) as i64)).collect(),
                )),
            );
            self.results.push(rec);
        }
        Ok(())
    }

    /// The config map of a structural call, merged, and its `structure`.
    fn structural_config(
        &self,
        allowed: &[&str],
    ) -> ExecutionResult<(std::collections::HashMap<String, PropertyValue>, Option<String>)> {
        Self::reject_unknown_config_keys(&self.args, &self.name, allowed)?;
        let mut config = std::collections::HashMap::new();
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                config.extend(m.iter().map(|(k, v)| (k.clone(), v.clone())));
            }
        }
        let structure = match config.get("structure") {
            None => None,
            Some(PropertyValue::String(s)) if !s.trim().is_empty() => Some(s.clone()),
            Some(other) => {
                return Err(ExecutionError::bad_argument(format!(
                    "{}: `structure` must be a structure's name, got {other:?}",
                    self.name
                )))
            }
        };
        Ok((config, structure))
    }

    /// A string config value, refused when it is not one.
    fn structural_config_string(&self, config: &std::collections::HashMap<String, PropertyValue>, key: &str) -> ExecutionResult<Option<String>> {
        match config.get(key) {
            None => Ok(None),
            Some(PropertyValue::String(s)) if !s.trim().is_empty() => Ok(Some(s.clone())),
            Some(other) => Err(ExecutionError::bad_argument(format!(
                "{}: `{key}` must be a non-empty string, got {other:?}",
                self.name
            ))),
        }
    }

    /// `algo.structural.astar(source, target, {structure, cost, edgeType, undirected})`
    /// -- the shortest path guided by the straight line to the target (#2037).
    ///
    /// One row: `path` (node ids), `hops`, `length` (the path's straight-line
    /// length), `direct` (source to target), `stretch` (`length / direct`),
    /// and `expanded` against `expandedUnguided` -- the work the guide saved,
    /// measured on this call. No row when no path joins them. See
    /// `crate::algo::structural` for why only positioned nodes are walked.
    fn execute_structural_astar(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        use crate::algo::structural::{astar, PathCost, Structure};
        let (config, structure) = self.structural_config(&["cost", "edgeType", "structure", "undirected"])?;
        let ids: Vec<NodeId> = self
            .args
            .iter()
            .filter_map(|a| match a {
                Expression::Literal(PropertyValue::Integer(i)) if *i >= 0 => Some(NodeId::new(*i as u64)),
                _ => None,
            })
            .collect();
        let [source, target] = ids[..] else {
            return Err(ExecutionError::bad_argument(format!(
                "{}: takes a source and a target node id, then an optional config map, \
                 e.g. {}(id(a), id(b), {{structure: 'pdb'}})",
                self.name, self.name
            )));
        };
        let cost_name = self.structural_config_string(&config, "cost")?.unwrap_or_else(|| PathCost::NAMES[1].to_string());
        let cost = PathCost::parse(&cost_name).ok_or_else(|| {
            ExecutionError::bad_argument(format!(
                "{}: unknown cost `{cost_name}`; use `hops` (fewest relationships) or `length` \
                 (shortest total distance)",
                self.name
            ))
        })?;
        let undirected = match config.get("undirected") {
            None => true,
            Some(PropertyValue::Boolean(b)) => *b,
            Some(other) => {
                return Err(ExecutionError::bad_argument(format!(
                    "{}: `undirected` must be true or false, got {other:?}",
                    self.name
                )))
            }
        };
        let edge_type = self.structural_config_string(&config, "edgeType")?;
        let structure = Structure::resolve(store, structure.as_deref())
            .map_err(|e| ExecutionError::bad_argument(format!("{}: {e}", self.name)))?;
        let view = self.view(store, structure.convention.label.as_deref(), edge_type.as_deref(), None)?;
        let route = astar(&structure, &view, source, target, cost, undirected)
            .map_err(|e| ExecutionError::bad_argument(format!("{}: {e}", self.name)))?;
        if let Some(r) = route {
            let mut rec = Record::new();
            let float = |f: f64| Value::Property(PropertyValue::Float(f));
            rec.bind(
                "path".to_string(),
                Value::Property(PropertyValue::Array(
                    r.path.iter().map(|id| PropertyValue::Integer(id.as_u64() as i64)).collect(),
                )),
            );
            rec.bind("hops".to_string(), Value::Property(PropertyValue::Integer(r.hops as i64)));
            rec.bind("length".to_string(), float(r.length));
            rec.bind("direct".to_string(), float(r.direct));
            rec.bind("stretch".to_string(), r.stretch.map_or(Value::Property(PropertyValue::Null), float));
            rec.bind("expanded".to_string(), Value::Property(PropertyValue::Integer(r.expanded as i64)));
            rec.bind(
                "expandedUnguided".to_string(),
                Value::Property(PropertyValue::Integer(r.expanded_unguided as i64)),
            );
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.structural.spatialLouvain({structure, bins, edgeType})` -- Louvain
    /// against a null model that expects near nodes to link more (#2037).
    ///
    /// One row per positioned node: `node, communityId, modularity`, as
    /// `algo.louvain` yields them; `modularity` is the partition's spatial
    /// modularity, the same on every row, null with no relationships. `bins`
    /// (default 20) is how many distance bands the deterrence is measured in.
    fn execute_structural_spatial_louvain(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        use crate::algo::structural::{spatial_communities, Structure};
        /// Bands the deterrence is measured in, by default: enough to follow
        /// the fall-off, few enough that each holds pairs to measure.
        const DEFAULT_BINS: i64 = 20;
        /// More bands than this leaves most of them empty on any graph the
        /// node limit allows.
        const MAX_BINS: i64 = 1000;
        let (config, structure) = self.structural_config(&["bins", "edgeType", "structure"])?;
        let bins = match config.get("bins") {
            None => DEFAULT_BINS,
            Some(PropertyValue::Integer(b)) if (1..=MAX_BINS).contains(b) => *b,
            Some(other) => {
                return Err(ExecutionError::bad_argument(format!(
                    "{}: `bins` must be an integer from 1 to {MAX_BINS}, got {other:?}",
                    self.name
                )))
            }
        } as usize;
        let edge_type = self.structural_config_string(&config, "edgeType")?;
        let structure = Structure::resolve(store, structure.as_deref())
            .map_err(|e| ExecutionError::bad_argument(format!("{}: {e}", self.name)))?;
        let view = self.view(store, structure.convention.label.as_deref(), edge_type.as_deref(), None)?;
        let (rows, modularity) = spatial_communities(&structure, &view, bins)
            .map_err(|e| ExecutionError::bad_argument(format!("{}: {e}", self.name)))?;
        let q = Value::Property(modularity.map_or(PropertyValue::Null, PropertyValue::Float));
        for (id, community) in rows {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", id.as_u64());
            rec.bind("communityId".to_string(), Value::Property(PropertyValue::Integer(community as i64)));
            rec.bind("modularity".to_string(), q.clone());
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.structural.stress({structure, radius, edgeType, limit})` -- pairs
    /// close in space but far apart in the graph (#2037).
    ///
    /// One row per pair of positioned nodes within `radius` (default: the
    /// structure's declared contact radius) that no relationship joins:
    /// `source, target, distance, pathLength, hops, stretch`, unreachable
    /// pairs first (`pathLength`, `hops` and `stretch` null), then the highest
    /// stretch.
    fn execute_structural_stress(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        use crate::algo::structural::{stress, Structure};
        const DEFAULT_LIMIT: i64 = 100;
        let (config, structure) = self.structural_config(&["edgeType", "limit", "radius", "structure"])?;
        let limit = match config.get("limit") {
            None => DEFAULT_LIMIT,
            Some(PropertyValue::Integer(i)) if *i >= 1 => *i,
            Some(other) => {
                return Err(ExecutionError::bad_argument(format!(
                    "{}: `limit` must be a positive integer, got {other:?}",
                    self.name
                )))
            }
        } as usize;
        let edge_type = self.structural_config_string(&config, "edgeType")?;
        let structure = Structure::resolve(store, structure.as_deref())
            .map_err(|e| ExecutionError::bad_argument(format!("{}: {e}", self.name)))?;
        let radius = match config.get("radius") {
            Some(PropertyValue::Float(f)) => *f,
            Some(PropertyValue::Integer(i)) => *i as f64,
            Some(other) => {
                return Err(ExecutionError::bad_argument(format!(
                    "{}: `radius` must be a number, got {other:?}",
                    self.name
                )))
            }
            None => structure.contact_radius().ok_or_else(|| {
                ExecutionError::bad_argument(format!(
                    "{}: give a `radius`: structure `{}` was declared without a contact radius",
                    self.name, structure.convention.name
                ))
            })?,
        };
        let view = self.view(store, structure.convention.label.as_deref(), edge_type.as_deref(), None)?;
        let pairs = stress(&structure, &view, radius)
            .map_err(|e| ExecutionError::bad_argument(format!("{}: {e}", self.name)))?;
        for p in pairs.into_iter().take(limit) {
            let mut rec = Record::new();
            let opt_float = |f: Option<f64>| Value::Property(f.map_or(PropertyValue::Null, PropertyValue::Float));
            self.bind_node(store, &mut rec, "source", p.a.as_u64());
            self.bind_node(store, &mut rec, "target", p.b.as_u64());
            rec.bind("distance".to_string(), Value::Property(PropertyValue::Float(p.distance)));
            rec.bind("pathLength".to_string(), opt_float(p.path_length));
            rec.bind(
                "hops".to_string(),
                Value::Property(p.hops.map_or(PropertyValue::Null, |h| PropertyValue::Integer(h as i64))),
            );
            rec.bind("stretch".to_string(), opt_float(p.stretch));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.structural.motif({structure, nodes, distances, edges, limit})` --
    /// every placement of a small pattern in the graph's space (#2037 part 4).
    ///
    /// `nodes` is a list of what each pattern node must be: a label string,
    /// or a map of `label` and property values (`{label: 'Residue', name:
    /// 'HIS'}`). `distances` is a list of `[a, b, min, max]`: pattern nodes
    /// `a` and `b` (numbered from 0) lie `min` to `max` apart. `edges`, if
    /// given, is a list of `[a, b]` or `[a, b, 'TYPE']`: a relationship joins
    /// them, either way. Only distances are compared, so a match does not
    /// depend on how the structure is turned or moved.
    ///
    /// One row per match, at most `limit` (default 1000): `nodes` (node ids,
    /// in pattern order) and `distances` (in the order of `distances`).
    fn execute_structural_motif(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        use crate::algo::structural::{motif, MotifDistance, MotifEdge, MotifNode, MotifPattern, Structure};
        const DEFAULT_LIMIT: i64 = 1000;
        let (config, structure) = self.structural_config(&["distances", "edges", "limit", "nodes", "structure"])?;
        let name = self.name.clone();
        let bad = |what: String| ExecutionError::bad_argument(format!("{name}: {what}"));
        let limit = match config.get("limit") {
            None => DEFAULT_LIMIT,
            Some(PropertyValue::Integer(i)) if *i >= 1 => *i,
            Some(other) => return Err(bad(format!("`limit` must be a positive integer, got {other:?}"))),
        } as usize;
        let list = |key: &str, required: bool| -> ExecutionResult<Vec<PropertyValue>> {
            match config.get(key) {
                Some(PropertyValue::Array(items)) => Ok(items.clone()),
                None if !required => Ok(Vec::new()),
                None => Err(bad(format!("give `{key}`, e.g. {}", MOTIF_EXAMPLE))),
                Some(other) => Err(bad(format!("`{key}` must be a list, got {other:?}"))),
            }
        };
        const MOTIF_EXAMPLE: &str = "{nodes: ['His', 'Asp', 'Ser'], distances: [[0, 1, 4.0, 8.0], [1, 2, 4.0, 8.0]]}";
        let index = |v: &PropertyValue, what: &str| -> ExecutionResult<usize> {
            match v {
                PropertyValue::Integer(i) if *i >= 0 => Ok(*i as usize),
                other => Err(bad(format!("{what}: a node index must be a whole number from 0, got {other:?}"))),
            }
        };
        let number = |v: &PropertyValue, what: &str| -> ExecutionResult<f64> {
            match v {
                PropertyValue::Integer(i) => Ok(*i as f64),
                PropertyValue::Float(f) => Ok(*f),
                other => Err(bad(format!("{what}: a distance must be a number, got {other:?}"))),
            }
        };
        let mut pattern = MotifPattern::default();
        for (k, item) in list("nodes", true)?.iter().enumerate() {
            pattern.nodes.push(match item {
                PropertyValue::String(l) => MotifNode { label: Some(l.clone()), properties: Vec::new() },
                PropertyValue::Map(m) => {
                    let label = match m.get("label") {
                        None => None,
                        Some(PropertyValue::String(l)) => Some(l.clone()),
                        Some(other) => return Err(bad(format!("node {k}: `label` must be a string, got {other:?}"))),
                    };
                    let mut properties: Vec<(String, PropertyValue)> = m
                        .iter()
                        .filter(|(key, _)| key.as_str() != "label")
                        .map(|(key, v)| (key.clone(), v.clone()))
                        .collect();
                    properties.sort_by(|x, y| x.0.cmp(&y.0));
                    MotifNode { label, properties }
                }
                other => return Err(bad(format!("node {k} must be a label or a map, got {other:?}"))),
            });
        }
        for (k, item) in list("distances", true)?.iter().enumerate() {
            let what = format!("distance {k}");
            match item {
                PropertyValue::Array(v) if v.len() == 4 => pattern.distances.push(MotifDistance {
                    a: index(&v[0], &what)?,
                    b: index(&v[1], &what)?,
                    min: number(&v[2], &what)?,
                    max: number(&v[3], &what)?,
                }),
                other => return Err(bad(format!("{what} must be [a, b, min, max], got {other:?}"))),
            }
        }
        for (k, item) in list("edges", false)?.iter().enumerate() {
            let what = format!("edge {k}");
            match item {
                PropertyValue::Array(v) if v.len() == 2 || v.len() == 3 => pattern.edges.push(MotifEdge {
                    a: index(&v[0], &what)?,
                    b: index(&v[1], &what)?,
                    edge_type: match v.get(2) {
                        None => None,
                        Some(PropertyValue::String(t)) => Some(t.clone()),
                        Some(other) => return Err(bad(format!("{what}: a type must be a string, got {other:?}"))),
                    },
                }),
                other => return Err(bad(format!("{what} must be [a, b] or [a, b, 'TYPE'], got {other:?}"))),
            }
        }
        let structure = Structure::resolve(store, structure.as_deref()).map_err(&bad)?;
        let (matches, _more) = motif(&structure, store, &pattern, limit).map_err(&bad)?;
        for m in matches {
            let mut rec = Record::new();
            rec.bind(
                "nodes".to_string(),
                Value::Property(PropertyValue::Array(
                    m.nodes.iter().map(|id| PropertyValue::Integer(id.as_u64() as i64)).collect(),
                )),
            );
            rec.bind(
                "distances".to_string(),
                Value::Property(PropertyValue::Array(m.distances.into_iter().map(PropertyValue::Float).collect())),
            );
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.sample.neighbors(seeds, {fanout, direction, weightProperty,
    /// batchSize, seed})` yielding `batch, hop, node, neighbour`: GNN-style
    /// neighbour sampling, one minibatch at a time (ML-02, #1717). See
    /// `samyama_graph_algorithms::neighbour_sampling` for the rules every
    /// sample keeps.
    ///
    /// `seeds` is a node id or a list of them. `fanout` is required: one
    /// entry per hop, each at least 1, or -1 for every neighbour. Sampling is
    /// uniform unless `weightProperty` names a weight. Each option is refused,
    /// not clamped, when it is out of range: a training set drawn from a
    /// silently substituted fanout is not the one the caller asked for.
    fn execute_neighbour_sampling(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        const WHAT: &str = "algo.sample.neighbors()";
        const DEFAULT_SEED: u64 = 42;
        Self::reject_unknown_config_keys(
            &self.args,
            "sample.neighbors",
            &["batchSize", "direction", "edgeType", "fanout", "label", "seed", "weightProperty"],
        )?;
        let bad = |msg: String| ExecutionError::bad_argument(format!("{WHAT}: {msg}"));

        let seed_ids: Vec<i64> = match self.args.first() {
            Some(Expression::Literal(PropertyValue::Integer(n))) => vec![*n],
            Some(Expression::Literal(PropertyValue::Array(items))) => items
                .iter()
                .map(|v| match v {
                    PropertyValue::Integer(n) => Ok(*n),
                    other => Err(bad(format!("every seed must be a node id, got {other:?}"))),
                })
                .collect::<ExecutionResult<_>>()?,
            _ => {
                return Err(bad(
                    "the first argument must be a node id or a list of node ids, \
                     e.g. algo.sample.neighbors([1, 2], {fanout: [10, 5]})"
                        .to_string(),
                ))
            }
        };
        if seed_ids.is_empty() {
            return Err(bad("the list of seed nodes is empty".to_string()));
        }

        let (mut fanout, mut direction, mut weight, mut batch_size, mut seed) =
            (None, crate::algo::SampleDirection::Out, None, None, DEFAULT_SEED);
        let (mut label, mut edge_type) = (None, None);
        for arg in &self.args {
            let Expression::Literal(PropertyValue::Map(m)) = arg else { continue };
            for (key, value) in m {
                match (key.as_str(), value) {
                    ("fanout", PropertyValue::Array(hops)) => {
                        let mut parsed = Vec::with_capacity(hops.len());
                        for (i, h) in hops.iter().enumerate() {
                            parsed.push(match h {
                                PropertyValue::Integer(-1) => crate::algo::Fanout::All,
                                PropertyValue::Integer(n) if *n >= 1 => crate::algo::Fanout::AtMost(*n as usize),
                                other => {
                                    return Err(bad(format!(
                                        "`fanout` entry {i} is {other:?}; each hop's fanout is a \
                                         whole number of at least 1, or -1 for every neighbour"
                                    )))
                                }
                            });
                        }
                        fanout = Some(parsed);
                    }
                    ("fanout", other) => {
                        return Err(bad(format!(
                            "`fanout` must be a list with one entry per hop, e.g. [10, 5]; got {other:?}"
                        )))
                    }
                    ("direction", PropertyValue::String(d)) => {
                        direction = match d.to_ascii_lowercase().as_str() {
                            "out" | "outgoing" => crate::algo::SampleDirection::Out,
                            "in" | "incoming" => crate::algo::SampleDirection::In,
                            "both" | "any" | "undirected" => crate::algo::SampleDirection::Both,
                            _ => return Err(bad(format!(
                                "unknown `direction` {d:?}; use 'out', 'in' or 'both'"
                            ))),
                        }
                    }
                    ("weightProperty", PropertyValue::String(w)) => weight = Some(w.clone()),
                    ("batchSize", PropertyValue::Integer(n)) if *n >= 1 => batch_size = Some(*n as usize),
                    ("batchSize", other) => {
                        return Err(bad(format!("`batchSize` must be at least 1, got {other:?}")))
                    }
                    ("seed", PropertyValue::Integer(n)) => seed = *n as u64,
                    ("label", PropertyValue::String(v)) => label = Some(v.clone()),
                    ("edgeType", PropertyValue::String(v)) => edge_type = Some(v.clone()),
                    (k @ ("direction" | "weightProperty" | "seed" | "label" | "edgeType"), other) => {
                        return Err(bad(format!("`{k}` has the wrong type: {other:?}")))
                    }
                    _ => {}
                }
            }
        }
        let Some(fanouts) = fanout else {
            return Err(bad(
                "`fanout` is required: one entry per hop, e.g. {fanout: [10, 5]}".to_string(),
            ));
        };
        if fanouts.is_empty() {
            return Err(bad("`fanout` is empty; give at least one hop".to_string()));
        }

        let view = self.view(store, label.as_deref(), edge_type.as_deref(), weight.as_deref())?;
        let mut seeds = Vec::with_capacity(seed_ids.len());
        for id in seed_ids {
            let idx = u64::try_from(id).ok().and_then(|raw| view.node_to_index.get(&raw).copied());
            seeds.push(idx.ok_or_else(|| {
                ExecutionError::RuntimeError(format!(
                    "{WHAT}: node {id} is not in the projected graph -- check the \
                     `label` and `edgeType` filters"
                ))
            })?);
        }
        let spec = crate::algo::SampleSpec {
            fanouts,
            direction,
            weighted: weight.is_some(),
            batch_size: batch_size.unwrap_or(seeds.len()),
            seed,
        };
        let rows = crate::algo::sample_neighbours(&view, &seeds, &spec).map_err(|e| match e {
            crate::algo::SampleError::BadWeight { from, to, weight: w } => bad(format!(
                "the relationship from node {from} to node {to} has `{}` = {w}; a sampling \
                 weight must be a finite number of at least 0",
                weight.as_deref().unwrap_or("weight")
            )),
            other => ExecutionError::RuntimeError(format!("{WHAT}: {other:?}")),
        })?;
        for r in rows {
            let mut rec = Record::new();
            rec.bind("batch".to_string(), Value::Property(PropertyValue::Integer(r.batch as i64)));
            rec.bind("hop".to_string(), Value::Property(PropertyValue::Integer(r.hop as i64)));
            self.bind_node(store, &mut rec, "node", r.node);
            self.bind_node(store, &mut rec, "neighbour", r.neighbour);
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.sample.forestFire`, `.snowball`, `.egoNetwork`, `.randomWalk` and
    /// `.stratified`: a smaller piece of the graph to train or test on (ML-03,
    /// #1720). See `samyama_graph_algorithms::subgraph_sampling` for what each
    /// method does and the rules every sample keeps.
    ///
    /// The first argument is the seed node(s): a node id or a list of them.
    /// Forest fire may omit it and start anywhere; stratified sampling takes
    /// none. Each option is refused, not clamped, when it is out of range: a
    /// sample drawn from a silently substituted size is not the one asked for.
    fn execute_subgraph_sampling(&mut self, store: &GraphStore, method: SubgraphMethod) -> ExecutionResult<()> {
        use SubgraphMethod::*;
        const DEFAULT_SEED: u64 = 42;
        let (name, keys): (&str, &[&str]) = match method {
            ForestFire => ("sample.forestFire", &["direction", "edgeType", "forwardProbability", "label", "seed", "size"]),
            Snowball => ("sample.snowball", &["direction", "edgeType", "hops", "label", "maxNodes", "perNode", "seed"]),
            EgoNetwork => ("sample.egoNetwork", &["direction", "edgeType", "hops", "label"]),
            RandomWalk => (
                "sample.randomWalk",
                &["direction", "edgeType", "label", "maxSteps", "restartProbability", "seed", "size"],
            ),
            Stratified => ("sample.stratified", &["fraction", "perStratum", "seed"]),
        };
        Self::reject_unknown_config_keys(&self.args, name, keys)?;
        let what = format!("algo.{name}()");
        let bad = |msg: String| ExecutionError::bad_argument(format!("{what}: {msg}"));

        let empty = HashMap::new();
        let config = self
            .args
            .iter()
            .find_map(|a| match a {
                Expression::Literal(PropertyValue::Map(m)) => Some(m),
                _ => None,
            })
            .unwrap_or(&empty);
        let int = |key: &str, min: i64| -> ExecutionResult<Option<i64>> {
            match config.get(key) {
                None => Ok(None),
                Some(PropertyValue::Integer(n)) if *n >= min => Ok(Some(*n)),
                Some(other) => Err(bad(format!("`{key}` must be a whole number of at least {min}, got {other:?}"))),
            }
        };
        let probability = |key: &str, default: f64| -> ExecutionResult<f64> {
            let p = match config.get(key) {
                None => return Ok(default),
                Some(PropertyValue::Float(f)) => *f,
                Some(PropertyValue::Integer(n)) => *n as f64,
                Some(other) => return Err(bad(format!("`{key}` must be a number between 0 and 1, got {other:?}"))),
            };
            if (0.0..=1.0).contains(&p) {
                Ok(p)
            } else {
                Err(bad(format!("`{key}` must be between 0 and 1, got {p}")))
            }
        };
        let text = |key: &str| -> ExecutionResult<Option<String>> {
            match config.get(key) {
                None => Ok(None),
                Some(PropertyValue::String(v)) => Ok(Some(v.clone())),
                Some(other) => Err(bad(format!("`{key}` must be a string, got {other:?}"))),
            }
        };
        let seed = match config.get("seed") {
            None => DEFAULT_SEED,
            Some(PropertyValue::Integer(n)) => *n as u64,
            Some(other) => return Err(bad(format!("`seed` must be a whole number, got {other:?}"))),
        };

        // The seed nodes: a node id or a list of them, as the first argument.
        let seed_ids: Option<Vec<i64>> = match self.args.first() {
            Some(Expression::Literal(PropertyValue::Integer(n))) => Some(vec![*n]),
            Some(Expression::Literal(PropertyValue::Array(items))) => Some(
                items
                    .iter()
                    .map(|v| match v {
                        PropertyValue::Integer(n) => Ok(*n),
                        other => Err(bad(format!("every seed must be a node id, got {other:?}"))),
                    })
                    .collect::<ExecutionResult<_>>()?,
            ),
            _ => None,
        };

        if method == Stratified {
            if seed_ids.is_some() {
                return Err(bad("stratified sampling draws from every node and takes no seed nodes".to_string()));
            }
            let allocation = match (config.get("fraction"), int("perStratum", 1)?) {
                (Some(_), Some(_)) => return Err(bad("give `fraction` or `perStratum`, not both".to_string())),
                (None, Some(k)) => crate::algo::StratumAllocation::PerStratum(k as usize),
                (Some(PropertyValue::Float(f)), None) if *f > 0.0 && *f <= 1.0 => {
                    crate::algo::StratumAllocation::Fraction(*f)
                }
                (Some(PropertyValue::Integer(1)), None) => crate::algo::StratumAllocation::Fraction(1.0),
                (Some(other), None) => {
                    return Err(bad(format!("`fraction` must be above 0 and at most 1, got {other:?}")))
                }
                (None, None) => {
                    return Err(bad(
                        "say how much of each label group to take: `fraction` (e.g. 0.1) or `perStratum` (e.g. 100)"
                            .to_string(),
                    ))
                }
            };
            // A node's stratum is its set of labels, sorted and joined, so
            // every node is in exactly one; an unlabelled node is in "".
            let population: Vec<(u64, String)> = store
                .all_nodes()
                .into_iter()
                .map(|n| {
                    let mut labels: Vec<&str> = n.labels.iter().map(|l| l.as_str()).collect();
                    labels.sort_unstable();
                    (n.id.as_u64(), labels.join(":"))
                })
                .collect();
            for (id, stratum) in crate::algo::stratified(&population, allocation, seed) {
                let mut rec = Record::new();
                self.bind_node(store, &mut rec, "node", id);
                rec.bind("stratum".to_string(), Value::Property(PropertyValue::String(stratum)));
                self.results.push(rec);
            }
            return Ok(());
        }

        let seed_ids = match (seed_ids, method) {
            (Some(ids), _) if ids.is_empty() => return Err(bad("the list of seed nodes is empty".to_string())),
            (Some(ids), _) => ids,
            (None, ForestFire) => Vec::new(),
            (None, _) => {
                return Err(bad(format!(
                    "the first argument must be a seed node id or a list of them, e.g. algo.{name}([1, 2], {{...}})"
                )))
            }
        };
        let direction = match text("direction")?.map(|d| d.to_ascii_lowercase()).as_deref() {
            None | Some("out") | Some("outgoing") => crate::algo::SampleDirection::Out,
            Some("in") | Some("incoming") => crate::algo::SampleDirection::In,
            Some("both") | Some("any") | Some("undirected") => crate::algo::SampleDirection::Both,
            Some(d) => return Err(bad(format!("unknown `direction` {d:?}; use 'out', 'in' or 'both'"))),
        };
        let (label, edge_type) = (text("label")?, text("edgeType")?);
        let view = self.view(store, label.as_deref(), edge_type.as_deref(), None)?;
        let mut seeds = Vec::with_capacity(seed_ids.len());
        for id in seed_ids {
            let idx = u64::try_from(id).ok().and_then(|raw| view.node_to_index.get(&raw).copied());
            seeds.push(idx.ok_or_else(|| {
                ExecutionError::RuntimeError(format!(
                    "{what}: node {id} is not in the projected graph -- check the `label` and `edgeType` filters"
                ))
            })?);
        }
        // The sample size, for the two methods that take one.
        let size = |view_nodes: usize| -> ExecutionResult<usize> {
            let Some(n) = int("size", 1)? else {
                return Err(bad("`size` is required: how many nodes the sample should hold".to_string()));
            };
            if n as usize > view_nodes {
                return Err(bad(format!(
                    "`size` is {n}, and the projected graph has only {view_nodes} nodes"
                )));
            }
            Ok(n as usize)
        };

        let (column, rows): (&str, Vec<(u64, i64)>) = match method {
            ForestFire => {
                let n = size(view.node_count)?;
                let p = probability("forwardProbability", 0.7)?;
                let order = crate::algo::forest_fire(&view, &seeds, n, p, direction, seed);
                ("position", order.into_iter().enumerate().map(|(i, id)| (id, i as i64)).collect())
            }
            RandomWalk => {
                let n = size(view.node_count)?;
                let p = probability("restartProbability", 0.15)?;
                let max_steps = int("maxSteps", 1)?.map_or(n.saturating_mul(100), |m| m as usize);
                let order = crate::algo::random_walk_sample(&view, &seeds, n, p, max_steps, direction, seed);
                ("position", order.into_iter().enumerate().map(|(i, id)| (id, i as i64)).collect())
            }
            Snowball => {
                let hops = int("hops", 1)?.unwrap_or(2) as usize;
                let per_node = match config.get("perNode") {
                    None | Some(PropertyValue::Integer(-1)) => crate::algo::Fanout::All,
                    Some(PropertyValue::Integer(k)) if *k >= 1 => crate::algo::Fanout::AtMost(*k as usize),
                    Some(other) => {
                        return Err(bad(format!(
                            "`perNode` must be at least 1, or -1 for every neighbour; got {other:?}"
                        )))
                    }
                };
                let max_nodes = int("maxNodes", 1)?.map(|m| m as usize);
                let got = crate::algo::snowball(&view, &seeds, hops, per_node, max_nodes, direction, seed);
                ("hop", got.into_iter().map(|(id, h)| (id, h as i64)).collect())
            }
            EgoNetwork => {
                let hops = int("hops", 0)?.unwrap_or(1) as usize;
                let got = crate::algo::ego_network(&view, &seeds, hops, direction);
                ("distance", got.into_iter().map(|(id, d)| (id, d as i64)).collect())
            }
            Stratified => unreachable!("answered above"),
        };
        for (id, n) in rows {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", id);
            rec.bind(column.to_string(), Value::Property(PropertyValue::Integer(n)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.negativeSampling({strategy, count, k, seed})` yielding `node1,
    /// node2`: pairs that are not edges, for training link prediction (ML-04,
    /// #1725). See `samyama_graph_algorithms::negative_sampling` for the three
    /// strategies and the rules every negative keeps.
    ///
    /// Each option is refused, not clamped, when it is out of range: a
    /// `count` of 0 or a `k` of 1 is a mistake to report, and a silent
    /// substitute would hand back a training set the caller did not ask for.
    fn execute_negative_sampling(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        /// Strategies by the name a caller passes.
        const STRATEGIES: [&str; 3] = ["random", "degree", "khop"];
        const DEFAULT_COUNT: i64 = 100;
        const DEFAULT_K: i64 = 2;
        const DEFAULT_SEED: u64 = 42;
        Self::reject_unknown_config_keys(
            &self.args,
            "negativeSampling",
            &["count", "edgeType", "k", "label", "seed", "strategy"],
        )?;
        let (mut strategy, mut count, mut k, mut seed) =
            ("random".to_string(), DEFAULT_COUNT, DEFAULT_K, DEFAULT_SEED);
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::String(v)) = m.get("strategy") {
                    strategy = v.to_lowercase();
                }
                if let Some(PropertyValue::Integer(v)) = m.get("count") {
                    count = *v;
                }
                if let Some(PropertyValue::Integer(v)) = m.get("k") {
                    k = *v;
                }
                if let Some(PropertyValue::Integer(v)) = m.get("seed") {
                    seed = *v as u64;
                }
            }
        }
        if count < 1 {
            return Err(ExecutionError::bad_argument(format!(
                "algo.negativeSampling(): `count` must be at least 1, got {count}"
            )));
        }
        let which = match strategy.as_str() {
            "random" => crate::algo::NegativeStrategy::Random,
            "degree" => crate::algo::NegativeStrategy::DegreeMatched,
            "khop" if k >= 2 => crate::algo::NegativeStrategy::KHop(k as usize),
            "khop" => {
                return Err(ExecutionError::bad_argument(format!(
                    "algo.negativeSampling(): `k` must be at least 2 for the khop strategy, \
                     got {k}; pairs 1 hop apart are edges"
                )))
            }
            other => {
                return Err(ExecutionError::bad_argument(format!(
                    "algo.negativeSampling(): unknown strategy `{other}`; use one of {}",
                    STRATEGIES.map(|s| format!("`{s}`")).join(", ")
                )))
            }
        };
        let view = self.structural_view(store)?;
        for (a, b) in crate::algo::negative_samples(&view, which, count as usize, seed) {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node1", a);
            self.bind_node(store, &mut rec, "node2", b);
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.articleRank()` -- PageRank that discounts prolific linkers.
    fn execute_article_rank(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        Self::reject_unknown_config_keys(&self.args, "articleRank", &["dampingFactor", "edgeType", "iterations", "label"])?;
        let (mut damping, mut iters) = (0.85f64, 20usize);
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::Float(v)) = m.get("dampingFactor") { damping = *v; }
                if let Some(PropertyValue::Integer(v)) = m.get("iterations") { iters = (*v).max(1) as usize; }
            }
        }
        let view = self.structural_view(store)?;
        let scores = crate::algo::article_rank(&view, damping, iters);
        for (id, s) in crate::algo::ranked(&view, &scores) {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", id);
            rec.bind("score".to_string(), Value::Property(PropertyValue::Float(s)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.katz({alpha, beta, iterations, tolerance})`.
    fn execute_katz(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        Self::reject_unknown_config_keys(&self.args, "katz", &["alpha", "beta", "edgeType", "iterations", "label", "tolerance"])?;
        let (mut alpha, mut beta, mut iters, mut tol) = (0.1f64, 1.0f64, 1000usize, 1e-6f64);
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::Float(v)) = m.get("alpha") { alpha = *v; }
                if let Some(PropertyValue::Float(v)) = m.get("beta") { beta = *v; }
                if let Some(PropertyValue::Integer(v)) = m.get("iterations") { iters = (*v).max(1) as usize; }
                if let Some(PropertyValue::Float(v)) = m.get("tolerance") { tol = *v; }
            }
        }
        let view = self.structural_view(store)?;
        // Non-convergence is refused, not rounded off. `alpha` above the
        // reciprocal of the largest eigenvalue makes the sum diverge, and the
        // last iterate is still a well-formed vector -- returning it would
        // hand back a plausible ranking computed from a divergent series.
        let Some(scores) = crate::algo::katz_centrality(&view, alpha, beta, iters, tol) else {
            return Err(ExecutionError::bad_argument(format!(
                "algo.katz() did not converge in {iters} iterations at alpha={alpha}. \
                 Katz needs alpha below 1/lambda_max; try a smaller alpha."
            )));
        };
        for (id, sc) in crate::algo::ranked_scores(&view, &scores) {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", id);
            rec.bind("score".to_string(), Value::Property(PropertyValue::Float(sc)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.hits({iterations, tolerance})` yielding `node, hub, authority`.
    ///
    /// Both scores from one call, because neither means anything alone: a hub
    /// is defined by the authorities it points at and vice versa. Two
    /// procedures would run the same fixed point twice and invite a caller to
    /// compare hubs from one run with authorities from another.
    fn execute_hits(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        Self::reject_unknown_config_keys(&self.args, "hits", &["edgeType", "iterations", "label", "tolerance"])?;
        let (mut iters, mut tol) = (500usize, 1e-8f64);
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::Integer(v)) = m.get("iterations") { iters = (*v).max(1) as usize; }
                if let Some(PropertyValue::Float(v)) = m.get("tolerance") { tol = *v; }
            }
        }
        let view = self.structural_view(store)?;
        let Some((hubs, auth)) = crate::algo::hits(&view, iters, tol) else {
            return Err(ExecutionError::bad_argument(format!(
                "algo.hits() did not converge in {iters} iterations"
            )));
        };
        let mut order: Vec<usize> = (0..view.node_count).collect();
        order.sort_by(|&a, &b| {
            auth[b].partial_cmp(&auth[a]).unwrap_or(std::cmp::Ordering::Equal)
                .then(view.index_to_node[a].cmp(&view.index_to_node[b]))
        });
        for i in order {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", view.index_to_node[i]);
            rec.bind("hub".to_string(), Value::Property(PropertyValue::Float(hubs[i])));
            rec.bind("authority".to_string(), Value::Property(PropertyValue::Float(auth[i])));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.personalizedPageRank([sourceIds], {dampingFactor, iterations})`.
    fn execute_personalised_page_rank(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        let mut sources: Vec<usize> = Vec::new();
        let (mut damping, mut iters) = (0.85f64, 100usize);
        for arg in &self.args {
            match arg {
                Expression::Literal(PropertyValue::Array(a)) => {
                    for v in a {
                        if let PropertyValue::Integer(id) = v {
                            if let Some(ix) = crate::algo::index_of(&view, *id as u64) {
                                sources.push(ix);
                            }
                        }
                    }
                }
                Expression::Literal(PropertyValue::Integer(id)) => {
                    if let Some(ix) = crate::algo::index_of(&view, *id as u64) {
                        sources.push(ix);
                    }
                }
                Expression::Literal(PropertyValue::Map(m)) => {
                    if let Some(PropertyValue::Float(v)) = m.get("dampingFactor") { damping = *v; }
                    if let Some(PropertyValue::Integer(v)) = m.get("iterations") { iters = (*v).max(1) as usize; }
                }
                _ => {}
            }
        }
        let scores = crate::algo::personalised_page_rank(&view, &sources, damping, iters, 1e-10);
        for (id, sc) in crate::algo::ranked_scores(&view, &scores) {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", id);
            rec.bind("score".to_string(), Value::Property(PropertyValue::Float(sc)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.voteRank({k})` yielding the elected nodes in election order.
    fn execute_vote_rank(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let mut k = 10usize;
        for arg in &self.args {
            match arg {
                Expression::Literal(PropertyValue::Integer(v)) => k = (*v).max(0) as usize,
                Expression::Literal(PropertyValue::Map(m)) => {
                    if let Some(PropertyValue::Integer(v)) = m.get("k") { k = (*v).max(0) as usize; }
                }
                _ => {}
            }
        }
        let view = self.structural_view(store)?;
        // Election order is the result, not a detail: the second choice is
        // second *because* the first suppressed its neighbourhood, so
        // re-sorting by any score would destroy the thing that makes VoteRank
        // different from top-k by degree.
        for (rank, ix) in crate::algo::vote_rank(&view, k).into_iter().enumerate() {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", view.index_to_node[ix]);
            rec.bind("rank".to_string(), Value::Property(PropertyValue::Integer(rank as i64 + 1)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// One `usize` config value, or a default.
    fn usize_arg(&self, key: &str, default: usize) -> usize {
        for arg in &self.args {
            match arg {
                Expression::Literal(PropertyValue::Integer(v)) => return (*v).max(0) as usize,
                Expression::Literal(PropertyValue::Map(m)) => {
                    if let Some(PropertyValue::Integer(v)) = m.get(key) {
                        return (*v).max(0) as usize;
                    }
                }
                _ => {}
            }
        }
        default
    }

    /// `true` when the projected view stores each undirected edge once.
    ///
    /// Always true for `structural_view`, which builds from the store's edges
    /// as written. Named rather than passed as a bare `true` at fifteen call
    /// sites, because a bare boolean at a call site is the thing that gets
    /// flipped by accident and halves or doubles an answer without failing.
    const COLLAPSE: bool = true;

    /// `algo.bellmanFord(source)` — shortest paths with negative weights.
    fn execute_bellman_ford(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        // Weighted, because Bellman-Ford exists precisely for the weights.
        // `structural_view` carries `weights` when a `weightProperty` is given
        // and unit weights otherwise, which is the right default: an
        // unweighted graph has no negative edges and Bellman-Ford degenerates
        // to BFS, correctly.
        let view = self.structural_view(store)?;
        let src = self.temporal_node_arg(&view, 0, "a source")?;
        let Some(dist) = crate::algo::bellman_ford(&view, src) else {
            return Err(ExecutionError::coded(
                crate::query::error_code::BAD_ARGUMENT,
                "algo.bellmanFord(): a negative cycle is reachable from this source, \
                 so no shortest path exists. Any distance returned would be arbitrary.",
            ));
        };
        for (i, d) in dist.iter().enumerate() {
            let Some(d) = d else { continue };
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", view.index_to_node[i]);
            rec.bind("distance".to_string(), Value::Property(PropertyValue::Float(*d)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.allPairsShortestPath()` — hop distance for every reachable pair.
    fn execute_all_pairs(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        let mut pairs: Vec<((usize, usize), usize)> =
            crate::algo::all_pairs_hops(&view).into_iter().collect();
        pairs.sort();
        for ((a, b), d) in pairs {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "source", view.index_to_node[a]);
            self.bind_node(store, &mut rec, "target", view.index_to_node[b]);
            rec.bind("hops".to_string(), Value::Property(PropertyValue::Integer(d as i64)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.wienerIndex()` — one number for how spread out the graph is.
    fn execute_wiener(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        let Some(w) = crate::algo::wiener_index(&view) else {
            return Err(ExecutionError::coded(
                crate::query::error_code::BAD_ARGUMENT,
                "algo.wienerIndex(): some pair is unreachable, so the sum over all \
                 pairs is infinite. Use algo.wcc() to find the components, or \
                 algo.globalEfficiency() which stays finite on a disconnected graph.",
            ));
        };
        let mut rec = Record::new();
        rec.bind("wienerIndex".to_string(), Value::Property(PropertyValue::Float(w)));
        self.results.push(rec);
        Ok(())
    }

    /// `algo.dagLongestPath()`.
    fn execute_dag_longest_path(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        let Some(path) = crate::algo::dag_longest_path(&view) else {
            return Err(ExecutionError::coded(
                crate::query::error_code::BAD_ARGUMENT,
                "algo.dagLongestPath(): the graph has a cycle, so there is no longest \
                 path -- going round again is always longer. Use algo.findCycle() to \
                 see where.",
            ));
        };
        for (i, ix) in path.iter().enumerate() {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", view.index_to_node[*ix]);
            rec.bind("position".to_string(), Value::Property(PropertyValue::Integer(i as i64)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.transitiveClosure()` — every reachable ordered pair.
    fn execute_transitive_closure(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        for (a, b) in crate::algo::transitive_closure(&view) {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "source", view.index_to_node[a]);
            self.bind_node(store, &mut rec, "target", view.index_to_node[b]);
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.bipartite()` yielding `node, side`.
    fn execute_bipartite(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        let Some((left, right)) = crate::algo::bipartite_sets(&view, Self::COLLAPSE) else {
            return Err(ExecutionError::coded(
                crate::query::error_code::BAD_ARGUMENT,
                "algo.bipartite(): the graph has an odd cycle, so it cannot be split \
                 into two sides. Use algo.findCycle() to see one.",
            ));
        };
        for (side, group) in [(0i64, left), (1i64, right)] {
            for ix in group {
                let mut rec = Record::new();
                self.bind_node(store, &mut rec, "node", view.index_to_node[ix]);
                rec.bind("side".to_string(), Value::Property(PropertyValue::Integer(side)));
                self.results.push(rec);
            }
        }
        Ok(())
    }

    /// `algo.maximalMatching()` yielding `source, target`.
    fn execute_matching(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        for (a, b) in crate::algo::maximal_matching(&view, Self::COLLAPSE) {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "source", view.index_to_node[a]);
            self.bind_node(store, &mut rec, "target", view.index_to_node[b]);
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.colouring()` yielding `node, colour`.
    fn execute_colouring(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        let colours = crate::algo::greedy_colouring(&view, Self::COLLAPSE);
        for (i, c) in colours.iter().enumerate() {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", view.index_to_node[i]);
            rec.bind("colour".to_string(), Value::Property(PropertyValue::Integer(*c as i64)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.dominatingSet()`.
    fn execute_dominating_set(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        for ix in crate::algo::dominating_set(&view, Self::COLLAPSE) {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", view.index_to_node[ix]);
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.kTruss({k})`.
    fn execute_k_truss(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let k = self.usize_arg("k", 3);
        let view = self.structural_view(store)?;
        for ix in crate::algo::k_truss(&view, k, Self::COLLAPSE) {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", view.index_to_node[ix]);
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.transitivity()` — the global clustering coefficient.
    fn execute_transitivity(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        let Some(t) = crate::algo::transitivity(&view, Self::COLLAPSE) else {
            return Err(ExecutionError::coded(
                crate::query::error_code::BAD_ARGUMENT,
                "algo.transitivity(): no connected triple exists, so the ratio is 0/0. \
                 A graph with no triples and one whose triples never close are \
                 different graphs and this cannot report them as the same number.",
            ));
        };
        let mut rec = Record::new();
        rec.bind("transitivity".to_string(), Value::Property(PropertyValue::Float(t)));
        self.results.push(rec);
        Ok(())
    }

    /// `algo.globalEfficiency()`.
    fn execute_global_efficiency(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        let Some(e) = crate::algo::global_efficiency(&view, Self::COLLAPSE) else {
            return Err(ExecutionError::coded(
                crate::query::error_code::BAD_ARGUMENT,
                "algo.globalEfficiency() needs at least two nodes",
            ));
        };
        let mut rec = Record::new();
        rec.bind("efficiency".to_string(), Value::Property(PropertyValue::Float(e)));
        self.results.push(rec);
        Ok(())
    }

    /// `algo.squareClustering()` — clustering for graphs with no triangles.
    fn execute_square_clustering(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        for i in 0..view.node_count {
            let Some(sc) = crate::algo::square_clustering(&view, i, Self::COLLAPSE) else {
                continue; // fewer than two neighbours: no square to close
            };
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", view.index_to_node[i]);
            rec.bind("coefficient".to_string(), Value::Property(PropertyValue::Float(sc)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.richClub({k})`.
    fn execute_rich_club(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let k = self.usize_arg("k", 1);
        let view = self.structural_view(store)?;
        let Some(c) = crate::algo::rich_club_coefficient(&view, k, Self::COLLAPSE) else {
            return Err(ExecutionError::coded(
                crate::query::error_code::BAD_ARGUMENT,
                format!("algo.richClub(): fewer than two nodes have degree above {k}, \
                         and fewer than two members is not a club"),
            ));
        };
        let mut rec = Record::new();
        rec.bind("coefficient".to_string(), Value::Property(PropertyValue::Float(c)));
        self.results.push(rec);
        Ok(())
    }

    /// `algo.biconnectedComponents()` yielding `node, componentId`.
    fn execute_biconnected(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        for (cid, comp) in crate::algo::biconnected_components(&view, Self::COLLAPSE)
            .into_iter().enumerate()
        {
            for ix in comp {
                let mut rec = Record::new();
                self.bind_node(store, &mut rec, "node", view.index_to_node[ix]);
                rec.bind("componentId".to_string(),
                         Value::Property(PropertyValue::Integer(cid as i64)));
                self.results.push(rec);
            }
        }
        Ok(())
    }

    /// `algo.nodeSimilarity({topK, cutoff})`.
    fn execute_node_similarity(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        Self::reject_unknown_config_keys(&self.args, "nodeSimilarity", &["cutoff", "edgeType", "label", "topK"])?;
        let k = self.usize_arg("topK", 10);
        let mut cutoff = 0.0f64;
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::Float(v)) = m.get("cutoff") { cutoff = *v; }
            }
        }
        let view = self.structural_view(store)?;
        for (a, b, s) in crate::algo::node_similarity(&view, k, cutoff) {
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", view.index_to_node[a]);
            self.bind_node(store, &mut rec, "other", view.index_to_node[b]);
            rec.bind("similarity".to_string(), Value::Property(PropertyValue::Float(s)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.overlap()` / `algo.cosine()` over every pair that has one.
    fn execute_pair_similarity(&mut self, store: &GraphStore, overlap: bool)
        -> ExecutionResult<()>
    {
        let view = self.structural_view(store)?;
        for a in 0..view.node_count {
            for b in (a + 1)..view.node_count {
                let s = if overlap {
                    crate::algo::overlap_coefficient(&view, a, b)
                } else {
                    crate::algo::cosine_similarity(&view, a, b)
                };
                let Some(s) = s else { continue };
                let mut rec = Record::new();
                self.bind_node(store, &mut rec, "node", view.index_to_node[a]);
                self.bind_node(store, &mut rec, "other", view.index_to_node[b]);
                rec.bind("similarity".to_string(), Value::Property(PropertyValue::Float(s)));
                self.results.push(rec);
            }
        }
        Ok(())
    }

    /// `algo.effectiveSize()` / `algo.constraint()` — Burt's structural holes.
    fn execute_structural_holes(&mut self, store: &GraphStore, effective: bool)
        -> ExecutionResult<()>
    {
        let view = self.structural_view(store)?;
        for i in 0..view.node_count {
            let v = if effective {
                crate::algo::effective_size(&view, i)
            } else {
                crate::algo::constraint(&view, i)
            };
            let Some(v) = v else { continue }; // isolated: nothing to broker
            let mut rec = Record::new();
            self.bind_node(store, &mut rec, "node", view.index_to_node[i]);
            rec.bind("value".to_string(), Value::Property(PropertyValue::Float(v)));
            self.results.push(rec);
        }
        Ok(())
    }

    /// `algo.reciprocity()`.
    fn execute_reciprocity(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let view = self.structural_view(store)?;
        let Some(r) = crate::algo::reciprocity(&view) else {
            return Err(ExecutionError::coded(
                crate::query::error_code::BAD_ARGUMENT,
                "algo.reciprocity(): the graph has no directed edges, so there is no \
                 ratio to report",
            ));
        };
        let mut rec = Record::new();
        rec.bind("reciprocity".to_string(), Value::Property(PropertyValue::Float(r)));
        self.results.push(rec);
        Ok(())
    }

    fn execute_cdlp(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        Self::reject_unknown_config_keys(&self.args, "cdlp", &["maxIterations"])?;
        // Arguments: (label?, edge_type?, config_map?)
        let mut label = None;
        let mut edge_type = None;
        let mut config = crate::algo::CdlpConfig::default();

        if !self.args.is_empty() {
            if let Expression::Literal(PropertyValue::String(s)) = &self.args[0] {
                label = Some(s.clone());
            }
        }
        if self.args.len() > 1 {
            if let Expression::Literal(PropertyValue::String(s)) = &self.args[1] {
                edge_type = Some(s.clone());
            }
        }
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(PropertyValue::Integer(i)) = m.get("maxIterations") {
                    config.max_iterations = *i as usize;
                }
            }
        }

        let view = self.view(store, label.as_deref(), edge_type.as_deref(), None)?;
        let result = crate::algo::cdlp(&view, &config);

        for (node_id, community_id) in result.labels {
            let nid = NodeId::new(node_id);
            let mut record = Record::new();
            if let Some(node) = store.get_node(nid) {
                record.bind("node".to_string(), Value::Node(nid, Box::new(node.clone())));
                record.bind(
                    "communityId".to_string(),
                    Value::Property(PropertyValue::Integer(community_id as i64)),
                );
                self.results.push(record);
            }
        }

        // Sort by communityId **and then by node**, which is what makes the
        // output deterministic. Sorting on the community alone leaves the
        // order *within* a community to the map iteration that produced it, so
        // two runs of the same query over the same graph returned the same
        // communities with the rows shuffled -- n2,n1,n0 one time and n1,n2,n0
        // the next.
        //
        // That is a LANG-14 violation ("same query + same data => identical
        // ordered output") and it was invisible until two algorithms were
        // compared against each other, because a single run always looks
        // sorted (#1019).
        self.sort_results_deterministically(|r| {
            r.get("communityId").and_then(|v| v.as_property()).and_then(|p| p.as_integer())
                .unwrap_or(i64::MAX)
        });

        Ok(())
    }

    /// CALL algo.lcc(label?, edge_type?) YIELD node, coefficient
    ///
    /// Local clustering coefficient (LDBC LCC). CPU-first; routes to the GPU automatically
    /// above the size threshold when built with `--features gpu`.
    fn execute_lcc(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        // Arguments: (label?, edge_type?)
        let mut label = None;
        let mut edge_type = None;

        if !self.args.is_empty() {
            if let Expression::Literal(PropertyValue::String(s)) = &self.args[0] {
                label = Some(s.clone());
            }
        }
        if self.args.len() > 1 {
            if let Expression::Literal(PropertyValue::String(s)) = &self.args[1] {
                edge_type = Some(s.clone());
            }
        }

        let view = self.view(store, label.as_deref(), edge_type.as_deref(), None)?;
        let result = crate::algo::local_clustering_coefficient(&view);

        for (node_id, coeff) in result.coefficients {
            let nid = NodeId::new(node_id);
            let mut record = Record::new();
            if let Some(node) = store.get_node(nid) {
                record.bind("node".to_string(), Value::Node(nid, Box::new(node.clone())));
                record.bind(
                    "coefficient".to_string(),
                    Value::Property(PropertyValue::Float(coeff)),
                );
                self.results.push(record);
            }
        }

        // Coefficient descending, then node id.
        self.sort_results_deterministically(|r| {
            std::cmp::Reverse(ordered_float(r, "coefficient"))
        });

        Ok(())
    }

    /// The config key that turns an embedding call into a stream (#1736):
    /// `CALL algo.fastRP('Node', {write: false})` returns the rows and stores
    /// nothing.
    ///
    /// The embeddings write by default, unlike every other algorithm here,
    /// because ML-06 asks for them "stored as vector properties" (see
    /// `execute_fastrp`). Turning that default round would silently stop
    /// existing callers' writes, so the stream is the opt-in instead.
    pub const EMBEDDING_WRITE_KEY: &'static str = "write";

    /// The procedures that write by default and stream on `write: false`.
    pub const EMBEDDING_PROCEDURES: &'static [&'static str] = &["fastrp", "node2vec"];

    /// Is this a `CALL` to an embedding procedure that asks not to write?
    ///
    /// Read from literal config maps, as `call_writes` reads `writeProperty`,
    /// so the router and the operator see the same request. Only the literal
    /// `false` counts; anything else is refused by `embedding_write_target`
    /// on the write path, with its reason.
    pub fn embedding_streams(name: &str, args: &[Expression]) -> bool {
        Self::EMBEDDING_PROCEDURES.contains(&Self::canonical_name(name).as_str())
            && args.iter().any(|arg| {
                matches!(
                    arg,
                    Expression::Literal(PropertyValue::Map(m))
                        if m.get(Self::EMBEDDING_WRITE_KEY) == Some(&PropertyValue::Boolean(false))
                )
            })
    }

    /// Where an embedding call stores its vectors: `Some(property)` to write
    /// (`writeProperty`, default `embedding`), `None` to stream only.
    ///
    /// `write: false` with a `writeProperty` is refused rather than resolved
    /// one way or the other: the call asks for two opposite things, and
    /// either guess loses a write or makes one the caller did not ask for.
    fn embedding_write_target(&self, call: &str) -> ExecutionResult<Option<String>> {
        let mut write = true;
        let mut property = None;
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                match m.get(Self::EMBEDDING_WRITE_KEY) {
                    None => {}
                    Some(PropertyValue::Boolean(b)) => write = *b,
                    Some(other) => {
                        return Err(ExecutionError::bad_argument(format!(
                            "{call}: `{}` must be a boolean, got {other:?}",
                            Self::EMBEDDING_WRITE_KEY
                        )))
                    }
                }
                match m.get(Self::WRITE_PROPERTY_KEY) {
                    None => {}
                    Some(PropertyValue::String(s)) if !s.trim().is_empty() => {
                        property = Some(s.clone())
                    }
                    Some(other) => {
                        return Err(ExecutionError::bad_argument(format!(
                            "{call}: `{}` must be a non-empty property name, got {other:?}",
                            Self::WRITE_PROPERTY_KEY
                        )))
                    }
                }
            }
        }
        match (write, property) {
            (false, Some(p)) => Err(ExecutionError::bad_argument(format!(
                "{call}: `{}: false` asks for no write and `{}: '{p}'` asks for one. \
                 Drop one of them.",
                Self::EMBEDDING_WRITE_KEY,
                Self::WRITE_PROPERTY_KEY
            ))),
            (false, None) => Ok(None),
            (true, p) => Ok(Some(p.unwrap_or_else(|| "embedding".to_string()))),
        }
    }

    /// Store each embedding (when `target` names a property) and emit its row.
    ///
    /// Stored as `PropertyValue::Vector`, `f32` per dimension -- the type a
    /// float list literal parses to and the one the vector index reads
    /// directly -- rather than an `Array` of `Float` values, each of which is
    /// a full `PropertyValue` (#1736). The narrowing to `f32` is deliberate
    /// here and nowhere else: a list literal stays 64-bit (#628), but an
    /// embedding is a vector, and 4 bytes a dimension instead of a whole
    /// `PropertyValue` is what makes one per node affordable. The row carries the same `f32` values,
    /// so what a stream returns is exactly what a write would have stored.
    fn emit_embeddings(
        &mut self,
        store: &mut GraphStore,
        tenant_id: &str,
        call: &str,
        target: Option<&str>,
        embeddings: Vec<(NodeId, Vec<f64>)>,
    ) -> ExecutionResult<()> {
        for (id, embedding) in embeddings {
            let vector: Vec<f32> = embedding.into_iter().map(|f| f as f32).collect();
            if let Some(property) = target {
                store
                    .set_node_property(
                        tenant_id,
                        id,
                        property.to_string(),
                        PropertyValue::Vector(vector.clone()),
                    )
                    .map_err(|e| {
                        ExecutionError::RuntimeError(format!(
                            "{call}: failed to write `{property}`: {e}"
                        ))
                    })?;
            }
            self.push_embedding_row(store, id, vector);
        }
        Ok(())
    }

    /// The read-path run of fastRP or node2vec: `write: false`, streamed.
    ///
    /// The write target is still read, so `write: false` together with a
    /// `writeProperty` is refused with its reason here too. Kept out of the
    /// dispatch match so the arm stays one line: the catalogue test reads
    /// algorithm names from lines there that start with a string literal.
    fn execute_embedding_stream(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let fastrp = Self::canonical_name(&self.name) == "fastrp";
        let call = if fastrp { "algo.fastRP" } else { "algo.node2vec" };
        if self.embedding_write_target(call)?.is_some() {
            return Err(ExecutionError::RuntimeError(format!(
                "{call} writes unless `{}: false`, and writing requires write \
                 access (MutQueryExecutor)",
                Self::EMBEDDING_WRITE_KEY
            )));
        }
        let embeddings = if fastrp {
            self.fastrp_embeddings(store)?
        } else {
            self.node2vec_embeddings(store)?
        };
        self.stream_embeddings(store, embeddings);
        Ok(())
    }

    /// The read path's half of `emit_embeddings`: rows only, nothing stored.
    fn stream_embeddings(&mut self, store: &GraphStore, embeddings: Vec<(NodeId, Vec<f64>)>) {
        for (id, embedding) in embeddings {
            let vector: Vec<f32> = embedding.into_iter().map(|f| f as f32).collect();
            self.push_embedding_row(store, id, vector);
        }
    }

    fn push_embedding_row(&mut self, store: &GraphStore, id: NodeId, vector: Vec<f32>) {
        if let Some(node) = store.get_node(id) {
            let mut record = Record::new();
            record.bind("node".to_string(), Value::Node(id, Box::new(node.clone())));
            record.bind(
                "embedding".to_string(),
                Value::List(
                    vector
                        .into_iter()
                        .map(|f| Value::Property(PropertyValue::Float(f as f64)))
                        .collect(),
                ),
            );
            self.results.push(record);
        }
    }

    /// `CALL algo.fastRP(label?, {embeddingDimension, iterationWeights, seed,
    /// normalize, writeProperty, write, edgeType}) YIELD node, embedding` --
    /// FastRP graph embeddings (ML-06).
    ///
    /// Writes by default, unlike every other algorithm here: ML-06 asks for
    /// the embedding "stored as vector properties", not only streamed, so this
    /// stores `writeProperty` (default `embedding`) on every node in scope
    /// before returning it as a row, and needs write access to do it, like
    /// `algo.or.solve`. `write: false` streams instead, stores nothing, and
    /// runs on the read path (#1736). Running it again overwrites the stored
    /// vectors, which is how they are refreshed.
    fn execute_fastrp(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<()> {
        let target = self.embedding_write_target("algo.fastRP")?;
        let embeddings = self.fastrp_embeddings(store)?;
        self.emit_embeddings(store, tenant_id, "algo.fastRP", target.as_deref(), embeddings)
    }

    /// FastRP's config and run, shared by the write and the read path.
    fn fastrp_embeddings(&self, store: &GraphStore) -> ExecutionResult<Vec<(NodeId, Vec<f64>)>> {
        Self::reject_unknown_config_keys(&self.args, "fastRP", &[
            "label", "edgeType", "embeddingDimension", "iterationWeights", "seed",
            "normalize", "writeProperty", "write",
        ])?;
        let view = self.structural_view(store)?;
        let mut config = crate::algo::FastRpConfig::default();
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(v) = m.get("embeddingDimension") {
                    match v {
                        PropertyValue::Integer(d) if *d >= 1 => config.dimension = *d as usize,
                        other => return Err(ExecutionError::bad_argument(format!(
                            "algo.fastRP: embeddingDimension must be a positive integer, got {other:?}"
                        ))),
                    }
                }
                if let Some(PropertyValue::Array(items)) = m.get("iterationWeights") {
                    let mut weights = Vec::with_capacity(items.len());
                    for item in items {
                        match item {
                            PropertyValue::Float(f) => weights.push(*f),
                            PropertyValue::Integer(i) => weights.push(*i as f64),
                            other => return Err(ExecutionError::TypeError(format!(
                                "algo.fastRP: iterationWeights must be numbers, got {other:?}"
                            ))),
                        }
                    }
                    if weights.is_empty() {
                        return Err(ExecutionError::bad_argument(
                            "algo.fastRP: iterationWeights must not be empty".to_string(),
                        ));
                    }
                    config.iteration_weights = weights;
                }
                if let Some(PropertyValue::Integer(v)) = m.get("seed") { config.seed = *v as u64; }
                if let Some(PropertyValue::Boolean(b)) = m.get("normalize") { config.normalize = *b; }
            }
        }
        let embeddings = crate::algo::fastrp(&view, &config);
        Ok(embeddings
            .into_iter()
            .enumerate()
            .map(|(idx, e)| (NodeId::new(view.index_to_node[idx]), e))
            .collect())
    }

    /// `CALL algo.node2vec(label?, {embeddingDimension, walkLength,
    /// walksPerNode, returnFactor, inOutFactor, windowSize, seed,
    /// writeProperty, write, edgeType}) YIELD node, embedding` -- node2vec
    /// graph embeddings (ML-06).
    ///
    /// **This runs node2vec's real biased 2nd-order random walks
    /// (`returnFactor` = p, `inOutFactor` = q) but embeds them with a
    /// random-projection of the walks' co-occurrence counts, not
    /// skip-gram/word2vec training.** See `samyama_graph_algorithms::embeddings`
    /// for what that means and why. Calling this "node2vec" is only honest
    /// with that caveat attached, so it is repeated at both call sites.
    ///
    /// Writes by default and streams on `write: false`, as `algo.fastRP` does
    /// above.
    fn execute_node2vec(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<()> {
        let target = self.embedding_write_target("algo.node2vec")?;
        let embeddings = self.node2vec_embeddings(store)?;
        self.emit_embeddings(store, tenant_id, "algo.node2vec", target.as_deref(), embeddings)
    }

    /// node2vec's config and run, shared by the write and the read path.
    fn node2vec_embeddings(&self, store: &GraphStore) -> ExecutionResult<Vec<(NodeId, Vec<f64>)>> {
        Self::reject_unknown_config_keys(&self.args, "node2vec", &[
            "label", "edgeType", "embeddingDimension", "walkLength", "walksPerNode",
            "returnFactor", "inOutFactor", "windowSize", "seed", "writeProperty", "write",
        ])?;
        let view = self.structural_view(store)?;
        let mut config = crate::algo::Node2VecConfig::default();
        for arg in &self.args {
            if let Expression::Literal(PropertyValue::Map(m)) = arg {
                if let Some(v) = m.get("embeddingDimension") {
                    match v {
                        PropertyValue::Integer(d) if *d >= 1 => config.dimension = *d as usize,
                        other => return Err(ExecutionError::bad_argument(format!(
                            "algo.node2vec: embeddingDimension must be a positive integer, got {other:?}"
                        ))),
                    }
                }
                if let Some(PropertyValue::Integer(v)) = m.get("walkLength") {
                    if *v < 2 {
                        return Err(ExecutionError::bad_argument(
                            "algo.node2vec: walkLength must be at least 2".to_string(),
                        ));
                    }
                    config.walk_length = *v as usize;
                }
                if let Some(PropertyValue::Integer(v)) = m.get("walksPerNode") {
                    if *v < 1 {
                        return Err(ExecutionError::bad_argument(
                            "algo.node2vec: walksPerNode must be at least 1".to_string(),
                        ));
                    }
                    config.walks_per_node = *v as usize;
                }
                if let Some(v) = m.get("returnFactor") {
                    config.return_factor = match v {
                        PropertyValue::Float(f) => *f,
                        PropertyValue::Integer(i) => *i as f64,
                        other => return Err(ExecutionError::TypeError(format!(
                            "algo.node2vec: returnFactor must be a number, got {other:?}"
                        ))),
                    };
                }
                if let Some(v) = m.get("inOutFactor") {
                    config.in_out_factor = match v {
                        PropertyValue::Float(f) => *f,
                        PropertyValue::Integer(i) => *i as f64,
                        other => return Err(ExecutionError::TypeError(format!(
                            "algo.node2vec: inOutFactor must be a number, got {other:?}"
                        ))),
                    };
                }
                if let Some(PropertyValue::Integer(v)) = m.get("windowSize") {
                    if *v < 1 {
                        return Err(ExecutionError::bad_argument(
                            "algo.node2vec: windowSize must be at least 1".to_string(),
                        ));
                    }
                    config.window_size = *v as usize;
                }
                if let Some(PropertyValue::Integer(v)) = m.get("seed") { config.seed = *v as u64; }
            }
        }

        let embeddings = crate::algo::node2vec(&view, &config);
        Ok(embeddings
            .into_iter()
            .enumerate()
            .map(|(idx, e)| (NodeId::new(view.index_to_node[idx]), e))
            .collect())
    }

    /// CALL algo.pca(label, properties, nComponents?) YIELD node, projection
    ///
    /// Principal component analysis over numeric node properties: one row per
    /// node, `projection` its coordinates on the first `nComponents` components
    /// (default 2). The algorithm lived in the algorithms crate and the SDK, and
    /// Cypher refused it as an unknown algorithm (#1022).
    ///
    /// Features are read through `node_property` -- the column first -- so a
    /// graph restored from a snapshot, whose nodes carry no row copy, reads its
    /// real values. An integer or a float is its value; anything else, or an
    /// absent property, is 0.0, as in the SDK. Rows are in node-id order.
    fn execute_pca(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let empty = Record::new();
        let arg = |i: usize| -> ExecutionResult<Option<Value>> {
            match self.args.get(i) {
                Some(e) => eval_expression(e, &empty, store).map(Some),
                None => Ok(None),
            }
        };
        let label = match arg(0)? {
            None | Some(Value::Null) | Some(Value::Property(PropertyValue::Null)) => None,
            Some(Value::Property(PropertyValue::String(s))) => Some(s),
            Some(other) => {
                return Err(ExecutionError::TypeError(format!(
                    "algo.pca: the label must be a string or null, got {other:?}"
                )))
            }
        };
        let name_of = |v: Value| -> ExecutionResult<String> {
            match v {
                Value::Property(PropertyValue::String(s)) => Ok(s),
                other => Err(ExecutionError::TypeError(format!(
                    "algo.pca: property names must be strings, got {other:?}"
                ))),
            }
        };
        let properties: Vec<String> = match arg(1)? {
            Some(Value::List(items)) => items.into_iter().map(name_of).collect::<ExecutionResult<_>>()?,
            Some(Value::Property(PropertyValue::Array(items))) => items
                .into_iter()
                .map(|p| name_of(Value::Property(p)))
                .collect::<ExecutionResult<_>>()?,
            _ => {
                return Err(ExecutionError::RuntimeError(
                    "algo.pca requires a list of property names: CALL algo.pca('Label', ['a', 'b'], 2)"
                        .to_string(),
                ))
            }
        };
        if properties.is_empty() {
            return Err(ExecutionError::RuntimeError(
                "algo.pca needs at least one property".to_string(),
            ));
        }
        let mut config = crate::algo::PcaConfig::default();
        match arg(2)? {
            None | Some(Value::Null) | Some(Value::Property(PropertyValue::Null)) => {}
            Some(Value::Property(PropertyValue::Integer(k))) if k >= 1 => config.n_components = k as usize,
            Some(other) => {
                return Err(ExecutionError::TypeError(format!(
                    "algo.pca: nComponents must be a positive integer, got {other:?}"
                )))
            }
        }

        let mut ids: Vec<NodeId> = match &label {
            Some(l) => store.get_nodes_by_label(&Label::new(l.as_str())).into_iter().map(|n| n.id).collect(),
            None => store.all_nodes().into_iter().map(|n| n.id).collect(),
        };
        ids.sort_unstable_by_key(|id| id.as_u64());
        if ids.is_empty() {
            return Ok(());
        }
        let data: Vec<Vec<f64>> = ids
            .iter()
            .map(|&id| {
                properties
                    .iter()
                    .map(|p| match store.node_property(id, p) {
                        Some(PropertyValue::Integer(v)) => v as f64,
                        Some(PropertyValue::Float(v)) => v,
                        _ => 0.0,
                    })
                    .collect()
            })
            .collect();
        let result = crate::algo::pca(&data, config);
        let projections = result.transform(&data);
        for (id, projection) in ids.iter().zip(projections) {
            if let Some(node) = store.get_node(*id) {
                let mut record = Record::new();
                record.bind("node".to_string(), Value::Node(*id, Box::new(node.clone())));
                record.bind(
                    "projection".to_string(),
                    Value::List(projection.into_iter().map(|x| Value::Property(PropertyValue::Float(x))).collect()),
                );
                self.results.push(record);
            }
        }
        Ok(())
    }

    /// `algo.or.constrainedShortestPath(source, target, {resourceProperty,
    /// maxResource [, costProperty, label, edgeType]})` (OPT-06, #1770).
    ///
    /// The cheapest path from `source` to `target` whose `resourceProperty`
    /// adds up to at most `maxResource`. Cost is `costProperty`, or one per
    /// relationship (hops) without it. Exact: see
    /// `samyama_graph_algorithms::constrained_path`.
    ///
    /// Always one row: `path` (node ids), `cost` and `resource`, and the
    /// result envelope every solve carries (OPT-09, #2265) -- `objective`
    /// (the cost), `feasible`, `gap` (0: the search is exact),
    /// `iterations` (partial paths expanded) and `total_time_ms`. When no
    /// path is within the limit the row says `feasible: false`, with the
    /// path, its totals, `objective` and `gap` null.
    fn execute_constrained_shortest_path(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let call = "algo.or.constrainedShortestPath";
        Self::reject_unknown_config_keys(
            &self.args,
            call,
            &["costProperty", "edgeType", "label", "maxResource", "resourceProperty"],
        )?;
        let id = |i: usize, what: &str| match self.args.get(i) {
            Some(Expression::Literal(PropertyValue::Integer(id))) if *id >= 0 => Ok(*id as u64),
            other => Err(ExecutionError::bad_argument(format!(
                "{call}: {what} must be a node id (a non-negative integer), got {other:?}"
            ))),
        };
        let (source, target) = (id(0, "the source")?, id(1, "the target")?);
        let config = match self.args.get(2) {
            Some(Expression::Literal(PropertyValue::Map(m))) => m.clone(),
            _ => {
                return Err(ExecutionError::bad_argument(format!(
                    "{call}: the third argument must be a map of values with `resourceProperty` \
                     and `maxResource`, e.g. {{resourceProperty: 'minutes', maxResource: 120}}. \
                     A parameter inside the map is not read here; pass the whole map as one \
                     parameter instead, e.g. $config"
                )))
            }
        };
        let text = |key: &str| match config.get(key) {
            None => Ok(None),
            Some(PropertyValue::String(v)) if !v.trim().is_empty() => Ok(Some(v.clone())),
            Some(other) => Err(ExecutionError::bad_argument(format!(
                "{call}: `{key}` must be a non-empty string, got {other:?}"
            ))),
        };
        let resource_property = text("resourceProperty")?.ok_or_else(|| {
            ExecutionError::bad_argument(format!(
                "{call}: `resourceProperty` is required: the relationship property the limit is on"
            ))
        })?;
        let cost_property = text("costProperty")?;
        let (label, edge_type) = (text("label")?, text("edgeType")?);
        let max_resource = match config.get("maxResource") {
            Some(PropertyValue::Integer(v)) => *v as f64,
            Some(PropertyValue::Float(v)) => *v,
            None => {
                return Err(ExecutionError::bad_argument(format!(
                    "{call}: `maxResource` is required: the most `{resource_property}` a path may add up to"
                )))
            }
            Some(other) => {
                return Err(ExecutionError::bad_argument(format!(
                    "{call}: `maxResource` must be a number, got {other:?}"
                )))
            }
        };

        // One view per property: a view holds one weight. Built from the same
        // nodes and relationships, so they list the edges in the same order --
        // checked, because the resources are matched to the costs by position.
        let costs = self.view(store, label.as_deref(), edge_type.as_deref(), cost_property.as_deref())?;
        let resources = self.view(store, label.as_deref(), edge_type.as_deref(), Some(&resource_property))?;
        if costs.out_offsets != resources.out_offsets || costs.out_targets != resources.out_targets {
            return Err(ExecutionError::RuntimeError(format!(
                "{call}: the cost and resource views list different relationships"
            )));
        }
        let resource_per_edge = resources.weights.as_deref().unwrap_or(&[]);

        let started = std::time::Instant::now();
        let searched = crate::algo::constrained_shortest_path_search(
            &costs,
            resource_per_edge,
            source,
            target,
            max_resource,
            &|| check_deadline().is_err(),
        )
        .map_err(|e| match e {
            crate::algo::ConstrainedPathError::Interrupted => {
                ExecutionError::RuntimeError(format!("Query timed out: {call} was still searching"))
            }
            crate::algo::ConstrainedPathError::NegativeCost(_) => ExecutionError::bad_argument(format!(
                "{call}: `{}` holds a negative value; {e}",
                cost_property.as_deref().unwrap_or("cost")
            )),
            crate::algo::ConstrainedPathError::NegativeResource(_) => ExecutionError::bad_argument(
                format!("{call}: `{resource_property}` holds a negative value; {e}"),
            ),
            other => ExecutionError::bad_argument(format!("{call}: {other}")),
        })?;

        let total_time_ms = duration_ms(started.elapsed());

        // Always one row, with the result envelope (OPT-09, #2265): a search
        // that finds nothing within the limit says so with `feasible: false`
        // rather than an empty result, which cannot say why it is empty.
        let mut record = Record::new();
        let float = |v: f64| Value::Property(PropertyValue::Float(v));
        let null = || Value::Property(PropertyValue::Null);
        match &searched.found {
            Some(found) => {
                record.bind(
                    "path".to_string(),
                    Value::Property(PropertyValue::Array(
                        found.path.iter().map(|&n| PropertyValue::Integer(n as i64)).collect(),
                    )),
                );
                record.bind("cost".to_string(), float(found.cost));
                record.bind("resource".to_string(), float(found.resource));
                // Exact: the path is the cheapest within the limit, proven by
                // the search, so its gap to the optimum is 0.
                Self::bind_result_envelope(
                    &mut record,
                    float(found.cost),
                    Value::Property(PropertyValue::Boolean(true)),
                    float(0.0),
                    total_time_ms,
                );
            }
            None => {
                for column in ["path", "cost", "resource"] {
                    record.bind(column.to_string(), null());
                }
                Self::bind_result_envelope(
                    &mut record,
                    null(),
                    Value::Property(PropertyValue::Boolean(false)),
                    null(),
                    total_time_ms,
                );
            }
        }
        record.bind("iterations".to_string(), Value::Property(PropertyValue::Integer(searched.expanded as i64)));
        self.results.push(record);
        Ok(())
    }

    /// `algo.or.remediationCut(sources, targets, {nodeCost, edgeCost [,
    /// label, edgeType]})` (OPT-06, #2213).
    ///
    /// The cheapest set of nodes and relationships whose removal leaves no
    /// path from any source to any target, following relationship direction.
    /// A node costs `nodeCost` to cut and a relationship `edgeCost`; one
    /// without the property cannot be cut. Exact: a minimum cut, see
    /// `samyama_graph_algorithms::remediation_cut`.
    ///
    /// Always one row: `nodes` and `relationships` (ids) and `cost`, then the
    /// result envelope (OPT-09): `objective` (the cost), `feasible`, `gap`
    /// (0), `iterations` (augmenting paths) and `total_time_ms`. When nothing
    /// that can be cut separates them, `feasible` is false and the rest null.
    fn execute_remediation_cut(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let call = "algo.or.remediationCut";
        Self::reject_unknown_config_keys(&self.args, call, &["edgeCost", "edgeType", "label", "nodeCost"])?;
        let ids = |i: usize, what: &str| -> ExecutionResult<Vec<u64>> {
            let bad = |got: &dyn std::fmt::Debug| {
                ExecutionError::bad_argument(format!(
                    "{call}: {what} must be a node id or a list of node ids, got {got:?}"
                ))
            };
            match self.args.get(i) {
                Some(Expression::Literal(PropertyValue::Integer(id))) if *id >= 0 => Ok(vec![*id as u64]),
                Some(Expression::Literal(PropertyValue::Array(items))) => items
                    .iter()
                    .map(|v| match v {
                        PropertyValue::Integer(id) if *id >= 0 => Ok(*id as u64),
                        other => Err(bad(other)),
                    })
                    .collect(),
                other => Err(bad(&other)),
            }
        };
        let (sources, targets) = (ids(0, "the sources")?, ids(1, "the targets")?);
        let config = match self.args.get(2) {
            Some(Expression::Literal(PropertyValue::Map(m))) => m.clone(),
            _ => {
                return Err(ExecutionError::bad_argument(format!(
                    "{call}: the third argument must be a map naming what each cut costs, \
                     e.g. {{nodeCost: 'fix_hours', edgeCost: 'close_hours'}}. A parameter inside \
                     the map is not read here; pass the whole map as one parameter instead"
                )))
            }
        };
        let text = |key: &str| match config.get(key) {
            None => Ok(None),
            Some(PropertyValue::String(v)) if !v.trim().is_empty() => Ok(Some(v.clone())),
            Some(other) => Err(ExecutionError::bad_argument(format!(
                "{call}: `{key}` must be a non-empty string, got {other:?}"
            ))),
        };
        let (node_cost, edge_cost) = (text("nodeCost")?, text("edgeCost")?);
        let (label, edge_type) = (text("label")?, text("edgeType")?);
        if node_cost.is_none() && edge_cost.is_none() {
            return Err(ExecutionError::bad_argument(format!(
                "{call}: give `nodeCost`, `edgeCost` or both: the property that says what cutting \
                 a node or a relationship costs. Without either, nothing can be cut"
            )));
        }
        let number = |what: &str, key: &str, v: Option<PropertyValue>| match v {
            None | Some(PropertyValue::Null) => Ok(None),
            Some(PropertyValue::Integer(x)) => Ok(Some(x as f64)),
            Some(PropertyValue::Float(x)) => Ok(Some(x)),
            Some(other) => Err(ExecutionError::bad_argument(format!(
                "{call}: `{key}` on {what} must be a number, got {other:?}"
            ))),
        };

        // The network, read from the store rather than a view: a view gives
        // a relationship without the property a default weight, and here
        // "no cost" has to mean "cannot be cut", not "costs 1".
        let mut ids_in: Vec<NodeId> = match &label {
            Some(l) => store.get_nodes_by_label(&Label::new(l.as_str())).into_iter().map(|n| n.id).collect(),
            None => store.all_nodes().into_iter().map(|n| n.id).collect(),
        };
        ids_in.sort_unstable();
        let index: std::collections::HashMap<NodeId, usize> =
            ids_in.iter().enumerate().map(|(i, &id)| (id, i)).collect();
        let mut net = crate::algo::CutNetwork { node_count: ids_in.len(), ..Default::default() };
        let mut edge_ids = Vec::new();
        for (i, &id) in ids_in.iter().enumerate() {
            if i % 4096 == 0 {
                check_deadline()?;
            }
            let cost = match &node_cost {
                Some(key) => number(&format!("node {}", id.as_u64()), key, store.node_property(id, key))?,
                None => None,
            };
            net.node_cost.push(cost);
            let mut out = store.get_outgoing_edges(id);
            out.sort_unstable_by_key(|e| e.id);
            for edge in out {
                if edge_type.as_deref().is_some_and(|t| edge.edge_type.as_str() != t) {
                    continue;
                }
                let Some(&to) = index.get(&edge.target) else { continue };
                let cost = match &edge_cost {
                    Some(key) => number(
                        &format!("relationship {}", edge.id.as_u64()),
                        key,
                        store.edge_properties_merged(edge.id).get(key).cloned(),
                    )?,
                    None => None,
                };
                net.edges.push((i, to, cost));
                edge_ids.push(edge.id);
            }
        }
        let place = |id: u64, what: &str| {
            index.get(&NodeId::new(id)).copied().ok_or_else(|| {
                ExecutionError::bad_argument(format!(
                    "{call}: {what} {id} is not a node{}",
                    label.as_deref().map(|l| format!(" labelled :{l}")).unwrap_or_default()
                ))
            })
        };
        net.sources = sources.iter().map(|&id| place(id, "source")).collect::<ExecutionResult<_>>()?;
        net.targets = targets.iter().map(|&id| place(id, "target")).collect::<ExecutionResult<_>>()?;

        let started = std::time::Instant::now();
        let cut = crate::algo::min_remediation_cut(&net, &|| check_deadline().is_err()).map_err(|e| match e {
            crate::algo::CutError::Interrupted => {
                ExecutionError::RuntimeError(format!("Query timed out: {call} was still searching"))
            }
            other => ExecutionError::bad_argument(format!("{call}: {other}")),
        })?;
        let total_time_ms = duration_ms(started.elapsed());

        let mut record = Record::new();
        let float = |v: f64| Value::Property(PropertyValue::Float(v));
        let null = || Value::Property(PropertyValue::Null);
        let list = |xs: Vec<u64>| {
            Value::Property(PropertyValue::Array(xs.into_iter().map(|x| PropertyValue::Integer(x as i64)).collect()))
        };
        match cut.cost {
            Some(cost) => {
                record.bind("nodes".to_string(), list(cut.nodes.iter().map(|&i| ids_in[i].as_u64()).collect()));
                record.bind(
                    "relationships".to_string(),
                    list(cut.edges.iter().map(|&i| edge_ids[i].as_u64()).collect()),
                );
                record.bind("cost".to_string(), float(cost));
                Self::bind_result_envelope(
                    &mut record,
                    float(cost),
                    Value::Property(PropertyValue::Boolean(true)),
                    float(0.0),
                    total_time_ms,
                );
            }
            None => {
                for column in ["nodes", "relationships", "cost"] {
                    record.bind(column.to_string(), null());
                }
                Self::bind_result_envelope(
                    &mut record,
                    null(),
                    Value::Property(PropertyValue::Boolean(false)),
                    null(),
                    total_time_ms,
                );
            }
        }
        record.bind("iterations".to_string(), Value::Property(PropertyValue::Integer(cut.augmentations as i64)));
        self.results.push(record);
        Ok(())
    }

    fn execute_weighted_path(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        // Arguments: (source_node_id, target_node_id, weight_property)
        if self.args.len() < 3 {
            return Err(ExecutionError::RuntimeError("weightedPath requires source, target, and weight property".to_string()));
        }

        let source_id = match &self.args[0] {
            Expression::Literal(PropertyValue::Integer(id)) => *id as u64,
            _ => return Err(ExecutionError::TypeError("Source must be integer ID".to_string())),
        };

        let target_id = match &self.args[1] {
            Expression::Literal(PropertyValue::Integer(id)) => *id as u64,
            _ => return Err(ExecutionError::TypeError("Target must be integer ID".to_string())),
        };
        
        let weight_prop = match &self.args[2] {
            Expression::Literal(PropertyValue::String(s)) => s.clone(),
            _ => return Err(ExecutionError::TypeError("Weight property must be a string".to_string())),
        };

        // Build view with weights
        let view = self.view(store, None, None, Some(&weight_prop))?;
        Self::refuse_negative_weights(&view, "weightedPath", &weight_prop)?;

        let shortest = crate::algo::dijkstra(&view, source_id, target_id)
            .map_err(|e| ExecutionError::RuntimeError(format!("weightedPath: {e}")))?;
        if let Some(result) = shortest {
             let mut record = Record::new();
             record.bind("cost".to_string(), Value::Property(PropertyValue::Float(result.cost)));
             
             // Construct path list
             let mut path_nodes = Vec::new();
             for nid_u64 in result.path {
                 let nid = NodeId::new(nid_u64);
                 // We add just IDs for now, or could fetch full nodes if needed
                 path_nodes.push(PropertyValue::Integer(nid.as_u64() as i64));
             }
             record.bind("path".to_string(), Value::Property(PropertyValue::Array(path_nodes)));
             
             self.results.push(record);
        }

        Ok(())
    }

    /// One node's cost for `or.solve`'s objective, read from `cost_property`
    /// (OPT-07, #2264).
    ///
    /// A whole number is that number. The cost used to be read with
    /// `as_float`, which is `None` for an `Integer`, so `{cost: 3}` was
    /// solved as a cost of `1.0` and the call reported success on an
    /// objective the caller never wrote -- the same misreading #2266 fixed
    /// for `budget`. A node without the property costs `1.0`, as documented;
    /// any other value is refused by node and property rather than replaced.
    fn or_solve_cost(store: &GraphStore, node: NodeId, cost_property: &str) -> ExecutionResult<f64> {
        match store.node_property(node, cost_property) {
            None | Some(PropertyValue::Null) => Ok(1.0),
            Some(PropertyValue::Float(f)) => Ok(f),
            Some(PropertyValue::Integer(i)) => Ok(i as f64),
            Some(other) => Err(ExecutionError::bad_argument(format!(
                "or.solve: cost property `{cost_property}` on node {} must be a number, got {other:?}",
                node.as_u64()
            ))),
        }
    }

    /// `bestKnown` (or `best_known`) from an `or.solve` config: the objective
    /// value the caller knows to be the best, which `gap` is measured against
    /// (OPT-09, #1776).
    ///
    /// An integer is taken as the number it is. Anything else that is present
    /// -- a string, a list, a NaN or an infinity -- is refused rather than
    /// dropped: a dropped key would report `gap: null` exactly as an absent one
    /// does, and the caller could not tell the two apart (#1341).
    fn or_solve_best_known(config: &HashMap<String, PropertyValue>) -> ExecutionResult<Option<f64>> {
        let Some(value) = config.get("bestKnown").or_else(|| config.get("best_known")) else {
            return Ok(None);
        };
        let number = match value {
            PropertyValue::Float(f) => *f,
            PropertyValue::Integer(i) => *i as f64,
            other => {
                return Err(ExecutionError::bad_argument(format!(
                    "or.solve: `bestKnown` must be a number, got {other:?}"
                )))
            }
        };
        if !number.is_finite() {
            return Err(ExecutionError::bad_argument(format!(
                "or.solve: `bestKnown` must be finite, got {number}"
            )));
        }
        Ok(Some(number))
    }

    /// `constraintHandling` from an `or.solve` config (OPT-10, #2266):
    /// `penalty`, `repair` or `feasibility` (Deb's rules).
    ///
    /// The default is what each kind of solver did before: `penalty` for a
    /// single-objective solver, whose fitness has always been objective plus
    /// penalty, and `feasibility` for a multi-objective one, whose constrained
    /// dominance is Deb's rules -- now given the budget and minimum, which it
    /// was not before.
    fn or_solve_constraint_handling(
        config: &HashMap<String, PropertyValue>,
        is_multi_objective: bool,
    ) -> ExecutionResult<ConstraintHandling> {
        match config
            .get("constraintHandling")
            .or_else(|| config.get("constraint_handling"))
        {
            None => Ok(if is_multi_objective {
                ConstraintHandling::FeasibilityRules
            } else {
                ConstraintHandling::Penalty
            }),
            Some(PropertyValue::String(name)) => ConstraintHandling::from_name(name).ok_or_else(|| {
                ExecutionError::bad_argument(format!(
                    "or.solve: unknown constraintHandling `{name}`; use one of {}",
                    ConstraintHandling::NAMES.join(", ")
                ))
            }),
            Some(other) => Err(ExecutionError::bad_argument(format!(
                "or.solve: `constraintHandling` must be one of {}, got {other:?}",
                ConstraintHandling::NAMES.join(", ")
            ))),
        }
    }

    /// Bind the four result-envelope columns every `or.solve` row carries
    /// (OPT-09, #1776), so the single- and multi-objective branches cannot
    /// drift apart on their names:
    ///
    /// - `objective`: the objective value of the solution written back, without
    ///   the penalty that `fitness` includes (a list for multi-objective);
    /// - `feasible`: whether that solution satisfies every constraint;
    /// - `gap`: `objective - bestKnown`, or `null` when no best known value was
    ///   supplied (no solver here can prove a bound);
    /// - `total_time_ms`: wall-clock time of the solve alone, in milliseconds,
    ///   the same name `/optimize/solve` reports it under.
    pub(super) fn bind_result_envelope(
        record: &mut Record,
        objective: Value,
        feasible: Value,
        gap: Value,
        total_time_ms: f64,
    ) {
        record.bind("objective".to_string(), objective);
        record.bind("feasible".to_string(), feasible);
        record.bind("gap".to_string(), gap);
        record.bind("total_time_ms".to_string(), Value::Property(PropertyValue::Float(total_time_ms)));
    }

    /// `or.solve`'s time and evaluation limits (OPT-11, #1798): `timeBudgetMs`
    /// and `maxEvaluations`, each a whole number of at least 1 when present.
    /// 0 is refused rather than read as "no limit" or "stop at once", as
    /// `/optimize/solve` refuses it: either reading would be a guess.
    fn or_solve_run_budget(
        config_map: &HashMap<String, PropertyValue>,
    ) -> ExecutionResult<Budget> {
        let limit = |a: &str, b: &str| -> ExecutionResult<Option<u64>> {
            match config_map.get(a).map(|v| (a, v)).or_else(|| config_map.get(b).map(|v| (b, v))) {
                None => Ok(None),
                Some((_, PropertyValue::Integer(n))) if *n >= 1 => Ok(Some(*n as u64)),
                Some((key, other)) => Err(ExecutionError::bad_argument(format!(
                    "or.solve: `{key}` must be a whole number of at least 1, got {other:?}; \
                     leave it out for no limit"
                ))),
            }
        };
        Ok(Budget {
            time: limit("timeBudgetMs", "time_budget_ms")?.map(std::time::Duration::from_millis),
            evaluations: limit("maxEvaluations", "max_evaluations")?,
        })
    }

    /// What a solve used of its budget: `evaluations` made and `stopped_by`,
    /// `iterations` when it ran every iteration, else the limit that ended it
    /// (`time_budget` or `evaluation_budget`) -- the names `/optimize/solve`
    /// reports.
    fn bind_run_budget_use<P>(record: &mut Record, problem: &Budgeted<P>) {
        record.bind(
            "evaluations".to_string(),
            Value::Property(PropertyValue::Integer(problem.evaluations() as i64)),
        );
        let stopped_by = match problem.stop_reason() {
            StopReason::Iterations => "iterations",
            StopReason::TimeBudget => "time_budget",
            StopReason::EvaluationBudget => "evaluation_budget",
        };
        record.bind(
            "stopped_by".to_string(),
            Value::Property(PropertyValue::String(stopped_by.to_string())),
        );
    }

    fn execute_or_solve(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<()> {
        if self.args.is_empty() {
             return Err(ExecutionError::bad_argument("algo.or.solve requires a config map".to_string()));
        }

        let config_map = match &self.args[0] {
            Expression::Literal(PropertyValue::Map(m)) => m,
            _ => return Err(ExecutionError::TypeError("First argument must be a map".to_string())),
        };

        // Extract parameters
        // Every other algorithm function here takes camelCase; this one took
        // snake_case, so `{maxIterations: 5}` ran a hundred iterations and
        // reported success. Both spellings are accepted now, and anything else
        // is refused (#1341).
        Self::reject_unknown_config_keys(&self.args, "or.solve", &[
            "algorithm", "bestKnown", "best_known", "budget", "constraintHandling",
            "constraint_handling", "costProperties", "costProperty",
            "cost_properties", "cost_property", "label", "lowerBound", "max", "maxEvaluations",
            "maxIterations", "max_evaluations", "max_iterations",
            "minTotal", "min", "min_total", "populationSize", "population_size",
            "property", "seed", "timeBudgetMs", "time_budget_ms", "upperBound",
        ])?;
        let algorithm = config_map.get("algorithm").and_then(|v| v.as_string()).unwrap_or("Jaya");
        if !Self::is_known_solver(algorithm) {
            // The old `_ =>` arm ran Jaya for any name and bound the *requested*
            // name into the result, so three runs of Jaya came back labelled
            // PSO, DE and Jaya. A comparison between them measured nothing and
            // said it measured three algorithms (#1341).
            return Err(ExecutionError::bad_argument(format!(
                "or.solve: unknown algorithm `{algorithm}`. Available: {}",
                Self::SOLVERS.join(", ")
            )));
        }
        let label_str = config_map.get("label").and_then(|v| v.as_string())
            .ok_or_else(|| ExecutionError::RuntimeError("Missing 'label' in config".to_string()))?;
        let property = config_map.get("property").and_then(|v| v.as_string())
            .ok_or_else(|| ExecutionError::RuntimeError("Missing 'property' in config".to_string()))?;
        
        // A number, whole or not. `as_float` is `Some` for a `Float` only, so
        // `{budget: 10}` used to read as no budget at all and `{upperBound:
        // 10}` as the default 100 -- a constraint the caller wrote, silently
        // dropped (OPT-10, #2266). Anything present and not a number is
        // refused for the same reason.
        let cfg_f = |a: &str, b: &str| -> ExecutionResult<Option<f64>> {
            match config_map.get(a).map(|v| (a, v)).or_else(|| config_map.get(b).map(|v| (b, v))) {
                None => Ok(None),
                Some((_, PropertyValue::Float(f))) => Ok(Some(*f)),
                Some((_, PropertyValue::Integer(i))) => Ok(Some(*i as f64)),
                Some((key, other)) => Err(ExecutionError::bad_argument(format!(
                    "or.solve: `{key}` must be a number, got {other:?}"
                ))),
            }
        };
        let cfg_i = |a: &str, b: &str| {
            config_map.get(a).or_else(|| config_map.get(b)).and_then(|v| v.as_integer())
        };
        let min_val = cfg_f("lowerBound", "min")?.unwrap_or(0.0);
        let max_val = cfg_f("upperBound", "max")?.unwrap_or(100.0);
        // The solvers draw their starting population with
        // `gen_range(lower..upper)`, which panics on an empty or inverted
        // range, so `{lowerBound: 5, upperBound: 5}` died with "cannot sample
        // empty range" instead of being refused (#1773). A NaN bound compares
        // false both ways, so it is refused by name.
        if min_val.is_nan() || max_val.is_nan() || min_val >= max_val {
            return Err(ExecutionError::bad_argument(format!(
                "or.solve: `lowerBound` ({min_val}) must be less than `upperBound` ({max_val})"
            )));
        }

        // Objective: minimize sum(variable * cost_property)
        let cost_prop = config_map.get("costProperty")
            .or_else(|| config_map.get("cost_property"))
            .and_then(|v| v.as_string());
        
        // Support multiple objectives
        let mut cost_props: Vec<String> = Vec::new();
        if let Some(cp) = cost_prop {
            cost_props.push(cp.to_string());
        } else if let Some(PropertyValue::Array(arr)) =
            config_map.get("costProperties").or_else(|| config_map.get("cost_properties"))
        {
            for v in arr {
                if let Some(s) = v.as_string() { cost_props.push(s.to_string()); }
            }
        }

        let budget = cfg_f("budget", "budget")?;
        let min_total = cfg_f("minTotal", "min_total")?;

        let best_known = Self::or_solve_best_known(config_map)?;
        let is_multi_objective =
            Self::MULTI_OBJECTIVE_SOLVERS.contains(&algorithm) || cost_props.len() > 1;
        let constraint_handling = Self::or_solve_constraint_handling(config_map, is_multi_objective)?;
        // A gap is a distance between two numbers; a Pareto front has a vector
        // per point and no single best known value. Ignoring the key would
        // report `gap: null` for a value the caller did supply. Checked before
        // the graph is read, so the refusal does not depend on the data.
        if is_multi_objective && best_known.is_some() {
            return Err(ExecutionError::bad_argument(
                "or.solve: `bestKnown` applies to single-objective solves only; \
                 a multi-objective result has no scalar gap"
                    .to_string(),
            ));
        }
        // A multi-objective solver minimises one objective per cost property.
        // With none it was handed an empty objective vector and panicked on
        // the first index (#2060) -- the zero-property case #1499 did not
        // reach, since it fixed the one-property case.
        if is_multi_objective && cost_props.is_empty() {
            return Err(ExecutionError::bad_argument(format!(
                "or.solve: `{algorithm}` is multi-objective and needs `costProperties`, \
                 the node properties to minimise (for example \
                 {{costProperties: ['cost', 'risk']}})"
            )));
        }

        let pop_size = cfg_i("populationSize", "population_size").unwrap_or(50) as usize;
        let max_iter = cfg_i("maxIterations", "max_iterations").unwrap_or(100) as usize;
        // The solvers take a seed (`with_seed`) and were given none, so the same
        // call on the same data answered differently every time (#2061).
        // Optional, so an unseeded call keeps drawing from entropy.
        let seed = match config_map.get("seed") {
            None => None,
            Some(PropertyValue::Integer(n)) if *n >= 0 => Some(*n as u64),
            Some(other) => {
                return Err(ExecutionError::bad_argument(format!(
                    "or.solve: `seed` must be a non-negative integer, got {other:?}"
                )))
            }
        };
        // A time or evaluation limit on the solve (OPT-11, #1798), the two
        // `/optimize/solve` takes. `budget` above is the cost constraint, so
        // these have their own names. Either stops the solver between
        // iterations with the best answer so far; `stopped_by` says which.
        let run_budget = Self::or_solve_run_budget(config_map)?;
        macro_rules! solve_with_seed {
            ($solver:expr, $problem:expr) => {
                match seed {
                    Some(s) => $solver.with_seed(s).solve($problem),
                    None => $solver.solve($problem),
                }
            };
        }

        // 1. Gather nodes and costs
        let label = Label::new(label_str);
        
        let mut node_ids = Vec::new();
        let mut single_costs = Vec::new();
        let mut multi_costs = vec![Vec::new(); cost_props.len()];
        
        {
            let nodes = store.get_nodes_by_label(&label);
            for node in nodes {
                node_ids.push(node.id);
                
                // Both shapes, always (#1499). `multi_costs` is allocated with
                // one row per cost property; it used to be filled only when
                // there was more than one, so a single `cost_property` left one
                // EMPTY row behind. `MultiObjectiveProblem::objectives` then
                // indexed `costs[i]` for `i in 0..dim` into that empty row and
                // panicked — on an unauthenticated query, since NSGA2 and
                // MOTLBO are routed to the multi branch by name whatever the
                // cost count.
                //
                // Filling both costs a vector push per node and removes the
                // branch that made the two disagree.
                if cost_props.is_empty() {
                    single_costs.push(1.0);
                } else {
                    single_costs.push(Self::or_solve_cost(store, node.id, &cost_props[0])?);
                    for (i, cp) in cost_props.iter().enumerate() {
                        multi_costs[i].push(Self::or_solve_cost(store, node.id, cp)?);
                    }
                }
            }
        }

        if node_ids.is_empty() {
             return Ok(());
        }

        // 2. Setup Problem
        let problem = GraphOptimizationProblem {
            costs: single_costs,
            multi_costs,
            budget,
            min_total,
            dim: node_ids.len(),
            lower: min_val,
            upper: max_val,
        };
        // The constraint strategy (OPT-10, #2266), applied around the problem
        // so every solver gets it. `resolve` below turns a solver's answer into
        // the point actually evaluated: the repaired one under `repair`.
        let problem = Constrained::new(problem, constraint_handling)
            .map_err(|e| ExecutionError::bad_argument(format!("or.solve: {e}")))?;
        // Counts evaluations and stops the solver once `run_budget` is spent.
        let problem = Budgeted::new(problem, run_budget);

        let solver_config = SolverConfig {
            population_size: pop_size,
            max_iterations: max_iter,
        };

        // 3. Run Solver
        // One list, not two names in a condition (#1499). `MOBMWR` and
        // `MORaoDE` are multi-objective and were missing from it, so with a
        // single cost property they fell through to the single-objective
        // branch, which has no arm for them, and hit the #1341 "no
        // implementation wired" guard — a dispatch bug that did not exist.
        // They are implemented; they were unroutable.
        if is_multi_objective {
            let started = std::time::Instant::now();
            let res = match algorithm {
                "MOTLBO" => solve_with_seed!(MOTLBOSolver::new(solver_config), &problem),
                "MOBMWR" => solve_with_seed!(MOBMWRSolver::new(solver_config, MOBMWRVariant::MOBMR), &problem),
                "MORaoDE" => solve_with_seed!(MORaoDESolver::new(solver_config), &problem),
                // Strength Pareto EA 2 (OPT-13, #1803).
                "SPEA2" => solve_with_seed!(SPEA2Solver::new(solver_config), &problem),
                // Decomposition-based MOEA (OPT-13, #1803).
                "MOEAD" => solve_with_seed!(MOEADSolver::new(solver_config), &problem),
                _ => solve_with_seed!(NSGA2Solver::new(solver_config), &problem), // Default multi
            };
            let total_time_ms = duration_ms(started.elapsed());

            // Write back first individual from Pareto Front: the point it was
            // scored at, which `repair` may have moved.
            let resolved = res.pareto_front.first().map(|best| problem.inner().resolve_multi(&best.variables));
            if let Some(best) = &resolved {
                for (i, &val) in best.iter().enumerate() {
                    let node_id = node_ids[i];
                    store
                        .set_node_property(
                            tenant_id,
                            node_id,
                            property.to_string(),
                            PropertyValue::Float(val),
                        )
                        .map_err(write_error)?;
                }
            }

            let mut record = Record::new();
            if let Some(best) = res.pareto_front.first() {
                let fitness_props: Vec<PropertyValue> = best.fitness.iter().map(|&f| PropertyValue::Float(f)).collect();
                record.bind("fitness".to_string(), Value::Property(PropertyValue::Array(fitness_props)));
            }
            record.bind("algorithm".to_string(), Value::Property(PropertyValue::String(algorithm.to_string())));
            record.bind("front_size".to_string(), Value::Property(PropertyValue::Integer(res.pareto_front.len() as i64)));
            // The result envelope (OPT-09, #1776), for the point written back.
            // Feasibility is read from `Problem::penalty`, not from the front's
            // `constraint_violation`: this problem gives the multi-objective
            // solvers no penalties, so that field is 0 even when the point
            // breaks the budget, and reading it would report every point
            // feasible. `objective` is the raw objective vector, which here is
            // `fitness` itself: no penalty is added to it.
            // `objective` is the raw objective vector of the point written
            // back: under `penalty` the solver's `fitness` has the penalty
            // folded into every objective, so it is recomputed here without.
            let (objective, feasible) = match &resolved {
                Some(best) => (
                    Value::Property(PropertyValue::Array(
                        MultiObjectiveProblem::objectives(problem.inner().inner(), best)
                            .into_iter()
                            .map(PropertyValue::Float)
                            .collect(),
                    )),
                    Value::Property(PropertyValue::Boolean(is_feasible(Problem::penalty(
                        problem.inner().inner(),
                        best,
                    )))),
                ),
                None => (Value::Null, Value::Null),
            };
            Self::bind_result_envelope(&mut record, objective, feasible, Value::Null, total_time_ms);
            // Iterations run and the cap, as the single-objective row has them
            // (OPT-09, #2265): `history` holds one entry per iteration here too.
            record.bind("iterations".to_string(), Value::Property(PropertyValue::Integer(res.history.len() as i64)));
            record.bind("max_iterations".to_string(), Value::Property(PropertyValue::Integer(max_iter as i64)));
            Self::bind_run_budget_use(&mut record, &problem);
            self.results.push(record);

        } else {
            let started = std::time::Instant::now();
            let result = match algorithm {
                "Rao1" => solve_with_seed!(RaoSolver::new(solver_config, RaoVariant::Rao1), &problem),
                "Rao2" => solve_with_seed!(RaoSolver::new(solver_config, RaoVariant::Rao2), &problem),
                "Rao3" => solve_with_seed!(RaoSolver::new(solver_config, RaoVariant::Rao3), &problem),
                "TLBO" => solve_with_seed!(TLBOSolver::new(solver_config), &problem),
                "Firefly" => solve_with_seed!(FireflySolver::new(solver_config), &problem),
                "Cuckoo" => solve_with_seed!(CuckooSolver::new(solver_config), &problem),
                "GWO" => solve_with_seed!(GWOSolver::new(solver_config), &problem),
                "GA" => solve_with_seed!(GASolver::new(solver_config), &problem),
                "SA" => solve_with_seed!(SASolver::new(solver_config), &problem),
                "Bat" => solve_with_seed!(BatSolver::new(solver_config), &problem),
                "ABC" => solve_with_seed!(ABCSolver::new(solver_config), &problem),
                "GSA" => solve_with_seed!(GSASolver::new(solver_config), &problem),
                "HS" => solve_with_seed!(HSSolver::new(solver_config), &problem),
                "FPA" => solve_with_seed!(FPASolver::new(solver_config), &problem),
                // Shipped in the crate and previously unreachable (#1341).
                "PSO" => solve_with_seed!(PSOSolver::new(solver_config), &problem),
                "DE" => solve_with_seed!(DESolver::new(solver_config), &problem),
                "BMR" => solve_with_seed!(BMRSolver::new(solver_config), &problem),
                "BWR" => solve_with_seed!(BWRSolver::new(solver_config), &problem),
                "BMWR" => solve_with_seed!(BMWRSolver::new(solver_config), &problem),
                "QOJaya" => solve_with_seed!(QOJayaSolver::new(solver_config), &problem),
                "SAMPJaya" => solve_with_seed!(SAMPJayaSolver::new(solver_config), &problem),
                "EHRJaya" => solve_with_seed!(EHRJayaSolver::new(solver_config), &problem),
                "ITLBO" => solve_with_seed!(ITLBOSolver::new(solver_config), &problem),
                "GOTLBO" => solve_with_seed!(GOTLBOSolver::new(solver_config), &problem),
                "QORao" => solve_with_seed!(QORaoSolver::new(solver_config, RaoVariant::Rao1), &problem),
                "SAPHR" => solve_with_seed!(SAPHRSolver::new(solver_config), &problem),
                // Success-history adaptive DE with linear population
                // reduction (OPT-13, #1803).
                "LSHADE" => solve_with_seed!(LSHADESolver::new(solver_config), &problem),
                // Covariance matrix adaptation ES (OPT-13, #1803).
                "CMAES" => solve_with_seed!(CMAESSolver::new(solver_config), &problem),
                // Jaya by name, and by omitting `algorithm` -- the default is
                // applied where the name is read, not here.
                "Jaya" => solve_with_seed!(JayaSolver::new(solver_config), &problem),
                // Not a catch-all. `SOLVERS` has already accepted this name, so
                // arriving here means the list and the dispatch have drifted
                // apart, and running Jaya instead is how that drift stayed
                // invisible for fourteen solvers. A test asserting a solver
                // "runs" is worth nothing while a missing arm silently runs
                // something else (#1341).
                other => {
                    return Err(ExecutionError::RuntimeError(format!(
                        "or.solve: `{other}` is listed as available but has no \
                         implementation wired to it; this is a bug in the dispatch"
                    )))
                }
            };
            let total_time_ms = duration_ms(started.elapsed());

            // 4. Write back results: the point the answer was scored at, which
            // `repair` may have moved (OPT-10).
            let best_variables = problem.inner().resolve(&result.best_variables);
            for (i, &val) in best_variables.iter().enumerate() {
                let node_id = node_ids[i];
                store
                    .set_node_property(
                        tenant_id,
                        node_id,
                        property.to_string(),
                        PropertyValue::Float(val),
                    )
                    .map_err(write_error)?;
            }

            // 5. Return result record
            let mut record = Record::new();
            record.bind("fitness".to_string(), Value::Property(PropertyValue::Float(result.best_fitness)));
            record.bind("algorithm".to_string(), Value::Property(PropertyValue::String(algorithm.to_string())));
            // The iterations the solver *ran*, not the cap it was given (#1443).
            // This used to bind `max_iter`, so `YIELD iterations` echoed the
            // request: ask for 50 and you got 50 whether the solver ran 50 or
            // stopped at 12. Five solvers break out of their loop on
            // convergence (fpa, motlbo, nsga2, tlbo, mo_bmwr_family), and early
            // convergence is the case the number is most interesting in. It
            // also made the field useless for comparing how hard two solvers
            // worked on one problem: both reported the cap, so both looked
            // identical.
            //
            // `history` holds one entry per iteration performed, which is what
            // `/optimize/solve` has always reported over SSE. The two surfaces
            // disagreed; this one was the wrong one.
            let iterations_run = result.history.len();
            record.bind("iterations".to_string(), Value::Property(PropertyValue::Integer(iterations_run as i64)));
            // The cap, as a separate column. Overloading one name would leave a
            // caller unable to tell "ran 50 of 50" from "ran 50 of 200".
            record.bind("max_iterations".to_string(), Value::Property(PropertyValue::Integer(max_iter as i64)));

            // Yield history as an array for plotting
            let history_props: Vec<PropertyValue> = result.history.into_iter().map(PropertyValue::Float).collect();
            record.bind("history".to_string(), Value::Property(PropertyValue::Array(history_props)));

            // The result envelope (OPT-09, #1776). `fitness` is objective plus
            // penalty, so on its own it cannot say whether the answer obeys the
            // budget and minimum: these columns separate the two.
            let objective = Problem::objective(problem.inner().inner(), &best_variables);
            let feasible = is_feasible(Problem::penalty(problem.inner().inner(), &best_variables));
            let gap = match best_known {
                Some(best) => Value::Property(PropertyValue::Float(gap_to_best_known(objective, best))),
                None => Value::Null,
            };
            Self::bind_result_envelope(
                &mut record,
                Value::Property(PropertyValue::Float(objective)),
                Value::Property(PropertyValue::Boolean(feasible)),
                gap,
                total_time_ms,
            );
            Self::bind_run_budget_use(&mut record, &problem);

            self.results.push(record);
        }

        Ok(())
    }

    fn execute_max_flow(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        // Arguments: (source, sink, capacity_property?)
        if self.args.len() < 2 {
            return Err(ExecutionError::RuntimeError("maxFlow requires source and sink".to_string()));
        }

        let source_id = match &self.args[0] {
            Expression::Literal(PropertyValue::Integer(id)) => *id as u64,
            _ => return Err(ExecutionError::TypeError("Source must be integer ID".to_string())),
        };

        let target_id = match &self.args[1] {
            Expression::Literal(PropertyValue::Integer(id)) => *id as u64,
            _ => return Err(ExecutionError::TypeError("Sink must be integer ID".to_string())),
        };

        let cap_prop = if self.args.len() > 2 {
            match &self.args[2] {
                Expression::Literal(PropertyValue::String(s)) => Some(s.clone()),
                _ => None,
            }
        } else {
            None
        };

        // The source and the sink being one node is the caller's mistake, and
        // it is the one to catch here: `edmonds_karp` refuses it, and this used
        // to turn every refusal into `max_flow: 0.0`. A flow of zero is a real
        // answer -- the sink is unreachable from the source -- so reporting it
        // for a node that does not exist, or for a question that has no answer,
        // is a wrong answer rather than an error.
        if source_id == target_id {
            return Err(ExecutionError::RuntimeError(
                "maxFlow: source and sink are the same node; the flow from a node to \
                 itself is unbounded".to_string(),
            ));
        }

        // Build view
        let view = self.view(store, None, None, cap_prop.as_deref())?;

        // edmonds_karp expects u64 (AlgoNodeId), not crate::graph::NodeId
        match crate::algo::edmonds_karp(&view, source_id, target_id) {
            Some(result) => {
                let mut record = Record::new();
                record.bind("max_flow".to_string(), Value::Property(PropertyValue::Float(result.max_flow)));
                self.results.push(record);
            }
            None => {
                return Err(ExecutionError::RuntimeError(format!(
                    "maxFlow: no node {} in the graph",
                    if view.node_to_index.contains_key(&source_id) { target_id } else { source_id },
                )));
            }
        }

        Ok(())
    }

    fn execute_mst(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        // Arguments: (weight_property?)
        let weight_prop = if self.args.len() > 0 {
            match &self.args[0] {
                Expression::Literal(PropertyValue::String(s)) => Some(s.clone()),
                _ => None,
            }
        } else {
            None
        };

        let view = self.view(store, None, None, weight_prop.as_deref())?;
        let result = crate::algo::prim_mst(&view);

        // Return total weight
        let mut summary = Record::new();
        summary.bind("total_weight".to_string(), Value::Property(PropertyValue::Float(result.total_weight)));
        // A disconnected graph has no spanning tree, only a spanning forest, and
        // the two are told apart by this number alone: the edge rows look the
        // same either way (#1302).
        summary.bind("components".to_string(), Value::Property(PropertyValue::Integer(result.components as i64)));
        self.results.push(summary);

        // Return edges
        for (u_u64, v_u64, w) in result.edges {
            let u = NodeId::new(u_u64);
            let v = NodeId::new(v_u64);
            
            let mut record = Record::new();
            if let Some(node_u) = store.get_node(u) {
                record.bind("source".to_string(), Value::Node(u, Box::new(node_u.clone())));
            }
            if let Some(node_v) = store.get_node(v) {
                record.bind("target".to_string(), Value::Node(v, Box::new(node_v.clone())));
            }
            record.bind("weight".to_string(), Value::Property(PropertyValue::Float(w)));
            self.results.push(record);
        }

        Ok(())
    }

    fn execute_triangle_count(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        // Build view (undirected treatment is handled in the algorithm)
        let view = self.view(store, None, None, None)?;
        let count = crate::algo::count_triangles(&view);

        let mut record = Record::new();
        record.bind("triangles".to_string(), Value::Property(PropertyValue::Integer(count as i64)));
        self.results.push(record);

        Ok(())
    }

    fn execute_scc(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        // Build view and run SCC
        let view = self.view(store, None, None, None)?;
        let result = crate::algo::strongly_connected_components(&view);

        // For SCC, we return (node, componentId)
        for (node_id, component_id) in result.node_component {
            let nid = NodeId::new(node_id);
            let mut record = Record::new();
            if let Some(node) = store.get_node(nid) {
                record.bind("node".to_string(), Value::Node(nid, Box::new(node.clone())));
                record.bind("componentId".to_string(), Value::Property(PropertyValue::Integer(component_id as i64)));
                self.results.push(record);
            }
        }
        
        // Component id, then node id.
        self.sort_results_deterministically(|r| {
            r.get("componentId").and_then(|v| v.as_property()).and_then(|p| p.as_integer())
                .unwrap_or(i64::MAX)
        });

        Ok(())
    }
}

impl AlgorithmOperator {
    /// Canonical form of a procedure name for algorithm dispatch.
    ///
    /// Dispatch matched `"algo.pageRank"` exactly, so `algo.pagerank` -- the spelling
    /// anyone would try first -- reported "Unknown algorithm" while the algorithm was
    /// there all along (#198). The namespace is optional and the name is matched
    /// case-insensitively, so `pagerank`, `algo.pagerank`, `algo.pageRank` and
    /// `samyama.pageRank` all reach the same implementation.
    pub fn canonical_name(name: &str) -> String {
        if let Some(rest) = name.strip_prefix("gds.") {
            return Self::canonical_gds_name(rest);
        }
        let bare = name
            .strip_prefix("algo.")
            .or_else(|| name.strip_prefix("samyama."))
            .unwrap_or(name);
        bare.to_ascii_lowercase()
    }

    /// GDS execution modes we can answer, and the ones we must not pretend to.
    ///
    /// `stream` returns a row per node, which is what every algorithm here
    /// does. `write` and `mutate` persist a property instead and `stats`
    /// returns a summary; treating any of those as `stream` would run a
    /// different operation under a name the user already trusts, which is
    /// worse than not recognising the name at all.
    const GDS_STREAMING_MODE: &'static str = "stream";
    const GDS_OTHER_MODES: &'static [&'static str] = &["write", "mutate", "stats", "estimate"];

    /// Canonical form of a `gds.*` procedure name (INT-04).
    ///
    /// Stripping the `gds.` prefix alone resolved `gds.pageRank`, which is not
    /// a name anyone writes: a GDS procedure carries a maturity namespace and
    /// an execution mode, as in `gds.pageRank.stream` and
    /// `gds.alpha.adamicAdar.stream`. Measured against the sixteen GDS
    /// procedures whose semantics we implement, **none** of their real
    /// spellings resolved -- INT-04 read 0 of 16 while the prefix strip looked
    /// like alias support.
    ///
    /// So: drop the `alpha.`/`beta.` maturity segment, which carries no
    /// semantics, and drop a trailing `.stream`. Any other mode is left on the
    /// name, so it does not resolve and the caller is told why rather than
    /// being handed a different operation.
    fn canonical_gds_name(rest: &str) -> String {
        let rest = rest
            .strip_prefix("alpha.")
            .or_else(|| rest.strip_prefix("beta."))
            .unwrap_or(rest);
        let lower = rest.to_ascii_lowercase();
        let bare = match lower.rsplit_once('.') {
            Some((head, mode)) if mode == Self::GDS_STREAMING_MODE => head,
            _ => lower.as_str(),
        };
        if Self::GDS_DIVERGENT.contains(&bare) {
            // A name that will never match a dispatch arm, so `is_algorithm`
            // and the executor both refuse it -- see `GDS_DIVERGENT` for why.
            return format!("__gds_divergent__{bare}");
        }
        Self::GDS_RENAMES
            .iter()
            .find(|(gds, _)| *gds == bare)
            .map(|(_, ours)| (*ours).to_string())
            .unwrap_or_else(|| bare.to_string())
    }

    /// `gds.*` names that share a bare name with one of ours and must not
    /// resolve to it, because the two are not the same algorithm under that
    /// name -- the same reasoning as `GDS_RENAMES`'s doc comment (`triangles`
    /// counted differently from `triangleCount`), just implemented the
    /// opposite way: those never collided by name, so nothing had to block
    /// them; `fastRP` and `node2vec` do collide, and would otherwise resolve
    /// for free through the ordinary lower-case-and-strip-prefix path.
    ///
    /// `node2vec` here is not skip-gram-trained -- see
    /// `samyama_graph_algorithms::embeddings` -- and would put a materially
    /// different embedding under the name a GDS user asked for. FastRP is
    /// closer (the same propagation idea), but has not been checked against
    /// GDS's defaults and knobs (`normalizationStrength`, `propertyRatio`,
    /// `nodeSelfInfluence`, ...); resolving it on the strength of a shared
    /// name and an unverified resemblance is the mistake this table exists to
    /// avoid, not a shortcut around it (ALGO-03/ML-06).
    const GDS_DIVERGENT: &'static [&'static str] = &["fastrp", "node2vec"];

    /// GDS procedures we implement under a different name.
    ///
    /// Only where the algorithm is the same algorithm. `gds.louvain` and our
    /// `cdlp` are both community detection and are not the same answer, so
    /// louvain is absent here and documented as a divergence instead: an alias
    /// that returns a different result under a familiar name is worse than no
    /// alias.
    ///
    /// `shortestPath.dijkstra` maps to `weightedpath` and not to
    /// `shortestpath`: GDS's dijkstra is weighted and ours is an unweighted
    /// BFS. The obvious mapping is the wrong one.
    const GDS_RENAMES: &'static [(&'static str, &'static str)] = &[
        ("localclusteringcoefficient", "lcc"),
        ("labelpropagation", "cdlp"),
        ("spanningtree", "mst"),
        ("shortestpath.dijkstra", "weightedpath"),
        // `triangles` is deliberately absent. GDS's `gds.alpha.triangles` lists
        // one row per triangle and our `triangleCount` returns a count per
        // node: the same word and a different result shape. It was in this
        // table for one revision, and the probe's divergent-but-resolving
        // check caught it -- the coverage ratio never would have, because a
        // divergent name is excluded from that ratio and aliasing one by
        // accident moves it neither way.
    ];

    /// The execution mode on a `gds.*` name, when it is one we do not run.
    ///
    /// Used to turn "Unknown procedure" into the reason: the procedure exists
    /// here and the *mode* does not.
    pub fn unsupported_gds_mode(name: &str) -> Option<(&str, String)> {
        let rest = name.strip_prefix("gds.")?;
        let rest = rest
            .strip_prefix("alpha.")
            .or_else(|| rest.strip_prefix("beta."))
            .unwrap_or(rest);
        let (head, mode) = rest.rsplit_once('.')?;
        let mode = Self::GDS_OTHER_MODES
            .iter()
            .find(|m| mode.eq_ignore_ascii_case(m))?;
        Some((mode, head.to_ascii_lowercase()))
    }

    /// Is this a name the algorithm operator can run?
    ///
    /// Read from the catalogue `GET /api/algorithms/catalog` serves (#2013),
    /// so a name is callable exactly when a client can discover it.
    pub fn is_algorithm(name: &str) -> bool {
        crate::query::executor::algorithm_catalog::find(name).is_some()
    }
}

impl PhysicalOperator for AlgorithmOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if !self.executed {
            // Listed by `GET /api/algorithms/running`, and cancellable, until
            // the call returns (#1693).
            let _running = crate::query::running::enter(&self.name);
            // A mutating procedure cannot run here. Reaching this point means the
            // router sent it to the read executor, which is the bug #1468 fixed in
            // `Query::is_write()`; the message stays for a caller who builds a read
            // executor directly.
            if let Some(why) = Self::mutating_procedure_refusal(&self.name) {
                if !Self::embedding_streams(&self.name, &self.args) {
                    return Err(ExecutionError::RuntimeError(why.to_string()));
                }
            }
            // A mutate-mode call changes a projection later queries read, so
            // it takes the write path too (ALGO-06, #2263).
            if let Some((graph, property, _)) = self.mutate_plan()? {
                return Err(ExecutionError::RuntimeError(format!(
                    "{} with `{}` requires write access (MutQueryExecutor): it keeps `{property}` \
                     in graph projection `{graph}`",
                    self.name,
                    Self::MUTATE_PROPERTY_KEY
                )));
            }
            if Self::canonical_name(&self.name) == Self::PROJECTION_NODE_PROPERTY {
                self.execute_projection_node_property(store)?;
                self.apply_yield_aliases();
                self.executed = true;
                return Ok(self.next_result());
            }
            // Likewise a write-back call (ALGO-06), which `Query::is_write()`
            // routes to the write executor.
            if let Some((property, _)) = self.write_back_plan()? {
                return Err(ExecutionError::RuntimeError(format!(
                    "{} with `{}` requires write access (MutQueryExecutor): it writes `{property}` \
                     on every node it returns",
                    self.name,
                    Self::WRITE_PROPERTY_KEY
                )));
            }
            self.check_projection_support()?;
            match Self::canonical_name(&self.name).as_str() {
                "pagerank" => self.execute_pagerank(store)?,
                "shortestpath" => self.execute_shortest_path(store)?,
                "wcc" => self.execute_wcc(store)?,
                "scc" => self.execute_scc(store)?,
                "weightedpath" => self.execute_weighted_path(store)?,
                "or.facilitylocation" | "or.pmedian" => self.execute_facility_location(store)?,
                "or.setcover" => self.execute_set_cover(store)?,
                "or.maxcoverage" => self.execute_max_coverage(store)?,
                "or.assignment" => self.execute_assignment(store)?,
                "or.mincostflow" => self.execute_min_cost_flow(store)?,
                "or.constrainedshortestpath" | "or.shortestpathwithconstraints" => {
                    self.execute_constrained_shortest_path(store)?
                }
                // An exact LP/MILP (OPT-05, #1766): reads no graph.
                "or.lp" | "or.milp" | "or.linearprogram" => self.execute_or_lp()?,
                "or.remediationcut" => self.execute_remediation_cut(store)?,
                "maxflow" => self.execute_max_flow(store)?,
                "mst" => self.execute_mst(store)?,
                "trianglecount" => self.execute_triangle_count(store)?,
                "cdlp" => self.execute_cdlp(store)?,
                "lcc" => self.execute_lcc(store)?,
                "pca" => self.execute_pca(store)?,
                "temporalreachability" => self.execute_temporal_reachability(store, false)?,
                "propagationranking" => self.execute_temporal_reachability(store, true)?,
                "temporalshortestpath" => self.execute_temporal_shortest_path(store)?,
                "symptomexplanation" => self.execute_symptom_explanation(store)?,
                "degree" | "degreecentrality" => self.execute_centrality(store, Centrality::Degree)?,
                "closeness" | "closenesscentrality" => self.execute_centrality(store, Centrality::Closeness)?,
                "betweenness" | "betweennesscentrality" => self.execute_centrality(store, Centrality::Betweenness)?,
                "harmonic" | "harmoniccentrality" => self.execute_centrality(store, Centrality::Harmonic)?,
                "eigenvector" | "eigenvectorcentrality" => self.execute_centrality(store, Centrality::Eigenvector)?,
                "kcore" | "corenumber" => self.execute_centrality(store, Centrality::CoreNumber)?,
                "commonneighbors" | "commonneighbours" => self.execute_link_prediction(store, crate::algo::LinkScore::CommonNeighbours)?,
                "jaccard" => self.execute_link_prediction(store, crate::algo::LinkScore::Jaccard)?,
                "adamicadar" => self.execute_link_prediction(store, crate::algo::LinkScore::AdamicAdar)?,
                "topologicalsort" | "toposort" => self.execute_topological_sort(store)?,
                "cycledetection" | "findcycle" => self.execute_find_cycle(store)?,
                "bridges" => self.execute_structural(store, true)?,
                "articulationpoints" => self.execute_structural(store, false)?,
                "eccentricity" => self.execute_metric(store, Metric::Eccentricity)?,
                "diameter" => self.execute_metric(store, Metric::Diameter)?,
                "radius" => self.execute_metric(store, Metric::Radius)?,
                "averageneighbordegree" | "averageneighbourdegree" => self.execute_metric(store, Metric::AvgNeighbourDegree)?,
                "degreeassortativity" => self.execute_metric(store, Metric::Assortativity)?,
                "louvain" => self.execute_louvain(store)?,
                "modularity" => self.execute_modularity(store)?,
                "labelpropagation" => self.execute_cdlp(store)?,
                "allshortestpaths" => self.execute_path_enum(store, PathKind::All)?,
                "astar" => self.execute_path_enum(store, PathKind::AStar)?,
                "yens" => self.execute_path_enum(store, PathKind::Yens)?,
                "randomwalk" => self.execute_random_walk(store)?,
                "sample.neighbors" | "sample.neighbours" | "sampleneighbors" | "sampleneighbours"
                | "neighboursampling" | "neighborsampling" => self.execute_neighbour_sampling(store)?,
                "sample.forestfire" | "forestfire" | "forestfiresample" | "forestfiresampling" => {
                    self.execute_subgraph_sampling(store, SubgraphMethod::ForestFire)?
                }
                "sample.snowball" | "snowball" | "snowballsample" | "snowballsampling" => {
                    self.execute_subgraph_sampling(store, SubgraphMethod::Snowball)?
                }
                "sample.egonetwork" | "egonetwork" | "ego" | "egograph" => {
                    self.execute_subgraph_sampling(store, SubgraphMethod::EgoNetwork)?
                }
                "sample.randomwalk" | "randomwalksample" | "randomwalksampling" => {
                    self.execute_subgraph_sampling(store, SubgraphMethod::RandomWalk)?
                }
                "sample.stratified" | "stratifiedsample" | "stratifiedsampling" => {
                    self.execute_subgraph_sampling(store, SubgraphMethod::Stratified)?
                }
                "negativesampling" | "negativesamples" => self.execute_negative_sampling(store)?,
                "graphrag" | "retrieve" => self.execute_graphrag(store)?,
                "structural.astar" => self.execute_structural_astar(store)?,
                "structural.stress" => self.execute_structural_stress(store)?,
                "structural.spatiallouvain" => self.execute_structural_spatial_louvain(store)?,
                "structural.motif" => self.execute_structural_motif(store)?,
                "articlerank" => self.execute_article_rank(store)?,
                "katz" | "katzcentrality" => self.execute_katz(store)?,
                "hits" | "hubsandauthorities" => self.execute_hits(store)?,
                "personalizedpagerank" | "personalisedpagerank" => self.execute_personalised_page_rank(store)?,
                "voterank" => self.execute_vote_rank(store)?,
                "bellmanford" => self.execute_bellman_ford(store)?,
                "allpairsshortestpath" | "allpairs" => self.execute_all_pairs(store)?,
                "wienerindex" => self.execute_wiener(store)?,
                "daglongestpath" | "longestpath" => self.execute_dag_longest_path(store)?,
                "transitiveclosure" => self.execute_transitive_closure(store)?,
                "bipartite" | "bipartitesets" => self.execute_bipartite(store)?,
                "maximalmatching" | "matching" => self.execute_matching(store)?,
                "colouring" | "coloring" | "greedycolouring" => self.execute_colouring(store)?,
                "dominatingset" => self.execute_dominating_set(store)?,
                "ktruss" | "truss" => self.execute_k_truss(store)?,
                "transitivity" => self.execute_transitivity(store)?,
                "globalefficiency" => self.execute_global_efficiency(store)?,
                "squareclustering" => self.execute_square_clustering(store)?,
                "richclub" | "richclubcoefficient" => self.execute_rich_club(store)?,
                "biconnectedcomponents" | "biconnected" => self.execute_biconnected(store)?,
                "nodesimilarity" => self.execute_node_similarity(store)?,
                "overlap" | "overlapcoefficient" => self.execute_pair_similarity(store, true)?,
                "cosine" | "cosinesimilarity" => self.execute_pair_similarity(store, false)?,
                "effectivesize" => self.execute_structural_holes(store, true)?,
                "constraint" | "burtconstraint" => self.execute_structural_holes(store, false)?,
                "reciprocity" => self.execute_reciprocity(store)?,
                "split" | "traintestsplit" => self.execute_split(store)?,
                "splitleakage" | "leakagecheck" => self.execute_split_leakage(store)?,
                "contamination" | "ngramoverlap" | "contaminationcheck" => self.execute_contamination(store)?,
                // An embedding reaches here only with `write: false` (#1736):
                // without it the refusal above has already fired.
                "fastrp" | "node2vec" => self.execute_embedding_stream(store)?,
                // `or.solve`, the remaining mutating procedure, is refused from
                // `MUTATING_PROCEDURES` before this match, so that the refusal and
                // the routing decision read the same list (#1468).
                _ => return Err(Self::unknown_algorithm(&self.name)),
            }
            self.check_projection_used()?;
            self.apply_yield_aliases();
            self.executed = true;
        }

        if self.current >= self.results.len() {
            return Ok(None);
        }

        let record = self.results[self.current].clone();
        self.current += 1;
        Ok(Some(record))
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
         if !self.executed {
            let _running = crate::query::running::enter(&self.name);
            // Refused before the algorithm runs, so a request that cannot be
            // honoured costs nothing.
            let write_back = self.write_back_plan()?;
            let mutate = self.mutate_plan()?;
            if Self::canonical_name(&self.name) == Self::PROJECTION_NODE_PROPERTY {
                self.execute_projection_node_property(store)?;
                self.apply_yield_aliases();
                self.executed = true;
                return Ok(self.next_result());
            }
            self.check_projection_support()?;
            match Self::canonical_name(&self.name).as_str() {
                "or.solve" => self.execute_or_solve(store, tenant_id)?,
                "fastrp" => self.execute_fastrp(store, tenant_id)?,
                "node2vec" => self.execute_node2vec(store, tenant_id)?,
                // For read-only algos, we can just call the immutable implementations
                // But we need to borrow store immutably.
                // Since we have &mut store, we can reborrow as &store
                "pagerank" => self.execute_pagerank(store)?,
                "shortestpath" => self.execute_shortest_path(store)?,
                "wcc" => self.execute_wcc(store)?,
                "scc" => self.execute_scc(store)?,
                "weightedpath" => self.execute_weighted_path(store)?,
                "or.facilitylocation" | "or.pmedian" => self.execute_facility_location(store)?,
                "or.setcover" => self.execute_set_cover(store)?,
                "or.maxcoverage" => self.execute_max_coverage(store)?,
                "or.assignment" => self.execute_assignment(store)?,
                "or.mincostflow" => self.execute_min_cost_flow(store)?,
                "or.constrainedshortestpath" | "or.shortestpathwithconstraints" => {
                    self.execute_constrained_shortest_path(store)?
                }
                // An exact LP/MILP (OPT-05, #1766): reads no graph.
                "or.lp" | "or.milp" | "or.linearprogram" => self.execute_or_lp()?,
                "or.remediationcut" => self.execute_remediation_cut(store)?,
                "maxflow" => self.execute_max_flow(store)?,
                "mst" => self.execute_mst(store)?,
                "trianglecount" => self.execute_triangle_count(store)?,
                "cdlp" => self.execute_cdlp(store)?,
                "lcc" => self.execute_lcc(store)?,
                "pca" => self.execute_pca(store)?,
                // The four temporal primitives read the graph and do not write
                // it, so they run here exactly as they do on the read path.
                // Adding them to `next` alone left every one of them
                // "Unknown algorithm" under a write executor -- which is the
                // executor an ordinary session uses.
                "temporalreachability" => self.execute_temporal_reachability(store, false)?,
                "propagationranking" => self.execute_temporal_reachability(store, true)?,
                "temporalshortestpath" => self.execute_temporal_shortest_path(store)?,
                "symptomexplanation" => self.execute_symptom_explanation(store)?,
                "degree" | "degreecentrality" => self.execute_centrality(store, Centrality::Degree)?,
                "closeness" | "closenesscentrality" => self.execute_centrality(store, Centrality::Closeness)?,
                "betweenness" | "betweennesscentrality" => self.execute_centrality(store, Centrality::Betweenness)?,
                "harmonic" | "harmoniccentrality" => self.execute_centrality(store, Centrality::Harmonic)?,
                "eigenvector" | "eigenvectorcentrality" => self.execute_centrality(store, Centrality::Eigenvector)?,
                "kcore" | "corenumber" => self.execute_centrality(store, Centrality::CoreNumber)?,
                "commonneighbors" | "commonneighbours" => self.execute_link_prediction(store, crate::algo::LinkScore::CommonNeighbours)?,
                "jaccard" => self.execute_link_prediction(store, crate::algo::LinkScore::Jaccard)?,
                "adamicadar" => self.execute_link_prediction(store, crate::algo::LinkScore::AdamicAdar)?,
                "topologicalsort" | "toposort" => self.execute_topological_sort(store)?,
                "cycledetection" | "findcycle" => self.execute_find_cycle(store)?,
                "bridges" => self.execute_structural(store, true)?,
                "articulationpoints" => self.execute_structural(store, false)?,
                "eccentricity" => self.execute_metric(store, Metric::Eccentricity)?,
                "diameter" => self.execute_metric(store, Metric::Diameter)?,
                "radius" => self.execute_metric(store, Metric::Radius)?,
                "averageneighbordegree" | "averageneighbourdegree" => self.execute_metric(store, Metric::AvgNeighbourDegree)?,
                "degreeassortativity" => self.execute_metric(store, Metric::Assortativity)?,
                "louvain" => self.execute_louvain(store)?,
                "modularity" => self.execute_modularity(store)?,
                "labelpropagation" => self.execute_cdlp(store)?,
                "allshortestpaths" => self.execute_path_enum(store, PathKind::All)?,
                "astar" => self.execute_path_enum(store, PathKind::AStar)?,
                "yens" => self.execute_path_enum(store, PathKind::Yens)?,
                "randomwalk" => self.execute_random_walk(store)?,
                "sample.neighbors" | "sample.neighbours" | "sampleneighbors" | "sampleneighbours"
                | "neighboursampling" | "neighborsampling" => self.execute_neighbour_sampling(store)?,
                "sample.forestfire" | "forestfire" | "forestfiresample" | "forestfiresampling" => {
                    self.execute_subgraph_sampling(store, SubgraphMethod::ForestFire)?
                }
                "sample.snowball" | "snowball" | "snowballsample" | "snowballsampling" => {
                    self.execute_subgraph_sampling(store, SubgraphMethod::Snowball)?
                }
                "sample.egonetwork" | "egonetwork" | "ego" | "egograph" => {
                    self.execute_subgraph_sampling(store, SubgraphMethod::EgoNetwork)?
                }
                "sample.randomwalk" | "randomwalksample" | "randomwalksampling" => {
                    self.execute_subgraph_sampling(store, SubgraphMethod::RandomWalk)?
                }
                "sample.stratified" | "stratifiedsample" | "stratifiedsampling" => {
                    self.execute_subgraph_sampling(store, SubgraphMethod::Stratified)?
                }
                "negativesampling" | "negativesamples" => self.execute_negative_sampling(store)?,
                "graphrag" | "retrieve" => self.execute_graphrag(store)?,
                "structural.astar" => self.execute_structural_astar(store)?,
                "structural.stress" => self.execute_structural_stress(store)?,
                "structural.spatiallouvain" => self.execute_structural_spatial_louvain(store)?,
                "structural.motif" => self.execute_structural_motif(store)?,
                "articlerank" => self.execute_article_rank(store)?,
                "katz" | "katzcentrality" => self.execute_katz(store)?,
                "hits" | "hubsandauthorities" => self.execute_hits(store)?,
                "personalizedpagerank" | "personalisedpagerank" => self.execute_personalised_page_rank(store)?,
                "voterank" => self.execute_vote_rank(store)?,
                "bellmanford" => self.execute_bellman_ford(store)?,
                "allpairsshortestpath" | "allpairs" => self.execute_all_pairs(store)?,
                "wienerindex" => self.execute_wiener(store)?,
                "daglongestpath" | "longestpath" => self.execute_dag_longest_path(store)?,
                "transitiveclosure" => self.execute_transitive_closure(store)?,
                "bipartite" | "bipartitesets" => self.execute_bipartite(store)?,
                "maximalmatching" | "matching" => self.execute_matching(store)?,
                "colouring" | "coloring" | "greedycolouring" => self.execute_colouring(store)?,
                "dominatingset" => self.execute_dominating_set(store)?,
                "ktruss" | "truss" => self.execute_k_truss(store)?,
                "transitivity" => self.execute_transitivity(store)?,
                "globalefficiency" => self.execute_global_efficiency(store)?,
                "squareclustering" => self.execute_square_clustering(store)?,
                "richclub" | "richclubcoefficient" => self.execute_rich_club(store)?,
                "biconnectedcomponents" | "biconnected" => self.execute_biconnected(store)?,
                "nodesimilarity" => self.execute_node_similarity(store)?,
                "overlap" | "overlapcoefficient" => self.execute_pair_similarity(store, true)?,
                "cosine" | "cosinesimilarity" => self.execute_pair_similarity(store, false)?,
                "effectivesize" => self.execute_structural_holes(store, true)?,
                "constraint" | "burtconstraint" => self.execute_structural_holes(store, false)?,
                "reciprocity" => self.execute_reciprocity(store)?,
                "split" | "traintestsplit" => self.execute_split(store)?,
                "splitleakage" | "leakagecheck" => self.execute_split_leakage(store)?,
                "contamination" | "ngramoverlap" | "contaminationcheck" => self.execute_contamination(store)?,
                _ => return Err(Self::unknown_algorithm(&self.name)),
            }
            // Before the write-back, so a call refused here writes nothing.
            self.check_projection_used()?;
            if let Some((property, column)) = write_back {
                self.write_back(store, tenant_id, &property, column)?;
            }
            if let Some((graph, property, column)) = mutate {
                let started = std::time::Instant::now();
                self.mutate(store, &graph, &property, column)?;
                if self.gds_mutate_summary {
                    // GDS's mutate answers with a summary, not the rows: how
                    // many node properties it wrote and how long that took.
                    let written = self.results.len() as i64;
                    let mut summary = Record::new();
                    summary.bind(
                        "nodePropertiesWritten".to_string(),
                        Value::Property(PropertyValue::Integer(written)),
                    );
                    summary.bind(
                        "mutateMillis".to_string(),
                        Value::Property(PropertyValue::Integer(started.elapsed().as_millis() as i64)),
                    );
                    self.results = vec![summary];
                }
            }
            self.apply_yield_aliases();
            self.executed = true;
        }

        if self.current >= self.results.len() {
            return Ok(None);
        }

        let record = self.results[self.current].clone();
        self.current += 1;
        Ok(Some(record))
    }

    fn is_mutating(&self) -> bool {
        Self::call_writes(&self.name, &self.args)
    }

    fn reset(&mut self) {
        self.current = 0;
        self.executed = false;
        self.results.clear();
        self.projection_used.set(false);
    }

    fn estimate_rows(&self, store: &GraphStore, _children: &[Option<f64>]) -> Option<f64> {
        let (rows, _) =
            crate::query::executor::algo_cost::estimate_algorithm_call(store, &self.name, &self.args);
        Some(rows)
    }

    fn estimate_self_work(&self, store: &GraphStore, _children: &[Option<f64>], _own_rows: f64) -> f64 {
        let (_, work) =
            crate::query::executor::algo_cost::estimate_algorithm_call(store, &self.name, &self.args);
        work
    }
    fn describe(&self) -> OperatorDescription {
        let args: Vec<String> = self.args.iter().map(format_expression).collect();
        let mut details = format!("{}({})", self.name, args.join(", "));
        if !self.aliases.is_empty() {
            let yielded: Vec<String> = self
                .aliases
                .iter()
                .map(|(column, alias)| {
                    if column == alias { column.clone() } else { format!("{} AS {}", column, alias) }
                })
                .collect();
            details.push_str(&format!(" YIELD {}", yielded.join(", ")));
        }
        OperatorDescription {
            name: "Algorithm".to_string(),
            details,
            children: Vec::new(),
        }
    }
}

/// Set property operator: SET n.name = "Alice"
/// Apply `SET x = <map|node>` or `SET x += <map|node>` to one entity.
///
/// Shared, because `SET` and `MERGE ... ON CREATE/ON MATCH SET` both need it
/// and the second had **no implementation at all**: `parse_merge_clause`
/// matched only `set_item` and `set_label_item`, so a `set_entity_item` fell
/// through its `match` and the clause the user wrote was silently discarded
/// (#874).
///
/// `=` replaces -- every property not in the incoming map goes away -- and `+=`
/// merges. Removing the leftovers first keeps the two spellings from differing
/// only in what they forgot to clear.
/// A time-respecting walk as a Cypher value.
///
/// A list of node ids, matching what `algo.temporalShortestPath` already
/// yields in its `path` column. The same shape in every temporal primitive,
/// so a caller that can read one can read all four — three of them had no
/// path column at all until ALGO-15.
/// The time each edge of a walk fired, one shorter than the node list.
pub(super) fn temporal_times_value(path: &samyama_graph_algorithms::temporal::TemporalPath) -> Value {
    Value::Property(PropertyValue::Array(
        path.edge_times
            .iter()
            .map(|t| PropertyValue::Integer(*t))
            .collect(),
    ))
}

pub(super) fn temporal_path_value(path: &samyama_graph_algorithms::temporal::TemporalPath) -> Value {
    Value::Property(PropertyValue::Array(
        path.nodes
            .iter()
            .map(|n| PropertyValue::Integer(*n as i64))
            .collect(),
    ))
}

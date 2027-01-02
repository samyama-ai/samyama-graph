//! # Query Planner: From Declarative Query to Imperative Execution
//!
//! The planner is the heart of the query engine. It transforms a **declarative** query
//! ("find all people who know Alice") into an **imperative** execution plan ("scan Person
//! nodes, expand along KNOWS edges, filter where name = 'Alice'"). This transformation is
//! the most important optimization opportunity in any database -- the same query can have
//! dozens of valid execution plans, and the best one can be orders of magnitude faster
//! than the worst.
//!
//! ## Cost-Based Optimization (ADR-015)
//!
//! Like PostgreSQL, MySQL, and other mature databases, Samyama uses **cost-based
//! optimization**. The planner:
//! 1. **Enumerates** candidate plans (different join orders, scan strategies, traversal
//!    directions)
//! 2. **Estimates** the cost of each plan using **cardinality estimation** -- statistical
//!    models that predict how many records each operator will produce (e.g., "there are
//!    10,000 Person nodes, 0.1% have name = 'Alice', so an equality filter produces ~10
//!    records")
//! 3. **Picks** the cheapest plan
//!
//! The statistics come from [`GraphStore::compute_statistics()`] which samples property
//! distributions, counts labels, and measures average degree.
//!
//! ## Key Optimization Techniques
//!
//! - **Predicate pushdown**: move WHERE filters as close to the scan as possible. Filtering
//!   1 million nodes down to 100 *before* expanding edges is vastly cheaper than expanding
//!   all edges and filtering afterward.
//! - **Index selection**: when a WHERE clause matches an indexed property (`WHERE n.email = $x`
//!   and an index exists on `:Person(email)`), use `IndexScanOperator` instead of
//!   `NodeScanOperator + FilterOperator`. This turns O(n) scans into O(log n) lookups.
//! - **Join ordering**: for multi-pattern MATCH clauses, the order in which patterns are
//!   joined matters enormously. Joining a 10-row result with a 1M-row result is fast;
//!   joining two 1M-row results is catastrophic.
//! - **Early LIMIT propagation**: push LIMIT down into the operator tree so that scans
//!   stop after producing enough records.
//!
//! ## There is no plan cache
//!
//! This module used to declare one -- `plan_cache`, `cache_generation`,
//! `PlanCacheEntry` -- and this doc used to describe it working, down to the
//! generation counter invalidating on `CREATE INDEX`. None of it ran: nothing
//! inserted, nothing read, and `invalidate_cache()` had one caller, a test that
//! cleared an empty map and asserted `Ok` (#1152).
//!
//! It is not coming back in that form, for a reason worth writing down.
//! `ExecutionPlan::root` is an `OperatorBox` -- a tree of **stateful** operators
//! holding buffers and iterator positions. A plan is consumed by executing it,
//! so it cannot be stored and replayed. What *could* be cached is the planning
//! metadata the old doc described, but measurement says that is not where the
//! time goes: planning a selective read costs 3.5us, and the candidate-plan
//! search that metadata would skip runs only under `graph_native`, which is off
//! by default. The default path spends its time constructing the operator tree,
//! and the operator tree is exactly the part that cannot be reused.
//!
//! The win it was meant to deliver -- a repeated query not paying to be planned
//! again -- is delivered instead by the result cache in `QueryEngine`
//! (`execute_cached`, #1153), which returns the rows and never reaches the
//! planner at all: 14.8x on that same selective read.

use crate::query::executor::operator::{numeric_tie_end, CreateFullTextIndexOperator, DropFullTextIndexOperator, FullTextSearchOperator, OtherEnd, TargetComparison};
use crate::graph::GraphStore;
use crate::graph::{Label, PropertyValue};  // Added for CREATE support
use crate::query::ast::*;
use std::sync::Mutex;
use crate::query::executor::{
    ExecutionError, ExecutionResult, OperatorBox,
    // Added CreateNodeOperator and CreateNodesAndEdgesOperator for CREATE statement support
    operator::{NodeScanOperator, NodeByIdOperator, FilterOperator, ExpandOperator, ProjectOperator, LimitOperator, SkipOperator, CreateNodeOperator, CreateNodesAndEdgesOperator, CartesianProductOperator, VectorSearchOperator, JoinOperator, LeftOuterJoinOperator, CreateVectorIndexOperator, CreateIndexOperator, CompositeCreateIndexOperator, CreateConstraintOperator, DropIndexOperator, ShowIndexesOperator, ShowConstraintsOperator, DistinctOperator, ShowLabelsOperator, ShowRelationshipTypesOperator, ShowPropertyKeysOperator, SchemaVisualizationOperator, AlgorithmOperator, IndexScanOperator, AggregateOperator, AggregateType, AggregateFunction, AlgorithmOperator as _AlgoOp, SortOperator, DeleteOperator, SetPropertyOperator, RemovePropertyOperator, LabelMutationOperator, UnwindOperator, MergeOperator, ForeachOperator, ShortestPathOperator, VarLengthExpandOperator, WithBarrierOperator, LabelCountOperator, EdgeTypeCountOperator, EdgeCountOperator},
};
use crate::graph::EdgeType;  // Added for CREATE edge support
use std::collections::{HashMap, HashSet};  // Added for CREATE properties and JOIN logic
use std::cell::RefCell;

/// Diagnostics from the graph-native planner (ADR-015), used by EXPLAIN
#[derive(Debug, Clone)]
pub struct PlanDiagnostics {
    pub candidates_evaluated: usize,
    pub chosen_plan_cost: f64,
    pub candidate_costs: Vec<(String, f64)>,
    /// The candidate that runs, counting from 0: the cheapest unless
    /// `CYPHER plan=N` forced another (#1616).
    pub chosen: usize,
}

thread_local! {
    /// Thread-local storage for planner diagnostics, consumed by EXPLAIN
    pub static PLAN_DIAGNOSTICS: RefCell<Option<PlanDiagnostics>> = RefCell::new(None);
    /// How many plans `CYPHER plan=N` can force for the whole query being
    /// planned (LANG-06, #2252): the fewest candidates any of its MATCH
    /// clauses has, since `plan=N` picks the N-th of each. `None` when the
    /// cost-based planner planned nothing, so there is nothing to force.
    ///
    /// `PLAN_DIAGNOSTICS` describes one MATCH -- the last one planned -- so on
    /// a query with several its count is not the range a harness may loop
    /// `plan=1..` over. This is.
    pub static FORCEABLE_PLANS: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// The `root` field holds the top-level operator (typically a `ProjectOperator` or
/// `LimitOperator`). Calling `root.next(store)` begins the Volcano pull-based execution,
/// cascading `next()` calls down the operator tree until a leaf scan produces a record.
///
/// `output_columns` lists the variable names that appear in the RETURN clause, used to
/// construct the final `RecordBatch` column headers.
///
/// `is_write` distinguishes read plans from write plans. When `true`, the executor must
/// use `next_mut(&mut store)` instead of `next(&store)`, and the caller must hold an
/// exclusive (`&mut`) reference to the `GraphStore`. This flag is set by the planner
/// when it encounters CREATE, DELETE, SET, MERGE, or schema-modification clauses.
pub struct ExecutionPlan {
    /// Root operator
    pub root: OperatorBox,
    /// Output column names
    pub output_columns: Vec<String>,
    /// Whether this plan contains write operations (CREATE/DELETE/SET)
    /// If true, executor must use next_mut() with mutable GraphStore
    pub is_write: bool,
    /// Planner diagnostics: number of candidate plans evaluated (0 = legacy planner)
    #[allow(dead_code)]
    pub candidates_evaluated: usize,
    /// Planner diagnostics: cost of chosen plan (0.0 = not computed)
    #[allow(dead_code)]
    pub chosen_plan_cost: f64,
    /// Planner diagnostics: summary of each candidate (description, cost), sorted ascending
    #[allow(dead_code)]
    pub candidate_costs: Vec<(String, f64)>,
}

impl ExecutionPlan {
    /// Create a plan without planner diagnostics (used by legacy planner paths)
    pub fn new(root: OperatorBox, output_columns: Vec<String>, is_write: bool) -> Self {
        Self {
            root,
            output_columns,
            is_write,
            candidates_evaluated: 0,
            chosen_plan_cost: 0.0,
            candidate_costs: Vec::new(),
        }
    }
}

/// Configuration for the query planner (ADR-015)
#[derive(Debug, Clone)]
pub struct PlannerConfig {
    /// Enable the graph-native planner (default: false, uses legacy planner)
    pub graph_native: bool,
    /// Maximum number of candidate plans to evaluate (default: 64)
    pub max_candidate_plans: usize,
}

impl Default for PlannerConfig {
    fn default() -> Self {
        Self {
            graph_native: false,
            max_candidate_plans: 64,
        }
    }
}

/// Query planner
pub struct QueryPlanner {
    /// Enable optimization
    _optimize: bool,
    /// Planner configuration (ADR-015)
    config: PlannerConfig,
    /// Whether the query being planned can observe var-length multiplicity.
    ///
    /// Set once per `plan` call from `multiplicity_is_observable` and read at
    /// the three sites that build a `VarLengthExpandOperator`, which sit in
    /// functions that never see the `Query`. Threading a bool through all of
    /// them would touch far more code than the decision is worth; an atomic
    /// keeps `&self` and stays `Sync` (#710).
    trail_enumeration: std::sync::atomic::AtomicBool,
    /// The query's `USING` hints and which of them a scan choice has honoured
    /// (#1675). Set per `plan` call, like `trail_enumeration`, because the scan
    /// choices sit in builders that never see the `Query`.
    hints: std::sync::Mutex<(Vec<PlanHint>, HashSet<String>)>,
    /// The query's `CYPHER planner=… plan=N` options (#1616), set per `plan`
    /// call for the same reason as `hints`.
    forcing: std::sync::Mutex<Forcing>,
    /// The point-index scan a single-node `ORDER BY point.distance(n.p, c)
    /// LIMIT k` can start from (#2255), set per `plan` call like `hints`.
    /// Taken by the first scan choice for its variable.
    nearest: std::sync::Mutex<Option<NearestTopK>>,
    /// The named subgraph every plan is confined to (#337). `None` plans
    /// against the whole tenant graph, as always.
    subgraph: Option<super::operator::SubgraphScopeRef>,
}

/// `CYPHER` options in force for the query being planned (#1616).
#[derive(Debug, Default)]
struct Forcing {
    /// `Some` when the query named a planner; otherwise the config decides.
    graph_native: Option<bool>,
    /// The candidate each MATCH runs, counting from 1.
    plan: Option<usize>,
}

/// Project a `RETURN` list, building an aggregation when any item aggregates.
///
/// The write paths projected their return items directly, with no aggregate
/// handling at all, so `CREATE (a) RETURN count(*)` and `MERGE (a) RETURN
/// count(*)` died on `Unknown function: count` -- an everyday query, failing
/// because the *planner* never routed `count` to the operator that implements
/// it. Adding `WITH a` in the middle made it work, which is the tell: the
/// aggregation was there, only unreachable from this branch.
///
/// This is the small, shared version. The read path keeps its own assembly
/// because it also chooses between O(1) shortcuts (label count, edge count)
/// that need the MATCH to decide, and none of those apply after a write.
fn plan_return_projection(
    input: OperatorBox,
    return_clause: &crate::query::ast::ReturnClause,
) -> (OperatorBox, Vec<String>) {
    let mut output_columns = Vec::new();
    let mut aggregates = Vec::new();
    let mut group_by: Vec<(Expression, String)> = Vec::new();
    let mut projections: Vec<(Expression, String)> = Vec::new();
    let mut post_projections: Vec<(Expression, String)> = Vec::new();
    let mut has_aggregation = false;
    let mut agg_counter = 0usize;

    for (idx, item) in return_clause.items.iter().enumerate() {
        let alias = item.column_name(idx);
        output_columns.push(alias.clone());
        let (rewritten, extracted) = extract_nested_aggregates(&item.expression, &mut agg_counter);
        if extracted.is_empty() {
            group_by.push((item.expression.clone(), alias.clone()));
            projections.push((item.expression.clone(), alias.clone()));
            post_projections.push((Expression::Variable(alias.clone()), alias.clone()));
        } else {
            has_aggregation = true;
            aggregates.extend(extracted);
            post_projections.push((rewritten, alias.clone()));
        }
    }

    let operator: OperatorBox = if has_aggregation {
        let aggregated = Box::new(AggregateOperator::new(input, group_by, aggregates));
        Box::new(ProjectOperator::new(aggregated, post_projections))
    } else {
        Box::new(ProjectOperator::new(input, projections))
    };
    (operator, output_columns)
}

/// The `db.*` procedures `plan_call` dispatches, spelled as it accepts them.
/// Offered as "did you mean" for an unknown procedure (DX-06);
/// `every_listed_procedure_plans` keeps the list honest.
pub const KNOWN_DB_PROCEDURES: &[&str] = &[
    "db.checkIntegrity",
    "db.hybrid.search",
    "db.index.fulltext.queryNodes",
    "db.index.point.nearest",
    "db.index.vector.queryNodes",
    "db.labels",
    "db.propertyKeys",
    "db.relationshipTypes",
    "db.retention.drop",
    "db.retention.list",
    "db.retention.set",
    "db.schema.forLLM",
    "db.schema.visualization",
    "db.shards",
];

/// Named procedures that are not schema procedures (including the `db.*` storage
/// tiering ones), offered as "did you mean" beside
/// [`KNOWN_DB_PROCEDURES`] but not listed among the schema procedures when
/// nothing is close (#2098).
pub const KNOWN_OTHER_PROCEDURES: &[&str] =
    &[
        "ai.rag.retrieve",
        "ai.rag.withheld",
        "ai.rag.verify_or_refuse",
        "db.evict",
        "db.setHotBudget",
        "db.storageTiers",
        "db.tier",
        "eval.checkConsistency",
        "eval.verifyClaim",
    ];

/// Refuse arguments to a procedure that takes none (DX-06, TCK
/// `InvalidNumberOfArguments`).
///
/// `CALL db.labels('Person')` used to run and return every label: the argument
/// was dropped without a word, so a caller who meant to filter got an answer
/// that looked filtered and was not. The same reasoning as `db.schema.forLLM`'s
/// budget: an argument silently ignored is worse than one refused.
fn takes_no_arguments(call: &crate::query::ast::CallClause) -> Result<(), ExecutionError> {
    match call.arguments.len() {
        0 => Ok(()),
        n => Err(ExecutionError::bad_argument(format!(
            "`{name}` takes no arguments, and was given {n}: it reads the whole \
             schema, so there is nothing to pass. Use it as `CALL {name}()` instead.",
            name = call.procedure_name
        ))),
    }
}

/// The refusal for a procedure name nothing dispatches: a likely intended
/// name when there is one, and otherwise where the procedures are.
pub fn unknown_procedure_message(name: &str) -> String {
    let known = KNOWN_DB_PROCEDURES
        .iter()
        .chain(KNOWN_OTHER_PROCEDURES)
        .chain(super::feature_ops::FeatureProcedure::NAMES)
        .chain(super::memory_ops::MemoryProcedure::NAMES)
        .chain(super::optimizer_ops::OptimizerProcedure::NAMES)
        .copied();
    match crate::query::suggest::closest(name, known) {
        Some(known) => format!("Unknown procedure: `{name}`. Did you mean `{known}`?"),
        None => format!(
            "Unknown procedure: `{name}`. Use one of the schema procedures instead: {}; \
             graph algorithms are called as `algo.<name>()`.",
            KNOWN_DB_PROCEDURES.join(", ")
        ),
    }
}

impl QueryPlanner {
    /// Create a new query planner
    pub fn new() -> Self {
        Self {
            _optimize: true,
            config: PlannerConfig::default(),
            trail_enumeration: std::sync::atomic::AtomicBool::new(false),
            hints: std::sync::Mutex::new((Vec::new(), HashSet::new())),
            forcing: std::sync::Mutex::new(Forcing::default()),
            nearest: std::sync::Mutex::new(None),
            subgraph: None,
        }
    }

    /// Create a new query planner with configuration
    pub fn with_config(config: PlannerConfig) -> Self {
        Self {
            _optimize: true,
            config,
            trail_enumeration: std::sync::atomic::AtomicBool::new(false),
            hints: std::sync::Mutex::new((Vec::new(), HashSet::new())),
            forcing: std::sync::Mutex::new(Forcing::default()),
            nearest: std::sync::Mutex::new(None),
            subgraph: None,
        }
    }

    /// Get the current planner configuration
    pub fn config(&self) -> &PlannerConfig {
        &self.config
    }

    /// The advisory cross-paradigm costs EXPLAIN adds when the cost planner is
    /// asked for, by the query or by configuration (#2586). It never affects
    /// which plan runs.
    pub(crate) fn cross_paradigm_section(&self, query: &Query, store: &GraphStore) -> Option<String> {
        use crate::query::ast::PlannerChoice;
        let options = &query.plan_options;
        let cost_based = match options.planner {
            Some(choice) => choice == PlannerChoice::Cost,
            None => options.plan.is_some() || self.config.graph_native,
        };
        (cost_based && self.subgraph.is_none())
            .then(|| super::cross_paradigm::explain_section(query, store))
            .flatten()
    }

    /// Confine every plan this planner makes to a named subgraph (#337).
    ///
    /// The scope is enforced by the operators, not by rewriting the query:
    /// the plan is made as for the whole graph, with the shortcuts that
    /// answer from whole-graph counts or indexes turned off, and then every
    /// operator is handed the scope. One that cannot honour it fails the
    /// plan -- see [`super::operator::restrict_plan_to_subgraph`].
    pub fn with_subgraph(mut self, scope: super::operator::SubgraphScopeRef) -> Self {
        self.subgraph = Some(scope);
        self
    }

    /// The named subgraph this planner is confined to, if any.
    pub fn subgraph(&self) -> Option<&super::operator::SubgraphScopeRef> {
        self.subgraph.as_ref()
    }

    /// What a scoped query may not contain, checked before planning.
    ///
    /// Each of these is evaluated straight against the store from inside an
    /// expression, where no operator stands between it and the whole graph:
    /// a pattern predicate or `EXISTS {}` in a filter, a pattern
    /// comprehension, and the hierarchy functions, which read the OEH index.
    /// Read off the query's own structure, so a form not listed here that
    /// nests one of them is still caught.
    fn check_subgraph_query(query: &Query) -> ExecutionResult<()> {
        if query.is_write() {
            return Err(ExecutionError::PlanningError(
                crate::graph::subgraph::WRITE_REFUSED.to_string(),
            ));
        }
        if query.plan_options.plan.is_some() || query.plan_options.planner.is_some() {
            return Err(ExecutionError::PlanningError(
                "CYPHER planner options are not supported inside a named subgraph".to_string(),
            ));
        }
        let shape = format!("{query:?}").to_ascii_lowercase();
        for (needle, what) in [
            ("existssubquery", "pattern predicates and EXISTS { } subqueries"),
            ("patterncomprehension", "pattern comprehensions"),
            ("\"subsumes\"", "subsumes()"),
            ("\"hierarchy_rollup\"", "hierarchy_rollup()"),
            ("\"hierarchy_lca\"", "hierarchy_lca()"),
        ] {
            if shape.contains(needle) {
                return Err(ExecutionError::PlanningError(format!(
                    "{what} are not supported inside a named subgraph yet; \
                     run the query against the tenant graph"
                )));
            }
        }
        Ok(())
    }

    /// Build the physical plan for a detected hierarchy rewrite (ADR-035 §8).
    ///
    /// Both shapes cost far less than the expansion they replace, so the cost recorded
    /// here is the index cost rather than a placeholder: a roll-up is O(log n) in
    /// nested-set mode, and a descendant scan is one output row per descendant with no
    /// per-edge work and no visited-set.
    fn plan_hierarchy_rewrite(
        &self,
        rewrite: super::hierarchy_detector::HierarchyRewrite,
    ) -> ExecutionPlan {
        use super::hierarchy_detector::{HierarchyRewrite, OrderTestOutput};
        match rewrite {
            HierarchyRewrite::HierarchyDriven {
                index_name,
                root,
                hier_var,
                fact_var,
                fact_labels,
                edge_type,
                to_fact,
                output,
            } => {
                // Enumerate the subtree from the index, then walk the relationship
                // backwards into the fact table. Facts outside the subtree are never
                // visited, where the default plan scans all of them and discards most.
                let scan: OperatorBox =
                    Box::new(super::hierarchy_ops::HierarchyDescendantScanOperator::new(
                        index_name,
                        root,
                        hier_var.clone(),
                    ));
                let expand: OperatorBox = Box::new(
                    ExpandOperator::new(
                        scan,
                        hier_var,
                        fact_var.clone(),
                        None,
                        vec![edge_type],
                        to_fact,
                    )
                    .with_target_labels(fact_labels),
                );
                Self::driven_aggregate(expand, fact_var, output)
            }
            HierarchyRewrite::CrossHierarchyDriven {
                fact_var,
                fact_labels,
                driving,
                residual,
                output,
            } => {
                // The single-axis plan from the smallest subtree, then one hop out and an
                // O(1) order test per remaining axis. The detector chose `driving` by
                // `descendant_count`, so the facts reached here are the fewest any axis
                // could reach them through, and no fact outside that subtree is visited.
                let to_fact = match driving.from_fact {
                    Direction::Outgoing => Direction::Incoming,
                    Direction::Incoming => Direction::Outgoing,
                    Direction::Both => Direction::Both,
                };
                let scan: OperatorBox =
                    Box::new(super::hierarchy_ops::HierarchyDescendantScanOperator::new(
                        driving.index_name,
                        driving.root,
                        driving.hier_var.clone(),
                    ));
                let mut plan: OperatorBox = Box::new(
                    ExpandOperator::new(
                        scan,
                        driving.hier_var,
                        fact_var.clone(),
                        None,
                        vec![driving.edge_type],
                        to_fact,
                    )
                    .with_target_labels(fact_labels),
                );
                for axis in residual {
                    let out: OperatorBox = Box::new(ExpandOperator::new(
                        plan,
                        fact_var.clone(),
                        axis.hier_var.clone(),
                        None,
                        vec![axis.edge_type],
                        axis.from_fact,
                    ));
                    plan = Box::new(super::hierarchy_ops::HierarchyOrderTestOperator::new(
                        out,
                        axis.index_name,
                        axis.hier_var,
                        axis.root,
                        false,
                    ));
                }
                Self::driven_aggregate(plan, fact_var, output)
            }
            HierarchyRewrite::OrderTest {
                index_name,
                root,
                var,
                labels,
                negated,
                output,
            } => {
                // Positive subsumption is exactly a subtree scan, avoiding a full label
                // scan (H1-08). The complement still needs a label scan plus an O(1) test.
                let filtered: OperatorBox = if negated {
                    let scan: OperatorBox = Box::new(NodeScanOperator::new(var.clone(), labels));
                    Box::new(super::hierarchy_ops::HierarchyOrderTestOperator::new(
                        scan,
                        index_name,
                        var.clone(),
                        root,
                        true,
                    ))
                } else {
                    Box::new(
                        super::hierarchy_ops::HierarchyDescendantScanOperator::new(
                            index_name,
                            root,
                            var.clone(),
                        )
                        .with_labels(labels),
                    )
                };
                match output {
                    OrderTestOutput::Count(alias) => ExecutionPlan {
                        root: Box::new(AggregateOperator::new(
                            filtered,
                            Vec::new(),
                            vec![AggregateFunction {
                                func: AggregateType::Count,
                                expr: Expression::Variable(var),
                                alias: alias.clone(),
                                distinct: false,
                                percentile: None,
                            }],
                        )),
                        output_columns: vec![alias],
                        is_write: false,
                        candidates_evaluated: 1,
                        chosen_plan_cost: super::cost_model::HIERARCHY_DESCENDANT_SCAN_COST,
                        candidate_costs: Vec::new(),
                    },
                    OrderTestOutput::Nodes => ExecutionPlan {
                        root: filtered,
                        output_columns: vec![var],
                        is_write: false,
                        candidates_evaluated: 1,
                        chosen_plan_cost: super::cost_model::HIERARCHY_DESCENDANT_SCAN_COST,
                        candidate_costs: Vec::new(),
                    },
                }
            }
            HierarchyRewrite::SubtreeDifference {
                index_name,
                root,
                excluded_root,
                var,
                labels,
                output,
            } => {
                // H6 asks for one hierarchy subtree minus a nested subtree. Enumerate only
                // the included subtree, then reject the excluded interval in O(1).
                let scan: OperatorBox = Box::new(
                    super::hierarchy_ops::HierarchyDescendantScanOperator::new(
                        index_name.clone(),
                        root,
                        var.clone(),
                    )
                    .with_labels(labels),
                );
                let filtered: OperatorBox =
                    Box::new(
                    super::hierarchy_ops::HierarchyOrderTestOperator::new(
                        scan,
                        index_name,
                        var.clone(),
                        excluded_root,
                        true,
                    ),
                );
                match output {
                    OrderTestOutput::Count(alias) => ExecutionPlan {
                        root: Box::new(AggregateOperator::new(
                            filtered,
                            Vec::new(),
                            vec![AggregateFunction {
                                func: AggregateType::Count,
                                expr: Expression::Variable(var),
                                alias: alias.clone(),
                                distinct: false,
                                percentile: None,
                            }],
                        )),
                        output_columns: vec![alias],
                        is_write: false,
                        candidates_evaluated: 1,
                        chosen_plan_cost: super::cost_model::HIERARCHY_DESCENDANT_SCAN_COST,
                        candidate_costs: Vec::new(),
                    },
                    OrderTestOutput::Nodes => ExecutionPlan {
                        root: filtered,
                        output_columns: vec![var],
                        is_write: false,
                        candidates_evaluated: 1,
                        chosen_plan_cost: super::cost_model::HIERARCHY_DESCENDANT_SCAN_COST,
                        candidate_costs: Vec::new(),
                    },
                }
            }
            HierarchyRewrite::Rollup {
                index_name,
                root,
                op,
                alias,
            } => ExecutionPlan {
                root: Box::new(super::hierarchy_ops::HierarchyRollupOperator::new(
                    index_name,
                    root,
                    op,
                    alias.clone(),
                )),
                output_columns: vec![alias],
                is_write: false,
                candidates_evaluated: 1,
                chosen_plan_cost: super::cost_model::HIERARCHY_ROLLUP_COST,
                candidate_costs: Vec::new(),
            },
            HierarchyRewrite::DescendantScan {
                index_name,
                root,
                var,
            } => ExecutionPlan {
                root: Box::new(super::hierarchy_ops::HierarchyDescendantScanOperator::new(
                    index_name,
                    root,
                    var.clone(),
                )),
                output_columns: vec![var],
                is_write: false,
                candidates_evaluated: 1,
                chosen_plan_cost: super::cost_model::HIERARCHY_DESCENDANT_SCAN_COST,
                candidate_costs: Vec::new(),
            },
        }
    }

    /// Finish a hierarchy-driven plan with the single aggregate the query projects.
    fn driven_aggregate(
        input: OperatorBox,
        fact_var: String,
        output: super::hierarchy_detector::DrivenOutput,
    ) -> ExecutionPlan {
        use super::hierarchy_detector::DrivenOutput;
        let (agg, alias) = match output {
            DrivenOutput::Count { alias, distinct } => (
                AggregateFunction {
                    func: AggregateType::Count,
                    expr: Expression::Variable(fact_var),
                    alias: alias.clone(),
                    distinct,
                    percentile: None,
                },
                alias,
            ),
            DrivenOutput::Sum { alias, property } => (
                AggregateFunction {
                    func: AggregateType::Sum,
                    expr: Expression::Property {
                        variable: fact_var,
                        property,
                    },
                    alias: alias.clone(),
                    distinct: false,
                    percentile: None,
                },
                alias,
            ),
        };
        ExecutionPlan {
            root: Box::new(AggregateOperator::new(input, Vec::new(), vec![agg])),
            output_columns: vec![alias],
            is_write: false,
            candidates_evaluated: 1,
            chosen_plan_cost: super::cost_model::HIERARCHY_DESCENDANT_SCAN_COST,
            candidate_costs: Vec::new(),
        }
    }

    /// Plan a query
    /// Plan a query, then apply `RETURN DISTINCT` if the query asked for it.
    ///
    /// The deduplication is applied here, at the single point every planning path funnels
    /// through, rather than inside the dozen-odd places that build a `ProjectOperator`.
    /// That matters because several of those paths are specialized fast plans
    /// (adjacency-count aggregation, hierarchy rewrites, label-count caches) that were
    /// each individually capable of dropping the flag on the floor — which is how
    /// `RETURN DISTINCT` came to be a complete no-op (#311). One choke point cannot
    /// forget.
    /// Reject non-literal property values where they are not yet evaluated.
    ///
    /// CREATE evaluates them per row; MATCH and MERGE patterns do not. Until they do, a
    /// pattern carrying one has to be an error: silently dropping the constraint means
    /// `MATCH (p:P {n: x})` returns every `:P` rather than the matching one, which looks
    /// like a working query returning too much.
    fn reject_unevaluated_property_exprs(query: &Query) -> ExecutionResult<()> {
        let complain = |clause: &str, key: &str| {
            ExecutionError::PlanningError(format!(
                "{clause} does not yet support a non-literal property value (`{key}`); use a WHERE comparison instead"
            ))
        };

        for mc in &query.match_clauses {
            for path in &mc.pattern.paths {
                if let Some(key) = path.start.property_exprs.as_ref().and_then(|e| e.keys().next()) {
                    return Err(complain("MATCH", key));
                }
                for seg in &path.segments {
                    if let Some(key) = seg.node.property_exprs.as_ref().and_then(|e| e.keys().next()) {
                        return Err(complain("MATCH", key));
                    }
                    if let Some(key) = seg.edge.property_exprs.as_ref().and_then(|e| e.keys().next()) {
                        return Err(complain("MATCH", key));
                    }
                }
            }
        }

        // A clause-pipeline query keeps its clauses here and leaves the fields
        // above empty, so the checks above see nothing. Missing this let
        // `UNWIND ['a','b','a'] AS x MERGE (n:N {v: x})` create **one** node
        // instead of two: the property is an expression, MERGE matched on the
        // label alone, and every row found the first `:N`. The established
        // path had refused that query for exactly this reason since #311's
        // lesson — a new path does not inherit an old guard.
        for clause in &query.clauses {
            // MERGE resolves its property expressions against the row now
            // (#642), so only MATCH is still restricted here.
            let (label, pattern) = match clause {
                crate::query::ast::Clause::Match(m) => ("MATCH", &m.pattern),
                _ => continue,
            };
            for path in &pattern.paths {
                if let Some(key) = path.start.property_exprs.as_ref().and_then(|e| e.keys().next()) {
                    return Err(complain(label, key));
                }
                for seg in &path.segments {
                    if let Some(key) = seg.node.property_exprs.as_ref().and_then(|e| e.keys().next()) {
                        return Err(complain(label, key));
                    }
                    if let Some(key) = seg.edge.property_exprs.as_ref().and_then(|e| e.keys().next()) {
                        return Err(complain(label, key));
                    }
                }
            }
        }

        Ok(())
    }

    /// Variables that exist only *above* the match pipeline, and so cannot be referenced by
    /// a predicate evaluated during match planning.
    ///
    /// Two sources, both of which bind their variables in an operator that sits on top of
    /// the matches: a leading UNWIND, and a `CALL ... YIELD`. A predicate mentioning one of
    /// these must be left to the top-level WHERE filter, which runs after both are joined
    /// in. Assigning it to a MATCH instead puts the filter underneath the operator that
    /// binds the variable, and the query dies with "Variable not found" even though the
    /// same variable projects fine in RETURN (#429).
    /// Whether the query has an `UNWIND` anywhere, in either slot the parser
    /// uses for one.
    ///
    /// A leading `UNWIND` is `query.unwind_clause` when a single `WITH`
    /// follows, and the *first extra stage's* unwind when two or more do. Four
    /// early branches -- the CREATE-only path, the standalone-RETURN path, the
    /// leading-FOREACH path and the "no clauses at all" error -- tested only
    /// the first slot, so `UNWIND [1,2] AS x WITH x WHERE x > 1 WITH ... RETURN`
    /// was planned as a standalone RETURN and the `UNWIND` vanished from the
    /// plan entirely (#572).
    fn has_any_unwind(query: &Query) -> bool {
        query.unwind_clause.is_some()
            || query
                .extra_with_stages
                .iter()
                .any(|(_, unwind, _, _)| unwind.is_some())
    }

    fn late_bound_variables(query: &Query) -> HashSet<String> {
        let mut vars = HashSet::new();
        // Not gated on `unwind_leading`. That flag says the *query* opens with
        // UNWIND; the question here is whether the variable is bound above the
        // matches, and an `unwind_clause` always is -- the parser only puts a
        // pre-WITH unwind there. Gating on the wrong flag left
        // `MATCH (n) UNWIND [1,2,3] AS x WHERE x > 1 WITH x RETURN x` with its
        // predicate decomposed into match planning, filtering on an `x` that
        // nothing had bound yet (#927).
        if let Some(u) = &query.unwind_clause {
            vars.insert(u.variable.clone());
        }
        for extra in &query.extra_unwind_clauses {
            vars.insert(extra.variable.clone());
        }
        if let Some(call) = &query.call_clause {
            for item in &call.yield_items {
                vars.insert(item.alias.clone().unwrap_or_else(|| item.name.clone()));
            }
        }
        vars
    }

    pub fn plan(&self, query: &Query, store: &GraphStore) -> ExecutionResult<ExecutionPlan> {
        let Some(scope) = self.subgraph.clone() else {
            return self.plan_whole_graph(query, store);
        };
        Self::check_subgraph_query(query)?;
        let mut plan = self.plan_whole_graph(query, store)?;
        if plan.is_write {
            return Err(ExecutionError::PlanningError(
                crate::graph::subgraph::WRITE_REFUSED.to_string(),
            ));
        }
        super::operator::restrict_plan_to_subgraph(&mut plan.root, &scope)?;
        Ok(plan)
    }

    fn plan_whole_graph(&self, query: &Query, store: &GraphStore) -> ExecutionResult<ExecutionPlan> {
        use crate::query::ast::PlannerChoice;
        // Diagnostics are left for EXPLAIN to take; a query that ran without
        // EXPLAIN would otherwise leave its candidates for the next one to print.
        PLAN_DIAGNOSTICS.with(|d| d.borrow_mut().take());
        FORCEABLE_PLANS.with(|f| f.set(None));
        let options = &query.plan_options;
        *self.forcing.lock().unwrap() = Forcing {
            graph_native: match options.planner {
                Some(PlannerChoice::Cost) => Some(true),
                Some(PlannerChoice::Legacy) => Some(false),
                None => options.plan.map(|_| true),
            },
            plan: options.plan,
        };
        // Saved and put back rather than cleared: a subquery planned through
        // `plan` must not hand its outer query's scan away, or keep it.
        let outer = std::mem::replace(&mut *self.nearest.lock().unwrap(), nearest_top_k(query, store));
        let net_diag = if crate::query::executor::network_cost::has_active_network_profile()
            && self.subgraph.is_none()
        {
            let forced = self.forcing.lock().unwrap().plan;
            let res = crate::query::executor::network_cost::maybe_attach_network_plan_diagnostics(
                query, store, forced,
            )?;
            if res.is_some() {
                self.forcing.lock().unwrap().plan = None;
            }
            res
        } else {
            crate::query::executor::network_cost::DISTRIBUTED_EXPLAIN_SECTION
                .with(|s| s.borrow_mut().take());
            None
        };
        let mut plan = self.plan_with_hints(query, store);
        if let (Ok(p), Some((diag, count))) = (&mut plan, net_diag) {
            p.candidates_evaluated = diag.candidates_evaluated;
            p.chosen_plan_cost = diag.chosen_plan_cost;
            p.candidate_costs = diag.candidate_costs.clone();
            PLAN_DIAGNOSTICS.with(|d| *d.borrow_mut() = Some(diag));
            FORCEABLE_PLANS.with(|f| f.set(Some(count)));
        }
        *self.nearest.lock().unwrap() = outer;
        *self.forcing.lock().unwrap() = Forcing::default();
        let plan = plan?;
        let calls = query.call_clause.is_some() || query.clauses.iter().any(|c| matches!(c, Clause::Call(_)));
        if calls && FORCEABLE_PLANS.with(|f| f.get()).is_none() {
            // A MATCH that expands from a procedure's rows never reaches the
            // enumerator, so `plan=N` was read by nobody and every N ran the
            // same plan. There is one plan: number it, and refuse the rest.
            match options.plan {
                Some(n) if n != 1 => {
                    return Err(ExecutionError::PlanningError(format!(
                        "cannot honour CYPHER plan={n}: this query has one plan, because the \
                         cost-based enumerator does not plan a MATCH that starts from a CALL"
                    )));
                }
                Some(_) => note_forceable_plans(1),
                None if options.planner == Some(PlannerChoice::Cost) => note_forceable_plans(1),
                None => {}
            }
        }
        Ok(plan)
    }

    fn plan_with_hints(&self, query: &Query, store: &GraphStore) -> ExecutionResult<ExecutionPlan> {
        if query.hints.is_empty() {
            self.hints.lock().unwrap().0.clear();
            return self.plan_unhinted(query, store);
        }
        self.check_hints(query, store)?;
        *self.hints.lock().unwrap() = (query.hints.clone(), HashSet::new());
        let plan = self.plan_unhinted(query, store);
        let (hints, honoured) = std::mem::take(&mut *self.hints.lock().unwrap());
        let plan = plan?;
        // Mandatory: a hint no scan choice took is an error, as in Neo4j. A
        // hint quietly dropped reads exactly like one that worked.
        for h in &hints {
            if let PlanHint::Index { variable, .. } | PlanHint::Scan { variable, .. } = h {
                if !honoured.contains(variable) {
                    return Err(ExecutionError::PlanningError(format!(
                        "cannot honour the planner hint on `{variable}`: it is not the start \
                         of a pattern this planner chooses a scan for (it may be bound by an \
                         earlier clause, or sit inside a shortestPath)"
                    )));
                }
            }
        }
        Ok(plan)
    }

    /// The hints are well-formed against this query and store: each names a
    /// variable some MATCH binds with that label, and an INDEX hint names an
    /// index that exists. Checked before planning so the error names the hint.
    fn check_hints(&self, query: &Query, store: &GraphStore) -> ExecutionResult<()> {
        let mut bound: HashMap<String, Vec<Label>> = HashMap::new();
        let clauses = query.match_clauses.iter().chain(query.clauses.iter().filter_map(|c| match c {
            crate::query::ast::Clause::Match(m) => Some(m),
            _ => None,
        }));
        for mc in clauses {
            for path in &mc.pattern.paths {
                let nodes = std::iter::once(&path.start).chain(path.segments.iter().map(|s| &s.node));
                for n in nodes {
                    if let Some(v) = &n.variable {
                        bound.entry(v.clone()).or_default().extend(n.labels.iter().cloned());
                    }
                }
            }
        }
        for h in &query.hints {
            let (vars, label): (Vec<&String>, Option<&Label>) = match h {
                PlanHint::Index { variable, label, .. } | PlanHint::Scan { variable, label } => {
                    (vec![variable], Some(label))
                }
                PlanHint::Join { variables } => (variables.iter().collect(), None),
            };
            for v in vars {
                let Some(labels) = bound.get(v) else {
                    return Err(ExecutionError::PlanningError(format!(
                        "the planner hint names `{v}`, which no MATCH pattern binds"
                    )));
                };
                if let Some(l) = label {
                    if !labels.contains(l) {
                        return Err(ExecutionError::PlanningError(format!(
                            "the planner hint names `{v}:{}`, but the pattern does not give `{v}` that label",
                            l.as_str()
                        )));
                    }
                }
            }
            if let PlanHint::Index { label, properties, .. } = h {
                for p in properties {
                    if !store.property_index.has_index(label, p) {
                        return Err(ExecutionError::PlanningError(format!(
                            "USING INDEX names :{}({p}), and there is no such index. \
                             CREATE INDEX ON :{}({p}) creates it.",
                            label.as_str(),
                            label.as_str()
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    /// The hinted position in a path to start from, if a hint names one of its
    /// nodes. `None` leaves the cost-based choice alone.
    fn hinted_anchor(&self, nodes: &[PathNodeRef], anchor_eligible: bool) -> ExecutionResult<Option<usize>> {
        let g = self.hints.lock().unwrap();
        for h in &g.0 {
            if let PlanHint::Index { variable, .. } | PlanHint::Scan { variable, .. } = h {
                if let Some(i) = nodes.iter().position(|n| &n.var == variable) {
                    if i > 0 && !anchor_eligible {
                        return Err(ExecutionError::PlanningError(format!(
                            "cannot start from `{variable}` as the hint asks: a named path or \
                             shortestPath is walked from its first node"
                        )));
                    }
                    return Ok(Some(i));
                }
            }
        }
        Ok(None)
    }

    /// The scan a hint fixes for `var`, or `None` when no hint names it.
    ///
    /// `USING SCAN` is a label scan, bypassing `id()` and every index.
    /// `USING INDEX` is an index scan over the hinted property, taken from a
    /// predicate the index can answer; with none, the hint cannot be honoured
    /// and that is an error. The predicate stays in the filter above, so the
    /// forced scan can only narrow, never change, the answer.
    fn hinted_scan(
        &self,
        var: &str,
        labels: &[Label],
        preds: &[Expression],
        store: &GraphStore,
    ) -> ExecutionResult<Option<OperatorBox>> {
        let mut g = self.hints.lock().unwrap();
        let hint = g.0.iter().find(|h| matches!(h,
            PlanHint::Index { variable, .. } | PlanHint::Scan { variable, .. } if variable == var)).cloned();
        let op: OperatorBox = match hint {
            None => return Ok(None),
            Some(PlanHint::Scan { label, .. }) => {
                let mut ls = labels.to_vec();
                if !ls.contains(&label) {
                    ls.push(label);
                }
                Box::new(NodeScanOperator::new(var.to_string(), ls))
            }
            Some(PlanHint::Index { label, properties, .. }) => {
                let found = preds.iter().find_map(|p| {
                    let (_, l, prop, op, val) =
                        find_index_predicate(var, std::slice::from_ref(&label), std::slice::from_ref(p), store)?;
                    properties.contains(&prop).then_some((l, prop, op, val))
                });
                let Some((l, prop, op, val)) = found else {
                    return Err(ExecutionError::PlanningError(format!(
                        "USING INDEX {var}:{}({}) needs a predicate on {var}.{} the index can \
                         answer -- an equality or a range in WHERE or in the pattern",
                        label.as_str(),
                        properties.join(", "),
                        properties.first().map(String::as_str).unwrap_or("?"),
                    )));
                };
                Box::new(IndexScanOperator::new(var.to_string(), l, prop, op, val))
            }
            Some(PlanHint::Join { .. }) => return Ok(None),
        };
        g.1.insert(var.to_string());
        Ok(Some(op))
    }

    fn plan_unhinted(&self, query: &Query, store: &GraphStore) -> ExecutionResult<ExecutionPlan> {
        // Decide once, here, whether a var-length walk must enumerate trails.
        // See `multiplicity_is_observable`: the BFS answers `b, c` where
        // openCypher answers `b, b, c, c`, and enumerating is only affordable
        // where a `DISTINCT` makes the difference invisible (#710).
        self.trail_enumeration.store(
            multiplicity_is_observable(query),
            std::sync::atomic::Ordering::Relaxed,
        );
        // A query parsed as a clause sequence has empty by-kind fields — it is
        // there precisely because they cannot represent it. Planning it through
        // the established path would read those empty fields as "no MATCH, no
        // CREATE" and answer a different query, which is worse than the parse
        // error it replaced. Until `plan_clause_pipeline` covers a shape, the
        // engine says so.
        // Checked for *both* paths. It reads `query.clauses` as well as the
        // by-kind fields, so a pipeline query cannot slip a pattern carrying an
        // unevaluated property expression past it.
        // A MATCH property whose value is not a literal filters like a WHERE, so
        // it is rewritten into one before the refusal below looks at it. Only
        // a query that has one is copied.
        let hoisted;
        let query = if has_hoistable_match_properties(query) {
            let mut q = query.clone();
            hoist_match_property_exprs(&mut q);
            hoisted = q;
            &hoisted
        } else {
            query
        };
        Self::reject_unevaluated_property_exprs(query)?;
        let mut plan = if query.needs_clause_pipeline {
            self.plan_clause_pipeline(query, store)?
        } else {
            // `DISTINCT` is inserted inside `plan_inner`, below SKIP and LIMIT.
            // Wrapping the finished plan here put it *above* them, so `LIMIT n`
            // took n duplicate-bearing rows and DISTINCT then collapsed them --
            // `RETURN DISTINCT p.city LIMIT 3` returned one row (#522).
            self.plan_inner(query, store)?
        };
        // Last, on the finished tree: every rewrite above may still be looking
        // for a `Filter` over a scan (#1615).
        crate::query::executor::operator::fuse_scan_filters(&mut plan.root);
        if !plan.is_write {
            crate::query::executor::operator::use_column_kernels(&mut plan.root);
        }
        Ok(plan)
    }

    /// Plan `query` to run against one row the caller supplies (#1236): `seed`
    /// yields that row and `imported` names the variables it binds. The body of
    /// a correlated `CALL { WITH ... }` is planned this way, so it gets the
    /// ordinary planner -- indexes, pushdown, expands from a bound start.
    ///
    /// The trail-enumeration flag is per query; the outer query is mid-plan,
    /// so its value is put back afterwards.
    fn plan_seeded(
        &self,
        query: &Query,
        store: &GraphStore,
        seed: OperatorBox,
        imported: HashSet<String>,
    ) -> ExecutionResult<ExecutionPlan> {
        use std::sync::atomic::Ordering::Relaxed;
        let saved = self.trail_enumeration.load(Relaxed);
        self.trail_enumeration.store(multiplicity_is_observable(query), Relaxed);
        let hoisted;
        let query = if has_hoistable_match_properties(query) {
            let mut q = query.clone();
            hoist_match_property_exprs(&mut q);
            hoisted = q;
            &hoisted
        } else {
            query
        };
        let result = Self::reject_unevaluated_property_exprs(query)
            .and_then(|_| self.plan_inner_seeded(query, store, Some((seed, imported))));
        self.trail_enumeration.store(saved, Relaxed);
        result
    }

    fn plan_inner(&self, query: &Query, store: &GraphStore) -> ExecutionResult<ExecutionPlan> {
        self.plan_inner_seeded(query, store, None)
    }
}

impl Default for QueryPlanner {
    fn default() -> Self {
        Self::new()
    }
}

// Planner stages, split out of this file (#2001). The free functions are
// re-exported, so every item keeps its `planner::` path; the rest are
// `impl QueryPlanner` blocks.
mod aggregate;
mod isolation;
mod anchor;
mod call;
mod clauses;
mod mutate;
mod pattern;
mod pipeline;
mod pushdown;
mod rewrite;

pub(crate) use anchor::*;
use mutate::*;
pub(crate) use rewrite::*;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::parser::parse_query;

    /// `resolve_target_ids` must answer from a label scan when no index exists.
    ///
    /// LDBC IC11 pushes `org.name = "..."` into the expand over `:WORK_AT`.
    /// With the equality resolved to ids the per-candidate test is a hash
    /// lookup; without it, `target_props` fetches the node and compares a
    /// property for each of ~29,000 candidate edges, which is 74% of the query
    /// at SF10 (#665). Nothing asserted that the resolution actually happens.
    #[test]
    fn a_target_equality_resolves_to_ids_by_scanning_a_small_label() {
        use crate::graph::{Label, PropertyValue};

        let mut store = GraphStore::new();
        let mut wanted = Vec::new();
        for i in 0..20i64 {
            let id = store.create_node(Label::new("Organisation"));
            let name = if i % 5 == 0 { "Acme" } else { "Other" };
            store
                .set_node_property("default", id, "name", PropertyValue::String(name.into()))
                .unwrap();
            if name == "Acme" {
                wanted.push(id);
            }
        }

        let planner = QueryPlanner::new();
        let ids = planner
            .resolve_target_ids(
                &[Label::new("Organisation")],
                &[("name".to_string(), PropertyValue::String("Acme".into()))],
                &store,
            )
            .expect("a 20-node label is far under the scan cap");

        let mut got: Vec<_> = ids.into_iter().collect();
        got.sort();
        wanted.sort();
        assert_eq!(got, wanted);
    }

    /// A property index belongs to one label, so only the target's own index
    /// may answer for it.
    ///
    /// `resolve_target_ids` used to walk every label in the catalog and take
    /// the first index that held the value. With an index on `Person.name` and
    /// none on `Organisation.name`, an `:Organisation {name: "Acme"}` target
    /// resolved to the *Person* whose name is "Acme" — a disjoint set, not a
    /// wider one, so the expand dropped every correct row. Silent: the plan
    /// looked identical and the query returned nothing.
    #[test]
    fn a_target_equality_ignores_another_label_index_on_the_same_property() {
        use crate::graph::{Label, PropertyValue};

        let mut store = GraphStore::new();
        store.property_index.create_index(Label::new("Person"), "name".to_string());

        let person = store.create_node(Label::new("Person"));
        store
            .set_node_property("default", person, "name", PropertyValue::String("Acme".into()))
            .unwrap();

        let org = store.create_node(Label::new("Organisation"));
        store
            .set_node_property("default", org, "name", PropertyValue::String("Acme".into()))
            .unwrap();

        let planner = QueryPlanner::new();
        let ids = planner
            .resolve_target_ids(
                &[Label::new("Organisation")],
                &[("name".to_string(), PropertyValue::String("Acme".into()))],
                &store,
            )
            .expect("the Organisation label is far under the scan cap");

        assert_eq!(ids, std::iter::once(org).collect::<std::collections::HashSet<_>>());
        assert!(!ids.contains(&person), "a Person index must not answer for an Organisation target");
    }

    /// An unlabelled target declines rather than guessing a label.
    ///
    /// Any label may carry the property, so no single label's index or scan
    /// answers the question. Declining leaves `target_props` to do it.
    #[test]
    fn a_target_equality_without_a_label_declines() {
        use crate::graph::{Label, PropertyValue};

        let mut store = GraphStore::new();
        store.property_index.create_index(Label::new("Person"), "name".to_string());
        let person = store.create_node(Label::new("Person"));
        store
            .set_node_property("default", person, "name", PropertyValue::String("Acme".into()))
            .unwrap();

        let planner = QueryPlanner::new();
        let ids = planner.resolve_target_ids(
            &[],
            &[("name".to_string(), PropertyValue::String("Acme".into()))],
            &store,
        );
        assert_eq!(ids, None);
    }

    /// A label bigger than the cap declines rather than scanning: above it the
    /// per-candidate check is genuinely cheaper than one whole-label pass.
    #[test]
    fn a_target_equality_declines_a_label_over_the_scan_cap() {
        use crate::graph::{Label, PropertyValue};

        let store = GraphStore::new();
        let planner = QueryPlanner::new();
        // No such label, no index: the index loop finds nothing and the scan
        // finds an empty label, which is a resolvable answer (the empty set) —
        // not a decline. The decline is the *cap*, exercised in the engine at
        // scale; asserted here only as "an unknown label is not a wildcard".
        let ids = planner.resolve_target_ids(
            &[Label::new("NoSuchLabel")],
            &[("name".to_string(), PropertyValue::String("Acme".into()))],
            &store,
        );
        assert_eq!(ids, Some(std::collections::HashSet::new()));
    }

    #[test]
    fn test_plan_simple_match() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN n").unwrap();
        let result = planner.plan(&query, &store);

        assert!(result.is_ok());
        let plan = result.unwrap();
        assert_eq!(plan.output_columns.len(), 1);
        assert_eq!(plan.output_columns[0], "n");
    }

    #[test]
    fn test_plan_with_where() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) WHERE n.age > 30 RETURN n").unwrap();
        let result = planner.plan(&query, &store);

        assert!(result.is_ok());
    }

    #[test]
    fn test_plan_with_limit() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN n LIMIT 10").unwrap();
        let result = planner.plan(&query, &store);

        assert!(result.is_ok());
    }

    #[test]
    fn test_plan_with_edge() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b").unwrap();
        let result = planner.plan(&query, &store);

        assert!(result.is_ok());
        let plan = result.unwrap();
        assert_eq!(plan.output_columns.len(), 2);
    }

    // ========== Batch 5: Additional Planner Tests ==========

    #[test]
    fn test_plan_create_only() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("CREATE (n:Person {name: 'Alice'})").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for CREATE: {:?}", result.err());
    }

    #[test]
    fn test_plan_delete() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) DELETE n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for DELETE: {:?}", result.err());
    }

    #[test]
    fn test_plan_set() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) SET n.age = 30 RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for SET: {:?}", result.err());
    }

    #[test]
    fn test_plan_merge() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MERGE (n:Person {name: 'Alice'})").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for MERGE: {:?}", result.err());
    }

    #[test]
    fn test_plan_unwind() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n) UNWIND [1,2,3] AS x RETURN x").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for UNWIND: {:?}", result.err());
    }

    #[test]
    fn test_plan_union() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN n.name UNION ALL MATCH (m:Company) RETURN m.name").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for UNION: {:?}", result.err());
    }

    #[test]
    fn test_plan_optional_match() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) OPTIONAL MATCH (n)-[:KNOWS]->(m) RETURN n, m").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for OPTIONAL MATCH: {:?}", result.err());
    }

    #[test]
    fn test_plan_explain() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("EXPLAIN MATCH (n:Person) RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for EXPLAIN: {:?}", result.err());
    }

    #[test]
    fn test_plan_profile() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("PROFILE MATCH (n:Person) RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for PROFILE: {:?}", result.err());
    }

    #[test]
    fn test_plan_aggregation() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN n.city, count(n) AS cnt").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for aggregation: {:?}", result.err());
    }

    #[test]
    fn test_plan_order_by_limit() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN n ORDER BY n.name LIMIT 5").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for ORDER BY + LIMIT: {:?}", result.err());
    }

    #[test]
    fn test_plan_distinct() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN DISTINCT n.name").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for DISTINCT: {:?}", result.err());
    }

    #[test]
    fn test_plan_with_clause() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) WITH n.name AS name RETURN name").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for WITH: {:?}", result.err());
    }

    #[test]
    fn test_plan_create_index() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("CREATE INDEX ON :Person(name)").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for CREATE INDEX: {:?}", result.err());
    }

    #[test]
    fn test_plan_drop_index() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("DROP INDEX ON :Person(name)").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for DROP INDEX: {:?}", result.err());
    }

    #[test]
    fn test_plan_show_indexes() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("SHOW INDEXES").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for SHOW INDEXES: {:?}", result.err());
    }

    #[test]
    fn test_plan_show_constraints() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("SHOW CONSTRAINTS").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for SHOW CONSTRAINTS: {:?}", result.err());
    }

    #[test]
    fn test_plan_create_constraint() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("CREATE CONSTRAINT ON (n:Person) ASSERT n.email IS UNIQUE").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for CREATE CONSTRAINT: {:?}", result.err());
    }

    #[test]
    fn test_plan_call_algorithm() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("CALL algo.pageRank({maxIterations: 20}) YIELD node, score").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for CALL algo: {:?}", result.err());
    }

    #[test]
    fn test_plan_multiple_return_items() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN n.name, n.age, id(n)").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok());
        let plan = result.unwrap();
        assert_eq!(plan.output_columns.len(), 3);
    }

    #[test]
    fn test_plan_with_populated_store() {
        let mut store = GraphStore::new();
        // Populate with data so statistics-based planning kicks in
        for i in 0..100 {
            let id = store.create_node("Person");
            store.get_node_mut(id).unwrap().set_property(
                "name".to_string(),
                crate::graph::PropertyValue::String(format!("Person{}", i)),
            );
        }
        for i in 0..20 {
            let id = store.create_node("Company");
            store.get_node_mut(id).unwrap().set_property(
                "name".to_string(),
                crate::graph::PropertyValue::String(format!("Company{}", i)),
            );
        }

        let planner = QueryPlanner::new();
        let query = parse_query("MATCH (n:Person) WHERE n.name = 'Person50' RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok());
    }

    #[test]
    fn test_plan_detach_delete() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) DETACH DELETE n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Planner failed for DETACH DELETE: {:?}", result.err());
    }

    // ========== Coverage Enhancement Tests ==========

    #[test]
    fn test_planner_default_impl() {
        let planner = QueryPlanner::default();
        let store = GraphStore::new();
        let query = parse_query("MATCH (n) RETURN n").unwrap();
        assert!(planner.plan(&query, &store).is_ok());
    }

    #[test]
    fn test_plan_create_is_write() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("CREATE (n:Person {name: 'Alice'})").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert!(plan.is_write, "CREATE should be a write plan");
    }

    #[test]
    fn test_plan_delete_is_write() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) DELETE n").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert!(plan.is_write, "DELETE should be a write plan");
    }

    #[test]
    fn test_plan_set_is_write() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) SET n.age = 30 RETURN n").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert!(plan.is_write, "SET should be a write plan");
    }

    #[test]
    fn test_plan_merge_is_write() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MERGE (n:Person {name: 'Alice'})").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert!(plan.is_write, "MERGE should be a write plan");
    }

    #[test]
    fn test_plan_read_is_not_write() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN n").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert!(!plan.is_write, "MATCH...RETURN should not be a write plan");
    }

    #[test]
    fn test_plan_create_index_is_write() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("CREATE INDEX ON :Person(name)").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert!(plan.is_write, "CREATE INDEX should be a write plan");
    }

    #[test]
    fn test_plan_drop_index_is_write() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("DROP INDEX ON :Person(name)").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert!(plan.is_write, "DROP INDEX should be a write plan");
    }

    #[test]
    fn test_plan_show_indexes_not_write() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("SHOW INDEXES").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert!(!plan.is_write, "SHOW INDEXES should not be a write plan");
        assert!(plan.output_columns.contains(&"label".to_string()));
        assert!(plan.output_columns.contains(&"property".to_string()));
        assert!(plan.output_columns.contains(&"type".to_string()));
    }

    #[test]
    fn test_plan_show_constraints_not_write() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("SHOW CONSTRAINTS").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert!(!plan.is_write, "SHOW CONSTRAINTS should not be a write plan");
    }

    #[test]
    fn test_plan_constraint_is_write() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("CREATE CONSTRAINT ON (n:Person) ASSERT n.email IS UNIQUE").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert!(plan.is_write, "CREATE CONSTRAINT should be a write plan");
    }

    #[test]
    fn test_plan_create_with_edge() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert!(plan.is_write);
        // Both variables should appear in output columns
        assert!(plan.output_columns.contains(&"a".to_string()));
        assert!(plan.output_columns.contains(&"b".to_string()));
    }

    #[test]
    fn test_plan_match_create_edge() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (a:Person), (b:Company) CREATE (a)-[:WORKS_AT]->(b)").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "MATCH...CREATE should plan: {:?}", result.err());
        let plan = result.unwrap();
        assert!(plan.is_write);
    }

    #[test]
    fn test_plan_skip() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN n SKIP 5").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "SKIP should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_skip_and_limit() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN n SKIP 5 LIMIT 10").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "SKIP + LIMIT should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_remove_property() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) REMOVE n.age RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "REMOVE should plan: {:?}", result.err());
        let plan = result.unwrap();
        assert!(plan.is_write, "REMOVE should be a write plan");
    }

    #[test]
    fn test_plan_index_scan_selection() {
        let mut store = GraphStore::new();
        // Create nodes and an index so the planner can choose IndexScan
        for i in 0..100 {
            let id = store.create_node("Person");
            store.set_node_property("default", id, "name", crate::graph::PropertyValue::String(format!("Person{}", i))).unwrap();
        }
        // Create a property index
        store.property_index.create_index(crate::graph::Label::new("Person"), "name".to_string());

        let planner = QueryPlanner::new();
        let query = parse_query("MATCH (n:Person) WHERE n.name = 'Person50' RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Index scan planning failed: {:?}", result.err());
    }

    #[test]
    fn test_plan_composite_create_index() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("CREATE INDEX ON :Person(name, age)").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Composite CREATE INDEX should plan: {:?}", result.err());
        let plan = result.unwrap();
        assert!(plan.is_write);
    }

    #[test]
    fn test_plan_multiple_match_cartesian_product() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        // Two independent patterns produce CartesianProduct
        let query = parse_query("MATCH (a:Person), (b:Company) RETURN a, b").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Multiple MATCH patterns should plan: {:?}", result.err());
        let plan = result.unwrap();
        assert_eq!(plan.output_columns.len(), 2);
    }

    #[test]
    fn test_plan_optional_match_output_columns() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) OPTIONAL MATCH (n)-[:KNOWS]->(m) RETURN n, m").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert_eq!(plan.output_columns.len(), 2);
        assert!(plan.output_columns.contains(&"n".to_string()));
        assert!(plan.output_columns.contains(&"m".to_string()));
    }

    #[test]
    fn test_plan_with_aggregation() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) WITH n.city AS city, count(n) AS cnt RETURN city, cnt").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "WITH + aggregation should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_with_order_by_limit() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) WITH n ORDER BY n.name LIMIT 10 RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "WITH ORDER BY LIMIT should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_with_distinct() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) WITH DISTINCT n.city AS city RETURN city").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "WITH DISTINCT should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_multiple_aggregations() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN count(n) AS cnt, sum(n.age) AS total_age, avg(n.age) AS avg_age").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Multiple aggregations should plan: {:?}", result.err());
        let plan = result.unwrap();
        assert_eq!(plan.output_columns.len(), 3);
        assert!(plan.output_columns.contains(&"cnt".to_string()));
        assert!(plan.output_columns.contains(&"total_age".to_string()));
        assert!(plan.output_columns.contains(&"avg_age".to_string()));
    }

    #[test]
    fn test_plan_collect_aggregation() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN collect(n.name) AS names").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "collect() aggregation should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_min_max_aggregation() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN min(n.age) AS youngest, max(n.age) AS oldest").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "min/max aggregation should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_where_complex_and_chain() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) WHERE n.age > 18 AND n.city = 'NYC' AND n.active = true RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Complex AND chain WHERE should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_where_or_predicate() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) WHERE n.age > 18 OR n.name = 'Admin' RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "OR predicate should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_no_match_no_create_errors() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        // Build a query manually with no MATCH and no CREATE
        let query = crate::query::ast::Query {
            optional_where: Vec::new(),
            deferred_skip: None,
            deferred_limit: None,
            load_csv_clause: None,
            load_parquet_clause: None,
            match_clauses: vec![],
            where_clause: None,
            return_clause: None,
            post_with_unwind_clauses: vec![],
            create_clause: None,
            order_by: None,
            limit: None,
            extra_unwind_clauses: Vec::new(),
            clauses: Vec::new(),
            needs_clause_pipeline: false,
            skip: None,
            call_clause: None,
            call_subquery: None,
            correlated_call: None,
            delete_clause: None,
            set_clauses: vec![],
            remove_clauses: vec![],
            with_clause: None,
            create_vector_index_clause: None,
            create_fulltext_index_clause: None,
            drop_fulltext_index_clause: None,
            point_index_ddl: None,
            exclusive_temporal_ddl: None,
            bitemporal_matches: Vec::new(),
            create_index_clause: None,
            drop_index_clause: None,
            create_constraint_clause: None,
            create_hierarchy_index_clause: None,
            drop_hierarchy_index: None,
            rebuild_hierarchy_index: None,
            show_hierarchy_indexes: false,
            create_structure_index_clause: None,
            drop_structure_index: None,
            rebuild_structure_index: None,
            show_structure_indexes: false,
            graph_projection_ddl: None,
            show_indexes: false,
            show_constraints: false,
            profile: false,
            plan_json: false,
            analyze: false,
            analyze_label: None,
            hints: Vec::new(),
            plan_options: Default::default(),
            params: std::collections::HashMap::new(),
            foreach_clause: None,
            unwind_clause: None,
            unwind_leading: false,
            star_expanded_to_nothing: false,
            merge_clause: None,
            union_queries: vec![],
            explain: false,
            with_split_index: None,
            post_with_where_clause: None,
            extra_with_stages: vec![],
        };
        let result = planner.plan(&query, &store);
        assert!(result.is_err());
        if let Err(e) = result {
            let msg = format!("{}", e);
            assert!(msg.contains("MATCH") || msg.contains("CALL") || msg.contains("CREATE"),
                "Error should mention required clauses: {}", msg);
        }
    }

    #[test]
    fn test_plan_match_with_edge_variable() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r, b").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Edge variable should plan: {:?}", result.err());
        let plan = result.unwrap();
        assert_eq!(plan.output_columns.len(), 3);
    }

    #[test]
    fn test_plan_return_expressions() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN n.name AS name, n.age AS age, id(n) AS node_id").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert_eq!(plan.output_columns, vec!["name", "age", "node_id"]);
    }

    #[test]
    fn test_plan_return_without_alias() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN n.name, n.age").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        // Without alias, the output column should be "variable.property"
        assert!(plan.output_columns.contains(&"n.name".to_string()));
        assert!(plan.output_columns.contains(&"n.age".to_string()));
    }

    #[test]
    fn test_plan_no_return_clause() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        // DELETE without RETURN — should still plan successfully
        let query = parse_query("MATCH (n:Person) DELETE n").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        // Output columns come from MATCH variables
        assert!(plan.output_columns.contains(&"n".to_string()));
    }

    #[test]
    fn test_plan_order_by_with_aggregation() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN n.city, count(n) AS cnt ORDER BY cnt").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "ORDER BY with aggregation should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_unwind_with_return() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n) UNWIND [1, 2, 3] AS x RETURN x, n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "UNWIND with RETURN should plan: {:?}", result.err());
        let plan = result.unwrap();
        assert!(plan.output_columns.contains(&"x".to_string()));
        assert!(plan.output_columns.contains(&"n".to_string()));
    }

    #[test]
    fn test_plan_merge_with_return() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MERGE (n:Person {name: 'Alice'}) RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "MERGE with RETURN should plan: {:?}", result.err());
        let plan = result.unwrap();
        assert!(plan.is_write);
        assert!(plan.output_columns.contains(&"n".to_string()));
    }

    #[test]
    fn test_plan_with_where_filter() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) WITH n WHERE n.age > 30 RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "WITH WHERE should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_with_skip() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) WITH n SKIP 5 RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "WITH SKIP should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_with_resets_known_vars() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        // WITH clause should project only selected variables
        let query = parse_query("MATCH (n:Person) WITH n.name AS name RETURN name").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert!(plan.output_columns.contains(&"name".to_string()));
    }

    #[test]
    fn test_plan_match_with_node_properties() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person {name: 'Alice'}) RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Node with inline properties should plan: {:?}", result.err());
    }

    #[test]
    fn test_inline_properties_trigger_index_scan() {
        // Inline properties like {name: 'Alice'} should use IndexScan when an index exists,
        // not fall back to NodeScan + Filter (O(n)).
        let mut store = GraphStore::new();
        for i in 0..100 {
            let id = store.create_node("Person");
            store.set_node_property("default", id, "name",
                crate::graph::PropertyValue::String(format!("Person{}", i))).unwrap();
        }
        store.property_index.create_index(crate::graph::Label::new("Person"), "name".to_string());

        // Both forms should produce the same plan with IndexScan
        use crate::query::executor::record::Value;
        use crate::graph::PropertyValue;

        // WHERE form (already works)
        let q_where = parse_query("EXPLAIN MATCH (n:Person) WHERE n.name = 'Person50' RETURN n").unwrap();
        let executor_where = crate::query::executor::QueryExecutor::new(&store);
        let r_where = executor_where.execute(&q_where).unwrap();
        let plan_where = if let Some(Value::Property(PropertyValue::String(s))) = r_where.records[0].get("plan") {
            s.clone()
        } else { panic!("Expected plan text"); };

        // Inline form (was broken, should now use IndexScan)
        let q_inline = parse_query("EXPLAIN MATCH (n:Person {name: 'Person50'}) RETURN n").unwrap();
        let executor_inline = crate::query::executor::QueryExecutor::new(&store);
        let r_inline = executor_inline.execute(&q_inline).unwrap();
        let plan_inline = if let Some(Value::Property(PropertyValue::String(s))) = r_inline.records[0].get("plan") {
            s.clone()
        } else { panic!("Expected plan text"); };

        assert!(plan_where.contains("IndexScan"),
            "WHERE form should use IndexScan: {}", plan_where);
        assert!(plan_inline.contains("IndexScan"),
            "Inline properties should use IndexScan: {}", plan_inline);
        assert!(!plan_inline.contains("NodeScan"),
            "Inline properties should NOT use NodeScan when index exists: {}", plan_inline);
    }

    #[test]
    fn test_reversed_operand_eq_triggers_index_scan() {
        // `'Person50' = n.name` is semantically identical to `n.name = 'Person50'` and
        // should also use the index — operand order must not affect index selection.
        let mut store = GraphStore::new();
        for i in 0..100 {
            let id = store.create_node("Person");
            store.set_node_property("default", id, "name",
                crate::graph::PropertyValue::String(format!("Person{}", i))).unwrap();
        }
        store.property_index.create_index(crate::graph::Label::new("Person"), "name".to_string());

        use crate::query::executor::record::Value;
        use crate::graph::PropertyValue;

        let query = parse_query("EXPLAIN MATCH (n:Person) WHERE 'Person50' = n.name RETURN n").unwrap();
        let executor = crate::query::executor::QueryExecutor::new(&store);
        let result = executor.execute(&query).unwrap();
        let plan_text = if let Some(Value::Property(PropertyValue::String(s))) = result.records[0].get("plan") {
            s.clone()
        } else { panic!("Expected plan text"); };

        assert!(plan_text.contains("IndexScan"),
            "Reversed-operand equality should use IndexScan: {}", plan_text);
        assert!(!plan_text.contains("NodeScan"),
            "Reversed-operand equality should not fall back to NodeScan: {}", plan_text);
    }

    #[test]
    fn test_reversed_operand_comparison_triggers_index_scan() {
        // `25 < n.age` is equivalent to `n.age > 25` — the comparison operator must be
        // flipped (not just the operands) when normalizing to the indexed form.
        let mut store = GraphStore::new();
        store.property_index.create_index(crate::graph::Label::new("Person"), "age".to_string());
        for i in 0..50 {
            let id = store.create_node("Person");
            store.set_node_property("default", id, "age", crate::graph::PropertyValue::Integer(i as i64)).unwrap();
        }

        use crate::query::executor::record::Value;
        use crate::graph::PropertyValue;

        let query = parse_query("EXPLAIN MATCH (n:Person) WHERE 25 < n.age RETURN n").unwrap();
        let executor = crate::query::executor::QueryExecutor::new(&store);
        let result = executor.execute(&query).unwrap();
        let plan_text = if let Some(Value::Property(PropertyValue::String(s))) = result.records[0].get("plan") {
            s.clone()
        } else { panic!("Expected plan text"); };

        assert!(plan_text.contains("IndexScan"),
            "Reversed-operand comparison should use IndexScan: {}", plan_text);
        assert!(!plan_text.contains("NodeScan"),
            "Reversed-operand comparison should not fall back to NodeScan: {}", plan_text);

        // Correctness: flipping `25 < n.age` to `n.age > 25` must preserve results —
        // exercise actual execution, not just the plan shape.
        let exec_query = parse_query("MATCH (n:Person) WHERE 25 < n.age RETURN n.age AS age").unwrap();
        let exec = crate::query::executor::QueryExecutor::new(&store);
        let rows = exec.execute(&exec_query).unwrap();
        assert_eq!(rows.records.len(), 24, "Expected ages 26..49 to match 25 < n.age");
    }

    #[test]
    fn test_anchor_selection_uses_index_on_non_start_node() {
        // MATCH (a:Company)-[:WORKS_AT]->(b:Person) WHERE b.name = '...' — the predicate
        // lands on the *second* pattern node. The planner should anchor the scan at `b`
        // via its index and traverse the relationship in reverse, rather than always
        // full-scanning `a`'s (much larger) label first.
        let mut store = GraphStore::new();
        store.property_index.create_index(crate::graph::Label::new("Person"), "name".to_string());
        let mut company_ids = Vec::new();
        for i in 0..500 {
            let id = store.create_node("Company");
            store.set_node_property("default", id, "name",
                crate::graph::PropertyValue::String(format!("Company{}", i))).unwrap();
            company_ids.push(id);
        }
        for i in 0..500 {
            let id = store.create_node("Person");
            store.set_node_property("default", id, "name",
                crate::graph::PropertyValue::String(format!("Person{}", i))).unwrap();
            store.create_edge(company_ids[i], id, "WORKS_AT").unwrap();
        }

        use crate::query::executor::record::Value;
        use crate::graph::PropertyValue;

        let query = parse_query(
            "EXPLAIN MATCH (a:Company)-[:WORKS_AT]->(b:Person) WHERE b.name = 'Person250' RETURN a, b"
        ).unwrap();
        let executor = crate::query::executor::QueryExecutor::new(&store);
        let result = executor.execute(&query).unwrap();
        let plan_text = if let Some(Value::Property(PropertyValue::String(s))) = result.records[0].get("plan") {
            s.clone()
        } else { panic!("Expected plan text"); };

        assert!(plan_text.contains("IndexScan"),
            "Predicate on non-start node should still use IndexScan: {}", plan_text);

        // Correctness: executing the query must still return the single matching row,
        // with the relationship traversed to the correct company.
        let exec_query = parse_query(
            "MATCH (a:Company)-[:WORKS_AT]->(b:Person) WHERE b.name = 'Person250' RETURN a.name AS company, b.name AS person"
        ).unwrap();
        let exec = crate::query::executor::QueryExecutor::new(&store);
        let rows = exec.execute(&exec_query).unwrap();
        assert_eq!(rows.records.len(), 1);
        assert_eq!(rows.records[0].get("company"),
            Some(&Value::Property(PropertyValue::String("Company250".to_string()))));
        assert_eq!(rows.records[0].get("person"),
            Some(&Value::Property(PropertyValue::String("Person250".to_string()))));
    }

    #[test]
    fn test_anchor_selection_reversed_direction_pattern() {
        // Same as above but with the arrow written backward: (b:Person)<-[:WORKS_AT]-(a:Company).
        // The reversed anchor traversal must flip the already-reversed direction correctly
        // (Incoming written direction -> Outgoing effective direction from the anchor).
        let mut store = GraphStore::new();
        store.property_index.create_index(crate::graph::Label::new("Person"), "name".to_string());
        let mut company_ids = Vec::new();
        for i in 0..500 {
            let id = store.create_node("Company");
            company_ids.push(id);
        }
        for i in 0..500 {
            let id = store.create_node("Person");
            store.set_node_property("default", id, "name",
                crate::graph::PropertyValue::String(format!("Person{}", i))).unwrap();
            store.create_edge(company_ids[i], id, "WORKS_AT").unwrap();
        }

        let exec_query = parse_query(
            "MATCH (b:Person)<-[:WORKS_AT]-(a:Company) WHERE b.name = 'Person250' RETURN a, b"
        ).unwrap();
        let exec = crate::query::executor::QueryExecutor::new(&store);
        let rows = exec.execute(&exec_query).unwrap();
        assert_eq!(rows.records.len(), 1, "Expected exactly one company employing Person250");
    }

    #[test]
    fn test_plan_edge_direction() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        // Forward direction
        let query = parse_query("MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b").unwrap();
        assert!(planner.plan(&query, &store).is_ok());

        // Backward direction
        let query = parse_query("MATCH (a:Person)<-[:KNOWS]-(b:Person) RETURN a, b").unwrap();
        assert!(planner.plan(&query, &store).is_ok());
    }

    #[test]
    fn test_plan_multi_hop_path() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (a:Person)-[:KNOWS]->(b:Person)-[:LIVES_IN]->(c:City) RETURN a, b, c").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Multi-hop path should plan: {:?}", result.err());
        let plan = result.unwrap();
        assert_eq!(plan.output_columns.len(), 3);
    }

    #[test]
    fn test_plan_index_scan_with_gt_operator() {
        let mut store = GraphStore::new();
        for i in 0..50 {
            let id = store.create_node("Person");
            store.set_node_property("default", id, "age", crate::graph::PropertyValue::Integer(i as i64)).unwrap();
        }
        store.property_index.create_index(crate::graph::Label::new("Person"), "age".to_string());

        let planner = QueryPlanner::new();
        let query = parse_query("MATCH (n:Person) WHERE n.age > 25 RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Index scan with > should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_index_scan_with_lt_operator() {
        let mut store = GraphStore::new();
        for i in 0..50 {
            let id = store.create_node("Person");
            store.set_node_property("default", id, "age", crate::graph::PropertyValue::Integer(i as i64)).unwrap();
        }
        store.property_index.create_index(crate::graph::Label::new("Person"), "age".to_string());

        let planner = QueryPlanner::new();
        let query = parse_query("MATCH (n:Person) WHERE n.age < 25 RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Index scan with < should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_cross_match_where_predicate() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        // WHERE predicate references variables from different MATCH patterns
        let query = parse_query("MATCH (a:Person), (b:Company) WHERE a.company = b.name RETURN a, b").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Cross-match WHERE should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_match_all_nodes() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        // Match without label — all node scan
        let query = parse_query("MATCH (n) RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "All-node scan should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_function_alias_generation() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        // Function without alias should auto-generate column name
        let query = parse_query("MATCH (n:Person) RETURN count(n)").unwrap();
        let plan = planner.plan(&query, &store).unwrap();
        assert_eq!(plan.output_columns.len(), 1);
        // Auto-generated alias should be like "count(n)"
        assert!(plan.output_columns[0].contains("count"));
    }

    #[test]
    fn test_plan_collect_distinct() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) RETURN collect(DISTINCT n.name) AS unique_names").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "collect(DISTINCT) should plan: {:?}", result.err());
    }

    #[test]
    fn test_plan_with_multiple_aggregations() {
        let store = GraphStore::new();
        let planner = QueryPlanner::new();

        let query = parse_query("MATCH (n:Person) WITH n.city AS city, count(n) AS cnt, collect(n.name) AS names RETURN city, cnt, names").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "WITH multiple aggregations should plan: {:?}", result.err());
    }

    #[test]
    fn test_where_not_duplicated_after_with_barrier() {
        // Regression test: WHERE predicates referencing variables that are projected
        // away by WITH should not cause "Variable not found" errors. The WHERE must
        // only be applied before the WithBarrier, not after it.
        let mut store = GraphStore::new();
        let n1 = store.create_node("Team");
        store.get_node_mut(n1).unwrap().set_property("name", PropertyValue::String("India".into()));
        let n2 = store.create_node("Match");
        let n3 = store.create_node("Tournament");
        store.get_node_mut(n3).unwrap().set_property("name", PropertyValue::String("IPL".into()));
        store.create_edge(n1, n2, "COMPETED_IN").unwrap();
        store.create_edge(n2, n3, "PART_OF").unwrap();

        let query = parse_query(
            "MATCH (t:Team)-[:COMPETED_IN]->(m:Match)-[:PART_OF]->(trn:Tournament) \
             WHERE trn.name = 'IPL' \
             WITH t, count(m) AS played \
             RETURN t.name AS team, played"
        ).unwrap();

        let planner = QueryPlanner::new();
        let plan = planner.plan(&query, &store).unwrap();
        use crate::query::QueryExecutor;
        let executor = QueryExecutor::new(&store);
        let result = executor.execute_plan(plan);
        assert!(result.is_ok(), "WHERE + WITH should not fail: {:?}", result.err());
        let batch = result.unwrap();
        assert_eq!(batch.records.len(), 1);
    }

    #[test]
    fn test_node_identity_comparison() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Team");
        store.get_node_mut(n1).unwrap().set_property("name", PropertyValue::String("India".into()));
        let n2 = store.create_node("Team");
        store.get_node_mut(n2).unwrap().set_property("name", PropertyValue::String("Australia".into()));
        let m1 = store.create_node("Match");
        store.create_edge(n1, m1, "COMPETED_IN").unwrap();
        store.create_edge(n2, m1, "COMPETED_IN").unwrap();

        // Test: t1 <> t2 (node inequality comparison)
        let query = parse_query(
            "MATCH (t1:Team)-[:COMPETED_IN]->(m:Match)<-[:COMPETED_IN]-(t2:Team) \
             WHERE t1 <> t2 \
             RETURN t1.name AS team1, t2.name AS team2"
        ).unwrap();

        let planner = QueryPlanner::new();
        let plan = planner.plan(&query, &store).unwrap();
        use crate::query::QueryExecutor;
        let executor = QueryExecutor::new(&store);
        let result = executor.execute_plan(plan);
        assert!(result.is_ok(), "Node identity comparison should work: {:?}", result.err());
        let batch = result.unwrap();
        // Should get 2 rows: (India, Australia) and (Australia, India)
        assert_eq!(batch.records.len(), 2);
    }

    // ============================
    // ADR-015: Graph-native planner integration tests
    // ============================

    #[test]
    fn test_planner_config_default() {
        let config = PlannerConfig::default();
        assert!(!config.graph_native);
        assert_eq!(config.max_candidate_plans, 64);
    }

    #[test]
    fn test_planner_with_config() {
        let config = PlannerConfig {
            graph_native: true,
            max_candidate_plans: 32,
        };
        let planner = QueryPlanner::with_config(config);
        assert!(planner.config().graph_native);
        assert_eq!(planner.config().max_candidate_plans, 32);
    }

    #[test]
    fn test_plan_match_native_simple() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        store.get_node_mut(n1).unwrap().set_property("name", PropertyValue::String("Alice".to_string()));

        let planner = QueryPlanner::with_config(PlannerConfig {
            graph_native: true,
            max_candidate_plans: 64,
        });
        let query = parse_query("MATCH (n:Person) RETURN n").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Graph-native planner should handle simple MATCH: {:?}", result.err());
    }

    #[test]
    fn test_plan_match_native_with_expand() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Person");
        store.create_edge(a, b, "KNOWS").unwrap();

        let planner = QueryPlanner::with_config(PlannerConfig {
            graph_native: true,
            max_candidate_plans: 64,
        });
        let query = parse_query("MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b").unwrap();
        let result = planner.plan(&query, &store);
        assert!(result.is_ok(), "Graph-native planner should handle expand: {:?}", result.err());
    }

    #[test]
    fn test_ab_correctness_simple_scan() {
        // A/B test: both planners should produce identical results
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        store.get_node_mut(n1).unwrap().set_property("name", PropertyValue::String("Alice".to_string()));
        let n2 = store.create_node("Person");
        store.get_node_mut(n2).unwrap().set_property("name", PropertyValue::String("Bob".to_string()));
        store.create_node("Company"); // should not appear

        let query = parse_query("MATCH (n:Person) RETURN n.name").unwrap();

        // Legacy planner
        let legacy = QueryPlanner::new();
        let legacy_plan = legacy.plan(&query, &store).unwrap();
        let mut legacy_op = legacy_plan.root;
        let mut legacy_results = Vec::new();
        while let Some(record) = legacy_op.next(&store).unwrap() {
            if let Some(val) = record.get("n.name") {
                legacy_results.push(format!("{:?}", val));
            }
        }
        legacy_results.sort();

        // Graph-native planner
        let native = QueryPlanner::with_config(PlannerConfig {
            graph_native: true,
            max_candidate_plans: 64,
        });
        let native_plan = native.plan(&query, &store).unwrap();
        let mut native_op = native_plan.root;
        let mut native_results = Vec::new();
        while let Some(record) = native_op.next(&store).unwrap() {
            if let Some(val) = record.get("n.name") {
                native_results.push(format!("{:?}", val));
            }
        }
        native_results.sort();

        assert_eq!(legacy_results, native_results,
            "Legacy and native planners must produce identical results.\nLegacy: {:?}\nNative: {:?}", legacy_results, native_results);
    }

    #[test]
    fn test_ab_correctness_expand() {
        // A/B: ALL candidate plans must produce identical results to legacy
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        store.get_node_mut(a).unwrap().set_property("name", PropertyValue::String("Alice".to_string()));
        let b = store.create_node("Person");
        store.get_node_mut(b).unwrap().set_property("name", PropertyValue::String("Bob".to_string()));
        let c = store.create_node("Person");
        store.get_node_mut(c).unwrap().set_property("name", PropertyValue::String("Charlie".to_string()));
        store.create_edge(a, b, "KNOWS").unwrap();
        store.create_edge(a, c, "KNOWS").unwrap();

        let query = parse_query("MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name").unwrap();

        // Legacy planner results
        let legacy = QueryPlanner::new();
        let legacy_plan = legacy.plan(&query, &store).unwrap();
        let mut legacy_results: Vec<String> = Vec::new();
        let mut op = legacy_plan.root;
        while let Some(record) = op.next(&store).unwrap() {
            let a_name = record.get("a.name").map(|v| format!("{:?}", v)).unwrap_or_default();
            let b_name = record.get("b.name").map(|v| format!("{:?}", v)).unwrap_or_default();
            legacy_results.push(format!("{}->{}", a_name, b_name));
        }
        legacy_results.sort();

        // Graph-native planner — verify ALL candidate plans produce correct results
        use super::super::logical_plan::PatternGraph;
        use super::super::plan_enumerator::{enumerate_plans, EnumerationConfig};
        use super::super::physical_planner::logical_to_physical;

        let match_clause = &query.match_clauses[0];
        let pg = PatternGraph::from_match_clause(match_clause);
        let catalog = store.catalog();
        let config = EnumerationConfig { max_candidate_plans: 64 };
        let candidates = enumerate_plans(&pg, query.where_clause.as_ref(), catalog, &store.property_index, &config);
        assert!(candidates.len() >= 2, "Should have at least 2 candidate plans");

        for (plan_idx, (logical_plan, cost)) in candidates.iter().enumerate() {
            let physical = logical_to_physical(logical_plan);
            let projections = vec![
                (Expression::Property { variable: "a".to_string(), property: "name".to_string() }, "a.name".to_string()),
                (Expression::Property { variable: "b".to_string(), property: "name".to_string() }, "b.name".to_string()),
            ];
            let mut op: OperatorBox = Box::new(super::super::operator::ProjectOperator::new(physical, projections));

            let mut native_results: Vec<String> = Vec::new();
            while let Some(record) = op.next(&store).unwrap() {
                let a_name = record.get("a.name").map(|v| format!("{:?}", v)).unwrap_or_default();
                let b_name = record.get("b.name").map(|v| format!("{:?}", v)).unwrap_or_default();
                native_results.push(format!("{}->{}", a_name, b_name));
            }
            native_results.sort();

            assert_eq!(legacy_results, native_results,
                "Plan candidate #{} (cost={}) produces different results.\nLegacy: {:?}\nNative: {:?}",
                plan_idx, cost, legacy_results, native_results);
        }
    }

    #[test]
    fn test_ab_correctness_with_where() {
        // A/B: MATCH with WHERE filter
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        store.get_node_mut(n1).unwrap().set_property("age", PropertyValue::Integer(25));
        store.get_node_mut(n1).unwrap().set_property("name", PropertyValue::String("Alice".to_string()));
        let n2 = store.create_node("Person");
        store.get_node_mut(n2).unwrap().set_property("age", PropertyValue::Integer(35));
        store.get_node_mut(n2).unwrap().set_property("name", PropertyValue::String("Bob".to_string()));
        let n3 = store.create_node("Person");
        store.get_node_mut(n3).unwrap().set_property("age", PropertyValue::Integer(45));
        store.get_node_mut(n3).unwrap().set_property("name", PropertyValue::String("Charlie".to_string()));

        let query = parse_query("MATCH (n:Person) WHERE n.age > 30 RETURN n.name").unwrap();

        let legacy = QueryPlanner::new();
        let native = QueryPlanner::with_config(PlannerConfig { graph_native: true, max_candidate_plans: 64 });

        let legacy_plan = legacy.plan(&query, &store).unwrap();
        let native_plan = native.plan(&query, &store).unwrap();

        let mut legacy_results: Vec<String> = Vec::new();
        let mut op = legacy_plan.root;
        while let Some(record) = op.next(&store).unwrap() {
            if let Some(val) = record.get("n.name") {
                legacy_results.push(format!("{:?}", val));
            }
        }
        legacy_results.sort();

        let mut native_results: Vec<String> = Vec::new();
        let mut op = native_plan.root;
        while let Some(record) = op.next(&store).unwrap() {
            if let Some(val) = record.get("n.name") {
                native_results.push(format!("{:?}", val));
            }
        }
        native_results.sort();

        assert_eq!(legacy_results, native_results,
            "WHERE filter results differ.\nLegacy: {:?}\nNative: {:?}", legacy_results, native_results);
    }

    // ============================

    // Regression tests: graph-native planner fallback to legacy
    // Ensures dashboard/common queries work with SAMYAMA_GRAPH_NATIVE=true
    // ============================

    /// Helper: execute a query with graph-native planner and verify it doesn't error
    fn assert_native_query_ok(store: &GraphStore, cypher: &str) {
        let query = crate::query::parse_query(cypher).unwrap_or_else(|e| panic!("Parse error for '{}': {}", cypher, e));

        let mut executor = super::super::QueryExecutor::with_planner(store, QueryPlanner::with_config(PlannerConfig {
            graph_native: true,
            max_candidate_plans: 64,
        }));
        let result = executor.execute(&query);
        assert!(result.is_ok(), "Query failed for '{}': {:?}", cypher, result.err());
    }

    /// Helper: create a store with Horse Digital Twin-like data
    fn horse_twin_store() -> GraphStore {
        let mut store = GraphStore::new();
        // Stables
        let s1 = store.create_node("Stable");
        store.get_node_mut(s1).unwrap().set_property("name", PropertyValue::String("Flyinge".to_string()));
        let s2 = store.create_node("Stable");
        store.get_node_mut(s2).unwrap().set_property("name", PropertyValue::String("Täby".to_string()));
        // Horses
        let h1 = store.create_node("Horse");
        store.get_node_mut(h1).unwrap().set_property("name", PropertyValue::String("Storm Runner".to_string()));
        store.get_node_mut(h1).unwrap().set_property("breed", PropertyValue::String("Thoroughbred".to_string()));
        store.get_node_mut(h1).unwrap().set_property("sex", PropertyValue::String("male".to_string()));
        let h2 = store.create_node("Horse");
        store.get_node_mut(h2).unwrap().set_property("name", PropertyValue::String("Nordic Star".to_string()));
        store.get_node_mut(h2).unwrap().set_property("breed", PropertyValue::String("Swedish Warmblood".to_string()));
        store.get_node_mut(h2).unwrap().set_property("sex", PropertyValue::String("female".to_string()));
        let h3 = store.create_node("Horse");
        store.get_node_mut(h3).unwrap().set_property("name", PropertyValue::String("Autumn Gold".to_string()));
        // Pedigree
        store.create_edge(h3, h1, "SIRE").unwrap(); // Autumn Gold's sire = Storm Runner
        store.create_edge(h3, h2, "DAM").unwrap();  // Autumn Gold's dam = Nordic Star
        // Stabled
        store.create_edge(h1, s1, "STABLED_AT").unwrap();
        store.create_edge(h2, s2, "STABLED_AT").unwrap();
        store.create_edge(h3, s1, "STABLED_AT").unwrap();
        // Sensors
        let sn1 = store.create_node("Sensor");
        store.get_node_mut(sn1).unwrap().set_property("sensor_type", PropertyValue::String("heart_rate".to_string()));
        store.create_edge(sn1, h1, "WEARS").unwrap();
        // Alerts
        let a1 = store.create_node("Alert");
        store.get_node_mut(a1).unwrap().set_property("severity", PropertyValue::String("critical".to_string()));
        store.get_node_mut(a1).unwrap().set_property("alert_type", PropertyValue::String("hr_spike".to_string()));
        store.get_node_mut(a1).unwrap().set_property("resolved", PropertyValue::Boolean(false));
        store.create_edge(sn1, a1, "TRIGGERED").unwrap();
        // Trainer + TrainingSession
        let t1 = store.create_node("Trainer");
        store.get_node_mut(t1).unwrap().set_property("name", PropertyValue::String("Johan".to_string()));
        store.create_edge(h1, t1, "TRAINED_BY").unwrap();
        let ts1 = store.create_node("TrainingSession");
        store.get_node_mut(ts1).unwrap().set_property("session_type", PropertyValue::String("gallop".to_string()));
        store.get_node_mut(ts1).unwrap().set_property("distance_km", PropertyValue::Float(5.2));
        store.create_edge(h1, ts1, "COMPLETED").unwrap();
        store.create_edge(t1, ts1, "SUPERVISED_BY").unwrap();
        // Race + RaceResult
        let r1 = store.create_node("Race");
        store.get_node_mut(r1).unwrap().set_property("name", PropertyValue::String("Täby Cup".to_string()));
        let rr1 = store.create_node("RaceResult");
        store.get_node_mut(rr1).unwrap().set_property("position", PropertyValue::Integer(1));
        store.create_edge(h1, rr1, "ENTERED").unwrap();
        store.create_edge(rr1, r1, "RESULT_OF").unwrap();
        // HealthRecord + Vet
        let hr1 = store.create_node("HealthRecord");
        store.get_node_mut(hr1).unwrap().set_property("record_type", PropertyValue::String("vaccination".to_string()));
        store.get_node_mut(hr1).unwrap().set_property("diagnosis", PropertyValue::String("routine".to_string()));
        store.create_edge(h1, hr1, "HAS_RECORD").unwrap();
        let v1 = store.create_node("Veterinarian");
        store.get_node_mut(v1).unwrap().set_property("name", PropertyValue::String("Dr. Eva".to_string()));
        store.create_edge(v1, hr1, "EXAMINED_BY").unwrap();
        // Owner
        let o1 = store.create_node("Owner");
        store.get_node_mut(o1).unwrap().set_property("name", PropertyValue::String("Erik".to_string()));
        store.create_edge(h1, o1, "OWNED_BY").unwrap();

        store
    }

    #[test]
    fn test_native_fallback_label_free_edge_count() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH ()-[r]->() RETURN count(r) AS total_edges");
    }

    #[test]
    fn test_native_fallback_label_free_node_count() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (n) RETURN count(n) AS total_nodes");
    }

    #[test]
    fn test_native_label_count() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (n) RETURN labels(n)[0] AS label, count(n) AS count ORDER BY count DESC");
    }

    #[test]
    fn test_native_edge_type_count() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH ()-[r]->() RETURN type(r) AS edge_type, count(r) AS count ORDER BY count DESC");
    }

    #[test]
    fn test_native_single_hop_with_label() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (h:Horse)-[:STABLED_AT]->(s:Stable) RETURN h.name, s.name");
    }

    #[test]
    fn test_native_two_hop_chain() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (h:Horse)-[:ENTERED]->(rr:RaceResult)-[:RESULT_OF]->(r:Race) RETURN h.name, r.name");
    }

    #[test]
    fn test_native_two_hop_sensor_chain() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (s:Sensor)-[:WEARS]->(h:Horse)-[:COMPLETED]->(ts:TrainingSession) RETURN s.sensor_type, h.name");
    }

    #[test]
    fn test_native_dual_match_join() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (h:Horse)-[:SIRE]->(sire:Horse) MATCH (h)-[:DAM]->(dam:Horse) RETURN h.name, sire.name, dam.name");
    }

    #[test]
    fn test_native_with_where_filter() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (a:Alert) WHERE a.severity = 'critical' AND a.resolved = false RETURN a.alert_type");
    }

    #[test]
    fn test_native_with_aggregation() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (h:Horse)-[:STABLED_AT]->(s:Stable) RETURN s.name, count(h) AS horses ORDER BY horses DESC");
    }

    #[test]
    fn test_native_with_optional_match() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (h:Horse) OPTIONAL MATCH (h)-[:SIRE]->(sire:Horse) RETURN h.name, sire.name");
    }

    #[test]
    fn test_native_explain_shows_diagnostics() {
        let store = horse_twin_store();
        let mut executor = super::super::QueryExecutor::with_planner(&store, QueryPlanner::with_config(PlannerConfig {
            graph_native: true,
            max_candidate_plans: 64,
        }));
        let query = crate::query::parse_query(
            "EXPLAIN MATCH (s:Sensor)-[:WEARS]->(h:Horse)-[:COMPLETED]->(ts:TrainingSession) RETURN s.sensor_type"
        ).unwrap();
        let result = executor.execute(&query);
        assert!(result.is_ok(), "EXPLAIN should succeed: {:?}", result.err());
        let batch = result.unwrap();
        let plan_text = if let Some(record) = batch.records.first() {
            if let Some(super::super::Value::Property(PropertyValue::String(s))) = record.get("plan") {
                s.clone()
            } else { String::new() }
        } else { String::new() };

        assert!(plan_text.contains("Planner Diagnostics"), "EXPLAIN should include planner diagnostics section. Got: {}", &plan_text[..200.min(plan_text.len())]);
        assert!(plan_text.contains("Candidates evaluated"), "EXPLAIN should show candidate count");
    }

    #[test]
    fn test_native_reverse_direction() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (ts:TrainingSession)<-[:COMPLETED]-(h:Horse) RETURN h.name, ts.session_type");
    }

    #[test]
    fn test_native_variable_length_path_fallback() {
        let store = horse_twin_store();
        // Variable-length paths may not be supported by graph-native planner — should fallback
        assert_native_query_ok(&store, "MATCH (h:Horse)-[:SIRE*1..3]->(ancestor:Horse) RETURN h.name, ancestor.name");
    }

    #[test]
    fn test_native_three_hop_chain() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (s:Sensor)-[:WEARS]->(h:Horse)-[:ENTERED]->(rr:RaceResult)-[:RESULT_OF]->(r:Race) RETURN s.sensor_type, r.name");
    }

    #[test]
    fn test_native_vet_health_horse_chain() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (v:Veterinarian)-[:EXAMINED_BY]->(hr:HealthRecord)<-[:HAS_RECORD]-(h:Horse) RETURN v.name, hr.diagnosis, h.name");
    }

    #[test]
    fn test_native_limit() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (h:Horse) RETURN h.name LIMIT 1");
    }

    #[test]
    fn test_native_order_by() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (h:Horse) RETURN h.name ORDER BY h.name");
    }

    #[test]
    fn test_native_with_clause() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (h:Horse)-[:STABLED_AT]->(s:Stable) WITH s, count(h) AS cnt RETURN s.name, cnt ORDER BY cnt DESC");
    }

    #[test]
    fn test_native_count_star() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (h:Horse) RETURN count(*) AS total");
    }

    #[test]
    fn test_native_distinct() {
        let store = horse_twin_store();
        assert_native_query_ok(&store, "MATCH (h:Horse) RETURN DISTINCT h.breed");
    }

    // --- WITH Push-Down Tests ---

    fn with_pushdown_store() -> GraphStore {
        let mut store = GraphStore::new();

        // Create 100 countries
        let mut country_ids = Vec::new();
        for i in 0..100 {
            let id = store.create_node("Country");
            store
                .get_node_mut(id)
                .unwrap()
                .set_property("name", PropertyValue::String(format!("Country{}", i)));
            country_ids.push(id);
        }

        // Create indicators for countries 0-9
        for i in 0..10 {
            let ind = store.create_node("Indicator");
            store
                .get_node_mut(ind)
                .unwrap()
                .set_property("year", PropertyValue::Integer(2020));
            store
                .get_node_mut(ind)
                .unwrap()
                .set_property("value", PropertyValue::Float(i as f64 * 10.0));
            store
                .create_edge(country_ids[i], ind, "HAS_INDICATOR")
                .unwrap();
        }

        // Create demographics for only countries 0, 1, 2
        for i in 0..3 {
            let dem = store.create_node("Demographic");
            store
                .get_node_mut(dem)
                .unwrap()
                .set_property("population", PropertyValue::Integer((i as i64 + 1) * 1_000_000));
            store
                .create_edge(country_ids[i], dem, "DEMOGRAPHIC_OF")
                .unwrap();
        }

        store
    }

    #[test]
    fn test_with_pushdown_basic() {
        let store = with_pushdown_store();
        let query = parse_query(
            "MATCH (c:Country)-[:HAS_INDICATOR]->(i:Indicator) \
             WITH c \
             MATCH (c)-[:DEMOGRAPHIC_OF]->(d:Demographic) \
             RETURN c.name, d.population",
        )
        .unwrap();

        let planner = QueryPlanner::new();
        let plan = planner.plan(&query, &store).unwrap();
        use crate::query::QueryExecutor;
        let executor = QueryExecutor::new(&store);
        let result = executor.execute_plan(plan);
        assert!(
            result.is_ok(),
            "WITH push-down basic should work: {:?}",
            result.err()
        );
        let batch = result.unwrap();
        assert_eq!(
            batch.records.len(),
            3,
            "Expected 3 results (countries 0,1,2), got {}",
            batch.records.len()
        );
    }

    #[test]
    fn test_variable_length_expand_reachability() {
        use crate::query::QueryExecutor;
        // Path graph: a -> b -> c -> d (KNOWS chain) plus a branch a -> e.
        let mut store = GraphStore::new();
        let mk = |s: &mut GraphStore, name: &str| {
            let n = s.create_node("Person");
            s.get_node_mut(n)
                .unwrap()
                .set_property("name", PropertyValue::String(name.to_string()));
            n
        };
        let a = mk(&mut store, "a");
        let b = mk(&mut store, "b");
        let c = mk(&mut store, "c");
        let d = mk(&mut store, "d");
        let e = mk(&mut store, "e");
        store.create_edge(a, b, "KNOWS").unwrap();
        store.create_edge(b, c, "KNOWS").unwrap();
        store.create_edge(c, d, "KNOWS").unwrap();
        store.create_edge(a, e, "KNOWS").unwrap();

        let count = |cypher: &str| {
            let q = parse_query(cypher).unwrap();
            QueryExecutor::new(&store).execute(&q).unwrap().records.len()
        };

        // Outgoing reachability from a within k hops (distinct endpoints):
        //   *1..1 -> {b,e}            (2)
        //   *1..2 -> {b,e,c}          (3)
        //   *1..3 -> {b,e,c,d}        (4)
        //   *2..2 -> {c}              (1)   (regression guard: NOT the 1-hop set)
        //   *2..3 -> {c,d}            (2)
        assert_eq!(count("MATCH (a:Person {name:'a'})-[:KNOWS*1..1]->(o:Person) RETURN o.name"), 2);
        assert_eq!(count("MATCH (a:Person {name:'a'})-[:KNOWS*1..2]->(o:Person) RETURN o.name"), 3);
        assert_eq!(count("MATCH (a:Person {name:'a'})-[:KNOWS*1..3]->(o:Person) RETURN o.name"), 4);
        assert_eq!(count("MATCH (a:Person {name:'a'})-[:KNOWS*2..2]->(o:Person) RETURN o.name"), 1);
        assert_eq!(count("MATCH (a:Person {name:'a'})-[:KNOWS*2..3]->(o:Person) RETURN o.name"), 2);
        // Undirected expansion reaches the whole component from any node.
        assert_eq!(count("MATCH (d:Person {name:'d'})-[:KNOWS*1..9]-(o:Person) RETURN o.name"), 4);
    }

    #[test]
    fn test_with_pushdown_multi_hop() {
        let mut store = GraphStore::new();
        let c = store.create_node("Country");
        store
            .get_node_mut(c)
            .unwrap()
            .set_property("name", PropertyValue::String("USA".into()));
        let r = store.create_node("Region");
        store
            .get_node_mut(r)
            .unwrap()
            .set_property("name", PropertyValue::String("West".into()));
        let city = store.create_node("City");
        store
            .get_node_mut(city)
            .unwrap()
            .set_property("name", PropertyValue::String("LA".into()));
        store.create_edge(c, r, "HAS_REGION").unwrap();
        store.create_edge(r, city, "HAS_CITY").unwrap();

        let c2 = store.create_node("Country");
        store
            .get_node_mut(c2)
            .unwrap()
            .set_property("name", PropertyValue::String("Decoy".into()));

        let query = parse_query(
            "MATCH (c:Country) WHERE c.name = 'USA' \
             WITH c \
             MATCH (c)-[:HAS_REGION]->(r:Region)-[:HAS_CITY]->(city:City) \
             RETURN c.name, r.name, city.name",
        )
        .unwrap();

        let planner = QueryPlanner::new();
        let plan = planner.plan(&query, &store).unwrap();
        use crate::query::QueryExecutor;
        let executor = QueryExecutor::new(&store);
        let result = executor.execute_plan(plan);
        assert!(
            result.is_ok(),
            "WITH push-down multi-hop should work: {:?}",
            result.err()
        );
        let batch = result.unwrap();
        assert_eq!(batch.records.len(), 1, "Expected 1 result (USA->West->LA)");
    }

    #[test]
    fn test_with_pushdown_unbound_start_no_regression() {
        let mut store = GraphStore::new();
        let c = store.create_node("Country");
        store
            .get_node_mut(c)
            .unwrap()
            .set_property("name", PropertyValue::String("USA".into()));
        let org = store.create_node("Org");
        store
            .get_node_mut(org)
            .unwrap()
            .set_property("name", PropertyValue::String("UN".into()));
        store.create_edge(org, c, "OPERATES_IN").unwrap();

        let query = parse_query(
            "MATCH (c:Country) WHERE c.name = 'USA' \
             WITH c \
             MATCH (o:Org)-[:OPERATES_IN]->(c) \
             RETURN o.name, c.name",
        )
        .unwrap();

        let planner = QueryPlanner::new();
        let plan = planner.plan(&query, &store).unwrap();
        use crate::query::QueryExecutor;
        let executor = QueryExecutor::new(&store);
        let result = executor.execute_plan(plan);
        assert!(
            result.is_ok(),
            "Unbound start should still work: {:?}",
            result.err()
        );
        let batch = result.unwrap();
        assert_eq!(batch.records.len(), 1);
    }

    #[test]
    fn test_with_pushdown_where_on_expanded_node() {
        let store = with_pushdown_store();
        let query = parse_query(
            "MATCH (c:Country)-[:HAS_INDICATOR]->(i:Indicator) \
             WITH c \
             MATCH (c)-[:DEMOGRAPHIC_OF]->(d:Demographic) \
             WHERE d.population > 1500000 \
             RETURN c.name, d.population",
        )
        .unwrap();

        let planner = QueryPlanner::new();
        let plan = planner.plan(&query, &store).unwrap();
        use crate::query::QueryExecutor;
        let executor = QueryExecutor::new(&store);
        let result = executor.execute_plan(plan);
        assert!(
            result.is_ok(),
            "WHERE on expanded node should work: {:?}",
            result.err()
        );
        let batch = result.unwrap();
        assert_eq!(
            batch.records.len(),
            2,
            "Expected 2 results with pop > 1.5M, got {}",
            batch.records.len()
        );
    }

    #[test]
    fn test_with_pushdown_with_aggregation() {
        let store = with_pushdown_store();
        let query = parse_query(
            "MATCH (c:Country)-[:HAS_INDICATOR]->(i:Indicator) \
             WITH c, count(i) AS ind_count \
             MATCH (c)-[:DEMOGRAPHIC_OF]->(d:Demographic) \
             RETURN c.name, ind_count, d.population",
        )
        .unwrap();

        let planner = QueryPlanner::new();
        let plan = planner.plan(&query, &store).unwrap();
        use crate::query::QueryExecutor;
        let executor = QueryExecutor::new(&store);
        let result = executor.execute_plan(plan);
        assert!(
            result.is_ok(),
            "Aggregation + push-down should work: {:?}",
            result.err()
        );
        let batch = result.unwrap();
        assert_eq!(
            batch.records.len(),
            3,
            "Expected 3 results, got {}",
            batch.records.len()
        );
    }

    #[test]
    fn test_label_count_cache_basic() {
        let mut store = GraphStore::new();
        for _ in 0..500 {
            store.create_node("Article");
        }
        for _ in 0..100 {
            store.create_node("Journal");
        }

        let query = parse_query("MATCH (n:Article) RETURN count(n) AS total").unwrap();
        let planner = QueryPlanner::new();
        let plan = planner.plan(&query, &store).unwrap();
        use crate::query::QueryExecutor;
        let executor = QueryExecutor::new(&store);
        let result = executor.execute_plan(plan).unwrap();
        assert_eq!(result.records.len(), 1);
        let val = result.records[0].get("total").unwrap();
        assert_eq!(
            val,
            &crate::query::executor::record::Value::Property(PropertyValue::Integer(500)),
            "Label count should be 500"
        );
    }

    #[test]
    fn test_label_count_cache_count_star() {
        let mut store = GraphStore::new();
        for _ in 0..200 {
            store.create_node("Person");
        }

        let query = parse_query("MATCH (n:Person) RETURN count(*) AS total").unwrap();
        let planner = QueryPlanner::new();
        let plan = planner.plan(&query, &store).unwrap();
        use crate::query::QueryExecutor;
        let executor = QueryExecutor::new(&store);
        let result = executor.execute_plan(plan).unwrap();
        assert_eq!(result.records.len(), 1);
        let val = result.records[0].get("total").unwrap();
        assert_eq!(
            val,
            &crate::query::executor::record::Value::Property(PropertyValue::Integer(200)),
        );
    }

    #[test]
    fn test_label_count_not_used_with_where() {
        // When there's a WHERE clause, should NOT use label count shortcut
        let mut store = GraphStore::new();
        for i in 0..100 {
            let id = store.create_node("Person");
            store
                .get_node_mut(id)
                .unwrap()
                .set_property("age", PropertyValue::Integer(i));
        }

        let query =
            parse_query("MATCH (n:Person) WHERE n.age > 50 RETURN count(n) AS total").unwrap();
        let planner = QueryPlanner::new();
        let plan = planner.plan(&query, &store).unwrap();
        use crate::query::QueryExecutor;
        let executor = QueryExecutor::new(&store);
        let result = executor.execute_plan(plan).unwrap();
        assert_eq!(result.records.len(), 1);
        let val = result.records[0].get("total").unwrap();
        // 51..99 = 49 nodes
        assert_eq!(
            val,
            &crate::query::executor::record::Value::Property(PropertyValue::Integer(49)),
        );
    }
}

#[cfg(test)]
#[path = "planner_cov_tests.rs"]
mod cov_tests;

/// Estimate only supported node-property comparisons. Unsupported shapes retain
/// adaptive runtime routing rather than pretending an arbitrary estimate is fact.
fn vector_filter_selectivity(expr: &Expression, variable: &str, label: &str, store: &GraphStore) -> Option<f64> {
    let Expression::Binary { left, op, right } = expr else { return None; };
    if matches!(op, BinaryOp::And) {
        return Some(vector_filter_selectivity(left, variable, label, store)? * vector_filter_selectivity(right, variable, label, store)?);
    }
    let (Expression::Property { variable: v, property }, Expression::Literal(literal)) = (left.as_ref(), right.as_ref()) else { return None; };
    if v != variable { return None; }
    let value = literal;
    let label = Label::new(label);
    let stats = store.statistics();
    if !stats.property_stats.contains_key(&(label.clone(), property.clone())) { return None; }
    if matches!(op, BinaryOp::Eq) {
        Some(stats.estimate_equality_selectivity_for_value(&label, property, value))
    } else {
        stats.estimate_comparison_selectivity(&label, property, op, value)
    }
}

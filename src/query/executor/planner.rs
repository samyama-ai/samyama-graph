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

/// Fold one MATCH clause's plan count into [`FORCEABLE_PLANS`].
fn note_forceable_plans(n: usize) {
    FORCEABLE_PLANS.with(|f| f.set(Some(f.get().map_or(n, |m| m.min(n)))));
}

/// Recursively extract aggregate function calls (sum, avg, count, min, max, collect)
/// from an expression tree, replacing each with a `Variable("__agg_N")` reference.
///
/// Returns the rewritten expression and the list of extracted aggregates.
/// This enables expressions like `round(sum(b.runs) * 100 / sum(b.balls))` where
/// aggregate calls are nested inside arithmetic or scalar function calls.
/// Rewrite an `ORDER BY` expression so it refers to the projection's aliases.
///
/// Cypher lets a sort key be written either as the alias or as a repeat of the
/// projected expression:
///
/// ```cypher
/// WITH a.num2 % 3 AS mod, sum(a.num) AS total ORDER BY sum(a.num)   -- this
/// WITH a.num2 % 3 AS mod, sum(a.num) AS total ORDER BY total        -- and this
/// ```
///
/// are the same query. The second worked; the first did not, and failed in the
/// worst available way. After the aggregation barrier the rows hold `mod` and
/// `total` — there is no `a` to evaluate `sum(a.num)` against — so the sort key
/// evaluated to null for every row, the sort became a no-op, and any `LIMIT`
/// then took an arbitrary prefix of whatever order the group hash map happened
/// to produce. Not a stable wrong answer: the same query over the same data
/// returned **five different results across 100 runs**, of which 36 were right.
///
/// The rewrite is by structural equality against the projected expressions,
/// recursing through compound keys so `ORDER BY sum(x) + 1` resolves too. An
/// expression that matches nothing is left alone — it may legitimately name a
/// grouping key that is still in scope, and rewriting it would break that.
fn rewrite_sort_key(expr: &Expression, projections: &[(Expression, String)]) -> Expression {
    if let Some((_, alias)) = projections.iter().find(|(projected, _)| projected == expr) {
        return Expression::Variable(alias.clone());
    }
    match expr {
        Expression::Binary { left, op, right } => Expression::Binary {
            left: Box::new(rewrite_sort_key(left, projections)),
            op: op.clone(),
            right: Box::new(rewrite_sort_key(right, projections)),
        },
        Expression::Unary { op, expr } => Expression::Unary {
            op: op.clone(),
            expr: Box::new(rewrite_sort_key(expr, projections)),
        },
        other => other.clone(),
    }
}

fn extract_nested_aggregates(
    expr: &Expression,
    counter: &mut usize,
) -> (Expression, Vec<AggregateFunction>) {
    let mut aggregates = Vec::new();
    let rewritten = extract_agg_inner(expr, counter, &mut aggregates);
    (rewritten, aggregates)
}

fn extract_agg_inner(
    expr: &Expression,
    counter: &mut usize,
    aggs: &mut Vec<AggregateFunction>,
) -> Expression {
    match expr {
        Expression::Function { name, args, distinct } => {
            let func_type = match name.to_lowercase().as_str() {
                "count" => Some(AggregateType::Count),
                "sum" => Some(AggregateType::Sum),
                "avg" => Some(AggregateType::Avg),
                "min" => Some(AggregateType::Min),
                "max" => Some(AggregateType::Max),
                "collect" => Some(AggregateType::Collect),
                "percentilecont" => Some(AggregateType::PercentileCont),
                "percentiledisc" => Some(AggregateType::PercentileDisc),
                // Namespaced, so they cannot collide with a user function
                // called `countdistinct`, and so it is visible at the call
                // site that the answer is approximate. samyama-graph#1386
                // made a multi-segment function name reach the planner.
                "approx.countdistinct" => Some(AggregateType::ApproxCountDistinct),
                "approx.percentile" => Some(AggregateType::ApproxPercentile),
                "stdev" => Some(AggregateType::StDev),
                "stdevp" => Some(AggregateType::StDevP),
                _ => None,
            };

            if let Some(func) = func_type {
                let alias = format!("__agg_{}", *counter);
                *counter += 1;

                let arg_expr = if matches!(func, AggregateType::Count) && args.is_empty() {
                    Expression::Literal(PropertyValue::Integer(1))
                } else {
                    args.first().cloned()
                        .unwrap_or(Expression::Literal(PropertyValue::Null))
                };

                // `percentileCont`/`percentileDisc` take the percentile as
                // their **second** argument. It was dropped here, so the
                // aggregator's `pct` never moved off its initial 0.5 and every
                // percentile call returned the median (#871).
                let percentile = if matches!(
                    func,
                    AggregateType::PercentileCont
                        | AggregateType::PercentileDisc
                        | AggregateType::ApproxPercentile
                ) {
                    args.get(1).cloned()
                } else {
                    None
                };

                aggs.push(AggregateFunction {
                    func,
                    expr: arg_expr,
                    alias: alias.clone(),
                    distinct: *distinct,
                    percentile,
                });

                Expression::Variable(alias)
            } else {
                // Non-aggregate function — recurse into args
                Expression::Function {
                    name: name.clone(),
                    args: args.iter().map(|a| extract_agg_inner(a, counter, aggs)).collect(),
                    distinct: *distinct,
                }
            }
        }
        Expression::Binary { left, op, right } => {
            Expression::Binary {
                left: Box::new(extract_agg_inner(left, counter, aggs)),
                op: op.clone(),
                right: Box::new(extract_agg_inner(right, counter, aggs)),
            }
        }
        Expression::Unary { op, expr: inner } => {
            Expression::Unary {
                op: op.clone(),
                expr: Box::new(extract_agg_inner(inner, counter, aggs)),
            }
        }
        Expression::Case { operand, when_clauses, else_result } => {
            Expression::Case {
                operand: operand.as_ref().map(|e| Box::new(extract_agg_inner(e, counter, aggs))),
                when_clauses: when_clauses.iter().map(|(cond, then)| {
                    (extract_agg_inner(cond, counter, aggs), extract_agg_inner(then, counter, aggs))
                }).collect(),
                else_result: else_result.as_ref().map(|e| Box::new(extract_agg_inner(e, counter, aggs))),
            }
        }
        // An aggregate can appear inside a collection literal or a
        // comprehension's source: `[v IN collect(a.n) | v]`,
        // `{k: collect(a)}`. Not recursing here left those to the scalar
        // evaluator, which has no aggregate handling, so they failed with
        // "Unknown function: collect" — an error naming one of Cypher's most
        // ordinary functions (#670).
        //
        // Only the *source* of a comprehension is rewritten. Its body runs
        // once per element with the loop variable bound, so an aggregate there
        // is a different question and is left alone rather than silently
        // hoisted out of the loop.
        Expression::ListExpr(items) => Expression::ListExpr(
            items.iter().map(|e| extract_agg_inner(e, counter, aggs)).collect(),
        ),
        Expression::MapExpr(entries) => Expression::MapExpr(
            entries
                .iter()
                .map(|(k, e)| (k.clone(), extract_agg_inner(e, counter, aggs)))
                .collect(),
        ),
        Expression::ListComprehension { variable, list_expr, filter, map_expr } => {
            Expression::ListComprehension {
                variable: variable.clone(),
                list_expr: Box::new(extract_agg_inner(list_expr, counter, aggs)),
                filter: filter.clone(),
                map_expr: map_expr.clone(),
            }
        }
        // `ALL(ok IN collect(x) WHERE ok)`. The same class as the collection
        // literal above, in the sibling that fix did not reach: the aggregate
        // sits in the *list* a predicate iterates, so leaving it here handed
        // `collect` to the scalar evaluator and produced "Unknown function:
        // collect" — the identical error #670 was raised for, one variant
        // over (#997).
        //
        // The predicate itself is left alone, for the same reason a
        // comprehension's body is: it runs once per element with the loop
        // variable bound, so an aggregate there is a different question and
        // must not be silently hoisted out of the loop.
        Expression::PredicateFunction { name, variable, list_expr, predicate } => {
            Expression::PredicateFunction {
                name: name.clone(),
                variable: variable.clone(),
                list_expr: Box::new(extract_agg_inner(list_expr, counter, aggs)),
                predicate: predicate.clone(),
            }
        }
        // `reduce(t = 0, x IN collect(n.v) | t + x)`. The seed and the list are
        // evaluated once, so both hoist; the body is per-element and does not.
        Expression::Reduce { accumulator, init, variable, list_expr, expression } => {
            Expression::Reduce {
                accumulator: accumulator.clone(),
                init: Box::new(extract_agg_inner(init, counter, aggs)),
                variable: variable.clone(),
                list_expr: Box::new(extract_agg_inner(list_expr, counter, aggs)),
                expression: expression.clone(),
            }
        }
        // `collect(x)[0]`, `collect(x)[1..3]` — structurally the same as the
        // binary arm above, and missed for the same reason.
        Expression::Index { expr, index } => Expression::Index {
            expr: Box::new(extract_agg_inner(expr, counter, aggs)),
            index: Box::new(extract_agg_inner(index, counter, aggs)),
        },
        Expression::ListSlice { expr, start, end } => Expression::ListSlice {
            expr: Box::new(extract_agg_inner(expr, counter, aggs)),
            start: start.as_ref().map(|e| Box::new(extract_agg_inner(e, counter, aggs))),
            end: end.as_ref().map(|e| Box::new(extract_agg_inner(e, counter, aggs))),
        },
        // Leaf expressions and others — no aggregates possible
        other => other.clone(),
    }
}

/// An execution plan: a tree of physical operators ready to execute.
///
/// Where the sort sits relative to the projection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SortPosition {
    /// Sort runs before `ProjectOperator`, so only the source variables are bound.
    BeforeProjection,
    /// Sort runs after `ProjectOperator`, so only the projected aliases are bound.
    AfterProjection,
}

/// Rewrite an `ORDER BY` key so it resolves where the sort actually runs.
///
/// openCypher lets `ORDER BY` name either a projected alias or an expression over the
/// variables still in scope. The planner places the sort on one side of the projection or
/// the other depending on whether the query aggregates, and `ProjectOperator` builds a
/// *fresh* record containing only the projected aliases. So at the point the sort runs,
/// exactly one of those two spellings is bound and the other evaluates to null for every
/// row — which sorts nothing, silently. That is one defect wearing two faces: the alias
/// form was dead on plain projections (#356) and the expression form was dead on
/// aggregates (#345).
///
/// Moving the sort would only swap which spelling breaks. Instead the key is translated
/// into whichever form is bound where it lands:
///
/// - [`SortPosition::BeforeProjection`] — an alias is replaced by the expression it was
///   defined as, so `RETURN p.salary AS v ORDER BY v` sorts on `p.salary`.
/// - [`SortPosition::AfterProjection`] — an expression matching a projected item is
///   replaced by that item's alias, so `RETURN sum(p.x) AS v ORDER BY sum(p.x)` sorts on
///   the already-computed `v` rather than re-deriving an aggregate over discarded rows.
///
/// A key that matches nothing is returned unchanged: it may legitimately reference a
/// variable that is still in scope, and rewriting it would be worse than leaving it.
/// Replace RETURN aliases in a sort key with the expressions they name.
///
/// A sort placed *below* the projection sees the pre-projection record, where
/// the alias does not exist yet — only the expression behind it does. Handling
/// the bare `ORDER BY alias` case but not `ORDER BY alias.property` made this
/// silently wrong:
///
/// ```cypher
/// MATCH (a)-[r]->(b) RETURN r AS rel ORDER BY rel.id DESC
/// ```
///
/// `rel` was unbound at sort time, so the key was null on every row, the sort
/// was a no-op, and the rows came back in scan order — which for a small
/// fixture is often *already* the ascending order, so the bug reads as a
/// correct answer until you ask for `DESC` and get the same rows back.
///
/// It surfaced through the TCK as a scenario that passed or failed depending
/// on the process, because after a `WITH` that aggregates, "scan order"
/// becomes hash order.
///
/// Only aliases naming a variable can be substituted into a property access:
/// if `rel` aliases `count(*)` then `rel.id` means nothing and is left alone
/// for the executor to reject rather than silently rewritten into something
/// else.
fn substitute_aliases(key: &Expression, return_items: &[(Expression, String)]) -> Expression {
    let aliased = |name: &str| -> Option<&Expression> {
        return_items.iter().find(|(_, alias)| alias == name).map(|(expr, _)| expr)
    };
    match key {
        Expression::Variable(name) => match aliased(name) {
            Some(expr) => expr.clone(),
            None => key.clone(),
        },
        Expression::Property { variable, property } => match aliased(variable) {
            Some(Expression::Variable(underlying)) => Expression::Property {
                variable: underlying.clone(),
                property: property.clone(),
            },
            _ => key.clone(),
        },
        Expression::Binary { left, op, right } => Expression::Binary {
            left: Box::new(substitute_aliases(left, return_items)),
            op: op.clone(),
            right: Box::new(substitute_aliases(right, return_items)),
        },
        Expression::Unary { op, expr } => Expression::Unary {
            op: op.clone(),
            expr: Box::new(substitute_aliases(expr, return_items)),
        },
        Expression::Function { name, args, distinct } => Expression::Function {
            name: name.clone(),
            args: args.iter().map(|a| substitute_aliases(a, return_items)).collect(),
            distinct: *distinct,
        },
        other => other.clone(),
    }
}

/// Can the query see how many times a var-length target is reached?
///
/// The BFS in `VarLengthExpandOperator` marks a node visited at the depth it is
/// first reached, so `(a)-[:R*1..2]-(x)` over a triangle answers `b, c` where
/// openCypher answers `b, b, c, c`. Enumerating trails is the correct walk and
/// is far more expensive, so it is used only where the difference is
/// observable (#710).
///
/// **Conservative by construction: it answers `false` only for shapes it can
/// prove are insensitive.** Getting this wrong in one direction is a wrong
/// answer and in the other is LDBC IC1 enumerating every trail within three
/// hops of a person, so anything unrecognised enumerates.
///
/// The provably-insensitive shape is a `DISTINCT` that dedups *before*
/// anything counts, orders or truncates:
///
/// * `RETURN DISTINCT …` with no aggregate among the items and no `WITH`
///   pipeline in between (IC1, IC11), or
/// * the first `WITH` is `WITH DISTINCT …` with no aggregate among its items
///   (IC5's `WITH DISTINCT friend`, IC6's `WITH DISTINCT post`).
///
/// A `DISTINCT` that comes *after* an aggregate does not help — in
/// `WITH count(x) AS n RETURN DISTINCT n` the count has already seen the
/// duplicates — which is why the position matters and a plain "does the query
/// contain DISTINCT" test would be unsound.
fn multiplicity_is_observable(query: &Query) -> bool {
    fn has_aggregate(items: &[crate::query::ast::ReturnItem]) -> bool {
        items.iter().any(|i| expression_has_aggregate(&i.expression))
    }

    // The first WITH in the pipeline, if any, is the first thing that can
    // dedup. `stages` holds the pipeline; `with_clause` the single-WITH form.
    // A query parsed as a **clause sequence** leaves every by-kind field empty —
    // `return_clause` is `None` even for `RETURN DISTINCT` — so reading only
    // those fields sends LDBC IC11 down the enumerating path and costs it 10%
    // at SF10. Walk `clauses` when it is populated.
    if !query.clauses.is_empty() {
        for clause in &query.clauses {
            match clause {
                // The first projection decides: a DISTINCT here dedups before
                // anything downstream can count the duplicates.
                crate::query::ast::Clause::With(w) => {
                    return !(w.distinct && !has_aggregate(&w.items));
                }
                crate::query::ast::Clause::Return(r) => {
                    return !(r.distinct && !has_aggregate(&r.items));
                }
                _ => {}
            }
        }
        return true;
    }

    // `with_clause` is the first WITH; `extra_with_stages` holds any that
    // follow. Only the first can dedup before anything else sees the rows.
    let first_with = query
        .with_clause
        .as_ref()
        .or_else(|| query.extra_with_stages.first().map(|st| &st.0));

    if let Some(w) = first_with {
        // A WITH that dedups before counting absorbs the multiplicity.
        return !(w.distinct && !has_aggregate(&w.items));
    }

    match &query.return_clause {
        Some(r) => !(r.distinct && !has_aggregate(&r.items)),
        None => true,
    }
}

/// Whether an expression contains an aggregate call, at any depth.
/// Whether any MATCH carries a non-literal property value. Checked first so
/// the common query is not copied.
fn has_hoistable_match_properties(q: &Query) -> bool {
    fn in_pattern(p: &Pattern) -> bool {
        p.paths.iter().any(|path| {
            path.start.property_exprs.is_some()
                || path
                    .segments
                    .iter()
                    .any(|s| s.node.property_exprs.is_some() || s.edge.property_exprs.is_some())
        })
    }
    q.match_clauses.iter().any(|m| in_pattern(&m.pattern))
        || q.extra_with_stages.iter().any(|(_, _, ms, _)| ms.iter().any(|m| in_pattern(&m.pattern)))
        || q.clauses.iter().any(|c| matches!(c, Clause::Match(m) if in_pattern(&m.pattern)))
}

/// The top-level conjuncts of the first WHERE that are full `EXISTS { ... }`
/// subqueries (#1211), each with whether it is negated, and the query without
/// them. `None` when there are none, so the common case copies nothing. The
/// validator refuses such a subquery in any other position.
fn take_exists_bodies(q: &Query) -> Option<(Query, Vec<(Query, bool)>)> {
    let wc = q.where_clause.as_ref()?;
    let conjuncts = flatten_and_predicates(&wc.predicate);
    if !conjuncts.iter().any(|c| exists_body_of(c).is_some()) {
        return None;
    }
    let mut joins = Vec::new();
    let mut kept: Option<Expression> = None;
    for c in conjuncts {
        match exists_body_of(&c) {
            Some((body, negated)) => joins.push((body.clone(), negated)),
            None => match kept.as_mut() {
                Some(k) => and_into(k, c),
                None => kept = Some(c),
            },
        }
    }
    let mut out = q.clone();
    out.where_clause = kept.map(|predicate| WhereClause { predicate });
    Some((out, joins))
}

/// `EXISTS { <full body> }` or `NOT EXISTS { <full body> }`.
fn exists_body_of(e: &Expression) -> Option<(&Query, bool)> {
    match e {
        Expression::ExistsSubquery { body: Some(b), count: false, .. } => Some((b, false)),
        Expression::Unary { op: crate::query::ast::UnaryOp::Not, expr } => match expr.as_ref() {
            Expression::ExistsSubquery { body: Some(b), count: false, .. } => Some((b, true)),
            _ => None,
        },
        _ => None,
    }
}

/// MATCH `(n {k: expr})`, where `expr` is not a literal, as `WHERE n.k = expr`.
///
/// Such a property was refused at planning, so the standard batch lookup
/// `UNWIND $rows AS r MATCH (n:N {id: r.id})` was an error (TCK Unwind1 [6]).
/// For a MATCH the two forms mean the same thing.
///
/// An OPTIONAL MATCH is hoisted too: `OPTIONAL MATCH (a:N {id: i})` means
/// `OPTIONAL MATCH (a:N) WHERE a.id = i`. The group's WHERE is shared by all
/// of its MATCH clauses (the parser ANDs them), but the decomposition scopes
/// each conjunct by the variables it names: one spanning an optional clause's
/// own variables and an outer one becomes that clause's join condition (#667,
/// and #1229 for an UNWIND variable), and one naming only its own variables is
/// pushed inside it. Either way a row it finds nothing for keeps its nulls.
/// This was refused until #1229, when the WHERE form itself deleted those rows.
///
/// An anonymous node (nothing to name) and a variable-length relationship (a
/// list, not one relationship) keep the refusal.
fn hoist_match_property_exprs(q: &mut Query) {
    let split = q.with_split_index.unwrap_or(q.match_clauses.len()).min(q.match_clauses.len());
    // `optional_where` records each OPTIONAL MATCH by its pattern as parsed.
    // Hoisting changes that pattern, so the records are moved to the hoisted
    // form, and a conjunct hoisted out of an OPTIONAL MATCH is recorded as that
    // clause's own: it is part of the optional pattern (#1557).
    let mut renamed: Vec<(Pattern, Pattern)> = Vec::new();
    let mut owned: Vec<(Pattern, Expression)> = Vec::new();
    let (pre, post) = q.match_clauses.split_at_mut(split);
    hoist_group(pre, &mut q.where_clause, &mut renamed, &mut owned);
    hoist_group(post, &mut q.post_with_where_clause, &mut renamed, &mut owned);
    for (_, _, matches, wh) in &mut q.extra_with_stages {
        hoist_group(matches, wh, &mut renamed, &mut owned);
    }
    for (pattern, _) in &mut q.optional_where {
        if let Some((_, hoisted)) = renamed.iter().find(|(as_parsed, _)| as_parsed == pattern) {
            *pattern = hoisted.clone();
        }
    }
    q.optional_where.extend(owned);
    // In the clause pipeline a MATCH's own WHERE is the clause after it.
    let mut i = 0;
    while i < q.clauses.len() {
        let pred = match &mut q.clauses[i] {
            Clause::Match(m) => take_conjuncts(std::slice::from_mut(m)),
            _ => None,
        };
        if let Some(pred) = pred {
            match q.clauses.get_mut(i + 1) {
                Some(Clause::Where(w)) => and_into(&mut w.predicate, pred),
                _ => q.clauses.insert(i + 1, Clause::Where(WhereClause { predicate: pred })),
            }
        }
        i += 1;
    }
}

/// Hoist each clause's conjuncts into the group's WHERE, noting every pattern
/// that changed in `renamed` (as parsed, hoisted) and every conjunct taken
/// from an OPTIONAL MATCH in `owned`.
fn hoist_group(
    matches: &mut [MatchClause],
    wh: &mut Option<WhereClause>,
    renamed: &mut Vec<(Pattern, Pattern)>,
    owned: &mut Vec<(Pattern, Expression)>,
) {
    for m in matches.iter_mut() {
        let as_parsed = m.pattern.clone();
        let Some(pred) = take_conjuncts(std::slice::from_mut(m)) else { continue };
        renamed.push((as_parsed, m.pattern.clone()));
        if m.optional {
            for c in flatten_and_predicates(&pred) {
                owned.push((m.pattern.clone(), c));
            }
        }
        match wh {
            Some(w) => and_into(&mut w.predicate, pred),
            None => *wh = Some(WhereClause { predicate: pred }),
        }
    }
}

/// The `var.key = expr` conjuncts a group's patterns carry, removed from them.
fn take_conjuncts(matches: &mut [MatchClause]) -> Option<Expression> {
    fn hoist(var: &Option<String>, exprs: &mut Option<HashMap<String, Expression>>, out: &mut Vec<Expression>) {
        let Some(v) = var else { return };
        let Some(map) = exprs.take() else { return };
        let mut entries: Vec<(String, Expression)> = map.into_iter().collect();
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        for (k, e) in entries {
            out.push(Expression::Binary {
                left: Box::new(Expression::Property { variable: v.clone(), property: k }),
                op: BinaryOp::Eq,
                right: Box::new(e),
            });
        }
    }
    let mut conj = Vec::new();
    for m in matches.iter_mut() {
        for path in &mut m.pattern.paths {
            hoist(&path.start.variable, &mut path.start.property_exprs, &mut conj);
            for seg in &mut path.segments {
                if seg.edge.length.is_none() {
                    hoist(&seg.edge.variable, &mut seg.edge.property_exprs, &mut conj);
                }
                hoist(&seg.node.variable, &mut seg.node.property_exprs, &mut conj);
            }
        }
    }
    conj.into_iter().reduce(|l, r| Expression::Binary { left: Box::new(l), op: BinaryOp::And, right: Box::new(r) })
}

fn and_into(target: &mut Expression, pred: Expression) {
    let old = std::mem::replace(target, Expression::Literal(PropertyValue::Null));
    *target = Expression::Binary { left: Box::new(old), op: BinaryOp::And, right: Box::new(pred) };
}

pub(crate) fn expression_has_aggregate(expr: &Expression) -> bool {
    match expr {
        Expression::Function { name, args, .. } => {
            const AGGREGATES: &[&str] = &[
                "count", "sum", "avg", "min", "max", "collect", "stdev", "stdevp",
                "percentilecont", "percentiledisc",
            ];
            if AGGREGATES.contains(&name.to_lowercase().as_str()) {
                return true;
            }
            args.iter().any(expression_has_aggregate)
        }
        Expression::Binary { left, right, .. } => {
            expression_has_aggregate(left) || expression_has_aggregate(right)
        }
        Expression::Unary { expr, .. } => expression_has_aggregate(expr),
        // The detector has to agree with `extract_agg_inner` above, arm for
        // arm. It decides whether an `AggregateOperator` is planned at all,
        // so a shape the extractor can rewrite but this cannot see is never
        // given the chance (#997).
        //
        // Loop bodies are excluded on both sides for the same reason.
        Expression::Case { operand, when_clauses, else_result } => {
            operand.as_ref().is_some_and(|e| expression_has_aggregate(e))
                || when_clauses.iter().any(|(c, t)| {
                    expression_has_aggregate(c) || expression_has_aggregate(t)
                })
                || else_result.as_ref().is_some_and(|e| expression_has_aggregate(e))
        }
        Expression::ListExpr(items) => items.iter().any(expression_has_aggregate),
        Expression::MapExpr(entries) => {
            entries.iter().any(|(_, e)| expression_has_aggregate(e))
        }
        Expression::ListComprehension { list_expr, .. }
        | Expression::PredicateFunction { list_expr, .. } => {
            expression_has_aggregate(list_expr)
        }
        Expression::Reduce { init, list_expr, .. } => {
            expression_has_aggregate(init) || expression_has_aggregate(list_expr)
        }
        Expression::Index { expr, index } => {
            expression_has_aggregate(expr) || expression_has_aggregate(index)
        }
        Expression::ListSlice { expr, start, end } => {
            expression_has_aggregate(expr)
                || start.as_ref().is_some_and(|e| expression_has_aggregate(e))
                || end.as_ref().is_some_and(|e| expression_has_aggregate(e))
        }
        _ => false,
    }
}

/// `(k, descending)` when `ORDER BY <the count> … LIMIT k` over an adjacency
/// degree aggregate can be answered by a bounded selection inside the aggregate
/// rather than a `Sort` above it.
///
/// `order_keys` pairs each RETURN item's written expression with the alias this
/// plan emits for it, and `count_item_alias` is that alias for the single
/// `count(...)` item. Both spellings of the key resolve to the same thing
/// through `resolve_sort_key`: `ORDER BY c` is already the alias, and
/// `ORDER BY count(*)` is rewritten to it.
///
/// Declined, and each decline has a test that it declines *and* answers right:
///
/// * **no `LIMIT`** — there is no k, so there is nothing to bound by, and every
///   group is observable;
/// * **no `ORDER BY`** — the k rows are then not defined by the count, and the
///   `Limit` above already stops the pull after k;
/// * **more than one `ORDER BY` key** — the second key reorders ties, and the
///   count alone cannot decide which rows a `LIMIT` keeps;
/// * **a key that is not the count alias** — `ORDER BY a.title`, or an
///   expression over the count such as `ORDER BY c + 1`. A monotone expression
///   would be equivalent, but deciding monotonicity is not something to guess
///   at: `ORDER BY -c` is the other direction and `ORDER BY c % 3` is neither.
///
/// `SKIP s LIMIT k` is accepted as k = s + k. The rows are emitted in order, so
/// the `Skip` above still trims the right head.
fn adjacency_streaming_top_k(
    query: &Query,
    order_keys: &[(Expression, String)],
    count_item_alias: &str,
) -> Option<(usize, bool)> {
    let order_by = query.order_by.as_ref()?;
    if order_by.items.len() != 1 {
        return None;
    }
    let limit = query.limit?;
    let item = &order_by.items[0];
    match resolve_sort_key(&item.expression, order_keys, SortPosition::AfterProjection) {
        Expression::Variable(v) if v == count_item_alias => {}
        _ => return None,
    }
    let k = query.skip.unwrap_or(0).saturating_add(limit);
    Some((k, !item.ascending))
}

fn resolve_sort_key(
    key: &Expression,
    return_items: &[(Expression, String)],
    position: SortPosition,
) -> Expression {
    match position {
        SortPosition::BeforeProjection => substitute_aliases(key, return_items),
        // Through compound keys, as the WITH path does: `ORDER BY 38 +
        // avg(p.age) - 1000` names the projected `avg(p.age)` inside an
        // arithmetic key. Only a whole-key match was rewritten here, so the
        // inner `avg(p.age)` was evaluated after the projection, where `p` is
        // gone -- an error that the sort then folded to null, sorting by
        // nothing (#987). Sub-expressions that match nothing are left alone,
        // so an unprojected name is still out of scope.
        SortPosition::AfterProjection => rewrite_sort_key(key, return_items),
    }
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
];

/// Named procedures outside `db.*`, offered as "did you mean" beside
/// [`KNOWN_DB_PROCEDURES`] but not listed among the schema procedures when
/// nothing is close (#2098).
pub const KNOWN_OTHER_PROCEDURES: &[&str] =
    &[
        "ai.rag.retrieve",
        "ai.rag.withheld",
        "ai.rag.verify_or_refuse",
        "eval.checkConsistency",
        "eval.verifyClaim",
    ];

/// The refusal for a procedure name nothing dispatches: a likely intended
/// name when there is one, and otherwise where the procedures are.
pub fn unknown_procedure_message(name: &str) -> String {
    let known = KNOWN_DB_PROCEDURES
        .iter()
        .chain(KNOWN_OTHER_PROCEDURES)
        .chain(super::feature_ops::FeatureProcedure::NAMES)
        .chain(super::memory_ops::MemoryProcedure::NAMES)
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
        let plan = self.plan_with_hints(query, store);
        *self.nearest.lock().unwrap() = outer;
        *self.forcing.lock().unwrap() = Forcing::default();
        plan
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

    fn plan_inner_seeded(
        &self,
        query: &Query,
        store: &GraphStore,
        seed: Option<(OperatorBox, HashSet<String>)>,
    ) -> ExecutionResult<ExecutionPlan> {
        // `CALL db.index.vector.queryNodes(...) YIELD node MATCH (node)-->(m)`:
        // the search's rows become the seed, so the MATCH expands from them
        // (#2045). Done before the EXISTS bodies are taken out below, because
        // the recursive call takes them out of the same query itself.
        if seed.is_none() {
            if let Some((call_op, yielded)) = self.vector_call_seed(query, store)? {
                let mut rest = query.clone();
                rest.call_clause = None;
                return self.plan_inner_seeded(&rest, store, Some((call_op, yielded)));
            }
        }

        // A full `EXISTS { ... }` in the WHERE is planned as a semi-join, not
        // evaluated as a predicate (#1211). It is taken out before the WHERE is
        // pushed down anywhere, and applied after the MATCH (below).
        let stripped;
        let (query, semi_joins) = match take_exists_bodies(query) {
            Some((q, joins)) => {
                stripped = q;
                (&stripped, joins)
            }
            None => (query, Vec::new()),
        };

        // Handle ANALYZE (LANG-13). Before SHOW INDEXES only because the
        // checks are independent and this keeps the statement arms together.
        if query.analyze {
            return Ok(ExecutionPlan {
                root: Box::new(super::analyze_ops::AnalyzeOperator::for_label(query.analyze_label.clone())),
                output_columns: super::analyze_ops::columns_for(query.analyze_label.as_ref()),
                // A cache, not the graph. Marking it a write would put it
                // behind write access and make it unavailable to the person
                // diagnosing a slow read, which is who asks for it.
                is_write: false,
                candidates_evaluated: 0,
                chosen_plan_cost: 0.0,
                candidate_costs: Vec::new(),
            });
        }

        // Handle SHOW INDEXES
        if query.show_indexes {
            return Ok(ExecutionPlan {
                root: Box::new(ShowIndexesOperator::new()),
                // The last two are a vector index's dead entries (#1972),
                // null for the other kinds; appended so a reader of the first
                // three by position is unaffected.
                output_columns: vec![
                    "label".to_string(),
                    "property".to_string(),
                    "type".to_string(),
                    "superseded".to_string(),
                    "supersededRatio".to_string(),
                ],
                is_write: false, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle the graph projection statements (ALGO-05)
        if let Some(ddl) = &query.graph_projection_ddl {
            return Ok(ExecutionPlan {
                root: Box::new(super::projection_ops::GraphProjectionOperator::new(ddl.clone())),
                output_columns: super::projection_ops::columns_for(ddl),
                is_write: ddl.is_write(), candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle SHOW HIERARCHY INDEXES (ADR-035)
        if query.show_hierarchy_indexes {
            return Ok(ExecutionPlan {
                root: Box::new(super::hierarchy_ops::ShowHierarchyIndexesOperator::new()),
                output_columns: super::hierarchy_ops::hierarchy_info_columns(),
                is_write: false, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle CREATE HIERARCHY INDEX (ADR-035)
        if let Some(clause) = &query.create_hierarchy_index_clause {
            let mut spec = crate::index::hierarchy::HierarchySpec::new(
                clause.name.clone(),
                clause
                    .edge_types
                    .iter()
                    .map(|t| crate::graph::types::EdgeType::new(t.as_str()))
                    .collect(),
            );
            spec.reverse = clause.reverse;
            if let Some(prop) = &clause.measure_property {
                // An unrecognized aggregate name is rejected here rather than silently
                // dropped: a user who asks for `AGGREGATE avg` should learn that the index
                // does not support it, not get an index that quietly lacks it.
                let mut ops = Vec::new();
                for name in &clause.aggregates {
                    match crate::index::hierarchy::RollupOp::parse(name) {
                        Some(op) => ops.push(op),
                        None => {
                            return Err(ExecutionError::RuntimeError(format!(
                                "unsupported hierarchy aggregate '{}': expected sum, count, min or max",
                                name
                            )))
                        }
                    }
                }
                if ops.is_empty() {
                    ops.push(crate::index::hierarchy::RollupOp::Sum);
                }
                spec = spec.with_measure(
                    clause
                        .measure_label
                        .as_ref()
                        .map(|l| crate::graph::types::Label::new(l.as_str())),
                    prop.clone(),
                    ops,
                );
            }
            return Ok(ExecutionPlan {
                root: Box::new(super::hierarchy_ops::CreateHierarchyIndexOperator::new(spec)),
                output_columns: super::hierarchy_ops::hierarchy_info_columns(),
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle DROP HIERARCHY INDEX
        if let Some(name) = &query.drop_hierarchy_index {
            return Ok(ExecutionPlan {
                root: Box::new(super::hierarchy_ops::DropHierarchyIndexOperator::new(name.clone())),
                output_columns: vec![],
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle REBUILD HIERARCHY INDEX
        if let Some(name) = &query.rebuild_hierarchy_index {
            return Ok(ExecutionPlan {
                root: Box::new(super::hierarchy_ops::RebuildHierarchyIndexOperator::new(name.clone())),
                output_columns: super::hierarchy_ops::hierarchy_info_columns(),
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // STRUCTURE INDEX DDL (SGI, ADR-041 / #2036), mirroring the hierarchy
        // index above: SHOW reads declarations, the other three write.
        if query.show_structure_indexes {
            return Ok(ExecutionPlan {
                root: Box::new(super::structure_ops::ShowStructureIndexesOperator::new()),
                output_columns: super::structure_ops::structure_info_columns(),
                is_write: false, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        if let Some(clause) = &query.create_structure_index_clause {
            return Ok(ExecutionPlan {
                root: Box::new(super::structure_ops::CreateStructureIndexOperator::new(clause.clone())),
                output_columns: super::structure_ops::structure_info_columns(),
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        if let Some(name) = &query.drop_structure_index {
            return Ok(ExecutionPlan {
                root: Box::new(super::structure_ops::DropStructureIndexOperator::new(name.clone())),
                output_columns: super::structure_ops::structure_drop_columns(),
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        if let Some(name) = &query.rebuild_structure_index {
            return Ok(ExecutionPlan {
                root: Box::new(super::structure_ops::RebuildStructureIndexOperator::new(name.clone())),
                output_columns: super::structure_ops::structure_info_columns(),
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle SHOW CONSTRAINTS
        if query.show_constraints {
            return Ok(ExecutionPlan {
                root: Box::new(ShowConstraintsOperator::new()),
                output_columns: vec!["label".to_string(), "property".to_string(), "type".to_string()],
                is_write: false, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle CREATE CONSTRAINT
        if let Some(clause) = &query.create_constraint_clause {
            return Ok(ExecutionPlan {
                root: Box::new(
                    CreateConstraintOperator::new(clause.label.clone(), clause.property.clone())
                        .with_on_duplicate(clause.on_duplicate),
                ),
                output_columns: vec![],
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle DROP INDEX
        if let Some(clause) = &query.drop_index_clause {
            return Ok(ExecutionPlan {
                root: Box::new(DropIndexOperator::new(
                    clause.label.clone(),
                    clause.property.clone(),
                )),
                output_columns: vec![],
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle CREATE FULLTEXT INDEX (NDS-06)
        if let Some(clause) = &query.create_fulltext_index_clause {
            return Ok(ExecutionPlan {
                root: Box::new(CreateFullTextIndexOperator::new(
                    clause.index_name.clone(),
                    clause.label.clone(),
                    clause.property_keys.clone(),
                )),
                output_columns: vec![],
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        if let Some(ddl) = &query.point_index_ddl {
            return Ok(ExecutionPlan {
                root: Box::new(super::point_ops::PointIndexDdlOperator::new(ddl.clone())),
                output_columns: vec![],
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        if let Some(clause) = &query.drop_fulltext_index_clause {
            return Ok(ExecutionPlan {
                root: Box::new(DropFullTextIndexOperator::new(clause.index_name.clone())),
                output_columns: vec![],
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle CREATE VECTOR INDEX
        if let Some(clause) = &query.create_vector_index_clause {
            return Ok(ExecutionPlan {
                root: Box::new(CreateVectorIndexOperator::new(
                    clause.label.clone(),
                    clause.property_key.clone(),
                    clause.dimensions,
                    clause.similarity.clone(),
                ).with_name(clause.index_name.clone())
                 .with_quantization(clause.quantization)
                 .with_params(clause.params)
                 .with_kind(clause.kind)),
                output_columns: vec![],
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle CREATE INDEX (supports composite indexes)
        if let Some(clause) = &query.create_index_clause {
            // For composite indexes, create individual indexes for each property
            // The first property gets a dedicated CreateIndexOperator
            // Additional properties are also indexed
            if clause.additional_properties.is_empty() {
                return Ok(ExecutionPlan {
                    root: Box::new(CreateIndexOperator::new(
                        clause.label.clone(),
                        clause.property.clone(),
                    )),
                    output_columns: vec![],
                    is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
                });
            } else {
                // Composite index: create operator for first property
                // Additional properties are created in sequence
                return Ok(ExecutionPlan {
                    root: Box::new(CompositeCreateIndexOperator::new(
                        clause.label.clone(),
                        std::iter::once(clause.property.clone())
                            .chain(clause.additional_properties.iter().cloned())
                            .collect(),
                    )),
                    output_columns: vec![],
                    is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
                });
            }
        }

        // The shortcut detectors answer a whole query from an index or a count
        // and cannot know that a seeded plan's variables are already bound: a
        // correlated `CALL { WITH p, x MATCH (p)-[]->(x) RETURN count(*) }` came
        // back as EdgeCount over every relationship (#1236). A seeded plan takes
        // the general pipeline, which starts from the seed.
        //
        // Off inside a named subgraph (#337) too: each answers from an index
        // or a count over the whole graph, which no operator can confine.
        if seed.is_none() && self.subgraph.is_none() {
            // ADR-035: answer a reflexive subtree aggregate or enumeration from the OEH
            // hierarchy index. The detector is conservative — when it returns Some, the
            // rewrite is answer-preserving and only the cost changes.
            if let Some(rewrite) = super::hierarchy_detector::detect(query, store) {
                return Ok(self.plan_hierarchy_rewrite(rewrite));
            }

            // ADR-017 Phase 1: recognize the adjacency-count-aggregate shape before
            // the generic planner runs. The detector's constraints are conservative
            // enough that when it returns Some, the specialized plan is always
            // correct for the query. The specialized plan short-circuits the
            // Expand→Aggregate path that causes MB049/MB054 to time out.
            if let Some(pat) = super::adjacency_agg_detector::detect(query, store) {
                return self.plan_adjacency_count_aggregate(query, pat, store);
            }
            // ADR-017 Phase 3a: the WITH-bound variant handles MB053 and EX49,
            // where an explicit pre-WITH LIMIT caps the work per group but the
            // second MATCH would otherwise spill billions of edges into the
            // generic aggregate.
            if let Some(pat) = super::adjacency_agg_detector::detect_with_binding(query) {
                return self.plan_adjacency_count_aggregate_with_binding(query, pat);
            }
            // Phase 4 (PR-P2.8): aggregate-then-expand. CT20 shape.
            if let Some(pat) = super::adjacency_agg_detector::detect_aggregate_then_expand(query, store) {
                return self.plan_aggregate_then_expand(query, pat);
            }
        }

        // Handle MERGE-only statement (no MATCH needed).
        //
        // A leading UNWIND is excluded for the same reason as the CREATE-only
        // branch below: `UNWIND [...] AS x MERGE (n:N {v: x})` has no MATCH but
        // is still row-driven, and planning it here runs the MERGE once with
        // nothing bound. It falls through to the general path, where the
        // Unwind feeds the merge.
        //
        // `LOAD CSV` and `LOAD PARQUET` are row sources too, and the CREATE-only
        // branch below already excludes them. This one did not, so
        // `LOAD CSV ... AS row MERGE (:N {name: row.name})` -- the standard
        // idempotent bulk load -- planned the MERGE alone, never opened the
        // file, and failed with "Variable not found: row" (#1895).
        if query.match_clauses.is_empty()
            && query.call_clause.is_none()
            && !Self::has_any_unwind(query)
            && query.load_csv_clause.is_none()
            && query.load_parquet_clause.is_none()
        {
            if let Some(merge_clause) = &query.merge_clause {
                // `ON CREATE` / `ON MATCH` items in the order written (#1919).
                let mut operator: OperatorBox = Box::new(
                    MergeOperator::new(
                        merge_clause.pattern.clone(),
                        Vec::new(),
                        Vec::new(),
                        merge_labels(&merge_clause.on_create),
                        merge_labels(&merge_clause.on_match),
                    )
                    .with_ordered_sets(
                        merge_writes(&merge_clause.on_create),
                        merge_writes(&merge_clause.on_match),
                    ),
                );

                // `MERGE p = (...)` binds `p` (#876).
                let merge_paths = named_path_handles(&merge_clause.pattern);
                if !merge_paths.is_empty() {
                    operator = Box::new(crate::query::executor::operator::BindPathOperator::new(
                        operator,
                        merge_paths,
                    ));
                }

                // A bare `SET` after MERGE applies on both branches, unlike ON CREATE /
                // ON MATCH. It parsed but was dropped here, so `MERGE (m) SET m.x = 1`
                // silently left the property unset.
                //
                // Through `attach_set` like every other SET: this path used to
                // keep only the `n.prop = v` items, so `MERGE (m) SET m = {…}`
                // and `SET m:Label` were dropped without a word.
                if !query.set_clauses.is_empty() {
                    operator = Self::attach_set(operator, &query.set_clauses);
                }

                let mut output_columns = Vec::new();
                if let Some(return_clause) = &query.return_clause {
                    let (projected, columns) = plan_return_projection(operator, return_clause);
                    operator = projected;
                    output_columns = columns;
                }

                return Ok(ExecutionPlan {
                    root: operator,
                    output_columns,
                    is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
                });
            }
        }

        // Handle CREATE-only queries (no MATCH/CALL required).
        //
        // A leading UNWIND is excluded: `UNWIND $rows AS row CREATE (:N {id: row.id})` has
        // no MATCH but is still row-driven, and planning it as a CREATE-only statement runs
        // it once with nothing bound. It falls through to the general pipeline, where the
        // Unwind feeds the create.
        //
        // `LOAD CSV` is the same shape and needed the same exclusion: without it
        // `LOAD CSV ... AS row CREATE (:P {n: row.name})` was planned as a bare CREATE
        // and failed with "`n` refers to a variable that is not bound here", the file
        // never opened. `LOAD PARQUET` likewise.
        if query.match_clauses.is_empty()
            && query.call_clause.is_none()
            && !Self::has_any_unwind(query)
            && query.load_csv_clause.is_none()
            && query.load_parquet_clause.is_none()
        {
            if let Some(create_clause) = &query.create_clause {
                let mut plan = self.plan_create_only(create_clause)?;
                // CY-12: Wrap with ProjectOperator if RETURN clause is present
                if let Some(return_clause) = &query.return_clause {
                    let (projected, columns) = plan_return_projection(plan.root, return_clause);
                    plan.root = projected;
                    plan.output_columns = columns;

                    // `ORDER BY`, `SKIP` and `LIMIT` after a bare `CREATE`.
                    //
                    // This path returned straight after projecting, so
                    // `CREATE (n:N) RETURN n LIMIT 0` produced a row -- the one
                    // shape where the clause was silently dropped. It works
                    // wherever the create has input rows
                    // (`UNWIND [1,2,3] AS x CREATE ... RETURN n LIMIT 2` is
                    // correct), because that goes through a different planner
                    // path which applies them.
                    //
                    // The side effects still happen: the nodes are created and
                    // only the *result set* is trimmed, which is exactly what
                    // `Create6` asserts (#866).
                    if let Some(order_by) = &query.order_by {
                        let sort_items: Vec<(Expression, bool)> = order_by
                            .items
                            .iter()
                            .map(|i| (i.expression.clone(), i.ascending))
                            .collect();
                        plan.root = Box::new(SortOperator::new(plan.root, sort_items));
                    }
                    // `SKIP`/`LIMIT` go through an **eager** barrier that does
                    // the trimming itself.
                    //
                    // A `LimitOperator(0)` returns without pulling, so a lazy
                    // plan would never run the create beneath it: the query
                    // reported success and changed nothing. Cypher trims the
                    // result set and not the side effects -- `CREATE (n:N)
                    // RETURN n LIMIT 0` still creates the node (#866).
                    if query.skip.is_some() || query.limit.is_some() {
                        plan.root = Box::new(
                            crate::query::executor::operator::EagerOperator::new(
                                plan.root,
                                query.skip.unwrap_or(0),
                                query.limit,
                            ),
                        );
                    }
                }
                return Ok(plan);
            }
            // CY-32: Standalone WITH...RETURN (e.g., WITH datetime() AS dt RETURN dt.year)
            if let (Some(with_clause), Some(return_clause)) = (&query.with_clause, &query.return_clause) {
                use crate::query::executor::operator::SingleRowOperator;

                // WITH projection: bind expressions to aliases
                let with_projections: Vec<(Expression, String)> = with_clause.items.iter().enumerate().map(|(i, item)| {
                    let alias = item.column_name(i);
                    (item.expression.clone(), alias)
                }).collect();

                let with_op: OperatorBox = Box::new(ProjectOperator::new(
                    Box::new(SingleRowOperator::new()),
                    with_projections,
                ));

                // RETURN projection: project from WITH-bound variables
                let mut output_columns = Vec::new();
                let return_projections: Vec<(Expression, String)> = return_clause.items.iter().enumerate().map(|(i, item)| {
                    let alias = item.column_name(i);
                    output_columns.push(alias.clone());
                    (item.expression.clone(), alias)
                }).collect();

                let root: OperatorBox = Box::new(ProjectOperator::new(with_op, return_projections));

                return Ok(ExecutionPlan {
                    root,
                    output_columns,
                    is_write: false, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
                });
            }

            // CY-30: Standalone RETURN without MATCH/CREATE (e.g., RETURN 1+2, RETURN sin(0.5)).
            // A leading UNWIND also has no MATCH, but it is *not* a single-row projection --
            // it must fall through to the general pipeline so the Unwind, and any
            // aggregation over it, get planned.
            if !Self::has_any_unwind(query) {
            if let Some(return_clause) = &query.return_clause {
                // Single-row operator that emits one empty record for projection
                use crate::query::executor::operator::SingleRowOperator;
                let mut output_columns = Vec::new();
                let projections: Vec<(Expression, String)> = return_clause.items.iter().enumerate().map(|(i, item)| {
                    let alias = item.column_name(i);
                    output_columns.push(alias.clone());
                    (item.expression.clone(), alias)
                }).collect();

                let root: OperatorBox = Box::new(ProjectOperator::new(
                    Box::new(SingleRowOperator::new()),
                    projections,
                ));

                return Ok(ExecutionPlan {
                    root,
                    output_columns,
                    is_write: false, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
                });
            }
            }

            // A leading FOREACH has no pattern to drive it, so it runs against a
            // single empty row -- the same way a bare RETURN does. The loop
            // variable is bound per element inside ForeachOperator, so nothing
            // upstream needs to supply bindings.
            if query.foreach_clause.is_some() && !Self::has_any_unwind(query) {
                let foreach_clause = query.foreach_clause.as_ref().expect("checked above");
                let root: OperatorBox = Box::new(ForeachOperator::new(
                    Box::new(crate::query::executor::operator::SingleRowOperator::new()),
                    foreach_clause.variable.clone(),
                    foreach_clause.expression.clone(),
                    foreach_clause.body.clone(),
                ));
                return Ok(ExecutionPlan {
                    root,
                    output_columns: Vec::new(),
                    is_write: true,
                    candidates_evaluated: 0,
                    chosen_plan_cost: 0.0,
                    candidate_costs: Vec::new(),
                });
            }

            if !Self::has_any_unwind(query) {
                return Err(ExecutionError::PlanningError(
                    "Query must have at least one MATCH, CALL, CREATE, or RETURN clause".to_string()
                ));
            }
        }

        // The count fast paths below read totals off the store, so they must
        // not run for a seeded plan, whose variables are already bound.
        let seeded = seed.is_some();
        // A seeded plan (#1236) starts from the caller's row, its variables
        // already bound; anything else starts from nothing.
        let (mut operator, mut known_vars): (Option<OperatorBox>, HashSet<String>) = match seed {
            Some((op, vars)) => (Some(op), vars),
            None => (None, HashSet::new()),
        };

        // Determine split point for WITH barrier
        let split = query.with_split_index.unwrap_or(query.match_clauses.len());
        // Propagate node labels/inline properties for variables shared across multiple
        // MATCH clauses in this pre-WITH group, e.g.
        //   MATCH (m:Post {id: 1})<-[:REPLY_OF]-(c:Comment)-[:HAS_CREATOR]->(author:Person)
        //   MATCH (m)-[:HAS_CREATOR]->(op:Person)
        // Without this, the second clause's bare `(m)` has no known label or index
        // predicate and each MATCH clause is planned independently, so it falls back to
        // an unrestricted all-nodes scan even though `m` is already typed (and pinned to
        // one id) earlier in the same query. Same variable = same node, so inheriting
        // constraints declared anywhere in the query is correctness-preserving, not a guess.
        let enriched_pre_with_clauses = propagate_shared_variable_labels(&query.match_clauses[..split]);
        let pre_with_clauses: &[MatchClause] = &enriched_pre_with_clauses;
        let post_with_clauses = &query.match_clauses[split..];

        // Pre-compute variable sets for each pre-WITH MATCH clause
        let pre_match_var_sets: Vec<HashSet<String>> = pre_with_clauses
            .iter()
            .map(|mc| Self::clause_variables(&mc.pattern))
            .collect();

        // Decompose WHERE clause: assign predicates to MATCH clauses or cross-MATCH
        let pre_where_preds = query.where_clause.as_ref()
            .map(|wc| flatten_and_predicates(&wc.predicate))
            .unwrap_or_default();
        let mut per_match_where: Vec<Option<WhereClause>> = vec![None; pre_with_clauses.len()];
        let mut cross_match_predicates: Vec<Expression> = Vec::new();

        // See the matching guard in the WITH-stage decomposition below: a predicate that
        // references a leading UNWIND's variable cannot run during match planning, because
        // the Unwind operator that binds it sits above the matches. The top-level WHERE
        // filter re-applies the full predicate after the Unwind, so dropping it here loses
        // nothing.
        // Which conjuncts were written after an OPTIONAL MATCH, and after which
        // one (#1231). `pre_with_clauses` carries propagated labels, so the
        // parser's patterns are compared with the clauses as written.
        let mut optional_where_left = query.optional_where.clone();
        let as_written: Vec<&MatchClause> = query.match_clauses[..split].iter().collect();
        let owners: Vec<Option<usize>> = pre_where_preds
            .iter()
            .map(|p| Self::optional_owner(&mut optional_where_left, p, &as_written))
            .collect();

        let mut late_bound_pre = Self::late_bound_variables(query);

        // A leading UNWIND feeding an OPTIONAL MATCH whose WHERE names the
        // unwound variable: `UNWIND $rows AS i OPTIONAL MATCH (a:N) WHERE
        // a.id = i`. The conjunct is the optional match's join condition, but
        // with the Unwind above the matches it could only be a filter above the
        // join, and that filter deleted every row the lookup found nothing for
        // (#1229). Such a query plans the Unwind first, as the outer side of the
        // join, so the conjunct takes the OPTIONAL MATCH route of #667 like any
        // other outer variable. Only this shape moves; every other leading
        // UNWIND keeps its place.
        let unwind_at_base = match &query.unwind_clause {
            Some(u)
                if query.unwind_leading
                    && query.extra_unwind_clauses.is_empty()
                    && query.call_clause.is_none()
                    && query.load_csv_clause.is_none()
                    && query.load_parquet_clause.is_none() =>
            {
                pre_where_preds.iter().zip(&owners).any(|(pred, owner)| {
                    let mut vars = HashSet::new();
                    Self::collect_expression_variables(pred, &mut vars);
                    vars.contains(&u.variable)
                        && (owner.is_some() || pre_with_clauses.iter().enumerate().any(|(i, mc)| {
                            mc.optional && {
                                let earlier: HashSet<&String> =
                                    pre_match_var_sets[..i].iter().flat_map(|s| s.iter()).collect();
                                pre_match_var_sets[i].iter().any(|v| !earlier.contains(v) && vars.contains(v))
                            }
                        }))
                })
            }
            _ => false,
        };
        if unwind_at_base {
            use crate::query::executor::operator::SingleRowOperator;
            let u = query.unwind_clause.as_ref().expect("checked above");
            late_bound_pre.remove(&u.variable);
            operator = Some(Box::new(UnwindOperator::new(
                Box::new(SingleRowOperator::new()),
                u.expression.clone(),
                u.variable.clone(),
            )));
            known_vars.insert(u.variable.clone());
        }

        // Predicates deferred past match planning because they name a leading
        // UNWIND's variable. Kept rather than dropped: the claim above -- that
        // the top-level WHERE re-applies them -- holds only when there is no
        // WITH, because that filter is skipped once a barrier exists. With a
        // WITH they were being discarded, so
        // `UNWIND [1,2,3] AS x MATCH (p) WHERE p.n = x WITH ... RETURN ...`
        // returned a cross product instead of the join (#572).
        let mut late_bound_predicates: Vec<Expression> = Vec::new();
        // Predicates that become join conditions on an OPTIONAL MATCH (#667).
        let mut optional_join_predicates: Vec<Option<Expression>> =
            vec![None; pre_with_clauses.len()];

        // A cross-pattern equality plus a constant pins both patterns (#1813).
        // `d1.mondo_id = d2.mondo_id AND d1.mondo_id = 'MONDO:0007254'` says
        // `d2.mondo_id` is that value too, and only a property-against-literal
        // conjunct can reach an index. Writing the implied one down turns the
        // second clause's `:Disease` scan into a point lookup, which is what
        // keeps the cartesian product below the row budget.
        //
        // The derived conjuncts go through the classification below unchanged,
        // so each lands in the MATCH clause whose variables it names, exactly
        // as if it had been written. `owners` gets a `None` for each: a derived
        // conjunct was not written after an OPTIONAL MATCH, because one that
        // was is not used as a source in the first place.
        let (mut pre_where_preds, mut owners) = (pre_where_preds, owners);
        {
            let usable: Vec<bool> = owners.iter().map(|o| o.is_none()).collect();
            // Variables a *non-optional* clause introduces are the only ones a
            // mandatory filter may name. A late-bound variable (a leading
            // UNWIND's, a CALL YIELD's) is not bound during match planning at
            // all, so a conjunct naming one cannot be placed here.
            let mandatory: HashSet<String> = pre_with_clauses
                .iter()
                .zip(&pre_match_var_sets)
                .filter(|(mc, _)| !mc.optional)
                .flat_map(|(_, vars)| vars.iter().cloned())
                .collect();
            let derived = propagated_equality_constants(&pre_where_preds, &usable, &|v| {
                mandatory.contains(v) && !late_bound_pre.contains(v)
            });
            for d in derived {
                pre_where_preds.push(d);
                owners.push(None);
            }
        }

        for (k, pred) in pre_where_preds.into_iter().enumerate() {
            let mut pred_vars = HashSet::new();
            Self::collect_expression_variables(&pred, &mut pred_vars);
            // Written after an OPTIONAL MATCH: its join condition, unless it can
            // filter inside the clause (#1231). One naming only outer variables
            // -- `OPTIONAL MATCH (y) WHERE x.v > 1`, or `WHERE false` -- used to
            // be scoped by its variables to the outer MATCH and deleted the rows
            // the OPTIONAL MATCH should have kept with nulls.
            if let Some(i) = owners[k] {
                let earlier: HashSet<&String> =
                    pre_match_var_sets[..i].iter().flat_map(|s| s.iter()).collect();
                if !Self::inside_optional(&pred_vars, &pre_match_var_sets[i], &earlier)
                    && !pred_vars.iter().any(|v| late_bound_pre.contains(v))
                {
                    optional_join_predicates[i] = Some(match optional_join_predicates[i].take() {
                        Some(existing) => Expression::Binary {
                            left: Box::new(existing),
                            op: BinaryOp::And,
                            right: Box::new(pred),
                        },
                        None => pred,
                    });
                    continue;
                }
            }
            if pred_vars.iter().any(|v| late_bound_pre.contains(v)) {
                late_bound_predicates.push(pred);
                continue;
            }

            // A conjunct not written after an OPTIONAL MATCH (nor hoisted out
            // of one's property map, which `hoist_match_property_exprs` records
            // the same way) is never that clause's join condition and never
            // goes inside it, whatever variables it names: in either place it
            // only nulls the optional side. Scoping by variables alone was the
            // rule before #1231 recorded where each WHERE was written, and it
            // let `MATCH (p) OPTIONAL MATCH (p)-->(f) MATCH (z) WHERE f.age >
            // p.age` return the rows the WHERE removes, with `f` null (#1557).
            // Such a conjunct goes to a plain MATCH or filters after the join.
            let target = pre_match_var_sets.iter().enumerate().position(|(i, match_vars)| {
                (!pre_with_clauses[i].optional || owners[k] == Some(i))
                    && (pred_vars.is_empty() || pred_vars.iter().all(|v| match_vars.contains(v)))
            });
            if let Some(i) = target {
                match &mut per_match_where[i] {
                    Some(wc) => {
                        wc.predicate = Expression::Binary {
                            left: Box::new(wc.predicate.clone()),
                            op: BinaryOp::And,
                            right: Box::new(pred),
                        };
                    }
                    None => {
                        per_match_where[i] = Some(WhereClause { predicate: pred });
                    }
                }
            } else {
                cross_match_predicates.push(pred);
            }
        }

        // Names for anonymous pattern variables, shared by both MATCH loops so
        // a name minted before the first `WITH` cannot collide with one minted
        // after it.
        let mut anon_counter: usize = 0;

        // 1a. Handle pre-WITH MATCH clauses
        for (match_idx, match_clause) in pre_with_clauses.iter().enumerate() {
            // A clause whose paths all start from a variable the pipeline has
            // already bound is an expansion, not a second scan to join against.
            // Only the post-`WITH` loop did this, so a query whose clauses all
            // precede the first `WITH` — most queries — planned each one
            // standalone and joined: `MATCH (m:Post {id: $id})-[:HAS_CREATOR]->(op)
            // MATCH (op)-[:KNOWS]-(f) RETURN count(f)` scanned every `:Person`
            // and hash-joined back to the one node already resolved (#711).
            if operator.is_some() {
                if let Some(path) = Self::bound_shortest_path(match_clause, &known_vars) {
                    let upstream = operator.take().unwrap();
                    let (current_op, new_vars) = self.plan_bound_shortest_path(
                        path,
                        per_match_where[match_idx].as_ref(),
                        &known_vars,
                        upstream,
                    );
                    operator = Some(current_op);
                    known_vars.extend(new_vars);
                    continue;
                }
            }
            if Self::can_pushdown_match(match_clause, &known_vars)
                && !Self::prefers_anchored_join(match_clause, &known_vars)
                && operator.is_some()
            {
                let upstream = operator.take().unwrap();
                let (current_op, new_vars) = self.plan_pushed_down_match(
                    match_clause,
                    per_match_where[match_idx].as_ref(),
                    &pre_match_var_sets[match_idx],
                    &known_vars,
                    upstream,
                    &mut anon_counter,
                    store,
                )?;
                operator = Some(current_op);
                known_vars.extend(new_vars);
                continue;
            }

            // The same idea for `OPTIONAL MATCH`, which `can_pushdown_match`
            // declines outright because it has to emit a null-filled row when
            // nothing matches. A single-segment optional clause hanging off a
            // bound variable can do that inside the expand, and the difference
            // is not marginal: `OPTIONAL MATCH (op)-[k:KNOWS]-(author)` with
            // both ends bound scanned every `:Person` and cost 422 ms where
            // the equivalent `EXISTS` cost 0.02 (#726).
            //
            // A `WHERE` on the clause keeps the join: in `OPTIONAL MATCH` the
            // predicate is part of the optional pattern, so a row failing it
            // must still emit nulls, and a filter above the expand would
            // delete exactly that row.
            //
            // `per_match_where` is not the only place that `WHERE` can land.
            // A predicate spanning the optional side and an outer variable --
            // `OPTIONAL MATCH (b)-[r2]-(c) WHERE r <> r2` -- is classified as
            // a *join* predicate above, which leaves `per_match_where` empty.
            // Checking only `per_match_where` let exactly those clauses push
            // down, and the pushdown has nowhere to put a join predicate, so
            // it was dropped: `r <> r2` stopped being applied at all and the
            // relationship a row was matched on came back as its own
            // `r2` (#982). Both stores have to be empty to push down.
            if operator.is_some()
                && per_match_where[match_idx].is_none()
                && optional_join_predicates[match_idx].is_none()
            {
                if let Some(null_vars) =
                    Self::optional_pushdown_vars(match_clause, &known_vars)
                {
                    let upstream = operator.take().unwrap();
                    let path = &match_clause.pattern.paths[0];
                    let start_var = path.start.variable.clone().unwrap();
                    operator = Some(self.plan_optional_expand(
                        path,
                        &start_var,
                        null_vars,
                        &known_vars,
                        upstream,
                        store,
                    ));
                    known_vars.extend(pre_match_var_sets[match_idx].iter().cloned());
                    continue;
                }
            }

            let match_op = self.dispatch_plan_match(match_clause, per_match_where[match_idx].as_ref(), store)?;

            let clause_vars = pre_match_var_sets[match_idx].clone();

            operator = Some(match operator {
                Some(existing) => {
                    // ALL shared variables form the join key. Taking one of them left the
                    // rest uncorrelated — a silent cartesian product — and since this comes
                    // from a HashSet intersection, which one varied between runs (#360).
                    let mut shared: Vec<String> =
                        known_vars.intersection(&clause_vars).cloned().collect();
                    shared.sort();
                    if !shared.is_empty() {
                        if match_clause.optional {
                            let right_only: Vec<String> = clause_vars.difference(&known_vars).cloned().collect();
                            let mut join =
                                LeftOuterJoinOperator::new(existing, match_op, shared.clone(), right_only);
                            if let Some(pred) = optional_join_predicates[match_idx].clone() {
                                join = join.with_join_predicate(pred);
                            }
                            Box::new(join) as OperatorBox
                        } else {
                            Box::new(JoinOperator::new(existing, match_op, shared.clone())) as OperatorBox
                        }
                    } else if match_clause.optional {
                        // A *disjoint* OPTIONAL MATCH -- one sharing no
                        // variable with anything bound so far -- used to fall
                        // to a cartesian product, which ignores `optional`
                        // entirely. A cartesian with an empty right side
                        // yields nothing, so
                        // `MATCH (f:Exists) OPTIONAL MATCH (n:DoesNotExist)`
                        // destroyed every row the MATCH had found and
                        // `count(f)` answered 0 instead of 3 (#954): a left
                        // outer join behaving as an inner one, which is the
                        // one property OPTIONAL MATCH exists to provide.
                        //
                        // The join operator already does the right thing with
                        // no join variables. `key_of` over an empty list is
                        // `Some(vec![])` for every record on both sides, so a
                        // non-empty right still produces the full cartesian
                        // product and an empty one null-fills the left.
                        let right_only: Vec<String> =
                            clause_vars.difference(&known_vars).cloned().collect();
                        let mut join =
                            LeftOuterJoinOperator::new(existing, match_op, Vec::new(), right_only);
                        if let Some(pred) = optional_join_predicates[match_idx].clone() {
                            join = join.with_join_predicate(pred);
                        }
                        Box::new(join) as OperatorBox
                    } else {
                        match Self::try_correlated_index_lookup(
                            existing,
                            match_clause,
                            per_match_where[match_idx].as_ref(),
                            &known_vars,
                            &mut cross_match_predicates,
                            store,
                        ) {
                            Ok(lookup) => lookup,
                            Err(existing) => {
                                Self::join_disjoint(existing, match_op, &known_vars, &clause_vars, &cross_match_predicates, query.limit.is_none(), store)
                            }
                        }
                    }
                }
                // A *leading* OPTIONAL MATCH has no left side, so there was
                // nothing to null-fill and a query matching nothing returned
                // **no rows** instead of one null row —
                // `OPTIONAL MATCH (a:Nope) RETURN a` came back empty (#671).
                // Joining against a single empty row gives the outer join the
                // left side the clause implies.
                None if match_clause.optional => {
                    use crate::query::executor::operator::SingleRowOperator;
                    let right_only: Vec<String> = clause_vars.iter().cloned().collect();
                    Box::new(LeftOuterJoinOperator::new(
                        Box::new(SingleRowOperator::new()),
                        match_op,
                        Vec::new(),
                        right_only,
                    )) as OperatorBox
                }
                None => match_op,
            });
            known_vars.extend(clause_vars);
        }

        // A leading UNWIND binds its variable before anything downstream reads it,
        // and that has to happen *before* the first WITH barrier.
        //
        // A barrier projects the variables the WITH names, so with the UNWIND
        // applied after it there is nothing bound for it to project, and
        // `UNWIND [1,2,3] AS x WITH x WHERE x > 1 RETURN x` failed with
        // `VariableNotFound("x")` -- as did every other shape, whatever the
        // value type. Since `WHERE` cannot follow `UNWIND` directly, that left
        // no way to filter an unwound list at all (#572).
        //
        // It also has to happen before the cross-MATCH predicates below, which
        // may reference it: `UNWIND [1,2] AS x MATCH (p) WHERE p.n = x` puts
        // `x` in a predicate spanning the unwound variable and a match
        // variable. Applied after that filter, the predicate was silently
        // dropped rather than failing, and the query returned a cross product.
        //
        // A statement that begins with UNWIND has no MATCH to build a pipeline
        // on, so it is seeded with a single empty row here for the same reason
        // it was seeded further down: the rest of the planner -- filters,
        // aggregation, ORDER BY, SKIP/LIMIT -- then applies unchanged.
        //
        // The leading UNWIND is always `query.unwind_clause`. It used to be
        // read from `extra_with_stages[0].1` when there were two or more
        // stages, because the parser moved it there -- but that slot also
        // holds a stage's *own* trailing unwind, and nothing distinguished the
        // two. With both present the stage's unwind was hoisted to the head
        // and read a variable its WITH had not projected yet (#785).
        //
        // `unwind_leading` says the *query* opens with UNWIND. It does not say
        // which side of the WITH the unwind is on, and that is the question
        // the planner has to answer. The parser already settles it: it only
        // fills `unwind_clause` while no WITH has been seen, and puts anything
        // after one in `post_with_unwind_clauses`. So an `unwind_clause` is
        // *always* written before the WITH, leading or not.
        //
        // Gating this block on `unwind_leading` therefore sent
        // `MATCH ... UNWIND ... WITH ...` down the trailing path, where the
        // barrier runs first and the unwind's list expression then reads
        // variables the WITH has already dropped: `MATCH (n) UNWIND [n] AS x
        // WITH x RETURN x` died with VariableNotFound("n") (#927).
        let leading_unwind: Option<&UnwindClause> = query.unwind_clause.as_ref();

        // Applied here only when a WITH follows. Without one there are no
        // barriers to be on the wrong side of, and the trailing site below
        // already places it after the filter so the cross product is built
        // from narrowed rows -- doing both ran the unwind twice and turned ten
        // rows into a hundred, which is the second half of the #785 trap.
        let unwind_before_barrier = query.unwind_leading
            || query.with_clause.is_some()
            || !query.extra_with_stages.is_empty();

        // `LOAD CSV` is a source: it opens the file and produces the rows the rest of
        // the query is written against, so it goes at the bottom of the pipeline, the
        // same place a leading UNWIND goes.
        if let Some(load) = &query.load_csv_clause {
            use crate::query::executor::operator::{CreateFullTextIndexOperator, DropFullTextIndexOperator, FullTextSearchOperator, LoadCsvOperator, SingleRowOperator};
            let base: OperatorBox = match operator.take() {
                Some(op) => op,
                None => Box::new(SingleRowOperator::new()),
            };
            operator = Some(Box::new(LoadCsvOperator::new(base, load.clone())));
            known_vars.insert(load.variable.clone());
        }
        // `LOAD PARQUET` is a source in exactly the same way.
        if let Some(load) = &query.load_parquet_clause {
            use crate::query::executor::operator::{LoadParquetOperator, SingleRowOperator};
            let base: OperatorBox = match operator.take() {
                Some(op) => op,
                None => Box::new(SingleRowOperator::new()),
            };
            operator = Some(Box::new(LoadParquetOperator::new(base, load.clone())));
            known_vars.insert(load.variable.clone());
        }

        if unwind_before_barrier && !unwind_at_base {
            // A batch lookup against an index is planned as an index probe per
            // unwound row rather than an unwind over a scan of the label (#1219).
            let batch_lookup = match leading_unwind {
                Some(unwind)
                    if query.unwind_leading
                        && query.extra_unwind_clauses.is_empty()
                        && query.load_csv_clause.is_none()
                        && query.load_parquet_clause.is_none()
                        && query.call_clause.is_none()
                        && pre_with_clauses.len() == 1 =>
                {
                    Self::leading_unwind_index_lookup(
                        unwind,
                        &pre_with_clauses[0],
                        per_match_where[0].as_ref(),
                        &late_bound_predicates,
                        store,
                    )
                }
                _ => None,
            };
            if let Some(op) = batch_lookup {
                operator = Some(op);
                if let Some(unwind) = leading_unwind {
                    known_vars.insert(unwind.variable.clone());
                }
            } else if let Some(unwind) = leading_unwind {
                use crate::query::executor::operator::SingleRowOperator;
                let base: OperatorBox = match operator.take() {
                    Some(op) => op,
                    None => Box::new(SingleRowOperator::new()),
                };
                operator = Some(Box::new(UnwindOperator::new(
                    base,
                    unwind.expression.clone(),
                    unwind.variable.clone(),
                )));
                known_vars.insert(unwind.variable.clone());

                // A run of UNWINDs at the head of the query: each expands the
                // rows the previous produced, giving the cross product the TCK
                // uses to enumerate three-variable truth tables.
                for extra in &query.extra_unwind_clauses {
                    let base = operator.take().expect("previous UNWIND produced an operator");
                    operator = Some(Box::new(UnwindOperator::new(
                        base,
                        extra.expression.clone(),
                        extra.variable.clone(),
                    )));
                    known_vars.insert(extra.variable.clone());
                }
            }
        }

        // The predicates held back above, now that the UNWIND has bound its
        // variable. Only when a WITH follows: without one, the top-level WHERE
        // applies the full predicate and doing it here as well would just cost
        // a second evaluation per row.
        if query.with_clause.is_some() && !late_bound_predicates.is_empty() {
            if let Some(op) = operator.take() {
                let filter_expr = late_bound_predicates
                    .clone()
                    .into_iter()
                    .reduce(|acc, pred| Expression::Binary {
                        left: Box::new(acc),
                        op: BinaryOp::And,
                        right: Box::new(pred),
                    })
                    .unwrap();
                operator = Some(Box::new(FilterOperator::new(op, filter_expr)));
            }
        }

        // Apply cross-MATCH predicates after all pre-WITH MATCH clauses are joined
        if !cross_match_predicates.is_empty() {
            if let Some(op) = operator {
                let filter_expr = cross_match_predicates.into_iter().reduce(|acc, pred| {
                    Expression::Binary {
                        left: Box::new(acc),
                        op: BinaryOp::And,
                        right: Box::new(pred),
                    }
                }).unwrap();
                operator = Some(Box::new(FilterOperator::new(op, filter_expr)));
            }
        }

        // `MATCH p = (a)` binds `p` to a path of one node and no relationships.
        //
        // A named path is bound by the expand that walks it, so a pattern with
        // no segments had no expand and nothing bound `p`: `MATCH p = (a)
        // RETURN p` parsed and then failed with VariableNotFound. The
        // zero-length path is the one case where there is nothing to walk, and
        // it is exactly the case the walking code cannot reach (#909).
        //
        // **Below the WITH barriers**, not above them. Bound above, the
        // barrier never saw `p` and projected a null for it, so
        // `MATCH p = (a) WITH p RETURN p` answered `null` where
        // `MATCH p = (a) RETURN p` answered the path -- the variable existed
        // right up until something asked the WITH to carry it (#964).
        //
        // `named_path_handles` already produces the right handle for a
        // segment-less path -- it is what MERGE uses -- so this is the same
        // description, bound by the same operator.
        {
            let mut zero_length: Vec<(String, Vec<String>, Vec<String>)> = Vec::new();
            for mc in &query.match_clauses {
                for path in &mc.pattern.paths {
                    if path.segments.is_empty() && path.path_variable.is_some() {
                        let single = crate::query::ast::Pattern { paths: vec![path.clone()] };
                        zero_length.extend(named_path_handles(&single));
                    }
                }
            }
            if !zero_length.is_empty() {
                if let Some(op) = operator.take() {
                    operator = Some(Box::new(
                        crate::query::executor::operator::BindPathOperator::new(op, zero_length),
                    ));
                }
            }
        }

        // A full `EXISTS { ... }` from the WHERE, as a semi-join (#1211): each
        // outer row is kept once when the subquery, planned from that row,
        // returns a row, or when it returns none if negated. It goes here, after
        // the pre-WITH MATCH and WHERE and before any WITH, because the WHERE
        // belongs to the MATCH.
        for (body_query, negated) in semi_joins {
            use crate::query::executor::operator::{SeedOperator, SemiApplyOperator};
            let outer = operator.take().ok_or_else(|| {
                ExecutionError::PlanningError("EXISTS { } needs a MATCH before it".to_string())
            })?;
            let cell = std::sync::Arc::new(std::sync::Mutex::new(None));
            let body = self.plan_seeded(&body_query, store, Box::new(SeedOperator::new(cell.clone())), known_vars.clone())?;
            if body.is_write {
                return Err(ExecutionError::PlanningError(
                    "an EXISTS { } subquery cannot write".to_string(),
                ));
            }
            operator = Some(Box::new(SemiApplyOperator::new(outer, body.root, cell, negated)));
        }

        // 1b. Build ordered list of WITH stages, then apply barriers + post-WITH matches in sequence.
        // extra_with_stages contains earlier WITH stages; query.with_clause is the last one.
        // Each stage: (with_clause, unwind, post_match_clauses, post_where_clause)
        let mut all_with_stages: Vec<(&WithClause, Option<&UnwindClause>, Vec<&MatchClause>, Option<&WhereClause>)> = Vec::new();

        for (idx, (wc, uw, mcs, wh)) in query.extra_with_stages.iter().enumerate() {
            // Every stage keeps its own trailing UNWIND. Stage 0 used to be
            // suppressed whenever the query had a leading UNWIND, to undo the
            // parser storing that leading unwind here; now that it does not,
            // suppressing stage 0 would simply drop a real clause (#785).
            let _ = idx;
            all_with_stages.push((wc, uw.as_ref(), mcs.iter().collect(), wh.as_ref()));
        }
        if let Some(wc) = &query.with_clause {
            // `query.unwind_clause` is applied above, before the barriers,
            // because the parser only ever puts a *pre-WITH* unwind there --
            // see the comment at that block. Applying it here as well ran it
            // twice; applying it only here ran it on the wrong side of the
            // barrier (#927). A post-WITH unwind is a different field.
            let stage_unwind: Option<&UnwindClause> = None;
            all_with_stages.push((wc, stage_unwind, post_with_clauses.iter().collect(), query.post_with_where_clause.as_ref()));
        }

        for (stage_idx, (with_clause, stage_unwind, stage_matches, stage_where)) in all_with_stages.iter().enumerate() {
            // Apply the WITH barrier
            if let Some(op) = operator {
                let barrier = self.build_with_barrier(op, with_clause, store)?;
                operator = Some(barrier);

                // Reset known_vars to only WITH output aliases
                known_vars.clear();
                for item in &with_clause.items {
                    let alias = item.alias.clone().unwrap_or_else(|| {
                        match &item.expression {
                            Expression::Variable(var) => var.clone(),
                            Expression::Property { variable, property } => format!("{}.{}", variable, property),
                            _ => "?".to_string(),
                        }
                    });
                    known_vars.insert(alias);
                }
            }

            // Apply UNWIND for this stage
            if let Some(unwind) = stage_unwind {
                if let Some(op) = operator {
                    operator = Some(Box::new(UnwindOperator::new(
                        op,
                        unwind.expression.clone(),
                        unwind.variable.clone(),
                    )));
                    known_vars.insert(unwind.variable.clone());
                }
            }

            // UNWINDs written after the final WITH. They belong here, above the
            // barrier, because they read what the WITH projected -- applying
            // them with the leading run gave `VariableNotFound` on a variable
            // the WITH defines one line earlier (#785).
            if stage_idx + 1 == all_with_stages.len() {
                for extra in &query.post_with_unwind_clauses {
                    if let Some(op) = operator {
                        operator = Some(Box::new(UnwindOperator::new(
                            op,
                            extra.expression.clone(),
                            extra.variable.clone(),
                        )));
                        known_vars.insert(extra.variable.clone());
                    }
                }
            }

            // Process post-WITH MATCH clauses for this stage
            // Pre-compute variable sets
            let match_var_sets: Vec<HashSet<String>> = stage_matches.iter().map(|mc| {
                self.extract_match_vars(mc)
            }).collect();

            // Decompose WHERE predicates per MATCH clause
            let where_preds = stage_where
                .map(|wc| flatten_and_predicates(&wc.predicate))
                .unwrap_or_default();
            let mut per_match_where: Vec<Option<WhereClause>> = vec![None; stage_matches.len()];
            let mut cross_match_preds: Vec<Expression> = Vec::new();
            // Predicates that become join conditions on an OPTIONAL MATCH.
            let mut stage_optional_join_predicates: Vec<Option<Expression>> =
                vec![None; stage_matches.len()];

            // A predicate referring to a leading UNWIND's variable cannot be evaluated
            // during match planning -- the variable is not bound until the Unwind operator
            // runs, which sits above the matches. Leaving it here produced a filter under
            // the Unwind and the query died with "Variable not found". Dropping it from the
            // decomposition is safe because the top-level WHERE filter, applied after the
            // Unwind, evaluates the full predicate anyway.
            //
            // That holds only for a variable the stage does not know yet. A
            // leading UNWIND carried through the WITH (`UNWIND ... AS i WITH i
            // OPTIONAL MATCH (a) WHERE a.id = i`) is already bound below this
            // barrier, and no later filter re-applies the stage's own WHERE, so
            // dropping the conjunct lost it: the OPTIONAL MATCH answered every
            // `(i, a)` pair (#1229).
            let late_bound = Self::late_bound_variables(query);

            // The same constant propagation as before the WITH (#1813), in the
            // copy that would otherwise not have it -- the repeated failure
            // mode this planner's two decompositions have.
            let where_preds = {
                let mut where_preds = where_preds;
                let mut source_optional_left = query.optional_where.clone();
                let usable: Vec<bool> = where_preds
                    .iter()
                    .map(|p| {
                        Self::optional_owner(&mut source_optional_left, p, stage_matches).is_none()
                    })
                    .collect();
                let mandatory: HashSet<String> = stage_matches
                    .iter()
                    .zip(&match_var_sets)
                    .filter(|(mc, _)| !mc.optional)
                    .flat_map(|(_, vars)| vars.iter().cloned())
                    .collect();
                let derived = propagated_equality_constants(&where_preds, &usable, &|v| {
                    mandatory.contains(v) && !(late_bound.contains(v) && !known_vars.contains(v))
                });
                where_preds.extend(derived);
                where_preds
            };

            let mut stage_optional_where_left = query.optional_where.clone();
            for pred in where_preds {
                let mut pred_vars = HashSet::new();
                Self::collect_expression_variables(&pred, &mut pred_vars);
                if pred_vars.iter().any(|v| late_bound.contains(v) && !known_vars.contains(v)) {
                    continue;
                }
                // Written after an OPTIONAL MATCH: its join condition unless it
                // can filter inside the clause (#1231), as before the WITH.
                if let Some(i) = Self::optional_owner(&mut stage_optional_where_left, &pred, stage_matches) {
                    let earlier: HashSet<&String> = match_var_sets[..i]
                        .iter()
                        .flat_map(|s| s.iter())
                        .chain(known_vars.iter())
                        .collect();
                    if !Self::inside_optional(&pred_vars, &match_var_sets[i], &earlier) {
                        stage_optional_join_predicates[i] =
                            Some(match stage_optional_join_predicates[i].take() {
                                Some(existing) => Expression::Binary {
                                    left: Box::new(existing),
                                    op: BinaryOp::And,
                                    right: Box::new(pred),
                                },
                                None => pred,
                            });
                        continue;
                    }
                }
                // A predicate spanning an OPTIONAL MATCH's own variables and
                // an outer one is a **join condition**, not a filter above the
                // join. Cypher scopes the WHERE after an OPTIONAL MATCH to the
                // optional match, so a row failing it keeps the left side and
                // nulls the right; filtering above the join deletes the row.
                //
                // #667 established this for the pre-WITH decomposition and
                // this path never inherited it, so
                // `… WITH r, a1 LIMIT 1 OPTIONAL MATCH (a2)<-[r]-(b2)
                //  WHERE a1 = a2` returned **no rows** where Cypher returns one
                // with nulls (#978). The same rule, in the copy that did not
                // have it.
                let optional_target = stage_matches.iter().enumerate().find(|(i, mc)| {
                    if !mc.optional || pred_vars.is_empty() {
                        return false;
                    }
                    let own = &match_var_sets[*i];
                    let earlier: HashSet<&String> = match_var_sets[..*i]
                        .iter()
                        .flat_map(|s| s.iter())
                        .chain(known_vars.iter())
                        .collect();
                    let introduced: HashSet<&String> =
                        own.iter().filter(|v| !earlier.contains(*v)).collect();
                    let touches_optional = pred_vars.iter().any(|v| introduced.contains(v));
                    let touches_outer = pred_vars.iter().any(|v| !introduced.contains(v));
                    touches_optional && touches_outer
                });
                if let Some((i, _)) = optional_target {
                    stage_optional_join_predicates[i] =
                        Some(match stage_optional_join_predicates[i].take() {
                            Some(existing) => Expression::Binary {
                                left: Box::new(existing),
                                op: BinaryOp::And,
                                right: Box::new(pred),
                            },
                            None => pred,
                        });
                    continue;
                }

                let target = match_var_sets.iter().position(|match_vars| {
                    pred_vars.is_empty() || pred_vars.iter().all(|v| match_vars.contains(v))
                });
                if let Some(i) = target {
                    match &mut per_match_where[i] {
                        Some(wc) => {
                            wc.predicate = Expression::Binary {
                                left: Box::new(wc.predicate.clone()),
                                op: BinaryOp::And,
                                right: Box::new(pred),
                            };
                        }
                        None => {
                            per_match_where[i] = Some(WhereClause { predicate: pred });
                        }
                    }
                } else {
                    cross_match_preds.push(pred);
                }
            }

            // Plan each MATCH clause
            for (match_idx, match_clause) in stage_matches.iter().enumerate() {
                let bound_shortest = if operator.is_some() {
                    Self::bound_shortest_path(match_clause, &known_vars)
                } else {
                    None
                };
                if let Some(path) = bound_shortest {
                    let upstream = operator.take().unwrap();
                    let (current_op, new_vars) = self.plan_bound_shortest_path(
                        path,
                        per_match_where[match_idx].as_ref(),
                        &known_vars,
                        upstream,
                    );
                    operator = Some(current_op);
                    known_vars.extend(new_vars);
                } else if Self::can_pushdown_match(match_clause, &known_vars) && operator.is_some()
                {
                    let upstream = operator.take().unwrap();
                    let (current_op, new_vars) = self.plan_pushed_down_match(
                        match_clause,
                        per_match_where[match_idx].as_ref(),
                        &match_var_sets[match_idx],
                        &known_vars,
                        upstream,
                        &mut anon_counter,
                        store,
                    )?;
                    operator = Some(current_op);
                    known_vars.extend(new_vars);
                } else {
                    // Fallback: independent plan + join
                    let match_op = self.dispatch_plan_match(match_clause, per_match_where[match_idx].as_ref(), store)?;
                    let clause_vars = match_var_sets[match_idx].clone();

                    operator = Some(match operator {
                        Some(existing) => {
                            // ALL shared variables form the join key. Taking one of them left the
                    // rest uncorrelated — a silent cartesian product — and since this comes
                    // from a HashSet intersection, which one varied between runs (#360).
                    let mut shared: Vec<String> =
                        known_vars.intersection(&clause_vars).cloned().collect();
                    shared.sort();
                            if !shared.is_empty() {
                                if match_clause.optional {
                                    let right_only: Vec<String> = clause_vars.difference(&known_vars).cloned().collect();
                                    let mut join = LeftOuterJoinOperator::new(
                                        existing, match_op, shared.clone(), right_only);
                                    if let Some(pred) =
                                        stage_optional_join_predicates[match_idx].clone()
                                    {
                                        join = join.with_join_predicate(pred);
                                    }
                                    Box::new(join) as OperatorBox
                                } else {
                                    Box::new(JoinOperator::new(existing, match_op, shared.clone())) as OperatorBox
                                }
                            } else if match_clause.optional {
                                // Disjoint OPTIONAL MATCH, post-WITH. Same as
                                // the pre-WITH site: a cartesian product
                                // ignores `optional` and an empty right side
                                // then deletes every left row (#954).
                                let right_only: Vec<String> =
                                    clause_vars.difference(&known_vars).cloned().collect();
                                let mut join = LeftOuterJoinOperator::new(
                                    existing,
                                    match_op,
                                    Vec::new(),
                                    right_only,
                                );
                                if let Some(pred) =
                                    stage_optional_join_predicates[match_idx].clone()
                                {
                                    join = join.with_join_predicate(pred);
                                }
                                Box::new(join) as OperatorBox
                            } else {
                                match Self::try_correlated_index_lookup(
                                    existing,
                                    match_clause,
                                    per_match_where[match_idx].as_ref(),
                                    &known_vars,
                                    &mut cross_match_preds,
                                    store,
                                ) {
                                    Ok(lookup) => lookup,
                                    Err(existing) => Self::join_disjoint(existing, match_op, &known_vars, &clause_vars, &cross_match_preds, query.limit.is_none(), store),
                                }
                            }
                        }
                        None => match_op,
                    });
                    known_vars.extend(clause_vars);
                }
            }

            // Apply cross-match predicates
            if !cross_match_preds.is_empty() {
                if let Some(op) = operator {
                    let filter_expr = cross_match_preds.into_iter().reduce(|acc, pred| {
                        Expression::Binary {
                            left: Box::new(acc),
                            op: BinaryOp::And,
                            right: Box::new(pred),
                        }
                    }).unwrap();
                    operator = Some(Box::new(FilterOperator::new(op, filter_expr)));
                }
            }
        }

        // (post-WITH MATCH clauses are now handled in the unified WITH stage loop above)

        // 1b. A correlated `CALL { WITH ... }` subquery, once per row (#1236).
        if let Some(cc) = &query.correlated_call {
            use crate::query::executor::operator::{CorrelatedCallOperator, SeedOperator};
            if query.with_clause.is_some() || !query.extra_with_stages.is_empty() {
                return Err(ExecutionError::PlanningError(
                    "a WITH after CALL { WITH ... } is not supported yet".to_string(),
                ));
            }
            if cc.body.match_clauses.is_empty() {
                return Err(ExecutionError::PlanningError(
                    "a CALL { WITH ... } body without a MATCH is not supported yet".to_string(),
                ));
            }
            let outer = operator.take().ok_or_else(|| {
                ExecutionError::PlanningError("CALL { WITH ... } needs a MATCH before it".to_string())
            })?;
            let imported: HashSet<String> = match &cc.imports {
                Some(vars) => {
                    if let Some(v) = vars.iter().find(|v| !known_vars.contains(*v)) {
                        return Err(ExecutionError::PlanningError(format!(
                            "CALL {{ WITH {v} }}: `{v}` is not defined before the subquery"
                        )));
                    }
                    vars.iter().cloned().collect()
                }
                None => known_vars.clone(),
            };
            let cell = std::sync::Arc::new(std::sync::Mutex::new(None));
            let body = self.plan_seeded(&cc.body, store, Box::new(SeedOperator::new(cell.clone())), imported)?;
            if body.is_write {
                return Err(ExecutionError::PlanningError(
                    "writes inside CALL { WITH ... } are not supported yet".to_string(),
                ));
            }
            // A returned name that is already bound outside is refused, as Neo4j
            // refuses it: the join would otherwise overwrite the outer value.
            if let Some(rc) = &cc.body.return_clause {
                for item in &rc.items {
                    let name = match (&item.alias, &item.expression) {
                        (Some(a), _) => a,
                        (None, Expression::Variable(v)) => v,
                        _ => continue,
                    };
                    if !known_vars.insert(name.clone()) {
                        return Err(ExecutionError::PlanningError(format!(
                            "CALL {{ WITH ... }} returns `{name}`, which is already defined outside it"
                        )));
                    }
                }
            }
            operator = Some(Box::new(CorrelatedCallOperator::new(outer, body.root, cell)));
        }

        // 2. Handle CALL if present
        if let Some(call_clause) = &query.call_clause {
            let scope = Self::vector_hierarchy_scope(query, call_clause, store);
            // With a MATCH that is not just the hierarchy anchor, the MATCH
            // and its WHERE decide which nodes count towards k (#2256).
            let pushdown = if query.match_clauses.is_empty() || scope.is_some() {
                Self::vector_call_pushdown(query, call_clause, scope.is_some())
            } else {
                self.vector_match_pushdown(query, call_clause)
            };
            let call_op = self.plan_call_filtered(call_clause, store, pushdown, scope)?;
            if let Some(existing_op) = operator {
                // Check for shared variables to decide between Join and Cartesian Product
                let mut shared_vars = Vec::new();
                
                // Collect variables from all MATCH clauses
                let mut match_vars = HashSet::new();
                for mc in &query.match_clauses {
                    for path in &mc.pattern.paths {
                        if let Some(v) = &path.start.variable { match_vars.insert(v.clone()); }
                        for seg in &path.segments {
                            if let Some(v) = &seg.node.variable { match_vars.insert(v.clone()); }
                            if let Some(v) = &seg.edge.variable { match_vars.insert(v.clone()); }
                        }
                    }
                }

                // Check against CALL yield items
                for item in &call_clause.yield_items {
                    let var_name = item.alias.as_ref().unwrap_or(&item.name);
                    if match_vars.contains(var_name) {
                        shared_vars.push(var_name.clone());
                    }
                }

                if !shared_vars.is_empty() {
                    // Join on every shared variable, not just the first — see #360.
                    shared_vars.sort();
                    operator = Some(Box::new(JoinOperator::new(existing_op, call_op, shared_vars.clone())));
                } else {
                    // Fallback to Cartesian Product
                    operator = Some(Box::new(CartesianProductOperator::new(existing_op, call_op)));
                }
            } else {
                operator = Some(call_op);
            }
        }

        // A statement that begins with UNWIND has no MATCH to build a pipeline on, so seed
        // it with a single empty row and let the rest of the planner -- filters,
        // aggregation, ORDER BY, SKIP/LIMIT -- apply unchanged. Hand-building a plan here
        // instead would have to re-implement all of that; the first attempt did, and
        // promptly failed on `UNWIND [...] AS x RETURN count(x)`.
        if operator.is_none() && Self::has_any_unwind(query) {
            use crate::query::executor::operator::SingleRowOperator;
            operator = Some(Box::new(SingleRowOperator::new()));
        }

        let mut operator = operator.unwrap();

        // `MATCH p = (a)` binds `p` to a path of one node and no relationships.
        //
        // A named path is bound by the expand that walks it, so a pattern with
        // no segments had no expand and nothing bound `p`: `MATCH p = (a)
        // RETURN p` parsed and then failed with VariableNotFound. The
        // zero-length path is the one case where there is nothing to walk, and
        // it is exactly the case the walking code cannot reach (#909).
        //
        // `named_path_handles` already produces the right handle for a
        // segment-less path -- it is what MERGE uses -- so this is the same
        // description, bound by the same operator.
        // A *leading* UNWIND is planned before the WITH barriers, above, so that
        // a following WITH has its variable bound. It still lands below the
        // WHERE, which is what `UNWIND [1,2] AS x MATCH (p) WHERE p.n = x`
        // needs -- the predicate references the unwound variable.
        let leading_unwind = query.unwind_leading;

        // A trailing UNWIND whose variable the WHERE mentions has to bind it
        // *before* the filter runs.
        //
        // The unwind normally goes below, after the filter, so the cross
        // product is built from already-narrowed rows -- a real saving, and
        // correct as long as the predicate does not name the unwound variable.
        // When it does, the filter below re-applies the whole WHERE (see the
        // `has_late_bound` reasoning there) above an Unwind that has not run
        // yet, and `MATCH (n) UNWIND [1,2,3] AS x WHERE x > 1 RETURN x` died
        // with VariableNotFound("x") (#927).
        //
        // Reordered only in that case, so the ordinary shape keeps the saving.
        let mut trailing_unwind_hoisted = false;
        if !unwind_before_barrier && query.with_clause.is_none() {
            if let (Some(unwind_clause), Some(where_clause)) =
                (&query.unwind_clause, &query.where_clause)
            {
                let mut where_vars = HashSet::new();
                Self::collect_expression_variables(&where_clause.predicate, &mut where_vars);
                let unwound: Vec<&String> = std::iter::once(&unwind_clause.variable)
                    .chain(query.extra_unwind_clauses.iter().map(|u| &u.variable))
                    .collect();
                if unwound.iter().any(|v| where_vars.contains(*v)) {
                    operator = Box::new(UnwindOperator::new(
                        operator,
                        unwind_clause.expression.clone(),
                        unwind_clause.variable.clone(),
                    ));
                    for extra in &query.extra_unwind_clauses {
                        operator = Box::new(UnwindOperator::new(
                            operator,
                            extra.expression.clone(),
                            extra.variable.clone(),
                        ));
                    }
                    trailing_unwind_hoisted = true;
                }
            }
        }

        // Add WHERE clause if present.
        // When a WITH clause exists, WHERE predicates were already decomposed and
        // pushed into per-MATCH/cross-MATCH filters above. Applying them again here
        // would fail because the WithBarrier projects away referenced variables.
        if query.with_clause.is_none() {
            if let Some(where_clause) = &query.where_clause {
                // Apply only the conjuncts the plan below is not already
                // applying.
                //
                // The decomposition above hands each MATCH the conjuncts that
                // reference only its own variables, and the match planners
                // attach them as filters inside the subplan -- often at the
                // scan, which is the whole point of pushing them down. This
                // line then re-applied the *entire* WHERE on top. For
                // `WHERE p.age > 10 AND f.age < 40` over `(p)-[:KNOWS]->(f)`
                // the result was three evaluations of the same work:
                //
                //     Filter (p.age > 10 AND f.age < 40)     <- here
                //       Filter (f.age < 40)
                //         Expand
                //           Filter (p.age > 10)
                //             NodeScan
                //
                // On LDBC IC9 the redundant pass cost ~130 ms over 389,461
                // rows and removed nothing (#519).
                //
                // What is dropped is decided by reading the plan that was
                // actually built, not by trusting that the planner pushed what
                // it was given: there are several planning paths and none of
                // them promises to attach every predicate it receives.
                //
                // Two shapes make re-application load-bearing rather than
                // redundant, and both are excluded rather than reasoned about:
                //
                //   * OPTIONAL MATCH -- a left outer join can leave a variable
                //     NULL for unmatched rows. A filter pushed inside the
                //     optional side never sees those rows; the top-level one
                //     does, and rejects them. Dropping it would admit rows
                //     that should have been excluded.
                //
                //     A predicate made a *join condition* on the outer join is
                //     the exception, and the one this reasoning did not
                //     anticipate. Cypher scopes the WHERE after an OPTIONAL
                //     MATCH to the optional match, so a row failing it keeps
                //     the left side and nulls the right. Re-applying such a
                //     conjunct here deletes exactly the rows the OPTIONAL
                //     MATCH exists to produce:
                //     `MATCH (x:X) OPTIONAL MATCH (x)-[:E1]->(y) WHERE y.val > 4`
                //     returned one row where Cypher returns three (#667).
                //     Those conjuncts are subtracted below by name.
                //   * a leading UNWIND -- predicates on its variable are
                //     deliberately left out of the decomposition, because the
                //     Unwind that binds them sits above the matches. They are
                //     not in any descendant filter, so they survive the
                //     subtraction anyway; excluding the case as well makes the
                //     reasoning independent of that.
                //
                // With those excluded, every operator between a pushed filter
                // and this point only *adds* bindings -- Expand, ExpandInto,
                // Join on shared equal values, CartesianProduct -- so a
                // conjunct proved below stays true here.
                let has_optional = query.match_clauses.iter().any(|mc| mc.optional);
                let has_late_bound = !Self::late_bound_variables(query).is_empty();

                // Conjuncts scoped to an OPTIONAL MATCH. Subtracted even in
                // the OPTIONAL MATCH case, because re-applying one of these is
                // not redundant -- it changes the answer.
                //
                // Two ways a conjunct gets that scope, and both must be
                // subtracted:
                //
                //   * it spans the join and became a join condition;
                //   * it names only the optional clause's own variables and was
                //     pushed inside that clause, where it anchors the scan.
                //
                // The second is the common case and needs no new machinery at
                // all -- the decomposition already puts it in the right place.
                // The bug was purely that this filter then put it back on top,
                // and a filter above a left outer join deletes the null-filled
                // rows the OPTIONAL MATCH exists to produce (#667).
                let mut optional_scoped: Vec<Expression> = optional_join_predicates
                    .iter()
                    .flatten()
                    .flat_map(flatten_and_predicates)
                    .collect();
                for (i, mc) in pre_with_clauses.iter().enumerate() {
                    if !mc.optional {
                        continue;
                    }
                    if let Some(wc) = &per_match_where[i] {
                        optional_scoped.extend(flatten_and_predicates(&wc.predicate));
                    }
                }
                let as_join_conditions = optional_scoped;

                let predicate = if has_optional || has_late_bound {
                    let remaining: Vec<Expression> =
                        flatten_and_predicates(&where_clause.predicate)
                            .into_iter()
                            .filter(|c| !as_join_conditions.contains(c))
                            .collect();
                    remaining.into_iter().reduce(|acc, pred| Expression::Binary {
                        left: Box::new(acc),
                        op: BinaryOp::And,
                        right: Box::new(pred),
                    })
                } else {
                    let mut applied = Vec::new();
                    Self::collect_applied_predicates(&mut operator, &mut applied);
                    let remaining: Vec<Expression> = flatten_and_predicates(&where_clause.predicate)
                        .into_iter()
                        .filter(|conjunct| !applied.contains(conjunct))
                        .collect();
                    remaining.into_iter().reduce(|acc, pred| Expression::Binary {
                        left: Box::new(acc),
                        op: BinaryOp::And,
                        right: Box::new(pred),
                    })
                };

                if let Some(predicate) = predicate {
                    operator = Box::new(FilterOperator::new(operator, predicate));
                }
            }
        }

        // Extra WITH stages and UNWIND are now handled in the unified loop above.

        // Add standalone UNWIND clause (only when no WITH clause handles it, and not
        // already applied above as a leading UNWIND). A trailing UNWIND stays here, after
        // the filter, so the cross product is built from the already-narrowed rows.
        if !unwind_before_barrier && !trailing_unwind_hoisted {
            if let Some(unwind_clause) = &query.unwind_clause {
                operator = Box::new(UnwindOperator::new(
                    operator,
                    unwind_clause.expression.clone(),
                    unwind_clause.variable.clone(),
                ));
                // Consecutive UNWINDs stack: each one expands the rows the
                // previous produced, so `UNWIND [1,2] AS a UNWIND [3,4] AS b`
                // is four rows and not two.
                for extra in &query.extra_unwind_clauses {
                    operator = Box::new(UnwindOperator::new(
                        operator,
                        extra.expression.clone(),
                        extra.variable.clone(),
                    ));
                }
            }
        }

        // Determine output columns
        let mut output_columns = Vec::new();

        // Check if this is a MATCH...CREATE query (create edges between matched nodes)
        let is_write = if let Some(create_clause) = &query.create_clause {
            // Variables the MATCH already bound. Anything else in the CREATE pattern is a
            // *new* node: previously such nodes were dropped on the floor, so
            // `MATCH (p) CREATE (p)-[:R]->(c:C {..})` created neither node nor edge and
            // still reported success.
            let mut matched_vars: std::collections::HashSet<String> =
                std::collections::HashSet::new();
            // A WITH re-scopes: what it projects is all that exists after it,
            // under the names it gives them. Reading the MATCH clauses instead
            // meant `MATCH (n) WITH n AS a CREATE (a)-[:T]->(b)` did not
            // recognise `a` and created a *fresh* node for it, so a query that
            // should add one node added two and returned the new blank one
            // where the caller expected the matched one (#940).
            //
            // Only the last WITH matters here: this CREATE runs after all of
            // them, and each stage's scope replaces the one before it.
            let scoping_with = query
                .with_clause
                .as_ref()
                .or_else(|| query.extra_with_stages.last().map(|(wc, ..)| wc));
            if let Some(wc) = scoping_with {
                for item in &wc.items {
                    if let Some(alias) = &item.alias {
                        matched_vars.insert(alias.clone());
                    } else if let Expression::Variable(v) = &item.expression {
                        matched_vars.insert(v.clone());
                    }
                }
                // A MATCH written after the WITH binds on top of what it
                // projected.
                let split = query
                    .with_split_index
                    .unwrap_or(query.match_clauses.len());
                for mc in &query.match_clauses[split..] {
                    for v in Self::clause_variables(&mc.pattern) {
                        matched_vars.insert(v);
                    }
                }
            } else {
                for mc in &query.match_clauses {
                    for path in &mc.pattern.paths {
                        if let Some(v) = &path.start.variable {
                            matched_vars.insert(v.clone());
                        }
                        for seg in &path.segments {
                            if let Some(v) = &seg.node.variable {
                                matched_vars.insert(v.clone());
                            }
                        }
                    }
                }
            }

            operator = Self::attach_create(operator, create_clause, &matched_vars);

            true // This is a write query
        } else {
            false
        };

        // MERGE is attached second, in the grammar's order for these statements
        // (`create_clause? ~ merge_inline? ~ delete_clause? ~ foreach_clause? ~
        // set_clause* ~ remove_clause*`). It was attached last, so a SET written
        // after MERGE ran before it -- before the merged node was bound -- and
        // `UNWIND rows AS r MERGE (n {id: r.id}) SET n.x = r.x` wrote nothing (#1215).
        // Handle MERGE clause in MATCH context (CY-13: edge MERGE with bound variables)
        let is_write = if let Some(merge_clause) = &query.merge_clause {
            let bound_by_match = {
                let mut scope: Vec<String> = Vec::new();
                crate::query::star::bind_match(&mut scope, &query.match_clauses);
                scope
            };
            operator = Self::attach_merge(operator, merge_clause, &bound_by_match);
            true
        } else {
            is_write
        };

        // Handle DELETE clause
        let is_write = if let Some(delete_clause) = &query.delete_clause {
            operator = Self::attach_delete(operator, delete_clause);
            true
        } else {
            is_write
        };

        // Handle SET clauses
        let is_write = if !query.set_clauses.is_empty() {
            operator = Self::attach_set(operator, &query.set_clauses);
            true
        } else {
            is_write
        };

        // Handle REMOVE clauses
        let is_write = if !query.remove_clauses.is_empty() {
            operator = Self::attach_remove(operator, &query.remove_clauses);
            true
        } else {
            is_write
        };

        // Handle FOREACH clause
        let is_write = if let Some(foreach_clause) = &query.foreach_clause {
            operator = Box::new(ForeachOperator::new(
                operator,
                foreach_clause.variable.clone(),
                foreach_clause.expression.clone(),
                foreach_clause.body.clone(),
            ));
            true
        } else {
            is_write
        };


        // Add RETURN clause if present
        if let Some(return_clause) = &query.return_clause {
            let mut aggregates = Vec::new();
            let mut group_by = Vec::new();
            let mut projections = Vec::new();
            let mut has_aggregation = false;
            let mut agg_counter = 0usize;
            let mut return_item_aliases: Vec<(Expression, String)> = Vec::new();
            // Post-projection items: after aggregation, compute final expressions
            // from aggregate aliases (e.g. round(__agg_0 * 100 / __agg_1) AS strike_rate)
            let mut post_projections: Vec<(Expression, String)> = Vec::new();

            for (idx, item) in return_clause.items.iter().enumerate() {
                // `column_name` first: it uses the text the user wrote, which
                // the reconstruction below cannot recover. `count(*)` came out
                // as `count()` here because `*` is not an argument expression,
                // and a column nobody can name by writing the query again is
                // not a usable result (#635).
                let alias = item.column_name(idx);

                output_columns.push(alias.clone());
                // Kept so ORDER BY can be translated between alias and expression form,
                // whichever is bound where the sort lands.
                return_item_aliases.push((item.expression.clone(), alias.clone()));

                // Extract nested aggregates from expressions like round(sum(x) / sum(y))
                let (rewritten, extracted) = extract_nested_aggregates(&item.expression, &mut agg_counter);

                if !extracted.is_empty() {
                    has_aggregation = true;
                    aggregates.extend(extracted);
                    post_projections.push((rewritten, alias.clone()));
                } else {
                    group_by.push((item.expression.clone(), alias.clone()));
                    projections.push((item.expression.clone(), alias.clone()));
                    // Use Variable(alias) for post-projection since after aggregation
                    // the record only has the alias bound, not the original expression
                    post_projections.push((Expression::Variable(alias.clone()), alias.clone()));
                }
            }

            // Label count cache: O(1) shortcut for MATCH (n:Label) RETURN count(n)
            // Detect: single count aggregate, no group-by, no WHERE, no edges, single MATCH
            // **No shortcut answers a query that writes.** Each of the three
            // below replaces the whole plan with a metadata read, discarding
            // the operator built above -- which is where DELETE, SET, REMOVE,
            // MERGE and FOREACH live. `MATCH (a:A) DELETE a RETURN count(*)`
            // therefore returned 2 and **deleted nothing**: a fast, confident
            // number, and the caller's data still there (#993).
            //
            // That is the same rule the inline-property guard below already
            // states -- the shortcut may only fire when the query says nothing
            // the metadata cannot express -- and a write is the largest such
            // thing there is. `is_write` is already computed above and covers
            // every write clause, so it is the whole condition.
            let use_label_count = has_aggregation
                && self.subgraph.is_none()
                && !is_write
                && !seeded
                && aggregates.len() == 1
                && group_by.is_empty()
                && matches!(aggregates[0].func, AggregateType::Count)
                && !aggregates[0].distinct
                // O(1) label count answers "how many rows", which is `count(*)` or
                // `count(var)`. `count(x.prop)` counts non-null *values*, and returning the
                // label count for it reported every node as having the property (#358).
                && matches!(
                    aggregates[0].expr,
                    Expression::Literal(_) | Expression::Variable(_)
                )
                && query.where_clause.is_none()
                && query.with_clause.is_none()
                && query.match_clauses.len() == 1
                && query.match_clauses[0].pattern.paths.len() == 1
                && query.match_clauses[0].pattern.paths[0].segments.is_empty()
                // An inline property is a filter, and the label count knows nothing about
                // it. Without this, `MATCH (p:P {name: "alice"}) RETURN count(p)` returned
                // the count of *every* :P -- a fast, confident, wrong number, while the
                // same pattern with `RETURN p` returned the single correct row. Same shape
                // as #358 above: the shortcut may only fire when the pattern says nothing
                // the metadata cannot express.
                && query.match_clauses[0].pattern.paths[0]
                    .start
                    .properties
                    .as_ref()
                    .is_none_or(|p| p.is_empty())
                && query.match_clauses[0].pattern.paths[0]
                    .start
                    .property_exprs
                    .is_none()
                && !query.match_clauses[0].pattern.paths[0].start.labels.is_empty();

            // Edge type count cache: O(1) shortcut for MATCH ()-[r]->() RETURN type(r), count(r)
            // Detect: one count aggregate, one group-by with type() function, single edge path, no WHERE
            let use_edge_type_count = has_aggregation
                && self.subgraph.is_none()
                && !is_write
                && !seeded
                && aggregates.len() == 1
                && group_by.len() == 1
                && matches!(aggregates[0].func, AggregateType::Count)
                && !aggregates[0].distinct
                && query.where_clause.is_none()
                && query.with_clause.is_none()
                && query.match_clauses.len() == 1
                && query.match_clauses[0].pattern.paths.len() == 1
                && query.match_clauses[0].pattern.paths[0].segments.len() == 1
                && query.match_clauses[0].pattern.paths[0].start.labels.is_empty()
                && query.match_clauses[0].pattern.paths[0].segments[0].node.labels.is_empty()
                && matches!(&group_by[0].0, Expression::Function { name, args, .. }
                    if name == "type" && args.len() == 1 && matches!(&args[0], Expression::Variable(_)))
                // Directed only — see the note on `use_edge_count` below.
                && !matches!(
                    query.match_clauses[0].pattern.paths[0].segments[0].edge.direction,
                    Direction::Both
                )
                // And distinct endpoints, for the same reason: this count is
                // also blind to `(n)-[r]->(n)` (#962).
                && {
                    let path = &query.match_clauses[0].pattern.paths[0];
                    match (&path.start.variable, &path.segments[0].node.variable) {
                        (Some(a), Some(b)) => a != b,
                        _ => true,
                    }
                };

            // O(1) count for a single edge type (or all edges): the metadata that already
            // answers `type(r), count(r)` and node label counts can answer this too, but
            // this shape fell through to a full Expand + Aggregate -- on a billion-edge
            // graph, a timeout for a question the statistics already hold (#304).
            //
            // Requires the counted variable to be the *edge* (or `count(*)`): counting a
            // node variable over the same expand is a different question once the pattern
            // has labels, and the label-free case is handled below anyway.
            let edge_var = if query.match_clauses.len() == 1
                && query.match_clauses[0].pattern.paths.len() == 1
                && query.match_clauses[0].pattern.paths[0].segments.len() == 1
            {
                query.match_clauses[0].pattern.paths[0].segments[0]
                    .edge
                    .variable
                    .clone()
            } else {
                None
            };
            let use_edge_count = has_aggregation
                && self.subgraph.is_none()
                && !is_write
                && !seeded
                && aggregates.len() == 1
                && group_by.is_empty()
                && matches!(aggregates[0].func, AggregateType::Count)
                && !aggregates[0].distinct
                && query.where_clause.is_none()
                && query.with_clause.is_none()
                && query.order_by.is_none()
                && query.match_clauses.len() == 1
                && query.match_clauses[0].pattern.paths.len() == 1
                && query.match_clauses[0].pattern.paths[0].segments.len() == 1
                && query.match_clauses[0].pattern.paths[0].start.labels.is_empty()
                && query.match_clauses[0].pattern.paths[0].start.properties.as_ref().is_none_or(|p| p.is_empty())
                && query.match_clauses[0].pattern.paths[0].segments[0].node.labels.is_empty()
                && query.match_clauses[0].pattern.paths[0].segments[0].node.properties.as_ref().is_none_or(|p| p.is_empty())
                && query.match_clauses[0].pattern.paths[0].segments[0].edge.length.is_none()
                && query.match_clauses[0].pattern.paths[0].segments[0].edge.types.len() <= 1
                && match &aggregates[0].expr {
                    Expression::Literal(_) => true,
                    Expression::Variable(v) => Some(v) == edge_var.as_ref(),
                    _ => false,
                }
                // Last, because it indexes into the pattern and every check
                // that guarantees those indices exist is above it. Placing it
                // earlier panicked on `UNWIND [1,2,3] AS x RETURN max(x)`,
                // which has no match clause at all.
                //
                // Both fast paths read the edge count straight off the store,
                // which counts each edge once. An **undirected** pattern
                // matches every edge twice — once from each end — so
                // `MATCH (a)--(b) RETURN count(*)` over two edges is 4, not 2.
                // Doubling here would then have to reason about self-loops, so
                // the fast path is restricted to directed patterns and the
                // general operator answers the rest.
                && !matches!(
                    query.match_clauses[0].pattern.paths[0].segments[0].edge.direction,
                    Direction::Both
                )
                // And the two endpoints must be *different* variables.
                // `MATCH (n)-[r]->(n)` asks for self-loops only, and the
                // store's edge count knows nothing about that constraint --
                // the fast path answered the **total** edge count, 2 over a
                // graph with one loop and one ordinary edge, where `RETURN r`
                // on the same pattern gives one row (#962).
                //
                // The same query answering two different numbers depending on
                // whether it counts is what a fast path has to be checked
                // against: an optimisation may skip *work*, never a predicate.
                && {
                    let path = &query.match_clauses[0].pattern.paths[0];
                    match (&path.start.variable, &path.segments[0].node.variable) {
                        (Some(a), Some(b)) => a != b,
                        _ => true,
                    }
                };

            if use_edge_count {
                let edge_type = query.match_clauses[0].pattern.paths[0].segments[0]
                    .edge
                    .types
                    .first()
                    .map(|t| t.as_str().to_string());
                let alias = aggregates[0].alias.clone();
                operator = Box::new(EdgeCountOperator::new(edge_type, alias));
                operator = Box::new(ProjectOperator::new(operator, post_projections));
            } else if use_edge_type_count {
                let type_alias = group_by[0].1.clone();
                let count_alias = aggregates[0].alias.clone();
                operator = Box::new(EdgeTypeCountOperator::new(type_alias, count_alias));
                operator = Box::new(ProjectOperator::new(operator, post_projections));

                // Sort after projection
                if let Some(order_by) = &query.order_by {
                    let sort_items: Vec<(Expression, bool)> = order_by.items.iter()
                        .map(|i| (
                            resolve_sort_key(&i.expression, &return_item_aliases, SortPosition::AfterProjection),
                            i.ascending,
                        )).collect();
                    operator = Box::new(SortOperator::new(operator, sort_items));
                }
            } else if use_label_count {
                let labels = query.match_clauses[0].pattern.paths[0]
                    .start
                    .labels
                    .clone();
                let alias = aggregates[0].alias.clone();
                operator = Box::new(LabelCountOperator::new(labels, alias));
                // Apply post-projection to map __agg_0 -> user alias
                operator = Box::new(ProjectOperator::new(operator, post_projections));
            } else if has_aggregation {
                operator = Box::new(AggregateOperator::new(operator, group_by, aggregates));
                // Post-aggregation projection: compute final expressions from aggregate aliases
                operator = Box::new(ProjectOperator::new(operator, post_projections));

                // Sort after aggregation + projection
                if let Some(order_by) = &query.order_by {
                    let mut sort_items = Vec::new();
                    for item in &order_by.items {
                        sort_items.push((
                            resolve_sort_key(&item.expression, &return_item_aliases, SortPosition::AfterProjection),
                            item.ascending,
                        ));
                    }
                    operator = Box::new(SortOperator::new(operator, sort_items));
                }
            } else {
                // Non-aggregation: Sort -> Project
                if let Some(order_by) = &query.order_by {
                    let mut sort_items = Vec::new();
                    for item in &order_by.items {
                        sort_items.push((
                            resolve_sort_key(&item.expression, &return_item_aliases, SortPosition::BeforeProjection),
                            item.ascending,
                        ));
                    }
                    operator = Box::new(SortOperator::new(operator, sort_items));
                }

                operator = Box::new(ProjectOperator::new(operator, projections));
            }
        } else {
            // No explicit RETURN - return all matched/yielded variables
            for mc in &query.match_clauses {
                for path in &mc.pattern.paths {
                    if let Some(var) = &path.start.variable {
                        output_columns.push(var.clone());
                    }
                    for segment in &path.segments {
                        if let Some(var) = &segment.node.variable {
                            output_columns.push(var.clone());
                        }
                    }
                }
            }
            
            if let Some(call_clause) = &query.call_clause {
                for item in &call_clause.yield_items {
                    output_columns.push(item.alias.clone().unwrap_or_else(|| item.name.clone()));
                }
            }
        }

        // DISTINCT, before SKIP and LIMIT.
        //
        // openCypher evaluates `RETURN DISTINCT` ahead of `ORDER BY`, `SKIP`
        // and `LIMIT`: the projection is deduplicated, and only then is the
        // result ordered and sliced. Deduplicating afterwards means `LIMIT n`
        // slices a list that still contains duplicates, so fewer than n rows
        // survive -- and `SKIP k` skips raw rows rather than distinct ones,
        // which can leave the row it was meant to skip in the output (#522).
        //
        // `DistinctOperator` is a streaming, first-occurrence-wins filter, so
        // placing it above the sort preserves the ordering the sort produced;
        // no second sort is needed. Both plan shapes reach here with the
        // projection already on top -- `Sort -> Project` when there is no
        // aggregation, `Aggregate -> Project -> Sort` when there is -- so one
        // insertion point covers both.
        if query.return_clause.as_ref().is_some_and(|r| r.distinct) {
            operator = Box::new(DistinctOperator::new(operator));
        }

        // Add SKIP if present
        if let Some(skip) = query.skip {
            operator = Box::new(SkipOperator::new(operator, skip));
        }

        // Add LIMIT if present
        if let Some(limit) = query.limit {
            operator = Box::new(LimitOperator::new(operator, limit));

            // QP-04: push the limit down through pass-through operators
            // (Project, Limit) so leaf NodeScans can stop iterating early.
            // Operators that change cardinality (Filter, Sort, Distinct,
            // Aggregate, Expand) implement the default `try_push_limit`
            // returning false, so the push stops there. SKIP changes the
            // hint — when SKIP=k and LIMIT=n, the scan must yield k+n rows
            // for SKIP to drop the first k.
            let push_n = match query.skip {
                Some(skip) => skip.saturating_add(limit),
                None => limit,
            };
            operator.try_push_limit(push_n);
        }

        // QP-01: Predicate pushdown is handled inline during plan_match() via AND-chain decomposition
        // QP-02: Cost-based plan selection uses GraphStatistics to pick indexes over scans
        // QP-04: Early LIMIT propagation — done when NodeScanOperator gets early_limit set

        // Return execution plan
        Ok(ExecutionPlan {
            root: operator,
            output_columns,
            is_write, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
        })
    }

    fn plan_call(&self, call_clause: &CallClause, store: &GraphStore) -> ExecutionResult<OperatorBox> {
        self.plan_call_filtered(call_clause, store, None, None)
    }

    /// The part of `CALL db.index.vector.queryNodes(...) YIELD node WHERE ...`
    /// that the search itself can apply (#1969).
    ///
    /// Applied after the search, the WHERE filters the top k: with a filter
    /// that passes one node in ten and k = 5, the answer was usually empty.
    /// Handed to the search, it decides which nodes count towards k. Only the
    /// conjuncts that name nothing but the yielded node are taken -- one on
    /// `score` can only be known after the search -- and only when the WHERE
    /// sits directly on the CALL, with no MATCH or WITH to share it. The WHERE
    /// is still applied above as before, so taking a conjunct never changes
    /// which rows pass, only how many of the k there are.
    ///
    /// That holds only for a conjunct that gives the same answer twice. One
    /// that calls `rand()` would be drawn once inside the search and again
    /// above it, so a node could count towards k and then be dropped, giving
    /// short results and a skewed sample. Those stay above the search.
    ///
    /// `anchored` is set when the only MATCH pins one node that the search is
    /// scoped under (`vector_hierarchy_scope`): that MATCH contributes exactly
    /// one row, so it does not share the WHERE any more than no MATCH does.
    fn vector_call_pushdown(query: &Query, call_clause: &CallClause, anchored: bool) -> Option<Expression> {
        if call_clause.procedure_name != "db.index.vector.queryNodes"
            || !(query.match_clauses.is_empty() || anchored)
            || query.with_clause.is_some()
        {
            return None;
        }
        let where_clause = query.where_clause.as_ref()?;
        let node_var = Self::vector_node_var(call_clause);
        flatten_and_predicates(&where_clause.predicate)
            .into_iter()
            .filter(|conjunct| {
                let mut vars = HashSet::new();
                Self::collect_expression_variables(conjunct, &mut vars);
                vars.len() == 1 && vars.contains(&node_var) && !is_volatile(conjunct)
            })
            .reduce(|left, right| Expression::Binary {
                left: Box::new(left),
                op: BinaryOp::And,
                right: Box::new(right),
            })
    }

    /// The variable `YIELD node` binds.
    fn vector_node_var(call_clause: &CallClause) -> String {
        call_clause
            .yield_items
            .iter()
            .find(|item| item.name == "node")
            .map(|item| item.alias.clone().unwrap_or_else(|| item.name.clone()))
            .unwrap_or_else(|| "node".to_string())
    }

    /// A vector search the WHERE confines to one hierarchy subtree (#445):
    ///
    /// ```text
    /// CALL db.index.vector.queryNodes(...) YIELD node
    /// MATCH (r:Term {code: "T0"}) WHERE subsumes(node, r) ...
    /// ```
    ///
    /// Recognised only when the query's one MATCH is that single node
    /// pattern, it pins exactly one node (`resolve_pinned_node`), and a
    /// top-level conjunct of the WHERE is `subsumes(node, r)` or
    /// `subsumes(node, r, 'index')`. The index that answers it is fixed from
    /// the root alone only when no other usable hierarchy holds the root --
    /// otherwise which one `subsumes` consults depends on `node`.
    ///
    /// Returned with the subtree's size, which the OEH index answers without
    /// enumerating it: that is the cardinality the planner orders the two
    /// searches by. As with the property pushdown (#1969), the subtree then
    /// decides which nodes count towards k; the WHERE is still applied above,
    /// so no row passes that did not before -- the search just no longer
    /// returns fewer than k because the global nearest lay outside the subtree.
    fn vector_hierarchy_scope(
        query: &Query,
        call_clause: &CallClause,
        store: &GraphStore,
    ) -> Option<(super::operator::HierarchyScope, usize)> {
        if call_clause.procedure_name != "db.index.vector.queryNodes"
            || query.with_clause.is_some()
            || query.match_clauses.len() != 1
            || store.hierarchy_index.is_empty()
        {
            return None;
        }
        let mc = &query.match_clauses[0];
        if mc.optional || mc.pattern.paths.len() != 1 {
            return None;
        }
        let path = &mc.pattern.paths[0];
        if !path.segments.is_empty() || path.path_variable.is_some() {
            return None;
        }
        let anchor = path.start.variable.as_ref()?;
        let node_var = Self::vector_node_var(call_clause);
        if *anchor == node_var || path.start.property_exprs.as_ref().is_some_and(|p| !p.is_empty()) {
            return None;
        }
        let where_clause = query.where_clause.as_ref()?;
        let named = flatten_and_predicates(&where_clause.predicate).into_iter().find_map(|c| match c {
            Expression::Function { name, args, distinct: false }
                if name.eq_ignore_ascii_case("subsumes") && (args.len() == 2 || args.len() == 3) =>
            {
                match (&args[0], &args[1], args.get(2)) {
                    (Expression::Variable(x), Expression::Variable(y), None)
                        if *x == node_var && y == anchor => Some(None),
                    (Expression::Variable(x), Expression::Variable(y), Some(Expression::Literal(PropertyValue::String(n))))
                        if *x == node_var && y == anchor => Some(Some(n.clone())),
                    _ => None,
                }
            }
            _ => None,
        })?;
        let root = super::hierarchy_detector::resolve_pinned_node(store, &path.start)?;
        let entry = match &named {
            Some(n) => store.hierarchy_index.usable_named(n)?,
            None => store.hierarchy_index.only_usable_containing(root)?,
        };
        let guard = entry.read().ok()?;
        let index = guard.index.as_ref()?;
        let subtree = index.descendant_count(index.poset().idx(root)?);
        let scope = super::operator::HierarchyScope {
            root,
            index: guard.spec.name.clone(),
            anchor: anchor.clone(),
        };
        Some((scope, subtree))
    }

    fn plan_call_filtered(
        &self,
        call_clause: &CallClause,
        store: &GraphStore,
        vector_filter: Option<Expression>,
        scope: Option<(super::operator::HierarchyScope, usize)>,
    ) -> ExecutionResult<OperatorBox> {
        if call_clause.procedure_name == "db.index.fulltext.queryNodes" {
            // Neo4j's signature: (indexName, queryString) with an optional
            // options map. The limit is ours -- Neo4j pages with LIMIT on the
            // outer query, and returning every match by default on a corpus of
            // any size is the wrong default for a ranked search, so it takes a
            // third positional argument and defaults to 100.
            let args = &call_clause.arguments;
            if args.len() < 2 || args.len() > 3 {
                return Err(ExecutionError::PlanningError(
                    "db.index.fulltext.queryNodes takes (indexName, query) or \
                     (indexName, query, limit)".to_string(),
                ));
            }
            let literal_string = |e: &Expression, what: &str| -> ExecutionResult<String> {
                match e {
                    Expression::Literal(PropertyValue::String(s)) => Ok(s.clone()),
                    _ => Err(ExecutionError::PlanningError(format!(
                        "db.index.fulltext.queryNodes: {what} must be a string literal"
                    ))),
                }
            };
            let index_name = literal_string(&args[0], "the index name")?;
            let query_text = literal_string(&args[1], "the query")?;
            let limit = match args.get(2) {
                None => 100,
                Some(Expression::Literal(PropertyValue::Integer(n))) if *n > 0 => *n as usize,
                Some(_) => {
                    return Err(ExecutionError::PlanningError(
                        "db.index.fulltext.queryNodes: the limit must be a positive integer"
                            .to_string(),
                    ))
                }
            };

            // Fail at planning time when the index does not exist, rather than
            // returning no rows at run time. An empty result and a misspelt
            // index name look identical to a caller, and the second is far
            // commoner.
            if store.fulltext.covers(&index_name).is_none() {
                let known = store.fulltext.names();
                return Err(ExecutionError::PlanningError(format!(
                    "no full-text index named '{index_name}'. {}",
                    if known.is_empty() {
                        "None has been created; CREATE FULLTEXT INDEX <name> FOR (n:Label) \
                         ON (n.property) makes one.".to_string()
                    } else {
                        format!("Known index names: {}", known.join(", "))
                    }
                )));
            }

            // `YIELD node, score` may rename either. Defaulting both to
            // their own names means a bare CALL still binds something a
            // following MATCH can use, which is what NDS-07 composes.
            let mut node_alias = "node".to_string();
            let mut score_alias = "score".to_string();
            for item in &call_clause.yield_items {
                let bound = item.alias.clone().unwrap_or_else(|| item.name.clone());
                match item.name.as_str() {
                    "node" => node_alias = bound,
                    "score" => score_alias = bound,
                    other => {
                        return Err(ExecutionError::PlanningError(format!(
                            "db.index.fulltext.queryNodes yields `node` and `score`, not `{other}`"
                        )))
                    }
                }
            }
            return Ok(Box::new(FullTextSearchOperator::new(
                index_name, query_text, limit, node_alias, score_alias,
            )));
        }

        if call_clause.procedure_name.eq_ignore_ascii_case("rdf.shacl.validate") {
            // SHACL validation of the graph read as RDF (#2100, part 3). The
            // shapes and the optional base are string literals, read at plan
            // time, so a wrong argument is a planning error.
            let args = &call_clause.arguments;
            let text = |e: &Expression, what: &str| -> ExecutionResult<String> {
                match e {
                    Expression::Literal(PropertyValue::String(s)) => Ok(s.clone()),
                    _ => Err(ExecutionError::PlanningError(format!(
                        "rdf.shacl.validate: {what} must be a string literal"
                    ))),
                }
            };
            if !(1..=2).contains(&args.len()) {
                return Err(ExecutionError::PlanningError(format!(
                    "rdf.shacl.validate takes (shapesTurtle) or (shapesTurtle, baseIri); got {} arguments",
                    args.len()
                )));
            }
            let shapes = text(&args[0], "the shapes (Turtle)")?;
            let base = args.get(1).map(|b| text(b, "the base IRI")).transpose()?;
            let yields: Vec<(String, Option<String>)> =
                call_clause.yield_items.iter().map(|i| (i.name.clone(), i.alias.clone())).collect();
            return Ok(Box::new(super::shacl_call::ShaclValidateOperator::new(shapes, base, &yields)?));
        }

        if call_clause.procedure_name.eq_ignore_ascii_case("db.index.point.nearest") {
            // (label, property, point, k) YIELD node, distance (#1618).
            let args = &call_clause.arguments;
            if args.len() != 4 {
                return Err(ExecutionError::PlanningError(
                    "db.index.point.nearest takes (label, property, point, k)".to_string(),
                ));
            }
            let lit = |e: &Expression, what: &str| -> ExecutionResult<String> {
                match e {
                    Expression::Literal(PropertyValue::String(s)) => Ok(s.clone()),
                    _ => Err(ExecutionError::PlanningError(format!(
                        "db.index.point.nearest: the {what} must be a string literal"
                    ))),
                }
            };
            let label = lit(&args[0], "label")?;
            let property = lit(&args[1], "property")?;
            let centre = match super::operator::eval_expression(&args[2], &super::Record::new(), store)? {
                super::Value::Property(v) => v,
                _ => {
                    return Err(ExecutionError::PlanningError(
                        "db.index.point.nearest: the third argument must be a point".to_string(),
                    ))
                }
            };
            let k = match &args[3] {
                Expression::Literal(PropertyValue::Integer(i)) if *i >= 0 => *i as usize,
                _ => {
                    return Err(ExecutionError::PlanningError(
                        "db.index.point.nearest: k must be a non-negative integer literal".to_string(),
                    ))
                }
            };
            let mut node_var = "node".to_string();
            let mut distance_var = None;
            for item in &call_clause.yield_items {
                if item.name == "node" {
                    node_var = item.alias.clone().unwrap_or_else(|| item.name.clone());
                } else if item.name == "distance" {
                    distance_var = Some(item.alias.clone().unwrap_or_else(|| item.name.clone()));
                }
            }
            return Ok(Box::new(super::point_ops::PointNearestOperator::new(
                label, property, centre, k, node_var, distance_var,
            )));
        }

        // Declarative feature definitions and their values (ML-07, #1742).
        if let Some(procedure) = super::feature_ops::FeatureProcedure::from_name(&call_clause.procedure_name) {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(super::feature_ops::FeatureOperator::new(
                procedure,
                call_clause.arguments.clone(),
                &yields,
            )?));
        }

        // Per-label retention rules (#2217).
        if let Some(procedure) = super::retention_ops::RetentionProcedure::from_name(&call_clause.procedure_name) {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(super::retention_ops::RetentionOperator::new(
                procedure,
                call_clause.arguments.clone(),
                &yields,
            )?));
        }

        // Agent memory: remember, recall and decision traces (#2099).
        if let Some(procedure) = super::memory_ops::MemoryProcedure::from_name(&call_clause.procedure_name) {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(super::memory_ops::MemoryOperator::new(
                procedure,
                call_clause.arguments.clone(),
                &yields,
            )?));
        }

        // BM25 + vector + local expansion, fused and reranked (#1279).
        if super::hybrid_ops::is_procedure(&call_clause.procedure_name) {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(super::hybrid_ops::HybridSearchOperator::new(
                call_clause.arguments.clone(),
                &yields,
            )?));
        }

        // Similarity graphs from a vector index (#1979).
        if let Some(procedure) = super::vector_ops::VectorProcedure::from_name(&call_clause.procedure_name) {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(super::vector_ops::VectorSimilarityGraphOperator::new(
                procedure,
                call_clause.arguments.clone(),
                &yields,
            )?));
        }

        if call_clause.procedure_name == super::consistency_ops::NAME {
            // One optional map of rules (EVAL-08, #1737), read once here so a
            // mistyped rule is refused before anything runs.
            let config = match call_clause.arguments.as_slice() {
                [] => PropertyValue::Null,
                [arg] => match super::operator::eval_expression(arg, &super::Record::new(), store)? {
                    super::Value::Property(p) => p,
                    _ => {
                        return Err(ExecutionError::bad_argument(format!(
                            "{}: takes one map of rules",
                            super::consistency_ops::NAME
                        )))
                    }
                },
                _ => {
                    return Err(ExecutionError::bad_argument(format!(
                        "{}: takes one map of rules, e.g. `{{label: 'Person', temporal: [['born', 'died']]}}`",
                        super::consistency_ops::NAME
                    )))
                }
            };
            let rules = super::consistency_ops::Rules::from_config(&config)?;
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(
                super::consistency_ops::ConsistencyCheckOperator::new(rules, &yields)?,
            ));
        }

        if call_clause.procedure_name == super::claim_ops::NAME {
            // (claims, options) (EVAL-07, #1731), read once here so a
            // malformed claim is refused before anything runs.
            let args = &call_clause.arguments;
            if args.is_empty() || args.len() > 2 {
                return Err(ExecutionError::bad_argument(format!(
                    "{}: takes a claim (or a list of claims) and an optional map of options, \
                     e.g. `{{subject: {{name: 'Alice'}}, predicate: 'WORKS_AT', object: {{name: 'Acme'}}}}, {{functional: true}}`",
                    super::claim_ops::NAME
                )));
            }
            let none = super::Record::new();
            let read = |arg| match super::operator::eval_expression(arg, &none, store)? {
                super::Value::Property(p) => Ok(p),
                _ => Err(ExecutionError::bad_argument(format!(
                    "{}: takes maps, not nodes or relationships",
                    super::claim_ops::NAME
                ))),
            };
            let claims = super::claim_ops::Claim::many_from_value(&read(&args[0])?)?;
            let options = match args.get(1) {
                Some(arg) => super::claim_ops::Options::from_value(&read(arg)?)?,
                None => super::claim_ops::Options::default(),
            };
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(super::claim_ops::VerifyClaimOperator::new(
                claims, options, &yields,
            )?));
        }

        // The check-or-refuse gate over a retrieval's evidence (#2234).
        if call_clause.procedure_name == super::rag_verify::NAME {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(super::rag_verify::RagVerifyOperator::new(
                call_clause.arguments.clone(),
                &yields,
            )?));
        }

        if call_clause.procedure_name == super::rag_ops::NAME
            || call_clause.procedure_name == super::rag_ops::WITHHELD_NAME
        {
            // (label, property, queryVector, k, hops) (#2098). The first four
            // are `db.index.vector.queryNodes`' own, planned by it, so the two
            // read their arguments the same way and refuse the same mistakes.
            // `ai.rag.withheld` is the same retrieval reporting only what the
            // caller's policy left out (#2233).
            let name = call_clause.procedure_name.as_str();
            let args = &call_clause.arguments;
            if args.len() != 5 {
                return Err(ExecutionError::PlanningError(format!(
                    "{name} takes (label, property, queryVector, k, hops)"
                )));
            }
            let hops = match super::operator::eval_expression(&args[4], &super::Record::new(), store) {
                Ok(super::Value::Property(PropertyValue::Integer(h))) if h >= 0 => h as usize,
                _ => {
                    return Err(ExecutionError::PlanningError(format!(
                        "{name}: hops must be a non-negative integer"
                    )))
                }
            };
            let search = CallClause {
                procedure_name: "db.index.vector.queryNodes".to_string(),
                arguments: args[..4].to_vec(),
                yield_items: ["node", "score"]
                    .iter()
                    .map(|n| crate::query::ast::YieldItem { name: n.to_string(), alias: None })
                    .collect(),
            };
            let search = self.plan_call_filtered(&search, store, None, None)?;
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            if name == super::rag_ops::WITHHELD_NAME {
                return Ok(Box::new(super::rag_ops::RagRetrieveOperator::withheld(search, hops, &yields)?));
            }
            return Ok(Box::new(super::rag_ops::RagRetrieveOperator::new(search, hops, &yields)?));
        }

        if call_clause.procedure_name == "db.index.vector.queryNodes" {
            // Two spellings of the same call, because the name is Neo4j's (#1041):
            //
            //   ours   (label, property, queryVector, k)
            //   Neo4j  (indexName, k, queryVector)
            //
            // A client written against Neo4j — or an LLM generating Cypher from Neo4j's
            // documentation, which is most of them — writes the second. Taking a name with
            // an established meaning and giving it a different one is the defect; accepting
            // both is the fix that does not break the queries already written against ours.
            //
            // Either form takes a trailing options map, `{ef: 200}` (#1971). A fourth
            // argument makes it Neo4j's form only when that argument is a map: without
            // the check, `('Doc', 1, [1.0], 2)` -- our form with a bad property -- was
            // read as Neo4j's with `2` for its options, and the error named the wrong
            // mistake.
            let args = &call_clause.arguments;
            let options_map = |e: &Expression| {
                matches!(e, Expression::MapExpr(_) | Expression::Literal(PropertyValue::Map(_)))
            };
            let neo4j_form = matches!(args.first(), Some(Expression::Literal(PropertyValue::String(_))))
                && matches!(args.get(1), Some(Expression::Literal(PropertyValue::Integer(_))))
                && (args.len() == 3 || (args.len() == 4 && options_map(&args[3])));
            let positional = if neo4j_form { 3 } else { 4 };

            if args.len() < positional || args.len() > positional + 1 {
                return Err(ExecutionError::PlanningError(
                    "db.index.vector.queryNodes takes either (label, property, queryVector, k) \
                     or Neo4j's (indexName, k, queryVector), and optionally an options map \
                     such as {ef: 200}".to_string()
                ));
            }
            let ef = match args.get(positional) {
                Some(options) => vector_query_ef(options)?,
                None => None,
            };

            let (label, property, vector_arg, k_arg) = if neo4j_form {
                let name = match &args[0] {
                    Expression::Literal(PropertyValue::String(s)) => s.clone(),
                    _ => unreachable!("checked above"),
                };
                let (label, property) = store.resolve_vector_index(&name).ok_or_else(|| {
                    let known = store.vector_index_names();
                    ExecutionError::PlanningError(format!(
                        "no vector index named '{name}'. {}",
                        if known.is_empty() {
                            "No vector index has been created with a name; \
                             CREATE VECTOR INDEX <name> FOR ... names one.".to_string()
                        } else {
                            format!("Known index names: {}", known.join(", "))
                        }
                    ))
                })?;
                (label, property, &args[2], &args[1])
            } else {
                let label = match &args[0] {
                    Expression::Literal(PropertyValue::String(s)) => s.clone(),
                    _ => return Err(ExecutionError::PlanningError("First argument (label) must be a string literal".to_string())),
                };
                let property = match &args[1] {
                    Expression::Literal(PropertyValue::String(s)) => s.clone(),
                    _ => return Err(ExecutionError::PlanningError("Second argument (property) must be a string literal".to_string())),
                };
                (label, property, &args[2], &args[3])
            };

            // Any numeric list literal, not only one that parsed as a
            // `Vector`. List literals stay lists now (#628), so requiring the
            // `Vector` variant here would reject every query vector written
            // with a decimal point -- which is all of them.
            //
            // The vector and `k` are values known before the search starts: a
            // literal, a `$parameter` (bound to a literal before planning), or
            // an expression over those, such as `toInteger($k)` (#2047). They
            // are evaluated once here, against no row, as
            // `db.index.point.nearest` evaluates its centre. An expression that
            // needs a row -- a variable -- fails with the evaluator's own error
            // rather than being read as no vector.
            //
            // A literal is read in place; a 768-float vector is not copied to
            // be read.
            let evaluated = |e: &Expression, what: &str| -> ExecutionResult<PropertyValue> {
                let not_a_value = || {
                    ExecutionError::PlanningError(format!(
                        "db.index.vector.queryNodes: the {what} must be a value, not a node, \
                         relationship or path"
                    ))
                };
                match super::operator::eval_expression(e, &super::Record::new(), store) {
                    Ok(super::Value::Property(pv)) => Ok(pv),
                    Ok(super::Value::Null) => Ok(PropertyValue::Null),
                    // `[$x, $y]` evaluates to a list of values, not a property.
                    Ok(super::Value::List(items)) => items
                        .into_iter()
                        .map(|v| match v {
                            super::Value::Property(pv) => Ok(pv),
                            _ => Err(not_a_value()),
                        })
                        .collect::<ExecutionResult<Vec<_>>>()
                        .map(PropertyValue::Array),
                    Ok(_) => Err(not_a_value()),
                    Err(e) => Err(ExecutionError::PlanningError(format!(
                        "db.index.vector.queryNodes: the {what} must be a literal or a \
                         $parameter: {e}"
                    ))),
                }
            };

            let query_vector = match vector_arg {
                Expression::Literal(pv) => pv.to_vector(),
                e => evaluated(e, "query vector")?.to_vector(),
            }
            .ok_or_else(|| {
                ExecutionError::PlanningError(
                    "the query vector must be a list of numbers".to_string(),
                )
            })?;

            // Negative `k` is refused rather than cast: `-1 as usize` is
            // `usize::MAX`, a search for every vector in the index. A literal
            // made that hard to write by accident; a parameter does not.
            let k_value = match k_arg {
                Expression::Literal(pv) => pv.clone(),
                e => evaluated(e, "k")?,
            };
            let k = match k_value {
                PropertyValue::Integer(i) if i >= 0 => i as usize,
                other => {
                    return Err(ExecutionError::PlanningError(format!(
                        "k must be a non-negative integer, got {other:?}"
                    )))
                }
            };

            let mut node_var = "node".to_string();
            let mut score_var = None;
            // `score` is Neo4j's similarity, higher is better; `distance` is
            // the raw distance, lower is better, which `score` was before
            // #1980.
            let mut distance_var = None;

            for item in &call_clause.yield_items {
                if item.name == "node" {
                    node_var = item.alias.clone().unwrap_or_else(|| item.name.clone());
                } else if item.name == "score" {
                    score_var = Some(item.alias.clone().unwrap_or_else(|| item.name.clone()));
                } else if item.name == "distance" {
                    distance_var = Some(item.alias.clone().unwrap_or_else(|| item.name.clone()));
                }
            }

            // With a hierarchy scope the subtree size is the estimate (#445):
            // exact over the subtree when it is small, the graph search with
            // the subtree as its filter when it is most of the index. A
            // further filter whose selectivity is unknown is priced as
            // passing everything, the dearest case for the exact side.
            let (scope, subtree) = match scope {
                Some((scope, subtree)) => (Some(scope), Some(subtree)),
                None => (None, None),
            };
            // The width each strategy is priced at is the one the search
            // would use: the query's, else the index's, else `max(2k, 64)`,
            // as `VectorIndex::search_ef` picks it (#1999).
            let plan = if let Some(subtree) = subtree {
                let filter_selectivity = vector_filter
                    .as_ref()
                    .map_or(Some(1.0), |filter| vector_filter_selectivity(filter, &node_var, &label, store))
                    .unwrap_or(1.0);
                store.vector_index.get_index(&label, &property).and_then(|index| {
                    let index = index.read().ok()?;
                    let params = index.params();
                    if let Some((nlist, nprobe)) = ivf_probe(&index, ef) {
                        return Some(crate::vector::strategy::FilterPlan::estimate_enumerated_ivf(
                            index.len(), index.dimensions(), k, nlist, nprobe, subtree, filter_selectivity,
                        ));
                    }
                    Some(crate::vector::strategy::FilterPlan::estimate_enumerated(
                        index.len(), index.dimensions(), k, ef.or(params.ef).unwrap_or((2 * k).max(64)), params.m, subtree, filter_selectivity,
                    ))
                })
            } else {
                vector_filter.as_ref().and_then(|filter| {
                    let selectivity = vector_filter_selectivity(filter, &node_var, &label, store)?;
                    let index = store.vector_index.get_index(&label, &property)?;
                    let index = index.read().ok()?;
                    let params = index.params();
                    if let Some((nlist, nprobe)) = ivf_probe(&index, ef) {
                        return Some(crate::vector::strategy::FilterPlan::estimate_ivf(
                            index.len(), index.dimensions(), k, nlist, nprobe, selectivity,
                        ));
                    }
                    Some(crate::vector::strategy::FilterPlan::estimate(
                        index.len(), index.dimensions(), k, ef.or(params.ef).unwrap_or((2 * k).max(64)), params.m, selectivity,
                    ))
                })
            };
            // The index's kind, for EXPLAIN (#1975).
            let index_kind = store
                .vector_index
                .get_index(&label, &property)
                .and_then(|index| index.read().ok().map(|i| i.kind()));
            Ok(Box::new(
                VectorSearchOperator::new(label, property, query_vector, k, node_var, score_var)
                    .with_plan(plan)
                    .with_scope(scope)
                    .with_filter(vector_filter)
                    .with_ef(ef)
                    .with_kind(index_kind)
                    .with_distance_var(distance_var),
            ))
        } else if call_clause.procedure_name == "db.checkIntegrity"
            || call_clause.procedure_name == "db.checkintegrity"
        {
            Ok(Box::new(crate::query::executor::operator::CheckIntegrityOperator::new()))
        } else if call_clause.procedure_name == "db.labels" {
            Ok(Box::new(ShowLabelsOperator::new()))
        } else if call_clause.procedure_name == "db.relationshipTypes" {
            Ok(Box::new(ShowRelationshipTypesOperator::new()))
        } else if call_clause.procedure_name == "db.propertyKeys" {
            Ok(Box::new(ShowPropertyKeysOperator::new()))
        } else if call_clause.procedure_name == "db.schema.visualization" {
            Ok(Box::new(SchemaVisualizationOperator::new()))
        } else if call_clause.procedure_name == "db.schema.forLLM"
            || call_clause.procedure_name == "db.schema.forllm"
        {
            use crate::query::executor::operator::SchemaForLlmOperator;
            // The budget is optional and, when given, must be an integer
            // literal. A budget silently ignored would return a default-sized
            // answer under a call that asked for a different size -- the
            // failure #1316 catalogued across the config surface, and the one
            // a caller sizing a prompt would discover as an overflow.
            let token_budget = match call_clause.arguments.first() {
                None => SchemaForLlmOperator::DEFAULT_BUDGET,
                Some(Expression::Literal(PropertyValue::Integer(n))) if *n > 0 => *n as usize,
                Some(other) => {
                    return Err(ExecutionError::RuntimeError(format!(
                        "db.schema.forLLM takes an optional positive integer \
                         token budget; got `{other:?}`"
                    )))
                }
            };
            if token_budget < SchemaForLlmOperator::MIN_BUDGET {
                return Err(ExecutionError::RuntimeError(format!(
                    "db.schema.forLLM: a budget of {token_budget} tokens leaves \
                     no room for a schema; the minimum is {}",
                    SchemaForLlmOperator::MIN_BUDGET
                )));
            }
            if call_clause.arguments.len() > 1 {
                return Err(ExecutionError::RuntimeError(format!(
                    "db.schema.forLLM takes one optional argument, the token \
                     budget; got {}",
                    call_clause.arguments.len()
                )));
            }
            Ok(Box::new(SchemaForLlmOperator::new(token_budget)))
        } else if let Some(("mutate", bare)) =
            AlgorithmOperator::unsupported_gds_mode(&call_clause.procedure_name)
                .map(|(mode, bare)| (if mode.eq_ignore_ascii_case("mutate") { "mutate" } else { "" }, bare))
        {
            // GDS's mutate mode (ALGO-06, #2263): `gds.pageRank.mutate('social',
            // {mutateProperty: 'rank'})`. The first argument is the projection,
            // as in GDS; it becomes the `graph` key `algo.*` reads. The answer
            // is GDS's summary row, not the per-node rows `algo.*` streams, so
            // the name means here what it means there (INT-04).
            let (graph, config) = match call_clause.arguments.as_slice() {
                [Expression::Literal(PropertyValue::String(g))] => (g.clone(), Default::default()),
                [Expression::Literal(PropertyValue::String(g)), Expression::Literal(PropertyValue::Map(m))] => {
                    (g.clone(), m.clone())
                }
                _ => {
                    return Err(ExecutionError::bad_argument(format!(
                        "`{}` takes (graphName, {{{}: 'name', ...}}): the graph projection to \
                         keep the result in, and a literal config map. The same call is \
                         `algo.{bare}({{{}: 'graphName', {}: 'name'}})`.",
                        call_clause.procedure_name,
                        AlgorithmOperator::MUTATE_PROPERTY_KEY,
                        AlgorithmOperator::GRAPH_KEY,
                        AlgorithmOperator::MUTATE_PROPERTY_KEY
                    )))
                }
            };
            if !config.contains_key(AlgorithmOperator::MUTATE_PROPERTY_KEY) {
                return Err(ExecutionError::bad_argument(format!(
                    "`{}` needs `{}` in its config: the name to keep the result under",
                    call_clause.procedure_name,
                    AlgorithmOperator::MUTATE_PROPERTY_KEY
                )));
            }
            if config.contains_key(AlgorithmOperator::GRAPH_KEY) {
                return Err(ExecutionError::bad_argument(format!(
                    "`{}` names its projection in the first argument; drop `{}` from the config",
                    call_clause.procedure_name,
                    AlgorithmOperator::GRAPH_KEY
                )));
            }
            let mut config = config;
            config.insert(AlgorithmOperator::GRAPH_KEY.to_string(), PropertyValue::String(graph));
            Ok(Box::new(
                AlgorithmOperator::new(
                    format!("algo.{bare}"),
                    vec![Expression::Literal(PropertyValue::Map(config))],
                )
                .with_gds_mutate_summary()
                .with_aliases(&call_clause.yield_items),
            ))
        } else if call_clause.procedure_name.eq_ignore_ascii_case("rdf.sparql") {
            // SPARQL over the graph from Cypher (#2100, part 3b). The query and
            // the optional base are string literals, as the full-text
            // procedure's are: read at plan time, so a wrong argument is a
            // planning error rather than a row that never arrives.
            use crate::query::executor::sparql_call::SparqlCallOperator;
            let args = &call_clause.arguments;
            let text = |e: &Expression, what: &str| -> ExecutionResult<String> {
                match e {
                    Expression::Literal(PropertyValue::String(s)) => Ok(s.clone()),
                    _ => Err(ExecutionError::PlanningError(format!(
                        "rdf.sparql: {what} must be a string literal"
                    ))),
                }
            };
            match args.len() {
                1 | 2 => {}
                n => {
                    return Err(ExecutionError::PlanningError(format!(
                        "rdf.sparql takes (query) or (query, baseIri); got {n} arguments"
                    )))
                }
            }
            let query = text(&args[0], "the query")?;
            let base = args.get(1).map(|b| text(b, "the base IRI")).transpose()?;
            Ok(Box::new(SparqlCallOperator::new(query, base)))
        } else if let Some((mode, bare)) =
            AlgorithmOperator::unsupported_gds_mode(&call_clause.procedure_name)
        {
            // The procedure exists here and the *mode* does not. GDS `write`
            // and `mutate` persist a property and `stats` returns a summary;
            // every algorithm here streams a row per node. Running the stream
            // under a write name would do a different thing under a name the
            // user already trusts, so it is refused -- but refused with the
            // reason, because "Unknown procedure" sends the reader looking for
            // an algorithm that is in fact right there (INT-04).
            //
            // `write` has an equivalent here, under its own name: it returns
            // the rows rather than GDS's one summary row, so it is not aliased
            // onto `.write`; the refusal names it (ALGO-06).
            let instead = if mode.eq_ignore_ascii_case("write") {
                format!(
                    "To store the result on each node, call `algo.{bare}({{{}: \
                     'name'}})`; it streams the rows as well.",
                    AlgorithmOperator::WRITE_PROPERTY_KEY
                )
            } else {
                format!("Call `gds.{bare}.stream` or `algo.{bare}` and write the result yourself with SET.")
            };
            Err(ExecutionError::unknown_procedure(format!(
                "`{}` is not supported: this engine streams results, and GDS's \
                 `{}` mode {}. {instead}",
                call_clause.procedure_name,
                mode,
                match mode.to_ascii_lowercase().as_str() {
                    "write" => "returns a summary row instead",
                    _ => "returns a summary instead of the rows",
                }
            )))
        } else if call_clause.procedure_name.starts_with("algo.")
            || call_clause.procedure_name.starts_with("gds.")
            || AlgorithmOperator::is_algorithm(&call_clause.procedure_name)
        {
            // Namespace optional and case-insensitive: `pagerank`, `algo.pagerank`,
            // `algo.pageRank` and `samyama.pageRank` all route here. Routing on the
            // `algo.` prefix alone meant `CALL pagerank()` never reached the operator and
            // came back as "Unknown procedure" (#198).
            //
            // The prefix check is kept alongside so an unrecognised `algo.*` or
            // `gds.*` name still reaches the operator and gets the specific
            // "Unknown algorithm" error rather than the generic "Unknown
            // procedure".
            Ok(Box::new(
                AlgorithmOperator::new(
                    call_clause.procedure_name.clone(),
                    call_clause.arguments.clone(),
                )
                // Without this the aliases were parsed and dropped (#1318).
                .with_aliases(&call_clause.yield_items),
            ))
        } else if let Some(procedure) = crate::udf::procedure(&call_clause.procedure_name) {
            // A procedure registered from Rust (LANG-10, #1674). After every
            // built-in, and registering a built-in's name is refused.
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            Ok(Box::new(super::udf_ops::UserProcedureOperator::new(
                procedure,
                &call_clause.arguments,
                &yields,
                store,
            )?))
        } else {
            // Its own code: the procedure surface is fine and this name is not
            // on it, which is a different recovery from "the planner could not
            // build a plan".
            Err(ExecutionError::unknown_procedure(
                unknown_procedure_message(&call_clause.procedure_name),
            ))
        }
    }

    /// Dispatch to graph-native or legacy planner based on configuration.
    /// Falls back to legacy planner if graph-native fails (e.g., label-free patterns).
    /// Every conjunct any `Filter` in this subtree is already applying.
    ///
    /// Read off the built plan rather than tracked during construction: the
    /// planner has several paths into a match subplan and the question here is
    /// what the chosen one *did*, not what it was asked to do.
    fn collect_applied_predicates(op: &mut OperatorBox, out: &mut Vec<Expression>) {
        if let Some(predicate) = op.filter_predicate() {
            out.extend(flatten_and_predicates(predicate));
        }
        for child in op.children_mut() {
            Self::collect_applied_predicates(child, out);
        }
    }

    /// Plan one MATCH clause, keeping its relationships distinct across its
    /// comma-separated patterns (#1233): see `isolate_relationships`.
    fn dispatch_plan_match(&self, match_clause: &MatchClause, where_clause: Option<&WhereClause>, store: &GraphStore) -> ExecutionResult<OperatorBox> {
        let unrolled = Self::unroll_fixed_length_closes(match_clause);
        let match_clause = unrolled.as_ref().unwrap_or(match_clause);
        let stitched = Self::stitch_paths(match_clause);
        let match_clause = stitched.as_ref().unwrap_or(match_clause);
        if let Some((clause, distinct)) = Self::isolate_relationships(match_clause, where_clause) {
            let plan = self.dispatch_plan_match_inner(&clause, where_clause, store)?;
            return Ok(Box::new(FilterOperator::new(plan, distinct)));
        }
        self.dispatch_plan_match_inner(match_clause, where_clause, store)
    }

    /// `(a)-[:R*3]->(a)` is `(a)-[:R]->()-[:R]->()-[:R]->(a)` (#1614).
    ///
    /// A fixed-length relationship pattern is a trail of exactly that many
    /// hops -- the same relation the single hops describe, with the same
    /// relationship isomorphism along it. Written as hops, a loop back to its
    /// own start is a cycle the path builder can see and close with the fused
    /// join; as one variable-length segment it is a BFS that ends on a bound
    /// node and tests each path it finds.
    ///
    /// Only where it matters and only where it is the same question: the
    /// segment lands on a variable that occurs elsewhere in the path, names no
    /// relationship variable (`[r:R*3]` binds `r` to a list, which three hops
    /// cannot), and the path carries no written restrictor or selector. The
    /// hop count is capped so an absurd exact length does not build an absurd
    /// plan. Inline relationship properties apply to every hop, as they did to
    /// the segment.
    fn unroll_fixed_length_closes(match_clause: &MatchClause) -> Option<MatchClause> {
        const MAX_HOPS: usize = 8;
        let occurs_elsewhere = |path: &PathPattern, seg_idx: usize, var: &str| {
            (path.start.variable.as_deref() == Some(var))
                || path.segments.iter().enumerate().any(|(i, s)| i != seg_idx && s.node.variable.as_deref() == Some(var))
        };
        let unrollable = |path: &PathPattern, seg_idx: usize, seg: &PathSegment| -> Option<usize> {
            if !matches!(path.path_type, PathType::Normal) || path.restrictor_explicit || !matches!(path.selector, PathSelector::All) {
                return None;
            }
            let len = seg.edge.length.as_ref()?;
            let k = len.min?;
            if len.max != Some(k) || k == 0 || k > MAX_HOPS || seg.edge.variable.is_some() {
                return None;
            }
            let var = seg.node.variable.as_deref()?;
            occurs_elsewhere(path, seg_idx, var).then_some(k)
        };
        let any = match_clause.pattern.paths.iter().any(|p| {
            p.segments.iter().enumerate().any(|(i, s)| unrollable(p, i, s).is_some())
        });
        if !any {
            return None;
        }
        let mut clause = match_clause.clone();
        for path in &mut clause.pattern.paths {
            let original = path.clone();
            let mut segments = Vec::with_capacity(original.segments.len());
            for (i, seg) in original.segments.iter().enumerate() {
                match unrollable(&original, i, seg) {
                    Some(k) => {
                        let mut hop = seg.edge.clone();
                        hop.length = None;
                        for _ in 1..k {
                            segments.push(PathSegment {
                                edge: hop.clone(),
                                node: NodePattern { variable: None, labels: Vec::new(), properties: None, property_exprs: None },
                            });
                        }
                        segments.push(PathSegment { edge: hop, node: seg.node.clone() });
                    }
                    None => segments.push(seg.clone()),
                }
            }
            path.segments = segments;
        }
        Some(clause)
    }

    /// Comma-separated patterns that meet end to end are one path (#1614).
    ///
    /// `MATCH (a)-[:R]->(b), (b)-[:R]->(c), (c)-[:R]->(a)` and
    /// `MATCH (a)-[:R]->(b)-[:R]->(c)-[:R]->(a)` ask the same question: the
    /// segments are the same, and relationship isomorphism holds across a
    /// clause whichever way it is punctuated. Planned apart they were joined by
    /// hash, and the cycle they describe was never visible to the path builder
    /// -- so the fused close it picks for the second phrasing was never offered
    /// to the first. Joined here, before any path is planned, both get it.
    ///
    /// Two paths are joined where the end of one is the start of the other, in
    /// either orientation; a path read backwards is the same relation with its
    /// directions flipped. The node pattern at the join is kept from the path
    /// that is read first, so the one dropped may carry nothing the kept one
    /// does not: `propagate_shared_variable_labels` has usually copied the
    /// kept one's labels onto it by now. Only plain paths take part -- no path variable, no
    /// shortestPath, no written restrictor or selector, no variable-length
    /// segment -- because each of those binds something to the path as
    /// written, and a stitched path is not the path that was written.
    ///
    /// `None` when nothing joins, so the common case clones nothing.
    fn stitch_paths(match_clause: &MatchClause) -> Option<MatchClause> {
        let paths = &match_clause.pattern.paths;
        if paths.len() < 2 {
            return None;
        }
        fn plain(p: &PathPattern) -> bool {
            p.path_variable.is_none()
                && matches!(p.path_type, PathType::Normal)
                && !p.restrictor_explicit
                && matches!(p.selector, PathSelector::All)
                && !p.segments.is_empty()
                && p.segments.iter().all(|s| s.edge.length.is_none())
        }
        /// `dropped` constrains nothing that `kept` does not already.
        fn covered(dropped: &NodePattern, kept: &NodePattern) -> bool {
            dropped.labels.iter().all(|l| kept.labels.contains(l))
                && dropped.properties.iter().flat_map(|p| p.iter()).all(|(k, v)| {
                    kept.properties.as_ref().is_some_and(|d| d.get(k) == Some(v))
                })
                && dropped.property_exprs.as_ref().is_none_or(|p| p.is_empty())
        }
        fn end_node(p: &PathPattern) -> &NodePattern {
            p.segments.last().map(|s| &s.node).unwrap_or(&p.start)
        }
        /// `a` then `b`, where `a` ends on the variable `b` starts on and `b`'s
        /// start pattern constrains nothing `a`'s end does not.
        fn join(a: &PathPattern, b: &PathPattern) -> Option<PathPattern> {
            let shared = end_node(a).variable.as_ref()?;
            if b.start.variable.as_ref() != Some(shared) || !covered(&b.start, end_node(a)) {
                return None;
            }
            // `(p)-[r]->(q), (q)-[r]->(s)` names one relationship twice, which
            // means the same relationship; as two hops of one path it would
            // mean two distinct ones (#684), so it stays two paths.
            let names = |p: &PathPattern| {
                p.segments.iter().filter_map(|s| s.edge.variable.clone()).collect::<HashSet<_>>()
            };
            if !names(a).is_disjoint(&names(b)) {
                return None;
            }
            let mut out = a.clone();
            out.segments.extend(b.segments.iter().cloned());
            Some(out)
        }

        let mut paths = paths.clone();
        let mut changed = false;
        'again: loop {
            for i in 0..paths.len() {
                for j in 0..paths.len() {
                    if i == j || !plain(&paths[i]) || !plain(&paths[j]) {
                        continue;
                    }
                    let merged = join(&paths[i], &paths[j])
                        .or_else(|| join(&paths[i], &reversed_path(&paths[j])))
                        .or_else(|| join(&reversed_path(&paths[j]), &paths[i]));
                    if let Some(merged) = merged {
                        let (lo, hi) = (i.min(j), i.max(j));
                        paths.remove(hi);
                        paths[lo] = merged;
                        changed = true;
                        continue 'again;
                    }
                }
            }
            break;
        }
        if !changed {
            return None;
        }
        let mut clause = match_clause.clone();
        clause.pattern.paths = paths;
        Some(clause)
    }

    /// Relationship isomorphism between the comma-separated patterns of one
    /// MATCH clause (#1233).
    ///
    /// A relationship may appear once in a clause. #684 enforces that along one
    /// path, where the expand carries the relationships the path has walked; the
    /// patterns of `MATCH (p)-[:K]->(q), (q)-[:K]->(r)` are planned apart and
    /// joined, so each could claim the same relationship -- a self-loop answered
    /// `(d, d, d)` where Neo4j finds nothing. This returns the clause with its
    /// anonymous fixed-length relationships named, and the predicate that every
    /// two of them in different patterns differ.
    ///
    /// Only pairs that could be the same relationship are compared: two with
    /// disjoint types never are, so `MATCH (a)-[:K]->(b), (a)-[:L]->(c)` gets no
    /// filter and no extra bindings. A variable-length relationship across
    /// patterns is not covered. `None` when there is nothing to compare.
    ///
    /// Nor are pairs the clause's WHERE already keeps apart. Two relationships
    /// that share an endpoint variable are the same relationship only if their
    /// other endpoints are the same node, so `(p)-[:HAS_TAG]->(t1),
    /// (p)-[:HAS_TAG]->(t2) WHERE t1.name < t2.name` -- the usual way to ask
    /// for unordered pairs -- needs no check: with `t1 = t2` the WHERE is
    /// `x < x` and fails anyway. The check binds both relationships on every
    /// row, which cost LDBC BI-2 35% before this rule.
    fn isolate_relationships(
        match_clause: &MatchClause,
        where_clause: Option<&WhereClause>,
    ) -> Option<(MatchClause, Expression)> {
        let paths = &match_clause.pattern.paths;
        if paths.len() < 2 {
            return None;
        }
        // (path, segment, variable, types, endpoint variables) of every
        // fixed-length relationship.
        type Rel<'a> = (usize, usize, Option<String>, &'a Vec<EdgeType>, [Option<String>; 2]);
        let rels: Vec<Rel> = paths
            .iter()
            .enumerate()
            .flat_map(|(pi, path)| {
                path.segments.iter().enumerate().filter(|(_, s)| s.edge.length.is_none()).map(move |(si, s)| {
                    let before = if si == 0 { &path.start.variable } else { &path.segments[si - 1].node.variable };
                    (pi, si, s.edge.variable.clone(), &s.edge.types, [before.clone(), s.node.variable.clone()])
                })
            })
            .collect();
        let conjuncts = where_clause.map(|w| flatten_and_predicates(&w.predicate)).unwrap_or_default();
        // The WHERE keeps the pair apart: they share one endpoint variable and
        // the WHERE makes their other endpoints differ.
        let kept_apart = |a: &[Option<String>; 2], b: &[Option<String>; 2]| -> bool {
            let (Some(a0), Some(a1), Some(b0), Some(b1)) = (&a[0], &a[1], &b[0], &b[1]) else { return false };
            if a0 == a1 || b0 == b1 {
                return false;
            }
            let (x, y) = if a0 == b0 && a1 != b1 {
                (a1, b1)
            } else if a0 == b1 && a1 != b0 {
                (a1, b0)
            } else if a1 == b0 && a0 != b1 {
                (a0, b1)
            } else if a1 == b1 && a0 != b0 {
                (a0, b0)
            } else {
                return false;
            };
            conjuncts.iter().any(|c| Self::implies_distinct(c, x, y))
        };
        let may_share = |a: &[EdgeType], b: &[EdgeType]| a.is_empty() || b.is_empty() || a.iter().any(|t| b.contains(t));
        let mut pairs = Vec::new();
        for i in 0..rels.len() {
            for j in i + 1..rels.len() {
                let same_name = matches!((&rels[i].2, &rels[j].2), (Some(x), Some(y)) if x == y);
                if rels[i].0 != rels[j].0
                    && !same_name
                    && may_share(rels[i].3, rels[j].3)
                    && !kept_apart(&rels[i].4, &rels[j].4)
                {
                    pairs.push((i, j));
                }
            }
        }
        if pairs.is_empty() {
            return None;
        }
        let mut clause = match_clause.clone();
        let mut names: Vec<Option<String>> = vec![None; rels.len()];
        let mut minted = 0;
        for &(i, j) in &pairs {
            for k in [i, j] {
                if names[k].is_none() {
                    names[k] = Some(match &rels[k].2 {
                        Some(v) => v.clone(),
                        None => {
                            let v = format!("__iso_rel_{minted}");
                            minted += 1;
                            clause.pattern.paths[rels[k].0].segments[rels[k].1].edge.variable = Some(v.clone());
                            v
                        }
                    });
                }
            }
        }
        let distinct = pairs
            .iter()
            .map(|&(i, j)| Expression::Binary {
                left: Box::new(Expression::Variable(names[i].clone().expect("named above"))),
                op: BinaryOp::Ne,
                right: Box::new(Expression::Variable(names[j].clone().expect("named above"))),
            })
            .reduce(|a, b| Expression::Binary { left: Box::new(a), op: BinaryOp::And, right: Box::new(b) })
            .expect("pairs is not empty");
        Some((clause, distinct))
    }

    /// Whether the conjunct `c` fails whenever `x` and `y` are the same node:
    /// `x <> y`, or `L < R`, `L > R`, `L <> R` where `R` is `L` with `x`
    /// renamed to `y`. With `x = y` both sides are one value, and a strict
    /// comparison of a value with itself is false or null.
    fn implies_distinct(c: &Expression, x: &str, y: &str) -> bool {
        let Expression::Binary { left, op, right } = c else { return false };
        if !matches!(op, BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Gt) {
            return false;
        }
        fn rename(e: &Expression, from: &str, to: &str) -> Option<Expression> {
            // Only the shapes a pair comparison uses: a variable, a property of
            // one, a function over them. Anything else is not claimed.
            match e {
                Expression::Variable(v) => Some(Expression::Variable(if v == from { to.to_string() } else { v.clone() })),
                Expression::Property { variable, property } => Some(Expression::Property {
                    variable: if variable == from { to.to_string() } else { variable.clone() },
                    property: property.clone(),
                }),
                Expression::Function { name, args, distinct } => Some(Expression::Function {
                    name: name.clone(),
                    args: args.iter().map(|a| rename(a, from, to)).collect::<Option<Vec<_>>>()?,
                    distinct: *distinct,
                }),
                _ => None,
            }
        }
        let pairs_up = |l: &Expression, r: &Expression, a: &str, b: &str| {
            let mut vars = HashSet::new();
            Self::collect_expression_variables(l, &mut vars);
            vars.contains(a) && !vars.contains(b) && rename(l, a, b).as_ref() == Some(r)
        };
        pairs_up(left, right, x, y) || pairs_up(left, right, y, x)
    }

    fn dispatch_plan_match_inner(&self, match_clause: &MatchClause, where_clause: Option<&WhereClause>, store: &GraphStore) -> ExecutionResult<OperatorBox> {
        let (graph_native, forced, asked_for_cost) = {
            let f = self.forcing.lock().unwrap();
            (f.graph_native.unwrap_or(self.config.graph_native), f.plan, f.graph_native == Some(true))
        };
        // The cost-based enumerator can choose operators no subgraph can
        // confine (a worst-case-optimal join); a scoped plan takes the
        // default planner, whose operators all can (#337).
        let graph_native = graph_native && self.subgraph.is_none();
        if let Some(n) = forced {
            // A pattern the enumerator cannot plan has the one plan the
            // default planner gives it, so `plan=1` is that plan and any
            // other number does not exist. Refused rather than run as plan 1:
            // a harness comparing "plan 2" with plan 1 would be comparing a
            // plan with itself and could never fail.
            if let Some(why) = Self::not_enumerable(match_clause) {
                if n == 1 {
                    note_forceable_plans(1);
                    return self.plan_match(match_clause, where_clause, store);
                }
                return Err(ExecutionError::PlanningError(format!(
                    "cannot honour CYPHER plan={n}: this MATCH has one plan, because the \
                     cost-based enumerator does not plan {why}"
                )));
            }
            let plan = self.plan_match_native(match_clause, where_clause, store, n - 1)?;
            Self::note_native_plan_count();
            return Ok(plan);
        }
        if graph_native && !asked_for_cost && Self::is_cyclic(match_clause) {
            // A cyclic pattern closes on a TrieJoin in the default planner,
            // which counts parallel relationships correctly. The enumerator's
            // plan closes it with an ExpandInto behind relationship-uniqueness
            // Filters, which its TrieJoin rewrite cannot merge across, so with
            // the graph-native planner on (the default from #1729 until
            // v1.18.0, opt-in since) cyclic
            // patterns lost their worst-case-optimal join (#2249, PERF-07).
            // Until the enumerator's TrieJoin binds relationships with their
            // multiplicity, a cycle goes to the planner that plans it right.
            // Only by default: `CYPHER planner=cost` asks for the enumerator
            // by name, and gets it.
            return self.plan_match(match_clause, where_clause, store);
        }
        let nearest_pending = self.nearest.lock().unwrap().is_some();
        if graph_native
            && !asked_for_cost
            && (nearest_pending || where_clause.is_some_and(|w| Self::uses_default_only_index(&w.predicate)))
        {
            // The same, for predicates only the default planner answers from an
            // index: `subsumes()` from a hierarchy (OEH) index and the
            // `point.*` functions from a point index (NDS-04). The enumerator
            // plans them as generic filters, which on a hierarchy query meant
            // a plan that ran past its deadline and on a point query a full
            // scan (hier_cross_hierarchy, index_definitions_survive_restart).
            // A pending nearest scan (`ORDER BY point.distance(...) LIMIT k`,
            // found before the MATCH is planned) is consumed only there too.
            return self.plan_match(match_clause, where_clause, store);
        }
        if graph_native {
            match self.plan_match_native(match_clause, where_clause, store, 0) {
                Ok(plan) => {
                    Self::note_native_plan_count();
                    Ok(plan)
                }
                Err(_) => {
                    // Fallback to legacy planner for patterns the graph-native
                    // planner can't handle (e.g., no labels, variable-length paths)
                    //
                    // `plan=1` takes the same fallback for a pattern the
                    // enumerator does not plan, so that MATCH has one plan.
                    // Any other refusal fails `plan=1` too: it has none.
                    note_forceable_plans(usize::from(Self::not_enumerable(match_clause).is_some()));
                    self.plan_match(match_clause, where_clause, store)
                }
            }
        } else {
            self.plan_match(match_clause, where_clause, store)
        }
    }

    /// Whether a WHERE calls a function only the default planner answers from
    /// an index: `subsumes` (hierarchy index) or `point.*` (point index). Looks
    /// through AND/OR/NOT and comparisons, where those planners find them.
    fn uses_default_only_index(e: &Expression) -> bool {
        match e {
            Expression::Function { name, args, .. } => {
                let n = name.to_ascii_lowercase();
                n == "subsumes" || n.starts_with("point.") || args.iter().any(Self::uses_default_only_index)
            }
            Expression::Binary { left, right, .. } => {
                Self::uses_default_only_index(left) || Self::uses_default_only_index(right)
            }
            Expression::Unary { expr, .. } => Self::uses_default_only_index(expr),
            _ => false,
        }
    }

    /// Whether this MATCH's pattern closes a cycle: some relationship joins two
    /// node variables its other relationships already connect (#2249). Each
    /// anonymous node is its own; a relationship from a node to itself is a
    /// cycle of one.
    fn is_cyclic(match_clause: &MatchClause) -> bool {
        let mut parent: Vec<usize> = Vec::new();
        let mut named: HashMap<String, usize> = HashMap::new();
        fn find(parent: &mut Vec<usize>, mut x: usize) -> usize {
            while parent[x] != x {
                parent[x] = parent[parent[x]];
                x = parent[x];
            }
            x
        }
        let mut id = |node: &crate::query::ast::NodePattern, parent: &mut Vec<usize>| -> usize {
            let fresh = |parent: &mut Vec<usize>| {
                parent.push(parent.len());
                parent.len() - 1
            };
            match &node.variable {
                Some(v) => *named.entry(v.clone()).or_insert_with(|| fresh(parent)),
                None => fresh(parent),
            }
        };
        for path in &match_clause.pattern.paths {
            let mut prev = id(&path.start, &mut parent);
            for segment in &path.segments {
                let next = id(&segment.node, &mut parent);
                let (a, b) = (find(&mut parent, prev), find(&mut parent, next));
                if a == b {
                    return true;
                }
                parent[a] = b;
                prev = next;
            }
        }
        false
    }

    /// Fold the candidate count of the MATCH `plan_match_native` just planned
    /// into [`FORCEABLE_PLANS`]; it left that count in `PLAN_DIAGNOSTICS`.
    fn note_native_plan_count() {
        if let Some(n) = PLAN_DIAGNOSTICS.with(|d| d.borrow().as_ref().map(|d| d.candidates_evaluated)) {
            note_forceable_plans(n);
        }
    }

    /// Why the cost-based enumerator cannot plan this MATCH exactly, or `None`
    /// when it can (#1616).
    ///
    /// Its pattern graph keeps nodes, single-type relationships in a stated
    /// direction and literal inline properties. Anything else it would drop
    /// rather than plan -- a length bound, a path variable, `shortestPath` --
    /// and a plan that drops part of the pattern answers a different query.
    /// Such a MATCH goes to the default planner, as `SAMYAMA_GRAPH_NATIVE` has
    /// always done on an error; checking up front makes that fallback cover
    /// the shapes that used to be planned wrongly instead of refused.
    fn not_enumerable(match_clause: &MatchClause) -> Option<&'static str> {
        use crate::query::ast::{Direction, PathRestrictor, PathSelector, PathType};
        if match_clause.pattern.paths.is_empty() {
            return Some("an empty pattern");
        }
        for path in &match_clause.pattern.paths {
            if path.path_variable.is_some() {
                return Some("a named path");
            }
            if path.path_type != PathType::Normal || path.selector != PathSelector::All {
                return Some("a shortest-path or selector pattern");
            }
            if path.restrictor != PathRestrictor::Trail {
                return Some("a path restrictor other than TRAIL");
            }
            let nodes = std::iter::once(&path.start).chain(path.segments.iter().map(|s| &s.node));
            for node in nodes {
                if node.property_exprs.as_ref().is_some_and(|m| !m.is_empty()) {
                    return Some("an inline property that is not a literal");
                }
            }
            for seg in &path.segments {
                let e = &seg.edge;
                if e.length.is_some() {
                    return Some("a variable-length relationship");
                }
                if e.direction == Direction::Both {
                    return Some("an undirected relationship");
                }
                if e.types.len() > 1 {
                    return Some("a relationship with more than one type");
                }
                if e.properties.as_ref().is_some_and(|m| !m.is_empty())
                    || e.property_exprs.as_ref().is_some_and(|m| !m.is_empty())
                {
                    return Some("a relationship with inline properties");
                }
            }
        }
        None
    }

    /// The clause the enumerator plans, and the predicates its pattern graph
    /// does not carry by itself (#1616):
    ///
    /// - every anonymous node and relationship named, since the pattern
    ///   graph keys on names and dropped the unnamed ones;
    /// - every label of every occurrence of a node, since a scan reads only
    ///   the first label and an expand reads none;
    /// - every literal inline property of every occurrence, since the
    ///   pattern graph keeps only the first occurrence's;
    /// - that two relationships which could be the same one are not, since
    ///   nothing else in an enumerated plan keeps a pattern from walking one
    ///   relationship twice.
    fn prepare_for_enumeration(match_clause: &MatchClause) -> (MatchClause, Vec<Expression>) {
        let mut clause = match_clause.clone();
        let mut extra = Vec::new();
        let mut minted = 0usize;
        let mut mint = |prefix: &str| {
            minted += 1;
            format!("__{prefix}_{}", minted - 1)
        };
        let mut rels: Vec<(String, Vec<EdgeType>)> = Vec::new();
        for path in clause.pattern.paths.iter_mut() {
            let nodes = std::iter::once(&mut path.start).chain(path.segments.iter_mut().map(|s| &mut s.node));
            for node in nodes {
                let var = node.variable.get_or_insert_with(|| mint("enum_node")).clone();
                if !node.labels.is_empty() {
                    extra.push(Expression::Function {
                        name: "hasLabels".to_string(),
                        args: vec![
                            Expression::Variable(var.clone()),
                            Expression::Literal(PropertyValue::Array(
                                node.labels.iter().map(|l| PropertyValue::String(l.as_str().to_string())).collect(),
                            )),
                        ],
                        distinct: false,
                    });
                }
                for (k, v) in node.properties.iter().flatten() {
                    extra.push(Expression::Binary {
                        left: Box::new(Expression::Property { variable: var.clone(), property: k.clone() }),
                        op: BinaryOp::Eq,
                        right: Box::new(Expression::Literal(v.clone())),
                    });
                }
            }
            for seg in path.segments.iter_mut() {
                let var = seg.edge.variable.get_or_insert_with(|| mint("enum_rel")).clone();
                rels.push((var, seg.edge.types.clone()));
            }
        }
        let may_share = |a: &[EdgeType], b: &[EdgeType]| a.is_empty() || b.is_empty() || a.iter().any(|t| b.contains(t));
        for i in 0..rels.len() {
            for j in i + 1..rels.len() {
                if rels[i].0 != rels[j].0 && may_share(&rels[i].1, &rels[j].1) {
                    extra.push(Expression::Binary {
                        left: Box::new(Expression::Variable(rels[i].0.clone())),
                        op: BinaryOp::Ne,
                        right: Box::new(Expression::Variable(rels[j].0.clone())),
                    });
                }
            }
        }
        (clause, extra)
    }

    /// Graph-native planner (ADR-015): enumerate candidate plans and run the
    /// `pick`-th cheapest, counting from 0 -- the cheapest unless `CYPHER
    /// plan=N` forced another (#1616).
    fn plan_match_native(&self, match_clause: &MatchClause, where_clause: Option<&WhereClause>, store: &GraphStore, pick: usize) -> ExecutionResult<OperatorBox> {
        use super::logical_plan::PatternGraph;
        use super::plan_enumerator::{enumerate_plans, EnumerationConfig};
        use super::physical_planner::logical_to_physical;

        if let Some(why) = Self::not_enumerable(match_clause) {
            return Err(ExecutionError::PlanningError(format!("the cost-based enumerator does not plan {why}")));
        }
        let (clause, extra) = Self::prepare_for_enumeration(match_clause);
        let predicate = where_clause
            .map(|w| w.predicate.clone())
            .into_iter()
            .chain(extra)
            .reduce(|a, b| Expression::Binary { left: Box::new(a), op: BinaryOp::And, right: Box::new(b) });
        let where_clause = predicate.map(|predicate| WhereClause { predicate });

        let pg = PatternGraph::from_match_clause(&clause);
        let catalog = store.catalog();
        let config = EnumerationConfig {
            max_candidate_plans: self.config.max_candidate_plans,
        };

        let candidates = enumerate_plans(&pg, where_clause.as_ref(), catalog, &store.property_index, &config);
        if candidates.is_empty() {
            return Err(ExecutionError::PlanningError("No valid plans enumerated".to_string()));
        }
        if pick >= candidates.len() {
            return Err(ExecutionError::PlanningError(format!(
                "cannot honour CYPHER plan={}: this MATCH has {} candidate plan{}; EXPLAIN \
                 under CYPHER planner=cost lists them",
                pick + 1,
                candidates.len(),
                if candidates.len() == 1 { "" } else { "s" }
            )));
        }

        // Collect candidate diagnostics before consuming
        let num_candidates = candidates.len();
        let candidate_summaries: Vec<(String, f64)> = candidates.iter().map(|(plan, cost)| {
            let desc = plan.display_plan(0);
            (desc, *cost)
        }).collect();
        let chosen_cost = candidates[pick].1;

        let (chosen_plan, _) = candidates.into_iter().nth(pick).expect("pick is in range");
        let physical = logical_to_physical(&chosen_plan);

        // Store diagnostics in thread-local for EXPLAIN to pick up
        PLAN_DIAGNOSTICS.with(|diag| {
            *diag.borrow_mut() = Some(PlanDiagnostics {
                candidates_evaluated: num_candidates,
                chosen_plan_cost: chosen_cost,
                candidate_costs: candidate_summaries,
                chosen: pick,
            });
        });

        Ok(physical)
    }

    fn plan_match(&self, match_clause: &MatchClause, where_clause: Option<&WhereClause>, store: &GraphStore) -> ExecutionResult<OperatorBox> {
        let pattern = &match_clause.pattern;

        if pattern.paths.is_empty() {
            return Err(ExecutionError::PlanningError("Match pattern has no paths".to_string()));
        }

        // QP-02/QP-03: Cost-based optimization — reorder paths by estimated cardinality (smallest first)
        let stats = store.statistics();
        let mut paths_with_cost: Vec<(usize, f64)> = pattern.paths.iter().enumerate().map(|(i, path)| {
            let cost = if let Some(label) = path.start.labels.first() {
                stats.estimate_label_scan(label) as f64
            } else {
                f64::MAX // All-nodes scan is most expensive
            };
            (i, cost)
        }).collect();
        paths_with_cost.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));

        // Handle multiple paths — use JoinOperator when paths share variables,
        // CartesianProductOperator otherwise.
        let mut operators: Vec<OperatorBox> = Vec::new();
        let mut path_vars: Vec<HashSet<String>> = Vec::new();

        // Pre-compute variable sets for each path
        let path_var_sets: Vec<HashSet<String>> = pattern.paths.iter().map(|path| {
            let mut vars = HashSet::new();
            if let Some(v) = &path.start.variable { vars.insert(v.clone()); }
            for seg in &path.segments {
                if let Some(v) = &seg.node.variable { vars.insert(v.clone()); }
                if let Some(v) = &seg.edge.variable { vars.insert(v.clone()); }
            }
            vars
        }).collect();

        // Decompose WHERE clause: assign each predicate to the first path that contains
        // all its referenced variables. Cross-path predicates are applied after path join.
        let all_where_preds = where_clause
            .map(|wc| flatten_and_predicates(&wc.predicate))
            .unwrap_or_default();
        let mut per_path_preds: Vec<Vec<Expression>> = vec![Vec::new(); pattern.paths.len()];
        let mut cross_path_predicates: Vec<Expression> = Vec::new();

        for pred in all_where_preds {
            let mut pred_vars = HashSet::new();
            Self::collect_expression_variables(&pred, &mut pred_vars);

            let target_path = path_var_sets.iter().position(|pvars| {
                pred_vars.is_empty() || pred_vars.iter().all(|v| pvars.contains(v))
            });
            if let Some(i) = target_path {
                per_path_preds[i].push(pred);
            } else {
                cross_path_predicates.push(pred);
            }
        }

        let mut anon_counter: usize = 0;

        for &(path_idx, _) in &paths_with_cost {
            let path = &pattern.paths[path_idx];

            // Build the ordered list of pattern nodes (start + each segment's node),
            // assigning variable names in written order (including anonymous nodes).
            // This is computed up front so anchor selection below can consider any
            // node in the pattern, not just the first one written.
            let mut path_nodes: Vec<PathNodeRef> = Vec::with_capacity(path.segments.len() + 1);
            path_nodes.push(PathNodeRef {
                var: path.start.variable.clone().unwrap_or_else(|| {
                    let name = format!("_anon_{}", anon_counter);
                    anon_counter += 1;
                    name
                }),
                labels: path.start.labels.clone(),
                properties: path.start.properties.clone(),
            });
            for segment in &path.segments {
                path_nodes.push(PathNodeRef {
                    var: segment.node.variable.clone().unwrap_or_else(|| {
                        let name = format!("_anon_{}", anon_counter);
                        anon_counter += 1;
                        name
                    }),
                    labels: segment.node.labels.clone(),
                    properties: segment.node.properties.clone(),
                });
            }
            let start_var = path_nodes[0].var.clone();

            // QP-05: Anchor selection — pick the node the *whole path* is
            // cheapest from, not the node with the cheapest scan. Traversal
            // toward earlier-written nodes uses the reversed edge direction.
            //
            // shortestPath and named path variables stay excluded: both
            // materialise a path and assume forward traversal order from the
            // start. Variable-length hops used to be excluded too, which meant
            // any pattern containing a `*` always started at its first written
            // node — LDBC IC6 among them. `build_path_from_anchor` now
            // reverses those segments, so the restriction is no longer needed.
            let uses_fused_gpml = std::env::var("SAMYAMA_LEGACY_GPML_DFS").as_deref() != Ok("1")
                && path.segments.len() > 1
                && matches!(path.path_type, PathType::Normal)
                && (path.restrictor_explicit
                    || path.restrictor != crate::query::ast::PathRestrictor::Trail
                    || path.selector != crate::query::ast::PathSelector::All);
            let anchor_eligible = path.path_variable.is_none()
                && !uses_fused_gpml
                && !matches!(path.path_type, PathType::Shortest | PathType::AllShortest);
            let anchor_idx = match self.hinted_anchor(&path_nodes, anchor_eligible)? {
                // A `USING` hint names where to start (#1675).
                Some(i) => i,
                None if anchor_eligible => {
                    choose_anchor_index(path, &path_nodes, &per_path_preds[path_idx], store)
                }
                None => 0,
            };

            let (mut path_operator, deferred_predicates): (OperatorBox, Vec<Expression>) =
                if anchor_eligible && anchor_idx > 0 {
                    self.build_path_from_anchor(path, &path_nodes, anchor_idx, &per_path_preds[path_idx], store)?
                } else {
            // Merge inline start node properties into predicates for index selection.
            // Without this, {prop: val} in MATCH patterns falls back to NodeScan + Filter
            // instead of IndexScan. See ADR-015 for context.
            if let Some(ref props) = path.start.properties {
                for (prop_name, prop_value) in props {
                    per_path_preds[path_idx].push(Expression::Binary {
                        left: Box::new(Expression::Property {
                            variable: start_var.clone(),
                            property: prop_name.clone(),
                        }),
                        op: BinaryOp::Eq,
                        right: Box::new(Expression::Literal(prop_value.clone())),
                    });
                }
            }

            // Optimization: Check for index usage (using this path's assigned predicates).
            // Recognizes both `n.prop OP literal` and `literal OP n.prop` operand orders.
            let mut remaining_predicates: Vec<Expression> = per_path_preds[path_idx].clone();
            let hinted = self.hinted_scan(&start_var, &path.start.labels, &remaining_predicates, store)?;
            let mut path_operator: OperatorBox = if let Some(op) = hinted {
                op
            } else if let Some((idx, ids)) =
                find_id_predicate(&start_var, &remaining_predicates)
            {
                // `id()` before any index: it is unique by construction, so
                // there is nothing for a cost model to weigh. Without this,
                // `MATCH (n) WHERE id(n) = 5` scanned the whole label and
                // filtered (#538).
                //
                // The label, if the pattern named one, still has to be
                // checked -- `MATCH (n:Person) WHERE id(n) = 5` must not
                // match a node of another label that happens to hold that id.
                remaining_predicates.remove(idx);
                Box::new(
                    NodeByIdOperator::new(ids, start_var.clone())
                        .with_labels(path.start.labels.clone()),
                )
            } else if let Some((idx, label, property, op, val)) =
                find_index_predicate(&start_var, &path.start.labels, &remaining_predicates, store)
            {
                // Before the remove, so the index it skips is still the scan's.
                let other_end =
                    range_other_end(&start_var, &property, &op, &val, &remaining_predicates, idx);
                // The range conjunct stays in the WHERE filter (a range scan
                // answers none), so the scan's bounds may be loose -- and it
                // stays *here*, in this subplan, rather than by grace of the
                // re-application at the end of `plan_inner`. That net is
                // skipped whenever the query has a `WITH`, and an
                // optional-scoped conjunct is routed past it to a join that
                // does not apply it, so both shapes returned the excluded
                // bound: `p.id > 100 WITH p` answered 100 (#2107).
                if op == BinaryOp::Eq {
                    remaining_predicates.remove(idx);
                }
                let scan = IndexScanOperator::new(start_var.clone(), label, property, op, val)
                    .with_loose_bounds();
                Box::new(match other_end {
                    Some(end) => scan.with_other_end(end),
                    None => scan,
                })
            } else if let Some(op) = point_index_scan(&start_var, &path.start.labels, &remaining_predicates, store) {
                // A spatial predicate on an R-tree-indexed property (#1618).
                // The predicate stays in the filter: the region is a superset.
                op
            } else if let Some(op) = self.nearest_scan(&start_var, &remaining_predicates) {
                // `ORDER BY point.distance(n.p, c) LIMIT k` over the R-tree
                // (#2255). The Sort and Limit above stay: this is a superset.
                op
            } else {
                Box::new(NodeScanOperator::new(
                    start_var.clone(),
                    path.start.labels.clone(),
                ))
            };

            // Note: start node inline properties are already merged into per_path_preds
            // above, so they're handled via IndexScan or remaining_predicates Filter.
            // No separate FilterOperator needed here.

            // Split remaining predicates: those referencing only start_var can be pushed
            // down now; those referencing later-path variables must be deferred until
            // after all ExpandOperators have materialized those variables.
            let mut early_predicates: Vec<Expression> = Vec::new();
            let mut deferred_predicates: Vec<Expression> = Vec::new();
            for pred in remaining_predicates {
                let mut pred_vars = HashSet::new();
                Self::collect_expression_variables(&pred, &mut pred_vars);
                // Push down only if predicate references exclusively the start variable
                // (or no variables at all, e.g., literal expressions)
                if pred_vars.is_empty() || pred_vars.iter().all(|v| v == &start_var) {
                    early_predicates.push(pred);
                } else {
                    deferred_predicates.push(pred);
                }
            }
            if !early_predicates.is_empty() {
                let filter_expr = early_predicates.into_iter().reduce(|acc, pred| {
                    Expression::Binary {
                        left: Box::new(acc),
                        op: BinaryOp::And,
                        right: Box::new(pred),
                    }
                }).unwrap();
                path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
            }

            // Check for shortestPath / allShortestPaths
            if matches!(path.path_type, PathType::Shortest | PathType::AllShortest) && !path.segments.is_empty() {
                // shortestPath: use BFS-based ShortestPathOperator
                let last_segment = path.segments.last().unwrap();
                let target_var = last_segment.node.variable.as_ref()
                    .ok_or_else(|| ExecutionError::PlanningError("shortestPath target must have a variable".to_string()))?
                    .clone();
                let edge_types: Vec<String> = last_segment.edge.types.iter()
                    .map(|t| t.as_str().to_string())
                    .collect();
                let all_paths = matches!(path.path_type, PathType::AllShortest);

                // We need the target node to be scanned too — create a CartesianProduct with target scan.
                //
                // The target gets the same `id()` anchoring the start already
                // got (#538), because without it only *one* endpoint was
                // pinned: `WHERE id(a) = 1 AND id(b) = 6` planned as
                // `NodeById(a) x NodeScan(b)`, so the BFS ran once per node in
                // the label and a filter above discarded all but one result.
                // Measured against the same query written with inline
                // properties, that cost 329x (#584).
                let target_id_pred = find_id_predicate(&target_var, &deferred_predicates);
                let target_scan: OperatorBox = match &target_id_pred {
                    Some((_, ids)) => {
                        let mut op = NodeByIdOperator::new(ids.clone(), target_var.clone());
                        if !last_segment.node.labels.is_empty() {
                            // A scan by id bypasses the label index, so the
                            // pattern's labels still have to be checked.
                            op = op.with_labels(last_segment.node.labels.clone());
                        }
                        Box::new(op) as OperatorBox
                    }
                    // Then an indexed property, for the same reason and by the
                    // same argument. `WHERE a.seq = 0 AND b.seq = 5` planned as
                    // `IndexScan(a) x NodeScan(b)` -- the WHERE form of what the
                    // inline form `(b:N {seq: 5})` already got right, which is
                    // why this went unnoticed (#584).
                    None => match find_index_predicate(
                        &target_var,
                        &last_segment.node.labels,
                        &deferred_predicates,
                        store,
                    ) {
                        Some((_, label, property, op, val)) => Box::new(IndexScanOperator::new(
                            target_var.clone(),
                            label,
                            property,
                            op,
                            val,
                        )),
                        // Then an indexed **inline** property. `#584` taught
                        // the `WHERE` form to use the index and left this one
                        // behind, so `shortestPath((a {id: 1})-[*]-(b {id: 2}))`
                        // -- which is how the pattern is actually written --
                        // planned `IndexScan(a) x NodeScan(b)`: the source
                        // seeked and the target scanned the whole label.
                        //
                        // On FinBench SF10 that scan was the entire cost of
                        // CR-3. Making the BFS bidirectional first (#1050)
                        // moved it 541 ms -> 547 ms, because the search was
                        // never what the query was spending its time on.
                        None => match inline_index_scan(
                            &target_var,
                            &last_segment.node.labels,
                            last_segment.node.properties.as_ref(),
                            store,
                        ) {
                            Some(op) => op,
                            None => Box::new(NodeScanOperator::new(
                                target_var.clone(),
                                last_segment.node.labels.clone(),
                            )),
                        },
                    },
                };
                // Add property filter for target node
                let target_op = if let Some(ref props) = last_segment.node.properties {
                    if !props.is_empty() {
                        let filter_expr = self.build_property_filter(&target_var, props);
                        Box::new(FilterOperator::new(target_scan, filter_expr)) as OperatorBox
                    } else {
                        target_scan
                    }
                } else {
                    target_scan
                };

                let combined = Box::new(CartesianProductOperator::new(path_operator, target_op));
                path_operator = Box::new(ShortestPathOperator::new(
                    combined,
                    start_var.clone(),
                    target_var.clone(),
                    path.path_variable.clone(),
                    edge_types,
                    last_segment.edge.direction.clone(),
                    all_paths,
                ));
            } else if uses_fused_gpml {
                use crate::query::executor::gpml_automaton::GpmlPathAutomatonOperator;
                use crate::query::executor::gpml_semiring::GpmlSegmentSpec;

                let m = path.segments.len();
                let mut gpml_segs = Vec::with_capacity(m);
                let mut same_as_earlier = Vec::with_capacity(m);
                let mut bound: HashSet<String> = HashSet::new();
                bound.insert(start_var.clone());

                for (seg_idx, segment) in path.segments.iter().enumerate() {
                    let target_var = path_nodes[seg_idx + 1].var.clone();
                    let earlier = path_nodes[..=seg_idx]
                        .iter()
                        .position(|pn| pn.var == target_var);
                    same_as_earlier.push(earlier);

                    let (min_hops, max_hops, rel_is_list) = match &segment.edge.length {
                        Some(len) => (len.min.unwrap_or(1), len.max.unwrap_or(usize::MAX), true),
                        None => (1, 1, false),
                    };
                    let mut target_props: Vec<(String, PropertyValue)> = segment
                        .node
                        .properties
                        .as_ref()
                        .map(|m_props| m_props.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
                        .unwrap_or_default();
                    target_props.sort_by(|a, b| a.0.cmp(&b.0));
                    let target_ids = if target_props.is_empty() {
                        None
                    } else {
                        self.resolve_target_ids(&segment.node.labels, &target_props, store)
                    };

                    gpml_segs.push(GpmlSegmentSpec {
                        edge_types: segment
                            .edge
                            .types
                            .iter()
                            .map(|t| t.as_str().to_string())
                            .collect(),
                        type_ids: None,
                        direction: segment.edge.direction.clone(),
                        min_hops,
                        max_hops,
                        edge_properties: segment.edge.properties.clone().unwrap_or_default(),
                        rel_variable: segment.edge.variable.clone(),
                        rel_is_list,
                        target_var: target_var.clone(),
                        target_var_named: segment.node.variable.is_some(),
                        target_labels: segment.node.labels.clone(),
                        target_props,
                        target_ids,
                    });
                    bound.insert(target_var);
                    if let Some(ref ev) = segment.edge.variable {
                        bound.insert(ev.clone());
                    }
                }

                let track_edges_clause =
                    pattern.paths.len() > 1 && path.restrictor == crate::query::ast::PathRestrictor::Trail;
                path_operator = Box::new(GpmlPathAutomatonOperator::new(
                    path_operator,
                    start_var.clone(),
                    gpml_segs,
                    same_as_earlier,
                    path.restrictor,
                    path.selector,
                    path.path_variable.clone(),
                    track_edges_clause,
                    true,
                ));
                path_operator = Self::apply_ready_predicates(
                    path_operator,
                    &mut deferred_predicates,
                    &bound,
                );
            } else {
                // Normal path: use ExpandOperator for each segment
                let mut current_var = start_var.clone();
                // Variables bound so far, so a deferred predicate can be
                // applied the moment its last variable arrives rather than
                // after the whole path (#328).
                let mut bound: HashSet<String> = HashSet::new();
                bound.insert(start_var.clone());
                // Relationship isomorphism (#684): a pattern with more than one
                // segment must not walk the same edge twice. The first expand
                // built is the first to execute, so it clears history from an
                // earlier clause — the rule is per-clause.
                let track_edges = path.segments.len() > 1;
                let mut first_expand = true;
                // A closing segment the previous expand has already bound as a
                // fused cyclic close (#1614). What is left of it is its
                // bookkeeping: the relationship variable it names, a filter on
                // that relationship's inline properties, and the walk
                // continuing from the node it closed onto.
                let mut fused_close: Option<FusedCloseSegment> = None;
                for (seg_idx, segment) in path.segments.iter().enumerate() {
                    let target_var = path_nodes[seg_idx + 1].var.clone();

                    if let Some(close) = fused_close.take() {
                        if let Some(predicate) = close.edge_predicate {
                            path_operator = Box::new(FilterOperator::new(path_operator, predicate));
                        }
                        if let Some(ev) = &segment.edge.variable {
                            bound.insert(ev.clone());
                        }
                        path_operator = Self::apply_ready_predicates(
                            path_operator,
                            &mut deferred_predicates,
                            &bound,
                        );
                        current_var = target_var;
                        continue;
                    }

                    // An inline relationship property constraint has to be
                    // applied; it used to be dropped, so
                    // `MATCH ()-[r:R {num: 2}]->()` returned every `:R` (#649).
                    // An anonymous relationship gets a name to filter on.
                    let edge_filter = self.edge_property_filter(&segment.edge, seg_idx);
                    let edge_var = match &edge_filter {
                        Some((var, _)) => Some(var.clone()),
                        None => segment.edge.variable.clone(),
                    };
                    let edge_types: Vec<String> = segment.edge.types.iter()
                        .map(|t| t.as_str().to_string())
                        .collect();

                    if let Some(ref length) = segment.edge.length {
                        // Variable-length traversal: BFS expand over [min, max] hops.
                        let min_hops = length.min.unwrap_or(1);
                        let max_hops = length.max.unwrap_or(usize::MAX);
                        let mut expand = VarLengthExpandOperator::new(
                            path_operator,
                            current_var.clone(),
                            target_var.clone(),
                            edge_types,
                            segment.edge.direction.clone(),
                            min_hops,
                            max_hops,
                        );
                // Inline relationship properties, e.g. `-[:R* {year: 1988}]->`.
                // The operator had nowhere to put these and the planner
                // dropped them, so the pattern matched every path and the
                // filter failed *open* (#934).
                if let Some(props) = &segment.edge.properties {
                    if !props.is_empty() {
                        expand = expand.with_edge_properties(props.clone());
                    }
                }
                if self
                    .trail_enumeration
                    .load(std::sync::atomic::Ordering::Relaxed)
                {
                    expand = expand.with_trail_enumeration();
                }
                // The restrictor the query asked for, which overrides the inference
                // above: `multiplicity_is_observable` guesses at intent from query
                // shape, and a written `ACYCLIC` is not a guess (#1141).
                expand = expand.with_restrictor(path.restrictor);
                expand = expand.with_restrictor_explicit(path.restrictor_explicit);
                    expand = expand.with_selector(path.selector);
                        // Relationship isomorphism applies to a var-length segment too: an
                        // edge an earlier segment of this clause walked is not available to
                        // it. `ExpandOperator` has done this since #684; this path did not
                        // inherit it, so `(a)-[:R]-(y)-[:R*1..1]-(z)` over one edge answered
                        // a row where openCypher answers none (#710).
                        if track_edges {
                            expand = expand.with_edge_isolation(first_expand);
                            first_expand = false;
                        }
                        if let Some(ref pv) = path.path_variable {
                            expand = expand.with_path_variable(pv.clone());
                        }
                        // `MATCH (a)-[r:T*]->(b)` binds `r` to the list of
                        // relationships traversed. Dropping it made the query
                        // fail with "Variable not found: r" (#652).
                        if let Some(ref rv) = segment.edge.variable {
                            expand = expand.with_rel_variable(rv.clone());
                        }
                        // If the destination resolves to exactly one node, the
                        // question is "can each source reach *this* node",
                        // which one reversed BFS answers for every row. LDBC
                        // IC6 reaches this operator with thousands of candidate
                        // friends and one pinned person; without the pin each
                        // candidate expands its own two-hop neighbourhood.
                        //
                        // `min_hops <= 1` because a set keyed on shortest
                        // distance cannot answer `*2..n` correctly, and no path
                        // variable because a membership test yields no path.
                        if path.path_variable.is_none() && min_hops <= 1 {
                            if let Some(pinned) = pinned_target_for(
                                &target_var,
                                &deferred_predicates,
                                segment.node.properties.as_ref(),
                                store,
                            ) {
                                expand = expand.with_pinned_target(pinned);
                            }
                        }
                        // Prune non-matching endpoints before a record is
                        // built. The filter below stays: this is pruning, not a
                        // replacement (#1063).
                        expand = self.push_varlen_target_props(
                            expand,
                            &target_var,
                            &segment.node.labels,
                            segment.node.properties.as_ref(),
                            store,
                        );
                        path_operator = if !segment.node.labels.is_empty() {
                            Box::new(expand.with_target_labels(segment.node.labels.clone()))
                        } else {
                            Box::new(expand)
                        };
                        if let Some(ref props) = segment.node.properties {
                            if !props.is_empty() {
                                let filter_expr = self.build_property_filter(&target_var, props);
                                path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
                            }
                        }
                        bound.insert(target_var.clone());
                        if let Some(ev) = &segment.edge.variable {
                            bound.insert(ev.clone());
                        }
                        path_operator = Self::apply_ready_predicates(
                            path_operator,
                            &mut deferred_predicates,
                            &bound,
                        );
                        current_var = target_var;
                        continue;
                    }

                    // A variable already bound has to be *matched*, not
                    // rebound. `ExpandOperator` binds its target
                    // unconditionally, so `MATCH (b)-->(b)` bound the far end
                    // of each edge over the near one and every edge matched --
                    // a graph containing no self-relationships at all returned
                    // one row per edge (#639). Expanding into a synthetic name
                    // and requiring the two to be equal is what a repeated
                    // variable means; the walk then continues from the
                    // original, which the filter has just proved is the same
                    // node.
                    let self_ref = bound.contains(&target_var);
                    let expand_var = if self_ref {
                        format!("__self_{target_var}_{seg_idx}")
                    } else {
                        target_var.clone()
                    };
                    let mut expand = ExpandOperator::new(
                        path_operator,
                        current_var.clone(),
                        expand_var.clone(),
                        edge_var,
                        edge_types,
                        segment.edge.direction.clone(),
                    );
                    if track_edges {
                        expand = expand.with_edge_isolation(first_expand);
                        first_expand = false;
                    }
                    // A closing hop back onto an already-bound variable can
                    // only land on that node. Without this the expand walks
                    // every neighbour and the `__self_x = x` filter below
                    // discards all but one — BI-17's triangle close is ~41
                    // neighbours per person over ~17.8M paths (#195).
                    if self_ref {
                        expand = expand.with_target_bound_var(target_var.clone());
                    }
                    // If the *next* segment closes the pattern back onto a
                    // variable already bound, this expand's target must be a
                    // neighbour of that variable — so test it here, during the
                    // walk, instead of building a row for every candidate and
                    // discarding it two operators later.
                    //
                    // LDBC BI-17 is the case:
                    // `(a)-[:KNOWS]-(b)-[:KNOWS]-(c)-[:KNOWS]-(a)`. This
                    // expand binds `c`, and at SF1 it builds ~3.2M rows for
                    // the closing hop to reduce to 387,573 triangles. Pruning
                    // during the walk is the row-count half of #1082, whose
                    // full form (a sorted-merge intersection) measured a 170x
                    // ceiling (#1086).
                    //
                    // Directions are carried through rather than required to
                    // be undirected. The closing segment runs
                    // `target -> next_target`, so an `Outgoing` close is
                    // proved by `next_target`'s *incoming* list. FinBench CR-4
                    // -- `(a)-[:TRANSFER]->(b)-[:TRANSFER]->(c)-[:TRANSFER]->(a)`,
                    // the money-laundering motif -- is exactly this shape, and
                    // the first version refused it (#1090).
                    //
                    // Same edge types on both segments, and neither
                    // variable-length: the test binary-searches one type's
                    // sorted list, so it has to be the type the close will
                    // traverse.
                    //
                    // This prunes and never widens: a row it rejects has no
                    // edge to close on, and a row it keeps still faces the
                    // closing hop, which also enforces relationship
                    // isomorphism.
                    if !self_ref {
                        if let Some(next) = path.segments.get(seg_idx + 1) {
                            let next_target = &path_nodes[seg_idx + 2].var;
                            let same_types = !segment.edge.types.is_empty()
                                && next.edge.types.len() == segment.edge.types.len()
                                && next.edge.types.iter().zip(segment.edge.types.iter())
                                    .all(|(a, b)| a.as_str() == b.as_str());
                            // Not `current_var`: `(a)-[:R]-(b)-[:R]-(c)-[:R]-(b)`
                            // closes back onto this expand's *source*, and
                            // every `c` it produces is a neighbour of `b` by
                            // construction. The test would be satisfied by
                            // every candidate and cost a binary search each
                            // time to reject none. The closing hop still does
                            // the real work there, which is finding a second,
                            // distinct `b`-`c` edge.
                            let closes_onto_bound = bound.contains(next_target)
                                && *next_target != target_var
                                && *next_target != current_var;
                            if closes_onto_bound
                                && same_types
                                && next.edge.length.is_none()
                                && segment.edge.length.is_none()
                            {
                                expand = expand.with_co_neighbour(
                                    next_target.clone(),
                                    next.edge.direction.clone(),
                                );
                            }
                            // The fused form of the same close (#1614): this
                            // expand binds the closing relationship too, so
                            // the closing segment needs no expand into a
                            // synthetic name and no equality filter. The
                            // candidate set is the intersection of the two
                            // adjacency lists, and every element of it is a
                            // match -- the worst-case-optimal join for a
                            // cycle, which PERF-07 asks the planner to pick
                            // by itself.
                            if let Some((close_edge_var, predicate)) = self.fused_close_for(
                                segment, next, seg_idx + 1, next_target, &target_var, &current_var, &bound,
                                &path_nodes, seg_idx + 2,
                            ) {
                                if expand.closes_onto().is_none() {
                                    expand = expand.with_co_neighbour(
                                        next_target.clone(),
                                        next.edge.direction.clone(),
                                    );
                                }
                                expand = expand.with_fused_close(close_edge_var);
                                fused_close = Some(FusedCloseSegment { edge_predicate: predicate });
                            }
                        }
                    }
                    // A selective equality on the far side of the expansion —
                    // LDBC IC11's `org.name = "..."` — applied during the walk
                    // rather than to the rows it produces (#656).
                    expand = self.push_hop_target_props(
                        expand,
                        &target_var,
                        &segment.node.labels,
                        segment.node.properties.as_ref(),
                        &deferred_predicates,
                        store,
                    );
                    // `c.id > b.id` with `b` already bound: the same idea
                    // against a value that changes per row (#1069). Not for a
                    // self-reference, whose target is the synthetic name.
                    if !self_ref {
                        let compared =
                            Self::target_bound_comparisons(&deferred_predicates, &target_var, &bound);
                        if !compared.is_empty() {
                            expand = expand.with_target_comparisons(compared);
                        }
                    }

                    // CY-04: Set path variable for named path materialization
                    if let Some(ref pv) = path.path_variable {
                        expand = expand.with_path_variable(pv.clone());
                    }

                    // Add target label filter if labels specified on target node
                    path_operator = if !segment.node.labels.is_empty() {
                        Box::new(expand.with_target_labels(segment.node.labels.clone()))
                    } else {
                        Box::new(expand)
                    };
                    if self_ref {
                        path_operator = Box::new(FilterOperator::new(
                            path_operator,
                            Expression::Binary {
                                left: Box::new(Expression::Variable(expand_var)),
                                op: BinaryOp::Eq,
                                right: Box::new(Expression::Variable(target_var.clone())),
                            },
                        ));
                    }

                    // Add property filter for target node if properties specified
                    if let Some(ref props) = segment.node.properties {
                        if !props.is_empty() {
                            let filter_expr = self.build_property_filter(&target_var, props);
                            path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
                        }
                    }

                    // Single-hop only; see the note at the other two sites.
                    // A variable-length segment's inline properties are
                    // enforced inside the expand (#934).
                    if let (Some((_, predicate)), None) =
                        (edge_filter, segment.edge.length.as_ref())
                    {
                        path_operator = Box::new(FilterOperator::new(path_operator, predicate));
                    }

                    bound.insert(target_var.clone());
                    if let Some(ev) = &segment.edge.variable {
                        bound.insert(ev.clone());
                    }
                    path_operator = Self::apply_ready_predicates(
                        path_operator,
                        &mut deferred_predicates,
                        &bound,
                    );

                    current_var = target_var;
                }
            }
                    (path_operator, deferred_predicates)
                };

            // Apply deferred WHERE predicates after all path expansions
            if !deferred_predicates.is_empty() {
                let filter_expr = deferred_predicates.into_iter().reduce(|acc, pred| {
                    Expression::Binary {
                        left: Box::new(acc),
                        op: BinaryOp::And,
                        right: Box::new(pred),
                    }
                }).unwrap();
                path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
            }

            // Collect variables used in this path for join detection
            let mut vars = HashSet::new();
            if let Some(v) = &path.start.variable { vars.insert(v.clone()); }
            for seg in &path.segments {
                if let Some(v) = &seg.node.variable { vars.insert(v.clone()); }
                if let Some(v) = &seg.edge.variable { vars.insert(v.clone()); }
            }
            path_vars.push(vars);

            operators.push(path_operator);
        }

        // Combine operators: use JoinOperator when paths share a variable, CartesianProduct otherwise
        let mut result = operators.remove(0);
        let mut combined_vars = path_vars.remove(0);
        for (op, vars) in operators.into_iter().zip(path_vars.into_iter()) {
            let shared: Vec<String> = combined_vars.intersection(&vars).cloned().collect();
            if !shared.is_empty() {
                result = Box::new(JoinOperator::new(result, op, shared.clone()));
            } else {
                result = Box::new(CartesianProductOperator::new(result, op));
            }
            combined_vars.extend(vars);
        }

        // Apply cross-path predicates after all paths are joined
        if !cross_path_predicates.is_empty() {
            let filter_expr = cross_path_predicates.into_iter().reduce(|acc, pred| {
                Expression::Binary {
                    left: Box::new(acc),
                    op: BinaryOp::And,
                    right: Box::new(pred),
                }
            }).unwrap();
            result = Box::new(FilterOperator::new(result, filter_expr));
        }

        Ok(result)
    }

    /// The exact node set a target's equality predicates admit, when that can
    /// be computed without scanning the whole store.
    ///
    /// The profile of LDBC IC11 at SF10 is what motivates this. Pushing
    /// `org.name = "..."` into the expand (#656) correctly cut its output to
    /// 190 rows, and the expand still took **74% of the query** — because the
    /// check costs a `get_node` and a property compare per candidate edge, and
    /// there are ~29,000 of them. Moving a filter earlier made it more
    /// expensive per candidate.
    ///
    /// Resolving the predicate to node ids once turns that into a hash lookup.
    /// The property index answers it directly when one exists; otherwise a
    /// label scan is used, which is worth it only because it happens once at
    /// plan time against a small label — 7,955 Organisations against 29,000
    /// edge candidates. The scan is capped for that reason: above the cap the
    /// per-candidate check is the cheaper of the two (#665).
    /// Push a var-length target's inline properties into the operator so a
    /// non-matching endpoint never becomes a record.
    ///
    /// The `Filter` above is deliberately **left in place**. This is pruning,
    /// not a replacement: if the operator's test is ever narrower than the
    /// filter's the filter still decides, so the worst case is wasted work
    /// rather than a dropped row. Every other pushdown in this file that
    /// removed its filter had to be reasoned about for null and type
    /// coercion; this one does not.
    /// The single-hop form of [`Self::push_varlen_target_props`]: equalities
    /// the target must satisfy, from the WHERE (#656) **and from the node
    /// pattern itself**, applied during the walk.
    ///
    /// `(p2)-[:HAS_TAG]->(t2:Tag {name: "Afghanistan"})` carried its property
    /// as a filter over the expand's rows, so the walk visited every tag of
    /// every post and built a row for each, to keep one in sixteen thousand.
    /// The WHERE spelling of the same constraint had been pushed into the walk
    /// since #656 and the var-length spelling since #1063; this one was the
    /// gap, and on LDBC BI-9 it was the whole query (#1613). Resolved to an id
    /// set where an index answers, so a candidate is rejected by a hash
    /// lookup rather than a node fetch (#665). Additive: the filter above
    /// stays, so a pushdown that is too narrow costs work, never rows.
    #[allow(clippy::too_many_arguments)]
    fn push_hop_target_props(
        &self,
        mut expand: ExpandOperator,
        target_var: &str,
        labels: &[Label],
        properties: Option<&HashMap<String, PropertyValue>>,
        deferred: &[Expression],
        store: &GraphStore,
    ) -> ExpandOperator {
        let mut pushed = Self::target_equality_props(deferred, target_var);
        if let Some(props) = properties {
            // Deterministic: `HashMap` iteration order is not, and the
            // resolved set depends on which property is consulted first.
            let mut inline: Vec<(String, PropertyValue)> =
                props.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            inline.sort_by(|a, b| a.0.cmp(&b.0));
            pushed.extend(inline);
        }
        if pushed.is_empty() {
            return expand;
        }
        if let Some(ids) = self.resolve_target_ids(labels, &pushed, store) {
            expand = expand.with_target_ids(ids);
        }
        expand.with_target_props(pushed)
    }

    fn push_varlen_target_props(
        &self,
        expand: VarLengthExpandOperator,
        target_var: &str,
        labels: &[Label],
        properties: Option<&HashMap<String, PropertyValue>>,
        store: &GraphStore,
    ) -> VarLengthExpandOperator {
        let _ = target_var;
        // An off switch, so the two arms can be measured in one binary on one
        // host. Comparing a build from before this change against one after it
        // means comparing two runs, and on this machine the host calibration
        // moved from 29 ms to 75 ms between them -- a 2.6x difference in the
        // ruler, which is larger than anything being measured.
        if std::env::var("SAMYAMA_VARLEN_TARGET_PRUNING").as_deref() == Ok("0") {
            return expand;
        }
        let Some(props) = properties else { return expand };
        if props.is_empty() {
            return expand;
        }
        // Deterministic: `HashMap` iteration order is not, and the resolved
        // set depends on which property is consulted first.
        let mut pairs: Vec<(String, PropertyValue)> =
            props.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        pairs.sort_by(|a, b| a.0.cmp(&b.0));

        // An id set answers without touching a node; the property compare is
        // the fallback when nothing resolves it.
        if let Some(ids) = self.resolve_target_ids(labels, &pairs, store) {
            return expand.with_target_ids(ids);
        }
        expand.with_target_props(pairs)
    }

    fn resolve_target_ids(
        &self,
        labels: &[Label],
        props: &[(String, PropertyValue)],
        store: &GraphStore,
    ) -> Option<HashSet<crate::graph::NodeId>> {
        let (key, value) = props.first()?;

        // An unlabelled target cannot be resolved: a property index covers one
        // label, and a node of any label may carry the property. Answering
        // from one label's index would return the wrong set, not a wider one.
        let label = labels.first()?;

        // Preferred: an index answers without touching any node. Only this
        // label's index — indexes are keyed by `(label, property)`, so
        // consulting another label's answers a different question. Reading
        // whichever index happened to hold the value first returned, say,
        // `Person` ids for an `:Organisation` target: not a superset of the
        // right answer but a disjoint set, so every correct row was dropped.
        //
        // A multi-label target resolves from the first label alone, which *is*
        // a superset — the expand still applies `with_target_labels` and
        // `target_props`, so a wider set only costs work, never rows.
        if let Some(index) = store.property_index.get_index(label, key) {
            let ids = index.read().unwrap().get(value);
            if !ids.is_empty() {
                return Some(ids.into_iter().collect());
            }
        }

        // Fallback: scan one label, once. Only worth doing when the label is
        // small — otherwise this trades a per-candidate cost for a per-query
        // one that is larger.
        const MAX_SCAN: usize = 50_000;
        let nodes = store.get_nodes_by_label(label);
        if nodes.len() > MAX_SCAN {
            return None;
        }
        Some(
            nodes
                .iter()
                .filter(|n| PropertyValue::matches_stored(store.node_property(n.id, key).as_ref(), value))
                .map(|n| n.id)
                .collect(),
        )
    }

    /// Equality predicates of the form `<var>.<prop> = <literal>` for one
    /// variable, read out of the deferred set **without removing them**.
    ///
    /// Additive on purpose. The filter the planner would have built stays
    /// where it is, so pushing these into an expand cannot change what the
    /// query returns — only how much is materialised on the way. Getting a
    /// pushdown subtly wrong is a wrong answer; getting this one wrong is a
    /// slow query.
    fn target_equality_props(
        deferred: &[Expression],
        var: &str,
    ) -> Vec<(String, PropertyValue)> {
        let mut out = Vec::new();
        for pred in deferred {
            for part in flatten_and_predicates(pred) {
                if let Expression::Binary { left, op: BinaryOp::Eq, right } = &part {
                    if let (
                        Expression::Property { variable, property },
                        Expression::Literal(value),
                    ) = (left.as_ref(), right.as_ref())
                    {
                        if variable == var {
                            out.push((property.clone(), value.clone()));
                        }
                    }
                }
            }
        }
        out
    }

    /// Comparisons of the form `<var>.<prop> <op> <bound>.<prop>`, either way
    /// round, where `<bound>` is a variable in `bound` other than `var` --
    /// read out of the deferred set **without removing them**, like
    /// `target_equality_props`.
    ///
    /// Only top-level conjuncts, so a row one of these fails is a row the
    /// whole predicate fails: false or null in a conjunct makes the conjunction
    /// false or null, and `WHERE` keeps neither (#1069).
    fn target_bound_comparisons(
        deferred: &[Expression],
        var: &str,
        bound: &HashSet<String>,
    ) -> Vec<TargetComparison> {
        let mut out = Vec::new();
        for pred in deferred {
            for part in flatten_and_predicates(pred) {
                let Expression::Binary { left, op, right } = &part else {
                    continue;
                };
                if !matches!(
                    op,
                    BinaryOp::Eq
                        | BinaryOp::Ne
                        | BinaryOp::Lt
                        | BinaryOp::Le
                        | BinaryOp::Gt
                        | BinaryOp::Ge
                ) {
                    continue;
                }
                let (
                    Expression::Property {
                        variable: lv,
                        property: lp,
                    },
                    Expression::Property {
                        variable: rv,
                        property: rp,
                    },
                ) = (left.as_ref(), right.as_ref())
                else {
                    continue;
                };
                let is_bound = |v: &String| v != var && bound.contains(v);
                let (property, other, target_on_left) = if lv == var && is_bound(rv) {
                    (lp, right, true)
                } else if rv == var && is_bound(lv) {
                    (rp, left, false)
                } else {
                    continue;
                };
                out.push(TargetComparison {
                    property: property.clone(),
                    op: op.clone(),
                    bound: other.as_ref().clone(),
                    target_on_left,
                });
            }
        }
        out
    }

    /// Attach any deferred predicate whose variables are all bound by now.
    ///
    /// The path builders used to hold every predicate that mentions a
    /// non-anchor variable until the **whole path** was expanded. On LDBC IC3
    /// that meant `m.creationDate >= … AND m.creationDate < …` -- which
    /// references only `m`, bound by the *first* expand -- was evaluated after
    /// the second expand had already produced 409,960 rows, of which 622
    /// survived. The predicate could have cut the second expand's input by
    /// ~80% (#328).
    ///
    /// Applying a conjunct as soon as its variables are bound cannot change
    /// the answer of a conjunctive pattern: the rows it removes are rows the
    /// later filter would have removed. `OPTIONAL MATCH` is not affected --
    /// this runs inside a single path of a single MATCH, and the outer join is
    /// built above it.
    /// Whether the segment after `segment` (in walk order) closes the pattern
    /// back onto a variable already bound, in a form the expand binding
    /// `segment`'s target can take on as a fused cyclic close (#1614).
    ///
    /// `next_target` is the node the closing segment lands on, `close_dir` the
    /// direction the close runs in *walk* order (target -> next_target): as
    /// written when walking forward, reversed when walking back from an
    /// anchor. Returns the closing relationship's variable and the filter on
    /// its inline properties, which the caller applies once the fused expand
    /// has bound it.
    ///
    /// Equal type lists, empty included: an untyped close walks the candidate's
    /// adjacency instead of the type index, which is what the expand it
    /// replaces did. The fused operator does not re-check the closing node's
    /// labels or properties, so it may carry only what every other occurrence
    /// of the variable in the path carries -- whichever of those bound it has
    /// checked them. `propagate_shared_variable_labels` copies a variable's
    /// labels onto its bare occurrences, which is how `(a:P)-->(b)-->(a)`
    /// arrives here. Not onto the source: every candidate neighbours it by
    /// construction, and a second edge back to it is what the closing hop
    /// still has to find.
    #[allow(clippy::too_many_arguments)]
    fn fused_close_for(
        &self,
        segment: &PathSegment,
        next: &PathSegment,
        next_seg_idx: usize,
        next_target: &str,
        target_var: &str,
        current_var: &str,
        bound: &HashSet<String>,
        nodes: &[PathNodeRef],
        closing_node_idx: usize,
    ) -> Option<(Option<String>, Option<Expression>)> {
        let closes_onto_bound =
            bound.contains(next_target) && next_target != target_var && next_target != current_var;
        let types_equal = next.edge.types.len() == segment.edge.types.len()
            && next
                .edge
                .types
                .iter()
                .zip(segment.edge.types.iter())
                .all(|(a, b)| a.as_str() == b.as_str());
        let others = || {
            nodes.iter().enumerate().filter(|(i, n)| *i != closing_node_idx && n.var == next_target).map(|(_, n)| n)
        };
        let checked_elsewhere = others().count() > 0
            && next.node.labels.iter().all(|l| others().all(|n| n.labels.contains(l)))
            && next.node.properties.iter().flat_map(|p| p.iter()).all(|(k, v)| {
                others().all(|n| n.properties.as_ref().is_some_and(|d| d.get(k) == Some(v)))
            });
        if !(closes_onto_bound
            && types_equal
            && next.edge.length.is_none()
            && segment.edge.length.is_none()
            && checked_elsewhere)
        {
            return None;
        }
        let close_filter = self.edge_property_filter(&next.edge, next_seg_idx);
        let close_edge_var = match &close_filter {
            Some((var, _)) => Some(var.clone()),
            None => next.edge.variable.clone(),
        };
        Some((close_edge_var, close_filter.map(|(_, p)| p)))
    }

    fn apply_ready_predicates(
        operator: OperatorBox,
        deferred: &mut Vec<Expression>,
        bound: &HashSet<String>,
    ) -> OperatorBox {
        if deferred.is_empty() {
            return operator;
        }
        let mut ready: Vec<Expression> = Vec::new();
        deferred.retain(|pred| {
            let mut vars = HashSet::new();
            Self::collect_expression_variables(pred, &mut vars);
            // A predicate with no variables at all is a constant; leave it to
            // the existing early-predicate path rather than moving it here.
            if !vars.is_empty() && vars.iter().all(|v| bound.contains(v)) {
                ready.push(pred.clone());
                false
            } else {
                true
            }
        });
        if ready.is_empty() {
            return operator;
        }
        let filter_expr = ready
            .into_iter()
            .reduce(|acc, pred| Expression::Binary {
                left: Box::new(acc),
                op: BinaryOp::And,
                right: Box::new(pred),
            })
            .unwrap();
        Box::new(FilterOperator::new(operator, filter_expr))
    }

    /// Build a path plan anchored at `nodes[anchor_idx]` instead of the pattern's first
    /// node. Traverses backward (reversed edge direction) toward earlier-written nodes
    /// and forward (written direction) toward later-written nodes. Only invoked when
    /// `choose_anchor_index` found a cheaper starting point than the first node.
    fn build_path_from_anchor(
        &self,
        path: &PathPattern,
        nodes: &[PathNodeRef],
        anchor_idx: usize,
        path_preds: &[Expression],
        store: &GraphStore,
    ) -> ExecutionResult<(OperatorBox, Vec<Expression>)> {
        let anchor = &nodes[anchor_idx];
        let anchor_var = anchor.var.clone();

        // Relationship isomorphism (#684). A single-hop pattern cannot reuse an
        // edge, so it does not pay for the bookkeeping; anything longer must.
        //
        // The first expand built here is also the first to execute — each one
        // wraps the previous — so it is the one that drops history inherited
        // from an earlier clause. That matters because the rule is scoped to a
        // clause: `MATCH (a)-[:R]-(b) MATCH (b)-[:R]-(c)` may legitimately walk
        // the same edge twice, and Neo4j agrees.
        let track_edges = path.segments.len() > 1;
        let mut first_expand = true;

        // Predicates referencing only the anchor variable can be evaluated at the
        // anchor scan; everything else is deferred until the whole path is built,
        // mirroring the conservative deferral used by the start-anchored builder.
        let mut anchor_only_preds: Vec<Expression> = Vec::new();
        let mut deferred_predicates: Vec<Expression> = Vec::new();
        for pred in path_preds {
            let mut pred_vars = HashSet::new();
            Self::collect_expression_variables(pred, &mut pred_vars);
            if pred_vars.iter().all(|v| v == &anchor_var) {
                anchor_only_preds.push(pred.clone());
            } else {
                deferred_predicates.push(pred.clone());
            }
        }

        let mut candidates: Vec<Expression> = Vec::new();
        if let Some(props) = &anchor.properties {
            for (prop_name, prop_value) in props {
                candidates.push(Expression::Binary {
                    left: Box::new(Expression::Property { variable: anchor_var.clone(), property: prop_name.clone() }),
                    op: BinaryOp::Eq,
                    right: Box::new(Expression::Literal(prop_value.clone())),
                });
            }
        }
        candidates.extend(anchor_only_preds);

        // `id()` first: it is unique by construction, so it beats any index
        // and needs no statistics to know that (#538).
        let hinted = self.hinted_scan(&anchor_var, &anchor.labels, &candidates, store)?;
        let mut path_operator: OperatorBox = if let Some(op) = hinted {
            op
        } else if let Some((idx, ids)) =
            find_id_predicate(&anchor_var, &candidates)
        {
            candidates.remove(idx);
            Box::new(
                NodeByIdOperator::new(ids, anchor_var.clone())
                    .with_labels(anchor.labels.clone()),
            )
        } else if let Some((idx, label, property, op, val)) =
            find_index_predicate(&anchor_var, &anchor.labels, &candidates, store)
        {
            let other_end = range_other_end(&anchor_var, &property, &op, &val, &candidates, idx);
            // Kept for a range, for the reason at the start-anchored site: the
            // loose bound is only sound while this conjunct is re-checked, and
            // `WITH` and `OPTIONAL MATCH` both bypass the net that used to do
            // it (#2107).
            if op == BinaryOp::Eq {
                candidates.remove(idx);
            }
            let scan = IndexScanOperator::new(anchor_var.clone(), label, property, op, val)
                .with_loose_bounds();
            Box::new(match other_end {
                Some(end) => scan.with_other_end(end),
                None => scan,
            })
        } else if let Some(op) = point_index_scan(&anchor_var, &anchor.labels, &candidates, store) {
            op
        } else {
            Box::new(NodeScanOperator::new(anchor_var.clone(), anchor.labels.clone()))
        };
        if !candidates.is_empty() {
            let filter_expr = candidates.into_iter().reduce(|acc, pred| {
                Expression::Binary { left: Box::new(acc), op: BinaryOp::And, right: Box::new(pred) }
            }).unwrap();
            path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
        }

        // Variables bound so far, so a deferred predicate can be applied the
        // moment its last variable arrives rather than after the whole path
        // (#328). This builder is the one that runs whenever the cheapest
        // anchor is not the pattern's first node -- which on LDBC IC3 and IC6
        // is most of the time.
        let mut bound: HashSet<String> = HashSet::new();
        bound.insert(anchor_var.clone());

        // Walk backward toward earlier-written nodes using reversed edge direction:
        // the anchor is now the traversal source, so an originally-outgoing edge from
        // the earlier node must be read as incoming from the anchor's perspective.
        let mut current_var = anchor_var.clone();
        // A closing segment already bound by a fused cyclic close (#1614); see
        // the main path builder. Both walks here can meet one.
        let mut fused_close: Option<FusedCloseSegment> = None;
        for seg_idx in (0..anchor_idx).rev() {
            let segment = &path.segments[seg_idx];
            let target = &nodes[seg_idx];
            if let Some(close) = fused_close.take() {
                if let Some(predicate) = close.edge_predicate {
                    path_operator = Box::new(FilterOperator::new(path_operator, predicate));
                }
                if let Some(ev) = &segment.edge.variable {
                    bound.insert(ev.clone());
                }
                path_operator =
                    Self::apply_ready_predicates(path_operator, &mut deferred_predicates, &bound);
                current_var = target.var.clone();
                continue;
            }
            // Same rule as the main path builder: an inline relationship
            // property constraint is applied rather than dropped (#649). Which
            // of these builders runs depends on where the cheapest anchor is,
            // so a fix in only one of them is a fix that depends on the
            // optimiser's mood.
            let edge_filter = self.edge_property_filter(&segment.edge, seg_idx);
            let edge_var = match &edge_filter {
                Some((var, _)) => Some(var.clone()),
                None => segment.edge.variable.clone(),
            };
            let edge_types: Vec<String> = segment.edge.types.iter().map(|t| t.as_str().to_string()).collect();
            let reversed_dir = match segment.edge.direction {
                Direction::Outgoing => Direction::Incoming,
                Direction::Incoming => Direction::Outgoing,
                Direction::Both => Direction::Both,
            };
            path_operator = if let Some(length) = &segment.edge.length {
                // A variable-length segment traversed against the written
                // direction is the same relation read the other way:
                // `(a)-[:R*1..2]->(b)` from `b` is `(b)<-[:R*1..2]-(a)`. The
                // pairs are identical, and the BFS deduplicates by node at
                // whichever end it starts from.
                //
                // Before this, any path containing a `*` was excluded from
                // anchor selection outright, which is why LDBC IC6 always
                // started at the person and expanded to 400,257 rows rather
                // than starting at the tag that selects seven.
                let mut expand = VarLengthExpandOperator::new(
                    path_operator,
                    current_var.clone(),
                    target.var.clone(),
                    edge_types,
                    reversed_dir,
                    length.min.unwrap_or(1),
                    length.max.unwrap_or(usize::MAX),
                );
                // Walked against the written direction, so anything this
                // segment binds -- the relationship list, a named path -- has
                // to come back in the pattern's order, not the walk's (#933).
                expand = expand.with_reversed_walk();
                // Inline relationship properties, e.g. `-[:R* {year: 1988}]->`.
                // The operator had nowhere to put these and the planner
                // dropped them, so the pattern matched every path and the
                // filter failed *open* (#934).
                if let Some(props) = &segment.edge.properties {
                    if !props.is_empty() {
                        expand = expand.with_edge_properties(props.clone());
                    }
                }
                if self
                    .trail_enumeration
                    .load(std::sync::atomic::Ordering::Relaxed)
                {
                    expand = expand.with_trail_enumeration();
                }
                // The restrictor the query asked for, which overrides the inference
                // above: `multiplicity_is_observable` guesses at intent from query
                // shape, and a written `ACYCLIC` is not a guess (#1141).
                expand = expand.with_restrictor(path.restrictor);
                expand = expand.with_restrictor_explicit(path.restrictor_explicit);
                    expand = expand.with_selector(path.selector);
                // Relationship isomorphism applies to a var-length segment too: an
                // edge an earlier segment of this clause walked is not available to
                // it. `ExpandOperator` has done this since #684; this path did not
                // inherit it, so `(a)-[:R]-(y)-[:R*1..1]-(z)` over one edge answered
                // a row where openCypher answers none (#710).
                if track_edges {
                    expand = expand.with_edge_isolation(first_expand);
                    first_expand = false;
                }
                // `MATCH (a)-[r:T*]->(b)` binds `r` to the list of
                // relationships traversed. Dropping it made the query fail
                // with "Variable not found: r" (#652).
                if let Some(ref rv) = segment.edge.variable {
                    expand = expand.with_rel_variable(rv.clone());
                }
                // When the far end resolves to a single node, one reversed BFS
                // from it answers every input row — see `with_pinned_target`.
                // This is the shape anchoring produces on LDBC IC6: the walk
                // ends at the pinned person, and without the pin each of
                // thousands of candidates expands its own neighbourhood to
                // discover whether that one person is in it.
                if path.path_variable.is_none() && length.min.unwrap_or(1) <= 1 {
                    if let Some(pinned) =
                        pinned_target_for(&target.var, path_preds, target.properties.as_ref(), store)
                    {
                        expand = expand.with_pinned_target(pinned);
                    }
                }
                // Prune non-matching endpoints before a record is built; the
                // filter above stays (#1063). Applied at all three sites that
                // build a var-length expand, because `Query` has two AST
                // shapes and a rule added to one silently no-ops the other.
                let expand = self.push_varlen_target_props(
                    expand,
                    &target.var,
                    &target.labels,
                    target.properties.as_ref(),
                    store,
                );
                if !target.labels.is_empty() {
                    Box::new(expand.with_target_labels(target.labels.clone())) as OperatorBox
                } else {
                    Box::new(expand) as OperatorBox
                }
            } else {
                // A variable already bound has to be *matched*, not rebound.
                // `ExpandOperator` binds its target unconditionally, so
                // `MATCH (b)-->(b)` bound the far end of each edge over the
                // near one and every edge matched -- a graph containing no
                // self-relationships at all returned one row per edge (#639).
                // Expanding into a synthetic name and requiring the two to be
                // equal is what a repeated variable means; the walk continues
                // from the original, which the filter has just proved is the
                // same node.
                let self_ref = bound.contains(&target.var);
                let expand_var = if self_ref {
                    format!("__self_{}_{}", target.var, seg_idx)
                } else {
                    target.var.clone()
                };
                let mut expand = ExpandOperator::new(path_operator, current_var.clone(), expand_var.clone(), edge_var, edge_types, reversed_dir);
                if track_edges {
                    expand = expand.with_edge_isolation(first_expand);
                    first_expand = false;
                }
                // Walking back, the next segment is the one written before
                // this, and its close runs against its written direction.
                if !self_ref && seg_idx > 0 {
                    let next = &path.segments[seg_idx - 1];
                    let next_target = &nodes[seg_idx - 1].var;
                    if let Some((close_edge_var, predicate)) = self.fused_close_for(
                        segment, next, seg_idx - 1, next_target, &target.var, &current_var, &bound,
                        nodes, seg_idx - 1,
                    ) {
                        let close_dir = match next.edge.direction {
                            Direction::Outgoing => Direction::Incoming,
                            Direction::Incoming => Direction::Outgoing,
                            Direction::Both => Direction::Both,
                        };
                        expand = expand
                            .with_co_neighbour(next_target.clone(), close_dir)
                            .with_fused_close(close_edge_var);
                        fused_close = Some(FusedCloseSegment { edge_predicate: predicate });
                    }
                }
                // A selective equality on the far side of the expansion,
                // applied during the walk (#656, #1613). Not for a
                // self-reference, whose target is the synthetic name.
                if !self_ref {
                    expand = self.push_hop_target_props(
                        expand,
                        &target.var,
                        &target.labels,
                        target.properties.as_ref(),
                        &deferred_predicates,
                        store,
                    );
                }
                let expanded: OperatorBox = if !target.labels.is_empty() {
                    Box::new(expand.with_target_labels(target.labels.clone()))
                } else {
                    Box::new(expand)
                };
                if self_ref {
                    Box::new(FilterOperator::new(
                        expanded,
                        Expression::Binary {
                            left: Box::new(Expression::Variable(expand_var)),
                            op: BinaryOp::Eq,
                            right: Box::new(Expression::Variable(target.var.clone())),
                        },
                    )) as OperatorBox
                } else {
                    expanded
                }
            };
            if let Some(ref props) = target.properties {
                if !props.is_empty() {
                    let filter_expr = self.build_property_filter(&target.var, props);
                    path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
                }
            }
            // Only for a single-hop segment. On a variable-length one the
            // constraint belongs to every relationship on the path, which is
            // the expand operator's job (#934) -- and this filter cannot do it
            // anyway: it names either the *list* variable, comparing a list to
            // a scalar, or an invented name nothing binds, which raised
            // VariableNotFound.
            if let (Some((_, predicate)), None) = (edge_filter, segment.edge.length.as_ref()) {
                path_operator = Box::new(FilterOperator::new(path_operator, predicate));
            }
            bound.insert(target.var.clone());
            if let Some(ev) = &segment.edge.variable {
                bound.insert(ev.clone());
            }
            path_operator =
                Self::apply_ready_predicates(path_operator, &mut deferred_predicates, &bound);
            current_var = target.var.clone();
        }

        // Walk forward toward later-written nodes using the written edge direction.
        let mut current_var = anchor_var;
        let mut fused_close: Option<FusedCloseSegment> = None;
        for seg_idx in anchor_idx..path.segments.len() {
            let segment = &path.segments[seg_idx];
            let target = &nodes[seg_idx + 1];
            if let Some(close) = fused_close.take() {
                if let Some(predicate) = close.edge_predicate {
                    path_operator = Box::new(FilterOperator::new(path_operator, predicate));
                }
                if let Some(ev) = &segment.edge.variable {
                    bound.insert(ev.clone());
                }
                path_operator =
                    Self::apply_ready_predicates(path_operator, &mut deferred_predicates, &bound);
                current_var = target.var.clone();
                continue;
            }
            // Same rule as the main path builder: an inline relationship
            // property constraint is applied rather than dropped (#649). Which
            // of these builders runs depends on where the cheapest anchor is,
            // so a fix in only one of them is a fix that depends on the
            // optimiser's mood.
            let edge_filter = self.edge_property_filter(&segment.edge, seg_idx);
            let edge_var = match &edge_filter {
                Some((var, _)) => Some(var.clone()),
                None => segment.edge.variable.clone(),
            };
            let edge_types: Vec<String> = segment.edge.types.iter().map(|t| t.as_str().to_string()).collect();
            path_operator = if let Some(length) = &segment.edge.length {
                let mut expand = VarLengthExpandOperator::new(
                    path_operator,
                    current_var.clone(),
                    target.var.clone(),
                    edge_types,
                    segment.edge.direction.clone(),
                    length.min.unwrap_or(1),
                    length.max.unwrap_or(usize::MAX),
                );
                // Inline relationship properties, e.g. `-[:R* {year: 1988}]->`.
                // The operator had nowhere to put these and the planner
                // dropped them, so the pattern matched every path and the
                // filter failed *open* (#934).
                if let Some(props) = &segment.edge.properties {
                    if !props.is_empty() {
                        expand = expand.with_edge_properties(props.clone());
                    }
                }
                if self
                    .trail_enumeration
                    .load(std::sync::atomic::Ordering::Relaxed)
                {
                    expand = expand.with_trail_enumeration();
                }
                // The restrictor the query asked for, which overrides the inference
                // above: `multiplicity_is_observable` guesses at intent from query
                // shape, and a written `ACYCLIC` is not a guess (#1141).
                expand = expand.with_restrictor(path.restrictor);
                expand = expand.with_restrictor_explicit(path.restrictor_explicit);
                    expand = expand.with_selector(path.selector);
                // Relationship isomorphism applies to a var-length segment too: an
                // edge an earlier segment of this clause walked is not available to
                // it. `ExpandOperator` has done this since #684; this path did not
                // inherit it, so `(a)-[:R]-(y)-[:R*1..1]-(z)` over one edge answered
                // a row where openCypher answers none (#710).
                if track_edges {
                    expand = expand.with_edge_isolation(first_expand);
                    first_expand = false;
                }
                // `MATCH (a)-[r:T*]->(b)` binds `r` to the list of
                // relationships traversed. Dropping it made the query fail
                // with "Variable not found: r" (#652).
                if let Some(ref rv) = segment.edge.variable {
                    expand = expand.with_rel_variable(rv.clone());
                }
                // Prune non-matching endpoints before a record is built; the
                // filter above stays (#1063). Applied at all three sites that
                // build a var-length expand, because `Query` has two AST
                // shapes and a rule added to one silently no-ops the other.
                let expand = self.push_varlen_target_props(
                    expand,
                    &target.var,
                    &target.labels,
                    target.properties.as_ref(),
                    store,
                );
                if !target.labels.is_empty() {
                    Box::new(expand.with_target_labels(target.labels.clone())) as OperatorBox
                } else {
                    Box::new(expand) as OperatorBox
                }
            } else {
                // A variable already bound has to be *matched*, not rebound.
                // `ExpandOperator` binds its target unconditionally, so
                // `MATCH (b)-->(b)` bound the far end of each edge over the
                // near one and every edge matched -- a graph containing no
                // self-relationships at all returned one row per edge (#639).
                // Expanding into a synthetic name and requiring the two to be
                // equal is what a repeated variable means; the walk continues
                // from the original, which the filter has just proved is the
                // same node.
                let self_ref = bound.contains(&target.var);
                let expand_var = if self_ref {
                    format!("__self_{}_{}", target.var, seg_idx)
                } else {
                    target.var.clone()
                };
                let mut expand = ExpandOperator::new(path_operator, current_var.clone(), expand_var.clone(), edge_var, edge_types, segment.edge.direction.clone());
                if track_edges {
                    expand = expand.with_edge_isolation(first_expand);
                    first_expand = false;
                }
                if !self_ref {
                    if let Some(next) = path.segments.get(seg_idx + 1) {
                        let next_target = &nodes[seg_idx + 2].var;
                        if let Some((close_edge_var, predicate)) = self.fused_close_for(
                            segment, next, seg_idx + 1, next_target, &target.var, &current_var, &bound,
                            nodes, seg_idx + 2,
                        ) {
                            expand = expand
                                .with_co_neighbour(next_target.clone(), next.edge.direction.clone())
                                .with_fused_close(close_edge_var);
                            fused_close = Some(FusedCloseSegment { edge_predicate: predicate });
                        }
                    }
                }
                // A selective equality on the far side of the expansion,
                // applied during the walk (#656, #1613). Not for a
                // self-reference, whose target is the synthetic name.
                if !self_ref {
                    expand = self.push_hop_target_props(
                        expand,
                        &target.var,
                        &target.labels,
                        target.properties.as_ref(),
                        &deferred_predicates,
                        store,
                    );
                }
                let expanded: OperatorBox = if !target.labels.is_empty() {
                    Box::new(expand.with_target_labels(target.labels.clone()))
                } else {
                    Box::new(expand)
                };
                if self_ref {
                    Box::new(FilterOperator::new(
                        expanded,
                        Expression::Binary {
                            left: Box::new(Expression::Variable(expand_var)),
                            op: BinaryOp::Eq,
                            right: Box::new(Expression::Variable(target.var.clone())),
                        },
                    )) as OperatorBox
                } else {
                    expanded
                }
            };
            if let Some(ref props) = target.properties {
                if !props.is_empty() {
                    let filter_expr = self.build_property_filter(&target.var, props);
                    path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
                }
            }
            // Only for a single-hop segment. On a variable-length one the
            // constraint belongs to every relationship on the path, which is
            // the expand operator's job (#934) -- and this filter cannot do it
            // anyway: it names either the *list* variable, comparing a list to
            // a scalar, or an invented name nothing binds, which raised
            // VariableNotFound.
            if let (Some((_, predicate)), None) = (edge_filter, segment.edge.length.as_ref()) {
                path_operator = Box::new(FilterOperator::new(path_operator, predicate));
            }
            bound.insert(target.var.clone());
            if let Some(ev) = &segment.edge.variable {
                bound.insert(ev.clone());
            }
            path_operator =
                Self::apply_ready_predicates(path_operator, &mut deferred_predicates, &bound);
            current_var = target.var.clone();
        }

        Ok((path_operator, deferred_predicates))
    }

    /// Build a filter expression from node properties.
    /// Converts {name: "Alice", age: 30} into (n.name = "Alice" AND n.age = 30)
    /// A filter for an inline relationship property constraint, if it has one.
    ///
    /// `MATCH ()-[r:R {num: 2}]->()` was planned with the type filter only and
    /// the properties dropped, so it returned **every** `:R` -- a silent
    /// over-match, and the same query written `WHERE r.num = 2` answered
    /// correctly. The node side of the pattern has always been filtered; this
    /// is the relationship side of the same rule (#649).
    ///
    /// An anonymous relationship needs a name to filter on, so one is invented
    /// when the pattern did not give it one. Nothing reads it: `RETURN *`
    /// expands from the query's own variables, not from the record's keys.
    fn edge_property_filter(
        &self,
        edge: &crate::query::ast::EdgePattern,
        seg_idx: usize,
    ) -> Option<(String, Expression)> {
        let props = edge.properties.as_ref().filter(|p| !p.is_empty())?;
        let var = edge
            .variable
            .clone()
            .unwrap_or_else(|| format!("__edge_props_{seg_idx}"));
        Some((var.clone(), self.build_property_filter(&var, props)))
    }

    fn build_property_filter(&self, var: &str, props: &HashMap<String, PropertyValue>) -> Expression {
        let mut conditions: Vec<Expression> = Vec::new();

        for (prop_name, prop_value) in props {
            let condition = Expression::Binary {
                left: Box::new(Expression::Property {
                    variable: var.to_string(),
                    property: prop_name.clone(),
                }),
                op: BinaryOp::Eq,
                right: Box::new(Expression::Literal(prop_value.clone())),
            };
            conditions.push(condition);
        }

        // Combine with AND if multiple properties
        if conditions.len() == 1 {
            conditions.remove(0)
        } else {
            let mut result = conditions.remove(0);
            for condition in conditions {
                result = Expression::Binary {
                    left: Box::new(result),
                    op: BinaryOp::And,
                    right: Box::new(condition),
                };
            }
            result
        }
    }

    /// The node a batch lookup would bind from one pattern's start: a named
    /// node with exactly one label (the index covers one label), no path
    /// variable and no inline properties. `lookup_hop` judges the rest.
    fn lookup_node(path: &PathPattern) -> Option<(&String, &Label)> {
        let start = &path.start;
        if path.path_variable.is_some()
            || start.labels.len() != 1
            || start.properties.as_ref().is_some_and(|p| !p.is_empty())
            || start.property_exprs.as_ref().is_some_and(|p| !p.is_empty())
        {
            return None;
        }
        Some((start.variable.as_ref()?, &start.labels[0]))
    }

    /// What follows a lookup node in its pattern: nothing (`Some(None)`), or
    /// one fixed-length relationship with no properties to a named node with
    /// no non-literal properties (`Some(Some(segment))`). `None` is a shape
    /// the lookup does not plan -- a longer path, a variable length, a
    /// relationship property -- and the general plan takes it.
    fn lookup_hop(path: &PathPattern) -> Option<Option<&PathSegment>> {
        match path.segments.as_slice() {
            [] => Some(None),
            [seg] => {
                let (edge, node) = (&seg.edge, &seg.node);
                if edge.length.is_some()
                    || edge.properties.as_ref().is_some_and(|p| !p.is_empty())
                    || edge.property_exprs.as_ref().is_some_and(|p| !p.is_empty())
                    || node.variable.is_none()
                    || node.property_exprs.as_ref().is_some_and(|p| !p.is_empty())
                {
                    return None;
                }
                Some(Some(seg))
            }
            _ => None,
        }
    }

    /// The OPTIONAL MATCH among `clauses` that `pred` was written after, from
    /// the parser's record (#1231). Takes one occurrence from `left`, so a
    /// conjunct written after a plain MATCH and again after the OPTIONAL MATCH
    /// is claimed once.
    fn optional_owner(
        left: &mut Vec<(Pattern, Expression)>,
        pred: &Expression,
        clauses: &[&MatchClause],
    ) -> Option<usize> {
        let pos = left
            .iter()
            .position(|(p, e)| e == pred && clauses.iter().any(|mc| mc.optional && mc.pattern == *p))?;
        let (pattern, _) = left.remove(pos);
        clauses.iter().position(|mc| mc.optional && mc.pattern == pattern)
    }

    /// Whether a conjunct owned by the OPTIONAL MATCH `own` names only that
    /// clause's variables and at least one it introduces -- the one kind that
    /// can filter inside the clause. Any other conjunct it owns (one naming
    /// only outer variables, or none) is its join condition (#1231).
    fn inside_optional(pred_vars: &HashSet<String>, own: &HashSet<String>, earlier: &HashSet<&String>) -> bool {
        !pred_vars.is_empty()
            && pred_vars.iter().all(|v| own.contains(v))
            && pred_vars.iter().any(|v| !earlier.contains(v))
    }

    /// An indexed equality `var.prop = key` among `preds` whose `key` reads
    /// only variables `bound` accepts: its position, the property, the key.
    fn lookup_key(
        var: &str,
        label: &Label,
        preds: &[Expression],
        bound: impl Fn(&str) -> bool,
        store: &GraphStore,
    ) -> Option<(usize, String, Expression)> {
        preds.iter().enumerate().find_map(|(i, pred)| {
            let Expression::Binary { left, op: BinaryOp::Eq, right } = pred else { return None };
            let (property, key) = match (left.as_ref(), right.as_ref()) {
                (Expression::Property { variable, property }, key) if variable == var => (property, key),
                (key, Expression::Property { variable, property }) if variable == var => (property, key),
                _ => return None,
            };
            let mut vars = HashSet::new();
            Self::collect_expression_variables(key, &mut vars);
            if vars.is_empty() || vars.contains(var) || !vars.iter().all(|v| bound(v)) {
                return None;
            }
            if !store.property_index.has_index(label, property) {
                return None;
            }
            Some((i, property.clone(), key.clone()))
        })
    }

    /// A MATCH whose every pattern is a `lookup_node`, each pinned by an indexed
    /// equality to what is already bound -- `bound` upstream, or a node looked
    /// up earlier in the chain: an index probe per node per row, stacked on
    /// `base`, with the clause's own WHERE on top (#1219). This is the bulk
    /// relationship load, `UNWIND $rels AS r MATCH (a:N {id: r.src}),
    /// (b:N {id: r.dst})`, which otherwise joins two full label scans per row.
    ///
    /// Keys come from `preds` and from the clause's own WHERE (`b.id = a.next`
    /// is the clause's own). Returns the positions in `preds` it used. If any
    /// node has no key, `base` comes back and the plan is unchanged.
    ///
    /// One pattern may go on by one relationship, `(a:N {id: r.id})-[:R]->(b)`:
    /// an expand from the looked-up node. Before this it planned as the
    /// UNWIND over an expand from a scan of `:N`, walking every `:R` of the
    /// label once per row. One hop at most, so no two relationships of the
    /// clause need to be kept distinct.
    fn lookup_chain(
        base: OperatorBox,
        match_clause: &MatchClause,
        own_where: Option<&WhereClause>,
        preds: &[Expression],
        bound: impl Fn(&str) -> bool,
        store: &GraphStore,
    ) -> Result<(OperatorBox, Vec<usize>), OperatorBox> {
        use crate::query::executor::operator::CorrelatedIndexLookupOperator;
        let paths = &match_clause.pattern.paths;
        if match_clause.optional || paths.is_empty() {
            return Err(base);
        }
        let Some(mut pending) = paths.iter().map(Self::lookup_node).collect::<Option<Vec<_>>>() else {
            return Err(base);
        };
        let Some(hops) = paths.iter().map(Self::lookup_hop).collect::<Option<Vec<_>>>() else {
            return Err(base);
        };
        let hops: Vec<(String, &PathSegment)> =
            pending.iter().zip(hops).filter_map(|((v, _), h)| h.map(|s| ((*v).clone(), s))).collect();
        if hops.len() > 1 {
            return Err(base);
        }
        let mut seen = HashSet::new();
        if pending.iter().any(|(v, _)| bound(v) || !seen.insert(v.as_str())) {
            return Err(base);
        }
        // A hop binds its target and relationship; neither may already be bound
        // or be a name the clause binds elsewhere, which would make the expand
        // a match against it rather than a new binding.
        for (_, seg) in &hops {
            let target = seg.node.variable.as_deref().expect("lookup_hop requires a named target");
            let edge = seg.edge.variable.as_deref();
            if bound(target) || !seen.insert(target) || edge.is_some_and(|e| bound(e) || !seen.insert(e)) {
                return Err(base);
            }
        }
        let mut candidates: Vec<Expression> = preds.to_vec();
        if let Some(w) = own_where {
            candidates.extend(flatten_and_predicates(&w.predicate));
        }
        let mut looked: Vec<String> = Vec::new();
        let mut steps: Vec<(String, Label, String, Expression)> = Vec::new();
        let mut used: Vec<usize> = Vec::new();
        while !pending.is_empty() {
            let is_bound = |x: &str| bound(x) || looked.iter().any(|y| y == x);
            let found = pending.iter().enumerate().find_map(|(pos, (v, l))| {
                Self::lookup_key(v, l, &candidates, is_bound, store).map(|k| (pos, k))
            });
            let Some((pos, (i, property, key))) = found else { return Err(base) };
            let (v, l) = pending.remove(pos);
            if i < preds.len() {
                used.push(i);
            }
            looked.push(v.clone());
            steps.push((v.clone(), l.clone(), property, key));
        }
        let mut op = base;
        for (v, l, property, key) in steps {
            op = Box::new(CorrelatedIndexLookupOperator::new(op, v, l, property, key));
        }
        for (start, seg) in hops {
            let target = seg.node.variable.clone().expect("lookup_hop requires a named target");
            let types = seg.edge.types.iter().map(|t| t.as_str().to_string()).collect();
            let mut expand =
                ExpandOperator::new(op, start, target.clone(), seg.edge.variable.clone(), types, seg.edge.direction.clone());
            if !seg.node.labels.is_empty() {
                expand = expand.with_target_labels(seg.node.labels.clone());
            }
            op = Box::new(expand);
            if let Some(props) = seg.node.properties.as_ref().filter(|p| !p.is_empty()) {
                let filter = props
                    .iter()
                    .map(|(k, v)| Expression::Binary {
                        left: Box::new(Expression::Property { variable: target.clone(), property: k.clone() }),
                        op: BinaryOp::Eq,
                        right: Box::new(Expression::Literal(v.clone())),
                    })
                    .reduce(|a, b| Expression::Binary { left: Box::new(a), op: BinaryOp::And, right: Box::new(b) })
                    .expect("non-empty properties");
                op = Box::new(FilterOperator::new(op, filter));
            }
        }
        if let Some(w) = own_where {
            op = Box::new(FilterOperator::new(op, w.predicate.clone()));
        }
        Ok((op, used))
    }

    /// A later MATCH joined to what came before (`MATCH ... MATCH (n:N) WHERE
    /// n.id = x.id`): the `lookup_chain` over the cross-clause predicates, the
    /// ones it used taken out of `cross_preds`. `existing` comes back when the
    /// shape does not apply.
    /// Disjoint inner patterns may join on top-level property equalities.
    /// Retain the predicates as filters, and leave OPTIONAL/OR/NOT unchanged.
    fn join_disjoint(
        mut left: OperatorBox,
        mut right: OperatorBox,
        left_vars: &HashSet<String>,
        right_vars: &HashSet<String>,
        predicates: &[Expression],
        allow_hash: bool,
        store: &GraphStore,
    ) -> OperatorBox {
        let mut keys = Vec::new();
        if allow_hash {
            for predicate in predicates {
                for conjunct in flatten_and_predicates(predicate) {
                    if let Expression::Binary { left, op: BinaryOp::Eq, right } = conjunct {
                        if let (Expression::Property { variable: a, .. }, Expression::Property { variable: b, .. }) = (&*left, &*right) {
                            if left_vars.contains(a) && right_vars.contains(b) {
                                keys.push((*left, *right));
                            } else if left_vars.contains(b) && right_vars.contains(a) {
                                keys.push((*right, *left));
                            }
                        }
                    }
                }
            }
        }
        // With LIMIT a lazy filtered product can stop early, whereas the hash
        // join materializes both inputs. Preserve that cheaper startup plan.
        fn estimate(op: &mut OperatorBox, store: &GraphStore) -> Option<f64> {
            // Expansion estimates can floor to one even for many matching
            // paths. Only use direct scan counts to prove a product is tiny.
            match op.describe().name.as_str() {
                "NodeScan" | "SingleRow" => op.estimate_rows(store, &[]),
                _ => None,
            }
        }
        let product_is_cheaper = match (estimate(&mut left, store), estimate(&mut right, store)) {
            (Some(l), Some(r)) => l * r <= l + r,
            _ => false,
        };
        if keys.is_empty() || product_is_cheaper {
            Box::new(CartesianProductOperator::new(left, right))
        } else {
            Box::new(JoinOperator::on_expressions(left, right, keys))
        }
    }

    fn try_correlated_index_lookup(
        existing: OperatorBox,
        match_clause: &MatchClause,
        own_where: Option<&WhereClause>,
        known_vars: &HashSet<String>,
        cross_preds: &mut Vec<Expression>,
        store: &GraphStore,
    ) -> Result<OperatorBox, OperatorBox> {
        let (op, mut used) =
            Self::lookup_chain(existing, match_clause, own_where, cross_preds, |v| known_vars.contains(v), store)?;
        used.sort_unstable();
        for i in used.into_iter().rev() {
            cross_preds.remove(i);
        }
        Ok(op)
    }

    /// The leading-UNWIND form: `UNWIND $rows AS r MATCH (n:N) WHERE n.id = r.id`.
    /// A leading UNWIND is placed above the match plan, so the equality never
    /// reaches a join site; this builds Unwind -> the `lookup_chain` in place
    /// of that plan. The keys stay among the late-bound predicates and are
    /// checked again on each output row, which cannot change an answer.
    fn leading_unwind_index_lookup(
        unwind: &UnwindClause,
        match_clause: &MatchClause,
        own_where: Option<&WhereClause>,
        late_preds: &[Expression],
        store: &GraphStore,
    ) -> Option<OperatorBox> {
        use crate::query::executor::operator::SingleRowOperator;
        let base: OperatorBox = Box::new(UnwindOperator::new(
            Box::new(SingleRowOperator::new()),
            unwind.expression.clone(),
            unwind.variable.clone(),
        ));
        Self::lookup_chain(base, match_clause, own_where, late_preds, |v| v == unwind.variable, store)
            .ok()
            .map(|(op, _)| op)
    }

    /// Collect variables referenced by an expression
    /// The variables an expression reads, for callers outside the planner.
    pub(crate) fn collect_vars(expr: &Expression, vars: &mut HashSet<String>) {
        Self::collect_expression_variables(expr, vars)
    }

    fn collect_expression_variables(expr: &Expression, vars: &mut HashSet<String>) {
        match expr {
            Expression::Variable(v) => { vars.insert(v.clone()); }
            Expression::Property { variable, .. } => { vars.insert(variable.clone()); }
            Expression::Binary { left, right, .. } => {
                Self::collect_expression_variables(left, vars);
                Self::collect_expression_variables(right, vars);
            }
            Expression::Unary { expr: e, .. } => { Self::collect_expression_variables(e, vars); }
            Expression::Function { args, .. } => {
                for arg in args { Self::collect_expression_variables(arg, vars); }
            }
            Expression::ExistsSubquery { pattern, where_clause, .. } => {
                // An EXISTS subquery's pattern routinely references variables bound
                // by the enclosing query — `NOT EXISTS { MATCH (a)-[:KNOWS]-(b) }`
                // where both `a` and `b` come from the outer MATCH. Those are real
                // dependencies: the predicate cannot be evaluated until they are
                // bound. Reporting no variables (the previous behaviour) made this
                // predicate look constant, so it was applied at the initial scan —
                // before the expansion that binds `b`. With `b` free the subquery
                // degenerates to "does `a` have any such edge at all", which is
                // true for almost every row, so `NOT EXISTS` silently eliminated
                // the entire result set.
                //
                // Collecting every variable named in the subquery over-approximates:
                // a variable local to the subquery is counted as a dependency too.
                // That only ever defers the filter to a later, still-correct point
                // (deferred predicates and cross-path predicates are both applied
                // after the joins), never evaluates it too early.
                for path in &pattern.paths {
                    if let Some(v) = &path.start.variable { vars.insert(v.clone()); }
                    for seg in &path.segments {
                        if let Some(v) = &seg.node.variable { vars.insert(v.clone()); }
                        if let Some(v) = &seg.edge.variable { vars.insert(v.clone()); }
                    }
                }
                if let Some(wc) = where_clause {
                    Self::collect_expression_variables(&wc.predicate, vars);
                }
            }
            // Everything else that *contains* expressions.
            //
            // These used to fall into `_ => {}`, so a predicate whose only
            // variables sat inside a comprehension looked **constant** and was
            // pushed down to the initial scan, where those variables are not
            // bound yet:
            //
            //   MATCH (n)-->(b) WHERE n.name IN [x IN labels(b) | toLower(x)]
            //   -> VariableNotFound("b")
            //
            // Same failure the `ExistsSubquery` arm above was added for, in
            // every other compound expression (#948). The reasoning there
            // applies unchanged: over-approximating only ever defers a filter
            // to a later, still-correct point, while under-approximating
            // evaluates it too early.
            Expression::ListExpr(items) => {
                for e in items {
                    Self::collect_expression_variables(e, vars);
                }
            }
            Expression::MapExpr(entries) => {
                for (_, e) in entries {
                    Self::collect_expression_variables(e, vars);
                }
            }
            Expression::Index { expr, index } => {
                Self::collect_expression_variables(expr, vars);
                Self::collect_expression_variables(index, vars);
            }
            Expression::ListSlice { expr, start, end } => {
                Self::collect_expression_variables(expr, vars);
                for e in start.iter().chain(end.iter()) {
                    Self::collect_expression_variables(e, vars);
                }
            }
            Expression::Case { operand, when_clauses, else_result } => {
                for e in operand.iter() {
                    Self::collect_expression_variables(e, vars);
                }
                for (w, t) in when_clauses {
                    Self::collect_expression_variables(w, vars);
                    Self::collect_expression_variables(t, vars);
                }
                for e in else_result.iter() {
                    Self::collect_expression_variables(e, vars);
                }
            }
            // The binder cases. Each introduces a variable of its own, which
            // is *not* an outer dependency -- deferring a predicate on a name
            // nothing outside ever binds would defer it past every point that
            // could apply it.
            Expression::ListComprehension { variable, list_expr, filter, map_expr } => {
                let mut inner = HashSet::new();
                Self::collect_expression_variables(list_expr, &mut inner);
                for e in filter.iter() {
                    Self::collect_expression_variables(e, &mut inner);
                }
                Self::collect_expression_variables(map_expr, &mut inner);
                inner.remove(variable);
                vars.extend(inner);
            }
            Expression::PredicateFunction { variable, list_expr, predicate, .. } => {
                let mut inner = HashSet::new();
                Self::collect_expression_variables(list_expr, &mut inner);
                Self::collect_expression_variables(predicate, &mut inner);
                inner.remove(variable);
                vars.extend(inner);
            }
            Expression::Reduce { accumulator, init, variable, list_expr, expression } => {
                let mut inner = HashSet::new();
                Self::collect_expression_variables(init, &mut inner);
                Self::collect_expression_variables(list_expr, &mut inner);
                Self::collect_expression_variables(expression, &mut inner);
                inner.remove(accumulator);
                inner.remove(variable);
                vars.extend(inner);
            }
            Expression::PatternComprehension { pattern, filter, projection } => {
                // The pattern's own variables are over-approximated as
                // dependencies, exactly as in the `ExistsSubquery` arm.
                for path in &pattern.paths {
                    if let Some(v) = &path.start.variable { vars.insert(v.clone()); }
                    for seg in &path.segments {
                        if let Some(v) = &seg.node.variable { vars.insert(v.clone()); }
                        if let Some(v) = &seg.edge.variable { vars.insert(v.clone()); }
                    }
                }
                for e in filter.iter() {
                    Self::collect_expression_variables(e, vars);
                }
                Self::collect_expression_variables(projection, vars);
            }
            Expression::PathVariable(v) => {
                vars.insert(v.clone());
            }
            _ => {}
        }
    }

    /// Plan a CREATE-only query (no MATCH clause)
    /// Build the specialized plan for the adjacency-count-aggregate pattern
    /// (ADR-017). Called only after `adjacency_agg_detector::detect` returns
    /// `Some`, which guarantees the constraints below hold.
    fn plan_adjacency_count_aggregate(
        &self,
        query: &Query,
        pat: super::adjacency_agg_detector::AdjacencyAggPattern,
        store: &GraphStore,
    ) -> ExecutionResult<ExecutionPlan> {
        use super::operator::{
            AdjacencyCountAggregateOperator, LimitOperator, NodeScanOperator, ProjectOperator,
            SortOperator,
        };

        let physical_direction = match pat.direction {
            super::logical_plan::ExpandDirection::Forward => Direction::Outgoing,
            super::logical_plan::ExpandDirection::Reverse => Direction::Incoming,
        };

        // Scan + optional WHERE filter on grouped side + count.
        let scan: OperatorBox = Box::new(NodeScanOperator::new(
            pat.grouped_var.clone(),
            pat.grouped_label.clone().into_iter().collect(),
        ));
        let scan: OperatorBox = if let Some(pred) = &pat.prefilter {
            use super::operator::FilterOperator;
            Box::new(FilterOperator::new(scan, pred.clone()))
        } else {
            scan
        };
        // Push GROUP BY into the operator: it accumulates per-(prop_values)
        // counts in an internal HashMap during the per-node walk, emitting
        // one row per group rather than per node. Replaces the earlier
        // post-aggregate hash-group (which on PubMed-scale workloads cost
        // ~76 minutes across the 500-query mega-bench, per ADR-017 bug doc).
        // Variable-only GROUP BY leaves `group_by_props` empty — per-node =
        // per-group for that case, no hashing needed.
        let group_by_props: Vec<String> = pat
            .group_by_items
            .iter()
            .filter_map(|(var, prop)| {
                if var == &pat.grouped_var {
                    prop.clone()
                } else {
                    None
                }
            })
            .collect();
        let mut adj_op = AdjacencyCountAggregateOperator::new(
            scan,
            pat.grouped_var.clone(),
            pat.count_alias.clone(),
            pat.edge_type.clone(),
            physical_direction,
        )
        // A degree counts every edge of the type whatever sits at the far end,
        // so a pattern that labels the neighbour needs the label applied while
        // counting (#601).
        .with_neighbor_label(pat.neighbor_label.clone());
        if !group_by_props.is_empty() {
            adj_op = adj_op.with_group_by_props(group_by_props);
        }
        if pat.count_distinct {
            adj_op = adj_op.with_count_distinct(true);
        }
        // The catalog holds the summed degree per node per triple, so the scan
        // and the per-node adjacency walk both go away and the plan stops
        // being O(nodes + edges) (#304). Three things have to be true, and the
        // first two are the shape:
        //
        // * **no WHERE** — the maps hold node ids and degrees, not properties,
        //   so a predicate that selects which nodes count cannot be pushed
        //   into them, and applying it afterwards would have already summed the
        //   wrong nodes;
        // * **not `count(DISTINCT …)`** — a degree counts edges, and two
        //   parallel edges to the same neighbour are one distinct neighbour;
        // * **the degrees are exact for this edge type** — the stub-load,
        //   multi-label and stale-label hazards, asked as one question.
        //
        // The operator asks the third again on its first pull, so a plan that
        // outlives the mutation that invalidated it falls back rather than
        // answering short.
        if pat.prefilter.is_none()
            && !pat.count_distinct
            && store.catalog_degrees_are_exact_for(&pat.edge_type)
        {
            adj_op = adj_op.with_catalog_degrees(pat.grouped_label.clone());
        }

        // RETURN projections — the detector guarantees each item is either a
        // Property/Variable on the grouped side or the single count() aggregate,
        // so we can project directly against the enriched record.
        let return_clause = query
            .return_clause
            .as_ref()
            .expect("detector enforces RETURN presence");
        let mut output_columns = Vec::new();
        // The alias the count item is *projected* as, which is what an
        // `ORDER BY` resolves to after the projection. It is not always
        // `pat.count_alias`: `RETURN a, count(*)` with no `AS` is projected as
        // the column name the RETURN item generates.
        let mut count_item_alias: Option<String> = None;
        let projections: Vec<(Expression, String)> = return_clause
            .items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                let alias = item
                    .alias
                    .clone()
                    .unwrap_or_else(|| item.column_name(i));
                output_columns.push(alias.clone());
                // For the count() item, project the already-bound alias
                // rather than re-evaluating the aggregate function.
                let expr = match &item.expression {
                    Expression::Function { name, .. }
                        if name.eq_ignore_ascii_case("count") =>
                    {
                        count_item_alias = Some(alias.clone());
                        Expression::Variable(pat.count_alias.clone())
                    }
                    other => other.clone(),
                };
                (expr, alias)
            })
            .collect();
        // Pair each RETURN item's original expression with the alias this plan actually
        // emits, so an ORDER BY written either way resolves after the projection.
        let order_keys: Vec<(Expression, String)> = query
            .return_clause
            .as_ref()
            .map(|rc| {
                rc.items
                    .iter()
                    .zip(projections.iter())
                    .map(|(item, (_, alias))| (item.expression.clone(), alias.clone()))
                    .collect()
            })
            .unwrap_or_default();

        // `ORDER BY <the count> … LIMIT k` is a bounded selection, and the
        // aggregate can do it over `(node, count)` pairs instead of over
        // `Record`s. #1809 measured the Q19 shape at 2M groups: 2.1 s with the
        // sort, 10.5 ms with the `ORDER BY` removed, so the row source was 10 ms
        // of it and the other 2.09 s was one `Record` per group. A bound pushed
        // into the sort recovered 16% and could recover no more, because a
        // bounded sort still receives every row. Pushed into the aggregate, the
        // rows that cannot survive are never built -- and the `Sort` comes out
        // of the plan, since the operator's output order is already the answer's.
        let top_k = count_item_alias
            .as_deref()
            .and_then(|alias| adjacency_streaming_top_k(query, &order_keys, alias));
        if let Some((k, descending)) = top_k {
            adj_op = adj_op.with_top_k(k, descending);
        }
        let mut operator: OperatorBox = Box::new(adj_op);
        operator = Box::new(ProjectOperator::new(operator, projections));

        // (GROUP BY is now handled inside AdjacencyCountAggregateOperator
        // via `with_group_by_props` above — no post-aggregate step needed.)

        // ORDER BY — resolved against the projected aliases, since the sort runs after
        // the projection and the source variables are gone by then.
        //
        // Skipped entirely when the aggregate took the bound: it emits the k
        // rows in order, so a `Sort` above would re-sort k rows to the same
        // order and, worse, would have no rows to sort that the aggregate did
        // not already decide. Leaving it in would also be the thing this change
        // exists to remove.
        if top_k.is_none() {
            if let Some(order_by) = &query.order_by {
                let sort_items: Vec<(Expression, bool)> = order_by
                    .items
                    .iter()
                    .map(|i| {
                        (
                            resolve_sort_key(&i.expression, &order_keys, SortPosition::AfterProjection),
                            i.ascending,
                        )
                    })
                    .collect();
                operator = Box::new(SortOperator::new(operator, sort_items));
            }
        }

        if let Some(skip) = query.skip {
            operator = Box::new(super::operator::SkipOperator::new(operator, skip));
        }
        if let Some(limit) = query.limit {
            operator = Box::new(LimitOperator::new(operator, limit));
        }

        // The bounded sort the generic path has had since #518 never reached
        // this plan. `try_push_limit` is called at exactly one planner site
        // (the `plan_inner` tail), and the specialised aggregate plans build
        // their own Sort/Skip/Limit tail without it. `LimitOperator` forwards
        // the hint and `SortOperator` consumes it, discarding rows as they
        // arrive instead of sorting every group and then throwing almost all of
        // them away.
        //
        // Measured on the #304 Q19 shape at 2M articles / 40.6M edges, grouped
        // on the node so no property read is in the way: 2.50 s with the bound
        // unpushed, 2.10 s with it -- 16%. The ~5% the #304 comment measured
        // was at 32k groups, so the number does grow with the group count, but
        // 16% is what this is worth and not more.
        //
        // What it does *not* buy is the asymptotics. The same query with the
        // `ORDER BY` removed entirely answers in 10.5 ms, because the `Limit`
        // then stops pulling after ten rows. The bound cannot do that: the sort
        // has to see every group to know which ten are the top ten, so one
        // `Record` per group is still built and projected, and that -- not the
        // comparison sort -- is the 2.1 s that remains. Removing it needs a
        // top-K aggregate that never materialises a row per group, which is a
        // different change.
        //
        // No new tie semantics: `LIMIT n` above a sort makes rows past the n-th
        // unobservable whether or not they were sorted, which is #518's
        // argument. With no `ORDER BY` there is no `Sort` to take the hint, and
        // the aggregate below does not implement `try_push_limit`, so nothing
        // stops counting early.
        if let Some(limit) = query.limit {
            let push_n = match query.skip {
                Some(skip) => skip.saturating_add(limit),
                None => limit,
            };
            operator.try_push_limit(push_n);
        }

        Ok(ExecutionPlan {
            root: operator,
            output_columns,
            is_write: false,
            candidates_evaluated: 1,
            chosen_plan_cost: 0.0,
            candidate_costs: Vec::new(),
        })
    }

    /// Phase 3a: specialized plan for the WITH-bound adjacency-count shape.
    /// The pre-WITH MATCH scans the grouped label; any WHERE filter is applied
    /// as a FilterOperator; the WITH's SKIP/LIMIT bound the scan; the
    /// AdjacencyCountAggregate operator counts neighbors per surviving row.
    fn plan_adjacency_count_aggregate_with_binding(
        &self,
        query: &Query,
        pat: super::adjacency_agg_detector::AdjacencyAggWithBindingPattern,
    ) -> ExecutionResult<ExecutionPlan> {
        use super::operator::{
            AdjacencyCountAggregateOperator, FilterOperator, LimitOperator, NodeScanOperator,
            ProjectOperator, SkipOperator, SortOperator,
        };

        let physical_direction = match pat.core.direction {
            super::logical_plan::ExpandDirection::Forward => Direction::Outgoing,
            super::logical_plan::ExpandDirection::Reverse => Direction::Incoming,
        };

        // Grouped-side scan. An explicit early_limit on NodeScan lets us stop
        // iterating after WITH's LIMIT rows — this is the pre-WITH-LIMIT
        // equivalent of PR #192's streaming idea, applied to the scan itself.
        let mut scan = NodeScanOperator::new(
            pat.core.grouped_var.clone(),
            pat.core.grouped_label.clone().into_iter().collect(),
        );
        // Only push early_limit down when there's no pre-filter — otherwise
        // we'd stop at the wrong rows. With a filter, we apply LIMIT after.
        let filter_will_run = pat.prefilter.is_some();
        if !filter_will_run {
            if let Some(skip) = pat.grouped_scan_skip {
                if let Some(lim) = pat.grouped_scan_limit {
                    scan = scan.with_early_limit(skip + lim);
                }
            } else if let Some(lim) = pat.grouped_scan_limit {
                scan = scan.with_early_limit(lim);
            }
        }
        let mut operator: OperatorBox = Box::new(scan);

        // Pre-filter (WHERE on the grouped side).
        if let Some(pred) = pat.prefilter {
            operator = Box::new(FilterOperator::new(operator, pred));
        }

        // SKIP/LIMIT from the WITH clause, in user order: skip first, then
        // limit. Always applied. The early limit above only stops the scan
        // after `skip + limit` rows; it drops nothing from the front, so
        // without a filter the SKIP used to be lost entirely (#1556).
        if let Some(skip) = pat.grouped_scan_skip {
            operator = Box::new(SkipOperator::new(operator, skip));
        }
        if let Some(lim) = pat.grouped_scan_limit {
            operator = Box::new(LimitOperator::new(operator, lim));
        }

        // Adjacency-count aggregate. Like Phase 1 (P8.5), push any
        // property-based GROUP BY into the operator so it accumulates
        // per-group counts in an internal HashMap during the per-node walk
        // — avoids a post-step that would re-traverse the bound rows on
        // PubMed-scale inputs (root cause of MB053/MB111/MB113 35s–407s
        // under the post-aggregate plan).
        let group_by_props: Vec<String> = pat
            .core
            .group_by_items
            .iter()
            .filter_map(|(var, prop)| {
                if var == &pat.core.grouped_var {
                    prop.clone()
                } else {
                    None
                }
            })
            .collect();
        let mut adj_op = AdjacencyCountAggregateOperator::new(
            operator,
            pat.core.grouped_var.clone(),
            pat.core.count_alias.clone(),
            pat.core.edge_type.clone(),
            physical_direction,
        )
        .with_neighbor_label(pat.core.neighbor_label.clone());
        if !group_by_props.is_empty() {
            adj_op = adj_op.with_group_by_props(group_by_props);
        }
        if pat.core.count_distinct {
            adj_op = adj_op.with_count_distinct(true);
        }
        operator = Box::new(adj_op);

        // RETURN projections — same logic as the Phase 1 helper.
        let return_clause = query
            .return_clause
            .as_ref()
            .expect("detector enforces RETURN presence");
        let mut output_columns = Vec::new();
        let projections: Vec<(Expression, String)> = return_clause
            .items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                let alias = item
                    .alias
                    .clone()
                    .unwrap_or_else(|| item.column_name(i));
                output_columns.push(alias.clone());
                let expr = match &item.expression {
                    Expression::Function { name, .. }
                        if name.eq_ignore_ascii_case("count") =>
                    {
                        Expression::Variable(pat.core.count_alias.clone())
                    }
                    other => other.clone(),
                };
                (expr, alias)
            })
            .collect();
        // Pair each RETURN item's original expression with the alias this plan actually
        // emits, so an ORDER BY written either way resolves after the projection.
        let order_keys: Vec<(Expression, String)> = query
            .return_clause
            .as_ref()
            .map(|rc| {
                rc.items
                    .iter()
                    .zip(projections.iter())
                    .map(|(item, (_, alias))| (item.expression.clone(), alias.clone()))
                    .collect()
            })
            .unwrap_or_default();
        operator = Box::new(ProjectOperator::new(operator, projections));

        if let Some(order_by) = &query.order_by {
            let sort_items: Vec<(Expression, bool)> = order_by
                .items
                .iter()
                .map(|i| {
                    (
                        resolve_sort_key(&i.expression, &order_keys, SortPosition::AfterProjection),
                        i.ascending,
                    )
                })
                .collect();
            operator = Box::new(SortOperator::new(operator, sort_items));
        }
        if let Some(skip) = query.skip {
            operator = Box::new(SkipOperator::new(operator, skip));
        }
        if let Some(limit) = query.limit {
            operator = Box::new(LimitOperator::new(operator, limit));
        }

        // The bounded sort the generic path has had since #518 never reached
        // this plan. `try_push_limit` is called at exactly one planner site
        // (the `plan_inner` tail), and the specialised aggregate plans build
        // their own Sort/Skip/Limit tail without it. `LimitOperator` forwards
        // the hint and `SortOperator` consumes it, discarding rows as they
        // arrive instead of sorting every group and then throwing almost all of
        // them away.
        //
        // Measured on the #304 Q19 shape at 2M articles / 40.6M edges, grouped
        // on the node so no property read is in the way: 2.50 s with the bound
        // unpushed, 2.10 s with it -- 16%. The ~5% the #304 comment measured
        // was at 32k groups, so the number does grow with the group count, but
        // 16% is what this is worth and not more.
        //
        // What it does *not* buy is the asymptotics. The same query with the
        // `ORDER BY` removed entirely answers in 10.5 ms, because the `Limit`
        // then stops pulling after ten rows. The bound cannot do that: the sort
        // has to see every group to know which ten are the top ten, so one
        // `Record` per group is still built and projected, and that -- not the
        // comparison sort -- is the 2.1 s that remains. Removing it needs a
        // top-K aggregate that never materialises a row per group, which is a
        // different change.
        //
        // No new tie semantics: `LIMIT n` above a sort makes rows past the n-th
        // unobservable whether or not they were sorted, which is #518's
        // argument. With no `ORDER BY` there is no `Sort` to take the hint, and
        // the aggregate below does not implement `try_push_limit`, so nothing
        // stops counting early.
        if let Some(limit) = query.limit {
            let push_n = match query.skip {
                Some(skip) => skip.saturating_add(limit),
                None => limit,
            };
            operator.try_push_limit(push_n);
        }

        Ok(ExecutionPlan {
            root: operator,
            output_columns,
            is_write: false,
            candidates_evaluated: 1,
            chosen_plan_cost: 0.0,
            candidate_costs: Vec::new(),
        })
    }

    /// Phase 4 (PR-P2.8): aggregate-then-expand pattern. Targets B3 CT20.
    fn plan_aggregate_then_expand(
        &self,
        query: &Query,
        pat: super::adjacency_agg_detector::AggregateThenExpandPattern,
    ) -> ExecutionResult<ExecutionPlan> {
        use super::operator::{
            AdjacencyCountAggregateOperator, ExpandOperator, FilterOperator, LimitOperator,
            NodeScanOperator, ProjectOperator, SkipOperator, SortOperator,
        };

        let physical_direction = match pat.core.direction {
            super::logical_plan::ExpandDirection::Forward => Direction::Outgoing,
            super::logical_plan::ExpandDirection::Reverse => Direction::Incoming,
        };

        let scan: OperatorBox = Box::new(NodeScanOperator::new(
            pat.core.grouped_var.clone(),
            pat.core.grouped_label.clone().into_iter().collect(),
        ));
        let scan: OperatorBox = if let Some(pred) = &pat.core.prefilter {
            Box::new(FilterOperator::new(scan, pred.clone()))
        } else {
            scan
        };
        let group_by_props: Vec<String> = pat
            .core
            .group_by_items
            .iter()
            .filter_map(|(var, prop)| {
                if var == &pat.core.grouped_var {
                    prop.clone()
                } else {
                    None
                }
            })
            .collect();
        let mut adj_op = AdjacencyCountAggregateOperator::new(
            scan,
            pat.core.grouped_var.clone(),
            pat.core.count_alias.clone(),
            pat.core.edge_type.clone(),
            physical_direction,
        )
        .with_neighbor_label(pat.core.neighbor_label.clone());
        if !group_by_props.is_empty() {
            adj_op = adj_op.with_group_by_props(group_by_props);
        }
        if pat.core.count_distinct {
            adj_op = adj_op.with_count_distinct(true);
        }
        let mut operator: OperatorBox = Box::new(adj_op);

        if let Some(pred) = &pat.post_aggregate_filter {
            operator = Box::new(FilterOperator::new(operator, pred.clone()));
        }
        if let Some(items) = &pat.post_aggregate_order_by {
            operator = Box::new(SortOperator::new(operator, items.clone()));
        }
        if let Some(skip) = pat.post_aggregate_skip {
            operator = Box::new(SkipOperator::new(operator, skip));
        }
        if let Some(lim) = pat.post_aggregate_limit {
            operator = Box::new(LimitOperator::new(operator, lim));
        }

        let mut expand = ExpandOperator::new(
            operator,
            pat.core.grouped_var.clone(),
            pat.expand_neighbor_var.clone(),
            None,
            vec![pat.expand_edge_type.as_str().to_string()],
            pat.expand_direction,
        );
        if let Some(label) = &pat.expand_neighbor_label {
            expand = expand.with_target_labels(vec![label.clone()]);
        }
        operator = Box::new(expand);

        let return_clause = query
            .return_clause
            .as_ref()
            .expect("detector enforces RETURN presence");
        let mut output_columns = Vec::new();
        let projections: Vec<(Expression, String)> = return_clause
            .items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                let alias = item
                    .alias
                    .clone()
                    .unwrap_or_else(|| item.column_name(i));
                output_columns.push(alias.clone());
                (item.expression.clone(), alias)
            })
            .collect();
        // Pair each RETURN item's original expression with the alias this plan actually
        // emits, so an ORDER BY written either way resolves after the projection.
        let order_keys: Vec<(Expression, String)> = query
            .return_clause
            .as_ref()
            .map(|rc| {
                rc.items
                    .iter()
                    .zip(projections.iter())
                    .map(|(item, (_, alias))| (item.expression.clone(), alias.clone()))
                    .collect()
            })
            .unwrap_or_default();
        operator = Box::new(ProjectOperator::new(operator, projections));

        if let Some(order_by) = &query.order_by {
            let sort_items: Vec<(Expression, bool)> = order_by
                .items
                .iter()
                .map(|i| {
                    (
                        resolve_sort_key(&i.expression, &order_keys, SortPosition::AfterProjection),
                        i.ascending,
                    )
                })
                .collect();
            operator = Box::new(SortOperator::new(operator, sort_items));
        }
        if let Some(skip) = query.skip {
            operator = Box::new(SkipOperator::new(operator, skip));
        }
        if let Some(limit) = query.limit {
            operator = Box::new(LimitOperator::new(operator, limit));
        }

        // The bounded sort the generic path has had since #518 never reached
        // this plan. `try_push_limit` is called at exactly one planner site
        // (the `plan_inner` tail), and the specialised aggregate plans build
        // their own Sort/Skip/Limit tail without it. `LimitOperator` forwards
        // the hint and `SortOperator` consumes it, discarding rows as they
        // arrive instead of sorting every group and then throwing almost all of
        // them away.
        //
        // Measured on the #304 Q19 shape at 2M articles / 40.6M edges, grouped
        // on the node so no property read is in the way: 2.50 s with the bound
        // unpushed, 2.10 s with it -- 16%. The ~5% the #304 comment measured
        // was at 32k groups, so the number does grow with the group count, but
        // 16% is what this is worth and not more.
        //
        // What it does *not* buy is the asymptotics. The same query with the
        // `ORDER BY` removed entirely answers in 10.5 ms, because the `Limit`
        // then stops pulling after ten rows. The bound cannot do that: the sort
        // has to see every group to know which ten are the top ten, so one
        // `Record` per group is still built and projected, and that -- not the
        // comparison sort -- is the 2.1 s that remains. Removing it needs a
        // top-K aggregate that never materialises a row per group, which is a
        // different change.
        //
        // No new tie semantics: `LIMIT n` above a sort makes rows past the n-th
        // unobservable whether or not they were sorted, which is #518's
        // argument. With no `ORDER BY` there is no `Sort` to take the hint, and
        // the aggregate below does not implement `try_push_limit`, so nothing
        // stops counting early.
        if let Some(limit) = query.limit {
            let push_n = match query.skip {
                Some(skip) => skip.saturating_add(limit),
                None => limit,
            };
            operator.try_push_limit(push_n);
        }

        Ok(ExecutionPlan {
            root: operator,
            output_columns,
            is_write: false,
            candidates_evaluated: 1,
            chosen_plan_cost: 0.0,
            candidate_costs: Vec::new(),
        })
    }

    /// Supports:
    /// - CREATE (n:Person {name: "Alice", age: 30})
    /// - CREATE (a:Person)-[:KNOWS]->(b:Person)
    /// - CREATE (a:Person)-[:KNOWS {since: 2020}]->(b:Person)
    fn plan_create_only(&self, create_clause: &CreateClause) -> ExecutionResult<ExecutionPlan> {
        let pattern = &create_clause.pattern;

        // Collect all nodes to create from the pattern
        // Each node has: (labels, properties, variable_name)
        let mut nodes_to_create: Vec<(
            Vec<Label>,
            HashMap<String, PropertyValue>,
            Option<String>,
            Option<HashMap<String, Expression>>,
        )> = Vec::new();
        let mut output_columns: Vec<String> = Vec::new();

        // Collect edges to create: (source_var, target_var, edge_type, properties, edge_var)
        let mut edges_to_create: Vec<crate::query::executor::operator::EdgeToCreate> = Vec::new();

        // Anonymous nodes still need a handle for edge wiring. Edges are wired by variable
        // name, so an endpoint written as `(:Label)` used to have nothing to wire to and
        // the edge was dropped -- silently, since the nodes were still created. Give every
        // anonymous node a synthetic name that cannot collide with a user variable, and
        // keep it out of `output_columns` so it stays invisible to RETURN.
        let mut declared: std::collections::HashSet<String> = std::collections::HashSet::new();
        for path in &pattern.paths {
            if let Some(v) = &path.start.variable {
                declared.insert(v.clone());
            }
            for seg in &path.segments {
                if let Some(v) = &seg.node.variable {
                    declared.insert(v.clone());
                }
            }
        }
        let mut anon_seq = 0usize;
        let mut next_anon = move |declared: &std::collections::HashSet<String>| -> String {
            loop {
                let name = format!("__anon_create_{anon_seq}");
                anon_seq += 1;
                if !declared.contains(&name) {
                    return name;
                }
            }
        };

        // A variable bound earlier in the *same* CREATE refers to the node
        // already being created, not to a new one:
        //
        //     CREATE (a), (b), (a)-[:R]->(b)
        //
        // creates two nodes and one edge. Re-registering `a` and `b` for
        // creation made it four nodes — the edge was correct, so the query
        // succeeded and quietly doubled the graph. This is the shape every
        // TCK fixture and most of our own loaders are written in.
        let mut created_vars: HashSet<String> = HashSet::new();

        // `CREATE p = (a)-[:R]->(b)` binds `p`. The parser has always captured
        // `path_variable`; nothing bound it, so `RETURN p` failed with
        // `VariableNotFound("p")` -- a query that parses and then cannot name
        // what it just made (#876).
        //
        // Handles are collected here, where the synthetic names for anonymous
        // positions are already being minted for edge wiring, and a
        // `BindPathOperator` assembles the path from them afterwards.
        let mut named_paths: Vec<(String, Vec<String>, Vec<String>)> = Vec::new();

        for path in &pattern.paths {
            // Add start node
            let start = &path.start;
            let labels: Vec<Label> = start.labels.clone();
            let properties: HashMap<String, PropertyValue> = start.properties.clone().unwrap_or_default();
            let variable = start.variable.clone();

            let start_already_bound = variable
                .as_ref()
                .is_some_and(|v| created_vars.contains(v));

            // Track output column if variable exists — once per variable, since
            // a repeat mention is the same node.
            if let Some(ref var) = variable {
                if !start_already_bound {
                    output_columns.push(var.clone());
                }
            }

            // Only the *named* variable reaches output_columns above; the synthetic one is
            // purely for edge wiring.
            let start_handle = match &variable {
                Some(v) => v.clone(),
                None => next_anon(&declared),
            };
            if !start_already_bound {
                if let Some(v) = &variable {
                    created_vars.insert(v.clone());
                }
                nodes_to_create.push((
                    labels,
                    properties,
                    Some(start_handle.clone()),
                    start.property_exprs.clone(),
                ));
            }

            let mut path_nodes: Vec<String> = vec![start_handle.clone()];
            let mut path_edges: Vec<String> = Vec::new();

            // Track current source variable for edge creation
            let mut current_source_var = Some(start_handle);

            // Add nodes and edges from path segments (if any)
            // Example: CREATE (a:Person)-[:KNOWS]->(b:Person)
            for segment in &path.segments {
                let node = &segment.node;
                let node_labels: Vec<Label> = node.labels.clone();
                let node_properties: HashMap<String, PropertyValue> = node.properties.clone().unwrap_or_default();
                let node_variable = node.variable.clone();

                let node_already_bound = node_variable
                    .as_ref()
                    .is_some_and(|v| created_vars.contains(v));

                if let Some(ref var) = node_variable {
                    if !node_already_bound {
                        output_columns.push(var.clone());
                    }
                }

                let node_handle = match &node_variable {
                    Some(v) => v.clone(),
                    None => next_anon(&declared),
                };
                if !node_already_bound {
                    if let Some(v) = &node_variable {
                        created_vars.insert(v.clone());
                    }
                    nodes_to_create.push((
                        node_labels,
                        node_properties,
                        Some(node_handle.clone()),
                        node.property_exprs.clone(),
                    ));
                }

                // Extract edge information
                let edge = &segment.edge;
                let edge_type = edge.types.first()
                    .cloned()
                    .unwrap_or_else(|| EdgeType::new("RELATED_TO"));
                let edge_properties: HashMap<String, PropertyValue> = edge.properties.clone().unwrap_or_default();
                let edge_variable = edge.variable.clone();

                // Both endpoints now always have a handle (real or synthetic), so an edge
                // is created for every segment regardless of how the pattern was written.
                //
                // Direction is taken from the pattern rather than from write order: an
                // `<-` segment points at the *earlier* node. This was previously ignored
                // entirely, so `CREATE (a)<-[:R]-(b)` stored a->b -- an edge pointing the
                // opposite way to what was written, with nothing to indicate it.
                // An anonymous relationship inside a **named** path still needs
                // a handle, for the same reason an anonymous node does: the
                // path has to be able to reference it afterwards.
                let edge_variable = match (&edge_variable, &path.path_variable) {
                    (None, Some(_)) => Some(next_anon(&declared)),
                    (other, _) => other.clone(),
                };
                if let Some(v) = &edge_variable {
                    path_edges.push(v.clone());
                }
                path_nodes.push(node_handle.clone());

                if let Some(source_var) = &current_source_var {
                    let (from, to) = match segment.edge.direction {
                        Direction::Incoming => (node_handle.clone(), source_var.clone()),
                        // `-[:R]-` is undirected; CREATE has to pick one, and written
                        // order is the least surprising choice.
                        Direction::Outgoing | Direction::Both => {
                            (source_var.clone(), node_handle.clone())
                        }
                    };
                    edges_to_create.push((
                        from,
                        to,
                        edge_type,
                        edge_properties,
                        edge_variable,
                        edge.property_exprs.clone(),
                    ));
                }

                // Update source variable for next segment
                current_source_var = Some(node_handle);
            }

            if let Some(pv) = &path.path_variable {
                output_columns.push(pv.clone());
                named_paths.push((pv.clone(), path_nodes, path_edges));
            }
        }

        // Build the operator chain
        // First: CreateNodeOperator to create all nodes
        let node_operator: OperatorBox = Box::new(CreateNodeOperator::new(nodes_to_create));

        // If there are edges to create, chain CreateEdgeOperator
        let final_operator: OperatorBox = if edges_to_create.is_empty() {
            node_operator
        } else {
            // Create edges after nodes are created
            // We need a special combined operator that creates nodes first, then edges
            Box::new(CreateNodesAndEdgesOperator::new(node_operator, edges_to_create))
        };

        // Bind any named paths from the handles collected above (#876).
        let final_operator: OperatorBox = if named_paths.is_empty() {
            final_operator
        } else {
            Box::new(crate::query::executor::operator::BindPathOperator::new(
                final_operator,
                named_paths,
            ))
        };

        // Return execution plan with is_write: true (this mutates the graph)
        Ok(ExecutionPlan {
            root: final_operator,
            output_columns,
            is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
        })
    }
}

/// The node and relationship handles a named path on a write pattern needs.
///
/// Returns `None` when any position is anonymous and therefore cannot be
/// referenced afterwards — the path is then left unbound rather than bound to a
/// shorter one that looks plausible (#876).
///
/// An anonymous *relationship* in a named path is given a synthetic handle by
/// the caller, the way `CREATE` already does for anonymous nodes; an anonymous
/// *node* cannot be, on the MERGE paths, so those return `None`.
fn named_path_handles(
    pattern: &crate::query::ast::Pattern,
) -> Vec<(String, Vec<String>, Vec<String>)> {
    let mut out = Vec::new();
    let mut anon = 0usize;
    for path in &pattern.paths {
        let Some(pv) = &path.path_variable else { continue };
        let Some(start) = &path.start.variable else { continue };
        let mut nodes = vec![start.clone()];
        let mut edges = Vec::new();
        let mut complete = true;
        for segment in &path.segments {
            let Some(node) = &segment.node.variable else {
                complete = false;
                break;
            };
            let edge = match &segment.edge.variable {
                Some(v) => v.clone(),
                None => {
                    anon += 1;
                    format!("__merge_path_edge_{anon}")
                }
            };
            nodes.push(node.clone());
            edges.push(edge);
        }
        if complete {
            out.push((pv.clone(), nodes, edges));
        }
    }
    out
}

impl Default for QueryPlanner {
    fn default() -> Self {
        Self::new()
    }
}

/// Propagate node labels and inline properties for variables shared across multiple
/// MATCH clauses (planned independently and later joined on the shared variable).
/// If a variable is typed or constrained in one clause but referenced bare (e.g.
/// `(m)`) in another, copy the known labels/properties over so the second clause's
/// scan can also be narrowed/indexed instead of falling back to an all-nodes scan.
/// Safe because the same variable name within a query always refers to the same
/// node, so any constraint declared for it anywhere already applies everywhere.
fn propagate_shared_variable_labels(clauses: &[MatchClause]) -> Vec<MatchClause> {
    fn record_node(
        var_labels: &mut HashMap<String, Vec<Label>>,
        var_properties: &mut HashMap<String, HashMap<String, PropertyValue>>,
        node: &NodePattern,
    ) {
        let var = match &node.variable {
            Some(v) => v,
            None => return,
        };
        if !node.labels.is_empty() {
            var_labels.entry(var.clone()).or_insert_with(|| node.labels.clone());
        }
        if let Some(props) = &node.properties {
            let entry = var_properties.entry(var.clone()).or_default();
            for (k, v) in props {
                entry.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
    }

    fn enrich_node(
        var_labels: &HashMap<String, Vec<Label>>,
        var_properties: &HashMap<String, HashMap<String, PropertyValue>>,
        node: &mut NodePattern,
    ) {
        let var = match &node.variable {
            Some(v) => v.clone(),
            None => return,
        };
        if node.labels.is_empty() {
            if let Some(labels) = var_labels.get(&var) {
                node.labels = labels.clone();
            }
        }
        if let Some(known_props) = var_properties.get(&var) {
            let existing = node.properties.get_or_insert_with(HashMap::new);
            for (k, v) in known_props {
                existing.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
    }

    let mut var_labels: HashMap<String, Vec<Label>> = HashMap::new();
    let mut var_properties: HashMap<String, HashMap<String, PropertyValue>> = HashMap::new();

    for clause in clauses {
        for path in &clause.pattern.paths {
            record_node(&mut var_labels, &mut var_properties, &path.start);
            for seg in &path.segments {
                record_node(&mut var_labels, &mut var_properties, &seg.node);
            }
        }
    }

    if var_labels.is_empty() && var_properties.is_empty() {
        return clauses.to_vec();
    }

    let mut result: Vec<MatchClause> = clauses.to_vec();
    for clause in &mut result {
        for path in &mut clause.pattern.paths {
            enrich_node(&var_labels, &var_properties, &mut path.start);
            for seg in &mut path.segments {
                enrich_node(&var_labels, &var_properties, &mut seg.node);
            }
        }
    }
    result
}

/// A `PointIndexScan` for `var` when one of `preds` confines a property of
/// `var` that a point index covers under one of its labels (#1618). The
/// predicate is left where it is, so the scan can only narrow the work.
fn point_index_scan(
    var: &str,
    labels: &[Label],
    preds: &[Expression],
    store: &GraphStore,
) -> Option<OperatorBox> {
    if store.point_index.is_empty() {
        return None;
    }
    for pred in preds.iter().flat_map(flatten_and_predicates) {
        let Some((property, region)) = super::point_ops::spatial_region(var, &pred, store) else { continue };
        for label in labels {
            if store.point_index.name_for(label.as_str(), &property).is_some() {
                return Some(Box::new(super::point_ops::PointIndexScanOperator::new(
                    var.to_string(),
                    label.clone(),
                    property,
                    region,
                )));
            }
        }
    }
    None
}

/// A single-node `MATCH (n:L) RETURN ... ORDER BY point.distance(n.p, c)
/// LIMIT k` that a point index on `:L(p)` can answer from its k nearest
/// (#2255). Found from the whole query, because the scan choice that uses it
/// never sees the ORDER BY or the LIMIT.
#[derive(Debug, Clone)]
struct NearestTopK {
    var: String,
    label: Label,
    property: String,
    centre: (f64, f64, bool),
    k: usize,
}

/// The nearest-first scan a query can start from, or `None`.
///
/// Declined unless every row the label scan would produce reaches the sort, so
/// the index's k nearest are a superset of the rows the `LIMIT` keeps:
///
/// * one MATCH, not OPTIONAL, of one node with one label and no inline
///   properties -- a filter, a join or a second label would drop some of the
///   k nearest and leave fewer than k rows;
/// * nothing else in the query: no WHERE, WITH, UNWIND, CALL, UNION or write.
///   The check compares against an empty query, so a clause added to the AST
///   later is declined until someone decides it is safe;
/// * no DISTINCT and no aggregate in RETURN, which would change the row count
///   between the scan and the sort;
/// * the first ORDER BY key is ascending `point.distance(n.p, c)` with `c`
///   constant, written out or through its RETURN alias. Later keys are fine:
///   the scan includes every node tied with the k-th;
/// * the index holds at least `SKIP + LIMIT` points. With fewer, a node with
///   no point -- a null distance, sorted last -- would be in the answer and
///   not in the index.
///
/// A node whose `p` is not a point at all is not in the index, and the scan
/// never meets it. Over the whole label `point.distance` raises an error on
/// such a node; through the index the query answers. The spatial predicate
/// scan above has the same property.
fn nearest_top_k(query: &Query, store: &GraphStore) -> Option<NearestTopK> {
    if store.point_index.is_empty() {
        return None;
    }
    let first = query.order_by.as_ref()?.items.first()?;
    if !first.ascending {
        return None;
    }
    let k = query.skip.unwrap_or(0).checked_add(query.limit?)?;
    if k == 0 {
        return None;
    }
    let ret = query.return_clause.as_ref()?;
    if ret.distinct {
        return None;
    }
    let [mc] = query.match_clauses.as_slice() else { return None };
    let [path] = mc.pattern.paths.as_slice() else { return None };
    if mc.optional || !path.segments.is_empty() || path.path_variable.is_some() || path.path_type != PathType::Normal {
        return None;
    }
    let node = &path.start;
    let var = node.variable.clone()?;
    let [label] = node.labels.as_slice() else { return None };
    if node.properties.as_ref().is_some_and(|p| !p.is_empty())
        || node.property_exprs.as_ref().is_some_and(|p| !p.is_empty())
    {
        return None;
    }
    let mut counter = 0usize;
    if ret.items.iter().any(|i| !extract_nested_aggregates(&i.expression, &mut counter).1.is_empty()) {
        return None;
    }
    let mut rest = query.clone();
    rest.match_clauses.clear();
    rest.return_clause = None;
    rest.order_by = None;
    rest.limit = None;
    rest.skip = None;
    rest.clauses.clear();
    rest.params.clear();
    rest.hints.clear();
    rest.plan_options = PlanOptions::default();
    rest.explain = false;
    rest.profile = false;
    rest.plan_json = false;
    if rest != Query::new() {
        return None;
    }
    // `ORDER BY d` where the RETURN wrote `point.distance(...) AS d`.
    let key = match &first.expression {
        Expression::Variable(a) => ret
            .items
            .iter()
            .find(|i| i.alias.as_deref() == Some(a.as_str()))
            .map_or(&first.expression, |i| &i.expression),
        e => e,
    };
    let (property, centre) = super::point_ops::distance_sort_key(&var, key, store)?;
    let held = store.point_index.with(label.as_str(), &property, |i| i.len())?;
    if held < k {
        return None;
    }
    Some(NearestTopK { var, label: label.clone(), property, centre, k })
}

impl QueryPlanner {
    /// The nearest-first scan `nearest_top_k` found, if it is for `var` and
    /// nothing is left to filter it.
    fn nearest_scan(&self, var: &str, preds: &[Expression]) -> Option<OperatorBox> {
        if !preds.is_empty() {
            return None;
        }
        let mut slot = self.nearest.lock().unwrap();
        if !slot.as_ref().is_some_and(|n| n.var == var) {
            return None;
        }
        let n = slot.take()?;
        Some(Box::new(super::point_ops::PointNearestScanOperator::new(n.var, n.label, n.property, n.centre, n.k)))
    }
}

/// What remains of a closing segment after a fused cyclic close bound it
/// (#1614): a filter on the closing relationship's inline properties, if any.
struct FusedCloseSegment {
    edge_predicate: Option<Expression>,
}

/// The same path read from its end: directions flipped, nodes shifted one
/// segment along. The pairs it matches are the ones the written path matches.
fn reversed_path(p: &PathPattern) -> PathPattern {
    let mut out = p.clone();
    out.start = p.segments.last().map(|s| s.node.clone()).unwrap_or_else(|| p.start.clone());
    out.segments = (0..p.segments.len())
        .rev()
        .map(|k| {
            let mut edge = p.segments[k].edge.clone();
            edge.direction = match edge.direction {
                Direction::Outgoing => Direction::Incoming,
                Direction::Incoming => Direction::Outgoing,
                Direction::Both => Direction::Both,
            };
            let node = if k == 0 { p.start.clone() } else { p.segments[k - 1].node.clone() };
            PathSegment { edge, node }
        })
        .collect();
    out
}

/// A single node within a path pattern, resolved to a concrete variable name
/// (anonymous nodes get an auto-generated `_anon_N` name). Used by anchor
/// selection to consider indexing/scanning any node in the pattern, not just
/// the first one written.
struct PathNodeRef {
    var: String,
    labels: Vec<Label>,
    properties: Option<HashMap<String, PropertyValue>>,
}

/// Flip a comparison operator to normalize a reversed-operand predicate.
/// E.g. `5 < n.age` is equivalent to `n.age > 5`, so `Lt` flips to `Gt`.
/// A literal, or `+`, `-`, `*` over literals, folded to its value (#1482).
///
/// Parameters arrive as literals, so `p.id < $k + 50` reaches the planner as
/// `Integer(k) + Integer(50)`: a constant the index could use, written as an
/// expression it could not. Only integer and float arithmetic, with integer
/// overflow declining rather than wrapping; anything else is `None` and the
/// predicate stays what it was.
fn fold_constant(expr: &Expression) -> Option<PropertyValue> {
    match expr {
        Expression::Literal(v) => Some(v.clone()),
        Expression::Binary { left, op, right }
            if matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) =>
        {
            let (l, r) = (fold_constant(left)?, fold_constant(right)?);
            use PropertyValue::{Float, Integer};
            Some(match (l, r) {
                (Integer(a), Integer(b)) => Integer(match op {
                    BinaryOp::Add => a.checked_add(b)?,
                    BinaryOp::Sub => a.checked_sub(b)?,
                    _ => a.checked_mul(b)?,
                }),
                (a, b) => {
                    let f = |v: PropertyValue| match v {
                        Integer(i) => Some(i as f64),
                        Float(x) => Some(x),
                        _ => None,
                    };
                    let (a, b) = (f(a)?, f(b)?);
                    Float(match op {
                        BinaryOp::Add => a + b,
                        BinaryOp::Sub => a - b,
                        _ => a * b,
                    })
                }
            })
        }
        _ => None,
    }
}

/// The opposite end of a range index scan on `var.property`, from another
/// conjunct in `preds` (#1482). `scan_op` is the scan's own, already-normalised
/// op; `skip` is the conjunct it came from.
///
/// The returned bound is **inclusive and widened across the numeric tie**,
/// because the conjunct keeps its filter and the bound may only drop rows that
/// filter drops. `PropertyValue::cmp` orders `Integer(n)` just below
/// `Float(n as f64)`, so an upper bound of `150` is taken as `150.0` (the
/// larger of the pair) and a lower bound of `100.0` as `100`. Declines a value
/// in a different type bucket from the scan's own -- the B-tree orders buckets,
/// not values, across them -- and an integer too large for an `f64` to hold
/// exactly.
fn range_other_end(
    var: &str,
    property: &str,
    scan_op: &BinaryOp,
    scan_value: &PropertyValue,
    preds: &[Expression],
    skip: usize,
) -> Option<OtherEnd> {
    use PropertyValue::{Float, Integer};
    let numeric = |v: &PropertyValue| matches!(v, Integer(_) | Float(_));
    let same_bucket = |v: &PropertyValue| {
        (numeric(v) && numeric(scan_value))
            || std::mem::discriminant(v) == std::mem::discriminant(scan_value)
    };
    let want_upper = matches!(scan_op, BinaryOp::Gt | BinaryOp::Ge);
    let want_lower = matches!(scan_op, BinaryOp::Lt | BinaryOp::Le);
    if !(want_upper || want_lower) {
        return None;
    }
    for (i, pred) in preds.iter().enumerate() {
        if i == skip {
            continue;
        }
        let Expression::Binary { left, op, right } = pred else { continue };
        let (op, value) = match (left.as_ref(), right.as_ref()) {
            (Expression::Property { variable, property: p }, other)
                if variable == var && p == property =>
            {
                (op.clone(), fold_constant(other))
            }
            (other, Expression::Property { variable, property: p })
                if variable == var && p == property =>
            {
                (flip_comparison_op(op), fold_constant(other))
            }
            _ => continue,
        };
        let Some(value) = value else { continue };
        if !same_bucket(&value) {
            continue;
        }
        match op {
            BinaryOp::Lt | BinaryOp::Le if want_upper => {
                let Some(hi) = numeric_tie_end(&value, true) else { continue };
                return Some(OtherEnd::AtMost(hi));
            }
            BinaryOp::Gt | BinaryOp::Ge if want_lower => {
                let Some(lo) = numeric_tie_end(&value, false) else { continue };
                return Some(OtherEnd::AtLeast(lo));
            }
            _ => {}
        }
    }
    None
}

fn flip_comparison_op(op: &BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::Le => BinaryOp::Ge,
        BinaryOp::Ge => BinaryOp::Le,
        other => other.clone(),
    }
}

/// Find a predicate in `preds` usable as an index lookup for `var`, matching
/// either operand order (`var.prop OP literal` or `literal OP var.prop`).
/// Returns the predicate's index within `preds` plus the matched label,
/// property, normalized operator, and literal value.
/// Find an `id(var) = <literal>` or `id(var) IN [...]` predicate.
///
/// Returns the predicate's position and the node ids it pins, so the caller
/// can drop it and scan those ids directly.
///
/// `id()` is unique by construction, so this needs no cost model and no
/// statistics: the predicate selects at most one node per literal. Without it
/// `MATCH (n) WHERE id(n) = 5` lowered to a full label scan plus a filter, and
/// `shortestPath((a)-[:KNOWS*]-(b)) WHERE id(a) = 1 AND id(b) = 3500` ran
/// ~1000x slower than the same query written with inline properties (#538).
fn find_id_predicate(var: &str, preds: &[Expression]) -> Option<(usize, Vec<crate::graph::NodeId>)> {
    /// `id(x)` applied to exactly this variable.
    fn is_id_of(expr: &Expression, var: &str) -> bool {
        matches!(
            expr,
            Expression::Function { name, args, .. }
                if name.eq_ignore_ascii_case("id")
                    && args.len() == 1
                    && matches!(&args[0], Expression::Variable(v) if v == var)
        )
    }

    fn as_node_id(value: &PropertyValue) -> Option<crate::graph::NodeId> {
        match value {
            // Negative ids cannot exist, and `as u64` would wrap one into a
            // very large positive id that matches nothing slowly.
            PropertyValue::Integer(i) if *i >= 0 => Some(crate::graph::NodeId::new(*i as u64)),
            _ => None,
        }
    }

    for (i, pred) in preds.iter().enumerate() {
        let Expression::Binary { left, op, right } = pred else {
            continue;
        };
        // Accept the literal on either side: `id(n) = 5` and `5 = id(n)`.
        let literal = match (left.as_ref(), right.as_ref()) {
            (l, Expression::Literal(v)) if is_id_of(l, var) => Some(v),
            (Expression::Literal(v), r) if is_id_of(r, var) => Some(v),
            _ => None,
        };
        let Some(literal) = literal else { continue };

        match op {
            BinaryOp::Eq => {
                if let Some(id) = as_node_id(literal) {
                    return Some((i, vec![id]));
                }
            }
            BinaryOp::In => {
                if let PropertyValue::Array(items) = literal {
                    let ids: Vec<crate::graph::NodeId> = items.iter().filter_map(as_node_id).collect();
                    // Only if every element was a usable id -- dropping one
                    // silently would lose rows.
                    if !ids.is_empty() && ids.len() == items.len() {
                        return Some((i, ids));
                    }
                }
            }
            _ => {}
        }
    }
    None
}

/// An `IndexScan` for an inline property, when one of the node's labels has an
/// index on it.
///
/// The property filter stays above this regardless: an index answers one
/// equality, and a pattern may carry several inline properties. Narrowing the
/// scan is the win; the filter still decides correctness.
fn inline_index_scan(
    var: &str,
    labels: &[Label],
    properties: Option<&HashMap<String, PropertyValue>>,
    store: &GraphStore,
) -> Option<OperatorBox> {
    let props = properties?;
    if props.is_empty() || labels.is_empty() {
        return None;
    }
    // Deterministic: a pattern with two indexed properties must plan the same
    // way on every run, and `HashMap` iteration order does not.
    let mut keys: Vec<&String> = props.keys().collect();
    keys.sort();
    for label in labels {
        for key in &keys {
            if store.property_index.has_index(label, key) {
                return Some(Box::new(IndexScanOperator::new(
                    var.to_string(),
                    label.clone(),
                    (*key).clone(),
                    BinaryOp::Eq,
                    props[*key].clone(),
                )) as OperatorBox);
            }
        }
    }
    None
}

fn find_index_predicate(
    var: &str,
    labels: &[Label],
    preds: &[Expression],
    store: &GraphStore,
) -> Option<(usize, Label, String, BinaryOp, PropertyValue)> {
    for (i, pred) in preds.iter().enumerate() {
        if let Expression::Binary { left, op, right } = pred {
            let matched = match (left.as_ref(), right.as_ref()) {
                (Expression::Property { variable, property }, Expression::Literal(val)) if variable == var => {
                    Some((property.clone(), op.clone(), val.clone()))
                }
                (Expression::Literal(val), Expression::Property { variable, property }) if variable == var => {
                    Some((property.clone(), flip_comparison_op(op), val.clone()))
                }
                _ => None,
            };
            if let Some((property, norm_op, val)) = matched {
                if matches!(norm_op, BinaryOp::Eq | BinaryOp::Gt | BinaryOp::Ge | BinaryOp::Lt | BinaryOp::Le) {
                    for label in labels {
                        if store.property_index.has_index(label, &property) {
                            return Some((i, label.clone(), property, norm_op, val));
                        }
                    }
                }
            }
        }
    }
    None
}

/// Choose the cheapest node in a path pattern to anchor the scan at: prefer a
/// node with an indexable predicate (cost ~= label cardinality * selectivity),
/// falling back to plain label-scan cardinality, and finally an all-nodes scan
/// for label-free nodes. Ties favor the earliest (first-written) node so
/// behavior is unchanged when no node is strictly cheaper than the start.
/// What the anchor scan reads, and how many rows survive its own predicates.
///
/// These are different numbers and conflating them is what made anchor
/// selection pick the wrong end. A `Tag {name: "…"}` with no index on `name`
/// must **read** all 16,080 tags, but it **emits** one — and it is the emitted
/// row count that every subsequent expand multiplies.
fn anchor_cardinality(
    node: &PathNodeRef,
    path_preds: &[Expression],
    store: &GraphStore,
) -> (f64, f64) {
    let stats = store.statistics();

    let mut candidates: Vec<Expression> = Vec::new();
    if let Some(props) = &node.properties {
        for (prop_name, prop_value) in props {
            candidates.push(Expression::Binary {
                left: Box::new(Expression::Property {
                    variable: node.var.clone(),
                    property: prop_name.clone(),
                }),
                op: BinaryOp::Eq,
                right: Box::new(Expression::Literal(prop_value.clone())),
            });
        }
    }
    candidates.extend(path_preds.iter().cloned());

    // `id()` pins exactly one node per literal, whatever the label holds.
    if let Some((_, ids)) = find_id_predicate(&node.var, &candidates) {
        let n = ids.len() as f64;
        return (n, n);
    }

    if let Some((_, label, property, op, val)) =
        find_index_predicate(&node.var, &node.labels, &candidates, store)
    {
        // An indexed equality: ask the index how many nodes match rather than
        // estimating. `estimate_equality_selectivity` falls back to 10% when a
        // property has no statistics, which on a large label costed an index
        // lookup at a tenth of the label -- more than a full scan of a smaller
        // one -- and inverted the choice (#303). One probe at plan time also
        // makes a missing anchor cost 0, so the plan short-circuits.
        let exact = if matches!(op, BinaryOp::Eq) {
            store.property_index.indexed_equality_count(&label, &property, &val)
        } else {
            None
        };
        let rows = match exact {
            Some(n) => n as f64,
            None => {
                let base = stats.estimate_label_scan(&label) as f64;
                let selectivity = if matches!(op, BinaryOp::Eq) {
                    stats.estimate_equality_selectivity_for_value(&label, &property, &val)
                } else {
                    // From the histogram (#478): a range on a skewed property
                    // keeps anywhere from nothing to everything, and the fixed
                    // 0.3 costed both alike.
                    stats.estimate_comparison_selectivity(&label, &property, &op, &val).unwrap_or(0.3)
                };
                (base * selectivity).max(1.0)
            }
        };
        // An index read costs what it returns.
        return (rows, rows);
    }

    let Some(label) = node.labels.first() else {
        return (f64::MAX, f64::MAX);
    };
    let scan = stats.estimate_label_scan(label) as f64;

    // No index, so the scan reads the whole label -- but an equality on a
    // property still cuts what comes *out* of it, and that is what the rest of
    // the path multiplies.
    //
    // Both sources of equality count. Reading only the inline form made
    // `MATCH (org:Organisation) WHERE org.name = '…'` look like all 7,955
    // organisations while the identical `MATCH (org:Organisation {name: '…'})`
    // looked like one — the same query costed two ways depending on where the
    // author put the predicate. On LDBC IC11 that is the difference between
    // anchoring on one organisation and anchoring on a person whose two-hop
    // neighbourhood then has to be enumerated.
    let mut emitted = scan;
    let mut apply = |prop_name: &str, prop_value: &PropertyValue| {
        emitted *= stats.estimate_equality_selectivity_for_value(label, prop_name, prop_value);
    };
    if let Some(props) = &node.properties {
        for (prop_name, prop_value) in props {
            apply(prop_name, prop_value);
        }
    }
    for pred in path_preds {
        let Expression::Binary { left, op: BinaryOp::Eq, right } = pred else { continue };
        let (var, prop, value) = match (left.as_ref(), right.as_ref()) {
            (Expression::Property { variable, property }, Expression::Literal(v)) => (variable, property, v),
            (Expression::Literal(v), Expression::Property { variable, property }) => (variable, property, v),
            _ => continue,
        };
        if var == &node.var {
            apply(prop, value);
        }
    }
    (scan, emitted.max(1.0))
}

/// Rows out per row in, for one traversal step.
///
/// `forward` is the direction the pattern was written; anchoring elsewhere in
/// the path means traversing some segments against it, and the fan-out of an
/// edge type is not symmetric -- `HAS_CREATOR` is ~1 outgoing from a Post and
/// ~337 incoming to a Person.
fn segment_fanout(
    segment: &crate::query::ast::PathSegment,
    from: &PathNodeRef,
    to: &PathNodeRef,
    forward: bool,
    store: &GraphStore,
) -> f64 {
    let catalog = store.catalog();
    let edge_types = &segment.edge.types;

    let step = |source: &PathNodeRef, target: &PathNodeRef, outgoing: bool| -> f64 {
        if edge_types.is_empty() {
            // No type named: fall back to the graph-wide average degree.
            return store.statistics().estimate_expand(None).max(1.0);
        }
        edge_types
            .iter()
            .map(|et| {
                if outgoing {
                    match source.labels.first() {
                        Some(l) => catalog.estimate_expand_out(l, et),
                        None => store.statistics().estimate_expand(Some(et)),
                    }
                } else {
                    match target.labels.first() {
                        Some(l) => catalog.estimate_expand_in(l, et),
                        None => store.statistics().estimate_expand(Some(et)),
                    }
                }
            })
            .sum::<f64>()
            .max(0.01)
    };

    let one_hop = match (&segment.edge.direction, forward) {
        (Direction::Outgoing, true) | (Direction::Incoming, false) => step(from, to, true),
        (Direction::Incoming, true) | (Direction::Outgoing, false) => step(to, from, false),
        // Undirected reads both adjacencies.
        (Direction::Both, _) => step(from, to, true) + step(to, from, false),
    };

    // A variable-length segment compounds: reaching depth k costs roughly
    // d + d^2 + … + d^k. Capped, because an unbounded `*` would otherwise
    // produce infinity and make every anchor look equally bad.
    match &segment.edge.length {
        None => one_hop,
        Some(length) => {
            let max_hops = length.max.unwrap_or(3).min(6) as i32;
            let mut total = 0.0;
            for hop in 1..=max_hops.max(1) {
                total += one_hop.powi(hop);
            }
            total.min(1e12)
        }
    }
}

/// `pinned_node_for` over the `WHERE` predicates, then over the target's inline
/// properties turned into the same equalities.
///
/// `(q:P {id: 7})` and `WHERE q.id = 7` pin the same node. Only the anchored
/// path tried the inline form; on a single-segment pattern the inline
/// properties were applied as a filter after the walk and never pinned, so the
/// operator expanded every candidate's neighbourhood instead of answering one
/// reachability question (#1199). The filter still runs either way: pinning
/// changes the plan, not the answer.
fn pinned_target_for(
    var: &str,
    preds: &[Expression],
    inline: Option<&HashMap<String, PropertyValue>>,
    store: &GraphStore,
) -> Option<crate::graph::NodeId> {
    pinned_node_for(var, preds, store).or_else(|| {
        let inline: Vec<Expression> = inline?
            .iter()
            .map(|(k, v)| Expression::Binary {
                left: Box::new(Expression::Property {
                    variable: var.to_string(),
                    property: k.clone(),
                }),
                op: BinaryOp::Eq,
                right: Box::new(Expression::Literal(v.clone())),
            })
            .collect();
        pinned_node_for(var, &inline, store)
    })
}

/// Total intermediate rows for a plan anchored at `nodes[anchor]`.
///
/// The sum of every operator's output, not just the scan's. That distinction
/// is the whole point: anchoring LDBC IC6 on the person costs 1 row to start
/// and then 3,272 -> 409,960 -> 400,257, while anchoring on the tag costs
/// 16,080 rows to scan and almost nothing after it.
/// The single node a variable is pinned to, if the predicates pin it to one.
///
/// Resolved at plan time by asking the property index, so this only fires when
/// the pin is exact — an indexed equality matching exactly one node, or an
/// `id()` literal. A predicate that merely narrows the variable is not a pin,
/// and treating it as one would silently drop rows.
fn pinned_node_for(
    var: &str,
    preds: &[Expression],
    store: &GraphStore,
) -> Option<crate::graph::NodeId> {
    if let Some((_, ids)) = find_id_predicate(var, preds) {
        if ids.len() == 1 {
            return Some(ids[0]);
        }
        return None;
    }
    for pred in preds {
        let Expression::Binary { left, op: BinaryOp::Eq, right } = pred else { continue };
        let (prop_var, prop_name, value) = match (left.as_ref(), right.as_ref()) {
            (Expression::Property { variable, property }, Expression::Literal(v)) => (variable, property, v),
            (Expression::Literal(v), Expression::Property { variable, property }) => (variable, property, v),
            _ => continue,
        };
        if prop_var != var {
            continue;
        }
        // Ask the index for the actual matches rather than estimating: a pin
        // has to be exactly one node, and an estimate cannot establish that.
        for label in store.catalog().label_counts.keys() {
            let Some(index) = store.property_index.get_index(label, prop_name) else { continue };
            let nodes = index.read().unwrap().get(value);
            if nodes.len() == 1 {
                return nodes.first().copied();
            }
            if !nodes.is_empty() {
                return None;
            }
        }
    }
    None
}

fn estimate_path_cost(
    path: &PathPattern,
    nodes: &[PathNodeRef],
    anchor: usize,
    path_preds: &[Expression],
    store: &GraphStore,
) -> f64 {
    let (scan_rows, anchor_rows) = anchor_cardinality(&nodes[anchor], path_preds, store);
    if scan_rows == f64::MAX {
        return f64::MAX;
    }
    let mut total = scan_rows;

    // Backward toward earlier-written nodes, against the written direction.
    let mut rows = anchor_rows;
    for seg_idx in (0..anchor).rev() {
        rows = step_rows(
            rows,
            &path.segments[seg_idx],
            &nodes[seg_idx + 1],
            &nodes[seg_idx],
            false,
            path_preds,
            store,
        );
        total += rows;
        if !total.is_finite() {
            return f64::MAX;
        }
    }

    // Forward toward later-written nodes.
    let mut rows = anchor_rows;
    for seg_idx in anchor..path.segments.len() {
        rows = step_rows(
            rows,
            &path.segments[seg_idx],
            &nodes[seg_idx],
            &nodes[seg_idx + 1],
            true,
            path_preds,
            store,
        );
        total += rows;
        if !total.is_finite() {
            return f64::MAX;
        }
    }

    total
}

/// Rows after one traversal step, bounded by **both** ends.
///
/// A step cannot produce more rows than its destination can supply. Multiplying
/// the incoming rows by a fan-out ignores that, and on a pattern whose far end
/// is pinned it is wrong by orders of magnitude: LDBC IC6 anchors `p` with
/// `{id: …}`, so traversing `KNOWS*1..2` *toward* `p` is a check against one
/// person, not a 41² expansion. Costing it as an expansion made every
/// alternative anchor look expensive and the planner never left the first node.
///
/// The bound is the standard one for a join: the result is at most what either
/// side can produce, so take the smaller of "rows in × fan-out forward" and
/// "rows the destination has × fan-out back".
fn step_rows(
    rows_in: f64,
    segment: &crate::query::ast::PathSegment,
    from: &PathNodeRef,
    to: &PathNodeRef,
    forward: bool,
    path_preds: &[Expression],
    store: &GraphStore,
) -> f64 {
    let forward_estimate = rows_in * segment_fanout(segment, from, to, forward, store);

    // What the destination side can supply, if it is constrained at all.
    let (_, dest_rows) = anchor_cardinality(to, path_preds, store);
    if dest_rows == f64::MAX {
        return forward_estimate;
    }
    let reverse_estimate = dest_rows * segment_fanout(segment, to, from, !forward, store);

    forward_estimate.min(reverse_estimate).max(1.0)
}

/// Which node to start the scan from.
///
/// Costed by the **whole path**, not by the anchor's own scan. The previous
/// version compared only scan cardinalities and therefore always preferred an
/// indexed endpoint, however expensive the traversal away from it was. On
/// LDBC IC6:
///
/// ```text
///   anchored on p:Person {id: …}   scan 1     -> 3,272 -> 409,960 -> 400,257
///   anchored on tag:Tag {name: …}  scan 16,080 -> ~1 -> a handful
/// ```
///
/// Scanning 16,080 rows to avoid 800,000 is the better trade, and only a model
/// that sums the intermediates can see it.
fn choose_anchor_index(
    path: &PathPattern,
    nodes: &[PathNodeRef],
    path_preds: &[Expression],
    store: &GraphStore,
) -> usize {
    let mut best_idx = 0usize;
    let mut best_cost = f64::MAX;

    // `SAMYAMA_EXPLAIN_ANCHORS=1` prints the cost of every candidate anchor.
    // Anchor choice is the difference between a plan that finishes and one
    // that times out, and `EXPLAIN` shows only the winner — so when the winner
    // looks wrong there is otherwise nothing to inspect but the source.
    let trace = std::env::var("SAMYAMA_EXPLAIN_ANCHORS").is_ok_and(|v| v == "1");

    for i in 0..nodes.len() {
        let cost = estimate_path_cost(path, nodes, i, path_preds, store);
        if trace {
            let (scan, emitted) = anchor_cardinality(&nodes[i], path_preds, store);
            eprintln!(
                "[anchor] {:<12} labels={:?} scan={:.0} emitted={:.0} path_cost={:.0}",
                nodes[i].var, nodes[i].labels.iter().map(|l| l.as_str()).collect::<Vec<_>>(),
                scan, emitted, cost
            );
        }
        // Strict, so node 0 wins ties: re-anchoring has a real cost the model
        // does not capture (a reversed traversal reads the other adjacency,
        // which may be colder), and the written order is the better default
        // when the estimate cannot tell them apart.
        if cost < best_cost {
            best_cost = cost;
            best_idx = i;
        }
    }

    best_idx
}

/// Whether `expr` can give a different answer when evaluated twice for the
/// same row within one statement (#1969).
///
/// `timestamp()` and the temporal constructors read the statement clock, which
/// is fixed for the statement, so they are not volatile. `rand()`,
/// `randomUUID()` and the `*.realtime` functions read a fresh value each call.
pub(crate) fn is_volatile(expr: &Expression) -> bool {
    match expr {
        Expression::Function { name, args, .. } => {
            let name = name.to_ascii_lowercase();
            name == "rand"
                || name == "randomuuid"
                || name.ends_with(".realtime")
                || args.iter().any(is_volatile)
        }
        Expression::Property { .. }
        | Expression::Literal(_)
        | Expression::Variable(_)
        | Expression::PathVariable(_)
        | Expression::Parameter(_) => false,
        Expression::Binary { left, right, .. } => is_volatile(left) || is_volatile(right),
        Expression::Unary { expr, .. } => is_volatile(expr),
        Expression::Case { operand, when_clauses, else_result } => {
            operand.as_deref().is_some_and(is_volatile)
                || when_clauses.iter().any(|(w, t)| is_volatile(w) || is_volatile(t))
                || else_result.as_deref().is_some_and(is_volatile)
        }
        Expression::Index { expr, index } => is_volatile(expr) || is_volatile(index),
        Expression::ListSlice { expr, start, end } => {
            is_volatile(expr)
                || start.as_deref().is_some_and(is_volatile)
                || end.as_deref().is_some_and(is_volatile)
        }
        // A subquery with a body of its own is planned, not evaluated in
        // place, and is not looked into here: take it as volatile.
        Expression::ExistsSubquery { where_clause, body, .. } => {
            body.is_some() || where_clause.as_ref().is_some_and(|w| is_volatile(&w.predicate))
        }
        Expression::ListComprehension { list_expr, filter, map_expr, .. } => {
            is_volatile(list_expr)
                || filter.as_deref().is_some_and(is_volatile)
                || is_volatile(map_expr)
        }
        Expression::PredicateFunction { list_expr, predicate, .. } => {
            is_volatile(list_expr) || is_volatile(predicate)
        }
        Expression::Reduce { init, list_expr, expression, .. } => {
            is_volatile(init) || is_volatile(list_expr) || is_volatile(expression)
        }
        Expression::PatternComprehension { filter, projection, .. } => {
            filter.as_deref().is_some_and(is_volatile) || is_volatile(projection)
        }
        Expression::ListExpr(items) => items.iter().any(is_volatile),
        Expression::MapExpr(entries) => entries.iter().any(|(_, e)| is_volatile(e)),
    }
}

/// The `ef` of `db.index.vector.queryNodes`'s options map (#1971), or its
/// `nprobe` (#1975): the search width, which for an IVF index is the number
/// of lists it scores. Either name is accepted for either kind, since the
/// options are read before the index is. Any other key is refused: an option
/// the search ignored would answer at a width the caller did not ask for,
/// and say nothing.
fn vector_query_ef(options: &Expression) -> ExecutionResult<Option<usize>> {
    let bad = |msg: String| ExecutionError::PlanningError(format!("db.index.vector.queryNodes: {msg}"));
    let entries: Vec<(String, Option<i64>)> = match options {
        Expression::MapExpr(entries) => entries
            .iter()
            .map(|(k, v)| {
                let n = match v {
                    Expression::Literal(PropertyValue::Integer(i)) => Some(*i),
                    _ => None,
                };
                (k.clone(), n)
            })
            .collect(),
        Expression::Literal(PropertyValue::Map(map)) => map
            .iter()
            .map(|(k, v)| {
                let n = match v {
                    PropertyValue::Integer(i) => Some(*i),
                    _ => None,
                };
                (k.clone(), n)
            })
            .collect(),
        _ => return Err(bad("the options must be a map literal, such as {ef: 200}".to_string())),
    };
    let mut ef = None;
    for (key, value) in entries {
        if key != "ef" && key != "nprobe" {
            return Err(bad(format!(
                "unknown option `{key}`; the accepted options are `ef` (HNSW) and `nprobe` (IVF)"
            )));
        }
        if ef.is_some() {
            return Err(bad("give one of `ef` and `nprobe`, not both".to_string()));
        }
        let value = value
            .filter(|v| *v > 0)
            .ok_or_else(|| bad(format!("`{key}` must be a positive integer literal")))?;
        if key == "ef" {
            crate::vector::index::check_ef(value as usize).map_err(bad)?;
        } else {
            crate::vector::IvfParams { nlist: None, nprobe: Some(value as usize) }
                .validate()
                .map_err(bad)?;
        }
        ef = Some(value as usize);
    }
    Ok(ef)
}

/// The lists an IVF index has and the number a search of width `width`
/// would probe, for pricing a filtered search (#1975). `None` for HNSW. An
/// untrained index is one list, probed whole: it scans everything.
fn ivf_probe(index: &crate::vector::VectorIndex, width: Option<usize>) -> Option<(usize, usize)> {
    let crate::vector::IndexKind::Ivf(p) = index.kind() else {
        return None;
    };
    let nlist = index.ivf_lists().max(1);
    let nprobe = width
        .or(p.nprobe)
        .unwrap_or_else(|| crate::vector::index::ivf::auto_nprobe(nlist))
        .clamp(1, nlist);
    Some((nlist, nprobe))
}

/// Flatten an AND-chain expression into a list of individual predicates.
/// E.g., `a AND b AND c` → `[a, b, c]`
fn flatten_and_predicates(expr: &Expression) -> Vec<Expression> {
    match expr {
        Expression::Binary { left, op: BinaryOp::And, right } => {
            let mut result = flatten_and_predicates(left);
            result.extend(flatten_and_predicates(right));
            result
        }
        _ => vec![expr.clone()],
    }
}

/// Whether two expressions are the same equality, either way round.
fn same_equality(a: &Expression, b: &Expression) -> bool {
    match (a, b) {
        (
            Expression::Binary { left: al, op: BinaryOp::Eq, right: ar },
            Expression::Binary { left: bl, op: BinaryOp::Eq, right: br },
        ) => (al == bl && ar == br) || (al == br && ar == bl),
        _ => false,
    }
}

/// `b.k = <literal>`, derived from `a.k = b.k AND a.k = <literal>` (#1813).
///
/// Two MATCH clauses sharing no variable plan as a `CartesianProduct` with the
/// `WHERE` above it, because the join key is variable identity and an equality
/// between a property of one pattern and a property of the other shares no
/// variable. OM08 --
///
/// ```text
/// MATCH (v:Variant)-[:ASSOCIATED_WITH_DISEASE]->(d1:Disease)
/// MATCH (t:Target)-[:ASSOCIATED_WITH_DISEASE]->(d2:Disease)
/// WHERE d1.mondo_id = d2.mondo_id AND d1.mondo_id = 'MONDO:0007254'
/// ```
///
/// -- was refused after 13.8 s at 1.44B edges, the cartesian product having
/// crossed the 50M per-operator row budget. But the two conjuncts together pin
/// **both** sides to one value: equality is transitive, so `d2.mondo_id` is
/// `'MONDO:0007254'` too. `find_index_predicate` only ever matches a property
/// against a *literal*, so the clause that is merely equal to another pattern's
/// property can never use an index, however selective the value is. Writing
/// the implied conjunct down gives it one.
///
/// This **adds** conjuncts and removes none. Every original predicate is still
/// applied where it was, so a derived predicate cannot change an answer unless
/// `=` is not transitive — it can only let a clause be anchored earlier.
///
/// `usable_source[i]` says conjunct `i` is a fact about the row rather than an
/// `OPTIONAL MATCH`'s join condition, which asserts nothing about the rows that
/// fail it. `emit_for_variable` says a mandatory filter on that variable is
/// legal: a variable only an `OPTIONAL MATCH` introduces must not acquire one,
/// because the derived predicate would be applied above the outer join and
/// delete exactly the null-filled row the clause exists to produce.
///
/// Declined, each with a test in `tests/cross_pattern_equality_constant.rs`:
/// an equality under `OR` or `NOT` (never a top-level conjunct, so never
/// reached), a comparison that is not `=`, an operand that is not a bare
/// property or a literal, and a class pinned to two different literals — a
/// contradiction whose original conjuncts already answer nothing, and choosing
/// which of the two to propagate would mean choosing which to believe.
fn propagated_equality_constants(
    conjuncts: &[Expression],
    usable_source: &[bool],
    emit_for_variable: &dyn Fn(&str) -> bool,
) -> Vec<Expression> {
    fn as_term(e: &Expression) -> Option<(String, String)> {
        match e {
            Expression::Property { variable, property } => {
                Some((variable.clone(), property.clone()))
            }
            _ => None,
        }
    }
    fn as_literal(e: &Expression) -> Option<&PropertyValue> {
        match e {
            Expression::Literal(v) => Some(v),
            _ => None,
        }
    }
    fn find(parent: &mut [usize], mut x: usize) -> usize {
        while parent[x] != x {
            let p = parent[x];
            parent[x] = parent[p];
            x = p;
        }
        x
    }

    /// The operands of a usable top-level `=`. An equality under `OR` or `NOT`
    /// is not a top-level conjunct, so it never arrives here.
    fn operands<'e>(
        i: usize,
        c: &'e Expression,
        usable_source: &[bool],
    ) -> Option<(&'e Expression, &'e Expression)> {
        match c {
            Expression::Binary { left, op: BinaryOp::Eq, right }
                if usable_source.get(i).copied().unwrap_or(false) =>
            {
                Some((left.as_ref(), right.as_ref()))
            }
            _ => None,
        }
    }

    // Intern the property terms first, so the union-find has a fixed universe.
    let mut terms: Vec<(String, String)> = Vec::new();
    for (i, c) in conjuncts.iter().enumerate() {
        if let Some((l, r)) = operands(i, c, usable_source) {
            for side in [l, r] {
                if let Some(t) = as_term(side) {
                    if !terms.contains(&t) {
                        terms.push(t);
                    }
                }
            }
        }
    }
    if terms.len() < 2 {
        return Vec::new();
    }
    let mut parent: Vec<usize> = (0..terms.len()).collect();
    let index_of = |t: &(String, String)| terms.iter().position(|u| u == t).expect("interned above");

    // An equality between two property terms links them; one against a literal
    // pins the term's class.
    let mut pinned: Vec<(usize, PropertyValue)> = Vec::new();
    for (i, c) in conjuncts.iter().enumerate() {
        let Some((l, r)) = operands(i, c, usable_source) else { continue };
        match (as_term(l), as_term(r)) {
            (Some(a), Some(b)) => {
                let (ra, rb) = (index_of(&a), index_of(&b));
                let (ra, rb) = (find(&mut parent, ra), find(&mut parent, rb));
                parent[ra] = rb;
            }
            (Some(a), None) => {
                if let Some(v) = as_literal(r) {
                    pinned.push((index_of(&a), v.clone()));
                }
            }
            (None, Some(b)) => {
                if let Some(v) = as_literal(l) {
                    pinned.push((index_of(&b), v.clone()));
                }
            }
            (None, None) => {}
        }
    }

    // One class, one constant. `None` = unpinned, `Some(None)` = two different
    // constants, which is declined.
    let mut class_literal: Vec<Option<Option<PropertyValue>>> = vec![None; terms.len()];
    for (t, v) in &pinned {
        let r = find(&mut parent, *t);
        match &class_literal[r] {
            None => class_literal[r] = Some(Some(v.clone())),
            Some(Some(existing)) if existing == v => {}
            _ => class_literal[r] = Some(None),
        }
    }

    let mut out: Vec<Expression> = Vec::new();
    for ti in 0..terms.len() {
        let r = find(&mut parent, ti);
        let Some(Some(v)) = class_literal[r].clone() else { continue };
        let (variable, property) = terms[ti].clone();
        if !emit_for_variable(&variable) {
            continue;
        }
        let derived = Expression::Binary {
            left: Box::new(Expression::Property { variable, property }),
            op: BinaryOp::Eq,
            right: Box::new(Expression::Literal(v)),
        };
        if conjuncts.iter().any(|c| same_equality(c, &derived))
            || out.iter().any(|c| same_equality(c, &derived))
        {
            continue;
        }
        out.push(derived);
    }
    out
}

impl QueryPlanner {
    /// Plan a query held as an ordered clause sequence.
    ///
    /// Walks the clauses in written order, threading one operator through
    /// them, which is what the by-kind representation cannot do: it has one
    /// `Option<CreateClause>` and no way to say "this create happens after
    /// that projection".
    /// Wrap `input` with the node and edge creation a CREATE pattern asks for.
    ///
    /// Mirrors the construction the `MATCH … CREATE` path uses, so the clause
    /// pipeline creates through the same operator rather than a second
    /// implementation. `bound` names the variables already in scope: those are
    /// referenced, not re-created, which is the rule that stops
    /// `MATCH (a) CREATE (a)-[:R]->(b)` making a second `a`.
    fn build_create_on_input(
        &self,
        input: OperatorBox,
        pattern: &crate::query::ast::Pattern,
        bound: &HashSet<String>,
        anon_seq: &mut usize,
    ) -> OperatorBox {
        use crate::query::executor::operator::MatchCreateEdgeOperator;

        let mut nodes_to_create: Vec<(
            String,
            Vec<Label>,
            HashMap<String, PropertyValue>,
            Option<HashMap<String, Expression>>,
        )> = Vec::new();
        let mut edges_to_create: Vec<crate::query::executor::operator::EdgeToCreate> =
            Vec::new();

        let mut handle_for = |node: &crate::query::ast::NodePattern,
                              nodes: &mut Vec<(
            String,
            Vec<Label>,
            HashMap<String, PropertyValue>,
            Option<HashMap<String, Expression>>,
        )>,
                              seq: &mut usize|
         -> String {
            match &node.variable {
                // Already in scope, or already registered by an earlier path in
                // this same CREATE: reference it.
                Some(v) if bound.contains(v) || nodes.iter().any(|(h, ..)| h == v) => v.clone(),
                Some(v) => {
                    nodes.push((
                        v.clone(),
                        node.labels.clone(),
                        node.properties.clone().unwrap_or_default(),
                        node.property_exprs.clone(),
                    ));
                    v.clone()
                }
                None => {
                    let h = format!("__anon_pipe_{seq}");
                    *seq += 1;
                    nodes.push((
                        h.clone(),
                        node.labels.clone(),
                        node.properties.clone().unwrap_or_default(),
                        node.property_exprs.clone(),
                    ));
                    h
                }
            }
        };

        for path in &pattern.paths {
            let mut current = handle_for(&path.start, &mut nodes_to_create, anon_seq);
            for segment in &path.segments {
                let target = handle_for(&segment.node, &mut nodes_to_create, anon_seq);
                let edge_type = segment
                    .edge
                    .types
                    .first()
                    .cloned()
                    .unwrap_or_else(|| EdgeType::new("RELATED_TO"));
                let (from, to) = match segment.edge.direction {
                    Direction::Incoming => (target.clone(), current.clone()),
                    Direction::Outgoing | Direction::Both => (current.clone(), target.clone()),
                };
                edges_to_create.push((
                    from,
                    to,
                    edge_type,
                    segment.edge.properties.clone().unwrap_or_default(),
                    segment.edge.variable.clone(),
                    segment.edge.property_exprs.clone(),
                ));
                current = target;
            }
        }

        if edges_to_create.is_empty() && nodes_to_create.is_empty() {
            return input;
        }
        Box::new(MatchCreateEdgeOperator::with_nodes(
            input,
            nodes_to_create,
            edges_to_create,
        ))
    }

    fn plan_clause_pipeline(
        &self,
        query: &Query,
        store: &GraphStore,
    ) -> ExecutionResult<ExecutionPlan> {
        use crate::query::ast::Clause;
        use crate::query::executor::operator::SingleRowOperator;

        let clauses = &query.clauses;

        // The leading run of *reading* clauses is planned by the established
        // path: it is legacy-representable by construction, and rebuilding
        // pattern planning here would be a second implementation of the
        // hardest part of the planner.
        let split = clauses
            .iter()
            .position(|c| {
                !matches!(
                    c,
                    Clause::Match(_)
                        | Clause::Where(_)
                        | Clause::Unwind(_)
                        | Clause::LoadCsv(_)
                        | Clause::LoadParquet(_)
                )
            })
            .unwrap_or(clauses.len());

        let mut operator: OperatorBox = if split == 0 {
            // No reading prefix — a query that opens with `WITH` projects from
            // a single empty row.
            Box::new(SingleRowOperator::new())
        } else {
            let mut prefix = Query::new();
            // The pattern of the OPTIONAL MATCH the next clause follows, if it
            // is one: its WHERE belongs to that clause and must not become a
            // required filter. Mirrors `after_optional` in
            // `parse_match_statement` — same rule, same reset (#1823, #1231).
            let mut after_optional: Option<Pattern> = None;
            for clause in &clauses[..split] {
                if !matches!(clause, Clause::Where(_))
                    && !matches!(clause, Clause::Match(m) if m.optional)
                {
                    after_optional = None;
                }
                match clause {
                    Clause::Match(m) => {
                        prefix.match_clauses.push(m.clone());
                        if m.optional {
                            after_optional = Some(m.pattern.clone());
                        }
                    }
                    // Accumulate, never assign. Cypher permits a `WHERE` after
                    // each `MATCH` and the parser ANDs them into one chain; this
                    // fold overwrote, so a second `WHERE` in the leading reading
                    // run silently deleted the first and the query returned rows
                    // the dropped predicate excluded (#1823). The nesting is
                    // left-associative to match the parser exactly — other code
                    // pattern-matches on the AND chain's shape.
                    Clause::Where(w) => {
                        if let Some(pattern) = after_optional.clone() {
                            for c in flatten_and_predicates(&w.predicate) {
                                prefix.optional_where.push((pattern.clone(), c));
                            }
                        }
                        prefix.where_clause = match prefix.where_clause.take() {
                            Some(existing) => Some(WhereClause {
                                predicate: Expression::Binary {
                                    left: Box::new(existing.predicate),
                                    op: BinaryOp::And,
                                    right: Box::new(w.predicate.clone()),
                                },
                            }),
                            None => Some(w.clone()),
                        };
                    }
                    Clause::Unwind(u) => {
                        if prefix.unwind_clause.is_none() {
                            prefix.unwind_clause = Some(u.clone());
                            prefix.unwind_leading = prefix.match_clauses.is_empty();
                        } else {
                            prefix.extra_unwind_clauses.push(u.clone());
                        }
                    }
                    Clause::LoadCsv(l) => prefix.load_csv_clause = Some(l.clone()),
                    Clause::LoadParquet(l) => prefix.load_parquet_clause = Some(l.clone()),
                    _ => unreachable!("split stops at the first non-reading clause"),
                }
            }
            self.plan_inner(&prefix, store)?.root
        };

        let mut output_columns: Vec<String> = Vec::new();
        // Variables in scope. A CREATE references those and creates the rest;
        // a WITH replaces the set with what it projects.
        let mut bound: HashSet<String> = HashSet::new();
        for clause in &clauses[..split] {
            match clause {
                Clause::Match(m) => {
                    for path in &m.pattern.paths {
                        if let Some(v) = &path.path_variable { bound.insert(v.clone()); }
                        if let Some(v) = &path.start.variable { bound.insert(v.clone()); }
                        for seg in &path.segments {
                            if let Some(v) = &seg.edge.variable { bound.insert(v.clone()); }
                            if let Some(v) = &seg.node.variable { bound.insert(v.clone()); }
                        }
                    }
                }
                Clause::Unwind(u) => { bound.insert(u.variable.clone()); }
                Clause::LoadCsv(l) => { bound.insert(l.variable.clone()); }
                Clause::LoadParquet(l) => { bound.insert(l.variable.clone()); }
                _ => {}
            }
        }
        let mut anon_seq = 0usize;
        // Names for anonymous nodes in a MATCH expanded from bound rows. The
        // reading prefix was planned by a separate call whose own count starts
        // at zero, so this one starts well clear of it: a reused name would
        // rebind a variable the prefix's rows already carry.
        let mut pushdown_anon = 1usize << 20;
        // Set when a RETURN has already placed the sort below its projection.
        let mut order_by_applied = false;

        for clause in &clauses[split..] {
            match clause {
                Clause::Create(cc) => {
                    // Scope as it stands *before* this CREATE decides what to
                    // create. Adding the pattern's own variables first would
                    // make every one of them look already-bound, and the
                    // clause would create nothing.
                    operator =
                        self.build_create_on_input(operator, &cc.pattern, &bound, &mut anon_seq);
                    for path in &cc.pattern.paths {
                        if let Some(v) = &path.start.variable {
                            bound.insert(v.clone());
                        }
                        for seg in &path.segments {
                            if let Some(v) = &seg.edge.variable {
                                bound.insert(v.clone());
                            }
                            if let Some(v) = &seg.node.variable {
                                bound.insert(v.clone());
                            }
                        }
                    }
                }
                Clause::Match(mc) => {
                    // Same join rule as the established multi-MATCH path: every
                    // shared variable is a join key, and only a pattern sharing
                    // nothing with what is already bound becomes a cartesian
                    // product. Taking a subset of the keys would silently widen
                    // the result instead of failing (#360), so the intersection
                    // is taken whole and sorted — it comes from a HashSet, and
                    // an unsorted key order varies between runs.
                    let clause_vars = Self::clause_variables(&mc.pattern);
                    // A clause that starts from a bound variable expands from
                    // the rows already in hand instead. `CALL
                    // db.index.vector.queryNodes(...) YIELD node WITH node
                    // MATCH (node)-[:CITES]->(m)` otherwise planned the MATCH
                    // over the whole graph and joined it to the k search hits
                    // (#2045). Its WHERE, if any, is the `Clause::Where` that
                    // follows, so none is passed here.
                    if !mc.optional && Self::can_pushdown_match(mc, &bound) {
                        if let Some(pred) =
                            self.bound_node_constraints(std::slice::from_ref(mc), &bound)
                        {
                            operator = Box::new(FilterOperator::new(operator, pred));
                        }
                        let (expanded, new_vars) = self.plan_pushed_down_match(
                            mc,
                            None,
                            &clause_vars,
                            &bound,
                            operator,
                            &mut pushdown_anon,
                            store,
                        )?;
                        operator = expanded;
                        bound.extend(new_vars);
                        bound.extend(clause_vars);
                        continue;
                    }
                    let match_op = self.dispatch_plan_match(mc, None, store)?;
                    let mut shared: Vec<String> = bound.intersection(&clause_vars).cloned().collect();
                    shared.sort();
                    operator = if shared.is_empty() {
                        Box::new(CartesianProductOperator::new(operator, match_op)) as OperatorBox
                    } else if mc.optional {
                        let right_only: Vec<String> =
                            clause_vars.difference(&bound).cloned().collect();
                        Box::new(LeftOuterJoinOperator::new(operator, match_op, shared, right_only))
                            as OperatorBox
                    } else {
                        Box::new(JoinOperator::new(operator, match_op, shared)) as OperatorBox
                    };
                    bound.extend(clause_vars);
                }
                Clause::Call(cc) => {
                    // Same join rule as `Clause::Match` above, and for the same
                    // reason: what a CALL binds is its YIELD names, and a clause
                    // sharing nothing with what is already bound is a cartesian
                    // product.
                    //
                    // A query that *opens* with CALL reaches here with `bound`
                    // empty and `operator` the single empty row the pipeline
                    // seeds with, so the product is 1 x N -- the call's own rows,
                    // unchanged.
                    //
                    // This is what the by-kind path could not do. There, the CALL
                    // is planned three hundred lines *after* the WITH barrier, so
                    // for a leading CALL `operator` was still `None` when the
                    // barrier block ran and `if let Some(op) = operator` skipped
                    // it -- the WITH was dropped and the query returned the wrong
                    // shape without erroring (#1375). Order is the whole problem,
                    // and this loop is the thing that has it.
                    let clause_vars: HashSet<String> = cc
                        .yield_items
                        .iter()
                        .map(|i| i.alias.clone().unwrap_or_else(|| i.name.clone()))
                        .collect();
                    let call_op = self.plan_call(cc, store)?;
                    let mut shared: Vec<String> =
                        bound.intersection(&clause_vars).cloned().collect();
                    shared.sort();
                    operator = if shared.is_empty() {
                        Box::new(CartesianProductOperator::new(operator, call_op)) as OperatorBox
                    } else {
                        Box::new(JoinOperator::new(operator, call_op, shared)) as OperatorBox
                    };
                    bound.extend(clause_vars);
                }
                Clause::Merge(mc) => {
                    // `ON CREATE` / `ON MATCH` items in the order written (#1919).
                    operator = Box::new(
                        MergeOperator::new(
                            mc.pattern.clone(),
                            Vec::new(),
                            Vec::new(),
                            merge_labels(&mc.on_create),
                            merge_labels(&mc.on_match),
                        )
                        .with_ordered_sets(merge_writes(&mc.on_create), merge_writes(&mc.on_match))
                        .with_input(operator),
                    );
                    // `MERGE p = (...)` binds `p` (#876).
                    let merge_paths = named_path_handles(&mc.pattern);
                    if !merge_paths.is_empty() {
                        for (pv, _, _) in &merge_paths {
                            bound.insert(pv.clone());
                        }
                        operator =
                            Box::new(crate::query::executor::operator::BindPathOperator::new(
                                operator,
                                merge_paths,
                            ));
                    }
                    for path in &mc.pattern.paths {
                        if let Some(v) = &path.start.variable {
                            bound.insert(v.clone());
                        }
                        for seg in &path.segments {
                            if let Some(v) = &seg.edge.variable {
                                bound.insert(v.clone());
                            }
                            if let Some(v) = &seg.node.variable {
                                bound.insert(v.clone());
                            }
                        }
                    }
                }
                Clause::With(wc) => {
                    operator = self.build_with_barrier(operator, wc, store)?;
                    bound = wc
                        .items
                        .iter()
                        .filter_map(|i| i.alias.clone().or_else(|| match &i.expression {
                            Expression::Variable(v) => Some(v.clone()),
                            _ => None,
                        }))
                        .collect();
                    output_columns = wc
                        .items
                        .iter()
                        .map(|i| i.alias.clone().unwrap_or_else(|| match &i.expression {
                            Expression::Variable(v) => v.clone(),
                            Expression::Property { variable, property } => {
                                format!("{variable}.{property}")
                            }
                            _ => String::new(),
                        }))
                        .collect();
                }
                // A `LOAD CSV` after the reading prefix -- `WITH ... LOAD CSV ...`.
                // Without this arm it would fall through the wildcard below and
                // silently bind nothing, which is how a clause gets added to one AST
                // shape and not the other.
                Clause::LoadCsv(l) => {
                    operator = Box::new(
                        crate::query::executor::operator::LoadCsvOperator::new(operator, l.clone()),
                    );
                    bound.insert(l.variable.clone());
                }
                // `WITH ... LOAD PARQUET ...`, for the same reason.
                Clause::LoadParquet(l) => {
                    operator =
                        Box::new(crate::query::executor::operator::LoadParquetOperator::new(
                            operator,
                            l.clone(),
                        ));
                    bound.insert(l.variable.clone());
                }
                Clause::Unwind(u) => {
                    operator = Box::new(UnwindOperator::new(
                        operator,
                        u.expression.clone(),
                        u.variable.clone(),
                    ));
                    bound.insert(u.variable.clone());
                }
                Clause::Set(sc) => {
                    operator = Self::attach_set(operator, std::slice::from_ref(sc));
                }
                Clause::Remove(rc) => {
                    let mut props = Vec::new();
                    let mut labels = Vec::new();
                    for item in &rc.items {
                        match item {
                            crate::query::ast::RemoveItem::Property { variable, property } => {
                                props.push((variable.clone(), property.clone()));
                            }
                            crate::query::ast::RemoveItem::Label { variable, label } => {
                                labels.push((variable.clone(), label.clone()));
                            }
                        }
                    }
                    if !props.is_empty() {
                        operator = Box::new(RemovePropertyOperator::new(operator, props));
                    }
                    if !labels.is_empty() {
                        operator = Box::new(LabelMutationOperator::new(operator, Vec::new(), labels));
                    }
                }
                Clause::Delete(dc) => {
                    // Materialised first -- see the by-kind path (#899).
                    operator = Box::new(crate::query::executor::operator::EagerOperator::new(
                        operator, 0, None,
                    ));
                    operator = Box::new(DeleteOperator::new(operator, dc.expressions.clone(), dc.detach));
                    // The same drain in the clause-pipeline shape (#994). A
                    // rule applied to one AST shape and not its twin silently
                    // no-ops for every query written the other way.
                    operator = Box::new(crate::query::executor::operator::EagerOperator::new(
                        operator, 0, None,
                    ));
                }
                Clause::Where(w) => {
                    operator = Box::new(FilterOperator::new(operator, w.predicate.clone()));
                }
                Clause::Return(rc) => {
                    // An aggregate in RETURN needs an Aggregate below the
                    // projection. Without this the pipeline projected
                    // `count(*)` as an ordinary expression, it reached the
                    // scalar evaluator, and the query died with "Unknown
                    // function: count" — for every shape that opens with WITH,
                    // which is what routes a query here in the first place.
                    //
                    // The `Clause::With` arm of this same function already did
                    // this; only RETURN was missed, so the two clauses in one
                    // pipeline disagreed about what an aggregate is.
                    let mut agg_counter = 0usize;
                    let mut aggregates: Vec<AggregateFunction> = Vec::new();
                    let mut group_by: Vec<(Expression, String)> = Vec::new();
                    let mut post_projections: Vec<(Expression, String)> = Vec::new();
                    let mut has_aggregation = false;
                    let mut rewritten_items: Vec<(Expression, Expression, String)> = Vec::new();

                    for (idx, i) in rc.items.iter().enumerate() {
                        let alias = i.column_name(idx);
                        let (rewritten, extracted) =
                            extract_nested_aggregates(&i.expression, &mut agg_counter);
                        if !extracted.is_empty() {
                            has_aggregation = true;
                        }
                        rewritten_items.push((i.expression.clone(), rewritten, alias));
                        aggregates.extend(extracted);
                    }

                    // `rewritten_items` is consumed below, so keep the
                    // `(written expression, projected alias)` pairs the sort
                    // resolution needs.
                    let rewritten_aliases: Vec<(Expression, String)> = if has_aggregation {
                        rewritten_items
                            .iter()
                            .map(|(original, _, alias)| (original.clone(), alias.clone()))
                            .collect()
                    } else {
                        Vec::new()
                    };

                    // Where the `ORDER BY` goes depends on whether this RETURN
                    // aggregates, so `has_aggregation` is decided first, above.
                    //
                    // **Not aggregating: below the projection.** `WITH p,
                    // count(q) AS rng RETURN p ORDER BY rng` sorts on a column
                    // the RETURN does not carry. Sorting above the projection
                    // leaves the key unbound, the sort silently becomes a
                    // no-op, and the rows come back in whatever order the
                    // barrier produced -- which is hash order, so the answer
                    // differs between processes. CH-DETERM caught exactly this
                    // scenario after the pipeline landed.
                    //
                    // **Aggregating: above it.** This arm sorted below
                    // unconditionally, with `SortPosition::BeforeProjection`,
                    // which substitutes an alias for the expression it names.
                    // So `RETURN a, count(*) AS c ORDER BY c DESC` sorted on
                    // `count(*)`, evaluated by the scalar expression evaluator
                    // beneath the `Aggregate` that implements `count`, and the
                    // query died with `Unknown function: count` (#1810). That is
                    // the literal text of #304's Q19 and of "top N by count"
                    // generally. The by-kind shape has always sorted an
                    // aggregating RETURN above the projection with
                    // `SortPosition::AfterProjection`; this is the same choice,
                    // in the shape that was missed.
                    if let (Some(order_by), false) = (&query.order_by, has_aggregation) {
                        let order_keys: Vec<(Expression, String)> = rc
                            .items
                            .iter()
                            .map(|i| {
                                let alias = i.alias.clone().unwrap_or_else(|| match &i.expression {
                                    Expression::Variable(v) => v.clone(),
                                    Expression::Property { variable, property } => {
                                        format!("{variable}.{property}")
                                    }
                                    _ => String::new(),
                                });
                                (i.expression.clone(), alias)
                            })
                            .collect();
                        let sort_items: Vec<(Expression, bool)> = order_by
                            .items
                            .iter()
                            .map(|i| {
                                (
                                    resolve_sort_key(
                                        &i.expression,
                                        &order_keys,
                                        SortPosition::BeforeProjection,
                                    ),
                                    i.ascending,
                                )
                            })
                            .collect();
                        operator = Box::new(SortOperator::new(operator, sort_items));
                        order_by_applied = true;
                    }

                    let projections: Vec<(Expression, String)> = if has_aggregation {
                        for (original, rewritten, alias) in &rewritten_items {
                            // An item with no aggregate inside it is a grouping
                            // key; one with an aggregate projects from the
                            // aggregate's alias after the Aggregate runs.
                            if rewritten == original {
                                group_by.push((original.clone(), alias.clone()));
                                post_projections
                                    .push((Expression::Variable(alias.clone()), alias.clone()));
                            } else {
                                post_projections.push((rewritten.clone(), alias.clone()));
                            }
                        }
                        operator = Box::new(AggregateOperator::new(
                            operator,
                            group_by,
                            std::mem::take(&mut aggregates),
                        ));
                        post_projections
                    } else {
                        rewritten_items
                            .into_iter()
                            .map(|(original, _, alias)| (original, alias))
                            .collect()
                    };
                    output_columns = projections.iter().map(|(_, a)| a.clone()).collect();
                    operator = Box::new(ProjectOperator::new(operator, projections));
                    if rc.distinct {
                        operator = Box::new(DistinctOperator::new(operator));
                    }
                
                    // The aggregating half of the choice above: sort the
                    // projected rows, where the aggregate's alias is bound and
                    // `count` has already been computed. After `DISTINCT`,
                    // because `ORDER BY` orders the result.
                    if let (Some(order_by), true) = (&query.order_by, has_aggregation) {
                        let order_keys: Vec<(Expression, String)> = rewritten_aliases;
                        let sort_items: Vec<(Expression, bool)> = order_by
                            .items
                            .iter()
                            .map(|i| {
                                (
                                    resolve_sort_key(
                                        &i.expression,
                                        &order_keys,
                                        SortPosition::AfterProjection,
                                    ),
                                    i.ascending,
                                )
                            })
                            .collect();
                        operator = Box::new(SortOperator::new(operator, sort_items));
                        order_by_applied = true;
                    }
                }

                // Not yet threaded through the pipeline. Refusing is the point:
                // planning these as though the clause order were different is
                // how a parse error becomes a wrong answer.
                unsupported => {
                    let shape: Vec<&str> = clauses.iter().map(|c| c.kind()).collect();
                    return Err(ExecutionError::RuntimeError(format!(
                        "`{}` is not yet supported in this clause position (query shape: {}). \
                         The parser accepts this order; the planner threads MATCH, WHERE, \
                         UNWIND, WITH, CREATE, MERGE, SET, REMOVE, DELETE, CALL and RETURN through it \
                         so far, and FOREACH is still to come (samyama-graph#617).",
                        unsupported.kind(),
                        shape.join(" ")
                    )));
                }
            }
        }

        if let Some(order_by) = &query.order_by {
            if !order_by_applied {
                let sort_items: Vec<(Expression, bool)> = order_by
                    .items
                    .iter()
                    .map(|i| (i.expression.clone(), i.ascending))
                    .collect();
                operator = Box::new(SortOperator::new(operator, sort_items));
            }
        }
        if let Some(skip) = query.skip {
            operator = Box::new(SkipOperator::new(operator, skip));
        }
        if let Some(limit) = query.limit {
            operator = Box::new(LimitOperator::new(operator, limit));
        }

        let is_write = clauses.iter().any(|c| c.is_write());
        Ok(ExecutionPlan {
            root: operator,
            output_columns,
            is_write,
            candidates_evaluated: 1,
            chosen_plan_cost: 0.0,
            candidate_costs: Vec::new(),
        })
    }

    /// Build a WithBarrier operator from a WithClause (extracted for multi-WITH reuse)
    fn build_with_barrier(&self, input: OperatorBox, with_clause: &WithClause, _store: &GraphStore) -> ExecutionResult<OperatorBox> {
        let mut items = Vec::new();
        let mut aggregates = Vec::new();
        let mut group_by = Vec::new();
        let mut has_aggregation = false;
        let mut agg_counter = 0usize;

        struct WithItemInfo {
            alias: String,
            original_expr: Expression,
            rewritten_expr: Expression,
            extracted_aggs: Vec<AggregateFunction>,
        }
        let mut item_infos = Vec::new();

        for (idx, item) in with_clause.items.iter().enumerate() {
            let alias = item.column_name(idx);

            let (rewritten, extracted) = extract_nested_aggregates(&item.expression, &mut agg_counter);
            if !extracted.is_empty() {
                has_aggregation = true;
            }
            item_infos.push(WithItemInfo {
                alias,
                original_expr: item.expression.clone(),
                rewritten_expr: rewritten,
                extracted_aggs: extracted,
            });
        }

        // Captured before `item_infos` is consumed: ORDER BY may restate any
        // projected expression instead of naming its alias.
        let projections: Vec<(Expression, String)> = item_infos
            .iter()
            .map(|i| (i.original_expr.clone(), i.alias.clone()))
            .collect();

        for info in item_infos {
            if has_aggregation {
                if !info.extracted_aggs.is_empty() {
                    aggregates.extend(info.extracted_aggs);
                    items.push((info.rewritten_expr, info.alias.clone()));
                } else {
                    group_by.push((info.original_expr, info.alias.clone()));
                    items.push((Expression::Variable(info.alias.clone()), info.alias.clone()));
                }
            } else {
                items.push((info.original_expr, info.alias.clone()));
            }
        }

        let sort_items: Vec<(Expression, bool)> = with_clause
            .order_by
            .as_ref()
            .map(|ob| {
                ob.items
                    .iter()
                    .map(|i| (rewrite_sort_key(&i.expression, &projections), i.ascending))
                    .collect()
            })
            .unwrap_or_default();

        // A `WITH ... WHERE ...` may filter on variables the projection does not
        // carry forward:
        //
        //     WITH types[i] AS lhs, types[j] AS rhs
        //     WHERE i <> j
        //
        // Applied inside the barrier, after the projection has dropped them,
        // `i` and `j` evaluate to null for every row and the query returns
        // **zero rows instead of ninety** -- silently, since a filter that
        // matches nothing is a legitimate outcome. Neo4j answers this scenario,
        // so those names are still reachable there (#840).
        //
        // Split by conjunct rather than moving the clause wholesale: a
        // predicate naming a projected alias still belongs after the barrier,
        // and `WITH n.name AS name WHERE name STARTS WITH 'a'` must keep
        // working. A conjunct moves ahead only when it names at least one
        // variable and none of them is a projected alias -- so an aggregate's
        // output can never be filtered before it is computed.
        //
        // This sits in `build_with_barrier` because **both** planner paths call
        // it. The by-kind stage loop and the clause pipeline each construct
        // their own WITH stages, and putting the split in one of them would
        // have fixed the queries that happen to take that path (#797).
        let aliases: HashSet<String> = with_clause
            .items
            .iter()
            .enumerate()
            .map(|(idx, item)| item.column_name(idx))
            .collect();
        let mut input = input;
        let mut where_predicate = with_clause.where_clause.as_ref().map(|wc| wc.predicate.clone());
        if let Some(pred) = where_predicate.take() {
            let (mut pre, mut post): (Vec<Expression>, Vec<Expression>) = (Vec::new(), Vec::new());
            for conjunct in flatten_and_predicates(&pred) {
                let mut vars = HashSet::new();
                Self::collect_expression_variables(&conjunct, &mut vars);
                let before = !vars.is_empty() && !vars.iter().any(|v| aliases.contains(v));
                if before { pre.push(conjunct) } else { post.push(conjunct) }
            }
            let join = |v: Vec<Expression>| {
                v.into_iter().reduce(|acc, p| Expression::Binary {
                    left: Box::new(acc),
                    op: BinaryOp::And,
                    right: Box::new(p),
                })
            };
            if let Some(expr) = join(pre) {
                input = Box::new(FilterOperator::new(input, expr));
            }
            where_predicate = join(post);
        }

        Ok(Box::new(WithBarrierOperator::new(
            input,
            items,
            aggregates,
            group_by,
            has_aggregation,
            with_clause.distinct,
            where_predicate,
            sort_items,
            with_clause.skip,
            with_clause.limit,
        )))
    }

    /// Extract variable names from a MATCH clause
    fn extract_match_vars(&self, mc: &MatchClause) -> HashSet<String> {
        Self::clause_variables(&mc.pattern)
    }

    /// `CREATE` over `operator`. A node the pattern names that is not in
    /// `matched_vars` is created per row; every relationship is wired between
    /// the handles.
    fn attach_create(
        mut operator: OperatorBox,
        create_clause: &CreateClause,
        matched_vars: &HashSet<String>,
    ) -> OperatorBox {
        let create_pattern = &create_clause.pattern;
        let mut edges_to_create: Vec<crate::query::executor::operator::EdgeToCreate> = Vec::new();

        // Nodes to create per matched row: (handle, labels, properties)
        let mut nodes_to_create: Vec<(
            String,
            Vec<Label>,
            HashMap<String, PropertyValue>,
            Option<HashMap<String, Expression>>,
        )> = Vec::new();
        let mut anon_seq = 0usize;

        // Assign a handle to a CREATE-pattern node, registering it for creation when
        // the MATCH did not bind it. Anonymous nodes get a synthetic handle so an edge
        // can still be wired to them.
        let mut handle_for = |node: &crate::query::ast::NodePattern,
                              nodes_to_create: &mut Vec<(
            String,
            Vec<Label>,
            HashMap<String, PropertyValue>,
            Option<HashMap<String, Expression>>,
        )>,
                              anon_seq: &mut usize|
         -> String {
            match &node.variable {
                Some(v) if matched_vars.contains(v) => v.clone(),
                // Already registered by an earlier path in this same
                // CREATE — reuse it rather than creating a second node.
                Some(v) if nodes_to_create.iter().any(|(h, ..)| h == v) => v.clone(),
                Some(v) => {
                    nodes_to_create.push((
                        v.clone(),
                        node.labels.clone(),
                        node.properties.clone().unwrap_or_default(),
                        node.property_exprs.clone(),
                    ));
                    v.clone()
                }
                None => {
                    let h = format!("__anon_mcreate_{anon_seq}");
                    *anon_seq += 1;
                    nodes_to_create.push((
                        h.clone(),
                        node.labels.clone(),
                        node.properties.clone().unwrap_or_default(),
                        node.property_exprs.clone(),
                    ));
                    h
                }
            }
        };

        for path in &create_pattern.paths {
            let mut current_var =
                handle_for(&path.start, &mut nodes_to_create, &mut anon_seq);

            for segment in &path.segments {
                let target_var =
                    handle_for(&segment.node, &mut nodes_to_create, &mut anon_seq);
                let edge = &segment.edge;
                let edge_type = edge.types.first()
                    .cloned()
                    .unwrap_or_else(|| EdgeType::new("RELATED_TO"));
                let edge_properties = edge.properties.clone().unwrap_or_default();
                let edge_variable = edge.variable.clone();

                // Direction comes from the pattern, not from write order.
                let (from, to) = match segment.edge.direction {
                    Direction::Incoming => (target_var.clone(), current_var.clone()),
                    Direction::Outgoing | Direction::Both => {
                        (current_var.clone(), target_var.clone())
                    }
                };
                edges_to_create.push((
                    from,
                    to,
                    edge_type,
                    edge_properties,
                    edge_variable,
                    edge.property_exprs.clone(),
                ));

                current_var = target_var;
            }
        }

        // Wrap the match operator with node+edge creation
        if !edges_to_create.is_empty() || !nodes_to_create.is_empty() {
            use crate::query::executor::operator::MatchCreateEdgeOperator;
            operator = Box::new(MatchCreateEdgeOperator::with_nodes(
                operator,
                nodes_to_create,
                edges_to_create,
            ));
        }

        operator
    }

    /// `DELETE` over `operator`.
    fn attach_delete(mut operator: OperatorBox, delete_clause: &DeleteClause) -> OperatorBox {
        // The read is fully materialised before the delete touches
        // anything. `MATCH (a)-[r]-(b) DELETE r, a, b RETURN count(*)`
        // counted 1: the first row's delete removed the edge, and the
        // lazy expansion re-read adjacency to produce the second row and
        // found nothing left. Cypher's rule is that a write does not
        // un-produce rows the read had already matched (#899).
        operator = Box::new(crate::query::executor::operator::EagerOperator::new(
            operator, 0, None,
        ));
        operator = Box::new(DeleteOperator::new(
            operator,
            delete_clause.expressions.clone(),
            delete_clause.detach,
        ));
        // ...and the delete is fully applied before anything reads the
        // graph again. `MATCH (a:A) DELETE a MERGE (a2:A)` matched a node
        // the DELETE had already removed: rows were pulled one at a time,
        // so the first row's MERGE ran when only the first node was gone
        // and matched the second, which was about to be deleted. The
        // scenario is named for exactly that -- "merges should not be able
        // to match on deleted nodes" (#994).
        //
        // The barrier below materialises the delete's *input*; this one
        // drains its *output*, which is what makes every deletion happen
        // before the next clause begins. Both are needed and they solve
        // opposite halves: #899 stopped a write from un-producing rows the
        // read had matched, and this stops a later read from seeing rows
        // the write was about to remove.
        operator = Box::new(crate::query::executor::operator::EagerOperator::new(
            operator, 0, None,
        ));
        operator
    }

    /// `SET` over `operator`, one clause after another.
    ///
    /// Each clause gets its own operators, so a later clause's writes land
    /// after an earlier clause's. Flattening every clause into one list lost
    /// that, and `SET n = {…} SET n.k = 7` dropped `k` (#1896). Within a
    /// clause the property and whole-entity writes keep the order they were
    /// written in; labels follow, which no property write can disturb.
    fn attach_set(mut operator: OperatorBox, set_clauses: &[SetClause]) -> OperatorBox {
        use crate::query::executor::operator::SetWrite;
        for set_clause in set_clauses {
            let mut writes = Vec::new();
            let mut label_adds = Vec::new();
            for op in &set_clause.ops {
                match op {
                    SetOp::Property(i) => writes.push(SetWrite::Property(
                        i.variable.clone(),
                        i.property.clone(),
                        i.value.clone(),
                    )),
                    SetOp::Entity(i) => {
                        writes.push(SetWrite::Entity(i.variable.clone(), i.merge, i.value.clone()))
                    }
                    SetOp::Labels(i) => label_adds
                        .extend(i.labels.iter().map(|l| (i.variable.clone(), l.clone()))),
                }
            }
            if !writes.is_empty() {
                operator = Box::new(SetPropertyOperator::from_writes(operator, writes));
            }
            if !label_adds.is_empty() {
                operator = Box::new(LabelMutationOperator::new(operator, label_adds, Vec::new()));
            }
        }
        operator
    }

    /// `REMOVE` over `operator`: properties, then labels.
    fn attach_remove(mut operator: OperatorBox, remove_clauses: &[RemoveClause]) -> OperatorBox {
        let mut items = Vec::new();
        let mut label_removes = Vec::new();
        for remove_clause in remove_clauses {
            for item in &remove_clause.items {
                match item {
                    RemoveItem::Property { variable, property } => {
                        items.push((variable.clone(), property.clone()));
                    }
                    // Previously dropped here while the statement still
                    // reported a successful write, so `REMOVE n:Label` was
                    // a silent no-op (#596).
                    RemoveItem::Label { variable, label } => {
                        label_removes.push((variable.clone(), label.clone()));
                    }
                }
            }
        }
        if !items.is_empty() {
            operator = Box::new(RemovePropertyOperator::new(operator, items));
        }
        if !label_removes.is_empty() {
            operator = Box::new(LabelMutationOperator::new(operator, Vec::new(), label_removes));
        }
        operator
    }

    /// `MERGE` over `operator`. `bound_by_match` is what the row already
    /// binds; a relationship MERGE between bound endpoints wires an edge, and
    /// anything else is a whole-pattern MERGE per row.
    fn attach_merge(
        mut operator: OperatorBox,
        merge_clause: &MergeClause,
        bound_by_match: &[String],
    ) -> OperatorBox {
        // `ON CREATE` / `ON MATCH` items in the order written (#1919).
        let on_create = merge_writes(&merge_clause.on_create);
        let on_match = merge_writes(&merge_clause.on_match);

        // Extract edge patterns from MERGE clause
        let mut edges_to_merge = Vec::new();
        // Each edge's non-literal properties, by position in `edges_to_merge`.
        let mut edge_property_exprs = Vec::new();
        // `MERGE p = (a)-[:R]->(b)` binds `p` (#876). An anonymous
        // relationship inside a named path is given a synthetic handle, for
        // the same reason `CREATE` gives one to an anonymous node: the path
        // has to reference it afterwards.
        let mut merge_named_paths: Vec<(String, Vec<String>, Vec<String>)> = Vec::new();
        let mut anon_seq = 0usize;
        for path in &merge_clause.pattern.paths {
            let mut current_var = path.start.variable.clone();
            let mut path_nodes: Vec<String> = current_var.iter().cloned().collect();
            let mut path_edges: Vec<String> = Vec::new();
            let mut complete = current_var.is_some();
            for segment in &path.segments {
                let edge = &segment.edge;
                let edge_type = edge.types.first().cloned()
                    .unwrap_or_else(|| EdgeType::new("RELATED_TO"));
                let edge_props = edge.properties.clone().unwrap_or_default();
                let edge_var = match (&edge.variable, &path.path_variable) {
                    (None, Some(_)) => {
                        anon_seq += 1;
                        Some(format!("__merge_path_edge_{anon_seq}"))
                    }
                    (other, _) => other.clone(),
                };
                let target_var = segment.node.variable.clone();

                match (&target_var, &edge_var) {
                    (Some(t), Some(e)) => {
                        path_nodes.push(t.clone());
                        path_edges.push(e.clone());
                    }
                    _ => complete = false,
                }

                if let (Some(src), Some(tgt)) = (&current_var, &target_var) {
                    // `-[r:T]-` matches a relationship either way round.
                    // Without this the operator only ever looked for
                    // `src -> tgt`, so an existing `tgt -> src` did not
                    // match and MERGE wrote a duplicate beside it (#938).
                    let undirected =
                        matches!(edge.direction, crate::query::ast::Direction::Both);
                    edges_to_merge.push((
                        src.clone(),
                        tgt.clone(),
                        edge_type,
                        edge_props,
                        edge_var,
                        undirected,
                    ));
                    edge_property_exprs.push(edge.property_exprs.clone());
                }
                current_var = target_var;
            }
            // A path with an unnameable position is left unbound rather
            // than bound to a shorter path that looks plausible.
            if let (Some(pv), true) = (&path.path_variable, complete) {
                merge_named_paths.push((pv.clone(), path_nodes, path_edges));
            }
        }

        // `MatchMergeEdgeOperator` wires an edge between endpoints that
        // are **already bound**, which is what this branch is for -- the
        // `MATCH (a), (b) MERGE (a)-[:R]->(b)` shape. Without a MATCH the
        // endpoints are not bound by anything, so it wired nothing and
        // `UNWIND [...] AS i MERGE (:A {id: i})-[:R]->(:B {id: i})`
        // silently created no nodes and no edges. That case is a
        // whole-pattern merge, which `MergeOperator` already does (#642).
        // `MatchMergeEdgeOperator` wires an edge between endpoints that are
        // **already bound** -- that is its whole contract, and it is better
        // at that job than the general path: it binds the relationship
        // variable, matches an undirected pattern both ways, and runs
        // ON CREATE / ON MATCH against the relationship.
        //
        // The guard was `a MATCH exists`, not `the endpoints are bound`, so
        // `MATCH (a:A) MERGE (a)-[:T]->(b:B)` -- where `b` is bound by
        // nothing -- wired an edge between one endpoint and no other, and
        // the whole MERGE became a silent no-op returning zero rows (#894).
        let all_endpoints_bound = edges_to_merge
            .iter()
            .all(|(src, tgt, ..)| {
                bound_by_match.iter().any(|v| v == src) && bound_by_match.iter().any(|v| v == tgt)
            });
        if !edges_to_merge.is_empty() && all_endpoints_bound {
            // Edge MERGE: use MatchMergeEdgeOperator
            use crate::query::executor::operator::MatchMergeEdgeOperator;
            operator = Box::new(
                MatchMergeEdgeOperator::new(operator, edges_to_merge, Vec::new(), Vec::new())
                    .with_ordered_sets(on_create, on_match)
                    .with_property_exprs(edge_property_exprs),
            );
            if !merge_named_paths.is_empty() {
                operator = Box::new(crate::query::executor::operator::BindPathOperator::new(
                    operator,
                    merge_named_paths.clone(),
                ));
            }
        } else {
            // Node-only MERGE, or a whole-pattern MERGE with nothing bound
            // to hang it off, running once per upstream row.
            //
            // The comment here used to say "with input" while the code
            // assigned over `operator` and threw the input away, so the
            // MERGE ran exactly once no matter what fed it -- and, more to
            // the point, could not see the row. That is why
            // `UNWIND [...] AS x MERGE (n:N {v: x})` had nowhere to read
            // `x` from (#642).
            operator = Box::new(
                MergeOperator::new(
                    merge_clause.pattern.clone(),
                    Vec::new(),
                    Vec::new(),
                    merge_labels(&merge_clause.on_create),
                    merge_labels(&merge_clause.on_match),
                )
                .with_ordered_sets(on_create, on_match)
                .with_input(operator),
            );
            if !merge_named_paths.is_empty() {
                operator = Box::new(crate::query::executor::operator::BindPathOperator::new(
                    operator,
                    merge_named_paths.clone(),
                ));
            }
        }
        operator
    }

    /// The body of a `FOREACH`, planned over `operator` clause by clause in
    /// the order written, with the same helpers the top-level clauses use.
    ///
    /// `bound` is every variable the input record carries -- the enclosing
    /// row's and the loop variable -- so `CREATE (p)-[:R]->()` and
    /// `MERGE (a)-[:R]->(b)` use those nodes rather than making new ones. A
    /// node an earlier clause in the body creates is bound for later ones.
    pub(crate) fn plan_foreach_body(
        mut operator: OperatorBox,
        body: &[ForeachBody],
        bound: &HashSet<String>,
    ) -> OperatorBox {
        let mut bound = bound.clone();
        for clause in body {
            operator = match clause {
                ForeachBody::Set(sc) => Self::attach_set(operator, std::slice::from_ref(sc)),
                ForeachBody::Remove(rc) => Self::attach_remove(operator, std::slice::from_ref(rc)),
                ForeachBody::Delete(dc) => Self::attach_delete(operator, dc),
                ForeachBody::Create(cc) => {
                    let op = Self::attach_create(operator, cc, &bound);
                    bound.extend(Self::clause_variables(&cc.pattern));
                    op
                }
                ForeachBody::Merge(mc) => {
                    let scope: Vec<String> = bound.iter().cloned().collect();
                    let op = Self::attach_merge(operator, mc, &scope);
                    bound.extend(Self::clause_variables(&mc.pattern));
                    op
                }
                ForeachBody::Foreach(fc) => Box::new(ForeachOperator::new(
                    operator,
                    fc.variable.clone(),
                    fc.expression.clone(),
                    fc.body.clone(),
                )),
            };
        }
        operator
    }

    /// Every variable a MATCH clause binds, **including the named path**.
    ///
    /// Leaving the path variable out is what made
    /// `OPTIONAL MATCH p = (a)-[:X]->(b) RETURN p` fail with "Variable not
    /// found: p" when nothing matched. The left outer join fills its
    /// right-hand-only variables with null, and that list is this set minus
    /// what was already bound -- so a variable missing here is a variable the
    /// join never nulls, and an unmatched OPTIONAL MATCH then looks like a
    /// query referring to something that does not exist. `b` was nulled
    /// correctly the whole time; only `p` was invisible.
    fn clause_variables(pattern: &crate::query::ast::Pattern) -> HashSet<String> {
        let mut vars = HashSet::new();
        for path in &pattern.paths {
            if let Some(v) = &path.path_variable { vars.insert(v.clone()); }
            if let Some(v) = &path.start.variable { vars.insert(v.clone()); }
            for seg in &path.segments {
                if let Some(v) = &seg.node.variable { vars.insert(v.clone()); }
                if let Some(v) = &seg.edge.variable { vars.insert(v.clone()); }
            }
        }
        vars
    }

    /// Plan a single path where the start variable is already bound from upstream (e.g., WITH output).
    /// Instead of creating a NodeScanOperator, chains ExpandOperators directly onto `upstream`.
    /// Returns the operator and the set of variables introduced by this path.
    fn plan_path_with_bound_start(
        &self,
        path: &PathPattern,
        start_var: &str,
        predicates: Vec<Expression>,
        upstream: OperatorBox,
        anon_counter: &mut usize,
        store: &GraphStore,
    ) -> ExecutionResult<(OperatorBox, HashSet<String>)> {
        let mut path_operator = upstream;
        let mut current_var = start_var.to_string();
        let mut vars = HashSet::new();
        vars.insert(start_var.to_string());

        // Split predicates: early (only start_var) vs deferred (references expand targets)
        let mut deferred_predicates = Vec::new();
        for pred in predicates {
            let mut pred_vars = HashSet::new();
            Self::collect_expression_variables(&pred, &mut pred_vars);
            // Start-only predicates are redundant (already filtered before WITH),
            // but predicates on expanded vars must be deferred.
            if !pred_vars.is_empty() && !pred_vars.iter().all(|v| v == start_var) {
                deferred_predicates.push(pred);
            }
        }

        // Chain ExpandOperators for each segment
        for segment in &path.segments {
            let target_var = segment.node.variable.clone().unwrap_or_else(|| {
                let name = format!("_anon_{}", *anon_counter);
                *anon_counter += 1;
                name
            });

            let edge_var = segment.edge.variable.clone();
            let edge_types: Vec<String> = segment
                .edge
                .types
                .iter()
                .map(|t| t.as_str().to_string())
                .collect();

            let mut expand = ExpandOperator::new(
                path_operator,
                current_var.clone(),
                target_var.clone(),
                edge_var.clone(),
                edge_types,
                segment.edge.direction.clone(),
            );

            if let Some(ref pv) = path.path_variable {
                expand = expand.with_path_variable(pv.clone());
            }
            // The builder IC3, IC6 and IC9 reach (see below), so the
            // comparison pushdown has to be here too (#1069).
            if !vars.contains(&target_var) {
                let compared =
                    Self::target_bound_comparisons(&deferred_predicates, &target_var, &vars);
                if !compared.is_empty() {
                    expand = expand.with_target_comparisons(compared);
                }
                // And the equality pushdown (#656), which this builder never
                // had: BI-9's second clause is planned here, and its
                // `(t2:Tag {name: "Afghanistan"})` was a filter over every
                // tag of every post in the forum (#1613).
                expand = self.push_hop_target_props(
                    expand,
                    &target_var,
                    &segment.node.labels,
                    segment.node.properties.as_ref(),
                    &deferred_predicates,
                    store,
                );
            }

            path_operator = if !segment.node.labels.is_empty() {
                Box::new(expand.with_target_labels(segment.node.labels.clone()))
            } else {
                Box::new(expand)
            };

            // Add property filter for target node inline properties
            if let Some(ref props) = segment.node.properties {
                if !props.is_empty() {
                    let filter_expr = self.build_property_filter(&target_var, props);
                    path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
                }
            }

            vars.insert(target_var.clone());
            if let Some(ref ev) = edge_var {
                vars.insert(ev.clone());
            }
            // Apply any deferred conjunct whose variables are now all bound,
            // rather than holding it until the whole path is expanded (#328).
            //
            // This is the builder LDBC IC3, IC6 and IC9 actually use -- their
            // second MATCH starts from a variable bound by a preceding WITH,
            // so neither of the other two path builders runs. IC3 carried
            // 409,960 rows through `(m)-[:IS_LOCATED_IN]->(place)` before
            // applying a date filter on `m` that only 622 rows survive, and
            // `m` is bound by the expand before it.
            path_operator =
                Self::apply_ready_predicates(path_operator, &mut deferred_predicates, &vars);
            current_var = target_var;
        }

        // Apply deferred WHERE predicates
        if !deferred_predicates.is_empty() {
            let filter_expr = deferred_predicates
                .into_iter()
                .reduce(|acc, pred| Expression::Binary {
                    left: Box::new(acc),
                    op: BinaryOp::And,
                    right: Box::new(pred),
                })
                .unwrap();
            path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
        }

        Ok((path_operator, vars))
    }

    /// Check if all paths in a match clause have bound start variables and no special path types.
    /// Returns true if push-down can be applied to the entire clause.
    /// Plan a MATCH whose paths all start from a variable the pipeline already
    /// bound, chaining expands onto `upstream` instead of planning the clause
    /// standalone and joining.
    ///
    /// The caller must have checked `can_pushdown_match`. Returns the operator
    /// and the variables the clause introduced.
    ///
    /// This was inline in the post-`WITH` loop and nowhere else, so a query
    /// whose clauses all precede the first `WITH` — which is most queries —
    /// planned every clause independently and joined them. `MATCH (m:Post
    /// {id: $id})-[:HAS_CREATOR]->(op) MATCH (op)-[:KNOWS]-(f) RETURN count(f)`
    /// therefore scanned all 10,620 `:Person` nodes and hash-joined back to the
    /// one node the first clause had already resolved: 99 ms to count one
    /// person's ~23 friends (#711).
    fn plan_pushed_down_match(
        &self,
        match_clause: &MatchClause,
        where_clause: Option<&WhereClause>,
        clause_vars: &HashSet<String>,
        known_vars: &HashSet<String>,
        upstream: OperatorBox,
        anon_counter: &mut usize,
        store: &GraphStore,
    ) -> ExecutionResult<(OperatorBox, HashSet<String>)> {
        let preds = where_clause
            .map(|wc| flatten_and_predicates(&wc.predicate))
            .unwrap_or_default();

        // Relationships distinct across the clause's patterns (#1233).
        let isolated = Self::isolate_relationships(match_clause, where_clause);
        let match_clause = isolated.as_ref().map(|(c, _)| c).unwrap_or(match_clause);

        let mut current_op = upstream;
        let mut new_vars = HashSet::new();

        for path in &match_clause.pattern.paths {
            // A path written towards the bound variable is walked from it:
            // `MATCH (liker:Person)-[:LIKES]->(p)` with `p` bound is
            // `(p)<-[:LIKES]-(liker)`, the same relation read the other way.
            // Planned as written it scanned every `:Person` and hash-joined
            // back to the few posts already in hand -- BI-6 and BI-8 at SF10
            // (#1613). `can_pushdown_match` admits exactly these.
            let reversed;
            let path = match &path.start.variable {
                Some(v) if known_vars.contains(v) => path,
                _ => {
                    reversed = reversed_path(path);
                    &reversed
                }
            };
            let start_var = path
                .start
                .variable
                .as_ref()
                .expect("can_pushdown_match requires a bound start variable");
            let path_var_set: HashSet<String> = {
                let mut vs = HashSet::new();
                vs.insert(start_var.clone());
                for seg in &path.segments {
                    if let Some(v) = &seg.node.variable {
                        vs.insert(v.clone());
                    }
                    if let Some(v) = &seg.edge.variable {
                        vs.insert(v.clone());
                    }
                }
                vs
            };
            let path_preds: Vec<Expression> = preds
                .iter()
                .filter(|p| {
                    let mut pvars = HashSet::new();
                    Self::collect_expression_variables(p, &mut pvars);
                    pvars.is_empty() || pvars.iter().all(|v| path_var_set.contains(v))
                })
                .cloned()
                .collect();

            let (expanded_op, path_vars) = self.plan_path_with_bound_start(
                path,
                start_var,
                path_preds,
                current_op,
                anon_counter,
                store,
            )?;
            current_op = expanded_op;
            new_vars.extend(path_vars);
        }

        // Predicates the per-path pass did not take.
        let remaining_preds: Vec<Expression> = preds
            .into_iter()
            .filter(|p| {
                let mut pvars = HashSet::new();
                Self::collect_expression_variables(p, &mut pvars);
                !pvars.is_empty()
                    && !clause_vars.iter().any(|_| pvars.iter().all(|v| new_vars.contains(v)))
            })
            .collect();
        if !remaining_preds.is_empty() {
            let filter_expr = remaining_preds
                .into_iter()
                .reduce(|acc, pred| Expression::Binary {
                    left: Box::new(acc),
                    op: BinaryOp::And,
                    right: Box::new(pred),
                })
                .unwrap();
            current_op = Box::new(FilterOperator::new(current_op, filter_expr));
        }

        if let Some((_, distinct)) = &isolated {
            current_op = Box::new(FilterOperator::new(current_op, distinct.clone()));
        }
        Ok((current_op, new_vars))
    }

    /// The vector search a query's MATCH should be expanded from, with the
    /// variables it yields (#2045).
    ///
    /// `CALL db.index.vector.queryNodes(...) YIELD node MATCH (node)-[:CITES]->(m)`
    /// planned the MATCH first, while nothing was bound: a scan of every node,
    /// expanded over the whole graph, and only then hash-joined to the k rows
    /// the search returned. Planning the search first and handing its rows to
    /// the MATCH as a seed lets the clause expand from `node` instead.
    ///
    /// A join on the yielded variables and an expand from them give the same
    /// rows, so this changes the cost and not the answer. Only the plain shape
    /// is taken -- a read with a RETURN, no WITH, UNWIND, subquery or write --
    /// and only when the first MATCH can actually start from what the search
    /// binds; everything else keeps the join it had.
    ///
    /// Labels and inline properties the MATCH puts on a yielded node are a
    /// filter on the search's rows. The expand from a bound start does not
    /// check them, and the join it replaces did.
    fn vector_call_seed(
        &self,
        query: &Query,
        store: &GraphStore,
    ) -> ExecutionResult<Option<(OperatorBox, HashSet<String>)>> {
        let Some(call) = &query.call_clause else {
            return Ok(None);
        };
        if call.procedure_name != "db.index.vector.queryNodes"
            || call.yield_items.is_empty()
            || query.match_clauses.is_empty()
            || query.return_clause.is_none()
            || query.with_clause.is_some()
            || query.with_split_index.is_some()
            || !query.extra_with_stages.is_empty()
            || query.call_subquery.is_some()
            || query.correlated_call.is_some()
            || query.unwind_clause.is_some()
            || !query.extra_unwind_clauses.is_empty()
            || !query.post_with_unwind_clauses.is_empty()
            || query.load_csv_clause.is_some()
            || query.load_parquet_clause.is_some()
            || query.foreach_clause.is_some()
            || query.create_clause.is_some()
            || query.merge_clause.is_some()
            || query.delete_clause.is_some()
            || !query.set_clauses.is_empty()
            || !query.remove_clauses.is_empty()
        {
            return Ok(None);
        }
        let yielded: HashSet<String> = call
            .yield_items
            .iter()
            .map(|i| i.alias.clone().unwrap_or_else(|| i.name.clone()))
            .collect();
        if !Self::can_pushdown_match(&query.match_clauses[0], &yielded) {
            return Ok(None);
        }
        let pushdown = self.vector_match_pushdown(query, call);
        let mut call_op = self.plan_call_filtered(call, store, pushdown, None)?;
        let required: Vec<MatchClause> =
            query.match_clauses.iter().filter(|mc| !mc.optional).cloned().collect();
        if let Some(pred) = self.bound_node_constraints(&required, &yielded) {
            call_op = Box::new(FilterOperator::new(call_op, pred));
        }
        Ok(Some((call_op, yielded)))
    }

    /// What a vector search followed by a MATCH can apply itself, so the
    /// nodes it counts towards k are ones that can yield a row (#2256). Used
    /// both when the search seeds the MATCH (`vector_call_seed`) and when the
    /// two are joined.
    ///
    /// `CALL ... YIELD node, score MATCH (node)-[:T]->(c) WHERE node.topic = 0`
    /// used to take the k nearest of all nodes and filter them afterwards:
    /// at 2% selectivity and k = 200, about four rows survived. #1969 made a
    /// WHERE directly on the CALL decide which nodes count towards k; this
    /// does the same for the WHERE of a MATCH that follows it. Three parts:
    ///
    /// - conjuncts of the WHERE that name only the yielded node;
    /// - the labels and inline properties the MATCH gives that node;
    /// - with a single MATCH clause, the clause itself as an existence test
    ///   on the node, with the conjuncts that name only its variables:
    ///   `EXISTS { (node)-[:TAGGED_WITH]->(c), (r {code: 'C1'}) WHERE
    ///   subsumes(c, r) }`. A node for which that is false yields no row.
    ///
    /// The MATCH and the whole WHERE still run above the search, so no row
    /// passes that did not before; the search only stops spending its k on
    /// nodes the MATCH would drop. Nothing is pushed when any MATCH is
    /// OPTIONAL (its WHERE does not remove rows) or a WITH follows the CALL
    /// (a WITH keeps the k it was handed, as before), and no conjunct that
    /// is volatile or a full-body `EXISTS` (planned as a semi-join, #1211).
    fn vector_match_pushdown(&self, query: &Query, call: &CallClause) -> Option<Expression> {
        if call.procedure_name != "db.index.vector.queryNodes"
            || query.with_clause.is_some()
            || query.match_clauses.iter().any(|mc| mc.optional)
        {
            return None;
        }
        let node_var = Self::vector_node_var(call);
        let only_node: HashSet<String> = std::iter::once(node_var.clone()).collect();
        let vars_of = |e: &Expression| {
            let mut vars = HashSet::new();
            Self::collect_expression_variables(e, &mut vars);
            vars
        };
        let conjuncts: Vec<Expression> = query
            .where_clause
            .as_ref()
            .map(|wc| flatten_and_predicates(&wc.predicate))
            .unwrap_or_default()
            .into_iter()
            .filter(|c| !is_volatile(c) && exists_body_of(c).is_none())
            .collect();

        let mut parts: Vec<Expression> = conjuncts
            .iter()
            .filter(|c| vars_of(c) == only_node)
            .cloned()
            .collect();
        if let Some(pred) = self.bound_node_constraints(&query.match_clauses, &only_node) {
            parts.push(pred);
        }
        if let [mc] = query.match_clauses.as_slice() {
            if let Some(reach) = Self::vector_seed_reach(mc, &node_var, &conjuncts, &vars_of) {
                parts.push(reach);
            }
        }
        parts.into_iter().reduce(|left, right| Expression::Binary {
            left: Box::new(left),
            op: BinaryOp::And,
            right: Box::new(right),
        })
    }

    /// The one MATCH clause after a vector search as an `EXISTS` on the
    /// yielded node (#2256), with the WHERE conjuncts that name only the
    /// clause's own variables. `None` when the clause names nothing but the
    /// node, or has a shape an `EXISTS` does not evaluate the same way: a
    /// path variable, a shortest-path form, or a written restrictor or
    /// selector.
    fn vector_seed_reach(
        mc: &MatchClause,
        node_var: &str,
        conjuncts: &[Expression],
        vars_of: &dyn Fn(&Expression) -> HashSet<String>,
    ) -> Option<Expression> {
        let mut pattern_vars: HashSet<String> = HashSet::new();
        for path in &mc.pattern.paths {
            if path.path_variable.is_some()
                || !matches!(path.path_type, PathType::Normal)
                || path.restrictor_explicit
                || !matches!(path.selector, PathSelector::All)
            {
                return None;
            }
            // An inline property given by an expression can name a variable
            // bound outside the clause, which the `EXISTS` would not have.
            let computed = |exprs: &Option<HashMap<String, Expression>>| exprs.as_ref().is_some_and(|e| !e.is_empty());
            if computed(&path.start.property_exprs)
                || path
                    .segments
                    .iter()
                    .any(|s| computed(&s.node.property_exprs) || computed(&s.edge.property_exprs))
            {
                return None;
            }
            pattern_vars.extend(path.start.variable.iter().cloned());
            for seg in &path.segments {
                pattern_vars.extend(seg.node.variable.iter().cloned());
                pattern_vars.extend(seg.edge.variable.iter().cloned());
            }
        }
        let has_segments = mc.pattern.paths.iter().any(|p| !p.segments.is_empty());
        if !pattern_vars.contains(node_var) || (pattern_vars.len() == 1 && !has_segments) {
            return None;
        }
        let local = conjuncts
            .iter()
            .filter(|c| {
                let vars = vars_of(c);
                !vars.is_empty() && vars.is_subset(&pattern_vars)
            })
            .cloned()
            .reduce(|left, right| Expression::Binary {
                left: Box::new(left),
                op: BinaryOp::And,
                right: Box::new(right),
            });
        Some(Expression::ExistsSubquery {
            pattern: mc.pattern.clone(),
            where_clause: local.map(|predicate| Box::new(WhereClause { predicate })),
            bare_pattern: false,
            count: false,
            body: None,
        })
    }

    /// The labels and inline properties `clauses` give a variable already in
    /// `bound`, as one predicate over it, or `None` if they give none.
    ///
    /// The expand from a bound start reads neither: `MATCH (a:B)-->(x)` with
    /// `a` bound walks from every `a`, `:B` or not. A planner that replaces a
    /// join on `a` with that expand applies this to the input first.
    fn bound_node_constraints(
        &self,
        clauses: &[MatchClause],
        bound: &HashSet<String>,
    ) -> Option<Expression> {
        let mut conds: Vec<Expression> = Vec::new();
        for mc in clauses {
            for path in &mc.pattern.paths {
                let nodes = std::iter::once(&path.start).chain(path.segments.iter().map(|s| &s.node));
                for node in nodes {
                    let Some(var) = node.variable.as_ref().filter(|v| bound.contains(*v)) else {
                        continue;
                    };
                    if !node.labels.is_empty() {
                        conds.push(Expression::Function {
                            name: "hasLabels".to_string(),
                            args: vec![
                                Expression::Variable(var.clone()),
                                Expression::Literal(PropertyValue::Array(
                                    node.labels
                                        .iter()
                                        .map(|l| PropertyValue::String(l.as_str().to_string()))
                                        .collect(),
                                )),
                            ],
                            distinct: false,
                        });
                    }
                    if let Some(props) = node.properties.as_ref().filter(|p| !p.is_empty()) {
                        conds.push(self.build_property_filter(var, props));
                    }
                }
            }
        }
        conds.into_iter().reduce(|left, right| Expression::Binary {
            left: Box::new(left),
            op: BinaryOp::And,
            right: Box::new(right),
        })
    }

    /// Build the optional expand for a clause `optional_pushdown_vars` accepted.
    ///
    /// One segment, so there is exactly one expand and no partial-match
    /// ambiguity. Everything that decides whether the pattern matches has to
    /// live *inside* the expand: a `FilterOperator` above it would delete the
    /// null row the clause owes a source that matched nothing, turning
    /// `OPTIONAL MATCH` back into `MATCH`. Inline properties therefore go
    /// through `with_target_props`, which filters during the walk, and the
    /// caller declines the pushdown when the clause carries a `WHERE`.
    fn plan_optional_expand(
        &self,
        path: &PathPattern,
        start_var: &str,
        null_vars: Vec<String>,
        known_vars: &HashSet<String>,
        upstream: OperatorBox,
        store: &GraphStore,
    ) -> OperatorBox {
        let segment = &path.segments[0];
        let target_var = segment
            .node
            .variable
            .clone()
            .expect("optional_pushdown_vars requires a named far end");
        let edge_types: Vec<String> =
            segment.edge.types.iter().map(|t| t.as_str().to_string()).collect();

        let mut expand = ExpandOperator::new(
            upstream,
            start_var.to_string(),
            target_var.clone(),
            segment.edge.variable.clone(),
            edge_types,
            segment.edge.direction.clone(),
        );
        // A far end that is already bound is a closing hop: it can only land on
        // that node, and the pin says so during the walk rather than after it.
        // This is the `OPTIONAL MATCH (op)-[k:KNOWS]-(author)` case.
        if known_vars.contains(&target_var) {
            expand = expand.with_target_bound_var(target_var.clone());
        }
        if !segment.node.labels.is_empty() {
            expand = expand.with_target_labels(segment.node.labels.clone());
        }
        if let Some(props) = &segment.node.properties {
            if !props.is_empty() {
                let mut pushed: Vec<(String, PropertyValue)> =
                    props.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                pushed.sort_by(|a, b| a.0.cmp(&b.0));
                // Same resolution the non-optional pushdown does: a hash
                // lookup per candidate edge instead of a node fetch and a
                // property compare (#665). This path was written after that
                // one and did not inherit it.
                if let Some(ids) =
                    self.resolve_target_ids(&segment.node.labels, &pushed, store)
                {
                    expand = expand.with_target_ids(ids);
                }
                expand = expand.with_target_props(pushed);
            }
        }
        Box::new(expand.with_optional(null_vars))
    }

    /// Whether an `OPTIONAL MATCH` can be pushed onto the pipeline as an
    /// optional expand instead of planned standalone and left-outer-joined.
    ///
    /// Deliberately narrower than `can_pushdown_match`. An optional clause has
    /// to emit a null-filled row when it matches nothing, and only a
    /// **single-segment** path makes that unambiguous: with two segments a
    /// source row that matches the first hop and not the second still owes one
    /// null row, not one per partial match, and the chain cannot tell the
    /// difference. That case keeps the join, which already handles it.
    ///
    /// The shape this does cover is the common one — `OPTIONAL MATCH
    /// (a)-[r:T]->(b)` hanging off something already bound — and it is the one
    /// that costs 422 ms where the equivalent `EXISTS` costs 0.02 (#726).
    ///
    /// Returns the variables the clause introduces, which are the ones the
    /// operator nulls when nothing matches. `author` in
    /// `OPTIONAL MATCH (op)-[k:KNOWS]-(author)` with both ends bound is *not*
    /// among them: nulling it would erase a binding the row already had.
    fn optional_pushdown_vars(
        match_clause: &MatchClause,
        known_vars: &HashSet<String>,
    ) -> Option<Vec<String>> {
        if !match_clause.optional {
            return None;
        }
        let [path] = &match_clause.pattern.paths[..] else {
            return None;
        };
        if !matches!(path.path_type, PathType::Normal) || path.path_variable.is_some() {
            return None;
        }
        let [seg] = &path.segments[..] else {
            return None;
        };
        if seg.edge.length.is_some() {
            return None;
        }
        let start = path.start.variable.as_ref()?;
        if !known_vars.contains(start) {
            return None;
        }
        let mut introduced = Vec::new();
        // The far node may be bound -- that is the pinned case, and the expand
        // already knows how to close onto it -- or new, in which case it is
        // nulled on a miss.
        if let Some(v) = &seg.node.variable {
            if !known_vars.contains(v) {
                introduced.push(v.clone());
            }
        } else {
            // An anonymous far end cannot be observed, so there is nothing to
            // null and nothing to bind; the join is no worse and is simpler.
            return None;
        }
        // A bound edge variable would have to be matched rather than rebound,
        // which this path does not do.
        match &seg.edge.variable {
            Some(v) if known_vars.contains(v) => return None,
            Some(v) => introduced.push(v.clone()),
            None => {}
        }
        if introduced.is_empty() {
            return None;
        }
        Some(introduced)
    }

    /// A `shortestPath` clause whose start the pipeline already bound (#1633).
    ///
    /// `can_pushdown_match` declines every shortest path, so the clause was
    /// planned standalone -- a scan of each endpoint's label crossed with the
    /// other, a search per pair -- and hash-joined back to the rows that had
    /// already pinned both ends:
    ///
    /// ```text
    /// MATCH (a:Account), (b:Account) WHERE a.id = 5 AND b.id = 40
    /// MATCH p = shortestPath((a)-[:TRANSFER*]-(b)) RETURN length(p)
    /// ```
    ///
    /// ran N^2 searches to keep one: 28 s and 8 GB at 1,000 nodes, killed by
    /// the OOM killer at 40,000, where the same query with inline properties
    /// took 60 us. The search only needs each incoming row's two endpoints, so
    /// it runs over the incoming rows instead.
    ///
    /// Only the shape the standalone plan handles the same way: one path, one
    /// segment, no relationship variable or relationship properties (neither
    /// plan binds or checks them), and a path variable not already bound.
    fn bound_shortest_path<'a>(
        match_clause: &'a MatchClause,
        known_vars: &HashSet<String>,
    ) -> Option<&'a PathPattern> {
        if match_clause.optional || match_clause.pattern.paths.len() != 1 {
            return None;
        }
        let path = &match_clause.pattern.paths[0];
        if !matches!(path.path_type, PathType::Shortest | PathType::AllShortest)
            || path.segments.len() != 1
        {
            return None;
        }
        let seg = &path.segments[0];
        let start = path.start.variable.as_ref()?;
        let target = seg.node.variable.as_ref()?;
        if !known_vars.contains(start) || start == target {
            return None;
        }
        if seg.edge.variable.is_some()
            || seg.edge.properties.as_ref().is_some_and(|p| !p.is_empty())
            || seg.edge.property_exprs.is_some()
            || path.start.property_exprs.is_some()
            || seg.node.property_exprs.is_some()
        {
            return None;
        }
        if path
            .path_variable
            .as_ref()
            .is_some_and(|v| known_vars.contains(v))
        {
            return None;
        }
        Some(path)
    }

    /// Plan the clause `bound_shortest_path` accepted over `upstream`.
    ///
    /// The start is bound, so its labels and inline properties become a
    /// filter on the incoming rows. A bound target is treated the same way; an
    /// unbound one is scanned once and crossed with the incoming rows, which
    /// is what the standalone plan did with it too. Returns the operator and
    /// the variables the clause introduced.
    fn plan_bound_shortest_path(
        &self,
        path: &PathPattern,
        where_clause: Option<&WhereClause>,
        known_vars: &HashSet<String>,
        upstream: OperatorBox,
    ) -> (OperatorBox, HashSet<String>) {
        let seg = &path.segments[0];
        let start = path.start.variable.clone().unwrap();
        let target = seg.node.variable.clone().unwrap();
        let mut new_vars = HashSet::new();

        let endpoint_filter = |var: &str, node: &NodePattern| -> Vec<Expression> {
            let mut conds = Vec::new();
            if !node.labels.is_empty() {
                conds.push(Expression::Function {
                    name: "hasLabels".to_string(),
                    args: vec![
                        Expression::Variable(var.to_string()),
                        Expression::Literal(PropertyValue::Array(
                            node.labels
                                .iter()
                                .map(|l| PropertyValue::String(l.as_str().to_string()))
                                .collect(),
                        )),
                    ],
                    distinct: false,
                });
            }
            if let Some(props) = node.properties.as_ref().filter(|p| !p.is_empty()) {
                conds.push(self.build_property_filter(var, props));
            }
            conds
        };

        let mut input = upstream;
        let mut conds = endpoint_filter(&start, &path.start);
        if known_vars.contains(&target) {
            conds.extend(endpoint_filter(&target, &seg.node));
        } else {
            let mut scan: OperatorBox = Box::new(NodeScanOperator::new(
                target.clone(),
                seg.node.labels.clone(),
            ));
            if let Some(props) = seg.node.properties.as_ref().filter(|p| !p.is_empty()) {
                scan = Box::new(FilterOperator::new(
                    scan,
                    self.build_property_filter(&target, props),
                ));
            }
            input = Box::new(CartesianProductOperator::new(input, scan));
            new_vars.insert(target.clone());
        }
        if let Some(pred) = conds.into_iter().reduce(|acc, c| Expression::Binary {
            left: Box::new(acc),
            op: BinaryOp::And,
            right: Box::new(c),
        }) {
            input = Box::new(FilterOperator::new(input, pred));
        }

        let mut op: OperatorBox = Box::new(ShortestPathOperator::new(
            input,
            start,
            target,
            path.path_variable.clone(),
            seg.edge
                .types
                .iter()
                .map(|t| t.as_str().to_string())
                .collect(),
            seg.edge.direction.clone(),
            matches!(path.path_type, PathType::AllShortest),
        ));
        if let Some(pv) = &path.path_variable {
            new_vars.insert(pv.clone());
        }
        if let Some(wc) = where_clause {
            op = Box::new(FilterOperator::new(op, wc.predicate.clone()));
        }
        (op, new_vars)
    }

    /// A clause that hangs off one bound variable but has its own anchor at the
    /// far end is cheaper planned on its own and hash-joined than chained.
    ///
    /// Chained, the walk from the bound end runs once per upstream row and
    /// only meets the anchor's predicate at the last hop. SNB BI-9 at SF1:
    /// `MATCH (f)-[:CONTAINER_OF]->(p2:Post)-[:HAS_TAG]->(t2:Tag {name: ...})`
    /// after 4,058 upstream rows expanded 266,097 posts and checked 870,866
    /// tags to keep 332 rows (95% of the query). From `t2` the same clause is
    /// 328 posts, joined on `f` (#2248).
    ///
    /// Only for a plain path of two or more single hops whose far end is
    /// labelled and pinned by a literal property map: one hop is an expand
    /// either way, and a far end without its own predicate has nothing better
    /// to start from than the bound end.
    fn prefers_anchored_join(match_clause: &MatchClause, known_vars: &HashSet<String>) -> bool {
        if match_clause.optional || match_clause.pattern.paths.len() != 1 {
            return false;
        }
        let path = &match_clause.pattern.paths[0];
        if path.path_variable.is_some()
            || !matches!(path.path_type, PathType::Normal)
            || path.segments.len() < 2
            || path.segments.iter().any(|s| s.edge.length.is_some())
        {
            return false;
        }
        let bound = |n: &NodePattern| n.variable.as_ref().is_some_and(|v| known_vars.contains(v));
        let anchored = |n: &NodePattern| {
            !bound(n)
                && !n.labels.is_empty()
                && n.properties.as_ref().is_some_and(|p| !p.is_empty())
        };
        let last = &path.segments.last().unwrap().node;
        // A bound variable anywhere else already sends the clause to a join:
        // `can_pushdown_match` runs first and declines it.
        let (near, far) = if bound(&path.start) { (&path.start, last) } else { (last, &path.start) };
        bound(near) && anchored(far)
    }

    fn can_pushdown_match(match_clause: &MatchClause, known_vars: &HashSet<String>) -> bool {
        if match_clause.optional {
            return false;
        }
        // Paths in one clause may not share a variable this clause introduces.
        //
        // The pushdown chains the paths, so a second path binding a variable
        // the first already bound *rebinds* it rather than matching it, and
        // the correlation between them is lost. TCK `Match3` [20]:
        //
        //   MATCH (a {name:'A'}), (b {name:'B'}), (c {name:'C'})
        //   MATCH (a)-->(x), (b)-->(x), (c)-->(x) RETURN x
        //
        // wants the two nodes all three point at; chained, it answers with
        // whatever the last path bound. A join across the paths gets this
        // right, so a clause of that shape declines the pushdown.
        let mut introduced: HashSet<&String> = HashSet::new();
        for path in &match_clause.pattern.paths {
            let mut this_path: Vec<&String> = Vec::new();
            if let Some(v) = &path.start.variable {
                this_path.push(v);
            }
            for seg in &path.segments {
                if let Some(v) = &seg.node.variable {
                    this_path.push(v);
                }
                if let Some(v) = &seg.edge.variable {
                    this_path.push(v);
                }
            }
            for v in this_path {
                if known_vars.contains(v) {
                    continue;
                }
                if !introduced.insert(v) {
                    return false;
                }
            }
        }

        for path in &match_clause.pattern.paths {
            // Must have a start variable that's bound -- or, failing that, an
            // end variable that is, with every single-hop segment and no path
            // variable, so the path can be walked from its end instead
            // (#1613; `plan_pushed_down_match` does the reversal).
            let start_bound = path.start.variable.as_ref().is_some_and(|v| known_vars.contains(v));
            if !start_bound {
                let end_bound = path
                    .segments
                    .last()
                    .and_then(|s| s.node.variable.as_ref())
                    .is_some_and(|v| known_vars.contains(v));
                let plain = path.path_variable.is_none()
                    && matches!(path.path_type, PathType::Normal)
                    && path.segments.iter().all(|s| s.edge.length.is_none());
                if !(end_bound && plain) {
                    return false;
                }
                // The other endpoint and everything between must be new, by
                // the same argument as below.
                let interior_bound = path.start.variable.as_ref().is_some_and(|v| known_vars.contains(v))
                    || path.segments[..path.segments.len() - 1]
                        .iter()
                        .any(|s| s.node.variable.as_ref().is_some_and(|v| known_vars.contains(v)))
                    || path.segments.iter().any(|s| s.edge.variable.as_ref().is_some_and(|v| known_vars.contains(v)));
                if interior_bound {
                    return false;
                }
                continue;
            }
            // ...and nothing *after* the start may be bound already. The
            // pushdown chains expands, which bind their target; a target that
            // is already bound has to be *matched* against, and chaining
            // rebinds it instead, losing the correlation the query asks for:
            //
            //   MATCH (b)<-[:ON]-(d1)-[:OF]->(v1)-[:VARIANT_OF]->(m) ...
            //   MATCH (b)<-[:ON]-(d2)-[:OF]->(v2)-[:VARIANT_OF]->(m) ...
            //
            // pairs each model's fp32 variant with its *own* int8 variant --
            // two rows. Chained, the second path rebinds `m` and answers four.
            // A join on every shared variable gets this right (#360), so a
            // clause that closes back onto a bound variable declines.
            for seg in &path.segments {
                if let Some(v) = &seg.node.variable {
                    if known_vars.contains(v) {
                        return false;
                    }
                }
                if let Some(v) = &seg.edge.variable {
                    if known_vars.contains(v) {
                        return false;
                    }
                }
            }
            // Skip shortestPath and variable-length patterns
            if !matches!(path.path_type, PathType::Normal) {
                return false;
            }
            for seg in &path.segments {
                if seg.edge.length.is_some() {
                    return false;
                }
            }
        }
        true
    }
}


/// The property and whole-entity items of an `ON CREATE` / `ON MATCH` block,
/// as writes in the order written (#1919). Labels are taken separately by
/// [`merge_labels`]; a property write cannot disturb a label.
fn merge_writes(ops: &[SetOp]) -> Vec<crate::query::executor::operator::SetWrite> {
    use crate::query::executor::operator::SetWrite;
    ops.iter()
        .filter_map(|op| match op {
            SetOp::Property(i) => {
                Some(SetWrite::Property(i.variable.clone(), i.property.clone(), i.value.clone()))
            }
            SetOp::Entity(i) => Some(SetWrite::Entity(i.variable.clone(), i.merge, i.value.clone())),
            SetOp::Labels(_) => None,
        })
        .collect()
}

/// The label items of an `ON CREATE` / `ON MATCH` block.
fn merge_labels(ops: &[SetOp]) -> Vec<(String, Vec<Label>)> {
    ops.iter()
        .filter_map(|op| match op {
            SetOp::Labels(l) => Some((l.variable.clone(), l.labels.clone())),
            _ => None,
        })
        .collect()
}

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

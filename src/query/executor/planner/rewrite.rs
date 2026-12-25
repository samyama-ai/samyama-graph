//! Query rewrites applied before planning: sort keys, aggregate extraction,
//! property hoisting and `EXISTS` bodies.
//!
//! Split out of `planner.rs` (#2001); its public items are re-exported there.

use super::*;

/// Fold one MATCH clause's plan count into [`FORCEABLE_PLANS`].
pub(super) fn note_forceable_plans(n: usize) {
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
pub(super) fn rewrite_sort_key(expr: &Expression, projections: &[(Expression, String)]) -> Expression {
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

pub(super) fn extract_nested_aggregates(
    expr: &Expression,
    counter: &mut usize,
) -> (Expression, Vec<AggregateFunction>) {
    let mut aggregates = Vec::new();
    let rewritten = extract_agg_inner(expr, counter, &mut aggregates);
    (rewritten, aggregates)
}

pub(super) fn extract_agg_inner(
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
pub(super) enum SortPosition {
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
pub(super) fn substitute_aliases(key: &Expression, return_items: &[(Expression, String)]) -> Expression {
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
pub(super) fn multiplicity_is_observable(query: &Query) -> bool {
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
pub(super) fn has_hoistable_match_properties(q: &Query) -> bool {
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
pub(super) fn take_exists_bodies(q: &Query) -> Option<(Query, Vec<(Query, bool)>)> {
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
pub(super) fn exists_body_of(e: &Expression) -> Option<(&Query, bool)> {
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
pub(super) fn hoist_match_property_exprs(q: &mut Query) {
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
pub(super) fn hoist_group(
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
pub(super) fn take_conjuncts(matches: &mut [MatchClause]) -> Option<Expression> {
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

pub(super) fn and_into(target: &mut Expression, pred: Expression) {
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
pub(super) fn adjacency_streaming_top_k(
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

pub(super) fn resolve_sort_key(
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

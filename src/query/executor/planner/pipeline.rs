//! The ordered clause pipeline and the `WITH` barrier.
//!
//! Split out of `planner.rs` (#2001); its public items are re-exported there.

use super::*;

impl QueryPlanner {
    pub(super) fn plan_clause_pipeline(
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
            .enumerate()
            .position(|(idx, c)| match c {
                Clause::Match(_) | Clause::Where(_) | Clause::Unwind(_) => false,
                // Only a *leading* `LOAD CSV` / `LOAD PARQUET` belongs in the
                // by-kind reading prefix (`plan_inner` seeds it at the base);
                // one that follows an earlier clause (`MATCH (f) LOAD CSV FROM
                // f.path ...`) may read a variable that clause bound and must
                // run in order in the pipeline loop below (#2640).
                Clause::LoadCsv(_) | Clause::LoadParquet(_) => idx > 0,
                _ => true,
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

        let mut skip_next_where = false;
        for (rel_idx, clause) in clauses[split..].iter().enumerate() {
            if skip_next_where {
                skip_next_where = false;
                if matches!(clause, Clause::Where(_)) {
                    continue;
                }
            }
            if clause.is_write() {
                operator = Self::isolate_reads_from_clause(operator, clause, query);
            }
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
                    let mut shared: Vec<String> = bound.intersection(&clause_vars).cloned().collect();
                    shared.sort();
                    let next_where = match clauses.get(split + rel_idx + 1) {
                        Some(Clause::Where(w)) => Some(w),
                        _ => None,
                    };
                    if mc.optional {
                        // The WHERE written after an OPTIONAL MATCH is part of
                        // it: a row it rejects keeps its left side and gets
                        // nulls. As the filter `Clause::Where` builds, above
                        // the join, it deleted that row. A conjunct on the
                        // clause's own variables narrows the scan; any other is
                        // a join condition (#667, #1231). And a clause sharing
                        // no variable is still an outer join, not a product,
                        // which an empty right side empties (#954).
                        let earlier: HashSet<&String> = bound.iter().collect();
                        let (inside, condition): (Vec<_>, Vec<_>) = next_where
                            .map(|w| flatten_and_predicates(&w.predicate))
                            .unwrap_or_default()
                            .into_iter()
                            .partition(|p| {
                                let mut vars = HashSet::new();
                                Self::collect_expression_variables(p, &mut vars);
                                Self::inside_optional(&vars, &clause_vars, &earlier)
                            });
                        let all_of = |preds: Vec<Expression>| {
                            preds.into_iter().reduce(|l, r| Expression::Binary {
                                left: Box::new(l),
                                op: BinaryOp::And,
                                right: Box::new(r),
                            })
                        };
                        let own = all_of(inside).map(|predicate| WhereClause { predicate });
                        let match_op = self.dispatch_plan_match(mc, own.as_ref(), store)?;
                        let right_only: Vec<String> =
                            clause_vars.difference(&bound).cloned().collect();
                        let mut join =
                            LeftOuterJoinOperator::new(operator, match_op, shared, right_only);
                        if let Some(predicate) = all_of(condition) {
                            join = join.with_join_predicate(predicate);
                        }
                        operator = Box::new(join);
                        skip_next_where = next_where.is_some();
                        bound.extend(clause_vars);
                        continue;
                    }
                    if shared.is_empty() {
                        if let Some(next_where) = next_where {
                            // A probe per row must see every write before this
                            // MATCH, not only those for the rows so far. The
                            // product it replaces drained them; so does this.
                            if clauses[..split + rel_idx].iter().any(Clause::is_write) {
                                operator = Box::new(
                                    crate::query::executor::operator::EagerOperator::new(
                                        operator, 0, None,
                                    ),
                                );
                            }
                            let mut cross_preds = flatten_and_predicates(&next_where.predicate);
                            match Self::try_correlated_index_lookup(
                                operator,
                                mc,
                                None,
                                &bound,
                                &mut cross_preds,
                                store,
                            ) {
                                Ok(mut lookup) => {
                                    if let Some(rem) = cross_preds.into_iter().reduce(|a, b| {
                                        Expression::Binary {
                                            left: Box::new(a),
                                            op: BinaryOp::And,
                                            right: Box::new(b),
                                        }
                                    }) {
                                        lookup = Box::new(FilterOperator::new(lookup, rem));
                                    }
                                    operator = lookup;
                                    skip_next_where = true;
                                    bound.extend(clause_vars);
                                    continue;
                                }
                                Err(returned_op) => {
                                    operator = returned_op;
                                }
                            }
                        }
                    }
                    let match_op = self.dispatch_plan_match(mc, None, store)?;
                    operator = if shared.is_empty() {
                        Box::new(CartesianProductOperator::new(operator, match_op)) as OperatorBox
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
    pub(super) fn build_with_barrier(&self, input: OperatorBox, with_clause: &WithClause, _store: &GraphStore) -> ExecutionResult<OperatorBox> {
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
    pub(super) fn extract_match_vars(&self, mc: &MatchClause) -> HashSet<String> {
        Self::clause_variables(&mc.pattern)
    }
}

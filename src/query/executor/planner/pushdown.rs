//! Predicate and pattern pushdown: bound starts, vector seeds, optional
//! expansion and bound shortest paths.
//!
//! Split out of `planner.rs` (#2001); its public items are re-exported there.

use super::*;

impl QueryPlanner {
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
    pub(super) fn clause_variables(pattern: &crate::query::ast::Pattern) -> HashSet<String> {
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
    pub(super) fn plan_path_with_bound_start(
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
    pub(super) fn plan_pushed_down_match(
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
    pub(super) fn vector_call_seed(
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
    pub(super) fn vector_match_pushdown(&self, query: &Query, call: &CallClause) -> Option<Expression> {
        if call.procedure_name != "db.index.vector.queryNodes"
            || query.with_clause.is_some()
            || query.match_clauses.iter().any(|mc| mc.optional)
        {
            return None;
        }
        let node_var = Self::vector_node_var(call);
        let only_node: HashSet<String> = std::iter::once(node_var.clone()).collect();
        let mut outer_vars: HashSet<String> = only_node.clone();
        for item in &call.yield_items {
            outer_vars.insert(item.alias.clone().unwrap_or_else(|| item.name.clone()));
        }
        for mc in &query.match_clauses {
            for p in &mc.pattern.paths {
                outer_vars.extend(p.start.variable.iter().cloned());
                for seg in &p.segments {
                    outer_vars.extend(seg.node.variable.iter().cloned());
                    outer_vars.extend(seg.edge.variable.iter().cloned());
                }
            }
        }
        let vars_of = |e: &Expression| {
            let mut vars = HashSet::new();
            Self::collect_expression_variables(e, &mut vars);
            if let Expression::ExistsSubquery { pattern, body: None, .. } = e {
                for p in &pattern.paths {
                    for v in p
                        .start
                        .variable
                        .iter()
                        .chain(p.segments.iter().flat_map(|s| s.node.variable.iter().chain(s.edge.variable.iter())))
                    {
                        if !outer_vars.contains(v) {
                            vars.remove(v);
                        }
                    }
                }
            }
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
    /// clause's own variables (and `node_var`). `None` when the clause names
    /// nothing beyond the node itself, does not constrain `node_var` either in
    /// its pattern or through a WHERE conjunct, or has a shape an `EXISTS`
    /// does not evaluate the same way: a path variable, a shortest-path form,
    /// or a written restrictor or selector.
    pub(super) fn vector_seed_reach(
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
        if pattern_vars.contains(node_var) && pattern_vars.len() == 1 && !has_segments {
            return None;
        }
        let only_node: HashSet<String> = std::iter::once(node_var.to_string()).collect();
        let mut scope_vars = pattern_vars.clone();
        scope_vars.insert(node_var.to_string());
        let local_terms: Vec<Expression> = conjuncts
            .iter()
            .filter(|c| {
                let vars = vars_of(c);
                !vars.is_empty() && vars != only_node && vars.is_subset(&scope_vars)
            })
            .cloned()
            .collect();
        if !pattern_vars.contains(node_var)
            && (pattern_vars.is_empty()
                || !local_terms.iter().any(|c| vars_of(c).contains(node_var)))
        {
            return None;
        }
        let local = local_terms.into_iter().reduce(|left, right| Expression::Binary {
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
    pub(super) fn bound_node_constraints(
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
    pub(super) fn plan_optional_expand(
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
    pub(super) fn optional_pushdown_vars(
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
    pub(super) fn bound_shortest_path<'a>(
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
    pub(super) fn plan_bound_shortest_path(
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
    pub(super) fn prefers_anchored_join(match_clause: &MatchClause, known_vars: &HashSet<String>) -> bool {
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

    pub(super) fn can_pushdown_match(match_clause: &MatchClause, known_vars: &HashSet<String>) -> bool {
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

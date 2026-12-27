//! Planning the adjacency-count and aggregate-then-expand shortcuts.
//!
//! Split out of `planner.rs` (#2001); its public items are re-exported there.

use super::*;

impl QueryPlanner {
    /// Plan a CREATE-only query (no MATCH clause)
    /// Build the specialized plan for the adjacency-count-aggregate pattern
    /// (ADR-017). Called only after `adjacency_agg_detector::detect` returns
    /// `Some`, which guarantees the constraints below hold.
    pub(super) fn plan_adjacency_count_aggregate(
        &self,
        query: &Query,
        pat: crate::query::executor::adjacency_agg_detector::AdjacencyAggPattern,
        store: &GraphStore,
    ) -> ExecutionResult<ExecutionPlan> {
        use crate::query::executor::operator::{
            AdjacencyCountAggregateOperator, LimitOperator, NodeScanOperator, ProjectOperator,
            SortOperator,
        };

        let physical_direction = match pat.direction {
            crate::query::executor::logical_plan::ExpandDirection::Forward => Direction::Outgoing,
            crate::query::executor::logical_plan::ExpandDirection::Reverse => Direction::Incoming,
        };

        // Scan + optional WHERE filter on grouped side + count.
        let scan: OperatorBox = Box::new(NodeScanOperator::new(
            pat.grouped_var.clone(),
            pat.grouped_label.clone().into_iter().collect(),
        ));
        let scan: OperatorBox = if let Some(pred) = &pat.prefilter {
            use crate::query::executor::operator::FilterOperator;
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
            operator = Box::new(crate::query::executor::operator::SkipOperator::new(operator, skip));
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
    pub(super) fn plan_adjacency_count_aggregate_with_binding(
        &self,
        query: &Query,
        pat: crate::query::executor::adjacency_agg_detector::AdjacencyAggWithBindingPattern,
    ) -> ExecutionResult<ExecutionPlan> {
        use crate::query::executor::operator::{
            AdjacencyCountAggregateOperator, FilterOperator, LimitOperator, NodeScanOperator,
            ProjectOperator, SkipOperator, SortOperator,
        };

        let physical_direction = match pat.core.direction {
            crate::query::executor::logical_plan::ExpandDirection::Forward => Direction::Outgoing,
            crate::query::executor::logical_plan::ExpandDirection::Reverse => Direction::Incoming,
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
    pub(super) fn plan_aggregate_then_expand(
        &self,
        query: &Query,
        pat: crate::query::executor::adjacency_agg_detector::AggregateThenExpandPattern,
    ) -> ExecutionResult<ExecutionPlan> {
        use crate::query::executor::operator::{
            AdjacencyCountAggregateOperator, ExpandOperator, FilterOperator, LimitOperator,
            NodeScanOperator, ProjectOperator, SkipOperator, SortOperator,
        };

        let physical_direction = match pat.core.direction {
            crate::query::executor::logical_plan::ExpandDirection::Forward => Direction::Outgoing,
            crate::query::executor::logical_plan::ExpandDirection::Reverse => Direction::Incoming,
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
}

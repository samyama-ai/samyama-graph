//! Clause compilation: `plan_inner_seeded`, which plans `MATCH`, `WITH`,
//! `UNWIND`, `RETURN` and the rest of a single query.
//!
//! Split out of `planner.rs` (#2001); its public items are re-exported there.

use super::*;

impl QueryPlanner {
    pub(super) fn plan_inner_seeded(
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
                root: Box::new(crate::query::executor::analyze_ops::AnalyzeOperator::for_label(query.analyze_label.clone())),
                output_columns: crate::query::executor::analyze_ops::columns_for(query.analyze_label.as_ref()),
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
                root: Box::new(crate::query::executor::projection_ops::GraphProjectionOperator::new(ddl.clone())),
                output_columns: crate::query::executor::projection_ops::columns_for(ddl),
                is_write: ddl.is_write(), candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle SHOW HIERARCHY INDEXES (ADR-035)
        if query.show_hierarchy_indexes {
            return Ok(ExecutionPlan {
                root: Box::new(crate::query::executor::hierarchy_ops::ShowHierarchyIndexesOperator::new()),
                output_columns: crate::query::executor::hierarchy_ops::hierarchy_info_columns(),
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
                root: Box::new(crate::query::executor::hierarchy_ops::CreateHierarchyIndexOperator::new(spec)),
                output_columns: crate::query::executor::hierarchy_ops::hierarchy_info_columns(),
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle DROP HIERARCHY INDEX
        if let Some(name) = &query.drop_hierarchy_index {
            return Ok(ExecutionPlan {
                root: Box::new(crate::query::executor::hierarchy_ops::DropHierarchyIndexOperator::new(name.clone())),
                output_columns: vec![],
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // Handle REBUILD HIERARCHY INDEX
        if let Some(name) = &query.rebuild_hierarchy_index {
            return Ok(ExecutionPlan {
                root: Box::new(crate::query::executor::hierarchy_ops::RebuildHierarchyIndexOperator::new(name.clone())),
                output_columns: crate::query::executor::hierarchy_ops::hierarchy_info_columns(),
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        // STRUCTURE INDEX DDL (SGI, ADR-041 / #2036), mirroring the hierarchy
        // index above: SHOW reads declarations, the other three write.
        if query.show_structure_indexes {
            return Ok(ExecutionPlan {
                root: Box::new(crate::query::executor::structure_ops::ShowStructureIndexesOperator::new()),
                output_columns: crate::query::executor::structure_ops::structure_info_columns(),
                is_write: false, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        if let Some(clause) = &query.create_structure_index_clause {
            return Ok(ExecutionPlan {
                root: Box::new(crate::query::executor::structure_ops::CreateStructureIndexOperator::new(clause.clone())),
                output_columns: crate::query::executor::structure_ops::structure_info_columns(),
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        if let Some(name) = &query.drop_structure_index {
            return Ok(ExecutionPlan {
                root: Box::new(crate::query::executor::structure_ops::DropStructureIndexOperator::new(name.clone())),
                output_columns: crate::query::executor::structure_ops::structure_drop_columns(),
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        if let Some(name) = &query.rebuild_structure_index {
            return Ok(ExecutionPlan {
                root: Box::new(crate::query::executor::structure_ops::RebuildStructureIndexOperator::new(name.clone())),
                output_columns: crate::query::executor::structure_ops::structure_info_columns(),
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
                root: Box::new(crate::query::executor::point_ops::PointIndexDdlOperator::new(ddl.clone())),
                output_columns: vec![],
                is_write: true, candidates_evaluated: 0, chosen_plan_cost: 0.0, candidate_costs: Vec::new(),
            });
        }

        if let Some(ddl) = &query.exclusive_temporal_ddl {
            return Ok(ExecutionPlan {
                root: Box::new(
                    crate::query::executor::bitemporal_ops::ExclusiveTemporalDdlOperator::new(
                        ddl.clone(),
                    ),
                ),
                output_columns: vec![],
                is_write: true,
                candidates_evaluated: 0,
                chosen_plan_cost: 0.0,
                candidate_costs: Vec::new(),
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
            if let Some(rewrite) = crate::query::executor::hierarchy_detector::detect(query, store) {
                return Ok(self.plan_hierarchy_rewrite(rewrite));
            }

            // ADR-017 Phase 1: recognize the adjacency-count-aggregate shape before
            // the generic planner runs. The detector's constraints are conservative
            // enough that when it returns Some, the specialized plan is always
            // correct for the query. The specialized plan short-circuits the
            // Expand→Aggregate path that causes MB049/MB054 to time out.
            if let Some(pat) = crate::query::executor::adjacency_agg_detector::detect(query, store) {
                return self.plan_adjacency_count_aggregate(query, pat, store);
            }
            // ADR-017 Phase 3a: the WITH-bound variant handles MB053 and EX49,
            // where an explicit pre-WITH LIMIT caps the work per group but the
            // second MATCH would otherwise spill billions of edges into the
            // generic aggregate.
            if let Some(pat) = crate::query::executor::adjacency_agg_detector::detect_with_binding(query) {
                return self.plan_adjacency_count_aggregate_with_binding(query, pat);
            }
            // Phase 4 (PR-P2.8): aggregate-then-expand. CT20 shape.
            if let Some(pat) = crate::query::executor::adjacency_agg_detector::detect_aggregate_then_expand(query, store) {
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

        // `LOAD CSV` and `LOAD PARQUET` in `plan_inner` are always leading row
        // sources (#2640): seeding the pipeline here — before `pre_with_clauses`
        // runs — puts `load.variable` in `known_vars` so a directly following
        // `MATCH (a:P {id: toInteger(row.src)}), (b:P {id: toInteger(row.dst)})`
        // plans `CorrelatedIndexLookup` per row (and `OPTIONAL MATCH` attaches
        // its join predicate on `LeftOuterJoin`) instead of scanning every node
        // pair below `LoadCsv` / `LoadParquet`.
        if let Some(load) = &query.load_csv_clause {
            use crate::query::executor::operator::{LoadCsvOperator, SingleRowOperator};
            let base: OperatorBox = match operator.take() {
                Some(op) => op,
                None => Box::new(SingleRowOperator::new()),
            };
            operator = Some(Box::new(LoadCsvOperator::new(base, load.clone())));
            known_vars.insert(load.variable.clone());
        }
        if let Some(load) = &query.load_parquet_clause {
            use crate::query::executor::operator::{LoadParquetOperator, SingleRowOperator};
            let base: OperatorBox = match operator.take() {
                Some(op) => op,
                None => Box::new(SingleRowOperator::new()),
            };
            operator = Some(Box::new(LoadParquetOperator::new(base, load.clone())));
            known_vars.insert(load.variable.clone());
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
            let bitemporal_op = crate::query::executor::bitemporal_ops::try_plan_bitemporal_match(
                match_idx,
                match_clause,
                &query.bitemporal_matches,
                per_match_where[match_idx].as_ref(),
                store,
            );
            if bitemporal_op.is_none()
                && Self::can_pushdown_match(match_clause, &known_vars)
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

            let match_op = match bitemporal_op {
                Some(op) => op,
                None => {
                    self.dispatch_plan_match(match_clause, per_match_where[match_idx].as_ref(), store)?
                }
            };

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

        // The clauses below write; none of it may be seen by the reads above.
        operator = Self::isolate_reads_from_writes(operator, query);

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
                if call_clause.yield_items.is_empty() {
                    if let Some(ctdg_proc) = crate::query::executor::ctdg_call::CtdgProcedure::from_name(&call_clause.procedure_name) {
                        output_columns.extend(
                            crate::query::executor::ctdg_call::default_columns(ctdg_proc)
                                .iter()
                                .map(|s| (*s).to_string()),
                        );
                    }
                }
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
}

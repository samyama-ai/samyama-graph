//! Planning `CALL`: procedures, algorithms and vector-search pushdown.
//!
//! Split out of `planner.rs` (#2001); its public items are re-exported there.

use super::*;

impl QueryPlanner {
    pub(super) fn plan_call(&self, call_clause: &CallClause, store: &GraphStore) -> ExecutionResult<OperatorBox> {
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
    pub(super) fn vector_call_pushdown(query: &Query, call_clause: &CallClause, anchored: bool) -> Option<Expression> {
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
    pub(super) fn vector_node_var(call_clause: &CallClause) -> String {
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
    pub(super) fn vector_hierarchy_scope(
        query: &Query,
        call_clause: &CallClause,
        store: &GraphStore,
    ) -> Option<(crate::query::executor::operator::HierarchyScope, usize)> {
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
        let root = crate::query::executor::hierarchy_detector::resolve_pinned_node(store, &path.start)?;
        let entry = match &named {
            Some(n) => store.hierarchy_index.usable_named(n)?,
            None => store.hierarchy_index.only_usable_containing(root)?,
        };
        let guard = entry.read().ok()?;
        let index = guard.index.as_ref()?;
        let subtree = index.descendant_count(index.poset().idx(root)?);
        let scope = crate::query::executor::operator::HierarchyScope {
            root,
            index: guard.spec.name.clone(),
            anchor: anchor.clone(),
        };
        Some((scope, subtree))
    }

    pub(super) fn plan_call_filtered(
        &self,
        call_clause: &CallClause,
        store: &GraphStore,
        vector_filter: Option<Expression>,
        scope: Option<(crate::query::executor::operator::HierarchyScope, usize)>,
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
            return Ok(Box::new(crate::query::executor::shacl_call::ShaclValidateOperator::new(shapes, base, &yields)?));
        }

        if call_clause.procedure_name.eq_ignore_ascii_case("sgi.rollup4d")
            || call_clause
                .procedure_name
                .eq_ignore_ascii_case("db.index.structure.rollup4d")
        {
            return Ok(Box::new(
                crate::query::executor::structure_ops::SgiRollup4dCallOperator::from_call(
                    &call_clause.arguments,
                    &call_clause.yield_items,
                )?,
            ));
        }

        if call_clause.procedure_name.eq_ignore_ascii_case("sgi.encounters")
            || call_clause
                .procedure_name
                .eq_ignore_ascii_case("db.index.structure.encounters")
        {
            return Ok(Box::new(
                crate::query::executor::structure_ops::SgiEncountersCallOperator::from_call(
                    &call_clause.arguments,
                    &call_clause.yield_items,
                )?,
            ));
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
            let centre = match crate::query::executor::operator::eval_expression(&args[2], &crate::query::executor::Record::new(), store)? {
                crate::query::executor::Value::Property(v) => v,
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
            return Ok(Box::new(crate::query::executor::point_ops::PointNearestOperator::new(
                label, property, centre, k, node_var, distance_var,
            )));
        }

        // Graph-native cascading disruption & queue-spillback simulator (ALGO-14 / ALGO-15, #2648).
        if crate::query::executor::cascade_call::SimulateCascadeOperator::is_procedure(
            &call_clause.procedure_name,
        ) {
            return Ok(Box::new(
                crate::query::executor::cascade_call::SimulateCascadeOperator::from_call(
                    &call_clause.arguments,
                    &call_clause.yield_items,
                )?,
            ));
        }

        // Declarative feature definitions and their values (ML-07, #1742).
        if let Some(procedure) = crate::query::executor::feature_ops::FeatureProcedure::from_name(&call_clause.procedure_name) {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(crate::query::executor::feature_ops::FeatureOperator::new(
                procedure,
                call_clause.arguments.clone(),
                &yields,
            )?));
        }

        // Tenant placement under sharding (PERF-13, #1661).
        if crate::query::executor::shard_ops::is_shards(&call_clause.procedure_name) {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            let shards = crate::sharding::topology::installed()
                .map(|t| t.rows())
                .unwrap_or_default();
            return Ok(Box::new(crate::query::executor::shard_ops::ShardsOperator::new(
                shards,
                call_clause.arguments.len(),
                &yields,
            )?));
        }

        // Per-label retention rules (#2217).
        if let Some(procedure) = crate::query::executor::retention_ops::RetentionProcedure::from_name(&call_clause.procedure_name) {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(crate::query::executor::retention_ops::RetentionOperator::new(
                procedure,
                call_clause.arguments.clone(),
                &yields,
            )?));
        }

        // Agent memory: remember, recall and decision traces (#2099).
        if let Some(procedure) = crate::query::executor::memory_ops::MemoryProcedure::from_name(&call_clause.procedure_name) {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(crate::query::executor::memory_ops::MemoryOperator::new(
                procedure,
                call_clause.arguments.clone(),
                &yields,
            )?));
        }

        // In-Engine Graph Signal Processing (NDS-03b, #2655).
        if let Some(gsp_proc) =
            crate::query::executor::gsp_call::GspProcedure::from_name(&call_clause.procedure_name)
        {
            return Ok(Box::new(
                crate::query::executor::gsp_call::GspCallOperator::from_call(
                    gsp_proc,
                    &call_clause.arguments,
                    &call_clause.yield_items,
                )?,
            ));
        }
        // The teleprompter's outcomes and tool statistics (#2131).
        if let Some(procedure) = crate::query::executor::optimizer_ops::OptimizerProcedure::from_name(&call_clause.procedure_name) {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(crate::query::executor::optimizer_ops::OptimizerOperator::new(
                procedure,
                call_clause.arguments.clone(),
                &yields,
            )?));
        }

        // BM25 + vector + local expansion, fused and reranked (#1279).
        if crate::query::executor::hybrid_ops::is_procedure(&call_clause.procedure_name) {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(crate::query::executor::hybrid_ops::HybridSearchOperator::new(
                call_clause.arguments.clone(),
                &yields,
            )?));
        }

        // Similarity graphs from a vector index (#1979).
        if let Some(procedure) = crate::query::executor::vector_ops::VectorProcedure::from_name(&call_clause.procedure_name) {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(crate::query::executor::vector_ops::VectorSimilarityGraphOperator::new(
                procedure,
                call_clause.arguments.clone(),
                &yields,
            )?));
        }

        if call_clause.procedure_name == crate::query::executor::consistency_ops::NAME {
            // One optional map of rules (EVAL-08, #1737), read once here so a
            // mistyped rule is refused before anything runs.
            let config = match call_clause.arguments.as_slice() {
                [] => PropertyValue::Null,
                [arg] => match crate::query::executor::operator::eval_expression(arg, &crate::query::executor::Record::new(), store)? {
                    crate::query::executor::Value::Property(p) => p,
                    _ => {
                        return Err(ExecutionError::bad_argument(format!(
                            "{}: takes one map of rules",
                            crate::query::executor::consistency_ops::NAME
                        )))
                    }
                },
                _ => {
                    return Err(ExecutionError::bad_argument(format!(
                        "{}: takes one map of rules, e.g. `{{label: 'Person', temporal: [['born', 'died']]}}`",
                        crate::query::executor::consistency_ops::NAME
                    )))
                }
            };
            let rules = crate::query::executor::consistency_ops::Rules::from_config(&config)?;
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(
                crate::query::executor::consistency_ops::ConsistencyCheckOperator::new(rules, &yields)?,
            ));
        }

        if call_clause.procedure_name == crate::query::executor::claim_ops::NAME {
            // (claims, options) (EVAL-07, #1731), read once here so a
            // malformed claim is refused before anything runs.
            let args = &call_clause.arguments;
            if args.is_empty() || args.len() > 2 {
                return Err(ExecutionError::bad_argument(format!(
                    "{}: takes a claim (or a list of claims) and an optional map of options, \
                     e.g. `{{subject: {{name: 'Alice'}}, predicate: 'WORKS_AT', object: {{name: 'Acme'}}}}, {{functional: true}}`",
                    crate::query::executor::claim_ops::NAME
                )));
            }
            let none = crate::query::executor::Record::new();
            let read = |arg| match crate::query::executor::operator::eval_expression(arg, &none, store)? {
                crate::query::executor::Value::Property(p) => Ok(p),
                _ => Err(ExecutionError::bad_argument(format!(
                    "{}: takes maps, not nodes or relationships",
                    crate::query::executor::claim_ops::NAME
                ))),
            };
            let claims = crate::query::executor::claim_ops::Claim::many_from_value(&read(&args[0])?)?;
            let options = match args.get(1) {
                Some(arg) => crate::query::executor::claim_ops::Options::from_value(&read(arg)?)?,
                None => crate::query::executor::claim_ops::Options::default(),
            };
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(crate::query::executor::claim_ops::VerifyClaimOperator::new(
                claims, options, &yields,
            )?));
        }

        // The check-or-refuse gate over a retrieval's evidence (#2234).
        if call_clause.procedure_name == crate::query::executor::rag_verify::NAME {
            let yields: Vec<(String, Option<String>)> = call_clause
                .yield_items
                .iter()
                .map(|item| (item.name.clone(), item.alias.clone()))
                .collect();
            return Ok(Box::new(crate::query::executor::rag_verify::RagVerifyOperator::new(
                call_clause.arguments.clone(),
                &yields,
            )?));
        }

        if call_clause.procedure_name == crate::query::executor::rag_ops::NAME
            || call_clause.procedure_name == crate::query::executor::rag_ops::WITHHELD_NAME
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
            let hops = match crate::query::executor::operator::eval_expression(&args[4], &crate::query::executor::Record::new(), store) {
                Ok(crate::query::executor::Value::Property(PropertyValue::Integer(h))) if h >= 0 => h as usize,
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
            if name == crate::query::executor::rag_ops::WITHHELD_NAME {
                return Ok(Box::new(crate::query::executor::rag_ops::RagRetrieveOperator::withheld(search, hops, &yields)?));
            }
            return Ok(Box::new(crate::query::executor::rag_ops::RagRetrieveOperator::new(search, hops, &yields)?));
        }

        // Zero-Leakage Continuous-Time Dynamic Graph (CTDG) sampler & split auditor (#2656).
        if let Some(ctdg_proc) =
            crate::query::executor::ctdg_call::CtdgProcedure::from_name(&call_clause.procedure_name)
        {
            return crate::query::executor::ctdg_call::plan_ctdg_call(
                ctdg_proc,
                &call_clause.arguments,
                &call_clause.yield_items,
            );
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
                match crate::query::executor::operator::eval_expression(e, &crate::query::executor::Record::new(), store) {
                    Ok(crate::query::executor::Value::Property(pv)) => Ok(pv),
                    Ok(crate::query::executor::Value::Null) => Ok(PropertyValue::Null),
                    // `[$x, $y]` evaluates to a list of values, not a property.
                    Ok(crate::query::executor::Value::List(items)) => items
                        .into_iter()
                        .map(|v| match v {
                            crate::query::executor::Value::Property(pv) => Ok(pv),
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
            takes_no_arguments(call_clause)?;
            Ok(Box::new(crate::query::executor::operator::CheckIntegrityOperator::new()))
        } else if call_clause.procedure_name == "db.labels" {
            takes_no_arguments(call_clause)?;
            Ok(Box::new(ShowLabelsOperator::new()))
        } else if call_clause.procedure_name == "db.tier"
            || call_clause.procedure_name.eq_ignore_ascii_case("db.storageTiers")
        {
            use crate::query::executor::operator::{StorageTierAction, StorageTierOperator};
            if !call_clause.arguments.is_empty() {
                return Err(ExecutionError::RuntimeError(format!(
                    "{} takes no arguments; got {}",
                    call_clause.procedure_name,
                    call_clause.arguments.len()
                )));
            }
            Ok(Box::new(StorageTierOperator::new(StorageTierAction::Inspect)))
        } else if call_clause.procedure_name == "db.evict" {
            use crate::query::executor::operator::{StorageTierAction, StorageTierOperator};
            if !call_clause.arguments.is_empty() {
                return Err(ExecutionError::RuntimeError(format!(
                    "db.evict takes no arguments; got {}",
                    call_clause.arguments.len()
                )));
            }
            Ok(Box::new(StorageTierOperator::new(StorageTierAction::Evict)))
        } else if call_clause.procedure_name.eq_ignore_ascii_case("db.setHotBudget") {
            use crate::query::executor::operator::{StorageTierAction, StorageTierOperator};
            let bytes = match call_clause.arguments.as_slice() {
                [Expression::Literal(PropertyValue::Integer(n))] if *n >= 0 => *n as usize,
                _ => {
                    return Err(ExecutionError::RuntimeError(
                        "db.setHotBudget takes one non-negative integer byte budget"
                            .to_string(),
                    ))
                }
            };
            Ok(Box::new(StorageTierOperator::new(
                StorageTierAction::SetHotBudget(bytes),
            )))
        } else if call_clause.procedure_name == "db.relationshipTypes" {
            takes_no_arguments(call_clause)?;
            Ok(Box::new(ShowRelationshipTypesOperator::new()))
        } else if call_clause.procedure_name == "db.propertyKeys" {
            takes_no_arguments(call_clause)?;
            Ok(Box::new(ShowPropertyKeysOperator::new()))
        } else if call_clause.procedure_name == "db.schema.visualization" {
            takes_no_arguments(call_clause)?;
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
        } else if let Some(routing_proc) =
            crate::query::executor::routing_call::RoutingProcedure::from_name(
                &call_clause.procedure_name,
            )
        {
            crate::query::executor::routing_call::plan_routing_call(
                routing_proc,
                &call_clause.arguments,
                &call_clause.yield_items,
            )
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
            Ok(Box::new(crate::query::executor::udf_ops::UserProcedureOperator::new(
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
    pub(super) fn collect_applied_predicates(op: &mut OperatorBox, out: &mut Vec<Expression>) {
        if let Some(predicate) = op.filter_predicate() {
            out.extend(flatten_and_predicates(predicate));
        }
        for child in op.children_mut() {
            Self::collect_applied_predicates(child, out);
        }
    }
}

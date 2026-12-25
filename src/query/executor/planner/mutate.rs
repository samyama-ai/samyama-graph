//! Write planning: `CREATE`, `DELETE`, `SET`, `REMOVE`, `MERGE` and `FOREACH`.
//!
//! Split out of `planner.rs` (#2001); its public items are re-exported there.

use super::*;

impl QueryPlanner {
    /// Supports:
    /// - CREATE (n:Person {name: "Alice", age: 30})
    /// - CREATE (a:Person)-[:KNOWS]->(b:Person)
    /// - CREATE (a:Person)-[:KNOWS {since: 2020}]->(b:Person)
    pub(super) fn plan_create_only(&self, create_clause: &CreateClause) -> ExecutionResult<ExecutionPlan> {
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
pub(super) fn named_path_handles(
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
    pub(super) fn build_create_on_input(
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

    /// `CREATE` over `operator`. A node the pattern names that is not in
    /// `matched_vars` is created per row; every relationship is wired between
    /// the handles.
    pub(super) fn attach_create(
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
    pub(super) fn attach_delete(mut operator: OperatorBox, delete_clause: &DeleteClause) -> OperatorBox {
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
    pub(super) fn attach_set(mut operator: OperatorBox, set_clauses: &[SetClause]) -> OperatorBox {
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
    pub(super) fn attach_remove(mut operator: OperatorBox, remove_clauses: &[RemoveClause]) -> OperatorBox {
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
    pub(super) fn attach_merge(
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
}

/// The property and whole-entity items of an `ON CREATE` / `ON MATCH` block,
/// as writes in the order written (#1919). Labels are taken separately by
/// [`merge_labels`]; a property write cannot disturb a label.
pub(super) fn merge_writes(ops: &[SetOp]) -> Vec<crate::query::executor::operator::SetWrite> {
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
pub(super) fn merge_labels(ops: &[SetOp]) -> Vec<(String, Vec<Label>)> {
    ops.iter()
        .filter_map(|op| match op {
            SetOp::Labels(l) => Some((l.variable.clone(), l.labels.clone())),
            _ => None,
        })
        .collect()
}

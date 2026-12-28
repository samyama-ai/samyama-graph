//! Write operators: create, merge, delete, set, remove and foreach.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// Create node operator: CREATE (n:Person {name: "Alice"})
pub struct CreateNodeOperator {
    /// Nodes to create (label, properties, variable)
    nodes_to_create: Vec<(Vec<Label>, HashMap<String, PropertyValue>, Option<String>, Option<HashMap<String, Expression>>)>,
    /// Created node IDs (for returning)
    created_nodes: Vec<(NodeId, Option<String>)>,
    /// Current index for iteration
    current: usize,
    /// Whether creation has been executed
    executed: bool,
}

impl CreateNodeOperator {
    /// Create a new CreateNodeOperator
    pub fn new(
        nodes: Vec<(
            Vec<Label>,
            HashMap<String, PropertyValue>,
            Option<String>,
            Option<HashMap<String, Expression>>,
        )>,
    ) -> Self {
        Self {
            nodes_to_create: nodes,
            created_nodes: Vec::new(),
            current: 0,
            executed: false,
        }
    }
}

impl PhysicalOperator for CreateNodeOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        // Read-only version cannot create nodes
        Err(ExecutionError::RuntimeError(
            "CreateNodeOperator requires mutable store access. Use next_mut instead.".to_string()
        ))
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        // First call: create all nodes
        if !self.executed {
            // The nodes this CREATE has made so far, by variable. A later element may
            // read an earlier one -- `CREATE (a {id: 0}), (:B {ref: a.id})` -- and
            // evaluating against an empty row made that an error (TCK With2 [1],
            // WithSkipLimit1 [1], WithSkipLimit2 [2]).
            let mut scope = Record::new();
            for (labels, properties, variable, property_exprs) in &self.nodes_to_create {
                // With no input row, only the nodes this CREATE has made so far are
                // bound. Anything else a value refers to is an error rather than a
                // silent null -- quietly storing nothing for a property is the failure
                // this check exists to remove. Evaluated before the node exists: the
                // node being created is not in `scope`, so nothing here can read it,
                // and the values decide whether a node is created at all (#2176).
                let mut evaluated: HashMap<String, PropertyValue> = HashMap::new();
                if let Some(exprs) = property_exprs {
                    for (key, expr) in exprs {
                        match eval_expression(expr, &scope, store).ok().as_ref().and_then(storable_property) {
                            Some(p) => {
                                evaluated.insert(key.clone(), p);
                            }
                            None => {
                                return Err(ExecutionError::RuntimeError(format!(
                                    "CREATE property `{key}` refers to a variable that is not bound here; bind it first with MATCH, WITH or UNWIND"
                                )));
                            }
                        }
                    }
                }

                // A key held under an `onDuplicate: 'update'` constraint: the
                // holder is updated and bound in place of a new node (#2176).
                if let Some(node_id) =
                    create_as_update(store, tenant_id, labels, properties, &evaluated)?
                {
                    if let Some(v) = variable {
                        scope.bind(v.clone(), Value::NodeRef(node_id));
                    }
                    self.created_nodes.push((node_id, variable.clone()));
                    continue;
                }

                // The whole label set at once, which for `CREATE ({...})` is
                // empty. Passing a "primary" label meant an unlabelled node was
                // created with `Label("")` (#625).
                // Refused before the node exists, not after it fails to persist: a
                // quota breach is a rejected write, not a durability failure (#1483).
                store.admit_node().map_err(write_error)?;
                let node_id = store.create_node_with_labels(labels.iter().cloned());

                // Set properties using store.set_node_property to trigger indexing
                for (key, value) in properties.iter().chain(evaluated.iter()) {
                    if let Err(e) = store.set_node_property(tenant_id, node_id, key.clone(), value.clone())
                    {
                        // A rejected property must not leave a half-built node behind.
                        let _ = store.delete_node(tenant_id, node_id);
                        return Err(ExecutionError::GraphError(e.to_string()));
                    }
                }

                if let Some(v) = variable {
                    scope.bind(v.clone(), Value::NodeRef(node_id));
                }
                self.created_nodes.push((node_id, variable.clone()));
            }
            self.executed = true;
        }

        // One row, binding *every* node this CREATE made — not one row per node.
        //
        // `CREATE (a), (b) RETURN a, b` is a single row in Cypher with both
        // bound. Emitting a record per node gave two rows, neither of which had
        // both, so the RETURN failed with "Variable not found: b" while the
        // nodes themselves were created correctly (#614). The relationship form
        // was unaffected because `CreateNodesAndEdgesOperator` merges the
        // bindings above this operator — which is why the bug looked like it
        // was about commas rather than about rows.
        if self.current > 0 || self.created_nodes.is_empty() {
            return Ok(None);
        }
        self.current = 1;

        let mut record = Record::new();
        for (idx, (node_id, variable)) in self.created_nodes.iter().enumerate() {
            let node = store.get_node(*node_id).ok_or_else(|| {
                ExecutionError::RuntimeError(format!("Created node {:?} not found", node_id))
            })?;
            // Anonymous nodes still get a name, so persistence and edge wiring
            // can find them; it is kept out of `output_columns` by the planner.
            let bind_name = match variable {
                Some(var) => var.clone(),
                None => format!("__created_node_{idx}"),
            };
            record.bind(bind_name, Value::Node(*node_id, Box::new(node.clone())));
        }

        Ok(Some(record))
    }

    fn reset(&mut self) {
        self.current = 0;
        // Note: We don't reset executed flag - nodes are already created
    }

    fn is_mutating(&self) -> bool {
        true
    }
    fn describe(&self) -> OperatorDescription {
        let nodes: Vec<String> = self
            .nodes_to_create
            .iter()
            .map(|(labels, properties, variable, property_exprs)| {
                format_created_node(
                    variable.as_deref(),
                    labels,
                    &format_properties(Some(properties), property_exprs.as_ref()),
                )
            })
            .collect();
        OperatorDescription {
            name: "CreateNode".to_string(),
            details: nodes.join(", "),
            children: Vec::new(),
        }
    }
}

/// Create edge operator: `CREATE (a)-[:KNOWS]->(b)`
pub struct CreateEdgeOperator {
    /// Input operator (provides source/target nodes from MATCH)
    input: Option<OperatorBox>,
    /// Edge pattern to create: (source_var, target_var, edge_type, properties, edge_var)
    edge_pattern: (String, String, EdgeType, HashMap<String, PropertyValue>, Option<String>),
    /// Created edges
    created_edges: Vec<(crate::graph::EdgeId, Option<String>)>,
    /// Current index
    current: usize,
    /// Whether we've processed input
    processed: bool,
}

impl CreateEdgeOperator {
    /// Create a new CreateEdgeOperator
    pub fn new(
        input: Option<OperatorBox>,
        source_var: String,
        target_var: String,
        edge_type: EdgeType,
        properties: HashMap<String, PropertyValue>,
        edge_var: Option<String>,
    ) -> Self {
        Self {
            input,
            edge_pattern: (source_var, target_var, edge_type, properties, edge_var),
            created_edges: Vec::new(),
            current: 0,
            processed: false,
        }
    }
}

impl PhysicalOperator for CreateEdgeOperator {
    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        self.input.iter_mut().collect()
    }

    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "CreateEdgeOperator requires mutable store access. Use next_mut instead.".to_string()
        ))
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        let (source_var, target_var, edge_type, properties, edge_var) = &self.edge_pattern;

        // Process input records and create edges
        if !self.processed {
            if let Some(ref mut input) = self.input {
                // Create edge for each input record
                while let Some(record) = input.next_mut(store, tenant_id)? {
                    let source_val = record.get(source_var)
                        .ok_or_else(|| ExecutionError::VariableNotFound(source_var.clone()))?;
                    let target_val = record.get(target_var)
                        .ok_or_else(|| ExecutionError::VariableNotFound(target_var.clone()))?;

                    let source_id = source_val.node_id()
                        .ok_or_else(|| ExecutionError::TypeError(format!("{} is not a node", source_var)))?;
                    let target_id = target_val.node_id()
                        .ok_or_else(|| ExecutionError::TypeError(format!("{} is not a node", target_var)))?;

                    let edge_id = store.create_edge(source_id, target_id, edge_type.clone())
                        .map_err(write_error)?;

                    // Set properties on edge via DS-07c sparse map
                    for (key, value) in properties {
                        store.set_edge_property_sparse(edge_id, key.clone(), value.clone());
                    }

                    self.created_edges.push((edge_id, edge_var.clone()));
                }
            }
            self.processed = true;
        }

        // Return created edges one by one
        if self.current >= self.created_edges.len() {
            return Ok(None);
        }

        let (edge_id, variable) = &self.created_edges[self.current];
        self.current += 1;

        let edge = store.get_edge(*edge_id)
            .ok_or_else(|| ExecutionError::RuntimeError(format!("Created edge {:?} not found", edge_id)))?;

        let mut record = Record::new();
        // Always bind created edge — use variable name if provided, otherwise
        // generate an internal name so persistence code can discover it.
        let bind_name = match variable {
            Some(var) => var.clone(),
            None => format!("__created_edge_{}", self.current - 1),
        };
        record.bind(bind_name, Value::Edge(*edge_id, Box::new(edge.clone())));

        Ok(Some(record))
    }

    fn reset(&mut self) {
        if let Some(ref mut input) = self.input {
            input.reset();
        }
        self.current = 0;
        self.processed = false;
        self.created_edges.clear();
    }

    fn is_mutating(&self) -> bool {
        true
    }
    fn describe(&self) -> OperatorDescription {
        let (source, target, edge_type, properties, edge_var) = &self.edge_pattern;
        OperatorDescription {
            name: "CreateEdge".to_string(),
            details: format_created_edge(
                source,
                target,
                edge_type,
                edge_var.as_deref(),
                &format_properties(Some(properties), None),
            ),
            children: match &self.input {
                Some(input) => vec![input.describe()],
                None => Vec::new(),
            },
        }
    }
}

/// Combined operator for CREATE patterns with both nodes and edges
/// Example: `CREATE (a:Person)-[:KNOWS]->(b:Person)`
/// This operator first creates all nodes, then creates edges between them
pub struct CreateNodesAndEdgesOperator {
    /// Node creation operator
    node_operator: OperatorBox,
    /// Edges to create: (source_var, target_var, edge_type, literal properties,
    /// edge_var, property expressions).
    ///
    /// The expressions are the row-dependent half -- `{num: x}` from an UNWIND.
    /// Without them `CREATE ()-[r:R {num: x}]->()` made the relationship and
    /// left `r.num` null, which is a wrong answer rather than a missing one
    /// (#649). The node side of this operator has carried them since #467.
    edges_to_create: Vec<EdgeToCreate>,
    /// Variable to NodeId mapping (built during node creation)
    var_to_node_id: HashMap<String, NodeId>,
    /// Created edges
    created_edges: Vec<(crate::graph::EdgeId, crate::graph::Edge, Option<String>)>,
    /// Current phase: 0 = creating nodes, 1 = creating edges, 2 = returning results
    phase: usize,
    /// Current index for returning results
    result_index: usize,
    /// All results to return (nodes first, then edges)
    results: Vec<(Option<String>, Value)>,
}

impl CreateNodesAndEdgesOperator {
    /// Create a new CreateNodesAndEdgesOperator
    pub fn new(
        node_operator: OperatorBox,
        edges_to_create: Vec<EdgeToCreate>,
    ) -> Self {
        Self {
            node_operator,
            edges_to_create,
            var_to_node_id: HashMap::new(),
            created_edges: Vec::new(),
            phase: 0,
            result_index: 0,
            results: Vec::new(),
        }
    }
}

impl PhysicalOperator for CreateNodesAndEdgesOperator {
    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.node_operator]
    }

    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "CreateNodesAndEdgesOperator requires mutable store access. Use next_mut instead.".to_string()
        ))
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        // Phase 0: Create all nodes and collect their IDs
        if self.phase == 0 {
            while let Some(record) = self.node_operator.next_mut(store, tenant_id)? {
                // Extract variable and node from record
                for (var, value) in record.bindings().iter() {
                    if let Value::Node(node_id, node) = value {
                        self.var_to_node_id.insert(var.to_string(), *node_id);
                        self.results.push((Some(var.to_string()), Value::Node(*node_id, node.clone())));
                    }
                }
            }
            self.phase = 1;
        }

        // Phase 1: Create all edges
        if self.phase == 1 {
            for (source_var, target_var, edge_type, properties, edge_var, exprs) in
                &self.edges_to_create
            {
                let source_id = self.var_to_node_id.get(source_var)
                    .ok_or_else(|| ExecutionError::VariableNotFound(source_var.clone()))?;
                let target_id = self.var_to_node_id.get(target_var)
                    .ok_or_else(|| ExecutionError::VariableNotFound(target_var.clone()))?;

                // Non-literal property values, evaluated before the edge is
                // created so the immutable borrow ends first.
                //
                // This operator discarded them (`_exprs`), and the literal map
                // carries a `Null` placeholder for each -- so
                // `CREATE ()-[:R {xs: [date('1984-10-11')]}]->()` reported
                // success and stored `xs = null`. Silent data loss on the write
                // path, which no read can distinguish from a property that was
                // never set (#831).
                let mut evaluated: Vec<(String, PropertyValue)> = Vec::new();
                if let Some(exprs) = exprs {
                    // The nodes this CREATE made are bound, so `-[:R {w: a.id}]->`
                    // reads `a` as a later node pattern does.
                    let mut scope = Record::new();
                    for (var, id) in &self.var_to_node_id {
                        scope.bind(var.clone(), Value::NodeRef(*id));
                    }
                    for (key, expr) in exprs {
                        if let Some(pv) =
                            storable_property(&eval_expression(expr, &scope, store)?)
                        {
                            evaluated.push((key.clone(), pv));
                        }
                    }
                }

                let edge_id = store.create_edge(*source_id, *target_id, edge_type.clone())
                    .map_err(write_error)?;

                // Set properties on edge via DS-07c sparse map. The evaluated
                // expressions go last so they overwrite the placeholders.
                for (key, value) in properties {
                    store.set_edge_property_sparse(edge_id, key.clone(), value.clone());
                }
                for (key, value) in evaluated {
                    store.set_edge_property_sparse(edge_id, key, value);
                }

                // Always track created edges for persistence (even without variable names)
                if let Some(edge) = store.get_edge(edge_id) {
                    let var_name = edge_var.clone().or_else(|| Some(format!("__created_edge_{}", self.created_edges.len())));
                    self.results.push((var_name, Value::Edge(edge_id, Box::new(edge.clone()))));
                    self.created_edges.push((edge_id, edge, edge_var.clone()));
                }
            }
            self.phase = 2;
        }

        // Phase 2: Emit a single record with ALL pattern bindings.
        //
        // openCypher semantics: `CREATE (a)-[r:R]->(b) RETURN a.name, b.name`
        // produces ONE row where a, r, and b are all in scope. Emitting one
        // record per created entity used to leave RETURN unable to resolve
        // the second variable (regression #196).
        if self.result_index > 0 {
            return Ok(None);
        }
        self.result_index = 1;

        let mut record = Record::new();
        for (var, value) in &self.results {
            if let Some(v) = var {
                record.bind(v.clone(), value.clone());
            }
        }
        Ok(Some(record))
    }

    fn reset(&mut self) {
        self.node_operator.reset();
        self.var_to_node_id.clear();
        self.created_edges.clear();
        self.phase = 0;
        self.result_index = 0;
        self.results.clear();
    }

    fn is_mutating(&self) -> bool {
        true
    }
    fn describe(&self) -> OperatorDescription {
        let edges: Vec<String> = self.edges_to_create.iter().map(format_edge_to_create).collect();
        OperatorDescription {
            name: "CreateNodesAndEdges".to_string(),
            details: edges.join(", "),
            children: vec![self.node_operator.describe()],
        }
    }
}

/// Operator for MATCH...CREATE queries
/// Example: `MATCH (a:Trial {id: 'NCT001'}), (b:Condition {mesh_id: 'D001'}) CREATE (a)-[:STUDIES]->(b)`
/// This operator takes matched nodes and creates edges between them
/// `(source_var, target_var, edge_type, literal properties, edge_var,
/// property expressions)` for one relationship a CREATE has to build.
pub type EdgeToCreate = (
    String,
    String,
    EdgeType,
    HashMap<String, PropertyValue>,
    Option<String>,
    Option<HashMap<String, Expression>>,
);

pub struct MatchCreateEdgeOperator {
    /// Input operator (MATCH results)
    input: OperatorBox,
    /// Nodes in the CREATE pattern that the MATCH did not bind, and must therefore be
    /// created fresh for every matched row: (handle, labels, properties). Previously these
    /// were ignored entirely, so `MATCH (p) CREATE (p)-[:R]->(c:C {..})` created neither
    /// the node nor the edge and reported success.
    nodes_to_create: Vec<(String, Vec<Label>, HashMap<String, PropertyValue>, Option<HashMap<String, Expression>>)>,
    /// Edges to create: (source_var, target_var, edge_type, literal properties,
    /// edge_var, property expressions).
    ///
    /// The expressions are the row-dependent half -- `{num: x}` from an UNWIND.
    /// Without them `CREATE ()-[r:R {num: x}]->()` made the relationship and
    /// left `r.num` null, which is a wrong answer rather than a missing one
    /// (#649). The node side of this operator has carried them since #467.
    edges_to_create: Vec<EdgeToCreate>,
    /// Whether edges have been created for current batch
    done: bool,
    /// Results to return
    results: Vec<Record>,
    /// Current result index
    result_index: usize,
}

impl MatchCreateEdgeOperator {
    /// Create a new MatchCreateEdgeOperator
    pub fn new(
        input: OperatorBox,
        edges_to_create: Vec<EdgeToCreate>,
    ) -> Self {
        Self::with_nodes(input, Vec::new(), edges_to_create)
    }

    /// As `new`, plus the CREATE-pattern nodes the MATCH did not bind. Those are created
    /// once per matched row, then bound under their handle so the edge wiring below can
    /// reference them exactly like a matched variable.
    pub fn with_nodes(
        input: OperatorBox,
        nodes_to_create: Vec<(String, Vec<Label>, HashMap<String, PropertyValue>, Option<HashMap<String, Expression>>)>,
        edges_to_create: Vec<EdgeToCreate>,
    ) -> Self {
        Self {
            input,
            nodes_to_create,
            edges_to_create,
            done: false,
            results: Vec::new(),
            result_index: 0,
        }
    }
}

impl PhysicalOperator for MatchCreateEdgeOperator {
    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "MatchCreateEdgeOperator requires mutable store access. Use next_mut instead.".to_string()
        ))
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        // First pass: process all matched records and create edges
        if !self.done {
            while let Some(record) = self.input.next_mut(store, tenant_id)? {
                // CREATE runs once per matched row, so any pattern node the MATCH did not
                // bind is a *new* node for this row. Bind it under its handle first; the
                // edge wiring below then treats it exactly like a matched variable.
                let mut record = record;
                for (handle, labels, properties, property_exprs) in &self.nodes_to_create {
                    // Non-literal property values (`{id: row.id}`) are evaluated against
                    // this row, so each created node gets the value belonging to its own
                    // match rather than a constant. Before the node exists, because the
                    // values decide whether one is created (#2176).
                    let mut evaluated: HashMap<String, PropertyValue> = HashMap::new();
                    if let Some(exprs) = property_exprs {
                        for (key, expr) in exprs {
                            let value = eval_expression(expr, &record, store)?;
                            let pv = match value {
                                Value::Null => PropertyValue::Null,
                                other => match storable_property(&other) {
                                    Some(p) => p,
                                    None => {
                                        return Err(ExecutionError::TypeError(format!(
                                            "property `{key}` must be a scalar, got {other:?}"
                                        )))
                                    }
                                },
                            };
                            evaluated.insert(key.clone(), pv);
                        }
                    }
                    // A key held under an `onDuplicate: 'update'` constraint: the
                    // holder is updated and bound for this row (#2176).
                    if let Some(node_id) =
                        create_as_update(store, tenant_id, labels, properties, &evaluated)?
                    {
                        if let Some(node) = store.get_node(node_id) {
                            record
                                .bind(handle.clone(), Value::Node(node_id, Box::new(node.clone())));
                        }
                        continue;
                    }
                    // Refused before the node exists, not after it fails to persist: a
                    // quota breach is a rejected write, not a durability failure (#1483).
                    store.admit_node().map_err(write_error)?;
                    let node_id = store.create_node_with_labels(labels.iter().cloned());
                    for (key, value) in properties.iter().chain(evaluated.iter()) {
                        if let Err(e) = store.set_node_property(tenant_id, node_id, key.clone(), value.clone())
                        {
                            // A rejected property must not leave a half-built node behind.
                            let _ = store.delete_node(tenant_id, node_id);
                            return Err(ExecutionError::GraphError(e.to_string()));
                        }
                    }
                    if let Some(node) = store.get_node(node_id) {
                        record.bind(handle.clone(), Value::Node(node_id, Box::new(node.clone())));
                    }
                }

                // For each matched record, create the specified edges
                for (source_var, target_var, edge_type, properties, edge_var, property_exprs) in
                    &self.edges_to_create
                {
                    // Get source node ID from record bindings
                    let source_id = match record.get(source_var).and_then(|v| v.node_id()) {
                        Some(id) => id,
                        None => continue, // Skip if source not found
                    };

                    // Get target node ID from record bindings
                    let target_id = match record.get(target_var).and_then(|v| v.node_id()) {
                        Some(id) => id,
                        None => continue, // Skip if target not found
                    };

                    // Create the edge
                    let edge_id = store.create_edge(source_id, target_id, edge_type.clone())
                        .map_err(write_error)?;

                    // Set properties on edge via DS-07c sparse map
                    for (key, value) in properties {
                        store.set_edge_property_sparse(edge_id, key.clone(), value.clone());
                    }
                    // Property values that are expressions rather than
                    // literals -- crucially including the loop variable. These
                    // live in `property_exprs`, and not evaluating them made
                    // `CREATE ()-[r:R {num: x}]->()` build the right number of
                    // relationships with none of the data (#649), the same
                    // defect the node side had in #467.
                    if let Some(exprs) = property_exprs {
                        for (key, expr) in exprs {
                            if let Some(pv) =
                                storable_property(&eval_expression(expr, &record, store)?)
                            {
                                store.set_edge_property_sparse(edge_id, key.clone(), pv);
                            }
                        }
                    }

                    // Property values that are expressions rather than
                    // literals -- crucially including the loop variable. These
                    // live in `property_exprs`, and not evaluating them made
                    // `CREATE ()-[r:R {num: x}]->()` build the right number of
                    // relationships with none of the data (#649), the same
                    // defect the node side had in #467.
                    if let Some(exprs) = property_exprs {
                        for (key, expr) in exprs {
                            if let Some(pv) =
                                storable_property(&eval_expression(expr, &record, store)?)
                            {
                                store.set_edge_property_sparse(edge_id, key.clone(), pv);
                            }
                        }
                    }

                    // Build result record with the created edge
                    let mut result_record = record.clone();
                    if let Some(edge) = store.get_edge(edge_id) {
                        let value = Value::Edge(edge_id, Box::new(edge));
                        // Under the pattern's own name as well as the internal
                        // one. Binding only `_edge` meant
                        // `CREATE ()-[r:R {num: x}]->() RETURN r.num` could not
                        // find `r`: the edge existed, with the right
                        // properties, under a name the query never wrote
                        // (#649).
                        if let Some(var) = edge_var {
                            result_record.bind(var.clone(), value.clone());
                        }
                        result_record.bind("_edge".to_string(), value);
                    }
                    self.results.push(result_record);
                }

                // A CREATE that only adds nodes (no relationship segment) still produced a
                // row for this match; without this the row -- and any RETURN over it --
                // would vanish.
                if self.edges_to_create.is_empty() {
                    self.results.push(record);
                }
            }
            self.done = true;
        }

        // Return results one by one
        if self.result_index >= self.results.len() {
            return Ok(None);
        }

        let result = self.results[self.result_index].clone();
        self.result_index += 1;
        Ok(Some(result))
    }

    fn reset(&mut self) {
        self.input.reset();
        self.done = false;
        self.results.clear();
        self.result_index = 0;
    }

    fn is_mutating(&self) -> bool {
        true
    }
    fn describe(&self) -> OperatorDescription {
        let mut parts: Vec<String> = self
            .nodes_to_create
            .iter()
            .map(|(handle, labels, properties, property_exprs)| {
                format_created_node(
                    Some(handle),
                    labels,
                    &format_properties(Some(properties), property_exprs.as_ref()),
                )
            })
            .collect();
        parts.extend(self.edges_to_create.iter().map(format_edge_to_create));
        OperatorDescription {
            name: "MatchCreateEdge".to_string(),
            details: parts.join(", "),
            children: vec![self.input.describe()],
        }
    }
}

/// Operator for MATCH...MERGE edge patterns.
/// Checks if edge exists between bound endpoints before creating.
pub struct MatchMergeEdgeOperator {
    input: OperatorBox,
    /// (source_var, target_var, edge_type, properties, edge_var, undirected)
    ///
    /// `undirected` is `-[r:T]-`, which matches a relationship either way
    /// round. It used to be dropped, so this operator looked only for
    /// `source -> target` and MERGE created a duplicate beside an existing
    /// `target -> source` (#938).
    edges_to_merge: Vec<(String, String, EdgeType, HashMap<String, PropertyValue>, Option<String>, bool)>,
    /// The non-literal half of each relationship's property map, by position
    /// in `edges_to_merge`: `{id: r.id}` from an UNWIND, `{k: a.name}` from a
    /// bound node. `edges_to_merge` carries only the literals, and these were
    /// never handed over, so `UNWIND $rows AS r MATCH (a), (b) MERGE
    /// (a)-[:T {id: r.id}]->(b)` matched any `:T` between the pair and created
    /// edges without the property -- two rows for one pair wrote one edge,
    /// with no `id`, and reported success. #642 fixed the node half.
    property_exprs: Vec<Option<HashMap<String, Expression>>>,
    /// `ON CREATE SET` property and whole-entity writes, in the order written;
    /// see `MergeOperator` (#874, #1919).
    on_create_writes: Vec<SetWrite>,
    on_match_writes: Vec<SetWrite>,
    done: bool,
    results: Vec<Record>,
    result_index: usize,
}

impl MatchMergeEdgeOperator {
    pub fn new(
        input: OperatorBox,
        edges_to_merge: Vec<(String, String, EdgeType, HashMap<String, PropertyValue>, Option<String>, bool)>,
        on_create_set: Vec<(String, String, Expression)>,
        on_match_set: Vec<(String, String, Expression)>,
    ) -> Self {
        let writes = |items: Vec<(String, String, Expression)>| {
            items.into_iter().map(|(v, p, e)| SetWrite::Property(v, p, e)).collect()
        };
        Self {
            input,
            edges_to_merge,
            property_exprs: Vec::new(),
            on_create_writes: writes(on_create_set),
            on_match_writes: writes(on_match_set),
            done: false,
            results: Vec::new(),
            result_index: 0,
        }
    }

    /// Attach the whole-entity `ON CREATE`/`ON MATCH SET` items (#874),
    /// after the property items. [`MatchMergeEdgeOperator::with_ordered_sets`]
    /// keeps the order between the two kinds.
    pub fn with_entity_sets(
        mut self,
        on_create: Vec<(String, bool, Expression)>,
        on_match: Vec<(String, bool, Expression)>,
    ) -> Self {
        self.on_create_writes
            .extend(on_create.into_iter().map(|(v, m, e)| SetWrite::Entity(v, m, e)));
        self.on_match_writes
            .extend(on_match.into_iter().map(|(v, m, e)| SetWrite::Entity(v, m, e)));
        self
    }

    /// Attach each relationship's non-literal properties, in the order of
    /// `edges_to_merge`. A missing entry means the pattern has none.
    pub fn with_property_exprs(mut self, exprs: Vec<Option<HashMap<String, Expression>>>) -> Self {
        self.property_exprs = exprs;
        self
    }
    /// The `ON CREATE` / `ON MATCH` writes, applied in exactly this order
    /// (#1919). Replaces whatever `new` and `with_entity_sets` were given.
    pub fn with_ordered_sets(mut self, on_create: Vec<SetWrite>, on_match: Vec<SetWrite>) -> Self {
        self.on_create_writes = on_create;
        self.on_match_writes = on_match;
        self
    }

    /// Apply `writes` to the merged relationship, in order.
    ///
    /// Only the writes naming the relationship variable (or the internal
    /// `_edge`) touch it, as before.
    fn apply_writes(
        writes: &[SetWrite],
        edge_var: Option<&str>,
        target: &Value,
        record: &Record,
        store: &mut GraphStore,
        tenant_id: &str,
    ) -> ExecutionResult<()> {
        let Value::EdgeRef(edge_id, ..) = target else { return Ok(()) };
        let names_edge = |var: &str| edge_var == Some(var) || var == "_edge";
        for write in writes {
            match write {
                SetWrite::Property(var, prop, expr) if names_edge(var) => {
                    let val = eval_expression(expr, record, store)?;
                    // Setting null removes the property (#874).
                    match val {
                        Value::Property(PropertyValue::Null) | Value::Null => {
                            store.remove_edge_property(*edge_id, prop);
                        }
                        Value::Property(pv) => {
                            store
                                .set_edge_property(*edge_id, prop.clone(), pv)
                                .map_err(write_error)?;
                        }
                        _ => {}
                    }
                }
                SetWrite::Entity(var, merge, expr) if names_edge(var) => {
                    let value = eval_expression(expr, record, store)?;
                    apply_entity_assignment(target, &value, *merge, store, tenant_id)?;
                }
                _ => {}
            }
        }
        Ok(())
    }
}

impl PhysicalOperator for MatchMergeEdgeOperator {
    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError("MatchMergeEdgeOperator requires mutable store access".to_string()))
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if !self.done {
            while let Some(record) = self.input.next_mut(store, tenant_id)? {
                for (i, (source_var, target_var, edge_type, literal_properties, edge_var, undirected)) in
                    self.edges_to_merge.iter().enumerate()
                {
                    // Resolved against this row, and the one map used both to
                    // match and to create -- the property #642 holds to for
                    // nodes: a MERGE that searched on one set of values and
                    // wrote another would create an edge its own pattern
                    // could not find, and running it twice would make two.
                    let resolved = MergeOperator::resolved_props(
                        Some(literal_properties),
                        self.property_exprs.get(i).and_then(|e| e.as_ref()),
                        &record,
                        store,
                    )?
                    .unwrap_or_default();
                    let properties = &resolved;
                    let source_id = match record.get(source_var).and_then(|v| v.node_id()) {
                        Some(id) => id,
                        None => continue,
                    };
                    let target_id = match record.get(target_var).and_then(|v| v.node_id()) {
                        Some(id) => id,
                        None => continue,
                    };

                    // **Every** existing match, not the first. MERGE is
                    // match-or-create, and when it matches it binds each match
                    // as its own row: over two `:TYPE` relationships between
                    // the same pair, `MERGE (a)-[r:TYPE]->(b) RETURN count(r)`
                    // is 2, and taking one made it 1 (#968). The node half of
                    // the same defect was #956.
                    //
                    // For `-[r:T]-`, either way round; the pattern's own
                    // direction comes first, so when relationships exist both
                    // ways the order is deterministic.
                    let mut existing_all =
                        store.edges_between(source_id, target_id, Some(edge_type));
                    if *undirected {
                        existing_all
                            .extend(store.edges_between(target_id, source_id, Some(edge_type)));
                    }
                    // The pattern's inline properties narrow what counts as a
                    // match. `edges_between` knows only the endpoints and the
                    // type, so without this `MERGE (a)-[r:T {k: v}]->(b)`
                    // matched a relationship with the wrong `k` and created
                    // nothing -- and, once every match was emitted rather than
                    // the first, returned it as an extra row.
                    if !properties.is_empty() {
                        existing_all.retain(|eid| {
                            properties
                                .iter()
                                .all(|(k, v)| PropertyValue::matches_stored(store.edge_property(*eid, k).as_ref(), v))
                        });
                    }

                    for edge_id in &existing_all {
                        let edge_id = *edge_id;
                        let mut result_record = record.clone();
                        {
                        // Edge exists — apply ON MATCH SET, in the order written.
                        let matched_target = Value::EdgeRef(
                            edge_id,
                            source_id,
                            target_id,
                            edge_type.clone(),
                        );
                        Self::apply_writes(
                            &self.on_match_writes,
                            edge_var.as_deref(),
                            &matched_target,
                            &result_record,
                            store,
                            tenant_id,
                        )?;
                        if let Some(ref ev) = edge_var {
                            if let Some(edge) = store.get_edge(edge_id) {
                                result_record.bind(ev.clone(), Value::Edge(edge_id, Box::new(edge.clone())));
                            }
                        }
                        }
                            self.results.push(result_record);
                    }

                    let mut result_record = record.clone();
                    if existing_all.is_empty() {
                        // Nothing matched — create it + apply ON CREATE SET
                        let edge_id = store.create_edge(source_id, target_id, edge_type.clone())
                            .map_err(write_error)?;

                        for (key, value) in properties {
                            store
                                .set_edge_property(edge_id, key.clone(), value.clone())
                                .map_err(write_error)?;
                        }

                        // ON CREATE SET, `r = a` / `r += {…}` included (#874), in
                        // the order written (#1919).
                        let target = Value::EdgeRef(
                            edge_id,
                            source_id,
                            target_id,
                            edge_type.clone(),
                        );
                        Self::apply_writes(
                            &self.on_create_writes,
                            edge_var.as_deref(),
                            &target,
                            &result_record,
                            store,
                            tenant_id,
                        )?;

                        if let Some(ref ev) = edge_var {
                            if let Some(edge) = store.get_edge(edge_id) {
                                result_record.bind(ev.clone(), Value::Edge(edge_id, Box::new(edge.clone())));
                            }
                        }
                        // Inside the branch. Left outside, a pattern that
                        // *matched* also pushed this bare record, with the
                        // relationship variable unbound -- VariableNotFound at
                        // read time, and an extra row before that.
                        self.results.push(result_record);
                    }
                }
            }
            self.done = true;
        }

        if self.result_index >= self.results.len() {
            return Ok(None);
        }
        let result = self.results[self.result_index].clone();
        self.result_index += 1;
        Ok(Some(result))
    }

    fn reset(&mut self) {
        self.input.reset();
        self.done = false;
        self.results.clear();
        self.result_index = 0;
    }

    fn is_mutating(&self) -> bool { true }
    fn describe(&self) -> OperatorDescription {
        let mut parts: Vec<String> = self
            .edges_to_merge
            .iter()
            .enumerate()
            .map(|(i, (source, target, edge_type, properties, edge_var, undirected))| {
                let edge = format!(
                    "[{}:{}{}]",
                    edge_var.as_deref().unwrap_or(""),
                    edge_type.as_str(),
                    format_properties(
                        Some(properties),
                        self.property_exprs.get(i).and_then(|e| e.as_ref())
                    )
                );
                if *undirected {
                    format!("({})-{}-({})", source, edge, target)
                } else {
                    format!("({})-{}->({})", source, edge, target)
                }
            })
            .collect();
        parts.extend(format_merge_sets("ON CREATE SET", &self.on_create_writes, &[]));
        parts.extend(format_merge_sets("ON MATCH SET", &self.on_match_writes, &[]));
        OperatorDescription {
            name: "MatchMergeEdge".to_string(),
            details: parts.join(" "),
            children: vec![self.input.describe()],
        }
    }
}

/// Delete operator: DELETE n or DETACH DELETE n
pub struct DeleteOperator {
    input: OperatorBox,
    /// The expressions written after `DELETE`, not the names among them.
    ///
    /// This held `Vec<String>` and the planner filtered the clause down to
    /// `Expression::Variable`, so every other way of naming an entity --
    /// a map field, a list element, a path -- was dropped on the floor and
    /// the delete silently did nothing (#891).
    targets: Vec<Expression>,
    detach: bool,
}

impl DeleteOperator {
    pub fn new(input: OperatorBox, targets: Vec<Expression>, detach: bool) -> Self {
        Self { input, targets, detach }
    }

    /// Entities reachable from a `DELETE` target, in the order they are found.
    ///
    /// A path or a list is a container of entities, and Cypher deletes what is
    /// inside it. Nested containers recurse; anything that is not an entity is
    /// ignored here -- `validate_delete_targets` is what refuses those (#887).
    fn collect_entities(value: &Value, nodes: &mut Vec<crate::graph::types::NodeId>, edges: &mut Vec<crate::graph::types::EdgeId>) {
        match value {
            Value::Node(id, _) | Value::NodeRef(id) => nodes.push(*id),
            Value::Edge(id, _) | Value::EdgeRef(id, ..) => edges.push(*id),
            Value::Path { nodes: path_nodes, edges: path_edges } => {
                edges.extend(path_edges.iter().copied());
                nodes.extend(path_nodes.iter().copied());
            }
            Value::List(items) => {
                for item in items {
                    Self::collect_entities(item, nodes, edges);
                }
            }
            Value::Map(entries) => {
                for item in entries.values() {
                    Self::collect_entities(item, nodes, edges);
                }
            }
            _ => {}
        }
    }
}

impl PhysicalOperator for DeleteOperator {
    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        self.input.next(store)
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if let Some(record) = self.input.next_mut(store, tenant_id)? {
            let mut nodes: Vec<crate::graph::types::NodeId> = Vec::new();
            let mut edges: Vec<crate::graph::types::EdgeId> = Vec::new();
            // The variable each node was named by, so a refusal can say
            // which one and point at it.
            let mut named: HashMap<crate::graph::types::NodeId, String> = HashMap::new();
            for target in &self.targets {
                // An unresolvable target is not a silent no-op here: it means
                // the row never bound what the query named, and deleting the
                // rest of the row while ignoring that is how #887 hid.
                let value = eval_expression(target, &record, store)?;
                if let (Expression::Variable(v), Value::Node(id, _) | Value::NodeRef(id)) =
                    (target, &value)
                {
                    named.insert(*id, v.clone());
                }
                Self::collect_entities(&value, &mut nodes, &mut edges);
            }
            // Edges first: deleting a node may take its edges with it, and an
            // edge id that has already gone is not an error worth reporting.
            for edge_id in edges {
                let _ = store.delete_edge(edge_id);
            }
            for node_id in nodes {
                if self.detach {
                    let out_edges: Vec<_> = store.get_outgoing_edges(node_id).iter().map(|e| e.id).collect();
                    let in_edges: Vec<_> = store.get_incoming_edges(node_id).iter().map(|e| e.id).collect();
                    for eid in out_edges.into_iter().chain(in_edges) {
                        let _ = store.delete_edge(eid);
                    }
                } else {
                    // A plain DELETE must refuse a node that still has
                    // relationships. `store.delete_node` removes them itself,
                    // so without this check `DELETE n` silently behaved as
                    // `DETACH DELETE n` -- the graph stayed consistent and
                    // relationships the query never mentioned disappeared
                    // (#946). The whole reason Cypher separates the two is
                    // that this is a decision the user has to make out loud.
                    //
                    // Checked here, not at plan time: `MATCH (a)-[r]->(b)
                    // DELETE r, a` is legal because the relationship goes
                    // first, and by this point the node is unconnected. That
                    // is why edges are deleted before nodes above.
                    //
                    // Both directions, or `DELETE b` on `(a)-[r]->(b)` would
                    // still cascade.
                    let attached = store.get_outgoing_edges(node_id).len()
                        + store.get_incoming_edges(node_id).len();
                    if attached > 0 {
                        return Err(ExecutionError::ConstraintVerificationFailed(
                            match named.get(&node_id) {
                                Some(v) => format!(
                                    "Cannot delete node {}, because it still has {} \
                                     relationship(s): `{v}` is still connected. Delete them \
                                     first, or use DETACH DELETE, e.g. `DETACH DELETE {v}`.",
                                    node_id.as_u64(),
                                    attached
                                ),
                                None => format!(
                                    "Cannot delete node {}, because it still has {} \
                                     relationship(s). Delete them first, or use DETACH DELETE.",
                                    node_id.as_u64(),
                                    attached
                                ),
                            },
                        ));
                    }
                }
                let _ = store.delete_node(tenant_id, node_id);
            }
            Ok(Some(record))
        } else {
            Ok(None)
        }
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        self.input.next_batch(store, batch_size)
    }

    fn reset(&mut self) {
        self.input.reset();
    }

    fn describe(&self) -> OperatorDescription {
        let vars = self
            .targets
            .iter()
            .map(|t| match t {
                Expression::Variable(v) | Expression::PathVariable(v) => v.clone(),
                Expression::Property { variable, property } => format!("{}.{}", variable, property),
                other => format!("{:?}", other),
            })
            .collect::<Vec<_>>()
            .join(", ");
        OperatorDescription {
            name: if self.detach { "DetachDelete" } else { "Delete" }.to_string(),
            details: vars,
            children: vec![self.input.describe()],
        }
    }

    fn is_mutating(&self) -> bool { true }
}

pub(super) fn apply_entity_assignment(
    target: &Value,
    value: &Value,
    merge: bool,
    store: &mut GraphStore,
    tenant_id: &str,
) -> ExecutionResult<()> {
    let incoming = SetPropertyOperator::source_properties(value, store)?;
    match target {
        Value::NodeRef(id) | Value::Node(id, _) => {
            let id = *id;
            if !merge {
                for key in store.node_properties_full(id).keys().cloned().collect::<Vec<_>>() {
                    if !incoming.contains_key(&key) {
                        store.remove_node_property(id, &key);
                    }
                }
            }
            for (k, v) in incoming {
                store
                    .set_node_property(tenant_id, id, k, v)
                    .map_err(|e| ExecutionError::GraphError(e.to_string()))?;
            }
        }
        Value::EdgeRef(id, ..) | Value::Edge(id, _) => {
            let id = *id;
            if !merge {
                let existing: Vec<String> = store
                    .get_edge(id)
                    .map(|e| e.properties.keys().cloned().collect())
                    .unwrap_or_default();
                for key in existing {
                    if !incoming.contains_key(&key) {
                        store.remove_edge_property(id, &key);
                    }
                }
            }
            for (k, v) in incoming {
                store.set_edge_property(id, k, v).map_err(write_error)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// A write as EXPLAIN prints it: `n.k = 7`, `n = {…}`, `n += {…}`.
pub(super) fn format_set_write(w: &SetWrite) -> String {
    match w {
        SetWrite::Property(v, p, e) => format!("{}.{} = {}", v, p, format_expression(e)),
        SetWrite::Entity(v, merge, e) => {
            format!("{} {} {}", v, if *merge { "+=" } else { "=" }, format_expression(e))
        }
    }
}

/// One write of a `SET` clause, as `SetPropertyOperator` applies it.
#[derive(Debug, Clone)]
pub enum SetWrite {
    /// `variable.property = value`
    Property(String, String, Expression),
    /// `variable = value` or, when the flag is set, `variable += value`.
    Entity(String, bool, Expression),
}

pub struct SetPropertyOperator {
    input: OperatorBox,
    /// The writes, in the order the query wrote them.
    ///
    /// Applied in that order because the order between a property and a
    /// whole-entity write decides the result: `SET n = {a: 1}, n.k = 7` keeps
    /// `k`, and `SET n.k = 7, n = {a: 1}` replaces it. Applying every
    /// property write first and every entity write after made the second form
    /// right and the first silently lose `k` (#1896).
    writes: Vec<SetWrite>,
}

impl SetPropertyOperator {
    pub fn new(input: OperatorBox, items: Vec<(String, String, Expression)>) -> Self {
        let writes = items.into_iter().map(|(v, p, e)| SetWrite::Property(v, p, e)).collect();
        Self { input, writes }
    }

    /// The property writes, then the whole-entity ones (`SET n = {…}`,
    /// `SET n += {…}`). For writes in the order a query gave them, use
    /// [`SetPropertyOperator::from_writes`].
    pub fn with_entity_items(
        input: OperatorBox,
        items: Vec<(String, String, Expression)>,
        entity_items: Vec<(String, bool, Expression)>,
    ) -> Self {
        let mut writes: Vec<SetWrite> =
            items.into_iter().map(|(v, p, e)| SetWrite::Property(v, p, e)).collect();
        writes.extend(entity_items.into_iter().map(|(v, m, e)| SetWrite::Entity(v, m, e)));
        Self { input, writes }
    }

    /// Writes applied in exactly this order.
    pub fn from_writes(input: OperatorBox, writes: Vec<SetWrite>) -> Self {
        Self { input, writes }
    }

    /// The properties a right-hand side contributes.
    ///
    /// A map contributes its entries; a node or relationship contributes its
    /// own properties, which is what makes `SET a = b` a copy. Anything else
    /// is a type error rather than a silent no-op — assigning a scalar to an
    /// entity has no sensible meaning and guessing one would hide the mistake.
    pub(crate) fn source_properties(
        value: &Value,
        store: &GraphStore,
    ) -> ExecutionResult<HashMap<String, PropertyValue>> {
        match value {
            Value::Property(PropertyValue::Map(m)) => Ok(m.clone().into_iter().collect()),
            // A map literal holding anything but literals (`{tag: $v}`, `{k: x.k}`)
            // evaluates to `Value::Map`; refusing it made `SET n += {tag: $v}` an
            // error that named a map as not a map (#1562).
            Value::Map(entries) => {
                let storable = |k: &str, v: &Value| -> ExecutionResult<PropertyValue> {
                    let plain = |v: &Value| match v {
                        Value::Property(p) => Some(p.clone()),
                        Value::Null => Some(PropertyValue::Null),
                        _ => None,
                    };
                    let p = match v {
                        Value::List(items) => items
                            .iter()
                            .map(plain)
                            .collect::<Option<Vec<_>>>()
                            .map(PropertyValue::Array),
                        other => plain(other),
                    };
                    p.ok_or_else(|| {
                        ExecutionError::TypeError(format!(
                            "SET <entity> = {{{k}: ...}}: a property value cannot hold a \
                             node, relationship or path"
                        ))
                    })
                };
                entries
                    .iter()
                    .map(|(k, v)| Ok((k.clone(), storable(k, v)?)))
                    .collect()
            }
            Value::Node(id, _) | Value::NodeRef(id) => {
                Ok(store.node_properties_full(*id).into_iter().collect())
            }
            Value::Edge(_, e) => Ok(e.properties.clone().into_iter().collect()),
            Value::Property(PropertyValue::Null) => Ok(HashMap::new()),
            other => Err(ExecutionError::TypeError(format!(
                "SET <entity> = expects a map or another entity, got {other:?}"
            ))),
        }
    }
}

impl PhysicalOperator for SetPropertyOperator {
    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        self.input.next(store)
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if let Some(record) = self.input.next_mut(store, tenant_id)? {
            // Evaluate every property write's value first, before anything is
            // written, so `SET a.x = a.y, a.y = a.x` swaps. A whole-entity
            // write is evaluated where it stands, as it always was.
            //
            // An evaluation error is the statement's error. It used to become
            // `Null`, and a null SET *removes* the property: a call that failed
            // reported success and deleted what was there (#1897).
            let evaluated: Vec<Option<PropertyValue>> = self.writes.iter().map(|w| {
                let SetWrite::Property(_, _, expr) = w else { return Ok(None) };
                let val = match eval_expression(expr, &record, store) {
                    Ok(v) => match v {
                        Value::Property(pv) => pv,
                        Value::Null => PropertyValue::Null,
                        // Degrades to ids, as the node and edge arms below do:
                        // a `PropertyValue` cannot hold an entity.
                        Value::Map(entries) => PropertyValue::Map(
                            entries
                                .iter()
                                .map(|(k, v)| {
                                    (
                                        k.clone(),
                                        match v {
                                            Value::Property(p) => p.clone(),
                                            Value::NodeRef(id) | Value::Node(id, _) => {
                                                PropertyValue::Integer(id.as_u64() as i64)
                                            }
                                            Value::EdgeRef(id, ..) | Value::Edge(id, _) => {
                                                PropertyValue::Integer(id.as_u64() as i64)
                                            }
                                            _ => PropertyValue::Null,
                                        },
                                    )
                                })
                                .collect(),
                        ),
                        Value::List(items) => PropertyValue::Array(
                            items
                                .iter()
                                .map(|i| match i {
                                    Value::Property(p) => p.clone(),
                                    Value::NodeRef(id) | Value::Node(id, _) => {
                                        PropertyValue::Integer(id.as_u64() as i64)
                                    }
                                    Value::EdgeRef(id, ..) | Value::Edge(id, _) => {
                                        PropertyValue::Integer(id.as_u64() as i64)
                                    }
                                    _ => PropertyValue::Null,
                                })
                                .collect(),
                        ),
                        Value::NodeRef(id) => PropertyValue::Integer(id.as_u64() as i64),
                        Value::Node(id, _) => PropertyValue::Integer(id.as_u64() as i64),
                        Value::EdgeRef(id, ..) => PropertyValue::Integer(id.as_u64() as i64),
                        Value::Edge(id, _) => PropertyValue::Integer(id.as_u64() as i64),
                        Value::Path { .. } => PropertyValue::Null,
                    },
                    Err(e) => return Err(e),
                };
                Ok(Some(val))
            }).collect::<ExecutionResult<_>>()?;

            // A property is a scalar or a list of scalars. `SET a.maplist =
            // [{num: 1}]` stored an `Array([Map(..)])` -- something
            // `properties(a)` hands back and no Cypher expression can build
            // (#975). SET has its own value conversion, a fourth copy of this
            // logic, so the shared `storable_property` never saw it; the check
            // is applied to the result instead, which covers whichever
            // converter produced it.
            for (w, val) in self.writes.iter().zip(&evaluated) {
                let (SetWrite::Property(_, prop, _), Some(val)) = (w, val) else { continue };
                if !property_is_storable(val) {
                    return Err(ExecutionError::TypeError(format!(
                        "InvalidPropertyType: `{prop}` cannot hold a map inside a list. \
                         A property is a scalar or a list of scalars. Use one property per map \
                         field instead, or store the map as a JSON string."
                    )));
                }
            }

            // Apply mutations via store methods (syncs columnar + row + index),
            // in the order the query wrote them.
            for (w, val) in self.writes.iter().zip(&evaluated) {
                let (var, prop, val) = match (w, val) {
                    (SetWrite::Property(var, prop, _), Some(val)) => (var, prop, val),
                    (SetWrite::Entity(var, merge, expr), _) => {
                        let Some(target) = record.get(var).cloned() else { continue };
                        let value = eval_expression(expr, &record, store)?;
                        apply_entity_assignment(&target, &value, *merge, store, tenant_id)?;
                        continue;
                    }
                    _ => continue,
                };

                if let Some(node_val) = record.get(var) {
                    // `SET n.prop = null` **removes** the property. Storing a
                    // null instead left the key present, so `keys(n)` still
                    // listed it and a later `n.prop IS NULL` could not tell an
                    // explicitly-nulled property from a removed one -- which is
                    // the whole distinction (#874).
                    let remove = matches!(val, PropertyValue::Null);
                    match node_val {
                        Value::NodeRef(id) | Value::Node(id, _) => {
                            if remove {
                                store.remove_node_property(*id, prop);
                            } else {
                                store.set_node_property(tenant_id, *id, prop.clone(), val.clone())
                                    .map_err(|e| ExecutionError::GraphError(e.to_string()))?;
                            }
                        }
                        Value::EdgeRef(id, ..) | Value::Edge(id, _) => {
                            if remove {
                                store.remove_edge_property(*id, prop);
                            } else {
                                store
                                    .set_edge_property(*id, prop.clone(), val.clone())
                                    .map_err(write_error)?;
                            }
                        }
                        _ => {}
                    }
                }
            }


            Ok(Some(record))
        } else {
            Ok(None)
        }
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        self.input.next_batch(store, batch_size)
    }

    fn reset(&mut self) {
        self.input.reset();
    }

    fn describe(&self) -> OperatorDescription {
        let sets: Vec<String> = self.writes.iter().map(format_set_write).collect();
        OperatorDescription {
            name: "SetProperty".to_string(),
            details: sets.join(", "),
            children: vec![self.input.describe()],
        }
    }

    fn is_mutating(&self) -> bool { true }
}

/// Remove property operator: REMOVE n.name
/// Adds and removes labels on the nodes flowing through it.
///
/// One operator for both directions because they share everything but the
/// call: each must go through `GraphStore`, which maintains `label_index`.
/// A label added to the node but not to the index is invisible to
/// `MATCH (n:Label)` and to expansion filtering (#592) -- that is, invisible
/// to exactly the queries that look for it.
///
/// Before this existed the planner matched only `RemoveItem::Property` and
/// **dropped** `RemoveItem::Label` while still reporting the statement as a
/// successful write, so `REMOVE n:Label` was a silent no-op (#596).
pub struct LabelMutationOperator {
    input: OperatorBox,
    /// `(variable, label)` pairs to add.
    add: Vec<(String, Label)>,
    /// `(variable, label)` pairs to remove.
    remove: Vec<(String, Label)>,
}

impl LabelMutationOperator {
    pub fn new(input: OperatorBox, add: Vec<(String, Label)>, remove: Vec<(String, Label)>) -> Self {
        Self { input, add, remove }
    }
}

impl PhysicalOperator for LabelMutationOperator {
    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        self.input.next(store)
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if let Some(record) = self.input.next_mut(store, tenant_id)? {
            for (var, label) in &self.add {
                if let Some(Value::NodeRef(id)) | Some(Value::Node(id, _)) = record.get(var) {
                    let id = *id;
                    store
                        .add_label_to_node(tenant_id, id, label.clone())
                        .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;
                }
            }
            for (var, label) in &self.remove {
                if let Some(Value::NodeRef(id)) | Some(Value::Node(id, _)) = record.get(var) {
                    let id = *id;
                    // A label the node does not carry is a no-op, which is
                    // Cypher's answer and not an error.
                    store
                        .remove_label_from_node(id, label)
                        .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;
                }
            }
            Ok(Some(record))
        } else {
            Ok(None)
        }
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        self.input.next_batch(store, batch_size)
    }

    fn reset(&mut self) {
        self.input.reset();
    }

    fn describe(&self) -> OperatorDescription {
        let mut parts: Vec<String> = self
            .add
            .iter()
            .map(|(v, l)| format!("+{}:{}", v, l.as_str()))
            .collect();
        parts.extend(self.remove.iter().map(|(v, l)| format!("-{}:{}", v, l.as_str())));
        OperatorDescription {
            name: "LabelMutation".to_string(),
            details: parts.join(", "),
            children: vec![self.input.describe()],
        }
    }
}

pub struct RemovePropertyOperator {
    input: OperatorBox,
    items: Vec<(String, String)>, // (variable, property)
}

impl RemovePropertyOperator {
    pub fn new(input: OperatorBox, items: Vec<(String, String)>) -> Self {
        Self { input, items }
    }
}

impl PhysicalOperator for RemovePropertyOperator {
    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        self.input.next(store)
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if let Some(record) = self.input.next_mut(store, tenant_id)? {
            for (var, prop) in &self.items {
                if let Some(node_val) = record.get(var) {
                    // Through the store, so *both* the column and the row are
                    // cleared. Removing from the row alone left the value
                    // readable, because `resolve_property` reads the column
                    // first -- so REMOVE reported success and did nothing
                    // (#594).
                    match node_val {
                        Value::NodeRef(id) | Value::Node(id, _) => {
                            let id = *id;
                            store.remove_node_property(id, prop);
                        }
                        Value::EdgeRef(id, ..) | Value::Edge(id, _) => {
                            let id = *id;
                            store.remove_edge_property(id, prop);
                        }
                        _ => {}
                    }
                }
            }
            Ok(Some(record))
        } else {
            Ok(None)
        }
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        self.input.next_batch(store, batch_size)
    }

    fn reset(&mut self) {
        self.input.reset();
    }

    fn describe(&self) -> OperatorDescription {
        let removes: Vec<String> = self.items.iter().map(|(v, p)| format!("{}.{}", v, p)).collect();
        OperatorDescription {
            name: "RemoveProperty".to_string(),
            details: removes.join(", "),
            children: vec![self.input.describe()],
        }
    }

    fn is_mutating(&self) -> bool { true }
}

/// MERGE operator - upsert: match or create pattern
pub struct MergeOperator {
    /// Upstream rows, when this MERGE runs inside a clause pipeline.
    ///
    /// `None` is the established shape — a leaf that runs once. With an input
    /// the clause runs **per incoming row**, which is what
    /// `UNWIND [...] AS x MERGE (:N {v: x})` means, and it must keep the row's
    /// existing bindings so `... WITH a MERGE (a)-[:R]->(b)` can see `a`.
    input: Option<OperatorBox>,
    pattern: Pattern,
    /// `ON CREATE SET` property and whole-entity writes, in the order written.
    ///
    /// One list, applied in order: kept as one vector per kind, every
    /// `n.k = v` ran before every `n = {…}`, so `ON CREATE SET n = row.props,
    /// n.id = row.id` lost `id` (#1919). Whole-entity writes were silently
    /// discarded before #874.
    on_create_writes: Vec<SetWrite>,
    /// The same for `ON MATCH SET`.
    on_match_writes: Vec<SetWrite>,
    /// `(variable, labels)` from `ON CREATE SET n:Label`.
    on_create_labels: Vec<(String, Vec<Label>)>,
    /// `(variable, labels)` from `ON MATCH SET n:Label`.
    on_match_labels: Vec<(String, Vec<Label>)>,
    executed: bool,
    /// Rows this MERGE still owes its caller.
    ///
    /// MERGE binds **every** match, not the first one. `MATCH (a) MERGE (b)`
    /// over a two-node graph is four rows, and `MERGE (b)` on its own is two;
    /// taking the first match and stopping made both of them one per input row
    /// (#956). So one input row can produce many output rows and they queue
    /// here.
    pending: std::collections::VecDeque<Record>,
}

impl MergeOperator {
    /// Attach the whole-entity `ON CREATE`/`ON MATCH SET` items.
    ///
    /// A builder rather than two more `new` parameters, so the existing call
    /// sites keep compiling and the addition stays reviewable (#874).
    ///
    /// Appended after the property items, so this cannot express an order
    /// between the two kinds; [`MergeOperator::with_ordered_sets`] can.
    pub fn with_entity_sets(
        mut self,
        on_create: Vec<(String, bool, Expression)>,
        on_match: Vec<(String, bool, Expression)>,
    ) -> Self {
        self.on_create_writes
            .extend(on_create.into_iter().map(|(v, m, e)| SetWrite::Entity(v, m, e)));
        self.on_match_writes
            .extend(on_match.into_iter().map(|(v, m, e)| SetWrite::Entity(v, m, e)));
        self
    }

    /// The `ON CREATE` / `ON MATCH` property and whole-entity writes, applied
    /// in exactly this order. Replaces whatever `new` and `with_entity_sets`
    /// were given.
    pub fn with_ordered_sets(mut self, on_create: Vec<SetWrite>, on_match: Vec<SetWrite>) -> Self {
        self.on_create_writes = on_create;
        self.on_match_writes = on_match;
        self
    }

    pub fn new(
        pattern: Pattern,
        on_create_set: Vec<(String, String, Expression)>,
        on_match_set: Vec<(String, String, Expression)>,
        on_create_labels: Vec<(String, Vec<Label>)>,
        on_match_labels: Vec<(String, Vec<Label>)>,
    ) -> Self {
        let writes = |items: Vec<(String, String, Expression)>| {
            items.into_iter().map(|(v, p, e)| SetWrite::Property(v, p, e)).collect()
        };
        Self {
            input: None,
            pattern,
            on_create_writes: writes(on_create_set),
            on_match_writes: writes(on_match_set),
            on_create_labels,
            on_match_labels,
            executed: false,
            pending: std::collections::VecDeque::new(),
        }
    }

    /// Run this MERGE once per row of `input`, extending each row.
    pub fn with_input(mut self, input: OperatorBox) -> Self {
        self.input = Some(input);
        self
    }

    /// Add the labels an `ON CREATE` / `ON MATCH` branch asks for.
    ///
    /// Resolved through the record rather than against a single variable name,
    /// because a MERGE pattern binds several variables and the branch may name
    /// any of them.
    fn apply_labels(
        items: &[(String, Vec<Label>)],
        record: &Record,
        store: &mut GraphStore,
        tenant_id: &str,
    ) -> ExecutionResult<()> {
        for (var, labels) in items {
            let node_id = match record.get(var) {
                Some(Value::NodeRef(id)) => *id,
                Some(Value::Node(id, _)) => *id,
                _ => continue,
            };
            // A label refused under a unique constraint is the statement's
            // error, not a label silently left off (#1590).
            for label in labels {
                store
                    .add_label_to_node(tenant_id, node_id, label.clone())
                    .map_err(write_error)?;
            }
        }
        Ok(())
    }

    /// Does a node satisfy the pattern's labels and inline properties?

    /// A pattern's properties with every expression resolved against this row.
    ///
    /// `property_exprs` holds the values that are not literals -- `{v: x}` from
    /// an UNWIND, `{id: row.id}` from a batch upsert, `{name: a.name}` from a
    /// bound node. MERGE did not evaluate them at all, so it matched on the
    /// labels alone and `UNWIND ['a','b'] AS x MERGE (n:N {v: x})` found the
    /// first `:N` for every row and created **one** node instead of two. The
    /// planner refused the query outright rather than answer it wrongly; this
    /// is what makes it answerable (#642).
    ///
    /// The resolved map is used for matching *and* for creation, which is the
    /// property that matters: a MERGE that searched on one set of values and
    /// wrote another would create a node its own pattern could not find, and
    /// running the query twice would make two.
    fn resolved_props(
        literals: Option<&HashMap<String, PropertyValue>>,
        exprs: Option<&HashMap<String, Expression>>,
        record: &Record,
        store: &GraphStore,
    ) -> ExecutionResult<Option<HashMap<String, PropertyValue>>> {
        let has_exprs = exprs.map_or(false, |e| !e.is_empty());
        if !has_exprs {
            return Ok(literals.cloned());
        }
        let mut out = literals.cloned().unwrap_or_default();
        for (key, expr) in exprs.into_iter().flatten() {
            match eval_expression(expr, record, store)? {
                Value::Null => {
                    out.insert(key.clone(), PropertyValue::Null);
                }
                other => match storable_property(&other) {
                    Some(pv) => {
                        out.insert(key.clone(), pv);
                    }
                    None => {
                        return Err(ExecutionError::TypeError(format!(
                            "MERGE property `{key}` must be a scalar value, got {other:?}"
                        )));
                    }
                },
            }
        }
        Ok(Some(out))
    }

    /// Whether `node` satisfies a MERGE pattern's labels and properties (#1185).
    ///
    /// Columnar store first, row map as fallback -- the same order as
    /// `exists_node_matches`, fixed for this cause in #346. This check read only
    /// `node.properties`, and snapshot import leaves that map empty with the
    /// values in the columns (ADR-021). So on any restored graph every property
    /// predicate was false, no candidate survived, and MERGE took the create
    /// branch: the first MERGE of an existing entity made a second one.
    ///
    /// The row fallback stays for values the column does not hold, and so this
    /// reader keeps working while #545 decides whether the row copy goes.
    fn node_matches(
        store: &GraphStore,
        node: &crate::graph::Node,
        labels: &[Label],
        props: Option<&HashMap<String, PropertyValue>>,
    ) -> bool {
        if !labels.iter().all(|l| node.labels.contains(l)) {
            return false;
        }
        match props {
            Some(required) => {
                let idx = node.id.as_u64() as usize;
                required.iter().all(|(k, v)| match store.node_columns.get_property(idx, k) {
                    PropertyValue::Null => node.properties.get(k).is_some_and(|pv| pv == v),
                    col => &col == v,
                })
            }
            None => true,
        }
    }

    /// Candidate nodes from the property index: when one of `labels` is indexed
    /// on one of `props`, the ids the index holds for that value; `None` when
    /// no index applies, and the caller scans as before.
    ///
    /// Candidates still pass `node_matches`, whose equality is the index's own
    /// (`PropertyValue`'s), so the result is the scan's without the scan. A
    /// batch upsert -- `UNWIND $rows AS r MERGE (n:N {id: r.id})` -- scanned
    /// the whole label for every row: 27.5 ms per row on 200,000 nodes.
    fn index_candidates(
        store: &GraphStore,
        labels: &[Label],
        props: Option<&HashMap<String, PropertyValue>>,
    ) -> Option<Vec<NodeId>> {
        let props = props?;
        let mut keys: Vec<&String> = props.keys().collect();
        keys.sort();
        for label in labels {
            for key in &keys {
                let value = &props[*key];
                if matches!(value, PropertyValue::Null) {
                    continue;
                }
                if let Some(index) = store.property_index.get_index(label, key) {
                    return Some(index.read().unwrap().get(value));
                }
            }
        }
        None
    }


    /// MERGE over a pattern that contains relationships: find the whole pattern or create
    /// the whole pattern.
    ///
    /// Note this creates *fresh* nodes when the pattern as a whole is absent, even where
    /// nodes with the same labels and properties already exist -- openCypher's documented
    /// behaviour, and the reason the idiomatic way to add an edge between existing nodes is
    /// to bind them first (`MATCH (a),(b) MERGE (a)-[:R]->(b)`), which reuses them.
    /// The node a MERGE pattern variable is already bound to, if any.
    ///
    /// A variable that the incoming row already binds is **not** a search: it
    /// names one node, and MERGE neither looks for another nor makes one. Both
    /// merge paths ignored the row entirely, so
    /// `CREATE (a) WITH a MERGE (x) MERGE (y) MERGE (x)-[:T]->(y)` re-created
    /// `x` and `y` and left three nodes where the pattern named one (#893).
    fn bound_node(record: &Record, variable: Option<&String>) -> Option<NodeId> {
        match record.get(variable?) {
            Some(Value::NodeRef(id)) | Some(Value::Node(id, _)) => Some(*id),
            _ => None,
        }
    }

    fn merge_path(
        &self,
        path: &crate::query::ast::PathPattern,
        base: Record,
        store: &mut GraphStore,
        tenant_id: &str,
    ) -> ExecutionResult<Option<Record>> {
        // Flatten the path into nodes and the relationships between them.
        let mut pattern_nodes: Vec<&crate::query::ast::NodePattern> = vec![&path.start];
        // (from_index, to_index, type, properties, variable, undirected)
        //
        // `undirected` is carried because `Direction::Both` used to be folded
        // into `Outgoing` here, so `MERGE (a)-[r:KNOWS]-(b)` only ever looked
        // for `a -> b`. An existing `b -> a` did not match and MERGE created a
        // second relationship beside it (#938).
        let mut pattern_rels: Vec<(usize, usize, EdgeType, HashMap<String, PropertyValue>, Option<String>, bool)> = Vec::new();
        for segment in &path.segments {
            pattern_nodes.push(&segment.node);
            let to = pattern_nodes.len() - 1;
            let from = to - 1;
            let edge_type = segment
                .edge
                .types
                .first()
                .cloned()
                .unwrap_or_else(|| EdgeType::new("RELATED_TO"));
            let props = Self::resolved_props(
                segment.edge.properties.as_ref(),
                segment.edge.property_exprs.as_ref(),
                &base,
                store,
            )?
            .unwrap_or_default();
            let (a, b) = match segment.edge.direction {
                Direction::Incoming => (to, from),
                Direction::Outgoing | Direction::Both => (from, to),
            };
            // An undirected pattern *creates* left-to-right, which is why the
            // orientation above is still (from, to) for `Both`. Only matching
            // has to look both ways.
            let undirected = matches!(segment.edge.direction, Direction::Both);
            pattern_rels.push((a, b, edge_type, props, segment.edge.variable.clone(), undirected));
        }

        // Candidate node ids per pattern position.
        //
        // An unlabelled pattern node used to yield an **empty** candidate set,
        // so the pattern was treated as absent and created. That made
        // `MERGE (a)` add a node to a graph that already had one -- the most
        // basic MERGE there is, matching nothing and creating always (#889).
        //
        // A node with no label is a full scan by definition; there is no index
        // to narrow it, and every engine pays that for an unlabelled MERGE. The
        // shortcut bought a scan and sold the semantics.
        //
        // Resolved once per pattern node, before the search, because the same
        // values decide both what is matched and what would be created.
        let mut node_props: Vec<Option<HashMap<String, PropertyValue>>> =
            Vec::with_capacity(pattern_nodes.len());
        for np in &pattern_nodes {
            node_props.push(Self::resolved_props(
                np.properties.as_ref(),
                np.property_exprs.as_ref(),
                &base,
                store,
            )?);
        }

        // A variable the row already binds is the whole candidate set for its
        // position -- one node, decided before the search rather than by it.
        let bound: Vec<Option<NodeId>> = pattern_nodes
            .iter()
            .map(|np| Self::bound_node(&base, np.variable.as_ref()))
            .collect();

        let mut candidates: Vec<Vec<NodeId>> = Vec::with_capacity(pattern_nodes.len());
        for (i, np) in pattern_nodes.iter().enumerate() {
            if let Some(id) = bound[i] {
                candidates.push(vec![id]);
                continue;
            }
            let mut ids = Vec::new();
            if let Some(hits) = Self::index_candidates(store, &np.labels, node_props[i].as_ref()) {
                for id in hits {
                    if let Some(node) = store.get_node(id) {
                        if Self::node_matches(store, node, &np.labels, node_props[i].as_ref()) {
                            ids.push(node.id);
                        }
                    }
                }
                candidates.push(ids);
                continue;
            }
            match np.labels.first() {
                Some(first_label) => {
                    for node in store.get_nodes_by_label(first_label) {
                        if Self::node_matches(store, node, &np.labels, node_props[i].as_ref()) {
                            ids.push(node.id);
                        }
                    }
                }
                None => {
                    for node in store.all_nodes() {
                        if Self::node_matches(store, node, &np.labels, node_props[i].as_ref()) {
                            ids.push(node.id);
                        }
                    }
                }
            }
            candidates.push(ids);
        }

        // Backtracking search for an assignment satisfying every relationship. Patterns are
        // a handful of nodes, so this stays trivial.
        let found = if candidates.iter().any(|c| c.is_empty()) {
            None
        } else {
            let mut assignment: Vec<NodeId> = Vec::with_capacity(pattern_nodes.len());
            Self::search(&candidates, &pattern_rels, store, &mut assignment)
        };

        // Seeded from the incoming row so a MERGE inside a clause
        // pipeline keeps the bindings its predecessors produced.
        let mut record = base;

        if let Some(assignment) = found {
            for (i, np) in pattern_nodes.iter().enumerate() {
                if let Some(var) = &np.variable {
                    record.bind(var.clone(), Value::NodeRef(assignment[i]));
                }
            }
            // The relationships the search accepted, bound under the names the
            // pattern gave them. Only the nodes were bound, so `MERGE
            // (a)-[r:R]->(b) RETURN r` failed with VariableNotFound and a named
            // path had nothing to build from (#903).
            let mut matched_edges: Vec<crate::graph::types::EdgeId> = Vec::with_capacity(pattern_rels.len());
            for (from, to, ty, props, var, undirected) in &pattern_rels {
                let Some(edge_id) =
                    Self::merge_edge_match(store, assignment[*from], assignment[*to], ty, props, *undirected)
                else {
                    continue;
                };
                matched_edges.push(edge_id);
                if let Some(var) = var {
                    record.bind(
                        var.clone(),
                        Value::EdgeRef(edge_id, assignment[*from], assignment[*to], ty.clone()),
                    );
                }
            }
            if let Some(path_var) = &path.path_variable {
                record.bind(
                    path_var.clone(),
                    Value::Path { nodes: assignment.clone(), edges: matched_edges },
                );
            }
            let writes = self.on_match_writes.clone();
            self.apply_writes(&writes, &record, store, tenant_id)?;
            let labels = self.on_match_labels.clone();
            Self::apply_labels(&labels, &record, store, tenant_id)?;
            return Ok(Some(record));
        }

        // Create the entire pattern.
        let mut created: Vec<NodeId> = Vec::with_capacity(pattern_nodes.len());
        for (i, np) in pattern_nodes.iter().enumerate() {
            // A bound variable is reused, never re-created: creating the whole
            // pattern means creating the parts of it that do not exist yet.
            if let Some(id) = bound[i] {
                created.push(id);
                continue;
            }
            // `MERGE ({...})` has no labels, and defaulting to "Node" gave the
            // node a label the query never wrote (#625).
            // Refused before the node exists, not after it fails to persist: a
            // quota breach is a rejected write, not a durability failure (#1483).
            store.admit_node().map_err(write_error)?;
            let node_id = store.create_node_with_labels(np.labels.iter().cloned());
            if let Some(required) = node_props[i].as_ref() {
                for (k, v) in required {
                    if let Err(e) = store.set_node_property(tenant_id, node_id, k.clone(), v.clone())
                    {
                        // A rejected property must not leave a half-built node behind.
                        let _ = store.delete_node(tenant_id, node_id);
                        return Err(ExecutionError::GraphError(e.to_string()));
                    }
                }
            }
            if let Some(var) = &np.variable {
                record.bind(var.clone(), Value::NodeRef(node_id));
            }
            created.push(node_id);
        }
        let mut created_edges: Vec<crate::graph::types::EdgeId> = Vec::with_capacity(pattern_rels.len());
        for (from, to, edge_type, props, var, _undirected) in &pattern_rels {
            let edge_id = store
                .create_edge(created[*from], created[*to], edge_type.clone())
                .map_err(write_error)?;
            for (k, v) in props {
                store.set_edge_property_sparse(edge_id, k.clone(), v.clone());
            }
            created_edges.push(edge_id);
            if let Some(var) = var {
                record.bind(
                    var.clone(),
                    Value::EdgeRef(edge_id, created[*from], created[*to], edge_type.clone()),
                );
            }
        }
        if let Some(path_var) = &path.path_variable {
            record.bind(
                path_var.clone(),
                Value::Path { nodes: created.clone(), edges: created_edges },
            );
        }

        let writes = self.on_create_writes.clone();
        self.apply_writes(&writes, &record, store, tenant_id)?;
        Ok(Some(record))
    }

    /// Assign candidate nodes position by position, keeping only assignments whose
    /// relationships all exist in the store.
    /// The edge from `src` to `dst` that satisfies a MERGE pattern segment.
    ///
    /// One implementation, used by the search *and* by the binding that follows
    /// it, so a relationship variable cannot be bound to an edge the search did
    /// not accept.
    ///
    /// The properties are part of the question. The search compared type and
    /// endpoints only, so `MERGE (a)-[:R {k: 1}]->(b)` matched a bare `:R`
    /// edge, bound nothing, and left the graph without the property the query
    /// asked for (#903).
    /// The existing relationship a MERGE pattern segment matches, if any.
    ///
    /// `undirected` comes from `-[r:T]-`, where the pattern matches a
    /// relationship in *either* direction. Folding that into "outgoing" meant
    /// an existing `b -> a` never matched `MERGE (a)-[r:T]-(b)` and MERGE
    /// created a second relationship beside it (#938) -- a duplicate write
    /// from a clause whose entire purpose is not to write when the thing is
    /// already there.
    fn merge_edge_match(
        store: &GraphStore,
        src: NodeId,
        dst: NodeId,
        ty: &EdgeType,
        props: &HashMap<String, PropertyValue>,
        undirected: bool,
    ) -> Option<crate::graph::types::EdgeId> {
        let props_ok = |eid: crate::graph::types::EdgeId| {
            props.is_empty()
                || props
                    .iter()
                    .all(|(k, v)| PropertyValue::matches_stored(store.edge_property(eid, k).as_ref(), v))
        };
        let forward = store
            .get_outgoing_edge_targets(src)
            .iter()
            .find(|(eid, _s, t, et)| *t == dst && et == ty && props_ok(*eid))
            .map(|(eid, ..)| *eid);
        if forward.is_some() || !undirected {
            return forward;
        }
        // The other way round. Checked second so a relationship written in the
        // pattern's own direction is preferred when both exist.
        store
            .get_outgoing_edge_targets(dst)
            .iter()
            .find(|(eid, _s, t, et)| *t == src && et == ty && props_ok(*eid))
            .map(|(eid, ..)| *eid)
    }

    fn search(
        candidates: &[Vec<NodeId>],
        rels: &[(usize, usize, EdgeType, HashMap<String, PropertyValue>, Option<String>, bool)],
        store: &GraphStore,
        assignment: &mut Vec<NodeId>,
    ) -> Option<Vec<NodeId>> {
        let i = assignment.len();
        if i == candidates.len() {
            return Some(assignment.clone());
        }
        for &cand in &candidates[i] {
            // A pattern node cannot bind to a node already used at another position.
            if assignment.contains(&cand) {
                continue;
            }
            assignment.push(cand);
            // Check every relationship whose endpoints are now both assigned.
            let ok = rels.iter().all(|(from, to, ty, props, _v, undirected)| {
                if *from > i || *to > i {
                    return true;
                }
                Self::merge_edge_match(store, assignment[*from], assignment[*to], ty, props, *undirected)
                    .is_some()
            });
            if ok {
                if let Some(found) = Self::search(candidates, rels, store, assignment) {
                    return Some(found);
                }
            }
            assignment.pop();
        }
        None
    }

    /// Apply ON CREATE / ON MATCH SET items for any variable bound by the pattern.
    /// `ON CREATE` / `ON MATCH` writes, one after another, as written.
    ///
    /// Each value is evaluated where it stands, after the writes before it,
    /// as MERGE's set items always were.
    fn apply_writes(
        &self,
        writes: &[SetWrite],
        record: &Record,
        store: &mut GraphStore,
        tenant_id: &str,
    ) -> ExecutionResult<()> {
        for write in writes {
            match write {
                SetWrite::Property(var, prop, expr) => {
                    let Some(node_id) = record.get(var).and_then(|v| v.node_id()) else {
                        continue;
                    };
                    let val = eval_expression(expr, record, store)?;
                    // `SET n.prop = null` removes the property (#874), the same
                    // rule the plain `SET` clause follows.
                    match val {
                        Value::Property(PropertyValue::Null) | Value::Null => {
                            store.remove_node_property(node_id, prop);
                        }
                        Value::Property(pv) => {
                            store
                                .set_node_property(tenant_id, node_id, prop.clone(), pv)
                                .map_err(write_error)?;
                        }
                        _ => {}
                    }
                }
                // `ON CREATE SET n = {…}` / `n += {…}` (#874).
                SetWrite::Entity(var, merge, expr) => {
                    let Some(target) = record.get(var).cloned() else { continue };
                    let value = eval_expression(expr, record, store)?;
                    apply_entity_assignment(&target, &value, *merge, store, tenant_id)?;
                }
            }
        }
        Ok(())
    }
}

impl PhysicalOperator for MergeOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "MergeOperator requires mutable store access. Use next_mut instead.".to_string()
        ))
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        // With an upstream, the clause runs once per incoming row and each row
        // seeds the merge; without one it is a leaf that runs exactly once.
        // Taking the input out first keeps the borrow checker happy while the
        // merge body holds `&mut store`.
        // One input row can owe several output rows: MERGE binds every match,
        // not the first (#956).
        if let Some(r) = self.pending.pop_front() {
            return Ok(Some(r));
        }

        let base = match self.input.take() {
            Some(mut input) => {
                let row = input.next_mut(store, tenant_id)?;
                self.input = Some(input);
                match row {
                    Some(r) => r,
                    None => return Ok(None),
                }
            }
            None => {
                if self.executed {
                    return Ok(None);
                }
                self.executed = true;
                Record::new()
            }
        };

        let path = self.pattern.paths.first()
            .ok_or_else(|| ExecutionError::PlanningError("MERGE pattern has no paths".to_string()))?;

        // A MERGE pattern containing relationships is match-or-create over the *whole*
        // pattern, per openCypher: if the entire pattern does not already exist, the
        // entire pattern is created. Previously only `path.start` was considered and the
        // segments were ignored outright, so `MERGE (a:X {..})-[:R]->(b:X {..})` matched
        // the first node, created no relationship, and reported success.
        if !path.segments.is_empty() {
            return self.merge_path(path, base, store, tenant_id);
        }

        let start = &path.start;
        let start_var = start.variable.clone().unwrap_or_else(|| "n".to_string());
        let labels = &start.labels;
        // The same map decides what is matched and what is created, so a value
        // that came from the row cannot make MERGE search for one thing and
        // write another.
        let resolved = Self::resolved_props(
            start.properties.as_ref(),
            start.property_exprs.as_ref(),
            &base,
            store,
        )?;
        let props = resolved.as_ref();

        // Search for an existing node matching the labels and properties.
        //
        // An **unlabelled** pattern searched nothing at all, so `MERGE (a)`
        // added a node to a graph that already had one, and `MERGE (a {p: 1})`
        // added a second alongside the node it should have matched. The most
        // basic MERGE there is, matching never and creating always (#889).
        //
        // A node with no label is a full scan by definition -- there is no
        // index to narrow it, and every engine pays that for an unlabelled
        // MERGE. The shortcut bought a scan and sold the semantics.
        //
        // Through `Self::node_matches` rather than a third copy of the same
        // comparison: this was the second, and it drifted from the first by
        // exactly this gap.
        // **Every** match, not the first. MERGE is match-or-create, and when it
        // matches it binds each match as its own row -- `MATCH (a) MERGE (b)`
        // over two nodes is four rows. Taking the first and stopping made it
        // one per input row, silently, with the extra rows simply absent
        // (#956).
        let bound = Self::bound_node(&base, start.variable.as_ref());
        let matched: Vec<NodeId> = match bound {
            // A variable the row already bound is not a search: it is that one
            // node.
            Some(id) => vec![id],
            None => {
                let candidates: Vec<&crate::graph::Node> = match Self::index_candidates(store, labels, props) {
                    Some(hits) => hits.into_iter().filter_map(|id| store.get_node(id)).collect(),
                    None => match labels.first() {
                        Some(first_label) => store.get_nodes_by_label(first_label),
                        None => store.all_nodes(),
                    },
                };
                candidates
                    .into_iter()
                    .filter(|node| Self::node_matches(store, node, labels, props))
                    .map(|node| node.id)
                    .collect()
            }
        };
        let matched_node_id = matched.first().copied();

        let node_id;
        let mut record = base;

        if let Some(existing_id) = matched_node_id {
            node_id = existing_id;
            record.bind(start_var.clone(), Value::NodeRef(node_id));

            // Property and whole-entity writes together, in the order written
            // (#1919). `ON MATCH SET n += {...}` / `n = {...}` was once not
            // applied on this branch at all (#1560).
            let writes = self.on_match_writes.clone();
            self.apply_writes(&writes, &record, store, tenant_id)?;
            Self::apply_labels(&self.on_match_labels, &record, store, tenant_id)?;

            // The rest of the matches, each its own row. ON MATCH SET applies
            // to every one of them, not only the first.
            for extra in matched.iter().skip(1) {
                let mut r = record.clone();
                r.bind(start_var.clone(), Value::NodeRef(*extra));
                self.apply_writes(&writes, &r, store, tenant_id)?;
                Self::apply_labels(&self.on_match_labels, &r, store, tenant_id)?;
                self.pending.push_back(r);
            }
        } else {
            // Refused before the node exists, not after it fails to persist: a
            // quota breach is a rejected write, not a durability failure (#1483).
            store.admit_node().map_err(write_error)?;
            node_id = store.create_node_with_labels(labels.iter().cloned());

            if let Some(required_props) = props {
                for (k, v) in required_props {
                    if let Err(e) = store.set_node_property(tenant_id, node_id, k.clone(), v.clone())
                    {
                        // A rejected property must not leave a half-built node behind.
                        let _ = store.delete_node(tenant_id, node_id);
                        return Err(ExecutionError::GraphError(e.to_string()));
                    }
                }
            }

            record.bind(start_var.clone(), Value::NodeRef(node_id));

            let writes = self.on_create_writes.clone();
            self.apply_writes(&writes, &record, store, tenant_id)?;
            Self::apply_labels(&self.on_create_labels, &record, store, tenant_id)?;
        }

        Ok(Some(record))
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        let mut records = Vec::new();
        for _ in 0..batch_size {
            match self.next(store) {
                Ok(Some(r)) => records.push(r),
                _ => break,
            }
        }
        if records.is_empty() { Ok(None) } else { Ok(Some(RecordBatch { records, columns: vec![], plan_hash: None })) }
    }

    fn reset(&mut self) {
        self.executed = false;
    }
    fn describe(&self) -> OperatorDescription {
        let mut parts = vec![format_pattern(&self.pattern)];
        parts.extend(format_merge_sets(
            "ON CREATE SET",
            &self.on_create_writes,
            &self.on_create_labels,
        ));
        parts.extend(format_merge_sets(
            "ON MATCH SET",
            &self.on_match_writes,
            &self.on_match_labels,
        ));
        OperatorDescription {
            name: "Merge".to_string(),
            details: parts.join(" "),
            children: match &self.input {
                Some(input) => vec![input.describe()],
                None => Vec::new(),
            },
        }
    }
}

/// FOREACH operator: `FOREACH (x IN list | <updating clauses>)`.
///
/// For each input row, every element of the list runs the body once, and the
/// input row passes through unchanged: FOREACH binds nothing outside itself.
///
/// The body is planned per element from the clauses as written, by the same
/// planner helpers the top-level SET, REMOVE, DELETE, CREATE and MERGE use
/// (`QueryPlanner::plan_foreach_body`). It used to carry SET items and CREATE
/// patterns of its own: the parser dropped DELETE and REMOVE, this operator
/// dropped `SET n:L` and `SET n = {…}`, and a list of nodes was not iterated.
/// Each of those reported success and wrote nothing (#465).
pub struct ForeachOperator {
    input: OperatorBox,
    variable: String,
    list_expr: Expression,
    body: Vec<crate::query::ast::ForeachBody>,
}

impl ForeachOperator {
    pub fn new(
        input: OperatorBox,
        variable: String,
        list_expr: Expression,
        body: Vec<crate::query::ast::ForeachBody>,
    ) -> Self {
        Self { input, variable, list_expr, body }
    }
}

impl PhysicalOperator for ForeachOperator {
    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "ForeachOperator requires mutable store access. Use next_mut instead.".to_string()
        ))
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        let Some(record) = self.input.next_mut(store, tenant_id)? else {
            return Ok(None);
        };
        let items: Vec<Value> = match eval_expression(&self.list_expr, &record, store)? {
            Value::List(items) => items,
            Value::Property(PropertyValue::Array(arr)) => arr.into_iter().map(Value::Property).collect(),
            // A null list is an empty one, as it is for UNWIND.
            Value::Null | Value::Property(PropertyValue::Null) => Vec::new(),
            other => {
                return Err(ExecutionError::TypeError(format!(
                    "FOREACH expects a list, got {other:?}"
                )))
            }
        };
        for item in items {
            let mut inner = record.clone();
            inner.bind(self.variable.clone(), item);
            let bound: std::collections::HashSet<String> =
                inner.bindings().iter().map(|(name, _)| name.to_string()).collect();
            let mut body = crate::query::executor::planner::QueryPlanner::plan_foreach_body(
                Box::new(MaterializedOperator::new(vec![inner])),
                &self.body,
                &bound,
            );
            while body.next_mut(store, tenant_id)?.is_some() {}
        }
        Ok(Some(record))
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        let mut records = Vec::new();
        for _ in 0..batch_size {
            match self.next(store) {
                Ok(Some(r)) => records.push(r),
                _ => break,
            }
        }
        if records.is_empty() { Ok(None) } else { Ok(Some(RecordBatch { records, columns: vec![], plan_hash: None })) }
    }

    fn reset(&mut self) {
        self.input.reset();
    }
    fn describe(&self) -> OperatorDescription {
        let body: Vec<&str> = self
            .body
            .iter()
            .map(|clause| match clause {
                crate::query::ast::ForeachBody::Set(_) => "SET",
                crate::query::ast::ForeachBody::Remove(_) => "REMOVE",
                crate::query::ast::ForeachBody::Delete(_) => "DELETE",
                crate::query::ast::ForeachBody::Create(_) => "CREATE",
                crate::query::ast::ForeachBody::Merge(_) => "MERGE",
                crate::query::ast::ForeachBody::Foreach(_) => "FOREACH",
            })
            .collect();
        OperatorDescription {
            name: "Foreach".to_string(),
            details: format!(
                "{} IN {} | {}",
                self.variable,
                format_expression(&self.list_expr),
                body.join(", ")
            ),
            children: vec![self.input.describe()],
        }
    }
}

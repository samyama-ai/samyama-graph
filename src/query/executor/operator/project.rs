//! `ProjectOperator`.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// Project operator: RETURN n.name, n.age
pub struct ProjectOperator {
    /// Input operator
    input: OperatorBox,
    /// Expressions to project, with their output names.
    ///
    /// The names are `Arc<str>` because `Record::bind` takes
    /// `impl Into<Arc<str>>`: binding a `String` alias copied it and then built
    /// an `Arc<str>` from the copy, two allocator calls per column per row
    /// before the value was looked at (#612, as #564 was for Expand).
    projections: Vec<(Expression, std::sync::Arc<str>)>,
}

impl ProjectOperator {
    /// Create a new project operator
    pub fn new(input: OperatorBox, projections: Vec<(Expression, String)>) -> Self {
        let projections = projections
            .into_iter()
            .map(|(expr, alias)| (expr, std::sync::Arc::from(alias)))
            .collect();
        Self { input, projections }
    }

    pub(super) fn evaluate_expression(&self, expr: &Expression, record: &Record, store: &GraphStore) -> ExecutionResult<Value> {
        match expr {
            // Delegates rather than adding a sixth copy of this logic; the
            // standalone evaluator is the one implementation (#654).
            Expression::ListExpr(_) | Expression::MapExpr(_) => {
                eval_expression(expr, record, store)
            }
            Expression::Variable(var) => {
                let val = record.get(var).cloned().ok_or_else(|| unbound(record, var))?;
                // Materialize refs at projection time (RETURN n)
                // A reference the store can no longer resolve is kept as a
                // reference rather than refused. It still carries the
                // structural data it was built with, which is what survives a
                // delete: `MATCH ()-[r]->() DELETE r RETURN type(r)` is a
                // legal query, and materialising `r` first turned it into
                // "Edge not found" (#905). A *property* read of the same
                // reference does fail -- see `read_property`.
                match val {
                    // `node_materialized`, not `get_node`: after an import the row
                    // copy of the properties is empty and the values are in the
                    // column store (#1125).
                    Value::NodeRef(id) => Ok(match store.node_materialized(id) {
                        Some(node) => Value::Node(id, Box::new(node)),
                        None => Value::NodeRef(id),
                    }),
                    Value::EdgeRef(id, src, dst, ref ty) => Ok(match store.get_edge(id) {
                        Some(edge) => Value::Edge(id, Box::new(edge.clone())),
                        None => Value::EdgeRef(id, src, dst, ty.clone()),
                    }),
                    other => Ok(other),
                }
            }
            Expression::Property { variable, property } => {
                return read_property(record, variable, property, store, false);
                #[allow(unreachable_code)]
                Ok(Value::Null)
            }
            Expression::Literal(lit) => Ok(Value::Property(lit.clone())),
            Expression::Binary { left, op, right } => {
                if let Some(b) = borrowed_str_comparison(op, left, right, record, store) {
                    return Ok(Value::Property(PropertyValue::Boolean(b)));
                }
                let left_val = self.evaluate_expression(left, record, store)?;
                let right_val = self.evaluate_expression(right, record, store)?;
                eval_binary_op(op, left_val, right_val)
            }
            Expression::Unary { op, expr } => {
                let val = self.evaluate_expression(expr, record, store)?;
                eval_unary_op(op, val)
            }
            Expression::Function { name, args, .. } => {
                let arg_vals: Vec<Value> = args.iter()
                    .map(|a| self.evaluate_expression(a, record, store))
                    .collect::<ExecutionResult<Vec<_>>>()?;
                eval_function(name, &arg_vals, Some(store))
            }
            Expression::Case { operand, when_clauses, else_result } => {
                eval_case(operand.as_deref(), when_clauses, else_result.as_deref(), |e| self.evaluate_expression(e, record, store))
            }
            Expression::Index { expr, index } => {
                let collection = self.evaluate_expression(expr, record, store)?;
                let idx = self.evaluate_expression(index, record, store)?;
                eval_index(collection, idx, store)
            }
            Expression::ListSlice { expr, start, end } => {
                let collection = self.evaluate_expression(expr, record, store)?;
                let s = match start { Some(s) => Some(self.evaluate_expression(s, record, store)?), None => None };
                let en = match end { Some(e) => Some(self.evaluate_expression(e, record, store)?), None => None };
                eval_list_slice(collection, s, en)
            }
            Expression::ExistsSubquery { pattern, where_clause, count, .. } => {
                eval_exists_subquery(pattern, where_clause.as_deref(), *count, record, store)
            }
            Expression::ListComprehension { variable, list_expr, filter, map_expr } => {
                eval_list_comprehension(variable, list_expr, filter.as_deref(), map_expr, record, store)
            }
            Expression::PredicateFunction { name, variable, list_expr, predicate } => {
                eval_predicate_function(name, variable, list_expr, predicate, record, store)
            }
            Expression::Reduce { accumulator, init, variable, list_expr, expression } => {
                eval_reduce(accumulator, init, variable, list_expr, expression, record, store)
            }
            Expression::PatternComprehension { pattern, filter, projection } => {
                eval_pattern_comprehension(pattern, filter.as_deref(), projection, record, store)
            }
            Expression::PathVariable(var) => {
                record.get(var).cloned().ok_or_else(|| unbound(record, var))
            }
            Expression::Parameter(name) => record
                .get(&format!("${}", name))
                .cloned()
                .ok_or_else(|| unresolved_parameter(name)),
        }
    }
}

impl PhysicalOperator for ProjectOperator {
    row_operator_in_subgraph!();

    fn estimate_rows(&self, _store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        pass_through_estimate(children)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if let Some(record) = self.input.next(store)? {
            let mut new_record = Record::new();

            for (expr, alias) in &self.projections {
                let value = self.evaluate_expression(expr, &record, store)?;
                new_record.bind(std::sync::Arc::clone(alias), value);
            }

            Ok(Some(new_record))
        } else {
            Ok(None)
        }
    }

    fn try_push_limit(&mut self, n: usize) -> bool {
        // Project preserves cardinality 1:1 — forward the hint directly.
        self.input.try_push_limit(n)
    }

    fn hint_early_stop(&mut self, n: usize) -> bool {
        self.input.hint_early_stop(n)
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        if let Some(batch) = self.input.next_batch(store, batch_size)? {
            let mut projected_records = Vec::with_capacity(batch.records.len());
            let columns: Vec<String> = self.projections.iter().map(|(_, a)| a.to_string()).collect();

            for record in batch.records {
                let mut new_record = Record::new();
                for (expr, alias) in &self.projections {
                    let value = self.evaluate_expression(expr, &record, store)?;
                    new_record.bind(std::sync::Arc::clone(alias), value);
                }
                projected_records.push(new_record);
            }

            Ok(Some(RecordBatch {
                records: projected_records,
                columns,
                plan_hash: None,
            }))
        } else {
            Ok(None)
        }
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if let Some(record) = self.input.next_mut(store, tenant_id)? {
            let mut new_record = Record::new();
            for (expr, alias) in &self.projections {
                let value = self.evaluate_expression(expr, &record, store)?;
                new_record.bind(std::sync::Arc::clone(alias), value);
            }
            Ok(Some(new_record))
        } else {
            Ok(None)
        }
    }

    fn reset(&mut self) {
        self.input.reset();
    }

    fn describe(&self) -> OperatorDescription {
        let cols: Vec<String> = self.projections.iter().map(|(e, a)| {
            let expr_str = format_expression(e);
            if expr_str == **a { a.to_string() } else { format!("{} AS {}", expr_str, a) }
        }).collect();
        OperatorDescription {
            name: "Project".to_string(),
            details: cols.join(", "),
            children: vec![self.input.describe()],
        }
    }
}

//! `FilterOperator` and predicate costing.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// Filter operator: WHERE n.age > 30
/// Rows must be worth at least this much per-row predicate work before a batch
/// is filtered in parallel.
///
/// Fitted to a measured crossover, not chosen. Interleaved A/B over 1,000,000
/// rows, only the threshold varying (#559):
///
/// | predicate                                  | cost | parallel | sequential |
/// |--------------------------------------------|-----:|---------:|-----------:|
/// | `i.v > 500`                                |    2 |  404.8ms | **252.0ms**|
/// | `i.v > 500 AND i.w > 5`                    |    5 |  486.7ms | **327.4ms**|
/// | `i.name CONTAINS "99"`                     |    5 |  525.7ms | **285.8ms**|
/// | `toUpper(i.name) CONTAINS "99"`            |   13 |  512.1ms | **363.8ms**|
/// | 4 conjuncts, two of them string operations |   25 |**461.5ms**|  604.9ms  |
///
/// So the crossover sits between 13 and 25, and 20 puts every measured case on
/// the side that won. The exact figure is host-dependent — it is a ratio
/// between per-row work and cross-core coordination — so it is a threshold
/// with a reproducer rather than a constant to be trusted.
pub(super) const PARALLEL_PREDICATE_COST: u32 = 20;

/// Roughly what evaluating `expr` costs per row, in units where reading one
/// property is 1.
///
/// This exists because the previous rule went parallel on **batch size**, which
/// says nothing about how much work a predicate does — and with a batch size of
/// 65,536, every batch qualified. A `Record` holds `Arc<str>` binding names, so
/// moving records across threads churns atomic refcounts on cache lines every
/// thread shares; against a predicate as cheap as one comparison there is
/// nothing to amortise that against, and parallel filtering lost 1.4-1.8x on
/// every predicate a real query writes.
///
/// Absolute accuracy does not matter. Only the side of `PARALLEL_PREDICATE_COST`
/// the answer lands on does, so the weights are deliberately coarse.
pub(super) fn predicate_cost(expr: &Expression) -> u32 {
    match expr {
        // Cost of the elements, plus a little for building the collection.
        Expression::ListExpr(items) => 1 + items.iter().map(predicate_cost).sum::<u32>(),
        Expression::MapExpr(entries) => {
            1 + entries.iter().map(|(_, e)| predicate_cost(e)).sum::<u32>()
        }
        // The unit. A scattered column read plus the match to unwrap it.
        Expression::Property { .. } => 1,
        // Free: already in the record, or in the expression.
        Expression::Literal(_) | Expression::Variable(_) | Expression::Parameter(_) => 0,
        Expression::PathVariable(_) => 0,
        Expression::Binary { left, op, right } => {
            // String comparisons scan and often allocate; numeric ones are a
            // register compare.
            let op_cost = match op {
                BinaryOp::Contains
                | BinaryOp::StartsWith
                | BinaryOp::EndsWith
                | BinaryOp::RegexMatch => 4,
                _ => 1,
            };
            op_cost + predicate_cost(left) + predicate_cost(right)
        }
        Expression::Unary { expr, .. } => 1 + predicate_cost(expr),
        // A call allocates its result and usually its arguments.
        Expression::Function { args, .. } => {
            8 + args.iter().map(predicate_cost).sum::<u32>()
        }
        Expression::Case { operand, when_clauses, else_result } => {
            1 + operand.as_deref().map(predicate_cost).unwrap_or(0)
                + when_clauses.iter().map(|(w, t)| predicate_cost(w) + predicate_cost(t)).sum::<u32>()
                + else_result.as_deref().map(predicate_cost).unwrap_or(0)
        }
        Expression::Index { expr, index } => 1 + predicate_cost(expr) + predicate_cost(index),
        Expression::ListSlice { expr, start, end } => {
            2 + predicate_cost(expr)
                + start.as_deref().map(predicate_cost).unwrap_or(0)
                + end.as_deref().map(predicate_cost).unwrap_or(0)
        }
        // These run a query or a loop per row. Whatever the body costs, the
        // per-row work is large enough that coordination is worth paying.
        Expression::ExistsSubquery { .. } => 50,
        Expression::ListComprehension { list_expr, filter, map_expr, .. } => {
            20 + predicate_cost(list_expr)
                + filter.as_deref().map(predicate_cost).unwrap_or(0)
                + predicate_cost(map_expr)
        }
        Expression::PredicateFunction { list_expr, predicate, .. } => {
            20 + predicate_cost(list_expr) + predicate_cost(predicate)
        }
        Expression::Reduce { init, list_expr, expression, .. } => {
            20 + predicate_cost(init) + predicate_cost(list_expr) + predicate_cost(expression)
        }
        Expression::PatternComprehension { .. } => 50,
    }
}

/// Functions whose answer depends only on the node ids they are given and on
/// the hierarchy index -- so a call with the same arguments has the same
/// answer for every row of one filter.
///
/// Deliberately a short list rather than "anything that looks pure". `rand()`
/// and `timestamp()` are also functions of no row, and memoising those would
/// turn a per-row value into a constant.
pub(super) const ROW_INVARIANT_WHEN_ARGS_ARE: [&str; 1] = ["hierarchy_lca"];

pub struct FilterOperator {
    /// Input operator
    input: OperatorBox,
    /// Predicate expression
    pub(super) predicate: Expression,
    /// Whether this predicate is expensive enough per row to be worth filtering
    /// across threads. Computed once, from the expression, not from batch size.
    parallel: bool,
    /// Last `(function, argument node ids) -> answer`, for the functions above.
    ///
    /// H7 of the HIER corpus is
    /// `MATCH (a:Term {code:...}), (b:Term {code:...}), (c:Term)
    ///  WHERE id(c) IN hierarchy_lca(a, b)`: `a` and `b` are each pinned to one
    /// node and `c` ranges over 9,331 terms, so the same `hierarchy_lca(a, b)`
    /// was evaluated 9,331 times. Each evaluation walked the hierarchy registry
    /// under two `RwLock`s, cloned an `Arc`, and built two vectors -- for an
    /// answer that had not changed. Measured at 4.26 ms against a hand-written
    /// traversal's 0.41 ms (#1399).
    ///
    /// One entry, not a map: the case this exists for is an argument that does
    /// not vary at all, and an unbounded cache keyed on row values would grow
    /// with the scan it is trying to make cheap.
    invariant_call: std::sync::Mutex<Option<(String, Vec<u64>, Value)>>,
    /// `(variable, property)` the consumer asked this filter to keep, through
    /// `retain_property_reads` (#593). Only accepted when the predicate reads
    /// that property itself.
    pub(super) retain: Option<(String, String)>,
    /// The retained property's value for the row being evaluated, when the
    /// predicate read it.
    captured: std::cell::Cell<Option<PropertyValue>>,
    /// One entry per row of the batch last returned, for `take_retained_reads`.
    retained: Option<Vec<Option<PropertyValue>>>,
}

/// Whether `FilterOperator::evaluate_expression` reads `variable.property`
/// itself -- as opposed to through a delegated evaluator (a comprehension, a
/// subquery, a list literal), which does not report what it read and may bind
/// `variable` to something else.
pub(super) fn filter_reads_property_directly(expr: &Expression, variable: &str, property: &str) -> bool {
    let reads = |e: &Expression| filter_reads_property_directly(e, variable, property);
    match expr {
        Expression::Property { variable: v, property: p } => v == variable && p == property,
        Expression::Binary { left, right, .. } => reads(left) || reads(right),
        Expression::Unary { expr, .. } => reads(expr),
        Expression::Function { args, .. } => args.iter().any(reads),
        Expression::Case { operand, when_clauses, else_result } => {
            operand.as_deref().is_some_and(reads)
                || when_clauses.iter().any(|(w, t)| reads(w) || reads(t))
                || else_result.as_deref().is_some_and(reads)
        }
        Expression::Index { expr, index } => reads(expr) || reads(index),
        Expression::ListSlice { expr, start, end } => {
            reads(expr) || start.as_deref().is_some_and(reads) || end.as_deref().is_some_and(reads)
        }
        _ => false,
    }
}

/// Values a filter hands to its consumer instead of the consumer reading them
/// again (#593): those whose copy does not allocate. A string is left alone --
/// a sort key borrows it from the column without copying, so handing over an
/// owned copy would trade a read for an allocation.
pub(super) fn retained_copy(value: &PropertyValue) -> Option<PropertyValue> {
    match value {
        PropertyValue::Integer(_)
        | PropertyValue::Float(_)
        | PropertyValue::Boolean(_)
        | PropertyValue::DateTime(_)
        | PropertyValue::Date(_)
        | PropertyValue::LocalTime(_)
        | PropertyValue::Time { .. }
        | PropertyValue::LocalDateTime { .. }
        | PropertyValue::Duration { .. }
        | PropertyValue::Null => Some(value.clone()),
        _ => None,
    }
}

impl FilterOperator {
    /// Create a new filter operator
    pub fn new(input: OperatorBox, predicate: Expression) -> Self {
        let parallel = Self::predicate_is_parallel(&predicate);
        Self {
            input,
            predicate,
            parallel,
            invariant_call: std::sync::Mutex::new(None),
            retain: None,
            captured: std::cell::Cell::new(None),
            retained: None,
        }
    }

    /// Whether this predicate is worth filtering across threads.
    ///
    /// `SAMYAMA_FILTER_PARALLEL_COST` overrides the threshold. It exists so
    /// `benches/filter_throughput.rs` can run both sides **interleaved in one
    /// process**, which is the only way to A/B this reliably: the effect is a
    /// ratio between per-row work and cross-core coordination, so it moves with
    /// the host, and comparing two separate benchmark runs measured 16% drift
    /// on an otherwise idle dedicated box (#529). A threshold fitted from
    /// across-run numbers would be fitted to noise.
    ///
    /// Unset in normal use. `0` forces parallel, a large value forces
    /// sequential.
    pub fn predicate_is_parallel(predicate: &Expression) -> bool {
        // A predicate that draws random numbers stays on one thread: split
        // across threads, the rows would take the draws in a different order
        // each run, and a seeded statement would stop being reproducible
        // (ML-08, #1747). `WHERE rand() < 0.1` is how datasets are sampled.
        if crate::query::executor::planner::is_volatile(predicate) {
            return false;
        }
        let threshold = std::env::var("SAMYAMA_FILTER_PARALLEL_COST")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(PARALLEL_PREDICATE_COST);
        predicate_cost(predicate) >= threshold
    }


    /// Test one row the way `next_batch` does, with the value of the retained
    /// property when one is being kept (#593). For a scan the filter is fused
    /// into (#1615).
    pub(super) fn admit(
        &self,
        record: &Record,
        store: &GraphStore,
    ) -> ExecutionResult<(bool, Option<PropertyValue>)> {
        if self.retain.is_none() {
            return Ok((self.evaluate_predicate(record, store)?, None));
        }
        self.captured.set(None);
        let passed = self.evaluate_predicate(record, store)?;
        Ok((passed, self.captured.take()))
    }

    pub(super) fn evaluate_predicate(&self, record: &Record, _store: &GraphStore) -> ExecutionResult<bool> {
        let result = self.evaluate_expression(&self.predicate, record, _store)?;

        match result {
            Value::Property(PropertyValue::Boolean(b)) => Ok(b),
            Value::Null | Value::Property(PropertyValue::Null) => Ok(false),
            _ => Err(ExecutionError::TypeError("Predicate must evaluate to boolean".to_string())),
        }
    }

    pub(super) fn evaluate_expression(&self, expr: &Expression, record: &Record, store: &GraphStore) -> ExecutionResult<Value> {
        match expr {
            // Delegates rather than adding a sixth copy of this logic; the
            // standalone evaluator is the one implementation (#654).
            Expression::ListExpr(_) | Expression::MapExpr(_) => {
                eval_expression(expr, record, store)
            }
            Expression::Variable(var) => {
                record.get(var).cloned().ok_or_else(|| unbound(record, var))
            }
            Expression::Property { variable, property } => {
                let value = read_property(record, variable, property, store, false)?;
                // Kept only for a node or relationship reference: there this
                // read and the sort key's `PropertyCursor::read` are the same
                // read of the same store (#593).
                if let (Some((v, p)), Value::Property(pv)) = (&self.retain, &value) {
                    if v == variable
                        && p == property
                        && matches!(record.get(variable), Some(Value::NodeRef(_) | Value::EdgeRef(..)))
                    {
                        if let Some(copy) = retained_copy(pv) {
                            self.captured.set(Some(copy));
                        }
                    }
                }
                Ok(value)
            }
            Expression::Literal(lit) => Ok(Value::Property(lit.clone())),
            Expression::Binary { left, op, right } => {
                // Borrowed, unless a side is the property this filter keeps for
                // its consumer (#593): that read has to produce the value.
                let retained_side = |e: &Expression| match (&self.retain, e) {
                    (Some((v, p)), Expression::Property { variable, property }) => v == variable && p == property,
                    _ => false,
                };
                if !retained_side(left) && !retained_side(right) {
                    if let Some(b) = borrowed_str_comparison(op, left, right, record, store) {
                        return Ok(Value::Property(PropertyValue::Boolean(b)));
                    }
                }
                let left_val = self.evaluate_expression(left, record, store)?;
                let right_val = self.evaluate_expression(right, record, store)?;
                self.evaluate_binary_op(op, left_val, right_val)
            }
            Expression::Function { name, args, .. } => {
                let arg_vals: Vec<Value> = args.iter()
                    .map(|a| self.evaluate_expression(a, record, store))
                    .collect::<ExecutionResult<Vec<_>>>()?;

                // A hierarchy call whose arguments are the same nodes as last
                // row has the same answer as last row (#1399). Keyed on the
                // argument *node ids* rather than on the values: `Value` is not
                // comparable, and what these functions read is the id.
                //
                // The key is only built for a function on the list, so an
                // ordinary predicate pays nothing.
                if ROW_INVARIANT_WHEN_ARGS_ARE.contains(&name.as_str()) {
                    let key: Option<Vec<u64>> = arg_vals
                        .iter()
                        .map(|v| value_node_id(v).map(|id| id.as_u64()))
                        .collect();
                    if let Some(key) = key {
                        let mut slot = self.invariant_call.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some((n, k, v)) = slot.as_ref() {
                            if n == name && k == &key {
                                return Ok(v.clone());
                            }
                        }
                        let out = eval_function(name, &arg_vals, Some(store))?;
                        *slot = Some((name.clone(), key, out.clone()));
                        return Ok(out);
                    }
                }
                eval_function(name, &arg_vals, Some(store))
            }
            Expression::Unary { op, expr } => {
                let val = self.evaluate_expression(expr, record, store)?;
                match op {
                    UnaryOp::IsNull => {
                        let is_null = matches!(val, Value::Null | Value::Property(PropertyValue::Null));
                        Ok(Value::Property(PropertyValue::Boolean(is_null)))
                    }
                    UnaryOp::IsNotNull => {
                        let is_null = matches!(val, Value::Null | Value::Property(PropertyValue::Null));
                        Ok(Value::Property(PropertyValue::Boolean(!is_null)))
                    }
                    UnaryOp::Not => {
                        match val {
                            Value::Property(PropertyValue::Boolean(b)) => Ok(Value::Property(PropertyValue::Boolean(!b))),
                            Value::Null | Value::Property(PropertyValue::Null) => Ok(Value::Property(PropertyValue::Null)),
                            _ => return Err(ExecutionError::TypeError("NOT requires boolean".to_string())),
                        }
                    }
                    UnaryOp::Minus => {
                        match val {
                            Value::Property(PropertyValue::Integer(i)) => i
                .checked_neg()
                .map(|n| Value::Property(PropertyValue::Integer(n)))
                .ok_or_else(|| ExecutionError::RuntimeError(format!("numeric value out of range: -({i})"))),
                            Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Float(-f))),
                            Value::Null | Value::Property(PropertyValue::Null) => Ok(Value::Property(PropertyValue::Null)),
                            _ => Err(ExecutionError::TypeError("Negation requires numeric type".to_string())),
                        }
                    }
                }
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

    /// The filter's binary operator, **delegated** to `eval_binary_op` (#860).
    ///
    /// This was a second, drifted implementation -- 67 lines against 346 -- and
    /// its own comment already said so: *"Note this is a second comparison
    /// implementation, the two must agree, and did not."* It agreed on the easy
    /// things and diverged on every rule added since, so a `WHERE` attached to a
    /// `MATCH` quietly used a weaker comparison engine than the same expression
    /// in a `RETURN` or after a `WITH`:
    ///
    /// ```text
    /// MATCH ()-[a]->() MATCH ()-[b]->() WHERE a = b   TypeError
    /// MATCH ()-[a]->() MATCH ()-[b]->() RETURN a = b  true
    /// ```
    ///
    /// It was missing relationship and path identity, the three-valued list and
    /// map equality of `cypher_equals`, the NaN and list ordering rules, and
    /// integer-float equality -- every comparison rule fixed this cycle applied
    /// everywhere *except* the clause most queries filter in.
    ///
    /// The seventeen `coerced_eq` / `compare_*` / `arithmetic_*` helpers it
    /// called are **deleted**, not left unused. One of them carried a rule
    /// Cypher does not have -- a String/Boolean coercion that made
    /// `i.active = 'true'` match the boolean `true` -- and keeping them as dead
    /// code invites the next change to route through them again, which is how
    /// the two engines drifted apart in the first place.
    fn evaluate_binary_op(&self, op: &BinaryOp, left: Value, right: Value) -> ExecutionResult<Value> {
        eval_binary_op(op, left, right)
    }

    // evaluate_function removed — FilterOperator now delegates to global eval_function
}

impl PhysicalOperator for FilterOperator {
    row_operator_in_subgraph!();

    fn enable_factorized_multiplicity(&mut self) -> bool {
        self.input.enable_factorized_multiplicity()
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn filter_predicate(&self) -> Option<&Expression> {
        Some(&self.predicate)
    }

    fn fuse_into_input(&mut self) -> Option<OperatorBox> {
        if self.parallel || self.retain.is_some() || !self.input.can_absorb_filter() {
            return None;
        }
        let mut input = std::mem::replace(
            &mut self.input,
            Box::new(MaterializedOperator::new(Vec::new())),
        );
        let detached = FilterOperator::new(
            Box::new(MaterializedOperator::new(Vec::new())),
            self.predicate.clone(),
        );
        input.absorb_filter(detached);
        Some(input)
    }

    fn estimate_rows(&self, _store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        Some(children.first().copied().flatten()? * predicate_selectivity(&self.predicate))
    }

    /// Accepted when the predicate reads `variable.property` itself, and only
    /// for one property: the case this exists for is `WHERE p ... ORDER BY p`.
    fn retain_property_reads(&mut self, variable: &str, property: &str) -> bool {
        if let Some((v, p)) = &self.retain {
            return v == variable && p == property;
        }
        if !filter_reads_property_directly(&self.predicate, variable, property) {
            return false;
        }
        self.retain = Some((variable.to_string(), property.to_string()));
        true
    }

    fn take_retained_reads(&mut self) -> Option<Vec<Option<PropertyValue>>> {
        self.retained.take()
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        while let Some(record) = self.input.next(store)? {
            if self.evaluate_predicate(&record, store)? {
                return Ok(Some(record));
            }
        }
        Ok(None)
    }

    // A pass-through operator's default `next_mut` delegates to `next`, which
    // reads its input read-only -- so a write beneath a FILTER refused outright
    // with "requires mutable store access". Same defect class as #649, which
    // fixed it for SKIP and LIMIT and named them "the last two pass-through
    // operators that still had it"; SORT and FILTER also had it (#866).
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        while let Some(record) = self.input.next_mut(store, tenant_id)? {
            if self.evaluate_predicate(&record, store)? {
                return Ok(Some(record));
            }
        }
        Ok(None)
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        let mut filtered_records = Vec::new();
        // The values the predicate read, one per surviving row, when asked to
        // keep them (#593). Dropped for the batch if any of it went through
        // the parallel path, which evaluates elsewhere and keeps nothing.
        let mut retained: Option<Vec<Option<PropertyValue>>> = self.retain.as_ref().map(|_| Vec::new());
        self.retained = None;

        while filtered_records.len() < batch_size {
            if let Some(batch) = self.input.next_batch(store, batch_size)? {
                let records = batch.records;
                // Parallel only where the predicate is expensive enough to pay
                // for moving records across threads (#559). A small batch is
                // still not worth splitting whatever the predicate costs.
                if self.parallel && records.len() >= 256 {
                    let predicate = self.predicate.clone();
                    let passed: Vec<Record> = records.into_par_iter()
                        .filter(|record| {
                            eval_predicate_standalone(&predicate, record, store).unwrap_or(false)
                        })
                        .collect();
                    filtered_records.extend(passed);
                    retained = None;
                } else if let Some(kept) = retained.as_mut() {
                    for record in records {
                        self.captured.set(None);
                        let passed = self.evaluate_predicate(&record, store)?;
                        let value = self.captured.take();
                        if passed {
                            filtered_records.push(record);
                            kept.push(value);
                        }
                    }
                } else {
                    for record in records {
                        if self.evaluate_predicate(&record, store)? {
                            filtered_records.push(record);
                        }
                    }
                }
            } else {
                break;
            }
        }

        if filtered_records.is_empty() {
            Ok(None)
        } else {
            self.retained = retained;
            Ok(Some(RecordBatch {
                records: filtered_records,
                columns: Vec::new(), // Filter doesn't change columns
                plan_hash: None,
            }))
        }
    }

    fn reset(&mut self) {
        self.input.reset();
        self.retained = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "Filter".to_string(),
            details: format_expression(&self.predicate),
            children: vec![self.input.describe()],
        }
    }
}

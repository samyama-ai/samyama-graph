//! Join operators: cartesian product, hash join and left outer join.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// Cartesian product operator: MATCH (a:X), (b:Y)
/// Produces all combinations of records from left and right inputs
pub struct CartesianProductOperator {
    /// Charges the materialised rows for as long as they are held (#2276).
    mem_slot: crate::query::executor::memory_budget::MemorySlot,
    left: OperatorBox,
    right: OperatorBox,
    left_records: Vec<Record>,
    left_index: usize,
    current_right: Option<Record>,
    left_materialized: bool,
    /// Set once the left input has been drained through `next_mut`.
    /// Without it a second call would re-drain an already-consumed side.
    left_drained_mut: bool,
    /// Whether the *right* side has been drained through `next_mut`.
    ///
    /// It had no counterpart: `next_mut` drained the left and then called
    /// `self.next(store)`, which drives the right through the read path. A
    /// mutating operator on the right — `CALL algo.or.solve(...)`, which the
    /// clause pipeline joins in — therefore got the read executor's refusal
    /// from inside a statement that was correctly routed as a write (#1479).
    right_drained_mut: bool,
}

impl CartesianProductOperator {
    pub fn new(left: OperatorBox, right: OperatorBox) -> Self {
        Self {
            mem_slot: crate::query::executor::memory_budget::MemorySlot::new("CartesianProduct"),
            left,
            right,
            left_records: Vec::new(),
            left_index: 0,
            current_right: None,
            left_materialized: false,
            left_drained_mut: false,
            right_drained_mut: false,
        }
    }

    fn materialize_left(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        if self.left_materialized {
            return Ok(());
        }
        let mut count = 0u64;
        self.mem_slot = crate::query::executor::memory_budget::MemorySlot::new("CartesianProduct");
        let track = self.mem_slot.is_active();
        let mut heap = 0usize;
        while let Some(record) = self.left.next(store)? {
            if track {
                heap = heap.saturating_add(record.approx_heap_bytes());
            }
            self.left_records.push(record);
            count += 1;
            if track && (count & 1023) == 0 {
                self.mem_slot.set_bytes(
                    self.left_records.capacity() * std::mem::size_of::<Record>() + heap,
                )?;
            }
            if count % 10000 == 0 { check_deadline()?; }
        }
        if track {
            self.mem_slot.set_bytes(
                self.left_records.capacity() * std::mem::size_of::<Record>() + heap,
            )?;
        }
        self.left_materialized = true;
        Ok(())
    }
}

impl PhysicalOperator for CartesianProductOperator {
    row_operator_in_subgraph!();

    fn estimate_rows(&self, _store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        match children {
            [Some(l), Some(r)] => Some(l * r),
            _ => None,
        }
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.left, &mut self.right]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        self.materialize_left(store)?;
        if self.left_records.is_empty() {
            return Ok(None);
        }
        loop {
            if self.current_right.is_none() {
                self.current_right = self.right.next(store)?;
                self.left_index = 0;
                if self.current_right.is_none() {
                    return Ok(None);
                }
            }
            if self.left_index < self.left_records.len() {
                let left_record = &self.left_records[self.left_index];
                let right_record = self.current_right.as_ref().unwrap();
                let mut merged = left_record.clone();
                for (key, value) in right_record.bindings() {
                    merged.bind(key.clone(), value.clone());
                }
                self.left_index += 1;
                return Ok(Some(merged));
            } else {
                self.current_right = None;
            }
        }
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        self.materialize_left(store)?;
        if self.left_records.is_empty() {
            return Ok(None);
        }

        let mut results = Vec::with_capacity(batch_size);
        while results.len() < batch_size {
            if self.current_right.is_none() {
                self.current_right = self.right.next(store)?;
                self.left_index = 0;
                if self.current_right.is_none() {
                    break;
                }
            }

            let take = (batch_size - results.len()).min(self.left_records.len() - self.left_index);
            let right_record = self.current_right.as_ref().unwrap();

            for i in 0..take {
                let left_record = &self.left_records[self.left_index + i];
                let mut merged = left_record.clone();
                for (key, value) in right_record.bindings() {
                    merged.bind(key.clone(), value.clone());
                }
                results.push(merged);
            }

            self.left_index += take;
            if self.left_index >= self.left_records.len() {
                self.current_right = None;
            }
        }

        if results.is_empty() {
            Ok(None)
        } else {
            Ok(Some(RecordBatch { records: results, columns: Vec::new(), plan_hash: None }))
        }
    }


    // A clause pipeline can put writes on the left of a join: `CREATE (n:C)
    // WITH n MATCH (a:A) RETURN a, n` plans the CREATE below this operator.
    // Draining that side with the read-only `next` makes the write operators
    // refuse — they cannot reach a mutable store — so the left input is drained
    // once with `next_mut` and replaced by its own rows. Everything below has
    // then already run, and the read-only path is correct for the rest.
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if !self.left_drained_mut {
            let mut rows = Vec::new();
            let mut count = 0u64;
            while let Some(record) = self.left.next_mut(store, tenant_id)? {
                rows.push(record);
                count += 1;
                if count % 10000 == 0 {
                    check_deadline()?;
                }
            }
            self.left = Box::new(MaterializedOperator::new(rows));
            self.left_drained_mut = true;
        }
        if !self.right_drained_mut {
            // Symmetric with the left. Without it the right side is driven by
            // `next`, and a mutating child there never reaches `next_mut`.
            let mut rows = Vec::new();
            let mut count = 0u64;
            while let Some(record) = self.right.next_mut(store, tenant_id)? {
                rows.push(record);
                count += 1;
                if count % 10000 == 0 {
                    check_deadline()?;
                }
            }
            self.right = Box::new(MaterializedOperator::new(rows));
            self.right_drained_mut = true;
        }
        self.next(store)
    }

    fn reset(&mut self) {
        self.mem_slot.clear();
        self.left.reset();
        self.right.reset();
        self.left_records.clear();
        self.left_index = 0;
        self.current_right = None;
        self.left_materialized = false;
    }

    /// The one operator whose output is the *product* of its inputs, and the
    /// source of every unbounded intermediate this guard exists for. Two
    /// scans of 2,000 nodes is four million rows; three is eight billion.
    fn amplifies_rows(&self) -> bool {
        true
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "CartesianProduct".to_string(),
            details: String::new(),
            children: vec![self.left.describe(), self.right.describe()],
        }
    }
}

/// Join operator: Joins two inputs on a shared variable
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) enum HashJoinKey {
    Identity(Vec<Value>),
    Expression(Vec<JoinKey>),
}

pub struct JoinOperator {
    /// Charges the materialised rows for as long as they are held (#2276).
    mem_slot: crate::query::executor::memory_budget::MemorySlot,
    left: OperatorBox,
    right: OperatorBox,
    /// **Every** variable shared between the two sides, not just one.
    ///
    /// Joining on a single shared variable silently drops the correlation carried by the
    /// others and returns a cartesian product across them. The planner used to pass the
    /// first element of a `HashSet` intersection, so which correlation was enforced — and
    /// therefore whether the answer was right — varied between runs of the same query on
    /// the same data (#360).
    join_vars: Vec<String>,
    expression_keys: Vec<(Expression, Expression)>,
    left_records: HashMap<HashJoinKey, Vec<Record>>,
    right_records: Vec<Record>,
    current_right_index: usize,
    current_left_list_index: usize,
    materialized: bool,
    /// Set once the left input has been drained through `next_mut`.
    /// Without it a second call would re-drain an already-consumed side.
    left_drained_mut: bool,
    /// Whether the *right* side has been drained through `next_mut`.
    ///
    /// It had no counterpart: `next_mut` drained the left and then called
    /// `self.next(store)`, which drives the right through the read path. A
    /// mutating operator on the right — `CALL algo.or.solve(...)`, which the
    /// clause pipeline joins in — therefore got the read executor's refusal
    /// from inside a statement that was correctly routed as a write (#1479).
    right_drained_mut: bool,
    /// Most bytes buffered, once PROFILE asks for it (#2078).
    peak_bytes: Option<usize>,
}

impl JoinOperator {
    /// The composite key: every join variable's value, in a fixed order. `None` when the
    /// record does not bind them all, in which case it cannot match anything.
    fn key_of(record: &Record, vars: &[String]) -> Option<Vec<Value>> {
        vars.iter().map(|v| record.get(v).cloned()).collect()
    }

    pub fn new(left: OperatorBox, right: OperatorBox, join_vars: Vec<String>) -> Self {
        Self {
            mem_slot: crate::query::executor::memory_budget::MemorySlot::new("HashJoin"),
            peak_bytes: None,
            left,
            right,
            join_vars,
            expression_keys: Vec::new(),
            left_records: HashMap::new(),
            right_records: Vec::new(),
            current_right_index: 0,
            current_left_list_index: 0,
            materialized: false,
            left_drained_mut: false,
            right_drained_mut: false,
        }
    }

    /// Property-expression keys use Cypher equality rather than Value hashing.
    pub fn on_expressions(left: OperatorBox, right: OperatorBox, keys: Vec<(Expression, Expression)>) -> Self {
        let mut join = Self::new(left, right, Vec::new());
        join.expression_keys = keys;
        join
    }

    fn hash_key(&self, record: &Record, right: bool, store: &GraphStore) -> ExecutionResult<Option<HashJoinKey>> {
        if self.expression_keys.is_empty() {
            return Ok(Self::key_of(record, &self.join_vars).map(HashJoinKey::Identity));
        }
        let mut parts = Vec::with_capacity(self.expression_keys.len());
        for (left_expr, right_expr) in &self.expression_keys {
            let value = eval_expression(if right { right_expr } else { left_expr }, record, store)?;
            let Value::Property(property) = value else { return Ok(None) };
            let Some(key) = join_key_of(&property) else { return Ok(None) };
            parts.push(key);
        }
        Ok(Some(HashJoinKey::Expression(parts)))
    }

    fn materialize(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        if self.materialized {
            return Ok(());
        }

        // Materialize left into a hash map (with periodic timeout check)
        self.mem_slot = crate::query::executor::memory_budget::MemorySlot::new("HashJoin");
        let track = self.mem_slot.is_active();
        let mut heap = 0usize;
        let mut left_rows = 0usize;
        let mut count = 0u64;
        while let Some(record) = self.left.next(store)? {
            if let Some(key) = self.hash_key(&record, false, store)? {
                if track {
                    heap = heap.saturating_add(record.approx_heap_bytes());
                    left_rows += 1;
                }
                self.left_records.entry(key).or_default().push(record);
            }
            count += 1;
            if track && (count & 1023) == 0 {
                let held = left_rows * std::mem::size_of::<Record>()
                    + self.left_records.capacity() * 64
                    + heap;
                self.mem_slot.set_bytes(held)?;
            }
            if count % 10000 == 0 { check_deadline()?; }
        }

        // Materialize right into a list
        count = 0;
        while let Some(record) = self.right.next(store)? {
            if track {
                heap = heap.saturating_add(record.approx_heap_bytes());
            }
            self.right_records.push(record);
            count += 1;
            if track && (count & 1023) == 0 {
                let held = (left_rows + self.right_records.capacity()) * std::mem::size_of::<Record>()
                    + self.left_records.capacity() * 64
                    + heap;
                self.mem_slot.set_bytes(held)?;
            }
            if count % 10000 == 0 { check_deadline()?; }
        }
        if track {
            let held = (left_rows + self.right_records.capacity()) * std::mem::size_of::<Record>()
                + self.left_records.capacity() * 64
                + heap;
            self.mem_slot.set_bytes(held)?;
        }

        self.materialized = true;
        Ok(())
    }
}

impl PhysicalOperator for JoinOperator {
    row_operator_in_subgraph!();

    /// The hashed left side and the buffered right side.
    fn memory_bytes(&self) -> Option<usize> {
        self.peak_bytes
    }

    fn track_memory(&mut self) {
        self.peak_bytes.get_or_insert(0);
    }

    /// An equi-join on node variables: each row of the smaller side meets about
    /// one row of the larger.
    fn estimate_rows(&self, _store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        match children {
            [Some(l), Some(r)] => Some(l.min(*r)),
            _ => None,
        }
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.left, &mut self.right]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        self.materialize(store)?;
        if let Some(peak) = self.peak_bytes { self.peak_bytes = Some(peak.max(records_bytes(self.left_records.values().flatten()) + records_bytes(self.right_records.iter()))); }

        while self.current_right_index < self.right_records.len() {
            let right_record = &self.right_records[self.current_right_index];
            if let Some(join_key) = self.hash_key(right_record, true, store)? {
                if let Some(left_list) = self.left_records.get(&join_key) {
                    if self.current_left_list_index < left_list.len() {
                        let left_record = &left_list[self.current_left_list_index];
                        self.current_left_list_index += 1;

                        // Merge records
                        let mut merged = left_record.clone();
                        for (key, value) in right_record.bindings() {
                            merged.bind(key.clone(), value.clone());
                        }
                        return Ok(Some(merged));
                    }
                }
            }
            
            // Move to next right record
            self.current_right_index += 1;
            self.current_left_list_index = 0;
        }

        Ok(None)
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        self.materialize(store)?;
        if let Some(peak) = self.peak_bytes { self.peak_bytes = Some(peak.max(records_bytes(self.left_records.values().flatten()) + records_bytes(self.right_records.iter()))); }
        let mut results = Vec::with_capacity(batch_size);

        while results.len() < batch_size && self.current_right_index < self.right_records.len() {
            let right_record = &self.right_records[self.current_right_index];
            if let Some(join_key) = self.hash_key(right_record, true, store)? {
                if let Some(left_list) = self.left_records.get(&join_key) {
                    let take = (batch_size - results.len()).min(left_list.len() - self.current_left_list_index);
                    
                    for i in 0..take {
                        let left_record = &left_list[self.current_left_list_index + i];
                        let mut merged = left_record.clone();
                        for (key, value) in right_record.bindings() {
                            merged.bind(key.clone(), value.clone());
                        }
                        results.push(merged);
                    }
                    
                    self.current_left_list_index += take;
                    if self.current_left_list_index >= left_list.len() {
                        self.current_right_index += 1;
                        self.current_left_list_index = 0;
                    }
                } else {
                    self.current_right_index += 1;
                    self.current_left_list_index = 0;
                }
            } else {
                self.current_right_index += 1;
                self.current_left_list_index = 0;
            }
        }

        if results.is_empty() {
            Ok(None)
        } else {
            Ok(Some(RecordBatch { records: results, columns: Vec::new(), plan_hash: None }))
        }
    }


    // A clause pipeline can put writes on the left of a join: `CREATE (n:C)
    // WITH n MATCH (a:A) RETURN a, n` plans the CREATE below this operator.
    // Draining that side with the read-only `next` makes the write operators
    // refuse — they cannot reach a mutable store — so the left input is drained
    // once with `next_mut` and replaced by its own rows. Everything below has
    // then already run, and the read-only path is correct for the rest.
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if !self.left_drained_mut {
            let mut rows = Vec::new();
            let mut count = 0u64;
            while let Some(record) = self.left.next_mut(store, tenant_id)? {
                rows.push(record);
                count += 1;
                if count % 10000 == 0 {
                    check_deadline()?;
                }
            }
            self.left = Box::new(MaterializedOperator::new(rows));
            self.left_drained_mut = true;
        }
        if !self.right_drained_mut {
            // Symmetric with the left. Without it the right side is driven by
            // `next`, and a mutating child there never reaches `next_mut`.
            let mut rows = Vec::new();
            let mut count = 0u64;
            while let Some(record) = self.right.next_mut(store, tenant_id)? {
                rows.push(record);
                count += 1;
                if count % 10000 == 0 {
                    check_deadline()?;
                }
            }
            self.right = Box::new(MaterializedOperator::new(rows));
            self.right_drained_mut = true;
        }
        self.next(store)
    }

    fn reset(&mut self) {
        self.mem_slot.clear();
        self.left.reset();
        self.right.reset();
        self.left_records.clear();
        self.right_records.clear();
        self.current_right_index = 0;
        self.current_left_list_index = 0;
        self.materialized = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: if self.expression_keys.is_empty() { "HashJoin" } else { "ExpressionHashJoin" }.to_string(),
            details: if self.expression_keys.is_empty() { format!("on={}", self.join_vars.join(",")) } else { format!("on={:?}", self.expression_keys) },
            children: vec![self.left.describe(), self.right.describe()],
        }
    }
}

/// Left outer join operator for OPTIONAL MATCH
/// Iterates left records and probes right records by join variable.
/// When no right match exists, emits the left record with NULL for right-only variables.
pub struct LeftOuterJoinOperator {
    /// Charges the materialised rows for as long as they are held (#2276).
    mem_slot: crate::query::executor::memory_budget::MemorySlot,
    left: OperatorBox,
    right: OperatorBox,
    /// Every shared variable — see [`JoinOperator::join_vars`] (#360).
    join_vars: Vec<String>,
    right_only_vars: Vec<String>,
    /// A predicate spanning both sides, evaluated **inside** the join.
    ///
    /// `OPTIONAL MATCH (x)-[:E1]->(y) WHERE x.val < y.val` scopes its WHERE to
    /// the optional match. Applied as an ordinary filter above the join it
    /// deletes the null-filled rows the OPTIONAL MATCH exists to produce —
    /// `MATCH (x:X) OPTIONAL MATCH ... WHERE y.val > 4` returned one row where
    /// Cypher returns three. A pair failing this predicate is *not a match*,
    /// so the left row is still emitted with nulls (#667).
    join_predicate: Option<Expression>,
    // Materialized data
    left_records: Vec<Record>,
    right_hash: HashMap<Vec<Value>, Vec<Record>>,
    // Iteration state
    current_left_idx: usize,
    current_right_match_idx: usize,
    null_emitted: bool,
    /// Whether any right row for the current left row satisfied
    /// `join_predicate`. A left row whose every candidate fails it has *no
    /// match*, so it is still emitted with nulls (#667).
    any_match_for_left: bool,
    materialized: bool,
    /// Set once the left input has been drained through `next_mut`.
    /// Without it a second call would re-drain an already-consumed side.
    left_drained_mut: bool,
    /// Whether the *right* side has been drained through `next_mut`.
    ///
    /// It had no counterpart: `next_mut` drained the left and then called
    /// `self.next(store)`, which drives the right through the read path. A
    /// mutating operator on the right — `CALL algo.or.solve(...)`, which the
    /// clause pipeline joins in — therefore got the read executor's refusal
    /// from inside a statement that was correctly routed as a write (#1479).
    right_drained_mut: bool,
}

impl LeftOuterJoinOperator {
    pub fn new(
        left: OperatorBox,
        right: OperatorBox,
        join_vars: Vec<String>,
        right_only_vars: Vec<String>,
    ) -> Self {
        Self {
            mem_slot: crate::query::executor::memory_budget::MemorySlot::new("LeftOuterJoin"),
            left,
            right,
            join_vars,
            right_only_vars,
            join_predicate: None,
            left_records: Vec::new(),
            right_hash: HashMap::new(),
            current_left_idx: 0,
            current_right_match_idx: 0,
            null_emitted: false,
            any_match_for_left: false,
            materialized: false,
            left_drained_mut: false,
            right_drained_mut: false,
        }
    }

    /// A predicate that must hold for a left/right pair to count as a match.
    ///
    /// Rows failing it are not filtered out — the left row is emitted with the
    /// right side null, which is what distinguishes a join condition from a
    /// WHERE above the join (#667).
    pub fn with_join_predicate(mut self, predicate: Expression) -> Self {
        self.join_predicate = Some(predicate);
        self
    }

    fn materialize(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        if self.materialized {
            return Ok(());
        }

        // Materialize left as flat list (with timeout check)
        self.mem_slot = crate::query::executor::memory_budget::MemorySlot::new("LeftOuterJoin");
        let track = self.mem_slot.is_active();
        let mut heap = 0usize;
        let mut right_rows = 0usize;
        let mut count = 0u64;
        while let Some(record) = self.left.next(store)? {
            if track {
                heap = heap.saturating_add(record.approx_heap_bytes());
            }
            self.left_records.push(record);
            count += 1;
            if track && (count & 1023) == 0 {
                self.mem_slot.set_bytes(
                    self.left_records.capacity() * std::mem::size_of::<Record>() + heap,
                )?;
            }
            if count % 10000 == 0 { check_deadline()?; }
        }

        // Materialize right into a hash map by join variable
        count = 0;
        while let Some(record) = self.right.next(store)? {
            if let Some(val) = JoinOperator::key_of(&record, &self.join_vars) {
                if track {
                    heap = heap.saturating_add(record.approx_heap_bytes());
                    right_rows += 1;
                }
                self.right_hash.entry(val.clone()).or_default().push(record);
            }
            count += 1;
            if track && (count & 1023) == 0 {
                let held = (self.left_records.capacity() + right_rows) * std::mem::size_of::<Record>()
                    + self.right_hash.capacity() * 64
                    + heap;
                self.mem_slot.set_bytes(held)?;
            }
            if count % 10000 == 0 { check_deadline()?; }
        }
        if track {
            let held = (self.left_records.capacity() + right_rows) * std::mem::size_of::<Record>()
                + self.right_hash.capacity() * 64
                + heap;
            self.mem_slot.set_bytes(held)?;
        }

        self.materialized = true;
        Ok(())
    }
}

impl PhysicalOperator for LeftOuterJoinOperator {
    row_operator_in_subgraph!();

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.left, &mut self.right]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        self.materialize(store)?;

        while self.current_left_idx < self.left_records.len() {
            let left_record = &self.left_records[self.current_left_idx];

            if let Some(join_val) = JoinOperator::key_of(left_record, &self.join_vars) {
                if let Some(right_list) = self.right_hash.get(&join_val) {
                    // Has right matches — emit merged records
                    while self.current_right_match_idx < right_list.len() {
                        let right_record = &right_list[self.current_right_match_idx];
                        self.current_right_match_idx += 1;

                        let mut merged = left_record.clone();
                        for (key, value) in right_record.bindings() {
                            merged.bind(key.clone(), value.clone());
                        }
                        // A pair failing the join predicate is not a match.
                        // Skipping it here rather than filtering above the join
                        // is the whole point: the left row survives, with nulls,
                        // if nothing else matches (#667).
                        if let Some(pred) = &self.join_predicate {
                            let holds = matches!(
                                eval_expression(pred, &merged, store)?,
                                Value::Property(PropertyValue::Boolean(true))
                            );
                            if !holds {
                                continue;
                            }
                        }
                        self.any_match_for_left = true;
                        return Ok(Some(merged));
                    }
                    // Every candidate failed the predicate: this left row has no
                    // match at all, so it gets the null treatment.
                    if !self.any_match_for_left && !self.null_emitted {
                        self.null_emitted = true;
                        let mut merged = left_record.clone();
                        for var in &self.right_only_vars {
                            merged.bind(var.clone(), Value::Null);
                        }
                        return Ok(Some(merged));
                    }
                    // Exhausted right matches for this left record — advance
                } else if !self.null_emitted {
                    // No right matches — emit left record with NULLs
                    self.null_emitted = true;
                    let mut merged = left_record.clone();
                    for var in &self.right_only_vars {
                        merged.bind(var.clone(), Value::Null);
                    }
                    return Ok(Some(merged));
                }
            } else if !self.null_emitted {
                // Left record has no join var value — emit with NULLs
                self.null_emitted = true;
                let mut merged = left_record.clone();
                for var in &self.right_only_vars {
                    merged.bind(var.clone(), Value::Null);
                }
                return Ok(Some(merged));
            }

            // Move to next left record
            self.current_left_idx += 1;
            self.current_right_match_idx = 0;
            self.null_emitted = false;
            self.any_match_for_left = false;
        }

        Ok(None)
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        let mut results = Vec::with_capacity(batch_size);
        while results.len() < batch_size {
            match self.next(store)? {
                Some(record) => results.push(record),
                None => break,
            }
        }
        if results.is_empty() {
            Ok(None)
        } else {
            Ok(Some(RecordBatch { records: results, columns: Vec::new(), plan_hash: None }))
        }
    }


    // A clause pipeline can put writes on the left of a join: `CREATE (n:C)
    // WITH n MATCH (a:A) RETURN a, n` plans the CREATE below this operator.
    // Draining that side with the read-only `next` makes the write operators
    // refuse — they cannot reach a mutable store — so the left input is drained
    // once with `next_mut` and replaced by its own rows. Everything below has
    // then already run, and the read-only path is correct for the rest.
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if !self.left_drained_mut {
            let mut rows = Vec::new();
            let mut count = 0u64;
            while let Some(record) = self.left.next_mut(store, tenant_id)? {
                rows.push(record);
                count += 1;
                if count % 10000 == 0 {
                    check_deadline()?;
                }
            }
            self.left = Box::new(MaterializedOperator::new(rows));
            self.left_drained_mut = true;
        }
        if !self.right_drained_mut {
            // Symmetric with the left. Without it the right side is driven by
            // `next`, and a mutating child there never reaches `next_mut`.
            let mut rows = Vec::new();
            let mut count = 0u64;
            while let Some(record) = self.right.next_mut(store, tenant_id)? {
                rows.push(record);
                count += 1;
                if count % 10000 == 0 {
                    check_deadline()?;
                }
            }
            self.right = Box::new(MaterializedOperator::new(rows));
            self.right_drained_mut = true;
        }
        self.next(store)
    }

    fn reset(&mut self) {
        self.mem_slot.clear();
        self.left.reset();
        self.right.reset();
        self.left_records.clear();
        self.right_hash.clear();
        self.current_left_idx = 0;
        self.current_right_match_idx = 0;
        self.null_emitted = false;
        self.materialized = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "LeftOuterJoin".to_string(),
            details: format!("on={}", self.join_vars.join(",")),
            children: vec![self.left.describe(), self.right.describe()],
        }
    }
}

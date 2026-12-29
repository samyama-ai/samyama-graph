//! Row-shaping operators: eager, bind path, limit, skip, sort, distinct, single
//! row, materialized, unwind and the `WITH` barrier.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// Limit operator: LIMIT 10
/// Drains its input completely on the first pull, then replays the rows.
///
/// Cypher's rule is that `SKIP` and `LIMIT` trim the **result set** and not the
/// **side effects**: `CREATE (n:N) RETURN n LIMIT 0` still creates the node.
/// Without this, `LimitOperator(0)` never pulls, so the create beneath it never
/// runs and the write is silently skipped -- a query that reports success and
/// changes nothing (#866).
///
/// It is the standard "eager" barrier, placed between a write and a row-count
/// clause. Only there: making every `LIMIT` eager would undo the whole point of
/// a limit on a read, which is to stop early.
pub struct EagerOperator {
    input: OperatorBox,
    skip: usize,
    limit: Option<usize>,
    buffered: Vec<Record>,
    idx: usize,
    drained: bool,
    /// Charges `buffered` for as long as it is held (#2276).
    mem_slot: crate::query::executor::memory_budget::MemorySlot,
}

impl EagerOperator {
    /// Wrap `input` so it runs to completion, then replay it trimmed by `skip`
    /// and `limit`.
    ///
    /// The trimming is **this operator's job** rather than a `Skip`/`Limit`
    /// above it, because `LimitOperator(0)` returns without pulling at all --
    /// so a lazy barrier beneath it is never reached and the write never runs.
    /// Being outermost is what makes the write happen.
    pub fn new(input: OperatorBox, skip: usize, limit: Option<usize>) -> Self {
        Self { input, skip, limit, buffered: Vec::new(), idx: 0, drained: false, mem_slot: crate::query::executor::memory_budget::MemorySlot::new("Eager") }
    }

    fn emit(&mut self) -> Option<Record> {
        let start = self.skip;
        let end = match self.limit {
            Some(l) => (start + l).min(self.buffered.len()),
            None => self.buffered.len(),
        };
        let pos = start + self.idx;
        if pos >= end {
            return None;
        }
        self.idx += 1;
        Some(self.buffered[pos].clone())
    }
}

impl PhysicalOperator for EagerOperator {
    fn live_read(&self) -> Option<LiveRead<'_>> {
        Some(LiveRead::Drained)
    }

    row_operator_in_subgraph!();

    fn estimate_rows(&self, _store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        pass_through_estimate(children)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if !self.drained {
            self.mem_slot = crate::query::executor::memory_budget::MemorySlot::new("Eager");
            let track = self.mem_slot.is_active();
            let mut heap = 0usize;
            while let Some(r) = self.input.next(store)? {
                if track {
                    heap = heap.saturating_add(r.approx_heap_bytes());
                }
                self.buffered.push(r);
                if track && (self.buffered.len() & 1023) == 0 {
                    self.mem_slot.set_bytes(
                        self.buffered.capacity() * std::mem::size_of::<Record>() + heap,
                    )?;
                }
            }
            if track {
                self.mem_slot.set_bytes(
                    self.buffered.capacity() * std::mem::size_of::<Record>() + heap,
                )?;
            }
            self.drained = true;
        }
        Ok(self.emit())
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if !self.drained {
            while let Some(r) = self.input.next_mut(store, tenant_id)? {
                self.buffered.push(r);
            }
            self.drained = true;
        }
        Ok(self.emit())
    }

    /// **Refuses a pushed-down limit.** Accepting one would let the limit reach
    /// the write again, which is the defect this operator exists to prevent.
    fn try_push_limit(&mut self, _n: usize) -> bool {
        false
    }

    /// Enable factorized bag-multiplicity tuple emission (#2596).
    fn enable_factorized_multiplicity(&mut self) -> bool {
        false
    }

    fn reset(&mut self) {
        self.input.reset();
        self.buffered.clear();
        self.mem_slot.clear();
        self.idx = 0;
        self.drained = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "Eager".to_string(),
            details: String::new(),
            children: vec![self.input.describe()],
        }
    }
}

/// Binds `p` for a **named path on a write pattern**: `CREATE p = (a)-[:R]->(b)`.
///
/// The parser has always captured `path_variable` on a `CREATE`/`MERGE`
/// pattern, and the write operators never bound it, so `RETURN p` failed with
/// `VariableNotFound("p")` — a query that parses and then cannot name what it
/// just made (#876).
///
/// It reads the node and relationship variables the write already bound and
/// assembles the path from them, rather than teaching every write operator to
/// build one. Anonymous positions get a synthetic handle from the planner for
/// the same reason edges do: something has to be nameable for the path to
/// reference it.
pub struct BindPathOperator {
    input: OperatorBox,
    /// `(path variable, node handles in order, relationship handles in order)`.
    paths: Vec<(String, Vec<String>, Vec<String>)>,
}

impl BindPathOperator {
    /// Wrap `input`, binding each named path from the handles listed.
    pub fn new(input: OperatorBox, paths: Vec<(String, Vec<String>, Vec<String>)>) -> Self {
        Self { input, paths }
    }

    fn bind(&self, mut record: Record) -> Record {
        for (path_var, node_vars, edge_vars) in &self.paths {
            let nodes: Vec<NodeId> =
                node_vars.iter().filter_map(|v| record.get(v).and_then(|x| x.node_id())).collect();
            // A path whose nodes are not all bound is not a path; leaving the
            // variable unbound gives the caller the same "not found" it had
            // before, rather than a plausible shorter path.
            if nodes.len() != node_vars.len() {
                continue;
            }
            let edges: Vec<crate::graph::types::EdgeId> = edge_vars
                .iter()
                .filter_map(|v| match record.get(v) {
                    Some(Value::EdgeRef(id, ..)) | Some(Value::Edge(id, _)) => Some(*id),
                    _ => None,
                })
                .collect();
            if edges.len() != edge_vars.len() {
                continue;
            }
            record.bind(path_var.clone(), Value::Path { nodes, edges });
        }
        record
    }
}

impl PhysicalOperator for BindPathOperator {
    row_operator_in_subgraph!();

    fn estimate_rows(&self, _store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        pass_through_estimate(children)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Ok(self.input.next(store)?.map(|r| self.bind(r)))
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        Ok(self.input.next_mut(store, tenant_id)?.map(|r| self.bind(r)))
    }

    fn reset(&mut self) {
        self.input.reset();
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "BindPath".to_string(),
            details: self.paths.iter().map(|(p, _, _)| p.clone()).collect::<Vec<_>>().join(", "),
            children: vec![self.input.describe()],
        }
    }
}

pub struct LimitOperator {
    /// Input operator
    input: OperatorBox,
    /// Maximum number of records
    limit: usize,
    /// Current count
    count: usize,
}

impl LimitOperator {
    /// Create a new limit operator
    pub fn new(input: OperatorBox, limit: usize) -> Self {
        Self { input, limit, count: 0 }
    }
}

impl PhysicalOperator for LimitOperator {
    row_operator_in_subgraph!();

    fn estimate_rows(&self, _store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        Some(children.first().copied().flatten()?.min(self.limit as f64))
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.count >= self.limit {
            return Ok(None);
        }

        if let Some(record) = self.input.next(store)? {
            self.count += 1;
            Ok(Some(record))
        } else {
            Ok(None)
        }
    }

    // A pass-through operator's default `next_mut` delegates to `next`, which
    // reads its input read-only -- so a LIMIT above a write made the write
    // operators refuse outright: `UNWIND [...] AS x CREATE (n) RETURN n.num
    // LIMIT 2` failed with "requires mutable store access". Same defect class
    // as the barriers in #622 and the joins in #624, in the last two
    // pass-through operators that still had it (#649).
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if self.count >= self.limit {
            return Ok(None);
        }

        if let Some(record) = self.input.next_mut(store, tenant_id)? {
            self.count += 1;
            Ok(Some(record))
        } else {
            Ok(None)
        }
    }

    fn try_push_limit(&mut self, n: usize) -> bool {
        // Forward the more restrictive of (incoming hint, our own limit).
        // This handles `RETURN ... LIMIT 5 LIMIT 3` and similar nested-limit
        // patterns correctly.
        let effective = self.limit.min(n);
        self.input.try_push_limit(effective)
    }

    fn hint_early_stop(&mut self, n: usize) -> bool {
        self.input.hint_early_stop(self.limit.min(n))
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        if self.count >= self.limit {
            return Ok(None);
        }

        let remaining = self.limit - self.count;
        let request_size = batch_size.min(remaining);

        if let Some(mut batch) = self.input.next_batch(store, request_size)? {
            if batch.records.len() > remaining {
                batch.records.truncate(remaining);
            }
            self.count += batch.records.len();
            Ok(Some(batch))
        } else {
            Ok(None)
        }
    }

    fn reset(&mut self) {
        self.input.reset();
        self.count = 0;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "Limit".to_string(),
            details: format!("{}", self.limit),
            children: vec![self.input.describe()],
        }
    }
}

/// Sort operator: ORDER BY n.age ASC
/// One part of a sort key: a value, or a string borrowed from the column that
/// holds it. The key lives only while `execute_all` holds the store, so the
/// borrow is free, and a string key no longer copies its value per row (#750).
pub(super) enum KeyPart<'s> {
    Value(Value),
    Str(&'s str),
}

/// One row's `ORDER BY` key: up to two parts inline, more on the heap.
///
/// A `Vec<Value>` per row was one allocator call for every row sorted,
/// whatever the key's type -- half of what `Sort` added per row (#750). One and
/// two keys are nearly every `ORDER BY` written.
pub(super) enum SortKey<'s> {
    Inline([KeyPart<'s>; 2], usize),
    Heap(Vec<KeyPart<'s>>),
}

impl<'s> SortKey<'s> {
    fn as_slice(&self) -> &[KeyPart<'s>] {
        match self {
            SortKey::Inline(parts, n) => &parts[..*n],
            SortKey::Heap(parts) => parts,
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Key comparisons made by `SortOperator`, for tests that pin how much of
    /// its input a bounded or early-stopping sort actually orders.
    pub(super) static SORT_COMPARISONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };

    /// Rows ordered by a typed path -- `int_order` or `str_order` -- or 0 when
    /// both declined the key. A test that pins the typed path's *answer* passes whether or
    /// not that path ran, so this is how a test says which one it measured
    /// (#1819).
    pub(super) static SORT_TYPED_ROWS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

pub struct SortOperator {
    input: OperatorBox,
    sort_items: Vec<(Expression, bool)>, // (expr, ascending)
    records: Vec<Record>,
    current: usize,
    executed: bool,
    /// Upper bound on the rows anything above this operator can observe, from
    /// a `LIMIT` (plus any `SKIP`) pushed down through `try_push_limit`.
    ///
    /// `None` means every row is observable and the whole input must be
    /// sorted. When it is set, only the first `k` rows in sort order can ever
    /// be read, so the rest are discarded as they arrive instead of being
    /// sorted and then thrown away (#518).
    limit_hint: Option<usize>,
    /// A soft bound from `hint_early_stop`: the consumer will probably stop
    /// after about this many rows but may not (a `Distinct` above, #593). Only
    /// a head of the rows is ordered up front; see `execute_all`.
    soft_hint: Option<usize>,
    /// `records[..sorted_upto]` are in final order. The rest are in input
    /// order until `sort_tail` runs, which happens only if a read gets there.
    sorted_upto: usize,
    /// Most bytes buffered, once PROFILE asks for it (#2078).
    peak_bytes: Option<usize>,
    /// Live memory reservation slot while `self.records` holds sorted rows (#2276).
    mem_slot: crate::query::executor::memory_budget::MemorySlot,
}

impl SortOperator {
    pub fn new(input: OperatorBox, sort_items: Vec<(Expression, bool)>) -> Self {
        Self {
            peak_bytes: None,
            mem_slot: crate::query::executor::memory_budget::MemorySlot::new("Sort"),
            input,
            sort_items,
            records: Vec::new(),
            current: 0,
            executed: false,
            limit_hint: None,
            soft_hint: None,
            sorted_upto: 0,
        }
    }

    /// The sort key for one record: each `ORDER BY` expression evaluated once
    /// (#518), each `x.prop` key through a cursor that located its column once
    /// (#557).
    ///
    /// An evaluation error is returned, not folded to `Null`. Folding made every
    /// key compare equal, so a failing key sorted by nothing and the rows came
    /// back in input order -- right count, right contents, wrong answer, no
    /// error (#987). A *missing* property is not an error: it evaluates to
    /// null, which is what `ORDER BY` over an absent value means.
    ///
    /// `known` is `(key index, value)` for a key whose value the input already
    /// read for this row -- the filter underneath a `WHERE p ... ORDER BY p`
    /// (#593) -- and is used instead of reading it again.
    fn key_of_cached<'s>(
        readers: &mut [PropertyCursor],
        sort_items: &[(Expression, bool)],
        record: &Record,
        store: &'s GraphStore,
        known: Option<(usize, PropertyValue)>,
    ) -> ExecutionResult<SortKey<'s>> {
        let n = sort_items.len();
        let mut inline = [KeyPart::Value(Value::Null), KeyPart::Value(Value::Null)];
        let mut heap = if n > 2 { Vec::with_capacity(n) } else { Vec::new() };
        let mut cursor = readers.iter_mut();
        let mut known = known;
        for (i, (expr, _)) in sort_items.iter().enumerate() {
            let value = match expr {
                // A property is always a `PropertyValue`; the cursor stays. A
                // string in a column is borrowed rather than copied.
                Expression::Property { .. } => {
                    let c = cursor.next().expect("one cursor per property key");
                    if let Some((_, v)) = known.take_if(|(k, _)| *k == i) {
                        KeyPart::Value(Value::Property(v))
                    } else {
                        match c.read_str(record, store) {
                            Some(s) => KeyPart::Str(s),
                            None => KeyPart::Value(Value::Property(c.read(record, store))),
                        }
                    }
                }
                other => KeyPart::Value(Self::evaluate_expression(other, record, store)?),
            };
            if n <= 2 {
                inline[i] = value;
            } else {
                heap.push(value);
            }
        }
        Ok(if n <= 2 {
            SortKey::Inline(inline, n)
        } else {
            SortKey::Heap(heap)
        })
    }

    /// Two key parts, in Cypher's order: `cypher_order_value` on values, and on
    /// a borrowed string the order its owned form would have.
    ///
    /// Two integers are compared here rather than through
    /// `cypher_order_value`, which for that pair is seven steps to reach
    /// `i64::cmp`: `cypher_order_rank` on each side, then
    /// `property::cypher_order`, whose own `rank` runs on each side, then
    /// `PropertyValue::cmp`, whose `rank` runs on each side again, then
    /// `a.cmp(b)`. Six rank computations, all of which answer "both are
    /// numbers", for a comparison that is one instruction. Measured on vm-1,
    /// SF1, release, mimalloc: a generic integer comparison costs 9.3-10.1 ns
    /// where a borrowed-string one costs 5.2-6.6, and removing the ranks takes
    /// `ORDER BY f.id` from 67.9 to 28.6 ns/row over 142 rows and 103.2 to
    /// 42.6 over 920 (#1819).
    ///
    /// The arm is the same answer by construction, not by test: both ranks are
    /// 7, `cypher_order`'s both 4, `PropertyValue::cmp`'s both 1, and the arm
    /// it reaches is `(Integer(a), Integer(b)) => a.cmp(b)`.
    fn cmp_part(x: &KeyPart<'_>, y: &KeyPart<'_>) -> std::cmp::Ordering {
        match (x, y) {
            (
                KeyPart::Value(Value::Property(PropertyValue::Integer(a))),
                KeyPart::Value(Value::Property(PropertyValue::Integer(b))),
            ) => a.cmp(b),
            (KeyPart::Value(a), KeyPart::Value(b)) => crate::query::executor::record::cypher_order_value(a, b),
            (KeyPart::Str(a), KeyPart::Str(b)) => a.cmp(b),
            (KeyPart::Str(a), KeyPart::Value(b)) => Self::cmp_str_value(a, b),
            (KeyPart::Value(a), KeyPart::Str(b)) => Self::cmp_str_value(b, a).reverse(),
        }
    }

    /// A borrowed string against a value: by rank first, as
    /// `cypher_order_value` does, and within the string rank as strings --
    /// which is what `PropertyValue`'s order does for two strings.
    fn cmp_str_value(s: &str, v: &Value) -> std::cmp::Ordering {
        use crate::query::executor::record::{cypher_order_rank, cypher_order_value};
        // `String::new()` does not allocate.
        let as_value = Value::Property(PropertyValue::String(String::new()));
        let (rs, rv) = (cypher_order_rank(&as_value), cypher_order_rank(v));
        if rs != rv {
            return rs.cmp(&rv);
        }
        match v {
            Value::Property(PropertyValue::String(t)) => s.cmp(t.as_str()),
            // Nothing else shares the string rank today; if something ever
            // does, compare the owned form rather than guess.
            other => cypher_order_value(&Value::Property(PropertyValue::String(s.to_string())), other),
        }
    }

    /// Compare two precomputed keys under the per-column sort directions.
    fn cmp_keys(a: &[KeyPart<'_>], b: &[KeyPart<'_>], items: &[(Expression, bool)]) -> std::cmp::Ordering {
        #[cfg(test)]
        SORT_COMPARISONS.with(|c| c.set(c.get() + 1));
        for (i, (_, ascending)) in items.iter().enumerate() {
            let (Some(x), Some(y)) = (a.get(i), b.get(i)) else {
                continue;
            };
            // Cypher's orderability, not the index's: `ORDER BY` puts a
            // string before a number and a list before both, where the `Ord`
            // backing the property index does the opposite. See
            // `graph::property::cypher_order` for why both orders exist, and
            // `record::cypher_order_value` for the entity ranks it cannot
            // express.
            let ord = Self::cmp_part(x, y);
            if ord != std::cmp::Ordering::Equal {
                return if *ascending { ord } else { ord.reverse() };
            }
        }
        std::cmp::Ordering::Equal
    }

    /// Keep only the `k` smallest rows under the sort order, discarding the
    /// rest.
    ///
    /// `select_nth_unstable_by` partitions in O(n) rather than sorting, so
    /// trimming a buffer is cheaper than sorting it and is done repeatedly as
    /// the input streams in. A full tie is broken by the row's input position,
    /// as the unbounded sort breaks it, so the rows kept are exactly the first
    /// `k` the unbounded sort would return -- whatever the batch sizes, and
    /// however often the buffer is trimmed (#2275).
    fn trim_to(keyed: &mut Vec<(SortKey<'_>, usize, Record)>, k: usize, items: &[(Expression, bool)]) {
        if k == 0 {
            keyed.clear();
            return;
        }
        if keyed.len() <= k {
            return;
        }
        keyed.select_nth_unstable_by(k - 1, |a, b| Self::cmp_ranked(a, b, items));
        keyed.truncate(k);
    }

    /// The bounded sort's total order: the key, then the input position.
    fn cmp_ranked(
        a: &(SortKey<'_>, usize, Record),
        b: &(SortKey<'_>, usize, Record),
        items: &[(Expression, bool)],
    ) -> std::cmp::Ordering {
        Self::cmp_keys(a.0.as_slice(), b.0.as_slice(), items).then(a.1.cmp(&b.1))
    }

    /// The row order for a key whose every part, in every row, is a non-null
    /// integer -- or `None`, meaning the generic comparator must do it.
    ///
    /// Why a second path at all. The unbounded sort already sorts 4-byte row
    /// indices rather than records (#750), but it compares them *through*
    /// `keys`, a vector of 120-byte `SortKey`s, at two random offsets per
    /// comparison. For an integer key the whole key is 8 bytes of that 120,
    /// and a sort does n*log2(n) of those comparisons: 1,010 over 142 rows,
    /// 9,406 over 920. Copying the integers into a 24-byte `([i64; 2], u32)`
    /// element sorts the keys *and* the permutation in one compact array, so a
    /// comparison reads one cache line instead of chasing two.
    ///
    /// Measured on vm-1, SF1, release, mimalloc, `ORDER BY f.id` over LDBC
    /// KNOWS neighbourhoods, median of 301 trials (#1819):
    ///
    /// | rows | extract + generic sort | extract + typed sort |
    /// |---:|---:|---:|
    /// | 142 | 89.3 ns/row | 22.0 ns/row |
    /// | 920 | 124.1 ns/row | 27.5 ns/row |
    ///
    /// Why it is the same order, not a nearly-equal one. `cmp_keys` walks the
    /// key parts in order, compares each with `cmp_part`, reverses a
    /// descending one, and `execute_all` breaks a full tie with the row index
    /// ascending whatever the direction. For two integers `cmp_part` *is*
    /// `i64::cmp`, which is what the comparator here applies, part by part, in
    /// the same order, with the same reversal and the same index tie-break. A
    /// key that is anything else -- a float (numbers compare across the two,
    /// so `999999 > 6.9`), a string, a boolean, a temporal, null, an absent
    /// property, or more parts than the directions describe -- returns `None`
    /// rather than guessing, which is why a *mixed* integer and float key does
    /// not take this path.
    ///
    /// `head` carries `execute_all`'s partial order: the `head` smallest rows
    /// fully ordered, the rest left in input order for `sort_tail`.
    fn int_order(
        keys: &[SortKey<'_>],
        items: &[(Expression, bool)],
        head: Option<usize>,
    ) -> Option<Vec<u32>> {
        // Two parts is what `SortKey::Inline` holds and nearly every
        // `ORDER BY` written; a third is rare enough that the generic path can
        // have it rather than this one carry a heap key.
        let n = items.len();
        if n == 0 || n > 2 {
            return None;
        }
        // A permutation is indexed by `u32`, as the generic path's is.
        if keys.len() > u32::MAX as usize {
            return None;
        }
        let mut pairs: Vec<([i64; 2], u32)> = Vec::with_capacity(keys.len());
        for (i, key) in keys.iter().enumerate() {
            let parts = key.as_slice();
            if parts.len() != n {
                return None;
            }
            let mut packed = [0i64; 2];
            for (j, part) in parts.iter().enumerate() {
                match part {
                    KeyPart::Value(Value::Property(PropertyValue::Integer(v))) => packed[j] = *v,
                    _ => return None,
                }
            }
            pairs.push((packed, i as u32));
        }

        let cmp = |a: &([i64; 2], u32), b: &([i64; 2], u32)| {
            // Counted on this path too. `SORT_COMPARISONS` is how
            // `distinct_limit_orders_only_the_head_of_the_sort` pins that a
            // soft hint orders O(n) rather than n*log2(n); leaving the typed
            // path out would have made that test read zero and pass for the
            // wrong reason.
            #[cfg(test)]
            SORT_COMPARISONS.with(|c| c.set(c.get() + 1));
            for (j, (_, ascending)) in items.iter().enumerate() {
                let ord = a.0[j].cmp(&b.0[j]);
                if ord != std::cmp::Ordering::Equal {
                    return if *ascending { ord } else { ord.reverse() };
                }
            }
            // The index tie-break is ascending whatever the key directions
            // are, exactly as `execute_all`'s `.then(a.cmp(b))` is.
            a.1.cmp(&b.1)
        };
        match head {
            Some(h) => {
                pairs.select_nth_unstable_by(h - 1, cmp);
                pairs[..h].sort_unstable_by(cmp);
                // The tail goes back to input order, which is what the generic
                // path's `order[h..].sort_unstable()` leaves it in.
                pairs[h..].sort_unstable_by_key(|p| p.1);
            }
            None => pairs.sort_unstable_by(cmp),
        }
        #[cfg(test)]
        SORT_TYPED_ROWS.with(|c| c.set(c.get() + pairs.len() as u64));
        Some(pairs.into_iter().map(|(_, i)| i).collect())
    }

    /// The row order for a key whose every part, in every row, is a non-null
    /// string -- or `None`, meaning the generic comparator must do it.
    ///
    /// The string counterpart of [`int_order`](Self::int_order), for the
    /// `ORDER BY friend.firstName, friend.lastName` that LDBC IS3 actually
    /// runs; #1819's integer path left it untouched. The generic path compares
    /// two row indices *through* `keys` at two random offsets per comparison;
    /// copying the two `&str`s into a 40-byte `([&str; 2], u32)` sorts keys and
    /// permutation together. Estimated in #1819 at 69.6 -> 43 ns/row on the
    /// extract + sort term, against 4.5x for the integer key.
    ///
    /// A string is taken from either form a key holds it in: `KeyPart::Str`,
    /// borrowed from its column, or an owned `PropertyValue::String` -- a
    /// value held only in row storage, which `read_str` does not borrow --
    /// borrowed here from `keys`, which outlives the sort. So a row whose
    /// string lives in the row store does not send the whole key back to the
    /// generic path.
    ///
    /// Why it is the same order. For two strings `cmp_part` is `str::cmp`
    /// whichever forms they are in: `Str`/`Str` compares them directly,
    /// `Str`/`Value` goes through `cmp_str_value`, whose ranks are equal and
    /// which then compares as strings, and `Value`/`Value` reaches
    /// `PropertyValue`'s string arm, which is `str::cmp`. The comparator here
    /// applies `str::cmp` part by part with the same reversal and the same
    /// ascending index tie-break as `execute_all`. Anything else in any row --
    /// null, an absent property, a number, a list, a third part -- returns
    /// `None`.
    fn str_order<'k>(
        keys: &'k [SortKey<'_>],
        items: &[(Expression, bool)],
        head: Option<usize>,
    ) -> Option<Vec<u32>> {
        let n = items.len();
        if n == 0 || n > 2 || keys.len() > u32::MAX as usize {
            return None;
        }
        let mut pairs: Vec<([&'k str; 2], u32)> = Vec::with_capacity(keys.len());
        for (i, key) in keys.iter().enumerate() {
            let parts = key.as_slice();
            if parts.len() != n {
                return None;
            }
            let mut packed: [&'k str; 2] = [""; 2];
            for (j, part) in parts.iter().enumerate() {
                packed[j] = match part {
                    KeyPart::Str(s) => s,
                    KeyPart::Value(Value::Property(PropertyValue::String(s))) => s.as_str(),
                    _ => return None,
                };
            }
            pairs.push((packed, i as u32));
        }

        let cmp = |a: &([&str; 2], u32), b: &([&str; 2], u32)| {
            // Counted for the reason `int_order` gives.
            #[cfg(test)]
            SORT_COMPARISONS.with(|c| c.set(c.get() + 1));
            for (j, (_, ascending)) in items.iter().enumerate() {
                let ord = a.0[j].cmp(b.0[j]);
                if ord != std::cmp::Ordering::Equal {
                    return if *ascending { ord } else { ord.reverse() };
                }
            }
            a.1.cmp(&b.1)
        };
        match head {
            Some(h) => {
                pairs.select_nth_unstable_by(h - 1, cmp);
                pairs[..h].sort_unstable_by(cmp);
                pairs[h..].sort_unstable_by_key(|p| p.1);
            }
            None => pairs.sort_unstable_by(cmp),
        }
        #[cfg(test)]
        SORT_TYPED_ROWS.with(|c| c.set(c.get() + pairs.len() as u64));
        Some(pairs.into_iter().map(|(_, i)| i).collect())
    }

    pub(super) fn evaluate_expression(expr: &Expression, record: &Record, store: &GraphStore) -> ExecutionResult<Value> {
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
                return read_property(record, variable, property, store, false);
                #[allow(unreachable_code)]
                Ok(Value::Null)
            }
            Expression::Literal(lit) => Ok(Value::Property(lit.clone())),
            Expression::Binary { left, op, right } => {
                if let Some(b) = borrowed_str_comparison(op, left, right, record, store) {
                    return Ok(Value::Property(PropertyValue::Boolean(b)));
                }
                let left_val = Self::evaluate_expression(left, record, store)?;
                let right_val = Self::evaluate_expression(right, record, store)?;
                eval_binary_op(op, left_val, right_val)
            }
            Expression::Unary { op, expr } => {
                let val = Self::evaluate_expression(expr, record, store)?;
                eval_unary_op(op, val)
            }
            Expression::Function { name, args, .. } => {
                let arg_vals: Vec<Value> = args.iter()
                    .map(|a| Self::evaluate_expression(a, record, store))
                    .collect::<ExecutionResult<Vec<_>>>()?;
                eval_function(name, &arg_vals, Some(store))
            }
            Expression::Case { operand, when_clauses, else_result } => {
                eval_case(operand.as_deref(), when_clauses, else_result.as_deref(), |e| Self::evaluate_expression(e, record, store))
            }
            Expression::Index { expr, index } => {
                let collection = Self::evaluate_expression(expr, record, store)?;
                let idx = Self::evaluate_expression(index, record, store)?;
                eval_index(collection, idx, store)
            }
            Expression::ListSlice { expr, start, end } => {
                let collection = Self::evaluate_expression(expr, record, store)?;
                let s = match start { Some(s) => Some(Self::evaluate_expression(s, record, store)?), None => None };
                let en = match end { Some(e) => Some(Self::evaluate_expression(e, record, store)?), None => None };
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

impl PhysicalOperator for SortOperator {
    row_operator_in_subgraph!();

    /// Every input row, held to be ordered.
    fn memory_bytes(&self) -> Option<usize> {
        self.peak_bytes
    }

    fn track_memory(&mut self) {
        self.peak_bytes.get_or_insert(0);
    }

    fn estimate_rows(&self, _store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        pass_through_estimate(children)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    /// Accept the hint, and stop it here.
    ///
    /// A sort does not change cardinality, so it is safe for it to know that
    /// only the first `n` rows will ever be read -- that is exactly a top-N.
    /// It is *not* safe to pass the hint further down: the input must still
    /// produce every row, or the sort would be ordering an arbitrary prefix.
    ///
    /// Returning `true` records that the hint was consumed rather than
    /// ignored, which is what the contract on this method means.
    fn try_push_limit(&mut self, n: usize) -> bool {
        self.limit_hint = Some(match self.limit_hint {
            Some(existing) => existing.min(n),
            None => n,
        });
        true
    }

    /// Taken as a reason to order only a head of the rows up front (see
    /// `execute_all`). Every row is still produced, in the same order.
    fn hint_early_stop(&mut self, n: usize) -> bool {
        self.soft_hint = Some(self.soft_hint.map_or(n, |s| s.min(n)));
        true
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if !self.executed {
            self.execute_all(store)?;
            if let Some(peak) = self.peak_bytes { self.peak_bytes = Some(peak.max(records_bytes(self.records.iter()))); }
        }
        if self.current >= self.sorted_upto && self.sorted_upto < self.records.len() {
            self.sort_tail(store)?;
        }

        if self.current >= self.records.len() {
            self.records = Vec::new();
            self.mem_slot.clear();
            return Ok(None);
        }

        // Moved out, not cloned: each sorted row is read once, and `reset`
        // clears them. The clone was an allocator call per row, and a copy of
        // every string the row carried (#750).
        let record = std::mem::take(&mut self.records[self.current]);
        self.current += 1;
        if self.current >= self.records.len() {
            self.records = Vec::new();
            self.mem_slot.clear();
        }
        Ok(Some(record))
    }

    // Same as the FILTER above: a write beneath a SORT refused with "requires
    // mutable store access", which is what `CREATE (n) RETURN n ORDER BY n.x`
    // hit (#866).
    //
    // The input is drained **mutably first** and replaced with the rows it
    // produced, so the ordinary `execute_all` does the sorting. Duplicating the
    // decorate-sort-undecorate path -- with its limit hint and its amortised
    // trimming -- would be a second implementation of the one thing this
    // operator does.
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if !self.executed {
            let mut rows = Vec::new();
            while let Some(r) = self.input.next_mut(store, tenant_id)? {
                rows.push(r);
            }
            self.input = Box::new(MaterializedOperator::new(rows));
            self.execute_all(store)?;
            if let Some(peak) = self.peak_bytes { self.peak_bytes = Some(peak.max(records_bytes(self.records.iter()))); }
        }
        if self.current >= self.sorted_upto && self.sorted_upto < self.records.len() {
            self.sort_tail(store)?;
        }

        if self.current >= self.records.len() {
            self.records = Vec::new();
            self.mem_slot.clear();
            return Ok(None);
        }

        // Moved out, not cloned: each sorted row is read once, and `reset`
        // clears them. The clone was an allocator call per row, and a copy of
        // every string the row carried (#750).
        let record = std::mem::take(&mut self.records[self.current]);
        self.current += 1;
        if self.current >= self.records.len() {
            self.records = Vec::new();
            self.mem_slot.clear();
        }
        Ok(Some(record))
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        if !self.executed {
            self.execute_all(store)?;
            if let Some(peak) = self.peak_bytes { self.peak_bytes = Some(peak.max(records_bytes(self.records.iter()))); }
        }

        if self.current >= self.records.len() {
            self.records = Vec::new();
            self.mem_slot.clear();
            return Ok(None);
        }

        if self.sorted_upto < self.records.len() && self.current + batch_size > self.sorted_upto {
            self.sort_tail(store)?;
        }
        let end = (self.current + batch_size).min(self.records.len());
        let batch: Vec<Record> = self.records[self.current..end].iter_mut().map(std::mem::take).collect();
        self.current = end;
        if self.current >= self.records.len() {
            self.records = Vec::new();
            self.mem_slot.clear();
        }

        Ok(Some(RecordBatch { records: batch, columns: Vec::new(), plan_hash: None }))
    }

    fn reset(&mut self) {
        self.input.reset();
        self.records.clear();
        self.mem_slot.clear();
        self.current = 0;
        self.sorted_upto = 0;
        self.executed = false;
        // `limit_hint` and `soft_hint` are deliberately kept: they are
        // properties of the plan the planner built, not state from a previous
        // execution.
    }

    fn describe(&self) -> OperatorDescription {
        let items: Vec<String> = self.sort_items.iter().map(|(e, asc)| {
            format!("{} {}", format_expression(e), if *asc { "ASC" } else { "DESC" })
        }).collect();
        OperatorDescription {
            name: "Sort".to_string(),
            details: items.join(", "),
            children: vec![self.input.describe()],
        }
    }
}

impl SortOperator {
    fn execute_all(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        // Decorate-sort-undecorate: evaluate each ORDER BY expression once per
        // row and sort the resulting keys, rather than re-evaluating both
        // sides inside the comparator on every one of the ~n·log₂(n)
        // comparisons (#518).
        let batch_size = AGGREGATE_BATCH_ROWS;
        let bound = self.limit_hint;

        // With a bound, the buffer is trimmed back to k whenever it grows
        // past a working size, so peak memory is O(k) rather than O(n). The
        // floor keeps the trimming amortised: for a small k the partition
        // would otherwise run on nearly every batch.
        let trim_at = bound.map(|k| k.saturating_mul(2).max(4096));

        // One cursor per property-valued sort key, in the order those keys
        // appear, so `key_of_cached` can walk the two together.
        let mut readers: Vec<PropertyCursor> = self
            .sort_items
            .iter()
            .filter_map(|(expr, _)| match expr {
                Expression::Property { variable, property } => {
                    Some(PropertyCursor::new(variable.as_str(), property.as_str()))
                }
                _ => None,
            })
            .collect();

        // The first property key the input reads for itself -- the filter of
        // `WHERE m.d < $x ... ORDER BY m.d` -- is taken from the input rather
        // than read a second time (#593). Rows the input did not read it for,
        // and batches it kept nothing for, are read here as before.
        let retained_key: Option<usize> = {
            let input = &mut self.input;
            self.sort_items.iter().enumerate().find_map(|(i, (expr, _))| match expr {
                Expression::Property { variable, property } => {
                    input.retain_property_reads(variable, property).then_some(i)
                }
                _ => None,
            })
        };
        let known_values = |input: &mut OperatorBox, rows: usize| -> std::vec::IntoIter<Option<PropertyValue>> {
            match (retained_key, input.take_retained_reads()) {
                (Some(_), Some(values)) if values.len() == rows => values.into_iter(),
                _ => Vec::new().into_iter(),
            }
        };

        // Without a LIMIT reaching this operator, every row is sorted. The rows
        // and their keys stay where they are and only 4-byte row indices are
        // sorted, compared through the keys; the index breaks ties, so the
        // order is stable and deterministic. Sorting (key, record) pairs moved
        // each pair at every merge step, and once the key was held inline
        // (#750) a pair was ~130 bytes: LDBC IC9 fully sorts ~467k rows (its
        // LIMIT sits above a DISTINCT), and its sort went 131 -> 200 ms.
        if bound.is_none() {
            self.mem_slot = crate::query::executor::memory_budget::MemorySlot::new("Sort");
            let track = self.mem_slot.is_active();
            let mut rows_heap = 0usize;
            let mut keys_heap = 0usize;
            let key_slot_bytes = std::mem::size_of::<SortKey<'static>>();
            let mut keys: Vec<SortKey<'_>> = Vec::new();
            let mut rows: Vec<Record> = Vec::new();
            while let Some(batch) = self.input.next_batch(store, batch_size)? {
                check_deadline()?;
                keys.reserve(batch.records.len());
                rows.reserve(batch.records.len());
                let mut known = known_values(&mut self.input, batch.records.len());
                for record in batch.records {
                    let k = retained_key.zip(known.next().flatten());
                    let sk = Self::key_of_cached(&mut readers, &self.sort_items, &record, store, k)?;
                    if track {
                        rows_heap = rows_heap.saturating_add(record.approx_heap_bytes());
                        for part in sk.as_slice() {
                            if let KeyPart::Value(v) = part {
                                keys_heap = keys_heap.saturating_add(v.approx_heap_bytes());
                            }
                        }
                    }
                    keys.push(sk);
                    rows.push(record);
                }
                if track {
                    let held = rows.capacity() * std::mem::size_of::<Record>()
                        + rows_heap
                        + keys.capacity() * key_slot_bytes
                        + keys_heap;
                    self.mem_slot.set_bytes(held)?;
                }
            }
            // Once more before ordering: the sort and the reordered copy of the
            // rows are the last allocations of this operator.
            check_deadline()?;
            if track {
                let scratch = keys.len()
                    * (std::mem::size_of::<([&str; 2], u32)>() + std::mem::size_of::<u32>());
                let held = rows.capacity() * std::mem::size_of::<Record>()
                    + rows_heap
                    + keys.capacity() * key_slot_bytes
                    + keys_heap
                    + scratch;
                self.mem_slot.set_bytes(held)?;
            }
            let sort_items = &self.sort_items;
            // With an early-stopping consumer above -- `DISTINCT ... ORDER BY ...
            // LIMIT k`, whose limit cannot pass the Distinct (#522) -- order only
            // a head: the `head` smallest rows, in exactly the (key, index) order
            // the full sort gives, found by an O(n) partition. The rest stay in
            // input order, and `sort_tail` orders them only if a read gets that
            // far (#593). LDBC IC9 at SF1 sorted 467,427 rows to return 20.
            let head = self
                .soft_hint
                .map(|k| k.saturating_mul(4).max(1024))
                .filter(|&h| h < keys.len());
            // An all-integer key orders as `i64`s in a compact vector, and an
            // all-string key as `&str`s, which is the same order by
            // construction at a fraction of the cost; anything else falls
            // through to the generic comparator below.
            let typed = Self::int_order(&keys, sort_items, head)
                .or_else(|| Self::str_order(&keys, sort_items, head));
            let order = match typed {
                Some(order) => order,
                None => {
                    let cmp = |a: &u32, b: &u32| {
                        Self::cmp_keys(
                            keys[*a as usize].as_slice(),
                            keys[*b as usize].as_slice(),
                            sort_items,
                        )
                        .then(a.cmp(b))
                    };
                    let mut order: Vec<u32> = (0..keys.len() as u32).collect();
                    if let Some(h) = head {
                        order.select_nth_unstable_by(h - 1, cmp);
                        order[..h].sort_unstable_by(cmp);
                        order[h..].sort_unstable();
                    } else {
                        order.sort_unstable_by(cmp);
                    }
                    order
                }
            };
            // Drop `keys` before allocating `self.records` so the two buffers never overlap.
            drop(keys);
            self.records = order.iter().map(|&i| std::mem::take(&mut rows[i as usize])).collect();
            drop(rows);
            drop(order);
            if track {
                self.mem_slot.set_bytes(
                    self.records.capacity() * std::mem::size_of::<Record>() + rows_heap,
                )?;
            }
            self.sorted_upto = head.unwrap_or(self.records.len());
            self.executed = true;
            return Ok(());
        }

        // Rows are fed into the top-k as they arrive, and the input is asked
        // for batches no larger than the working size. Pulling 65,536 rows at
        // a time held that many *projected* rows -- in the input's batch and
        // again in the buffer -- before the first trim: a top-10 over 100,000
        // rows peaked at 60% of sorting all of them (#2275). Now the buffer
        // holds at most `trim_at` rows and a batch at most as many again.
        let (Some(k), Some(trim_at)) = (bound, trim_at) else {
            unreachable!("the unbounded sort returned above")
        };
        self.mem_slot = crate::query::executor::memory_budget::MemorySlot::new("Sort");
        let track = self.mem_slot.is_active();
        let entry_slot_bytes = std::mem::size_of::<(SortKey<'static>, usize, Record)>();
        let pull = trim_at.min(batch_size);
        let mut keyed: Vec<(SortKey<'_>, usize, Record)> = Vec::new();
        let mut seq = 0usize;
        while let Some(batch) = self.input.next_batch(store, pull)? {
            check_deadline()?;
            let mut known = known_values(&mut self.input, batch.records.len());
            for record in batch.records {
                let r = retained_key.zip(known.next().flatten());
                let key = Self::key_of_cached(&mut readers, &self.sort_items, &record, store, r)?;
                keyed.push((key, seq, record));
                seq += 1;
                // Per row, not per batch, so an input that ignores the batch
                // size still cannot grow the buffer past the working size.
                if keyed.len() >= trim_at {
                    Self::trim_to(&mut keyed, k, &self.sort_items);
                }
            }
            if track {
                let heap: usize = keyed.iter().map(|(_, _, r)| r.approx_heap_bytes()).sum();
                self.mem_slot
                    .set_bytes(keyed.capacity() * entry_slot_bytes + heap)?;
            }
        }
        Self::trim_to(&mut keyed, k, &self.sort_items);

        let sort_items = &self.sort_items;
        // A total order (key, then input position), so unstable is exact.
        keyed.sort_unstable_by(|a, b| Self::cmp_ranked(a, b, sort_items));

        self.records = keyed.into_iter().map(|(_, _, record)| record).collect();
        if track {
            let heap: usize = self.records.iter().map(Record::approx_heap_bytes).sum();
            self.mem_slot
                .set_bytes(self.records.capacity() * std::mem::size_of::<Record>() + heap)?;
        }
        self.sorted_upto = self.records.len();
        self.executed = true;
        Ok(())
    }

    /// One cursor per property-valued sort key, in key order.
    fn cursors(sort_items: &[(Expression, bool)]) -> Vec<PropertyCursor> {
        sort_items
            .iter()
            .filter_map(|(expr, _)| match expr {
                Expression::Property { variable, property } => {
                    Some(PropertyCursor::new(variable.as_str(), property.as_str()))
                }
                _ => None,
            })
            .collect()
    }

    /// Order the rows past `sorted_upto`, which an early-stopping sort left in
    /// input order because nothing was expected to read them.
    ///
    /// The tail is in ascending input order, so a stable sort by key alone
    /// breaks ties by input index -- the same total order the full sort uses.
    /// The output is therefore row for row what it would have been had every
    /// row been sorted up front.
    fn sort_tail(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let start = self.sorted_upto;
        let mut readers = Self::cursors(&self.sort_items);
        let mut keyed: Vec<(SortKey<'_>, Record)> = Vec::with_capacity(self.records.len() - start);
        for slot in self.records[start..].iter_mut() {
            let record = std::mem::take(slot);
            let key = Self::key_of_cached(&mut readers, &self.sort_items, &record, store, None)?;
            keyed.push((key, record));
        }
        let sort_items = &self.sort_items;
        keyed.sort_by(|a, b| Self::cmp_keys(a.0.as_slice(), b.0.as_slice(), sort_items));
        for (slot, (_, record)) in self.records[start..].iter_mut().zip(keyed) {
            *slot = record;
        }
        self.sorted_upto = self.records.len();
        Ok(())
    }
}

/// `RETURN DISTINCT` — deduplicate whole result rows.
///
/// Sits above the projection, so it sees exactly the columns the user asked for and
/// deduplicates on the tuple of those values. Deduplicating anywhere lower would be wrong:
/// two rows that differ only in a column that is not projected are the *same* row as far
/// as `DISTINCT` is concerned.
///
/// Streaming rather than materializing: a row is emitted the first time its key is seen
/// and dropped thereafter, so `DISTINCT ... LIMIT k` stops as soon as `k` distinct rows
/// exist instead of building the whole result first.
///
/// Null is a value here. openCypher deduplicates `NULL` against `NULL` even though
/// `NULL = NULL` is unknown in a predicate — `DISTINCT` uses equivalence, not equality —
/// and [`Value`]'s `Eq`/`Hash` already implement that, along with comparing nodes and
/// edges by identity so a materialized `Node` and a lazy `NodeRef` for the same node
/// deduplicate against each other.
pub struct DistinctOperator {
    input: OperatorBox,
    seen: HashSet<Vec<(std::sync::Arc<str>, Value)>>,
    seen_heap: usize,
    mem_slot: crate::query::executor::memory_budget::MemorySlot,
}

impl DistinctOperator {
    /// Wrap `input`, emitting each distinct row once.
    pub fn new(input: OperatorBox) -> Self {
        Self {
            input,
            seen: HashSet::new(),
            seen_heap: 0,
            mem_slot: crate::query::executor::memory_budget::MemorySlot::new("Distinct"),
        }
    }

    /// The deduplication key: every binding, ordered by column name so that two records
    /// that bound the same columns in a different order still collide.
    fn key(record: &Record) -> Vec<(std::sync::Arc<str>, Value)> {
        record.dedup_key()
    }
}

impl PhysicalOperator for DistinctOperator {
    row_operator_in_subgraph!();

    fn estimate_rows(&self, _store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        pass_through_estimate(children)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.seen.is_empty() {
            self.mem_slot = crate::query::executor::memory_budget::MemorySlot::new("Distinct");
        }
        let track = self.mem_slot.is_active();
        while let Some(record) = self.input.next(store)? {
            let key = Self::key(&record);
            let key_bytes = if track {
                key.capacity() * std::mem::size_of::<(std::sync::Arc<str>, Value)>()
                    + key.iter().map(|(k, v)| k.len() + v.approx_heap_bytes()).sum::<usize>()
            } else {
                0
            };
            if self.seen.insert(key) {
                if track {
                    self.seen_heap = self.seen_heap.saturating_add(key_bytes);
                    if (self.seen.len() & 511) == 0 {
                        let table = self.seen.capacity()
                            * std::mem::size_of::<Vec<(std::sync::Arc<str>, Value)>>();
                        self.mem_slot.set_bytes(table + self.seen_heap)?;
                    }
                }
                return Ok(Some(record));
            }
        }
        Ok(None)
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        while let Some(record) = self.input.next_mut(store, tenant_id)? {
            if self.seen.insert(Self::key(&record)) {
                return Ok(Some(record));
            }
        }
        Ok(None)
    }

    /// A limit above cannot become a limit below: `Distinct` may drop any
    /// number of duplicates, so `n` rows in is not `n` rows out, and refusing
    /// is what keeps #522's semantics. It does make early stopping likely, and
    /// says so to the operator below. That lets the sort under `DISTINCT ...
    /// ORDER BY ... LIMIT k` order a head of its rows instead of all of them
    /// (#593).
    fn try_push_limit(&mut self, n: usize) -> bool {
        self.input.hint_early_stop(n);
        false
    }

    fn hint_early_stop(&mut self, n: usize) -> bool {
        self.input.hint_early_stop(n)
    }

    fn reset(&mut self) {
        self.seen.clear();
        self.seen_heap = 0;
        self.mem_slot.clear();
        self.input.reset();
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "Distinct".to_string(),
            details: String::new(),
            children: vec![self.input.describe()],
        }
    }
}

/// Emits a single empty record. Used for standalone RETURN queries (CY-30).
pub struct SingleRowOperator {
    emitted: bool,
}

impl SingleRowOperator {
    pub fn new() -> Self { Self { emitted: false } }
}

impl PhysicalOperator for SingleRowOperator {
    row_operator_in_subgraph!();

    fn estimate_rows(&self, _store: &GraphStore, _children: &[Option<f64>]) -> Option<f64> {
        Some(1.0)
    }

    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.emitted {
            Ok(None)
        } else {
            self.emitted = true;
            Ok(Some(Record::new()))
        }
    }

    fn reset(&mut self) { self.emitted = false; }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription { name: "SingleRow".to_string(), details: String::new(), children: Vec::new() }
    }
}

/// Emits a fixed, already-computed set of records.
///
/// Used as the source when a `CALL {}` subquery has been executed and its
/// results become the input stream for the enclosing query.
pub struct MaterializedOperator {
    records: Vec<Record>,
    idx: usize,
}

impl MaterializedOperator {
    /// Create an operator that replays `records` in order.
    pub fn new(records: Vec<Record>) -> Self {
        Self { records, idx: 0 }
    }
}

impl PhysicalOperator for MaterializedOperator {
    row_operator_in_subgraph!();

    fn is_materialized(&self) -> bool {
        true
    }

    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.idx >= self.records.len() {
            Ok(None)
        } else {
            let r = self.records[self.idx].clone();
            self.idx += 1;
            Ok(Some(r))
        }
    }

    fn reset(&mut self) { self.idx = 0; }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "Materialized".to_string(),
            details: format!("{} rows", self.records.len()),
            children: Vec::new(),
        }
    }
}

/// Skip operator: SKIP n
pub struct SkipOperator {
    input: OperatorBox,
    skip: usize,
    skipped: usize,
}

impl SkipOperator {
    pub fn new(input: OperatorBox, skip: usize) -> Self {
        Self { input, skip, skipped: 0 }
    }
}

impl PhysicalOperator for SkipOperator {
    row_operator_in_subgraph!();

    fn estimate_rows(&self, _store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        Some((children.first().copied().flatten()? - self.skip as f64).max(0.0))
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    /// Widen the hint by this operator's own skip before passing it on.
    ///
    /// If something above needs `n` rows and this operator discards the first
    /// `k`, the subtree has to produce `n + k`. Forwarding `n` unchanged would
    /// make a bounded sort below keep too few rows and silently lose the tail
    /// of the page (#518).
    ///
    /// Before this, `SkipOperator` used the default and blocked the hint
    /// entirely, so nothing below a SKIP ever terminated early.
    fn try_push_limit(&mut self, n: usize) -> bool {
        self.input.try_push_limit(n.saturating_add(self.skip))
    }

    fn hint_early_stop(&mut self, n: usize) -> bool {
        self.input.hint_early_stop(n.saturating_add(self.skip))
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        while self.skipped < self.skip {
            if self.input.next(store)?.is_some() {
                self.skipped += 1;
            } else {
                return Ok(None);
            }
        }
        self.input.next(store)
    }

    // See `LimitOperator::next_mut`: skipping a row still has to *produce* it,
    // and producing it may be a write (#649).
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        while self.skipped < self.skip {
            if self.input.next_mut(store, tenant_id)?.is_some() {
                self.skipped += 1;
            } else {
                return Ok(None);
            }
        }
        self.input.next_mut(store, tenant_id)
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        // Return the *remainder* of the batch the skip lands in.
        //
        // The previous version consumed a whole batch to count off `skip`
        // records and then discarded it, rows past the boundary included,
        // before asking the input for another batch it had already exhausted.
        // `execute_plan` pulls 1024 rows at a time, so any result of 1024 rows
        // or fewer arrives in one batch and `SKIP n` returned nothing at all
        // (#523).
        //
        // `SKIP … LIMIT` hid it: `LimitOperator` requests exactly as many rows
        // as remain under its limit, so with `SKIP 2 LIMIT 2` the skip
        // consumed a 2-row batch and the next request returned the right two.
        // The boundary aligning with the batch size is not a partial fix.
        loop {
            let Some(batch) = self.input.next_batch(store, batch_size)? else {
                return Ok(None);
            };

            let available = batch.records.len();
            if self.skipped + available <= self.skip {
                // The whole batch falls inside the skip.
                self.skipped += available;
                continue;
            }

            let drop = self.skip - self.skipped;
            self.skipped += drop;
            let records: Vec<Record> = batch.records.into_iter().skip(drop).collect();
            if records.is_empty() {
                continue;
            }
            return Ok(Some(RecordBatch { records, columns: batch.columns, plan_hash: None }));
        }
    }

    fn reset(&mut self) {
        self.input.reset();
        self.skipped = 0;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "Skip".to_string(),
            details: format!("{}", self.skip),
            children: vec![self.input.describe()],
        }
    }
}

/// UNWIND operator - expands a list expression into individual rows
pub struct UnwindOperator {
    input: OperatorBox,
    expression: Expression,
    variable: String,
    buffer: Vec<Record>,
    buffer_idx: usize,
}

impl UnwindOperator {
    pub fn new(input: OperatorBox, expression: Expression, variable: String) -> Self {
        Self { input, expression, variable, buffer: Vec::new(), buffer_idx: 0 }
    }
}

impl PhysicalOperator for UnwindOperator {
    fn live_read(&self) -> Option<LiveRead<'_>> {
        Some(LiveRead::Rows)
    }

    row_operator_in_subgraph!();

    // A write beneath this operator refused with "requires mutable store
    // access", because the default `next_mut` delegates to `next` and `next`
    // reads its input read-only. Shared body rather than a second, mutable copy
    // of this operator's own logic -- see `drain_input_for_write` (#870).
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        drain_input_for_write(&mut self.input, store, tenant_id)?;
        self.next(store)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        loop {
            if self.buffer_idx < self.buffer.len() {
                let record = self.buffer[self.buffer_idx].clone();
                self.buffer_idx += 1;
                return Ok(Some(record));
            }

            let record = match self.input.next(store)? {
                Some(r) => r,
                None => return Ok(None),
            };

            let list_val = eval_expression(&self.expression, &record, store)?;

            // A `Value::List` is what a collection literal containing
            // expressions evaluates to (#654). Without this arm `UNWIND
            // [date({...})] AS d` iterated nothing and returned no rows --
            // success, with the loop body never running.
            if let Value::List(values) = list_val {
                self.buffer.clear();
                self.buffer_idx = 0;
                for value in values {
                    let mut new_record = record.clone();
                    new_record.bind(self.variable.clone(), value);
                    self.buffer.push(new_record);
                }
                continue;
            }
            let items = match list_val {
                Value::Property(PropertyValue::Array(arr)) => arr,
                Value::Property(PropertyValue::Vector(vec)) => {
                    vec.into_iter().map(|f| PropertyValue::Float(f as f64)).collect()
                }
                _ => vec![],
            };

            self.buffer.clear();
            self.buffer_idx = 0;
            for item in items {
                let mut new_record = record.clone();
                new_record.bind(self.variable.clone(), Value::Property(item));
                self.buffer.push(new_record);
            }
        }
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        let mut records = Vec::new();
        for _ in 0..batch_size {
            match self.next(store)? {
                Some(r) => records.push(r),
                None => break,
            }
        }
        if records.is_empty() { Ok(None) } else { Ok(Some(RecordBatch { records, columns: vec![self.variable.clone()], plan_hash: None })) }
    }

    fn reset(&mut self) {
        self.input.reset();
        self.buffer.clear();
        self.buffer_idx = 0;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "Unwind".to_string(),
            details: format!("{} AS {}", format_expression(&self.expression), self.variable),
            children: vec![self.input.describe()],
        }
    }
}

/// WITH projection barrier operator.
///
/// Materializes all input records, evaluates WITH items (expressions +
/// aggregations), applies DISTINCT / ORDER BY / SKIP / LIMIT, and projects
/// only the named WITH columns — forming a "barrier" that hides upstream
/// variables from downstream operators.
pub struct WithBarrierOperator {
    input: OperatorBox,
    items: Vec<(Expression, String)>, // (expr, alias)
    aggregates: Vec<AggregateFunction>,
    group_by: Vec<(Expression, String)>,
    has_aggregation: bool,
    distinct: bool,
    where_predicate: Option<Expression>,
    sort_items: Vec<(Expression, bool)>, // (expr, ascending)
    skip: Option<usize>,
    limit: Option<usize>,
    results: std::vec::IntoIter<Record>,
    executed: bool,
}

impl WithBarrierOperator {
    pub fn new(
        input: OperatorBox,
        items: Vec<(Expression, String)>,
        aggregates: Vec<AggregateFunction>,
        group_by: Vec<(Expression, String)>,
        has_aggregation: bool,
        distinct: bool,
        where_predicate: Option<Expression>,
        sort_items: Vec<(Expression, bool)>,
        skip: Option<usize>,
        limit: Option<usize>,
    ) -> Self {
        Self {
            input,
            items,
            aggregates,
            group_by,
            has_aggregation,
            distinct,
            where_predicate,
            sort_items,
            skip,
            limit,
            results: Vec::new().into_iter(),
            executed: false,
        }
    }

    /// Bindings the ORDER BY or WHERE names that the projection did not carry.
    ///
    /// `WITH a, a.num2 % 3 AS mod ORDER BY sum` sorts by `sum`, projected by
    /// an *earlier* WITH and not by this one. Cypher allows that: after a
    /// WITH, both ORDER BY and WHERE see the projected aliases **and** the
    /// scope in front of them. Evaluating against the projected rows alone
    /// made `sum` null on every row, so the order was whatever the input order
    /// happened to be and the LIMIT then kept the wrong three (#970).
    ///
    /// The WHERE has the identical shape:
    /// `WITH a.name2 AS name WHERE name = 'B' OR a.name2 = 'C'` filters on
    /// both, and `a` is gone by then, so the second disjunct was always false
    /// and the row it should have kept was dropped.
    ///
    /// Copied under a private prefix rather than bound plainly, so a carried
    /// name cannot collide with something the projection produced or leak into
    /// the rows the next clause sees.
    const CARRY: &'static str = "__orderby_carry_";

    fn carry_sort_scope(&self, from: &Record, into: &mut Record) {
        if self.sort_items.is_empty() && self.where_predicate.is_none() {
            return;
        }
        for expr in self
            .sort_items
            .iter()
            .map(|(e, _)| e)
            .chain(self.where_predicate.iter())
        {
            let mut names = HashSet::new();
            collect_expression_names(expr, &mut names);
            for name in names {
                if into.get(&name).is_none() {
                    if let Some(v) = from.get(&name) {
                        into.bind(format!("{}{}", Self::CARRY, name), v.clone());
                    }
                }
            }
        }
    }


    /// Evaluate an ORDER BY or WHERE expression against a projected row,
    /// widened with the pre-projection bindings `carry_sort_scope` copied in.
    ///
    /// Widened **always**, not only when the projected row yields null. A
    /// predicate over a name the projection dropped does not have to evaluate
    /// to null to be wrong: `name = 'B' OR a.name2 = 'C'` with `a` gone gives
    /// a perfectly ordinary `false`, and a fallback keyed on null never fires.
    ///
    /// The projected alias still wins, because `carry_sort_scope` only copies
    /// a name the projection did not already bind.
    ///
    /// An evaluation error is returned, as in `SortOperator::key_of_cached`:
    /// folded to `Null`, a failing key sorted by nothing and a failing WHERE
    /// dropped every row, both silently (#987).
    fn eval_sort_key(expr: &Expression, record: &Record, store: &GraphStore) -> ExecutionResult<Value> {
        let mut names = HashSet::new();
        collect_expression_names(expr, &mut names);
        let mut widened: Option<Record> = None;
        for name in names {
            if let Some(v) = record.get(&format!("{}{}", Self::CARRY, name)) {
                let v = v.clone();
                widened.get_or_insert_with(|| record.clone()).bind(name, v);
            }
        }
        let target = widened.as_ref().unwrap_or(record);
        Self::evaluate_expression(expr, target, store)
    }

    pub(super) fn evaluate_expression(expr: &Expression, record: &Record, store: &GraphStore) -> ExecutionResult<Value> {
        match expr {
            // Delegates rather than adding a sixth copy of this logic; the
            // standalone evaluator is the one implementation (#654).
            Expression::ListExpr(_) | Expression::MapExpr(_) => {
                eval_expression(expr, record, store)
            }
            Expression::Variable(var) => {
                Ok(record.get(var).cloned().unwrap_or(Value::Null))
            }
            Expression::Property { variable, property } => {
                read_property(record, variable, property, store, true)
            }
            Expression::Literal(lit) => Ok(Value::Property(lit.clone())),
            Expression::Binary { left, op, right } => {
                if let Some(b) = borrowed_str_comparison(op, left, right, record, store) {
                    return Ok(Value::Property(PropertyValue::Boolean(b)));
                }
                let left_val = Self::evaluate_expression(left, record, store)?;
                let right_val = Self::evaluate_expression(right, record, store)?;
                eval_binary_op(op, left_val, right_val)
            }
            Expression::Unary { op, expr } => {
                let val = Self::evaluate_expression(expr, record, store)?;
                eval_unary_op(op, val)
            }
            Expression::Function { name, args, .. } => {
                let arg_vals: Vec<Value> = args.iter()
                    .map(|a| Self::evaluate_expression(a, record, store))
                    .collect::<ExecutionResult<Vec<_>>>()?;
                eval_function(name, &arg_vals, Some(store))
            }
            Expression::Case { operand, when_clauses, else_result } => {
                eval_case(operand.as_deref(), when_clauses, else_result.as_deref(), |e| Self::evaluate_expression(e, record, store))
            }
            Expression::Index { expr, index } => {
                let collection = Self::evaluate_expression(expr, record, store)?;
                let idx = Self::evaluate_expression(index, record, store)?;
                eval_index(collection, idx, store)
            }
            Expression::ListSlice { expr, start, end } => {
                let collection = Self::evaluate_expression(expr, record, store)?;
                let s = match start { Some(s) => Some(Self::evaluate_expression(s, record, store)?), None => None };
                let en = match end { Some(e) => Some(Self::evaluate_expression(e, record, store)?), None => None };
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

    fn execute_all(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let mut with_slot = crate::query::executor::memory_budget::MemorySlot::new("WithBarrier");
        let track = with_slot.is_active();
        let mut output_records = if self.has_aggregation {
            // Aggregation path: group by non-aggregate items
            let mut groups: HashMap<Vec<Value>, Vec<AggregatorState>> = HashMap::new();
            let mut agg_heap = 0usize;

            while let Some(batch) = self.input.next_batch(store, AGGREGATE_BATCH_ROWS)? {
                check_deadline()?;
                for record in batch.records {
                    let mut key = Vec::new();
                    for (expr, _) in &self.group_by {
                        key.push(Self::evaluate_expression(expr, &record, store)?);
                    }

                    let states = groups.entry(key).or_insert_with(|| {
                        self.aggregates.iter().map(|agg| AggregatorState::new(&agg.func, agg.distinct)).collect()
                    });

                    for (i, agg) in self.aggregates.iter().enumerate() {
                        // The percentile argument, which this loop did not
                        // read. `percentileCont(x, 0.9)` inside a WITH
                        // therefore used the state's initial 0.5 and returned
                        // the **median**, whatever was asked for -- #871 in
                        // the one aggregation path that fix did not reach.
                        // AggregateOperator has four such loops and all four
                        // call this.
                        if let Some(p) = &agg.percentile {
                            states[i]
                                .set_percentile(&Self::evaluate_expression(p, &record, store)?)?;
                        }
                        let val = Self::evaluate_expression(&agg.expr, &record, store)?;
                        if track {
                            agg_heap = agg_heap.saturating_add(states[i].update_charged(&val, 1));
                        } else {
                            states[i].update(&val);
                        }
                    }
                }
                if track {
                    let table = groups.capacity() * 96;
                    with_slot.set_bytes(table + agg_heap)?;
                }
            }
            // No grouping keys means one group -- the whole input -- even when
            // the input is empty: `WITH count(*) AS c` over nothing is one row
            // with c = 0, as it is for RETURN. The group was only ever created
            // from a row, so over no rows WITH answered no row at all
            // (TCK With6 [5], WithOrderBy4 [16]).
            if groups.is_empty() && self.group_by.is_empty() {
                groups.insert(
                    Vec::new(),
                    self.aggregates.iter().map(|agg| AggregatorState::new(&agg.func, agg.distinct)).collect(),
                );
            }

            let mut records = Vec::new();
            for (key, states) in groups {
                let mut record = Record::new();
                for (i, (_, alias)) in self.group_by.iter().enumerate() {
                    record.bind(alias.clone(), key[i].clone());
                }
                for (i, agg) in self.aggregates.iter().enumerate() {
                    record.bind(agg.alias.clone(), states[i].result());
                }
                records.push(record);
            }

            // Post-projection: evaluate items (which may contain rewritten aggregate
            // references like Variable("__agg_0")) against the intermediate records
            let mut projected = Vec::with_capacity(records.len());
            for intermediate in records {
                let mut new_record = Record::new();
                for (expr, alias) in &self.items {
                    let value = Self::evaluate_expression(expr, &intermediate, store)?;
                    new_record.bind(alias.clone(), value);
                }
                self.carry_sort_scope(&intermediate, &mut new_record);
                projected.push(new_record);
            }
            projected
        } else {
            // Non-aggregation path: project each row.
            //
            // Early-termination: when the WITH clause is just `WITH ... LIMIT N` with no
            // ORDER BY, no WHERE, and no DISTINCT, we can stop pulling from upstream once
            // we have (skip + limit) records. This turns a full scan into a bounded one
            // for patterns like `MATCH (m:MeSHTerm) WITH m LIMIT 500 MATCH ...`.
            let can_stream_limit = self.limit.is_some()
                && self.sort_items.is_empty()
                && self.where_predicate.is_none()
                && !self.distinct;
            let cap = if can_stream_limit {
                Some(self.skip.unwrap_or(0) + self.limit.unwrap())
            } else {
                None
            };

            let mut records = Vec::new();
            let mut rows_heap = 0usize;
            'outer: while let Some(batch) = self.input.next_batch(store, AGGREGATE_BATCH_ROWS)? {
                check_deadline()?;
                for record in batch.records {
                    let mut new_record = Record::new();
                    for (expr, alias) in &self.items {
                        let value = Self::evaluate_expression(expr, &record, store)?;
                        new_record.bind(alias.clone(), value);
                    }
                    self.carry_sort_scope(&record, &mut new_record);
                    if track {
                        rows_heap = rows_heap.saturating_add(new_record.approx_heap_bytes());
                    }
                    records.push(new_record);
                    if let Some(c) = cap {
                        if records.len() >= c {
                            break 'outer;
                        }
                    }
                }
                if track {
                    with_slot
                        .set_bytes(records.capacity() * std::mem::size_of::<Record>() + rows_heap)?;
                }
            }
            records
        };

        // Apply WHERE filter (if present in WITH ... WHERE ...)
        if let Some(ref predicate) = self.where_predicate {
            // Through the same widening as the sort: a WITH's WHERE sees the
            // projected aliases *and* the scope in front of them. Evaluated
            // before filtering so an error can stop the query.
            let keep = output_records
                .iter()
                .map(|record| {
                    Self::eval_sort_key(predicate, record, store)
                        .map(|v| matches!(v, Value::Property(PropertyValue::Boolean(true))))
                })
                .collect::<ExecutionResult<Vec<bool>>>()?;
            let mut keep = keep.into_iter();
            output_records.retain(|_| keep.next().unwrap_or(false));
        }

        // Apply DISTINCT
        if self.distinct {
            let mut seen: HashSet<Vec<Value>> = HashSet::new();
            output_records.retain(|record| {
                let vals: Vec<Value> =
                    record.dedup_key().into_iter().map(|(_, v)| v).collect();
                seen.insert(vals)
            });
        }

        // Apply ORDER BY
        if !self.sort_items.is_empty() {
            let sort_items = &self.sort_items;
            // Keys first, once per row: a sort comparator cannot return an
            // error, and it evaluated every key ~2·log₂(n) times besides (#518).
            let keys = output_records
                .iter()
                .map(|r| {
                    sort_items
                        .iter()
                        .map(|(expr, _)| Self::eval_sort_key(expr, r, store))
                        .collect::<ExecutionResult<Vec<Value>>>()
                })
                .collect::<ExecutionResult<Vec<Vec<Value>>>>()?;
            let mut keyed: Vec<(Vec<Value>, Record)> =
                keys.into_iter().zip(output_records.drain(..)).collect();
            keyed.sort_by(|(ka, _), (kb, _)| {
                for (i, (_, ascending)) in sort_items.iter().enumerate() {
                    // The projected name wins; the carried pre-projection
                    // binding answers for anything the projection dropped.
                    let (val_a, val_b) = (&ka[i], &kb[i]);
                    // Cypher's orderability, not the property index's — see
                    // `graph::property::cypher_order`. A WITH ... ORDER BY
                    // sorts here rather than in `SortOperator`, so wiring only
                    // that one left every `WITH` sort on the old order — the
                    // same trap for the entity ranks (#917), which is why both
                    // sites now call the `Value`-level comparison.
                    let ord = crate::query::executor::record::cypher_order_value(val_a, val_b);
                    if ord != std::cmp::Ordering::Equal {
                        return if *ascending { ord } else { ord.reverse() };
                    }
                }
                std::cmp::Ordering::Equal
            });
            output_records = keyed.into_iter().map(|(_, r)| r).collect();
        }

        // The carried pre-projection bindings are the sort's business only.
        // Left in place they would appear as columns and, worse, re-enter
        // scope for the next clause under a name it never projected.
        if !self.sort_items.is_empty() || self.where_predicate.is_some() {
            for record in output_records.iter_mut() {
                record.retain_bindings(|k| !k.starts_with(Self::CARRY));
            }
        }

        // Apply SKIP
        if let Some(skip) = self.skip {
            if skip < output_records.len() {
                output_records = output_records.split_off(skip);
            } else {
                output_records.clear();
            }
        }

        // Apply LIMIT
        if let Some(limit) = self.limit {
            output_records.truncate(limit);
        }

        self.results = output_records.into_iter();
        self.executed = true;
        Ok(())
    }
}

impl PhysicalOperator for WithBarrierOperator {
    fn live_read(&self) -> Option<LiveRead<'_>> {
        Some(LiveRead::Drained)
    }

    row_operator_in_subgraph!();

    fn estimate_rows(&self, _store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        pass_through_estimate(children)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    /// Pull the input **mutably** before materialising.
    ///
    /// A barrier reads its whole input before emitting anything. Doing that
    /// read-only meant a write below a `WITH` silently did not happen:
    /// `MATCH (n) SET n.x = 1 WITH n RETURN n.x` returned the *old* value, the
    /// query succeeded, and the store was unchanged. That is the real reason
    /// the grammar only ever allowed writes after the last projection — not
    /// syntax, but that mutability never reached below a barrier.
    ///
    /// The input is drained into a `MaterializedOperator` rather than
    /// threading `&mut GraphStore` through `execute_all` and its grouping
    /// helpers, which are the most intricate code in this file. A barrier
    /// materialises its whole input anyway, so nothing is buffered that would
    /// not have been.
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if !self.executed {
            let mut rows = Vec::new();
            while let Some(batch) = self.input.next_batch_mut(store, tenant_id, AGGREGATE_BATCH_ROWS)? {
                check_deadline()?;
                rows.extend(batch.records);
            }
            self.input = Box::new(MaterializedOperator::new(rows));
            self.execute_all(store)?;
        }
        Ok(self.results.next())
    }
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if !self.executed {
            self.execute_all(store)?;
        }
        Ok(self.results.next())
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        if !self.executed {
            self.execute_all(store)?;
        }

        let mut batch = Vec::with_capacity(batch_size);
        for _ in 0..batch_size {
            if let Some(record) = self.results.next() {
                batch.push(record);
            } else {
                break;
            }
        }

        if batch.is_empty() {
            Ok(None)
        } else {
            Ok(Some(RecordBatch { records: batch, columns: Vec::new(), plan_hash: None }))
        }
    }

    fn reset(&mut self) {
        self.input.reset();
        self.executed = false;
        self.results = Vec::new().into_iter();
    }

    fn describe(&self) -> OperatorDescription {
        let item_strs: Vec<String> = self.items.iter().map(|(e, a)| {
            format!("{} AS {}", format_expression(e), a)
        }).collect();
        let mut details = format!("items=[{}]", item_strs.join(", "));
        if self.distinct { details.push_str(", DISTINCT"); }
        if !self.sort_items.is_empty() { details.push_str(", ORDER BY"); }
        if self.skip.is_some() { details.push_str(&format!(", SKIP {}", self.skip.unwrap())); }
        if self.limit.is_some() { details.push_str(&format!(", LIMIT {}", self.limit.unwrap())); }
        OperatorDescription {
            name: "WithBarrier".to_string(),
            details,
            children: vec![self.input.describe()],
        }
    }
}

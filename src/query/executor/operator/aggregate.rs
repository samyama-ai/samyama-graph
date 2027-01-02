//! Aggregation: `AggregateOperator` and `AdjacencyCountAggregateOperator`.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// Aggregation type
#[derive(Debug, Clone, PartialEq)]
pub enum AggregateType {
    Count,
    Sum,
    Avg,
    Min,
    Max,
    Collect,
    PercentileCont,
    PercentileDisc,
    StDev,
    StDevP,
    /// `approx.countDistinct(x)` -- HyperLogLog (NDS-10).
    ApproxCountDistinct,
    /// `approx.percentile(x, q)` -- t-digest (NDS-10).
    ApproxPercentile,
}

/// Aggregation function definition
#[derive(Debug, Clone)]
pub struct AggregateFunction {
    pub func: AggregateType,
    pub expr: Expression,
    pub alias: String,
    pub distinct: bool,
    /// The percentile argument of `percentileCont` / `percentileDisc`.
    ///
    /// The struct held one expression, so the **second** argument was dropped
    /// at extraction and the aggregator's `pct` stayed at its initial `0.5`:
    /// every percentile call returned the median, whatever was asked for
    /// (#871).
    pub percentile: Option<Expression>,
}

/// Internal state for an aggregator
#[derive(Debug, Clone)]
pub(super) enum AggregatorState {
    Count(i64),
    /// CountDistinct uses a hybrid set: a `HashSet<u64>` fast path for
    /// Node/Edge IDs (the common `count(DISTINCT node_var)` case where each
    /// insert is a single u64), promoting to `BTreeSet<PropertyValue>` only
    /// if a non-ID Property value is seen. The fast path avoids both the
    /// `PropertyValue` wrapping and the O(log n) tree comparisons.
    CountDistinct(CountDistinctSet),
    /// Sum tracks both an integer accumulator and a float accumulator;
    /// `int_only` flips false the first time a non-integer input is seen.
    /// At finalize time, `int_only=true` returns Integer, otherwise Float.
    /// This preserves type fidelity for `SUM(integer_column)` which is the
    /// expected outcome of merging integer counts (e.g. ADR-017's
    /// per-node count post-aggregation).
    Sum { int_acc: i64, float_acc: f64, int_only: bool },
    Avg { sum: f64, count: i64 },
    Min(Option<PropertyValue>),
    Max(Option<PropertyValue>),
    /// `Vec<Value>`, not `Vec<PropertyValue>`: `collect(n)` over nodes is one
    /// of the most common aggregates in Cypher, and a `PropertyValue` cannot
    /// hold an entity. `value.as_property()` returned `None` for a node and
    /// the element was skipped, so `collect(a)` over two nodes produced an
    /// **empty list** — no error, just nothing (#669).
    Collect(Vec<Value>),
    CollectDistinct(BTreeSet<PropertyValue>),
    Percentile { values: Vec<f64>, pct: f64, cont: bool },
    /// Bounded-memory distinct count. The register array is the whole state,
    /// which is what makes it mergeable.
    ApproxDistinct(crate::index::sketch::HyperLogLog),
    /// Bounded-memory quantiles. `pct` is set from the call's second argument
    /// by the same path `percentileCont` uses -- one place that can drop it is
    /// enough (#871).
    ApproxPercentile { digest: crate::index::sketch::TDigest, pct: f64 },
    StDev { values: Vec<f64>, population: bool },
}

/// Backing storage for COUNT DISTINCT. Starts empty, picks the appropriate
/// representation on first insert, and promotes to the slow path only if a
/// non-ID property value arrives.
#[derive(Debug, Clone)]
pub(super) enum CountDistinctSet {
    /// No values seen yet.
    Empty,
    /// Fast path: only Node/Edge IDs (u64) have been inserted.
    Ids(rustc_hash::FxHashSet<u64>),
    /// Slow path: arbitrary `PropertyValue` (covers strings, floats, mixed
    /// types). Used when the input column is property-typed or when we see
    /// a property value after starting on the Ids path.
    Props(BTreeSet<PropertyValue>),
}

impl CountDistinctSet {
    pub(super) fn new() -> Self {
        Self::Empty
    }

    pub(super) fn insert_id(&mut self, id: u64) {
        match self {
            Self::Empty => {
                let mut s = rustc_hash::FxHashSet::default();
                s.insert(id);
                *self = Self::Ids(s);
            }
            Self::Ids(s) => {
                s.insert(id);
            }
            Self::Props(s) => {
                // Mixed input — keep using the slow path with consistent
                // wrapping so cardinality reflects all unique values seen.
                s.insert(PropertyValue::Integer(id as i64));
            }
        }
    }

    pub(super) fn insert_prop(&mut self, p: PropertyValue) {
        match self {
            Self::Empty => {
                let mut s = BTreeSet::new();
                s.insert(p);
                *self = Self::Props(s);
            }
            Self::Props(s) => {
                s.insert(p);
            }
            Self::Ids(ids) => {
                // Promote: a non-id Property arrived after we started on
                // the fast path. Drain ids into a Props set wrapped as
                // Integer, then add the new property.
                let mut s = BTreeSet::new();
                for id in ids.drain() {
                    s.insert(PropertyValue::Integer(id as i64));
                }
                s.insert(p);
                *self = Self::Props(s);
            }
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Ids(s) => s.len(),
            Self::Props(s) => s.len(),
        }
    }

    /// Absorb another set. Used when two group identities turn out to share a
    /// key tuple and their partial aggregates have to become one.
    pub(super) fn merge(&mut self, other: Self) {
        match other {
            Self::Empty => {}
            Self::Ids(ids) => {
                for id in ids {
                    self.insert_id(id);
                }
            }
            Self::Props(props) => {
                for p in props {
                    self.insert_prop(p);
                }
            }
        }
    }
}

impl AggregatorState {
    /// `update`, applied `weight` times, without the loop (#2596).
    fn update_weighted(&mut self, value: &Value, weight: i64) {
        if weight <= 1 {
            if weight == 1 {
                self.update(value);
            }
            return;
        }
        match self {
            AggregatorState::Count(c) => {
                if !value.is_null() {
                    *c += weight;
                }
            }
            AggregatorState::CountDistinct(_)
            | AggregatorState::Min(_)
            | AggregatorState::Max(_)
            | AggregatorState::CollectDistinct(_) => {
                self.update(value);
            }
            AggregatorState::Sum { int_acc, float_acc, int_only } => {
                if let Some(prop) = value.as_property() {
                    if let PropertyValue::Integer(i) = prop {
                        if *int_only {
                            *int_acc += (*i).saturating_mul(weight);
                        } else {
                            *float_acc += (*i as f64) * (weight as f64);
                        }
                    } else if let Some(f) = prop.as_float() {
                        if *int_only {
                            *int_only = false;
                            *float_acc = *int_acc as f64;
                        }
                        *float_acc += f * (weight as f64);
                    }
                }
            }
            AggregatorState::Avg { sum, count } => {
                if let Some(prop) = value.as_property() {
                    if let Some(f) = prop.as_float() {
                        *sum += f * (weight as f64);
                        *count += weight;
                    } else if let Some(i) = prop.as_integer() {
                        *sum += (i as f64) * (weight as f64);
                        *count += weight;
                    }
                }
            }
            _ => {
                for _ in 0..weight {
                    self.update(value);
                }
            }
        }
    }

    /// Values this state keeps. The accumulators keep none, and a `DISTINCT`
    /// state keeps a repeated value once.
    fn held_values(&self) -> usize {
        match self {
            Self::CountDistinct(s) => s.len(),
            Self::Collect(v) => v.len(),
            Self::CollectDistinct(s) => s.len(),
            Self::Percentile { values, .. } | Self::StDev { values, .. } => values.len(),
            _ => 0,
        }
    }

    /// `update_weighted`, returning the bytes the state now holds beyond
    /// before (#2276, #2596).
    ///
    /// Charged by how many values the state actually gained, not one per call:
    /// a factorized record with `multiplicity` n pushes n copies into a
    /// `Collect`, and charging one would under-report the budget by n-1.
    /// For `weight == 1` this is the one-value charge it replaces.
    pub(super) fn update_charged(&mut self, val: &Value, weight: i64) -> usize {
        let before = self.held_values();
        self.update_weighted(val, weight);
        self.held_values().saturating_sub(before)
            * (std::mem::size_of::<Value>() + val.approx_heap_bytes())
    }

    pub(super) fn new(func: &AggregateType, distinct: bool) -> Self {
        match (func, distinct) {
            (AggregateType::Count, true) => AggregatorState::CountDistinct(CountDistinctSet::new()),
            (AggregateType::Count, false) => AggregatorState::Count(0),
            (AggregateType::Sum, _) => AggregatorState::Sum { int_acc: 0, float_acc: 0.0, int_only: true },
            (AggregateType::Avg, _) => AggregatorState::Avg { sum: 0.0, count: 0 },
            (AggregateType::Min, _) => AggregatorState::Min(None),
            (AggregateType::Max, _) => AggregatorState::Max(None),
            (AggregateType::Collect, true) => AggregatorState::CollectDistinct(BTreeSet::new()),
            (AggregateType::Collect, false) => AggregatorState::Collect(Vec::new()),
            (AggregateType::PercentileCont, _) => AggregatorState::Percentile { values: Vec::new(), pct: 0.5, cont: true },
            (AggregateType::PercentileDisc, _) => AggregatorState::Percentile { values: Vec::new(), pct: 0.5, cont: false },
            (AggregateType::ApproxCountDistinct, _) =>
                AggregatorState::ApproxDistinct(Default::default()),
            (AggregateType::ApproxPercentile, _) =>
                AggregatorState::ApproxPercentile { digest: Default::default(), pct: 0.5 },
            (AggregateType::StDev, _) => AggregatorState::StDev { values: Vec::new(), population: false },
            (AggregateType::StDevP, _) => AggregatorState::StDev { values: Vec::new(), population: true },
        }
    }

    /// Set the percentile from the call's second argument.
    ///
    /// Cypher requires it in `[0, 1]` and raises otherwise. The finalizer used
    /// to clamp the index with `.min(n - 1)` instead, so an out-of-range
    /// percentile quietly returned the last element (#871).
    pub(super) fn set_percentile(&mut self, value: &Value) -> ExecutionResult<()> {
        // Both percentile aggregates, through one path. Two copies of this
        // validation is how `percentileCont` came to ignore its second
        // argument and return the median for every call (#871); the
        // approximate form would have inherited the same bug from a second
        // copy written beside it.
        let pct: &mut f64 = match self {
            AggregatorState::Percentile { pct, .. } => pct,
            AggregatorState::ApproxPercentile { pct, .. } => pct,
            _ => return Ok(()),
        };
        let p = match value.as_property() {
            Some(PropertyValue::Float(f)) => *f,
            Some(PropertyValue::Integer(i)) => *i as f64,
            // A null percentile leaves the aggregate undecidable; Cypher's own
            // answer is null, which the finalizer already gives for no values.
            Some(PropertyValue::Null) | None => return Ok(()),
            Some(other) => {
                return Err(ExecutionError::TypeError(format!(
                    "percentile must be a number between 0 and 1, not {}",
                    other.type_name()
                )))
            }
        };
        if !(0.0..=1.0).contains(&p) {
            return Err(ExecutionError::RuntimeError(format!(
                "percentile must be between 0.0 and 1.0 inclusive, got {p}"
            )));
        }
        *pct = p;
        Ok(())
    }

    /// Fold `aggregate` over `rows` from its column, or row by row where the
    /// column alone cannot give the row path's answer (#1688).
    fn fold_column(
        &mut self,
        rows: &RowMask,
        aggregate: &ColumnAggregate,
        variable: Option<&str>,
        reader: &mut RowReader,
        store: &GraphStore,
    ) -> ExecutionResult<()> {
        let (func, property) = match aggregate {
            ColumnAggregate::Rows => {
                if let AggregatorState::Count(c) = self {
                    *c += rows.count() as i64;
                }
                return Ok(());
            }
            ColumnAggregate::Of(func, property) => (*func, *property),
        };
        let Some(folded) = column_kernels::fold(store, rows, func, property) else {
            let variable: std::sync::Arc<str> = variable.unwrap_or_default().into();
            let mut record = Record::new();
            let mut outcome = Ok(());
            rows.for_each(|id| {
                if outcome.is_ok() {
                    record.bind(variable.clone(), Value::NodeRef(NodeId::new(id as u64)));
                    outcome = reader.read(&record, store).map(|v| self.update(&v));
                }
            });
            return outcome;
        };
        if folded.count == 0 {
            return Ok(());
        }
        match self {
            AggregatorState::Count(c) => *c += folded.count,
            AggregatorState::Sum { int_acc, float_acc, int_only } => match folded.int_sum {
                Some(sum) => *int_acc = sum,
                None => (*float_acc, *int_only) = (folded.float_sum, false),
            },
            AggregatorState::Avg { sum, count } => (*sum, *count) = (folded.float_sum, folded.count),
            AggregatorState::Min(v) => *v = folded.min_max.map(|(lo, _)| lo),
            AggregatorState::Max(v) => *v = folded.min_max.map(|(_, hi)| hi),
            other => debug_assert!(false, "not a column aggregate: {other:?}"),
        }
        Ok(())
    }

    pub(super) fn update(&mut self, value: &Value) {
        match self {
            AggregatorState::Count(c) => {
                if !value.is_null() {
                    *c += 1;
                }
            }
            AggregatorState::CountDistinct(set) => {
                match value {
                    // A list is distinguished by its rendering, which is the
                    // cheapest total order available over mixed element types.
                    Value::List(items) => set.insert_prop(PropertyValue::String(format!("{items:?}"))),
                    Value::Map(entries) => {
                        set.insert_prop(PropertyValue::String(format!("{entries:?}")))
                    }
                    Value::Property(prop) => {
                        if !prop.is_null() {
                            set.insert_prop(prop.clone());
                        }
                    }
                    Value::NodeRef(id) | Value::Node(id, _) => {
                        set.insert_id(id.0);
                    }
                    Value::EdgeRef(id, ..) | Value::Edge(id, _) => {
                        set.insert_id(id.0);
                    }
                    Value::Path { .. } => {
                        // Paths are not countable as distinct — ignore
                    }
                    Value::Null => {}
                }
            }
            AggregatorState::Sum { int_acc, float_acc, int_only } => {
                if let Some(prop) = value.as_property() {
                    // Try integer path first to preserve type. If we ever see
                    // a non-integer numeric value, flip int_only false and
                    // start accumulating floats (after promoting the existing
                    // integer accumulator into float space).
                    if let PropertyValue::Integer(i) = prop {
                        let i = *i;
                        if *int_only {
                            *int_acc += i;
                        } else {
                            *float_acc += i as f64;
                        }
                    } else if let Some(f) = prop.as_float() {
                        if *int_only {
                            *int_only = false;
                            *float_acc = *int_acc as f64;
                        }
                        *float_acc += f;
                    }
                    // Non-numeric values silently skipped (matches pre-existing behaviour).
                }
            }
            AggregatorState::Avg { sum, count } => {
                if let Some(prop) = value.as_property() {
                    if let Some(f) = prop.as_float() { *sum += f; *count += 1; }
                    else if let Some(i) = prop.as_integer() { *sum += i as f64; *count += 1; }
                }
            }
            // Aggregates ignore nulls — Cypher's rule, and the reason min/max must SKIP a
            // null input rather than compare it. Comparing is what broke both, in opposite
            // directions: while null sorted smallest it won every min(), and once ordering
            // was corrected so null sorts greatest (#369) it would have won every max().
            // Neither is a comparator problem; the accumulator simply must not see nulls.
            // Cypher's orderability, not `PropertyValue`'s derived `Ord`.
            //
            // That `Ord` backs the B-tree property index and orders Boolean,
            // Number, String, ..., Array, Map, Null; Cypher orders
            // Map < List < String < Boolean < Number < null. Over mixed input
            // the two disagree about which value is smallest, so
            // `min([1, 'a', [1,2], 0.2, 'b'])` answered `0.2` where openCypher
            // answers `[1, 2]`, and `max` answered the list where the answer
            // is `1` (#960).
            //
            // `graph::property::cypher_order` is the comparator ORDER BY uses.
            // Both orders exist on purpose and neither can be dropped -- see
            // its doc comment -- so the fix is for each caller to ask for the
            // one it means.
            AggregatorState::Min(curr) => {
                if let Some(prop) = value.as_property() {
                    if matches!(prop, PropertyValue::Null) {
                        return;
                    }
                    let smaller = curr.as_ref().is_none_or(|c| {
                        crate::graph::property::cypher_order(prop, c)
                            == std::cmp::Ordering::Less
                    });
                    if smaller {
                        *curr = Some(prop.clone());
                    }
                }
            }
            AggregatorState::Max(curr) => {
                if let Some(prop) = value.as_property() {
                    if matches!(prop, PropertyValue::Null) {
                        return;
                    }
                    let larger = curr.as_ref().is_none_or(|c| {
                        crate::graph::property::cypher_order(prop, c)
                            == std::cmp::Ordering::Greater
                    });
                    if larger {
                        *curr = Some(prop.clone());
                    }
                }
            }
            AggregatorState::Collect(items) => {
                // collect() drops nulls, like every other aggregate (#358) — otherwise the
                // list carries holes that every consumer has to filter again.
                let is_null = matches!(value, Value::Null)
                    || matches!(value.as_property(), Some(PropertyValue::Null));
                if !is_null {
                    items.push(value.clone());
                }
            }
            AggregatorState::CollectDistinct(set) => {
                if let Some(prop) = value.as_property().filter(|p| !matches!(p, PropertyValue::Null)) {
                    if !prop.is_null() {
                        set.insert(prop.clone());
                    }
                }
            }
            AggregatorState::Percentile { values, .. } => {
                if let Some(prop) = value.as_property() {
                    if let Some(f) = prop.as_float() { values.push(f); }
                    else if let Some(i) = prop.as_integer() { values.push(i as f64); }
                }
            }
            AggregatorState::StDev { values, .. } => {
                if let Some(prop) = value.as_property() {
                    if let Some(f) = prop.as_float() { values.push(f); }
                    else if let Some(i) = prop.as_integer() { values.push(i as f64); }
                }
            }
            AggregatorState::ApproxDistinct(hll) => {
                if let Some(prop) = value.as_property() {
                    hll.add(prop);
                }
            }
            AggregatorState::ApproxPercentile { digest, .. } => {
                if let Some(prop) = value.as_property() {
                    if let Some(f) = prop.as_float() { digest.add(f); }
                    else if let Some(i) = prop.as_integer() { digest.add(i as f64); }
                }
            }
        }
    }

    /// Fold another partial aggregate of the same shape into this one.
    ///
    /// Every aggregate here is associative and commutative, which is what makes
    /// grouping on identity and merging afterwards legal: partial states over a
    /// partition of the input combine to the state over the whole input.
    /// `collect` is the one to look at twice — list order is the order rows
    /// arrived, which was already unspecified across groups, and concatenation
    /// keeps each partial run contiguous.
    pub(super) fn merge(&mut self, other: Self) {
        match (self, other) {
            (AggregatorState::Count(a), AggregatorState::Count(b)) => *a += b,
            (AggregatorState::CountDistinct(a), AggregatorState::CountDistinct(b)) => a.merge(b),
            (
                AggregatorState::Sum { int_acc, float_acc, int_only },
                AggregatorState::Sum { int_acc: bi, float_acc: bf, int_only: bint },
            ) => {
                if *int_only && bint {
                    *int_acc += bi;
                } else {
                    // Whichever side is still integral has to be promoted
                    // before the two float accumulators can be added.
                    if *int_only {
                        *int_only = false;
                        *float_acc = *int_acc as f64;
                    }
                    *float_acc += if bint { bi as f64 } else { bf };
                }
            }
            (AggregatorState::Avg { sum, count }, AggregatorState::Avg { sum: bs, count: bc }) => {
                *sum += bs;
                *count += bc;
            }
            // The same comparator as the accumulator above, or a parallel
            // aggregation would answer differently from a sequential one.
            (AggregatorState::Min(a), AggregatorState::Min(b)) => {
                if let Some(b) = b {
                    let smaller = a.as_ref().is_none_or(|c| {
                        crate::graph::property::cypher_order(&b, c)
                            == std::cmp::Ordering::Less
                    });
                    if smaller {
                        *a = Some(b);
                    }
                }
            }
            (AggregatorState::Max(a), AggregatorState::Max(b)) => {
                if let Some(b) = b {
                    let larger = a.as_ref().is_none_or(|c| {
                        crate::graph::property::cypher_order(&b, c)
                            == std::cmp::Ordering::Greater
                    });
                    if larger {
                        *a = Some(b);
                    }
                }
            }
            (AggregatorState::Collect(a), AggregatorState::Collect(b)) => a.extend(b.clone()),
            (AggregatorState::CollectDistinct(a), AggregatorState::CollectDistinct(b)) => a.extend(b),
            (AggregatorState::Percentile { values, .. }, AggregatorState::Percentile { values: b, .. }) => {
                values.extend(b)
            }
            (AggregatorState::StDev { values, .. }, AggregatorState::StDev { values: b, .. }) => {
                values.extend(b)
            }
            // Both sides are built from the same `AggregateFunction`, so a
            (AggregatorState::ApproxDistinct(a), AggregatorState::ApproxDistinct(b)) => {
                // Exact: two HyperLogLogs over the same hash merge by taking
                // the per-register maximum, losing nothing. That property is
                // the reason the register array is the whole state.
                a.merge(&b);
            }
            (
                AggregatorState::ApproxPercentile { digest: a, pct },
                AggregatorState::ApproxPercentile { digest: b, pct: bp },
            ) => {
                a.merge(&b);
                // The percentile argument is set per partial aggregate; taking
                // the other's when this one is still at its default keeps a
                // group whose first partial never saw the argument from
                // silently answering the median.
                if *pct == 0.5 {
                    *pct = bp;
                }
            }
            // mismatch is a construction bug rather than bad input.
            (a, b) => debug_assert!(false, "cannot merge {a:?} with {b:?}"),
        }
    }

    pub(super) fn result(&self) -> Value {
        match self {
            AggregatorState::Count(c) => Value::Property(PropertyValue::Integer(*c)),
            AggregatorState::CountDistinct(set) => Value::Property(PropertyValue::Integer(set.len() as i64)),
            AggregatorState::Sum { int_acc, float_acc, int_only } => {
                if *int_only {
                    Value::Property(PropertyValue::Integer(*int_acc))
                } else {
                    Value::Property(PropertyValue::Float(*float_acc))
                }
            }
            AggregatorState::Avg { sum, count } => {
                if *count == 0 { Value::Null }
                else { Value::Property(PropertyValue::Float(*sum / *count as f64)) }
            }
            AggregatorState::Min(val) => val.clone().map(Value::Property).unwrap_or(Value::Null),
            AggregatorState::Max(val) => val.clone().map(Value::Property).unwrap_or(Value::Null),
            AggregatorState::ApproxDistinct(hll) =>
                Value::Property(PropertyValue::Integer(hll.estimate() as i64)),
            AggregatorState::ApproxPercentile { digest, pct } => {
                // `result` takes `&self`, and computing a quantile has to fold
                // the pending buffer into the centroids. Cloning the digest
                // keeps that mutation out of a method whose whole contract is
                // that reading a result does not change it -- a `RefCell` here
                // would make two reads of one aggregate return different
                // numbers on a structure that is supposed to be settled.
                let mut d = digest.clone();
                match d.quantile(*pct) {
                    Some(v) => Value::Property(PropertyValue::Float(v)),
                    // No rows is not a percentile of zero. Zero is a value the
                    // data might have had.
                    None => Value::Null,
                }
            }
            AggregatorState::Collect(items) => {
                // A list of scalars stays a `PropertyValue::Array`, exactly as
                // before, so every existing consumer of that shape is
                // untouched; only a collection holding entities needs the
                // wider `Value::List` (#669).
                if items.iter().all(|v| matches!(v, Value::Property(_))) {
                    Value::Property(PropertyValue::Array(
                        items
                            .iter()
                            .map(|v| match v {
                                Value::Property(p) => p.clone(),
                                _ => PropertyValue::Null,
                            })
                            .collect(),
                    ))
                } else {
                    Value::List(items.clone())
                }
            }
            AggregatorState::CollectDistinct(set) => Value::Property(PropertyValue::Array(set.iter().cloned().collect())),
            AggregatorState::Percentile { values, pct, cont } => {
                if values.is_empty() { return Value::Null; }
                let mut sorted = values.clone();
                sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                let n = sorted.len();
                if *cont {
                    // Linear interpolation
                    let idx = pct * (n - 1) as f64;
                    let lo = idx.floor() as usize;
                    let hi = idx.ceil() as usize;
                    let frac = idx - lo as f64;
                    let result = sorted[lo] * (1.0 - frac) + sorted[hi.min(n - 1)] * frac;
                    Value::Property(PropertyValue::Float(result))
                } else {
                    // Nearest rank
                    let idx = (pct * n as f64).ceil() as usize;
                    Value::Property(PropertyValue::Float(sorted[idx.saturating_sub(1).min(n - 1)]))
                }
            }
            AggregatorState::StDev { values, population } => {
                if values.is_empty() { return Value::Null; }
                let n = values.len() as f64;
                let mean = values.iter().sum::<f64>() / n;
                let variance: f64 = values.iter().map(|v| (v - mean).powi(2)).sum::<f64>();
                let denom = if *population { n } else { (n - 1.0).max(1.0) };
                Value::Property(PropertyValue::Float((variance / denom).sqrt()))
            }
        }
    }
}

/// Rows an aggregate pulls from its input at a time (#2274).
///
/// An aggregate keeps only its group table; what it holds of its *input* is
/// the one batch it is folding. That batch was 65,536 rows, which made the
/// batch, not the aggregate, the peak: `MATCH (a:P)-[:R]->(b) RETURN count(b)`
/// returned one row and peaked at 13.9 MB on 300,000 edges, which is 65,536
/// records at about 212 bytes each, and the 2- and 3-hop counts at 20.4 and
/// 25.0 MB as the records widened (`docs/QUERY-MEMORY.md`, finding 3). The
/// 3-hop count folds 2.7 million rows, so a peak of 25 MB was never the whole
/// expansion; it was one batch of it.
///
/// 4,096 rows bounds that batch at about 0.9 MB for the 1-hop count and
/// 1.6 MB for the 3-hop, whatever the row count, and is still large enough
/// that the per-batch costs -- a
/// `Vec`, a call through the operator tree, the parallel record build in a
/// scan, which starts at 1,024 rows -- stay amortised.
///
/// A sort and a `WITH` barrier hold their whole input too, and pull it in
/// batches of this size as well (#2273). The deadline is checked after every
/// batch -- it was every tenth in an aggregate and never in a sort -- because
/// a batch is built in full before its consumer sees it: a query under a time
/// limit built 65,536 expanded rows, most of a 59 MB sort, before anything
/// could stop it. At 4,096 rows a batch is a few hundred microseconds of work
/// in release, so an expired deadline stops the query with one batch built
/// rather than its whole intermediate.
pub(super) const AGGREGATE_BATCH_ROWS: usize = 4096;

/// Aggregate operator: GROUP BY + Aggregations
pub struct AggregateOperator {
    input: OperatorBox,
    group_by: Vec<(Expression, String)>, // (expr, alias)
    aggregates: Vec<AggregateFunction>,
    /// The output names of `group_by` and `aggregates`, shared. Binding the
    /// `String` aliases cost two allocator calls per output column per group:
    /// a copy, then an `Arc<str>` built from it (#612, as #564 for Expand).
    group_names: Vec<std::sync::Arc<str>>,
    agg_names: Vec<std::sync::Arc<str>>,
    results: std::vec::IntoIter<Record>,
    executed: bool,
    /// Most bytes buffered, once PROFILE asks for it (#2078).
    peak_bytes: Option<usize>,
    /// Whether the plan allows answering from whole columns (#1688).
    kernels: bool,
}

impl AggregateOperator {
    pub fn new(
        mut input: OperatorBox,
        group_by: Vec<(Expression, String)>,
        aggregates: Vec<AggregateFunction>
    ) -> Self {
        if aggregates.iter().all(|a| {
            matches!(
                a.func,
                AggregateType::Count
                    | AggregateType::Sum
                    | AggregateType::Avg
                    | AggregateType::Min
                    | AggregateType::Max
            )
        }) {
            let _ = input.enable_factorized_multiplicity();
        }
        let group_names = group_by.iter().map(|(_, a)| std::sync::Arc::from(a.as_str())).collect();
        let agg_names = aggregates.iter().map(|a| std::sync::Arc::from(a.alias.as_str())).collect();
        Self {
            peak_bytes: None,
            kernels: false,
            input,
            group_by,
            aggregates,
            group_names,
            agg_names,
            results: Vec::new().into_iter(),
            executed: false,
        }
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
}

impl PhysicalOperator for AggregateOperator {
    row_operator_in_subgraph!();

    fn use_column_kernels(&mut self) {
        self.kernels = column_kernels::enabled();
    }

    /// One row per group, built before the first is returned.
    fn memory_bytes(&self) -> Option<usize> {
        self.peak_bytes
    }

    fn track_memory(&mut self) {
        self.peak_bytes.get_or_insert(0);
    }

    /// One row with no grouping key. With one, the square root of the input:
    /// the usual guess for a group count the statistics do not record.
    fn estimate_rows(&self, _store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        if self.group_by.is_empty() {
            return Some(1.0);
        }
        Some(children.first().copied().flatten()?.sqrt().max(1.0))
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if !self.executed {
            self.execute_all(store)?;
            if let Some(peak) = self.peak_bytes { self.peak_bytes = Some(peak.max(records_bytes(self.results.as_slice().iter()))); }
        }
        Ok(self.results.next())
    }

    /// Pull the input **mutably** before aggregating.
    ///
    /// Both this and `WithBarrierOperator` need it, for the same reason: the
    /// default `next_mut` delegates to `next`, which reads its input
    /// read-only — so any write operator below a materialising operator never
    /// ran its mutating path. `MATCH (n) SET n.x = 1 WITH n RETURN n.x` returned the
    /// *old* value: the query succeeded, the barrier produced rows, and the
    /// write silently did not happen. That is the real reason the grammar only
    /// ever allowed writes after the last projection, and it had to be fixed
    /// before a write before a `WITH` could be planned at all.
    ///
    /// The input is drained into a `MaterializedOperator` rather than
    /// threading `&mut GraphStore` through `execute_all` and its grouping
    /// helpers: the barrier is the most intricate operator here, and this
    /// leaves its aggregation untouched. A barrier already materialises its
    /// whole input, so nothing is buffered that would not have been.
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if !self.executed {
            let mut rows = Vec::new();
            while let Some(batch) = self.input.next_batch_mut(store, tenant_id, AGGREGATE_BATCH_ROWS)? {
                check_deadline()?;
                rows.extend(batch.records);
            }
            self.input = Box::new(MaterializedOperator::new(rows));
            self.execute_all(store)?;
            if let Some(peak) = self.peak_bytes { self.peak_bytes = Some(peak.max(records_bytes(self.results.as_slice().iter()))); }
        }
        Ok(self.results.next())
    }

    fn next_batch_mut(
        &mut self,
        store: &mut GraphStore,
        tenant_id: &str,
        batch_size: usize,
    ) -> ExecutionResult<Option<RecordBatch>> {
        let mut records = Vec::with_capacity(batch_size);
        for _ in 0..batch_size {
            match self.next_mut(store, tenant_id)? {
                Some(r) => records.push(r),
                None => break,
            }
        }
        if records.is_empty() {
            Ok(None)
        } else {
            Ok(Some(RecordBatch { records, columns: vec![], plan_hash: None }))
        }
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        if !self.executed {
            self.execute_all(store)?;
            if let Some(peak) = self.peak_bytes { self.peak_bytes = Some(peak.max(records_bytes(self.results.as_slice().iter()))); }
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
        let agg_strs: Vec<String> = self.aggregates.iter().map(|a| {
            format!("{}({}) AS {}", format!("{:?}", a.func).to_lowercase(), format_expression(&a.expr), a.alias)
        }).collect();
        let group_strs: Vec<String> = self.group_by.iter().map(|(e, a)| format!("{} AS {}", format_expression(e), a)).collect();
        let mut details = Vec::new();
        if !group_strs.is_empty() { details.push(format!("group_by=[{}]", group_strs.join(", "))); }
        details.push(format!("aggs=[{}]", agg_strs.join(", ")));
        OperatorDescription {
            name: "Aggregate".to_string(),
            details: details.join(", "),
            children: vec![self.input.describe()],
        }
    }
}


/// Per-row evaluation of one expression, specialised where it is a plain
/// `x.prop`.
///
/// Built once per fold rather than held on the operator, because the operator
/// borrows `self.aggregates` immutably across the loop and a cursor needs
/// `&mut` to memoise its column.
pub(super) enum RowReader {
    /// `x.prop` — the column is located once (#557). The names are kept for a
    /// row where `x` is a map value rather than an entity.
    Cursor(PropertyCursor, String, String),
    /// Anything else: a literal, an arithmetic expression, a function call.
    General(Expression),
}

impl RowReader {
    fn for_expression(expr: &Expression) -> Self {
        match expr {
            Expression::Property { variable, property } => RowReader::Cursor(
                PropertyCursor::new(variable.as_str(), property.as_str()),
                variable.clone(),
                property.clone(),
            ),
            other => RowReader::General(other.clone()),
        }
    }

    fn read(&mut self, record: &Record, store: &GraphStore) -> ExecutionResult<Value> {
        match self {
            // A map value -- the row `LOAD CSV WITH HEADERS` / `LOAD PARQUET`
            // binds, or `WITH {k: x} AS m` -- has no column. The cursor reads
            // it as null, so `sum(row.amount)` was silently 0; read it the way
            // the general evaluator does instead.
            RowReader::Cursor(_, variable, property)
                if matches!(record.get(variable), Some(Value::Map(_))) =>
            {
                read_property(record, variable, property, store, true)
            }
            RowReader::Cursor(cursor, ..) => Ok(Value::Property(cursor.read(record, store))),
            RowReader::General(expr) => AggregateOperator::evaluate_expression(expr, record, store),
        }
    }

    /// Feed this row's value to `state`.
    ///
    /// `count(v)` asks only whether `v` is null, so it looks at the binding in
    /// place. Reading it clones it, and for `count(p)` over paths that copied
    /// every node and relationship of every path.
    fn update(&mut self, state: &mut AggregatorState, record: &Record, store: &GraphStore) -> ExecutionResult<()> {
        if let (AggregatorState::Count(_), RowReader::General(Expression::Variable(var))) = (&*state, &*self) {
            if let Some(value) = record.get(var) {
                state.update(value);
                return Ok(());
            }
        }
        state.update(&self.read(record, store)?);
        Ok(())
    }

    /// `update`, applied `weight` times, without the loop (#2596).
    ///
    /// Keeps both halves of the merge: the `count(v)` shortcut above, which
    /// looks at the binding in place rather than cloning it, and the
    /// factorized multiplicity the GPML walk engine folds in.
    fn update_weighted(
        &mut self,
        state: &mut AggregatorState,
        record: &Record,
        store: &GraphStore,
        weight: i64,
    ) -> ExecutionResult<()> {
        if let (AggregatorState::Count(_), RowReader::General(Expression::Variable(var))) =
            (&*state, &*self)
        {
            if let Some(value) = record.get(var) {
                state.update_weighted(value, weight);
                return Ok(());
            }
        }
        let value = self.read(record, store)?;
        state.update_weighted(&value, weight);
        Ok(())
    }
}

/// The group key of a row, before the key expressions are evaluated.
///
/// Grouping on a node's *identity* is at least as fine as grouping on any
/// tuple of its properties: two rows with the same node necessarily agree on
/// every property of it. It is not equivalent — two *different* nodes may
/// share a key tuple — which is why the identity path has a merge step.
///
/// The point of the enum is that building one costs nothing for a node: a
/// `u64` copy, against resolving and cloning a property per row.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum IdentityKey {
    Node(u64),
    Edge(u64),
    /// Anything else. Boxed because `Value` is 144 bytes -- `Value::Node`
    /// embeds a whole `Node` inline (#570) -- and carrying that inline would
    /// set the width of every entry in the group table for the sake of a case
    /// that is reached only where a key expression reads a property of
    /// something that is not a graph element. That is a degenerate query, not
    /// a hot path.
    Other(Box<Value>),
}

impl IdentityKey {
    fn of(value: Option<&Value>) -> Self {
        match value {
            Some(Value::NodeRef(id)) | Some(Value::Node(id, _)) => IdentityKey::Node(id.0),
            Some(Value::EdgeRef(id, ..)) | Some(Value::Edge(id, _)) => IdentityKey::Edge(id.0),
            Some(other) => IdentityKey::Other(Box::new(other.clone())),
            None => IdentityKey::Other(Box::new(Value::Null)),
        }
    }

    /// A `Value` to evaluate the group-by expressions against, rebuilt from the
    /// key rather than stored beside it.
    ///
    /// Keeping a representative `Value` per group cost 144 bytes an entry on
    /// top of the key, for something the id already determines. `NodeRef`
    /// resolves properties from the store, which is what a materialised
    /// `Value::Node` would do here too -- this is the read executor, and a
    /// node's properties come from the store either way.
    fn probe_value(&self, store: &GraphStore) -> Value {
        match self {
            IdentityKey::Node(id) => Value::NodeRef(NodeId(*id)),
            IdentityKey::Edge(id) => {
                edge_ref(store, crate::graph::EdgeId(*id)).unwrap_or(Value::Null)
            }
            IdentityKey::Other(value) => (**value).clone(),
        }
    }
}

impl AggregateOperator {
    /// True when every aggregate can be satisfied by counting rows, so the
    /// argument expressions never have to be evaluated.
    ///
    /// Only `count(*)` qualifies — a literal, which is never null.
    ///
    /// `count(var)` used to qualify too, on the reasoning that a bound node or
    /// edge cannot be null per row. `OPTIONAL MATCH` breaks exactly that: it
    /// binds the variable to `Null` on a row that did not match, so
    /// `MATCH (p) OPTIONAL MATCH (p)-[:KNOWS]->(f) RETURN count(f)` counted the
    /// unmatched rows and reported 1 friend for a person with none (#600).
    ///
    /// Giving up the variable case costs little: evaluating one is
    /// `record.get(var)` at ~4 ns, against a property read at ~17 ns. The fast
    /// path exists to avoid *property* evaluation (#358), and it still does.
    fn all_simple_count(aggregates: &[AggregateFunction]) -> bool {
        aggregates.iter().all(|a| {
            matches!(a.func, AggregateType::Count)
                && !a.distinct
                && matches!(a.expr, Expression::Literal(_))
        })
    }

    /// The single variable every group-by key is a property of, if there is one.
    ///
    /// `RETURN forum.id, forum.title, count(*)` — LDBC IC5's shape — keys on
    /// two properties of one node. Evaluating them per row resolves a property
    /// (and clones a string) 1.7M times to distinguish 96,862 groups that the
    /// node id already distinguishes.
    fn identity_group_variable(&self) -> Option<String> {
        let mut found: Option<&str> = None;
        for (expr, _) in &self.group_by {
            match expr {
                Expression::Property { variable, .. } => match found {
                    None => found = Some(variable),
                    Some(v) if v == variable => {}
                    Some(_) => return None,
                },
                _ => return None,
            }
        }
        found.map(|v| v.to_string())
    }

    /// Group on the identity of `var`, then resolve the key expressions once
    /// per group rather than once per row (#521).
    ///
    /// Two phases, because identity grouping is finer than key grouping:
    ///
    /// 1. fold rows into partial aggregates keyed by `var`'s identity — no
    ///    property resolution, no allocation, a `u64` hash per row;
    /// 2. resolve each group's key tuple once and merge any groups whose
    ///    tuples are equal.
    ///
    /// Phase 2 is what keeps this exactly equivalent to the general path. Two
    /// distinct nodes carrying the same `(id, title)` are one group in Cypher,
    /// and without the merge they would come out as two.
    fn execute_all_by_identity(&mut self, var: &str, store: &GraphStore) -> ExecutionResult<()> {
        let all_simple_count = Self::all_simple_count(&self.aggregates);
        let mut readers: Vec<RowReader> =
            self.aggregates.iter().map(|a| RowReader::for_expression(&a.expr)).collect();

        // Keyed on identity alone. Phase 2 rebuilds what it needs to resolve
        // properties against from the key itself, so no `Value` is stored per
        // group -- which at IC5's 96,862 groups took the table from ~320 bytes
        // an entry to ~40 (#570).
        let mut groups: rustc_hash::FxHashMap<IdentityKey, Vec<AggregatorState>> =
            rustc_hash::FxHashMap::default();
        let mut slot = crate::query::executor::memory_budget::MemorySlot::new("Aggregate");
        let track = slot.is_active();
        let mut state_heap = 0usize;
        let state_vec_bytes = self.aggregates.len() * std::mem::size_of::<AggregatorState>();

        while let Some(batch) = self.input.next_batch(store, AGGREGATE_BATCH_ROWS)? {
            check_deadline()?;
            for record in batch.records {
                let key = IdentityKey::of(record.get(var));
                let mut inserted = false;
                let states = groups.entry(key).or_insert_with(|| {
                    inserted = true;
                    self.aggregates
                        .iter()
                        .map(|agg| AggregatorState::new(&agg.func, agg.distinct))
                        .collect()
                });
                if track && inserted {
                    state_heap = state_heap.saturating_add(state_vec_bytes);
                }

                let w = record.multiplicity() as i64;
                if all_simple_count {
                    for state in states.iter_mut() {
                        if let AggregatorState::Count(c) = state {
                            *c += w;
                        }
                    }
                } else {
                    for (i, reader) in readers.iter_mut().enumerate() {
                        if track {
                            let val = reader.read(&record, store)?;
                            state_heap =
                                state_heap.saturating_add(states[i].update_charged(&val, w));
                        } else {
                            reader.update_weighted(&mut states[i], &record, store, w)?;
                        }
                        if let Some(p) = &self.aggregates[i].percentile {
                            states[i].set_percentile(&eval_expression(p, &record, store)?)?;
                        }
                    }
                }
            }
            if track {
                let table = groups.capacity() * (std::mem::size_of::<IdentityKey>() + std::mem::size_of::<Vec<AggregatorState>>() + 8);
                slot.set_bytes(table + state_heap)?;
            }
        }

        // Phase 2. Every key expression is a property of `var` (that is what
        // `identity_group_variable` established), so a record binding `var`
        // alone is enough to evaluate them.
        let mut merged: rustc_hash::FxHashMap<Vec<Value>, Vec<AggregatorState>> =
            rustc_hash::FxHashMap::with_capacity_and_hasher(groups.len(), Default::default());
        let var_name: std::sync::Arc<str> = std::sync::Arc::from(var);
        for (key, states) in groups {
            let mut probe = Record::new();
            probe.bind(std::sync::Arc::clone(&var_name), key.probe_value(store));
            let mut tuple = Vec::with_capacity(self.group_by.len());
            for (expr, _) in &self.group_by {
                tuple.push(Self::evaluate_expression(expr, &probe, store)?);
            }
            match merged.entry(tuple) {
                std::collections::hash_map::Entry::Occupied(mut slot) => {
                    for (dst, src) in slot.get_mut().iter_mut().zip(states) {
                        dst.merge(src);
                    }
                }
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(states);
                }
            }
        }

        let mut output_records = Vec::with_capacity(merged.len());
        for (tuple, states) in merged {
            let mut record = Record::new();
            for (i, name) in self.group_names.iter().enumerate() {
                record.bind(std::sync::Arc::clone(name), tuple[i].clone());
            }
            for (i, name) in self.agg_names.iter().enumerate() {
                record.bind(std::sync::Arc::clone(name), states[i].result());
            }
            output_records.push(record);
        }

        self.results = output_records.into_iter();
        self.executed = true;
        Ok(())
    }

    fn execute_all(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        // Fast path: no group-by (global aggregate) — avoids HashMap entirely
        if self.group_by.is_empty() {
            return self.execute_all_no_group(store);
        }
        // Fast path: the keys are all properties of one variable, so its
        // identity groups the rows and the properties are resolved per group.
        if let Some(var) = self.identity_group_variable() {
            return self.execute_all_by_identity(&var, store);
        }
        // Fast path: single group-by key avoids Vec allocation per record
        if self.group_by.len() == 1 {
            return self.execute_all_single_key(store);
        }

        // FxHashMap is 2-3x faster than std HashMap on simple keys (no
        // SipHash overhead). Aggregation is a hot path on B3 — CT08, CT10
        // each insert ~1M (group_key, aggregator) pairs.
        let mut groups: rustc_hash::FxHashMap<Vec<Value>, Vec<AggregatorState>> =
            rustc_hash::FxHashMap::default();
        let all_simple_count = Self::all_simple_count(&self.aggregates);
        let mut key_readers: Vec<RowReader> =
            self.group_by.iter().map(|(e, _)| RowReader::for_expression(e)).collect();
        let mut readers: Vec<RowReader> =
            self.aggregates.iter().map(|a| RowReader::for_expression(&a.expr)).collect();

        // Reused across rows. `entry` needs an owned key, so building the tuple
        // straight into the map allocated a `Vec` per input row and freed it
        // again on every hit -- 1.68M allocations for 96,862 groups on IC5.
        // Probing first means the allocation happens once per group.
        let mut scratch: Vec<Value> = Vec::with_capacity(self.group_by.len());
        let mut slot = crate::query::executor::memory_budget::MemorySlot::new("Aggregate");
        let track = slot.is_active();
        let mut state_heap = 0usize;
        let state_vec_bytes = self.aggregates.len() * std::mem::size_of::<AggregatorState>();

        while let Some(batch) = self.input.next_batch(store, AGGREGATE_BATCH_ROWS)? {
            check_deadline()?;
            for record in batch.records {
                scratch.clear();
                for reader in key_readers.iter_mut() {
                    scratch.push(reader.read(&record, store)?);
                }

                let states = match groups.get_mut(&scratch) {
                    Some(states) => states,
                    None => {
                        if track {
                            let kbytes = scratch.len() * std::mem::size_of::<Value>()
                                + scratch.iter().map(Value::approx_heap_bytes).sum::<usize>();
                            state_heap = state_heap.saturating_add(kbytes + state_vec_bytes);
                        }
                        groups.entry(scratch.clone()).or_insert_with(|| {
                            self.aggregates.iter().map(|agg| AggregatorState::new(&agg.func, agg.distinct)).collect()
                        })
                    }
                };

                let w = record.multiplicity() as i64;
                if all_simple_count {
                    for state in states.iter_mut() {
                        if let AggregatorState::Count(c) = state {
                            *c += w;
                        }
                    }
                } else {
                    for (i, reader) in readers.iter_mut().enumerate() {
                        if track {
                            let val = reader.read(&record, store)?;
                            state_heap =
                                state_heap.saturating_add(states[i].update_charged(&val, w));
                        } else {
                            reader.update_weighted(&mut states[i], &record, store, w)?;
                        }
                        if let Some(p) = &self.aggregates[i].percentile {
                            states[i].set_percentile(&eval_expression(p, &record, store)?)?;
                        }
                    }
                }
            }
            if track {
                let table = groups.capacity() * (std::mem::size_of::<Vec<Value>>() + std::mem::size_of::<Vec<AggregatorState>>() + 8);
                slot.set_bytes(table + state_heap)?;
            }
        }

        let mut output_records = Vec::new();
        for (key, states) in groups {
            let mut record = Record::new();
            for (i, name) in self.group_names.iter().enumerate() {
                record.bind(std::sync::Arc::clone(name), key[i].clone());
            }
            for (i, name) in self.agg_names.iter().enumerate() {
                record.bind(std::sync::Arc::clone(name), states[i].result());
            }
            output_records.push(record);
        }

        self.results = output_records.into_iter();
        self.executed = true;
        Ok(())
    }

    /// Optimized path for single group-by key: uses FxHashMap<Value, ...> instead of FxHashMap<Vec<Value>, ...>
    fn execute_all_single_key(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let mut groups: rustc_hash::FxHashMap<Value, Vec<AggregatorState>> =
            rustc_hash::FxHashMap::default();
        let mut key_reader = RowReader::for_expression(&self.group_by[0].0);
        let mut readers: Vec<RowReader> =
            self.aggregates.iter().map(|a| RowReader::for_expression(&a.expr)).collect();

        let all_simple_count = Self::all_simple_count(&self.aggregates);
        let mut slot = crate::query::executor::memory_budget::MemorySlot::new("Aggregate");
        let track = slot.is_active();
        let mut state_heap = 0usize;
        let state_vec_bytes = self.aggregates.len() * std::mem::size_of::<AggregatorState>();

        while let Some(batch) = self.input.next_batch(store, AGGREGATE_BATCH_ROWS)? {
            check_deadline()?;
            for record in batch.records {
                let key = key_reader.read(&record, store)?;
                let key_heap = if track { key.approx_heap_bytes() } else { 0 };
                let mut inserted = false;
                let states = groups.entry(key).or_insert_with(|| {
                    inserted = true;
                    self.aggregates.iter().map(|agg| AggregatorState::new(&agg.func, agg.distinct)).collect()
                });
                if track && inserted {
                    state_heap = state_heap.saturating_add(key_heap + state_vec_bytes);
                }

                let w = record.multiplicity() as i64;
                if all_simple_count {
                    // Fast path: just increment all counters without evaluating aggregate expressions
                    for state in states.iter_mut() {
                        if let AggregatorState::Count(c) = state {
                            *c += w;
                        }
                    }
                } else {
                    for (i, reader) in readers.iter_mut().enumerate() {
                        if track {
                            let val = reader.read(&record, store)?;
                            state_heap =
                                state_heap.saturating_add(states[i].update_charged(&val, w));
                        } else {
                            reader.update_weighted(&mut states[i], &record, store, w)?;
                        }
                        if let Some(p) = &self.aggregates[i].percentile {
                            states[i].set_percentile(&eval_expression(p, &record, store)?)?;
                        }
                    }
                }
            }
            if track {
                let table = groups.capacity() * (std::mem::size_of::<Value>() + std::mem::size_of::<Vec<AggregatorState>>() + 8);
                slot.set_bytes(table + state_heap)?;
            }
        }

        let group_name = &self.group_names[0];
        let mut output_records = Vec::new();
        for (key, states) in groups {
            let mut record = Record::new();
            record.bind(std::sync::Arc::clone(group_name), key);
            for (i, name) in self.agg_names.iter().enumerate() {
                record.bind(std::sync::Arc::clone(name), states[i].result());
            }
            output_records.push(record);
        }

        self.results = output_records.into_iter();
        self.executed = true;
        Ok(())
    }

    /// Optimized path for no group-by: single global aggregate, no HashMap needed
    fn execute_all_no_group(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let mut states: Vec<AggregatorState> = self.aggregates.iter()
            .map(|agg| AggregatorState::new(&agg.func, agg.distinct))
            .collect();

        let all_simple_count = Self::all_simple_count(&self.aggregates);
        let mut readers: Vec<RowReader> =
            self.aggregates.iter().map(|a| RowReader::for_expression(&a.expr)).collect();
        let mut slot = crate::query::executor::memory_budget::MemorySlot::new("Aggregate");
        let track = slot.is_active();
        let mut state_heap = 0usize;

        // From whole columns, when the input is a scan that can say which nodes
        // it selects (#1688). It then has no rows left for the loop below.
        if self.kernels {
            if let Some((variable, aggregates)) = column_aggregates(&self.aggregates, store) {
                if let Some(rows) = self.input.select_rows(variable, store)? {
                    for ((state, aggregate), reader) in states.iter_mut().zip(&aggregates).zip(&mut readers) {
                        check_deadline()?;
                        state.fold_column(&rows, aggregate, variable, reader, store)?;
                    }
                }
            }
        }

        while let Some(batch) = self.input.next_batch(store, AGGREGATE_BATCH_ROWS)? {
            check_deadline()?;

            if all_simple_count {
                let row_count: i64 = batch.records.iter().map(|r| r.multiplicity() as i64).sum();
                for state in states.iter_mut() {
                    if let AggregatorState::Count(c) = state {
                        *c += row_count;
                    }
                }
            } else {
                for record in batch.records {
                    let w = record.multiplicity() as i64;
                    for (i, reader) in readers.iter_mut().enumerate() {
                        if track {
                            let val = reader.read(&record, store)?;
                            state_heap =
                                state_heap.saturating_add(states[i].update_charged(&val, w));
                        } else {
                            reader.update_weighted(&mut states[i], &record, store, w)?;
                        }
                        if let Some(p) = &self.aggregates[i].percentile {
                            states[i].set_percentile(&eval_expression(p, &record, store)?)?;
                        }
                    }
                }
                if track {
                    slot.set_bytes(state_heap)?;
                }
            }
        }

        let mut record = Record::new();
        for (i, name) in self.agg_names.iter().enumerate() {
            record.bind(std::sync::Arc::clone(name), states[i].result());
        }
        self.results = vec![record].into_iter();
        self.executed = true;
        Ok(())
    }
}

/// Adjacency-aware count aggregate (ADR-017 Phase 1).
///
/// For patterns like `MATCH (a:Article)-[:PUBLISHED_IN]->(j:Journal) RETURN j.title, count(a) AS articles`
/// this computes each group's count by reading the adjacency list of the
/// grouped endpoint directly, instead of walking every edge through a generic
/// aggregate. Input must produce the grouped endpoint nodes.
///
/// Output per row: `{ grouped_var: NodeRef(id), count_alias: Integer(degree) }`.
/// Downstream operators (Project, Sort, Limit) consume these like any other
/// aggregate result.
pub struct AdjacencyCountAggregateOperator {
    input: OperatorBox,
    grouped_var: String,
    count_alias: String,
    edge_type: EdgeType,
    /// Direction relative to the grouped endpoint:
    /// - Outgoing = out-degree of the grouped node on this edge type
    /// - Incoming = in-degree of the grouped node on this edge type
    direction: Direction,
    /// Optional property names to group on, in user-RETURN order.
    /// When empty, emit one record per input node (per-node mode — fast,
    /// correct only when downstream cannot collapse rows).
    /// When non-empty, accumulate per-group counts in an internal HashMap
    /// and emit one record per distinct property-value combination —
    /// avoids the planner-side post-aggregate hash-group entirely.
    group_by_props: Vec<String>,
    /// The label the pattern requires of the *neighbour*, if any.
    ///
    /// A degree is not the number of pattern matches: it counts every edge of
    /// the type whatever sits at the far end. Without this the operator
    /// answered `MATCH (p:P)-[:KNOWS]->(f:P) RETURN p.name, count(f)` by
    /// counting Ada's edge to an `:Animal` as well (#601).
    neighbor_label: Option<Label>,
    /// `count(DISTINCT neighbor)` semantics. When true, build_grouped_iter
    /// accumulates a HashSet of neighbor NodeIds per group instead of
    /// summing degrees — required when the same neighbor may appear under
    /// multiple grouped nodes that share a group key, or when parallel
    /// edges of the same type exist between the same pair.
    count_distinct: bool,
    /// Lazy-built grouped output, populated on first `next()` when
    /// `group_by_props` is non-empty.
    grouped_iter: Option<std::vec::IntoIter<GroupedRow>>,
    /// The label the pattern requires of the *grouped* endpoint, if any.
    ///
    /// Only the catalog path needs it — the scan beneath already applies it —
    /// because the degree maps are keyed by the triple and the label picks
    /// which triples are summed.
    grouped_label: Option<Label>,
    /// Read the degrees out of `GraphCatalog` instead of walking adjacency.
    ///
    /// Set by the planner when the shape allows it and the catalog's degrees
    /// are exact (#304). Still re-checked on the first pull, because a plan
    /// outlives the statistics it was built from: see `catalog_degree_pairs`.
    catalog_degrees: bool,
    /// The catalog's answer, pulled once. `None` after the check has run means
    /// the catalog declined and the adjacency walk is in use.
    catalog_rows: Option<std::vec::IntoIter<(NodeId, i64)>>,
    /// Whether the catalog check has already run for this execution.
    catalog_checked: bool,
    /// Bounded selection inside the operator: `(k, descending)`.
    ///
    /// Set by the planner when the query is `ORDER BY <this count> [ASC|DESC]
    /// LIMIT k`, in which case it removes the `Sort` and this operator emits
    /// the k surviving rows directly. Only those k become `Record`s; the rest
    /// of the groups are 24 bytes on a heap and never a row (#304).
    top_k: Option<(usize, bool)>,
    /// The k survivors as `(node, count)`, best first. Built on the first pull.
    top_k_rows: Option<std::vec::IntoIter<(NodeId, i64)>>,
    /// `grouped_var` and `count_alias` as `Arc<str>`, interned once.
    ///
    /// `Record::bind` takes `impl Into<Arc<str>>`, and a `String` converts by
    /// allocating and copying. Binding the two names from `String` per row cost
    /// two allocations per output row.
    grouped_key: std::sync::Arc<str>,
    count_key: std::sync::Arc<str>,
}

/// One pre-aggregated row for the in-operator group-by mode.
pub(super) struct GroupedRow {
    /// Property values in the order of `group_by_props` (used by the
    /// downstream Project to look up `g.prop` directly).
    prop_values: Vec<PropertyValue>,
    /// Sum of per-node degrees across all nodes in this group.
    count: i64,
    /// One representative node from this group. Used by Project so that
    /// expressions like `g` (the variable itself) still bind to a real
    /// NodeRef. All nodes in the group share the same `prop_values`.
    sample_node: NodeId,
}

/// A k-element bounded selection over `(node, count)` pairs.
///
/// The heap's top is the *worst* survivor, so one comparison per candidate
/// decides whether it can enter. Keyed on `(count, arrival index)`, ordered so
/// that "greater" means "worse":
///
/// * `DESC` wants the largest counts, so a smaller count is worse — hence
///   `Reverse(count)` — and on a tie a later arrival is worse.
/// * `ASC` wants the smallest counts, so a larger count is worse, and on a tie
///   a later arrival is worse again.
///
/// **Ties.** `SortOperator::trim_to` states the rule this replaces: "Cypher does
/// not define a tie-break for `ORDER BY … LIMIT`, so any k of a tied set is a
/// valid answer, but two runs may therefore disagree about *which*". It uses
/// `select_nth_unstable_by`, so on `main` the tied survivor is unspecified. The
/// arrival tie-break here is narrower than that, not different from it: for a
/// given arrival order it returns exactly the rows a *stable* sort followed by
/// `LIMIT k` would, which is one of the answers the old path was already free to
/// give. The arrival order itself is a hash map's iteration order, so which tied
/// group survives is still not a promise either way — what is determined, and
/// what the tests assert on, is the multiset of counts.
pub(super) enum TopKHeap {
    Desc(std::collections::BinaryHeap<((std::cmp::Reverse<i64>, u64), NodeId)>),
    Asc(std::collections::BinaryHeap<((i64, u64), NodeId)>),
}

impl TopKHeap {
    fn new(descending: bool) -> Self {
        if descending {
            TopKHeap::Desc(std::collections::BinaryHeap::new())
        } else {
            TopKHeap::Asc(std::collections::BinaryHeap::new())
        }
    }

    /// Offer one group. Enters only if the heap is short of `k` or this
    /// candidate beats the worst survivor.
    fn offer(&mut self, k: usize, seq: u64, node: NodeId, count: i64) {
        macro_rules! offer_into {
            ($heap:expr, $key:expr) => {{
                let item = ($key, node);
                if $heap.len() < k {
                    $heap.push(item);
                } else if let Some(worst) = $heap.peek() {
                    if item.0 < worst.0 {
                        $heap.pop();
                        $heap.push(item);
                    }
                }
            }};
        }
        match self {
            TopKHeap::Desc(h) => offer_into!(h, (std::cmp::Reverse(count), seq)),
            TopKHeap::Asc(h) => offer_into!(h, (count, seq)),
        }
    }

    /// The survivors, best first — the order the removed `Sort` would have
    /// produced. `into_sorted_vec` ascends by the key, and the key orders worst
    /// as greatest, so ascending *is* best first.
    fn into_sorted(self) -> Vec<(NodeId, i64)> {
        match self {
            TopKHeap::Desc(h) => h
                .into_sorted_vec()
                .into_iter()
                .map(|((std::cmp::Reverse(count), _), node)| (node, count))
                .collect(),
            TopKHeap::Asc(h) => h
                .into_sorted_vec()
                .into_iter()
                .map(|((count, _), node)| (node, count))
                .collect(),
        }
    }
}

impl AdjacencyCountAggregateOperator {
    pub fn new(
        input: OperatorBox,
        grouped_var: String,
        count_alias: String,
        edge_type: EdgeType,
        direction: Direction,
    ) -> Self {
        let grouped_var_key: std::sync::Arc<str> = grouped_var.as_str().into();
        let count_alias_key: std::sync::Arc<str> = count_alias.as_str().into();
        Self {
            input,
            grouped_var,
            count_alias,
            edge_type,
            direction,
            group_by_props: Vec::new(),
            count_distinct: false,
            neighbor_label: None,
            grouped_iter: None,
            grouped_label: None,
            catalog_degrees: false,
            catalog_rows: None,
            catalog_checked: false,
            top_k: None,
            top_k_rows: None,
            grouped_key: grouped_var_key,
            count_key: count_alias_key,
        }
    }

    /// Answer from `GraphCatalog`'s per-node degree maps rather than by
    /// walking each node's adjacency.
    ///
    /// `grouped_label` is the label the grouped endpoint carries in the
    /// pattern, `None` for the unlabelled form. The planner calls this only
    /// when the catalog's degrees are exact for the edge type; the operator
    /// asks again on its first pull.
    pub fn with_catalog_degrees(mut self, grouped_label: Option<Label>) -> Self {
        self.grouped_label = grouped_label;
        self.catalog_degrees = true;
        self
    }

    /// Require the counted neighbour to carry this label.
    pub fn with_neighbor_label(mut self, label: Option<Label>) -> Self {
        self.neighbor_label = label;
        self
    }

    /// Enable the in-operator group-by path. When non-empty, the operator
    /// accumulates per-group counts in a HashMap keyed on the listed
    /// property values of the grouped node, then emits one record per
    /// group rather than per node. This is the correctness-preserving
    /// fast path that replaces the planner-side post-aggregate.
    pub fn with_group_by_props(mut self, props: Vec<String>) -> Self {
        self.group_by_props = props;
        self
    }

    /// Switch to `count(DISTINCT neighbor)` semantics. Forces the grouped
    /// path even with variable-only GROUP BY (so per-node parallel edges
    /// dedupe correctly).
    pub fn with_count_distinct(mut self, distinct: bool) -> Self {
        self.count_distinct = distinct;
        self
    }

    /// Select the k rows that survive `ORDER BY <this count> … LIMIT k` here,
    /// instead of emitting every group and sorting above.
    ///
    /// `descending` is `true` for `DESC`. The planner removes the `Sort` when it
    /// sets this, so the operator's output order is the answer's order.
    ///
    /// Why this exists: #1809 measured the Q19 shape at 2M groups as 2.1 s, and
    /// the same query with the `ORDER BY` removed at 10.5 ms. The row source was
    /// 10 ms of it. The other 2.09 s was one `Record` per group, built because a
    /// `Sort` has to see every group to know which ten are the top ten. A bound
    /// pushed into the sort (also #1809) recovered 16% and could not recover
    /// more: a bounded sort still *receives* every row. A bound pushed into the
    /// aggregate receives `(node, count)` pairs instead.
    pub fn with_top_k(mut self, k: usize, descending: bool) -> Self {
        self.top_k = Some((k, descending));
        self
    }

    /// Fill `top_k_rows` with at most `k` `(node, count)` pairs, best first.
    ///
    /// Exact, not approximate: every group is still counted, and the heap holds
    /// the best k seen so far. What is skipped is building a `Record` for a
    /// group that cannot survive.
    fn build_top_k(&mut self, store: &GraphStore, k: usize, descending: bool) -> ExecutionResult<()> {
        let mut heap = TopKHeap::new(descending);
        let mut seq = 0u64;
        if !self.group_by_props.is_empty() || self.count_distinct {
            // The group key has to be known for every group before any count
            // is: two articles sharing a `title` are one group, and only their
            // properties say so. So the property read cannot be deferred to the
            // survivors in this shape -- it is the grouping. What the bound
            // removes here is the `Record` per group and the `Sort` above it,
            // not the read.
            if self.grouped_iter.is_none() {
                self.build_grouped_iter(store)?;
            }
            for row in self.grouped_iter.take().expect("built just above") {
                heap.offer(k, seq, row.sample_node, row.count);
                seq += 1;
            }
        } else if let Some(pairs) = self.catalog_degree_pairs(store) {
            // The cheap source: one summed degree per node, already in the
            // catalog. No scan, no adjacency walk, no row.
            for (node, count) in pairs {
                heap.offer(k, seq, node, count);
                seq += 1;
            }
        } else {
            // The catalog declined -- a stub load, a multi-label edge, a stale
            // degree map. The walk gives the same counts and the bound is exact
            // over those too, so this is not a decline for top-k; it is a
            // decline for the *source*, which is #1806's question and not this
            // one.
            loop {
                let input_record = match self.input.next(store)? {
                    Some(r) => r,
                    None => break,
                };
                let node_id = match input_record.get(&self.grouped_var) {
                    Some(Value::NodeRef(id)) | Some(Value::Node(id, _)) => *id,
                    _ => continue,
                };
                let count = self.degree_filtered(store, node_id) as i64;
                if count == 0 {
                    // A required MATCH yields no row for a node the pattern
                    // does not match (#601).
                    continue;
                }
                heap.offer(k, seq, node_id, count);
                seq += 1;
            }
        }
        self.top_k_rows = Some(heap.into_sorted().into_iter());
        Ok(())
    }

    fn build_grouped_iter(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        if self.count_distinct {
            self.build_grouped_iter_distinct(store)
        } else {
            self.build_grouped_iter_sum(store)
        }
    }

    fn build_grouped_iter_sum(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let mut groups: rustc_hash::FxHashMap<Vec<PropertyValue>, (NodeId, i64)> =
            rustc_hash::FxHashMap::default();

        let mut accumulate = |node_id: NodeId, degree: i64, props: &[String]| {
            let value_for_lookup = Value::NodeRef(node_id);
            let key: Vec<PropertyValue> = props
                .iter()
                .map(|p| value_for_lookup.resolve_property(p, store))
                .collect();
            let entry = groups.entry(key).or_insert((node_id, 0));
            entry.1 += degree;
        };

        // The catalog already holds one summed degree per node, so the scan and
        // the adjacency walk are both skipped. The property read per node
        // stays: two nodes sharing a `title` are one group, and only their
        // properties say so. Asked directly rather than through
        // `catalog_pairs_once`, which exists to cache for the streaming path —
        // this builds once, so a cache would only be a second place for the
        // answer to live.
        if let Some(pairs) = self.catalog_degree_pairs(store) {
            for (node_id, degree) in pairs {
                accumulate(node_id, degree, &self.group_by_props);
            }
        } else {
            loop {
                let input_record = match self.input.next(store)? {
                    Some(r) => r,
                    None => break,
                };

                let node_id = match input_record.get(&self.grouped_var) {
                    Some(Value::NodeRef(id)) | Some(Value::Node(id, _)) => *id,
                    _ => continue,
                };

                let degree = self.degree_filtered(store, node_id) as i64;
                accumulate(node_id, degree, &self.group_by_props);
            }
        }
        // `accumulate` borrows `groups` mutably; the borrow ends at its last
        // use above, so nothing has to be dropped before reading `groups`.

        let rows: Vec<GroupedRow> = groups
            .into_iter()
            // A required MATCH yields no row for a node the pattern does not
            // match, so a group whose count is zero must not be emitted. The
            // detector rejects OPTIONAL MATCH, where the zeros would be
            // wanted, so this is unconditional (#601).
            .filter(|(_, (_, count))| *count > 0)
            .map(|(prop_values, (sample_node, count))| GroupedRow {
                prop_values,
                count,
                sample_node,
            })
            .collect();
        self.grouped_iter = Some(rows.into_iter());
        Ok(())
    }

    fn build_grouped_iter_distinct(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let mut groups: rustc_hash::FxHashMap<
            Vec<PropertyValue>,
            (NodeId, rustc_hash::FxHashSet<NodeId>),
        > = rustc_hash::FxHashMap::default();

        loop {
            let input_record = match self.input.next(store)? {
                Some(r) => r,
                None => break,
            };
            let node_id = match input_record.get(&self.grouped_var) {
                Some(Value::NodeRef(id)) | Some(Value::Node(id, _)) => *id,
                _ => continue,
            };
            let key: Vec<PropertyValue> = if self.group_by_props.is_empty() {
                vec![PropertyValue::Integer(node_id.as_u64() as i64)]
            } else {
                let v = Value::NodeRef(node_id);
                self.group_by_props
                    .iter()
                    .map(|p| v.resolve_property(p, store))
                    .collect()
            };
            let entry = groups
                .entry(key)
                .or_insert_with(|| (node_id, rustc_hash::FxHashSet::default()));
            self.collect_neighbors_into(store, node_id, &mut entry.1);
        }

        let rows: Vec<GroupedRow> = groups
            .into_iter()
            // The same rule as the summing path above, which has had it since
            // #601: a required MATCH yields no row for a node the pattern does
            // not match, so an empty neighbour set is not a row with a zero in
            // it. This path was missed, and `RETURN a.title, count(DISTINCT b)`
            // answered with a row per *scanned* node -- a node nothing cites
            // came back with 0, turning the required match into an optional
            // one. Found while adding the degree-catalog source (#304); the two
            // paths now agree.
            .filter(|(_, (_, neighbor_set))| !neighbor_set.is_empty())
            .map(|(prop_values, (sample_node, neighbor_set))| GroupedRow {
                prop_values,
                count: neighbor_set.len() as i64,
                sample_node,
            })
            .collect();
        self.grouped_iter = Some(rows.into_iter());
        Ok(())
    }

    /// Append every neighbor of `node_id` reachable via `edge_type` in
    /// the operator's direction to `set`. Uses the typed-walk closures
    /// for the same allocation-/clone-free reasons as `degree_filtered`.
    fn collect_neighbors_into(
        &self,
        store: &GraphStore,
        node_id: NodeId,
        set: &mut rustc_hash::FxHashSet<NodeId>,
    ) {
        match self.direction {
            Direction::Outgoing => {
                store.for_each_outgoing_neighbor_of_type(node_id, &self.edge_type, |tgt| {
                    set.insert(tgt);
                });
            }
            Direction::Incoming => {
                store.for_each_incoming_neighbor_of_type(node_id, &self.edge_type, |src| {
                    set.insert(src);
                });
            }
            Direction::Both => {
                store.for_each_outgoing_neighbor_of_type(node_id, &self.edge_type, |tgt| {
                    set.insert(tgt);
                });
                store.for_each_incoming_neighbor_of_type(node_id, &self.edge_type, |src| {
                    set.insert(src);
                });
            }
        }
    }

    /// `(node, degree)` for every node the pattern matches, read straight out
    /// of the catalog — or `None`, meaning walk the adjacency instead.
    ///
    /// `AdjacencyCountAggregate` exists because a generic `Expand` +
    /// `Aggregate` materialises a row per edge. It does not materialise them,
    /// but it is still O(nodes + edges): `outgoing_degree_for_type` walks the
    /// whole adjacency list of the node and filters on the type id
    /// (`store.rs:3560`), so the edge term stays. The catalog has held the
    /// summed degree per node per triple since ADR-015, which makes this
    /// O(nodes with a matching edge) and drops the edge term — the difference
    /// between answering and timing out at 1.4 billion edges (#304).
    ///
    /// Asked here rather than trusted from plan time for the reason #1806
    /// gives: a short or mis-keyed degree map is a fast wrong answer, and a
    /// plan can be built before the mutation that invalidates it. When the
    /// catalog says no, the walk below is still right.
    fn catalog_degree_pairs(&self, store: &GraphStore) -> Option<Vec<(NodeId, i64)>> {
        use crate::graph::catalog::DegreeSide;
        if !self.catalog_degrees || self.count_distinct {
            return None;
        }
        // A degree per direction is all the catalog holds. `Both` would be the
        // sum of the two, which double-counts a self-loop, so it is declined
        // rather than approximated. The detector rejects `--` anyway.
        let (side, source_label, target_label) = match self.direction {
            Direction::Outgoing => (
                DegreeSide::Source,
                self.grouped_label.as_ref(),
                self.neighbor_label.as_ref(),
            ),
            Direction::Incoming => (
                DegreeSide::Target,
                self.neighbor_label.as_ref(),
                self.grouped_label.as_ref(),
            ),
            Direction::Both => return None,
        };
        if !store.catalog_degrees_are_exact_for(&self.edge_type) {
            return None;
        }
        let maps =
            store
                .catalog()
                .degree_maps_for(&self.edge_type, source_label, target_label, side);
        // A node of degree zero is absent from the maps, which is what a
        // required MATCH wants: it produces no row for a node the pattern does
        // not match (#601).
        match maps.as_slice() {
            // No triple matches: the pattern matches nothing. Distinct from
            // declining, which returns `None` and runs the walk.
            [] => Some(Vec::new()),
            // One triple is the ordinary case -- one label on each endpoint and
            // one edge type -- and its map is already the answer, keyed by node
            // with the degree summed. Copied out rather than re-accumulated:
            // building a second hash map of every node measured 650 ms against
            // 430 ms for the adjacency walk it was supposed to beat, at 500k
            // articles. Rehashing every node is not cheaper than visiting every
            // edge.
            [only] => Some(only.iter().map(|(n, d)| (*n, *d as i64)).collect()),
            // Several triples can only happen when a label is left off one
            // endpoint and the other side carries more than one label across
            // the graph. A node can then appear in more than one map, so the
            // sum has to be accumulated.
            several => {
                let mut acc: rustc_hash::FxHashMap<NodeId, i64> =
                    rustc_hash::FxHashMap::default();
                for degrees in several {
                    for (node, degree) in *degrees {
                        if *degree > 0 {
                            *acc.entry(*node).or_insert(0) += *degree as i64;
                        }
                    }
                }
                Some(acc.into_iter().collect())
            }
        }
    }

    /// Run the catalog check once, caching its answer for this execution.
    fn catalog_pairs_once(&mut self, store: &GraphStore) -> bool {
        if !self.catalog_checked {
            self.catalog_checked = true;
            self.catalog_rows = self.catalog_degree_pairs(store).map(|v| v.into_iter());
        }
        self.catalog_rows.is_some()
    }

    /// Count the incident edges of `node_id` whose type matches
    /// `edge_type` in the operator's direction. Uses the typed-walk
    /// helpers (`incoming_degree_for_type` / `outgoing_degree_for_type`)
    /// which avoid Vec alloc + per-edge EdgeType clone.
    fn degree_filtered(&self, store: &GraphStore, node_id: NodeId) -> usize {
        let Some(label) = &self.neighbor_label else {
            // No constraint on the far end, so the degree *is* the match count
            // and the adjacency index answers in O(1). This is the shape the
            // operator exists for.
            return match self.direction {
                Direction::Outgoing => store.outgoing_degree_for_type(node_id, &self.edge_type),
                Direction::Incoming => store.incoming_degree_for_type(node_id, &self.edge_type),
                Direction::Both => {
                    store.outgoing_degree_for_type(node_id, &self.edge_type)
                        + store.incoming_degree_for_type(node_id, &self.edge_type)
                }
            };
        };

        // Constrained: walk and count the neighbours that carry the label.
        // O(degree) rather than O(1), which is what a correct answer costs --
        // and still cheaper than materialising a row per edge.
        //
        // The probe reads the label's `NodeIdSet`, never a hash set (#1812,
        // #2488). It is one membership test per edge walked, so the probe's
        // own cost is multiplied by the edge count: a SipHash'd `HashSet`
        // probe at a billion edges *is* the query. On a dense label the set
        // answers from a plain bitset kept in step with its bitmap, a shift
        // and a mask; on a sparse one, from the bitmap. It is the same
        // structure the expand's membership test and `node_ids_by_label`
        // read, and it carries the same contract -- `None` means no node
        // carries the label, which matches nothing, not "no label required"
        // (#520). It is fetched once per grouped node, outside the walk.
        let Some(members) = store.nodes_with_label(label) else {
            // No node carries the label, so nothing matches.
            return 0;
        };
        // `Some(&[])` matches no edge; a wildcard would be `None`, which is not
        // what an unknown edge type means (#520).
        let type_ids: Vec<u16> = store.edge_type_id(&self.edge_type).into_iter().collect();
        let filter = Some(type_ids.as_slice());

        let mut count = 0usize;
        match self.direction {
            Direction::Outgoing => {
                store.for_each_outgoing_neighbor(node_id, filter, |target, _| {
                    if members.contains(&target) {
                        count += 1;
                    }
                });
            }
            Direction::Incoming => {
                store.for_each_incoming_neighbor(node_id, filter, |source, _| {
                    if members.contains(&source) {
                        count += 1;
                    }
                });
            }
            Direction::Both => {
                store.for_each_outgoing_neighbor(node_id, filter, |target, _| {
                    if members.contains(&target) {
                        count += 1;
                    }
                });
                store.for_each_incoming_neighbor(node_id, filter, |source, _| {
                    if members.contains(&source) {
                        count += 1;
                    }
                });
            }
        }
        count
    }
}

impl PhysicalOperator for AdjacencyCountAggregateOperator {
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
        // Bounded selection: the planner removed the `Sort`, so the k rows this
        // emits are the answer, in order. Only these k become `Record`s.
        if let Some((k, descending)) = self.top_k {
            if self.top_k_rows.is_none() {
                self.build_top_k(store, k, descending)?;
            }
            let next = self
                .top_k_rows
                .as_mut()
                .expect("built just above")
                .next();
            let grouped_key = std::sync::Arc::clone(&self.grouped_key);
            let count_key = std::sync::Arc::clone(&self.count_key);
            return Ok(next.map(|(node_id, count)| {
                let mut out = Record::new();
                out.bind(grouped_key, Value::NodeRef(node_id));
                out.bind(count_key, Value::Property(PropertyValue::Integer(count)));
                out
            }));
        }

        // Grouped path: accumulate per-(prop_values) counts on first call,
        // then emit one record per group. Correctness-preserving fast path
        // for `RETURN n.prop, count(...)` patterns where multiple nodes may
        // share the same property value (NULL collapse, non-unique attrs).
        // Also activates for `count(DISTINCT)` so parallel-edge dedup is
        // honored even with variable-only GROUP BY.
        if !self.group_by_props.is_empty() || self.count_distinct {
            if self.grouped_iter.is_none() {
                self.build_grouped_iter(store)?;
            }
            let row = match self.grouped_iter.as_mut().and_then(|it| it.next()) {
                Some(r) => r,
                None => return Ok(None),
            };
            // Bind the sample node — downstream Project will resolve
            // properties from it. All nodes in the group share the same
            // values for `group_by_props`, so any group member is correct.
            let _ = row.prop_values;
            let mut out = Record::new();
            out.bind(
                std::sync::Arc::clone(&self.grouped_key),
                Value::NodeRef(row.sample_node),
            );
            out.bind(
                std::sync::Arc::clone(&self.count_key),
                Value::Property(PropertyValue::Integer(row.count)),
            );
            return Ok(Some(out));
        }

        // Variable-only GROUP BY: one row per node, which is what the catalog
        // hands over directly. The scan beneath is left unpulled.
        if self.catalog_pairs_once(store) {
            let next = self
                .catalog_rows
                .as_mut()
                .expect("checked just above")
                .next();
            let grouped_key = std::sync::Arc::clone(&self.grouped_key);
            let count_key = std::sync::Arc::clone(&self.count_key);
            return Ok(next.map(|(node_id, count)| {
                let mut out = Record::new();
                out.bind(std::sync::Arc::clone(&grouped_key), Value::NodeRef(node_id));
                out.bind(count_key, Value::Property(PropertyValue::Integer(count)));
                out
            }));
        }

        loop {
            let input_record = match self.input.next(store)? {
                Some(r) => r,
                None => return Ok(None),
            };

            let node_id = match input_record.get(&self.grouped_var) {
                Some(Value::NodeRef(id)) | Some(Value::Node(id, _)) => *id,
                _ => {
                    // Upstream didn't bind the grouped variable to a node —
                    // indicates a planner bug; skip rather than crash.
                    continue;
                }
            };

            let count = self.degree_filtered(store, node_id);
            if count == 0 {
                // A required MATCH yields no row for a node the pattern does
                // not match. The detector rejects OPTIONAL MATCH, where the
                // zero would be wanted (#601).
                continue;
            }

            let mut out = input_record;
            out.bind(
                std::sync::Arc::clone(&self.count_key),
                Value::Property(PropertyValue::Integer(count as i64)),
            );
            return Ok(Some(out));
        }
    }

    fn reset(&mut self) {
        self.input.reset();
        self.grouped_iter = None;
        self.catalog_rows = None;
        self.catalog_checked = false;
        self.top_k_rows = None;
    }

    fn describe(&self) -> OperatorDescription {
        let dir = match self.direction {
            Direction::Outgoing => "->",
            Direction::Incoming => "<-",
            Direction::Both => "--",
        };
        // The source is what distinguishes an O(nodes) plan from an
        // O(nodes + edges) one, so EXPLAIN says which it is. It reports the
        // plan-time decision; the operator re-asks the catalog on its first
        // pull and walks the adjacency if the answer has changed since.
        let source = if self.catalog_degrees {
            " source=catalog"
        } else {
            " source=adjacency"
        };
        // Whether the bound is in the operator is the difference between a
        // `Record` per group and a `Record` per surviving row, so EXPLAIN says
        // so -- and says nothing when it is not, which is what the decline
        // tests assert on.
        let topk = match self.top_k {
            Some((k, true)) => format!(" topk={k} desc"),
            Some((k, false)) => format!(" topk={k} asc"),
            None => String::new(),
        };
        OperatorDescription {
            name: "AdjacencyCountAggregate".to_string(),
            details: format!(
                "({}){}[:{}]{} count AS {}{}{}",
                self.grouped_var,
                dir,
                self.edge_type.as_str(),
                dir,
                self.count_alias,
                source,
                topk
            ),
            children: vec![self.input.describe()],
        }
    }
}


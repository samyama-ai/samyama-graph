//! Runs a scan's filter, and an ungrouped aggregate over it, on whole columns
//! with the vectorized kernels of [`crate::graph::storage::simd`] (HW-12, #1688).
//!
//! The row path stays the authority. A column decides a row only when it holds
//! a value for it; every other row is **undecided** and goes through the row
//! filter, which also looks in row storage. So a sparse, mixed-type or missing
//! column makes this do less, never answer differently.
//!
//! What keeps the answers the same:
//!
//! - Only a predicate that cannot raise an error is taken ([`cannot_fail`]):
//!   the row filter evaluates both sides of an `AND`, so skipping a row because
//!   one side is false would otherwise lose the other side's error.
//! - Float sums and averages are added in row order, not in SIMD lanes, so they
//!   round as the row path's do.
//! - A mask is a picture of the column when it was built, so the planner allows
//!   this only in plans that write nothing (`use_column_kernels`).

use super::operator::{AggregateFunction, AggregateType};
use crate::graph::storage::simd::{self, CmpOp};
use crate::graph::{Column, GraphStore, NodeId, PropertyValue};
use crate::query::ast::{BinaryOp, Expression, UnaryOp};

/// Rows a scan tests one at a time before it builds a mask, so a small scan or
/// one a `LIMIT` stops early never pays for reading a whole column.
pub(super) const ROWS_BEFORE_KERNELS: usize = 4096;

/// Column slots worth reading per row left to test. A slot costs a kernel about
/// a hundredth of what a row costs the row filter.
const SLOTS_PER_ROW: usize = 16;

/// Integers up to this convert to `f64` and back unchanged.
const EXACT_IN_F64: i64 = 1 << 53;

/// `SAMYAMA_COLUMN_KERNELS=off` keeps every scan on the row path, for the tests
/// and the benchmark that compare the two in one process.
pub(super) fn enabled() -> bool {
    std::env::var_os("SAMYAMA_COLUMN_KERNELS").is_none_or(|v| v != "off")
}

/// Whether masks over `ids` (ascending) are worth building.
pub(super) fn worth_it(ids: &[NodeId]) -> bool {
    match ids.last() {
        Some(last) => {
            ids.len() >= ROWS_BEFORE_KERNELS
                && last.as_u64() / SLOTS_PER_ROW as u64 <= ids.len() as u64
        }
        None => false,
    }
}

/// A set of nodes, one bit per node id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowMask {
    words: Vec<u64>,
}

impl RowMask {
    fn empty(words: usize) -> Self {
        Self { words: vec![0; words] }
    }

    /// The nodes in `ids`, which are ascending.
    pub(super) fn of(ids: &[NodeId]) -> Self {
        let mut mask = Self::empty(ids.last().map_or(0, |id| id.as_u64() as usize / 64 + 1));
        for id in ids {
            mask.insert(id.as_u64() as usize);
        }
        mask
    }

    pub(super) fn insert(&mut self, id: usize) {
        self.words[id / 64] |= 1 << (id % 64);
    }

    pub(super) fn contains(&self, id: usize) -> bool {
        self.words.get(id / 64).is_some_and(|w| w >> (id % 64) & 1 == 1)
    }

    /// How many nodes are in the set.
    pub fn count(&self) -> usize {
        self.words.iter().map(|w| w.count_ones() as usize).sum()
    }

    pub(super) fn for_each(&self, f: impl FnMut(usize)) {
        simd::for_each_selected(self.words.len() * 64, &self.words, f);
    }

    /// Add `bits`, whose bit 0 is node `first`. Bits past the end are dropped.
    fn add(&mut self, first: usize, bits: &[u64]) {
        let (at, shift) = (first / 64, first % 64);
        for (i, &b) in bits.iter().enumerate() {
            if let Some(w) = self.words.get_mut(at + i) {
                *w |= b << shift;
            }
            if shift > 0 {
                if let Some(w) = self.words.get_mut(at + i + 1) {
                    *w |= b >> (64 - shift);
                }
            }
        }
    }

    /// The `n` bits from node `first` on, both in this set and in `present`.
    fn slice(&self, first: usize, n: usize, present: &[u64]) -> Vec<u64> {
        let (at, shift) = (first / 64, first % 64);
        let word = |i: usize| self.words.get(i).copied().unwrap_or(0);
        let mut out: Vec<u64> = (0..simd::mask_words(n))
            .map(|i| {
                let high = if shift > 0 { word(at + i + 1) << (64 - shift) } else { 0 };
                (word(at + i) >> shift | high) & present.get(i).copied().unwrap_or(0)
            })
            .collect();
        if let (Some(last), true) = (out.last_mut(), !n.is_multiple_of(64)) {
            *last &= (1 << (n % 64)) - 1;
        }
        out
    }
}

/// `variable.property <op> constant`.
struct Test {
    property: String,
    op: CmpOp,
    constant: PropertyValue,
}

/// A predicate, as far as columns can decide it.
pub(super) struct ColumnFilter {
    tests: Vec<Test>,
    /// Whether the tests are the whole predicate, so passing them all passes it.
    complete: bool,
}

impl ColumnFilter {
    /// `None` when no part of `predicate` is a test the kernels can run, or
    /// some part of it could raise an error.
    pub(super) fn compile(predicate: &Expression, variable: &str) -> Option<Self> {
        let mut filter = Self { tests: Vec::new(), complete: true };
        filter.add(predicate, variable).then_some(())?;
        (!filter.tests.is_empty()).then_some(filter)
    }

    /// Take `e`, one side of the `AND`s at the top. False when it could fail.
    fn add(&mut self, e: &Expression, variable: &str) -> bool {
        if let Expression::Binary { left, op: BinaryOp::And, right } = e {
            return self.add(left, variable) && self.add(right, variable);
        }
        match test_of(e, variable) {
            Some(test) => self.tests.push(test),
            None => self.complete = false,
        }
        cannot_fail(e, variable)
    }

    /// Decide what the columns can about nodes `0..=last`.
    pub(super) fn run(&self, store: &GraphStore, last: NodeId) -> Option<Decided> {
        let words = last.as_u64() as usize / 64 + 1;
        let mut passed = Decided { pass: RowMask::empty(words), fail: RowMask::empty(words) };
        let (mut complete, mut ran) = (self.complete, false);
        for test in &self.tests {
            let Some((pass, fail)) = test.run(store, words) else {
                complete = false;
                continue;
            };
            for (w, f) in passed.fail.words.iter_mut().zip(&fail.words) {
                *w |= f;
            }
            if ran {
                for (w, p) in passed.pass.words.iter_mut().zip(&pass.words) {
                    *w &= p;
                }
            } else {
                passed.pass = pass;
            }
            ran = true;
        }
        if !complete {
            passed.pass = RowMask::empty(words);
        }
        ran.then_some(passed)
    }
}

/// What the columns said about each node. In neither set: undecided.
pub(super) struct Decided {
    pass: RowMask,
    fail: RowMask,
}

impl Decided {
    pub(super) fn verdict(&self, id: NodeId) -> Option<bool> {
        let id = id.as_u64() as usize;
        if self.fail.contains(id) {
            Some(false)
        } else {
            self.pass.contains(id).then_some(true)
        }
    }

    /// Split `rows` into those that pass and those the row filter has to test.
    pub(super) fn split(&self, rows: &RowMask) -> (RowMask, RowMask) {
        let with = |f: fn(u64, u64, u64) -> u64| RowMask {
            words: (rows.words.iter().zip(&self.pass.words).zip(&self.fail.words))
                .map(|((&r, &p), &x)| f(r, p, x))
                .collect(),
        };
        (with(|r, p, _| r & p), with(|r, p, x| r & !p & !x))
    }
}

impl Test {
    /// The nodes that pass and the nodes that fail, among those the column has
    /// a value for. `None` when it is not a dense column of a type the kernels
    /// compare with this constant exactly as the row filter would.
    fn run(&self, store: &GraphStore, words: usize) -> Option<(RowMask, RowMask)> {
        let column = store.node_columns.get_column(&self.property)?;
        let (mut pass, mut present) = (RowMask::empty(words), RowMask::empty(words));
        match (&self.constant, column) {
            (PropertyValue::Integer(k), Column::Int(_)) => {
                column
                    .for_each_dense_i64_block(|first, values, has| {
                        pass.add(first, &simd::filter_i64(values, has, self.op, *k));
                        present.add(first, has);
                    })
                    .then_some(())?;
            }
            (constant, Column::Float(_)) => {
                let k = match constant {
                    PropertyValue::Float(k) => *k,
                    PropertyValue::Integer(k) if k.unsigned_abs() <= EXACT_IN_F64 as u64 => *k as f64,
                    _ => return None,
                };
                let (first, values, has) = column.dense_f64()?;
                pass.add(first, &simd::filter_f64(values, has, self.op, k));
                present.add(first, has);
            }
            _ => return None,
        }
        for (p, w) in present.words.iter_mut().zip(&pass.words) {
            *p &= !w;
        }
        Some((pass, present))
    }
}

fn test_of(e: &Expression, variable: &str) -> Option<Test> {
    let Expression::Binary { left, op, right } = e else {
        return None;
    };
    let op = match op {
        BinaryOp::Eq => CmpOp::Eq,
        BinaryOp::Ne => CmpOp::Ne,
        BinaryOp::Lt => CmpOp::Lt,
        BinaryOp::Le => CmpOp::Le,
        BinaryOp::Gt => CmpOp::Gt,
        BinaryOp::Ge => CmpOp::Ge,
        _ => return None,
    };
    let (property, op, constant) = match (&**left, &**right) {
        (Expression::Property { variable: v, property }, Expression::Literal(k)) if v == variable => (property, op, k),
        // `5 < n.x` is `n.x > 5`.
        (Expression::Literal(k), Expression::Property { variable: v, property }) if v == variable => {
            let flipped = match op {
                CmpOp::Lt => CmpOp::Gt,
                CmpOp::Le => CmpOp::Ge,
                CmpOp::Gt => CmpOp::Lt,
                CmpOp::Ge => CmpOp::Le,
                same => same,
            };
            (property, flipped, k)
        }
        _ => return None,
    };
    matches!(constant, PropertyValue::Integer(_))
        .then_some(())
        .or(matches!(constant, PropertyValue::Float(k) if !k.is_nan()).then_some(()))?;
    Some(Test { property: property.clone(), op, constant: constant.clone() })
}

/// Whether evaluating `e` for a node bound to `variable` always gives true,
/// false or null. Anything not known to is taken to be able to fail.
fn cannot_fail(e: &Expression, variable: &str) -> bool {
    let value = |e: &Expression| match e {
        Expression::Literal(_) => true,
        Expression::Property { variable: v, .. } => v == variable,
        _ => false,
    };
    match e {
        Expression::Binary { left, op, right } => match op {
            BinaryOp::And | BinaryOp::Or => cannot_fail(left, variable) && cannot_fail(right, variable),
            BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => {
                value(left) && value(right)
            }
            _ => false,
        },
        Expression::Unary { op: UnaryOp::Not, expr } => cannot_fail(expr, variable),
        Expression::Unary { op: UnaryOp::IsNull | UnaryOp::IsNotNull, expr } => value(expr),
        _ => false,
    }
}

/// One aggregate the columns can answer.
pub(super) enum ColumnAggregate<'a> {
    /// `count(*)`, or `count(n)` of the scanned node.
    Rows,
    /// `count`, `sum`, `avg`, `min` or `max` of a property.
    Of(&'a AggregateType, &'a str),
}

/// The scanned variable `aggregates` read, if any, and each as a column
/// aggregate. `None` unless every one of them is.
pub(super) fn column_aggregates<'a>(
    aggregates: &'a [AggregateFunction],
    store: &GraphStore,
) -> Option<(Option<&'a str>, Vec<ColumnAggregate<'a>>)> {
    use AggregateType::{Avg, Count, Max, Min, Sum};
    let mut variable = None;
    let mut out = Vec::with_capacity(aggregates.len());
    for a in aggregates {
        if a.distinct || a.percentile.is_some() || !matches!(a.func, Count | Sum | Avg | Min | Max) {
            return None;
        }
        let (read, aggregate) = match &a.expr {
            Expression::Literal(k) if a.func == Count && !k.is_null() => (None, ColumnAggregate::Rows),
            Expression::Variable(v) if a.func == Count => (Some(v), ColumnAggregate::Rows),
            Expression::Property { variable: v, property } => {
                let column = store.node_columns.get_column(property)?;
                if !matches!(column, Column::Int(_) | Column::Float(_)) || !column.is_dense() {
                    return None;
                }
                (Some(v), ColumnAggregate::Of(&a.func, property))
            }
            _ => return None,
        };
        if let Some(v) = read {
            if *variable.get_or_insert(v.as_str()) != v.as_str() {
                return None;
            }
        }
        out.push(aggregate);
    }
    Some((variable, out))
}

/// What an aggregate found in a column.
#[derive(Debug, Default)]
pub(super) struct Folded {
    pub(super) count: i64,
    /// The sum of an integer column, wrapped to 64 bits as the row path's is.
    pub(super) int_sum: Option<i64>,
    /// The sum as the row path adds it up in `f64`: one row at a time.
    pub(super) float_sum: f64,
    pub(super) min_max: Option<(PropertyValue, PropertyValue)>,
}

/// Fold `property` over `rows`. `None` when the answer needs the row path: a
/// row's value is in row storage only, or it is a float extreme (`NaN`, or a
/// zero, which has two signs) the kernels do not order as Cypher does.
pub(super) fn fold(store: &GraphStore, rows: &RowMask, func: &AggregateType, property: &str) -> Option<Folded> {
    let column = store.node_columns.get_column(property)?;
    let (sums, extremes) = (
        matches!(func, AggregateType::Sum | AggregateType::Avg),
        matches!(func, AggregateType::Min | AggregateType::Max),
    );
    let mut seen = RowMask::empty(rows.words.len());
    let mut out = Folded::default();
    if let Some((first, values, has)) = column.dense_f64() {
        let n = values.len();
        let mask = rows.slice(first, n, has);
        seen.add(first, &mask);
        out.count = simd::count(n, &mask) as i64;
        if sums {
            simd::for_each_selected(n, &mask, |i| out.float_sum += values[i]);
        }
        if extremes {
            if let Some((lo, hi)) = simd::min_max_f64(values, &mask) {
                let asked = if *func == AggregateType::Min { lo } else { hi };
                if asked.is_nan() || asked == 0.0 {
                    return None;
                }
                out.min_max = Some((PropertyValue::Float(lo), PropertyValue::Float(hi)));
            }
        }
    } else {
        // Whether every partial sum in `f64` is exact, whatever the order.
        let exact = column.int_min_max().is_none_or(|(lo, hi)| {
            let largest = lo.unsigned_abs().max(hi.unsigned_abs()) as u128;
            largest * rows.count() as u128 <= EXACT_IN_F64 as u128
        });
        let (mut sum, mut extreme) = (0i128, None::<(i64, i64)>);
        column
            .for_each_dense_i64_block(|first, values, has| {
                let n = values.len();
                let mask = rows.slice(first, n, has);
                seen.add(first, &mask);
                out.count += simd::count(n, &mask) as i64;
                if sums {
                    sum += simd::sum_i64(values, &mask);
                    if !exact {
                        simd::for_each_selected(n, &mask, |i| out.float_sum += values[i] as f64);
                    }
                }
                if extremes {
                    if let Some((lo, hi)) = simd::min_max_i64(values, &mask) {
                        extreme = Some(extreme.map_or((lo, hi), |(l, h)| (l.min(lo), h.max(hi))));
                    }
                }
            })
            .then_some(())?;
        if exact {
            out.float_sum = sum as f64;
        }
        out.int_sum = Some(sum as i64);
        out.min_max = extreme.map(|(lo, hi)| (PropertyValue::Integer(lo), PropertyValue::Integer(hi)));
    }

    // A row the column has no value for may still have one in row storage.
    let missing = RowMask { words: rows.words.iter().zip(&seen.words).map(|(r, s)| r & !s).collect() };
    let mut elsewhere = false;
    missing.for_each(|id| {
        elsewhere = elsewhere
            || store
                .get_node(NodeId::new(id as u64))
                .is_some_and(|n| n.get_property(property).is_some_and(|v| !v.is_null()));
    });
    (!elsewhere).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Moving bits between a column's base and node ids, against one bit at a
    /// time, for every alignment and for lengths around a word.
    #[test]
    fn bits_shift_between_a_column_and_node_ids() {
        let present: Vec<u64> = vec![0xDEAD_BEEF_0123_4567, 0x8000_0000_0000_0001, 0xFFFF_0000_FFFF_0000];
        for first in (0..130).chain([1000]) {
            for n in [1, 63, 64, 65, 128, 150, 192] {
                let bits: Vec<u64> = RowMask { words: vec![u64::MAX; 40] }.slice(first, n, &present);
                let mut ids = RowMask::empty(40);
                ids.add(first, &bits);
                for i in 0..192 {
                    let want = i < n && present[i / 64] >> (i % 64) & 1 == 1;
                    assert_eq!(ids.contains(first + i), want, "first {first}, n {n}, bit {i}");
                }
                assert_eq!(ids.slice(first, n, &present), bits, "first {first}, n {n}");
                assert_eq!(ids.count(), simd::count(n, &bits));
            }
        }
    }

    #[test]
    fn bits_past_the_last_node_are_dropped() {
        let mut ids = RowMask::empty(1);
        ids.add(60, &[u64::MAX, u64::MAX]);
        assert_eq!(ids.count(), 4);
    }
}

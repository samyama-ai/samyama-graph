//! Physical operators for query execution using the Volcano iterator model.
//!
//! # Volcano Iterator Model (ADR-007)
//!
//! The Volcano model (Goetz Graefe, 1990s) is the dominant query execution paradigm in
//! relational and graph databases. Each operator implements a `next()` method that returns
//! one record at a time, pulling from child operators on demand. This creates a pipeline
//! where data flows from leaf operators (scans) up through filters, joins, and projections
//! to the root operator that produces final results.
//!
//! # Physical Operators
//!
//! | Operator | Description |
//! |---|---|
//! | `NodeScanOperator` | Scans all nodes matching a label (like a table scan in SQL) |
//! | `IndexScanOperator` | Uses a B-tree index to find nodes matching a predicate |
//! | `FilterOperator` | Evaluates a WHERE predicate, discarding non-matching records |
//! | `ExpandOperator` | Traverses edges from bound nodes to discover neighbors (graph-native; no SQL equivalent without expensive JOINs) |
//! | `ExpandIntoOperator` | Checks if an edge exists between two already-bound nodes (a semi-join) |
//! | `ProjectOperator` | Evaluates RETURN expressions, materializing `NodeRef` → `Node` for output |
//! | `LimitOperator` / `SkipOperator` | LIMIT and SKIP clauses |
//! | `SortOperator` | ORDER BY with multi-key comparison |
//! | `AggregateOperator` | GROUP BY + aggregation functions (count, sum, avg, min, max, collect) |
//! | `JoinOperator` | Hash join for multi-pattern MATCH queries |
//! | `LeftOuterJoinOperator` | For OPTIONAL MATCH (preserves unmatched left rows with NULLs) |
//! | `CartesianProductOperator` | Cross product for disconnected patterns |
//! | `UnwindOperator` | Expands arrays into individual rows |
//! | `MergeOperator` | MERGE (upsert): CREATE if not exists, otherwise match |
//! | `ShortestPathOperator` | BFS/Dijkstra for `shortestPath()` function |
//! | `VectorSearchOperator` | HNSW approximate nearest neighbor search |
//! | `AlgorithmOperator` | Runs graph algorithms (PageRank, WCC, SCC, etc.) |
//! | DDL operators | `CreateIndex`, `DropIndex`, `CreateConstraint`, `ShowIndexes`, etc. |
//!
//! # Expression Evaluation
//!
//! The `eval_expression()` function recursively evaluates AST expressions against a record.
//! It handles property access (`n.name`), arithmetic (`a + b`), comparisons (`a > b`),
//! boolean logic (`AND`/`OR`/`NOT`), function calls (`toUpper()`, `count()`), CASE
//! expressions, list operations, and more.
//!
//! # Type Coercion and NULL Propagation
//!
//! Integer/Float automatic promotion (widening), String concatenation via `+`, and NULL
//! propagation following three-valued logic: any operation involving NULL returns NULL,
//! except `IS NULL` / `IS NOT NULL`.
//!
//! # Late Materialization
//!
//! Operators work with `Value::NodeRef(id)` instead of full `Value::Node(id, clone)`.
//! Property access goes through `resolve_property()`, which looks up the property from
//! the [`GraphStore`] on demand. Full materialization only happens at `ProjectOperator`
//! when the query returns a node variable. See ADR-012.
//!
//! # Metaheuristic Optimization Solvers
//!
//! `AlgorithmOperator` integrates 16 solvers from `samyama-optimization` (Jaya, Rao,
//! TLBO, Firefly, Cuckoo, GWO, GA, SA, Bat, ABC, GSA, NSGA2, MOTLBO, HS, FPA) for
//! solving continuous optimization problems within graph queries.
//!
//! # Rust Patterns
//!
//! - `Box<dyn PhysicalOperator>` — dynamic dispatch via trait objects for operator trees
//! - `&GraphStore` — lifetime-bounded borrow of the graph during execution
//! - `HashMap` — build phase of hash joins in `JoinOperator`
//! - `BTreeSet` — sorted unique results where ordering matters

use std::sync::Arc;
use crate::query::executor::column_kernels::{
    self, column_aggregates, worth_it, ColumnAggregate, ColumnFilter, Decided, RowMask, ROWS_BEFORE_KERNELS,
};
use crate::query::executor::record::PropertyCursor;
use crate::graph::{GraphStore, Label, NodeId, EdgeType};
use crate::query::ast::{Expression, BinaryOp, UnaryOp, Direction, Pattern};
use crate::query::executor::{ExecutionError, ExecutionResult, Record, Value, RecordBatch};
use crate::graph::PropertyValue;
use std::collections::{BTreeSet, HashMap, HashSet};
use rayon::prelude::*;
use samyama_optimization::common::{
    duration_ms, gap_to_best_known, is_feasible, MultiObjectiveProblem, Problem, SolverConfig,
};
use samyama_optimization::budget::{Budget, Budgeted, StopReason};
use samyama_optimization::constraints::{Constrained, ConstraintHandling};
use samyama_optimization::algorithms::{JayaSolver, RaoSolver, RaoVariant, TLBOSolver, FireflySolver, CuckooSolver, GWOSolver, GASolver, SASolver, BatSolver, ABCSolver, GSASolver, NSGA2Solver, MOTLBOSolver, HSSolver, FPASolver, PSOSolver, DESolver, BMRSolver, BWRSolver, BMWRSolver, QOJayaSolver, SAMPJayaSolver, EHRJayaSolver, ITLBOSolver, GOTLBOSolver, QORaoSolver, SAPHRSolver, LSHADESolver, SPEA2Solver, MOEADSolver, CMAESSolver, MOBMWRSolver, MOBMWRVariant, MORaoDESolver};
use ndarray::Array1;

/// A store error on a write path, classified for the caller (#1483).
///
/// A quota breach is the caller asking for more than they are allowed, not the
/// database failing, so it gets `ClientError.Statement.QuotaExceeded` rather
/// than the generic `DatabaseError.Statement.GraphAccessFailed`. The
/// distinction is one clients act on: a caller that treats `DatabaseError` as
/// transient retries a quota breach forever, and one that surfaces it as "the
/// database is broken" pages somebody for a configuration limit. The same
/// reasoning already classifies the row budget (`ROW_BUDGET_EXCEEDED`), and two
/// resource limits must not be classified two different ways.
///
/// Everything else keeps the class it had.
/// The node a `CREATE` updates instead of making a new one, when a key it
/// gives is held under a unique constraint declared
/// `OPTIONS {onDuplicate: 'update'}` (#2176). The update is applied here --
/// labels added, properties set, each a new version of the node -- and the
/// node returned for the caller to bind. `None`: create as usual.
fn create_as_update(
    store: &mut GraphStore,
    tenant_id: &str,
    labels: &[Label],
    literal: &HashMap<String, PropertyValue>,
    evaluated: &HashMap<String, PropertyValue>,
) -> ExecutionResult<Option<NodeId>> {
    let properties = || literal.iter().chain(evaluated.iter());
    let target = store
        .upsert_target(labels, properties())
        .map_err(|e| ExecutionError::GraphError(e.to_string()))?;
    if let Some(node_id) = target {
        store
            .upsert_node(tenant_id, node_id, labels, properties())
            .map_err(|e| ExecutionError::GraphError(e.to_string()))?;
    }
    Ok(target)
}

fn write_error(e: crate::graph::GraphError) -> ExecutionError {
    if matches!(e, crate::graph::GraphError::QuotaExceeded(_)) {
        return ExecutionError::Coded {
            code: crate::query::error_code::QUOTA_EXCEEDED,
            message: e.to_string(),
        };
    }
    ExecutionError::GraphError(e.to_string())
}

// Thread-local query deadline for cooperative timeout inside operator materialization loops.
// Set by QueryExecutor before execution, checked by JoinOperator/AggregateOperator/SortOperator.
thread_local! {
    static QUERY_DEADLINE: std::cell::Cell<Option<std::time::Instant>> = const { std::cell::Cell::new(None) };
}

/// Set the query deadline for the current thread (called by QueryExecutor)
pub fn set_query_deadline(deadline: Option<std::time::Instant>) {
    QUERY_DEADLINE.with(|d| d.set(deadline));
}

/// Check if the query deadline has been exceeded; returns Err if so.
///
/// Also stops an algorithm call that was cancelled (`POST
/// /api/algorithms/running/{id}/cancel`, #1693): every loop that already
/// checks the deadline then honours a cancel too, with no second check to
/// forget. Outside an algorithm call nothing is ever cancelled.
pub(crate) fn check_deadline() -> ExecutionResult<()> {
    if crate::query::running::cancelled() {
        return Err(ExecutionError::RuntimeError(CANCELLED.to_string()));
    }
    QUERY_DEADLINE.with(|d| {
        if let Some(deadline) = d.get() {
            if std::time::Instant::now() > deadline {
                return Err(ExecutionError::RuntimeError("Query timed out".to_string()));
            }
        }
        Ok(())
    })
}

/// The message a cancelled algorithm call fails with, ahead of how far it got.
const CANCELLED: &str = "Query cancelled";

/// Reports a long algorithm's progress and stops it at the query deadline or
/// on a cancel request (ALGO-12, #1693).
///
/// An algorithm runs inside one call, so without this the deadline was only
/// looked at once that call returned: `algo.pageRank` on a large graph ran
/// every iteration however long they took, and the query reported
/// `Query timed out` only afterwards, if at all. Checked between steps, on the
/// executor's thread, which is where the deadline is set and where the call is
/// registered in `query::running` -- so each step is also what
/// `GET /api/algorithms/running` shows, and where a cancel takes effect.
struct QueryProgress(&'static str);

/// Reading the store into the algorithm's view; counts nodes.
const VIEW_PROGRESS: QueryProgress = QueryProgress(crate::query::running::phase::BUILDING_VIEW);
/// The algorithm's own loop; counts its iterations or sweeps.
const RUN_PROGRESS: QueryProgress = QueryProgress(crate::query::running::phase::RUNNING);

impl crate::algo::Progress for QueryProgress {
    fn step(&self, done: usize, total: usize) -> bool {
        if crate::query::running::report(self.0, done, total) {
            return false;
        }
        check_deadline().is_ok()
    }
}

/// Why an algorithm stopped early, as its error says: cancelled when a cancel
/// was requested, otherwise the deadline.
fn stop_reason() -> &'static str {
    if crate::query::running::cancelled() {
        CANCELLED
    } else {
        "Query timed out"
    }
}

/// The error for a procedure whose loop was told to stop: `Query timed out` or
/// `Query cancelled`, as everywhere else.
pub(crate) fn stopped_error() -> ExecutionError {
    ExecutionError::RuntimeError(stop_reason().to_string())
}

/// The error for an algorithm the deadline or a cancel stopped: `Query timed
/// out` (the deadline's message everywhere else) or `Query cancelled`, and how
/// far it got, in the algorithm's own `unit`.
fn algorithm_stopped(call: &str, unit: &str, stopped: crate::algo::Stopped) -> ExecutionError {
    ExecutionError::RuntimeError(format!(
        "{}: {call} stopped after {} of {} {unit}",
        stop_reason(),
        stopped.done,
        stopped.total
    ))
}

/// Extract node ID from a Value for identity comparison
fn node_id_of(v: &Value) -> Option<NodeId> {
    match v {
        Value::NodeRef(id) | Value::Node(id, _) => Some(*id),
        _ => None,
    }
}


/// Cypher equality with three-valued logic, for values that may contain null.
///
/// `None` means *unknown*. The rule is not "any null makes it null": a
/// definitive difference wins over an unknown one, because two lists that
/// differ in length or in a known element are unequal whatever the nulls say.
///
/// ```text
/// [1]        = [null]      -> null    (might be equal, cannot tell)
/// [1, null]  = [1, 2]      -> null
/// [1, null]  = [2, 3]      -> false   (the first pair settles it)
/// [1]        = [1, null]   -> false   (lengths differ)
/// [null]     = [null]      -> null
/// ```
///
/// Scalar nulls are handled by the caller's existing three-valued guard; this
/// is only reached for values that are not themselves null, which is why a
/// bare `Null` here can only appear *inside* a list or map.
fn cypher_equals(a: &PropertyValue, b: &PropertyValue) -> Option<bool> {
    a.cypher_eq(b)
}

/// A hash-join key that pairs exactly when `cypher_equals` answers `Some(true)`.
///
/// A join keyed on a value cannot reuse `PropertyValue`'s `Hash`, and the gap is
/// not cosmetic. `Hash` tags `Integer` 1 and `Float` 2 and hashes the float's
/// bits, while `cypher_equals` answers `1 = 1.0` with `Some(true)` (#860). Put
/// those two together in a hash join and the pair the `WHERE` would keep lands
/// in two buckets and is silently lost -- a wrong answer that looks like an
/// honest "no match" (#1822).
///
/// `None` means "this value can never pair", which covers every case where
/// `cypher_equals` declines to answer `Some(true)`:
///
///   - **Null.** `null = null` is null, not true. A row keyed on a missing
///     property must not pair with another missing one. The variable-identity
///     join never meets this, because a bound variable is never null.
///   - **NaN.** `Float(NaN) == Float(NaN)` is false, so a NaN cannot pair even
///     with itself.
///   - **A list or map holding either**, at any depth, because `cypher_equals`
///     propagates the unknown outward and returns `None`.
///
/// Not yet invoked outside its own tests: the operator that will hash on it and
/// the planner rule that will choose it are the rest of #1822. It lands first,
/// and alone, because the key is the part that can be wrong without anything
/// failing — a join that buckets `5` apart from `5.0` returns fewer rows and
/// no error — so it is worth reviewing on its own, against the equality it has
/// to mirror, before an operator is built on top of it.
#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum JoinKey {
    /// Every number that is exactly an integer, whichever variant carried it,
    /// so `5` and `5.0` share a bucket. Compared as `i64` rather than through
    /// `as f64` for the same reason `cypher_equals` does: above 2^53 the float
    /// conversion loses bits.
    Int(i64),
    /// A float with a fractional part, or one outside `i64`'s range. Keyed on
    /// its bits, which is sound here because any float that *could* equal an
    /// integer took the `Int` arm above.
    Float(u64),
    Str(String),
    Bool(bool),
    List(Vec<JoinKey>),
    /// Keys sorted, so two maps written in different orders agree.
    Map(Vec<(String, JoinKey)>),
    /// Everything `cypher_equals` settles with the derived `PartialEq`: dates,
    /// times, vectors. Rendered rather than held, so one representation is one
    /// key without this enum having to mirror every variant.
    Opaque(String),
}

/// The join key for one value, or `None` if it can never pair.
#[allow(dead_code)]
pub(crate) fn join_key_of(v: &PropertyValue) -> Option<JoinKey> {
    use PropertyValue::*;
    match v {
        Null => None,
        Integer(i) => Some(JoinKey::Int(*i)),
        Float(f) => {
            if f.is_nan() {
                // Cannot equal itself, so it cannot pair.
                None
            } else if f.is_finite()
                && f.fract() == 0.0
                && *f >= i64::MIN as f64
                && *f <= i64::MAX as f64
            {
                // The exact arm `cypher_equals` uses for Integer/Float.
                Some(JoinKey::Int(*f as i64))
            } else {
                Some(JoinKey::Float(f.to_bits()))
            }
        }
        String(s) => Some(JoinKey::Str(s.clone())),
        Boolean(b) => Some(JoinKey::Bool(*b)),
        Array(items) => {
            // A null anywhere inside makes the whole comparison unknown.
            let parts: Option<Vec<JoinKey>> = items.iter().map(join_key_of).collect();
            parts.map(JoinKey::List)
        }
        Map(entries) => {
            let mut parts: Vec<(std::string::String, JoinKey)> = Vec::with_capacity(entries.len());
            for (k, val) in entries {
                parts.push((k.clone(), join_key_of(val)?));
            }
            parts.sort_by(|a, b| a.0.cmp(&b.0));
            Some(JoinKey::Map(parts))
        }
        other => Some(JoinKey::Opaque(format!("{other:?}"))),
    }
}

#[cfg(test)]
mod join_key_tests {
    use super::{cypher_equals, join_key_of};
    use crate::graph::PropertyValue as P;

    /// Values chosen to reach every arm of `cypher_equals`, including the ones
    /// that make it answer something other than `Some(true)`.
    fn matrix() -> Vec<P> {
        vec![
            P::Null,
            P::Integer(0),
            P::Integer(5),
            P::Integer(-5),
            P::Integer(i64::MAX),
            P::Float(5.0),
            P::Float(-5.0),
            P::Float(5.5),
            P::Float(0.0),
            P::Float(f64::NAN),
            P::Float(f64::INFINITY),
            // Beyond 2^53, where `as f64` would lose bits and an integer
            // comparison must not.
            P::Float(9007199254740993.0),
            P::Integer(9007199254740993),
            P::String("5".into()),
            P::String("".into()),
            P::Boolean(true),
            P::Boolean(false),
            P::Array(vec![P::Integer(1), P::Integer(2)]),
            P::Array(vec![P::Integer(1), P::Float(2.0)]),
            P::Array(vec![P::Integer(1)]),
            P::Array(vec![P::Integer(1), P::Null]),
        ]
    }

    /// The whole contract, over every ordered pair: two values share a join key
    /// **iff** `cypher_equals` says they are equal.
    ///
    /// This is the test that matters. The hazard #1822 names is a hash join
    /// bucketing `5` and `5.0` apart and losing a pair the filter keeps, and
    /// the only way to be sure the key does not do that is to check it against
    /// the engine's own equality over values that reach every arm.
    #[test]
    fn two_values_share_a_key_exactly_when_cypher_equals_them() {
        let vals = matrix();
        for a in &vals {
            for b in &vals {
                let equal = cypher_equals(a, b) == Some(true);
                let ka = join_key_of(a);
                let kb = join_key_of(b);
                let same_key = match (&ka, &kb) {
                    (Some(x), Some(y)) => x == y,
                    // No key on either side means no pair, which is the only
                    // correct outcome when `=` is not `Some(true)`.
                    _ => false,
                };
                assert_eq!(
                    same_key, equal,
                    "key agreement broke for {a:?} vs {b:?}: \
                     cypher_equals={:?} keys={ka:?} / {kb:?}",
                    cypher_equals(a, b)
                );
            }
        }
    }

    /// The specific pair the issue names, called out so a failure says which
    /// bug came back.
    #[test]
    fn an_integer_and_an_integral_float_share_one_key() {
        assert_eq!(join_key_of(&P::Integer(5)), join_key_of(&P::Float(5.0)));
        assert_ne!(join_key_of(&P::Integer(5)), join_key_of(&P::Float(5.5)));
    }

    /// Nothing that `cypher_equals` leaves unknown may carry a key, because a
    /// key is a licence to pair.
    #[test]
    fn nothing_unknown_carries_a_key() {
        assert_eq!(join_key_of(&P::Null), None, "null must not pair with null");
        assert_eq!(join_key_of(&P::Float(f64::NAN)), None, "NaN cannot equal itself");
        assert_eq!(
            join_key_of(&P::Array(vec![P::Integer(1), P::Null])),
            None,
            "a null inside a list makes the comparison unknown"
        );
        let mut m = std::collections::HashMap::new();
        m.insert("k".to_string(), P::Null);
        assert_eq!(join_key_of(&P::Map(m)), None, "a null inside a map likewise");
    }

    /// Two maps written in different orders are one key.
    #[test]
    fn map_key_order_does_not_change_the_key() {
        let mut a = std::collections::HashMap::new();
        a.insert("x".to_string(), P::Integer(1));
        a.insert("y".to_string(), P::Integer(2));
        let mut b = std::collections::HashMap::new();
        b.insert("y".to_string(), P::Integer(2));
        b.insert("x".to_string(), P::Integer(1));
        assert_eq!(join_key_of(&P::Map(a)), join_key_of(&P::Map(b)));
    }

    /// Above 2^53 an `as f64` round trip loses bits, so the integer arm must do
    /// the comparison -- the same reason `cypher_equals` does it that way.
    #[test]
    fn large_integers_keep_their_precision() {
        let i = P::Integer(9007199254740993);
        let f = P::Float(9007199254740993.0);
        // Whatever cypher_equals answers here, the keys must agree with it.
        let equal = cypher_equals(&i, &f) == Some(true);
        assert_eq!(join_key_of(&i) == join_key_of(&f), equal);
    }
}

/// The instant "now" means for the duration of one statement.
///
/// Cypher fixes the clock **once per query**, not once per call. Without that,
/// `duration.inSeconds(datetime(), datetime())` returns `PT0.00000016S` -- the
/// two calls land microseconds apart -- where the TCK requires exactly `PT0S`.
///
/// It is not only a test artefact. `WHERE n.created < datetime() AND
/// n.expires > datetime()` should test one instant against both bounds, and a
/// row arriving between the two reads is judged against a moving target.
///
/// A thread-local rather than a parameter because `eval_function` is reached
/// from many operators and threading a clock through all of them would be a
/// large change for a small need. Set by `QueryExecutor::execute` at the start
/// of a statement and cleared by the guard on the way out, including on an
/// early return, so a stale value cannot leak into the next statement (#793).
/// Diagnostics a statement produced alongside its rows (#1149).
///
/// A notification never changes an answer. It reports that the engine made a
/// choice the query did not state, and that the choice was observable -- which
/// is the one thing a user cannot recover from the result set.
///
/// Collected in a thread-local rather than threaded through `RecordBatch`
/// because 35 sites construct that struct literally, and a field none of them
/// set would be 35 edits to carry one bool. Reset at statement start, exactly
/// like `statement_clock` above; read by the transport after `execute` returns.
pub(crate) mod notifications {
    use std::cell::RefCell;

    /// One diagnostic. Shaped after the GQL status object: a code a client can
    /// match on, and a description a human can read.
    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
    pub struct Notification {
        pub code: &'static str,
        pub severity: &'static str,
        pub title: &'static str,
        pub description: String,
    }

    thread_local! {
        static PENDING: RefCell<Vec<Notification>> = const { RefCell::new(Vec::new()) };
    }

    /// Start a statement. Clears whatever the previous one on this thread left.
    pub fn begin() {
        PENDING.with(|p| p.borrow_mut().clear());
    }

    /// Record a diagnostic, unless an identical one is already pending.
    ///
    /// De-duplicated because the emitting site sits inside an expansion loop:
    /// one pattern over a dense graph would otherwise report the same fact
    /// thousands of times and bury the result it is annotating.
    pub fn emit(n: Notification) {
        PENDING.with(|p| {
            let mut v = p.borrow_mut();
            if !v.contains(&n) {
                v.push(n);
            }
        });
    }

    /// Everything this statement recorded.
    pub fn take() -> Vec<Notification> {
        PENDING.with(|p| std::mem::take(&mut *p.borrow_mut()))
    }

    /// The path mode was not written down, and it changed the answer.
    pub const PATH_MODE_AFFECTS_RESULT: &str =
        "Samyama.Notification.Statement.PathModeAffectsResult";
}

pub(crate) mod statement_clock {
    use std::cell::Cell;

    thread_local! {
        static NOW: Cell<Option<i64>> = const { Cell::new(None) };
    }

    /// Fix "now" for this statement. The returned guard clears it on drop.
    pub fn begin() -> Guard {
        NOW.with(|c| c.set(Some(chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0))));
        Guard
    }

    /// The statement's instant, or the wall clock when no statement is active
    /// -- a direct `eval_function` call from a test, for instance.
    pub fn now() -> chrono::DateTime<chrono::Utc> {
        match NOW.with(|c| c.get()) {
            Some(n) => chrono::DateTime::from_timestamp_nanos(n),
            None => chrono::Utc::now(),
        }
    }

    pub struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            NOW.with(|c| c.set(None));
        }
    }
}

/// The random source `rand()` and `randomUUID()` draw from (ML-08, #1747).
///
/// Unseeded, each call draws from the thread's generator, as before. Seeded --
/// `POST /api/query/export` with `seed` -- the statement draws from one
/// generator built from that seed, so the same query over the same graph with
/// the same seed returns the same rows, byte for byte. Without that, a dataset
/// sampled with `WHERE rand() < 0.1` could never be rebuilt.
///
/// Thread-local, like `statement_clock`: a statement runs on one thread, and a
/// filter that calls `rand()` is never split across threads (see
/// `FilterOperator::predicate_is_parallel`), so the draws come in row order.
/// The generator is `StdRng` from `rand` 0.8, whose stream is fixed for that
/// version; the export manifest records the engine version for that reason.
pub mod statement_rng {
    use rand::{rngs::StdRng, Rng, SeedableRng};
    use std::cell::RefCell;

    thread_local! {
        static RNG: RefCell<Option<StdRng>> = const { RefCell::new(None) };
    }

    /// Seed this thread's statement generator. The guard unseeds it on drop.
    pub fn seed(seed: u64) -> Guard {
        RNG.with(|r| *r.borrow_mut() = Some(StdRng::seed_from_u64(seed)));
        Guard
    }

    /// The next `rand()` value in `[0, 1)`.
    pub fn next_f64() -> f64 {
        RNG.with(|r| match r.borrow_mut().as_mut() {
            Some(g) => g.gen::<f64>(),
            None => rand::thread_rng().gen::<f64>(),
        })
    }

    /// 128 random bits from the seeded generator, or `None` when unseeded.
    pub fn seeded_u128() -> Option<u128> {
        RNG.with(|r| r.borrow_mut().as_mut().map(|g| g.gen::<u128>()))
    }

    pub struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            RNG.with(|r| *r.borrow_mut() = None);
        }
    }
}


/// Physical operator trait - all operators implement this
/// Drain a pass-through operator's input **mutably**, once, and replace it with
/// the rows it produced.
///
/// A pass-through operator's default `next_mut` delegates to `next`, which
/// reads its input read-only -- so any write beneath it refuses outright with
/// "requires mutable store access". That defect has now been fixed four times
/// on different operators (#622 barriers, #624 joins, #649 SKIP and LIMIT, #866
/// SORT and FILTER), each time for the ones a failing query happened to name.
///
/// This is the shared body for the rest. Draining first is not merely
/// convenient: it lets each operator keep its single `next` implementation
/// instead of growing a second, mutable copy of its own logic -- which is the
/// duplication that produced most of this cycle's defects. It also matches
/// Cypher, where a write is eager anyway; and `next_mut` is only reached when
/// the query writes, so a read-only plan still streams (#870).
pub(crate) fn drain_input_for_write(
    input: &mut OperatorBox,
    store: &mut GraphStore,
    tenant_id: &str,
) -> ExecutionResult<()> {
    if input.is_materialized() {
        return Ok(());
    }
    let mut rows = Vec::new();
    while let Some(r) = input.next_mut(store, tenant_id)? {
        rows.push(r);
    }
    *input = Box::new(MaterializedOperator::new(rows));
    Ok(())
}

/// A relationship as a `Value::EdgeRef`: id, endpoints and type, and nothing
/// else. `None` when no relationship has the id.
///
/// `GraphStore::get_edge` builds an owned `Edge`, copying the type string and
/// the whole property map, and four sites called it to read these three
/// fields -- so a query that binds relationships and reads none of their
/// properties paid for all of them (#1190).
pub(crate) fn edge_ref(store: &GraphStore, id: crate::graph::EdgeId) -> Option<Value> {
    let (source, target) = store.get_edge_endpoints(id)?;
    let edge_type = store.get_edge_type(id)?;
    Some(Value::EdgeRef(id, source, target, edge_type))
}

/// A read an operator makes against the store each time it is pulled, so one
/// that can see what a write above it did for an earlier row (#2640).
#[derive(Debug)]
pub enum LiveRead<'a> {
    /// Rows from elsewhere (`UNWIND`, `LOAD CSV`): the reads beside this one
    /// are repeated per row.
    Rows,
    /// Nodes with `label` whose `property` equals `key`, from the index.
    Lookup {
        /// The indexed label.
        label: &'a Label,
        /// The indexed property.
        property: &'a str,
        /// The value looked up, evaluated per row.
        key: &'a Expression,
    },
    /// A walk along relationships, with what it tests at the far end.
    Edges {
        /// The types followed; empty means any.
        types: &'a [String],
        /// Labels the far node must have.
        labels: &'a [Label],
        /// Properties compared during the walk.
        properties: Vec<&'a str>,
    },
    /// Everything below ran to completion before the first row came out.
    Drained,
}

pub trait PhysicalOperator: Send {
    /// Get the next record from this operator (read-only operations)
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>>;

    /// Try to push a result-cardinality hint down to scan operators so they
    /// can stop yielding once `n` rows are produced (early termination).
    ///
    /// Default returns `false` — meaning the operator either changes
    /// cardinality unpredictably (Filter, Sort, Distinct, Aggregate, Expand
    /// without selectivity info) or simply doesn't implement the hint.
    /// Pass-through operators (Project) override to forward the hint to
    /// their input. Scan operators (NodeScanOperator) override to set
    /// `early_limit`.
    ///
    /// Returns `true` if the hint was accepted somewhere in the subtree.
    /// The caller may still need to apply a `LimitOperator` on top — this
    /// hint is purely an optimization to avoid unnecessary work upstream.
    /// Whether this operator replays an already-computed set of rows.
    ///
    /// Used by `drain_input_for_write` to tell "I have already drained my
    /// input" from "I have not", without giving every pass-through operator a
    /// bookkeeping field of its own (#870).
    fn is_materialized(&self) -> bool {
        false
    }

    fn try_push_limit(&mut self, _n: usize) -> bool {
        false
    }

    /// Enable factorized bag-multiplicity tuple emission (#2596).
    fn enable_factorized_multiplicity(&mut self) -> bool {
        false
    }

    /// A soft form of `try_push_limit`: the consumer above will *probably*
    /// stop after about `n` rows, but cannot promise it (#593).
    ///
    /// `DISTINCT ... LIMIT n` is the case. `Distinct` may drop any number of
    /// duplicates, so it cannot tell a sort below that only `n` rows matter,
    /// but it will usually stop soon after `n`. An operator may use this to do
    /// less work up front, and must still produce every row if asked. Returns
    /// whether some operator took the hint. Pass-through operators forward it.
    fn hint_early_stop(&mut self, _n: usize) -> bool {
        false
    }

    /// Get the next batch of records (Vectorized Execution)
    /// Defaults to accumulating records from next()
    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        let mut records = Vec::with_capacity(batch_size);
        for _ in 0..batch_size {
            match self.next(store)? {
                Some(record) => records.push(record),
                None => break,
            }
        }
        if records.is_empty() {
            Ok(None)
        } else {
            Ok(Some(RecordBatch { records, columns: Vec::new(), plan_hash: None }))
        }
    }

    /// Get the next batch of records for mutating operations
    fn next_batch_mut(&mut self, store: &mut GraphStore, tenant_id: &str, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        let mut records = Vec::with_capacity(batch_size);
        for _ in 0..batch_size {
            match self.next_mut(store, tenant_id)? {
                Some(record) => records.push(record),
                None => break,
            }
        }
        if records.is_empty() {
            Ok(None)
        } else {
            Ok(Some(RecordBatch { records, columns: Vec::new(), plan_hash: None }))
        }
    }

    /// Get the next record from this operator (write operations that mutate the store)
    fn next_mut(&mut self, store: &mut GraphStore, _tenant_id: &str) -> ExecutionResult<Option<Record>> {
        // Default implementation calls the read-only version
        self.next(store)
    }

    /// Reset the operator to start from the beginning
    fn reset(&mut self);

    /// Work this operator did that its time and row counts do not show, as
    /// `(counter, value)` pairs, for PROFILE (#1970). Empty for an operator
    /// with nothing to add. Read when the operator first produces and when it
    /// finishes, like [`memory_bytes`](Self::memory_bytes).
    fn work(&self) -> Vec<(&'static str, u64)> {
        Vec::new()
    }

    /// Bytes this operator holds in rows it has buffered, or `None` for one
    /// that streams a row at a time (#2078).
    ///
    /// Read by PROFILE when the operator first produces and when it finishes.
    /// An estimate from a walk of the rows, so it has to stay cheap enough to
    /// call twice per operator per query.
    fn memory_bytes(&self) -> Option<usize> {
        None
    }

    /// Ask the operator to remember the most it buffers, for `memory_bytes`.
    ///
    /// Called by PROFILE when it wraps the plan, and only then: walking a
    /// buffer to size it is work an unprofiled query should not pay for. An
    /// operator that hands its whole buffer out in one batch is empty again by
    /// the time anyone outside could look, so it has to note the size itself.
    fn track_memory(&mut self) {}

    /// The predicate this operator filters on, if it is a filter.
    ///
    /// Exists so the planner can tell whether a filter it is about to add is
    /// the one already sitting underneath. `x AND x` is idempotent, so the
    /// second evaluation is pure cost -- ~130 ms on LDBC IC9, where the same
    /// compound predicate was evaluated 389,461 times twice over (#519).
    fn filter_predicate(&self) -> Option<&Expression> {
        None
    }

    /// What this operator reads from the store per pull, if the planner has to
    /// know it to keep a later write out of the answer. See [`LiveRead`].
    fn live_read(&self) -> Option<LiveRead<'_>> {
        None
    }

    /// Ask this operator to keep the value of `variable.property` it reads
    /// while deciding each row, so the consumer does not read it again (#593).
    ///
    /// `WHERE m.d < $x ... ORDER BY m.d` read `m.d` once in the filter and
    /// again for the sort key: 389,461 rows, 778,922 column reads on LDBC IC9.
    /// Returns whether this operator will offer the values; see
    /// `take_retained_reads`. The default keeps nothing.
    fn retain_property_reads(&mut self, _variable: &str, _property: &str) -> bool {
        false
    }

    /// The values kept for the batch the last `next_batch` returned: one entry
    /// per row, in row order, `None` where this operator did not read the
    /// value for that row. `None` when nothing was kept for that batch, and
    /// the caller then reads every value itself.
    fn take_retained_reads(&mut self) -> Option<Vec<Option<PropertyValue>>> {
        None
    }

    /// The operators this one pulls from, in the order `describe()` lists
    /// them.
    ///
    /// Defaults to none, which is right for every leaf (scans, DDL, static
    /// inputs). Operators that hold an input must override it, or a tree walk
    /// stops at them.
    ///
    /// This exists so a pass can rewrite the tree in place — `PROFILE` wraps
    /// every node to attribute wall-clock (`CH-PROFILE-01`), and it is the
    /// mutable counterpart of the children `describe()` already returns for
    /// EXPLAIN.
    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        Vec::new()
    }

    /// Confine this operator to a named subgraph (#337). Returns whether it
    /// can run inside one.
    ///
    /// `false` by default, so an operator nobody has reviewed for a view is
    /// refused rather than run over the whole graph: a scoped query fails
    /// closed. An operator that reads the graph itself (a scan, an expand)
    /// keeps the scope and enforces it; one that only reshapes rows its
    /// children produced returns `true` and does nothing. Called once per
    /// operator by [`restrict_plan_to_subgraph`], which also walks the
    /// children, so an implementation does not recurse.
    fn restrict_to_subgraph(&mut self, _scope: &SubgraphScopeRef) -> bool {
        false
    }

    /// Whether this operator can take over the `Filter` directly above it and
    /// test rows as it produces them (#1615). See [`fuse_scan_filters`].
    fn can_absorb_filter(&self) -> bool {
        false
    }

    /// Take over `filter`, which the caller has detached from this operator.
    /// Only called after `can_absorb_filter` said yes.
    fn absorb_filter(&mut self, _filter: FilterOperator) {
        unreachable!("absorb_filter on an operator that declined it")
    }

    /// Allow this operator to answer from whole columns (#1688). Asked of every
    /// operator of a plan that writes nothing, and of no other.
    fn use_column_kernels(&mut self) {}

    /// Every row this operator has left, at once, as the set of nodes it binds
    /// to `variable` (`None`: any name), for a consumer that needs no other
    /// column (#1688). `Ok(None)`, with nothing consumed, when it cannot say.
    fn select_rows(
        &mut self,
        _variable: Option<&str>,
        _store: &GraphStore,
    ) -> ExecutionResult<Option<RowMask>> {
        Ok(None)
    }

    /// If this is a `Filter` its input can absorb, hand the input back with
    /// the filter inside it; the caller puts it where the filter was.
    fn fuse_into_input(&mut self) -> Option<OperatorBox> {
        None
    }

    /// Rows this operator produced and consumed itself since the last call,
    /// on top of the ones it returned: a fused scan's every tested node, which
    /// unfused was the scan's output (#1615). The work meter (#1156) charges
    /// them, so fusion does not make a template's work look smaller than the
    /// scan it still does.
    fn take_internal_rows(&mut self) -> usize {
        0
    }

    /// Rows this operator is expected to produce, from the graph's statistics
    /// and its children's estimates in `children_mut` order (#1624).
    ///
    /// For PROFILE, to set an estimate beside each operator's actual count.
    /// The default is no estimate: an operator without a model says so rather
    /// than passing on a number that does not describe it. Operators that
    /// neither add nor drop rows opt in with [`pass_through_estimate`].
    fn estimate_rows(&self, _store: &GraphStore, _children: &[Option<f64>]) -> Option<f64> {
        None
    }

    /// Exclusive work cost of this operator in normalized row-work units (`ALGO-16`, `#2585`).
    /// Defaults to `own_rows` so ordinary scan/filter/expand operators keep identical costs,
    /// while path and `CALL algo.*` kernels report asymptotic traversal work even when
    /// returning a single path or summary row.
    fn estimate_self_work(&self, _store: &GraphStore, _children: &[Option<f64>], own_rows: f64) -> f64 {
        own_rows
    }

    /// Returns true if this operator mutates the graph store
    fn is_mutating(&self) -> bool {
        false
    }

    /// Can this operator produce substantially more rows than it consumes?
    ///
    /// Only these are subject to the per-operator row budget
    /// (`executor::budget`), and the distinction is the whole design. A scan
    /// of a 187M-node graph produces 187M rows and is not exploding -- it is
    /// reading the data it was asked for, and refusing it would break
    /// `MATCH (n) RETURN count(n)` on graphs we ship ourselves. Amplification
    /// is the thing worth bounding: an operator whose output is the *product*
    /// of its inputs turns a large graph into an impossible one.
    ///
    /// Defaults to `false`, so an operator added later is not silently
    /// enrolled into a guard nobody considered for it. That trades a missed
    /// explosion for never inventing a false refusal, which is the right way
    /// round: a false refusal breaks a working query, while a missed one
    /// leaves today's behaviour.
    fn amplifies_rows(&self) -> bool {
        false
    }

    /// Describe this operator for EXPLAIN output
    /// Returns (operator_name, details, children)
    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "Unknown".to_string(),
            details: String::new(),
            children: Vec::new(),
        }
    }
}

/// Description of an operator for EXPLAIN output
pub struct OperatorDescription {
    pub name: String,
    pub details: String,
    pub children: Vec<OperatorDescription>,
}

impl OperatorDescription {
    /// A stable structural digest of the operator tree (TRUST-06).
    ///
    /// Covers operator names, their details and the child order -- what EXPLAIN
    /// prints -- and nothing else: timings, costs and cardinality estimates are
    /// not part of `describe`. The one data-dependent detail, a materialised
    /// operator's "N rows", is normalised, so equal plans hash equally as the
    /// data grows.
    ///
    /// FNV-1a, written out rather than `DefaultHasher`, whose algorithm the
    /// standard library does not promise to keep across releases.
    pub fn structural_hash(&self) -> u64 {
        fn mix(mut h: u64, bytes: &[u8]) -> u64 {
            for &b in bytes {
                h ^= b as u64;
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
            h
        }
        fn walk(d: &OperatorDescription, mut h: u64) -> u64 {
            h = mix(h, d.name.as_bytes());
            h = mix(h, &[0x1f]);
            let details = d.details.trim();
            let normalised = match details.strip_suffix(" rows") {
                Some(n) if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => "<n> rows",
                _ => details,
            };
            h = mix(h, normalised.as_bytes());
            h = mix(h, &[0x1e]);
            h = mix(h, &(d.children.len() as u64).to_le_bytes());
            for child in &d.children {
                h = walk(child, h);
            }
            mix(h, &[0x1d])
        }
        walk(self, 0xcbf2_9ce4_8422_2325)
    }

    /// Every operator in this tree that took the `describe` default, each with
    /// the path of parents that reaches it.
    ///
    /// The default prints `Unknown` and **no children**, so the tree stops
    /// there: an assertion about what lies below an undescribed operator is
    /// satisfied by an empty tree whatever the planner did (#1826). A walk over
    /// a plan asks this first and fails when it is non-empty.
    pub fn unknown_nodes(&self) -> Vec<String> {
        fn walk(d: &OperatorDescription, path: &str, out: &mut Vec<String>) {
            let here = if path.is_empty() {
                d.name.clone()
            } else {
                format!("{} -> {}", path, d.name)
            };
            if d.name == "Unknown" {
                out.push(here.clone());
            }
            for child in &d.children {
                walk(child, &here, out);
            }
        }
        let mut out = Vec::new();
        walk(self, "", &mut out);
        out
    }

    /// Format the operator tree as a string
    pub fn format(&self, indent: usize) -> String {
        let mut result = String::new();
        let prefix = if indent == 0 {
            String::new()
        } else {
            format!("{}+- ", "   ".repeat(indent - 1))
        };

        if self.details.is_empty() {
            result.push_str(&format!("{}{}\n", prefix, self.name));
        } else {
            result.push_str(&format!("{}{} ({})\n", prefix, self.name, self.details));
        }

        for child in &self.children {
            result.push_str(&child.format(indent + 1));
        }
        result
    }
}

/// Binding power, matching the parser's precedence ladder.
///
/// Kept in step with `PRATT_PARSER` in `query::parser`: OR < XOR < AND < NOT <
/// comparison < +- < */% < ^. If the two ever disagree, EXPLAIN prints a
/// predicate that means something the engine did not run, which is the exact
/// failure #541 describes.
fn binary_precedence(op: &BinaryOp) -> u8 {
    match op {
        BinaryOp::Or => 1,
        BinaryOp::Xor => 2,
        BinaryOp::And => 3,
        BinaryOp::Eq
        | BinaryOp::Ne
        | BinaryOp::Lt
        | BinaryOp::Le
        | BinaryOp::Gt
        | BinaryOp::Ge
        | BinaryOp::In
        | BinaryOp::StartsWith
        | BinaryOp::EndsWith
        | BinaryOp::Contains
        | BinaryOp::RegexMatch => 4,
        BinaryOp::Add | BinaryOp::Sub => 5,
        BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => 6,
        BinaryOp::Pow => 7,
    }
}

/// `expr` rendered, bracketed only where dropping the brackets would reparse
/// differently.
///
/// `bias` is 1 for the side that must not re-associate -- the right operand of
/// a left-associative operator, the left operand of a right-associative one --
/// so `a - (b - c)` keeps its brackets while `(a - b) - c` does not need them.
fn parenthesised(expr: &Expression, parent: u8, bias: u8) -> String {
    let text = format_expression(expr);
    match expr {
        Expression::Binary { op, .. } if binary_precedence(op) + bias <= parent => {
            format!("({text})")
        }
        _ => text,
    }
}

/// Format an Expression for EXPLAIN output
fn format_expression(expr: &Expression) -> String {
    match expr {
        Expression::Variable(v) => v.clone(),
        Expression::Property { variable, property } => format!("{}.{}", variable, property),
        Expression::Literal(val) => format!("{:?}", val),
        Expression::Binary { left, op, right } => {
            let op_str = match op {
                BinaryOp::Eq => "=", BinaryOp::Ne => "<>", BinaryOp::Lt => "<",
                BinaryOp::Le => "<=", BinaryOp::Gt => ">", BinaryOp::Ge => ">=",
                BinaryOp::And => "AND", BinaryOp::Or => "OR",
                BinaryOp::Add => "+", BinaryOp::Sub => "-",
                BinaryOp::Mul => "*", BinaryOp::Div => "/", BinaryOp::Mod => "%",
                BinaryOp::Pow => "^", BinaryOp::Xor => "XOR",
                BinaryOp::StartsWith => "STARTS WITH", BinaryOp::EndsWith => "ENDS WITH",
                BinaryOp::Contains => "CONTAINS", BinaryOp::In => "IN",
                BinaryOp::RegexMatch => "=~",
            };
            // Parenthesised where precedence would otherwise change the
            // meaning. `A AND B AND (C OR D)` printed as `A AND B AND C OR D`,
            // which reads as `(A AND B AND C) OR D` -- a different predicate,
            // and one that looks like a P0 wrong answer in a plan that is
            // actually correct (#541).
            let parent = binary_precedence(op);
            let right_assoc = matches!(op, BinaryOp::Pow);
            // The side that must not re-associate takes the bias: for a
            // left-associative operator that is the *right* operand, since
            // `a - (b - c)` differs from `a - b - c` while `(a - b) - c` does
            // not. Reversed, this brackets every left operand of an AND chain
            // and leaves `a - (b - c)` unbracketed -- both of which the tests
            // below caught.
            let left_str = parenthesised(left, parent, if right_assoc { 0 } else { 1 });
            let right_str = parenthesised(right, parent, if right_assoc { 1 } else { 0 });
            format!("{} {} {}", left_str, op_str, right_str)
        }
        Expression::Unary { op, expr } => {
            let op_str = match op {
                UnaryOp::Not => "NOT", UnaryOp::Minus => "-",
                UnaryOp::IsNull => "IS NULL", UnaryOp::IsNotNull => "IS NOT NULL",
            };
            // A unary operator binds tighter than every binary one, so a binary
            // operand always needs bracketing: `NOT (a AND b)` is not
            // `NOT a AND b`.
            let operand = match expr.as_ref() {
                Expression::Binary { .. } => format!("({})", format_expression(expr)),
                _ => format_expression(expr),
            };
            match op {
                UnaryOp::IsNull | UnaryOp::IsNotNull => format!("{} {}", operand, op_str),
                _ => format!("{} {}", op_str, operand),
            }
        }
        Expression::Function { name, args, distinct } => {
            let arg_strs: Vec<String> = args.iter().map(format_expression).collect();
            if *distinct {
                format!("{}(DISTINCT {})", name, arg_strs.join(", "))
            } else {
                format!("{}({})", name, arg_strs.join(", "))
            }
        }
        Expression::PathVariable(v) => format!("path({})", v),
        Expression::Parameter(p) => format!("${}", p),
        _ => "...".to_string(),
    }
}

/// Property literals, and the row-dependent expressions beside them, as
/// EXPLAIN prints them: `{k: String("v")}`.
///
/// Keys are sorted. A `HashMap`'s iteration order is not stable between runs,
/// and the plan text is what `structural_hash` hashes -- an unsorted render
/// would make the same plan hash differently twice.
fn format_properties(
    literals: Option<&HashMap<String, PropertyValue>>,
    expressions: Option<&HashMap<String, Expression>>,
) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(literals) = literals {
        parts.extend(literals.iter().map(|(k, v)| format!("{}: {:?}", k, v)));
    }
    if let Some(expressions) = expressions {
        parts.extend(expressions.iter().map(|(k, e)| format!("{}: {}", k, format_expression(e))));
    }
    parts.sort();
    if parts.is_empty() {
        String::new()
    } else {
        format!(" {{{}}}", parts.join(", "))
    }
}

/// A node a write operator creates: `(a:Person {name: String("x")})`.
fn format_created_node(variable: Option<&str>, labels: &[Label], properties: &str) -> String {
    let labels: String = labels.iter().map(|l| format!(":{}", l.as_str())).collect();
    format!("({}{}{})", variable.unwrap_or(""), labels, properties)
}

/// An edge a write operator creates: `(a)-[r:KNOWS]->(b)`.
fn format_created_edge(
    source: &str,
    target: &str,
    edge_type: &EdgeType,
    edge_var: Option<&str>,
    properties: &str,
) -> String {
    format!(
        "({})-[{}:{}{}]->({})",
        source,
        edge_var.unwrap_or(""),
        edge_type.as_str(),
        properties,
        target
    )
}

/// [`format_created_edge`] for the tuple the create operators carry.
fn format_edge_to_create(edge: &EdgeToCreate) -> String {
    let (source, target, edge_type, properties, edge_var, property_exprs) = edge;
    format_created_edge(
        source,
        target,
        edge_type,
        edge_var.as_deref(),
        &format_properties(Some(properties), property_exprs.as_ref()),
    )
}

/// `ON CREATE SET` / `ON MATCH SET` as EXPLAIN prints it, or nothing when the
/// MERGE carries none. Returned as an `Option` so a caller can `extend` with it.
fn format_merge_sets(
    label: &str,
    writes: &[SetWrite],
    label_items: &[(String, Vec<Label>)],
) -> Option<String> {
    let mut sets: Vec<String> = writes.iter().map(format_set_write).collect();
    sets.extend(label_items.iter().map(|(v, labels)| {
        format!("{}{}", v, labels.iter().map(|l| format!(":{}", l.as_str())).collect::<String>())
    }));
    if sets.is_empty() {
        None
    } else {
        Some(format!("{} {}", label, sets.join(", ")))
    }
}

/// A MERGE pattern as EXPLAIN prints it: `(a:N {v: Integer(1)})-[:R]->(b)`.
fn format_pattern(pattern: &Pattern) -> String {
    let paths: Vec<String> = pattern
        .paths
        .iter()
        .map(|path| {
            let node = |n: &crate::query::ast::NodePattern| {
                format_created_node(
                    n.variable.as_deref(),
                    &n.labels,
                    &format_properties(n.properties.as_ref(), n.property_exprs.as_ref()),
                )
            };
            let mut text = node(&path.start);
            for segment in &path.segments {
                let edge = &segment.edge;
                let types: Vec<&str> = edge.types.iter().map(|t| t.as_str()).collect();
                let types = if types.is_empty() {
                    String::new()
                } else {
                    format!(":{}", types.join("|"))
                };
                let length = match &edge.length {
                    Some(l) => match (l.min, l.max) {
                        (None, None) => "*".to_string(),
                        (min, max) => format!(
                            "*{}..{}",
                            min.map(|m| m.to_string()).unwrap_or_default(),
                            max.map(|m| m.to_string()).unwrap_or_default()
                        ),
                    },
                    None => String::new(),
                };
                let body = format!(
                    "[{}{}{}{}]",
                    edge.variable.as_deref().unwrap_or(""),
                    types,
                    length,
                    format_properties(edge.properties.as_ref(), edge.property_exprs.as_ref())
                );
                let arrow = match edge.direction {
                    Direction::Outgoing => format!("-{}->", body),
                    Direction::Incoming => format!("<-{}-", body),
                    Direction::Both => format!("-{}-", body),
                };
                text.push_str(&arrow);
                text.push_str(&node(&segment.node));
            }
            match &path.path_variable {
                Some(v) => format!("{} = {}", v, text),
                None => text,
            }
        })
        .collect();
    paths.join(", ")
}

/// The lines of an EXPLAIN plan that name an operator with no `describe`.
///
/// The `PhysicalOperator::describe` default prints `Unknown` and **no
/// children**, so the plan tree stops at such an operator and every assertion
/// about what lies below it is satisfied for free: `index_scans(&plan).is_empty()`
/// over a truncated tree cannot fail (#1826). A test that walks the plan text
/// checks this first, so the hole fails loudly instead of passing quietly.
pub fn undescribed_plan_lines(plan_text: &str) -> Vec<String> {
    plan_text
        .lines()
        .filter(|line| {
            let name = line.trim_start().trim_start_matches("+- ");
            name == "Unknown" || name.starts_with("Unknown (")
        })
        .map(|line| line.to_string())
        .collect()
}


/// Type alias for boxed operators
pub type OperatorBox = Box<dyn PhysicalOperator>;

/// A compiled named subgraph, shared by every operator of a scoped plan.
pub type SubgraphScopeRef = std::sync::Arc<crate::graph::subgraph::SubgraphScope>;

/// Confine every operator of a plan to a named subgraph (#337).
///
/// Refuses the plan if any operator cannot run inside one, or if an operator
/// holds children its [`PhysicalOperator::children_mut`] does not hand out --
/// a child the walk cannot reach is a child that would read the whole graph.
pub fn restrict_plan_to_subgraph(slot: &mut OperatorBox, scope: &SubgraphScopeRef) -> ExecutionResult<()> {
    let described = slot.describe();
    let refuse = || {
        ExecutionError::PlanningError(format!(
            "{} is not supported inside a named subgraph yet; run the query against the tenant graph",
            described.name
        ))
    };
    if !slot.restrict_to_subgraph(scope) {
        return Err(refuse());
    }
    let children = slot.children_mut();
    if children.len() != described.children.len() {
        return Err(refuse());
    }
    for child in children {
        restrict_plan_to_subgraph(child, scope)?;
    }
    Ok(())
}

/// The scope's relationship types, kept to those `requested` names, for an
/// expand to walk instead of every type (#337). `requested` empty means every
/// type, so the scope's own list replaces it. An intersection that comes out
/// empty is left as it was: an empty list means "any type" to the operators,
/// and the per-edge check already rejects every edge of a type outside the
/// view.
pub(crate) fn scoped_edge_types(requested: &mut Vec<String>, scope: &SubgraphScopeRef) {
    let scoped = &scope.definition().edge_types;
    if scoped.is_empty() {
        return;
    }
    if requested.is_empty() {
        *requested = scoped.clone();
        return;
    }
    let kept: Vec<String> = requested.iter().filter(|t| scoped.contains(t)).cloned().collect();
    if !kept.is_empty() {
        *requested = kept;
    }
}

/// Operators that only reshape the rows their children produce: they read no
/// node or relationship the children did not hand them, so a view needs
/// nothing from them.
macro_rules! row_operator_in_subgraph {
    () => {
        fn restrict_to_subgraph(&mut self, _scope: &SubgraphScopeRef) -> bool {
            true
        }
    };
}

/// Selectivity assumed for an equality whose statistics are not to hand.
const EQUALITY_SELECTIVITY: f64 = 0.1;
/// Selectivity assumed for a range comparison.
const RANGE_SELECTIVITY: f64 = 1.0 / 3.0;

/// The estimate of an operator that neither adds nor drops rows (#1624).
fn pass_through_estimate(children: &[Option<f64>]) -> Option<f64> {
    match children {
        [only] => *only,
        _ => None,
    }
}

fn comparison_selectivity(op: &BinaryOp) -> f64 {
    match op {
        BinaryOp::Eq => EQUALITY_SELECTIVITY,
        BinaryOp::Ne => 1.0 - EQUALITY_SELECTIVITY,
        BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => RANGE_SELECTIVITY,
        _ => 0.5,
    }
}

/// The fraction of rows a predicate is expected to keep (#1624).
///
/// Fixed guesses by shape, combined assuming independence: the filter does not
/// know which label its variable carries, so the per-property statistics an
/// index scan uses are out of reach here. PROFILE prints the estimate beside
/// the actual count precisely so a guess this coarse is visible when it is
/// wrong.
fn predicate_selectivity(expr: &Expression) -> f64 {
    match expr {
        Expression::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => predicate_selectivity(left) * predicate_selectivity(right),
        Expression::Binary {
            left,
            op: BinaryOp::Or,
            right,
        } => {
            let (a, b) = (predicate_selectivity(left), predicate_selectivity(right));
            a + b - a * b
        }
        Expression::Binary { op, .. } => comparison_selectivity(op),
        Expression::Unary {
            op: UnaryOp::Not,
            expr,
        } => 1.0 - predicate_selectivity(expr),
        Expression::Unary {
            op: UnaryOp::IsNull,
            ..
        } => EQUALITY_SELECTIVITY,
        Expression::Unary {
            op: UnaryOp::IsNotNull,
            ..
        } => 1.0 - EQUALITY_SELECTIVITY,
        _ => 0.5,
    }
}

/// Fuse every `Filter` that sits directly on a scan into the scan (#1615).
///
/// `MATCH (p:P) WHERE p.city = 'a'` planned `Filter` over `NodeScan`: the scan
/// built a record for every node in the label, handed the batch across, and the
/// filter dropped most of them on the other side. Fused, the scan tests each
/// node as it reaches it and builds a record only for the ones that pass.
///
/// This is not predicate pushdown. Pushdown decides *where* a filter sits, and
/// the planner has already done it by the time this runs; this removes the
/// boundary between the two operators once the filter is next to the scan.
///
/// Run once, on the finished plan. A filter keeps its own operator when it
/// evaluates across threads, or when a consumer has already asked it to keep
/// the values it reads.
///
/// `SAMYAMA_SCAN_FILTER_FUSION=off` leaves the plan unfused, so
/// `benches/scan_filter_fusion.rs` can measure both in one process and a test
/// can compare their answers. Not for normal use.
pub fn fuse_scan_filters(slot: &mut OperatorBox) {
    if std::env::var_os("SAMYAMA_SCAN_FILTER_FUSION").is_some_and(|v| v == "off") {
        return;
    }
    fuse_subtree(slot);
}

/// Let the scans and aggregates of a plan that writes nothing answer from whole
/// columns (HW-12, #1688). A write could change a column between two rows of the
/// scan reading it, and the row path sees that where a mask would not.
pub fn use_column_kernels(slot: &mut OperatorBox) {
    slot.use_column_kernels();
    for child in slot.children_mut() {
        use_column_kernels(child);
    }
}

fn fuse_subtree(slot: &mut OperatorBox) {
    for child in slot.children_mut() {
        fuse_subtree(child);
    }
    if let Some(fused) = slot.fuse_into_input() {
        *slot = fused;
    }
}

/// Estimated heap bytes of buffered rows, for `PhysicalOperator::memory_bytes`.
pub(crate) fn records_bytes<'a>(records: impl Iterator<Item = &'a Record>) -> usize {
    records
        .map(|r| std::mem::size_of::<Record>() + r.values().map(Value::approx_heap_bytes).sum::<usize>())
        .sum()
}

// Operator groups, split out of this file (#2001). Each is re-exported
// whole, so every item keeps its `operator::` path.
mod aggregate;
mod algorithm;
mod apply;
mod expand;
mod expr;
mod filter;
mod functions;
mod index_scan;
mod join;
mod load;
mod mutate;
mod project;
mod rows;
mod scan;
mod schema;

pub use aggregate::*;
pub use algorithm::*;
pub use apply::*;
pub use expand::*;
pub use expr::*;
pub use filter::*;
pub use functions::*;
pub use index_scan::*;
pub use join::*;
pub use load::*;
pub use mutate::*;
pub use project::*;
pub use rows::*;
pub use scan::*;
pub use schema::*;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::Label;

    #[test]
    fn test_node_scan_operator() {
        let mut store = GraphStore::new();
        let _alice = store.create_node("Person");
        let _bob = store.create_node("Person");

        let mut op = NodeScanOperator::new("n".to_string(), vec![Label::new("Person")]);

        let mut count = 0;
        while let Ok(Some(_record)) = op.next(&store) {
            count += 1;
        }

        assert_eq!(count, 2);
    }

    #[test]
    fn test_node_scan_empty_label_initializes_once() {
        // Regression: with the lazy-init refactor, a label with zero matching
        // nodes should not re-initialize on every next() call. Previously
        // initialize() guarded on `node_ids.is_empty()`, causing a re-init
        // attempt every poll.
        let mut store = GraphStore::new();
        store.create_node("Person");
        let mut op = NodeScanOperator::new("n".to_string(), vec![Label::new("NoSuchLabel")]);
        for _ in 0..5 {
            assert!(op.next(&store).unwrap().is_none());
        }
    }

    #[test]
    fn test_node_scan_early_limit_terminates_streaming() {
        // With early_limit set on a single-label scan, we should stop after
        // exactly `limit` records — never iterating the rest of the label set.
        let mut store = GraphStore::new();
        for _ in 0..1000 {
            store.create_node("Person");
        }
        let mut op = NodeScanOperator::new("n".to_string(), vec![Label::new("Person")])
            .with_early_limit(7);
        let mut count = 0;
        while let Ok(Some(_)) = op.next(&store) {
            count += 1;
        }
        assert_eq!(count, 7);
    }

    #[test]
    fn test_try_push_limit_through_project_to_nodescan() {
        // Verify that try_push_limit propagates: Limit -> Project -> NodeScan.
        // The NodeScan should accept the hint and set early_limit.
        let scan = NodeScanOperator::new("n".to_string(), vec![Label::new("Person")]);
        let project = ProjectOperator::new(
            Box::new(scan),
            vec![(Expression::Variable("n".to_string()), "n".to_string())],
        );
        let mut limit = LimitOperator::new(Box::new(project), 5);

        assert!(limit.try_push_limit(5), "LimitOperator should forward to child");
        // After push, scan should have early_limit=5. We can't inspect through
        // the box, but we verify behaviorally on a 100-node store.
        let mut store = GraphStore::new();
        for _ in 0..100 {
            store.create_node("Person");
        }
        let mut produced = 0;
        while let Ok(Some(_)) = limit.next(&store) {
            produced += 1;
        }
        assert_eq!(produced, 5);
    }

    #[test]
    fn test_try_push_limit_blocked_by_filter() {
        // FilterOperator does NOT override try_push_limit — default returns
        // false. So the push doesn't reach NodeScan, and early_limit stays
        // unset. This is correct because filter selectivity is unknown.
        let scan = NodeScanOperator::new("n".to_string(), vec![Label::new("Person")]);
        let predicate = Expression::Literal(PropertyValue::Boolean(true)); // always-true
        let mut filter = FilterOperator::new(Box::new(scan), predicate);
        assert!(!filter.try_push_limit(5), "Filter should block push");
    }

    /// `Limit -> Distinct -> Sort`: the plan of `RETURN DISTINCT ... ORDER BY
    /// ... LIMIT k`, which is LDBC IC9's shape. `Distinct` has to stay above
    /// `Sort` (#522), so the hard limit never reaches the sort, and the sort
    /// ordered every row to hand out k (467,427 of them for 20 on IC9 at SF1).
    fn distinct_limit_plan(values: &[i64], k: usize) -> LimitOperator {
        let sort = SortOperator::new(
            Box::new(MaterializedOperator::new(x_rows(values))),
            vec![(Expression::Variable("x".to_string()), false)],
        );
        let mut limit = LimitOperator::new(Box::new(DistinctOperator::new(Box::new(sort))), k);
        limit.try_push_limit(k);
        limit
    }

    fn x_rows(values: &[i64]) -> Vec<Record> {
        values
            .iter()
            .map(|&v| {
                let mut r = Record::new();
                r.bind("x".to_string(), Value::Property(PropertyValue::Integer(v)));
                r
            })
            .collect()
    }

    fn drain_x(op: &mut dyn PhysicalOperator, store: &GraphStore) -> Vec<i64> {
        let mut out = Vec::new();
        while let Some(r) = op.next(store).unwrap() {
            match r.get("x") {
                Some(Value::Property(PropertyValue::Integer(i))) => out.push(*i),
                other => panic!("unexpected x: {other:?}"),
            }
        }
        out
    }

    /// The reference answer: `Distinct -> Sort` with nothing above it, so the
    /// sort orders every row, then the first k.
    fn full_sort_then_k(values: &[i64], k: usize) -> Vec<i64> {
        let sort = SortOperator::new(
            Box::new(MaterializedOperator::new(x_rows(values))),
            vec![(Expression::Variable("x".to_string()), false)],
        );
        let mut all = drain_x(&mut DistinctOperator::new(Box::new(sort)), &GraphStore::new());
        all.truncate(k);
        all
    }

    /// A `Sort` over integers, and nothing above it.
    fn int_sort(values: &[i64], ascending: bool) -> SortOperator {
        SortOperator::new(
            Box::new(MaterializedOperator::new(x_rows(values))),
            vec![(Expression::Variable("x".to_string()), ascending)],
        )
    }

    #[test]
    fn an_all_integer_key_is_ordered_by_the_typed_path() {
        // The falsifier for every other test of the integer order: they assert
        // the answer, which is the same on both paths, so none of them would
        // notice if `int_order` declined every key and the generic comparator
        // did all the work.
        let values: Vec<i64> = vec![5, -3, i64::MAX, 0, i64::MIN, 7, -3];
        SORT_TYPED_ROWS.with(|c| c.set(0));
        let got = drain_x(&mut int_sort(&values, true), &GraphStore::new());
        assert_eq!(
            SORT_TYPED_ROWS.with(|c| c.get()),
            values.len() as u64,
            "an all-integer key must be ordered by the typed path"
        );
        let mut expected = values.clone();
        expected.sort_unstable();
        assert_eq!(got, expected);
    }

    #[test]
    fn a_key_that_is_not_an_integer_everywhere_keeps_the_generic_path() {
        // One float among the integers, and the whole key must fall back:
        // numbers compare across the two, so 999999 > 6.9, which a typed i64
        // vector cannot express.
        let rows: Vec<Record> = [
            PropertyValue::Integer(999_999),
            PropertyValue::Float(6.9),
            PropertyValue::Integer(7),
            PropertyValue::Null,
        ]
        .into_iter()
        .map(|v| {
            let mut r = Record::new();
            r.bind("x".to_string(), Value::Property(v));
            r
        })
        .collect();
        let mut sort = SortOperator::new(
            Box::new(MaterializedOperator::new(rows)),
            vec![(Expression::Variable("x".to_string()), true)],
        );
        SORT_TYPED_ROWS.with(|c| c.set(0));
        SORT_COMPARISONS.with(|c| c.set(0));
        let store = GraphStore::new();
        let mut got = Vec::new();
        while let Some(r) = sort.next(&store).unwrap() {
            got.push(format!("{:?}", r.get("x").unwrap()));
        }
        assert_eq!(
            SORT_TYPED_ROWS.with(|c| c.get()),
            0,
            "a mixed numeric key must not take the typed path"
        );
        assert!(
            SORT_COMPARISONS.with(|c| c.get()) > 0,
            "the generic comparator must have run"
        );
        assert_eq!(
            got,
            vec![
                "Property(Float(6.9))".to_string(),
                "Property(Integer(7))".to_string(),
                "Property(Integer(999999))".to_string(),
                "Property(Null)".to_string(),
            ]
        );
    }

    #[test]
    fn the_typed_integer_order_matches_a_plain_i64_sort_on_random_inputs() {
        let mut seed: u64 = 0xc0ffee;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as i64 - (1 << 30)
        };
        for n in [0usize, 1, 2, 3, 17, 1_000, 5_000] {
            let values: Vec<i64> = (0..n).map(|_| next() % 97).collect();
            for ascending in [true, false] {
                SORT_TYPED_ROWS.with(|c| c.set(0));
                let got = drain_x(&mut int_sort(&values, ascending), &GraphStore::new());
                let mut expected = values.clone();
                expected.sort_unstable();
                if !ascending {
                    expected.reverse();
                }
                assert_eq!(got, expected, "n = {n}, ascending = {ascending}");
                assert_eq!(
                    SORT_TYPED_ROWS.with(|c| c.get()),
                    n as u64,
                    "n = {n}: every row should have gone through the typed path"
                );
            }
        }
    }

    /// Rows binding `x` and `y` to strings, or null where `None`.
    fn xy_rows(pairs: &[(Option<&str>, &str)]) -> Vec<Record> {
        pairs
            .iter()
            .map(|(x, y)| {
                let mut r = Record::new();
                let xv = match x {
                    Some(s) => PropertyValue::String(s.to_string()),
                    None => PropertyValue::Null,
                };
                r.bind("x".to_string(), Value::Property(xv));
                r.bind("y".to_string(), Value::Property(PropertyValue::String(y.to_string())));
                r
            })
            .collect()
    }

    fn drain_xy(op: &mut dyn PhysicalOperator, store: &GraphStore) -> Vec<(String, String)> {
        let mut out = Vec::new();
        while let Some(r) = op.next(store).unwrap() {
            let get = |k: &str| match r.get(k) {
                Some(Value::Property(PropertyValue::String(s))) => s.clone(),
                Some(Value::Property(PropertyValue::Null)) => "<null>".to_string(),
                other => panic!("unexpected {k}: {other:?}"),
            };
            out.push((get("x"), get("y")));
        }
        out
    }

    fn xy_sort(rows: Vec<Record>, x_asc: bool, y_asc: bool) -> SortOperator {
        SortOperator::new(
            Box::new(MaterializedOperator::new(rows)),
            vec![
                (Expression::Variable("x".to_string()), x_asc),
                (Expression::Variable("y".to_string()), y_asc),
            ],
        )
    }

    #[test]
    fn an_all_string_key_is_ordered_by_the_typed_path() {
        // The falsifier for the string order's other tests, as
        // `an_all_integer_key_is_ordered_by_the_typed_path` is for integers.
        // The strings here are owned values, the row-storage form that
        // `read_str` does not borrow, so this also pins that such a row keeps
        // the typed path.
        let input = [
            (Some("Smith"), "Ann"),
            (Some("Ali"), "Zed"),
            (Some("Smith"), "Al"),
            (Some(""), "x"),
            (Some("Ali"), "Bo"),
        ];
        SORT_TYPED_ROWS.with(|c| c.set(0));
        let got = drain_xy(&mut xy_sort(xy_rows(&input), true, true), &GraphStore::new());
        assert_eq!(
            SORT_TYPED_ROWS.with(|c| c.get()),
            input.len() as u64,
            "an all-string key must be ordered by the typed path"
        );
        let s = |a: &str, b: &str| (a.to_string(), b.to_string());
        assert_eq!(
            got,
            vec![s("", "x"), s("Ali", "Bo"), s("Ali", "Zed"), s("Smith", "Al"), s("Smith", "Ann")]
        );
    }

    #[test]
    fn a_string_key_with_a_null_keeps_the_generic_path() {
        let input = [(Some("b"), "1"), (None, "2"), (Some("a"), "3")];
        SORT_TYPED_ROWS.with(|c| c.set(0));
        SORT_COMPARISONS.with(|c| c.set(0));
        let got = drain_xy(&mut xy_sort(xy_rows(&input), true, true), &GraphStore::new());
        assert_eq!(SORT_TYPED_ROWS.with(|c| c.get()), 0, "a null must send the key to the generic path");
        assert!(SORT_COMPARISONS.with(|c| c.get()) > 0);
        // Null sorts last ascending, as openCypher orders it.
        let s = |a: &str, b: &str| (a.to_string(), b.to_string());
        assert_eq!(got, vec![s("a", "3"), s("b", "1"), s("<null>", "2")]);
    }

    #[test]
    fn the_typed_string_order_matches_a_plain_str_sort_on_random_inputs() {
        let mut seed: u64 = 0x5eed;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as usize
        };
        // Few distinct values, so ties on the first part are common and the
        // second part and the index tie-break both do work. Includes the empty
        // string, a prefix of another, and a multi-byte character.
        let words = ["", "a", "ab", "b", "B", "\u{e9}", "zz"];
        for n in [0usize, 1, 2, 17, 1_000, 3_000] {
            let input: Vec<(Option<&str>, &str)> = (0..n)
                .map(|_| (Some(words[next() % words.len()]), words[next() % words.len()]))
                .collect();
            for (x_asc, y_asc) in [(true, true), (true, false), (false, true), (false, false)] {
                SORT_TYPED_ROWS.with(|c| c.set(0));
                let got = drain_xy(&mut xy_sort(xy_rows(&input), x_asc, y_asc), &GraphStore::new());
                let mut expected: Vec<(usize, (String, String))> = input
                    .iter()
                    .map(|(x, y)| (x.unwrap().to_string(), y.to_string()))
                    .enumerate()
                    .collect();
                expected.sort_by(|(ia, a), (ib, b)| {
                    let ox = if x_asc { a.0.cmp(&b.0) } else { b.0.cmp(&a.0) };
                    let oy = if y_asc { a.1.cmp(&b.1) } else { b.1.cmp(&a.1) };
                    ox.then(oy).then(ia.cmp(ib))
                });
                let expected: Vec<(String, String)> = expected.into_iter().map(|(_, p)| p).collect();
                assert_eq!(got, expected, "n = {n}, directions = ({x_asc}, {y_asc})");
                assert_eq!(
                    SORT_TYPED_ROWS.with(|c| c.get()),
                    n as u64,
                    "n = {n}: every row should have gone through the typed path"
                );
            }
        }
    }

    #[test]
    fn distinct_limit_orders_only_the_head_of_the_sort() {
        const N: usize = 20_000;
        let values: Vec<i64> = (0..N).map(|i| ((i * 7919) % N) as i64).collect();
        let mut plan = distinct_limit_plan(&values, 10);
        SORT_COMPARISONS.with(|c| c.set(0));
        let got = drain_x(&mut plan, &GraphStore::new());
        let comparisons = SORT_COMPARISONS.with(|c| c.get());
        eprintln!("{comparisons} key comparisons to return 10 of {N} rows through DISTINCT");
        assert_eq!(got, (0..10).map(|i| (N - 1 - i) as i64).collect::<Vec<_>>());
        // Ordering everything is ~N·log2(N) ≈ 286k comparisons; the head is O(N).
        assert!(
            comparisons < 5 * N as u64,
            "{comparisons} comparisons to return 10 of {N} rows"
        );
    }

    #[test]
    fn distinct_limit_past_the_sorted_head_matches_a_full_sort() {
        // 3,000 copies of the largest value: Distinct drops all but one, so the
        // consumer reads past whatever head the sort ordered first, and the
        // rest must come out exactly as a full sort orders it.
        let mut values: Vec<i64> = vec![5_000; 3_000];
        values.extend((0..5_000).rev());
        values.extend((0..2_000).map(|i| (i * 37 % 5_000) as i64));
        for k in [1usize, 10, 100, 4_000] {
            let mut plan = distinct_limit_plan(&values, k);
            assert_eq!(drain_x(&mut plan, &GraphStore::new()), full_sort_then_k(&values, k), "k = {k}");
        }
    }

    #[test]
    fn distinct_limit_matches_a_full_sort_on_random_inputs() {
        let mut seed: u64 = 0x5eed;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as i64
        };
        for (n, range) in [(1usize, 5i64), (50, 10), (2_000, 100), (10_000, 50_000)] {
            let values: Vec<i64> = (0..n).map(|_| next() % range).collect();
            for k in [1usize, 3, 20, 1_500] {
                let mut plan = distinct_limit_plan(&values, k);
                assert_eq!(
                    drain_x(&mut plan, &GraphStore::new()),
                    full_sort_then_k(&values, k),
                    "n = {n}, range = {range}, k = {k}"
                );
            }
        }
    }

    #[test]
    fn test_node_scan_multi_label_is_a_conjunction() {
        // This assertion used to read `count == 50, "multi-label union should
        // dedup"`. It encoded the defect: `(n:Person:Adult)` in Cypher is a
        // conjunction, so the answer is the 25 nodes carrying **both**, not the
        // 50 carrying either. openCypher `Match1` [3] settles it, and this test
        // is why the union survived (#944).
        let mut store = GraphStore::new();
        for _ in 0..50 {
            let id = store.create_node("Person");
            // Second label on half of them, so union and intersection differ.
            //
            // Through `add_label_to_node`, not `get_node_mut().labels.insert`.
            // The direct insert writes the node and **not** `label_index`, so
            // `node_ids_by_label("Adult")` returned nothing -- and the union
            // hid that, because `Person ∪ nothing` is still 50. The
            // intersection is what exposed the fixture, which is the same
            // failure the index itself exists to prevent: a label the node
            // carries and the index does not know about is invisible to every
            // query that looks for it.
            if id.as_u64() % 2 == 0 {
                store
                    .add_label_to_node("default", id, Label::new("Adult"))
                    .expect("label added through the store, so the index sees it");
            }
        }
        let mut op = NodeScanOperator::new(
            "n".to_string(),
            vec![Label::new("Person"), Label::new("Adult")],
        );
        let mut count = 0;
        while let Ok(Some(_)) = op.next(&store) {
            count += 1;
        }
        assert_eq!(count, 25, "both labels, not either");

        // Each label alone still scans its own set, so a fix that simply
        // narrowed everything would be caught here.
        for (label, want) in [("Person", 50), ("Adult", 25)] {
            let mut op = NodeScanOperator::new("n".to_string(), vec![Label::new(label)]);
            let mut count = 0;
            while let Ok(Some(_)) = op.next(&store) {
                count += 1;
            }
            assert_eq!(count, want, "{label} alone");
        }

        // `early_limit` counts nodes that actually match. The union counted
        // insertions, so with a LIMIT it could stop before finding any node
        // carrying all the labels.
        let mut op = NodeScanOperator::new(
            "n".to_string(),
            vec![Label::new("Person"), Label::new("Adult")],
        )
        .with_early_limit(10);
        let mut count = 0;
        while let Ok(Some(_)) = op.next(&store) {
            count += 1;
        }
        assert_eq!(count, 10);

        // A label no node carries makes the whole conjunction empty.
        let mut op = NodeScanOperator::new(
            "n".to_string(),
            vec![Label::new("Person"), Label::new("Nonexistent")],
        );
        assert!(matches!(op.next(&store), Ok(None)));
    }

    #[test]
    fn test_filter_operator() {
        let mut store = GraphStore::new();
        let alice = store.create_node("Person");
        if let Some(node) = store.get_node_mut(alice) {
            node.set_property("age", 30i64);
        }

        let bob = store.create_node("Person");
        if let Some(node) = store.get_node_mut(bob) {
            node.set_property("age", 25i64);
        }

        let scan = NodeScanOperator::new("n".to_string(), vec![Label::new("Person")]);
        let predicate = Expression::Binary {
            left: Box::new(Expression::Property {
                variable: "n".to_string(),
                property: "age".to_string(),
            }),
            op: BinaryOp::Gt,
            right: Box::new(Expression::Literal(PropertyValue::Integer(28))),
        };

        let mut filter = FilterOperator::new(Box::new(scan), predicate);

        let mut count = 0;
        while let Ok(Some(_record)) = filter.next(&store) {
            count += 1;
        }

        assert_eq!(count, 1); // Only Alice (age 30) passes the filter
    }

    #[test]
    fn test_limit_operator() {
        let mut store = GraphStore::new();
        for _ in 0..10 {
            store.create_node("Person");
        }

        let scan = NodeScanOperator::new("n".to_string(), vec![Label::new("Person")]);
        let mut limit = LimitOperator::new(Box::new(scan), 3);

        let mut count = 0;
        while let Ok(Some(_record)) = limit.next(&store) {
            count += 1;
        }

        assert_eq!(count, 3);
    }

    #[test]
    fn test_node_scan_batch() {
        let mut store = GraphStore::new();
        for i in 0..10 {
            let id = store.create_node("Person");
            store.set_node_property("default", id, "id", i as i64).unwrap();
        }

        let mut op = NodeScanOperator::new("n".to_string(), vec![Label::new("Person")]);
        
        // Request batch size 4
        let batch1 = op.next_batch(&store, 4).unwrap().unwrap();
        assert_eq!(batch1.len(), 4);
        
        let batch2 = op.next_batch(&store, 4).unwrap().unwrap();
        assert_eq!(batch2.len(), 4);
        
        let batch3 = op.next_batch(&store, 4).unwrap().unwrap();
        assert_eq!(batch3.len(), 2); // Remaining
        
        let batch4 = op.next_batch(&store, 4).unwrap();
        assert!(batch4.is_none());
    }

    #[test]
    fn test_project_batch() {
        let mut store = GraphStore::new();
        let id = store.create_node("Person");
        store.set_node_property("default", id, "age", 30).unwrap();

        let scan = NodeScanOperator::new("n".to_string(), vec![Label::new("Person")]);
        let mut project = ProjectOperator::new(Box::new(scan), vec![
            (Expression::Property { variable: "n".to_string(), property: "age".to_string() }, "age".to_string())
        ]);

        let batch = project.next_batch(&store, 10).unwrap().unwrap();
        assert_eq!(batch.len(), 1);
        let age = batch.records[0].get("age").unwrap().as_property().unwrap().as_integer().unwrap();
        assert_eq!(age, 30);
    }

    #[test]
    fn test_filter_batch() {
        let mut store = GraphStore::new();
        for i in 0..10 {
            let id = store.create_node("Person");
            store.set_node_property("default", id, "val", i as i64).unwrap();
        }

        let scan = NodeScanOperator::new("n".to_string(), vec![Label::new("Person")]);
        // Filter val >= 5
        let predicate = Expression::Binary {
            left: Box::new(Expression::Property { variable: "n".to_string(), property: "val".to_string() }),
            op: BinaryOp::Ge,
            right: Box::new(Expression::Literal(PropertyValue::Integer(5))),
        };

        let mut filter = FilterOperator::new(Box::new(scan), predicate);

        // Pull in batches of 10 (should get all 5 matches in one go or multiple depending on implementation)
        // Implementation loops until batch filled or source exhausted.
        let batch = filter.next_batch(&store, 10).unwrap().unwrap();
        assert_eq!(batch.len(), 5);
        for r in batch.records {
            let val = r.get("n").unwrap().resolve_property("val", &store).as_integer().unwrap();
            assert!(val >= 5);
        }
    }

    #[test]
    fn test_aggregate_batch() {
        let mut store = GraphStore::new();
        // 3 items group A, 2 items group B
        for _ in 0..3 {
            let id = store.create_node("Item");
            store.set_node_property("default", id, "group", "A").unwrap();
        }
        for _ in 0..2 {
            let id = store.create_node("Item");
            store.set_node_property("default", id, "group", "B").unwrap();
        }

        let scan = NodeScanOperator::new("n".to_string(), vec![Label::new("Item")]);
        let mut agg = AggregateOperator::new(
            Box::new(scan),
            vec![(Expression::Property { variable: "n".to_string(), property: "group".to_string() }, "group".to_string())],
            vec![AggregateFunction {
                func: AggregateType::Count,
                expr: Expression::Variable("n".to_string()),
                alias: "count".to_string(),
                distinct: false,
                percentile: None,
            }]
        );

        let batch = agg.next_batch(&store, 10).unwrap().unwrap();
        assert_eq!(batch.len(), 2); // 2 groups
        
        // Check results
        let mut counts = HashMap::new();
        for r in batch.records {
            let g = r.get("group").unwrap().as_property().unwrap().as_string().unwrap().to_string();
            let c = r.get("count").unwrap().as_property().unwrap().as_integer().unwrap();
            counts.insert(g, c);
        }
        
        assert_eq!(counts.get("A"), Some(&3));
        assert_eq!(counts.get("B"), Some(&2));
    }

    #[test]
    fn test_sort_batch() {
        let mut store = GraphStore::new();
        let values = vec![5, 1, 3, 2, 4];
        for v in values {
            let id = store.create_node("Num");
            store.set_node_property("default", id, "val", v).unwrap();
        }

        let scan = NodeScanOperator::new("n".to_string(), vec![Label::new("Num")]);
        let mut sort = SortOperator::new(
            Box::new(scan),
            vec![(Expression::Property { variable: "n".to_string(), property: "val".to_string() }, true)] // Ascending
        );

        let batch = sort.next_batch(&store, 10).unwrap().unwrap();
        assert_eq!(batch.len(), 5);

        let sorted_vals: Vec<i64> = batch.records.iter()
            .map(|r| r.get("n").unwrap().resolve_property("val", &store).as_integer().unwrap())
            .collect();

        assert_eq!(sorted_vals, vec![1, 2, 3, 4, 5]);
    }

    // ========== Batch 1: eval_function tests ==========

    // -- Date/Time functions --

    #[test]
    fn test_eval_function_date_no_args() {
        // `date()` returns a Date, not a timestamp (#689). Asserting the
        // *type* is the point: before, every temporal constructor returned the
        // same `DateTime(millis)` and this test passed for `time()` too.
        let result = eval_function("date", &[], None).unwrap();
        match result {
            Value::Property(PropertyValue::Date(days)) => assert!(days > 0),
            other => panic!("Expected Date, got {other:?}"),
        }
    }

    #[test]
    fn test_eval_function_date_string() {
        let result = eval_function("date", &[Value::Property(PropertyValue::String("2024-01-15".to_string()))], None).unwrap();
        match result {
            Value::Property(p @ PropertyValue::Date(_)) => {
                assert_eq!(p.to_cypher_string(), "2024-01-15");
            }
            other => panic!("Expected Date, got {other:?}"),
        }
    }

    #[test]
    fn test_eval_function_date_map() {
        let mut map = HashMap::new();
        map.insert("year".to_string(), PropertyValue::Integer(2024));
        map.insert("month".to_string(), PropertyValue::Integer(6));
        map.insert("day".to_string(), PropertyValue::Integer(15));
        let result = eval_function("date", &[Value::Property(PropertyValue::Map(map))], None).unwrap();
        match result {
            Value::Property(p @ PropertyValue::Date(_)) => {
                assert_eq!(p.to_cypher_string(), "2024-06-15");
            }
            _ => panic!("Expected DateTime"),
        }
    }

    #[test]
    fn test_eval_function_date_invalid_string() {
        let result = eval_function("date", &[Value::Property(PropertyValue::String("not-a-date".to_string()))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_date_invalid_map() {
        let mut map = HashMap::new();
        map.insert("year".to_string(), PropertyValue::Integer(2024));
        map.insert("month".to_string(), PropertyValue::Integer(13)); // invalid month
        map.insert("day".to_string(), PropertyValue::Integer(1));
        let result = eval_function("date", &[Value::Property(PropertyValue::Map(map))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_date_type_error() {
        let result = eval_function("date", &[Value::Property(PropertyValue::Integer(42))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_datetime_no_args() {
        let result = eval_function("datetime", &[], None).unwrap();
        match result {
            Value::Property(PropertyValue::ZonedDateTime { secs, .. }) => assert!(secs > 0),
            other => panic!("Expected ZonedDateTime, got {other:?}"),
        }
    }

    #[test]
    fn test_eval_function_datetime_rfc3339() {
        let result = eval_function("datetime", &[Value::Property(PropertyValue::String("2024-01-15T10:30:00Z".to_string()))], None).unwrap();
        match result {
            Value::Property(p @ PropertyValue::ZonedDateTime { .. }) => {
                assert_eq!(p.to_cypher_string(), "2024-01-15T10:30Z");
            }
            other => panic!("Expected ZonedDateTime, got {other:?}"),
        }
    }

    #[test]
    fn test_eval_function_datetime_naive() {
        let result = eval_function("datetime", &[Value::Property(PropertyValue::String("2024-01-15T10:30:00".to_string()))], None).unwrap();
        match result {
            Value::Property(p @ PropertyValue::ZonedDateTime { .. }) => {
                assert_eq!(p.to_cypher_string(), "2024-01-15T10:30Z");
            }
            other => panic!("Expected ZonedDateTime, got {other:?}"),
        }
    }

    #[test]
    fn test_eval_function_datetime_map() {
        let mut map = HashMap::new();
        map.insert("year".to_string(), PropertyValue::Integer(2024));
        map.insert("month".to_string(), PropertyValue::Integer(3));
        map.insert("day".to_string(), PropertyValue::Integer(15));
        map.insert("hour".to_string(), PropertyValue::Integer(10));
        map.insert("minute".to_string(), PropertyValue::Integer(30));
        map.insert("second".to_string(), PropertyValue::Integer(45));
        let result = eval_function("datetime", &[Value::Property(PropertyValue::Map(map))], None).unwrap();
        match result {
            Value::Property(p @ PropertyValue::ZonedDateTime { .. }) => {
                assert_eq!(p.to_cypher_string(), "2024-03-15T10:30:45Z");
                use chrono::TimeZone;
                let expected = chrono::Utc.with_ymd_and_hms(2024, 3, 15, 10, 30, 45).unwrap().timestamp_millis();
                let ts = p.as_epoch_millis().unwrap();
                assert_eq!(ts, expected);
            }
            _ => panic!("Expected DateTime"),
        }
    }

    #[test]
    fn test_eval_function_datetime_invalid_string() {
        let result = eval_function("datetime", &[Value::Property(PropertyValue::String("garbage".to_string()))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_datetime_type_error() {
        let result = eval_function("datetime", &[Value::Property(PropertyValue::Boolean(true))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_duration_iso_string() {
        let result = eval_function("duration", &[Value::Property(PropertyValue::String("P1Y2M3D".to_string()))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Duration { months, days, seconds, .. }) => {
                assert_eq!(months, 14); // 1Y = 12M + 2M
                assert_eq!(days, 3);
                assert_eq!(seconds, 0);
            }
            _ => panic!("Expected Duration"),
        }
    }

    #[test]
    fn test_eval_function_duration_with_time() {
        let result = eval_function("duration", &[Value::Property(PropertyValue::String("P1DT2H30M".to_string()))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Duration { months, days, seconds, .. }) => {
                assert_eq!(months, 0);
                assert_eq!(days, 1);
                assert_eq!(seconds, 2 * 3600 + 30 * 60);
            }
            _ => panic!("Expected Duration"),
        }
    }

    #[test]
    fn test_eval_function_duration_map() {
        let mut map = HashMap::new();
        map.insert("months".to_string(), PropertyValue::Integer(3));
        map.insert("days".to_string(), PropertyValue::Integer(5));
        map.insert("hours".to_string(), PropertyValue::Integer(2));
        let result = eval_function("duration", &[Value::Property(PropertyValue::Map(map))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Duration { months, days, seconds, .. }) => {
                assert_eq!(months, 3);
                assert_eq!(days, 5);
                assert_eq!(seconds, 7200);
            }
            _ => panic!("Expected Duration"),
        }
    }

    #[test]
    fn test_eval_function_duration_map_with_years() {
        let mut map = HashMap::new();
        map.insert("years".to_string(), PropertyValue::Integer(2));
        map.insert("months".to_string(), PropertyValue::Integer(6));
        let result = eval_function("duration", &[Value::Property(PropertyValue::Map(map))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Duration { months, .. }) => {
                assert_eq!(months, 30); // 2*12 + 6
            }
            _ => panic!("Expected Duration"),
        }
    }

    #[test]
    fn test_eval_function_duration_no_args() {
        let result = eval_function("duration", &[], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_duration_invalid_string() {
        let result = eval_function("duration", &[Value::Property(PropertyValue::String("not-a-duration".to_string()))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_duration_type_error() {
        let result = eval_function("duration", &[Value::Property(PropertyValue::Integer(42))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_timestamp() {
        let result = eval_function("timestamp", &[], None).unwrap();
        match result {
            Value::Property(PropertyValue::Integer(ts)) => assert!(ts > 0),
            _ => panic!("Expected Integer timestamp"),
        }
    }

    #[test]
    fn test_eval_function_duration_between() {
        let dt1 = Value::Property(PropertyValue::DateTime(1000000));
        let dt2 = Value::Property(PropertyValue::DateTime(2000000));
        let result = eval_function("duration_between", &[dt1, dt2], None).unwrap();
        match result {
            Value::Property(PropertyValue::Duration { seconds, .. }) => {
                assert_eq!(seconds, 1000); // 1000000ms diff = 1000s
            }
            _ => panic!("Expected Duration"),
        }
    }

    #[test]
    fn test_eval_function_duration_between_type_error() {
        let result = eval_function("duration_between", &[
            Value::Property(PropertyValue::String("a".to_string())),
            Value::Property(PropertyValue::DateTime(0)),
        ], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_duration_between_too_few_args() {
        let result = eval_function("duration_between", &[Value::Property(PropertyValue::DateTime(0))], None);
        assert!(result.is_err());
    }

    // -- Math functions --

    #[test]
    fn test_eval_function_log_float() {
        let result = eval_function("log", &[Value::Property(PropertyValue::Float(1.0))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 0.0).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_eval_function_log_integer() {
        let result = eval_function("log", &[Value::Property(PropertyValue::Integer(1))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 0.0).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_eval_function_log_type_error() {
        let result = eval_function("log", &[Value::Property(PropertyValue::String("x".to_string()))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_exp_float() {
        let result = eval_function("exp", &[Value::Property(PropertyValue::Float(1.0))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - std::f64::consts::E).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_eval_function_exp_zero() {
        let result = eval_function("exp", &[Value::Property(PropertyValue::Integer(0))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 1.0).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_eval_function_exp_type_error() {
        let result = eval_function("exp", &[Value::Property(PropertyValue::Boolean(true))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_rand() {
        let result = eval_function("rand", &[], None).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => {
                assert!(f >= 0.0 && f < 1.0);
            }
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_eval_function_abs_int() {
        let result = eval_function("abs", &[Value::Property(PropertyValue::Integer(-42))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(42)));
    }

    #[test]
    fn test_eval_function_abs_float() {
        let result = eval_function("abs", &[Value::Property(PropertyValue::Float(-3.14))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 3.14).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_eval_function_abs_type_error() {
        let result = eval_function("abs", &[Value::Property(PropertyValue::String("x".to_string()))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_ceil_float() {
        let result = eval_function("ceil", &[Value::Property(PropertyValue::Float(3.2))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(4)));
    }

    #[test]
    fn test_eval_function_ceil_int() {
        let result = eval_function("ceil", &[Value::Property(PropertyValue::Integer(3))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(3)));
    }

    #[test]
    fn test_eval_function_floor_float() {
        let result = eval_function("floor", &[Value::Property(PropertyValue::Float(3.9))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(3)));
    }

    #[test]
    fn test_eval_function_floor_int() {
        let result = eval_function("floor", &[Value::Property(PropertyValue::Integer(5))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(5)));
    }

    #[test]
    fn test_eval_function_round_float() {
        let result = eval_function("round", &[Value::Property(PropertyValue::Float(3.5))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(4)));
    }

    #[test]
    fn test_eval_function_round_int() {
        let result = eval_function("round", &[Value::Property(PropertyValue::Integer(7))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(7)));
    }

    #[test]
    fn test_eval_function_sqrt_float() {
        let result = eval_function("sqrt", &[Value::Property(PropertyValue::Float(16.0))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 4.0).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_eval_function_sqrt_int() {
        let result = eval_function("sqrt", &[Value::Property(PropertyValue::Integer(9))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 3.0).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_eval_function_sign_positive() {
        let result = eval_function("sign", &[Value::Property(PropertyValue::Integer(42))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(1)));
    }

    #[test]
    fn test_eval_function_sign_negative() {
        let result = eval_function("sign", &[Value::Property(PropertyValue::Integer(-5))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(-1)));
    }

    #[test]
    fn test_eval_function_sign_zero() {
        let result = eval_function("sign", &[Value::Property(PropertyValue::Integer(0))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(0)));
    }

    #[test]
    fn test_eval_function_sign_float() {
        let result = eval_function("sign", &[Value::Property(PropertyValue::Float(-2.5))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(-1)));
    }

    #[test]
    fn test_eval_function_sign_float_zero() {
        let result = eval_function("sign", &[Value::Property(PropertyValue::Float(0.0))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(0)));
    }

    // -- String edge-case functions --

    #[test]
    fn test_eval_function_ltrim() {
        let result = eval_function("ltrim", &[Value::Property(PropertyValue::String("  hello  ".to_string()))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("hello  ".to_string())));
    }

    #[test]
    fn test_eval_function_rtrim() {
        let result = eval_function("rtrim", &[Value::Property(PropertyValue::String("  hello  ".to_string()))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("  hello".to_string())));
    }

    #[test]
    fn test_eval_function_trim() {
        let result = eval_function("trim", &[Value::Property(PropertyValue::String("  hello  ".to_string()))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("hello".to_string())));
    }

    #[test]
    fn test_eval_function_tostring_integer() {
        let result = eval_function("tostring", &[Value::Property(PropertyValue::Integer(42))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("42".to_string())));
    }

    #[test]
    fn test_eval_function_tostring_boolean() {
        let result = eval_function("tostring", &[Value::Property(PropertyValue::Boolean(true))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("true".to_string())));
    }

    #[test]
    fn test_eval_function_tostring_float() {
        let result = eval_function("tostring", &[Value::Property(PropertyValue::Float(3.14))], None).unwrap();
        match result {
            Value::Property(PropertyValue::String(s)) => assert!(s.starts_with("3.14")),
            _ => panic!("Expected String"),
        }
    }

    #[test]
    fn test_eval_function_tostring_null() {
        // null in, null out — *not* the four-character string "null", which
        // would be indistinguishable from a genuine value and would make
        // `toString(x) = 'null'` true for a missing property. The TCK has no
        // scenario pinning this one, so it was checked against Neo4j 5
        // directly: `toString(null) IS NULL` -> true.
        let result = eval_function("tostring", &[Value::Null], None).unwrap();
        assert_eq!(result, Value::Null);
    }

    #[test]
    fn test_eval_function_tostring_string() {
        let result = eval_function("tostring", &[Value::Property(PropertyValue::String("hello".to_string()))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("hello".to_string())));
    }

    #[test]
    fn test_eval_function_tointeger_string() {
        let result = eval_function("tointeger", &[Value::Property(PropertyValue::String("42".to_string()))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(42)));
    }

    #[test]
    fn test_eval_function_tointeger_bad_string() {
        // Null rather than an error, matching Cypher (#606).
        let result = eval_function("tointeger", &[Value::Property(PropertyValue::String("bad".to_string()))], None);
        assert_eq!(result.unwrap(), Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_eval_function_tointeger_float() {
        let result = eval_function("tointeger", &[Value::Property(PropertyValue::Float(3.9))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(3)));
    }

    #[test]
    fn test_eval_function_tointeger_integer() {
        let result = eval_function("tointeger", &[Value::Property(PropertyValue::Integer(7))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(7)));
    }

    #[test]
    fn test_eval_function_tointeger_type_error() {
        let result = eval_function("tointeger", &[Value::Property(PropertyValue::Boolean(true))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_tofloat_string() {
        let result = eval_function("tofloat", &[Value::Property(PropertyValue::String("3.14".to_string()))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 3.14).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_eval_function_tofloat_bad_string() {
        // Null rather than an error, matching Cypher (#606).
        let result = eval_function("tofloat", &[Value::Property(PropertyValue::String("bad".to_string()))], None);
        assert_eq!(result.unwrap(), Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_eval_function_tofloat_integer() {
        let result = eval_function("tofloat", &[Value::Property(PropertyValue::Integer(5))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 5.0).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_eval_function_tofloat_float() {
        let result = eval_function("tofloat", &[Value::Property(PropertyValue::Float(2.5))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 2.5).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_eval_function_tofloat_type_error() {
        let result = eval_function("tofloat", &[Value::Property(PropertyValue::Boolean(false))], None);
        assert!(result.is_err());
    }

    // -- String manipulation --

    #[test]
    fn test_eval_function_toupper() {
        let result = eval_function("toupper", &[Value::Property(PropertyValue::String("hello".to_string()))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("HELLO".to_string())));
    }

    #[test]
    fn test_eval_function_tolower() {
        let result = eval_function("tolower", &[Value::Property(PropertyValue::String("HELLO".to_string()))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("hello".to_string())));
    }

    #[test]
    fn test_eval_function_replace() {
        let result = eval_function("replace", &[
            Value::Property(PropertyValue::String("hello world".to_string())),
            Value::Property(PropertyValue::String("world".to_string())),
            Value::Property(PropertyValue::String("rust".to_string())),
        ], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("hello rust".to_string())));
    }

    #[test]
    fn test_eval_function_replace_too_few_args() {
        let result = eval_function("replace", &[
            Value::Property(PropertyValue::String("hello".to_string())),
        ], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_substring() {
        let result = eval_function("substring", &[
            Value::Property(PropertyValue::String("hello world".to_string())),
            Value::Property(PropertyValue::Integer(6)),
        ], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("world".to_string())));
    }

    #[test]
    fn test_eval_function_substring_with_length() {
        let result = eval_function("substring", &[
            Value::Property(PropertyValue::String("hello world".to_string())),
            Value::Property(PropertyValue::Integer(0)),
            Value::Property(PropertyValue::Integer(5)),
        ], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("hello".to_string())));
    }

    #[test]
    fn test_eval_function_substring_beyond_end() {
        let result = eval_function("substring", &[
            Value::Property(PropertyValue::String("hi".to_string())),
            Value::Property(PropertyValue::Integer(100)),
        ], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("".to_string())));
    }

    #[test]
    fn test_eval_function_substring_too_few_args() {
        let result = eval_function("substring", &[
            Value::Property(PropertyValue::String("hello".to_string())),
        ], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_left() {
        let result = eval_function("left", &[
            Value::Property(PropertyValue::String("hello".to_string())),
            Value::Property(PropertyValue::Integer(3)),
        ], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("hel".to_string())));
    }

    #[test]
    fn test_eval_function_right() {
        let result = eval_function("right", &[
            Value::Property(PropertyValue::String("hello".to_string())),
            Value::Property(PropertyValue::Integer(3)),
        ], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("llo".to_string())));
    }

    #[test]
    fn test_eval_function_reverse() {
        let result = eval_function("reverse", &[Value::Property(PropertyValue::String("abc".to_string()))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("cba".to_string())));
    }

    // -- Size/length --

    #[test]
    fn test_eval_function_size_string() {
        let result = eval_function("size", &[Value::Property(PropertyValue::String("hello".to_string()))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(5)));
    }

    #[test]
    fn test_eval_function_size_array() {
        let arr = vec![PropertyValue::Integer(1), PropertyValue::Integer(2), PropertyValue::Integer(3)];
        let result = eval_function("size", &[Value::Property(PropertyValue::Array(arr))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(3)));
    }

    #[test]
    fn test_eval_function_length_path() {
        use crate::graph::types::{NodeId, EdgeId};
        let path = Value::Path {
            nodes: vec![NodeId::new(1), NodeId::new(2), NodeId::new(3)],
            edges: vec![EdgeId::new(1), EdgeId::new(2)],
        };
        let result = eval_function("length", &[path], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(2)));
    }

    #[test]
    fn test_eval_function_size_type_error() {
        let result = eval_function("size", &[Value::Property(PropertyValue::Integer(42))], None);
        assert!(result.is_err());
    }

    // -- Path functions --

    #[test]
    fn test_eval_function_nodes() {
        use crate::graph::types::{NodeId, EdgeId};
        let path = Value::Path {
            nodes: vec![NodeId::new(1), NodeId::new(2)],
            edges: vec![EdgeId::new(10)],
        };
        // The nodes themselves, not their ids. This asserted an
        // `Array([1, 2])` -- which is what the function used to return,
        // because a `PropertyValue` cannot hold a node. An id is a
        // plausible-looking answer that no property access can be read from
        // (#652).
        let result = eval_function("nodes", &[path], None).unwrap();
        match result {
            Value::List(items) => {
                assert_eq!(items.len(), 2);
                assert!(matches!(items[0], Value::NodeRef(id) if id.as_u64() == 1));
                assert!(matches!(items[1], Value::NodeRef(id) if id.as_u64() == 2));
            }
            other => panic!("expected a list of nodes, got {other:?}"),
        }
    }

    #[test]
    fn test_eval_function_nodes_type_error() {
        let result = eval_function("nodes", &[Value::Property(PropertyValue::Integer(1))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_relationships() {
        use crate::graph::types::{NodeId, EdgeId};
        let path = Value::Path {
            nodes: vec![NodeId::new(1), NodeId::new(2)],
            edges: vec![EdgeId::new(10)],
        };
        // With no store to resolve against, the element is `Null` rather
        // than an invented edge -- the shape is a list either way, which is
        // what changed (#652).
        let result = eval_function("relationships", &[path], None).unwrap();
        match result {
            Value::List(items) => assert_eq!(items.len(), 1),
            other => panic!("expected a list of relationships, got {other:?}"),
        }
    }

    #[test]
    fn test_eval_function_relationships_type_error() {
        let result = eval_function("relationships", &[Value::Property(PropertyValue::String("x".to_string()))], None);
        assert!(result.is_err());
    }

    // -- startNode/endNode --

    #[test]
    fn test_eval_function_startnode_edgeref() {
        use crate::graph::types::{NodeId, EdgeId, EdgeType};
        let edge = Value::EdgeRef(EdgeId::new(1), NodeId::new(10), NodeId::new(20), EdgeType::new("KNOWS"));
        let result = eval_function("startnode", &[edge], None).unwrap();
        assert_eq!(result, Value::NodeRef(NodeId::new(10)));
    }

    #[test]
    fn test_eval_function_endnode_edgeref() {
        use crate::graph::types::{NodeId, EdgeId, EdgeType};
        let edge = Value::EdgeRef(EdgeId::new(1), NodeId::new(10), NodeId::new(20), EdgeType::new("KNOWS"));
        let result = eval_function("endnode", &[edge], None).unwrap();
        assert_eq!(result, Value::NodeRef(NodeId::new(20)));
    }

    #[test]
    fn test_eval_function_startnode_type_error() {
        let result = eval_function("startnode", &[Value::Property(PropertyValue::Integer(1))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_endnode_type_error() {
        let result = eval_function("endnode", &[Value::Property(PropertyValue::Integer(1))], None);
        assert!(result.is_err());
    }

    // -- range() --

    #[test]
    fn test_eval_function_range_ascending() {
        let result = eval_function("range", &[
            Value::Property(PropertyValue::Integer(1)),
            Value::Property(PropertyValue::Integer(5)),
        ], None).unwrap();
        match result {
            Value::Property(PropertyValue::Array(arr)) => {
                let vals: Vec<i64> = arr.iter().map(|v| v.as_integer().unwrap()).collect();
                assert_eq!(vals, vec![1, 2, 3, 4, 5]);
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_eval_function_range_descending() {
        let result = eval_function("range", &[
            Value::Property(PropertyValue::Integer(5)),
            Value::Property(PropertyValue::Integer(1)),
            Value::Property(PropertyValue::Integer(-1)),
        ], None).unwrap();
        match result {
            Value::Property(PropertyValue::Array(arr)) => {
                let vals: Vec<i64> = arr.iter().map(|v| v.as_integer().unwrap()).collect();
                assert_eq!(vals, vec![5, 4, 3, 2, 1]);
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_eval_function_range_zero_step() {
        let result = eval_function("range", &[
            Value::Property(PropertyValue::Integer(0)),
            Value::Property(PropertyValue::Integer(10)),
            Value::Property(PropertyValue::Integer(0)),
        ], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_range_too_few_args() {
        let result = eval_function("range", &[Value::Property(PropertyValue::Integer(1))], None);
        assert!(result.is_err());
    }

    // -- Predicate / meta functions --

    #[test]
    fn test_eval_function_coalesce_first_non_null() {
        let result = eval_function("coalesce", &[
            Value::Null,
            Value::Property(PropertyValue::Null),
            Value::Property(PropertyValue::Integer(42)),
            Value::Property(PropertyValue::Integer(99)),
        ], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(42)));
    }

    #[test]
    fn test_eval_function_coalesce_all_null() {
        let result = eval_function("coalesce", &[Value::Null, Value::Property(PropertyValue::Null)], None).unwrap();
        assert_eq!(result, Value::Null);
    }

    #[test]
    fn test_eval_function_head() {
        let arr = vec![PropertyValue::Integer(10), PropertyValue::Integer(20)];
        let result = eval_function("head", &[Value::Property(PropertyValue::Array(arr))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(10)));
    }

    #[test]
    fn test_eval_function_head_empty() {
        let result = eval_function("head", &[Value::Property(PropertyValue::Array(vec![]))], None).unwrap();
        assert_eq!(result, Value::Null);
    }

    #[test]
    fn test_eval_function_head_type_error() {
        let result = eval_function("head", &[Value::Property(PropertyValue::Integer(1))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_last() {
        let arr = vec![PropertyValue::Integer(10), PropertyValue::Integer(20)];
        let result = eval_function("last", &[Value::Property(PropertyValue::Array(arr))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(20)));
    }

    #[test]
    fn test_eval_function_last_empty() {
        let result = eval_function("last", &[Value::Property(PropertyValue::Array(vec![]))], None).unwrap();
        assert_eq!(result, Value::Null);
    }

    #[test]
    fn test_eval_function_tail() {
        let arr = vec![PropertyValue::Integer(1), PropertyValue::Integer(2), PropertyValue::Integer(3)];
        let result = eval_function("tail", &[Value::Property(PropertyValue::Array(arr))], None).unwrap();
        match result {
            Value::Property(PropertyValue::Array(arr)) => {
                assert_eq!(arr.len(), 2);
                assert_eq!(arr[0].as_integer(), Some(2));
                assert_eq!(arr[1].as_integer(), Some(3));
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_eval_function_tail_type_error() {
        let result = eval_function("tail", &[Value::Property(PropertyValue::Integer(1))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_eval_function_exists_non_null() {
        let result = eval_function("exists", &[Value::Property(PropertyValue::Integer(42))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_eval_function_exists_null() {
        let result = eval_function("exists", &[Value::Null], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(false)));
    }

    #[test]
    fn test_eval_function_exists_property_null() {
        let result = eval_function("exists", &[Value::Property(PropertyValue::Null)], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(false)));
    }

    #[test]
    fn test_eval_function_unknown() {
        let result = eval_function("no_such_function", &[], None);
        assert!(result.is_err());
    }

    // ========== eval_binary_op tests ==========

    #[test]
    fn test_binary_op_mod_int() {
        let result = eval_binary_op(&BinaryOp::Mod,
            Value::Property(PropertyValue::Integer(10)),
            Value::Property(PropertyValue::Integer(3)),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(1)));
    }

    #[test]
    fn test_binary_op_mod_float() {
        let result = eval_binary_op(&BinaryOp::Mod,
            Value::Property(PropertyValue::Float(10.5)),
            Value::Property(PropertyValue::Float(3.0)),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 1.5).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_binary_op_mod_int_float() {
        let result = eval_binary_op(&BinaryOp::Mod,
            Value::Property(PropertyValue::Integer(10)),
            Value::Property(PropertyValue::Float(3.0)),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 1.0).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_binary_op_mod_float_int() {
        let result = eval_binary_op(&BinaryOp::Mod,
            Value::Property(PropertyValue::Float(10.0)),
            Value::Property(PropertyValue::Integer(3)),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 1.0).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_binary_op_mod_zero() {
        let result = eval_binary_op(&BinaryOp::Mod,
            Value::Property(PropertyValue::Integer(10)),
            Value::Property(PropertyValue::Integer(0)),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_binary_op_mod_type_error() {
        let result = eval_binary_op(&BinaryOp::Mod,
            Value::Property(PropertyValue::String("a".to_string())),
            Value::Property(PropertyValue::Integer(1)),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_binary_op_starts_with() {
        let result = eval_binary_op(&BinaryOp::StartsWith,
            Value::Property(PropertyValue::String("hello world".to_string())),
            Value::Property(PropertyValue::String("hello".to_string())),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_binary_op_starts_with_false() {
        let result = eval_binary_op(&BinaryOp::StartsWith,
            Value::Property(PropertyValue::String("hello world".to_string())),
            Value::Property(PropertyValue::String("world".to_string())),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(false)));
    }

    #[test]
    fn test_binary_op_starts_with_non_string_is_null() {
        // Not an error: `1 STARTS WITH 'x'` is null. openCypher TCK String8/9/10
        // scenario 8 asks for all 36 pairings drawn from
        // `[1, 3.14, true, [], {}, null]` and expects null for every one, and
        // Neo4j 5 agrees (`(1 STARTS WITH 'x') IS NULL` -> true). This test
        // previously asserted the refusal the engine happened to implement.
        let result = eval_binary_op(&BinaryOp::StartsWith,
            Value::Property(PropertyValue::Integer(1)),
            Value::Property(PropertyValue::String("x".to_string())),
        );
        assert_eq!(result.unwrap(), Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_binary_op_ends_with() {
        let result = eval_binary_op(&BinaryOp::EndsWith,
            Value::Property(PropertyValue::String("hello world".to_string())),
            Value::Property(PropertyValue::String("world".to_string())),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_binary_op_ends_with_false() {
        let result = eval_binary_op(&BinaryOp::EndsWith,
            Value::Property(PropertyValue::String("hello world".to_string())),
            Value::Property(PropertyValue::String("hello".to_string())),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(false)));
    }

    #[test]
    fn test_binary_op_ends_with_non_string_is_null() {
        // Not an error: `1 ENDS WITH 'x'` is null. openCypher TCK String8/9/10
        // scenario 8 asks for all 36 pairings drawn from
        // `[1, 3.14, true, [], {}, null]` and expects null for every one, and
        // Neo4j 5 agrees (`(1 ENDS WITH 'x') IS NULL` -> true). This test
        // previously asserted the refusal the engine happened to implement.
        let result = eval_binary_op(&BinaryOp::EndsWith,
            Value::Property(PropertyValue::Integer(1)),
            Value::Property(PropertyValue::String("x".to_string())),
        );
        assert_eq!(result.unwrap(), Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_binary_op_contains() {
        let result = eval_binary_op(&BinaryOp::Contains,
            Value::Property(PropertyValue::String("hello world".to_string())),
            Value::Property(PropertyValue::String("lo wo".to_string())),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_binary_op_contains_false() {
        let result = eval_binary_op(&BinaryOp::Contains,
            Value::Property(PropertyValue::String("hello".to_string())),
            Value::Property(PropertyValue::String("xyz".to_string())),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(false)));
    }

    #[test]
    fn test_binary_op_contains_non_string_is_null() {
        // Not an error: `1 CONTAINS 'x'` is null. openCypher TCK String8/9/10
        // scenario 8 asks for all 36 pairings drawn from
        // `[1, 3.14, true, [], {}, null]` and expects null for every one, and
        // Neo4j 5 agrees (`(1 CONTAINS 'x') IS NULL` -> true). This test
        // previously asserted the refusal the engine happened to implement.
        let result = eval_binary_op(&BinaryOp::Contains,
            Value::Property(PropertyValue::Integer(1)),
            Value::Property(PropertyValue::String("x".to_string())),
        );
        assert_eq!(result.unwrap(), Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_starts_with_null_left() {
        let result = eval_binary_op(&BinaryOp::StartsWith,
            Value::Property(PropertyValue::Null),
            Value::Property(PropertyValue::String("x".to_string())),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_starts_with_null_right() {
        let result = eval_binary_op(&BinaryOp::StartsWith,
            Value::Property(PropertyValue::String("hello".to_string())),
            Value::Property(PropertyValue::Null),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_ends_with_null() {
        let result = eval_binary_op(&BinaryOp::EndsWith,
            Value::Property(PropertyValue::Null),
            Value::Property(PropertyValue::String("x".to_string())),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_contains_null_left() {
        let result = eval_binary_op(&BinaryOp::Contains,
            Value::Property(PropertyValue::Null),
            Value::Property(PropertyValue::String("x".to_string())),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_contains_null_right() {
        let result = eval_binary_op(&BinaryOp::Contains,
            Value::Property(PropertyValue::String("hello".to_string())),
            Value::Property(PropertyValue::Null),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_contains_both_null() {
        let result = eval_binary_op(&BinaryOp::Contains,
            Value::Property(PropertyValue::Null),
            Value::Property(PropertyValue::Null),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_regex_match_null() {
        let result = eval_binary_op(&BinaryOp::RegexMatch,
            Value::Property(PropertyValue::Null),
            Value::Property(PropertyValue::String(".*".to_string())),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_binary_op_in_list() {
        let arr = PropertyValue::Array(vec![
            PropertyValue::Integer(1),
            PropertyValue::Integer(2),
            PropertyValue::Integer(3),
        ]);
        let result = eval_binary_op(&BinaryOp::In,
            Value::Property(PropertyValue::Integer(2)),
            Value::Property(arr),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_binary_op_in_list_false() {
        let arr = PropertyValue::Array(vec![
            PropertyValue::Integer(1),
            PropertyValue::Integer(2),
        ]);
        let result = eval_binary_op(&BinaryOp::In,
            Value::Property(PropertyValue::Integer(5)),
            Value::Property(arr),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(false)));
    }

    #[test]
    fn test_binary_op_in_type_error() {
        let result = eval_binary_op(&BinaryOp::In,
            Value::Property(PropertyValue::Integer(1)),
            Value::Property(PropertyValue::Integer(2)),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_binary_op_regex_match() {
        let result = eval_binary_op(&BinaryOp::RegexMatch,
            Value::Property(PropertyValue::String("hello123".to_string())),
            Value::Property(PropertyValue::String("^hello\\d+$".to_string())),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_binary_op_regex_match_false() {
        let result = eval_binary_op(&BinaryOp::RegexMatch,
            Value::Property(PropertyValue::String("hello".to_string())),
            Value::Property(PropertyValue::String("^\\d+$".to_string())),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(false)));
    }

    #[test]
    fn test_binary_op_regex_invalid() {
        let result = eval_binary_op(&BinaryOp::RegexMatch,
            Value::Property(PropertyValue::String("hello".to_string())),
            Value::Property(PropertyValue::String("[invalid".to_string())),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_binary_op_regex_type_error() {
        let result = eval_binary_op(&BinaryOp::RegexMatch,
            Value::Property(PropertyValue::Integer(1)),
            Value::Property(PropertyValue::String(".*".to_string())),
        );
        assert!(result.is_err());
    }

    // -- Duration arithmetic --

    #[test]
    fn test_binary_op_add_datetime_duration() {
        let dt = PropertyValue::DateTime(0); // epoch
        let dur = PropertyValue::Duration { months: 0, days: 1, seconds: 3600, nanos: 0 };
        let result = eval_binary_op(&BinaryOp::Add,
            Value::Property(dt),
            Value::Property(dur),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::DateTime(ts)) => {
                // 1 day + 1 hour = 90000 seconds = 90000000 ms
                assert_eq!(ts, 90_000_000);
            }
            _ => panic!("Expected DateTime"),
        }
    }

    #[test]
    fn test_binary_op_add_duration_duration() {
        let d1 = PropertyValue::Duration { months: 1, days: 2, seconds: 3, nanos: 4 };
        let d2 = PropertyValue::Duration { months: 10, days: 20, seconds: 30, nanos: 40 };
        let result = eval_binary_op(&BinaryOp::Add,
            Value::Property(d1),
            Value::Property(d2),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Duration { months, days, seconds, nanos }) => {
                assert_eq!(months, 11);
                assert_eq!(days, 22);
                assert_eq!(seconds, 33);
                assert_eq!(nanos, 44);
            }
            _ => panic!("Expected Duration"),
        }
    }

    #[test]
    fn test_binary_op_sub_datetime_duration() {
        // Start at 1 day from epoch
        let dt = PropertyValue::DateTime(86_400_000);
        let dur = PropertyValue::Duration { months: 0, days: 1, seconds: 0, nanos: 0 };
        let result = eval_binary_op(&BinaryOp::Sub,
            Value::Property(dt),
            Value::Property(dur),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::DateTime(ts)) => {
                assert_eq!(ts, 0); // back to epoch
            }
            _ => panic!("Expected DateTime"),
        }
    }

    #[test]
    fn test_binary_op_sub_datetime_datetime() {
        let dt1 = PropertyValue::DateTime(10_000_000);
        let dt2 = PropertyValue::DateTime(5_000_000);
        let result = eval_binary_op(&BinaryOp::Sub,
            Value::Property(dt1),
            Value::Property(dt2),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Duration { seconds, .. }) => {
                assert_eq!(seconds, 5000 % 86400); // 5000s total
            }
            _ => panic!("Expected Duration"),
        }
    }

    #[test]
    fn test_binary_op_sub_duration_duration() {
        let d1 = PropertyValue::Duration { months: 10, days: 20, seconds: 30, nanos: 40 };
        let d2 = PropertyValue::Duration { months: 1, days: 2, seconds: 3, nanos: 4 };
        let result = eval_binary_op(&BinaryOp::Sub,
            Value::Property(d1),
            Value::Property(d2),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Duration { months, days, seconds, nanos }) => {
                assert_eq!(months, 9);
                assert_eq!(days, 18);
                assert_eq!(seconds, 27);
                assert_eq!(nanos, 36);
            }
            _ => panic!("Expected Duration"),
        }
    }

    // -- String concatenation --

    #[test]
    fn test_binary_op_add_strings() {
        let result = eval_binary_op(&BinaryOp::Add,
            Value::Property(PropertyValue::String("hello ".to_string())),
            Value::Property(PropertyValue::String("world".to_string())),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("hello world".to_string())));
    }

    // -- Numeric cross-type operations --

    #[test]
    fn test_binary_op_add_int_float() {
        let result = eval_binary_op(&BinaryOp::Add,
            Value::Property(PropertyValue::Integer(1)),
            Value::Property(PropertyValue::Float(2.5)),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 3.5).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_binary_op_sub_float_int() {
        let result = eval_binary_op(&BinaryOp::Sub,
            Value::Property(PropertyValue::Float(5.0)),
            Value::Property(PropertyValue::Integer(2)),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 3.0).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_binary_op_mul_int_float() {
        let result = eval_binary_op(&BinaryOp::Mul,
            Value::Property(PropertyValue::Integer(3)),
            Value::Property(PropertyValue::Float(2.0)),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 6.0).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_binary_op_div_int_zero() {
        let result = eval_binary_op(&BinaryOp::Div,
            Value::Property(PropertyValue::Integer(10)),
            Value::Property(PropertyValue::Integer(0)),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_binary_op_div_int_float() {
        let result = eval_binary_op(&BinaryOp::Div,
            Value::Property(PropertyValue::Integer(10)),
            Value::Property(PropertyValue::Float(4.0)),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - 2.5).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    // -- Eq/Ne with Null --

    #[test]
    fn test_binary_op_eq_null() {
        let result = eval_binary_op(&BinaryOp::Eq,
            Value::Property(PropertyValue::Null),
            Value::Property(PropertyValue::Null),
        ).unwrap();
        // Cypher: null = null is *unknown*, not true. This is why `IS NULL` exists as a
        // separate operator -- equality can never confirm nullness.
        assert_eq!(result, Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_binary_op_ne_null_vs_int() {
        let result = eval_binary_op(&BinaryOp::Ne,
            Value::Property(PropertyValue::Null),
            Value::Property(PropertyValue::Integer(1)),
        ).unwrap();
        // Unknown, not true -- a WHERE must exclude the row rather than keep it.
        assert_eq!(result, Value::Property(PropertyValue::Null));
    }

    // -- And/Or type errors --

    #[test]
    fn test_binary_op_and_type_error() {
        let result = eval_binary_op(&BinaryOp::And,
            Value::Property(PropertyValue::Integer(1)),
            Value::Property(PropertyValue::Boolean(true)),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_binary_op_or_type_error() {
        let result = eval_binary_op(&BinaryOp::Or,
            Value::Property(PropertyValue::String("a".to_string())),
            Value::Property(PropertyValue::Boolean(false)),
        );
        assert!(result.is_err());
    }

    // -- And/Or valid --

    #[test]
    fn test_binary_op_and_true() {
        let result = eval_binary_op(&BinaryOp::And,
            Value::Property(PropertyValue::Boolean(true)),
            Value::Property(PropertyValue::Boolean(true)),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_binary_op_and_false() {
        let result = eval_binary_op(&BinaryOp::And,
            Value::Property(PropertyValue::Boolean(true)),
            Value::Property(PropertyValue::Boolean(false)),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(false)));
    }

    #[test]
    fn test_binary_op_or_true() {
        let result = eval_binary_op(&BinaryOp::Or,
            Value::Property(PropertyValue::Boolean(false)),
            Value::Property(PropertyValue::Boolean(true)),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_binary_op_or_false() {
        let result = eval_binary_op(&BinaryOp::Or,
            Value::Property(PropertyValue::Boolean(false)),
            Value::Property(PropertyValue::Boolean(false)),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(false)));
    }

    // -- Add type errors --

    #[test]
    fn test_binary_op_add_type_error() {
        let result = eval_binary_op(&BinaryOp::Add,
            Value::Property(PropertyValue::Boolean(true)),
            Value::Property(PropertyValue::Integer(1)),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_binary_op_sub_type_error() {
        let result = eval_binary_op(&BinaryOp::Sub,
            Value::Property(PropertyValue::String("a".to_string())),
            Value::Property(PropertyValue::Integer(1)),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_binary_op_mul_type_error() {
        let result = eval_binary_op(&BinaryOp::Mul,
            Value::Property(PropertyValue::String("a".to_string())),
            Value::Property(PropertyValue::Integer(1)),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_binary_op_div_type_error() {
        let result = eval_binary_op(&BinaryOp::Div,
            Value::Property(PropertyValue::Boolean(true)),
            Value::Property(PropertyValue::Integer(1)),
        );
        assert!(result.is_err());
    }

    // -- Non-property Value type error in binary op --

    #[test]
    fn test_binary_op_non_property_left() {
        use crate::graph::types::NodeId;
        let result = eval_binary_op(&BinaryOp::Add,
            Value::NodeRef(NodeId::new(1)),
            Value::Property(PropertyValue::Integer(1)),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_binary_op_non_property_right() {
        use crate::graph::types::NodeId;
        let result = eval_binary_op(&BinaryOp::Add,
            Value::Property(PropertyValue::Integer(1)),
            Value::NodeRef(NodeId::new(1)),
        );
        assert!(result.is_err());
    }

    // -- Null handling in binary op --

    #[test]
    fn test_binary_op_null_value_left() {
        let result = eval_binary_op(&BinaryOp::Eq,
            Value::Null,
            Value::Property(PropertyValue::Integer(1)),
        ).unwrap();
        // Unknown. Filters coerce this to "exclude", so the observable WHERE behaviour is
        // unchanged from the old `false`, but NOT(unknown) is unknown -- not true.
        assert_eq!(result, Value::Property(PropertyValue::Null));
    }

    // -- Comparison operators --

    #[test]
    fn test_binary_op_lt() {
        let result = eval_binary_op(&BinaryOp::Lt,
            Value::Property(PropertyValue::Integer(1)),
            Value::Property(PropertyValue::Integer(2)),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_binary_op_le_equal() {
        let result = eval_binary_op(&BinaryOp::Le,
            Value::Property(PropertyValue::Integer(2)),
            Value::Property(PropertyValue::Integer(2)),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_binary_op_gt() {
        let result = eval_binary_op(&BinaryOp::Gt,
            Value::Property(PropertyValue::Integer(3)),
            Value::Property(PropertyValue::Integer(2)),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_binary_op_ge_equal() {
        let result = eval_binary_op(&BinaryOp::Ge,
            Value::Property(PropertyValue::Integer(2)),
            Value::Property(PropertyValue::Integer(2)),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_binary_op_lt_false() {
        let result = eval_binary_op(&BinaryOp::Lt,
            Value::Property(PropertyValue::Integer(5)),
            Value::Property(PropertyValue::Integer(2)),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(false)));
    }

    // ========== eval_unary_op tests ==========

    #[test]
    fn test_unary_op_is_null_true() {
        let result = eval_unary_op(&UnaryOp::IsNull, Value::Null).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_unary_op_is_null_property_null() {
        let result = eval_unary_op(&UnaryOp::IsNull, Value::Property(PropertyValue::Null)).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_unary_op_is_null_false() {
        let result = eval_unary_op(&UnaryOp::IsNull, Value::Property(PropertyValue::Integer(1))).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(false)));
    }

    #[test]
    fn test_unary_op_is_not_null_true() {
        let result = eval_unary_op(&UnaryOp::IsNotNull, Value::Property(PropertyValue::Integer(1))).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_unary_op_is_not_null_false() {
        let result = eval_unary_op(&UnaryOp::IsNotNull, Value::Null).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(false)));
    }

    #[test]
    fn test_unary_op_not_true() {
        let result = eval_unary_op(&UnaryOp::Not, Value::Property(PropertyValue::Boolean(true))).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(false)));
    }

    #[test]
    fn test_unary_op_not_false() {
        let result = eval_unary_op(&UnaryOp::Not, Value::Property(PropertyValue::Boolean(false))).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_unary_op_not_type_error() {
        let result = eval_unary_op(&UnaryOp::Not, Value::Property(PropertyValue::Integer(1)));
        assert!(result.is_err());
    }

    #[test]
    fn test_unary_op_not_null() {
        let result = eval_unary_op(&UnaryOp::Not, Value::Property(PropertyValue::Null)).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_unary_op_not_value_null() {
        let result = eval_unary_op(&UnaryOp::Not, Value::Null).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Null));
    }

    #[test]
    fn test_unary_op_minus_int() {
        let result = eval_unary_op(&UnaryOp::Minus, Value::Property(PropertyValue::Integer(42))).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(-42)));
    }

    #[test]
    fn test_unary_op_minus_float() {
        let result = eval_unary_op(&UnaryOp::Minus, Value::Property(PropertyValue::Float(3.14))).unwrap();
        match result {
            Value::Property(PropertyValue::Float(f)) => assert!((f - (-3.14)).abs() < 1e-10),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_unary_op_minus_type_error() {
        let store = GraphStore::new();
        for (operand, expected) in [
            (PropertyValue::String("a".to_string()), "String"),
            (PropertyValue::Boolean(true), "Boolean"),
            (
                PropertyValue::Array(vec![PropertyValue::Integer(1)]),
                "Array",
            ),
        ] {
            let expr = Expression::Unary {
                op: UnaryOp::Minus,
                expr: Box::new(Expression::Literal(operand)),
            };
            let filter = FilterOperator::new(Box::new(SingleRowOperator::new()), expr.clone());
            let record = Record::new();
            let message = format!("Negation requires a number, got {expected}");
            for result in [
                eval_expression(&expr, &record, &store),
                filter.evaluate_expression(&expr, &record, &store),
            ] {
                match result.unwrap_err() {
                    ExecutionError::TypeError(actual) => assert_eq!(actual, message),
                    error => panic!("expected a type error, got {error}"),
                }
            }
        }
    }

    #[test]
    fn test_unary_op_minus_null() {
        for operand in [Value::Null, Value::Property(PropertyValue::Null)] {
            let result = eval_unary_op(&UnaryOp::Minus, operand).unwrap();
            assert_eq!(result, Value::Property(PropertyValue::Null));
        }
    }

    #[test]
    fn test_unary_op_minus_overflow() {
        let operand = Value::Property(PropertyValue::Integer(i64::MIN));
        let error = eval_unary_op(&UnaryOp::Minus, operand).unwrap_err();
        match error {
            ExecutionError::RuntimeError(message) => {
                assert_eq!(
                    message,
                    "numeric value out of range: -(-9223372036854775808)"
                );
            }
            error => panic!("expected a runtime error, got {error}"),
        }
    }

    // ========== eval_index + eval_list_slice tests ==========

    #[test]
    fn test_eval_index_array_positive() {
        let arr = Value::Property(PropertyValue::Array(vec![
            PropertyValue::Integer(10),
            PropertyValue::Integer(20),
            PropertyValue::Integer(30),
        ]));
        let result = eval_index(arr, Value::Property(PropertyValue::Integer(1)), &GraphStore::new()).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(20)));
    }

    #[test]
    fn test_eval_index_array_negative() {
        let arr = Value::Property(PropertyValue::Array(vec![
            PropertyValue::Integer(10),
            PropertyValue::Integer(20),
            PropertyValue::Integer(30),
        ]));
        let result = eval_index(arr, Value::Property(PropertyValue::Integer(-1)), &GraphStore::new()).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(30)));
    }

    #[test]
    fn test_eval_index_array_out_of_bounds() {
        let arr = Value::Property(PropertyValue::Array(vec![PropertyValue::Integer(10)]));
        let result = eval_index(arr, Value::Property(PropertyValue::Integer(5)), &GraphStore::new()).unwrap();
        assert_eq!(result, Value::Null);
    }

    #[test]
    fn test_eval_index_map() {
        let mut map = HashMap::new();
        map.insert("key".to_string(), PropertyValue::Integer(42));
        let result = eval_index(
            Value::Property(PropertyValue::Map(map)),
            Value::Property(PropertyValue::String("key".to_string())),
            &GraphStore::new(),
        ).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(42)));
    }

    #[test]
    fn test_eval_index_map_missing_key() {
        let mut map = HashMap::new();
        map.insert("key".to_string(), PropertyValue::Integer(42));
        let result = eval_index(
            Value::Property(PropertyValue::Map(map)),
            Value::Property(PropertyValue::String("missing".to_string())),
            &GraphStore::new(),
        ).unwrap();
        assert_eq!(result, Value::Null);
    }

    /// Indexing a non-collection is a **type error**, not null (#789).
    ///
    /// This asserted `Value::Null`, which was the behaviour and is not
    /// Cypher's: `List1 [6]` expects `TypeError: InvalidArgumentType` for
    /// `true[0]`, `123[0]`, `4.7[0]` and `'1'[0]`. The test encoded the defect,
    /// checked against the TCK rather than against the new code.
    ///
    /// The distinction it destroyed is the useful one: a list with no element
    /// 5 is a different thing from a value that was never a list. The
    /// neighbouring `test_eval_index_map_missing_key` still asserts null, and
    /// still passes, because a missing key genuinely is null.
    #[test]
    fn test_eval_index_non_collection() {
        let err = eval_index(
            Value::Property(PropertyValue::Integer(1)),
            Value::Property(PropertyValue::Integer(0)),
            &GraphStore::new(),
        )
        .expect_err("indexing an integer is a type error");
        assert!(
            format!("{err:?}").contains("not a list or a map"),
            "the message should name the problem: {err:?}"
        );
    }

    #[test]
    fn test_eval_list_slice_range() {
        let arr = Value::Property(PropertyValue::Array(vec![
            PropertyValue::Integer(10),
            PropertyValue::Integer(20),
            PropertyValue::Integer(30),
            PropertyValue::Integer(40),
            PropertyValue::Integer(50),
        ]));
        let result = eval_list_slice(
            arr,
            Some(Value::Property(PropertyValue::Integer(1))),
            Some(Value::Property(PropertyValue::Integer(3))),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Array(arr)) => {
                assert_eq!(arr.len(), 2);
                assert_eq!(arr[0].as_integer(), Some(20));
                assert_eq!(arr[1].as_integer(), Some(30));
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_eval_list_slice_negative_start() {
        let arr = Value::Property(PropertyValue::Array(vec![
            PropertyValue::Integer(10),
            PropertyValue::Integer(20),
            PropertyValue::Integer(30),
        ]));
        let result = eval_list_slice(
            arr,
            Some(Value::Property(PropertyValue::Integer(-2))),
            None,
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Array(arr)) => {
                assert_eq!(arr.len(), 2);
                assert_eq!(arr[0].as_integer(), Some(20));
                assert_eq!(arr[1].as_integer(), Some(30));
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_eval_list_slice_from_start() {
        let arr = Value::Property(PropertyValue::Array(vec![
            PropertyValue::Integer(10),
            PropertyValue::Integer(20),
            PropertyValue::Integer(30),
        ]));
        let result = eval_list_slice(
            arr,
            None,
            Some(Value::Property(PropertyValue::Integer(2))),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Array(arr)) => {
                assert_eq!(arr.len(), 2);
                assert_eq!(arr[0].as_integer(), Some(10));
                assert_eq!(arr[1].as_integer(), Some(20));
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_eval_list_slice_empty_result() {
        let arr = Value::Property(PropertyValue::Array(vec![
            PropertyValue::Integer(10),
        ]));
        let result = eval_list_slice(
            arr,
            Some(Value::Property(PropertyValue::Integer(3))),
            Some(Value::Property(PropertyValue::Integer(5))),
        ).unwrap();
        match result {
            Value::Property(PropertyValue::Array(arr)) => assert!(arr.is_empty()),
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_eval_list_slice_non_array() {
        let result = eval_list_slice(
            Value::Property(PropertyValue::Integer(1)),
            None,
            None,
        ).unwrap();
        assert_eq!(result, Value::Null);
    }

    // -- id/labels/type/keys/exists meta functions --

    #[test]
    fn test_eval_function_id_noderef() {
        use crate::graph::types::NodeId;
        let result = eval_function("id", &[Value::NodeRef(NodeId::new(42))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(42)));
    }

    #[test]
    fn test_eval_function_id_edgeref() {
        use crate::graph::types::{NodeId, EdgeId, EdgeType};
        let result = eval_function("id", &[Value::EdgeRef(EdgeId::new(7), NodeId::new(1), NodeId::new(2), EdgeType::new("R"))], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::Integer(7)));
    }

    #[test]
    fn test_eval_function_id_type_error() {
        let result = eval_function("id", &[Value::Property(PropertyValue::Integer(1))], None);
        assert!(result.is_err());
    }

    #[test]
    fn test_labels_with_noderef() {
        use crate::graph::types::NodeId;

        let mut store = GraphStore::new();
        let nid = store.create_node("Person");
        store.get_node_mut(nid).unwrap().add_label(crate::graph::types::Label::new("Employee"));

        let result = eval_function("labels", &[Value::NodeRef(nid)], Some(&store)).unwrap();
        match result {
            Value::Property(PropertyValue::Array(arr)) => {
                let labels: Vec<String> = arr.iter().map(|v| v.as_string().unwrap().to_string()).collect();
                assert!(labels.contains(&"Person".to_string()));
                assert!(labels.contains(&"Employee".to_string()));
            }
            _ => panic!("Expected array from labels()"),
        }
    }

    #[test]
    fn test_type_with_edgeref() {
        use crate::graph::types::{NodeId, EdgeId, EdgeType};

        let result = eval_function("type", &[
            Value::EdgeRef(EdgeId::new(1), NodeId::new(10), NodeId::new(20), EdgeType::new("KNOWS"))
        ], None).unwrap();
        assert_eq!(result, Value::Property(PropertyValue::String("KNOWS".to_string())));
    }

    #[test]
    fn test_keys_with_noderef() {
        use crate::graph::types::NodeId;

        let mut store = GraphStore::new();
        let nid = store.create_node("Person");
        store.get_node_mut(nid).unwrap().set_property("name", "Alice");
        store.get_node_mut(nid).unwrap().set_property("age", 30i64);

        let result = eval_function("keys", &[Value::NodeRef(nid)], Some(&store)).unwrap();
        match result {
            Value::Property(PropertyValue::Array(arr)) => {
                let keys: Vec<String> = arr.iter().map(|v| v.as_string().unwrap().to_string()).collect();
                assert!(keys.contains(&"name".to_string()));
                assert!(keys.contains(&"age".to_string()));
            }
            _ => panic!("Expected array from keys()"),
        }
    }

    #[test]
    fn test_keys_with_edgeref() {
        use crate::graph::types::{NodeId, EdgeId, EdgeType};

        let mut store = GraphStore::new();
        let n1 = store.create_node("A");
        let n2 = store.create_node("B");
        let eid = store.create_edge(n1, n2, "REL").unwrap();
        store.set_edge_property_sparse(eid, "weight", PropertyValue::Float(1.5));

        let edge = store.get_edge(eid).unwrap();
        let result = eval_function("keys", &[
            Value::EdgeRef(eid, edge.source, edge.target, edge.edge_type.clone())
        ], Some(&store)).unwrap();
        match result {
            Value::Property(PropertyValue::Array(arr)) => {
                let keys: Vec<String> = arr.iter().map(|v| v.as_string().unwrap().to_string()).collect();
                assert!(keys.contains(&"weight".to_string()));
            }
            _ => panic!("Expected array from keys()"),
        }
    }

    // ---- ExpandIntoOperator tests (TDD) ----

    #[test]
    fn test_expand_into_basic() {
        use crate::graph::types::NodeId;

        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");
        let _eid = store.create_edge(n1, n2, "KNOWS").unwrap();

        // Create input that provides both source and target
        let mut records = Vec::new();
        let mut r = Record::new();
        r.bind("a".to_string(), Value::NodeRef(n1));
        r.bind("b".to_string(), Value::NodeRef(n2));
        records.push(r);

        // Use CartesianProductOperator isn't suitable here, so we build a simple mock
        // by using a NodeByIdOperator for `a` and manually creating input records.
        // Instead, let's just test with a WithBarrier-like approach: produce a batch
        // Actually, simplest: use a custom input that yields our records
        let input = Box::new(StaticInputOperator { records, index: 0 });

        let mut op = ExpandIntoOperator::new(
            input,
            "a".to_string(),
            "b".to_string(),
            Some("KNOWS".to_string()),
            None,
        );

        let result = op.next(&store).unwrap();
        assert!(result.is_some());

        // No more records
        let result2 = op.next(&store).unwrap();
        assert!(result2.is_none());
    }

    #[test]
    fn test_expand_into_no_edge() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");
        // No edge between n1 and n2

        let mut records = Vec::new();
        let mut r = Record::new();
        r.bind("a".to_string(), Value::NodeRef(n1));
        r.bind("b".to_string(), Value::NodeRef(n2));
        records.push(r);

        let input = Box::new(StaticInputOperator { records, index: 0 });
        let mut op = ExpandIntoOperator::new(
            input,
            "a".to_string(),
            "b".to_string(),
            Some("KNOWS".to_string()),
            None,
        );

        let result = op.next(&store).unwrap();
        assert!(result.is_none()); // Record filtered out
    }

    #[test]
    fn test_expand_into_with_edge_binding() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");
        let eid = store.create_edge(n1, n2, "KNOWS").unwrap();

        let mut records = Vec::new();
        let mut r = Record::new();
        r.bind("a".to_string(), Value::NodeRef(n1));
        r.bind("b".to_string(), Value::NodeRef(n2));
        records.push(r);

        let input = Box::new(StaticInputOperator { records, index: 0 });
        let mut op = ExpandIntoOperator::new(
            input,
            "a".to_string(),
            "b".to_string(),
            Some("KNOWS".to_string()),
            Some("r".to_string()),
        );

        let result = op.next(&store).unwrap().unwrap();
        // Edge should be bound
        let edge_val = result.get("r").unwrap();
        assert_eq!(edge_val.edge_id(), Some(eid));
    }

    #[test]
    fn test_expand_into_emits_once_per_parallel_edge() {
        // Two parallel KNOWS are two matches of (a)-[r:KNOWS]->(b) (#1616).
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");
        let e1 = store.create_edge(n1, n2, "KNOWS").unwrap();
        let e2 = store.create_edge(n1, n2, "KNOWS").unwrap();
        store.create_edge(n1, n2, "LIKES").unwrap();

        let mut r = Record::new();
        r.bind("a".to_string(), Value::NodeRef(n1));
        r.bind("b".to_string(), Value::NodeRef(n2));
        let input = Box::new(StaticInputOperator { records: vec![r], index: 0 });
        let mut op = ExpandIntoOperator::new(input, "a".to_string(), "b".to_string(), Some("KNOWS".to_string()), Some("r".to_string()));

        let mut got = Vec::new();
        while let Some(rec) = op.next(&store).unwrap() {
            got.push(rec.get("r").unwrap().edge_id().unwrap());
        }
        got.sort();
        let mut want = vec![e1, e2];
        want.sort();
        assert_eq!(got, want);
    }

    #[test]
    fn test_expand_into_describe() {
        let input = Box::new(StaticInputOperator { records: Vec::new(), index: 0 });
        let op = ExpandIntoOperator::new(
            input,
            "a".to_string(),
            "b".to_string(),
            Some("KNOWS".to_string()),
            None,
        );
        let desc = op.describe();
        assert_eq!(desc.name, "ExpandInto");
        assert!(desc.details.contains("KNOWS"));
    }

    // ---- NodeByIdOperator tests (TDD) ----

    #[test]
    fn test_node_by_id_operator() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");
        let n3 = store.create_node("Company");

        let mut op = NodeByIdOperator::new(vec![n1, n3], "n".to_string());

        let r1 = op.next(&store).unwrap().unwrap();
        assert_eq!(r1.get("n").unwrap().node_id(), Some(n1));

        let r2 = op.next(&store).unwrap().unwrap();
        assert_eq!(r2.get("n").unwrap().node_id(), Some(n3));

        let r3 = op.next(&store).unwrap();
        assert!(r3.is_none());
    }

    #[test]
    fn test_node_by_id_operator_deleted_node() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");
        store.delete_node("default", n1).unwrap();

        let mut op = NodeByIdOperator::new(vec![n1, n2], "n".to_string());

        // n1 is deleted, should skip it
        let r1 = op.next(&store).unwrap().unwrap();
        assert_eq!(r1.get("n").unwrap().node_id(), Some(n2));

        let r2 = op.next(&store).unwrap();
        assert!(r2.is_none());
    }

    #[test]
    fn test_node_by_id_operator_reset() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");

        let mut op = NodeByIdOperator::new(vec![n1], "n".to_string());
        let _ = op.next(&store).unwrap();
        assert!(op.next(&store).unwrap().is_none());

        op.reset();
        let r = op.next(&store).unwrap();
        assert!(r.is_some());
    }

    /// Helper: a simple operator that yields pre-built records (for testing downstream operators)
    struct StaticInputOperator {
        records: Vec<Record>,
        index: usize,
    }

    impl PhysicalOperator for StaticInputOperator {
        fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
            if self.index < self.records.len() {
                let r = self.records[self.index].clone();
                self.index += 1;
                Ok(Some(r))
            } else {
                Ok(None)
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
            if records.is_empty() { Ok(None) } else { Ok(Some(RecordBatch { records, columns: Vec::new(), plan_hash: None })) }
        }

        fn reset(&mut self) {
            self.index = 0;
        }

        fn describe(&self) -> OperatorDescription {
            OperatorDescription {
                name: "StaticInput".to_string(),
                details: format!("{} records", self.records.len()),
                children: Vec::new(),
            }
        }
    }

    // ========== Three-valued logic tests (Cypher AND/OR with nulls) ==========

    fn prop(v: PropertyValue) -> Value { Value::Property(v) }

    #[test]
    fn test_and_false_short_circuits_null() {
        // false AND null → false (short-circuit). Previously errored with "AND requires booleans".
        let r = eval_binary_op(&BinaryOp::And, prop(PropertyValue::Boolean(false)), prop(PropertyValue::Null)).unwrap();
        assert_eq!(r, prop(PropertyValue::Boolean(false)));
        let r = eval_binary_op(&BinaryOp::And, prop(PropertyValue::Null), prop(PropertyValue::Boolean(false))).unwrap();
        assert_eq!(r, prop(PropertyValue::Boolean(false)));
    }

    #[test]
    fn test_and_true_with_null_is_null() {
        let r = eval_binary_op(&BinaryOp::And, prop(PropertyValue::Boolean(true)), prop(PropertyValue::Null)).unwrap();
        assert_eq!(r, prop(PropertyValue::Null));
        let r = eval_binary_op(&BinaryOp::And, prop(PropertyValue::Null), prop(PropertyValue::Boolean(true))).unwrap();
        assert_eq!(r, prop(PropertyValue::Null));
    }

    #[test]
    fn test_and_null_null_is_null() {
        let r = eval_binary_op(&BinaryOp::And, prop(PropertyValue::Null), prop(PropertyValue::Null)).unwrap();
        assert_eq!(r, prop(PropertyValue::Null));
    }

    #[test]
    fn test_or_true_short_circuits_null() {
        let r = eval_binary_op(&BinaryOp::Or, prop(PropertyValue::Boolean(true)), prop(PropertyValue::Null)).unwrap();
        assert_eq!(r, prop(PropertyValue::Boolean(true)));
        let r = eval_binary_op(&BinaryOp::Or, prop(PropertyValue::Null), prop(PropertyValue::Boolean(true))).unwrap();
        assert_eq!(r, prop(PropertyValue::Boolean(true)));
    }

    #[test]
    fn test_or_false_with_null_is_null() {
        let r = eval_binary_op(&BinaryOp::Or, prop(PropertyValue::Boolean(false)), prop(PropertyValue::Null)).unwrap();
        assert_eq!(r, prop(PropertyValue::Null));
        let r = eval_binary_op(&BinaryOp::Or, prop(PropertyValue::Null), prop(PropertyValue::Boolean(false))).unwrap();
        assert_eq!(r, prop(PropertyValue::Null));
    }

    #[test]
    fn test_is_not_null_and_contains_on_null_property() {
        // Regression: WHERE p.name IS NOT NULL AND p.name CONTAINS 'x'
        // When p.name is NULL: IS NOT NULL → false, CONTAINS → null.
        // false AND null must short-circuit to false, not error.
        let is_not_null = eval_unary_op(&UnaryOp::IsNotNull, Value::Null).unwrap();
        let contains_on_null = Value::Property(PropertyValue::Null); // CONTAINS on null returns null
        let r = eval_binary_op(&BinaryOp::And, is_not_null, contains_on_null).unwrap();
        assert_eq!(r, prop(PropertyValue::Boolean(false)));
    }
}

/// `WHERE p ... ORDER BY p` reads `p` once per row, not once in the filter and
/// again for the sort key (#593).
#[cfg(test)]
mod filter_sort_single_read {
    use super::*;
    use crate::graph::storage::columnar::COLUMN_READS;
    use crate::query::executor::QueryExecutor;
    use crate::query::parser::parse_query;

    const N: usize = 2_000;

    fn reads<T>(f: impl FnOnce() -> T) -> (T, u64) {
        let before = COLUMN_READS.with(|c| c.get());
        let out = f();
        (out, COLUMN_READS.with(|c| c.get()) - before)
    }

    /// `N` nodes whose `p` is a scattered integer, every seventh without one.
    fn int_store() -> GraphStore {
        let mut store = GraphStore::new();
        for i in 0..N {
            let n = store.create_node("L");
            if i % 7 != 0 {
                store.set_node_property("default", n, "p", ((i * 7919) % N) as i64).unwrap();
            }
            store.set_node_property("default", n, "q", (i % 13) as i64).unwrap();
        }
        store
    }

    /// Node ids of `n` in result order, and the column reads the query made.
    fn run(store: &GraphStore, cypher: &str) -> (Vec<u64>, u64) {
        let q = parse_query(cypher).unwrap_or_else(|e| panic!("`{cypher}`: {e}"));
        // Warm once: plan caches are not what is counted.
        QueryExecutor::new(store).execute(&q).unwrap();
        let (out, n) = reads(|| QueryExecutor::new(store).execute(&q).unwrap());
        let ids = out
            .records
            .iter()
            .map(|r| value_node_id(r.get("n").expect("n")).expect("n is a node").as_u64())
            .collect();
        (ids, n)
    }

    #[test]
    fn filter_then_sort_reads_the_property_once_per_surviving_row() {
        let store = int_store();
        // The same filter without the sort: every row read once.
        let (unsorted, filter_only) = run(&store, "MATCH (n:L) WHERE n.p > 500 RETURN n");
        let (sorted, with_sort) = run(&store, "MATCH (n:L) WHERE n.p > 500 RETURN n ORDER BY n.p");
        let survivors = sorted.len() as u64;
        assert_eq!(survivors, unsorted.len() as u64);
        assert!(survivors > N as u64 / 2, "{survivors} of {N} rows survive");
        // The filter's own reads are the same with or without the sort, so the
        // difference is what the sort read: 0 per row when it reuses the
        // filter's value, 1 when it reads again.
        let per_survivor = 1.0 + (with_sort - filter_only) as f64 / survivors as f64;
        eprintln!(
            "filter only: {filter_only} reads; with ORDER BY: {with_sort}; \
             {per_survivor} reads of n.p per surviving row"
        );
        assert_eq!(
            with_sort, filter_only,
            "ORDER BY n.p under WHERE n.p re-read n.p: {per_survivor} reads per surviving row, want 1"
        );
    }

    #[test]
    fn a_sort_on_another_property_still_reads_it() {
        let store = int_store();
        let (unsorted, filter_only) = run(&store, "MATCH (n:L) WHERE n.p > 500 RETURN n");
        let (_, with_sort) = run(&store, "MATCH (n:L) WHERE n.p > 500 RETURN n ORDER BY n.q");
        assert_eq!(with_sort, filter_only + unsorted.len() as u64);
    }

    /// Rows binding `n` to nodes whose `p` covers integers, floats (NaN too),
    /// strings, booleans, dates, lists, and absent.
    fn mixed() -> (GraphStore, Vec<Record>) {
        let mut store = GraphStore::new();
        let mut rows = Vec::new();
        for i in 0..600usize {
            let n = store.create_node("L");
            let k = (i * 37) % 600;
            let p = match k % 9 {
                0 => None,
                1 | 2 => Some(PropertyValue::Integer(k as i64 % 50 - 20)),
                3 => Some(PropertyValue::Float(k as f64 / 7.0 - 20.0)),
                4 => Some(PropertyValue::String(format!("s{:03}", k % 40))),
                5 => Some(PropertyValue::Boolean(k % 2 == 0)),
                6 => Some(PropertyValue::Date(k as i64 % 30)),
                7 => Some(PropertyValue::Array(vec![PropertyValue::Integer(k as i64 % 4)])),
                _ => Some(if k % 4 == 0 { PropertyValue::Float(f64::NAN) } else { PropertyValue::Integer(3) }),
            };
            if let Some(p) = p {
                store.set_node_property("default", n, "p", p).unwrap();
            }
            store.set_node_property("default", n, "q", (k % 11) as i64).unwrap();
            let mut r = Record::new();
            r.bind("n", Value::NodeRef(n));
            rows.push(r);
        }
        (store, rows)
    }

    fn drain(op: &mut dyn PhysicalOperator, store: &GraphStore) -> Vec<Record> {
        let mut out = Vec::new();
        while let Some(r) = op.next(store).unwrap() {
            out.push(r);
        }
        out
    }

    fn ids(op: &mut dyn PhysicalOperator, store: &GraphStore) -> Vec<u64> {
        drain(op, store)
            .iter()
            .map(|r| value_node_id(r.get("n").unwrap()).unwrap().as_u64())
            .collect()
    }

    fn cypher_expr(text: &str) -> Expression {
        let q = parse_query(&format!("MATCH (n), (m) RETURN {text} AS x")).unwrap();
        q.return_clause.expect("RETURN").items.into_iter().next().unwrap().expression
    }

    #[test]
    fn keeping_the_filters_read_changes_no_result() {
        let (store, rows) = mixed();
        let predicates = [
            "n.p > 3",
            "n.p < 3.5",
            "n.p IS NULL OR n.p > 0",
            "n.p IS NOT NULL",
            "NOT (n.p = 3)",
            "n.p >= 's010' OR n.p = true",
            "coalesce(n.p, 0) = 0 OR n.q > 5",
            "CASE WHEN n.q > 5 THEN n.p > 1 ELSE true END",
            "n.q > 4",
        ];
        let orders: [Vec<(&str, bool)>; 4] = [
            vec![("n.p", true)],
            vec![("n.p", false)],
            vec![("n.q", true), ("n.p", false)],
            vec![("n.p", true), ("n.q", false), ("id(n)", true)],
        ];
        for pred in predicates {
            for order in &orders {
                let items: Vec<(Expression, bool)> =
                    order.iter().map(|(e, asc)| (cypher_expr(e), *asc)).collect();
                for limit in [None, Some(7)] {
                    let filter = || {
                        FilterOperator::new(Box::new(MaterializedOperator::new(rows.clone())), cypher_expr(pred))
                    };
                    // The old path: the sort cannot see the filter, and reads
                    // every key itself.
                    let filtered = drain(&mut filter(), &store);
                    let mut old = SortOperator::new(Box::new(MaterializedOperator::new(filtered)), items.clone());
                    let mut new = SortOperator::new(Box::new(filter()), items.clone());
                    if let Some(k) = limit {
                        old.try_push_limit(k);
                        new.try_push_limit(k);
                    }
                    let old = ids(&mut old, &store);
                    let new = ids(&mut new, &store);
                    assert_eq!(new, old, "WHERE {pred} ORDER BY {order:?} LIMIT {limit:?}");
                }
            }
        }
    }

    #[test]
    fn the_filter_keeps_only_what_its_predicate_reads() {
        let input = || Box::new(MaterializedOperator::new(Vec::new())) as OperatorBox;
        assert!(FilterOperator::new(input(), cypher_expr("n.p > 1")).retain_property_reads("n", "p"));
        assert!(!FilterOperator::new(input(), cypher_expr("n.q > 1")).retain_property_reads("n", "p"));
        assert!(!FilterOperator::new(input(), cypher_expr("m.p > 1")).retain_property_reads("n", "p"));
        // Read inside a comprehension, where `n` may be bound to something else.
        assert!(!FilterOperator::new(input(), cypher_expr("any(n IN [1] WHERE n.p > 1)"))
            .retain_property_reads("n", "p"));
    }
}

/// An expand takes a type index an earlier query already built from its
/// first row, not after the build threshold (#2248).
#[cfg(test)]
mod expand_takes_a_built_type_index_at_once {
    use super::*;
    use crate::query::executor::QueryExecutor;
    use crate::query::parser::parse_query;

    /// `(count, rows walked without the type index)`.
    fn run(store: &GraphStore, cypher: &str) -> (i64, u64) {
        let q = parse_query(cypher).unwrap_or_else(|e| panic!("`{cypher}`: {e}"));
        EXPAND_UNINDEXED_ROWS.with(|c| c.set(0));
        let out = QueryExecutor::new(store).execute(&q).unwrap();
        let walked = EXPAND_UNINDEXED_ROWS.with(|c| c.get());
        match out.records[0].get("n") {
            Some(Value::Property(PropertyValue::Integer(n))) => (*n, walked),
            other => panic!("a count expected, got {other:?}"),
        }
    }

    /// A ring of `KNOWS` where each person also knows the one two along, so
    /// every three neighbours are a triangle, and `LIKES` noise that the
    /// walk without the index has to step over.
    fn ring() -> GraphStore {
        const PEOPLE: usize = 600;
        let mut store = GraphStore::new();
        let ps: Vec<NodeId> = (0..PEOPLE).map(|_| store.create_node("P")).collect();
        for (i, &p) in ps.iter().enumerate() {
            store.set_node_property("default", p, "id", i as i64).unwrap();
        }
        for i in 0..PEOPLE {
            store.create_edge(ps[i], ps[(i + 1) % PEOPLE], "KNOWS").unwrap();
            store.create_edge(ps[i], ps[(i + 2) % PEOPLE], "KNOWS").unwrap();
            for d in 3..6 {
                store.create_edge(ps[i], ps[(i + d * 7) % PEOPLE], "LIKES").unwrap();
            }
        }
        store
    }

    #[test]
    fn a_second_run_of_a_cyclic_close_never_walks_without_the_index() {
        let store = ring();
        let cypher = "MATCH (a:P)-[:KNOWS]-(b:P)-[:KNOWS]-(c:P)-[:KNOWS]-(a) \
                      WHERE a.id < b.id AND b.id < c.id RETURN count(a) AS n";
        // Cold: nothing built, so the first rows walk and the threshold builds.
        let (cold, cold_walked) = run(&store, cypher);
        // Warm: the index is there, so no row should walk without it.
        let (warm, warm_walked) = run(&store, cypher);
        assert_eq!(cold, 600, "one triangle per three consecutive people");
        assert_eq!(warm, cold);
        assert!(cold_walked > 0, "the cold run should start without the index");
        assert_eq!(warm_walked, 0, "a built index waited {warm_walked} rows to be used");
    }

    #[test]
    fn a_query_too_small_for_the_threshold_still_builds_nothing() {
        let store = ring();
        // One anchor: a few rows, far under the threshold.
        let (n, walked) =
            run(&store, "MATCH (a:P {id: 7})-[:KNOWS]-(b:P) RETURN count(b) AS n");
        assert_eq!(n, 4);
        assert!(walked > 0);
        let t = store.edge_type_id(&EdgeType::new("KNOWS")).expect("KNOWS is interned");
        assert!(
            store.type_adjacency_if_built(t, true).is_none()
                && store.type_adjacency_if_built(t, false).is_none(),
            "a small query must not pay for an index build"
        );
    }
}

/// A comparison against an already-bound variable reads the bound side once
/// per input row, not once per edge (#1069).
#[cfg(test)]
mod expand_bound_comparison_reads {
    use super::*;
    use crate::graph::storage::columnar::COLUMN_READS;
    use crate::query::executor::QueryExecutor;
    use crate::query::parser::parse_query;

    /// `(count, column reads)` for a `RETURN count(*) AS n` query, warmed once.
    fn run(store: &GraphStore, cypher: &str) -> (i64, u64) {
        let q = parse_query(cypher).unwrap_or_else(|e| panic!("`{cypher}`: {e}"));
        QueryExecutor::new(store).execute(&q).unwrap();
        let before = COLUMN_READS.with(|c| c.get());
        let out = QueryExecutor::new(store).execute(&q).unwrap();
        let reads = COLUMN_READS.with(|c| c.get()) - before;
        match out.records[0].get("n") {
            Some(Value::Property(PropertyValue::Integer(n))) => (*n, reads),
            other => panic!("a count expected, got {other:?}"),
        }
    }

    #[test]
    fn the_bound_side_is_read_once_per_row_and_the_target_once_per_edge() {
        const NODES: u64 = 300;
        const DEGREE: u64 = 8;
        let mut store = GraphStore::new();
        let ns: Vec<NodeId> = (0..NODES).map(|_| store.create_node("N")).collect();
        for (i, &n) in ns.iter().enumerate() {
            store
                .set_node_property("default", n, "p", ((i * 7919) % 300) as i64)
                .unwrap();
        }
        for i in 0..ns.len() {
            for d in 1..=DEGREE as usize {
                store
                    .create_edge(ns[i], ns[(i + d * 11) % ns.len()], "R")
                    .unwrap();
            }
        }
        let edges = NODES * DEGREE;

        let (kept, pushed) = run(
            &store,
            "MATCH (a:N)-[:R]->(b:N) WHERE b.p < a.p RETURN count(*) AS n",
        );
        let (same, unpushed) = run(
            &store,
            "MATCH (a:N)-[:R]->(b:N) WITH a, b WHERE b.p < a.p RETURN count(*) AS n",
        );
        assert_eq!(kept, same);
        let kept = kept as u64;
        eprintln!("{edges} edges, {kept} kept: {unpushed} reads unpushed, {pushed} pushed");
        // Unpushed: the filter reads both sides for every edge.
        assert_eq!(unpushed, 2 * edges);
        // Pushed: `a.p` once per `a`, `b.p` once per edge during the walk, and
        // the residual filter reads both again for the rows that survive.
        assert_eq!(pushed, NODES + edges + 2 * kept);
    }

    /// The integer fast path answers what `eval_binary_op` answers, and every
    /// other pairing still goes through it: integers, floats, strings,
    /// booleans and a missing value, against each operator, pushed into the
    /// walk and evaluated after a `WITH` that stops the push (#2248).
    #[test]
    fn mixed_types_compare_the_same_pushed_or_not() {
        const NODES: usize = 120;
        let mut store = GraphStore::new();
        let ns: Vec<NodeId> = (0..NODES).map(|_| store.create_node("N")).collect();
        for (i, &n) in ns.iter().enumerate() {
            let v = match i % 6 {
                0 | 1 => PropertyValue::Integer((i * 37 % 50) as i64),
                2 => PropertyValue::Float((i * 37 % 50) as f64 + 0.5),
                3 => PropertyValue::String(format!("{}", i % 50)),
                4 => PropertyValue::Boolean(i % 2 == 0),
                _ => continue, // no `p` at all
            };
            store.set_node_property("default", n, "p", v).unwrap();
        }
        for i in 0..NODES {
            for d in 1..=5 {
                store
                    .create_edge(ns[i], ns[(i + d * 13) % NODES], "R")
                    .unwrap();
            }
        }
        for op in ["<", "<=", ">", ">=", "=", "<>"] {
            for (l, r) in [("b.p", "a.p"), ("a.p", "b.p")] {
                let (pushed, _) = run(
                    &store,
                    &format!("MATCH (a:N)-[:R]->(b:N) WHERE {l} {op} {r} RETURN count(*) AS n"),
                );
                let (after, _) = run(
                    &store,
                    &format!(
                        "MATCH (a:N)-[:R]->(b:N) WITH a, b WHERE {l} {op} {r} RETURN count(*) AS n"
                    ),
                );
                assert_eq!(pushed, after, "`{l} {op} {r}`");
            }
        }
    }
}

#[cfg(test)]
#[path = "operator_cov_tests_a.rs"]
mod cov_tests_a;

// The graph-native optimisation templates (OPT-06, #1770): a child module so
// it can use this operator's helpers without growing this file further.
#[path = "or_template_ops.rs"]
mod or_template_ops;

// `algo.or.lp`, an exact LP/MILP through HiGHS (OPT-05, #1766).
#[path = "or_lp_ops.rs"]
mod or_lp_ops;

#[cfg(test)]
#[path = "operator_cov_tests_b.rs"]
mod cov_tests_b;

/// The progress hook an algorithm calls between steps (#1693): it continues
/// only while there is no cancel and the deadline has not passed, and the
/// error says which of the two stopped it.
#[cfg(test)]
mod progress_tests {
    use super::{set_query_deadline, stop_reason, CANCELLED, RUN_PROGRESS, VIEW_PROGRESS};
    use crate::algo::Progress;
    use crate::query::running;
    use std::time::{Duration, Instant};

    #[test]
    fn a_step_continues_with_no_deadline_and_no_cancel() {
        set_query_deadline(None);
        let _call = running::enter("algo.test");
        assert!(VIEW_PROGRESS.step(1, 10));
        assert!(RUN_PROGRESS.step(2, 10));
        assert_eq!(stop_reason(), "Query timed out");
    }

    #[test]
    fn a_step_stops_once_the_deadline_has_passed() {
        let past = Instant::now().checked_sub(Duration::from_secs(1)).unwrap();
        set_query_deadline(Some(past));
        let stopped = !RUN_PROGRESS.step(3, 10);
        set_query_deadline(None);
        assert!(stopped, "a step past the deadline continued");
        assert_eq!(stop_reason(), "Query timed out", "no cancel was requested");
    }

    #[test]
    fn a_step_stops_on_a_cancel_and_says_so() {
        set_query_deadline(None);
        let call = running::enter("algo.test");
        assert!(RUN_PROGRESS.step(1, 10));
        assert!(running::cancel(call.id()));
        assert!(!RUN_PROGRESS.step(2, 10), "a cancelled call continued");
        assert_eq!(stop_reason(), CANCELLED);
    }
}

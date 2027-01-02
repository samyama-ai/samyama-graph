//! Per-query byte memory budget and server-wide in-flight query memory cap (#2276).
//!
//! # Why two bounds
//!
//! 1. **Per-query memory budget (`SAMYAMA_QUERY_MEMORY_BUDGET` / `with_memory_budget`):**
//!    Stops an individual runaway sort, group-by `collect(...)`, hash join, `WITH`
//!    barrier, or large result materialisation as soon as its tracked heap
//!    buffers cross `N` bytes, returning `Samyama.ClientError.Statement.MemoryBudgetExceeded`
//!    while building the intermediate rather than after allocating all of it.
//!
//! 2. **Server-wide in-flight cap (`SAMYAMA_IN_FLIGHT_QUERY_MEMORY_CAP` / `with_in_flight_memory_cap`):**
//!    Even when each individual query is reasonable (e.g. a 59 MB full sort),
//!    `k` concurrent queries previously added up linearly (`8` sorts = `466 MB`).
//!    [`QueryMemoryPool`] gates admission before operator buffers are allocated
//!    and tracks dynamic growth across all active queries:
//!    - Waiting happens **only at admission**, when the waiting thread holds
//!      zero operator/result buffers, so no waiter holds what another needs.
//!    - The server runs queries on its async workers. A waiter there hands its
//!      worker back to the runtime first (see [`off_the_worker`]): a streamed
//!      read keeps its reservation until its consumer, a task on that same
//!      runtime, has read it.
//!    - Every query starts from the same small grant and grows, so the size of
//!      one query never decides how many small ones run together.
//!    - If a single query's own working set exceeds the server-wide cap, it is
//!      immediately refused with `MemoryBudgetExceeded` rather than waiting for
//!      capacity that can never exist.
//!    - If multiple concurrent read queries dynamically outgrow their initial
//!      admission grant while each still fits within `cap`, the attempt that
//!      finds no room unwinds (dropping its partial buffers to 0 bytes) and
//!      re-enters admission asking for what it needed, at least doubled each
//!      time so that it is retried a bounded number of times.

use std::cell::RefCell;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Instant;

use crate::query::error_code;
use crate::query::executor::{ExecutionError, ExecutionResult};

/// Internal error code used only inside `QueryEngine` to unwind a concurrent
/// read attempt cleanly to 0 heap bytes before waiting at pool admission.
/// Never surfaces to callers: `QueryEngine` either retries or converts to
/// `MEMORY_BUDGET_EXCEEDED`.
pub(crate) const CONTENTION_RETRY_CODE: &str = "Samyama.Internal.MemoryPoolContentionRetry";

/// Baseline per-query working headroom (plan/AST clone + one streaming batch)
/// accounted against an active memory budget or in-flight pool.
const BASE_PIPELINE_SLACK_BYTES: usize = 512 * 1024;

/// Grant every query starts with when a pool cap is active. It covers
/// `BASE_PIPELINE_SLACK_BYTES` and a small result.
const MIN_ADMISSION_GRANT_BYTES: usize = 1024 * 1024;

/// Incremental slab requested when a query dynamically grows past its initial
/// pool grant.
const GROW_SLAB_BYTES: usize = 1024 * 1024;

/// Queries that may wait for admission at once; one more is refused.
///
/// A waiter on an async worker occupies one of Tokio's blocking threads, which
/// default to 512 and which streamed reads run on too. Without this bound
/// enough waiters would use them all up, and the runtime would have no thread
/// left to run the tasks the waiters are waiting for.
const MAX_ADMISSION_WAITERS: usize = 128;

fn poisoned_budget_lock(name: &str) -> ExecutionError {
    ExecutionError::RuntimeError(format!("query memory budget {name} lock is poisoned"))
}

/// Parse a byte ceiling from an integer or human unit (`KB`, `KiB`, `MB`, `MiB`, `GB`, `GiB`).
/// `0` disables the limit.
pub fn parse_byte_limit(raw: &str) -> Option<usize> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let split = trimmed
        .find(|c: char| !c.is_ascii_digit() && c != '_')
        .unwrap_or(trimmed.len());
    let num_str: String = trimmed[..split].chars().filter(|&c| c != '_').collect();
    if num_str.is_empty() {
        return None;
    }
    let base: u64 = num_str.parse().ok()?;
    let unit = trimmed[split..].trim().to_ascii_lowercase();
    let mult: u64 = match unit.as_str() {
        "" | "b" => 1,
        "kb" => 1_000,
        "k" | "kib" => 1_024,
        "mb" => 1_000_000,
        "m" | "mib" => 1_024 * 1_024,
        "gb" => 1_000_000_000,
        "g" | "gib" => 1_024 * 1_024 * 1_024,
        _ => return None,
    };
    usize::try_from(base.saturating_mul(mult)).ok()
}

/// Configured per-query memory budget in bytes (`SAMYAMA_QUERY_MEMORY_BUDGET`), or `0` (unlimited).
pub fn configured_query_memory_budget() -> usize {
    std::env::var("SAMYAMA_QUERY_MEMORY_BUDGET")
        .ok()
        .and_then(|v| parse_byte_limit(&v))
        .unwrap_or(0)
}

/// Configured server-wide in-flight query memory cap (`SAMYAMA_IN_FLIGHT_QUERY_MEMORY_CAP`), or `0` (unlimited).
pub fn configured_in_flight_memory_cap() -> usize {
    std::env::var("SAMYAMA_IN_FLIGHT_QUERY_MEMORY_CAP")
        .ok()
        .and_then(|v| parse_byte_limit(&v))
        .unwrap_or(0)
}

#[derive(Debug)]
struct PoolState {
    reserved: usize,
    in_flight: usize,
    /// Queries waiting in `admit`.
    waiting: usize,
}

impl PoolState {
    /// Reserve `desired` bytes, or `None` if they do not fit now.
    ///
    /// A query alone is always admitted, with `desired` clamped to `cap`; if it
    /// later outgrows `cap` on its own, `try_grow` refuses it. With others in
    /// flight, 15% of `cap` is kept free for single-batch lookahead and for
    /// result batches their callers have not dropped yet.
    fn try_admit(&mut self, cap: usize, desired: usize) -> Option<usize> {
        let grant = desired.min(cap);
        let ceiling = if self.in_flight == 0 { cap } else { cap.saturating_mul(17) / 20 };
        if self.reserved.saturating_add(grant) > ceiling {
            return None;
        }
        self.reserved += grant;
        self.in_flight += 1;
        Some(grant)
    }
}

/// Run `wait`, which blocks, without taking an async worker out of service.
///
/// `None` on a single-threaded runtime: its only thread is the one that would
/// block, so whatever is being waited for could never happen.
fn off_the_worker<T>(wait: impl FnOnce() -> T) -> Option<T> {
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::try_current().map(|h| h.runtime_flavor()) {
        Err(_) => Some(wait()),
        Ok(RuntimeFlavor::CurrentThread) => None,
        Ok(_) => Some(tokio::task::block_in_place(wait)),
    }
}

/// Shared memory admission & reservation pool across concurrent queries on an engine/server (#2276).
#[derive(Debug)]
pub struct QueryMemoryPool {
    cap: usize,
    state: Mutex<PoolState>,
    cv: Condvar,
}

impl QueryMemoryPool {
    /// Create a pool enforcing `cap` bytes across all concurrent queries (`0` = unlimited).
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            state: Mutex::new(PoolState {
                reserved: 0,
                in_flight: 0,
                waiting: 0,
            }),
            cv: Condvar::new(),
        }
    }

    /// Maximum bytes allowed across all in-flight queries (`0` = unlimited).
    pub fn cap(&self) -> usize {
        self.cap
    }

    /// Bytes currently reserved by running queries.
    pub fn reserved_bytes(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .reserved
    }

    /// Number of queries currently holding an active reservation.
    pub fn in_flight(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .in_flight
    }

    /// Reserve an initial grant, waiting for room if there is none, or fail
    /// once `deadline` passes. The caller holds no query buffers yet.
    pub(crate) fn admit(
        self: &Arc<Self>,
        min_hint: usize,
        deadline: Option<Instant>,
    ) -> ExecutionResult<PoolLease> {
        let lease = |granted, active| PoolLease { pool: Arc::clone(self), granted, active };
        if self.cap == 0 {
            return Ok(lease(0, false));
        }
        let desired = min_hint.max(MIN_ADMISSION_GRANT_BYTES);
        {
            let mut st = self
                .state
                .lock()
                .map_err(|_| poisoned_budget_lock("pool"))?;
            if let Some(grant) = st.try_admit(self.cap, desired) {
                return Ok(lease(grant, true));
            }
            if st.waiting >= MAX_ADMISSION_WAITERS {
                return Err(self.no_room(&format!(
                    "{MAX_ADMISSION_WAITERS} queries are already waiting for it"
                )));
            }
            st.waiting += 1;
        }
        let admitted = off_the_worker(|| self.wait_for_room(desired, deadline));
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .waiting -= 1;
        match admitted {
            Some(granted) => Ok(lease(granted?, true)),
            None => Err(self.no_room("a single-threaded async runtime cannot wait for it")),
        }
    }

    fn wait_for_room(&self, desired: usize, deadline: Option<Instant>) -> ExecutionResult<usize> {
        let mut st = self
            .state
            .lock()
            .map_err(|_| poisoned_budget_lock("pool"))?;
        loop {
            if let Some(grant) = st.try_admit(self.cap, desired) {
                return Ok(grant);
            }
            st = match deadline {
                None => self
                    .cv
                    .wait(st)
                    .map_err(|_| poisoned_budget_lock("pool"))?,
                Some(dl) => {
                    let left = dl.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return Err(ExecutionError::RuntimeError(
                            "Query timed out waiting for in-flight memory capacity".to_string(),
                        ));
                    }
                    self.cv
                        .wait_timeout(st, left)
                        .map_err(|_| poisoned_budget_lock("pool"))?
                        .0
                }
            };
        }
    }

    fn no_room(&self, why: &str) -> ExecutionError {
        ExecutionError::Coded {
            code: error_code::MEMORY_BUDGET_EXCEEDED,
            message: format!(
                "no room under the in-flight query memory cap of {} bytes, and {why}. Retry later or raise SAMYAMA_IN_FLIGHT_QUERY_MEMORY_CAP.",
                self.cap
            ),
        }
    }

    fn try_grow(&self, granted: &mut usize, needed: usize, op_name: &str) -> ExecutionResult<()> {
        if self.cap == 0 || needed <= *granted {
            return Ok(());
        }
        if needed > self.cap {
            return Err(ExecutionError::Coded {
                code: error_code::MEMORY_BUDGET_EXCEEDED,
                message: format!(
                    "operator {op_name} exceeded the server-wide in-flight query memory cap ({needed} bytes > {} bytes cap). Narrow the query, add a LIMIT, or raise SAMYAMA_IN_FLIGHT_QUERY_MEMORY_CAP.",
                    self.cap
                ),
            });
        }

        let target = needed
            .saturating_add(GROW_SLAB_BYTES)
            .min(self.cap);
        let add = target - *granted;

        let mut st = self
            .state
            .lock()
            .map_err(|_| poisoned_budget_lock("pool"))?;
        // A single running query (`in_flight <= 1`) may grow up to 100% of `self.cap`;
        // concurrent queries (`in_flight > 1`) respect the 85% multi-query ceiling so
        // combined heap + in-flight batch lookahead never crosses `self.cap`.
        let effective_cap = if st.in_flight <= 1 {
            self.cap
        } else {
            self.cap.saturating_mul(17) / 20
        };
        if st.reserved.saturating_add(add) <= effective_cap {
            st.reserved += add;
            *granted = target;
            return Ok(());
        }
        let exact_add = needed - *granted;
        if st.reserved.saturating_add(exact_add) <= effective_cap {
            st.reserved += exact_add;
            *granted = needed;
            return Ok(());
        }

        // Concurrent queries hold the rest of `cap`: signal the caller to unwind
        // its partial buffers to 0 and wait at admission.
        Err(ExecutionError::Coded {
            code: CONTENTION_RETRY_CODE,
            message: needed.to_string(),
        })
    }

    fn release(&self, granted: usize) {
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        st.reserved = st.reserved.saturating_sub(granted);
        st.in_flight = st.in_flight.saturating_sub(1);
        drop(st);
        self.cv.notify_all();
    }
}

/// The pool `SAMYAMA_IN_FLIGHT_QUERY_MEMORY_CAP` asks for, or `None` if it is
/// unset. One per process: the HTTP and RESP servers each build a
/// `QueryEngine`, and a cap each would let them hold twice the cap together.
pub(crate) fn process_pool() -> Option<Arc<QueryMemoryPool>> {
    static POOL: OnceLock<Option<Arc<QueryMemoryPool>>> = OnceLock::new();
    POOL.get_or_init(|| match configured_in_flight_memory_cap() {
        0 => None,
        cap => Some(Arc::new(QueryMemoryPool::new(cap))),
    })
    .clone()
}

pub(crate) struct PoolLease {
    pool: Arc<QueryMemoryPool>,
    granted: usize,
    active: bool,
}

impl Drop for PoolLease {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.pool.release(self.granted);
        }
    }
}

struct TrackerInner {
    per_query_budget: usize,
    live_bytes: usize,
    lease: Option<PoolLease>,
}

/// Per-query execution memory tracker shared across all operators in a query (including `UNION` / `CALL {}`).
pub(crate) struct QueryTracker {
    inner: Mutex<TrackerInner>,
}

impl QueryTracker {
    fn new(per_query_budget: usize, lease: Option<PoolLease>) -> Arc<Self> {
        let base = BASE_PIPELINE_SLACK_BYTES;
        Arc::new(Self {
            inner: Mutex::new(TrackerInner {
                per_query_budget,
                live_bytes: base,
                lease,
            }),
        })
    }

    fn update_slot(
        &self,
        prev_scaled: &mut usize,
        raw_bytes: usize,
        op_name: &str,
    ) -> ExecutionResult<()> {
        // Add ~30% container/allocator slack (`Vec` power-of-two capacity growth,
        // scan ID buffers, & allocator bucket rounding) so tracked bytes match `PeakAlloc`.
        let next_scaled = raw_bytes.saturating_add((raw_bytes * 3) / 10);
        if next_scaled == *prev_scaled {
            return Ok(());
        }

        let mut g = self
            .inner
            .lock()
            .map_err(|_| poisoned_budget_lock("tracker"))?;
        let next_live = if next_scaled >= *prev_scaled {
            g.live_bytes.saturating_add(next_scaled - *prev_scaled)
        } else {
            g.live_bytes.saturating_sub(*prev_scaled - next_scaled)
        };

        if g.per_query_budget > 0 && next_live > g.per_query_budget {
            return Err(ExecutionError::Coded {
                code: error_code::MEMORY_BUDGET_EXCEEDED,
                message: format!(
                    "operator {op_name} exceeded the per-query memory budget ({next_live} bytes > {} bytes limit). Narrow the query, add a LIMIT, or raise SAMYAMA_QUERY_MEMORY_BUDGET.",
                    g.per_query_budget
                ),
            });
        }

        if let Some(lease) = g.lease.as_mut() {
            if lease.active && next_live > lease.granted {
                let pool = Arc::clone(&lease.pool);
                pool.try_grow(&mut lease.granted, next_live, op_name)?;
            }
        }

        g.live_bytes = next_live;
        *prev_scaled = next_scaled;
        Ok(())
    }

    fn release_slot(&self, prev_scaled: &mut usize) {
        if *prev_scaled == 0 {
            return;
        }
        if let Ok(mut g) = self.inner.lock() {
            g.live_bytes = g.live_bytes.saturating_sub(*prev_scaled);
        }
        *prev_scaled = 0;
    }

    fn finish(&self) {
        if let Ok(mut g) = self.inner.lock() {
            // Dropping the lease releases it.
            g.lease = None;
        }
    }
}

thread_local! {
    static ACTIVE_TRACKER: RefCell<Option<Arc<QueryTracker>>> = const { RefCell::new(None) };
}

/// RAII scope installing a [`QueryTracker`] on the current worker thread.
///
/// Re-entrant calls (such as `UNION` branches or `CALL { ... }` subqueries)
/// automatically inherit the outer scope's tracker so all branches share one
/// per-query budget and pool reservation.
pub(crate) struct MemoryScope {
    installed_root: Option<Arc<QueryTracker>>,
}

impl MemoryScope {
    /// Enter a memory-tracked query execution scope. When `per_query_budget == 0`
    /// and `pool.is_none()`, returns a zero-cost no-op guard.
    pub(crate) fn enter(
        per_query_budget: usize,
        pool: Option<&Arc<QueryMemoryPool>>,
        min_hint: usize,
        deadline: Option<Instant>,
    ) -> ExecutionResult<Self> {
        let pool_active = pool.is_some_and(|p| p.cap() > 0);
        if per_query_budget == 0 && !pool_active {
            return Ok(Self {
                installed_root: None,
            });
        }

        // If an outer scope is already active on this thread (nested UNION / CALL {}),
        // reuse it rather than acquiring a second pool admission ticket!
        let already_active = ACTIVE_TRACKER.with(|t| t.borrow().is_some());
        if already_active {
            return Ok(Self {
                installed_root: None,
            });
        }

        if per_query_budget > 0 && BASE_PIPELINE_SLACK_BYTES > per_query_budget {
            return Err(ExecutionError::Coded {
                code: error_code::MEMORY_BUDGET_EXCEEDED,
                message: format!(
                    "query baseline working set ({BASE_PIPELINE_SLACK_BYTES} bytes) exceeds the configured per-query memory budget ({per_query_budget} bytes)"
                ),
            });
        }

        let lease = match pool.filter(|p| p.cap() > 0) {
            Some(p) => Some(p.admit(min_hint, deadline)?),
            None => None,
        };

        let tracker = QueryTracker::new(per_query_budget, lease);
        ACTIVE_TRACKER.with(|t| {
            *t.borrow_mut() = Some(Arc::clone(&tracker));
        });
        Ok(Self {
            installed_root: Some(tracker),
        })
    }
}

impl Drop for MemoryScope {
    fn drop(&mut self) {
        if let Some(tracker) = self.installed_root.take() {
            ACTIVE_TRACKER.with(|t| {
                *t.borrow_mut() = None;
            });
            tracker.finish();
        }
    }
}

/// Per-operator / per-buffer RAII byte accounting slot.
///
/// Zero-allocation and branch-minimal when no memory budget or pool cap is configured.
pub(crate) struct MemorySlot {
    tracker: Option<Arc<QueryTracker>>,
    scaled_bytes: usize,
    op_name: &'static str,
}

impl MemorySlot {
    #[inline]
    pub(crate) fn new(op_name: &'static str) -> Self {
        let tracker = ACTIVE_TRACKER.with(|t| t.borrow().clone());
        Self {
            tracker,
            scaled_bytes: 0,
            op_name,
        }
    }

    #[inline]
    pub(crate) fn is_active(&self) -> bool {
        self.tracker.is_some()
    }

    #[inline]
    pub(crate) fn set_bytes(&mut self, raw_bytes: usize) -> ExecutionResult<()> {
        if let Some(tracker) = &self.tracker {
            tracker.update_slot(&mut self.scaled_bytes, raw_bytes, self.op_name)?;
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn clear(&mut self) {
        if let Some(tracker) = &self.tracker {
            tracker.release_slot(&mut self.scaled_bytes);
        }
    }
}

impl Drop for MemorySlot {
    fn drop(&mut self) {
        self.clear();
    }
}

/// If `err` is the internal pool contention signal, the bytes to ask for when
/// the query is retried: what it needed, and at least twice the last request,
/// so that it reaches the whole cap, which is granted alone, in a few retries.
pub(crate) fn contention_retry_hint(err: &ExecutionError, last_hint: usize) -> Option<usize> {
    match err {
        ExecutionError::Coded { code, message } if *code == CONTENTION_RETRY_CODE => {
            Some(message.parse().unwrap_or(0).max(last_hint.saturating_mul(2)))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn poison<T>(lock: &Mutex<T>) {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = lock.lock().unwrap();
            panic!("poison lock for regression test");
        }));
    }

    #[test]
    fn byte_limit_parser_accepts_integers_and_human_units() {
        assert_eq!(parse_byte_limit("0"), Some(0));
        assert_eq!(parse_byte_limit("1_048_576"), Some(1_048_576));
        assert_eq!(parse_byte_limit("64KiB"), Some(64 * 1024));
        assert_eq!(parse_byte_limit("32 MB"), Some(32_000_000));
        assert_eq!(parse_byte_limit("32MiB"), Some(32 * 1024 * 1024));
        assert_eq!(parse_byte_limit("2GiB"), Some(2 * 1024 * 1024 * 1024));
        assert_eq!(parse_byte_limit(""), None);
        assert_eq!(parse_byte_limit("nope"), None);
        assert_eq!(parse_byte_limit("10XB"), None);
    }

    #[test]
    fn a_waiter_past_the_bound_is_refused_instead_of_blocking() {
        let pool = Arc::new(QueryMemoryPool::new(1024 * 1024));
        let held = pool.admit(0, None).unwrap();
        pool.state.lock().unwrap().waiting = MAX_ADMISSION_WAITERS;
        let e = pool.admit(0, None).err().unwrap();
        assert!(e.to_string().contains("already waiting"), "{e}");
        pool.state.lock().unwrap().waiting = 0;
        drop(held);
        assert!(pool.admit(0, None).is_ok());
    }

    #[test]
    fn a_single_threaded_runtime_is_refused_instead_of_blocked() {
        let pool = Arc::new(QueryMemoryPool::new(1024 * 1024));
        let held = pool.admit(0, None).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let e = rt.block_on(async { pool.admit(0, None).err().unwrap() });
        assert!(e.to_string().contains("single-threaded"), "{e}");
        assert_eq!(pool.state.lock().unwrap().waiting, 0);
        drop(held);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn a_poisoned_pool_lock_returns_a_query_error() {
        let pool = Arc::new(QueryMemoryPool::new(1024 * 1024));
        poison(&pool.state);

        let err = pool
            .admit(0, None)
            .err()
            .expect("poisoned pool should refuse admission");
        assert!(matches!(
            err,
            ExecutionError::RuntimeError(message) if message.contains("pool lock is poisoned")
        ));
    }

    #[test]
    fn a_poisoned_tracker_lock_returns_a_query_error() {
        let tracker = QueryTracker::new(1024 * 1024, None);
        poison(&tracker.inner);
        let mut previous = 0;

        let err = tracker.update_slot(&mut previous, 64, "test operator").unwrap_err();
        assert!(matches!(
            err,
            ExecutionError::RuntimeError(message) if message.contains("tracker lock is poisoned")
        ));
    }

    #[test]
    fn a_retry_asks_for_at_least_twice_as_much() {
        let e = ExecutionError::Coded { code: CONTENTION_RETRY_CODE, message: "100".into() };
        assert_eq!(contention_retry_hint(&e, 0), Some(100));
        assert_eq!(contention_retry_hint(&e, 80), Some(160));
        assert_eq!(contention_retry_hint(&ExecutionError::RuntimeError("x".into()), 0), None);
    }

    /// Rows an operator has materialised stay charged while it is being read,
    /// so a budget covers them together with whatever is built on top.
    #[test]
    fn materialised_rows_stay_charged_while_they_are_read() {
        use crate::graph::{GraphStore, PropertyValue};
        use crate::query::executor::operator::{
            CartesianProductOperator, EagerOperator, JoinOperator, LeftOuterJoinOperator,
            MaterializedOperator, OperatorBox,
        };
        use crate::query::executor::{Record, Value};
        const ROWS: usize = 3000;
        let rows = || -> OperatorBox {
            let row = |i| {
                let mut r = Record::new();
                r.bind("k".to_string(), Value::Property(PropertyValue::Integer(i)));
                r
            };
            Box::new(MaterializedOperator::new((0..ROWS as i64).map(row).collect()))
        };
        let store = GraphStore::new();
        let ops: Vec<(&str, OperatorBox)> = vec![
            ("cartesian", Box::new(CartesianProductOperator::new(rows(), rows()))),
            ("hash join", Box::new(JoinOperator::new(rows(), rows(), vec!["k".into()]))),
            ("outer join", Box::new(LeftOuterJoinOperator::new(rows(), rows(), vec!["k".into()], vec![]))),
            ("eager", Box::new(EagerOperator::new(rows(), 0, None))),
        ];
        for (name, mut op) in ops {
            let scope = MemoryScope::enter(1 << 30, None, 0, None).unwrap();
            let live = || {
                let tracker = scope.installed_root.as_ref().unwrap();
                tracker.inner.lock().unwrap().live_bytes - BASE_PIPELINE_SLACK_BYTES
            };
            assert!(op.next(&store).unwrap().is_some(), "{name}");
            assert!(live() >= ROWS * std::mem::size_of::<Record>(), "{name}: {} bytes", live());
            op.reset();
            assert_eq!(live(), 0, "{name} after reset");
        }
    }
}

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
//!    - Waiting happens **only at admission** (when the waiting thread holds
//!      zero operator/result buffers), making hold-and-wait deadlocks impossible.
//!    - If a single query's own working set exceeds the server-wide cap, it is
//!      immediately refused with `MemoryBudgetExceeded` rather than waiting for
//!      capacity that can never exist.
//!    - If multiple concurrent read queries dynamically outgrow their initial
//!      admission estimate while each still fits within `cap`, the younger
//!      attempt unwinds (dropping its partial buffers to 0 bytes) and
//!      re-enters admission with the observed size hint.

use std::cell::RefCell;
use std::sync::{Arc, Condvar, Mutex};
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

/// Minimum initial grant reserved at admission when a pool cap is active and
/// no prior query peak has been observed yet on a bounded query.
const MIN_ADMISSION_GRANT_BYTES: usize = 1024 * 1024;

/// Incremental slab requested when a query dynamically grows past its initial
/// pool grant.
const GROW_SLAB_BYTES: usize = 1024 * 1024;

/// Threshold above which a completed query updates `observed_query_peak`
/// (so trivial `RETURN 1` probes do not disguise heavy analytical workloads).
const SIGNIFICANT_QUERY_PEAK_BYTES: usize = 1024 * 1024;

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
    /// Conservative EWMA / recent high-water mark of per-query tracked peak bytes,
    /// used to size initial admission grants so concurrent queries do not all
    /// enter at 0 bytes and collide mid-execution.
    observed_query_peak: usize,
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
                observed_query_peak: 0,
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
        self.state.lock().unwrap().reserved
    }

    /// Number of queries currently holding an active reservation.
    pub fn in_flight(&self) -> usize {
        self.state.lock().unwrap().in_flight
    }

    /// Block at admission (while holding zero query execution buffers) until an
    /// initial reservation fits within `self.cap`, or fail if `deadline` expires.
    pub(crate) fn admit(
        self: &Arc<Self>,
        per_query_budget: usize,
        min_hint: usize,
        deadline: Option<Instant>,
    ) -> ExecutionResult<PoolLease> {
        if self.cap == 0 {
            return Ok(PoolLease {
                pool: Arc::clone(self),
                granted: 0,
                active: false,
            });
        }

        let mut st = self.state.lock().unwrap();
        loop {
            let desired = self.initial_grant(&st, per_query_budget, min_hint);
            // Always admit when `in_flight == 0` (clamping initial grant to `cap`)
            // so a query is never deadlocked at the door; if it later exceeds `cap`
            // on its own, `try_grow` refuses it immediately with `MEMORY_BUDGET_EXCEEDED`.
            // When `in_flight >= 1`, keep a 15% multi-query headroom margin below `cap`
            // to absorb single-batch lookahead and caller `RecordBatch` drop tails.
            let effective_cap = if st.in_flight == 0 {
                self.cap
            } else {
                self.cap.saturating_mul(17) / 20
            };
            let grant = if st.in_flight == 0 {
                desired.min(self.cap)
            } else {
                desired
            };

            if grant <= self.cap && st.reserved.saturating_add(grant) <= effective_cap {
                st.reserved += grant;
                st.in_flight += 1;
                return Ok(PoolLease {
                    pool: Arc::clone(self),
                    granted: grant,
                    active: true,
                });
            }

            if st.in_flight == 0 {
                // `desired > self.cap` only when `min_hint > self.cap`, which
                // means a previous attempt already proved this single query exceeds `cap`.
                return Err(ExecutionError::Coded {
                    code: error_code::MEMORY_BUDGET_EXCEEDED,
                    message: format!(
                        "query requires at least {} bytes, exceeding the server-wide in-flight query memory cap of {} bytes (SAMYAMA_IN_FLIGHT_QUERY_MEMORY_CAP)",
                        min_hint, self.cap
                    ),
                });
            }

            match deadline {
                Some(dl) => {
                    let now = Instant::now();
                    if now >= dl {
                        return Err(ExecutionError::RuntimeError(
                            "Query timed out waiting for in-flight memory capacity".to_string(),
                        ));
                    }
                    let (guard, timeout_res) = self.cv.wait_timeout(st, dl - now).unwrap();
                    st = guard;
                    if timeout_res.timed_out() && Instant::now() >= dl {
                        return Err(ExecutionError::RuntimeError(
                            "Query timed out waiting for in-flight memory capacity".to_string(),
                        ));
                    }
                }
                None => {
                    st = self.cv.wait(st).unwrap();
                }
            }
        }
    }

    fn initial_grant(&self, st: &PoolState, per_query_budget: usize, min_hint: usize) -> usize {
        if min_hint > 0 {
            return min_hint.min(self.cap.max(min_hint));
        }
        if per_query_budget > 0 && per_query_budget <= self.cap {
            return per_query_budget;
        }
        if st.observed_query_peak == 0 {
            // Cold start with unknown unbounded query footprint: serialize the very
            // first probe query so 8 simultaneous cold sorts cannot all enter at 0
            // bytes and overshoot `cap` together; as soon as the first completes,
            // `observed_query_peak` unlocks true parallel admission sized to actual cost.
            self.cap
        } else {
            // 1.35x safety envelope over observed per-query tracked peak covers
            // transient `RecordBatch` teardown overlap between finishing and starting queries.
            let padded = st
                .observed_query_peak
                .saturating_mul(27)
                .div_ceil(20)
                .max(MIN_ADMISSION_GRANT_BYTES);
            padded.min(self.cap)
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

        let mut st = self.state.lock().unwrap();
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

        // Another concurrent query holds the rest of `cap`: update observed peak
        // and signal the caller to unwind its partial buffers to 0 and wait at admission.
        st.observed_query_peak = st.observed_query_peak.max(needed);
        Err(ExecutionError::Coded {
            code: CONTENTION_RETRY_CODE,
            message: needed.to_string(),
        })
    }

    fn release(&self, granted: usize, observed_peak: usize) {
        let mut st = self.state.lock().unwrap();
        st.reserved = st.reserved.saturating_sub(granted);
        st.in_flight = st.in_flight.saturating_sub(1);
        if observed_peak >= SIGNIFICANT_QUERY_PEAK_BYTES {
            let clamped = observed_peak.min(self.cap);
            st.observed_query_peak = if st.observed_query_peak == 0 {
                clamped
            } else {
                clamped.max((st.observed_query_peak * 7 + clamped) / 8)
            };
        }
        drop(st);
        self.cv.notify_all();
    }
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
            self.pool.release(self.granted, 0);
        }
    }
}

struct TrackerInner {
    per_query_budget: usize,
    live_bytes: usize,
    peak_bytes: usize,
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
                peak_bytes: base,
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

        let mut g = self.inner.lock().unwrap();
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
        g.peak_bytes = g.peak_bytes.max(next_live);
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
            let peak = g.peak_bytes;
            if let Some(mut lease) = g.lease.take() {
                if lease.active {
                    lease.active = false;
                    lease.pool.release(lease.granted, peak);
                }
            }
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
            Some(p) => Some(p.admit(per_query_budget, min_hint, deadline)?),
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

/// Extract the requested byte hint if `err` is an internal pool contention signal.
pub(crate) fn contention_retry_hint(err: &ExecutionError) -> Option<usize> {
    match err {
        ExecutionError::Coded { code, message } if *code == CONTENTION_RETRY_CODE => {
            message.parse::<usize>().ok()
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}

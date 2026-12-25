//! A span per operator of the plan, for OpenTelemetry (#2077, REL-10 H2).
//!
//! The stage spans say a request spent its time executing; these say which
//! step of the plan spent it, on live traffic rather than on a query someone
//! re-runs under `PROFILE`. They are `samyama.operator.<Name>` (`Expand`,
//! `NodeScan`, …), children of `samyama.query.execute`, nested as the plan is,
//! each carrying the step's `rows`, `calls`, `self_ns` (time in the step
//! alone) and `total_ns` (including the steps below it).
//!
//! **The numbers are on the attributes, not on the span's length.** The steps
//! are timed by PROFILE's per-operator clock and the spans are made when the
//! query ends, from what it measured, so a span's own duration is not the
//! step's time. `self_ns` and `total_ns` are.
//!
//! **Off unless asked for, and sampled when it is.** That clock costs a plan
//! 1.3x to 5x (PROFILE prints the factor), which no query should pay because
//! tracing is on. `SAMYAMA_OTEL_OPERATOR_SAMPLE` (a fraction, default 0) asks
//! for one query in `1/fraction`, and only when OTLP export started: without
//! export the spans would go nowhere. Off, a query pays one atomic load.
//!
//! The clock and the hook are the ones the `operator__batch` probe uses
//! (#2219): a query that is sampled here, or traced there, is timed once and
//! reported to both.

use std::sync::atomic::{AtomicU64, Ordering};

use super::profile::{self, ProfileNode};

/// One query in this many is sampled; 0 is off.
static EVERY: AtomicU64 = AtomicU64::new(0);
/// Queries seen while sampling was on.
static SEEN: AtomicU64 = AtomicU64::new(0);

/// The variable that asks for operator spans, as a fraction of queries.
pub const SAMPLE_VAR: &str = "SAMYAMA_OTEL_OPERATOR_SAMPLE";

/// One query in how many to sample, from `SAMYAMA_OTEL_OPERATOR_SAMPLE`.
///
/// A fraction in (0, 1]: `1` is every query, `0.01` one in a hundred. Unset,
/// blank, zero, negative or not a number is off (0), never an error: a typo
/// in a diagnostic setting is no reason to refuse to start. `get` reads a
/// variable, so this is testable without process-wide state.
pub fn every_from(get: impl Fn(&str) -> Option<String>) -> u64 {
    let Some(fraction) = get(SAMPLE_VAR).and_then(|v| v.trim().parse::<f64>().ok()) else {
        return 0;
    };
    if fraction.is_nan() || fraction <= 0.0 {
        return 0;
    }
    (1.0 / fraction.min(1.0)).round().max(1.0) as u64
}

/// Sample one query in `every` from now on; 0 turns sampling off.
pub fn set_sample_every(every: u64) {
    EVERY.store(every, Ordering::Relaxed);
}

/// Whether this query is one of the sampled ones. Counts it either way, so
/// "one in N" is one in N queries, not one in N sampled ones.
#[inline]
pub fn sample() -> bool {
    let every = EVERY.load(Ordering::Relaxed);
    every != 0 && SEEN.fetch_add(1, Ordering::Relaxed).is_multiple_of(every)
}

/// A span per step of the plan that just ran, under the current span.
///
/// `steps` is the instrumented plan in pre-order, as `profile::instrument`
/// returns it: a step's parent comes before it, so its span exists to nest
/// under. When the subscriber does not want `debug` spans from this crate the
/// macros create nothing and this is a loop over the steps.
pub fn emit(steps: &[ProfileNode]) {
    if steps.is_empty() {
        return;
    }
    let selves = profile::self_times(steps);
    let mut spans: Vec<tracing::Span> = Vec::with_capacity(steps.len());
    for (step, self_time) in steps.iter().zip(&selves) {
        let name = format!("samyama.operator.{}", step.name);
        let parent = step.parent.and_then(|p| spans.get(p)).and_then(|s| s.id());
        let rows = step.rows() as i64;
        let calls = step.calls() as i64;
        let self_ns = self_time.as_nanos().min(i64::MAX as u128) as i64;
        let total_ns = step.inclusive().as_nanos().min(i64::MAX as u128) as i64;
        let depth = step.depth as i64;
        let span = match parent {
            Some(id) => tracing::debug_span!(
                parent: id, "samyama.operator", otel.name = %name, operator = %step.name,
                details = %step.details, depth, rows, calls, self_ns, total_ns
            ),
            None => tracing::debug_span!(
                "samyama.operator", otel.name = %name, operator = %step.name,
                details = %step.details, depth, rows, calls, self_ns, total_ns
            ),
        };
        spans.push(span);
    }
    // Children close before their parents.
    while spans.pop().is_some() {}
}

#[cfg(test)]
mod tests {
    use super::*;

    fn only(val: &'static str) -> impl Fn(&str) -> Option<String> {
        move |v: &str| (v == SAMPLE_VAR).then(|| val.to_string())
    }

    #[test]
    fn the_sample_setting_reads_as_one_query_in_n() {
        assert_eq!(every_from(|_| None), 0, "unset is off");
        assert_eq!(every_from(only("0")), 0);
        assert_eq!(every_from(only(" ")), 0, "blank is off");
        assert_eq!(every_from(only("-1")), 0);
        assert_eq!(every_from(only("NaN")), 0);
        assert_eq!(every_from(only("often")), 0, "a typo is off, not a refusal to start");
        assert_eq!(every_from(only("1")), 1);
        assert_eq!(every_from(only("5")), 1, "more than every query is every query");
        assert_eq!(every_from(only("0.01")), 100);
        assert_eq!(every_from(only("0.3")), 3);
    }
}

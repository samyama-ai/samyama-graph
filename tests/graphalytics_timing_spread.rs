//! Repeated timings in the Graphalytics runner (EVAL-11, #1010).
//!
//! # What was wrong
//!
//! `benches/graphalytics_benchmark.rs` timed every algorithm once and
//! reported that one number. A reader had no `n` and no spread, so a lucky
//! run and a typical one looked the same, and CH-BENCH-GALX could not record
//! either.
//!
//! `--runs N` now times each algorithm N times. The report gives the median
//! with the count and range beside it, and `--json` keeps every run. These
//! tests pin that arithmetic. The runner is a benchmark, which `cargo test`
//! does not run, so the shared module is included here. They assert counts and
//! order statistics of given durations, never how long anything took.

#[allow(dead_code)]
#[path = "../benches/graphalytics_common/mod.rs"]
mod graphalytics_common;

use graphalytics_common::{parse_runs, timed, Timings};
use std::time::Duration;

fn ms(v: &[u64]) -> Timings {
    Timings::new(v.iter().map(|&m| Duration::from_millis(m)).collect()).unwrap()
}

#[test]
fn no_runs_is_not_a_measurement() {
    assert!(Timings::new(Vec::new()).is_none());
}

#[test]
fn an_odd_count_reports_the_middle_run_and_the_range() {
    // Out of order on purpose: the median is of the sorted runs.
    let t = ms(&[30, 10, 20]);
    assert_eq!(t.n(), 3);
    assert_eq!(t.median(), Duration::from_millis(20));
    assert_eq!(t.min(), Duration::from_millis(10));
    assert_eq!(t.max(), Duration::from_millis(30));
}

#[test]
fn an_even_count_reports_the_mean_of_the_two_middle_runs() {
    // As Python's statistics.median, which the harness uses elsewhere.
    let t = ms(&[40, 10, 20, 30]);
    assert_eq!(t.median(), Duration::from_millis(25));
}

#[test]
fn every_run_is_kept_in_run_order() {
    let t = ms(&[30, 10, 20]);
    let kept: Vec<u64> = t.samples().iter().map(|d| d.as_millis() as u64).collect();
    assert_eq!(kept, vec![30, 10, 20]);
}

#[test]
fn one_run_says_n_equals_one_and_claims_no_range() {
    assert_eq!(ms(&[12]).describe(), "n=1");
    let three = ms(&[1, 2, 3]).describe();
    assert!(three.starts_with("n=3, min "), "{three}");
    assert!(three.contains(", max "), "{three}");
}

#[test]
fn timed_runs_the_algorithm_exactly_n_times_and_returns_the_last_answer() {
    let mut calls = 0;
    let (answer, t) = timed(4, || {
        calls += 1;
        calls * 10
    });
    assert_eq!(calls, 4);
    assert_eq!(answer, 40, "the last run's answer is the one validated");
    assert_eq!(t.n(), 4);
}

#[test]
fn runs_defaults_to_one_and_refuses_what_measures_nothing() {
    assert_eq!(parse_runs(None), Ok(1));
    assert_eq!(parse_runs(Some("3")), Ok(3));
    assert!(parse_runs(Some("0")).unwrap_err().contains("at least 1"));
    assert!(parse_runs(Some("-1")).is_err());
    assert!(parse_runs(Some("three")).is_err());
}

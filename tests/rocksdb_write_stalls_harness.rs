//! Checks the measurement code of the RocksDB write-stall benchmark (#2128)
//! on a tiny workload: every phase runs, readers and the writer both make
//! progress, the persist phase persists and samples RocksDB, and the rows the
//! writer reports are on disk.
//!
//! No timing is asserted -- the phases are short and this is a debug build.
//! What is checked is that each number the bench reports was measured.
//!
//! That claim used to be only mostly true: `write_statements > 0` and
//! `stalls.samples > 0` both required work to finish inside a fixed wall-clock
//! window, which is a timing assertion wearing a measurement's clothes, and
//! both failed on `windows-2022` (#2470). `run_phase` now runs past `phase`
//! while a number is still unmeasured, so they are assertions about the
//! harness. `a_phase_too_short_for_one_batch_still_measures_everything`
//! pins that down without needing a slow machine to show it.

#[path = "../benches/rocksdb_stall_common/mod.rs"]
mod rocksdb_stall_common;

use std::time::Duration;

use rocksdb_stall_common::{Bench, Config, Dist};

fn tiny() -> Config {
    Config {
        people: 200,
        fanout: 2,
        readers: 2,
        phase: Duration::from_millis(300),
        batch: 20,
        value_bytes: 16,
        write_pause: Duration::ZERO,
        sample_every: Duration::from_millis(10),
        // Generous: it is a cap on waiting for a number, never a target, and
        // a debug build on a loaded CI runner is the slow case it exists for.
        grace: Duration::from_secs(60),
        data_dir: None,
    }
}

#[test]
fn every_phase_measures_what_it_reports() {
    let mut bench = Bench::new(tiny()).expect("set up");
    let reports = bench.run_all();
    let names: Vec<_> = reports.iter().map(|r| r.name).collect();
    assert_eq!(names, ["baseline", "memory", "persist"]);

    for r in &reports {
        assert!(r.read.n > 0, "{}: no reads completed", r.name);
        assert_eq!(r.read_errors, 0, "{}: the read query failed", r.name);
        assert_eq!(
            r.read.n, r.read_lock_wait.n,
            "{}: one lock wait per read",
            r.name
        );
        assert!(
            r.read.p50 <= r.read.p99 && r.read.p99 <= r.read.max,
            "{}: {:?}",
            r.name,
            r.read
        );
    }

    let (base, mem, per) = (&reports[0], &reports[1], &reports[2]);
    assert_eq!(base.write_statements, 0, "the baseline has no writer");
    assert_eq!(base.stalls.samples, 0, "the baseline is not sampled");

    for r in [mem, per] {
        assert!(
            r.write_statements > 0,
            "{}: the writer made no progress",
            r.name
        );
        assert_eq!(r.write_errors, 0, "{}: a write failed", r.name);
        assert_eq!(r.rows_written, r.write_statements * 20, "{}", r.name);
        assert_eq!(r.lock_hold.n as u64, r.write_statements, "{}", r.name);
    }
    assert_eq!(mem.persist.n, 0, "the memory phase does not persist");
    assert_eq!(
        per.persist.n as u64, per.write_statements,
        "one persist per statement"
    );
    assert!(per.stalls.samples > 0, "the sampler read RocksDB");

    // What the persist phase wrote is on disk: the rows it reports, under the
    // ids the memory phase did not use.
    let on_disk = bench
        .persistence()
        .storage()
        .scan_nodes("default")
        .expect("scan");
    assert_eq!(
        on_disk.len() as u64,
        per.rows_written,
        "persisted rows reach RocksDB"
    );
}

/// A phase that ends before any worker thread has run still reports every
/// number, because the phase does not end while one is missing.
///
/// `windows-2022` reported zero write statements at a 300 ms phase (#2470):
/// the writer thread had not been scheduled before the phase was over. A zero
/// phase is that same condition on any host -- `stop` is set before the
/// threads run at all -- so this fails without the wait and needs no slow
/// machine to show it. `grace: Duration::ZERO` restores the old behaviour and
/// fails on `read.n > 0`.
///
/// A millisecond phase does **not** reproduce it: the writer is scheduled and
/// finishes a batch well inside 1 ms here, so that version of this test passed
/// with the fix reverted and proved nothing.
#[test]
fn a_phase_that_ends_before_its_threads_run_still_measures_everything() {
    let cfg = Config {
        phase: Duration::ZERO,
        ..tiny()
    };
    let mut bench = Bench::new(cfg).expect("set up");
    let reports = bench.run_all();

    for r in &reports {
        assert!(r.read.n > 0, "{}: no reads completed", r.name);
        assert_eq!(r.read_errors, 0, "{}: the read query failed", r.name);
    }
    let (mem, per) = (&reports[1], &reports[2]);
    for r in [mem, per] {
        assert!(
            r.write_statements > 0,
            "{}: the writer made no progress",
            r.name
        );
        assert_eq!(r.write_errors, 0, "{}: a write failed", r.name);
        assert_eq!(r.rows_written, r.write_statements * 20, "{}", r.name);
    }
    assert!(per.stalls.samples > 0, "the sampler read RocksDB");
}

/// The persist phase reports a stall sample even when it ends at once.
///
/// Separate from the wait above, and not covered by it: on the second
/// `windows-2022` attempt the writer *had* made progress, so the phase would
/// have ended on time with the summary still empty (#2470). `stall_stats`
/// takes RocksDB's DB mutex, which a stalling writer holds, so the sampler
/// thread's first call can block past a short phase. The first sample is
/// therefore taken before the writer exists.
///
/// `grace` is zero here so the wait cannot stand in for the seed: nothing runs
/// at all, and the only sample that can exist is the seeded one.
#[test]
fn the_persist_phase_records_a_stall_sample_even_when_it_ends_at_once() {
    let cfg = Config {
        phase: Duration::ZERO,
        grace: Duration::ZERO,
        ..tiny()
    };
    let mut bench = Bench::new(cfg).expect("set up");
    let reports = bench.run_all();
    let (base, mem, per) = (&reports[0], &reports[1], &reports[2]);

    assert!(per.stalls.samples > 0, "the sampler read RocksDB");
    // Only the persist phase is sampled, which is what makes the count mean
    // something: a sample in either other phase would be measuring nothing.
    assert_eq!(base.stalls.samples, 0, "the baseline is not sampled");
    assert_eq!(mem.stalls.samples, 0, "the memory phase is not sampled");
}

#[test]
fn percentiles_are_taken_from_the_sorted_sample() {
    let d = Dist::of((1..=100).rev().map(f64::from).collect());
    assert_eq!(
        (d.n, d.p50, d.p95, d.p99, d.max),
        (100, 51.0, 95.0, 99.0, 100.0)
    );
    assert_eq!(Dist::of(Vec::new()), Dist::default());
}

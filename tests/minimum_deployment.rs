//! The smallest machine for 10 million relationships: the rules for calling a
//! host good enough and for calling it the smallest, and the whole measurement
//! against a real server on a small graph (COST-05, #1789).
//!
//! Nothing here asserts a speed.

#[path = "../benches/cost_common/mod.rs"]
#[allow(dead_code)]
mod cost_common;
#[path = "../benches/minimum_deployment_common/mod.rs"]
#[allow(dead_code)]
mod minimum_deployment_common;

use cost_common::*;
use minimum_deployment_common::*;
use std::path::Path;

fn price(instance: &str, dollars_per_hour: f64) -> Price {
    Price { instance: instance.into(), dollars_per_hour, source: "https://x".into(), date: "2026-12-27".into() }
}

/// A run at full size that passed with room to spare.
fn report(instance: &str, dollars_per_hour: f64) -> Report {
    let latency = Latency { answered: 100, p50_ms: 1.0, p95_ms: 10.0, p99_ms: 20.0 };
    Report {
        price: Some(Monthly::new(price(instance, dollars_per_hour), Some("2"), None).unwrap()),
        engine_version: "1".into(),
        arch: "aarch64".into(),
        cores: 2,
        host_memory_bytes: None,
        people: 1_010_000,
        knows: EDGES,
        queries_per_second: 20,
        seconds: MEASURED_SECONDS,
        load_seconds: Some(1.0),
        resident_bytes: None,
        peak_bytes: None,
        host_cpu_percent: Some(30.0),
        served: Some(Served { by_kind: Kind::ALL.map(|k| (k, latency.clone())).into(), failed: 0 }),
        died: None,
    }
}

fn too_small(instance: &str, dollars_per_hour: f64) -> Report {
    Report { served: None, died: Some("killed".into()), ..report(instance, dollars_per_hour) }
}

// ------------------------------------------------------------- good enough

#[test]
fn every_kind_of_query_has_to_be_fast_enough() {
    assert!(report("a", 1.0).passed());
    for kind in Kind::ALL {
        let mut slow = report("a", 1.0);
        slow.served.as_mut().unwrap().by_kind.get_mut(&kind).unwrap().p95_ms = P95_MS;
        assert_eq!(slow.problems(), [format!("{} p95 50.0 ms", kind.name())]);
        let mut silent = report("a", 1.0);
        silent.served.as_mut().unwrap().by_kind.remove(&kind);
        assert!(!silent.passed(), "{}", kind.name());
    }
    let mut wrong = report("a", 1.0);
    wrong.served.as_mut().unwrap().failed = 1;
    assert!(wrong.problems()[0].contains("wrong"));
    assert!(!too_small("a", 1.0).passed());
    // Killed once the load had finished: still not good enough.
    assert!(!Report { died: Some("killed".into()), ..report("a", 1.0) }.passed());
}

#[test]
fn an_instance_on_cpu_credits_has_to_stay_within_its_baseline() {
    for burstable in ["t4g.medium us-east-1", "us-east-1 t3a.small", "t2.micro"] {
        let error = Monthly::new(price(burstable, 1.0), Some("2"), None).unwrap_err();
        assert!(error.contains("--baseline-cpu"), "{error}");
    }
    for steady in ["m7g.medium us-east-1", "trn1.2xlarge", "tower"] {
        assert!(Monthly::new(price(steady, 1.0), Some("2"), None).is_ok(), "{steady}");
    }
    let with = |baseline: &str, used| Report {
        price: Some(Monthly::new(price("t4g.medium", 1.0), Some("2"), Some(baseline)).unwrap()),
        host_cpu_percent: used,
        ..report("a", 1.0)
    };
    assert!(with("30", Some(30.0)).passed());
    assert!(with("20", Some(30.0)).problems()[0].contains("30% of its CPU"));
    assert!(!with("20", None).passed(), "unknown is not within");
}

#[test]
fn a_month_is_730_hours_and_a_disk() {
    assert_eq!(Monthly::new(price("a", 0.1), Some("2.5"), None).unwrap().dollars(), 75.5);
    assert!(Monthly::new(price("a", 0.1), None, None).unwrap_err().contains("--disk-per-month"));
    for bad in ["-1", "NaN", "inf", "cheap"] {
        assert!(Monthly::new(price("a", 0.1), Some(bad), None).is_err(), "{bad}");
    }
}

// -------------------------------------------------------------------- pick

#[test]
fn the_smallest_is_the_cheapest_that_passed_once_a_cheaper_one_has_failed() {
    let runs = [report("large", 3.0), too_small("small", 1.0), report("medium", 2.0)];
    let choice = pick(&runs).unwrap();
    assert_eq!(choice.ranked, [&runs[1], &runs[2], &runs[0]]);
    assert_eq!((choice.smallest, choice.bounded), (Some(&runs[2]), true));

    let runs = [report("large", 3.0), report("medium", 2.0)];
    let choice = pick(&runs).unwrap();
    assert_eq!((choice.smallest, choice.bounded), (Some(&runs[1]), false), "nothing cheaper was tried");

    // At the same price, neither is the cheaper.
    let runs = [too_small("x", 2.0), report("y", 2.0)];
    assert!(!pick(&runs).unwrap().bounded);
    let runs = [too_small("x", 1.0)];
    assert_eq!(pick(&runs).unwrap().smallest, None);
    assert!(pick(&[]).is_err());
}

#[test]
fn runs_that_are_not_evidence_or_not_alike_are_not_compared() {
    let good = || report("a", 1.0);
    for bad in [
        Report { price: None, ..good() },
        Report { knows: EDGES - 1, ..good() },
        Report { seconds: MEASURED_SECONDS - 1, ..good() },
    ] {
        assert!(pick(&[good(), bad]).unwrap_err().contains("cannot be compared"));
    }
    for other in [
        Report { people: 1, ..good() },
        Report { knows: EDGES + 1, ..good() },
        Report { queries_per_second: 1, ..good() },
        Report { engine_version: "2".into(), ..good() },
    ] {
        assert!(pick(&[good(), other]).unwrap_err().contains("different"));
    }
}

// ----------------------------------------------------------------- reading

#[test]
fn latencies_are_nearest_rank() {
    let l = Latency::of((1..=100).rev().map(f64::from).collect()).unwrap();
    assert_eq!((l.answered, l.p50_ms, l.p95_ms, l.p99_ms), (100, 50.0, 95.0, 99.0));
    assert_eq!(Latency::of(Vec::new()), None);
}

#[test]
fn cpu_use_is_everything_but_idle_and_waiting_for_the_disk() {
    let before = cpu_time("cpu  10 0 10 70 10 0 0 0 5 0\ncpu0 1 1 1 1\n").unwrap();
    assert_eq!(before, (20, 100));
    let after = cpu_time("cpu  30 0 20 130 10 0 0 10 5 0\n").unwrap();
    assert_eq!(cpu_percent(before, after), Some(40.0));
    assert_eq!(cpu_percent(after, after), None);
    assert_eq!(cpu_time("something else"), None);
}

#[test]
fn the_mix_is_60_30_10_in_every_hundred() {
    let workload = Workload::new(&People::new(300), 2);
    for hundred in workload.questions.chunks(100) {
        let count = |kind| hundred.iter().filter(|q| q.kind == kind).count();
        assert_eq!(Kind::ALL.map(count), [60, 30, 10]);
    }
}

// ------------------------------------------------------------------ server

/// A graph is loaded into a data folder, the server is started again from that
/// folder alone, and the mix is served from it with every answer right.
#[test]
fn a_graph_is_served_from_its_data_folder() {
    let people = People::new(400);
    let workload = Workload::new(&people, 1);
    let dir = tempfile::tempdir().unwrap();
    let binary = Path::new(env!("CARGO_BIN_EXE_samyama"));
    load(binary, dir.path(), &people.snapshot().unwrap()).unwrap();

    let report = measure(binary, dir.path(), &workload, None, 50, 2).unwrap();
    let served = report.served.as_ref().unwrap();
    assert_eq!((served.failed, &report.died), (0, &None));
    let answered = Kind::ALL.map(|k| served.by_kind[&k].answered);
    assert_eq!(answered, [60, 30, 10]);
    assert!(report.load_seconds.is_some() && report.not_evidence().unwrap().contains("price"));
    if cfg!(target_os = "linux") {
        assert!(report.peak_bytes >= report.resident_bytes && report.resident_bytes > Some(0));
        assert!(report.host_cpu_percent.is_some());
    }
    let json = serde_json::to_string(&report).unwrap();
    let back: Report = serde_json::from_str(&json).unwrap();
    // JSON may give a float back one last binary digit away, so times are
    // compared as printed to a nanosecond.
    let to_the_nanosecond = |served: &Served| {
        let ms = |l: &Latency| [l.p50_ms, l.p95_ms, l.p99_ms].map(|ms| format!("{ms:.6}"));
        Kind::ALL.map(|k| (served.by_kind[&k].answered, ms(&served.by_kind[&k])))
    };
    let reread = back.served.as_ref().unwrap();
    assert_eq!((back.knows, reread.failed), (workload.knows, 0), "`pick` reads what `measure` wrote");
    assert_eq!(to_the_nanosecond(reread), to_the_nanosecond(served), "`pick` reads what `measure` wrote");

    // Questions about another graph are an error, not a slow host.
    let mut other = workload.clone();
    other.questions[0].rows = Vec::new();
    assert!(measure(binary, dir.path(), &other, None, 50, 1).unwrap_err().contains("wanted"));
    other.knows += 1;
    assert!(measure(binary, dir.path(), &other, None, 50, 1).unwrap_err().contains("KNOWS"));
}

/// A server the system kills is a host that was too small. One that stops by
/// itself is a broken setup, and says nothing about the host.
#[cfg(unix)]
#[test]
fn a_killed_server_is_a_result_and_a_broken_one_is_an_error() {
    use std::os::unix::fs::PermissionsExt;
    let workload = Workload::new(&People::new(50), 1);
    let dir = tempfile::tempdir().unwrap();
    let script = |body: &str| {
        let path = dir.path().join("server");
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    };
    let report = measure(&script("kill -9 $$"), dir.path(), &workload, None, 10, 1).unwrap();
    assert!(report.died.as_ref().unwrap().contains("memory") && !report.passed());
    let error = measure(&script("echo no such option; exit 2"), dir.path(), &workload, None, 10, 1).unwrap_err();
    assert!(error.contains("no such option"), "{error}");
}

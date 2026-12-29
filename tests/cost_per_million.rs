//! Dollars per million queries: the arithmetic, the rules for quoting it, and
//! the load generator against a real server (COST-02, #1714).
//!
//! `benches/cost_per_million.rs` prints a figure someone will quote. What it
//! is made of is in `benches/cost_common` and is checked here on a small
//! graph. Nothing here asserts a speed.

#[path = "../benches/cost_common/mod.rs"]
#[allow(dead_code)]
mod cost_common;

use cost_common::*;
use std::path::Path;
use std::time::Duration;

fn load(slices: &[usize], failed: usize) -> Load {
    Load {
        clients: 1,
        seconds: 10.0,
        answered: slices.iter().sum(),
        failed,
        slices: slices.to_vec(),
        latencies_ms: vec![1.0, 2.0, 3.0, 4.0],
    }
}

// ------------------------------------------------------------------- price

#[test]
fn a_million_queries_cost_the_hours_they_take() {
    // 1,000 a second is 1,000 seconds a million: 0.2777... of an hour.
    assert!((dollars_per_million(1000.0, 3.6) - 1.0).abs() < 1e-12);
    assert_eq!(dollars_per_million(0.0, 3.6), f64::INFINITY);
}

#[test]
fn a_price_comes_with_its_source_and_date_or_not_at_all() {
    let all = ("m7i.2xlarge us-east-1", "0.4032", "https://aws.amazon.com/ec2/pricing/", "2026-12-27");
    let (i, d, s, t) = (Some(all.0), Some(all.1), Some(all.2), Some(all.3));
    assert_eq!(Price::from_options(None, None, None, None), Ok(None));
    assert_eq!(Price::from_options(i, d, s, t).unwrap().unwrap().dollars_per_hour, 0.4032);
    for partial in [(None, d, s, t), (i, None, s, t), (i, d, None, t), (i, d, s, None)] {
        let error = Price::from_options(partial.0, partial.1, partial.2, partial.3).unwrap_err();
        assert!(error.contains("go together"), "{error}");
    }
    for bad in ["0", "-1", "NaN", "inf", "free"] {
        assert!(Price::from_options(i, Some(bad), s, t).is_err(), "{bad}");
    }
    assert!(Price::from_options(i, d, Some("the AWS website"), t).is_err());
    assert!(Price::from_options(i, d, s, Some("last week")).is_err());
}

#[test]
fn the_price_of_another_ec2_instance_is_refused() {
    let price = Price {
        instance: "m7i.2xlarge us-east-1 on-demand".into(),
        dollars_per_hour: 1.0,
        source: String::new(),
        date: String::new(),
    };
    assert!(check_instance(&price, "Amazon EC2\n", "m7i.2xlarge\n").is_ok());
    assert!(check_instance(&price, "Amazon EC2\n", "m7i.large\n").unwrap_err().contains("m7i.large"));
    // Not EC2, or not known: nothing to check against.
    assert!(check_instance(&price, "Dell Inc.", "XPS").is_ok());
    assert!(check_instance(&price, "", "").is_ok());
}

// -------------------------------------------------------------------- load

#[test]
fn a_rate_that_fades_or_a_wrong_reply_is_not_sustained() {
    assert_eq!(load(&[10; 9], 0).problem(), None);
    assert_eq!(load(&[10, 10, 10, 10, 10, 10, 9, 9, 9], 0).problem(), None);
    assert!(load(&[10, 10, 10, 9, 9, 9, 8, 8, 8], 0).problem().unwrap().contains("80%"));
    assert!(load(&[10; 9], 1).problem().unwrap().contains("wrong"));
    assert!(load(&[0; 9], 0).problem().is_some());
}

#[test]
fn latencies_are_nearest_rank_and_the_rate_is_over_the_whole_run() {
    let l = load(&[5; 6], 0);
    assert_eq!((l.latency(0.5), l.latency(0.99), l.qps()), (Some(2.0), Some(4.0), 3.0));
}

#[test]
fn the_client_count_is_the_fewest_that_nearly_reach_the_best_clean_rate() {
    let at = |clients, answered: usize, failed| Load { clients, ..load(&[answered], failed) };
    // 96 is within 5% of 100 and 94 is not; the fastest run had a wrong reply.
    assert_eq!(busiest(&[at(1, 50, 0), at(2, 94, 0), at(4, 96, 0), at(8, 100, 0), at(16, 900, 1)]), Some(4));
    assert_eq!(busiest(&[at(1, 10, 1)]), None);
}

// ------------------------------------------------------------------ server

/// The whole measurement, small: every workload's answers are right, load runs
/// clean, and a wrong reply is noticed.
#[test]
fn the_three_workloads_run_against_a_real_server() {
    let people = People::new(400);
    let dir = tempfile::tempdir().unwrap();
    let binary = Path::new(env!("CARGO_BIN_EXE_samyama"));
    let server = Server::start(binary, dir.path(), &people.snapshot().unwrap()).unwrap();
    for profile in Profile::ALL {
        let requests = prepare(&server, &people, profile, 20).unwrap_or_else(|e| panic!("{e}"));
        let load = drive(&server, &requests, 3, Duration::from_millis(600));
        assert_eq!(load.failed, 0, "{}", profile.name());
        assert!(load.answered > 0, "{}", profile.name());
        assert_eq!(load.answered, load.slices.iter().sum::<usize>());
        assert_eq!(load.answered, load.latencies_ms.len());
    }

    // The same server asked to match a different graph: it must not pass.
    let mut other = People::new(400);
    other.ages.iter_mut().for_each(|a| *a += 1);
    other.knows.iter_mut().for_each(Vec::clear);
    for profile in Profile::ALL {
        let error = prepare(&server, &other, profile, 5).err().unwrap_or_else(|| panic!("{}", profile.name()));
        assert!(error.contains("wanted"), "{error}");
    }

    // And a reply that changes under load is a failure, not an answer.
    let requests = prepare(&server, &people, Profile::Aggregation, 1).unwrap();
    drop(server);
    let changed = Server::start(binary, dir.path(), &other.snapshot().unwrap()).unwrap();
    let load = drive(&changed, &requests, 1, Duration::from_millis(300));
    assert_eq!(load.answered, 0);
    assert!(load.failed > 0 && load.problem().unwrap().contains("wrong"));
}

//! Dollars per million queries, for a point read, a 3-hop traversal and an
//! analytical aggregation, against a real server over HTTP (COST-02, #1714).
//!
//! ```sh
//! cargo bench --bench cost_per_million -- --json cost.json \
//!     --instance "m7i.2xlarge us-east-1 on-demand" --price-per-hour <dollars> \
//!     --price-source <https link to the price> --price-date <YYYY-MM-DD>
//! ```
//!
//! | option | default | |
//! |---|---|---|
//! | `--instance`, `--price-per-hour`, `--price-source`, `--price-date` | none | the host's price. All four or none; without them no dollar figure is printed |
//! | `--seconds N` | 300 | how long each workload is sustained |
//! | `--people N` | 100000 | size of the graph; each knows about 10 others |
//! | `--json PATH` | none | the results as JSON |
//!
//! For each workload it finds the fewest clients that get nearly the most out
//! of the server, holds that load, and prices the rate it held. The exit code is
//! 1 if any reply was wrong or any rate was not sustained. See docs/COST.md.

use std::path::Path;
use std::time::Duration;

#[path = "common/bench_setup.rs"]
#[allow(dead_code)]
mod bench_setup;
#[allow(dead_code)]
mod cost_common;
use cost_common::*;

/// Different people asked about, so that no one answer decides the rate.
const REQUESTS: usize = 1000;

/// The shortest run whose cost is called measured.
const MEASURED_SECONDS: usize = 300;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).filter(|a| a != "--bench").collect();
    if let Err(message) = run(&args) {
        eprintln!("error: {message}");
        std::process::exit(1);
    }
}

fn run(args: &[String]) -> Result<(), String> {
    let (mut seconds, mut size) = (MEASURED_SECONDS, 100_000);
    let (mut json, mut instance, mut dollars, mut source, mut date) = (None, None, None, None, None);
    let mut rest = args.iter();
    while let Some(option) = rest.next() {
        let value = rest.next().ok_or(format!("{option} needs a value"))?;
        let number = || {
            value.parse::<usize>().ok().filter(|n| *n > 0).ok_or(format!("{option}: `{value}` is not a whole number above 0"))
        };
        match option.as_str() {
            "--seconds" => seconds = number()?,
            "--people" => size = number()?,
            "--json" => json = Some(value.as_str()),
            "--instance" => instance = Some(value.as_str()),
            "--price-per-hour" => dollars = Some(value.as_str()),
            "--price-source" => source = Some(value.as_str()),
            "--price-date" => date = Some(value.as_str()),
            _ => return Err(format!("unknown option {option}")),
        }
    }
    let price = Price::from_options(instance, dollars, source, date)?;
    let dmi = |name: &str| std::fs::read_to_string(format!("/sys/class/dmi/id/{name}")).unwrap_or_default();
    let (vendor, product) = (dmi("sys_vendor"), dmi("product_name"));
    if let Some(price) = &price {
        check_instance(price, &vendor, &product)?;
    }

    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    let calibration = bench_setup::calibrate();
    let people = People::new(size);
    println!("{} people, {} KNOWS, {cores} cores, {seconds} s a workload", people.len(), people.edges());
    let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
    let server = Server::start(Path::new(env!("CARGO_BIN_EXE_samyama")), dir.path(), &people.snapshot()?)?;

    let mut rows = Vec::new();
    let mut problems = Vec::new();
    for profile in Profile::ALL {
        let requests = prepare(&server, &people, profile, REQUESTS)?;
        // Short runs to find the client count, the first of them thrown away:
        // it pays for warming up.
        drive(&server, &requests, cores, Duration::from_secs(2));
        let mut tried = Vec::new();
        for clients in std::iter::successors(Some(1), |c| Some(c * 2)).take_while(|c| *c <= cores * 4) {
            tried.push(drive(&server, &requests, clients, Duration::from_secs(3)));
        }
        let clients = busiest(&tried).ok_or(format!("{}: no client count ran clean", profile.name()))?;
        let load = drive(&server, &requests, clients, Duration::from_secs(seconds as u64));

        let problem = load.problem();
        let cost = price.as_ref().filter(|_| problem.is_none()).map(|p| dollars_per_million(load.qps(), p.dollars_per_hour));
        println!(
            "{:<23} {:>10.1} queries/s  p50 {:>8.2} ms  p99 {:>8.2} ms  {:>3} clients  {}{}",
            profile.name(),
            load.qps(),
            load.latency(0.5).unwrap_or(f64::NAN),
            load.latency(0.99).unwrap_or(f64::NAN),
            clients,
            cost.map_or("no cost".into(), |c| format!("${c:.4} per million")),
            problem.as_ref().map_or(String::new(), |p| format!("  NOT SUSTAINED: {p}")),
        );
        rows.push(serde_json::json!({
            "profile": profile.name(), "query": profile.cypher(), "clients": clients,
            "queries_per_second": load.qps(), "answered": load.answered, "failed": load.failed,
            "p50_ms": load.latency(0.5), "p99_ms": load.latency(0.99), "last_third_over_first": load.held(),
            "dollars_per_million_queries": cost, "problem": problem,
            "clients_tried": tried.iter().map(|l| serde_json::json!([l.clients, l.qps()])).collect::<Vec<_>>(),
        }));
        problems.extend(problem.map(|p| format!("{}: {p}", profile.name())));
    }

    match &price {
        Some(p) => println!("priced at ${}/h for {} ({}, {})", p.dollars_per_hour, p.instance, p.source, p.date),
        None => println!("no price given, so no cost: see --price-per-hour"),
    }
    let measured = price.is_some() && problems.is_empty() && seconds >= MEASURED_SECONDS;
    if price.is_some() && seconds < MEASURED_SECONDS {
        println!("NOT EVIDENCE for COST-02: that needs {MEASURED_SECONDS} s a workload, this was {seconds}");
    }
    if let Some(path) = json {
        let report = serde_json::json!({
            "requirement": "COST-02", "cost_02_measured": measured,
            "price": price.as_ref().map(|p| serde_json::json!({
                "instance": p.instance, "dollars_per_hour": p.dollars_per_hour, "source": p.source, "date": p.date,
            })),
            "host": { "cores": cores, "arch": std::env::consts::ARCH, "os": std::env::consts::OS,
                      "vendor": vendor.trim(), "product": product.trim(),
                      "calibration_ms": calibration.as_secs_f64() * 1e3 },
            "engine_version": env!("CARGO_PKG_VERSION"),
            "graph": { "people": people.len(), "knows": people.edges() },
            "seconds": seconds, "profiles": rows,
        });
        let text = serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?;
        std::fs::write(path, text + "\n").map_err(|e| format!("{path}: {e}"))?;
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("; "))
    }
}

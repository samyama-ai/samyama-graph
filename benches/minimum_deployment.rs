//! The cheapest machine that serves a graph of 10 million relationships with a
//! p95 under 50 ms, and what it costs a month (COST-05, #1789).
//!
//! ```sh
//! # Once, on a machine with memory to spare and the candidates' architecture:
//! cargo bench --bench minimum_deployment -- prepare --dir kit
//! # On each candidate, with a copy of that folder:
//! kit/minimum_deployment measure --dir kit --json <instance>.json \
//!     --instance "m7g.medium us-east-1 on-demand" --price-per-hour <dollars> --disk-per-month <dollars> \
//!     --price-source <https link to the price> --price-date <YYYY-MM-DD>
//! # Then, anywhere:
//! kit/minimum_deployment pick *.json
//! ```
//!
//! | option | default | |
//! |---|---|---|
//! | `--dir PATH` | required | `prepare` fills it: the graph, the questions, the server and this program |
//! | `--people N` | 1010000 | `prepare`: size of the graph; each person knows about 10 others |
//! | `--instance`, `--price-per-hour`, `--disk-per-month`, `--price-source`, `--price-date` | none | `measure`: what the host costs. All five or none |
//! | `--baseline-cpu P` | none | `measure`: for an instance on CPU credits, the percentage it may use without spending them |
//! | `--rate N` | 20 | `measure`: queries a second |
//! | `--seconds N` | 300 | `measure`: for how long |
//! | `--json PATH` | none | `measure`: the results, for `pick` |
//!
//! `measure` exits 1 if the host was not good enough, and `pick` if the runs do
//! not settle which is the smallest. See docs/COST.md.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[allow(dead_code)]
mod cost_common;
use cost_common::*;
#[allow(dead_code)]
mod minimum_deployment_common;
use minimum_deployment_common::*;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).filter(|a| a != "--bench").collect();
    let result = match args.split_first() {
        // `cargo bench` runs every bench with no arguments.
        None => {
            println!("say what to do: prepare, measure or pick. See docs/COST.md");
            Ok(())
        }
        Some((command, rest)) if command == "prepare" => prepare_kit(rest),
        Some((command, rest)) if command == "measure" => measure_host(rest),
        Some((command, rest)) if command == "pick" => pick_smallest(rest),
        Some((command, _)) => Err(format!("unknown command {command}: prepare, measure or pick")),
    };
    if let Err(message) = result {
        eprintln!("error: {message}");
        std::process::exit(1);
    }
}

/// The values of `names`, in their order. Anything else is refused.
fn options<'a, const N: usize>(args: &'a [String], names: [&str; N]) -> Result<[Option<&'a str>; N], String> {
    let mut values = [None; N];
    for pair in args.chunks(2) {
        let at = names.iter().position(|n| *n == pair[0]).ok_or(format!("unknown option {}", pair[0]))?;
        values[at] = Some(pair.get(1).ok_or(format!("{} needs a value", pair[0]))?.as_str());
    }
    Ok(values)
}

fn number(option: &str, value: Option<&str>, default: usize) -> Result<usize, String> {
    let Some(value) = value else { return Ok(default) };
    value.parse().ok().filter(|n| *n > 0).ok_or(format!("{option}: `{value}` is not a whole number above 0"))
}

fn in_file<T>(path: &Path, result: std::io::Result<T>) -> Result<T, String> {
    result.map_err(|e| format!("{}: {e}", path.display()))
}

fn prepare_kit(args: &[String]) -> Result<(), String> {
    let [dir, people] = options(args, ["--dir", "--people"])?;
    let dir = PathBuf::from(dir.ok_or("prepare needs --dir")?);
    if dir.join("data").exists() {
        return Err(format!("{} already holds a graph; use a new folder", dir.display()));
    }
    in_file(&dir, std::fs::create_dir_all(&dir))?;
    let dir = in_file(&dir, dir.canonicalize())?;
    let people = People::new(number("--people", people, 1_010_000)?);
    println!("{} people, {} KNOWS", people.len(), people.edges());

    let (server, program) = (dir.join("samyama"), dir.join("minimum_deployment"));
    in_file(&server, std::fs::copy(env!("CARGO_BIN_EXE_samyama"), &server))?;
    let this = std::env::current_exe().map_err(|e| e.to_string())?;
    in_file(&program, std::fs::copy(this, &program))?;

    let workload = Workload::new(&people, 10);
    let started = Instant::now();
    load(&server, &dir, &people.snapshot()?)?;
    println!("loaded in {:.0} s", started.elapsed().as_secs_f64());
    drop(people);

    // Now as a candidate will find it: started again from the folder alone.
    let mut again = Server::launch(&server, &dir, &DATA)?;
    again.ready(Duration::from_secs(1800))?;
    workload.check(&again)?;
    let questions = dir.join("questions.json");
    let text = serde_json::to_string(&workload).map_err(|e| e.to_string())?;
    in_file(&questions, std::fs::write(&questions, text))?;
    println!("{} questions checked; {} is ready to copy to {} machines", workload.questions.len(), dir.display(), std::env::consts::ARCH);
    Ok(())
}

fn measure_host(args: &[String]) -> Result<(), String> {
    let [dir, instance, dollars, disk, source, date, baseline, rate, seconds, json] = options(
        args,
        [
            "--dir", "--instance", "--price-per-hour", "--disk-per-month", "--price-source", "--price-date",
            "--baseline-cpu", "--rate", "--seconds", "--json",
        ],
    )?;
    let dir = PathBuf::from(dir.ok_or("measure needs --dir")?);
    let dir = in_file(&dir, dir.canonicalize())?;
    let price = match Price::from_options(instance, dollars, source, date)? {
        Some(price) => {
            let dmi = |name: &str| std::fs::read_to_string(format!("/sys/class/dmi/id/{name}")).unwrap_or_default();
            check_instance(&price, &dmi("sys_vendor"), &dmi("product_name"))?;
            Some(Monthly::new(price, disk, baseline)?)
        }
        None if disk.is_some() => return Err("--disk-per-month goes with the rest of the price".into()),
        None => None,
    };
    let (rate, seconds) = (number("--rate", rate, 20)?, number("--seconds", seconds, MEASURED_SECONDS as usize)?);
    let questions = dir.join("questions.json");
    let text = in_file(&questions, std::fs::read_to_string(&questions))?;
    let workload: Workload = serde_json::from_str(&text).map_err(|e| format!("{}: {e}", questions.display()))?;

    println!("{} people, {} KNOWS, {rate} queries a second for {seconds} s", workload.people, workload.knows);
    let report = measure(&dir.join("samyama"), &dir, &workload, price, rate, seconds as u64)?;
    if let Some(path) = json {
        let text = serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?;
        in_file(Path::new(path), std::fs::write(path, text + "\n"))?;
    }
    for (kind, l) in report.served.iter().flat_map(|s| &s.by_kind) {
        println!("{:<16} p50 {:>7.1} ms  p95 {:>7.1} ms  p99 {:>7.1} ms", kind.name(), l.p50_ms, l.p95_ms, l.p99_ms);
    }
    println!(
        "up in {}; memory {} now, {} at its peak; host CPU {}",
        report.load_seconds.map_or("-".into(), |s| format!("{s:.0} s")),
        gib(report.resident_bytes),
        gib(report.peak_bytes),
        report.host_cpu_percent.map_or("not known".into(), |c| format!("{c:.0}%")),
    );
    if let Some(why) = report.not_evidence() {
        println!("NOT EVIDENCE for COST-05: {why}");
    }
    if report.passed() {
        println!("good enough");
        Ok(())
    } else {
        Err(format!("not good enough: {}", report.problems().join("; ")))
    }
}

fn gib(bytes: Option<u64>) -> String {
    bytes.map_or("not known".into(), |b| format!("{:.2} GiB", b as f64 / (1u64 << 30) as f64))
}

fn pick_smallest(args: &[String]) -> Result<(), String> {
    let mut reports = Vec::new();
    for path in args {
        let text = in_file(Path::new(path), std::fs::read_to_string(path))?;
        reports.push(serde_json::from_str::<Report>(&text).map_err(|e| format!("{path}: {e}"))?);
    }
    let choice = pick(&reports)?;
    println!("| Instance | A month | Memory at its peak | Slowest p95 | Result |\n|---|---|---|---|---|");
    for r in &choice.ranked {
        let Some(price) = &r.price else { continue };
        let slowest = r.served.iter().flat_map(|s| s.by_kind.values()).map(|l| l.p95_ms).fold(f64::NAN, f64::max);
        println!(
            "| {} | ${:.2} | {} | {} | {} |",
            price.instance,
            price.dollars(),
            gib(r.peak_bytes),
            if slowest.is_nan() { "-".into() } else { format!("{slowest:.1} ms") },
            if r.passed() { "good enough".into() } else { r.problems().join("; ") },
        );
    }
    match choice.smallest.and_then(|r| r.price.as_ref()) {
        None => Err("none of these is good enough: try a larger one".into()),
        Some(p) if !choice.bounded => {
            Err(format!("{} is only the cheapest tried: it is not the smallest until a cheaper one fails", p.instance))
        }
        Some(p) => {
            println!("\nCOST-05: {} at ${:.2} a month ({}, {})", p.instance, p.dollars(), p.source, p.date);
            Ok(())
        }
    }
}

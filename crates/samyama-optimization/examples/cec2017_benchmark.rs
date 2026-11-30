//! Every single-objective solver on CEC2017 (OPT-01, #1620).
//!
//! ```text
//! python3 scripts/fetch_cec2017_data.py
//! cargo run --release -p samyama-optimization --example cec2017_benchmark -- \
//!     run --out data/cec/results > /dev/null
//! cargo run --release -p samyama-optimization --example cec2017_benchmark -- \
//!     summarize --results data/cec/results --docs docs/optimization/cec2017
//! ```
//!
//! `run` drives 29 solvers x 29 functions x D10/D30/D50 x 30 runs under the
//! protocol in `samyama_optimization::benchmarks::cec_protocol`, and appends
//! one CSV row per run to `runs.csv` as it finishes. It can be stopped and
//! started again: rows already written are skipped, and the iteration counts
//! are read back from `calibration.csv` rather than measured again, so a
//! resumed run is the same run. Several solvers print progress to stdout; send
//! it to /dev/null. Progress goes to stderr.
//!
//! `summarize` reads `runs.csv` and writes `summary.json` and one Markdown
//! table per dimension.
//!
//! Options for `run`: `--dims 10,30,50`, `--runs 30`, `--solvers A,B`,
//! `--functions 1,3,...`, `--threads N` (default: every core).

use samyama_optimization::benchmarks::cec2017::{Cec2017Function, FUNCTIONS, H1_DIMENSIONS};
use samyama_optimization::benchmarks::cec_protocol::{
    calibrate_iterations, max_fes, run_one, RunRecord, CHECKPOINTS, SO_SOLVERS,
};
use samyama_optimization::stats::{friedman, holm_adjust, wilcoxon_signed_rank};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

fn arg<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .map(|s| s.as_str())
}

fn list<T: std::str::FromStr>(s: &str) -> Vec<T> {
    s.split(',').filter_map(|v| v.trim().parse().ok()).collect()
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("run") => run(&args),
        Some("summarize") => summarize(&args),
        _ => {
            eprintln!(
                "usage: cec2017_benchmark run --out DIR [...] | summarize --results DIR --docs DIR"
            );
            std::process::exit(2);
        }
    }
}

const HEADER: &str = "solver,function,dim,run,seed,max_fes,evals_used,final_error,\
cp_0.01,cp_0.02,cp_0.03,cp_0.05,cp_0.1,cp_0.2,cp_0.3,cp_0.4,cp_0.5,cp_0.6,cp_0.7,cp_0.8,cp_0.9,cp_1.0,\
out_of_bounds,non_finite,population,iterations,wall_ms";

fn row(r: &RunRecord) -> String {
    let cps: Vec<String> = r.checkpoints.iter().map(|c| format!("{c:e}")).collect();
    format!(
        "{},{},{},{},{},{},{},{:e},{},{},{},{},{},{}",
        r.solver,
        r.function,
        r.dim,
        r.run,
        r.seed,
        r.max_fes,
        r.evals_used,
        r.final_error,
        cps.join(","),
        r.out_of_bounds,
        r.non_finite,
        r.population,
        r.iterations,
        r.wall_ms
    )
}

/// Iteration counts per (solver, dimension), measured once and kept.
fn calibration(
    out: &Path,
    solvers: &[String],
    dims: &[usize],
    threads: usize,
) -> HashMap<(String, usize), usize> {
    let path = out.join("calibration.csv");
    let mut known: HashMap<(String, usize), usize> = HashMap::new();
    if let Ok(text) = std::fs::read_to_string(&path) {
        for line in text.lines().skip(1) {
            let f: Vec<&str> = line.split(',').collect();
            if let [s, d, i] = f[..] {
                known.insert((s.to_string(), d.parse().unwrap()), i.parse().unwrap());
            }
        }
    }
    let todo: Vec<(String, usize)> = solvers
        .iter()
        .flat_map(|s| dims.iter().map(move |&d| (s.clone(), d)))
        .filter(|k| !known.contains_key(k))
        .collect();
    if !todo.is_empty() {
        eprintln!(
            "calibrating iteration counts for {} (solver, dimension) pairs",
            todo.len()
        );
        let queue = Arc::new(Mutex::new(VecDeque::from(todo)));
        let found = Arc::new(Mutex::new(Vec::new()));
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let (queue, found) = (queue.clone(), found.clone());
                std::thread::spawn(move || {
                    let pool = rayon::ThreadPoolBuilder::new()
                        .num_threads(1)
                        .build()
                        .unwrap();
                    loop {
                        let Some((s, d)) = queue.lock().unwrap().pop_front() else {
                            break;
                        };
                        let iters = pool.install(|| calibrate_iterations(&s, d, max_fes(d)));
                        found.lock().unwrap().push((s, d, iters));
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        for (s, d, i) in found.lock().unwrap().drain(..) {
            known.insert((s, d), i);
        }
        let mut rows: Vec<_> = known.iter().collect();
        rows.sort();
        let mut text = String::from("solver,dim,iterations\n");
        for ((s, d), i) in rows {
            text.push_str(&format!("{s},{d},{i}\n"));
        }
        std::fs::write(&path, text).unwrap();
    }
    known
}

fn run(args: &[String]) {
    let out = PathBuf::from(arg(args, "--out").unwrap_or("data/cec/results"));
    std::fs::create_dir_all(&out).unwrap();
    let dims: Vec<usize> = arg(args, "--dims")
        .map(list)
        .unwrap_or_else(|| H1_DIMENSIONS.to_vec());
    let runs: usize = arg(args, "--runs")
        .and_then(|v| v.parse().ok())
        .unwrap_or(30);
    let functions: Vec<u32> = arg(args, "--functions")
        .map(list)
        .unwrap_or_else(|| FUNCTIONS.to_vec());
    let solvers: Vec<String> = arg(args, "--solvers")
        .map(|s| s.split(',').map(str::to_string).collect())
        .unwrap_or_else(|| SO_SOLVERS.iter().map(|s| s.to_string()).collect());
    if let Some(bad) = solvers.iter().find(|s| !SO_SOLVERS.contains(&s.as_str())) {
        eprintln!("unknown solver {bad}; the single-objective solvers are {SO_SOLVERS:?}");
        std::process::exit(2);
    }
    let threads: usize = arg(args, "--threads")
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        });

    // Load every function first: a missing file should stop the run before
    // hours are spent, not halfway through.
    let mut fns: HashMap<(u32, usize), Arc<Cec2017Function>> = HashMap::new();
    for &d in &dims {
        for &id in &functions {
            let f = Cec2017Function::load(id, d).unwrap_or_else(|e| {
                eprintln!("{e}\nrun `python3 scripts/fetch_cec2017_data.py` first");
                std::process::exit(1)
            });
            fns.insert((id, d), Arc::new(f));
        }
    }

    let iters = Arc::new(calibration(&out, &solvers, &dims, threads));

    let csv = out.join("runs.csv");
    let mut done: BTreeSet<(String, u32, usize, usize)> = BTreeSet::new();
    if let Ok(f) = std::fs::File::open(&csv) {
        for line in std::io::BufReader::new(f)
            .lines()
            .skip(1)
            .map_while(Result::ok)
        {
            let c: Vec<&str> = line.split(',').collect();
            if c.len() >= 4 {
                done.insert((
                    c[0].to_string(),
                    c[1].parse().unwrap(),
                    c[2].parse().unwrap(),
                    c[3].parse().unwrap(),
                ));
            }
        }
    }
    let fresh = !csv.exists();
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&csv)
        .unwrap();
    if fresh {
        writeln!(file, "{HEADER}").unwrap();
    }
    let file = Arc::new(Mutex::new(file));

    // Smallest dimension first, so the D10 table is complete early.
    let mut queue = VecDeque::new();
    for &d in &dims {
        for &id in &functions {
            for s in &solvers {
                for r in 0..runs {
                    if !done.contains(&(s.clone(), id, d, r)) {
                        queue.push_back((s.clone(), id, d, r));
                    }
                }
            }
        }
    }
    let total = queue.len();
    eprintln!(
        "{total} runs to do ({} already in {}), on {threads} threads",
        done.len(),
        csv.display()
    );
    let queue = Arc::new(Mutex::new(queue));
    let fns = Arc::new(fns);
    let finished = Arc::new(Mutex::new(0usize));
    let started = std::time::Instant::now();

    let handles: Vec<_> = (0..threads)
        .map(|_| {
            let (queue, fns, iters, file, finished) =
                (queue.clone(), fns.clone(), iters.clone(), file.clone(), finished.clone());
            std::thread::spawn(move || {
                // One thread per run: the solvers' own rayon loops then
                // evaluate in a fixed order, so each run is reproducible.
                let pool = rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap();
                loop {
                    let Some((s, id, d, r)) = queue.lock().unwrap().pop_front() else { break };
                    let f = &fns[&(id, d)];
                    let n_iter = iters[&(s.clone(), d)];
                    let rec = pool.install(|| run_one(&s, f, r, r as u64, n_iter));
                    let line = row(&rec);
                    writeln!(file.lock().unwrap(), "{line}").unwrap();
                    let mut n = finished.lock().unwrap();
                    *n += 1;
                    if *n % 100 == 0 || *n == total {
                        let el = started.elapsed().as_secs_f64();
                        let eta = el / *n as f64 * (total - *n) as f64;
                        eprintln!(
                            "{n}/{total} runs, {:.1} h elapsed, about {:.1} h to go (last: {s} F{id} D{d})",
                            el / 3600.0,
                            eta / 3600.0
                        );
                    }
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    file.lock().unwrap().flush().unwrap();
    eprintln!("done: {}", csv.display());
}

// ───────────────────────────────────────────────────────────── summarize

#[derive(Default, Clone)]
struct Cell {
    errors: Vec<f64>,
    curves: Vec<[f64; 14]>,
    min_evals: u64,
    under_budget: usize,
    out_of_bounds: u64,
    non_finite: u64,
}

fn sorted(v: &[f64]) -> Vec<f64> {
    let mut s = v.to_vec();
    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
    s
}

fn median(v: &[f64]) -> f64 {
    let s = sorted(v);
    let n = s.len();
    if n % 2 == 1 {
        s[n / 2]
    } else {
        (s[n / 2 - 1] + s[n / 2]) / 2.0
    }
}

fn mean(v: &[f64]) -> f64 {
    v.iter().sum::<f64>() / v.len() as f64
}

/// Sample standard deviation (`n - 1`), as the competition's tables report.
fn std_dev(v: &[f64]) -> f64 {
    if v.len() < 2 {
        return 0.0;
    }
    let m = mean(v);
    (v.iter().map(|x| (x - m).powi(2)).sum::<f64>() / (v.len() - 1) as f64).sqrt()
}

fn summarize(args: &[String]) {
    let results = PathBuf::from(arg(args, "--results").unwrap_or("data/cec/results"));
    let docs = PathBuf::from(arg(args, "--docs").unwrap_or("docs/optimization/cec2017"));
    std::fs::create_dir_all(&docs).unwrap();
    let text = std::fs::read_to_string(results.join("runs.csv")).expect("runs.csv");
    let mut lines = text.lines();
    let header: Vec<&str> = lines.next().unwrap().split(',').collect();
    let col = |name: &str| header.iter().position(|h| *h == name).unwrap();
    let (c_s, c_f, c_d, c_err, c_ev, c_max, c_oob, c_nf) = (
        col("solver"),
        col("function"),
        col("dim"),
        col("final_error"),
        col("evals_used"),
        col("max_fes"),
        col("out_of_bounds"),
        col("non_finite"),
    );
    let c_cp0 = col("cp_0.01");

    let mut cells: BTreeMap<(usize, String, u32), Cell> = BTreeMap::new();
    for line in lines {
        let c: Vec<&str> = line.split(',').collect();
        if c.len() != header.len() {
            continue; // a row cut short by an interrupted run
        }
        let key = (
            c[c_d].parse().unwrap(),
            c[c_s].to_string(),
            c[c_f].parse().unwrap(),
        );
        let cell = cells.entry(key).or_insert_with(|| Cell {
            min_evals: u64::MAX,
            ..Default::default()
        });
        cell.errors.push(c[c_err].parse().unwrap());
        let mut cp = [0.0; 14];
        for (i, v) in cp.iter_mut().enumerate() {
            *v = c[c_cp0 + i].parse().unwrap();
        }
        cell.curves.push(cp);
        let ev: u64 = c[c_ev].parse().unwrap();
        cell.min_evals = cell.min_evals.min(ev);
        if ev < c[c_max].parse::<u64>().unwrap() {
            cell.under_budget += 1;
        }
        cell.out_of_bounds += c[c_oob].parse::<u64>().unwrap();
        cell.non_finite += c[c_nf].parse::<u64>().unwrap();
    }

    let dims: BTreeSet<usize> = cells.keys().map(|k| k.0).collect();
    let mut per_dim = Vec::new();
    let mut cell_json = Vec::new();

    for &d in &dims {
        let solvers: Vec<String> = SO_SOLVERS
            .iter()
            .map(|s| s.to_string())
            .filter(|s| {
                FUNCTIONS
                    .iter()
                    .all(|f| cells.contains_key(&(d, s.clone(), *f)))
            })
            .collect();
        let functions: Vec<u32> = FUNCTIONS.to_vec();
        let complete = solvers.len() == SO_SOLVERS.len()
            && solvers.iter().all(|s| {
                functions
                    .iter()
                    .all(|f| cells[&(d, s.clone(), *f)].errors.len() >= 30)
            });

        for s in &solvers {
            for &f in &functions {
                let c = &cells[&(d, s.clone(), f)];
                let med_curve: Vec<f64> = (0..14)
                    .map(|i| median(&c.curves.iter().map(|cp| cp[i]).collect::<Vec<_>>()))
                    .collect();
                cell_json.push(serde_json::json!({
                    "solver": s, "function": f, "dim": d, "runs": c.errors.len(),
                    "best": sorted(&c.errors)[0], "worst": sorted(&c.errors)[c.errors.len() - 1],
                    "median": median(&c.errors), "mean": mean(&c.errors), "std": std_dev(&c.errors),
                    "solved_runs": c.errors.iter().filter(|e| **e == 0.0).count(),
                    "median_error_at_checkpoints": med_curve,
                    "min_evals_used": c.min_evals, "runs_under_budget": c.under_budget,
                    "out_of_bounds_evaluations": c.out_of_bounds, "non_finite_evaluations": c.non_finite,
                }));
            }
        }

        // Friedman over functions, on each solver's mean error -- the
        // statistic the competition ranks by.
        let means: Vec<Vec<f64>> = functions
            .iter()
            .map(|&f| {
                solvers
                    .iter()
                    .map(|s| mean(&cells[&(d, s.clone(), f)].errors))
                    .collect()
            })
            .collect();
        let fr = friedman(&means);
        let ranks: Vec<(String, f64)> = match &fr {
            Some(fr) => solvers
                .iter()
                .cloned()
                .zip(fr.average_ranks.iter().copied())
                .collect(),
            None => Vec::new(),
        };

        // Dominance (spec 07, CH-OPT-BENCH pass rule): a solver whose mean
        // error is beaten by one other solver on every function.
        let mut dominated = Vec::new();
        for (a, sa) in solvers.iter().enumerate() {
            for (b, sb) in solvers.iter().enumerate() {
                if a != b && means.iter().all(|row| row[b] < row[a]) {
                    dominated.push(serde_json::json!({"solver": sa, "dominated_by": sb}));
                }
            }
        }

        // Wilcoxon signed-rank on mean errors over functions, every pair,
        // Holm across the family.
        let mut pairs = Vec::new();
        let mut raw = Vec::new();
        for a in 0..solvers.len() {
            for b in a + 1..solvers.len() {
                let xa: Vec<f64> = means.iter().map(|r| r[a]).collect();
                let xb: Vec<f64> = means.iter().map(|r| r[b]).collect();
                if let Some(w) = wilcoxon_signed_rank(&xa, &xb) {
                    raw.push(w.p_two_sided);
                    pairs.push((
                        solvers[a].clone(),
                        solvers[b].clone(),
                        w.p_two_sided,
                        w.w_plus,
                        w.w_minus,
                    ));
                }
            }
        }
        let adj = holm_adjust(&raw);
        let pairs_json: Vec<_> = pairs
            .iter()
            .zip(&adj)
            .map(|((a, b, p, wp, wm), h)| {
                serde_json::json!({"a": a, "b": b, "p": p, "p_holm": h,
                    "better": if wp > wm { b } else { a }})
            })
            .collect();
        let significant = adj.iter().filter(|p| **p < 0.05).count();

        let under: usize = solvers
            .iter()
            .flat_map(|s| functions.iter().map(move |f| (s, f)))
            .map(|(s, f)| cells[&(d, s.clone(), *f)].under_budget)
            .sum();
        let oob: u64 = solvers
            .iter()
            .flat_map(|s| functions.iter().map(move |f| (s, f)))
            .map(|(s, f)| cells[&(d, s.clone(), *f)].out_of_bounds)
            .sum();

        per_dim.push(serde_json::json!({
            "dim": d, "max_fes": max_fes(d), "solvers": solvers.len(), "functions": functions.len(),
            "complete": complete,
            "friedman": fr.as_ref().map(|f| serde_json::json!({
                "chi_square": f.chi_square, "df": f.chi_square_df, "p": f.chi_square_p,
                "iman_davenport_f": f.iman_davenport_f, "iman_davenport_p": f.iman_davenport_p})),
            "average_rank": ranks.iter().map(|(s, r)| serde_json::json!({"solver": s, "rank": r})).collect::<Vec<_>>(),
            "dominated": dominated,
            "wilcoxon_pairs": pairs_json.len(), "wilcoxon_significant_after_holm": significant,
            "wilcoxon": pairs_json,
            "runs_under_budget": under, "out_of_bounds_evaluations": oob,
        }));

        write_table(&docs, d, &solvers, &functions, &cells, &ranks, complete);
    }

    let summary = serde_json::json!({
        "suite": "CEC2017", "functions": FUNCTIONS, "checkpoints": CHECKPOINTS,
        "protocol": "crates/samyama-optimization/src/benchmarks/cec_protocol.rs",
        "per_dimension": per_dim, "cells": cell_json,
    });
    std::fs::write(
        docs.join("summary.json"),
        serde_json::to_string_pretty(&summary).unwrap(),
    )
    .unwrap();
    eprintln!("wrote {}", docs.join("summary.json").display());
}

fn write_table(
    docs: &Path,
    d: usize,
    solvers: &[String],
    functions: &[u32],
    cells: &BTreeMap<(usize, String, u32), Cell>,
    ranks: &[(String, f64)],
    complete: bool,
) {
    let mut by_rank: Vec<&(String, f64)> = ranks.iter().collect();
    by_rank.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap());
    let order: Vec<String> = if by_rank.is_empty() {
        solvers.to_vec()
    } else {
        by_rank.iter().map(|(s, _)| s.clone()).collect()
    };
    let mut md = format!(
        "# CEC2017 at D{d}: mean error over {} runs\n\n\
         Generated by `cargo run --release -p samyama-optimization --example cec2017_benchmark -- summarize`\n\
         from `runs.csv`; do not edit by hand. Error is `f(x_best) - F*` after {} evaluations,\n\
         with errors below 1e-8 reported as 0. Columns are ordered by Friedman average rank\n\
         (lowest first). See [../CEC2017.md](../CEC2017.md) for the protocol.\n\n",
        cells.values().next().map(|c| c.errors.len()).unwrap_or(0),
        max_fes(d),
    );
    if !complete {
        md.push_str("**Incomplete:** some (solver, function) cells have fewer than 30 runs.\n\n");
    }
    md.push_str("| F |");
    for s in &order {
        md.push_str(&format!(" {s} |"));
    }
    md.push_str("\n|---|");
    md.push_str(&"---:|".repeat(order.len()));
    md.push('\n');
    for &f in functions {
        md.push_str(&format!("| F{f} |"));
        let row: Vec<f64> = order
            .iter()
            .map(|s| mean(&cells[&(d, s.clone(), f)].errors))
            .collect();
        let best = row.iter().cloned().fold(f64::INFINITY, f64::min);
        for v in row {
            let cell = format!("{v:.2e}");
            if v == best {
                md.push_str(&format!(" **{cell}** |"));
            } else {
                md.push_str(&format!(" {cell} |"));
            }
        }
        md.push('\n');
    }
    if !by_rank.is_empty() {
        md.push_str("| **rank** |");
        for (_, r) in &by_rank {
            md.push_str(&format!(" {r:.2} |"));
        }
        md.push('\n');
    }
    std::fs::write(docs.join(format!("results-D{d}.md")), md).unwrap();
}

//! Our arm of the reference-parity comparisons (OPT-04, #1760).
//!
//! `scripts/opt_parity.py` runs each of the seven solvers that has a canonical
//! counterpart -- DE, GA, PSO, CMA-ES, NSGA-II, SPEA2, MOEA/D -- here and in
//! SciPy, DEAP, pycma or pymoo, and compares the two distributions. This
//! program is the half that runs our code:
//!
//! ```text
//! cargo run --release -p samyama-optimization --example opt_parity -- \
//!     run --algorithm DE --problem rastrigin --dim 10 --pop 20 --iterations 100 --seeds 30
//! cargo run --release -p samyama-optimization --example opt_parity -- \
//!     evaluate --problem zdt1 --dim 30 < points.json
//! ```
//!
//! `run` prints one JSON object per seed: the final best fitness for a
//! single-objective solver, the final non-dominated front for a
//! multi-objective one, and in both cases the evaluations made, so the other
//! arm can be given the same budget. `evaluate` reads points from stdin and
//! prints this crate's objective values at them, which is how the harness
//! checks that both arms solve the same problem rather than assuming it.
//!
//! Several solvers print progress to stdout; result lines start with `{` and
//! the harness reads only those.

use ndarray::Array1;
use samyama_optimization::algorithms::*;
use samyama_optimization::benchmarks::multi_objective::ZDT;
use samyama_optimization::benchmarks::single_objective::so_suite;
use samyama_optimization::common::{MultiObjectiveProblem, Problem, SolverConfig};
use std::io::Read;
use std::sync::atomic::{AtomicU64, Ordering};

fn arg<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .map(|s| s.as_str())
}

fn num(args: &[String], name: &str, default: usize) -> usize {
    arg(args, name)
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// A single-objective problem from the crate's suite, counting evaluations.
struct So {
    f: fn(&Array1<f64>) -> f64,
    dim: usize,
    lower: f64,
    upper: f64,
    evals: AtomicU64,
}

impl Problem for So {
    fn objective(&self, x: &Array1<f64>) -> f64 {
        self.evals.fetch_add(1, Ordering::Relaxed);
        (self.f)(x)
    }
    fn dim(&self) -> usize {
        self.dim
    }
    fn bounds(&self) -> (Array1<f64>, Array1<f64>) {
        (
            Array1::from_elem(self.dim, self.lower),
            Array1::from_elem(self.dim, self.upper),
        )
    }
}

/// A ZDT problem, counting evaluations.
struct Mo {
    zdt: ZDT,
    evals: AtomicU64,
}

impl MultiObjectiveProblem for Mo {
    fn objectives(&self, x: &Array1<f64>) -> Vec<f64> {
        self.evals.fetch_add(1, Ordering::Relaxed);
        self.zdt.objectives(x)
    }
    fn num_objectives(&self) -> usize {
        2
    }
    fn dim(&self) -> usize {
        self.zdt.dim
    }
    fn bounds(&self) -> (Array1<f64>, Array1<f64>) {
        self.zdt.bounds()
    }
}

fn so_problem(name: &str, dim: usize) -> Option<So> {
    so_suite(dim)
        .into_iter()
        .find(|s| s.name == name)
        .map(|s| So {
            f: s.func,
            dim,
            lower: s.lower,
            upper: s.upper,
            evals: AtomicU64::new(0),
        })
}

fn zdt(name: &str, dim: usize) -> Option<ZDT> {
    let v: u8 = name.strip_prefix("zdt")?.parse().ok()?;
    matches!(v, 1 | 2 | 3 | 4 | 6).then_some(ZDT { variant: v, dim })
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("run") => run(&args),
        Some("evaluate") => evaluate(&args),
        _ => {
            eprintln!("usage: opt_parity run --algorithm A --problem P [...] | evaluate --problem P --dim N < points");
            std::process::exit(2);
        }
    }
}

fn run(args: &[String]) {
    let algorithm = arg(args, "--algorithm").expect("--algorithm");
    let problem = arg(args, "--problem").expect("--problem");
    let dim = num(args, "--dim", 10);
    let cfg = SolverConfig {
        population_size: num(args, "--pop", 50),
        max_iterations: num(args, "--iterations", 100),
    };
    let seeds = num(args, "--seeds", 30) as u64;

    for seed in 0..seeds {
        let line = match algorithm {
            "DE" | "GA" | "PSO" | "CMAES" => {
                let p = so_problem(problem, dim).unwrap_or_else(|| panic!("no problem {problem}"));
                let r = match algorithm {
                    "DE" => DESolver::new(cfg.clone()).with_seed(seed).solve(&p),
                    "GA" => GASolver::new(cfg.clone()).with_seed(seed).solve(&p),
                    "PSO" => PSOSolver::new(cfg.clone()).with_seed(seed).solve(&p),
                    _ => CMAESSolver::new(cfg.clone()).with_seed(seed).solve(&p),
                };
                serde_json::json!({
                    "seed": seed, "best": r.best_fitness,
                    "evaluations": p.evals.load(Ordering::Relaxed),
                })
            }
            "NSGA2" | "SPEA2" | "MOEAD" => {
                let p = Mo {
                    zdt: zdt(problem, dim).unwrap_or_else(|| panic!("no problem {problem}")),
                    evals: AtomicU64::new(0),
                };
                let r = match algorithm {
                    "NSGA2" => NSGA2Solver::new(cfg.clone()).with_seed(seed).solve(&p),
                    "SPEA2" => SPEA2Solver::new(cfg.clone()).with_seed(seed).solve(&p),
                    _ => MOEADSolver::new(cfg.clone()).with_seed(seed).solve(&p),
                };
                let front: Vec<&Vec<f64>> = r.pareto_front.iter().map(|i| &i.fitness).collect();
                serde_json::json!({
                    "seed": seed, "front": front,
                    "evaluations": p.evals.load(Ordering::Relaxed),
                })
            }
            other => panic!("no reference comparison for {other}"),
        };
        println!("{line}");
    }
}

fn evaluate(args: &[String]) {
    let problem = arg(args, "--problem").expect("--problem");
    let dim = num(args, "--dim", 10);
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input).unwrap();
    let points: Vec<Vec<f64>> = serde_json::from_str(&input).expect("a JSON list of points");
    let values: Vec<serde_json::Value> = points
        .into_iter()
        .map(|x| {
            let x = Array1::from(x);
            if let Some(z) = zdt(problem, dim) {
                serde_json::json!(z.objectives(&x))
            } else {
                let p = so_problem(problem, dim).unwrap_or_else(|| panic!("no problem {problem}"));
                serde_json::json!((p.f)(&x))
            }
        })
        .collect();
    println!("{}", serde_json::Value::Array(values));
}

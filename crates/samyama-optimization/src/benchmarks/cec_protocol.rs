//! Running a solver under the CEC2017 protocol (OPT-01, #1620).
//!
//! The competition's rules, as `Definitions of CEC2017 benchmark suite` states
//! them, and as this module applies them:
//!
//! - **Budget:** `10000 * D` function evaluations per run. [`Recorder`] counts
//!   every evaluation and ends the run through [`Problem::budget_exhausted`],
//!   which every solver checks at the top of each iteration. A solver can
//!   overshoot by the rest of one iteration; those evaluations are made, and
//!   **are not scored** -- the error reported is the best of the first
//!   `10000 * D`, which is what the rules ask for.
//! - **Error:** `f(x_best) - F*`, with errors below `1e-8` counted as zero.
//! - **Checkpoints:** the error at 1, 2, 3, 5, 10, 20, ... 100% of the budget,
//!   the fourteen points the competition's result tables use.
//! - **Search range:** `[-100, 100]^D`. Evaluations outside it are counted and
//!   reported rather than refused, so a solver that leaves the box is visible
//!   in the results instead of being silently clipped.
//!
//! The competition asks for 51 runs; OPT-01 asks for 30 seeds, and the runner
//! defaults to that.
//!
//! **Iterations.** The solvers take an iteration count, not an evaluation
//! budget, and several of them schedule their behaviour by it: L-SHADE shrinks
//! its population, simulated annealing cools, GWO narrows its search, all as a
//! fraction of `max_iterations`. Setting it to "very large" and letting the
//! budget stop the run would leave every such schedule at its start.
//! [`calibrate_iterations`] instead measures how many evaluations each solver
//! makes for a given iteration count, on a cheap problem of the same shape, and
//! picks the count that reaches the budget, plus a 5% margin. The budget then
//! ends the run, and a schedule has reached at least 95% of its course.

use super::cec2017::{Cec2017Function, ERROR_FLOOR};
use crate::algorithms::*;
use crate::common::{OptimizationResult, Problem, SolverConfig};
use ndarray::Array1;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// Every single-objective solver `algo.or.solve` dispatches, by the names it
/// accepts. The other six names it accepts are multi-objective and have no
/// place on a single-objective suite.
pub const SO_SOLVERS: [&str; 29] = [
    "Rao1", "Rao2", "Rao3", "QORao", "TLBO", "ITLBO", "GOTLBO", "Jaya", "QOJaya", "SAMPJaya",
    "EHRJaya", "BMR", "BWR", "BMWR", "PSO", "DE", "LSHADE", "CMAES", "GA", "SA", "ABC", "GSA",
    "HS", "FPA", "Firefly", "Cuckoo", "GWO", "Bat", "SAPHR",
];

/// The fractions of the budget at which the error is recorded.
pub const CHECKPOINTS: [f64; 14] = [
    0.01, 0.02, 0.03, 0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0,
];

/// The evaluation budget at dimension `dim`.
pub fn max_fes(dim: usize) -> u64 {
    10_000 * dim as u64
}

/// The population a solver is run with.
///
/// 50, the crate's `SolverConfig::default()`, for every solver, except the two
/// whose modules document their paper's own rule: L-SHADE starts at `18 * D`
/// and CMA-ES uses `4 + floor(3 ln D)`. Nothing is tuned per function.
pub fn population_for(name: &str, dim: usize) -> usize {
    match name {
        "LSHADE" => 18 * dim,
        "CMAES" => 4 + (3.0 * (dim as f64).ln()).floor() as usize,
        _ => SolverConfig::default().population_size,
    }
}

/// Run one named solver. `None` for a name that is not in [`SO_SOLVERS`].
pub fn solve_named<P: Problem>(
    name: &str,
    cfg: SolverConfig,
    seed: u64,
    p: &P,
) -> Option<OptimizationResult> {
    Some(match name {
        "Rao1" => RaoSolver::new(cfg, RaoVariant::Rao1)
            .with_seed(seed)
            .solve(p),
        "Rao2" => RaoSolver::new(cfg, RaoVariant::Rao2)
            .with_seed(seed)
            .solve(p),
        "Rao3" => RaoSolver::new(cfg, RaoVariant::Rao3)
            .with_seed(seed)
            .solve(p),
        // As `algo.or.solve` builds it.
        "QORao" => QORaoSolver::new(cfg, RaoVariant::Rao1)
            .with_seed(seed)
            .solve(p),
        "TLBO" => TLBOSolver::new(cfg).with_seed(seed).solve(p),
        "ITLBO" => ITLBOSolver::new(cfg).with_seed(seed).solve(p),
        "GOTLBO" => GOTLBOSolver::new(cfg).with_seed(seed).solve(p),
        "Jaya" => JayaSolver::new(cfg).with_seed(seed).solve(p),
        "QOJaya" => QOJayaSolver::new(cfg).with_seed(seed).solve(p),
        "SAMPJaya" => SAMPJayaSolver::new(cfg).with_seed(seed).solve(p),
        "EHRJaya" => EHRJayaSolver::new(cfg).with_seed(seed).solve(p),
        "BMR" => BMRSolver::new(cfg).with_seed(seed).solve(p),
        "BWR" => BWRSolver::new(cfg).with_seed(seed).solve(p),
        "BMWR" => BMWRSolver::new(cfg).with_seed(seed).solve(p),
        "PSO" => PSOSolver::new(cfg).with_seed(seed).solve(p),
        "DE" => DESolver::new(cfg).with_seed(seed).solve(p),
        "LSHADE" => LSHADESolver::new(cfg).with_seed(seed).solve(p),
        "CMAES" => CMAESSolver::new(cfg).with_seed(seed).solve(p),
        "GA" => GASolver::new(cfg).with_seed(seed).solve(p),
        "SA" => SASolver::new(cfg).with_seed(seed).solve(p),
        "ABC" => ABCSolver::new(cfg).with_seed(seed).solve(p),
        "GSA" => GSASolver::new(cfg).with_seed(seed).solve(p),
        "HS" => HSSolver::new(cfg).with_seed(seed).solve(p),
        "FPA" => FPASolver::new(cfg).with_seed(seed).solve(p),
        "Firefly" => FireflySolver::new(cfg).with_seed(seed).solve(p),
        "Cuckoo" => CuckooSolver::new(cfg).with_seed(seed).solve(p),
        "GWO" => GWOSolver::new(cfg).with_seed(seed).solve(p),
        "Bat" => BatSolver::new(cfg).with_seed(seed).solve(p),
        "SAPHR" => SAPHRSolver::new(cfg).with_seed(seed).solve(p),
        _ => return None,
    })
}

/// Counts evaluations and nothing else; used to calibrate iteration counts.
struct Counting {
    dim: usize,
    evals: AtomicU64,
}

impl Problem for Counting {
    fn objective(&self, x: &Array1<f64>) -> f64 {
        self.evals.fetch_add(1, Ordering::Relaxed);
        x.iter().map(|v| v * v).sum()
    }
    fn dim(&self) -> usize {
        self.dim
    }
    fn bounds(&self) -> (Array1<f64>, Array1<f64>) {
        (
            Array1::from_elem(self.dim, -100.0),
            Array1::from_elem(self.dim, 100.0),
        )
    }
}

/// The iteration count at which `name` makes at least `budget` evaluations at
/// dimension `dim`, plus a 5% margin. Measured, by running the solver on a
/// sphere of the same dimension and bounds; see the module note for why.
///
/// A solver whose evaluations per iteration depend on the objective can still
/// fall short on a real function. The runner records the evaluations each run
/// actually made, so a run that ended under budget is visible.
pub fn calibrate_iterations(name: &str, dim: usize, budget: u64) -> usize {
    let pop = population_for(name, dim);
    let evals_at = |iters: usize| -> u64 {
        let p = Counting {
            dim,
            evals: AtomicU64::new(0),
        };
        let cfg = SolverConfig {
            population_size: pop,
            max_iterations: iters,
        };
        solve_named(name, cfg, 0, &p).expect("a solver in SO_SOLVERS");
        p.evals.load(Ordering::Relaxed)
    };
    let mut iters = ((budget as f64 / pop as f64).ceil() as usize).max(1);
    for _ in 0..6 {
        let used = evals_at(iters);
        if used >= budget {
            break;
        }
        // Scale by what this count actually used. Never shrink, and always
        // move: a solver with a fixed overhead and few evaluations per
        // iteration would otherwise creep up one ratio at a time.
        let ratio = budget as f64 / used.max(1) as f64;
        iters = ((iters as f64 * ratio * 1.01).ceil() as usize).max(iters + 1);
    }
    (iters as f64 * 1.05).ceil() as usize
}

/// What one run produced.
#[derive(Clone, Debug)]
pub struct RunRecord {
    pub solver: String,
    pub function: u32,
    pub dim: usize,
    pub run: usize,
    pub seed: u64,
    pub max_fes: u64,
    /// Every evaluation the solver made, including any past the budget.
    pub evals_used: u64,
    /// The error at the budget, or at the last evaluation if the solver
    /// stopped short of it.
    pub final_error: f64,
    /// The error at each of [`CHECKPOINTS`].
    pub checkpoints: [f64; 14],
    /// Scored evaluations at a point outside `[-100, 100]^D`.
    pub out_of_bounds: u64,
    /// Scored evaluations that returned NaN or infinity.
    pub non_finite: u64,
    pub population: usize,
    pub iterations: usize,
    pub wall_ms: u128,
}

struct State {
    evals: u64,
    best: f64,
    next_checkpoint: usize,
    checkpoints: [f64; 14],
    out_of_bounds: u64,
    non_finite: u64,
}

/// A CEC2017 function with the protocol's bookkeeping around it.
pub struct Recorder<'a> {
    f: &'a Cec2017Function,
    budget: u64,
    marks: [u64; 14],
    state: Mutex<State>,
    evals: AtomicU64,
}

impl<'a> Recorder<'a> {
    pub fn new(f: &'a Cec2017Function, budget: u64) -> Self {
        let mut marks = [0u64; 14];
        for (m, frac) in marks.iter_mut().zip(CHECKPOINTS) {
            *m = ((budget as f64 * frac).round() as u64).max(1);
        }
        Self {
            f,
            budget,
            marks,
            state: Mutex::new(State {
                evals: 0,
                best: f64::INFINITY,
                next_checkpoint: 0,
                checkpoints: [f64::NAN; 14],
                out_of_bounds: 0,
                non_finite: 0,
            }),
            evals: AtomicU64::new(0),
        }
    }

    /// Error, evaluations, checkpoints, out-of-bounds and non-finite counts.
    fn finish(&self) -> (f64, u64, [f64; 14], u64, u64) {
        let s = self.state.lock().unwrap();
        let best_err = self.f.error(s.best);
        let mut cps = s.checkpoints;
        // A run that stopped short carries its last error to the remaining
        // checkpoints; `evals_used` says that it did.
        for c in cps.iter_mut().skip(s.next_checkpoint) {
            *c = best_err;
        }
        (best_err, s.evals, cps, s.out_of_bounds, s.non_finite)
    }
}

impl Problem for Recorder<'_> {
    fn objective(&self, x: &Array1<f64>) -> f64 {
        let v = self.f.objective(x);
        self.evals.fetch_add(1, Ordering::Relaxed);
        let mut s = self.state.lock().unwrap();
        s.evals += 1;
        if s.evals <= self.budget {
            if x.iter().any(|&xi| !(-100.0..=100.0).contains(&xi)) {
                s.out_of_bounds += 1;
            }
            if v.is_finite() {
                if v < s.best {
                    s.best = v;
                }
            } else {
                s.non_finite += 1;
            }
            while s.next_checkpoint < 14 && s.evals >= self.marks[s.next_checkpoint] {
                let e = self.f.error(s.best);
                let i = s.next_checkpoint;
                s.checkpoints[i] = e;
                s.next_checkpoint += 1;
            }
        }
        v
    }

    fn dim(&self) -> usize {
        self.f.dim()
    }

    fn bounds(&self) -> (Array1<f64>, Array1<f64>) {
        self.f.bounds()
    }

    fn budget_exhausted(&self) -> bool {
        self.evals.load(Ordering::Relaxed) >= self.budget
    }
}

/// One run of `name` on `f`, with `iterations` from [`calibrate_iterations`].
///
/// Solvers evaluate a population with rayon. The caller should run this inside
/// a one-thread pool, so evaluations happen in one order and the run is
/// reproducible from its seed: which evaluations fall inside the budget
/// depends on that order.
pub fn run_one(
    name: &str,
    f: &Cec2017Function,
    run: usize,
    seed: u64,
    iterations: usize,
) -> RunRecord {
    let dim = f.dim();
    let budget = max_fes(dim);
    let rec = Recorder::new(f, budget);
    let population = population_for(name, dim);
    let cfg = SolverConfig {
        population_size: population,
        max_iterations: iterations,
    };
    let t0 = std::time::Instant::now();
    solve_named(name, cfg, seed, &rec).expect("a solver in SO_SOLVERS");
    let wall_ms = t0.elapsed().as_millis();
    let (final_error, evals_used, checkpoints, out_of_bounds, non_finite) = rec.finish();
    RunRecord {
        solver: name.to_string(),
        function: f.id(),
        dim,
        run,
        seed,
        max_fes: budget,
        evals_used,
        final_error,
        checkpoints,
        out_of_bounds,
        non_finite,
        population,
        iterations,
        wall_ms,
    }
}

/// `ERROR_FLOOR`, re-exported for the runner's success rate: a run succeeds
/// when its error is below it, which the error already reports as zero.
pub const SUCCESS_BELOW: f64 = ERROR_FLOOR;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::benchmarks::cec2017::Cec2017Data;

    /// F1 with an identity rotation and zero shift: a bent cigar at 0. Two
    /// dimensions, so a full budget is 20,000 evaluations and the tests stay
    /// quick in CI's debug build.
    fn sphere_like() -> Cec2017Function {
        let n = 2;
        let mut m = vec![0.0; n * n];
        for i in 0..n {
            m[i * n + i] = 1.0;
        }
        Cec2017Function::new(Cec2017Data::from_parts(1, n, m, vec![0.0; n], vec![]).unwrap())
    }

    #[test]
    fn every_dispatched_single_objective_name_runs() {
        let f = sphere_like();
        for name in SO_SOLVERS {
            let cfg = SolverConfig {
                population_size: population_for(name, 2),
                max_iterations: 3,
            };
            assert!(solve_named(name, cfg, 1, &f).is_some(), "{name}");
        }
        assert!(solve_named("NSGA2", SolverConfig::default(), 1, &f).is_none());
    }

    #[test]
    fn calibrated_iterations_reach_the_budget_and_the_budget_ends_the_run() {
        let f = sphere_like();
        let budget = max_fes(2);
        for name in SO_SOLVERS {
            let iters = calibrate_iterations(name, 2, budget);
            let r = run_one(name, &f, 0, 7, iters);
            assert!(
                r.evals_used >= budget,
                "{name}: {} of {budget} evaluations",
                r.evals_used
            );
            // Overshoot is at most one iteration's evaluations; a solver that
            // ignored the budget would run all `iters` iterations.
            assert!(
                r.evals_used < budget + budget / 2,
                "{name}: {} evaluations, budget {budget}: the budget did not stop it",
                r.evals_used
            );
            assert!(
                r.checkpoints.iter().all(|c| c.is_finite()),
                "{name}: {:?}",
                r.checkpoints
            );
            assert!(
                r.checkpoints.windows(2).all(|w| w[1] <= w[0]),
                "{name}: best-so-far went up: {:?}",
                r.checkpoints
            );
            assert_eq!(r.final_error, r.checkpoints[13], "{name}");
        }
    }

    #[test]
    fn evaluations_past_the_budget_are_not_scored() {
        let f = sphere_like();
        let rec = Recorder::new(&f, 2);
        let far = Array1::from_elem(2, 50.0);
        let at = Array1::from_elem(2, 0.0);
        rec.objective(&far);
        rec.objective(&far);
        assert!(rec.budget_exhausted());
        rec.objective(&at); // the optimum, one past the budget
        let (err, evals, _, _, _) = rec.finish();
        assert_eq!(evals, 3);
        assert!(
            err > 0.0,
            "an evaluation past the budget was scored: error {err}"
        );
    }

    #[test]
    fn out_of_bounds_evaluations_are_counted() {
        let f = sphere_like();
        let rec = Recorder::new(&f, 10);
        rec.objective(&Array1::from_elem(2, 150.0));
        rec.objective(&Array1::from_elem(2, 1.0));
        assert_eq!(rec.finish().3, 1);
    }

    #[test]
    fn the_same_seed_gives_the_same_run_in_a_one_thread_pool() {
        let f = sphere_like();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        for name in ["Jaya", "LSHADE", "CMAES", "TLBO"] {
            let iters = calibrate_iterations(name, 2, max_fes(2));
            let a = pool.install(|| run_one(name, &f, 0, 42, iters));
            let b = pool.install(|| run_one(name, &f, 0, 42, iters));
            assert_eq!(a.final_error.to_bits(), b.final_error.to_bits(), "{name}");
            assert_eq!(a.evals_used, b.evals_used, "{name}");
        }
    }
}

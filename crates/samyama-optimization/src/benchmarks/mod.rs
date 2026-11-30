//! Independent benchmark suite for the Rao algorithm family and baselines.
//!
//! Built for Paper 8 (graph-grounded optimization). Provides:
//!   - [`single_objective`] — standard SO test functions (sphere, rastrigin,
//!     ackley, rosenbrock, griewank, schwefel, levy, zakharov, dixon-price,
//!     styblinski-tang) with documented global optima.
//!   - [`multi_objective`] — ZDT1-6 and DTLZ1-7.
//!   - [`runner`] — drives a set of solvers across a set of problems for K
//!     seeds and emits a record per (solver, problem, seed) cell.
//!
//! CSV emission and statistical analysis (Wilcoxon, HV, IGD) are wired in
//! `examples/run_baseline_suite.rs`. Determinism note: every solver takes
//! `with_seed(u64)` and is reproducible given one; with no seed it draws from
//! entropy and replicate variance is reported in mean/std/min/max.
//!
//! CEC2017/CEC2022 shifted+rotated functions require data files distributed
//! with the official CEC test packages, read from `data/cec/` (see
//! [`cec_data`]). [`cec2017`] is the CEC2017 suite, ported from the official
//! C code; `scripts/fetch_cec2017_data.py` downloads its data. CEC2022 has a
//! loader stub and no functions yet.

pub mod cec2017;
pub mod cec_protocol;
pub mod cec_report;
pub mod cec_data;
pub mod multi_objective;
pub mod runner;
pub mod single_objective;

pub use multi_objective::{
    moo_suite, non_dominated, MOProblemSpec, DTLZ, DTLZ_FRONT_SAMPLES_PER_AXIS, ZDT, ZDT_FRONT_SAMPLES,
};
pub use runner::{run_mo_suite, run_so_suite, MORecord, SORecord};
pub use single_objective::{so_suite, SOProblemSpec};

//! Reading CEC2017 runs back and summarising them (OPT-01, #1620).
//!
//! The runner (`examples/cec2017_benchmark.rs`) writes one CSV row per
//! [`RunRecord`]; this module is the row format both ways, and the statistics
//! the published tables are built from. It is a library module rather than
//! code in the example so the arithmetic behind a published number has tests.

use super::cec_protocol::RunRecord;

/// The columns of `runs.csv`, in order.
pub const CSV_HEADER: &str = "solver,function,dim,run,seed,max_fes,evals_used,final_error,\
cp_0.01,cp_0.02,cp_0.03,cp_0.05,cp_0.1,cp_0.2,cp_0.3,cp_0.4,cp_0.5,cp_0.6,cp_0.7,cp_0.8,cp_0.9,cp_1.0,\
out_of_bounds,non_finite,population,iterations,wall_ms";

const COLUMNS: usize = 27;

/// One run as a CSV row. Floats are written with `{:e}`, Rust's shortest
/// representation that reads back to the same bits.
pub fn to_csv(r: &RunRecord) -> String {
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

/// Read a row written by [`to_csv`]. A row with the wrong number of columns --
/// the last line of a run that was killed mid-write -- is an error, not a
/// partly filled record.
pub fn from_csv(line: &str) -> Result<RunRecord, String> {
    let c: Vec<&str> = line.trim_end().split(',').collect();
    if c.len() != COLUMNS {
        return Err(format!("{} columns, expected {COLUMNS}: `{line}`", c.len()));
    }
    fn p<T: std::str::FromStr>(s: &str, what: &str) -> Result<T, String> {
        s.parse().map_err(|_| format!("{what}: cannot read `{s}`"))
    }
    let mut checkpoints = [0.0; 14];
    for (i, v) in checkpoints.iter_mut().enumerate() {
        *v = p(c[8 + i], "checkpoint")?;
    }
    Ok(RunRecord {
        solver: c[0].to_string(),
        function: p(c[1], "function")?,
        dim: p(c[2], "dim")?,
        run: p(c[3], "run")?,
        seed: p(c[4], "seed")?,
        max_fes: p(c[5], "max_fes")?,
        evals_used: p(c[6], "evals_used")?,
        final_error: p(c[7], "final_error")?,
        checkpoints,
        out_of_bounds: p(c[22], "out_of_bounds")?,
        non_finite: p(c[23], "non_finite")?,
        population: p(c[24], "population")?,
        iterations: p(c[25], "iterations")?,
        wall_ms: p(c[26], "wall_ms")?,
    })
}

/// The per-cell statistics the competition's tables report.
#[derive(Clone, Debug, PartialEq)]
pub struct ErrorStats {
    pub runs: usize,
    pub best: f64,
    pub worst: f64,
    pub median: f64,
    pub mean: f64,
    /// Sample standard deviation (`n - 1`), as the competition's tables and
    /// MATLAB's `std` compute it. Zero for a single run.
    pub std: f64,
    /// Runs whose error is zero, i.e. below the `1e-8` floor.
    pub solved: usize,
}

/// Statistics over one cell's final errors. `None` for no runs, or for a
/// non-finite error: a mean over infinity is not a number to publish.
pub fn error_stats(errors: &[f64]) -> Option<ErrorStats> {
    if errors.is_empty() || errors.iter().any(|e| !e.is_finite()) {
        return None;
    }
    let mut s = errors.to_vec();
    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = s.len();
    let median = if n % 2 == 1 {
        s[n / 2]
    } else {
        (s[n / 2 - 1] + s[n / 2]) / 2.0
    };
    // Summed in run order, not sorted order: the last bit of a mean depends on
    // the order of the additions, and run order is the one anyone recomputing
    // it from `runs.csv` would use.
    let mean = errors.iter().sum::<f64>() / n as f64;
    let std = if n < 2 {
        0.0
    } else {
        (errors.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n - 1) as f64).sqrt()
    };
    Some(ErrorStats {
        runs: n,
        best: s[0],
        worst: s[n - 1],
        median,
        mean,
        std,
        solved: s.iter().filter(|e| **e == 0.0).count(),
    })
}

/// Pairs `(a, b)` where solver `b` has a strictly lower mean error than solver
/// `a` on **every** function: spec 07's CH-OPT-BENCH pass rule says such an
/// `a` should not be shipped. `means[f][s]` is solver `s`'s mean on function
/// `f`. A tie on any function -- two solvers that both reach zero, say -- means
/// neither dominates the other.
pub fn dominated_pairs(means: &[Vec<f64>]) -> Vec<(usize, usize)> {
    let Some(width) = means.first().map(Vec::len) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for a in 0..width {
        for b in 0..width {
            if a != b && means.iter().all(|row| row[b] < row[a]) {
                out.push((a, b));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record() -> RunRecord {
        RunRecord {
            solver: "LSHADE".into(),
            function: 30,
            dim: 50,
            run: 29,
            seed: 29,
            max_fes: 500_000,
            evals_used: 500_017,
            final_error: 6.118218080646557e2,
            checkpoints: [
                1e10,
                3.3e9,
                1.0e9,
                5.5e8,
                1.2e7,
                9.9e5,
                1e5,
                5e4,
                2.5e4,
                1e4,
                5e3,
                1e3,
                7e2,
                6.118218080646557e2,
            ],
            out_of_bounds: 0,
            non_finite: 0,
            population: 900,
            iterations: 1234,
            wall_ms: 98765,
        }
    }

    #[test]
    fn a_row_reads_back_to_the_same_bits() {
        let r = record();
        let line = to_csv(&r);
        assert_eq!(line.split(',').count(), CSV_HEADER.split(',').count());
        let back = from_csv(&line).unwrap();
        assert_eq!(back.final_error.to_bits(), r.final_error.to_bits());
        for (a, b) in back.checkpoints.iter().zip(&r.checkpoints) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
        assert_eq!(
            (back.solver.as_str(), back.function, back.dim, back.run),
            ("LSHADE", 30, 50, 29)
        );
        assert_eq!(
            (back.evals_used, back.population, back.iterations),
            (500_017, 900, 1234)
        );
    }

    #[test]
    fn a_row_cut_short_is_refused() {
        let line = to_csv(&record());
        let cut = &line[..line.len() / 2];
        assert!(from_csv(cut).is_err());
        assert!(from_csv("").is_err());
    }

    #[test]
    fn a_row_the_runner_wrote_reads() {
        // Copied from a real `runs.csv`.
        let line = "Jaya,1,10,0,0,100000,100000,1.782748281202426e6,2.0281481910361586e9,4.203746072007089e8,4.203746072007089e8,1.5929845742355806e8,6.223109950265368e7,2.4095040436649103e7,2.0419702976103615e7,1.2619603404355982e7,5.149678510388374e6,3.302914953180149e6,3.2381111853205184e6,2.4200601899683573e6,2.4200601899683573e6,1.782748281202426e6,0,0,50,2100,240";
        let r = from_csv(line).unwrap();
        assert_eq!(
            (r.solver.as_str(), r.function, r.dim, r.run),
            ("Jaya", 1, 10, 0)
        );
        assert_eq!(r.final_error, r.checkpoints[13]);
        assert_eq!(r.max_fes, 100_000);
        assert!(r.evals_used >= r.max_fes);
    }

    #[test]
    fn statistics_match_hand_computed_values() {
        let s = error_stats(&[4.0, 0.0, 2.0, 6.0]).unwrap();
        assert_eq!(
            (s.best, s.worst, s.median, s.mean, s.solved),
            (0.0, 6.0, 3.0, 3.0, 1)
        );
        // Sample variance: (9 + 1 + 1 + 9) / 3.
        assert!((s.std - (20.0f64 / 3.0).sqrt()).abs() < 1e-15);
        let odd = error_stats(&[5.0, 1.0, 3.0]).unwrap();
        assert_eq!(odd.median, 3.0);
        assert_eq!(error_stats(&[7.0]).unwrap().std, 0.0);
    }

    #[test]
    fn no_statistics_for_nothing_or_for_infinity() {
        assert!(error_stats(&[]).is_none());
        assert!(error_stats(&[1.0, f64::INFINITY]).is_none());
        assert!(error_stats(&[1.0, f64::NAN]).is_none());
    }

    #[test]
    fn dominance_needs_every_function_and_a_tie_breaks_it() {
        // means[function][solver]. Solver 1 beats 0 on every function;
        // solver 2 beats 0 on F2 and F3 but ties it on F1.
        let means = vec![
            vec![5.0, 0.0, 5.0],
            vec![1.0, 0.0, 0.5],
            vec![2.0, 0.0, 1.0],
        ];
        let pairs = dominated_pairs(&means);
        assert!(pairs.contains(&(0, 1)), "{pairs:?}");
        assert!(pairs.contains(&(2, 1)), "{pairs:?}");
        assert!(
            !pairs.contains(&(0, 2)),
            "a tie on F1 means 2 does not dominate 0: {pairs:?}"
        );
        assert!(!pairs.contains(&(1, 0)) && !pairs.contains(&(1, 2)));
        assert!(dominated_pairs(&[]).is_empty());
    }
}

//! The CEC2017 port against the competition's own code (OPT-01, #1620).
//!
//! `tests/fixtures/cec2017_reference.txt` holds 1,131 values computed by the
//! official `cec17_test_func.cpp`: 29 functions x D10/D30/D50 x 13 points
//! (`scripts/cec2017_reference.c` says which). This test draws the same points
//! and checks the port against every one.
//!
//! It needs the official data, which is not in the repository:
//!
//! ```text
//! python3 scripts/fetch_cec2017_data.py
//! cargo test -p samyama-optimization --test cec2017_matches_reference
//! ```
//!
//! Without the data the test says so and passes, because CI does not download
//! it; with `SAMYAMA_CEC_REQUIRE=1` set, missing data is a failure instead.

use samyama_optimization::benchmarks::cec2017::{data_dir, Cec2017Data, Cec2017Function};
use std::collections::BTreeMap;

const FIXTURE: &str = include_str!("fixtures/cec2017_reference.txt");

/// Within this relative distance of the official value. Measured agreement is
/// reported by the test; this is only the bar it must clear.
const REL_TOL: f64 = 1e-12;

struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut r = self.0;
        r = (r ^ (r >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        r = (r ^ (r >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        r ^ (r >> 31)
    }
    fn uniform(&mut self) -> f64 {
        (self.next() >> 11) as f64 * (1.0 / 9_007_199_254_740_992.0)
    }
}

/// The points of `scripts/cec2017_reference.c`, in its order.
fn points(id: u32, dim: usize, optimum: &[f64]) -> Vec<Vec<f64>> {
    let near = [0.01, 0.1, 1.0, 10.0];
    let mut rng = SplitMix64(id as u64 * 1000 + dim as u64);
    (0..=12)
        .map(|k| {
            (0..dim)
                .map(|j| {
                    let u = rng.uniform();
                    match k {
                        0 => optimum[j],
                        1..=8 => -100.0 + 200.0 * u,
                        _ => optimum[j] + near[k - 9] * (2.0 * u - 1.0),
                    }
                })
                .collect()
        })
        .collect()
}

#[test]
fn every_function_agrees_with_the_official_code() {
    let mut expected: BTreeMap<(u32, usize), Vec<f64>> = BTreeMap::new();
    for line in FIXTURE.lines() {
        let f: Vec<&str> = line.split('\t').collect();
        let key = (f[0].parse().unwrap(), f[1].parse().unwrap());
        expected.entry(key).or_default().push(f[3].parse().unwrap());
    }
    assert_eq!(
        expected.len(),
        29 * 3,
        "the fixture covers 29 functions at 3 dimensions"
    );

    let dir = data_dir();
    if !dir.join("M_1_D10.txt").is_file() {
        let msg = format!(
            "no CEC2017 data in {}; run `python3 scripts/fetch_cec2017_data.py`",
            dir.display()
        );
        if std::env::var("SAMYAMA_CEC_REQUIRE").is_ok() {
            panic!("{msg}");
        }
        eprintln!("SKIPPED: {msg}");
        return;
    }

    let mut worst = (0.0f64, String::new());
    let mut exact = 0usize;
    let mut total = 0usize;
    let mut failures = Vec::new();
    for (&(id, dim), want) in &expected {
        let data = Cec2017Data::load(&dir, id, dim).unwrap_or_else(|e| panic!("{e}"));
        let f = Cec2017Function::new(data.clone());
        for (k, (x, &w)) in points(id, dim, data.optimum()).iter().zip(want).enumerate() {
            let got = f.evaluate(x);
            total += 1;
            if got == w {
                exact += 1;
                continue;
            }
            let rel = (got - w).abs() / w.abs().max(1.0);
            if rel > worst.0 {
                worst = (rel, format!("F{id} D{dim} point {k}: {got:e} vs {w:e}"));
            }
            if rel > REL_TOL || !got.is_finite() {
                failures.push(format!(
                    "F{id} D{dim} point {k}: port {got:.17e}, official {w:.17e}, rel {rel:e}"
                ));
            }
        }
    }
    eprintln!(
        "{exact} of {total} values bit-identical to the official code; largest relative \
         difference {:e}{}",
        worst.0,
        if worst.1.is_empty() {
            String::new()
        } else {
            format!(" ({})", worst.1)
        }
    );
    assert!(
        failures.is_empty(),
        "{} values differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn the_data_loads_for_every_function_at_every_h1_dimension() {
    let dir = data_dir();
    if !dir.join("M_1_D10.txt").is_file() {
        if std::env::var("SAMYAMA_CEC_REQUIRE").is_ok() {
            panic!("no CEC2017 data in {}", dir.display());
        }
        return;
    }
    for &id in &samyama_optimization::benchmarks::cec2017::FUNCTIONS {
        for &dim in &samyama_optimization::benchmarks::cec2017::H1_DIMENSIONS {
            Cec2017Data::load(&dir, id, dim).unwrap_or_else(|e| panic!("{e}"));
        }
    }
}

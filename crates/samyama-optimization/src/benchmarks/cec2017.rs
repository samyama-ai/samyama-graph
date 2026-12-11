//! The CEC2017 single-objective bound-constrained suite (OPT-01, #1620).
//!
//! A port of the competition's own reference implementation,
//! `cec17_test_func.cpp` (Noor Awad, last updated 2017-06-29), from the
//! organisers' repository
//! <https://github.com/P-N-Suganthan/CEC2017-BoundContrained>. Twenty-nine
//! functions: F1 and F3-F30, F2 having been withdrawn by the organisers.
//! Every function is minimised over `[-100, 100]^D`, and `Fi` has its global
//! minimum `100 * i` at the first shift vector.
//!
//! **This follows the C code, not the definitions PDF, where the two differ.**
//! Results are only comparable with published CEC2017 numbers if the function
//! is the one the published numbers were computed on, and the published numbers
//! were computed on the C code. Three differences are known, and each is kept:
//!
//! - **F6 is not rotated.** `schaffer_F7_func` computes from the global `y`,
//!   which `sr_func` leaves holding the shifted but *unrotated* point; the
//!   rotated point in `z` is overwritten unread.
//! - **F8 is F5's Rastrigin.** `step_rastrigin_func` rounds `y` and then calls
//!   `sr_func`, which overwrites `y` with the shifted point before anything
//!   reads it, so the rounding never takes effect.
//! - **The Schaffer F7 component of F14 and F20 reads the wrong part of the
//!   vector.** Inside a hybrid function it again reads the global `y` -- the
//!   permuted vector, from index 0 -- not the slice of it the component was
//!   given.
//!
//! The C code passes state between functions through two global buffers, `y`
//! and `z`, and the three quirks above are what that sharing does. The port
//! keeps the two buffers in [`Scratch`] and writes them exactly where the C
//! code does, so the quirks are reproduced rather than re-derived.
//!
//! Agreement with the C code is checked value by value in
//! `tests/cec2017_matches_reference.rs`, against values the official code
//! computed (see `scripts/cec2017_reference.c`).
//!
//! The data files -- shift vectors, rotation matrices and shuffles -- are
//! read from `data/cec/cec2017/` (or `$SAMYAMA_CEC_DATA/cec2017/`), under the
//! names the official package uses. They are not in the repository: the
//! official repository states no licence. `scripts/fetch_cec2017_data.py`
//! downloads them and checks every file against a recorded SHA-256.

use super::cec_data::data_root;
use crate::common::Problem;
use ndarray::Array1;
use std::f64::consts::{E, PI};
use std::path::{Path, PathBuf};

/// The function numbers: 1 and 3 to 30.
pub const FUNCTIONS: [u32; 29] = [
    1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27,
    28, 29, 30,
];

/// The dimensions the official package ships data for.
pub const DATA_DIMENSIONS: [usize; 6] = [2, 10, 20, 30, 50, 100];

/// The dimensions OPT-01's H1 target names.
pub const H1_DIMENSIONS: [usize; 3] = [10, 30, 50];

/// Every coordinate is searched in `[-BOUND, BOUND]`.
pub const BOUND: f64 = 100.0;

/// An error below this is reported as zero, as the competition rules require.
pub const ERROR_FLOOR: f64 = 1e-8;

/// The C code's stand-in for an infinite weight in `cf_cal`.
const INF: f64 = 1.0e99;

/// Components in a composition function's data: the C code always reads ten.
const CF_DATA: usize = 10;

/// The shift vectors, rotation matrices and shuffle a function is defined by.
#[derive(Clone, Debug)]
pub struct Cec2017Data {
    id: u32,
    dim: usize,
    /// Row-major rotation matrices, one after another.
    m: Vec<f64>,
    /// Shift vectors, one per component, `dim` values each.
    os: Vec<f64>,
    /// One-based permutations of `0..dim`, one per hybrid component.
    ss: Vec<usize>,
}

/// How many rotation matrices, shift vectors and shuffles function `id`
/// actually uses. The files can hold more than this; the C code reads ten of
/// each for every function from F20 on and ignores the rest.
fn components(id: u32) -> (usize, usize, usize) {
    match id {
        1..=19 => (1, 1, if id >= 11 { 1 } else { 0 }),
        20 => (1, 1, 1),
        21 | 22 => (3, 3, 0),
        23 | 24 => (4, 4, 0),
        25 | 26 => (5, 5, 0),
        27 | 28 => (6, 6, 0),
        29 | 30 => (3, 3, 3),
        _ => (0, 0, 0),
    }
}

impl Cec2017Data {
    /// Build from values already in memory, checking that there are enough of
    /// them and that every shuffle is a permutation.
    pub fn from_parts(
        id: u32,
        dim: usize,
        m: Vec<f64>,
        os: Vec<f64>,
        ss: Vec<usize>,
    ) -> Result<Self, String> {
        if !FUNCTIONS.contains(&id) {
            return Err(format!(
                "CEC2017 has no F{id}: the functions are 1 and 3 to 30"
            ));
        }
        if dim < 2 {
            return Err(format!(
                "F{id}: dimension {dim} is too small; the suite starts at 2"
            ));
        }
        let (n_m, n_os, n_ss) = components(id);
        if m.len() < n_m * dim * dim {
            return Err(format!(
                "F{id} D{dim}: {} rotation values, need {} ({n_m} matrices of {dim}x{dim})",
                m.len(),
                n_m * dim * dim
            ));
        }
        if os.len() < n_os * dim {
            return Err(format!(
                "F{id} D{dim}: {} shift values, need {} ({n_os} vectors of {dim})",
                os.len(),
                n_os * dim
            ));
        }
        if ss.len() < n_ss * dim {
            return Err(format!(
                "F{id} D{dim}: {} shuffle values, need {} ({n_ss} permutations of {dim})",
                ss.len(),
                n_ss * dim
            ));
        }
        // A shuffle that is not a permutation would index out of range, or
        // read one coordinate twice; the C code would do either silently.
        for c in 0..n_ss {
            let mut seen = vec![false; dim];
            for &v in &ss[c * dim..(c + 1) * dim] {
                if v == 0 || v > dim || std::mem::replace(&mut seen[v - 1], true) {
                    return Err(format!(
                        "F{id} D{dim}: shuffle {c} is not a permutation of 1..={dim} (saw {v})"
                    ));
                }
            }
        }
        Ok(Self { id, dim, m, os, ss })
    }

    /// Read function `id` at dimension `dim` from a directory holding the
    /// official `input_data` files.
    pub fn load(dir: &Path, id: u32, dim: usize) -> Result<Self, String> {
        let read = |name: String| -> Result<String, String> {
            let p = dir.join(&name);
            std::fs::read_to_string(&p).map_err(|e| format!("{}: {e}", p.display()))
        };
        let floats = |text: &str, what: &str| -> Result<Vec<f64>, String> {
            text.split_whitespace()
                .map(|t| t.parse::<f64>().map_err(|e| format!("{what}: `{t}`: {e}")))
                .collect()
        };

        let m_name = format!("M_{id}_D{dim}.txt");
        let m = floats(&read(m_name.clone())?, &m_name)?;

        // Shift: a simple or hybrid function below F20 takes the first `dim`
        // numbers of the file. From F20 on, the C code reads `dim` numbers
        // from each of ten lines and skips the rest of each line.
        let os_name = format!("shift_data_{id}.txt");
        let os_text = read(os_name.clone())?;
        let os = if id < 20 {
            floats(&os_text, &os_name)?.into_iter().take(dim).collect()
        } else {
            let mut v = Vec::with_capacity(CF_DATA * dim);
            for line in os_text
                .lines()
                .filter(|l| !l.trim().is_empty())
                .take(CF_DATA)
            {
                v.extend(floats(line, &os_name)?.into_iter().take(dim));
            }
            v
        };

        let ss = if (11..=20).contains(&id) || id == 29 || id == 30 {
            let name = format!("shuffle_data_{id}_D{dim}.txt");
            read(name.clone())?
                .split_whitespace()
                .map(|t| {
                    // Integers in the file, written by the organisers with %d;
                    // some packages store them as `1.0e+00`, so read either.
                    t.parse::<usize>()
                        .or_else(|_| t.parse::<f64>().map(|f| f as usize))
                        .map_err(|e| format!("{name}: `{t}`: {e}"))
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            Vec::new()
        };

        Self::from_parts(id, dim, m, os, ss)
    }

    pub fn id(&self) -> u32 {
        self.id
    }

    pub fn dim(&self) -> usize {
        self.dim
    }

    /// The global minimiser: the first shift vector.
    pub fn optimum(&self) -> &[f64] {
        &self.os[..self.dim]
    }
}

/// Where the CEC2017 data is read from: [`data_root`]`/cec2017`, or, when that
/// is the relative default and does not exist, the repository root's
/// `data/cec/cec2017` -- `cargo test` runs a crate's tests from the crate's
/// own directory, two levels below where the fetch script writes.
pub fn data_dir() -> PathBuf {
    let dir = data_root().join("cec2017");
    if dir.is_dir() || std::env::var_os("SAMYAMA_CEC_DATA").is_some() {
        return dir;
    }
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/cec/cec2017");
    if repo.is_dir() {
        repo
    } else {
        dir
    }
}

/// The two buffers the C code shares between functions as the globals `y`
/// and `z`. Kept with the same names and the same writes, because what is
/// left in `y` after one call is what the next call reads.
pub struct Scratch {
    y: Vec<f64>,
    z: Vec<f64>,
}

impl Scratch {
    pub fn new(dim: usize) -> Self {
        Self {
            y: vec![0.0; dim],
            z: vec![0.0; dim],
        }
    }
}

/// A base function: `(x, nx, Os, Mr, s_flag, r_flag, scratch) -> f`.
type Base = fn(&[f64], usize, &[f64], &[f64], bool, bool, &mut Scratch) -> f64;

/// `rotatefunc`: `out = Mr * x`, summing each row left to right from zero, as
/// the C code does. The order matters for agreement to the last bit; the
/// slices only remove the bounds checks from the inner loop.
fn rotate(x: &[f64], out: &mut [f64], nx: usize, mr: &[f64]) {
    let x = &x[..nx];
    for (o, row) in out[..nx].iter_mut().zip(mr[..nx * nx].chunks_exact(nx)) {
        let mut acc = 0.0;
        for (a, b) in x.iter().zip(row) {
            acc += a * b;
        }
        *o = acc;
    }
}

/// `sr_func`: shift, scale and rotate `x` into `z`. With rotation on, `y` is
/// left holding the shifted, scaled, unrotated point.
#[allow(clippy::too_many_arguments)]
fn sr(
    x: &[f64],
    s: &mut Scratch,
    nx: usize,
    os: &[f64],
    mr: &[f64],
    rate: f64,
    sf: bool,
    rf: bool,
) {
    let Scratch { y, z } = s;
    match (sf, rf) {
        (true, true) => {
            for i in 0..nx {
                y[i] = x[i] - os[i];
            }
            for v in y.iter_mut().take(nx) {
                *v *= rate;
            }
            rotate(y, z, nx, mr);
        }
        (true, false) => {
            for i in 0..nx {
                z[i] = x[i] - os[i];
            }
            for v in z.iter_mut().take(nx) {
                *v *= rate;
            }
        }
        (false, true) => {
            for i in 0..nx {
                y[i] = x[i] * rate;
            }
            rotate(y, z, nx, mr);
        }
        (false, false) => {
            for i in 0..nx {
                z[i] = x[i] * rate;
            }
        }
    }
}

fn ellips(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    sr(x, s, nx, os, mr, 1.0, sf, rf);
    let mut f = 0.0;
    for (i, &zi) in s.z[..nx].iter().enumerate() {
        f += 10f64.powf(6.0 * i as f64 / (nx as f64 - 1.0)) * zi * zi;
    }
    f
}

fn zakharov(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    sr(x, s, nx, os, mr, 1.0, sf, rf);
    let (mut sum1, mut sum2) = (0.0, 0.0);
    for (i, &xi) in s.z[..nx].iter().enumerate() {
        sum1 += xi.powf(2.0);
        sum2 += 0.5 * (i + 1) as f64 * xi;
    }
    sum1 + sum2.powf(2.0) + sum2.powf(4.0)
}

fn levy(x: &[f64], nx: usize, os: &[f64], mr: &[f64], sf: bool, rf: bool, s: &mut Scratch) -> f64 {
    sr(x, s, nx, os, mr, 1.0, sf, rf);
    let w: Vec<f64> = s.z[..nx].iter().map(|&zi| 1.0 + (zi - 1.0) / 4.0).collect();
    let term1 = (PI * w[0]).sin().powf(2.0);
    let term3 = (w[nx - 1] - 1.0).powf(2.0) * (1.0 + (2.0 * PI * w[nx - 1]).sin().powf(2.0));
    let mut sum = 0.0;
    for &wi in &w[..nx - 1] {
        sum += (wi - 1.0).powf(2.0) * (1.0 + 10.0 * (PI * wi + 1.0).sin().powf(2.0));
    }
    term1 + sum + term3
}

fn bent_cigar(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    sr(x, s, nx, os, mr, 1.0, sf, rf);
    let mut f = s.z[0] * s.z[0];
    for &zi in &s.z[1..nx] {
        f += 1e6 * zi * zi;
    }
    f
}

fn discus(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    sr(x, s, nx, os, mr, 1.0, sf, rf);
    let mut f = 1e6 * s.z[0] * s.z[0];
    for &zi in &s.z[1..nx] {
        f += zi * zi;
    }
    f
}

fn rosenbrock(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    sr(x, s, nx, os, mr, 2.048 / 100.0, sf, rf);
    let z = &mut s.z;
    let mut f = 0.0;
    z[0] += 1.0;
    for i in 0..nx - 1 {
        z[i + 1] += 1.0;
        let tmp1 = z[i] * z[i] - z[i + 1];
        let tmp2 = z[i] - 1.0;
        f += 100.0 * tmp1 * tmp1 + tmp2 * tmp2;
    }
    f
}

/// Schaffer's F7, reading `y` as the C code does (see the module note).
fn schaffer_f7(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    sr(x, s, nx, os, mr, 1.0, sf, rf);
    let Scratch { y, z } = s;
    let mut f = 0.0;
    for i in 0..nx - 1 {
        z[i] = (y[i] * y[i] + y[i + 1] * y[i + 1]).powf(0.5);
        let tmp = (50.0 * z[i].powf(0.2)).sin();
        f += z[i].powf(0.5) + z[i].powf(0.5) * tmp * tmp;
    }
    f * f / (nx as f64 - 1.0) / (nx as f64 - 1.0)
}

fn ackley(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    sr(x, s, nx, os, mr, 1.0, sf, rf);
    let (mut sum1, mut sum2) = (0.0, 0.0);
    for &zi in &s.z[..nx] {
        sum1 += zi * zi;
        sum2 += (2.0 * PI * zi).cos();
    }
    sum1 = -0.2 * (sum1 / nx as f64).sqrt();
    sum2 /= nx as f64;
    E - 20.0 * sum1.exp() - sum2.exp() + 20.0
}

/// `a^j` and `2 * PI * b^j` for Weierstrass, with `a = 0.5`, `b = 3`, `j = 0..=20`,
/// and the constant the C code subtracts. Each is computed by the C code's own
/// expression, once instead of on every call, so the values are bit-for-bit
/// the ones it uses; the reference test checks that they are.
struct WeierstrassTerms {
    a_j: [f64; 21],
    c_j: [f64; 21],
    sum2: f64,
}

fn weierstrass_terms() -> &'static WeierstrassTerms {
    static TERMS: std::sync::OnceLock<WeierstrassTerms> = std::sync::OnceLock::new();
    TERMS.get_or_init(|| {
        let (a, b) = (0.5f64, 3.0f64);
        let mut t = WeierstrassTerms {
            a_j: [0.0; 21],
            c_j: [0.0; 21],
            sum2: 0.0,
        };
        for j in 0..=20 {
            let jf = j as f64;
            t.a_j[j] = a.powf(jf);
            t.c_j[j] = 2.0 * PI * b.powf(jf);
            t.sum2 += a.powf(jf) * (2.0 * PI * b.powf(jf) * 0.5).cos();
        }
        t
    })
}

fn weierstrass(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    sr(x, s, nx, os, mr, 0.5 / 100.0, sf, rf);
    let t = weierstrass_terms();
    let mut f = 0.0;
    for &zi in &s.z[..nx] {
        let mut sum = 0.0;
        for j in 0..=20 {
            sum += t.a_j[j] * (t.c_j[j] * (zi + 0.5)).cos();
        }
        f += sum;
    }
    f - nx as f64 * t.sum2
}

fn griewank(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    sr(x, s, nx, os, mr, 600.0 / 100.0, sf, rf);
    let (mut sum, mut p) = (0.0, 1.0);
    for (i, &zi) in s.z[..nx].iter().enumerate() {
        sum += zi * zi;
        p *= (zi / (1.0 + i as f64).sqrt()).cos();
    }
    1.0 + sum / 4000.0 - p
}

fn rastrigin(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    sr(x, s, nx, os, mr, 5.12 / 100.0, sf, rf);
    let mut f = 0.0;
    for &zi in &s.z[..nx] {
        f += zi * zi - 10.0 * (2.0 * PI * zi).cos() + 10.0;
    }
    f
}

fn schwefel(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    sr(x, s, nx, os, mr, 1000.0 / 100.0, sf, rf);
    let n = nx as f64;
    let mut f = 0.0;
    for zi in s.z[..nx].iter_mut() {
        *zi += 4.209687462275036e+002;
        let v = *zi;
        if v > 500.0 {
            f -= (500.0 - v % 500.0) * (500.0 - v % 500.0).powf(0.5).sin();
            let tmp = (v - 500.0) / 100.0;
            f += tmp * tmp / n;
        } else if v < -500.0 {
            f -= (-500.0 + v.abs() % 500.0) * (500.0 - v.abs() % 500.0).powf(0.5).sin();
            let tmp = (v + 500.0) / 100.0;
            f += tmp * tmp / n;
        } else {
            f -= v * v.abs().powf(0.5).sin();
        }
    }
    f + 4.189828872724338e+002 * n
}

fn katsuura(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    let mut f = 1.0;
    let tmp3 = (nx as f64).powf(1.2);
    sr(x, s, nx, os, mr, 5.0 / 100.0, sf, rf);
    for (i, &zi) in s.z[..nx].iter().enumerate() {
        let mut temp = 0.0;
        for j in 1..=32 {
            // `pow(2.0, j)`: a power of two, exact, so the shift is the same value.
            let tmp1 = (1u64 << j) as f64;
            let tmp2 = tmp1 * zi;
            temp += (tmp2 - (tmp2 + 0.5).floor()).abs() / tmp1;
        }
        f *= (1.0 + (i + 1) as f64 * temp).powf(10.0 / tmp3);
    }
    let tmp1 = 10.0 / nx as f64 / nx as f64;
    f * tmp1 - tmp1
}

/// Lunacek bi-Rastrigin, which does its own shifting and reads the sign of the
/// shift vector it is given.
fn bi_rastrigin(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    let (mu0, d) = (2.5f64, 1.0f64);
    let n = nx as f64;
    let sv = 1.0 - 1.0 / (2.0 * (n + 20.0).powf(0.5) - 8.2);
    let mu1 = -((mu0 * mu0 - d) / sv).powf(0.5);
    let Scratch { y, z } = s;

    if sf {
        for i in 0..nx {
            y[i] = x[i] - os[i];
        }
    } else {
        y[..nx].copy_from_slice(&x[..nx]);
    }
    for v in y.iter_mut().take(nx) {
        *v *= 10.0 / 100.0;
    }
    let mut tmpx = vec![0.0; nx];
    for i in 0..nx {
        tmpx[i] = 2.0 * y[i];
        if os[i] < 0.0 {
            tmpx[i] *= -1.0;
        }
    }
    z[..nx].copy_from_slice(&tmpx);
    for t in tmpx.iter_mut() {
        *t += mu0;
    }
    let (mut tmp1, mut tmp2) = (0.0, 0.0);
    for &t in &tmpx {
        let a = t - mu0;
        tmp1 += a * a;
        let b = t - mu1;
        tmp2 += b * b;
    }
    tmp2 *= sv;
    tmp2 += d * n;

    let mut tmp = 0.0;
    if rf {
        rotate(z, y, nx, mr);
        for &yi in &y[..nx] {
            tmp += (2.0 * PI * yi).cos();
        }
    } else {
        for &zi in &z[..nx] {
            tmp += (2.0 * PI * zi).cos();
        }
    }
    let f = if tmp1 < tmp2 { tmp1 } else { tmp2 };
    f + 10.0 * (n - tmp)
}

fn grie_rosen(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    sr(x, s, nx, os, mr, 5.0 / 100.0, sf, rf);
    let z = &mut s.z;
    let mut f = 0.0;
    z[0] += 1.0;
    for i in 0..nx - 1 {
        z[i + 1] += 1.0;
        let tmp1 = z[i] * z[i] - z[i + 1];
        let tmp2 = z[i] - 1.0;
        let temp = 100.0 * tmp1 * tmp1 + tmp2 * tmp2;
        f += (temp * temp) / 4000.0 - temp.cos() + 1.0;
    }
    let tmp1 = z[nx - 1] * z[nx - 1] - z[0];
    let tmp2 = z[nx - 1] - 1.0;
    let temp = 100.0 * tmp1 * tmp1 + tmp2 * tmp2;
    f + (temp * temp) / 4000.0 - temp.cos() + 1.0
}

fn escaffer6(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    sr(x, s, nx, os, mr, 1.0, sf, rf);
    let z = &s.z;
    let term = |a: f64, b: f64| {
        let t1 = (a * a + b * b).sqrt().sin();
        let t1 = t1 * t1;
        let t2 = 1.0 + 0.001 * (a * a + b * b);
        0.5 + (t1 - 0.5) / (t2 * t2)
    };
    let mut f = 0.0;
    for i in 0..nx - 1 {
        f += term(z[i], z[i + 1]);
    }
    f + term(z[nx - 1], z[0])
}

fn happycat(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    sf: bool,
    rf: bool,
    s: &mut Scratch,
) -> f64 {
    let alpha = 1.0 / 8.0;
    sr(x, s, nx, os, mr, 5.0 / 100.0, sf, rf);
    let (mut r2, mut sum_z) = (0.0, 0.0);
    for zi in s.z[..nx].iter_mut() {
        *zi -= 1.0;
        r2 += *zi * *zi;
        sum_z += *zi;
    }
    let n = nx as f64;
    (r2 - n).abs().powf(2.0 * alpha) + (0.5 * r2 + sum_z) / n + 0.5
}

fn hgbat(x: &[f64], nx: usize, os: &[f64], mr: &[f64], sf: bool, rf: bool, s: &mut Scratch) -> f64 {
    let alpha = 1.0 / 4.0;
    sr(x, s, nx, os, mr, 5.0 / 100.0, sf, rf);
    let (mut r2, mut sum_z) = (0.0, 0.0);
    for zi in s.z[..nx].iter_mut() {
        *zi -= 1.0;
        r2 += *zi * *zi;
        sum_z += *zi;
    }
    let n = nx as f64;
    (r2.powf(2.0) - sum_z.powf(2.0)).abs().powf(2.0 * alpha) + (0.5 * r2 + sum_z) / n + 0.5
}

/// A hybrid function: the shifted, rotated point is permuted by the shuffle,
/// cut into groups of the given proportions, and each group fed to one base
/// function, unshifted and unrotated.
#[allow(clippy::too_many_arguments)]
fn hybrid(
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    ss: &[usize],
    sf: bool,
    rf: bool,
    gp: &[f64],
    funcs: &[Base],
    s: &mut Scratch,
) -> f64 {
    let cf = gp.len();
    let mut g_nx = vec![0usize; cf];
    let mut tmp = 0;
    for i in 0..cf - 1 {
        // `ceil(Gp[i] * nx)` in floating point, as the C code computes it. At
        // D = 10, 30 and 50 every product is exact, so this is the plain
        // proportion; it is computed the same way so that no dimension can
        // differ.
        g_nx[i] = (gp[i] * nx as f64).ceil() as usize;
        tmp += g_nx[i];
    }
    g_nx[cf - 1] = nx - tmp;
    let mut g = vec![0usize; cf];
    for i in 1..cf {
        g[i] = g[i - 1] + g_nx[i - 1];
    }

    sr(x, s, nx, os, mr, 1.0, sf, rf);
    for (yi, &si) in s.y[..nx].iter_mut().zip(&ss[..nx]) {
        *yi = s.z[si - 1];
    }
    let mut f = 0.0;
    for i in 0..cf {
        // The C code passes a pointer into `y`; a copy is equivalent, because
        // no base function writes the part of `y` a later group reads.
        let part = s.y[g[i]..g[i] + g_nx[i]].to_vec();
        f += funcs[i](&part, g_nx[i], os, mr, false, false, s);
    }
    f
}

/// `cf_cal`: weight each component's value by its distance from that
/// component's optimum.
fn cf_cal(x: &[f64], nx: usize, os: &[f64], delta: &[f64], bias: &[f64], fit: &mut [f64]) -> f64 {
    let cf = fit.len();
    let mut w = vec![0.0; cf];
    let mut w_max = 0.0;
    for i in 0..cf {
        fit[i] += bias[i];
        let mut wi = 0.0;
        for j in 0..nx {
            wi += (x[j] - os[i * nx + j]).powf(2.0);
        }
        wi = if wi != 0.0 {
            (1.0 / wi).powf(0.5) * (-wi / 2.0 / nx as f64 / delta[i].powf(2.0)).exp()
        } else {
            INF
        };
        if wi > w_max {
            w_max = wi;
        }
        w[i] = wi;
    }
    let mut w_sum: f64 = w.iter().fold(0.0, |a, &b| a + b);
    if w_max == 0.0 {
        w.iter_mut().for_each(|v| *v = 1.0);
        w_sum = cf as f64;
    }
    let mut f = 0.0;
    for i in 0..cf {
        f += w[i] / w_sum * fit[i];
    }
    f
}

/// One component of a composition function: a base function and the scaling
/// `mul * f / div` the C code applies to it.
struct Component {
    f: Base,
    mul: f64,
    div: f64,
}

const fn c(f: Base, mul: f64, div: f64) -> Component {
    Component { f, mul, div }
}

const ONE: (f64, f64) = (1.0, 1.0);

fn composition(
    x: &[f64],
    d: &Cec2017Data,
    delta: &[f64],
    bias: &[f64],
    comps: &[Component],
    s: &mut Scratch,
) -> f64 {
    let nx = d.dim;
    let mut fit = vec![0.0; comps.len()];
    for (i, comp) in comps.iter().enumerate() {
        let v = (comp.f)(x, nx, &d.os[i * nx..], &d.m[i * nx * nx..], true, true, s);
        // `fit = 10000 * fit / 1e10`, in that order; a component with no
        // scaling is left exactly as computed.
        fit[i] = if (comp.mul, comp.div) == ONE {
            v
        } else {
            comp.mul * v / comp.div
        };
    }
    cf_cal(x, nx, &d.os, delta, bias, &mut fit)
}

/// The hybrid function behind F11-F20, by its position 1-10.
fn hybrid_by_index(
    k: u32,
    x: &[f64],
    nx: usize,
    os: &[f64],
    mr: &[f64],
    ss: &[usize],
    s: &mut Scratch,
) -> f64 {
    let (gp, funcs): (&[f64], &[Base]) = match k {
        1 => (&[0.2, 0.4, 0.4], &[zakharov, rosenbrock, rastrigin]),
        2 => (&[0.3, 0.3, 0.4], &[ellips, schwefel, bent_cigar]),
        3 => (&[0.3, 0.3, 0.4], &[bent_cigar, rosenbrock, bi_rastrigin]),
        4 => (
            &[0.2, 0.2, 0.2, 0.4],
            &[ellips, ackley, schaffer_f7, rastrigin],
        ),
        5 => (
            &[0.2, 0.2, 0.3, 0.3],
            &[bent_cigar, hgbat, rastrigin, rosenbrock],
        ),
        6 => (
            &[0.2, 0.2, 0.3, 0.3],
            &[escaffer6, hgbat, rosenbrock, schwefel],
        ),
        7 => (
            &[0.1, 0.2, 0.2, 0.2, 0.3],
            &[katsuura, ackley, grie_rosen, schwefel, rastrigin],
        ),
        8 => (
            &[0.2, 0.2, 0.2, 0.2, 0.2],
            &[ellips, ackley, rastrigin, hgbat, discus],
        ),
        9 => (
            &[0.2, 0.2, 0.2, 0.2, 0.2],
            &[bent_cigar, rastrigin, grie_rosen, weierstrass, escaffer6],
        ),
        10 => (
            &[0.1, 0.1, 0.2, 0.2, 0.2, 0.2],
            &[hgbat, katsuura, ackley, rastrigin, schwefel, schaffer_f7],
        ),
        _ => unreachable!("there are ten hybrid functions"),
    };
    hybrid(x, nx, os, mr, ss, true, true, gp, funcs, s)
}

/// F29 and F30: compositions of three hybrid functions, each with its own
/// shift, rotation and shuffle.
fn composition_of_hybrids(x: &[f64], d: &Cec2017Data, hybrids: [u32; 3], s: &mut Scratch) -> f64 {
    let nx = d.dim;
    let mut fit = [0.0; 3];
    for (i, &h) in hybrids.iter().enumerate() {
        fit[i] = hybrid_by_index(
            h,
            x,
            nx,
            &d.os[i * nx..],
            &d.m[i * nx * nx..],
            &d.ss[i * nx..],
            s,
        );
    }
    cf_cal(
        x,
        nx,
        &d.os,
        &[10.0, 30.0, 50.0],
        &[0.0, 100.0, 200.0],
        &mut fit,
    )
}

/// Evaluate function `d.id` at `x`, including its `100 * id` offset, with the
/// caller's scratch buffers.
pub fn evaluate_with(d: &Cec2017Data, x: &[f64], s: &mut Scratch) -> f64 {
    let nx = d.dim;
    assert_eq!(
        x.len(),
        nx,
        "F{} D{nx} evaluated at a point of length {}",
        d.id,
        x.len()
    );
    let (os, mr, ss) = (&d.os[..], &d.m[..], &d.ss[..]);
    let f = match d.id {
        1 => bent_cigar(x, nx, os, mr, true, true, s),
        3 => zakharov(x, nx, os, mr, true, true, s),
        4 => rosenbrock(x, nx, os, mr, true, true, s),
        5 => rastrigin(x, nx, os, mr, true, true, s),
        6 => schaffer_f7(x, nx, os, mr, true, true, s),
        7 => bi_rastrigin(x, nx, os, mr, true, true, s),
        // `step_rastrigin_func`: its rounding is overwritten before it is read
        // (see the module note), which leaves Rastrigin.
        8 => rastrigin(x, nx, os, mr, true, true, s),
        9 => levy(x, nx, os, mr, true, true, s),
        10 => schwefel(x, nx, os, mr, true, true, s),
        11..=20 => hybrid_by_index(d.id - 10, x, nx, os, mr, ss, s),
        21 => composition(
            x,
            d,
            &[10.0, 20.0, 30.0],
            &[0.0, 100.0, 200.0],
            &[
                c(rosenbrock, ONE.0, ONE.1),
                c(ellips, 10000.0, 1e10),
                c(rastrigin, ONE.0, ONE.1),
            ],
            s,
        ),
        22 => composition(
            x,
            d,
            &[10.0, 20.0, 30.0],
            &[0.0, 100.0, 200.0],
            &[
                c(rastrigin, ONE.0, ONE.1),
                c(griewank, 1000.0, 100.0),
                c(schwefel, ONE.0, ONE.1),
            ],
            s,
        ),
        23 => composition(
            x,
            d,
            &[10.0, 20.0, 30.0, 40.0],
            &[0.0, 100.0, 200.0, 300.0],
            &[
                c(rosenbrock, ONE.0, ONE.1),
                c(ackley, 1000.0, 100.0),
                c(schwefel, ONE.0, ONE.1),
                c(rastrigin, ONE.0, ONE.1),
            ],
            s,
        ),
        24 => composition(
            x,
            d,
            &[10.0, 20.0, 30.0, 40.0],
            &[0.0, 100.0, 200.0, 300.0],
            &[
                c(ackley, 1000.0, 100.0),
                c(ellips, 10000.0, 1e10),
                c(griewank, 1000.0, 100.0),
                c(rastrigin, ONE.0, ONE.1),
            ],
            s,
        ),
        25 => composition(
            x,
            d,
            &[10.0, 20.0, 30.0, 40.0, 50.0],
            &[0.0, 100.0, 200.0, 300.0, 400.0],
            &[
                c(rastrigin, 10000.0, 1e3),
                c(happycat, 1000.0, 1e3),
                c(ackley, 1000.0, 100.0),
                c(discus, 10000.0, 1e10),
                c(rosenbrock, ONE.0, ONE.1),
            ],
            s,
        ),
        26 => composition(
            x,
            d,
            &[10.0, 20.0, 20.0, 30.0, 40.0],
            &[0.0, 100.0, 200.0, 300.0, 400.0],
            &[
                c(escaffer6, 10000.0, 2e7),
                c(schwefel, ONE.0, ONE.1),
                c(griewank, 1000.0, 100.0),
                c(rosenbrock, ONE.0, ONE.1),
                c(rastrigin, 10000.0, 1e3),
            ],
            s,
        ),
        27 => composition(
            x,
            d,
            &[10.0, 20.0, 30.0, 40.0, 50.0, 60.0],
            &[0.0, 100.0, 200.0, 300.0, 400.0, 500.0],
            &[
                c(hgbat, 10000.0, 1000.0),
                c(rastrigin, 10000.0, 1e3),
                c(schwefel, 10000.0, 4e3),
                c(bent_cigar, 10000.0, 1e30),
                c(ellips, 10000.0, 1e10),
                c(escaffer6, 10000.0, 2e7),
            ],
            s,
        ),
        28 => composition(
            x,
            d,
            &[10.0, 20.0, 30.0, 40.0, 50.0, 60.0],
            &[0.0, 100.0, 200.0, 300.0, 400.0, 500.0],
            &[
                c(ackley, 1000.0, 100.0),
                c(griewank, 1000.0, 100.0),
                c(discus, 10000.0, 1e10),
                c(rosenbrock, ONE.0, ONE.1),
                c(happycat, 1000.0, 1e3),
                c(escaffer6, 10000.0, 2e7),
            ],
            s,
        ),
        29 => composition_of_hybrids(x, d, [5, 6, 7], s),
        30 => composition_of_hybrids(x, d, [5, 8, 9], s),
        other => unreachable!("F{other} was refused when the data was built"),
    };
    f + 100.0 * d.id as f64
}

/// One CEC2017 function at one dimension, as an optimisation problem over
/// `[-100, 100]^D`.
pub struct Cec2017Function {
    data: Cec2017Data,
}

impl Cec2017Function {
    pub fn new(data: Cec2017Data) -> Self {
        Self { data }
    }

    /// Load function `id` at dimension `dim` from [`data_dir`].
    pub fn load(id: u32, dim: usize) -> Result<Self, String> {
        Cec2017Data::load(&data_dir(), id, dim).map(Self::new)
    }

    pub fn id(&self) -> u32 {
        self.data.id
    }

    pub fn data(&self) -> &Cec2017Data {
        &self.data
    }

    /// The value at the global minimum: `100 * id`.
    pub fn optimum_value(&self) -> f64 {
        100.0 * self.data.id as f64
    }

    pub fn evaluate(&self, x: &[f64]) -> f64 {
        evaluate_with(&self.data, x, &mut Scratch::new(self.data.dim))
    }

    /// The error the competition reports: distance above the optimum value,
    /// with anything below [`ERROR_FLOOR`] counted as zero.
    pub fn error(&self, value: f64) -> f64 {
        let e = value - self.optimum_value();
        if e < ERROR_FLOOR {
            0.0
        } else {
            e
        }
    }
}

impl Problem for Cec2017Function {
    fn objective(&self, variables: &Array1<f64>) -> f64 {
        match variables.as_slice() {
            Some(x) => self.evaluate(x),
            None => self.evaluate(&variables.to_vec()),
        }
    }

    fn dim(&self) -> usize {
        self.data.dim
    }

    fn bounds(&self) -> (Array1<f64>, Array1<f64>) {
        (
            Array1::from_elem(self.data.dim, -BOUND),
            Array1::from_elem(self.data.dim, BOUND),
        )
    }
}

#[cfg(test)]
mod tests {
    //! Data-free checks: synthetic data with an identity rotation, so each
    //! function's value can be worked out by hand. Agreement with the official
    //! code on the real data is `tests/cec2017_matches_reference.rs`.
    use super::*;

    fn identity(n: usize, copies: usize) -> Vec<f64> {
        let mut m = vec![0.0; copies * n * n];
        for c in 0..copies {
            for i in 0..n {
                m[c * n * n + i * n + i] = 1.0;
            }
        }
        m
    }

    fn synthetic(id: u32, n: usize, shift: f64) -> Cec2017Data {
        let ss: Vec<usize> = (0..CF_DATA).flat_map(|_| 1..=n).collect();
        // Composition components need distinct optima, or every weight is
        // the same and the composition cannot tell its components apart.
        let os: Vec<f64> = (0..CF_DATA)
            .flat_map(|c| vec![shift + 10.0 * c as f64; n])
            .collect();
        Cec2017Data::from_parts(id, n, identity(n, CF_DATA), os, ss).unwrap()
    }

    #[test]
    fn every_function_takes_its_optimum_value_at_the_first_shift_vector() {
        for &id in &FUNCTIONS {
            for &n in &[10usize, 30, 50] {
                let d = synthetic(id, n, 7.5);
                let f = Cec2017Function::new(d.clone());
                let at = f.evaluate(d.optimum());
                // F9 is the exception: the C code's Levy maps `z = 0` to
                // `w = 0.75`, and Levy's minimum is at `w = 1`, so F9 is above
                // 900 at its own shift vector. Checked against the official
                // values in the reference test, not assumed away here.
                if id != 9 {
                    assert!(
                        (at - 100.0 * id as f64).abs() < 1e-9,
                        "F{id} D{n}: {at} at the optimum, expected {}",
                        100 * id
                    );
                }
                assert!(at.is_finite(), "F{id} D{n}: {at}");
                assert!(
                    at >= 100.0 * id as f64 - 1e-9,
                    "F{id} D{n}: {at} below the optimum"
                );
            }
        }
    }

    #[test]
    fn a_point_away_from_the_optimum_scores_worse() {
        for &id in &FUNCTIONS {
            let d = synthetic(id, 10, 7.5);
            let f = Cec2017Function::new(d.clone());
            let at = f.evaluate(d.optimum());
            let away: Vec<f64> = d.optimum().iter().map(|v| v + 3.0).collect();
            assert!(
                f.evaluate(&away) > at,
                "F{id}: moving off the optimum did not cost anything"
            );
        }
    }

    #[test]
    fn hybrid_groups_cover_every_coordinate_once() {
        // hf07 at D10 is 1 / 2 / 2 / 2 / 3: the last group takes what the
        // rounded-up others leave, so the sizes must still sum to D.
        for &n in &[10usize, 30, 50] {
            for gp in [
                &[0.1, 0.2, 0.2, 0.2, 0.3][..],
                &[0.1, 0.1, 0.2, 0.2, 0.2, 0.2],
                &[0.2, 0.4, 0.4],
            ] {
                let head: usize = gp[..gp.len() - 1]
                    .iter()
                    .map(|g| (g * n as f64).ceil() as usize)
                    .sum();
                assert!(
                    head < n,
                    "D{n} {gp:?}: the first groups take all {head} coordinates"
                );
            }
        }
    }

    #[test]
    fn f6_ignores_its_rotation_as_the_c_code_does() {
        let n = 10;
        let mut d = synthetic(6, n, 0.0);
        let x: Vec<f64> = (0..n).map(|i| i as f64 - 4.5).collect();
        let before = Cec2017Function::new(d.clone()).evaluate(&x);
        // A rotation by 0.7 rad in the plane of the first two coordinates.
        // (A permutation would not do: Rastrigin, the control below, is
        // symmetric in its coordinates and would not notice one.)
        let mut m = identity(n, 1);
        let (sn, cs) = 0.7f64.sin_cos();
        m[0] = cs;
        m[1] = -sn;
        m[n] = sn;
        m[n + 1] = cs;
        d.m[..n * n].copy_from_slice(&m);
        assert_eq!(Cec2017Function::new(d.clone()).evaluate(&x), before);

        let mut d5 = synthetic(5, n, 0.0);
        let r5 = Cec2017Function::new(d5.clone()).evaluate(&x);
        d5.m[..n * n].copy_from_slice(&m);
        assert_ne!(
            Cec2017Function::new(d5).evaluate(&x),
            r5,
            "the rotation is a no-op, so the F6 check above proves nothing"
        );
    }

    #[test]
    fn f8_is_f5_shifted_by_three_hundred() {
        let x: Vec<f64> = (0..10).map(|i| 0.37 * i as f64 - 1.1).collect();
        let f5 = Cec2017Function::new(synthetic(5, 10, 2.0)).evaluate(&x);
        let f8 = Cec2017Function::new(synthetic(8, 10, 2.0)).evaluate(&x);
        assert!((f8 - f5 - 300.0).abs() < 1e-9, "F8 {f8} vs F5 {f5}");
    }

    #[test]
    fn refuses_f2_and_bad_shuffles() {
        assert!(Cec2017Data::from_parts(2, 10, identity(10, 1), vec![0.0; 10], vec![]).is_err());
        let mut ss: Vec<usize> = (1..=10).collect();
        ss[3] = 1;
        let e = Cec2017Data::from_parts(11, 10, identity(10, 1), vec![0.0; 10], ss).unwrap_err();
        assert!(e.contains("not a permutation"), "{e}");
    }

    #[test]
    fn errors_below_the_floor_are_zero() {
        let f = Cec2017Function::new(synthetic(1, 10, 0.0));
        assert_eq!(f.error(100.0 + 5e-9), 0.0);
        assert!((f.error(100.5) - 0.5).abs() < 1e-12);
    }
}

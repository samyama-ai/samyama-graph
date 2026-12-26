//! HW-12 (#1688): the vectorized column kernels against their scalar
//! reference, on the same data, in the same process.
//!
//! ```text
//! cargo bench --bench simd_column_kernels                 # 4M slots, 7/8 present
//! cargo bench --bench simd_column_kernels -- --slots 1000000 --check
//! ```
//!
//! Each kernel runs `--reps` times on each side; the median of each is
//! reported with the ratio. Only ratios are compared, never absolute times
//! (CLAUDE.md, #587). `--check` exits 1 when a filter or a sum is under 2x
//! (HW-12's H1 bar) on a CPU that has SIMD kernels; on one without, every
//! ratio is 1 by construction and there is nothing to check.

use std::hint::black_box;
use std::time::Instant;

use samyama::graph::storage::packed::IntData;
use samyama::graph::storage::simd::{self, scalar, CmpOp};
use samyama::graph::storage::Column;

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

fn time(reps: usize, mut f: impl FnMut()) -> f64 {
    f(); // warm-up
    median(
        (0..reps)
            .map(|_| {
                let t = Instant::now();
                f();
                t.elapsed().as_secs_f64() * 1e3
            })
            .collect(),
    )
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let arg = |name: &str, default: usize| {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1))
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    };
    let n = arg("--slots", 4_000_000);
    let reps = arg("--reps", 15);
    let check = args.iter().any(|a| a == "--check");

    // Deterministic data: 7 of every 8 slots present.
    let mut x = 0x2545F4914F6CDD1Du64;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let fvals: Vec<f64> = (0..n).map(|_| (next() % 100_000) as f64 / 100.0).collect();
    let ivals: Vec<i64> = (0..n).map(|_| (next() % 2_000_001) as i64 - 1_000_000).collect();
    let mut present = vec![0u64; simd::mask_words(n)];
    for i in 0..n {
        if i % 8 != 3 {
            present[i / 64] |= 1 << (i % 64);
        }
    }

    println!("kernels: {}  slots: {n}  reps: {reps}  (median ms; ratio = scalar / dispatched)", simd::active_kernels());
    println!("{:<26} {:>10} {:>10} {:>7}", "kernel", "scalar", "simd", "ratio");
    let mut rows: Vec<(&str, f64, bool)> = Vec::new();
    let mut report = |name: &'static str, s: f64, v: f64, gated: bool| {
        let r = s / v;
        println!("{name:<26} {s:>10.3} {v:>10.3} {r:>6.2}x");
        rows.push((name, r, gated));
    };

    let s = time(reps, || { black_box(scalar::filter_f64(black_box(&fvals), &present, CmpOp::Gt, 500.0)); });
    let v = time(reps, || { black_box(simd::filter_f64(black_box(&fvals), &present, CmpOp::Gt, 500.0)); });
    report("filter f64 (x > k)", s, v, true);
    let s = time(reps, || { black_box(scalar::filter_i64(black_box(&ivals), &present, CmpOp::Le, 0)); });
    let v = time(reps, || { black_box(simd::filter_i64(black_box(&ivals), &present, CmpOp::Le, 0)); });
    report("filter i64 (x <= k)", s, v, true);
    let s = time(reps, || { black_box(scalar::sum_f64(black_box(&fvals), &present)); });
    let v = time(reps, || { black_box(simd::sum_f64(black_box(&fvals), &present)); });
    report("sum f64", s, v, true);
    let s = time(reps, || { black_box(scalar::sum_i64(black_box(&ivals), &present)); });
    let v = time(reps, || { black_box(simd::sum_i64(black_box(&ivals), &present)); });
    report("sum i64 (exact)", s, v, true);
    let s = time(reps, || { black_box(scalar::min_max_f64(black_box(&fvals), &present)); });
    let v = time(reps, || { black_box(simd::min_max_f64(black_box(&fvals), &present)); });
    report("min/max f64", s, v, false);
    let s = time(reps, || { black_box(scalar::min_max_i64(black_box(&ivals), &present)); });
    let v = time(reps, || { black_box(simd::min_max_i64(black_box(&ivals), &present)); });
    report("min/max i64", s, v, false);

    // Integers as a column stores them: bit-packed (#2489), so each block is
    // decoded before a kernel reads it. "scalar" here is the packed column's
    // own row walk, which is what a reader has without the kernels.
    let mut packed = IntData::new();
    for (i, &v) in ivals.iter().enumerate() {
        if i % 8 != 3 {
            packed.set(i, v);
        }
    }
    let column = Column::Int(packed);
    let Column::Int(rows_of) = &column else { unreachable!() };
    assert!(column.is_dense(), "7/8 present is dense");
    let by_row = |keep: fn(i64) -> bool| {
        let mut sum = 0i128;
        rows_of.for_each(|_, v| if keep(v) { sum += v as i128 });
        sum
    };
    let by_block = |filter: bool| {
        let mut sum = 0i128;
        column.for_each_dense_i64_block(|_, v, p| {
            sum += if filter { simd::sum_i64(v, &simd::filter_i64(v, p, CmpOp::Le, 0)) } else { simd::sum_i64(v, p) };
        });
        sum
    };
    assert_eq!(by_row(|_| true), by_block(false));
    assert_eq!(by_row(|v| v <= 0), by_block(true));
    let s = time(reps, || { black_box(by_row(|_| true)); });
    let v = time(reps, || { black_box(by_block(false)); });
    report("packed: sum i64", s, v, false);
    let s = time(reps, || { black_box(by_row(|v| v <= 0)); });
    let v = time(reps, || { black_box(by_block(true)); });
    report("packed: sum where x <= k", s, v, false);

    if check && simd::active_kernels() != "scalar" {
        let short: Vec<_> = rows.iter().filter(|(_, r, gated)| *gated && *r < 2.0).collect();
        if !short.is_empty() {
            for (name, r, _) in &short {
                eprintln!("FAIL {name}: {r:.2}x, under HW-12's 2x");
            }
            std::process::exit(1);
        }
        println!("check: every filter and sum is at least 2x");
    }
}

//! The SIMD kernels against the scalar reference, and the reference against
//! a plain per-slot formulation that shares none of its code.

use super::*;

/// A small deterministic generator, so a failure names a reproducible seed.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        self.0 >> 11
    }
    fn mask(&mut self, n: usize, fill: u64) -> Vec<u64> {
        // `fill` of 8: every slot; 0: none; else roughly fill/8 of them.
        let mut m = vec![0u64; mask_words(n) + 1];
        for i in 0..n {
            if fill >= 8 || (fill > 0 && self.next() % 8 < fill) {
                m[i / 64] |= 1 << (i % 64);
            }
        }
        // Bits past `n`, which every kernel must ignore.
        m[mask_words(n)] = u64::MAX;
        if !n.is_multiple_of(64) {
            m[n / 64] |= !((1u64 << (n % 64)) - 1);
        }
        m
    }
}

const F64_SPECIALS: [f64; 9] = [0.0, -0.0, 1.0, -1.5, f64::INFINITY, f64::NEG_INFINITY, f64::MAX, f64::MIN_POSITIVE, f64::NAN];
const I64_SPECIALS: [i64; 7] = [0, -1, 1, i64::MIN, i64::MAX, i64::MIN + 1, 1 << 32];

fn f64s(r: &mut Lcg, n: usize, specials: bool) -> Vec<f64> {
    (0..n)
        .map(|_| {
            let x = r.next();
            if specials && x.is_multiple_of(7) {
                F64_SPECIALS[(x / 7) as usize % F64_SPECIALS.len()]
            } else {
                ((x % 2001) as f64 - 1000.0) / 8.0
            }
        })
        .collect()
}

fn i64s(r: &mut Lcg, n: usize) -> Vec<i64> {
    (0..n)
        .map(|_| {
            let x = r.next();
            if x.is_multiple_of(5) {
                I64_SPECIALS[(x / 5) as usize % I64_SPECIALS.len()]
            } else {
                (x as i64).wrapping_mul(0x9E37_79B9)
            }
        })
        .collect()
}

/// Lengths around every block and word boundary.
fn lengths() -> Vec<usize> {
    let mut v: Vec<usize> = (0..=140).collect();
    v.extend([191, 192, 193, 255, 256, 257, 1000, 4099]);
    v
}

fn bits(n: usize, m: &[u64]) -> Vec<bool> {
    (0..n).map(|i| m[i / 64] & (1 << (i % 64)) != 0).collect()
}

fn same_f64(a: f64, b: f64) -> bool {
    (a.is_nan() && b.is_nan()) || a.to_bits() == b.to_bits() || a == b
}

#[test]
fn the_scalar_reference_agrees_with_a_per_slot_formulation() {
    let mut r = Lcg(7);
    for n in lengths() {
        let fv = f64s(&mut r, n, true);
        let iv = i64s(&mut r, n);
        let present = r.mask(n, 6);
        let sel = bits(n, &present);
        for op in CmpOp::ALL {
            let k = 1.0;
            let want: Vec<bool> = fv.iter().zip(&sel).map(|(v, p)| *p && op.f64(*v, k)).collect();
            assert_eq!(bits(n, &scalar::filter_f64(&fv, &present, op, k)), want, "f64 {op:?} n={n}");
            let k = iv.get(n / 2).copied().unwrap_or(0);
            let want: Vec<bool> = iv.iter().zip(&sel).map(|(v, p)| *p && op.i64(*v, k)).collect();
            assert_eq!(bits(n, &scalar::filter_i64(&iv, &present, op, k)), want, "i64 {op:?} n={n}");
        }
        let chosen: Vec<i64> = iv.iter().zip(&sel).filter(|(_, p)| **p).map(|(v, _)| *v).collect();
        assert_eq!(scalar::sum_i64(&iv, &present), chosen.iter().map(|v| *v as i128).sum::<i128>());
        assert_eq!(scalar::min_max_i64(&iv, &present), chosen.iter().min().map(|lo| (*lo, *chosen.iter().max().unwrap())));
        assert_eq!(scalar::count(n, &present), chosen.len());
        let mut seen = Vec::new();
        for_each_selected(n, &present, |i| seen.push(i));
        assert_eq!(seen, (0..n).filter(|i| sel[*i]).collect::<Vec<_>>());
    }
}

#[test]
fn the_filters_match_the_reference_bit_for_bit() {
    let Some((name, ff, fi, ..)) = vectorized::kernels() else {
        eprintln!("no SIMD kernels on this CPU; nothing to compare");
        return;
    };
    let mut r = Lcg(11);
    for n in lengths() {
        for fill in [0, 3, 8] {
            let fv = f64s(&mut r, n, true);
            let iv = i64s(&mut r, n);
            let present = r.mask(n, fill);
            for op in CmpOp::ALL {
                for k in [0.0, -0.0, 12.5, f64::NAN, f64::INFINITY] {
                    assert_eq!(ff(&fv, &present, op, k), scalar::filter_f64(&fv, &present, op, k), "{name} f64 {op:?} {k} n={n}");
                }
                for k in [0, -1, i64::MIN, i64::MAX, iv.first().copied().unwrap_or(3)] {
                    assert_eq!(fi(&iv, &present, op, k), scalar::filter_i64(&iv, &present, op, k), "{name} i64 {op:?} {k} n={n}");
                }
            }
        }
    }
}

#[test]
fn the_integer_aggregates_are_exact() {
    let Some((name, _, _, _, si, _, mi)) = vectorized::kernels() else { return };
    let mut r = Lcg(13);
    for n in lengths() {
        for fill in [0, 1, 5, 8] {
            let iv = i64s(&mut r, n);
            let m = r.mask(n, fill);
            assert_eq!(si(&iv, &m), scalar::sum_i64(&iv, &m), "{name} sum n={n}");
            assert_eq!(mi(&iv, &m), scalar::min_max_i64(&iv, &m), "{name} min/max n={n}");
        }
    }
    // A sum far past i64: 4096 copies of i64::MAX, and of i64::MIN.
    let big = vec![i64::MAX; 4096];
    let all = vec![u64::MAX; 64];
    assert_eq!(si(&big, &all), i64::MAX as i128 * 4096);
    let small = vec![i64::MIN; 4096];
    assert_eq!(si(&small, &all), i64::MIN as i128 * 4096);
}

#[test]
fn the_float_aggregates_match_to_rounding_and_min_max_exactly() {
    let Some((name, _, _, sf, _, mf, _)) = vectorized::kernels() else { return };
    let mut r = Lcg(17);
    for n in lengths() {
        for fill in [0, 2, 8] {
            // Finite values for the sum: the lanes add in another order.
            let fv = f64s(&mut r, n, false);
            let m = r.mask(n, fill);
            let (got, want) = (sf(&fv, &m), scalar::sum_f64(&fv, &m));
            let scale: f64 = fv.iter().map(|v| v.abs()).sum::<f64>().max(1.0);
            assert!((got - want).abs() <= scale * 1e-12, "{name} sum n={n}: {got} vs {want}");
            // Specials, NaN included, for min/max.
            let sv = f64s(&mut r, n, true);
            let (a, b) = (mf(&sv, &m), scalar::min_max_f64(&sv, &m));
            match (a, b) {
                (None, None) => {}
                (Some((x, y)), Some((u, v))) => {
                    assert!(same_f64(x, u) && same_f64(y, v), "{name} min/max n={n}: {a:?} vs {b:?}")
                }
                _ => panic!("{name} min/max n={n}: {a:?} vs {b:?}"),
            }
        }
    }
}

#[test]
fn a_selected_nan_makes_min_and_max_nan_and_an_unselected_one_is_ignored() {
    let v = [3.0, f64::NAN, -2.0, 7.0, 1.0];
    let (lo, hi) = min_max_f64(&v, &[0b11111]).unwrap();
    assert!(lo.is_nan() && hi.is_nan());
    assert_eq!(min_max_f64(&v, &[0b11101]), Some((-2.0, 7.0)));
    assert_eq!(min_max_f64(&v, &[0]), None);
}

#[test]
fn nan_matches_only_not_equal() {
    let v = [f64::NAN; 9];
    let all = [u64::MAX];
    for op in CmpOp::ALL {
        let got = count(9, &filter_f64(&v, &all, op, 1.0));
        assert_eq!(got, if op == CmpOp::Ne { 9 } else { 0 }, "{op:?}");
    }
}

#[test]
fn an_absent_slot_never_matches() {
    let v = [5i64; 70];
    let none = [0u64; 2];
    for op in CmpOp::ALL {
        assert_eq!(count(70, &filter_i64(&v, &none, op, 5)), 0, "{op:?}");
    }
}

#[test]
fn the_dispatcher_names_its_kernels() {
    let name = active_kernels();
    assert!(["avx2", "neon", "scalar"].contains(&name), "{name}");
    #[cfg(target_arch = "aarch64")]
    assert_eq!(name, "neon", "NEON is part of the aarch64 baseline");
}

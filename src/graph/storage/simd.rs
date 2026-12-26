//! Vectorized filter, aggregation and scan kernels over a dense column (HW-12, #1688).
//!
//! The kernels read values as a slice, with one presence bit per slot. A dense
//! float column ([`super::columnar::ColumnData::Dense`]) is stored that way; a
//! dense integer column is bit-packed ([`super::packed`]) and is decoded a
//! block at a time ([`super::Column::for_each_dense_i64_block`]):
//!
//! - **filter**: compare every slot with a constant, giving a bitmask of the
//!   slots that are present *and* match ([`filter_f64`], [`filter_i64`]);
//! - **aggregation**: `count`, `sum`, `min` and `max` over the slots a mask
//!   selects ([`sum_f64`], [`sum_i64`], [`min_max_f64`], [`min_max_i64`]);
//! - **scan**: the number of selected slots and their indices
//!   ([`count`], [`for_each_selected`]).
//!
//! Each has a scalar version, which is the reference, and a SIMD version
//! chosen once per process, as in `crate::vector::distance` (#1976):
//!
//! - **x86_64**: AVX2, when `is_x86_feature_detected!("avx2")` reports it.
//! - **aarch64**: NEON, part of the aarch64 baseline.
//! - **anything else**: scalar.
//!
//! What "the same answer" means, per kernel:
//!
//! | kernel | SIMD vs scalar |
//! |---|---|
//! | filters | bit for bit; float comparisons follow IEEE 754 as Rust's operators do (`NaN` matches only `!=`) |
//! | `sum_i64`, `count` | exact; `sum_i64` returns an `i128`, so it cannot overflow below 2^32 slots |
//! | `min_max_i64` | the scalar loop on every CPU: neither AVX2 nor NEON has a 64-bit integer min or max, and the stand-ins measured no faster |
//! | `min_max_f64` | exact; a selected `NaN` makes both results `NaN` |
//! | `sum_f64` | to rounding: lanes add in a different order |
//!
//! A mask has one bit per slot, `mask[i / 64] & (1 << (i % 64))`, the layout
//! of the column's presence bitmap, so a presence bitmap is itself a mask.
//! Bits past `values.len()` are ignored.

use std::sync::OnceLock;

/// How a filter compares a slot with its constant: `slot <op> constant`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CmpOp {
    /// Every operator, for tests and benchmarks.
    pub const ALL: [CmpOp; 6] = [CmpOp::Eq, CmpOp::Ne, CmpOp::Lt, CmpOp::Le, CmpOp::Gt, CmpOp::Ge];

    #[inline]
    fn f64(self, a: f64, b: f64) -> bool {
        match self {
            CmpOp::Eq => a == b,
            CmpOp::Ne => a != b,
            CmpOp::Lt => a < b,
            CmpOp::Le => a <= b,
            CmpOp::Gt => a > b,
            CmpOp::Ge => a >= b,
        }
    }

    #[inline]
    fn i64(self, a: i64, b: i64) -> bool {
        match self {
            CmpOp::Eq => a == b,
            CmpOp::Ne => a != b,
            CmpOp::Lt => a < b,
            CmpOp::Le => a <= b,
            CmpOp::Gt => a > b,
            CmpOp::Ge => a >= b,
        }
    }
}

/// Words a mask over `n` slots needs.
pub fn mask_words(n: usize) -> usize {
    n.div_ceil(64)
}

#[inline]
fn bit(mask: &[u64], i: usize) -> bool {
    mask.get(i / 64).is_some_and(|w| w & (1u64 << (i % 64)) != 0)
}

/// The mask's word `w`, with the bits past `n` slots cleared.
#[inline]
fn word(mask: &[u64], w: usize, n: usize) -> u64 {
    let m = mask.get(w).copied().unwrap_or(0);
    let end = n.saturating_sub(w * 64);
    if end >= 64 {
        m
    } else {
        m & ((1u64 << end) - 1)
    }
}

/// Scalar reference kernels.
pub mod scalar {
    use super::{bit, mask_words, word, CmpOp};

    pub fn filter_f64(values: &[f64], present: &[u64], op: CmpOp, k: f64) -> Vec<u64> {
        let mut out = vec![0u64; mask_words(values.len())];
        for (i, v) in values.iter().enumerate() {
            if bit(present, i) && op.f64(*v, k) {
                out[i / 64] |= 1 << (i % 64);
            }
        }
        out
    }

    pub fn filter_i64(values: &[i64], present: &[u64], op: CmpOp, k: i64) -> Vec<u64> {
        let mut out = vec![0u64; mask_words(values.len())];
        for (i, v) in values.iter().enumerate() {
            if bit(present, i) && op.i64(*v, k) {
                out[i / 64] |= 1 << (i % 64);
            }
        }
        out
    }

    pub fn sum_f64(values: &[f64], mask: &[u64]) -> f64 {
        let mut s = 0.0;
        for (i, v) in values.iter().enumerate() {
            if bit(mask, i) {
                s += v;
            }
        }
        s
    }

    pub fn sum_i64(values: &[i64], mask: &[u64]) -> i128 {
        let mut s = 0i128;
        for (i, v) in values.iter().enumerate() {
            if bit(mask, i) {
                s += *v as i128;
            }
        }
        s
    }

    pub fn min_max_f64(values: &[f64], mask: &[u64]) -> Option<(f64, f64)> {
        let mut out: Option<(f64, f64)> = None;
        for (i, v) in values.iter().enumerate() {
            if !bit(mask, i) {
                continue;
            }
            if v.is_nan() {
                return Some((f64::NAN, f64::NAN));
            }
            out = Some(match out {
                None => (*v, *v),
                Some((lo, hi)) => (lo.min(*v), hi.max(*v)),
            });
        }
        out
    }

    pub fn min_max_i64(values: &[i64], mask: &[u64]) -> Option<(i64, i64)> {
        let mut out: Option<(i64, i64)> = None;
        for (i, v) in values.iter().enumerate() {
            if bit(mask, i) {
                out = Some(match out {
                    None => (*v, *v),
                    Some((lo, hi)) => (lo.min(*v), hi.max(*v)),
                });
            }
        }
        out
    }

    pub fn count(n: usize, mask: &[u64]) -> usize {
        (0..mask_words(n)).map(|w| word(mask, w, n).count_ones() as usize).sum()
    }
}

/// The four lanes of a 4-bit group as all-ones/all-zeros 64-bit lanes.
#[cfg(target_arch = "x86_64")]
const LANES4: [[i64; 4]; 16] = {
    let mut t = [[0i64; 4]; 16];
    let mut b = 0;
    while b < 16 {
        let mut l = 0;
        while l < 4 {
            if b & (1 << l) != 0 {
                t[b][l] = -1;
            }
            l += 1;
        }
        b += 1;
    }
    t
};

#[cfg(target_arch = "x86_64")]
mod avx2 {
    use super::{mask_words, word, CmpOp, LANES4};
    use std::arch::x86_64::*;

    #[inline]
    #[target_feature(enable = "avx2")]
    unsafe fn lanes(bits4: u64) -> __m256i {
        _mm256_loadu_si256(LANES4[(bits4 & 0xF) as usize].as_ptr() as *const __m256i)
    }

    /// A filter's result for 4 slots: the comparison's lane bits, as 4 bits.
    #[target_feature(enable = "avx2")]
    unsafe fn cmp4_f64(v: __m256d, k: __m256d, op: CmpOp) -> u64 {
        // Ordered predicates for all but `Ne`, which is unordered: Rust's
        // `NaN != x` is true and every other comparison with NaN is false.
        let r = match op {
            CmpOp::Eq => _mm256_cmp_pd::<_CMP_EQ_OQ>(v, k),
            CmpOp::Ne => _mm256_cmp_pd::<_CMP_NEQ_UQ>(v, k),
            CmpOp::Lt => _mm256_cmp_pd::<_CMP_LT_OQ>(v, k),
            CmpOp::Le => _mm256_cmp_pd::<_CMP_LE_OQ>(v, k),
            CmpOp::Gt => _mm256_cmp_pd::<_CMP_GT_OQ>(v, k),
            CmpOp::Ge => _mm256_cmp_pd::<_CMP_GE_OQ>(v, k),
        };
        _mm256_movemask_pd(r) as u64
    }

    #[target_feature(enable = "avx2")]
    unsafe fn cmp4_i64(v: __m256i, k: __m256i, op: CmpOp) -> u64 {
        let eq = || _mm256_cmpeq_epi64(v, k);
        let gt = || _mm256_cmpgt_epi64(v, k);
        let lt = || _mm256_cmpgt_epi64(k, v);
        let bits = |m: __m256i| _mm256_movemask_pd(_mm256_castsi256_pd(m)) as u64;
        match op {
            CmpOp::Eq => bits(eq()),
            CmpOp::Ne => !bits(eq()) & 0xF,
            CmpOp::Gt => bits(gt()),
            CmpOp::Le => !bits(gt()) & 0xF,
            CmpOp::Lt => bits(lt()),
            CmpOp::Ge => !bits(lt()) & 0xF,
        }
    }

    #[target_feature(enable = "avx2")]
    pub unsafe fn filter_f64(values: &[f64], present: &[u64], op: CmpOp, k: f64) -> Vec<u64> {
        let n = values.len();
        let mut out = vec![0u64; mask_words(n)];
        let kv = _mm256_set1_pd(k);
        let full = n / 4 * 4;
        let p = values.as_ptr();
        let mut i = 0;
        while i < full {
            let m = cmp4_f64(_mm256_loadu_pd(p.add(i)), kv, op);
            out[i / 64] |= m << (i % 64);
            i += 4;
        }
        for (j, v) in values.iter().enumerate().skip(full) {
            if op.f64(*v, k) {
                out[j / 64] |= 1 << (j % 64);
            }
        }
        for (w, o) in out.iter_mut().enumerate() {
            *o &= word(present, w, n);
        }
        out
    }

    #[target_feature(enable = "avx2")]
    pub unsafe fn filter_i64(values: &[i64], present: &[u64], op: CmpOp, k: i64) -> Vec<u64> {
        let n = values.len();
        let mut out = vec![0u64; mask_words(n)];
        let kv = _mm256_set1_epi64x(k);
        let full = n / 4 * 4;
        let p = values.as_ptr() as *const __m256i;
        let mut i = 0;
        while i < full {
            let m = cmp4_i64(_mm256_loadu_si256(p.add(i / 4)), kv, op);
            out[i / 64] |= m << (i % 64);
            i += 4;
        }
        for (j, v) in values.iter().enumerate().skip(full) {
            if op.i64(*v, k) {
                out[j / 64] |= 1 << (j % 64);
            }
        }
        for (w, o) in out.iter_mut().enumerate() {
            *o &= word(present, w, n);
        }
        out
    }

    #[target_feature(enable = "avx2")]
    pub unsafe fn sum_f64(values: &[f64], mask: &[u64]) -> f64 {
        let n = values.len();
        let p = values.as_ptr();
        let mut acc = [_mm256_setzero_pd(); 4];
        // Whole mask words: 64 slots, 16 groups of 4, four accumulators.
        let words = n / 64;
        for w in 0..words {
            let m = mask.get(w).copied().unwrap_or(0);
            if m == 0 {
                continue;
            }
            let base = p.add(w * 64);
            let mut g = 0;
            while g < 16 {
                for (a, acc) in acc.iter_mut().enumerate() {
                    let sel = _mm256_castsi256_pd(lanes(m >> ((g + a) * 4)));
                    *acc = _mm256_add_pd(*acc, _mm256_and_pd(_mm256_loadu_pd(base.add((g + a) * 4)), sel));
                }
                g += 4;
            }
        }
        let a = _mm256_add_pd(_mm256_add_pd(acc[0], acc[1]), _mm256_add_pd(acc[2], acc[3]));
        let mut l = [0.0f64; 4];
        _mm256_storeu_pd(l.as_mut_ptr(), a);
        let mut s = (l[0] + l[1]) + (l[2] + l[3]);
        for (j, v) in values.iter().enumerate().skip(words * 64) {
            if super::bit(mask, j) {
                s += v;
            }
        }
        s
    }

    /// Exact: each value is split into its low 32 bits (unsigned) and high
    /// 32 bits; both halves are summed in 64-bit lanes, which cannot
    /// overflow below 2^32 slots, and recombined in `i128`.
    #[target_feature(enable = "avx2")]
    pub unsafe fn sum_i64(values: &[i64], mask: &[u64]) -> i128 {
        let n = values.len();
        let p = values.as_ptr() as *const __m256i;
        let low = _mm256_set1_epi64x(0xFFFF_FFFF);
        let (mut lo, mut hi, mut neg) = (_mm256_setzero_si256(), _mm256_setzero_si256(), _mm256_setzero_si256());
        let (mut lo2, mut hi2, mut neg2) = (_mm256_setzero_si256(), _mm256_setzero_si256(), _mm256_setzero_si256());
        let zero = _mm256_setzero_si256();
        // Shift counts that move bit j of a group to bit 63: 63 - j.
        let top = _mm256_set_epi64x(60, 61, 62, 63);
        let words = n / 64;
        for w in 0..words {
            let m = mask.get(w).copied().unwrap_or(0);
            if m == 0 {
                continue;
            }
            // Lane j of group g is selected when bit 4g + j of the word is set:
            // broadcast the word, shift each lane's bit to the top, and turn
            // the top bit into a whole-lane mask with a signed compare.
            let word = _mm256_set1_epi64x(m as i64);
            let mut g = 0;
            while g < 16 {
                let sel0 = _mm256_cmpgt_epi64(zero, _mm256_sllv_epi64(word, _mm256_sub_epi64(top, _mm256_set1_epi64x(g as i64 * 4))));
                let sel1 = _mm256_cmpgt_epi64(zero, _mm256_sllv_epi64(word, _mm256_sub_epi64(top, _mm256_set1_epi64x(g as i64 * 4 + 4))));
                let v0 = _mm256_and_si256(_mm256_loadu_si256(p.add(w * 16 + g)), sel0);
                let v1 = _mm256_and_si256(_mm256_loadu_si256(p.add(w * 16 + g + 1)), sel1);
                lo = _mm256_add_epi64(lo, _mm256_and_si256(v0, low));
                lo2 = _mm256_add_epi64(lo2, _mm256_and_si256(v1, low));
                hi = _mm256_add_epi64(hi, _mm256_srli_epi64::<32>(v0));
                hi2 = _mm256_add_epi64(hi2, _mm256_srli_epi64::<32>(v1));
                neg = _mm256_add_epi64(neg, _mm256_srli_epi64::<63>(v0));
                neg2 = _mm256_add_epi64(neg2, _mm256_srli_epi64::<63>(v1));
                g += 2;
            }
        }
        let (lo, hi, neg) = (_mm256_add_epi64(lo, lo2), _mm256_add_epi64(hi, hi2), _mm256_add_epi64(neg, neg2));
        let (mut l, mut h, mut g) = ([0u64; 4], [0u64; 4], [0u64; 4]);
        _mm256_storeu_si256(l.as_mut_ptr() as *mut __m256i, lo);
        _mm256_storeu_si256(h.as_mut_ptr() as *mut __m256i, hi);
        _mm256_storeu_si256(g.as_mut_ptr() as *mut __m256i, neg);
        let lo_sum: i128 = l.iter().map(|x| *x as i128).sum();
        let negatives: i128 = g.iter().map(|x| *x as i128).sum();
        // The high halves were summed unsigned; a negative value's high half
        // is 2^32 too large.
        let hi_sum: i128 = h.iter().map(|x| *x as i128).sum::<i128>() - (negatives << 32);
        let mut s = (hi_sum << 32) + lo_sum;
        for (j, v) in values.iter().enumerate().skip(words * 64) {
            if super::bit(mask, j) {
                s += *v as i128;
            }
        }
        s
    }

    #[target_feature(enable = "avx2")]
    pub unsafe fn min_max_f64(values: &[f64], mask: &[u64]) -> Option<(f64, f64)> {
        let n = values.len();
        let full = n / 4 * 4;
        let p = values.as_ptr();
        let (mut mn, mut mx) = (_mm256_set1_pd(f64::INFINITY), _mm256_set1_pd(f64::NEG_INFINITY));
        let mut nan = _mm256_setzero_pd();
        let mut any = false;
        let mut i = 0;
        while i < full {
            let w = (word(mask, i / 64, n) >> (i % 64)) & 0xF;
            if w != 0 {
                any = true;
                let m = _mm256_castsi256_pd(lanes(w));
                let v = _mm256_loadu_pd(p.add(i));
                nan = _mm256_or_pd(nan, _mm256_and_pd(_mm256_cmp_pd::<_CMP_UNORD_Q>(v, v), m));
                mn = _mm256_min_pd(mn, _mm256_blendv_pd(_mm256_set1_pd(f64::INFINITY), v, m));
                mx = _mm256_max_pd(mx, _mm256_blendv_pd(_mm256_set1_pd(f64::NEG_INFINITY), v, m));
            }
            i += 4;
        }
        let tail = super::scalar::min_max_f64(&values[full..], &shifted(mask, full, n));
        if _mm256_movemask_pd(nan) != 0 || tail.is_some_and(|(a, _)| a.is_nan()) {
            return Some((f64::NAN, f64::NAN));
        }
        let mut out = None;
        if any {
            let (mut a, mut b) = ([0.0f64; 4], [0.0f64; 4]);
            _mm256_storeu_pd(a.as_mut_ptr(), mn);
            _mm256_storeu_pd(b.as_mut_ptr(), mx);
            out = Some((a.iter().copied().fold(f64::INFINITY, f64::min), b.iter().copied().fold(f64::NEG_INFINITY, f64::max)));
        }
        merge_f64(out, tail)
    }

    /// The mask bits from slot `from` on, re-based to start at bit 0.
    fn shifted(mask: &[u64], from: usize, n: usize) -> Vec<u64> {
        let len = n - from;
        let mut out = vec![0u64; mask_words(len)];
        for j in 0..len {
            if super::bit(mask, from + j) {
                out[j / 64] |= 1 << (j % 64);
            }
        }
        out
    }

    fn merge_f64(a: Option<(f64, f64)>, b: Option<(f64, f64)>) -> Option<(f64, f64)> {
        match (a, b) {
            (Some((x, y)), Some((u, v))) => Some((x.min(u), y.max(v))),
            (x, None) => x,
            (None, y) => y,
        }
    }
}

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
mod neon {
    use super::{mask_words, word, CmpOp};
    use std::arch::aarch64::*;

    /// Two slots' selection as 64-bit all-ones/all-zeros lanes.
    #[inline]
    unsafe fn lanes2(bits2: u64) -> uint64x2_t {
        let t: [u64; 2] = [
            if bits2 & 1 != 0 { u64::MAX } else { 0 },
            if bits2 & 2 != 0 { u64::MAX } else { 0 },
        ];
        vld1q_u64(t.as_ptr())
    }

    #[inline]
    unsafe fn bits2(m: uint64x2_t) -> u64 {
        (vgetq_lane_u64::<0>(m) & 1) | ((vgetq_lane_u64::<1>(m) & 1) << 1)
    }

    #[inline]
    unsafe fn cmp2_f64(v: float64x2_t, k: float64x2_t, op: CmpOp) -> u64 {
        match op {
            CmpOp::Eq => bits2(vceqq_f64(v, k)),
            // NEON's compares are ordered (false on NaN); `!=` is their negation.
            CmpOp::Ne => !bits2(vceqq_f64(v, k)) & 3,
            CmpOp::Lt => bits2(vcltq_f64(v, k)),
            CmpOp::Le => bits2(vcleq_f64(v, k)),
            CmpOp::Gt => bits2(vcgtq_f64(v, k)),
            CmpOp::Ge => bits2(vcgeq_f64(v, k)),
        }
    }

    #[inline]
    unsafe fn cmp2_i64(v: int64x2_t, k: int64x2_t, op: CmpOp) -> u64 {
        match op {
            CmpOp::Eq => bits2(vceqq_s64(v, k)),
            CmpOp::Ne => !bits2(vceqq_s64(v, k)) & 3,
            CmpOp::Lt => bits2(vcltq_s64(v, k)),
            CmpOp::Le => bits2(vcleq_s64(v, k)),
            CmpOp::Gt => bits2(vcgtq_s64(v, k)),
            CmpOp::Ge => bits2(vcgeq_s64(v, k)),
        }
    }

    pub unsafe fn filter_f64(values: &[f64], present: &[u64], op: CmpOp, k: f64) -> Vec<u64> {
        let n = values.len();
        let mut out = vec![0u64; mask_words(n)];
        let kv = vdupq_n_f64(k);
        let full = n / 2 * 2;
        let p = values.as_ptr();
        let mut i = 0;
        while i < full {
            out[i / 64] |= cmp2_f64(vld1q_f64(p.add(i)), kv, op) << (i % 64);
            i += 2;
        }
        for (j, v) in values.iter().enumerate().skip(full) {
            if op.f64(*v, k) {
                out[j / 64] |= 1 << (j % 64);
            }
        }
        for (w, o) in out.iter_mut().enumerate() {
            *o &= word(present, w, n);
        }
        out
    }

    pub unsafe fn filter_i64(values: &[i64], present: &[u64], op: CmpOp, k: i64) -> Vec<u64> {
        let n = values.len();
        let mut out = vec![0u64; mask_words(n)];
        let kv = vdupq_n_s64(k);
        let full = n / 2 * 2;
        let p = values.as_ptr();
        let mut i = 0;
        while i < full {
            out[i / 64] |= cmp2_i64(vld1q_s64(p.add(i)), kv, op) << (i % 64);
            i += 2;
        }
        for (j, v) in values.iter().enumerate().skip(full) {
            if op.i64(*v, k) {
                out[j / 64] |= 1 << (j % 64);
            }
        }
        for (w, o) in out.iter_mut().enumerate() {
            *o &= word(present, w, n);
        }
        out
    }

    pub unsafe fn sum_f64(values: &[f64], mask: &[u64]) -> f64 {
        let n = values.len();
        let full = n / 2 * 2;
        let p = values.as_ptr();
        let (mut a0, mut a1) = (vdupq_n_f64(0.0), vdupq_n_f64(0.0));
        let mut i = 0;
        while i + 4 <= full {
            let w = word(mask, i / 64, n) >> (i % 64);
            let v0 = vreinterpretq_f64_u64(vandq_u64(vreinterpretq_u64_f64(vld1q_f64(p.add(i))), lanes2(w)));
            let v1 = vreinterpretq_f64_u64(vandq_u64(vreinterpretq_u64_f64(vld1q_f64(p.add(i + 2))), lanes2(w >> 2)));
            a0 = vaddq_f64(a0, v0);
            a1 = vaddq_f64(a1, v1);
            i += 4;
        }
        while i < full {
            let w = word(mask, i / 64, n) >> (i % 64);
            a0 = vaddq_f64(a0, vreinterpretq_f64_u64(vandq_u64(vreinterpretq_u64_f64(vld1q_f64(p.add(i))), lanes2(w))));
            i += 2;
        }
        let a = vaddq_f64(a0, a1);
        let mut s = vgetq_lane_f64::<0>(a) + vgetq_lane_f64::<1>(a);
        for (j, v) in values.iter().enumerate().skip(full) {
            if super::bit(mask, j) {
                s += v;
            }
        }
        s
    }

    /// Exact, as the AVX2 version: low and high 32-bit halves summed apart.
    pub unsafe fn sum_i64(values: &[i64], mask: &[u64]) -> i128 {
        let n = values.len();
        let full = n / 2 * 2;
        let p = values.as_ptr() as *const u64;
        let low = vdupq_n_u64(0xFFFF_FFFF);
        let (mut lo, mut hi) = (vdupq_n_u64(0), vdupq_n_u64(0));
        let mut negatives = 0u64;
        let mut i = 0;
        while i < full {
            let w = word(mask, i / 64, n) >> (i % 64);
            let v = vandq_u64(vld1q_u64(p.add(i)), lanes2(w));
            lo = vaddq_u64(lo, vandq_u64(v, low));
            hi = vaddq_u64(hi, vshrq_n_u64::<32>(v));
            negatives += (vgetq_lane_u64::<0>(v) >> 63) + (vgetq_lane_u64::<1>(v) >> 63);
            i += 2;
        }
        let lo_sum = vgetq_lane_u64::<0>(lo) as i128 + vgetq_lane_u64::<1>(lo) as i128;
        let hi_sum = vgetq_lane_u64::<0>(hi) as i128 + vgetq_lane_u64::<1>(hi) as i128 - ((negatives as i128) << 32);
        let mut s = (hi_sum << 32) + lo_sum;
        for (j, v) in values.iter().enumerate().skip(full) {
            if super::bit(mask, j) {
                s += *v as i128;
            }
        }
        s
    }
}

type FilterF64 = fn(&[f64], &[u64], CmpOp, f64) -> Vec<u64>;
type FilterI64 = fn(&[i64], &[u64], CmpOp, i64) -> Vec<u64>;
type SumF64 = fn(&[f64], &[u64]) -> f64;
type SumI64 = fn(&[i64], &[u64]) -> i128;
type MinMaxF64 = fn(&[f64], &[u64]) -> Option<(f64, f64)>;
type MinMaxI64 = fn(&[i64], &[u64]) -> Option<(i64, i64)>;

#[derive(Clone, Copy)]
struct Kernels {
    name: &'static str,
    filter_f64: FilterF64,
    filter_i64: FilterI64,
    sum_f64: SumF64,
    sum_i64: SumI64,
    min_max_f64: MinMaxF64,
    min_max_i64: MinMaxI64,
}

const SCALAR: Kernels = Kernels {
    name: "scalar",
    filter_f64: scalar::filter_f64,
    filter_i64: scalar::filter_i64,
    sum_f64: scalar::sum_f64,
    sum_i64: scalar::sum_i64,
    min_max_f64: scalar::min_max_f64,
    min_max_i64: scalar::min_max_i64,
};

#[cfg(target_arch = "x86_64")]
fn simd_kernels() -> Option<Kernels> {
    if !is_x86_feature_detected!("avx2") {
        return None;
    }
    // SAFETY (every wrapper): reachable only through the `Kernels` returned
    // here, which exists only after the check above found AVX2 on this CPU.
    fn filter_f64(v: &[f64], p: &[u64], op: CmpOp, k: f64) -> Vec<u64> {
        unsafe { avx2::filter_f64(v, p, op, k) }
    }
    fn filter_i64(v: &[i64], p: &[u64], op: CmpOp, k: i64) -> Vec<u64> {
        unsafe { avx2::filter_i64(v, p, op, k) }
    }
    fn sum_f64(v: &[f64], m: &[u64]) -> f64 {
        unsafe { avx2::sum_f64(v, m) }
    }
    fn sum_i64(v: &[i64], m: &[u64]) -> i128 {
        unsafe { avx2::sum_i64(v, m) }
    }
    fn min_max_f64(v: &[f64], m: &[u64]) -> Option<(f64, f64)> {
        unsafe { avx2::min_max_f64(v, m) }
    }
    // min/max of i64: AVX2 has no 64-bit integer min or max, and the
    // compare-and-blend stand-in measured no faster than the scalar loop
    // (benches/simd_column_kernels.rs), so the scalar loop is kept.
    Some(Kernels {
        name: "avx2",
        filter_f64,
        filter_i64,
        sum_f64,
        sum_i64,
        min_max_f64,
        min_max_i64: scalar::min_max_i64,
    })
}

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
fn simd_kernels() -> Option<Kernels> {
    // SAFETY (every wrapper): compiled only when the target has NEON.
    fn filter_f64(v: &[f64], p: &[u64], op: CmpOp, k: f64) -> Vec<u64> {
        unsafe { neon::filter_f64(v, p, op, k) }
    }
    fn filter_i64(v: &[i64], p: &[u64], op: CmpOp, k: i64) -> Vec<u64> {
        unsafe { neon::filter_i64(v, p, op, k) }
    }
    fn sum_f64(v: &[f64], m: &[u64]) -> f64 {
        unsafe { neon::sum_f64(v, m) }
    }
    fn sum_i64(v: &[i64], m: &[u64]) -> i128 {
        unsafe { neon::sum_i64(v, m) }
    }
    // min/max: NEON has no 64-bit integer min/max, and the scalar loop is
    // already branch-free after inlining; the filters and sums are the gain.
    Some(Kernels {
        name: "neon",
        filter_f64,
        filter_i64,
        sum_f64,
        sum_i64,
        min_max_f64: scalar::min_max_f64,
        min_max_i64: scalar::min_max_i64,
    })
}

#[cfg(not(any(target_arch = "x86_64", all(target_arch = "aarch64", target_feature = "neon"))))]
fn simd_kernels() -> Option<Kernels> {
    None
}

fn kernels() -> &'static Kernels {
    static K: OnceLock<Kernels> = OnceLock::new();
    K.get_or_init(|| simd_kernels().unwrap_or(SCALAR))
}

/// Which kernels this process uses: `"avx2"`, `"neon"` or `"scalar"`.
pub fn active_kernels() -> &'static str {
    kernels().name
}

/// The slots that are present (per `present`) and satisfy `slot <op> k`.
pub fn filter_f64(values: &[f64], present: &[u64], op: CmpOp, k: f64) -> Vec<u64> {
    (kernels().filter_f64)(values, present, op, k)
}

/// The slots that are present (per `present`) and satisfy `slot <op> k`.
pub fn filter_i64(values: &[i64], present: &[u64], op: CmpOp, k: i64) -> Vec<u64> {
    (kernels().filter_i64)(values, present, op, k)
}

/// The sum of the selected slots; `0.0` when none is selected.
pub fn sum_f64(values: &[f64], mask: &[u64]) -> f64 {
    (kernels().sum_f64)(values, mask)
}

/// The exact sum of the selected slots.
pub fn sum_i64(values: &[i64], mask: &[u64]) -> i128 {
    (kernels().sum_i64)(values, mask)
}

/// `(min, max)` of the selected slots; `None` when none is selected, and
/// `(NaN, NaN)` when a selected slot is `NaN`.
pub fn min_max_f64(values: &[f64], mask: &[u64]) -> Option<(f64, f64)> {
    (kernels().min_max_f64)(values, mask)
}

/// `(min, max)` of the selected slots; `None` when none is selected.
pub fn min_max_i64(values: &[i64], mask: &[u64]) -> Option<(i64, i64)> {
    (kernels().min_max_i64)(values, mask)
}

/// How many of the first `n` slots `mask` selects (hardware popcount).
pub fn count(n: usize, mask: &[u64]) -> usize {
    scalar::count(n, mask)
}

/// Calls `f` with each selected slot index below `n`, in order.
pub fn for_each_selected(n: usize, mask: &[u64], mut f: impl FnMut(usize)) {
    for w in 0..mask_words(n) {
        let mut bits = word(mask, w, n);
        while bits != 0 {
            f(w * 64 + bits.trailing_zeros() as usize);
            bits &= bits - 1;
        }
    }
}

/// The SIMD kernels for this CPU, when it has any, for comparing with
/// [`scalar`] in tests and benchmarks.
pub mod vectorized {
    use super::*;

    /// `(name, filter_f64, filter_i64, sum_f64, sum_i64, min_max_f64, min_max_i64)`.
    #[allow(clippy::type_complexity)]
    pub fn kernels() -> Option<(&'static str, FilterF64, FilterI64, SumF64, SumI64, MinMaxF64, MinMaxI64)> {
        super::simd_kernels().map(|k| (k.name, k.filter_f64, k.filter_i64, k.sum_f64, k.sum_i64, k.min_max_f64, k.min_max_i64))
    }
}

#[cfg(test)]
#[path = "simd_tests.rs"]
mod tests;

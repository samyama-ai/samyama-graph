//! The SIMD distance kernels against the scalar ones, under Miri (#2206).
//!
//! Miri checks every load the kernels make is in bounds and every pointer
//! they build is derived from the slice it reads. The lengths are chosen to
//! end on each side of every block size the kernels use (8 lanes, 4 lanes,
//! 4x unrolled), so the tail paths run as well as the main loop; they are
//! short because Miri interprets every instruction.
//!
//! CI runs this twice: as built, where x86_64 dispatch finds no AVX2 under
//! Miri and only the scalar path runs, and with
//! `RUSTFLAGS=-Ctarget-feature=+avx2,+fma`, where the AVX2 kernels run.

use samyama_miri::distance::{self, scalar, simd};

const LENGTHS: &[usize] = &[0, 1, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 40];

fn vector(len: usize, seed: u32) -> Vec<f32> {
    let mut s = seed.wrapping_mul(2_654_435_761).wrapping_add(1);
    (0..len)
        .map(|_| {
            s = s.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (s >> 8) as f32 / (1u32 << 24) as f32 * 2.0 - 1.0
        })
        .collect()
}

fn close(a: f32, b: f32, scale: f32) {
    assert!((a - b).abs() <= 1e-5 * scale.max(1.0), "{a} vs {b}");
}

#[test]
fn the_dispatched_kernels_agree_with_the_scalar_ones() {
    eprintln!("kernels: {}", distance::active_kernels());
    for &n in LENGTHS {
        let (a, b) = (vector(n, 1), vector(n, 2));
        let scale = n as f32;
        close(distance::dot(&a, &b), scalar::dot(&a, &b), scale);
        close(distance::l2_sq(&a, &b), scalar::l2_sq(&a, &b), 4.0 * scale);
        let (d, x, y) = distance::cosine_parts(&a, &b);
        let (sd, sx, sy) = scalar::cosine_parts(&a, &b);
        close(d, sd, scale);
        close(x, sx, scale);
        close(y, sy, scale);
    }
}

#[test]
fn the_simd_kernels_read_only_inside_their_slices() {
    let Some((name, dot, l2, parts)) = simd::kernels() else {
        eprintln!("no SIMD kernels on this target; the scalar test covers dispatch");
        return;
    };
    for &n in LENGTHS {
        // Sub-slices that start one element in, so the loads are unaligned
        // and the slice ends just before memory that is still allocated:
        // reading past `n` would be a read of `backing[n + 1]`, which Miri
        // reports as out of bounds of the borrowed slice.
        let backing_a = vector(n + 2, 3);
        let backing_b = vector(n + 2, 4);
        let (a, b) = (&backing_a[1..n + 1], &backing_b[1..n + 1]);
        let scale = n as f32;
        close(dot(a, b), scalar::dot(a, b), scale);
        close(l2(a, b), scalar::l2_sq(a, b), 4.0 * scale);
        let (d, x, y) = parts(a, b);
        let (sd, sx, sy) = scalar::cosine_parts(a, b);
        close(d, sd, scale);
        close(x, sx, scale);
        close(y, sy, scale);
        let _ = name;
    }
}

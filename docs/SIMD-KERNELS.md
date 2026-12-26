# SIMD kernels (HW-12)

HW-12 asks for AVX2 / AVX-512 / NEON paths for scan, filter, aggregation and
distance, with runtime dispatch, and for distance and filter to be at least 2x
the scalar code. This page says what exists, how it is chosen at run time,
what was measured, and what is not done.

## What exists

| Path | Where | Kernels | Dispatch |
|---|---|---|---|
| distance | `src/vector/distance.rs` (#1976) | dot, squared L2, cosine parts (f32) | AVX2+FMA / NEON / scalar |
| filter | `src/graph/storage/simd.rs` (#1688) | `filter_f64`, `filter_i64`: `= <> < <= > >=` against a constant | AVX2 / NEON / scalar |
| aggregation | same | `sum_f64`, `sum_i64` (exact, `i128`), `min_max_f64`, `min_max_i64`, `count` | AVX2 / NEON / scalar (see below for min/max) |
| scan | same | `count`, `for_each_selected`: the selected slots of a mask | popcount and trailing-zero walks; no lanes to vectorize |

The filter and aggregation kernels read a **dense column** as an array of
values and a presence bitmap. `Column::dense_f64` lends a float column's own
array. An integer column is bit-packed in 1,024-row blocks (#2489) and has no
array to lend, so `Column::for_each_dense_i64_block` decodes one block at a time
into a reused buffer and passes that. A filter's result is a bitmask in the same layout as the
presence bitmap, so it can be passed straight to an aggregate:
`sum(rank) WHERE rank > 0` is `sum_i64(values, &filter_i64(values, present, Gt, 0))`.

## Dispatch

Chosen once per process, as the distance kernels are:

- **x86_64**: AVX2 when `is_x86_feature_detected!("avx2")`; otherwise scalar.
- **aarch64**: NEON, which is part of the aarch64 baseline.
- **anything else**: scalar.

`simd::active_kernels()` names the set in use (`"avx2"`, `"neon"` or `"scalar"`).

AVX-512 is not used: no CI runner or developer machine here has it to test on,
and an untested path is worse than none.

## What "the same answer" means

| Kernel | SIMD against scalar |
|---|---|
| filters | bit for bit. Float comparisons follow IEEE 754 as Rust's operators do: `NaN` matches only `<>` |
| `sum_i64`, `count` | exact. `sum_i64` sums the low and high 32-bit halves apart and recombines them in `i128`, so it cannot overflow below 2^32 slots |
| `min_max_f64` | exact; a selected `NaN` makes both results `NaN` |
| `sum_f64` | to rounding: the lanes add in a different order |
| `min_max_i64` | the scalar loop on every CPU (below) |

Tests: `src/graph/storage/simd_tests.rs` compares every SIMD kernel with the
scalar one over lengths around every block and word boundary, empty, partial and
full masks, mask bits past the end, and the special values (`NaN`, `±0`,
`±inf`, `i64::MIN`/`MAX`); and checks the scalar reference against a per-slot
formulation that shares none of its code. `tests/simd_column_kernels.rs` runs
the kernels on a real store's bulk-loaded columns and compares them with
reading the same rows one property at a time. CI runs both on x86_64 (AVX2)
and on ARM64 (`ubuntu-24.04-arm`, `macos-15`), so both SIMD sets are exercised.

## Measured

`cargo bench --bench simd_column_kernels -- --check`: 4M slots, 7 of 8 present,
median of 15 runs each side, same data and process. Ratios only; absolute times
depend on the machine.

| Kernel | Ratio (scalar / AVX2) |
|---|---:|
| filter f64 (`x > k`) | 7.5x, 8.7x |
| filter i64 (`x <= k`) | 5.7x, 6.8x |
| sum f64 | 2.2x, 3.0x |
| sum i64 (exact) | 3.9x, 2.7x |
| min/max f64 | 2.7x, 1.4x |
| min/max i64 | 1.0x (scalar on both sides) |

Two runs on an Intel Core i9-9880H (x86_64, AVX2, no AVX-512). `--check` fails when a
filter or a sum is under 2x on a CPU with SIMD kernels. The NEON ratios have not
been measured here: no ARM machine was available; the NEON kernels are tested
for correctness in CI.

**On a bit-packed integer column** the kernels pay for decoding first. Against
the column's own row walk (`IntData::for_each`), on the same data and CPU, two
runs on 2026-12-24 (bench profile without LTO, on a machine doing other work):

| Over a packed column | Ratio (row walk / decode + AVX2) |
|---|---:|
| `sum(x)` | 1.5x, 1.4x |
| `sum(x) WHERE x <= k` | 2.7x, 2.7x |

So a filter keeps a gain over 2x on integers as they are stored, and a plain sum
does not. In the first of those runs `sum f64` read 1.74x and failed `--check`;
it read 3.3x in the second, so run the check on a quiet machine.

**min/max of i64 stays scalar.** Neither AVX2 nor NEON has a 64-bit integer
min or max. A compare-and-blend version measured 0.84x to 1.1x against the
scalar loop, so it was removed rather than shipped as a "SIMD path" that is not
faster.

## Not done

- **The query engine does not call these kernels yet.** A `MATCH (n:L) WHERE
  n.x > 5 RETURN sum(n.y)` still runs `NodeScan` → `Filter` → `Aggregate` row by
  row. Using the kernels needs the planner to recognise a filter or aggregate
  over a dense column and run it column-wise, which is PERF-09's fused
  scan-and-filter. That is a planner change with its own correctness surface
  (label membership, `NULL`s, type coercion), and belongs in its own PR.
- **String and boolean columns** have no kernels.
- **AVX-512** (above).

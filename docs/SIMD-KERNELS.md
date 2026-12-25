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

## In a query

`MATCH (n:L) WHERE n.x > 5 RETURN sum(n.y)` uses the kernels
(`src/query/executor/column_kernels.rs`):

- **The filter.** A scan with a filter fused into it (#1615) tests its first
  4,096 rows one at a time, then builds a mask over the columns for the rest. It
  takes `n.x <op> number`, either way round, and any `AND` of those.
- **The aggregate.** `count`, `sum`, `avg`, `min` and `max` with no grouping, over
  such a scan or an unfiltered one, read the column through the scan's mask. No
  row is built.

A column decides only the rows it holds a value for. The rest go through the row
filter as before, so a sparse, mixed-type or string column costs speed and never
changes an answer. The row path keeps the whole query when:

- the plan writes, since a write can change a column its own scan is reading;
- some part of the predicate could raise an error, which skipping rows would hide;
- the scan has under 4,096 rows, or its label is under 1 in 16 of the ids it spans.

Float sums and averages are added in row order, so they equal the row path's to
the last bit; that is why they use the mask but not the SIMD sum.

PROFILE shows `rows_by_column` on the scan. `SAMYAMA_COLUMN_KERNELS=off` turns
all of it off. `tests/scan_column_kernels.rs` runs over 1,400 queries both ways
and compares rows, order, errors and the work charged.

`cargo bench --bench scan_column_kernels -- --check`, 1M rows, fastest of 7, on the
i9-9880H above (bench profile without LTO, 2026-12-24):

| `MATCH (p:P) ...` | Row by row | From columns | Ratio |
|---|---:|---:|---:|
| `WHERE p.v < 10 RETURN count(*)` (int, 1% pass) | 140 ms | 11.0 ms | 12.8x |
| `WHERE p.v < 500 RETURN count(*)` (int, 50% pass) | 204 ms | 10.9 ms | 18.8x |
| `WHERE p.f < 1.0 RETURN count(*)` (float) | 140 ms | 9.6 ms | 14.5x |
| `WHERE p.v < 500 AND p.f > 50.0 RETURN count(*)` | 340 ms | 11.4 ms | 29.7x |
| `WHERE p.v < 10 RETURN id(p)` | 165 ms | 34.6 ms | 4.8x |
| `WHERE p.v < 500 RETURN sum(p.v)` | 216 ms | 12.4 ms | 17.4x |
| `WHERE p.v < 500 RETURN sum(p.f)` | 231 ms | 12.0 ms | 19.2x |
| `RETURN min(p.v), max(p.f)` | 271 ms | 13.1 ms | 20.7x |
| `WHERE p.v < 500 AND p.city = 'a' RETURN count(*)` | 235 ms | 112 ms | 2.1x |
| `WHERE p.v < 500 RETURN p.city, count(*)` | 792 ms | 642 ms | 1.2x |
| `WHERE p.v < 500 RETURN id(p) LIMIT 10` (stays on rows) | 7.5 ms | 7.3 ms | 1.0x |

Most of this is not having to build and evaluate a row, not the SIMD lanes
themselves; the table under "Measured" gives those.

## Not done

- **Grouped aggregates, expands and joins** do not use the kernels. A grouped
  aggregate over a filtered scan gains only from the filter.
- **String and boolean columns** have no kernels.
- **AVX-512** (above).

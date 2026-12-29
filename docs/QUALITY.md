# Quality card

One page for how well-tested Samyama Graph is and where to see the results for
yourself: tests, coverage, the gates a change has to pass, fault injection,
conformance and benchmarks. Each figure names the release and commit it was
measured on. A figure without a date is not on this page.

**Last full measurement: v1.18.0** (`fb00fac1`, measured 2026-12-04 to
2026-12-06). v1.19.0, v1.20.0 and v1.21.0 have each passed their release gate
([below](#release-gate-by-release)). None of them has had a full measurement
yet, and this page will be updated when one is made.

## At a glance

| Area | Result | Measured on | Re-run it |
|---|---|---|---|
| Rust test suite | **8,810 / 8,810 passed**, 4 skipped, in 587 test binaries | v1.18.0, CI's `ci` nextest profile | `cargo nextest run --workspace --profile ci` |
| Doctests | **19 / 19 passed**, 3 ignored | v1.18.0 | `cargo test --doc --workspace` |
| Line coverage, whole workspace | **94.51 %** (129,461 / 136,988 lines); 93.67 % of functions | v1.18.0 | `scripts/coverage.sh`, or the `coverage` job below |
| openCypher TCK | **3,845 / 3,847** evaluated scenarios (99.95 %), at 98.7 % coverage of the 3,897-scenario corpus | v1.18.0; corpus coverage from 2026-09-15 | [CYPHER-COMPATIBILITY.md](./CYPHER-COMPATIBILITY.md) |
| Crash safety | **0 of 1,000** kill points lost an acknowledged write (494,812 acknowledged writes) | v1.18.0 | `scripts/crash_consistency.py` |
| Isolation anomalies | dirty read, non-repeatable read, phantom, write skew: **none** observed | v1.18.0 | [ACID-GUARANTEES.md](./ACID-GUARANTEES.md) |
| Fuzzing | **0** server deaths and **0** silent wrong answers over 2,000 generated queries and 18 hostile inputs | v1.18.0 | |
| Determinism | the same answers at 1, 8 and 32 threads, over the TCK corpus | v1.18.0 | |
| Snapshot compatibility | **8 / 8** snapshots written by older releases load | v1.18.0 | |
| Performance regression gate | **pass** on v1.19.0, v1.20.0 and v1.21.0 ([by release](#release-gate-by-release)); at v1.19.0, 62 tracked queries, none slower than 1.1× and +5 ms of the stored baseline | v1.21.0 (`f8388f6a`), 2026-12-22 | [`RELEASE-GATE.json`](https://github.com/samyama-ai/samyama-graph/blob/release-gate/RELEASE-GATE.json) |
| Memory | **200.5** resident bytes per edge on LDBC SNB SF10 (176.6M edges), against a 256 B/edge target | v1.18.0 | `cargo bench --bench memory_footprint` |

## Coverage by crate (v1.18.0)

| Crate | Lines | Line coverage |
|---|---:|---:|
| `samyama` (`src/`) | 117,981 | 95.27 % |
| `samyama-graph-algorithms` | 7,702 | 98.73 % |
| `samyama-optimization` | 5,969 | 98.54 % |
| `samyama-sdk` | 1,585 | 95.02 % |
| `samyama-cli` | 1,996 | 86.67 % |
| `samyama-gpu` | 1,755 | 19.37 % |
| **Workspace** | **136,988** | **94.51 %** |

`samyama-gpu` is low because the coverage host has no GPU, so only its CPU
fallbacks run. `samyama-convert` has no row because its code lives in
`src/convert` and is counted under `samyama`. These figures cover Rust only.
The Python and TypeScript SDKs' tests run in CI, but their coverage is not
measured.

## Release gate by release

The tag workflow reads the CH-REGRESS verdict on the `release-gate` branch and
refuses a stale or failing one. That branch moves with every nightly, so each
verdict is named here by its commit there.

| Release | Verdict | Commit measured | Measured | Host | `release-gate` commit |
|---|---|---|---|---|---|
| v1.21.0 | **pass** | `f8388f6a`, the tag's parent | 2026-12-22 | `aws-r6a.4xlarge-spot` | `10bb7b7e` |
| v1.20.0 | **pass** | `d9160eff`, two commits before the tag (the one between, #2562, changes only `prepare-release.yml`) | 2026-12-14 | `aws-r6a.4xlarge-spot` | `b7b88d7b` |
| v1.19.0 | **pass**: all 62 LDBC queries within threshold, none regressed | `1498eb3c`, the tag's parent | 2026-12-07 | `aws-r6a.4xlarge-spot` | `08434780` |

Read these for what they measure. Each verdict's scope is **`PERF-18` alone**
and its envelope status is **`partial`**: a pass on that envelope, not a full
regression sweep. The per-query count is recorded for v1.19.0 only; the
v1.20.0 and v1.21.0 verdicts and release notes do not state one. For v1.21.0,
PERF-18 was also gated on the release pull request itself, where
`instruction-counts (hot loops under Valgrind)` is a required check and passed.

Two caveats from the release notes apply to all three:

- **Three CH-REGRESS benches have been 18-24% slower since October and the
  gate still passes (#2563).** RW-1 +18.0%, RW-2 +24.3% and RW-3 +23.9% since
  `68599b0`. They are sub-4 ms queries sharing a shift of about 0.7 ms; the
  10% threshold passing over them means the stored baseline may have moved
  after they landed, and #2563 is open to find out.
- **The changepoint series is stale.** `CHANGEPOINTS.md` covers 16 runs ending
  2026-11-16, so it includes none of these three verdicts.

Sources: `RELEASE-GATE.json` at each `release-gate` commit above, and
[1.19.0](./release-notes/1.19.0.md), [1.20.0](./release-notes/1.20.0.md) and
[1.21.0](./release-notes/1.21.0.md) release notes.

## What every change has to pass

[CI-QUALITY-GATES.md](./CI-QUALITY-GATES.md) lists each CI job, what it
measures, and whether it blocks a merge or only reports. In short:

- **Blocks a merge:**
  - the workspace test suite and doctests, on Linux, and on macOS and Windows
    for pull requests into `main`;
  - the fault-injection job (failpoints and 12 network-simulation seeds);
  - the SDK tests;
  - fuzzing every documented HTTP route with generated input;
  - snapshots written on one platform and read on another;
  - a TLS scan of the HTTPS listener;
  - `cargo-deny` (security advisories, licences, sources);
  - the semver check on the published crates;
  - the OpenAPI breaking-change check.
- **Reports on every pull request:**
  - diff coverage of the changed lines;
  - mutation testing of the changed code.

  Both are in the job summary, and the coverage reports are a `coverage`
  artifact on each [CI run](https://github.com/samyama-ai/samyama-graph/actions/workflows/ci.yml).
- **Nightly** ([runs](https://github.com/samyama-ai/samyama-graph/actions/workflows/nightly.yml)):
  - the whole suite repeated for two hours with no retries, to find flaky
    tests;
  - fault injection at depth, including power loss under LazyFS;
  - the tests, examples, benchmarks and case studies, each run as its own
    stage.
- **Before a release tag:** the performance regression gate above. The tag
  workflow refuses a stale or failing verdict.

Tests never retry in CI. A test that fails one run in ten fails the run.

## Fault injection

[FAULT-INJECTION.md](./FAULT-INJECTION.md) covers the fault tests:

- failpoints at the WAL, RocksDB and snapshot boundaries;
- corrupted WAL and snapshot files;
- a seeded network simulation of the write path;
- power loss with unsynced bytes dropped.

Every tier checks one promise: an acknowledged write survives recovery exactly
once, and the recovered graph is whole. That page also says how to replay a
failing seed.

## Benchmarks

[BENCHMARKS.md](./BENCHMARKS.md) has Samyama's own benchmark numbers, with the
commit, host and reproducer for each:

- LDBC SNB Interactive and BI;
- FinBench;
- Graphalytics;
- HIER;
- memory;
- operator micro-benchmarks.

Headlines at v1.18.0 (SF1):

| Suite | Result |
|---|---|
| LDBC SNB Interactive | 21 / 21 complete |
| LDBC SNB BI | 20 / 20 complete, 0 timeouts |
| LDBC FinBench | 21 / 21 queries pass |
| LDBC Graphalytics | 12 / 12 agree with the LDBC reference (XS datasets) |
| Sustained writes | 210,912 node writes/s (8 clients, fsync off) |

These run in-tree. LDBC certification is a formal third-party process that has
not been done.

## Known gaps

These were measured as well, and are stated here so they are not read as
passes:

- **Concurrency.** At 16 clients, read p99 is 30.9× the single-client p50.
  The target is 3×.
- **Intra-query parallelism.** One deep traversal uses 1.0 core of 32. The
  target is at least 4.
- **CSV ingest** runs at 199,942 edges/s. The target is 500,000.
- **Cold start** with 10M edges takes 8.1 s. The target is 2 s.
- **Diff coverage and mutation testing** report but do not gate.

## How these numbers were made

The v1.18.0 measurement ran on AWS:

- the test suite and coverage on a `c6a.8xlarge`;
- the harness and SF10 memory on an `r6a.8xlarge`;
- the regression gate on the same `r6a.4xlarge` Spot host type as its
  baseline.

Tests and coverage ran with CI's own environment and nextest profile.

Coverage is `cargo llvm-cov nextest --workspace` followed by
`cargo llvm-cov report --workspace`. The `--workspace` on `report` matters:
without it the report covers only the root package and leaves out the six
crates under `crates/`.

# Quality Metrics Trifecta

Three groups of metrics that say how healthy a release is. This page defines
each metric and records a first baseline. Per-release automated collection is
in PR #2774 (see the last section); it is not merged yet.

| Pillar | What it covers | Owner |
|---|---|---|
| 1. Runtime | how the engine behaves when it runs: speed, memory, durability, correctness under load | Naresh |
| 2. Build-time / CI-CD + SAST | what every change and release has to pass before it ships | Kalyan |
| 3. Code, test and release hygiene | the state of the repository, issue tracker, known defects and published packages | Naresh |

Tracked in #2669 (item 6).

## Rules for a number on this page

- Every value names its source, the date it was read and the commit or release
  it describes.
- A value that has not been measured says **not measured** and why. Nothing is
  estimated.
- A value measured on an older release says which one. Most runtime figures
  are from **v1.18.0** (`fb00fac1`), the last full measurement. v1.19.0,
  v1.20.0 and v1.21.0 have had only the release-gate run, not a full one.
- Runtime results are recorded first in the benchmarks repository,
  `samyama-graph-competitor-benchmarks` (Gitea), in `SCORECARD.json`
  (one entry per spec requirement, each pointing at a run envelope in
  `harness/runs/`) and `CHANGEPOINTS.md`. The pillar 1 baseline below was
  checked against `SCORECARD.json` generated 2026-12-28T08:40:58Z; the run
  envelope is named in each row.

## Pillar 1: Runtime

### Definitions

| ID | Metric | Unit | Source of truth | Target / gate | Gate status |
|---|---|---|---|---|---|
| R1 | Performance regression gate verdict (CH-REGRESS, scope PERF-18) | pass / fail | `RELEASE-GATE.json` on the `release-gate` branch; read by `tag-release.yml` via `scripts/check_release_gate.py` | pass; no tracked query slower than 1.1x and +5 ms of the stored same-host baseline | **blocks** a release tag |
| R2 | Benches drifting under the gate | % change per bench since changepoint | `CHANGEPOINTS.md` (CH-REGRESS series), release notes "Known at release" | none set; #2563 open | reports |
| R3 | Hot-loop instruction counts | instructions | CI job `instruction-counts` (Valgrind) in `ci.yml` | no regression vs base | **blocks** a merge (in `ci-ok`) |
| R4 | Concurrent read tail latency | read p99 at N clients / single-client p50 | full measurement (QUALITY.md "Known gaps"); suite `CH-PERF-CONC` (PERF-17) | <= 3x | reports |
| R5 | Intra-query parallelism | cores used by one deep traversal | full measurement (QUALITY.md) | >= 4 cores | reports |
| R6 | Memory per edge | resident bytes / edge | `cargo bench --bench memory_footprint`; CI-shaped test from #2542 | <= 256 B/edge | the #2542 test blocks; SF10 figure reports |
| R7 | Bulk ingest rate | edges / s (CSV) | full measurement (QUALITY.md) | 500,000 edges/s | reports |
| R8 | Sustained write throughput | node writes / s (8 clients, fsync off) | full measurement (QUALITY.md, BENCHMARKS.md) | none set | reports |
| R9 | Cold start | seconds to serve with 10M edges | full measurement (QUALITY.md) | 2 s | reports |
| R10 | LDBC suite completion | queries complete / total | `ldbc_benchmark`, `ldbc_bi_benchmark`, `finbench_benchmark`, `graphalytics_benchmark` | all complete, 0 empty | reports |
| R11 | LDBC per-query latency | median ms per query, SF1 | `cargo bench --bench ldbc_benchmark -- --derive-params 50` | none set | reports |
| R12 | Crash safety | acknowledged writes lost / kill points | `scripts/crash_consistency.py` | 0 | reports (release measurement) |
| R13 | Isolation anomalies | anomalies observed (dirty read, non-repeatable read, phantom, write skew) | ACID-GUARANTEES.md harness | 0 | reports |
| R14 | Determinism across thread counts | identical answers at 1 / 8 / 32 threads | TCK corpus run | identical | reports |
| R15 | Snapshot backward compatibility | older-release snapshots that load / total | snapshot compatibility run | all | reports |
| R16 | openCypher TCK pass rate (with coverage) | passed / evaluated, evaluated / corpus | `tck_runner` example; CYPHER-COMPATIBILITY.md | none set | reports |

### Baseline

Read on 2026-12-28.

| ID | Baseline value | Release / commit | Measured | Source |
|---|---|---|---|---|
| R1 | **pass**; 62 of 62 tracked queries within 1.1x and +5 ms, none regressed, confirmed over 2 runs on a host checked idle | `main` @ `c1b82b5`, after v1.21.0 | 2026-12-27, `aws-r6a.4xlarge-spot` | benchmarks repo, PERF-18, run `2026-12-27T22:09:50Z-c1b82b5` |
| R1 | **pass**, envelope status `partial` (scope PERF-18 only) | v1.21.0, `f8388f6a` | 2026-12-22, `aws-r6a.4xlarge-spot` | `release-gate` @ `10bb7b7e` |
| R1 | pass, `partial` | v1.20.0, `d9160eff` | 2026-12-14 | `release-gate` @ `b7b88d7b` |
| R1 | pass, `partial`; 62 tracked queries, none regressed | v1.19.0, `1498eb3c` | 2026-12-07 | `release-gate` @ `08434780`; QUALITY.md |
| R2 | 5 current regressions: RW-1 +18.0%, RW-2 +24.3%, RW-3 +23.9% since `68599b0` (sub-4 ms queries, about 0.7 ms shift); BI-14 +3.9%, IC12 +5.0% since `7b3b833`. **Stale:** series covers 16 runs ending 2026-11-16 | series up to 2026-11-16 | 2026-11-16 | benchmarks repo `CHANGEPOINTS.md` (regenerated 2026-11-20); v1.21.0 release notes; #2563 (open) |
| R3 | `instruction-counts` passed on the v1.21.0 release PR | v1.21.0 | 2026-12-22 | v1.21.0 release notes |
| R4 | **30.9x** at 16 clients (target 3x); **135.75x** at 64 clients (64 client threads on 32 cores, so client queueing is not separated from server latency) | v1.18.0, `fb00fac1` | 2026-12-04 | QUALITY.md "Known gaps"; benchmarks repo, PERF-17, run `2026-12-04T09:46:18Z-fb00fac` |
| R5 | **1.0 core of 32** (target >= 4) | v1.18.0 | 2026-12-04 | QUALITY.md; benchmarks repo, PERF-06, run `2026-12-04T09:48:11Z-fb00fac` |
| R6 | **200.5 B/edge** on LDBC SNB SF10 (176.6M edges); **224.7 B/edge** in the CI-shaped synthetic test | v1.18.0 (SF10); v1.21.0 (test) | 2026-12-04 to 12-06; 2026-12-21 | QUALITY.md; v1.21.0 release notes (#2542); benchmarks repo, PERF-10, run `2026-12-04T08:39:40Z-fb00fac` |
| R7 | **199,942 edges/s** (target 500,000) | v1.18.0 | 2026-12-04 | QUALITY.md; benchmarks repo, PERF-14, run `2026-12-04T09:29:41Z-fb00fac` |
| R8 | **210,912 node writes/s** with fsync off; **71,403** with fsync on (same 8 clients, 30 s) | v1.18.0 | 2026-12-04 | QUALITY.md; benchmarks repo, PERF-16, run `2026-12-04T09:49:59Z-fb00fac` |
| R9 | **8.1 s** (target 2 s) | v1.18.0 | 2026-12-04 | QUALITY.md; benchmarks repo, HW-06, run `2026-12-04T09:15:49Z-fb00fac` |
| R10 | SNB Interactive 21/21, SNB BI 20/20 (0 timeouts), FinBench 21/21, Graphalytics 12/12 (XS) | v1.18.0, SF1 | 2026-12-04 to 12-06 | QUALITY.md |
| R11 | **not measured at a recent release.** The SF1 medians in BENCHMARKS.md are from commits `4f0253e` / `b20ab99`, before v1.18.0; the SF10 column is marked unverified there | — | — | BENCHMARKS.md |
| R12 | **0 of 1,000** kill points lost an acknowledged write (494,812 writes) | v1.18.0 | 2026-12-04 | QUALITY.md; benchmarks repo, REL-04, run `2026-12-04T09:04:24Z-fb00fac` |
| R13 | **none** observed; 5 of 5 anomalies have a documented, tested row | v1.18.0 | 2026-12-04 | QUALITY.md; benchmarks repo, REL-01, run `2026-12-04T08:47:30Z-fb00fac` |
| R14 | identical at 1, 8 and 32 threads | v1.18.0 | 2026-12-04 to 12-06 | QUALITY.md |
| R15 | **8 / 8**, loaded on one machine; no CI job loads an older release's snapshot yet | v1.18.0 | 2026-12-06 | QUALITY.md; benchmarks repo, KG-11, run `2026-12-06T06:41:12Z-fb00fac` |
| R16 | **3,845 / 3,847** evaluated (99.95 %), coverage 98.7 % of 3,897; 0 wrong results | v1.18.0; coverage from 2026-09-15 | 2026-12-04 | QUALITY.md; benchmarks repo, LANG-01, run `2026-12-04T10:07:00Z-fb00fac` |

Not measured yet for pillar 1:

- **Any R4-R16 value at v1.19.0, v1.20.0 or v1.21.0.** No full measurement
  has been run since v1.18.0. The v1.21.0 run (#2669 item 5) will replace the
  v1.18.0 rows when it lands; until then the v1.18.0 values stay labelled as
  v1.18.0.
- **R4 at 64 clients on a separate load host.** The 135.75x figure ran the 64
  clients on the server's own 32 cores, so it is an upper bound, not the
  PERF-17 measurement.
- **R2 after 2026-11-16.** The changepoint series has not been updated since.
- **The R1 per-query count** for v1.20.0 and v1.21.0: the verdict files do not
  record one. The 2026-12-27 run after v1.21.0 does (62 of 62).

## Pillar 2: Build-time / CI-CD + SAST

Owner: Kalyan. Definitions are listed here so all three pillars sit in one
place; [CI-QUALITY-GATES.md](./CI-QUALITY-GATES.md) is the source for what
each job does and whether it blocks.

| ID | Metric | Unit | Source of truth | Gate status (today) |
|---|---|---|---|---|
| B1 | CI wall-clock | minutes per `ci.yml` run | Actions run history | reports |
| B2 | Flake rate | failed runs with no code change / runs; nightly `stress` failures | `nightly.yml` `stress` job (2 h, no retries) | nightly only |
| B3 | Workspace line coverage | % lines | `scripts/coverage.sh`; `coverage` job | reports |
| B4 | Diff coverage | % changed lines executed | `coverage` job summary | reports |
| B5 | Mutation kill score | caught / tested mutants (max 30, `--lib`) | `mutants` job summary | reports |
| B6 | Clippy | warning count | LINT-RATCHET step of the `gates` job in `ci.yml` | blocks a rise in the count (`-D warnings` is not a gate) |
| B7 | Semgrep | findings per rule | SEC-SEMGREP step of the `gates` job; `.semgrep.yml`, `scripts/semgrep_ceilings.json` | blocks a rise above the ceilings |
| B8 | CodeQL | open alerts | `codeql.yml`; code-scanning API | Kalyan to confirm |
| B9 | SonarQube | quality gate, issues, duplication | `sonarqube` job (push only, Community Build) | reports |
| B10 | cargo-deny | advisories, licences, sources failing | `ci.yml`, `tag-release.yml` | blocks |
| B11 | Gitleaks | secrets found in history | `secrets` job in `ci.yml` (#2426) | blocks (in `ci-ok`) |
| B12 | SLSA provenance | release has a signed provenance and release-gate predicate | `tag-release.yml`, `verify-release.yml` (#2513) | blocks a release |

Baseline: **Kalyan to fill.** Two values were directly readable on 2026-12-28
and are given here only as a starting point, flagged as not checked by the
owner:

- B3: 94.51 % workspace line coverage at v1.18.0 (QUALITY.md).
- B2: the last 14 `nightly.yml` runs (2026-12-16 to 2026-12-27) ended
  4 success, 10 failure (`gh run list --workflow nightly.yml`). This counts
  whole-workflow failures, not flakes; separating the two is part of B2.

## Pillar 3: Code, test and release hygiene

### Definitions

| ID | Metric | Unit | Source of truth | Target |
|---|---|---|---|---|
| HY1 | Branches on GitHub, by state | count: long-lived / open PR / merged PR / closed PR / no PR | `gh api repos/samyama-ai/samyama-graph/branches` joined with `gh pr list --state all` | no branch whose PR is merged or closed; no-PR branches tagged `archive/<name>` before deletion |
| HY2 | Open pull requests | count | `gh pr list --state open` | none set |
| HY3 | Open issues and age | count; median age; count older than 30 / 90 days; idle > 30 days | `gh issue list --state open` | none set |
| HY4 | Untriaged issues | unassigned count; unlabelled count | same | 0 |
| HY5 | First-response SLA | outside issues with no maintainer reply in 2 business days | `scripts/triage_sla.py` (daily `triage-sla.yml`) | 0 missed since 2026-10-26 |
| HY6 | Open issues whose PR has merged | count | manual sweep today; workflow in #2672 | 0 not explained by a remaining-scope checklist |
| HY7 | Known-defect ignored tests (burn-down) | `#[ignore = "known bug ..."]` + `#[ignore = "known failure ..."]` | `git grep` over `*.rs` at each tag | falling release on release; each one tracked by an open issue. #2775 makes that a rule: a known-defect ignore names its open issue, `#[ignore = "known bug #NNNN: ..."]` |
| HY8 | Fuzz / fault-injection / DAST escapes | defects found by those suites and not fixed | the HY7 entries from #2206 (fuzz, Miri, TLP/NoREC) and #2208 (failpoints, network simulation) | 0 |
| HY9 | Registry release parity | published version per package vs latest GitHub release | crates.io, PyPI, npm, GHCR APIs | every package at the release version |
| HY10 | main / dev version drift | `Cargo.toml` version on `dev` vs `main` | `git show origin/<branch>:Cargo.toml` | equal after each back-merge |
| HY11 | `dev` red time | minutes per release cycle during which `dev` is red, and the first-parent commit that turned it red each time. Red means the latest completed push-event `ci.yml` run on `dev` concluded failure; cancelled, skipped and in-progress runs are ignored and the previous state carries forward | GitHub Actions runs API (`ci.yml`, branch `dev`, event `push`), from the previous release tag's commit to this one's | 0 |
| HY12 | Unguarded merges | first-parent commits on `dev` with no green `merge_group` `ci-ok` for their SHA; commits on `main` whose PR head is not `promote/*`, `release/*` or `hotfix/*` (or that came from no PR) | `git log --first-parent` over the release cycle, joined with the Actions runs API (`merge_group` runs and their `ci-ok` job) and each `main` commit's PR | 0 |

### Baseline

Read on 2026-12-28, `dev` at `f7b17c45`.

| ID | Baseline value | Source |
|---|---|---|
| HY1 | **109** branches: 3 long-lived (`main`, `dev`, `release-gate`), 54 with an open PR, 49 whose PR is merged, 1 whose PR is closed, 2 with no PR. (After the 23 Dec cleanup the count was 40; #2669 item 1) | GitHub branches API + PR list |
| HY2 | **78** open PRs | `gh pr list --state open` |
| HY3 | **187** open issues; median age **43 days**, oldest 157 days; **123** older than 30 days, **20** older than 90; **69** idle (no update) for over 30 days | `gh issue list --state open` |
| HY4 | **48** unassigned, **29** unlabelled | same |
| HY5 | **0** missed since the policy took effect (2026-10-26). Two outside issues from before it are recorded as missed and do not count: #275, #542. Last run 2026-12-25: success | `triage-sla.yml` run 51774222936 |
| HY6 | **42** at the 2026-12-23 sweep, of which 6 were closed as done (#2219 was closed before the sweep and counts as the 6th); the rest have a comment with the merged PR or remaining scope. On 2026-12-28, 7 more were closed by hand after their PRs merged into `dev` (#2457, #1621, #2611, #2487, #2475, #2001, #2489). **Not measured automatically**: no script counts it yet | #2669 item 3 |
| HY7 | **13** at `dev` (6 "known bug", 7 "known failure"). By tag: v1.18.0 **0**, v1.19.0 **6**, v1.20.0 **6**, v1.21.0 **13**. The count rises because the new fuzz and fault suites keep finding defects, not because fixes are missing; none has been burned down yet | `git grep '#[ignore = "known ...'` at each tag |
| HY8 | **13**, the same entries: 6 from fault injection (5 in `tests/failpoint_recovery.rs` and `tests/corrupt_files_give_typed_errors.rs`, 1 in `tests/net_fault_simulation.rs`) and 7 from fuzzing (5 in `tests/fuzz_properties.rs`, 1 in `tests/cypher_tlp_norec.rs`, 1 Miri in `soundness/miri/tests/encryption.rs`). Both tracking issues, #2206 and #2208, are **closed**, so no open issue tracks these defects. #2775 is to give each one an open issue named in the attribute (`#[ignore = "known bug #NNNN: ..."]`); the tests are not changed here O1 (`cypher_tlp_norec.rs`) may be fixed by #2595; not checked | test sources; `gh issue view 2206 2208` |
| HY9 | GitHub release **v1.21.0** (2026-12-22). At v1.21.0: `samyama-gpu`, `samyama-graph-algorithms`, `samyama-optimization` (crates.io), `samyama` (PyPI), `samyama-sdk` (npm), `ghcr.io/samyama-ai/samyama-graph:1.21.0`. **At 1.14.0 on crates.io (2026-11-03): `samyama`, `samyama-sdk`, `samyama-cli`, `samyama-convert`**, seven releases behind. Cause: `publish-crate` returns 403 for `samyama`, and the three after it are never tried (v1.21.0 release notes) | crates.io, PyPI, npm APIs; GHCR tag list |
| HY10 | `main` **1.21.0**, `dev` **1.20.0** (main to dev back-merge after v1.21.0 not yet done) | `Cargo.toml` on both branches |
| HY11 | **not measured yet** — collected by #2774 from the next release | — |
| HY12 | **not measured yet** — collected by #2774 from the next release | — |

Not measured yet for pillar 3:

- **HY6 automatically.** Today's value is the 23 Dec manual sweep.
- **HY11 and HY12.** Both are defined over a release cycle; #2774 records them
  from the next release on.
- **DAST escapes other than the HY8 entries.** The `api-fuzz` job (Schemathesis
  over the HTTP routes) and `tls-scan` block a merge, so their failures do not
  reach `dev`. Defects they found and that were filed as issues are not
  labelled in a way that can be counted.
- **Issue resolution time (closed issues).** Only open-issue age is recorded
  here.

## Automated collection

Implemented in PR #2774 (not merged yet).

- One script, `scripts/release_metrics.py`, writes `release-metrics-ledger.yaml`
  with three sections (runtime, build, hygiene). Each entry has the metric ID,
  value, unit, source command, target, gate status, release and commit.
- It runs on every release from `tag-release.yml` after the tag is made, and
  attaches the ledger to the GitHub release. Re-running it for an older tag
  must give the same hygiene values for that tag where the source is in git.
- Pillar 1: reads `RELEASE-GATE.json` from the `release-gate` commit the tag
  used (R1) and the `instruction-counts` result of the release PR (R3; only a
  `success` conclusion is a pass, a skipped or unfinished check is
  **not measured**). R2 and R4-R16 come from `RUNTIME-ENVELOPE.json`, which a
  full measurement publishes on the same `release-gate` branch (`run_id`,
  `engine_commit`, `host`, `measured_at`, and a value and unit per metric):
  the newest one whose `engine_commit` is in the tag's history. If it measured
  an older release, the ledger marks it **stale** instead of carrying the old
  value as new; if there is none, the metric is **not measured**.
- No token for another host is needed: the workflow does not read the Gitea
  benchmarks repository. Until a full measurement publishes its envelope, the
  pillar 1 baseline above is updated by hand from `SCORECARD.json`.
- Pillar 3: HY1-HY5 from the GitHub API, HY7-HY8 from `git grep` at the tag,
  HY9 from crates.io, PyPI, npm and GHCR, HY10 from both branches' `Cargo.toml`,
  HY11 and HY12 from the Actions runs API and first-parent history over the
  release cycle. HY6 from the #2672 workflow's output once that merges.
- Pillar 2: Kalyan adds the build section to the same ledger.

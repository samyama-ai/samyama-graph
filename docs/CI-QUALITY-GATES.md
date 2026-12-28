# CI quality gates: what blocks a merge and what only reports

Introduced in #2205. `ci-ok` is the one required check on a pull request; a job
**blocks** if it is in `ci-ok`'s `needs`, and **reports** if it is listed in
`UNGATED` in `tests/ci_gate_enumeration.rs` with the reason it does not gate.
That test fails on a job that is in neither list, so this table cannot quietly
fall behind `ci.yml` in that respect.

| Job | What it measures | Blocks? |
|---|---|---|
| `test` | The workspace suite under `cargo nextest run --profile ci`, then `cargo test --doc` | **blocks** |
| `platforms` | The same on macOS and Windows | **blocks** (runs on PRs into `main`, on PRs into `dev` that touch a platform-sensitive path -- persistence, snapshots, the storage layer, the vector files, the manifests -- and when `ci.yml` changes. Not in the merge queue: GitHub-hosted macOS arm64 is often unavailable, and a runner that is never assigned must not evict a pull request that passed, #2698) |
| `semver` | `cargo-semver-checks` on samyama-sdk, samyama-graph-algorithms, samyama-optimization, samyama-gpu (default features; the `gpu`/`cuda`-gated API is not compared) against the base commit, as a minor release | **blocks**, unless the PR has the `breaking-change` label |
| `openapi-breaking` | `oasdiff breaking` on `openapi/openapi.yaml` against the base commit's copy | **blocks**, unless the PR has the `breaking-change` label |
| `coverage` | Diff coverage: the share of changed lines any test executes (`cargo llvm-cov nextest` + diff-cover) | reports, in the job summary |
| `mutants` | `cargo-mutants --in-diff`: mutants in the changed code that no unit test catches | reports, in the job summary |
| `sonarqube` | SonarQube analysis on the organisation's own server (coverage, clippy findings, duplication) | reports; on a push only, never a pull request; skipped without `SONAR_TOKEN` and `SONAR_HOST_URL` |
| nightly `stress` | The whole suite repeated for two hours under nextest, no retries (#2120) | nightly only; never on a PR |

## The test runner: cargo-nextest

`.config/nextest.toml` sets the profiles. What matters to someone writing a test:

- **Each test is its own process**, and test binaries run concurrently. A test
  cannot rely on another test's leftover state, and two tests in *different*
  binaries cannot share a fixed file path or port. Use `tempfile`, a path with
  `std::process::id()` in it, and port `0`.
- **No retries.** `retries = 0` and `flaky-result = "fail"` in every profile. A
  test that fails one run in ten is a bug to find; the nightly stress run exists
  to find it before a pull request does.
- **Slow and hung tests are named.** A test is reported slow at 60 s and killed
  at 600 s, so a hang reports which test hung instead of timing the job out.
- **Doctests do not run under nextest**; `cargo test --doc --workspace` is a
  separate step of the same job.
- A JUnit report (`target/nextest/ci/junit.xml`) is uploaded per platform as
  `junit-<os>`.

## Breaking changes: `semver` and `openapi-breaking`

Both compare the pull request with the commit it is based on, not with the last
release: a break is caught in the pull request that makes it. An intended break
is acknowledged by adding the **`breaking-change`** label and re-running the
failed job; `scripts/ci_breaking_change_ack.sh` reads the label when the job
runs. [VERSIONING.md](./VERSIONING.md) says which release a break may ship in.

`semver` runs on Rust 1.99.0 rather than `stable`: cargo-semver-checks reads
rustdoc's JSON output, whose format moves with the compiler, and the pinned
0.51.0 is known to support 1.99. Move both together.

`semver` has to build the base commit too. If `dev` itself does not compile, a
crate is skipped with a warning, and only when the pull request compiles it and
the base fails with a compiler error (`scripts/ci_semver.sh`). Otherwise the
pull request that repairs `dev` could not merge.

## The report-only signals

**Diff coverage** is the share of the lines a pull request adds or changes that
some test executes. It is reported with no threshold. Executed is not tested —
which is what the next signal is for.

**Mutation testing** changes the new code (a `>` to `>=`, a body to
`Default::default()`) and asks whether any test fails. It is bounded so that it
fits in a pull request, and both bounds make its output a list of prompts, not
a verdict:

- at most 30 mutants are tested; a larger set is sampled round-robin across the
  changed files, and the summary says how many there were;
- each mutant is tested against its crate's **unit** tests only (`--lib`), not
  the ~550 integration-test binaries. A "missed" mutant may be caught by an
  integration test.

**SonarQube** adds clippy findings and duplication, judged by a quality gate
configured on the server, not in this repository.

It does **not** judge new code on a pull request, and cannot be made to. The
server is a **Community Build**, which has no pull-request and no branch
analysis: `GET /api/features/list` returns an empty list and the edition reads
`community`. Two things follow, and they are the reason the job runs on a push
only (#2454):

- the scanner auto-detects a pull request from the Actions environment and sets
  `sonar.pullrequest.*`, which a Community Build refuses;
- were it not refused, each scan would overwrite the project's one analysed
  branch, so the dashboard would show whichever pull request scanned last.

So the new-code-on-a-pull-request gate #2205 set out to add is not available
here. What is available is a periodic measurement of one branch. Getting the
pull-request gate back means either SonarQube Cloud or an edition above
Community, both of which are purchasing decisions rather than configuration.

## Maintainer setup

None of this needs anything to pass today. To turn SonarQube on:

1. Add a repository secret **`SONAR_HOST_URL`** holding the server's address.
   It lives in a secret rather than in `sonar-project.properties` because this
   repository is public.
2. Add a repository secret **`SONAR_TOKEN`** for that server. Until **both**
   exist the job is skipped, as it is on every pull request from a fork. A
   token for SonarQube Cloud is not a token for this server and the reverse
   also holds: the mismatch is a 403 on the scanner's first call.
3. Make sure `sonar.projectKey` in `sonar-project.properties` matches the
   project on the server. The first scan creates a key that does not exist,
   but only with a token that may create projects; an analysis-only token
   cannot, and an analysis-only token cannot tell you whether the project
   exists either -- it gets the same answer for "no such project" and "no
   permission to see it".
4. Set `sonar.projectVersion` from the newest release tag if the "previous
   version" new-code period is wanted. Nothing sets it today, so "new code"
   means everything since the first analysis.
5. Do **not** add the quality gate to branch protection. On a Community Build
   there is no pull-request check to require, and `ci-ok` does not wait for
   this job by design.

And for the breaking-change gates: create a **`breaking-change`** label.

## Not done yet

- Diff coverage and mutation testing do not gate. Each becomes a gate, if it
  does, by a diff that moves it from `UNGATED` into `ci-ok`'s needs.
- Coverage covers the Rust workspace only; the Python and TypeScript SDKs'
  tests are not measured.
- The Python and TypeScript SDKs' public signatures are not compared with the
  base; `semver` covers the Rust crates.
- `semver` compares the default-feature API only: enabling `cuda` needs a CUDA
  toolkit (`nvcc`) the runner does not have, so the `gpu`/`cuda`-gated API of
  samyama-graph-algorithms and samyama-gpu is not compared.
- `semver` and `openapi-breaking` compare with the base commit, not with the
  last released tag, so a sequence of individually-acknowledged breaks is not
  summarised anywhere but the labels.

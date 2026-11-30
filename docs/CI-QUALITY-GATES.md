# CI quality gates: what blocks a merge and what only reports

Introduced in #2205. `ci-ok` is the one required check on a pull request; a job
**blocks** if it is in `ci-ok`'s `needs`, and **reports** if it is listed in
`UNGATED` in `tests/ci_gate_enumeration.rs` with the reason it does not gate.
That test fails on a job that is in neither list, so this table cannot quietly
fall behind `ci.yml` in that respect.

| Job | What it measures | Blocks? |
|---|---|---|
| `test` | The workspace suite under `cargo nextest run --profile ci`, then `cargo test --doc` | **blocks** |
| `platforms` | The same on macOS and Windows | **blocks** (runs on PRs into `main`, and when `ci.yml` changes) |
| `semver` | `cargo-semver-checks` on samyama-sdk, samyama-graph-algorithms, samyama-optimization, samyama-gpu (default features; the `gpu`/`cuda`-gated API is not compared) against the base commit, as a minor release | **blocks**, unless the PR has the `breaking-change` label |
| `openapi-breaking` | `oasdiff breaking` on `openapi/openapi.yaml` against the base commit's copy | **blocks**, unless the PR has the `breaking-change` label |
| `coverage` | Diff coverage: the share of changed lines any test executes (`cargo llvm-cov nextest` + diff-cover) | reports, in the job summary |
| `mutants` | `cargo-mutants --in-diff`: mutants in the changed code that no unit test catches | reports, in the job summary |
| `sonarcloud` | SonarCloud's New-Code analysis (coverage, clippy findings, duplication) | reports; skipped without a `SONAR_TOKEN` |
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

**SonarCloud** adds clippy findings and duplication on new code, judged by a
quality gate configured in SonarCloud, not in this repository.

## Maintainer setup

None of this needs anything to pass today. To turn SonarCloud on:

1. Import `samyama-ai/samyama-graph` at sonarcloud.io under the `samyama-ai`
   organisation. If the project key it proposes is not
   `samyama-ai_samyama-graph`, change `sonar.projectKey` (and
   `sonar.organization`) in `sonar-project.properties`.
2. In the project's settings, **turn off Automatic Analysis**: the `sonarcloud`
   job is CI-based analysis, and SonarCloud refuses to run both.
3. Add a repository secret **`SONAR_TOKEN`** (a SonarCloud token for the
   project). Until it exists the job is skipped, as it is on every pull request
   from a fork.
4. Set the **New Code** definition to "previous version" or "reference branch:
   dev", and a quality gate on new code — the intended one is: coverage ≥ 80%,
   duplication < 3%, no new blocker or critical issues.
5. Optionally, require SonarCloud's own check in branch protection. `ci-ok`
   does not wait for it.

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

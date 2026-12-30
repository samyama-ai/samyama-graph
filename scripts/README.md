# Repository scripts

This directory holds the checks used by CI and release workflows, local
verification tools, and dataset helpers. The automated scripts are called from
`.github/workflows/ci.yml`, `.github/workflows/nightly.yml`,
`.github/workflows/tag-release.yml`, `.github/workflows/verify-release.yml`,
`.github/workflows/triage-sla.yml`, `.github/workflows/adoption-report.yml`, and
`.github/workflows/release-metrics.yml`.

## Automated checks

| Script | What it checks | Typical invocation |
|---|---|---|
| `api_stability.py` | Replays the recorded HTTP request/response contract and fails if it changes. CI runs `--check`; changing the contract requires an intentional re-record. | `python3 scripts/api_stability.py --check` |
| `check_dockerfile_rust_pin.py` | Checks that the Rust version pinned by the Dockerfile satisfies the resolved dependencies. | `python3 scripts/check_dockerfile_rust_pin.py` |
| `ci_breaking_change_ack.sh` | Run by the `semver` and `openapi-breaking` CI jobs after they find a breaking change: passes only if the pull request has the `breaking-change` label, read through the API so a re-run sees a label added later (#2205). | CI only (`PR`, `GH_TOKEN` and `GITHUB_REPOSITORY` set) |
| `check_lint_ratchet.sh` | Prevents the Clippy warning count from exceeding its configured ceiling. | `scripts/check_lint_ratchet.sh 796` |
| `check_thread_determinism.sh` | Compares openCypher TCK results across thread counts. CI supplies the TCK feature directory. | `scripts/check_thread_determinism.sh /path/to/tck/features` |
| `adoption_report.py` | Records stars, forks and open issues from GitHub and downloads from crates.io, PyPI and npm for this repository, so growth shows as movement (DX-14, #1788). Package names come from the repo's manifests; a source that cannot be read is reported as unavailable or not published, never as 0. `--previous` adds the change in running totals since an earlier `--json` report, and `--render` prints a saved `--json` report as the table without fetching. `adoption-report.yml` runs it monthly and keeps each report for the next month's comparison. Needs no engine; `GITHUB_TOKEN` is optional. | `python3 scripts/adoption_report.py --json --out report.json` |
| `test_adoption_report.py` | Tests the adoption report offline, with fake responses and a throwaway local server. | `python3 scripts/test_adoption_report.py` |
| `snapshot_property_audit.py` | Reports, for every node label and edge type in a `.sgsnap`, how many records carry each property, how many are empty and how many distinct values there are, and flags columns that are always empty, constant, or hold only a few values (#1815). It reads the file directly, needs no engine, and exits 2 on a snapshot it cannot fully read (truncated, unknown record type, missing fields). | `python3 scripts/snapshot_property_audit.py football.sgsnap --flagged-only` |
| `test_snapshot_property_audit.py` | Tests the property audit against snapshots built to have the defects it exists to find. | `python3 scripts/test_snapshot_property_audit.py` |
| `kg_schema_diagram.py` | Writes a KG repository's schema diagram into its README between `<!-- schema:begin -->` and `<!-- schema:end -->` under `## Schema` (KG-02, #1754). The diagram is `samyama schema <snapshot>`'s output, so it carries the measured count of every label and relationship; the script only finds the snapshot (`--snapshot`, the one `.sgsnap` in the repo, or the README's `.sgsnap` URL), runs the engine and places the block. A comment line above the diagram records the command, engine version, snapshot SHA-256 and date. Over 40 relationships the diagram goes to `docs/schema.md` and the README links to it. `--check` exits 1 when the block is missing or differs from a fresh run (the date and engine version are ignored), for a KG repository's CI. The engine version is stated with `--engine-version`, because the server binary has no flag that prints it and exits. | `python3 scripts/kg_schema_diagram.py ../pathways-kg --engine-version 1.20.0 [--check]` |
| `test_kg_schema_diagram.py` | Tests the schema-diagram writer offline, with the engine replaced by a fake: placement, re-runs, `--check`, the `docs/schema.md` split, and which snapshot it picks. | `python3 scripts/test_kg_schema_diagram.py` |
| `test_check_release_gate.py` | Tests the release-gate validator. | `python3 scripts/test_check_release_gate.py` |
| `check_release_gate.py` | Blocks a release tag when its CH-REGRESS verdict is missing, stale, red, or does not cover the commit being tagged. | `python3 scripts/check_release_gate.py RELEASE-GATE.json --commit SHA` |
| `verify_release.py` | Checks every attested artifact of a release (tarballs, `.deb`, `.rpm`, source SBOM, CBOM, the GHCR image and its SBOM, the crates on crates.io) against the release policy: signer workflow, the tag's commit, a GitHub-hosted runner (#2198), and for the installable files a release-gate attestation that says the release passed (#2513). A crate crates.io does not have at that version is reported, not failed. `verify-release.yml` runs it after every publish. Needs `gh`. | `python3 scripts/verify_release.py --version 1.19.0 --only image` |
| `test_verify_release.py` | Tests the release verifier offline, with `gh`, `curl` and crates.io replaced by fakes. | `python3 scripts/test_verify_release.py` |
| `sbom_diff.py` | Reports the packages added, removed and changed version between two SPDX SBOMs, keyed by ecosystem and name, duplicates collapsed. `verify-release.yml` runs it against the previous release. | `python3 scripts/sbom_diff.py old.spdx.json new.spdx.json` |
| `test_sbom_diff.py` | Tests the SBOM diff on synthetic documents. | `python3 scripts/test_sbom_diff.py` |
| `cbom.py` | The cryptography gate and the CycloneDX 1.6 CBOM (#2459), both from `crypto-policy.toml` and `cargo metadata`. `check` fails on MD5, SHA-1 or software RSA in the shipped graph without a waiver, on rustls or rustls-webpki off aws-lc-rs, and on a cryptographic crate the policy does not describe (the `supply-chain` job runs it); `generate` writes `cbom.cyclonedx.json` (`tag-release.yml` attests and attaches it); `validate` checks it against the CycloneDX 1.6 schema and needs `cyclonedx-python-lib[json-validation]`. | `python3 scripts/cbom.py check` |
| `test_cbom.py` | Tests the cryptography gate and the CBOM on synthetic dependency graphs. | `python3 scripts/test_cbom.py` |
| `release_gate_predicate.py` | Builds the release-gate in-toto predicate: the CH-REGRESS verdict `check_release_gate.py` accepted, and the release PR's `ci-ok` run. Refuses (exit 1) when either is missing or not passing. `tag-release.yml` runs it before pushing the tag and signs the result over the release files (#2513). Needs `gh`. | `python3 scripts/release_gate_predicate.py --version 1.19.0 --commit SHA --verdict RELEASE-GATE.json --gate-commit SHA -o p.json` |
| `test_release_gate_predicate.py` | Tests the predicate builder offline, with `gh` replaced by a fake. | `python3 scripts/test_release_gate_predicate.py` |
| `triage_sla.py` | Reports the first-response time of every issue opened from outside the maintainer team, and fails if one opened since `SUPPORT.md` was published waited more than 2 business days. `triage-sla.yml` runs it on weekdays; it needs a token. | `GITHUB_TOKEN=$(gh auth token) python3 scripts/triage_sla.py` |
| `test_triage_sla.py` | Tests the triage-SLA rules offline: business days, explained responses, and delayed policy publication through a merge. | `python3 scripts/test_triage_sla.py` |
| `release_metrics.py` | Writes one release's quality-metrics ledger entry (`release-metrics-ledger.yaml`) for the Runtime (R1-R16) and Hygiene (HY1-HY12) metrics defined in `docs/QUALITY-METRICS-TRIFECTA.md`, with Build/CI/SAST (B1-B12) as a stub for its owner (#2669). Each metric names its source and a status: a value that was not read is `null` with `not_measured`, `error` or `skipped` and a reason, never a guess; a runtime figure from an older release is `stale`. Reads the CH-REGRESS verdict (`RELEASE-GATE.json`, R1) and the runtime envelope (`RUNTIME-ENVELOPE.json`: `run_id`, `engine_commit`, `host`, `measured_at`, `metrics` keyed R2 and R4-R16, each `{value, unit}`; the shape is in the script's docstring) from the `release-gate` branch, taking the newest whose `engine_commit` is in the tag's history; an envelope of an older release is `stale`, none is `not_measured`. R3 is `ok` only when `instruction-counts` concluded `success`. It also reads known-defect `#[ignore]` attributes with `git grep` at the tag, the GitHub API (branches, PRs, issues, triage SLA, the release PR's `instruction-counts`, dev's push and merge-queue `ci.yml` runs for dev red time (HY11) and unguarded merges (HY12)), and crates.io, PyPI, npm and GHCR. `release-metrics.yml` runs it after every release (from `tag-release.yml`) and attaches the ledger; a source that is down is recorded, not failed. `--offline` reads git only. | `GH_TOKEN=$(gh auth token) python3 scripts/release_metrics.py --tag v1.21.0 --check` |
| `test_release_metrics.py` | Tests the ledger offline, against a throwaway git repository and fake HTTP answers. | `python3 scripts/test_release_metrics.py` |
| `verify-sweep.sh` | Runs tests, examples, benchmarks, and case studies, recording a result for each. The nightly workflow runs it. | `scripts/verify-sweep.sh --only tests` |

The full sweep accepts `--provision`, `--out DIR`, `--jobs N`, and repeatable
`--only` stages (`tests`, `examples`, `benches`, `casestudies`). See
`scripts/verify-sweep.sh --help` for the current options. It treats an example
that reports missing input and an unpublished case-study snapshot as skips;
panics and failed checks remain failures.

The API corpus lives at
[`tests/fixtures/api_corpus/corpus.json`](../tests/fixtures/api_corpus/corpus.json).
To update it, use `--record --i-am-changing-the-contract` and include the
contract change in the commit message.

## Local verification

### `coverage.sh`

Runs workspace tests under `cargo-llvm-cov` (excluding `samyama-python`) and
writes reports under `coverage/`. If `cargo-llvm-cov` is missing, the script
installs it; it also requests the `llvm-tools-preview` Rust component.

```sh
scripts/coverage.sh              # HTML report; opens it on macOS
scripts/coverage.sh --summary    # terminal summary
scripts/coverage.sh --json       # coverage/coverage.json
scripts/coverage.sh --lcov       # coverage/lcov.info
```

### Other local tools

| Script | What it does | Typical invocation |
|---|---|---|
| `regression-test.sh` | Runs the broader regression sequence: tests, feature checks, example and benchmark builds, GPU smoke runs where available, Clippy, and formatting. `--quick` skips the longer stages. | `scripts/regression-test.sh --quick` |
| `crash_consistency.py` | Force-kills the server during writes, restarts it, and reports whether acknowledged data survived consistently. This is a process-level probe, not an in-process unit test. | `python3 scripts/crash_consistency.py --cycles 50 --json out.json` |
| `lazyfs_power_loss.py` | Runs the server on a LazyFS mount, then SIGKILLs it and discards every unsynced byte (a power cut), restarts it and checks that every write acknowledged under `SAMYAMA_FSYNC=1` survived. Linux and FUSE 3 only; the nightly runs it. See `docs/FAULT-INJECTION.md`. | `python3 scripts/lazyfs_power_loss.py --lazyfs ~/lazyfs --binary target/debug/samyama --cycles 25` |
| `run_all_examples.sh` | Starts a local server and runs the example demos interactively or with `--batch`; `--port N` changes the server port. It clears its named demo data directories between examples. | `scripts/run_all_examples.sh --batch` |

### Live comparisons

| Script | What it does | Typical invocation |
|---|---|---|
| `falkordb_corpus_run.py` | Runs `tests/fixtures/compat/falkordb-idioms.cypher` on a FalkorDB and a Samyama server and reports how many idioms run on each, with every failure's error. Produces the "actually runs" figure in `docs/MIGRATING-FROM-FALKORDB.md`. Needs Docker and a fresh dedicated `--ephemeral` Samyama server for each run; existing data or schema is refused before setup. The docstring has the server commands. | `python3 scripts/falkordb_corpus_run.py --falkordb 6391 --samyama 6392 --import-dir /tmp/fk-import` |

## Dataset helpers

| Script | Data |
|---|---|
| `download_ldbc_snb.sh` | Downloads and extracts LDBC SNB Interactive SF1 data used by the loader and SNB benchmarks. |
| `download_finbench.sh` | Generates the synthetic LDBC FinBench files through the FinBench loader. |
| `download_graphalytics.sh` | Downloads LDBC Graphalytics datasets: the two example graphs by default, or every listed graph of an LDBC size class with `--size 2XS`, `XS`, `S`, `M` or `all`. The class archives require `zstd`. |
| `download_ann_datasets.py` | Downloads ann-benchmarks HDF5 datasets (SIFT-1M, GIST-1M, GloVe-100, DEEP) and converts each to the `base.fvecs`/`query.fvecs`/`groundtruth.ivecs`/`metric.txt` directory `ann_benchmark --dataset` reads; `--convert FILE` converts a local HDF5 file. Needs `numpy` and `h5py`. |
| `prepare_beir_datasets.py` | Downloads BEIR datasets (NFCorpus, SciFact, FiQA, TREC-COVID, NQ, MS MARCO) for `retrieval_quality_benchmark --dataset` and embeds corpus and queries with one sentence-transformers model into `dense/` (`.fvecs` plus id files); `--no-embed` downloads only. Embedding needs `numpy` and `sentence-transformers`. |

## Requirements

The shell scripts require Bash. Python tools use the Python 3 standard library;
checks that build or run Samyama need the repository's Rust toolchain. `download_ann_datasets.py`
is the exception: it needs `numpy` and `h5py`; so is `prepare_beir_datasets.py`, whose embedding step needs `numpy` and `sentence-transformers`. Dataset
helpers need network access; the Graphalytics S-size download also needs
`zstd`. Coverage installs `cargo-llvm-cov` if needed.

Corpus runner preflight regressions: `python3 -m unittest discover -s scripts -p test_falkordb_corpus_run.py`.

The `triage SLA role lookup (workflow token)` CI job also checks the role API
with the same read permissions as the scheduled SLA workflow. Its read-only
fixtures default to maintainer `Raghuvarma905` and outside user `octocat`.
If their roles change, update repository variables `TRIAGE_SLA_MAINTAINER` and
`TRIAGE_SLA_OUTSIDE_USER`. The token stays in the environment and is never printed.

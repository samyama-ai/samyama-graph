# Samyama Graph Contributor Getting Started

Choose a first contribution, set up the repository, validate your change, and
open your first pull request in four steps. This page is the short path; the
full rules are in [`CONTRIBUTING.md`](../../../CONTRIBUTING.md).

## Prerequisites

| You are changing | You need |
|---|---|
| Documentation only (`docs/`, `README.md`, examples text) | A GitHub account and Git. **No Rust build and no API key** |
| Rust code (engine, SDK, CLI, tests) | Also Rust 1.90+ and the native build tools below |

**Native build tools** (RocksDB and `zstd-sys` need a C++ compiler and libclang;
without libclang the build fails part-way with `'stddef.h' file not found`):

| OS | Command |
|---|---|
| Ubuntu / Debian | `sudo apt-get install -y build-essential cmake pkg-config libssl-dev clang libclang-dev` |
| Fedora / RHEL | `sudo dnf install -y gcc gcc-c++ cmake pkgconf-pkg-config openssl-devel clang clang-devel` |
| macOS | `xcode-select --install` |
| Windows | Visual Studio Build Tools (C++ workload) and LLVM (`winget install LLVM.LLVM`) |

Install Rust with [rustup](https://rustup.rs).

## Repository structure

| Directory | Purpose |
|---|---|
| `src/` | Core graph engine: storage, Cypher query engine, RESP and HTTP servers, persistence |
| `crates/` | Workspace crates: `samyama-sdk` (Rust SDK), `samyama-cli`, graph algorithms, optimization, GPU, converters |
| `sdk/` | Python and TypeScript SDKs |
| `tests/` | Rust test suites; `tests/integration/` has Python tests that need a running server |
| `examples/` | Demos and dataset loaders (`cargo run --example <name>`) |
| `benches/` | Benchmarks |
| `docs/` | Documentation, including these Getting Started guides |
| `openapi/` | The REST API specification |

The full map is in [CONTRIBUTING.md — Project Layout](../../../CONTRIBUTING.md#project-layout).

## Step 1: Choose a contribution and set up the repository

1. Open the [issue tracker](https://github.com/samyama-ai/samyama-graph/issues)
   and look at the
   [`good first issue`](https://github.com/samyama-ai/samyama-graph/labels/good%20first%20issue)
   and [`documentation`](https://github.com/samyama-ai/samyama-graph/labels/documentation)
   labels, or propose a small change of your own.
2. Comment on the issue to say you are working on it, so two people do not do
   the same work. For a larger change, open an issue first and discuss it.
3. [Fork the repository](https://github.com/samyama-ai/samyama-graph/fork),
   then clone your fork:

```bash
git clone https://github.com/<your-github-username>/samyama-graph.git
cd samyama-graph
git remote add upstream https://github.com/samyama-ai/samyama-graph.git
git fetch upstream
```

Replace `<your-github-username>` with your GitHub username.

Create a topic branch from **`upstream/dev`** — all contributor pull requests
go to `dev`, not `main`:

```bash
git switch -c docs/clarify-quickstart upstream/dev
```

Name the branch with a prefix: `fix/`, `feat/`, `docs/`, `test/` or
`refactor/`. (`promote/`, `release/` and `hotfix/` are for maintainers.)

## Step 2: Build and verify the development environment

**Documentation-only change:** skip this step.

**Rust change:** from the repository root:

```bash
rustc --version
cargo --version
cargo build
```

`rustc` must be 1.90 or later. The first build takes several minutes.

## Step 3: Make and validate your first contribution

- Keep the change to the one issue you chose.
- Add or update tests when you change behaviour.
- Update the documentation when behaviour changes.
- Do not reformat files you are not otherwise changing.

**Checks to run before you push:**

| Change | Run locally | What the pull request checks |
|---|---|---|
| Documentation only | Nothing required. Preview the Markdown on GitHub | `docs-gate` parses every ` ```cypher ` block in the changed docs |
| Rust code | `cargo test --workspace` and `cargo test --doc --workspace` | The full suite under `cargo nextest`, doctests, and more |

To run exactly what the pull request runs:

```bash
cargo install cargo-nextest --locked                        # once
cargo nextest run --workspace --no-fail-fast --profile ci
cargo test --doc --workspace
```

Which checks block a merge and which only report:

| Check | Blocks the merge? |
|---|---|
| `ci-ok` (waits for every suite in `ci.yml`) | **Yes** — the one required check |
| Clippy warning count (`LINT-RATCHET`) | **Yes** — your change must not add clippy warnings |
| Public API breaks (`semver`, `openapi-breaking`) | **Yes**, unless a maintainer adds the `breaking-change` label |
| `cargo fmt --check`, `cargo clippy -D warnings` | No — the tree has known format and lint debt (#487) |
| Diff coverage, mutation testing, SonarQube | No — report only |

Details: [docs/CI-QUALITY-GATES.md](../../CI-QUALITY-GATES.md).

**When `dev` moves:** you do not need to update your branch; the merge queue
tests your change against the latest `dev`. Do **not** merge `dev` into your
branch. If GitHub reports a conflict, rebase onto `upstream/dev`:

```bash
git fetch upstream
git rebase upstream/dev
git push --force-with-lease
```

Review your changes:

```bash
git status
git diff
```

## Step 4: Commit and open your first pull request

Commit with a [Conventional Commits](https://www.conventionalcommits.org/)
message, `<type>(<scope>): <summary>`, where type is `feat`, `fix`, `docs`,
`test`, `refactor`, `chore` or `ci`:

```bash
git add README.md
git commit -m "docs(quickstart): clarify getting started instructions"
git push -u origin docs/clarify-quickstart
```

Open a pull request from your fork. **Change the base branch from `main` to
`dev`** — GitHub selects `main` by default, and CI rejects feature, fix, docs,
test and refactor pull requests into `main`.

In the description, include:

- What changed, in a short summary.
- Why, and the issue number: `For #123` or `Closes #123` (`Closes` closes the
  issue when the change is released to `main`).
- How you tested it, and the result.

Check that **Files changed** shows only your files, wait for `ci-ok` to pass,
and answer review comments by pushing more commits to the same branch. A
maintainer ([CODEOWNERS](../../../CODEOWNERS)) reviews and merges it.

**Expected outcome:** a focused pull request into `dev`, linked to its issue
and ready for review.

## Questions and setup problems

- Questions and help: the
  [Samyama OSS community chat](https://chat.whatsapp.com/Jjjkb3uWRDi1YMdfffaD9d).
- A setup step that fails: open a
  [bug report](https://github.com/samyama-ai/samyama-graph/issues/new?template=bug_report.md)
  with your OS, `rustc --version` and the full error.
- Documentation: [the Samyama Graph book](https://graph.samyama.cloud/book/).

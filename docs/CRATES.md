# The crates

The workspace is ten crates. Each can be built and used on its own, the
dependency graph between them has no cycles -- dev-dependencies included -- and
all of them state the same minimum supported Rust version (API-11, #1757).

## What each crate is

| Crate | Path | What it is | Published |
|---|---|---|---|
| `samyama` | `.` | The engine: storage, Cypher, the RESP and HTTP servers, the `samyama` binary | crates.io |
| `samyama-graph-algorithms` | `crates/samyama-graph-algorithms` | Graph algorithms over a plain adjacency view, with no engine dependency | crates.io |
| `samyama-optimization` | `crates/samyama-optimization` | The metaheuristic and multi-objective solvers | crates.io |
| `samyama-gpu` | `crates/samyama-gpu` | GPU kernels the algorithms dispatch to | crates.io |
| `samyama-sdk` | `crates/samyama-sdk` | Rust client: `EmbeddedClient` in-process, `RemoteClient` over HTTP | crates.io |
| `samyama-convert` | `crates/samyama-convert` | Graph format conversion to and from `.sgsnap` | crates.io |
| `samyama-cli` | `crates/samyama-cli` | Command-line client | crates.io |
| `samyama-observability` | `crates/samyama-observability` | Traces, metrics, Kubernetes objects and alerts as a graph, with no engine dependency | crates.io |
| `samyama-wasm` | `crates/samyama-wasm` | The read-only engine for a browser tab, through `wasm-bindgen` | never (`publish = false`) |
| `samyama-examples` | `crates/samyama-examples` | Examples, dataset loaders, benches and tests that drive the engine through the SDK | never (`publish = false`) |

`sdk/python` is a separate Cargo workspace (excluded from this one) that wraps
`samyama-sdk` for Python.

## How they depend on each other

```mermaid
graph TD
    gpu[samyama-gpu]
    algo[samyama-graph-algorithms] --> gpu
    opt[samyama-optimization]
    engine[samyama] --> algo
    engine --> opt
    engine --> gpu
    sdk[samyama-sdk] --> engine
    sdk --> algo
    sdk --> opt
    convert[samyama-convert] --> engine
    wasm[samyama-wasm] --> engine
    cli[samyama-cli] --> engine
    cli --> sdk
    examples[samyama-examples] -. dev .-> engine
    examples -. dev .-> sdk
```

Solid edges are normal dependencies; dotted ones are dev-dependencies.
`cargo metadata --no-deps` is the source; `tests/workspace_has_no_dependency_cycles.rs`
reads it and fails on any cycle.

### Why `samyama-examples` exists

The engine's examples, loaders and LDBC/FinBench benches drive it through
`samyama-sdk`, so the engine crate used to have the SDK as a dev-dependency
while the SDK depends on the engine. Cargo builds such a loop, but neither
crate in it can be released on its own: publishing either first needs the other
on crates.io already. Publishing worked around it -- `cargo publish` drops a
dev-dependency that has only a `path`, so the loop never reached crates.io --
but the loop was still in the workspace's graph, and one `version = ` added to
that line would have made the two crates unpublishable. Those 68 programs -- 55 examples, 6 benches, 7 tests and
their helpers -- now live in `crates/samyama-examples`, which nothing depends on
and which is never published. Everything that uses only the engine stays in the
engine crate's own `examples/`, `benches/` and `tests/`.

The workspace lists `samyama-examples` in `default-members`, so nothing about
running them changed. From the repository root:

```bash
cargo run --release --example cricket_loader -- --data-dir ...
cargo bench --bench ldbc_benchmark -- --data-dir ...
```

find the target wherever it lives. Two helpers are shared with programs that
stayed in the engine crate (`benches/common/bench_setup.rs` and
`benches/ldbc_common/params.rs`); they stay there, and the moved programs include
them by path, so there is still one copy of each.

**Where to put a new program:** in the engine crate if it uses only `samyama`;
in `crates/samyama-examples` if it uses `samyama-sdk`. A program in the engine
crate that imports the SDK fails to compile, because the dependency is no longer
there.

## Minimum supported Rust version

**Rust 1.90**, stated as `rust-version` in `[workspace.package]` and inherited by
every crate, so Cargo refuses an older compiler with the version it needs rather
than failing inside a dependency.

How it was measured, not chosen:

- **The floor:** the dependencies. `roaring` 0.12 declares
  `rust-version = 1.90` (its `fearless_simd` 1.3 declares 1.89, and `arrow` 60
  1.88), the highest of the dependencies that declare one, so no older
  compiler can build the workspace. It was 1.88 until roaring 0.12 came in.
- **That it is enough:** `cargo +1.90.0 check --workspace --lib --bins` passes,
  so nothing in the workspace's own code needs a newer compiler.

`tests/workspace_has_no_dependency_cycles.rs` holds both halves in place: every
crate must state the same `rust-version`, and no dependency in `Cargo.lock` may
declare a newer one. A dependency update that needs a newer compiler fails
there, so the MSRV is raised deliberately rather than silently becoming
untrue. CI builds with a current stable compiler, not with 1.90; re-run the
check above when raising a dependency.

## Not done here

- **Publishing** is release work. Every crate but `samyama-examples` is on
  crates.io (on 2026-12-04: the engine, SDK, CLI and convert at 1.14.0, the
  algorithm, optimization and GPU crates at 1.18.0).
- **docs.rs** builds each published crate's documentation with its own
  toolchain; this repository has no check that mirrors it yet.

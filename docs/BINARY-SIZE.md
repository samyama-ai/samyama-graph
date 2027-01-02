# Binary size

How big the server binary is for each build profile, what the Edge build leaves
out, and how far each is from HW-05's budgets: server ≤50 MB, Edge
feature-minimal build ≤15 MB, Micro ≤8 MB.

**The Edge build misses its budget, by more than half.** It exists, it
genuinely removes code, and it is measured below; it is not 15 MB, and the last
section says what getting there would take.

## The profiles

| Profile | Build | Leaves out |
|---|---|---|
| server | `cargo build --release --bin samyama` | nothing; default features are `mimalloc`, `otel`, `arrow`, `rocksdb`, `server`, `hnsw` |
| edge | `cargo build --release --bin samyama --no-default-features --features edge` | `arrow` (Arrow IPC and Parquet export, `POST /api/import/parquet`, `LOAD PARQUET`) and `otel` (OpenTelemetry trace export) |

`edge` is `["mimalloc", "rocksdb", "server", "hnsw"]`: the server, its
allocator, persistent storage and vector search, and nothing else beyond the always-on engine. What the Edge build
leaves out is refused by name, never quietly missing:

| In the Edge build | Answer |
|---|---|
| `POST /api/query/export` with `format: parquet` or `arrow` | 501, naming the `arrow` feature. CSV still exports |
| `POST /api/import/parquet` | 501, before the store is touched; nothing is created |
| `LOAD PARQUET ...` | parses and plans; running it is refused, naming the `arrow` feature |

The Rust SDK (`samyama-sdk`) asks for `arrow` itself, because
`EmbeddedClient::export` uses the engine's Arrow and Parquet encoders, so an
embedded user keeps them whatever the server is built with.

### Without RocksDB, the server or HNSW

`rocksdb`, `server` and `hnsw` are features too (#1692), and both profiles above
have them. A browser build can compile none of the three.

| Left out | What is left |
|---|---|
| `rocksdb` | In-memory only. Queries and `.sgsnap` import and export work; a data directory is refused by name before anything is created, so the server needs `--ephemeral` |
| `server` | The engine as a library, with no network side in or out: no HTTP or RESP server, no Raft or sharding, no signed grants, no calls to LLM or embedding providers, and no `samyama` binary. `otel` turns it on |
| `hnsw` | Vector search stays, but an index declared `hnsw` compares every vector. Exact, and slower as the index grows |

A crate that depends on `samyama` with `default-features = false` has to ask for
what it uses. `samyama-sdk` and `samyama-cli` ask for all three, and
`samyama-convert` for `rocksdb` and `hnsw`.

```bash
cargo test -p samyama --no-default-features --test without_rocksdb
```

### In a browser

`crates/samyama-wasm` is the engine with none of them, built for
`wasm32-unknown-unknown`, and a page that uses it: it loads a `.sgsnap`, runs
read-only Cypher in a Web Worker, and shows the rows. `build.sh` writes a
directory any static web server can serve, with a 10,000-edge sample graph. It
needs the `wasm32-unknown-unknown` target, and `wasm-bindgen` at the version in
`Cargo.lock`.

```bash
crates/samyama-wasm/build.sh target/browser-page
python3 -m http.server --bind 127.0.0.1 -d target/browser-page
```

The `browser` profile gives a 15.8 MB `.wasm`, 3.1 MB gzipped, so the server
should compress it. Both checks compare the answers with the native engine's:

```bash
node crates/samyama-wasm/tests/node.mjs target/browser-page
# where `npm install playwright` and `npx playwright install` were run
node <repo>/crates/samyama-wasm/tests/browser.mjs <repo>/target/browser-page chromium firefox webkit
```

What it does not do: write, use a second thread, or keep the graph when the tab
closes. Only the 10,000-edge graph has been tried, not the 1M edges the Browser
tier allows.

## Measured

Both with the repository's own release profile (`lto = true`,
`codegen-units = 1`), from commit `cdc84d9e` plus this change. MiB is
1024 × 1024 bytes, as the harness reports it.

| Platform | server | edge | edge saves | server budget (50) | edge budget (15) |
|---|---|---|---|---|---|
| x86_64-apple-darwin | 42.90 MiB | 34.64 MiB | 8.26 MiB (19%) | within | **over, by 19.6 MiB** |
| x86_64-apple-darwin, `strip`ped | 36.30 MiB | 29.21 MiB | 7.09 MiB | within | **over, by 14.2 MiB** |
| x86_64-unknown-linux-gnu | **56.90 MiB** (CI gates, 2026-12-31, `8eb304df`) | not measured | — | **over, by 6.90 MiB** | — |
| aarch64-unknown-linux-gnu | **50.16 MiB** (CI gates, 2026-12-31, `8eb304df`) | not measured | — | **over, by 0.16 MiB** | — |

The Linux server figures are the release binaries `ci.yml`'s gates job builds
(#1623), and they are the baselines in `scripts/binary_size_baseline.json`. The
**server binary is over its 50 MiB budget on both architectures** (x86_64 was
37 MB in CH-HW-SIZE's September run). The baselines were 51.57 MiB (x86_64) and
45.37 MiB (aarch64) on 2026-12-24; they were re-recorded a week later, 10.3% and
10.6% larger, and the reason is kept beside the numbers. No Linux edge build has been weighed yet; `binary-size.yml`'s
first run records one. A macOS binary is larger than a Linux one built from the same
source, so the platforms are never compared with each other.

## Checking it

```bash
python3 scripts/binary_size.py --build            # build both profiles, weigh them against the budgets
python3 scripts/binary_size.py --build --smoke    # and start each one: the edge build must refuse what it lacks
python3 scripts/binary_size.py --build --record   # write scripts/binary_size_baseline.json for this platform
```

Two checks, kept apart on purpose:

- **Budgets** are reported for every profile. A miss fails the run only with
  `--enforce-budgets`: the edge build misses today, and a gate that is red from
  its first day gets switched off.
- **Growth** is the gate spec 05 §5 describes: a profile more than 10% larger
  than its recorded baseline fails, unless the baseline is re-recorded with
  `--reason "why"`, which is kept beside the number. Baselines are per platform.

**In CI** (#1623):

- `CH-HW-SIZE` in `ci.yml`'s `gates`, on x86_64 and aarch64 Linux, on every pull
  request: weighs the release **server** binary the job already built and fails
  on more than 10% growth over the baseline for that target triple. It is one of
  the gates the job's final GATES step requires.
- `binary-size.yml`, weekly and on demand: builds **both** profiles with the
  release profile, weighs them against the budgets and the baselines, and
  smoke-tests each (`--build --smoke`). The edge build is not weighed per PR
  because it is a second full build with other features.

A target triple with no baseline is reported, not failed. To accept a growth,
re-record on that platform with `--record --reason "why"`; the reason is kept
beside the number.

## What is left in the Edge build

Code by crate in the 34.64 MiB Edge binary, from its symbol table. Approximate:
LTO inlines across crates, and generic code is counted where it was
instantiated.

| | ≈ MiB | Needed on the Edge tier? |
|---|---|---|
| symbol tables (`strip` removes them) | 5.4 | no, but backtraces lose their names |
| the engine (`samyama`) | 6.0 | yes |
| RocksDB | 3.3 | yes: durable storage is in the Edge tier's feature set |
| TLS (`aws-lc`, `rustls`) | 2.3 | for HTTPS; not if TLS ends at a proxy in front of it |
| the HTTP stack (`axum`, `h2`, `hyper`) | ~1.5 | yes: the Edge tier serves HTTP |
| optimisation solvers (`samyama_optimization`) | 0.5 | no |
| SPARQL (`spargebra` and its parser) | ~0.5 | no |

## What 15 MB would take

Removing every remaining piece the Edge tier does not need, and stripping,
comes to about 27 MiB, not 15. The rest is storage, networking and the engine
itself, which the Edge tier's own feature set requires. 15 MB needs a
different cut, and that is a design decision rather than another feature flag:

- **A RESP-only Edge build**, without the HTTP server and TLS (about 4 MiB),
  for devices that are only ever reached over RESP, as
  [CONSTRAINED-CLIENTS.md](./CONSTRAINED-CLIENTS.md) recommends.
- **Snapshot-backed storage instead of RocksDB** (about 3 MiB plus its
  compression libraries), which fits the Micro tier's read-only serving but
  drops durable writes from the Edge tier.
- **`strip` and `opt-level = "z"`** in an edge-only Cargo profile, so the server
  keeps its symbols and its speed.

Making `optimization` and `rdf`/`sparql` optional features is the next
mechanical step, about 1 MiB; it does not change the conclusion.

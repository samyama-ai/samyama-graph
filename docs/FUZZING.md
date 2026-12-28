# Fuzzing, logic oracles and the soundness lane

Four tools look for the bugs example-based tests miss. Each one compares the
engine against a property instead of a hand-written expected answer (#2206).

| What | Where | Runs in |
|---|---|---|
| Property tests over every untrusted-input decoder | `tests/fuzz_properties.rs` | CI (debug, small case counts) and nightly (release, large ones) |
| cargo-fuzz targets | `fuzz/` | nightly, ~15 min per target; 60 s per target on a PR that touches them |
| Cypher TLP and NoREC oracles | `tests/cypher_tlp_norec.rs` | CI (60 graphs) and nightly (2,500) |
| Miri, AddressSanitizer, ThreadSanitizer | `soundness/miri/`, `.github/workflows/fuzz-soundness.yml` | nightly |

The nightly lanes are in `.github/workflows/fuzz-soundness.yml`. They are
**not** part of the `ci.yml` gate, so a failure there does not block a merge.
Read that workflow's results.

## What each one asserts

**Decoders return an answer.** Arbitrary bytes given to the Cypher parser
and planner, the SPARQL and RDF parsers, RESP framing, `.sgsnap` import (plain
and encrypted), WAL replay or the bincode property codec must produce a value
or an error. They must never panic, and never make a single allocation over
128 MiB. A test-only global allocator records the largest allocation each
thread requests, and that record is how the allocation bound is checked.

Beyond that:

- A truncated snapshot is refused.
- A bit-flipped encrypted snapshot is refused.
- Every RESP value round-trips through `encode`/`decode`. A strict prefix of
  its encoding decodes to nothing and consumes nothing.

The per-input checks live in `fuzz/src/checks.rs`. The fuzz targets and the
property tests share that file, so they test the same thing.

**TLP (ternary logic partitioning).** Each row makes a predicate `P` true,
false or null, and exactly one of those. So the rows of these three queries:

- `WHERE P`
- `WHERE NOT (P)`
- `WHERE (P) IS NULL`

together equal the rows of the same query with no `WHERE`, as a multiset.

**NoREC.** `count(*)` under `WHERE P` must equal
`sum(CASE WHEN P THEN 1 ELSE 0 END)` with no `WHERE`. The second form is
evaluated row by row, so planner pushdown and index choice cannot affect it.

The oracles use random graphs of 1–7 `:N` nodes and 1–8 `:E` edges. The
properties are typed: integer, float, string, boolean, a property of mixed
type, and an integer list. About a third of the values are missing or an
explicit `null`. The predicates nest `NOT`/`AND`/`OR`/`XOR` up to three deep.
Each case runs on two stores, one plain and one with property indexes, and
every answer must also agree between the two. Two canary tests plant a wrong
partition and a wrong reference, and check that the oracles catch them.

## Running them

```bash
cargo test --test fuzz_properties               # the CI case counts
PROPTEST_CASES=4096 cargo test --release --test fuzz_properties

cargo test --test cypher_tlp_norec               # 60 graphs
SAMYAMA_ORACLE_CASES=2500 cargo test --release --test cypher_tlp_norec

# cargo-fuzz needs a nightly toolchain: cargo install cargo-fuzz
cargo +nightly fuzz list
cargo +nightly fuzz run -O resp fuzz/corpus/resp fuzz/regressions/resp -- -max_total_time=300

# Miri: rustup +nightly component add miri rust-src
cd soundness/miri
MIRIFLAGS=-Zmiri-disable-isolation \
  RUSTFLAGS="--cfg chacha20_force_soft --cfg poly1305_force_soft" cargo +nightly miri test
RUSTFLAGS=-Ctarget-feature=+avx2,+fma cargo +nightly miri test --test distance
```

For the ASAN and TSAN commands, and the test subsets they run, see the `asan`
and `tsan` jobs in the workflow.

The subsets are chosen on purpose:

- **ASAN** runs the RocksDB-backed suites, where Rust and C++ share buffers.
- **TSAN** runs only concurrent suites that never open RocksDB. Uninstrumented
  C++ threads produce false race reports.

## Reproducing a failure

**An oracle failure** prints a seed, a case number and a shrunk reproduction,
as Cypher statements you can paste:

```text
seed 0x22067e57, case 41 (rerun: SAMYAMA_ORACLE_SEED=0x22067e57 SAMYAMA_ORACLE_CASE=41)
```

Each case is generated from its own seed. `SAMYAMA_ORACLE_CASE` reruns that
case alone, in any build profile. The nightly job seeds from the run id, so a
nightly failure prints a seed that differs from the CI default.

**A proptest failure** prints the minimal input. To make it permanent, add a
`proptest-regressions/` file, or better, save the input as described next.

**A fuzz crash** is uploaded as the `fuzz-crashes` artifact of the nightly
run. To reproduce it:

```bash
cargo +nightly fuzz run -O <target> path/to/crash-<hash>
```

To keep it as a regression, copy the file into `fuzz/regressions/<target>/`.
`cargo test --test fuzz_properties` then replays every file there on stable,
with no fuzzer, in the `every_saved_fuzz_input_replays` test.

## Known failures

A defect these tools find is not hidden by weakening the property, and it is
not fixed in the PR that adds the test. Instead it gets:

- an entry in `checks::known` (or `known_failure` in the oracle). The entry
  skips exactly the inputs that reach the defect, so the rest of the input
  space stays checked.
- an `#[ignore]`d test that reproduces the defect. Run these with
  `cargo test --test fuzz_properties -- --ignored`. Each one fails today.
- for a fuzz input, a `fuzz/regressions/<target>/known-*` file. The replay
  test checks that every such file is still recognised as known.

Fixing a defect means deleting its filter and its `#[ignore]` together, and
renaming the `known-*` input.

| Id | Where | What |
|---|---|---|
| R1 | `src/protocol/resp.rs`, `decode_bulk_string` | A bulk length below -1 (`$-2\r\n`) is cast to `usize`. `len + 2` overflows, and the slice is out of bounds. Any client can panic its connection's task with 5 bytes. |
| R2 | `src/protocol/resp.rs`, `decode_array` | `Vec::with_capacity(len)` uses the header's length before any element is read. `*18446744073709551615\r\n` panics with a capacity overflow, and `*100000000\r\n` reserves gigabytes. |
| S1 | `src/snapshot/encryption.rs`, `DecryptingReader::next_frame` | A frame length is allocated (`vec![0; len]`, up to 4 GiB) before the frame is authenticated. One flipped bit in an encrypted snapshot causes it, and no key is needed. |
| S2 | `src/snapshot/mod.rs`, `import_tenant_maybe_encrypted` | An encrypted snapshot imports although its terminator frame is missing, cut short or altered. The importer stops reading at the end of the gzip stream, so the terminator is never read or authenticated. The data frames are still authenticated. The sweeps skip exactly the inputs where the import succeeds but reading the frames to their end fails (`s2_terminator_never_read`). The reproduction is `known_s2_*`. |
| O1 | `src/graph/property.rs`, `impl Ord for PropertyValue` | Found by TLP on the indexed store. The repro is `CREATE INDEX ON :N(a)`, `CREATE (:N {id: 0, a: 1})`, then `MATCH (n:N) WHERE n.a >= 1.0`, which returns no rows. The cause is that a numeric tie breaks toward `Integer` (`Integer(1) < Float(1.0)`), so an index lookup with an equal float bound lands on the wrong side of the key. `known_failure` in the oracle matches only that case. The reproduction is `known_o1_*`. |
| W1 | `src/persistence/wal.rs`, `Wal::replay` | `buf.resize(len, 0)` runs on the length word before the body is read. A damaged length word zero-fills up to 2 GiB on start-up. |
| M1 | `src/snapshot/encryption.rs`, `EncryptingWriter::finish` | If nothing was written, the 64 KiB frame buffer is leaked: `mem::forget(self)` skips its drop. The reproduction is `known_m1_*` in `soundness/miri/tests/encryption.rs`. The engine's own `a_round_trip_returns_the_bytes_that_went_in` reaches it through an empty input, so the Miri job skips that test. |

## What is not covered

- **shuttle** (a randomised concurrency checker for MVCC) is not wired in.
  The MVCC paths use `std`/`tokio` synchronisation directly through
  `src/store_lock.rs`. Running them under shuttle needs a swappable sync
  layer, which is a refactor of its own.
- **Bolero** is not used. A single libFuzzer harness plus proptest covers the
  same ground without a second fuzzing engine to maintain.
- Miri cannot run anything that links RocksDB, so it does not cover the engine
  as a whole. It covers only the self-contained files with `unsafe` code that
  `soundness/miri` compiles: the SIMD distance kernels and snapshot encryption.

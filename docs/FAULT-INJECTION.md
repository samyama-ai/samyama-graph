# Fault injection

How the engine is tested against failing disks, damaged files, broken
networks and power loss (#2208): what each tier injects, what it checks, where
it runs, and how to replay a failure.

Every tier checks the same promise from the client's side. A write that was
**acknowledged** is there after recovery, exactly once. A write that was
**not sent** is not there. A write whose answer was lost may be there or not,
but never twice. And the recovered graph is **whole**: the checks in
`tests/fault_support/invariants.rs` (below) all pass.

## The tiers

| Tier | What it injects | Where | Runs on |
|---|---|---|---|
| Failpoints | `EIO`, `ENOSPC`, a short write or a panic at a named point in the engine | `tests/failpoint_recovery.rs` | every PR (`fault injection` job) and nightly |
| Corrupt files | a WAL or `.sgsnap` file cut at a random offset or with one bit flipped | `tests/corrupt_files_give_typed_errors.rs` | every PR (the ordinary `test` job), more cases nightly |
| Network simulation | delay, partitions, held links, server crashes and restarts, a failing WAL sync, on a seeded schedule | `tests/net_fault_simulation.rs` | every PR (12 seeds), nightly (1,000 seeds) |
| Power loss | SIGKILL plus the loss of every byte not yet `fsync`ed, under a real server process | `scripts/lazyfs_power_loss.py` | nightly |
| Process crash | SIGKILL during a write, page cache intact | `scripts/crash_consistency.py` | by hand (REL-04) |

The first three are Rust tests. The failpoint and simulation suites need the
`failpoints` cargo feature, which `cargo test --workspace` does not build, so
they have their own CI job beside `test`. That keeps the `test` job's time
unchanged.

## Failpoints

The engine names its fault points with a `failpoint!` macro (`src/lib.rs`).
With the `failpoints` feature this is [`fail::fail_point!`](https://docs.rs/fail).
Without it the macro expands to nothing, so the release build has no branch,
no registry lookup and no dependency on the `fail` crate. The points are
constants in `src/failpoints.rs`:

| Point | Where | Fault |
|---|---|---|
| `wal::append` | `Wal::append_unsynced`, before the record is written | the write fails; `short-*` first writes the length word and half the body |
| `wal::sync` | `Wal::sync`, before `sync_data` (sync mode only) | the durability barrier fails |
| `storage::commit_rows` | `StorageEngine::commit_rows`, before the RocksDB batch write | the batch fails whole, as RocksDB promises |
| `snapshot::export::write` | every write an `.sgsnap` export makes | the destination fails |
| `snapshot::write_file::sync` | `write_file`'s `fsync` of the temporary file | the snapshot never becomes durable |
| `snapshot::import::record` | each record an import reads | the read fails part-way through the body |

A test arms a point with `fail::cfg(point, action)`, using the `fail`
crate's action syntax. The argument of `return(...)` picks the error:

| Action | Effect |
|---|---|
| `return(eio)` | `EIO`, "Input/output error" (also the default) |
| `return(enospc)` | `ENOSPC`, "No space left on device" |
| `return(short-enospc)` | at `wal::append`: a partial record, then `ENOSPC` |
| `panic` | a panic at the point |
| `3*off->return(eio)` | pass three times, then fail |

The errors are real OS error codes (`io::Error::from_raw_os_error`), so code
that inspects `raw_os_error` sees what a full or dying disk would give it.

### Arming a running server (`FAILPOINTS`)

A server built with the feature reads `FAILPOINTS` at startup and arms what it
names before it opens storage (#1652), so a harness can inject a fault into a
live server -- REL-02's disk stall is `wal::sync=sleep(2000)` -- rather than
only from inside a Rust test:

```sh
cargo build --release --features failpoints --bin samyama
FAILPOINTS='storage::commit_rows=1*off->return(eio);wal::sync=sleep(2000)' \
  target/release/samyama --data-path /tmp/fp-data
```

Entries are `point=actions`, separated by `;`. A point not in the tables here,
an entry with no `=` or an action `fail` cannot parse stops the server with
exit code 2 and names the entry: a fault run that starts unarmed tests nothing.
The armed points are logged as a warning. Without the feature there are no
points and the variable is ignored. Pinned by `tests/failpoints_env.rs`.

### A lost or busy GPU

One more point lives in the `samyama-gpu` crate, not in `src/failpoints.rs`,
because the kernels are there (HW-10, #2260):

| Point | Where | Fault |
|---|---|---|
| `gpu::readback` | every kernel's read-back: `buffer::download_f32` / `download_u32` (wgpu) and their CUDA twins, after the kernel was submitted | `return(lost)` (the default): a failed buffer map naming an injected lost device; `return(timeout)`: `GpuError::Timeout`, a busy device |

The engine's `failpoints` feature arms it in a `gpu` build too. Its test,
`crates/samyama-graph-algorithms/tests/gpu_device_loss.rs`, runs PageRank,
CDLP, LCC and triangle count through their public entry points on a graph
routed to the GPU. It checks that each answer equals the CPU path's and that
each warning carries the injected error. The warning is the proof the fault
was reached. The test needs a GPU (a software Vulkan driver such as lavapipe
will do) and skips without one, unless `SAMYAMA_REQUIRE_GPU=1`:

```bash
cargo test -p samyama-graph-algorithms --features gpu,failpoints --test gpu_device_loss
```

### What the failpoint suite checks

For each point, the suite injects the fault and then checks five things:

1. **The call returns a typed error.** No panic escapes the request path.
2. **A restart recovers.** The persistence manager is dropped and reopened on
   the same directory, and a fresh graph is recovered from it.
3. **Every acknowledged write is present** exactly once, and the faulted one
   is absent.
4. **No partial import is visible**, in memory or on disk.
5. **The recovered graph is whole.**

The HTTP cases drive `query_handler` and `restore_snapshot_handler` through a
router over a real persistence manager, so the status code the client would
see is part of what is checked.

### The invariant checker

`tests/fault_support/invariants.rs` holds the checks every fault suite shares.
`violations(&store)` returns every broken invariant rather than stopping at the
first, so one failing seed reports all of them. The invariants are:

- **referential integrity**: every relationship's endpoints exist, and the
  adjacency lists agree with the relationships' own source and target;
- **counts**: the out- and in-degree sums equal `edge_count`, and Cypher's
  `count(n)` and `count(r)` agree with the store;
- **index-to-property parity**: for every property index, the nodes listed
  under each value are exactly the labelled nodes holding that value, and the
  index holds nothing else.

A new fault suite should include it with `#[path = "fault_support/invariants.rs"]`
and call `assert_whole` after every recovery.

## Corrupt files

A disk that returns damaged bytes is a fault no failpoint can model, because
the write succeeded and the damage happened below the engine. The test writes
real WAL and `.sgsnap` files, damages each one with a seeded random cut or bit
flip, and reads it back under `catch_unwind`:

- a **WAL** replay yields a prefix of the records that were written, or an
  error. A cut always replays to `Ok`, with every record that lies wholly
  before the cut: a torn tail is the ordinary shape of a crash (#1311);
- a **snapshot** import is all or nothing. `Ok` means the whole graph came back
  whole, and `Err` leaves the store as it was.

## Network simulation

`tests/net_fault_simulation.rs` runs the real server, `HttpServer::router()`
over a real `PersistenceManager`, on a [turmoil](https://docs.rs/turmoil)
socket. The network and the clock are simulated, so a fault schedule is a
function of one seed. The client sends numbered `CREATE` statements, one
connection each, and classifies each one:

- **acknowledged**: a 2xx answer;
- **ambiguous**: sent, then no answer came, or an error came back. Such a
  write is never resent: that is the SDK's write policy (#2175), because
  without idempotency keys, resending after a lost acknowledgement applies the
  write twice;
- **not sent**: the connection was refused, or the server answered 503 before
  running the statement. These are retried.

The schedule mixes partitions, held links (messages queued, then released all
at once), server crashes with a restart later, and, in the second test, a
WAL sync that fails with `EIO`. After the run, the simulation is dropped, the
directory is reopened as a new process would open it, and the run checks
three things: every acknowledged write is present once, nothing is present
that was not sent, and the graph is whole.

A crash in the simulation drops the server's runtime, and with it every task
and the `PersistenceManager`, which closes RocksDB. The process dies; the
machine keeps its power. What reached the OS page cache survives, so this tier
cannot catch a missing `fsync`. The power-loss tier does that.

## Power loss (LazyFS)

[LazyFS](https://github.com/dsrhaslab/lazyfs) is a FUSE file system with its
own page cache, which reaches the backing directory only on `fsync`. Writing
`lazyfs::clear-cache` to its fault FIFO discards everything not yet synced.
`scripts/lazyfs_power_loss.py` runs the server binary with `--data-path` on a
LazyFS mount and writes from a thread. At a random moment it SIGKILLs the
server and clears the cache, which together model a power cut. It then
restarts the server and reads back what survived.

With `SAMYAMA_FSYNC=1`, losing any acknowledged write fails the run.
Three **control** cycles without fsync are reported but not judged. They
should lose acknowledged writes, because skipping the fsync is the documented
trade-off of the default mode (ACID-GUARANTEES.md §4). If they lose nothing,
the script warns that the harness may not be cutting power at all.

The nightly job builds LazyFS 0.3.1 with `libfuse3-dev` on the hosted Ubuntu
runner. To run it by hand on Linux:

```sh
git clone --branch 0.3.1 https://github.com/dsrhaslab/lazyfs.git ~/lazyfs
(cd ~/lazyfs/libs/libpcache && ./build.sh) && (cd ~/lazyfs/lazyfs && ./build.sh)
echo user_allow_other | sudo tee -a /etc/fuse.conf
cargo build --bin samyama
python3 scripts/lazyfs_power_loss.py --lazyfs ~/lazyfs --binary target/debug/samyama --cycles 25
```

## Running and replaying

```sh
# Failpoints and network simulation (one thread: the fail registry and the
# persistence health flag are process-wide).
cargo test --features failpoints --test failpoint_recovery --test net_fault_simulation --test failpoints_env -- --test-threads=1

# More simulation seeds, from a base of your choosing.
SAMYAMA_SIM_SEEDS=1000 SAMYAMA_SIM_SEED_BASE=42 \
  cargo test --features failpoints --test net_fault_simulation -- --test-threads=1

# Corrupt files, at nightly depth.
SAMYAMA_CORRUPTION_CASES=5000 cargo test --test corrupt_files_give_typed_errors
```

Every failure names the setting that replays it:

| Suite | Failure says | Replay with |
|---|---|---|
| network simulation | `SAMYAMA_SIM_SEED=<n>: ...` and the fault schedule | `SAMYAMA_SIM_SEED=<n> cargo test --features failpoints --test net_fault_simulation -- --test-threads=1` |
| corrupt files | `SAMYAMA_CORRUPTION_SEED=<n> (Flip(at, bit) ...)` | `SAMYAMA_CORRUPTION_SEED=<n> cargo test --test corrupt_files_give_typed_errors` |
| power loss | `(seed <n>)` | `python3 scripts/lazyfs_power_loss.py ... --seed <n>` |

A seed fixes the network: the latencies, the fault schedule and the order of
events. It does not fix what the simulation does not control: the engine's
`HashMap` iteration order, RocksDB's background threads, and real time spent
in `fsync`. A replay injects the same faults at the same points, but it is not
guaranteed to be bit-identical. The power-loss seed fixes only the kill delays,
so a replay there reproduces a distribution of faults, not one exact run.

## Known failures

A fault case that fails because the engine breaks a promise is not weakened.
It is marked `#[ignore = "known bug: ..."]` with what it found, and
`cargo test --features failpoints --test <suite> -- --ignored --test-threads=1`
reproduces it. The pull request that adds a case also lists the case it
marked.

## Not covered yet

- **Raft under partition (3- and 5-node), clock skew.** There is no
  replication to test: writes apply on the local node only (see CLAUDE.md and
  ACID-GUARANTEES.md). The turmoil harness here is the base for that test
  once replication exists.
- **Elle / Knossos linearizability checking.** These checkers are useful for
  histories of concurrent multi-object transactions across replicas. On one
  node behind one writer lock, the history is serial by construction.
- **Toxiproxy runs of the SDKs.** The SDKs' retry policy for lost
  acknowledgements is tested in `crates/samyama-sdk`. A proxy run is useful
  once writes carry idempotency keys (#2176), because only then can a retried
  write be checked for applying exactly once.
- **cgroup memory and CPU caps.** No per-query memory governor exists for a
  cap to exercise (QUERY-MEMORY.md measures heap; it does not enforce it), so a
  `MemoryMax` run would test only the kernel's OOM killer.
- **dm-flakey.** It needs root and a loop device on the runner. LazyFS covers
  the loss of unsynced data that dm-flakey's `drop_writes` would cover.
  dm-flakey's `error_writes` mode is covered at the engine boundary by the
  `EIO` failpoints.

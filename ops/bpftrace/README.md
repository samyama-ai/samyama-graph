# bpftrace scripts for a live Samyama server

Linux only, as root, with [bpftrace](https://github.com/bpftrace/bpftrace) 0.20 or later. Each script attaches
to the server's USDT probes (`src/usdt.rs`, #2219) and to kernel events. The server does not need restarting.
While no script is attached, each probe is a single `nop`.

```bash
sudo bpftrace -p "$(pidof samyama)" ops/bpftrace/samyama-tail-latency.bt 100   # threshold in ms
sudo bpftrace -p "$(pidof samyama)" ops/bpftrace/samyama-mmap-faults.bt 1000   # minimum faults
sudo bpftrace -p "$(pidof samyama)" ops/bpftrace/samyama-lock-convoy.bt 10     # threshold in ms
sudo bpftrace -l "usdt:$(command -v samyama):samyama:*"                         # the probes
```

| Script | Prints | Answers |
|---|---|---|
| `samyama-tail-latency.bt` | A `SLOW query` or `SLOW persist` line per span over the threshold: store-lock wait, on-CPU, futex, other syscalls, run-queue, fsync. Ctrl-C prints the histograms, the block device's own latency among them. | Was it the CPU, a lock, the disk or the scheduler? |
| `samyama-mmap-faults.bt` | A `FAULTS` line per span over the minimum, with minor and major faults. Ctrl-C prints faults outside any span, by thread, and the stacks that took major faults. | Is the statement touching new memory or paging from disk? |
| `samyama-lock-convoy.bt` | A `WAIT read` or `WAIT write` line per wait for the store's lock over the threshold, with how long the last writer had held it. Ctrl-C prints wait histograms and totals by mode, and the stacks of the writers that slow waits queued behind. | Who is queued on the store's lock, and behind which writer? |

## What the numbers mean

- **A write is two spans.** `query` runs the statement in the engine. `persist` writes its mutations to the WAL
  and RocksDB, with fsync when `SAMYAMA_FSYNC=1`. A write that waited on a slow disk shows a slow `persist` and
  a fast `query`.
- **`fsync` is timed at libc's `fsync`/`fdatasync`,** not at the syscall. So the whole wait counts, whoever
  caused it.
- **`lock` is the wait for the store's lock,** a tokio `RwLock` taken before `query__start`. A task waiting on
  it parks without blocking a thread, so neither `futex` nor the off-CPU split sees it; the
  `lock__wait_start`/`lock__acquired` probes in `src/store_lock.rs` do. It counts in the query's total, since
  the client waited for it too. `lock__acquired` fires only while `lock__wait_start` is attached, so both
  scripts that read it attach both.
- **`@disk_us` is the device's latency** (`block_rq_issue` to `block_rq_complete`, every process on the host).
  Beside `@fsync_us` it separates a slow device from a slow filesystem: a slow fsync over fast requests is
  waiting on the journal or writeback, not the disk.
- **`writer_held` in `samyama-lock-convoy.bt`** is how long ago the most recent writer got the lock. The lock
  is fair, so a waiting reader is queued behind that writer, and `writer_held` at least the wait says it held
  the lock throughout. An open HTTP transaction holds the write lock until it commits, and its stack shows
  `transactions::begin_handler`. Symbols print mangled; pipe the output through `rustfilt` to read them.

## Checked in CI

`scripts/bpftrace_check.py` runs in the `bpftrace` CI job. It starts a server with `SAMYAMA_FSYNC=1`, makes
every fsync 300 ms slower with `strace`, and checks that:

- the slow writes are reported as `persist` spans spent mostly in `fsync`;
- a CPU-bound read is reported as mostly `oncpu`;
- a 100,000-node write's page faults are reported against its spans;
- reads queued 3 s behind an open transaction are reported as mostly `lock` by the tail-latency script, and
  as `WAIT read` lines behind the transaction's writer, with its begin handler among the holders, by the
  lock-convoy script.

The `gates` job's CH-USDT-ABI step (`scripts/usdt_abi_check.py`) reads the release binary with `readelf -n` on
both x86_64 and aarch64, and fails unless every probe in `src/usdt.rs` is there with its argument count.

If the fsync timing goes back to syscall tracepoints, the check fails: the injected delay then lands in `other`.

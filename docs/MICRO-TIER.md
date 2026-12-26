# The Micro tier: a snapshot served read-only in 512 MB

The Micro tier is a Pi Zero 2 W or Jetson Nano class device: one core, 512 MB,
no swap (HW-04, #1679). What it runs is a published `.sgsnap`, served for
reads -- a kiosk, a sensor-adjacent lookup, a field device with no network.

```bash
samyama --serve-snapshot people.sgsnap --host 0.0.0.0
```

## What `--serve-snapshot` does

- **Loads the snapshot into memory at start-up** and serves it on the usual
  RESP and HTTP ports. Nothing is written anywhere: no data directory, no WAL,
  no RocksDB. An encrypted snapshot needs `--snapshot-key`, as an import does.
- **Refuses every request that would change the graph or the server**, with
  `403` and `Samyama.ClientError.Statement.WriteInReadTransaction` over HTTP
  and `-ERR this server serves <file> read-only` over RESP:
  - over HTTP, any non-GET route the credential table puts above Read
    (imports, snapshot import, tenants, subgraph and vector-index definitions,
    enrichment, `DELETE /api/slowlog`, cancelling an algorithm, ...), every
    transaction (`/api/tx/...`), and a `/api/query` statement that writes, as
    the engine's parser classifies it -- `CREATE`, `MERGE`, `SET`, `DELETE`,
    index and constraint DDL, writing procedures;
  - over RESP, `GRAPH.BEGIN` and every command the audit log counts as a
    change: a write statement by `GRAPH.QUERY` or `GRAPH.RO_QUERY`,
    `GRAPH.DELETE`, `GRAPH.SLOWLOG RESET`, subgraph definitions.
- **Serves every read as any server would**, admin-only reads included, and
  still asks for credentials first when `--auth-file` is set.
- **Refuses** `--data-path` and `--demo` with it, and skips the start-up demos,
  so the memory a device spends is what serving costs.

`tests/serve_snapshot_read_only.rs` sends every non-GET operation in
`openapi/openapi.yaml` to a read-only server -- each must be refused or be on a
short, named list of POSTs that only read -- and runs the binary on a snapshot
over both protocols.

### Indexes come in the snapshot

A read-only server cannot create an index: that is a write. The indexes it
serves with are the ones in the snapshot's index catalog (#1506), which import
declares. Build the snapshot with them. On one core the difference is two
orders of magnitude (below): `{id: $id}` without an index scans the label.

## The measured floor

**A feasibility floor, not the requirement.** HW-04 asks for a device. This is
the release image in a container held to the device's budget --
`--memory 512m --memory-swap 512m` (no swap), `--cpus 1 --cpuset-cpus 0` (one
core, pinned) -- on a server CPU. The cgroup bounds memory and cores, so **the
memory figures carry over to a device; the latencies do not**: one core of a
Pi Zero 2 W (Cortex-A53, 1 GHz) is several times slower than one core of the
CPU below.

Measured 2026-12-04 at `0f082e12`, image built from this repository's
`Dockerfile`, Docker Desktop 29.1.3 (Linux 6.12, cgroup v2) on an Intel Core
i9-9880H. Three runs each; ranges are over the three.

| Snapshot | Peak memory | After load | Ready | Lookups, 1- and 2-hop, p95 | Scan and top-k, p95 | 50 reads | Write refused | OOM kills |
|---|---|---|---|---|---|---|---|---|
| **100K edges, indexed** | **83.1-83.5 MB** | 80.9-81.0 MB | 0.6 s | **0.1-0.2 ms** | 11-13 ms | 50/50 | yes | 0 |
| 100K edges, no index | 81.3-81.6 MB | 76.8 MB | 0.6 s | 11-82 ms | 10-12 ms | 50/50 | yes | 0 |
| 1M edges, indexed | 472-478 MB | 460-464 MB | 4.4 s | 0.1 ms | 100-140 ms | 50/50 | yes | 0 |
| 1M edges, no index (one run) | 401.6 MB | 374.3 MB | 4.5 s | about 1,100 ms | about 117 ms | 50/50 | yes | 0 |

Peak memory is the container's own cgroup `memory.peak`: the high-water mark
over loading and every query.

**What it says:**

- **HW-04's target fits with room to spare.** 100,000 edges peak at about
  83 MB, a sixth of 512 MiB (536.9 MB), with no swap.
- **The tier's practical ceiling is about 1M edges.** That fits, but at 89% of
  the budget with its indexes, which leaves little for the operating system on
  a real device.
- **The indexes cost memory.** Two property indexes over 250,000 nodes added
  about 70 MB at 1M edges, and about 2 MB at 100K.

## Re-measuring

```bash
cargo run --release --example micro_tier_snapshot -- --out micro-100k.sgsnap
docker build -t samyama:micro .
python3 scripts/micro_tier_floor.py --image samyama:micro --snapshot micro-100k.sgsnap --out floor.json
```

The fixture is deterministic: 20,000 `Person` and 5,000 `City` nodes, and
75,000 `KNOWS`, 20,000 `LIVES_IN` and 5,000 `VISITED` edges, from a fixed seed;
`--people`, `--cities`, `--knows` and `--visited` scale it (the 1M rows above
are ten times each) and `--no-indexes` leaves the indexes out. The script runs
50 fixed reads -- point lookups, one- and two-hop expansions, a scan aggregate,
a top-k -- and one write, and writes `micro_tier_512mb_readonly_floor`: true
only if the snapshot loaded, every read answered, the write was refused, there
was no OOM kill, and the peak stayed under 512 MiB. Latencies are the server's
own `stats.elapsed_ms`, not the round trip.

## Not measured

- **On a device.** No Pi Zero 2 W or Jetson Nano was reachable. The memory
  above is what a device needs for the engine; its latency on a device is
  unmeasured.
- **arm64.** The image measured is x86-64. A Pi Zero 2 W runs 64-bit ARM;
  Linux arm64 builds in CI (HW-02), but its footprint here is not measured.
- **The operating system's share.** A 512 MB device runs its kernel and
  services in the same memory; a container measures the engine alone.

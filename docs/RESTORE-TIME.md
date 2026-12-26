# Restore time on the snapshots we publish

Time to first answer from a cold process is *restore + execute*, and restore is
95–99.8% of it (#1174, #1181). HW-06 asks for a server start under 2 s at 10M
edges. This page measures restore on the snapshots we actually publish, and
says **which phase** the time goes to, because that decides the fix.

```bash
cargo bench --bench restore_phases -- [--json out.json] FILE.sgsnap...
```

Each file is restored in a fresh process
(`samyama::snapshot::import_tenant_profiled`, the same import as
`import_tenant` with a clock around each phase). The phases add up to the
restore time:

| phase | what it is |
|---|---|
| read+decompress | reading the file and gunzipping it into lines |
| parse | JSON into records, on the rayon pool |
| nodes | creating the nodes |
| edges | creating the edges |
| finish | `finish_bulk_load`: CSR compaction, the edge-type index, catalog statistics, HNSW |
| indexes | rebuilding hierarchy and declared indexes |
| other | header, bookkeeping |

## Measured, 2026-12-18

Published release assets (`kg-snapshots-v3`…`v10`), macOS, i9-9880H (8 cores),
32 GB, release build with LTO off (`CARGO_PROFILE_BENCH_LTO=off`, codegen
units 16). **The host was shared and loaded (load average 15–25)**, so absolute
times are pessimistic; the phase shares are the result.

| snapshot | MB | nodes | edges | restore s | read+decompress | parse | nodes | edges | finish | other | peak RSS GB | RSS / file |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| pathways (v3) | 9.1 | 118,686 | 834,785 | 2.6 | 10% | 5% | 11% | **64%** | 4% | 6% | 0.28 | 29× |
| dbms-research (v10) | 12.2 | 20,019 | 39,393 | 0.4 | **51%** | 5% | 15% | 18% | 9% | 3% | 0.09 | 7× |
| cricket (v1) | 20.7 | 36,619 | 1,392,017 | 6.3 | 8% | 4% | 2% | **70%** | 12% | 4% | 0.61 | 28× |
| imdb (v8) | 49.8 | 1,940,360 | 2,634,125 | 9.5 | 13% | 6% | **40%** | 30% | 6% | 6% | 1.65 | 32× |
| clinical-trials (v5) | 711.1 | 7,779,702 | 26,980,360 | 155.6 | 11% | 3% | 16% | **59%** | 7% | 4% | 8.06 | 11× |

(The index phase was 0% on all five: none of these snapshots declares an index
that is rebuilt on import.)

## What it says

- **Building edges dominates.** On every graph with more than a few edges per
  node it is 59–70% of restore; on IMDb (1.4 edges per node) nodes and edges
  together are 70%. **Read, decompress and parse together are 13–19%** on every
  snapshot above 12 MB. A faster decompressor or a cheaper parse (the v3
  Parquet container, #1099, on its own) can remove at most that share. The
  fix that moves HW-06 is cheaper node and edge construction: building the
  adjacency in bulk rather than record by record, or a snapshot mapped into
  memory instead of rebuilt (#1158's deferred option).
- **HW-06 is missed by about 30×.** Clinical-trials restores 26.98M edges in
  155.6 s here (106–108 s on the Linux host that measured it in September,
  #1174). Scaled to 10M edges that is roughly 40–58 s against a 2 s target.
  That is a scaling of one measured point, stated as such; the 10M-edge
  measurement itself needs a snapshot of that size.
- **#1181's model underestimates real snapshots by 2–5×.** It predicts
  1.33 µs per node + 0.78 µs per edge from synthetic graphs (31 s for
  clinical-trials, against 106 s on Linux and 156 s here). Real properties are
  wider than the synthetic ones; size restore with measured points, not the
  model.
- **Memory is 7–32× the file.** On Linux, clinical-trials peaked at 14.58 GB
  (21×, #1174). macOS's 8.06 GB is lower because macOS compresses memory, so
  `time -l` undercounts; quote Linux figures for sizing.

## Not measured here, and why

The 1.3 GB (`omop-115k`), 3.6 GB (`omop-180k`) and 10.4 GB (`pubmed-v2`)
snapshots are not release assets and need more memory than any host here: at
21× (the Linux ratio) they need about 28 GB, 76 GB and 220 GB. `omop-115k`
was killed at a 30 GB cap in September (#1174). They need a large-memory host
(for example an `r6a.8xlarge`, 256 GB) and the same command.

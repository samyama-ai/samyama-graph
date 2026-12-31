# Runtime resource profiles

**Verified against:** v1.14.0 · issue #2374

`--profile` sets how much memory and how many threads RocksDB may use, for the
class of host the server runs on. It changes the RocksDB budget and nothing else:
the in-memory graph is the same size under every profile (see
[What a profile does not do yet](#what-a-profile-does-not-do-yet)).

```sh
samyama --profile edge --data-path /var/lib/samyama
SAMYAMA_PROFILE=edge samyama --data-path /var/lib/samyama
```

## The profiles

| Profile | Host | Write buffer per column family | Block cache | Background jobs | Bloom filter | Sync every |
|---|---|---|---|---|---|---|
| `server` *(default)* | large hosts | 64 MiB x 2 | RocksDB default: 32 MiB per column family, not shared | RocksDB default (2) | off | RocksDB default (off) |
| `workstation` | 8–16 cores, 16–64 GB | 32 MiB x 2 | 128 MiB, shared | 4 | 10 bits/key | RocksDB default (off) |
| `edge` | Raspberry Pi 5, Jetson Orin Nano (4–8 GB) | 8 MiB x 2 | 32 MiB, shared | 2 | 10 bits/key | 1 MiB |
| `micro` | 512 MB, single core | 2 MiB x 2 | 8 MiB, shared | 1 | 10 bits/key | 1 MiB |

The store opens four column families (`default`, `nodes`, `edges`, `indices`), so
the memtable ceiling is the write buffer x 2 x 4: 512 MiB for `server`, 64 MiB for
`edge`, 16 MiB for `micro`.

### `server` is what the engine ran with before profiles

Choosing no profile changes nothing. Before #2374, `PersistentStorage::open` set
`64 MB x 3` on RocksDB's *database* options, but every column family was opened
with its own options, and a column family takes its write buffer from those. The
`x 3` never reached one: each ran with RocksDB's defaults, a 64 MiB write buffer,
two of them, and a private 32 MiB block cache. Those are the `server` figures. A
unit test opens one store the old way and one with `server` and requires RocksDB's
recorded options to be identical.

The issue proposed `64 MB x 3`, a 512 MB cache and `min(8, cores/2)` jobs for
`server`. Those would be a change to every existing deployment, and are left to
be made deliberately, with a measurement, rather than as a side effect of adding
profiles. An operator who wants them can set them with the flags below.

### What the smaller profiles change besides the sizes

- **One shared cache.** The block cache is a single LRU for every column family,
  so its size is a ceiling for the store rather than a figure multiplied by the
  number of column families.
- **Index and filter blocks are charged to it.** Otherwise they sit on the heap
  beside the cache, unbounded, and the cache size is not a ceiling at all.
- **A Bloom filter** at 10 bits/key, which spends some of the cache to avoid reads
  from disk for keys that are not there.
- **`edge` and `micro` sync written files every 1 MiB** (`bytes_per_sync` and
  `wal_bytes_per_sync`), so flash storage sees a steady trickle of writes rather
  than a burst at each flush.

## Overrides

Each override replaces one figure of the chosen profile and leaves the rest.

| Flag | Environment | Range | Sets |
|---|---|---|---|
| `--profile <name>` | `SAMYAMA_PROFILE` | `server`, `workstation`, `edge`, `micro` | the starting budget |
| `--rocksdb-write-buffer-mb <n>` | `SAMYAMA_ROCKSDB_WRITE_BUFFER_MB` | 1–4096 | memtable size per column family |
| `--rocksdb-block-cache-mb <n>` | `SAMYAMA_ROCKSDB_BLOCK_CACHE_MB` | 1–1048576 | the shared block cache (on `server`, replaces the per-family default with one shared cache) |
| `--rocksdb-max-bg-jobs <n>` | `SAMYAMA_ROCKSDB_MAX_BG_JOBS` | 1–256 | flush and compaction threads |

| `--tier <mode>` | `SAMYAMA_STORAGE_TIER` | `hot`, `hybrid`, `cold` | which strings leave RAM: none, those of 32 B or more, or all |
| `--hot-budget <size>` | `SAMYAMA_HOT_BUDGET` | 64 KiB or more | the hot string cache; turns `hybrid` on |
| `--max-memory <size>` | `SAMYAMA_MAX_MEMORY` | 64 KiB or more | the hot string cache, at a quarter of the figure; turns `hybrid` on |
| `--cold-path <dir>` | `SAMYAMA_COLD_PATH` | a directory | where cold strings are written; turns `hybrid` on |

`server` keeps every string in RAM unless one of these is given. `workstation` and
`edge` start in `hybrid`, `micro` in `cold`.

A flag beats its environment variable, which beats the profile. Flags take
`--flag value` or `--flag=value`. An empty environment variable counts as unset.

A value that does not parse, is out of range, is missing, or is given twice stops
the server with exit status 2 before anything else runs. Falling back to the
default would run with the budget the operator was trying to change.

The resolved budget is printed once at start-up, for example:

```
runtime profile edge: RocksDB write buffer 8 MiB x 2 per column family (memtable ceiling 64 MiB over 4 column families), block cache 32 MiB shared, background jobs 2, bloom filter 10 bits/key
```

With `--ephemeral` no RocksDB is opened; the profile is still validated, and the
line says the budget does not apply.

## What a profile does not do yet

- **`--max-memory` does not cap the process.** It turns string tiering on and sets
  the hot string cache to a quarter of the figure. Topology, numbers, indexes and
  query working memory can still exceed it; the start-up line says so. The
  per-tenant quota `--max-memory-bytes` is unrelated and unchanged.
- **No RSS cap is enforced.** The profiles bound RocksDB's memtables and block
  cache. The in-memory graph, vector indexes and query working memory are not
  bounded by a profile, so `edge`'s target of 2.0 GB (#2217) and `micro`'s 256 MB
  depend on the size of the graph loaded.
- **`micro` does not use a read-only `mmap` arena.** That is #2288. Today `micro`
  is the smallest RocksDB budget and nothing more.
- **No compaction rate limit.** `edge` and `micro` smooth writes with
  `bytes_per_sync`; a rate limiter on compaction I/O is not set, because no figure
  for it has been measured.
- **Cold string files are not compacted.** An overwritten or deleted string's bytes
  stay on disk until its column is dropped or the server stops. If the disk fills,
  further strings stay in RAM and an error is logged.

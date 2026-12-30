# ADR-036: Data Load and Time-to-Ready Optimization

## Status
**Proposed**

## Date
2026-07-31

## Objective

Improve data-ingestion throughput and reduce the total time from "start loading a dataset" to "the dataset answers queries correctly".

## Context

### The problem

The load path is sequential end to end:

```text
Load all data
    ↓
Build indexes
    ↓
Validate
    ↓
Dataset ready
```

The loaders in `examples/` (`ldbc_loader`, `imdb_loader`, `football_loader`, `aact_loader`, `cricket_loader`, …) drive ingestion single-threaded — none of them use `rayon` or spawn workers — so wall-clock time to ready is the sum of every stage.

Suspected sources of avoidable overhead, none of them yet confirmed by profiling:

* Single-threaded ingestion
* Small write operations
* Frequent commits
* Repeated serialization
* Limited batching
* No overlap between loading and index construction

**This ADR should not be accepted until stage-level profiling exists.** Everything below is a hypothesis about where the time goes; the first task is to replace that guess with measurement.

### The structural constraint

`GraphStore` mutation is `&mut self` — `create_node`, `create_edge`, `set_property` all take exclusive ownership. That makes the store a single-writer structure by construction, so "parallel node writes" and "parallel relationship writes" are **not** reachable by adding worker threads to the existing API. Any parallel-write design must first answer one of:

* parse/transform in parallel, apply serially (parallelism on the expensive half only — cheapest change, and likely enough if profiling shows parsing dominates);
* shard the store and merge (see ADR-009 partitioning); or
* introduce interior mutability with per-partition locking on the hot maps.

Naming the constraint up front prevents an implementation attempt that discovers it at the type-checker.

Note also that a fast bulk path already exists: `create_node_stub` (`src/graph/store.rs:1002`) bypasses the event loop for snapshot import, and `rebuild_vector_index_full` (`:2092`) rebuilds indexes after a bulk insert. Measure against that path before building a new one — some of the wins below may already be available through snapshot import (ADR-022).

## Decision

### 1. Profile the load path first

Add stage-level timing and throughput metrics for: file reading, parsing, validation, node creation, relationship creation, transaction commits, serialization, storage writes, index construction. Publish a baseline for at least two datasets before optimizing anything.

### 2. Batch data writes

Process nodes and relationships in configurable batches, with sizes chosen by benchmark rather than assumption.

### 3. Add safe parallelism

Separate parsing from writing, with bounded queues so memory stays capped. Given the constraint above, the realistic first shape is *parallel parse → serial apply*; anything beyond that requires the ownership decision named in Context.

### 4. Reduce serialization overhead

Remove repeated JSON parsing, duplicate object conversions, repeated property normalization, and unnecessary temporaries. Use streaming parsing where the input format allows.

### 5. Overlap index construction

Investigate incremental index updates during load, per-batch/per-partition index builds, or starting index construction while the tail of the data is still loading. The dataset must only be marked ready once all required indexes are complete and validated.

### Recommended flow

```text
Read and parse input (parallel)
    ↓
Create batches
    ↓
Write nodes (serial into GraphStore)
    ↓
Write relationships
    ↓
Build indexes incrementally or in parallel
    ↓
Validate data and indexes
    ↓
Mark dataset ready
```

## Implementation Tasks

* [ ] Profile the current ingestion pipeline and publish a baseline (harness exists, #1662; no SF10 run yet)
* [x] Add stage-level timing and throughput metrics (LDBC loader, #1662)
* [ ] Benchmark the existing snapshot-import path as the comparison point
* [ ] Add configurable node and relationship batch sizes (chunk size is a `LoadOptions` field, not yet a knob)
* [x] Add parallel parsing with bounded queues ahead of serial apply (LDBC loader, #1662)
* [ ] Decide and record the parallel-write ownership approach (or rule it out)
* [ ] Reduce repeated serialization and transformation
* [ ] Investigate incremental indexing
* [ ] Implement load/index overlap where safe
* [ ] Add dataset integrity validation
* [ ] Add performance and correctness tests

## Progress: stage profiling and parallel parse (#1662)

Implemented for the LDBC SNB loader (`crates/samyama-examples/benches/ldbc_common/`),
which is the loader PERF-15 (SF10 time-to-ready <= 300 s) is measured with.

**Stage profiling.** `load_dataset_with` returns the wall-clock time of each phase (nodes,
multi-value attributes, edges, optional adjacency compaction) and, per input file, the rows
written, rows skipped and wall time. On the parallel path it also returns reader/parser busy
time and writer busy time for each file. The two overlap; a writer busy time close to the
file's wall time says the single writer is the bottleneck and more parser threads will not
help, which is the question §1 asks before anything else is built.

**Time-to-ready harness.** `cargo bench -p samyama-examples --bench ldbc_benchmark --
--data-dir <extract> --time-to-ready` times load, index (the 13 `CREATE INDEX` statements the
query suite relies on) and statistics (`GraphStore::statistics()`, a full computation after the
load invalidated the cache) separately and in total, prints a per-file table, and emits one
JSON line on stdout. The scale factor is detected from the person count, cross-checked against
the directory name; `sf10_time_to_ready_seconds` and `pass` are `null` unless the extract is
SF10, so an SF1 run is reported as SF1 and never as a weaker PERF-15.
`scripts/download_ldbc_snb_sf10.sh` fetches the extract.

**Parallel parse, serial apply (§3, first shape).** A reader thread reads each file in chunks of
whole lines (8 MiB by default), parses each chunk with rayon -- field split, integer parse,
property values, and for edges the two LDBC-id -> `NodeId` lookups, which are read-only once the
node phase is done -- and sends the parsed rows through a channel bounded at four chunks to the
writer. The writer applies them with the same store calls (`create_node` + `set_node_property`,
`create_edge` + `set_edge_properties_sparse`) in file order, so the result is the same graph as
the serial path, not merely an equivalent one: same node and edge ids, properties, adjacency
order and skipped rows. `crates/samyama-examples/tests/ldbc_parallel_load.rs` asserts that,
with chunk sizes down to one line.

The bulk stub API (`create_node_stub`, `create_edge_stub_fast`) was deliberately **not** used:
it skips the edge-type index, the catalog's triple statistics and sorted adjacency, so the graph
would differ from the serial path's and need `finish_bulk_load` to repair -- a second change to
measure separately, once the per-file profile says the writer is the bottleneck.

`ldbc_benchmark` now loads along the parallel path; `--serial-load` takes the serial one.
`load_dataset` -- what the other probes and benches call -- still takes the serial path, so the
numbers they publish are unchanged.

**Not yet measured.** No SF10 time-to-ready has been taken with this harness; the reference
figures on #1662 (about 148 s of node load and 400 s of edge load, from a v1.7.1 run on a 16-core
Linux host) predate it. Acceptance stays open until a run on a host with enough memory publishes
the stage breakdown for both paths.

## Dataset States

No dataset lifecycle state exists in the engine today — this introduces new API surface (and, if it must survive restart, new persisted state). Proposed states:

```text
CREATED
LOADING_NODES
LOADING_RELATIONSHIPS
INDEXING
VALIDATING
READY
FAILED
```

A dataset must not enter `READY` until data loading is complete, required indexes are complete, and validation passes. Open questions to settle before implementing: is the state per-tenant or per-store, is it exposed over RESP and HTTP, does it survive restart, and what does a query against a non-`READY` dataset do — block, error, or serve partial results?

## Configuration

Samyama configures through environment variables and `ServerConfig` (`src/main.rs`), not a YAML file. Ingestion knobs should follow that convention, for example:

```sh
SAMYAMA_INGEST_NODE_BATCH_SIZE=5000
SAMYAMA_INGEST_REL_BATCH_SIZE=5000
SAMYAMA_INGEST_PARSER_WORKERS=4
```

Every knob defaults to current behavior, and every default is justified by a benchmark.

## Testing

Benchmarks must cover:

* At least two dataset sizes
* Multiple batch sizes
* Different worker counts
* Sequential index build vs. overlapping/incremental build

Validate node count, relationship count, property values, index-entry count, indexed query results, and the absence of missing or duplicate records.

## Consequences

**Easier:** large datasets become usable sooner; ingestion cost becomes visible per stage instead of a single opaque number; batch sizes become tunable for a given machine.

**Harder:** a staged, parallel loader has more failure modes than a sequential one — partial loads, a dataset stuck in `INDEXING`, and back-pressure tuning all become real. The `FAILED` state implies a cleanup story that does not exist yet. Bounded queues trade peak throughput for predictable memory, and that trade needs to be a documented default rather than an accident.

## Acceptance Criteria

* [ ] A profiling baseline exists and is published before optimization work lands
* [ ] Data-load throughput improves measurably against that baseline
* [ ] Batched writes reduce transaction overhead
* [ ] Parallel parsing improves throughput where supported
* [ ] Memory usage remains bounded under back-pressure
* [ ] No records are lost or duplicated
* [ ] Index construction overlaps with loading or runs incrementally
* [ ] Index correctness is preserved
* [ ] Total time-to-ready is measurably reduced
* [ ] At least two dataset sizes are benchmarked
* [ ] The optimized loader produces a byte-identical dataset to the existing loader

## Out of Scope

* Multi-hop query optimization — see [ADR-040](./ADR-040-multi-hop-query-optimization.md) (filed as ADR-035; renumbered in #1515)
* Query-planner changes
* Hardware scaling
* Distributed ingestion
* Unrelated correctness defects

## Related Decisions

* [ADR-002](./ADR-002-use-rocksdb-for-persistence.md) — RocksDB persistence
* [ADR-009](./ADR-009-graph-partitioning-strategy.md) — partitioning, if sharded ingestion is pursued
* [ADR-021](./ADR-021-columnar-property-store.md) — columnar property store (the write target for bulk scalar properties)
* [ADR-022](./ADR-022-snapshot-format.md) — snapshot import, the existing fast bulk-load path
* [ADR-029](./ADR-029-index-manager.md) — index construction

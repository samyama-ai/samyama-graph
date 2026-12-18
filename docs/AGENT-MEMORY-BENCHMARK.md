# Agent memory against the graph it lives in (Smriti Phase 0)

The Smriti spec (§13) says agent memory "must not noticeably degrade normal
Samyama Graph workloads", and that the latencies in the Smriti issues are
hypotheses to test, not targets (#2243). This page is the test: what it
measures, the first results, and what they say.

```bash
cargo bench --bench smriti_memory_benchmark -- [--sizes 1000,10000,50000] [--json out.json]
```

Release only, on a quiet host, comparing the calibration line before the
timings (#529). Checkpoint + rollback is `checkpoint_rollback_benchmark`
(#2093) and is not repeated.

## Workload

Each episode: one of 50 sessions, a 6-word content line, two entities (one of
500 users, one of ~1,200 things), one `asked_about` fact, one of three tool
trajectories with reward 0.9, and a 128-d embedding. The domain graph for the
concurrency test is 20,000 `:Person` nodes with 3 `KNOWS` each and an index on
`id`; its query is `MATCH (p:Person {id: $id})-[:KNOWS]->(f) RETURN count(f)`.

## First results, 2026-12-18

macOS, i9-9880H (8 cores), 32 GB, release with LTO off. **The host was shared
and loaded: calibration 63 ms at the start and 35 ms at the end (the bench's
own warning: the host's speed changed 44% during the run).** Read these as
orders of magnitude and ratios, not as targets; rerun on a quiet host before
quoting a figure.

| episodes | memory nodes | memory relationships | agent bytes | bytes / episode | `remember` p50 / p99 ms | `recall` p50 ms |
|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 3,500 | 5,000 | 1,082,000 | 1,082 | 0.66 / 15.0 | 130 |
| 10,000 | 21,664 | 50,000 | 7,646,032 | 765 | 1.12 / 23.0 | 4,199 |
| 50,000 | 101,664 | 250,000 | 36,646,032 | 733 | 0.79 / 3.3 | 14,196 |

| measurement | result |
|---|---|
| `remember`, persisted through RocksDB (500 episodes) | p50 0.47 ms, p99 2.33 ms |
| consolidation run, 1k / 10k / 50k episodes | 8.6 / 48.6 / 66.5 ms (one run looks at `max_episodes` = 5,000 at most, so it levels off) |
| Cypher alone (4,000 reads) | p50 0.07 ms, p95 0.61 ms, p99 0.99 ms |
| Cypher while ~4,000 episodes are remembered flat out, consolidating every 500 | p50 32 ms, p95 59 ms, **p99 83 ms (84x)** |
| vector index over episode embeddings, 1k / 10k / 50k (128-d) | 1.3 / 12.7 / 64.0 MB; built in 0.12 / 1.5 / 9.6 s (what recovery pays) |

## What it says

1. **`recall` does not scale: it reads every memory node.** 130 ms at 1,000
   episodes, 4 s at 10,000, 14 s at 50,000. The spec's "example selection
   under 5 ms" is missed by three orders of magnitude at modest sizes.
   `recall`'s own documentation says an index (HNSW over embeddings, full text
   over content) is "the follow-up when the memory benchmark asks for it".
   **This benchmark asks for it**: it is the first change Smriti needs before
   larger memories.
2. **Memory writes take the store's one write lock, and reads wait.** With
   `remember` running flat out (and consolidating every 500 episodes), a point
   read's p99 went from 1 ms to 83 ms. This is the worst case -- a writer that
   never pauses -- but the spec's "must not noticeably degrade" does not hold
   under sustained writes. Batching memory writes, or writing memory outside
   the domain store's lock, is what this points at.
3. **Writes themselves are cheap.** `remember` is about 1 ms in process and
   0.5 ms p50 / 2.3 ms p99 persisted: inside the spec's "ingest under 15 ms"
   hypothesis.
4. **About 0.7–1.1 KB of graph per episode** (with its fact and a share of the
   entities), falling as entities are shared. A 128-d embedding index adds
   about 1.3 KB per episode. At 1M episodes that is roughly 0.7 GB of graph and
   1.3 GB of index, which the RAM alert below is for.
5. **Consolidation is fast here, but this workload promotes no facts**: every
   fact has one source, below the default `min_sources` of 3, so no episode is
   marked consolidated. Recall "hot" and "with consolidated episodes" read the
   same set in this run; their timing difference is host noise. A workload
   with repeated facts is the next step for that comparison.

## Proposed targets, from these results

To restate the H2 targets in #2093, #2131, #2132 and #2133 once rerun on a
quiet host:

| hypothesis in the issues | measured here | proposal |
|---|---|---|
| example selection / recall < 5 ms | 130 ms – 14 s (full scan) | keep < 5 ms at 50k episodes as the H2 target, and make an indexed `recall` its prerequisite |
| ingest < 15 ms | 0.5 ms p50, 2.3 ms p99 persisted | < 5 ms p99 persisted |
| domain reads not noticeably degraded | p99 84x under flat-out writes | p99 ≤ 2x baseline at a stated write rate (for example 100 episodes/s) |
| checkpoint + rollback < 5 ms | see `checkpoint_rollback_benchmark` (#2093) | unchanged |

## Watching it in production

Agent memory is reported apart from domain data:

- `GET /api/memory` → `agent_memory`: nodes, relationships, bytes (a part of
  the graph's `attributed_bytes`, by the same walk), per-label counts, its
  share of resident memory (of the graph's bytes where RSS cannot be read),
  the alert share, and `over_threshold`.
- `/metrics`: `samyama_agent_memory_bytes`, `samyama_agent_memory_share{basis}`,
  `samyama_agent_memory_alert_share`, `samyama_agent_memory_over_threshold`,
  next to the existing `samyama_agent_memory_nodes{label}`.
- `SAMYAMA_AGENT_MEMORY_ALERT_SHARE` sets the share (default 0.20, the spec's
  example); `ops/prometheus/agent-memory.rules.yml` alerts when it is passed
  for 10 minutes.

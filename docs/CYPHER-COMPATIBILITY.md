# Cypher Compatibility Matrix

**Verified against:** Samyama v1.7.0, commit `6f36a54` (arithmetic null row re-verified after #457)
**Method:** every row below was executed against the engine by `examples/cypher_matrix_probe.rs`. Nothing here is from memory.

## How to read this

The openCypher TCK **has now been run** (#434), so this page can give a measured
number instead of withholding one:

> **99.9% of evaluated scenarios** — 3,845 of 3,847, from 3,897 total with 50
> skipped as unjudgeable by the harness. Measured 2026-09-15 at commit
> `d2df42a`.

Two numbers, both of which matter. The pass rate says what the engine gets
right among scenarios the harness can judge; the **98.7% coverage** says how
many it can judge at all. Quoting either alone misleads, which is why the
harness prints both.

**The corpus tripled on 2026-08-25 and the earlier figure described a third of
it.** This page previously read *86.7% of 1,244 evaluated*, at 77.0% coverage.
The harness had been skipping every `Scenario Outline` — 274 of them, expanding
to ~2,280 concrete cases, and the harder ones, since an outline is how the TCK
enumerates a feature's edge cases once its happy path is established (#756).
Nothing regressed when they were included: the pass **count** went from 1,079
to 3,659.

On the same corpus and comparator, Neo4j 5 scores 79.4%, Memgraph 65.9% and
FalkorDB 65.7% (#759). Samyama is **17.6 points ahead of the best of them** —
having been 17 points behind on the old, smaller set. Every engine's number
falls on the wider corpus, which is the evidence the expansion is sound rather
than malformed.

That comparison is **conformance only**: not performance, not scale, not
production readiness. The competitor figures are one run of one container image
each from 2026-08-24, a fixed baseline rather than a live measurement, and Kuzu
is absent because it is schema-first and the TCK's schema-free fixtures do not
load.

A previous version of this page claimed "~90% OpenCypher coverage". That figure
was self-assessed, never checked against the TCK, and an earlier internal
assessment of the same engine put it at 40–50%. It was withdrawn rather than
defended.

The measured number has since passed it — 99.9% against the withdrawn "~90%" —
but the two are not comparable, and passing it settles nothing: one is a
reproducible count over a named corpus at a named commit, the other was a
guess. The point of withdrawing it was never the value.

```
cargo run --release --example tck_runner -- --features <path to tck/features>
```

What this page reports instead is narrower and checkable: **78 probes, 77 supported, 1 not.** Each probe is one representative query for one feature. Re-run it with:

```
cargo run --release --example cypher_matrix_probe
```

For a machine-readable result, add `--json`:

```
cargo run --release --example cypher_matrix_probe -- --json cypher_matrix.json
```

That writes a conformance **result envelope** in the shape [spec 18](https://git.samyama.ai/Samyama.ai/samyama-cloud/src/branch/main/docs/product/spec/18-conformance-harness.md) requires of a quotable run — suite, requirement_ids, run_id, engine with commit, hardware, dataset with hash, measurements, status, artifacts. `status` is `pass` only when every probe is supported, following the rollup rule that an unmeasured requirement counts as failing rather than passing. The assembler that turns these into `SCORECARD.json` does not exist yet; this is one suite emitting the envelope it will consume.

A ✅ here means *the query executed*. It does not certify semantics — a construct can run and still be wrong. Correctness lives in the test suites (`tests/cypher_projection_semantics.rs` and friends), and the one place where a ✅ construct is known to disagree with Cypher is called out inline below.

## What is not supported

One thing, verified:

| Feature | Behaviour | Tracking |
| :--- | :--- | :--- |
| `algo.bfs`, `algo.dijkstra` | Do not exist under those names — use `algo.shortestPath` and `algo.weightedPath` | — |

## Feature Matrix

| Feature Category | Feature | Samyama | Notes |
| :--- | :--- | :---: | :--- |
| **Read** | `MATCH` | ✅ | Single and multi-hop, variable-length paths |
| | `OPTIONAL MATCH` | ✅ | |
| | `WHERE` | ✅ | |
| | `RETURN` / `RETURN DISTINCT` | ✅ | |
| | `ORDER BY` | ✅ | |
| | `SKIP` / `LIMIT` | ✅ | |
| | `EXPLAIN` | ✅ | A query with `USING` hints gets a `--- Planner hints ---` section naming each hint and what it did (#2253) |
| | `CYPHER planner=cost\|legacy plan=N runtime=volcano` | ✅ | Not openCypher; Neo4j's prefix spelling. Before the query or after `EXPLAIN`/`PROFILE`, or in parentheses after them: `EXPLAIN (plan=2) …`. `plan=N` runs the N-th cheapest candidate of each MATCH. Every option is **mandatory**: an unknown option or value, a plan a MATCH does not have, or the same option twice is an error, never ignored. EXPLAIN under `planner=cost` prints `Forceable plans: K`, the range `plan=1..K` a plan-equivalence harness loops over. Also the `plan` / `planner` / `runtime` fields of `POST /api/query` (LANG-06, #1616, #2252, `tests/plan_equivalence.rs`) |
| | `USING INDEX n:Label(prop)` / `USING INDEX SEEK …` | ✅ | Neo4j's spelling, after the `MATCH` / `OPTIONAL MATCH` pattern and before its `WHERE`. Starts the pattern at `n` with an `IndexScan` on that index, moving the start of a path if need be. **Mandatory**, as in Neo4j: no such index, no predicate on `n.prop` the index can answer, a variable no pattern binds, or one without that label is an error naming the hint, never a silently dropped hint (#1675, `tests/planner_hints.rs`) |
| | `USING SCAN n:Label` | ✅ | Starts the pattern at `n` with a label `NodeScan`, bypassing `id()` lookups and every index. Mandatory, like `USING INDEX`. A hint chooses the plan only: the predicates still filter, so the answer is the unhinted one |
| | `USING JOIN ON n, …` | ✅ | Checked (each variable must be bound by a pattern) and accepted: comma-separated patterns are already joined on their shared variables, so there is no join point to choose |
| | `MATCH … AS OF <time>` | ✅ | Not openCypher. After the `MATCH` / `OPTIONAL MATCH` pattern, before any `USING` hint and its `WHERE`. Keeps a match only if every node and relationship the pattern names is valid at `<time>`: its period is `[valid_from, valid_to)`, and a missing bound is open, so an entity with neither property is always valid. Exactly the `WHERE (v.valid_from IS NULL OR v.valid_from <= t) AND (v.valid_to IS NULL OR v.valid_to > t)` it is lowered to. Valid time, not transaction time: it does not read the graph as the database held it in the past. A variable-length relationship is not filtered (its endpoints are); a pattern that names nothing is an error. No interval index yet, so it filters, it does not seek (NDS-03, #1663, `tests/as_of_valid_time.rs`) |
| | `ANALYZE` / `ANALYZE :Label` | ✅ | Not openCypher. Recomputes the cardinality and property statistics the planner estimates from, and returns one row: `nodes, edges, labels, edge_types, cache_was_stale`, or for `:Label` `label, nodes, properties, cache_was_stale`. Statistics are one cache for the whole graph, so the label form recomputes the same set and reports that label's part; an absent label reports 0. Every write already invalidates the cache, so this is a diagnostic that also forces recomputation, not a repair for staleness (#1446, `tests/analyze_refreshes_statistics.rs`) |
| **Write** | `CREATE` | ✅ | |
| | `DELETE` / `DETACH DELETE` | ✅ | |
| | `SET` / `REMOVE` | ✅ | |
| | `MERGE` | ✅ | |
| | `MERGE ... ON CREATE / ON MATCH SET` | ✅ | |
| **Aggregation** | `count()` | ✅ | |
| | `sum()` / `avg()` | ✅ | |
| | `min()` / `max()` | ✅ | |
| | `collect()` | ✅ | |
| | `collect(DISTINCT x)` | ✅ | Previously listed as a gap; shipped in v0.6.x |
| | Implicit `GROUP BY` | ✅ | |
| **Structure** | `WITH` | ✅ | |
| | `UNWIND` | ✅ | Including leading `UNWIND` |
| | `UNION` / `UNION ALL` | ✅ | |
| | `EXISTS { }` subquery | ✅ | |
| | `CALL { }` subquery | ✅ | Leading, non-correlated form. Exports its columns; outer `WHERE`/`DISTINCT` apply. Fixed in #458. The importing form `MATCH (x) CALL { WITH x ... }` is still a parse error |
| | `FOREACH` | ✅ | Leading and trailing forms; `CREATE`/`SET` bodies. A relationship pattern in the body is refused (#467); `MERGE`/`DELETE`/nested bodies remain unimplemented (#465) |
| **String Functions** | `toUpper`, `toLower` | ✅ | |
| | `trim`, `replace` | ✅ | |
| | `substring`, `left`, `right` | ✅ | |
| | `reverse`, `toString` | ✅ | |
| | `split` | ✅ | Multi-char delimiters; empty delimiter splits into characters |
| **Numeric Functions** | `abs`, `ceil`, `floor`, `round` | ✅ | |
| | `sqrt`, `sign` | ✅ | |
| | `toInteger`, `toFloat` | ✅ | |
| | `rand`, `log`, `exp` | ✅ | Previously listed as a gap; shipped in v0.6.x |
| **Collection Functions** | `size`, `length` | ✅ | |
| | `head`, `last`, `tail` | ✅ | |
| | `keys` | ✅ | Nodes, edges and maps (#452) |
| | `range` | ✅ | |
| | `nodes()`, `relationships()` | ✅ | Previously listed as a gap; shipped in v0.6.x |
| | List indexing `xs[0]` | ✅ | |
| | Chained indexing `xs[0][1]` | ✅ | Fixed in #453 |
| | List slicing `xs[0..2]` | ✅ | Previously listed as a gap |
| | `reduce()` | ✅ | |
| **Graph Functions** | `id()` | ✅ | |
| | `labels()`, `type()` | ✅ | |
| | `exists()`, `coalesce()` | ✅ | |
| | Named paths `p = (a)-[]->(b)` | ✅ | Previously listed as a gap |
| | `shortestPath()` | ✅ | |
| | Variable-length paths `[*1..2]` | ✅ | |
| **Expressions** | `CASE WHEN ... THEN ... END` | ✅ | |
| | Pattern comprehension | ✅ | Previously listed as a gap |
| | List comprehension | ✅ | |
| | Map literal `{a: 1}` | ✅ | Nested to arbitrary depth |
| | Map bracket access `m["a"]` | ✅ | Chaining fixed in #453 |
| | Map dot access `m.a` | ✅ | `d.meta.a`, `d.meta.c.d`; desugars to the same `Index` path as brackets. Fixed in #452. Reads only — `SET d.meta.a = 1` is still a parse error |
| **Predicates** | `STARTS WITH`, `ENDS WITH`, `CONTAINS` | ✅ | |
| | `=~` (regex) | ✅ | |
| | `IN` (list membership) | ✅ | |
| | `IS NULL`, `IS NOT NULL` | ✅ | Applies to subscripts since #453 |
| | `AND`, `OR`, `NOT`, `XOR` | ✅ | |
| | `all` / `any` / `none` / `single` | ✅ | |
| **Type Handling** | Integer/Float coercion | ✅ | |
| | Null propagation — comparison | ✅ | `1 > null` → `null` |
| | Null propagation — arithmetic | ✅ | `1 + null` → `null`; `p.a + p.missing` nulls only its own row. Fixed in #457 |
| | Temporal types | ✅ | `date()`, component access on a variable **and directly on an expression** (`date('2024-05-06').year`, fixed for LANG-16), arithmetic. No temporal index |
| | Duration arithmetic | ✅ | |
| | `x WITHIN <duration>` | ✅ | Not openCypher. True when `x` falls in `[now - duration, now]`; `x` is a time, or a series (a list of samples, each a time or a `[time, value, ...]` list), which is within when any sample is. Binds like a comparison. Null when it cannot be decided (a null `x`, or a sample that does not compare with a datetime), so `NOT x WITHIN d` skips entities with no time; a non-duration window is an error. Also callable as `temporal.within(x, d)`. A filter, not an index seek (NDS-03b, #1665, `tests/within_time_predicate.rs`) |
| **Geospatial** | `point({latitude, longitude})` / `point({x, y})` | ✅ | Returns a map with `x`/`y`, the `latitude`/`longitude` aliases, `srid` and `crs`. Not a distinct type: a point is a map, so it round-trips through property storage and there is no type error for a map that merely looks like one |
| | `point.distance(a, b)` / `distance(a, b)` | ✅ | Metres for WGS-84, haversine on a sphere (~0.5% off an ellipsoid); Euclidean for cartesian. Mixing the two is an error, not a number |
| | `point.withinBBox(p, lowerLeft, upperRight)` | ✅ | Closed on the boundary |
| | `CREATE POINT INDEX` / `DROP POINT INDEX` | ✅ | An R-tree over one `(label, property)` (#1618). Both spellings: `CREATE POINT INDEX [name] FOR (n:L) ON (n.p)` and `CREATE POINT INDEX [name] ON :L(p)`; `DROP POINT INDEX name`. Maintained on every write, and its definition is in the index catalog, so it comes back after a restart and travels in a snapshot. A cartesian index ranks by planar distance and a geographic one (WGS-84) by the great-circle metres `point.distance` reports |
| | Spatial predicates through the index | ✅ | `point.withinBBox(n.p, lo, hi)` and `point.distance(n.p, c) < r` (also `<=`, and `r > ...` the other way round) plan as `PointIndexScan` under the legacy planner, the default. The predicate is still applied above the scan, so the index never changes an answer. A box across the antimeridian is not narrowed by the index and runs as a label scan |
| | k nearest | ✅ | `CALL db.index.point.nearest(label, property, point, k) YIELD node, distance`, exact. A single-node `MATCH (n:L) RETURN ... ORDER BY point.distance(n.p, c) LIMIT k` plans as `PointIndexNearest` (#2255): the scan returns the k nearest plus every node tied with the k-th, and the query's own Sort and Limit run above it. It applies only when no WHERE, WITH, DISTINCT or aggregate sits between the MATCH and the sort, and the index holds at least `SKIP + LIMIT` points. Any other shape runs as a label scan and gives the same answer. One difference: a node whose property is not a point is not in the index, so the indexed query answers where the label scan raises a type error, as the predicate scan does |
| **Vector** | `YIELD score` / `YIELD distance` of `db.index.vector.queryNodes` | ✅ | `score` is Neo4j's similarity, higher is better: `(1 + cos) / 2` for cosine, `1 / (1 + d²)` for L2, `(1 + a·b) / 2` for inner product. `distance` is the raw distance the index ranks by, lower is better. Rows come nearest first. **Before 1.15.0 `score` was the distance** (#1980) — see the [1.15.0 notes](release-notes/1.15.0.md) |
| | `vector.similarity.cosine(a, b)` / `vector.similarity.euclidean(a, b)` | ✅ | Neo4j 5's functions; the same number as the index's `score` for the pair. Null in, null out; a zero vector has no cosine and gives null; different dimensions are an error |
| | `vector.distance(a, b, metric)` / `vector_distance(...)` | ✅ | Neo4j's metrics `'EUCLIDEAN'`, `'EUCLIDEAN_SQUARED'`, `'MANHATTAN'`, `'COSINE'`, `'DOT'` (`-(a·b)`), `'HAMMING'`. The metric is a string, not Cypher 25's bare word |
| | `vector.similarity.maxSim(query, doc[, metric])` | ✅ | Not in Neo4j. ColBERT-style late interaction over multi-vectors: `query` and `doc` are lists of vectors (one per token, e.g. `[[0.1, 0.2], [0.3, 0.4]]`, stored as a list-of-lists property), all of one dimension. For each query token its best match among the document's tokens, summed over the query tokens — so not symmetric. `metric` is `'DOT'` (default; ColBERT's, for normalised tokens) or `'COSINE'`, both raw, not rescaled to [0, 1]. Null in, null out; a zero token under `'COSINE'` gives null; an empty list, a flat vector or mixed dimensions are errors. Exact, per row; to search many documents, index their `vector.muvera.encode` encodings and rerank the candidates with this (#1978) |
| | `vector.similarity.sparseDot(a, b)` | ✅ | Not in Neo4j. Inner product of two sparse vectors (SPLADE-style). A sparse vector is a map, in either of two spellings: `{indices: [3, 17], values: [0.5, 1.2]}` (Qdrant's parallel lists) or ``{`3`: 0.5, `17`: 1.2}`` (dimension → weight; Cypher map keys are strings, so each must read as a non-negative integer). Dimensions are non-negative integers, each at most once; weights are finite numbers; `{}` is the empty vector and scores 0. Both spellings store as map properties. Null in, null out. Exact, per row: there is no sparse index (#1978) |
| | `vector.muvera.encode(tokens, role[, options])` | ✅ | Not in Neo4j. A MUVERA fixed-dimensional encoding of a multi-vector: one vector whose inner product with the other side's encoding estimates `maxSim` (DOT). `role` is `'QUERY'` or `'DOCUMENT'`: the two are encoded differently, and only a query encoding against document encodings estimates MaxSim. `options` is `{bits, projection, repetitions, seed}` (default `{bits: 4, projection: 8, repetitions: 8, seed: 0}`); the encoding has `2^bits × projection × repetitions` dimensions (1,024 by default, at most 2^20). The same tokens and options give the same encoding on every machine; encodings made with different options are not comparable. To use it, store document encodings under a `similarity: 'dot'` vector index, search with the query's encoding, and rerank the candidates with `vector.similarity.maxSim`. The encoding is an estimate, not a bound, so the rerank is required. Null in, null out (#1978) |
| **Extensions** | `CREATE VECTOR INDEX` | ✅ | Both spellings: Neo4j 5's `FOR (n:L) ON (n.prop)` and the `ON :L(prop)` form every other index DDL here uses. `OPTIONS {dimensions, similarity, quantization, kind, m, ef_construction, ef, nlist, nprobe}`; any other option is an error, not a default. `kind` is `'hnsw'` (the default) or `'ivf'` (#1975); `m`, `ef_construction` and `ef` are HNSW's and `nlist`, `nprobe` IVF's, and either pair on the other kind is an error. See [Vector index kinds](#vector-index-kinds) below. HNSW defaults: `m: 16` (2–128), `ef_construction: 200`, and `ef` unset, which searches at `max(2k, 64)`; `SHOW INDEXES` shows them as `VECTOR[m=…, ef_construction=…, ef=…]` (#1971). `quantization: "fp16"` halves the bytes the index holds, in the HNSW graph and in the copy kept for persistence — measured, not asserted: `tests/vector_quantization.rs` |
| | `SHOW INDEXES` | ✅ | Lists property (`BTREE`) and `VECTOR` indexes. Hierarchy indexes have their own `SHOW HIERARCHY INDEXES` |
| | `CALL db.index.vector.queryNodes` | ✅ | `(label, property, vector, k)` or Neo4j's `(indexName, k, vector)`, each with an optional last `{ef: N}` that sets this query's search width (#1971); `{nprobe: N}` is the same option under IVF's name (#1975), and EXPLAIN names the index kind as `index=hnsw` or `index=ivf` |
| | `CALL vector.knnGraph(label, property, {config})` / `CALL vector.similarityJoin(labelA, propA, labelB, propB, {config})` | ✅ | Not in Neo4j. Each node's `k` nearest (default 10) from the index on the target label, as `node1, node2, similarity` rows; `similarity` is the same score as `queryNodes`' `score`. `{threshold, ef}` filter and widen. Streams by default; `write: true` stores each row as a `relType` (default `SIMILAR_TO`) relationship with `scoreProperty` (default `score`), refreshing rather than duplicating on a rerun. The directed k-NN graph, as approximate as the index; a join is capped at `k` matches per node (#1979) |
| | `CALL feature.define(name, {config})` / `feature.materialize(name, {asOf})` / `feature.get(name)` / `feature.list()` / `feature.drop(name)` | ✅ | Not in Neo4j. A named feature over a one-hop pattern: `{label, edgeType, direction, targetLabel}` and `count`, `sum`, `avg`, `min` or `max` of the neighbour's `property`, one value per `label` node (`count`/`sum` of no match is 0, the rest null, as Cypher's). `materialize` computes it in one batch and keeps the values for `get` (`node, value, asOf`). With `timeProperty` (on the relationship, or `timeOn: 'node'`), `asOf` counts only matches at or before it; a match with no time is left out, and a time of another type is refused. `asOf` filters matches by time; it does not rewind property values. Recomputed in full, not incrementally; in memory only, so a restart or snapshot does not keep them (ML-07, #1742) |
| | `CALL db.retention.set(label, {maxAge, maxRecords})` / `db.retention.drop(label)` / `db.retention.list()` | ✅ | Not in Neo4j. Bounds how long nodes of a label are kept (`maxAge`: `'90s'`, `'15m'`, `'1h'`, `'7d'` or milliseconds) and how many (`maxRecords`, newest kept). A background sweep (`--retention-interval-secs`, default 5, 0 turns it off) deletes the rest with their relationships, persisted like any delete. A node is swept only when every one of its labels has a rule, so adding a label with none (`:Anomaly`) keeps it. A node with no recorded creation time has no age. Rules are kept in the index catalog and survive a restart (HW-03, #2217) |
| | `CALL agent.memory.remember(session, episode, entities, relations, embedding)` / `agent.memory.recall(text, embedding, sessions, as_of, k, max_hops)` / `agent.memory.record_decision(...)` / `agent.memory.inspect_trace(trace_id)` | ✅ | Not in Neo4j. Agent memory (#2099). `remember` writes an `AgentEpisode`, its `AgentEntity` and `AgentFact` nodes and an optional embedding in one statement and yields `episode_id, superseded_edges`; a fact of a relation marked `single_valued` closes the active fact it contradicts (`valid_to`, `status: 'superseded'`, a `SUPERSEDED` edge) instead of deleting it. `recall` scores text and embedding matches over memory nodes, expands up to `max_hops` (at most 3) and yields `node, score, memory_tier, provenance_episode`; `as_of` returns the facts that held then. Recall scans memory nodes; it does not use the vector or full-text indexes yet |
| | `CALL agent.optimizer.record_outcome(question_id, trace_id, reward, used_slots, source)` / `agent.optimizer.tool_stats()` | ✅ | Not in Neo4j. The teleprompter's outcomes (#2131). `record_outcome` writes a judged run's verified reward (0 to 1) onto that run's `USED_TOOL` telemetry (`reward`, `used`, `reward_source`, `rewarded_at`, `attested`), found by the trace id `PlanExecutor::execute_traced` returns; calls outside `used_slots` get 0. `source` is `verifier` (default), `verify_or_refuse`, `synthesis` or `human`; only `human` attests a run, and a later automatic outcome does not withdraw it. `tool_stats` yields `tool, calls, rewarded, learned_hit_rate, heuristic_hit_rate, hit_rate`: the mean verified reward, the executor's guess, and the first of those that exists |
| | `CALL agent.optimizer.select_demos(text, tools_in_scope, k, options)` | ✅ | Not in Neo4j. The teleprompter's example selection (#2131). Picks up to `k` (default 3, at most 50) past judged runs as examples for a new question: only runs a person attested (`require_attested`, default true) with reward at least `min_reward` (0.7), chosen greedily by word similarity, reward, token cost and how many new `tools_in_scope` each adds (weights `w_similarity` 1, `w_reward` 1, `w_token_cost` 0.25, `w_coverage` 0.5). Yields `question_id, trace_id, question, tools, reward, token_cost, attested, similarity, gain`. The judged runs are prepared once and kept until the graph's data changes: with no write between calls it takes about 0.06 ms at 1,000 runs and 2.3 ms at 50,000 (p95); the first call after a write reads them again, about 3.4 ms at 1,000 and 143 ms at 50,000 (release, `teleprompter_select_benchmark`, which prints both). Keeping them up to date write by write instead is the follow-up |
| | `CALL agent.optimizer.compile(signature_id, options)` | ✅ | Not in Neo4j. The teleprompter's compile step (#2131). Splits the attested runs with reward at least `min_reward` (0.7) into training and validation (`val_fraction`, 0.25, by a hash of each run), tries `select_demos` weights and k up to `k_max` (5) against no examples, and keeps the best within `budget_tokens` as a `:PromptVersion` (`signature_id`, `version_hash`, `instruction`, `val_score`, `baseline_score`, `mean_tokens`, `k`, the weights, `demo_questions`, `demo_tools`, `created_at`) with `USES_DEMO` edges to the runs. An identical version is reused, not duplicated. The default scorer predicts each validation question's tool plan from its examples and checks it against the attested one. `:PromptVersion` is exported with the graph; the runs it points at are agent memory and are not, so their questions and plans are copied onto it. Yields `prompt_version_id, version_hash, reused, baseline_score, compiled_score, mean_tokens, k, train_runs, val_runs, candidates_tried` |
| | `CALL db.hybrid.search(fulltextIndex, queryText, vectorIndex, queryVector, {config})` | ✅ | Not in Neo4j. BM25 and vector search fused (Reciprocal Rank Fusion, `rrfK` 60, by default; `fusion: 'weighted'` sums max-normalised scores) into `k` seeds, an optional walk of at most `hops` (≤ 5) over `relTypes` capped at `maxExpanded` nodes, and a rerank adding a decayed graph term. Yields `node, score, fusedScore, graphScore, bm25Rank, bm25Score, vectorRank, vectorScore, foundBy, hops, seed, timings`; `timings` holds milliseconds per stage. Either query may be null; the engine embeds nothing. See [HYBRID-RETRIEVAL.md](HYBRID-RETRIEVAL.md) (#1279) |
| | `CALL feature.lookup(entity, names)` / `feature.value(name, n)` / `feature.vector(names, n)` | ✅ | Not in Neo4j. Serving by entity key (ML-13, #1768): one entity's materialized values, in the order named. `lookup` yields `node, features, values` for a node or its integer id (no row if there is no such node); the functions read the same values per row, so `MATCH (c:Customer) RETURN feature.vector(['spend', 'orders'], c)` joins them into any query. An entity a feature has no value for reads null; an unknown or unmaterialized feature is an error, so a typo does not read as "no value". A node deleted since the materialization reads null, and so does a new node that reuses its id, until the next `materialize`. Reads only: nothing is computed at lookup time |
| | `approx.countDistinct(x)` | ✅ | HyperLogLog, p=14 (16 KB). ~0.81% standard error. Not a bound: the figure describes the spread of estimates, not any one of them. Nulls are not counted, and `1` and `1.0` are one value, so it agrees with `count(DISTINCT x)` |
| | `approx.percentile(x, q)` | ✅ | t-digest, compression 100. Accurate at the tails by construction and approximate near the median — the opposite of a uniform sample, and the right way round for a p99. `null` for no rows, because zero is a value the data might have had |
| | `algo.pageRank` | ✅ | Config map: `algo.pageRank({iterations: 2})` |
| | `algo.wcc` / `algo.scc` | ✅ | |
| | `algo.shortestPath` / `algo.weightedPath` | ✅ | **Positional** args: `algo.shortestPath(0, 2)` |
| | `algo.maxFlow` | ✅ | Positional args |
| | `algo.mst` | ✅ | |
| | `algo.triangleCount` | ✅ | |
| | `algo.cdlp` / `algo.lcc` | ✅ | |
| | `algo.bfs` / `algo.dijkstra` | ❌ | Not registered. The error now redirects to `algo.shortestPath` / `algo.weightedPath` and lists every procedure with its argument shape |
| | `algo.or.solve` | ✅ | Requires write access |
| | `algo.or.constrainedShortestPath`, `algo.or.facilityLocation` (`algo.or.pMedian`), `algo.or.setCover`, `algo.or.maxCoverage`, `algo.or.assignment`, `algo.or.minCostFlow` | ✅ | Not in Neo4j. Graph-native optimisation templates (OPT-06): each reads its problem from labelled nodes, node and relationship properties, and returns **one row** -- the answer and the OPT-09 envelope (`objective`, `feasible`, `gap`, `iterations`, `total_time_ms`). `gap` is 0 when proven optimal and null when it is the best found; `feasible` false says what could not be done. One map of settings (`constrainedShortestPath` also takes a positional source and target). Read-only. Conventions per template in [ALGORITHM-CONVENTIONS.md](ALGORITHM-CONVENTIONS.md) (#1770) |
| | `LOAD PARQUET FROM <path> AS row` | ✅ | Not openCypher (#1098). Streams record batches; each record binds as a map of column → value. Types as `/api/import/parquet` reads them (#2101): `Boolean`; `Int8`-`Int64` and `UInt8`-`UInt32` as integers; `Float32`/`Float64` as floats; `Utf8`/`LargeUtf8`; `Date32`/`Date64` as `Date`; `Timestamp` as `LocalDateTime` without a zone and `ZonedDateTime` with one (an offset or an IANA name, given its offset at that instant); a `List`, `LargeList` or `FixedSizeList` of `Float32` with no null element as a **vector** (an embedding column is ready for `CREATE VECTOR INDEX` with no conversion), and of any other type above as a list. A null cell binds its key to `null` (so `CREATE (:N {a: row.a})` stores no `a`, as with any null). `UInt64` (no `Integer` holds a value above `i64::MAX`), an unknown time zone, a struct or any other type refuses the file and names the column, rather than dropping it. Same `--import-dir` gate as `LOAD CSV`; no `WITH HEADERS`/`FIELDTERMINATOR`. Against `LOAD CSV` on the same 100,000 rows (`benches/parquet_vs_csv_ingest.rs`, release): plain columns 1.07x and 300,000 edges 1.15x faster, since both are bound by the single-core write path (#503); with a 64-d embedding 11.6x faster, because CSV has to split and convert the embedding text and Parquet does not. To create relationships, put `WITH row` before the `MATCH` (`LOAD ... AS row WITH row MATCH (a {id: row.src}), (b {id: row.dst}) CREATE ...`): without it the planner scans every pair of nodes per row (#2640). **Not in the Edge build** (`--no-default-features --features edge`, #1623): there it still parses and plans, and running it is refused by name ([BINARY-SIZE.md](./BINARY-SIZE.md)) |
| | `CALL db.lakehouse.project(mapping)` | ✅ | Not in Neo4j. Loads a set of Parquet tables as nodes and relationships in one call (#2101): `mapping` is `{nodes: [{file, label, id, properties?, rename?}], edges: [{file, type, source: {label, column}, target: {label, column}, properties?, on_missing?}]}`, the same as `samyama import parquet --mapping` takes as YAML ([MOVING-DATA.md](MOVING-DATA.md#parquet-tables-into-a-graph)). Files are opened under the import directory, with `LOAD CSV`'s rules. Types as `LOAD PARQUET`. All or nothing: a refused table removes what the call had created. Yields `nodes_projected, edges_projected, edges_skipped, files, elapsed_ms` |
| **Introspection** | `db.labels` / `db.relationshipTypes` / `db.propertyKeys` | ✅ | Names only, no counts |
| | `db.schema.visualization` | ✅ | Distinct `(:Src)-[:T]->(:Tgt)` triples. Walked only the first 1000 edges of each type until #1348 — the answer was a sample presented as the schema |
| | `db.schema.forLLM(token_budget)` | ✅ | Not openCypher. One call: label counts, property types with null fraction, distinct count and sample values, relationship triples with counts, one example query. Budget defaults to 2000 tokens (estimated at 4 bytes each); a truncated answer says so in the text and in the `complete` column |
| **RDF** | `rdf.sparql(query [, baseIri]) YIELD row` | ✅ | Not openCypher (#2100). SPARQL 1.1 SELECT or ASK over the graph read as RDF, with no copy, as `POST /api/sparql` answers it. One row per solution; `row` maps each bound variable to a Cypher value (typed literals as the value they encode, IRIs as strings), and an unbound variable reads `null`. ASK yields `{result: bool}`. Base defaults to `https://samyama.ai/rdf/`. CONSTRUCT, DESCRIBE and UPDATE are errors, never empty rows. Arguments are string literals |

### Vector index kinds

`CREATE VECTOR INDEX ... OPTIONS {kind: 'ivf', nlist: 256, nprobe: 16}` builds
an in-memory IVF index instead of HNSW (#1975). The vectors are partitioned
into `nlist` lists by k-means, seeded so the same data gives the same lists; a
search ranks the list centroids against the query and scores, exactly, every
vector in the `nprobe` nearest lists. Probing every list is the exact scan.

- `nlist` defaults to about `sqrt(n)` at training time, `nprobe` to
  `max(nlist / 16, 8)`; both are 1–65,536. `{nprobe: N}` (or `{ef: N}`) on
  `db.index.vector.queryNodes` sets it for one query.
- Training waits for 256 vectors (or 8 per declared list), and repeats each
  time the index doubles; until then a search is an exact scan. Inserts after
  training go to their nearest list. Removed and replaced vectors are skipped
  and dropped at the next compaction or training.
- Cosine trains spherical k-means on unit vectors; L2 and inner product
  partition by L2, and inner product probes the lists by dot product.
- A filtered search applies the filter while scanning the lists and probes
  more of them until `k` pass, so it does not come back short.
- A checkpoint generation stores the centroids (`<index>.hnsw.partition.ivf`,
  in the manifest); recovery reassigns each vector to them rather than
  retraining, so it answers as before. The kind is a catalog record of its own.
- `SHOW INDEXES` shows `VECTOR[kind=ivf, nlist=…, nprobe=…, lists=N]`, where
  `lists` is how many it was trained into, 0 while untrained.

Not implemented: a disk-resident (Vamana/DiskANN) index and compressed
IVF-PQ/IVF-SQ codes. IVF keeps full-precision (or fp16) vectors in memory, and
saves the HNSW graph's memory, not the vectors'.

## Known inconsistency

**A label scan yields ascending node id, with or without a `LIMIT`.** Cypher
promises nothing about row order and you should still write `ORDER BY` when the
order matters — but paging is not really a question about order. It used to be
that the unlimited scan sorted its ids while the limited one took an arbitrary
subset of a hash set, so `MATCH (c:Company) RETURN c.name LIMIT 4` was not the
first four rows of the same query without the `LIMIT`, and **`SKIP`/`LIMIT`
paging without `ORDER BY` could skip a row or return one twice** — page 2 came
from a different ordering than page 1. Neo4j has the same freedom and a far more
stable scan in practice, so a query ported from it started dropping rows here
with nothing looking wrong ([#1364](https://github.com/samyama-ai/samyama-graph/issues/1364)).

Fixed by walking the label bitset, whose bits are in id order, so a limited scan
is a prefix of the unlimited one. What is still **not** guaranteed: anything
about the order of rows after an expand, a join, or an aggregation — only the
label scan at the bottom of the plan. Write `ORDER BY` when the answer depends
on it.


Algorithm procedures do not share a calling convention. `algo.pageRank` and `algo.or.solve` take a config map; `algo.shortestPath`, `algo.weightedPath`, `algo.maxFlow`, `algo.mst`, `algo.cdlp` and `algo.lcc` take **positional** arguments. This is still inconsistent, but an unknown or misused name now reports the full list with each procedure's argument shape, so it costs one failed attempt rather than three.

## Maintaining this page

Re-run the probe and update the rows it disagrees with. If a row changes, record the commit in the header. Any row asserted here without a probe backing it is a claim, not a fact — which is how the previous version of this page came to both overstate the headline and understate seven of its own rows.

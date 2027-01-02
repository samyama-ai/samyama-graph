# Samyama Graph — Documentation Index

**Last updated:** 2026-10-29 · **Engine version:** see [Releases](https://github.com/samyama-ai/samyama-graph/releases) — documents below state the version they were verified against

## Primary sources

Most architectural and design information now lives outside this directory:

| Source | What it covers |
|---|---|
| **[The book](https://graph.samyama.cloud/book)** | Narrative architecture, benchmarks, papers, deployment. Sources in `samyama-cloud/book/src/`. |
| **[Engineering Compendium](https://graph.samyama.cloud/book/) → `samyama-cloud/wiki/topics/engineering-compendium.md`** | 38-topic master technical reference (storage, in-memory layout, indexing, query engine, concurrency, distributed, compute). Each entry: where used → how it works → alternatives → honest evaluation → ADR linkage. |
| **[ADR/](./ADR/)** | Architecture Decision Records — the "why" behind every architectural choice (numbered, dated, status-tracked). |

If you're new to the codebase, start with the book; if you're touching a subsystem, read its ADR and the matching Engineering Compendium topic.

## Files in this directory

Every markdown file in this directory is listed below. If you add one, add a
line here — an index that lists some of a directory is worse than no index,
because a reader who does not find a document assumes it does not exist.

That is now a check rather than a request: `tests/docs_index_lists_every_document.rs`
reads this directory and fails if a document or sub-directory is unlisted, if a
relative link here points at nothing, or if the engine's current version has no
release notes. The list was hand-maintained until 2026-09-25 and had drifted to
eight of eighteen documents (#1450).

### Start here

- **[getting-started/](./getting-started/)** — one tutorial per role: [application developer](./getting-started/application-developer.md), [data scientist](./getting-started/data-scientist.md), [AI / agent developer](./getting-started/ai-agent-developer.md) and [DBA](./getting-started/dba.md). CI runs every Cypher block in each, top to bottom, on a fresh graph (DX-07).
- **[TROUBLESHOOTING.md](./TROUBLESHOOTING.md)** — what to do when something does not work.
- **[GLOSSARY.md](./GLOSSARY.md)** — domain and engine terms (MVCC, HNSW, NLQ, MCP, GAK).
- **[MIGRATING-FROM-NEO4J.md](./MIGRATING-FROM-NEO4J.md)** — bringing queries and data across, and the compatibility report that tells you what will run.
- **[MIGRATING-FROM-FALKORDB.md](./MIGRATING-FROM-FALKORDB.md)** — FalkorDB and RedisGraph: the RESP differences (graph key, parameters, reply shape, `--compact`), the Cypher to rewrite, and how to move the data.
- **[LEAVING-SAMYAMA.md](./LEAVING-SAMYAMA.md)** — getting your data out. Documented on purpose: an exit you cannot find is not an exit.
- **[KG-CATALOG.md](./KG-CATALOG.md)** — every public knowledge graph built for Samyama: what it holds, its scale, schema and data licence, where to download it, and a query to start with.
- **[EVALUATION-SETS.md](./EVALUATION-SETS.md)** — `samyama eval-gen`: a question set with gold answers, difficulty labels and unanswerable items generated from any knowledge graph snapshot, re-checkable with `samyama verify` (ML-14).
- **[MOVING-DATA.md](./MOVING-DATA.md)** — `samyama convert`: which formats convert to and from `.sgsnap`, the RDF mapping file and presets, loss reports and exit codes.
- **[MCP.md](./MCP.md)** — `samyama mcp` and `POST /mcp`: the engine's own Model Context Protocol server, its read-only tools and the lazy, progressive and eager tool modes, sessions, how values are bound and answers bounded, and connecting a client.
- **[CRATES.md](./CRATES.md)** — the eight workspace crates, what each is, the dependency graph between them (no cycles, dev-dependencies included), where SDK-driven examples live, and the measured minimum Rust version.
- **[MICRO-TIER.md](./MICRO-TIER.md)** — `samyama --serve-snapshot`: a snapshot served read-only from memory, what it refuses, and the measured 512 MB / one-core floor at 100K and 1M edges (HW-04).
- **[OBSERVABILITY-INGEST.md](./OBSERVABILITY-INGEST.md)** — OpenTelemetry traces, Prometheus/OpenMetrics samples, Kubernetes objects and alerts loaded as one graph, how entities are named across them, and what is counted when something cannot be placed (INT-13).

### The query language

- **[CYPHER-COMPATIBILITY.md](./CYPHER-COMPATIBILITY.md)** — OpenCypher coverage against the TCK, with the pass rate quoted beside its coverage.
- **[GQL-GAP-ANALYSIS.md](./GQL-GAP-ANALYSIS.md)** — a historical planning analysis of possible GQL gaps, explicitly not a GQL conformance claim.
- **[SQL-PGQ-SUBSET.md](./SQL-PGQ-SUBSET.md)** — the read-only SQL/PGQ (`ISO/IEC 9075-16` `GRAPH_TABLE`) and virtual relational-view subset served by `/api/sql` (#2383, #2384).
- **[FULL-TEXT-SEARCH.md](./FULL-TEXT-SEARCH.md)** — the full-text index and how it is queried.
- **[HYBRID-RETRIEVAL.md](./HYBRID-RETRIEVAL.md)** — `db.hybrid.search`: BM25 and vector search fused, a bounded graph expansion around the hits, a rerank, and per-stage timings.
- **[INDEX-CONTRACT.md](./INDEX-CONTRACT.md)** — the six clauses every index structure implements (build, maintain under MVCC, cost, plan, persist, snapshot), and how to add one.
- **[NAMED-SUBGRAPHS.md](./NAMED-SUBGRAPHS.md)** — saved, read-only views of the tenant graph (labels, relationship types and per-label predicates), addressed by name where a graph name goes; nothing is copied.
- **[GDS-COMPATIBILITY.md](./GDS-COMPATIBILITY.md)** — which `gds.*` names resolve here, and which deliberately do not.
- **[ALGORITHM-CONVENTIONS.md](./ALGORITHM-CONVENTIONS.md)** — directedness, weights, self-loops, disconnected components, tie-breaking.
- **[ALGORITHM-SCALE.md](./ALGORITHM-SCALE.md)** — the time budget for PageRank, WCC, Louvain and sampled betweenness at 1 billion edges, the command that checks it, and what has been measured (ALGO-07).

### Guarantees and behaviour under stress

- **[ACID-GUARANTEES.md](./ACID-GUARANTEES.md)** — the transaction model: MVCC, the logical WAL, what durability `SAMYAMA_FSYNC` does and does not buy, and why there is no Raft replication to rely on.
- **[FAILURE-MODES.md](./FAILURE-MODES.md)** — how the engine behaves when things go wrong.
- **[FAULT-INJECTION.md](./FAULT-INJECTION.md)** — the fault suites: failpoints at the WAL, RocksDB and snapshot boundaries, corrupted files, a seeded network simulation of the HTTP write path and LazyFS power loss; what runs on a PR and what nightly, and how to replay a seed.
- **[CHANGE-DATA-CAPTURE.md](./CHANGE-DATA-CAPTURE.md)** — the durable per-tenant change feed: turning it on, reading `GET /api/cdc/events`, the event shapes, and what is guaranteed about order, commits, restarts and retention.
- **[RESOURCE-PROFILES.md](./RESOURCE-PROFILES.md)** — `--profile server|workstation|edge|micro`: RocksDB write buffer, block cache and background-job budgets per class of host, the override flags, and what a profile does not bound yet.
- **[FUZZING.md](./FUZZING.md)** — the property tests, cargo-fuzz targets, Cypher TLP/NoREC oracles and the Miri/ASAN/TSAN lane: how to run each, reproduce a failure from its seed, and the defects they have found that are still open.
- **[QUERY-MEMORY.md](./QUERY-MEMORY.md)** — heap a Cypher query uses while it runs: peak per workload, what is released after success, failure and timeout, behaviour under concurrency, and the CI regression gate.
- **[SOC2-CONTROL-SET.md](./SOC2-CONTROL-SET.md)** — SOC 2 gap analysis (documented, not certified): access control, audit, change management, backup and incident response, each control with its evidence and its gap.
- **[BI-CONNECTIVITY.md](./BI-CONNECTIVITY.md)** — connecting BI tools.
- **[ORCHESTRATION.md](./ORCHESTRATION.md)** — loading the graph from a scheduled pipeline: a retry-safe, parameter-bound load with validation, as reference pipelines for Airflow and Dagster that the test suite runs against a real server.
- **[ORCHESTRATION-AIRFLOW.md](./ORCHESTRATION-AIRFLOW.md)** — how to run the reference DAG in Airflow 3: credential, Connection, params, what a failure means.
- **[ORCHESTRATION-DAGSTER.md](./ORCHESTRATION-DAGSTER.md)** — how to run the reference assets and checks in Dagster.

### Data, provenance and privacy

- **[DATA-HANDLING.md](./DATA-HANDLING.md)** — what leaves the machine and when; the authentication, TLS, audit and at-rest-encryption surfaces.
- **[CRYPTOGRAPHY.md](./CRYPTOGRAPHY.md)** — the primitives in use (TLS 1.3 with hybrid X25519MLKEM768, ChaCha20-Poly1305 snapshots, Argon2id, SHA-256, Ed25519), the test behind each, and what is not claimed.
- **[DATA-PROVENANCE.md](./DATA-PROVENANCE.md)** — how model-generated and ingested data are kept apart.
- **[BIOMEDICAL-EVIDENCE-COMPLIANCE.md](./BIOMEDICAL-EVIDENCE-COMPLIANCE.md)** — default dataset licensing assumptions (CC0, CC-BY, NC-restricted isolation), stated as defaults to review and not as legal advice; edge-level citation provenance; incremental sync discipline (#1280, #1286).
- **[SUPPLY-CHAIN.md](./SUPPLY-CHAIN.md)** — verifying a downloaded release: which artifacts carry signed build provenance and SBOMs, the `gh attestation verify` command and policy for each, and what provenance does not prove.
- **[REPRODUCIBLE-DATASETS.md](./REPRODUCIBLE-DATASETS.md)** — exports addressable by (snapshot hash, query, seed), and rebuilding them byte for byte.
- **[pii-waivers.json](./pii-waivers.json)** — findings from the published-snapshot PII scan that have been reviewed and accepted, each with its reason.

### Interfaces and operations

- **[SDK-API-CLI-ARCHITECTURE.md](./SDK-API-CLI-ARCHITECTURE.md)** — how the Python / TypeScript SDKs, the CLI, and the HTTP / RESP surfaces connect.
- **[AGENT-CONTRACT.md](./AGENT-CONTRACT.md)** — the versioned MCP tool contract: schemas, error format, pagination, result envelopes, idempotency.
- **[AGENT-CHANGE-LIFECYCLE.md](./AGENT-CHANGE-LIFECYCLE.md)** — attributing a write to an agent, reading back what it changed, reverting it while the recorded state still holds, and the Admin-approved schema proposal path; all of it needs `--audit-log`.
- **[VERSIONING.md](./VERSIONING.md)** — what a version number promises: semver for the HTTP API, RESP and the SDKs, the N-1 SDK guarantee and the CI job that checks it, and two minor releases of notice before anything is removed.
- **[QUALITY.md](./QUALITY.md)** — the quality card: test counts, coverage by crate, the gates every change passes, fault injection, conformance and benchmark headlines, each with the release it was measured on.
- **[QUALITY-METRICS-TRIFECTA.md](./QUALITY-METRICS-TRIFECTA.md)** — the three groups of quality metrics (runtime, build/CI and SAST, code and release hygiene): each metric's definition, source, target and owner, with a dated baseline.
- **[CI-QUALITY-GATES.md](./CI-QUALITY-GATES.md)** — which CI jobs block a merge and which only report: the nextest runner and its no-retry policy, the semver and OpenAPI breaking-change gates, diff coverage, mutation testing, SonarQube on the organisation's own server, and why a Community Build cannot gate a pull request.
- **[deprecations.json](./deprecations.json)** — every deprecation: when it was announced, what replaces it, and when it was removed; checked by `tests/deprecations_follow_the_policy.rs`.
- **[API-PARITY.md](./API-PARITY.md)** — generated capability-by-surface matrix (HTTP, RESP, Rust / Python / TypeScript SDKs, MCP); regenerate with `cargo run --release --example feature_matrix`.
- **[AGENT-MEMORY-BENCHMARK.md](./AGENT-MEMORY-BENCHMARK.md)** — Smriti Phase 0: agent memory's RAM per episode, `remember`/`recall`/consolidation cost, Cypher latency while memory is written, the vector index, and the `/api/memory` and `/metrics` lines and alert that watch it (#2243).
- **[RESTORE-TIME.md](./RESTORE-TIME.md)** — restore of the snapshots we publish, phase by phase (read, parse, node build, edge build, finish), with peak memory: building edges is 59–70% of restore, and HW-06 is missed by about 30× (#1174).
- **[BINARY-SIZE.md](./BINARY-SIZE.md)** — the server and Edge build profiles, their measured sizes against HW-05's budgets (the Edge build misses its 15 MB), what the Edge build leaves out and refuses by name, and the size and growth check in `scripts/binary_size.py`.
- **[HARDWARE-TIERS.md](./HARDWARE-TIERS.md)** — the Server, Workstation, Edge, Micro and Browser tiers: hardware, resource targets (mostly unmeasured), each tier's feature manifest and the tests that show it, run by `scripts/tier_suite.py`; and which tiers have no CI hardware yet.
- **[SIMD-KERNELS.md](./SIMD-KERNELS.md)** — the vectorized distance, filter, aggregation and scan kernels (AVX2 / NEON / scalar, chosen at run time), what "the same answer" means for each, the measured speedups, and why the query engine does not call them yet (HW-12).
- **[CONSTRAINED-CLIENTS.md](./CONSTRAINED-CLIENTS.md)** — writing to an Edge node from an ESP32 or Arduino-class device over RESP, and why that surface has no authentication.
- **[EDGE-TIER.md](./EDGE-TIER.md)** — HW-03's measurement: the deterministic 1M-edge knowledge graph, the defined 50-query set (Cypher and vector search), `scripts/edge_tier_p95.py`, and how to run it on a Raspberry Pi 5.
- **[BENCHMARKS.md](./BENCHMARKS.md)** — LDBC SNB Interactive results (SF1 and SF10).
- **[COST.md](./COST.md)** — dollars per million queries, and the smallest machine for 10 million relationships: the measured figures, how each is measured and what it includes (COST-02, COST-05).
- **[SUPPLY-CHAIN-GUARDIAN-DEMO.md](./SUPPLY-CHAIN-GUARDIAN-DEMO.md)** — walkthrough of `supply_chain_demo`: disruption analysis, PageRank, Jaya rerouting and vector search on built-in data, and which of its results are artefacts of that data.
- **[LIVE-CLASSROOM-SESSIONS.md](./LIVE-CLASSROOM-SESSIONS.md)** — live classroom shared-session lifecycle (`ACTIVE` -> `HOST_DISCONNECTED` -> `STOPPED`/`EXPIRED`), 128-bit session ID + 256-bit presenter control token split, capability-grant read-only isolation, TTLs, and step-by-step presenter/participant flow (#2668).

### Sub-directories

- **[ADR/](./ADR/)** — Architecture Decision Records. A record of why a decision was made *when it was made*; they are not refreshed, and old ones are not stale.
- **[release-notes/](./release-notes/)** — per-release notes, current back to [1.7.0](./release-notes/1.7.0.md). Earlier tags (1.0.x, 1.1.0, 1.7.1) have none and are not back-filled.
- **[demos/](./demos/)** — recordings used by the top-level README.
- **[assets/](./assets/)** — images used by the top-level README (the Samyama logo).
- **[optimization/](./optimization/)** — [CEC2017.md](./optimization/CEC2017.md): every single-objective solver on CEC2017 at D10/D30/D50 with 30 seeds, the port's check against the organisers' code, and the generated results tables; [ALGORITHM-SELECTION.md](./optimization/ALGORITHM-SELECTION.md): which solver to try first by problem shape and dimension, derived from those results (OPT-12).

### Retired

The following documents were retired in 2026-05-19 because their content is now better maintained in the Engineering Compendium and the book:

| Retired | Where to look now |
|---|---|
| `ARCHITECTURE.md` | Book Part III (chapters 9–16) + Engineering Compendium §1–§5 |
| `TECH_STACK.md` | Book *Technology Choices* + ADR-001 (Rust), ADR-002 (RocksDB), ADR-003 (RESP), ADR-004 (Raft), ADR-006 (Tokio) |
| `TECHNOLOGY_COMPARISONS.md` | Engineering Compendium *alternatives we considered* sections per topic |

The retirements were content-redundancy cleanups, not architectural changes — see git history for the prior versions.

Retired 2026-10-14 because it no longer described anything in the repository (#1839):

| Retired | Where to look now |
|---|---|
| `optimization/CASE_STUDY_HEALTHCARE.md` | It documented `examples/healthcare_demo.rs`, a Jaya hospital-staffing example that was replaced on 2026-02-06 and deleted on 2026-02-07. For the solvers, see [`crates/samyama-optimization/README.md`](../crates/samyama-optimization/README.md) and [ADR-026](./ADR/ADR-026-rao-optimization-crate.md); for a healthcare allocation problem that runs today, `healthcare_allocation_demo` in [`examples/README.md`](../examples/README.md). |

### Vector benchmark methodology

- **[benchmarks/](./benchmarks/)** — vector benchmark protocols (including the VectorDBBench-case scale protocol and its NDS-05 line), filtered-search strategy costs, graph + vector hybrid queries, recall under churn, checkpoint methodology and the [biomedical-scale protocol](./benchmarks/biomedical-vectors.md) (#1281); documents distinguish implemented scope from measurements still required.
- **[benchmarks/retrieval-quality.md](./benchmarks/retrieval-quality.md)** — retrieval quality on BEIR / MS MARCO (nDCG@10, recall@100, latency) for BM25, dense and client-side RRF, and the competitor script for Elasticsearch, OpenSearch, Weaviate and Qdrant.
- **[DUAL-CSR-CROSSOVER-REPORT.md](./DUAL-CSR-CROSSOVER-REPORT.md)** — ID-only reads at an MVCC snapshot, and bytes per edge of four adjacency layouts; what is implemented and what is not measured (#2590).

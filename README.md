# Samyama Graph

A Rust-native graph-vector database for knowledge graphs, GraphRAG, and AI applications. Query connected data, search vectors and text, and run graph algorithms in one engine.

[Website](https://samyama.dev/) · [Documentation](https://graph.samyama.cloud/book) · [Getting Started Videos](https://samyama.dev/videos) · [Releases](https://github.com/samyama-ai/samyama-graph/releases)

## Getting Started

### Quickstart with Docker (Recommended)

Start Samyama Graph and execute your first graph query in four simple steps.

**Prerequisite:** Docker Desktop or Docker Engine with Docker Compose installed and running.

#### 1. Download the Docker Compose file

[Download docker-compose.yml](https://raw.githubusercontent.com/samyama-ai/samyama-graph/main/docs/getting-started/setup/docker-compose.yml)

Save the file in a new folder. No manual Compose configuration or external API keys are required for the basic setup.

#### 2. Start Samyama Graph

Open a terminal in that folder:

```bash
docker compose up -d
```

#### 3. Verify the server

```bash
docker compose ps
curl -f http://localhost:8080/api/status
```

On Windows PowerShell, use `curl.exe` instead of `curl`.

Continue once the container is running and the API returns a successful status response.

#### 4. Execute your first graph query

Open [Samyama Insights](https://graph.samyama.cloud/), sign up or sign in, and select **Home**. Enter `http://localhost:8080`, click **Connect**, and open the query console. Run:

```cypher graph=people
CREATE (a:Person {name: 'Alice'})
-[:KNOWS]->(b:Person {name: 'Bob'})
RETURN a.name AS person, b.name AS knows
```

**Expected output:**

| person | knows |
| ------ | ----- |
| Alice  | Bob   |

To query without a hosted visualizer account, use the [REST API Quickstart](docs/getting-started/setup/rest-api.md).

#### Stop the server

```bash
docker compose down
```

Your graph data stays in the `samyama-data` volume. `docker compose down -v` deletes it.

**Upgrading from 1.18 or earlier:** older images stored data in `/app/samyama_data` and ran as root. Point the volume at `/data` and follow the upgrade steps in the [Docker Getting Started guide](docs/getting-started/setup/docker-setup.md).

See the [Docker Getting Started guide](docs/getting-started/setup/docker-setup.md) for the full configuration, further queries, and troubleshooting.

### Choose Your Development Path

| Guide | Use it when you want to |
| ----- | ----------------------- |
| [Python Embedded Mode](docs/getting-started/setup/python-embedded.md) | Run directly in Python, without Docker or a separate server. |
| [CLI](docs/getting-started/setup/cli.md) | Query a running server from the terminal. |
| [SDKs](docs/getting-started/setup/sdk.md) | Develop applications in Python, TypeScript/JavaScript, or Rust. |
| [REST API](docs/getting-started/setup/rest-api.md) | Integrate through HTTP without an SDK. |

**Next, a path for your role** — each a short tutorial whose every query CI runs:
[application developer](docs/getting-started/application-developer.md) ·
[data scientist](docs/getting-started/data-scientist.md) ·
[AI / agent developer](docs/getting-started/ai-agent-developer.md) ·
[DBA](docs/getting-started/dba.md).

### Explore More

| Guide | What you will learn |
| ----- | ------------------- |
| [Load and Explore a Knowledge Graph](docs/getting-started/setup/knowledge-graphs.md) | Import an existing knowledge graph, such as DBMS Research, and explore it using Cypher and Samyama Insights. |
| [Vector Search](docs/getting-started/setup/vector-search.md) | Create vector indexes and run similarity searches, without requiring an external API key for basic numeric-vector operations. |

## Core Capabilities

| Capability | Description |
| ---------- | ----------- |
| Graph Database | Model connected data with nodes, relationships, and openCypher queries. |
| Vector Search | Search embeddings using native HNSW indexes. |
| Full-Text Search | Find text matches within graph data. |
| Hybrid Retrieval | Combine graph traversal with similarity and text-based retrieval. |
| Graph Algorithms | Analyze connectivity, paths, centrality, and communities. |
| AI and Agent Integration | Connect graph data to GraphRAG, NLQ, and MCP-based workflows. |
| Operational Capabilities | Explore persistence, transactions, monitoring, and deployment options. |

## Demos, Use Cases and Knowledge Graphs

- [Demo Videos](https://samyama.dev/videos) — watch practical demonstrations of Samyama Graph across domains.
- [Use Cases](https://samyama.dev/use-cases) — explore real-world applications of Samyama Graph.

### Featured demo: four public datasets, one graph, one query

We loaded the entire PubMed corpus plus ClinicalTrials.gov, Reactome pathways and
DrugBank into **one graph** — 74M nodes, 1B edges on a single machine — then
asked *"what drugs are most tested in cancer clinical trials?"*

```cypher graph=pubmed-sample
MATCH (m:MeSHTerm)<-[:ANNOTATED_WITH]-(a:Article)
      -[:REFERENCED_IN]->(t:ClinicalTrial)-[:TESTS]->(i:Intervention)
WHERE m.name = 'Neoplasms'
RETURN i.name, count(DISTINCT t) AS trials
ORDER BY trials DESC LIMIT 5
```

| Drug | Trials |
|------|--------|
| **Placebo** | **521** |
| Pembrolizumab | 137 |
| Carboplatin | 106 |
| Paclitaxel | 106 |
| Cyclophosphamide | 98 |

**10.3 seconds.** One query. Four databases. No ETL between the four sources —
they are joined at query time on shared identifiers.

That is query `XK02`: 10,250.2 ms in
[`verified-results.csv`](https://graph.samyama.cloud/book/data/benchmark/verified-results.csv),
measured 2026-04-02 on one r6a.8xlarge and not re-measured since. 96 of the 100
queries in that suite return real data. Per-row provenance and caveats are in
[docs/BENCHMARKS.md](docs/BENCHMARKS.md#biomedical-scale-and-cross-kg-queries).

| ID | Query | Time | First row (CSV) |
|----|-------|------|-----------------|
| XK02 | Cancer → Trial interventions | 10.3s | Placebo (521 trials) |
| XK07 | Cancer trial sites by country | 4.2s | United States (4,062) |
| XK08 | NCI-funded → Trial interventions | 20.5s | Placebo (933) |

[See all 100 queries →](https://graph.samyama.cloud/book/biomedical_benchmark.html)

### More demos and knowledge graphs

- [Knowledge Graph Catalog](docs/KG-CATALOG.md) — explore published domain-specific graphs.
- [Case Studies](case_studies/) — run demonstrations on real datasets.
- [Examples](examples/README.md) — find runnable programs, loaders, and query examples.

## Benchmarks and Quality

| Suite | Result |
|-------|--------|
| openCypher TCK | 3,845 / 3,847 evaluated scenarios, 98.7% corpus coverage (2026-09-15) |
| LDBC SNB Interactive (SF1) | 21/21 complete, 21/21 return rows (`CH-BENCH-LDBC`) |
| LDBC SNB BI (SF1) | 20/20 complete, 0 timeouts (`CH-BENCH-LDBC`) |
| LDBC Graphalytics | 22/22 agree with the LDBC reference at S and M, up to 129M edges (`CH-BENCH-GALX`; see docs/BENCHMARKS.md) |
| HIER (subsumption and roll-up) | Latest: **108/108 agree** — `benches/hier/results/PROVENANCE.json`, engine commit `30d0731` with `"dirty": true`, so it is not a reproducible commit; 4 further corpus queries are specified but uncontrolled and are not in that denominator. Covers ground LDBC and FinBench do not |
| Memory | 200 resident bytes per edge on SNB SF10, 176M edges (`CH-MEM-01`, against a 256 B/edge target) |
| Cross-KG biomedical | 96 / 100 queries return real data, measured 2026-04-02 — the featured demo above |

These run in-tree; LDBC certification is a formal third-party process we have not been through. The published benchmark results are tied to recorded versions, workloads, and test environments. See the [benchmarks](docs/BENCHMARKS.md) and [quality metrics](docs/QUALITY.md) for the complete results, qualifications, and methodology.

## Research and Publications

Learn about the architecture of Samyama Graph and its application to knowledge graphs and AI.

- [Unified graph-vector database research](https://arxiv.org/abs/2603.08036)
- [Biomedical knowledge graphs at scale](https://arxiv.org/abs/2603.15080)
- [Knowledge graphs for industrial asset operations](https://arxiv.org/abs/2605.26874)
- [Graph-grounded optimization](https://arxiv.org/abs/2605.12204)

## Ecosystem

- [Samyama Insights](https://graph.samyama.cloud/) — browser-based graph visualization and querying.
- [GraphRAG](https://github.com/samyama-ai/graphrag-rs) — graph-based retrieval and document workflows.

## Documentation

| Resource | Link |
| -------- | ---- |
| Getting Started | [Getting Started guides](docs/getting-started/README.md) |
| Cypher compatibility | [CYPHER-COMPATIBILITY.md](docs/CYPHER-COMPATIBILITY.md) |
| API specification | [OpenAPI](openapi/openapi.yaml) |
| Architecture and documentation index | [docs/README.md](docs/README.md) |
| Data handling and authentication | [DATA-HANDLING.md](docs/DATA-HANDLING.md) |
| Migration | [Neo4j](docs/MIGRATING-FROM-NEO4J.md) · [FalkorDB/RedisGraph](docs/MIGRATING-FROM-FALKORDB.md) |
| Troubleshooting | [TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) |
| Release notes | [Release notes](docs/release-notes/) |

## Contributing

Contributions to documentation, tests, examples, bug fixes, and features are welcome.

Read the [Contributor Onboarding Guide](CONTRIBUTING.md) to understand the repository, install the development dependencies, validate changes, and submit your first pull request.

- [Open an issue](https://github.com/samyama-ai/samyama-graph/issues)
- [Roadmap](ROADMAP.md)
- [Support](SUPPORT.md)

## Releases and Repository Policy

Use a supported, tested release version for reproducible deployments. From v1.21.0, every release tarball, `.deb`, `.rpm` and Docker image is signed; follow the [release verification guide](docs/SUPPLY-CHAIN.md) to check what you downloaded.

Pull requests target `dev`; tagged releases are published from `main`. See the [contributor guide](CONTRIBUTING.md) for the workflow.

## Enterprise Edition

For enterprise deployments, additional capabilities, and support, visit [samyama.dev](https://samyama.dev/).

## License

Samyama Graph is released under the [Apache License 2.0](LICENSE).

<p align="center">
  <h1 align="center">Samyama Graph</h1>
  <p align="center">A Rust-native graph-vector database for GraphRAG, knowledge graphs, and billion-edge analytics.</p>
  <p align="center">
    <strong>99.9% of the openCypher TCK's evaluated scenarios pass · LDBC SNB Interactive 21/21 and BI 20/20, no timeouts · 1B edges on one machine</strong>
  </p>
  <p align="center">
    <a href="https://github.com/samyama-ai/samyama-graph/releases"><img src="https://img.shields.io/badge/version-1.21.0-blue" alt="Version"></a>
    <a href="https://github.com/samyama-ai/samyama-graph/actions/workflows/ci.yml"><img src="https://github.com/samyama-ai/samyama-graph/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
    <a href="docs/QUALITY.md"><img src="https://img.shields.io/badge/quality-tests_%C2%B7_coverage_%C2%B7_QA-brightgreen" alt="Quality card"></a>
    <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache_2.0-blue" alt="License"></a>
    <a href="https://graph.samyama.cloud/book/"><img src="https://img.shields.io/badge/book-read_the_docs-orange" alt="Book"></a>
    <a href="https://chat.whatsapp.com/Jjjkb3uWRDi1YMdfffaD9d"><img src="https://img.shields.io/badge/community-WhatsApp-25D366?logo=whatsapp&logoColor=white" alt="WhatsApp Community"></a>
  </p>
</p>

---

## What it is

Samyama Graph stores, queries, searches and analyses connected data in one
system: graph traversal, openCypher-style querying, HNSW vector search, graph
algorithms and Redis-compatible access, with no separate vector store to keep in
sync.

People use it for GraphRAG, knowledge graphs, AI-agent memory, biomedical and
clinical graphs, and fraud, investigation and dependency analysis. The demos and
benchmarks below are the short version of why.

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

See the [Docker Getting Started guide](docs/getting-started/setup/docker-setup.md) for the full configuration, further queries, and troubleshooting.

### Choose Your Development Path

| Guide | Use it when you want to |
| ----- | ----------------------- |
| [Python Embedded Mode](docs/getting-started/setup/python-embedded.md) | Run directly in Python, without Docker or a separate server. |
| [CLI](docs/getting-started/setup/cli.md) | Query a running server from the terminal. |
| [SDKs](docs/getting-started/setup/sdk.md) | Develop applications in Python, TypeScript/JavaScript, or Rust. |
| [REST API](docs/getting-started/setup/rest-api.md) | Integrate through HTTP without an SDK. |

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
- [Knowledge Graph Catalog](docs/KG-CATALOG.md) — explore published domain-specific graphs.
- [Case Studies](case_studies/) — run demonstrations on real datasets.
- [Examples](examples/README.md) — find runnable programs, loaders, and query examples.

## Benchmarks and Quality

| Suite | Published Result |
| ----- | ---------------- |
| openCypher TCK | 3,845 of 3,847 evaluated scenarios pass (99.9%; 98.7% corpus coverage, measured 15 September 2026) |
| LDBC SNB Interactive | 21 of 21 queries at SF1 |
| LDBC SNB BI | 20 of 20 queries at SF1, without timeouts |
| HIER (subsumption and roll-up) | Latest: **108/108 agree** — `benches/hier/results/PROVENANCE.json`, engine commit `30d0731` with `"dirty": true`, so it is not a reproducible commit; 4 further corpus queries are specified but uncontrolled and are not in that denominator |
| Cross-KG biomedical | 96 / 100 queries return real data, measured 2026-04-02 |

**10.3 seconds.** One query. Four databases. The cross-KG query `XK02` joins PubMed, ClinicalTrials.gov, Reactome and DrugBank in one graph (74M nodes, 1B edges, one machine): 10,250.2 ms in [`verified-results.csv`](https://graph.samyama.cloud/book/data/benchmark/verified-results.csv), measured 2026-04-02 and not re-measured since.

| ID | Query | Time | First row |
| -- | ----- | ---- | --------- |
| XK02 | Cancer → Trial interventions | 10.3s | Placebo (521 trials) |

The published benchmark results are tied to recorded versions, workloads, and test environments. See the [benchmarks](docs/BENCHMARKS.md) and [quality metrics](docs/QUALITY.md) for the complete results, qualifications, and methodology.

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

Use a supported, tested release version for reproducible deployments. Follow the [release verification guide](docs/SUPPLY-CHAIN.md).

Pull requests target `dev`; tagged releases are published from `main`. See the [contributor guide](CONTRIBUTING.md) for the workflow.

## Enterprise Edition

For enterprise deployments, additional capabilities, and support, visit [samyama.dev](https://samyama.dev/).

## License

Samyama Graph is released under the [Apache License 2.0](LICENSE).

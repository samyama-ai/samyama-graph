<p align="center">
  <a href="https://samyama.dev/">
    <img src="docs/assets/samyama-logo.png" width="96" height="96" alt="Samyama logo" />
  </a>
</p>

<h1 align="center">Samyama Graph</h1>

<p align="center"><strong>Where graphs meet vectors.</strong></p>

<p align="center">
  A Rust-native graph-vector database for knowledge graphs, GraphRAG, graph analytics, and AI applications.
</p>

<p align="center">
  <a href="https://github.com/samyama-ai/samyama-graph/releases"><img alt="Version" src="https://img.shields.io/badge/version-1.22.0-blue?style=flat-square" /></a>
  <a href="https://github.com/samyama-ai/samyama-graph/releases"><img alt="Latest release" src="https://img.shields.io/github/v/release/samyama-ai/samyama-graph?sort=semver&amp;style=flat-square" /></a>
  <a href="https://github.com/samyama-ai/samyama-graph/actions/workflows/publish-docker.yml"><img alt="Docker publish workflow" src="https://github.com/samyama-ai/samyama-graph/actions/workflows/publish-docker.yml/badge.svg" /></a>
  <a href="LICENSE"><img alt="License" src="https://img.shields.io/github/license/samyama-ai/samyama-graph?style=flat-square" /></a>
  <a href="docs/QUALITY.md"><img alt="Quality card" src="https://img.shields.io/badge/quality-tests_%C2%B7_coverage_%C2%B7_QA-brightgreen?style=flat-square" /></a>
  <a href="https://www.rust-lang.org/"><img alt="Rust" src="https://img.shields.io/badge/Rust-engine-000000?logo=rust&amp;style=flat-square" /></a>
  <a href="#quickstart-with-docker-recommended"><img alt="Docker" src="https://img.shields.io/badge/Docker-ready-2496ED?logo=docker&amp;logoColor=white&amp;style=flat-square" /></a>
</p>

<p align="center">
  <a href="https://samyama.dev/">Website</a> ·
  <a href="https://graph.samyama.cloud/book">Documentation</a> ·
  <a href="https://samyama.dev/videos">Demo Videos</a> ·
  <a href="https://samyama.dev/use-cases">Use Cases</a> ·
  <a href="https://github.com/samyama-ai/samyama-graph/releases">Releases</a>
</p>

---

## Why Samyama Graph?

Samyama Graph brings connected data, semantic retrieval, and graph analytics together in one database. Build applications that understand both what data means and how it relates to other data.

- **Unified retrieval:** Use openCypher, HNSW vector search, full-text search, and graph algorithms against the same connected data.
- **Flexible deployment:** Run the Rust-native engine as a server or embed it directly into supported applications.
- **AI-ready:** Build knowledge graphs, GraphRAG applications, and agent workflows using native graph capabilities and MCP integration.

[Try the live browser demo](https://samyama.dev/demo) or follow the Quickstart below to run your own instance.

## Getting Started

### Quickstart with Docker (Recommended)

Start a local Samyama Graph instance and execute your first Cypher query in four simple steps.

**Prerequisite:** Docker Desktop or Docker Engine with Docker Compose installed and running.

#### 1. Download the Docker Compose file

**[⬇ Download docker-compose.yml](https://raw.githubusercontent.com/samyama-ai/samyama-graph/main/docs/getting-started/setup/docker-compose.yml)**

Save the file in a new folder. The basic setup does not require an external embedding or LLM API key or manual Compose configuration.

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

To query without a hosted visualizer account, or if the browser cannot connect to the local server, use the [REST API Quickstart](docs/getting-started/setup/rest-api.md). For browser connection troubleshooting, see the [Docker guide](docs/getting-started/setup/docker-setup.md).

#### Stop the server

```bash
docker compose down
```

The configured named volume preserves persisted graph data. See the [Docker Getting Started guide](docs/getting-started/setup/docker-setup.md) for configuration, troubleshooting, and deployment guidance.

### Install the prebuilt server (no sudo)

```bash
curl -fsSL https://raw.githubusercontent.com/samyama-ai/samyama-graph/main/scripts/install.sh | sh
samyama    # RESP on :6379, HTTP on :8080
```

[`scripts/install.sh`](scripts/install.sh) downloads the release tarball for
this machine, checks it against the release's `.sha256` before unpacking, checks
it runs, and puts `samyama` in `~/.local/bin`. Linux x86_64 and arm64; macOS
x86_64 and Apple Silicon from the first release after #2200. Set
`SAMYAMA_VERSION=1.22.0` for a particular release, or `SAMYAMA_INSTALL_DIR` for
another directory. The checksum proves the download is intact; who built it is
checked with the release's [signed provenance](docs/SUPPLY-CHAIN.md).

### Verify what you downloaded

From v1.22.0, every release tarball, `.deb`, `.rpm` and Docker image carries a
signed build provenance: which workflow in this repository built it, from which
commit. Check it with the [GitHub CLI](https://cli.github.com/) before you run it:

```bash
V=1.22.0
COMMIT=$(gh api repos/samyama-ai/samyama-graph/commits/v$V --jq .sha)

# a tarball, .deb or .rpm from the GitHub Release
gh attestation verify samyama-v$V-x86_64-unknown-linux-gnu.tar.gz \
  --repo samyama-ai/samyama-graph \
  --signer-workflow samyama-ai/samyama-graph/.github/workflows/tag-release.yml \
  --source-digest "$COMMIT" --deny-self-hosted-runners

# the Docker image
gh attestation verify oci://ghcr.io/samyama-ai/samyama-graph:$V \
  --repo samyama-ai/samyama-graph \
  --signer-workflow samyama-ai/samyama-graph/.github/workflows/publish-docker.yml \
  --source-digest "$COMMIT" --deny-self-hosted-runners
```

No output and exit code 0 means it verified. The crates, SBOMs, the record of
the checks a release passed, and what provenance does not prove are in
[docs/SUPPLY-CHAIN.md](docs/SUPPLY-CHAIN.md).

### Choose Your Development Path

| Guide | Use it when you want to |
| ----- | ----------------------- |
| [Python Embedded Mode](docs/getting-started/setup/python-embedded.md) | Run directly in Python, without Docker or a separate server. |
| [CLI](docs/getting-started/setup/cli.md) | Query a running server from the terminal. |
| [SDKs](docs/getting-started/setup/sdk.md) | Develop applications in Python, TypeScript/JavaScript, or Rust. |
| [REST API](docs/getting-started/setup/rest-api.md) | Integrate through HTTP without an SDK. |

### Clients

| Language | Install | Connect |
|----------|---------|---------|
| Python | `pip install samyama` | `SamyamaClient.connect("http://localhost:8080")`, or `SamyamaClient.embedded()` to run the engine in-process |
| TypeScript | `npm install samyama-sdk` | `SamyamaClient.connectHttp("http://localhost:8080")` (ESM, Node 18+) |
| Rust | `samyama-sdk = { git = "https://github.com/samyama-ai/samyama-graph", tag = "v1.22.0" }` — `samyama-sdk` is not on crates.io yet | `RemoteClient` over HTTP, or `EmbeddedClient::new()` in-process |

Any Redis client also works over RESP on port 6379. Details:
[Python](sdk/python/README.md) · [TypeScript](sdk/typescript/README.md) ·
[Rust](crates/samyama-sdk/README.md).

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

| Capability | What it enables |
| ---------- | --------------- |
| Graph database | Model entities and relationships, traverse paths, and query connected data using openCypher. |
| Vector search | Compare embeddings with native HNSW indexes and retrieve similar nodes. |
| Full-text search | Retrieve graph data by textual relevance. |
| Hybrid retrieval | Combine graph patterns, vector similarity, and text retrieval for contextual results. |
| Graph algorithms | Analyze paths, connectivity, ranking, and communities. |
| GraphRAG and AI agents | Ground application and agent responses in connected data; integrate with MCP tools. |
| Embedded and client access | Develop in-process or connect a running server through HTTP and RESP, using supported SDKs and clients. |
| Database operations | Work with persistent storage, transactions, and operational monitoring. |

For detailed specifications and examples, see the [engine documentation](docs/README.md) and [Cypher compatibility guide](docs/CYPHER-COMPATIBILITY.md).

## Samyama Insights

[Samyama Insights](https://graph.samyama.cloud/) is the browser-based console for connecting to a Samyama Graph server, exploring its schema and relationships, and executing Cypher queries.

- Query connected data and inspect results.
- Explore graph structure and schema.
- Import supported datasets and snapshots.
- Access additional analysis, vector search, and natural-language tools when available for the connected deployment and edition.

<p align="center">
  <a href="https://samyama.dev/videos">
    <img src="https://i.ytimg.com/vi/wYP3JfAGf4U/sddefault.jpg" width="560" alt="Official DBMS Research Knowledge Graph demonstration preview" />
  </a>
</p>
<p align="center"><em>Official DBMS Research Knowledge Graph demo preview — explore a real research graph in Samyama Insights.</em></p>

[Open Samyama Insights](https://graph.samyama.cloud/) · [Explore the Insights features](https://samyama.dev/insight) · [Watch the demo videos](https://samyama.dev/videos)

## Demos, Use Cases and Knowledge Graphs

Explore practical examples of Samyama Graph across domains:

| Domain | Example applications |
| ------ | -------------------- |
| Banking and financial services | Transaction analysis, connected risk models, and market structure. |
| Healthcare and life sciences | Clinical trials, drug interactions, biomedical discovery, and evidence graphs. |
| Cybersecurity | Threat intelligence, infrastructure relationships, and connected investigations. |
| Research and computer science | Database research, publications, and open research problems. |
| Enterprise and industry | Supply-chain dependencies, assets, customer relationships, and operational intelligence. |
| AI and agentic systems | GraphRAG applications, graph-grounded retrieval, and MCP-based agents. |

- [Demo Videos](https://samyama.dev/videos) — watch recorded workflows and explore domain demonstrations.
- [Use Cases](https://samyama.dev/use-cases) — discover applications across industries.
- [Knowledge Graph Catalog](docs/KG-CATALOG.md) — find published graphs, sources, downloads, and starter queries.
- [Case Studies](case_studies/) — explore reproducible demonstrations on real data.
- [Examples](examples/README.md) — find runnable programs, loaders, and query examples.

To get hands-on with an existing graph, follow the [Knowledge Graph Loading and Exploration guide](docs/getting-started/setup/knowledge-graphs.md).

## Benchmarks and Quality

Samyama Graph publishes workload-specific results with methodology and reproducibility details.

### Engine conformance

| Suite | Published result |
| ----- | ---------------- |
| openCypher TCK | 3,845 / 3,847 evaluated scenarios pass (99.9%; 98.7% corpus coverage, measured 15 September 2026). |
| LDBC SNB Interactive (SF1) | 21 / 21 queries completed and returned rows. |
| LDBC SNB BI (SF1) | 20 / 20 queries completed, with no timeouts. |
| HIER (subsumption and roll-up) | Latest: **108/108 agree** — `benches/hier/results/PROVENANCE.json`, engine commit `30d0731` with `"dirty": true`, so it is not a reproducible commit; 4 further corpus queries are specified but uncontrolled and are not in that denominator. |
| Cross-KG biomedical | 96 / 100 queries return real data, measured 2026-04-02. |

These are in-repository measurements, not a claim of formal LDBC certification. See the [benchmark report](docs/BENCHMARKS.md) for the recorded versions, environments, and caveats.

### Cross-KG query

**10.3 seconds.** One query. Four databases. The cross-KG query `XK02` joins PubMed, ClinicalTrials.gov, Reactome and DrugBank in one graph (74M nodes, 1B edges, one machine): 10,250.2 ms in [`verified-results.csv`](https://graph.samyama.cloud/book/data/benchmark/verified-results.csv), measured 2026-04-02 and not re-measured since.

| ID | Query | Time | First row |
| -- | ----- | ---- | --------- |
| XK02 | Cancer → Trial interventions | 10.3s | Placebo (521 trials) |

### Published single-node scale results

| Workload | Dataset scale | Release / environment |
| -------- | ------------- | --------------------- |
| OpenAlex citation graph bulk load | 153.97M nodes / 2.05B edges | v1.13.0, November 2026; AWS r6i.24xlarge (96 vCPU, 743 GiB RAM). |
| Federation from 24 sources | 328.13M nodes / 1.44B edges | v1.14.0, November 2026; AWS r7i.24xlarge (96 vCPU, 768 GiB RAM). |

Source: [Published Samyama benchmarks](https://samyama.dev/benchmarks). These are historical platform benchmark runs on the specified infrastructure, not capacity or performance guarantees for a local Quickstart or every edition.

[Full Benchmarks](docs/BENCHMARKS.md) · [Quality Metrics](docs/QUALITY.md) · [Benchmark Dashboard](https://samyama.dev/benchmarks)

## Research and Publications

Selected research on the engine, knowledge graph federation, graph-grounded optimization, and applications:

| Publication | Topic |
| ----------- | ----- |
| [Samyama: A Unified Graph-Vector Database](https://arxiv.org/abs/2603.08036) | Database architecture, optimization, enrichment, and hardware acceleration. |
| [Open Biomedical Knowledge Graphs at Scale](https://arxiv.org/abs/2603.15080) | Knowledge graph construction, federation, and AI-agent access. |
| [Knowledge Graphs as the Missing Data Layer for LLM-Based Industrial Asset Operations](https://arxiv.org/abs/2605.26874) | Grounding industrial asset workflows in connected data. |
| [Graph-Grounded Optimization](https://arxiv.org/abs/2605.12204) | Optimization methods and formulation over knowledge graphs. |

See the [publication tracker](https://graph.samyama.cloud/book/publication_tracker.html) for current revisions, venue status, and related work. For citation information, see [CITATION.cff](CITATION.cff).

## Ecosystem and Integrations

| Component | Purpose |
| --------- | ------- |
| [Samyama Graph](https://github.com/samyama-ai/samyama-graph) | The open-source database engine. |
| [Samyama Insights](https://graph.samyama.cloud/) | Browser-based querying and exploration. |
| [GraphRAG](https://github.com/samyama-ai/graphrag-rs) | Document ingestion and graph-based retrieval workflows. |
| [Knowledge Graphs](docs/KG-CATALOG.md) | Published domain-specific data and graph examples. |
| [MCP and agent integration](https://samyama.dev/mcp) | Graph access for compatible AI-agent workflows. |
| [The Book](https://graph.samyama.cloud/book) | Architecture, guides, research, and benchmarks. |

## Documentation

| Resource | Link |
| -------- | ---- |
| Getting Started | [Getting Started guides](docs/getting-started/README.md) |
| Cypher compatibility | [CYPHER-COMPATIBILITY.md](docs/CYPHER-COMPATIBILITY.md) |
| API specification | [OpenAPI](openapi/openapi.yaml) |
| Architecture and documentation index | [docs/README.md](docs/README.md) |
| Data handling and authentication | [DATA-HANDLING.md](docs/DATA-HANDLING.md) |
| Migration | [Neo4j](docs/MIGRATING-FROM-NEO4J.md) · [FalkorDB/RedisGraph](docs/MIGRATING-FROM-FALKORDB.md) |
| Troubleshooting and failure modes | [Troubleshooting](docs/TROUBLESHOOTING.md) · [Failure modes](docs/FAILURE-MODES.md) |
| Release verification | [Supply chain and signed provenance](docs/SUPPLY-CHAIN.md) |
| Release notes | [Release notes](docs/release-notes/) |

## Contributing

We welcome contributions to documentation, examples, tests, bug fixes, and features.

Start with the [contributor setup guide](docs/getting-started/setup/contributing.md) to set up a development environment, build, test and submit your first pull request. The [Contributor Onboarding Guide](CONTRIBUTING.md) has the full rules.

- [Browse and report issues](https://github.com/samyama-ai/samyama-graph/issues)
- [Code of Conduct](CODE_OF_CONDUCT.md)
- [Security Policy](SECURITY.md)

## Roadmap and Releases

- [Roadmap](ROADMAP.md) — review planned work and priorities.
- [GitHub Releases](https://github.com/samyama-ai/samyama-graph/releases) — download published versions.
- [Release notes](docs/release-notes/) — see changes and compatibility information.
- [Verify release artifacts](docs/SUPPLY-CHAIN.md) — check signed build provenance and release details.

Use a tested, supported release version for reproducible deployments.

## Canonical Repository & Release Pinning

GitHub ([`samyama-ai/samyama-graph`](https://github.com/samyama-ai/samyama-graph)) is the canonical repository (`dev` for pull requests, `main` for tagged `vX.Y.Z` releases); downstream mirrors (such as `gitlab.com/samyama-ai/samyama-graph`) track `main` and `refs/tags/v*` strictly by fast-forward. Domain knowledge-graph specs and benchmark manifests should pin a released semver tag (e.g. `v1.19.0`) rather than a remote-specific commit SHA and record the server's reported engine version — see [CONTRIBUTING.md](CONTRIBUTING.md#canonical-remote-mirrors-and-spec-version-pinning).

## Enterprise Edition

Samyama Graph's open-source edition provides the core engine and query capabilities. The Enterprise Edition adds options for production operations, backup and disaster recovery, administration, and enterprise support.

[Compare editions](https://samyama.dev/editions) · [See use cases](https://samyama.dev/use-cases)

## Community and Support

- Have a technical question? See the [documentation](https://graph.samyama.cloud/book) and [support guide](SUPPORT.md).
- Found a defect or have a feature request? [Open a GitHub issue](https://github.com/samyama-ai/samyama-graph/issues).
- Need enterprise deployment assistance? Visit [samyama.dev](https://samyama.dev/).

## License

Samyama Graph is released under the [Apache License 2.0](LICENSE).

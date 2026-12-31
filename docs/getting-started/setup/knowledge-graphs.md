# Load and Explore a Knowledge Graph

Load a ready-made, real-world knowledge graph into Samyama Graph and explore it
in four steps. This guide uses the **DBMS Research Knowledge Graph**, a graph of
database research (problems, researchers, papers, algorithms and more),
published as a ready-to-import `.sgsnap` snapshot.

This guide is optional. You do not need it to finish the basic
[Docker setup](docker-setup.md).

## Prerequisites

- A running Samyama Graph server at `http://localhost:8080`. For a local
  server, follow the [Docker setup](docker-setup.md) guide first.
- [Samyama Insights](https://graph.samyama.cloud/) or another HTTP client, such
  as curl or the [REST API](rest-api.md) examples.
- No external API key is needed to import the graph and run ordinary graph
  queries. Generating new text embeddings (optional, below) needs an embedding
  provider and its API key.

## Step 1: Download the knowledge graph snapshot

| Knowledge Graph | Description | Size | Download |
|---|---|---|---|
| DBMS Research Knowledge Graph | Database management systems research | 12.8 MB | **[⬇ Download dbms-research.sgsnap](https://github.com/samyama-ai/samyama-graph/releases/download/kg-snapshots-v10/dbms-research.sgsnap)** |

Save the snapshot in the same folder as `docker-compose.yml` and open a
terminal in that folder.

Example locations:

- Windows: `C:\samyama-graph\dbms-research.sgsnap`
- Linux/macOS: `./samyama-graph/dbms-research.sgsnap` (relative to the parent folder)

The commands below assume the terminal is already in the `samyama-graph`
folder.

## Step 2: Import the snapshot

The server serves a single graph, `default`, and the snapshot is imported into
it. No tenant needs to be created. Start from an empty graph (a fresh Docker
volume, or see [Repeating the import](#repeating-the-import)).

**Linux / macOS**

```bash
curl -X POST http://localhost:8080/api/snapshot/import \
  -F "file=@./dbms-research.sgsnap"
```

**Windows (PowerShell)**

```powershell
curl.exe -X POST http://localhost:8080/api/snapshot/import `
  -F "file=@./dbms-research.sgsnap"
```

Use `curl.exe` on Windows so PowerShell does not run its own `curl` alias.

## Step 3: Verify the import

**Expected response (relevant fields):**

```json
{
  "status": "ok",
  "nodes_imported": 20019,
  "edges_imported": 39393,
  "vector_indices_rebuilt": 2
}
```

Check the server totals:

```bash
curl http://localhost:8080/api/status
```

`storage` should show `"nodes":20019` and `"edges":39393`.

**What is in the graph:**

| Label | Nodes |
|---|---|
| Person | 5,193 |
| FutureDirection | 3,825 |
| Paper | 2,962 |
| Algorithm | 2,808 |
| Bound | 2,106 |
| Institution | 1,407 |
| Problem | 1,053 |
| Venue | 480 |
| System | 108 |
| Topic | 35 |
| Concept | 34 |
| ComputationModel | 8 |

There are 13 relationship types. Every `Problem` and `Topic` node has a
1024-dimensional `embedding`, and both vector indexes are rebuilt automatically
on import.

### Repeating the import

Importing the same snapshot again adds a second copy (40,038 nodes). To import
again, first clear the graph:

```cypher
MATCH (n) DETACH DELETE n
```

or start with a fresh Docker volume (`docker compose down -v`, which deletes
all graph data).

## Step 4: Explore the imported knowledge graph

1. Open [Samyama Insights](https://graph.samyama.cloud/) and connect to
   `http://localhost:8080`.
2. Open the query console and run the sample queries.

**Query 1: Explore research problems**

```cypher
MATCH (p:Problem)
RETURN p.title AS problem
LIMIT 5
```

**Example result:**

| problem |
|---|
| Acyclic Join Dependency Recognition |
| Relational Algebra Equivalence with Aggregation |
| Optimal Bag-Semantics CQ Equivalence |
| Boundedness of Recursive Dependencies |
| Cardinality Constraints in the Chase |

**Query 2: Explore relationships between researchers and problems**

```cypher
MATCH (r:Person)-[:ACTIVE_ON]->(p:Problem)
RETURN r.name AS researcher, p.title AS problem
LIMIT 5
```

**Example result:**

| researcher | problem |
|---|---|
| Barceló | Boundedness of Recursive Dependencies |
| Benedikt | Boundedness of Recursive Dependencies |
| Cate | Boundedness of Recursive Dependencies |
| Gottlob | Boundedness of Recursive Dependencies |
| Bertossi | Certain Answers Over Inconsistent Databases |

`LIMIT` without `ORDER BY` may return different rows on another server; each
query returns up to five rows. There are 1,275 `ACTIVE_ON` relationships in
total. Where Insights offers it, switch between table and graph view.

## Optional: Configure the embedding model for semantic exploration

The graph already contains precomputed embeddings. Import and Cypher queries do
not need an embedding provider. To search the graph with natural-language text,
enable an embedding model so the server can turn your text into a query
embedding.

### 1. Update the existing Docker Compose file

Open `docker-compose.yml` in the installation folder and add these settings to
the `environment` section of the existing `samyama-graph` service:

```yaml
services:
  samyama-graph:
    # Keep the existing image, ports, restart policy, and volume configuration.
    environment:
      EMBED_ENABLED: "true"
      EMBED_PROVIDER: openai
      EMBED_MODEL: text-embedding-3-small
      EMBED_API_KEY: "<your-openai-api-key>"
      EMBED_DIMENSION: 1024
```

This is an excerpt, not a full file. Merge these lines into the existing
service; do not create a second `environment` block. No separate `.env` file is
needed.

| Setting | What to set |
|---|---|
| `EMBED_ENABLED` | `"true"` to turn on embedding generation |
| `EMBED_PROVIDER` | The provider the graph was built with: `openai` |
| `EMBED_MODEL` | The model the graph was built with: `text-embedding-3-small` |
| `EMBED_API_KEY` | Replace the placeholder with your own API key, in your local file only |
| `EMBED_DIMENSION` | The dimension of the stored embeddings: `1024` |

The DBMS Research Knowledge Graph was built with OpenAI
`text-embedding-3-small` at 1024 dimensions
([case study](../../../case_studies/dbms-research/README.md)), so these values
match the stored embeddings. Use the same model and dimension for query
embeddings: the same dimension alone does not make embeddings from different
models comparable.

Do not commit or share a Compose file that contains a real API key.

### 2. Apply the updated configuration

If the container is already running, recreate the service so Docker applies the
new environment variables:

```bash
docker compose up -d --force-recreate samyama-graph
```

Run it from the folder that contains `docker-compose.yml`. It works the same in
Windows PowerShell, Linux and macOS.

If the container has not been started yet, use:

```bash
docker compose up -d
```

Do not use `docker compose restart` after changing the Compose file: it
restarts the old container without the new variables.

Recreating the container keeps the named volume, so the imported graph stays.
Do not use `docker compose down -v` or delete the volume.

### 3. Verify and reconnect

```bash
docker compose ps
curl http://localhost:8080/api/status
```

When the server is ready, `/api/status` still shows 20,019 nodes and 39,393
edges. Reconnect Samyama Insights to `http://localhost:8080`.

For similarity queries and expected results, follow the
[Vector Search](vector-search.md) guide.

## Troubleshooting

| Problem | Fix |
|---|---|
| Node count is 40,038 instead of 20,019 | The snapshot was imported twice. Clear the graph (`MATCH (n) DETACH DELETE n`) and import once |
| `400` "This build serves a single graph ('default')" | Remove the `graph` value from your request, or set it to `default` |
| Insights cannot connect to `http://localhost:8080` | Check the server with `curl http://localhost:8080/api/status`. On release 1.21.0 and earlier the browser connection is blocked; it works from 1.22.0. Use curl or the [REST API](rest-api.md) meanwhile |
| Embedding settings have no effect | Recreate the container with `docker compose up -d --force-recreate samyama-graph`, not `docker compose restart` |
| Import fails with a file error | Run the command in the folder that contains `dbms-research.sgsnap`, and keep the `@` before the file name |

## Further exploration

- [DBMS Research case study](../../../case_studies/dbms-research/README.md) —
  what the knowledge graph contains and more example queries.
- [DBMS Research repository](https://github.com/samyama-ai/dbms_research) —
  knowledge graph overview, provenance notes and research examples.
- [Vector Search](vector-search.md) — vector indexes and similarity search.
- [Samyama Graph Getting Started](https://samyama.dev/get-started#graph) —
  setup and usage documentation.
- [Samyama Graph releases](https://github.com/samyama-ai/samyama-graph/releases) —
  published snapshots and other releases.

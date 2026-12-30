# Samyama Graph Docker Setup and Getting Started

Start Samyama Graph, connect to Samyama Insights, and execute your first graph
query in a few simple steps, without creating or configuring a Docker Compose
file yourself.

## Prerequisites

- Docker Desktop or Docker Engine with Docker Compose installed and running.
- No registry account or external API key is required for the basic graph query workflow.

## Step 1: Download the Docker Compose file

Create a new, empty folder and download the ready-to-use
[`docker-compose.yml`](docker-compose.yml) into it.

Linux and macOS:

```bash
mkdir samyama-graph && cd samyama-graph
curl -fsSLO https://raw.githubusercontent.com/samyama-ai/samyama-graph/main/docs/getting-started/docker/docker-compose.yml
```

Windows (PowerShell):

```powershell
mkdir samyama-graph; cd samyama-graph
Invoke-WebRequest -Uri https://raw.githubusercontent.com/samyama-ai/samyama-graph/main/docs/getting-started/docker/docker-compose.yml -OutFile docker-compose.yml
```

Run all the commands below **in this same folder**, the one that contains
`docker-compose.yml`.

The file contains this configuration:

```yaml
services:
  samyama-graph:
    image: ghcr.io/samyama-ai/samyama-graph:latest
    container_name: samyama-graph
    restart: unless-stopped
    ports:
      - "6379:6379"   # RESP (Redis protocol)
      - "8080:8080"   # HTTP API
    environment:
      EMBED_ENABLED: "${EMBED_ENABLED:-false}"
      EMBED_PROVIDER: openai
      EMBED_MODEL: text-embedding-3-small
      EMBED_API_KEY: "${EMBED_API_KEY:-}"
      EMBED_DIMENSION: 1024
    volumes:
      - samyama-data:/data
volumes:
  samyama-data:
```

- **Persistent storage:** The named volume `samyama-data` is mounted at `/data`, the image's data directory (non-root user, UID 65532). The old path `/app/samyama_data` keeps nothing across a restart.
- **Optional OpenAI embeddings:** To enable external embeddings, set `EMBED_ENABLED=true` and supply your OpenAI API key through the `EMBED_API_KEY` environment variable, such as in a local, untracked `.env` file (see [`.env.example`](.env.example)). Do not commit API keys. External embeddings are disabled by default.
- **Local usage:** Ports 6379 and 8080 are published on the host. Use a trusted local environment or restrict port bindings to localhost (for example `"127.0.0.1:8080:8080"`) if remote access is not required.

## Step 2: Start Samyama Graph

In the folder containing the downloaded Compose file, run:

```bash
docker compose up -d
```

Docker Compose pulls the image if it is not already available locally.

## Step 3: Verify the server

```bash
docker compose ps
```

Verify that the `samyama-graph` container is running and that the local HTTP
API at <http://localhost:8080> is reachable.

If the container is not running or the server is not ready, check the logs:

```bash
docker compose logs samyama-graph
```

## Step 4: Connect to Samyama Insights and execute your first graph query

### Connect to Samyama Insights

1. Open <https://graph.samyama.cloud/> in your browser.
2. Sign up for a new account or sign in to an existing account.
3. Select **Home** from the left sidebar.
4. Enter the local graph server URL: `http://localhost:8080`.
5. Click **Connect** and verify that the connection status changes to **Connected**.
6. Open the query console.

### Execute your first graph query

Create two nodes and a relationship in a fresh graph:

```cypher
CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})
```

Retrieve the relationship:

```cypher
MATCH (a:Person)-[:KNOWS]->(b:Person)
RETURN a.name AS person, b.name AS knows
```

**Expected output:**

| person | knows |
|---|---|
| Alice | Bob |

Inspect the nodes and their relationship in the graph visualizer.

The basic graph queries do not require an OpenAI API key or an embedding model.
The hosted Samyama Insights application may require its own account sign-in,
which is separate from the graph server configuration.

### Alternative: Execute queries through the REST API

If you prefer a terminal, or do not want to use the hosted visualizer, send the
same queries to the `/api/query` endpoint. Use either the Insights workflow or
the REST API workflow to create the example data once, rather than running both
creation queries in the same graph.

Bash and similar shells:

```bash
curl -X POST http://localhost:8080/api/query \
  -H 'Content-Type: application/json' \
  -d '{"graph":"default","query":"CREATE (a:Person {name: \"Alice\"})-[:KNOWS]->(b:Person {name: \"Bob\"})"}'

curl -X POST http://localhost:8080/api/query \
  -H 'Content-Type: application/json' \
  -d '{"graph":"default","query":"MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS person, b.name AS knows"}'
```

PowerShell:

```powershell
$create = @{ graph = "default"; query = "CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/query -ContentType "application/json" -Body $create

$match = @{ graph = "default"; query = "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS person, b.name AS knows" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/query -ContentType "application/json" -Body $match
```

**Expected output** of the second query:

```json
{"columns":["person","knows"],"edges":[],"nodes":[],"records":[["Alice","Bob"]]}
```

## Optional: Load a Sample Dataset

Loading sample data is optional and is not required to complete the first
graph query. Sample dataset download, import instructions, and example queries
will be added here.

## Stop the server

```bash
docker compose down
```

The named volume `samyama-data` is kept when you stop the server, so your
graph is still there after the next `docker compose up -d`.

To stop the server **and delete all graph data**, remove the volume as well:

```bash
docker compose down -v
```

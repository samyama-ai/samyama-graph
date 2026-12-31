# Samyama Graph REST API Getting Started

Connect to a running Samyama Graph server over HTTP, execute your first graph
query, and read the JSON response in four steps — no SDK or CLI needed.

## Prerequisites

- A running Samyama Graph server. For a local server, follow the
  [Docker setup](docker-setup.md) guide first.
- An HTTP client: `curl` (Linux, macOS, Windows 10+) or PowerShell (Windows).
- No external API key is needed for basic graph queries with the default local
  server configuration.

## Step 1: Connect to the REST API

Use the local server base URL:

```text
http://localhost:8080
```

The quickstart uses two endpoints:

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/api/status` | Check server health and status |
| POST | `/api/query` | Execute a Cypher query against a graph |

## Step 2: Verify the server

```bash
curl http://localhost:8080/api/status
```

On Windows PowerShell:

```powershell
Invoke-RestMethod -Uri "http://localhost:8080/api/status"
```

A running server answers with HTTP 200 and its status:

```json
{"cache":{"hits":0,"misses":0,"size":0},"status":"healthy","storage":{"edges":0,"nodes":0,"persistence_degraded":false},"version":"1.22.0"}
```

`"status":"healthy"` means the server is ready. `storage` shows how many nodes
and edges it holds.

## Step 3: Execute your first graph query

The examples below use a fresh `default` graph.

### Create two nodes and a relationship

```bash
curl -X POST http://localhost:8080/api/query \
  -H 'Content-Type: application/json' \
  -d '{"graph":"default","query":"CREATE (a:Person {name: \"Alice\"})-[:KNOWS]->(b:Person {name: \"Bob\"})"}'
```

### Retrieve the relationship

```bash
curl -X POST http://localhost:8080/api/query \
  -H 'Content-Type: application/json' \
  -d '{"graph":"default","query":"MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS person, b.name AS knows"}'
```

### Windows PowerShell alternative

```powershell
$body = @{
  graph = "default"
  query = "CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})"
} | ConvertTo-Json

Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/api/query" `
  -ContentType "application/json" `
  -Body $body

$body = @{
  graph = "default"
  query = "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS person, b.name AS knows"
} | ConvertTo-Json

$result = Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/api/query" `
  -ContentType "application/json" `
  -Body $body

$result | ConvertTo-Json -Depth 10
```

Use either the curl or the PowerShell steps on a fresh graph. Running both
`CREATE` requests on the same graph creates Alice and Bob twice.

## Step 4: Verify the result

The `MATCH` request returns HTTP 200. The fields that matter:

```json
{
  "columns": ["person", "knows"],
  "records": [
    ["Alice", "Bob"]
  ]
}
```

| person | knows |
|---|---|
| Alice | Bob |

The full response also has other fields:

```json
{"nodes":[],"edges":[],"columns":["person","knows"],"records":[["Alice","Bob"]],"engine_version":"1.22.0","cached":false,"notifications":[],"snapshot_version":5,"plan_hash":"5c3b95dcf65ef0fe","stats":{"elapsed_ms":0.087,"lock_wait_ms":0.001,"rows":1,"is_write":false}}
```

The `CREATE` request also returns HTTP 200, with empty `columns` and `records`
and `"is_write":true` in `stats`.

## Request and response reference

**Request headers**

| Header | Value | Required |
|---|---|---|
| `Content-Type` | `application/json` | Yes, for `POST /api/query` |

**Request body** (`POST /api/query`)

| Field | Type | Required | Meaning |
|---|---|---|---|
| `query` | string | Yes | The Cypher query |
| `graph` | string | No | Graph name. This build serves one graph, `default`; leave it out or set `"default"` |
| `params` | object | No | Values for `$name` placeholders in the query |

**Response body**

| Field | Meaning |
|---|---|
| `columns` | Column names, in the order of the `RETURN` clause |
| `records` | One array per row; values in the same order as `columns` |
| `nodes`, `edges` | Nodes and relationships the query returned, for graph visualization. Empty when the query returns only plain values |
| `stats` | `rows` returned, `elapsed_ms`, and `is_write` (true for `CREATE`, `SET`, `DELETE`, `MERGE`) |
| `notifications` | Warnings about the query, if any |
| `engine_version`, `cached`, `snapshot_version`, `plan_hash` | Server metadata |
| `error` | Present instead of the fields above when the request fails |

When a query returns whole nodes or relationships (`RETURN a, r, b`), each
value in `records` is an object such as
`{"id":"2","labels":["Person"],"properties":{"name":"Alice"}}`, and the same
items are listed in `nodes` and `edges`.

## Optional: Parameterized query

When an application sends user-supplied values, pass them in `params` instead
of building the Cypher string by joining text:

```bash
curl -X POST http://localhost:8080/api/query \
  -H 'Content-Type: application/json' \
  -d '{"graph":"default","query":"MATCH (p:Person) WHERE p.name = $name RETURN p.name AS person","params":{"name":"Alice"}}'
```

Result: `"columns":["person"],"records":[["Alice"]]`.

PowerShell:

```powershell
$body = @{
  graph  = "default"
  query  = 'MATCH (p:Person) WHERE p.name = $name RETURN p.name AS person'
  params = @{ name = "Alice" }
} | ConvertTo-Json

Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/query" `
  -ContentType "application/json" -Body $body
```

Use single quotes around the PowerShell query so `$name` is sent as text and
not read as a PowerShell variable.

## Optional: Postman collection

**[⬇ Download the Postman collection](https://raw.githubusercontent.com/samyama-ai/samyama-graph/main/docs/getting-started/setup/samyama-rest.postman_collection.json)**
(right-click → **Save link as**), then in Postman choose **Import** and select
the file. It has the status, create, match and parameterized requests. Change
the `baseUrl` collection variable if your server is not on
`http://localhost:8080`.

## Troubleshooting

| Problem | Cause and fix |
|---|---|
| `curl: (7) Failed to connect to localhost port 8080` | The server is not running, or uses another port. Check `docker compose ps` and the port mapping |
| HTTP 400 `Expected request with Content-Type: application/json` | Add `-H 'Content-Type: application/json'` (PowerShell: `-ContentType "application/json"`) |
| HTTP 400 `Failed to parse the request body as JSON` | The body is not valid JSON. Check quotes and braces; inside the query, escape `"` as `\"` or use single quotes |
| HTTP 400 `missing field query` | The body has no `query` field |
| HTTP 400 `...SyntaxError...` | The Cypher is invalid; the message gives the line and column |
| HTTP 400 `Unresolved parameter: $name` | The query uses `$name` but `params` has no `name` key |
| HTTP 400 `the requested graph '...' does not exist` | This build serves only the `default` graph. Leave `graph` out or set it to `"default"` |
| `MATCH` returns empty `records` | The graph is empty, or the `CREATE` went to another server. Run the `CREATE` request first |
| Alice and Bob appear twice | The `CREATE` request ran twice. Clear the graph with the query `MATCH (n) DETACH DELETE n` and start again |
| Windows `curl` prompts or fails on `-H` | In PowerShell, `curl` can be an alias for `Invoke-WebRequest`. Use `curl.exe` or the `Invoke-RestMethod` examples |

## Next steps

- The full API: [`openapi/openapi.yaml`](../../../openapi/openapi.yaml)
- Use a language SDK instead of raw HTTP: [SDK Getting Started](sdk.md)
- Use the terminal client: [CLI Getting Started](cli.md)

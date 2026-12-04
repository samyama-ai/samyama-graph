# MCP: the engine's own Model Context Protocol server

The engine serves the [Model Context Protocol](https://modelcontextprotocol.io)
itself (AI-03, AI-16, #2215), with no Python. The same server runs two ways:

| | Transport | Serves |
|---|---|---|
| `samyama mcp --snapshot g.sgsnap` | stdio: one JSON-RPC message per line | the snapshot, loaded into memory, read-only |
| `POST /mcp` on the HTTP server | Streamable HTTP, JSON responses | the server's live default graph, under its credentials |

The Python generator in `sdk/python/samyama_mcp` still exists; this server is
the one that needs nothing but the binary.

## Connecting a client

A client that starts servers over stdio (Claude Desktop, Claude Code, an IDE)
is pointed at the binary:

```json
{
  "mcpServers": {
    "my-graph": {
      "command": "samyama",
      "args": ["mcp", "--snapshot", "/data/my-graph.sgsnap", "--catalog", "/data/my-graph.queries.json"]
    }
  }
}
```

| Option | Default | |
|---|---|---|
| `--snapshot <file>` | required | the `.sgsnap` to serve |
| `--catalog <file>` | none | a question catalogue (`samyama catalog-build`); adds `graph_invoke_catalog_query` and makes its questions searchable |
| `--max-rows N` | 20 | rows a tool returns at most |
| `--inline-budget-bytes N` | 4096 | bytes of JSON a tool's rows may take |
| `--timeout-ms N` | 30000 | each query's time limit |

stdout carries only protocol messages; what was loaded, and any error, goes to
stderr. The server exits when stdin closes, with status 0. Exit status 64 is a
usage error, 65 a snapshot or catalogue that could not be read, and 74 stdin
or stdout failing while it serves.

Over HTTP, a client posts each message to `/mcp` with the credential it uses
for the rest of the API. A notification is answered `202` with no body. The
HTTP route serves no catalogue, so `graph_invoke_catalog_query` is never listed
there, and its row and byte limits are the defaults above.

## The tools

The tool list is **fixed**, whatever the graph's size. The Python generator
registers tools per label, relationship type, index and algorithm, so on a graph
of 30 labels and 50 relationship types it lists 165 tools, about 31,700 tokens
measured the same way, and their schemas are sent to the model on every turn. Here the graph's shape is
something a tool returns, not something the tool list grows with: seven tools,
3.6 KB of JSON -- about 900 tokens at 4 bytes a token -- on any graph.

| Tool | Does | Defaults and limits |
|---|---|---|
| `graph_discover_schema(token_budget)` | `db.schema.forLLM`: labels with counts, property types and samples, relationship triples, an example query. Call first. | `token_budget` 2000, 100 to 20,000 |
| `graph_search_tools(intent_query, k)` | ranks the tools and the catalogue's questions against an intent (BM25 over their names and text) | `k` 5, at most 20; `intent_query` at most 1,000 characters |
| `graph_query_readonly(cypher, params)` | one read-only Cypher statement, values passed as `params` | rows cut to `max_rows` |
| `graph_lookup_entity(label, key, value, limit)` | nodes with a label whose property equals a value | `limit` `max_rows` |
| `graph_traverse(start_id, edge_types, direction, max_hops, limit)` | distinct nodes within `max_hops` of a node | `edge_types` any, `direction` out, `max_hops` 1, at most 5, `limit` `max_rows` |
| `graph_hybrid_search(fulltext_index, query_text, vector_index, query_vector, label_filter, hierarchy_root, k)` | `db.hybrid.search`: full-text and vector search fused. The engine embeds nothing; pass the vector. `label_filter` keeps nodes with that label; `hierarchy_root` keeps nodes under that node id in a `CREATE HIERARCHY INDEX` hierarchy. With either, four times `k` candidates are fused and filtered, so a filter still finds `k` when there are `k` to find. | `k` 10, at most 100 |
| `graph_run_algorithm(algorithm, config \| args)` | a read-only algorithm from the engine's catalogue (`GET /api/algorithms/catalog`), e.g. `algo.pageRank` with `{iterations: 20}`; `config` or `args`, not both | the catalogue's defaults |
| `graph_invoke_catalog_query(entry_id, params)` | a catalogued question by id; only listed when `--catalog` is given | |

Every tool declares MCP's annotations as read-only, not destructive,
idempotent and closed-world.

## What the server guarantees

**Values are bound, never spliced.** Every value a caller passes reaches the
executor as a `$parameter`, so a quote in a value is a character in it, not
syntax. The only text the server puts into a query is a label or relationship
type that exists in the graph, a property name matching
`[A-Za-z_][A-Za-z0-9_]*`, an algorithm name found in the catalogue, and
integers it parsed itself. Anything else is refused with the list of what does
exist, so the model can correct its call.

**Read-only.** Every tool runs on the engine's read path, which cannot change
the graph. Read-only is about the graph: `LOAD CSV` is a reading clause, so
`graph_query_readonly` runs it, but it is off unless the server has an import
root, and then reads only files under that root -- the same as `/api/query`. `graph_query_readonly` also refuses a statement that writes, with
an error that says so, and `graph_run_algorithm` refuses algorithms the
catalogue marks as writing (`algo.node2vec`, `algo.fastRP`, ...).

**Bounded answers.** A result is cut to `max_rows` rows, then to
`inline_budget_bytes` of JSON. Every answer says how many rows there were
(`row_count`), how many it carries (`returned`), whether it was cut
(`truncated`) and by which limit (`truncated_by`). Nodes come back as
`{_id, _labels, properties}` and relationships as
`{_id, _type, _start, _end, properties}`. An algorithm's rows carry compact nodes
(`{_id, _labels}` and the first of `name`, `title`, `id`), so the budget holds
many of them rather than a few, and a centrality ranking comes highest score
first. On a 31,128-node graph `algo.pageRank` returns the top 20 in about 5 KB.

**Browsers from other sites are refused.** Over HTTP, a request whose
`Origin` header is neither a loopback origin (`localhost`, `127.0.0.1`,
`[::1]`, any port) nor one of the server's configured CORS origins is a `403`
before the message is read. Without this a web page whose DNS name is rebound
to `127.0.0.1` could call the tools through the user's own browser; Streamable
HTTP says a server must prevent that. Clients that are not browsers send no
`Origin` and are not affected.

**Errors the model can act on.** A tool that fails returns `isError: true`
with the reason as text, which is how MCP reports tool errors. An unknown
method or tool is a JSON-RPC error. A malformed message is a JSON-RPC error
over stdio; over HTTP, a body that is not one JSON-RPC message to the server
(not JSON, not an object, `jsonrpc` other than `"2.0"`, no string `method`,
`params` not an object) is a `400` with `{"error": "..."}`.

## Protocol

Revisions `2025-11-25`, `2025-06-18`, `2025-03-26` and `2024-11-05`; a client
asking for another gets `2025-11-25`. Served: `initialize`, `ping`,
`tools/list`, `tools/call`. Batches (removed from MCP in 2025-06-18) are
refused. The server sends no requests or notifications of its own, so the
HTTP transport opens no event stream.

## Not here yet

- **Tool modes.** `lazy` and `progressive` modes with
  `notifications/tools/list_changed`, and a measured token budget on a
  30-label, 50-relationship graph, are the next part of #2215.
- **Resources and prompts**, paging a cut result through a `samyama://`
  resource, and `graph_execute_plan`: #2220.
- **Per-grant capabilities**: the HTTP route is held to the server's
  Read/Write/Admin roles; finer grants are #2216.
- **Named subgraphs and tenants**: both transports serve the default graph.

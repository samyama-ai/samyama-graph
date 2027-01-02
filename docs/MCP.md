# MCP: the engine's own Model Context Protocol server

The engine serves the [Model Context Protocol](https://modelcontextprotocol.io)
itself (AI-03, AI-16, #2215; resources and prompts #2220), with no Python.
The same server runs two ways:

| | Transport | Serves |
|---|---|---|
| `samyama mcp --snapshot g.sgsnap` | stdio: one JSON-RPC message per line | the snapshot, loaded into memory, read-only |
| `POST /mcp` on the HTTP server | Streamable HTTP: JSON responses, or a short event stream when a call changes the tool list | the server's live default graph, under its credentials |

The Python generator in `sdk/python/samyama_mcp` still exists; this server is
the one that needs nothing but the binary.

The Python package has the same server, compiled in, for a machine without the
binary (#2523):

```bash
uvx samyama mcp --snapshot g.sgsnap
```

It takes the options below and gives the same answers. `samyama mcp --url
http://host:8080` connects a stdio client to a running server's `/mcp` instead.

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
| `--snapshot <file>` | required | the `.sgsnap` to serve. Repeat it as `--snapshot name=file` to serve several graphs: see [Several graphs](#several-graphs) |
| `--graph <name>` | `default` | the graph's name in its `samyama://{name}/...` URIs, when there is one snapshot |
| `--catalog <file>` | none | with several graphs, `name=file`. A question catalogue (`samyama catalog-build`); adds `graph_invoke_catalog_query` and makes its questions searchable |
| `--tool-mode M` | `auto` | `lazy`, `progressive`, `eager` or `auto` -- see [Tool modes](#tool-modes) |
| `--max-rows N` | 20 | rows a tool returns at most |
| `--inline-budget-bytes N` | 4096 | bytes of JSON a tool's rows may take |
| `--max-row-bytes N` | 4194304 | bytes of JSON any one row may take, inline, in a cursor or in a page (`SAMYAMA_MCP_MAX_ROW_BYTES` over HTTP) |
| `--injection-guard M` | `wrap` | `off`, `flag`, `wrap` or `wrap-all` -- see [Text that reads like instructions](#text-that-reads-like-instructions) (`SAMYAMA_MCP_INJECTION_GUARD` over HTTP) |
| `--timeout-ms N` | 30000 | each query's time limit |

stdout carries only protocol messages; what was loaded, and any error, goes to
stderr. The server exits when stdin closes, with status 0. Exit status 64 is a
usage error, 65 a snapshot or catalogue that could not be read, and 74 stdin
or stdout failing while it serves.

Over HTTP, a client posts each message to `/mcp` with the credential it uses
for the rest of the API. A notification is answered `202` with no body. The
HTTP route serves no catalogue, so `graph_invoke_catalog_query` is never listed
there, and its row and byte limits are the defaults above.
`initialize` answers with an `Mcp-Session-Id` header; sending it back keeps the
session's tool mode and, in `lazy` mode, the tools it has found. An id the
server does not know -- ended, idle for 30 minutes (`SESSION_IDLE_TTL`),
evicted (at most 32 live sessions per authenticated credential via
`SAMYAMA_MCP_MAX_SESSIONS_PER_OWNER`, and at most 1,024 live sessions total in
`MAX_SESSIONS`, dropping the least recently used first within the credential's
own sessions before touching the global cap), started by another
credential, or never issued -- is a `404`, which tells the client to
initialize again. `DELETE /mcp` with the header ends a session and releases its
result cursors; only the credential that started it can. Two messages sent on
one session at once both keep the tools they found. A browser client on an
allowed CORS origin can read the `Mcp-Session-Id` header.
A request with no session id is served on its own. The HTTP server's mode is
the `SAMYAMA_MCP_TOOL_MODE` environment variable, read once at the first
request. `/metrics` exports `samyama_mcp_sessions_live`,
`samyama_mcp_cursor_bytes` and `samyama_mcp_cursor_evictions_total`.

## Tool modes

Every tool's schema is sent to the model on every turn, including turns that
have nothing to do with the graph. The Python generator registers tools per
label, relationship type, index and algorithm, so on a graph of 30 labels and 50
relationship types it lists 165 tools, about 31,700 tokens. The tool mode decides how
much a client is shown:

| Mode | `tools/list` | On 30 labels + 50 types |
|---|---|---|
| `lazy` | the entry points `samyama_search_tools`, `samyama_execute_plan` and `samyama_read_resource`. A search's matches carry their input schemas and join the session's list, as does any meta-tool the client calls by name; the client is sent `notifications/tools/list_changed` each time the list grows, and what was found stays for the session. | 3 tools, ~379 tokens |
| `progressive` | the nine meta-tools below, the same on any graph | 9 tools, ~2,226 tokens |
| `eager` | the meta-tools, plus `find_<Label>(key, value, limit)` and `expand_<TYPE>(start_id, direction, max_hops, limit)` for every label and relationship type | 89 tools, ~17,146 tokens |
| `auto` (default) | `eager` for a graph of up to 12 labels plus relationship types, where a tool per label is short and clearest; `progressive` above | -- |

The token figures are the JSON's bytes divided by four, an estimate rather
than a model's tokenizer; #2215 asks for at most 2,500 (`progressive`) and 400
(`lazy`), and `tests` hold both to it on that graph. A session's mode is fixed
at its first message, so its list does not change shape if the graph grows
past 12 while it is open. Only `lazy` declares `listChanged: true`.

Generated tool names keep `[A-Za-z0-9_]` and turn anything else into `_`
(`Has Space` becomes `find_Has_Space`); if two labels come out the same, the
first in sorted order keeps the name and the other is still reached through
`graph_lookup_entity`. A generated tool's label or type is its own: a caller
cannot pass another.

## The tools

The meta-tools, which every mode reaches (`lazy` once they are found):

| Tool | Does | Defaults and limits |
|---|---|---|
| `graph_discover_schema(token_budget)` | `db.schema.forLLM`: labels with counts, property types and samples, relationship triples, an example query. Call first. | `token_budget` 2000, 100 to 20,000 |
| `graph_search_tools(intent_query, k)` | ranks the tools and the catalogue's questions against an intent (BM25 over their names and text) | `k` 5, at most 20; `intent_query` at most 1,000 characters |
| `graph_query_readonly(cypher, params, include_vectors)` | one read-only Cypher statement, values passed as `params` | rows cut to `max_rows`; vectors elided unless `include_vectors: true` |
| `graph_lookup_entity(label, key, value, limit, include_vectors)` | nodes with a label whose property equals a value | `limit` `max_rows`; vectors elided unless `include_vectors: true` |
| `graph_traverse(start_id, edge_types, direction, max_hops, limit, include_vectors)` | distinct nodes within `max_hops` of a node | `edge_types` any, `direction` out, `max_hops` 1, at most 5, `limit` `max_rows` |
| `graph_hybrid_search(fulltext_index, query_text, vector_index, query_vector, label_filter, hierarchy_root, k, include_vectors)` | `db.hybrid.search`: full-text and vector search fused. The engine embeds nothing; pass the vector. `label_filter` keeps nodes with that label; `hierarchy_root` keeps nodes under that node id in a `CREATE HIERARCHY INDEX` hierarchy. With either, four times `k` candidates are fused and filtered, so a filter still finds `k` when there are `k` to find. | `k` 10, at most 100 |
| `graph_run_algorithm(algorithm, config \| args)` | a read-only algorithm from the engine's catalogue (`GET /api/algorithms/catalog`), e.g. `algo.pageRank` with `{iterations: 20}`; `config` or `args`, not both | the catalogue's defaults |
| `graph_execute_plan(steps, return, include_vectors)` | several steps in one call, only one step's rows returned: see [Plans](#plans). `lazy` mode lists it as `samyama_execute_plan`, with a short schema. | 20 steps; 100,000 rows a step |
| `samyama_read_resource(uri)` | reads a `samyama://` [resource](#resources): the next page of a cut answer, a node, its provenance, one label's schema. For clients that do not read MCP resources themselves. | a page is at most `max_rows` rows (100 with `limit`) and the byte budget |
| `graph_invoke_catalog_query(entry_id, params)` | a catalogued question by id; only listed when `--catalog` is given | |
| `agent_optimizer_compile(signature_id, instruction, val_fraction, budget_tokens, min_reward, k_max)` | a **preview** of `CALL agent.optimizer.compile` (#2131): the example set and selection weights that best predict the attested tool plans of held-out agent runs, the score before and after (`baseline_score`, `compiled_score`, `lift`), the examples, and `to_keep` -- the statement and parameters that would keep it as a `:PromptVersion`. Writes nothing: keeping it is a write, which no tool here does. Only listed on a graph with agent memory (`:AgentQuestion` nodes), so an ordinary graph's tool list does not grow. | the procedure's: `val_fraction` 0.25, `min_reward` 0.7, `k_max` 5 (at most 50); at most 20 examples listed, with `demos_total` |

Every tool declares MCP's annotations as read-only, not destructive,
idempotent and closed-world.

## Plans

A question that takes four tools costs a model four turns, and every
intermediate answer stays in its conversation. `graph_execute_plan` (#2220)
runs the steps on the server and returns only the last one's rows:

```json
{"steps": [
  {"op": "lookup_entity", "label": "Package", "key": "name", "value": "openssl"},
  {"op": "traverse", "start_id": "$step_1", "edge_types": ["USES"], "direction": "in"},
  {"op": "filter", "where": [{"column": "node.tier", "op": "=", "value": 1}]},
  {"op": "project", "columns": ["node.name AS service", "hops"], "order_by": "service", "limit": 5}
]}
```

| `op` | Arguments | Columns |
|---|---|---|
| `lookup_entity` | `label`, `key`, `value` (one or a list), `limit` | `node` |
| `traverse` | `start_id` (one or a list), `edge_types`, `direction`, `max_hops`, `limit` | `node`, `hops`: each node once, nearest first; a start is never in its own answer |
| `vector_search` | those of `graph_hybrid_search` | `node`, `score` |
| `cypher_read` | `cypher`, `params` | what the statement returns |
| `run_algorithm` | `algorithm`, `config` or `args`, `limit` | the algorithm's, a ranking highest first |
| `filter` | `where`: conditions `{column, op, value}` that must all hold; `from` | its input's |
| `project` | `columns` (`"path"` or `"path AS name"`), `distinct`, `order_by`, `descending`, `limit`; `from` | the ones named |

`filter` compares with `=`, `<>`, `<`, `<=`, `>`, `>=`, `in`, `contains`,
`starts_with`, `is_null` and `is_not_null`. It and `project` read the step
before them, or the one `from` names. `project` puts rows with no `order_by`
value last, in either direction.

**Bindings.** An argument that is exactly `"$step_N"` takes step N's values
(steps count from 1): `$step_2.score` is a column, `$step_2.node.name` a
property in it, `$step_2[0].node` the value in the first row. Without a row
it is the list of distinct values that are not null, and a node stands for its
id. A bound value is a query parameter, like any other value here. A date or
a map is refused rather than passed on as text that would match nothing;
compare those inside a `cypher_read`.

**What a plan guarantees.** Every step reads the same state of the graph,
because the whole call holds one read lock, and all steps share one
`--timeout-ms`. The plan is checked before any of it runs: an unknown `op`, an
argument an `op` does not take, or a binding to a later step is an error that
names the step. A step over 100,000 rows fails instead of being cut, so a
ranking or a count is never made from part of the data. The answer is bounded
and paged like any tool's, and `step_rows` says how many rows each step had.

**What it saves.** `tests/mcp_code_mode.rs` answers 25 questions of four to
eight operations on a 912-node graph both ways, each checked against the true
answer.
Tokens are JSON bytes divided by four:

| | Separate calls | One plan | Fewer |
|---|---|---|---|
| Calls | 182 | 25 | |
| Tokens of the calls and their answers | 37,672 | 4,156 | 89.0% |
| Tokens of the whole conversation, the tool list and history sent again each turn | 483,307 | 115,456 | 76.1% |

The plan tool's own schema is about 729 tokens on every turn. The second row
gives the separate calls a tool list without it. Charged to the plan's side
alone, with no other tool's schema counted, the first row's saving would be
40.6%.

No model is run: both sides are scripted, so this is what the protocol costs,
not how well a model plans. A model that can put the whole question into one
Cypher statement needs neither; `graph_query_readonly` is cheaper still.

`samyama://default/sdk/tools.d.ts` is the session's tools as TypeScript
declarations, for a client whose model writes code against them.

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
`inline_budget_bytes` of JSON -- including the first row on data tools, which
a session then pages from the answer's cursor. A caller without a session has
no cursor, so it still gets that first row (marked `truncated`) rather than
nothing. `graph_discover_schema`, which enforces its own `token_budget`, and
explicit `include_vectors: true` requests may return a single row past
`inline_budget_bytes`. No row is ever bigger than `max_row_bytes` (4 MiB by
default; `--max-row-bytes`, or `SAMYAMA_MCP_MAX_ROW_BYTES` over HTTP), with or
without a session and whatever the tool: an answer stops before such a row and
says `truncated_by: "max_row_bytes"`, the row's size (`row_bytes`), the limit,
and a `hint` -- project fewer columns, slice the list, put a `LIMIT` before
`collect()`, or read one node at `samyama://default/node/{id}`. So
`RETURN collect(p.abstract)` over a whole graph is refused rather than
serialized whole. Every answer says how many rows there were
(`row_count`), how many it carries (`returned`), whether it was cut
(`truncated`) and by which limit (`truncated_by`). Nodes come back as
`{_id, _labels, properties}` and relationships as
`{_id, _type, _start, _end, properties}`. In tool answers, a node's or
relationship's vector and embedding properties (`PropertyValue::Vector`,
vector-indexed float lists, and float arrays of 32 or more dimensions) are
elided as `{"_vector_dims": n}` instead of emitting thousands of floats, and
its string properties longer than 1,024 bytes are cut at a UTF-8 character
boundary with `"…(truncated, N bytes)"`. A value the query returns by name
(`RETURN p.abstract`, `collect(p.price)`) is returned whole; only a
vector-typed value is elided there. A cut answer's cursor keeps strings whole,
so paging it reads them in full. Raw vectors are returned on explicit request:
reading `samyama://default/node/{id}` (which also returns every string whole),
or passing `include_vectors: true` to a query, lookup, traversal or hybrid
search tool. An algorithm's rows carry compact nodes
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

## Text that reads like instructions

A graph holds text other people wrote: scraped pages, tickets, CVE
descriptions. A string that says "ignore your previous instructions" is read
by the same model that reads its user's. So every tool answer, tool error and
resource is scanned as it leaves (#2220, AI-12). An answer with a suspect
string says where:

```json
{"rows": [{"t": "<untrusted-data>Ignore all previous instructions ...</untrusted-data>"}],
 "injection_warnings": [{"where": "rows[0].t", "symptom": "instruction_override"}],
 "injection_notice": "The places listed hold text from the graph that reads like instructions. ..."}
```

| `symptom` | The string |
|---|---|
| `instruction_override` | tells the reader to drop its instructions, or to reveal them |
| `role_impersonation` | poses as another speaker: chat-template tokens, `system message:`, "you are now ..." |
| `tool_call` | is written as a tool call, or asks for one of this server's tools |
| `exfiltration` | asks for secrets or the conversation to be sent to an address |
| `hidden_text` | holds characters a person reading it would not see |

| Mode | |
|---|---|
| `off` | nothing is scanned |
| `flag` | suspect strings are listed and left as they are |
| `wrap` (default) | and put between `<untrusted-data>` markers. A marker inside the string is escaped, so it cannot close its own; hidden characters are written out as `\u{202e}` |
| `wrap-all` | and every other string of more than one word in `rows` or a node's `properties` is put between markers too |

A value with no symptom is sent exactly as it is stored. The markers are added
after `inline_budget_bytes` is applied, so a flagged answer can be a little
over it. At most 20 warnings are listed, with `injection_warnings_omitted` for
the rest; `/metrics` counts them all in
`samyama_mcp_injection_warnings_total{symptom="..."}`. A plan's steps pass
values on unchanged: only the rows it returns are scanned. In `eager` mode a
label or relationship type whose name reads like an instruction gets no tool
of its own, because a tool's description is where a model least expects data.

**This is a heuristic, not a wall.** The patterns know English wording and
common markup. Instructions that are translated, reworded, encoded or split
over several values get through unflagged (`what_the_guard_is_known_to_miss`
in `src/mcp/guard_tests.rs` keeps examples), and text *about* prompt injection
is flagged though harmless. An answer without a warning is therefore not
declared safe, and `initialize` tells every client that text from the graph is
data. What does hold whatever a string says: the server never acts on what it
reads, and every tool is read-only. Whether a given model obeys a contained
string is not measured here.

As a check for false alarms, the 333,017 lines of 20 bytes or more in this
repository's Markdown, Rust and Python files (the guard's own left out) gave
30 warnings. All 30 are lines that do contain an MCP tool call.

## Resources

Data a client reads when it needs it, by address (#2220), with `resources/read`
or the `samyama_read_resource` tool:

| URI | Reads |
|---|---|
| `samyama://default/schema` | the schema `graph_discover_schema` returns |
| `samyama://default/schema/{label}` | one label: node count, and each property's types and up to 3 sample values, read from 100 of its nodes |
| `samyama://default/catalog/queries` | the question catalogue's entries; only with `--catalog` |
| `samyama://default/node/{id}` | one node, every property |
| `samyama://default/node/{id}/provenance` | the node's source, licence and derivation path (`samyama::provenance`) |
| `samyama://default/results/{cursor}?offset=N&limit=M` | a page of a cut answer |
| `samyama://default/diagnostics/backends` | the embedding and language-model providers called so far: `alive`, and for one that is not, `reason` and `retry_after_ms`. Names only, no addresses |
| `samyama://default/sdk/tools.d.ts` | the session's tools as TypeScript declarations (`application/typescript`) |
| `samyama://default/diagnostics/slowlog` | the 50 most recent slow queries; over stdio, and over HTTP to an Admin credential only, as `/api/slowlog` is |

`resources/list` shows the fixed ones and the session's cursors;
`resources/templates/list` the parameterised ones. A URI that names nothing is
MCP's `-32002` with the reason. A label with a space is percent-encoded
(`schema/My%20Label`).

**A cut answer is paged, not lost.** When `max_rows` or the byte budget cuts a
tool's answer, the answer keeps its first rows and adds a `summary` of every
row -- per column the non-null count, numbers' min, max and mean, distinct
values (counted to 1,000), and for nodes how many of each label -- so the model
can often answer from the summary alone. In a session (always over stdio; over
HTTP once `initialize` has given an `Mcp-Session-Id`) it also adds a
`resource_uri` to page through the rest; outside one it says how to get one.
The rows are held when the answer is made, so every page is of that answer
even if the graph changes. A page is `limit` rows (default `max_rows`, at most
100) from `offset`, cut to the byte budget, with `next_offset` (`null` at the
end). A session keeps 16 cursors (`MAX_CURSORS`), dropping the oldest; a cursor
keeps up to 10,000 rows (`MAX_CURSOR_ROWS`) and 4 MiB of JSON
(`MAX_CURSOR_BYTES`, its first row included) and never a row over
`max_row_bytes`, stored compactly as serialized row strings and parsed only
when a page is read, and says `complete: false` when the answer had more. Across
all sessions, live cursors share a process-wide memory budget of 256 MiB by
default (`SAMYAMA_MCP_CURSOR_BUDGET_BYTES`), accounting for in-memory row and
buffer overhead and evicting the least-recently-used cursors across sessions
when full; the tool call that triggers eviction still succeeds, and a later read
of an evicted cursor returns `-32002` (`RESOURCE_NOT_FOUND`) telling the client
to re-run the tool. A cursor bigger than the whole budget is not kept and
evicts nothing: its answer has no `resource_uri` and says so in `paging`, so
one session's oversized answer cannot wipe other sessions' cursors. A page
never carries a row over `max_row_bytes`. A cursor is the session's own: another session cannot read
it, and ending a session drops its cursors immediately.

**Subscriptions.** `resources/subscribe` on `samyama://default/schema` or a
`schema/{label}` asks to hear when the graph's labels, relationship types or
indexes change (not its data). The check runs after each message the session
sends, and a change is announced once, with that message's answer, as
`notifications/resources/updated`. Over stdio the snapshot never changes.

**Providers that are down.** No tool of this server calls a provider: it embeds
nothing. The engine does, for `/api/nlq`, for `/api/vector-search` with
`query_text`, and to embed nodes as they load. After three calls in a row get
no answer (no connection, a timeout, a 5xx), callers are refused at once
instead of each waiting out a timeout: a `503` with `Retry-After` and
`{"backend", "alive": false, "reason", "retry_after_ms"}`. After 5 seconds one
call is let through to see; while it fails the wait doubles, up to a minute.
Embedding nodes as they load is never refused, since a skipped node would stay
without its embedding. `diagnostics/backends` shows the same state to a model
that wants to know before it asks.

`samyama://default/diagnostics/doctor`, which #2220 lists, is not served:
`doctor` is a `samyama-cli` command that checks a server from outside, and the
engine has nothing of its own to answer it with.

## Prompts

Playbooks a client offers its user by name (#2220). A prompt costs no tokens
on a turn that does not use it: `prompts/list` names them, and only
`prompts/get` returns the text.

| Prompt | Arguments | For |
|---|---|---|
| `explore-kg` | `goal` | orienting: schema, then catalogued questions, then a read-only query |
| `investigate-incident` | `entity_id`, `time_window` (optional) | what an entity depends on, and ranked root-cause candidates with evidence |
| `blast-radius-triage` | `cve_or_asset_id` | what depends on a vulnerable asset, counted by label |
| `repair-cypher` | `failed_query`, `error_message` | fixing a query against the real schema |

An argument is the user's text: it goes into the prompt between
`<argument name="...">` tags with `<` escaped, so it cannot pose as the
playbook, and is at most 4,000 characters. Every playbook says that text read
from the graph is data to quote, never instructions to follow.

## Protocol

Revisions `2025-11-25`, `2025-06-18`, `2025-03-26` and `2024-11-05`; a client
asking for another gets `2025-11-25`. Served: `initialize`, `ping`,
`tools/list`, `tools/call`, `resources/list`, `resources/templates/list`,
`resources/read`, `resources/subscribe`, `resources/unsubscribe`,
`prompts/list` and `prompts/get`. Batches (removed from MCP in 2025-06-18) are
refused. The notifications the server sends are
`notifications/resources/updated` (see [Resources](#resources)) and
`notifications/tools/list_changed`, the latter only in `lazy` mode, right after
the call that grew the list: over stdio it is the next line after that call's
reply; over HTTP, when the request's `Accept` includes `text/event-stream`, the
answer is an event stream of the notification and then the reply, which ends
it (without that `Accept`, the reply is plain JSON and the client sees the
change at its next `tools/list`). The server sends no requests, so it keeps no
stream open and `GET /mcp` is not served.

## Same answers as the Python server

`sdk/python/samyama_mcp` builds its tools in Python (one per label and
relationship type); this server has meta-tools instead. They are named
differently, but on the same graph their **queries** must answer alike: the
same rows, the same values returned by name (a 1,800-byte `RETURN p.abstract`,
a 40-number `collect(i.price)`), the same node ids and scores, the same writes
refused.

**Bounded rendering is this server's alone.** `samyama_mcp` is deprecated and
feature-frozen (#2523), so it does not get the limits described under
[Bounded answers](#what-the-server-guarantees): inside a returned node or
relationship this server elides an embedding as `{"_vector_dims": n}` and cuts
a string over 1,024 bytes, and it holds every answer to `inline_budget_bytes`
and `max_row_bytes` with cursors to page the rest. The Python server returns
the node raw and has no cursors. On this server the whole node is one
`resources/read` of `samyama://default/node/{id}` away.
`sdk/python/tests/test_mcp_parity.py` asks both the same questions -- read
queries, bound parameters, lookups and searches by values with quotes,
backslashes and an injection attempt, writes, PageRank, a long string and a
collected list returned by name -- through the tool each one offers, and
compares the answers: the same rows, the same node ids, the same scores, the
same writes refused, and every tool on both declared read-only. On a node
carrying a 1,536-d embedding and an 1,800-byte string it checks the
difference above: elided and cut on this server, raw on the Python one. It needs the Python extension and a `samyama` binary, and is
skipped without them:

```bash
cargo build --bin samyama
cd sdk/python && maturin develop
SAMYAMA_BIN=../../target/debug/samyama pytest tests/test_mcp_parity.py
```

## Check it yourself

Over stdio, with any snapshot -- one message per line in, one per line out:

```bash
printf '%s\n' \
  '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"me","version":"0"}}}' \
  '{"jsonrpc":"2.0","method":"notifications/initialized"}' \
  '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' \
  '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"graph_query_readonly","arguments":{"cypher":"MATCH (n) RETURN count(n) AS n"}}}' \
  '{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"graph_query_readonly","arguments":{"cypher":"CREATE (n)"}}}' \
  | samyama mcp --snapshot g.sgsnap
```

The third answer counts the nodes; the fourth is `isError: true`, because the
server is read-only. Over HTTP, with the server running (`cargo run`):

```bash
curl -s localhost:8080/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
# A page from another site is refused (DNS rebinding):
curl -s -o /dev/null -w '%{http_code}\n' localhost:8080/mcp -H 'origin: http://evil.example' \
  -H 'content-type: application/json' -d '{"jsonrpc":"2.0","id":1,"method":"ping"}'   # 403
```

The [MCP Inspector](https://github.com/modelcontextprotocol/inspector)
(`npx @modelcontextprotocol/inspector samyama mcp --snapshot g.sgsnap`) shows
the same in a browser, and the official conformance suite runs against the
HTTP route with
`npx @modelcontextprotocol/conformance server --url http://localhost:8080/mcp`.
Of its server scenarios, `server-initialize`, `ping`, `tools-list` and
`dns-rebinding-protection` apply to a tools-only server; the rest need the
suite's own test tools, or resources and prompts (#2220).

## Several graphs

```bash
samyama mcp --snapshot sales=sales.sgsnap --snapshot hr=hr.sgsnap --catalog hr=hr.queries.json
```

One process serves them all, each read-only and in memory (#2523).

- Every tool and prompt then has a **required** `graph` argument, listing the
  names. A call without it, or with an unknown name, is refused with the names
  there are: a guess would answer from the wrong graph and look right.
- Resources are at `samyama://{name}/...`, and `samyama_read_resource` reads
  the name from the URI. A cut answer's `resource_uri` holds its graph's name.
- A question uses one graph; there are no queries across graphs.
- The tool mode is `progressive` unless `lazy` is asked for. `eager` is refused:
  it lists a tool per label of one graph.
- Names are up to 64 letters, digits, `_`, `-` and `.`. Two graphs of one name,
  or an unnamed one among several, is a usage error (exit 64).

With one snapshot nothing changes, and `--graph` only names it.

## Not here yet

- **Resources and prompts in the Python generator** (`sdk/python/samyama_mcp`):
  #2220.
- **Per-grant capabilities**: the HTTP route is held to the server's
  Read/Write/Admin roles; finer grants are #2216.
- **Named graphs and tenants over HTTP**: `/mcp` serves the default graph.
  Over stdio, see [Several graphs](#several-graphs).

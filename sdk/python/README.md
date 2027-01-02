# samyama — Python SDK for the Samyama Graph Database

Python bindings for [Samyama](https://github.com/samyama-ai/samyama-graph), a
property-graph database with a Cypher query engine. The extension module is
built from Rust with PyO3 on top of `crates/samyama-sdk`, so the embedded mode
runs the engine in-process — no server, no network.

## Install

```bash
pip install samyama
```

Wheels are `abi3` and work on CPython 3.8+.

The package also installs `samyama_aio` (asyncio wrapper), `samyama_nb`
(notebook helpers) and `samyama_mcp` (an MCP server, entry point
`samyama-mcp-serve`).

## Connect

Two modes. Embedded runs the engine inside your process:

```python
from samyama import SamyamaClient

client = SamyamaClient.embedded()
```

Remote talks to a running Samyama server over HTTP:

```python
from samyama import SamyamaClient

client = SamyamaClient.connect(
    "http://localhost:8080",
    timeout_seconds=30.0,          # whole-request deadline
    connect_timeout_seconds=5.0,   # TCP connect only
    max_retries=2,
    retry_base_delay_ms=100,
)
```

A refused connection is retried for any request. A timeout is retried for
reads (`query_readonly`, `query_stream`, `nlq`, `status`) and for writes, which
carry an `Idempotency-Key` by default: the server applies a keyed write once
however often it is sent (#2176). A write without a key
(`idempotency_keys=False`, for a server older than #2176) that times out raises
`samyama.RequestTimeoutError` (a `RuntimeError` subclass) without being sent
again, because the server may already have applied it.

Both return the same `SamyamaClient`, with the same query methods. Graph
algorithms (`page_rank`, `wcc`, `scc`, `bfs`, `dijkstra`, `pca`,
`triangle_count`) and the vector methods (`create_vector_index`, `add_vector`,
`vector_search`) are embedded-only and raise `RuntimeError` on a remote client.

## First query

```python
from samyama import SamyamaClient

client = SamyamaClient.embedded()

client.query('CREATE (:Person {name: "Alice"})-[:KNOWS]->(:Person {name: "Bob"})')

result = client.query_readonly(
    "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name"
)

print(result.columns)   # ['a.name', 'b.name']
for row in result.records:
    print(row)          # ['Alice', 'Bob']
print(len(result))      # 1
```

`query` is read-write, `query_readonly` is read-only. Both take an optional
`graph` argument, which defaults to `"default"`; this build serves a single
graph and rejects any other name.

Pass values as `params` and refer to them as `$name`; a value is bound, never
written into the query text, so a quote in it is just a character:

```python
client.query_readonly(
    "MATCH (p:Person) WHERE p.name = $name RETURN p.name",
    params={"name": "O'Brien"},
)
```

A value may be `None`, a `bool`, an `int` (64-bit), a finite `float`, a `str`,
or a `list`, `tuple` or `dict` (with `str` keys) of these, nested up to 64
deep. `AsyncSamyamaClient` takes the same `params`.

A `QueryResult` exposes `columns`, `records`, `nodes`, `edges`, and `len()`.

Other methods on the client: `status()` (returns a `ServerStatus` with
`status`, `version`, `nodes`, `edges`), `ping()`, `list_graphs()`,
`delete_graph(graph="default")`.

## Arrow, pandas and Parquet

`query_arrow` returns a read query's result as a `pyarrow.Table`, with no file
in between:

```python
tbl = client.query_arrow("MATCH (p:Person) RETURN p.name AS name, p.age AS age")
df = tbl.to_pandas()              # or polars.from_arrow(tbl)

raw = client.export("MATCH (p:Person) RETURN p.name AS name", format="parquet")
open("people.parquet", "wb").write(raw)
```

- **Typed columns.** An integer property becomes `int64`, a float `double`, a
  list of strings `list<string>`, and a missing property a null. The engine's own
  export encoder sets the types, the same one behind `POST /api/query/export`.
- **No server needed for an embedded client.** It runs that encoder in this
  process. A remote client reads the endpoint. Both give the same table.
- **`export` returns the encoded bytes.** You get an Arrow IPC stream
  (`format="arrow"`, the default) or a Parquet file (`format="parquet"`), and it
  doesn't need pyarrow.
- **pyarrow is optional.** It isn't a dependency of this SDK; `query_arrow`
  imports it when called, and an `ImportError` names the package if it's missing.
- **Reads only.** A write raises `RuntimeError` before it runs, as the endpoint
  refuses one.
- **Async and cancellable.** Both methods take `cancel=`, and `samyama_aio` has
  both.

## PyTorch and HuggingFace datasets

`samyama_torch` turns a query result into a PyTorch dataset, and `samyama_hf`
into a HuggingFace `datasets.Dataset`. Both start from `query_arrow`, so the
rows come across as Arrow and are never parsed from text.

```python
from samyama_torch import GraphDataset

ds = GraphDataset.from_query(
    "MATCH (p:Paper) RETURN id(p) AS node, p.year AS year, p.embedding AS emb, p.field AS field",
    client=client, features=["year", "emb"], label="field", id_column="node",
)
for x, y in ds.dataloader(batch_size=64, shuffle=True):
    ...                           # x: float32 [64, 1 + dim(emb)], y: int64 [64]
ds.classes                        # the text labels, in index order

from samyama_hf import load_dataset

hf = load_dataset("MATCH (d:Doc) RETURN d.text AS text, d.topic AS label", client=client)
splits = hf.train_test_split(test_size=0.2, seed=0)
```

- **Features** are numbers, booleans and lists of numbers (embeddings), joined
  into one `float32` row in the order you name them. **Labels** are integers or
  booleans (classes), floats (regression), or text (classes, sorted, kept in
  `classes`).
- **Nothing is filled in for you.** A null, a ragged embedding or a text column
  used as a feature raises `ValueError` naming the column and the fix to make in
  the query (`coalesce`, a `WHERE`).
- **PyTorch is needed only for `dataloader()` and `tensors()`.** The dataset is
  NumPy arrays, and a `DataLoader` turns them into tensors.
- **The HuggingFace dataset shares the result's memory.** It is built on the same
  Arrow buffers, with no copy, and the whole `datasets` API applies from there
  (`map`, `filter`, `with_format("torch")`, `push_to_hub`).
- Without `client=`, both read the server's export over HTTP, through
  `samyama_arrow`.
- Install what you use: `pip install "samyama[torch]"` or `pip install "samyama[hf]"`.

## Snapshots

A `.sgsnap` file is a whole graph in one file. In embedded mode the client
loads and saves one itself, so a notebook, an evaluation harness or an agent
needs no server and no network:

```python
from samyama import SamyamaClient

client = SamyamaClient.open_snapshot("pubmed.sgsnap")   # embedded, ready to query
client.query_readonly("MATCH (a:Article) RETURN count(a) AS n")

client.query('CREATE (:Note {text: "checked"})')
report = client.export_snapshot("pubmed-annotated.sgsnap")
print(report["nodes_exported"], report["bytes_written"], report["dropped"])
```

`import_snapshot(path)` adds a snapshot to a client's graph and returns a report
with the keys of the server's import response (`nodes_imported`,
`edges_imported`, `nodes_merged`, `merges_by_key`, `dedup_keys_unused`, ...)
plus `duration_ms`. Pass `dedup_keys=["drugbank_id"]` to merge incoming nodes
into existing ones that share a key value; `open_snapshot` takes the same
argument. `export_snapshot` replaces any file at `path`, and its `dropped` list
says what the format does not carry.

**Vectors added with `add_vector` are not carried.** `add_vector` puts a vector
in the vector index only, not on the node as a property, and a snapshot holds
node properties and index *declarations*. After `open_snapshot` the index exists
but is empty, and `vector_search` returns nothing; the export's `dropped` list
does not report it yet. Re-add the vectors after opening.

All three are embedded-only: a remote client raises `RuntimeError`, because a
server imports and exports its own snapshots (`POST /api/snapshot/import` and
`POST /api/snapshot/export`). A file that is missing
or is not a snapshot raises `RuntimeError` and leaves the graph unchanged.

## Evaluate an agent

`SamyamaEnv` runs scored episodes over a pinned snapshot, in the shapes a
Gymnasium-style rollout worker expects:

```python
from samyama import SamyamaEnv

env = SamyamaEnv("cricket.sgsnap", "tasks.jsonl", seed=42)
obs, info = env.reset()                    # obs["task_id"], obs["prompt"], obs["schema"]
obs, reward, terminated, truncated, info = env.step("MATCH (p:Player) RETURN p.name LIMIT 5")
obs, reward, terminated, truncated, info = env.step({"answer": ["V Kohli"]})
print(reward)                              # F1 against the answer key, in [0, 1]
```

An action is a Cypher string, `{"query": "..."}`, or `{"answer": [...]}`; the
answer ends the episode and is scored at once. A statement that fails comes
back as `{"kind": "error", "message": ...}` with the graph unchanged, not as an
exception. `verify(prediction)` scores an answer without ending the episode,
and `env.trajectory` lists the episode's actions in the form `step` takes, so
replaying them after `reset(task_id)` gives the same reward.

The answer key is computed from a copy of the snapshot the agent never
touches, so deleting nodes cannot change what it is scored against. An episode
that wrote to the graph is undone at the next `reset`: by rolling back to a
checkpoint of the snapshot, in time proportional to what it changed
(`info["rollbacks"]`), or by re-importing the snapshot after a schema change
such as a new index (`info["restores"]`). The same seed draws the same tasks. The tasks-file format
is in [`crates/samyama-sdk/src/env.rs`](../../crates/samyama-sdk/src/env.rs).

## asyncio

`samyama_aio` wraps the same client, running each call on a worker thread so
the event loop is not blocked:

```python
import asyncio
from samyama_aio import AsyncSamyamaClient

async def main():
    client = await AsyncSamyamaClient.embedded()
    await client.query('CREATE (:Person {name: "Alice"})')
    result = await client.query_readonly("MATCH (n:Person) RETURN n.name")
    print(result.records)   # [['Alice']]

asyncio.run(main())
```

`AsyncSamyamaClient.connect(url, **kwargs)` takes the same keyword arguments as
`SamyamaClient.connect`.

## Natural-language queries

`nlq` turns a question into Cypher. It returns the query and does not run it;
a generated query that writes is refused.

```python
client = SamyamaClient.embedded()
# ... load a graph ...
cypher = client.nlq("Who does Alice know?", provider="openai")  # key from OPENAI_API_KEY
result = client.query_readonly(cypher)
```

In embedded mode the translation happens in this process: the model is shown
this graph's schema, as the server would show it. The provider is read from
the same environment variables the server reads, and the keyword arguments
take their place for one call:

| argument       | environment variable it replaces                     |
|----------------|------------------------------------------------------|
| `provider`     | `NLQ_PROVIDER` — `openai`, `gemini`, `ollama`, `claudecode` or `mock`; no default |
| `model`        | `NLQ_MODEL` (default `gpt-4o`)                       |
| `api_key`      | the provider's own: `OPENAI_API_KEY`, `GEMINI_API_KEY` |
| `api_base_url` | `NLQ_API_BASE_URL`                                   |

No server is involved, but the provider still is: `openai` and `gemini` send
the question and the schema summary to that service. `mock` answers a fixed
query without leaving the process, for tests.

A remote client asks the server (`POST /api/nlq`), which chooses its own
provider, so passing any of these arguments to it raises `ValueError`.

## LlamaIndex chat memory

`SamyamaChatMemory` is LlamaIndex's `BaseMemory`, kept in Samyama Smriti's
episodic memory (#2134, `pip install 'samyama[llamaindex]'`):

```python
import samyama
from llama_index.core.chat_engine import SimpleChatEngine
from samyama_integrations.llamaindex_memory import SamyamaChatMemory

memory = SamyamaChatMemory.from_defaults(
    client=samyama.SamyamaClient.embedded(),   # or SamyamaClient.connect(url)
    session_id="user-42",                      # or chat_store_key=...
    agent_id="helper",                         # optional: agent_id, user_id, namespace
)
engine = SimpleChatEngine.from_defaults(llm=llm, memory=memory)
```

- Each message is one `(:AgentEpisode)`, written by `agent.memory.remember` in
  the memory's session, with the message on it: `chat_index`, `chat_role` and
  `chat_message` (the `ChatMessage` as JSON). `get_all()` reads them back in
  order; `reset()` deletes them and no other episode.
- `get()` returns the newest messages that fit `token_limit`, trimmed as
  `ChatMemoryBuffer` trims. `get(input)` (what `ContextChatEngine` calls) puts
  first one system message with the facts and procedures
  `agent.memory.compile_context` finds for the input, read in the memory's
  own scope (`session_id` plus `agent_id`, `user_id`, `namespace` when set),
  within `context_token_limit` (default a quarter of `token_limit`).
  `include_context=False` turns it off.
- Episodes are **agent memory**: a default `export_snapshot` leaves them out.

## LangChain and LlamaIndex

`samyama_integrations` plugs the graph into both frameworks. Each module
imports its framework only when imported, so install the extra you use:

```bash
pip install 'samyama[langchain]'     # langchain-core
pip install 'samyama[llamaindex]'    # llama-index-core
```

**LangChain.** `SamyamaGraph` has the methods of LangChain's `GraphStore`
(`query`, `get_schema`, `get_structured_schema`, `refresh_schema`,
`add_graph_documents`), so it takes the place of `Neo4jGraph` in a Cypher QA
chain or as the target of `LLMGraphTransformer`. `SamyamaCypherTool` gives
an agent read-only Cypher, with the schema in its description; a query that
writes is refused by the engine and the model sees the error.

```python
from samyama_integrations.langchain import SamyamaGraph, SamyamaCypherTool

graph = SamyamaGraph()                                # embedded; or url="http://localhost:8080"
graph.add_graph_documents(graph_docs, include_source=True)
graph.query("MATCH (d:Drug {id: $id})-[:TREATS]->(x) RETURN x.id", {"id": "Aspirin"})
tool = SamyamaCypherTool(graph=graph)
```

Extracted nodes are stored as `(:__Entity__:<type> {id, ...})`, merged on
`id`; source documents as `(:Document {id, text, ...metadata})` with
`-[:MENTIONS]->` to what was extracted from them.

**LlamaIndex.** `SamyamaPropertyGraphStore` is a `PropertyGraphStore`:

```python
from llama_index.core import PropertyGraphIndex
from samyama_integrations.llamaindex import SamyamaPropertyGraphStore

store = SamyamaPropertyGraphStore()                   # embedded; or url=...
index = PropertyGraphIndex.from_documents(docs, property_graph_store=store)
```

Nodes are `(:__Node__:<label> {id, ...})`; Cypher works through
`structured_query`, and `get_schema_str` feeds text-to-Cypher retrievers.
It does not answer vector queries: give the index a vector store beside it.

**Graphiti (Zep's agent memory).** `SamyamaDriver` (`samyama_graphiti`) is a
`GraphDriver` for `graphiti-core` 1.x: `pip install 'samyama[graphiti]'`.

```python
from graphiti_core import Graphiti
from samyama_graphiti import SamyamaDriver

driver = SamyamaDriver.embedded(path="agent_mem.sgsnap", vector_dimensions=1536)
# or a server: SamyamaDriver(url="http://localhost:8080")
await driver.build_indices_and_constraints()
graphiti = Graphiti(graph_driver=driver)
```

It rewrites the Neo4j-only parts of the Cypher Graphiti sends. What to know:

- **Facts have no full-text index.** Text search over facts reads every fact of
  the searched groups and scores it in Python. Node, episode and community
  text search use the engine's index.
- **Transactions** are atomic in embedded mode only. Against a server each
  statement commits on its own.
- **Groups** share one graph and are kept apart by `group_id`; `clone()`
  returns the same driver, as Graphiti's Neo4j driver does. A server refuses a
  `database` it does not serve.
- **Credentials** are not sent; `user` / `password` raise.
- Embeddings travel inside the query text, so bulk writes are large statements.

Without `graphiti-core` the driver still offers its own `add_episode`,
`facts_as_of` and `hybrid_search`.

The client sends query text without a parameter map, so both adapters write
`$name` parameters into the query as escaped literals, and every label and
property name as a backticked name. In embedded mode there is one graph,
`default`; a server serves several, chosen with `graph=`.

**LangGraph.** `SamyamaCheckpointSaver` is a LangGraph checkpointer
(`BaseCheckpointSaver`, sync and async), so a compiled graph keeps its threads
in Samyama (#2134, `pip install 'samyama[langgraph]'`):

```python
import samyama
from samyama_integrations.langgraph import SamyamaCheckpointSaver

client = samyama.SamyamaClient.embedded()             # or SamyamaClient.connect(url)
app = builder.compile(checkpointer=SamyamaCheckpointSaver(client))
app.invoke(inputs, {"configurable": {"thread_id": "t1"}})
app.get_state_history({"configurable": {"thread_id": "t1"}})   # time travel by checkpoint id
```

- Each checkpoint is an `(:AgentCheckpoint)` node and each pending write an
  `(:AgentCheckpointWrite)`, keyed by `thread`, `ns` and `checkpoint_id`:
  ordinary nodes, so a server persists them and a thread outlives the process.
  (#2093's MVCC checkpoints are in-memory only, so they are not used here.)
- `copy_thread` forks a thread with its whole history; `prune` with
  `keep_latest` keeps the newest checkpoint's full parent chain;
  `delete_thread` and `delete_for_runs` remove what they name.
- Both labels are **agent memory**: a default `export_snapshot` leaves them
  out, since a checkpoint can hold a user's conversation, and
  `export_snapshot(path, include_agent_memory=True)` writes them for a full
  backup an embedded agent can resume from.

## Google ADK memory

`SamyamaMemoryService` is Google ADK's `BaseMemoryService`, kept in Samyama
Smriti's episodic memory (#2134, `pip install 'samyama[adk]'`):

```python
import samyama
from google.adk.runners import Runner
from google.adk.tools import load_memory
from samyama_integrations.adk_memory import SamyamaMemoryService

memory = SamyamaMemoryService(samyama.SamyamaClient.embedded())  # or SamyamaClient.connect(url)
runner = Runner(agent=agent, app_name="helpdesk",                 # agent with tools=[load_memory]
                session_service=sessions, memory_service=memory)
await memory.add_session_to_memory(session)                       # again as it grows: no duplicates
await memory.search_memory(app_name="helpdesk", user_id="u1", query="refund")
```

- Each event with text is one `(:AgentEpisode)`, written by
  `agent.memory.remember` in the ADK session's id, with `namespace` = the app,
  `user_id` = the user and `visibility: 'user'`, and the event on it:
  `adk_event_id`, `adk_author`, `adk_timestamp` and `adk_content` (the
  `Content` as JSON). Events with no text (function calls alone) are not stored.
- `search_memory` ranks by `agent.memory.recall`'s score and returns the best
  `top_k` (default 10) with the exact `Content`, author and time, only from
  that app and user. Re-adding a session never duplicates an event; rewound
  events are deleted; `delete_memory` forgets one for good.
  `add_events_to_memory` and `add_memory` are supported too.
- Episodes are **agent memory**: a default `export_snapshot` leaves them out.

## More

- [`docs/SDK-API-CLI-ARCHITECTURE.md`](https://github.com/samyama-ai/samyama-graph/blob/main/docs/SDK-API-CLI-ARCHITECTURE.md)
  — how the SDKs, the HTTP API and the CLI fit together.
- [`sdk/README.md`](https://github.com/samyama-ai/samyama-graph/blob/main/sdk/README.md)
  — the other two SDKs (TypeScript, Rust).
- [`samyama_mcp/README.md`](https://github.com/samyama-ai/samyama-graph/blob/main/sdk/python/samyama_mcp/README.md)
  — the MCP server.

Apache-2.0.

<!-- The MCP Registry reads the next comment to confirm that its entry belongs to
     this PyPI package. Keep the name in step with the repository's server.json. -->
<!-- mcp-name: ai.samyama/samyama-graph -->

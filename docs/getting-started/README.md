# Getting started, by role

Four short tutorials, one per role. Each starts from an empty graph and takes
about ten minutes. Pick the one closest to what you are building:

| You are | You will | Start here |
|---|---|---|
| An application developer | Model data, read and write it, recommend, add an index, call it from your app | [application-developer.md](application-developer.md) |
| A data scientist | Load rows, describe them, run centrality and communities, get one table for pandas | [data-scientist.md](data-scientist.md) |
| An AI / agent developer | Vector, keyword and hybrid search, GraphRAG, a schema for the model, MCP | [ai-agent-developer.md](ai-agent-developer.md) |
| A DBA or operator | Inspect the schema, read plans, add constraints, profile, check integrity | [dba.md](dba.md) |

Each needs a running server first: the [README quickstart](../../README.md#getting-started)
starts one with Docker or from source.

## Setup guides

Step-by-step guides for installing and connecting, in [setup/](setup/):

| Guide | Use it when you want to |
|---|---|
| [Docker setup](setup/docker-setup.md) | Run a local server with Docker Compose |
| [Python embedded mode](setup/python-embedded.md) | Run the engine inside Python, without a server |
| [CLI](setup/cli.md) | Query a running server from the terminal |
| [SDKs](setup/sdk.md) | Connect from Python, TypeScript/JavaScript or Rust |
| [REST API](setup/rest-api.md) | Call the server over HTTP without an SDK |
| [Vector search](setup/vector-search.md) | Create a vector index and run a similarity search |
| [Load and explore a knowledge graph](setup/knowledge-graphs.md) | Import the DBMS Research snapshot and query it |
| [Contributing](setup/contributing.md) | Build from source, run the checks and open a pull request |

## How these pages are tested

A tutorial that has stopped working is worse than none, so these are checked
on every pull request (DX-07). `examples/doc_check.rs`, the CH-DOC-EXEC gate,
treats every page in this directory except this one as a tutorial:

- Its fenced `cypher` blocks run **in order on one fresh graph**, as a reader
  following the page would run them. Every statement must succeed.
- The last statement of each block must return at least one row, so every step
  shows the reader something.
- A block fenced as `cypher,ignore` is not run. `dba.md` uses one for a
  statement that fails on purpose.
- CI names the four pages (`--expect-tutorials`), so deleting or renaming one
  fails the build instead of quietly dropping a role.

Statements in a block are separated by a blank line and end with `;`, with no
`;` inside a statement and no comment lines. That way a tool that splits on
`;` and one that splits on blank lines see the same statements. `doc_check`
checks this too.

To run the check locally:

```bash
cargo run --release --example doc_check -- --expect-tutorials application-developer.md,data-scientist.md,ai-agent-developer.md,dba.md
```

## Adding a role

Add a page here, add it to the table above and to `--expect-tutorials` in
`.github/workflows/ci.yml`, and run the command above.

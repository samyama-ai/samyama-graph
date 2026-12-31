# Samyama Graph SDK Getting Started

Install the official Samyama Graph SDK for your language, connect to a running
graph server, and execute your first graph query in four steps. The same query
and result are shown for Python, TypeScript/JavaScript and Rust.

## Prerequisites

- A running Samyama Graph server. For a local server, follow the
  [Docker setup](docker-setup.md) guide first.
- The runtime for your language:

| SDK | Runtime | Package |
|---|---|---|
| Python | CPython 3.8 or later | [`samyama`](https://pypi.org/project/samyama/) on PyPI |
| TypeScript/JavaScript | Node.js 18 or later (ESM only) | [`samyama-sdk`](https://www.npmjs.com/package/samyama-sdk) on npm |
| Rust | Rust 1.90 or later, plus a C++ compiler and libclang (see [CLI setup](cli.md#step-1-install-the-cli)) | `samyama-sdk` from the Git repository (not on crates.io) |

- No external API key is needed for the basic graph query below.

**Version compatibility:** use the SDK version that matches your server
version (for example SDK 1.21.0 with server 1.21.0).

Choose **one** language track below. Each track creates the same example data,
so use a fresh graph for each one; running two tracks against the same graph
creates a second Alice and Bob.

## Step 1: Install the SDK

| SDK | Installation |
|---|---|
| Python | `python -m pip install samyama` |
| TypeScript/JavaScript | `npm install samyama-sdk` |
| Rust | Add `samyama-sdk` as a Git dependency (below) |

**TypeScript/JavaScript:** run the install in a new Node.js project:

```bash
mkdir samyama-quickstart && cd samyama-quickstart
npm init -y
npm pkg set type=module
npm install samyama-sdk
```

**Rust:** create a project with `cargo new samyama-quickstart`, then add the SDK
and Tokio to `Cargo.toml`:

```toml
[dependencies]
samyama-sdk = { git = "https://github.com/samyama-ai/samyama-graph", tag = "v1.21.0" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The Rust SDK compiles the graph engine, so the first `cargo build` takes several
minutes.

## Step 2: Connect to Samyama Graph

Use only the SDK for your language.

**Python**

```python
from samyama import SamyamaClient

client = SamyamaClient.connect("http://localhost:8080")
```

**TypeScript/JavaScript**

```javascript
import { SamyamaClient } from "samyama-sdk";

const client = SamyamaClient.connectHttp("http://localhost:8080");
```

**Rust**

```rust
use samyama_sdk::{RemoteClient, SamyamaClient};

let client = RemoteClient::new("http://localhost:8080");
```

## Step 3: Execute your first graph query

Each example below is a complete program. Download it, or copy it.

### Python

**[⬇ Download sdk-quickstart.py](https://raw.githubusercontent.com/samyama-ai/samyama-graph/main/docs/getting-started/setup/sdk-quickstart.py)**

```python
from samyama import SamyamaClient

client = SamyamaClient.connect("http://localhost:8080")

client.query("""
CREATE (a:Person {name: 'Alice'})
-[:KNOWS]->(b:Person {name: 'Bob'})
""")

result = client.query("""
MATCH (a:Person)-[:KNOWS]->(b:Person)
RETURN a.name AS person, b.name AS knows
""")

print(result.records)
```

Run:

```bash
python sdk-quickstart.py
```

### TypeScript/JavaScript

**[⬇ Download sdk-quickstart.mjs](https://raw.githubusercontent.com/samyama-ai/samyama-graph/main/docs/getting-started/setup/sdk-quickstart.mjs)**

Save it in the Node.js project from Step 1:

```javascript
import { SamyamaClient } from "samyama-sdk";

const client = SamyamaClient.connectHttp("http://localhost:8080");

await client.query(
  "CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})"
);

const result = await client.query(
  "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS person, b.name AS knows"
);

console.log(result.records);
```

Run:

```bash
node sdk-quickstart.mjs
```

**Typed TypeScript:**
[⬇ Download sdk-quickstart.ts](https://raw.githubusercontent.com/samyama-ai/samyama-graph/main/docs/getting-started/setup/sdk-quickstart.ts).
It uses the SDK's `QueryResult` type:

```typescript
import { SamyamaClient, type QueryResult } from "samyama-sdk";

const client = SamyamaClient.connectHttp("http://localhost:8080");

await client.query(
  "CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})"
);

const result: QueryResult = await client.query(
  "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS person, b.name AS knows"
);

for (const [person, knows] of result.records as [string, string][]) {
  console.log(`${person} knows ${knows}`);
}
```

Node.js 22.18 or later runs it directly with `node sdk-quickstart.ts` (the
project needs `"type": "module"`, set in Step 1). On older versions, compile it
with `tsc` or run it with `npx tsx sdk-quickstart.ts`. It prints
`Alice knows Bob`.

### Rust

**[⬇ Download sdk-main.rs](https://raw.githubusercontent.com/samyama-ai/samyama-graph/main/docs/getting-started/setup/sdk-main.rs)**

Save it as `src/main.rs` in the Cargo project from Step 1:

```rust
use samyama_sdk::{RemoteClient, SamyamaClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = RemoteClient::new("http://localhost:8080");

    client
        .query(
            "default",
            "CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})",
        )
        .await?;

    let result = client
        .query(
            "default",
            "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS person, b.name AS knows",
        )
        .await?;

    println!("{:?}", result.records);
    Ok(())
}
```

Run:

```bash
cargo run
```

## Step 4: Verify the result

All three SDKs return the same result. Only the way each language prints it
differs:

| SDK | Output |
|---|---|
| Python | `[['Alice', 'Bob']]` |
| TypeScript/JavaScript | `[ [ 'Alice', 'Bob' ] ]` |
| Rust | `[[String("Alice"), String("Bob")]]` (each cell is a `serde_json::Value`) |

| person | knows |
|---|---|
| Alice | Bob |

`result.records` holds one list per row, in the order of `result.columns`
(`person`, `knows`).

## Query signatures

| SDK | Query call | Graph |
|---|---|---|
| Python | `client.query(cypher, graph="default")` | Optional keyword argument |
| TypeScript/JavaScript | `await client.query(cypher, graph = "default")` | Optional second argument |
| Rust | `client.query(graph, cypher).await?` | **First** argument, required |

## Troubleshooting

- **Connection error.** The server is not running, or not on
  `http://localhost:8080`. Start it with the [Docker setup](docker-setup.md)
  guide.
- **Python: `pip` compiles, or fails with an error about Rust.** See
  [Python troubleshooting](python-embedded.md#troubleshooting).
- **Node.js: `Cannot use import statement outside a module`.** Run
  `npm pkg set type=module`, or use the `.mjs` file.
- **Rust: `Unable to find libclang`.** Install the native build tools listed in
  the [CLI setup](cli.md#step-1-install-the-cli).

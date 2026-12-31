# Samyama Graph CLI Getting Started

Install the Samyama Graph command-line interface (`samyama-cli`), connect to a
running Samyama Graph server, and execute your first graph query in four steps.

## Prerequisites

- A running Samyama Graph server. For a local server, follow the
  [Docker setup](docker-setup.md) guide first.
- No external API key is needed for the basic graph query below.

## Step 1: Install the CLI

There is no prebuilt `samyama-cli` download yet: the release assets and the
Docker image contain only the server. Install it from source with Cargo.

**1. Install Rust** (1.90 or later) from <https://rustup.rs>.

**2. Install the native build tools.** The CLI links RocksDB, which needs a C++
compiler and libclang:

| OS | Command |
|---|---|
| Ubuntu / Debian | `sudo apt-get install -y build-essential cmake pkg-config libssl-dev clang libclang-dev` |
| Fedora / RHEL | `sudo dnf install -y gcc gcc-c++ cmake pkgconf-pkg-config openssl-devel clang clang-devel` |
| macOS | `xcode-select --install` |
| Windows | Visual Studio Build Tools (C++ workload) and LLVM (`winget install LLVM.LLVM`) |

**3. Install the CLI** from the release tag:

```bash
cargo install --git https://github.com/samyama-ai/samyama-graph --tag v1.21.0 samyama-cli
```

Cargo puts the binary in `~/.cargo/bin` (Windows: `%USERPROFILE%\.cargo\bin`),
which `rustup` adds to your PATH. The first build takes several minutes.

> `cargo install samyama-cli` (without `--git`) installs version 1.14.0 from
> crates.io, which is older than the server. Use the command above.

Verify the installation:

```bash
samyama-cli --version
```

It prints the version, for example `samyama 1.21.0`.

## Step 2: Connect to Samyama Graph

Check that the server answers:

```bash
samyama-cli --url http://localhost:8080 ping
```

The server answers `PONG`. Optionally, show the server status:

```bash
samyama-cli --url http://localhost:8080 status
```

```text
Status:  healthy
Version: 1.21.0
Nodes:   0
Edges:   0
```

`http://localhost:8080` is the default, so `--url` can be left out for a local
server. To use another server without typing `--url` each time, set the
`SAMYAMA_URL` environment variable.

## Step 3: Execute your first graph query

Create two nodes and a relationship in a fresh graph:

```bash
samyama-cli --url http://localhost:8080 query "CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})"
```

A `CREATE` with no `RETURN` prints `(no results)`.

Retrieve the relationship:

```bash
samyama-cli --url http://localhost:8080 --format table query "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS person, b.name AS knows"
```

## Step 4: Verify the result

**Expected output:**

```text
+--------+-------+
| person | knows |
+================+
| Alice  | Bob   |
+--------+-------+
1 row(s)
```

| person | knows |
|---|---|
| Alice | Bob |

`--format` accepts `table` (the default), `json` or `csv`.

## Optional: Interactive CLI shell

Start an interactive session:

```bash
samyama-cli --url http://localhost:8080 shell
```

Type Cypher queries at the `samyama>` prompt. Shell commands:

| Command | What it does |
|---|---|
| `:help` | List the shell commands |
| `:status` | Show the server status |
| `:ping` | Check the connection |
| `:quit` | Exit (also `:exit`, `:q`, or Ctrl-D) |

## Basic commands

| Command | What it does |
|---|---|
| `samyama-cli ping` | Check that the server answers |
| `samyama-cli status` | Show the server status |
| `samyama-cli query "<cypher>"` | Run a Cypher query (`--graph <name>` picks a graph; default `default`) |
| `samyama-cli shell` | Start the interactive shell |
| `samyama-cli --help` | List every command |

## Troubleshooting

- **`samyama-cli: command not found`.** `~/.cargo/bin` is not on your PATH.
  Open a new terminal, or add it to PATH.
- **`Error: HTTP error: error sending request`** on `ping`. The server is not running, or not on that
  URL. Start it (see [Docker setup](docker-setup.md)) and check the port.
- **The build fails with `Unable to find libclang`.** Install the native build
  tools in Step 1.

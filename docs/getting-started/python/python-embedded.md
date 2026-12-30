# Samyama Graph Python Embedded Mode Getting Started

Install Samyama Graph, run the graph database directly inside a Python
application, and execute your first graph query. You need no Docker, no
standalone server and no external API key.

## Prerequisites

| | Supported |
|---|---|
| Python | CPython 3.8 or later (one wheel covers every version from 3.8 up) |
| Linux | x86_64 and aarch64, glibc 2.28 or later (for example Ubuntu 20.04+, Debian 11+, RHEL 8+) |
| macOS | Intel (10.15 or later) and Apple Silicon (11 or later) |
| Windows | x64 |

On these platforms `pip` installs a prebuilt package (a wheel), so no compiler
or Rust toolchain is needed. Alpine Linux (musl) and 32-bit systems have no
wheel; see [Troubleshooting](#troubleshooting).

## Step 1: Install the Python SDK

With a supported Python installation, run:

```bash
python -m pip install samyama
```

A virtual environment is recommended:

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
python -m pip install samyama
```

## Step 2: Get the example application

**[⬇ Download quickstart.py](https://raw.githubusercontent.com/samyama-ai/samyama-graph/main/docs/getting-started/python/quickstart.py)**

If your browser opens the file instead of saving it, right-click the link and
choose **Save link as**. Or save the following as `quickstart.py`:

```python
from samyama import SamyamaClient

# Start Samyama Graph in embedded mode
client = SamyamaClient.embedded()

# Create two nodes and a relationship
client.query("""
CREATE (a:Person {name: 'Alice'})
-[:KNOWS]->(b:Person {name: 'Bob'})
""")

# Retrieve the relationship
result = client.query("""
MATCH (a:Person)-[:KNOWS]->(b:Person)
RETURN a.name AS person, b.name AS knows
""")

print(result.records)
```

## Step 3: Run the application

In the folder that contains `quickstart.py`, run:

```bash
python quickstart.py
```

## Step 4: Verify the result

**Expected output:**

```text
[['Alice', 'Bob']]
```

| person | knows |
|---|---|
| Alice | Bob |

`client.query(cypher)` returns a `QueryResult`. `result.records` is a list of
rows, one list per row, and `result.columns` holds the column names
(`['person', 'knows']`).

## The embedded database lifecycle

- `SamyamaClient.embedded()` starts an empty graph **inside your Python
  process**. There is no server and no network socket.
- The graph is **in memory**. It is gone when the process ends, so every run of
  `quickstart.py` starts from an empty graph.
- The embedded client serves one graph, named `default`.

To keep a graph between runs, save it to a `.sgsnap` snapshot file and open it
again later:

```python
from samyama import SamyamaClient

client = SamyamaClient.embedded()
client.query("CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})")
client.export_snapshot("my-graph.sgsnap")     # save the graph to a file

# Later, or in another script:
client = SamyamaClient.open_snapshot("my-graph.sgsnap")
print(client.query("MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name").records)
```

`export_snapshot` replaces an existing file at the same path.

## Troubleshooting

**`pip` starts compiling, or fails with an error about Rust or `cargo`.**
`pip` found no prebuilt wheel for your platform or for the newest version, and
fell back to building from source. Either install the newest version that has a
wheel for your platform:

```bash
python -m pip install --only-binary=:all: samyama
```

or install the Rust toolchain from <https://rustup.rs> and run
`python -m pip install samyama` again.

**`ModuleNotFoundError: No module named 'samyama'`.** The package was installed
for a different Python. Run both commands with the same interpreter:
`python -m pip install samyama`, then `python quickstart.py`.

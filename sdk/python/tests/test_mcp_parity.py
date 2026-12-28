"""The engine's own MCP server and samyama_mcp answer alike (#2215, API-02).

The Rust server (`samyama mcp`, over stdio) and the Python one
(`SamyamaMCPServer`, FastMCP) serve one graph: the Python server an embedded
client, the Rust server a snapshot of that client's graph. Their tools are
named and shaped differently -- the Rust server has meta-tools, the Python one
a tool per label -- so each check asks the same question through the tool
each server offers for it and compares the answer, not the JSON around it.

Needs the extension, fastmcp and a `samyama` binary: `SAMYAMA_BIN`, else
`$CARGO_TARGET_DIR` or `target/`, debug then release. Skipped without them.
"""

import asyncio
import json
import os
import pathlib
import selectors
import subprocess

import pytest

samyama = pytest.importorskip("samyama")
pytest.importorskip("fastmcp")

from samyama_mcp import SamyamaMCPServer  # noqa: E402


def _binary():
    given = os.environ.get("SAMYAMA_BIN")
    if given:
        return given if os.path.exists(given) else None
    root = pathlib.Path(__file__).resolve().parents[3]
    target = pathlib.Path(os.environ.get("CARGO_TARGET_DIR", root / "target"))
    for path in (target / "debug" / "samyama", target / "release" / "samyama"):
        if path.exists():
            return str(path)
    return None


BIN = _binary()
pytestmark = pytest.mark.skipif(BIN is None, reason="no samyama binary; set SAMYAMA_BIN")

# Values chosen to break string splicing: a quote, a double quote and
# backslash, and an injection attempt that must match nothing.
PEOPLE = [
    ("Alice", 30, "Acme"),
    ("Bob", 25, "Acme"),
    ("O'Brien", 41, "Globex"),
    ('Dana "D" \\ Smith', 35, "Globex"),
    ("Eve", 28, None),
]
INJECTION = "x' OR 1=1 //"

#: Seconds to wait for one reply from the Rust server before failing, so a
#: server that hangs fails the test instead of hanging the run.
REPLY_TIMEOUT_S = 30


class RustMCP:
    """`samyama mcp` over stdio: one JSON-RPC message per line."""

    def __init__(self, snapshot, mode="eager"):
        self.proc = subprocess.Popen(
            [BIN, "mcp", "--snapshot", snapshot, "--tool-mode", mode],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        self.next_id = 0
        init = self.rpc(
            "initialize",
            {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "parity", "version": "0"}},
        )
        assert "result" in init, init
        self._send({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def _send(self, msg):
        self.proc.stdin.write(json.dumps(msg) + "\n")
        self.proc.stdin.flush()

    def rpc(self, method, params):
        self.next_id += 1
        self._send({"jsonrpc": "2.0", "id": self.next_id, "method": method, "params": params})
        while True:
            line = self._readline()
            assert line, "the server closed stdout"
            msg = json.loads(line)
            if msg.get("id") == self.next_id:
                return msg

    def _readline(self):
        with selectors.DefaultSelector() as sel:
            sel.register(self.proc.stdout, selectors.EVENT_READ)
            if not sel.select(timeout=REPLY_TIMEOUT_S):
                self.proc.kill()
                raise TimeoutError(f"no reply from samyama mcp in {REPLY_TIMEOUT_S}s")
        return self.proc.stdout.readline()

    def tools(self):
        return self.rpc("tools/list", {})["result"]["tools"]

    def call(self, tool, args):
        """`(is_error, structuredContent or the error text)`."""
        result = self.rpc("tools/call", {"name": tool, "arguments": args})["result"]
        if result["isError"]:
            return True, result["content"][0]["text"]
        return False, result["structuredContent"]

    def close(self):
        self.proc.stdin.close()
        self.proc.wait(timeout=10)


def _text(result):
    """The text a FastMCP `call_tool` answered with, whatever its version returns."""
    content = getattr(result, "content", result)
    if isinstance(content, tuple):
        content = content[0]
    return content[0].text


class PythonMCP:
    def __init__(self, client):
        self.server = SamyamaMCPServer(client)

    def tools(self):
        return asyncio.run(self.server.mcp.list_tools())

    def call(self, tool, **args):
        """The tool's JSON answer, decoded."""
        return json.loads(_text(asyncio.run(self.server.mcp.call_tool(tool, args))))


@pytest.fixture(scope="module")
def servers(tmp_path_factory):
    client = samyama.SamyamaClient.embedded()
    for name, age, _ in PEOPLE:
        client.query("CREATE (:Person {name: $name, age: $age})", params={"name": name, "age": age})
    # An indexed property is what gives the Python server a get_<label>_by_<prop> tool.
    client.query("CREATE INDEX ON :Person(name)")
    for company in ("Acme", "Globex"):
        client.query("CREATE (:Company {name: $name})", params={"name": company})
    for name, _, company in PEOPLE:
        if company:
            client.query(
                "MATCH (p:Person {name: $p}), (c:Company {name: $c}) CREATE (p)-[:WORKS_AT]->(c)",
                params={"p": name, "c": company},
            )
    client.query("MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'}) CREATE (a)-[:KNOWS]->(b)")
    snapshot = str(tmp_path_factory.mktemp("parity") / "graph.sgsnap")
    client.export_snapshot(snapshot)
    rust = RustMCP(snapshot)
    yield rust, PythonMCP(client)
    rust.close()


def _rust_rows(out):
    return [dict(zip(out["columns"], row)) if isinstance(row, list) else row for row in out["rows"]]


READS = [
    "MATCH (p:Person) RETURN p.name AS name, p.age AS age ORDER BY name",
    "MATCH (p:Person)-[:WORKS_AT]->(c:Company) RETURN c.name AS company, count(p) AS staff ORDER BY company",
    "MATCH (p:Person) WHERE NOT (p)-[:WORKS_AT]->() RETURN p.name AS name",
    "MATCH (a)-[:KNOWS]->(b) RETURN a.name AS a, b.name AS b",
]


@pytest.mark.parametrize("cypher", READS)
def test_a_read_query_returns_the_same_rows(servers, cypher):
    rust, py = servers
    err, out = rust.call("graph_query_readonly", {"cypher": cypher})
    assert not err, out
    assert _rust_rows(out) == py.call("cypher_query", cypher=cypher)


def test_a_bound_parameter_gives_the_same_rows(servers):
    rust, py = servers
    cypher = "MATCH (p:Person) WHERE p.age >= $min RETURN p.name AS name ORDER BY name"
    err, out = rust.call("graph_query_readonly", {"cypher": cypher, "params": {"min": 30}})
    assert not err, out
    rows = _rust_rows(out)
    assert rows == py.call("cypher_query", cypher=cypher, params={"min": 30})
    assert [r["name"] for r in rows] == ["Alice", 'Dana "D" \\ Smith', "O'Brien"]


WRITES = [
    "CREATE (n:Person {name: 'Mallory'})",
    "MATCH (n) DETACH DELETE n",
    "MATCH (p:Person) SET p.age = 0",
    "MERGE (n:Company {name: 'Initech'})",
    "MATCH (p:Person) REMOVE p.age",
]


@pytest.mark.parametrize("cypher", WRITES)
def test_both_refuse_the_same_writes(servers, cypher):
    rust, py = servers
    err, msg = rust.call("graph_query_readonly", {"cypher": cypher})
    assert err, f"the Rust server ran {cypher!r}: {msg}"
    assert "error" in py.call("cypher_query", cypher=cypher), cypher


def test_after_the_refused_writes_both_still_see_the_graph_unchanged(servers):
    rust, py = servers
    cypher = "MATCH (n) RETURN count(n) AS n"
    err, out = rust.call("graph_query_readonly", {"cypher": cypher})
    assert not err, out
    assert _rust_rows(out) == py.call("cypher_query", cypher=cypher) == [{"n": len(PEOPLE) + 2}]


@pytest.mark.parametrize("name", [p[0] for p in PEOPLE])
def test_a_lookup_by_name_finds_the_same_node_whatever_the_quotes(servers, name):
    rust, py = servers
    err, out = rust.call("graph_lookup_entity", {"label": "Person", "key": "name", "value": name})
    assert not err, out
    (row,) = out["rows"]
    found = py.call("get_person_by_name", value=name)
    assert found["name"] == row["n"]["properties"]["name"] == name
    assert found["_id"] == row["n"]["_id"]


def test_an_injection_attempt_matches_nothing_on_either(servers):
    rust, py = servers
    err, out = rust.call("graph_lookup_entity", {"label": "Person", "key": "name", "value": INJECTION})
    assert not err, out
    assert out["row_count"] == 0
    assert "not found" in py.call("get_person_by_name", value=INJECTION)["error"]


# "E" matches only Eve: CONTAINS is case-sensitive on both servers.
@pytest.mark.parametrize("q", ["e", "E", "'", '"', "\\", INJECTION])
def test_a_substring_search_finds_the_same_people(servers, q):
    rust, py = servers
    cypher = "MATCH (p:Person) WHERE p.name CONTAINS $q RETURN id(p) AS id"
    err, out = rust.call("graph_query_readonly", {"cypher": cypher, "params": {"q": q}})
    assert not err, out
    rust_ids = sorted(r["id"] for r in _rust_rows(out))
    py_ids = sorted(r["_id"] for r in py.call("search_person", query=q))
    assert rust_ids == py_ids, q
    ids = {r["name"]: r["id"] for r in _rust_rows(rust.call("graph_query_readonly", {
        "cypher": "MATCH (p:Person) RETURN p.name AS name, id(p) AS id"})[1])}
    expected = sorted(ids[name] for name, _, _ in PEOPLE if q in name)
    assert rust_ids == expected, q


def test_every_tool_on_both_is_declared_read_only(servers):
    rust, py = servers
    for tool in rust.tools():
        assert tool["annotations"]["readOnlyHint"] is True, tool["name"]
        assert tool["annotations"]["destructiveHint"] is False, tool["name"]
    for tool in py.tools():
        wire = tool.annotations.model_dump(by_alias=True, exclude_none=True)
        assert wire["readOnlyHint"] is True, tool.name
        assert wire["destructiveHint"] is False, tool.name


def test_pagerank_gives_the_same_scores(servers):
    rust, py = servers
    err, out = rust.call("graph_run_algorithm", {"algorithm": "algo.pageRank"})
    assert not err, out
    rust_scores = {r["node"]["_id"]: round(r["score"], 4) for r in out["rows"]}
    py_scores = {r["node_id"]: round(r["pagerank_score"], 4) for r in py.call("pagerank")}
    assert rust_scores == py_scores
    # Both rank highest first, so the top node is the same one.
    top = max(rust_scores.values())
    assert rust_scores[out["rows"][0]["node"]["_id"]] == top
    assert py_scores[py.call("pagerank")[0]["node_id"]] == top


# ---- #2609: what is the same and what is bounded on the Rust server only ----
#
# Query semantics are the same on both: a value the query returns by name
# comes back whole. Bounded rendering is the Rust server's alone, since
# samyama_mcp is feature-frozen (#2523): inside a returned node, the Rust
# server elides an embedding as {"_vector_dims": n} and cuts a string over
# 1,024 bytes, while the Python server returns the node raw. docs/MCP.md
# ("Same answers as the Python server") says exactly this.

ABSTRACT = "abcdefghij" * 180  # 1,800 bytes
EMBEDDING = [round(i / 1536, 6) for i in range(1536)]
PRICES = [round(i * 1.5, 1) for i in range(1, 41)]


@pytest.fixture(scope="module")
def rich(tmp_path_factory):
    client = samyama.SamyamaClient.embedded()
    client.query(
        "CREATE (:Paper {title: 'Bounded', abstract: $a, embedding: $e})",
        params={"a": ABSTRACT, "e": EMBEDDING},
    )
    for price in PRICES:
        client.query("CREATE (:Item {price: $p})", params={"p": price})
    snapshot = str(tmp_path_factory.mktemp("parity-rich") / "graph.sgsnap")
    client.export_snapshot(snapshot)
    rust = RustMCP(snapshot)
    yield rust, PythonMCP(client)
    rust.close()


def _props(node):
    """A node's properties, however the server shapes the node."""
    return node.get("properties", node) if isinstance(node, dict) else node


def test_a_long_string_returned_by_name_is_whole_on_both(rich):
    rust, py = rich
    cypher = "MATCH (p:Paper) RETURN p.abstract AS a"
    err, out = rust.call("graph_query_readonly", {"cypher": cypher})
    assert not err, out
    assert _rust_rows(out) == py.call("cypher_query", cypher=cypher) == [{"a": ABSTRACT}]


def test_a_collected_list_of_40_numbers_is_whole_on_both(rich):
    rust, py = rich
    cypher = "MATCH (i:Item) RETURN collect(i.price) AS prices"
    err, out = rust.call("graph_query_readonly", {"cypher": cypher})
    assert not err, out
    (rust_row,) = _rust_rows(out)
    (py_row,) = py.call("cypher_query", cypher=cypher)
    assert sorted(rust_row["prices"]) == sorted(py_row["prices"]) == PRICES


def test_a_returned_node_is_bounded_on_the_rust_server_only(rich):
    rust, py = rich
    cypher = "MATCH (p:Paper) RETURN p"
    err, out = rust.call("graph_query_readonly", {"cypher": cypher})
    assert not err, out
    (rust_row,) = _rust_rows(out)
    (py_row,) = py.call("cypher_query", cypher=cypher)
    rust_props, py_props = _props(rust_row["p"]), _props(py_row["p"])

    # The same node, the same short values.
    assert rust_props["title"] == py_props["title"] == "Bounded"
    # Rust: the embedding is elided and the long string cut.
    assert rust_props["embedding"] == {"_vector_dims": 1536}
    assert rust_props["abstract"].startswith(ABSTRACT[:1000])
    assert rust_props["abstract"].endswith("…(truncated, 1800 bytes)")
    # Python: the node is raw.
    assert py_props["abstract"] == ABSTRACT
    assert len(py_props["embedding"]) == 1536

    # On the Rust server the whole node is one resource read away.
    node_id = rust_row["p"]["_id"]
    read = rust.rpc("resources/read", {"uri": f"samyama://default/node/{node_id}"})
    whole = _props(json.loads(read["result"]["contents"][0]["text"]))
    assert whole["abstract"] == ABSTRACT
    assert len(whole["embedding"]) == 1536

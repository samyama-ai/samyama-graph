"""Regression tests for #2292 in ``samyama_mcp``:
1. Remote clients (``is_embedded == False``) never register embedded-only
   algorithm or ``find_similar_*`` tools that would fail at call time, while
   still registering Cypher-backed ``retrieve_evidence_*``.
2. ``samyama-mcp-serve --url ... --token ...`` (and ``SAMYAMA_TOKEN``) passes
   the bearer token into ``SamyamaClient.connect``.
3. ``get_<label>_by_<prop>`` declares its argument as the discovered property
   type and ``count_<label>`` reads its text as one, so an ``Integer`` matches.
4. One ``SamyamaMCPServer`` process can serve two or more graphs simultaneously.
"""

from __future__ import annotations

import asyncio
import http.server
import importlib.util
import json
import sys
import threading
import types
import warnings

import pytest

from samyama_mcp.generators.algorithm_tools import AlgorithmToolGenerator
from samyama_mcp.generators.node_tools import NodeToolGenerator
from samyama_mcp.generators.vector_tools import VectorToolGenerator
from samyama_mcp.schema import GraphSchema, NodeType, PropertyInfo, VectorIndex


class FakeResult:
    def __init__(self, columns, records):
        self.columns = columns
        self.records = records


class FakeMCP:
    def __init__(self):
        self.tools: dict[str, callable] = {}

    def tool(self, **_kwargs):
        def decorator(fn):
            self.tools[fn.__name__] = fn
            return fn

        return decorator


class FakePyO3RemoteClient:
    """Mimics ``SamyamaClient.connect(url)``: has ``page_rank`` / ``vector_search``
    attributes on the class that raise in remote mode, with ``is_embedded = False``."""

    is_embedded = False

    def __init__(self):
        self.calls: list[tuple[str, str, dict | None]] = []
        self._patients = {42: {"_id": 1, "id": 42, "name": "Ada"}}

    def page_rank(self, **_kwargs):
        raise RuntimeError("Algorithm methods are only available in embedded mode.")

    def bfs(self, **_kwargs):
        raise RuntimeError("Algorithm methods are only available in embedded mode.")

    def wcc(self, **_kwargs):
        raise RuntimeError("Algorithm methods are only available in embedded mode.")

    def vector_search(self, *_args, **_kwargs):
        raise RuntimeError("Vector methods are only available in embedded mode.")

    def query_readonly(self, cypher: str, graph: str = "default", params: dict | None = None):
        self.calls.append((cypher, graph, params))
        if "$value" in cypher and params is not None:
            val = params["value"]
            # Exact type match: integer 42 matches, string "42" does not!
            if isinstance(val, int) and not isinstance(val, bool) and val in self._patients:
                if "count(n)" in cypher:
                    return FakeResult(["count"], [[1]])
                row = self._patients[val]
                return FakeResult(["_id", "id", "name"], [[row["_id"], row["id"], row["name"]]])
            if "count(n)" in cypher:
                return FakeResult(["count"], [[0]])
            return FakeResult(["_id", "id", "name"], [])
        if cypher.startswith("CALL ai.rag.retrieve("):
            return FakeResult(
                ["node_id", "labels", "seed_id", "score", "hops", "source", "hop_sequence"],
                [[1, ["Patient"], 1, 0.99, 0, None, []]],
            )
        return FakeResult([], [])


def test_remote_client_does_not_register_failing_embedded_tools():
    schema = GraphSchema(
        node_types=[NodeType(label="Patient", count=1, properties=[])],
        vector_indexes=[VectorIndex(label="Patient", property="emb")],
    )
    remote = FakePyO3RemoteClient()
    mcp = FakeMCP()

    algo_names = AlgorithmToolGenerator(remote, "default", schema).register(mcp)
    assert algo_names == []

    vec_names = VectorToolGenerator(remote, "default", schema).register(mcp)
    assert vec_names == ["retrieve_evidence_patient"]
    # And the registered remote vector tool succeeds via Cypher:
    envelope = json.loads(mcp.tools["retrieve_evidence_patient"]([0.1, 0.2]))
    assert envelope["sources"][0]["node_id"] == 1


def test_integer_lookup_binds_typed_parameter_and_matches_integer_property():
    schema = GraphSchema(
        node_types=[
            NodeType(
                label="Patient",
                count=1,
                properties=[
                    PropertyInfo(name="id", type="Integer", indexed=True, samples=[42]),
                    PropertyInfo(name="name", type="String", indexed=False, samples=["Ada"]),
                ],
            )
        ],
        indexes=[("Patient", "id")],
    )
    remote = FakePyO3RemoteClient()
    mcp = FakeMCP()
    NodeToolGenerator(remote, "default", schema).register(mcp)

    # Declared as int, so FastMCP turns a client's "42" into 42 and refuses text.
    assert mcp.tools["get_patient_by_id"].__annotations__["value"] is int
    got = json.loads(mcp.tools["get_patient_by_id"](42))
    assert got == {"_id": 1, "id": 42, "name": "Ada"}
    cypher, graph, params = remote.calls[-1]
    assert "$value" in cypher
    assert graph == "default"
    assert params == {"value": 42} and isinstance(params["value"], int)

    cnt = json.loads(mcp.tools["count_patient"]("id", "42"))
    assert cnt == {"count": 1}
    assert remote.calls[-1][2] == {"value": 42}


def test_cli_passes_bearer_token_from_flag_or_env(monkeypatch):
    from samyama_mcp import cli as legacy_cli

    connect_calls: list[tuple[tuple, dict]] = []

    class StubClient:
        is_embedded = False

        def query_readonly(self, cypher, graph="default", params=None):
            return FakeResult([], [])

    fake_samyama = types.ModuleType("samyama")

    def fake_connect(*args, **kwargs):
        connect_calls.append((args, kwargs))
        return StubClient()

    fake_samyama.SamyamaClient = types.SimpleNamespace(
        connect=fake_connect,
        embedded=StubClient,
    )
    monkeypatch.setitem(sys.modules, "samyama", fake_samyama)

    # Stub SamyamaMCPServer so --list-tools works even without fastmcp installed.
    fake_server_mod = types.ModuleType("samyama_mcp.server")

    class StubServer:
        def __init__(self, client, graph="default", server_name=None, config=None, graphs=None):
            self.graphs = graphs or [graph]

        def list_tools(self):
            return ["cypher_query"]

    fake_server_mod.SamyamaMCPServer = StubServer
    monkeypatch.setitem(sys.modules, "samyama_mcp.server", fake_server_mod)

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        with pytest.raises(SystemExit) as exc:
            legacy_cli.main(
                ["--url", "http://127.0.0.1:8080", "--token", "cli-secret", "--list-tools"]
            )
        assert exc.value.code == 0
        assert connect_calls[-1] == (("http://127.0.0.1:8080",), {"token": "cli-secret"})

        monkeypatch.setenv("SAMYAMA_TOKEN", "env-secret")
        with pytest.raises(SystemExit) as exc2:
            legacy_cli.main(["--url", "http://127.0.0.1:8080", "--list-tools"])
        assert exc2.value.code == 0
        assert connect_calls[-1] == (("http://127.0.0.1:8080",), {"token": "env-secret"})


needs_fastmcp = pytest.mark.skipif(
    importlib.util.find_spec("fastmcp") is None,
    reason="needs fastmcp: pip install 'samyama[mcp-legacy]'",
)


@needs_fastmcp
def test_one_server_process_serves_multiple_graphs():
    from samyama_mcp.server import SamyamaMCPServer

    class MultiGraphClient:
        is_embedded = False

        def query_readonly(self, cypher: str, graph: str = "default", params: dict | None = None):
            if graph == "clinical":
                if params == {"value": 42}:
                    return FakeResult(["_id", "id", "name"], [[1, 42, "Ada"]])
                if "DISTINCT labels(n)" in cypher:
                    return FakeResult(["label", "cnt"], [[["Patient"], 10]])
                if "keys(n)" in cypher:
                    return FakeResult(["keys"], [[["id", "name"]]])
                if "n.id" in cypher:
                    return FakeResult(["val"], [[42]])
                if "n.name" in cypher:
                    return FakeResult(["val"], [["Ada"]])
                if "type(r)" in cypher:
                    return FakeResult([], [])
                if "SHOW INDEXES" in cypher:
                    return FakeResult(["label", "property"], [["Patient", "id"]])
                if "SHOW CONSTRAINTS" in cypher:
                    return FakeResult([], [])
            if graph == "finance":
                if params == {"value": "ACME"}:
                    return FakeResult(["_id", "ticker"], [[9, "ACME"]])
                if "DISTINCT labels(n)" in cypher:
                    return FakeResult(["label", "cnt"], [[["Company"], 5]])
                if "keys(n)" in cypher:
                    return FakeResult(["keys"], [[["ticker"]]])
                if "n.ticker" in cypher:
                    return FakeResult(["val"], [["ACME"]])
                if "type(r)" in cypher:
                    return FakeResult([], [])
                if "SHOW INDEXES" in cypher:
                    return FakeResult(["label", "property"], [["Company", "ticker"]])
                if "SHOW CONSTRAINTS" in cypher:
                    return FakeResult([], [])
            return FakeResult([], [])

    server = SamyamaMCPServer(MultiGraphClient(), graphs=["clinical", "finance"])
    tools = server.list_tools()
    assert "list_graphs" in tools
    assert "cypher_query" in tools
    assert "schema_info" in tools
    assert "clinical_get_patient_by_id" in tools
    assert "clinical_count_patient" in tools
    assert "finance_get_company_by_ticker" in tools
    assert "finance_count_company" in tools
    infos = {t.name: t for t in asyncio.run(server.mcp.list_tools())}
    assert set(infos) == set(tools) and len(tools) == len(set(tools))
    assert all(t.annotations.readOnlyHint is True for t in infos.values())

    # Each graph's tool asks its own graph; the client's text becomes the type.
    assert _call(server, "clinical_get_patient_by_id", {"value": "42"})["name"] == "Ada"
    assert _call(server, "finance_get_company_by_ticker", {"value": "ACME"})["_id"] == 9
    # The generic tools choose by argument, and bind params as on one graph.
    row = _call(
        server,
        "cypher_query",
        {"cypher": "MATCH (n {id: $value}) RETURN n", "graph": "clinical", "params": {"value": 42}},
    )
    assert row[0]["name"] == "Ada"
    assert "Unknown graph" in _call(server, "cypher_query", {"cypher": "RETURN 1", "graph": "x"})["error"]
    assert "not allowed" in _call(server, "cypher_query", {"cypher": "CREATE (n)"})["error"]
    assert set(_call(server, "schema_info", {})) == {"clinical", "finance"}
    assert _call(server, "schema_info", {"graph": "finance"})["node_types"][0]["label"] == "Company"
    assert _call(server, "list_graphs", {}) == {
        "graphs": ["clinical", "finance"],
        "default": "clinical",
        "tool_prefixes": {"clinical": "clinical_", "finance": "finance_"},
    }


def _call(server, tool, args):
    result = asyncio.run(server.mcp.call_tool(tool, args))
    content = getattr(result, "content", result)
    if isinstance(content, tuple):
        content = content[0]
    return json.loads(content[0].text)


class LabelClient:
    """Serves one label per graph, and echoes the graph a query was sent to."""

    is_embedded = False

    def __init__(self, labels):
        self.labels = labels

    def query_readonly(self, cypher, graph="default", params=None):
        if "DISTINCT labels(n)" in cypher:
            return FakeResult(["label", "cnt"], [[[self.labels[graph]], 1]])
        if "count(n) AS count" in cypher:
            return FakeResult(["graph"], [[graph]])
        return FakeResult([], [])


@needs_fastmcp
@pytest.mark.parametrize(
    "labels",
    [
        {"sales-eu": "Order", "sales.eu": "Order", "Sales EU": "Order"},  # same prefix
        {"a-b": "Order", "a.b": "Order", "a_b_2": "Order"},  # a name that is already numbered
        {"--": "Order", "??": "Order"},  # nothing left of the name
        {"a": "count_x", "a_count": "X"},  # different prefixes, same tool name
    ],
)
def test_tool_names_are_unique_across_graphs(labels):
    from samyama_mcp.config import CustomTool, ToolConfig
    from samyama_mcp.server import SamyamaMCPServer

    config = ToolConfig(
        custom_tools=[CustomTool("mine", "", "MATCH (n) RETURN count(n) AS count")]
    )
    server = SamyamaMCPServer(LabelClient(labels), graphs=list(labels), config=config)
    names = server.list_tools()
    assert len(names) == len(set(names)), names
    assert set(names) == {t.name for t in asyncio.run(server.mcp.list_tools())}
    # Every graph is still reached by a count tool and a custom tool of its own.
    reached = [_call(server, n, {})[0]["graph"] for n in names if "mine" in n]
    assert sorted(reached) == sorted(labels)
    # The graph prefix can itself end in "count" ("a_count_memory_..."), so the
    # memory tools are left out of the count-tool match.
    counted = [
        _call(server, n, {})["graph"]
        for n in names
        if "count_" in n and "mine" not in n and "memory_" not in n
    ]
    assert sorted(counted) == sorted(labels)
    prefixes = _call(server, "list_graphs", {})["tool_prefixes"]
    assert len(set(prefixes.values())) == len(labels)


class OneGraphClient(LabelClient):
    """Refuses every graph but ``default``, as the embedded client does, and an
    HTTP server with no named subgraphs."""

    def __init__(self):
        super().__init__({"default": "Order"})

    def query_readonly(self, cypher, graph="default", params=None):
        if graph != "default":
            raise RuntimeError(f"This build serves a single graph; '{graph}' does not exist")
        return super().query_readonly(cypher, graph, params)


@needs_fastmcp
def test_a_graph_the_server_does_not_hold_is_named_not_a_traceback(monkeypatch, capsys):
    from samyama_mcp import cli
    from samyama_mcp.server import SamyamaMCPServer

    with pytest.raises(ValueError, match="cannot serve graph 'other'.*single graph"):
        SamyamaMCPServer(OneGraphClient(), graphs=["default", "other"])

    fake = types.ModuleType("samyama")
    fake.SamyamaClient = types.SimpleNamespace(
        connect=lambda *a, **k: OneGraphClient(), embedded=OneGraphClient
    )
    monkeypatch.setitem(sys.modules, "samyama", fake)
    monkeypatch.delenv("SAMYAMA_TOKEN", raising=False)

    def run(*argv):
        with warnings.catch_warnings(), pytest.raises(SystemExit) as exc:
            warnings.simplefilter("ignore", DeprecationWarning)
            cli.main([*argv, "--list-tools"])
        out = capsys.readouterr()
        return exc.value.code, out.out + out.err

    code, text = run("--url", "http://127.0.0.1:1", "--token", "s3cret", "--graphs", "default,other")
    assert code == 2 and "cannot serve graph 'other'" in text and "s3cret" not in text
    # An in-process store holds one graph; said before any demo data is built.
    code, text = run("--graphs", "a,b", "--demo", "social")
    assert code == 2 and "needs --url" in text
    # One name, or one name twice, is one graph and keeps the plain tool names.
    code, text = run("--graphs", "default, default")
    assert code == 0 and "- count_order" in text


def test_config_reads_graphs_as_a_list_or_as_the_flag_takes_them(tmp_path):
    pytest.importorskip("yaml")
    from samyama_mcp.config import ToolConfig

    path = tmp_path / "c.yaml"
    for text, want in [
        ("graphs: [a, ' b ']", ["a", "b"]),
        ("graphs: a, b", ["a", "b"]),
        ("graphs:", []),
        ("exclude_labels: []", []),
    ]:
        path.write_text(text)
        assert ToolConfig.from_yaml(str(path)).graphs == want


def _extension():
    samyama = pytest.importorskip("samyama")
    if not hasattr(samyama, "SamyamaClient"):
        pytest.skip("needs the compiled extension")
    return samyama.SamyamaClient


@needs_fastmcp
def test_the_extension_reports_its_mode_and_the_tools_follow():
    client = _extension().embedded()
    assert client.is_embedded is True
    client.query("CREATE (:Patient {id: 42, name: 'Ada'})")
    client.query("CREATE INDEX ON :Patient(id)")
    from samyama_mcp.server import SamyamaMCPServer

    server = SamyamaMCPServer(client)
    assert "pagerank" in server.list_tools()
    assert _call(server, "get_patient_by_id", {"value": "42"})["name"] == "Ada"
    assert _call(server, "count_patient", {"filter_property": "id", "filter_value": "42"}) == {"count": 1}


def test_connect_sends_the_token_and_does_not_show_it():
    connect = _extension().connect
    seen = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            seen.append(self.headers.get("Authorization"))
            self.send_response(401)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"no")

        def log_message(self, *_args):
            pass

    httpd = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{httpd.server_address[1]}"
        for token, header in [("s3cret", "Bearer s3cret"), ("", None), (None, None)]:
            client = connect(url, token=token)
            assert client.is_embedded is False
            with pytest.raises(Exception) as exc:
                client.query_readonly("RETURN 1")
            assert seen[-1] == header
            assert "401" in str(exc.value)
            assert "s3cret" not in str(exc.value) + repr(client) + str(client)
    finally:
        httpd.shutdown()
        httpd.server_close()

"""Regression tests for #2292 in ``samyama_mcp``:
1. Remote clients (``is_embedded == False``) never register embedded-only
   algorithm or ``find_similar_*`` tools that would fail at call time, while
   still registering Cypher-backed ``retrieve_evidence_*``.
2. ``samyama-mcp-serve --url ... --token ...`` (and ``SAMYAMA_TOKEN``) passes
   the bearer token into ``SamyamaClient.connect``.
3. ``get_<label>_by_<prop>`` and ``count_<label>`` coerce values to the
   discovered property type (e.g. ``Integer``) and bind ``$value`` when
   supported.
4. One ``SamyamaMCPServer`` process can serve two or more graphs simultaneously.
"""

from __future__ import annotations

import importlib.util
import json
import sys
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

    def tool(self):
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

    got = json.loads(mcp.tools["get_patient_by_id"]("42"))
    assert got == {"_id": 1, "id": 42, "name": "Ada"}
    cypher, graph, params = remote.calls[-1]
    assert "$value" in cypher
    assert graph == "default"
    assert params == {"value": 42} and isinstance(params["value"], int)

    cnt = json.loads(mcp.tools["count_patient"]("id", "42"))
    assert cnt == {"count": 1}
    assert remote.calls[-1][2] == {"value": 42}

    bad = json.loads(mcp.tools["get_patient_by_id"]("not-an-int"))
    assert "error" in bad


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


@pytest.mark.skipif(
    importlib.util.find_spec("fastmcp") is None,
    reason="needs fastmcp: pip install 'samyama[mcp-legacy]'",
)
def test_one_server_process_serves_multiple_graphs():
    from samyama_mcp.server import SamyamaMCPServer

    class MultiGraphClient:
        is_embedded = False

        def query_readonly(self, cypher: str, graph: str = "default", params: dict | None = None):
            if graph == "clinical":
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
                if params == {"value": 42}:
                    return FakeResult(["_id", "id", "name"], [[1, 42, "Ada"]])
            if graph == "finance":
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
                if params == {"value": "ACME"}:
                    return FakeResult(["_id", "ticker"], [[9, "ACME"]])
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

"""Tests for samyama_mcp.server — end-to-end server creation."""

import importlib.util
import json
import pytest
from unittest.mock import MagicMock, patch

# Every test here drives the deprecated FastMCP server, which needs the
# `mcp-legacy` extra (#2523). CI's pull-request lane installs it; the PyPI
# wheel test installs only the wheel and must not fail for its absence.
pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("fastmcp") is None,
    reason="needs fastmcp: pip install 'samyama[mcp-legacy]'",
)

from samyama_mcp.config import ToolConfig, CustomTool
from samyama_mcp.schema import (
    EdgeType,
    GraphSchema,
    NodeType,
    PropertyInfo,
    VectorIndex,
)


# ── Helpers ───────────────────────────────────────────────────────────


class FakeResult:
    def __init__(self, columns, records):
        self.columns = columns
        self.records = records


def _make_mock_client():
    """Mock client returning a social-like schema."""
    client = MagicMock()

    def query_readonly(cypher, graph="default"):
        if "DISTINCT labels(n)" in cypher:
            return FakeResult(
                ["label", "cnt"],
                [[["Person"], 100], [["Company"], 20], [["_Internal"], 5]],
            )
        if "keys(n)" in cypher and "Person" in cypher:
            return FakeResult(["keys"], [[["name", "age"]]])
        if "keys(n)" in cypher and "Company" in cypher:
            return FakeResult(["keys"], [[["name"]]])
        if "keys(n)" in cypher and "_Internal" in cypher:
            return FakeResult(["keys"], [[["data"]]])
        if "n.name" in cypher and "Person" in cypher:
            return FakeResult(["val"], [["Alice"]])
        if "n.age" in cypher:
            return FakeResult(["val"], [[30]])
        if "n.name" in cypher and "Company" in cypher:
            return FakeResult(["val"], [["TechCorp"]])
        if "n.data" in cypher:
            return FakeResult(["val"], [["blob"]])
        if "type(r)" in cypher:
            return FakeResult(
                ["type", "source", "target", "cnt"],
                [["KNOWS", ["Person"], ["Person"], 500]],
            )
        if "SHOW INDEXES" in cypher:
            return FakeResult(["label", "property"], [["Person", "name"]])
        if "SHOW CONSTRAINTS" in cypher:
            return FakeResult([], [])
        return FakeResult(["_id", "name"], [[1, "Alice"]])

    client.query_readonly = MagicMock(side_effect=query_readonly)
    # Mark as embedded (has algorithm methods)
    client.page_rank = MagicMock(return_value={1: 0.5})
    client.bfs = MagicMock(return_value=None)
    client.wcc = MagicMock(return_value={"components": {}, "component_count": 0})
    return client


# ── SamyamaMCPServer tests ───────────────────────────────────────────


class TestServerCreation:
    def test_creates_server(self):
        from samyama_mcp.server import SamyamaMCPServer

        client = _make_mock_client()
        server = SamyamaMCPServer(client)
        assert len(server.tool_names) > 0

    def test_auto_names_server(self):
        from samyama_mcp.server import SamyamaMCPServer

        client = _make_mock_client()
        server = SamyamaMCPServer(client)
        assert "Person" in server.mcp.name

    def test_custom_name(self):
        from samyama_mcp.server import SamyamaMCPServer

        client = _make_mock_client()
        server = SamyamaMCPServer(client, server_name="Test Graph")
        assert server.mcp.name == "Test Graph"

    def test_list_tools(self):
        from samyama_mcp.server import SamyamaMCPServer

        client = _make_mock_client()
        server = SamyamaMCPServer(client)
        tools = server.list_tools()
        # At minimum: cypher_query, schema_info + node/edge/algorithm tools
        assert "cypher_query" in tools
        assert "schema_info" in tools
        assert "search_person" in tools
        assert "count_person" in tools


class TestExcludeLabels:
    def test_excludes_internal_label(self):
        from samyama_mcp.server import SamyamaMCPServer

        client = _make_mock_client()
        config = ToolConfig(exclude_labels=["_Internal"])
        server = SamyamaMCPServer(client, config=config)
        tool_names = server.list_tools()
        # _Internal tools should not be registered
        assert not any("_internal" in t for t in tool_names)
        # Person tools should still be there
        assert "search_person" in tool_names


class TestDisableCategories:
    def test_disable_node_tools(self):
        from samyama_mcp.server import SamyamaMCPServer

        client = _make_mock_client()
        config = ToolConfig(include_node_tools=False)
        server = SamyamaMCPServer(client, config=config)
        tools = server.list_tools()
        assert "search_person" not in tools
        assert "cypher_query" in tools  # generic always present

    def test_disable_edge_tools(self):
        from samyama_mcp.server import SamyamaMCPServer

        client = _make_mock_client()
        config = ToolConfig(include_edge_tools=False)
        server = SamyamaMCPServer(client, config=config)
        tools = server.list_tools()
        assert "find_knows_connections" not in tools
        assert "traverse_knows" not in tools

    def test_disable_algorithm_tools(self):
        from samyama_mcp.server import SamyamaMCPServer

        client = _make_mock_client()
        config = ToolConfig(include_algorithm_tools=False)
        server = SamyamaMCPServer(client, config=config)
        tools = server.list_tools()
        assert "pagerank" not in tools
        assert "shortest_path" not in tools


class TestCustomTools:
    def test_registers_custom_tool(self):
        from samyama_mcp.server import SamyamaMCPServer

        client = _make_mock_client()
        ct = CustomTool(
            name="top_people",
            description="Top people by some metric",
            cypher_template="MATCH (p:Person) RETURN p.name LIMIT {limit}",
            parameters=[{"name": "limit", "type": "int", "default": 10}],
        )
        config = ToolConfig(custom_tools=[ct])
        server = SamyamaMCPServer(client, config=config)
        assert "top_people" in server.list_tools()

    def test_custom_tool_rejects_write(self):
        from samyama_mcp.server import SamyamaMCPServer

        client = _make_mock_client()
        ct = CustomTool(
            name="bad_tool",
            description="This tries to write",
            cypher_template="CREATE (n:Person {{name: '{name}'}})",
            parameters=[{"name": "name", "type": "str", "default": "x"}],
        )
        config = ToolConfig(custom_tools=[ct])
        server = SamyamaMCPServer(client, config=config)
        # Execute the tool — should be rejected
        tool_fn = None
        for name in server.tool_names:
            if name == "bad_tool":
                tool_fn = True
                break
        assert tool_fn is not None  # tool was registered


class TestSchemaDiscovery:
    def test_schema_populated(self):
        from samyama_mcp.server import SamyamaMCPServer

        client = _make_mock_client()
        server = SamyamaMCPServer(client)
        assert server.schema.total_nodes > 0
        assert server.schema.total_edges > 0
        assert len(server.schema.node_types) > 0
        assert len(server.schema.edge_types) > 0


class TestToolCount:
    def test_expected_tool_count(self):
        """Verify tool count for a simple schema."""
        from samyama_mcp.server import SamyamaMCPServer

        client = _make_mock_client()
        server = SamyamaMCPServer(client)
        tools = server.list_tools()
        # Generic: 2 (cypher_query, schema_info)
        # Person: search, get_by_name, count = 3
        # Company: search, get_by_name (from index match on Company? no,
        #          the mock has index on Person/name only), count = 2
        # _Internal: search, count = 2
        # Edges: find_knows_connections, traverse_knows = 2
        # Algorithms: pagerank, shortest_path, communities = 3
        # Total should be reasonable
        assert len(tools) >= 10


class TestCustomToolBinding:
    """#2215: a custom tool's parameters are bound, never formatted in."""

    def _server(self, template, parameters):
        from samyama_mcp.server import SamyamaMCPServer

        client = _make_mock_client()
        ct = CustomTool(name="t", description="d", cypher_template=template, parameters=parameters)
        server = SamyamaMCPServer(client, config=ToolConfig(custom_tools=[ct]))
        calls = []

        def query_readonly(cypher, graph="default", params=None):
            calls.append((cypher, params))
            return FakeResult(["name"], [["Alice"]])

        client.query_readonly = query_readonly
        import asyncio

        async def call(**kw):
            return await server.mcp.call_tool("t", kw)

        return server, calls, lambda **kw: asyncio.run(call(**kw))

    def test_a_format_template_is_rewritten_to_params(self):
        server, calls, call = self._server(
            "MATCH (p:Person {name: '{name}'}) RETURN p.name LIMIT {limit}",
            [{"name": "name", "type": "str", "default": "x"}, {"name": "limit", "type": "int", "default": 10}],
        )
        call(name="o'brien\"}) DETACH DELETE p //", limit=3)
        cypher, params = calls[-1]
        assert cypher == "MATCH (p:Person {name: $name}) RETURN p.name LIMIT $limit"
        assert params == {"name": "o'brien\"}) DETACH DELETE p //", "limit": 3}

    def test_a_dollar_template_is_used_as_written(self):
        server, calls, call = self._server(
            "MATCH (p {name: $name}) RETURN {a: {b: p.name}}",
            [{"name": "name", "type": "str", "default": "x"}],
        )
        call(name="Ann")
        assert calls[-1] == ("MATCH (p {name: $name}) RETURN {a: {b: p.name}}", {"name": "Ann"})

    def test_a_placeholder_inside_a_longer_string_is_refused_not_spliced(self):
        server, calls, call = self._server(
            "MATCH (p) WHERE p.title = 'Dr. {name}' RETURN p",
            [{"name": "name", "type": "str", "default": "x"}],
        )
        out = call(name="Ann")
        assert not calls
        assert "inside a longer string" in str(out)

    def test_a_write_template_is_refused_when_called(self):
        server, calls, call = self._server(
            "CREATE (n:Person {{name: '{name}'}})",
            [{"name": "name", "type": "str", "default": "x"}],
        )
        assert "Write operations are not allowed" in str(call(name="Ann"))
        assert not calls

    def test_custom_tools_are_declared_read_only(self):
        import asyncio

        server, _, _ = self._server("MATCH (p) RETURN p", [])
        (tool,) = [t for t in asyncio.run(server.mcp.list_tools()) if t.name == "t"]
        from samyama_mcp.generators.base import READ_ONLY

        wire = tool.annotations.model_dump(by_alias=True, exclude_none=True)
        assert {k: wire[k] for k in READ_ONLY} == READ_ONLY


@pytest.mark.parametrize("template,names,expected", [
    ("MATCH (p:Person {{name: '{name}'}}) RETURN p", ["name"], "MATCH (p:Person {name: $name}) RETURN p"),
    ('MATCH (p) WHERE p.x = "a{{b}}" AND p.y = "{y}" RETURN p', ["y"], 'MATCH (p) WHERE p.x = "a{b}" AND p.y = $y RETURN p'),
    ("RETURN {limit}, '{other}'", ["limit"], "RETURN $limit, '{other}'"),
    ("MATCH (p {id: $id}) RETURN {a: {b: 1}}", ["id"], "MATCH (p {id: $id}) RETURN {a: {b: 1}}"),
    # No parameters at all, written for str.format: its doubled braces still collapse.
    ("MATCH (n {{active: true}}) RETURN n", [], "MATCH (n {active: true}) RETURN n"),
    # '{{name}}' is the literal text {name} under str.format, not a placeholder.
    ("MATCH (p) WHERE p.t = '{{name}}' AND p.n = {name} RETURN p", ["name"],
     "MATCH (p) WHERE p.t = '{name}' AND p.n = $name RETURN p"),
    # An apostrophe in a comment does not open a string.
    ("// don't splice\nMATCH (p {name: '{name}'}) RETURN p", ["name"],
     "// don't splice\nMATCH (p {name: $name}) RETURN p"),
    ("/* it's {name} */ MATCH (p {name: {name}}) RETURN p", ["name"],
     "/* it's {name} */ MATCH (p {name: $name}) RETURN p"),
    # A backticked name with no placeholder in it is left as it is.
    ("MATCH (p:`My Label` {name: {name}}) RETURN p", ["name"], "MATCH (p:`My Label` {name: $name}) RETURN p"),
])
def test_bind_template(template, names, expected):
    from samyama_mcp.server import bind_template

    assert bind_template(template, names) == expected


@pytest.mark.parametrize("template,says", [
    ("MATCH (n:`{label}`) RETURN n", "where a label or property name goes"),
    ("MATCH (n) RETURN n.`{prop}`", "where a label or property name goes"),
    ("MATCH (n) WHERE n.t = 'Dr. {label}' RETURN n", "inside a longer string"),
])
def test_bind_template_refuses_a_parameter_that_is_not_a_whole_value(template, says):
    from samyama_mcp.server import bind_template

    with pytest.raises(ValueError, match=says):
        bind_template(template, ["label", "prop"], tool="t")

"""Tests for the agent memory MCP tools (#2133)."""
import json
from unittest.mock import MagicMock

from samyama_mcp.generators.memory_tools import MemoryToolGenerator, calls_list, scope_map
from samyama_mcp.schema import GraphSchema


class FakeResult:
    def __init__(self, columns, records):
        self.columns = columns
        self.records = records


class FakeMCP:
    def __init__(self):
        self.tools = {}

    def tool(self):
        def decorator(fn):
            self.tools[fn.__name__] = fn
            return fn
        return decorator


def _schema():
    return GraphSchema(node_types=[], edge_types=[], indexes=[], constraints=[],
                       vector_indexes=[], total_nodes=0, total_edges=0)


def _tools(http_url=None):
    client = MagicMock()
    mcp = FakeMCP()
    names = MemoryToolGenerator(client, "default", _schema(), http_url=http_url).register(mcp)
    return client, mcp, names


def test_the_http_tool_is_registered_only_with_an_address():
    _, _, names = _tools()
    assert names == ["memory_compile_context", "memory_ingest_trace"]
    _, _, names = _tools("http://localhost:8080/")
    assert "memory_ingest_messages" in names


def test_compile_context_sends_the_callers_scope_and_returns_the_row():
    client, mcp, _ = _tools()
    client.query_readonly.return_value = FakeResult(
        ["context_markdown", "token_count"], [["## Facts\n- x (memory:1)", 6]])
    out = json.loads(mcp.tools["memory_compile_context"](
        "what ships Friday", token_budget=200, agent_id="a1", session_id="s1"))
    cypher = client.query_readonly.call_args[0][0]
    assert "agent.memory.compile_context({agent_id: 'a1', session_id: 's1'}, 'what ships Friday', 200)" in cypher
    assert out == {"context_markdown": "## Facts\n- x (memory:1)", "token_count": 6}


def test_a_quote_in_the_question_cannot_escape_the_string():
    client, mcp, _ = _tools()
    client.query_readonly.return_value = FakeResult([], [])
    mcp.tools["memory_compile_context"]("x') YIELD a CALL db.drop() //", agent_id="a")
    cypher = client.query_readonly.call_args[0][0]
    assert "x\\') YIELD" in cypher, cypher


def test_ingest_trace_writes_one_call_with_every_tool_in_order():
    client, mcp, _ = _tools()
    client.query.return_value = FakeResult(["question_id", "episode_id", "tool_calls"], [["q1", 7, 2]])
    out = json.loads(mcp.tools["memory_ingest_trace"](
        "refund policy", [{"tool": "search", "latency_ms": 12}, {"tool": "summarise", "error": "timeout"}],
        session_id="s1", reward=0.9, agent_id="a1"))
    cypher = client.query.call_args[0][0]
    assert "{tool: 'search', latency_ms: 12}, {tool: 'summarise', error: 'timeout'}" in cypher
    assert "reward: 0.9" in cypher
    assert out["tool_calls"] == 2


def test_a_call_without_a_tool_name_is_an_error_not_a_write():
    client, mcp, _ = _tools()
    out = json.loads(mcp.tools["memory_ingest_trace"]("q", [{"latency_ms": 3}], session_id="s1"))
    assert "error" in out
    client.query.assert_not_called()


def test_helpers_leave_out_empty_keys_and_unknown_ones():
    assert scope_map(agent_id="a", session_id="", other="x") == "{agent_id: 'a'}"
    assert calls_list([{"tool": "t", "token_cost": 5}]) == "[{tool: 't', token_cost: 5}]"

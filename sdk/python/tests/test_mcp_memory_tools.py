"""The agent memory MCP tools (#2133, Smriti Phase 5)."""
import json
from unittest.mock import MagicMock

import pytest

from samyama_mcp.config import ToolConfig
from samyama_mcp.generators.base import READ_ONLY
from samyama_mcp.generators.memory_tools import (
    WRITES,
    MemoryToolGenerator,
    scope_of,
    trace_calls,
)
from samyama_mcp.schema import GraphSchema


class FakeResult:
    def __init__(self, columns, records):
        self.columns = columns
        self.records = records


class FakeMCP:
    """Records each tool and the annotations it was registered with."""

    def __init__(self):
        self.tools = {}
        self.annotations = {}

    def tool(self, annotations=None):
        def decorator(fn):
            self.tools[fn.__name__] = fn
            self.annotations[fn.__name__] = annotations
            return fn
        return decorator


def _schema():
    return GraphSchema(node_types=[], edge_types=[], indexes=[], constraints=[],
                       vector_indexes=[], total_nodes=0, total_edges=0)


def _tools(writes=False, http_url=None):
    client = MagicMock()
    mcp = FakeMCP()
    names = MemoryToolGenerator(client, "default", _schema(), writes=writes,
                                http_url=http_url).register(mcp)
    return client, mcp, names


def test_only_the_read_tool_is_there_unless_writes_are_asked_for():
    # Every generated tool is read-only by default (#2215); the memory tools
    # that write must not quietly change that.
    _, mcp, names = _tools()
    assert names == ["memory_compile_context"]
    assert mcp.annotations["memory_compile_context"] == READ_ONLY


def test_the_write_tools_are_annotated_as_writing():
    _, mcp, names = _tools(writes=True, http_url="http://localhost:8080/")
    assert names == ["memory_compile_context", "memory_ingest_trace", "memory_ingest_messages"]
    assert mcp.annotations["memory_ingest_trace"] == WRITES
    assert mcp.annotations["memory_ingest_messages"] == WRITES
    assert WRITES["readOnlyHint"] is False


def test_the_messages_tool_needs_the_server_address():
    _, _, names = _tools(writes=True)
    assert names == ["memory_compile_context", "memory_ingest_trace"]


def test_the_config_defaults_keep_writes_off():
    cfg = ToolConfig.default()
    assert cfg.include_memory_tools is True
    assert cfg.include_memory_write_tools is False
    assert cfg.memory_http_url is None


def test_compile_context_sends_its_values_as_parameters_and_reads_only():
    client, mcp, _ = _tools()
    client.query_readonly.return_value = FakeResult(
        ["context_markdown", "token_count"], [["## Facts\n- x", 3]])
    # A quote and a brace in the question must reach the engine as data.
    out = json.loads(mcp.tools["memory_compile_context"](
        "it's {x}", token_budget=0, agent_id="a", namespace="team"))
    assert out == {"context_markdown": "## Facts\n- x", "token_count": 3}
    cypher, graph = client.query_readonly.call_args.args
    params = client.query_readonly.call_args.kwargs["params"]
    assert "it's" not in cypher and "$scope" in cypher and "$question" in cypher
    assert params == {"scope": {"agent_id": "a", "namespace": "team"},
                      "question": "it's {x}", "budget": 1}
    client.query.assert_not_called()


def test_ingest_trace_sends_the_trace_as_a_parameter():
    client, mcp, _ = _tools(writes=True)
    client.query.return_value = FakeResult(["question_id", "episode_id", "tool_calls"], [[1, 2, 2]])
    out = json.loads(mcp.tools["memory_ingest_trace"](
        "find O'Brien", [{"tool": "search", "latency_ms": "12"}, {"tool": "read", "error": "timeout"}],
        session_id="s1", reward=0.5, agent_id="a"))
    assert out == {"question_id": 1, "episode_id": 2, "tool_calls": 2}
    cypher = client.query.call_args.args[0]
    params = client.query.call_args.kwargs["params"]
    assert "O'Brien" not in cypher
    assert params["scope"] == {"session_id": "s1", "agent_id": "a"}
    assert params["trace"] == {
        "question": "find O'Brien",
        "calls": [{"tool": "search", "latency_ms": 12}, {"tool": "read", "error": "timeout"}],
        "reward": 0.5,
    }


def test_a_bad_call_is_the_tools_answer_not_a_crash():
    client, mcp, _ = _tools(writes=True)
    out = json.loads(mcp.tools["memory_ingest_trace"]("q", [{"latency_ms": 1}], session_id="s"))
    assert "tool" in out["error"]
    client.query.assert_not_called()


def test_ingest_messages_posts_to_the_gateway(monkeypatch):
    sent = {}

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return b'{"episode_id": 7, "extracted_entities": 1}'

    def urlopen(request, timeout):
        sent["url"] = request.full_url
        sent["body"] = json.loads(request.data)
        return Response()

    monkeypatch.setattr("urllib.request.urlopen", urlopen)
    _, mcp, _ = _tools(writes=True, http_url="http://localhost:8080/")
    out = json.loads(mcp.tools["memory_ingest_messages"](
        [{"role": "user", "content": "hi"}], session_id="s1", agent_id="a", visibility="private"))
    assert out["episode_id"] == 7
    assert sent["url"] == "http://localhost:8080/api/memory/messages"
    assert sent["body"] == {"graph": "default", "scope": {"session_id": "s1", "agent_id": "a"},
                            "messages": [{"role": "user", "content": "hi"}], "visibility": "private"}


@pytest.mark.parametrize("keys,expected", [
    ({"agent_id": "a", "user_id": ""}, {"agent_id": "a"}),
    ({"team": "x", "namespace": "n"}, {"namespace": "n"}),
])
def test_scope_keeps_only_set_known_keys(keys, expected):
    assert scope_of(**keys) == expected


def test_trace_calls_needs_a_tool_name():
    with pytest.raises(ValueError):
        trace_calls([{"latency_ms": 3}])

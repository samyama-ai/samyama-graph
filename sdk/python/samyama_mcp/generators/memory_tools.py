"""Agent memory tools (#2133, Samyama Smriti Phase 5): the external agent
memory gateway, as MCP tools.

- ``memory_compile_context``: what the caller should know before it answers,
  within a token budget, through its own scope (``agent.memory.compile_context``).
  It only reads, so it is registered with the other tools by default.

Two more tools write, and #2215 keeps every generated tool read-only, so they
are registered only when the config asks for them
(``include_memory_write_tools: true``) and are annotated as writing:

- ``memory_ingest_trace``: record a tool trajectory the caller ran, so it is
  telemetry and an episode consolidation can learn from
  (``agent.memory.ingest_trace``).
- ``memory_ingest_messages``: hand over raw conversation turns for the server
  to extract memory from (``POST /api/memory/messages``). Extraction calls the
  server's model and cannot run inside a Cypher statement, so this tool also
  needs the server's HTTP address (``memory_http_url``).

Every tool takes the caller's scope keys, and every value reaches the engine
as a query parameter, never spliced into the Cypher text. A caller that names
itself sees its own memory and what is shared with it, never another agent's
private memory.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request

from samyama_mcp.generators.base import READ_ONLY, ToolGenerator, to_dicts

#: The scope keys the procedures take.
SCOPE_KEYS = ("agent_id", "session_id", "user_id", "namespace")

#: A tool that adds memory: it changes the graph, and a repeat adds it again.
WRITES = {
    "readOnlyHint": False,
    "destructiveHint": False,
    "idempotentHint": False,
    "openWorldHint": False,
}


def scope_of(**keys) -> dict:
    """The scope map for the given keys, leaving out empty ones."""
    return {k: v for k, v in keys.items() if k in SCOPE_KEYS and v}


def trace_calls(calls: list[dict]) -> list[dict]:
    """A trace's tool calls as the procedure takes them: each needs a ``tool``."""
    out = []
    for c in calls:
        tool = c.get("tool")
        if not tool:
            raise ValueError("every call needs a `tool` name")
        call = {"tool": str(tool)}
        for key in ("latency_ms", "token_cost"):
            if c.get(key) is not None:
                call[key] = int(c[key])
        if c.get("error"):
            call["error"] = str(c["error"])
        out.append(call)
    return out


class MemoryToolGenerator(ToolGenerator):
    """Registers the memory gateway tools; see the module docstring."""

    def __init__(self, client, graph, schema, writes: bool = False,
                 http_url: str | None = None):
        super().__init__(client, graph, schema)
        self.writes = writes
        self.http_url = http_url.rstrip("/") if http_url else None

    def register(self, mcp) -> list[str]:
        names = []
        fn = self._make_compile_context()
        mcp.tool(annotations=READ_ONLY)(fn)
        names.append(fn.__name__)
        if self.writes:
            writers = [self._make_ingest_trace()]
            if self.http_url:
                writers.append(self._make_ingest_messages())
            for fn in writers:
                mcp.tool(annotations=WRITES)(fn)
                names.append(fn.__name__)
        return names

    def _make_compile_context(self):
        client, graph = self.client, self.graph

        def memory_compile_context(
            question: str,
            token_budget: int = 1000,
            agent_id: str = "",
            session_id: str = "",
            user_id: str = "",
            namespace: str = "",
        ) -> str:
            """What you should know before answering `question`: matching facts,
            learned procedures and your own recent conversation, as Markdown that
            fits `token_budget` (estimated at four characters a token). Every
            line cites the memory node it came from. Name yourself with at least
            one of agent_id, session_id, user_id or namespace.

            Returns JSON {context_markdown, facts_used, procedural_rules_used,
            episodes_used, provenance_envelope, token_count}.
            """
            try:
                params = {
                    "scope": scope_of(agent_id=agent_id, session_id=session_id,
                                      user_id=user_id, namespace=namespace),
                    "question": question,
                    "budget": max(1, int(token_budget)),
                }
                cypher = (
                    "CALL agent.memory.compile_context($scope, $question, $budget) "
                    "YIELD context_markdown, facts_used, procedural_rules_used, "
                    "episodes_used, provenance_envelope, token_count "
                    "RETURN context_markdown, facts_used, procedural_rules_used, "
                    "episodes_used, provenance_envelope, token_count"
                )
                rows = to_dicts(client.query_readonly(cypher, graph, params=params))
                return self._json(rows[0] if rows else {})
            except Exception as exc:
                return self._json({"error": str(exc)})

        return memory_compile_context

    def _make_ingest_trace(self):
        client, graph = self.client, self.graph

        def memory_ingest_trace(
            question: str,
            calls: list[dict],
            session_id: str,
            reward: float | None = None,
            outcome: str = "",
            agent_id: str = "",
            user_id: str = "",
            namespace: str = "",
        ) -> str:
            """Record a tool trajectory you ran: the question, each call in order
            as {tool, latency_ms, token_cost, error}, and how well it went
            (reward 0 to 1). It becomes telemetry and an episode in your session,
            which consolidation distils into procedures once it repeats.

            Returns JSON {question_id, episode_id, tool_calls}.
            """
            try:
                trace = {"question": question, "calls": trace_calls(calls)}
                if reward is not None:
                    trace["reward"] = float(reward)
                if outcome:
                    trace["outcome"] = outcome
                params = {
                    "scope": scope_of(agent_id=agent_id, session_id=session_id,
                                      user_id=user_id, namespace=namespace),
                    "trace": trace,
                }
                cypher = (
                    "CALL agent.memory.ingest_trace($scope, $trace) "
                    "YIELD question_id, episode_id, tool_calls "
                    "RETURN question_id, episode_id, tool_calls"
                )
                rows = to_dicts(client.query(cypher, graph, params=params))
                return self._json(rows[0] if rows else {})
            except Exception as exc:
                return self._json({"error": str(exc)})

        return memory_ingest_trace

    def _make_ingest_messages(self):
        url, graph = f"{self.http_url}/api/memory/messages", self.graph

        def memory_ingest_messages(
            messages: list[dict],
            session_id: str,
            agent_id: str = "",
            user_id: str = "",
            namespace: str = "",
            visibility: str = "",
        ) -> str:
            """Hand over raw conversation turns, [{role, content, timestamp}], for
            the server to extract entities and facts from and remember in your
            scope. visibility is private, session, user or shared; by default
            memory naming an agent is private to it.

            Returns JSON {episode_id, extracted_entities, upserted_facts,
            superseded_facts}, or {error}.
            """
            body = {
                "graph": graph,
                "scope": scope_of(agent_id=agent_id, session_id=session_id,
                                  user_id=user_id, namespace=namespace),
                "messages": messages,
            }
            if visibility:
                body["visibility"] = visibility
            request = urllib.request.Request(
                url, data=json.dumps(body).encode(),
                headers={"Content-Type": "application/json"}, method="POST")
            try:
                with urllib.request.urlopen(request, timeout=120) as response:
                    return response.read().decode()
            except urllib.error.HTTPError as exc:
                return exc.read().decode() or self._json({"error": str(exc)})
            except Exception as exc:
                return self._json({"error": str(exc)})

        return memory_ingest_messages

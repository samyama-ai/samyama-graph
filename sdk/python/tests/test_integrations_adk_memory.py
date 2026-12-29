"""SamyamaMemoryService, Google ADK memory on Smriti, against the real engine
(#2134).

Needs the compiled extension and google-adk, so it runs in nightly.yml's
python-extension job. Each test gets its own embedded engine; nothing here
calls a model or a service -- the Runner test drives ADK with a scripted
model that needs no key and no network.
"""

import asyncio
from datetime import datetime
from typing import AsyncGenerator

import pytest

from google.adk.agents import LlmAgent
from google.adk.events.event import Event
from google.adk.events.event_actions import EventActions
from google.adk.memory.base_memory_service import BaseMemoryService
from google.adk.memory.memory_entry import MemoryEntry
from google.adk.models.base_llm import BaseLlm
from google.adk.models.llm_request import LlmRequest
from google.adk.models.llm_response import LlmResponse
from google.adk.runners import Runner
from google.adk.sessions import InMemorySessionService
from google.adk.sessions.session import Session
from google.adk.tools import load_memory
from google.genai import types

from samyama import SamyamaClient
from samyama_integrations._cypher import literal
from samyama_integrations.adk_memory import (
    DEFAULT_TOP_K,
    EPISODE_LABEL,
    NO_SESSION,
    SamyamaMemoryService,
)

APP = "helpdesk"
T0 = 1_767_000_000.0  # a fixed event time, seconds


def run(coro):
    return asyncio.run(coro)


def _service(client=None, **kwargs):
    return SamyamaMemoryService(client or SamyamaClient.embedded(), **kwargs)


def _event(text=None, author="user", n=0, parts=None, **kwargs):
    if parts is None:
        parts = [types.Part(text=text)] if text is not None else []
    role = "user" if author == "user" else "model"
    kwargs.setdefault("invocation_id", f"inv-{n}")
    return Event(
        author=author,
        content=types.Content(role=role, parts=parts) if parts else None,
        timestamp=T0 + n,
        **kwargs,
    )


def _session(events, user="u1", sid="s1", app=APP):
    return Session(id=sid, app_name=app, user_id=user, events=list(events))


def _search(svc, query, user="u1", app=APP):
    return run(svc.search_memory(app_name=app, user_id=user, query=query)).memories


def _texts(memories):
    return [" ".join(p.text for p in m.content.parts if p.text) for m in memories]


def _count(svc, where="true"):
    r = svc.client.query(
        f"MATCH (e:{EPISODE_LABEL}) WHERE {where} RETURN count(e) AS c", svc.graph
    )
    return r.records[0][0]


def test_is_an_adk_memory_service_and_checks_its_arguments():
    svc = _service()
    assert isinstance(svc, BaseMemoryService)
    assert svc.top_k == DEFAULT_TOP_K
    assert _search(svc, "anything") == []
    with pytest.raises(ValueError):
        SamyamaMemoryService(None)
    for bad in (0, -1, 1001, 2.0, True):
        with pytest.raises(ValueError):
            _service(top_k=bad)
    with pytest.raises(ValueError):
        _search(svc, "x", user="")
    with pytest.raises(ValueError):
        _search(svc, "x", app="  ")


def test_a_session_is_found_with_its_exact_content_author_and_time():
    svc = _service()
    content = types.Content(
        role="model",
        parts=[
            types.Part(text="Your refund for order 1234"),
            types.Part(text="was sent on Monday."),
        ],
    )
    reply = Event(author="helper", content=content, timestamp=T0 + 7, invocation_id="i1")
    question = _event("where is my refund", n=1)
    run(svc.add_session_to_memory(_session([question, reply])))

    found = _search(svc, "refund Monday")
    assert [m.id for m in found] == [reply.id, question.id]  # 2 of 2 words, then 1
    best = found[0]
    assert best.content == content
    assert best.author == "helper"
    assert best.timestamp == datetime.fromtimestamp(T0 + 7).isoformat()
    assert best.custom_metadata == {"session_id": "s1", "event_id": reply.id}


def test_what_is_stored_is_readable_with_plain_cypher():
    svc = _service()
    e = _event("dark mode please", n=3)
    run(svc.add_session_to_memory(_session([e])))
    r = svc.client.query(
        f"MATCH (e:{EPISODE_LABEL}) RETURN e.session_id, e.content, e.user_id, "
        "e.namespace, e.visibility, e.observed_at, e.adk_event_id, e.adk_author, "
        "e.adk_content",
        svc.graph,
    )
    [row] = r.records
    assert row[:7] == ["s1", "dark mode please", "u1", APP, "user", int((T0 + 3) * 1000), e.id]
    assert row[7] == "user"
    assert types.Content.model_validate_json(row[8]) == e.content


def test_re_adding_a_session_never_duplicates_and_adds_only_new_events():
    svc = _service()
    events = [_event("first message about cats", n=0), _event("second about cats", n=1)]
    s = _session(events)
    run(svc.add_session_to_memory(s))
    run(svc.add_session_to_memory(s))
    assert _count(svc) == 2
    s.events.append(_event("third about cats", n=2))
    run(svc.add_session_to_memory(s))
    run(svc.add_session_to_memory(s))
    assert _count(svc) == 3
    assert len(_search(svc, "cats")) == 3


def test_an_event_that_changed_is_updated_in_place():
    svc = _service()
    e = _event("old wording", n=0)
    run(svc.add_session_to_memory(_session([e])))
    changed = e.model_copy(
        update={"content": types.Content(role="user", parts=[types.Part(text="new phrasing")])}
    )
    run(svc.add_session_to_memory(_session([changed])))
    assert _count(svc) == 1
    assert _search(svc, "old wording") == []
    [m] = _search(svc, "new phrasing")
    assert m.id == e.id and _texts([m]) == ["new phrasing"]


def test_users_never_see_each_others_memories():
    svc = _service()
    run(svc.add_session_to_memory(_session([_event("my secret is blue", n=0)], user="alice")))
    # The same session id under another user, as ADK allows.
    run(svc.add_session_to_memory(_session([_event("my secret is green", n=1)], user="bob")))
    assert _texts(_search(svc, "secret", user="alice")) == ["my secret is blue"]
    assert _texts(_search(svc, "secret", user="bob")) == ["my secret is green"]
    assert _search(svc, "secret", user="carol") == []
    assert _count(svc) == 2  # bob's add did not overwrite alice's event


def test_apps_never_see_each_others_memories():
    svc = _service()
    run(svc.add_session_to_memory(_session([_event("billing address changed", n=0)], app="billing")))
    run(svc.add_session_to_memory(_session([_event("shipping address changed", n=1)], app="shipping")))
    assert _texts(_search(svc, "address", app="billing")) == ["billing address changed"]
    assert _texts(_search(svc, "address", app="shipping")) == ["shipping address changed"]


def test_other_episodes_of_the_same_user_are_not_returned():
    svc = _service()
    # Written by something else through remember, visible to the user.
    episode = {"content": "address on file", "user_id": "u1", "namespace": APP, "visibility": "user"}
    svc.client.query(
        f"CALL agent.memory.remember('other', {literal(episode)}, [], [], null) "
        "YIELD episode_id RETURN episode_id",
        svc.graph,
    )
    run(svc.add_session_to_memory(_session([_event("new address", n=0)])))
    assert _texts(_search(svc, "address")) == ["new address"]


def test_quotes_and_backslashes_in_text_ids_and_scope_are_safe():
    svc = _service()
    nasty = "it's \"quoted\" `x` \\ ' OR 1=1 //\nnext line"
    e = _event(nasty, author="O'Brien", n=0, id="ev'1\"`")
    s = _session([e], user="u'1\\", sid="s'\"1", app="app`'")
    run(svc.add_session_to_memory(s))
    run(svc.add_session_to_memory(s))
    [m] = _search(svc, "quoted OR", user="u'1\\", app="app`'")
    assert m.id == "ev'1\"`" and m.author == "O'Brien"
    assert m.content.parts[0].text == nasty
    assert m.custom_metadata["session_id"] == "s'\"1"
    assert _search(svc, "quoted", user="u'1", app="app`'") == []
    assert _count(svc) == 1


def test_events_without_text_are_skipped_and_thoughts_left_out():
    svc = _service()
    call = _event(
        author="helper",
        n=0,
        parts=[types.Part(function_call=types.FunctionCall(name="lookup", args={"q": "order"}))],
    )
    empty = _event(n=1)  # no content at all
    blank = _event("   ", n=2)
    mixed = _event(
        author="helper",
        n=3,
        parts=[
            types.Part(text="private reasoning about order", thought=True),
            types.Part(function_call=types.FunctionCall(name="lookup", args={})),
            types.Part(text="Your order shipped."),
        ],
    )
    thought_only = _event(author="helper", n=4, parts=[types.Part(text="order", thought=True)])
    run(svc.add_session_to_memory(_session([call, empty, blank, mixed, thought_only])))
    assert _count(svc) == 1
    [m] = _search(svc, "order")
    assert m.id == mixed.id
    assert all(not p.thought for p in m.content.parts)
    assert len(m.content.parts) == 2  # the function call stays with the text
    assert _search(svc, "private reasoning") == []


def test_top_k_is_respected_best_first():
    svc = _service(top_k=3)
    events = [_event(f"note {i} about tea", n=i) for i in range(6)]
    events.append(_event("note about green tea leaves", n=9))
    run(svc.add_session_to_memory(_session(events)))
    found = _search(svc, "green tea leaves")
    assert len(found) == 3
    assert found[0].id == events[-1].id  # 3 of 3 words
    assert [m.id for m in found[1:]] == [events[0].id, events[1].id]  # ties: oldest first
    assert len(_search(_service(svc.client, top_k=50), "tea")) == 7


def test_no_match_and_wordless_queries_return_nothing():
    svc = _service()
    run(svc.add_session_to_memory(_session([_event("hello world", n=0)])))
    assert _search(svc, "goodbye") == []
    assert _search(svc, "") == []
    assert _search(svc, "  ?!  ") == []


def test_every_session_of_a_user_is_searchable():
    svc = _service()
    for i in range(3):
        run(svc.add_session_to_memory(_session([_event(f"trip {i} to Goa", n=i)], sid=f"s{i}")))
    found = _search(svc, "goa")
    assert sorted(m.custom_metadata["session_id"] for m in found) == ["s0", "s1", "s2"]


def test_rewound_events_are_deleted():
    svc = _service()
    keep = _event("keep this pizza", n=0, invocation_id="a")
    undone = _event("undo this pizza", n=1, invocation_id="b")
    s = _session([keep, undone])
    run(svc.add_session_to_memory(s))
    assert len(_search(svc, "pizza")) == 2
    s.events.append(
        Event(author="user", invocation_id="c", actions=EventActions(rewind_before_invocation_id="b"))
    )
    run(svc.add_session_to_memory(s))
    assert _texts(_search(svc, "pizza")) == ["keep this pizza"]


def test_add_events_to_memory_takes_deltas():
    svc = _service()
    a, b = _event("delta one kiwi", n=0), _event("delta two kiwi", n=1)
    run(svc.add_events_to_memory(app_name=APP, user_id="u1", events=[a], session_id="s9"))
    run(svc.add_events_to_memory(app_name=APP, user_id="u1", events=[a, b], session_id="s9"))
    loose = _event("no session kiwi", n=2)
    run(svc.add_events_to_memory(app_name=APP, user_id="u1", events=[loose]))
    run(svc.add_events_to_memory(app_name=APP, user_id="u1", events=[loose]))
    assert _count(svc) == 3
    meta = {m.id: m.custom_metadata["session_id"] for m in _search(svc, "kiwi")}
    assert meta == {a.id: "s9", b.id: "s9", loose.id: None}
    assert _count(svc, f"e.session_id = '{NO_SESSION}'") == 1


def test_add_memory_writes_entries_directly():
    svc = _service()
    entry = MemoryEntry(
        id="m1",
        content=types.Content(role="user", parts=[types.Part(text="allergic to peanuts")]),
        author="user",
        timestamp="2026-01-02T03:04:05",
        custom_metadata={"source": "intake form"},
    )
    no_id = MemoryEntry(content=types.Content(parts=[types.Part(text="likes peanuts butter")]))
    for _ in range(2):
        run(svc.add_memory(app_name=APP, user_id="u1", memories=[entry, no_id]))
    assert _count(svc) == 2
    found = _search(svc, "allergic peanuts")
    assert found[0] == entry
    assert found[1].id and found[1].content == no_id.content
    assert _search(svc, "peanuts", user="u2") == []


def test_delete_memory_forgets_and_re_adding_does_not_bring_it_back():
    svc = _service()
    gone, kept = _event("forget my phone number", n=0), _event("phone is fine", n=1)
    s = _session([gone, kept])
    run(svc.add_session_to_memory(s))
    run(svc.add_session_to_memory(_session([_event("phone of bob", n=2)], user="bob")))
    run(svc.delete_memory(app_name=APP, user_id="bob", memory_id=gone.id))  # not bob's
    assert len(_search(svc, "phone")) == 2
    run(svc.delete_memory(app_name=APP, user_id="u1", memory_id=gone.id))
    run(svc.delete_memory(app_name=APP, user_id="u1", memory_id=None))
    assert [m.id for m in _search(svc, "phone")] == [kept.id]
    run(svc.add_session_to_memory(s))
    assert [m.id for m in _search(svc, "phone")] == [kept.id]
    r = svc.client.query(
        f"MATCH (e:{EPISODE_LABEL}) WHERE e.adk_event_id = {literal(gone.id)} "
        "RETURN e.content, e.adk_content, e.adk_forgotten",
        svc.graph,
    )
    assert r.records == [["", None, True]]
    assert len(_search(svc, "phone", user="bob")) == 1


def test_a_session_built_by_adk_session_service_round_trips():
    async def main():
        sessions = InMemorySessionService()
        svc = _service()
        s = await sessions.create_session(app_name=APP, user_id="u1")
        await sessions.append_event(s, _event("I moved to Pune last week", n=0))
        await sessions.append_event(s, _event("Noted, Pune it is.", author="helper", n=1))
        s = await sessions.get_session(app_name=APP, user_id="u1", session_id=s.id)
        await svc.add_session_to_memory(s)
        await svc.add_session_to_memory(s)
        found = (await svc.search_memory(app_name=APP, user_id="u1", query="Pune")).memories
        return s, found

    s, found = run(main())
    assert [m.id for m in found] == [e.id for e in s.events]
    assert [m.content for m in found] == [e.content for e in s.events]


class _ScriptedModel(BaseLlm):
    """Calls load_memory once, then answers with what it got back."""

    @classmethod
    def supported_models(cls):
        return []

    async def generate_content_async(
        self, llm_request: LlmRequest, stream: bool = False
    ) -> AsyncGenerator[LlmResponse, None]:
        responses = [
            p.function_response
            for c in llm_request.contents
            for p in (c.parts or [])
            if p.function_response
        ]
        if not responses:
            call = types.FunctionCall(name="load_memory", args={"query": "favourite colour"})
            yield LlmResponse(content=types.Content(role="model", parts=[types.Part(function_call=call)]))
            return
        # The tool's return value, as ADK hands it back: the pydantic
        # LoadMemoryResponse under "result", or its dump.
        result = responses[-1].response
        result = result.get("result", result)
        if not isinstance(result, dict):
            result = result.model_dump()
        texts = [
            p["text"] for m in result["memories"] for p in m["content"]["parts"] if p.get("text")
        ]
        yield LlmResponse(
            content=types.Content(role="model", parts=[types.Part(text="I recall: " + " | ".join(texts))])
        )


def test_an_agent_recalls_through_load_memory_in_a_runner():
    async def main():
        svc = _service()
        sessions = InMemorySessionService()
        # An earlier conversation, and another user's, in memory.
        await svc.add_session_to_memory(_session([_event("My favourite colour is teal", n=0)], sid="old"))
        await svc.add_session_to_memory(
            _session([_event("My favourite colour is red", n=1)], user="u2", sid="other")
        )
        agent = LlmAgent(name="helper", model=_ScriptedModel(model="scripted"), tools=[load_memory])
        runner = Runner(agent=agent, app_name=APP, session_service=sessions, memory_service=svc)
        s = await sessions.create_session(app_name=APP, user_id="u1")
        message = types.Content(role="user", parts=[types.Part(text="What colour do I like?")])
        events = [
            e async for e in runner.run_async(user_id="u1", session_id=s.id, new_message=message)
        ]
        # The new conversation goes to memory too.
        s = await sessions.get_session(app_name=APP, user_id="u1", session_id=s.id)
        await svc.add_session_to_memory(s)
        later = (await svc.search_memory(app_name=APP, user_id="u1", query="colour")).memories
        return events, later

    events, later = run(main())
    final = [e for e in events if e.is_final_response()]
    assert final and final[-1].content.parts[0].text == "I recall: My favourite colour is teal"
    texts = _texts(later)
    assert "My favourite colour is teal" in texts and "What colour do I like?" in texts
    assert not any("red" in t for t in texts)


def test_the_event_loop_keeps_running_while_the_graph_works():
    async def main():
        svc = _service()
        ticks = 0
        done = asyncio.Event()

        async def ticker():
            nonlocal ticks
            while not done.is_set():
                ticks += 1
                await asyncio.sleep(0)

        task = asyncio.create_task(ticker())
        events = [_event(f"bulk note {i} about rivers", n=i) for i in range(40)]
        await svc.add_session_to_memory(_session(events))
        done.set()
        await task
        return ticks

    assert run(main()) > 1

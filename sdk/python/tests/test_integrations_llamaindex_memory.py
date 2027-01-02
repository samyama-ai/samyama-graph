"""SamyamaChatMemory, LlamaIndex chat memory on Smriti, against the real
engine (#2134).

Needs the compiled extension and llama-index-core, so it runs in nightly.yml's
python-extension job. Each test gets its own embedded engine; nothing here
calls a model or a service.
"""

import asyncio

import pytest

from llama_index.core.base.llms.types import ChatMessage, MessageRole
from llama_index.core.memory.types import BaseMemory

from samyama import SamyamaClient
from samyama_integrations._cypher import literal
from samyama_integrations.llamaindex_memory import (
    CONTEXT_HEADER,
    DEFAULT_SESSION,
    EPISODE_LABEL,
    SamyamaChatMemory,
)


def _words(text):
    """A tokenizer the tests can count by eye: one token per word."""
    return text.split()


def _memory(client=None, **kwargs):
    kwargs.setdefault("tokenizer_fn", _words)
    return SamyamaChatMemory(client=client or SamyamaClient.embedded(), **kwargs)


def _user(text):
    return ChatMessage(role=MessageRole.USER, content=text)


def _bot(text):
    return ChatMessage(role=MessageRole.ASSISTANT, content=text)


def _count(memory, where="true"):
    r = memory.client.query(
        f"MATCH (e:{EPISODE_LABEL}) WHERE {where} RETURN count(e) AS c", memory.graph
    )
    return r.records[0][0]


def _remember_fact(memory, session, subject, relation, obj, **keys):
    """A fact, as an extraction step would write it next to the chat."""
    episode = {"content": f"{subject} {relation} {obj}", **keys}
    rel = {"subject": subject, "relation": relation, "object": obj}
    memory.client.query(
        f"CALL agent.memory.remember({literal(session)}, {literal(episode)}, [], "
        f"[{literal(rel)}], null) YIELD episode_id RETURN episode_id",
        memory.graph,
    )


def test_is_a_llamaindex_memory():
    m = _memory()
    assert isinstance(m, BaseMemory)
    assert m.class_name() == "SamyamaChatMemory"
    assert m.session_id == DEFAULT_SESSION
    assert m.get_all() == []
    assert m.get() == []


def test_put_and_get_all_round_trip_messages_exactly():
    m = _memory()
    sent = [
        ChatMessage(role=MessageRole.SYSTEM, content="be brief"),
        _user("it's \"quoted\"\nand multi-line, with a \\ too"),
        ChatMessage(
            role=MessageRole.ASSISTANT,
            content=None,
            additional_kwargs={"tool_calls": [{"id": "c1", "args": {"q": "x'y"}}]},
        ),
        ChatMessage(
            role=MessageRole.TOOL,
            content="42",
            additional_kwargs={"tool_call_id": "c1", "name": "calc"},
        ),
        _bot("The answer is 42."),
    ]
    for message in sent:
        m.put(message)
    assert m.get_all() == sent
    assert [x.role for x in m.get_all()] == [x.role for x in sent]


def test_messages_are_smriti_episodes_that_recall_finds():
    m = _memory(session_id="s1")
    m.put(_user("I prefer dark mode in the editor"))
    m.put(ChatMessage(role=MessageRole.ASSISTANT, content=None))
    r = m.client.query(
        f"MATCH (e:{EPISODE_LABEL}) WHERE e.session_id = 's1' "
        "RETURN e.content AS c, e.chat_role AS role, e.chat_index AS i ORDER BY i",
        m.graph,
    )
    assert [tuple(row) for row in r.records] == [
        ("I prefer dark mode in the editor", "user", 0),
        ("[assistant message]", "assistant", 1),
    ]
    r = m.client.query(
        "CALL agent.memory.recall('dark mode', null, ['s1'], null, 5, 0) "
        "YIELD node, score RETURN node.chat_index AS i",
        m.graph,
    )
    assert [row[0] for row in r.records] == [0]


def test_order_is_kept_past_ten_messages():
    m = _memory()
    sent = [(_user if i % 2 == 0 else _bot)(f"message {i}") for i in range(23)]
    for message in sent:
        m.put(message)
    assert [x.content for x in m.get_all()] == [f"message {i}" for i in range(23)]


def test_agent_user_and_namespace_are_written_on_each_episode():
    m = _memory(session_id="s", agent_id="a1", user_id="u1", namespace="team")
    m.put(_user("hello"))
    r = m.client.query(
        f"MATCH (e:{EPISODE_LABEL}) RETURN e.agent_id, e.user_id, e.namespace", m.graph
    )
    assert tuple(r.records[0]) == ("a1", "u1", "team")


def test_reset_deletes_this_sessions_messages_only():
    client = SamyamaClient.embedded()
    a = _memory(client, session_id="a")
    b = _memory(client, session_id="b")
    a.put(_user("one"))
    a.put(_bot("two"))
    b.put(_user("other session"))
    # An episode in a's session that is not a message: someone else's.
    _remember_fact(a, "a", "Ada", "likes", "tea")
    a.reset()
    assert a.get_all() == []
    assert b.get_all() == [_user("other session")]
    assert _count(a, "e.session_id = 'a'") == 1
    a.put(_user("again"))
    assert a.get_all() == [_user("again")]


def test_set_replaces_the_history():
    m = _memory()
    m.put(_user("old"))
    m.set([_user("new 1"), _bot("new 2")])
    assert m.get_all() == [_user("new 1"), _bot("new 2")]
    m.set([])
    assert m.get_all() == []


def test_two_sessions_on_one_graph_are_isolated():
    client = SamyamaClient.embedded()
    a = _memory(client, session_id="user-a")
    b = _memory(client, session_id="user-b")
    a.put(_user("a1"))
    b.put(_user("b1"))
    a.put(_bot("a2"))
    assert [x.content for x in a.get_all()] == ["a1", "a2"]
    assert [x.content for x in b.get_all()] == ["b1"]
    # b's indexes count from 0 on their own.
    r = client.query(
        f"MATCH (e:{EPISODE_LABEL}) WHERE e.session_id = 'user-b' RETURN e.chat_index", "default"
    )
    assert [row[0] for row in r.records] == [0]


def test_quotes_in_session_ids_and_content_cannot_change_statements():
    client = SamyamaClient.embedded()
    victim = _memory(client, session_id="victim")
    victim.put(_user("secret"))
    evil = _memory(client, session_id="x' OR true OR e.session_id = '")
    evil.put(_user("') DETACH DELETE e //"))
    assert evil.get_all() == [_user("') DETACH DELETE e //")]
    evil.reset()
    assert victim.get_all() == [_user("secret")]
    assert evil.get_all() == []


def test_blank_session_is_refused():
    with pytest.raises(ValueError):
        _memory(session_id="  ")


def test_get_keeps_the_newest_messages_that_fit():
    m = _memory(token_limit=6)
    for text in ["u one", "a two", "u three", "a four", "u five"]:
        m.put((_user if text.startswith("u") else _bot)(text))
    # 2 words each: the newest three fit in 6, and the history starts on a
    # user message.
    assert [x.content for x in m.get()] == ["u three", "a four", "u five"]
    m2 = _memory(token_limit=5)
    m2.set(m.get_all())
    # Three would be 6; two would start on "a four", which is dropped too.
    assert [x.content for x in m2.get()] == ["u five"]


def test_get_honours_initial_token_count():
    m = _memory(token_limit=6)
    for text in ["u one", "a two", "u three", "a four", "u five"]:
        m.put((_user if text.startswith("u") else _bot)(text))
    # 4 tokens are left: "a four" would fit, but cannot start the history.
    assert [x.content for x in m.get(initial_token_count=2)] == ["u five"]
    with pytest.raises(ValueError):
        m.get(initial_token_count=7)


def test_one_message_over_the_limit_comes_back_alone():
    m = _memory(token_limit=3)
    m.put(_user("short"))
    m.put(_user("this one is far too long"))
    assert [x.content for x in m.get()] == ["this one is far too long"]


def test_get_with_input_adds_the_matching_long_term_memory():
    m = _memory(session_id="s1", token_limit=200)
    m.put(_user("hello there"))
    m.put(_bot("hi, how can I help"))
    _remember_fact(m, "s1", "Ada", "prefers", "green tea")
    got = m.get(input="what tea does Ada like?")
    assert got[0].role == MessageRole.SYSTEM
    assert got[0].content.startswith(CONTEXT_HEADER)
    assert "Ada prefers green tea" in got[0].content
    assert "(memory:" in got[0].content
    # The recent turns are the messages; the context does not repeat them.
    assert "Recent conversation" not in got[0].content
    assert "hello there" not in got[0].content
    assert got[1:] == m.get_all()
    # No input, or nothing that matches: no context message.
    assert m.get() == m.get_all()
    assert m.get(input="zzz qqq") == m.get_all()


def test_the_context_message_can_be_turned_off():
    m = _memory(session_id="s1", token_limit=200, include_context=False)
    m.put(_user("hello"))
    _remember_fact(m, "s1", "Ada", "prefers", "green tea")
    assert m.get(input="what tea does Ada like?") == [_user("hello")]


def test_context_is_read_in_the_memorys_scope():
    client = SamyamaClient.embedded()
    m = _memory(client, session_id="s1", token_limit=200)
    other = _memory(client, session_id="s2", token_limit=200)
    _remember_fact(m, "s2", "Ada", "prefers", "green tea")
    # A session-scoped fact of another session is not this memory's.
    assert m.get(input="Ada tea") == []
    assert "green tea" in other.get(input="Ada tea")[0].content
    # An agent's private fact from another session reaches the same agent.
    _remember_fact(m, "s9", "Bob", "drinks", "coffee", agent_id="helper")
    assert m.get(input="Bob coffee") == []
    agent = _memory(client, session_id="s1", agent_id="helper", token_limit=200)
    assert "Bob drinks coffee" in agent.get(input="Bob coffee")[0].content


def test_context_and_history_stay_within_the_token_limit():
    m = _memory(session_id="s1", token_limit=40, context_token_limit=20)
    for i in range(10):
        m.put((_user if i % 2 == 0 else _bot)(f"turn number {i} of the chat"))
    _remember_fact(m, "s1", "Ada", "prefers", "green tea")
    got = m.get(input="Ada tea")
    assert got[0].role == MessageRole.SYSTEM
    assert len(_words(" ".join(str(x.content) for x in got))) <= 40
    assert got[-1].content == "turn number 9 of the chat"
    # A context too big for what is left is left out, and the history kept.
    tight = _memory(m.client, session_id="s1", token_limit=7, context_token_limit=7)
    assert tight.get(input="Ada tea") == m.get_all()[-1:]


def test_a_context_the_engine_underestimated_is_compiled_again_smaller():
    def halves(text):  # two characters to a token: twice the engine's estimate
        return list(range(-(-len(text) // 2)))

    m = _memory(session_id="s1", token_limit=70, context_token_limit=70, tokenizer_fn=halves)
    for i in range(6):
        m.put(_user(f"some earlier chat line number {i}"))
    _remember_fact(m, "s1", "Ada", "prefers", "green tea")
    _remember_fact(m, "s1", "Ada", "grows", "tea roses")
    # Both facts and the newest message would be 80 tokens: the second fact
    # goes, the first stays, and the newest message is kept.
    got = m.get(input="Ada tea")
    assert got[0].role == MessageRole.SYSTEM
    assert "Ada prefers green tea" in got[0].content
    assert "tea roses" not in got[0].content
    assert got[-1].content == "some earlier chat line number 5"
    assert len(halves(" ".join(str(x.content) for x in got))) <= 70
    roomy = _memory(m.client, session_id="s1", token_limit=100, context_token_limit=100,
                    tokenizer_fn=halves)
    assert "tea roses" in roomy.get(input="Ada tea")[0].content


def test_from_defaults_takes_chat_store_key_history_and_llm():
    from llama_index.core.llms.mock import MockLLM

    client = SamyamaClient.embedded()
    m = SamyamaChatMemory.from_defaults(
        client=client, chat_store_key="key-1", chat_history=[_user("hi")],
        tokenizer_fn=_words,
    )
    assert m.session_id == "key-1"
    assert m.token_limit == 3000
    assert m.get_all() == [_user("hi")]
    llm = MockLLM()
    sized = SamyamaChatMemory.from_defaults(client=client, llm=llm)
    assert sized.token_limit == int(llm.metadata.context_window * 0.75)
    with pytest.raises(ValueError):
        SamyamaChatMemory.from_defaults()


def test_async_methods_use_the_same_store():
    m = _memory()

    async def run():
        await m.aput(_user("one"))
        await m.aput_messages([_bot("two"), _user("three")])
        return await m.aget_all(), await m.aget()

    all_, got = asyncio.run(run())
    assert [x.content for x in all_] == ["one", "two", "three"]
    assert got == all_


def test_a_simple_chat_engine_keeps_its_history_in_smriti():
    from llama_index.core.chat_engine import SimpleChatEngine
    from llama_index.core.llms.mock import MockLLM

    client = SamyamaClient.embedded()
    memory = SamyamaChatMemory.from_defaults(client=client, session_id="chat-1")
    engine = SimpleChatEngine.from_defaults(llm=MockLLM(), memory=memory)
    engine.chat("first question")
    engine.chat("second question")
    roles = [x.role for x in memory.get_all()]
    assert roles == [MessageRole.USER, MessageRole.ASSISTANT] * 2
    assert memory.get_all()[2].content == "second question"
    # A new memory on the same session reads the conversation back.
    again = SamyamaChatMemory.from_defaults(client=client, session_id="chat-1")
    assert again.get_all() == memory.get_all()
    assert engine.chat_history == memory.get_all()
    engine.reset()
    assert again.get_all() == []

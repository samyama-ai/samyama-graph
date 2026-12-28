"""SamyamaStore, LangGraph's long-term memory, against the real engine (#2134).

Needs the compiled extension and langgraph, so it runs in nightly.yml's
python-extension job. Each test gets its own embedded store.
"""

import asyncio
import time
from typing import TypedDict

import pytest

from langgraph.graph import END, START, StateGraph
from langgraph.store.base import BaseStore, Item, SearchItem

from samyama import SamyamaClient
from samyama_integrations.langgraph_store import EPISODE_LABEL, SamyamaStore


def _store(**kwargs):
    return SamyamaStore(SamyamaClient.embedded(), **kwargs)


def _count(store, where="true"):
    r = store.client.query(
        f"MATCH (e:{EPISODE_LABEL}) WHERE {where} RETURN count(e) AS c", store.graph
    )
    return r.records[0][0]


def test_put_and_get_round_trip_the_value_exactly():
    s = _store()
    value = {"text": "it's \"quoted\"\nand multi-line", "n": 3, "f": 1.5,
             "ok": True, "none": None, "nested": {"list": [1, "two", {"three": 3}]}}
    s.put(("users", "u1"), "m1", value)
    item = s.get(("users", "u1"), "m1")
    assert isinstance(item, Item)
    assert item.value == value
    assert item.key == "m1"
    assert item.namespace == ("users", "u1")
    assert item.created_at == item.updated_at
    assert s.get(("users", "u1"), "missing") is None
    assert s.get(("users", "u2"), "m1") is None


def test_items_are_smriti_episodes_that_recall_finds():
    s = _store()
    s.put(("users", "u1"), "m1", {"text": "prefers dark mode in the editor"})
    assert _count(s, "e.session_id = 'langgraph-store'") == 1
    r = s.client.query(
        "CALL agent.memory.recall('dark mode', null, ['langgraph-store'], null, 5, 0) "
        "YIELD node, score RETURN node.store_key AS key, score",
        s.graph,
    )
    assert [row[0] for row in r.records] == ["m1"]
    assert r.records[0][1] == pytest.approx(1.0)


def test_put_replaces_and_keeps_created_at():
    s = _store()
    s.put(("ns",), "k", {"v": 1})
    first = s.get(("ns",), "k")
    time.sleep(0.01)
    s.put(("ns",), "k", {"v": 2})
    second = s.get(("ns",), "k")
    assert second.value == {"v": 2}
    assert second.created_at == first.created_at
    assert second.updated_at > first.updated_at
    assert _count(s) == 1


def test_delete_removes_the_item_and_only_it():
    s = _store()
    s.put(("ns",), "a", {"v": 1})
    s.put(("ns",), "b", {"v": 2})
    s.delete(("ns",), "a")
    assert s.get(("ns",), "a") is None
    assert s.get(("ns",), "b").value == {"v": 2}
    assert _count(s) == 1
    s.delete(("ns",), "never-there")  # not an error


def test_same_key_in_two_namespaces_are_two_items():
    s = _store()
    s.put(("a",), "k", {"v": "a"})
    s.put(("a", "b"), "k", {"v": "ab"})
    assert s.get(("a",), "k").value == {"v": "a"}
    assert s.get(("a", "b"), "k").value == {"v": "ab"}
    # A namespace shorter than the prefix is not under it.
    assert [it.value for it in s.search(("a", "b"))] == [{"v": "ab"}]
    assert len(s.search(("a",))) == 2


def test_quotes_in_namespaces_and_keys_cannot_change_the_statement():
    s = _store()
    ns = ("it's", "x') DETACH DELETE e //")
    key = "k' OR true //"
    s.put(ns, key, {"v": 1})
    s.put(("other",), "k", {"v": 2})
    assert s.get(ns, key).value == {"v": 1}
    s.delete(ns, key)
    assert s.get(("other",), "k").value == {"v": 2}
    assert _count(s) == 1


def test_search_by_prefix_newest_first_with_paging():
    s = _store()
    for i in range(5):
        s.put(("docs", "u1"), f"d{i}", {"i": i})
        time.sleep(0.002)
    s.put(("docs", "u2"), "x", {"i": 99})
    s.put(("other",), "y", {"i": 100})
    found = s.search(("docs", "u1"))
    assert [it.key for it in found] == ["d4", "d3", "d2", "d1", "d0"]
    assert all(isinstance(it, SearchItem) and it.score is None for it in found)
    assert [it.key for it in s.search(("docs", "u1"), limit=2, offset=1)] == ["d3", "d2"]
    assert {it.key for it in s.search(("docs",))} == {"d0", "d1", "d2", "d3", "d4", "x"}
    assert len(s.search(())) == 7
    assert s.search(("docs", "u1", "deeper")) == []


def test_search_filters_like_langgraphs_in_memory_store():
    s = _store()
    s.put(("t",), "a", {"type": "report", "n": 1, "meta": {"lang": "en"}})
    s.put(("t",), "b", {"type": "report", "n": 5, "meta": {"lang": "te"}})
    s.put(("t",), "c", {"type": "note", "n": 9})

    def keys(**f):
        return sorted(it.key for it in s.search(("t",), filter=f))

    assert keys(type="report") == ["a", "b"]
    assert keys(meta={"lang": "te"}) == ["b"]
    assert keys(n={"$gt": 1}) == ["b", "c"]
    assert keys(n={"$gte": 1, "$lt": 9}) == ["a", "b"]
    assert keys(type={"$ne": "report"}) == ["c"]
    assert keys(type="report", n={"$lte": 1}) == ["a"]


def test_query_ranks_by_recall_score_and_keeps_the_rest_unscored():
    s = _store()
    s.put(("m",), "both", {"text": "dark mode editor"})
    s.put(("m",), "one", {"text": "dark chocolate"})
    s.put(("m",), "none", {"text": "likes tea"})
    s.put(("elsewhere",), "x", {"text": "dark mode editor"})
    found = s.search(("m",), query="dark mode")
    assert [it.key for it in found] == ["both", "one", "none"]
    assert found[0].score == pytest.approx(1.0)
    assert found[1].score == pytest.approx(0.5)
    assert found[2].score is None
    assert [it.key for it in s.search(("m",), query="dark mode", limit=1)] == ["both"]


class _Letters:
    """An embedding of 26 dimensions: how often each letter a-z appears."""

    def __call__(self, texts):
        return [self.one(t) for t in texts]

    @staticmethod
    def one(text):
        v = [0.0] * 26
        for ch in text.lower():
            if "a" <= ch <= "z":
                v[ord(ch) - 97] += 1.0
        return v


def test_index_embeds_the_fields_and_search_uses_the_vector():
    s = _store(index={"embed": _Letters(), "dims": 26, "fields": ["text"]})
    s.put(("m",), "zz", {"text": "zzz", "other": "aaaa"})
    s.put(("m",), "aa", {"text": "aaa"})
    s.put(("m",), "plain", {"text": "zzz"}, index=False)
    r = s.client.query(
        f"MATCH (e:{EPISODE_LABEL}) WHERE e.store_key = 'zz' RETURN e.embedding AS v", s.graph
    )
    stored = r.records[0][0]
    assert list(stored)[25] == pytest.approx(3.0) and list(stored)[0] == 0.0
    found = s.search(("m",), query="zz")
    # "zz" is not a word of "zzz" (word score 0) but points the same way
    # (cosine 1): recall averages the two. "aa" scores 0 on both, and
    # "plain" has no embedding and no matching word, so both follow unscored,
    # newest first.
    assert [(it.key, it.score) for it in found] == [
        ("zz", pytest.approx(0.5)), ("plain", None), ("aa", None)
    ]


def test_list_namespaces_prefix_suffix_depth_and_paging():
    s = _store()
    for ns in [("a", "b", "c"), ("a", "b", "d"), ("a", "x"), ("z", "b", "c")]:
        s.put(ns, "k", {"v": 1})
    assert s.list_namespaces() == [("a", "b", "c"), ("a", "b", "d"), ("a", "x"), ("z", "b", "c")]
    assert s.list_namespaces(prefix=("a", "b")) == [("a", "b", "c"), ("a", "b", "d")]
    assert s.list_namespaces(suffix=("c",)) == [("a", "b", "c"), ("z", "b", "c")]
    assert s.list_namespaces(prefix=("*", "b")) == [("a", "b", "c"), ("a", "b", "d"), ("z", "b", "c")]
    assert s.list_namespaces(max_depth=1) == [("a",), ("z",)]
    assert s.list_namespaces(limit=2, offset=1) == [("a", "b", "d"), ("a", "x")]


def test_a_batch_runs_in_order():
    s = _store()
    from langgraph.store.base import GetOp, PutOp

    out = s.batch([
        PutOp(("n",), "k", {"v": 1}),
        GetOp(("n",), "k"),
        PutOp(("n",), "k", None),
        GetOp(("n",), "k"),
    ])
    assert out[0] is None and out[1].value == {"v": 1}
    assert out[2] is None and out[3] is None


def test_async_api():
    s = _store()

    async def run():
        await s.aput(("n",), "k", {"v": "async"})
        got = await s.aget(("n",), "k")
        found = await s.asearch(("n",), query="async")
        await s.adelete(("n",), "k")
        return got, found, await s.aget(("n",), "k")

    got, found, gone = asyncio.run(run())
    assert got.value == {"v": "async"}
    assert found[0].key == "k" and found[0].score == pytest.approx(1.0)
    assert gone is None


def test_a_langgraph_graph_remembers_across_threads():
    """What a LangGraph graph does with a store: a node writes a memory in one
    thread, and a later run in another thread reads it back."""

    class State(TypedDict):
        user: str
        said: str
        recalled: list

    def remember_and_recall(state: State, *, store: BaseStore):
        ns = ("users", state["user"], "memories")
        if state["said"]:
            store.put(ns, f"m{len(store.search(ns)) }", {"text": state["said"]})
        hits = store.search(ns, query="dark mode")
        return {"recalled": [h.value["text"] for h in hits if h.score]}

    builder = StateGraph(State)
    builder.add_node("memory", remember_and_recall)
    builder.add_edge(START, "memory")
    builder.add_edge("memory", END)
    store = _store()
    app = builder.compile(store=store)

    app.invoke({"user": "u1", "said": "I like dark mode", "recalled": []},
               {"configurable": {"thread_id": "t1"}})
    out = app.invoke({"user": "u1", "said": "", "recalled": []},
                     {"configurable": {"thread_id": "t2"}})
    assert out["recalled"] == ["I like dark mode"]
    other = app.invoke({"user": "u2", "said": "", "recalled": []},
                       {"configurable": {"thread_id": "t3"}})
    assert other["recalled"] == []


def test_a_second_store_on_another_session_does_not_see_the_first():
    client = SamyamaClient.embedded()
    a = SamyamaStore(client, session_id="agent-a")
    b = SamyamaStore(client, session_id="agent-b")
    a.put(("n",), "k", {"v": "a"})
    assert b.get(("n",), "k") is None
    assert b.search(("n",)) == []
    assert b.list_namespaces() == []
    with pytest.raises(ValueError):
        SamyamaStore(client, session_id="")

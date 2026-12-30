"""LangGraph's checkpoint saver over Samyama (#2134, Smriti Phase 6).

Real compiled LangGraph graphs, an embedded client, no outside service: a
thread's state across turns and across saver instances, time travel to an
earlier checkpoint, a fork (`copy_thread`), pending writes, deletion and
pruning, survival through a snapshot, and thread ids that would break a
naive statement.
"""

import operator
from typing import Annotated, TypedDict

import pytest

samyama = pytest.importorskip("samyama")
pytest.importorskip("langgraph.graph")

from langgraph.checkpoint.base import empty_checkpoint  # noqa: E402
from langgraph.graph import END, START, StateGraph  # noqa: E402

from samyama_integrations.langgraph import CHECKPOINT_LABEL, WRITE_LABEL, SamyamaCheckpointSaver  # noqa: E402


class Chat(TypedDict):
    messages: Annotated[list, operator.add]


def echo(state: Chat) -> dict:
    """A one-node agent: answers with how many messages it has seen."""
    return {"messages": [f"seen {len(state['messages'])}"]}


def build(saver):
    g = StateGraph(Chat)
    g.add_node("echo", echo)
    g.add_edge(START, "echo")
    g.add_edge("echo", END)
    return g.compile(checkpointer=saver)


def cfg(thread):
    return {"configurable": {"thread_id": thread}}


@pytest.fixture
def client():
    return samyama.SamyamaClient.embedded()


def count(client, label):
    return client.query(f"MATCH (n:{label}) RETURN count(n) AS c").records[0][0]


def test_a_thread_keeps_its_state_across_turns_and_saver_instances(client):
    app = build(SamyamaCheckpointSaver(client))
    app.invoke({"messages": ["hi"]}, cfg("t1"))
    out = app.invoke({"messages": ["again"]}, cfg("t1"))
    assert out["messages"] == ["hi", "seen 1", "again", "seen 3"]
    # A new saver on the same graph picks the thread up where it was.
    again = build(SamyamaCheckpointSaver(client)).invoke({"messages": ["third"]}, cfg("t1"))
    assert again["messages"][-1] == "seen 5"
    # Threads are separate.
    other = app.invoke({"messages": ["new"]}, cfg("t2"))
    assert other["messages"] == ["new", "seen 1"]
    assert count(client, CHECKPOINT_LABEL) > 0


def test_time_travel_resumes_from_an_earlier_checkpoint(client):
    saver = SamyamaCheckpointSaver(client)
    app = build(saver)
    app.invoke({"messages": ["one"]}, cfg("t"))
    app.invoke({"messages": ["two"]}, cfg("t"))
    history = list(app.get_state_history(cfg("t")))
    assert len(history) >= 4, history
    ids = [h.config["configurable"]["checkpoint_id"] for h in history]
    assert ids == sorted(ids, reverse=True), "newest first"
    # The state after the first turn, by its checkpoint id.
    first_turn = next(h for h in history if h.values.get("messages") == ["one", "seen 1"])
    replay = app.invoke({"messages": ["branch"]}, first_turn.config)
    assert replay["messages"] == ["one", "seen 1", "branch", "seen 3"], "resumed from the earlier state"
    # Parent links form one chain back to the start.
    tuples = list(saver.list(cfg("t")))
    with_parent = [t for t in tuples if t.parent_config]
    assert with_parent and all(t.parent_config["configurable"]["thread_id"] == "t" for t in with_parent)


def test_list_filters_by_metadata_before_and_limit(client):
    saver = SamyamaCheckpointSaver(client)
    app = build(saver)
    for m in ["a", "b", "c"]:
        app.invoke({"messages": [m]}, cfg("t"))
    everything = list(saver.list(cfg("t")))
    assert len(list(saver.list(cfg("t"), limit=2))) == 2
    newest = everything[0]
    older = list(saver.list(cfg("t"), before=newest.config))
    assert newest.config["configurable"]["checkpoint_id"] not in {t.config["configurable"]["checkpoint_id"] for t in older}
    assert len(older) == len(everything) - 1
    loops = list(saver.list(cfg("t"), filter={"source": "loop"}))
    assert loops and all(t.metadata["source"] == "loop" for t in loops)
    assert list(saver.list(cfg("nobody"))) == []
    assert saver.get_tuple(cfg("nobody")) is None


def test_copy_thread_forks_and_delete_thread_removes_only_that_thread(client):
    saver = SamyamaCheckpointSaver(client)
    app = build(saver)
    app.invoke({"messages": ["x"]}, cfg("main"))
    saver.copy_thread("main", "fork")
    assert len(list(saver.list(cfg("fork")))) == len(list(saver.list(cfg("main"))))
    forked = app.invoke({"messages": ["y"]}, cfg("fork"))
    assert forked["messages"] == ["x", "seen 1", "y", "seen 3"], "the fork continues from main's state"
    assert app.get_state(cfg("main")).values["messages"] == ["x", "seen 1"], "main is untouched"
    saver.delete_thread("fork")
    assert list(saver.list(cfg("fork"))) == []
    assert list(saver.list(cfg("main"))), "the other thread stays"


def test_pending_writes_are_kept_with_their_checkpoint(client):
    saver = SamyamaCheckpointSaver(client)
    config = saver.put(
        {"configurable": {"thread_id": "w", "checkpoint_ns": ""}},
        empty_checkpoint(),
        {"source": "input", "step": -1},
        {},
    )
    saver.put_writes(config, [("messages", ["a"]), ("other", 2)], task_id="task-1")
    saver.put_writes(config, [("messages", ["dup"])], task_id="task-1")  # a regular write is not replaced
    got = saver.get_tuple(config)
    assert got.pending_writes == [("task-1", "messages", ["a"]), ("task-1", "other", 2)]
    assert count(client, WRITE_LABEL) == 2


def test_prune_keeps_the_latest_chain_or_deletes(client):
    saver = SamyamaCheckpointSaver(client)
    app = build(saver)
    for m in ["a", "b"]:
        app.invoke({"messages": [m]}, cfg("p"))
    before = len(list(saver.list(cfg("p"))))
    saver.prune(["p"], strategy="keep_latest")
    # The newest checkpoint's whole parent chain is kept, so state rebuilds.
    assert len(list(saver.list(cfg("p")))) == before
    assert app.get_state(cfg("p")).values["messages"][-1] == "seen 3"
    saver.prune(["p"], strategy="delete")
    assert list(saver.list(cfg("p"))) == []
    with pytest.raises(ValueError, match="unknown prune strategy"):
        saver.prune(["p"], strategy="everything")


def test_awkward_thread_ids_are_values_not_statements(client):
    app = build(SamyamaCheckpointSaver(client))
    for thread in ["it's", 'say "hi"', "back\\slash", "x' }) MATCH (n) DETACH DELETE n //", "naïve 🧠"]:
        out = app.invoke({"messages": ["m"]}, cfg(thread))
        assert out["messages"] == ["m", "seen 1"], thread
    assert count(client, CHECKPOINT_LABEL) > 0, "nothing was deleted by an id"


def test_a_thread_survives_a_snapshot_only_when_memory_is_included(client, tmp_path):
    app = build(SamyamaCheckpointSaver(client))
    app.invoke({"messages": ["remember me"]}, cfg("t"))

    default = tmp_path / "default.sgsnap"
    report = client.export_snapshot(str(default))
    assert any(d["what"] == "agent_memory_nodes" for d in report["dropped"]), "checkpoints are memory, left out by default"
    restored = samyama.SamyamaClient.embedded()
    restored.import_snapshot(str(default))
    assert count(restored, CHECKPOINT_LABEL) == 0

    full = tmp_path / "full.sgsnap"
    client.export_snapshot(str(full), include_agent_memory=True)
    restored = samyama.SamyamaClient.embedded()
    restored.import_snapshot(str(full))
    resumed = build(SamyamaCheckpointSaver(restored)).invoke({"messages": ["back"]}, cfg("t"))
    assert resumed["messages"] == ["remember me", "seen 1", "back", "seen 3"]


def test_the_async_api_matches_the_sync_one(client):
    import asyncio

    app = build(SamyamaCheckpointSaver(client))

    async def run():
        out = await app.ainvoke({"messages": ["async"]}, cfg("a"))
        states = [s async for s in app.aget_state_history(cfg("a"))]
        return out, states

    out, states = asyncio.run(run())
    assert out["messages"] == ["async", "seen 1"]
    assert states and states[0].values["messages"] == ["async", "seen 1"]

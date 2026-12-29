"""Graphiti's own operations, run through ``SamyamaDriver`` on a real engine (#2657).

``test_samyama_graphiti.py`` checks the text the driver sends, which cannot tell
whether the engine runs it. Here ``graphiti-core`` builds the statements and the
embedded engine runs them. Needs the compiled extension; runs nightly.
"""

import asyncio
import inspect
from datetime import datetime, timedelta, timezone

import pytest

# Imported, not importorskip'd: the nightly job installs both, and a skip
# there would be a green tick over a check that never ran (#1097).
from graphiti_core import Graphiti
from graphiti_core.cross_encoder.client import CrossEncoderClient
from graphiti_core.edges import CommunityEdge, EntityEdge, EpisodicEdge, HasEpisodeEdge, NextEpisodeEdge
from graphiti_core.embedder.client import EmbedderClient
from graphiti_core.errors import EdgeNotFoundError, NodeNotFoundError
from graphiti_core.llm_client import LLMClient, LLMConfig, LLMRuntime, LLMTransport
from graphiti_core.nodes import CommunityNode, EntityNode, EpisodeType, EpisodicNode, SagaNode
from graphiti_core.search.search_filters import SearchFilters
from graphiti_core.utils.bulk_utils import (
    add_nodes_and_edges_bulk,
    update_entity_edges_tx,
    update_entity_nodes_tx,
)

from samyama import SamyamaClient
from samyama_graphiti import EpisodicEntityInput, EpisodicFactInput, SamyamaDriver

T0 = datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=timezone.utc)


def run(scenario):
    async def go():
        driver = SamyamaDriver.embedded(vector_dimensions=3)
        await driver.build_indices_and_constraints()
        await scenario(driver)

    asyncio.run(go())


def entity(uuid, name, group="g1", vec=(1.0, 0.0, 0.0), **attributes):
    return EntityNode(
        uuid=uuid, name=name, group_id=group, labels=["Entity", "Person"], created_at=T0,
        name_embedding=list(vec), summary=f"about {name}", attributes=attributes,
    )


def fact(uuid, src, dst, text, group="g1", vec=(1.0, 0.0, 0.0), **kw):
    return EntityEdge(
        uuid=uuid, source_node_uuid=src, target_node_uuid=dst, name="KNOWS", fact=text,
        group_id=group, created_at=T0, valid_at=T0, fact_embedding=list(vec),
        episodes=["ep1"], **kw,
    )


def episode(uuid, content, group="g1", at=T0):
    return EpisodicNode(
        uuid=uuid, name=uuid, group_id=group, source=EpisodeType.text, content=content,
        source_description="chat", created_at=at, valid_at=at, entity_edges=[],
    )


async def two_people(driver, group="g1", prefix=""):
    a, b = f"{prefix}a", f"{prefix}b"
    await driver.entity_node_ops.save(driver, entity(a, "Alice", group, role="lead"))
    await driver.entity_node_ops.save(driver, entity(b, "Bob", group, vec=(0.0, 1.0, 0.0)))
    await driver.entity_edge_ops.save(
        driver, fact(f"{prefix}f1", a, b, "Alice manages Bob in Pune", group)
    )


def test_an_entity_node_survives_the_round_trip():
    async def scenario(driver):
        await two_people(driver)
        got = await driver.entity_node_ops.get_by_uuid(driver, "a", "g1")
        assert got.name == "Alice" and got.summary == "about Alice"
        assert sorted(got.labels) == ["Entity", "Person"]
        assert got.created_at == T0
        assert got.attributes == {"role": "lead"}
        await driver.entity_node_ops.load_embeddings(driver, got, "g1")
        assert got.name_embedding == [1.0, 0.0, 0.0]
        many = await driver.entity_node_ops.get_by_group_ids(driver, ["g1"], limit=5)
        assert [n.uuid for n in many] == ["b", "a"]

    run(scenario)


def test_an_entity_edge_survives_the_round_trip():
    async def scenario(driver):
        await two_people(driver)
        got = await driver.entity_edge_ops.get_by_uuid(driver, "f1", "g1")
        assert (got.source_node_uuid, got.target_node_uuid) == ("a", "b")
        assert got.fact == "Alice manages Bob in Pune" and got.episodes == ["ep1"]
        assert got.valid_at == T0 and got.invalid_at is None
        await driver.entity_edge_ops.load_embeddings(driver, got, "g1")
        assert got.fact_embedding == [1.0, 0.0, 0.0]
        assert len(await driver.entity_edge_ops.get_between_nodes(driver, "a", "b", "g1")) == 1
        assert len(await driver.entity_edge_ops.get_by_node_uuid(driver, "b", "g1")) == 1

        got.invalid_at = T0 + timedelta(days=1)
        await driver.entity_edge_ops.save(driver, got)
        again = await driver.entity_edge_ops.get_by_uuid(driver, "f1", "g1")
        assert again.invalid_at == T0 + timedelta(days=1)

    run(scenario)


def test_bulk_ingestion_writes_every_node_and_edge():
    async def scenario(driver):
        nodes = [
            entity("a", "Alice"),
            EntityNode(uuid="c", name="Pune", group_id="g1", labels=["Entity", "City"],
                       created_at=T0, name_embedding=[0.0, 0.0, 1.0]),
        ]
        mention = EpisodicEdge(uuid="m1", source_node_uuid="ep1", target_node_uuid="a",
                               group_id="g1", created_at=T0)
        await add_nodes_and_edges_bulk(
            driver, [episode("ep1", "Alice lives in Pune")], [mention], nodes,
            [fact("f1", "a", "c", "Alice lives in Pune")], Embedder(),
        )
        got = await driver.entity_node_ops.get_by_uuids(driver, ["a", "c"], "g1")
        assert {n.uuid: sorted(n.labels) for n in got} == {
            "a": ["Entity", "Person"], "c": ["City", "Entity"],
        }
        assert (await driver.entity_edge_ops.get_by_uuid(driver, "f1", "g1")).fact == "Alice lives in Pune"
        assert [n.uuid for n in await driver.graph_ops.get_mentioned_nodes(driver, [episode("ep1", "")])] == ["a"]

    run(scenario)


def test_episodes_are_saved_and_retrieved_in_order():
    async def scenario(driver):
        for i in range(3):
            await driver.episode_node_ops.save(driver, episode(f"e{i}", f"note {i}", at=T0 + timedelta(hours=i)))
        got = await driver.graph_ops.retrieve_episodes(driver, T0 + timedelta(hours=1), 5, ["g1"])
        assert [e.uuid for e in got] == ["e0", "e1"]
        assert got[0].valid_at == T0
        hits = await driver.search_ops.episode_fulltext_search(driver, "note", ["g1"], 10)
        assert {e.uuid for e in hits} == {"e0", "e1", "e2"}

    run(scenario)


def test_sagas_and_communities_are_saved():
    async def scenario(driver):
        await two_people(driver)
        for i in range(2):
            await driver.episode_node_ops.save(driver, episode(f"e{i}", f"note {i}"))
        await driver.saga_node_ops.save(driver, SagaNode(uuid="s", name="saga", group_id="g1", created_at=T0))
        await driver.has_episode_edge_ops.save(
            driver, HasEpisodeEdge(uuid="h", source_node_uuid="s", target_node_uuid="e0", group_id="g1", created_at=T0))
        await driver.next_episode_edge_ops.save(
            driver, NextEpisodeEdge(uuid="n", source_node_uuid="e0", target_node_uuid="e1", group_id="g1", created_at=T0))
        assert (await driver.saga_node_ops.get_by_uuid(driver, "s", "g1")).name == "saga"
        assert (await driver.has_episode_edge_ops.get_by_uuid(driver, "h", "g1")).target_node_uuid == "e0"
        assert (await driver.next_episode_edge_ops.get_by_uuid(driver, "n", "g1")).target_node_uuid == "e1"

        community = CommunityNode(uuid="k", name="team", group_id="g1", created_at=T0,
                                  name_embedding=[1.0, 0.0, 0.0], summary="the team")
        await driver.community_node_ops.save(driver, community)
        await driver.community_edge_ops.save(
            driver, CommunityEdge(uuid="km", source_node_uuid="k", target_node_uuid="a", group_id="g1", created_at=T0))
        assert (await driver.community_node_ops.get_by_uuid(driver, "k", "g1")).name == "team"
        assert [c.uuid for c in await driver.graph_ops.get_communities_by_nodes(driver, [entity("a", "Alice")])] == ["k"]
        assert [c.uuid for c in await driver.search_ops.community_fulltext_search(driver, "team", ["g1"], 5)] == ["k"]
        assert [c.uuid for c in await driver.search_ops.community_similarity_search(
            driver, [1.0, 0.0, 0.0], ["g1"], 5, 0.5)] == ["k"]
        clusters = await driver.graph_ops.get_community_clusters(driver, ["g1"])
        assert sorted(n.uuid for c in clusters for n in c) == ["a", "b"]
        await driver.graph_ops.remove_communities(driver, ["g1"])
        with pytest.raises(NodeNotFoundError):
            await driver.community_node_ops.get_by_uuid(driver, "k", "g1")

    run(scenario)


def test_node_search_finds_by_text_vector_and_hops():
    async def scenario(driver):
        await two_people(driver)
        ops, none = driver.search_ops, SearchFilters()
        assert [n.uuid for n in await ops.node_fulltext_search(driver, "alice", none, ["g1"], 5)] == ["a"]
        assert [n.uuid for n in await ops.node_similarity_search(
            driver, [0.0, 1.0, 0.0], none, ["g1"], 5, 0.5)] == ["b"]
        assert [n.uuid for n in await ops.node_bfs_search(driver, ["a"], none, 2, ["g1"], 5)] == ["b"]
        only_person = SearchFilters(node_labels=["Person"])
        assert [n.uuid for n in await ops.node_fulltext_search(driver, "bob", only_person, ["g1"], 5)] == ["b"]

    run(scenario)


def test_edge_search_finds_by_text_vector_and_hops():
    async def scenario(driver):
        await two_people(driver)
        await driver.entity_edge_ops.save(
            driver, fact("f2", "b", "a", "Bob reports to Alice", vec=(0.0, 1.0, 0.0)))
        ops, none = driver.search_ops, SearchFilters()
        assert [e.uuid for e in await ops.edge_fulltext_search(driver, "pune", none, ["g1"], 5)] == ["f1"]
        both = await ops.edge_fulltext_search(driver, "alice manages", none, ["g1"], 5)
        assert [e.uuid for e in both] == ["f1", "f2"], "the edge holding both words ranks first"
        assert [e.uuid for e in await ops.edge_similarity_search(
            driver, [0.0, 1.0, 0.0], none, ["g1"], 5, 0.5)] == ["f2"]
        assert {e.uuid for e in await ops.edge_bfs_search(driver, ["a"], 2, none, ["g1"], 5)} == {"f1", "f2"}
        later = SearchFilters(edge_types=["LIKES"])
        assert await ops.edge_fulltext_search(driver, "pune", later, ["g1"], 5) == []

    run(scenario)


def test_rerankers_read_distance_mentions_and_embeddings():
    async def scenario(driver):
        await two_people(driver)
        await driver.episode_node_ops.save(driver, episode("ep1", "Alice"))
        await driver.episodic_edge_ops.save(
            driver, EpisodicEdge(uuid="m", source_node_uuid="ep1", target_node_uuid="a", group_id="g1", created_at=T0))
        ops = driver.search_ops
        assert await ops.get_node_distance_records(driver, ["b"], "a") == [{"score": 1, "uuid": "b"}]
        assert await ops.get_episode_mention_counts(driver, ["a", "b"]) == [{"score": 1, "uuid": "a"}]
        a, b = await driver.entity_node_ops.get_by_uuids(driver, ["a", "b"], "g1")
        f1 = await driver.entity_edge_ops.get_by_uuid(driver, "f1", "g1")
        by_uuid = {"a": [1.0, 0.0, 0.0], "b": [0.0, 1.0, 0.0]}
        assert await ops.get_embeddings_for_nodes(driver, [a, b]) == by_uuid
        assert await ops.get_embeddings_for_edges(driver, [f1]) == {"f1": [1.0, 0.0, 0.0]}

    run(scenario)


def test_bulk_updates_change_labels_and_facts():
    async def scenario(driver):
        await two_people(driver)
        a, b = sorted(await driver.entity_node_ops.get_by_uuids(driver, ["a", "b"], "g1"), key=lambda n: n.uuid)
        a.labels, a.summary, b.summary = ["Entity", "Lead"], "new", "also new"
        await driver.execute_write(update_entity_nodes_tx, [a, b], Embedder(), driver=driver)
        got = {n.uuid: n for n in await driver.entity_node_ops.get_by_uuids(driver, ["a", "b"], "g1")}
        assert "Lead" in got["a"].labels and "Lead" not in got["b"].labels
        assert (got["a"].summary, got["b"].summary) == ("new", "also new")
        f1 = await driver.entity_edge_ops.get_by_uuid(driver, "f1", "g1")
        f1.fact = "Alice left"
        await driver.execute_write(update_entity_edges_tx, [f1], Embedder(), driver=driver)
        assert (await driver.entity_edge_ops.get_by_uuid(driver, "f1", "g1")).fact == "Alice left"

    run(scenario)


def test_the_engine_accepts_every_statement_of_every_operation():
    """Calls each method of each operations class; one the engine cannot parse
    raises. What the main ones return is asserted above."""
    async def scenario(driver):
        def arguments(kind):
            subject = {
                "entity_node": entity("a", "Alice"), "episode_node": episode("ep1", "x"),
                "community_node": CommunityNode(uuid="k", name="k", group_id="g1", created_at=T0, name_embedding=[1.0, 0.0, 0.0]),
                "saga_node": SagaNode(uuid="s", name="s", group_id="g1", created_at=T0),
                "entity_edge": fact("f1", "a", "a", "x"),
                "episodic_edge": EpisodicEdge(uuid="m", source_node_uuid="ep1", target_node_uuid="a", group_id="g1", created_at=T0),
                "community_edge": CommunityEdge(uuid="c", source_node_uuid="k", target_node_uuid="a", group_id="g1", created_at=T0),
                "has_episode_edge": HasEpisodeEdge(uuid="h", source_node_uuid="s", target_node_uuid="ep1", group_id="g1", created_at=T0),
                "next_episode_edge": NextEpisodeEdge(uuid="n", source_node_uuid="ep1", target_node_uuid="ep1", group_id="g1", created_at=T0),
            }[kind]
            return {
                "node": subject, "edge": subject, "nodes": [subject], "edges": [subject], "records": [subject.model_dump()],
                "attributes": {"role": "lead"}, "names": ["Alice"], "name": "s",
                "uuid": subject.uuid, "uuids": [subject.uuid], "group_id": "g1", "group_ids": ["g1"],
                "limit": 2, "uuid_cursor": "zz", "with_embeddings": kind.startswith("entity"),
                "source_node_uuid": "a", "target_node_uuid": "a", "node_uuid": "a",
                "entity_node_uuid": "a", "reference_time": T0, "last_n": 2, "source": "text",
                "saga": "s", "saga_uuid": "s", "since": T0, "current_episode_uuid": "ep1",
            }

        kinds = ["entity_node", "episode_node", "community_node", "saga_node", "entity_edge",
                 "episodic_edge", "community_edge", "has_episode_edge", "next_episode_edge"]
        called = 0
        for order in (lambda m: m.startswith("save"), lambda m: not m.startswith(("save", "delete")),
                      lambda m: m.startswith("delete")):
            for kind in kinds:
                ops = getattr(driver, f"{kind}_ops")
                for name, method in inspect.getmembers(ops, inspect.iscoroutinefunction):
                    if name.startswith("_") or not order(name):
                        continue
                    values = arguments(kind)
                    takes = [p for p in inspect.signature(method).parameters if p not in ("executor", "tx", "batch_size")]
                    await method(driver, **{p: values[p] for p in takes if p in values})
                    called += 1
        assert called > 80
        rows, _, _ = await driver.execute_query("MATCH (n) RETURN count(n) AS n")
        assert rows == [{"n": 0}], "a delete left something"

    run(scenario)


def test_text_search_is_not_crowded_out_by_another_group():
    """The engine's index covers all groups, so a cut-off before the group
    filter would drop a small group's hits."""
    async def scenario(driver):
        for i in range(30):
            await driver.entity_node_ops.save(driver, entity(f"x{i}", "pune pune pune", "big"))
        await driver.entity_node_ops.save(driver, entity("mine", "a longer name with pune in it", "small"))
        got = await driver.search_ops.node_fulltext_search(driver, "pune", SearchFilters(), ["small"], 3)
        assert [n.uuid for n in got] == ["mine"]

    run(scenario)


def test_groups_do_not_see_each_other():
    async def scenario(driver):
        await two_people(driver)
        await two_people(driver, "g2", "z")
        ops, none = driver.search_ops, SearchFilters()
        assert [n.uuid for n in await ops.node_fulltext_search(driver, "alice", none, ["g2"], 5)] == ["za"]
        assert [e.uuid for e in await ops.edge_fulltext_search(driver, "pune", none, ["g2"], 5)] == ["zf1"]
        with pytest.raises(NodeNotFoundError):
            await driver.entity_node_ops.get_by_uuid(driver, "a", "g2")
        await driver.graph_ops.clear_data(driver, ["g1"])
        assert await driver.entity_node_ops.get_by_group_ids(driver, ["g1"]) == []
        assert len(await driver.entity_node_ops.get_by_group_ids(driver, ["g2"])) == 2

    run(scenario)


def test_deletes_remove_what_they_name():
    async def scenario(driver):
        await two_people(driver)
        edge = await driver.entity_edge_ops.get_by_uuid(driver, "f1", "g1")
        await driver.entity_edge_ops.delete(driver, edge)
        with pytest.raises(EdgeNotFoundError):
            await driver.entity_edge_ops.get_by_uuid(driver, "f1", "g1")
        await driver.entity_node_ops.delete(driver, entity("a", "Alice"))
        assert [n.uuid for n in await driver.entity_node_ops.get_by_group_ids(driver, ["g1"])] == ["b"]
        await driver.entity_node_ops.delete_by_group_id(driver, "g1")
        assert await driver.entity_node_ops.get_by_group_ids(driver, ["g1"]) == []

    run(scenario)


def test_a_failed_transaction_leaves_nothing_behind():
    async def scenario(driver):
        with pytest.raises(RuntimeError, match="stop"):
            async with driver.transaction() as tx:
                await driver.entity_node_ops.save(driver, entity("a", "Alice"), tx=tx)
                raise RuntimeError("stop")
        assert await driver.entity_node_ops.get_by_group_ids(driver, ["g1"]) == []
        async with driver.transaction() as tx:
            await driver.entity_node_ops.save(driver, entity("a", "Alice"), tx=tx)
        assert len(await driver.entity_node_ops.get_by_group_ids(driver, ["g1"])) == 1

    run(scenario)


class Embedder(EmbedderClient):
    """One axis per known word, so similarity is decided by the text."""

    async def create(self, input_data):
        text = (input_data if isinstance(input_data, str) else " ".join(input_data)).lower()
        return [float(w in text) + 0.01 for w in ("alice", "bob", "pune")]

    async def create_batch(self, input_data_list):
        return [await self.create(t) for t in input_data_list]


class ScriptedLLM(LLMClient):
    """Answers Graphiti's prompts for "Apollo runs in <city>"."""

    def __init__(self):
        super().__init__(LLMConfig(api_key="unused", model="scripted"))
        self.city, self.since = "", ""

    async def _generate_response(self, messages, response_model=None, max_tokens=0,
                                 model_size=None, *, model=None):
        when = {"valid_at": self.since, "invalid_at": None}
        answers = {
            "ExtractedEntities": {"extracted_entities": [
                {"name": "Apollo", "entity_type_id": 0}, {"name": self.city, "entity_type_id": 0}]},
            "ExtractedEdges": {"edges": [{
                "source_entity_name": "Apollo", "target_entity_name": self.city,
                "relation_type": "RUNS_IN", "fact": f"Apollo runs in {self.city}", **when}]},
            "EdgeTimestamps": when,
            "BatchEdgeTimestamps": {"timestamps": [when]},
            "NodeResolutions": {"entity_resolutions": []},
            "EdgeDuplicate": {"duplicate_facts": [], "contradicted_facts": [0]},
            "SummarizedEntities": {"summaries": []},
        }
        return answers[response_model.__name__]


class Ranker(CrossEncoderClient):
    async def rank(self, query, passages):
        return [(p, 1.0) for p in passages]


def memory(driver):
    llm = ScriptedLLM()
    return Graphiti(
        graph_driver=driver, embedder=Embedder(), cross_encoder=Ranker(),
        llm_runtime=LLMRuntime(LLMTransport(llm).model("scripted")),
    ), llm


def test_graphiti_ingests_two_episodes_and_ends_the_fact_the_second_contradicts():
    async def scenario(driver):
        graphiti, llm = memory(driver)
        for llm.city, llm.since in (("Mumbai", "2026-01-10T00:00:00Z"), ("Pune", "2026-06-01T00:00:00Z")):
            await graphiti.add_episode(
                name=llm.city, episode_body=f"Apollo runs in {llm.city}", source_description="chat",
                reference_time=datetime.fromisoformat(llm.since), source=EpisodeType.text,
                group_id="ops", saga="moves",
            )
        nodes = await driver.entity_node_ops.get_by_group_ids(driver, ["ops"])
        assert sorted(n.name for n in nodes) == ["Apollo", "Mumbai", "Pune"], "Apollo is one node"
        edges = {e.fact: e for e in await driver.entity_edge_ops.get_by_group_ids(driver, ["ops"])}
        june = datetime(2026, 6, 1, tzinfo=timezone.utc)
        assert edges["Apollo runs in Mumbai"].invalid_at == june
        assert edges["Apollo runs in Pune"].invalid_at is None
        found = await graphiti.search("apollo pune", group_ids=["ops"])
        assert found.edges[0].fact == "Apollo runs in Pune"
        last = await graphiti.retrieve_episodes(datetime.now(timezone.utc), 5, group_ids=["ops"], saga="moves")
        assert [e.name for e in last] == ["Mumbai", "Pune"]
        assert [f["target"] for f in await driver.facts_as_of("2026-03-01T00:00:00Z", group_id="ops")] == ["Mumbai"]

    run(scenario)


def test_graphiti_search_finds_what_a_different_group_id_saved():
    """Graphiti clones the driver with ``database=group_id`` when it writes,
    and not when it searches, so a clone must stay on the same graph."""
    async def scenario(driver):
        graphiti, _ = memory(driver)
        _, scoped, _ = graphiti._resolve_request_scope("g1")
        await two_people(scoped)
        found = await graphiti.search("whom does alice manage in pune", group_ids=["g1"], scope=["edges", "nodes"])
        assert [e.uuid for e in found.edges] == ["f1"]
        assert "a" in {n.uuid for n in found.nodes}

    run(scenario)


# --- the driver's own ingestion, on the same engine -------------------------


async def moved_house(driver):
    for when, city in (("2026-01-10T00:00:00Z", "Mumbai"), ("2026-06-01T05:30:00+05:30", "Bengaluru")):
        await driver.add_episode(
            name=city, content=f"Apollo runs in {city}", group_id="ops", reference_time=when,
            entities=[EpisodicEntityInput(name="Apollo"), EpisodicEntityInput(name=city)],
            facts=[EpisodicFactInput("Apollo", city, "RUNS_IN", f"Apollo runs in {city}")],
        )


def test_a_superseded_fact_is_still_true_of_the_past():
    async def scenario(driver):
        await moved_house(driver)

        async def at(when, **kw):
            return [f["target"] for f in await driver.facts_as_of(when, group_id="ops", **kw)]

        assert await at("2026-03-01T00:00:00Z") == ["Mumbai"]
        assert await at("2026-07-01T00:00:00Z") == ["Bengaluru"]
        now = datetime.now(timezone.utc)
        assert await at("2026-03-01T00:00:00Z", system_at=now) == ["Mumbai"]
        assert await at("2026-07-01T00:00:00Z", system_at=now) == ["Bengaluru"]
        assert await at("2026-03-01T00:00:00Z", system_at=now - timedelta(days=1)) == []
        # The same instant written three ways.
        for same in ("2026-06-01T00:00:00Z", "2026-06-01T00:00:00.000000Z", "2026-06-01T02:00:00+02:00"):
            assert await at(same) == ["Bengaluru"], same

    run(scenario)


def test_what_was_believed_before_a_correction():
    async def scenario(driver):
        await moved_house(driver)
        rows, _, _ = await driver.execute_query(
            "MATCH ()-[r:RELATES_TO]->() RETURN r.created_at AS at ORDER BY at")
        between = datetime.fromisoformat(rows[0]["at"].replace("Z", "+00:00"))
        got = await driver.facts_as_of("2026-07-01T00:00:00Z", system_at=between, group_id="ops")
        assert [f["target"] for f in got] == ["Mumbai"], "the move was not known yet"
        assert got[0]["invalid_at"] is None

    run(scenario)


def test_a_uuid_held_by_another_group_is_refused():
    async def scenario(driver):
        await driver.add_episode(name="e", content="c", group_id="g1", episode_uuid="ep",
                                 entities=[EpisodicEntityInput(name="Alice", uuid="shared")])
        with pytest.raises(ValueError, match="another group"):
            await driver.add_episode(name="e", content="c", group_id="g2",
                                     entities=[EpisodicEntityInput(name="Eve", uuid="shared")])
        with pytest.raises(ValueError, match="another group"):
            await driver.add_episode(name="e", content="stolen", group_id="g2", episode_uuid="ep")
        rows, _, _ = await driver.execute_query("MATCH (n) RETURN n.uuid AS u, n.group_id AS g ORDER BY u")
        assert [(r["u"], r["g"]) for r in rows] == [("ep", "g1"), ("shared", "g1")]

    run(scenario)


def test_hybrid_search_stays_in_its_group():
    async def scenario(driver):
        for i in range(40):
            await driver.add_episode(name="e", content="c", group_id="big", entities=[
                EpisodicEntityInput(name=f"pune {i}", name_embedding=[1.0, 0.001 * i, 0.0])],
                dedup_cosine_threshold=1.1)
        await driver.add_episode(name="e", content="c", group_id="small", entities=[
            EpisodicEntityInput(name="old town of pune", name_embedding=[0.9, 0.3, 0.0])])
        hits = await driver.hybrid_search("pune", [1.0, 0.0, 0.0], group_id="small", limit=3)
        assert [h.name for h in hits] == ["old town of pune"]
        assert hits[0].bm25_score is not None and hits[0].vector_score is not None

    run(scenario)


def test_a_fact_dated_before_the_current_one_does_not_end_it():
    async def scenario(driver):
        for when, city in (("2026-06-01T00:00:00Z", "Pune"), ("2026-01-10T00:00:00Z", "Mumbai")):
            await driver.add_episode(
                name=city, content="", group_id="ops", reference_time=when,
                facts=[EpisodicFactInput("Apollo", city, "RUNS_IN", f"Apollo runs in {city}")])
        for when, city in (("2026-03-01T00:00:00Z", "Mumbai"), ("2026-07-01T00:00:00Z", "Pune")):
            assert [f["target"] for f in await driver.facts_as_of(when, group_id="ops")] == [city]

    run(scenario)


def test_a_transaction_is_atomic_on_an_embedded_client_the_caller_made():
    async def go():
        driver = SamyamaDriver(client=SamyamaClient.embedded())
        with pytest.raises(RuntimeError, match="stop"):
            async with driver.transaction() as tx:
                await tx.run("CREATE (n:Entity {uuid: 'a'})")
                raise RuntimeError("stop")
        rows, _, _ = await driver.execute_query("MATCH (n) RETURN count(n) AS n")
        assert rows == [{"n": 0}]

    asyncio.run(go())


def test_a_failed_ingestion_can_be_undone_as_one():
    async def scenario(driver):
        bad = EpisodicFactInput("Apollo", "Pune", "RUNS_IN", "x", valid_at="not a time")
        with pytest.raises(ValueError):
            async with driver.transaction():
                await driver.add_episode(name="e", content="c", facts=[bad])
        rows, _, _ = await driver.execute_query("MATCH (n) RETURN count(n) AS n")
        assert rows == [{"n": 0}]

    run(scenario)


def test_a_remote_driver_opens_a_transaction_that_only_groups_statements():
    """Checkpoints exist in embedded mode only, and ``branch()`` raises on a
    connected client. Nothing listens on the port, so only the statement fails."""
    async def go():
        driver = SamyamaDriver(url="http://127.0.0.1:9")
        async with driver.transaction():
            pass
        with pytest.raises(Exception) as failed:
            async with driver.transaction() as tx:
                await tx.run("RETURN 1")
        assert "embedded" not in str(failed.value)

    asyncio.run(go())


def test_credentials_are_refused_not_ignored():
    for given in ({"user": "u"}, {"username": "u"}, {"password": "p"}):
        with pytest.raises(ValueError, match="no credentials"):
            SamyamaDriver(url="http://localhost:8080", **given)


def test_episodic_dedup_bitemporal_contradiction_and_hybrid_rrf(tmp_path):
    async def go():
        snap_file = tmp_path / "agent_mem.sgsnap"
        driver = SamyamaDriver.embedded(path=snap_file, vector_dimensions=4)
        await driver.build_indices_and_constraints()

        # Episode 1 (2026-01-10): Apollo service runs in Mumbai on Rust engine
        ep1 = await driver.add_episode(
            name="ep-1",
            content="Apollo graph service runs in Mumbai on the Samyama Rust engine.",
            reference_time="2026-01-10T00:00:00Z",
            group_id="ops",
            entities=[
                EpisodicEntityInput(
                    name="Apollo",
                    labels=["Service"],
                    summary="Real-time transit graph service powered by Samyama Rust",
                    name_embedding=[0.95, 0.05, 0.0, 0.0],
                ),
                EpisodicEntityInput(
                    name="Mumbai",
                    labels=["Region"],
                    summary="West India primary deployment region",
                    name_embedding=[0.0, 0.95, 0.05, 0.0],
                ),
            ],
            facts=[
                EpisodicFactInput(
                    source_name="Apollo",
                    target_name="Mumbai",
                    name="DEPLOYED_IN",
                    fact="Apollo is deployed in Mumbai",
                    valid_at="2026-01-10T00:00:00Z",
                    exclusive=True,
                )
            ],
        )
        assert ep1.deduplicated_entities == 0
        assert ep1.facts_created == 1
        assert ep1.facts_invalidated == 0

        # Episode 2 (2026-06-01): "apollo service" (semantic cosine match >= 0.92!)
        # migrates from Mumbai to Bengaluru -> invalidates prior DEPLOYED_IN fact!
        ep2 = await driver.add_episode(
            name="ep-2",
            content="Apollo service migrated primary deployment to Bengaluru.",
            reference_time="2026-06-01T00:00:00Z",
            group_id="ops",
            entities=[
                EpisodicEntityInput(
                    name="Apollo Service",
                    labels=["Service"],
                    summary="Real-time transit graph service powered by Samyama Rust",
                    name_embedding=[0.96, 0.04, 0.0, 0.0],  # cosine > 0.99 with Apollo!
                ),
                EpisodicEntityInput(
                    name="Bengaluru",
                    labels=["Region"],
                    summary="South India cloud deployment region",
                    name_embedding=[0.0, 0.05, 0.95, 0.0],
                ),
            ],
            facts=[
                EpisodicFactInput(
                    source_name="Apollo Service",
                    target_name="Bengaluru",
                    name="DEPLOYED_IN",
                    fact="Apollo is deployed in Bengaluru",
                    valid_at="2026-06-01T00:00:00Z",
                    exclusive=True,
                )
            ],
        )
        assert ep2.deduplicated_entities == 1
        assert ep2.entity_uuids["Apollo Service"] == ep1.entity_uuids["Apollo"]
        assert ep2.facts_created == 1
        assert ep2.facts_invalidated == 1

        # Current valid facts as of 2026-07-01: Bengaluru only
        july_facts = await driver.facts_as_of("2026-07-01T00:00:00Z", group_id="ops")
        assert len(july_facts) == 1
        assert july_facts[0]["target"] == "Bengaluru"

        # Hybrid RRF search fuses BM25 ("samyama rust transit") + HNSW cosine ([0.95, 0.05, 0, 0])
        hits = await driver.hybrid_search(
            "samyama rust transit",
            query_embedding=[0.95, 0.05, 0.0, 0.0],
            limit=5,
            group_id="ops",
        )
        assert hits
        assert hits[0].name == "Apollo"
        assert hits[0].bm25_score is not None and hits[0].vector_score is not None

        # Closing writes the graph to the file, and opening it brings it back.
        await driver.close()
        again = SamyamaDriver.embedded(path=snap_file, vector_dimensions=4)
        july_facts = await again.facts_as_of("2026-07-01T00:00:00Z", group_id="ops")
        assert [f["target"] for f in july_facts] == ["Bengaluru"]

    asyncio.run(go())

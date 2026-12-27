"""The LangChain and LlamaIndex adapters' wiring, against a stand-in client
(#1285). Runs on every pull request; needs langchain-core and
llama-index-core but not the compiled extension.

What the engine does with the statements is asserted in
``test_integrations_embedded.py``, which needs the extension and runs nightly.
Here: the classes can be built, implement every abstract method, send what
they are given to the graph they were given, and never run a model's Cypher
through the writing path.
"""

import json

import pytest

# Imported, not importorskip'd: CI installs both, and a skip there would be a
# green tick over a check that never ran (#1097).
from samyama_integrations.graphiti import SamyamaDriver, normalize_graphiti_cypher
from samyama_integrations.langchain import SamyamaCypherTool, SamyamaGraph
from samyama_integrations.llamaindex import SamyamaPropertyGraphStore


class Result:
    def __init__(self, columns, records):
        self.columns = columns
        self.records = records


class FakeClient:
    """Records every statement; answers the few reads the adapters make."""

    def __init__(self):
        self.writes = []
        self.reads = []

    def _answer(self, cypher):
        if "db.schema.forLLM" in cypher:
            return Result(["schema", "complete"], [["graph: 0 nodes", True]])
        if "db.labels" in cypher:
            return Result(["label"], [])
        if "db.relationshipTypes" in cypher:
            return Result(["relationshipType"], [])
        return Result([], [])

    def query(self, cypher, graph="default"):
        self.writes.append((cypher, graph))
        return self._answer(cypher)

    def query_readonly(self, cypher, graph="default"):
        self.reads.append((cypher, graph))
        return Result(["n"], [[i] for i in range(3)])


def test_graph_uses_the_given_tenant_and_inlines_params():
    client = FakeClient()
    g = SamyamaGraph(client, graph="kg1")
    g.query("MATCH (n {id: $id}) RETURN n", {"id": "it's"})
    cypher, graph = client.writes[-1]
    assert graph == "kg1"
    assert cypher == "MATCH (n {id: 'it\\'s'}) RETURN n"


def test_graph_schema_comes_from_the_engine():
    g = SamyamaGraph(FakeClient())
    assert g.get_schema == "graph: 0 nodes"
    assert set(g.get_structured_schema) == {"node_props", "rel_props", "relationships", "metadata"}


def test_client_and_url_together_are_refused():
    with pytest.raises(ValueError):
        SamyamaGraph(FakeClient(), url="http://localhost:8080")
    with pytest.raises(ValueError):
        SamyamaPropertyGraphStore(FakeClient(), url="http://localhost:8080")


def test_cypher_tool_reads_only():
    client = FakeClient()
    tool = SamyamaCypherTool(graph=SamyamaGraph(client, graph="kg1"), max_rows=2)
    before = len(client.writes)
    out = tool.invoke({"query": "MATCH (n) RETURN n"})
    assert client.reads == [("MATCH (n) RETURN n", "kg1")]
    assert len(client.writes) == before, "a model's query went through the writing path"
    body, more = out.split("\n")
    assert json.loads(body) == [{"n": 0}, {"n": 1}]
    assert more == "(1 more rows not shown)"
    assert "graph: 0 nodes" in tool.description


def test_cypher_tool_refuses_a_client_without_a_read_only_path():
    class WriteOnly(FakeClient):
        query_readonly = None

    tool = SamyamaCypherTool(graph=SamyamaGraph(WriteOnly()))
    with pytest.raises(Exception):
        tool.invoke({"query": "MATCH (n) RETURN n"})


def test_property_graph_store_implements_every_abstract_method():
    store = SamyamaPropertyGraphStore(FakeClient())  # abstract methods left would raise here
    assert store.supports_structured_queries is True
    assert store.supports_vector_queries is False
    with pytest.raises(NotImplementedError):
        store.vector_query(None)


def test_property_graph_store_writes_go_to_its_tenant():
    from llama_index.core.graph_stores.types import EntityNode, Relation

    client = FakeClient()
    store = SamyamaPropertyGraphStore(client, graph="kg2")
    store.upsert_nodes([EntityNode(name="A", label="x`y")])
    store.upsert_relations([Relation(label="R", source_id="A", target_id="B")])
    assert client.writes and all(g == "kg2" for _, g in client.writes)
    assert any("SET n += row.props, n:`x``y`" in c for c, _ in client.writes)


def test_get_triplets_with_no_filter_returns_nothing_without_a_query():
    client = FakeClient()
    store = SamyamaPropertyGraphStore(client)
    assert store.get_triplets() == []
    assert client.writes == []


def test_graphiti_driver_routes_tenants_and_normalizes_neo4j_ddl():
    import asyncio

    client = FakeClient()
    driver = SamyamaDriver(client=client, database="mem_tenant", vector_dimensions=8)
    assert driver.database == "mem_tenant"
    with pytest.raises(ValueError):
        SamyamaDriver(url="http://localhost:8080", client=client)
    with pytest.raises(ValueError):
        SamyamaDriver.embedded(client=client, database="non_default")

    assert (
        normalize_graphiti_cypher(
            "CREATE INDEX entity_uuid IF NOT EXISTS FOR (n:Entity) ON (n.uuid)"
        )
        == "CREATE INDEX ON `Entity`(`uuid`)"
    )

    async def _exercise():
        await driver.build_indices_and_constraints()
        cloned = driver.clone("mem_tenant_2")
        async with cloned.session() as s:
            await s.run("MATCH (n:Entity {uuid: $u}) RETURN n", u="o'brien")

    asyncio.run(_exercise())
    assert any(g == "mem_tenant" and "CREATE VECTOR INDEX" in c for c, g in client.writes)
    assert client.writes[-1] == ("MATCH (n:Entity {uuid: 'o\\'brien'}) RETURN n", "mem_tenant_2")

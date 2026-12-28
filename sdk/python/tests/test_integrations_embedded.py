"""The LangChain and LlamaIndex adapters against the real engine (#1285).

Needs the compiled extension, so it runs in nightly.yml's python-extension
job, not on pull requests. Each test gets its own embedded store.
"""

import json

import pytest

from langchain_core.documents import Document
from llama_index.core.graph_stores.types import ChunkNode, EntityNode, Relation

from samyama import SamyamaClient
from samyama_integrations.langchain import SamyamaCypherTool, SamyamaGraph
from samyama_integrations.llamaindex import SamyamaPropertyGraphStore


# LangChain's GraphDocument lives in langchain_community, which the adapter
# does not depend on. add_graph_documents is duck-typed, so plain objects
# with the same attributes stand in for it.
class Node:
    def __init__(self, id, type, properties=None):
        self.id, self.type, self.properties = id, type, properties or {}


class Rel:
    def __init__(self, source, target, type, properties=None):
        self.source, self.target, self.type = source, target, type
        self.properties = properties or {}


class GraphDocument:
    def __init__(self, nodes, relationships, source=None):
        self.nodes, self.relationships, self.source = nodes, relationships, source


def _doc():
    aspirin = Node("Aspirin", "Drug", {"dose_mg": 100})
    pain = Node("Pain", "Disease")
    odd = Node("O'Brien's `headache`", "Disease")
    return GraphDocument(
        [aspirin, pain, odd],
        [
            Rel(aspirin, pain, "TREATS", {"since": 1899}),
            Rel(aspirin, odd, "may treat"),
        ],
        Document(
            page_content="Aspirin treats pain.\nIt's old.",
            metadata={"source": "note.txt", "unwritable": object()},
        ),
    )


# -- LangChain ------------------------------------------------------------


def test_graph_documents_are_stored_and_merging_is_idempotent():
    g = SamyamaGraph(SamyamaClient.embedded())
    g.add_graph_documents([_doc()], include_source=True)
    g.add_graph_documents([_doc()], include_source=True)

    nodes = g.query("MATCH (n) RETURN n.id AS id, labels(n) AS l ORDER BY id")
    ids = [r["id"] for r in nodes]
    assert "Aspirin" in ids and "Pain" in ids and "O'Brien's `headache`" in ids
    assert len(ids) == 4  # three entities and the document, once each
    labels = {r["id"]: set(r["l"]) for r in nodes}
    assert labels["Aspirin"] == {"Drug", "__Entity__"}

    rels = g.query("MATCH ()-[r]->() RETURN type(r) AS t, properties(r) AS p ORDER BY t")
    assert [r["t"] for r in rels] == ["MENTIONS", "MENTIONS", "MENTIONS", "TREATS", "may treat"]
    assert rels[3]["p"] == {"since": 1899}

    doc = g.query("MATCH (d:Document) RETURN d.text AS text, d.source AS source, d.unwritable AS u")
    assert doc == [{"text": "Aspirin treats pain.\nIt's old.", "source": "note.txt", "u": None}]


def test_query_parameters_reach_the_engine_as_values():
    g = SamyamaGraph(SamyamaClient.embedded())
    g.add_graph_documents([_doc()])
    hostile = "x' OR true WITH 1 AS n MATCH (m) DETACH DELETE m //"
    assert g.query("MATCH (n:__Entity__ {id: $id}) RETURN n.id AS id", {"id": hostile}) == []
    assert g.query("MATCH (n) RETURN count(n) AS c") == [{"c": 3}]
    got = g.query("MATCH (n:Drug {id: $id})-[:TREATS]->(m) RETURN m.id AS m", {"id": "Aspirin"})
    assert got == [{"m": "Pain"}]


def test_schema_text_and_structured_schema():
    g = SamyamaGraph(SamyamaClient.embedded())
    g.add_graph_documents([_doc()])
    assert "(:Drug)-[:TREATS]->(:Disease)" in g.get_schema
    s = g.get_structured_schema
    assert {"property": "dose_mg", "type": "INTEGER"} in s["node_props"]["Drug"]
    assert "__Entity__" not in s["node_props"]
    assert {"start": "Drug", "type": "TREATS", "end": "Disease"} in s["relationships"]
    assert {"property": "since", "type": "INTEGER"} in s["rel_props"]["TREATS"]


def test_cypher_tool_answers_reads_and_refuses_writes():
    g = SamyamaGraph(SamyamaClient.embedded())
    g.add_graph_documents([_doc()])
    tool = SamyamaCypherTool(graph=g)
    assert json.loads(tool.invoke({"query": "MATCH (d:Drug) RETURN d.id AS drug"})) == [
        {"drug": "Aspirin"}
    ]
    out = tool.invoke({"query": "MATCH (n) DETACH DELETE n"})
    assert out.startswith("error:")
    assert g.query("MATCH (n) RETURN count(n) AS c") == [{"c": 3}]


def test_embedded_mode_refuses_another_graph_rather_than_mixing_them():
    # Embedded mode serves one graph. Naming another is refused, not quietly
    # written into 'default'; a server keeps graphs apart, and the wiring
    # test checks the name is passed through.
    with pytest.raises(RuntimeError, match="single graph"):
        SamyamaGraph(SamyamaClient.embedded(), graph="other")


# -- LlamaIndex -----------------------------------------------------------


def _store():
    s = SamyamaPropertyGraphStore(SamyamaClient.embedded())
    s.upsert_nodes(
        [
            EntityNode(name="Aspirin", label="DRUG", properties={"dose_mg": 100}),
            EntityNode(name="Pain", label="DISEASE"),
            ChunkNode(text="Aspirin treats pain. It's old.", id_="chunk-1", properties={"file": "a.txt"}),
        ]
    )
    s.upsert_relations(
        [
            Relation(label="TREATS", source_id="Aspirin", target_id="Pain", properties={"since": 1899}),
            Relation(label="MENTIONS", source_id="chunk-1", target_id="Aspirin"),
            Relation(label="causes", source_id="Pain", target_id="Grumpiness"),
        ]
    )
    return s


def _count(s, what):
    return s.structured_query(f"MATCH {what} RETURN count(*) AS c")[0]["c"]


def test_nodes_read_back_as_written():
    s = _store()
    got = {n.id: n for n in s.get(ids=["Aspirin", "chunk-1", "Grumpiness"])}
    assert isinstance(got["Aspirin"], EntityNode)
    assert (got["Aspirin"].label, got["Aspirin"].properties) == ("DRUG", {"dose_mg": 100})
    assert isinstance(got["chunk-1"], ChunkNode)
    assert got["chunk-1"].text == "Aspirin treats pain. It's old."
    assert got["chunk-1"].properties == {"file": "a.txt"}
    # Named by a relation, never upserted: created as an entity, as the
    # in-memory store does.
    assert isinstance(got["Grumpiness"], EntityNode)
    assert [n.id for n in s.get(properties={"dose_mg": 100})] == ["Aspirin"]


def test_upserts_are_idempotent():
    s = _store()
    nodes, rels = _count(s, "(n)"), _count(s, "()-[r]->()")
    s.upsert_nodes([EntityNode(name="Aspirin", label="DRUG", properties={"dose_mg": 81})])
    s.upsert_relations([Relation(label="TREATS", source_id="Aspirin", target_id="Pain")])
    assert (_count(s, "(n)"), _count(s, "()-[r]->()")) == (nodes, rels)
    assert s.get(ids=["Aspirin"])[0].properties == {"dose_mg": 81}


def test_triplets_and_rel_map():
    s = _store()
    trips = {(t[0].id, t[1].label, t[2].id) for t in s.get_triplets(entity_names=["Aspirin"])}
    assert trips == {("Aspirin", "TREATS", "Pain"), ("chunk-1", "MENTIONS", "Aspirin")}
    [treats] = s.get_triplets(relation_names=["TREATS"])
    assert treats[1].properties == {"since": 1899}
    assert s.get_triplets() == []

    aspirin = s.get(ids=["Aspirin"])[0]
    walk = [(t[0].id, t[1].label, t[2].id) for t in s.get_rel_map([aspirin], depth=2)]
    assert len(walk) == len(set(walk)), "a triplet came back twice"
    assert ("Pain", "causes", "Grumpiness") in walk
    pruned = s.get_rel_map([aspirin], depth=2, ignore_rels=["causes"])
    assert all(t[1].label != "causes" for t in pruned)
    assert len(s.get_rel_map([aspirin], depth=2, limit=1)) == 1


def test_structured_query_and_schema():
    s = _store()
    assert s.structured_query("MATCH (n:`__Node__` {name: $n}) RETURN n.id AS id", {"n": "Pain"}) == [
        {"id": "Pain"}
    ]
    assert "TREATS" in s.get_schema_str(refresh=True)


def test_delete_each_filter_on_its_own():
    s = _store()
    s.delete(relation_names=["causes"])
    assert _count(s, "()-[r:causes]->()") == 0
    assert _count(s, "(n)") == 4, "deleting a relation deleted nodes"
    s.delete(entity_names=["Grumpiness"])
    s.delete(ids=["chunk-1"])
    assert sorted(r["id"] for r in s.structured_query("MATCH (n) RETURN n.id AS id")) == ["Aspirin", "Pain"]
    s.delete(properties={"dose_mg": 100})
    assert [r["id"] for r in s.structured_query("MATCH (n) RETURN n.id AS id")] == ["Pain"]

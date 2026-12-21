"""LlamaIndex integration: Samyama as a property graph store (#1285).

Needs only ``llama-index-core``::

    from llama_index.core import PropertyGraphIndex
    from samyama_integrations.llamaindex import SamyamaPropertyGraphStore

    store = SamyamaPropertyGraphStore()                        # embedded
    store = SamyamaPropertyGraphStore(url="http://localhost:8080")
    index = PropertyGraphIndex.from_documents(docs, property_graph_store=store)

It implements LlamaIndex's ``PropertyGraphStore``: ``upsert_nodes``,
``upsert_relations``, ``get``, ``get_triplets``, ``get_rel_map``, ``delete``,
``structured_query`` (Cypher) and ``get_schema``/``get_schema_str`` for
text-to-Cypher retrievers.

What is stored, so a reader can query it with plain Cypher:

* every node is ``(:__Node__:<label> {id, ...properties})``, merged on ``id``.
  An ``EntityNode`` also has ``name``; a ``ChunkNode`` has ``text``. Two
  bookkeeping properties, ``__kind__`` (``entity`` or ``chunk``) and
  ``__label__`` (the label exactly as given), let a node read back as the
  class and label it was written as;
* every relation is ``(source)-[:<label> {...properties}]->(target)``. A
  relation whose endpoint was never upserted creates it as an ``EntityNode``
  named by its id, as LlamaIndex's in-memory store does.

Not supported: vector queries (``supports_vector_queries`` is ``False``; keep
embeddings in a vector store beside it). Node embeddings are not stored.
"""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from ._cypher import (
    chunked,
    identifier,
    inline_params,
    literal,
    node_labels,
    node_properties,
    rows,
    scalar_properties,
)

try:  # pragma: no cover - which branch runs depends on the environment
    from llama_index.core.graph_stores.types import (
        ChunkNode,
        EntityNode,
        LabelledNode,
        PropertyGraphStore,
        Relation,
        Triplet,
    )
    from llama_index.core.vector_stores.types import VectorStoreQuery
except ImportError as exc:  # pragma: no cover
    raise ImportError(
        "samyama_integrations.llamaindex needs llama-index-core: "
        "pip install 'samyama[llamaindex]'"
    ) from exc

#: The label every node written through this store carries.
NODE_LABEL = "__Node__"
KIND = "__kind__"
LABEL = "__label__"
_BOOKKEEPING = ("id", KIND, LABEL)
_BATCH = 200


def _connect(client: Any, url: Optional[str]) -> Any:
    if client is not None and url is not None:
        raise ValueError("pass a client or a url, not both")
    if client is not None:
        return client
    from samyama import SamyamaClient  # the compiled extension

    return SamyamaClient.connect(url) if url else SamyamaClient.embedded()


class SamyamaPropertyGraphStore(PropertyGraphStore):
    """A Samyama graph as a LlamaIndex ``PropertyGraphStore``.

    Args:
        client: a ``samyama.SamyamaClient`` (or anything with its ``query``).
            Default: an embedded, in-process store.
        url: the HTTP address of a running server, instead of ``client``.
        graph: the graph (tenant) to read and write. Default ``"default"``,
            the only one embedded mode serves; a server serves several.
        schema_token_budget: the size cap passed to ``db.schema.forLLM``.
    """

    supports_structured_queries: bool = True
    supports_vector_queries: bool = False

    def __init__(
        self,
        client: Any = None,
        *,
        url: Optional[str] = None,
        graph: str = "default",
        schema_token_budget: int = 4000,
    ) -> None:
        self._client = _connect(client, url)
        self._graph = graph
        self._budget = int(schema_token_budget)
        self._schema: Optional[str] = None

    @property
    def client(self) -> Any:
        return self._client

    # -- reads ------------------------------------------------------------

    def get(
        self,
        properties: Optional[dict] = None,
        ids: Optional[List[str]] = None,
    ) -> List[LabelledNode]:
        """Nodes with any of *properties* and, if given, one of *ids*."""
        where = []
        if properties:
            where.append(_any_property("n", properties))
        if ids:
            where.append(f"n.id IN {literal(list(ids))}")
        cypher = f"MATCH (n:{identifier(NODE_LABEL)})"
        if where:
            cypher += " WHERE " + " AND ".join(where)
        return [_to_node(r["n"]) for r in self._read(cypher + " RETURN n")]

    def get_triplets(
        self,
        entity_names: Optional[List[str]] = None,
        relation_names: Optional[List[str]] = None,
        properties: Optional[dict] = None,
        ids: Optional[List[str]] = None,
    ) -> List[Triplet]:
        """Triplets matching every filter given; none given returns none, as
        LlamaIndex's in-memory store does."""
        if not (entity_names or relation_names or properties or ids):
            return []
        where = []
        if entity_names:
            names = literal(list(entity_names))
            where.append(f"(s.id IN {names} OR t.id IN {names})")
        if relation_names:
            where.append(f"type(r) IN {literal(list(relation_names))}")
        if properties:
            where.append(
                "("
                + " OR ".join(_any_property(v, properties) for v in ("s", "r", "t"))
                + ")"
            )
        if ids:
            idl = literal(list(ids))
            where.append(f"(s.id IN {idl} OR t.id IN {idl})")
        node = identifier(NODE_LABEL)
        out = self._read(
            f"MATCH (s:{node})-[r]->(t:{node}) WHERE {' AND '.join(where)} "
            "RETURN s, type(r) AS rt, properties(r) AS rp, t"
        )
        return [_to_triplet(r) for r in out]

    def get_rel_map(
        self,
        graph_nodes: List[LabelledNode],
        depth: int = 2,
        limit: int = 30,
        ignore_rels: Optional[List[str]] = None,
    ) -> List[Triplet]:
        """Triplets out of *graph_nodes*, then out of their targets, to
        *depth* hops: the in-memory store's walk, run against the graph, except
        that each triplet is returned once (the in-memory walk can repeat the
        first hop's)."""
        triplets: List[Triplet] = []
        seen = set()
        frontier = self.get_triplets(ids=[n.id for n in graph_nodes])
        level = 0
        while frontier and level < depth:
            fresh = []
            for t in frontier:
                if _key(t) not in seen:
                    seen.add(_key(t))
                    fresh.append(t)
            triplets.extend(fresh)
            frontier = self.get_triplets(entity_names=[t[2].id for t in fresh]) if fresh else []
            level += 1
        ignore = set(ignore_rels or [])
        return [t for t in triplets if t[1].label not in ignore][:limit]

    def structured_query(
        self, query: str, param_map: Optional[Dict[str, Any]] = None
    ) -> Any:
        """Run Cypher; one dict per row. ``$name`` parameters are inlined as
        literals (the client sends no parameter map)."""
        return rows(
            self._client.query(inline_params(query, param_map or {}), graph=self._graph)
        )

    def vector_query(
        self, query: VectorStoreQuery, **kwargs: Any
    ) -> Tuple[List[LabelledNode], List[float]]:
        raise NotImplementedError(
            "SamyamaPropertyGraphStore does not answer vector queries "
            "(supports_vector_queries is False); pass a vector store to the index"
        )

    def get_schema(self, refresh: bool = False) -> str:
        """The schema as text for a prompt: the engine's ``db.schema.forLLM``."""
        if self._schema is None or refresh:
            out = self._read(
                f"CALL db.schema.forLLM({self._budget}) YIELD schema RETURN schema"
            )
            self._schema = out[0]["schema"] if out else ""
        return self._schema

    def get_schema_str(self, refresh: bool = False) -> str:
        return self.get_schema(refresh=refresh)

    # -- writes -----------------------------------------------------------

    def upsert_nodes(self, nodes: Sequence[LabelledNode]) -> None:
        by_label: Dict[str, List[Dict[str, Any]]] = {}
        for node in nodes:
            props = scalar_properties(dict(node.properties or {}))
            for k in _BOOKKEEPING:
                props.pop(k, None)
            if isinstance(node, ChunkNode):
                props[KIND] = "chunk"
                props["text"] = node.text
            else:
                props[KIND] = "entity"
                props["name"] = getattr(node, "name", None) or node.id
            props[LABEL] = node.label
            by_label.setdefault(node.label, []).append({"id": node.id, "props": props})
        for label, batch in by_label.items():
            for part in chunked(batch, _BATCH):
                self._write(
                    f"UNWIND {literal(list(part))} AS row "
                    f"MERGE (n:{identifier(NODE_LABEL)} {{id: row.id}}) "
                    f"SET n += row.props, n:{identifier(label)}"
                )
        self._schema = None

    def upsert_relations(self, relations: List[Relation]) -> None:
        node = identifier(NODE_LABEL)
        ends = sorted({r.source_id for r in relations} | {r.target_id for r in relations})
        for part in chunked(ends, _BATCH):
            self._write(
                f"UNWIND {literal(list(part))} AS nid "
                f"MERGE (n:{node} {{id: nid}}) "
                f"ON CREATE SET n.{identifier(KIND)} = 'entity', n.name = nid, "
                f"n.{identifier(LABEL)} = 'entity'"
            )
        by_label: Dict[str, List[Dict[str, Any]]] = {}
        for rel in relations:
            by_label.setdefault(rel.label, []).append(
                {
                    "s": rel.source_id,
                    "t": rel.target_id,
                    "props": scalar_properties(dict(rel.properties or {})),
                }
            )
        for label, batch in by_label.items():
            for part in chunked(batch, _BATCH):
                self._write(
                    f"UNWIND {literal(list(part))} AS row "
                    f"MATCH (s:{node} {{id: row.s}}), (t:{node} {{id: row.t}}) "
                    f"MERGE (s)-[r:{identifier(label)}]->(t) SET r += row.props"
                )
        self._schema = None

    def delete(
        self,
        entity_names: Optional[List[str]] = None,
        relation_names: Optional[List[str]] = None,
        properties: Optional[dict] = None,
        ids: Optional[List[str]] = None,
    ) -> None:
        """Delete entities by name, nodes by id, relations by label, and nodes
        having every one of *properties*; each filter on its own.

        This follows LlamaIndex's Neo4j store. The in-memory store instead
        deletes **every** node when called with only *entity_names* or
        *relation_names* (its node filter receives neither), which is not a
        behaviour to reproduce against a database.
        """
        node = identifier(NODE_LABEL)
        if entity_names:
            self._write(
                f"MATCH (n:{node}) WHERE n.name IN {literal(list(entity_names))} "
                "DETACH DELETE n"
            )
        if ids:
            self._write(
                f"MATCH (n:{node}) WHERE n.id IN {literal(list(ids))} DETACH DELETE n"
            )
        if relation_names:
            for label in relation_names:
                self._write(f"MATCH ()-[r:{identifier(label)}]->() DELETE r")
        if properties:
            cond = " AND ".join(
                f"n.{identifier(k)} = {literal(v)}" for k, v in properties.items()
            )
            self._write(f"MATCH (n:{node}) WHERE {cond} DETACH DELETE n")
        self._schema = None

    # -- plumbing ---------------------------------------------------------

    def _read(self, cypher: str) -> List[Dict[str, Any]]:
        return rows(self._client.query(cypher, graph=self._graph))

    def _write(self, cypher: str) -> None:
        self._client.query(cypher, graph=self._graph)


def _any_property(var: str, properties: Mapping[str, Any]) -> str:
    """True when *var* has any one of *properties* -- the in-memory store's
    ``any(...)`` filter."""
    return "(" + " OR ".join(
        f"{var}.{identifier(k)} = {literal(v)}" for k, v in properties.items()
    ) + ")"


def _to_node(value: Any) -> LabelledNode:
    props = node_properties(value)
    node_id = props.pop("id", None)
    kind = props.pop(KIND, "entity")
    label = props.pop(LABEL, None)
    if label is None:  # written by something else: the first non-base label
        label = next((l for l in node_labels(value) if l != NODE_LABEL), "entity")
    if kind == "chunk":
        text = props.pop("text", "")
        return ChunkNode(text=text, id_=node_id, label=label, properties=props)
    name = props.pop("name", None) or node_id
    return EntityNode(name=str(name), label=label, properties=props)


def _to_triplet(row: Mapping[str, Any]) -> Triplet:
    source = _to_node(row["s"])
    target = _to_node(row["t"])
    rel = Relation(
        label=row["rt"],
        source_id=source.id,
        target_id=target.id,
        properties=dict(row.get("rp") or {}),
    )
    return (source, rel, target)


def _key(t: Triplet) -> Tuple[str, str, str]:
    return (t[0].id, t[1].label, t[2].id)

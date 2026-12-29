"""LangChain integration: Samyama as a graph store and as an agent tool (#1285).

Two pieces, needing only ``langchain-core``::

    from samyama_integrations.langchain import SamyamaGraph, SamyamaCypherTool

    graph = SamyamaGraph()                          # embedded, in-process
    graph = SamyamaGraph(url="http://localhost:8080")  # a running server

    graph.add_graph_documents(docs, include_source=True)  # LLMGraphTransformer output
    print(graph.get_schema)                         # what a Cypher-writing prompt needs
    graph.query("MATCH (n:Person {name: $name}) RETURN n", {"name": "Ada"})

    tool = SamyamaCypherTool(graph=graph)           # read-only Cypher for an agent

``SamyamaGraph`` has the methods and properties of LangChain's ``GraphStore``
(``query``, ``get_schema``, ``get_structured_schema``, ``refresh_schema``,
``add_graph_documents``), so chains written against that interface -- a
Cypher QA chain, ``LLMGraphTransformer`` output -- take it in place of
``Neo4jGraph``. It does not import ``langchain_community``: that package is
being retired upstream, and the interface is duck-typed by the chains that use
it.

What is stored, so a reader can query it with plain Cypher:

* every extracted node is ``(:__Entity__:<type> {id: <node.id>, ...properties})``,
  merged on ``id``; ``__Entity__`` is the label all of them share, as in
  LangChain's Neo4j integration (``baseEntityLabel``);
* every relationship is ``(source)-[:<type> {...properties}]->(target)``,
  merged on its endpoints and type;
* with ``include_source=True``, the source document is
  ``(:Document {id, text, ...metadata})`` with ``-[:MENTIONS]->`` to each node
  extracted from it.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Type

from ._cypher import (
    chunked,
    identifier,
    inline_params,
    literal,
    node_properties,
    rows,
    scalar_properties,
    type_name,
)

try:  # pragma: no cover - which branch runs depends on the environment
    from langchain_core.tools import BaseTool
    from pydantic import BaseModel, ConfigDict, Field
except ImportError as exc:  # pragma: no cover
    raise ImportError(
        "samyama_integrations.langchain needs langchain-core: "
        "pip install 'samyama[langchain]'"
    ) from exc

#: The label every extracted entity carries, beside its own type.
ENTITY_LABEL = "__Entity__"
#: The label of a source document stored with ``include_source=True``.
DOCUMENT_LABEL = "Document"
#: The relationship from a source document to what was extracted from it.
MENTIONS = "MENTIONS"

#: Nodes or relationships per write statement.
_BATCH = 200
#: How many nodes per label, and relationships per type, the structured
#: schema reads to find property names and types.
_SAMPLE = 100


def _connect(client: Any, url: Optional[str]) -> Any:
    if client is not None and url is not None:
        raise ValueError("pass a client or a url, not both")
    if client is not None:
        return client
    from samyama import SamyamaClient  # the compiled extension

    return SamyamaClient.connect(url) if url else SamyamaClient.embedded()


class SamyamaGraph:
    """A Samyama graph with LangChain's ``GraphStore`` interface.

    Args:
        client: a ``samyama.SamyamaClient`` (or anything with its ``query``).
            Default: an embedded, in-process store.
        url: the HTTP address of a running server, instead of ``client``.
        graph: the graph (tenant) to read and write. Default ``"default"``,
            the only one embedded mode serves; a server serves several.
        refresh_schema: read the schema now, as ``Neo4jGraph`` does.
        schema_token_budget: the size cap passed to ``db.schema.forLLM``.
    """

    def __init__(
        self,
        client: Any = None,
        *,
        url: Optional[str] = None,
        graph: str = "default",
        refresh_schema: bool = True,
        schema_token_budget: int = 4000,
    ) -> None:
        self._client = _connect(client, url)
        self._graph = graph
        self._budget = int(schema_token_budget)
        self.schema: str = ""
        self.structured_schema: Dict[str, Any] = {}
        if refresh_schema:
            self.refresh_schema()

    @property
    def client(self) -> Any:
        return self._client

    # -- GraphStore -------------------------------------------------------

    def query(self, query: str, params: Optional[dict] = None) -> List[Dict[str, Any]]:
        """Run Cypher; one dict per row. ``$name`` parameters are inlined as
        literals (the client sends no parameter map)."""
        result = self._client.query(inline_params(query, params or {}), graph=self._graph)
        return rows(result)

    @property
    def get_schema(self) -> str:
        """The schema as text for a prompt: the engine's ``db.schema.forLLM``."""
        return self.schema

    @property
    def get_structured_schema(self) -> Dict[str, Any]:
        """``node_props``, ``rel_props``, ``relationships`` and ``metadata``,
        shaped as ``Neo4jGraph`` returns them."""
        return self.structured_schema

    def refresh_schema(self) -> None:
        text = self.query(
            f"CALL db.schema.forLLM({self._budget}) YIELD schema, complete "
            "RETURN schema, complete"
        )
        self.schema = text[0]["schema"] if text else ""
        complete = bool(text[0].get("complete")) if text else True

        labels = [r["label"] for r in self.query("CALL db.labels() YIELD label RETURN label")]
        types = [
            r["relationshipType"]
            for r in self.query(
                "CALL db.relationshipTypes() YIELD relationshipType RETURN relationshipType"
            )
        ]

        # The label every entity shares says nothing a prompt can use and
        # doubles every pattern, so it is left out, as LangChain's Neo4j
        # integration leaves out its baseEntityLabel.
        labels = [l for l in labels if l != ENTITY_LABEL]
        node_props: Dict[str, List[Dict[str, str]]] = {}
        for label in labels:
            sample = self.query(
                f"MATCH (n:{identifier(label)}) WITH n LIMIT {_SAMPLE} "
                "RETURN properties(n) AS p"
            )
            node_props[label] = _property_types(r["p"] for r in sample)

        rel_props: Dict[str, List[Dict[str, str]]] = {}
        patterns: Dict[tuple, None] = {}
        for rtype in types:
            sample = self.query(
                f"MATCH (a)-[r:{identifier(rtype)}]->(b) WITH a, r, b LIMIT {_SAMPLE} "
                "RETURN labels(a) AS s, properties(r) AS p, labels(b) AS e"
            )
            rel_props[rtype] = _property_types(r["p"] for r in sample)
            for r in sample:
                for s in r["s"] or []:
                    for e in r["e"] or []:
                        if ENTITY_LABEL not in (s, e):
                            patterns[(s, rtype, e)] = None

        self.structured_schema = {
            "node_props": node_props,
            "rel_props": rel_props,
            "relationships": [
                {"start": s, "type": t, "end": e} for (s, t, e) in patterns
            ],
            "metadata": {
                "constraint": [],
                "index": [],
                # Properties and patterns come from up to _SAMPLE of each
                # label and type; the text schema says whether it was cut.
                "sampled_per_label_or_type": _SAMPLE,
                "text_schema_complete": complete,
            },
        }

    def add_graph_documents(
        self,
        graph_documents: Sequence[Any],
        include_source: bool = False,
    ) -> None:
        """Store ``GraphDocument``s, e.g. ``LLMGraphTransformer`` output.

        Duck-typed: each document needs ``nodes`` (``id``, ``type``,
        ``properties``), ``relationships`` (``source``, ``target``, ``type``,
        ``properties``) and, for ``include_source``, ``source`` (a LangChain
        ``Document``). Merging on ids makes a repeated call idempotent.
        """
        for doc in graph_documents:
            nodes = list(getattr(doc, "nodes", None) or [])
            rels = list(getattr(doc, "relationships", None) or [])
            # A relationship may name a node the document did not list.
            for rel in rels:
                nodes.append(rel.source)
                nodes.append(rel.target)
            self._merge_nodes(nodes)
            self._merge_relationships(rels)
            if include_source and getattr(doc, "source", None) is not None:
                self._merge_source(doc.source, nodes)
        self.refresh_schema()

    # -- writes -----------------------------------------------------------

    def _merge_nodes(self, nodes: Iterable[Any]) -> None:
        by_type: Dict[str, Dict[str, Dict[str, Any]]] = {}
        for node in nodes:
            node_id = _id(node.id)
            props = scalar_properties(dict(getattr(node, "properties", None) or {}))
            props.pop("id", None)
            kind = getattr(node, "type", None) or ENTITY_LABEL
            merged = by_type.setdefault(kind, {}).setdefault(node_id, {})
            merged.update(props)
        for kind, members in by_type.items():
            extra = "" if kind == ENTITY_LABEL else f", n:{identifier(kind)}"
            batch = [{"id": i, "props": p} for i, p in members.items()]
            for part in chunked(batch, _BATCH):
                self._write(
                    f"UNWIND {literal(list(part))} AS row "
                    f"MERGE (n:{identifier(ENTITY_LABEL)} {{id: row.id}}) "
                    f"SET n += row.props{extra}"
                )

    def _merge_relationships(self, rels: Iterable[Any]) -> None:
        by_type: Dict[str, List[Dict[str, Any]]] = {}
        for rel in rels:
            by_type.setdefault(rel.type, []).append(
                {
                    "s": _id(rel.source.id),
                    "t": _id(rel.target.id),
                    "props": scalar_properties(dict(getattr(rel, "properties", None) or {})),
                }
            )
        ent = identifier(ENTITY_LABEL)
        for rtype, batch in by_type.items():
            for part in chunked(batch, _BATCH):
                self._write(
                    f"UNWIND {literal(list(part))} AS row "
                    f"MATCH (s:{ent} {{id: row.s}}), (t:{ent} {{id: row.t}}) "
                    f"MERGE (s)-[r:{identifier(rtype)}]->(t) SET r += row.props"
                )

    def _merge_source(self, source: Any, nodes: Iterable[Any]) -> None:
        text = getattr(source, "page_content", "") or ""
        metadata = scalar_properties(dict(getattr(source, "metadata", None) or {}))
        doc_id = getattr(source, "id", None) or metadata.get("id") or _text_id(text)
        metadata.pop("id", None)
        metadata.pop("text", None)
        doc = identifier(DOCUMENT_LABEL)
        self._write(
            f"MERGE (d:{doc} {{id: {literal(_id(doc_id))}}}) "
            f"SET d.text = {literal(text)}, d += {literal(metadata)}"
        )
        ids = sorted({_id(n.id) for n in nodes})
        for part in chunked(ids, _BATCH):
            self._write(
                f"MATCH (d:{doc} {{id: {literal(_id(doc_id))}}}) "
                f"UNWIND {literal(list(part))} AS nid "
                f"MATCH (n:{identifier(ENTITY_LABEL)} {{id: nid}}) "
                f"MERGE (d)-[:{identifier(MENTIONS)}]->(n)"
            )

    def _write(self, cypher: str) -> None:
        self._client.query(cypher, graph=self._graph)


def _id(value: Any) -> str:
    """Node ids are stored as strings, so ``1`` and ``"1"`` are one node --
    as they are to LangChain, which types ``Node.id`` as a string."""
    return value if isinstance(value, str) else json.dumps(value, sort_keys=True)


def _text_id(text: str) -> str:
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def _property_types(samples: Iterable[Any]) -> List[Dict[str, str]]:
    seen: Dict[str, str] = {}
    for props in samples:
        for k, v in node_properties(props).items():
            if v is not None and k not in seen:
                seen[k] = type_name(v)
    return [{"property": k, "type": t} for k, t in sorted(seen.items())]


class _CypherInput(BaseModel):
    query: str = Field(description="A read-only Cypher query.")


class SamyamaCypherTool(BaseTool):
    """Read-only Cypher for an agent.

    The query runs through the client's ``query_readonly``, which the engine
    refuses to turn into a write, so a model that writes ``DELETE`` gets an
    error back rather than an emptier graph. The tool's description carries
    the graph's schema, which is what lets a model write a query that matches.
    """

    name: str = "samyama_cypher"
    description: str = ""
    args_schema: Type[BaseModel] = _CypherInput
    graph: Any = None
    max_rows: int = 50

    model_config = ConfigDict(arbitrary_types_allowed=True)

    def __init__(self, graph: SamyamaGraph, **kwargs: Any) -> None:
        if not kwargs.get("description"):
            kwargs["description"] = (
                "Answer a question from the Samyama graph by running one read-only "
                "Cypher query. Returns up to the first rows as JSON. Schema:\n"
                + (graph.get_schema or "(empty graph)")
            )
        super().__init__(graph=graph, **kwargs)

    def _run(self, query: str, run_manager: Any = None) -> str:
        client = self.graph.client
        reader = getattr(client, "query_readonly", None)
        if reader is None:
            raise RuntimeError("this client has no query_readonly; refusing to run model-written Cypher")
        try:
            result = reader(query, graph=self.graph._graph)
        except Exception as exc:  # the model should see why, and try again
            return f"error: {exc}"
        out = rows(result)
        more = len(out) - self.max_rows
        body = json.dumps(out[: self.max_rows], default=str)
        return body if more <= 0 else f"{body}\n({more} more rows not shown)"

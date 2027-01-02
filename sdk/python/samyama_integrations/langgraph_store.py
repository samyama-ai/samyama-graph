"""LangGraph long-term memory kept in Samyama Smriti (#2134, Smriti Phase 6).

``SamyamaStore`` implements LangGraph's ``BaseStore``, the cross-thread memory
a graph reads and writes through ``store.put`` / ``store.get`` /
``store.search``::

    import samyama
    from samyama_integrations.langgraph_store import SamyamaStore

    client = samyama.SamyamaClient.embedded()      # or SamyamaClient.connect(url)
    store = SamyamaStore(client)
    graph = builder.compile(store=store)

    store.put(("users", "u1", "memories"), "m1", {"text": "prefers dark mode"})
    store.search(("users", "u1"), query="dark mode")

What is stored, so it can be read with plain Cypher:

* every item is one ``:AgentEpisode``, written by ``agent.memory.remember``
  (#2099) in the store's session (``session_id``, default
  ``langgraph-store``). Its ``content`` is the item's searchable text, so
  ``agent.memory.recall`` finds it as it finds any other episode;
* on the same node, the item itself: ``store_namespace`` (the namespace as a
  list of strings), ``store_ns`` (the same, JSON-encoded, for exact lookups),
  ``store_key``, ``store_value`` (the value, JSON-encoded, so it reads back
  exactly as it was put), ``store_created_at`` and ``store_updated_at``
  (epoch milliseconds).

``AgentEpisode`` is agent memory (#2242): left out of a default export, since
an item can hold a user's data, and kept in one written with
``export_snapshot(path, include_agent_memory=True)``.

Put replaces: the old episode is deleted and a new one written, keeping the
item's ``created_at``. Delete removes the episode.

Search:

* with no ``query``, the items under the namespace prefix that pass
  ``filter``, newest first;
* with a ``query``, ``agent.memory.recall`` scores the items: the share of the
  query's words in the item's text and, when the store has an ``index`` with
  embeddings, the cosine between the query's embedding and the item's,
  averaged. Scored items come first, best first, with their ``score``; items
  that match neither follow without one, as in LangGraph's in-memory store.
  ``recall`` returns at most 1,000 nodes, so a query over more matching items
  than that scores the best 1,000.

``filter`` follows LangGraph's in-memory store: equality on a value's keys,
nested maps, and ``$eq``, ``$ne``, ``$gt``, ``$gte``, ``$lt``, ``$lte``.

With ``index={"embed": ..., "dims": ..., "fields": [...]}`` each item's text is
the text at those fields (default ``["$"]``, the whole value), embedded once
and kept as the episode's ``embedding``. ``index=False`` on a put stores the
item without an embedding. Without ``index``, the text is the value's strings
and numbers, and search scores words only.

TTL is not supported (``supports_ttl`` is ``False``).

The client binds no parameters, so every value written into a statement goes
through ``_cypher.literal`` -- the escaping every adapter here uses -- and
cannot change the statement.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from typing import Any, Iterable, Optional

from ._cypher import literal, rows

try:  # pragma: no cover - which branch runs depends on the environment
    from langgraph.store.base import (
        BaseStore,
        GetOp,
        IndexConfig,
        Item,
        ListNamespacesOp,
        MatchCondition,
        Op,
        PutOp,
        Result,
        SearchItem,
        SearchOp,
        ensure_embeddings,
        get_text_at_path,
        tokenize_path,
    )
except ImportError as exc:  # pragma: no cover
    raise ImportError(
        "samyama_integrations.langgraph_store needs langgraph: "
        "pip install 'samyama[langgraph]'"
    ) from exc

__all__ = ["SamyamaStore", "EPISODE_LABEL", "DEFAULT_SESSION"]

#: The label every item is stored under: the episode ``remember`` writes.
EPISODE_LABEL = "AgentEpisode"
#: The session the store's episodes are remembered in, unless given.
DEFAULT_SESSION = "langgraph-store"
#: The most nodes ``agent.memory.recall`` returns.
_RECALL_K = 1000

_ITEM_FIELDS = (
    "e.store_namespace AS ns, e.store_key AS key, e.store_value AS value, "
    "e.store_created_at AS created, e.store_updated_at AS updated"
)


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def _time(ms: Any) -> datetime:
    return datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc)


def _ns_key(namespace: tuple[str, ...]) -> str:
    """A namespace as one string, for exact matches: its JSON list."""
    return json.dumps(list(namespace), ensure_ascii=False)


def _leaf_text(value: Any) -> list[str]:
    """The strings and numbers in *value*, depth first."""
    if isinstance(value, bool) or value is None:
        return []
    if isinstance(value, (str, int, float)):
        return [str(value)]
    if isinstance(value, dict):
        return [t for v in value.values() for t in _leaf_text(v)]
    if isinstance(value, (list, tuple)):
        return [t for v in value for t in _leaf_text(v)]
    return []


def _compare(item_value: Any, filter_value: Any) -> bool:
    """LangGraph's filter semantics (as its in-memory store applies them)."""
    if isinstance(filter_value, dict):
        if any(k.startswith("$") for k in filter_value):
            return all(_operator(item_value, k, v) for k, v in filter_value.items())
        if not isinstance(item_value, dict):
            return False
        return all(_compare(item_value.get(k), v) for k, v in filter_value.items())
    if isinstance(filter_value, (list, tuple)):
        return (
            isinstance(item_value, (list, tuple))
            and len(item_value) == len(filter_value)
            and all(_compare(i, f) for i, f in zip(item_value, filter_value))
        )
    return item_value == filter_value


def _operator(value: Any, op: str, operand: Any) -> bool:
    if op == "$eq":
        return value == operand
    if op == "$ne":
        return value != operand
    if op in ("$gt", "$gte", "$lt", "$lte"):
        if value is None:
            return False
        a, b = float(value), float(operand)
        return {"$gt": a > b, "$gte": a >= b, "$lt": a < b, "$lte": a <= b}[op]
    raise ValueError(f"unsupported filter operator: {op}")


def _matches(condition: MatchCondition, namespace: tuple[str, ...]) -> bool:
    path = tuple(condition.path)
    if len(namespace) < len(path):
        return False
    if condition.match_type == "prefix":
        pairs = zip(namespace, path)
    elif condition.match_type == "suffix":
        pairs = zip(reversed(namespace), reversed(path))
    else:
        raise ValueError(f"unsupported match type: {condition.match_type}")
    return all(p == "*" or n == p for n, p in pairs)


class SamyamaStore(BaseStore):
    """LangGraph's ``BaseStore`` over Smriti episodic memory.

    Args:
        client: a ``samyama.SamyamaClient``, embedded or remote.
        graph: the graph (tenant) to read and write. Default ``"default"``.
        session_id: the Smriti session the items are remembered in.
        index: LangGraph's ``IndexConfig`` (``embed``, ``dims``, ``fields``)
            to embed each item's text for search. Default: words only.
    """

    supports_ttl: bool = False

    def __init__(
        self,
        client: Any,
        *,
        graph: str = "default",
        session_id: str = DEFAULT_SESSION,
        index: Optional[IndexConfig] = None,
    ) -> None:
        if not isinstance(session_id, str) or not session_id:
            raise ValueError("session_id must be a non-empty string")
        self.client = client
        self.graph = graph
        self.session_id = session_id
        self.index_config = None
        self.embeddings = None
        self._fields: list[tuple[str, list]] = []
        if index:
            self.index_config = dict(index)
            self.embeddings = ensure_embeddings(index.get("embed"))
            fields = index.get("fields") or ["$"]
            self._fields = [(f, tokenize_path(f)) for f in fields]
        # Items are looked up by namespace and key; an index keeps that from
        # reading every episode. One that already exists is not an error.
        for prop in ("store_ns", "store_key"):
            try:
                self._q(f"CREATE INDEX ON :{EPISODE_LABEL}({prop})")
            except Exception:  # noqa: BLE001 -- already there, or refused remotely
                pass

    # ----------------------------------------------------------- internals --

    def _q(self, cypher: str) -> Any:
        return self.client.query(cypher, self.graph)

    def _rows(self, cypher: str) -> list[dict[str, Any]]:
        return rows(self._q(cypher))

    def _mine(self, var: str = "e") -> str:
        """The condition that an episode is one of this store's items."""
        return (
            f"{var}.session_id = {literal(self.session_id)} "
            f"AND {var}.store_key IS NOT NULL"
        )

    @staticmethod
    def _item(r: dict[str, Any], score: Optional[float] = None, search: bool = False) -> Item:
        kwargs = dict(
            namespace=tuple(r["ns"]),
            key=r["key"],
            value=json.loads(r["value"]),
            created_at=_time(r["created"]),
            updated_at=_time(r["updated"]),
        )
        if search:
            return SearchItem(score=score, **kwargs)
        return Item(**kwargs)

    def _get(self, namespace: tuple[str, ...], key: str) -> Optional[Item]:
        found = self._rows(
            f"MATCH (e:{EPISODE_LABEL}) WHERE e.store_ns = {literal(_ns_key(namespace))} "
            f"AND e.store_key = {literal(key)} AND {self._mine()} RETURN {_ITEM_FIELDS}"
        )
        if not found:
            return None
        # A put deletes before it writes, so there is one; if a crash between
        # the two left two, the newest is the item.
        return self._item(max(found, key=lambda r: r["updated"]))

    def _under(self, prefix: tuple[str, ...]) -> list[dict[str, Any]]:
        """Every item whose namespace starts with *prefix*."""
        where = self._mine()
        for i, part in enumerate(prefix):
            where += f" AND e.store_namespace[{i}] = {literal(part)}"
        # A namespace shorter than the prefix has no element at the missing
        # positions: the list index reads null, and null = part is not true.
        return self._rows(
            f"MATCH (e:{EPISODE_LABEL}) WHERE {where} RETURN id(e) AS id, {_ITEM_FIELDS}"
        )

    def _text(self, value: dict[str, Any], index: Any) -> tuple[str, Optional[list[str]]]:
        """The item's searchable text, and the texts to embed (or ``None``)."""
        if not self.embeddings or index is False:
            return " ".join(_leaf_text(value)), None
        if index is None:
            fields = self._fields
        else:
            fields = [(f, tokenize_path(f)) for f in index]
        texts: list[str] = []
        for _, tokens in fields:
            texts.extend(get_text_at_path(value, tokens))
        texts = [t for t in texts if t]
        return " ".join(texts) or " ".join(_leaf_text(value)), (texts or None)

    def _put(self, op: PutOp, embedding: Optional[list[float]]) -> None:
        ns_key = _ns_key(op.namespace)
        old = self._rows(
            f"MATCH (e:{EPISODE_LABEL}) WHERE e.store_ns = {literal(ns_key)} "
            f"AND e.store_key = {literal(op.key)} AND {self._mine()} "
            "RETURN e.store_created_at AS created"
        )
        self._q(
            f"MATCH (e:{EPISODE_LABEL}) WHERE e.store_ns = {literal(ns_key)} "
            f"AND e.store_key = {literal(op.key)} AND {self._mine()} DETACH DELETE e"
        )
        if op.value is None:
            return
        now = _now_ms()
        created = min((r["created"] for r in old), default=now)
        text, _ = self._text(op.value, op.index)
        episode = {"content": text, "observed_at": now}
        vector = "null" if embedding is None else literal([float(x) for x in embedding])
        self._q(
            "CALL agent.memory.remember("
            f"{literal(self.session_id)}, {literal(episode)}, [], [], {vector}) "
            f"YIELD episode_id MATCH (e:{EPISODE_LABEL}) WHERE id(e) = episode_id "
            f"SET e.store_namespace = {literal(list(op.namespace))}, "
            f"e.store_ns = {literal(ns_key)}, e.store_key = {literal(op.key)}, "
            f"e.store_value = {literal(json.dumps(op.value, ensure_ascii=False))}, "
            f"e.store_created_at = {created}, e.store_updated_at = {now}"
        )

    def _search(self, op: SearchOp, query_vector: Optional[list[float]]) -> list[SearchItem]:
        candidates = self._under(tuple(op.namespace_prefix))
        if op.filter:
            candidates = [
                r for r in candidates
                if all(_compare(json.loads(r["value"]).get(k), v) for k, v in op.filter.items())
            ]
        candidates.sort(key=lambda r: (r["updated"], r["key"]), reverse=True)
        scores: dict[Any, float] = {}
        if op.query and candidates:
            vector = "null" if query_vector is None else literal([float(x) for x in query_vector])
            recalled = self._rows(
                "CALL agent.memory.recall("
                f"{literal(op.query)}, {vector}, [{literal(self.session_id)}], null, "
                f"{_RECALL_K}, 0) YIELD node, score RETURN id(node) AS id, score"
            )
            scores = {r["id"]: float(r["score"]) for r in recalled}
            scored = sorted(
                (r for r in candidates if r["id"] in scores),
                key=lambda r: scores[r["id"]],
                reverse=True,
            )
            candidates = scored + [r for r in candidates if r["id"] not in scores]
        page = candidates[op.offset : op.offset + op.limit]
        return [self._item(r, scores.get(r["id"]), search=True) for r in page]

    def _list_namespaces(self, op: ListNamespacesOp) -> list[tuple[str, ...]]:
        found = self._rows(
            f"MATCH (e:{EPISODE_LABEL}) WHERE {self._mine()} "
            "RETURN DISTINCT e.store_namespace AS ns"
        )
        namespaces = {tuple(r["ns"]) for r in found}
        if op.match_conditions:
            namespaces = {
                ns for ns in namespaces
                if all(_matches(c, ns) for c in op.match_conditions)
            }
        if op.max_depth is not None:
            namespaces = {ns[: op.max_depth] for ns in namespaces}
        return sorted(namespaces)[op.offset : op.offset + op.limit]

    def _plan(self, ops: list[Op]) -> tuple[list[str], list[str]]:
        """The texts to embed for the puts, and the queries to embed."""
        if not self.embeddings:
            return [], []
        docs, queries = [], []
        for op in ops:
            if isinstance(op, PutOp) and op.value is not None:
                _, texts = self._text(op.value, op.index)
                if texts:
                    docs.append(" ".join(texts))
            elif isinstance(op, SearchOp) and op.query:
                queries.append(op.query)
        return docs, sorted(set(queries))

    def _run(
        self,
        ops: list[Op],
        doc_vectors: dict[str, list[float]],
        query_vectors: dict[str, list[float]],
    ) -> list[Result]:
        results: list[Result] = []
        for op in ops:
            if isinstance(op, GetOp):
                results.append(self._get(tuple(op.namespace), op.key))
            elif isinstance(op, SearchOp):
                results.append(self._search(op, query_vectors.get(op.query or "")))
            elif isinstance(op, ListNamespacesOp):
                results.append(self._list_namespaces(op))
            elif isinstance(op, PutOp):
                vector = None
                if self.embeddings and op.value is not None:
                    _, texts = self._text(op.value, op.index)
                    if texts:
                        vector = doc_vectors.get(" ".join(texts))
                self._put(op, vector)
                results.append(None)
            else:
                raise ValueError(f"unknown operation type: {type(op)}")
        return results

    # ------------------------------------------------------------- the API --

    def batch(self, ops: Iterable[Op]) -> list[Result]:
        """Run *ops* in order; each sees the ones before it."""
        ops = list(ops)
        docs, queries = self._plan(ops)
        doc_vectors: dict[str, list[float]] = {}
        query_vectors: dict[str, list[float]] = {}
        if docs:
            unique = sorted(set(docs))
            doc_vectors = dict(zip(unique, self.embeddings.embed_documents(unique)))
        for q in queries:
            query_vectors[q] = self.embeddings.embed_query(q)
        return self._run(ops, doc_vectors, query_vectors)

    async def abatch(self, ops: Iterable[Op]) -> list[Result]:
        """``batch``, with the embedding calls awaited and the queries run in
        a worker thread, since the client is synchronous."""
        ops = list(ops)
        docs, queries = self._plan(ops)
        doc_vectors: dict[str, list[float]] = {}
        query_vectors: dict[str, list[float]] = {}
        if docs:
            unique = sorted(set(docs))
            doc_vectors = dict(zip(unique, await self.embeddings.aembed_documents(unique)))
        for q in queries:
            query_vectors[q] = await self.embeddings.aembed_query(q)
        return await asyncio.to_thread(self._run, ops, doc_vectors, query_vectors)

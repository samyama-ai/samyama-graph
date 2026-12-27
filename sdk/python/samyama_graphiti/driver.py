# Copyright 2026 Samyama Graph Database Team
# SPDX-License-Identifier: Apache-2.0
"""Apache-2.0 Samyama GraphDriver & GraphDriverSession for ``graphiti-core`` (#2657).

Bridges Zep's ``graphiti-core`` bi-temporal agent memory interface directly to
Samyama's pure-Rust OpenCypher engine, HNSW cosine vector index, and native BM25
full-text search — in both remote multi-tenant server mode and zero-server
in-process ``SamyamaClient.embedded()`` mode with portable ``.sgsnap`` snapshots.

``samyama-graph`` core crates remain 100% pure Rust with zero dependency on
Graphiti. When ``graphiti-core`` is installed (`pip install 'samyama[graphiti]'`),
:class:`SamyamaDriver` and :class:`SamyamaDriverSession` subclass
``graphiti_core.driver.driver.GraphDriver`` and ``GraphDriverSession`` directly;
when ``graphiti-core`` is absent, compatible ABC shims expose the identical
async driver, episodic ingestion, entity deduplication, bi-temporal contradiction
invalidation, and hybrid RRF retrieval surface.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import uuid as _uuid
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from samyama_integrations._cypher import (
    identifier,
    inline_params,
    literal,
    node_properties,
    rows,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Optional graphiti-core ABC binding (zero mandatory runtime dependency)
# ---------------------------------------------------------------------------
try:  # pragma: no cover - depends on whether graphiti-core extra is installed
    from graphiti_core.driver.driver import (  # type: ignore[import-not-found]
        GraphDriver as _BaseGraphDriver,
        GraphDriverSession as _BaseGraphDriverSession,
        GraphProvider as _GraphProvider,
    )
    from graphiti_core.driver.query_executor import (  # type: ignore[import-not-found]
        Transaction as _BaseTransaction,
    )

    _HAS_GRAPHITI_CORE = True
except ImportError:
    _HAS_GRAPHITI_CORE = False

    class _GraphProvider:  # type: ignore[no-redef]
        NEO4J = "neo4j"
        FALKORDB = "falkordb"
        NEPTUNE = "neptune"
        RELATE = "relate"

    class _BaseTransaction(ABC):  # type: ignore[no-redef]
        @abstractmethod
        async def run(self, query: str, **kwargs: Any) -> Any:
            raise NotImplementedError

    class _BaseGraphDriverSession(ABC):  # type: ignore[no-redef]
        async def __aenter__(self) -> "_BaseGraphDriverSession":
            return self

        @abstractmethod
        async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
            raise NotImplementedError

        @abstractmethod
        async def run(self, query: str, **kwargs: Any) -> Any:
            raise NotImplementedError

        @abstractmethod
        async def close(self) -> None:
            raise NotImplementedError

        @abstractmethod
        async def execute_write(self, func: Any, *args: Any, **kwargs: Any) -> Any:
            raise NotImplementedError

    class _BaseGraphDriver(ABC):  # type: ignore[no-redef]
        provider: Any = _GraphProvider.NEO4J
        _database: str = "default"
        default_group_id: str = ""

        @property
        def database(self) -> str:
            return self._database

        @abstractmethod
        async def execute_query(self, cypher_query_: str, **kwargs: Any) -> Any:
            raise NotImplementedError

        @abstractmethod
        def session(self, database: str | None = None) -> _BaseGraphDriverSession:
            raise NotImplementedError

        @abstractmethod
        async def close(self) -> None:
            raise NotImplementedError


# ---------------------------------------------------------------------------
# Value & Cypher normalization helpers (linear-time, ReDoS-free)
# ---------------------------------------------------------------------------


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _sanitize_value(value: Any) -> Any:
    """Convert ``datetime`` / ``date`` to ISO-8601 strings and strip NUL bytes."""
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        return value.replace("\x00", "")
    if isinstance(value, Mapping):
        return {str(k).replace("\x00", ""): _sanitize_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_sanitize_value(v) for v in value]
    if isinstance(value, tuple):
        return [_sanitize_value(v) for v in value]
    return value


def _collapse_ws(text: str) -> str:
    return " ".join(text.strip().split())


def _extract_balanced(text: str, start: int, open_ch: str, close_ch: str) -> tuple[str, int] | None:
    if start >= len(text) or text[start] != open_ch:
        return None
    depth = 0
    in_quote: str | None = None
    i = start
    while i < len(text):
        ch = text[i]
        if in_quote is not None:
            if ch == "\\" and in_quote != "`":
                i += 2
                continue
            if ch == in_quote:
                in_quote = None
        else:
            if ch in ("'", '"', "`"):
                in_quote = ch
            elif ch == open_ch:
                depth += 1
            elif ch == close_ch:
                depth -= 1
                if depth == 0:
                    return text[start + 1 : i], i + 1
        i += 1
    return None


def normalize_graphiti_cypher(cypher: str) -> str | None:
    """Translate Neo4j/FalkorDB dialect constructs emitted by ``graphiti-core``
    into Samyama's native OpenCypher DDL and procedure call syntax.

    Returns ``None`` for DDL statements that are intentional no-ops in Samyama
    (for example relationship B-Tree property indexes, which Samyama executes
    via CSR scan + edge filters without requiring separate DDL).
    """
    collapsed = _collapse_ws(cypher)
    upper = collapsed.upper()

    # 1. Relationship property index DDL (`CREATE [FULLTEXT] INDEX ... FOR ()-[e:REL]-() ...`):
    #    Samyama's B-Tree and full-text indexes target node labels; relationship lookups
    #    traverse CSR adjacency directly.
    if upper.startswith("CREATE ") and " INDEX " in upper and "]-(" in collapsed:
        return None

    # 2. Neo4j full-text DDL:
    #    `CREATE FULLTEXT INDEX <name> IF NOT EXISTS FOR (n:Label) ON EACH [...]`
    #    -> `CREATE FULLTEXT INDEX <name> FOR (n:Label) ON EACH [...]`
    if upper.startswith("CREATE FULLTEXT INDEX "):
        tokens = collapsed.split(" ")
        if (
            len(tokens) >= 7
            and tokens[4].upper() == "IF"
            and tokens[5].upper() == "NOT"
            and tokens[6].upper() == "EXISTS"
        ):
            rebuilt = tokens[:4] + tokens[7:]
            return " ".join(rebuilt)
        return collapsed

    # 3. Neo4j range index DDL:
    #    `CREATE INDEX [name] [IF NOT EXISTS] FOR (n:Label) ON (n.prop)`
    #    -> `CREATE INDEX ON :Label(prop)`
    if upper.startswith("CREATE INDEX ") and " FOR (" in upper and ") ON (" in upper:
        for_pos = upper.find(" FOR (")
        for_group = _extract_balanced(collapsed, for_pos + 5, "(", ")")
        if for_group is not None:
            node_pat, after_for = for_group
            rest_upper = collapsed[after_for:].upper()
            on_rel = rest_upper.find("ON (")
            if on_rel >= 0:
                on_group = _extract_balanced(collapsed, after_for + on_rel + 3, "(", ")")
                if on_group is not None and ":" in node_pat:
                    _, label = node_pat.split(":", 1)
                    label = label.strip().strip("`")
                    props_raw = on_group[0]
                    first_prop = props_raw.split(",", 1)[0].strip()
                    if "." in first_prop:
                        _, prop = first_prop.split(".", 1)
                        prop = prop.strip().strip("`")
                        if label and prop:
                            return f"CREATE INDEX ON {identifier(label)}({identifier(prop)})"

    # 4. Neo4j 3-arg map options on `db.index.fulltext.queryNodes(idx, q, {limit: expr})`
    #    -> Samyama's `db.index.fulltext.queryNodes(idx, q, expr)`
    marker = "db.index.fulltext.queryNodes("
    mpos = cypher.find(marker)
    if mpos >= 0:
        call_start = mpos + len(marker) - 1
        call_args = _extract_balanced(cypher, call_start, "(", ")")
        if call_args is not None:
            inner, call_end = call_args
            brace_pos = inner.rfind("{")
            if brace_pos >= 0:
                opt_map = _extract_balanced(inner, brace_pos, "{", "}")
                if opt_map is not None:
                    map_body = opt_map[0].strip()
                    if map_body.startswith("limit:"):
                        limit_expr = map_body[len("limit:") :].strip()
                        new_inner = inner[:brace_pos] + limit_expr + inner[opt_map[1] :]
                        return cypher[: call_start + 1] + new_inner + cypher[call_end - 1 :]

    return cypher


def _normalize_cell(value: Any) -> Any:
    """Unwrap Samyama ``{'id', 'labels', 'properties'}`` node/edge envelopes
    when Graphiti expects property dictionaries with ``uuid`` / ``name`` keys,
    while preserving explicit ``labels`` under ``_labels``."""
    if isinstance(value, Mapping):
        if "properties" in value and ("labels" in value or "type" in value):
            props = dict(value.get("properties") or {})
            if "id" in value and "_samyama_id" not in props:
                props["_samyama_id"] = value["id"]
            if "labels" in value and "labels" not in props:
                props["labels"] = list(value.get("labels") or [])
            return props
        return {k: _normalize_cell(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_normalize_cell(v) for v in value]
    return value


def _sanitize_fulltext_tokens(query: str, max_query_length: int = 128) -> str:
    """Keep alphanumeric / underscore search terms bounded to ``max_query_length``."""
    cleaned_chars: list[str] = []
    for ch in query:
        if ch.isalnum() or ch in ("_", "-"):
            cleaned_chars.append(ch)
        else:
            cleaned_chars.append(" ")
    words = [w for w in "".join(cleaned_chars).split() if w]
    if not words:
        return ""
    out: list[str] = []
    total = 0
    for w in words:
        add_len = len(w) + (1 if out else 0)
        if total + add_len > max_query_length and out:
            break
        out.append(w[:max_query_length])
        total += add_len
    return " ".join(out)


def _cosine_similarity(a: Sequence[float], b: Sequence[float]) -> float:
    if len(a) != len(b) or not a:
        return 0.0
    dot = 0.0
    na = 0.0
    nb = 0.0
    for x, y in zip(a, b):
        dot += x * y
        na += x * x
        nb += y * y
    if na <= 0.0 or nb <= 0.0:
        return 0.0
    return dot / (math.sqrt(na) * math.sqrt(nb))


# ---------------------------------------------------------------------------
# High-level episodic & hybrid search data classes
# ---------------------------------------------------------------------------


@dataclass
class EpisodicEntityInput:
    """An entity extracted from an episode for Graphiti-compatible memory ingestion."""

    name: str
    labels: list[str] = field(default_factory=list)
    summary: str = ""
    name_embedding: list[float] | None = None
    uuid: str | None = None
    attributes: dict[str, Any] = field(default_factory=dict)


@dataclass
class EpisodicFactInput:
    """A bi-temporal relational fact ``(source_name)-[name]->(target_name)``."""

    source_name: str
    target_name: str
    name: str
    fact: str
    valid_at: str | datetime | None = None
    invalid_at: str | datetime | None = None
    fact_embedding: list[float] | None = None
    uuid: str | None = None
    exclusive: bool = True
    supersedes_uuid: str | None = None


@dataclass
class EpisodeIngestResult:
    """Summary returned by :meth:`SamyamaDriver.add_episode`."""

    episode_uuid: str
    entity_uuids: dict[str, str]
    deduplicated_entities: int
    facts_created: int
    facts_invalidated: int


@dataclass
class HybridSearchHit:
    """Reciprocal Rank Fusion (BM25 + HNSW cosine) entity search hit."""

    uuid: str
    name: str
    summary: str
    group_id: str
    rrf_score: float
    bm25_score: float | None = None
    vector_score: float | None = None


# ---------------------------------------------------------------------------
# Samyama GraphMaintenanceOperations for graphiti-core
# ---------------------------------------------------------------------------


class _SamyamaGraphMaintenanceOps:
    """Provisions Samyama B-Tree, BM25 Full-Text, and HNSW Vector indexes."""

    def __init__(self, vector_dimensions: int = 1536) -> None:
        self._vector_dimensions = vector_dimensions

    async def build_indices_and_constraints(
        self,
        executor: SamyamaDriver,
        delete_existing: bool = False,
    ) -> None:
        if delete_existing:
            await self.delete_all_indexes(executor)

        btree_ddls = [
            "CREATE INDEX ON :Entity(uuid)",
            "CREATE INDEX ON :Entity(group_id)",
            "CREATE INDEX ON :Entity(name)",
            "CREATE INDEX ON :Episodic(uuid)",
            "CREATE INDEX ON :Episodic(group_id)",
            "CREATE INDEX ON :Community(uuid)",
            "CREATE INDEX ON :Saga(uuid)",
        ]
        fulltext_ddls = [
            "CREATE FULLTEXT INDEX episode_content FOR (e:Episodic) ON EACH [e.content, e.source_description]",
            "CREATE FULLTEXT INDEX node_name_and_summary FOR (n:Entity) ON EACH [n.name, n.summary]",
            "CREATE FULLTEXT INDEX community_name FOR (n:Community) ON EACH [n.name, n.summary]",
        ]
        vector_ddls = [
            (
                "CREATE VECTOR INDEX entity_name_embedding FOR (n:Entity) ON (n.name_embedding) "
                f"OPTIONS {{dimensions: {int(self._vector_dimensions)}, similarity: 'cosine', kind: 'hnsw'}}"
            ),
        ]

        for ddl in (*btree_ddls, *fulltext_ddls, *vector_ddls):
            await executor._execute_ddl_idempotent(ddl)

    async def delete_all_indexes(self, executor: SamyamaDriver) -> None:
        for ft_name in ("episode_content", "node_name_and_summary", "community_name"):
            try:
                await executor.execute_query(f"DROP FULLTEXT INDEX {ft_name}")
            except Exception:
                pass


# ---------------------------------------------------------------------------
# SamyamaDriverSession & Transaction
# ---------------------------------------------------------------------------


class _SamyamaBranchTransaction(_BaseTransaction):
    """Wraps a Samyama session (and an MVCC ``Branch`` checkpoint in embedded mode)."""

    def __init__(self, session: SamyamaDriverSession) -> None:
        self._session = session

    async def run(self, query: str, **kwargs: Any) -> Any:
        return await self._session.run(query, **kwargs)


class SamyamaDriverSession(_BaseGraphDriverSession):
    """Async session executing OpenCypher against a Samyama tenant graph."""

    def __init__(self, driver: SamyamaDriver, database: str) -> None:
        self._driver = driver
        self._database = database
        self._closed = False

    @property
    def database(self) -> str:
        return self._database

    async def __aenter__(self) -> SamyamaDriverSession:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def close(self) -> None:
        self._closed = True

    async def execute_write(self, func: Any, *args: Any, **kwargs: Any) -> Any:
        return await func(self, *args, **kwargs)

    async def run(self, query: str | list[tuple[str, Mapping[str, Any]]], **kwargs: Any) -> Any:
        if isinstance(query, list):
            last = None
            for cypher, params in query:
                merged = dict(params) if params is not None else {}
                last = await self._driver.execute_query(
                    str(cypher), database_=self._database, **merged
                )
            return last
        return await self._driver.execute_query(
            str(query), database_=self._database, **kwargs
        )


# ---------------------------------------------------------------------------
# SamyamaDriver (drop-in GraphDriver for graphiti-core + zero-server embedded)
# ---------------------------------------------------------------------------


class SamyamaDriver(_BaseGraphDriver):
    """Apache-2.0 Samyama ``GraphDriver`` for Zep ``graphiti-core`` (#2657).

    Supports both remote multi-tenant Samyama servers and zero-server in-process
    embedded mode with portable ``.sgsnap`` persistence::

        # 1. Zero-server embedded mode (unique to Samyama vs Neo4j/FalkorDB):
        driver = SamyamaDriver.embedded(path="agent_mem.sgsnap")

        # 2. Remote Samyama HTTP server:
        driver = SamyamaDriver(url="http://localhost:8080", database="default")

        # 3. Drop-in host/port alias for FalkorDriver / Neo4jDriver callers:
        driver = SamyamaDriver(host="localhost", port=8080, database="default")
    """

    provider = _GraphProvider.NEO4J
    default_group_id: str = "default"

    def __init__(
        self,
        url: str | None = None,
        *,
        client: Any | None = None,
        database: str = "default",
        host: str | None = None,
        port: int = 8080,
        uri: str | None = None,
        user: str | None = None,
        username: str | None = None,
        password: str | None = None,
        snapshot_path: str | os.PathLike[str] | None = None,
        vector_dimensions: int = 1536,
        is_embedded: bool = False,
    ) -> None:
        super().__init__()
        if client is not None and (url is not None or uri is not None or host is not None):
            raise ValueError("pass either `client` or connection (`url`/`uri`/`host`), not both")
        if vector_dimensions <= 0:
            raise ValueError(f"vector_dimensions must be positive, got {vector_dimensions}")

        # Credentials kept out of logs; reserved for authenticated HTTP clients.
        self._auth_user = user or username
        self._auth_password = password
        self._database = database or "default"
        self._vector_dimensions = int(vector_dimensions)
        self._snapshot_path: Path | None = Path(snapshot_path) if snapshot_path is not None else None
        self._is_embedded = bool(is_embedded)

        if client is not None:
            self.client = client
        else:
            resolved_url = url or uri
            if resolved_url is None and host is not None:
                resolved_url = f"http://{host}:{port}"
            self.client = self._build_default_client(resolved_url)
            if resolved_url is None:
                self._is_embedded = True

        if self._is_embedded and self._database != "default":
            raise ValueError(
                "Samyama embedded mode serves a single graph ('default'); "
                "use a remote Samyama server for multi-tenant `database` names"
            )

        self._graph_ops = _SamyamaGraphMaintenanceOps(vector_dimensions=self._vector_dimensions)
        self._init_graphiti_ops()

    @staticmethod
    def _build_default_client(resolved_url: str | None) -> Any:
        from samyama import SamyamaClient  # compiled PyO3 extension

        if resolved_url is None:
            return SamyamaClient.embedded()
        normalized = resolved_url
        for scheme in ("bolt://", "neo4j://", "redis://", "resp://"):
            if normalized.startswith(scheme):
                normalized = "http://" + normalized[len(scheme) :]
                break
        return SamyamaClient.connect(normalized)

    def _init_graphiti_ops(self) -> None:
        """Bind upstream ``graphiti_core`` operation singletons when installed."""
        self._entity_node_ops: Any = None
        self._episode_node_ops: Any = None
        self._community_node_ops: Any = None
        self._saga_node_ops: Any = None
        self._entity_edge_ops: Any = None
        self._episodic_edge_ops: Any = None
        self._community_edge_ops: Any = None
        self._has_episode_edge_ops: Any = None
        self._next_episode_edge_ops: Any = None
        self._search_ops: Any = None

        if _HAS_GRAPHITI_CORE:  # pragma: no cover - optional dependency
            try:
                from graphiti_core.driver.neo4j.operations.community_edge_ops import (
                    Neo4jCommunityEdgeOperations,
                )
                from graphiti_core.driver.neo4j.operations.community_node_ops import (
                    Neo4jCommunityNodeOperations,
                )
                from graphiti_core.driver.neo4j.operations.entity_edge_ops import (
                    Neo4jEntityEdgeOperations,
                )
                from graphiti_core.driver.neo4j.operations.entity_node_ops import (
                    Neo4jEntityNodeOperations,
                )
                from graphiti_core.driver.neo4j.operations.episode_node_ops import (
                    Neo4jEpisodeNodeOperations,
                )
                from graphiti_core.driver.neo4j.operations.episodic_edge_ops import (
                    Neo4jEpisodicEdgeOperations,
                )
                from graphiti_core.driver.neo4j.operations.has_episode_edge_ops import (
                    Neo4jHasEpisodeEdgeOperations,
                )
                from graphiti_core.driver.neo4j.operations.next_episode_edge_ops import (
                    Neo4jNextEpisodeEdgeOperations,
                )
                from graphiti_core.driver.neo4j.operations.saga_node_ops import (
                    Neo4jSagaNodeOperations,
                )
                from graphiti_core.driver.operations.search_ops import SearchOperations

                self._entity_node_ops = Neo4jEntityNodeOperations()
                self._episode_node_ops = Neo4jEpisodeNodeOperations()
                self._community_node_ops = Neo4jCommunityNodeOperations()
                self._saga_node_ops = Neo4jSagaNodeOperations()
                self._entity_edge_ops = Neo4jEntityEdgeOperations()
                self._episodic_edge_ops = Neo4jEpisodicEdgeOperations()
                self._community_edge_ops = Neo4jCommunityEdgeOperations()
                self._has_episode_edge_ops = Neo4jHasEpisodeEdgeOperations()
                self._next_episode_edge_ops = Neo4jNextEpisodeEdgeOperations()
                self._search_ops = SearchOperations()
            except ImportError:
                pass

    @classmethod
    def embedded(
        cls,
        path: str | os.PathLike[str] | None = None,
        *,
        client: Any | None = None,
        database: str = "default",
        vector_dimensions: int = 1536,
    ) -> SamyamaDriver:
        """Create a zero-server in-process Samyama Graphiti driver.

        If *path* points to an existing ``.sgsnap`` archive, it is imported into
        the embedded store immediately; calling :meth:`flush_snapshot` or
        :meth:`close` writes the updated graph back to *path*.
        """
        snap_path = Path(path) if path is not None else None
        if client is None:
            from samyama import SamyamaClient

            if snap_path is not None and snap_path.exists():
                client = SamyamaClient.open_snapshot(str(snap_path))
            else:
                client = SamyamaClient.embedded()
        elif snap_path is not None and snap_path.exists() and hasattr(client, "import_snapshot"):
            client.import_snapshot(str(snap_path), graph=database)

        return cls(
            client=client,
            database=database,
            snapshot_path=snap_path,
            vector_dimensions=vector_dimensions,
            is_embedded=True,
        )

    # --- GraphDriver operation properties ---

    @property
    def entity_node_ops(self) -> Any:
        return self._entity_node_ops

    @property
    def episode_node_ops(self) -> Any:
        return self._episode_node_ops

    @property
    def community_node_ops(self) -> Any:
        return self._community_node_ops

    @property
    def saga_node_ops(self) -> Any:
        return self._saga_node_ops

    @property
    def entity_edge_ops(self) -> Any:
        return self._entity_edge_ops

    @property
    def episodic_edge_ops(self) -> Any:
        return self._episodic_edge_ops

    @property
    def community_edge_ops(self) -> Any:
        return self._community_edge_ops

    @property
    def has_episode_edge_ops(self) -> Any:
        return self._has_episode_edge_ops

    @property
    def next_episode_edge_ops(self) -> Any:
        return self._next_episode_edge_ops

    @property
    def search_ops(self) -> Any:
        return self._search_ops

    @property
    def graph_ops(self) -> Any:
        return self._graph_ops

    @property
    def snapshot_path(self) -> Path | None:
        return self._snapshot_path

    def flush_snapshot(self) -> dict[str, Any] | None:
        """Persist the embedded graph to ``snapshot_path`` (``.sgsnap``) if configured."""
        if self._snapshot_path is None:
            return None
        if not hasattr(self.client, "export_snapshot"):
            raise RuntimeError("underlying SamyamaClient does not support export_snapshot")
        self._snapshot_path.parent.mkdir(parents=True, exist_ok=True)
        return self.client.export_snapshot(str(self._snapshot_path), graph=self._database)

    # --- GraphDriver core execution methods ---

    def session(self, database: str | None = None) -> SamyamaDriverSession:
        target_db = database or self._database
        if self._is_embedded and target_db != "default":
            raise ValueError(
                "Samyama embedded mode serves a single graph ('default'); "
                f"requested session database {target_db!r}"
            )
        return SamyamaDriverSession(self, target_db)

    def clone(self, database: str) -> SamyamaDriver:
        """Return a shallow driver view targeting *database* (multi-tenant graph)."""
        if database == self._database:
            return self
        return SamyamaDriver(
            client=self.client,
            database=database,
            snapshot_path=self._snapshot_path,
            vector_dimensions=self._vector_dimensions,
            is_embedded=self._is_embedded,
        )

    def build_fulltext_query(
        self,
        query: str,
        group_ids: list[str] | None = None,
        max_query_length: int = 128,
    ) -> str:
        del group_ids  # group_id filtering is pushed into Cypher WHERE n.group_id IN ...
        return _sanitize_fulltext_tokens(query, max_query_length=max_query_length)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[_SamyamaBranchTransaction]:
        """Atomic MVCC checkpoint transaction in embedded mode; session wrapper remotely."""
        session = self.session()
        branch = self.client.branch() if hasattr(self.client, "branch") else None
        if branch is not None:
            branch.__enter__()
        try:
            yield _SamyamaBranchTransaction(session)
            if branch is not None:
                branch.commit()
                branch.__exit__(None, None, None)
        except BaseException as exc:
            if branch is not None:
                branch.__exit__(type(exc), exc, exc.__traceback__)
            raise
        finally:
            await session.close()

    async def execute_write(
        self, func: Any, /, *args: Any, timeout: float | None = None, **kwargs: Any
    ) -> Any:
        session = self.session()
        try:
            if timeout is None:
                return await session.execute_write(func, *args, **kwargs)
            return await asyncio.wait_for(
                session.execute_write(func, *args, **kwargs), timeout
            )
        finally:
            await session.close()

    async def _execute_ddl_idempotent(self, ddl: str) -> None:
        try:
            await self.execute_query(ddl)
        except Exception as exc:
            msg = str(exc).lower()
            if "already exists" in msg or "already indexed" in msg or "duplicate" in msg:
                return
            raise

    async def build_indices_and_constraints(self, delete_existing: bool = False) -> None:
        await self._graph_ops.build_indices_and_constraints(
            self, delete_existing=delete_existing
        )

    async def delete_all_indexes(self) -> None:
        await self._graph_ops.delete_all_indexes(self)

    async def health_check(self) -> None:
        await self.execute_query("RETURN 1 AS ok")

    async def close(self) -> None:
        if self._snapshot_path is not None and hasattr(self.client, "export_snapshot"):
            self.flush_snapshot()
        if hasattr(self.client, "close"):
            maybe_coro = self.client.close()
            if asyncio.iscoroutine(maybe_coro):
                await maybe_coro

    async def execute_query(
        self, cypher_query_: str, **kwargs: Any
    ) -> tuple[list[dict[str, Any]], list[str], None]:
        """Execute an OpenCypher statement with safe parameter inlining.

        Returns ``(records, header, None)`` matching Graphiti's ``GraphDriver``
        contract (a list of row dicts keyed by column name, the column list, and
        ``None`` summary).
        """
        database = kwargs.pop("database_", None) or self._database
        explicit_params = kwargs.pop("params", None)
        merged_params: dict[str, Any] = {}
        if isinstance(explicit_params, Mapping):
            merged_params.update(explicit_params)
        merged_params.update(kwargs)

        sanitized_params = _sanitize_value(merged_params)
        normalized_cypher = normalize_graphiti_cypher(cypher_query_)
        if normalized_cypher is None:
            return [], [], None

        bound_cypher = inline_params(normalized_cypher, sanitized_params)
        try:
            raw_result = self.client.query(bound_cypher, graph=database)
        except Exception as exc:
            msg_lower = str(exc).lower()
            if normalized_cypher.upper().startswith("CREATE ") and (
                "already exists" in msg_lower or "already indexed" in msg_lower
            ):
                return [], [], None
            # Log parameter keys only — never parameter values (sensitive PII guard).
            logger.error(
                "Error executing Samyama Graphiti query (%s); parameter keys: %s",
                type(exc).__name__,
                sorted(sanitized_params.keys()),
            )
            raise

        header = list(raw_result.columns)
        records: list[dict[str, Any]] = []
        for raw_row in rows(raw_result):
            records.append({col: _normalize_cell(val) for col, val in raw_row.items()})
        return records, header, None

    # -----------------------------------------------------------------------
    # Native Samyama Bi-Temporal Episodic Ingestion, Entity Deduplication,
    # Contradiction Invalidation & Hybrid RRF (HNSW + BM25) Search
    # -----------------------------------------------------------------------

    async def add_episode(
        self,
        *,
        name: str,
        content: str,
        entities: Sequence[EpisodicEntityInput] = (),
        facts: Sequence[EpisodicFactInput] = (),
        group_id: str | None = None,
        source_description: str = "",
        reference_time: str | datetime | None = None,
        episode_uuid: str | None = None,
        dedup_cosine_threshold: float = 0.92,
    ) -> EpisodeIngestResult:
        """Ingest an episode with entity deduplication and bi-temporal fact invalidation.

        1. Upserts ``(:Episodic)`` with ``valid_at`` and ``created_at``.
        2. Resolves each entity against existing ``(:Entity {group_id})`` nodes by
           case-insensitive exact ``name`` match or HNSW cosine similarity
           ``>= dedup_cosine_threshold`` when ``name_embedding`` is supplied.
        3. Links ``(:Episodic)-[:MENTIONS]->(:Entity)``.
        4. Inserts ``(:Entity)-[r:RELATES_TO]->(:Entity)`` with bi-temporal
           ``valid_at``, ``invalid_at``, ``created_at``, ``expired_at``. When
           ``fact.exclusive`` is true (or ``fact.supersedes_uuid`` is set), any
           currently active conflicting fact ``(source)-[r:RELATES_TO {name}]->(*)``
           whose ``fact`` text or target differs is invalidated atomically
           (``r.invalid_at = valid_at``, ``r.expired_at = now_iso``).
        """
        gid = group_id if group_id is not None else (self.default_group_id or "default")
        now_iso = _utc_now_iso()
        ref_iso = str(_sanitize_value(reference_time)) if reference_time is not None else now_iso
        ep_uuid = episode_uuid or str(_uuid.uuid4())

        await self.execute_query(
            "MERGE (ep:Episodic {uuid: $uuid}) "
            "SET ep.name = $name, ep.content = $content, "
            "ep.source_description = $source_description, ep.group_id = $group_id, "
            "ep.valid_at = $valid_at, ep.created_at = $created_at",
            uuid=ep_uuid,
            name=name,
            content=content,
            source_description=source_description,
            group_id=gid,
            valid_at=ref_iso,
            created_at=now_iso,
        )

        # Load existing entities in this group for lexical + vector deduplication.
        existing_rows, _, _ = await self.execute_query(
            "MATCH (e:Entity {group_id: $group_id}) "
            "RETURN e.uuid AS uuid, e.name AS name, e.summary AS summary, "
            "e.name_embedding AS name_embedding",
            group_id=gid,
        )
        by_lower_name: dict[str, dict[str, Any]] = {}
        existing_with_vec: list[dict[str, Any]] = []
        for row in existing_rows:
            ename = row.get("name")
            if isinstance(ename, str):
                by_lower_name[ename.strip().lower()] = row
            if isinstance(row.get("name_embedding"), list):
                existing_with_vec.append(row)

        entity_uuids: dict[str, str] = {}
        dedup_count = 0

        for ent in entities:
            key_lower = ent.name.strip().lower()
            matched = by_lower_name.get(key_lower)
            if matched is None and ent.name_embedding is not None:
                best_sim = -1.0
                for cand in existing_with_vec:
                    sim = _cosine_similarity(ent.name_embedding, cand["name_embedding"])
                    if sim >= dedup_cosine_threshold and sim > best_sim:
                        best_sim = sim
                        matched = cand

            if matched is not None and isinstance(matched.get("uuid"), str):
                ent_uuid = matched["uuid"]
                dedup_count += 1
            else:
                ent_uuid = ent.uuid or str(_uuid.uuid4())

            extra_labels = "".join(
                f":{identifier(lbl)}"
                for lbl in ent.labels
                if lbl and lbl != "Entity"
            )
            props: dict[str, Any] = {
                "name": matched["name"] if matched is not None else ent.name,
                "group_id": gid,
                "summary": ent.summary or (matched.get("summary") if matched else "") or "",
            }
            if ent.name_embedding is not None:
                props["name_embedding"] = list(ent.name_embedding)
            for ak, av in (ent.attributes or {}).items():
                if ak not in ("uuid", "group_id"):
                    props[ak] = av

            set_clauses = [f"n.{identifier(k)} = {literal(_sanitize_value(v))}" for k, v in props.items()]
            if matched is None:
                set_clauses.append(f"n.created_at = {literal(now_iso)}")
            label_clause = f", n{extra_labels}" if extra_labels else ""
            await self.execute_query(
                f"MERGE (n:Entity {{uuid: $uuid}}) SET {', '.join(set_clauses)}{label_clause}",
                uuid=ent_uuid,
            )

            entity_uuids[ent.name] = ent_uuid
            entity_record = {
                "uuid": ent_uuid,
                "name": props["name"],
                "summary": props["summary"],
                "name_embedding": props.get("name_embedding"),
            }
            by_lower_name[key_lower] = entity_record
            if ent.name_embedding is not None and matched is None:
                existing_with_vec.append(entity_record)

            mention_uuid = str(_uuid.uuid5(_uuid.NAMESPACE_OID, f"{ep_uuid}:{ent_uuid}"))
            await self.execute_query(
                "MATCH (ep:Episodic {uuid: $ep_uuid}), (n:Entity {uuid: $ent_uuid}) "
                "MERGE (ep)-[m:MENTIONS {uuid: $m_uuid}]->(n) "
                "SET m.group_id = $group_id, m.created_at = $created_at",
                ep_uuid=ep_uuid,
                ent_uuid=ent_uuid,
                m_uuid=mention_uuid,
                group_id=gid,
                created_at=now_iso,
            )

        facts_created = 0
        facts_invalidated = 0

        for fact in facts:
            src_uuid = entity_uuids.get(fact.source_name)
            if src_uuid is None:
                found = by_lower_name.get(fact.source_name.strip().lower())
                src_uuid = found["uuid"] if found else str(_uuid.uuid4())
                if found is None:
                    await self.execute_query(
                        "MERGE (n:Entity {uuid: $uuid}) "
                        "SET n.name = $name, n.group_id = $group_id, n.summary = '', n.created_at = $now",
                        uuid=src_uuid,
                        name=fact.source_name,
                        group_id=gid,
                        now=now_iso,
                    )
                entity_uuids[fact.source_name] = src_uuid

            dst_uuid = entity_uuids.get(fact.target_name)
            if dst_uuid is None:
                found = by_lower_name.get(fact.target_name.strip().lower())
                dst_uuid = found["uuid"] if found else str(_uuid.uuid4())
                if found is None:
                    await self.execute_query(
                        "MERGE (n:Entity {uuid: $uuid}) "
                        "SET n.name = $name, n.group_id = $group_id, n.summary = '', n.created_at = $now",
                        uuid=dst_uuid,
                        name=fact.target_name,
                        group_id=gid,
                        now=now_iso,
                    )
                entity_uuids[fact.target_name] = dst_uuid

            valid_iso = str(_sanitize_value(fact.valid_at)) if fact.valid_at is not None else ref_iso
            invalid_iso = (
                str(_sanitize_value(fact.invalid_at)) if fact.invalid_at is not None else None
            )

            # Bi-temporal contradiction invalidation: supersede prior active edges!
            if fact.supersedes_uuid is not None:
                inv_rows, _, _ = await self.execute_query(
                    "MATCH (:Entity)-[r:RELATES_TO {uuid: $sup_uuid, group_id: $group_id}]->(:Entity) "
                    "WHERE r.invalid_at IS NULL "
                    "SET r.invalid_at = $valid_at, r.expired_at = $expired_at "
                    "RETURN r.uuid AS uuid",
                    sup_uuid=fact.supersedes_uuid,
                    group_id=gid,
                    valid_at=valid_iso,
                    expired_at=now_iso,
                )
                facts_invalidated += len(inv_rows)
            elif fact.exclusive:
                active_rows, _, _ = await self.execute_query(
                    "MATCH (s:Entity {uuid: $src_uuid})-[r:RELATES_TO {name: $rel_name, group_id: $group_id}]->(t:Entity) "
                    "WHERE r.invalid_at IS NULL "
                    "RETURN r.uuid AS uuid, t.uuid AS target_uuid, r.fact AS fact",
                    src_uuid=src_uuid,
                    rel_name=fact.name,
                    group_id=gid,
                )
                for arow in active_rows:
                    if arow.get("target_uuid") != dst_uuid or arow.get("fact") != fact.fact:
                        await self.execute_query(
                            "MATCH (:Entity)-[r:RELATES_TO {uuid: $ruuid}]->(:Entity) "
                            "SET r.invalid_at = $valid_at, r.expired_at = $expired_at",
                            ruuid=arow["uuid"],
                            valid_at=valid_iso,
                            expired_at=now_iso,
                        )
                        facts_invalidated += 1

            f_uuid = fact.uuid or str(_uuid.uuid4())
            await self.execute_query(
                "MATCH (s:Entity {uuid: $src_uuid}), (t:Entity {uuid: $dst_uuid}) "
                "CREATE (s)-[r:RELATES_TO {uuid: $uuid, name: $name, fact: $fact, "
                "group_id: $group_id, valid_at: $valid_at, invalid_at: $invalid_at, "
                "created_at: $created_at, expired_at: null, episodes: [$ep_uuid], "
                "fact_embedding: $fact_embedding}]->(t)",
                src_uuid=src_uuid,
                dst_uuid=dst_uuid,
                uuid=f_uuid,
                name=fact.name,
                fact=fact.fact,
                group_id=gid,
                valid_at=valid_iso,
                invalid_at=invalid_iso,
                created_at=now_iso,
                ep_uuid=ep_uuid,
                fact_embedding=fact.fact_embedding,
            )
            facts_created += 1

        return EpisodeIngestResult(
            episode_uuid=ep_uuid,
            entity_uuids=entity_uuids,
            deduplicated_entities=dedup_count,
            facts_created=facts_created,
            facts_invalidated=facts_invalidated,
        )

    async def facts_as_of(
        self,
        valid_at: str | datetime,
        *,
        system_at: str | datetime | None = None,
        group_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Bi-temporal point-in-time query over ``RELATES_TO`` agent memory facts."""
        gid = group_id if group_id is not None else (self.default_group_id or "default")
        v_iso = str(_sanitize_value(valid_at))
        if system_at is None:
            recs, _, _ = await self.execute_query(
                "MATCH (s:Entity)-[r:RELATES_TO {group_id: $group_id}]->(t:Entity) "
                "WHERE r.valid_at <= $valid_at AND (r.invalid_at IS NULL OR r.invalid_at > $valid_at) "
                "AND r.expired_at IS NULL "
                "RETURN r.uuid AS uuid, s.name AS source, r.name AS predicate, "
                "t.name AS target, r.fact AS fact, r.valid_at AS valid_at, r.invalid_at AS invalid_at",
                group_id=gid,
                valid_at=v_iso,
            )
            return recs

        s_iso = str(_sanitize_value(system_at))
        recs, _, _ = await self.execute_query(
            "MATCH (s:Entity)-[r:RELATES_TO {group_id: $group_id}]->(t:Entity) "
            "WHERE r.valid_at <= $valid_at AND (r.invalid_at IS NULL OR r.invalid_at > $valid_at) "
            "AND r.created_at <= $system_at AND (r.expired_at IS NULL OR r.expired_at > $system_at) "
            "RETURN r.uuid AS uuid, s.name AS source, r.name AS predicate, "
            "t.name AS target, r.fact AS fact, r.valid_at AS valid_at, r.invalid_at AS invalid_at",
            group_id=gid,
            valid_at=v_iso,
            system_at=s_iso,
        )
        return recs

    async def search_entities_bm25(
        self,
        query_text: str,
        *,
        limit: int = 10,
        group_id: str | None = None,
        index_name: str = "node_name_and_summary",
    ) -> list[dict[str, Any]]:
        """Query Samyama's native BM25 full-text index (``src/index/fulltext.rs``).

        In Samyama, ``CREATE FULLTEXT INDEX node_name_and_summary FOR (n:Entity)
        ON EACH [n.name, n.summary]`` registers ``node_name_and_summary`` on
        ``n.name`` and ``node_name_and_summary.summary`` on ``n.summary``; both
        sub-indexes are probed and combined by entity ``uuid``.
        """
        sanitized = self.build_fulltext_query(query_text)
        if not sanitized or limit <= 0:
            return []
        where_clause = "WHERE node.group_id = $group_id " if group_id is not None else ""
        sub_indexes = (
            [index_name, f"{index_name}.summary"]
            if index_name == "node_name_and_summary"
            else [index_name]
        )
        by_uuid: dict[str, dict[str, Any]] = {}
        for sub_idx in sub_indexes:
            params: dict[str, Any] = {
                "idx": sub_idx,
                "q": sanitized,
                "k": int(limit) * 2,
            }
            if group_id is not None:
                params["group_id"] = group_id
            try:
                recs, _, _ = await self.execute_query(
                    "CALL db.index.fulltext.queryNodes($idx, $q, $k) "
                    "YIELD node, score "
                    f"{where_clause}"
                    "RETURN node.uuid AS uuid, node.name AS name, node.summary AS summary, "
                    "node.group_id AS group_id, score "
                    "ORDER BY score DESC",
                    **params,
                )
            except Exception as exc:
                if sub_idx != index_name and "no full-text index named" in str(exc).lower():
                    continue
                raise
            for row in recs:
                uid = str(row.get("uuid") or "")
                if not uid:
                    continue
                sc = float(row.get("score") or 0.0)
                if uid in by_uuid:
                    by_uuid[uid]["score"] = float(by_uuid[uid]["score"]) + sc
                else:
                    by_uuid[uid] = dict(row)
                    by_uuid[uid]["score"] = sc

        merged_rows = sorted(
            by_uuid.values(),
            key=lambda r: (-float(r.get("score") or 0.0), str(r.get("uuid") or "")),
        )
        return merged_rows[:limit]

    async def search_entities_vector(
        self,
        query_embedding: Sequence[float],
        *,
        limit: int = 10,
        group_id: str | None = None,
        index_name: str = "entity_name_embedding",
    ) -> list[dict[str, Any]]:
        """Query Samyama's HNSW cosine vector index on ``:Entity(name_embedding)``."""
        if not query_embedding or limit <= 0:
            return []
        where_clause = "WHERE node.group_id = $group_id " if group_id is not None else ""
        params: dict[str, Any] = {
            "idx": index_name,
            "k": int(limit),
            "vec": [float(x) for x in query_embedding],
        }
        if group_id is not None:
            params["group_id"] = group_id
        recs, _, _ = await self.execute_query(
            "CALL db.index.vector.queryNodes($idx, $k, $vec) "
            "YIELD node, score "
            f"{where_clause}"
            "RETURN node.uuid AS uuid, node.name AS name, node.summary AS summary, "
            "node.group_id AS group_id, score "
            "ORDER BY score DESC",
            **params,
        )
        return recs

    async def hybrid_search(
        self,
        query_text: str,
        query_embedding: Sequence[float] | None = None,
        *,
        limit: int = 10,
        group_id: str | None = None,
        rrf_k: int = 60,
    ) -> list[HybridSearchHit]:
        """Hybrid Reciprocal Rank Fusion (RRF) over native BM25 + HNSW cosine search."""
        if limit <= 0:
            return []
        candidate_k = max(limit * 3, 20)
        bm25_hits = await self.search_entities_bm25(
            query_text, limit=candidate_k, group_id=group_id
        )
        vec_hits = (
            await self.search_entities_vector(
                query_embedding, limit=candidate_k, group_id=group_id
            )
            if query_embedding is not None
            else []
        )

        merged: dict[str, HybridSearchHit] = {}
        for rank, row in enumerate(bm25_hits, start=1):
            uid = str(row.get("uuid") or "")
            if not uid:
                continue
            rrf = 1.0 / float(rrf_k + rank)
            merged[uid] = HybridSearchHit(
                uuid=uid,
                name=str(row.get("name") or ""),
                summary=str(row.get("summary") or ""),
                group_id=str(row.get("group_id") or ""),
                rrf_score=rrf,
                bm25_score=float(row["score"]) if row.get("score") is not None else None,
                vector_score=None,
            )

        for rank, row in enumerate(vec_hits, start=1):
            uid = str(row.get("uuid") or "")
            if not uid:
                continue
            rrf = 1.0 / float(rrf_k + rank)
            vscore = float(row["score"]) if row.get("score") is not None else None
            if uid in merged:
                hit = merged[uid]
                hit.rrf_score += rrf
                hit.vector_score = vscore
            else:
                merged[uid] = HybridSearchHit(
                    uuid=uid,
                    name=str(row.get("name") or ""),
                    summary=str(row.get("summary") or ""),
                    group_id=str(row.get("group_id") or ""),
                    rrf_score=rrf,
                    bm25_score=None,
                    vector_score=vscore,
                )

        ranked = sorted(
            merged.values(),
            key=lambda h: (
                -h.rrf_score,
                -(h.vector_score if h.vector_score is not None else -1.0),
                -(h.bm25_score if h.bm25_score is not None else -1.0),
                h.uuid,
            ),
        )
        return ranked[:limit]


#: Convenience alias emphasized in issue #2657 (`SamyamaGraphitiDriver.embedded(...)`).
SamyamaGraphitiDriver = SamyamaDriver

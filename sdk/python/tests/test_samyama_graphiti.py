"""Tests for ``samyama_graphiti`` (Zep Graphiti Bi-Temporal Agent Memory Driver, #2657).

What the driver sends, against a client that records it: no extension and no
``graphiti-core`` needed, so this runs on every pull request. What the engine
does with it, and with the statements Graphiti itself writes, is in
``test_graphiti_core_embedded.py``.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

import pytest

from samyama_graphiti import (
    SamyamaDriver,
    SamyamaGraphitiDriver,
    normalize_graphiti_cypher,
)
from samyama_integrations.graphiti import SamyamaDriver as IntegrationSamyamaDriver


class _FakeResult:
    def __init__(self, columns: list[str], records: list[list[Any]]) -> None:
        self.columns = columns
        self.records = records


class _FakeBranch:
    def __init__(self, log: list[str]) -> None:
        self._log = log
        self.committed = False

    def __enter__(self) -> "_FakeBranch":
        self._log.append("branch:enter")
        return self

    def commit(self) -> None:
        self.committed = True
        self._log.append("branch:commit")

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        if exc_type is not None and not self.committed:
            self._log.append("branch:rollback")
        else:
            self._log.append("branch:exit")
        return False


class _RecordingClient:
    """Keeps the statements it is sent; refuses an index it already has."""

    def __init__(self) -> None:
        self.queries: list[tuple[str, str]] = []
        self.ddls: list[str] = []
        self.branch_events: list[str] = []

    def branch(self) -> _FakeBranch:
        return _FakeBranch(self.branch_events)

    def query(self, cypher: str, graph: str = "default") -> _FakeResult:
        self.queries.append((cypher, graph))
        if cypher.startswith("CREATE "):
            if cypher in self.ddls:
                raise RuntimeError("Index already exists")
            self.ddls.append(cypher)
            return _FakeResult([], [])
        return _FakeResult(["echo"], [[cypher]])


def test_reexport_and_cypher_normalization() -> None:
    assert IntegrationSamyamaDriver is SamyamaDriver
    assert SamyamaGraphitiDriver is SamyamaDriver

    assert (
        normalize_graphiti_cypher(
            "CREATE INDEX entity_uuid IF NOT EXISTS FOR (n:Entity) ON (n.uuid)"
        )
        == "CREATE INDEX ON `Entity`(`uuid`)"
    )
    assert (
        normalize_graphiti_cypher(
            "CREATE FULLTEXT INDEX node_name_and_summary IF NOT EXISTS "
            "FOR (n:Entity) ON EACH [n.name, n.summary, n.group_id]"
        )
        == "CREATE FULLTEXT INDEX node_name_and_summary FOR (n:Entity) ON EACH [n.name, n.summary, n.group_id]"
    )
    assert (
        normalize_graphiti_cypher(
            "CREATE INDEX relation_uuid IF NOT EXISTS FOR ()-[e:RELATES_TO]-() ON (e.uuid)"
        )
        is None
    )
    assert (
        normalize_graphiti_cypher(
            'CALL db.index.fulltext.queryNodes("node_name_and_summary", $query, {limit: $limit}) YIELD node, score'
        )
        == 'CALL db.index.fulltext.queryNodes("node_name_and_summary", $query, $limit) YIELD node, score'
    )


def test_driver_session_clone_indices_and_mvcc_transaction() -> None:
    async def _run() -> None:
        client = _RecordingClient()
        driver = SamyamaDriver(client=client, database="tenant_a", vector_dimensions=4)
        assert driver.database == "tenant_a"

        # Idempotent index provisioning (second call ignores "already exists")
        await driver.build_indices_and_constraints()
        first_ddl_count = len(client.ddls)
        assert first_ddl_count >= 10
        await driver.build_indices_and_constraints()
        assert len(client.ddls) == first_ddl_count

        # Graphiti clones with database=group_id when it writes but not when it
        # searches; both must reach one graph. A session names another graph.
        assert driver.clone("some_group") is driver
        async with driver.session("tenant_b") as sess:
            recs, header, summary = await sess.run(
                "RETURN $dt AS ts, $clean AS s",
                dt=datetime(2026, 12, 27, 10, 0, tzinfo=timezone.utc),
                clean="ab\x00cd",
            )
            assert summary is None
            assert header == ["echo"]
            assert "2026-12-27T10:00:00.000000Z" in recs[0]["echo"]
            assert "\x00" not in recs[0]["echo"]
            assert client.queries[-1][1] == "tenant_b"

        # Embedded: a checkpoint, kept on success and rolled back on exception
        driver = SamyamaDriver.embedded(client=client)
        async with driver.transaction() as tx:
            await tx.run("RETURN 1 AS ok")
        assert client.branch_events[-2:] == ["branch:commit", "branch:exit"]

        with pytest.raises(RuntimeError, match="abort"):
            async with driver.transaction() as tx:
                await tx.run("RETURN 1 AS ok")
                raise RuntimeError("abort")
        assert client.branch_events[-1] == "branch:rollback"

    asyncio.run(_run())


def test_a_statement_graphiti_writes_for_neo4j_is_translated() -> None:
    client = _RecordingClient()
    driver = SamyamaDriver(client=client)

    async def sent(cypher: str, **params: Any) -> list[str]:
        client.queries.clear()
        await driver.execute_query(cypher, routing_="w", **params)
        return [" ".join(q.split()) for q, _ in client.queries]

    async def _run() -> None:
        assert await sent(
            'MERGE (n:Entity {uuid: $d.uuid}) SET n = $d WITH n CALL '
            'db.create.setNodeVectorProperty(n, "name_embedding", $d.name_embedding) RETURN n.uuid',
            d={"uuid": "it's", "name_embedding": [1.0]},
        ) == [
            "MERGE (n:Entity {uuid: 'it\\'s'}) SET n = {`uuid`: 'it\\'s', `name_embedding`: [1.0]} "
            "WITH n SET n.name_embedding = [1.0] RETURN n.uuid"
        ]
        # Labels come from the rows, so one statement per label set, quoted.
        assert await sent(
            "UNWIND $nodes AS node MERGE (n:Entity {uuid: node.uuid}) SET n:$(node.labels)",
            nodes=[{"uuid": "1", "labels": ["B", "A"]}, {"uuid": "2", "labels": ["x`y"]},
                   {"uuid": "3", "labels": ["A", "B"]}],
        ) == [
            "UNWIND [{`uuid`: '1', `labels`: ['B', 'A']}, {`uuid`: '3', `labels`: ['A', 'B']}] AS node "
            "MERGE (n:Entity {uuid: node.uuid}) SET n:`A`:`B`",
            "UNWIND [{`uuid`: '2', `labels`: ['x`y']}] AS node "
            "MERGE (n:Entity {uuid: node.uuid}) SET n:`x``y`",
        ]
        assert await sent(
            "MATCH (n:Entity) WHERE n.uuid IN $u CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF $size ROWS",
            u=["1"], size=100,
        ) == ["MATCH (n:Entity) WHERE n.uuid IN ['1'] DETACH DELETE n"]

    asyncio.run(_run())

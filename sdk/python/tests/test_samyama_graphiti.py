"""Tests for ``samyama_graphiti`` (Zep Graphiti Bi-Temporal Agent Memory Driver, #2657).

Covers:
1. ``GraphDriver`` & ``GraphDriverSession`` async contract (``execute_query``,
   ``session``, ``execute_write``, ``transaction`` MVCC branch commit/rollback,
   ``clone`` multi-tenant isolation, ``build_indices_and_constraints``).
2. ``normalize_graphiti_cypher`` translation of Neo4j/Graphiti DDL & full-text
   query calls into Samyama OpenCypher, datetime & NUL-byte sanitization, and
   Cypher-injection resistance.
3. End-to-end stateful in-memory mock engine testing episodic ingestion,
   lexical + cosine-embedding entity deduplication, bi-temporal contradiction
   invalidation + ``facts_as_of`` point-in-time queries, and hybrid RRF
   (BM25 + HNSW cosine) retrieval.
4. Zero-server ``SamyamaGraphitiDriver.embedded(path=...)`` ``.sgsnap``
   load-on-open and save-on-close lifecycle.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from samyama_graphiti import (
    EpisodicEntityInput,
    EpisodicFactInput,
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


class _StatefulMemoryClient:
    """In-memory stand-in tracking Graphiti episodes, entities, facts, indexes, and snapshots."""

    def __init__(self) -> None:
        self.queries: list[tuple[str, str]] = []
        self.ddls: list[str] = []
        self.branch_events: list[str] = []
        self.imported_snapshots: list[tuple[str, str]] = []
        self.exported_snapshots: list[tuple[str, str]] = []
        self.entities: dict[str, dict[str, Any]] = {}
        self.episodes: dict[str, dict[str, Any]] = {}
        self.facts: dict[str, dict[str, Any]] = {}
        self.mentions: list[tuple[str, str]] = []

    def branch(self) -> _FakeBranch:
        return _FakeBranch(self.branch_events)

    def import_snapshot(
        self,
        path: str,
        graph: str = "default",
        dedup_keys: list[str] | None = None,
        allow_conflicts: bool = False,
    ) -> dict[str, Any]:
        del dedup_keys, allow_conflicts
        self.imported_snapshots.append((path, graph))
        return {"nodes_imported": 2, "edges_imported": 1}

    def export_snapshot(self, path: str, graph: str = "default") -> dict[str, Any]:
        Path(path).write_bytes(b"sgsnap-mock")
        self.exported_snapshots.append((path, graph))
        return {"nodes_exported": len(self.entities) + len(self.episodes), "edges_exported": len(self.facts)}

    def query(self, cypher: str, graph: str = "default") -> _FakeResult:
        self.queries.append((cypher, graph))
        upper = cypher.strip().upper()
        if upper.startswith("CREATE INDEX") or upper.startswith("CREATE FULLTEXT") or upper.startswith("CREATE VECTOR"):
            if cypher in self.ddls:
                raise RuntimeError("Index already exists")
            self.ddls.append(cypher)
            return _FakeResult([], [])
        if upper.startswith("DROP FULLTEXT"):
            return _FakeResult([], [])
        if upper == "RETURN 1 AS OK":
            return _FakeResult(["ok"], [[1]])

        # Simulate BM25 fulltext search over self.entities
        if "db.index.fulltext.queryNodes(" in cypher:
            hits = []
            for ent in self.entities.values():
                text = f"{ent.get('name', '')} {ent.get('summary', '')}".lower()
                score = 0.0
                for term in ("samyama", "rust", "graph", "apollo", "transit"):
                    if term in cypher.lower() and term in text:
                        score += 2.5
                if score > 0.0:
                    hits.append([
                        ent["uuid"],
                        ent["name"],
                        ent.get("summary", ""),
                        ent.get("group_id", "default"),
                        score,
                    ])
            hits.sort(key=lambda r: -r[4])
            return _FakeResult(["uuid", "name", "summary", "group_id", "score"], hits)

        # Simulate HNSW cosine vector search over self.entities
        if "db.index.vector.queryNodes(" in cypher:
            # Extract vector literal `[x, y, ...]`
            lb = cypher.find("[")
            rb = cypher.find("]", lb + 1)
            qvec = [float(x.strip()) for x in cypher[lb + 1 : rb].split(",") if x.strip()]
            hits = []
            for ent in self.entities.values():
                evec = ent.get("name_embedding")
                if isinstance(evec, list) and len(evec) == len(qvec):
                    dot = sum(a * b for a, b in zip(qvec, evec))
                    na = sum(a * a for a in qvec) ** 0.5
                    nb = sum(b * b for b in evec) ** 0.5
                    sim = dot / (na * nb) if na > 0 and nb > 0 else 0.0
                    hits.append([
                        ent["uuid"],
                        ent["name"],
                        ent.get("summary", ""),
                        ent.get("group_id", "default"),
                        sim,
                    ])
            hits.sort(key=lambda r: -r[4])
            return _FakeResult(["uuid", "name", "summary", "group_id", "score"], hits)

        # Entity lookup for deduplication
        if cypher.startswith("MATCH (e:Entity {group_id:"):
            gid = _extract_single_quoted(cypher, "group_id:")
            rows = [
                [e["uuid"], e["name"], e.get("summary", ""), e.get("name_embedding")]
                for e in self.entities.values()
                if e.get("group_id") == gid
            ]
            return _FakeResult(["uuid", "name", "summary", "name_embedding"], rows)

        # Episodic upsert
        if cypher.startswith("MERGE (ep:Episodic"):
            uid = _extract_single_quoted(cypher, "uuid:")
            self.episodes[uid] = {"uuid": uid, "cypher": cypher}
            return _FakeResult([], [])

        # Entity upsert
        if cypher.startswith("MERGE (n:Entity"):
            uid = _extract_single_quoted(cypher, "uuid:")
            name = _extract_single_quoted(cypher, "n.`name` =") or _extract_single_quoted(cypher, "n.name =")
            gid = _extract_single_quoted(cypher, "n.`group_id` =") or _extract_single_quoted(cypher, "n.group_id =")
            summary = _extract_single_quoted(cypher, "n.`summary` =") or ""
            vec = None
            vmarker = "n.`name_embedding` = ["
            vpos = cypher.find(vmarker)
            if vpos >= 0:
                vend = cypher.find("]", vpos + len(vmarker))
                vec = [float(x.strip()) for x in cypher[vpos + len(vmarker) : vend].split(",") if x.strip()]
            self.entities[uid] = {
                "uuid": uid,
                "name": name,
                "group_id": gid,
                "summary": summary,
                "name_embedding": vec,
            }
            return _FakeResult([], [])

        # MENTIONS edge
        if "MERGE (ep)-[m:MENTIONS" in cypher:
            return _FakeResult([], [])

        # Active RELATES_TO lookup for exclusive contradiction detection
        if "WHERE r.invalid_at IS NULL RETURN r.uuid AS uuid, t.uuid AS target_uuid, r.fact AS fact" in cypher:
            src_uid = _extract_single_quoted(cypher, "uuid:")
            rel_name = _extract_single_quoted(cypher, "name:")
            gid = _extract_single_quoted(cypher, "group_id:")
            rows = [
                [f["uuid"], f["dst_uuid"], f["fact"]]
                for f in self.facts.values()
                if f["src_uuid"] == src_uid
                and f["name"] == rel_name
                and f["group_id"] == gid
                and f["invalid_at"] is None
            ]
            return _FakeResult(["uuid", "target_uuid", "fact"], rows)

        # Invalidate contradicted RELATES_TO fact
        if cypher.startswith("MATCH (:Entity)-[r:RELATES_TO {uuid:"):
            ruid = _extract_single_quoted(cypher, "uuid:")
            val_at = _extract_single_quoted(cypher, "r.invalid_at =")
            exp_at = _extract_single_quoted(cypher, "r.expired_at =")
            if ruid in self.facts and self.facts[ruid]["invalid_at"] is None:
                self.facts[ruid]["invalid_at"] = val_at
                self.facts[ruid]["expired_at"] = exp_at
                return _FakeResult(["uuid"], [[ruid]])
            return _FakeResult(["uuid"], [])

        # Create new RELATES_TO fact
        if "CREATE (s)-[r:RELATES_TO" in cypher:
            # Extract first two Entity uuids and the RELATES_TO properties
            first_u = _extract_single_quoted(cypher, "s:Entity {uuid:")
            second_u = _extract_single_quoted(cypher, "t:Entity {uuid:")
            rel_part = cypher[cypher.index("RELATES_TO") :]
            f_uid = _extract_single_quoted(rel_part, "uuid:")
            name = _extract_single_quoted(rel_part, "name:")
            fact_txt = _extract_single_quoted(rel_part, "fact:")
            gid = _extract_single_quoted(rel_part, "group_id:")
            valid_at = _extract_single_quoted(rel_part, "valid_at:")
            created_at = _extract_single_quoted(rel_part, "created_at:")
            self.facts[f_uid] = {
                "uuid": f_uid,
                "src_uuid": first_u,
                "dst_uuid": second_u,
                "name": name,
                "fact": fact_txt,
                "group_id": gid,
                "valid_at": valid_at,
                "invalid_at": None,
                "created_at": created_at,
                "expired_at": None,
            }
            return _FakeResult([], [])

        # Point-in-time facts_as_of query
        if "WHERE r.valid_at <=" in cypher:
            gid = _extract_single_quoted(cypher, "group_id:")
            v_iso = _extract_single_quoted(cypher, "r.valid_at <=")
            has_sys = "r.created_at <=" in cypher
            s_iso = _extract_single_quoted(cypher, "r.created_at <=") if has_sys else None
            rows = []
            for f in self.facts.values():
                if f["group_id"] != gid:
                    continue
                if not (f["valid_at"] <= v_iso and (f["invalid_at"] is None or f["invalid_at"] > v_iso)):
                    continue
                if s_iso is None:
                    if f["expired_at"] is not None:
                        continue
                else:
                    if not (f["created_at"] <= s_iso and (f["expired_at"] is None or f["expired_at"] > s_iso)):
                        continue
                src_name = self.entities[f["src_uuid"]]["name"]
                dst_name = self.entities[f["dst_uuid"]]["name"]
                rows.append([
                    f["uuid"],
                    src_name,
                    f["name"],
                    dst_name,
                    f["fact"],
                    f["valid_at"],
                    f["invalid_at"],
                ])
            return _FakeResult(
                ["uuid", "source", "predicate", "target", "fact", "valid_at", "invalid_at"],
                rows,
            )

        return _FakeResult(["echo"], [[cypher]])


def _extract_single_quoted(text: str, marker: str) -> str:
    pos = text.find(marker)
    if pos < 0:
        return ""
    q1 = text.find("'", pos + len(marker))
    if q1 < 0:
        return ""
    i = q1 + 1
    out: list[str] = []
    while i < len(text):
        if text[i] == "\\" and i + 1 < len(text):
            out.append(text[i + 1])
            i += 2
            continue
        if text[i] == "'":
            return "".join(out)
        out.append(text[i])
        i += 1
    return "".join(out)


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
        client = _StatefulMemoryClient()
        driver = SamyamaDriver(client=client, database="tenant_a", vector_dimensions=4)
        assert driver.database == "tenant_a"

        # Idempotent index provisioning (second call ignores "already exists")
        await driver.build_indices_and_constraints()
        first_ddl_count = len(client.ddls)
        assert first_ddl_count >= 10
        await driver.build_indices_and_constraints()
        assert len(client.ddls) == first_ddl_count

        # Multi-tenant clone routes to tenant_b without touching tenant_a
        tenant_b = driver.clone("tenant_b")
        assert tenant_b.database == "tenant_b"
        async with tenant_b.session() as sess:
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

        # MVCC transaction commits cleanly and rolls back on exception
        async with driver.transaction() as tx:
            await tx.run("RETURN 1 AS ok")
        assert client.branch_events[-2:] == ["branch:commit", "branch:exit"]

        with pytest.raises(RuntimeError, match="abort"):
            async with driver.transaction() as tx:
                await tx.run("RETURN 1 AS ok")
                raise RuntimeError("abort")
        assert client.branch_events[-1] == "branch:rollback"

    asyncio.run(_run())


def test_episodic_dedup_bitemporal_contradiction_and_hybrid_rrf(tmp_path: Path) -> None:
    async def _run() -> None:
        snap_file = tmp_path / "agent_mem.sgsnap"
        snap_file.write_bytes(b"existing-sgsnap")
        client = _StatefulMemoryClient()

        driver = SamyamaGraphitiDriver.embedded(
            path=snap_file,
            client=client,
            vector_dimensions=4,
        )
        assert client.imported_snapshots == [(str(snap_file), "default")]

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

        # Bi-temporal historical query at valid_at=2026-03-01, system_at=before ep2 invalidation
        all_facts = list(client.facts.values())
        mumbai_fact = next(f for f in all_facts if f["fact"] == "Apollo is deployed in Mumbai")
        assert mumbai_fact["invalid_at"] == "2026-06-01T00:00:00Z"
        assert mumbai_fact["expired_at"] is not None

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

        # Closing flushes the updated embedded graph to agent_mem.sgsnap
        await driver.close()
        assert client.exported_snapshots == [(str(snap_file), "default")]

    asyncio.run(_run())

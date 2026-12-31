"""LangGraph checkpoints kept in Samyama (#2134, Samyama Smriti Phase 6).

``SamyamaCheckpointSaver`` implements LangGraph's ``BaseCheckpointSaver``, so a
compiled graph keeps its thread state in a Samyama graph::

    import samyama
    from samyama_integrations.langgraph import SamyamaCheckpointSaver

    client = samyama.SamyamaClient.embedded()      # or SamyamaClient.connect(url)
    graph = builder.compile(checkpointer=SamyamaCheckpointSaver(client))
    graph.invoke(inputs, {"configurable": {"thread_id": "t1"}})

Each checkpoint is one ``:AgentCheckpoint`` node, and each pending write one
``:AgentCheckpointWrite`` node. They are ordinary graph nodes, so they last as
long as the graph does: a server persists them, and an embedded client keeps
them in a snapshot written with ``export_snapshot(path, include_agent_memory=True)``.
Both labels are agent memory (#2242): left out of a default export, since a
checkpoint can hold a user's conversation.

Why records and not #2093's MVCC checkpoints: those live in the process and
a restart discards them, while a LangGraph thread must outlive the process
(Smriti spec §12). Time travel is by checkpoint id, as LangGraph asks.

The client binds no parameters, so every value written into a statement goes
through ``_cypher.literal`` -- the escaping every adapter here uses -- and
cannot change the statement. Thread ids, namespaces and checkpoint ids are
stored as they are, so they can be queried; the serialized checkpoint and
write values are base64.
"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import AsyncIterator, Iterator, Sequence
from typing import Any

from langgraph.checkpoint.base import (
    WRITES_IDX_MAP,
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
    get_checkpoint_id,
    get_checkpoint_metadata,
)

from ._cypher import literal

__all__ = ["SamyamaCheckpointSaver", "CHECKPOINT_LABEL", "WRITE_LABEL"]

#: The labels; both are on the engine's agent-memory list.
CHECKPOINT_LABEL = "AgentCheckpoint"
WRITE_LABEL = "AgentCheckpointWrite"


def _blob(typed: tuple[str, bytes]) -> str:
    """A serializer's ``(type, bytes)`` as one string: ``type:base64``."""
    kind, data = typed
    return f"{kind}:{base64.b64encode(data).decode('ascii')}"


def _unblob(text: str) -> tuple[str, bytes]:
    kind, _, data = text.rpartition(":")
    return kind, base64.b64decode(data.encode("ascii"))


class SamyamaCheckpointSaver(BaseCheckpointSaver[str]):
    """A LangGraph checkpointer over a Samyama client (embedded or remote)."""

    def __init__(self, client: Any, *, graph: str = "default", serde: Any = None) -> None:
        super().__init__(serde=serde)
        self.client = client
        self.graph = graph
        # Lookups are by thread (and namespace, and id); an index keeps them
        # from reading every node. Created once per graph; an index that
        # already exists is not an error worth failing a saver over.
        for label in (CHECKPOINT_LABEL, WRITE_LABEL):
            try:
                self._q(f"CREATE INDEX ON :{label}(thread)")
            except Exception:  # noqa: BLE001 -- already there, or not supported remotely
                pass

    # ----------------------------------------------------------- internals --

    def _q(self, cypher: str):
        return self.client.query(cypher, self.graph)

    def _rows(self, cypher: str) -> list[dict[str, Any]]:
        r = self._q(cypher)
        return [dict(zip(r.columns, row)) for row in r.records]

    @staticmethod
    def _where(thread_id: str | None, ns: str | None = None, checkpoint_id: str | None = None, var: str = "c") -> str:
        parts = []
        if thread_id is not None:
            parts.append(f"{var}.thread = {literal(thread_id)}")
        if ns is not None:
            parts.append(f"{var}.ns = {literal(ns)}")
        if checkpoint_id is not None:
            parts.append(f"{var}.checkpoint_id = {literal(checkpoint_id)}")
        return (" WHERE " + " AND ".join(parts)) if parts else ""

    def _checkpoints(self, thread_id: str | None, ns: str | None, checkpoint_id: str | None = None) -> list[dict[str, Any]]:
        """Stored checkpoints matching the keys given, newest first."""
        rows = self._rows(
            f"MATCH (c:{CHECKPOINT_LABEL}){self._where(thread_id, ns, checkpoint_id)} "
            "RETURN c.thread AS thread, c.ns AS ns, c.checkpoint_id AS id, c.parent_id AS parent, "
            "c.checkpoint AS checkpoint, c.metadata AS metadata"
        )
        out = []
        for r in rows:
            out.append(
                {
                    "thread_id": r["thread"],
                    "ns": r["ns"],
                    "id": r["id"],
                    "parent": r["parent"] if r["parent"] else None,
                    "checkpoint": r["checkpoint"],
                    "metadata": r["metadata"],
                }
            )
        # Checkpoint ids are time-ordered (uuid6), as LangGraph's own savers
        # rely on: the largest is the latest.
        out.sort(key=lambda c: c["id"], reverse=True)
        return out

    def _writes(self, thread_id: str, ns: str, checkpoint_id: str) -> list[tuple[str, str, Any]]:
        rows = self._rows(
            f"MATCH (w:{WRITE_LABEL}){self._where(thread_id, ns, checkpoint_id, var='w')} "
            "RETURN w.task_id AS task, w.idx AS idx, w.channel AS channel, w.value AS value"
        )
        rows.sort(key=lambda r: (r["task"], r["idx"]))
        return [(r["task"], r["channel"], self.serde.loads_typed(_unblob(r["value"]))) for r in rows]

    def _tuple(self, c: dict[str, Any]) -> CheckpointTuple:
        def config(checkpoint_id: str) -> dict:
            return {"configurable": {"thread_id": c["thread_id"], "checkpoint_ns": c["ns"], "checkpoint_id": checkpoint_id}}

        return CheckpointTuple(
            config=config(c["id"]),
            checkpoint=self.serde.loads_typed(_unblob(c["checkpoint"])),
            metadata=self.serde.loads_typed(_unblob(c["metadata"])),
            parent_config=config(c["parent"]) if c["parent"] else None,
            pending_writes=self._writes(c["thread_id"], c["ns"], c["id"]),
        )

    # ---------------------------------------------------------------- sync --

    def get_tuple(self, config: dict) -> CheckpointTuple | None:
        conf = config["configurable"]
        found = self._checkpoints(conf["thread_id"], conf.get("checkpoint_ns", ""), get_checkpoint_id(config))
        return self._tuple(found[0]) if found else None

    def list(
        self,
        config: dict | None,
        *,
        filter: dict[str, Any] | None = None,
        before: dict | None = None,
        limit: int | None = None,
    ) -> Iterator[CheckpointTuple]:
        conf = (config or {}).get("configurable", {})
        found = self._checkpoints(conf.get("thread_id"), conf.get("checkpoint_ns"), get_checkpoint_id(config) if config else None)
        before_id = get_checkpoint_id(before) if before else None
        for c in found:
            if before_id and c["id"] >= before_id:
                continue
            if filter:
                metadata = self.serde.loads_typed(_unblob(c["metadata"]))
                if not all(metadata.get(k) == v for k, v in filter.items()):
                    continue
            if limit is not None:
                if limit <= 0:
                    return
                limit -= 1
            yield self._tuple(c)

    def put(
        self,
        config: dict,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> dict:
        conf = config["configurable"]
        thread_id, ns = conf["thread_id"], conf.get("checkpoint_ns", "")
        parent = conf.get("checkpoint_id")
        checkpoint_id = checkpoint["id"]
        props = {
            "thread": thread_id,
            "ns": ns,
            "checkpoint_id": checkpoint_id,
            "parent_id": parent if parent else "",
            "checkpoint": _blob(self.serde.dumps_typed(checkpoint)),
            "metadata": _blob(self.serde.dumps_typed(get_checkpoint_metadata(config, metadata))),
        }
        # The same id again replaces it, as a dict assignment would.
        self._q(
            f"MATCH (c:{CHECKPOINT_LABEL}){self._where(thread_id, ns, checkpoint_id)} DETACH DELETE c"
        )
        body = ", ".join(f"{k}: {literal(v)}" for k, v in props.items())
        self._q(f"CREATE (:{CHECKPOINT_LABEL} {{{body}}})")
        return {"configurable": {"thread_id": thread_id, "checkpoint_ns": ns, "checkpoint_id": checkpoint_id}}

    def put_writes(
        self,
        config: dict,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        conf = config["configurable"]
        thread_id, ns, checkpoint_id = conf["thread_id"], conf.get("checkpoint_ns", ""), conf["checkpoint_id"]
        existing = {
            (r["task"], r["idx"])
            for r in self._rows(
                f"MATCH (w:{WRITE_LABEL}){self._where(thread_id, ns, checkpoint_id, var='w')} "
                "RETURN w.task_id AS task, w.idx AS idx"
            )
        }
        for i, (channel, value) in enumerate(writes):
            idx = WRITES_IDX_MAP.get(channel, i)
            # A special write (an error, an interrupt) is replaced; a regular
            # one already stored is kept, as LangGraph's savers do.
            if idx >= 0 and (task_id, idx) in existing:
                continue
            where = self._where(thread_id, ns, checkpoint_id, var="w")
            self._q(
                f"MATCH (w:{WRITE_LABEL}){where} AND w.task_id = {literal(task_id)} AND w.idx = {idx} DETACH DELETE w"
            )
            fields = {
                "thread": thread_id,
                "ns": ns,
                "checkpoint_id": checkpoint_id,
                "task_id": task_id,
                "task_path": task_path,
                "channel": channel,
                "value": _blob(self.serde.dumps_typed(value)),
            }
            body = ", ".join(f"{k}: {literal(v)}" for k, v in fields.items())
            self._q(f"CREATE (:{WRITE_LABEL} {{{body}, idx: {idx}}})")

    def delete_thread(self, thread_id: str) -> None:
        for label in (CHECKPOINT_LABEL, WRITE_LABEL):
            self._q(f"MATCH (c:{label}){self._where(thread_id)} DETACH DELETE c")

    def copy_thread(self, source_thread_id: str, target_thread_id: str) -> None:
        """Fork a thread: every checkpoint and write, so the target's chain is
        complete (LangGraph's DeltaChannel needs the ancestors too)."""
        for label in (CHECKPOINT_LABEL, WRITE_LABEL):
            self._q(
                f"MATCH (c:{label}){self._where(source_thread_id)} "
                f"CREATE (n:{label}) SET n = properties(c), n.thread = {literal(target_thread_id)}"
            )

    def delete_for_runs(self, run_ids: Sequence[str]) -> None:
        runs = set(run_ids)
        for c in self._checkpoints(None, None):
            metadata = self.serde.loads_typed(_unblob(c["metadata"]))
            if metadata.get("run_id") in runs:
                for label in (CHECKPOINT_LABEL, WRITE_LABEL):
                    self._q(
                        f"MATCH (c:{label}){self._where(c['thread_id'], c['ns'], c['id'])} DETACH DELETE c"
                    )

    def prune(self, thread_ids: Sequence[str], *, strategy: str = "keep_latest") -> None:
        """``delete`` removes every checkpoint of the threads; ``keep_latest``
        keeps the newest per namespace with its whole parent chain, so a
        DeltaChannel can still be rebuilt (LangGraph's warning on ``prune``)."""
        if strategy not in ("keep_latest", "delete"):
            raise ValueError(f"unknown prune strategy {strategy!r}; use 'keep_latest' or 'delete'")
        for thread_id in thread_ids:
            if strategy == "delete":
                self.delete_thread(thread_id)
                continue
            found = self._checkpoints(thread_id, None)
            by_id = {(c["ns"], c["id"]): c for c in found}
            keep: set[tuple[str, str]] = set()
            for ns in {c["ns"] for c in found}:
                head = max((c for c in found if c["ns"] == ns), key=lambda c: c["id"])
                node = head
                while node is not None:
                    keep.add((ns, node["id"]))
                    node = by_id.get((ns, node["parent"])) if node["parent"] else None
            for (ns, cid) in by_id:
                if (ns, cid) not in keep:
                    for label in (CHECKPOINT_LABEL, WRITE_LABEL):
                        self._q(f"MATCH (c:{label}){self._where(thread_id, ns, cid)} DETACH DELETE c")

    # --------------------------------------------------------------- async --
    # The client is synchronous; each call runs on a worker thread.

    async def aget_tuple(self, config: dict) -> CheckpointTuple | None:
        return await asyncio.to_thread(self.get_tuple, config)

    async def alist(
        self,
        config: dict | None,
        *,
        filter: dict[str, Any] | None = None,
        before: dict | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[CheckpointTuple]:
        items = await asyncio.to_thread(lambda: list(self.list(config, filter=filter, before=before, limit=limit)))
        for item in items:
            yield item

    async def aput(self, config: dict, checkpoint: Checkpoint, metadata: CheckpointMetadata, new_versions: ChannelVersions) -> dict:
        return await asyncio.to_thread(self.put, config, checkpoint, metadata, new_versions)

    async def aput_writes(self, config: dict, writes: Sequence[tuple[str, Any]], task_id: str, task_path: str = "") -> None:
        await asyncio.to_thread(self.put_writes, config, writes, task_id, task_path)

    async def adelete_thread(self, thread_id: str) -> None:
        await asyncio.to_thread(self.delete_thread, thread_id)

    async def acopy_thread(self, source_thread_id: str, target_thread_id: str) -> None:
        await asyncio.to_thread(self.copy_thread, source_thread_id, target_thread_id)

    async def adelete_for_runs(self, run_ids: Sequence[str]) -> None:
        await asyncio.to_thread(self.delete_for_runs, run_ids)

    async def aprune(self, thread_ids: Sequence[str], *, strategy: str = "keep_latest") -> None:
        await asyncio.to_thread(self.prune, thread_ids, strategy=strategy)

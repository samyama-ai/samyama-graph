"""Google ADK memory kept in Samyama Smriti (#2134, Smriti Phase 6).

``SamyamaMemoryService`` implements Google ADK's ``BaseMemoryService``, the
long-term memory a ``Runner`` hands to its agents (the ``load_memory`` and
``preload_memory`` tools search it)::

    import samyama
    from google.adk.runners import Runner
    from samyama_integrations.adk_memory import SamyamaMemoryService

    client = samyama.SamyamaClient.embedded()      # or SamyamaClient.connect(url)
    memory = SamyamaMemoryService(client)
    runner = Runner(agent=agent, app_name="helpdesk",
                    session_service=sessions, memory_service=memory)
    ...
    await memory.add_session_to_memory(session)    # after a conversation

It stands alone: it needs neither the google-genai toolset adapter nor
anything else of ADK's beyond the memory classes, so it works with any ADK
agent.

What is stored, so it can be read with plain Cypher:

* every event with text is one ``:AgentEpisode``, written by
  ``agent.memory.remember`` (#2099) in the ADK session's id as its Smriti
  ``session_id``, with ``namespace`` = the ADK ``app_name``, ``user_id`` =
  the ADK ``user_id`` and ``visibility: 'user'``, so it is the user's memory
  across their sessions. Its ``content`` is the event's text (its text parts,
  thoughts left out, joined by spaces), so ``agent.memory.recall`` finds it as
  it finds any other episode, and ``observed_at`` is the event's time;
* on the same node, the event itself: ``adk_event_id``, ``adk_author``,
  ``adk_timestamp`` (ISO 8601, as ADK's own services format it) and
  ``adk_content`` (the ``google.genai.types.Content`` as JSON, without its
  thought parts), so a search returns the content exactly as it was put, and
  ``adk_metadata`` (JSON: what a search returns as ``custom_metadata``).

An event with no text -- a function call or response, an image -- is not
stored: recall matches text, so nothing could find it, and ADK's in-memory and
SQLite services do not return one either. Thought parts are the model's own
reasoning and are left out of what is stored, as those services leave them out
of what they return.

``AgentEpisode`` is agent memory (#2242): left out of a default export, since
a conversation is a user's data, and kept in one written with
``export_snapshot(path, include_agent_memory=True)``.

``add_session_to_memory(session)`` may be called again and again during a
session's life, as ADK expects. An event is keyed by (app, user, session,
event id): one already stored is left alone, or updated in place when its
text, author or time changed, so re-adding never duplicates. Events a rewind
took back (``actions.rewind_before_invocation_id``) are deleted, as ADK's
SQLite service deletes them. ``add_events_to_memory`` adds a delta the same
way; without a ``session_id`` the events go under the Smriti session
``adk-memory``. ``add_memory`` writes ``MemoryEntry`` items directly, under
that session too, keyed by the entry's ``id`` (or, without one, a hash of its
author, time and content, as ADK's SQLite service keys an event without one).

``search_memory(app_name, user_id, query)`` asks ``agent.memory.recall`` with
the reader scope ``{user_id, namespace: app_name}`` and keeps the episodes this
service wrote for that same app and user: recall's ``user`` visibility does not
look at the namespace, so the app is checked on the node as well, and another
user's or another app's memory never comes back. Matches are ranked by
recall's score -- the share of the query's words the event contains, the order
ADK's in-memory service ranks by -- ties oldest first, and the best ``top_k``
(default 10, as that service) come back. Each is a ``MemoryEntry`` with the
exact ``content``, ``author`` and ``timestamp``, ``id`` = the event id (what
``delete_memory`` takes) and ``custom_metadata`` = ``{session_id,
event_id}``. Recall tokenizes on letters and digits (``src/agent/smriti.rs``),
so a Chinese or Japanese phrase written without spaces is one word to it,
where ADK's in-memory service splits Latin runs out of it.

Recall is asked for its most rows (1000) and the scope check runs on those, so
an app's matches could be crowded out only by more than a thousand better
matches the same user has in other apps. Two writers adding the same session
at the same moment can both find an event missing and store it twice; one
writer per session -- what a ``Runner`` is -- cannot.

``delete_memory(app_name, user_id, memory_id)`` forgets one event: its text,
content, author and time are cleared from the episode, which stays only as a
marker (``adk_forgotten: true``) so that adding the session again does not
bring the memory back, as ADK's in-memory service keeps it from coming back.

The client is synchronous and releases the GIL while a query runs, so each
method runs its statements on a worker thread (``asyncio.to_thread``): the
event loop, and the agents on it, keep running while the graph works.

The client binds no parameters here, so every value written into a statement
goes through ``_cypher.literal`` -- the escaping every adapter here uses --
and cannot change the statement.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional

from ._cypher import literal, rows

try:  # pragma: no cover - which branch runs depends on the environment
    from google.adk.memory.base_memory_service import (
        BaseMemoryService,
        SearchMemoryResponse,
    )
    from google.adk.memory.memory_entry import MemoryEntry
    from google.genai import types
except ImportError as exc:  # pragma: no cover
    raise ImportError(
        "samyama_integrations.adk_memory needs google-adk: "
        "pip install 'samyama[adk]'"
    ) from exc

try:  # pragma: no cover - rewinds arrived after ADK 1.0
    from google.adk.events._rewind_events import get_active_events as _live_events
except ImportError:  # pragma: no cover

    def _live_events(events: List[Any]) -> List[Any]:
        return list(events)


__all__ = [
    "SamyamaMemoryService",
    "EPISODE_LABEL",
    "DEFAULT_TOP_K",
    "NO_SESSION",
]

#: The label every event is stored under: the episode ``remember`` writes.
EPISODE_LABEL = "AgentEpisode"
#: How many memories a search returns, unless given (as InMemoryMemoryService).
DEFAULT_TOP_K = 10
#: The Smriti session for events added without one and for ``add_memory``.
NO_SESSION = "adk-memory"
#: The most rows ``agent.memory.recall`` returns (``MAX_K`` in
#: ``src/agent/smriti.rs``); the scope check runs on these.
_RECALL_K = 1000


def _iso(seconds: float) -> str:
    """An event time as ADK's services format it (local time, ISO 8601)."""
    return datetime.fromtimestamp(seconds).isoformat()


def _now() -> float:
    return datetime.now(timezone.utc).timestamp()


def _visible(content: Optional[types.Content]) -> Optional[types.Content]:
    """*content* without its thought parts; ``None`` when it has no text."""
    if content is None or not content.parts:
        return None
    parts = [p for p in content.parts if not p.thought]
    if not any(p.text and p.text.strip() for p in parts):
        return None
    return content.model_copy(deep=True, update={"parts": parts})


def _text(content: types.Content) -> str:
    """What recall matches: the text parts, joined by spaces."""
    return " ".join(p.text.strip() for p in content.parts if p.text and p.text.strip())


class _Record:
    """One memory to store: an event, or a ``MemoryEntry`` given directly."""

    __slots__ = ("key", "content", "author", "timestamp", "observed_at", "metadata")

    def __init__(
        self,
        key: str,
        content: types.Content,
        author: Optional[str],
        timestamp: str,
        observed_at: int,
        metadata: Dict[str, Any],
    ) -> None:
        self.key = key
        self.content = content
        self.author = author
        self.timestamp = timestamp
        self.observed_at = observed_at
        self.metadata = metadata

    def payload(self) -> Dict[str, Any]:
        """The ``adk_*`` properties, as stored."""
        return {
            "adk_event_id": self.key,
            "adk_author": self.author,
            "adk_timestamp": self.timestamp,
            "adk_content": self.content.model_dump_json(exclude_none=True),
            "adk_metadata": json.dumps(self.metadata, sort_keys=True),
        }


class SamyamaMemoryService(BaseMemoryService):
    """Google ADK's ``BaseMemoryService`` over Smriti episodic memory.

    Args:
        client: a ``samyama.SamyamaClient``, embedded or remote.
        graph: the graph (tenant) to read and write. Default ``"default"``.
        top_k: the most memories ``search_memory`` returns (1 to 1000).
    """

    def __init__(self, client: Any, *, graph: str = "default", top_k: int = DEFAULT_TOP_K):
        if client is None:
            raise ValueError(
                "SamyamaMemoryService needs a client: SamyamaClient.embedded() or .connect(url)"
            )
        if isinstance(top_k, bool) or not isinstance(top_k, int) or not 1 <= top_k <= _RECALL_K:
            raise ValueError(f"top_k must be an integer from 1 to {_RECALL_K}, got {top_k!r}")
        self.client = client
        self.graph = graph
        self.top_k = top_k
        # Events are looked up by session; an index keeps that from reading
        # every episode. One that already exists is not an error.
        try:
            self._q(f"CREATE INDEX ON :{EPISODE_LABEL}(session_id)")
        except Exception:  # noqa: BLE001 -- already there, or refused remotely
            pass

    # ----------------------------------------------------------- internals --

    def _q(self, cypher: str) -> Any:
        return self.client.query(cypher, self.graph)

    def _rows(self, cypher: str) -> List[Dict[str, Any]]:
        return rows(self._q(cypher))

    @staticmethod
    def _scope(app_name: str, user_id: str) -> None:
        for name, value in (("app_name", app_name), ("user_id", user_id)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be a non-empty string, got {value!r}")

    @staticmethod
    def _owned(app_name: str, user_id: str, var: str = "e") -> str:
        """The condition that an episode is this service's, for this app and user."""
        return (
            f"{var}.namespace = {literal(app_name)} AND {var}.user_id = {literal(user_id)} "
            f"AND {var}.adk_event_id IS NOT NULL"
        )

    def _event_records(self, events: Iterable[Any], session_id: Optional[str]) -> List[_Record]:
        out = []
        for event in events:
            content = _visible(event.content)
            if content is None:
                continue
            seconds = float(event.timestamp) if event.timestamp is not None else _now()
            out.append(
                _Record(
                    key=event.id,
                    content=content,
                    author=event.author or None,
                    timestamp=_iso(seconds),
                    observed_at=int(seconds * 1000),
                    metadata={"session_id": session_id, "event_id": event.id},
                )
            )
        return out

    def _write(
        self,
        app_name: str,
        user_id: str,
        session: str,
        records: Sequence[_Record],
        rewound: Iterable[str] = (),
    ) -> None:
        """Store *records* in *session*, keyed by their keys, and delete the
        events in *rewound*."""
        self._scope(app_name, user_id)
        rewound = sorted(set(rewound))
        if not records and not rewound:
            return
        mine = f"e.session_id = {literal(session)} AND {self._owned(app_name, user_id)}"
        if rewound:
            self._q(
                f"MATCH (e:{EPISODE_LABEL}) WHERE {mine} "
                f"AND e.adk_event_id IN {literal(rewound)} DETACH DELETE e"
            )
        stored: Dict[str, Dict[str, Any]] = {}
        for r in self._rows(
            f"MATCH (e:{EPISODE_LABEL}) WHERE {mine} "
            "RETURN e.adk_event_id AS k, id(e) AS id, e.adk_forgotten AS forgotten, "
            "e.adk_author AS author, e.adk_timestamp AS ts, e.adk_content AS content, "
            "e.adk_metadata AS metadata"
        ):
            stored.setdefault(r["k"], r)
        seen = set()
        for record in records:
            if record.key in seen:  # the first copy of an event wins, as in ADK
                continue
            seen.add(record.key)
            payload = record.payload()
            have = stored.get(record.key)
            if have is not None:
                if have["forgotten"]:
                    continue
                same = (
                    have["author"] == payload["adk_author"]
                    and have["ts"] == payload["adk_timestamp"]
                    and have["content"] == payload["adk_content"]
                    and have["metadata"] == payload["adk_metadata"]
                )
                if not same:
                    sets = ", ".join(f"e.{k} = {literal(v)}" for k, v in payload.items())
                    self._q(
                        f"MATCH (e:{EPISODE_LABEL}) WHERE id(e) = {int(have['id'])} "
                        f"SET e.content = {literal(_text(record.content))}, "
                        f"e.observed_at = {int(record.observed_at)}, {sets}"
                    )
                continue
            episode = {
                "content": _text(record.content),
                "user_id": user_id,
                "namespace": app_name,
                "visibility": "user",
                "observed_at": record.observed_at,
            }
            sets = ", ".join(f"e.{k} = {literal(v)}" for k, v in payload.items())
            self._q(
                "CALL agent.memory.remember("
                f"{literal(session)}, {literal(episode)}, [], [], null) "
                f"YIELD episode_id MATCH (e:{EPISODE_LABEL}) WHERE id(e) = episode_id "
                f"SET {sets}"
            )

    def _add_session(self, session: Any) -> None:
        live = _live_events(list(session.events))
        live_ids = {e.id for e in live}
        self._write(
            session.app_name,
            session.user_id,
            session.id,
            self._event_records(live, session.id),
            rewound=[e.id for e in session.events if e.id not in live_ids],
        )

    def _entry_records(self, memories: Sequence[MemoryEntry]) -> List[_Record]:
        out = []
        for entry in memories:
            content = _visible(entry.content)
            if content is None:
                continue
            content_json = content.model_dump_json(exclude_none=True)
            key = entry.id
            if not key:
                seed = f"{entry.author or ''}:{entry.timestamp or ''}:{content_json}"
                key = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:32]
            observed = None
            if entry.timestamp:
                try:
                    observed = datetime.fromisoformat(entry.timestamp).timestamp()
                except ValueError:
                    observed = None
            if observed is None:
                observed = _now()
            out.append(
                _Record(
                    key=key,
                    content=content,
                    author=entry.author or None,
                    timestamp=entry.timestamp or _iso(observed),
                    observed_at=int(observed * 1000),
                    metadata=dict(entry.custom_metadata or {}),
                )
            )
        return out

    def _search(self, app_name: str, user_id: str, query: str) -> List[MemoryEntry]:
        self._scope(app_name, user_id)
        # Recall refuses a query with no words; it would match nothing.
        if not isinstance(query, str) or not any(c.isalnum() for c in query):
            return []
        scope = {"user_id": user_id, "namespace": app_name}
        found = self._rows(
            "CALL agent.memory.recall("
            f"{literal(query)}, null, null, null, {_RECALL_K}, 0, {literal(scope)}) "
            "YIELD node, score "
            f"WITH node, score WHERE {self._owned(app_name, user_id, 'node')} "
            "AND node.adk_content IS NOT NULL "
            "RETURN node.adk_event_id AS id, node.adk_content AS content, "
            "node.adk_author AS author, node.adk_timestamp AS ts, "
            "node.adk_metadata AS metadata, score, id(node) AS nid"
        )
        # Best first; ties oldest first, as ADK's in-memory service keeps them.
        found.sort(key=lambda r: (-r["score"], r["nid"]))
        return [
            MemoryEntry(
                id=r["id"],
                content=types.Content.model_validate_json(r["content"]),
                author=r["author"],
                timestamp=r["ts"],
                custom_metadata=json.loads(r["metadata"]) if r["metadata"] else {},
            )
            for r in found[: self.top_k]
        ]

    def _forget(self, app_name: str, user_id: str, memory_id: str) -> None:
        self._scope(app_name, user_id)
        self._q(
            f"MATCH (e:{EPISODE_LABEL}) WHERE {self._owned(app_name, user_id)} "
            f"AND e.adk_event_id = {literal(memory_id)} "
            "SET e.content = '', e.adk_forgotten = true, e.adk_content = null, "
            "e.adk_author = null, e.adk_timestamp = null, e.adk_metadata = null"
        )

    # ------------------------------------------------------------- the API --

    async def add_session_to_memory(self, session: Any) -> None:
        """Store the session's events with text; re-adding never duplicates."""
        await asyncio.to_thread(self._add_session, session)

    async def add_events_to_memory(
        self,
        *,
        app_name: str,
        user_id: str,
        events: Sequence[Any],
        session_id: Optional[str] = None,
        custom_metadata: Optional[Mapping[str, object]] = None,
    ) -> None:
        """Store *events* as a delta. ``custom_metadata`` is not used."""
        del custom_metadata
        records = self._event_records(events, session_id or None)
        await asyncio.to_thread(
            self._write, app_name, user_id, session_id or NO_SESSION, records
        )

    async def add_memory(
        self,
        *,
        app_name: str,
        user_id: str,
        memories: Sequence[MemoryEntry],
        custom_metadata: Optional[Mapping[str, object]] = None,
    ) -> None:
        """Store *memories* directly. ``custom_metadata`` is not used; each
        entry's own ``custom_metadata`` is kept and returned by a search."""
        del custom_metadata
        records = self._entry_records(memories)
        await asyncio.to_thread(self._write, app_name, user_id, NO_SESSION, records)

    async def search_memory(
        self, *, app_name: str, user_id: str, query: str
    ) -> SearchMemoryResponse:
        """The user's memories in this app that best match *query*."""
        memories = await asyncio.to_thread(self._search, app_name, user_id, query)
        return SearchMemoryResponse(memories=memories)

    async def delete_memory(
        self, *, app_name: str, user_id: str, memory_id: Optional[str] = None
    ) -> None:
        """Forget the memory with this id (an event id, as a search returns)."""
        if not memory_id:
            return
        await asyncio.to_thread(self._forget, app_name, user_id, memory_id)

"""Async SSE consumer for `/api/subscribe` subgraph & query change-feeds (VIS-14 / API-07, #2647).

Provides ``GraphDeltaFrame``, ``parse_sse_frames``, and ``subscribe_deltas`` with
bounded `asyncio.Queue` backpressure and automatic `Last-Event-ID: <mvcc_seq>`
watermark resumption — usable directly over HTTP without requiring the compiled
native extension, and re-exported by ``samyama_aio.subscribe``.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import json
import threading
import urllib.request
from dataclasses import dataclass
from typing import Any, AsyncIterator, Dict, Iterable, List, Optional, Sequence, Tuple


@dataclass(frozen=True)
class GraphDeltaFrame:
    """One coalesced MVCC-watermarked subgraph or query delta frame."""

    frame_type: str
    mvcc_seq: int
    from_mvcc_seq: Optional[int]
    server_time_ms: int
    nodes_added: List[Dict[str, Any]]
    nodes_updated: List[Dict[str, Any]]
    nodes_evicted: List[int]
    edges_added: List[Dict[str, Any]]
    edges_updated: List[Dict[str, Any]]
    edges_evicted: List[int]
    rows: Optional[List[List[Any]]] = None

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "GraphDeltaFrame":
        return cls(
            frame_type=str(raw.get("frame_type", "delta")),
            mvcc_seq=int(raw.get("mvcc_seq", 0)),
            from_mvcc_seq=(
                int(raw["from_mvcc_seq"])
                if raw.get("from_mvcc_seq") is not None
                else None
            ),
            server_time_ms=int(raw.get("server_time_ms", 0)),
            nodes_added=list(raw.get("nodes_added", [])),
            nodes_updated=list(raw.get("nodes_updated", [])),
            nodes_evicted=[int(x) for x in raw.get("nodes_evicted", [])],
            edges_added=list(raw.get("edges_added", [])),
            edges_updated=list(raw.get("edges_updated", [])),
            edges_evicted=[int(x) for x in raw.get("edges_evicted", [])],
            rows=raw.get("rows"),
        )


def parse_sse_frames(lines: Iterable[str]) -> Iterable[GraphDeltaFrame]:
    """Incremental Server-Sent Events parser yielding ``GraphDeltaFrame`` objects."""
    data_lines: List[str] = []
    event_id: Optional[int] = None

    for raw_line in lines:
        line = raw_line.rstrip("\r\n")
        if not line:
            if data_lines:
                payload = json.loads("\n".join(data_lines))
                if event_id is not None and "mvcc_seq" not in payload:
                    payload["mvcc_seq"] = event_id
                yield GraphDeltaFrame.from_dict(payload)
                data_lines.clear()
                event_id = None
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        if value.startswith(" "):
            value = value[1:]
        if field == "data":
            data_lines.append(value)
        elif field == "id":
            try:
                event_id = int(value.strip())
            except ValueError:
                pass

    if data_lines:
        payload = json.loads("\n".join(data_lines))
        if event_id is not None and "mvcc_seq" not in payload:
            payload["mvcc_seq"] = event_id
        yield GraphDeltaFrame.from_dict(payload)


async def subscribe_deltas(
    base_url: str,
    *,
    mode: Optional[str] = None,
    graph: str = "default",
    node_ids: Sequence[int] = (),
    edge_ids: Sequence[int] = (),
    seed_nodes: Sequence[int] = (),
    hops: int = 1,
    bbox: Optional[Tuple[float, float, float, float]] = None,
    hierarchy_index: Optional[str] = None,
    hierarchy_root: Optional[int] = None,
    query: Optional[str] = None,
    params: Optional[Dict[str, Any]] = None,
    frame_interval_ms: int = 100,
    since_mvcc_seq: Optional[int] = None,
    redact_pii: bool = False,
    max_frames: Optional[int] = None,
    token: Optional[str] = None,
    max_queue_size: int = 32,
) -> AsyncIterator[GraphDeltaFrame]:
    """Stream ``GraphDeltaFrame`` updates from ``POST /api/subscribe`` with backpressure."""
    body: Dict[str, Any] = {
        "graph": graph,
        "frame_interval_ms": int(frame_interval_ms),
        "redact_pii": bool(redact_pii),
    }
    if mode is not None:
        body["mode"] = mode
    if node_ids:
        body["node_ids"] = [int(x) for x in node_ids]
    if edge_ids:
        body["edge_ids"] = [int(x) for x in edge_ids]
    if seed_nodes:
        body["seed_nodes"] = [int(x) for x in seed_nodes]
        body["hops"] = int(hops)
    if bbox is not None:
        body["bbox"] = [float(c) for c in bbox]
    if hierarchy_index is not None:
        body["hierarchy_index"] = hierarchy_index
    if hierarchy_root is not None:
        body["hierarchy_root"] = int(hierarchy_root)
    if query is not None:
        body["query"] = query
    if params:
        body["params"] = params
    if max_frames is not None:
        body["max_frames"] = int(max_frames)

    headers: Dict[str, str] = {
        "Content-Type": "application/json",
        "Accept": "text/event-stream",
    }
    if since_mvcc_seq is not None:
        headers["Last-Event-ID"] = str(int(since_mvcc_seq))
    if token:
        headers["Authorization"] = f"Bearer {token}"

    url = base_url.rstrip("/") + "/api/subscribe"
    encoded = json.dumps(body).encode("utf-8")

    loop = asyncio.get_running_loop()
    queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=max(1, int(max_queue_size)))
    stopped = threading.Event()
    sentinel = object()

    def _put(item: Any) -> None:
        """Hand ``item`` to the consumer, or give up once it has left."""
        future = asyncio.run_coroutine_threadsafe(queue.put(item), loop)
        while not stopped.is_set():
            try:
                future.result(timeout=0.1)
                return
            except concurrent.futures.TimeoutError:
                continue
        future.cancel()

    def _reader() -> None:
        req = urllib.request.Request(url, data=encoded, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                def _iter_lines() -> Iterable[str]:
                    while not stopped.is_set():
                        raw = resp.readline()
                        if not raw:
                            break
                        yield raw.decode("utf-8")

                for frame in parse_sse_frames(_iter_lines()):
                    if stopped.is_set():
                        return
                    _put(frame)
        except BaseException as exc:
            if not stopped.is_set():
                _put(exc)
        finally:
            if not stopped.is_set():
                _put(sentinel)

    # A daemon thread, not the default executor: a reader waiting on a quiet
    # stream leaves at its next line, and closing the loop must not wait for it.
    threading.Thread(target=_reader, name="samyama-subscribe", daemon=True).start()
    try:
        while True:
            item = await queue.get()
            if item is sentinel:
                break
            if isinstance(item, BaseException):
                raise item
            yield item
    finally:
        stopped.set()

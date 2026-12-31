"""Async surface for the Samyama Python SDK (API-12).

``samyama.SamyamaClient`` is a compiled extension whose methods block. In an
asyncio application every one of those calls stops the event loop for as long
as the query runs, so a web handler that reads the graph stalls every other
request in the same process.

This module is the asyncio-shaped view of the same client. Each method runs the
blocking call on a worker thread and awaits it, so the loop keeps running::

    from samyama_aio import AsyncSamyamaClient

    async with await AsyncSamyamaClient.embedded() as db:
        result = await db.query("MATCH (n) RETURN count(n) AS n")

Why this is not just a wrapper
------------------------------

Moving a call to a thread does nothing on its own if the call holds the GIL,
and until samyama-graph#1436 every method here did: measured on a 1.28 s query,
another Python thread advanced **once** instead of the ~1,000 times it would
have if it were running. The extension now releases the GIL around the blocking
work, and the same measurement gives 1,310. Without that change this module
would look asynchronous and still stall the loop -- which is the more dangerous
of the two states, because the stall is no longer visible in the call site.

``tests/test_async_client.py`` asserts the loop keeps ticking during a query
rather than asserting that the methods are coroutines. A coroutine that blocks
is the thing being ruled out, so checking the shape would check the wrong half.

Cancellation
------------

Cancelling the task that awaits ``query``, ``query_readonly``, ``query_stream``,
``query_arrow``, ``export`` or ``nlq`` -- directly, or through ``asyncio.timeout`` / ``wait_for`` -- stops
the request (API-06, #1741). Each of those calls passes a
:class:`samyama.CancelToken` to the blocking call and cancels it when the task
is cancelled; the worker thread sees it within about 50 ms, drops the request
and closes its connection, so neither the thread nor the socket is left behind.

What that stops on the server: a stream stops producing rows when its
connection closes. A buffered query the server has already started is not
interrupted -- the engine has no cancel-this-query call (samyama-graph#1393) --
and runs to its end or to the query deadline. The caller and its thread are
free either way.

The other methods (``status``, ``ping``, the algorithms, ...) are short and are
not cancellable this way; a cancelled ``await`` on one returns at once while
the call finishes on its thread.
"""

from __future__ import annotations

import asyncio
import functools
import sys
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, TypeVar

try:  # pragma: no cover - import shape differs only by build
    from samyama import CancelToken, SamyamaClient
except ImportError as exc:  # pragma: no cover
    raise ImportError(
        "samyama_aio needs the compiled `samyama` extension. Build it with "
        "`maturin develop` in sdk/python."
    ) from exc

__all__ = ["AsyncSamyamaClient", "AsyncQueryStream"]

_T = TypeVar("_T")


async def _to_thread(fn: Callable[..., _T], /, *args: Any, **kwargs: Any) -> _T:
    """`asyncio.to_thread`, with a fallback for Python 3.8.

    The package declares `requires-python = ">=3.8"` and `to_thread` arrived in
    3.9, so the fallback is load-bearing rather than defensive -- without it
    this module would raise AttributeError on a version the SDK claims to
    support.
    """
    if sys.version_info >= (3, 9):
        return await asyncio.to_thread(fn, *args, **kwargs)
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, functools.partial(fn, *args, **kwargs))


async def _cancellable(fn: Callable[..., _T], /, *args: Any, **kwargs: Any) -> _T:
    """Run ``fn(..., cancel=token)`` on a worker thread; cancel the token if
    the awaiting task is cancelled, so the thread stops waiting too (#1741)."""
    token = CancelToken()
    try:
        return await _to_thread(fn, *args, cancel=token, **kwargs)
    except asyncio.CancelledError:
        token.cancel()
        raise


class AsyncSamyamaClient:
    """An awaitable view of :class:`samyama.SamyamaClient`.

    Construct with :meth:`embedded` or :meth:`connect`; both are coroutines
    because both do real work (an embedded client builds a store, a remote one
    opens a connection), and a constructor that blocks would put the stall back
    in exactly the place this class exists to remove it from.
    """

    __slots__ = ("_client",)

    def __init__(self, client: SamyamaClient) -> None:
        self._client = client

    # ── construction ────────────────────────────────────────────────────────

    @classmethod
    async def embedded(cls) -> "AsyncSamyamaClient":
        """In-process client. No server."""
        return cls(await _to_thread(SamyamaClient.embedded))

    @classmethod
    async def connect(cls, url: str, **kwargs: Any) -> "AsyncSamyamaClient":
        """Client against a running server at `url`."""
        return cls(await _to_thread(SamyamaClient.connect, url, **kwargs))

    @classmethod
    async def open_snapshot(
        cls,
        path: str,
        dedup_keys: Optional[Sequence[str]] = None,
        allow_conflicts: bool = False,
    ) -> "AsyncSamyamaClient":
        """In-process client holding the `.sgsnap` at `path` (#2092)."""
        keys = None if dedup_keys is None else list(dedup_keys)
        return cls(await _to_thread(SamyamaClient.open_snapshot, path, keys, allow_conflicts))

    @property
    def sync(self) -> SamyamaClient:
        """The blocking client underneath.

        Exposed on purpose. Not every call belongs on a thread -- a cheap one
        in a startup path is better done directly than paid for with a context
        switch -- and hiding it would push callers to build a second client.
        """
        return self._client

    # ── context management ──────────────────────────────────────────────────

    async def __aenter__(self) -> "AsyncSamyamaClient":
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        # Nothing to release: the extension owns its store and its connection,
        # and drops them when the object does. The context manager exists for
        # the shape API-12 asks for, and `close` is deliberately absent rather
        # than present and empty -- a no-op close reads as a resource being
        # released.
        return None

    # ── queries ─────────────────────────────────────────────────────────────

    async def query(
        self, cypher: str, graph: str = "default", params: Optional[Dict[str, Any]] = None
    ) -> Any:
        """``params`` are bound as ``$name``; see ``SamyamaClient.query``."""
        return await _cancellable(self._client.query, cypher, graph, params=params)

    async def query_readonly(
        self, cypher: str, graph: str = "default", params: Optional[Dict[str, Any]] = None
    ) -> Any:
        """A read-only query; ``params`` are bound as ``$name``. See
        ``SamyamaClient.query_readonly``."""
        return await _cancellable(self._client.query_readonly, cypher, graph, params=params)

    async def query_arrow(self, cypher: str, graph: str = "default") -> Any:
        """A read query's result as a ``pyarrow.Table`` (#2267); see
        ``SamyamaClient.query_arrow``."""
        return await _cancellable(self._client.query_arrow, cypher, graph)

    async def export(
        self, cypher: str, graph: str = "default", format: str = "arrow"
    ) -> bytes:
        """A read query's result as Arrow IPC or Parquet bytes (#2267); see
        ``SamyamaClient.export``."""
        return await _cancellable(self._client.export, cypher, graph, format)

    async def query_stream(self, cypher: str, graph: str = "default") -> "AsyncQueryStream":
        """Stream a read query's rows (#1632); see ``SamyamaClient.query_stream``.

        Each row is fetched on a worker thread, so the loop keeps running
        while the server produces it::

            async for row in await db.query_stream("MATCH (n) RETURN n.name AS name"):
                ...
        """
        token = CancelToken()
        try:
            stream = await _to_thread(self._client.query_stream, cypher, graph, cancel=token)
        except asyncio.CancelledError:
            token.cancel()
            raise
        return AsyncQueryStream(stream, token)

    async def nlq(
        self,
        question: str,
        provider: Optional[str] = None,
        model: Optional[str] = None,
        api_key: Optional[str] = None,
        api_base_url: Optional[str] = None,
    ) -> str:
        return await _cancellable(
            self._client.nlq, question,
            provider=provider, model=model, api_key=api_key, api_base_url=api_base_url,
        )

    async def status(self) -> Any:
        return await _to_thread(self._client.status)

    async def ping(self) -> str:
        return await _to_thread(self._client.ping)

    async def list_graphs(self) -> List[str]:
        return await _to_thread(self._client.list_graphs)

    async def delete_graph(self, graph: str = "default") -> None:
        return await _to_thread(self._client.delete_graph, graph)

    # ── snapshots (embedded only, #2092) ────────────────────────────────────

    async def import_snapshot(
        self,
        path: str,
        graph: str = "default",
        dedup_keys: Optional[Sequence[str]] = None,
        allow_conflicts: bool = False,
    ) -> Dict[str, Any]:
        keys = None if dedup_keys is None else list(dedup_keys)
        return await _to_thread(self._client.import_snapshot, path, graph, keys, allow_conflicts)

    async def export_snapshot(self, path: str, graph: str = "default") -> Dict[str, Any]:
        return await _to_thread(self._client.export_snapshot, path, graph)

    # ── algorithms ──────────────────────────────────────────────────────────

    async def page_rank(
        self,
        label: Optional[str] = None,
        edge_type: Optional[str] = None,
        damping: float = 0.85,
        iterations: int = 20,
        tolerance: float = 1e-6,
    ) -> Dict[int, float]:
        return await _to_thread(
            self._client.page_rank, label, edge_type, damping, iterations, tolerance
        )

    async def wcc(
        self, label: Optional[str] = None, edge_type: Optional[str] = None
    ) -> Dict[str, Any]:
        return await _to_thread(self._client.wcc, label, edge_type)

    async def scc(
        self, label: Optional[str] = None, edge_type: Optional[str] = None
    ) -> Dict[str, Any]:
        return await _to_thread(self._client.scc, label, edge_type)

    async def bfs(
        self,
        source: int,
        target: Optional[int] = None,
        label: Optional[str] = None,
        edge_type: Optional[str] = None,
    ) -> Any:
        return await _to_thread(self._client.bfs, source, target, label, edge_type)

    async def dijkstra(
        self,
        source: int,
        target: Optional[int] = None,
        label: Optional[str] = None,
        edge_type: Optional[str] = None,
        weight_property: Optional[str] = None,
    ) -> Any:
        return await _to_thread(
            self._client.dijkstra, source, target, label, edge_type, weight_property
        )

    async def triangle_count(
        self, label: Optional[str] = None, edge_type: Optional[str] = None
    ) -> int:
        return await _to_thread(self._client.triangle_count, label, edge_type)

    async def simulate_cascade(
        self,
        disruptions_cypher: str,
        config_cypher: str = "{}",
        graph: str = "default",
        write_mode: bool = False,
    ) -> Any:
        return await _to_thread(
            self._client.simulate_cascade,
            disruptions_cypher,
            config_cypher,
            graph,
            write_mode,
        )

    # ── vectors ─────────────────────────────────────────────────────────────

    async def create_vector_index(
        self, label: str, property: str, dimensions: int, metric: str = "cosine"
    ) -> None:
        return await _to_thread(
            self._client.create_vector_index, label, property, dimensions, metric
        )

    async def add_vector(
        self, label: str, property: str, node_id: int, vector: Sequence[float]
    ) -> None:
        return await _to_thread(
            self._client.add_vector, label, property, node_id, list(vector)
        )

    async def vector_search(
        self, label: str, property: str, query_vector: Sequence[float], k: int
    ) -> List[Tuple[int, float]]:
        return await _to_thread(
            self._client.vector_search, label, property, list(query_vector), k
        )

    # ── signals & kinematics (NDS-03b, #2646) ───────────────────────────────

    async def ingest_signals(
        self,
        signals: Optional[Sequence[Dict[str, Any]]] = None,
        kinematics: Optional[Sequence[Dict[str, Any]]] = None,
        graph: str = "default",
    ) -> Dict[str, Any]:
        return await _to_thread(
            self._client.ingest_signals,
            list(signals) if signals is not None else None,
            list(kinematics) if kinematics is not None else None,
            graph,
        )

    async def signal_delta(
        self, since_seq: int = 0, graph: str = "default"
    ) -> Dict[str, Any]:
        return await _to_thread(self._client.signal_delta, since_seq, graph)

    def __repr__(self) -> str:
        return f"AsyncSamyamaClient({self._client!r})"


class AsyncQueryStream:
    """An async iterator over a :class:`samyama.QueryStream` (#1632).

    ``aclose()`` -- or leaving an ``async with`` block -- closes the connection,
    so the server stops producing rows the caller will not read.
    """

    def __init__(self, stream: Any, token: Optional[Any] = None) -> None:
        self._stream = stream
        # The token the stream was opened with: cancelling a task waiting on
        # the next row cancels it, so the worker thread stops waiting too.
        self._token = token

    @property
    def columns(self) -> List[str]:
        return list(self._stream.columns)

    def __aiter__(self) -> "AsyncQueryStream":
        return self

    async def __anext__(self) -> Dict[str, Any]:
        try:
            row = await _to_thread(_next_or_none, self._stream)
        except asyncio.CancelledError:
            if self._token is not None:
                self._token.cancel()
            raise
        if row is None:
            raise StopAsyncIteration
        return row

    async def aclose(self) -> None:
        self._stream.close()

    async def __aenter__(self) -> "AsyncQueryStream":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        self._stream.close()


def _next_or_none(stream: Any) -> Optional[Dict[str, Any]]:
    """`next(stream)`, with the end as ``None`` -- a StopIteration cannot cross
    the thread boundary as one."""
    return next(stream, None)

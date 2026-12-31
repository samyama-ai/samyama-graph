"""Type information for the `samyama` extension module.

The Python SDK is a PyO3 extension: its surface is defined in Rust and
compiled, so a type checker importing `samyama` sees an opaque module and
reports nothing -- no signatures, no return types, no error on a call that
cannot work. API-12 asks for Python typing, and `CH-SDK-RT` measured
`python_ships_type_information: False` for exactly this reason.

These stubs are hand-written against `sdk/python/src/lib.rs` and can drift from
it. `tests/test_stub_matches_extension.py` compares them against the compiled
module at test time, so a method added, renamed or re-signed in Rust without a
stub change fails rather than silently going untyped.

Every signature here carries the defaults declared in the Rust
`#[pyo3(signature = ...)]` attributes, because a default that disagrees
between the stub and the extension is worse than no stub: a caller omitting an
argument gets one value and is told another.
"""

import os
from typing import Any, Dict, Final

# A query's `$name` values. An alias rather than `dict[str, Any]` inline, so a
# signature's arguments still split on commas (see the module docstring).
Params = Dict[str, Any]

__all__ = ["SamyamaClient", "QueryResult", "QueryStream", "ServerStatus", "RequestTimeoutError", "SamyamaEnv"]

class RequestTimeoutError(RuntimeError):
    """The server did not answer in time (#2175).

    If the request was a write, the server may or may not have applied it. A
    write without an idempotency key was not sent again; a keyed one was
    retried and still got no answer (#2176). A refused connection raises
    `RuntimeError` instead: that request never reached the server.
    """

class QueryResult:
    """One query's answer: a table, plus the graph elements it referenced."""

    @property
    def columns(self) -> list[str]: ...
    @property
    def records(self) -> list[list[Any]]:
        """Rows, each a list positionally aligned with `columns`."""
        ...
    @property
    def nodes(self) -> list[Any]: ...
    @property
    def edges(self) -> list[Any]: ...
    def __len__(self) -> int:
        """The number of records, not of nodes."""
        ...
    def __repr__(self) -> str: ...

class ServerStatus:
    @property
    def status(self) -> str: ...
    @property
    def version(self) -> str: ...
    @property
    def nodes(self) -> int: ...
    @property
    def edges(self) -> int: ...
    def __repr__(self) -> str: ...

class RequestCancelled(Exception):
    """A request stopped by its `CancelToken` before it finished (API-06)."""

class RollbackConflict(Exception):
    """A rollback refused because another writer committed changes to the same
    entities since the checkpoint (#2093). The graph is unchanged."""

    checkpoint: int
    entities: list[Any]
    diff: dict[str, Any]

class Branch:
    """A checkpoint as a `with` block (#2093). Leaving the block rolls back to
    it unless `commit()` was called. Exceptions are never suppressed."""

    @property
    def version(self) -> int: ...
    @property
    def open(self) -> bool: ...
    def diff(self) -> dict[str, Any]: ...
    def commit(self) -> None: ...
    def rollback(self) -> dict[str, Any]: ...
    def __enter__(self) -> "Branch": ...
    def __exit__(self, *exc: Any) -> bool: ...

class CancelToken:
    """Stops a request in flight (API-06): pass as `cancel=`, call `cancel()`
    from any thread. The waiting call raises `RequestCancelled` within about
    50 ms and its connection is closed. A token stays cancelled."""

    def __init__(self) -> None: ...
    def cancel(self) -> None: ...
    @property
    def cancelled(self) -> bool: ...

class QueryStream:
    """Rows of a streamed query, one dict per row keyed by column (#1632).

    Stopping early (`break`, `close()`, leaving a `with` block) closes the
    connection and the server stops producing rows.
    """

    @property
    def columns(self) -> list[str]: ...
    def __iter__(self) -> "QueryStream": ...
    def __next__(self) -> dict[str, Any]: ...
    def close(self) -> None: ...
    def __enter__(self) -> "QueryStream": ...
    def __exit__(self, *exc: Any) -> bool: ...

class SamyamaClient:
    """Embedded or remote. `embedded()` and `connect()` are the constructors.

    The algorithm methods are embedded-only; calling one on a remote client
    raises, because they run against the store directly rather than over the
    wire.
    """

    @staticmethod
    def embedded() -> SamyamaClient:
        """An in-process store. No server, no socket."""
        ...
    @property
    def is_embedded(self) -> bool:
        """True when backed by an in-process store, false for `connect(url)`."""
        ...
    @staticmethod
    def connect(
        url: str,
        timeout_seconds: float | None = 30.0,
        connect_timeout_seconds: float | None = 5.0,
        max_retries: int = 2,
        retry_base_delay_ms: int = 100,
        pool_max_idle_per_host: int = 8,
        pool_idle_timeout_seconds: float | None = 90.0,
        idempotency_keys: bool = True,
        token: str | None = None,
    ) -> SamyamaClient:
        """A client for a server already running at `url`.

        `timeout_seconds` bounds a whole request; `None` means no timeout, which
        is what this used to do unconditionally (samyama-graph#1326).
        Connections are pooled: `pool_max_idle_per_host` idle ones are kept
        for reuse (0 turns reuse off) for `pool_idle_timeout_seconds` each.
        `idempotency_keys` sends each write with a key of its own, so a write
        that timed out is retried and applied once (#2176); turn it off for a
        server older than #2176, and a timed-out write is then sent once.
        """
        ...

    def query(
        self,
        cypher: str,
        graph: str = "default",
        cancel: CancelToken | None = None,
        params: Params | None = None,
    ) -> QueryResult:
        """`params` are bound as `$name`, never written into the query text."""
        ...
    def query_with_idempotency_key(
        self, cypher: str, key: str, graph: str = "default"
    ) -> QueryResult:
        """Run a write that is safe to send again under the same key (#2176)."""
        ...
    def query_readonly(
        self,
        cypher: str,
        graph: str = "default",
        cancel: CancelToken | None = None,
        params: Params | None = None,
    ) -> QueryResult:
        """Refuses a write rather than performing one. `params` as for `query`."""
        ...
    def query_stream(
        self, cypher: str, graph: str = "default", cancel: CancelToken | None = None
    ) -> QueryStream:
        """Iterate a read query's rows as the server produces them, one dict per row."""
        ...
    def query_arrow(
        self, cypher: str, graph: str = "default", cancel: CancelToken | None = None
    ) -> Any:
        """A read query's result as a ``pyarrow.Table`` (needs pyarrow installed)."""
        ...
    def export(
        self,
        cypher: str,
        graph: str = "default",
        format: str = "arrow",
        cancel: CancelToken | None = None,
    ) -> bytes:
        """A read query's result as Arrow IPC (``"arrow"``) or Parquet (``"parquet"``) bytes."""
        ...
    def nlq(
        self,
        question: str,
        provider: str | None = None,
        model: str | None = None,
        api_key: str | None = None,
        api_base_url: str | None = None,
        cancel: CancelToken | None = None,
    ) -> str:
        """Translate a question into read-only Cypher, without running it.

        Embedded mode translates in-process; the four settings take the place
        of `NLQ_PROVIDER`, `NLQ_MODEL`, the provider's key variable and
        `NLQ_API_BASE_URL`. Remote mode asks the server, which chooses its own
        provider: passing any setting there raises `ValueError`. Raises
        `RuntimeError` when no provider is configured, a key is missing, or
        the generated query writes.
        """
        ...
    def status(self) -> ServerStatus: ...
    def ping(self) -> str: ...
    def delete_graph(self, graph: str = "default") -> None: ...
    def list_graphs(self) -> list[str]: ...

    # Snapshots. Embedded only (#2092).
    @staticmethod
    def open_snapshot(
        path: str,
        dedup_keys: list[str] | None = None,
        allow_conflicts: bool = False,
    ) -> SamyamaClient:
        """An embedded client holding the `.sgsnap` at `path`, ready to query.

        `embedded()` then `import_snapshot(path)`. No server, no socket.
        """
        ...
    def import_snapshot(
        self,
        path: str,
        graph: str = "default",
        dedup_keys: list[str] | None = None,
        allow_conflicts: bool = False,
    ) -> dict[str, Any]:
        """Add the `.sgsnap` at `path` to this graph; returns the import report.

        The report has the keys of the server's import response
        (`nodes_imported`, `edges_imported`, `nodes_merged`, `merge_groups`,
        `merges_by_key`, `dedup_keys_unused`, `labels`, `edge_types`,
        `indexes_restored`, ...) plus `duration_ms`. With `dedup_keys`, an
        incoming node sharing a key value with an existing one is merged into
        it. `allow_conflicts` without `dedup_keys` raises `ValueError`, and so
        does a `graph` other than `"default"`. A missing or invalid file raises
        `RuntimeError` and leaves the graph as it was.
        """
        ...
    def export_snapshot(
        self, path: str, graph: str = "default", include_agent_memory: bool = False
    ) -> dict[str, Any]:
        """Write this graph to a `.sgsnap` at `path`, replacing any file there.

        Returns `nodes_exported`, `edges_exported`, `bytes_written`, `labels`,
        `edge_types`, `duration_ms`, and `dropped`: what the format does not
        carry, as `{what, count, detail}` entries.
        """
        ...

    # Algorithms. Embedded only.
    def page_rank(
        self,
        label: str | None = None,
        edge_type: str | None = None,
        damping: float = 0.85,
        iterations: int = 20,
        tolerance: float = 1e-6,
    ) -> list[tuple[int, float]]: ...
    def wcc(
        self, label: str | None = None, edge_type: str | None = None
    ) -> list[tuple[int, int]]: ...
    def scc(
        self, label: str | None = None, edge_type: str | None = None
    ) -> list[tuple[int, int]]: ...
    def bfs(
        self,
        source: int,
        target: int,
        label: str | None = None,
        edge_type: str | None = None,
    ) -> Any: ...
    def dijkstra(
        self,
        source: int,
        target: int,
        label: str | None = None,
        edge_type: str | None = None,
        weight_property: str | None = None,
    ) -> Any:
        """Refuses a graph with a negative weight rather than skipping the edge
        and answering about a different graph (samyama-graph#1303)."""
        ...
    def pca(
        self,
        properties: list[str],
        label: str | None = None,
        n_components: int = 2,
    ) -> Any: ...
    def triangle_count(
        self, label: str | None = None, edge_type: str | None = None
    ) -> int: ...
    def simulate_cascade(
        self,
        disruptions_cypher: str,
        config_cypher: str = "{}",
        graph: str = "default",
        write_mode: bool = False,
    ) -> QueryResult: ...

    # Vector search.
    def create_vector_index(
        self, label: str, property: str, dimensions: int, metric: str = "cosine"
    ) -> None: ...
    def add_vector(
        self, label: str, property: str, node_id: int, vector: list[float]
    ) -> None: ...
    def vector_search(
        self, label: str, property: str, query_vector: list[float], k: int = 10
    ) -> list[tuple[int, float]]: ...

    # Entity Signal & Kinematic Overlay (NDS-03b, #2646).
    def ingest_signals(
        self,
        signals: list[Any] | None = None,
        kinematics: list[Any] | None = None,
        graph: str = "default",
    ) -> dict[str, Any]: ...
    def signal_delta(
        self, since_seq: int = 0, graph: str = "default"
    ) -> dict[str, Any]: ...

    # Checkpoints (#2093). Embedded only; not durable.
    def checkpoint(self) -> int:
        """Pin the current version. Release it, or roll back to it, when done."""
        ...
    def release_checkpoint(self, version: int) -> bool: ...
    def diff_since(self, version: int) -> dict[str, Any]:
        """`nodes_added`, `nodes_deleted`, `edges_added`, `edges_deleted`,
        `property_changes` ({kind, id, key, old, new}), `label_changes`
        ({node, label, added}), `from_version`, `to_version`."""
        ...
    def rollback_to(self, version: int) -> dict[str, Any]:
        """Raises `RollbackConflict`, changing nothing, on a conflict."""
        ...
    def branch(self) -> Branch: ...
    def __repr__(self) -> str: ...

class SamyamaEnv:
    """Scored agent episodes over a pinned `.sgsnap` (#2095).

    `reset` hands out a task, `step` runs one Cypher statement or takes the
    final answer, and the answer is scored with a reward in `[0, 1]`. Same
    seed, same tasks. The answer key is computed on a copy of the snapshot
    the agent never touches.
    """

    def __init__(
        self,
        snapshot_path: str | os.PathLike[str],
        tasks_path: str | os.PathLike[str],
        seed: int = 0,
        turn_timeout_ms: int | None = None,
        max_steps: int | None = None,
        schema_budget: int | None = None,
    ) -> None:
        """Open a snapshot and a JSON-lines tasks file.

        Raises `FileNotFoundError` for a missing file and `ValueError` for a
        file that is not a snapshot or a task that cannot be scored.
        """
        ...
    def reset(self, task_id: str | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
        """`(observation, info)`. The observation has `task_id`, `prompt` and
        `schema`; info has `snapshot_sha256`, `rollbacks` (resets that rolled
        the last episode back) and `restores` (resets that re-imported the
        snapshot). An unknown `task_id` raises `KeyError`."""
        ...
    def step(
        self, action: str | dict[str, Any]
    ) -> tuple[dict[str, Any], float, bool, bool, dict[str, Any]]:
        """`(observation, reward, terminated, truncated, info)`.

        `action` is a Cypher string, `{"query": "..."}`, `{"answer": [...]}`
        or `{"cited_answer": [{"value": ..., "node": id}, ...]}`.
        The observation's `kind` is `rows` (with `columns` and `rows`),
        `error` (with `message` and the error's `code`) or `done`. `info`
        carries `latency_ms`, `observation_tokens` and `episode_tokens`.
        """
        ...
    def verify(self, prediction: list[Any]) -> dict[str, Any]:
        """Score `prediction` without ending the episode. A list of
        `{"value": ..., "node": id}` dicts is scored as a cited answer."""
        ...
    def record_outcome(
        self,
        client: SamyamaClient,
        prediction: list[Any],
        question_id: str,
        trace_id: str,
        used_slots: list[int] | None = None,
        graph: str = "default",
    ) -> dict[str, Any]:
        """Score `prediction` and write the reward onto an agent run's telemetry
        in `client`'s graph (#2131). Returns `reward`, `score`, `used`,
        `unused` and `attested`."""
        ...
    @property
    def trajectory(self) -> list[Any]:
        """This episode's actions, in the form `step` accepts."""
        ...
    @property
    def tasks(self) -> list[Any]: ...
    @property
    def snapshot_sha256(self) -> str: ...
    @property
    def seed(self) -> int: ...
    @property
    def restores(self) -> int: ...
    @property
    def rollbacks(self) -> int: ...
    def __repr__(self) -> str: ...

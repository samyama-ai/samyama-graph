"""PyTorch / PyTorch Geometric (PyG) zero-leakage CTDG minibatch iterator (ML-02 / ML-07 / ML-13, #2656).

Streams time-causal $k$-hop past-cone neighborhoods and point-in-time node/signal
features directly from Samyama's Rust engine (`CALL algo.ctdg.sample`) as Apache
Arrow `RecordBatch`es, and copies them into Python lists and PyTorch tensors.

Every sampled interaction is earlier than its query time. A feature that has no
history in the graph is refused by the engine unless ``static_features`` names it,
which is the caller stating that its value has not changed since.

Every minibatch is one ``CALL algo.ctdg.sample``, which reads and sorts all the
interactions again, so its cost follows the size of the graph.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple


@dataclass(frozen=True)
class CtdgMinibatch:
    """One time-causal CTDG subgraph minibatch materialized from an Arrow table."""

    batch_idx: int
    local_nodes: List[int]
    edge_index: Tuple[List[int], List[int]]
    global_src: List[int]
    global_dst: List[int]
    edge_ids: List[int]
    hops: List[int]
    t_query_ms: List[int]
    t_edge_ms: List[int]
    delta_t_query_ms: List[int]
    delta_t_parent_ms: List[int]
    src_features: List[List[float]]
    dst_features: List[List[float]]
    edge_features: List[List[float]]

    def assert_zero_leakage(self, strict_hop_causality: bool = True) -> None:
        """Raise ``AssertionError`` if any interaction leaks at or after ``t_query_ms``."""
        for tq, te, dt_q, dt_p in zip(
            self.t_query_ms,
            self.t_edge_ms,
            self.delta_t_query_ms,
            self.delta_t_parent_ms,
        ):
            if te >= tq or dt_q <= 0:
                raise AssertionError(
                    f"CTDG future-timestamp leak detected: t_edge_ms={te} >= t_query_ms={tq}"
                )
            if strict_hop_causality and dt_p <= 0:
                raise AssertionError(
                    f"CTDG multi-hop causal inversion detected: delta_t_parent_ms={dt_p} <= 0"
                )

    def to_torch(self, device: Optional[str] = None) -> Dict[str, Any]:
        """Convert to a PyTorch / PyG-compatible dictionary of ``torch.Tensor`` objects."""
        import torch

        kw = {"device": device} if device is not None else {}
        return {
            "local_nodes": torch.tensor(self.local_nodes, dtype=torch.long, **kw),
            "edge_index": torch.tensor(
                [self.edge_index[0], self.edge_index[1]], dtype=torch.long, **kw
            ),
            "t_edge_ms": torch.tensor(self.t_edge_ms, dtype=torch.long, **kw),
            "delta_t_query_ms": torch.tensor(self.delta_t_query_ms, dtype=torch.float32, **kw),
            "delta_t_parent_ms": torch.tensor(self.delta_t_parent_ms, dtype=torch.float32, **kw),
            "hops": torch.tensor(self.hops, dtype=torch.long, **kw),
            "src_features": torch.tensor(self.src_features, dtype=torch.float32, **kw),
            "dst_features": torch.tensor(self.dst_features, dtype=torch.float32, **kw),
            "edge_features": torch.tensor(self.edge_features, dtype=torch.float32, **kw),
        }


def _cypher_list_str(values: Sequence[str]) -> str:
    escaped = [v.replace("\\", "\\\\").replace("'", "\\'") for v in values]
    return "[" + ", ".join(f"'{s}'" for s in escaped) + "]"


class CtdgArrowDataLoader:
    """Deterministic time-causal CTDG minibatch iterator backed by Arrow IPC (`ML-01` + `ML-02`)."""

    def __init__(
        self,
        client: Any,
        seeds: Sequence[Tuple[int, int]],
        *,
        fanouts: Sequence[int] = (10, 5),
        batch_size: int = 256,
        strategy: str = "most_recent_k",
        lambda_per_sec: float = 0.01,
        direction: str = "both",
        strict_hop_causality: bool = True,
        edge_type: Optional[str] = None,
        timestamp_property: str = "timestamp",
        node_features: Sequence[str] = (),
        edge_features: Sequence[str] = (),
        static_features: Sequence[str] = (),
        signal_property: Optional[str] = None,
        window_ms: Optional[int] = None,
        seed: int = 42,
        graph: str = "default",
        verify_zero_leakage: bool = True,
    ) -> None:
        self._client = client
        self._seeds = [(int(n), int(t)) for n, t in seeds]
        self._fanouts = [int(k) for k in fanouts]
        self._batch_size = max(1, int(batch_size))
        self._strategy = strategy
        self._lambda = float(lambda_per_sec)
        self._direction = direction
        self._strict = bool(strict_hop_causality)
        self._edge_type = edge_type
        self._timestamp_prop = timestamp_property
        self._node_features = list(node_features)
        self._edge_features = list(edge_features)
        self._static_features = list(static_features)
        self._signal_prop = signal_property
        self._window_ms = window_ms
        self._seed = int(seed)
        self._graph = graph
        self._verify = verify_zero_leakage

    def _build_cypher(self, chunk: Sequence[Tuple[int, int]], batch_seed: int) -> str:
        seeds_cypher = "[" + ", ".join(f"[{nid}, {ts}]" for nid, ts in chunk) + "]"
        fanouts_cypher = "[" + ", ".join(str(k) for k in self._fanouts) + "]"
        cfg_parts = [
            f"fanouts: {fanouts_cypher}",
            f"batchSize: {len(chunk)}",
            f"strategy: '{self._strategy}'",
            f"lambda: {self._lambda}",
            f"direction: '{self._direction}'",
            f"strictHopCausality: {'true' if self._strict else 'false'}",
            f"timestampProperty: '{self._timestamp_prop}'",
            f"seed: {batch_seed}",
        ]
        if self._edge_type:
            cfg_parts.append(f"edgeType: '{self._edge_type}'")
        if self._node_features:
            cfg_parts.append(f"nodeFeatures: {_cypher_list_str(self._node_features)}")
        if self._edge_features:
            cfg_parts.append(f"edgeFeatures: {_cypher_list_str(self._edge_features)}")
        if self._static_features:
            cfg_parts.append(f"staticFeatures: {_cypher_list_str(self._static_features)}")
        if self._signal_prop:
            cfg_parts.append(f"signalProperty: '{self._signal_prop}'")
        if self._window_ms is not None:
            cfg_parts.append(f"windowMs: {int(self._window_ms)}")
        cfg_cypher = "{" + ", ".join(cfg_parts) + "}"
        return (
            f"CALL algo.ctdg.sample({seeds_cypher}, {cfg_cypher}) "
            "YIELD batch_idx, seed_index, seed_node, t_query_ms, hop, src, dst, "
            "edge_id, t_edge_ms, delta_t_query_ms, delta_t_parent_ms, "
            "src_features, dst_features, edge_features"
        )

    def __len__(self) -> int:
        return (len(self._seeds) + self._batch_size - 1) // self._batch_size

    def __iter__(self) -> Iterator[CtdgMinibatch]:
        for b_idx in range(0, len(self._seeds), self._batch_size):
            chunk = self._seeds[b_idx : b_idx + self._batch_size]
            batch_no = b_idx // self._batch_size
            # Offset deterministic seed by batch_no so every batch stream is reproducible
            cypher = self._build_cypher(chunk, self._seed + batch_no)
            table = self._client.query_arrow(cypher, graph=self._graph)
            cols = table.to_pydict() if table.num_rows > 0 else {}

            g_src: List[int] = cols.get("src", [])
            g_dst: List[int] = cols.get("dst", [])
            local_nodes = sorted(set(g_src).union(g_dst))
            node_map = {nid: idx for idx, nid in enumerate(local_nodes)}
            row_idx = [node_map[u] for u in g_src]
            col_idx = [node_map[v] for v in g_dst]

            mb = CtdgMinibatch(
                batch_idx=batch_no,
                local_nodes=local_nodes,
                edge_index=(row_idx, col_idx),
                global_src=g_src,
                global_dst=g_dst,
                edge_ids=cols.get("edge_id", []),
                hops=cols.get("hop", []),
                t_query_ms=cols.get("t_query_ms", []),
                t_edge_ms=cols.get("t_edge_ms", []),
                delta_t_query_ms=cols.get("delta_t_query_ms", []),
                delta_t_parent_ms=cols.get("delta_t_parent_ms", []),
                src_features=cols.get("src_features", []),
                dst_features=cols.get("dst_features", []),
                edge_features=cols.get("edge_features", []),
            )
            if self._verify:
                mb.assert_zero_leakage(strict_hop_causality=self._strict)
            yield mb

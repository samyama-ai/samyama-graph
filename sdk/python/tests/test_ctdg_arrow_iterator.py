"""Unit tests for ``samyama_arrow.ctdg.CtdgArrowDataLoader`` (#2656)."""

from __future__ import annotations

import pytest

from samyama_arrow.ctdg import CtdgArrowDataLoader, CtdgMinibatch


class _FakeArrowTable:
    def __init__(self, rows: dict) -> None:
        self._rows = rows
        first_col = next(iter(rows.values()), [])
        self.num_rows = len(first_col)

    def to_pydict(self) -> dict:
        return self._rows


class _FakeClient:
    def __init__(self, rows: dict) -> None:
        self.queries: list[tuple[str, str]] = []
        self._rows = rows

    def query_arrow(self, cypher: str, graph: str = "default") -> _FakeArrowTable:
        self.queries.append((cypher, graph))
        return _FakeArrowTable(self._rows)


def test_ctdg_dataloader_builds_causal_batches_and_local_edge_index() -> None:
    rows = {
        "src": [100, 200],
        "dst": [200, 300],
        "edge_id": [11, 12],
        "hop": [1, 2],
        "t_query_ms": [1000, 1000],
        "t_edge_ms": [900, 820],
        "delta_t_query_ms": [100, 180],
        "delta_t_parent_ms": [100, 80],
        "src_features": [[1.5, 20.0], [2.5, 10.0]],
        "dst_features": [[2.5, 10.0], [3.5, 5.0]],
        "edge_features": [[50.0], [25.0]],
    }
    client = _FakeClient(rows)
    loader = CtdgArrowDataLoader(
        client,
        [(100, 1000), (200, 1050), (300, 1100)],
        fanouts=(15, 10),
        batch_size=2,
        strategy="exp_time_decay",
        lambda_per_sec=0.05,
        edge_type="TRANSFER",
        edge_features=("amount",),
        signal_property="telemetry",
        window_ms=300,
        seed=99,
    )
    assert len(loader) == 2
    batches = list(loader)
    assert len(batches) == 2
    b0 = batches[0]
    assert b0.local_nodes == [100, 200, 300]
    assert b0.edge_index == ([0, 1], [1, 2])
    assert "CALL algo.ctdg.sample([[100, 1000], [200, 1050]]" in client.queries[0][0]
    assert "seed: 99" in client.queries[0][0]
    assert "seed: 100" in client.queries[1][0]


def test_ctdg_minibatch_rejects_future_timestamp_or_causal_inversion() -> None:
    leaky = CtdgMinibatch(
        batch_idx=0,
        local_nodes=[1, 2],
        edge_index=([0], [1]),
        global_src=[1],
        global_dst=[2],
        edge_ids=[7],
        hops=[1],
        t_query_ms=[1000],
        t_edge_ms=[1000],
        delta_t_query_ms=[0],
        delta_t_parent_ms=[0],
        src_features=[[1.0]],
        dst_features=[[2.0]],
        edge_features=[[3.0]],
    )
    with pytest.raises(AssertionError, match="future-timestamp leak"):
        leaky.assert_zero_leakage()


def test_ctdg_dataloader_names_the_features_that_never_change() -> None:
    client = _FakeClient({"src": []})
    loader = CtdgArrowDataLoader(
        client, [(1, 1000)], edge_features=("amount",), static_features=("amount",)
    )
    list(loader)
    assert "staticFeatures: ['amount']" in client.queries[0][0]

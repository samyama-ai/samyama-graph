"""samyama_hf: query results as HuggingFace ``datasets`` (ML-10, #1751).

Skips unless ``datasets`` is installed. Run against both the old and the new
``datasets`` (3.x on NumPy 1, 5.x on NumPy 2) when changing the module: the
constructor it uses is the one both share.
"""

import pyarrow as pa
import pytest

datasets = pytest.importorskip("datasets")

from samyama_hf import load_dataset, to_hf_dataset  # noqa: E402


def docs():
    return pa.table(
        {
            "id": pa.array([1, 2, 3], pa.int64()),
            "text": ["graph databases", "query planning", "vector search"],
            "score": pa.array([0.25, 0.5, 0.75]),
            "emb": pa.array([[0.1, 0.2], [0.3, 0.4], [0.5, 0.6]], pa.list_(pa.float32())),
            "topic": ["db", "db", "ml"],
        }
    )


def test_the_dataset_is_built_on_the_query_results_own_buffers():
    t = docs()
    ds = to_hf_dataset(t)
    assert ds.num_rows == 3
    assert ds.column_names == ["id", "text", "score", "emb", "topic"]
    ours = t.column("score").chunk(0).buffers()[1].address
    theirs = ds.data.table.column("score").chunk(0).buffers()[1].address
    assert ours == theirs, "the rows were copied"


def test_types_and_values_carry_over_as_they_are():
    ds = to_hf_dataset(docs())
    assert ds.features["id"].dtype == "int64"
    assert ds.features["score"].dtype == "float64"
    assert ds[1] == {"id": 2, "text": "query planning", "score": 0.5,
                     "emb": pytest.approx([0.3, 0.4]), "topic": "db"}


def test_the_datasets_api_applies_from_here_on():
    ds = to_hf_dataset(docs(), split="train")
    assert str(ds.split) == "train"
    assert ds.filter(lambda r: r["topic"] == "db").num_rows == 2
    split = ds.train_test_split(test_size=1, seed=0)
    assert (split["train"].num_rows, split["test"].num_rows) == (2, 1)


def test_load_dataset_asks_the_client_for_arrow_on_the_graph_given():
    calls = []

    class FakeClient:
        def query_arrow(self, query, graph="default"):
            calls.append((query, graph))
            return docs()

    ds = load_dataset("MATCH (d:Doc) RETURN ...", client=FakeClient(), graph="corpus")
    assert calls == [("MATCH (d:Doc) RETURN ...", "corpus")]
    assert ds.num_rows == 3


def test_load_dataset_without_a_client_uses_the_http_export(monkeypatch):
    import samyama_arrow

    seen = {}

    def fake_table(query, graph="default", base_url=None, **_):
        seen.update(query=query, graph=graph, base_url=base_url)
        return docs()

    monkeypatch.setattr(samyama_arrow, "table", fake_table)
    ds = load_dataset("Q", base_url="http://h:1")
    assert seen == {"query": "Q", "graph": "default", "base_url": "http://h:1"}
    assert ds.num_rows == 3


def test_something_that_is_not_a_table_is_refused():
    with pytest.raises(TypeError, match="pyarrow.Table"):
        to_hf_dataset([{"a": 1}])


def test_torch_format_hands_tensors_to_a_training_loop():
    torch = pytest.importorskip("torch")
    ds = to_hf_dataset(docs()).with_format("torch", columns=["emb", "score"])
    row = ds[0]
    assert isinstance(row["emb"], torch.Tensor) and row["emb"].shape == (2,)

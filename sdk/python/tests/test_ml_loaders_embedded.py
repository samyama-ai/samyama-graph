"""samyama_torch and samyama_hf on a real embedded engine (ML-10, #1751).

From a graph, not a hand-made table: nodes with an integer, a float, a list
embedding and a text class are written through the client, read back with
``query_arrow``, and become a PyTorch dataset and a HuggingFace dataset. This is
the path CH-ML-EXPORT asks about -- a ``DataLoader`` iterated from a graph, with
its batch contents checked.

Needs the compiled extension (``maturin develop``), like ``test_query_arrow.py``;
the torch and datasets cases also skip without those packages.
"""

import pytest

pa = pytest.importorskip("pyarrow")
np = pytest.importorskip("numpy")

from samyama import SamyamaClient  # noqa: E402
from samyama_torch import GraphDataset  # noqa: E402

PAPERS = (
    "MATCH (p:Paper) RETURN id(p) AS node, p.year AS year, p.cited AS cited, "
    "p.emb AS emb, p.field AS field ORDER BY p.year, p.cited"
)


@pytest.fixture
def client():
    c = SamyamaClient.embedded()
    c.query(
        "CREATE (:Paper {year: 2019, cited: 1.5, emb: [0.1, 0.2, 0.3], field: 'ml'}), "
        "(:Paper {year: 2020, cited: 2.5, emb: [1.1, 1.2, 1.3], field: 'db'}), "
        "(:Paper {year: 2021, cited: 3.5, emb: [2.1, 2.2, 2.3], field: 'ml'}), "
        "(:Paper {year: 2022, cited: 4.5, emb: [3.1, 3.2, 3.3], field: 'theory'}), "
        "(:Paper {year: 2023, cited: 5.5, emb: [4.1, 4.2, 4.3], field: 'db'})"
    )
    return c


def test_a_graph_becomes_features_and_classes(client):
    ds = GraphDataset.from_query(PAPERS, client=client, features=["year", "cited", "emb"],
                                 label="field", id_column="node")
    assert len(ds) == 5
    assert ds.feature_names == ["year", "cited", "emb[0]", "emb[1]", "emb[2]"]
    np.testing.assert_allclose(ds.x[1], [2020, 2.5, 1.1, 1.2, 1.3], rtol=1e-6)
    assert ds.classes == ["db", "ml", "theory"]
    assert [ds.classes[i] for i in ds.y] == ["ml", "db", "ml", "theory", "db"]
    assert len(set(ds.ids.tolist())) == 5, "one id per node, kept out of the features"


def test_a_missing_property_in_the_graph_is_refused_not_zeroed(client):
    client.query("CREATE (:Paper {year: 2024, emb: [5.1, 5.2, 5.3], field: 'ml'})")
    with pytest.raises(ValueError, match=r"'cited' has 1 null.*coalesce"):
        GraphDataset.from_query(PAPERS, client=client, features=["cited"], label="field")
    # The fix the message names works.
    ds = GraphDataset.from_query(
        "MATCH (p:Paper) RETURN coalesce(p.cited, 0.0) AS cited, p.field AS field",
        client=client, features=["cited"], label="field",
    )
    assert len(ds) == 6


def test_a_dataloader_iterates_batches_from_the_graph(client):
    torch = pytest.importorskip("torch")
    ds = GraphDataset.from_query(PAPERS, client=client, features=["year", "emb"], label="field")
    batches = list(ds.dataloader(batch_size=2))
    assert [tuple(x.shape) for x, _ in batches] == [(2, 4), (2, 4), (1, 4)]
    x, y = batches[0]
    assert x.dtype == torch.float32 and y.dtype == torch.int64
    assert x[:, 0].tolist() == [2019.0, 2020.0]
    assert [ds.classes[i] for i in y.tolist()] == ["ml", "db"]


def test_the_huggingface_dataset_holds_the_graphs_rows(client):
    pytest.importorskip("datasets")
    from samyama_hf import load_dataset

    hf = load_dataset(PAPERS, client=client)
    assert hf.num_rows == 5
    assert hf.column_names == ["node", "year", "cited", "emb", "field"]
    assert hf[3]["field"] == "theory" and hf[3]["year"] == 2022
    assert hf[3]["emb"] == pytest.approx([3.1, 3.2, 3.3])

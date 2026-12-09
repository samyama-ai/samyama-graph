"""samyama_torch.GraphDataset (ML-10, #1751).

Most of these need only NumPy and pyarrow -- the dataset is NumPy, and its
rules (what becomes a feature, what a label, what is refused) are checked
without PyTorch. The tests at the end that iterate a real ``DataLoader`` and
take a training step skip unless torch is installed.
"""

import pyarrow as pa
import pytest

np = pytest.importorskip("numpy")

from samyama_torch import GraphDataset  # noqa: E402


def papers():
    """Six papers: an id, two numeric properties, a 3-wide embedding, a text field."""
    return pa.table(
        {
            "node": pa.array([10, 11, 12, 13, 14, 15], pa.int64()),
            "year": pa.array([2019, 2020, 2021, 2019, 2022, 2023], pa.int64()),
            "cited": pa.array([0.5, 1.5, 2.5, 3.5, 4.5, 5.5], pa.float64()),
            "open": pa.array([True, False, True, True, False, False]),
            "emb": pa.array(
                [[0.1, 0.2, 0.3], [1.1, 1.2, 1.3], [2.1, 2.2, 2.3],
                 [3.1, 3.2, 3.3], [4.1, 4.2, 4.3], [5.1, 5.2, 5.3]],
                pa.list_(pa.float32()),
            ),
            "field": ["ml", "db", "ml", "theory", "db", "ml"],
        }
    )


def test_features_are_concatenated_in_the_order_named_and_lists_spread_out():
    ds = GraphDataset(papers(), features=["year", "emb", "open"])
    assert ds.x.dtype == np.float32
    assert ds.x.shape == (6, 5)
    assert ds.feature_names == ["year", "emb[0]", "emb[1]", "emb[2]", "open"]
    np.testing.assert_allclose(ds.x[1], [2020, 1.1, 1.2, 1.3, 0.0], rtol=1e-6)
    assert ds.y is None
    assert len(ds) == 6
    np.testing.assert_array_equal(ds[3], ds.x[3])


def test_a_text_label_becomes_sorted_classes_that_read_back():
    ds = GraphDataset(papers(), features=["cited"], label="field")
    assert ds.classes == ["db", "ml", "theory"]
    assert ds.y.dtype == np.int64
    assert ds.y.tolist() == [1, 0, 1, 2, 0, 1]
    x, y = ds[3]
    assert ds.classes[y] == "theory"
    assert float(x[0]) == 3.5


def test_integer_boolean_and_float_labels_keep_their_meaning():
    assert GraphDataset(papers(), ["cited"], label="year").y.dtype == np.int64
    open_ = GraphDataset(papers(), ["cited"], label="open")
    assert open_.y.tolist() == [1, 0, 1, 1, 0, 0] and open_.y.dtype == np.int64
    reg = GraphDataset(papers(), ["year"], label="cited")
    assert reg.y.dtype == np.float32 and reg.classes is None


def test_the_id_column_is_kept_beside_the_features_not_in_them():
    # With features unnamed, every column but the label and the id is one.
    ds = GraphDataset(papers(), label="field", id_column="node", features=None)
    assert ds.ids.tolist() == [10, 11, 12, 13, 14, 15]
    assert ds.feature_names == ["year", "cited", "open", "emb[0]", "emb[1]", "emb[2]"]
    ds = GraphDataset(papers(), features=["year", "cited"], label="field", id_column="node")
    assert "node" not in ds.feature_names and ds.num_features == 2


def test_a_null_is_refused_with_the_column_and_the_fix_not_filled_in():
    t = pa.table({"a": pa.array([1.0, None, 3.0]), "b": pa.array([1, 2, 3])})
    with pytest.raises(ValueError, match=r"'a' has 1 null.*coalesce"):
        GraphDataset(t, features=["a"])
    t = pa.table({"a": [1.0, 2.0, 3.0], "lbl": pa.array(["x", None, "y"])})
    with pytest.raises(ValueError, match=r"label column 'lbl' has 1 null"):
        GraphDataset(t, features=["a"], label="lbl")


def test_a_ragged_embedding_is_refused_and_names_the_first_row_that_differs():
    t = pa.table({"emb": pa.array([[1.0, 2.0], [3.0, 4.0], [5.0]], pa.list_(pa.float64()))})
    with pytest.raises(ValueError, match=r"ragged: row 0 has 2 values and row 2 has 1"):
        GraphDataset(t, features=["emb"])
    t = pa.table({"emb": pa.array([[1.0, None], [3.0, 4.0]], pa.list_(pa.float64()))})
    with pytest.raises(ValueError, match="null element"):
        GraphDataset(t, features=["emb"])


def test_a_text_feature_is_refused_and_points_at_the_label_instead():
    with pytest.raises(ValueError, match=r"'field' is string.*use it as the label"):
        GraphDataset(papers(), features=["year", "field"])
    with pytest.raises(ValueError, match="list of string"):
        GraphDataset(pa.table({"tags": [["a"], ["b"]]}), features=["tags"])


def test_names_that_are_not_columns_say_what_the_query_returned():
    with pytest.raises(KeyError, match=r"\['nope'\].*returned"):
        GraphDataset(papers(), features=["year", "nope"])
    with pytest.raises(KeyError, match="label 'missing'"):
        GraphDataset(papers(), features=["year"], label="missing")
    with pytest.raises(ValueError, match="both a feature and the label"):
        GraphDataset(papers(), features=["year", "field"], label="field")


def test_fixed_size_lists_and_dataframes_are_accepted():
    fixed = pa.table({"v": pa.array([[1, 2], [3, 4]], pa.list_(pa.int32(), 2))})
    ds = GraphDataset(fixed, features=["v"])
    assert ds.x.tolist() == [[1.0, 2.0], [3.0, 4.0]]
    pd = pytest.importorskip("pandas")
    frame = pd.DataFrame({"a": [1.0, 2.0], "y": ["p", "q"]})
    ds = GraphDataset(frame, features=["a"], label="y")
    assert ds.classes == ["p", "q"] and ds.y.tolist() == [0, 1]


def test_from_query_asks_the_client_for_arrow_on_the_graph_given():
    calls = []

    class FakeClient:
        def query_arrow(self, query, graph="default"):
            calls.append((query, graph))
            return papers()

    ds = GraphDataset.from_query(
        "MATCH (p:Paper) RETURN ...", client=FakeClient(), graph="papers",
        features=["year"], label="field", id_column="node",
    )
    assert calls == [("MATCH (p:Paper) RETURN ...", "papers")]
    assert len(ds) == 6 and ds.classes == ["db", "ml", "theory"]


def test_from_query_without_a_client_uses_the_http_export(monkeypatch):
    import samyama_arrow

    seen = {}

    def fake_table(query, graph="default", base_url=None, **_):
        seen.update(query=query, graph=graph, base_url=base_url)
        return papers()

    monkeypatch.setattr(samyama_arrow, "table", fake_table)
    ds = GraphDataset.from_query("Q", features=["cited"], base_url="http://h:1")
    assert seen == {"query": "Q", "graph": "default", "base_url": "http://h:1"}
    assert ds.num_features == 1


# ---- with PyTorch -----------------------------------------------------------


def test_a_dataloader_yields_tensors_of_the_right_shape_and_type():
    torch = pytest.importorskip("torch")
    ds = GraphDataset(papers(), features=["year", "emb"], label="field")
    batches = list(ds.dataloader(batch_size=4))
    assert [b[0].shape for b in batches] == [torch.Size([4, 4]), torch.Size([2, 4])]
    x, y = batches[0]
    assert x.dtype == torch.float32 and y.dtype == torch.int64
    assert y.tolist() == [1, 0, 1, 2]


def test_a_seeded_shuffle_visits_every_row_once():
    torch = pytest.importorskip("torch")
    ds = GraphDataset(papers(), features=["cited"], label="year")
    gen = torch.Generator().manual_seed(7)
    seen = torch.cat([x[:, 0] for x, _ in ds.dataloader(batch_size=2, shuffle=True, generator=gen)])
    assert sorted(seen.tolist()) == [0.5, 1.5, 2.5, 3.5, 4.5, 5.5]
    assert seen.tolist() != [0.5, 1.5, 2.5, 3.5, 4.5, 5.5], "seed 7 shuffles these six"


def test_tensors_share_the_datasets_memory():
    pytest.importorskip("torch")
    ds = GraphDataset(papers(), features=["cited"], label="field")
    x, y = ds.tensors()
    ds.x[0, 0] = 99.0
    assert x[0, 0].item() == 99.0, "no copy: the tensor is a view of the array"
    assert y.tolist() == ds.y.tolist()


def test_a_model_trained_through_the_dataloader_learns_a_separable_label():
    torch = pytest.importorskip("torch")
    torch.manual_seed(0)
    n = 200
    rng = np.random.default_rng(0)
    emb = rng.normal(size=(n, 4)).astype(np.float32)
    cls = np.where(emb[:, 0] + emb[:, 1] > 0, "pos", "neg")
    t = pa.table({"emb": pa.array(emb.tolist(), pa.list_(pa.float32())), "c": cls.tolist()})
    ds = GraphDataset(t, features=["emb"], label="c")
    model = torch.nn.Linear(ds.num_features, len(ds.classes))
    opt = torch.optim.SGD(model.parameters(), lr=0.5)
    for _ in range(30):
        for x, y in ds.dataloader(batch_size=32, shuffle=True):
            opt.zero_grad()
            torch.nn.functional.cross_entropy(model(x), y).backward()
            opt.step()
    x, y = ds.tensors()
    accuracy = (model(x).argmax(1) == y).float().mean().item()
    assert accuracy > 0.95, accuracy

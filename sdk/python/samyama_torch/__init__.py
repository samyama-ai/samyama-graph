"""Graph query results as a PyTorch dataset (ML-10, #1751).

A query names the rows and columns; this turns its result into the feature
matrix and labels a model trains on, and hands it to a ``DataLoader``:

    from samyama import SamyamaClient
    from samyama_torch import GraphDataset

    client = SamyamaClient.embedded()  # or SamyamaClient.connect(...)
    ds = GraphDataset.from_query(
        "MATCH (p:Paper) RETURN id(p) AS node, p.year AS year, "
        "p.embedding AS emb, p.field AS field",
        client=client, features=["year", "emb"], label="field", id_column="node",
    )
    for x, y in ds.dataloader(batch_size=64, shuffle=True):
        ...   # x: float32 [64, 1 + dim(emb)], y: int64 [64]

The result arrives as Arrow (``SamyamaClient.query_arrow``, or the HTTP export
through ``samyama_arrow`` when no client is given), so nothing is parsed from
text and nothing is copied twice.

What becomes what
-----------------

Features are concatenated, in the order named, into one ``float32`` row:

* an integer, float or boolean column is one feature;
* a list column of numbers -- an embedding -- is one feature per element, and
  every row must have the same length.

The label is one value per row:

* integers and booleans are class indices (``int64``);
* floats are regression targets (``float32``);
* strings are classes: sorted, numbered from 0, and kept in ``classes`` so a
  prediction can be read back.

Nothing is filled in or dropped silently. A null, a ragged embedding, or a
text column used as a feature is a ``ValueError`` that names the column and
how to fix it in the query (``coalesce``, a ``WHERE``, an encoding), because a
default a model trains on quietly is worse than a query that fails.

No PyTorch needed until you ask for it
--------------------------------------

The dataset is NumPy arrays; a ``DataLoader`` accepts any object with
``__len__`` and ``__getitem__`` and collates NumPy into tensors itself. So
``import samyama_torch`` and building a dataset work without torch installed,
and only ``dataloader()`` and ``tensors()`` import it -- with an error that
names the package if it is missing. NumPy and pyarrow are needed throughout.
"""

from __future__ import annotations

from typing import Any, List, Optional, Sequence, Tuple

__all__ = ["GraphDataset"]


def _numpy():
    try:
        import numpy as np
    except ImportError as exc:  # pragma: no cover - numpy comes with pyarrow/pandas
        raise ImportError("samyama_torch needs numpy: pip install numpy") from exc
    return np


def _torch():
    try:
        import torch
    except ImportError as exc:
        raise ImportError("this needs PyTorch: pip install torch") from exc
    return torch


def _as_table(data: Any):
    """A pyarrow Table from a Table or a pandas DataFrame."""
    import pyarrow as pa

    if isinstance(data, pa.Table):
        return data
    if type(data).__name__ == "DataFrame":
        return pa.Table.from_pandas(data, preserve_index=False)
    raise TypeError(f"expected a pyarrow.Table or pandas.DataFrame, not {type(data).__name__}")


def _null_error(column: str, nulls: int, rows: int, role: str) -> ValueError:
    return ValueError(
        f"{role} column {column!r} has {nulls} null(s) in {rows} rows. Nothing is filled in "
        f"for you: decide in the query, e.g. coalesce(x.{column}, 0) AS {column}, or drop "
        f"those rows with WHERE x.{column} IS NOT NULL."
    )


def _feature_block(table, name: str):
    """One column as a 2-D float32 block and the names of its output features."""
    import pyarrow as pa

    np = _numpy()
    col = table.column(name).combine_chunks()
    rows = len(col)
    if col.null_count:
        raise _null_error(name, col.null_count, rows, "feature")
    t = col.type
    if pa.types.is_integer(t) or pa.types.is_floating(t) or pa.types.is_boolean(t):
        values = col.to_numpy(zero_copy_only=False).astype(np.float32, copy=False)
        return values.reshape(rows, 1), [name]
    if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
        inner = t.value_type
        if not (pa.types.is_integer(inner) or pa.types.is_floating(inner) or pa.types.is_boolean(inner)):
            raise ValueError(
                f"feature column {name!r} is a list of {inner}; a list feature must hold numbers"
            )
        lengths = col.value_lengths().to_numpy(zero_copy_only=False) if not pa.types.is_fixed_size_list(t) \
            else np.full(rows, t.list_size)
        if rows and (lengths.min() != lengths.max()):
            first = int(np.argmax(lengths != lengths[0]))
            raise ValueError(
                f"feature column {name!r} is ragged: row 0 has {int(lengths[0])} values and "
                f"row {first} has {int(lengths[first])}. Every row of a list feature must have "
                f"the same length."
            )
        flat = col.flatten()
        if flat.null_count:
            raise ValueError(f"feature column {name!r} has {flat.null_count} null element(s) inside its lists")
        width = int(lengths[0]) if rows else 0
        values = flat.to_numpy(zero_copy_only=False).astype(np.float32, copy=False)
        return values.reshape(rows, width), [f"{name}[{i}]" for i in range(width)]
    raise ValueError(
        f"feature column {name!r} is {t}; features must be numbers or lists of numbers. "
        f"Encode it in the query, or use it as the label (text labels become classes)."
    )


def _label_array(table, name: str):
    """The label column as (values, classes or None)."""
    import pyarrow as pa

    np = _numpy()
    col = table.column(name).combine_chunks()
    if col.null_count:
        raise _null_error(name, col.null_count, len(col), "label")
    t = col.type
    if pa.types.is_integer(t) or pa.types.is_boolean(t):
        return col.to_numpy(zero_copy_only=False).astype(np.int64, copy=False), None
    if pa.types.is_floating(t):
        return col.to_numpy(zero_copy_only=False).astype(np.float32, copy=False), None
    if pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_dictionary(t):
        values = [str(v) for v in col.to_pylist()]
        classes = sorted(set(values))
        index = {c: i for i, c in enumerate(classes)}
        return np.array([index[v] for v in values], dtype=np.int64), classes
    raise ValueError(f"label column {name!r} is {t}; a label must be a number, a boolean or text")


class GraphDataset:
    """A query result as features ``x`` and, optionally, labels ``y``.

    ``dataset[i]`` is ``(x[i], y[i])`` with a label, ``x[i]`` without; both are
    NumPy, which a ``DataLoader`` turns into tensors. Attributes:

    * ``x`` -- ``float32`` array, rows by features;
    * ``y`` -- the labels (``int64`` classes or ``float32`` targets), or ``None``;
    * ``feature_names`` -- one name per column of ``x`` (``emb[3]`` for a list);
    * ``classes`` -- the label's text values in index order, when it was text;
    * ``ids`` -- the ``id_column``'s values, kept beside ``x`` and not in it.
    """

    def __init__(
        self,
        table: Any,
        features: Optional[Sequence[str]] = None,
        label: Optional[str] = None,
        *,
        id_column: Optional[str] = None,
    ) -> None:
        np = _numpy()
        table = _as_table(table)
        names = list(table.column_names)
        for wanted, role in [(label, "label"), (id_column, "id_column")]:
            if wanted is not None and wanted not in names:
                raise KeyError(f"{role} {wanted!r} is not a column; the query returned {names}")
        if features is None:
            features = [n for n in names if n not in (label, id_column)]
        else:
            features = list(features)
            missing = [f for f in features if f not in names]
            if missing:
                raise KeyError(f"feature(s) {missing} are not columns; the query returned {names}")
            clash = [f for f in features if f in (label, id_column)]
            if clash:
                raise ValueError(f"{clash} cannot be both a feature and the label or id column")
        if not features:
            raise ValueError("no feature columns: name at least one in `features`")

        blocks: List[Any] = []
        self.feature_names: List[str] = []
        for f in features:
            block, fnames = _feature_block(table, f)
            blocks.append(block)
            self.feature_names.extend(fnames)
        self.x = np.ascontiguousarray(np.hstack(blocks), dtype=np.float32) if blocks else None
        self.y, self.classes = (None, None) if label is None else _label_array(table, label)
        self.ids = (
            None if id_column is None
            else table.column(id_column).combine_chunks().to_numpy(zero_copy_only=False)
        )
        self.label = label

    @classmethod
    def from_query(
        cls,
        query: str,
        *,
        features: Optional[Sequence[str]] = None,
        label: Optional[str] = None,
        id_column: Optional[str] = None,
        client: Any = None,
        graph: str = "default",
        base_url: Optional[str] = None,
    ) -> "GraphDataset":
        """Run a read query and build the dataset from its result.

        With ``client`` (a ``SamyamaClient``, embedded or remote) the result is
        ``client.query_arrow``; without one it is the server's export over HTTP
        through ``samyama_arrow``, at ``base_url`` or ``SAMYAMA_HTTP``.
        """
        if client is not None:
            table = client.query_arrow(query, graph=graph)
        else:
            from samyama_arrow import table as http_table

            table = http_table(query, graph=graph, base_url=base_url)
        return cls(table, features, label, id_column=id_column)

    def __len__(self) -> int:
        return int(self.x.shape[0])

    def __getitem__(self, index: int):
        if self.y is None:
            return self.x[index]
        return self.x[index], self.y[index]

    @property
    def num_features(self) -> int:
        return int(self.x.shape[1])

    def tensors(self) -> Tuple[Any, ...]:
        """``(x,)`` or ``(x, y)`` as torch tensors sharing this dataset's memory."""
        torch = _torch()
        x = torch.from_numpy(self.x)
        return (x,) if self.y is None else (x, torch.from_numpy(self.y))

    def dataloader(self, batch_size: int = 32, shuffle: bool = False, **kwargs: Any):
        """A ``torch.utils.data.DataLoader`` over this dataset.

        Extra keyword arguments go to ``DataLoader`` as they are
        (``num_workers``, ``drop_last``, a ``generator`` for a seeded shuffle).
        """
        torch = _torch()
        return torch.utils.data.DataLoader(self, batch_size=batch_size, shuffle=shuffle, **kwargs)

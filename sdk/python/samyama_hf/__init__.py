"""Graph query results as a HuggingFace ``datasets.Dataset`` (ML-10, #1751).

    from samyama import SamyamaClient
    from samyama_hf import load_dataset

    ds = load_dataset(
        "MATCH (d:Doc) RETURN d.text AS text, d.topic AS label",
        client=SamyamaClient.embedded(),
    )
    splits = ds.train_test_split(test_size=0.2, seed=0)   # the datasets API from here on

A ``datasets.Dataset`` is an Arrow table underneath, and the query result
already is one (``SamyamaClient.query_arrow``, or the server's export through
``samyama_arrow`` when no client is given), so the dataset is built **on the
same buffers**: no row is converted to Python or copied. Column names and Arrow
types carry over as they are -- an integer property is ``int64``, a list of
floats a ``List(float32)`` or ``float64`` feature -- and the rest of the
``datasets`` API (``map``, ``filter``, ``train_test_split``,
``with_format("torch")``, ``push_to_hub``) applies unchanged.

``datasets`` and pyarrow are optional: imported when a function needs them,
with an ``ImportError`` that names the package.
"""

from __future__ import annotations

from typing import Any, Optional

__all__ = ["load_dataset", "to_hf_dataset"]


def _datasets():
    try:
        import datasets
        from datasets.table import InMemoryTable
    except ImportError as exc:
        raise ImportError("samyama_hf needs HuggingFace datasets: pip install datasets") from exc
    return datasets, InMemoryTable


def to_hf_dataset(table: Any, *, split: Optional[str] = None) -> Any:
    """A ``datasets.Dataset`` over a pyarrow Table, sharing its memory.

    ``split`` names it (``"train"``, ...) as ``datasets`` records splits; it
    changes nothing else.
    """
    import pyarrow as pa

    if not isinstance(table, pa.Table):
        raise TypeError(f"expected a pyarrow.Table, not {type(table).__name__}")
    datasets, InMemoryTable = _datasets()
    return datasets.Dataset(InMemoryTable(table), split=split)


def load_dataset(
    query: str,
    *,
    client: Any = None,
    graph: str = "default",
    base_url: Optional[str] = None,
    split: Optional[str] = None,
) -> Any:
    """Run a read query and return its result as a ``datasets.Dataset``.

    With ``client`` (a ``SamyamaClient``, embedded or remote) the result is
    ``client.query_arrow``; without one it is the server's export over HTTP
    through ``samyama_arrow``, at ``base_url`` or ``SAMYAMA_HTTP``. Reads only,
    as both of those are.
    """
    if client is not None:
        table = client.query_arrow(query, graph=graph)
    else:
        from samyama_arrow import table as http_table

        table = http_table(query, graph=graph, base_url=base_url)
    return to_hf_dataset(table, split=split)

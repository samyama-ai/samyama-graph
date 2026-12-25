"""Cypher literals and parameter inlining for the framework adapters.

The Python client sends query text only; it has no parameter map. LangChain's
``GraphStore.query(query, params)`` and LlamaIndex's
``structured_query(query, param_map)`` both hand over parameters, and the
adapters write values that came out of documents and model output. Pasting
those into a query with ``str.format`` is how a quote in a document becomes a
broken query, or a different one. So every value passes through
:func:`literal`, and every name through :func:`identifier`.
"""

from __future__ import annotations

import math
import re
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

_PLAIN_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def identifier(name: str) -> str:
    """A label, relationship type or property key, backticked.

    Model-extracted labels are free text ("works at", "Côte d'Ivoire"), so the
    name is not validated against a pattern: it is quoted, with any backtick
    inside it doubled, which is how Cypher escapes one. An empty name has no
    quoted form and is refused.
    """
    if not isinstance(name, str) or name == "":
        raise ValueError(f"a Cypher name must be a non-empty string, got {name!r}")
    return "`" + name.replace("`", "``") + "`"


def _string(value: str) -> str:
    return (
        "'"
        + value.replace("\\", "\\\\")
        .replace("'", "\\'")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\t", "\\t")
        + "'"
    )


def literal(value: Any) -> str:
    """A Python value as a Cypher literal.

    ``None``, ``bool``, ``int``, ``float``, ``str``, lists/tuples and
    string-keyed mappings, nested to any depth. Anything else raises
    ``TypeError`` rather than being turned into its ``str()``: a value the
    caller did not expect to be stored as text should not silently become text.
    NaN and infinity have no Cypher literal and raise ``ValueError``.
    """
    if value is None:
        return "null"
    if isinstance(value, bool):  # before int: bool is an int subclass
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            raise ValueError(f"{value!r} has no Cypher literal")
        return repr(value)
    if isinstance(value, str):
        return _string(value)
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(literal(v) for v in value) + "]"
    if isinstance(value, Mapping):
        parts = []
        for k, v in value.items():
            if not isinstance(k, str):
                raise TypeError(f"map keys must be strings, got {k!r}")
            parts.append(f"{identifier(k)}: {literal(v)}")
        return "{" + ", ".join(parts) + "}"
    raise TypeError(f"no Cypher literal for {type(value).__name__}: {value!r}")


def inline_params(query: str, params: Optional[Mapping[str, Any]]) -> str:
    """Replace each ``$name`` in *query* with ``literal(params[name])``.

    Only outside string literals, backticked names and comments, so a ``$`` in
    ``'costs $5'`` is left alone. A ``$name`` with no value raises ``KeyError``
    rather than reaching the engine as an unbound parameter.
    """
    if not params:
        return query
    out: List[str] = []
    i, n = 0, len(query)
    while i < n:
        c = query[i]
        if c in ("'", '"', "`"):
            j = i + 1
            while j < n:
                if query[j] == "\\" and c != "`":
                    j += 2
                    continue
                if query[j] == c:
                    if c == "`" and j + 1 < n and query[j + 1] == "`":
                        j += 2
                        continue
                    break
                j += 1
            out.append(query[i : j + 1])
            i = j + 1
            continue
        if query.startswith("//", i):
            j = query.find("\n", i)
            j = n if j < 0 else j
            out.append(query[i:j])
            i = j
            continue
        if query.startswith("/*", i):
            j = query.find("*/", i + 2)
            j = n if j < 0 else j + 2
            out.append(query[i:j])
            i = j
            continue
        if c == "$":
            m = re.match(r"\$([A-Za-z_][A-Za-z0-9_]*)", query[i:])
            if m:
                name = m.group(1)
                if name not in params:
                    raise KeyError(f"no value for parameter ${name}")
                out.append(literal(params[name]))
                i += m.end()
                continue
        out.append(c)
        i += 1
    return "".join(out)


def rows(result: Any) -> List[Dict[str, Any]]:
    """A ``QueryResult`` as one dict per row, keyed by column."""
    cols = list(result.columns)
    return [dict(zip(cols, rec)) for rec in result.records]


def node_properties(value: Any) -> Dict[str, Any]:
    """The properties of a node as the client returns it.

    A node comes back as ``{'id', 'labels', 'properties'}``; anything else
    (``properties(n)`` already, or a map) is taken as the properties.
    """
    if isinstance(value, Mapping) and "properties" in value and "labels" in value:
        return dict(value["properties"])
    return dict(value) if isinstance(value, Mapping) else {}


def node_labels(value: Any) -> List[str]:
    if isinstance(value, Mapping):
        return list(value.get("labels") or [])
    return []


def type_name(value: Any) -> str:
    """The Neo4j-style type name LangChain's structured schema uses."""
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, int):
        return "INTEGER"
    if isinstance(value, float):
        return "FLOAT"
    if isinstance(value, str):
        return "STRING"
    if isinstance(value, (list, tuple)):
        return "LIST"
    if isinstance(value, Mapping):
        return "MAP"
    return type(value).__name__.upper()


def scalar_properties(props: Mapping[str, Any]) -> Dict[str, Any]:
    """Drop the values :func:`literal` cannot write (objects, NaN).

    Document metadata from loaders carries datetimes and other objects. They
    are left out rather than stringified, for the reason :func:`literal`
    gives; the caller keeps the original metadata.
    """
    kept: Dict[str, Any] = {}
    for k, v in props.items():
        if not isinstance(k, str) or k == "":
            continue
        try:
            literal(v)
        except (TypeError, ValueError):
            continue
        kept[k] = v
    return kept


def chunked(items: Sequence[Any], size: int) -> Iterable[Sequence[Any]]:
    for start in range(0, len(items), size):
        yield items[start : start + size]

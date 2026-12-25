"""Base class and shared helpers for tool generators."""

from __future__ import annotations

import json
import math
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

from samyama_mcp.escape import escape_string

if TYPE_CHECKING:
    from samyama_mcp.schema import GraphSchema


def to_dicts(result) -> list[dict]:
    """Convert a ``QueryResult`` (columns + records) to a list of dicts."""
    return [dict(zip(result.columns, row)) for row in result.records]


def is_embedded_client(client, required_method: str) -> bool:
    """Return True only when *client* is backed by an embedded engine (#2292).

    ``SamyamaClient`` is a PyO3 class that defines ``page_rank``, ``bfs``,
    ``wcc`` and ``vector_search`` on the class regardless of mode, raising at
    call time in remote mode. Checking ``client.is_embedded`` when it is a
    boolean prevents remote clients from registering tools that always fail,
    while preserving ``hasattr`` fallback for test mocks.
    """
    flag = getattr(client, "is_embedded", None)
    if isinstance(flag, bool):
        return flag and hasattr(client, required_method)
    return hasattr(client, required_method)


def supports_bound_params(client) -> bool:
    """True when ``client.query_readonly(..., params={...})`` is supported."""
    return (
        isinstance(getattr(client, "is_embedded", None), bool)
        or getattr(client, "_supports_bound_params", False) is True
    )


def lookup_property_type(schema: GraphSchema, label: str, prop_name: str) -> str:
    """Return the discovered type name for ``label.prop_name``, defaulting to ``'String'``."""
    for nt in schema.node_types:
        if nt.label == label:
            for p in nt.properties:
                if p.name == prop_name:
                    return p.type or "String"
    return "String"


def coerce_property_value(raw_value: Any, prop_type: str) -> Any:
    """Coerce *raw_value* to match *prop_type* discovered from the graph schema (#2292)."""
    t = (prop_type or "String").strip().lower()
    if t in ("integer", "int", "int64"):
        if isinstance(raw_value, bool):
            raise ValueError(f"Expected integer value, got boolean {raw_value!r}")
        if isinstance(raw_value, int):
            return raw_value
        return int(str(raw_value).strip())
    if t in ("float", "double", "float64"):
        if isinstance(raw_value, bool):
            raise ValueError(f"Expected float value, got boolean {raw_value!r}")
        val = float(raw_value if isinstance(raw_value, (int, float)) else str(raw_value).strip())
        if not math.isfinite(val):
            raise ValueError(f"Expected finite float value, got {raw_value!r}")
        return val
    if t in ("boolean", "bool"):
        if isinstance(raw_value, bool):
            return raw_value
        s = str(raw_value).strip().lower()
        if s in ("true", "1", "yes"):
            return True
        if s in ("false", "0", "no"):
            return False
        raise ValueError(f"Expected boolean value, got {raw_value!r}")
    return raw_value if isinstance(raw_value, str) else str(raw_value)


def format_cypher_literal(coerced_value: Any) -> str:
    """Render a coerced scalar as a typed Cypher literal for mock clients without ``params=``."""
    if isinstance(coerced_value, bool):
        return "true" if coerced_value else "false"
    if isinstance(coerced_value, int):
        return str(coerced_value)
    if isinstance(coerced_value, float):
        return repr(coerced_value)
    return f'"{escape_string(str(coerced_value))}"'


def query_readonly_with_param(
    client,
    graph: str,
    cypher_with_param: str,
    param_name: str,
    coerced_value: Any,
):
    """Run a read-only query with ``$param_name`` bound to *coerced_value* (#2292)."""
    if supports_bound_params(client):
        return client.query_readonly(
            cypher_with_param, graph, params={param_name: coerced_value}
        )
    inline = cypher_with_param.replace(
        f"${param_name}", format_cypher_literal(coerced_value)
    )
    return client.query_readonly(inline, graph)


class ToolGenerator(ABC):
    """Abstract base for tool generators.

    Subclasses implement :meth:`register` which decorates closures with
    ``mcp.tool()`` and returns a list of registered tool names.
    """

    def __init__(self, client, graph: str, schema: GraphSchema):
        self.client = client
        self.graph = graph
        self.schema = schema

    @abstractmethod
    def register(self, mcp) -> list[str]:
        """Register tools on *mcp* and return their names."""

    @staticmethod
    def _json(data) -> str:
        return json.dumps(data, default=str)

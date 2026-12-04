"""Base class and shared helpers for tool generators."""

from __future__ import annotations

import json
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from samyama_mcp.schema import GraphSchema


#: Every generated tool reads the graph and nothing else (#2215). Declared so a
#: client can tell, without calling it, that a tool changes nothing and can be
#: repeated; the engine enforces it, because each tool runs ``query_readonly``.
READ_ONLY = {
    "readOnlyHint": True,
    "destructiveHint": False,
    "idempotentHint": True,
    "openWorldHint": False,
}


def register_tool(mcp, fn):
    """Register *fn* on *mcp* as a read-only tool; return it."""
    mcp.tool(annotations=READ_ONLY)(fn)
    return fn


#: A property's schema type, as the Python type a tool argument is declared
#: with. A value then reaches the engine as that type: an integer id is looked
#: up as 42, not "42", which matched nothing (#2292).
PY_TYPES = {"String": str, "Integer": int, "Float": float, "Boolean": bool}


def as_schema_type(text, schema_type: str | None):
    """*text* as the property's schema type when it reads as one, else as is.

    Some tool arguments arrive as text because the property they match is
    chosen at call time; ``"42"`` against an Integer property means 42.
    """
    if not isinstance(text, str):
        return text
    try:
        if schema_type == "Integer":
            return int(text)
        if schema_type == "Float":
            return float(text)
    except ValueError:
        return text
    if schema_type == "Boolean" and text.lower() in ("true", "false"):
        return text.lower() == "true"
    return text


def to_dicts(result) -> list[dict]:
    """Convert a ``QueryResult`` (columns + records) to a list of dicts."""
    return [dict(zip(result.columns, row)) for row in result.records]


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

    def _prop_type(self, label: str, prop: str) -> str | None:
        """The schema type of ``label.prop``, or None if the schema has none."""
        for nt in self.schema.node_types:
            if nt.label == label:
                for p in nt.properties:
                    if p.name == prop:
                        return p.type
        return None

    @staticmethod
    def _json(data) -> str:
        return json.dumps(data, default=str)

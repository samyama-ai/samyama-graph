"""Base class and shared helpers for tool generators."""

from __future__ import annotations

import json
import math
import re
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from samyama_mcp.schema import GraphSchema


#: Every generated tool reads the graph and nothing else (#2215). Declared so a
#: client can tell, without calling it, that a tool changes nothing and can be
#: repeated. Every tool that runs Cypher runs it with ``query_readonly``, so the
#: engine enforces it; the algorithm and vector tools call the client's read
#: methods (``page_rank``, ``bfs``, ``vector_search``), which do not write.
READ_ONLY = {
    "readOnlyHint": True,
    "destructiveHint": False,
    "idempotentHint": True,
    "openWorldHint": False,
}


#: Rows a search or traversal tool returns when the caller gives no ``limit``.
DEFAULT_LIMIT = 25

#: The most rows a search or traversal tool returns, whatever ``limit`` says.
MAX_LIMIT = 100

#: The deepest ``traverse_<type>`` walks, whatever ``max_hops`` says.
MAX_HOPS = 5

#: ``traverse_<type>``'s depth when the caller gives no ``max_hops``.
DEFAULT_HOPS = 3


def bounded(value, default: int, most: int) -> int:
    """*value* as an int from 1 to *most*; *default* when it is not a number.

    A model passes ``limit`` as it sees fit, so ``0``, ``-1`` and ``"ten"``
    must not reach ``LIMIT`` (``LIMIT -1`` is an error, not a cap).
    """
    try:
        n = int(value)
    except (TypeError, ValueError):
        n = default
    return max(1, min(n, most))


def is_embedded_client(client, required_method: str) -> bool:
    """Whether *client* can run *required_method* in this process (#2292).

    ``SamyamaClient`` has ``page_rank``, ``vector_search`` and the like in both
    modes and raises when a remote client calls one, so ``hasattr`` alone does
    not answer it. A client without a boolean ``is_embedded`` is judged by
    ``hasattr``.
    """
    flag = getattr(client, "is_embedded", None)
    if isinstance(flag, bool) and not flag:
        return False
    return hasattr(client, required_method)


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
    chosen at call time; ``"42"`` against an Integer property means 42. Only
    plain decimal text converts: Python's ``int("4_2")`` is 42 and
    ``float("nan")`` is a float the engine cannot bind, and neither is what a
    caller who typed them meant, so both stay text.
    """
    if not isinstance(text, str):
        return text
    if schema_type == "Integer" and _INTEGER.fullmatch(text.strip()):
        return int(text)
    if schema_type == "Float" and _FLOAT.fullmatch(text.strip()):
        value = float(text)
        return value if math.isfinite(value) else text
    if schema_type == "Boolean" and text.lower() in ("true", "false"):
        return text.lower() == "true"
    return text


_INTEGER = re.compile(r"[+-]?\d+")
_FLOAT = re.compile(r"[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?")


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

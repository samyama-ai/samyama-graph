"""Samyama MCP Server (Deprecated) — legacy Python FastMCP tool generator.

Deprecated (#2523): ``samyama_mcp`` and ``samyama-mcp-serve`` are feature-frozen
and scheduled for removal in two minor releases. Use the canonical Rust engine
MCP server via ``samyama mcp`` (``uvx --from samyama samyama mcp``) or
``POST /mcp`` instead.
"""

from __future__ import annotations

import warnings

__version__ = "0.7.0"

_DEPRECATION_MSG = (
    "samyama_mcp is deprecated and feature-frozen (#2523); migrate to "
    "`samyama mcp` (`uvx --from samyama samyama mcp --snapshot ...` or `--url ...`) "
    "and convert YAML `custom_tools` via `samyama mcp convert-config`. "
    "samyama_mcp will be removed in two minor releases."
)

__all__ = ["SamyamaMCPServer", "CypherSchemaDiscovery", "GraphSchema"]


def __getattr__(name: str):
    if name == "SamyamaMCPServer":
        warnings.warn(_DEPRECATION_MSG, DeprecationWarning, stacklevel=2)
        from samyama_mcp.server import SamyamaMCPServer

        return SamyamaMCPServer
    if name in ("CypherSchemaDiscovery", "GraphSchema"):
        from samyama_mcp import schema as _schema

        return getattr(_schema, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

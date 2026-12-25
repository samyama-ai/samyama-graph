"""SamyamaMCPServer — orchestrates schema discovery and tool registration."""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING

from fastmcp import FastMCP

from samyama_mcp.config import ToolConfig
from samyama_mcp.escape import escape_string, is_readonly_cypher
from samyama_mcp.schema import CypherSchemaDiscovery

if TYPE_CHECKING:
    from samyama_mcp.schema import GraphSchema


def _sanitize_graph_prefix(graph: str) -> str:
    cleaned = re.sub(r"[^0-9A-Za-z_]+", "_", graph.strip().lower()).strip("_")
    return cleaned or "graph"


class _PrefixedMCP:
    """Adapter that prefixes registered tool names with ``<graph>_`` (#2292)."""

    def __init__(self, mcp, prefix: str):
        self._mcp = mcp
        self._prefix = prefix

    def tool(self):
        def decorator(fn):
            fn.__name__ = f"{self._prefix}{fn.__name__}"
            self._mcp.tool()(fn)
            return fn

        return decorator


class SamyamaMCPServer:
    """Auto-generates and serves MCP tools from a live Samyama graph.

    Usage::

        from samyama import SamyamaClient
        from samyama_mcp import SamyamaMCPServer

        client = SamyamaClient.embedded()
        server = SamyamaMCPServer(client)
        server.run()
    """

    def __init__(
        self,
        client,
        graph: str = "default",
        server_name: str | None = None,
        config: ToolConfig | None = None,
        graphs: list[str] | None = None,
    ):
        self.client = client
        self.config = config or ToolConfig.default()

        resolved_graphs = (
            [g.strip() for g in graphs if g and g.strip()]
            if graphs
            else (
                [g.strip() for g in self.config.graphs if g and g.strip()]
                if self.config.graphs
                else [graph]
            )
        )
        # Preserve order while deduplicating
        self.graphs: list[str] = list(dict.fromkeys(resolved_graphs)) or [graph]
        self.graph: str = self.graphs[0]

        # Discover schema for every served graph (#2292)
        self.schemas: dict[str, GraphSchema] = {
            g: CypherSchemaDiscovery(client, g).discover() for g in self.graphs
        }
        self.schema: GraphSchema = self.schemas[self.graph]

        # Build descriptive server name
        if server_name is None:
            if len(self.graphs) > 1:
                joined = ", ".join(self.graphs[:5])
                if len(self.graphs) > 5:
                    joined += ", ..."
                server_name = f"Samyama Graphs ({joined})"
            else:
                labels = ", ".join(nt.label for nt in self.schema.node_types[:5])
                if len(self.schema.node_types) > 5:
                    labels += ", ..."
                server_name = f"Samyama Graph ({labels})" if labels else "Samyama Graph"

        self.mcp = FastMCP(server_name)
        self.tool_names: list[str] = []

        # Register tools
        self._register_tools()

    # ------------------------------------------------------------------
    # Tool registration
    # ------------------------------------------------------------------

    def _filtered_schema(self, raw_schema: GraphSchema) -> GraphSchema:
        exclude = set(self.config.exclude_labels)
        if not exclude:
            return raw_schema
        from samyama_mcp.schema import GraphSchema

        return GraphSchema(
            node_types=[
                nt for nt in raw_schema.node_types if nt.label not in exclude
            ],
            edge_types=raw_schema.edge_types,
            indexes=[idx for idx in raw_schema.indexes if idx[0] not in exclude],
            constraints=raw_schema.constraints,
            vector_indexes=[
                vi for vi in raw_schema.vector_indexes if vi.label not in exclude
            ],
            total_nodes=raw_schema.total_nodes,
            total_edges=raw_schema.total_edges,
        )

    def _register_tools(self) -> None:
        from samyama_mcp.generators import (
            AlgorithmToolGenerator,
            EdgeToolGenerator,
            GenericToolGenerator,
            NodeToolGenerator,
            VectorToolGenerator,
        )

        cfg = self.config

        if len(self.graphs) == 1:
            schema = self._filtered_schema(self.schema)
            gen = GenericToolGenerator(self.client, self.graph, schema)
            self.tool_names.extend(gen.register(self.mcp))

            if cfg.include_node_tools:
                gen = NodeToolGenerator(self.client, self.graph, schema)
                self.tool_names.extend(gen.register(self.mcp))

            if cfg.include_edge_tools:
                gen = EdgeToolGenerator(self.client, self.graph, schema)
                self.tool_names.extend(gen.register(self.mcp))

            if cfg.include_algorithm_tools:
                gen = AlgorithmToolGenerator(self.client, self.graph, schema)
                self.tool_names.extend(gen.register(self.mcp))

            if cfg.include_vector_tools:
                gen = VectorToolGenerator(self.client, self.graph, schema)
                self.tool_names.extend(gen.register(self.mcp))

            for ct in cfg.custom_tools:
                self._register_custom_tool(ct, graph_name=self.graph, target_mcp=self.mcp)
            return

        # Multi-graph mode (#2292): one process serving >= 2 graphs.
        filtered_schemas = {
            g: self._filtered_schema(s) for g, s in self.schemas.items()
        }
        self._register_multigraph_generic_tools(filtered_schemas)

        for g in self.graphs:
            prefix = f"{_sanitize_graph_prefix(g)}_"
            prefixed_mcp = _PrefixedMCP(self.mcp, prefix)
            schema = filtered_schemas[g]

            if cfg.include_node_tools:
                names = NodeToolGenerator(self.client, g, schema).register(prefixed_mcp)
                self.tool_names.extend(names)

            if cfg.include_edge_tools:
                names = EdgeToolGenerator(self.client, g, schema).register(prefixed_mcp)
                self.tool_names.extend(names)

            if cfg.include_algorithm_tools:
                names = AlgorithmToolGenerator(self.client, g, schema).register(prefixed_mcp)
                self.tool_names.extend(names)

            if cfg.include_vector_tools:
                names = VectorToolGenerator(self.client, g, schema).register(prefixed_mcp)
                self.tool_names.extend(names)

            for ct in cfg.custom_tools:
                self._register_custom_tool(ct, graph_name=g, target_mcp=prefixed_mcp)

    def _register_multigraph_generic_tools(
        self, filtered_schemas: dict[str, GraphSchema]
    ) -> None:
        client = self.client
        allowed_graphs = list(self.graphs)
        default_graph = self.graph

        @self.mcp.tool()
        def list_graphs() -> str:
            """List all graphs served by this MCP server instance."""
            return json.dumps({"graphs": allowed_graphs, "default": default_graph})

        @self.mcp.tool()
        def cypher_query(cypher: str, graph: str = default_graph) -> str:
            """Execute a read-only Cypher query against one of the served graphs."""
            if graph not in filtered_schemas:
                return json.dumps(
                    {
                        "error": f"Unknown graph {graph!r}; available graphs: {', '.join(allowed_graphs)}"
                    }
                )
            if not is_readonly_cypher(cypher):
                return json.dumps({"error": "Write operations are not allowed."})
            try:
                from samyama_mcp.generators.base import to_dicts

                result = client.query_readonly(cypher, graph)
                return json.dumps(to_dicts(result), default=str)
            except Exception as exc:
                return json.dumps({"error": str(exc)})

        @self.mcp.tool()
        def schema_info(graph: str = "") -> str:
            """Return schema for a specific served graph, or all served graphs if omitted."""
            if graph:
                if graph not in filtered_schemas:
                    return json.dumps(
                        {
                            "error": f"Unknown graph {graph!r}; available graphs: {', '.join(allowed_graphs)}"
                        }
                    )
                return json.dumps(filtered_schemas[graph].to_dict(), default=str)
            return json.dumps(
                {g: s.to_dict() for g, s in filtered_schemas.items()},
                default=str,
            )

        self.tool_names.extend(["list_graphs", "cypher_query", "schema_info"])

    def _register_custom_tool(
        self, ct, graph_name: str | None = None, target_mcp=None
    ) -> None:
        client = self.client
        graph = graph_name or self.graph
        mcp_target = target_mcp or self.mcp
        template = ct.cypher_template
        params = {p["name"]: p.get("default") for p in ct.parameters}
        param_types = {p["name"]: p.get("type", "str") for p in ct.parameters}

        def custom_tool(**kwargs) -> str:
            merged = {**params, **kwargs}
            for key, val in merged.items():
                if isinstance(val, str):
                    merged[key] = escape_string(val)
            cypher = template.format(**merged)
            if not is_readonly_cypher(cypher):
                return json.dumps({"error": "Write operations are not allowed."})
            try:
                from samyama_mcp.generators.base import to_dicts

                result = client.query_readonly(cypher, graph)
                return json.dumps(to_dicts(result), default=str)
            except Exception as exc:
                return json.dumps({"error": str(exc)})

        custom_tool.__name__ = ct.name
        custom_tool.__doc__ = ct.description

        # Build annotations for FastMCP parameter discovery
        annotations = {}
        for p in ct.parameters:
            ptype = p.get("type", "str")
            if ptype == "int":
                annotations[p["name"]] = int
            elif ptype == "float":
                annotations[p["name"]] = float
            else:
                annotations[p["name"]] = str
        annotations["return"] = str
        custom_tool.__annotations__ = annotations

        # Set defaults
        import inspect

        sig_params = []
        for p in ct.parameters:
            default = p.get("default", inspect.Parameter.empty)
            ptype = p.get("type", "str")
            if ptype == "int" and default is not inspect.Parameter.empty:
                default = int(default)
            elif ptype == "float" and default is not inspect.Parameter.empty:
                default = float(default)
            sig_params.append(
                inspect.Parameter(
                    p["name"],
                    inspect.Parameter.KEYWORD_ONLY,
                    default=default,
                )
            )
        custom_tool.__signature__ = inspect.Signature(sig_params)

        mcp_target.tool()(custom_tool)
        self.tool_names.append(custom_tool.__name__)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def list_tools(self) -> list[str]:
        """Return all registered tool names."""
        return list(self.tool_names)

    def run(self) -> None:
        """Start the MCP server (stdio transport)."""
        self.mcp.run()

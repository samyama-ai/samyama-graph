"""SamyamaMCPServer — orchestrates schema discovery and tool registration."""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING

from fastmcp import FastMCP

from samyama_mcp.config import ToolConfig
from samyama_mcp.escape import is_readonly_cypher
from samyama_mcp.generators.base import READ_ONLY
from samyama_mcp.schema import CypherSchemaDiscovery

if TYPE_CHECKING:
    from samyama_mcp.schema import GraphSchema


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
    ):
        self.client = client
        self.graph = graph
        self.config = config or ToolConfig.default()

        # Discover schema
        self.schema: GraphSchema = CypherSchemaDiscovery(client, graph).discover()

        # Build descriptive server name
        if server_name is None:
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

    def _register_tools(self) -> None:
        from samyama_mcp.generators import (
            AlgorithmToolGenerator,
            EdgeToolGenerator,
            GenericToolGenerator,
            NodeToolGenerator,
            VectorToolGenerator,
            MemoryToolGenerator,
        )

        cfg = self.config
        exclude = set(cfg.exclude_labels)

        # Filter schema by excluded labels
        schema = self.schema
        if exclude:
            from samyama_mcp.schema import GraphSchema

            schema = GraphSchema(
                node_types=[
                    nt for nt in self.schema.node_types if nt.label not in exclude
                ],
                edge_types=self.schema.edge_types,
                indexes=[
                    idx for idx in self.schema.indexes if idx[0] not in exclude
                ],
                constraints=self.schema.constraints,
                vector_indexes=[
                    vi
                    for vi in self.schema.vector_indexes
                    if vi.label not in exclude
                ],
                total_nodes=self.schema.total_nodes,
                total_edges=self.schema.total_edges,
            )

        # Always register generic tools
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

        if cfg.include_memory_tools:
            gen = MemoryToolGenerator(self.client, self.graph, schema,
                                      writes=cfg.include_memory_write_tools,
                                      http_url=cfg.memory_http_url)
            self.tool_names.extend(gen.register(self.mcp))

        # Custom tools from config
        for ct in cfg.custom_tools:
            self._register_custom_tool(ct)

    def _register_custom_tool(self, ct) -> None:
        client = self.client
        graph = self.graph
        params = {p["name"]: p.get("default") for p in ct.parameters}
        # Refusals are the call's answer rather than an exception here, so one
        # bad entry in a config does not stop the server from starting.
        try:
            cypher = bind_template(ct.cypher_template, list(params), ct.name)
            refusal = None if is_readonly_cypher(cypher) else "Write operations are not allowed."
        except ValueError as exc:
            cypher, refusal = "", str(exc)

        def custom_tool(**kwargs) -> str:
            if refusal:
                return json.dumps({"error": refusal})
            merged = {**params, **kwargs}
            try:
                from samyama_mcp.generators.base import to_dicts

                result = client.query_readonly(cypher, graph, params=merged)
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

        self.mcp.tool(annotations=READ_ONLY)(custom_tool)
        self.tool_names.append(ct.name)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def list_tools(self) -> list[str]:
        """Return all registered tool names."""
        return list(self.tool_names)

    def run(self) -> None:
        """Start the MCP server (stdio transport)."""
        self.mcp.run()


_PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _masked(text: str) -> str:
    """*text* with ``{{`` and ``}}`` blanked, so an escaped brace is no placeholder."""
    return text.replace("{{", "\0\0").replace("}}", "\0\0")


def _comment_end(text: str, i: int) -> int:
    """Where the comment starting at *i* ends, or 0 when none starts there."""
    if text.startswith("//", i):
        end = text.find("\n", i)
        return len(text) if end < 0 else end
    if text.startswith("/*", i):
        end = text.find("*/", i + 2)
        return len(text) if end < 0 else end + 2
    return 0


def bind_template(template: str, names: list[str], tool: str = "") -> str:
    """A custom tool's Cypher template with its parameters as ``$name`` (#2215).

    A template written as ``$name`` is used as it is. One written for
    ``str.format`` -- ``{name}``, ``"{name}"`` or ``'{name}'`` -- is rewritten
    once, at registration, so the value is bound rather than spliced in; its
    doubled braces become single ones, as ``str.format`` made them, and a
    template with no parameters at all keeps that meaning. Only a value can be
    a parameter, so a placeholder is refused rather than turned into the
    literal text ``$name`` when it is inside a longer string, such as
    ``"Dr. {name}"``, or in backticks, where it would name a label or a
    property. Comments (``//`` to the end of the line, ``/* */``) are copied as
    they are, so an apostrophe in one does not start a string.
    """
    declared = set(names)
    uses = any(m.group(1) in declared for m in _PLACEHOLDER.finditer(_masked(template)))
    if not uses and "$" in template:
        return template  # written for $params: nothing to rewrite
    out = []
    i, n = 0, len(template)
    while i < n:
        c = template[i]
        comment_end = _comment_end(template, i)
        if comment_end:
            out.append(template[i:comment_end])
            i = comment_end
            continue
        if c in "\"'`":
            j = i + 1
            while j < n and template[j] != c:
                j += 2 if template[j] == "\\" and c != "`" else 1
            body = template[i + 1 : j]
            masked = _masked(body)
            whole = _PLACEHOLDER.fullmatch(masked)
            inside = [m.group(1) for m in _PLACEHOLDER.finditer(masked) if m.group(1) in declared]
            if c != "`" and whole and whole.group(1) in declared:
                out.append("$" + whole.group(1))
            elif inside and c == "`":
                raise ValueError(
                    f"custom tool {tool!r}: `{body}` puts parameter {inside[0]!r} where a "
                    f"label or property name goes; only a value can be a parameter"
                )
            elif inside:
                raise ValueError(
                    f"custom tool {tool!r}: {body!r} puts a parameter inside a longer "
                    f"string, which cannot be bound; build the string in Cypher "
                    f"(e.g. 'Dr. ' + $name) instead"
                )
            else:
                out.append(c + body.replace("{{", "{").replace("}}", "}") + c)
            i = j + 1
            continue
        if template.startswith("{{", i) or template.startswith("}}", i):
            out.append(c)
            i += 2
            continue
        m = _PLACEHOLDER.match(template, i)
        if m and m.group(1) in declared:
            out.append("$" + m.group(1))
            i = m.end()
            continue
        out.append(c)
        i += 1
    return "".join(out)

"""SamyamaMCPServer — orchestrates schema discovery and tool registration."""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING

from fastmcp import FastMCP

from samyama_mcp.config import ToolConfig
from samyama_mcp.escape import is_readonly_cypher
from samyama_mcp.generators.base import register_tool, to_dicts
from samyama_mcp.schema import CypherSchemaDiscovery

if TYPE_CHECKING:
    from samyama_mcp.schema import GraphSchema


def _graph_prefixes(graphs: list[str]) -> dict[str, str]:
    """A tool-name prefix for each graph, no two alike (#2292).

    ``sales-eu`` and ``sales.eu`` both reduce to ``sales_eu``; the second one
    in *graphs* gets ``sales_eu_2``. ``list_graphs`` reports the result.
    """
    prefixes: dict[str, str] = {}
    for graph in graphs:
        base = re.sub(r"[^0-9a-z_]+", "_", graph.strip().lower()).strip("_") or "graph"
        prefix, n = base, 2
        while f"{prefix}_" in prefixes.values():
            prefix, n = f"{base}_{n}", n + 1
        prefixes[graph] = f"{prefix}_"
    return prefixes


class _PrefixedMCP:
    """Registers tools on *mcp* as ``<graph>_<name>`` (#2292).

    *taken* holds every name registered so far, shared by all the graphs of
    one server. Different prefixes can still meet -- graph ``a`` counting label
    ``b_x`` and graph ``a_count`` -- and FastMCP would keep only one of them,
    so a taken name gets a number.
    """

    def __init__(self, mcp, prefix: str, taken: set[str]):
        self._mcp = mcp
        self._prefix = prefix
        self._taken = taken

    def tool(self, **kwargs):
        def decorator(fn):
            base = name = f"{self._prefix}{fn.__name__}"
            n = 2
            while name in self._taken:
                name, n = f"{base}_{n}", n + 1
            self._taken.add(name)
            fn.__name__ = name
            self._mcp.tool(**kwargs)(fn)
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

        names = [g.strip() for g in (graphs or self.config.graphs) if g and g.strip()]
        # In order, without repeats; the first is the default.
        self.graphs: list[str] = list(dict.fromkeys(names)) or [graph]
        self.graph: str = self.graphs[0]

        self.schemas: dict[str, GraphSchema] = {}
        for g in self.graphs:
            try:
                self.schemas[g] = CypherSchemaDiscovery(client, g).discover()
            except Exception as exc:
                if len(self.graphs) == 1:
                    raise
                # An embedded client refuses any name but "default", a server
                # any that is not a named subgraph either: say which it was.
                raise ValueError(f"cannot serve graph {g!r}: {exc}") from exc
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
            MemoryToolGenerator,
        )

        cfg = self.config
        generators = []
        if cfg.include_node_tools:
            generators.append(NodeToolGenerator)
        if cfg.include_edge_tools:
            generators.append(EdgeToolGenerator)
        if cfg.include_algorithm_tools:
            generators.append(AlgorithmToolGenerator)
        if cfg.include_vector_tools:
            generators.append(VectorToolGenerator)

        schemas = {g: self._filtered_schema(s) for g, s in self.schemas.items()}
        if len(self.graphs) == 1:
            # One graph: the generic tools are bound to it and names are plain.
            targets = {self.graph: self.mcp}
            generators.insert(0, GenericToolGenerator)
        else:
            prefixes = _graph_prefixes(self.graphs)
            self._register_multigraph_generic_tools(schemas, prefixes)
            taken = set(self.tool_names)
            targets = {g: _PrefixedMCP(self.mcp, prefixes[g], taken) for g in self.graphs}

        for g, target in targets.items():
            for generator in generators:
                self.tool_names.extend(generator(self.client, g, schemas[g]).register(target))
            if cfg.include_memory_tools:
                memory = MemoryToolGenerator(self.client, g, schemas[g],
                                             writes=cfg.include_memory_write_tools,
                                             http_url=cfg.memory_http_url)
                self.tool_names.extend(memory.register(target))
            for ct in cfg.custom_tools:
                self._register_custom_tool(ct, g, target)

    def _register_multigraph_generic_tools(
        self, schemas: dict[str, GraphSchema], prefixes: dict[str, str]
    ) -> None:
        """``cypher_query`` and ``schema_info`` with a ``graph`` argument, and
        ``list_graphs``."""
        client = self.client
        default_graph = self.graph

        def unknown(graph: str) -> str:
            return json.dumps(
                {"error": f"Unknown graph {graph!r}; available graphs: {', '.join(schemas)}"}
            )

        def list_graphs() -> str:
            """List the graphs this server serves, the default one, and the
            prefix of each graph's own tools."""
            return json.dumps(
                {"graphs": list(schemas), "default": default_graph, "tool_prefixes": prefixes}
            )

        def cypher_query(
            cypher: str, graph: str = default_graph, params: dict | None = None
        ) -> str:
            """Execute a read-only Cypher query against one of the served graphs.

            Pass values in ``params`` and refer to them as ``$name``; never
            write them into the query text. Write operations (CREATE, DELETE,
            SET, MERGE, DROP) are rejected, here and by the engine.

            Args:
                cypher: A valid Cypher query string.
                graph: The graph to query; ``list_graphs`` names them.
                params: Values for the query's ``$name`` parameters.

            Returns:
                JSON array of result rows.
            """
            if graph not in schemas:
                return unknown(graph)
            if not is_readonly_cypher(cypher):
                return json.dumps({"error": "Write operations are not allowed."})
            try:
                result = client.query_readonly(cypher, graph, params=params or {})
                return json.dumps(to_dicts(result), default=str)
            except Exception as exc:
                return json.dumps({"error": str(exc)})

        def schema_info(graph: str = "") -> str:
            """Return the schema of one served graph, or of all of them by name
            when ``graph`` is omitted."""
            if not graph:
                return json.dumps({g: s.to_dict() for g, s in schemas.items()}, default=str)
            if graph not in schemas:
                return unknown(graph)
            return json.dumps(schemas[graph].to_dict(), default=str)

        for fn in (list_graphs, cypher_query, schema_info):
            register_tool(self.mcp, fn)
            self.tool_names.append(fn.__name__)

    def _register_custom_tool(self, ct, graph: str, target) -> None:
        client = self.client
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

        register_tool(target, custom_tool)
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

"""Tool configuration via YAML or defaults."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class CustomTool:
    """A user-defined tool backed by a Cypher template."""

    name: str
    description: str
    cypher_template: str
    parameters: list[dict] = field(default_factory=list)


@dataclass
class ToolConfig:
    """Controls which tool generators are active and any exclusions."""

    include_node_tools: bool = True
    include_edge_tools: bool = True
    include_vector_tools: bool = True
    include_algorithm_tools: bool = True
    #: ``memory_compile_context``, which reads agent memory (#2133).
    include_memory_tools: bool = True
    #: ``memory_ingest_trace`` and ``memory_ingest_messages``, which write it.
    #: Off by default: every other generated tool is read-only (#2215).
    include_memory_write_tools: bool = False
    #: The server's HTTP address, needed only for ``memory_ingest_messages``.
    memory_http_url: str | None = None
    exclude_labels: list[str] = field(default_factory=list)
    custom_tools: list[CustomTool] = field(default_factory=list)
    graphs: list[str] = field(default_factory=list)

    @classmethod
    def default(cls) -> ToolConfig:
        return cls()

    @classmethod
    def from_yaml(cls, path: str) -> ToolConfig:
        """Load configuration from a YAML file."""
        import yaml  # deferred import — only needed when config file is used

        with open(path) as fh:
            data = yaml.safe_load(fh) or {}

        custom = [
            CustomTool(
                name=t["name"],
                description=t.get("description", ""),
                cypher_template=t["cypher_template"],
                parameters=t.get("parameters", []),
            )
            for t in data.get("custom_tools", [])
        ]

        graphs = data.get("graphs") or []
        if isinstance(graphs, str):  # "a, b", as --graphs takes it
            graphs = graphs.split(",")

        return cls(
            include_node_tools=data.get("include_node_tools", True),
            include_edge_tools=data.get("include_edge_tools", True),
            include_vector_tools=data.get("include_vector_tools", True),
            include_algorithm_tools=data.get("include_algorithm_tools", True),
            include_memory_tools=data.get("include_memory_tools", True),
            include_memory_write_tools=data.get("include_memory_write_tools", False),
            memory_http_url=data.get("memory_http_url"),
            exclude_labels=data.get("exclude_labels", []),
            custom_tools=custom,
            graphs=[str(g).strip() for g in graphs if str(g).strip()],
        )

    def to_sgqueries_catalog(self, tenant: str | None = None) -> dict:
        """Convert ``custom_tools`` into a ``samyama.queries/1`` ``.sgqueries`` catalog dict (#2523)."""
        from samyama_cli import convert_custom_tools_dict_to_sgqueries

        raw = {
            "custom_tools": [
                {
                    "name": ct.name,
                    "description": ct.description,
                    "cypher_template": ct.cypher_template,
                    "parameters": ct.parameters,
                }
                for ct in self.custom_tools
            ]
        }
        return convert_custom_tools_dict_to_sgqueries(raw, tenant=tenant)

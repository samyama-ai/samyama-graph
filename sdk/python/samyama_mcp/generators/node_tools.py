"""Node tools: search, get-by-index, and count per label."""

from __future__ import annotations

from samyama_mcp.escape import validate_identifier
from samyama_mcp.generators.base import (
    DEFAULT_LIMIT,
    MAX_LIMIT,
    PY_TYPES,
    ToolGenerator,
    as_schema_type,
    bounded,
    register_tool,
    to_dicts,
)


class NodeToolGenerator(ToolGenerator):
    """Generates ``search_{label}``, ``get_{label}_by_{prop}``,
    ``count_{label}`` for every discovered node label."""

    def register(self, mcp) -> list[str]:
        names: list[str] = []
        for nt in self.schema.node_types:
            names.extend(self._register_label(mcp, nt))
        return names

    def _register_label(self, mcp, nt) -> list[str]:
        names: list[str] = []
        label = nt.label
        label_lower = label.lower()
        string_props = [p.name for p in nt.properties if p.type == "String"]
        indexed_props = [p for p in nt.properties if p.indexed]
        return_clause = self._return_clause(nt)

        # --- search_{label} -----------------------------------------------
        if string_props:
            fn = self._make_search(label, label_lower, string_props, return_clause)
            register_tool(mcp, fn)
            names.append(fn.__name__)

        # --- get_{label}_by_{prop} ----------------------------------------
        for prop in indexed_props:
            fn = self._make_get_by(label, label_lower, prop, return_clause)
            register_tool(mcp, fn)
            names.append(fn.__name__)

        # --- count_{label} ------------------------------------------------
        fn = self._make_count(label, label_lower, nt)
        register_tool(mcp, fn)
        names.append(fn.__name__)

        return names

    # ------------------------------------------------------------------
    # Factory methods (create closures with captured variables)
    # ------------------------------------------------------------------

    def _make_search(self, label, label_lower, string_props, return_clause):
        client = self.client
        graph = self.graph

        def search(query: str, limit: int = DEFAULT_LIMIT) -> str:
            where = " OR ".join(f"n.{p} CONTAINS $query" for p in string_props)
            cypher = (
                f"MATCH (n:{label}) WHERE {where} "
                f"RETURN {return_clause} LIMIT {bounded(limit, DEFAULT_LIMIT, MAX_LIMIT)}"
            )
            try:
                result = client.query_readonly(cypher, graph, params={"query": query})
                return self._json(to_dicts(result))
            except Exception as exc:
                return self._json({"error": str(exc)})

        search.__name__ = f"search_{label_lower}"
        search.__doc__ = (
            f"Search {label} nodes by text content across: "
            f"{', '.join(string_props)}.\n\n"
            f"Args:\n"
            f"    query: Text to search for (case-sensitive CONTAINS).\n"
            f"    limit: Maximum results to return (default {DEFAULT_LIMIT}, max {MAX_LIMIT})."
        )
        return search

    def _make_get_by(self, label, label_lower, prop, return_clause):
        client = self.client
        graph = self.graph
        prop_name = prop.name

        def get_by(value: str) -> str:
            cypher = f"MATCH (n:{label} {{{prop_name}: $value}}) RETURN {return_clause}"
            try:
                result = client.query_readonly(cypher, graph, params={"value": value})
                rows = to_dicts(result)
                if not rows:
                    return self._json(
                        {"error": f"{label} with {prop_name}={value!r} not found"}
                    )
                return self._json(rows[0] if len(rows) == 1 else rows)
            except Exception as exc:
                return self._json({"error": str(exc)})

        # Declared as the property's type, so the client sends 42 for an
        # integer key and the engine compares it as one.
        get_by.__annotations__ = {**get_by.__annotations__, "value": PY_TYPES.get(prop.type, str)}
        get_by.__name__ = f"get_{label_lower}_by_{prop_name}"
        get_by.__doc__ = (
            f"Look up a {label} node by its indexed ``{prop_name}`` property.\n\n"
            f"Args:\n"
            f"    value: The exact {prop_name} value to match."
        )
        return get_by

    def _make_count(self, label, label_lower, nt):
        client = self.client
        graph = self.graph
        types = {p.name: p.type for p in nt.properties}

        def count(filter_property: str = "", filter_value: str = "") -> str:
            params = {}
            if filter_property and filter_value:
                try:
                    validate_identifier(filter_property)
                except ValueError:
                    return self._json(
                        {"error": f"Invalid property name: {filter_property!r}"}
                    )
                cypher = (
                    f"MATCH (n:{label}) WHERE n.{filter_property} = $value "
                    f"RETURN count(n) AS count"
                )
                params["value"] = as_schema_type(filter_value, types.get(filter_property))
            else:
                cypher = f"MATCH (n:{label}) RETURN count(n) AS count"

            try:
                result = client.query_readonly(cypher, graph, params=params)
                rows = to_dicts(result)
                return self._json(rows[0] if rows else {"count": 0})
            except Exception as exc:
                return self._json({"error": str(exc)})

        count.__name__ = f"count_{label_lower}"
        count.__doc__ = (
            f"Count {label} nodes, optionally filtered by a property value.\n\n"
            f"Args:\n"
            f"    filter_property: Optional property name to filter on.\n"
            f"    filter_value: Value the property must equal."
        )
        return count

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _return_clause(nt) -> str:
        parts = ["id(n) AS _id"]
        for p in nt.properties:
            parts.append(f"n.{p.name} AS {p.name}")
        return ", ".join(parts)

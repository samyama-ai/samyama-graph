# Read-Only `SQL/PGQ`-Style Subset Specification (`ADR-044`, `LANG-08`)

> **Conformance Notice:** Neither ISO/IEC 9075-16:2023 (`SQL/PGQ`) nor ISO/IEC 39075:2024 (`GQL`) publishes an official conformance test suite. This document defines Samyama's **documented, test-evidenced read-only `SQL/PGQ`-style `GRAPH_TABLE` and virtual-view subset** (`src/sql/`), verified against OpenCypher / GPML via Samyama's automated differential equivalence corpus (`tests/sql_pgq_differential.rs`), against rows from SQLite (`tests/sql_semantics.rs`), and machine-readable compatibility classifier (`src/compat.rs`).

---

## 1. EBNF Grammar Subset

```ebnf
statement       ::= [ "EXPLAIN" ] query [ ";" ]

query           ::= [ with_clause ] set_expr
                    [ "ORDER" "BY" order_item ( "," order_item )* ]
                    [ limit_offset_clause ]

with_clause     ::= "WITH" cte ( "," cte )*
                    (* Note: "WITH RECURSIVE" is deterministically refused;
                       use GRAPH_TABLE variable-length / shortest-path patterns. *)
cte             ::= ident [ "(" ident ( "," ident )* ")" ] "AS" "(" query ")"

set_expr        ::= intersect_expr
                  | set_expr ( "UNION" | "EXCEPT" ) [ "ALL" | "DISTINCT" ] intersect_expr
intersect_expr  ::= select_stmt
                  | intersect_expr "INTERSECT" [ "ALL" | "DISTINCT" ] select_stmt

select_stmt     ::= "SELECT" [ "ALL" | "DISTINCT" ] select_item ( "," select_item )*
                    [ "FROM" table_ref ( "," table_ref )* ]
                    [ "WHERE" expr ]
                    [ "GROUP" "BY" expr ( "," expr )* ]
                    [ "HAVING" expr ]

select_item     ::= "*"
                  | ident "." "*"
                  | expr [ [ "AS" ] ident ]

table_ref       ::= table_factor ( join_clause )*

table_factor    ::= graph_table [ [ "AS" ] table_alias ]
                  | "(" query ")" [ [ "AS" ] table_alias ]
                  | [ schema_name "." ] table_name [ [ "AS" ] table_alias ]

table_alias     ::= ident [ "(" ident ( "," ident )* ")" ]

graph_table     ::= "GRAPH_TABLE" "(" graph_name
                        "MATCH" gpml_pattern
                        [ "WHERE" gpml_predicate ]
                        "COLUMNS" "(" gt_column ( "," gt_column )* ")"
                    ")"
graph_name      ::= "current_graph" | "default" | subgraph_ident
gt_column       ::= gpml_expr [ "AS" ident ]

join_clause     ::= "CROSS" "JOIN" table_factor
                  | [ "INNER" | ( "LEFT" | "RIGHT" | "FULL" ) [ "OUTER" ] ] "JOIN"
                    table_factor ( "ON" expr | "USING" "(" ident ( "," ident )* ")" )

order_item      ::= expr [ "ASC" | "DESC" ] [ "NULLS" ( "FIRST" | "LAST" ) ]

limit_offset_clause
                ::= [ "LIMIT" ( uint | "ALL" ) ]
                    [ "OFFSET" uint [ "ROW" | "ROWS" ] ]
                    [ "FETCH" ( "FIRST" | "NEXT" ) uint [ "ROW" | "ROWS" ] "ONLY" ]
```

### Inner `GRAPH_TABLE` GPML Delegation (`Dialect::Gql`)

The `MATCH <gpml_pattern> [WHERE <gpml_predicate>] COLUMNS (<gpml_expr> AS <alias>, ...)` block inside `GRAPH_TABLE` is parsed by `src/query/parser.rs` and normalized + validated via `src/query::dialect::apply(..., Dialect::Gql)`:

- **Path restrictors:** `WALK` (default when unprefixed under `Dialect::Gql`), `TRAIL`, `ACYCLIC`, `SIMPLE`.
- **Path selectors:** `ALL`, `ANY`, `ALL SHORTEST`, `ANY SHORTEST`.
- **Quantifiers:** bare `*` defaults to `*0..` under `Dialect::Gql`; explicit `*1..3`, `*0..`, etc. retain their stated bounds.
- **Cycle safety (`#1141`, `#1648`):** An unbounded `WALK` without a single-path selector (`ANY` / `ANY SHORTEST`) is deterministically rejected with `Samyama.ClientError.Statement.InvalidPattern`.

---

## 2. Virtual Views & `INFORMATION_SCHEMA`

1. **Virtual Node-Label Views (`FROM <Label>` or `FROM nodes.<Label>`):**
   - `_node_id BIGINT NOT NULL` (internal `NodeId`).
   - One nullable column per property key found on the first 64 nodes of `<Label>`.
2. **Virtual Edge-Type Views (`FROM <EDGE_TYPE>` or `FROM edges.<EDGE_TYPE>`):**
   - `_edge_id BIGINT NOT NULL`, `_src_id BIGINT NOT NULL`, `_dst_id BIGINT NOT NULL`.
   - One nullable column per property key found on the first 64 edges of `<EDGE_TYPE>`.
   - A property that starts later is not in `SELECT *` or `INFORMATION_SCHEMA.COLUMNS`, but can be read by name. A name that no node or edge of the view has is an unknown-column error, also when the view is empty.
3. **Catalog Introspection (`INFORMATION_SCHEMA`):**
   - `INFORMATION_SCHEMA.TABLES`: `(table_catalog, table_schema, table_name, table_type)` reporting `'VIRTUAL NODE VIEW'` and `'VIRTUAL EDGE VIEW'`.
   - `INFORMATION_SCHEMA.COLUMNS`: `(table_catalog, table_schema, table_name, column_name, ordinal_position, data_type, is_nullable)`.

---

## 3. Type-Mapping Matrix (`PropertyValue` <-> SQL <-> Apache Arrow)

| `PropertyValue` / `Value` | SQL `INFORMATION_SCHEMA` Type | Apache Arrow Type (`src/export/mod.rs`) | Notes |
| :--- | :--- | :--- | :--- |
| `Null` | *(nullable)* | `Null` (or unified column type) | Three-valued SQL `NULL` in predicates; grouped together in `GROUP BY` |
| `Boolean` | `BOOLEAN` | `Boolean` | Supports `IS [NOT] TRUE` / `IS [NOT] FALSE` |
| `Integer(i64)` | `BIGINT` | `Int64` (widens to `Float64` with floats) | Exact 64-bit signed arithmetic with overflow detection |
| `Float(f64)` | `DOUBLE PRECISION` | `Float64` | `AVG(...)` over `BIGINT` produces `DOUBLE PRECISION` / `Float64` |
| `String` | `VARCHAR` | `Utf8` | Supports `LIKE`, `ILIKE`, `||`, `SUBSTRING`, `LOWER`, `UPPER`, `TRIM` |
| `Date` / `Time` / `DateTime` / `ZonedDateTime` | `DATE` / `TIME` / `TIMESTAMP` | `Utf8` (lossless ISO-8601) | Preserves per-value IANA zones without lossy UTC coercion |
| `Array` / `Vector` | `ARRAY` | `List<Int64 \| Float64 \| Utf8>` | Supports `ARRAY_AGG`, `CARDINALITY`, `ARRAY_LENGTH` |
| `Map` / `Node` / `Edge` / `Path` | `JSON` | `Utf8` (JSON serialization) | Lossless structural export |

---

## 4. Engine Correctness Invariants

1. **`ADR-017` Non-Unique Property Grouping Guard:**
   - `LogicalPlanNode::AdjacencyCountAggregate` emits one degree row **per node** and is lowered directly **only** when `GROUP BY` keys functionally determine unique node identity (`_node_id` or a `UNIQUE`-constrained property).
   - Grouping on a non-unique property (e.g. `GROUP BY p.country`) is **forbidden** from lowering directly to terminal `AdjacencyCountAggregate` and always executes full relational hash-group aggregation.
2. **Three-Valued `NULL` Logic & Default `ORDER BY` Null Ordering:**
   - Comparisons with `NULL` (`=`, `<>`, `<`, `IN (..., NULL)`) yield `UNKNOWN`; `WHERE`, `JOIN ON`, and `HAVING` retain only `TRUE`.
   - `ORDER BY ... ASC` defaults to `NULLS LAST`; `ORDER BY ... DESC` defaults to `NULLS FIRST` (overridable via explicit `NULLS FIRST` / `NULLS LAST`).
3. **Name Resolution:**
   - A name is looked up in the query's own relations first, then in the enclosing queries. A `SELECT` alias never changes another item of the same `SELECT` list.
   - An unqualified name that two joined relations have is an error, unless `USING` merged it.
   - `ORDER BY` prefers an output column over a base column; `GROUP BY` and `HAVING` prefer a base column over an output column.
   - In a grouped query, a column outside an aggregate must be a `GROUP BY` key, or its relation must be grouped by `_node_id` or `_edge_id`.
   - `ORDER BY` puts values of mixed types in the order boolean, number, text and temporal, the rest.
4. **Budget, Limits & RBAC Governance:**
   - `POST /api/sql` and `GRAPH.SQL` require at minimum the `Read` RBAC role (`--auth-file`).
   - The query stops at `SAMYAMA_QUERY_TIMEOUT` (default 120 s) or the tenant's limit, whichever is shorter.
   - `SAMYAMA_ROW_BUDGET` (`budget.rs`) bounds joins and `GRAPH_TABLE` patterns. It does not bound a scan: every scanned row is held in memory, and `LIMIT` is applied last.
   - A statement may nest 32 levels deep (`SAMYAMA_MAX_NESTING_DEPTH`) and chain 128 operators or set operations. `AND` and `OR` lists have no such limit.

---

## 5. Unsupported-Construct Error Catalog (`src/query/error_code.rs`)

| Construct Class | Error Code | Recovery Guidance |
| :--- | :--- | :--- |
| SQL DDL (`CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `GRANT`, `REVOKE`) | `Samyama.ClientError.Statement.WriteInReadTransaction` | Manage graph indexes/constraints via OpenCypher on `/api/query` or `GRAPH.QUERY` |
| SQL DML & Session Writes (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY`, `SET`, `CALL`, `BEGIN`, `COMMIT`) | `Samyama.ClientError.Statement.WriteInReadTransaction` | Mutate the property graph via OpenCypher (`CREATE`, `MERGE`, `SET`, `DELETE`) or `/api/import/*` |
| `WITH RECURSIVE`, `NATURAL JOIN`, `EXPLAIN ANALYZE`, `SHOW` / `DESCRIBE` | `Samyama.ClientError.Statement.NotSupported` | Use `GRAPH_TABLE (... MATCH TRAIL / ANY SHORTEST ...)`, explicit `JOIN ... ON`, `EXPLAIN SELECT`, or `INFORMATION_SCHEMA` |
| Unbounded `WALK` inside `GRAPH_TABLE` without `ANY` / `ANY SHORTEST` (`#1648`) | `Samyama.ClientError.Statement.InvalidPattern` | Bound the hop quantifier (`*1..5`), switch restrictor to `TRAIL`/`ACYCLIC`/`SIMPLE`, or add `ANY SHORTEST` |
| Statement nested or chained past the limits in section 4 | `Samyama.ClientError.Statement.SyntaxError` | Use `IN (...)`, a CTE, or bound parameters |
| Aggregate in `WHERE` / `JOIN ON`, ungrouped column in a grouped query, or window function without `OVER (...)` | `Samyama.ClientError.Statement.AggregationError` | Move aggregate predicates to `HAVING` and supply `OVER (...)` for window functions |
| Unknown virtual table / graph name, or ambiguous column | `Samyama.ClientError.Statement.SemanticError` | Inspect `INFORMATION_SCHEMA.TABLES` or pass `current_graph` / `default` |
| Unknown column / unbound `$param` | `Samyama.ClientError.Statement.VariableNotBound` | Inspect `INFORMATION_SCHEMA.COLUMNS` or supply the missing parameter |
| `UNION` / `CTE` column-count mismatch or duplicate alias | `Samyama.ClientError.Statement.ClauseConflict` | Align projected column counts and disambiguate table/column aliases |
| Amplifying `CROSS JOIN` / `GRAPH_TABLE` exceeding row budget | `Samyama.ClientError.Statement.RowBudgetExceeded` | Add selective join/pattern predicates or adjust `SAMYAMA_ROW_BUDGET` |

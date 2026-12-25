//! Schema & catalog binder for the read-only `SQL/PGQ` frontend (`ADR-044`, `#2383`).
//!
//! Resolves:
//! 1. Non-recursive Common Table Expressions (`WITH cte AS (...)`).
//! 2. `INFORMATION_SCHEMA.TABLES` and `INFORMATION_SCHEMA.COLUMNS` synthesized dynamically
//!    from the active tenant's [`GraphStore`].
//! 3. Virtual node-label views (`_node_id` + sorted union of `ColumnStore` / merged properties)
//!    and virtual edge-type views (`_edge_id`, `_src_id`, `_dst_id` + sorted edge properties).
//! 4. `GRAPH_TABLE (<graph> ...)` scope (`current_graph`, `default`, or a named subgraph).
//! 5. **`ADR-017` Non-Unique Property Grouping Guard** — classifies `GROUP BY` keys so that
//!    grouping on a non-unique property never lowers directly to a terminal
//!    `LogicalPlanNode::AdjacencyCountAggregate` without post-aggregation.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use crate::graph::subgraph::SubgraphScope;
use crate::graph::{EdgeType, GraphStore, Label, PropertyValue};
use crate::query::error_code;
use crate::sql::ast::*;
use crate::sql::SqlError;

/// Metadata for a column exposed by a virtual table, `INFORMATION_SCHEMA`, CTE, or `GRAPH_TABLE`.
#[derive(Debug, Clone)]
pub struct VirtualColumn {
    pub name: String,
    pub sql_type: &'static str,
    pub nullable: bool,
}

/// Virtual table entry synthesized for `INFORMATION_SCHEMA`.
#[derive(Debug, Clone)]
pub struct SynthesizedTableMeta {
    pub table_name: String,
    pub table_type: &'static str,
    pub columns: Vec<VirtualColumn>,
}

/// Catalog snapshot of virtual node/edge views discovered on a [`GraphStore`].
#[derive(Debug, Clone)]
pub struct VirtualCatalog {
    pub node_views: BTreeMap<String, (Label, Vec<VirtualColumn>)>,
    pub edge_views: BTreeMap<String, (EdgeType, Vec<VirtualColumn>)>,
}

impl VirtualCatalog {
    /// Discover all virtual node-label and edge-type views deterministically from `store`.
    pub fn from_store(store: &GraphStore) -> Self {
        let mut labels: Vec<Label> = store.all_labels().into_iter().cloned().collect();
        labels.sort_unstable_by(|a, b| a.as_str().cmp(b.as_str()));

        let mut node_views = BTreeMap::new();
        for label in labels {
            let mut prop_types: BTreeMap<String, &'static str> = BTreeMap::new();
            // Sample up to 64 ascending node IDs for deterministic property discovery across
            // sparse nodes without materializing millions of rows at bind time.
            for nid in store.node_ids_by_label(&label, Some(64)) {
                for (k, v) in store.node_properties_full(nid) {
                    let inferred = infer_sql_type_name(&v);
                    prop_types
                        .entry(k)
                        .and_modify(|cur| *cur = widen_sql_type_name(cur, inferred))
                        .or_insert(inferred);
                }
            }
            let mut cols = Vec::with_capacity(1 + prop_types.len());
            cols.push(VirtualColumn {
                name: "_node_id".to_string(),
                sql_type: "BIGINT",
                nullable: false,
            });
            for (k, ty) in prop_types {
                cols.push(VirtualColumn {
                    name: k,
                    sql_type: ty,
                    nullable: true,
                });
            }
            node_views.insert(label.as_str().to_string(), (label, cols));
        }

        let mut edge_views = BTreeMap::new();
        for et in store.all_edge_types() {
            let edge_type = et.clone();
            let mut prop_types: BTreeMap<String, &'static str> = BTreeMap::new();
            for edge in store.get_edges_by_type(&edge_type).into_iter().take(64) {
                for (k, v) in store.edge_properties_merged(edge.id) {
                    let inferred = infer_sql_type_name(&v);
                    prop_types
                        .entry(k)
                        .and_modify(|cur| *cur = widen_sql_type_name(cur, inferred))
                        .or_insert(inferred);
                }
            }
            let mut cols = Vec::with_capacity(3 + prop_types.len());
            cols.push(VirtualColumn {
                name: "_edge_id".to_string(),
                sql_type: "BIGINT",
                nullable: false,
            });
            cols.push(VirtualColumn {
                name: "_src_id".to_string(),
                sql_type: "BIGINT",
                nullable: false,
            });
            cols.push(VirtualColumn {
                name: "_dst_id".to_string(),
                sql_type: "BIGINT",
                nullable: false,
            });
            for (k, ty) in prop_types {
                cols.push(VirtualColumn {
                    name: k,
                    sql_type: ty,
                    nullable: true,
                });
            }
            edge_views.insert(edge_type.as_str().to_string(), (edge_type, cols));
        }

        Self {
            node_views,
            edge_views,
        }
    }

    /// Deterministic ordered list of all synthesized virtual views for `INFORMATION_SCHEMA`.
    pub fn all_tables(&self) -> Vec<SynthesizedTableMeta> {
        let mut out = Vec::with_capacity(self.node_views.len() + self.edge_views.len());
        for (name, (_, cols)) in &self.node_views {
            out.push(SynthesizedTableMeta {
                table_name: name.clone(),
                table_type: "VIRTUAL NODE VIEW",
                columns: cols.clone(),
            });
        }
        for (name, (_, cols)) in &self.edge_views {
            out.push(SynthesizedTableMeta {
                table_name: name.clone(),
                table_type: "VIRTUAL EDGE VIEW",
                columns: cols.clone(),
            });
        }
        out.sort_by(|a, b| {
            a.table_name
                .cmp(&b.table_name)
                .then_with(|| a.table_type.cmp(b.table_type))
        });
        out
    }

    fn resolve_node_view(&self, name: &str) -> Option<&(Label, Vec<VirtualColumn>)> {
        if let Some(exact) = self.node_views.get(name) {
            return Some(exact);
        }
        let mut matches = self
            .node_views
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case(name));
        let (_, first) = matches.next()?;
        if matches.next().is_some() {
            None
        } else {
            Some(first)
        }
    }

    fn resolve_edge_view(&self, name: &str) -> Option<&(EdgeType, Vec<VirtualColumn>)> {
        if let Some(exact) = self.edge_views.get(name) {
            return Some(exact);
        }
        let mut matches = self
            .edge_views
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case(name));
        let (_, first) = matches.next()?;
        if matches.next().is_some() {
            None
        } else {
            Some(first)
        }
    }
}

fn infer_sql_type_name(v: &PropertyValue) -> &'static str {
    match v {
        PropertyValue::Null => "VARCHAR",
        PropertyValue::Boolean(_) => "BOOLEAN",
        PropertyValue::Integer(_) => "BIGINT",
        PropertyValue::Float(_) => "DOUBLE PRECISION",
        PropertyValue::String(_) => "VARCHAR",
        PropertyValue::Date(_) => "DATE",
        PropertyValue::LocalTime(_) | PropertyValue::Time { .. } => "TIME",
        PropertyValue::LocalDateTime { .. }
        | PropertyValue::ZonedDateTime { .. }
        | PropertyValue::DateTime(_) => "TIMESTAMP",
        PropertyValue::Duration { .. } => "INTERVAL",
        PropertyValue::Array(_) | PropertyValue::Vector(_) => "ARRAY",
        PropertyValue::Map(_) => "JSON",
    }
}

fn widen_sql_type_name(a: &'static str, b: &'static str) -> &'static str {
    if a == b {
        a
    } else if (a == "BIGINT" && b == "DOUBLE PRECISION")
        || (a == "DOUBLE PRECISION" && b == "BIGINT")
    {
        "DOUBLE PRECISION"
    } else {
        "VARCHAR"
    }
}

/// `ADR-017` safety classification for `GROUP BY` over graph relations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Adr017GroupingGuard {
    /// No `GROUP BY` clause (and no aggregate functions).
    NoGrouping,
    /// Aggregate without `GROUP BY` (single global group).
    GlobalAggregate,
    /// `GROUP BY` keys functionally determine a unique node identity (`_node_id` or a
    /// property backed by a `UNIQUE` constraint on `(Label, property)`). Safe for direct
    /// `LogicalPlanNode::AdjacencyCountAggregate` lowering when pattern shape matches.
    UniqueNodeIdentity {
        qualifier: String,
        label: Label,
        key_column: String,
    },
    /// `GROUP BY` groups on a non-unique property or derived expression (e.g. `GROUP BY p.country`).
    /// Must NEVER lower directly to a terminal `LogicalPlanNode::AdjacencyCountAggregate`;
    /// relational hash-group aggregation is mandatory.
    NonUniquePropertyRequiresHashGroup,
}

/// What a `FROM` / `JOIN` relation resolved to after catalog binding.
#[derive(Debug, Clone)]
pub enum BoundRelation {
    InfoSchemaTables {
        alias: String,
    },
    InfoSchemaColumns {
        alias: String,
    },
    CteRef {
        cte_name: String,
        alias: String,
        columns: Vec<String>,
    },
    NodeView {
        label: Label,
        alias: String,
        columns: Vec<VirtualColumn>,
    },
    EdgeView {
        edge_type: EdgeType,
        alias: String,
        columns: Vec<VirtualColumn>,
    },
    Subquery {
        query: Box<BoundQuery>,
        alias: String,
        columns: Vec<String>,
    },
    GraphTable {
        spec: GraphTableSpec,
        subgraph: Option<Arc<SubgraphScope>>,
        alias: String,
        columns: Vec<String>,
    },
}

impl BoundRelation {
    pub fn alias(&self) -> &str {
        match self {
            BoundRelation::InfoSchemaTables { alias }
            | BoundRelation::InfoSchemaColumns { alias }
            | BoundRelation::CteRef { alias, .. }
            | BoundRelation::NodeView { alias, .. }
            | BoundRelation::EdgeView { alias, .. }
            | BoundRelation::Subquery { alias, .. }
            | BoundRelation::GraphTable { alias, .. } => alias,
        }
    }

    pub fn declared_columns(&self) -> Vec<String> {
        match self {
            BoundRelation::InfoSchemaTables { .. } => vec![
                "table_catalog".to_string(),
                "table_schema".to_string(),
                "table_name".to_string(),
                "table_type".to_string(),
            ],
            BoundRelation::InfoSchemaColumns { .. } => vec![
                "table_catalog".to_string(),
                "table_schema".to_string(),
                "table_name".to_string(),
                "column_name".to_string(),
                "ordinal_position".to_string(),
                "data_type".to_string(),
                "is_nullable".to_string(),
            ],
            BoundRelation::CteRef { columns, .. }
            | BoundRelation::Subquery { columns, .. }
            | BoundRelation::GraphTable { columns, .. } => columns.clone(),
            BoundRelation::NodeView { columns, .. } | BoundRelation::EdgeView { columns, .. } => {
                columns.iter().map(|c| c.name.clone()).collect()
            }
        }
    }

    pub fn has_closed_schema(&self) -> bool {
        !matches!(
            self,
            BoundRelation::NodeView { .. } | BoundRelation::EdgeView { .. }
        )
    }
}

#[derive(Debug, Clone)]
pub struct BoundJoin {
    pub join_type: SqlJoinType,
    pub relation: BoundRelation,
    pub constraint: JoinConstraint,
}

#[derive(Debug, Clone)]
pub struct BoundTableWithJoins {
    pub relation: BoundRelation,
    pub joins: Vec<BoundJoin>,
}

#[derive(Debug, Clone)]
pub struct BoundSelect {
    pub distinct: bool,
    pub projection: Vec<SelectItem>,
    pub output_columns: Vec<String>,
    pub from: Vec<BoundTableWithJoins>,
    pub selection: Option<SqlExpr>,
    pub group_by: Vec<SqlExpr>,
    pub having: Option<SqlExpr>,
    pub has_aggregates: bool,
    pub has_windows: bool,
    pub adr017_guard: Adr017GroupingGuard,
}

#[derive(Debug, Clone)]
pub enum BoundSetExpr {
    Select(Box<BoundSelect>),
    SetOperation {
        op: SetOp,
        all: bool,
        left: Box<BoundSetExpr>,
        right: Box<BoundSetExpr>,
        output_columns: Vec<String>,
    },
}

impl BoundSetExpr {
    pub fn output_columns(&self) -> &[String] {
        match self {
            BoundSetExpr::Select(s) => &s.output_columns,
            BoundSetExpr::SetOperation { output_columns, .. } => output_columns,
        }
    }
}

#[derive(Debug, Clone)]
pub struct BoundCte {
    pub name: String,
    pub columns: Vec<String>,
    pub query: Box<BoundQuery>,
}

#[derive(Debug, Clone)]
pub struct BoundQuery {
    pub ctes: Vec<BoundCte>,
    pub body: BoundSetExpr,
    pub order_by: Vec<OrderByItem>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

#[derive(Debug, Clone)]
pub enum BoundStatement {
    Explain(Box<BoundQuery>),
    Query(BoundQuery),
}

/// Known scalar, aggregate, and window SQL function names.
const KNOWN_FUNCTIONS: &[&str] = &[
    // Aggregates
    "COUNT",
    "SUM",
    "AVG",
    "MIN",
    "MAX",
    "ARRAY_AGG",
    "COLLECT",
    "STRING_AGG",
    // Window ranking
    "ROW_NUMBER",
    "RANK",
    "DENSE_RANK",
    // Null / conditional
    "COALESCE",
    "NULLIF",
    "IFNULL",
    "NVL",
    // String
    "LOWER",
    "UPPER",
    "TRIM",
    "LTRIM",
    "RTRIM",
    "LENGTH",
    "CHAR_LENGTH",
    "CHARACTER_LENGTH",
    "SUBSTRING",
    "SUBSTR",
    "CONCAT",
    "REPLACE",
    "LEFT",
    "RIGHT",
    "STARTS_WITH",
    "ENDS_WITH",
    "CONTAINS",
    "SPLIT_PART",
    // Numeric / math
    "ABS",
    "ROUND",
    "CEIL",
    "CEILING",
    "FLOOR",
    "SQRT",
    "POWER",
    "POW",
    "MOD",
    "SIGN",
    "LN",
    "LOG10",
    "EXP",
    "GREATEST",
    "LEAST",
    // Temporal & collection
    "DATE",
    "TIMESTAMP",
    "YEAR",
    "MONTH",
    "DAY",
    "CARDINALITY",
    "ARRAY_LENGTH",
    "SIZE",
];

pub fn is_aggregate_function_name(upper: &str) -> bool {
    matches!(
        upper,
        "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" | "ARRAY_AGG" | "COLLECT" | "STRING_AGG"
    )
}

pub fn is_window_only_function_name(upper: &str) -> bool {
    matches!(upper, "ROW_NUMBER" | "RANK" | "DENSE_RANK")
}

/// Bind a parsed [`SqlStatement`] against `store` and a [`VirtualCatalog`].
pub fn bind_statement(
    stmt: &SqlStatement,
    store: &GraphStore,
    catalog: &VirtualCatalog,
) -> Result<BoundStatement, SqlError> {
    let empty_ctes = HashMap::new();
    let empty_outer = Vec::new();
    match stmt {
        SqlStatement::Explain(q) => Ok(BoundStatement::Explain(Box::new(bind_query(
            q,
            store,
            catalog,
            &empty_ctes,
            &empty_outer,
        )?))),
        SqlStatement::Query(q) => Ok(BoundStatement::Query(bind_query(
            q,
            store,
            catalog,
            &empty_ctes,
            &empty_outer,
        )?)),
    }
}

/// Bind a subquery during runtime evaluation when outer correlated qualifiers are in scope.
pub fn bind_query_with_outer(
    q: &SqlQuery,
    store: &GraphStore,
    catalog: &VirtualCatalog,
    outer_relations: &[BoundRelation],
) -> Result<BoundQuery, SqlError> {
    let empty_ctes = HashMap::new();
    bind_query(q, store, catalog, &empty_ctes, outer_relations)
}

fn bind_query(
    q: &SqlQuery,
    store: &GraphStore,
    catalog: &VirtualCatalog,
    inherited_ctes: &HashMap<String, Vec<String>>,
    outer_relations: &[BoundRelation],
) -> Result<BoundQuery, SqlError> {
    let mut visible_ctes = inherited_ctes.clone();
    let mut bound_ctes = Vec::with_capacity(q.ctes.len());

    for cte in &q.ctes {
        let key = cte.name.to_ascii_lowercase();
        let bound_sub = bind_query(&cte.query, store, catalog, &visible_ctes, outer_relations)?;
        let out_cols = if cte.columns.is_empty() {
            bound_sub.body.output_columns().to_vec()
        } else {
            if cte.columns.len() != bound_sub.body.output_columns().len() {
                return Err(SqlError::new(
                    error_code::CLAUSE_CONFLICT,
                    format!(
                        "CTE '{}' declares {} column(s) but its query returns {} column(s)",
                        cte.name,
                        cte.columns.len(),
                        bound_sub.body.output_columns().len()
                    ),
                ));
            }
            cte.columns.clone()
        };
        visible_ctes.insert(key, out_cols.clone());
        bound_ctes.push(BoundCte {
            name: cte.name.clone(),
            columns: out_cols,
            query: Box::new(bound_sub),
        });
    }

    let body = bind_set_expr(&q.body, store, catalog, &visible_ctes, outer_relations)?;

    // Validate ORDER BY expressions cleanly
    for item in &q.order_by {
        validate_expr(
            &item.expr,
            store,
            catalog,
            &visible_ctes,
            outer_relations,
            true,
            true,
        )?;
    }

    Ok(BoundQuery {
        ctes: bound_ctes,
        body,
        order_by: q.order_by.clone(),
        limit: q.limit,
        offset: q.offset,
    })
}

fn bind_set_expr(
    body: &SetExpr,
    store: &GraphStore,
    catalog: &VirtualCatalog,
    ctes: &HashMap<String, Vec<String>>,
    outer_relations: &[BoundRelation],
) -> Result<BoundSetExpr, SqlError> {
    match body {
        SetExpr::Select(sel) => Ok(BoundSetExpr::Select(Box::new(bind_select(
            sel,
            store,
            catalog,
            ctes,
            outer_relations,
        )?))),
        SetExpr::SetOperation {
            op,
            all,
            left,
            right,
        } => {
            let b_left = bind_set_expr(left, store, catalog, ctes, outer_relations)?;
            let b_right = bind_set_expr(right, store, catalog, ctes, outer_relations)?;
            if b_left.output_columns().len() != b_right.output_columns().len() {
                return Err(SqlError::new(
                    error_code::CLAUSE_CONFLICT,
                    format!(
                        "set operation {:?} requires equal column counts on both sides (left has {}, right has {})",
                        op,
                        b_left.output_columns().len(),
                        b_right.output_columns().len()
                    ),
                ));
            }
            let output_columns = b_left.output_columns().to_vec();
            Ok(BoundSetExpr::SetOperation {
                op: *op,
                all: *all,
                left: Box::new(b_left),
                right: Box::new(b_right),
                output_columns,
            })
        }
    }
}

fn bind_select(
    sel: &SelectStmt,
    store: &GraphStore,
    catalog: &VirtualCatalog,
    ctes: &HashMap<String, Vec<String>>,
    outer_relations: &[BoundRelation],
) -> Result<BoundSelect, SqlError> {
    let mut local_relations: Vec<BoundRelation> = Vec::new();
    let mut seen_aliases: HashSet<String> = HashSet::new();
    let mut bound_from = Vec::with_capacity(sel.from.len());

    for twj in &sel.from {
        let rel = bind_table_factor(&twj.relation, store, catalog, ctes, outer_relations)?;
        register_relation_alias(&rel, &mut seen_aliases)?;
        local_relations.push(rel.clone());

        let mut joins = Vec::with_capacity(twj.joins.len());
        for j in &twj.joins {
            let jrel = bind_table_factor(&j.relation, store, catalog, ctes, outer_relations)?;
            register_relation_alias(&jrel, &mut seen_aliases)?;
            local_relations.push(jrel.clone());

            let mut scope_rels = outer_relations.to_vec();
            scope_rels.extend(local_relations.iter().cloned());
            if let JoinConstraint::On(pred) = &j.constraint {
                validate_expr(pred, store, catalog, ctes, &scope_rels, false, false)?;
                check_column_references(pred, &local_relations, outer_relations)?;
            }
            joins.push(BoundJoin {
                join_type: j.join_type,
                relation: jrel,
                constraint: j.constraint.clone(),
            });
        }

        bound_from.push(BoundTableWithJoins { relation: rel, joins });
    }

    let mut scope_rels = outer_relations.to_vec();
    scope_rels.extend(local_relations.iter().cloned());

    if let Some(where_expr) = &sel.selection {
        // Aggregates are illegal inside `WHERE` — must use `HAVING`.
        validate_expr(where_expr, store, catalog, ctes, &scope_rels, false, false)?;
        check_column_references(where_expr, &local_relations, outer_relations)?;
    }

    for g in &sel.group_by {
        validate_expr(g, store, catalog, ctes, &scope_rels, false, false)?;
    }

    if let Some(having_expr) = &sel.having {
        validate_expr(having_expr, store, catalog, ctes, &scope_rels, true, false)?;
    }

    let mut output_columns = Vec::new();
    let mut explicit_aliases: HashSet<String> = HashSet::new();
    let mut used_col_names: HashSet<String> = HashSet::new();
    let mut has_aggregates = sel.having.is_some();
    let mut has_windows = false;

    let alloc_unique_col = |base: String, used: &mut HashSet<String>| -> String {
        if used.insert(base.clone()) {
            return base;
        }
        let mut suffix = 1usize;
        loop {
            let candidate = format!("{base}_{suffix}");
            if used.insert(candidate.clone()) {
                return candidate;
            }
            suffix += 1;
        }
    };

    for item in &sel.projection {
        match item {
            SelectItem::Wildcard => {
                if local_relations.is_empty() {
                    return Err(SqlError::new(
                        error_code::SEMANTIC,
                        "`SELECT *` requires a `FROM` clause",
                    ));
                }
                for rel in &local_relations {
                    for c in rel.declared_columns() {
                        output_columns.push(alloc_unique_col(c, &mut used_col_names));
                    }
                }
            }
            SelectItem::QualifiedWildcard(qual) => {
                let Some(rel) = local_relations
                    .iter()
                    .find(|r| r.alias().eq_ignore_ascii_case(qual))
                else {
                    return Err(SqlError::new(
                        error_code::VARIABLE_NOT_BOUND,
                        format!("unknown table or alias '{qual}' in `{qual}.*`"),
                    ));
                };
                for c in rel.declared_columns() {
                    output_columns.push(alloc_unique_col(c, &mut used_col_names));
                }
            }
            SelectItem::Expr {
                expr,
                alias,
                default_name,
            } => {
                validate_expr(expr, store, catalog, ctes, &scope_rels, true, true)?;
                check_column_references(expr, &local_relations, outer_relations)?;
                if expr_contains_aggregate(expr) {
                    has_aggregates = true;
                }
                if expr_contains_window(expr) {
                    has_windows = true;
                }
                let col_name = if let Some(explicit) = alias {
                    if !explicit_aliases.insert(explicit.clone())
                        || !used_col_names.insert(explicit.clone())
                    {
                        return Err(SqlError::new(
                            error_code::CLAUSE_CONFLICT,
                            format!(
                                "duplicate output column alias '{explicit}' in `SELECT` projection"
                            ),
                        ));
                    }
                    explicit.clone()
                } else {
                    alloc_unique_col(default_name.clone(), &mut used_col_names)
                };
                output_columns.push(col_name);
            }
        }
    }

    let adr017_guard = classify_adr017_grouping(
        &sel.group_by,
        has_aggregates,
        &local_relations,
        store,
    );

    Ok(BoundSelect {
        distinct: sel.distinct,
        projection: sel.projection.clone(),
        output_columns,
        from: bound_from,
        selection: sel.selection.clone(),
        group_by: sel.group_by.clone(),
        having: sel.having.clone(),
        has_aggregates,
        has_windows,
        adr017_guard,
    })
}

fn register_relation_alias(
    rel: &BoundRelation,
    seen: &mut HashSet<String>,
) -> Result<(), SqlError> {
    let key = rel.alias().to_ascii_lowercase();
    if !seen.insert(key) {
        return Err(SqlError::new(
            error_code::CLAUSE_CONFLICT,
            format!(
                "duplicate relation alias '{}' in `FROM` clause; give each table an explicit `AS <alias>`",
                rel.alias()
            ),
        ));
    }
    Ok(())
}

fn bind_table_factor(
    tf: &TableFactor,
    store: &GraphStore,
    catalog: &VirtualCatalog,
    ctes: &HashMap<String, Vec<String>>,
    outer_relations: &[BoundRelation],
) -> Result<BoundRelation, SqlError> {
    match tf {
        TableFactor::Subquery { query, alias } => {
            let bound = bind_query(query, store, catalog, ctes, outer_relations)?;
            let cols = if alias.columns.is_empty() {
                bound.body.output_columns().to_vec()
            } else {
                if alias.columns.len() != bound.body.output_columns().len() {
                    return Err(SqlError::new(
                        error_code::CLAUSE_CONFLICT,
                        format!(
                            "derived table '{}' declares {} column(s) but subquery returns {}",
                            alias.name,
                            alias.columns.len(),
                            bound.body.output_columns().len()
                        ),
                    ));
                }
                alias.columns.clone()
            };
            Ok(BoundRelation::Subquery {
                query: Box::new(bound),
                alias: alias.name.clone(),
                columns: cols,
            })
        }
        TableFactor::GraphTable(spec) => {
            let gname = spec.graph_name.as_str();
            let subgraph = if gname.eq_ignore_ascii_case("current_graph") || gname == "default" {
                None
            } else if let Some(sg) = store.subgraph(gname) {
                Some(sg)
            } else {
                return Err(SqlError::new(
                    error_code::SEMANTIC,
                    format!(
                        "unknown graph '{}' in `GRAPH_TABLE`: use `current_graph`, `default`, or a defined subgraph name",
                        spec.graph_name
                    ),
                ));
            };
            let alias = spec
                .alias
                .as_ref()
                .map(|a| a.name.clone())
                .unwrap_or_else(|| "graph_table".to_string());
            let mut cols: Vec<String> = spec.columns.iter().map(|c| c.alias.clone()).collect();
            if let Some(ta) = &spec.alias {
                if !ta.columns.is_empty() {
                    if ta.columns.len() != cols.len() {
                        return Err(SqlError::new(
                            error_code::CLAUSE_CONFLICT,
                            format!(
                                "`GRAPH_TABLE` alias '{}' declares {} column(s) but `COLUMNS (...)` projects {}",
                                ta.name,
                                ta.columns.len(),
                                cols.len()
                            ),
                        ));
                    }
                    cols = ta.columns.clone();
                }
            }
            Ok(BoundRelation::GraphTable {
                spec: spec.clone(),
                subgraph,
                alias,
                columns: cols,
            })
        }
        TableFactor::Relation {
            schema,
            name,
            alias,
        } => {
            let eff_alias = alias
                .as_ref()
                .map(|a| a.name.clone())
                .unwrap_or_else(|| name.clone());

            if let Some(sch) = schema {
                if sch.eq_ignore_ascii_case("information_schema") {
                    if name.eq_ignore_ascii_case("tables") {
                        return Ok(BoundRelation::InfoSchemaTables { alias: eff_alias });
                    }
                    if name.eq_ignore_ascii_case("columns") {
                        return Ok(BoundRelation::InfoSchemaColumns { alias: eff_alias });
                    }
                    return Err(SqlError::new(
                        error_code::SEMANTIC,
                        format!(
                            "unknown `INFORMATION_SCHEMA` view '{name}': supported views are `INFORMATION_SCHEMA.TABLES` and `INFORMATION_SCHEMA.COLUMNS`"
                        ),
                    ));
                }
                if sch.eq_ignore_ascii_case("nodes") || sch.eq_ignore_ascii_case("node_views") {
                    if let Some((label, cols)) = catalog.resolve_node_view(name) {
                        return Ok(BoundRelation::NodeView {
                            label: label.clone(),
                            alias: eff_alias,
                            columns: cols.clone(),
                        });
                    }
                }
                if sch.eq_ignore_ascii_case("edges") || sch.eq_ignore_ascii_case("edge_views") {
                    if let Some((et, cols)) = catalog.resolve_edge_view(name) {
                        return Ok(BoundRelation::EdgeView {
                            edge_type: et.clone(),
                            alias: eff_alias,
                            columns: cols.clone(),
                        });
                    }
                }
                if !sch.eq_ignore_ascii_case("public") && !sch.eq_ignore_ascii_case("default") {
                    return Err(SqlError::new(
                        error_code::SEMANTIC,
                        format!(
                            "unknown schema '{sch}'; use `public`, `INFORMATION_SCHEMA`, `nodes`, or `edges`"
                        ),
                    ));
                }
            }

            // 1. CTE lookup
            if schema.is_none() {
                if let Some(cols) = ctes.get(&name.to_ascii_lowercase()) {
                    let final_cols = match alias {
                        Some(a) if !a.columns.is_empty() => {
                            if a.columns.len() != cols.len() {
                                return Err(SqlError::new(
                                    error_code::CLAUSE_CONFLICT,
                                    format!(
                                        "alias '{}' declares {} column(s) for CTE '{}' which has {}",
                                        a.name,
                                        a.columns.len(),
                                        name,
                                        cols.len()
                                    ),
                                ));
                            }
                            a.columns.clone()
                        }
                        _ => cols.clone(),
                    };
                    return Ok(BoundRelation::CteRef {
                        cte_name: name.to_ascii_lowercase(),
                        alias: eff_alias,
                        columns: final_cols,
                    });
                }
            }

            // 2. Exact node-label match, then exact edge-type match, then case-insensitive fallback
            if let Some((label, cols)) = catalog.node_views.get(name) {
                return Ok(BoundRelation::NodeView {
                    label: label.clone(),
                    alias: eff_alias,
                    columns: cols.clone(),
                });
            }
            if let Some((et, cols)) = catalog.edge_views.get(name) {
                return Ok(BoundRelation::EdgeView {
                    edge_type: et.clone(),
                    alias: eff_alias,
                    columns: cols.clone(),
                });
            }
            if let Some((label, cols)) = catalog.resolve_node_view(name) {
                return Ok(BoundRelation::NodeView {
                    label: label.clone(),
                    alias: eff_alias,
                    columns: cols.clone(),
                });
            }
            if let Some((et, cols)) = catalog.resolve_edge_view(name) {
                return Ok(BoundRelation::EdgeView {
                    edge_type: et.clone(),
                    alias: eff_alias,
                    columns: cols.clone(),
                });
            }

            Err(SqlError::new(
                error_code::SEMANTIC,
                format!(
                    "unknown virtual relation '{name}': no node label, edge type, or CTE with that name exists in the active graph (inspect `INFORMATION_SCHEMA.TABLES`)"
                ),
            ))
        }
    }
}

/// Classify `GROUP BY` keys under the **`ADR-017` Non-Unique Property Grouping Guard**.
fn classify_adr017_grouping(
    group_by: &[SqlExpr],
    has_aggregates: bool,
    local_relations: &[BoundRelation],
    store: &GraphStore,
) -> Adr017GroupingGuard {
    if group_by.is_empty() {
        return if has_aggregates {
            Adr017GroupingGuard::GlobalAggregate
        } else {
            Adr017GroupingGuard::NoGrouping
        };
    }

    // Check whether any `GROUP BY` key functionally determines a unique node identity
    // (`_node_id` or a property with an active `UNIQUE` constraint on `(Label, prop)`).
    for key in group_by {
        match key {
            SqlExpr::CompoundIdentifier(qual, col) => {
                if let Some(BoundRelation::NodeView { label, alias, .. }) = local_relations
                    .iter()
                    .find(|r| r.alias().eq_ignore_ascii_case(qual))
                {
                    if col == "_node_id" || store.property_index.has_unique_constraint(label, col) {
                        return Adr017GroupingGuard::UniqueNodeIdentity {
                            qualifier: alias.clone(),
                            label: label.clone(),
                            key_column: col.clone(),
                        };
                    }
                }
            }
            SqlExpr::Identifier(col) => {
                let node_views: Vec<(&Label, &String)> = local_relations
                    .iter()
                    .filter_map(|r| match r {
                        BoundRelation::NodeView { label, alias, .. } => Some((label, alias)),
                        _ => None,
                    })
                    .collect();
                if node_views.len() == 1 {
                    let (label, alias) = node_views[0];
                    if col == "_node_id" || store.property_index.has_unique_constraint(label, col) {
                        return Adr017GroupingGuard::UniqueNodeIdentity {
                            qualifier: alias.clone(),
                            label: label.clone(),
                            key_column: col.clone(),
                        };
                    }
                }
            }
            _ => {}
        }
    }

    Adr017GroupingGuard::NonUniquePropertyRequiresHashGroup
}

fn validate_expr(
    expr: &SqlExpr,
    store: &GraphStore,
    catalog: &VirtualCatalog,
    ctes: &HashMap<String, Vec<String>>,
    scope_rels: &[BoundRelation],
    allow_aggregates: bool,
    allow_windows: bool,
) -> Result<(), SqlError> {
    match expr {
        SqlExpr::Null
        | SqlExpr::Bool(_)
        | SqlExpr::Int(_)
        | SqlExpr::Float(_)
        | SqlExpr::Str(_)
        | SqlExpr::Identifier(_)
        | SqlExpr::CompoundIdentifier(_, _)
        | SqlExpr::Parameter(_)
        | SqlExpr::Wildcard => Ok(()),
        SqlExpr::UnaryOp { expr, .. } | SqlExpr::IsNull { expr, .. } | SqlExpr::IsBool { expr, .. } => {
            validate_expr(expr, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)
        }
        SqlExpr::Cast { expr, .. } | SqlExpr::Extract { expr, .. } => {
            validate_expr(expr, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)
        }
        SqlExpr::BinaryOp { left, right, .. } => {
            validate_expr(left, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)?;
            validate_expr(right, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)
        }
        SqlExpr::InList { expr, list, .. } => {
            validate_expr(expr, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)?;
            for item in list {
                validate_expr(item, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)?;
            }
            Ok(())
        }
        SqlExpr::InSubquery { expr, subquery, .. } => {
            validate_expr(expr, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)?;
            let bound = bind_query(subquery, store, catalog, ctes, scope_rels)?;
            if bound.body.output_columns().len() != 1 {
                return Err(SqlError::new(
                    error_code::CLAUSE_CONFLICT,
                    format!(
                        "`IN (SELECT ...)` subquery must project exactly 1 column, got {}",
                        bound.body.output_columns().len()
                    ),
                ));
            }
            Ok(())
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => {
            validate_expr(expr, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)?;
            validate_expr(low, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)?;
            validate_expr(high, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)
        }
        SqlExpr::Like { expr, pattern, .. } => {
            validate_expr(expr, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)?;
            validate_expr(pattern, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)
        }
        SqlExpr::Exists { subquery, .. } => {
            let _ = bind_query(subquery, store, catalog, ctes, scope_rels)?;
            Ok(())
        }
        SqlExpr::ScalarSubquery(subquery) => {
            let bound = bind_query(subquery, store, catalog, ctes, scope_rels)?;
            if bound.body.output_columns().len() != 1 {
                return Err(SqlError::new(
                    error_code::CLAUSE_CONFLICT,
                    format!(
                        "scalar subquery must project exactly 1 column, got {}",
                        bound.body.output_columns().len()
                    ),
                ));
            }
            Ok(())
        }
        SqlExpr::Case {
            operand,
            conditions,
            else_result,
        } => {
            if let Some(op) = operand {
                validate_expr(op, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)?;
            }
            for (c, t) in conditions {
                validate_expr(c, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)?;
                validate_expr(t, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)?;
            }
            if let Some(el) = else_result {
                validate_expr(el, store, catalog, ctes, scope_rels, allow_aggregates, allow_windows)?;
            }
            Ok(())
        }
        SqlExpr::Function {
            name,
            args,
            filter,
            over,
            ..
        } => {
            let upper = name.to_ascii_uppercase();
            if !KNOWN_FUNCTIONS.contains(&upper.as_str()) {
                return Err(SqlError::new(
                    error_code::UNKNOWN_FUNCTION,
                    format!("unknown SQL function '{name}'"),
                ));
            }
            let is_agg = is_aggregate_function_name(&upper) && over.is_none();
            let is_win = over.is_some() || is_window_only_function_name(&upper);
            if is_window_only_function_name(&upper) && over.is_none() {
                return Err(SqlError::new(
                    error_code::AGGREGATE_MISUSE,
                    format!("window function '{upper}()' requires an `OVER (...)` clause"),
                ));
            }
            if is_agg && !allow_aggregates {
                return Err(SqlError::new(
                    error_code::AGGREGATE_MISUSE,
                    format!(
                        "aggregate function '{upper}(...)' is not allowed here; filter aggregated groups in `HAVING` instead of `WHERE`/`JOIN ON`"
                    ),
                ));
            }
            if is_win && !allow_windows {
                return Err(SqlError::new(
                    error_code::AGGREGATE_MISUSE,
                    format!(
                        "window function '{upper}(...) OVER (...)' is only permitted in `SELECT` or `ORDER BY`"
                    ),
                ));
            }
            for arg in args {
                // Nested aggregates inside aggregates are forbidden (`SUM(COUNT(*))`).
                validate_expr(
                    arg,
                    store,
                    catalog,
                    ctes,
                    scope_rels,
                    allow_aggregates && !is_agg,
                    false,
                )?;
            }
            if let Some(f) = filter {
                if !is_agg && over.is_none() {
                    return Err(SqlError::new(
                        error_code::AGGREGATE_MISUSE,
                        format!("`FILTER (WHERE ...)` is only valid on aggregate functions, not '{upper}'"),
                    ));
                }
                validate_expr(f, store, catalog, ctes, scope_rels, false, false)?;
            }
            if let Some(w) = over {
                for p in &w.partition_by {
                    validate_expr(p, store, catalog, ctes, scope_rels, false, false)?;
                }
                for o in &w.order_by {
                    validate_expr(&o.expr, store, catalog, ctes, scope_rels, false, false)?;
                }
            }
            Ok(())
        }
    }
}

fn check_column_references(
    expr: &SqlExpr,
    local_relations: &[BoundRelation],
    outer_relations: &[BoundRelation],
) -> Result<(), SqlError> {
    match expr {
        SqlExpr::CompoundIdentifier(qual, col) => {
            let rel = local_relations
                .iter()
                .chain(outer_relations.iter())
                .find(|r| r.alias().eq_ignore_ascii_case(qual));
            let Some(rel) = rel else {
                return Err(SqlError::new(
                    error_code::VARIABLE_NOT_BOUND,
                    format!("unknown table qualifier '{qual}' in `{qual}.{col}`"),
                ));
            };
            if rel.has_closed_schema()
                && !rel
                    .declared_columns()
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(col))
            {
                return Err(SqlError::new(
                    error_code::VARIABLE_NOT_BOUND,
                    format!(
                        "column '{col}' does not exist on '{}' (available columns: {})",
                        rel.alias(),
                        rel.declared_columns().join(", ")
                    ),
                ));
            }
            Ok(())
        }
        SqlExpr::Identifier(col) => {
            if !local_relations.is_empty() && local_relations.iter().all(|r| r.has_closed_schema()) {
                let exists_in_local = local_relations.iter().any(|r| {
                    r.declared_columns()
                        .iter()
                        .any(|c| c.eq_ignore_ascii_case(col))
                });
                let exists_in_outer = outer_relations.iter().any(|r| {
                    !r.has_closed_schema()
                        || r.declared_columns()
                            .iter()
                            .any(|c| c.eq_ignore_ascii_case(col))
                });
                if !exists_in_local && !exists_in_outer {
                    return Err(SqlError::new(
                        error_code::VARIABLE_NOT_BOUND,
                        format!("unknown column '{col}'"),
                    ));
                }
            }
            Ok(())
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::IsNull { expr, .. }
        | SqlExpr::IsBool { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::Extract { expr, .. } => {
            check_column_references(expr, local_relations, outer_relations)
        }
        SqlExpr::BinaryOp { left, right, .. } => {
            check_column_references(left, local_relations, outer_relations)?;
            check_column_references(right, local_relations, outer_relations)
        }
        SqlExpr::InList { expr, list, .. } => {
            check_column_references(expr, local_relations, outer_relations)?;
            for i in list {
                check_column_references(i, local_relations, outer_relations)?;
            }
            Ok(())
        }
        SqlExpr::InSubquery { expr, .. } => {
            check_column_references(expr, local_relations, outer_relations)
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => {
            check_column_references(expr, local_relations, outer_relations)?;
            check_column_references(low, local_relations, outer_relations)?;
            check_column_references(high, local_relations, outer_relations)
        }
        SqlExpr::Like { expr, pattern, .. } => {
            check_column_references(expr, local_relations, outer_relations)?;
            check_column_references(pattern, local_relations, outer_relations)
        }
        SqlExpr::Case {
            operand,
            conditions,
            else_result,
        } => {
            if let Some(op) = operand {
                check_column_references(op, local_relations, outer_relations)?;
            }
            for (c, t) in conditions {
                check_column_references(c, local_relations, outer_relations)?;
                check_column_references(t, local_relations, outer_relations)?;
            }
            if let Some(el) = else_result {
                check_column_references(el, local_relations, outer_relations)?;
            }
            Ok(())
        }
        SqlExpr::Function {
            args, filter, over, ..
        } => {
            for a in args {
                if !matches!(a, SqlExpr::Wildcard) {
                    check_column_references(a, local_relations, outer_relations)?;
                }
            }
            if let Some(f) = filter {
                check_column_references(f, local_relations, outer_relations)?;
            }
            if let Some(w) = over {
                for p in &w.partition_by {
                    check_column_references(p, local_relations, outer_relations)?;
                }
                for o in &w.order_by {
                    check_column_references(&o.expr, local_relations, outer_relations)?;
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub fn expr_contains_aggregate(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Function { name, over, args, filter, .. } => {
            if over.is_none() && is_aggregate_function_name(&name.to_ascii_uppercase()) {
                return true;
            }
            args.iter().any(expr_contains_aggregate)
                || filter.as_deref().is_some_and(expr_contains_aggregate)
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::IsNull { expr, .. }
        | SqlExpr::IsBool { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::Extract { expr, .. } => expr_contains_aggregate(expr),
        SqlExpr::BinaryOp { left, right, .. } => {
            expr_contains_aggregate(left) || expr_contains_aggregate(right)
        }
        SqlExpr::InList { expr, list, .. } => {
            expr_contains_aggregate(expr) || list.iter().any(expr_contains_aggregate)
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => {
            expr_contains_aggregate(expr)
                || expr_contains_aggregate(low)
                || expr_contains_aggregate(high)
        }
        SqlExpr::Like { expr, pattern, .. } => {
            expr_contains_aggregate(expr) || expr_contains_aggregate(pattern)
        }
        SqlExpr::Case {
            operand,
            conditions,
            else_result,
        } => {
            operand.as_deref().is_some_and(expr_contains_aggregate)
                || conditions
                    .iter()
                    .any(|(c, t)| expr_contains_aggregate(c) || expr_contains_aggregate(t))
                || else_result.as_deref().is_some_and(expr_contains_aggregate)
        }
        _ => false,
    }
}

pub fn expr_contains_window(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Function { over, args, .. } => {
            over.is_some() || args.iter().any(expr_contains_window)
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::IsNull { expr, .. }
        | SqlExpr::IsBool { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::Extract { expr, .. } => expr_contains_window(expr),
        SqlExpr::BinaryOp { left, right, .. } => {
            expr_contains_window(left) || expr_contains_window(right)
        }
        SqlExpr::Case {
            operand,
            conditions,
            else_result,
        } => {
            operand.as_deref().is_some_and(expr_contains_window)
                || conditions
                    .iter()
                    .any(|(c, t)| expr_contains_window(c) || expr_contains_window(t))
                || else_result.as_deref().is_some_and(expr_contains_window)
        }
        _ => false,
    }
}

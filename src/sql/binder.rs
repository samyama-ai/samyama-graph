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

use std::cell::RefCell;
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
            for id in store.sample_edge_ids_by_type(&edge_type, 64) {
                for (k, v) in store.edge_properties_merged(id) {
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

    /// The declared spelling of column `col`, or `None`.
    fn declared_column(&self, col: &str) -> Option<String> {
        let cols = self.declared_columns();
        cols.iter()
            .find(|c| *c == col)
            .or_else(|| cols.iter().find(|c| c.eq_ignore_ascii_case(col)))
            .cloned()
    }

    /// Whether any node or edge of this view has property `col`.
    ///
    /// A view declares the properties of its first 64 members, so one that starts
    /// later is not declared. Refusing it would hide data; accepting any name would
    /// turn a typo into a column of `NULL`s. Reads the whole view only when the
    /// property is on none of it.
    fn has_undeclared_property(&self, col: &str, store: &GraphStore) -> bool {
        match self {
            BoundRelation::NodeView { label, .. } => store
                .node_ids_by_label(label, None)
                .into_iter()
                .any(|id| store.node_property(id, col).is_some_and(|v| !v.is_null())),
            BoundRelation::EdgeView { edge_type, .. } => store
                .sample_edge_ids_by_type(edge_type, usize::MAX)
                .into_iter()
                .any(|id| store.edge_property(id, col).is_some_and(|v| !v.is_null())),
            _ => false,
        }
    }

    /// The spelling of column `col` on this relation, or `None` if it has none.
    fn find_column(&self, col: &str, store: &GraphStore) -> Option<String> {
        self.declared_column(col)
            .or_else(|| self.has_undeclared_property(col, store).then(|| col.to_string()))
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
    /// One expression per output column, then any `ORDER BY` expression that is not
    /// itself an output column. Names are resolved, wildcards expanded.
    pub projection: Vec<SqlExpr>,
    pub output_columns: Vec<String>,
    /// The window functions that [`SqlExpr::WindowRef`] in `projection` index.
    pub windows: Vec<SqlExpr>,
    pub from: Vec<BoundTableWithJoins>,
    pub selection: Option<SqlExpr>,
    pub group_by: Vec<SqlExpr>,
    pub having: Option<SqlExpr>,
    pub has_aggregates: bool,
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
    /// Each expression is the 1-based position of a column of `body`.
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

/// What a query can see while it is bound.
#[derive(Clone, Copy)]
struct Scope<'a> {
    store: &'a GraphStore,
    catalog: &'a VirtualCatalog,
    ctes: &'a HashMap<String, Vec<String>>,
    /// Relations of the enclosing queries, the nearest last.
    outer: &'a [BoundRelation],
    /// Collects each `(alias, column)` read from `outer`.
    outer_refs: &'a RefCell<Vec<(String, String)>>,
}

/// The relations of one `SELECT` (or of one `JOIN ... ON`) inside a [`Scope`].
struct Frame<'a> {
    scope: Scope<'a>,
    locals: &'a [BoundRelation],
    /// `USING` columns: lower-case name and the merged expression it stands for.
    using: &'a [(String, SqlExpr)],
}

/// Bind a parsed [`SqlStatement`] against `store` and a [`VirtualCatalog`].
pub fn bind_statement(
    stmt: &SqlStatement,
    store: &GraphStore,
    catalog: &VirtualCatalog,
) -> Result<BoundStatement, SqlError> {
    let scope = Scope {
        store,
        catalog,
        ctes: &HashMap::new(),
        outer: &[],
        outer_refs: &RefCell::default(),
    };
    match stmt {
        SqlStatement::Explain(q) => Ok(BoundStatement::Explain(Box::new(bind_query(q, scope)?))),
        SqlStatement::Query(q) => Ok(BoundStatement::Query(bind_query(q, scope)?)),
    }
}

fn bind_query(q: &SqlQuery, scope: Scope<'_>) -> Result<BoundQuery, SqlError> {
    let mut visible_ctes = scope.ctes.clone();
    let mut bound_ctes = Vec::with_capacity(q.ctes.len());

    for cte in &q.ctes {
        let key = cte.name.to_ascii_lowercase();
        let bound_sub = bind_query(&cte.query, Scope { ctes: &visible_ctes, ..scope })?;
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

    let scope = Scope { ctes: &visible_ctes, ..scope };
    let (body, order_by) = match &q.body {
        SetExpr::Select(sel) => {
            let (bound, order_by) = bind_select(sel, &q.order_by, scope)?;
            (BoundSetExpr::Select(Box::new(bound)), order_by)
        }
        SetExpr::SetOperation { .. } => {
            let body = bind_set_expr(&q.body, scope)?;
            let cols = body.output_columns();
            let order_by = q
                .order_by
                .iter()
                .map(|item| match output_position(&item.expr, cols)? {
                    Some(pos) => Ok(at_position(item, pos)),
                    None => Err(SqlError::new(
                        error_code::VARIABLE_NOT_BOUND,
                        format!(
                            "`ORDER BY` after a set operation must name an output column ({}) or its position",
                            cols.join(", ")
                        ),
                    )),
                })
                .collect::<Result<_, _>>()?;
            (body, order_by)
        }
    };

    Ok(BoundQuery {
        ctes: bound_ctes,
        body,
        order_by,
        limit: q.limit,
        offset: q.offset,
    })
}

/// The 1-based output column an `ORDER BY` expression names or numbers.
fn output_position(expr: &SqlExpr, cols: &[String]) -> Result<Option<usize>, SqlError> {
    Ok(match expr {
        SqlExpr::Int(n) => Some(checked_position(*n, cols.len(), "ORDER BY")?),
        SqlExpr::Identifier(name) => cols
            .iter()
            .position(|c| c == name)
            .or_else(|| cols.iter().position(|c| c.eq_ignore_ascii_case(name)))
            .map(|i| i + 1),
        _ => None,
    })
}

fn checked_position(n: i64, len: usize, clause: &str) -> Result<usize, SqlError> {
    usize::try_from(n)
        .ok()
        .filter(|p| (1..=len).contains(p))
        .ok_or_else(|| {
            SqlError::new(
                error_code::BAD_ARGUMENT,
                format!("`{clause}` position {n} is not between 1 and {len}"),
            )
        })
}

fn at_position(item: &OrderByItem, pos: usize) -> OrderByItem {
    OrderByItem {
        expr: SqlExpr::Int(pos as i64),
        ..item.clone()
    }
}

fn bind_set_expr(body: &SetExpr, scope: Scope<'_>) -> Result<BoundSetExpr, SqlError> {
    match body {
        SetExpr::Select(sel) => Ok(BoundSetExpr::Select(Box::new(
            bind_select(sel, &[], scope)?.0,
        ))),
        SetExpr::SetOperation {
            op,
            all,
            left,
            right,
        } => {
            let b_left = bind_set_expr(left, scope)?;
            let b_right = bind_set_expr(right, scope)?;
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

/// `outer` without the relations whose alias a local relation reuses.
fn visible_outer(outer: &[BoundRelation], locals: &[BoundRelation]) -> Vec<BoundRelation> {
    outer
        .iter()
        .filter(|o| !locals.iter().any(|l| l.alias().eq_ignore_ascii_case(o.alias())))
        .cloned()
        .collect()
}

fn unknown_column(col: &str) -> SqlError {
    SqlError::new(
        error_code::VARIABLE_NOT_BOUND,
        format!("unknown column '{col}' (inspect `INFORMATION_SCHEMA.COLUMNS`)"),
    )
}

fn column_of(rel: &BoundRelation, col: &str, store: &GraphStore) -> Result<SqlExpr, SqlError> {
    let Some(name) = rel.find_column(col, store) else {
        return Err(SqlError::new(
            error_code::VARIABLE_NOT_BOUND,
            format!(
                "column '{col}' does not exist on '{}' (available columns: {})",
                rel.alias(),
                rel.declared_columns().join(", ")
            ),
        ));
    };
    Ok(SqlExpr::CompoundIdentifier(rel.alias().to_string(), name))
}

/// Resolve an unqualified name among one `SELECT`'s own relations.
fn resolve_local(
    col: &str,
    locals: &[BoundRelation],
    using: &[(String, SqlExpr)],
    store: &GraphStore,
) -> Result<Option<SqlExpr>, SqlError> {
    if let Some((_, merged)) = using.iter().find(|(name, _)| name.eq_ignore_ascii_case(col)) {
        return Ok(Some(merged.clone()));
    }
    let hits = |found: &dyn Fn(&BoundRelation) -> Option<String>| -> Vec<SqlExpr> {
        locals
            .iter()
            .filter_map(|r| Some(SqlExpr::CompoundIdentifier(r.alias().to_string(), found(r)?)))
            .collect()
    };
    let mut candidates = hits(&|r| r.declared_column(col));
    if candidates.is_empty() {
        candidates = hits(&|r| r.has_undeclared_property(col, store).then(|| col.to_string()));
    }
    if candidates.len() > 1 {
        return Err(SqlError::new(
            error_code::SEMANTIC,
            format!("column '{col}' is ambiguous: qualify it with a table alias"),
        ));
    }
    Ok(candidates.pop())
}

impl Frame<'_> {
    /// Resolve every name in `expr` to `alias.column` and bind its subqueries.
    ///
    /// An own column wins over a `SELECT` alias from `aliases`, and both over a
    /// column of an enclosing query.
    fn resolve(&self, expr: SqlExpr, aliases: &[(String, SqlExpr)]) -> Result<SqlExpr, SqlError> {
        let store = self.scope.store;
        match expr {
            SqlExpr::Identifier(col) => {
                if let Some(local) = resolve_local(&col, self.locals, self.using, store)? {
                    return Ok(local);
                }
                if let Some((_, e)) = aliases.iter().find(|(a, _)| a.eq_ignore_ascii_case(&col)) {
                    return Ok(e.clone());
                }
                for rel in self.scope.outer.iter().rev() {
                    if let Some(name) = rel.find_column(&col, store) {
                        return Ok(self.outer_column(rel, name));
                    }
                }
                Err(unknown_column(&col))
            }
            SqlExpr::CompoundIdentifier(qual, col) => {
                let named = |r: &&BoundRelation| r.alias().eq_ignore_ascii_case(&qual);
                if let Some(rel) = self.locals.iter().find(named) {
                    return column_of(rel, &col, store);
                }
                let Some(rel) = self.scope.outer.iter().rev().find(named) else {
                    return Err(SqlError::new(
                        error_code::VARIABLE_NOT_BOUND,
                        format!("unknown table qualifier '{qual}' in `{qual}.{col}`"),
                    ));
                };
                match column_of(rel, &col, store)? {
                    SqlExpr::CompoundIdentifier(_, name) => Ok(self.outer_column(rel, name)),
                    other => Ok(other),
                }
            }
            SqlExpr::Exists { subquery, negated } => {
                self.subquery(SubqueryKind::Exists, &subquery, negated)
            }
            SqlExpr::ScalarSubquery(subquery) => {
                self.subquery(SubqueryKind::Scalar, &subquery, false)
            }
            SqlExpr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                let target = Box::new(self.resolve(*expr, aliases)?);
                self.subquery(SubqueryKind::In(target), &subquery, negated)
            }
            other => other.map_children(&mut |e| self.resolve(e, aliases)),
        }
    }

    fn outer_column(&self, rel: &BoundRelation, name: String) -> SqlExpr {
        let alias = rel.alias().to_string();
        self.scope.outer_refs.borrow_mut().push((alias.clone(), name.clone()));
        SqlExpr::CompoundIdentifier(alias, name)
    }

    fn subquery(
        &self,
        kind: SubqueryKind,
        query: &SqlQuery,
        negated: bool,
    ) -> Result<SqlExpr, SqlError> {
        let mut outer = self.scope.outer.to_vec();
        outer.extend_from_slice(self.locals);
        let seen = RefCell::default();
        let bound = bind_query(
            query,
            Scope {
                outer: &outer,
                outer_refs: &seen,
                ..self.scope
            },
        )?;
        let width = bound.body.output_columns().len();
        if width != 1 && !matches!(kind, SubqueryKind::Exists) {
            let what = match kind {
                SubqueryKind::Scalar => "scalar subquery",
                _ => "`IN (SELECT ...)` subquery",
            };
            return Err(SqlError::new(
                error_code::CLAUSE_CONFLICT,
                format!("{what} must project exactly 1 column, got {width}"),
            ));
        }
        // What the subquery reads from here stays with it; what it reads from
        // further out this query reads too.
        let (refs, further): (Vec<_>, Vec<_>) = seen
            .into_inner()
            .into_iter()
            .partition(|(q, _)| self.locals.iter().any(|r| r.alias() == q));
        self.scope.outer_refs.borrow_mut().extend(further);
        Ok(SqlExpr::BoundSubquery {
            kind,
            query: Box::new(bound),
            negated,
            refs,
        })
    }

    /// Every column of `SELECT *`, a `USING` column once.
    fn wildcard(&self) -> Vec<(String, SqlExpr)> {
        let mut out: Vec<(String, SqlExpr)> = Vec::new();
        let mut merged_done: HashSet<&str> = HashSet::new();
        for rel in self.locals {
            for c in rel.declared_columns() {
                match self.using.iter().find(|(name, _)| name.eq_ignore_ascii_case(&c)) {
                    Some((name, merged)) => {
                        if merged_done.insert(name) {
                            out.push((c, merged.clone()));
                        }
                    }
                    None => {
                        let e = SqlExpr::CompoundIdentifier(rel.alias().to_string(), c.clone());
                        out.push((c, e));
                    }
                }
            }
        }
        out
    }
}

/// Turn `USING (cols)` into the equivalent `ON`, and record the merged columns.
fn bind_using(
    cols: &[String],
    join_type: SqlJoinType,
    left: &[BoundRelation],
    right: &BoundRelation,
    using: &mut Vec<(String, SqlExpr)>,
    store: &GraphStore,
) -> Result<SqlExpr, SqlError> {
    let mut on: Option<SqlExpr> = None;
    for col in cols {
        let l = resolve_local(col, left, using, store)?.ok_or_else(|| unknown_column(col))?;
        let r = column_of(right, col, store)?;
        // Only a right or full join has rows where the left side is missing.
        let merged = match join_type {
            SqlJoinType::RightOuter | SqlJoinType::FullOuter => SqlExpr::Function {
                name: "COALESCE".to_string(),
                args: vec![l.clone(), r.clone()],
                distinct: false,
                filter: None,
                over: None,
            },
            _ => l.clone(),
        };
        using.retain(|(name, _)| !name.eq_ignore_ascii_case(col));
        using.push((col.clone(), merged));
        let eq = SqlExpr::BinaryOp {
            left: Box::new(l),
            op: SqlBinaryOp::Eq,
            right: Box::new(r),
        };
        on = Some(match on {
            None => eq,
            Some(prev) => SqlExpr::BinaryOp {
                left: Box::new(prev),
                op: SqlBinaryOp::And,
                right: Box::new(eq),
            },
        });
    }
    Ok(on.unwrap_or(SqlExpr::Bool(true)))
}

/// Refuse a column that is neither grouped nor inside an aggregate: a group has
/// many values of it, so any one shown would be arbitrary.
fn check_grouped(
    expr: &SqlExpr,
    keys: &[String],
    group_by: &[SqlExpr],
    locals: &[BoundRelation],
) -> Result<(), SqlError> {
    if keys.contains(&format!("{expr:?}")) {
        return Ok(());
    }
    let column = |qual: &str, col: &str| -> Result<(), SqlError> {
        // Grouping by the row's identity leaves one row per group.
        let fixed = group_by.iter().any(|g| {
            matches!(g, SqlExpr::CompoundIdentifier(q, c)
                if q == qual && (c == col || c == "_node_id" || c == "_edge_id"))
        });
        if fixed || !locals.iter().any(|r| r.alias() == qual) {
            return Ok(());
        }
        Err(SqlError::new(
            error_code::AGGREGATE_MISUSE,
            format!("column `{qual}.{col}` must appear in `GROUP BY` or inside an aggregate function"),
        ))
    };
    match expr {
        SqlExpr::CompoundIdentifier(q, c) => column(q, c)?,
        SqlExpr::BoundSubquery { refs, .. } => {
            for (q, c) in refs {
                column(q, c)?;
            }
        }
        SqlExpr::Function { name, over: None, .. }
            if is_aggregate_function_name(&name.to_ascii_uppercase()) =>
        {
            return Ok(());
        }
        _ => {}
    }
    expr.children()
        .into_iter()
        .try_for_each(|c| check_grouped(c, keys, group_by, locals))
}

/// Move each window function of `expr` into `windows`, leaving a reference, so it
/// can stand anywhere inside a larger expression.
fn extract_windows(expr: SqlExpr, windows: &mut Vec<SqlExpr>) -> Result<SqlExpr, SqlError> {
    if matches!(expr, SqlExpr::Function { over: Some(_), .. }) {
        windows.push(expr);
        return Ok(SqlExpr::WindowRef(windows.len() - 1));
    }
    expr.map_children(&mut |e| extract_windows(e, windows))
}

fn bind_select(
    sel: &SelectStmt,
    order_by: &[OrderByItem],
    scope: Scope<'_>,
) -> Result<(BoundSelect, Vec<OrderByItem>), SqlError> {
    let mut locals: Vec<BoundRelation> = Vec::new();
    let mut using: Vec<(String, SqlExpr)> = Vec::new();
    let mut seen_aliases: HashSet<String> = HashSet::new();
    let mut bound_from = Vec::with_capacity(sel.from.len());

    for twj in &sel.from {
        // `ON` sees only the relations of its own join chain, not of an earlier
        // comma-separated item.
        let first = locals.len();
        let rel = bind_table_factor(&twj.relation, scope)?;
        register_relation_alias(&rel, &mut seen_aliases)?;
        locals.push(rel.clone());

        let mut joins = Vec::with_capacity(twj.joins.len());
        for j in &twj.joins {
            let jrel = bind_table_factor(&j.relation, scope)?;
            register_relation_alias(&jrel, &mut seen_aliases)?;
            let constraint = match &j.constraint {
                JoinConstraint::None => {
                    locals.push(jrel.clone());
                    JoinConstraint::None
                }
                JoinConstraint::Using(cols) => {
                    let on = bind_using(
                        cols,
                        j.join_type,
                        &locals[first..],
                        &jrel,
                        &mut using,
                        scope.store,
                    )?;
                    locals.push(jrel.clone());
                    JoinConstraint::On(on)
                }
                JoinConstraint::On(pred) => {
                    locals.push(jrel.clone());
                    let outer = visible_outer(scope.outer, &locals);
                    let frame = Frame {
                        scope: Scope { outer: &outer, ..scope },
                        locals: &locals[first..],
                        using: &using,
                    };
                    let pred = frame.resolve(pred.clone(), &[])?;
                    validate_expr(&pred, false, false)?;
                    JoinConstraint::On(pred)
                }
            };
            joins.push(BoundJoin {
                join_type: j.join_type,
                relation: jrel,
                constraint,
            });
        }

        bound_from.push(BoundTableWithJoins { relation: rel, joins });
    }

    let outer = visible_outer(scope.outer, &locals);
    let frame = Frame {
        scope: Scope { outer: &outer, ..scope },
        locals: &locals,
        using: &using,
    };

    let selection = match &sel.selection {
        Some(e) => {
            let e = frame.resolve(e.clone(), &[])?;
            // Aggregates are illegal inside `WHERE` — must use `HAVING`.
            validate_expr(&e, false, false)?;
            Some(e)
        }
        None => None,
    };

    let mut projection = Vec::new();
    let mut output_columns = Vec::new();
    let mut explicit_aliases: HashSet<String> = HashSet::new();
    let mut used_col_names: HashSet<String> = HashSet::new();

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
                if locals.is_empty() {
                    return Err(SqlError::new(
                        error_code::SEMANTIC,
                        "`SELECT *` requires a `FROM` clause",
                    ));
                }
                for (name, expr) in frame.wildcard() {
                    output_columns.push(alloc_unique_col(name, &mut used_col_names));
                    projection.push(expr);
                }
            }
            SelectItem::QualifiedWildcard(qual) => {
                let Some(rel) = locals.iter().find(|r| r.alias().eq_ignore_ascii_case(qual)) else {
                    return Err(SqlError::new(
                        error_code::VARIABLE_NOT_BOUND,
                        format!("unknown table or alias '{qual}' in `{qual}.*`"),
                    ));
                };
                for c in rel.declared_columns() {
                    projection.push(SqlExpr::CompoundIdentifier(rel.alias().to_string(), c.clone()));
                    output_columns.push(alloc_unique_col(c, &mut used_col_names));
                }
            }
            SelectItem::Expr {
                expr,
                alias,
                default_name,
            } => {
                let expr = frame.resolve(expr.clone(), &[])?;
                validate_expr(&expr, true, true)?;
                projection.push(expr);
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
    let aliases: Vec<(String, SqlExpr)> = output_columns
        .iter()
        .cloned()
        .zip(projection.iter().cloned())
        .collect();

    let mut group_by = Vec::with_capacity(sel.group_by.len());
    for g in &sel.group_by {
        let g = match g {
            SqlExpr::Int(n) => {
                projection[checked_position(*n, output_columns.len(), "GROUP BY")? - 1].clone()
            }
            other => frame.resolve(other.clone(), &aliases)?,
        };
        validate_expr(&g, false, false)?;
        group_by.push(g);
    }

    let having = match &sel.having {
        Some(h) => {
            let h = frame.resolve(h.clone(), &aliases)?;
            validate_expr(&h, true, false)?;
            Some(h)
        }
        None => None,
    };

    let mut positions = Vec::with_capacity(order_by.len());
    for item in order_by {
        let pos = match output_position(&item.expr, &output_columns)? {
            Some(pos) => pos,
            None => {
                let e = frame.resolve(item.expr.clone(), &aliases)?;
                validate_expr(&e, true, true)?;
                let text = format!("{e:?}");
                match projection.iter().position(|p| format!("{p:?}") == text) {
                    Some(i) => i + 1,
                    None if sel.distinct => {
                        return Err(SqlError::new(
                            error_code::CLAUSE_CONFLICT,
                            "with `SELECT DISTINCT`, each `ORDER BY` expression must be in the select list",
                        ));
                    }
                    None => {
                        projection.push(e);
                        projection.len()
                    }
                }
            }
        };
        positions.push(at_position(item, pos));
    }

    let has_aggregates = having.is_some() || projection.iter().any(expr_contains_aggregate);
    if has_aggregates || !group_by.is_empty() {
        let keys: Vec<String> = group_by.iter().map(|g| format!("{g:?}")).collect();
        for e in projection.iter().chain(&having) {
            check_grouped(e, &keys, &group_by, &locals)?;
        }
    }

    let mut windows = Vec::new();
    let projection = projection
        .into_iter()
        .map(|e| extract_windows(e, &mut windows))
        .collect::<Result<Vec<_>, _>>()?;

    let adr017_guard = classify_adr017_grouping(&group_by, has_aggregates, &locals, scope.store);

    let bound = BoundSelect {
        distinct: sel.distinct,
        projection,
        output_columns,
        windows,
        from: bound_from,
        selection,
        group_by,
        having,
        has_aggregates,
        adr017_guard,
    };
    Ok((bound, positions))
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
    scope: Scope<'_>,
) -> Result<BoundRelation, SqlError> {
    let Scope { store, catalog, ctes, .. } = scope;
    match tf {
        TableFactor::Subquery { query, alias } => {
            let bound = bind_query(query, scope)?;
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
        let SqlExpr::CompoundIdentifier(qual, col) = key else {
            continue;
        };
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

    Adr017GroupingGuard::NonUniquePropertyRequiresHashGroup
}

/// Refuse unknown functions, and aggregates and windows where they may not stand.
fn validate_expr(
    expr: &SqlExpr,
    allow_aggregates: bool,
    allow_windows: bool,
) -> Result<(), SqlError> {
    let SqlExpr::Function {
        name,
        args,
        filter,
        over,
        ..
    } = expr
    else {
        return expr
            .children()
            .into_iter()
            .try_for_each(|c| validate_expr(c, allow_aggregates, allow_windows));
    };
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
        // Nested aggregates inside aggregates are forbidden (`SUM(COUNT(*))`), and
        // neither may stand inside a window function's arguments.
        let plain = !is_agg && !is_win;
        validate_expr(arg, allow_aggregates && plain, allow_windows && plain)?;
    }
    if let Some(f) = filter {
        if !is_agg && over.is_none() {
            return Err(SqlError::new(
                error_code::AGGREGATE_MISUSE,
                format!("`FILTER (WHERE ...)` is only valid on aggregate functions, not '{upper}'"),
            ));
        }
        validate_expr(f, false, false)?;
    }
    if let Some(w) = over {
        for e in w.partition_by.iter().chain(w.order_by.iter().map(|o| &o.expr)) {
            validate_expr(e, false, false)?;
        }
    }
    Ok(())
}

/// Whether `expr` calls an aggregate that is not a window function.
pub fn expr_contains_aggregate(expr: &SqlExpr) -> bool {
    matches!(expr, SqlExpr::Function { name, over: None, .. }
        if is_aggregate_function_name(&name.to_ascii_uppercase()))
        || expr.children().into_iter().any(expr_contains_aggregate)
}

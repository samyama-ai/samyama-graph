//! Abstract Syntax Tree for the read-only `SQL/PGQ`-style frontend (`ADR-044`, `#2383`).
//!
//! Covers the documented analytical SQL + `GRAPH_TABLE` subset without any DDL/DML
//! mutation nodes; write and schema-alteration keywords are rejected deterministically
//! at parse/bind time with structured `src/query/error_code.rs` diagnostics.

use crate::query::ast::Query as CypherQuery;

/// Top-level statement accepted by `src/sql/`.
#[derive(Debug, Clone)]
pub enum SqlStatement {
    /// `EXPLAIN <query>` — inspects lowered `LogicalPlanNode` and relational plan steps
    /// without mutating state.
    Explain(Box<SqlQuery>),
    /// Read-only analytical `SELECT` / `WITH ... SELECT` / set-operation query.
    Query(SqlQuery),
}

/// A full query expression: optional non-recursive `WITH` CTEs, a body (`SELECT` or
/// `UNION` / `INTERSECT` / `EXCEPT`), and trailing `ORDER BY`, `LIMIT`, `OFFSET`.
#[derive(Debug, Clone)]
pub struct SqlQuery {
    pub ctes: Vec<Cte>,
    pub body: SetExpr,
    pub order_by: Vec<OrderByItem>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

/// Non-recursive Common Table Expression: `WITH name [(col1, ...)] AS (<query>)`.
#[derive(Debug, Clone)]
pub struct Cte {
    pub name: String,
    pub columns: Vec<String>,
    pub query: Box<SqlQuery>,
}

/// Query body supporting relational set operations.
#[derive(Debug, Clone)]
pub enum SetExpr {
    Select(Box<SelectStmt>),
    SetOperation {
        op: SetOp,
        all: bool,
        left: Box<SetExpr>,
        right: Box<SetExpr>,
    },
}

/// Relational set operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOp {
    Union,
    Intersect,
    Except,
}

/// Single `SELECT` block.
#[derive(Debug, Clone)]
pub struct SelectStmt {
    pub distinct: bool,
    pub projection: Vec<SelectItem>,
    pub from: Vec<TableWithJoins>,
    pub selection: Option<SqlExpr>,
    pub group_by: Vec<SqlExpr>,
    pub having: Option<SqlExpr>,
}

/// One item in a `SELECT` projection list.
#[derive(Debug, Clone)]
pub enum SelectItem {
    /// `*`
    Wildcard,
    /// `alias.*`
    QualifiedWildcard(String),
    /// `<expr> [[AS] <alias>]`
    Expr {
        expr: SqlExpr,
        alias: Option<String>,
        /// Original raw label when no explicit `AS` alias was supplied.
        default_name: String,
    },
}

/// One `FROM` root relation together with its chained `JOIN` clauses.
#[derive(Debug, Clone)]
pub struct TableWithJoins {
    pub relation: TableFactor,
    pub joins: Vec<JoinSpec>,
}

/// Table alias `AS t (c1, c2)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableAlias {
    pub name: String,
    pub columns: Vec<String>,
}

/// A relation appearing in `FROM` or `JOIN`.
#[derive(Debug, Clone)]
pub enum TableFactor {
    /// Virtual node-label view, virtual edge-type view, CTE reference, or
    /// `INFORMATION_SCHEMA.{TABLES,COLUMNS}`.
    Relation {
        schema: Option<String>,
        name: String,
        alias: Option<TableAlias>,
    },
    /// Derived table `(SELECT ...) [AS] alias`.
    Subquery {
        query: Box<SqlQuery>,
        alias: TableAlias,
    },
    /// `GRAPH_TABLE (<graph> MATCH <pattern> [WHERE <pred>] COLUMNS (<expr> [AS <alias>], ...)) [AS <alias>]`
    GraphTable(GraphTableSpec),
}

/// Parsed `GRAPH_TABLE` operator (`ADR-044` §1).
///
/// The inner `MATCH ... [WHERE ...] RETURN <columns>` is parsed by `src/query/parser.rs`
/// and rewritten + re-validated under `Dialect::Gql` (`src/query/dialect.rs`), so GPML
/// path restrictors (`WALK`, `TRAIL`, `ACYCLIC`, `SIMPLE`), path selectors
/// (`ALL`, `ANY`, `ALL SHORTEST`, `ANY SHORTEST`), `#1648` unbounded `WALK` rejection,
/// `TrieJoin` cyclic triangles, and `ADR-035` `OEH` hierarchy roll-ups share one engine
/// implementation.
#[derive(Debug, Clone)]
pub struct GraphTableSpec {
    pub graph_name: String,
    pub match_clause_text: String,
    pub columns: Vec<GraphTableColumn>,
    pub gql_query: Box<CypherQuery>,
    pub synthetic_gql_text: String,
    pub alias: Option<TableAlias>,
}

/// One item in `GRAPH_TABLE (... COLUMNS (<expr> [AS <alias>]))`.
#[derive(Debug, Clone)]
pub struct GraphTableColumn {
    pub expr_text: String,
    pub alias: String,
}

/// A `JOIN` attached to a `TableWithJoins`.
#[derive(Debug, Clone)]
pub struct JoinSpec {
    pub join_type: SqlJoinType,
    pub relation: TableFactor,
    pub constraint: JoinConstraint,
}

/// Supported SQL join types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlJoinType {
    Inner,
    LeftOuter,
    RightOuter,
    FullOuter,
    Cross,
}

/// Join predicate (`ON <expr>`, `USING (col, ...)`, or none for `CROSS JOIN`).
#[derive(Debug, Clone)]
pub enum JoinConstraint {
    On(SqlExpr),
    Using(Vec<String>),
    None,
}

/// `ORDER BY <expr> [ASC | DESC] [NULLS FIRST | NULLS LAST]`.
#[derive(Debug, Clone)]
pub struct OrderByItem {
    pub expr: SqlExpr,
    pub asc: bool,
    /// `None` uses SQL standard defaults: `ASC -> NULLS LAST`, `DESC -> NULLS FIRST`.
    pub nulls_first: Option<bool>,
}

/// Window specification `OVER ([PARTITION BY ...] [ORDER BY ...])`.
#[derive(Debug, Clone)]
pub struct WindowSpec {
    pub partition_by: Vec<SqlExpr>,
    pub order_by: Vec<OrderByItem>,
}

/// Target SQL scalar data types for `CAST(expr AS <type>)` and `expr::<type>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlDataType {
    BigInt,
    Double,
    Boolean,
    Varchar,
    Date,
    Timestamp,
}

/// Unary SQL operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlUnaryOp {
    Not,
    Minus,
    Plus,
}

/// Binary SQL operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlBinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Concat,
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    And,
    Or,
}

/// SQL scalar, predicate, aggregate, window, or subquery expression.
#[derive(Debug, Clone)]
pub enum SqlExpr {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Identifier(String),
    CompoundIdentifier(String, String),
    /// `$param` or `:param`
    Parameter(String),
    /// `*` inside `COUNT(*)`
    Wildcard,
    UnaryOp {
        op: SqlUnaryOp,
        expr: Box<SqlExpr>,
    },
    BinaryOp {
        left: Box<SqlExpr>,
        op: SqlBinaryOp,
        right: Box<SqlExpr>,
    },
    IsNull {
        expr: Box<SqlExpr>,
        negated: bool,
    },
    IsBool {
        expr: Box<SqlExpr>,
        val: bool,
        negated: bool,
    },
    InList {
        expr: Box<SqlExpr>,
        list: Vec<SqlExpr>,
        negated: bool,
    },
    InSubquery {
        expr: Box<SqlExpr>,
        subquery: Box<SqlQuery>,
        negated: bool,
    },
    Between {
        expr: Box<SqlExpr>,
        low: Box<SqlExpr>,
        high: Box<SqlExpr>,
        negated: bool,
    },
    Like {
        expr: Box<SqlExpr>,
        pattern: Box<SqlExpr>,
        case_insensitive: bool,
        negated: bool,
    },
    Exists {
        subquery: Box<SqlQuery>,
        negated: bool,
    },
    ScalarSubquery(Box<SqlQuery>),
    Case {
        operand: Option<Box<SqlExpr>>,
        conditions: Vec<(SqlExpr, SqlExpr)>,
        else_result: Option<Box<SqlExpr>>,
    },
    Cast {
        expr: Box<SqlExpr>,
        target_type: SqlDataType,
    },
    Extract {
        field: String,
        expr: Box<SqlExpr>,
    },
    Function {
        name: String,
        args: Vec<SqlExpr>,
        distinct: bool,
        filter: Option<Box<SqlExpr>>,
        over: Option<WindowSpec>,
    },
}

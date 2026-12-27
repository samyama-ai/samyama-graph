//! Read-only `SQL/PGQ`-style relational-graph frontend (`ADR-044`, `LANG-08`, `#2383`, `#2384`).
//!
//! Exposes a documented, test-evidenced `SQL/PGQ`-style `GRAPH_TABLE` operator together with
//! read-only virtual node-label views, virtual edge-type views, and
//! `INFORMATION_SCHEMA.{TABLES,COLUMNS}` over the active [`GraphStore`].
//!
//! ## Explicit Scope & Anti-Scope (`ADR-044`)
//!
//! - **Strictly Read-Only:** All SQL DDL/DML statements (`CREATE`, `ALTER`, `DROP`, `INSERT`,
//!   `UPDATE`, `DELETE`, `MERGE`, `TRUNCATE`, `COPY`, `GRANT`, `REVOKE`, `SET`, `CALL`) are
//!   deterministically refused with [`crate::query::error_code::WRITE_IN_READ`].
//! - **Shared Graph Engine & GPML Semantics:** `GRAPH_TABLE` delegates inner `MATCH` patterns
//!   to `src/query/parser.rs` under [`crate::query::ast::Dialect::Gql`], enforcing `#1648`
//!   unbounded `WALK` safety and reusing `TrieJoin`, GPML path restrictors/selectors, and
//!   `ADR-035` `OEH` hierarchy roll-ups.
//! - **`ADR-017` Non-Unique Property Grouping Guard:** `GROUP BY` on non-unique properties
//!   never lowers directly to a terminal `LogicalPlanNode::AdjacencyCountAggregate`.
//! - **No Unverified ISO Conformance Claim:** Neither ISO/IEC 9075-16:2023 nor ISO/IEC 39075:2024
//!   publishes an official conformance suite; coverage is reported strictly via Samyama's
//!   executable differential equivalence corpus (`tests/sql_pgq_differential.rs`, `src/compat.rs`).

pub mod ast;
pub mod binder;
pub mod executor;
pub mod parser;
pub mod planner;

use std::time::Duration;

use crate::graph::GraphStore;
use crate::query::error_code;
use crate::query::executor::{budget, ExecutionError, RecordBatch};
use crate::query::BoundParams;
use binder::{bind_statement, BoundStatement, VirtualCatalog};
use executor::{execute_statement, SqlExecContext};
use parser::parse_sql;

/// Structured error returned by the read-only `SQL/PGQ` frontend.
///
/// Formats as `[Samyama.<Category>.<Subsystem>.<Fault>] <message>` so HTTP, RESP, and
/// [`crate::compat`] extract stable machine-readable error codes identically to OpenCypher.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlError {
    pub code: &'static str,
    pub message: String,
}

impl SqlError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub(crate) fn from_exec_err(err: &ExecutionError) -> Self {
        let code = match err {
            ExecutionError::Coded { code, .. } => *code,
            ExecutionError::TypeError(_) => error_code::TYPE_MISMATCH,
            ExecutionError::VariableNotFound(_)
            | ExecutionError::VariableNotFoundInScope { .. } => error_code::VARIABLE_NOT_BOUND,
            ExecutionError::EntityNotFound(_) => error_code::ENTITY_DELETED,
            ExecutionError::PlanningError(_) => error_code::PLANNING,
            ExecutionError::GraphError(_) => error_code::GRAPH_ACCESS,
            ExecutionError::RuntimeError(_) => error_code::RUNTIME,
            _ => error_code::RUNTIME,
        };
        Self {
            code,
            message: err.to_string(),
        }
    }
}

impl std::fmt::Display for SqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.message.starts_with('[') {
            write!(f, "{}", self.message)
        } else {
            write!(f, "[{}] {}", self.code, self.message)
        }
    }
}

impl std::error::Error for SqlError {}

/// Stateless/configurable execution facade for read-only `SQL/PGQ` queries.
#[derive(Debug, Clone)]
pub struct SqlEngine {
    row_budget: u64,
    server_timeout_secs: u64,
    time_limit: Option<Duration>,
}

impl Default for SqlEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl SqlEngine {
    pub fn new() -> Self {
        Self {
            row_budget: budget::configured_budget(),
            server_timeout_secs: crate::query::configured_timeout_secs(),
            time_limit: None,
        }
    }

    pub fn with_row_budget(mut self, row_budget: u64) -> Self {
        self.row_budget = row_budget;
        self
    }

    /// The tenant's own limit. The server's `SAMYAMA_QUERY_TIMEOUT` applies as well,
    /// and the shorter wins, as for a Cypher query.
    pub fn with_time_limit(mut self, time_limit: Option<Duration>) -> Self {
        self.time_limit = time_limit;
        self
    }

    /// Parse and bind a SQL/PGQ query against `store` without executing it (used by
    /// `src/compat.rs` [`crate::compat::judge_sql`]).
    pub fn parse_and_bind(
        &self,
        sql: &str,
        store: &GraphStore,
    ) -> Result<BoundStatement, SqlError> {
        let parsed = parse_sql(sql)?;
        let catalog = VirtualCatalog::from_store(store);
        bind_statement(&parsed, store, &catalog)
    }

    /// Execute a read-only SQL/PGQ query with empty bound parameters.
    pub fn execute(&self, sql: &str, store: &GraphStore) -> Result<RecordBatch, SqlError> {
        self.execute_with_params(sql, store, &BoundParams::new())
    }

    /// Execute a read-only SQL/PGQ query with caller-supplied bound parameters.
    pub fn execute_with_params(
        &self,
        sql: &str,
        store: &GraphStore,
        params: &BoundParams,
    ) -> Result<RecordBatch, SqlError> {
        let deadline = crate::query::deadline_from(self.server_timeout_secs, self.time_limit);
        let parsed = parse_sql(sql)?;
        let catalog = VirtualCatalog::from_store(store);
        let bound = bind_statement(&parsed, store, &catalog)?;
        let ctx = SqlExecContext {
            store,
            catalog: &catalog,
            params,
            row_budget: self.row_budget,
            deadline,
        };
        execute_statement(&bound, &ctx)
    }
}

/// Convenience function executing a read-only SQL/PGQ query under default row budget.
pub fn execute_sql(sql: &str, store: &GraphStore) -> Result<RecordBatch, SqlError> {
    SqlEngine::new().execute(sql, store)
}

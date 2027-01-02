//! `CALL db.lakehouse.project(mapping)` (#2101, INT-05): load a set of
//! Parquet tables as nodes and relationships in one call. The mapping and
//! its rules are [`crate::lakehouse`]; here it is a Cypher map with the same
//! keys as the YAML form, and every file is opened under the server's import
//! directory, with `LOAD CSV`'s rules (off without one, nothing outside it).
//!
//! Yields `nodes_projected, edges_projected, edges_skipped, files, elapsed_ms`.
//! It writes, so `Query::is_write` routes it to the write path.

use crate::graph::GraphStore;
use crate::lakehouse::{self, Mapping};
use crate::query::ast::Expression;
use crate::query::executor::operator::{eval_expression, OperatorDescription, PhysicalOperator};
use crate::query::executor::{ExecutionError, ExecutionResult, Record, Value};
use crate::graph::PropertyValue;

/// The procedure's name.
pub const NAME: &str = "db.lakehouse.project";

/// Whether `name` is this procedure, case-insensitively.
pub fn is_procedure(name: &str) -> bool {
    name.eq_ignore_ascii_case(NAME)
}

/// Does this `CALL` write? `Query::is_write()` asks.
pub fn call_writes(name: &str) -> bool {
    is_procedure(name)
}

const COLUMNS: [&str; 5] = ["nodes_projected", "edges_projected", "edges_skipped", "files", "elapsed_ms"];

/// `db.lakehouse.project` as a physical operator.
pub struct LakehouseOperator {
    args: Vec<Expression>,
    columns: Vec<(&'static str, String)>,
    rows: Option<std::vec::IntoIter<Record>>,
}

impl LakehouseOperator {
    pub fn new(args: Vec<Expression>, yields: &[(String, Option<String>)]) -> ExecutionResult<Self> {
        let columns = if yields.is_empty() {
            COLUMNS.iter().map(|c| (*c, c.to_string())).collect()
        } else {
            let mut columns = Vec::with_capacity(yields.len());
            for (name, alias) in yields {
                let Some(column) = COLUMNS.iter().find(|c| **c == name.as_str()) else {
                    return Err(ExecutionError::PlanningError(format!(
                        "{NAME} yields {}; it has no `{name}` column",
                        COLUMNS.join(", ")
                    )));
                };
                columns.push((*column, alias.clone().unwrap_or_else(|| name.clone())));
            }
            columns
        };
        if args.len() != 1 {
            return Err(ExecutionError::bad_argument(format!(
                "{NAME} takes one argument, the mapping: {{nodes: [...], edges: [...]}}"
            )));
        }
        Ok(Self { args, columns, rows: None })
    }

    fn run(&self, store: &mut GraphStore, tenant: &str) -> ExecutionResult<Vec<Record>> {
        let mapping = match eval_expression(&self.args[0], &Record::new(), store)? {
            Value::Property(v @ PropertyValue::Map(_)) => {
                serde_json::from_value::<Mapping>(crate::snapshot::codec::property_to_json(&v))
                    .map_err(|e| ExecutionError::bad_argument(format!("{NAME}: bad mapping: {e}")))?
            }
            other => {
                return Err(ExecutionError::bad_argument(format!(
                    "{NAME}: the mapping must be a map {{nodes: [...], edges: [...]}}, got {other:?}"
                )))
            }
        };
        let done = lakehouse::project(store, tenant, &mapping, &lakehouse::under_import_root)
            .map_err(|e| ExecutionError::bad_argument(format!("{NAME}: {e}")))?;
        let int = |n: u64| Value::Property(PropertyValue::Integer(i64::try_from(n).unwrap_or(i64::MAX)));
        let cells = [
            ("nodes_projected", int(done.nodes_projected as u64)),
            ("edges_projected", int(done.edges_projected as u64)),
            ("edges_skipped", int(done.edges_skipped as u64)),
            ("files", int(done.files as u64)),
            ("elapsed_ms", int(done.elapsed_ms)),
        ];
        let mut record = Record::new();
        for (column, alias) in &self.columns {
            if let Some((_, v)) = cells.iter().find(|(c, _)| c == column) {
                record.bind(alias.clone(), v.clone());
            }
        }
        Ok(vec![record])
    }
}

impl PhysicalOperator for LakehouseOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::bad_argument(format!("{NAME} writes; run it on the write path")))
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if self.rows.is_none() {
            self.rows = Some(self.run(store, tenant_id)?.into_iter());
        }
        Ok(self.rows.as_mut().and_then(Iterator::next))
    }

    fn reset(&mut self) {
        self.rows = None;
    }

    fn is_mutating(&self) -> bool {
        true
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription { name: "LakehouseProject".to_string(), details: NAME.to_string(), children: Vec::new() }
    }
}

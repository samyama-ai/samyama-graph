//! `CALL db.shards()` (PERF-13, #1661): each routed tenant and the node that
//! holds it, from the topology the server started with.
//!
//! | Call | Yields | Writes |
//! |---|---|---|
//! | `db.shards()` | `tenant, nodeId, address, local` | no |
//!
//! A standalone server yields no rows: no tenant is routed anywhere. A tenant
//! not listed on a sharded node is served by that node. `address` is the
//! node's RESP address; there is no replica to list, because nothing is
//! replicated. `GET /api/cluster` reports the same topology with the nodes.

use crate::graph::{GraphStore, PropertyValue};
use crate::query::executor::operator::{OperatorDescription, PhysicalOperator};
use crate::query::executor::{ExecutionError, ExecutionResult, Record, Value};
use crate::sharding::ShardRow;

pub const NAME: &str = "db.shards";
pub const COLUMNS: &[&str] = &["tenant", "nodeId", "address", "local"];

/// Is `name` this procedure, case-insensitively?
pub fn is_shards(name: &str) -> bool {
    name.eq_ignore_ascii_case(NAME)
}

/// `CALL db.shards()` as a physical operator.
pub struct ShardsOperator {
    /// Output variable per column, after `YIELD ... AS`.
    columns: Vec<(&'static str, String)>,
    shards: Vec<ShardRow>,
    rows: Option<std::vec::IntoIter<Record>>,
}

impl ShardsOperator {
    /// Built by the planner from the installed topology's rows. `yields` are
    /// `(column, alias)` pairs; an empty list yields every column.
    pub fn new(
        shards: Vec<ShardRow>,
        arg_count: usize,
        yields: &[(String, Option<String>)],
    ) -> ExecutionResult<Self> {
        if arg_count != 0 {
            return Err(ExecutionError::bad_argument(format!(
                "{NAME} takes no arguments; got {arg_count}"
            )));
        }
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
        Ok(Self {
            columns,
            shards,
            rows: None,
        })
    }

    fn record(&self, shard: &ShardRow) -> Record {
        let mut record = Record::new();
        for (column, alias) in &self.columns {
            let v = match *column {
                "tenant" => PropertyValue::String(shard.tenant.clone()),
                "nodeId" => {
                    PropertyValue::Integer(i64::try_from(shard.node_id).unwrap_or(i64::MAX))
                }
                "address" => PropertyValue::String(shard.address.clone()),
                _ => PropertyValue::Boolean(shard.local),
            };
            record.bind(alias.clone(), Value::Property(v));
        }
        record
    }
}

impl PhysicalOperator for ShardsOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.rows.is_none() {
            let records: Vec<Record> = self.shards.iter().map(|s| self.record(s)).collect();
            self.rows = Some(records.into_iter());
        }
        Ok(self.rows.as_mut().and_then(Iterator::next))
    }

    fn reset(&mut self) {
        self.rows = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "Shards".to_string(),
            details: NAME.to_string(),
            children: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shard(tenant: &str, node_id: u64, local: bool) -> ShardRow {
        ShardRow {
            tenant: tenant.to_string(),
            node_id,
            address: format!("10.0.0.{node_id}:6379"),
            local,
        }
    }

    fn drain(op: &mut ShardsOperator) -> Vec<Record> {
        let store = GraphStore::new();
        std::iter::from_fn(|| op.next(&store).unwrap()).collect()
    }

    #[test]
    fn standalone_yields_no_rows() {
        let mut op = ShardsOperator::new(Vec::new(), 0, &[]).unwrap();
        assert!(drain(&mut op).is_empty());
    }

    #[test]
    fn each_routed_tenant_is_a_row() {
        let mut op =
            ShardsOperator::new(vec![shard("acme", 2, false), shard("own", 1, true)], 0, &[])
                .unwrap();
        let rows = drain(&mut op);
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0].get("tenant"),
            Some(&Value::Property(PropertyValue::String("acme".into())))
        );
        assert_eq!(
            rows[0].get("nodeId"),
            Some(&Value::Property(PropertyValue::Integer(2)))
        );
        assert_eq!(
            rows[0].get("address"),
            Some(&Value::Property(PropertyValue::String(
                "10.0.0.2:6379".into()
            )))
        );
        assert_eq!(
            rows[1].get("local"),
            Some(&Value::Property(PropertyValue::Boolean(true)))
        );
        op.reset();
        assert_eq!(drain(&mut op).len(), 2);
    }

    #[test]
    fn yield_renames_and_an_unknown_column_or_argument_is_refused() {
        let mut op = ShardsOperator::new(
            vec![shard("acme", 2, false)],
            0,
            &[("tenant".into(), Some("t".into()))],
        )
        .unwrap();
        let rows = drain(&mut op);
        assert!(rows[0].get("t").is_some());
        assert!(rows[0].get("nodeId").is_none());
        assert!(ShardsOperator::new(Vec::new(), 0, &[("replica".into(), None)]).is_err());
        assert!(ShardsOperator::new(Vec::new(), 1, &[]).is_err());
    }
}

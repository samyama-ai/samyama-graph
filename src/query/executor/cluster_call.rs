//! `CALL dbms.cluster.overview()` built-in procedure operator (`REL-07`, `#1625`).
//!
//! Reports one row per cluster voter (`id`, `address`, `role`, `leader`, `term`,
//! `commit_index`, `healthy`), or a single `STANDALONE` row when the server was started
//! without `--node-id` / `--raft-addr` / `--peer`.

use std::collections::VecDeque;

use crate::graph::{GraphStore, PropertyValue};
use crate::query::executor::operator::{OperatorDescription, PhysicalOperator};
use crate::query::executor::{ExecutionResult, Record, Value};
use crate::raft::runtime::active_runtime;

/// Default columns yielded by `CALL dbms.cluster.overview()`.
pub const CLUSTER_OVERVIEW_COLUMNS: &[&str] = &[
    "id",
    "address",
    "role",
    "leader",
    "term",
    "commit_index",
    "healthy",
];

pub struct ClusterOverviewOperator {
    rows: Option<VecDeque<Record>>,
}

impl Default for ClusterOverviewOperator {
    fn default() -> Self {
        Self::new()
    }
}

impl ClusterOverviewOperator {
    pub fn new() -> Self {
        Self { rows: None }
    }

    pub fn default_columns() -> Vec<String> {
        CLUSTER_OVERVIEW_COLUMNS
            .iter()
            .map(|c| (*c).to_string())
            .collect()
    }

    fn build_rows() -> VecDeque<Record> {
        if let Some(rt) = active_runtime() {
            let snap = rt.status_snapshot();
            let mut out = VecDeque::with_capacity(snap.members.len());
            for m in snap.members {
                let mut r = Record::new();
                r.bind(
                    "id".to_string(),
                    Value::Property(PropertyValue::Integer(m.id as i64)),
                );
                r.bind(
                    "address".to_string(),
                    Value::Property(PropertyValue::String(m.address)),
                );
                r.bind(
                    "role".to_string(),
                    Value::Property(PropertyValue::String(m.role)),
                );
                r.bind(
                    "leader".to_string(),
                    match m.leader {
                        Some(l) => Value::Property(PropertyValue::Integer(l as i64)),
                        None => Value::Null,
                    },
                );
                r.bind(
                    "term".to_string(),
                    Value::Property(PropertyValue::Integer(m.term as i64)),
                );
                r.bind(
                    "commit_index".to_string(),
                    Value::Property(PropertyValue::Integer(m.commit_index as i64)),
                );
                r.bind(
                    "healthy".to_string(),
                    Value::Property(PropertyValue::Boolean(m.healthy)),
                );
                out.push_back(r);
            }
            out
        } else {
            let mut r = Record::new();
            r.bind(
                "id".to_string(),
                Value::Property(PropertyValue::Integer(1)),
            );
            r.bind(
                "address".to_string(),
                Value::Property(PropertyValue::String("standalone".to_string())),
            );
            r.bind(
                "role".to_string(),
                Value::Property(PropertyValue::String("STANDALONE".to_string())),
            );
            r.bind(
                "leader".to_string(),
                Value::Property(PropertyValue::Integer(1)),
            );
            r.bind(
                "term".to_string(),
                Value::Property(PropertyValue::Integer(0)),
            );
            r.bind(
                "commit_index".to_string(),
                Value::Property(PropertyValue::Integer(0)),
            );
            r.bind(
                "healthy".to_string(),
                Value::Property(PropertyValue::Boolean(true)),
            );
            VecDeque::from([r])
        }
    }
}

impl PhysicalOperator for ClusterOverviewOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.rows.is_none() {
            self.rows = Some(Self::build_rows());
        }
        Ok(self.rows.as_mut().and_then(VecDeque::pop_front))
    }

    fn reset(&mut self) {
        self.rows = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "ClusterOverview".to_string(),
            details: "dbms.cluster.overview".to_string(),
            children: Vec::new(),
        }
    }
}

//! Tool-call planning data structures.
//!
//! A plan is a flat sequence of tool calls; consecutive calls flagged
//! `parallel_with_prev = true` form a parallel group. The executor
//! (see `super::executor`) realises this with `tokio::join_all` per group.
//!
//! Model output is not parsed here. [`super::signature::SignatureRunner`]
//! parses a reply against the step's output schema and feeds a structured
//! diagnostic back to the model, so a fenced or truncated reply is repaired
//! rather than silently trimmed by a string prefix check (#2130).

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One step in a plan.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ToolCall {
    pub tool: String,
    #[serde(default)]
    pub args: Value,
    /// If true, this call runs concurrently with the previous call (and
    /// any earlier consecutive `parallel_with_prev` calls in the same
    /// group). The first call in a plan ignores this flag.
    #[serde(default)]
    pub parallel_with_prev: bool,
}

/// A complete plan — a flat ordered list of tool calls.
#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq)]
pub struct ToolPlan {
    pub calls: Vec<ToolCall>,
}

impl ToolPlan {
    /// Group consecutive `parallel_with_prev` calls together. Returned as
    /// `Vec<Vec<index>>` of original positions.
    pub fn parallel_groups(&self) -> Vec<Vec<usize>> {
        let mut groups: Vec<Vec<usize>> = Vec::new();
        for (i, call) in self.calls.iter().enumerate() {
            if i == 0 || !call.parallel_with_prev {
                groups.push(vec![i]);
            } else {
                groups.last_mut().unwrap().push(i);
            }
        }
        groups
    }
}

/// Telemetry record for a single tool call (one per plan slot, in plan order).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolCallRecord {
    pub tool: String,
    pub args: Value,
    pub latency_ms: u64,
    pub token_cost: u64,
    pub hit_rate: f64,
    pub result: Option<Value>,
    pub error: Option<String>,
}

/// Result of executing a plan end-to-end.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlanRunResult {
    pub question_id: String,
    pub records: Vec<ToolCallRecord>,
    /// Total wall-clock latency including parallel overlap.
    pub total_latency_ms: u64,
    /// Sum of per-call token cost estimates.
    pub total_token_cost: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parallel_groups_partitions_correctly() {
        let plan = ToolPlan {
            calls: vec![
                ToolCall { tool: "a".into(), args: json!(null), parallel_with_prev: false },
                ToolCall { tool: "b".into(), args: json!(null), parallel_with_prev: true },
                ToolCall { tool: "c".into(), args: json!(null), parallel_with_prev: true },
                ToolCall { tool: "d".into(), args: json!(null), parallel_with_prev: false },
            ],
        };
        let groups = plan.parallel_groups();
        assert_eq!(groups, vec![vec![0, 1, 2], vec![3]]);
    }

    #[test]
    fn empty_plan_has_no_groups_and_first_call_ignores_parallel_flag() {
        assert!(ToolPlan::default().parallel_groups().is_empty());
        let plan = ToolPlan {
            calls: vec![ToolCall { tool: "a".into(), args: json!(null), parallel_with_prev: true }],
        };
        assert_eq!(plan.parallel_groups(), vec![vec![0]]);
    }
}

//! The `agent.optimizer.*` procedures (#2131, Samyama Smriti Phase 3). What
//! an outcome writes, and how a tool's learned hit rate is read, is in
//! [`crate::agent::optimizer`].
//!
//! | Call | Yields | Writes |
//! |---|---|---|
//! | `agent.optimizer.record_outcome(question_id, trace_id, reward, used_slots, source)` | `question_id, trace_id, used, unused, attested` | yes |
//! | `agent.optimizer.tool_stats()` | `tool, calls, rewarded, learned_hit_rate, heuristic_hit_rate, hit_rate` | no |
//! | `agent.optimizer.select_demos(text, tools_in_scope, k, options)` | `question_id, trace_id, question, tools, reward, token_cost, attested, similarity, gain` | no |
//! | `agent.optimizer.compile(signature_id, options)` | `prompt_version_id, version_hash, reused, baseline_score, compiled_score, mean_tokens, k, train_runs, val_runs, candidates_tried` | yes |
//!
//! `used_slots` is a list of plan slots (from 0) whose results the answer
//! used, or `null` for all of them. `source` is `verifier` (the default),
//! `verify_or_refuse`, `synthesis` or `human`; only `human` attests a run.
//!
//! `select_demos` picks past judged runs as examples for a new question
//! (`crate::agent::optimizer::select_demos`). `tools_in_scope` is a list of
//! tool names or `null`; `k` defaults to 3. `options` is a map with any of
//! `min_reward` (0.7), `require_attested` (true: only runs a person
//! attested), and the weights `w_similarity` (1), `w_reward` (1),
//! `w_token_cost` (0.25), `w_coverage` (0.5).
//!
//! `compile` (`crate::agent::optimizer::compile_in`) splits the attested runs
//! into training and validation, tries selection weights and k against the
//! validation slice, and keeps the best as a `:PromptVersion`. `options` is a
//! map with any of `instruction`, `val_fraction` (0.25), `budget_tokens`,
//! `min_reward` (0.7) and `k_max` (5).
//!
//! `record_outcome` is routed to the write path by `Query::is_write` and runs
//! inside the statement's transaction, so the reward persists under the
//! statement's tenant with the rest of the statement, or not at all.

use crate::agent::optimizer::{self, CompileParams, Outcome, PlanMatch, RewardSource, SelectQuery};
use crate::graph::{GraphStore, PropertyValue};
use crate::query::ast::Expression;
use crate::query::executor::operator::{eval_expression, OperatorDescription, PhysicalOperator};
use crate::query::executor::{ExecutionError, ExecutionResult, Record, Value};

/// The procedures, by the name a caller writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum OptimizerProcedure {
    RecordOutcome,
    ToolStats,
    SelectDemos,
    Compile,
}

impl OptimizerProcedure {
    /// Which procedure `name` calls, case-insensitively, or `None`.
    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "agent.optimizer.record_outcome" | "agent.optimizer.recordoutcome" => Some(Self::RecordOutcome),
            "agent.optimizer.tool_stats" | "agent.optimizer.toolstats" => Some(Self::ToolStats),
            "agent.optimizer.select_demos" | "agent.optimizer.selectdemos" => Some(Self::SelectDemos),
            "agent.optimizer.compile" => Some(Self::Compile),
            _ => None,
        }
    }

    /// Every name, for "did you mean".
    pub const NAMES: &'static [&'static str] =
        &["agent.optimizer.record_outcome", "agent.optimizer.tool_stats", "agent.optimizer.select_demos", "agent.optimizer.compile"];

    pub fn name(self) -> &'static str {
        match self {
            Self::RecordOutcome => "agent.optimizer.record_outcome",
            Self::ToolStats => "agent.optimizer.tool_stats",
            Self::SelectDemos => "agent.optimizer.select_demos",
            Self::Compile => "agent.optimizer.compile",
        }
    }

    pub fn writes(self) -> bool {
        matches!(self, Self::RecordOutcome | Self::Compile)
    }

    pub fn columns(self) -> &'static [&'static str] {
        match self {
            Self::RecordOutcome => &["question_id", "trace_id", "used", "unused", "attested"],
            Self::ToolStats => &["tool", "calls", "rewarded", "learned_hit_rate", "heuristic_hit_rate", "hit_rate"],
            Self::SelectDemos => &[
                "question_id", "trace_id", "question", "tools", "reward", "token_cost", "attested", "similarity", "gain",
            ],
            Self::Compile => &[
                "prompt_version_id", "version_hash", "reused", "baseline_score", "compiled_score", "mean_tokens", "k",
                "train_runs", "val_runs", "candidates_tried",
            ],
        }
    }

    fn max_args(self) -> usize {
        match self {
            Self::RecordOutcome => 5,
            Self::ToolStats => 0,
            Self::SelectDemos => 4,
            Self::Compile => 2,
        }
    }
}

/// Does this `CALL` write? `Query::is_write()` asks.
pub fn call_writes(name: &str) -> bool {
    OptimizerProcedure::from_name(name).is_some_and(OptimizerProcedure::writes)
}

/// One `agent.optimizer.*` call as a physical operator.
pub struct OptimizerOperator {
    procedure: OptimizerProcedure,
    args: Vec<Expression>,
    columns: Vec<(&'static str, String)>,
    rows: Option<std::vec::IntoIter<Record>>,
}

fn int(n: usize) -> Value {
    Value::Property(PropertyValue::Integer(i64::try_from(n).unwrap_or(i64::MAX)))
}

fn opt_float(f: Option<f64>) -> Value {
    Value::Property(f.map_or(PropertyValue::Null, PropertyValue::Float))
}

fn string(s: &str) -> Value {
    Value::Property(PropertyValue::String(s.to_string()))
}

impl OptimizerOperator {
    /// Built by the planner. `yields` are `(column, alias)` pairs; an empty
    /// list yields every column under its own name.
    pub fn new(
        procedure: OptimizerProcedure,
        args: Vec<Expression>,
        yields: &[(String, Option<String>)],
    ) -> ExecutionResult<Self> {
        let all = procedure.columns();
        let columns = if yields.is_empty() {
            all.iter().map(|c| (*c, c.to_string())).collect()
        } else {
            let mut columns = Vec::with_capacity(yields.len());
            for (name, alias) in yields {
                let Some(column) = all.iter().find(|c| **c == name.as_str()) else {
                    return Err(ExecutionError::PlanningError(format!(
                        "{} yields {}; it has no `{name}` column",
                        procedure.name(),
                        all.join(", ")
                    )));
                };
                columns.push((*column, alias.clone().unwrap_or_else(|| name.clone())));
            }
            columns
        };
        if args.len() > procedure.max_args() {
            return Err(ExecutionError::bad_argument(format!(
                "{} takes at most {} arguments; got {}",
                procedure.name(),
                procedure.max_args(),
                args.len()
            )));
        }
        Ok(Self { procedure, args, columns, rows: None })
    }

    fn bad(&self, what: &str, wanted: &str, got: &Value) -> ExecutionError {
        ExecutionError::bad_argument(format!(
            "{}: `{what}` must be {wanted}, got {got:?}",
            self.procedure.name()
        ))
    }

    fn arg(&self, i: usize, store: &GraphStore) -> ExecutionResult<Value> {
        match self.args.get(i) {
            Some(a) => eval_expression(a, &Record::new(), store),
            None => Ok(Value::Null),
        }
    }

    fn row(&self, cells: Vec<(&str, Value)>) -> Record {
        let mut record = Record::new();
        for (column, alias) in &self.columns {
            if let Some((_, v)) = cells.iter().find(|(c, _)| c == column) {
                record.bind(alias.clone(), v.clone());
            }
        }
        record
    }

    fn outcome(&self, store: &GraphStore) -> ExecutionResult<Outcome> {
        let text = |i: usize, what: &str| -> ExecutionResult<String> {
            match self.arg(i, store)? {
                Value::Property(PropertyValue::String(s)) if !s.trim().is_empty() => Ok(s),
                v => Err(self.bad(what, "a non-empty string", &v)),
            }
        };
        let question_id = text(0, "question_id")?;
        let trace_id = text(1, "trace_id")?;
        let reward = match self.arg(2, store)? {
            Value::Property(PropertyValue::Float(f)) => f,
            Value::Property(PropertyValue::Integer(i)) => i as f64,
            v => return Err(self.bad("reward", "a number from 0 to 1", &v)),
        };
        let used_slots = match self.arg(3, store)? {
            v if v.is_null() => None,
            Value::Property(PropertyValue::Array(items)) => Some(
                items
                    .iter()
                    .map(|i| match i {
                        PropertyValue::Integer(n) if *n >= 0 => Ok(*n as usize),
                        other => Err(self.bad("used_slots", "a list of slot numbers from 0", &Value::Property(other.clone()))),
                    })
                    .collect::<ExecutionResult<Vec<usize>>>()?,
            ),
            v => return Err(self.bad("used_slots", "a list of slot numbers, or null for all", &v)),
        };
        let source = match self.arg(4, store)? {
            v if v.is_null() => RewardSource::Verifier,
            Value::Property(PropertyValue::String(s)) => RewardSource::parse(&s).ok_or_else(|| {
                self.bad("source", &format!("one of {}", RewardSource::NAMES.join(", ")), &string(&s))
            })?,
            v => return Err(self.bad("source", &format!("one of {}", RewardSource::NAMES.join(", ")), &v)),
        };
        Ok(Outcome { question_id, trace_id, reward, used_slots, source })
    }

    fn select_query(&self, store: &GraphStore) -> ExecutionResult<SelectQuery> {
        let text = match self.arg(0, store)? {
            Value::Property(PropertyValue::String(s)) if !s.trim().is_empty() => s,
            v => return Err(self.bad("text", "a non-empty string", &v)),
        };
        let mut q = SelectQuery { text, ..SelectQuery::default() };
        q.tools_in_scope = match self.arg(1, store)? {
            v if v.is_null() => Vec::new(),
            Value::Property(PropertyValue::Array(items)) => items
                .iter()
                .map(|i| match i {
                    PropertyValue::String(t) => Ok(t.clone()),
                    other => Err(self.bad("tools_in_scope", "a list of tool names", &Value::Property(other.clone()))),
                })
                .collect::<ExecutionResult<Vec<String>>>()?,
            v => return Err(self.bad("tools_in_scope", "a list of tool names, or null", &v)),
        };
        q.k = match self.arg(2, store)? {
            v if v.is_null() => q.k,
            Value::Property(PropertyValue::Integer(n)) if (1..=optimizer::MAX_DEMOS as i64).contains(&n) => n as usize,
            v => return Err(self.bad("k", &format!("an integer from 1 to {}", optimizer::MAX_DEMOS), &v)),
        };
        match self.arg(3, store)? {
            v if v.is_null() => {}
            Value::Property(PropertyValue::Map(m)) => {
                for (key, value) in m.iter() {
                    let number = || match value {
                        PropertyValue::Float(f) => Ok(*f),
                        PropertyValue::Integer(i) => Ok(*i as f64),
                        other => Err(self.bad(key, "a number", &Value::Property(other.clone()))),
                    };
                    match key.as_str() {
                        "min_reward" => q.min_reward = number()?,
                        "w_similarity" => q.weights.similarity = number()?,
                        "w_reward" => q.weights.reward = number()?,
                        "w_token_cost" => q.weights.token_cost = number()?,
                        "w_coverage" => q.weights.coverage = number()?,
                        "require_attested" => {
                            q.require_attested = match value {
                                PropertyValue::Boolean(b) => *b,
                                other => return Err(self.bad(key, "true or false", &Value::Property(other.clone()))),
                            }
                        }
                        other => {
                            return Err(ExecutionError::bad_argument(format!(
                                "{}: unknown option `{other}`; use min_reward, require_attested, \
                                 w_similarity, w_reward, w_token_cost, w_coverage",
                                self.procedure.name()
                            )))
                        }
                    }
                }
            }
            v => return Err(self.bad("options", "a map, or null", &v)),
        }
        Ok(q)
    }

    fn compile_params(&self, store: &GraphStore) -> ExecutionResult<CompileParams> {
        let signature_id = match self.arg(0, store)? {
            Value::Property(PropertyValue::String(s)) if !s.trim().is_empty() => s,
            v => return Err(self.bad("signature_id", "a non-empty string", &v)),
        };
        let mut p = CompileParams { signature_id, ..CompileParams::default() };
        match self.arg(1, store)? {
            v if v.is_null() => {}
            Value::Property(PropertyValue::Map(m)) => {
                for (key, value) in m.iter() {
                    let number = || match value {
                        PropertyValue::Float(f) => Ok(*f),
                        PropertyValue::Integer(i) => Ok(*i as f64),
                        other => Err(self.bad(key, "a number", &Value::Property(other.clone()))),
                    };
                    let whole = || match value {
                        PropertyValue::Integer(i) if *i >= 1 => Ok(*i as u64),
                        other => Err(self.bad(key, "a positive integer", &Value::Property(other.clone()))),
                    };
                    match key.as_str() {
                        "instruction" => {
                            p.instruction = match value {
                                PropertyValue::String(s) => Some(s.clone()),
                                other => return Err(self.bad(key, "a string", &Value::Property(other.clone()))),
                            }
                        }
                        "val_fraction" => p.val_fraction = number()?,
                        "min_reward" => p.min_reward = number()?,
                        "budget_tokens" => p.budget_tokens = Some(whole()?),
                        "k_max" => p.k_max = whole()? as usize,
                        other => {
                            return Err(ExecutionError::bad_argument(format!(
                                "{}: unknown option `{other}`; use instruction, val_fraction, budget_tokens, \
                                 min_reward, k_max",
                                self.procedure.name()
                            )))
                        }
                    }
                }
            }
            v => return Err(self.bad("options", "a map, or null", &v)),
        }
        Ok(p)
    }

    fn compute(&self, store: &GraphStore) -> ExecutionResult<Vec<Record>> {
        match self.procedure {
            OptimizerProcedure::SelectDemos => {
                let q = self.select_query(store)?;
                let demos = optimizer::select_demos(store, &q)
                    .map_err(|e| ExecutionError::bad_argument(format!("{}: {e}", self.procedure.name())))?;
                Ok(demos
                    .into_iter()
                    .map(|d| {
                        self.row(vec![
                            ("question_id", string(&d.question_id)),
                            ("trace_id", string(&d.trace_id)),
                            ("question", string(&d.question)),
                            (
                                "tools",
                                Value::Property(PropertyValue::Array(
                                    d.tools.into_iter().map(PropertyValue::String).collect(),
                                )),
                            ),
                            ("reward", opt_float(Some(d.reward))),
                            ("token_cost", int(d.token_cost as usize)),
                            ("attested", Value::Property(PropertyValue::Boolean(d.attested))),
                            ("similarity", opt_float(Some(d.similarity))),
                            ("gain", opt_float(Some(d.gain))),
                        ])
                    })
                    .collect())
            }
            OptimizerProcedure::ToolStats => Ok(optimizer::tool_stats(store)
                .into_iter()
                .map(|t| {
                    self.row(vec![
                        ("tool", string(&t.tool)),
                        ("calls", int(t.calls)),
                        ("rewarded", int(t.rewarded)),
                        ("learned_hit_rate", opt_float(t.learned_hit_rate)),
                        ("heuristic_hit_rate", opt_float(t.heuristic_hit_rate)),
                        ("hit_rate", opt_float(t.hit_rate())),
                    ])
                })
                .collect()),
            OptimizerProcedure::RecordOutcome | OptimizerProcedure::Compile => Err(ExecutionError::bad_argument(format!(
                "{} writes; run it on the write path",
                self.procedure.name()
            ))),
        }
    }

    fn compute_mut(&self, store: &mut GraphStore, tenant: &str) -> ExecutionResult<Vec<Record>> {
        match self.procedure {
            OptimizerProcedure::Compile => {
                let params = self.compile_params(store)?;
                let now = chrono::Utc::now().timestamp_millis();
                let c = optimizer::compile_in(store, tenant, &params, &PlanMatch, now).map_err(|e| {
                    ExecutionError::bad_argument(format!("{}: {e}", self.procedure.name()))
                })?;
                Ok(vec![self.row(vec![
                    ("prompt_version_id", int(c.prompt_version.as_u64() as usize)),
                    ("version_hash", string(&c.version_hash)),
                    ("reused", Value::Property(PropertyValue::Boolean(c.reused))),
                    ("baseline_score", opt_float(Some(c.baseline_score))),
                    ("compiled_score", opt_float(Some(c.compiled_score))),
                    ("mean_tokens", opt_float(Some(c.mean_tokens))),
                    ("k", int(c.k)),
                    ("train_runs", int(c.train_runs)),
                    ("val_runs", int(c.val_runs)),
                    ("candidates_tried", int(c.candidates_tried)),
                ])])
            }
            OptimizerProcedure::RecordOutcome => {
                let outcome = self.outcome(store)?;
                let now = chrono::Utc::now().timestamp_millis();
                let done = optimizer::record_outcome_in(store, &outcome, now).map_err(|e| {
                    ExecutionError::bad_argument(format!("{}: {e}", self.procedure.name()))
                })?;
                Ok(vec![self.row(vec![
                    ("question_id", string(&outcome.question_id)),
                    ("trace_id", string(&outcome.trace_id)),
                    ("used", int(done.used)),
                    ("unused", int(done.unused)),
                    ("attested", Value::Property(PropertyValue::Boolean(done.attested))),
                ])])
            }
            OptimizerProcedure::ToolStats | OptimizerProcedure::SelectDemos => self.compute(store),
        }
    }
}

impl PhysicalOperator for OptimizerOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.rows.is_none() {
            self.rows = Some(self.compute(store)?.into_iter());
        }
        Ok(self.rows.as_mut().and_then(Iterator::next))
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if self.rows.is_none() {
            self.rows = Some(self.compute_mut(store, tenant_id)?.into_iter());
        }
        Ok(self.rows.as_mut().and_then(Iterator::next))
    }

    fn reset(&mut self) {
        self.rows = None;
    }

    fn is_mutating(&self) -> bool {
        self.procedure.writes()
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "AgentOptimizer".to_string(),
            details: self.procedure.name().to_string(),
            children: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_route_and_only_record_outcome_writes() {
        for name in OptimizerProcedure::NAMES {
            assert_eq!(OptimizerProcedure::from_name(name).unwrap().name(), *name);
        }
        assert!(call_writes("agent.optimizer.record_outcome"));
        assert!(call_writes("AGENT.OPTIMIZER.RECORDOUTCOME"));
        assert!(!call_writes("agent.optimizer.tool_stats"));
        assert!(!call_writes("agent.optimizer.select_demos"));
        assert!(call_writes("agent.optimizer.compile"));
        assert!(!call_writes("agent.memory.recall"));
    }

    #[test]
    fn an_unknown_yield_column_is_refused_at_planning() {
        let err = OptimizerOperator::new(OptimizerProcedure::ToolStats, vec![], &[("nope".into(), None)])
            .err()
            .unwrap();
        assert!(err.to_string().contains("no `nope` column"), "{err}");
    }
}

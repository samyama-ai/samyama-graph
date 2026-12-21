//! The teleprompter (#2131, Samyama Smriti Phase 3), part 1: outcomes.
//!
//! [`crate::agent::executor::PlanExecutor`] writes one
//! `(:AgentQuestion)-[:USED_TOOL]->(:AgentTool)` edge per tool call, with a
//! `hit_rate` that is a **guess** made when the call returned: 1 for a
//! non-empty answer, 0.5 for an empty one, 0 for an error. Nothing read the
//! record back, so the guess never met what actually happened.
//!
//! This closes that loop. Each run's edges carry a `trace_id`; when the run's
//! answer is judged -- by environment verification (`SamyamaEnv::verify`,
//! #2095), the verify-or-refuse gate (#2098), answer synthesis, or a person --
//! [`record_outcome_in`] writes the verified reward onto that run's edges.
//! [`learned_hit_rate`] is then the mean of real rewards for a tool, and the
//! guess is only what is known before any outcome arrives.
//!
//! ## What is written
//!
//! On each `USED_TOOL` edge of the run:
//!
//! | property | value |
//! |---|---|
//! | `reward` | the verified reward (0 to 1) if the call was used in the answer, else 0 |
//! | `used` | whether the call was used in the answer |
//! | `reward_source` | `verifier`, `verify_or_refuse`, `synthesis` or `human` |
//! | `rewarded_at` | epoch milliseconds |
//! | `attested` | true once a **person** has judged the run (spec §8) |
//!
//! A later outcome for the same run replaces the reward: the latest judgement
//! stands. Attestation is not withdrawn by a later automatic one: once a
//! person has looked, the run stays attested.
//!
//! Only a run a person attested can later become a *verified demonstration*
//! (spec §8): a passing check alone is not enough.

use std::collections::BTreeMap;

use crate::agent::memory_labels::{AGENT_QUESTION, AGENT_TOOL};
use crate::graph::{EdgeId, GraphStore, Label, NodeId, PropertyValue};

/// The relationship the executor writes per tool call.
pub const USED_TOOL: &str = "USED_TOOL";
/// The property naming the run an edge belongs to.
pub const TRACE_ID: &str = "trace_id";

/// Who judged a run's answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RewardSource {
    /// Deterministic environment verification (`SamyamaEnv::verify`, #2095).
    Verifier,
    /// The verify-or-refuse gate (`ai.rag.verify_or_refuse`, #2098).
    VerifyOrRefuse,
    /// Downstream answer synthesis.
    Synthesis,
    /// A person. The only source that attests a run (spec §8).
    Human,
}

impl RewardSource {
    pub const NAMES: [&'static str; 4] = ["verifier", "verify_or_refuse", "synthesis", "human"];

    pub fn name(self) -> &'static str {
        match self {
            Self::Verifier => "verifier",
            Self::VerifyOrRefuse => "verify_or_refuse",
            Self::Synthesis => "synthesis",
            Self::Human => "human",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "verifier" => Some(Self::Verifier),
            "verify_or_refuse" => Some(Self::VerifyOrRefuse),
            "synthesis" => Some(Self::Synthesis),
            "human" => Some(Self::Human),
            _ => None,
        }
    }
}

/// A judgement of one run.
#[derive(Clone, Debug, PartialEq)]
pub struct Outcome {
    /// The run's question, `PlanExecutor::question_id(prompt)`.
    pub question_id: String,
    /// The run, as `PlanExecutor::execute_traced` returned it.
    pub trace_id: String,
    /// How good the answer was, 0 to 1.
    pub reward: f64,
    /// The plan slots whose results the answer used; `None` for all of them.
    pub used_slots: Option<Vec<usize>>,
    pub source: RewardSource,
}

impl Outcome {
    /// A judgement by environment verification (`SamyamaEnv::verify`, #2095):
    /// the verifier's reward for the run's answer, source `verifier`.
    pub fn verified(
        question_id: impl Into<String>,
        trace_id: impl Into<String>,
        reward: f64,
        used_slots: Option<Vec<usize>>,
    ) -> Self {
        Self {
            question_id: question_id.into(),
            trace_id: trace_id.into(),
            reward,
            used_slots,
            source: RewardSource::Verifier,
        }
    }
}

/// What [`record_outcome_in`] wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutcomeRecorded {
    /// Calls rewarded as used.
    pub used: usize,
    /// Calls the answer did not use, rewarded 0.
    pub unused: usize,
    /// Whether the run is attested after this outcome.
    pub attested: bool,
}

/// The question node with `qid`, if any.
pub fn question_node(store: &GraphStore, qid: &str) -> Option<NodeId> {
    store
        .get_nodes_by_label(&Label::new(AGENT_QUESTION))
        .into_iter()
        .find(|n| matches!(store.node_property(n.id, "qid"), Some(PropertyValue::String(s)) if s == qid))
        .map(|n| n.id)
}

/// `(slot, edge)` for each call of one run, in slot order.
pub fn run_edges(store: &GraphStore, question: NodeId, trace_id: &str) -> Vec<(usize, EdgeId)> {
    let mut edges: Vec<(usize, EdgeId)> = store
        .get_outgoing_edges(question)
        .into_iter()
        .filter(|e| e.edge_type.as_str() == USED_TOOL)
        .filter(|e| matches!(e.properties.get(TRACE_ID), Some(PropertyValue::String(t)) if t == trace_id))
        .map(|e| {
            let slot = match e.properties.get("slot") {
                Some(PropertyValue::Integer(s)) => *s as usize,
                _ => usize::MAX,
            };
            (slot, e.id)
        })
        .collect();
    edges.sort();
    edges
}

/// Write `outcome` onto its run's `USED_TOOL` edges, inside a transaction the
/// caller holds (`CALL agent.optimizer.record_outcome`, or a
/// `PersistedWriter::write` body). `now` is the write's time.
///
/// Refused, before anything is written: a reward outside 0..=1, an unknown
/// question or run, and a used slot the run does not have.
pub fn record_outcome_in(store: &mut GraphStore, outcome: &Outcome, now: i64) -> Result<OutcomeRecorded, String> {
    if !(outcome.reward.is_finite() && (0.0..=1.0).contains(&outcome.reward)) {
        return Err(format!("reward must be between 0 and 1, got {}", outcome.reward));
    }
    let question = question_node(store, &outcome.question_id)
        .ok_or_else(|| format!("no question with id {:?}", outcome.question_id))?;
    let edges = run_edges(store, question, &outcome.trace_id);
    if edges.is_empty() {
        return Err(format!(
            "question {:?} has no run with trace id {:?}",
            outcome.question_id, outcome.trace_id
        ));
    }
    if let Some(slots) = &outcome.used_slots {
        let known: Vec<usize> = edges.iter().map(|(s, _)| *s).collect();
        if let Some(bad) = slots.iter().find(|s| !known.contains(s)) {
            return Err(format!(
                "used slot {bad} is not in run {:?}, which has slots {known:?}",
                outcome.trace_id
            ));
        }
    }
    let was_attested = edges.iter().any(|(_, e)| {
        store
            .get_edge(*e)
            .is_some_and(|edge| edge.properties.get("attested") == Some(&PropertyValue::Boolean(true)))
    });
    let attested = was_attested || outcome.source == RewardSource::Human;
    let (mut used, mut unused) = (0, 0);
    for (slot, edge) in edges {
        let is_used = outcome.used_slots.as_ref().is_none_or(|s| s.contains(&slot));
        let reward = if is_used { outcome.reward } else { 0.0 };
        if is_used {
            used += 1;
        } else {
            unused += 1;
        }
        for (key, value) in [
            ("reward", PropertyValue::Float(reward)),
            ("used", PropertyValue::Boolean(is_used)),
            ("reward_source", PropertyValue::String(outcome.source.name().to_string())),
            ("rewarded_at", PropertyValue::Integer(now)),
            ("attested", PropertyValue::Boolean(attested)),
        ] {
            store.set_edge_property(edge, key, value).map_err(|e| e.to_string())?;
        }
    }
    Ok(OutcomeRecorded { used, unused, attested })
}

/// One tool's record.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolStats {
    pub tool: String,
    pub calls: usize,
    /// Calls whose run has an outcome.
    pub rewarded: usize,
    /// Mean verified reward over `rewarded`; `None` before any outcome.
    pub learned_hit_rate: Option<f64>,
    /// Mean of the executor's guesses over every call.
    pub heuristic_hit_rate: Option<f64>,
}

impl ToolStats {
    /// The learned rate where there is one, else the guess: what to rank the
    /// tool by.
    pub fn hit_rate(&self) -> Option<f64> {
        self.learned_hit_rate.or(self.heuristic_hit_rate)
    }
}

fn mean(v: &[f64]) -> Option<f64> {
    (!v.is_empty()).then(|| v.iter().sum::<f64>() / v.len() as f64)
}

/// Every tool's record, by tool id.
pub fn tool_stats(store: &GraphStore) -> Vec<ToolStats> {
    let mut by_tool: BTreeMap<String, (usize, Vec<f64>, Vec<f64>)> = BTreeMap::new();
    for tool in store.get_nodes_by_label(&Label::new(AGENT_TOOL)) {
        let Some(PropertyValue::String(tid)) = store.node_property(tool.id, "tid") else {
            continue;
        };
        let entry = by_tool.entry(tid.clone()).or_default();
        for e in store.get_incoming_edges(tool.id) {
            if e.edge_type.as_str() != USED_TOOL {
                continue;
            }
            entry.0 += 1;
            if let Some(PropertyValue::Float(h)) = e.properties.get("hit_rate") {
                entry.2.push(*h);
            }
            if let Some(PropertyValue::Float(r)) = e.properties.get("reward") {
                entry.1.push(*r);
            }
        }
    }
    by_tool
        .into_iter()
        .map(|(tool, (calls, rewards, guesses))| ToolStats {
            tool,
            calls,
            rewarded: rewards.len(),
            learned_hit_rate: mean(&rewards),
            heuristic_hit_rate: mean(&guesses),
        })
        .collect()
}

/// The mean verified reward of `tool`'s calls; `None` before any outcome.
pub fn learned_hit_rate(store: &GraphStore, tool: &str) -> Option<f64> {
    tool_stats(store).into_iter().find(|t| t.tool == tool)?.learned_hit_rate
}

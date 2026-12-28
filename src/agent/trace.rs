//! `ingest_trace`: an external agent's tool trajectory, recorded as if the
//! engine had run it (#2133, Samyama Smriti Phase 5).
//!
//! [`crate::agent::executor::PlanExecutor`] writes telemetry only for plans
//! the engine itself runs. An agent this engine does not run (an OpenTelemetry
//! collector forwarding `gen_ai.*` spans, a LangGraph graph, a script) pushes
//! its trace here instead, and gets the same two things an internal run gets:
//!
//! - **Telemetry**: `(:AgentQuestion)-[:USED_TOOL]->(:AgentTool)`, one edge per
//!   call with latency, token cost and any error, written by the executor's
//!   own `write_telemetry`, so it has the same shape and the same keys
//!   (`qid` is the sha256 prefix of the question, `tid` the tool name).
//! - **An episode** in the caller's session and scope, carrying the question as
//!   its `task`, the tools in call order, the reward and the total latency:
//!   what consolidation (#2132) mines for procedural rules, so an external
//!   agent's repeated successes are distilled like an internal one's.
//!
//! What is not here: `hit_rate` is unknown for a call the engine did not run
//! and is written as 0; arguments and results are not stored (they are the
//! caller's data and can be large). Selection by `GraphTeleprompter` (#2131)
//! is not wired: that teleprompter does not exist on `dev` yet.

use crate::agent::executor::{write_telemetry, PlanExecutor};
use crate::agent::planner::ToolCallRecord;
use crate::agent::smriti::{remember_in, EpisodeInput, MemoryScope, RememberInput, Visibility};
use crate::graph::{GraphStore, NodeId};

/// One tool call of the trace, in the order it was made.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TraceCall {
    pub tool: String,
    pub latency_ms: u64,
    pub token_cost: u64,
    pub error: Option<String>,
}

/// An external agent's trace.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TraceInput {
    /// Whose trace it is. `session_id` is required: the episode belongs to a
    /// conversation, as every episode does.
    pub scope: MemoryScope,
    pub visibility: Option<Visibility>,
    /// What the agent was asked.
    pub question: String,
    pub calls: Vec<TraceCall>,
    /// How well it went, from 0 to 1 (a thumbs-up, a verifier's score).
    pub reward: Option<f64>,
    /// What came of it, in words, for the episode's content.
    pub outcome: Option<String>,
    /// When it happened, epoch milliseconds; the write's time when absent.
    pub observed_at: Option<i64>,
}

/// What one trace wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestedTrace {
    pub question_id: String,
    pub episode_id: NodeId,
    pub tool_calls: usize,
}

/// Record `input` for `tenant`, inside the caller's transaction (the Cypher
/// statement's, or a `PersistedWriter::write` body). Inputs are checked
/// before anything is written.
pub fn ingest_trace_in(
    store: &mut GraphStore,
    tenant: &str,
    input: &TraceInput,
    now: i64,
) -> Result<IngestedTrace, String> {
    let session = input.scope.session_id.as_deref().unwrap_or("").trim();
    if session.is_empty() {
        return Err(
            "scope.session_id is required: the trace's episode belongs to a session".into(),
        );
    }
    if input.question.trim().is_empty() {
        return Err("the trace's question must not be empty".into());
    }
    if input.calls.is_empty() {
        return Err("a trace needs at least one tool call".into());
    }
    if input.calls.iter().any(|c| c.tool.trim().is_empty()) {
        return Err("a tool call's tool name must not be empty".into());
    }
    if input.reward.is_some_and(|r| !(0.0..=1.0).contains(&r)) {
        return Err("the trace's reward must be between 0 and 1".into());
    }

    let question_id = PlanExecutor::question_id(&input.question);
    let records: Vec<ToolCallRecord> = input
        .calls
        .iter()
        .map(|c| ToolCallRecord {
            tool: c.tool.trim().to_owned(),
            args: serde_json::Value::Null,
            latency_ms: c.latency_ms,
            token_cost: c.token_cost,
            hit_rate: 0.0,
            result: None,
            error: c.error.clone(),
        })
        .collect();
    let tools: Vec<String> = records.iter().map(|r| r.tool.clone()).collect();
    let outcome = input
        .outcome
        .as_deref()
        .map(str::trim)
        .filter(|o| !o.is_empty());
    let failed = records.iter().filter(|r| r.error.is_some()).count();
    let content = format!(
        "{} Tools: {}. {}",
        input.question.trim(),
        tools.join(", "),
        match (outcome, failed) {
            (Some(o), _) => format!("Outcome: {o}."),
            (None, 0) => "Every call succeeded.".to_owned(),
            (None, n) => format!("{n} of {} calls failed.", records.len()),
        }
    );

    // The episode first: its checks (visibility needs its key) can still
    // refuse, and nothing has been written yet.
    let remembered = remember_in(
        store,
        tenant,
        &RememberInput {
            episode: EpisodeInput {
                session_id: session.to_owned(),
                content,
                agent_id: input.scope.agent_id.clone(),
                user_id: input.scope.user_id.clone(),
                namespace: input.scope.namespace.clone(),
                visibility: input.visibility,
                observed_at: input.observed_at,
                task: Some(input.question.trim().to_owned()),
                tools,
                reward: input.reward,
                latency_ms: Some(records.iter().map(|r| r.latency_ms as f64).sum()),
            },
            entities: Vec::new(),
            relations: Vec::new(),
            embedding: None,
        },
        now,
    )?;
    // One external run is one trace, as one of the engine's own runs is: a
    // fresh id per call, the same shape `AgentExecutor` gives its telemetry.
    let trace_id = uuid::Uuid::new_v4().simple().to_string();
    write_telemetry(
        store,
        tenant,
        &question_id,
        &trace_id,
        input.question.trim(),
        &records,
        now,
    )?;
    Ok(IngestedTrace {
        question_id,
        episode_id: remembered.episode_id,
        tool_calls: records.len(),
    })
}

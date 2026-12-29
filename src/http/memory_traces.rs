//! `POST /api/memory/traces` (#2133, Smriti Phase 5): an external agent's tool
//! trajectory over HTTP, the same write as `CALL agent.memory.ingest_trace`.
//!
//! An orchestrator that ran its tools outside the engine posts what it asked,
//! each call in order and how well it went. It becomes `USED_TOOL` telemetry
//! and an episode in the caller's session, so the teleprompter can select it
//! as a demonstration and `consolidate` can distil it, as for the engine's own
//! runs.
//!
//! Its own module rather than beside `/api/memory/context` (#2799), so that
//! neither PR waits on the other; the two can share one module once both are
//! on `dev`.

use axum::extract::{Extension, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::json;

use super::handler::reject_foreign_graph;
use super::server::{AppState, Subject};
use crate::agent::smriti::{self, MemoryScope, Visibility};
use crate::agent::trace::{self, TraceCall, TraceInput};

fn default_graph() -> String {
    "default".into()
}

fn refused(status: StatusCode, error: impl Into<String>) -> Response {
    (status, Json(json!({ "error": error.into() }))).into_response()
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub agent_id: Option<String>,
    pub session_id: Option<String>,
    pub user_id: Option<String>,
    pub namespace: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceCallBody {
    pub tool: String,
    #[serde(default)]
    pub latency_ms: u64,
    #[serde(default)]
    pub token_cost: u64,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceRequest {
    #[serde(default = "default_graph")]
    pub graph: String,
    pub scope: Scope,
    pub question: String,
    pub calls: Vec<TraceCallBody>,
    #[serde(default)]
    pub reward: Option<f64>,
    #[serde(default)]
    pub outcome: Option<String>,
    #[serde(default)]
    pub observed_at: Option<i64>,
    #[serde(default)]
    pub visibility: Option<String>,
}

/// `POST /api/memory/traces`.
pub async fn traces_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Json(req): Json<TraceRequest>,
) -> Response {
    if let Some(Extension(Subject(user))) = &subject {
        if let Err(e) = user.authorize_graph(&req.graph) {
            return refused(StatusCode::FORBIDDEN, e);
        }
    }
    if let Some(r) = reject_foreign_graph(&req.graph) {
        return r;
    }
    let visibility = match req.visibility.as_deref().map(Visibility::parse).transpose() {
        Ok(v) => v,
        Err(e) => return refused(StatusCode::BAD_REQUEST, e),
    };
    let s = req.scope;
    let input = TraceInput {
        scope: MemoryScope {
            agent_id: s.agent_id,
            session_id: s.session_id,
            user_id: s.user_id,
            namespace: s.namespace,
        },
        visibility,
        question: req.question,
        calls: req
            .calls
            .into_iter()
            .map(|c| TraceCall {
                tool: c.tool,
                latency_ms: c.latency_ms,
                token_cost: c.token_cost,
                error: c.error,
            })
            .collect(),
        reward: req.reward,
        outcome: req.outcome,
        observed_at: req.observed_at,
    };
    let tenant = req.graph.clone();
    let done = state
        .try_mutate(&req.graph, |store| {
            trace::ingest_trace_in(store, &tenant, &input, smriti::now_millis())
        })
        .await;
    match done {
        Ok(Ok(t)) => Json(json!({
            "question_id": t.question_id,
            "episode_id": t.episode_id.as_u64(),
            "tool_calls": t.tool_calls,
        }))
        .into_response(),
        Ok(Err(e)) => refused(StatusCode::BAD_REQUEST, e),
        // Applied in memory but not on disk: not acknowledged (#2770).
        Err((_, e)) => refused(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the trace did not reach disk: {e}"),
        ),
    }
}

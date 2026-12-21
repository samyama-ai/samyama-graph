//! The external agent memory gateway over HTTP (#2133, Smriti Phase 5).
//!
//! | Route | Does |
//! |---|---|
//! | `POST /api/memory/messages` | extract memory from raw turns with the tenant's model, then `remember` it |
//! | `POST /api/memory/context` | `compile_context`: facts, procedures and recent turns within a token budget |
//! | `POST /api/memory/traces` | `ingest_trace`: an external tool trajectory, as telemetry and an episode |
//!
//! Each body carries the caller's `scope` (`agent_id`, `session_id`,
//! `user_id`, `namespace`) and an optional `graph`; a graph this build does not
//! serve is refused as on `/api/query`. Writes run in `AppState::mutate`, one
//! transaction per request. `GET /api/memory`, the memory-usage report, is a
//! different route and is unchanged.

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::json;

use super::handler::reject_foreign_graph;
use super::server::AppState;
use crate::agent::context::{self, ContextQuery};
use crate::agent::ingest::{self, Message};
use crate::agent::smriti::{self, MemoryScope, Visibility};
use crate::agent::trace::{self, TraceCall, TraceInput};

fn default_graph() -> String {
    "default".into()
}

#[derive(Debug, Default, Deserialize)]
pub struct Scope {
    pub agent_id: Option<String>,
    pub session_id: Option<String>,
    pub user_id: Option<String>,
    pub namespace: Option<String>,
}

impl From<Scope> for MemoryScope {
    fn from(s: Scope) -> Self {
        MemoryScope {
            agent_id: s.agent_id,
            session_id: s.session_id,
            user_id: s.user_id,
            namespace: s.namespace,
        }
    }
}

fn refused(error: impl Into<String>) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": error.into() })),
    )
        .into_response()
}

fn visibility(v: Option<&str>) -> Result<Option<Visibility>, Response> {
    v.map(Visibility::parse).transpose().map_err(refused)
}

#[derive(Debug, Deserialize)]
pub struct MessagesRequest {
    #[serde(default = "default_graph")]
    pub graph: String,
    pub scope: Scope,
    pub messages: Vec<Message>,
    #[serde(default)]
    pub visibility: Option<String>,
}

/// `POST /api/memory/messages`.
pub async fn messages_handler(
    State(state): State<AppState>,
    Json(req): Json<MessagesRequest>,
) -> Response {
    if let Some(r) = reject_foreign_graph(&req.graph) {
        return r;
    }
    let visibility = match visibility(req.visibility.as_deref()) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let scope: MemoryScope = req.scope.into();
    if let Err(e) = ingest::validate(&scope, &req.messages) {
        return refused(e);
    }
    let config = match state.tenant_manager.as_ref() {
        Some(tm) => crate::nlq::config_for_tenant(tm, &req.graph),
        None => crate::nlq::config_from_env(),
    };
    let client = match config
        .and_then(|c| crate::nlq::client::NLQClient::new(&c).map_err(|e| e.to_string()))
    {
        Ok(c) => c,
        Err(e) => return refused(format!("no model to extract with: {e}")),
    };
    // The model is asked before the store is locked: extraction is the slow part.
    let extraction = match ingest::extract(&client, &req.messages).await {
        Ok(x) => x,
        Err(e) => return (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    };
    let entities = extraction.entities.len();
    let input = ingest::remember_input(&scope, visibility, &req.messages, extraction);
    let tenant = req.graph.clone();
    let done = state
        .mutate(&req.graph, |store| {
            smriti::remember_in(store, &tenant, &input, smriti::now_millis())
        })
        .await;
    match done {
        Ok(r) => Json(json!({
            "episode_id": r.episode_id.as_u64(),
            "extracted_entities": entities,
            "upserted_facts": r.fact_ids.iter().map(|i| i.as_u64()).collect::<Vec<_>>(),
            "superseded_facts": r.superseded.iter().map(|i| i.as_u64()).collect::<Vec<_>>(),
        }))
        .into_response(),
        Err(e) => refused(e),
    }
}

#[derive(Debug, Deserialize)]
pub struct ContextRequest {
    #[serde(default = "default_graph")]
    pub graph: String,
    pub scope: Scope,
    #[serde(default)]
    pub query_text: String,
    pub token_budget: usize,
}

/// `POST /api/memory/context`.
pub async fn context_handler(
    State(state): State<AppState>,
    Json(req): Json<ContextRequest>,
) -> Response {
    if let Some(r) = reject_foreign_graph(&req.graph) {
        return r;
    }
    let query = ContextQuery {
        scope: req.scope.into(),
        text: req.query_text,
        token_budget: req.token_budget,
    };
    let store = crate::store_lock::read(&state.store).await;
    match context::compile_context(&store, &query) {
        Ok(c) => {
            let ids = |v: &[crate::graph::NodeId]| v.iter().map(|i| i.as_u64()).collect::<Vec<_>>();
            Json(json!({
                "context_markdown": c.markdown,
                "facts_used": ids(&c.facts_used),
                "procedural_rules_used": ids(&c.rules_used),
                "episodes_used": ids(&c.episodes_used),
                "token_count": c.token_count,
                "provenance_envelope": {
                    "left_out": c.left_out,
                    "token_estimate": format!("{} characters per token", context::CHARS_PER_TOKEN),
                },
            }))
            .into_response()
        }
        Err(e) => refused(e),
    }
}

#[derive(Debug, Deserialize)]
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
    Json(req): Json<TraceRequest>,
) -> Response {
    if let Some(r) = reject_foreign_graph(&req.graph) {
        return r;
    }
    let visibility = match visibility(req.visibility.as_deref()) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let input = TraceInput {
        scope: req.scope.into(),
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
        .mutate(&req.graph, |store| {
            trace::ingest_trace_in(store, &tenant, &input, smriti::now_millis())
        })
        .await;
    match done {
        Ok(t) => Json(json!({
            "question_id": t.question_id,
            "episode_id": t.episode_id.as_u64(),
            "tool_calls": t.tool_calls,
        }))
        .into_response(),
        Err(e) => refused(e),
    }
}

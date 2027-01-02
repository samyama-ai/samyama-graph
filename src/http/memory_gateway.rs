//! The external agent memory gateway over HTTP (#2133, Smriti Phase 5).
//!
//! | Route | Does |
//! |---|---|
//! | `POST /api/memory/context` | `compile_context`: facts, procedures and recent turns within a token budget |
//! | `POST /api/memory/messages` | extract memory from raw turns with the tenant's model, then `remember` it |
//!
//! `context` is the same call as `CALL agent.memory.compile_context`, for an
//! agent that speaks HTTP rather than Cypher. `messages` has no Cypher form:
//! it waits on a model call, which a statement transaction cannot (see
//! `agent::ingest`). The body carries the caller's `scope`
//! (`agent_id`, `session_id`, `user_id`, `namespace`) and an optional `graph`.
//! A credential bound to another tenant is refused, and a graph this build
//! does not serve is refused as on `/api/query`. `GET /api/memory`, the
//! memory-usage report, is a different route and is unchanged.

use axum::extract::{Extension, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::json;

use super::handler::reject_foreign_graph;
use super::server::{AppState, Subject};
use crate::agent::context::{self, ContextQuery};
use crate::agent::ingest::{self, Message};
use crate::agent::smriti::{self, MemoryScope, Visibility};

fn default_graph() -> String {
    "default".into()
}

/// Who is asking, as `agent.memory.*` takes it.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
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

/// A count, written as `57` or `57.0`: JSON Schema calls both an integer, so
/// the spec cannot refuse the second and the server must take it.
pub(crate) fn whole_number<'de, D: serde::Deserializer<'de>>(d: D) -> Result<usize, D::Error> {
    let n = serde_json::Number::deserialize(d)?;
    n.as_u64()
        .or_else(|| {
            // Exact below 2^53, the spec's maximum.
            n.as_f64()
                .filter(|f| f.fract() == 0.0 && (0.0..9_007_199_254_740_992.0).contains(f))
                .map(|f| f as u64)
        })
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| serde::de::Error::custom(format!("expected a whole number, got {n}")))
}

fn refused(status: StatusCode, error: impl Into<String>) -> Response {
    (status, Json(json!({ "error": error.into() }))).into_response()
}

/// The tenant and graph checks every memory route makes first.
fn check_graph(subject: &Option<Extension<Subject>>, graph: &str) -> Option<Response> {
    if let Some(Extension(Subject(user))) = subject {
        if let Err(e) = user.authorize_graph(graph) {
            return Some(refused(StatusCode::FORBIDDEN, e));
        }
    }
    reject_foreign_graph(graph)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextRequest {
    #[serde(default = "default_graph")]
    pub graph: String,
    pub scope: Scope,
    #[serde(default)]
    pub query_text: String,
    #[serde(deserialize_with = "whole_number")]
    pub token_budget: usize,
}

/// `POST /api/memory/context`.
pub async fn context_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Json(req): Json<ContextRequest>,
) -> Response {
    if let Some(r) = check_graph(&subject, &req.graph) {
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
                    "token_estimate": "4 characters per token",
                },
            }))
            .into_response()
        }
        Err(e) => refused(StatusCode::BAD_REQUEST, e),
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagesRequest {
    #[serde(default = "default_graph")]
    pub graph: String,
    pub scope: Scope,
    pub messages: Vec<Message>,
    /// `private`, `session`, `user` or `shared`; `remember`'s default when absent.
    #[serde(default)]
    pub visibility: Option<String>,
}

/// `POST /api/memory/messages`.
pub async fn messages_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Json(req): Json<MessagesRequest>,
) -> Response {
    if let Some(r) = check_graph(&subject, &req.graph) {
        return r;
    }
    let visibility = match req.visibility.as_deref().map(Visibility::parse).transpose() {
        Ok(v) => v,
        Err(e) => return refused(StatusCode::BAD_REQUEST, e),
    };
    let scope: MemoryScope = req.scope.into();
    if let Err(e) = ingest::validate(&scope, &req.messages) {
        return refused(StatusCode::BAD_REQUEST, e);
    }
    let config = match state.tenant_manager.as_ref() {
        Some(tm) => crate::nlq::config_for_tenant(tm, &req.graph),
        None => crate::nlq::config_from_env(),
    };
    let client = match config
        .and_then(|c| crate::nlq::client::NLQClient::new(&c).map_err(|e| e.to_string()))
    {
        Ok(c) => c,
        Err(e) => {
            return refused(
                StatusCode::BAD_REQUEST,
                format!("no model to extract with: {e}"),
            )
        }
    };
    // The model is asked before the store is locked: extraction is the slow part.
    let extraction = match ingest::extract(&client, &req.messages).await {
        Ok(x) => x,
        Err(e) => return refused(StatusCode::BAD_GATEWAY, e),
    };
    let entities = extraction.entities.len();
    let input = ingest::remember_input(&scope, visibility, &req.messages, extraction);
    let tenant = req.graph.clone();
    let done = state
        .try_mutate(&req.graph, |store| {
            smriti::remember_in(store, &tenant, &input, smriti::now_millis())
        })
        .await;
    let ids = |v: &[crate::graph::NodeId]| v.iter().map(|i| i.as_u64()).collect::<Vec<_>>();
    match done {
        Ok(Ok(r)) => Json(json!({
            "episode_id": r.episode_id.as_u64(),
            "extracted_entities": entities,
            "upserted_facts": ids(&r.fact_ids),
            "superseded_facts": ids(&r.superseded),
        }))
        .into_response(),
        Ok(Err(e)) => refused(StatusCode::BAD_REQUEST, e),
        // Applied in memory but not on disk: not acknowledged (#2770).
        Err((_, e)) => refused(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the memory did not reach disk: {e}"),
        ),
    }
}

//! A Mem0-compatible memory API on Samyama Smriti (#2134, Smriti Phase 6).
//!
//! A client already written against Mem0's REST contract switches to this
//! server by changing its base URL. The routes are Mem0's `v1` paths, each
//! with and without the trailing slash Mem0's own client sends:
//!
//! | Route | Does | Smriti |
//! |---|---|---|
//! | `POST /v1/memories/` | store the messages | `remember`, one episode per message |
//! | `POST /v1/memories/search/` | find memories | `recall` |
//! | `GET /v1/memories/` | list memories | the episodes, filtered |
//! | `GET /v1/memories/{id}/` | one memory | the episode |
//! | `DELETE /v1/memories/{id}/` | delete one memory | the episode is deleted |
//!
//! ## What is stored
//!
//! Each `user` or `assistant` message becomes one `AgentEpisode`, written by
//! [`smriti::remember_in`] -- the same body `CALL agent.memory.remember` runs
//! -- so a memory added here is recalled by Cypher too, under Smriti's own
//! scope rules. `system` messages are skipped, as Mem0 skips them.
//!
//! - `user_id` and `agent_id` are the episode's own scope keys.
//! - `run_id` is its `session_id`, and is also kept as `run_id`. Without one
//!   the session is `mem0:user:<user_id>`, or `mem0:agent:<agent_id>`.
//! - visibility is `user` when there is a `user_id`, else `session` when there
//!   is a `run_id`, else `private` to the agent -- so every Smriti reader that
//!   shares one of the keys the memory was written with can recall it.
//! - `metadata` is kept as the JSON text the client sent, so it comes back
//!   exactly as it was given; `role` is the message's role; `ingested_via` is
//!   `mem0`, which is what marks an episode as one of this API's memories.
//!
//! ## What differs from Mem0
//!
//! - **No LLM fact extraction.** Mem0 by default (`infer: true`) asks an LLM to
//!   distil facts from the conversation and to decide whether each one adds,
//!   updates or deletes an older memory. This server calls no model: every
//!   message is stored as it was said, which is what Mem0 does with
//!   `infer: false`. `infer` is accepted and ignored. Every event is `ADD`.
//! - **Search is lexical.** `recall` scores the share of the query's words a
//!   memory contains; no embedding is computed, so a paraphrase that shares no
//!   word with the memory does not find it.
//! - **Ids are node ids**, as decimal strings, not UUIDs.
//! - `filters` takes flat equality only: `user_id`, `agent_id` and `run_id`
//!   narrow the scope, any other key must equal that key of `metadata`.
//!
//! ## Scope
//!
//! `POST /v1/memories/`, search and the list need at least one of `user_id`,
//! `agent_id` and `run_id`, as Mem0 does (400 otherwise). Search and the list
//! return a memory only when every key the caller gave equals the memory's
//! own: user B's search never returns user A's memory. Only episodes written
//! here are returned or deleted; an episode written through Cypher, or any
//! other node, is not one of this API's memories and is a 404.
//!
//! Writes run inside [`AppState::try_mutate`], so they are journalled and
//! persisted like every other HTTP write, and as one transaction: a request
//! of several messages stores all of them or none. The OSS server serves one
//! graph, `default`; a credential bound to another tenant is refused.

use super::server::{AppState, Subject};
use crate::agent::smriti::{
    self, EpisodeInput, MemoryScope, RecallQuery, RememberInput, Visibility,
};
use crate::graph::{GraphStore, Label, NodeId, PropertyValue};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use serde::Deserialize;
use serde_json::{json, Map, Value};

/// The graph the OSS server serves.
const GRAPH: &str = "default";
/// What marks an episode as written through this API.
const INGESTED_VIA: &str = "mem0";
/// The longest `user_id`, `agent_id` or `run_id`, in characters.
const MAX_ID_CHARS: usize = 256;
/// How many memories search and the list return when not told, as Mem0.
const DEFAULT_LIMIT: usize = 100;

/// The routes, with Mem0's trailing slash and without.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/memories", get(list_memories).post(add_memories))
        .route("/v1/memories/", get(list_memories).post(add_memories))
        .route("/v1/memories/search", post(search_memories))
        .route("/v1/memories/search/", post(search_memories))
        .route("/v1/memories/:id", get(get_memory).delete(delete_memory))
        .route("/v1/memories/:id/", get(get_memory).delete(delete_memory))
}

/// Is this path the search route? Search only reads, so it needs only the
/// Read role while the other `POST` writes (`required_role`).
pub(crate) fn is_search_path(path: &str) -> bool {
    matches!(path, "/v1/memories/search" | "/v1/memories/search/")
}

fn error(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({ "error": message.into() }))).into_response()
}

fn not_found(id: &str) -> Response {
    error(StatusCode::NOT_FOUND, format!("memory {id} not found"))
}

/// The tenant binding other routes check (#1328): a credential bound to
/// another tenant may not reach this graph's memory.
fn refuse_tenant(subject: &Option<Extension<Subject>>) -> Option<Response> {
    let Some(Extension(Subject(user))) = subject else {
        return None;
    };
    user.authorize_graph(GRAPH)
        .err()
        .map(|e| error(StatusCode::FORBIDDEN, e))
}

// ------------------------------------------------------------------ scope --

/// The Mem0 identifiers a request gave: who the memory is for.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Ids {
    user_id: Option<String>,
    agent_id: Option<String>,
    run_id: Option<String>,
}

impl Ids {
    /// Each one given must hold something other than spaces and be at most
    /// [`MAX_ID_CHARS`]; at least one must be given.
    fn checked(self) -> Result<Self, String> {
        for (name, value) in [
            ("user_id", &self.user_id),
            ("agent_id", &self.agent_id),
            ("run_id", &self.run_id),
        ] {
            if let Some(v) = value {
                if v.trim().is_empty() {
                    return Err(format!("{name} must not be empty"));
                }
                if v.chars().count() > MAX_ID_CHARS {
                    return Err(format!("{name} must be at most {MAX_ID_CHARS} characters"));
                }
            }
        }
        if self.user_id.is_none() && self.agent_id.is_none() && self.run_id.is_none() {
            return Err("at least one of user_id, agent_id or run_id is required".into());
        }
        Ok(self)
    }

    /// Does the stored memory carry every identifier given here?
    fn matches(&self, store: &GraphStore, id: NodeId) -> bool {
        [
            ("user_id", &self.user_id),
            ("agent_id", &self.agent_id),
            ("run_id", &self.run_id),
        ]
        .into_iter()
        .all(|(key, want)| match want {
            None => true,
            Some(want) => string_property(store, id, key).as_deref() == Some(want.as_str()),
        })
    }
}

fn string_property(store: &GraphStore, id: NodeId, key: &str) -> Option<String> {
    match store.node_property(id, key) {
        Some(PropertyValue::String(s)) => Some(s),
        _ => None,
    }
}

/// Is `id` an episode this API wrote? Anything else -- a domain node, a fact,
/// an episode written through Cypher -- is not one of its memories.
fn is_memory(store: &GraphStore, id: NodeId) -> bool {
    store.get_node(id).is_some_and(|n| {
        n.labels
            .iter()
            .any(|l| l.as_str() == smriti::labels::EPISODE)
    }) && string_property(store, id, "ingested_via").as_deref() == Some(INGESTED_VIA)
}

/// The memory a path's id names, if it is one.
fn memory_id(store: &GraphStore, raw: &str) -> Option<NodeId> {
    let id = NodeId::new(raw.parse::<u64>().ok()?);
    is_memory(store, id).then_some(id)
}

fn iso(millis: Option<i64>) -> Value {
    millis
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|t| Value::String(t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)))
        .unwrap_or(Value::Null)
}

/// A memory in Mem0's shape.
fn memory_json(store: &GraphStore, id: NodeId) -> Value {
    let text = |key: &str| {
        string_property(store, id, key)
            .map(Value::String)
            .unwrap_or(Value::Null)
    };
    let created = match store.node_property(id, "created_at") {
        Some(PropertyValue::Integer(ms)) => Some(ms),
        _ => None,
    };
    let metadata = string_property(store, id, "metadata")
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .unwrap_or(Value::Null);
    json!({
        "id": id.as_u64().to_string(),
        "memory": string_property(store, id, "content").unwrap_or_default(),
        "metadata": metadata,
        "user_id": text("user_id"),
        "agent_id": text("agent_id"),
        "run_id": text("run_id"),
        "role": text("role"),
        "created_at": iso(created),
        // Nothing here updates a memory, so it was last changed when made.
        "updated_at": iso(created),
    })
}

// -------------------------------------------------------------------- add --

/// A message as Mem0 takes it. Content is text; a message without a role is
/// a user's.
#[derive(Deserialize)]
struct Message {
    #[serde(default)]
    role: Option<String>,
    content: String,
}

/// `messages` is a list of messages, or one string, which is a user message.
#[derive(Deserialize)]
#[serde(untagged)]
enum Messages {
    One(String),
    Many(Vec<Message>),
}

#[derive(Deserialize)]
struct AddRequest {
    messages: Messages,
    user_id: Option<String>,
    agent_id: Option<String>,
    run_id: Option<String>,
    metadata: Option<Map<String, Value>>,
    /// Mem0's switch for LLM fact extraction. Accepted so a client that sends
    /// it is not refused; this server never calls a model (see the module).
    #[serde(default)]
    #[allow(dead_code)]
    infer: Option<bool>,
}

async fn add_memories(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Json(req): Json<AddRequest>,
) -> Response {
    if let Some(refusal) = refuse_tenant(&subject) {
        return refusal;
    }
    let ids = match (Ids {
        user_id: req.user_id,
        agent_id: req.agent_id,
        run_id: req.run_id,
    })
    .checked()
    {
        Ok(ids) => ids,
        Err(e) => return error(StatusCode::BAD_REQUEST, e),
    };
    let messages: Vec<(String, String)> = match req.messages {
        Messages::One(content) => vec![("user".into(), content)],
        Messages::Many(list) => list
            .into_iter()
            .map(|m| (m.role.unwrap_or_else(|| "user".into()), m.content))
            .collect(),
    };
    // What Mem0 stores without inference: every message but the system's,
    // and none that says nothing.
    let messages: Vec<(String, String)> = messages
        .into_iter()
        .filter(|(role, content)| role != "system" && !content.trim().is_empty())
        .collect();
    let metadata = req.metadata.map(|m| Value::Object(m).to_string());
    if messages.is_empty() {
        return Json(json!({ "results": [] })).into_response();
    }
    if let Some(refusal) = state.writes_refused() {
        return error(StatusCode::SERVICE_UNAVAILABLE, refusal);
    }

    let session = match (&ids.run_id, &ids.user_id, &ids.agent_id) {
        (Some(run), _, _) => run.clone(),
        (None, Some(user), _) => format!("mem0:user:{user}"),
        (None, None, Some(agent)) => format!("mem0:agent:{agent}"),
        // `Ids::checked` refuses this already; answer rather than panic on a
        // request path (REL-12).
        (None, None, None) => {
            return error(StatusCode::BAD_REQUEST, "one of user_id, agent_id or run_id is required")
        }
    };
    let visibility = if ids.user_id.is_some() {
        Visibility::User
    } else if ids.run_id.is_some() {
        Visibility::Session
    } else {
        Visibility::Private
    };
    let now = smriti::now_millis();
    let outcome = state
        .try_mutate(GRAPH, |store| {
            store.atomically(|store| {
                let mut added = Vec::with_capacity(messages.len());
                for (role, content) in &messages {
                    let input = RememberInput {
                        episode: EpisodeInput {
                            session_id: session.clone(),
                            content: content.clone(),
                            agent_id: ids.agent_id.clone(),
                            user_id: ids.user_id.clone(),
                            visibility: Some(visibility),
                            ..EpisodeInput::default()
                        },
                        ..RememberInput::default()
                    };
                    let id = smriti::remember_in(store, GRAPH, &input, now)?.episode_id;
                    let mut extra = vec![
                        ("ingested_via", PropertyValue::String(INGESTED_VIA.into())),
                        ("role", PropertyValue::String(role.clone())),
                    ];
                    if let Some(run) = &ids.run_id {
                        extra.push(("run_id", PropertyValue::String(run.clone())));
                    }
                    if let Some(m) = &metadata {
                        extra.push(("metadata", PropertyValue::String(m.clone())));
                    }
                    for (key, value) in extra {
                        store
                            .set_node_property(GRAPH, id, key, value)
                            .map_err(|e| format!("could not store the memory's {key}: {e}"))?;
                    }
                    added.push(json!({
                        "id": id.as_u64().to_string(),
                        "memory": content,
                        "event": "ADD",
                        "role": role,
                    }));
                }
                Ok::<_, String>(added)
            })
        })
        .await;
    match outcome {
        Ok(Ok(added)) => Json(json!({ "results": added })).into_response(),
        Ok(Err(e)) => error(StatusCode::BAD_REQUEST, e),
        Err((_, e)) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the memory was not persisted: {e}"),
        ),
    }
}

// ----------------------------------------------------------------- search --

#[derive(Deserialize)]
struct SearchRequest {
    query: String,
    user_id: Option<String>,
    agent_id: Option<String>,
    run_id: Option<String>,
    filters: Option<Map<String, Value>>,
    limit: Option<i64>,
    /// Mem0 platform's name for `limit`; `limit` wins when both are sent.
    top_k: Option<i64>,
}

async fn search_memories(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Json(req): Json<SearchRequest>,
) -> Response {
    if let Some(refusal) = refuse_tenant(&subject) {
        return refusal;
    }
    let limit = match req.limit.or(req.top_k) {
        None => DEFAULT_LIMIT,
        Some(n) if (1..=smriti::MAX_K as i64).contains(&n) => n as usize,
        Some(n) => {
            return error(
                StatusCode::BAD_REQUEST,
                format!("limit must be between 1 and {}, got {n}", smriti::MAX_K),
            )
        }
    };
    // `filters` may carry the identifiers too (Mem0's v2 style). Both are
    // conditions on the memory, so a filter that disagrees with the
    // top-level value matches nothing rather than overriding it.
    let mut metadata_filters: Vec<(String, Value)> = Vec::new();
    let mut extra = Ids::default();
    for (key, value) in req.filters.unwrap_or_default() {
        if value.is_object() || value.is_array() {
            return error(
                StatusCode::BAD_REQUEST,
                format!("filter `{key}`: only flat equality filters are supported"),
            );
        }
        let slot = match key.as_str() {
            "user_id" => &mut extra.user_id,
            "agent_id" => &mut extra.agent_id,
            "run_id" => &mut extra.run_id,
            _ => {
                metadata_filters.push((key, value));
                continue;
            }
        };
        match value {
            Value::String(s) => *slot = Some(s),
            other => {
                return error(
                    StatusCode::BAD_REQUEST,
                    format!("filter `{key}` must be a string, got {other}"),
                )
            }
        }
    }
    let given = Ids {
        user_id: req.user_id.or(extra.user_id.clone()),
        agent_id: req.agent_id.or(extra.agent_id.clone()),
        run_id: req.run_id.or(extra.run_id.clone()),
    };
    let ids = match given.checked() {
        Ok(ids) => ids,
        Err(e) => return error(StatusCode::BAD_REQUEST, e),
    };

    let store = crate::store_lock::read(&state.store).await;
    // Smriti's own scope for the reader, then Mem0's: every identifier given
    // must be the memory's.
    let query = RecallQuery {
        text: Some(req.query),
        sessions: ids.run_id.clone().map(|r| vec![r]),
        k: smriti::MAX_K,
        max_hops: 0,
        include_consolidated: true,
        scope: Some(MemoryScope {
            agent_id: ids.agent_id.clone(),
            session_id: ids.run_id.clone(),
            user_id: ids.user_id.clone(),
            namespace: None,
        }),
        ..RecallQuery::default()
    };
    // A query with no word to match on finds nothing, rather than failing.
    let hits = smriti::recall(&store, &query).unwrap_or_default();
    let metadata_matches = |id: NodeId| {
        if metadata_filters.is_empty() {
            return true;
        }
        let stored = string_property(&store, id, "metadata")
            .and_then(|s| serde_json::from_str::<Value>(&s).ok())
            .unwrap_or(Value::Null);
        metadata_filters
            .iter()
            .all(|(k, v)| stored.get(k) == Some(v))
    };
    let results: Vec<Value> = hits
        .into_iter()
        .filter(|hit| is_memory(&store, hit.node_id))
        .filter(|hit| ids.matches(&store, hit.node_id) && extra.matches(&store, hit.node_id))
        .filter(|hit| metadata_matches(hit.node_id))
        .take(limit)
        .map(|hit| {
            let mut m = memory_json(&store, hit.node_id);
            m["score"] = json!(hit.score);
            m
        })
        .collect();
    Json(json!({ "results": results })).into_response()
}

// ------------------------------------------------------------- list / get --

#[derive(Deserialize)]
struct ListParams {
    user_id: Option<String>,
    agent_id: Option<String>,
    run_id: Option<String>,
    limit: Option<i64>,
}

async fn list_memories(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Query(params): Query<ListParams>,
) -> Response {
    if let Some(refusal) = refuse_tenant(&subject) {
        return refusal;
    }
    let limit = match params.limit {
        None => DEFAULT_LIMIT,
        Some(n) if (1..=smriti::MAX_K as i64).contains(&n) => n as usize,
        Some(n) => {
            return error(
                StatusCode::BAD_REQUEST,
                format!("limit must be between 1 and {}, got {n}", smriti::MAX_K),
            )
        }
    };
    let ids = match (Ids {
        user_id: params.user_id,
        agent_id: params.agent_id,
        run_id: params.run_id,
    })
    .checked()
    {
        Ok(ids) => ids,
        Err(e) => return error(StatusCode::BAD_REQUEST, e),
    };
    let store = crate::store_lock::read(&state.store).await;
    let mut found: Vec<(i64, NodeId)> = store
        .nodes_with_label(&Label::new(smriti::labels::EPISODE))
        .map(|set| {
            set.iter()
                .filter(|&id| is_memory(&store, id) && ids.matches(&store, id))
                .map(|id| {
                    let at = match store.node_property(id, "created_at") {
                        Some(PropertyValue::Integer(ms)) => ms,
                        _ => 0,
                    };
                    (at, id)
                })
                .collect()
        })
        .unwrap_or_default();
    // Newest first.
    found.sort_by(|a, b| b.cmp(a));
    let results: Vec<Value> = found
        .into_iter()
        .take(limit)
        .map(|(_, id)| memory_json(&store, id))
        .collect();
    Json(json!({ "results": results })).into_response()
}

async fn get_memory(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Path(id): Path<String>,
) -> Response {
    if let Some(refusal) = refuse_tenant(&subject) {
        return refusal;
    }
    let store = crate::store_lock::read(&state.store).await;
    match memory_id(&store, &id) {
        Some(node) => Json(memory_json(&store, node)).into_response(),
        None => not_found(&id),
    }
}

// ----------------------------------------------------------------- delete --

async fn delete_memory(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Path(id): Path<String>,
) -> Response {
    if let Some(refusal) = refuse_tenant(&subject) {
        return refusal;
    }
    if let Some(refusal) = state.writes_refused() {
        return error(StatusCode::SERVICE_UNAVAILABLE, refusal);
    }
    // Checked and deleted under one lock, so the node deleted is the memory
    // that was checked.
    let outcome = state
        .try_mutate(GRAPH, |store| {
            let Some(node) = memory_id(store, &id) else {
                return Ok(false);
            };
            store
                .atomically(|store| store.delete_node(GRAPH, node).map(|_| ()))
                .map(|()| true)
                .map_err(|e| e.to_string())
        })
        .await;
    match outcome {
        Ok(Ok(true)) => Json(json!({ "message": "Memory deleted successfully" })).into_response(),
        Ok(Ok(false)) => not_found(&id),
        Ok(Err(e)) => error(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err((_, e)) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the deletion was not persisted: {e}"),
        ),
    }
}

#[cfg(test)]
#[path = "mem0_tests.rs"]
mod tests;

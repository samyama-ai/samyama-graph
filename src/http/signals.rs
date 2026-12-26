//! HTTP telemetry ingestion and coalesced change-feed delta endpoints (`NDS-03b`, #2646).
//!
//! - `POST /api/signals/ingest`: high-throughput batch ingestion accepting either
//!   `application/json` (`{ "graph": "default", "signals": [...], "kinematics": [...] }`)
//!   or streaming `application/x-ndjson` (one signal or kinematic tick JSON object per line).
//! - `GET /api/signals/delta?since_seq=<n>[&graph=default]`: coalesced dirty-entity
//!   delta frame for real-time overlay consumers (`VIS-14`).

use std::collections::HashMap;

use axum::body::Bytes;
use axum::extract::{Extension, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::json;

use crate::graph::signals::{KinematicTickInput, SignalTickInput};
use crate::http::server::{AppState, Subject};

fn json_error(status: StatusCode, message: impl Into<String>) -> Response {
    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({ "error": message.into() })),
    )
        .into_response()
}

fn check_graph_and_auth(
    graph: &str,
    subject: &Option<Extension<Subject>>,
    is_write: bool,
) -> Result<(), Response> {
    if let Some(Extension(Subject(user))) = subject {
        if let Err(e) = user.authorize_statement(graph, Ok::<bool, ()>(is_write)) {
            return Err(json_error(StatusCode::FORBIDDEN, e));
        }
    }
    if graph != "default" {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            format!(
                "this build serves a single graph ('default'); graph '{}' does not exist",
                graph
            ),
        ));
    }
    Ok(())
}

#[derive(Debug, Default, Deserialize)]
struct IngestJsonBody {
    #[serde(default = "default_graph")]
    graph: String,
    #[serde(default)]
    signals: Vec<SignalTickInput>,
    #[serde(default)]
    kinematics: Vec<KinematicTickInput>,
}

fn default_graph() -> String {
    "default".to_string()
}

/// `POST /api/signals/ingest`
pub async fn ingest_signals_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Query(query_params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_ascii_lowercase();

    if content_type.contains("ndjson") || content_type.contains("jsonl") {
        let graph = query_params
            .get("graph")
            .map(String::as_str)
            .unwrap_or("default");
        if let Err(resp) = check_graph_and_auth(graph, &subject, true) {
            return resp;
        }
        let text = match std::str::from_utf8(&body) {
            Ok(t) => t,
            Err(e) => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    format!("NDJSON body is not valid UTF-8: {e}"),
                )
            }
        };
        let store = crate::store_lock::read(&state.store).await;
        match store.signals.ingest_ndjson(text) {
            Ok(report) => (StatusCode::OK, Json(json!(report))).into_response(),
            Err(e) => json_error(StatusCode::BAD_REQUEST, e),
        }
    } else {
        let req: IngestJsonBody = match serde_json::from_slice(&body) {
            Ok(parsed) => parsed,
            Err(e) => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    format!("invalid JSON signal ingest payload: {e}"),
                )
            }
        };
        if let Err(resp) = check_graph_and_auth(&req.graph, &subject, true) {
            return resp;
        }
        let store = crate::store_lock::read(&state.store).await;
        match store.signals.ingest_batch(&req.signals, &req.kinematics) {
            Ok(report) => (StatusCode::OK, Json(json!(report))).into_response(),
            Err(e) => json_error(StatusCode::BAD_REQUEST, e),
        }
    }
}

/// `GET /api/signals/delta?since_seq=<u64>[&graph=default]`
pub async fn delta_signals_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let graph = params
        .get("graph")
        .map(String::as_str)
        .unwrap_or("default");
    if let Err(resp) = check_graph_and_auth(graph, &subject, false) {
        return resp;
    }
    let since_seq = match params.get("since_seq") {
        None => 0_u64,
        Some(raw) => match raw.parse::<u64>() {
            Ok(v) => v,
            Err(_) => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    format!("`since_seq` must be a non-negative integer, got {raw:?}"),
                )
            }
        },
    };
    let store = crate::store_lock::read(&state.store).await;
    let frame = store.signals.drain_delta_frame(since_seq);
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!(frame)),
    )
        .into_response()
}

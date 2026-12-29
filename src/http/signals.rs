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

use crate::graph::signals::{
    KinematicTickInput, SignalIngestError, SignalOverlayStore, SignalScalar, SignalTickInput,
};
use crate::http::server::{AppState, Subject};

const MAX_JS_SAFE_INT_U64: u64 = 9_007_199_254_740_991;
const MAX_BATCH_ITEMS: usize = 10_000;

fn json_error(status: StatusCode, message: impl Into<String>) -> Response {
    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({ "error": message.into() })),
    )
        .into_response()
}

#[allow(clippy::result_large_err)]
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

fn default_graph() -> String {
    "default".to_string()
}

fn default_entity_type() -> String {
    "node".to_string()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HttpSignalTick {
    #[serde(default = "default_entity_type")]
    entity_type: String,
    #[serde(deserialize_with = "crate::graph::signals::json_u64")]
    entity_id: u64,
    channel: String,
    #[serde(deserialize_with = "crate::graph::signals::json_i64")]
    timestamp_ms: i64,
    value: SignalScalar,
}

impl HttpSignalTick {
    fn into_core(self) -> Result<SignalTickInput, String> {
        if self.entity_type != "node" && self.entity_type != "edge" {
            return Err(format!(
                "invalid signal entity_type {:?}: expected \"node\" or \"edge\"",
                self.entity_type
            ));
        }
        Ok(SignalTickInput {
            entity_type: self.entity_type,
            entity_id: self.entity_id,
            channel: self.channel,
            timestamp_ms: self.timestamp_ms,
            value: self.value,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HttpKinematicTick {
    #[serde(deserialize_with = "crate::graph::signals::json_u64")]
    entity_id: u64,
    #[serde(deserialize_with = "crate::graph::signals::json_u64")]
    carrier_edge_id: u64,
    progress_alpha: f32,
    #[serde(default)]
    velocity: f32,
    #[serde(default)]
    heading_deg: f32,
    #[serde(deserialize_with = "crate::graph::signals::json_i64")]
    updated_at_ms: i64,
}

impl HttpKinematicTick {
    fn into_core(self) -> KinematicTickInput {
        KinematicTickInput {
            entity_id: self.entity_id,
            carrier_edge_id: self.carrier_edge_id,
            progress_alpha: self.progress_alpha,
            velocity: self.velocity,
            heading_deg: self.heading_deg,
            updated_at_ms: self.updated_at_ms,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct IngestJsonBody {
    #[serde(default = "default_graph")]
    graph: String,
    #[serde(default)]
    signals: Vec<JsonObject>,
    #[serde(default)]
    kinematics: Vec<JsonObject>,
}

/// Read as an object first: serde also fills a struct from an array, so `[]`
/// passed for a request with nothing in it.
type JsonObject = serde_json::Map<String, serde_json::Value>;

fn from_object<T: serde::de::DeserializeOwned>(object: JsonObject) -> Result<T, String> {
    serde_json::from_value(serde_json::Value::Object(object))
        .map_err(|e| format!("invalid JSON signal ingest payload: {e}"))
}

async fn store_batch(
    state: &AppState,
    signals: &[SignalTickInput],
    kinematics: &[KinematicTickInput],
) -> Response {
    let store = crate::store_lock::read(&state.store).await;
    match store.ingest_signals(signals, kinematics) {
        Ok(report) => (StatusCode::OK, Json(json!(report))).into_response(),
        Err(e @ SignalIngestError::Invalid(_)) => json_error(StatusCode::BAD_REQUEST, e.to_string()),
        Err(e @ SignalIngestError::NotFound(_)) => json_error(StatusCode::NOT_FOUND, e.to_string()),
    }
}

/// `POST /api/signals/ingest`
pub async fn ingest_signals_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Query(query_params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let raw_ct = match headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()) {
        Some(v) => v,
        None => {
            return json_error(
                StatusCode::BAD_REQUEST,
                "missing Content-Type header: expected application/json or application/x-ndjson",
            )
        }
    };
    let media_type = raw_ct
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();

    if matches!(
        media_type.as_str(),
        "application/x-ndjson" | "application/jsonl" | "application/jsonlines"
    ) {
        for key in query_params.keys() {
            if key != "graph" {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    format!("unknown query parameter {key:?}"),
                );
            }
        }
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
        if text.trim().is_empty() {
            return json_error(StatusCode::BAD_REQUEST, "NDJSON body must not be empty");
        }
        match SignalOverlayStore::parse_ndjson(text, MAX_BATCH_ITEMS) {
            Ok((signals, kinematics)) => store_batch(&state, &signals, &kinematics).await,
            Err(e) => json_error(StatusCode::BAD_REQUEST, e),
        }
    } else if media_type == "application/json" {
        if !query_params.is_empty() {
            return json_error(
                StatusCode::BAD_REQUEST,
                "unexpected query parameters on application/json POST /api/signals/ingest",
            );
        }
        let parsed = serde_json::from_slice::<JsonObject>(&body)
            .map_err(|e| format!("invalid JSON signal ingest payload: {e}"))
            .and_then(from_object::<IngestJsonBody>);
        let req = match parsed {
            Ok(parsed) => parsed,
            Err(e) => return json_error(StatusCode::BAD_REQUEST, e),
        };
        if req.signals.len() > MAX_BATCH_ITEMS || req.kinematics.len() > MAX_BATCH_ITEMS {
            return json_error(
                StatusCode::BAD_REQUEST,
                format!("batch exceeds maximum {MAX_BATCH_ITEMS} items"),
            );
        }
        if let Err(resp) = check_graph_and_auth(&req.graph, &subject, true) {
            return resp;
        }
        let mut signals = Vec::with_capacity(req.signals.len());
        for s in req.signals {
            match from_object::<HttpSignalTick>(s).and_then(HttpSignalTick::into_core) {
                Ok(tick) => signals.push(tick),
                Err(e) => return json_error(StatusCode::BAD_REQUEST, e),
            }
        }
        let mut kinematics = Vec::with_capacity(req.kinematics.len());
        for k in req.kinematics {
            match from_object::<HttpKinematicTick>(k) {
                Ok(tick) => kinematics.push(tick.into_core()),
                Err(e) => return json_error(StatusCode::BAD_REQUEST, e),
            }
        }
        store_batch(&state, &signals, &kinematics).await
    } else {
        json_error(
            StatusCode::BAD_REQUEST,
            format!(
                "unsupported Content-Type {raw_ct:?}: expected application/json or application/x-ndjson"
            ),
        )
    }
}

/// `GET /api/signals/delta?since_seq=<u64>[&graph=default]`
pub async fn delta_signals_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    for key in params.keys() {
        if key != "since_seq" && key != "graph" {
            return json_error(
                StatusCode::BAD_REQUEST,
                format!("unknown query parameter {key:?}"),
            );
        }
    }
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
            Ok(v) if v <= MAX_JS_SAFE_INT_U64 => v,
            _ => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "`since_seq` must be an integer in 0..={MAX_JS_SAFE_INT_U64}, got {raw:?}"
                    ),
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

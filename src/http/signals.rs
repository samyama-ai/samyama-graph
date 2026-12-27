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

use crate::graph::signals::{KinematicTickInput, SignalScalar, SignalTickInput};
use crate::http::server::{AppState, Subject};

const MAX_JS_SAFE_INT_U64: u64 = 9_007_199_254_740_991;
const MAX_JS_SAFE_INT_I64: i64 = 9_007_199_254_740_991;
const MAX_BATCH_ITEMS: usize = 10_000;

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

fn default_graph() -> String {
    "default".to_string()
}

fn default_entity_type() -> String {
    "node".to_string()
}

fn is_valid_channel(ch: &str) -> bool {
    !ch.is_empty()
        && ch.len() <= 128
        && ch
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | ':' | '-' | '/'))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HttpSignalTick {
    #[serde(default = "default_entity_type")]
    entity_type: String,
    entity_id: u64,
    channel: String,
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
        if self.entity_id > MAX_JS_SAFE_INT_U64 {
            return Err(format!(
                "signal entity_id {} exceeds maximum {}",
                self.entity_id, MAX_JS_SAFE_INT_U64
            ));
        }
        if !is_valid_channel(&self.channel) {
            return Err(format!(
                "invalid signal channel {:?}: expected 1..=128 ASCII [A-Za-z0-9_.:/-] chars",
                self.channel
            ));
        }
        if !(-MAX_JS_SAFE_INT_I64..=MAX_JS_SAFE_INT_I64).contains(&self.timestamp_ms) {
            return Err(format!(
                "signal timestamp_ms {} out of range",
                self.timestamp_ms
            ));
        }
        let vf = self.value.as_f64();
        if !self.value.is_finite() || !(-1_000_000_000_000.0..=1_000_000_000_000.0).contains(&vf) {
            return Err(format!("signal value {} out of range", vf));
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
    entity_id: u64,
    carrier_edge_id: u64,
    progress_alpha: f32,
    #[serde(default)]
    velocity: f32,
    #[serde(default)]
    heading_deg: f32,
    updated_at_ms: i64,
}

impl HttpKinematicTick {
    fn into_core(self) -> Result<KinematicTickInput, String> {
        if self.entity_id > MAX_JS_SAFE_INT_U64 || self.carrier_edge_id > MAX_JS_SAFE_INT_U64 {
            return Err("kinematic entity_id or carrier_edge_id exceeds maximum".to_string());
        }
        if !self.progress_alpha.is_finite() || !(0.0..=1.0).contains(&self.progress_alpha) {
            return Err(format!(
                "kinematic progress_alpha must lie in [0.0, 1.0], got {}",
                self.progress_alpha
            ));
        }
        if !self.velocity.is_finite() || !(-1_000_000.0..=1_000_000.0).contains(&self.velocity) {
            return Err(format!("kinematic velocity {} out of range", self.velocity));
        }
        if !self.heading_deg.is_finite() || !(-360.0..=360.0).contains(&self.heading_deg) {
            return Err(format!(
                "kinematic heading_deg {} out of range",
                self.heading_deg
            ));
        }
        if !(-MAX_JS_SAFE_INT_I64..=MAX_JS_SAFE_INT_I64).contains(&self.updated_at_ms) {
            return Err(format!(
                "kinematic updated_at_ms {} out of range",
                self.updated_at_ms
            ));
        }
        Ok(KinematicTickInput {
            entity_id: self.entity_id,
            carrier_edge_id: self.carrier_edge_id,
            progress_alpha: self.progress_alpha,
            velocity: self.velocity,
            heading_deg: self.heading_deg,
            updated_at_ms: self.updated_at_ms,
        })
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct IngestJsonBody {
    #[serde(default = "default_graph")]
    graph: String,
    #[serde(default)]
    signals: Vec<HttpSignalTick>,
    #[serde(default)]
    kinematics: Vec<HttpKinematicTick>,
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
        let store = crate::store_lock::read(&state.store).await;
        match store.signals.ingest_ndjson(text) {
            Ok(report) => (StatusCode::OK, Json(json!(report))).into_response(),
            Err(e) => json_error(StatusCode::BAD_REQUEST, e),
        }
    } else if media_type == "application/json" {
        if !query_params.is_empty() {
            return json_error(
                StatusCode::BAD_REQUEST,
                "unexpected query parameters on application/json POST /api/signals/ingest",
            );
        }
        let req: IngestJsonBody = match serde_json::from_slice(&body) {
            Ok(parsed) => parsed,
            Err(e) => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    format!("invalid JSON signal ingest payload: {e}"),
                )
            }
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
            match s.into_core() {
                Ok(tick) => signals.push(tick),
                Err(e) => return json_error(StatusCode::BAD_REQUEST, e),
            }
        }
        let mut kinematics = Vec::with_capacity(req.kinematics.len());
        for k in req.kinematics {
            match k.into_core() {
                Ok(tick) => kinematics.push(tick),
                Err(e) => return json_error(StatusCode::BAD_REQUEST, e),
            }
        }
        let store = crate::store_lock::read(&state.store).await;
        match store.signals.ingest_batch(&signals, &kinematics) {
            Ok(report) => (StatusCode::OK, Json(json!(report))).into_response(),
            Err(e) => json_error(StatusCode::BAD_REQUEST, e),
        }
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

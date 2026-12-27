//! HTTP endpoints for the Biomedical Evidence Layer (`#1280`, `#1286`):
//! - `POST /api/evidence/query` (`Role::Read`): executes a read-only Cypher query and
//!   returns structured multi-hop `paths`, `relationship_evidence`, deduplicated
//!   canonical `PMID` / `NCT` / `Reactome` / `ChEMBL` `sources`, and license compliance.
//! - `GET /api/evidence/compliance` (`Role::Read`): audits the graph against the
//!   biomedical dataset licensing & redistribution matrix for a target deployment mode.
//! - `POST /api/evidence/sync` (`Role::Write`): idempotent CDC / scheduled external
//!   evidence sync preserving original source identity and edge citations across updates.

use std::collections::{HashMap, HashSet};

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::json;

use crate::biomedical_evidence::{
    audit_biomedical_compliance_within, execute_evidence_query, sync_external_evidence_batch,
    DeploymentMode, EvidenceQueryError, EvidenceSyncBatch,
};
use crate::http::server::AppState;
use crate::query::bind::properties_from_json;

#[derive(Debug, Deserialize)]
pub struct EvidenceQueryRequest {
    pub query: String,
    #[serde(default = "default_graph")]
    pub graph: String,
    #[serde(default)]
    pub parameters: HashMap<String, serde_json::Value>,
}

fn default_graph() -> String {
    "default".to_string()
}

/// `POST /api/evidence/query` (`Role::Read`).
pub async fn evidence_query_handler(
    State(state): State<AppState>,
    body: Result<Json<EvidenceQueryRequest>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let req = match body {
        Ok(Json(r)) => r,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("invalid evidence query request: {}", e.body_text()) })),
            )
                .into_response();
        }
    };
    if req.graph != "default" {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("unknown graph {:?}; this build serves 'default'", req.graph) })),
        )
            .into_response();
    }
    let params = match properties_from_json(&req.parameters) {
        Ok(p) => p,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response();
        }
    };

    let time_limit = state.query_time_limit(&req.graph);
    let guard = crate::store_lock::read(&state.store).await;
    match execute_evidence_query(&guard, &req.query, &params, time_limit) {
        Ok(resp) => (StatusCode::OK, Json(json!(resp))).into_response(),
        Err(EvidenceQueryError::WriteRefused(msg)) => (
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": msg,
                "code": crate::query::error_code::WRITE_IN_READ,
            })),
        )
            .into_response(),
        Err(EvidenceQueryError::BadQuery(msg)) => {
            (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))).into_response()
        }
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ComplianceQueryParams {
    pub mode: Option<String>,
    /// Optional comma-separated dataset IDs carrying a customer commercial license override (e.g. `drugbank`).
    pub licensed: Option<String>,
}

/// `GET /api/evidence/compliance` (`Role::Read`).
pub async fn evidence_compliance_handler(
    State(state): State<AppState>,
    Query(params): Query<ComplianceQueryParams>,
) -> Response {
    let mode = match params.mode.as_deref() {
        None => DeploymentMode::EnterpriseEvidenceLayer,
        Some(raw) => match DeploymentMode::parse(raw) {
            Some(m) => m,
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "error": format!(
                            "unknown deployment mode {raw:?}; expected enterprise_evidence_layer, commercial_saas, public_redistribution, or academic_research"
                        )
                    })),
                )
                    .into_response();
            }
        },
    };
    let overrides: HashSet<String> = params
        .licensed
        .as_deref()
        .unwrap_or("")
        .split(',')
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();

    // The audit reads every node and every edge, so it runs under the same deadline a
    // query gets and says so when it stops early, rather than holding the read lock for as
    // long as the graph takes.
    let budget = state.engine.effective_time_limit(state.query_time_limit("default"));
    let guard = crate::store_lock::read(&state.store).await;
    let report = audit_biomedical_compliance_within(&guard, mode, &overrides, budget);
    (StatusCode::OK, Json(json!(report))).into_response()
}

/// `POST /api/evidence/sync` (`Role::Write`).
pub async fn evidence_sync_handler(
    State(state): State<AppState>,
    body: Result<Json<EvidenceSyncBatch>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let batch = match body {
        Ok(Json(b)) => b,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("invalid evidence sync payload: {}", e.body_text()) })),
            )
                .into_response();
        }
    };
    if let Some(refusal) = state.writes_refused() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": refusal })),
        )
            .into_response();
    }

    let outcome = state
        .mutate("default", |store| {
            sync_external_evidence_batch(store, "default", &batch)
        })
        .await;

    match outcome {
        Ok(stats) => (
            StatusCode::OK,
            Json(json!({ "status": "ok", "stats": stats })),
        )
            .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response(),
    }
}

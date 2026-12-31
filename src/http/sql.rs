//! `POST /api/sql`: read-only `SQL/PGQ`-style relational-graph queries (`ADR-044`, `#2383`).
//!
//! Evaluates read-only analytical `SELECT` queries (`GRAPH_TABLE` + virtual node-label and
//! edge-type views + `INFORMATION_SCHEMA.{TABLES,COLUMNS}`) over the active [`GraphStore`]
//! under the read lock, governed by existing `--auth-file` `Read` RBAC and `budget.rs`
//! row/timeout limits.
//!
//! Accepts two request content types:
//! - `application/json`: `{"query": "SELECT ...", "graph": "default", "format": "json" | "csv" | "arrow", "params": {...}}`
//! - `application/sql` or `text/plain`: raw SQL query string (response format selected via
//!   `Accept` header: `text/csv`, `application/vnd.apache.arrow.stream`, or default JSON).

use std::time::Instant;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::json;

use crate::http::server::{AppState, Subject};
use crate::sql::SqlEngine;

const APPLICATION_SQL: &str = "application/sql";
const ARROW_STREAM_MIME: &str = "application/vnd.apache.arrow.stream";
const CSV_MIME: &str = "text/csv; charset=utf-8";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SqlJsonRequest {
    query: String,
    #[serde(default = "default_graph")]
    graph: String,
    #[serde(default)]
    format: Option<String>,
    #[serde(default)]
    params: std::collections::HashMap<String, serde_json::Value>,
}

fn default_graph() -> String {
    "default".to_string()
}

fn error_response(status: StatusCode, code: Option<&str>, message: impl Into<String>) -> Response {
    let msg = message.into();
    match code {
        Some(c) => (
            status,
            Json(json!({
                "error": msg,
                "code": c,
            })),
        )
            .into_response(),
        None => (status, Json(json!({ "error": msg }))).into_response(),
    }
}

fn resolve_output_format(explicit: Option<&str>, headers: &HeaderMap) -> Result<&'static str, String> {
    if let Some(fmt) = explicit {
        return match fmt.trim().to_ascii_lowercase().as_str() {
            "json" => Ok("json"),
            "csv" => Ok("csv"),
            "arrow" => Ok("arrow"),
            other => Err(format!(
                "unknown SQL response format '{other}'; expected 'json', 'csv', or 'arrow'"
            )),
        };
    }
    if let Some(accept) = headers.get(header::ACCEPT).and_then(|v| v.to_str().ok()) {
        let lower = accept.to_ascii_lowercase();
        if lower.contains("application/vnd.apache.arrow.stream") {
            return Ok("arrow");
        }
        if lower.contains("text/csv") && !lower.contains("application/json") {
            return Ok("csv");
        }
    }
    Ok("json")
}

fn parse_request(headers: &HeaderMap, body: &Bytes) -> Result<SqlJsonRequest, String> {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();

    if ct == APPLICATION_SQL || ct == "text/plain" {
        let query = std::str::from_utf8(body)
            .map_err(|_| "SQL request body is not valid UTF-8".to_string())?;
        return Ok(SqlJsonRequest {
            query: query.to_string(),
            graph: default_graph(),
            format: None,
            params: std::collections::HashMap::new(),
        });
    }

    if !ct.is_empty() && ct != "application/json" {
        return Err(format!(
            "unsupported Content-Type '{ct}'; send `application/json`, `application/sql`, or `text/plain`"
        ));
    }

    serde_json::from_slice(body).map_err(|e| {
        format!(
            "invalid SQL JSON request (send `{{\"query\": \"SELECT ...\"}}` or `Content-Type: {APPLICATION_SQL}`): {e}"
        )
    })
}

/// `POST /api/sql`
pub async fn sql_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let req = match parse_request(&headers, &body) {
        Ok(r) => r,
        Err(why) => return error_response(StatusCode::BAD_REQUEST, None, why),
    };

    if let Some(refusal) = crate::http::handler::reject_foreign_graph(&req.graph) {
        return refusal;
    }

    if let Some(Extension(Subject(user))) = &subject {
        if let Err(e) = user.authorize_statement(&req.graph, Ok::<bool, ()>(false)) {
            return error_response(StatusCode::FORBIDDEN, None, e);
        }
    }

    let format = match resolve_output_format(req.format.as_deref(), &headers) {
        Ok(f) => f,
        Err(why) => return error_response(StatusCode::BAD_REQUEST, None, why),
    };

    let bound_params = match crate::query::bind::properties_from_json(&req.params) {
        Ok(p) => p,
        Err(why) => return error_response(StatusCode::BAD_REQUEST, None, why),
    };

    let time_limit = state.query_time_limit(&req.graph);
    let started = Instant::now();

    let result = {
        let store_guard = crate::store_lock::read(&state.store).await;
        let engine = SqlEngine::new().with_time_limit(time_limit);
        engine
            .execute_with_params(&req.query, &store_guard, &bound_params)
            .map(|mut batch| {
                crate::export::resolve_nodes(&mut batch, &store_guard);
                batch
            })
    };

    let batch = match result {
        Ok(b) => b,
        Err(err) => {
            return error_response(StatusCode::BAD_REQUEST, Some(err.code), err.to_string());
        }
    };

    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;

    match format {
        "csv" => {
            let (csv_text, _report) = crate::export::csv::to_csv(&batch);
            ([(header::CONTENT_TYPE, CSV_MIME)], csv_text).into_response()
        }
        "arrow" => match crate::export::to_ipc(&batch) {
            Ok(bytes) => ([(header::CONTENT_TYPE, ARROW_STREAM_MIME)], bytes).into_response(),
            Err(e @ crate::export::ExportError::NotInThisBuild(_)) => {
                error_response(StatusCode::NOT_IMPLEMENTED, None, e.to_string())
            }
            Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, None, e.to_string()),
        },
        _ => {
            let rows: Vec<Vec<serde_json::Value>> = batch
                .records
                .iter()
                .map(|rec| {
                    batch
                        .columns
                        .iter()
                        .map(|col| {
                            rec.get(col)
                                .map(crate::export::value_as_json)
                                .unwrap_or(serde_json::Value::Null)
                        })
                        .collect()
                })
                .collect();
            let row_count = rows.len();
            (
                StatusCode::OK,
                Json(json!({
                    "columns": batch.columns,
                    "records": rows,
                    "summary": {
                        "row_count": row_count,
                        "execution_time_ms": elapsed_ms,
                    }
                })),
            )
                .into_response()
        }
    }
}

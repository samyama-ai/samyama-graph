//! HTTP endpoints for HA cluster status and Jepsen-style fault injection (`#1625`, `#1652`).
//!
//! - `GET /api/cluster/status`: reports node ID, Raft role (`LEADER`/`FOLLOWER`/`STANDALONE`),
//!   term, `leader_id`, `commit_index`, `last_applied`, active fault configuration, and members.
//! - `POST /api/cluster/fault` (`Role::Admin`): configures or clears user-space network
//!   partitions (`isolate_all`, `isolated_peers`), `clock_skew_ms` (e.g. `±300000` for `±5 min`),
//!   and `disk_stall_ms`.

use std::sync::Arc;

use axum::extract::Extension;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;

use crate::raft::runtime::{active_runtime, FaultConfig, TcpRaftRuntime};

/// Per-router extension carrying the [`HttpServer`](crate::http::HttpServer)'s bound
/// [`TcpRaftRuntime`] without requiring every unit test's `AppState` literal to name it.
#[derive(Clone, Default)]
pub struct RaftHandle(pub Option<Arc<TcpRaftRuntime>>);

/// `GET /api/cluster/status`
pub async fn cluster_status_handler(raft_ext: Option<Extension<RaftHandle>>) -> Response {
    let rt = raft_ext
        .and_then(|Extension(h)| h.0)
        .or_else(active_runtime);
    if let Some(rt) = rt {
        let snap = rt.status_snapshot();
        (StatusCode::OK, Json(json!(snap))).into_response()
    } else {
        (
            StatusCode::OK,
            Json(json!({
                "cluster_name": "standalone",
                "node_id": 1,
                "raft_addr": "standalone",
                "role": "STANDALONE",
                "leader_id": 1,
                "term": 0,
                "commit_index": 0,
                "last_applied": 0,
                "log_len": 0,
                "faults": FaultConfig::default(),
                "members": [{
                    "id": 1,
                    "address": "standalone",
                    "role": "STANDALONE",
                    "leader": 1,
                    "term": 0,
                    "commit_index": 0,
                    "healthy": true,
                }],
            })),
        )
            .into_response()
    }
}

/// `POST /api/cluster/fault`
pub async fn cluster_fault_handler(
    raft_ext: Option<Extension<RaftHandle>>,
    body: Result<Json<FaultConfig>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let cfg = match body {
        Ok(Json(c)) => c,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("invalid fault configuration JSON: {}", e.body_text()) })),
            )
                .into_response();
        }
    };
    let rt = raft_ext
        .and_then(|Extension(h)| h.0)
        .or_else(active_runtime);
    let Some(rt) = rt else {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "error": "server is running in standalone mode; start with `--node-id` and `--raft-addr` to inject cluster faults"
            })),
        )
            .into_response();
    };
    rt.faults().apply_config(&cfg);
    (
        StatusCode::OK,
        Json(json!({
            "status": "ok",
            "node_id": rt.node_id(),
            "faults": rt.faults().snapshot(),
        })),
    )
        .into_response()
}

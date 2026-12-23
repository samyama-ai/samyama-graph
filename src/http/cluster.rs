//! `GET /api/cluster`: the tenant-sharding topology this server started with
//! (PERF-13, #1661). See [`crate::sharding::topology`] for what it does and
//! does not claim; this route only reports it.

use axum::response::IntoResponse;
use axum::Json;

/// The topology, or `mode: standalone` for a server started without one.
pub async fn cluster_handler() -> impl IntoResponse {
    Json(crate::sharding::topology::describe(
        crate::sharding::topology::installed(),
    ))
}

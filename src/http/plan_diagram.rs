//! HTTP endpoint `POST /api/planner/diagram` backing `VIS-06` topology-axis
//! plan-stability diagrams and SVG/JSON export (`#2584`).

use std::time::{Duration, Instant};

use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::json;

use crate::query::executor::plan_stability::{
    generate_plan_diagram_until, render_plan_diagram_svg, PlanDiagramConfig,
};

#[derive(Debug, Clone, Default, Deserialize)]
pub struct PlanDiagramRequest {
    #[serde(flatten)]
    pub config: PlanDiagramConfig,
    /// `"json"` (default) or `"svg"`.
    #[serde(default = "default_format")]
    pub format: String,
}

/// Largest `grid_size` accepted; the sweep plans `grid_size`² cells.
const MAX_GRID_SIZE: usize = 100;
/// Largest `max_candidates` accepted; each cell scores and keeps up to this many plans.
const MAX_CANDIDATES: usize = 64;
/// Longest one sweep may compute before it is refused.
const SWEEP_BUDGET: Duration = Duration::from_secs(10);

fn default_format() -> String {
    "json".to_string()
}

fn error(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({ "error": message.into() }))).into_response()
}

/// The first field outside the range `openapi.yaml` gives for it, as a message.
fn out_of_range(cfg: &PlanDiagramConfig) -> Option<String> {
    if !(2..=MAX_GRID_SIZE).contains(&cfg.grid_size) {
        return Some(format!("grid_size must be between 2 and {MAX_GRID_SIZE}"));
    }
    if !(1..=MAX_CANDIDATES).contains(&cfg.max_candidates) {
        return Some(format!("max_candidates must be between 1 and {MAX_CANDIDATES}"));
    }
    [
        ("min_selectivity", cfg.min_selectivity),
        ("max_selectivity", cfg.max_selectivity),
        ("min_hub_density", cfg.min_hub_density),
        ("max_hub_density", cfg.max_hub_density),
    ]
    .into_iter()
    .find(|(_, v)| !(0.0..=1.0).contains(v))
    .map(|(name, _)| format!("{name} must be between 0 and 1"))
}

/// `POST /api/planner/diagram` (`Role::Read`).
pub async fn plan_diagram_handler(
    body: Result<Json<PlanDiagramRequest>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let req = match body {
        Ok(Json(r)) => r,
        Err(e) => {
            return error(
                StatusCode::BAD_REQUEST,
                format!("invalid plan-diagram request: {}", e.body_text()),
            );
        }
    };
    if let Some(message) = out_of_range(&req.config) {
        return error(StatusCode::BAD_REQUEST, message);
    }
    let svg = match req.format.trim().to_ascii_lowercase().as_str() {
        "json" => false,
        "svg" => true,
        _ => {
            return error(
                StatusCode::BAD_REQUEST,
                format!("unsupported format {:?}; expected 'json' or 'svg'", req.format),
            );
        }
    };

    // CPU work, so off the async runtime. The clock starts here, so time spent
    // waiting for a blocking thread counts and queued sweeps expire unrun.
    let deadline = Instant::now() + SWEEP_BUDGET;
    let sweep = tokio::task::spawn_blocking(move || {
        let diagram = generate_plan_diagram_until(&req.config, Some(deadline))?;
        Ok::<Response, String>(if svg {
            (
                [(header::CONTENT_TYPE, "image/svg+xml; charset=utf-8")],
                render_plan_diagram_svg(&diagram, None),
            )
                .into_response()
        } else {
            Json(diagram).into_response()
        })
    });
    match sweep.await {
        Ok(Ok(response)) => response,
        // Past the deadline is the request's size, not a server fault.
        Ok(Err(message)) => error(StatusCode::BAD_REQUEST, message),
        Err(e) => {
            tracing::error!("plan diagram task failed: {e}");
            error(StatusCode::INTERNAL_SERVER_ERROR, "the plan diagram could not be computed")
        }
    }
}

//! HTTP endpoint `POST /api/planner/diagram` backing `VIS-06` topology-axis
//! plan-stability diagrams and SVG/JSON export (`#2584`).

use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::json;

use crate::query::executor::plan_stability::{
    generate_plan_diagram, render_plan_diagram_svg, PlanDiagramConfig,
};

#[derive(Debug, Clone, Default, Deserialize)]
pub struct PlanDiagramRequest {
    #[serde(flatten)]
    pub config: PlanDiagramConfig,
    /// `"json"` (default) or `"svg"`.
    #[serde(default = "default_format")]
    pub format: String,
}

fn default_format() -> String {
    "json".to_string()
}

/// `POST /api/planner/diagram` (`Role::Read`).
pub async fn plan_diagram_handler(
    body: Result<Json<PlanDiagramRequest>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let req = match body {
        Ok(Json(r)) => r,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("invalid plan-diagram request: {}", e.body_text()) })),
            )
                .into_response();
        }
    };
    if req.config.grid_size < 2 || req.config.grid_size > 256 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "grid_size must be between 2 and 256" })),
        )
            .into_response();
    }
    let fmt = req.format.trim().to_ascii_lowercase();
    if fmt != "json" && fmt != "svg" {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("unsupported format {:?}; expected 'json' or 'svg'", req.format) })),
        )
            .into_response();
    }

    let diagram = match generate_plan_diagram(&req.config) {
        Ok(d) => d,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": e })),
            )
                .into_response();
        }
    };

    if fmt == "svg" {
        let svg = render_plan_diagram_svg(&diagram, None);
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "image/svg+xml; charset=utf-8")],
            svg,
        )
            .into_response()
    } else {
        (StatusCode::OK, Json(json!(diagram))).into_response()
    }
}

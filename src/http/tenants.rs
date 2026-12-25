//! HA-09: HTTP endpoints for tenant CRUD, backed by the shared `TenantManager`.
//!
//! Routes:
//! - `POST   /api/tenants`       — create a tenant
//! - `GET    /api/tenants`       — list all tenants
//! - `GET    /api/tenants/:id`   — get one tenant
//! - `DELETE /api/tenants/:id`   — delete a tenant
//!
//! A tenant created here is immediately visible to the RESP `GRAPH.LIST`
//! command because the same `Arc<TenantManager>` backs both paths.

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{delete, get, patch, post},
    Json, Router,
};
use crate::embed::EmbedPipeline;
use crate::persistence::{AiBudget, AutoEmbedConfig, ResourceQuotas, TenantError, TenantManager};
use serde::Deserialize;
use serde_json::json;
use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

thread_local! {
    /// Carries optional `ai_budget` parsed during `CreateTenantBody` deserialization
    /// without adding a semver-breaking field to `CreateTenantBody` (#2689).
    static LAST_CREATE_AI_BUDGET: Cell<Option<AiBudget>> = const { Cell::new(None) };
    /// Carries optional 3-state `ai_budget` (`None` = absent, `Some(None)` = null,
    /// `Some(Some(b))` = set) parsed during `PatchTenantBody` deserialization (#2689).
    static LAST_PATCH_AI_BUDGET: Cell<Option<Option<AiBudget>>> = const { Cell::new(None) };
}

#[derive(Clone)]
pub struct TenantState {
    pub tenants: Arc<TenantManager>,
    /// Shared with AppState; cleared on PATCH to avoid serving stale pipelines.
    pub embed_cache: Arc<RwLock<HashMap<String, Arc<EmbedPipeline>>>>,
}

pub struct CreateTenantBody {
    pub id: String,
    pub name: String,
    pub quotas: Option<ResourceQuotas>,
}

#[derive(Deserialize)]
struct CreateTenantWire {
    id: String,
    name: String,
    #[serde(default)]
    quotas: Option<ResourceQuotas>,
    #[serde(default)]
    ai_budget: Option<AiBudget>,
}

impl<'de> Deserialize<'de> for CreateTenantBody {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let wire = CreateTenantWire::deserialize(deserializer)?;
        LAST_CREATE_AI_BUDGET.with(|c| c.set(wire.ai_budget));
        Ok(Self {
            id: wire.id,
            name: wire.name,
            quotas: wire.quotas,
        })
    }
}

fn tenant_to_json(tenants: &TenantManager, t: &crate::persistence::Tenant) -> serde_json::Value {
    json!({
        "id": t.id,
        "name": t.name,
        "enabled": t.enabled,
        "embed_config": t.embed_config.as_ref().map(embed_config_to_json),
        "ai_budget": tenants.ai_budget(&t.id),
        "ai_spend": tenants.ai_spend(&t.id),
    })
}

/// The tenant's embedding configuration, with the key redacted.
///
/// This view did not exist (#1494). `embed_config` could be written over
/// `PATCH` and never read back, so a PATCH that erased it looked exactly like
/// one that set it: 200, same body. Whether the config is there is the thing a
/// caller needs to be able to check, and it could not.
///
/// `api_key` is a secret and is never returned; the boolean says whether one is
/// stored, which is what a caller debugging a silent embedding failure actually
/// needs to know.
fn embed_config_to_json(c: &AutoEmbedConfig) -> serde_json::Value {
    json!({
        "provider": c.provider,
        "embedding_model": c.embedding_model,
        "api_key_set": c.api_key.is_some(),
        "api_base_url": c.api_base_url,
        "chunk_size": c.chunk_size,
        "chunk_overlap": c.chunk_overlap,
        "vector_dimension": c.vector_dimension,
        "embedding_policies": c.embedding_policies,
        "embedding_property": c.embedding_property,
    })
}

pub async fn create_tenant(
    State(state): State<TenantState>,
    Json(body): Json<CreateTenantBody>,
) -> impl IntoResponse {
    let ai_budget = LAST_CREATE_AI_BUDGET.with(|c| c.take());
    if let Some(b) = &ai_budget {
        if let Err(e) = b.validate(&body.id) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    }
    match state.tenants.create_tenant(body.id.clone(), body.name.clone(), body.quotas) {
        Ok(()) => {
            if let Some(b) = ai_budget {
                if let Err(e) = state.tenants.set_ai_budget(&body.id, Some(b)) {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "error": e.to_string() })),
                    )
                        .into_response();
                }
            }
            match state.tenants.get_tenant(&body.id) {
                Ok(t) => (StatusCode::CREATED, Json(tenant_to_json(&state.tenants, &t))).into_response(),
                Err(e) => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": e.to_string() })),
                )
                    .into_response(),
            }
        }
        Err(TenantError::AlreadyExists(id)) => (
            StatusCode::CONFLICT,
            Json(json!({ "error": format!("Tenant '{}' already exists", id) })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

pub async fn list_tenants(State(state): State<TenantState>) -> impl IntoResponse {
    let mut tenants = state.tenants.list_tenants();
    tenants.sort_by(|a, b| a.id.cmp(&b.id));
    let body = json!({
        "tenants": tenants.iter().map(|t| tenant_to_json(&state.tenants, t)).collect::<Vec<_>>(),
    });
    (StatusCode::OK, Json(body)).into_response()
}

pub async fn get_tenant(
    State(state): State<TenantState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.tenants.get_tenant(&id) {
        Ok(t) => (StatusCode::OK, Json(tenant_to_json(&state.tenants, &t))).into_response(),
        Err(TenantError::NotFound(_)) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("Tenant '{}' not found", id) })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

pub async fn delete_tenant(
    State(state): State<TenantState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.tenants.delete_tenant(&id) {
        Ok(()) => (StatusCode::NO_CONTENT, ()).into_response(),
        Err(TenantError::NotFound(_)) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("Tenant '{}' not found", id) })),
        )
            .into_response(),
        Err(TenantError::PermissionDenied(msg)) => (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": msg })),
        )
            .into_response(),
        Err(e @ TenantError::Storage { .. }) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

/// Request body for PATCH /api/tenants/:id — update embed_config.
///
/// `Option<Option<_>>` is load-bearing, not a typo (#1494). A PATCH says what
/// to change; a field it does not mention must be left alone. With a plain
/// `Option`, an absent `embed_config` and an explicit `"embed_config": null`
/// both deserialize to `None`, and the handler passed that straight to
/// `update_embed_config`, which writes it. So `PATCH {}` erased the tenant's
/// embedding configuration and answered 200 — and with no `deny_unknown_fields`
/// so did `PATCH {"embedconfig": {...}}`, a single missing underscore. The
/// config is write-only over this API (`tenant_to_json` does not return it), so
/// the 200 was the only thing the caller ever saw. The first sign was
/// embeddings silently no longer being produced.
///
/// The three cases are now distinct:
///   absent          -> `None`             -> leave it as it is
///   `null`          -> `Some(None)`       -> clear it, deliberately
///   an object       -> `Some(Some(cfg))`  -> set it
pub struct PatchTenantBody {
    pub embed_config: Option<Option<AutoEmbedConfig>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchTenantWire {
    #[serde(default, deserialize_with = "deserialize_some")]
    embed_config: Option<Option<AutoEmbedConfig>>,
    #[serde(default, deserialize_with = "deserialize_some")]
    ai_budget: Option<Option<AiBudget>>,
}

impl<'de> Deserialize<'de> for PatchTenantBody {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let wire = PatchTenantWire::deserialize(deserializer)?;
        LAST_PATCH_AI_BUDGET.with(|c| c.set(wire.ai_budget));
        Ok(Self {
            embed_config: wire.embed_config,
        })
    }
}

/// Deserialize a present field into `Some(_)`, so that `null` is distinguishable
/// from absent. Without it `#[serde(default)]` collapses the two.
fn deserialize_some<'de, T, D>(deserializer: D) -> Result<Option<T>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    T::deserialize(deserializer).map(Some)
}

pub async fn patch_tenant(
    State(state): State<TenantState>,
    Path(id): Path<String>,
    body: Result<Json<PatchTenantBody>, axum::extract::rejection::JsonRejection>,
) -> impl IntoResponse {
    let ai_budget = LAST_PATCH_AI_BUDGET.with(|c| c.take());
    // Taking the rejection by hand turns axum's default 422 into the 400 the
    // rest of this handler answers a bad request with, and lets the body name
    // the field serde refused — which is the whole value of
    // `deny_unknown_fields` to a caller who has just mistyped one.
    let body = match body {
        Ok(Json(b)) => b,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("invalid tenant patch: {}", e.body_text()) })),
            )
                .into_response()
        }
    };

    // Validate tenant existence and all requested mutations up front so a bad
    // field never half-applies another field in the same PATCH.
    if let Err(e) = state.tenants.get_tenant(&id) {
        return match e {
            TenantError::NotFound(_) => (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": format!("Tenant '{}' not found", id) })),
            )
                .into_response(),
            other => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": other.to_string() })),
            )
                .into_response(),
        };
    }
    if let Some(Some(cfg)) = &body.embed_config {
        if let Err(e) = cfg.validate() {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    }
    if let Some(Some(b)) = &ai_budget {
        if let Err(e) = b.validate(&id) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    }

    if let Some(embed_config) = body.embed_config {
        if let Err(e) = state.tenants.update_embed_config(&id, embed_config) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
        // Invalidate cached pipeline so the next search rebuilds from the new config.
        state.embed_cache.write().await.remove(&id);
    }

    if let Some(ai_budget) = ai_budget {
        if let Err(e) = state.tenants.set_ai_budget(&id, ai_budget) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    }

    match state.tenants.get_tenant(&id) {
        Ok(t) => (StatusCode::OK, Json(tenant_to_json(&state.tenants, &t))).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

/// Build the tenant CRUD router, parameterised on the shared `TenantManager`.
pub fn router(
    tenants: Arc<TenantManager>,
    embed_cache: Arc<RwLock<HashMap<String, Arc<EmbedPipeline>>>>,
) -> Router {
    let state = TenantState { tenants, embed_cache };
    Router::new()
        .route("/api/tenants", post(create_tenant).get(list_tenants))
        .route(
            "/api/tenants/:id",
            get(get_tenant).delete(delete_tenant).patch(patch_tenant),
        )
        .with_state(state)
}

#[cfg(test)]
#[path = "tenants_cov_tests.rs"]
mod cov_tests;

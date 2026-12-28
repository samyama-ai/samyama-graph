//! Minting and revoking capability grants over HTTP (#2216).
//!
//! `POST /api/auth/grants` takes the first block's caveats as its body and
//! returns `{"id", "token"}`. `POST /api/auth/grants/:id/revoke` revokes a
//! grant id, or the id of one attenuation of it.
//!
//! Both need an Admin credential (`required_role` lists `/api/auth/`), and both
//! check it again here: a grant is a way to hand out authority, and a route
//! that did so had better not depend on one layer being configured.

use super::server::Subject;
use crate::auth::grant::{self, Caveats, GrantAuthority};
use crate::auth::{Credential, Role};
use axum::extract::Path;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Extension, Json, Router};
use serde_json::json;
use std::sync::Arc;

pub fn router() -> Router {
    Router::new()
        .route("/api/auth/grants", post(mint_grant))
        .route("/api/auth/grants/:id/revoke", post(revoke_grant))
}

fn error(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, Json(json!({ "error": msg.into() }))).into_response()
}

/// The installed authority and the caller, if the caller may manage grants.
fn admin_authority(
    subject: Option<Extension<Subject>>,
) -> Result<(&'static Arc<GrantAuthority>, Credential), (StatusCode, &'static str)> {
    let Some(Extension(Subject(cred))) = subject else {
        return Err((
            StatusCode::FORBIDDEN,
            "grants can be managed only on a server that requires credentials",
        ));
    };
    // A grant never manages grants: minting from one would let it hand out
    // what its own caveats keep from it.
    if cred.is_grant() || !cred.has_role(Role::Admin) {
        return Err((StatusCode::FORBIDDEN, "unauthorized: missing Admin role"));
    }
    let authority = grant::authority().ok_or((
        StatusCode::NOT_FOUND,
        "capability grants are not enabled on this server (start it with --grant-key)",
    ))?;
    Ok((authority, cred))
}

async fn mint_grant(subject: Option<Extension<Subject>>, Json(caveats): Json<Caveats>) -> Response {
    let (authority, issuer) = match admin_authority(subject) {
        Ok(a) => a,
        Err((status, msg)) => return error(status, msg),
    };
    match authority.mint(issuer.tenant.as_deref(), &caveats) {
        Ok(g) => (
            StatusCode::CREATED,
            Json(json!({ "id": g.id, "token": g.token })),
        )
            .into_response(),
        Err(e) => error(StatusCode::BAD_REQUEST, e),
    }
}

async fn revoke_grant(subject: Option<Extension<Subject>>, Path(id): Path<String>) -> Response {
    let (authority, _) = match admin_authority(subject) {
        Ok(a) => a,
        Err((status, msg)) => return error(status, msg),
    };
    let id = id.trim().to_ascii_lowercase();
    if !grant::valid_id(&id) {
        return error(
            StatusCode::BAD_REQUEST,
            "a grant id is 32 hexadecimal characters",
        );
    }
    match authority.registry().revoke(&id) {
        Ok(newly) => Json(json!({ "id": id, "revoked": true, "already": !newly })).into_response(),
        Err(e) => error(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

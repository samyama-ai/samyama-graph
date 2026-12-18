//! `POST /mcp`: the engine's MCP server over Streamable HTTP (#2215).
//!
//! One JSON-RPC message per request, answered with one JSON response, which
//! is the JSON form of MCP's Streamable HTTP transport; a notification is
//! accepted with 202 and no body. This server never sends requests of its own
//! to the client, so it opens no event stream and `GET /mcp` is not served.
//!
//! A body that is not one JSON-RPC message to the server -- not JSON, not an
//! object, `jsonrpc` other than `"2.0"`, no string `method`, `params` that is
//! not an object -- is refused with 400 and the server's `{"error": "..."}`,
//! which Streamable HTTP allows for input the server cannot accept. A
//! well-formed request that fails (an unknown method or tool, bad arguments)
//! is a JSON-RPC `error` in a 200, as JSON-RPC carries it.
//!
//! **Origin.** A browser sends `Origin` with every POST. One that is neither
//! a loopback origin (`http://localhost:*`, `127.0.0.1`, `[::1]`) nor one of
//! the server's configured CORS origins is refused with 403 before the
//! message is read: without that, a page whose DNS name is rebound to
//! 127.0.0.1 could call the tools through the user's browser, which
//! Streamable HTTP says a server MUST prevent. Clients that are not browsers
//! send no `Origin` and are not affected.
//!
//! The route sits behind the server's credentials like every other; the tools
//! are read-only, so the caller needs read access to the default graph. Each
//! message is answered under one read lock, against the graph as it is then.

use axum::{
    extract::{Extension, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
};

use crate::http::server::{AppState, Subject};
use crate::mcp::McpServer;

fn server() -> &'static McpServer {
    static SERVER: std::sync::OnceLock<McpServer> = std::sync::OnceLock::new();
    SERVER.get_or_init(McpServer::default)
}

/// Refuses a request whose `Origin` is not allowed; see the module docs.
pub async fn require_allowed_origin(
    allowed: std::sync::Arc<Vec<String>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if let Some(origin) = req.headers().get(header::ORIGIN) {
        if !origin_allowed(origin, &allowed) {
            let shown = origin.to_str().unwrap_or("(not text)");
            return json_response(
                StatusCode::FORBIDDEN,
                serde_json::json!({ "error": format!("origin {shown} may not call /mcp") }).to_string(),
            );
        }
    }
    next.run(req).await
}

/// A loopback origin, or one of `allowed` exactly. `null`, and anything that
/// is not `http(s)://host[:port]`, is not allowed.
pub fn origin_allowed(origin: &axum::http::HeaderValue, allowed: &[String]) -> bool {
    let Ok(origin) = origin.to_str() else { return false };
    if allowed.iter().any(|a| a == origin) {
        return true;
    }
    let Some(rest) = origin.strip_prefix("http://").or_else(|| origin.strip_prefix("https://")) else {
        return false;
    };
    let host = match rest.strip_prefix('[') {
        Some(v6) => match v6.split_once(']') {
            Some((host, port)) if port.is_empty() || port.starts_with(':') => host,
            _ => return false,
        },
        None => match rest.split_once(':') {
            Some((host, _)) => host,
            None => rest,
        },
    };
    crate::http::server::is_loopback(host)
}

fn json_response(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

/// Why `body` is not one JSON-RPC request or notification to the server, or
/// `None` when it is. The server sends no requests, so a response (no
/// `method`) is not one either.
pub(crate) fn malformed(body: &str) -> Option<String> {
    let msg = match serde_json::from_str::<serde_json::Value>(body) {
        Ok(m) => m,
        Err(e) => return Some(format!("not JSON: {e}")),
    };
    let Some(obj) = msg.as_object() else {
        return Some("expected one JSON-RPC object; batches are not served".into());
    };
    if obj.get("jsonrpc").and_then(|v| v.as_str()) != Some("2.0") {
        return Some("jsonrpc must be \"2.0\"".into());
    }
    if !obj.get("method").is_some_and(|v| v.is_string()) {
        return Some("method must be a string; this server sends no requests, so it takes no responses".into());
    }
    if obj.get("params").is_some_and(|v| !v.is_object()) {
        return Some("params must be an object".into());
    }
    None
}

pub async fn mcp_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    body: String,
) -> Response {
    if let Some(Extension(Subject(user))) = &subject {
        if let Err(e) = user.authorize_statement("default", Ok::<bool, ()>(false)) {
            return json_response(
                StatusCode::FORBIDDEN,
                serde_json::json!({ "error": e }).to_string(),
            );
        }
    }
    if let Some(why) = malformed(&body) {
        return json_response(StatusCode::BAD_REQUEST, serde_json::json!({ "error": why }).to_string());
    }
    let mut server = server().clone();
    server.config.time_limit = state.query_time_limit("default").or(server.config.time_limit);
    let store = crate::store_lock::read(&state.store).await;
    match server.handle_text(&body, &store, &state.engine) {
        Some(reply) => json_response(StatusCode::OK, reply),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

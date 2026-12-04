//! `POST /mcp` and `DELETE /mcp`: the engine's MCP server over Streamable
//! HTTP (#2215).
//!
//! One JSON-RPC message per request. A request is answered with one JSON
//! response, or -- when it caused notifications and the client accepts
//! `text/event-stream` -- with a short event stream: the notifications, then
//! the response, then the stream ends. A notification from the client is
//! accepted with 202 and no body. The server sends no requests of its own, so
//! it keeps no stream open and `GET /mcp` is not served.
//!
//! **Sessions.** `initialize` starts one and answers with an
//! `Mcp-Session-Id` header; a client that sends it back is served in that
//! session, whose tool mode is fixed and whose `lazy` tool list keeps what it
//! has found. An id the server does not know (ended, evicted, or never
//! issued) is answered 404, which tells the client to initialize again, as
//! the specification says. A request with no id is served on its own, which
//! is enough for every mode but `lazy`. `DELETE /mcp` ends a session. At most
//! [`MAX_SESSIONS`] are kept; past that the least recently used is dropped.
//!
//! The tool mode is the `SAMYAMA_MCP_TOOL_MODE` environment variable
//! (`lazy`, `progressive`, `eager` or `auto`, the default), read once.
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

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use axum::{
    extract::{Extension, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
};

use crate::http::server::{AppState, Subject};
use crate::mcp::{McpConfig, McpServer, Session, ToolMode};

/// The header that carries a session's id, both ways.
pub const SESSION_HEADER: &str = "mcp-session-id";

/// Sessions kept at once.
pub const MAX_SESSIONS: usize = 1024;

fn server() -> &'static McpServer {
    static SERVER: OnceLock<McpServer> = OnceLock::new();
    SERVER.get_or_init(|| {
        let tool_mode = match std::env::var("SAMYAMA_MCP_TOOL_MODE") {
            Ok(v) => ToolMode::parse(&v).unwrap_or_else(|e| {
                tracing::warn!("SAMYAMA_MCP_TOOL_MODE: {e}; using auto");
                None
            }),
            Err(_) => None,
        };
        McpServer::new(McpConfig { tool_mode, ..McpConfig::default() })
    })
}

fn sessions() -> &'static Mutex<HashMap<String, (Session, Instant)>> {
    static SESSIONS: OnceLock<Mutex<HashMap<String, (Session, Instant)>>> = OnceLock::new();
    SESSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn lock_sessions() -> std::sync::MutexGuard<'static, HashMap<String, (Session, Instant)>> {
    // A panic while holding the map leaves it usable: the map holds no
    // invariant a half-done update could break.
    sessions().lock().unwrap_or_else(|p| p.into_inner())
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

/// An HTTP-level refusal (a malformed body, no session, an unknown session), in the server's
/// `{"error": "..."}` shape like every other route's; protocol errors inside
/// a served message stay JSON-RPC errors in a 200.
fn http_error(status: StatusCode, message: &str) -> Response {
    json_response(status, serde_json::json!({ "error": message }).to_string())
}

/// The session a request names. A header that is present names one, whatever
/// it holds: an empty or garbled id is an unknown session (404), not a request
/// without one.
fn session_id(headers: &HeaderMap) -> Option<String> {
    headers
        .get(SESSION_HEADER)
        .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
}

fn accepts_event_stream(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| v.contains("text/event-stream"))
}

fn forbidden(subject: &Option<Extension<Subject>>) -> Option<Response> {
    let Extension(Subject(user)) = subject.as_ref()?;
    user.authorize_statement("default", Ok::<bool, ()>(false))
        .err()
        .map(|e| json_response(StatusCode::FORBIDDEN, serde_json::json!({ "error": e }).to_string()))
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
    headers: HeaderMap,
    body: String,
) -> Response {
    if let Some(denied) = forbidden(&subject) {
        return denied;
    }
    if let Some(why) = malformed(&body) {
        return http_error(StatusCode::BAD_REQUEST, &why);
    }
    let is_initialize = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .is_some_and(|m| m.get("method").and_then(|v| v.as_str()) == Some("initialize"));

    // Which session this message belongs to: the one it names, a new one for
    // `initialize`, or none.
    let (mut session, id) = match session_id(&headers) {
        Some(id) => match lock_sessions().get(&id) {
            Some((s, _)) => (s.clone(), Some(id)),
            None => {
                return http_error(StatusCode::NOT_FOUND, "unknown or ended MCP session; initialize again")
            }
        },
        None if is_initialize => (Session::default(), Some(uuid::Uuid::new_v4().simple().to_string())),
        None => (Session::default(), None),
    };

    let mut server = server().clone();
    server.config.time_limit = state.query_time_limit("default").or(server.config.time_limit);
    let outcome = {
        let store = crate::store_lock::read(&state.store).await;
        server.handle_text_in(&body, &mut session, &store, &state.engine)
    };

    if let Some(id) = &id {
        let mut map = lock_sessions();
        // A session ended while this message ran stays ended, unless this
        // message is the one starting it.
        if is_initialize || map.contains_key(id) {
            if !map.contains_key(id) && map.len() >= MAX_SESSIONS {
                if let Some(oldest) = map.iter().min_by_key(|(_, (_, t))| *t).map(|(k, _)| k.clone()) {
                    map.remove(&oldest);
                }
            }
            map.insert(id.clone(), (session, Instant::now()));
        }
    }

    let mut response = match outcome.reply {
        None => StatusCode::ACCEPTED.into_response(),
        Some(reply) if !outcome.notifications.is_empty() && accepts_event_stream(&headers) => {
            // The notifications this call caused, then its response: a stream
            // that ends with the answer, as Streamable HTTP allows.
            let mut stream = String::new();
            for m in outcome.notifications.iter().chain(std::iter::once(&reply)) {
                stream.push_str(&format!("event: message\ndata: {m}\n\n"));
            }
            (StatusCode::OK, [(header::CONTENT_TYPE, "text/event-stream"), (header::CACHE_CONTROL, "no-cache")], stream)
                .into_response()
        }
        Some(reply) => json_response(StatusCode::OK, reply.to_string()),
    };
    if is_initialize {
        if let Some(v) = id.and_then(|id| HeaderValue::from_str(&id).ok()) {
            response.headers_mut().insert(SESSION_HEADER, v);
        }
    }
    response
}

/// `DELETE /mcp`: end the session the `Mcp-Session-Id` header names.
pub async fn mcp_delete_handler(subject: Option<Extension<Subject>>, headers: HeaderMap) -> Response {
    if let Some(denied) = forbidden(&subject) {
        return denied;
    }
    let Some(id) = session_id(&headers) else {
        return http_error(StatusCode::BAD_REQUEST, "DELETE /mcp needs an Mcp-Session-Id header");
    };
    match lock_sessions().remove(&id) {
        Some(_) => StatusCode::NO_CONTENT.into_response(),
        None => http_error(StatusCode::NOT_FOUND, "unknown or ended MCP session"),
    }
}

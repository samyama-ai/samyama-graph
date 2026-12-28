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
//! is enough for every mode but `lazy`. `DELETE /mcp` ends a session. A
//! session belongs to the credential that started it: another credential's
//! request naming it is answered 404, as for an id never issued. One unused
//! for [`SESSION_IDLE_TTL`] is dropped; at most [`MAX_SESSIONS`] are kept, and
//! past that the least recently used is dropped. Two messages on one session
//! at once both keep what they found.
//!
//! The tool mode is the [`TOOL_MODE_ENV`] (`SAMYAMA_MCP_TOOL_MODE`) environment variable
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
use std::time::{Duration, Instant};

use axum::{
    extract::{Extension, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
};

use crate::http::server::{AppState, Subject};
use crate::mcp::guard::GuardMode;
use crate::mcp::{McpConfig, McpServer, Session, ToolMode};

/// The header that carries a session's id, both ways.
pub const SESSION_HEADER: &str = "mcp-session-id";

/// Sessions kept at once across all callers.
pub const MAX_SESSIONS: usize = 1024;

/// Default cap on live sessions one authenticated credential may hold at once (#2548).
pub const MAX_SESSIONS_PER_OWNER: usize = 32;

/// Environment variable overriding [`MAX_SESSIONS_PER_OWNER`].
pub const MAX_SESSIONS_PER_OWNER_ENV: &str = "SAMYAMA_MCP_MAX_SESSIONS_PER_OWNER";

/// A session unused for this long is dropped, so sessions clients never end
/// do not fill the table.
pub const SESSION_IDLE_TTL: Duration = Duration::from_secs(30 * 60);

/// The environment variable that sets the HTTP server's tool mode.
pub const TOOL_MODE_ENV: &str = "SAMYAMA_MCP_TOOL_MODE";

/// The graph MCP serves over HTTP.
const GRAPH: &str = "default";

/// One live session: what it has been shown, when it was last used, and the
/// credential that started it (`None` when the server has no credentials).
#[derive(Debug, Clone)]
pub struct Entry {
    pub session: Session,
    pub last_used: Instant,
    pub owner: Option<String>,
}

/// The tool mode `value` (the environment variable's, if set) names; `auto`
/// when it is unset or names no mode, which is logged.
pub fn tool_mode_from(value: Option<&str>) -> Option<ToolMode> {
    let v = value?;
    ToolMode::parse(v).unwrap_or_else(|e| {
        tracing::warn!("{TOOL_MODE_ENV}: {e}; using auto");
        None
    })
}

fn server() -> &'static McpServer {
    static SERVER: OnceLock<McpServer> = OnceLock::new();
    SERVER.get_or_init(|| {
        let tool_mode = tool_mode_from(std::env::var(TOOL_MODE_ENV).ok().as_deref());
        let max_row_bytes = max_row_bytes_from(std::env::var(MAX_ROW_BYTES_ENV).ok().as_deref());
        let injection_guard = injection_guard_from(std::env::var(INJECTION_GUARD_ENV).ok().as_deref());
        McpServer::new(McpConfig { tool_mode, max_row_bytes, injection_guard, ..McpConfig::default() })
    })
}

/// Sets [`McpConfig::injection_guard`] for `POST /mcp` (#2220).
pub const INJECTION_GUARD_ENV: &str = "SAMYAMA_MCP_INJECTION_GUARD";

/// The guard mode `value` (the environment variable's, if set) names. The
/// default when it is unset or names none, which is logged: a misspelt `off`
/// leaves the guard on, and a misspelt mode never turns it off.
pub fn injection_guard_from(value: Option<&str>) -> GuardMode {
    let Some(v) = value else { return GuardMode::default() };
    GuardMode::parse(v).unwrap_or_else(|e| {
        tracing::warn!("{INJECTION_GUARD_ENV}: {e}; using wrap");
        GuardMode::default()
    })
}

/// Sets [`McpConfig::max_row_bytes`] for `POST /mcp` (#2608).
pub const MAX_ROW_BYTES_ENV: &str = "SAMYAMA_MCP_MAX_ROW_BYTES";

/// Parse [`MAX_ROW_BYTES_ENV`]; returns [`crate::mcp::DEFAULT_MAX_ROW_BYTES`]
/// when unset, zero, or invalid.
pub fn max_row_bytes_from(value: Option<&str>) -> usize {
    let default = crate::mcp::DEFAULT_MAX_ROW_BYTES;
    let Some(raw) = value else { return default };
    match raw.trim().parse::<usize>() {
        Ok(n) if n > 0 => n,
        _ => {
            tracing::warn!("{MAX_ROW_BYTES_ENV}: {raw:?} is not a positive byte count; using {default}");
            default
        }
    }
}

/// Parse [`MAX_SESSIONS_PER_OWNER_ENV`]; returns [`MAX_SESSIONS_PER_OWNER`]
/// when unset, zero, or invalid.
pub fn max_sessions_per_owner_from(value: Option<&str>) -> usize {
    let Some(raw) = value else { return MAX_SESSIONS_PER_OWNER };
    match raw.trim().parse::<usize>() {
        Ok(n) if n >= 1 => n,
        _ => {
            tracing::warn!("{MAX_SESSIONS_PER_OWNER_ENV}: expected an integer >= 1, got {raw:?}; using {MAX_SESSIONS_PER_OWNER}");
            MAX_SESSIONS_PER_OWNER
        }
    }
}

fn configured_max_sessions_per_owner() -> usize {
    static CAP: OnceLock<usize> = OnceLock::new();
    *CAP.get_or_init(|| {
        max_sessions_per_owner_from(std::env::var(MAX_SESSIONS_PER_OWNER_ENV).ok().as_deref())
    })
}

/// Make room for one more session at `now`: drop the ones idle past
/// [`SESSION_IDLE_TTL`], then, if the table is still full, the least
/// recently used.
pub fn make_room(map: &mut HashMap<String, Entry>, now: Instant) {
    make_room_for(map, &None, MAX_SESSIONS_PER_OWNER, now);
}

/// Make room for one more session started by `owner` at `now` (#2548):
/// 1. Drop sessions idle past [`SESSION_IDLE_TTL`].
/// 2. If `owner` is an authenticated credential already at `per_owner_cap`,
///    evict that owner's own least-recently-used session (never another owner's).
/// 3. If the table as a whole is still at [`MAX_SESSIONS`], evict the global
///    least-recently-used session.
pub fn make_room_for(
    map: &mut HashMap<String, Entry>,
    owner: &Option<String>,
    per_owner_cap: usize,
    now: Instant,
) {
    map.retain(|_, e| now.saturating_duration_since(e.last_used) <= SESSION_IDLE_TTL);
    if owner.is_some() {
        let cap = per_owner_cap.max(1);
        while map.values().filter(|e| &e.owner == owner).count() >= cap {
            let oldest_own = map
                .iter()
                .filter(|(_, e)| &e.owner == owner)
                .min_by_key(|(_, e)| e.last_used)
                .map(|(k, _)| k.clone());
            match oldest_own {
                Some(k) => {
                    map.remove(&k);
                }
                None => break,
            }
        }
    }
    if map.len() >= MAX_SESSIONS {
        if let Some(oldest) = map.iter().min_by_key(|(_, e)| e.last_used).map(|(k, _)| k.clone()) {
            map.remove(&oldest);
        }
    }
}

/// The session `id` names, if it is live at `now` and `owner` started it.
/// Another credential's session, and one idle past the limit, are reported
/// as unknown: a client cannot tell them from an id never issued.
pub fn live_session(map: &mut HashMap<String, Entry>, id: &str, owner: &Option<String>, now: Instant) -> Option<Session> {
    let expired = map.get(id).is_some_and(|e| now.saturating_duration_since(e.last_used) > SESSION_IDLE_TTL);
    if expired {
        map.remove(id);
        return None;
    }
    map.get(id).filter(|e| &e.owner == owner).map(|e| e.session.clone())
}

fn sessions() -> &'static Mutex<HashMap<String, Entry>> {
    static SESSIONS: OnceLock<Mutex<HashMap<String, Entry>>> = OnceLock::new();
    SESSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn owner_of(subject: &Option<Extension<Subject>>) -> Option<String> {
    subject.as_ref().map(|Extension(Subject(user))| user.name.clone())
}

fn lock_sessions() -> std::sync::MutexGuard<'static, HashMap<String, Entry>> {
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
    user.authorize_statement(GRAPH, Ok::<bool, ()>(false))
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
    let owner = owner_of(&subject);
    let (mut session, id) = match session_id(&headers) {
        Some(id) => match live_session(&mut lock_sessions(), &id, &owner, Instant::now()) {
            Some(s) => (s, Some(id)),
            None => {
                return http_error(StatusCode::NOT_FOUND, "unknown or ended MCP session; initialize again")
            }
        },
        None if is_initialize => (Session::persistent(), Some(uuid::Uuid::new_v4().simple().to_string())),
        None => (Session::default(), None),
    };

    let mut server = server().clone();
    server.config.time_limit = state.query_time_limit(GRAPH).or(server.config.time_limit);
    // The slow-query log is every tenant's query text: an operator's view, as
    // `/api/slowlog` is. With no credentials configured, anyone who can reach
    // the server already reads `/api/slowlog`.
    server.config.diagnostics = match &subject {
        Some(Extension(Subject(user))) => user.has_role(crate::auth::Role::Admin),
        None => true,
    };
    let outcome = {
        let store = crate::store_lock::read(&state.store).await;
        server.handle_text_in(&body, &mut session, &store, &state.engine)
    };

    if let Some(id) = &id {
        let mut map = lock_sessions();
        let now = Instant::now();
        match map.get_mut(id) {
            // Another message may have run on this session meanwhile: keep
            // what both found rather than whichever finished last.
            Some(entry) => {
                entry.session.absorb(&session);
                entry.last_used = now;
            }
            // A session ended while this message ran stays ended, unless this
            // message is the one starting it.
            None if is_initialize => {
                make_room_for(&mut map, &owner, configured_max_sessions_per_owner(), now);
                map.insert(id.clone(), Entry { session, last_used: now, owner });
            }
            None => {}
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
    let mut map = lock_sessions();
    // Only the credential that started a session may end it.
    match live_session(&mut map, &id, &owner_of(&subject), Instant::now()) {
        Some(_) => {
            map.remove(&id);
            StatusCode::NO_CONTENT.into_response()
        }
        None => http_error(StatusCode::NOT_FOUND, "unknown or ended MCP session"),
    }
}

/// Live HTTP MCP sessions within [`SESSION_IDLE_TTL`] (sweeping expired ones).
pub fn sessions_live() -> usize {
    let mut map = lock_sessions();
    let now = Instant::now();
    map.retain(|_, e| now.saturating_duration_since(e.last_used) <= SESSION_IDLE_TTL);
    map.len()
}

/// Prometheus exposition lines for MCP sessions and result cursors (#2548).
pub fn render_metrics() -> String {
    let live = sessions_live();
    let pool = crate::mcp::resources::CursorPool::global();
    let cursor_bytes = pool.bytes_used();
    let cursor_evictions = pool.evictions_total();
    format!(
        "# HELP samyama_mcp_sessions_live Live HTTP MCP sessions within the idle timeout.\n\
         # TYPE samyama_mcp_sessions_live gauge\n\
         samyama_mcp_sessions_live {live}\n\
         # HELP samyama_mcp_cursor_bytes Approximate in-memory bytes held by live MCP result cursors across all sessions.\n\
         # TYPE samyama_mcp_cursor_bytes gauge\n\
         samyama_mcp_cursor_bytes {cursor_bytes}\n\
         # HELP samyama_mcp_cursor_evictions_total MCP result cursors evicted under the per-session cap or process-wide cursor memory budget.\n\
         # TYPE samyama_mcp_cursor_evictions_total counter\n\
         samyama_mcp_cursor_evictions_total {cursor_evictions}\n{}",
        crate::mcp::guard::render_metrics()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(owner: Option<&str>, at: Instant) -> Entry {
        Entry { session: Session::default(), last_used: at, owner: owner.map(str::to_string) }
    }

    #[test]
    fn a_misspelt_guard_mode_leaves_the_guard_on() {
        assert_eq!(injection_guard_from(None), GuardMode::Wrap);
        assert_eq!(injection_guard_from(Some("off")), GuardMode::Off);
        assert_eq!(injection_guard_from(Some("wrap-all")), GuardMode::WrapAll);
        for typo in ["of", "OFF", "", "none"] {
            assert_eq!(injection_guard_from(Some(typo)), GuardMode::Wrap, "{typo:?}");
        }
    }

    #[test]
    fn metrics_carry_the_guards_counters() {
        let m = render_metrics();
        assert!(m.contains("samyama_mcp_cursor_evictions_total ") && m.contains("samyama_mcp_injection_warnings_total{symptom=\"tool_call\"} "), "{m}");
        assert!(m.ends_with('\n') && !m.contains("\n\n"), "{m:?}");
    }

    #[test]
    fn a_session_is_only_found_by_the_credential_that_started_it() {
        let t0 = Instant::now();
        let mut map = HashMap::from([("s".to_string(), entry(Some("ann"), t0))]);
        assert!(live_session(&mut map, "s", &Some("ann".into()), t0).is_some());
        assert!(live_session(&mut map, "s", &Some("bob".into()), t0).is_none());
        assert!(live_session(&mut map, "s", &None, t0).is_none());
        assert!(live_session(&mut map, "nope", &Some("ann".into()), t0).is_none());
        assert!(map.contains_key("s"), "another credential's look does not end it");
    }

    #[test]
    fn a_session_idle_past_the_limit_is_gone() {
        let t0 = Instant::now();
        let mut map = HashMap::from([("s".to_string(), entry(None, t0))]);
        assert!(live_session(&mut map, "s", &None, t0 + SESSION_IDLE_TTL).is_some(), "exactly the limit is still live");
        let later = t0 + SESSION_IDLE_TTL + Duration::from_secs(1);
        assert!(live_session(&mut map, "s", &None, later).is_none());
        assert!(map.is_empty(), "and it is dropped");
    }

    #[test]
    fn making_room_drops_idle_sessions_then_the_least_recently_used() {
        let t0 = Instant::now();
        let mut map: HashMap<String, Entry> = (0..MAX_SESSIONS)
            .map(|i| (format!("s{i}"), entry(None, t0 + Duration::from_secs(i as u64))))
            .collect();
        make_room(&mut map, t0 + Duration::from_secs(MAX_SESSIONS as u64));
        assert_eq!(map.len(), MAX_SESSIONS - 1);
        assert!(!map.contains_key("s0"), "the least recently used goes");
        // Far later, every one is idle: all go, and nothing else is needed.
        make_room(&mut map, t0 + SESSION_IDLE_TTL + Duration::from_secs(10 * MAX_SESSIONS as u64));
        assert!(map.is_empty());
    }

    #[test]
    fn the_tool_mode_variable_falls_back_to_auto() {
        assert_eq!(tool_mode_from(None), None);
        assert_eq!(tool_mode_from(Some("lazy")), Some(ToolMode::Lazy));
        assert_eq!(tool_mode_from(Some("auto")), None);
        assert_eq!(tool_mode_from(Some("sideways")), None, "an unknown mode is auto, not a failure");
    }

    #[test]
    fn per_owner_cap_evicts_only_that_owners_oldest_session() {
        let t0 = Instant::now();
        let mut map = HashMap::new();
        map.insert("bob-0".into(), entry(Some("bob"), t0));
        for i in 0..4 {
            make_room_for(&mut map, &Some("ann".into()), 3, t0 + Duration::from_secs(1 + i));
            map.insert(format!("ann-{i}"), entry(Some("ann"), t0 + Duration::from_secs(1 + i)));
        }
        assert!(map.contains_key("bob-0"), "bob's older session is untouched");
        assert!(!map.contains_key("ann-0"), "ann's own LRU session was evicted");
        assert_eq!(map.values().filter(|e| e.owner.as_deref() == Some("ann")).count(), 3);
    }

    #[test]
    fn max_sessions_per_owner_parses_or_falls_back_to_default() {
        assert_eq!(max_sessions_per_owner_from(None), MAX_SESSIONS_PER_OWNER);
        assert_eq!(max_sessions_per_owner_from(Some("16")), 16);
        assert_eq!(max_sessions_per_owner_from(Some("0")), MAX_SESSIONS_PER_OWNER);
        assert_eq!(max_sessions_per_owner_from(Some("nope")), MAX_SESSIONS_PER_OWNER);
    }
}

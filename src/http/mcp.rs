//! `POST /mcp`: the engine's MCP server over Streamable HTTP (#2215).
//!
//! One JSON-RPC message per request, answered with one JSON response, which
//! is the JSON form of MCP's Streamable HTTP transport; a notification is
//! accepted with 202 and no body. This server never sends requests of its own
//! to the client, so it opens no event stream and `GET /mcp` is not served.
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

fn json_response(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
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
    let mut server = server().clone();
    server.config.time_limit = state.query_time_limit("default").or(server.config.time_limit);
    let store = crate::store_lock::read(&state.store).await;
    match server.handle_text(&body, &store, &state.engine) {
        Some(reply) => json_response(StatusCode::OK, reply),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

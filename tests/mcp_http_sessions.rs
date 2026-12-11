//! MCP sessions over Streamable HTTP (#2215 part 2): `initialize` hands out an
//! `Mcp-Session-Id`, a `lazy` session keeps the tools it has found across
//! requests, a call that adds tools is answered with a `list_changed`
//! notification in an event stream when the client accepts one, an unknown
//! session is a 404, and `DELETE /mcp` ends one.
//!
//! The server's tool mode is read from `SAMYAMA_MCP_TOOL_MODE` once per
//! process; every test here wants `lazy`, so each sets it the same way before
//! building a router.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::GraphStore;
use samyama::http::server::HttpServer;
use serde_json::{json, Value};
use std::sync::{Arc, Once};
use tokio::sync::RwLock;
use tower::ServiceExt;

fn lazy_app() -> axum::Router {
    static LAZY: Once = Once::new();
    LAZY.call_once(|| std::env::set_var("SAMYAMA_MCP_TOOL_MODE", "lazy"));
    HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0).router()
}

struct Reply {
    status: StatusCode,
    session: Option<String>,
    content_type: Option<String>,
    text: String,
}

async fn send(app: &axum::Router, method: &str, body: Option<&Value>, session: Option<&str>, accept_stream: bool) -> Reply {
    let mut b = Request::builder().method(method).uri("/mcp").header("content-type", "application/json");
    if let Some(s) = session {
        b = b.header("mcp-session-id", s);
    }
    if accept_stream {
        b = b.header("accept", "application/json, text/event-stream");
    }
    let body = body.map(|v| Body::from(v.to_string())).unwrap_or_else(Body::empty);
    let res = app.clone().oneshot(b.body(body).unwrap()).await.unwrap();
    let header = |name: &str| res.headers().get(name).map(|v| v.to_str().unwrap().to_string());
    let (session, content_type) = (header("mcp-session-id"), header("content-type"));
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    Reply { status, session, content_type, text: String::from_utf8(bytes.to_vec()).unwrap() }
}

fn tool_names(reply: &Reply) -> Vec<String> {
    let v: Value = serde_json::from_str(&reply.text).unwrap();
    v["result"]["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap().to_string()).collect()
}

fn search(id: u64) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {
        "name": "samyama_search_tools", "arguments": {"intent_query": "graph schema labels", "k": 1}}})
}

const LIST: &str = r#"{"jsonrpc":"2.0","id":9,"method":"tools/list"}"#;

async fn initialize(app: &axum::Router) -> String {
    let init = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}});
    let r = send(app, "POST", Some(&init), None, false).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text);
    let v: Value = serde_json::from_str(&r.text).unwrap();
    assert_eq!(v["result"]["capabilities"]["tools"]["listChanged"], true);
    r.session.expect("initialize answers with an Mcp-Session-Id")
}

#[tokio::test]
async fn a_lazy_session_keeps_what_it_found_across_requests_and_a_new_one_does_not_see_it() {
    let app = lazy_app();
    let list: Value = serde_json::from_str(LIST).unwrap();
    let id = initialize(&app).await;

    let before = send(&app, "POST", Some(&list), Some(&id), false).await;
    assert_eq!(tool_names(&before), ["samyama_search_tools", "samyama_read_resource"]);
    assert!(before.session.is_none(), "only initialize hands out an id");

    // Found in one request, listed in the next.
    let r = send(&app, "POST", Some(&search(2)), Some(&id), false).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.content_type.as_deref(), Some("application/json"), "no stream asked for, so plain JSON");
    let after = send(&app, "POST", Some(&list), Some(&id), false).await;
    assert_eq!(tool_names(&after), ["samyama_search_tools", "graph_discover_schema", "samyama_read_resource"]);

    // A second session starts from one tool, and a request with no session
    // is served on its own.
    let other = initialize(&app).await;
    assert_ne!(other, id);
    assert_eq!(tool_names(&send(&app, "POST", Some(&list), Some(&other), false).await), ["samyama_search_tools", "samyama_read_resource"]);
    assert_eq!(tool_names(&send(&app, "POST", Some(&list), None, false).await), ["samyama_search_tools", "samyama_read_resource"]);
}

#[tokio::test]
async fn a_call_that_adds_tools_streams_list_changed_before_its_response() {
    let app = lazy_app();
    let id = initialize(&app).await;

    let r = send(&app, "POST", Some(&search(2)), Some(&id), true).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.content_type.as_deref(), Some("text/event-stream"));
    let events: Vec<Value> = r
        .text
        .split("\n\n")
        .filter(|e| !e.trim().is_empty())
        .map(|e| {
            assert!(e.starts_with("event: message\ndata: "), "{e:?}");
            serde_json::from_str(e.trim_start_matches("event: message\ndata: ")).unwrap()
        })
        .collect();
    assert_eq!(events.len(), 2, "{}", r.text);
    assert_eq!(events[0], json!({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}));
    assert_eq!(events[1]["id"], 2);
    assert_eq!(events[1]["result"]["isError"], false);

    // Nothing new the second time: a plain JSON answer, even though a stream
    // is accepted.
    let again = send(&app, "POST", Some(&search(3)), Some(&id), true).await;
    assert_eq!(again.content_type.as_deref(), Some("application/json"));
}

#[tokio::test]
async fn an_unknown_session_is_a_404_and_delete_ends_a_session() {
    let app = lazy_app();
    let list: Value = serde_json::from_str(LIST).unwrap();

    let r = send(&app, "POST", Some(&list), Some("never-issued"), false).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND, "{}", r.text);
    assert!(r.text.contains("initialize again"));
    // An empty id names no session the server knows: a 404, not a request
    // without a session (api-fuzz sent DELETE with an empty header).
    assert_eq!(send(&app, "POST", Some(&list), Some(""), false).await.status, StatusCode::NOT_FOUND);
    assert_eq!(send(&app, "DELETE", None, Some(""), false).await.status, StatusCode::NOT_FOUND);

    let id = initialize(&app).await;
    assert_eq!(send(&app, "POST", Some(&list), Some(&id), false).await.status, StatusCode::OK);
    assert_eq!(send(&app, "DELETE", None, Some(&id), false).await.status, StatusCode::NO_CONTENT);
    assert_eq!(send(&app, "POST", Some(&list), Some(&id), false).await.status, StatusCode::NOT_FOUND, "ended");
    assert_eq!(send(&app, "DELETE", None, Some(&id), false).await.status, StatusCode::NOT_FOUND);
    assert_eq!(send(&app, "DELETE", None, None, false).await.status, StatusCode::BAD_REQUEST);
}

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
    assert_eq!(tool_names(&before), ["samyama_search_tools", "samyama_execute_plan", "samyama_read_resource"]);
    assert!(before.session.is_none(), "only initialize hands out an id");

    // Found in one request, listed in the next.
    let r = send(&app, "POST", Some(&search(2)), Some(&id), false).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.content_type.as_deref(), Some("application/json"), "no stream asked for, so plain JSON");
    let after = send(&app, "POST", Some(&list), Some(&id), false).await;
    assert_eq!(tool_names(&after), ["samyama_search_tools", "samyama_execute_plan", "graph_discover_schema", "samyama_read_resource"]);

    // A second session starts from one tool, and a request with no session
    // is served on its own.
    let other = initialize(&app).await;
    assert_ne!(other, id);
    assert_eq!(tool_names(&send(&app, "POST", Some(&list), Some(&other), false).await), ["samyama_search_tools", "samyama_execute_plan", "samyama_read_resource"]);
    assert_eq!(tool_names(&send(&app, "POST", Some(&list), None, false).await), ["samyama_search_tools", "samyama_execute_plan", "samyama_read_resource"]);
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

fn authed_app() -> (axum::Router, &'static str, &'static str) {
    use samyama::auth::Credential;
    use sha2::{Digest, Sha256};

    let _ = lazy_app();
    let hex = |t: &str| -> String {
        Sha256::digest(t.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
    };
    let alice_tok = "alice-read-token";
    let bob_tok = "bob-read-token";
    let creds = vec![
        Credential::parse(&format!("alice:{}:roles=read", hex(alice_tok))).unwrap().unwrap(),
        Credential::parse(&format!("bob:{}:roles=read", hex(bob_tok))).unwrap().unwrap(),
    ];
    let store = Arc::new(RwLock::new(GraphStore::new()));
    (
        HttpServer::new(store, 0).with_credentials(creds).router(),
        alice_tok,
        bob_tok,
    )
}

async fn send_as(
    app: &axum::Router,
    uri: &str,
    method: &str,
    bearer: &str,
    body: Option<&Value>,
    session: Option<&str>,
) -> Reply {
    let mut b = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {bearer}"))
        .header("content-type", "application/json");
    if let Some(s) = session {
        b = b.header("mcp-session-id", s);
    }
    let body = body.map(|v| Body::from(v.to_string())).unwrap_or_else(Body::empty);
    let res = app.clone().oneshot(b.body(body).unwrap()).await.unwrap();
    let header = |name: &str| res.headers().get(name).map(|v| v.to_str().unwrap().to_string());
    let (session, content_type) = (header("mcp-session-id"), header("content-type"));
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    Reply { status, session, content_type, text: String::from_utf8(bytes.to_vec()).unwrap() }
}

#[tokio::test]
async fn one_credential_opening_many_sessions_cannot_evict_another_credentials_session() {
    let (app, alice, bob) = authed_app();
    let init = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}});

    let bob_init = send_as(&app, "/mcp", "POST", bob, Some(&init), None).await;
    assert_eq!(bob_init.status, StatusCode::OK, "{}", bob_init.text);
    let bob_sid = bob_init.session.expect("bob session id");

    // Bob generates a paged result cursor in his session.
    let cut = json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
        "name": "graph_query_readonly",
        "arguments": {"cypher": "UNWIND range(1, 50) AS i RETURN i"}
    }});
    let cut_reply = send_as(&app, "/mcp", "POST", bob, Some(&cut), Some(&bob_sid)).await;
    assert_eq!(cut_reply.status, StatusCode::OK, "{}", cut_reply.text);
    let cut_json: Value = serde_json::from_str(&cut_reply.text).unwrap();
    let cursor_uri = cut_json["result"]["structuredContent"]["resource_uri"]
        .as_str()
        .expect("bob cursor uri")
        .to_string();

    // Alice opens more than MAX_SESSIONS (1,024) sessions with her Read credential.
    let mut alice_sids = Vec::with_capacity(1100);
    for _ in 0..1100 {
        let r = send_as(&app, "/mcp", "POST", alice, Some(&init), None).await;
        assert_eq!(r.status, StatusCode::OK);
        alice_sids.push(r.session.expect("alice session id"));
    }

    // Bob's session and cursor MUST still be alive (no cross-credential eviction).
    let read_cursor = json!({"jsonrpc": "2.0", "id": 3, "method": "resources/read", "params": {"uri": format!("{cursor_uri}?offset=20&limit=5")}});
    let bob_read = send_as(&app, "/mcp", "POST", bob, Some(&read_cursor), Some(&bob_sid)).await;
    assert_eq!(bob_read.status, StatusCode::OK, "bob's session must survive alice's flood: {}", bob_read.text);
    let bob_page: Value = serde_json::from_str(&bob_read.text).unwrap();
    assert!(bob_page.get("error").is_none(), "bob's cursor must survive: {bob_page}");

    // Alice's oldest sessions were evicted under her own per-owner cap, while her newest stays live.
    let list: Value = serde_json::from_str(LIST).unwrap();
    assert_eq!(
        send_as(&app, "/mcp", "POST", alice, Some(&list), Some(&alice_sids[0])).await.status,
        StatusCode::NOT_FOUND,
        "alice's oldest session must be evicted past her per-owner cap"
    );
    assert_eq!(
        send_as(&app, "/mcp", "POST", alice, Some(alice_sids.last().map(|_| &list).unwrap()), alice_sids.last().map(String::as_str)).await.status,
        StatusCode::OK,
        "alice's newest session stays live"
    );
}

#[tokio::test]
async fn metrics_expose_live_mcp_sessions_cursor_bytes_and_evictions() {
    let (app, alice, _) = authed_app();
    let init = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}});
    let sid = send_as(&app, "/mcp", "POST", alice, Some(&init), None).await.session.unwrap();
    let cut = json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
        "name": "graph_query_readonly",
        "arguments": {"cypher": "UNWIND range(1, 50) AS i RETURN i"}
    }});
    assert_eq!(send_as(&app, "/mcp", "POST", alice, Some(&cut), Some(&sid)).await.status, StatusCode::OK);

    let m = send_as(&app, "/metrics", "GET", alice, None, None).await;
    assert_eq!(m.status, StatusCode::OK);
    for (name, kind) in [
        ("samyama_mcp_sessions_live", "gauge"),
        ("samyama_mcp_cursor_bytes", "gauge"),
        ("samyama_mcp_cursor_evictions_total", "counter"),
    ] {
        assert!(m.text.contains(&format!("# HELP {name} ")), "missing HELP for {name}:\n{}", m.text);
        assert!(m.text.contains(&format!("# TYPE {name} {kind}\n")), "missing TYPE for {name}:\n{}", m.text);
    }
}

/// A graph whose `collect()` of every abstract is one ~5 MB row: over the
/// default `max_row_bytes` (4 MiB) (#2608).
fn huge_row_app() -> axum::Router {
    static LAZY: Once = Once::new();
    LAZY.call_once(|| std::env::set_var("SAMYAMA_MCP_TOOL_MODE", "lazy"));
    let mut store = GraphStore::new();
    for i in 0..5 {
        let p = store.create_node("Paper");
        store
            .set_node_property("default", p, "abstract", samyama::graph::PropertyValue::String(i.to_string().repeat(1 << 20)))
            .unwrap();
    }
    HttpServer::new(Arc::new(RwLock::new(store)), 0).router()
}

fn collect_all(id: u64) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {
        "name": "graph_query_readonly",
        "arguments": {"cypher": "MATCH (p:Paper) RETURN collect(p.abstract) AS a"}}})
}

#[tokio::test]
async fn a_row_over_max_row_bytes_is_not_sent_with_or_without_a_session() {
    let app = huge_row_app();
    let id = initialize(&app).await;
    for session in [None, Some(id.as_str())] {
        let r = send(&app, "POST", Some(&collect_all(2)), session, false).await;
        assert_eq!(r.status, StatusCode::OK);
        assert!(r.text.len() < 16 * 1024, "session {session:?}: the 5 MB row was sent ({} bytes)", r.text.len());
        let v: Value = serde_json::from_str(&r.text).unwrap();
        let out = &v["result"]["structuredContent"];
        assert_eq!(out["truncated_by"], "max_row_bytes", "session {session:?}: {out}");
        assert_eq!(out["rows"], json!([]));
        assert!(out.get("resource_uri").is_none(), "session {session:?}: no cursor holds the row: {out}");
        assert!(out["row_bytes"].as_u64().unwrap() > 5_000_000, "{out}");
    }
}

#[test]
fn max_row_bytes_env_parses_or_falls_back_to_the_default() {
    use samyama::http::mcp::max_row_bytes_from;
    use samyama::mcp::DEFAULT_MAX_ROW_BYTES;
    assert_eq!(max_row_bytes_from(None), DEFAULT_MAX_ROW_BYTES);
    assert_eq!(max_row_bytes_from(Some("65536")), 65_536);
    assert_eq!(max_row_bytes_from(Some(" 1024 ")), 1024);
    for bad in ["0", "-1", "lots", ""] {
        assert_eq!(max_row_bytes_from(Some(bad)), DEFAULT_MAX_ROW_BYTES, "{bad:?}");
    }
}

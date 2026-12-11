//! `POST /mcp`, the MCP server over Streamable HTTP (#2215).
//!
//! Through the real router: a tool call reads the server's live graph, a
//! notification is accepted with 202 and no body, and the route is behind
//! the server's credentials like every other.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::GraphStore;
use samyama::http::server::{read_credentials, HttpServer};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::RwLock;
use tower::ServiceExt;

fn post(body: &Value, bearer: Option<&str>) -> Request<Body> {
    let mut b = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header("content-type", "application/json");
    if let Some(t) = bearer {
        b = b.header("authorization", format!("Bearer {t}"));
    }
    b.body(Body::from(body.to_string())).unwrap()
}

async fn send(app: &axum::Router, req: Request<Body>) -> (StatusCode, Option<Value>) {
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    // The 401 from the credential layer is not this route's JSON; read leniently.
    let body = serde_json::from_slice(&bytes).ok();
    (status, body)
}

#[tokio::test]
async fn a_tool_call_reads_the_live_graph_and_a_notification_gets_202() {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let app = HttpServer::new(store.clone(), 0).router();
    let count = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
        "name": "graph_query_readonly", "arguments": {"cypher": "MATCH (n:City) RETURN count(n) AS c"}}});

    let (status, body) = send(&app, post(&count, None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.unwrap()["result"]["structuredContent"]["rows"], json!([{"c": 0}]));

    // Written through the engine, read through MCP: the same store.
    samyama::query::QueryEngine::new()
        .execute_mut("CREATE (:City {name: 'Pune'}), (:City {name: 'Hyderabad'})", &mut *store.write().await, "default")
        .unwrap();
    let (_, body) = send(&app, post(&count, None)).await;
    assert_eq!(body.unwrap()["result"]["structuredContent"]["rows"], json!([{"c": 2}]));

    let (status, body) = send(&app, post(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}), None)).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(body.is_none(), "a notification has no reply");

    // A write through the read-only tool changes nothing.
    let write = json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
        "name": "graph_query_readonly", "arguments": {"cypher": "MATCH (n) DETACH DELETE n"}}});
    let (_, body) = send(&app, post(&write, None)).await;
    assert_eq!(body.unwrap()["result"]["isError"], true);
    assert_eq!(store.read().await.node_count(), 2);
}

#[tokio::test]
async fn the_route_needs_a_credential_when_the_server_has_them() {
    use sha2::{Digest, Sha256};
    let token = "mcp-test-token";
    let digest: String = Sha256::digest(token.as_bytes()).iter().map(|b| format!("{b:02x}")).collect();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("creds.txt");
    std::fs::write(&file, format!("agent:{digest}\n")).unwrap();
    let app = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0)
        .with_credentials(read_credentials(&file).unwrap())
        .router();
    let ping = json!({"jsonrpc": "2.0", "id": 1, "method": "ping"});
    let (status, _) = send(&app, post(&ping, None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, body) = send(&app, post(&ping, Some(token))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.unwrap()["result"], json!({}));
}

#[tokio::test]
async fn a_body_that_is_not_a_message_to_the_server_is_a_400_and_a_failing_request_a_200() {
    let app = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0).router();
    let raw = |body: &str| {
        Request::builder()
            .method("POST")
            .uri("/mcp")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    };
    // Each breaks one constraint of the documented request body; the reason
    // names it, in the server's {"error": "..."} shape.
    for (body, reason) in [
        ("{not json", "not JSON"),
        (r#"[{"jsonrpc":"2.0","id":1,"method":"ping"}]"#, "batches are not served"),
        (r#"{"jsonrpc":"1.0","id":1,"method":"ping"}"#, "jsonrpc must be"),
        (r#"{"id":1,"method":"ping"}"#, "jsonrpc must be"),
        (r#"{"jsonrpc":"2.0","id":1}"#, "method must be a string"),
        (r#"{"jsonrpc":"2.0","id":1,"result":{}}"#, "takes no responses"),
        (r#"{"jsonrpc":"2.0","id":1,"method":7}"#, "method must be a string"),
        (r#"{"jsonrpc":"2.0","id":1,"method":"ping","params":[1]}"#, "params must be an object"),
        (r#"{"jsonrpc":"2.0","method":"notifications/initialized","params":"x"}"#, "params must be an object"),
    ] {
        let (status, out) = send(&app, raw(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        let error = out.as_ref().and_then(|v| v["error"].as_str()).unwrap_or_default().to_string();
        assert!(error.contains(reason), "{body}: {error:?}");
    }
    // Well formed but failing: a JSON-RPC error in a 200, as before.
    let (status, out) = send(&app, raw(r#"{"jsonrpc":"2.0","id":4,"method":"nope"}"#)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(out.unwrap()["error"]["code"], -32601);
}

#[tokio::test]
async fn a_page_from_another_origin_is_refused_and_a_local_one_is_not() {
    // DNS rebinding (Streamable HTTP, "Security Warning"): a browser on a page
    // whose name now resolves to 127.0.0.1 sends that page's Origin.
    let app = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0)
        .with_allowed_origins(vec!["https://console.example.com".into()])
        .router();
    let ping = json!({"jsonrpc": "2.0", "id": 1, "method": "ping"});
    let from = |origin: &str, host: &str| {
        let mut req = post(&ping, None);
        req.headers_mut().insert("origin", origin.parse().unwrap());
        req.headers_mut().insert("host", host.parse().unwrap());
        req
    };
    for (origin, host) in [
        ("http://evil.example", "evil.example"),
        ("http://evil.example", "localhost:8080"),
        ("http://localhost.evil.example", "localhost:8080"),
        ("http://127.0.0.1.evil.example:8080", "127.0.0.1:8080"),
        ("http://[::1].evil.example", "localhost"),
        ("null", "localhost:8080"),
        ("https://console.example.com.evil", "localhost"),
    ] {
        let (status, body) = send(&app, from(origin, host)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{origin}");
        let error = body.as_ref().and_then(|b| b["error"].as_str()).unwrap_or_default();
        assert!(error.contains(origin), "the refusal names the origin: {error:?}");
    }
    for origin in [
        "http://localhost",
        "http://localhost:8080",
        "http://127.0.0.1:8080",
        "https://127.0.0.1",
        "http://[::1]:8080",
        "https://console.example.com",
    ] {
        let (status, body) = send(&app, from(origin, "localhost:8080")).await;
        assert_eq!(status, StatusCode::OK, "{origin}");
        assert_eq!(body.unwrap()["result"], json!({}), "{origin}");
    }
    // No Origin: a client that is not a browser, as every test above uses.
    let (status, _) = send(&app, post(&ping, None)).await;
    assert_eq!(status, StatusCode::OK);
    // Ending a session is guarded the same way.
    let end = Request::builder()
        .method("DELETE")
        .uri("/mcp")
        .header("mcp-session-id", "any")
        .header("origin", "http://evil.example")
        .body(Body::empty())
        .unwrap();
    let (status, _) = send(&app, end).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn a_browser_on_an_allowed_origin_can_read_the_session_id() {
    let app = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0)
        .with_allowed_origins(vec!["https://console.example.com".into()])
        .router();
    let init = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}});
    let mut req = post(&init, None);
    req.headers_mut().insert("origin", "https://console.example.com".parse().unwrap());
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let exposed = res.headers().get("access-control-expose-headers").map(|v| v.to_str().unwrap().to_lowercase());
    assert!(exposed.as_deref().unwrap_or_default().contains("mcp-session-id"), "{exposed:?}");
}

#[tokio::test]
async fn a_session_is_only_served_to_the_credential_that_started_it() {
    use sha2::{Digest, Sha256};
    let digest = |t: &str| -> String { Sha256::digest(t.as_bytes()).iter().map(|b| format!("{b:02x}")).collect() };
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("creds.txt");
    std::fs::write(&file, format!("ann:{}\nbob:{}\n", digest("ann-token"), digest("bob-token"))).unwrap();
    let app = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0)
        .with_credentials(read_credentials(&file).unwrap())
        .router();
    let init = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}});
    let res = app.clone().oneshot(post(&init, Some("ann-token"))).await.unwrap();
    let id = res.headers().get("mcp-session-id").unwrap().to_str().unwrap().to_string();
    let ping = json!({"jsonrpc": "2.0", "id": 2, "method": "ping"});
    let in_session = |token: &str| {
        let mut req = post(&ping, Some(token));
        req.headers_mut().insert("mcp-session-id", id.parse().unwrap());
        req
    };
    let (status, _) = send(&app, in_session("bob-token")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "bob cannot use ann's session");
    let end = |token: &str| {
        Request::builder()
            .method("DELETE")
            .uri("/mcp")
            .header("mcp-session-id", id.as_str())
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap()
    };
    let (status, _) = send(&app, end("bob-token")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "nor end it");
    let (status, _) = send(&app, in_session("ann-token")).await;
    assert_eq!(status, StatusCode::OK, "ann still can");
    let (status, _) = send(&app, end("ann-token")).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

/// A store with 50 rows' worth of items, so a full read is cut.
fn items() -> Arc<RwLock<GraphStore>> {
    let engine = samyama::query::QueryEngine::new();
    let mut store = GraphStore::new();
    engine.execute_mut("UNWIND range(1, 50) AS i CREATE (:Item {n: i})", &mut store, "default").unwrap();
    Arc::new(RwLock::new(store))
}

fn in_session(body: &Value, bearer: Option<&str>, session: Option<&str>) -> Request<Body> {
    let mut req = post(body, bearer);
    if let Some(s) = session {
        req.headers_mut().insert("mcp-session-id", s.parse().unwrap());
    }
    req
}

async fn initialize(app: &axum::Router, bearer: Option<&str>) -> String {
    let init = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}});
    let res = app.clone().oneshot(post(&init, bearer)).await.unwrap();
    res.headers().get("mcp-session-id").unwrap().to_str().unwrap().to_string()
}

#[tokio::test]
async fn a_cut_answer_over_http_pages_within_its_session_only() {
    let app = HttpServer::new(items(), 0).router();
    let id = initialize(&app, None).await;
    let query = json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "graph_query_readonly",
        "arguments": {"cypher": "MATCH (i:Item) RETURN i.n AS n ORDER BY n"}}});
    let (status, body) = send(&app, in_session(&query, None, Some(&id))).await;
    assert_eq!(status, StatusCode::OK);
    let answer = &body.unwrap()["result"]["structuredContent"];
    let uri = answer["resource_uri"].as_str().expect("a session's cut answer has a resource_uri").to_string();
    assert_eq!(answer["summary"]["n"]["max"], 50.0);

    let read = |session: Option<&str>| {
        in_session(&json!({"jsonrpc": "2.0", "id": 3, "method": "resources/read", "params": {"uri": format!("{uri}?offset=45")}}), None, session)
    };
    let (_, body) = send(&app, read(Some(&id))).await;
    let page: Value = serde_json::from_str(body.unwrap()["result"]["contents"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(page["rows"], json!([{"n": 46}, {"n": 47}, {"n": 48}, {"n": 49}, {"n": 50}]));

    // Another session, or none, cannot read it.
    let other = initialize(&app, None).await;
    let (_, body) = send(&app, read(Some(&other))).await;
    assert_eq!(body.unwrap()["error"]["code"], -32002);
    let (_, body) = send(&app, read(None)).await;
    assert_eq!(body.unwrap()["error"]["code"], -32002);

    // Without a session the answer says how to get one.
    let (_, body) = send(&app, in_session(&query, None, None)).await;
    let answer = &body.unwrap()["result"]["structuredContent"];
    assert!(answer.get("resource_uri").is_none());
    assert!(answer["paging"].as_str().unwrap().contains("Mcp-Session-Id"));
}

#[tokio::test]
async fn the_slow_query_log_over_http_is_an_operators_only() {
    use sha2::{Digest, Sha256};
    let digest = |t: &str| -> String { Sha256::digest(t.as_bytes()).iter().map(|b| format!("{b:02x}")).collect() };
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("creds.txt");
    std::fs::write(&file, format!("reader:{}:roles=read\nop:{}:roles=admin\n", digest("reader-token"), digest("op-token"))).unwrap();
    let app = HttpServer::new(items(), 0).with_credentials(read_credentials(&file).unwrap()).router();
    let read = json!({"jsonrpc": "2.0", "id": 1, "method": "resources/read", "params": {"uri": "samyama://default/diagnostics/slowlog"}});
    let (status, body) = send(&app, post(&read, Some("reader-token"))).await;
    assert_eq!(status, StatusCode::OK);
    let body = body.unwrap();
    assert_eq!(body["error"]["code"], -32002, "a reader is refused: {body}");
    assert!(body["error"]["message"].as_str().unwrap().contains("Admin"));
    let (_, body) = send(&app, post(&read, Some("op-token"))).await;
    let text = body.unwrap()["result"]["contents"][0]["text"].as_str().unwrap().to_string();
    assert!(serde_json::from_str::<Value>(&text).unwrap()["entries"].is_array());
    // resources/list follows the same rule.
    let list = json!({"jsonrpc": "2.0", "id": 2, "method": "resources/list"});
    let (_, body) = send(&app, post(&list, Some("reader-token"))).await;
    assert!(!body.unwrap().to_string().contains("slowlog"));
    let (_, body) = send(&app, post(&list, Some("op-token"))).await;
    assert!(body.unwrap().to_string().contains("slowlog"));
}

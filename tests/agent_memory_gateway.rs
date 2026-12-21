//! The external agent memory gateway over HTTP (#2133, Smriti Phase 5):
//! `/api/memory/messages`, `/api/memory/context`, `/api/memory/traces`,
//! called through the real router, the way an external agent would.
//!
//! Extraction runs on the mock provider (`NLQ_PROVIDER=mock`), whose answer to
//! the extraction signature is fixed: the entity "Orion" and the fact
//! "user works_on Orion". No model is called.
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::GraphStore;
use samyama::http::server::HttpServer;
use serde_json::{json, Value};
use tokio::sync::RwLock;
use tower::ServiceExt;

fn router() -> axum::Router {
    // No tenant manager: the extraction model comes from the environment.
    HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0).router()
}

async fn post(app: &axum::Router, path: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn messages_are_extracted_remembered_and_come_back_in_the_context() {
    std::env::set_var("NLQ_PROVIDER", "mock");
    let app = router();
    let (status, body) = post(
        &app,
        "/api/memory/messages",
        json!({
            "scope": {"agent_id": "ext-a", "session_id": "s1"},
            "messages": [
                {"role": "user", "content": "I am working on Orion this quarter", "timestamp": 10},
                {"role": "assistant", "content": "Noted", "timestamp": 20}
            ]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["extracted_entities"], 1, "{body}");
    assert_eq!(
        body["upserted_facts"].as_array().map(Vec::len),
        Some(1),
        "{body}"
    );

    let (status, ctx) = post(
        &app,
        "/api/memory/context",
        json!({"scope": {"agent_id": "ext-a", "session_id": "s1"},
               "query_text": "what does the user work on Orion", "token_budget": 400}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ctx}");
    let md = ctx["context_markdown"].as_str().unwrap_or_default();
    assert!(
        md.contains("works on Orion") || md.contains("works_on Orion"),
        "{md}"
    );

    let (_, other) = post(
        &app,
        "/api/memory/context",
        json!({"scope": {"agent_id": "ext-b", "session_id": "s2"},
               "query_text": "what does the user work on Orion", "token_budget": 400}),
    )
    .await;
    let md = other["context_markdown"].as_str().unwrap_or_default();
    assert!(
        !md.contains("Orion this quarter") && !md.contains("works"),
        "A's memory leaked to B:\n{md}"
    );
}

#[tokio::test]
async fn a_trace_is_recorded_over_http() {
    let app = router();
    let (status, body) = post(
        &app,
        "/api/memory/traces",
        json!({
            "scope": {"agent_id": "ext", "session_id": "s1"},
            "question": "what is the refund policy", "reward": 0.9,
            "calls": [{"tool": "search_kb", "latency_ms": 120}, {"tool": "summarise", "latency_ms": 300}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["tool_calls"], 2, "{body}");
    assert!(
        body["question_id"].as_str().is_some_and(|q| !q.is_empty()),
        "{body}"
    );
}

#[tokio::test]
async fn bad_requests_are_refused_with_a_json_error() {
    let app = router();
    for (path, body) in [
        (
            "/api/memory/messages",
            json!({"scope": {"agent_id": "a"}, "messages": [{"role": "user", "content": "x"}]}),
        ),
        (
            "/api/memory/messages",
            json!({"scope": {"session_id": "s"}, "messages": []}),
        ),
        (
            "/api/memory/context",
            json!({"scope": {}, "query_text": "x", "token_budget": 10}),
        ),
        (
            "/api/memory/traces",
            json!({"scope": {"session_id": "s"}, "question": "q", "calls": []}),
        ),
        (
            "/api/memory/traces",
            json!({"graph": "other", "scope": {"session_id": "s"}, "question": "q",
                                      "calls": [{"tool": "t"}]}),
        ),
    ] {
        let (status, answer) = post(&app, path, body.clone()).await;
        assert!(
            status.is_client_error(),
            "{path} {body} -> {status} {answer}"
        );
        assert!(
            answer["error"].is_string(),
            "{path}: not a JSON error: {answer}"
        );
    }
}

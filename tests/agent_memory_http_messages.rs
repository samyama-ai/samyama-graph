//! `POST /api/memory/messages` (#2133, Smriti Phase 5): an external agent sends
//! its raw turns, the model extracts entities and facts, and they are
//! remembered in the caller's scope. Called through the real router.
//!
//! Extraction runs on the mock provider (`NLQ_PROVIDER=mock`), whose answer to
//! the extraction signature is fixed: the entity "Orion" and the fact
//! "user works_on Orion". No model is called. nextest runs each test in its own
//! process, so setting the variable here touches no other test.
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::GraphStore;
use samyama::http::server::{read_credentials, Credential, HttpServer};
use serde_json::{json, Value};
use tokio::sync::RwLock;
use tower::ServiceExt;

fn credentials(lines: &str) -> Vec<Credential> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static N: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!("samyama-memmsg-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("temp dir");
    let path = dir.join(format!("creds-{}.txt", N.fetch_add(1, Ordering::Relaxed)));
    std::fs::write(&path, lines).expect("write");
    read_credentials(&path).expect("parse")
}

fn digest(token: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(token.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

async fn post(
    app: &axum::Router,
    path: &str,
    body: Value,
    bearer: Option<&str>,
) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header("content-type", "application/json");
    if let Some(t) = bearer {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let response = app
        .clone()
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn turns(agent: &str) -> Value {
    json!({
        "scope": {"agent_id": agent, "session_id": "s1"},
        "visibility": "private",
        "messages": [
            {"role": "user", "content": "I am working on Orion this quarter", "timestamp": 10},
            {"role": "assistant", "content": "Noted", "timestamp": 20}
        ]
    })
}

#[tokio::test]
async fn turns_are_extracted_remembered_and_come_back_only_to_their_agent() {
    std::env::set_var("NLQ_PROVIDER", "mock");
    let app = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0).router();

    let (status, body) = post(&app, "/api/memory/messages", turns("ext-a"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["extracted_entities"], 1, "{body}");
    assert_eq!(
        body["upserted_facts"].as_array().map(Vec::len),
        Some(1),
        "{body}"
    );

    let ask = |agent: &str| json!({"scope": {"agent_id": agent, "session_id": "s1"}, "query_text": "what does the user work on", "token_budget": 400});
    let (status, mine) = post(&app, "/api/memory/context", ask("ext-a"), None).await;
    assert_eq!(status, StatusCode::OK, "{mine}");
    let md = mine["context_markdown"].as_str().unwrap_or_default();
    assert!(
        md.contains("works_on Orion") || md.contains("works on Orion"),
        "{mine}"
    );

    let (_, theirs) = post(&app, "/api/memory/context", ask("ext-b"), None).await;
    let md = theirs["context_markdown"].as_str().unwrap_or_default();
    assert!(
        !md.contains("Orion"),
        "ext-a's private memory reached ext-b: {theirs}"
    );
}

#[tokio::test]
async fn a_request_the_model_should_not_see_is_refused_first() {
    std::env::set_var("NLQ_PROVIDER", "mock");
    let shared = Arc::new(RwLock::new(GraphStore::new()));
    let app = HttpServer::new(Arc::clone(&shared), 0).router();
    for body in [
        json!({"scope": {"agent_id": "a"}, "messages": [{"role": "user", "content": "x"}]}),
        json!({"scope": {"session_id": "s"}, "messages": []}),
        json!({"scope": {"session_id": "s"}, "messages": [{"role": "user", "content": "x"}], "visibility": "everyone"}),
        json!({"graph": "other", "scope": {"session_id": "s"}, "messages": [{"role": "user", "content": "x"}]}),
    ] {
        let (status, reply) = post(&app, "/api/memory/messages", body.clone(), None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body} -> {reply}");
    }
    assert_eq!(
        shared.read().await.node_count(),
        0,
        "a refused request wrote memory"
    );
}

#[tokio::test]
async fn it_needs_a_writer_of_this_tenant() {
    std::env::set_var("NLQ_PROVIDER", "mock");
    let creds = credentials(&format!(
        "reader:{}:tenant=default:roles=read\naway:{}:tenant=bravo:roles=write\nwriter:{}:tenant=default:roles=write\n",
        digest("reader-token"),
        digest("away-token"),
        digest("writer-token")
    ));
    let shared = Arc::new(RwLock::new(GraphStore::new()));
    let app = HttpServer::new(Arc::clone(&shared), 0)
        .with_credentials(creds)
        .router();

    for token in ["reader-token", "away-token"] {
        let (status, reply) = post(&app, "/api/memory/messages", turns("a"), Some(token)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{token}: {reply}");
    }
    assert_eq!(
        shared.read().await.node_count(),
        0,
        "a refused credential wrote memory"
    );
    let (status, reply) = post(
        &app,
        "/api/memory/messages",
        turns("a"),
        Some("writer-token"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
}

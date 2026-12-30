//! `POST /api/memory/context` (#2133, Smriti Phase 5): the HTTP form of
//! `agent.memory.compile_context`, called through the real router the way an
//! external agent would.
//!
//! It answers what the Cypher procedure answers, keeps #2133's scope rule (A's
//! private memory never reaches B, a shared namespace reaches both), refuses a
//! credential bound to another tenant, and writes nothing.
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::{GraphStore, PropertyValue};
use samyama::http::server::{read_credentials, Credential, HttpServer};
use samyama::query::QueryEngine;
use serde_json::{json, Value};
use tokio::sync::RwLock;
use tower::ServiceExt;

/// A store with A's private memory, B's private memory and a fact both share.
fn store() -> Arc<RwLock<GraphStore>> {
    let (mut s, engine) = (GraphStore::new(), QueryEngine::new());
    for (session, keys, content, fact) in [
        (
            "sa",
            ", agent_id: 'A', visibility: 'private'",
            "A plans the Orion launch",
            "launch code blue",
        ),
        (
            "sb",
            ", agent_id: 'B', visibility: 'private'",
            "B audits Orion",
            "audit due friday",
        ),
        (
            "sn",
            ", agent_id: 'A', namespace: 'team', visibility: 'shared'",
            "the team owns Orion",
            "owner is team",
        ),
    ] {
        let q = format!(
            "CALL agent.memory.remember('{session}', {{content: '{content}'{keys}}}, ['Orion'], \
             [{{subject: 'Orion', relation: 'note', object: '{fact}'}}], null) \
             YIELD episode_id RETURN episode_id"
        );
        engine
            .execute_mut(&q, &mut s, "default")
            .unwrap_or_else(|e| panic!("{q}: {e}"));
    }
    Arc::new(RwLock::new(s))
}

fn credentials(lines: &str) -> Vec<Credential> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static N: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!("samyama-memctx-{}", std::process::id()));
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

async fn post(app: &axum::Router, body: Value, bearer: Option<&str>) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method(Method::POST)
        .uri("/api/memory/context")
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

fn markdown(body: &Value) -> &str {
    body["context_markdown"].as_str().unwrap_or_default()
}

#[tokio::test]
async fn a_private_memory_reaches_only_its_agent_and_a_shared_one_reaches_both() {
    let app = HttpServer::new(store(), 0).router();
    let ask = |agent: &str| json!({"scope": {"agent_id": agent, "namespace": "team"}, "query_text": "Orion", "token_budget": 2000});

    let (status, a) = post(&app, ask("A"), None).await;
    assert_eq!(status, StatusCode::OK, "{a}");
    let (status, b) = post(&app, ask("B"), None).await;
    assert_eq!(status, StatusCode::OK, "{b}");

    assert!(
        markdown(&a).contains("launch code blue"),
        "A lost its own memory: {a}"
    );
    assert!(
        !markdown(&b).contains("launch code blue"),
        "A's private memory reached B: {b}"
    );
    assert!(
        !markdown(&a).contains("audit due friday"),
        "B's private memory reached A: {a}"
    );
    for body in [&a, &b] {
        assert!(
            markdown(body).contains("owner is team"),
            "the shared fact is missing: {body}"
        );
        assert!(!body["facts_used"].as_array().unwrap().is_empty(), "{body}");
        assert!(body["token_count"].as_u64().unwrap() > 0, "{body}");
    }
}

#[tokio::test]
async fn it_answers_what_the_cypher_procedure_answers() {
    let shared = store();
    let app = HttpServer::new(Arc::clone(&shared), 0).router();
    let (status, http) = post(
        &app,
        json!({"scope": {"agent_id": "A"}, "query_text": "Orion", "token_budget": 2000}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{http}");

    let s = shared.read().await;
    let batch = QueryEngine::new()
        .execute(
            "CALL agent.memory.compile_context({agent_id: 'A'}, 'Orion', 2000) \
             YIELD context_markdown, token_count RETURN context_markdown, token_count",
            &s,
        )
        .unwrap();
    let cypher_md = match batch.records[0]
        .get("context_markdown")
        .and_then(|v| v.as_property())
    {
        Some(PropertyValue::String(m)) => m.clone(),
        other => panic!("context_markdown was {other:?}"),
    };
    assert!(!cypher_md.is_empty());
    assert_eq!(
        markdown(&http),
        cypher_md,
        "HTTP and Cypher compiled different contexts"
    );
}

#[tokio::test]
async fn it_writes_nothing_and_refuses_what_it_cannot_answer() {
    let shared = store();
    let before = shared.read().await.node_count();
    let app = HttpServer::new(Arc::clone(&shared), 0).router();
    for (body, want) in [
        (
            json!({"scope": {}, "token_budget": 100}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"graph": "other", "scope": {"agent_id": "A"}, "token_budget": 100}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"scope": {"team": "x"}, "token_budget": 100}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"scope": {"agent_id": "A"}, "token_budget": 100}),
            StatusCode::OK,
        ),
        // JSON Schema calls 57.0 an integer, so the spec cannot refuse it (#2133).
        (
            json!({"scope": {"agent_id": "A"}, "token_budget": 57.0}),
            StatusCode::OK,
        ),
        (
            json!({"scope": {"agent_id": "A"}, "token_budget": 57.5}),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (status, reply) = post(&app, body.clone(), None).await;
        assert_eq!(status, want, "{body} -> {reply}");
    }
    assert_eq!(
        shared.read().await.node_count(),
        before,
        "compiling a context wrote to the graph"
    );
}

#[tokio::test]
async fn a_credential_bound_to_another_tenant_is_refused() {
    let creds = credentials(&format!(
        "home:{}:tenant=default:roles=read\naway:{}:tenant=bravo:roles=read\n",
        digest("home-token"),
        digest("away-token")
    ));
    let app = HttpServer::new(store(), 0).with_credentials(creds).router();
    let body = json!({"scope": {"agent_id": "A"}, "query_text": "Orion", "token_budget": 2000});

    let (status, _) = post(&app, body.clone(), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, reply) = post(&app, body.clone(), Some("away-token")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{reply}");
    assert!(!markdown(&reply).contains("launch code blue"));
    let (status, reply) = post(&app, body, Some("home-token")).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a reader of its own tenant was refused: {reply}"
    );
}

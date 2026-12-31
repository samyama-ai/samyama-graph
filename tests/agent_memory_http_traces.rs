//! `POST /api/memory/traces` (#2133, Smriti Phase 5): an external agent's tool
//! trajectory over HTTP, called through the real router. It lands as the same
//! telemetry and episode `CALL agent.memory.ingest_trace` writes, so
//! consolidation distils it as it does the engine's own runs.
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::GraphStore;
use samyama::http::server::{read_credentials, Credential, HttpServer};
use samyama::query::QueryEngine;
use serde_json::{json, Value};
use tokio::sync::RwLock;
use tower::ServiceExt;

fn credentials(lines: &str) -> Vec<Credential> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static N: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!("samyama-memtrace-{}", std::process::id()));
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
        .uri("/api/memory/traces")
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

fn trace(session: &str) -> Value {
    json!({
        "scope": {"agent_id": "ext", "session_id": session},
        "question": "what is the refund policy",
        "calls": [{"tool": "search", "latency_ms": 40}, {"tool": "read_policy", "latency_ms": 90, "token_cost": 300}],
        "reward": 0.9
    })
}

fn count(s: &GraphStore, q: &str) -> usize {
    QueryEngine::new().execute(q, s).unwrap().records.len()
}

#[tokio::test]
async fn traces_land_as_telemetry_and_consolidation_distils_them() {
    let shared = Arc::new(RwLock::new(GraphStore::new()));
    let app = HttpServer::new(Arc::clone(&shared), 0).router();
    for session in ["s1", "s2", "s3"] {
        let (status, body) = post(&app, trace(session), None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["tool_calls"], 2, "{body}");
    }
    {
        let s = shared.read().await;
        assert_eq!(
            count(
                &s,
                "MATCH (:AgentQuestion)-[u:USED_TOOL]->(:AgentTool) RETURN u"
            ),
            6,
            "one USED_TOOL edge per call per trace"
        );
        assert_eq!(count(&s, "MATCH (e:AgentEpisode) RETURN e"), 3);
    }
    let mut s = shared.write().await;
    QueryEngine::new()
        .execute_mut("CALL agent.memory.consolidate(null, null, null, false, null) YIELD run_id RETURN run_id",
                     &mut s, "default")
        .unwrap();
    assert!(
        count(&s, "MATCH (r:AgentProceduralRule) RETURN r") >= 1,
        "three successful traces posted over HTTP were not distilled into a rule"
    );
}

#[tokio::test]
async fn a_bad_trace_is_refused_and_writes_nothing() {
    let shared = Arc::new(RwLock::new(GraphStore::new()));
    let app = HttpServer::new(Arc::clone(&shared), 0).router();
    for body in [
        json!({"scope": {"agent_id": "a"}, "question": "q", "calls": [{"tool": "t"}]}),
        json!({"scope": {"session_id": "s"}, "question": "q", "calls": []}),
        json!({"scope": {"session_id": "s"}, "question": "q", "reward": 2, "calls": [{"tool": "t"}]}),
        json!({"scope": {"session_id": "s"}, "question": "q", "visibility": "everyone", "calls": [{"tool": "t"}]}),
        json!({"graph": "other", "scope": {"session_id": "s"}, "question": "q", "calls": [{"tool": "t"}]}),
        json!({"scope": {"session_id": "s"}, "question": "q", "calls": [{"tool": "t", "latency_ms": 40.5}]}),
        json!({"scope": {"session_id": "s"}, "question": "q", "observed_at": 10.5, "calls": [{"tool": "t"}]}),
    ] {
        let (status, reply) = post(&app, body.clone(), None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body} -> {reply}");
    }
    assert_eq!(
        shared.read().await.node_count(),
        0,
        "a refused trace wrote something"
    );
}

#[tokio::test]
async fn it_needs_a_writer_of_this_tenant() {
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
        let (status, reply) = post(&app, trace("s1"), Some(token)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{token}: {reply}");
    }
    assert_eq!(
        shared.read().await.node_count(),
        0,
        "a refused credential wrote a trace"
    );
    let (status, reply) = post(&app, trace("s1"), Some("writer-token")).await;
    assert_eq!(status, StatusCode::OK, "{reply}");
}

#[tokio::test]
async fn a_whole_number_written_with_a_decimal_point_is_taken() {
    // JSON Schema calls `40.0` an integer, so a client the spec accepts may send it.
    let shared = Arc::new(RwLock::new(GraphStore::new()));
    let app = HttpServer::new(Arc::clone(&shared), 0).router();
    let body = json!({
        "scope": {"session_id": "s"},
        "question": "q",
        "observed_at": 1000.0,
        "calls": [{"tool": "t", "latency_ms": 40.0, "token_cost": 300.0}]
    });
    let (status, reply) = post(&app, body, None).await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["tool_calls"], 1, "{reply}");
}

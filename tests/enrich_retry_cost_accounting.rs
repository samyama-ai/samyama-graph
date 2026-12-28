//! Regression test for #2690 (CH-AI-COST):
//! `/api/enrich` must count every model attempt and sum reported tokens + `cost_usd`
//! across repair retries and exhausted output-schema parse failures.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::routing::post;
use axum::Router;
use samyama::graph::GraphStore;
use samyama::http::handler::{enrich_handler, query_handler, set_enrich_policy_handler};
use samyama::http::server::AppState;
use samyama::query::QueryEngine;
use serde_json::{json, Value};
use tokio::sync::RwLock;
use tower::ServiceExt;

fn serve_canned_responses(responses: Vec<(u16, String)>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock llm");
    let addr = listener.local_addr().expect("local_addr");
    std::thread::spawn(move || {
        for (status, body) in responses {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let mut buf = [0u8; 16384];
            let _ = stream.read(&mut buf);
            let reason = if status == 200 { "OK" } else { "Error" };
            let reply = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(reply.as_bytes());
            let _ = stream.flush();
        }
    });
    format!("http://{addr}")
}

fn ollama_reply(content: &str, prompt_tokens: u64, completion_tokens: u64) -> (u16, String) {
    (
        200,
        json!({
            "response": content,
            "prompt_eval_count": prompt_tokens,
            "eval_count": completion_tokens,
        })
        .to_string(),
    )
}

async fn post_json(app: Router, uri: &str, body: Value) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    let parsed: Value = serde_json::from_slice(&bytes).unwrap();
    (status, parsed)
}

#[tokio::test]
async fn enrich_endpoint_reports_all_retries_and_preserves_tokens_when_parse_exhausts() {
    let base_url = serve_canned_responses(vec![
        // Request 1: 2 bad schema replies + 1 valid reply -> 3 calls, filled=1
        ollama_reply("not valid json", 400, 10),
        ollama_reply(r#"{"wrong":true}"#, 410, 15),
        ollama_reply(r#"{"value":"Rotary screw compressor."}"#, 420, 25),
        // Request 2 (exact CH-AI-COST reproduction): 3 bad schema replies (412/17 each) -> 3 calls, declined=1, non-null usage & cost_usd
        ollama_reply("still not json 1", 412, 17),
        ollama_reply("still not json 2", 412, 17),
        ollama_reply("still not json 3", 412, 17),
    ]);

    std::env::set_var("NLQ_PROVIDER", "ollama");
    std::env::set_var("NLQ_API_BASE_URL", &base_url);
    std::env::set_var("NLQ_MODEL", "enrich-priced-test");
    std::env::set_var("NLQ_PRICES", "enrich-priced-test=2.50/10.00");

    let state = AppState {
        store: Arc::new(RwLock::new(GraphStore::new())),
        engine: Arc::new(QueryEngine::new()),
        data_path: None,
        tenant_manager: None,
        embed_pipeline: None,
        embed_cache: Arc::new(RwLock::new(std::collections::HashMap::new())),
        persistence: None,
        snapshot_key: None,
        transactions: Default::default(),
        query_catalogs: Default::default(),
    };

    let app = || {
        Router::new()
            .route("/api/query", post(query_handler))
            .route("/api/enrich/policy", post(set_enrich_policy_handler))
            .route("/api/enrich", post(enrich_handler))
            .with_state(state.clone())
    };

    let (st, _) = post_json(
        app(),
        "/api/enrich/policy",
        json!({
            "policies": {
                "Compressor": {
                    "description": { "sources": ["llm"], "trust_floor": 0.3 }
                }
            }
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = post_json(
        app(),
        "/api/query",
        json!({ "query": "CREATE (:Compressor {name: 'C-101'})" }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // 1) Retried call that succeeds on attempt 3
    let (st, body) = post_json(
        app(),
        "/api/enrich",
        json!({ "query": "MATCH (c:Compressor {name: 'C-101'}) RETURN c" }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["gaps"], 1);
    assert_eq!(body["filled"], 1);
    assert_eq!(body["llm_calls"], 3, "must count all 3 attempts: {body}");
    assert_eq!(
        body["usage"],
        json!({
            "prompt_tokens": 1230,
            "completion_tokens": 50,
            "total_tokens": 1280
        })
    );
    let cost1 = body["cost_usd"].as_f64().expect("cost_usd present");
    let expected1 = (1230.0 * 2.50 + 50.0 * 10.00) / 1_000_000.0;
    assert!((cost1 - expected1).abs() < 1e-12, "got {cost1}, expected {expected1}");

    // 2) Exhausted parse-failure call (all 3 attempts fail schema validation)
    let (st, _) = post_json(
        app(),
        "/api/query",
        json!({ "query": "CREATE (:Compressor {name: 'C-102'})" }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, body) = post_json(
        app(),
        "/api/enrich",
        json!({ "query": "MATCH (c:Compressor {name: 'C-102'}) RETURN c" }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["gaps"], 1);
    assert_eq!(body["filled"], 0);
    assert_eq!(body["declined"], 1);
    assert_eq!(body["llm_calls"], 3, "CH-AI-COST repro: {body}");
    assert_eq!(
        body["usage"],
        json!({
            "prompt_tokens": 1236,
            "completion_tokens": 51,
            "total_tokens": 1287
        })
    );
    let cost2 = body["cost_usd"].as_f64().expect("cost_usd present even when parse fails");
    let expected2 = (1236.0 * 2.50 + 51.0 * 10.00) / 1_000_000.0;
    assert!((cost2 - expected2).abs() < 1e-12, "got {cost2}, expected {expected2}");
}

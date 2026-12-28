//! `/api/nlq` says how the model was held to its answer (EVAL-09, #1743).
//!
//! The engine asks a provider that can take one for a JSON Schema-shaped
//! answer, salvages text from one that ignores the schema, and asks a
//! provider that takes no schema for text. Before this, the response looked
//! the same in all three cases, so nothing outside the engine could count how
//! many answers were constrained while the model wrote them.
//!
//! Its own test binary, and a single test, because the handler reads the NLQ
//! provider from the process environment.

use std::sync::{Arc, Mutex};

use axum::{routing::post, Json, Router};
use samyama::graph::GraphStore;
use samyama::http::HttpServer;
use serde_json::{json, Value};
use tokio::sync::RwLock;

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

/// An OpenAI-compatible `/chat/completions`. A question that mentions
/// "obedient" is answered in the schema; any other is answered with bare
/// Cypher, whatever was asked for -- what LocalAI, llama.cpp and
/// schema-stripping gateways do. Every request body is kept.
async fn fake_model() -> (String, Arc<Mutex<Vec<Value>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = seen.clone();
    let app = Router::new().route(
        "/chat/completions",
        post(move |Json(body): Json<Value>| {
            let s = s.clone();
            async move {
                let asked = body.to_string();
                s.lock().unwrap().push(body);
                let content = if asked.contains("obedient") {
                    r#"{"cypher":"MATCH (p:Person) RETURN p.name"}"#
                } else {
                    "MATCH (p:Person) RETURN count(p)"
                };
                Json(json!({"choices": [{"message": {"content": content}}]}))
            }
        }),
    );
    (serve(app).await, seen)
}

async fn ask(url: &str, question: &str) -> Value {
    let resp = reqwest::Client::new()
        .post(url)
        .json(&json!({ "question": question }))
        .send()
        .await
        .unwrap();
    let status = resp.status();
    let v: Value = resp.json().await.unwrap();
    assert!(status.is_success(), "{status}: {v}");
    v
}

#[tokio::test]
async fn each_answer_says_whether_it_was_constrained_while_the_model_wrote_it() {
    let (model_url, seen) = fake_model().await;
    std::env::set_var("NLQ_PROVIDER", "openai");
    std::env::set_var("NLQ_MODEL", "stand-in");
    std::env::set_var("NLQ_API_BASE_URL", &model_url);
    std::env::set_var("OPENAI_API_KEY", "test-key");

    let store = Arc::new(RwLock::new(GraphStore::new()));
    let server = serve(HttpServer::new(store, 0).router()).await;
    let nlq = format!("{server}/api/nlq");

    // In the schema: constrained at decode time, one request, and that
    // request really carried the schema.
    let obeyed = ask(&nlq, "obedient: who is there?").await;
    assert_eq!(obeyed["cypher"], "MATCH (p:Person) RETURN p.name");
    assert_eq!(obeyed["decoding"], "json_schema", "{obeyed}");
    {
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0]["response_format"]["type"], "json_schema");
    }

    // Schema sent, text returned: still translated, but reported as the
    // unconstrained answer it is.
    let ignored = ask(&nlq, "how many people?").await;
    assert_eq!(ignored["cypher"], "MATCH (p:Person) RETURN count(p)");
    assert_eq!(ignored["decoding"], "schema_ignored", "{ignored}");
    assert!(
        seen.lock().unwrap().last().unwrap()["response_format"].is_null(),
        "the salvage is the text call, which carries no schema"
    );

    // A repeat made no call, so it was constrained by nothing.
    let before = seen.lock().unwrap().len();
    let repeat = ask(&nlq, "obedient: who is there?").await;
    assert_eq!(repeat["cypher"], obeyed["cypher"]);
    assert_eq!(repeat["cached"], true);
    assert_eq!(repeat["decoding"], "cached", "{repeat}");
    assert_eq!(
        seen.lock().unwrap().len(),
        before,
        "the repeat reached the model"
    );

    // A provider that takes no schema is never sent one.
    std::env::set_var("NLQ_PROVIDER", "mock");
    let free = ask(&nlq, "anything at all").await;
    assert_eq!(free["decoding"], "unconstrained", "{free}");
    assert_eq!(free["cached"], false);
}

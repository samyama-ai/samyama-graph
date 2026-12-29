//! Tests for per-tenant AI budget enforcement on `/api/nlq` and `/api/enrich` (#2689, AI-15).
//!
//! Verifies:
//! 1. A tenant over its token or dollar budget gets a `429 Too Many Requests`
//!    refusal naming the tenant and its budget on `/api/nlq` and `/api/enrich`,
//!    without reaching the upstream LLM, and increments `samyama_llm_budget_refusals_total`
//!    in `/metrics`.
//! 2. A sibling tenant under its budget (or unbudgeted) is completely unaffected.
//! 3. Spend resets automatically when the configured rolling period elapses.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::routing::{get, post};
use axum::Router;
use samyama::graph::GraphStore;
use samyama::http::handler::{
    metrics_handler, query_handler, set_enrich_policy_handler, tenant_enrich_handler,
    tenant_nlq_handler,
};
use samyama::http::server::AppState;
use samyama::nlq::client::TokenUsage;
use samyama::persistence::{AiBudget, LLMProvider, NLQConfig, TenantManager};
use samyama::query::QueryEngine;
use serde_json::{json, Value};
use tokio::sync::RwLock;
use tower::ServiceExt;

fn start_counting_ollama_stub() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub");
    let addr = listener.local_addr().expect("local_addr");
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_bg = Arc::clone(&hits);

    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut buf = [0u8; 16384];
            let n = stream.read(&mut buf).unwrap_or(0);
            let req_text = String::from_utf8_lossy(&buf[..n]);
            hits_bg.fetch_add(1, Ordering::SeqCst);

            // Return valid JSON matching either `cypher` (NLQ) or `value` (enrich)
            let answer = if req_text.contains("refuse me") {
                r#"{"cypher":"CREATE (n) RETURN n"}"#
            } else if req_text.contains("smriti.gak_enrich_scalar") {
                r#"{"value":"Industrial centrifugal pump."}"#
            } else {
                r#"{"cypher":"MATCH (n) RETURN count(n)"}"#
            };
            let payload = json!({
                "response": answer,
                "prompt_eval_count": 400,
                "eval_count": 100,
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                payload.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });

    (format!("http://{addr}"), hits)
}

async fn send_json(app: Router, method: &str, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    let req = if let Some(b) = body {
        builder = builder.header("content-type", "application/json");
        builder.body(Body::from(b.to_string())).unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    let parsed = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, parsed)
}

fn parse_metric(text: &str, name: &str) -> u64 {
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix(name) {
            if let Some(num) = rest.split_whitespace().next() {
                if let Ok(v) = num.parse::<u64>() {
                    return v;
                }
            }
        }
    }
    panic!("metric {name} not found in:\n{text}");
}

#[test]
fn deterministic_window_rollover_resets_spend_on_configured_period() {
    let tm = TenantManager::new();
    tm.create_tenant("alpha".into(), "Alpha".into(), None).unwrap();
    tm.create_tenant("beta".into(), "Beta".into(), None).unwrap();

    let t0 = 1_700_000_000_000u64;
    tm.set_ai_budget_at(
        "alpha",
        Some(AiBudget {
            max_cost_usd: Some(0.005),
            max_tokens: Some(1_000),
            period_secs: 3_600,
        }),
        t0,
    )
    .unwrap();

    let usage = TokenUsage {
        prompt_tokens: Some(800),
        completion_tokens: Some(200),
        total_tokens: Some(1_000),
    };
    assert!(tm.check_ai_budget_at("alpha", t0 + 1_000).is_ok());
    tm.record_ai_spend_at("alpha", 1, &usage, Some(0.004), t0 + 1_000);

    // Alpha is now at 1,000 / 1,000 tokens -> refused naming the budget!
    let err = tm
        .check_ai_budget_at("alpha", t0 + 1_800_000)
        .expect_err("alpha reached max_tokens");
    assert!(err.contains("alpha"), "{err}");
    assert!(err.contains("max_tokens 1000"), "{err}");

    // Beta (unbudgeted) is unaffected
    assert!(tm.check_ai_budget_at("beta", t0 + 1_800_000).is_ok());

    // 1 ms before period expiry (t0 + 3,599,999 ms): still refused
    assert!(tm.check_ai_budget_at("alpha", t0 + 3_599_999).is_err());

    // At period expiry (t0 + 3,600,000 ms): spend resets to 0 and call is allowed!
    assert!(tm.check_ai_budget_at("alpha", t0 + 3_600_000).is_ok());
    let spend = tm.ai_spend_at("alpha", t0 + 3_600_000);
    assert_eq!(spend.tokens_used, 0);
    assert_eq!(spend.cost_usd, 0.0);
    assert_eq!(spend.calls, 0);
}

#[tokio::test]
async fn nlq_and_enrich_enforce_per_tenant_budgets_leave_siblings_unaffected_and_reset() {
    std::env::set_var("NLQ_PRICES", "budget-priced-model=2.50/10.00");
    let (base_url, hits) = start_counting_ollama_stub();

    let tm = Arc::new(TenantManager::new());
    tm.create_tenant("tight".into(), "Tight Budget".into(), None)
        .unwrap();
    tm.create_tenant("generous".into(), "Generous Budget".into(), None)
        .unwrap();

    for tenant in ["tight", "generous"] {
        tm.update_nlq_config(
            tenant,
            Some(NLQConfig {
                enabled: true,
                provider: LLMProvider::Ollama,
                model: "budget-priced-model".into(),
                api_key: None,
                api_base_url: Some(base_url.clone()),
                system_prompt: None,
            }),
        )
        .unwrap();
    }

    let embed_cache = Arc::new(RwLock::new(HashMap::new()));
    let state = AppState {
        store: Arc::new(RwLock::new(GraphStore::new())),
        engine: Arc::new(QueryEngine::new()),
        data_path: None,
        tenant_manager: Some(Arc::clone(&tm)),
        embed_pipeline: None,
        embed_cache: Arc::clone(&embed_cache),
        persistence: None,
        snapshot_key: None,
        transactions: Default::default(),
        query_catalogs: Default::default(),
    };

    let app = || {
        Router::new()
            .route("/api/query", post(query_handler))
            .route("/api/nlq", post(tenant_nlq_handler))
            .route("/api/enrich/policy", post(set_enrich_policy_handler))
            .route("/api/enrich", post(tenant_enrich_handler))
            .route("/metrics", get(metrics_handler))
            .with_state(state.clone())
            .merge(samyama::http::tenants::router(
                Arc::clone(&tm),
                Arc::clone(&embed_cache),
            ))
    };

    // Configure budgets via HTTP PATCH /api/tenants/:id
    // Each call uses 400 prompt ($0.001) + 100 completion ($0.001) = $0.002 and 500 tokens.
    // Give `tight` max_cost_usd = $0.002 with a 1-second period so 1 call exhausts it!
    let (st, patched) = send_json(
        app(),
        "PATCH",
        "/api/tenants/tight",
        Some(json!({
            "ai_budget": { "max_cost_usd": 0.002, "period_secs": 1 }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{patched}");

    let (st, _) = send_json(
        app(),
        "PATCH",
        "/api/tenants/generous",
        Some(json!({
            "ai_budget": { "max_cost_usd": 1.0, "max_tokens": 100_000, "period_secs": 3600 }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Seed graph + enrichment policy
    let (st, _) = send_json(
        app(),
        "POST",
        "/api/enrich/policy",
        Some(json!({
            "policies": {
                "Pump": { "description": { "sources": ["llm"], "trust_floor": 0.5 } }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = send_json(
        app(),
        "POST",
        "/api/query",
        Some(json!({ "query": "CREATE (:Pump {name: 'P-1'})" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (_, m0) = send_json(app(), "GET", "/metrics", None).await;
    let refusals0 = parse_metric(m0.as_str().unwrap(), "samyama_llm_budget_refusals_total");

    // 1) First NLQ call for `tight` succeeds and spends $0.002 (hitting its $0.002 cap)
    let (st, nlq1) = send_json(
        app(),
        "POST",
        "/api/nlq",
        Some(json!({ "question": "how many nodes?", "graph": "tight" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{nlq1}");
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    // 2) Second NLQ call AND an enrich call for `tight` are refused (429) naming the budget,
    //    without hitting the provider stub!
    let (st, refused_nlq) = send_json(
        app(),
        "POST",
        "/api/nlq",
        Some(json!({ "question": "another question", "graph": "tight" })),
    )
    .await;
    assert_eq!(st, StatusCode::TOO_MANY_REQUESTS, "{refused_nlq}");
    let err_msg = refused_nlq["error"].as_str().unwrap();
    assert!(err_msg.contains("tight") && err_msg.contains("max_cost_usd"), "{err_msg}");
    assert_eq!(refused_nlq["error_kind"], "budget_exceeded");
    assert_eq!(hits.load(Ordering::SeqCst), 1, "refused call must not hit provider");

    let (st, refused_enrich) = send_json(
        app(),
        "POST",
        "/api/enrich",
        Some(json!({ "query": "MATCH (p:Pump) RETURN p", "graph": "tight" })),
    )
    .await;
    assert_eq!(st, StatusCode::TOO_MANY_REQUESTS, "{refused_enrich}");
    let err_msg2 = refused_enrich["error"].as_str().unwrap();
    assert!(err_msg2.contains("tight") && err_msg2.contains("max_cost_usd"), "{err_msg2}");
    assert_eq!(hits.load(Ordering::SeqCst), 1, "refused enrich must not hit provider");

    // `/metrics` recorded both budget refusals
    let (_, m1) = send_json(app(), "GET", "/metrics", None).await;
    let refusals1 = parse_metric(m1.as_str().unwrap(), "samyama_llm_budget_refusals_total");
    assert_eq!(refusals1, refusals0 + 2);

    // 3) Sibling tenant `generous` is completely unaffected on both `/api/nlq` and `/api/enrich`
    let (st, gen_nlq) = send_json(
        app(),
        "POST",
        "/api/nlq",
        Some(json!({ "question": "count all", "graph": "generous" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{gen_nlq}");

    let (st, gen_enrich) = send_json(
        app(),
        "POST",
        "/api/enrich",
        Some(json!({ "query": "MATCH (p:Pump) RETURN p", "graph": "generous" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{gen_enrich}");
    assert_eq!(gen_enrich["filled"], 1);

    // `GET /api/tenants` exposes token and dollar budget + spend fields for CH-AI-COST
    let (st, listed) = send_json(app(), "GET", "/api/tenants/generous", None).await;
    assert_eq!(st, StatusCode::OK, "{listed}");
    assert_eq!(listed["ai_spend"]["tokens_used"], 1_000);
    assert!((listed["ai_spend"]["cost_usd"].as_f64().unwrap() - 0.004).abs() < 1e-12);

    // 4) After the 1-second period elapses, `tight`'s spend resets and `/api/nlq` succeeds again!
    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
    let (st, nlq_after_reset) = send_json(
        app(),
        "POST",
        "/api/nlq",
        Some(json!({ "question": "after period reset?", "graph": "tight" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{nlq_after_reset}");
}

/// A state over `tm` whose `payer` tenant uses the stub, saving to `dir`.
fn persistent_state(dir: &std::path::Path, base_url: &str) -> (AppState, Arc<TenantManager>) {
    let pm = Arc::new(samyama::persistence::PersistenceManager::new(dir).expect("persistence"));
    let tm = Arc::new(TenantManager::new());
    for manager in [&*tm, pm.tenants()] {
        manager.create_tenant("payer".into(), "Payer".into(), None).unwrap();
    }
    tm.update_nlq_config(
        "payer",
        Some(NLQConfig {
            enabled: true,
            provider: LLMProvider::Ollama,
            model: "budget-priced-model".into(),
            api_key: None,
            api_base_url: Some(base_url.to_string()),
            system_prompt: None,
        }),
    )
    .unwrap();
    let state = AppState {
        store: Arc::new(RwLock::new(GraphStore::new())),
        engine: Arc::new(QueryEngine::new()),
        data_path: None,
        tenant_manager: Some(Arc::clone(&tm)),
        embed_pipeline: None,
        embed_cache: Arc::new(RwLock::new(HashMap::new())),
        persistence: Some(pm),
        snapshot_key: None,
        transactions: Default::default(),
        query_catalogs: Default::default(),
    };
    (state, tm)
}

fn ai_app(state: &AppState) -> Router {
    Router::new()
        .route("/api/query", post(query_handler))
        .route("/api/nlq", post(tenant_nlq_handler))
        .route("/api/enrich", post(tenant_enrich_handler))
        .route("/api/enrich/policy", post(set_enrich_policy_handler))
        .with_state(state.clone())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_paying_tenant_does_not_get_a_copy_of_the_graph_on_disk() {
    let (base_url, _) = start_counting_ollama_stub();
    let dir = tempfile::tempdir().unwrap();
    let (state, tm) = persistent_state(dir.path(), &base_url);
    let policy = json!({ "policies": {
        "Pump": { "description": { "sources": ["llm"], "trust_floor": 0.5 } }
    } });
    let (st, body) = send_json(ai_app(&state), "POST", "/api/enrich/policy", Some(policy)).await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let create = json!({ "query": "CREATE (:Pump {name: 'P-9'})" });
    let (st, body) = send_json(ai_app(&state), "POST", "/api/query", Some(create)).await;
    assert_eq!(st, StatusCode::OK, "{body}");

    let enrich = json!({ "query": "MATCH (p:Pump) RETURN p", "graph": "payer" });
    let (st, body) = send_json(ai_app(&state), "POST", "/api/enrich", Some(enrich)).await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["filled"], 1, "{body}");
    assert_eq!(tm.ai_spend("payer").tokens_used, 500, "`payer` pays");

    let pm = state.persistence.as_ref().unwrap();
    assert_eq!(pm.recover("payer").expect("recover").0.len(), 0, "saved under the payer");
    assert_eq!(pm.recover("default").expect("recover").0.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_made_up_or_foreign_tenant_is_refused_before_the_model_is_called() {
    let (base_url, hits) = start_counting_ollama_stub();
    let dir = tempfile::tempdir().unwrap();
    let (state, _) = persistent_state(dir.path(), &base_url);
    let user = samyama::auth::Credential::parse(&format!("ana:{}:tenant=default", "0".repeat(64)))
        .unwrap()
        .unwrap();
    let bound = ai_app(&state).layer(axum::Extension(samyama::http::server::Subject(user)));

    for (uri, field) in [("/api/nlq", "question"), ("/api/enrich", "query")] {
        let body = |graph: &str| Some(json!({ field: "MATCH (n) RETURN n", "graph": graph }));
        let (st, reply) = send_json(ai_app(&state), "POST", uri, body("no-such")).await;
        assert_eq!(st, StatusCode::NOT_FOUND, "{uri}: {reply}");
        let (st, reply) = send_json(bound.clone(), "POST", uri, body("payer")).await;
        assert_eq!(st, StatusCode::FORBIDDEN, "{uri}: {reply}");
    }
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_translation_is_charged_for_every_call_it_made() {
    let (base_url, hits) = start_counting_ollama_stub();
    let dir = tempfile::tempdir().unwrap();
    let (state, tm) = persistent_state(dir.path(), &base_url);
    let ask = json!({ "question": "refuse me", "graph": "payer" });
    let (st, reply) = send_json(ai_app(&state), "POST", "/api/nlq", Some(ask)).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{reply}");
    let calls = hits.load(Ordering::SeqCst) as u64;
    assert!(calls > 1, "the pipeline retries: {calls}");
    let spend = tm.ai_spend("payer");
    assert_eq!((spend.calls, spend.tokens_used), (calls, calls * 500));
}

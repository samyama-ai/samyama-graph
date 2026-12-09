//! A sampled query carries a span per operator of its plan (#2077, REL-10 H2).
//!
//! The export layer the server installs, over an in-memory exporter, as in
//! `otel_tracing.rs`. Its own binary: the sampling rate is process-wide, and
//! here it is turned on.
#![cfg(feature = "otel")]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use opentelemetry::trace::SpanId;
use opentelemetry::Value;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanExporter};
use samyama::graph::GraphStore;
use samyama::http::server::HttpServer;
use samyama::query::executor::operator_trace;
use tokio::sync::RwLock;
use tower::ServiceExt;
use tracing_subscriber::layer::SubscriberExt;

#[derive(Clone, Default, Debug)]
struct Collected(Arc<Mutex<Vec<SpanData>>>);

impl SpanExporter for Collected {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        self.0.lock().unwrap().extend(batch);
        Ok(())
    }
}

impl Collected {
    fn all(&self) -> Vec<SpanData> {
        self.0.lock().unwrap().clone()
    }
    fn operators(&self) -> Vec<SpanData> {
        self.all().into_iter().filter(|s| s.name.starts_with("samyama.operator.")).collect()
    }
}

fn int(span: &SpanData, key: &str) -> i64 {
    match span.attributes.iter().find(|kv| kv.key.as_str() == key).map(|kv| kv.value.clone()) {
        Some(Value::I64(v)) => v,
        other => panic!("{}: {key} is {other:?}", span.name),
    }
}

fn traced() -> (Collected, tracing::subscriber::DefaultGuard) {
    let out = Collected::default();
    let provider = SdkTracerProvider::builder().with_simple_exporter(out.clone()).build();
    let sub = tracing_subscriber::registry().with(samyama::otel::layer(&provider));
    (out, tracing::subscriber::set_default(sub))
}

/// Three people, two of whom know someone: two KNOWS edges.
fn app() -> axum::Router {
    let mut s = GraphStore::new();
    let a = s.create_node("Person");
    let b = s.create_node("Person");
    let c = s.create_node("Person");
    s.create_edge(a, b, "KNOWS").unwrap();
    s.create_edge(b, c, "KNOWS").unwrap();
    HttpServer::new(Arc::new(RwLock::new(s)), 0).router()
}

async fn run(app: axum::Router, q: &str) {
    let req = Request::builder()
        .method("POST")
        .uri("/api/query")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::json!({ "query": q }).to_string()))
        .unwrap();
    assert_eq!(app.oneshot(req).await.unwrap().status(), StatusCode::OK);
}

/// The rate is process-wide and `cargo test` runs these on threads of one
/// process; each holds this while it sets the rate and runs.
// tokio's Mutex: the guard is held across the test's awaits.
static RATE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const Q: &str = "MATCH (a:Person)-[:KNOWS]->(b) RETURN count(b)";

#[tokio::test]
async fn a_sampled_query_has_a_span_per_operator_nested_as_its_plan() {
    let _rate = RATE.lock().await;
    let (out, _sub) = traced();
    operator_trace::set_sample_every(1);
    run(app(), Q).await;
    operator_trace::set_sample_every(0);

    let all = out.all();
    let execute = all.iter().find(|s| s.name == "samyama.query.execute").expect("execute span");
    let ops = out.operators();
    assert!(ops.len() >= 2, "{:?}", all.iter().map(|s| &s.name).collect::<Vec<_>>());
    let by_id: HashMap<SpanId, &SpanData> = ops.iter().map(|s| (s.span_context.span_id(), s)).collect();

    // One root, under `samyama.query.execute`; every other step under a step.
    let roots: Vec<_> = ops.iter().filter(|s| !by_id.contains_key(&s.parent_span_id)).collect();
    assert_eq!(roots.len(), 1, "{ops:?}");
    assert_eq!(roots[0].parent_span_id, execute.span_context.span_id());
    assert_eq!(int(roots[0], "depth"), 0);
    assert_eq!(int(roots[0], "rows"), 1, "count(b) is one row");
    for s in &ops {
        if let Some(parent) = by_id.get(&s.parent_span_id) {
            assert_eq!(int(s, "depth"), int(parent, "depth") + 1, "{}", s.name);
        }
        // A step's own time is part of its total, and it was pulled at least once.
        assert!(int(s, "self_ns") >= 0 && int(s, "self_ns") <= int(s, "total_ns"), "{s:?}");
        assert!(int(s, "calls") >= 1, "{s:?}");
    }
    // Self time is the step's total less its children's totals, as PROFILE
    // defines it: the numbers are PROFILE's, not a second clock's.
    for s in &ops {
        let children: i64 = ops
            .iter()
            .filter(|c| c.parent_span_id == s.span_context.span_id())
            .map(|c| int(c, "total_ns"))
            .sum();
        assert_eq!(int(s, "self_ns"), (int(s, "total_ns") - children).max(0), "{}", s.name);
    }
    // The step that walks KNOWS produced the two edges' rows.
    let expand = ops.iter().find(|s| s.name.contains("Expand")).expect("an Expand step");
    assert_eq!(int(expand, "rows"), 2);
}

#[tokio::test]
async fn an_unsampled_query_has_no_operator_spans() {
    let _rate = RATE.lock().await;
    let (out, _sub) = traced();
    operator_trace::set_sample_every(0);
    run(app(), Q).await;
    assert!(out.all().iter().any(|s| s.name == "samyama.query.execute"), "the stages are still traced");
    assert!(out.operators().is_empty(), "{:?}", out.operators());
}

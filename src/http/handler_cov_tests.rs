//! The HTTP handlers' refusals, formats and edge cases, driven in-process
//! through a router built from an `AppState` the test can inspect.

use super::*;
use crate::graph::{GraphStore, NodeId};
use crate::query::QueryEngine;
use axum::{
    body::Body,
    http::Request,
    routing::{get, post},
    Router,
};
use http_body_util::BodyExt;
use std::sync::Arc;
use tokio::sync::RwLock;
use tower::util::ServiceExt;

/// sha256("test").
const D: &str = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";

fn state() -> AppState {
    AppState {
        store: Arc::new(RwLock::new(GraphStore::new())),
        engine: Arc::new(QueryEngine::new()),
        data_path: None,
        tenant_manager: None,
        embed_pipeline: None,
        embed_cache: Arc::new(RwLock::new(HashMap::new())),
        persistence: None,
        snapshot_key: None,
        transactions: Default::default(),
        query_catalogs: Default::default(),
    }
}

/// A state backed by a real persistence manager whose default tenant has
/// room for `max_nodes` nodes and `max_edges` edges.
fn state_with_quota(
    max_nodes: usize,
    max_edges: usize,
) -> (
    AppState,
    Arc<crate::persistence::PersistenceManager>,
    tempfile::TempDir,
) {
    let dir = tempfile::tempdir().unwrap();
    let pm = Arc::new(crate::persistence::PersistenceManager::new(dir.path()).unwrap());
    pm.tenants()
        .update_quotas(
            "default",
            crate::persistence::ResourceQuotas {
                max_nodes: Some(max_nodes),
                max_edges: Some(max_edges),
                ..crate::persistence::ResourceQuotas::unlimited()
            },
        )
        .unwrap();
    let mut s = state();
    s.persistence = Some(Arc::clone(&pm));
    (s, pm, dir)
}

fn routes(state: AppState) -> Router {
    Router::new()
        .route("/api/query", post(query_handler))
        .route("/api/query/export", post(export_handler))
        .route(
            "/api/tx/begin",
            post(crate::http::transactions::begin_handler),
        )
        .route(
            "/api/tx/:id/commit",
            post(crate::http::transactions::commit_handler),
        )
        .route(
            "/api/tx/:id/rollback",
            post(crate::http::transactions::rollback_handler),
        )
        .route("/api/import/parquet", post(import_parquet_handler))
        .route("/api/import/csv", post(import_csv_handler))
        .route("/api/import/json", post(import_json_handler))
        .route("/api/enrich/policy", post(set_enrich_policy_handler))
        .route("/api/enrich", post(tenant_enrich_handler))
        .route("/api/verify", post(verify_handler))
        .route("/api/retract", post(retract_handler))
        .route("/api/nlq", post(tenant_nlq_handler))
        .route("/api/status", get(status_handler))
        .route("/api/memory", get(memory_handler))
        .route("/metrics", get(metrics_handler))
        .route("/api/schema", get(schema_handler))
        .route("/api/algorithms/catalog", get(algorithm_catalog_handler))
        .route("/api/sample", post(sample_handler))
        .route("/api/snapshot/export", post(export_snapshot_handler))
        .route("/api/snapshot/import", post(restore_snapshot_handler))
        .with_state(state)
}

/// The same routes, with every request carrying `subject` as the credential
/// layer would have put it there.
fn routes_as(state: AppState, subject: &str) -> Router {
    let cred = crate::auth::Credential::parse(subject).unwrap().unwrap();
    routes(state).layer(axum::Extension(Subject(cred)))
}

struct Reply {
    status: StatusCode,
    headers: axum::http::HeaderMap,
    bytes: bytes::Bytes,
}

impl Reply {
    fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.bytes)
            .unwrap_or_else(|e| panic!("not JSON ({e}): {}", String::from_utf8_lossy(&self.bytes)))
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.bytes).into_owned()
    }
    fn header(&self, name: &str) -> String {
        self.headers
            .get(name)
            .map(|v| v.to_str().unwrap().to_string())
            .unwrap_or_default()
    }
}

async fn send(app: Router, req: Request<Body>) -> Reply {
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    Reply {
        status,
        headers,
        bytes,
    }
}

async fn post_json(app: Router, uri: &str, body: serde_json::Value) -> Reply {
    send(
        app,
        Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await
}

async fn get_uri(app: Router, uri: &str) -> Reply {
    send(
        app,
        Request::builder().uri(uri).body(Body::empty()).unwrap(),
    )
    .await
}

/// One multipart part: a text field, or a file when `filename` is set.
struct Part<'a> {
    name: &'a str,
    filename: Option<&'a str>,
    data: Vec<u8>,
}

fn field<'a>(name: &'a str, value: &str) -> Part<'a> {
    Part {
        name,
        filename: None,
        data: value.as_bytes().to_vec(),
    }
}

fn file(data: impl Into<Vec<u8>>) -> Part<'static> {
    Part {
        name: "file",
        filename: Some("upload.bin"),
        data: data.into(),
    }
}

async fn post_multipart(app: Router, uri: &str, parts: Vec<Part<'_>>) -> Reply {
    const B: &str = "COV-BOUNDARY";
    let mut body = Vec::new();
    for p in parts {
        body.extend_from_slice(format!("--{B}\r\n").as_bytes());
        match p.filename {
            Some(f) => body.extend_from_slice(
                format!(
                    "Content-Disposition: form-data; name=\"{}\"; filename=\"{f}\"\r\n\r\n",
                    p.name
                )
                .as_bytes(),
            ),
            None => body.extend_from_slice(
                format!(
                    "Content-Disposition: form-data; name=\"{}\"\r\n\r\n",
                    p.name
                )
                .as_bytes(),
            ),
        }
        body.extend_from_slice(&p.data);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{B}--\r\n").as_bytes());
    send(
        app,
        Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", format!("multipart/form-data; boundary={B}"))
            .body(Body::from(body))
            .unwrap(),
    )
    .await
}

async fn run(state: &AppState, query: &str) -> serde_json::Value {
    let r = post_json(
        routes(state.clone()),
        "/api/query",
        json!({ "query": query }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{query}: {}", r.text());
    r.json()
}

// ---------- pure helpers ----------

#[test]
fn csv_cells_become_the_value_they_most_plausibly_are() {
    assert_eq!(csv_cell_value(""), None);
    assert_eq!(csv_cell_value("   "), None);
    assert_eq!(csv_cell_value(" 42 "), Some(PropertyValue::Integer(42)));
    assert_eq!(csv_cell_value("2.5"), Some(PropertyValue::Float(2.5)));
    assert_eq!(csv_cell_value("TRUE"), Some(PropertyValue::Boolean(true)));
    assert_eq!(csv_cell_value("False"), Some(PropertyValue::Boolean(false)));
    assert_eq!(
        csv_cell_value(" Pune "),
        Some(PropertyValue::String("Pune".into()))
    );
}

#[test]
fn json_scalars_convert_and_everything_else_is_skipped() {
    assert_eq!(
        json_scalar_value(&json!("s")),
        Some(PropertyValue::String("s".into()))
    );
    assert_eq!(
        json_scalar_value(&json!(7)),
        Some(PropertyValue::Integer(7))
    );
    assert_eq!(
        json_scalar_value(&json!(1.5)),
        Some(PropertyValue::Float(1.5))
    );
    assert_eq!(
        json_scalar_value(&json!(u64::MAX)),
        Some(PropertyValue::Float(u64::MAX as f64)),
        "a u64 beyond i64 is kept as a float"
    );
    assert_eq!(
        json_scalar_value(&json!(true)),
        Some(PropertyValue::Boolean(true))
    );
    assert_eq!(json_scalar_value(&json!(null)), None);
    assert_eq!(json_scalar_value(&json!([1])), None);
    assert_eq!(json_scalar_value(&json!({"a": 1})), None);
}

#[test]
fn endpoint_keys_render_scalars_as_text() {
    assert_eq!(
        endpoint_key_text(&PropertyValue::String("a".into())).as_deref(),
        Some("a")
    );
    assert_eq!(
        endpoint_key_text(&PropertyValue::Integer(101)).as_deref(),
        Some("101")
    );
    assert_eq!(
        endpoint_key_text(&PropertyValue::Float(1.5)).as_deref(),
        Some("1.5")
    );
    assert_eq!(
        endpoint_key_text(&PropertyValue::Boolean(true)).as_deref(),
        Some("true")
    );
    assert_eq!(endpoint_key_text(&PropertyValue::Null), None);
}

#[test]
fn bool_fields_are_true_unless_they_say_otherwise() {
    for f in ["false", "0", "no", " OFF "] {
        assert!(!parse_bool_field(f), "{f}");
    }
    for t in ["true", "1", "yes", "anything"] {
        assert!(parse_bool_field(t), "{t}");
    }
}

#[test]
fn import_modes_parse_with_synonyms_and_refuse_the_rest() {
    assert_eq!(parse_import_mode("").unwrap(), ImportMode::Node);
    assert_eq!(parse_import_mode(" Nodes ").unwrap(), ImportMode::Node);
    assert_eq!(parse_import_mode("EDGES").unwrap(), ImportMode::Edge);
    let r = parse_import_mode("triples").unwrap_err();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
}

#[test]
fn accept_negotiation_finds_ndjson_among_several_types() {
    let mut h = axum::http::HeaderMap::new();
    assert!(!accepts_ndjson(&h));
    h.insert("accept", "application/json".parse().unwrap());
    assert!(!accepts_ndjson(&h));
    h.insert(
        "accept",
        "text/html, Application/X-NDJSON;q=0.9".parse().unwrap(),
    );
    assert!(accepts_ndjson(&h));
}

#[test]
fn edge_specs_fall_back_to_the_column_name_for_the_key_property() {
    let mut spec = EdgeImportSpec {
        source_key_col: " src ".into(),
        target_key_col: "dst".into(),
        ..Default::default()
    };
    assert_eq!(spec.source_prop(), "src");
    assert_eq!(spec.target_prop(), "dst");
    spec.source_key_prop = "id".into();
    spec.target_key_prop = " id ".into();
    assert_eq!(spec.source_prop(), "id");
    assert_eq!(spec.target_prop(), "id");
}

#[test]
fn edge_import_notes_are_capped() {
    let mut stats = EdgeImportStats::default();
    for i in 0..(MAX_REPORTED_ERRORS + 5) {
        stats.note(format!("e{i}"));
    }
    assert_eq!(stats.errors.len(), MAX_REPORTED_ERRORS);
    assert_eq!(stats.errors[0], "e0");
}

#[test]
fn render_row_shapes_every_kind_of_value() {
    let mut node = crate::graph::Node::new(NodeId(3), "Person");
    node.add_label("Admin");
    node.set_property("name", "ada");
    let mut edge = crate::graph::Edge::new(crate::graph::EdgeId(9), NodeId(3), NodeId(4), "KNOWS");
    edge.set_property("since", 2020i64);

    let mut record = crate::query::Record::new();
    record.bind("n", Value::Node(NodeId(3), Box::new(node)));
    record.bind("r", Value::NodeRef(NodeId(4)));
    record.bind("e", Value::Edge(crate::graph::EdgeId(9), Box::new(edge)));
    record.bind(
        "er",
        Value::EdgeRef(
            crate::graph::EdgeId(10),
            NodeId(4),
            NodeId(3),
            "LIKES".into(),
        ),
    );
    record.bind(
        "p",
        Value::Path {
            nodes: vec![NodeId(3), NodeId(4)],
            edges: vec![crate::graph::EdgeId(9)],
        },
    );
    record.bind(
        "l",
        Value::List(vec![Value::Property(PropertyValue::Integer(1))]),
    );
    record.bind(
        "m",
        Value::Map(
            [("k".to_string(), Value::Property(PropertyValue::Integer(2)))]
                .into_iter()
                .collect(),
        ),
    );
    record.bind("x", Value::Property(PropertyValue::Float(0.5)));
    let columns: Vec<String> = ["n", "r", "e", "er", "p", "l", "m", "x", "missing"]
        .iter()
        .map(|s| s.to_string())
        .collect();

    let (mut nodes, mut edges) = (HashMap::new(), HashMap::new());
    let row = render_row(&record, &columns, &HashMap::new(), &mut nodes, &mut edges);

    // No merged view for node 3, so its own properties are used.
    assert_eq!(row[0]["id"], "3");
    assert_eq!(
        row[0]["labels"],
        json!(["Admin", "Person"]),
        "labels are sorted"
    );
    assert_eq!(row[0]["properties"]["name"], "ada");
    assert_eq!(row[1], json!({ "id": "4", "labels": [], "properties": {} }));
    assert_eq!(row[2]["type"], "KNOWS");
    assert_eq!(row[2]["source"], "3");
    assert_eq!(row[2]["properties"]["since"], 2020);
    assert_eq!(
        row[3],
        json!({ "id": "10", "source": "4", "target": "3", "type": "LIKES", "properties": {} })
    );
    assert_eq!(
        row[4],
        json!({ "nodes": ["3", "4"], "edges": ["9"], "length": 1 })
    );
    // The values themselves, not their debug text (#1728).
    assert_eq!(row[5], json!([1]));
    assert_eq!(row[6], json!({ "k": 2 }));
    assert_eq!(row[7], json!(0.5));
    assert!(row[8].is_null(), "a missing column renders as null");
    assert_eq!(nodes.len(), 2);
    assert_eq!(edges.len(), 2);

    // With a merged view, it wins over the value's own properties.
    let merged: HashMap<u64, HashMap<String, PropertyValue>> = [(
        3u64,
        [("name".to_string(), PropertyValue::String("merged".into()))]
            .into_iter()
            .collect(),
    )]
    .into_iter()
    .collect();
    let row = render_row(&record, &columns[..1], &merged, &mut nodes, &mut edges);
    assert_eq!(row[0]["properties"]["name"], "merged");
}

#[test]
fn a_list_or_map_renders_each_value_as_a_column_would() {
    let mut node = crate::graph::Node::new(NodeId(5), "Person");
    node.set_property("name", "ada");
    let date = PropertyValue::Date(19_782); // 2024-02-29
    let inner = Value::Map(
        [
            ("when".to_string(), Value::Property(date.clone())),
            ("who".to_string(), Value::Node(NodeId(5), Box::new(node))),
        ]
        .into_iter()
        .collect(),
    );
    let mut record = crate::query::Record::new();
    record.bind(
        "l",
        Value::List(vec![
            Value::Property(PropertyValue::String("a".into())),
            Value::Property(PropertyValue::Float(1.0)),
            Value::Null,
            inner,
        ]),
    );

    let (mut nodes, mut edges) = (HashMap::new(), HashMap::new());
    let row = render_row(
        &record,
        &["l".to_string()],
        &HashMap::new(),
        &mut nodes,
        &mut edges,
    );

    assert_eq!(
        row[0],
        json!([
            "a",
            1.0,
            null,
            {
                "when": date.to_json(),
                "who": { "id": "5", "labels": ["Person"], "properties": { "name": "ada" } }
            }
        ])
    );
    assert_eq!(row[0][3]["when"], "2024-02-29");
    // A node inside a collection is a node of the result, as it is in a column.
    assert!(nodes.contains_key("5"), "{nodes:?}");
}

// ---------- /api/query ----------

#[tokio::test]
async fn a_credential_bound_to_another_tenant_cannot_query() {
    let app = routes_as(state(), &format!("b:{D}:tenant=acme"));
    let r = post_json(app, "/api/query", json!({ "query": "RETURN 1" })).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN);
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .contains("bound to tenant 'acme'"));
}

/// NLQ runs no query, but it reads the graph's schema and sends it to the
/// model, so another tenant's credential is refused before that (#2209).
/// No NLQ provider is configured here: the refusal must come first, or the
/// reply would be the missing-provider 400 instead.
#[tokio::test]
async fn a_credential_bound_to_another_tenant_cannot_ask_nlq() {
    let app = routes_as(state(), &format!("b:{D}:tenant=acme"));
    let r = post_json(app, "/api/nlq", json!({ "question": "what is here?" })).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{:?}", r.json());
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .contains("bound to tenant 'acme'"));
}

/// Enrichment writes the default graph, so a writer bound to another tenant
/// is refused before the statement runs (#2209).
#[tokio::test]
async fn a_credential_bound_to_another_tenant_cannot_enrich() {
    let app = routes_as(state(), &format!("b:{D}:tenant=acme:roles=write"));
    let r = post_json(app, "/api/enrich", json!({ "query": "MATCH (n) RETURN n" })).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{:?}", r.json());
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .contains("bound to tenant 'acme'"));
}

#[tokio::test]
async fn a_parameter_the_query_never_uses_is_a_400() {
    let r = post_json(
        routes(state()),
        "/api/query",
        json!({ "query": "RETURN 1", "params": { "unused": 1 } }),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(
        r.json()["error"].as_str().unwrap().contains("unused"),
        "{}",
        r.text()
    );
}

#[tokio::test]
async fn explain_format_json_returns_the_plan_as_nested_json() {
    // #2013: the plan arrives as an object a client reads, not text it parses.
    let r = post_json(
        routes(state()),
        "/api/query",
        json!({ "query": "EXPLAIN (FORMAT JSON) MATCH (n) RETURN n" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    assert_eq!(j["columns"], json!(["plan"]));
    let plan = &j["records"][0][0];
    assert_eq!(plan["format_version"], 1, "{plan}");
    assert_eq!(plan["kind"], "explain");
    assert!(plan["root"]["operator"].is_string(), "{plan}");
    assert!(plan["root"]["children"].is_array(), "{plan}");
    assert!(plan["candidate_plans"].is_array(), "{plan}");
}

#[tokio::test]
async fn a_bound_parameter_is_returned_as_its_value() {
    let r = post_json(
        routes(state()),
        "/api/query",
        json!({ "query": "RETURN $name AS name", "params": { "name": "ada" } }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["records"], json!([["ada"]]));
}

#[tokio::test]
async fn a_cached_read_is_served_from_the_cache_the_second_time() {
    let s = state();
    run(&s, "CREATE (:C {v: 1})").await;
    let body = json!({ "query": "MATCH (c:C) RETURN c.v AS v", "cache": true });
    let first = post_json(routes(s.clone()), "/api/query", body.clone())
        .await
        .json();
    let second = post_json(routes(s.clone()), "/api/query", body)
        .await
        .json();
    assert_eq!(first["cached"], false);
    assert_eq!(second["cached"], true);
    assert_eq!(first["records"], second["records"]);
    let bad = post_json(
        routes(s),
        "/api/query",
        json!({ "query": "MATCH (c RETURN c", "cache": true }),
    )
    .await;
    assert_eq!(bad.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_deleted_node_is_rendered_from_the_value_it_carried() {
    let s = state();
    run(&s, "CREATE (:Gone {name: 'x'})").await;
    let json = run(&s, "MATCH (g:Gone) DELETE g RETURN g").await;
    assert_eq!(json["records"].as_array().unwrap().len(), 1, "{json}");
    assert_eq!(s.store.read().await.node_count(), 0);
}

// ---------- streaming ----------

async fn stream(app: Router, body: serde_json::Value) -> Reply {
    send(
        app,
        Request::builder()
            .method("POST")
            .uri("/api/query")
            .header("content-type", "application/json")
            .header("accept", NDJSON)
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await
}

fn ndjson_lines(r: &Reply) -> Vec<serde_json::Value> {
    r.text()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[tokio::test]
async fn a_streamed_read_has_a_header_rows_and_a_done_trailer() {
    let s = state();
    run(&s, "CREATE (:S {i: 1}), (:S {i: 2})").await;
    let r = stream(
        routes(s),
        json!({ "query": "MATCH (n:S) RETURN n.i AS i, n ORDER BY i" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.header("content-type"), NDJSON);
    let lines = ndjson_lines(&r);
    assert_eq!(lines[0]["columns"], json!(["i", "n"]));
    assert!(lines[0]["snapshot_version"].is_u64());
    assert_eq!(lines[1]["row"][0], 1);
    assert_eq!(
        lines[1]["row"][1]["properties"]["i"], 1,
        "nodes are rendered with properties"
    );
    assert_eq!(lines[2]["row"][0], 2);
    let trailer = lines.last().unwrap();
    assert_eq!(trailer["done"], true);
    assert_eq!(trailer["rows"], 2);
    assert_eq!(lines.len(), 4);
}

#[tokio::test]
async fn an_empty_streamed_result_still_has_a_header_and_trailer() {
    let r = stream(
        routes(state()),
        json!({ "query": "MATCH (n:None) RETURN n" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let lines = ndjson_lines(&r);
    assert_eq!(lines.len(), 2, "{}", r.text());
    assert_eq!(lines[0]["columns"], json!(["n"]));
    assert_eq!(lines[1]["done"], true);
    assert_eq!(lines[1]["rows"], 0);
}

#[tokio::test]
async fn a_stream_that_fails_before_its_first_row_is_a_400() {
    let r = stream(routes(state()), json!({ "query": "MATCH (n RETURN n" })).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(r.json()["error"].is_string());
}

#[tokio::test]
async fn writes_and_transactions_are_not_streamed() {
    let s = state();
    let r = stream(routes(s.clone()), json!({ "query": "CREATE (:X)" })).await;
    assert_eq!(r.status, StatusCode::NOT_ACCEPTABLE);
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .starts_with("A write cannot be streamed"));
    assert_eq!(s.store.read().await.node_count(), 0);
    let r = stream(routes(s), json!({ "query": "RETURN 1", "tx": "t" })).await;
    assert_eq!(r.status, StatusCode::NOT_ACCEPTABLE);
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .starts_with("A statement inside a transaction cannot be streamed"));
}

#[tokio::test]
async fn a_stream_spanning_several_chunks_keeps_every_row() {
    let r = stream(
        routes(state()),
        json!({ "query": "UNWIND range(1, 600) AS x RETURN x" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let lines = ndjson_lines(&r);
    assert_eq!(lines.len(), 602, "header + 600 rows + trailer");
    assert_eq!(lines[600]["row"][0], 600);
    assert_eq!(lines[601]["rows"], 600);
}

// ---------- transactions over /api/query ----------

async fn begin(s: &AppState) -> String {
    let r = post_json(routes(s.clone()), "/api/tx/begin", json!({})).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    r.json()["tx"].as_str().unwrap().to_string()
}

#[tokio::test]
async fn statements_in_a_transaction_see_its_writes_and_commit_keeps_them() {
    let s = state();
    let tx = begin(&s).await;
    let w = post_json(
        routes(s.clone()),
        "/api/query",
        json!({ "query": "CREATE (:T {v: 1})", "tx": tx }),
    )
    .await;
    assert_eq!(w.status, StatusCode::OK, "{}", w.text());
    let r = post_json(
        routes(s.clone()),
        "/api/query",
        json!({ "query": "MATCH (t:T) RETURN t.v AS v", "tx": tx }),
    )
    .await;
    assert_eq!(r.json()["records"], json!([[1]]));
    let c = post_json(
        routes(s.clone()),
        &format!("/api/tx/{tx}/commit"),
        json!({}),
    )
    .await;
    assert_eq!(c.status, StatusCode::OK);
    assert_eq!(c.json()["committed"], true);
    assert_eq!(s.store.read().await.node_count(), 1);
}

#[tokio::test]
async fn a_statement_for_an_unknown_transaction_is_404() {
    let r = post_json(
        routes(state()),
        "/api/query",
        json!({ "query": "RETURN 1", "tx": "nope" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .contains("no open transaction 'nope'"));
}

#[tokio::test]
async fn a_transaction_past_its_deadline_is_rolled_back_on_next_use() {
    let s = state();
    let tx = begin(&s).await;
    post_json(
        routes(s.clone()),
        "/api/query",
        json!({ "query": "CREATE (:Late)", "tx": tx }),
    )
    .await;
    s.transactions.lock().await.get_mut(&tx).unwrap().deadline =
        std::time::Instant::now() - std::time::Duration::from_secs(1);

    let r = post_json(
        routes(s.clone()),
        "/api/query",
        json!({ "query": "RETURN 1", "tx": tx }),
    )
    .await;
    assert_eq!(r.status, StatusCode::CONFLICT, "{}", r.text());
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .contains("was rolled back"));
    assert_eq!(
        s.store.read().await.node_count(),
        0,
        "the expired write survived"
    );
    // The tombstone answers a late commit the same way.
    let c = post_json(
        routes(s.clone()),
        &format!("/api/tx/{tx}/commit"),
        json!({}),
    )
    .await;
    assert_eq!(c.status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn a_commit_past_the_deadline_rolls_back_instead() {
    let s = state();
    let tx = begin(&s).await;
    post_json(
        routes(s.clone()),
        "/api/query",
        json!({ "query": "CREATE (:Late)", "tx": tx }),
    )
    .await;
    s.transactions.lock().await.get_mut(&tx).unwrap().deadline =
        std::time::Instant::now() - std::time::Duration::from_secs(1);
    let c = post_json(
        routes(s.clone()),
        &format!("/api/tx/{tx}/commit"),
        json!({}),
    )
    .await;
    assert_eq!(c.status, StatusCode::CONFLICT, "{}", c.text());
    assert_eq!(s.store.read().await.node_count(), 0);
}

#[tokio::test]
async fn a_persistent_transaction_reaches_disk_at_commit() {
    let (s, pm, _dir) = state_with_quota(100, 100);
    let tx = begin(&s).await;
    post_json(
        routes(s.clone()),
        "/api/query",
        json!({ "query": "CREATE (:D), (:D)", "tx": tx }),
    )
    .await;
    let c = post_json(
        routes(s.clone()),
        &format!("/api/tx/{tx}/commit"),
        json!({}),
    )
    .await;
    assert_eq!(c.status, StatusCode::OK, "{}", c.text());
    pm.checkpoint().unwrap();
    assert_eq!(pm.recover("default").unwrap().0.len(), 2);
}

#[tokio::test]
async fn a_commit_whose_store_transaction_is_gone_is_a_conflict() {
    let s = state();
    let tx = begin(&s).await;
    // End the store's transaction behind the session's back.
    s.transactions
        .lock()
        .await
        .get_mut(&tx)
        .unwrap()
        .guard
        .rollback_session_transaction()
        .unwrap();
    let c = post_json(
        routes(s.clone()),
        &format!("/api/tx/{tx}/commit"),
        json!({}),
    )
    .await;
    assert_eq!(c.status, StatusCode::CONFLICT, "{}", c.text());
}

#[tokio::test]
async fn begin_on_a_store_already_in_a_transaction_is_a_conflict() {
    let s = state();
    s.store.write().await.begin_session_transaction().unwrap();
    let r = post_json(routes(s.clone()), "/api/tx/begin", json!({})).await;
    assert_eq!(r.status, StatusCode::CONFLICT, "{}", r.text());
    assert!(s.transactions.lock().await.get_mut("anything").is_none());
}

#[tokio::test]
async fn a_rollback_whose_store_transaction_is_gone_still_releases_the_session() {
    let s = state();
    let tx = begin(&s).await;
    s.transactions
        .lock()
        .await
        .get_mut(&tx)
        .unwrap()
        .guard
        .rollback_session_transaction()
        .unwrap();
    let r = post_json(
        routes(s.clone()),
        &format!("/api/tx/{tx}/rollback"),
        json!({}),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.json()["rolled_back"], true);
    // The lock was released: a plain query runs.
    run(&s, "RETURN 1").await;
}

#[tokio::test]
async fn expire_rolls_back_an_open_transaction_and_leaves_a_tombstone() {
    let s = state();
    let tx = begin(&s).await;
    post_json(
        routes(s.clone()),
        "/api/query",
        json!({ "query": "CREATE (:E)", "tx": tx }),
    )
    .await;
    crate::http::transactions::expire(&s.transactions, &tx, std::time::Duration::from_secs(5))
        .await;
    assert_eq!(s.store.read().await.node_count(), 0);
    let r = post_json(
        routes(s.clone()),
        &format!("/api/tx/{tx}/rollback"),
        json!({}),
    )
    .await;
    assert_eq!(r.status, StatusCode::CONFLICT);
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .contains("longer than 5s"));
    // Expiring it again is a no-op.
    crate::http::transactions::expire(&s.transactions, &tx, std::time::Duration::from_secs(5))
        .await;
}

// ---------- /api/query/export ----------

#[tokio::test]
async fn export_refuses_foreign_graphs_unknown_formats_and_bad_queries() {
    let app = routes(state());
    let r = post_json(
        app.clone(),
        "/api/query/export",
        json!({ "query": "RETURN 1", "graph": "g2" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .contains("'g2' does not exist"));
    let r = post_json(
        app.clone(),
        "/api/query/export",
        json!({ "query": "RETURN 1", "format": "xlsx" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        r.json()["error"],
        "unknown format 'xlsx'; use 'arrow', 'parquet' or 'csv'"
    );
    let r = post_json(
        app,
        "/api/query/export",
        json!({ "query": "MATCH (n RETURN n" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn export_is_held_to_the_credentials_tenant() {
    let app = routes_as(state(), &format!("b:{D}:tenant=acme"));
    let r = post_json(app, "/api/query/export", json!({ "query": "RETURN 1" })).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn export_answers_in_each_format_with_its_content_type() {
    let s = state();
    run(&s, "CREATE (:E {name: 'a', n: 1}), (:E {name: 'b', n: 2})").await;
    let q = "MATCH (e:E) RETURN e.name AS name, e.n AS n ORDER BY n";
    let app = routes(s);

    let csv = post_json(
        app.clone(),
        "/api/query/export",
        json!({ "query": q, "format": "CSV" }),
    )
    .await;
    assert_eq!(csv.status, StatusCode::OK);
    assert!(csv.header("content-type").starts_with("text/csv"));
    assert!(csv.header("content-disposition").contains("result.csv"));
    assert!(!csv.header("x-samyama-export-report").is_empty());
    assert_eq!(csv.text().lines().next().unwrap(), "name,n");

    let pq = post_json(
        app.clone(),
        "/api/query/export",
        json!({ "query": q, "format": "parquet" }),
    )
    .await;
    assert_eq!(pq.status, StatusCode::OK);
    assert_eq!(pq.header("content-type"), "application/vnd.apache.parquet");
    assert_eq!(&pq.bytes[..4], b"PAR1");

    let arrow = post_json(app, "/api/query/export", json!({ "query": q })).await;
    assert_eq!(arrow.status, StatusCode::OK);
    assert_eq!(
        arrow.header("content-type"),
        "application/vnd.apache.arrow.stream"
    );
    assert!(arrow
        .header("content-disposition")
        .contains("result.arrows"));
}

// ---------- /api/import/parquet ----------

async fn parquet_of(query: &str) -> Vec<u8> {
    let s = state();
    run(
        &s,
        "CREATE (:Src {title: 'x', n: 1}), (:Src {title: 'y', n: 2})",
    )
    .await;
    let r = post_json(
        routes(s),
        "/api/query/export",
        json!({ "query": query, "format": "parquet" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    r.bytes.to_vec()
}

#[tokio::test]
async fn a_parquet_file_imports_one_node_per_row() {
    let data = parquet_of("MATCH (s:Src) RETURN s.title AS title, s.n AS n").await;
    let s = state();
    let r = post_multipart(
        routes(s.clone()),
        "/api/import/parquet?label=Doc",
        vec![file(data)],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["status"], "ok");
    let json = run(&s, "MATCH (d:Doc) RETURN d.title AS t ORDER BY t").await;
    assert_eq!(json["records"], json!([["x"], ["y"]]));
}

#[tokio::test]
async fn parquet_import_refusals() {
    let app = routes(state());
    let r = post_multipart(
        app.clone(),
        "/api/import/parquet?label=Doc&graph=g2",
        vec![],
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .contains("'g2' does not exist"));
    let r = post_multipart(app.clone(), "/api/import/parquet?label=%20", vec![]).await;
    assert_eq!(r.json()["error"], "label must not be empty");
    let r = post_multipart(
        app.clone(),
        "/api/import/parquet?label=Doc",
        vec![field("other", "x")],
    )
    .await;
    assert_eq!(
        r.json()["error"],
        "no `file` field in the multipart request"
    );
    let r = post_multipart(
        app,
        "/api/import/parquet?label=Doc",
        vec![file(b"not parquet".to_vec())],
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_parquet_import_past_the_quota_is_429_and_writes_nothing() {
    let data = parquet_of("MATCH (s:Src) RETURN s.title AS title").await;
    let (s, _pm, _dir) = state_with_quota(1, 0);
    let r = post_multipart(
        routes(s.clone()),
        "/api/import/parquet?label=Doc",
        vec![file(data)],
    )
    .await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS, "{}", r.text());
    assert!(r.json()["stats"].is_null());
    assert_eq!(s.store.read().await.node_count(), 0);
}

// ---------- /api/import/csv ----------

#[tokio::test]
async fn csv_import_refusals_name_what_is_wrong() {
    let app = routes(state());
    let r = post_multipart(
        app.clone(),
        "/api/import/csv",
        vec![field("label", "P"), field("graph", "g2"), file("a\n1\n")],
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    let r = post_multipart(
        app.clone(),
        "/api/import/csv",
        vec![
            field("label", "P"),
            field("import_mode", "rows"),
            file("a\n1\n"),
        ],
    )
    .await;
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .contains("unknown import_mode 'rows'"));
    let r = post_multipart(app.clone(), "/api/import/csv", vec![field("label", "P")]).await;
    assert_eq!(r.json()["error"], "No file field in multipart request");
    let r = post_multipart(app.clone(), "/api/import/csv", vec![file("a\n1\n")]).await;
    assert_eq!(r.json()["error"], "Missing 'label' field");
    let r = post_multipart(
        app.clone(),
        "/api/import/csv",
        vec![field("label", "P"), file("")],
    )
    .await;
    assert_eq!(r.json()["error"], "Empty CSV file");
}

#[tokio::test]
async fn csv_import_honours_the_delimiter_and_id_column() {
    let s = state();
    let r = post_multipart(
        routes(s.clone()),
        "/api/import/csv",
        vec![
            field("label", "P"),
            field("delimiter", ";"),
            field("id_column", "id"),
            field("unknown_field", "ignored"),
            file("id;name;score\n1;ada;2.5\n2;grace;\n"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    assert_eq!(j["nodes_created"], 2);
    assert_eq!(j["columns"], json!(["id", "name", "score"]));
    let rows = run(
        &s,
        "MATCH (p:P) RETURN p.name AS n, p.score AS s ORDER BY n",
    )
    .await;
    assert_eq!(
        rows["records"],
        json!([["ada", 2.5], ["grace", null]]),
        "an empty cell is unset"
    );
}

#[tokio::test]
async fn a_csv_node_import_past_the_quota_is_429() {
    let (s, _pm, _dir) = state_with_quota(1, 0);
    let r = post_multipart(
        routes(s.clone()),
        "/api/import/csv",
        vec![field("label", "P"), file("a\n1\n2\n")],
    )
    .await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(r.json()["nodes_created"], 0);
    assert_eq!(s.store.read().await.node_count(), 0);
}

fn edge_fields<'a>() -> Vec<Part<'a>> {
    vec![
        field("import_mode", "edge"),
        field("source_label", "P"),
        field("source_key_col", "from"),
        field("source_key_prop", "id"),
        field("target_label", "P"),
        field("target_key_col", "to"),
        field("target_key_prop", "id"),
        field("edge_type", "KNOWS"),
    ]
}

async fn people(s: &AppState, ids: &[i64]) {
    for id in ids {
        run(s, &format!("CREATE (:P {{id: {id}}})")).await;
    }
}

#[tokio::test]
async fn a_csv_edge_import_names_its_missing_fields_and_columns() {
    let app = routes(state());
    let r = post_multipart(
        app.clone(),
        "/api/import/csv",
        vec![
            field("import_mode", "edge"),
            field("edge_type", "R"),
            file("a,b\n1,2\n"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        r.json()["error"],
        "edge import is missing: source_label, source_key_col, target_label, target_key_col"
    );
    let mut parts = edge_fields();
    parts.push(file("x,y\n1,2\n"));
    let r = post_multipart(app, "/api/import/csv", parts).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .contains("must name both source_key_col 'from'"));
}

#[tokio::test]
async fn a_csv_edge_import_between_nodes_of_one_label_carries_properties() {
    let s = state();
    people(&s, &[1, 2, 3]).await;
    let mut parts = edge_fields();
    parts.push(file("from,to,since\n1,2,2020\n2,3,\n"));
    let r = post_multipart(routes(s.clone()), "/api/import/csv", parts).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    assert_eq!(j["created"], 2);
    assert_eq!(j["import_mode"], "edge");
    assert_eq!(j["strict"], true);
    let rows = run(
        &s,
        "MATCH (a:P)-[k:KNOWS]->(b:P) RETURN a.id, b.id, k.since ORDER BY a.id",
    )
    .await;
    assert_eq!(rows["records"], json!([[1, 2, 2020], [2, 3, null]]));
}

#[tokio::test]
async fn a_non_strict_edge_import_skips_and_counts_bad_records() {
    let s = state();
    people(&s, &[1, 2]).await;
    run(&s, "CREATE (:P {id: 2})").await; // node 2 is now ambiguous
    let mut parts = edge_fields();
    parts.push(field("strict", "false"));
    parts.push(file("from,to\n1,9\n1,2\n,1\n"));
    let r = post_multipart(routes(s.clone()), "/api/import/csv", parts).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    assert_eq!(j["strict"], false);
    assert_eq!(j["processed"], 3);
    assert_eq!(j["created"], 0);
    assert_eq!(j["skipped"], 3);
    assert_eq!(j["missing_targets"], 1);
    assert_eq!(j["ambiguous"], 1);
    assert_eq!(j["missing_sources"], 1);
    assert_eq!(j["errors"].as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn an_edge_import_past_the_edge_quota_is_429() {
    let (s, _pm, _dir) = state_with_quota(100, 0);
    let mut parts = edge_fields();
    parts.push(file("from,to\n1,2\n"));
    let r = post_multipart(routes(s.clone()), "/api/import/csv", parts).await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(r.json()["created"], 0);

    let r = post_json(
        routes(s),
        "/api/import/json",
        json!({
            "import_mode": "edge", "edges": [{"from": 1, "to": 2}],
            "source_label": "P", "source_key_col": "from", "source_key_prop": "id",
            "target_label": "P", "target_key_col": "to", "target_key_prop": "id",
            "edge_type": "KNOWS"
        }),
    )
    .await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS);
}

// ---------- /api/import/csv: streaming, batches, body limit (#336) ----------

/// `rows` rows of about 250 bytes each, every tenth with a quoted comma and a
/// quoted newline so records straddle the chunks the upload is sent in.
fn big_csv(rows: usize) -> String {
    let pad = "x".repeat(200);
    let mut csv = String::from("id,name,note\n");
    for i in 0..rows {
        if i % 10 == 0 {
            csv.push_str(&format!("{i},\"Doe, {i}\",\"line one\nline two {pad}\"\n"));
        } else {
            csv.push_str(&format!("{i},n{i},{pad}\n"));
        }
    }
    csv
}

/// A multipart body sent as a stream of `frame`-byte pieces, the way a large
/// upload reaches the handler, rather than as one buffer. Each piece is behind
/// a yield, as a socket's next read is: multer reads until its stream is
/// pending, so without one it would buffer the whole body before the handler
/// saw its first chunk.
async fn post_multipart_streamed(
    app: Router,
    uri: &str,
    parts: Vec<Part<'_>>,
    frame: usize,
) -> Reply {
    const B: &str = "COV-BOUNDARY";
    let mut body = Vec::new();
    for p in parts {
        let disposition = match p.filename {
            Some(f) => format!("name=\"{}\"; filename=\"{f}\"", p.name),
            None => format!("name=\"{}\"", p.name),
        };
        body.extend_from_slice(
            format!("--{B}\r\nContent-Disposition: form-data; {disposition}\r\n\r\n").as_bytes(),
        );
        body.extend_from_slice(&p.data);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{B}--\r\n").as_bytes());
    let frames: Vec<Result<bytes::Bytes, std::io::Error>> = body
        .chunks(frame)
        .map(|c| Ok(bytes::Bytes::copy_from_slice(c)))
        .collect();
    send(
        app,
        Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", format!("multipart/form-data; boundary={B}"))
            .body(Body::from_stream(futures::StreamExt::then(
                futures::stream::iter(frames),
                |f| async {
                    tokio::task::yield_now().await;
                    f
                },
            )))
            .unwrap(),
    )
    .await
}

/// The import routes had axum's 2 MB default body limit, and a CSV upload past
/// it failed with "No file field in multipart request" (#336). Through the
/// router the server ships, with its default limit.
#[tokio::test]
async fn a_csv_upload_past_two_megabytes_is_imported_in_batches() {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let app = crate::http::server::HttpServer::new(Arc::clone(&store), 0).router();
    let rows = 20_000;
    let csv = big_csv(rows);
    assert!(csv.len() > 4 * 1024 * 1024, "{} bytes", csv.len());

    let r = post_multipart_streamed(
        app,
        "/api/import/csv",
        vec![field("label", "Big"), file(csv)],
        7919,
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    assert_eq!(j["nodes_created"], rows);
    assert_eq!(j["processed"], rows);
    assert_eq!(j["columns"], json!(["id", "name", "note"]));
    // Written 5000 rows at a time, not in one lock over the whole file.
    assert_eq!(j["batches"], rows.div_ceil(DEFAULT_IMPORT_BATCH_ROWS));
    assert!(j["batches"].as_u64().unwrap() > 1);

    let s = store.read().await;
    assert_eq!(s.node_count(), rows);
    let by_id: HashMap<i64, NodeId> = s
        .get_nodes_by_label(&"Big".into())
        .iter()
        .filter_map(|n| match s.node_property(n.id, "id") {
            Some(PropertyValue::Integer(i)) => Some((i, n.id)),
            _ => None,
        })
        .collect();
    assert_eq!(by_id.len(), rows, "every row, each once");
    let last_quoted = (rows - 10) as i64;
    assert_eq!(
        s.node_property(by_id[&last_quoted], "name"),
        Some(PropertyValue::String(format!("Doe, {last_quoted}")))
    );
    match s.node_property(by_id[&last_quoted], "note") {
        Some(PropertyValue::String(note)) => assert!(note.starts_with("line one\nline two")),
        other => panic!("{other:?}"),
    }
}

/// Past the configured limit is a 413 naming the cause, on all three routes,
/// and nothing a CSV upload streamed before the limit was reached is left.
#[tokio::test]
async fn the_import_routes_answer_413_past_the_configured_limit() {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let app = crate::http::server::HttpServer::new(Arc::clone(&store), 0)
        .with_import_body_limit(64 * 1024)
        .router();

    let r = post_multipart_streamed(
        app.clone(),
        "/api/import/csv",
        vec![
            field("label", "P"),
            field("batch_size", "10"),
            file(big_csv(1000)),
        ],
        4096,
    )
    .await;
    assert_eq!(r.status, StatusCode::PAYLOAD_TOO_LARGE, "{}", r.text());
    // Inside the file, after batches of it had been written.
    let e = r.json()["error"].as_str().unwrap().to_string();
    assert!(e.starts_with("Failed to read file: "), "{e}");
    assert!(e.contains("--import-max-bytes"), "{e}");
    assert_eq!(store.read().await.node_count(), 0);

    let nodes: Vec<serde_json::Value> = (0..10_000).map(|i| json!({ "n": i })).collect();
    let r = post_json(
        app.clone(),
        "/api/import/json",
        json!({ "label": "P", "nodes": nodes }),
    )
    .await;
    assert_eq!(r.status, StatusCode::PAYLOAD_TOO_LARGE, "{}", r.text());

    let r = post_multipart(
        app.clone(),
        "/api/import/parquet?label=P",
        vec![file(vec![0u8; 100 * 1024])],
    )
    .await;
    assert_eq!(r.status, StatusCode::PAYLOAD_TOO_LARGE, "{}", r.text());
    assert!(
        r.json()["error"]
            .as_str()
            .unwrap()
            .contains("--import-max-bytes"),
        "{}",
        r.text()
    );

    // Under the limit the same router imports.
    let r = post_multipart(
        app,
        "/api/import/csv",
        vec![field("label", "P"), file(big_csv(10))],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(store.read().await.node_count(), 10);
}

#[tokio::test]
async fn batch_size_sets_how_many_rows_each_write_takes() {
    let s = state();
    let r = post_multipart(
        routes(s.clone()),
        "/api/import/csv",
        vec![
            field("label", "P"),
            field("batch_size", "2"),
            file("a\n1\n2\n3\n4\n5\n"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    assert_eq!(j["nodes_created"], 5);
    assert_eq!(j["processed"], 5);
    assert_eq!(j["batches"], 3);

    let r = post_multipart(
        routes(s.clone()),
        "/api/import/csv",
        vec![
            field("label", "P"),
            field("batch_size", "0"),
            file("a\n1\n"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(r.json()["error"].as_str().unwrap().contains("batch_size"));
    assert_eq!(s.store.read().await.node_count(), 5);
}

/// A refusal found after earlier batches were written takes them back out, so
/// the file is still imported whole or not at all (#1105, #1483).
#[tokio::test]
async fn a_refusal_in_a_later_batch_leaves_nothing_behind() {
    let s = state();
    // Sent a few bytes at a time, so the first batches are written before
    // the ragged row has arrived.
    let r = post_multipart_streamed(
        routes(s.clone()),
        "/api/import/csv",
        vec![
            field("label", "P"),
            field("batch_size", "2"),
            file("a,b\n1,1\n2,2\n3,3\n4,4\n5\n"),
        ],
        3,
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.text());
    assert_eq!(
        r.json()["error"],
        "CSV row 5 (line 6): found record with 1 fields, but the header has 2"
    );
    assert_eq!(s.store.read().await.node_count(), 0);

    // The second batch takes the tenant past its quota of three.
    let (s, _pm, _dir) = state_with_quota(3, 0);
    let r = post_multipart(
        routes(s.clone()),
        "/api/import/csv",
        vec![
            field("label", "P"),
            field("batch_size", "2"),
            file("a\n1\n2\n3\n4\n"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS, "{}", r.text());
    assert_eq!(r.json()["nodes_created"], 0);
    assert_eq!(s.store.read().await.node_count(), 0);
}

/// The spool files this thread's imports created, forgetting them.
fn take_spooled() -> Vec<std::path::PathBuf> {
    SPOOLED.with(|s| std::mem::take(&mut *s.borrow_mut()))
}

/// The TypeScript SDK sends `file` first and its label and delimiter after it.
/// Such an upload is copied to disk, imported once the form has ended, and
/// the copy removed.
#[tokio::test]
async fn a_file_sent_before_its_fields_is_spooled_and_imported_in_batches() {
    let s = state();
    take_spooled();
    let r = post_multipart_streamed(
        routes(s.clone()),
        "/api/import/csv",
        vec![
            file("id;name\n1;ada\n2;grace\n3;alan\n4;edsger\n5;barbara\n"),
            field("label", "P"),
            field("delimiter", ";"),
            field("id_column", "id"),
            field("strict", "false"),
            field("batch_size", "2"),
        ],
        7,
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    assert_eq!(j["nodes_created"], 5);
    assert_eq!(j["batches"], 3);
    assert_eq!(j["columns"], json!(["id", "name"]));
    let rows = run(&s, "MATCH (p:P) RETURN p.name ORDER BY p.id").await;
    assert_eq!(
        rows["records"],
        json!([["ada"], ["grace"], ["alan"], ["edsger"], ["barbara"]])
    );
    let spooled = take_spooled();
    assert_eq!(spooled.len(), 1, "the upload was spooled");
    assert!(!spooled[0].exists(), "the spool file was left behind");

    // Refused at its last row, which is read from the spool after batches of
    // the rows before it were written: nothing is left, spool included.
    let r = post_multipart(
        routes(s.clone()),
        "/api/import/csv",
        vec![
            file(big_csv(1000) + "ragged\n"),
            field("label", "Q"),
            field("batch_size", "10"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.text());
    assert!(
        r.json()["error"]
            .as_str()
            .unwrap()
            .starts_with("CSV row 1001 "),
        "{}",
        r.text()
    );
    assert_eq!(s.store.read().await.node_count(), 5);
    let spooled = take_spooled();
    assert_eq!(spooled.len(), 1);
    assert!(!spooled[0].exists());

    // A field that never arrives is still named as missing.
    let r = post_multipart(routes(s.clone()), "/api/import/csv", vec![file("a\n1\n")]).await;
    assert_eq!(r.json()["error"], "Missing 'label' field");
    let spooled = take_spooled();
    assert_eq!(spooled.len(), 1);
    assert!(!spooled[0].exists());

    // Cut off inside a file being spooled.
    let r = post_truncated(routes(s.clone()), "/api/import/csv", "", "file").await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .starts_with("Failed to read file: "));
    let spooled = take_spooled();
    assert_eq!(spooled.len(), 1);
    assert!(!spooled[0].exists());
    assert_eq!(s.store.read().await.node_count(), 5);
}

#[tokio::test]
async fn a_file_imported_as_it_arrived_is_undone_by_a_later_field_that_changes_it() {
    let s = state();
    take_spooled();
    // The label came first, so the file was imported with `,` as it arrived;
    // a delimiter after it would have read it differently.
    let r = post_multipart(
        routes(s.clone()),
        "/api/import/csv",
        vec![
            field("label", "P"),
            field("batch_size", "1"),
            file("a\n1\n2\n3\n"),
            field("delimiter", ";"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(
        r.json()["error"]
            .as_str()
            .unwrap()
            .starts_with("'delimiter' was sent after 'file' had been imported"),
        "{}",
        r.text()
    );
    assert_eq!(s.store.read().await.node_count(), 0);
    assert!(take_spooled().is_empty(), "streamed, not spooled");

    // A late field that changes nothing, or one the import does not read.
    let r = post_multipart(
        routes(s.clone()),
        "/api/import/csv",
        vec![
            field("label", "P"),
            file("a\n1\n"),
            field("graph", "default"),
            field("comment", "x"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(s.store.read().await.node_count(), 1);

    let r = post_multipart(
        routes(s.clone()),
        "/api/import/csv",
        vec![field("label", "P"), file("a\n1\n"), file("a\n2\n")],
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .starts_with("more than one 'file' field"));
    assert_eq!(s.store.read().await.node_count(), 1);
}

#[tokio::test]
async fn a_csv_edge_import_resolves_across_batches_and_a_strict_refusal_undoes_them() {
    let s = state();
    people(&s, &[1, 2, 3]).await;
    let mut parts = edge_fields();
    parts.push(field("batch_size", "1"));
    parts.push(file("from,to\n1,2\n2,3\n"));
    let r = post_multipart(routes(s.clone()), "/api/import/csv", parts).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    assert_eq!(j["created"], 2);
    assert_eq!(j["batches"], 2);
    assert_eq!(s.store.read().await.edge_count(), 2);

    // Record 3 is in the third batch, after two edges were written.
    let mut parts = edge_fields();
    parts.push(field("batch_size", "1"));
    parts.push(file("from,to\n1,3\n3,1\n1,9\n2,1\n"));
    let r = post_multipart(routes(s.clone()), "/api/import/csv", parts).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.text());
    let j = r.json();
    assert_eq!(j["processed"], 4, "the refusal counts the whole file");
    assert_eq!(j["created"], 0);
    assert_eq!(j["missing_targets"], 1);
    assert_eq!(
        j["errors"],
        json!(["record 3: no :P with target key Some(\"9\")"])
    );
    assert_eq!(
        s.store.read().await.edge_count(),
        2,
        "only the first import's edges"
    );
}

#[test]
fn the_chunked_csv_reader_agrees_with_csv_fed_a_byte_at_a_time() {
    let text = "\u{feff}h1,h2,h3\r\nplain,\"quoted, comma\",\"two\nlines\"\n\"\"\"q\"\"\",,x\n\nlast,row,no-newline";
    let mut want: Vec<Vec<String>> = Vec::new();
    let mut rdr = csv::ReaderBuilder::new().from_reader(text.as_bytes());
    for r in rdr.records() {
        want.push(r.unwrap().iter().map(str::to_string).collect());
    }
    let mut reader = CsvChunkReader::new(b',');
    let mut rows = Vec::new();
    for b in text.as_bytes() {
        reader.feed(std::slice::from_ref(b), &mut rows).unwrap();
    }
    reader.feed(&[], &mut rows).unwrap();
    let got: Vec<Vec<String>> = rows
        .iter()
        .map(|r| r.iter().map(str::to_string).collect())
        .collect();
    assert_eq!(got, want);
    assert_eq!(
        reader.headers,
        Some(vec!["h1".to_string(), "h2".into(), "h3".into()])
    );

    let mut reader = CsvChunkReader::new(b',');
    let mut rows = Vec::new();
    let e = reader.feed(b"a,b\n1,2\n\xff,3\n", &mut rows).unwrap_err();
    assert_eq!(e, "CSV row 2 (line 3): field 1 is not valid UTF-8");
}

// ---------- /api/import/json ----------

#[tokio::test]
async fn json_import_refusals_and_quota() {
    let r = post_json(
        routes(state()),
        "/api/import/json",
        json!({ "import_mode": "bulk" }),
    )
    .await;
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .contains("unknown import_mode 'bulk'"));
    let r = post_json(
        routes(state()),
        "/api/import/json",
        json!({ "nodes": [{}] }),
    )
    .await;
    assert_eq!(r.json()["error"], "Missing 'label' field");
    let r = post_json(
        routes(state()),
        "/api/import/json",
        json!({ "import_mode": "edge", "edge_type": "R" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .starts_with("edge import is missing"));

    let (s, _pm, _dir) = state_with_quota(1, 0);
    let r = post_json(
        routes(s.clone()),
        "/api/import/json",
        json!({ "label": "N", "nodes": [{}, {}] }),
    )
    .await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(s.store.read().await.node_count(), 0);
}

#[tokio::test]
async fn json_import_keeps_scalars_and_lists_and_drops_nulls() {
    let s = state();
    let r = post_json(
        routes(s.clone()),
        "/api/import/json",
        json!({ "label": "N", "nodes": [{ "a": 1, "b": "x", "c": [1, 2], "d": null }, "not an object"] }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.json()["nodes_created"], 2);
    let rows = run(&s, "MATCH (n:N) WHERE n.a = 1 RETURN keys(n) AS k").await;
    let mut keys: Vec<String> = serde_json::from_value(rows["records"][0][0].clone()).unwrap();
    keys.sort();
    assert_eq!(keys, vec!["a", "b", "c"]);
}

#[tokio::test]
async fn a_json_edge_import_with_a_strict_refusal_writes_nothing() {
    let s = state();
    people(&s, &[1]).await;
    let r = post_json(
        routes(s.clone()),
        "/api/import/json",
        json!({
            "import_mode": "edge", "edges": [{"from": 1, "to": 2, "w": 1.5}],
            "source_label": "P", "source_key_col": "from", "source_key_prop": "id",
            "target_label": "P", "target_key_col": "to", "target_key_prop": "id",
            "edge_type": "KNOWS"
        }),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    let j = r.json();
    assert_eq!(j["status"], "error");
    assert!(j["error"].as_str().unwrap().contains("1 of 1 records"));
    assert_eq!(s.store.read().await.edge_count(), 0);
}

// ---------- status, metrics, memory, schema, sample ----------

async fn indexed_graph() -> AppState {
    let s = state();
    run(
        &s,
        "CREATE (a:P {name: 'a', score: 1.5, ok: true, id: 1})-[:R {w: 2, tag: 'x', f: 0.5, b: false, l: [1]}]->(b:P {name: 'b', id: 2}), (:Q {title: 'q'}), (:Z {label: 'z'}), (:Y {n: 7})",
    )
    .await;
    run(&s, "CREATE INDEX ON :P(name)").await;
    run(&s, "CREATE CONSTRAINT FOR (n:P) REQUIRE n.id IS UNIQUE").await;
    s
}

#[tokio::test]
async fn metrics_expose_gauges_and_one_line_per_index() {
    let s = indexed_graph().await;
    let r = get_uri(routes(s), "/metrics").await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(r.header("content-type").starts_with("text/plain"));
    let t = r.text();
    assert!(
        t.contains("# TYPE samyama_nodes gauge\nsamyama_nodes 5\n"),
        "{t}"
    );
    assert!(t.contains("samyama_edges 1\n"));
    assert!(
        t.contains("samyama_index_bytes{label=\"P\",property=\"name\""),
        "{t}"
    );
    assert!(t.contains("samyama_query_cache_hits"));
}

#[tokio::test]
async fn memory_reports_bytes_per_edge_and_the_tenant_count() {
    let mut s = indexed_graph().await;
    s.tenant_manager = Some(Arc::new(crate::persistence::TenantManager::new()));
    let j = get_uri(routes(s), "/api/memory").await.json();
    assert_eq!(j["estimate"], true);
    assert_eq!(j["graph"]["edges"], 1);
    assert!(j["graph"]["bytes_per_edge"].as_f64().unwrap() > 0.0);
    assert_eq!(j["tenants"], 1);
    assert!(j["index_memory_bytes"].as_u64().unwrap() > 0);

    let empty = get_uri(routes(state()), "/api/memory").await.json();
    assert!(
        empty["graph"]["bytes_per_edge"].is_null(),
        "no edges, no ratio"
    );
    assert!(empty["tenants"].is_null());
}

#[tokio::test]
async fn agent_memory_is_its_own_line_on_memory_and_metrics() {
    // #2243: agent memory apart from domain data, with an alert flag.
    let s = state();
    {
        let mut g = s.store.write().await;
        g.create_node("Person");
        let input = crate::agent::smriti::RememberInput {
            episode: crate::agent::smriti::EpisodeInput {
                session_id: "s1".into(),
                content: "asked about a refund".into(),
                ..Default::default()
            },
            ..Default::default()
        };
        crate::agent::smriti::remember_in(&mut g, "default", &input, 1).unwrap();
    }
    let j = get_uri(routes(s.clone()), "/api/memory").await.json();
    let a = &j["agent_memory"];
    assert_eq!(a["nodes"], 1, "{a}");
    assert!(a["bytes"].as_u64().unwrap() > 0, "{a}");
    assert_eq!(a["labels"]["AgentEpisode"], 1, "{a}");
    let share = a["share"].as_f64().unwrap();
    assert_eq!(a["over_threshold"], share > a["alert_share"].as_f64().unwrap(), "{a}");

    let t = get_uri(routes(s), "/metrics").await.text();
    for name in ["samyama_agent_memory_bytes ", "samyama_agent_memory_alert_share ", "samyama_agent_memory_over_threshold "] {
        assert!(t.contains(name), "{name} missing:\n{t}");
    }
    assert!(t.contains("samyama_agent_memory_share{basis="), "{t}");
}

#[tokio::test]
async fn the_result_cache_is_on_metrics_and_memory() {
    // #2080: the result cache was on neither page.
    let s = indexed_graph().await;
    {
        let store = s.store.read().await;
        for _ in 0..2 {
            s.engine.execute_cached("MATCH (n) RETURN count(n) AS c", &store).unwrap();
        }
    }
    let t = get_uri(routes(s.clone()), "/metrics").await.text();
    assert!(t.contains("samyama_result_cache_entries 1\n"), "{t}");
    assert!(t.contains("samyama_result_cache_hits 1\n"), "{t}");
    assert!(t.contains("samyama_result_cache_misses 1\n"), "{t}");
    assert!(!t.contains("samyama_result_cache_bytes 0\n"), "{t}");

    let j = get_uri(routes(s), "/api/memory").await.json();
    assert_eq!(j["result_cache"]["entries"], 1);
    assert!(j["result_cache"]["bytes"].as_u64().unwrap() > 0);
    assert!(j["result_cache"]["budget_bytes"].as_u64().unwrap() > 0);
}

#[tokio::test]
async fn algorithm_catalog_lists_every_algorithm_the_engine_dispatches() {
    let j = get_uri(routes(state()), "/api/algorithms/catalog").await.json();
    let list = j["algorithms"].as_array().unwrap();
    assert_eq!(j["count"], list.len());
    assert_eq!(list.len(), crate::query::executor::algorithm_catalog::ALGORITHM_CATALOG.len());
    // Every listed name and alias is one the engine accepts.
    for entry in list {
        let names = std::iter::once(&entry["name"]).chain(entry["aliases"].as_array().unwrap());
        for name in names {
            let name = name.as_str().unwrap();
            assert!(
                crate::query::executor::operator::AlgorithmOperator::is_algorithm(name),
                "{name} is listed but does not dispatch"
            );
        }
    }
    let katz = list.iter().find(|e| e["name"] == "algo.katz").unwrap();
    assert_eq!(katz["category"], "centrality");
    assert_eq!(katz["aliases"], serde_json::json!(["algo.katzCentrality"]));
    assert_eq!(katz["yields"], serde_json::json!(["node", "score"]));
    assert_eq!(katz["writes"], false);
    let fast_rp = list.iter().find(|e| e["name"] == "algo.fastRP").unwrap();
    assert_eq!(fast_rp["writes"], true);

    // Parameters: what to pass, how, and the value used when left out.
    let alpha = katz["parameters"].as_array().unwrap().iter().find(|p| p["name"] == "alpha").unwrap();
    assert_eq!(*alpha, serde_json::json!({
        "name": "alpha", "kind": "config", "type": "float", "required": false, "default": 0.1
    }));
    let path = list.iter().find(|e| e["name"] == "algo.shortestPath").unwrap();
    assert_eq!(path["parameters"][0]["kind"], "positional");
    assert_eq!(path["parameters"][0]["type"], "node_id");
    assert_eq!(path["parameters"][0]["required"], true);
    // Projection and write-back support, read from the operator's own tables.
    assert_eq!(katz["runs_on_projection"], true);
    assert_eq!(katz["write_back_column"], "score");
    let pca = list.iter().find(|e| e["name"] == "algo.pca").unwrap();
    assert_eq!(pca["runs_on_projection"], false);
    assert!(pca["write_back_column"].is_null());
}

#[tokio::test]
async fn schema_types_properties_and_lists_indexes_and_constraints() {
    let s = indexed_graph().await;
    let j = get_uri(routes(s), "/api/schema").await.json();
    let p = j["node_types"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["label"] == "P")
        .unwrap();
    assert_eq!(p["count"], 2);
    assert_eq!(p["properties"]["score"], "Float");
    assert_eq!(p["properties"]["ok"], "Boolean");
    assert_eq!(p["properties"]["id"], "Integer");
    assert_eq!(p["properties_sampled_from"], 2);
    let r = &j["edge_types"][0];
    assert_eq!(r["type"], "R");
    assert_eq!(r["source_labels"], json!(["P"]));
    assert_eq!(r["target_labels"], json!(["P"]));
    // The index list is not ordered, so compare it as a set.
    let indexed: std::collections::BTreeSet<(String, String, String)> = j["indexes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| {
            (
                i["label"].as_str().unwrap().to_string(),
                i["property"].as_str().unwrap().to_string(),
                i["type"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert!(
        indexed.contains(&("P".into(), "name".into(), "BTREE".into())),
        "{indexed:?}"
    );
    assert_eq!(j["constraints"][0]["label"], "P");
    assert_eq!(j["constraints"][0]["property"], "id");
    assert_eq!(j["constraints"][0]["type"], "UNIQUE");
    assert_eq!(j["statistics"]["total_nodes"], 5);
    assert_eq!(j["statistics"]["avg_out_degree"], 0.2);
}

#[tokio::test]
async fn schema_reports_vector_and_other_property_types() {
    let s = state();
    {
        let mut st = s.store.write().await;
        let id = st.create_node("V");
        let _ = st.set_node_property(
            "default",
            id,
            "emb".to_string(),
            PropertyValue::Vector(vec![0.1, 0.2]),
        );
        let _ = st.set_node_property(
            "default",
            id,
            "tags".to_string(),
            PropertyValue::Array(vec![PropertyValue::String("a".into())]),
        );
    }
    let j = get_uri(routes(s), "/api/schema").await.json();
    let v = &j["node_types"][0];
    assert_eq!(v["properties"]["emb"], "Vector", "{j}");
    assert_eq!(v["properties"]["tags"], "Unknown");
    assert_eq!(j["statistics"]["avg_out_degree"], 0.0);
}

#[tokio::test]
async fn sample_of_an_empty_graph_is_empty() {
    let j = post_json(routes(state()), "/api/sample", json!({}))
        .await
        .json();
    assert_eq!(
        j,
        json!({ "nodes": [], "edges": [], "total_nodes": 0, "total_edges": 0 })
    );
}

#[tokio::test]
async fn sample_names_nodes_and_keeps_edges_between_sampled_ones() {
    let s = indexed_graph().await;
    let j = post_json(routes(s.clone()), "/api/sample", json!({ "max_nodes": 50 }))
        .await
        .json();
    assert_eq!(j["sampled_nodes"], 5);
    let names: std::collections::BTreeSet<String> = j["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["name"].as_str().unwrap().to_string())
        .collect();
    assert!(
        names.contains("a") && names.contains("q") && names.contains("z"),
        "{names:?}"
    );
    assert!(
        names.iter().any(|n| n.parse::<u64>().is_ok()),
        "a node with no name uses its id: {names:?}"
    );
    assert_eq!(j["sampled_edges"], 1);
    let e = &j["edges"][0];
    assert_eq!(e["type"], "R");
    assert_eq!(e["properties"]["w"], 2);
    assert_eq!(e["properties"]["tag"], "x");
    assert_eq!(e["properties"]["f"], 0.5);
    assert_eq!(e["properties"]["b"], false);
    assert!(
        e["properties"]["l"].is_string(),
        "a list is rendered as text"
    );

    let only_q = post_json(routes(s), "/api/sample", json!({ "labels": ["Q"] }))
        .await
        .json();
    assert_eq!(only_q["total_nodes"], 1);
    assert_eq!(only_q["nodes"][0]["label"], "Q");
    assert_eq!(only_q["sampled_edges"], 0);
}

#[tokio::test]
async fn sample_strides_across_a_large_label() {
    let s = state();
    run(
        &s,
        "UNWIND range(1, 40) AS i CREATE (:Many {name: toString(i), v: null})",
    )
    .await;
    let j = post_json(routes(s), "/api/sample", json!({ "max_nodes": 10 }))
        .await
        .json();
    assert_eq!(j["total_nodes"], 40);
    assert_eq!(j["sampled_nodes"], 10);
}

#[tokio::test]
async fn sample_renders_null_and_other_property_values() {
    let s = state();
    s.store.write().await.create_node("Raw");
    {
        let mut st = s.store.write().await;
        let id = st.get_nodes_by_label(&"Raw".into())[0].id;
        let _ = st.set_node_property("default", id, "nothing".to_string(), PropertyValue::Null);
        let _ = st.set_node_property(
            "default",
            id,
            "list".to_string(),
            PropertyValue::Array(vec![PropertyValue::Integer(1)]),
        );
        let _ = st.set_node_property("default", id, "b".to_string(), PropertyValue::Boolean(true));
        let _ = st.set_node_property("default", id, "f".to_string(), PropertyValue::Float(1.25));
    }
    let j = post_json(routes(s), "/api/sample", json!({})).await.json();
    let props = &j["nodes"][0]["properties"];
    assert_eq!(props["b"], true);
    assert_eq!(props["f"], 1.25);
    assert!(props["list"].is_string());
}

// ---------- snapshots ----------

async fn snapshot_bytes(s: &AppState) -> Vec<u8> {
    let r = send(
        routes(s.clone()),
        Request::builder()
            .method("POST")
            .uri("/api/snapshot/export")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(r
        .header("content-disposition")
        .contains("snapshot.sgsnap\""));
    let dropped: serde_json::Value =
        serde_json::from_str(&r.header("x-samyama-export-dropped")).unwrap();
    // Edges lose their creation time in a snapshot, and the header says so.
    let edges = s.store.read().await.edge_count();
    if edges == 0 {
        assert_eq!(dropped, json!([]));
    } else {
        assert_eq!(dropped[0]["what"], "edge_creation_timestamps");
        assert_eq!(dropped[0]["count"], edges);
    }
    r.bytes.to_vec()
}

#[tokio::test]
async fn a_snapshot_round_trips_and_is_persisted_under_the_data_path() {
    let src = state();
    run(&src, "CREATE (:S {name: 'a'})-[:L]->(:S {name: 'b'})").await;
    let data = snapshot_bytes(&src).await;

    let dir = tempfile::tempdir().unwrap();
    let mut dst = state();
    dst.data_path = Some(dir.path().to_string_lossy().into_owned());
    let r = post_multipart(
        routes(dst.clone()),
        "/api/snapshot/import",
        vec![field("note", "x"), file(data)],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    assert_eq!(j["nodes_imported"], 2);
    assert_eq!(j["edges_imported"], 1);
    assert_eq!(dst.store.read().await.node_count(), 2);
    assert!(
        dir.path().join("snapshots").exists(),
        "the snapshot was not persisted"
    );
}

#[tokio::test]
async fn a_snapshot_import_deduplicates_on_the_given_keys() {
    let src = state();
    run(&src, "CREATE (:S {name: 'a'}), (:S {name: 'b'})").await;
    let data = snapshot_bytes(&src).await;
    let dst = state();
    run(&dst, "CREATE (:S {name: 'a'})").await;
    let r = post_multipart(
        routes(dst.clone()),
        "/api/snapshot/import?dedup_key=name,%20,",
        vec![file(data)],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["nodes_merged"], 1);
    assert_eq!(dst.store.read().await.node_count(), 2);
}

#[tokio::test]
async fn snapshot_import_refusals() {
    let app = routes(state());
    let r = post_multipart(app.clone(), "/api/snapshot/import", vec![field("x", "y")]).await;
    assert_eq!(r.json()["error"], "No file field in multipart request");
    let r = post_multipart(app, "/api/snapshot/import", vec![file(b"garbage".to_vec())]).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
}

/// Cut off before the file, a snapshot upload was answered "No file field in
/// multipart request": a read error ended the field loop as the end of the
/// form would (#1596). It is answered with the error itself.
#[tokio::test]
async fn a_snapshot_upload_cut_off_before_the_file_names_the_multipart_error() {
    let s = state();
    let r = post_truncated(routes(s.clone()), "/api/snapshot/import", "", "note").await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.text());
    let e = r.json()["error"].as_str().unwrap().to_string();
    assert!(e.starts_with("Failed to read multipart request: "), "{e}");
    assert_ne!(e, "Failed to read multipart request: ");
    assert_eq!(s.store.read().await.node_count(), 0);
}

/// Past the route's body limit a snapshot upload is a 413 that says which
/// limit it hit, not "No file field" (#1596); under it the same router imports.
#[tokio::test]
async fn a_snapshot_past_the_body_limit_is_a_413() {
    let src = state();
    run(&src, "CREATE (:S {name: 'a'})-[:L]->(:S {name: 'b'})").await;
    let data = snapshot_bytes(&src).await;
    let s = state();
    let app = Router::new()
        .route(
            "/api/snapshot/import",
            post(restore_snapshot_handler)
                .layer(axum::extract::DefaultBodyLimit::max(data.len() + 4096)),
        )
        .with_state(s.clone());

    let pad = "x".repeat(16 * 1024);
    for parts in [
        vec![field("pad", &pad), file(data.clone())],
        vec![file([data.clone(), pad.clone().into_bytes()].concat())],
    ] {
        let r = post_multipart(app.clone(), "/api/snapshot/import", parts).await;
        assert_eq!(r.status, StatusCode::PAYLOAD_TOO_LARGE, "{}", r.text());
        let e = r.json()["error"].as_str().unwrap().to_string();
        assert!(e.contains("/api/snapshot/import"), "{e}");
        assert!(e.contains("no flag raises it"), "{e}");
        assert!(!e.contains("--import-max-bytes"), "{e}");
    }
    assert_eq!(s.store.read().await.node_count(), 0);

    let r = post_multipart(app, "/api/snapshot/import", vec![file(data)]).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["nodes_imported"], 2);
    assert_eq!(s.store.read().await.node_count(), 2);
}

#[tokio::test]
async fn a_snapshot_past_the_quota_is_refused_whole() {
    let src = state();
    run(&src, "CREATE (:S), (:S), (:S)").await;
    let data = snapshot_bytes(&src).await;
    let (s, _pm, _dir) = state_with_quota(2, 0);
    let r = post_multipart(routes(s.clone()), "/api/snapshot/import", vec![file(data)]).await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(r.json()["nodes_imported"], 0);
    assert_eq!(s.store.read().await.node_count(), 0);
}

/// `data` with its header's declared counts replaced, the body untouched.
fn declaring(data: &[u8], nodes: u64, edges: u64) -> Vec<u8> {
    let mut out = Vec::new();
    crate::snapshot::edit_header(data, &mut out, |h| {
        h.insert("node_count".into(), json!(nodes));
        h.insert("edge_count".into(), json!(edges));
        Ok(())
    })
    .unwrap();
    out
}

#[tokio::test]
async fn a_header_that_understates_its_nodes_is_still_held_to_the_quota() {
    // The header said zero, so the up-front check passed, and every node in
    // the body was created regardless of the quota.
    let src = state();
    run(&src, "CREATE (:S), (:S), (:S)").await;
    let data = declaring(&snapshot_bytes(&src).await, 0, 0);
    let (s, _pm, _dir) = state_with_quota(2, 0);
    let r = post_multipart(routes(s.clone()), "/api/snapshot/import", vec![file(data)]).await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS, "{}", r.text());
    assert_eq!(r.json()["nodes_imported"], 0);
    assert_eq!(s.store.read().await.node_count(), 0, "the import is rolled back whole");
}

#[tokio::test]
async fn a_header_that_understates_its_edges_is_still_held_to_the_quota() {
    let src = state();
    run(&src, "CREATE (:S)-[:R]->(:S), (:S)-[:R]->(:S)").await;
    let data = declaring(&snapshot_bytes(&src).await, 4, 0);
    let (s, _pm, _dir) = state_with_quota(100, 1);
    let r = post_multipart(routes(s.clone()), "/api/snapshot/import", vec![file(data)]).await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS, "{}", r.text());
    let store = s.store.read().await;
    assert_eq!((store.node_count(), store.edge_count()), (0, 0));
}

#[tokio::test]
async fn an_understated_header_that_fits_still_imports() {
    // The header is not trusted, but neither is it required to be right: a
    // file from another tool that gets the counts wrong imports if its body
    // fits.
    let src = state();
    run(&src, "CREATE (:S), (:S)").await;
    let data = declaring(&snapshot_bytes(&src).await, 0, 0);
    let (s, _pm, _dir) = state_with_quota(5, 0);
    let r = post_multipart(routes(s.clone()), "/api/snapshot/import", vec![file(data)]).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(s.store.read().await.node_count(), 2);
}

#[tokio::test]
async fn repeated_snapshot_imports_count_what_earlier_ones_added() {
    // A snapshot import is not journalled, so the quota counter does not see
    // its rows; each upload used to be checked against the count before any
    // of them.
    let src = state();
    run(&src, "CREATE (:S), (:S)").await;
    let data = snapshot_bytes(&src).await;
    let (s, _pm, _dir) = state_with_quota(3, 0);
    let r = post_multipart(routes(s.clone()), "/api/snapshot/import", vec![file(data.clone())]).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let r = post_multipart(routes(s.clone()), "/api/snapshot/import", vec![file(data)]).await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS, "{}", r.text());
    assert_eq!(s.store.read().await.node_count(), 2);
}

#[tokio::test]
async fn encrypted_snapshots_need_the_key_and_refuse_dedup() {
    let key = Arc::new([3u8; crate::snapshot::encryption::KEY_BYTES]);
    let mut src = state();
    src.snapshot_key = Some(Arc::clone(&key));
    run(&src, "CREATE (:Secret {v: 1})").await;
    let r = send(
        routes(src.clone()),
        Request::builder()
            .method("POST")
            .uri("/api/snapshot/export")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert!(r.header("content-disposition").contains(".enc"));
    let data = r.bytes.to_vec();

    let r = post_multipart(
        routes(state()),
        "/api/snapshot/import",
        vec![file(data.clone())],
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .contains("no --snapshot-key"));

    let mut keyed = state();
    keyed.snapshot_key = Some(Arc::clone(&key));
    let r = post_multipart(
        routes(keyed.clone()),
        "/api/snapshot/import?dedup_key=v",
        vec![file(data.clone())],
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(r.json()["error"]
        .as_str()
        .unwrap()
        .contains("not supported yet"));

    let r = post_multipart(
        routes(keyed.clone()),
        "/api/snapshot/import",
        vec![file(data)],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(keyed.store.read().await.node_count(), 1);
}

// ---------- enrichment and NLQ ----------

#[tokio::test]
async fn enrich_and_verify_report_query_errors_and_empty_work() {
    // The policy is process-global and only these handlers read it; this is
    // the only test that sets it, and it is restored to the default at the end.
    let policy = json!({ "policies": { "Asset": { "vendor": { "trust_floor": 0.5 } } } });
    let r = post_json(routes(state()), "/api/enrich/policy", policy).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["declared_properties"], 1);

    let s = state();
    let r = post_json(
        routes(s.clone()),
        "/api/enrich",
        json!({ "query": "MATCH (n RETURN n" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    let r = post_json(
        routes(s.clone()),
        "/api/verify",
        json!({ "query": "MATCH (n RETURN n" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);

    run(&s, "CREATE (:Asset {name: 'pump'})").await;
    let r = post_json(
        routes(s.clone()),
        "/api/verify",
        json!({ "query": "MATCH (a:Asset) RETURN a" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.json()["promoted"], 0);

    if std::env::var("NLQ_PROVIDER").is_err() {
        // With no provider configured the fill phase is refused rather than
        // sending the node's values to a default third party.
        let r = post_json(
            routes(s.clone()),
            "/api/enrich",
            json!({ "query": "MATCH (a:Asset) RETURN a" }),
        )
        .await;
        assert_eq!(r.status, StatusCode::INTERNAL_SERVER_ERROR, "{}", r.text());
        assert!(
            r.json()["error"].as_str().unwrap().contains("NLQ_PROVIDER"),
            "{}",
            r.text()
        );
    }

    let r = post_json(routes(state()), "/api/enrich/policy", json!({})).await;
    assert_eq!(r.json()["declared_properties"], 0);
}

#[tokio::test]
async fn retract_withdraws_what_the_model_wrote_and_leaves_ingested_data() {
    use crate::agent::enrich::{ENRICHMENT_PROPERTY, GENERATED_PROPERTY};

    let s = state();
    let (pump, site) = {
        let mut store = s.store.write().await;
        crate::agent::enrich::seed_promoted_enrichment(&mut store)
    };

    let r = post_json(
        routes(s.clone()),
        "/api/retract",
        json!({ "query": "MATCH (p:Pump) RETURN p" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let body = r.json();
    assert_eq!(body["selected_node_ids"], json!([pump.as_u64()]));
    assert_eq!(body["report"]["nodes_processed"], 1, "{}", r.text());
    assert_eq!(body["report"]["properties_removed"], 1, "{}", r.text());
    assert_eq!(body["report"]["edges_removed"], 1, "{}", r.text());
    assert_eq!(
        body["report"]["nodes_removed"],
        1,
        "the Mode node the model created whole: {}",
        r.text()
    );

    let store = s.store.read().await;
    let props = store.node_properties_merged(pump);
    assert_eq!(
        props.get("name"),
        Some(&PropertyValue::String("P1".into())),
        "ingested data survives retraction"
    );
    assert!(props.get("vendor").is_none(), "the promoted value is gone");
    assert!(
        props.get(GENERATED_PROPERTY).is_none(),
        "and so is the marker that said it was generated"
    );
    assert!(
        props.contains_key(ENRICHMENT_PROPERTY),
        "the quarantined evidence stays: retraction withdraws the belief, \
         not the evidence it was taken on"
    );
    let edges = store.get_outgoing_edges(pump);
    assert_eq!(edges.len(), 1, "only the ordinary edge is left");
    assert_eq!(edges[0].target, site);
    assert!(
        store
            .nodes_with_label(&crate::graph::Label::new("Mode"))
            .map(|ids| ids.is_empty())
            .unwrap_or(true),
        "the generated target goes with its edge"
    );
}

#[tokio::test]
async fn retract_and_verify_refuse_a_write_query_before_touching_the_graph() {
    let s = state();
    let (pump, _) = {
        let mut store = s.store.write().await;
        crate::agent::enrich::seed_promoted_enrichment(&mut store)
    };
    let before = s.store.read().await.node_count();

    // Both routes take a client-supplied statement, so each refuses a write
    // at the door rather than handing it to the engine.
    //
    // The refusal is asserted by its **exact** message, not by a `read-only`
    // substring. The engine refuses the write too -- these handlers only ever
    // pass it an immutable reborrow of the store -- and its own message
    // ("`CREATE` writes, and this connection is read-only") contains that
    // substring. A substring assertion therefore passes with the handler's
    // guard deleted, proving nothing about the handler. Break-tested: removing
    // the guard fails this on the message, and only on the message.
    for (path, refusal) in [
        ("/api/retract", "retract query must be read-only"),
        ("/api/verify", "verify query must be read-only"),
    ] {
        let r = post_json(
            routes(s.clone()),
            path,
            json!({ "query": "CREATE (:Sneaked) RETURN 1" }),
        )
        .await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{path}: {}", r.text());
        assert_eq!(r.json()["error"], refusal, "{path}: {}", r.text());
    }
    assert_eq!(
        s.store.read().await.node_count(),
        before,
        "the write never ran"
    );
    assert!(
        s.store
            .read()
            .await
            .node_properties_merged(pump)
            .contains_key("vendor"),
        "and nothing was retracted on the way to the refusal"
    );
}

#[tokio::test]
async fn nlq_without_a_configured_provider_is_refused() {
    if std::env::var("NLQ_PROVIDER").is_ok() {
        return; // the refusal under test is for an unset provider
    }
    let r = post_json(
        routes(state()),
        "/api/nlq",
        json!({ "question": "who knows ada?" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(
        r.json()["error"].as_str().unwrap().contains("NLQ_PROVIDER"),
        "{}",
        r.text()
    );
}

// ---------- truncated uploads, odd storage, empty graphs ----------

/// A multipart body cut off inside the part named `name`, with no closing
/// boundary: what a client that dies mid-upload sends.
async fn post_truncated(app: Router, uri: &str, before: &str, name: &str) -> Reply {
    const B: &str = "TRUNC";
    let body = format!(
        "{before}--{B}\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"x\"\r\n\r\nabc,def"
    );
    send(
        app,
        Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", format!("multipart/form-data; boundary={B}"))
            .body(Body::from(body))
            .unwrap(),
    )
    .await
}

fn label_part() -> String {
    "--TRUNC\r\nContent-Disposition: form-data; name=\"label\"\r\n\r\nP\r\n".to_string()
}

#[tokio::test]
async fn an_upload_cut_off_inside_the_file_is_a_400() {
    let s = state();
    let r = post_truncated(routes(s.clone()), "/api/import/csv", &label_part(), "file").await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(
        r.json()["error"]
            .as_str()
            .unwrap()
            .starts_with("Failed to read file"),
        "{}",
        r.text()
    );

    let r = post_truncated(routes(s.clone()), "/api/snapshot/import", "", "file").await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(
        r.json()["error"]
            .as_str()
            .unwrap()
            .starts_with("Failed to read file"),
        "{}",
        r.text()
    );

    let r = post_truncated(
        routes(s.clone()),
        "/api/import/parquet?label=Doc",
        "",
        "file",
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(
        r.json()["error"]
            .as_str()
            .unwrap()
            .starts_with("could not read the file"),
        "{}",
        r.text()
    );
    assert_eq!(s.store.read().await.node_count(), 0);
}

/// Cut off before the file, the upload used to be answered "No file field",
/// since a read error ended the field loop as the end of the form would (#336).
/// It is answered with the error itself.
#[tokio::test]
async fn an_upload_cut_off_inside_a_text_field_names_the_multipart_error() {
    let r = post_truncated(routes(state()), "/api/import/csv", "", "label").await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    let e = r.json()["error"].as_str().unwrap().to_string();
    assert!(e.starts_with("Failed to read field 'label': "), "{e}");
    assert_ne!(e, "Failed to read field 'label': ");

    let r = post_truncated(
        routes(state()),
        "/api/import/parquet?label=Doc",
        "",
        "label",
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(
        r.json()["error"]
            .as_str()
            .unwrap()
            .starts_with("could not read the multipart request: "),
        "{}",
        r.text()
    );

    // Not multipart at all past the first boundary line.
    let r = send(
        routes(state()),
        Request::builder()
            .method("POST")
            .uri("/api/import/csv")
            .header("content-type", "multipart/form-data; boundary=B")
            .body(Body::from("--B\r\nno headers here"))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(
        r.json()["error"]
            .as_str()
            .unwrap()
            .starts_with("Failed to read multipart request: "),
        "{}",
        r.text()
    );
}

#[tokio::test]
async fn a_snapshot_that_cannot_be_persisted_is_still_imported() {
    let src = state();
    run(&src, "CREATE (:S)").await;
    let data = snapshot_bytes(&src).await;
    // The data path is a regular file, so the snapshots directory cannot be made.
    let dir = tempfile::tempdir().unwrap();
    let not_a_dir = dir.path().join("file");
    std::fs::write(&not_a_dir, b"x").unwrap();
    let mut dst = state();
    dst.data_path = Some(not_a_dir.to_string_lossy().into_owned());
    let r = post_multipart(
        routes(dst.clone()),
        "/api/snapshot/import",
        vec![file(data)],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(dst.store.read().await.node_count(), 1);
}

#[tokio::test]
async fn the_schema_of_an_empty_graph_has_no_degree() {
    let j = get_uri(routes(state()), "/api/schema").await.json();
    assert_eq!(j["node_types"], json!([]));
    assert_eq!(j["edge_types"], json!([]));
    assert_eq!(j["statistics"]["total_nodes"], 0);
    assert_eq!(j["statistics"]["avg_out_degree"], 0.0);
}

#[tokio::test]
async fn a_stream_that_fails_after_its_first_chunk_ends_with_an_error_trailer() {
    // Row 300 divides by zero, after the first 256-row chunk has been sent.
    let r = stream(
        routes(state()),
        json!({ "query": "UNWIND range(1, 300) AS x RETURN 10 / (300 - x) AS q" }),
    )
    .await;
    assert_eq!(
        r.status,
        StatusCode::OK,
        "the status went out with the first chunk"
    );
    let lines = ndjson_lines(&r);
    let last = lines.last().unwrap();
    assert!(
        last.get("done").is_none(),
        "a failed stream must not say done: {last}"
    );
    assert!(last["error"].is_string(), "{last}");
    assert_eq!(
        last["rows"],
        (lines.len() - 2) as u64,
        "rows counts what was sent"
    );
}

// ---------- what an NLQ call cost (COST-07, #1790) ----------

/// A state whose default tenant asks a stub OpenAI at `base_url`.
fn state_asking(base_url: &str) -> AppState {
    state_asking_model(base_url, "stub")
}

/// `state_asking`, for a given model name.
fn state_asking_model(base_url: &str, model: &str) -> AppState {
    let tenants = crate::persistence::TenantManager::new();
    tenants
        .update_nlq_config(
            "default",
            Some(crate::persistence::tenant::NLQConfig {
                enabled: true,
                provider: crate::persistence::tenant::LLMProvider::OpenAI,
                model: model.to_string(),
                api_key: Some("stub-key".to_string()),
                api_base_url: Some(base_url.to_string()),
                system_prompt: None,
            }),
        )
        .unwrap();
    let mut s = state();
    s.tenant_manager = Some(Arc::new(tenants));
    s
}

#[tokio::test]
async fn nlq_returns_the_tokens_and_latency_of_its_model_call() {
    let srv = crate::nlq::test_http::MockHttp::serve(vec![(
        200,
        json!({
            "choices": [ { "message": { "content": r#"{"cypher":"MATCH (n:Person) RETURN n.name LIMIT 5"}"# } } ],
            "usage": { "prompt_tokens": 412, "completion_tokens": 17, "total_tokens": 429 }
        })
        .to_string(),
    )]);
    let r = post_json(
        routes(state_asking(&srv.base_url)),
        "/api/nlq",
        json!({ "question": "five people" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    assert_eq!(j["cypher"], "MATCH (n:Person) RETURN n.name LIMIT 5");
    assert_eq!(
        j["usage"],
        json!({ "prompt_tokens": 412, "completion_tokens": 17, "total_tokens": 429 })
    );
    let ms = j["llm_latency_ms"].as_f64().unwrap();
    assert!(ms > 0.0 && ms.is_finite(), "{ms}");
    assert!(
        j["cost_usd"].is_null(),
        "no price is known for `stub`, so none is made up: {j}"
    );
    assert_eq!(j["model"], "stub");
}

#[tokio::test]
async fn nlq_prices_a_call_from_nlq_prices_for_the_model_that_ran() {
    // AI-15 (#1732): tokens, latency and dollars per call. The price names a
    // model no other test uses, so the tests that assert a null cost for
    // `stub` cannot see it while this one runs beside them.
    std::env::set_var("NLQ_PRICES", "other=9/9, stub-priced=2.50/10.00");
    let srv = crate::nlq::test_http::MockHttp::serve(vec![(
        200,
        json!({
            "choices": [ { "message": { "content": r#"{"cypher":"MATCH (n) RETURN n"}"# } } ],
            "usage": { "prompt_tokens": 1000, "completion_tokens": 500, "total_tokens": 1500 }
        })
        .to_string(),
    )]);
    let j = post_json(routes(state_asking_model(&srv.base_url, "stub-priced")), "/api/nlq", json!({ "question": "all" }))
        .await
        .json();
    std::env::remove_var("NLQ_PRICES");
    let cost = j["cost_usd"].as_f64().unwrap_or_else(|| panic!("priced: {j}"));
    // 1000 x $2.50/M + 500 x $10.00/M
    assert!((cost - 0.0075).abs() < 1e-12, "{cost}");
}

/// Three calls to a dead provider open its breaker; the third and later say so.
#[tokio::test]
async fn nlq_says_a_dead_provider_is_unavailable_and_stops_calling_it() {
    let dead = crate::nlq::test_http::dead_base_url();
    let ask = |n: usize| {
        let dead = dead.clone();
        async move { post_json(routes(state_asking(&dead)), "/api/nlq", json!({ "question": format!("q{n}") })).await }
    };
    for n in 1..crate::breaker::FAILURES_TO_OPEN as usize {
        assert_eq!(ask(n).await.status, StatusCode::BAD_GATEWAY);
    }
    for n in 10..12 {
        let r = ask(n).await;
        assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE, "{}", r.text());
        let j = r.json();
        assert_eq!(j["alive"], false);
        assert_eq!(j["backend"], "language model (OpenAI)");
        assert_eq!(j["error_kind"], "network_error");
        assert!(j["retry_after_ms"].as_u64().unwrap() > 0, "{j}");
        assert!(!r.text().contains(&dead), "the provider's address is not the caller's business: {j}");
    }
}

#[tokio::test]
async fn nlq_says_null_when_the_provider_reported_no_tokens() {
    let srv = crate::nlq::test_http::MockHttp::serve(vec![(
        200,
        json!({ "choices": [ { "message": { "content": r#"{"cypher":"MATCH (n) RETURN n"}"# } } ] }).to_string(),
    )]);
    let j = post_json(
        routes(state_asking(&srv.base_url)),
        "/api/nlq",
        json!({ "question": "everything" }),
    )
    .await
    .json();
    assert_eq!(
        j["usage"],
        json!({ "prompt_tokens": null, "completion_tokens": null, "total_tokens": null })
    );
}

#[tokio::test]
async fn nlq_maps_upstream_and_validation_errors_to_distinct_http_statuses_and_returns_rejected_cypher() {
    // 1. Upstream HTTP 500 -> NLQError::ApiError -> 502 Bad Gateway (#2692)
    let srv_api = crate::nlq::test_http::MockHttp::serve(vec![(500, "upstream boom".to_string())]);
    let r_api = post_json(
        routes(state_asking(&srv_api.base_url)),
        "/api/nlq",
        json!({ "question": "q1" }),
    )
    .await;
    assert_eq!(r_api.status, StatusCode::BAD_GATEWAY, "{}", r_api.text());
    assert_eq!(r_api.json()["error_kind"], "api_error");

    // 2. Malformed upstream JSON -> NLQError::SerializationError -> 502 Bad Gateway (#2692)
    let srv_ser = crate::nlq::test_http::MockHttp::serve(vec![(200, "not-json-at-all".to_string())]);
    let r_ser = post_json(
        routes(state_asking(&srv_ser.base_url)),
        "/api/nlq",
        json!({ "question": "q2" }),
    )
    .await;
    assert_eq!(r_ser.status, StatusCode::BAD_GATEWAY, "{}", r_ser.text());
    assert_eq!(r_ser.json()["error_kind"], "serialization_error");

    // 3. Unreachable upstream port -> NLQError::NetworkError -> 502 Bad Gateway (#2692)
    let r_net = post_json(
        routes(state_asking("http://127.0.0.1:1")),
        "/api/nlq",
        json!({ "question": "q3" }),
    )
    .await;
    assert_eq!(r_net.status, StatusCode::BAD_GATEWAY, "{}", r_net.text());
    assert_eq!(r_net.json()["error_kind"], "network_error");

    // 4. NLQError::ConfigError mapping -> 503 Service Unavailable (#2692)
    let cfg_resp = nlq_error_response(&crate::nlq::NLQError::ConfigError("bad provider endpoint".into()), None);
    assert_eq!(cfg_resp.status(), StatusCode::SERVICE_UNAVAILABLE);

    // 5. Generated write query -> 400 Bad Request + clause name + rejected `cypher` (#2362, #2692)
    let write_body = json!({
        "choices": [ { "message": { "content": r#"{"cypher":"MATCH (n:Person) CREATE (:Evil) RETURN n"}"# } } ]
    })
    .to_string();
    let srv_write = crate::nlq::test_http::MockHttp::serve(vec![(200, write_body); 4]);
    let r_write = post_json(
        routes(state_asking(&srv_write.base_url)),
        "/api/nlq",
        json!({ "question": "create evil" }),
    )
    .await;
    assert_eq!(r_write.status, StatusCode::BAD_REQUEST, "{}", r_write.text());
    let j_write = r_write.json();
    assert_eq!(j_write["error_kind"], "validation_error");
    assert!(
        j_write["error"].as_str().unwrap_or_default().contains("(CREATE)"),
        "{j_write}"
    );
    assert_eq!(
        j_write["cypher"],
        "MATCH (n:Person) CREATE (:Evil) RETURN n"
    );

    // 6. Generated unparseable query -> 400 Bad Request + "does not parse" + rejected `cypher` (#2362)
    let bad_body = json!({
        "choices": [ { "message": { "content": r#"{"cypher":"MATCH (n:Person WHERE RETURN n"}"# } } ]
    })
    .to_string();
    let srv_bad = crate::nlq::test_http::MockHttp::serve(vec![(200, bad_body); 4]);
    let r_bad = post_json(
        routes(state_asking(&srv_bad.base_url)),
        "/api/nlq",
        json!({ "question": "broken query" }),
    )
    .await;
    assert_eq!(r_bad.status, StatusCode::BAD_REQUEST, "{}", r_bad.text());
    let j_bad = r_bad.json();
    assert_eq!(j_bad["error_kind"], "validation_error");
    let err_str = j_bad["error"].as_str().unwrap_or_default();
    assert!(err_str.contains("does not parse:"), "{j_bad}");
    assert!(!err_str.contains("write operations"), "{j_bad}");
    assert_eq!(j_bad["cypher"], "MATCH (n:Person WHERE RETURN n");
}

#[tokio::test]
async fn metrics_lists_the_model_call_counters() {
    let t = get_uri(routes(state()), "/metrics").await.text();
    for name in [
        "samyama_llm_calls_total",
        "samyama_llm_calls_failed_total",
        "samyama_llm_calls_without_usage_total",
        "samyama_llm_prompt_tokens_total",
        "samyama_llm_completion_tokens_total",
        "samyama_llm_call_duration_seconds_total",
        "samyama_llm_budget_refusals_total",
    ] {
        assert!(t.contains(&format!("# TYPE {name} counter")), "{name}");
    }
}

#[tokio::test]
async fn the_plan_body_fields_force_a_plan_or_are_refused() {
    // CH-PLANEQ's `body_field_plan` probe (LANG-06, #2252): `plan` and
    // `planner` in the body used to be dropped by serde and answered 200
    // with the default plan. They are now `CYPHER plan=… planner=…`.
    let st = state();
    run(&st, "UNWIND range(1,10) AS i CREATE (:P {id: i})").await;
    run(&st, "MATCH (a:P),(b:P) WHERE b.id = a.id + 1 CREATE (a)-[:R]->(b)").await;
    let plan_text = |r: &Reply| r.json()["records"][0][0].as_str().unwrap_or_default().to_string();

    let chain = "EXPLAIN MATCH (a:P)-[:R]->(b:P) RETURN a.id";
    let r = post_json(
        routes(st.clone()),
        "/api/query",
        json!({ "query": chain, "plan": 2, "planner": "cost" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let forced = plan_text(&r);
    assert!(forced.contains("Chosen plan: #2, forced by CYPHER plan=N"), "{forced}");
    let r = post_json(routes(st.clone()), "/api/query", json!({ "query": chain })).await;
    // Without the fields nothing is forced. (The default plan is cost-based
    // since #1729, so it does list candidates; it just picks its own.)
    assert!(!plan_text(&r).contains("forced by CYPHER plan=N"), "{}", r.text());

    // The probe's own statement has one node, so one plan: refused with the
    // count rather than answered with plan 1.
    let r = post_json(
        routes(st.clone()),
        "/api/query",
        json!({
            "query": "EXPLAIN MATCH (p:P) WHERE p.id = 1 RETURN p.id",
            "plan": 2,
            "planner": "cost",
        }),
    )
    .await;
    assert_ne!(r.status, StatusCode::OK, "{}", r.text());
    assert!(r.text().contains("cannot honour CYPHER plan=2"), "{}", r.text());

    // Checked as the prefix is: an unknown planner or runtime is named.
    for (body, why) in [
        (json!({ "query": chain, "planner": "idp" }), "planner=cost"),
        (json!({ "query": chain, "runtime": "slotted" }), "one runtime"),
        (json!({ "query": "CYPHER plan=1 MATCH (p:P) RETURN p.id", "plan": 1 }), "given twice"),
    ] {
        let r = post_json(routes(st.clone()), "/api/query", body.clone()).await;
        assert_ne!(r.status, StatusCode::OK, "{body}: {}", r.text());
        assert!(r.text().contains(why), "{body}: {}", r.text());
    }
    // A value is spliced into the statement, so only a bare word is taken.
    let r = post_json(
        routes(st.clone()),
        "/api/query",
        json!({ "query": "MATCH (p:P) RETURN p.id", "planner": "cost MATCH (n) DETACH DELETE n //" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.text());
    assert_eq!(st.store.read().await.node_count(), 10);
    let r = post_json(
        routes(st),
        "/api/query",
        json!({ "query": "MATCH (p:P) RETURN p.id", "runtime": "volcano", "planner": "legacy" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
}

/// `limit` on `GET /api/slowlog` takes any non-negative integer, as the spec
/// says, and saturates rather than refusing one past `usize` (#2540).
#[test]
fn slowlog_limit_saturates_instead_of_refusing_a_huge_integer() {
    use axum::extract::Query;
    let parse = |q: &str| {
        let uri: axum::http::Uri = format!("/api/slowlog{q}").parse().unwrap();
        Query::<SlowlogParams>::try_from_uri(&uri).map(|Query(p)| p.limit)
    };
    assert_eq!(parse("").unwrap(), None);
    assert_eq!(parse("?limit=3").unwrap(), Some(3));
    assert_eq!(parse("?limit=0").unwrap(), Some(0));
    assert_eq!(
        parse("?limit=99999999999999999999999999999999").unwrap(),
        Some(usize::MAX)
    );
    for bad in ["?limit=-1", "?limit=abc", "?limit=1.5", "?limit="] {
        assert!(parse(bad).is_err(), "{bad} should be refused");
    }
}

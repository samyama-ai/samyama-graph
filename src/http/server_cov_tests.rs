//! Credential checking, audit, CORS, quota admission and the shipped router.

use super::*;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use tower::util::ServiceExt;

/// sha256("test").
const D: &str = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";

fn cred(line: &str) -> Credential {
    Credential::parse(line).unwrap().unwrap()
}

fn b64(s: &str) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let bytes = s.as_bytes();
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(T[((n >> (18 - 6 * i)) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

fn argon2_phc(password: &str) -> String {
    use argon2::password_hash::{PasswordHasher, SaltString};
    let salt = SaltString::encode_b64(b"samyama-http-salt").unwrap();
    argon2::Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .unwrap()
        .to_string()
}

fn store() -> Arc<RwLock<GraphStore>> {
    Arc::new(RwLock::new(GraphStore::new()))
}

async fn send(app: Router, req: Request<Body>) -> (StatusCode, axum::http::HeaderMap, String) {
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        headers,
        String::from_utf8_lossy(&bytes).into_owned(),
    )
}

fn get(uri: &str, auth: Option<&str>) -> Request<Body> {
    let mut b = Request::builder().uri(uri);
    if let Some(a) = auth {
        b = b.header("authorization", a);
    }
    b.body(Body::empty()).unwrap()
}

fn post_json(uri: &str, body: &str, auth: Option<&str>) -> Request<Body> {
    let mut b = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(a) = auth {
        b = b.header("authorization", a);
    }
    b.body(Body::from(body.to_string())).unwrap()
}

// ---------- base64 / authenticate ----------

#[test]
fn base64_decodes_standard_payloads_and_stops_at_padding() {
    assert_eq!(base64_decode("").unwrap(), b"");
    assert_eq!(base64_decode("TWFu").unwrap(), b"Man");
    assert_eq!(base64_decode("TWE=").unwrap(), b"Ma");
    assert_eq!(base64_decode("TQ==").unwrap(), b"M");
    assert_eq!(
        base64_decode(&b64("alice:s3cret/+")).unwrap(),
        b"alice:s3cret/+"
    );
    assert!(
        base64_decode("TW*u").is_none(),
        "an invalid character is refused"
    );
}

#[test]
fn a_bearer_token_authenticates_by_its_digest_and_only_then() {
    let creds = vec![
        cred(&format!("svc:{D}")),
        cred(&format!("other:{}", "a".repeat(64))),
    ];
    assert_eq!(authenticate(&creds, "Bearer test").unwrap().name, "svc");
    assert_eq!(
        authenticate(&creds, "bearer   test  ").unwrap().name,
        "svc",
        "scheme is case-insensitive, token trimmed"
    );
    assert!(authenticate(&creds, "Bearer nope").is_none());
    assert!(
        authenticate(&creds, &format!("Bearer {D}")).is_none(),
        "the digest is not the token"
    );
    assert!(
        authenticate(&creds, "Bearer").is_none(),
        "no space, no credential"
    );
    assert!(
        authenticate(&creds, "Token test").is_none(),
        "an unknown scheme"
    );
}

#[test]
fn basic_auth_checks_only_the_named_users_password() {
    let phc = argon2_phc("hunter2");
    let creds = vec![cred(&format!("alice:{phc}")), cred(&format!("svc:{D}"))];
    let ok = format!("Basic {}", b64("alice:hunter2"));
    assert_eq!(authenticate(&creds, &ok).unwrap().name, "alice");
    assert!(authenticate(&creds, &format!("Basic {}", b64("alice:wrong"))).is_none());
    assert!(authenticate(&creds, &format!("Basic {}", b64("nobody:hunter2"))).is_none());
    // A token credential is never checked as a password.
    assert!(authenticate(&creds, &format!("Basic {}", b64("svc:test"))).is_none());
    assert!(authenticate(&creds, &format!("Basic {}", b64("no-colon"))).is_none());
    assert!(authenticate(&creds, "Basic !!!").is_none(), "not base64");
    assert!(authenticate(&creds, "Basic //8=").is_none(), "not UTF-8");
}

#[test]
fn a_basic_credential_with_a_corrupt_hash_never_matches() {
    let creds = vec![cred("alice:$argon2id$garbage")];
    assert!(authenticate(&creds, &format!("Basic {}", b64("alice:x"))).is_none());
}

#[test]
fn required_role_is_admin_for_management_and_write_for_imports() {
    use crate::auth::Role;
    assert_eq!(required_role(&Method::GET, "/api/tenants"), Role::Admin);
    assert_eq!(
        required_role(&Method::DELETE, "/api/tenants/x"),
        Role::Admin
    );
    assert_eq!(
        required_role(&Method::POST, "/api/snapshot/import"),
        Role::Admin
    );
    assert_eq!(
        required_role(&Method::POST, "/api/enrich/policy"),
        Role::Admin
    );
    assert_eq!(required_role(&Method::POST, "/api/import/csv"), Role::Write);
    assert_eq!(required_role(&Method::POST, "/api/enrich"), Role::Write);
    // #1716. Retraction is destructive and takes a client-supplied selection
    // query, so it is an Admin route. `/api/verify` promotes model-written
    // values into live properties and materializes edges, so it is a write --
    // it used to fall through to `Read`, which means a Read credential that
    // could verify before now gets a 403.
    assert_eq!(required_role(&Method::POST, "/api/retract"), Role::Admin);
    assert_eq!(required_role(&Method::POST, "/api/verify"), Role::Write);
    assert_eq!(
        required_role(&Method::POST, "/api/vector/indexes"),
        Role::Write
    );
    assert_eq!(
        required_role(&Method::GET, "/api/vector/indexes"),
        Role::Read
    );
    assert_eq!(required_role(&Method::POST, "/api/query"), Role::Read);
    // The graph's style (#2029): anyone who reads the graph may see it; changing
    // it is a write.
    assert_eq!(required_role(&Method::GET, "/api/icons"), Role::Read);
    assert_eq!(required_role(&Method::PUT, "/api/icons"), Role::Write);
    assert_eq!(required_role(&Method::GET, "/api/status"), Role::Read);
    // A catalog is loaded by a writer and listed, read and run by a reader
    // (#2026); its entries cannot write, which is checked at import.
    assert_eq!(
        required_role(&Method::POST, "/api/queries/import"),
        Role::Write
    );
    assert_eq!(required_role(&Method::GET, "/api/queries"), Role::Read);
    assert_eq!(required_role(&Method::GET, "/api/queries/x"), Role::Read);
    assert_eq!(
        required_role(&Method::POST, "/api/queries/x/run"),
        Role::Read
    );
    // A view polls this as it polls status: a reader's route (#1771).
    assert_eq!(required_role(&Method::GET, "/api/changes"), Role::Read);
    assert_eq!(required_role(&Method::GET, "/api/cdc/events"), Role::Read);
}

#[test]
fn loopback_detection_errs_towards_warning() {
    assert!(is_loopback("127.0.0.1"));
    assert!(is_loopback("::1"));
    assert!(is_loopback("LOCALHOST"));
    assert!(!is_loopback("0.0.0.0"));
    assert!(!is_loopback("10.1.2.3"));
    assert!(!is_loopback("db.internal"));
}

// ---------- the credential layer, through the shipped router ----------

#[tokio::test]
async fn with_credentials_a_request_without_one_is_401_with_both_schemes() {
    let app = HttpServer::new(store(), 0)
        .with_credentials(vec![cred(&format!("svc:{D}"))])
        .router();
    let (status, headers, body) = send(app.clone(), get("/api/status", None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body, "unauthorized\n");
    assert_eq!(
        headers.get("www-authenticate").unwrap(),
        "Bearer, Basic realm=\"samyama\""
    );
    let (status, _, _) = send(app.clone(), get("/api/status", Some("Bearer wrong"))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _, body) = send(app, get("/api/status", Some("Bearer test"))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.contains("\"healthy\""), "{body}");
}

#[tokio::test]
async fn a_preflight_is_let_through_without_a_credential() {
    let app = HttpServer::new(store(), 0)
        .with_credentials(vec![cred(&format!("svc:{D}"))])
        .router();
    let req = Request::builder()
        .method("OPTIONS")
        .uri("/api/query")
        .body(Body::empty())
        .unwrap();
    let (status, _, _) = send(app, req).await;
    assert_ne!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_read_credential_is_forbidden_a_write_route() {
    let app = HttpServer::new(store(), 0)
        .with_credentials(vec![cred(&format!("ro:{D}:roles=read"))])
        .router();
    let req = post_json(
        "/api/import/json",
        r#"{"label":"X","nodes":[{}]}"#,
        Some("Bearer test"),
    );
    let (status, _, body) = send(app, req).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(body.contains("missing Write role"), "{body}");
}

#[tokio::test]
async fn a_read_credential_may_run_a_read_but_not_a_write_query() {
    let s = store();
    let app = HttpServer::new(Arc::clone(&s), 0)
        .with_credentials(vec![cred(&format!("ro:{D}:roles=read"))])
        .router();
    let (status, _, body) = send(
        app.clone(),
        post_json(
            "/api/query",
            r#"{"query":"RETURN 1 AS x"}"#,
            Some("Bearer test"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, _, body) = send(
        app,
        post_json(
            "/api/query",
            r#"{"query":"CREATE (:X)"}"#,
            Some("Bearer test"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(s.read().await.node_count(), 0);
}

// ---------- audit ----------

#[tokio::test]
async fn the_audit_log_records_writes_with_their_subject_and_skips_reads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audit.log");
    let log = Arc::new(AuditLog::open(&path).unwrap());
    assert!(format!("{log:?}").contains("audit.log"));
    let app = HttpServer::new(store(), 0)
        .with_credentials(vec![cred(&format!("svc:{D}"))])
        .with_audit_log(Arc::clone(&log))
        .router();

    send(app.clone(), get("/api/status", Some("Bearer test"))).await;
    send(
        app.clone(),
        post_json(
            "/api/query",
            r#"{"query":"CREATE (:A)"}"#,
            Some("Bearer test"),
        ),
    )
    .await;
    send(
        app,
        post_json("/api/query", r#"{"query":"CREATE (:B)"}"#, None),
    )
    .await;

    let text = std::fs::read_to_string(&path).unwrap();
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2, "the GET is not audited: {text}");
    assert_eq!(lines[0]["subject"], "svc");
    assert_eq!(lines[0]["method"], "POST");
    assert_eq!(lines[0]["path"], "/api/query");
    assert_eq!(lines[0]["status"], 200);
    assert_eq!(lines[1]["subject"], "unauthenticated");
    assert_eq!(lines[1]["status"], 401);
    assert!(!text.contains("CREATE"), "the body must never be recorded");
}

#[tokio::test]
async fn the_audit_log_records_what_an_agent_retraction_changed() {
    // AI-11 (#1716) asks for entries a change can be diffed from. The entry
    // for an ordinary write says only that one happened; the one for an agent
    // lifecycle route has to say what it did.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audit.log");
    let log = Arc::new(AuditLog::open(&path).unwrap());
    let s = store();
    let pump = crate::agent::enrich::seed_promoted_enrichment(&mut *s.write().await).0;
    let app = HttpServer::new(Arc::clone(&s), 0)
        .with_credentials(vec![cred(&format!("svc:{D}"))])
        .with_audit_log(Arc::clone(&log))
        .router();

    send(
        app.clone(),
        post_json(
            "/api/query",
            r#"{"query":"CREATE (:A)"}"#,
            Some("Bearer test"),
        ),
    )
    .await;
    let (status, _, body) = send(
        app,
        post_json(
            "/api/retract",
            r#"{"query":"MATCH (p:Pump) RETURN p"}"#,
            Some("Bearer test"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let text = std::fs::read_to_string(&path).unwrap();
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2, "{text}");

    // The ordinary write is unchanged by this: its statement carries the data
    // and stays out of the log (#2081), which is why the agent routes are the
    // narrow exception rather than the log recording every body.
    let ordinary = &lines[0];
    assert_eq!(ordinary["path"], "/api/query");
    for field in ["statement", "node_ids", "edge_ids", "before", "after"] {
        assert!(
            ordinary.get(field).is_none(),
            "an ordinary write records no `{field}`: {text}"
        );
    }

    let change = &lines[1];
    assert_eq!(change["path"], "/api/retract");
    assert_eq!(change["status"], 200);
    assert_eq!(change["subject"], "svc");
    assert_eq!(
        change["statement"], "MATCH (p:Pump) RETURN p",
        "the selection statement, so the entry names what was chosen: {text}"
    );
    assert!(
        change["node_ids"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!(pump.as_u64())),
        "{text}"
    );
    assert!(
        !change["edge_ids"].as_array().unwrap().is_empty(),
        "the generated edge that was removed: {text}"
    );

    // The part a diff is computed from. An entry whose two sides are equal
    // records that something was called, not that anything changed, which is
    // the state the row was failing on.
    assert_ne!(change["before"], change["after"], "{text}");
    let before_nodes = change["before"]["nodes"].as_array().unwrap();
    assert!(
        before_nodes
            .iter()
            .any(|n| n["properties"].get("vendor").is_some()),
        "the before side holds the value that was withdrawn: {text}"
    );
    assert!(
        !change["before"]["edges"].as_array().unwrap().is_empty(),
        "{text}"
    );
    let after_nodes = change["after"]["nodes"].as_array().unwrap();
    assert_eq!(
        after_nodes.len(),
        1,
        "the node, still carrying its quarantined evidence: {text}"
    );
    assert!(
        after_nodes[0]["properties"].get("vendor").is_none(),
        "{text}"
    );
    assert!(
        change["after"]["edges"].as_array().unwrap().is_empty(),
        "{text}"
    );
}

#[test]
fn an_audit_log_that_cannot_be_opened_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    // A directory cannot be opened for appending.
    assert!(AuditLog::open(dir.path()).is_err());
}

// ---------- CORS and Private Network Access ----------

#[tokio::test]
async fn pna_is_echoed_only_to_an_allowed_origin_and_bad_origins_are_skipped() {
    let app = HttpServer::new(store(), 0)
        .with_allowed_origins(vec![
            "https://studio.example".to_string(),
            "bad\norigin".to_string(),
        ])
        .router();
    let preflight = |origin: &str| {
        Request::builder()
            .method("OPTIONS")
            .uri("/api/query")
            .header("origin", origin)
            .header("access-control-request-method", "POST")
            .header("access-control-request-private-network", "true")
            .body(Body::empty())
            .unwrap()
    };
    let (_, h, _) = send(app.clone(), preflight("https://studio.example")).await;
    assert_eq!(
        h.get("access-control-allow-private-network").unwrap(),
        "true"
    );
    assert_eq!(
        h.get("access-control-allow-origin").unwrap(),
        "https://studio.example"
    );
    let (_, h, _) = send(app, preflight("https://evil.example")).await;
    assert!(h.get("access-control-allow-private-network").is_none());
    assert!(h.get("access-control-allow-origin").is_none());
}

// ---------- TLS configuration ----------

#[test]
fn a_tls_acceptor_needs_a_certificate_and_a_usable_key() {
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["localhost".to_string()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    assert!(tls_acceptor(&cert.pem(), &key.serialize_pem()).is_ok());

    let err = tls_acceptor("", &key.serialize_pem()).err().unwrap();
    assert_eq!(
        err.to_string(),
        "the certificate file contains no certificate"
    );
    assert!(tls_acceptor(&cert.pem(), "not a key").is_err());

    // A key that does not belong to the certificate is refused too.
    let other = rcgen::KeyPair::generate().unwrap();
    assert!(tls_acceptor(&cert.pem(), &other.serialize_pem()).is_err());
}

// ---------- builder and router wiring ----------

#[tokio::test]
async fn tenant_routes_exist_only_with_a_tenant_manager() {
    let without = HttpServer::new(store(), 0).router();
    let (status, _, _) = send(without, get("/api/tenants", None)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let tm = Arc::new(TenantManager::new());
    let with = HttpServer::new(store(), 0).with_tenant_manager(tm).router();
    let (status, _, body) = send(with, get("/api/tenants", None)).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("\"default\""), "{body}");

    let direct = build_tenant_router(Arc::new(TenantManager::new()));
    let (status, _, _) = send(direct, get("/api/tenants/default", None)).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn the_shipped_router_serves_the_ui_and_the_optimizer() {
    let app = HttpServer::new(store(), 0)
        .with_bind_host("127.0.0.1")
        .with_data_path(None)
        .router();
    let (status, headers, body) = send(app.clone(), get("/", None)).await;
    assert_eq!(status, StatusCode::OK);
    assert!(headers
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("text/html"));
    assert!(
        body.to_lowercase().contains("<html"),
        "{}",
        &body[..body.len().min(80)]
    );
    let (status, _, body) = send(app, get("/optimize/benchmarks", None)).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("sphere"));
}

#[tokio::test]
async fn a_server_with_a_snapshot_key_exports_encrypted_snapshots() {
    let key = Arc::new([7u8; crate::snapshot::encryption::KEY_BYTES]);
    let app = HttpServer::new(store(), 0).with_snapshot_key(key).router();
    let req = Request::builder()
        .method("POST")
        .uri("/api/snapshot/export")
        .body(Body::empty())
        .unwrap();
    let (status, headers, _) = send(app, req).await;
    assert_eq!(status, StatusCode::OK);
    assert!(headers
        .get("content-disposition")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("snapshot.sgsnap.enc"));
}

#[tokio::test]
async fn a_server_with_persistence_writes_through_to_disk() {
    let dir = tempfile::tempdir().unwrap();
    let pm = Arc::new(crate::persistence::PersistenceManager::new(dir.path()).unwrap());
    let app = HttpServer::new(store(), 0)
        .with_persistence(Arc::clone(&pm))
        .router();
    let (status, _, body) = send(
        app,
        post_json("/api/query", r#"{"query":"CREATE (:P), (:P)"}"#, None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(pm.recover("default").unwrap().0.len(), 2);
}

#[tokio::test]
async fn a_global_embed_pipeline_serves_text_search() {
    let cfg = crate::persistence::AutoEmbedConfig {
        provider: crate::persistence::tenant::LLMProvider::Mock,
        embedding_model: "mock".into(),
        api_key: None,
        api_base_url: None,
        chunk_size: 100,
        chunk_overlap: 0,
        vector_dimension: 64,
        embedding_policies: HashMap::new(),
        embedding_property: "embedding".into(),
    };
    let pipeline = Arc::new(EmbedPipeline::new(cfg).unwrap());
    let app = HttpServer::new(store(), 0)
        .with_embed_pipeline(pipeline)
        .router();
    let (status, _, body) = send(
        app,
        post_json(
            "/api/vector-search",
            r#"{"query_text":"hello","k":3}"#,
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(json["mode"], "text");
    assert_eq!(json["query_text"], "hello");
}

// ---------- AppState helpers ----------

fn state(persistence: Option<Arc<crate::persistence::PersistenceManager>>) -> AppState {
    AppState {
        store: store(),
        engine: Arc::new(QueryEngine::new()),
        data_path: None,
        tenant_manager: None,
        embed_pipeline: None,
        embed_cache: Arc::new(RwLock::new(HashMap::new())),
        persistence,
        snapshot_key: None,
        transactions: Default::default(),
        query_catalogs: Default::default(),
    }
}

#[test]
fn without_persistence_nothing_is_refused_by_quota_or_health() {
    let s = state(None);
    assert_eq!(s.quota_refuses("default", u64::MAX, u64::MAX), None);
    assert_eq!(s.writes_refused(), None);
}

#[test]
fn quota_refuses_names_the_resource_that_would_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let pm = Arc::new(crate::persistence::PersistenceManager::new(dir.path()).unwrap());
    pm.tenants()
        .update_quotas(
            "default",
            crate::persistence::ResourceQuotas {
                max_nodes: Some(2),
                max_edges: Some(1),
                ..crate::persistence::ResourceQuotas::unlimited()
            },
        )
        .unwrap();
    let s = state(Some(pm));
    assert_eq!(
        s.quota_refuses("default", 2, 1),
        None,
        "exactly at the limit fits"
    );
    assert_eq!(
        s.quota_refuses("default", 3, 0).as_deref(),
        Some("quota exceeded: nodes (3/2)")
    );
    assert_eq!(
        s.quota_refuses("default", 0, 2).as_deref(),
        Some("quota exceeded: edges (2/1)")
    );
    assert_eq!(s.quota_refuses("no-such-tenant", 99, 99), None);
}

#[test]
fn a_quota_on_edges_alone_leaves_nodes_unbounded() {
    let dir = tempfile::tempdir().unwrap();
    let pm = Arc::new(crate::persistence::PersistenceManager::new(dir.path()).unwrap());
    pm.tenants()
        .update_quotas(
            "default",
            crate::persistence::ResourceQuotas {
                max_edges: Some(1),
                ..crate::persistence::ResourceQuotas::unlimited()
            },
        )
        .unwrap();
    let s = state(Some(pm));
    assert_eq!(s.quota_refuses("default", u64::MAX / 2, 1), None);
    assert_eq!(
        s.quota_refuses("default", 0, 5).as_deref(),
        Some("quota exceeded: edges (5/1)")
    );
}

#[tokio::test]
async fn an_audit_log_on_a_full_disk_does_not_fail_the_request() {
    // `/dev/full` accepts the open and fails every write with ENOSPC.
    let full = std::path::Path::new("/dev/full");
    if !full.exists() {
        return;
    }
    let log = Arc::new(AuditLog::open(full).unwrap());
    let s = store();
    let app = HttpServer::new(Arc::clone(&s), 0)
        .with_audit_log(log)
        .router();
    let (status, _, body) = send(
        app,
        post_json("/api/query", r#"{"query":"CREATE (:Kept)"}"#, None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(s.read().await.node_count(), 1);
}

#[tokio::test]
async fn a_server_on_a_routable_address_still_serves_after_warning() {
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let server = HttpServer::new(store(), port).with_bind_host("0.0.0.0");
    let task = tokio::spawn(async move { server.start().await.map_err(|e| e.to_string()) });

    let mut stream = None;
    for _ in 0..200 {
        if let Ok(s) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await {
            stream = Some(s);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let mut stream = stream.expect("the server never accepted a connection");
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    stream
        .write_all(b"GET /api/status HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    assert!(text.starts_with("HTTP/1.1 200"), "{text}");
    assert!(text.contains("\"healthy\""), "{text}");
    task.abort();
}

#[tokio::test]
async fn a_server_that_cannot_bind_reports_the_error() {
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port();
    let err = HttpServer::new(store(), port).start().await.unwrap_err();
    assert!(!err.to_string().is_empty());
    drop(held);
}

#[tokio::test]
async fn mutate_persists_what_the_body_changed_and_returns_its_value() {
    let dir = tempfile::tempdir().unwrap();
    let pm = Arc::new(crate::persistence::PersistenceManager::new(dir.path()).unwrap());
    let s = state(Some(Arc::clone(&pm)));
    let id = s
        .mutate("default", |store| {
            let id = store.create_node("M");
            let _ = store.set_node_property(
                "default",
                id,
                "k".to_string(),
                crate::graph::PropertyValue::Integer(1),
            );
            id
        })
        .await;
    assert_eq!(s.store.read().await.node_count(), 1);
    let (nodes, _) = pm.recover("default").unwrap();
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].id, id);
}

// ---------------------------------------------------------------------------
// #1716 criterion 3: a schema change an agent proposes is applied by an Admin,
// recorded with a catalog diff, and reverted to exactly the catalog that was
// there before. #2413 shipped these four routes with no test of any of them;
// `cargo check` passing is not evidence that a revert restores anything.
// ---------------------------------------------------------------------------

/// sha256("other"), so a second credential is told apart by its secret rather
/// than by the order the credentials happen to be in.
const D2: &str = "d9298a10d1b0735837dc4bd85dac641b0f3cef27a47e5d53a54f2f3f5b2fcffa";

/// A server with an audit log, which is what the agent routes require, and the
/// credentials the test needs. Returns the router and the log, because the log
/// is where the change ids and the before/after images live.
fn agent_server(
    s: &Arc<RwLock<GraphStore>>,
    path: &std::path::Path,
    creds: Vec<Credential>,
) -> (Router, Arc<AuditLog>) {
    let log = Arc::new(AuditLog::open(path).unwrap());
    let app = HttpServer::new(Arc::clone(s), 0)
        .with_credentials(creds)
        .with_audit_log(Arc::clone(&log))
        .router();
    (app, log)
}

#[tokio::test]
async fn a_schema_proposal_applies_and_reverts_to_the_exact_prior_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let s = store();
    let (app, _log) = agent_server(
        &s,
        &dir.path().join("audit.log"),
        vec![cred(&format!("svc:{D}"))],
    );

    let before = s.read().await.index_catalog();

    // Propose. The diff is the point: an entry that records a call but no
    // difference is what AI-11 was already failing on.
    let (status, headers, body) = send(
        app.clone(),
        post_json(
            "/api/agent/schema/proposals",
            r#"{"agent_id":"agent-1","rationale":"index Pump.name for lookups",
                "statement":"CREATE INDEX ON :Pump(name)"}"#,
            Some("Bearer test"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let proposal: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(proposal["status"], "proposed");
    assert_eq!(proposal["requires_admin_approval"], true);
    assert_eq!(
        proposal["added"].as_array().unwrap().len(),
        1,
        "the proposal names the definition it would add: {body}"
    );
    assert!(
        proposal["removed"].as_array().unwrap().is_empty(),
        "{body}"
    );
    let proposal_id = proposal["proposal_id"].as_str().unwrap().to_string();
    assert_eq!(
        headers
            .get("x-samyama-change-id")
            .map(|v| v.to_str().unwrap()),
        Some(proposal_id.as_str()),
        "the header is how a caller addresses the change it just made"
    );

    // Proposing changes nothing. A proposal that mutated the catalog would make
    // the Admin approval decorative.
    assert_eq!(
        s.read().await.index_catalog(),
        before,
        "a proposal must not touch the live catalog"
    );

    let (status, _, body) = send(
        app.clone(),
        post_json(
            &format!("/api/agent/schema/proposals/{proposal_id}/apply"),
            "{}",
            Some("Bearer test"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let applied: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(applied["applied"], proposal_id.as_str());
    let change_id = applied["change_id"].as_str().unwrap().to_string();
    assert_ne!(
        change_id, proposal_id,
        "the applied change is its own record, not the proposal's"
    );

    let after = s.read().await.index_catalog();
    assert_ne!(after, before, "apply has to actually change the catalog");

    // The lookup route: an operator holding the header can read what changed.
    let (status, _, body) = send(
        app.clone(),
        get(
            &format!("/api/agent/changes/{change_id}"),
            Some("Bearer test"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let record: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(record["agent_id"], "agent-1");
    assert_eq!(record["change_kind"], "schema");
    assert_eq!(record["statement"], "CREATE INDEX ON :Pump(name)");
    assert_ne!(
        record["before"], record["after"],
        "the two sides are what a diff is computed from: {body}"
    );

    // And the whole point of criterion 3.
    let (status, _, body) = send(
        app,
        post_json(
            &format!("/api/agent/changes/{change_id}/revert"),
            "{}",
            Some("Bearer test"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        s.read().await.index_catalog(),
        before,
        "revert restores the exact catalog that was there before the apply"
    );
}

#[tokio::test]
async fn applying_a_schema_proposal_needs_an_admin_approver() {
    // Propose is `Write` and apply is `Admin` on purpose. If a Write
    // credential could apply its own proposal the approval step would be
    // theatre, so this asserts the refusal AND that nothing was applied.
    let dir = tempfile::tempdir().unwrap();
    let s = store();
    let (app, _log) = agent_server(
        &s,
        &dir.path().join("audit.log"),
        vec![cred(&format!("w:{D2}:roles=write"))],
    );
    let before = s.read().await.index_catalog();

    let (status, _, body) = send(
        app.clone(),
        post_json(
            "/api/agent/schema/proposals",
            r#"{"agent_id":"agent-1","rationale":"why not",
                "statement":"CREATE INDEX ON :Pump(name)"}"#,
            Some("Bearer other"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "a Write credential may propose: {body}");
    let id = serde_json::from_str::<serde_json::Value>(&body).unwrap()["proposal_id"]
        .as_str()
        .unwrap()
        .to_string();

    let (status, _, body) = send(
        app,
        post_json(
            &format!("/api/agent/schema/proposals/{id}/apply"),
            "{}",
            Some("Bearer other"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        s.read().await.index_catalog(),
        before,
        "a refused apply must leave the catalog alone"
    );
}

#[tokio::test]
async fn a_schema_proposal_that_was_never_applied_cannot_be_reverted() {
    // Reverting an unapplied proposal would otherwise "restore" a catalog that
    // was never installed, which is a write dressed up as an undo.
    let dir = tempfile::tempdir().unwrap();
    let s = store();
    let (app, _log) = agent_server(
        &s,
        &dir.path().join("audit.log"),
        vec![cred(&format!("svc:{D}"))],
    );

    let (_, _, body) = send(
        app.clone(),
        post_json(
            "/api/agent/schema/proposals",
            r#"{"agent_id":"agent-1","rationale":"not approved",
                "statement":"CREATE INDEX ON :Pump(name)"}"#,
            Some("Bearer test"),
        ),
    )
    .await;
    let id = serde_json::from_str::<serde_json::Value>(&body).unwrap()["proposal_id"]
        .as_str()
        .unwrap()
        .to_string();

    let (status, _, body) = send(
        app,
        post_json(
            &format!("/api/agent/changes/{id}/revert"),
            "{}",
            Some("Bearer test"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap()["error"],
        "a proposal cannot be reverted because it was not applied",
        "asserted on the message, not the status: a 409 is also what a stale \
         revert returns, so the status alone does not say which refusal fired"
    );
}

#[tokio::test]
async fn an_agent_change_is_still_addressable_after_the_audit_log_is_reopened() {
    // The images live in memory and are rebuilt by replaying the file, so a
    // restart is the case where a revert silently stops being possible.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audit.log");
    let s = store();
    let (app, _log) = agent_server(&s, &path, vec![cred(&format!("svc:{D}"))]);

    let (_, _, body) = send(
        app.clone(),
        post_json(
            "/api/agent/schema/proposals",
            r#"{"agent_id":"agent-1","rationale":"survive a restart",
                "statement":"CREATE INDEX ON :Pump(name)"}"#,
            Some("Bearer test"),
        ),
    )
    .await;
    let proposal_id = serde_json::from_str::<serde_json::Value>(&body).unwrap()["proposal_id"]
        .as_str()
        .unwrap()
        .to_string();
    let (_, _, body) = send(
        app,
        post_json(
            &format!("/api/agent/schema/proposals/{proposal_id}/apply"),
            "{}",
            Some("Bearer test"),
        ),
    )
    .await;
    let change_id = serde_json::from_str::<serde_json::Value>(&body).unwrap()["change_id"]
        .as_str()
        .unwrap()
        .to_string();

    let reopened = AuditLog::open(&path).unwrap();
    assert_eq!(reopened.unreadable_changes(), 0, "nothing was dropped");
    let change = reopened
        .change(&change_id)
        .expect("the applied change is rebuilt from the log on reopen");
    assert_eq!(change.change_kind.as_deref(), Some("schema"));
    assert_eq!(change.agent_id.as_deref(), Some("agent-1"));
    assert_ne!(change.before, change.after);
}

#[test]
fn the_addressable_change_index_stays_bounded_as_the_log_grows() {
    // An append-only log grows for the life of the deployment. Keyed by every
    // change it ever held, this map grows with it, and the before/after images
    // are the expensive part -- so the newest are kept and the oldest dropped.
    let dir = tempfile::tempdir().unwrap();
    let log = AuditLog::open(dir.path().join("audit.log")).unwrap();
    let overflow = MAX_TRACKED_CHANGES + 10;
    for i in 0..overflow {
        log.register_change(AuditedChange {
            statement: "CREATE INDEX ON :Pump(name)".to_string(),
            agent_id: Some("agent-1".to_string()),
            change_id: Some(format!("change-{i}")),
            change_kind: Some("schema".to_string()),
            node_ids: Vec::new(),
            edge_ids: Vec::new(),
            before: serde_json::json!({}),
            after: serde_json::json!({ "n": i }),
        });
    }
    assert_eq!(
        log.tracked_changes(),
        MAX_TRACKED_CHANGES,
        "the index is capped, not unbounded"
    );
    assert!(
        log.change(&format!("change-{}", overflow - 1)).is_some(),
        "the newest change stays addressable"
    );
    assert!(
        log.change("change-0").is_none(),
        "the oldest is forgotten, so a lookup 404s instead of the process \
         holding every image it has ever written"
    );
}

#[test]
fn an_entry_naming_a_change_that_cannot_be_read_back_is_counted_not_dropped() {
    // A change recorded in the file but unreadable on reopen is a change
    // nobody can revert. Passing over it quietly is the failure that matters.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audit.log");
    std::fs::write(
        &path,
        concat!(
            // An ordinary entry: no change_id, not a change, no complaint.
            r#"{"at":"t","method":"POST","path":"/api/query","status":200}"#,
            "\n",
            // Names a change, but `node_ids` is not a list of ids.
            r#"{"change_id":"c1","statement":"x","node_ids":"nope"}"#,
            "\n",
            // Not JSON at all -- a truncated tail after a crash.
            "{\"change_id\":\"c2\",\n",
        ),
    )
    .unwrap();

    let log = AuditLog::open(&path).unwrap();
    assert_eq!(
        log.unreadable_changes(),
        1,
        "the entry that named a change and could not be read back is counted"
    );
    assert_eq!(log.tracked_changes(), 0);
    assert!(log.change("c1").is_none());
}

#[test]
fn required_role_gates_the_agent_change_and_schema_routes() {
    use crate::auth::Role;
    // Reverting is destructive and the lookup returns before/after images of
    // whatever the agent touched, so both are Admin. Proposing is inert and is
    // the one step an agent credential performs itself.
    assert_eq!(
        required_role(&Method::GET, "/api/agent/changes/abc"),
        Role::Admin
    );
    assert_eq!(
        required_role(&Method::POST, "/api/agent/changes/abc/revert"),
        Role::Admin
    );
    assert_eq!(
        required_role(&Method::POST, "/api/agent/schema/proposals"),
        Role::Write
    );
    assert_eq!(
        required_role(&Method::POST, "/api/agent/schema/proposals/abc/apply"),
        Role::Admin
    );
}

#[test]
fn opening_an_audit_log_on_a_character_device_does_not_read_it_without_end() {
    // The regression this is here for: #2413 replayed the log on open with
    // `std::fs::read_to_string(&path)`. `--audit-log /dev/full` is a supported
    // target -- `an_audit_log_on_a_full_disk_does_not_fail_the_request` relies
    // on it -- and reading it yields zero bytes for ever, so `open` allocated
    // until the machine ran out of memory. In CI the runner was OOM-killed,
    // which surfaced as "The runner has received a shutdown signal" on both
    // architectures and destroyed the job's logs with it, so three successive
    // runs looked like infrastructure failures rather than this.
    //
    // There is no assertion on the contents because there are none to have.
    // The property under test is that `open` RETURNS, bounded, so a test that
    // hangs or is killed is this test failing.
    let full = std::path::Path::new("/dev/full");
    if !full.exists() {
        return;
    }
    let log = AuditLog::open(full).expect("/dev/full accepts the open");
    assert_eq!(
        log.tracked_changes(),
        0,
        "a character device holds no replayable history"
    );
    assert_eq!(log.unreadable_changes(), 0);
}

// ---------- capability grants (#2216) ----------

/// An admin mints a grant that may create `:Finding` nodes; the grant is held
/// to exactly that on `/api/query`, may not use any other route, and stops
/// working the moment it is revoked.
#[tokio::test]
async fn a_grant_is_enforced_on_the_query_route_and_revocation_stops_it() {
    crate::auth::grant::test_authority();
    let s = store();
    let app = HttpServer::new(Arc::clone(&s), 0)
        .with_credentials(vec![cred(&format!("ops:{D}"))])
        .router();
    let caveats = format!(
        r#"{{"exp": {}, "tenants": ["default"],
            "ops": [{{"create_node": {{"labels": ["Finding"]}}}}]}}"#,
        crate::auth::grant::now_secs() + 600
    );
    let (status, _, body) = send(
        app.clone(),
        post_json("/api/auth/grants", &caveats, Some("Bearer test")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let minted: serde_json::Value = serde_json::from_str(&body).unwrap();
    let id = minted["id"].as_str().unwrap().to_string();
    let bearer = format!("Bearer {}", minted["token"].as_str().unwrap());

    let query = |q: &str| post_json("/api/query", &serde_json::json!({ "query": q }).to_string(), Some(&bearer));
    let (status, _, body) = send(app.clone(), query("CREATE (:Finding {sev: 3})")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    for q in ["MATCH (n) DETACH DELETE n", "CREATE (:Person)", "MATCH (f:Finding) SET f.sev = 1"] {
        let (status, _, body) = send(app.clone(), query(q)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{q}: {body}");
    }
    assert_eq!(s.read().await.node_count(), 1);

    // Only the query route checks caveats, so it is the only one a grant may use.
    let (status, _, _) = send(app.clone(), get("/api/status", Some(&bearer))).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _, _) = send(
        app.clone(),
        post_json("/api/auth/grants", &caveats, Some(&bearer)),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "a grant minted a grant");

    // A changed token does not authenticate at all.
    let mut forged = bearer.clone();
    forged.push('A');
    let (status, _, _) = send(app.clone(), query("CREATE (:Finding)")).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = send(
        app.clone(),
        post_json("/api/query", r#"{"query":"CREATE (:Finding)"}"#, Some(&forged)),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _, body) = send(
        app.clone(),
        post_json(&format!("/api/auth/grants/{id}/revoke"), "", Some("Bearer test")),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, _, _) = send(app, query("CREATE (:Finding)")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "a revoked grant still ran");
    assert_eq!(s.read().await.node_count(), 2);
}

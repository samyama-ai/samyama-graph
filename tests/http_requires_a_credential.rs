//! The HTTP API can require a credential (REL-08, #1328).
//!
//! `/api/query` executes arbitrary Cypher, including DELETE, and until now
//! nothing on the request path read a credential of any kind. The default is
//! unchanged — an unconfigured server is still open, which is what every
//! existing deployment expects — so what is tested here is that configuring it
//! actually closes the door, and that it closes it on *every* route rather than
//! on the one the test happened to pick.
//!
//! # Through the shipped router
//!
//! Every case goes through `HttpServer::router()`, the same chain the binary
//! serves: PNA middleware, CORS, then this. A hand-built `Router` with the
//! handler attached would prove the handler works and nothing about whether the
//! layer is reached — and the layer ordering is the part most likely to be
//! wrong, because a preflight carries no credential and must still be answered.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use samyama::graph::GraphStore;
use samyama::http::server::{read_credentials, Credential, HttpServer};
use std::sync::Arc;
use tokio::sync::RwLock;
use tower::ServiceExt;

/// sha256("s3cret-token") — the digest a credential file would carry.
const TOKEN: &str = "s3cret-token";

fn digest_of(token: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(token.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

/// A fresh file per call. Keyed on a counter rather than on the content,
/// because the first version named it after `body.len()` and two tests writing
/// different credentials of the same length raced each other -- one truncating
/// the file the other was reading, which surfaced as "names no credentials"
/// from a file that had two.
fn creds_file(body: &str) -> std::path::PathBuf {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static N: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!("samyama-auth-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("temp dir");
    let path = dir.join(format!("creds-{}.txt", N.fetch_add(1, Ordering::Relaxed)));
    std::fs::write(&path, body).expect("write");
    path
}

fn credentials(tokens: &[(&str, &str)]) -> Vec<Credential> {
    let body: String =
        tokens.iter().map(|(n, t)| format!("{n}:{}\n", digest_of(t))).collect();
    read_credentials(&creds_file(&body)).expect("parse")
}

fn app(creds: Vec<Credential>) -> axum::Router {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    HttpServer::new(store, 0)
        .with_allowed_origins(vec!["https://app.example".to_string()])
        .with_credentials(creds)
        .router()
}

async fn status_of(app: axum::Router, req: Request<Body>) -> StatusCode {
    app.oneshot(req).await.expect("response").status()
}

fn get(path: &str, bearer: Option<&str>) -> Request<Body> {
    let mut b = Request::builder().method("GET").uri(path);
    if let Some(t) = bearer {
        b = b.header("authorization", format!("Bearer {t}"));
    }
    b.body(Body::empty()).expect("request")
}

#[tokio::test]
async fn without_a_credential_the_api_is_open_as_before() {
    // The default. Every deployment that exists today runs this way, and an
    // upgrade that started refusing their traffic would be a worse failure than
    // the one this fixes.
    assert_eq!(status_of(app(Vec::new()), get("/api/status", None)).await, StatusCode::OK);
}

#[tokio::test]
async fn a_configured_server_refuses_a_request_with_no_credential() {
    let s = status_of(app(credentials(&[("ops", TOKEN)])), get("/api/status", None)).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn the_right_token_is_accepted_and_a_wrong_one_is_not() {
    let creds = credentials(&[("ops", TOKEN)]);
    assert_eq!(
        status_of(app(creds.clone()), get("/api/status", Some(TOKEN))).await,
        StatusCode::OK
    );
    assert_eq!(
        status_of(app(creds.clone()), get("/api/status", Some("wrong"))).await,
        StatusCode::UNAUTHORIZED
    );
    // A prefix of the real token must not pass. This is what a comparison that
    // stopped at the first differing byte would leak, one byte at a time.
    assert_eq!(
        status_of(app(creds), get("/api/status", Some(&TOKEN[..5]))).await,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn any_of_several_credentials_is_accepted() {
    // More than one line, so revoking one is deleting a line rather than
    // rotating everybody at once.
    let creds = credentials(&[("ops", TOKEN), ("ci", "another-token")]);
    for t in [TOKEN, "another-token"] {
        assert_eq!(
            status_of(app(creds.clone()), get("/api/status", Some(t))).await,
            StatusCode::OK,
            "token {t} should be accepted"
        );
    }
    assert_eq!(
        status_of(app(creds), get("/api/status", Some("neither"))).await,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn the_scheme_must_be_bearer_and_the_header_must_be_well_formed() {
    let creds = credentials(&[("ops", TOKEN)]);
    for header in [
        format!("Basic {TOKEN}"),          // right token, wrong scheme
        TOKEN.to_string(),                 // no scheme at all
        format!("Bearer{TOKEN}"),          // no separator
        "Bearer".to_string(),              // scheme with nothing after it
    ] {
        let req = Request::builder()
            .method("GET")
            .uri("/api/status")
            .header("authorization", &header)
            .body(Body::empty())
            .expect("request");
        assert_eq!(
            status_of(app(creds.clone()), req).await,
            StatusCode::UNAUTHORIZED,
            "{header:?} should not authenticate"
        );
    }
    // `bearer` lower-case is the same scheme: RFC 7235 says the scheme is
    // case-insensitive, and a client that sends it must not be refused.
    let req = Request::builder()
        .method("GET")
        .uri("/api/status")
        .header("authorization", format!("bearer {TOKEN}"))
        .body(Body::empty())
        .expect("request");
    assert_eq!(status_of(app(creds), req).await, StatusCode::OK);
}

#[tokio::test]
async fn a_refusal_says_bearer_and_nothing_about_which_half_was_wrong() {
    let res = app(credentials(&[("ops", TOKEN)]))
        .oneshot(get("/api/status", Some("wrong")))
        .await
        .expect("response");
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    let www = res
        .headers()
        .get("www-authenticate")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        www.contains("Bearer"),
        "a 401 has to say how to authenticate, got {www:?}"
    );
    // The body says nothing about *why*. Distinguishing a missing header from
    // a wrong token tells an unauthenticated caller which half to work on.
    let body = axum::body::to_bytes(res.into_body(), 64 * 1024)
        .await
        .expect("body");
    let body = String::from_utf8_lossy(&body);
    assert!(
        !body.contains("token") && !body.contains("header") && !body.contains("password"),
        "the refusal body names the cause: {body:?}"
    );
}

#[tokio::test]
async fn the_preflight_is_answered_without_a_credential() {
    // The ordering case. A browser sends OPTIONS *before* deciding whether the
    // real request is allowed, and it carries no Authorization header. If
    // authentication ran outside CORS, or did not exempt OPTIONS, every
    // cross-origin call would fail at the preflight -- and the usual repair for
    // that is to turn authentication off.
    let req = Request::builder()
        .method("OPTIONS")
        .uri("/api/query")
        .header("origin", "https://app.example")
        .header("access-control-request-method", "POST")
        .body(Body::empty())
        .expect("request");
    let res = app(credentials(&[("ops", TOKEN)])).oneshot(req).await.expect("response");
    assert!(
        res.status().is_success(),
        "the preflight was refused with {}",
        res.status()
    );
    assert_eq!(
        res.headers()
            .get("access-control-allow-origin")
            .and_then(|v| v.to_str().ok()),
        Some("https://app.example"),
        "CORS still has to answer the preflight it was reached for"
    );
}

#[tokio::test]
async fn every_route_is_covered_and_not_just_the_one_this_test_picked() {
    // An exemption list is the thing that quietly grows, so there is none --
    // `/metrics` and `/` are authenticated too. `/api/status` alone reports node
    // and edge counts, and `/` is the page that tells a caller where the API is.
    let creds = credentials(&[("ops", TOKEN)]);
    for path in ["/", "/metrics", "/api/status", "/api/schema", "/api/memory"] {
        assert_eq!(
            status_of(app(creds.clone()), get(path, None)).await,
            StatusCode::UNAUTHORIZED,
            "GET {path} was not authenticated"
        );
    }
    // POST as well: the layer is global, but the route table is not, and a
    // write path left open would be the one that matters.
    let req = Request::builder()
        .method("POST")
        .uri("/api/query")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"query":"MATCH (n) DETACH DELETE n"}"#))
        .expect("request");
    assert_eq!(
        status_of(app(creds), req).await,
        StatusCode::UNAUTHORIZED,
        "an unauthenticated DELETE reached the query handler"
    );
}

/// An argon2 hash of `password`, made the way `samyama auth-user` makes one.
fn hash(password: &str) -> String {
    use argon2::password_hash::{rand_core::OsRng, PasswordHasher, SaltString};
    let salt = SaltString::generate(&mut OsRng);
    argon2::Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .expect("hash")
        .to_string()
}

fn basic(user: &str, password: &str) -> String {
    use std::fmt::Write;
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let raw = format!("{user}:{password}").into_bytes();
    let mut out = String::new();
    for chunk in raw.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = u32::from_be_bytes([0, b[0], b[1], b[2]]);
        for i in 0..4 {
            if i <= chunk.len() {
                let _ = write!(out, "{}", T[((n >> (18 - i * 6)) & 0x3f) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    format!("Basic {out}")
}

fn with_header(path: &str, header: &str) -> Request<Body> {
    Request::builder()
        .method("GET")
        .uri(path)
        .header("authorization", header)
        .body(Body::empty())
        .expect("request")
}

fn user_credentials(name: &str, password: &str) -> Vec<Credential> {
    read_credentials(&creds_file(&format!("{name}:{}\n", hash(password)))).expect("parse")
}

#[tokio::test]
async fn a_user_authenticates_with_a_password() {
    // REL-08's credential store:
    // "MUST support authentication (username/password minimum)".
    let creds = user_credentials("alice", "hunter2");
    assert_eq!(
        status_of(app(creds.clone()), with_header("/api/status", &basic("alice", "hunter2"))).await,
        StatusCode::OK
    );
    assert_eq!(
        status_of(app(creds.clone()), with_header("/api/status", &basic("alice", "wrong"))).await,
        StatusCode::UNAUTHORIZED,
        "a wrong password must not authenticate"
    );
    assert_eq!(
        status_of(app(creds), with_header("/api/status", &basic("bob", "hunter2"))).await,
        StatusCode::UNAUTHORIZED,
        "the right password under the wrong name must not authenticate"
    );
}

#[tokio::test]
async fn a_password_is_never_checked_with_the_fast_hash() {
    // The property that makes the two kinds of credential safe to keep in one
    // file: a credential is only ever checked against the scheme its stored
    // form belongs to. Presenting the password as a *bearer token* must fail,
    // because that path hashes with SHA-256 -- and if it succeeded, the slow
    // hash would be decorative.
    let creds = user_credentials("alice", "hunter2");
    assert_eq!(
        status_of(app(creds.clone()), get("/api/status", Some("hunter2"))).await,
        StatusCode::UNAUTHORIZED
    );
    // And the reverse: a machine token presented as a password must fail,
    // rather than being dragged through argon2 against a token digest.
    let tok = credentials(&[("ops", TOKEN)]);
    assert_eq!(
        status_of(app(tok), with_header("/api/status", &basic("ops", TOKEN))).await,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn tokens_and_users_live_in_one_file() {
    // Told apart by the stored form, not by a flag: an argon2 PHC string
    // starts with `$argon2` and a token digest is 64 hex characters.
    let body = format!("ops:{}\nalice:{}\n", digest_of(TOKEN), hash("hunter2"));
    let creds = read_credentials(&creds_file(&body)).expect("parse");
    assert_eq!(creds.len(), 2);

    assert_eq!(
        status_of(app(creds.clone()), get("/api/status", Some(TOKEN))).await,
        StatusCode::OK,
        "the machine token still works"
    );
    assert_eq!(
        status_of(app(creds), with_header("/api/status", &basic("alice", "hunter2"))).await,
        StatusCode::OK,
        "and so does the password"
    );
}

#[tokio::test]
async fn a_refusal_offers_both_schemes() {
    let res = app(user_credentials("alice", "hunter2"))
        .oneshot(get("/api/status", None))
        .await
        .expect("response");
    let www = res
        .headers()
        .get("www-authenticate")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(www.contains("Bearer"), "got {www:?}");
    assert!(www.contains("Basic"), "got {www:?}");
}

#[test]
fn a_malformed_credential_file_is_an_error_not_a_skipped_line() {
    // Skipping is how a typo becomes a server that starts cleanly and accepts
    // one fewer credential than the operator believes it does.
    let good = digest_of(TOKEN);
    for (body, why) in [
        (format!("ops{good}\n"), "no colon"),
        (format!("ops:{}\n", &good[..10]), "digest too short"),
        (format!("ops:{}zz\n", &good[..62]), "not hexadecimal"),
    ] {
        assert!(
            read_credentials(&creds_file(&body)).is_err(),
            "{why} should be refused: {body:?}"
        );
    }
    // And a file naming nobody, which would refuse every request while looking
    // like a configured server.
    assert!(read_credentials(&creds_file("# only a comment\n\n")).is_err());

    // Comments and blank lines around real entries are fine.
    let ok = read_credentials(&creds_file(&format!(
        "# operators\n\nops:{good}\n\n# ci\nci:{good}\n"
    )))
    .expect("should parse");
    assert_eq!(ok.len(), 2);
    assert_eq!(ok[0].name, "ops");
    assert_eq!(ok[1].name, "ci");
}

// ---- Roles and tenant binding (#1328) ----

fn role_credentials(line_suffix: &str) -> Vec<Credential> {
    let body = format!("ops:{}{line_suffix}\n", digest_of(TOKEN));
    read_credentials(&creds_file(&body)).expect("parse")
}

fn post_json(path: &str, body: serde_json::Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(path)
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("request")
}

fn query(q: &str) -> Request<Body> {
    post_json("/api/query", serde_json::json!({ "query": q }))
}

#[tokio::test]
async fn a_line_with_no_roles_can_still_do_everything() {
    // Files written before roles existed have no `roles=`. They must keep the
    // access they had, or the upgrade refuses every request they send.
    let creds = role_credentials("");
    assert_eq!(status_of(app(creds.clone()), query("CREATE (:T)")).await, StatusCode::OK);
    assert_eq!(status_of(app(creds), query("MATCH (n) RETURN n")).await, StatusCode::OK);
}

#[tokio::test]
async fn a_read_credential_reads_and_is_refused_a_write() {
    let creds = role_credentials(":roles=read");
    assert_eq!(status_of(app(creds.clone()), query("MATCH (n) RETURN n")).await, StatusCode::OK);
    assert_eq!(status_of(app(creds.clone()), query("CREATE (:T)")).await, StatusCode::FORBIDDEN);
    let export = post_json(
        "/api/query/export",
        serde_json::json!({ "query": "CREATE (:T) RETURN 1", "format": "csv" }),
    );
    assert_eq!(status_of(app(creds), export).await, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn every_mutating_route_needs_more_than_read() {
    // The role floor is by route, before any handler runs. A read credential
    // gets 403 on each of these whatever the body says.
    let creds = role_credentials(":roles=read");
    for path in [
        "/api/import/csv",
        "/api/import/json",
        "/api/import/parquet",
        "/api/snapshot/import",
        "/api/enrich",
        "/api/enrich/policy",
        "/api/evidence/sync",
        "/api/vector/indexes",
        "/api/tenants",
        "/api/subgraphs",
        "/v1/memories",
        "/v1/memories/",
        "/api/tiers",
    ] {
        let s = status_of(app(creds.clone()), post_json(path, serde_json::json!({}))).await;
        assert_eq!(s, StatusCode::FORBIDDEN, "{path} let a read credential through");
    }
    let s = status_of(app(creds.clone()), get("/api/tenants", Some(TOKEN))).await;
    assert_eq!(s, StatusCode::FORBIDDEN, "tenant listing is admin-only");
    let put_struct = axum::http::Request::builder()
        .method("PUT")
        .uri("/api/structure")
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {TOKEN}"))
        .body(Body::from(r#"{"structures":[]}"#))
        .unwrap();
    assert_eq!(
        status_of(app(creds), put_struct).await,
        StatusCode::FORBIDDEN,
        "PUT /api/structure must require write role"
    );
}

/// The running algorithms are every tenant's, and a cancel stops one whoever
/// started it, so both are an operator's: a read or write credential is
/// refused before the handler runs (#1693).
#[tokio::test]
async fn watching_and_cancelling_running_algorithms_is_admin_only() {
    for roles in [":roles=read", ":roles=write"] {
        let creds = role_credentials(roles);
        let s = status_of(app(creds.clone()), get("/api/algorithms/running", Some(TOKEN))).await;
        assert_eq!(s, StatusCode::FORBIDDEN, "{roles}: the running list let a non-admin through");
        let s = status_of(app(creds), post_json("/api/algorithms/running/1/cancel", serde_json::json!({}))).await;
        assert_eq!(s, StatusCode::FORBIDDEN, "{roles}: cancel let a non-admin through");
    }
    let admin = role_credentials(":roles=admin");
    assert_eq!(status_of(app(admin.clone()), get("/api/algorithms/running", Some(TOKEN))).await, StatusCode::OK);
    // Admin reaches the handler: no such call, so 404, not 403.
    let s = status_of(app(admin), post_json("/api/algorithms/running/999999999/cancel", serde_json::json!({}))).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}

/// Storage tiering is process-wide: the route is an operator's, and the
/// procedures that change it are refused to a read credential.
#[tokio::test]
async fn storage_tiering_is_not_a_readers_to_change() {
    let write = role_credentials(":roles=write");
    let s = status_of(app(write.clone()), post_json("/api/tiers", serde_json::json!({"evict": true}))).await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    assert_eq!(status_of(app(write.clone()), get("/api/tiers", Some(TOKEN))).await, StatusCode::FORBIDDEN);
    let admin = role_credentials(":roles=admin");
    assert_eq!(status_of(app(admin), get("/api/tiers", Some(TOKEN))).await, StatusCode::OK);

    let read = role_credentials(":roles=read");
    for q in ["CALL db.evict()", "CALL db.setHotBudget(0)", "CALL db.sethotbudget(0) YIELD cache_bytes RETURN cache_bytes"] {
        assert_eq!(status_of(app(read.clone()), query(q)).await, StatusCode::FORBIDDEN, "{q}");
    }
    assert_eq!(status_of(app(write), query("CALL db.evict()")).await, StatusCode::OK);
    assert_eq!(status_of(app(read), query("CALL db.tier()")).await, StatusCode::OK);
}

#[tokio::test]
async fn a_write_credential_writes_but_cannot_manage_tenants() {
    let creds = role_credentials(":roles=write");
    assert_eq!(status_of(app(creds.clone()), query("CREATE (:T)")).await, StatusCode::OK);
    assert_eq!(status_of(app(creds.clone()), query("MATCH (n) RETURN n")).await, StatusCode::OK);
    let s = status_of(app(creds), post_json("/api/snapshot/import", serde_json::json!({}))).await;
    assert_eq!(s, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn a_tenant_bound_credential_cannot_address_another_graph() {
    let creds = role_credentials(":tenant=acme");
    let r = post_json("/api/query", serde_json::json!({ "query": "RETURN 1", "graph": "default" }));
    assert_eq!(status_of(app(creds), r).await, StatusCode::FORBIDDEN);
}

#[test]
fn a_misspelt_role_stops_the_server_from_starting() {
    let body = format!("ops:{}:roles=writ\n", digest_of(TOKEN));
    let e = read_credentials(&creds_file(&body)).expect_err("a typo must not parse");
    assert!(e.contains("writ"), "{e}");
}

//! HTTP server implementation for the Visualizer

use axum::{
    extract::DefaultBodyLimit,
    response::{Html, IntoResponse},
    routing::{get, post},
    Router,
};
use crate::embed::EmbedPipeline;
use crate::graph::GraphStore;
use crate::persistence::TenantManager;
// Re-exported: these lived here before `auth` was split out, and callers name this path.
pub use crate::auth::{read_credentials, Credential, Secret};
use crate::query::QueryEngine;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tower_http::cors::CorsLayer;
use tracing::info;
use super::handler::{
    query_handler, export_handler, import_parquet_handler, status_handler, changes_handler, memory_handler, memory_estimate_handler, get_tiers_handler, post_tiers_handler, metrics_handler, slowlog_handler, slowlog_reset_handler, running_algorithms_handler, cancel_running_algorithm_handler, schema_handler, sample_handler,
    import_csv_handler, import_json_handler,
    export_snapshot_handler, restore_snapshot_handler,
    set_enrich_policy_handler, tenant_enrich_handler, verify_handler, retract_handler,
    tenant_nlq_handler, algorithm_catalog_handler,
};
use super::vector::{list_indexes_handler, create_index_handler, search_handler};
use super::structure::{
    list_hierarchies_handler, hierarchy_cues_handler,
    get_structure_handler, put_structure_handler, structure_cues_handler,
};

/// HA-09: Build the tenant CRUD sub-router backed by the shared `TenantManager`.
/// Exposed at the crate level so integration tests can mount it in isolation.
pub fn build_tenant_router(tenants: Arc<TenantManager>) -> axum::Router {
    let cache = Arc::new(RwLock::new(HashMap::<String, Arc<EmbedPipeline>>::new()));
    super::tenants::router(tenants, cache)
}
use rust_embed::RustEmbed;

#[derive(RustEmbed)]
#[folder = "src/http/static/"]
struct Assets;

async fn static_handler() -> impl IntoResponse {
    match Assets::get("index.html") {
        Some(content) => {
            let html = std::str::from_utf8(content.data.as_ref()).unwrap_or("Error: Invalid UTF-8 in index.html");
            Html(html.to_string())
        },
        None => Html("<h1>Error: index.html not found</h1><p>Ensure src/http/static/index.html exists and was compiled.</p>".to_string()),
    }
}

/// Answer Chrome's Private Network Access preflight.
///
/// A public HTTPS origin (the hosted Studio) may not call a loopback address unless the
/// local server opts in. Chrome sends `Access-Control-Request-Private-Network: true` on the
/// preflight and requires `Access-Control-Allow-Private-Network: true` back; without it the
/// browser blocks the request before it ever reaches the container, which is the first
/// thing a new user following the documented Docker setup hits (#342).
///
/// `CorsLayer` cannot do this -- tower-http has no PNA support -- so the header is added
/// outside it, on the response it produces. Only echoed when the request actually asks for
/// it, so ordinary same-origin traffic is unaffected.
async fn allow_private_network(
    allowed: Arc<Vec<String>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let asked = req
        .headers()
        .get("access-control-request-private-network")
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"true"));
    // Echoed only to an origin on the list. The previous version echoed to
    // whichever origin asked, which is the whole protection: Chrome sends the
    // preflight precisely so a *public* page cannot reach a private address
    // without the local service naming it. Answering "yes" to everyone
    // converts the check into a permission (#1328).
    let permitted = req
        .headers()
        .get(axum::http::header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|o| allowed.iter().any(|a| a == o));
    let mut res = next.run(req).await;
    if asked && permitted {
        res.headers_mut().insert(
            "access-control-allow-private-network",
            axum::http::HeaderValue::from_static("true"),
        );
    }
    res
}

/// A credential the server will accept, stored as a SHA-256 digest.
///
/// **Tokens, not passwords.** A fast hash is the wrong choice for a
/// human-chosen password, where the defence against an offline attack on a
/// stolen file is the cost of each guess -- that needs argon2 or similar. It is
/// the right choice for a high-entropy token, where there is nothing to guess.
/// The file format therefore takes tokens, and `samyama --new-auth-token`
/// prints one from the OS random source rather than inviting a caller to think
/// of one.
///
/// The digest is what is stored, so the file does not hold anything usable
/// against another service if it leaks, and the server never holds the token in
/// cleartext after start-up.


/// Which credential, if any, an `Authorization` header satisfies.
///
/// Two schemes, because the two kinds of caller are different. `Bearer` carries
/// a machine token; `Basic` carries a human's username and password. A
/// credential is only ever checked against the scheme that matches its stored
/// form, so a password can never be verified with the fast hash and a token can
/// never be dragged through argon2.
fn authenticate(credentials: &[Credential], header: &str) -> Option<Credential> {
    let (scheme, rest) = header.split_once(' ')?;
    let rest = rest.trim();

    if scheme.eq_ignore_ascii_case("bearer") {
        // A capability grant (#2216) is verified against the server's grant
        // key, not looked up. The prefix decides which it is: a grant that
        // fails verification is refused, not retried as a machine token.
        if rest.starts_with(crate::auth::grant::TOKEN_PREFIX) {
            return crate::auth::authenticate_grant(rest).ok();
        }
        use sha2::{Digest, Sha256};
        let got: [u8; 32] = Sha256::digest(rest.as_bytes()).into();
        // Every token credential is compared even after one matches, so the
        // time taken does not depend on the position of the matching line.
        return credentials.iter().fold(None, |acc, c| match &c.secret {
            Secret::Token(d) if crate::auth::digests_match(d, &got) => Some(c.clone()),
            _ => acc,
        });
    }

    if scheme.eq_ignore_ascii_case("basic") {
        use argon2::password_hash::{PasswordHash, PasswordVerifier};
        let decoded = base64_decode(rest)?;
        let decoded = String::from_utf8(decoded).ok()?;
        let (user, password) = decoded.split_once(':')?;

        // Only the line naming this user, and only if it holds a password.
        // Verifying against every line would run argon2 once per credential,
        // which turns a login into a way to load the server.
        let c = credentials.iter().find(|c| c.name == user)?;
        let Secret::Password(phc) = &c.secret else { return None };
        let parsed = PasswordHash::new(phc).ok()?;
        argon2::Argon2::default()
            .verify_password(password.as_bytes(), &parsed)
            .ok()
            .map(|()| c.clone())
    } else {
        None
    }
}

/// Standard base64, enough for an HTTP Basic payload.
///
/// Written out rather than taking a dependency for sixteen lines. `base64` is
/// in the tree transitively, but a direct dependency is a direct commitment,
/// and this is the only place the engine decodes any.
fn base64_decode(s: &str) -> Option<Vec<u8>> {
    const TABLE: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = Vec::with_capacity(s.len() * 3 / 4);
    let mut acc: u32 = 0;
    let mut bits = 0u32;
    for b in s.bytes() {
        if b == b'=' {
            break;
        }
        let v = TABLE.iter().position(|&c| c == b)? as u32;
        acc = (acc << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    Some(out)
}

/// Reject a request that carries no accepted credential (REL-08).
///
/// `OPTIONS` is let through unauthenticated on purpose. A CORS preflight
/// carries no `Authorization` header -- the browser sends it *before* deciding
/// whether the real request is allowed -- so authenticating it would make every
/// cross-origin call fail at the preflight, and the usual repair for that is to
/// turn authentication off. It reveals only which methods and headers the
/// endpoint accepts, which the documentation already says.
///
/// Everything else is authenticated, `/metrics` and `/` included. An exemption
/// list is the thing that quietly grows, and `/api/status` alone reports node
/// and edge counts.
/// The least role a route needs, by method and path.
///
/// Deny by default is not possible here -- an unknown route is a 404 either
/// way -- so the rule is the other way round: everything is Read unless it is
/// listed. A new mutating route has to be added here, and
/// `every_mutating_route_needs_more_than_read` fails until it is.
pub(crate) fn required_role(method: &axum::http::Method, path: &str) -> crate::auth::Role {
    use crate::auth::Role;
    use axum::http::Method;
    // The slow-query log holds query text from every tenant, literals
    // included, so reading it is an operator's view, not a reader's (#2079).
    // Likewise the running algorithms: every tenant's calls are listed, and a
    // cancel stops one whoever started it (#1693).
    if path.starts_with("/api/tenants")
        || path.starts_with("/api/auth/")
        || path == "/api/snapshot/import"
        || path == "/api/enrich/policy"
        || path == "/api/retract"
        || path.starts_with("/api/agent/changes")
        || path == "/api/slowlog"
        // Storage tiering is one setting for the whole process: enabling it moves
        // every tenant's strings to disk, and reading it names a server directory.
        || path == "/api/tiers"
        || path.starts_with("/api/algorithms/running")
        // Peer addresses are an operator's view of the deployment (#1661).
        || path == "/api/cluster"
    {
        return Role::Admin;
    }
    if path == "/api/agent/schema/proposals" && *method == Method::POST {
        return Role::Write;
    }
    if path.starts_with("/api/agent/schema/") {
        return Role::Admin;
    }
    if *method == Method::POST
        && (path.starts_with("/api/import/")
            || path == "/api/enrich"
            || path == "/api/verify"
            || path == "/api/evidence/sync"
            || path == "/api/vector/indexes"
            || path == "/api/signals/ingest"
            || path == "/api/queries/import")
    {
        return Role::Write;
    }
    if *method == Method::PUT && (path == "/api/structure" || path == "/api/icons") {
        return Role::Write;
    }
    // Adding or deleting a Mem0-compatible memory writes the graph; search
    // only reads (#2134).
    if path.starts_with("/v1/memories")
        && (*method == Method::DELETE
            || (*method == Method::POST && !super::mem0::is_search_path(path)))
    {
        return Role::Write;
    }
    // Defining or dropping a named subgraph changes the tenant graph's
    // catalog (#337).
    if (*method == Method::POST || *method == Method::DELETE) && path.starts_with("/api/subgraphs") {
        return Role::Write;
    }
    Role::Read
}

/// The connection slot a request holds; given back when the last copy drops.
#[derive(Clone)]
pub(crate) struct HeldConnectionSlot(#[allow(dead_code)] Arc<crate::persistence::ConnectionSlot>);

/// The origins `with_allowed_origins` was given, for the routes CORS does not
/// cover.
#[derive(Clone)]
pub(crate) struct AllowedOrigins(pub(crate) Arc<Vec<String>>);

/// Count a request against the tenant's `max_connections` for as long as it
/// is in flight, or refuse it with 429 at the limit (#1594).
///
/// Over HTTP a "connection" is a request being served, not a TCP connection: a
/// keep-alive connection between requests holds no lock, no transaction and
/// no memory a quota would be protecting, while a request does. The count is
/// the same one RESP connections take, so the quota bounds the tenant's
/// concurrent clients across both. A streamed response holds its slot until
/// the body is finished, which is when the work it stands for is.
///
/// A WebSocket outlives its response, so the slot also travels with the request
/// for the handler to keep.
async fn hold_connection_slot(
    tenants: Arc<TenantManager>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::body::HttpBody;
    let slot = match tenants.admit_connection("default") {
        Ok(slot) => HeldConnectionSlot(Arc::new(slot)),
        Err(e) => {
            return (
                axum::http::StatusCode::TOO_MANY_REQUESTS,
                axum::Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };
    req.extensions_mut().insert(slot.clone());
    let res = next.run(req).await;
    if res.body().size_hint().exact().is_some() {
        return res;
    }
    let (parts, body) = res.into_parts();
    let held = futures::StreamExt::map(body.into_data_stream(), move |chunk| {
        let _ = &slot;
        chunk
    });
    axum::response::Response::from_parts(parts, axum::body::Body::from_stream(held))
}

/// The routes a capability grant may use (#2216).
///
/// A grant's caveats are written in terms of statements, and only the routes
/// that run one check them. Every other route -- imports, exports, enrichment,
/// algorithms, vector search -- would let a grant act outside its caveats, so
/// it is refused until it is taught to check them.
pub(crate) fn grant_route_allowed(method: &axum::http::Method, path: &str) -> Result<(), String> {
    if *method == axum::http::Method::POST && path == "/api/query" {
        Ok(())
    } else {
        Err(format!("unauthorized: a capability grant may not use {method} {path}"))
    }
}

async fn require_credential(
    credentials: Arc<Vec<Credential>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::http::{Method, StatusCode};

    if req.method() == Method::OPTIONS {
        return next.run(req).await;
    }

    let header = req
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    // The name of the credential that matched, resolved before the request is
    // touched. Recorded on the accepted credential rather than on the header,
    // so an audit entry says which line of the credential file was used and
    // never echoes what was presented.
    //
    // `authenticate` rather than a SHA-256 comparison inline: a credential file
    // now holds password hashes beside machine tokens, and which hash to use is
    // decided by the stored form rather than by the caller.
    let matched = header.as_deref().and_then(|h| authenticate(&credentials, h));

    if let Some(matched_cred) = matched {
        // The floor each route needs, before the handler runs. Handlers that
        // run a statement also check the statement itself (a read-only query
        // on `/api/query` needs only Read); this is what keeps every other
        // mutating endpoint -- imports, snapshot restore, tenants -- from being
        // open to a read-only credential.
        let needed = required_role(req.method(), req.uri().path());
        // A grant also has to be on a route that checks its caveats.
        let route_ok = if matched_cred.is_grant() {
            grant_route_allowed(req.method(), req.uri().path())
        } else {
            Ok(())
        };
        if let Err(e) = route_ok.and_then(|()| matched_cred.authorize_role(needed)) {
            return (StatusCode::FORBIDDEN, axum::Json(serde_json::json!({ "error": e })))
                .into_response();
        }
        let mut req = req;
        req.extensions_mut().insert(Subject(matched_cred.clone()));
        let mut res = next.run(req).await;
        // Also on the response. The audit layer is outermost, so it sees the
        // request *before* this one has run and can only learn the subject on
        // the way back out -- a middleware sees the request going in and the
        // response coming out, and an outer layer cannot read what an inner one
        // put in the request.
        res.extensions_mut().insert(Subject(matched_cred));
        return res;
    }

    // The same answer whether the header was missing, malformed, or simply
    // wrong. Distinguishing them tells an unauthenticated caller which half to
    // work on.
    (
        StatusCode::UNAUTHORIZED,
        [(
            axum::http::header::WWW_AUTHENTICATE,
            // Both schemes, so a client knows which it may use. `Basic` carries
            // a realm because some clients will not prompt without one.
            "Bearer, Basic realm=\"samyama\"",
        )],
        "unauthorized\n",
    )
        .into_response()
}

/// Build a rustls acceptor from a PEM certificate chain and private key (REL-09).
///
/// `rustls_pki_types::PemObject` rather than `rustls-pemfile`: the latter is
/// unmaintained (RUSTSEC-2025-0134) and `cargo deny` fails on it, which is how
/// every pull request got stuck earlier today. The parsing is four lines either
/// way.
fn tls_acceptor(
    cert_pem: &str,
    key_pem: &str,
) -> Result<tokio_rustls::TlsAcceptor, Box<dyn std::error::Error + Send + Sync>> {
    use tokio_rustls::rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};

    let certs: Vec<CertificateDer<'static>> =
        CertificateDer::pem_slice_iter(cert_pem.as_bytes()).collect::<Result<_, _>>()?;
    if certs.is_empty() {
        return Err("the certificate file contains no certificate".into());
    }
    let key = PrivateKeyDer::from_pem_slice(key_pem.as_bytes())?;

    // The aws-lc-rs provider by name rather than `ServerConfig::builder()`'s
    // process default (#2457). The default is whichever provider rustls was
    // built with, and if some dependency ever enabled rustls's `ring` feature
    // as well, `builder()` would stop choosing one at all and panic here; with
    // `ring` alone it would silently lose the hybrid post-quantum group, which
    // `ring` does not implement. Naming the provider makes either a build
    // error or nothing.
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = tokio_rustls::rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
}

/// Accept TLS connections and serve `app` over each.
///
/// A failed handshake drops that connection and nothing else: a client with
/// the wrong certificate, or one probing the port, must not be able to stop
/// the listener.
async fn serve_tls(
    listener: tokio::net::TcpListener,
    acceptor: tokio_rustls::TlsAcceptor,
    app: Router,
) -> Result<(), Box<dyn std::error::Error>> {
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::server::conn::auto::Builder;

    loop {
        let (stream, _peer) = listener.accept().await?;
        let acceptor = acceptor.clone();
        let app = app.clone();
        tokio::spawn(async move {
            let Ok(tls) = acceptor.accept(stream).await else {
                return; // handshake refused: their certificate, not our listener
            };
            let service = hyper::service::service_fn(move |req| {
                use tower::Service;
                app.clone().call(req)
            });
            let _ = Builder::new(TokioExecutor::new())
                .serve_connection_with_upgrades(TokioIo::new(tls), service)
                .await;
        });
    }
}

/// The subject a request authenticated as, put in the request's extensions by
/// `require_credential` so the audit layer can name who did something.
///
/// Absent when no credential file is configured -- an unauthenticated server
/// has no subject to record, and writing "anonymous" as though it were an
/// identity would make the log look more informative than it is.
#[derive(Clone, Debug)]
pub struct Subject(pub crate::auth::Credential);

/// What `POST /api/query` tells the audit layer about the statement it ran
/// (#2081): the layer never reads the body, so it cannot work these out.
#[derive(Clone, Debug)]
pub struct AuditedQuery {
    pub tenant: String,
    pub is_write: bool,
    pub query_hash: String,
}

/// Entity-level details supplied by a handler that can describe an agent
/// mutation without teaching the outer audit middleware to parse bodies.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct AuditedChange {
    pub statement: String,
    pub agent_id: Option<String>,
    pub change_id: Option<String>,
    pub change_kind: Option<String>,
    pub node_ids: Vec<u64>,
    pub edge_ids: Vec<u64>,
    pub before: serde_json::Value,
    pub after: serde_json::Value,
}

/// Request marker present only when the server has an audit log configured.
#[derive(Clone, Debug)]
pub struct AuditEnabled(pub Arc<AuditLog>);

/// SHA-256 of a statement, hex. Enough to tell two writes apart or to match one
/// against a known query, without the text, which carries the data. One
/// function for both protocols, so the same statement hashes the same on each.
pub fn query_hash(query: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(query.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

/// Append-only record of every request that can change state (REL-08).
///
/// One JSON object per line, flushed on every write. An audit log buffered in
/// memory is the one kind of log that must not lose its tail: the entries worth
/// having are the ones written just before something went wrong. That is the
/// same argument `SAMYAMA_FSYNC` makes about the WAL, at a thousandth of the
/// volume.
pub struct AuditLog {
    sink: std::sync::Mutex<std::io::BufWriter<std::fs::File>>,
    path: std::path::PathBuf,
    changes: std::sync::Mutex<ChangeIndex>,
}

/// How many agent changes stay addressable for revert.
///
/// The audit log is append-only and grows for the life of a deployment, so a
/// map keyed by every change it has ever recorded grows with it, and holding
/// each one's before/after images is the expensive part. Revert exists for a
/// change an operator is still reasoning about, which is a recent one, so the
/// newest `MAX_TRACKED_CHANGES` stay addressable and older ones are forgotten.
/// A lookup for a forgotten change then 404s, which is the honest answer; the
/// alternative is a process whose memory is a function of its whole history.
const MAX_TRACKED_CHANGES: usize = 4_096;

/// The most bytes of an existing log that are replayed on open.
///
/// A bound rather than trust, because `open` is handed whatever path the
/// operator passed `--audit-log`. `/dev/full` is a legitimate target -- it
/// accepts the open and fails every write with ENOSPC, which is exactly the
/// disk-full behaviour `an_audit_log_on_a_full_disk_does_not_fail_the_request`
/// pins -- and reading it yields zero bytes without end. Replaying such a path
/// unbounded exhausts the machine's memory; on a CI runner it takes the runner
/// down with it, which reads as an infrastructure failure rather than a bug.
const MAX_REPLAY_BYTES: u64 = 256 * 1024 * 1024;

/// The addressable changes, newest-wins and bounded.
#[derive(Default)]
struct ChangeIndex {
    by_id: std::collections::HashMap<String, AuditedChange>,
    /// Insertion order, so the oldest can be dropped once the map is full.
    order: std::collections::VecDeque<String>,
    /// Lines that named a change and could not be read back into one.
    unreadable_changes: usize,
    /// Lines that were not JSON at all -- a truncated tail, most likely.
    unreadable_lines: usize,
}

impl ChangeIndex {
    fn insert(&mut self, id: String, change: AuditedChange) {
        if self.by_id.insert(id.clone(), change).is_none() {
            self.order.push_back(id);
        }
        while self.order.len() > MAX_TRACKED_CHANGES {
            if let Some(oldest) = self.order.pop_front() {
                self.by_id.remove(&oldest);
            }
        }
    }
}

impl std::fmt::Debug for AuditLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuditLog").field("path", &self.path).finish()
    }
}

impl AuditLog {
    /// Open `path` for appending, creating it if absent.
    pub fn open(path: impl Into<std::path::PathBuf>) -> std::io::Result<Self> {
        use std::io::BufRead;
        let path = path.into();
        let mut changes = ChangeIndex::default();
        // Only a regular file within the bound is replayed. A character device
        // accepts the open and never ends, so streaming it line by line
        // exhausts memory just as surely as reading it whole: the bytes arrive
        // with no newline to break on.
        let replayable = std::fs::metadata(&path)
            .map(|meta| meta.is_file() && meta.len() <= MAX_REPLAY_BYTES)
            .unwrap_or(false);
        let handle = if replayable { std::fs::File::open(&path).ok() } else { None };
        if let Some(file) = handle {
            // A line at a time, not `read_to_string`: the log is unbounded, and
            // reading it whole would make start-up cost its entire history in
            // memory even though only the newest entries are kept.
            for line in std::io::BufReader::new(file).lines().map_while(Result::ok) {
                let Ok(entry) = serde_json::from_str::<serde_json::Value>(&line) else {
                    changes.unreadable_lines += 1;
                    continue;
                };
                // Most entries are ordinary requests carrying no `change_id`.
                // Those are not changes, so passing over them loses nothing.
                let Some(change_id) = entry.get("change_id").and_then(serde_json::Value::as_str) else { continue };
                match serde_json::from_value::<AuditedChange>(serde_json::json!({
                    "statement": entry.get("statement").cloned().unwrap_or(serde_json::Value::Null),
                    "agent_id": entry.get("agent_id").cloned().unwrap_or(serde_json::Value::Null),
                    "change_id": change_id,
                    "change_kind": entry.get("change_kind").cloned().unwrap_or(serde_json::Value::Null),
                    "node_ids": entry.get("node_ids").cloned().unwrap_or(serde_json::Value::Null),
                    "edge_ids": entry.get("edge_ids").cloned().unwrap_or(serde_json::Value::Null),
                    "before": entry.get("before").cloned().unwrap_or(serde_json::Value::Null),
                    "after": entry.get("after").cloned().unwrap_or(serde_json::Value::Null),
                })) {
                    Ok(change) => changes.insert(change_id.to_string(), change),
                    // A line that names a change and cannot be read back is a
                    // change nobody can revert. Skipping it quietly is the
                    // failure that matters, so it is counted and reported.
                    Err(_) => changes.unreadable_changes += 1,
                }
            }
        }
        if changes.unreadable_changes > 0 {
            tracing::warn!(
                "{} entries in {} name an agent change that cannot be read back, so those changes cannot be reverted",
                changes.unreadable_changes,
                path.display(),
            );
        }
        if changes.unreadable_lines > 0 {
            tracing::warn!(
                "{} lines in {} are not valid JSON and were passed over; the log has a hole",
                changes.unreadable_lines,
                path.display(),
            );
        }
        let file = std::fs::OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self {
            sink: std::sync::Mutex::new(std::io::BufWriter::new(file)),
            path,
            changes: std::sync::Mutex::new(changes),
        })
    }

    /// How many entries named a change that could not be read back. Non-zero
    /// means that many recorded changes are not revertable.
    pub fn unreadable_changes(&self) -> usize {
        self.changes.lock().unwrap_or_else(|e| e.into_inner()).unreadable_changes
    }

    /// How many changes are addressable right now, at most `MAX_TRACKED_CHANGES`.
    pub fn tracked_changes(&self) -> usize {
        self.changes.lock().unwrap_or_else(|e| e.into_inner()).by_id.len()
    }

    /// Keep the entity snapshots addressable for a safe revert. Records are
    /// also written to the append-only audit file and reconstructed on reopen.
    pub fn register_change(&self, change: AuditedChange) {
        let Some(id) = change.change_id.clone() else { return };
        self.changes.lock().unwrap_or_else(|e| e.into_inner()).insert(id, change);
    }

    pub fn change(&self, id: &str) -> Option<AuditedChange> {
        self.changes.lock().unwrap_or_else(|e| e.into_inner()).by_id.get(id).cloned()
    }

    /// Record one entry. Failures are reported and do not fail the request:
    /// a full disk must not become a denial of service on the API, and the
    /// warning is what says the log has a hole.
    /// `query` is what the query handler reported about the statement, or
    /// `None` for a route that runs no statement or a request refused before
    /// the handler ran. Its three fields are then `null`: unknown, which is not
    /// the same as "not a write", and the entry is kept either way.
    fn record(
        &self,
        subject: &str,
        method: &str,
        path: &str,
        status: u16,
        query: Option<&AuditedQuery>,
        change: Option<&AuditedChange>,
    ) {
        let mut entry = serde_json::json!({
            "at": chrono::Utc::now().to_rfc3339(),
            "protocol": "http",
            "subject": subject,
            "method": method,
            "path": path,
            "status": status,
            "tenant": query.map(|q| q.tenant.as_str()),
            "is_write": query.map(|q| q.is_write),
            "query_hash": query.map(|q| q.query_hash.as_str()),
        });
        if let Some(change) = change {
            // Details are present only for handlers that can supply an
            // entity-level diff. Ordinary Cypher literals remain out of logs.
            entry["statement"] = serde_json::json!(&change.statement);
            if let Some(agent_id) = &change.agent_id {
                entry["agent_id"] = serde_json::json!(agent_id);
            }
            if let Some(change_id) = &change.change_id {
                entry["change_id"] = serde_json::json!(change_id);
            }
            if let Some(change_kind) = &change.change_kind {
                entry["change_kind"] = serde_json::json!(change_kind);
            }
            entry["node_ids"] = serde_json::json!(&change.node_ids);
            entry["edge_ids"] = serde_json::json!(&change.edge_ids);
            entry["before"] = change.before.clone();
            entry["after"] = change.after.clone();
        }
        self.append(&format!("{entry}\n"));
    }

    /// Record one RESP write (#2081). `query_hash` is the SHA-256 of the
    /// statement: enough to tell two writes apart or to match one against a
    /// known query, without the text, which carries the data.
    pub(crate) fn record_resp(
        &self,
        subject: &str,
        command: &str,
        tenant: Option<&str>,
        query_hash: Option<&str>,
        ok: bool,
    ) {
        let entry = serde_json::json!({
            "at": chrono::Utc::now().to_rfc3339(),
            "protocol": "resp",
            "subject": subject,
            "command": command,
            "tenant": tenant,
            "is_write": true,
            "query_hash": query_hash,
            "ok": ok,
        });
        self.append(&format!("{entry}\n"));
    }

    fn append(&self, line: &str) {
        use std::io::Write;
        let mut sink = match self.sink.lock() {
            Ok(s) => s,
            Err(e) => e.into_inner(),
        };
        if let Err(e) = sink.write_all(line.as_bytes()).and_then(|()| sink.flush()) {
            tracing::warn!("audit log write failed, the log now has a hole: {e}");
        }
    }
}

/// Record every request that can change state.
///
/// **Selected by method, not by a list of routes.** `POST`, `PUT`, `PATCH` and
/// `DELETE` are recorded; `GET`, `HEAD` and `OPTIONS` are not. A list of write
/// routes is a list somebody forgets to extend -- the same reason the
/// credential layer exempts nothing -- and a new endpoint is audited the day it
/// is added rather than the day someone remembers.
///
/// The consequence, stated rather than hidden: a **read** submitted as
/// `POST /api/query` is recorded too, since an audit log that occasionally
/// over-records is worth more than one that occasionally misses a write. It is
/// recorded with `is_write: false`, which the query handler reports on the
/// response along with the graph and the statement's hash (#2081), so a reader
/// can filter the writes without this layer parsing Cypher.
///
/// The body is never recorded. It carries the query, which carries the data.
async fn audit(
    log: Arc<AuditLog>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::http::Method;

    let method = req.method().clone();
    let path = req.uri().path().to_string();

    let mut req = req;
    req.extensions_mut().insert(AuditEnabled(Arc::clone(&log)));
    if matches!(method, Method::GET | Method::HEAD | Method::OPTIONS) {
        return next.run(req).await;
    }
    let res = next.run(req).await;
    // Read off the *response*: this layer is outermost, so the credential layer
    // has not run yet when the request passes through it on the way in.
    // `unauthenticated` is a state, not a name -- it is what a request that
    // presented no accepted credential gets, including the 401s.
    let subject = res
        .extensions()
        .get::<Subject>()
        .map(|s| s.0.name.clone())
        .unwrap_or_else(|| "unauthenticated".to_string());
    let query = res.extensions().get::<AuditedQuery>();
    let change = res.extensions().get::<AuditedChange>();
    log.record(&subject, method.as_str(), &path, res.status().as_u16(), query, change);
    res
}

/// Is this address loopback-only?
///
/// Used for the warning on start-up, so it errs towards warning: anything that
/// does not parse as a loopback IP is treated as routable.
pub(crate) fn is_loopback(host: &str) -> bool {
    host.parse::<std::net::IpAddr>().map(|ip| ip.is_loopback()).unwrap_or(false)
        || host.eq_ignore_ascii_case("localhost")
}

/// CORS for exactly the configured origins.
///
/// An empty list produces a layer that allows no cross-origin request, which is
/// the default. `CorsLayer::permissive()` was the previous behaviour and it
/// accepts any origin with credentials-free requests — enough for a page on the
/// open web to drive `/api/query`, which executes arbitrary Cypher (#1328).
/// The request's id, as `request_context` settled it, for anything inside
/// that wants to name the request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestId(pub String);

/// Give every request an id and run it inside a `request` span (#2076).
///
/// The caller's `X-Request-Id` is kept when it is a plausible id, else one is
/// made; either way it is returned in `X-Request-Id` on the response, so a
/// caller can quote it, and every log event the request causes -- the
/// slow-query warning included -- carries it.
pub async fn request_context(
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use crate::logging::{accept_request_id, new_request_id, request_span, REQUEST_ID_HEADER};
    use tracing::Instrument;

    let id = req
        .headers()
        .get(REQUEST_ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(accept_request_id)
        .map(str::to_string)
        .unwrap_or_else(new_request_id);
    let span = request_span(&id, "http");
    // A caller's W3C `traceparent` makes this span part of its trace (#2077).
    #[cfg(feature = "otel")]
    crate::otel::continue_trace(&span, req.headers());
    span.record("method", req.method().as_str());
    span.record("path", req.uri().path());
    req.extensions_mut().insert(RequestId(id.clone()));

    let mut res = next.run(req).instrument(span).await;
    // Accepted ids are ASCII letters, digits and four punctuation marks, and
    // made ones are hex, so this cannot fail; if it ever did, the response
    // goes out without the header rather than not at all.
    if let Ok(v) = axum::http::HeaderValue::from_str(&id) {
        res.headers_mut().insert(REQUEST_ID_HEADER, v);
    }
    res
}

/// The largest `/api/query` body read-only serving reads to classify the
/// statement: axum's default body limit, which that route has.
const READ_ONLY_QUERY_BODY_LIMIT: usize = 2 * 1024 * 1024;

/// Refuse what would change a server that serves read-only (#1679).
///
/// Three kinds of request are refused, with 403 and `WRITE_IN_READ`:
///
/// - a route that changes state: any method but GET, HEAD and OPTIONS on a
///   route [`required_role`] puts above Read. That table is the one the
///   credential check uses, and `every_mutating_route_needs_more_than_read`
///   fails until a new mutating route is added to it, so this cannot fall
///   behind it. GETs it puts above Read (`/api/tenants`, `/api/slowlog`) are
///   reads and still need their credential, not this;
/// - a transaction (`/api/tx/...`), which exists to write;
/// - `POST /api/query` whose statement writes, as the engine's own parser
///   classifies it, or that names a transaction.
///
/// Everything else runs as it would anywhere: a read is served, including the
/// Read-role POSTs that only compute (`/api/vector-search`, `/api/sample`).
async fn refuse_writes(
    what: Arc<str>,
    engine: Arc<QueryEngine>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::http::Method;
    let refuse = |action: &str| {
        (
            axum::http::StatusCode::FORBIDDEN,
            axum::Json(serde_json::json!({
                "error": format!(
                    "this server serves {what} read-only (--serve-snapshot): {action} would \
                     change it, so it was not run"
                ),
                "code": crate::query::error_code::WRITE_IN_READ,
            })),
        )
            .into_response()
    };
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let reads = matches!(method, Method::GET | Method::HEAD | Method::OPTIONS);
    if path.starts_with("/api/tx/")
        || (!reads && required_role(&method, &path) != crate::auth::Role::Read)
    {
        return refuse(&format!("{method} {path}"));
    }
    if method == Method::POST && path == "/api/query" {
        let (parts, body) = req.into_parts();
        let bytes = match axum::body::to_bytes(body, READ_ONLY_QUERY_BODY_LIMIT).await {
            Ok(b) => b,
            Err(_) => {
                return (
                    axum::http::StatusCode::PAYLOAD_TOO_LARGE,
                    axum::Json(serde_json::json!({ "error": "request body too large" })),
                )
                    .into_response()
            }
        };
        if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&bytes) {
            if v.get("tx").is_some_and(|t| !t.is_null()) {
                return refuse("a statement inside a transaction");
            }
            // A statement that does not parse is passed on, and fails there
            // with its parse error, as it would on any server.
            if let Some(q) = v.get("query").and_then(|q| q.as_str()) {
                if engine.statement_is_write(q).unwrap_or(false) {
                    return refuse("this statement");
                }
            }
        }
        return next
            .run(axum::extract::Request::from_parts(parts, axum::body::Body::from(bytes)))
            .await;
    }
    next.run(req).await
}

fn cors_layer(origins: &[String]) -> CorsLayer {
    use axum::http::{header, HeaderName};

    if origins.is_empty() {
        return CorsLayer::new();
    }
    let parsed: Vec<axum::http::HeaderValue> = origins
        .iter()
        .filter_map(|o| match o.parse() {
            Ok(v) => Some(v),
            Err(_) => {
                tracing::warn!("ignoring unparseable CORS origin {o:?}");
                None
            }
        })
        .collect();
    // WHATWG Fetch §3.2.2 excludes `Authorization` from a wildcard (`*`)
    // `Access-Control-Allow-Headers` response, causing spec-strict browsers
    // (Firefox, Safari) to reject authenticated preflights (#2610). List
    // permitted request headers explicitly instead.
    let allowed_headers = [
        header::AUTHORIZATION,
        header::CONTENT_TYPE,
        header::ACCEPT,
        HeaderName::from_static(crate::logging::REQUEST_ID_HEADER),
        HeaderName::from_static(crate::idempotency::HEADER),
        HeaderName::from_static("traceparent"),
        HeaderName::from_static("tracestate"),
        HeaderName::from_static("mcp-session-id"),
        HeaderName::from_static("last-event-id"),
    ];
    CorsLayer::new()
        .allow_origin(parsed)
        .allow_methods(tower_http::cors::Any)
        .allow_headers(allowed_headers)
        // A browser hides response headers from script unless they are
        // exposed; the request id is for the caller to read (#2076).
        // ...and an MCP client in a browser must read the session id
        // `initialize` answers with, to send it back (#2215).
        .expose_headers([
            HeaderName::from_static(crate::logging::REQUEST_ID_HEADER),
            HeaderName::from_static(crate::idempotency::REPLAYED_HEADER),
            HeaderName::from_static(super::mcp::SESSION_HEADER),
        ])
}

/// The largest plain-text error body `json_error_body` reads. A framework
/// rejection is a sentence; anything longer is left as it is.
const PLAIN_ERROR_LIMIT: usize = 64 * 1024;

/// An error answered as `text/plain`, re-answered as `{"error": "<the text>"}`
/// (API-01, #1723).
///
/// The handlers answer every error as JSON. The ones that did not came from
/// axum's extractors, which refuse a request before the handler runs -- broken
/// JSON, a missing field, a body that is not JSON, a multipart body with no
/// boundary, a query string missing a parameter -- and say so in plain text.
/// A client generated from the OpenAPI document parses `{"error": ...}` and
/// failed on exactly the answer meant to tell it what it got wrong.
///
/// The status of those rejections is made **400**, the one handlers already
/// use for a request they cannot act on: axum used 400, 415 or 422 depending on
/// which extractor refused, so a missing `query` was 422 while a missing
/// `nodes` was 400. The message still says which it was. Other statuses keep
/// theirs: 413 is a size limit, not a malformed request, and a 5xx is ours.
///
/// Only `text/plain` error answers are touched. A JSON error, any success, and
/// `/metrics` (a 200 in Prometheus's text format) pass through unchanged.
async fn json_error_body(resp: axum::response::Response) -> axum::response::Response {
    use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE};
    let status = resp.status();
    if !(status.is_client_error() || status.is_server_error()) {
        return resp;
    }
    let plain = resp
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with("text/plain"));
    if !plain {
        return resp;
    }
    let (mut parts, body) = resp.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, PLAIN_ERROR_LIMIT).await else {
        return (status, axum::Json(serde_json::json!({ "error": status.to_string() })))
            .into_response();
    };
    let message = String::from_utf8_lossy(&bytes).trim().to_string();
    let message = if message.is_empty() { status.to_string() } else { message };
    parts.status = match status {
        axum::http::StatusCode::UNSUPPORTED_MEDIA_TYPE | axum::http::StatusCode::UNPROCESSABLE_ENTITY => axum::http::StatusCode::BAD_REQUEST,
        other => other,
    };
    parts.headers.remove(CONTENT_TYPE);
    parts.headers.remove(CONTENT_LENGTH);
    let json = axum::Json(serde_json::json!({ "error": message })).into_response();
    let (json_parts, json_body) = json.into_parts();
    for (k, v) in json_parts.headers.iter() {
        parts.headers.insert(k.clone(), v.clone());
    }
    axum::response::Response::from_parts(parts, json_body)
}

/// Shared application state for HTTP routes
#[derive(Clone)]
pub struct AppState {
    pub store: Arc<RwLock<GraphStore>>,
    pub engine: Arc<QueryEngine>,
    /// Data directory for persisting snapshots (HA-08)
    pub data_path: Option<String>,
    /// Tenant manager for multi-tenancy support
    pub tenant_manager: Option<Arc<TenantManager>>,
    /// Global embed pipeline (fallback when tenant has no embed_config)
    pub embed_pipeline: Option<Arc<EmbedPipeline>>,
    /// Per-tenant EmbedPipeline cache; invalidated on PATCH /api/tenants/:id
    pub embed_cache: Arc<RwLock<HashMap<String, Arc<EmbedPipeline>>>>,
    /// Persistence for writes made over HTTP (#1094, #1106). Without it a write
    /// lives only in memory, and every one of them returns success.
    pub persistence: Option<Arc<crate::persistence::PersistenceManager>>,
    /// Key for encrypting snapshots at rest (REL-09). `None` exports plaintext,
    /// which is the default; import sniffs the file either way.
    pub snapshot_key: Option<Arc<[u8; crate::snapshot::encryption::KEY_BYTES]>>,
    /// Open HTTP transactions, each holding the writer's lock (#1200 step 6b).
    pub transactions: super::transactions::TxnSessions,
    /// Each graph's loaded query catalog (#2026). Persisted in RocksDB per
    /// tenant on non-`--ephemeral` servers and restored at start-up (#2679).
    pub query_catalogs: super::queries::Catalogs,
}

impl AppState {
    /// The graph's tenant time limit, for the engine to weigh against the
    /// server's (#1593). `None` without a tenant manager.
    pub fn query_time_limit(&self, graph: &str) -> Option<std::time::Duration> {
        self.tenant_manager.as_ref()?.query_time_limit(graph)
    }

    /// Take the write lock, run a mutation, and persist whatever it changed.
    ///
    /// Every HTTP path that mutates the graph goes through here. Five did not
    /// (#1106) — Parquet, CSV and JSON import, `/api/enrich` and `/api/verify` all
    /// wrote to memory and returned 200 with nothing on disk — and the shape of the
    /// miss is why this is a method and not a fourth copy of the same six lines:
    /// each handler took the lock itself, so the fix to `query_handler` was not
    /// something the others could inherit.
    ///
    /// The log is applied on the outcome of the *store*, not of `body`. A Cypher
    /// statement that fails is undone, journal included (#1593), but an import or
    /// enrichment body has no such undo: the rows it wrote before failing stay,
    /// and REL-06 does not let disk disagree with memory about rows that are
    /// visible.
    ///
    /// `GraphStore` is passed by `&mut` rather than the guard so that a body cannot
    /// hold the lock past the persist.
    /// Has a write failed to reach disk? A handler that is about to write
    /// should ask before it does.
    ///
    /// Exposed here rather than left to each handler to remember, because the
    /// failure mode of forgetting is silent.
    pub fn writes_refused(&self) -> Option<String> {
        if self.persistence.is_some() && crate::persistence::health::is_degraded() {
            Some(crate::persistence::health::refusal())
        } else {
            None
        }
    }

    /// Would `nodes` new nodes and `edges` new edges take the tenant past its
    /// quota? Asked before the import starts (#1483).
    ///
    /// `mutate` hands the store a ceiling and the store charges each row against
    /// it, which covers every write that goes through the query engine. A bulk
    /// import does not: it calls `create_node` in a loop, and `create_node`
    /// cannot refuse — it returns a `NodeId`. So an import asks here instead,
    /// with the count it already knows, and refuses whole. That matches what
    /// these handlers already do with a ragged CSV row: validate the file, then
    /// write it, so a limit reached on line 900 does not leave 899 nodes behind.
    ///
    /// `None` means it fits, or that no ceiling is configured.
    pub fn quota_refuses(&self, graph: &str, nodes: u64, edges: u64) -> Option<String> {
        let a = self.persistence.as_ref()?.write_admission(graph)?;
        if let Some(max) = a.max_nodes {
            let total = a.nodes_used.saturating_add(nodes);
            if total > max {
                return Some(format!("quota exceeded: nodes ({total}/{max})"));
            }
        }
        if let Some(max) = a.max_edges {
            let total = a.edges_used.saturating_add(edges);
            if total > max {
                return Some(format!("quota exceeded: edges ({total}/{max})"));
            }
        }
        None
    }

    pub async fn mutate<T>(
        &self,
        graph: &str,
        body: impl FnOnce(&mut GraphStore) -> T,
    ) -> T {
        match self.try_mutate(graph, body).await {
            Ok(out) | Err((out, _)) => out,
        }
    }

    /// Run `body` under the store write lock and persist its mutations before
    /// returning (`#1655`, `#2208`). Returns `Err((out, err))` when persistence
    /// fails (`ENOSPC`, `EIO`), after marking persistence degraded so subsequent
    /// writes are refused and the current handler can refuse to acknowledge the
    /// unpersisted write.
    pub async fn try_mutate<T>(
        &self,
        graph: &str,
        body: impl FnOnce(&mut GraphStore) -> T,
    ) -> Result<T, (T, crate::persistence::PersistenceError)> {
        use tracing::Instrument;
        // Stages of the request's trace (#2077): the wait for the writer's
        // lock is where contention shows.
        let mut store = crate::store_lock::write(&self.store)
            .instrument(tracing::debug_span!("samyama.lock.acquire", mode = "write"))
            .await;
        if let Some(pm) = &self.persistence {
            store.enable_write_log();
            // The quota, resolved before the body runs. Checked here it is
            // admission control; checked where it used to be — after the rows
            // were in the store — a breach was a durability divergence and took
            // the process read-only (#1483).
            store.set_write_admission(pm.write_admission(graph));
        }
        let out = body(&mut store);
        // Idempotency keys the body recorded go to disk in the same commit as
        // its rows (#2176). Taken without persistence too, so they do not pile
        // up in a queue nothing drains.
        let keys = store.idempotency_mut().take_pending();
        if let Some(pm) = &self.persistence {
            let mutations = store.take_write_log();
            let _persist =
                tracing::debug_span!("samyama.storage.persist", mutations = mutations.len() as i64, entities = tracing::field::Empty).entered();
            match pm.apply_mutations_keyed(graph, &store, &mutations, &keys) {
                Ok(n) => {
                    _persist.record("entities", n as i64);
                    tracing::debug!("persisted {n} entities from {} mutations", mutations.len())
                }
                Err(e) => {
                    tracing::warn!("failed to persist {} mutations: {e}", mutations.len());
                    crate::persistence::health::mark_degraded(e.to_string());
                    // Under this same lock, so no retry can be answered with
                    // the success this write is about to be refused (#2176).
                    store.idempotency_mut().forget(&keys);
                    return Err((out, e));
                }
            }
        }
        Ok(out)
    }
}

/// HTTP server managing the Visualizer API and static assets
pub struct HttpServer {
    store: Arc<RwLock<GraphStore>>,
    port: u16,
    data_path: Option<String>,
    tenants: Option<Arc<TenantManager>>,
    embed_pipeline: Option<Arc<EmbedPipeline>>,
    persistence: Option<Arc<crate::persistence::PersistenceManager>>,
    /// Address to listen on. Loopback unless asked otherwise (#1328).
    bind_host: String,
    /// Origins allowed to make cross-origin calls, and the only origins the
    /// Private Network Access opt-in is echoed to. Empty by default (#1328).
    allowed_origins: Vec<String>,
    /// Credentials the server accepts. Empty means the API is unauthenticated,
    /// which is the default and the state this server shipped in (#1328).
    credentials: Vec<Credential>,
    /// PEM certificate chain and private key. `None` serves plain HTTP, which
    /// is the default and what every existing deployment does (REL-09).
    tls: Option<(String, String)>,
    /// Where state-changing requests are recorded. `None` records nothing,
    /// which is the default (REL-08).
    audit: Option<Arc<AuditLog>>,
    /// Key for encrypting snapshots at rest (REL-09).
    snapshot_key: Option<Arc<[u8; crate::snapshot::encryption::KEY_BYTES]>>,
    /// Largest request body the CSV, JSON and Parquet import routes accept.
    import_body_limit: usize,
    /// What this server serves read-only, when it does (`--serve-snapshot`,
    /// HW-04, #1679): every request that would change the graph or the
    /// server's state is refused. `None` serves reads and writes as before.
    read_only: Option<Arc<str>>,
}

/// The import routes' body limit unless the operator sets one (#336).
///
/// Without a layer of their own the import routes had axum's default of 2 MB,
/// so any CSV, JSON or Parquet upload past that failed -- the CSV one with "No
/// file field", which sent the caller looking at their form. A CSV upload is
/// streamed and applied in batches, so for it this is only a ceiling. JSON and
/// Parquet are still read whole, and a JSON document parses to several times
/// its size, which is why this is 1 GiB and not the snapshot route's 64 GB.
pub const DEFAULT_IMPORT_BODY_LIMIT: usize = 1024 * 1024 * 1024;

/// The snapshot import route's body limit, which no flag changes (#1596).
///
/// PubMed-v2 (11 GB) and trifecta-pubmed (12 GB) need headroom; 64 GB lets
/// per-source snapshots up to ~50 GB through. The body is buffered in memory by
/// the multipart extractor — see #197 follow-up for streaming-to-disk to drop
/// the RAM ceiling.
pub const SNAPSHOT_IMPORT_BODY_LIMIT: usize = 64 * 1024 * 1024 * 1024;

impl HttpServer {
    /// Create a new HTTP server
    pub fn new(store: Arc<RwLock<GraphStore>>, port: u16) -> Self {
        Self {
            store,
            port,
            data_path: None,
            tenants: None,
            embed_pipeline: None,
            persistence: None,
            // Loopback, not 0.0.0.0. `/api/query` executes arbitrary Cypher
            // including DELETE and nothing authenticates the caller, so the
            // default must not put that on a routable address. The Docker image
            // passes `--host 0.0.0.0` explicitly, which is the deliberate act
            // this default exists to require (#1328).
            bind_host: "127.0.0.1".to_string(),
            allowed_origins: Vec::new(),
            credentials: Vec::new(),
            tls: None,
            audit: None,
            snapshot_key: None,
            import_body_limit: DEFAULT_IMPORT_BODY_LIMIT,
            read_only: None,
        }
    }

    /// Serve read-only (HW-04, #1679): refuse every request that would change
    /// the graph or the server's state, naming `what` in the refusal. See
    /// [`refuse_writes`] for what counts.
    pub fn with_read_only(mut self, what: impl Into<String>) -> Self {
        self.read_only = Some(Arc::from(what.into()));
        self
    }

    /// Address to listen on. Anything other than a loopback address publishes
    /// an unauthenticated write API to the network.
    pub fn with_bind_host(mut self, host: impl Into<String>) -> Self {
        self.bind_host = host.into();
        self
    }

    /// Origins permitted to call this server from a browser.
    ///
    /// Empty means no cross-origin request is allowed and the Private Network
    /// Access header is never echoed. `CorsLayer::permissive()` plus an
    /// unconditional PNA echo used to accept every origin, which turned the
    /// browser's defence against a public page reaching a private address into
    /// a permission granted to whoever asked (#1328).
    pub fn with_allowed_origins(mut self, origins: Vec<String>) -> Self {
        self.allowed_origins = origins;
        self
    }

    /// Credentials the server will accept on the request path (REL-08).
    ///
    /// Empty leaves the API unauthenticated, which is what it has always been
    /// and what the start-up warning is about. This is a change to what an
    /// operator can choose, not to what they get without asking -- the same
    /// shape as `SAMYAMA_FSYNC`. Turning it on by default would break every
    /// existing deployment on upgrade, silently for anyone who does not read
    /// the release notes until their client stops working.
    pub fn with_credentials(mut self, credentials: Vec<Credential>) -> Self {
        self.credentials = credentials;
        self
    }

    /// Serve TLS from this PEM certificate chain and private key (REL-09).
    ///
    /// `None` serves plain HTTP. Off by default for the same reason
    /// authentication is: every deployment that exists today speaks HTTP to
    /// this port, and an upgrade that started refusing them would be a worse
    /// failure than the one it fixes.
    ///
    /// There is no self-signed fallback. A server that quietly invents a
    /// certificate teaches its clients to skip verification, and a client that
    /// skips verification has no transport security at all -- it has the cost
    /// of TLS and none of the guarantee.
    pub fn with_tls(mut self, cert_pem: impl Into<String>, key_pem: impl Into<String>) -> Self {
        self.tls = Some((cert_pem.into(), key_pem.into()));
        self
    }

    /// Record every state-changing request to this log (REL-08).
    ///
    /// Off by default. An audit log is only useful if somebody reads it, and
    /// writing one nobody asked for to a path nobody chose is how a disk fills
    /// up on a machine that was working yesterday.
    pub fn with_audit_log(mut self, log: Arc<AuditLog>) -> Self {
        self.audit = Some(log);
        self
    }

    /// Encrypt exported snapshots with this key (REL-09).
    ///
    /// Import is unaffected by whether this is set: an encrypted file is
    /// recognised by its magic and a plaintext one is read as before, so
    /// turning encryption on does not strand the snapshots already taken.
    pub fn with_snapshot_key(
        mut self,
        key: Arc<[u8; crate::snapshot::encryption::KEY_BYTES]>,
    ) -> Self {
        self.snapshot_key = Some(key);
        self
    }

    /// Largest body, in bytes, that `/api/import/csv`, `/api/import/json` and
    /// `/api/import/parquet` accept; a larger one is answered 413 (#336).
    /// [`DEFAULT_IMPORT_BODY_LIMIT`] unless set.
    pub fn with_import_body_limit(mut self, bytes: usize) -> Self {
        self.import_body_limit = bytes;
        self
    }

    /// Set the data directory for snapshot persistence (HA-08)
    pub fn with_data_path(mut self, path: Option<String>) -> Self {
        self.data_path = path;
        self
    }

    /// HA-09: share a `TenantManager` with the RESP command handler so
    /// tenants created via HTTP are immediately visible to `GRAPH.LIST`.
    pub fn with_tenant_manager(mut self, tenants: Arc<TenantManager>) -> Self {
        self.tenants = Some(tenants);
        self
    }

    /// Persist writes made through the HTTP query endpoint (#1094).
    pub fn with_persistence(mut self, pm: Arc<crate::persistence::PersistenceManager>) -> Self {
        self.persistence = Some(pm);
        self
    }

    /// Set a global embed pipeline used as fallback for all tenants that have
    /// no per-tenant embed_config configured.
    pub fn with_embed_pipeline(mut self, pipeline: Arc<EmbedPipeline>) -> Self {
        self.embed_pipeline = Some(pipeline);
        self
    }

    /// Build the router this server serves, layers and all.
    ///
    /// Separate from `start` so tests can exercise the *shipped* stack. The existing HTTP
    /// tests each assemble their own miniature router, which means anything that lives in a
    /// layer -- CORS, the Private Network Access opt-in (#342) -- was untestable and
    /// therefore untested.
    pub fn router(&self) -> Router {
        self.build_router()
    }

    /// Start the HTTP server
    pub async fn start(&self) -> Result<(), Box<dyn std::error::Error>> {
        let app = self.build_router();

        let addr = format!("{}:{}", self.bind_host, self.port);
        let listener = tokio::net::TcpListener::bind(&addr).await?;

        let scheme = if self.tls.is_some() { "https" } else { "http" };
        info!("HTTP API on {scheme}://{addr}");
        if !is_loopback(&self.bind_host) {
            if self.credentials.is_empty() {
                tracing::warn!(
                    "listening on {} — /api/query executes arbitrary Cypher and no \
                     credential is read off the request; pass --auth-file (#1328)",
                    self.bind_host
                );
            }
            if self.tls.is_none() {
                tracing::warn!(
                    "listening on {} without TLS — queries, results and any \
                     bearer token cross the network in cleartext; pass \
                     --tls-cert and --tls-key (REL-09)",
                    self.bind_host
                );
            }
        }

        match &self.tls {
            None => axum::serve(listener, app).await?,
            Some((cert, key)) => {
                let acceptor = tls_acceptor(cert, key)
                    .map_err(|e| format!("TLS certificate or key is unusable: {e}"))?;
                serve_tls(listener, acceptor, app).await?;
            }
        }

        Ok(())
    }

    fn build_router(&self) -> Router {
        let embed_cache: Arc<RwLock<HashMap<String, Arc<EmbedPipeline>>>> =
            Arc::new(RwLock::new(HashMap::new()));

        let query_catalogs: super::queries::Catalogs = Default::default();
        if let Some(pm) = &self.persistence {
            super::queries::restore_persisted_catalogs(&query_catalogs, pm);
        }

        let state = AppState {
            store: Arc::clone(&self.store),
            engine: Arc::new(QueryEngine::new().with_plan_hash(true)),
            data_path: self.data_path.clone(),
            tenant_manager: self.tenants.clone(),
            embed_pipeline: self.embed_pipeline.clone(),
            embed_cache: Arc::clone(&embed_cache),
            persistence: self.persistence.clone(),
            snapshot_key: self.snapshot_key.clone(),
            transactions: Default::default(),
            query_catalogs,
        };

        let optimize_state = Arc::new(super::optimize::OptimizeState::default());

        let main_router = Router::new()
            .route("/", get(static_handler))
            .route("/api/query", post(query_handler))
            .route("/api/query/export", post(export_handler))
            .route("/api/tx/begin", post(super::transactions::begin_handler))
            .route("/api/tx/:id/commit", post(super::transactions::commit_handler))
            .route("/api/tx/:id/rollback", post(super::transactions::rollback_handler))
            .route("/api/requests/:key", get(super::handler::request_status_handler))
            .route(
                "/api/import/parquet",
                post(import_parquet_handler).layer(DefaultBodyLimit::max(self.import_body_limit)),
            )
            .route("/api/enrich/policy", post(set_enrich_policy_handler))
            .route("/api/enrich", post(tenant_enrich_handler))
            .route("/api/verify", post(verify_handler))
            .route("/api/retract", post(retract_handler))
            .route("/api/evidence/query", post(super::evidence::evidence_query_handler))
            .route("/api/evidence/compliance", get(super::evidence::evidence_compliance_handler))
            .route("/api/evidence/sync", post(super::evidence::evidence_sync_handler))
            .route("/api/agent/changes/:id", get(super::handler::get_agent_change_handler))
            .route("/api/agent/changes/:id/revert", post(super::handler::revert_agent_change_handler))
            .route("/api/agent/schema/proposals", post(super::handler::propose_agent_schema_handler))
            .route("/api/agent/schema/proposals/:id/apply", post(super::handler::apply_agent_schema_proposal_handler))
            .route("/api/nlq", post(tenant_nlq_handler))
            .route("/api/status", get(status_handler))
            .route("/api/sparql", post(super::sparql::sparql_handler))
            .route("/api/sql", post(super::sql::sql_handler))
            .route("/api/changes", get(changes_handler))
            .route("/api/cdc/events", get(super::cdc::events_handler))
            .route("/api/memory", get(memory_handler))
            // The external agent memory gateway (#2133).
            .route("/api/memory/context", post(super::memory_gateway::context_handler))
            .route("/api/memory/estimate", get(memory_estimate_handler))
            .route("/api/tiers", get(get_tiers_handler).post(post_tiers_handler))
            .route("/api/cluster", get(super::cluster::cluster_handler))
            .route("/metrics", get(metrics_handler))
            .route("/api/slowlog", get(slowlog_handler).delete(slowlog_reset_handler))
            .route("/api/schema", get(schema_handler))
            .route(
                "/api/subscribe",
                get(super::subscribe::subscribe_get_handler)
                    .post(super::subscribe::subscribe_post_handler),
            )
            .route(
                "/api/subgraphs",
                get(super::subgraphs::list_subgraphs_handler)
                    .post(super::subgraphs::create_subgraph_handler),
            )
            .route(
                "/api/subgraphs/:name",
                get(super::subgraphs::get_subgraph_handler)
                    .delete(super::subgraphs::delete_subgraph_handler),
            )
            .route("/api/algorithms/catalog", get(algorithm_catalog_handler))
            .route("/api/planner/diagram", post(super::plan_diagram::plan_diagram_handler))
            // MCP over Streamable HTTP (#2215): read-only tools, so the
            // default Read role.
            .route("/mcp", {
                // DNS rebinding: a page from another origin must not reach the
                // tools through the user's own browser (Streamable HTTP's MUST).
                let origins = Arc::new(self.allowed_origins.clone());
                post(super::mcp::mcp_handler)
                    .delete(super::mcp::mcp_delete_handler)
                    .route_layer(axum::middleware::from_fn(move |req, next| {
                        let origins = Arc::clone(&origins);
                        async move { super::mcp::require_allowed_origin(origins, req, next).await }
                    }))
            })
            .route("/api/algorithms/running", get(running_algorithms_handler))
            .route("/api/algorithms/running/:id/cancel", post(cancel_running_algorithm_handler))
            .route("/api/sample", post(sample_handler))
            .route(
                "/api/signals/ingest",
                post(super::signals::ingest_signals_handler)
                    .layer(DefaultBodyLimit::max(self.import_body_limit)),
            )
            .route("/api/signals/delta", get(super::signals::delta_signals_handler))
            .route(
                "/api/import/csv",
                post(import_csv_handler).layer(DefaultBodyLimit::max(self.import_body_limit)),
            )
            .route(
                "/api/import/json",
                post(import_json_handler).layer(DefaultBodyLimit::max(self.import_body_limit)),
            )
            .route("/api/vector/indexes", get(list_indexes_handler))
            .route("/api/vector/indexes", post(create_index_handler))
            .route("/api/vector-search", post(search_handler))
            .route("/api/hierarchies", get(list_hierarchies_handler))
            .route("/api/hierarchies/:name/cues", post(hierarchy_cues_handler))
            .route("/api/structure", get(get_structure_handler).put(put_structure_handler))
            .route("/api/structure/cues", post(structure_cues_handler))
            .route(
                "/api/icons",
                get(super::icons::get_icons_handler)
                    .put(super::icons::put_icons_handler)
                    .layer(DefaultBodyLimit::max(super::icons::PUT_BODY_LIMIT)),
            )
            .route("/api/snapshot/export", post(export_snapshot_handler))
            .route(
                "/api/queries/import",
                post(super::queries::import_handler)
                    .layer(DefaultBodyLimit::max(super::queries::MAX_CATALOG_BYTES)),
            )
            .route("/api/queries", get(super::queries::list_handler))
            .route("/api/queries/:id", get(super::queries::get_handler))
            .route("/api/queries/:id/run", post(super::queries::run_handler))
            .route("/api/snapshot/import", post(restore_snapshot_handler)
                .layer(DefaultBodyLimit::max(SNAPSHOT_IMPORT_BODY_LIMIT)))
            // Mem0-compatible memory on Smriti (#2134).
            .merge(super::mem0::routes())
            .with_state(state);

        let mut app = main_router
            .merge(super::optimize::router().with_state(optimize_state));
        // Grant management (#2216). Always mounted, so the route answers as
        // `openapi/openapi.yaml` documents it on every server. Without
        // credentials there is nobody to be Admin, and the handlers answer a
        // JSON 403 that says so.
        app = app.merge(super::grants::router());

        if let Some(tm) = self.tenants.as_ref() {
            app = app.merge(super::tenants::router(Arc::clone(tm), Arc::clone(&embed_cache)));
        }

        // Every error answer is the JSON `{"error": ...}` the OpenAPI document
        // declares (API-01, #1723). Innermost of the cross-cutting layers, so
        // it sees every route's answer, the merged routers' included.
        app = app.layer(axum::middleware::map_response(json_error_body));

        // Read-only serving (#1679). Added after the error-body layer and
        // before authentication, so it is inside authentication: a caller with
        // no credential is told so (401) before being told the server is
        // read-only.
        if let Some(what) = self.read_only.clone() {
            let engine = Arc::new(QueryEngine::new());
            app = app.layer(axum::middleware::from_fn(move |req, next| {
                let what = Arc::clone(&what);
                let engine = Arc::clone(&engine);
                async move { refuse_writes(what, engine, req, next).await }
            }));
        }

        // Authentication goes on *before* CORS, which makes it the inner layer:
        // layers apply outermost-last, so the last `.layer()` call runs first.
        // A preflight has to reach the CORS layer to be answered, and it carries
        // no credential; putting authentication outside CORS would reject it
        // before CORS could reply, and every cross-origin call would fail at the
        // preflight. `require_credential` lets `OPTIONS` through for the same
        // reason, so the ordering and the exemption agree rather than one
        // covering for the other.
        // Inside authentication, so a request refused for its credential never
        // takes a slot.
        if let Some(tm) = self.tenants.as_ref() {
            let tm = Arc::clone(tm);
            app = app.layer(axum::middleware::from_fn(move |req, next| {
                let tm = Arc::clone(&tm);
                async move { hold_connection_slot(tm, req, next).await }
            }));
        }

        if !self.credentials.is_empty() {
            let creds = Arc::new(self.credentials.clone());
            app = app.layer(axum::middleware::from_fn(move |req, next| {
                let creds = Arc::clone(&creds);
                async move { require_credential(creds, req, next).await }
            }));
        }

        let cors = cors_layer(&self.allowed_origins);
        let origins = Arc::new(self.allowed_origins.clone());
        app = app.layer(axum::Extension(AllowedOrigins(Arc::clone(&origins))));
        app = app.layer(cors).layer(axum::middleware::from_fn(
            move |req, next| {
                let origins = Arc::clone(&origins);
                async move { allow_private_network(origins, req, next).await }
            },
        ));

        // Added last, which makes it the **outermost** layer: layers apply
        // outermost-last, so the most recent `.layer()` call is the one a
        // request meets first.
        //
        // Outermost on purpose, and the test is what settled it. The first
        // version added this before the credential layer on the reasoning that
        // "first" meant "outside", which is backwards -- the credential layer
        // ended up outside and short-circuited every 401 before the audit could
        // see it, so refused writes were the one thing the log missed. A 401 on
        // `/api/query` is exactly the entry an audit log exists for.
        //
        // The subject is still available: `require_credential` puts it in the
        // request's extensions on the way *in*, and this layer reads it there.
        if let Some(log) = self.audit.clone() {
            app = app.layer(axum::middleware::from_fn(move |req, next| {
                let log = Arc::clone(&log);
                async move { audit(log, req, next).await }
            }));
        }

        // Outside everything, the audit layer included, so a request refused
        // for its credential still has an id and its log lines still carry it.
        app.layer(axum::middleware::from_fn(request_context))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::QueryEngine;
    use axum::body::Body;
    use http_body_util::BodyExt;
    use tower::util::ServiceExt;

    #[test]
    fn test_http_server_new() {
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let server = HttpServer::new(Arc::clone(&store), 9090);

        assert_eq!(server.port, 9090);
        // The store Arc should have 2 strong refs (original + server)
        assert_eq!(Arc::strong_count(&store), 2);
    }

    #[test]
    fn test_http_server_new_different_ports() {
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let s1 = HttpServer::new(Arc::clone(&store), 8080);
        let s2 = HttpServer::new(Arc::clone(&store), 8081);

        assert_eq!(s1.port, 8080);
        assert_eq!(s2.port, 8081);
        // 3 strong refs: original + s1 + s2
        assert_eq!(Arc::strong_count(&store), 3);
    }

    #[test]
    fn test_app_state_clone() {
        let state = AppState {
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
        };

        let cloned = state.clone();

        // Both should point to the same underlying store and engine
        assert!(Arc::ptr_eq(&state.store, &cloned.store));
        assert!(Arc::ptr_eq(&state.engine, &cloned.engine));
    }

    #[test]
    fn test_app_state_store_is_shared() {
        let state = AppState {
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
        };

        let cloned = state.clone();

        // After clone, Arc strong_count should be 2
        assert_eq!(Arc::strong_count(&state.store), 2);
        assert_eq!(Arc::strong_count(&state.engine), 2);

        drop(cloned);

        // After dropping clone, strong_count back to 1
        assert_eq!(Arc::strong_count(&state.store), 1);
        assert_eq!(Arc::strong_count(&state.engine), 1);
    }

    #[test]
    fn test_app_state_multiple_clones() {
        let state = AppState {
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
        };

        let c1 = state.clone();
        let c2 = state.clone();
        let c3 = c1.clone();

        assert_eq!(Arc::strong_count(&state.store), 4);
        assert_eq!(Arc::strong_count(&state.engine), 4);

        assert!(Arc::ptr_eq(&state.store, &c2.store));
        assert!(Arc::ptr_eq(&c1.store, &c3.store));
    }

    #[tokio::test]
    async fn test_app_state_store_read_write() {
        let state = AppState {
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
        };

        // Write through the state
        {
            let mut store = crate::store_lock::write(&state.store).await;
            let n = store.create_node("Test");
            store.get_node_mut(n).unwrap().set_property("key", "value");
        }

        // Read through a clone
        let cloned = state.clone();
        {
            let store = crate::store_lock::read(&cloned.store).await;
            assert_eq!(store.node_count(), 1);
        }
    }

    #[test]
    fn test_static_handler_returns_html() {
        // Assets::get("index.html") should return Some for the embedded file
        let asset = Assets::get("index.html");
        assert!(asset.is_some(), "index.html should be embedded via RustEmbed");
        let content = asset.unwrap();
        let html = std::str::from_utf8(content.data.as_ref()).unwrap();
        assert!(html.contains("<html") || html.contains("<!DOCTYPE") || html.contains("<body"),
            "Embedded file should contain HTML content");
    }

    #[tokio::test]
    async fn test_router_construction() {
        // Verify that the Router can be built without panicking
        let state = AppState {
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
        };

        // Deliberately no CORS layer here. This assembles a miniature router to
        // check the handlers type-check together; the shipped stack is what
        // `HttpServer::router()` returns and what `tests/http_origin_allowlist.rs`
        // drives. A permissive layer in a test router proves nothing about the
        // server and leaves the string in the source, where CH-SEC reads it and
        // reports a permissive CORS policy the server does not have (#1328).
        let _app: Router = Router::new()
            .route("/", get(static_handler))
            .route("/api/query", post(query_handler))
            .route("/api/status", get(status_handler))
            .with_state(state);
    }

    #[tokio::test]
    async fn test_static_handler_response() {
        let state = AppState {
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
        };

        let app = Router::new()
            .route("/", get(static_handler))
            .with_state(state);

        let req: axum::http::Request<Body> = axum::http::Request::builder()
            .method("GET")
            .uri("/")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(req).await.unwrap();

        assert_eq!(response.status(), axum::http::StatusCode::OK);

        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let html = std::str::from_utf8(&bytes).unwrap();
        assert!(html.contains("<html") || html.contains("<!DOCTYPE") || html.contains("<body"),
            "Static handler should return HTML content");
    }
}

#[cfg(test)]
#[path = "server_cov_tests.rs"]
mod cov_tests;

/// Who may call what (#1693, #2079): the running-algorithms routes list every
/// tenant's calls and can stop any of them, so they are an operator's, as the
/// other admin routes are.
#[cfg(test)]
mod role_tests {
    use super::required_role;
    use crate::auth::Role;
    use axum::http::Method;

    #[test]
    fn each_admin_route_needs_admin_and_a_read_route_does_not() {
        for (method, path) in [
            (Method::GET, "/api/tenants"),
            (Method::POST, "/api/snapshot/import"),
            (Method::PUT, "/api/enrich/policy"),
            (Method::POST, "/api/retract"),
            (Method::GET, "/api/slowlog"),
            (Method::GET, "/api/tiers"),
            (Method::POST, "/api/tiers"),
            (Method::GET, "/api/cluster"),
            (Method::GET, "/api/algorithms/running"),
            (Method::POST, "/api/algorithms/running/7/cancel"),
            (Method::POST, "/api/auth/grants"),
            (Method::POST, "/api/auth/grants/0123/revoke"),
        ] {
            assert_eq!(required_role(&method, path), Role::Admin, "{method} {path}");
        }
        assert_eq!(
            required_role(&Method::GET, "/api/algorithms/catalog"),
            Role::Read
        );
        assert_eq!(required_role(&Method::GET, "/api/status"), Role::Read);
    }

    /// A grant is checked statement by statement, so it may use only the route
    /// that runs one and checks it (#2216).
    #[test]
    fn a_grant_may_use_only_the_query_route() {
        use super::grant_route_allowed;
        assert!(grant_route_allowed(&Method::POST, "/api/query").is_ok());
        for (method, path) in [
            (Method::POST, "/api/query/export"),
            (Method::POST, "/api/tx/begin"),
            (Method::POST, "/api/import/csv"),
            (Method::POST, "/api/nlq"),
            (Method::GET, "/api/status"),
            (Method::POST, "/api/auth/grants"),
            (Method::POST, "/api/vector-search"),
        ] {
            assert!(grant_route_allowed(&method, path).is_err(), "{method} {path}");
        }
    }
}

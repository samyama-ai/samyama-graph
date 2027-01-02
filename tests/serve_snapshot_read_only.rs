//! `samyama --serve-snapshot <file>`: a snapshot served read-only from memory
//! (HW-04, #1679).
//!
//! The Micro tier -- one core, 512 MB -- serves a published `.sgsnap` and
//! nothing else. Two halves:
//!
//! - **Through the router**, every non-GET operation in `openapi/openapi.yaml`
//!   is sent to a read-only server: each is refused, or is on the short list
//!   below of POSTs that only read. A new operation that changes state and is
//!   not refused fails here by name.
//! - **Through the binary**, a snapshot is loaded at start-up and served over
//!   HTTP and RESP: reads answer from it, every kind of write is refused on
//!   both protocols, and the graph is unchanged afterwards.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::GraphStore;
use samyama::http::server::HttpServer;
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tower::ServiceExt;

const WRITE_IN_READ: &str = "Samyama.ClientError.Statement.WriteInReadTransaction";

/// Non-GET operations that only read or compute, and so stay open on a
/// read-only server. Everything else that is not a GET must be refused.
const READ_POSTS: &[&str] = &[
    "POST /api/query",
    "POST /api/query/export",
    "POST /api/nlq",
    // Compiles a context from agent memory; writes nothing (#2133).
    "POST /api/memory/context",
    // Plans a query at several estimates; runs nothing.
    "POST /api/planner/diagram",
    "POST /api/sparql",
    // SELECT only; runs under the store's read lock.
    "POST /api/sql",
    "POST /api/sample",
    "POST /api/vector-search",
    // Streams changes made elsewhere.
    "POST /api/subscribe",
    "POST /api/hierarchies/{name}/cues",
    "POST /api/structure/cues",
    // Looks up evidence; `/api/evidence/sync` is the one that writes.
    "POST /api/evidence/query",
    "POST /api/snapshot/export",
    "POST /optimize/solve",
    "POST /optimize/solve/{id}/cancel",
    // These work on the program in the request; they are given no graph.
    "POST /optimize/lp",
    "POST /optimize/lp/export",
    "POST /optimize/lp/verify",
    // Runs a catalogue entry; an entry whose query writes is refused at import
    // (src/http/queries.rs).
    "POST /api/queries/{id}/run",
    // MCP's tools are read-only (#2215); listed ahead of that route landing.
    "POST /mcp",
    // Ends the caller's own MCP session. `mcp_delete_handler` takes
    // `lock_sessions()` and removes one entry from the in-process session map;
    // it never reaches the graph or the snapshot. A read-only server's promise
    // is about the data it serves, not about process-local bookkeeping, and the
    // handler already refuses a session the caller did not open. Refusing it
    // instead would break a well-behaved MCP client against
    // `--serve-snapshot`, which is the traffic #2485 exists to serve.
    "DELETE /mcp",
];

fn people() -> GraphStore {
    let mut store = GraphStore::new();
    samyama::query::QueryEngine::new()
        .execute_mut(
            "CREATE (:Person {name: 'Ada'})-[:KNOWS]->(:Person {name: 'Bo'}), (:Person {name: 'Cy'})",
            &mut store,
            "default",
        )
        .unwrap();
    store
}

fn router(read_only: bool, store: Arc<RwLock<GraphStore>>) -> axum::Router {
    let server = HttpServer::new(store, 0);
    if read_only {
        server.with_read_only("people.sgsnap")
    } else {
        server
    }
    .router()
}

async fn call(app: &axum::Router, method: &str, path: &str, body: Value) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn refused(status: StatusCode, body: &Value) -> bool {
    status == StatusCode::FORBIDDEN && body["code"] == WRITE_IN_READ
}

#[tokio::test]
async fn reads_are_served_and_write_statements_are_refused() {
    let store = Arc::new(RwLock::new(people()));
    let app = router(true, Arc::clone(&store));
    let (s, b) = call(
        &app,
        "POST",
        "/api/query",
        json!({"query": "MATCH (p:Person) RETURN count(p) AS n"}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{b}");
    assert_eq!(b["records"], json!([[3]]));

    for stmt in [
        "CREATE (:Person {name: 'Dee'})",
        "MATCH (p:Person) DETACH DELETE p",
        "MATCH (p:Person {name: 'Ada'}) SET p.age = 1",
        "MERGE (:Person {name: 'Eve'})",
        "CREATE INDEX ON :Person(name)",
        "UNWIND [1] AS x CREATE (:X)",
    ] {
        let (s, b) = call(&app, "POST", "/api/query", json!({"query": stmt})).await;
        assert!(refused(s, &b), "{stmt}: {s} {b}");
        assert!(
            b["error"].as_str().unwrap().contains("people.sgsnap"),
            "names what it serves: {b}"
        );
    }
    let (s, b) = call(
        &app,
        "POST",
        "/api/query",
        json!({"query": "MATCH (n) RETURN n", "tx": "abc"}),
    )
    .await;
    assert!(refused(s, &b), "a statement in a transaction: {s} {b}");
    assert_eq!(store.read().await.node_count(), 3, "nothing was written");
}

#[tokio::test]
async fn the_refusals_come_from_the_mode_not_from_the_server() {
    // The same write on a server that is not read-only runs.
    let store = Arc::new(RwLock::new(people()));
    let (s, b) = call(
        &router(false, Arc::clone(&store)),
        "POST",
        "/api/query",
        json!({"query": "CREATE (:Person {name: 'Dee'})"}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{b}");
    assert_eq!(store.read().await.node_count(), 4);
}

#[tokio::test]
async fn every_non_get_operation_in_the_api_is_refused_or_known_to_only_read() {
    let doc: serde_yaml::Value = serde_yaml::from_str(
        &std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/openapi/openapi.yaml"))
            .unwrap(),
    )
    .unwrap();
    let app = router(true, Arc::new(RwLock::new(people())));
    let mut open = Vec::new();
    let mut checked = 0;
    for (path, ops) in doc["paths"].as_mapping().unwrap() {
        let path = path.as_str().unwrap();
        for (method, _) in ops.as_mapping().unwrap() {
            let method = method.as_str().unwrap().to_ascii_uppercase();
            if !["POST", "PUT", "PATCH", "DELETE"].contains(&method.as_str()) {
                continue;
            }
            checked += 1;
            let name = format!("{method} {path}");
            let concrete = path
                .replace("{name}", "x")
                .replace("{id}", "x")
                .replace("{tenant}", "x");
            let (s, b) = call(&app, &method, &concrete, json!({})).await;
            let is_refused = refused(s, &b);
            let may_read = READ_POSTS.contains(&name.as_str());
            if may_read && is_refused {
                panic!("{name} only reads, but the read-only server refused it: {b}");
            }
            if !may_read && !is_refused {
                open.push(format!("{name} -> {s} {b}"));
            }
        }
    }
    assert!(
        checked >= 30,
        "only {checked} operations found; is the document where it was?"
    );
    assert!(
        open.is_empty(),
        "these change state and a read-only server served them; refuse them (required_role) \
         or, if they only read, add them to READ_POSTS:\n  {}",
        open.join("\n  ")
    );
}

#[tokio::test]
async fn admin_reads_are_still_reads_and_authentication_comes_first() {
    let app = router(true, Arc::new(RwLock::new(people())));
    // GETs the credential table puts above Read are reads: not refused here.
    for path in ["/api/slowlog", "/api/algorithms/running", "/api/status"] {
        let (s, b) = call(&app, "GET", path, Value::Null).await;
        assert!(!refused(s, &b), "GET {path}: {s} {b}");
    }
    // With credentials configured, a caller without one gets 401, not the
    // read-only refusal: it is told what it can fix first.
    use sha2::{Digest, Sha256};
    let digest: String = Sha256::digest(b"tok")
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("creds.txt");
    std::fs::write(&file, format!("ops:{digest}\n")).unwrap();
    let app = HttpServer::new(Arc::new(RwLock::new(people())), 0)
        .with_read_only("people.sgsnap")
        .with_credentials(samyama::http::server::read_credentials(&file).unwrap())
        .router();
    let (s, _) = call(&app, "POST", "/api/query", json!({"query": "CREATE (:X)"})).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
}

// ---- the binary ------------------------------------------------------------

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Server {
    child: Child,
    http: u16,
    resp: u16,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn snapshot(dir: &std::path::Path) -> std::path::PathBuf {
    let path = dir.join("people.sgsnap");
    samyama::snapshot::export_tenant(&people(), std::fs::File::create(&path).unwrap()).unwrap();
    path
}

fn bin() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_samyama"));
    c.env_remove("SAMYAMA_AUTH_FILE")
        .env_remove("OTEL_EXPORTER_OTLP_ENDPOINT")
        .stdin(Stdio::null());
    c
}

fn serve(snapshot: &std::path::Path) -> Server {
    let (http, resp) = (free_port(), free_port());
    let child = bin()
        .args(["--serve-snapshot", snapshot.to_str().unwrap()])
        .args([
            "--port",
            &resp.to_string(),
            "--http-port",
            &http.to_string(),
        ])
        .current_dir(snapshot.parent().unwrap())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn samyama");
    let s = Server { child, http, resp };
    let deadline = Instant::now() + Duration::from_secs(60);
    for port in [http, resp] {
        while TcpStream::connect(("127.0.0.1", port)).is_err() {
            assert!(
                Instant::now() < deadline,
                "the server did not open port {port}"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    s
}

/// One HTTP/1.1 POST of JSON, as `(status, body)`.
fn post(port: u16, path: &str, body: &Value) -> (u16, Value) {
    let body = body.to_string();
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    write!(
        s,
        "POST {path} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut raw = String::new();
    s.read_to_string(&mut raw).unwrap();
    let status: u16 = raw.split_whitespace().nth(1).unwrap().parse().unwrap();
    let json_start = raw.find("\r\n\r\n").map(|i| i + 4).unwrap_or(raw.len());
    let text = &raw[json_start..];
    // A chunked body: take the first JSON object in it.
    let v = text.find('{').and_then(|i| {
        let mut de = serde_json::Deserializer::from_str(&text[i..]).into_iter::<Value>();
        de.next().and_then(Result::ok)
    });
    (status, v.unwrap_or(Value::Null))
}

/// One RESP command, and the first line of its reply.
fn resp(port: u16, args: &[&str]) -> String {
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let mut cmd = format!("*{}\r\n", args.len());
    for a in args {
        cmd.push_str(&format!("${}\r\n{a}\r\n", a.len()));
    }
    s.write_all(cmd.as_bytes()).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let mut line = String::new();
    BufReader::new(s).read_line(&mut line).unwrap();
    line.trim_end().to_string()
}

#[test]
fn the_binary_serves_a_snapshot_and_refuses_writes_on_both_protocols() {
    let dir = tempfile::tempdir().unwrap();
    let snap = snapshot(dir.path());
    let s = serve(&snap);

    let count = json!({"query": "MATCH (p:Person) RETURN count(p) AS n"});
    let (status, body) = post(s.http, "/api/query", &count);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["records"], json!([[3]]), "the snapshot was loaded");

    let (status, body) = post(
        s.http,
        "/api/query",
        &json!({"query": "CREATE (:Person {name: 'Dee'})"}),
    );
    assert_eq!(status, 403, "{body}");
    assert_eq!(body["code"], WRITE_IN_READ);
    let (status, _) = post(s.http, "/api/snapshot/import", &json!({}));
    assert_eq!(status, 403, "a snapshot import");

    // RESP: reads answer, writes and transactions are refused.
    let read = resp(
        s.resp,
        &[
            "GRAPH.RO_QUERY",
            "default",
            "MATCH (p:Person) RETURN count(p)",
        ],
    );
    assert!(!read.starts_with('-'), "a read over RESP: {read}");
    for cmd in [
        vec!["GRAPH.QUERY", "default", "CREATE (:Person {name: 'Dee'})"],
        vec!["GRAPH.QUERY", "default", "MATCH (p) DETACH DELETE p"],
        vec!["GRAPH.DELETE", "default"],
        vec!["GRAPH.BEGIN"],
    ] {
        let reply = resp(s.resp, &cmd);
        assert!(
            reply.starts_with("-ERR this server serves") && reply.contains("read-only"),
            "{cmd:?}: {reply}"
        );
    }
    let read = resp(
        s.resp,
        &["GRAPH.QUERY", "default", "MATCH (p:Person) RETURN p.name"],
    );
    assert!(
        !read.starts_with('-'),
        "a read through GRAPH.QUERY is still a read: {read}"
    );

    let (_, body) = post(s.http, "/api/query", &count);
    assert_eq!(
        body["records"],
        json!([[3]]),
        "after every attempt, the graph is the snapshot's"
    );
}

#[test]
fn a_missing_file_or_a_data_directory_is_refused_at_start() {
    let out = bin()
        .args(["--serve-snapshot", "/nonexistent/g.sgsnap"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("cannot load /nonexistent/g.sgsnap"));

    let dir = tempfile::tempdir().unwrap();
    let snap = snapshot(dir.path());
    let out = bin()
        .args([
            "--serve-snapshot",
            snap.to_str().unwrap(),
            "--data-path",
            dir.path().to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--data-path has nothing to do"));

    let out = bin().arg("--serve-snapshot").output().unwrap();
    assert_eq!(out.status.code(), Some(2));
}

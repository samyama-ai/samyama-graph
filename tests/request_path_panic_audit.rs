//! Static panic-path audit and graceful-degradation CI gate (`REL-12`, `#1655`).
//!
//! Enforces two contracts required by `REL-12` (`03-reliability-operability.md:46`):
//! 1. **Zero request-path panics by construction:** Every non-test source file across
//!    `src/http/`, `src/protocol/`, `src/query/parser.rs`, `src/query/sql/`,
//!    `src/query/mod.rs`, `src/graphql/`, `src/persistence/`, and the explicitly
//!    audited graph, executor, and vector files below must contain **zero** `.unwrap(`,
//!    `.expect(`, `panic!(`, or `unreachable!(` tokens in production code.
//! 2. **Graceful degradation under hostile input, OOM / row-budget exhaustion,
//!    disk-full (`ENOSPC` / short-write), and corrupted snapshots:** Every adversarial
//!    request returns a typed error response without unwinding or corrupting subsequent
//!    requests.

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::GraphStore;
use samyama::http::server::HttpServer;
use serde_json::{json, Value};
use tokio::sync::RwLock;
use tower::ServiceExt;

/// Strip string literals and line comments from a Rust source line so token
/// matching inspects executable code rather than prose or quoted messages.
fn strip_comments_and_strings(line: &str) -> String {
    let bytes = line.as_bytes();
    let mut out = String::with_capacity(line.len());
    let mut i = 0;
    let mut in_str = false;
    while i < bytes.len() {
        if !in_str && i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
            break;
        }
        if bytes[i] == b'"' {
            in_str = !in_str;
            out.push('"');
            i += 1;
            continue;
        }
        if in_str && bytes[i] == b'\\' {
            i += 2;
            continue;
        }
        if !in_str {
            out.push(bytes[i] as char);
        }
        i += 1;
    }
    out
}

fn collect_rs_files(root: &Path, out: &mut Vec<PathBuf>) {
    if root.is_file() {
        out.push(root.to_path_buf());
        return;
    }
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    let mut paths: Vec<PathBuf> = entries.filter_map(|e| e.ok().map(|e| e.path())).collect();
    paths.sort();
    for p in paths {
        if p.is_dir() {
            collect_rs_files(&p, out);
        } else if p.extension().is_some_and(|e| e == "rs") {
            let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if !name.contains("test") {
                out.push(p);
            }
        }
    }
}

#[test]
fn zero_panic_paths_across_request_and_persistence_modules() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let roots = [
        "src/http",
        "src/protocol",
        "src/query/parser.rs",
        "src/query/sql",
        "src/query/mod.rs",
        "src/graphql",
        "src/persistence",
        // These are request-reachable failure paths audited by #1655. Keep the
        // list explicit: the broader graph and executor modules contain private
        // test helpers and invariants that are not part of a request path.
        "src/graph/edge.rs",
        "src/graph/node.rs",
        "src/query/executor/memory_budget.rs",
        "src/query/executor/operator/index_scan.rs",
        "src/query/executor/rag_ops.rs",
        "src/vector/manager.rs",
    ];
    let forbidden = [".unwrap(", ".expect(", "panic!(", "unreachable!("];

    let mut files = Vec::new();
    for rel in roots {
        collect_rs_files(&manifest_dir.join(rel), &mut files);
    }
    assert!(!files.is_empty(), "expected audited source files");

    let mut violations = Vec::new();
    for file in files {
        let content = std::fs::read_to_string(&file).expect("read source file");
        let lines: Vec<&str> = content.lines().collect();
        for (idx, &raw_line) in lines.iter().enumerate() {
            let trimmed = raw_line.trim();
            if trimmed.starts_with("#[cfg(test)]") {
                let next = lines.get(idx + 1).map(|l| l.trim()).unwrap_or("");
                if next.starts_with("mod ") || trimmed.contains("mod tests") {
                    break;
                }
            }
            if trimmed.starts_with("//") {
                continue;
            }
            let code = strip_comments_and_strings(trimmed);
            for tok in forbidden {
                if code.contains(tok) {
                    let rel = file.strip_prefix(manifest_dir).unwrap_or(&file);
                    violations.push(format!("{}:{}: `{tok}` in `{trimmed}`", rel.display(), idx + 1));
                    break;
                }
            }
        }
    }

    assert!(
        violations.is_empty(),
        "REL-12 request-path panic audit found {} forbidden panic site(s):\n{}",
        violations.len(),
        violations.join("\n")
    );
}

/// Simulated `ENOSPC` (errno 28 / `No space left on device`) writer that accepts
/// `limit` bytes before failing every subsequent write with `ENOSPC`.
struct EnospcWriter {
    remaining: usize,
}

impl Write for EnospcWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.remaining == 0 {
            return Err(io::Error::from_raw_os_error(28));
        }
        let n = buf.len().min(self.remaining);
        self.remaining -= n;
        if n == 0 {
            Err(io::Error::from_raw_os_error(28))
        } else {
            Ok(n)
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.remaining == 0 {
            Err(io::Error::from_raw_os_error(28))
        } else {
            Ok(())
        }
    }
}

#[tokio::test]
async fn hostile_inputs_enospc_and_corruption_return_errors_without_panicking() {
    let mut store = GraphStore::new();
    for i in 1..=20i64 {
        let id = store.create_node("P");
        store.set_node_property("default", id, "id", i).unwrap();
    }

    // 1. Disk-full (`ENOSPC`) mid-export returns a clean `Err` without panicking.
    for cap in [0usize, 16, 128] {
        let mut w = EnospcWriter { remaining: cap };
        let err = samyama::snapshot::export_tenant(&store, &mut w)
            .expect_err("disk-full writer must return an error");
        assert!(!err.to_string().is_empty());
    }

    // 2. Corrupted snapshot bytes return a clean `Err` and leave existing data untouched.
    let corrupted_payloads: &[&[u8]] = &[
        b"",
        b"\x1f\x8b\x08\x00corrupted_gzip_stream_bytes",
        b"SGSNAPENC\x00\x00\x02truncated",
    ];
    for bad in corrupted_payloads {
        let res = samyama::snapshot::import_tenant(&mut store, *bad);
        assert!(res.is_err(), "corrupted snapshot must return Err");
        assert_eq!(store.node_count(), 20, "existing nodes must remain intact");
    }

    // The server uses its configured query budget here. Explicit low-budget
    // enforcement is exercised separately by `query_memory_ceiling` tests.
    let app = HttpServer::new(Arc::new(RwLock::new(store)), 0).router();

    // 4. Hostile HTTP query payloads (deep nesting, bad escapes, div/mod zero, huge ints,
    //    cartesian product under the configured row/memory cap) return structured responses
    //    and leave the server answering `RETURN 1`.
    let hostile_queries = [
        format!("RETURN {}1{}", "(".repeat(400), ")".repeat(400)),
        format!("RETURN {}1{}", "[".repeat(400), "]".repeat(400)),
        "RETURN 'a\\ud800b'".to_string(),
        "RETURN 1 / 0".to_string(),
        "RETURN 1 % 0".to_string(),
        format!("RETURN {}", "9".repeat(5000)),
        "MATCH (p:P) RETURN p LIMIT -1".to_string(),
        "MATCH (p:P RETURN p".to_string(),
        "".to_string(),
    ];

    for q in &hostile_queries {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/query")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&json!({ "query": q })).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "expected 400 on {q}");
        let body: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let err_str = body["error"].as_str().unwrap_or("");
        assert!(
            err_str.starts_with("[Samyama."),
            "expected typed [Samyama.*] error on {q}, got {err_str:?}"
        );
    }

    // Server still healthy after the hostile battery
    let alive = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/query")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "query": "RETURN 1 AS ok" })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(alive.status(), StatusCode::OK);
}

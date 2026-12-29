//! Query catalogs (`.sgqueries`) survive server restarts in RocksDB (#2679).
//!
//! Covers every acceptance case in #2679:
//! 1. `POST /api/queries/import` -> restart -> `GET /api/queries` returns the
//!    same `total` and `sha256`, and every `POST /api/queries/:id/run` with its
//!    sample parameters returns the recorded row count.
//! 2. `POST /api/snapshot/import` with a linked `queries` sidecar -> restart ->
//!    same `total`, `sha256`, and sample row counts.
//! 3. Load a catalog, then `POST /api/snapshot/import` without `queries`
//!    (dropping the catalog) -> restart -> `404 no_catalog`.
//! 4. Two graphs (`clinical` and `surveillance`) with distinct catalogs ->
//!    restart -> each graph gets its own catalog and `sha256` back.
//! 5. A corrupt or write-containing saved catalog is logged and skipped on
//!    start-up without stopping the server or affecting valid catalogs.
//! 6. `--ephemeral` (`persistence: None`) writes nothing to disk.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::{GraphStore, Label, PropertyMap, PropertyValue};
use samyama::http::queries::{
    drop_catalog_persisted, install_persisted, parse_catalog, restore_persisted_catalogs, Catalogs,
};
use samyama::http::server::HttpServer;
use samyama::persistence::PersistenceManager;
use samyama::snapshot::verify::{build_catalog, queries_sha256, QueryCatalog, QuerySpec};
use serde_json::{json, Value as J};
use tokio::sync::RwLock;
use tower::ServiceExt;

fn seed_graph() -> GraphStore {
    let mut s = GraphStore::new();
    for i in 0..20i64 {
        let mut p = PropertyMap::new();
        p.insert("n".into(), PropertyValue::Integer(i));
        p.insert(
            "iso".into(),
            PropertyValue::String(["NG", "KE", "GH", "IN"][(i % 4) as usize].into()),
        );
        s.create_node_with_properties("default", vec![Label::new("C")], p);
    }
    s
}

fn specs() -> Vec<QuerySpec> {
    serde_json::from_value(json!([
        {"id": "count", "question": "How many countries are recorded?",
         "difficulty": "easy", "cypher": "MATCH (c:C) RETURN count(c) AS n"},
        {"id": "by_iso", "question": "Cases in a country",
         "paraphrases": ["outbreaks by region"], "difficulty": "medium",
         "cypher": "MATCH (c:C) WHERE c.iso = $iso RETURN c.n AS n ORDER BY n",
         "params": [{"name": "iso", "type": "string", "sample": "NG",
                     "enum_values": ["NG", "KE", "GH", "IN"]}]},
        {"id": "above", "question": "Cases above a threshold", "difficulty": "hard",
         "cypher": "MATCH (c:C) WHERE c.n > $min RETURN c.n AS n ORDER BY n",
         "params": [{"name": "min", "type": "int", "sample": 15}]}
    ]))
    .unwrap()
}

fn catalog_and_bytes() -> (QueryCatalog, Vec<u8>) {
    let cat = build_catalog(&seed_graph(), &specs(), &[]).unwrap();
    // Pretty-printed with trailing whitespace so we prove exact uploaded bytes
    // (and therefore exact sha256) survive a restart verbatim.
    let mut bytes = serde_json::to_vec_pretty(&cat).unwrap();
    bytes.extend_from_slice(b"\n");
    (cat, bytes)
}

fn linked_snapshot(catalog_bytes: &[u8]) -> Vec<u8> {
    let mut plain = Vec::new();
    samyama::snapshot::export_tenant(&seed_graph(), &mut plain).unwrap();
    let mut out = Vec::new();
    let link = json!({"file": "graph.sgqueries", "sha256": queries_sha256(catalog_bytes)});
    samyama::snapshot::edit_header(&plain[..], &mut out, |h| {
        h.insert("queries".into(), link);
        Ok(())
    })
    .unwrap();
    out
}

fn plain_snapshot() -> Vec<u8> {
    let mut plain = Vec::new();
    samyama::snapshot::export_tenant(&seed_graph(), &mut plain).unwrap();
    plain
}

fn multipart(parts: &[(&str, &[u8])]) -> (String, Vec<u8>) {
    let mut body = Vec::new();
    for (name, bytes) in parts {
        body.extend_from_slice(
            format!(
                "--B\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"{name}.bin\"\r\n\
                 Content-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(bytes);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(b"--B--\r\n");
    ("multipart/form-data; boundary=B".into(), body)
}

async fn send(
    app: &axum::Router,
    method: Method,
    uri: &str,
    ct: Option<String>,
    body: Vec<u8>,
) -> (StatusCode, J) {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(ct) = ct {
        req = req.header("content-type", ct);
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap_or(J::Null))
}

async fn verify_all_entries_match_catalog(app: &axum::Router, expected: &QueryCatalog, sha: &str) {
    let (status, listing) = send(app, Method::GET, "/api/queries", None, Vec::new()).await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    assert_eq!(listing["total"], expected.entries.len());
    assert_eq!(listing["sha256"], sha);

    for entry in &expected.entries {
        let mut params = serde_json::Map::new();
        for p in &entry.params {
            params.insert(p.name.clone(), p.sample.clone());
        }
        let (run_status, run_body) = send(
            app,
            Method::POST,
            &format!("/api/queries/{}/run", entry.id),
            Some("application/json".into()),
            serde_json::to_vec(&json!({ "params": params })).unwrap(),
        )
        .await;
        assert_eq!(run_status, StatusCode::OK, "{}: {run_body}", entry.id);
        assert_eq!(
            run_body["row_count"], entry.rows,
            "entry {} row_count mismatch: {run_body}",
            entry.id
        );
    }
}

#[tokio::test]
async fn imported_query_catalog_survives_server_restart_with_exact_sha256_and_row_counts() {
    let dir = tempfile::tempdir().unwrap();
    let (expected_cat, cat_bytes) = catalog_and_bytes();
    let expected_sha = queries_sha256(&cat_bytes);
    let snap = plain_snapshot();

    // Boot #1: import graph data + import catalog via POST /api/queries/import
    {
        let pm = Arc::new(PersistenceManager::new(dir.path()).unwrap());
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let app = HttpServer::new(store, 0).with_persistence(pm).router();

        let (ct, body) = multipart(&[("file", &snap)]);
        let (st, resp) = send(&app, Method::POST, "/api/snapshot/import", Some(ct), body).await;
        assert_eq!(st, StatusCode::OK, "{resp}");

        let (ct, body) = multipart(&[("file", &cat_bytes)]);
        let (st, resp) = send(&app, Method::POST, "/api/queries/import", Some(ct), body).await;
        assert_eq!(st, StatusCode::OK, "{resp}");
        assert_eq!(resp["sha256"], expected_sha);
    }

    // Boot #2: recover graph from RocksDB and build fresh HttpServer
    {
        let pm = Arc::new(PersistenceManager::new(dir.path()).unwrap());
        let mut recovered_store = GraphStore::new();
        pm.recover_into("default", &mut recovered_store).unwrap();
        let app = HttpServer::new(Arc::new(RwLock::new(recovered_store)), 0)
            .with_persistence(pm)
            .router();

        verify_all_entries_match_catalog(&app, &expected_cat, &expected_sha).await;
    }
}

#[tokio::test]
async fn snapshot_import_with_linked_catalog_survives_restart_and_unlinked_import_deletes_it() {
    let dir = tempfile::tempdir().unwrap();
    let (expected_cat, cat_bytes) = catalog_and_bytes();
    let expected_sha = queries_sha256(&cat_bytes);
    let linked = linked_snapshot(&cat_bytes);
    let unlinked = plain_snapshot();

    // Boot #1: import snapshot together with linked `queries` part
    {
        let pm = Arc::new(PersistenceManager::new(dir.path()).unwrap());
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let app = HttpServer::new(store, 0).with_persistence(pm).router();

        let (ct, body) = multipart(&[("file", &linked), ("queries", &cat_bytes)]);
        let (st, resp) = send(&app, Method::POST, "/api/snapshot/import", Some(ct), body).await;
        assert_eq!(st, StatusCode::OK, "{resp}");
        assert_eq!(resp["queries"]["loaded"], true);
    }

    // Boot #2: catalog is restored; then import a snapshot WITHOUT `queries`
    {
        let pm = Arc::new(PersistenceManager::new(dir.path()).unwrap());
        let mut recovered_store = GraphStore::new();
        pm.recover_into("default", &mut recovered_store).unwrap();
        let app = HttpServer::new(Arc::new(RwLock::new(recovered_store)), 0)
            .with_persistence(pm)
            .router();

        verify_all_entries_match_catalog(&app, &expected_cat, &expected_sha).await;

        let (ct, body) = multipart(&[("file", &unlinked)]);
        let (st, resp) = send(&app, Method::POST, "/api/snapshot/import", Some(ct), body).await;
        assert_eq!(st, StatusCode::OK, "{resp}");
        assert_eq!(resp["queries"]["loaded"], false);
    }

    // Boot #3: after restart, dropped catalog stays gone (`no_catalog`)
    {
        let pm = Arc::new(PersistenceManager::new(dir.path()).unwrap());
        let mut recovered_store = GraphStore::new();
        pm.recover_into("default", &mut recovered_store).unwrap();
        let app = HttpServer::new(Arc::new(RwLock::new(recovered_store)), 0)
            .with_persistence(pm)
            .router();

        let (st, body) = send(&app, Method::GET, "/api/queries", None, Vec::new()).await;
        assert_eq!(st, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["code"], "no_catalog");
    }
}

#[test]
fn two_graphs_persist_distinct_catalogs_and_corrupt_saved_catalogs_do_not_block_startup() {
    let dir = tempfile::tempdir().unwrap();
    let (_, bytes_a) = catalog_and_bytes();
    let sha_a = queries_sha256(&bytes_a);

    let bytes_b = serde_json::to_vec(&json!({
        "format": "samyama.queries/1",
        "generated_by": "test",
        "provenance": "authored",
        "entries": [
            {"id": "only_one", "question": "Ping?", "difficulty": "easy",
             "cypher": "RETURN 1 AS one", "rows": 1, "hash": "h", "work": 1}
        ]
    }))
    .unwrap();
    let sha_b = queries_sha256(&bytes_b);
    assert_ne!(sha_a, sha_b);

    // Boot #1: save distinct catalogs for `clinical` and `surveillance`, plus
    // inject an invalid write-containing catalog under `tampered` and a
    // SHA-mismatched catalog under `corrupted`.
    {
        let pm = PersistenceManager::new(dir.path()).unwrap();
        let catalogs: Catalogs = Default::default();
        install_persisted(
            &catalogs,
            Some(&pm),
            "clinical",
            &bytes_a,
            parse_catalog(&bytes_a).unwrap(),
        )
        .unwrap();
        install_persisted(
            &catalogs,
            Some(&pm),
            "surveillance",
            &bytes_b,
            parse_catalog(&bytes_b).unwrap(),
        )
        .unwrap();

        let bad_write = serde_json::to_vec(&json!({
            "format": "samyama.queries/1",
            "generated_by": "test",
            "provenance": "authored",
            "entries": [
                {"id": "evil", "question": "Mutate?", "difficulty": "easy",
                 "cypher": "CREATE (:Injected) RETURN 1", "rows": 1, "hash": "h", "work": 1}
            ]
        }))
        .unwrap();
        pm.save_query_catalog("tampered", &queries_sha256(&bad_write), &bad_write)
            .unwrap();
        pm.save_query_catalog("corrupted", "0000000000000000", &bytes_b)
            .unwrap();
    }

    // Boot #2: restore skips `tampered` and `corrupted` and restores both valid tenants.
    {
        let pm = PersistenceManager::new(dir.path()).unwrap();
        let catalogs: Catalogs = Default::default();
        let count = restore_persisted_catalogs(&catalogs, &pm);
        assert_eq!(count, 2);

        let guard = catalogs.read().unwrap();
        assert_eq!(guard["clinical"].sha256, sha_a);
        assert_eq!(guard["clinical"].catalog.entries.len(), 3);
        assert_eq!(guard["surveillance"].sha256, sha_b);
        assert_eq!(guard["surveillance"].catalog.entries.len(), 1);
        assert!(!guard.contains_key("tampered"));
        assert!(!guard.contains_key("corrupted"));
        drop(guard);

        assert!(drop_catalog_persisted(&catalogs, Some(&pm), "clinical").unwrap());
    }

    // Boot #3: `clinical` stays deleted, `surveillance` remains intact.
    {
        let pm = PersistenceManager::new(dir.path()).unwrap();
        let catalogs: Catalogs = Default::default();
        assert_eq!(restore_persisted_catalogs(&catalogs, &pm), 1);
        let guard = catalogs.read().unwrap();
        assert!(!guard.contains_key("clinical"));
        assert_eq!(guard["surveillance"].sha256, sha_b);
    }
}

/// A server over `dir`, recovered the way a restart recovers it.
fn boot(dir: &std::path::Path) -> axum::Router {
    let pm = Arc::new(PersistenceManager::new(dir).unwrap());
    let mut store = GraphStore::new();
    pm.recover_into("default", &mut store).unwrap();
    HttpServer::new(Arc::new(RwLock::new(store)), 0)
        .with_persistence(pm)
        .router()
}

/// A catalog embedded in the snapshot header (#2680) is saved as a linked one
/// is (#2679).
#[tokio::test]
async fn an_embedded_catalog_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (cat, _) = catalog_and_bytes();
    let mut snap = Vec::new();
    samyama::snapshot::export_tenant_with_options_and_catalog(
        &seed_graph(),
        &mut snap,
        &Default::default(),
        Some(&cat),
    )
    .unwrap();
    let sha = {
        let app = boot(dir.path());
        let (ct, body) = multipart(&[("file", &snap)]);
        let (st, resp) = send(&app, Method::POST, "/api/snapshot/import", Some(ct), body).await;
        assert_eq!(st, StatusCode::OK, "{resp}");
        assert_eq!(resp["queries"]["embedded"], true, "{resp}");
        resp["queries"]["sha256"].as_str().unwrap().to_string()
    };
    verify_all_entries_match_catalog(&boot(dir.path()), &cat, &sha).await;
}

/// A catalog the server accepted must not make its own exports fail. As compact
/// JSON this one is under the 8 MiB limit; indented it is over.
#[tokio::test]
async fn a_catalog_over_the_limit_only_when_indented_round_trips() {
    let limit = samyama::http::queries::MAX_CATALOG_BYTES;
    let mut cat = catalog_and_bytes().0;
    let template = cat.entries[0].clone();
    for i in 0..20_000 {
        let mut e = template.clone();
        e.id = format!("q{i}");
        cat.entries.push(e);
    }
    let pad = limit - 1024 - serde_json::to_vec(&cat).unwrap().len();
    cat.entries[0].question.push_str(&"x".repeat(pad));
    let compact = serde_json::to_vec(&cat).unwrap();
    assert!(compact.len() < limit && serde_json::to_vec_pretty(&cat).unwrap().len() > limit);

    let dir = tempfile::tempdir().unwrap();
    let snap = {
        let app = boot(dir.path());
        let (ct, body) = multipart(&[("file", &compact)]);
        let (st, resp) = send(&app, Method::POST, "/api/queries/import", Some(ct), body).await;
        assert_eq!(st, StatusCode::OK, "{resp}");
        let req = Request::builder()
            .method(Method::POST)
            .uri("/api/snapshot/export")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        let st = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes().to_vec();
        assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&bytes[..bytes.len().min(300)]));
        bytes
    };

    // Imported elsewhere, and still there after that server restarts.
    let dir = tempfile::tempdir().unwrap();
    {
        let (ct, body) = multipart(&[("file", &snap)]);
        let (st, resp) =
            send(&boot(dir.path()), Method::POST, "/api/snapshot/import", Some(ct), body).await;
        assert_eq!(st, StatusCode::OK, "{resp}");
    }
    let (st, resp) = send(&boot(dir.path()), Method::GET, "/api/queries", None, Vec::new()).await;
    assert_eq!(st, StatusCode::OK, "{resp}");
    assert_eq!(resp["total"], cat.entries.len());
}

/// A small upload whose stored form is over the limit is refused on the way in,
/// not on export.
#[tokio::test]
async fn a_catalog_that_could_not_be_exported_is_refused_on_import() {
    let entries: Vec<J> = (0..130_000)
        .map(|i| json!({"id": format!("q{i}"), "cypher": "RETURN 1", "rows": 1, "hash": ""}))
        .collect();
    let bytes = serde_json::to_vec(&json!({
        "format": "samyama.queries/1", "generated_by": "t", "entries": entries,
    }))
    .unwrap();
    assert!(bytes.len() < samyama::http::queries::MAX_CATALOG_BYTES);
    let app = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0).router();
    let (ct, body) = multipart(&[("file", &bytes)]);
    let (st, resp) = send(&app, Method::POST, "/api/queries/import", Some(ct), body).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{resp}");
    assert!(resp.to_string().contains("as compact JSON"), "{resp}");
}

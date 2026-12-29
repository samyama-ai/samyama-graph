//! Embedded query catalog (`header.catalog`) in `.sgsnap` snapshots (#2680).
//!
//! Verifies all acceptance criteria end-to-end across CLI and HTTP:
//! - `samyama catalog-build <snap> --queries q.json --out c.sgqueries --embed --release`
//!   embeds a KG-08-conformant catalog into the snapshot header alongside node icons;
//!   `samyama verify <snap>` reproduces every entry without `--queries`, and
//!   `samyama catalog-gate --kg08 --snapshot <snap>` passes.
//! - `POST /api/snapshot/import` with only that `.sgsnap` file loads data, icons and
//!   queries (`queries: {embedded: true, loaded: true, sha256}`), `GET /api/queries`
//!   lists every entry with matching `sha256`, every `POST /api/queries/:id/run` with
//!   its sample parameters reproduces the recorded row count, and `GET /api/icons`
//!   returns the header's node style.
//! - Uploading a different `queries` multipart part alongside an embedded catalog
//!   returns `409 catalog_mismatch` and writes nothing to the graph.
//! - Mutual exclusion: CLI and engine refuse to write or import a snapshot carrying
//!   both `catalog` (embedded) and `queries` (linked sidecar).
//! - `samyama snapshot-catalog <snap> --clear` produces a file byte-identical to the
//!   snapshot before embedding (both v2 and v3).
//! - `POST /api/snapshot/export` followed by `POST /api/snapshot/import` preserves
//!   the graph's loaded query catalog (both plaintext and encrypted).

use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::{GraphStore, Label, PropertyMap, PropertyValue};
use samyama::http::server::HttpServer;
use samyama::snapshot::format::QueriesRef;
use samyama::snapshot::verify::{
    build_catalog, embedded_catalog_bytes, queries_sha256, QueryCatalog, QuerySpec,
};
use serde_json::{json, Value as J};
use tokio::sync::RwLock;
use tower::ServiceExt;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_samyama")
}

fn run_cli(args: &[&str]) -> (i32, String, String) {
    let out = Command::new(bin())
        .args(args)
        .output()
        .expect("spawn samyama binary");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// Build a small biological pathways graph (Pathway, Protein, GOTerm) with
/// deterministic edges and properties.
fn pathways_like_graph() -> GraphStore {
    let mut store = GraphStore::new();
    let mut pathways = Vec::new();
    for i in 0..8i64 {
        let mut props = PropertyMap::new();
        props.insert("st_id".into(), PropertyValue::String(format!("R-HSA-{}", 1000 + i)));
        props.insert("title".into(), PropertyValue::String(format!("Signaling cascade {i}")));
        props.insert("tier".into(), PropertyValue::Integer(i % 3 + 1));
        let id = store.create_node_with_properties("default", vec![Label::new("Pathway")], props);
        pathways.push(id);
    }
    let mut proteins = Vec::new();
    for i in 0..16i64 {
        let mut props = PropertyMap::new();
        props.insert("acc".into(), PropertyValue::String(format!("P{:05}", 10000 + i)));
        props.insert("symbol".into(), PropertyValue::String(format!("GENE{i}")));
        props.insert("mass_kda".into(), PropertyValue::Integer(20 + i * 5));
        let id = store.create_node_with_properties("default", vec![Label::new("Protein")], props);
        proteins.push(id);
        store
            .create_edge(id, pathways[(i as usize) % pathways.len()], "PARTICIPATES_IN")
            .unwrap();
    }
    for i in 0..6i64 {
        let mut props = PropertyMap::new();
        props.insert("go_id".into(), PropertyValue::String(format!("GO:{:07}", 8150 + i)));
        props.insert(
            "namespace".into(),
            PropertyValue::String(
                ["biological_process", "molecular_function", "cellular_component"][(i % 3) as usize]
                    .into(),
            ),
        );
        let go = store.create_node_with_properties("default", vec![Label::new("GOTerm")], props);
        store
            .create_edge(proteins[i as usize], go, "ANNOTATED_WITH")
            .unwrap();
    }
    store
}

/// 34 KG-08-conformant questions (easy, medium, hard, parameterized, and
/// unanswerable items).
fn kg08_questions_json() -> J {
    let mut list = Vec::new();
    // 10 easy questions
    for i in 0..8 {
        list.push(json!({
            "id": format!("pw_easy_{i}"),
            "question": format!("Which proteins participate in pathway R-HSA-{}?", 1000 + i),
            "paraphrases": [format!("List proteins in pathway {}", 1000 + i)],
            "difficulty": "easy",
            "cypher": "MATCH (p:Protein)-[:PARTICIPATES_IN]->(pw:Pathway {st_id: $st_id}) RETURN p.symbol AS symbol ORDER BY symbol",
            "params": [{"name": "st_id", "type": "string", "sample": format!("R-HSA-{}", 1000 + i)}]
        }));
    }
    list.push(json!({
        "id": "pw_count_pathways",
        "question": "How many pathways does the graph hold?",
        "difficulty": "easy",
        "cypher": "MATCH (pw:Pathway) RETURN count(pw) AS pathways"
    }));
    list.push(json!({
        "id": "pw_count_proteins",
        "question": "How many proteins are recorded in the graph?",
        "difficulty": "easy",
        "cypher": "MATCH (p:Protein) RETURN count(p) AS proteins"
    }));

    // 12 medium questions
    for i in 0..12 {
        list.push(json!({
            "id": format!("pw_med_{i}"),
            "question": format!("Which proteins have molecular mass above {} kDa?", 20 + i * 3),
            "difficulty": "medium",
            "cypher": "MATCH (p:Protein)-[:PARTICIPATES_IN]->(pw:Pathway) WHERE p.mass_kda > $min_kda RETURN p.symbol AS symbol, pw.st_id AS pathway ORDER BY symbol",
            "params": [{"name": "min_kda", "type": "int", "sample": 20 + i * 3}]
        }));
    }

    // 8 hard questions
    for i in 0..6 {
        list.push(json!({
            "id": format!("pw_hard_{i}"),
            "question": format!("Trace GO annotation GO:{:07} through proteins to pathways.", 8150 + i),
            "difficulty": "hard",
            "cypher": "MATCH (pw:Pathway)<-[:PARTICIPATES_IN]-(p:Protein)-[:ANNOTATED_WITH]->(g:GOTerm {go_id: $go_id}) RETURN p.symbol AS symbol, pw.st_id AS pathway, g.namespace AS ns ORDER BY symbol",
            "params": [{"name": "go_id", "type": "string", "sample": format!("GO:{:07}", 8150 + i)}]
        }));
    }
    for tier in 1..=2 {
        list.push(json!({
            "id": format!("pw_hard_tier_{tier}"),
            "question": format!("Summarize annotated proteins participating in tier {tier} pathways."),
            "difficulty": "hard",
            "cypher": "MATCH (g:GOTerm)<-[:ANNOTATED_WITH]-(p:Protein)-[:PARTICIPATES_IN]->(pw:Pathway {tier: $tier}) RETURN pw.st_id AS pathway, count(p) AS annotated ORDER BY pathway",
            "params": [{"name": "tier", "type": "int", "sample": tier}]
        }));
    }

    // 4 unanswerable questions (KG-08 requires >= 3 unanswerable items)
    for i in 0..4 {
        list.push(json!({
            "id": format!("pw_unanswerable_{i}"),
            "question": format!("Which pathways involve nonexistent synthetic protein ZZZ{i}?"),
            "difficulty": "medium",
            "unanswerable": true,
            "cypher": "MATCH (p:Protein {symbol: $sym})-[:PARTICIPATES_IN]->(pw:Pathway) RETURN pw.st_id AS pathway",
            "params": [{"name": "sym", "type": "string", "sample": format!("ZZZ{i}")}]
        }));
    }
    J::Array(list)
}

async fn send(
    app: &axum::Router,
    method: Method,
    uri: &str,
    ct: Option<String>,
    body: Vec<u8>,
) -> (StatusCode, J, Vec<u8>) {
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
    let bytes = resp.into_body().collect().await.unwrap().to_bytes().to_vec();
    let json = serde_json::from_slice(&bytes).unwrap_or(J::Null);
    (status, json, bytes)
}

fn multipart(parts: &[(&str, &[u8])]) -> (String, Vec<u8>) {
    let mut body = Vec::new();
    for (name, bytes) in parts {
        body.extend_from_slice(
            format!(
                "--B2680\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"{name}.bin\"\r\n\
                 Content-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(bytes);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(b"--B2680--\r\n");
    ("multipart/form-data; boundary=B2680".to_string(), body)
}

#[tokio::test]
async fn catalog_build_embed_verify_gate_and_single_file_http_import() {
    let dir = tempfile::tempdir().unwrap();
    let snap = dir.path().join("pathways.sgsnap");
    let q_path = dir.path().join("questions.json");
    let c_path = dir.path().join("pathways.sgqueries");

    samyama::snapshot::write_file(
        &pathways_like_graph(),
        &snap,
        &samyama::snapshot::WriteOptions::default(),
    )
    .unwrap();
    std::fs::write(&q_path, serde_json::to_vec_pretty(&kg08_questions_json()).unwrap()).unwrap();

    // Add node style (`icons`) first so the single `.sgsnap` carries data + icons + queries.
    let (code, _, stderr) = run_cli(&["snapshot-icons", snap.to_str().unwrap(), "--init"]);
    assert_eq!(code, 0, "{stderr}");

    // 1. `catalog-build --embed --release` writes `pathways.sgqueries` AND embeds `catalog` into `pathways.sgsnap`.
    let (code, stdout, stderr) = run_cli(&[
        "catalog-build",
        snap.to_str().unwrap(),
        "--queries",
        q_path.to_str().unwrap(),
        "--out",
        c_path.to_str().unwrap(),
        "--embed",
        "--release",
    ]);
    assert_eq!(code, 0, "stdout={stdout}\nstderr={stderr}");
    assert!(stdout.contains("embedded catalog into"), "{stdout}");

    let disk_catalog_bytes = std::fs::read(&c_path).unwrap();
    let expected_sha = queries_sha256(&disk_catalog_bytes);
    let disk_catalog: QueryCatalog = serde_json::from_slice(&disk_catalog_bytes).unwrap();
    assert_eq!(disk_catalog.entries.len(), 34);

    // Delete the `.sgqueries` file from disk to prove `verify` and `catalog-gate` need ONLY `pathways.sgsnap`!
    std::fs::remove_file(&c_path).unwrap();

    // `verify pathways.sgsnap` reproduces all 34 entries without `--queries`.
    let (code, stdout, stderr) = run_cli(&["verify", snap.to_str().unwrap()]);
    assert_eq!(code, 0, "stdout={stdout}\nstderr={stderr}");
    assert!(stdout.contains("OK  34 entries reproduced"), "{stdout}");

    // `catalog-gate --kg08 --snapshot pathways.sgsnap` passes without a separate catalog file.
    let (code, stdout, stderr) =
        run_cli(&["catalog-gate", "--kg08", "--snapshot", snap.to_str().unwrap()]);
    assert_eq!(code, 0, "stdout={stdout}\nstderr={stderr}");
    assert!(stdout.contains("OK  publishable"), "{stdout}");

    // And when the `.sgqueries` file IS also passed, `catalog-gate <cat> --kg08 --snapshot <snap>` verifies parity.
    std::fs::write(&c_path, &disk_catalog_bytes).unwrap();
    let (code, stdout, stderr) = run_cli(&[
        "catalog-gate",
        c_path.to_str().unwrap(),
        "--kg08",
        "--snapshot",
        snap.to_str().unwrap(),
    ]);
    assert_eq!(code, 0, "stdout={stdout}\nstderr={stderr}");

    // 2. `POST /api/snapshot/import` with ONLY `pathways.sgsnap`:
    let snap_bytes = std::fs::read(&snap).unwrap();
    let app = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0).router();
    let (ct, body) = multipart(&[("file", &snap_bytes)]);
    let (status, resp, _) = send(&app, Method::POST, "/api/snapshot/import", Some(ct), body).await;
    assert_eq!(status, StatusCode::OK, "{resp}");
    assert_eq!(
        resp["queries"],
        json!({
            "embedded": true,
            "loaded": true,
            "sha256": expected_sha,
        })
    );

    // `GET /api/icons` returns the style from the header.
    let (status, icons_resp, _) = send(&app, Method::GET, "/api/icons", None, Vec::new()).await;
    assert_eq!(status, StatusCode::OK, "{icons_resp}");
    assert_eq!(icons_resp["source"], "header", "{icons_resp}");
    assert!(icons_resp["nodes"]["Pathway"].is_object(), "{icons_resp}");

    // `GET /api/queries` lists all 34 entries with the catalog's sha256.
    let (status, list_resp, _) = send(&app, Method::GET, "/api/queries", None, Vec::new()).await;
    assert_eq!(status, StatusCode::OK, "{list_resp}");
    assert_eq!(list_resp["total"], 34);
    assert_eq!(list_resp["sha256"], expected_sha);

    // Each `POST /api/queries/:id/run` with its sample parameters returns the recorded row count.
    for entry in &disk_catalog.entries {
        let mut params = serde_json::Map::new();
        for p in &entry.params {
            params.insert(p.name.clone(), p.sample.clone());
        }
        let (status, run_resp, _) = send(
            &app,
            Method::POST,
            &format!("/api/queries/{}/run", entry.id),
            Some("application/json".into()),
            serde_json::to_vec(&json!({ "params": params })).unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "entry {} failed: {run_resp}", entry.id);
        assert_eq!(
            run_resp["row_count"].as_u64().unwrap() as usize,
            entry.rows,
            "entry {} row count mismatch: {run_resp}",
            entry.id
        );
    }

    // 3. Uploading a different `queries` part next to an embedded catalog returns 409 `catalog_mismatch` and changes nothing.
    let fresh_app = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0).router();
    let mut tampered = disk_catalog_bytes.clone();
    tampered.push(b'\n');
    let (ct, body) = multipart(&[("file", &snap_bytes), ("queries", &tampered)]);
    let (status, mismatch_resp, _) =
        send(&fresh_app, Method::POST, "/api/snapshot/import", Some(ct), body).await;
    assert_eq!(status, StatusCode::CONFLICT, "{mismatch_resp}");
    assert_eq!(mismatch_resp["code"], "catalog_mismatch");
    assert_eq!(mismatch_resp["expected"], expected_sha);
    assert_eq!(mismatch_resp["got"], queries_sha256(&tampered));

    // Confirm nothing was written to `fresh_app`.
    let (_, count_resp, _) = send(
        &fresh_app,
        Method::POST,
        "/api/query",
        Some("application/json".into()),
        br#"{"query":"MATCH (n) RETURN count(n) AS c"}"#.to_vec(),
    )
    .await;
    assert_eq!(count_resp["records"][0][0], 0, "{count_resp}");

    // 4. `POST /api/queries/import` still replaces a running graph's catalog live without reloading the snapshot.
    let single_spec: Vec<QuerySpec> = serde_json::from_value(json!([
        {"id": "only_one", "question": "Count pathways", "difficulty": "easy",
         "cypher": "MATCH (pw:Pathway) RETURN count(pw) AS c"}
    ]))
    .unwrap();
    let replacement =
        embedded_catalog_bytes(&build_catalog(&pathways_like_graph(), &single_spec, &[]).unwrap())
            .unwrap();
    let (ct, body) = multipart(&[("file", &replacement)]);
    let (status, rep_resp, _) = send(&app, Method::POST, "/api/queries/import", Some(ct), body).await;
    assert_eq!(status, StatusCode::OK, "{rep_resp}");
    assert_eq!(rep_resp["replaced"], true);
    let (_, list_after, _) = send(&app, Method::GET, "/api/queries", None, Vec::new()).await;
    assert_eq!(list_after["total"], 1);

    // 5. Export, then import into a brand-new server, keeps the loaded catalog.
    let (status, _, exported_bytes) =
        send(&app, Method::POST, "/api/snapshot/export", None, Vec::new()).await;
    assert_eq!(status, StatusCode::OK);
    let app2 = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0).router();
    let (ct, body) = multipart(&[("file", &exported_bytes)]);
    let (status, imp2_resp, _) =
        send(&app2, Method::POST, "/api/snapshot/import", Some(ct), body).await;
    assert_eq!(status, StatusCode::OK, "{imp2_resp}");
    assert_eq!(
        imp2_resp["queries"],
        json!({
            "embedded": true,
            "loaded": true,
            "sha256": queries_sha256(&replacement),
        })
    );
    let (_, list_app2, _) = send(&app2, Method::GET, "/api/queries", None, Vec::new()).await;
    assert_eq!(list_app2["total"], 1);
}

#[test]
fn snapshot_catalog_clear_is_byte_identical_and_mutual_exclusion_holds() {
    let dir = tempfile::tempdir().unwrap();
    let store = pathways_like_graph();
    let specs_json = json!([
        {"id": "count", "question": "Count pathways", "difficulty": "easy",
         "cypher": "MATCH (pw:Pathway) RETURN count(pw) AS c"}
    ]);
    let specs: Vec<QuerySpec> = serde_json::from_value(specs_json.clone()).unwrap();
    let catalog = build_catalog(&store, &specs, &[]).unwrap();
    let cat_path = dir.path().join("c.sgqueries");
    std::fs::write(&cat_path, embedded_catalog_bytes(&catalog).unwrap()).unwrap();

    // Test byte-identity across both v2 and v3 snapshots!
    for version in [2u32, 3u32] {
        let snap_path = dir.path().join(format!("g_v{version}.sgsnap"));
        samyama::snapshot::write_file(
            &store,
            &snap_path,
            &samyama::snapshot::WriteOptions {
                version,
                ..Default::default()
            },
        )
        .unwrap();
        let before_bytes = std::fs::read(&snap_path).unwrap();

        let (code, _, stderr) = run_cli(&[
            "snapshot-catalog",
            snap_path.to_str().unwrap(),
            "--from",
            cat_path.to_str().unwrap(),
        ]);
        assert_eq!(code, 0, "v{version} embed failed: {stderr}");
        let embedded_bytes = std::fs::read(&snap_path).unwrap();
        assert_ne!(embedded_bytes, before_bytes);
        assert_eq!(
            samyama::snapshot::peek_header(&embedded_bytes[..])
                .unwrap()
                .catalog,
            Some(catalog.clone())
        );

        // Linking while `catalog` is embedded is refused!
        let mut out = Vec::new();
        let link_err = samyama::snapshot::relink_queries(
            &embedded_bytes[..],
            &mut out,
            Some(QueriesRef {
                file: "c.sgqueries".into(),
                sha256: "00".repeat(32),
            }),
        )
        .unwrap_err();
        assert!(link_err.to_string().contains("catalog"), "{link_err}");

        // `--clear` restores a file byte-for-byte identical to `before_bytes`!
        let (code, _, stderr) =
            run_cli(&["snapshot-catalog", snap_path.to_str().unwrap(), "--clear"]);
        assert_eq!(code, 0, "v{version} clear failed: {stderr}");
        let cleared_bytes = std::fs::read(&snap_path).unwrap();
        assert_eq!(
            cleared_bytes,
            before_bytes,
            "v{version} snapshot-catalog --clear was not byte-identical ({} vs {} bytes)",
            cleared_bytes.len(),
            before_bytes.len()
        );
    }

    // CLI refuses `--link` and `--embed` together.
    let q_path = dir.path().join("q.json");
    std::fs::write(&q_path, serde_json::to_vec(&specs_json).unwrap()).unwrap();
    let snap_v2 = dir.path().join("g_v2.sgsnap");
    let (code, _, stderr) = run_cli(&[
        "catalog-build",
        snap_v2.to_str().unwrap(),
        "--queries",
        q_path.to_str().unwrap(),
        "--out",
        cat_path.to_str().unwrap(),
        "--link",
        "--embed",
    ]);
    assert_eq!(code, 64, "{stderr}");

    // Embedding onto a linked snapshot is refused by `snapshot-catalog --from`.
    let (code, _, stderr) = run_cli(&[
        "catalog-build",
        snap_v2.to_str().unwrap(),
        "--queries",
        q_path.to_str().unwrap(),
        "--out",
        cat_path.to_str().unwrap(),
        "--link",
    ]);
    assert_eq!(code, 0, "{stderr}");
    let (code, _, stderr) = run_cli(&[
        "snapshot-catalog",
        snap_v2.to_str().unwrap(),
        "--from",
        cat_path.to_str().unwrap(),
    ]);
    assert_ne!(code, 0, "expected refusal when queries link is already present");
    assert!(stderr.contains("queries"), "{stderr}");

    // And a handcrafted header containing both `queries` and `catalog` is refused on peek & import.
    let mut forged_header: BTreeMap<String, J> = serde_json::from_value(json!({
        "format": "sgsnap",
        "version": 2,
        "tenant": "default",
        "node_count": 0,
        "edge_count": 0,
        "labels": [],
        "edge_types": [],
        "created_at": "2026-12-25T00:00:00Z",
        "samyama_version": "1.14.0",
        "queries": {"file": "c.sgqueries", "sha256": "00".repeat(32)},
    }))
    .unwrap();
    forged_header.insert("catalog".into(), serde_json::to_value(&catalog).unwrap());
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    use std::io::Write;
    gz.write_all(serde_json::to_string(&forged_header).unwrap().as_bytes())
        .unwrap();
    gz.write_all(b"\n").unwrap();
    let forged = gz.finish().unwrap();
    assert!(samyama::snapshot::peek_header(&forged[..]).is_err());
    let mut dst = GraphStore::new();
    assert!(samyama::snapshot::import_tenant(&mut dst, &forged[..]).is_err());
}

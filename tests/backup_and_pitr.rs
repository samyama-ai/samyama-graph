//! End-to-end restore-and-compare verification for Full Backup, Incremental
//! Backup, and Point-in-Time Restore (`REL-05`, `#1653`, `CH-BACKUP`).

use std::io::Read;
use std::process::Command;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use flate2::read::GzDecoder;
use http_body_util::BodyExt;
use samyama::graph::GraphStore;
use samyama::http::server::HttpServer;
use samyama::persistence::PersistenceManager;
use samyama::snapshot::format::SnapshotHeader;
use serde_json::{json, Value};
use tokio::sync::RwLock;
use tower::ServiceExt;

fn parse_sgsnap_header(blob: &[u8]) -> SnapshotHeader {
    let mut dec = GzDecoder::new(blob);
    let mut text = String::new();
    dec.read_to_string(&mut text).unwrap();
    let first = text.lines().next().unwrap();
    serde_json::from_str(first).unwrap()
}

fn multipart_body(blob: &[u8]) -> (String, Vec<u8>) {
    let boundary = "samyamabackupboundary";
    let mut out = Vec::new();
    out.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"snap.sgsnap\"\r\nContent-Type: application/octet-stream\r\n\r\n"
        )
        .as_bytes(),
    );
    out.extend_from_slice(blob);
    out.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    (format!("multipart/form-data; boundary={boundary}"), out)
}

async fn run_cypher(app: &axum::Router, query: &str) -> (StatusCode, Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/query")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "query": query })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn post_bytes(
    app: &axum::Router,
    uri: &str,
    content_type: Option<&str>,
    body: Vec<u8>,
) -> (StatusCode, Vec<u8>) {
    let mut req = Request::builder().method(Method::POST).uri(uri);
    if let Some(ct) = content_type {
        req = req.header("content-type", ct);
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes().to_vec();
    (status, bytes)
}

async fn compare_fingerprint(app: &axum::Router) -> Vec<Value> {
    let checks = [
        "MATCH (n:P) RETURN count(n)",
        "MATCH (:P)-[r:R]->(:P) RETURN count(r)",
        "MATCH (n:P) RETURN n.id, n.name, n.score ORDER BY n.id",
        "MATCH (:P)-[r:R]->(:P) RETURN r.w ORDER BY r.w",
        "MATCH (n) RETURN DISTINCT labels(n) ORDER BY labels(n)",
    ];
    let mut out = Vec::new();
    for q in checks {
        let (st, body) = run_cypher(app, q).await;
        assert_eq!(st, StatusCode::OK, "query failed: {q}: {body}");
        out.push(body["records"].clone());
    }
    out
}

#[tokio::test]
async fn incremental_backup_and_pitr_restore_and_compare_across_http_and_cypher() {
    let dir_a = tempfile::tempdir().unwrap();
    let pm_a = Arc::new(PersistenceManager::new(dir_a.path()).unwrap());
    pm_a.tenants()
        .create_tenant("default".into(), "Default".into(), None)
        .ok();
    let store_a = Arc::new(RwLock::new(GraphStore::new()));
    let app_a = HttpServer::new(Arc::clone(&store_a), 0)
        .with_data_path(Some(dir_a.path().display().to_string()))
        .with_persistence(Arc::clone(&pm_a))
        .router();

    // 1. T0: Write initial 2-node, 1-edge graph on Server A and take a FULL backup.
    let (st, _) = run_cypher(
        &app_a,
        "CREATE (:P {id:1, name:'alpha', score:1.5})-[:R {w:2}]->(:P {id:2, name:'beta', score:2.5})",
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let fp_t0 = compare_fingerprint(&app_a).await;

    let (st_full, full_blob) = post_bytes(&app_a, "/api/snapshot/export", None, Vec::new()).await;
    assert_eq!(st_full, StatusCode::OK);
    let full_hdr = parse_sgsnap_header(&full_blob);
    assert_eq!(full_hdr.node_count, 2);
    assert!(!full_hdr.incremental);

    // Record timestamp T0 right after the initial fixture commit!
    std::thread::sleep(std::time::Duration::from_millis(15));
    let t0_rfc3339 = chrono::Utc::now().to_rfc3339();
    std::thread::sleep(std::time::Duration::from_millis(15));

    // 2. T1: Mutate Server A — create node 3 (`gamma`), update node 1 (`score: 9.5`),
    //    and create a second edge `1 -> 3`!
    assert_eq!(
        run_cypher(&app_a, "CREATE (:P {id:3, name:'gamma', score:3.5})")
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        run_cypher(&app_a, "MATCH (a:P {id:1}) SET a.score = 9.5")
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        run_cypher(
            &app_a,
            "MATCH (a:P {id:1}), (c:P {id:3}) CREATE (a)-[:R {w:7}]->(c)"
        )
        .await
        .0,
        StatusCode::OK
    );
    let fp_t1 = compare_fingerprint(&app_a).await;
    assert_ne!(fp_t0, fp_t1);

    // 3. Probe all incremental HTTP routes & Cypher procedures (`CH-BACKUP`):
    //    Only nodes 1 and 3 changed since the full backup (node 2 was untouched -> node_count == 2 < 3!).
    for route in [
        "/api/snapshot/export?incremental=true",
        "/api/snapshot/export?mode=incremental",
        "/api/snapshot/incremental",
        "/api/backup/incremental",
    ] {
        let (st_i, inc_blob) = post_bytes(&app_a, route, None, Vec::new()).await;
        assert_eq!(st_i, StatusCode::OK, "failed on {route}");
        let hdr = parse_sgsnap_header(&inc_blob);
        assert!(hdr.incremental, "{route} must set incremental=true");
        assert_eq!(
            hdr.node_count, 2,
            "{route} must carry only the 2 touched nodes (< 3 total)"
        );
        assert_eq!(hdr.edge_count, 1);
    }

    for cy in [
        "CALL snapshot.incremental()",
        "CALL db.backup({incremental: true})",
    ] {
        let (st_c, body) = run_cypher(&app_a, cy).await;
        assert_eq!(st_c, StatusCode::OK, "{cy}: {body}");
    }

    // Also test deletion in T2 (`DELETE` node 2 and its incident edge `w:2`), then take
    // the cumulative incremental delta since the T0 full backup and restore `full + inc`
    // onto a fresh Server B -> verify 100% restore-and-compare equality!
    assert_eq!(
        run_cypher(&app_a, "MATCH (b:P {id:2}) DETACH DELETE b")
            .await
            .0,
        StatusCode::OK
    );
    let fp_t2 = compare_fingerprint(&app_a).await;
    let (st_inc, inc_t2_blob) =
        post_bytes(&app_a, "/api/snapshot/incremental", None, Vec::new()).await;
    assert_eq!(st_inc, StatusCode::OK);
    let inc_t2_hdr = parse_sgsnap_header(&inc_t2_blob);
    assert_eq!(inc_t2_hdr.deleted_node_count, 1);
    assert_eq!(inc_t2_hdr.deleted_edge_count, 1);

    // Server B: fresh store -> import `full_blob` + `inc_t2_blob` -> compare!
    let app_b = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0).router();
    let (ct1, mp1) = multipart_body(&full_blob);
    let (st_imp1, _) = post_bytes(&app_b, "/api/snapshot/import", Some(&ct1), mp1).await;
    assert_eq!(st_imp1, StatusCode::OK);
    assert_eq!(compare_fingerprint(&app_b).await, fp_t0);

    let (ct2, mp2) = multipart_body(&inc_t2_blob);
    let (st_imp2, _) = post_bytes(&app_b, "/api/snapshot/import", Some(&ct2), mp2).await;
    assert_eq!(st_imp2, StatusCode::OK);
    assert_eq!(
        compare_fingerprint(&app_b).await,
        fp_t2,
        "Full + Incremental restore on fresh Server B must match Server A 100% (creates, updates, AND deletes)!"
    );

    // 4. Non-destructive PITR export (`?at=2000-01-01T00:00:00Z` -> 0 nodes; `?at=t0` -> 2 nodes)
    //    and `AS OF SYSTEM TIME` time-travel Cypher query!
    let (st_pre, pre_blob) = post_bytes(
        &app_a,
        "/api/snapshot/export?at=2000-01-01T00:00:00Z",
        None,
        Vec::new(),
    )
    .await;
    assert_eq!(st_pre, StatusCode::OK);
    assert_eq!(parse_sgsnap_header(&pre_blob).node_count, 0);

    let (st_asof0, body_asof0) = run_cypher(
        &app_a,
        "MATCH (n) AS OF SYSTEM TIME '2000-01-01' RETURN count(n)",
    )
    .await;
    assert_eq!(st_asof0, StatusCode::OK, "{body_asof0}");
    assert_eq!(body_asof0["records"], json!([[0]]));

    let (st_asof_t0, body_asof_t0) = run_cypher(
        &app_a,
        &format!("MATCH (n:P) AS OF SYSTEM TIME '{t0_rfc3339}' RETURN count(n)"),
    )
    .await;
    assert_eq!(st_asof_t0, StatusCode::OK, "{body_asof_t0}");
    assert_eq!(body_asof_t0["records"], json!([[2]]));

    // 5. In-place PITR restore on Server A back to `t0_rfc3339` (`RESTORE DATABASE TO TIMESTAMP`),
    //    bringing back deleted node 2 + deleted edge `w:2`, reverting node 1's `score` to `1.5`,
    //    and removing node 3!
    let (st_restore, body_restore) = run_cypher(
        &app_a,
        &format!("RESTORE DATABASE TO TIMESTAMP '{t0_rfc3339}'"),
    )
    .await;
    assert_eq!(st_restore, StatusCode::OK, "{body_restore}");
    assert_eq!(
        compare_fingerprint(&app_a).await,
        fp_t0,
        "In-place PITR restore to T0 must reproduce T0 fingerprint 100%!"
    );

    // Also verify `CALL db.restoreToPointInTime('2000-01-01T00:00:00Z')` and `POST /api/pitr`
    let (st_call_pitr, _) = run_cypher(
        &app_a,
        "CALL db.restoreToPointInTime('2000-01-01T00:00:00Z')",
    )
    .await;
    assert_eq!(st_call_pitr, StatusCode::OK);
    assert_eq!(
        run_cypher(&app_a, "MATCH (n) RETURN count(n)").await.1["records"],
        json!([[0]])
    );

    let (st_http_pitr, _) = post_bytes(
        &app_a,
        "/api/pitr",
        Some("application/json"),
        serde_json::to_vec(&json!({ "to": t0_rfc3339 })).unwrap(),
    )
    .await;
    assert_eq!(st_http_pitr, StatusCode::OK);
    assert_eq!(
        compare_fingerprint(&app_a).await,
        fp_t0,
        "PITR can move forward/backward to any retained checkpoint!"
    );
}

#[test]
fn cli_backup_restore_and_pitr_subcommands_work_and_never_start_demo_server() {
    let bin = env!("CARGO_BIN_EXE_samyama");
    let src_dir = tempfile::tempdir().unwrap();
    let dst_dir = tempfile::tempdir().unwrap();

    // Populate `src_dir` with 2 nodes, close RocksDB, and run `samyama backup`
    {
        let pm = PersistenceManager::new(src_dir.path()).unwrap();
        pm.tenants()
            .create_tenant("default".into(), "Default".into(), None)
            .ok();
        let mut store = GraphStore::new();
        store.enable_write_log();
        let a = store.create_node("P");
        store.set_node_property("default", a, "name", "alpha").unwrap();
        let b = store.create_node("P");
        store.set_node_property("default", b, "name", "beta").unwrap();
        store.create_edge(a, b, "R").unwrap();
        let muts = store.take_write_log();
        pm.apply_mutations("default", &store, &muts).unwrap();
        pm.flush().unwrap();
    }

    // `samyama backup --data-path <src_dir>` exits 0 and writes `backup.sgsnap`
    let out = Command::new(bin)
        .args([
            "backup",
            "--data-path",
            src_dir.path().to_str().unwrap(),
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    assert!(!stdout.contains("Samyama Graph Database v"), "{stdout}");
    let full_snap = src_dir.path().join("backup.sgsnap");
    assert!(full_snap.is_file());

    // `samyama restore --data-path <dst_dir>` with no `--input` exits 2 (does NOT start server!)
    let missing_in = Command::new(bin)
        .args([
            "restore",
            "--data-path",
            dst_dir.path().to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(missing_in.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&missing_in.stdout).contains("Samyama Graph Database v"));

    // `samyama pitr --data-path <dst_dir>` with no `--to` exits 2 (does NOT start server!)
    let missing_to = Command::new(bin)
        .args(["pitr", "--data-path", dst_dir.path().to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(missing_to.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&missing_to.stdout).contains("Samyama Graph Database v"));

    // `samyama restore --data-path <dst_dir> --input <full_snap>` restores into `dst_dir`
    let restored = Command::new(bin)
        .args([
            "restore",
            "--data-path",
            dst_dir.path().to_str().unwrap(),
            "--input",
            full_snap.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        restored.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&restored.stderr)
    );

    let pm_dst = PersistenceManager::new(dst_dir.path()).unwrap();
    let mut check = GraphStore::new();
    pm_dst.recover_into("default", &mut check).unwrap();
    assert_eq!(check.node_count(), 2);
    assert_eq!(check.edge_count(), 1);
}

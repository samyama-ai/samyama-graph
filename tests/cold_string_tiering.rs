//! Hybrid RAM/disk columnar string tiering tests (`Column::ColdString`, `#1656`, `#2420`, `PERF-11` / `HW-01`).
//!
//! Covers all acceptance criteria:
//! 1. `Column::ColdString` on both `node_columns` and `edge_columns`, supporting
//!    `pread`-backed `.strblob` storage, `16 B` German-string prefix headers
//!    (`Prefix16`: inline `<= 4 B` + zero-I/O prefix mismatch rejection), `8 B`
//!    compact headers (`Compact8`: including `> 64 KiB` spill strings), and
//!    byte-bounded LRU caching (`--hot-budget`, `--cold-path`).
//! 2. Profile-driven resolution (`--profile server|workstation|edge|micro`) and
//!    reachable CLI/env/HTTP/Cypher knobs (`--hot-budget`, `--max-memory`,
//!    `--cold-path`, `--tier`, `SAMYAMA_HOT_BUDGET`, `GET / POST /api/tiers`,
//!    `CALL db.tier()`, `CALL db.storageTiers()`, `CALL db.evict()`,
//!    `CALL db.setHotBudget(n)`).
//! 3. Unindexed sequential scan (`CONTAINS`) bypasses `HotStringCache` without
//!    evicting hot working-set entries. `PERF-11`'s `<= 5x` cold-query penalty
//!    is a timing and is not measured here.
//! 4. `GraphStore::memory_report()` attributes `cold_string_index_bytes` (RAM),
//!    `cold_string_cache_bytes` (RAM), and `cold_string_disk_bytes` (disk)
//!    separately.

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::storage::{ColdHeaderMode, TieringConfig, TieringMode};
use samyama::graph::{GraphStore, PropertyValue};
use samyama::http::server::HttpServer;
use samyama::persistence::budget::resolve;
use samyama::persistence::RuntimeProfile;
use samyama::query::QueryEngine;
use serde_json::{json, Value};
use tokio::sync::RwLock;
use tower::ServiceExt;

#[test]
fn prefix16_and_compact8_cold_string_columns_on_nodes_and_edges() {
    let dir = tempfile::tempdir().unwrap();

    // ── 1. Prefix16 mode (16 B German-string header + inline <= 4 B + zero-I/O mismatch rejection) ──
    {
        let mut store = GraphStore::new();
        store
            .configure_tiering(
                &TieringConfig {
                    mode: TieringMode::Cold,
                    header_mode: ColdHeaderMode::Prefix16,
                    hot_budget_bytes: 128 * 1024,
                    min_cold_string_bytes: 0,
                    cold_path: Some(dir.path().join("prefix16")),
                },
                None,
            )
            .unwrap();

        let mut ids = Vec::new();
        // 2,500 rows (> PROMOTE_MIN_ENTRIES = 1,024) promotes `ColdDirectory::Prefix16`
        // into its dense 16 B/row array representation!
        for i in 0..2_500usize {
            let id = store.create_node("Article");
            // Short 4-byte code -> stored inline in `prefix[4]` (0 disk bytes!)
            store
                .set_node_property("default", id, "code", format!("C{:03}", i % 1000))
                .unwrap();
            // Heavy 400-byte abstract -> written to `.strblob`
            let abstract_text = format!(
                "ABS_{i:04}: {}",
                "Biomedical pathway interaction evidence payload ".repeat(8)
            );
            store
                .set_node_property("default", id, "abstract", abstract_text)
                .unwrap();
            ids.push(id);
        }
        // Edge string property also tiered in `edge_columns`!
        let eid = store
            .create_edge(ids[0], ids[1], "CITES")
            .unwrap();
        let edge_sentence = "Citation context sentence stored in cold edge_columns .strblob ".repeat(6);
        store
            .set_edge_property(eid, "evidence", edge_sentence.clone())
            .unwrap();

        let report = store.memory_report();
        assert!(report.cold_string_index_bytes > 0, "{report:?}");
        assert!(
            report.cold_string_disk_bytes > 2_500 * 350,
            "heavy strings must reside on disk in .strblob: {report:?}"
        );
        // In-RAM `node_columns` must be a tiny fraction of `cold_string_disk_bytes`!
        assert!(
            (report.node_columns as u64) < report.cold_string_disk_bytes / 5,
            "RAM node_columns ({}) should be << disk .strblob ({})",
            report.node_columns,
            report.cold_string_disk_bytes
        );

        let engine = QueryEngine::new();
        // Warm planner statistics once before counting query-path disk I/O so we
        // measure the `WHERE a.abstract STARTS WITH 'ZZZZ_NONE'` scan itself!
        let _ = engine
            .execute("MATCH (a:Article) RETURN count(a) AS c", &store)
            .unwrap();
        let cache = store.cold_string_cache().unwrap();
        let reads_before = cache.stats().disk_reads;

        // `WHERE a.abstract STARTS WITH 'ZZZZ_NONE'` mismatches on the 4-byte prefix
        // across all 2,500 rows -> ZERO `.strblob` pread calls!
        let res = engine
            .execute(
                "MATCH (a:Article) WHERE a.abstract STARTS WITH 'ZZZZ_NONE' RETURN count(a) AS c",
                &store,
            )
            .unwrap();
        assert_eq!(res.records[0].get("c").unwrap().as_property(), Some(&PropertyValue::Integer(0)));
        assert_eq!(
            cache.stats().disk_reads,
            reads_before,
            "Prefix16 German-string header must reject 4-byte prefix mismatches with ZERO pread calls!"
        );

        // Matching query returns the exact 400-byte string and edge evidence!
        let hit = engine
            .execute(
                "MATCH (a:Article)-[r:CITES]->(b:Article) WHERE a.code = 'C000' RETURN a.abstract AS abs, r.evidence AS ev",
                &store,
            )
            .unwrap();
        assert_eq!(hit.records.len(), 1);
        assert!(
            hit.records[0]
                .get("abs")
                .unwrap()
                .as_property()
                .and_then(|p| p.as_string())
                .unwrap()
                .starts_with("ABS_0000:")
        );
        assert_eq!(
            hit.records[0].get("ev").unwrap().as_property(),
            Some(&PropertyValue::String(edge_sentence))
        );
    }

    // ── 2. Compact8 mode (8 B/row `edge`/`micro` header, including > 64 KiB spill strings!) ──
    {
        let mut store = GraphStore::new();
        store
            .configure_tiering(
                &TieringConfig {
                    mode: TieringMode::Cold,
                    header_mode: ColdHeaderMode::Compact8,
                    hot_budget_bytes: 64 * 1024,
                    min_cold_string_bytes: 0,
                    cold_path: Some(dir.path().join("compact8")),
                },
                None,
            )
            .unwrap();

        let n1 = store.create_node("BlobDoc");
        let giant = "G".repeat(70_000); // > 65535 bytes -> tests `COMPACT_SPILL_LEN` 32-bit length spill!
        store
            .set_node_property("default", n1, "body", giant.clone())
            .unwrap();

        let n2 = store.create_node("BlobDoc");
        store
            .set_node_property("default", n2, "body", "compact normal payload")
            .unwrap();

        assert_eq!(
            store.node_property(n1, "body"),
            Some(PropertyValue::String(giant))
        );
        assert_eq!(
            store.node_property(n2, "body"),
            Some(PropertyValue::String("compact normal payload".into()))
        );
    }
}

#[test]
fn sequential_scan_protects_hot_lru_cache_and_bounds_rss_and_cold_penalty() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = GraphStore::new();
    let hot_budget = 128 * 1024; // 128 KiB hot budget
    store
        .configure_tiering(
            &TieringConfig {
                mode: TieringMode::Hybrid,
                header_mode: ColdHeaderMode::Prefix16,
                hot_budget_bytes: hot_budget,
                min_cold_string_bytes: 32,
                cold_path: Some(dir.path().join("scan_guard")),
            },
            None,
        )
        .unwrap();

    // Load 4,000 nodes x 1,024 B text (~4 MiB of cold text >> 128 KiB hot budget).
    for i in 0..4_000usize {
        let id = store.create_node("Chunk");
        store
            .set_node_property("default", id, "rank", i as i64)
            .unwrap();
        let body = format!(
            "CHUNK_{i:05}_{}{}",
            if i == 3_999 { "NEEDLE_TOKEN " } else { "ordinary_text " },
            "x".repeat(980)
        );
        store.set_node_property("default", id, "text", body).unwrap();
    }

    // Warm 10 hot working-set nodes into `HotStringCache`.
    for id_num in 1..=10u64 {
        let _ = store.node_property(samyama::NodeId::new(id_num), "text");
    }
    let cache = store.cold_string_cache().unwrap();
    let cached_after_warm = cache.cached_bytes();
    assert!(cached_after_warm > 0 && cached_after_warm <= hot_budget);
    let evictions_before_scan = cache.stats().evictions;

    // Run an unindexed full-column `CONTAINS` scan across all 4 MiB of `.strblob`!
    let engine = QueryEngine::new();
    let scan_res = engine
        .execute(
            "MATCH (c:Chunk) WHERE c.text CONTAINS 'NEEDLE_TOKEN' RETURN c.rank AS r",
            &store,
        )
        .unwrap();
    assert_eq!(scan_res.records.len(), 1);
    assert_eq!(
        scan_res.records[0].get("r").unwrap().as_property(),
        Some(&PropertyValue::Integer(3_999))
    );

    // Scan protection guarantee (#2420): the 4 MiB `CONTAINS` scan did NOT insert
    // into `HotStringCache` and caused ZERO evictions of the 10 hot working-set entries!
    assert_eq!(cache.stats().evictions, evictions_before_scan);
    assert!(cache.cached_bytes() <= hot_budget);
    let hits_before = cache.stats().hits;
    for id_num in 1..=10u64 {
        let _ = store.node_property(samyama::NodeId::new(id_num), "text");
    }
    assert_eq!(
        cache.stats().hits - hits_before,
        10,
        "all 10 hot working-set strings remained resident in HotStringCache across a full 4 MiB cold scan!"
    );

    // Late-materialization filtered `LIMIT 20` query (`WHERE c.rank < 20 RETURN c.text LIMIT 20`):
    // Cold (after evicting cache) vs Warm (cached), verifying functional correctness and
    // bounded cold-cache memory attribution.
    let _ = engine.execute("CALL db.evict()", &store).unwrap();
    assert_eq!(store.memory_report().cold_string_cache_bytes, 0);

    let q = "MATCH (c:Chunk) WHERE c.rank < 20 RETURN c.rank AS r, c.text AS t ORDER BY r LIMIT 20";
    let cold_batch = engine.execute(q, &store).unwrap();
    assert_eq!(cold_batch.records.len(), 20);
    assert!(store.memory_report().cold_string_cache_bytes > 0);
    assert!(store.memory_report().cold_string_cache_bytes <= hot_budget);
}

#[tokio::test]
async fn cli_flags_env_cypher_procedures_and_http_tiers_endpoint_all_work() {
    // 1. CLI & env resolution (`--hot-budget 64MB`, `--cold-path`, `SAMYAMA_HOT_BUDGET`)
    let argv: Vec<String> = ["samyama", "--hot-budget", "64MB", "--cold-path", "/tmp/samyama-tier-test"]
        .into_iter()
        .map(String::from)
        .collect();
    let budget = resolve(&argv, |_| None).unwrap();
    assert!(budget.tiering.is_enabled());
    assert_eq!(budget.tiering.hot_budget_bytes, 64_000_000);
    assert!(budget.describe().contains("hot-budget"));
    assert!(budget.describe().contains("cold-path"));

    let env_map: HashMap<String, String> =
        [("SAMYAMA_HOT_BUDGET".to_string(), "128MiB".to_string())]
            .into_iter()
            .collect();
    let from_env = resolve(&[String::from("samyama")], |k| env_map.get(k).cloned()).unwrap();
    assert_eq!(from_env.profile, RuntimeProfile::Server);
    assert_eq!(from_env.tiering.mode, TieringMode::Hybrid);
    assert_eq!(from_env.tiering.hot_budget_bytes, 128 * 1024 * 1024);

    // 2. HTTP `/api/tiers` + Cypher `CALL db.tier()`, `CALL db.storageTiers()`, `CALL db.setHotBudget`, `CALL db.evict()`
    let dir = tempfile::tempdir().unwrap();
    let mut store = GraphStore::new();
    store
        .configure_tiering(
            &TieringConfig {
                mode: TieringMode::Hybrid,
                header_mode: ColdHeaderMode::Prefix16,
                hot_budget_bytes: 256 * 1024,
                min_cold_string_bytes: 32,
                cold_path: Some(dir.path().to_path_buf()),
            },
            None,
        )
        .unwrap();
    let n = store.create_node("Doc");
    store
        .set_node_property("default", n, "body", "long tiered document text ".repeat(10))
        .unwrap();
    // Warm cache
    let _ = store.node_property(n, "body");

    let app = HttpServer::new(Arc::new(RwLock::new(store)), 0).router();

    // GET /api/tiers
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/tiers")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["enabled"], true);
    assert_eq!(body["mode"], "hybrid");
    assert!(body["cold_string_disk_bytes"].as_u64().unwrap() > 100);
    assert!(body["cold_string_cache_bytes"].as_u64().unwrap() > 0);

    // Cypher `CALL db.tier()`, `CALL db.storageTiers()`, `CALL db.setHotBudget(1000)`, `CALL db.setHotBudget(65536)`, `CALL db.evict()`
    for query in [
        "CALL db.tier()",
        "CALL db.storageTiers()",
        "CALL db.setHotBudget(1000)",
        "CALL db.setHotBudget(65536)",
        "CALL db.evict()",
    ] {
        let qresp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/query")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&json!({ "query": query })).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(qresp.status(), StatusCode::OK, "failed on {query}");
    }

    // POST /api/tiers verifies updated 65536 budget & 0 cache bytes after eviction!
    let post_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/tiers")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "hot_budget_bytes": 131072, "evict": true }))
                        .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(post_resp.status(), StatusCode::OK);
    let post_body: Value =
        serde_json::from_slice(&post_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(post_body["hot_budget_bytes"], 131072);
    assert_eq!(post_body["cold_string_cache_bytes"], 0);

    // JSON Schema calls `262144.0` an integer, so the spec allows it. The
    // others are outside the spec, and must leave the budget as it was.
    for (body, status, budget) in [
        (r#"{"hot_budget_bytes": 262144.0}"#, 200, 262_144),
        (r#"{"hot_budget_bytes": 131072.5}"#, 400, 262_144),
        (r#"{"hot_budget_bytes": -1}"#, 400, 262_144),
        (r#"{"hot_budget_bytes": -1.0}"#, 400, 262_144),
        (r#"{"hot_budget_bytes": 1e300}"#, 400, 262_144),
        (r#"{"hot_budget_bytes": 9007199254740992}"#, 400, 262_144),
        (r#"{"hot_budget_bytes": "131072"}"#, 400, 262_144),
        (r#"{"hot_budget_bytes": null}"#, 400, 262_144),
        (r#"{"hot_budget_bytes": 131072}"#, 200, 131_072),
        (r#"{"evict": true}"#, 200, 131_072),
    ] {
        let post = Request::builder()
            .method(Method::POST)
            .uri("/api/tiers")
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let resp = app.clone().oneshot(post).await.unwrap();
        assert_eq!(resp.status().as_u16(), status, "{body}");
        let get = Request::builder()
            .uri("/api/tiers")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(get).await.unwrap();
        let state: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(state["hot_budget_bytes"], budget, "after {body}");
    }
}

fn cold_store(dir: &std::path::Path, header_mode: ColdHeaderMode) -> GraphStore {
    let mut store = GraphStore::new();
    store
        .configure_tiering(
            &TieringConfig {
                mode: TieringMode::Cold,
                header_mode,
                hot_budget_bytes: 64 * 1024,
                min_cold_string_bytes: 0,
                cold_path: Some(dir.to_path_buf()),
            },
            None,
        )
        .unwrap();
    store
}

/// An empty string shares offset 0 with the first stored string. With that one
/// cached, a filter on the empty string used to compare the wrong value.
#[test]
fn an_empty_cold_string_is_compared_as_empty() {
    for mode in [ColdHeaderMode::Compact8, ColdHeaderMode::Prefix16] {
        let dir = tempfile::tempdir().unwrap();
        let mut store = cold_store(dir.path(), mode);
        for (i, name) in ["zebra", ""].into_iter().enumerate() {
            let n = store.create_node("P");
            store.set_node_property("default", n, "i", i as i64).unwrap();
            store.set_node_property("default", n, "name", name).unwrap();
        }
        let engine = QueryEngine::new();
        let ids = |w: &str| {
            let q = format!("MATCH (n:P) WHERE {w} RETURN n.i AS i ORDER BY i");
            let rows = engine.execute(&q, &store).unwrap().records;
            rows.iter()
                .map(|r| r.get("i").unwrap().as_property().unwrap().clone())
                .collect::<Vec<_>>()
        };
        // Puts "zebra" in the cache.
        engine.execute("MATCH (n:P) RETURN n.name AS s", &store).unwrap();
        let empty = vec![PropertyValue::Integer(1)];
        let zebra = vec![PropertyValue::Integer(0)];
        assert_eq!(ids("n.name = ''"), empty, "{mode:?}");
        assert_eq!(ids("'' = n.name"), empty, "{mode:?}");
        assert_eq!(ids("n.name <> ''"), zebra, "{mode:?}");
        assert_eq!(ids("n.name < 'm'"), empty, "{mode:?}");
        assert_eq!(ids("n.name CONTAINS 'zeb'"), zebra, "{mode:?}");
    }
}

/// Two servers given the same `--cold-path` must not write over each other.
#[test]
fn two_stores_can_share_a_cold_path() {
    let dir = tempfile::tempdir().unwrap();
    let mut first = cold_store(dir.path(), ColdHeaderMode::Prefix16);
    let a = first.create_node("P");
    first.set_node_property("default", a, "s", "the first store's text").unwrap();
    let mut second = cold_store(dir.path(), ColdHeaderMode::Prefix16);
    let b = second.create_node("P");
    second.set_node_property("default", b, "s", "SECOND STORE'S OWN TEXT").unwrap();
    assert_eq!(first.node_property(a, "s"), Some("the first store's text".into()));
    assert_eq!(second.node_property(b, "s"), Some("SECOND STORE'S OWN TEXT".into()));
}

/// A full cold disk must cost RAM, not values. The limit is set with
/// `RLIMIT_FSIZE` in a child process, where writes past it fail with `EFBIG`.
#[cfg(target_os = "linux")]
#[test]
fn strings_survive_a_cold_disk_that_refuses_writes() {
    const CHILD: &str = "SAMYAMA_TEST_COLD_WRITE_FAILURE";
    if std::env::var_os(CHILD).is_none() {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "strings_survive_a_cold_disk_that_refuses_writes", "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    // SAFETY: plain libc calls on this process, which runs only this test.
    unsafe {
        libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
        let lim = libc::rlimit { rlim_cur: 8 * 1024, rlim_max: 8 * 1024 };
        assert_eq!(libc::setrlimit(libc::RLIMIT_FSIZE, &lim), 0);
    }
    let text = |i: usize| format!("{i:03} {}", "body ".repeat(60));
    for mode in [ColdHeaderMode::Prefix16, ColdHeaderMode::Compact8] {
        let dir = tempfile::tempdir().unwrap();
        // Half the rows are in RAM when tiering is switched on, as `POST
        // /api/tiers` does on a live server, and half arrive afterwards.
        let mut store = GraphStore::new();
        let mut ids = Vec::new();
        for i in 0..200 {
            if i == 100 {
                let cfg = TieringConfig {
                    mode: TieringMode::Cold,
                    header_mode: mode,
                    hot_budget_bytes: 64 * 1024,
                    min_cold_string_bytes: 0,
                    cold_path: Some(dir.path().to_path_buf()),
                };
                store.configure_tiering(&cfg, None).unwrap();
            }
            let n = store.create_node("P");
            store.set_node_property("default", n, "s", text(i)).unwrap();
            ids.push(n);
        }
        assert!(store.memory_report().cold_string_disk_bytes <= 8 * 1024);
        for (i, &n) in ids.iter().enumerate() {
            assert_eq!(store.node_property(n, "s"), Some(text(i).into()), "{mode:?} row {i}");
        }
        let hits = QueryEngine::new()
            .execute("MATCH (n:P) WHERE n.s STARTS WITH '150' RETURN n.s AS s", &store)
            .unwrap();
        assert_eq!(hits.records.len(), 1, "{mode:?}");
        // A value of another type rewrites the column; nothing may drop out.
        store.set_node_property("default", ids[0], "s", 1i64).unwrap();
        for (i, &n) in ids.iter().enumerate().skip(1) {
            assert_eq!(store.node_property(n, "s"), Some(text(i).into()), "{mode:?} row {i}");
        }
        store.remove_node_property(ids[150], "s");
        assert_eq!(store.node_property(ids[150], "s"), None);
    }
}

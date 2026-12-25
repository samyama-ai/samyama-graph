//! `< 10%` MAPE calibration & release gate for `samyama::memory_estimator` (#2524).
//!
//! Uses `PeakAlloc` (wrapping the shipped `mimalloc` allocator) to measure
//! actual steady live heap bytes and bulk-load peak high-water-mark (HWM) bytes
//! across four canonical workload shapes:
//! 1. Topology-heavy citation graph (`30,000` nodes, `300,000` edges, 0 properties)
//! 2. Balanced property graph (`25,000` nodes, `150,000` edges, 2 strings + 1 int)
//! 3. Property-rich multi-source knowledge graph (`20,000` nodes, `100,000` edges,
//!    4 strings + 2 ints + 2 B-tree property indexes)
//! 4. Vector-heavy hybrid graph (`3,000` nodes, `15,000` edges, `128-dim` HNSW
//!    `f32` and `fp16` vector indexes + node properties)
//!
//! Plus validates `.sgsnap` streaming header+sample probe accuracy, CLI
//! `samyama estimate-memory`, and HTTP `GET /api/memory/estimate`.
//!
//! Note: tests run sequentially inside one test entrypoint because `PeakAlloc`
//! measures process-wide live and peak heap allocations.

#[path = "../benches/common/peak_alloc.rs"]
mod peak_alloc;

use std::process::Command;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::{EdgeType, GraphStore, Label, NodeId, PropertyMap, PropertyValue};
use samyama::http::server::HttpServer;
use samyama::memory_estimator::{
    estimate, probe_snapshot_file, MemoryEstimateInput, VectorDtype,
};
use samyama::persistence::budget::RuntimeProfile;
use samyama::vector::index::Quantization;
use samyama::vector::DistanceMetric;
use serde_json::Value;
use tokio::sync::RwLock;
use tower::ServiceExt;

/// Measure `(steady_live_bytes, peak_load_bytes)` of building a `GraphStore` via `build`.
fn measure_store(build: impl FnOnce() -> GraphStore) -> (u64, u64, GraphStore) {
    let before = peak_alloc::live();
    peak_alloc::reset_peak();
    let store = build();
    let peak = (peak_alloc::peak() - before).max(0) as u64;
    let steady = (peak_alloc::live() - before).max(0) as u64;
    (steady, peak, store)
}

#[test]
fn canonical_workloads_meet_sub_10_percent_mape_and_underprediction_gate() {
    struct Case {
        name: &'static str,
        pred_steady: u64,
        actual_steady: u64,
        pred_peak: u64,
        actual_peak: u64,
    }
    let mut cases: Vec<Case> = Vec::new();

    // ── 1. Topology-heavy citation graph (30k nodes, 300k stub edges, 0 props) ──
    {
        let n = 30_000u64;
        let e = 300_000u64;
        let input = MemoryEstimateInput {
            nodes: n,
            edges: e,
            avg_props_per_node: 0.0,
            avg_string_bytes: 0.0,
            string_prop_ratio: 0.0,
            avg_labels_per_node: 1.0,
            avg_label_bytes: 5.0, // "Paper"
            edge_types_count: 1,  // "CITES"
            ..Default::default()
        };
        let est = estimate(&input);
        let (steady, peak, _store) = measure_store(|| {
            let mut s = GraphStore::new();
            let cites = EdgeType::new("CITES");
            for _ in 0..n {
                s.create_node("Paper");
            }
            for i in 0..e {
                let src = NodeId::new((i % n) + 1);
                let tgt = NodeId::new(((i * 7 + 13) % n) + 1);
                s.create_edge_stub(src, tgt, cites.clone()).unwrap();
            }
            s.finish_bulk_load();
            s
        });
        cases.push(Case {
            name: "topology_heavy_citations",
            pred_steady: est.steady_heap_bytes,
            actual_steady: steady,
            pred_peak: est.peak_load_heap_bytes,
            actual_peak: peak,
        });
    }

    // ── 2. Balanced LDBC-like property graph (25k nodes, 150k edges, 3 props) ──
    {
        let n = 25_000u64;
        let e = 150_000u64;
        let input = MemoryEstimateInput {
            nodes: n,
            edges: e,
            avg_props_per_node: 3.0,
            avg_string_bytes: 24.0,
            string_prop_ratio: 2.0 / 3.0,
            avg_int_bit_width: 32,
            avg_labels_per_node: 1.0,
            avg_label_bytes: 6.0, // "Person"
            edge_types_count: 2,
            ..Default::default()
        };
        let est = estimate(&input);
        let (steady, peak, balanced_store) = measure_store(|| {
            let mut s = GraphStore::new();
            let t1 = EdgeType::new("KNOWS");
            let t2 = EdgeType::new("LIKES");
            for i in 0..n {
                let mut p = PropertyMap::new();
                p.insert(
                    "name".into(),
                    PropertyValue::String(format!("Person_Identifier_{i:06}")), // 24 B
                );
                p.insert(
                    "city".into(),
                    PropertyValue::String(format!("Metropolitan_Area_{:06}", i % 500)), // 24 B
                );
                p.insert("created".into(), PropertyValue::Integer(1_700_000_000 + i as i64 * 1000));
                s.create_node_with_properties("default", vec![Label::new("Person")], p);
            }
            for i in 0..e {
                let src = NodeId::new((i % n) + 1);
                let tgt = NodeId::new(((i * 11 + 5) % n) + 1);
                let et = if i % 2 == 0 { t1.clone() } else { t2.clone() };
                s.create_edge_stub(src, tgt, et).unwrap();
            }
            s.finish_bulk_load();
            s
        });
        cases.push(Case {
            name: "balanced_property_graph",
            pred_steady: est.steady_heap_bytes,
            actual_steady: steady,
            pred_peak: est.peak_load_heap_bytes,
            actual_peak: peak,
        });

        // Also verify `.sgsnap` streaming header+sample probe on `balanced_store`!
        let dir = tempfile::tempdir().unwrap();
        let snap_path = dir.path().join("balanced.sgsnap");
        samyama::snapshot::write_file(
            &balanced_store,
            &snap_path,
            &samyama::snapshot::WriteOptions::default(),
        )
        .unwrap();
        drop(balanced_store);

        let probed =
            probe_snapshot_file(&snap_path, 2048, RuntimeProfile::Server, false).unwrap();
        assert_eq!(probed.estimate.nodes, n);
        assert_eq!(probed.estimate.edges, e);
        let probe_err = ((probed.estimate.steady_heap_bytes as f64 - steady as f64).abs())
            / (steady as f64);
        assert!(
            probe_err < 0.10,
            "sgsnap probe steady error {:.2}% >= 10% (pred={}, actual={})",
            probe_err * 100.0,
            probed.estimate.steady_heap_bytes,
            steady
        );
    }

    // ── 3. Property-rich KG + 2 B-tree property indexes (20k nodes, 100k edges) ──
    {
        let n = 20_000u64;
        let e = 100_000u64;
        let input = MemoryEstimateInput {
            nodes: n,
            edges: e,
            avg_props_per_node: 6.0,
            avg_string_bytes: 40.0,
            string_prop_ratio: 4.0 / 6.0,
            avg_int_bit_width: 32,
            avg_labels_per_node: 1.0,
            avg_label_bytes: EntityLabel::LEN as f64,
            edge_types_count: 4,
            btree_indexed_props: 2,
            ..Default::default()
        };
        struct EntityLabel;
        impl EntityLabel {
            const LEN: usize = 7; // "Concept"
        }
        let est = estimate(&input);
        let (steady, peak, _store) = measure_store(|| {
            let mut s = GraphStore::new();
            s.property_index
                .create_index(Label::new("Concept"), "curie".into());
            s.property_index
                .create_index(Label::new("Concept"), "tier".into());
            let ets = [
                EdgeType::new("ASSOC_A"),
                EdgeType::new("ASSOC_B"),
                EdgeType::new("ASSOC_C"),
                EdgeType::new("ASSOC_D"),
            ];
            for i in 0..n {
                let id = s.create_node("Concept");
                s.set_node_property(
                    "default",
                    id,
                    "curie",
                    format!("CURIE:BIO_ENTITY_IDENTIFIER_NUMBER_{i:05}"), // 40 B
                )
                .unwrap();
                s.set_node_property(
                    "default",
                    id,
                    "pref_name",
                    format!("Preferred_Biomedical_Entity_Label_#{i:05}"), // 40 B
                )
                .unwrap();
                s.set_node_property(
                    "default",
                    id,
                    "source_db",
                    format!("Knowledge_Source_Database_Release_#{:05}", i % 26), // 40 B
                )
                .unwrap();
                s.set_node_property(
                    "default",
                    id,
                    "synonym",
                    format!("Canonical_Ontology_Synonym_String_#{i:05}"), // 40 B
                )
                .unwrap();
                s.set_node_property("default", id, "tier", (i as i64) * 17)
                    .unwrap();
                s.set_node_property("default", id, "score_scaled", (i as i64) * 101)
                    .unwrap();
            }
            for i in 0..e {
                let src = NodeId::new((i % n) + 1);
                let tgt = NodeId::new(((i * 13 + 7) % n) + 1);
                s.create_edge_stub(src, tgt, ets[(i % 4) as usize].clone())
                    .unwrap();
            }
            s.finish_bulk_load();
            s
        });
        cases.push(Case {
            name: "property_rich_indexed_kg",
            pred_steady: est.steady_heap_bytes,
            actual_steady: steady,
            pred_peak: est.peak_load_heap_bytes,
            actual_peak: peak,
        });
    }

    // ── 4. Vector-heavy hybrid HNSW (`f32` and `fp16`, 3k nodes, 128-dim) ──
    for (dtype, quant, name) in [
        (VectorDtype::F32, Quantization::None, "vector_heavy_hnsw_f32"),
        (VectorDtype::Fp16, Quantization::Fp16, "vector_heavy_hnsw_fp16"),
    ] {
        let n = 3_000u64;
        let e = 15_000u64;
        let dim = 128u32;
        let input = MemoryEstimateInput {
            nodes: n,
            edges: e,
            avg_props_per_node: 1.0,
            avg_string_bytes: 16.0,
            string_prop_ratio: 1.0,
            avg_labels_per_node: 1.0,
            avg_label_bytes: 3.0, // "Doc"
            edge_types_count: 1,
            vector_count: n,
            vector_dim: dim,
            vector_dtype: dtype,
            vector_stored_as_property: true,
            ..Default::default()
        };
        let est = estimate(&input);
        let (steady, peak, _store) = measure_store(|| {
            let mut s = GraphStore::new();
            s.vector_index
                .create_index_quantized(
                    "Doc",
                    "emb",
                    dim as usize,
                    DistanceMetric::Cosine,
                    quant,
                )
                .unwrap();
            let rel = EdgeType::new("CITES");
            for i in 0..n {
                let id = s.create_node("Doc");
                s.set_node_property("default", id, "title", format!("Doc_Title_{i:06}"))
                    .unwrap();
                let vec: Vec<f32> = (0..dim)
                    .map(|d| (((i as u32 * 31 + d * 17) % 997) as f32 + 1.0) / 1000.0)
                    .collect();
                s.set_node_property("default", id, "emb", PropertyValue::Vector(vec))
                    .unwrap();
            }
            for i in 0..e {
                let src = NodeId::new((i % n) + 1);
                let tgt = NodeId::new(((i * 5 + 3) % n) + 1);
                s.create_edge_stub(src, tgt, rel.clone()).unwrap();
            }
            s.finish_bulk_load();
            s
        });
        cases.push(Case {
            name,
            pred_steady: est.steady_heap_bytes,
            actual_steady: steady,
            pred_peak: est.peak_load_heap_bytes,
            actual_peak: peak,
        });
    }

    // ── Evaluate Steady & Peak MAPE (< 10%) and Under-Prediction Floor (< 10%) ──
    let mut steady_ape_sum = 0.0;
    let mut peak_ape_sum = 0.0;
    let mut violations = Vec::new();
    for c in &cases {
        let steady_err = (c.pred_steady as f64 - c.actual_steady as f64) / (c.actual_steady as f64);
        let peak_err = (c.pred_peak as f64 - c.actual_peak as f64) / (c.actual_peak as f64);
        eprintln!(
            "[mape] {:<28} steady: pred={:>10} actual={:>10} ({:>+6.2}%) | peak: pred={:>10} actual={:>10} ({:>+6.2}%)",
            c.name,
            c.pred_steady,
            c.actual_steady,
            steady_err * 100.0,
            c.pred_peak,
            c.actual_peak,
            peak_err * 100.0,
        );
        if steady_err < -0.10 {
            violations.push(format!(
                "{}: steady under-predicted by {:.2}% (pred={}, actual={})",
                c.name,
                -steady_err * 100.0,
                c.pred_steady,
                c.actual_steady
            ));
        }
        if peak_err < -0.10 {
            violations.push(format!(
                "{}: peak load under-predicted by {:.2}% (pred={}, actual={})",
                c.name,
                -peak_err * 100.0,
                c.pred_peak,
                c.actual_peak
            ));
        }
        steady_ape_sum += steady_err.abs();
        peak_ape_sum += peak_err.abs();
    }
    let steady_mape = steady_ape_sum / (cases.len() as f64);
    let peak_mape = peak_ape_sum / (cases.len() as f64);
    eprintln!(
        "[mape] Overall Steady MAPE = {:.2}%, Peak Load MAPE = {:.2}% (gate < 10.00%)",
        steady_mape * 100.0,
        peak_mape * 100.0
    );
    assert!(violations.is_empty(), "under-prediction > 10%:\n{}", violations.join("\n"));
    assert!(
        steady_mape < 0.10,
        "Steady MAPE {:.2}% exceeded 10% gate",
        steady_mape * 100.0
    );
    assert!(
        peak_mape < 0.10,
        "Peak Load MAPE {:.2}% exceeded 10% gate",
        peak_mape * 100.0
    );
}

#[tokio::test]
async fn cli_and_http_memory_estimator_surfaces_agree() {
    let out = Command::new(env!("CARGO_BIN_EXE_samyama"))
        .args([
            "estimate-memory",
            "--nodes",
            "154000000",
            "--edges",
            "2050000000",
            "--avg-props-per-node",
            "0",
            "--edge-types",
            "1",
            "--profile",
            "server",
            "--json",
        ])
        .output()
        .expect("run samyama estimate-memory");
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let cli_json: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(cli_json["engine_version"], samyama::VERSION);
    assert!(cli_json["steady_rss_bytes"].as_u64().unwrap() > 150_000_000_000);
    assert!(
        cli_json["peak_load_rss_bytes"].as_u64().unwrap()
            > cli_json["steady_rss_bytes"].as_u64().unwrap()
    );
    assert!(cli_json["recommended_ram_gib"].as_f64().unwrap() > 180.0);

    let app = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0).router();
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/memory/estimate?nodes=154000000&edges=2050000000&avg_props_per_node=0&edge_types_count=1&profile=server")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let http_json: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(http_json, cli_json);

    // Invalid profile returns 400 Bad Request.
    let bad = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/memory/estimate?nodes=100&edges=200&profile=invalid")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
}

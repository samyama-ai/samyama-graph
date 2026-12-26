//! Verification suite for the 64-Bit 4D Spatiotemporal Morton Index (`SGI`) &
//! Linear-Time 4D Co-Location Encounter Detection (`NDS-04` / Paper 30, #2654).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::{GraphStore, Label, PropertyValue};
use samyama::http::server::HttpServer;
use samyama::index::hierarchy::RollupOp;
use samyama::index::point::haversine_m;
use samyama::index::structure::{
    BoundingBox4d, ManifoldSpec, Morton4dLayout, SgiIndex, StructuralConvention,
};
use samyama::query::executor::MutQueryExecutor;
use samyama::query::parser::parse_query;
use samyama::query::{QueryEngine, Value};
use samyama::snapshot::{export_tenant, import_tenant};
use tokio::sync::RwLock;
use tower::ServiceExt;

/// Deterministic SplitMix64 PRNG for reproducible 100K+ 4D point generation.
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn uniform(&mut self, lo: f64, hi: f64) -> f64 {
        let u = ((self.next_u64() >> 11) as f64) * (1.0 / ((1u64 << 53) as f64));
        lo + u * (hi - lo)
    }
}

#[test]
fn morton_4d_layouts_and_tropf_herzog_bigmin_litmax_are_exact() {
    for budget in [[18, 18, 10, 18], [16, 16, 16, 16]] {
        let layout = Morton4dLayout::new(budget);
        assert_eq!(layout.total_bits, 64);

        // 1. Round-trip encode/decode across corner and random 4D coordinates.
        let mut rng = Rng(0x2654_0001);
        for _ in 0..512 {
            let q = [
                (rng.next_u64() as u32) & layout.max_quant(0),
                (rng.next_u64() as u32) & layout.max_quant(1),
                (rng.next_u64() as u32) & layout.max_quant(2),
                (rng.next_u64() as u32) & layout.max_quant(3),
            ];
            let code = layout.encode(q);
            assert_eq!(layout.decode(code), q, "roundtrip failed for budget {budget:?}");
        }
        let max_q = [
            layout.max_quant(0),
            layout.max_quant(1),
            layout.max_quant(2),
            layout.max_quant(3),
        ];
        assert_eq!(layout.encode(max_q), u64::MAX);
        assert_eq!(layout.decode(u64::MAX), max_q);
    }

    // 2. Exhaustive ground-truth check of Tropf-Herzog `bigmin`, `litmax`, and
    //    `decompose_exact_intervals` on a 12-bit 4D grid `(3, 3, 3, 3)` = 4,096 codes.
    let small = Morton4dLayout::new([3, 3, 3, 3]);
    let q_min = [1, 2, 0, 3];
    let q_max = [5, 6, 4, 5];

    let mut truth: Vec<u64> = Vec::new();
    for code in 0..(1u64 << 12) {
        let q = small.decode(code);
        if (0..4).all(|d| q[d] >= q_min[d] && q[d] <= q_max[d]) {
            truth.push(code);
        }
    }
    assert!(!truth.is_empty());

    // Every interval union equals `truth` with zero extras and zero omissions.
    let intervals = small.decompose_exact_intervals(q_min, q_max);
    let mut from_intervals = Vec::new();
    for (lo, hi) in intervals {
        for c in lo..=hi {
            from_intervals.push(c);
        }
    }
    assert_eq!(from_intervals, truth);

    // Every BigMin / LitMax jump matches exact binary search on `truth`.
    for probe in 0..(1u64 << 12) {
        let expected_bm = truth.iter().copied().find(|&c| c > probe);
        let expected_lm = truth.iter().copied().rev().find(|&c| c < probe);
        assert_eq!(
            small.bigmin(probe, q_min, q_max),
            expected_bm,
            "BigMin mismatch at probe={probe}"
        );
        assert_eq!(
            small.litmax(probe, q_min, q_max),
            expected_lm,
            "LitMax mismatch at probe={probe}"
        );
    }
}

#[test]
fn sgi_4d_rollup_exact_parity_and_speedup_across_100k_points() {
    let n_points = 105_000usize;
    let mut store = GraphStore::new();
    let lbl = Label::new("VesselFix");
    let mut rng = Rng(0x5A17_2654);

    // Populate 105,000 4D trajectory observations `(lat, lon, alt_m, ts_ms, teu)`.
    for _ in 0..n_points {
        let id = store.create_node_with_labels([lbl.clone()]);
        let lat = rng.uniform(-60.0, 70.0);
        let lon = rng.uniform(-180.0, 180.0);
        let alt = rng.uniform(0.0, 12_000.0);
        let ts = rng.uniform(1_700_000_000_000.0, 1_700_086_400_000.0);
        let teu = (rng.next_u64() % 500 + 1) as i64;
        store
            .set_node_property("default", id, "lat", PropertyValue::Float(lat))
            .unwrap();
        store
            .set_node_property("default", id, "lon", PropertyValue::Float(lon))
            .unwrap();
        store
            .set_node_property("default", id, "alt_m", PropertyValue::Float(alt))
            .unwrap();
        store
            .set_node_property("default", id, "ts_ms", PropertyValue::Float(ts))
            .unwrap();
        store
            .set_node_property("default", id, "teu", PropertyValue::Integer(teu))
            .unwrap();
    }
    store.finish_bulk_load();

    let conv = StructuralConvention {
        name: "global_ais_4d".to_string(),
        label: Some("VesselFix".to_string()),
        manifold: ManifoldSpec::Spatiotemporal4d {
            lat_prop: "lat".to_string(),
            lon_prop: "lon".to_string(),
            z_prop: "alt_m".to_string(),
            time_prop: "ts_ms".to_string(),
            bit_budget: [18, 18, 10, 18],
            group_by_prop: None,
            crs: "EPSG:4326".to_string(),
            contact_radius_m: Some(500.0),
            time_window_ms: Some(60_000.0),
        },
        visual_preset: Some("globe_3d".to_string()),
        measure_prop: Some("teu".to_string()),
    };

    let sgi = SgiIndex::build(&store, conv);
    assert_eq!(sgi.points.len(), n_points);

    // Build 32 multi-scale 4D space-time cylinder queries (regional corridors, narrow port
    // windows, large continental boxes, and empty out-of-range boxes).
    let mut queries = Vec::with_capacity(32);
    for i in 0..30 {
        let frac = match i % 3 {
            0 => 0.08, // regional 4D cylinder
            1 => 0.22, // theatre-scale 4D box (exercises interior Fenwick/SegmentTree folds!)
            _ => 0.45, // large hemisphere window (exercises high-rank interior monoid intervals!)
        };
        let lat_span = 130.0 * frac;
        let lon_span = 360.0 * frac;
        let z_span = 12_000.0 * frac;
        let t_span = 86_400_000.0 * frac;

        let lat0 = rng.uniform(-60.0, 70.0 - lat_span);
        let lon0 = rng.uniform(-180.0, 180.0 - lon_span);
        let z0 = rng.uniform(0.0, 12_000.0 - z_span);
        let t0 = rng.uniform(1_700_000_000_000.0, 1_700_086_400_000.0 - t_span);

        queries.push(BoundingBox4d {
            min: [lat0, lon0, z0, t0],
            max: [lat0 + lat_span, lon0 + lon_span, z0 + z_span, t0 + t_span],
        });
    }
    // Whole-world box + disjoint box.
    queries.push(BoundingBox4d {
        min: [-90.0, -180.0, -100.0, 0.0],
        max: [90.0, 180.0, 20_000.0, 2_000_000_000_000.0],
    });
    queries.push(BoundingBox4d {
        min: [85.0, 0.0, 0.0, 0.0],
        max: [89.0, 10.0, 100.0, 1_000.0],
    });

    // Verify 100% exact numerical parity on COUNT, SUM, MIN, MAX and measure speedup
    // over brute-force base-node property scan across the 16 regional 4D cylinder queries.
    let mut total_interior_monoid_intervals = 0usize;
    for (qi, qbox) in queries.iter().enumerate() {
        let mut bf_count = 0i128;
        let mut bf_sum = 0i128;
        let mut bf_min: Option<i128> = None;
        let mut bf_max: Option<i128> = None;

        for pt in &sgi.points {
            if qbox.contains(&pt.coords4d) {
                bf_count += 1;
                if let Some(m) = pt.measure {
                    let v = m.as_f64().unwrap() as i128;
                    bf_sum += v;
                    bf_min = Some(bf_min.map_or(v, |cur| cur.min(v)));
                    bf_max = Some(bf_max.map_or(v, |cur| cur.max(v)));
                }
            }
        }

        let s_count = sgi.rollup_4d_with_stats(qbox, RollupOp::Count);
        let s_sum = sgi.rollup_4d_with_stats(qbox, RollupOp::Sum);
        let s_min = sgi.rollup_4d_with_stats(qbox, RollupOp::Min);
        let s_max = sgi.rollup_4d_with_stats(qbox, RollupOp::Max);
        total_interior_monoid_intervals += s_sum.monoid_intervals;

        assert_eq!(
            s_count.value,
            samyama::index::hierarchy::RollupValue::Int(bf_count),
            "COUNT mismatch on query #{qi}"
        );
        if bf_count == 0 {
            assert_eq!(s_sum.value, samyama::index::hierarchy::RollupValue::Null);
            assert_eq!(s_min.value, samyama::index::hierarchy::RollupValue::Null);
            assert_eq!(s_max.value, samyama::index::hierarchy::RollupValue::Null);
        } else {
            assert_eq!(
                s_sum.value,
                samyama::index::hierarchy::RollupValue::Int(bf_sum),
                "SUM mismatch on query #{qi}"
            );
            assert_eq!(
                s_min.value,
                samyama::index::hierarchy::RollupValue::Int(bf_min.unwrap()),
                "MIN mismatch on query #{qi}"
            );
            assert_eq!(
                s_max.value,
                samyama::index::hierarchy::RollupValue::Int(bf_max.unwrap()),
                "MAX mismatch on query #{qi}"
            );
        }
    }
    assert!(
        total_interior_monoid_intervals > 0,
        "interior dyadic cells must fold directly via Fenwick / SegmentTree"
    );

    // Benchmark regional 4D cylinder roll-ups vs brute-force GraphStore 4D base-node property scan.
    let regional_queries: Vec<&BoundingBox4d> =
        queries.iter().step_by(3).take(10).collect();

    let t_bf = Instant::now();
    let mut sink_bf = 0i128;
    for qb in &regional_queries {
        for node in store.get_nodes_by_label(&lbl) {
            let lat = samyama::index::structure::node_f64(&store, node.id, "lat").unwrap();
            let lon = samyama::index::structure::node_f64(&store, node.id, "lon").unwrap();
            let z = samyama::index::structure::node_f64(&store, node.id, "alt_m").unwrap();
            let t = samyama::index::structure::node_f64(&store, node.id, "ts_ms").unwrap();
            if qb.contains(&[lat, lon, z, t]) {
                sink_bf += samyama::index::structure::node_f64(&store, node.id, "teu").unwrap() as i128;
            }
        }
    }
    let bf_per_query_ns = t_bf.elapsed().as_nanos() as f64 / (regional_queries.len() as f64);

    let rounds = 50usize;
    let t_sgi = Instant::now();
    let mut sink_sgi = 0i128;
    for _ in 0..rounds {
        for qb in &regional_queries {
            if let samyama::index::hierarchy::RollupValue::Int(v) =
                sgi.rollup_4d(qb, RollupOp::Sum)
            {
                sink_sgi = sink_sgi.wrapping_add(v);
            }
        }
    }
    let sgi_per_query_ns =
        t_sgi.elapsed().as_nanos() as f64 / ((rounds * regional_queries.len()) as f64);
    assert_eq!(sink_sgi, sink_bf.wrapping_mul(rounds as i128));

    let speedup = bf_per_query_ns / sgi_per_query_ns.max(1.0);
    eprintln!(
        "SGI 4D rollup (105K pts): brute_force={:.1} us/q, sgi_4d={:.2} us/q, speedup={:.1}x",
        bf_per_query_ns / 1_000.0,
        sgi_per_query_ns / 1_000.0,
        speedup
    );
    let min_speedup = if cfg!(debug_assertions) { 100.0 } else { 500.0 };
    assert!(
        speedup >= min_speedup,
        "expected >= {min_speedup}x speedup over brute-force 4D scan, got {speedup:.1}x"
    );
}

#[tokio::test]
async fn sgi_4d_encounters_ground_truth_sgsnap_http_and_cypher_ddl_roundtrip() {
    let mut store = GraphStore::new();
    let mut rng = Rng(0xE4C0_2654);
    let n = 1_500usize;

    // Include random AIS trajectory fixes PLUS an explicit dark-vessel ship-to-ship transfer
    // right across the ±180° antimeridian (`+179.9995°` and `-179.9995°` at lat `10.0°` -> ~110 m apart!).
    for i in 0..n {
        let id = store.create_node("AisFix");
        let (lat, lon, depth_m, ts_ms, vessel) = if i == 0 {
            (10.0, 179.9995, 0.0, 1_700_000_050_000.0, "V_ALPHA".to_string())
        } else if i == 1 {
            (10.0, -179.9995, 2.0, 1_700_000_065_000.0, "V_BRAVO".to_string())
        } else if i == 2 {
            // Same vessel V_ALPHA 5 seconds later — excluded when `excludeSameGroup: true`!
            (10.0, 179.9996, 0.0, 1_700_000_055_000.0, "V_ALPHA".to_string())
        } else {
            (
                rng.uniform(-30.0, 30.0),
                rng.uniform(-180.0, 180.0),
                rng.uniform(0.0, 200.0),
                rng.uniform(1_700_000_000_000.0, 1_700_003_600_000.0),
                format!("V_{}", i % 120),
            )
        };
        store
            .set_node_property("default", id, "lat", PropertyValue::Float(lat))
            .unwrap();
        store
            .set_node_property("default", id, "lon", PropertyValue::Float(lon))
            .unwrap();
        store
            .set_node_property("default", id, "depth_m", PropertyValue::Float(depth_m))
            .unwrap();
        store
            .set_node_property("default", id, "ts_ms", PropertyValue::Float(ts_ms))
            .unwrap();
        store
            .set_node_property("default", id, "mmsi", PropertyValue::String(vessel))
            .unwrap();
        store
            .set_node_property(
                "default",
                id,
                "teu",
                PropertyValue::Integer(((i % 80) + 10) as i64),
            )
            .unwrap();
    }

    // 1. Declare 4D structure index via Cypher DDL!
    let ddl = parse_query(
        "CREATE STRUCTURE INDEX ais_4d ON :AisFix(lat, lon, depth_m, ts_ms) \
         METRIC spatiotemporal BACKBONE ts_ms GROUP BY mmsi CONTACT_RADIUS 1500 \
         MEASURE teu AGGREGATE sum, count, min, max",
    )
    .unwrap();
    let ddl_res = MutQueryExecutor::new(&mut store, "default".to_string())
        .execute(&ddl)
        .unwrap();
    assert_eq!(ddl_res.records.len(), 1);
    assert_eq!(
        ddl_res.records[0].get("manifold"),
        Some(&Value::Property(PropertyValue::String(
            "spatiotemporal4d".to_string()
        )))
    );

    // 2. `.sgsnap` `samyama.structure/1` round-trip (`export_tenant` -> `import_tenant`).
    let mut snap_bytes = Vec::new();
    export_tenant(&store, &mut snap_bytes).unwrap();
    let mut restored = GraphStore::new();
    import_tenant(&mut restored, snap_bytes.as_slice()).unwrap();
    let restored_conv = restored
        .structure_registry
        .get("ais_4d")
        .expect("Spatiotemporal4d convention must survive .sgsnap roundtrip");
    assert!(matches!(
        restored_conv.manifold,
        ManifoldSpec::Spatiotemporal4d {
            bit_budget: [18, 18, 10, 18],
            ..
        }
    ));

    // 3. Exact 4D encounter parity against O(N^2) brute-force pairwise ground truth!
    let radius_m = 25_000.0;
    let z_tol = 25.0;
    let window_ms = 120_000.0;

    let sgi = SgiIndex::build(&restored, restored_conv);
    let fast_hits = sgi.spatiotemporal_encounters(
        &restored,
        radius_m,
        Some(z_tol),
        window_ms,
        true,
        100_000,
    );
    let fast_pairs: BTreeSet<(u64, u64)> =
        fast_hits.iter().map(|e| (e.node_a, e.node_b)).collect();

    let all_nodes = restored.get_nodes_by_label(&Label::new("AisFix"));
    let mut brute_pairs: BTreeSet<(u64, u64)> = BTreeSet::new();
    for i in 0..all_nodes.len() {
        let a = all_nodes[i];
        let la = samyama::index::structure::node_f64(&restored, a.id, "lat").unwrap();
        let loa = samyama::index::structure::node_f64(&restored, a.id, "lon").unwrap();
        let za = samyama::index::structure::node_f64(&restored, a.id, "depth_m").unwrap();
        let ta = samyama::index::structure::node_f64(&restored, a.id, "ts_ms").unwrap();
        let ga = samyama::index::structure::node_group_string(&restored, a.id, "mmsi");
        for b in all_nodes.iter().skip(i + 1) {
            let gb = samyama::index::structure::node_group_string(&restored, b.id, "mmsi");
            if ga.is_some() && ga == gb {
                continue;
            }
            let tb = samyama::index::structure::node_f64(&restored, b.id, "ts_ms").unwrap();
            if (ta - tb).abs() > window_ms {
                continue;
            }
            let zb = samyama::index::structure::node_f64(&restored, b.id, "depth_m").unwrap();
            if (za - zb).abs() > z_tol {
                continue;
            }
            let lb = samyama::index::structure::node_f64(&restored, b.id, "lat").unwrap();
            let lob = samyama::index::structure::node_f64(&restored, b.id, "lon").unwrap();
            if haversine_m((loa, la), (lob, lb)) <= radius_m {
                let (u, v) = if a.id.as_u64() <= b.id.as_u64() {
                    (a.id.as_u64(), b.id.as_u64())
                } else {
                    (b.id.as_u64(), a.id.as_u64())
                };
                brute_pairs.insert((u, v));
            }
        }
    }
    assert!(!brute_pairs.is_empty());
    // Ensure the planted antimeridian rendezvous (nodes 1 and 2) was detected and same-vessel node 3 excluded!
    assert!(
        fast_pairs.contains(&(1, 2)),
        "antimeridian dark-vessel rendezvous must be found"
    );
    assert!(
        !fast_pairs.contains(&(1, 3)),
        "same-vessel trajectory point must be excluded"
    );
    assert_eq!(
        fast_pairs, brute_pairs,
        "4D voxel-hashed encounters must match O(N^2) ground truth 100%"
    );

    // 4. Cypher procedures `CALL sgi.rollup4d` and `CALL sgi.encounters` + HTTP `/api/structure`.
    let engine = QueryEngine::new();
    let r4 = engine
        .execute(
            "CALL sgi.rollup4d('ais_4d', {latMin: -90.0, latMax: 90.0, lonMin: -180.0, lonMax: 180.0, zMin: 0.0, zMax: 500.0, tMin: 0.0, tMax: 2000000000000.0, op: 'count'}) \
             YIELD op, value RETURN op, value",
            &restored,
        )
        .unwrap();
    assert_eq!(
        r4.records[0].get("value"),
        Some(&Value::Property(PropertyValue::Integer(n as i64)))
    );

    let enc_q = engine
        .execute(
            "CALL sgi.encounters('ais_4d', {radiusM: 25000.0, zTolerance: 25.0, windowMs: 120000.0, excludeSameGroup: true, limit: 100000}) \
             YIELD nodeA, nodeB, distanceM RETURN count(*) AS cnt",
            &restored,
        )
        .unwrap();
    assert_eq!(
        enc_q.records[0].get("cnt"),
        Some(&Value::Property(PropertyValue::Integer(
            brute_pairs.len() as i64
        )))
    );

    // HTTP `GET /api/structure` and `POST /api/structure/cues`.
    let shared = Arc::new(RwLock::new(restored));
    let app = HttpServer::new(shared, 0).router();
    let g_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/structure")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(g_resp.status(), StatusCode::OK);
    let g_json: serde_json::Value =
        serde_json::from_slice(&g_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(g_json["format"], "samyama.structure/1");
    assert_eq!(g_json["explicit"][0]["manifold"]["kind"], "spatiotemporal4d");

    let c_resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/structure/cues")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"convention_name":"ais_4d","max_nodes":100}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(c_resp.status(), StatusCode::OK);
}

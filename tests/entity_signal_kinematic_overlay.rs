//! Integration & throughput verification for the Entity Signal & Kinematic
//! Overlay Store (`NDS-03b`, #2646).

use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::{
    GraphStore, KinematicTickInput, Label, PropertyValue, SignalEntity, SignalOverlayStore,
    SignalScalar, SignalTickInput,
};
use samyama::http::server::{read_credentials, HttpServer};
use samyama::protocol::command::CommandHandler;
use samyama::protocol::resp::RespValue;
use samyama::query::{QueryEngine, Value};
use tokio::sync::RwLock;
use tower::ServiceExt;

fn bulk(s: &str) -> RespValue {
    RespValue::BulkString(Some(s.as_bytes().to_vec()))
}

#[test]
fn multithreaded_overlay_exceeds_500k_ticks_per_sec_with_zero_csr_churn() {
    let mut store = GraphStore::new();
    let mut nodes = Vec::with_capacity(64);
    for i in 0..64 {
        let nid = store.create_node_with_labels([Label::new("Station")]);
        store
            .set_node_property("default", nid, "code", PropertyValue::Integer(i))
            .unwrap();
        nodes.push(nid);
    }
    let mut edges = Vec::with_capacity(64);
    for i in 0..64 {
        let eid = store
            .create_edge(nodes[i], nodes[(i + 1) % 64], "CORRIDOR")
            .unwrap();
        edges.push(eid);
    }
    store.finish_bulk_load();

    let epoch_before = store.data_changes();
    let store = Arc::new(store);

    let threads = 16_usize;
    let batches_per_thread = 125_usize;
    let signals_per_batch = 32_usize;
    let kinematics_per_batch = 32_usize;
    let total_ticks = threads * batches_per_thread * (signals_per_batch + kinematics_per_batch);

    let start = Instant::now();
    std::thread::scope(|scope| {
        for tid in 0..threads {
            let store_ref = Arc::clone(&store);
            let edges_ref = &edges;
            let nodes_ref = &nodes;
            scope.spawn(move || {
                let mut sig_batch = Vec::with_capacity(signals_per_batch);
                let mut kin_batch = Vec::with_capacity(kinematics_per_batch);
                for b in 0..batches_per_thread {
                    sig_batch.clear();
                    kin_batch.clear();
                    let base_ts = 1_700_000_000_000_i64 + ((b * 1_000 + tid) as i64);
                    for j in 0..signals_per_batch {
                        let nid = nodes_ref[(tid * 4 + j) % nodes_ref.len()].as_u64();
                        sig_batch.push(SignalTickInput {
                            entity_type: "node".to_string(),
                            entity_id: nid,
                            channel: "delay_sec".to_string(),
                            timestamp_ms: base_ts + (j as i64),
                            value: SignalScalar::Float(12.5 + (j as f64) * 0.25),
                        });
                    }
                    for j in 0..kinematics_per_batch {
                        let vehicle_id = 10_000 + ((tid * 64 + j) as u64);
                        let carrier = edges_ref[(tid + j) % edges_ref.len()].as_u64();
                        let alpha = ((b + j) % 100) as f32 / 100.0;
                        kin_batch.push(KinematicTickInput {
                            entity_id: vehicle_id,
                            carrier_edge_id: carrier,
                            progress_alpha: alpha,
                            velocity: 78.0,
                            heading_deg: 90.0,
                            updated_at_ms: base_ts,
                        });
                    }
                    store_ref
                        .signals
                        .ingest_batch(&sig_batch, &kin_batch)
                        .expect("valid batch");
                }
            });
        }
    });
    let elapsed = start.elapsed().as_secs_f64().max(1e-9);
    let ticks_per_sec = (total_ticks as f64) / elapsed;

    // Topology / MVCC / CSR segments were never mutated once.
    assert_eq!(
        store.data_changes(),
        epoch_before,
        "signal/kinematic overlay must trigger 0 topology/CSR mutations"
    );
    assert_eq!(
        store.signals.total_signal_ticks() + store.signals.total_kinematic_ticks(),
        total_ticks as u64
    );
    assert!(
        ticks_per_sec >= 500_000.0,
        "expected >= 500,000 ticks/sec across 16 workers, observed {:.0} ticks/sec",
        ticks_per_sec
    );
}

#[test]
fn cypher_signal_last_window_within_and_kinematic_functions_compose_with_traversal() {
    let mut store = GraphStore::new();
    let s1 = store.create_node_with_labels([Label::new("Station")]);
    store
        .set_node_property("default", s1, "name", PropertyValue::String("Central".into()))
        .unwrap();
    let s2 = store.create_node_with_labels([Label::new("Station")]);
    store
        .set_node_property("default", s2, "name", PropertyValue::String("Harbor".into()))
        .unwrap();
    let train = store.create_node_with_labels([Label::new("Train")]);
    store
        .set_node_property("default", train, "code", PropertyValue::String("M-101".into()))
        .unwrap();
    let corridor = store.create_edge(s1, s2, "TRACK").unwrap();

    // Recent wall-clock timestamps so `WITHIN duration('PT5M')` evaluates true against `now`.
    let now_ms = chrono::Utc::now().timestamp_millis();
    for (offset_sec, delay, flow) in [
        (-240_i64, 15.0_f64, 100.0_f64),
        (-180, 25.0, 130.0),
        (-120, 35.0, 160.0),
        (-60, 45.0, 190.0),
        (0, 55.0, 220.0),
    ] {
        let ts = now_ms + offset_sec * 1_000;
        store
            .signals
            .record_signal(
                SignalEntity::Node(s1),
                "delay_sec",
                ts,
                SignalScalar::Float(delay),
            )
            .unwrap();
        store
            .signals
            .record_signal(
                SignalEntity::Edge(corridor),
                "flow_rate",
                ts,
                SignalScalar::Float(flow),
            )
            .unwrap();
    }

    // Add an older out-of-window outlier 20 minutes ago to verify PT5M window filtering.
    store
        .signals
        .record_signal(
            SignalEntity::Edge(corridor),
            "flow_rate",
            now_ms - 1_200_000,
            SignalScalar::Float(9_999.0),
        )
        .unwrap();

    // Attach 1D barycentric kinematic coordinate to `train` along `corridor`.
    store
        .signals
        .update_kinematic(train.as_u64(), corridor, 0.625, 82.0, 135.0, now_ms)
        .unwrap();

    let engine = QueryEngine::new();

    // 1. Traversal + signal.last + signal.window (avg, min, max, slope) + WITHIN predicate.
    let res = engine
        .execute(
            "MATCH (a:Station)-[e:TRACK]->(b:Station) \
             WHERE signal.series(a, 'delay_sec') WITHIN duration('PT10M') \
               AND signal.lastTimestamp(a, 'delay_sec') WITHIN duration('PT10M') \
             RETURN a.name AS station, \
                    signal.last(a, 'delay_sec') AS last_delay, \
                    signal.window(e, 'flow_rate', duration('PT5M'), 'avg') AS avg_flow, \
                    signal.window(e, 'flow_rate', duration('PT5M'), 'min') AS min_flow, \
                    signal.window(e, 'flow_rate', duration('PT5M'), 'max') AS max_flow, \
                    signal.window(e, 'flow_rate', duration('PT5M'), 'slope') AS slope_flow",
            &store,
        )
        .unwrap();

    assert_eq!(res.records.len(), 1);
    let rec = &res.records[0];
    assert_eq!(
        rec.get("station"),
        Some(&Value::Property(PropertyValue::String("Central".into())))
    );
    assert_eq!(
        rec.get("last_delay"),
        Some(&Value::Property(PropertyValue::Float(55.0)))
    );
    assert_eq!(
        rec.get("avg_flow"),
        Some(&Value::Property(PropertyValue::Float(160.0)))
    );
    assert_eq!(
        rec.get("min_flow"),
        Some(&Value::Property(PropertyValue::Float(100.0)))
    );
    assert_eq!(
        rec.get("max_flow"),
        Some(&Value::Property(PropertyValue::Float(220.0)))
    );
    // Flow increased linearly by +30 units every 60 seconds => slope = 0.5 units/sec.
    match rec.get("slope_flow") {
        Some(Value::Property(PropertyValue::Float(s))) => {
            assert!((*s - 0.5).abs() < 1e-6, "expected OLS slope 0.5/s, got {s}");
        }
        other => panic!("unexpected slope value: {other:?}"),
    }

    // 2. Kinematic lookup on moving entity node.
    let kres = engine
        .execute(
            "MATCH (t:Train {code: 'M-101'}) \
             RETURN signal.kinematic(t).carrier_edge_id AS edge_id, \
                    signal.kinematic(t).progress_alpha AS alpha, \
                    signal.kinematic(t).velocity AS vel",
            &store,
        )
        .unwrap();
    assert_eq!(kres.records.len(), 1);
    assert_eq!(
        kres.records[0].get("edge_id"),
        Some(&Value::Property(PropertyValue::Integer(
            corridor.as_u64() as i64
        )))
    );
    match kres.records[0].get("alpha") {
        Some(Value::Property(PropertyValue::Float(a))) => {
            assert!((*a - 0.625).abs() < 1e-5, "got alpha={a}");
        }
        other => panic!("unexpected alpha: {other:?}"),
    }

    // 3. Inline `series.avg` on populated `[[ts_ms, value], ...]` series property.
    let s_inline = store.create_node_with_labels([Label::new("Sensor")]);
    store
        .set_node_property(
            "default",
            s_inline,
            "series",
            PropertyValue::Array(vec![
                PropertyValue::Array(vec![
                    PropertyValue::Integer(1_000),
                    PropertyValue::Float(10.0),
                ]),
                PropertyValue::Array(vec![
                    PropertyValue::Integer(2_000),
                    PropertyValue::Float(20.0),
                ]),
                PropertyValue::Array(vec![
                    PropertyValue::Integer(3_000),
                    PropertyValue::Float(30.0),
                ]),
            ]),
        )
        .unwrap();
    let ires = engine
        .execute(
            "MATCH (s:Sensor) RETURN series.avg(s.series, duration('PT10S')) AS avg_v, series.last(s.series) AS last_v",
            &store,
        )
        .unwrap();
    assert_eq!(
        ires.records[0].get("avg_v"),
        Some(&Value::Property(PropertyValue::Float(20.0)))
    );
    assert_eq!(
        ires.records[0].get("last_v"),
        Some(&Value::Property(PropertyValue::Float(30.0)))
    );
}

#[tokio::test]
async fn http_ndjson_json_delta_coalescing_resp_and_checkpoint_roundtrip() {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let nid = {
        let mut g = store.write().await;
        let a = g.create_node_with_labels([Label::new("Port")]);
        let b = g.create_node_with_labels([Label::new("Port")]);
        let _e = g.create_edge(a, b, "SEA_LANE").unwrap();
        a
    };

    // 1. RESP `GRAPH.SIGNAL.ADD` for NODE scalar ticks and KINEMATIC ticks.
    let handler = CommandHandler::new(None);
    let reply = handler
        .handle_command(
            &RespValue::Array(vec![
                bulk("GRAPH.SIGNAL.ADD"),
                bulk("default"),
                bulk("NODE"),
                bulk(&nid.as_u64().to_string()),
                bulk("temperature_c"),
                bulk("1700000001000"),
                bulk("-18.5"),
                bulk("1700000002000"),
                bulk("-18.2"),
            ]),
            &store,
            None,
        )
        .await;
    assert_eq!(reply, RespValue::Integer(2));

    let kreply = handler
        .handle_command(
            &RespValue::Array(vec![
                bulk("GRAPH.SIGNAL.ADD"),
                bulk("default"),
                bulk("KINEMATIC"),
                bulk("9001"),
                bulk("1"),
                bulk("0.25"),
                bulk("19.5"),
                bulk("270.0"),
                bulk("1700000002000"),
            ]),
            &store,
            None,
        )
        .await;
    assert_eq!(kreply, RespValue::Integer(1));

    // 2. HTTP `POST /api/signals/ingest` with NDJSON coalescing repeated updates on vessel 9001.
    let app = HttpServer::new(Arc::clone(&store), 0).router();
    let seq_before = store.read().await.signals.current_sequence();

    let ndjson_payload = [
        r#"{"entity_type":"node","entity_id":1,"channel":"temperature_c","timestamp_ms":1700000003000,"value":-17.9}"#,
        r#"{"entity_id":9001,"carrier_edge_id":1,"progress_alpha":0.40,"velocity":20.0,"heading_deg":271.0,"updated_at_ms":1700000003000}"#,
        r#"{"entity_id":9001,"carrier_edge_id":1,"progress_alpha":0.55,"velocity":20.5,"heading_deg":272.0,"updated_at_ms":1700000004000}"#,
    ]
    .join("\n");

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/signals/ingest")
                .header("content-type", "application/x-ndjson")
                .body(Body::from(ndjson_payload))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body_bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let report: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(report["ingested_signals"], 1);
    assert_eq!(report["ingested_kinematics"], 2);

    // 3. HTTP `GET /api/signals/delta?since_seq=<seq_before>` coalesces vessel 9001 to 1 latest entry.
    let dresp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/api/signals/delta?since_seq={seq_before}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dresp.status(), StatusCode::OK);
    let dbytes = dresp.into_body().collect().await.unwrap().to_bytes();
    let delta: serde_json::Value = serde_json::from_slice(&dbytes).unwrap();
    assert_eq!(delta["signals"].as_array().unwrap().len(), 1);
    assert_eq!(delta["kinematics"].as_array().unwrap().len(), 1);
    let k0 = &delta["kinematics"][0];
    assert_eq!(k0["entity_id"], 9001);
    assert!((k0["progress_alpha"].as_f64().unwrap() - 0.55).abs() < 1e-5);

    // 4. Sampled NDJSON checkpoint export & restore into a fresh SignalOverlayStore.
    let checkpoint = store.read().await.signals.export_checkpoint_ndjson(2);
    let restored = SignalOverlayStore::new();
    let r_rep = restored.ingest_ndjson(&checkpoint).unwrap();
    assert_eq!(r_rep.ingested_signals, 2);
    assert_eq!(r_rep.ingested_kinematics, 1);
    assert_eq!(
        restored
            .last_sample(SignalEntity::Node(nid), "temperature_c")
            .unwrap()
            .value,
        SignalScalar::Float(-17.9)
    );
    assert!(
        (restored.kinematic_state(9001).unwrap().progress_alpha - 0.55).abs() < 1e-5
    );

    // 5. RBAC enforcement: Read-only credential rejected on `/api/signals/ingest`, allowed on `/api/signals/delta`.
    use sha2::{Digest, Sha256};
    let reader_tok = "reader-secret";
    let digest: String = Sha256::digest(reader_tok.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let cred_path =
        std::env::temp_dir().join(format!("samyama-sig-rbac-{}.txt", std::process::id()));
    std::fs::write(&cred_path, format!("reader:{digest}:roles=read\n")).unwrap();
    let creds = read_credentials(&cred_path).unwrap();
    let _ = std::fs::remove_file(&cred_path);

    let secured = HttpServer::new(Arc::clone(&store), 0)
        .with_credentials(creds)
        .router();

    let denied = secured
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/signals/ingest")
                .header("authorization", format!("Bearer {reader_tok}"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"signals":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);

    let allowed = secured
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/signals/delta?since_seq=0")
                .header("authorization", format!("Bearer {reader_tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(allowed.status(), StatusCode::OK);
}

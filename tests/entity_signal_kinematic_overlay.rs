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
    let vessel = store.write().await.create_node_with_labels([Label::new("Vessel")]).as_u64();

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
                bulk(&vessel.to_string()),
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

    // 2. HTTP `POST /api/signals/ingest` with NDJSON coalescing repeated updates on the vessel.
    let app = HttpServer::new(Arc::clone(&store), 0).router();
    let seq_before = store.read().await.signals.current_sequence();

    let ndjson_payload = [
        r#"{"entity_type":"node","entity_id":1,"channel":"temperature_c","timestamp_ms":1700000003000,"value":-17.9}"#,
        &format!(r#"{{"entity_id":{vessel},"carrier_edge_id":1,"progress_alpha":0.40,"velocity":20.0,"heading_deg":271.0,"updated_at_ms":1700000003000}}"#),
        &format!(r#"{{"entity_id":{vessel},"carrier_edge_id":1,"progress_alpha":0.55,"velocity":20.5,"heading_deg":272.0,"updated_at_ms":1700000004000}}"#),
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

    // 3. HTTP `GET /api/signals/delta?since_seq=<seq_before>` coalesces the vessel to 1 latest entry.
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
    assert_eq!(k0["entity_id"], vessel);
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
        (restored.kinematic_state(vessel).unwrap().progress_alpha - 0.55).abs() < 1e-5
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

const CH: &str = "speed";

fn tick(id: u64, ts: i64, v: f64) -> SignalTickInput {
    SignalTickInput {
        entity_type: "node".to_string(),
        entity_id: id,
        channel: CH.to_string(),
        timestamp_ms: ts,
        value: SignalScalar::Float(v),
    }
}

async fn post(app: &axum::Router, content_type: &str, body: String) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/signals/ingest")
                .header("content-type", content_type)
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap_or_default())
}

/// The latest sample is the one with the greatest timestamp, in whatever order
/// the samples came and after the ring has dropped its oldest slots.
#[test]
fn the_latest_sample_is_the_one_with_the_greatest_timestamp() {
    let n = SignalEntity::Node(samyama::graph::NodeId::new(1));
    let last = |s: &SignalOverlayStore| s.last_sample(n, CH).unwrap().timestamp_ms;
    let store = SignalOverlayStore::with_ring_capacity(4);
    for ts in [100, 50, 60] {
        store.record_signal(n, CH, ts, SignalScalar::Integer(ts)).unwrap();
    }
    assert_eq!(last(&store), 100, "50, 60 arrived late and are rising");
    // 100 leaves the ring of four with the next two pushes.
    store.record_signal(n, CH, 70, SignalScalar::Integer(70)).unwrap();
    assert_eq!(last(&store), 100);
    store.record_signal(n, CH, 65, SignalScalar::Integer(65)).unwrap();
    assert_eq!(last(&store), 70);

    // A position fix that arrives late does not move the entity back.
    let e = samyama::graph::EdgeId::new(1);
    store.update_kinematic(9, e, 0.8, 1.0, 0.0, 2_000).unwrap();
    store.update_kinematic(9, e, 0.2, 1.0, 0.0, 1_000).unwrap();
    assert_eq!(store.kinematic_state(9).unwrap().updated_at_ms, 2_000);
}

/// A poller that asks from the last `to_sequence` it was given misses nothing,
/// however the writers interleave.
#[test]
fn polling_deltas_under_concurrent_writers_loses_no_value() {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    const WRITERS: u64 = 8;
    const PER_WRITER: i64 = 20_000;
    let store = SignalOverlayStore::new();
    let done = AtomicBool::new(false);
    let mut seen: HashMap<u64, i64> = HashMap::new();
    std::thread::scope(|scope| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|w| {
                let store = &store;
                scope.spawn(move || {
                    // A new entity every tick: a tick missed once is missed for good.
                    for i in 0..PER_WRITER {
                        let id = w * PER_WRITER as u64 + i as u64;
                        store.ingest_batch(&[tick(id, i, i as f64)], &[]).unwrap();
                    }
                })
            })
            .collect();
        let (store, done, seen) = (&store, &done, &mut seen);
        let poller = scope.spawn(move || {
            let mut since = 0;
            loop {
                let last = done.load(Ordering::Acquire);
                let frame = store.drain_delta_frame(since);
                since = frame.to_sequence;
                for d in frame.signals {
                    seen.insert(d.entity_id, d.timestamp_ms);
                }
                if last {
                    break;
                }
            }
        });
        for w in writers {
            w.join().unwrap();
        }
        done.store(true, Ordering::Release);
        poller.join().unwrap();
    });
    assert_eq!(seen.len() as i64, WRITERS as i64 * PER_WRITER, "ticks were never delivered");
}

/// Ids are reused, so what a deleted node or relationship recorded must go
/// with it, and must come back with it on ROLLBACK.
#[test]
fn a_reused_id_does_not_answer_for_the_entity_deleted_before_it() {
    let mut g = GraphStore::new();
    let a = g.create_node_with_labels([Label::new("S")]);
    let b = g.create_node_with_labels([Label::new("S")]);
    let bus = g.create_node_with_labels([Label::new("Bus")]);
    let e = g.create_edge(a, b, "R").unwrap();
    let flow = SignalEntity::Edge(e);
    g.signals.record_signal(flow, CH, 1, SignalScalar::Integer(1)).unwrap();
    g.signals.record_signal(SignalEntity::Node(bus), CH, 1, SignalScalar::Integer(7)).unwrap();
    g.signals.update_kinematic(bus.as_u64(), e, 0.5, 1.0, 0.0, 1).unwrap();

    g.begin_session_transaction().unwrap();
    g.delete_edge(e).unwrap();
    g.delete_node("default", bus).unwrap();
    g.rollback_session_transaction().unwrap();
    assert!(g.signals.last_sample(flow, CH).is_some(), "ROLLBACK lost a series");
    assert!(g.signals.kinematic_state(bus.as_u64()).is_some(), "ROLLBACK lost a position");

    g.delete_edge(e).unwrap();
    assert!(g.signals.kinematic_state(bus.as_u64()).is_none(), "on a deleted relationship");
    let e2 = g.create_edge(b, a, "R").unwrap();
    assert_eq!(e2, e, "the test needs the id reused");
    assert!(g.signals.last_sample(SignalEntity::Edge(e2), CH).is_none());

    g.delete_node("default", bus).unwrap();
    let next = g.create_node_with_labels([Label::new("Bus")]);
    assert_eq!(next, bus, "the test needs the id reused");
    assert!(g.signals.last_sample(SignalEntity::Node(next), CH).is_none());

    g.signals.record_signal(SignalEntity::Node(a), CH, 1, SignalScalar::Integer(1)).unwrap();
    let before = g.signals.current_sequence();
    g.clear();
    let first = g.create_node_with_labels([Label::new("S")]);
    assert_eq!(first, a);
    assert!(g.signals.last_sample(SignalEntity::Node(first), CH).is_none(), "clear() kept it");
    assert!(g.signals.current_sequence() >= before, "a poller's position went backwards");
}

/// The result cache keys on the data epoch, which a tick does not move.
#[test]
fn a_cached_answer_is_not_served_after_a_new_tick() {
    let mut g = GraphStore::new();
    let n = g.create_node_with_labels([Label::new("S")]);
    let engine = QueryEngine::new();
    let q = "MATCH (s:S) RETURN signal.last(s, 'speed') AS v";
    let plain = "MATCH (s:S) RETURN id(s) AS v";
    let read = |g: &GraphStore| {
        let (batch, _) = engine.execute_cached(q, g).unwrap();
        batch.records[0].get("v").cloned()
    };
    let float = |v: f64| Some(Value::Property(PropertyValue::Float(v)));
    g.signals.record_signal(SignalEntity::Node(n), CH, 1, SignalScalar::Float(1.0)).unwrap();
    assert_eq!(read(&g), float(1.0));
    engine.execute_cached(plain, &g).unwrap();
    g.signals.record_signal(SignalEntity::Node(n), CH, 2, SignalScalar::Float(2.0)).unwrap();
    assert_eq!(read(&g), float(2.0), "the cache answered from before the tick");
    assert!(engine.execute_cached(plain, &g).unwrap().1, "a query that reads no signal lost its entry");
}

/// Both request forms apply the same limits, and a tick for something that is
/// not in the graph is 404 and stores nothing.
#[tokio::test]
async fn both_ingest_forms_apply_the_same_checks() {
    let mut g = GraphStore::new();
    let a = g.create_node_with_labels([Label::new("S")]).as_u64();
    let store = Arc::new(RwLock::new(g));
    let app = HttpServer::new(Arc::clone(&store), 0).router();
    let line = |id: u64, ch: &str, v: &str| {
        format!(r#"{{"entity_id":{id},"channel":"{ch}","timestamp_ms":1,"value":{v}}}"#)
    };
    let kin = |id: u64| {
        format!(r#"{{"entity_id":{id},"carrier_edge_id":77,"progress_alpha":0.5,"updated_at_ms":1}}"#)
    };
    for (signals, kinematics, want) in [
        (vec![line(a, "bad channel!", "1")], vec![], 400),
        (vec![line(a, "c", "1e13")], vec![], 400),
        (vec![line(a, "c", "1"); 10_001], vec![], 400),
        (vec![line(a, "c", "1"), line(4242, "c", "1")], vec![], 404),
        (vec![], vec![kin(a)], 404),
        (vec![], vec![kin(4242)], 404),
    ] {
        let json = format!(
            r#"{{"signals":[{}],"kinematics":[{}]}}"#,
            signals.join(","),
            kinematics.join(",")
        );
        let nd = signals.iter().chain(&kinematics).cloned().collect::<Vec<_>>().join("\n");
        for (ct, body) in [("application/json", json), ("application/x-ndjson", nd)] {
            let shown = body.chars().take(120).collect::<String>();
            let (status, answer) = post(&app, ct, body).await;
            assert_eq!(status.as_u16(), want, "{ct}: {shown} -> {answer}");
        }
    }
    {
        let g = store.read().await;
        assert_eq!(g.signals.total_signal_ticks() + g.signals.total_kinematic_ticks(), 0);
    }
    // `1.0` is an integer to JSON Schema, and to a client with one number type.
    let float_ids = format!(r#"{{"entity_id":{a}.0,"channel":"c","timestamp_ms":5.0,"value":1}}"#);
    for (ct, body) in [
        ("application/json", format!(r#"{{"signals":[{float_ids}]}}"#)),
        ("application/x-ndjson", float_ids.clone()),
        ("application/json", format!(r#"{{"signals":[{}]}}"#, float_ids.replace("5.0", "5.5"))),
        ("application/json", "[]".to_string()),
        ("application/json", format!(r#"{{"signals":[["node",{a},"c",1,1]]}}"#)),
        ("application/x-ndjson", format!(r#"["node",{a},"c",1,1]"#)),
    ] {
        let want = if body.contains("5.0") { 200 } else { 400 };
        let (status, answer) = post(&app, ct, body).await;
        assert_eq!(status.as_u16(), want, "{ct}: {answer}");
    }

    let reply = CommandHandler::new(None)
        .handle_command(
            &RespValue::Array(
                ["GRAPH.SIGNAL.ADD", "default", "NODE", "4242", "c", "1", "1"].map(bulk).to_vec(),
            ),
            &store,
            None,
        )
        .await;
    assert!(matches!(reply, RespValue::Error(_)), "RESP stored a tick for no node: {reply:?}");
}

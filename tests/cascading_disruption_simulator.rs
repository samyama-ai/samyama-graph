//! Verification suite for the Graph-Native Cascading Disruption & Queue-Spillback
//! Simulator (`ALGO-14` / `ALGO-15`, #2648).

use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use samyama::graph::{GraphStore, Label, PropertyValue};
use samyama::http::server::HttpServer;
use samyama::query::executor::MutQueryExecutor;
use samyama::query::parser::parse_query;
use samyama::query::{QueryEngine, Value};
use samyama_graph_algorithms::cascade::{
    simulate_cascade, CascadeConfig, CascadeDisruption, CascadeEdgeSpec, CascadeEntityKind,
    CascadeModel, CascadeNetwork, CascadeState, DisruptionKind,
};
use tokio::sync::RwLock;
use tower::ServiceExt;

#[test]
fn three_physics_models_satisfy_conservation_knockon_and_redistribution_invariants() {
    // 1. Headway knock-on (Metro line E1 -> E2 -> E3 with 30s scheduled headway buffers):
    //    Injecting 120s primary delay on E1 yields:
    //    - E1: 120s delay at onset 0s
    //    - E2: (120 - 30) * (1 + 0.25 * 0.5) = 90 * 1.125 = 101.25s delay at onset 90s (E1 base_cost_sec)
    //    - E3: (101.25 - 30) * 1.125 = 80.15625s delay at onset 180s, causal_path = [1, 2, 3]!
    let metro = CascadeNetwork::from_edges(
        &[10, 20, 30, 40],
        &[
            CascadeEdgeSpec {
                edge_id: 1,
                source_node_id: 10,
                target_node_id: 20,
                base_cost_sec: 90.0,
                capacity_per_hr: 24.0,
                flow_per_hr: 12.0,
                storage_limit: 4.0,
                headway_buffer_sec: 30.0,
            },
            CascadeEdgeSpec {
                edge_id: 2,
                source_node_id: 20,
                target_node_id: 30,
                base_cost_sec: 90.0,
                capacity_per_hr: 24.0,
                flow_per_hr: 12.0,
                storage_limit: 4.0,
                headway_buffer_sec: 30.0,
            },
            CascadeEdgeSpec {
                edge_id: 3,
                source_node_id: 30,
                target_node_id: 40,
                base_cost_sec: 90.0,
                capacity_per_hr: 24.0,
                flow_per_hr: 12.0,
                storage_limit: 4.0,
                headway_buffer_sec: 30.0,
            },
        ],
    );
    let m_preds = simulate_cascade(
        &metro,
        &[CascadeDisruption {
            target_id: 1,
            target_kind: CascadeEntityKind::Edge,
            kind: DisruptionKind::AddedDelaySec,
            value: 120.0,
            start_ms: 0,
            duration_ms: 1_800_000,
        }],
        &CascadeConfig {
            model: CascadeModel::HeadwayKnockon,
            horizons_sec: vec![120, 300],
            ..Default::default()
        },
    );
    // At t=120s, wave has reached E2 (onset 90s) but NOT yet E3 (onset 180s)!
    assert!(m_preds.iter().any(|p| p.entity_id == 2 && p.horizon_sec == 120));
    assert!(!m_preds.iter().any(|p| p.entity_id == 3 && p.horizon_sec == 120));
    let e3_300 = m_preds
        .iter()
        .find(|p| p.entity_id == 3 && p.horizon_sec == 300)
        .expect("knock-on wave reaches E3 by 300s");
    assert!((e3_300.onset_sec - 180.0).abs() < 1e-6);
    assert!((e3_300.predicted_delay_sec - 80.15625).abs() < 1e-4);
    assert_eq!(e3_300.causal_path, vec![1, 2, 3]);

    // 2. Threshold load redistribution (3 parallel power/logistics corridors out of hub 100):
    //    Each carries 800 units/hr with capacity 1000 units/hr (total load = 2400).
    //    Tripping corridor 101 redistributes +400 units/hr onto 102 and +400 units/hr onto 103,
    //    pushing both 102 and 103 to 1200 > 1000 -> secondary cascade tripping all 3!
    let grid = CascadeNetwork::from_edges(
        &[100, 200],
        &[101, 102, 103].map(|eid| CascadeEdgeSpec {
            edge_id: eid,
            source_node_id: 100,
            target_node_id: 200,
            base_cost_sec: 30.0,
            capacity_per_hr: 1000.0,
            flow_per_hr: 800.0,
            storage_limit: 50.0,
            headway_buffer_sec: 0.0,
        }),
    );
    let g_preds = simulate_cascade(
        &grid,
        &[CascadeDisruption {
            target_id: 101,
            target_kind: CascadeEntityKind::Edge,
            kind: DisruptionKind::Closed,
            value: 0.0,
            start_ms: 0,
            duration_ms: 3_600_000,
        }],
        &CascadeConfig {
            model: CascadeModel::ThresholdLoadRedistribution,
            horizons_sec: vec![300],
            ..Default::default()
        },
    );
    for eid in [101, 102, 103] {
        let row = g_preds.iter().find(|p| p.entity_id == eid).expect("tripped");
        assert_eq!(row.state, CascadeState::SpillbackBlocked);
    }
    let p102 = g_preds.iter().find(|p| p.entity_id == 102).unwrap();
    assert_eq!(p102.causal_path, vec![101, 102]);
}

#[test]
fn rollout_1hr_multi_horizon_on_100k_edge_regional_network_runs_under_50ms() {
    // 25,000 junctions x 4 outgoing directed corridors = 100,000 edges (2D regional highway/rail grid).
    let side = 158usize; // 158 * 158 = 24,964 nodes, ~100,000 edges
    let n_nodes = side * side + 36;
    let mut specs = Vec::with_capacity(100_000);
    let mut eid = 1u64;
    for u in 0..n_nodes {
        let targets = [
            (u + 1) % n_nodes,
            (u + side) % n_nodes,
            (u + n_nodes - 1) % n_nodes,
            (u + side + 1) % n_nodes,
        ];
        for t in targets {
            if specs.len() == 100_000 {
                break;
            }
            specs.push(CascadeEdgeSpec {
                edge_id: eid,
                source_node_id: (u + 1) as u64,
                target_node_id: (t + 1) as u64,
                base_cost_sec: 45.0,
                capacity_per_hr: 2400.0,
                flow_per_hr: 1500.0,
                storage_limit: 40.0,
                headway_buffer_sec: 10.0,
            });
            eid += 1;
        }
    }
    assert_eq!(specs.len(), 100_000);
    let net = CascadeNetwork::from_edges(&[], &specs);

    // Inject 4 major simultaneous corridor closures triggering upstream queue spillback across junctions.
    let disruptions: Vec<CascadeDisruption> = [100u64, 25_000, 50_000, 75_000]
        .into_iter()
        .map(|target_id| CascadeDisruption {
            target_id,
            target_kind: CascadeEntityKind::Edge,
            kind: DisruptionKind::Closed,
            value: 0.0,
            start_ms: 0,
            duration_ms: 3_600_000,
        })
        .collect();
    let cfg = CascadeConfig {
        model: CascadeModel::BprSpillback,
        horizons_sec: vec![300, 900, 1800, 3600],
        step_sec: 60.0,
        ..Default::default()
    };

    let t0 = Instant::now();
    let preds = simulate_cascade(&net, &disruptions, &cfg);
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1_000.0;
    eprintln!(
        "100K-edge 1-hr multi-horizon cascade rollout: {:.2} ms ({} impacted horizon rows)",
        elapsed_ms,
        preds.len()
    );

    assert!(
        preds.len() > 20,
        "spillback must propagate beyond the 4 primary closures, got {} rows",
        preds.len()
    );
    let budget_ms = if cfg!(debug_assertions) { 2000.0 } else { 50.0 };
    assert!(
        elapsed_ms < budget_ms,
        "expected < {budget_ms} ms on 100K-edge rollout, took {elapsed_ms:.2} ms"
    );
}

#[tokio::test]
async fn cypher_and_http_stream_mutate_and_write_modes_end_to_end() {
    let mut store = GraphStore::new();
    let a = store.create_node_with_labels([Label::new("Hub")]);
    let b = store.create_node_with_labels([Label::new("Hub")]);
    let c = store.create_node_with_labels([Label::new("Hub")]);
    let e1 = store.create_edge(a, b, "HIGHWAY").unwrap();
    let e2 = store.create_edge(b, c, "HIGHWAY").unwrap();

    for e in [e1, e2] {
        store
            .set_edge_property(e, "capacity", PropertyValue::Float(1800.0))
            .unwrap();
        store
            .set_edge_property(e, "flow", PropertyValue::Float(1200.0))
            .unwrap();
        store
            .set_edge_property(e, "base_cost_sec", PropertyValue::Float(60.0))
            .unwrap();
        store
            .set_edge_property(e, "storage_limit", PropertyValue::Float(30.0))
            .unwrap();
    }

    // Create a named projection for `mode: 'mutate'` verification.
    let proj_q = parse_query(
        "CREATE GRAPH PROJECTION reg_net NODES :Hub RELATIONSHIPS :HIGHWAY WEIGHT base_cost_sec",
    )
    .unwrap();
    MutQueryExecutor::new(&mut store, "default".to_string())
        .execute(&proj_q)
        .unwrap();

    let engine = QueryEngine::new();

    // 1. Stream mode from read-only QueryEngine.
    let stream_q = format!(
        "CALL algo.simulateCascade([{{target: {}, kind: 'closed', duration_ms: 1800000}}], \
         {{model: 'bpr_spillback', horizons_sec: [300, 900]}}) \
         YIELD entity_id, horizon_sec, predicted_delay_sec, state, causal_path \
         RETURN entity_id, horizon_sec, predicted_delay_sec, state, causal_path",
        e2.as_u64()
    );
    let sres = engine.execute(&stream_q, &store).unwrap();
    assert!(sres.records.len() >= 2);
    // By 900s, e1 upstream has spilled back from e2!
    assert!(sres.records.iter().any(|r| {
        r.get("entity_id") == Some(&Value::Property(PropertyValue::Integer(e1.as_u64() as i64)))
    }));

    // 2. Mutate mode writes ephemeral node delay into `reg_net` projection without mutating store edges!
    let mut_q = parse_query(&format!(
        "CALL algo.simulateCascade([{{target: {}, kind: 'closed', duration_ms: 1800000}}], \
         {{mode: 'mutate', graph: 'reg_net', mutateProperty: 'cascade_delay', horizons_sec: [600]}})",
        e2.as_u64()
    ))
    .unwrap();
    MutQueryExecutor::new(&mut store, "default".to_string())
        .execute(&mut_q)
        .unwrap();
    let mutated = store
        .graph_projections
        .node_property("reg_net", "cascade_delay")
        .unwrap();
    assert!(mutated.get(&b.as_u64()).is_some());
    assert!(store.edge_property(e2, "predicted_delay_sec").is_none());

    // 3. HTTP `POST /api/query` in `write` mode persists `predicted_delay_sec` and `cascade_state` onto impacted edges!
    let shared = Arc::new(RwLock::new(store));
    let app = HttpServer::new(Arc::clone(&shared), 0).router();
    let write_cypher = format!(
        "CALL algo.simulateCascade([{{target: {}, kind: 'closed', duration_ms: 1800000}}], \
         {{mode: 'write', writeProperty: 'predicted_delay_sec', horizons_sec: [600]}}) \
         YIELD entity_id, state RETURN entity_id, state",
        e2.as_u64()
    );
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/query")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({ "query": write_cypher }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(!body["records"].as_array().unwrap().is_empty());

    let guard = shared.read().await;
    assert_eq!(
        guard.edge_property(e2, "cascade_state"),
        Some(PropertyValue::String("spillback_blocked".to_string()))
    );
    assert!(matches!(
        guard.edge_property(e2, "predicted_delay_sec"),
        Some(PropertyValue::Float(d)) if d > 100.0
    ));
}

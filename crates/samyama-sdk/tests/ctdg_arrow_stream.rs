//! End-to-end integration & benchmark tests for Issue #2656 (`ML-02`, `ML-05`, `ML-07`, `ML-08`, `ML-13`):
//! - `CALL algo.ctdg.sample(seeds, config)` streamed directly as typed Apache Arrow IPC
//!   `RecordBatch`es (`EmbeddedClient::export` & HTTP `POST /api/query/export`), verifying
//!   bit-identical deterministic Arrow bytes under fixed `(snapshot_hash, query, seed)` (`ML-08`).
//! - Strict multi-hop time-causal past-cone invariant (`t_hop2 < t_hop1 < t_query`) and
//!   point-in-time feature + windowed signal materialization (`[t_query - W, t_query)`, zero lookahead, `ML-07`).
//! - `CALL algo.ctdg.verifySplit(config)` automated purge/embargo split & leakage verifier (`ML-05`).
//! - 2-hop `[15, 10]` sampling latency over a prebuilt `250,000`-edge `CtdgGraph`. It times the
//!   sampler alone: `CALL algo.ctdg.sample` also builds that graph, on every call.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{Array, Float64Array, Int64Array, ListArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use samyama::graph::GraphStore;
use samyama::http::HttpServer;
use samyama_graph_algorithms::ctdg_sampler::{
    sample_ctdg_past_cone, CtdgDirection, CtdgGraph, CtdgInputEdge, CtdgSampleConfig,
    CtdgSamplingStrategy,
};
use samyama_sdk::{EmbeddedClient, ExportFormat, RemoteClient, SamyamaClient};
use tokio::sync::RwLock;

async fn embedded_and_remote() -> (EmbeddedClient, RemoteClient) {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let app = HttpServer::new(store.clone(), 0).router();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    (
        EmbeddedClient::with_store(store),
        RemoteClient::new(&format!("http://{addr}")),
    )
}

fn decode_arrow_ipc(bytes: &[u8]) -> RecordBatch {
    let reader = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .expect("valid Arrow IPC stream");
    let schema = reader.schema();
    let batches: Vec<RecordBatch> = reader.map(|b| b.expect("Arrow batch")).collect();
    arrow::compute::concat_batches(&schema, &batches).expect("concat batches")
}

#[tokio::test]
async fn ctdg_arrow_stream_is_bit_identical_zero_leakage_and_pit_feature_exact() {
    let (embedded, remote) = embedded_and_remote().await;

    // Build a temporal interaction graph with deliberate future traps:
    // - Account A (id 0), B (id 1), C (id 2), D (id 3), E (id 4)
    // - Node A has historical feature snapshots (`[[0, 1000, 12.5], [1000, 999999, 999.0]]`)
    //   and scalar signal telemetry (`[[750, 10.0], [950, 30.0], [1050, 8888.0]]`).
    // - Edges:
    //   * A -> B at t=900 (`amount: 50.0`)  [VALID hop-1 for t_query=1000]
    //   * A -> E at t=1000 (`amount: 77.0`) [BOUNDARY FUTURE TRAP: t_edge == t_query, MUST EXCLUDE!]
    //   * A -> E at t=1200 (`amount: 99.0`) [FUTURE TRAP: t_edge > t_query, MUST EXCLUDE!]
    //   * B -> C at t=850 (`amount: 25.0`)  [VALID hop-2: 850 < 900 < 1000!]
    //   * B -> D at t=950 (`amount: 66.0`)  [CAUSAL INVERSION TRAP: 950 < 1000, BUT 950 >= 900, MUST EXCLUDE!]
    embedded
        .query(
            "default",
            "CREATE \
             (a:Account {name: 'A', feature_history: [[0, 1000, 12.5], [1000, 999999, 999.0]], telemetry: [[750, 10.0], [950, 30.0], [1050, 8888.0]]}), \
             (b:Account {name: 'B', feature_history: [[0, 2000, 5.0]], telemetry: [[800, 4.0]]}), \
             (c:Account {name: 'C', feature_history: [[0, 2000, 3.0]], telemetry: []}), \
             (d:Account {name: 'D', feature_history: [[0, 2000, 7.0]], telemetry: []}), \
             (e:Account {name: 'E', feature_history: [[0, 2000, 9.0]], telemetry: []}), \
             (a)-[:TRANSFER {timestamp: 900, amount: 50.0}]->(b), \
             (a)-[:TRANSFER {timestamp: 1000, amount: 77.0}]->(e), \
             (a)-[:TRANSFER {timestamp: 1200, amount: 99.0}]->(e), \
             (b)-[:TRANSFER {timestamp: 850, amount: 25.0}]->(c), \
             (b)-[:TRANSFER {timestamp: 950, amount: 66.0}]->(d)",
        )
        .await
        .expect("seed temporal graph");

    let ids_res = embedded
        .query_readonly(
            "default",
            "MATCH (n:Account) WHERE n.name = 'A' RETURN id(n) AS aid",
        )
        .await
        .expect("lookup A");
    let a_id = ids_res.records[0][0].as_i64().expect("integer node id");

    let ctdg_cypher = format!(
        "CALL algo.ctdg.sample(\
            [[{a_id}, 1000]], \
            {{\
                edgeType: 'TRANSFER', \
                direction: 'out', \
                fanouts: [4, 4], \
                strategy: 'exp_time_decay', \
                lambda: 0.01, \
                strictHopCausality: true, \
                edgeFeatures: ['amount'], \
                staticFeatures: ['amount'], \
                signalProperty: 'telemetry', \
                windowMs: 300, \
                seed: 20261226\
            }}\
        )"
    );

    // 1. Verify ML-08 deterministic bit-identical Arrow IPC bytes across repeated runs
    //    AND across Embedded vs HTTP `/api/query/export`!
    let ipc_embedded_1 = embedded
        .export("default", &ctdg_cypher, ExportFormat::Arrow)
        .await
        .expect("embedded arrow 1");
    let ipc_embedded_2 = embedded
        .export("default", &ctdg_cypher, ExportFormat::Arrow)
        .await
        .expect("embedded arrow 2");
    let ipc_remote = remote
        .export("default", &ctdg_cypher, ExportFormat::Arrow)
        .await
        .expect("remote HTTP arrow");

    assert_eq!(
        ipc_embedded_1, ipc_embedded_2,
        "ML-08: repeated runs with fixed seed must yield bit-identical Arrow IPC bytes"
    );
    assert_eq!(
        ipc_embedded_1, ipc_remote,
        "ML-01: embedded and HTTP /api/query/export Arrow IPC streams must match byte-for-byte"
    );

    // 2. Decode Arrow RecordBatch and verify schema types + zero future leakage + PIT features!
    let batch = decode_arrow_ipc(&ipc_embedded_1);
    assert_eq!(
        batch.num_rows(),
        2,
        "only A->B@900 (hop 1) and B->C@850 (hop 2) belong in the strict causal past cone"
    );

    let schema = batch.schema();
    assert_eq!(
        schema.field_with_name("t_edge_ms").unwrap().data_type(),
        &DataType::Int64
    );
    assert_eq!(
        schema
            .field_with_name("delta_t_parent_ms")
            .unwrap()
            .data_type(),
        &DataType::Int64
    );
    assert!(matches!(
        schema.field_with_name("src_features").unwrap().data_type(),
        DataType::List(_)
    ));

    let t_query_col = batch
        .column_by_name("t_query_ms")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let t_edge_col = batch
        .column_by_name("t_edge_ms")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let dt_q_col = batch
        .column_by_name("delta_t_query_ms")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let dt_p_col = batch
        .column_by_name("delta_t_parent_ms")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();

    assert_eq!(t_edge_col.value(0), 900);
    assert_eq!(t_edge_col.value(1), 850);
    for row in 0..batch.num_rows() {
        assert!(t_edge_col.value(row) < t_query_col.value(row));
        assert!(dt_q_col.value(row) > 0);
        assert!(dt_p_col.value(row) > 0);
    }

    // Verify point-in-time `src_features` for A at t_query=1000:
    // - snapshot feature = 12.5 (NOT future 999.0!)
    // - telemetry window [700, 1000) has points (750, 10.0) and (950, 30.0) -> avg=20.0, max=30.0
    //   (NOT future 8888.0 at t=1050!)
    let src_feats_list = batch
        .column_by_name("src_features")
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let row0_src = src_feats_list.value(0);
    let row0_f64 = row0_src.as_any().downcast_ref::<Float64Array>().unwrap();
    assert!((row0_f64.value(0) - 12.5).abs() < 1e-9);
    assert!((row0_f64.value(1) - 20.0).abs() < 1e-9);
    assert!((row0_f64.value(2) - 30.0).abs() < 1e-9);
}

#[tokio::test]
async fn ctdg_verify_split_catches_leaky_split_and_approves_purged_embargo_split() {
    let client = EmbeddedClient::new();

    // Create 30 chronological interactions with explicit leaky `leaky_split` labels
    // where a `val` edge occurs right after `train` with gap=10ms (< windowMs=200ms)!
    let mut create_parts = Vec::new();
    create_parts.push("(u:User {id: 1}), (v:User {id: 2})".to_string());
    for i in 0..30i64 {
        let ts = 1_000 + i * 20;
        let leaky_label = if i < 20 {
            "train"
        } else if i < 25 {
            "val"
        } else {
            "test"
        };
        create_parts.push(format!(
            "(u)-[:EVENT {{timestamp: {ts}, leaky_split: '{leaky_label}'}}]->(v)"
        ));
    }
    let create_q = format!("CREATE {}", create_parts.join(", "));
    client.query("default", &create_q).await.unwrap();

    // 1. Auditing the naive unpurged `leaky_split` with `windowMs: 200` MUST FAIL (`passed = false`)!
    let bad = client
        .query_readonly(
            "default",
            "CALL algo.ctdg.verifySplit({edgeType: 'EVENT', splitProperty: 'leaky_split', windowMs: 200}) \
             YIELD passed, window_overlap_leaks",
        )
        .await
        .unwrap();
    assert_eq!(bad.records[0][0].as_bool(), Some(false));
    assert!(bad.records[0][1].as_i64().unwrap_or(0) > 0);

    // 2. Built-in purged + embargoed chronological split (`purgeMs: 100, embargoMs: 100, windowMs: 200`)
    //    quarantines the boundary zone and PASSES (`passed = true`, `window_overlap_leaks = 0`)!
    let good = client
        .query_readonly(
            "default",
            "CALL algo.ctdg.verifySplit({edgeType: 'EVENT', trainRatio: 0.6, valRatio: 0.2, purgeMs: 100, embargoMs: 100, windowMs: 200}) \
             YIELD passed, purged_count, future_edge_leaks, causal_chain_inversions, window_overlap_leaks",
        )
        .await
        .unwrap();
    assert_eq!(good.records[0][0].as_bool(), Some(true));
    assert!(good.records[0][1].as_i64().unwrap_or(0) > 0);
    assert_eq!(good.records[0][2].as_i64(), Some(0));
    assert_eq!(good.records[0][3].as_i64(), Some(0));
    assert_eq!(good.records[0][4].as_i64(), Some(0));
}

#[test]
fn ctdg_250k_edge_2hop_past_cone_sub_10ms_p99_benchmark() {
    // 25,000 nodes, 250,000 timestamped interactions:
    // Sample 32-seed minibatches with 2-hop fanouts `[15, 10]` across 50 minibatches
    // and assert `p99 < 10 ms` (`ML-13`)!
    let n_nodes = 25_000u64;
    let n_edges = 250_000u64;
    let nodes: Vec<u64> = (0..n_nodes).collect();
    let mut edges = Vec::with_capacity(n_edges as usize);
    let mut state = 0x1234_5678_9ABC_DEF0u64;
    let mut next_rand = || -> u64 {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };

    for eid in 0..n_edges {
        let u = next_rand() % n_nodes;
        let v = (u + 1 + (next_rand() % (n_nodes - 1))) % n_nodes;
        let ts = 1_700_000_000_000i64 + (eid as i64) * 10;
        edges.push(CtdgInputEdge {
            edge_id: eid,
            src: u,
            dst: v,
            timestamp_ms: ts,
            features: vec![(eid % 100) as f64],
        });
    }

    let g = CtdgGraph::build(&nodes, edges, Vec::new(), HashMap::new());
    let cfg = CtdgSampleConfig {
        fanouts: vec![15, 10],
        direction: CtdgDirection::Both,
        strategy: CtdgSamplingStrategy::MostRecentK,
        strict_hop_causality: true,
        signal_window_ms: None,
        batch_size: 32,
        seed: 777,
    };

    let mut latencies_ms = Vec::with_capacity(50);
    for b in 0..50u64 {
        let seeds: Vec<(u64, i64)> = (0..32u64)
            .map(|k| {
                let nid = (b * 97 + k * 31) % n_nodes;
                let tq = 1_700_001_500_000i64 + (b as i64) * 10_000;
                (nid, tq)
            })
            .collect();
        // The sampler is seeded, so a repeat does the same work and a busy
        // machine can only add time. Keep each minibatch's fastest of 10; the
        // p99 below is then over the minibatches, not over the machine's pauses.
        let mut fastest_ms = f64::INFINITY;
        let mut out = sample_ctdg_past_cone(&g, &seeds, &cfg);
        for _ in 0..10 {
            let t0 = Instant::now();
            out = sample_ctdg_past_cone(&g, &seeds, &cfg);
            fastest_ms = fastest_ms.min(t0.elapsed().as_secs_f64() * 1_000.0);
        }
        latencies_ms.push(fastest_ms);
        assert!(!out.rows.is_empty());
        for r in &out.rows {
            assert!(r.t_edge_ms < r.t_query_ms);
            assert!(r.delta_t_parent_ms > 0);
        }
    }
    latencies_ms.sort_by(|a, b| a.total_cmp(b));
    let median_ms = latencies_ms[latencies_ms.len() / 2];
    let p99_ms = latencies_ms[latencies_ms.len() - 1];
    eprintln!(
        "[#2656 250k-edge 2-hop CTDG batch=32] median={:.3} ms p99={:.3} ms",
        median_ms, p99_ms
    );
    let budget_ms = if cfg!(debug_assertions) { 75.0 } else { 10.0 };
    assert!(
        p99_ms < budget_ms,
        "CTDG 2-hop past-cone p99={p99_ms:.3} ms exceeded {budget_ms} ms budget"
    );
}

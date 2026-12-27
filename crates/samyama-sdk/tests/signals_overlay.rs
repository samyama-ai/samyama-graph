//! Verify `EmbeddedClient` and `RemoteClient` expose consistent signal &
//! kinematic overlay ingestion and coalesced delta polling (`NDS-03b`, #2646).

use std::sync::Arc;

use samyama::http::HttpServer;
use samyama_sdk::{
    EmbeddedClient, KinematicTickInput, Label, RemoteClient, SamyamaClient, SignalScalar,
    SignalTickInput,
};
use tokio::net::TcpListener;

#[tokio::test]
async fn embedded_and_remote_clients_ingest_signals_and_poll_coalesced_deltas() {
    let embedded = EmbeddedClient::new();
    let (n1, train) = {
        let mut g = embedded.store_write().await;
        let a = g.create_node_with_labels([Label::new("Station")]);
        let b = g.create_node_with_labels([Label::new("Station")]);
        g.create_edge(a, b, "TRACK").unwrap();
        let train = g.create_node_with_labels([Label::new("Train")]);
        (a.as_u64(), train.as_u64())
    };

    let rep = embedded
        .ingest_signals(
            "default",
            &[SignalTickInput {
                entity_type: "node".to_string(),
                entity_id: n1,
                channel: "delay_sec".to_string(),
                timestamp_ms: 1_700_000_000_000,
                value: SignalScalar::Float(24.0),
            }],
            &[KinematicTickInput {
                entity_id: train,
                carrier_edge_id: 1,
                progress_alpha: 0.35,
                velocity: 72.0,
                heading_deg: 180.0,
                updated_at_ms: 1_700_000_000_000,
            }],
        )
        .await
        .unwrap();
    assert_eq!(rep.ingested_signals, 1);
    assert_eq!(rep.ingested_kinematics, 1);

    let delta = embedded.signal_delta("default", 0).await.unwrap();
    assert_eq!(delta.signals.len(), 1);
    assert_eq!(delta.kinematics.len(), 1);

    // Spin up the real HTTP server over the same store and verify RemoteClient parity.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = HttpServer::new(Arc::clone(embedded.store()), addr.port()).router();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let remote = RemoteClient::new(&format!("http://{addr}"));
    let r_rep = remote
        .ingest_signals(
            "default",
            &[SignalTickInput {
                entity_type: "node".to_string(),
                entity_id: n1,
                channel: "delay_sec".to_string(),
                timestamp_ms: 1_700_000_005_000,
                value: SignalScalar::Float(31.5),
            }],
            &[KinematicTickInput {
                entity_id: train,
                carrier_edge_id: 1,
                progress_alpha: 0.70,
                velocity: 75.0,
                heading_deg: 182.0,
                updated_at_ms: 1_700_000_005_000,
            }],
        )
        .await
        .unwrap();
    assert_eq!(r_rep.ingested_signals, 1);
    assert_eq!(r_rep.ingested_kinematics, 1);

    let r_delta = remote.signal_delta("default", rep.sequence).await.unwrap();
    assert_eq!(r_delta.signals.len(), 1);
    assert_eq!(r_delta.signals[0].value, SignalScalar::Float(31.5));
    assert_eq!(r_delta.kinematics.len(), 1);
    assert!((r_delta.kinematics[0].progress_alpha - 0.70).abs() < 1e-5);

    let qr = remote
        .query_readonly(
            "default",
            "MATCH (s:Station) WHERE signal.last(s, 'delay_sec') IS NOT NULL RETURN signal.last(s, 'delay_sec') AS d",
        )
        .await
        .unwrap();
    assert_eq!(qr.records.len(), 1);
    assert_eq!(qr.records[0][0], serde_json::json!(31.5));
}

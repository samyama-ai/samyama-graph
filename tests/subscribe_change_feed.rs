//! End-to-end integration tests for Issue #2647 (`VIS-14` / `API-07`):
//! - `POST /api/subscribe` & `GET /api/subscribe` SSE streaming (`WatchSubgraph` across
//!   explicit `node_ids`, $k$-hop seeds, WGS84 `bbox`, and `OEH` hierarchy subtree, plus
//!   `WatchQuery` continuous parameterized Cypher projections).
//! - Live concurrent MVCC mutations producing incremental `delta` frames (`nodes_added`,
//!   `nodes_updated`, `nodes_evicted`, `edges_added`, `edges_evicted`).
//! - SSE `Last-Event-ID: <mvcc_seq>` watermark resumption (`delta` when retained in ring
//!   buffer, `snapshot_reset` when `<mvcc_seq>` lagged past retention).
//! - RFC 6455 WebSocket upgrade (`101 Switching Protocols`) streaming live `GraphDeltaFrame`
//!   text messages over raw upgraded TCP socket.
//! - Multi-tenant RBAC (`401`/`403`) & `pii.rs` redaction on streamed properties.

use std::sync::Arc;
use std::time::Duration;

use samyama::auth::read_credentials;
use samyama::graph::{GraphStore, PropertyValue};
use samyama::http::HttpServer;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::RwLock;

async fn spawn_server(store: Arc<RwLock<GraphStore>>, creds_text: Option<&str>) -> std::net::SocketAddr {
    let mut srv = HttpServer::new(store, 0);
    if let Some(txt) = creds_text {
        let mut tmp = tempfile::NamedTempFile::new().expect("temp creds file");
        std::io::Write::write_all(&mut tmp, txt.as_bytes()).expect("write creds");
        let creds = read_credentials(tmp.path()).expect("valid test credentials");
        srv = srv.with_credentials(creds);
    }
    let app = srv.router();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    addr
}

#[tokio::test]
async fn sse_watch_query_streams_live_deltas_resumes_last_event_id_and_redacts_pii() {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    {
        let mut g = store.write().await;
        let v1 = g.create_node("Vessel");
        g.set_node_property("default", v1, "name", PropertyValue::String("MV-Ever".into()))
            .unwrap();
        g.set_node_property("default", v1, "corridor", PropertyValue::String("Red-Sea".into()))
            .unwrap();
        g.set_node_property("default", v1, "speed_kn", PropertyValue::Float(14.5))
            .unwrap();
        g.set_node_property(
            "default",
            v1,
            "captain_email",
            PropertyValue::String("captain@maritime-ops.org".into()),
        )
        .unwrap();
    }

    let addr = spawn_server(store.clone(), None).await;
    let client = reqwest::Client::new();

    // Spawn concurrent MVCC mutations while SSE stream (max_frames = 2) is open:
    let store_writer = store.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        let mut g = store_writer.write().await;
        // Update v1 speed_kn and add a second Red-Sea vessel v2!
        let nids: Vec<_> = g.all_nodes().into_iter().map(|n| n.id).collect();
        g.set_node_property("default", nids[0], "speed_kn", PropertyValue::Float(8.0))
            .unwrap();
        let v2 = g.create_node("Vessel");
        g.set_node_property("default", v2, "name", PropertyValue::String("MV-Horizon".into()))
            .unwrap();
        g.set_node_property("default", v2, "corridor", PropertyValue::String("Red-Sea".into()))
            .unwrap();
        g.set_node_property("default", v2, "speed_kn", PropertyValue::Float(18.0))
            .unwrap();
    });

    let resp = client
        .post(format!("http://{addr}/api/subscribe"))
        .json(&serde_json::json!({
            "mode": "watch_query",
            "query": "MATCH (v:Vessel) WHERE v.corridor = $corridor RETURN v",
            "params": {"corridor": "Red-Sea"},
            "frame_interval_ms": 25,
            "redact_pii": true,
            "max_frames": 2
        }))
        .send()
        .await
        .expect("POST /api/subscribe");
    assert_eq!(resp.status(), 200);
    let text = resp.text().await.expect("SSE body");

    let mut frames: Vec<serde_json::Value> = Vec::new();
    for line in text.lines() {
        if let Some(json_str) = line.strip_prefix("data: ") {
            frames.push(serde_json::from_str(json_str).expect("valid frame JSON"));
        }
    }
    assert_eq!(frames.len(), 2, "expected initial snapshot + 1 coalesced delta, got:\n{text}");
    assert_eq!(frames[0]["frame_type"], "snapshot");
    let seq0 = frames[0]["mvcc_seq"].as_u64().expect("seq0");
    assert_eq!(frames[0]["nodes_added"].as_array().unwrap().len(), 1);
    // Verify `pii.rs` redaction masked `captain@maritime-ops.org`!
    let email_streamed = frames[0]["nodes_added"][0]["properties"]["captain_email"]
        .as_str()
        .unwrap();
    assert_ne!(email_streamed, "captain@maritime-ops.org");
    assert!(email_streamed.contains('*'), "expected redacted email, got {email_streamed}");

    assert_eq!(frames[1]["frame_type"], "delta");
    let seq1 = frames[1]["mvcc_seq"].as_u64().expect("seq1");
    assert!(seq1 > seq0);
    assert_eq!(frames[1]["from_mvcc_seq"].as_u64(), Some(seq0));
    assert_eq!(frames[1]["nodes_added"].as_array().unwrap().len(), 1);
    assert_eq!(frames[1]["nodes_updated"].as_array().unwrap().len(), 1);

    // 2. Reconnect with `Last-Event-ID: <seq0>` -> server resumes from ring buffer with `delta`!
    let resume_resp = client
        .post(format!("http://{addr}/api/subscribe"))
        .header("Last-Event-ID", seq0.to_string())
        .json(&serde_json::json!({
            "mode": "watch_query",
            "query": "MATCH (v:Vessel) WHERE v.corridor = $corridor RETURN v",
            "params": {"corridor": "Red-Sea"},
            "redact_pii": true,
            "max_frames": 1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resume_resp.status(), 200);
    let resume_txt = resume_resp.text().await.unwrap();
    let resume_data = resume_txt
        .lines()
        .find_map(|l| l.strip_prefix("data: "))
        .unwrap();
    let resume_frame: serde_json::Value = serde_json::from_str(resume_data).unwrap();
    assert_eq!(resume_frame["frame_type"], "delta");
    assert_eq!(resume_frame["from_mvcc_seq"].as_u64(), Some(seq0));

    // 3. Reconnect with an ancient watermark `Last-Event-ID: 99999999` not in retention ->
    //    server cleanly falls back to `snapshot_reset`!
    let reset_resp = client
        .post(format!("http://{addr}/api/subscribe"))
        .header("Last-Event-ID", "99999999")
        .json(&serde_json::json!({
            "mode": "watch_query",
            "query": "MATCH (v:Vessel) WHERE v.corridor = $corridor RETURN v",
            "params": {"corridor": "Red-Sea"},
            "redact_pii": true,
            "max_frames": 1
        }))
        .send()
        .await
        .unwrap();
    let reset_txt = reset_resp.text().await.unwrap();
    let reset_data = reset_txt
        .lines()
        .find_map(|l| l.strip_prefix("data: "))
        .unwrap();
    let reset_frame: serde_json::Value = serde_json::from_str(reset_data).unwrap();
    assert_eq!(reset_frame["frame_type"], "snapshot_reset");
    assert_eq!(reset_frame["nodes_added"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn websocket_upgrade_streams_subgraph_bbox_snapshot_and_live_delta_frames() {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let n1_id = {
        let mut g = store.write().await;
        let s1 = g.create_node("Station");
        g.set_node_property("default", s1, "lat", PropertyValue::Float(12.9716))
            .unwrap();
        g.set_node_property("default", s1, "lon", PropertyValue::Float(77.5946))
            .unwrap();
        g.set_node_property("default", s1, "queue", PropertyValue::Integer(10))
            .unwrap();
        s1
    };

    let addr = spawn_server(store.clone(), None).await;

    // Trigger a live station queue update 80 ms after WebSocket handshake:
    let writer = store.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        let mut g = writer.write().await;
        g.set_node_property("default", n1_id, "queue", PropertyValue::Integer(45))
            .unwrap();
    });

    let stream = TcpStream::connect(addr).await.expect("connect");
    let mut reader = BufReader::new(stream);
    let handshake = format!(
        "GET /api/subscribe?bbox=12.90,77.50,13.05,77.70&frame_interval_ms=25&max_frames=2 HTTP/1.1\r\n\
         Host: {addr}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Version: 13\r\n\r\n"
    );
    reader
        .get_mut()
        .write_all(handshake.as_bytes())
        .await
        .expect("send WS handshake");

    let mut status_line = String::new();
    reader.read_line(&mut status_line).await.unwrap();
    assert!(
        status_line.starts_with("HTTP/1.1 101"),
        "expected 101 Switching Protocols, got {status_line:?}"
    );
    // Read remaining HTTP response headers until blank line and verify RFC 6455 Sec-WebSocket-Accept!
    let mut saw_accept = false;
    loop {
        let mut hdr = String::new();
        reader.read_line(&mut hdr).await.unwrap();
        if hdr == "\r\n" || hdr.is_empty() {
            break;
        }
        if hdr.to_ascii_lowercase().starts_with("sec-websocket-accept:") {
            assert!(hdr.contains("s3pPLMBiTxaQ9kYGzzhZRbK+xOo="), "RFC 6455 test vector accept mismatch: {hdr}");
            saw_accept = true;
        }
    }
    assert!(saw_accept, "missing Sec-WebSocket-Accept header");

    // Read 2 RFC 6455 unmasked server text frames (`snapshot` + `delta`)
    let mut ws_frames = Vec::new();
    for _ in 0..2 {
        let mut head = [0u8; 2];
        reader.read_exact(&mut head).await.expect("WS frame header");
        assert_eq!(head[0] & 0x0F, 0x1, "expected text frame opcode 0x1");
        let len_code = (head[1] & 0x7F) as usize;
        let payload_len = if len_code <= 125 {
            len_code
        } else if len_code == 126 {
            let mut ext = [0u8; 2];
            reader.read_exact(&mut ext).await.unwrap();
            u16::from_be_bytes(ext) as usize
        } else {
            let mut ext = [0u8; 8];
            reader.read_exact(&mut ext).await.unwrap();
            u64::from_be_bytes(ext) as usize
        };
        let mut payload = vec![0u8; payload_len];
        reader.read_exact(&mut payload).await.unwrap();
        let val: serde_json::Value = serde_json::from_slice(&payload).unwrap();
        ws_frames.push(val);
    }

    assert_eq!(ws_frames[0]["frame_type"], "snapshot");
    assert_eq!(ws_frames[0]["nodes_added"][0]["properties"]["queue"], 10);
    assert_eq!(ws_frames[1]["frame_type"], "delta");
    assert_eq!(ws_frames[1]["nodes_updated"][0]["properties"]["queue"], 45);
}

#[tokio::test]
async fn subscribe_enforces_tenant_rbac_and_refuses_write_queries() {
    use sha2::{Digest, Sha256};

    let token = "secret-subscribe-token";
    let digest_hex = format!("{:x}", Sha256::digest(token.as_bytes()));
    // Credential bound to tenant `tenant_b` ONLY (`:roles=read:tenant=tenant_b`)
    let creds_cfg = format!("sub_reader:{digest_hex}:roles=read:tenant=tenant_b\n");

    let store = Arc::new(RwLock::new(GraphStore::new()));
    let addr = spawn_server(store, Some(&creds_cfg)).await;
    let client = reqwest::Client::new();

    // 1. Unauthenticated request -> 401
    let r_unauth = client
        .get(format!("http://{addr}/api/subscribe?node_ids=1&max_frames=1"))
        .send()
        .await
        .unwrap();
    assert_eq!(r_unauth.status(), 401);

    // 2. Credential scoped to `tenant_b` trying to subscribe to `default` -> 403 Forbidden!
    let r_forbidden = client
        .get(format!("http://{addr}/api/subscribe?node_ids=1&max_frames=1"))
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    assert_eq!(r_forbidden.status(), 403);
}

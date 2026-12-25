//! Integration & Jepsen-style fault-injection suite for multi-node Raft HA cluster
//! (`REL-07` `#1625`, `REL-02` `#1652`).
//!
//! Covers:
//! 1. 3-node TCP Raft leader election, `CALL dbms.cluster.overview()`, `GET /api/cluster/status`,
//!    and concurrent multi-client writes across leader & followers (`0` lost updates).
//! 2. Leader crash failover (`0` acknowledged-write loss, quorum continuation on 2/3 survivors).
//! 3. Network partition (`[old_leader] | [f1, f2]`) + `±5 min` (`±300,000 ms`) clock skew +
//!    disk stall via `POST /api/cluster/fault`, minority write refusal (`503`), and partition heal
//!    with full state-machine catch-up.
//! 4. End-to-end 3-process `samyama` CLI cluster (`--node-id`, `--raft-addr`, `--peer`) with
//!    `SIGKILL` leader failover.

use std::collections::{BTreeMap, BTreeSet};
use std::net::TcpListener as StdTcpListener;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::RwLock;
use tower::ServiceExt;

use samyama::graph::GraphStore;
use samyama::http::HttpServer;
use samyama::persistence::PersistenceManager;
use samyama::raft::runtime::{parse_cluster_cli_args, RaftRuntimeOptions, TcpRaftRuntime};
use samyama::raft::RaftNodeId;

fn reserve_free_ports(count: usize) -> Vec<u16> {
    let mut listeners = Vec::with_capacity(count);
    let mut ports = Vec::with_capacity(count);
    for _ in 0..count {
        let l = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        ports.push(l.local_addr().expect("local_addr").port());
        listeners.push(l);
    }
    drop(listeners);
    ports
}

struct InProcessNode {
    id: RaftNodeId,
    store: Arc<RwLock<GraphStore>>,
    raft: Arc<TcpRaftRuntime>,
    router: Router,
    _dir: tempfile::TempDir,
}

impl Drop for InProcessNode {
    fn drop(&mut self) {
        self.raft.shutdown();
    }
}

async fn start_in_process_three_node_cluster() -> Vec<InProcessNode> {
    let ports = reserve_free_ports(3);
    let mut members = BTreeMap::new();
    for (idx, &port) in ports.iter().enumerate() {
        members.insert((idx as u64) + 1, format!("127.0.0.1:{port}"));
    }

    let mut nodes = Vec::with_capacity(3);
    for id in 1..=3u64 {
        let dir = tempfile::tempdir().expect("tempdir");
        let pm = Arc::new(
            PersistenceManager::new(dir.path().to_str().expect("utf8 path"))
                .expect("open PersistenceManager"),
        );
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let addr = members[&id].clone();
        let mut opts = RaftRuntimeOptions::new(
            "test-ha-cluster",
            id,
            addr,
            members.clone(),
            Some(dir.path().to_path_buf()),
        );
        opts.heartbeat_interval = Duration::from_millis(80);
        opts.election_timeout_base = Duration::from_millis(260);

        let raft = TcpRaftRuntime::start(opts, Arc::clone(&store), Some(Arc::clone(&pm)))
            .await
            .expect("start TcpRaftRuntime");
        let router = HttpServer::new(Arc::clone(&store), 0)
            .with_persistence(pm)
            .with_raft_runtime(Arc::clone(&raft))
            .router();

        nodes.push(InProcessNode {
            id,
            store,
            raft,
            router,
            _dir: dir,
        });
    }
    nodes
}

async fn router_post_json(router: &Router, uri: &str, body: Value) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).expect("json bytes")))
        .expect("build request");
    let resp = router.clone().oneshot(req).await.expect("oneshot response");
    let status = resp.status();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .expect("collect body")
        .to_bytes();
    let parsed = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes) }));
    (status, parsed)
}

async fn router_get_json(router: &Router, uri: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .expect("build request");
    let resp = router.clone().oneshot(req).await.expect("oneshot response");
    let status = resp.status();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .expect("collect body")
        .to_bytes();
    let parsed = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes) }));
    (status, parsed)
}

async fn wait_for_single_leader(nodes: &[InProcessNode], indices: &[usize], timeout: Duration) -> RaftNodeId {
    let deadline = Instant::now() + timeout;
    loop {
        let mut leaders = BTreeSet::new();
        let mut all_know_leader = true;
        for &idx in indices {
            let snap = nodes[idx].raft.status_snapshot();
            if snap.role == "LEADER" {
                leaders.insert(snap.node_id);
            }
            if snap.leader_id.is_none() {
                all_know_leader = false;
            }
        }
        if leaders.len() == 1 && all_know_leader {
            return *leaders.iter().next().expect("single leader");
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for single elected leader across {indices:?}; snapshots: {:?}",
            indices
                .iter()
                .map(|&i| nodes[i].raft.status_snapshot())
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[test]
fn cli_cluster_flag_parser_handles_repeatable_and_csv_peers() {
    let argv = vec![
        "samyama".to_string(),
        "--node-id".to_string(),
        "2".to_string(),
        "--raft-addr".to_string(),
        "127.0.0.1:17002".to_string(),
        "--cluster-name".to_string(),
        "prod-ha".to_string(),
        "--peer".to_string(),
        "1=127.0.0.1:17001".to_string(),
        "--peers".to_string(),
        "2=127.0.0.1:17002,3=127.0.0.1:17003".to_string(),
    ];
    let opts = parse_cluster_cli_args(&argv, Some("/tmp/samyama-raft-test"))
        .expect("valid flags")
        .expect("cluster options enabled");
    assert_eq!(opts.cluster_name, "prod-ha");
    assert_eq!(opts.node_id, 2);
    assert_eq!(opts.listen_addr, "127.0.0.1:17002");
    assert_eq!(opts.members.len(), 3);

    let standalone = vec!["samyama".to_string(), "--ephemeral".to_string()];
    assert!(
        parse_cluster_cli_args(&standalone, None)
            .expect("standalone ok")
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_cluster_elects_leader_replicates_concurrent_writes_and_serves_overview() {
    let nodes = start_in_process_three_node_cluster().await;
    let leader_id = wait_for_single_leader(&nodes, &[0, 1, 2], Duration::from_secs(10)).await;
    assert!((1..=3).contains(&leader_id));

    // Verify `GET /api/cluster/status` and `CALL dbms.cluster.overview()` on every node.
    for node in &nodes {
        let (st, status_json) = router_get_json(&node.router, "/api/cluster/status").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(status_json["leader_id"], json!(leader_id));
        assert_eq!(status_json["members"].as_array().map(Vec::len), Some(3));

        let (qst, overview_json) = router_post_json(
            &node.router,
            "/api/query",
            json!({ "query": "CALL dbms.cluster.overview()" }),
        )
        .await;
        assert_eq!(qst, StatusCode::OK, "overview failed: {overview_json}");
        assert_eq!(
            overview_json["columns"],
            json!(["id", "address", "role", "leader", "term", "commit_index", "healthy"])
        );
        let rows = overview_json["records"].as_array().expect("records array");
        assert_eq!(rows.len(), 3);

        let (yst, yielded_json) = router_post_json(
            &node.router,
            "/api/query",
            json!({ "query": "CALL dbms.cluster.overview() YIELD id, role AS member_role, leader" }),
        )
        .await;
        assert_eq!(yst, StatusCode::OK);
        assert_eq!(yielded_json["columns"], json!(["id", "member_role", "leader"]));
        assert_eq!(yielded_json["records"].as_array().map(Vec::len), Some(3));
    }

    // 24 concurrent clients writing across ALL 3 nodes (leader + followers via ForwardWrite):
    // each client creates a distinct `:Txn {seq}` node AND atomically increments a shared counter.
    let routers: Vec<Router> = nodes.iter().map(|n| n.router.clone()).collect();
    let mut handles = Vec::with_capacity(24);
    for seq in 0..24i64 {
        let r = routers[(seq as usize) % 3].clone();
        handles.push(tokio::spawn(async move {
            let (s1, b1) = router_post_json(
                &r,
                "/api/query",
                json!({
                    "query": format!("CREATE (t:Txn {{seq: {seq}}}) RETURN t.seq AS seq")
                }),
            )
            .await;
            assert_eq!(s1, StatusCode::OK, "CREATE failed for seq={seq}: {b1}");
            assert_eq!(b1["records"][0][0], json!(seq));

            let (s2, b2) = router_post_json(
                &r,
                "/api/query",
                json!({
                    "query": "MERGE (c:Counter {k: 'hits'}) ON CREATE SET c.n = 1 ON MATCH SET c.n = c.n + 1 RETURN c.n AS n"
                }),
            )
            .await;
            assert_eq!(s2, StatusCode::OK, "MERGE increment failed for seq={seq}: {b2}");
            b2["records"][0][0].as_i64().expect("integer counter value")
        }));
    }

    let mut observed_counters = BTreeSet::new();
    for h in handles {
        let val = h.await.expect("client task join");
        observed_counters.insert(val);
    }
    // Every increment 1..=24 must be uniquely observed — zero lost updates!
    let expected: BTreeSet<i64> = (1..=24).collect();
    assert_eq!(observed_counters, expected, "concurrent increments lost or duplicated an update");

    // Allow final commit heartbeat to settle on all followers and verify identical state on all 3 stores.
    let settle_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < settle_deadline {
        if nodes.iter().all(|n| n.raft.status_snapshot().last_applied >= 48) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    for node in &nodes {
        let (st, res) = router_post_json(
            &node.router,
            "/api/query",
            json!({ "query": "MATCH (t:Txn) RETURN count(t) AS cnt" }),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(res["records"][0][0], json!(24), "node {} missing Txn rows", node.id);

        let (cst, cres) = router_post_json(
            &node.router,
            "/api/query",
            json!({ "query": "MATCH (c:Counter {k: 'hits'}) RETURN c.n AS n" }),
        )
        .await;
        assert_eq!(cst, StatusCode::OK);
        assert_eq!(cres["records"][0][0], json!(24), "node {} counter mismatch", node.id);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_crash_elects_new_leader_with_zero_acknowledged_write_loss() {
    let nodes = start_in_process_three_node_cluster().await;
    let initial_leader = wait_for_single_leader(&nodes, &[0, 1, 2], Duration::from_secs(10)).await;
    let leader_idx = (initial_leader - 1) as usize;
    let survivors: Vec<usize> = (0..3).filter(|&i| i != leader_idx).collect();

    // Commit 15 acknowledged writes before crashing the leader.
    for seq in 1..=15i64 {
        let (st, body) = router_post_json(
            &nodes[leader_idx].router,
            "/api/query",
            json!({ "query": format!("CREATE (:Acked {{seq: {seq}}})") }),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "pre-crash write {seq} failed: {body}");
    }

    // Kill the active leader and verify automatic leader failover among the 2 surviving followers.
    nodes[leader_idx].raft.shutdown();
    let new_leader = wait_for_single_leader(&nodes, &survivors, Duration::from_secs(10)).await;
    assert_ne!(new_leader, initial_leader, "surviving quorum must elect a new leader");

    // Commit 10 post-failover writes routed through either surviving node.
    for seq in 16..=25i64 {
        let target_idx = survivors[(seq as usize) % survivors.len()];
        let (st, body) = router_post_json(
            &nodes[target_idx].router,
            "/api/query",
            json!({ "query": format!("CREATE (:Acked {{seq: {seq}}})") }),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "post-failover write {seq} failed: {body}");
    }

    // Wait for both survivors to apply all 25 entries and verify zero lost acknowledged writes.
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if survivors
            .iter()
            .all(|&i| nodes[i].raft.status_snapshot().last_applied >= 25)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    for &idx in &survivors {
        let (st, res) = router_post_json(
            &nodes[idx].router,
            "/api/query",
            json!({ "query": "MATCH (a:Acked) RETURN count(a) AS cnt, min(a.seq) AS lo, max(a.seq) AS hi" }),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(res["records"][0], json!([25, 1, 25]));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn network_partition_clock_skew_and_disk_stall_preserve_linearizability() {
    let nodes = start_in_process_three_node_cluster().await;
    let old_leader = wait_for_single_leader(&nodes, &[0, 1, 2], Duration::from_secs(10)).await;
    let old_idx = (old_leader - 1) as usize;
    let majority: Vec<usize> = (0..3).filter(|&i| i != old_idx).collect();

    // Seed 5 writes prior to partition.
    for seq in 1..=5i64 {
        let (st, _) = router_post_json(
            &nodes[old_idx].router,
            "/api/query",
            json!({ "query": format!("CREATE (:JepsenLog {{seq: {seq}}})") }),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }

    // Partition `[old_leader] | [f1, f2]` AND inject ±5 minute (±300_000 ms) clock skew
    // + disk stall across the majority partition via `POST /api/cluster/fault`.
    let majority_ids: Vec<u64> = majority.iter().map(|&i| nodes[i].id).collect();
    let (fst0, _) = router_post_json(
        &nodes[old_idx].router,
        "/api/cluster/fault",
        json!({
            "isolate_all": true,
            "isolated_peers": majority_ids,
            "clock_skew_ms": 0,
            "disk_stall_ms": 0,
        }),
    )
    .await;
    assert_eq!(fst0, StatusCode::OK);

    for (k, &m_idx) in majority.iter().enumerate() {
        let skew_ms: i64 = if k == 0 { 300_000 } else { -300_000 };
        let stall_ms: u64 = if k == 0 { 20 } else { 5 };
        let (fst, fbody) = router_post_json(
            &nodes[m_idx].router,
            "/api/cluster/fault",
            json!({
                "isolate_all": false,
                "isolated_peers": [old_leader],
                "clock_skew_ms": skew_ms,
                "disk_stall_ms": stall_ms,
            }),
        )
        .await;
        assert_eq!(fst, StatusCode::OK, "fault injection failed: {fbody}");
        assert_eq!(fbody["faults"]["clock_skew_ms"], json!(skew_ms));
    }

    // Minority partition `[old_leader]` MUST refuse writes with 503 Service Unavailable
    // and never expose uncommitted split-brain state!
    let (min_status, min_body) = router_post_json(
        &nodes[old_idx].router,
        "/api/query",
        json!({ "query": "CREATE (:JepsenLog {seq: 9999})" }),
    )
    .await;
    assert_eq!(
        min_status,
        StatusCode::SERVICE_UNAVAILABLE,
        "isolated minority leader must refuse writes with 503, got {min_status}: {min_body}"
    );

    // Majority partition `[f1, f2]` must elect a new leader despite ±5 min clock skew & disk stall.
    let maj_leader = wait_for_single_leader(&nodes, &majority, Duration::from_secs(10)).await;
    assert_ne!(maj_leader, old_leader);

    // Commit 10 writes on the majority partition while ±5 min clock skew + disk stall are active.
    for seq in 6..=15i64 {
        let target_idx = majority[(seq as usize) % majority.len()];
        let (st, body) = router_post_json(
            &nodes[target_idx].router,
            "/api/query",
            json!({ "query": format!("CREATE (:JepsenLog {{seq: {seq}}})") }),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "majority write {seq} under clock skew failed: {body}");
    }

    // Verify minority node never committed `seq: 9999`.
    {
        let guard = nodes[old_idx].store.read().await;
        assert_eq!(guard.node_count(), 5, "isolated minority node must not commit unacknowledged write");
    }

    // Heal all partitions, clock skews, and disk stalls across all 3 nodes.
    for node in &nodes {
        let (hst, _) = router_post_json(&node.router, "/api/cluster/fault", json!({})).await;
        assert_eq!(hst, StatusCode::OK);
    }

    // Commit one post-heal write and verify full cluster convergence across all 3 nodes (16 total rows, 0 split-brain rows).
    let maj_leader_idx = (maj_leader - 1) as usize;
    let (pst, pbody) = router_post_json(
        &nodes[maj_leader_idx].router,
        "/api/query",
        json!({ "query": "CREATE (:JepsenLog {seq: 16})" }),
    )
    .await;
    assert_eq!(pst, StatusCode::OK, "post-heal write failed: {pbody}");

    let converge_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < converge_deadline {
        if nodes.iter().all(|n| n.raft.status_snapshot().last_applied >= 16) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    for node in &nodes {
        let snap = node.raft.status_snapshot();
        assert_eq!(snap.last_applied, 16, "node {} failed to catch up after partition heal", node.id);
        let (st, res) = router_post_json(
            &node.router,
            "/api/query",
            json!({
                "query": "MATCH (j:JepsenLog) RETURN count(j) AS cnt, min(j.seq) AS lo, max(j.seq) AS hi"
            }),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            res["records"][0],
            json!([16, 1, 16]),
            "node {} diverged after partition heal",
            node.id
        );
    }
}

struct SubprocessGuard {
    id: u64,
    http_port: u16,
    child: Option<Child>,
}

impl SubprocessGuard {
    fn kill_now(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

impl Drop for SubprocessGuard {
    fn drop(&mut self) {
        self.kill_now();
    }
}

async fn raw_http_json(port: u16, method: &str, path: &str, body: Option<&str>) -> Result<(u16, Value), String> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .map_err(|e| e.to_string())?;
    let payload = body.unwrap_or("");
    let req = if method == "GET" {
        format!(
            "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
        )
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
            payload.len()
        )
    };
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    let mut buf = Vec::new();
    stream
        .read_to_end(&mut buf)
        .await
        .map_err(|e| e.to_string())?;
    let raw = String::from_utf8_lossy(&buf);
    let (head, rest) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| "malformed HTTP response".to_string())?;
    let status_line = head.lines().next().unwrap_or("");
    let code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("bad status line: {status_line}"))?;
    let json_val: Value = serde_json::from_str(rest.trim())
        .unwrap_or_else(|_| json!({ "raw": rest.trim() }));
    Ok((code, json_val))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_subprocess_three_node_cluster_survives_sigkill_leader_failover() {
    let bin = env!("CARGO_BIN_EXE_samyama");
    let ports = reserve_free_ports(9);
    let raft_ports = [ports[0], ports[1], ports[2]];
    let resp_ports = [ports[3], ports[4], ports[5]];
    let http_ports = [ports[6], ports[7], ports[8]];

    let peer_args = [
        format!("1=127.0.0.1:{}", raft_ports[0]),
        format!("2=127.0.0.1:{}", raft_ports[1]),
        format!("3=127.0.0.1:{}", raft_ports[2]),
    ];

    let mut procs = Vec::with_capacity(3);
    for i in 0..3 {
        let id = (i as u64) + 1;
        let child = Command::new(bin)
            .arg("--ephemeral")
            .arg("--node-id")
            .arg(id.to_string())
            .arg("--raft-addr")
            .arg(format!("127.0.0.1:{}", raft_ports[i]))
            .arg("--peer")
            .arg(&peer_args[0])
            .arg("--peer")
            .arg(&peer_args[1])
            .arg("--peer")
            .arg(&peer_args[2])
            .arg("--port")
            .arg(resp_ports[i].to_string())
            .arg("--http-port")
            .arg(http_ports[i].to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn samyama cluster node");
        procs.push(SubprocessGuard {
            id,
            http_port: http_ports[i],
            child: Some(child),
        });
    }

    // Wait for all 3 OS processes to boot HTTP and converge on a single Raft leader.
    let boot_deadline = Instant::now() + Duration::from_secs(15);
    let initial_leader_id = loop {
        let mut leaders = BTreeSet::new();
        let mut ready = 0usize;
        for p in &procs {
            if let Ok((200, j)) = raw_http_json(p.http_port, "GET", "/api/cluster/status", None).await
            {
                if j["leader_id"].as_u64().is_some() {
                    ready += 1;
                }
                if j["role"] == "LEADER" {
                    if let Some(id) = j["node_id"].as_u64() {
                        leaders.insert(id);
                    }
                }
            }
        }
        if ready == 3 && leaders.len() == 1 {
            break *leaders.iter().next().expect("leader");
        }
        assert!(Instant::now() < boot_deadline, "3-process cluster did not elect leader in time");
        tokio::time::sleep(Duration::from_millis(80)).await;
    };

    // Commit 8 writes distributed across all 3 subprocess HTTP ports.
    for seq in 1..=8i64 {
        let port = procs[(seq as usize) % 3].http_port;
        let body = json!({ "query": format!("CREATE (:ProcRow {{seq: {seq}}})") }).to_string();
        let (code, resp) = raw_http_json(port, "POST", "/api/query", Some(&body))
            .await
            .expect("HTTP write to subprocess");
        assert_eq!(code, 200, "subprocess write {seq} failed: {resp}");
    }

    // SIGKILL the elected leader process and verify automatic failover (<10s) + 0 write loss.
    let leader_pos = procs
        .iter()
        .position(|p| p.id == initial_leader_id)
        .expect("leader process");
    procs[leader_pos].kill_now();

    let survivors: Vec<usize> = (0..3).filter(|&i| i != leader_pos).collect();
    let failover_deadline = Instant::now() + Duration::from_secs(10);
    let new_leader_id = loop {
        let mut leaders = BTreeSet::new();
        for &idx in &survivors {
            if let Ok((200, j)) =
                raw_http_json(procs[idx].http_port, "GET", "/api/cluster/status", None).await
            {
                if j["role"] == "LEADER" {
                    if let Some(id) = j["node_id"].as_u64() {
                        leaders.insert(id);
                    }
                }
            }
        }
        if leaders.len() == 1 {
            let nl = *leaders.iter().next().expect("new leader");
            if nl != initial_leader_id {
                break nl;
            }
        }
        assert!(
            Instant::now() < failover_deadline,
            "surviving 2 processes did not elect a new leader within 10s after SIGKILL"
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    };
    assert_ne!(new_leader_id, initial_leader_id);

    // Commit 4 post-SIGKILL writes and verify all 12 rows are queryable on the surviving quorum!
    for seq in 9..=12i64 {
        let port = procs[survivors[(seq as usize) % survivors.len()]].http_port;
        let body = json!({ "query": format!("CREATE (:ProcRow {{seq: {seq}}})") }).to_string();
        let (code, resp) = raw_http_json(port, "POST", "/api/query", Some(&body))
            .await
            .expect("post-failover HTTP write");
        assert_eq!(code, 200, "post-SIGKILL write {seq} failed: {resp}");
    }

    let new_leader_port = procs
        .iter()
        .find(|p| p.id == new_leader_id)
        .expect("new leader proc")
        .http_port;
    let count_body = json!({ "query": "MATCH (r:ProcRow) RETURN count(r) AS cnt" }).to_string();
    let (code, count_resp) = raw_http_json(new_leader_port, "POST", "/api/query", Some(&count_body))
        .await
        .expect("query surviving leader");
    assert_eq!(code, 200);
    assert_eq!(count_resp["records"][0][0], json!(12));
}

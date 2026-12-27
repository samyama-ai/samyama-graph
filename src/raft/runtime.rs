//! Multi-process TCP Raft consensus runtime, `<10s` leader failover, quorum write
//! replication, and user-space fault injection (`REL-07` `#1625`, `REL-02` `#1652`).
//!
//! Bridges Samyama's `ClusterManager` (`src/raft/cluster.rs`) to real TCP inter-node RPCs,
//! HTTP/RESP write execution, `CALL dbms.cluster.overview()`, and unprivileged CI fault
//! injection (asymmetric network partitions, `±5 min` clock skew, and disk stalls).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock as AsyncRwLock;

use crate::graph::GraphStore;
use crate::persistence::PersistenceManager;
use crate::query::{BoundParams, QueryEngine, RecordBatch};
use crate::raft::cluster::{ClusterConfig, ClusterManager, NodeRole};
use crate::raft::{RaftError, RaftNodeId, RaftResult};

/// One replicated Cypher write entry in the Raft log (1-based `index`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftLogEntry {
    pub index: u64,
    pub term: u64,
    pub graph: String,
    pub cypher: String,
    pub params: BoundParams,
    pub proposed_at_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PersistedRaftState {
    current_term: u64,
    voted_for: Option<RaftNodeId>,
    log: Vec<RaftLogEntry>,
}

#[derive(Debug)]
struct RaftCoreState {
    current_term: u64,
    voted_for: Option<RaftNodeId>,
    role: NodeRole,
    current_leader: Option<RaftNodeId>,
    log: Vec<RaftLogEntry>,
    commit_index: u64,
    last_applied: u64,
    last_heartbeat_instant: Instant,
    /// Last contact seen from/to each peer (`Instant`).
    peer_reachable: BTreeMap<RaftNodeId, bool>,
}

impl RaftCoreState {
    fn last_log_index_and_term(&self) -> (u64, u64) {
        match self.log.last() {
            Some(last) => (last.index, last.term),
            None => (0, 0),
        }
    }

    fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        let pos = usize::try_from(index.saturating_sub(1)).ok()?;
        self.log.get(pos).map(|e| e.term)
    }
}

/// Wire RPC frames exchanged over `--raft-addr` TCP sockets.
#[derive(Debug, Clone, Serialize, Deserialize)]
enum WireRpcRequest {
    RequestVote {
        from_id: RaftNodeId,
        term: u64,
        last_log_index: u64,
        last_log_term: u64,
    },
    AppendEntries {
        from_id: RaftNodeId,
        term: u64,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<RaftLogEntry>,
        leader_commit: u64,
        sender_clock_ms: i64,
    },
    ForwardWrite {
        from_id: RaftNodeId,
        graph: String,
        cypher: String,
        params: BoundParams,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum WireRpcResponse {
    VoteReply {
        term: u64,
        vote_granted: bool,
    },
    AppendReply {
        term: u64,
        success: bool,
        match_index: u64,
    },
    ForwardWriteReply {
        ok: bool,
        commit_index: u64,
        columns: Vec<String>,
        rows: Vec<Vec<(String, crate::graph::PropertyValue)>>,
        error: Option<String>,
    },
    DroppedByPartition,
}

/// Fault-injection controls for `REL-02` (`CH-JEPSEN` partition, clock skew, and disk stall).
#[derive(Debug, Default)]
pub struct FaultInjector {
    isolate_all: AtomicBool,
    isolated_peers: Mutex<BTreeSet<RaftNodeId>>,
    clock_skew_ms: AtomicI64,
    disk_stall_ms: AtomicU64,
}

/// Serializable snapshot/update payload for `POST /api/cluster/fault`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FaultConfig {
    #[serde(default)]
    pub isolate_all: bool,
    #[serde(default)]
    pub isolated_peers: Vec<RaftNodeId>,
    #[serde(default)]
    pub clock_skew_ms: i64,
    #[serde(default)]
    pub disk_stall_ms: u64,
}

impl FaultInjector {
    pub fn apply_config(&self, cfg: &FaultConfig) {
        self.isolate_all.store(cfg.isolate_all, Ordering::SeqCst);
        if let Ok(mut guard) = self.isolated_peers.lock() {
            guard.clear();
            for &p in &cfg.isolated_peers {
                guard.insert(p);
            }
        }
        self.clock_skew_ms
            .store(cfg.clock_skew_ms, Ordering::SeqCst);
        self.disk_stall_ms
            .store(cfg.disk_stall_ms, Ordering::SeqCst);
    }

    pub fn clear(&self) {
        self.apply_config(&FaultConfig::default());
    }

    pub fn snapshot(&self) -> FaultConfig {
        let peers = self
            .isolated_peers
            .lock()
            .map(|g| g.iter().copied().collect())
            .unwrap_or_default();
        FaultConfig {
            isolate_all: self.isolate_all.load(Ordering::SeqCst),
            isolated_peers: peers,
            clock_skew_ms: self.clock_skew_ms.load(Ordering::SeqCst),
            disk_stall_ms: self.disk_stall_ms.load(Ordering::SeqCst),
        }
    }

    pub fn blocks_peer(&self, peer_id: RaftNodeId) -> bool {
        if self.isolate_all.load(Ordering::SeqCst) {
            return true;
        }
        self.isolated_peers
            .lock()
            .map(|g| g.contains(&peer_id))
            .unwrap_or(false)
    }

    pub fn effective_now_ms(&self) -> i64 {
        let base = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        base.saturating_add(self.clock_skew_ms.load(Ordering::SeqCst))
    }

    pub fn disk_stall_duration(&self) -> Option<Duration> {
        let ms = self.disk_stall_ms.load(Ordering::SeqCst);
        (ms > 0).then(|| Duration::from_millis(ms))
    }
}

/// Member row reported by `CALL dbms.cluster.overview()` and `GET /api/cluster/status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterMemberOverview {
    pub id: RaftNodeId,
    pub address: String,
    pub role: String,
    pub leader: Option<RaftNodeId>,
    pub term: u64,
    pub commit_index: u64,
    pub healthy: bool,
}

/// Overall node & cluster status snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterStatusSnapshot {
    pub cluster_name: String,
    pub node_id: RaftNodeId,
    pub raft_addr: String,
    pub role: String,
    pub leader_id: Option<RaftNodeId>,
    pub term: u64,
    pub commit_index: u64,
    pub last_applied: u64,
    pub log_len: usize,
    pub faults: FaultConfig,
    pub members: Vec<ClusterMemberOverview>,
}

/// Configuration used to launch a [`TcpRaftRuntime`].
#[derive(Debug, Clone)]
pub struct RaftRuntimeOptions {
    pub cluster_name: String,
    pub node_id: RaftNodeId,
    pub listen_addr: String,
    /// Map of `node_id -> raft_host:port` for ALL voting members (including `node_id`).
    pub members: BTreeMap<RaftNodeId, String>,
    pub data_path: Option<PathBuf>,
    pub heartbeat_interval: Duration,
    pub election_timeout_base: Duration,
}

impl RaftRuntimeOptions {
    pub fn new(
        cluster_name: impl Into<String>,
        node_id: RaftNodeId,
        listen_addr: impl Into<String>,
        members: BTreeMap<RaftNodeId, String>,
        data_path: Option<PathBuf>,
    ) -> Self {
        Self {
            cluster_name: cluster_name.into(),
            node_id,
            listen_addr: listen_addr.into(),
            members,
            data_path,
            heartbeat_interval: Duration::from_millis(120),
            election_timeout_base: Duration::from_millis(420),
        }
    }
}

/// Live multi-node TCP Raft consensus runtime.
pub struct TcpRaftRuntime {
    opts: RaftRuntimeOptions,
    actual_addr: String,
    cluster_manager: Arc<ClusterManager>,
    core: Mutex<RaftCoreState>,
    apply_mutex: tokio::sync::Mutex<()>,
    proposal_mutex: tokio::sync::Mutex<()>,
    store: Arc<AsyncRwLock<GraphStore>>,
    persistence: Option<Arc<PersistenceManager>>,
    engine: Arc<QueryEngine>,
    faults: FaultInjector,
    stopped: AtomicBool,
}

static GLOBAL_RAFT_RUNTIME: OnceLock<Arc<TcpRaftRuntime>> = OnceLock::new();

thread_local! {
    static SCOPED_RAFT_RUNTIME: RefCell<Option<Arc<TcpRaftRuntime>>> = const { RefCell::new(None) };
}

/// Install the process-wide [`TcpRaftRuntime`] (used by `src/main.rs`).
pub fn set_global_runtime(rt: Arc<TcpRaftRuntime>) {
    let _ = GLOBAL_RAFT_RUNTIME.set(rt);
}

/// Execute `f` with `rt` bound as the active thread-local Raft runtime (enables in-process
/// multi-node tests to run `CALL dbms.cluster.overview()` against each node's own runtime).
pub fn with_scoped_runtime<T>(rt: Option<&Arc<TcpRaftRuntime>>, f: impl FnOnce() -> T) -> T {
    struct Reset(Option<Arc<TcpRaftRuntime>>);
    impl Drop for Reset {
        fn drop(&mut self) {
            let prev = self.0.take();
            SCOPED_RAFT_RUNTIME.with(|cell| {
                *cell.borrow_mut() = prev;
            });
        }
    }
    let prev = SCOPED_RAFT_RUNTIME.with(|cell| cell.borrow_mut().replace_opt(rt.cloned()));
    let _guard = Reset(prev);
    f()
}

trait OptionReplaceExt<T> {
    fn replace_opt(&mut self, new_val: Option<T>) -> Option<T>;
}

impl<T> OptionReplaceExt<T> for Option<T> {
    fn replace_opt(&mut self, new_val: Option<T>) -> Option<T> {
        std::mem::replace(self, new_val)
    }
}

/// Retrieve the active [`TcpRaftRuntime`] for the current thread or process.
pub fn active_runtime() -> Option<Arc<TcpRaftRuntime>> {
    let scoped = SCOPED_RAFT_RUNTIME.with(|cell| cell.borrow().clone());
    scoped.or_else(|| GLOBAL_RAFT_RUNTIME.get().cloned())
}

impl TcpRaftRuntime {
    /// Bind the TCP Raft listener, recover any persisted `raft_state.bin`, and spawn background
    /// RPC acceptor + election/heartbeat tasks.
    pub async fn start(
        mut opts: RaftRuntimeOptions,
        store: Arc<AsyncRwLock<GraphStore>>,
        persistence: Option<Arc<PersistenceManager>>,
    ) -> RaftResult<Arc<Self>> {
        let listener = TcpListener::bind(&opts.listen_addr)
            .await
            .map_err(|e| RaftError::Network(format!("bind {}: {e}", opts.listen_addr)))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| RaftError::Network(format!("local_addr: {e}")))?
            .to_string();
        opts.members.insert(opts.node_id, local_addr.clone());

        let mut ccfg = ClusterConfig::new(opts.cluster_name.clone(), opts.members.len().max(1));
        for (&id, addr) in &opts.members {
            ccfg.add_node(id, addr.clone(), true);
        }
        let cluster_manager = Arc::new(ClusterManager::new(ccfg)?);
        cluster_manager.mark_active(opts.node_id).await;

        let persisted = opts
            .data_path
            .as_deref()
            .and_then(|p| load_persisted_state(p).ok())
            .unwrap_or_default();

        let mut peer_reachable = BTreeMap::new();
        for &id in opts.members.keys() {
            peer_reachable.insert(id, id == opts.node_id);
        }

        // Single-node cluster becomes leader immediately at term 1.
        let single_voter = opts.members.len() <= 1;
        let init_term = if single_voter {
            persisted.current_term.max(1)
        } else {
            persisted.current_term
        };
        let init_role = if single_voter {
            NodeRole::Leader
        } else {
            NodeRole::Follower
        };
        let init_leader = single_voter.then_some(opts.node_id);

        let core = RaftCoreState {
            current_term: init_term,
            voted_for: persisted.voted_for,
            role: init_role,
            current_leader: init_leader,
            log: persisted.log,
            commit_index: 0,
            last_applied: 0,
            last_heartbeat_instant: Instant::now(),
            peer_reachable,
        };

        let rt = Arc::new(Self {
            opts,
            actual_addr: local_addr,
            cluster_manager,
            core: Mutex::new(core),
            apply_mutex: tokio::sync::Mutex::new(()),
            proposal_mutex: tokio::sync::Mutex::new(()),
            store,
            persistence,
            engine: Arc::new(QueryEngine::new()),
            faults: FaultInjector::default(),
            stopped: AtomicBool::new(false),
        });

        // Spawn TCP RPC listener task
        let rt_accept = Arc::clone(&rt);
        tokio::spawn(async move {
            rt_accept.accept_loop(listener).await;
        });

        // Spawn Raft election & heartbeat ticker task
        let rt_tick = Arc::clone(&rt);
        tokio::spawn(async move {
            rt_tick.ticker_loop().await;
        });

        Ok(rt)
    }

    pub fn node_id(&self) -> RaftNodeId {
        self.opts.node_id
    }

    pub fn raft_addr(&self) -> &str {
        &self.actual_addr
    }

    pub fn cluster_manager(&self) -> &Arc<ClusterManager> {
        &self.cluster_manager
    }

    pub fn faults(&self) -> &FaultInjector {
        &self.faults
    }

    pub fn shutdown(&self) {
        self.stopped.store(true, Ordering::SeqCst);
    }

    pub fn quorum_size(&self) -> usize {
        (self.opts.members.len() / 2) + 1
    }

    /// Synchronous snapshot safe to call from `PhysicalOperator::next` (`CALL dbms.cluster.overview()`)
    /// or HTTP `GET /api/cluster/status`.
    pub fn status_snapshot(&self) -> ClusterStatusSnapshot {
        let (term, role, leader_id, commit_index, last_applied, log_len, reachable) =
            match self.core.lock() {
                Ok(g) => (
                    g.current_term,
                    g.role.clone(),
                    g.current_leader,
                    g.commit_index,
                    g.last_applied,
                    g.log.len(),
                    g.peer_reachable.clone(),
                ),
                Err(_) => (
                    0,
                    NodeRole::Follower,
                    None,
                    0,
                    0,
                    0,
                    BTreeMap::new(),
                ),
            };

        let role_str = role_label(&role).to_string();
        let faults = self.faults.snapshot();
        let mut members = Vec::with_capacity(self.opts.members.len());
        for (&id, addr) in &self.opts.members {
            let m_role = if id == self.opts.node_id {
                role_str.clone()
            } else if leader_id == Some(id) {
                "LEADER".to_string()
            } else {
                "FOLLOWER".to_string()
            };
            let is_healthy = if id == self.opts.node_id {
                !self.stopped.load(Ordering::SeqCst)
            } else {
                !self.faults.blocks_peer(id) && reachable.get(&id).copied().unwrap_or(false)
            };
            members.push(ClusterMemberOverview {
                id,
                address: addr.clone(),
                role: m_role,
                leader: leader_id,
                term,
                commit_index,
                healthy: is_healthy,
            });
        }

        ClusterStatusSnapshot {
            cluster_name: self.opts.cluster_name.clone(),
            node_id: self.opts.node_id,
            raft_addr: self.actual_addr.clone(),
            role: role_str,
            leader_id,
            term,
            commit_index,
            last_applied,
            log_len,
            faults,
            members,
        }
    }

    /// Propose a mutating Cypher query through Raft consensus:
    /// - On the elected **Leader**: appends to log, replicates to a majority quorum, commits, and
    ///   executes synchronously in log order, returning the exact `RecordBatch`.
    /// - On a **Follower**: transparently forwards the write to `current_leader`, awaits quorum
    ///   commit, replicates/catches up locally, and returns a synthesized empty/ok `RecordBatch`
    ///   (or waits briefly if an election is in flight).
    pub async fn propose_cypher_write(
        &self,
        graph: &str,
        cypher: &str,
        params: &BoundParams,
    ) -> Result<RecordBatch, String> {
        if self.stopped.load(Ordering::SeqCst) {
            return Err("node is shut down".to_string());
        }

        // Wait up to 3.5s if no leader is currently known (e.g. startup or mid-failover election).
        let wait_deadline = Instant::now() + Duration::from_millis(3500);
        loop {
            let (is_leader, leader_opt) = match self.core.lock() {
                Ok(g) => (g.role == NodeRole::Leader, g.current_leader),
                Err(_) => return Err("raft state lock poisoned".to_string()),
            };

            if is_leader {
                return self.leader_commit_write(graph, cypher, params).await;
            }

            if let Some(leader_id) = leader_opt {
                if leader_id != self.opts.node_id && !self.faults.blocks_peer(leader_id) {
                    if let Some(addr) = self.opts.members.get(&leader_id).cloned() {
                        let req = WireRpcRequest::ForwardWrite {
                            from_id: self.opts.node_id,
                            graph: graph.to_string(),
                            cypher: cypher.to_string(),
                            params: params.clone(),
                        };
                        match send_rpc(&addr, &req, Duration::from_millis(2500)).await {
                            Ok(WireRpcResponse::ForwardWriteReply {
                                ok: true,
                                commit_index,
                                columns,
                                rows,
                                ..
                            }) => {
                                // Ensure local follower state machine catches up to `commit_index`
                                // when possible so read-your-writes on this follower is linearizable!
                                self.wait_applied(commit_index, Duration::from_millis(600))
                                    .await;
                                let mut batch = RecordBatch::new(columns);
                                for row in rows {
                                    let mut rec = crate::query::Record::new();
                                    for (col, pv) in row {
                                        let v = match pv {
                                            crate::graph::PropertyValue::Null => crate::query::Value::Null,
                                            other => crate::query::Value::Property(other),
                                        };
                                        rec.bind(col, v);
                                    }
                                    batch.push(rec);
                                }
                                return Ok(batch);
                            }
                            Ok(WireRpcResponse::ForwardWriteReply {
                                ok: false,
                                error: Some(err),
                                ..
                            }) if !err.contains("not leader") && !err.contains("quorum") => {
                                return Err(err);
                            }
                            _ => {
                                // Leader may have just died or stepped down; clear stale hint and retry
                                if let Ok(mut g) = self.core.lock() {
                                    if g.current_leader == Some(leader_id) {
                                        g.current_leader = None;
                                    }
                                }
                            }
                        }
                    }
                }
            }

            if Instant::now() >= wait_deadline {
                return Err(
                    "Raft quorum unavailable: no reachable leader could commit write within election window"
                        .to_string(),
                );
            }
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
    }

    async fn leader_commit_write(
        &self,
        graph: &str,
        cypher: &str,
        params: &BoundParams,
    ) -> Result<RecordBatch, String> {
        let _serial = self.proposal_mutex.lock().await;

        if let Some(stall) = self.faults.disk_stall_duration() {
            tokio::time::sleep(stall).await;
        }

        // Validate Cypher syntax up front before appending an unparseable entry to the Raft log.
        if let Err(e) = crate::query::parse_query(cypher) {
            return Err(e.to_string());
        }

        let (entry_index, term, prev_idx, prev_term, entry) = {
            let mut g = self
                .core
                .lock()
                .map_err(|_| "raft core lock poisoned".to_string())?;
            if g.role != NodeRole::Leader {
                return Err("node stepped down before appending entry".to_string());
            }
            let (prev_idx, prev_term) = g.last_log_index_and_term();
            let next_idx = prev_idx + 1;
            let term = g.current_term;
            let entry = RaftLogEntry {
                index: next_idx,
                term,
                graph: graph.to_string(),
                cypher: cypher.to_string(),
                params: params.clone(),
                proposed_at_ms: self.faults.effective_now_ms(),
            };
            g.log.push(entry.clone());
            self.persist_locked(&g);
            (next_idx, term, prev_idx, prev_term, entry)
        };

        // Replicate to peers in parallel and count acks (self = 1 ack).
        let quorum = self.quorum_size();
        let acks = if quorum <= 1 {
            1usize
        } else {
            self.replicate_up_to(term, prev_idx, prev_term, entry_index)
                .await
        };

        if acks < quorum {
            // Roll back uncommitted tail entry if still at `entry_index` & step down if isolated,
            // ensuring an isolated minority leader NEVER commits or exposes unacknowledged writes!
            if let Ok(mut g) = self.core.lock() {
                if g.commit_index < entry_index && g.log.last().map(|e| e.index) == Some(entry_index)
                {
                    g.log.pop();
                    self.persist_locked(&g);
                }
            }
            return Err(format!(
                "Raft quorum unavailable: write acknowledged by {acks}/{} voters (need {quorum})",
                self.opts.members.len()
            ));
        }

        // Advance `commit_index` and notify followers on next heartbeat (plus fire immediate commit notice).
        {
            if let Ok(mut g) = self.core.lock() {
                if g.current_term == term && g.role == NodeRole::Leader {
                    if entry_index > g.commit_index {
                        g.commit_index = entry_index;
                    }
                } else {
                    return Err("leader term changed before commit".to_string());
                }
            }
        }

        // Apply all newly committed entries up to `entry_index` and capture `entry_index`'s result!
        let batch = self.apply_committed_entries(Some(entry_index)).await?;
        let _ = entry;

        // Fire non-blocking commit-index heartbeat so followers apply promptly.
        self.broadcast_commit_heartbeat(term, entry_index);

        Ok(batch.unwrap_or_else(|| RecordBatch::new(Vec::new())))
    }

    async fn replicate_up_to(
        &self,
        term: u64,
        _prev_idx: u64,
        _prev_term: u64,
        target_index: u64,
    ) -> usize {
        let (all_log, commit_idx) = match self.core.lock() {
            Ok(g) => (g.log.clone(), g.commit_index),
            Err(_) => return 1,
        };
        let clock_ms = self.faults.effective_now_ms();
        let mut join_set = tokio::task::JoinSet::new();

        for (&peer_id, addr) in &self.opts.members {
            if peer_id == self.opts.node_id || self.faults.blocks_peer(peer_id) {
                continue;
            }
            let addr_cl = addr.clone();
            let entries_cl = all_log.clone();
            let from_id = self.opts.node_id;
            join_set.spawn(async move {
                // Send full suffix from 0 on mismatch or tail entry first for O(1) steady-state!
                let tail_start = entries_cl.len().saturating_sub(1);
                let prev_i = tail_start as u64;
                let prev_t = if prev_i == 0 {
                    0
                } else {
                    entries_cl[(prev_i - 1) as usize].term
                };
                let tail_req = WireRpcRequest::AppendEntries {
                    from_id,
                    term,
                    prev_log_index: prev_i,
                    prev_log_term: prev_t,
                    entries: entries_cl[tail_start..].to_vec(),
                    leader_commit: commit_idx,
                    sender_clock_ms: clock_ms,
                };
                match send_rpc(&addr_cl, &tail_req, Duration::from_millis(350)).await {
                    Ok(WireRpcResponse::AppendReply {
                        term: rterm,
                        success: true,
                        ..
                    }) => (peer_id, Some((rterm, true))),
                    Ok(WireRpcResponse::AppendReply {
                        term: rterm,
                        success: false,
                        ..
                    }) if rterm <= term => {
                        // Log gap on follower (e.g. just healed from partition): send full catch-up suffix from index 0!
                        let full_req = WireRpcRequest::AppendEntries {
                            from_id,
                            term,
                            prev_log_index: 0,
                            prev_log_term: 0,
                            entries: entries_cl,
                            leader_commit: commit_idx,
                            sender_clock_ms: clock_ms,
                        };
                        match send_rpc(&addr_cl, &full_req, Duration::from_millis(600)).await {
                            Ok(WireRpcResponse::AppendReply {
                                term: rt2,
                                success,
                                ..
                            }) => (peer_id, Some((rt2, success))),
                            _ => (peer_id, None),
                        }
                    }
                    Ok(WireRpcResponse::AppendReply {
                        term: rterm,
                        success: false,
                        ..
                    }) => (peer_id, Some((rterm, false))),
                    _ => (peer_id, None),
                }
            });
        }

        let mut acks = 1usize; // self
        let mut max_seen_term = term;
        while let Some(res) = join_set.join_next().await {
            if let Ok((peer_id, outcome)) = res {
                match outcome {
                    Some((rterm, true)) => {
                        acks += 1;
                        if let Ok(mut g) = self.core.lock() {
                            g.peer_reachable.insert(peer_id, true);
                        }
                        if rterm > max_seen_term {
                            max_seen_term = rterm;
                        }
                    }
                    Some((rterm, false)) => {
                        if rterm > max_seen_term {
                            max_seen_term = rterm;
                        }
                    }
                    None => {
                        if let Ok(mut g) = self.core.lock() {
                            g.peer_reachable.insert(peer_id, false);
                        }
                    }
                }
            }
        }

        if max_seen_term > term {
            if let Ok(mut g) = self.core.lock() {
                if max_seen_term > g.current_term {
                    g.current_term = max_seen_term;
                    g.voted_for = None;
                    g.role = NodeRole::Follower;
                    g.current_leader = None;
                    self.persist_locked(&g);
                }
            }
            return 0;
        }
        let _ = target_index;
        acks
    }

    fn broadcast_commit_heartbeat(&self, term: u64, commit_index: u64) {
        let from_id = self.opts.node_id;
        let clock_ms = self.faults.effective_now_ms();
        let (last_idx, last_term) = match self.core.lock() {
            Ok(g) => g.last_log_index_and_term(),
            Err(_) => return,
        };
        for (&peer_id, addr) in &self.opts.members {
            if peer_id == from_id || self.faults.blocks_peer(peer_id) {
                continue;
            }
            let addr_cl = addr.clone();
            let req = WireRpcRequest::AppendEntries {
                from_id,
                term,
                prev_log_index: last_idx,
                prev_log_term: last_term,
                entries: Vec::new(),
                leader_commit: commit_index,
                sender_clock_ms: clock_ms,
            };
            tokio::spawn(async move {
                let _ = send_rpc(&addr_cl, &req, Duration::from_millis(200)).await;
            });
        }
    }

    async fn wait_applied(&self, target_index: u64, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let applied = self
                .core
                .lock()
                .map(|g| g.last_applied)
                .unwrap_or(target_index);
            if applied >= target_index {
                return;
            }
            let _ = self.apply_committed_entries(None).await;
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    async fn apply_committed_entries(
        &self,
        capture_index: Option<u64>,
    ) -> Result<Option<RecordBatch>, String> {
        let _guard = self.apply_mutex.lock().await;
        let entries_to_apply: Vec<RaftLogEntry> = {
            let g = self
                .core
                .lock()
                .map_err(|_| "raft core lock poisoned".to_string())?;
            if g.last_applied >= g.commit_index {
                return Ok(None);
            }
            let start = g.last_applied as usize;
            let end = (g.commit_index as usize).min(g.log.len());
            g.log[start..end].to_vec()
        };

        let mut captured: Option<RecordBatch> = None;
        let mut capture_err: Option<String> = None;

        for entry in entries_to_apply {
            if let Some(stall) = self.faults.disk_stall_duration() {
                tokio::time::sleep(stall).await;
            }
            let res = {
                let mut store = crate::store_lock::write(&self.store).await;
                if let Some(pm) = &self.persistence {
                    store.enable_write_log();
                    store.set_write_admission(pm.write_admission(&entry.graph));
                }
                let out = self.engine.execute_mut_with_params_within(
                    &entry.cypher,
                    &mut store,
                    &entry.graph,
                    &entry.params,
                    None,
                );
                let keys = store.idempotency_mut().take_pending();
                if let Some(pm) = &self.persistence {
                    let mutations = store.take_write_log();
                    if let Err(e) =
                        pm.apply_mutations_keyed(&entry.graph, &store, &mutations, &keys)
                    {
                        tracing::warn!("raft state-machine persist error: {e}");
                        crate::persistence::health::mark_degraded(e.to_string());
                    }
                }
                out.map_err(|e| e.to_string())
            };

            if let Ok(mut g) = self.core.lock() {
                if entry.index > g.last_applied {
                    g.last_applied = entry.index;
                }
            }

            if capture_index == Some(entry.index) {
                match res {
                    Ok(batch) => captured = Some(batch),
                    Err(e) => capture_err = Some(e),
                }
            }
        }

        if let Some(err) = capture_err {
            return Err(err);
        }
        Ok(captured)
    }

    fn persist_locked(&self, state: &RaftCoreState) {
        let Some(dir) = &self.opts.data_path else {
            return;
        };
        let p = PersistedRaftState {
            current_term: state.current_term,
            voted_for: state.voted_for,
            log: state.log.clone(),
        };
        let _ = save_persisted_state(dir, &p);
    }

    async fn accept_loop(self: Arc<Self>, listener: TcpListener) {
        while !self.stopped.load(Ordering::SeqCst) {
            let accept_res =
                tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
            let Ok(Ok((mut stream, _))) = accept_res else {
                continue;
            };
            let rt = Arc::clone(&self);
            tokio::spawn(async move {
                let Ok(Some(req)) = read_frame::<WireRpcRequest>(&mut stream).await else {
                    return;
                };
                let resp = rt.handle_wire_rpc(req).await;
                if !matches!(resp, WireRpcResponse::DroppedByPartition) {
                    let _ = write_frame(&mut stream, &resp).await;
                }
            });
        }
    }

    async fn handle_wire_rpc(&self, req: WireRpcRequest) -> WireRpcResponse {
        if self.stopped.load(Ordering::SeqCst) {
            return WireRpcResponse::DroppedByPartition;
        }
        match req {
            WireRpcRequest::RequestVote {
                from_id,
                term,
                last_log_index,
                last_log_term,
            } => {
                if self.faults.blocks_peer(from_id) {
                    return WireRpcResponse::DroppedByPartition;
                }
                let mut g = match self.core.lock() {
                    Ok(g) => g,
                    Err(_) => {
                        return WireRpcResponse::VoteReply {
                            term: 0,
                            vote_granted: false,
                        }
                    }
                };
                g.peer_reachable.insert(from_id, true);
                if term > g.current_term {
                    g.current_term = term;
                    g.voted_for = None;
                    g.role = NodeRole::Follower;
                    g.current_leader = None;
                }
                let (my_last_idx, my_last_term) = g.last_log_index_and_term();
                let log_up_to_date = (last_log_term > my_last_term)
                    || (last_log_term == my_last_term && last_log_index >= my_last_idx);
                let can_vote =
                    term == g.current_term && (g.voted_for.is_none() || g.voted_for == Some(from_id));
                let granted = if can_vote && log_up_to_date {
                    g.voted_for = Some(from_id);
                    g.last_heartbeat_instant = Instant::now();
                    self.persist_locked(&g);
                    true
                } else {
                    false
                };
                WireRpcResponse::VoteReply {
                    term: g.current_term,
                    vote_granted: granted,
                }
            }
            WireRpcRequest::AppendEntries {
                from_id,
                term,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                sender_clock_ms: _,
            } => {
                if self.faults.blocks_peer(from_id) {
                    return WireRpcResponse::DroppedByPartition;
                }
                let should_apply = {
                    let mut g = match self.core.lock() {
                        Ok(g) => g,
                        Err(_) => {
                            return WireRpcResponse::AppendReply {
                                term: 0,
                                success: false,
                                match_index: 0,
                            }
                        }
                    };
                    g.peer_reachable.insert(from_id, true);
                    if term < g.current_term {
                        return WireRpcResponse::AppendReply {
                            term: g.current_term,
                            success: false,
                            match_index: g.commit_index,
                        };
                    }
                    if term > g.current_term {
                        g.current_term = term;
                        g.voted_for = None;
                        g.role = NodeRole::Follower;
                        self.persist_locked(&g);
                    } else if g.role != NodeRole::Follower {
                        g.role = NodeRole::Follower;
                    }
                    g.current_leader = Some(from_id);
                    g.last_heartbeat_instant = Instant::now();

                    // Verify log consistency at `prev_log_index` (§5.3)
                    let Some(local_prev_term) = g.term_at(prev_log_index) else {
                        return WireRpcResponse::AppendReply {
                            term: g.current_term,
                            success: false,
                            match_index: g.log.len() as u64,
                        };
                    };
                    if local_prev_term != prev_log_term {
                        // Truncate conflicting suffix starting at `prev_log_index`
                        let keep = prev_log_index.saturating_sub(1) as usize;
                        if keep < g.log.len() {
                            g.log.truncate(keep);
                            self.persist_locked(&g);
                        }
                        return WireRpcResponse::AppendReply {
                            term: g.current_term,
                            success: false,
                            match_index: g.log.len() as u64,
                        };
                    }

                    // Append/overwrite any new entries from `prev_log_index + 1`
                    let mut mutated_log = false;
                    for e in entries {
                        let pos = (e.index.saturating_sub(1)) as usize;
                        if pos < g.log.len() {
                            if g.log[pos].term != e.term {
                                g.log.truncate(pos);
                                g.log.push(e);
                                mutated_log = true;
                            }
                        } else if pos == g.log.len() {
                            g.log.push(e);
                            mutated_log = true;
                        }
                    }
                    if mutated_log {
                        self.persist_locked(&g);
                    }

                    let last_new = g.log.len() as u64;
                    if leader_commit > g.commit_index {
                        g.commit_index = leader_commit.min(last_new);
                    }
                    let apply_needed = g.commit_index > g.last_applied;
                    let cur_term = g.current_term;
                    drop(g);
                    if apply_needed {
                        Some((cur_term, last_new))
                    } else {
                        return WireRpcResponse::AppendReply {
                            term: cur_term,
                            success: true,
                            match_index: last_new,
                        };
                    }
                };

                if let Some((cur_term, last_new)) = should_apply {
                    let _ = self.apply_committed_entries(None).await;
                    return WireRpcResponse::AppendReply {
                        term: cur_term,
                        success: true,
                        match_index: last_new,
                    };
                }
                WireRpcResponse::AppendReply {
                    term,
                    success: true,
                    match_index: 0,
                }
            }
            WireRpcRequest::ForwardWrite {
                from_id,
                graph,
                cypher,
                params,
            } => {
                if self.faults.blocks_peer(from_id) {
                    return WireRpcResponse::DroppedByPartition;
                }
                let is_leader = self
                    .core
                    .lock()
                    .map(|g| g.role == NodeRole::Leader)
                    .unwrap_or(false);
                if !is_leader {
                    return WireRpcResponse::ForwardWriteReply {
                        ok: false,
                        commit_index: 0,
                        columns: Vec::new(),
                        rows: Vec::new(),
                        error: Some("target node is not leader".to_string()),
                    };
                }
                match self.leader_commit_write(&graph, &cypher, &params).await {
                    Ok(batch) => {
                        let cidx = self.core.lock().map(|g| g.commit_index).unwrap_or(0);
                        let columns = batch.columns.clone();
                        let mut rows = Vec::with_capacity(batch.records.len());
                        for rec in &batch.records {
                            let mut row = Vec::with_capacity(columns.len());
                            for col in &columns {
                                let pv = match rec.get(col) {
                                    Some(crate::query::Value::Property(p)) => p.clone(),
                                    Some(crate::query::Value::Null) | None => {
                                        crate::graph::PropertyValue::Null
                                    }
                                    Some(crate::query::Value::Node(id, _))
                                    | Some(crate::query::Value::NodeRef(id)) => {
                                        crate::graph::PropertyValue::Integer(id.as_u64() as i64)
                                    }
                                    Some(crate::query::Value::Edge(id, _))
                                    | Some(crate::query::Value::EdgeRef(id, ..)) => {
                                        crate::graph::PropertyValue::Integer(id.as_u64() as i64)
                                    }
                                    Some(other) => {
                                        crate::graph::PropertyValue::String(format!("{other:?}"))
                                    }
                                };
                                row.push((col.clone(), pv));
                            }
                            rows.push(row);
                        }
                        WireRpcResponse::ForwardWriteReply {
                            ok: true,
                            commit_index: cidx,
                            columns,
                            rows,
                            error: None,
                        }
                    }
                    Err(e) => WireRpcResponse::ForwardWriteReply {
                        ok: false,
                        commit_index: 0,
                        columns: Vec::new(),
                        rows: Vec::new(),
                        error: Some(e),
                    },
                }
            }
        }
    }

    async fn ticker_loop(self: Arc<Self>) {
        let mut tick_count = 0u64;
        while !self.stopped.load(Ordering::SeqCst) {
            tokio::time::sleep(self.opts.heartbeat_interval).await;
            tick_count = tick_count.wrapping_add(1);
            if self.stopped.load(Ordering::SeqCst) {
                break;
            }

            // Deterministic per-node + tick jitter in `[base, base + 300ms]` prevents split-vote loops!
            let jitter_ms = ((self.opts.node_id.wrapping_mul(97)).wrapping_add(tick_count * 53)) % 280;
            let election_timeout =
                self.opts.election_timeout_base + Duration::from_millis(jitter_ms);

            let action = {
                let Ok(g) = self.core.lock() else { continue };
                if g.role == NodeRole::Leader {
                    Some((true, g.current_term, g.commit_index))
                } else if self.opts.members.len() > 1
                    && g.last_heartbeat_instant.elapsed() >= election_timeout
                {
                    Some((false, g.current_term, g.commit_index))
                } else {
                    None
                }
            };

            match action {
                Some((true, term, commit_idx)) => {
                    self.send_leader_heartbeats(term, commit_idx).await;
                }
                Some((false, _, _)) => {
                    self.run_election().await;
                }
                None => {}
            }
        }
    }

    async fn send_leader_heartbeats(&self, term: u64, commit_idx: u64) {
        let quorum = self.quorum_size();
        if quorum <= 1 {
            return;
        }
        let acks = self.replicate_up_to(term, 0, 0, commit_idx).await;
        // Lease check: if a leader cannot reach a quorum across heartbeats (e.g. isolated in a
        // minority partition!), step down to Follower so stale leader status is cleared promptly!
        if acks < quorum {
            if let Ok(mut g) = self.core.lock() {
                if g.role == NodeRole::Leader && g.current_term == term {
                    g.role = NodeRole::Follower;
                    g.current_leader = None;
                }
            }
            self.cluster_manager
                .update_node_role(self.opts.node_id, NodeRole::Follower)
                .await;
        }
    }

    async fn run_election(&self) {
        if self.faults.isolate_all.load(Ordering::SeqCst) {
            return;
        }
        let (election_term, last_idx, last_term) = {
            let Ok(mut g) = self.core.lock() else { return };
            g.current_term += 1;
            g.role = NodeRole::Candidate;
            g.voted_for = Some(self.opts.node_id);
            g.current_leader = None;
            g.last_heartbeat_instant = Instant::now();
            self.persist_locked(&g);
            let (li, lt) = g.last_log_index_and_term();
            (g.current_term, li, lt)
        };

        let mut join_set = tokio::task::JoinSet::new();
        let from_id = self.opts.node_id;
        for (&peer_id, addr) in &self.opts.members {
            if peer_id == from_id || self.faults.blocks_peer(peer_id) {
                continue;
            }
            let addr_cl = addr.clone();
            let req = WireRpcRequest::RequestVote {
                from_id,
                term: election_term,
                last_log_index: last_idx,
                last_log_term: last_term,
            };
            join_set.spawn(async move {
                (
                    peer_id,
                    send_rpc(&addr_cl, &req, Duration::from_millis(220)).await,
                )
            });
        }

        let mut votes = 1usize; // self vote
        let mut higher_term: Option<u64> = None;
        while let Some(res) = join_set.join_next().await {
            if let Ok((peer_id, rpc_res)) = res {
                match rpc_res {
                    Ok(WireRpcResponse::VoteReply {
                        term,
                        vote_granted: true,
                    }) if term == election_term => {
                        votes += 1;
                        if let Ok(mut g) = self.core.lock() {
                            g.peer_reachable.insert(peer_id, true);
                        }
                    }
                    Ok(WireRpcResponse::VoteReply { term, .. }) if term > election_term => {
                        higher_term = Some(higher_term.map_or(term, |cur| cur.max(term)));
                    }
                    Err(_) => {
                        if let Ok(mut g) = self.core.lock() {
                            g.peer_reachable.insert(peer_id, false);
                        }
                    }
                    _ => {}
                }
            }
        }

        if let Some(ht) = higher_term {
            if let Ok(mut g) = self.core.lock() {
                if ht > g.current_term {
                    g.current_term = ht;
                    g.voted_for = None;
                    g.role = NodeRole::Follower;
                    g.current_leader = None;
                    self.persist_locked(&g);
                }
            }
            return;
        }

        if votes >= self.quorum_size() {
            let won = {
                let Ok(mut g) = self.core.lock() else { return };
                if g.role == NodeRole::Candidate && g.current_term == election_term {
                    g.role = NodeRole::Leader;
                    g.current_leader = Some(self.opts.node_id);
                    g.commit_index = g.log.len() as u64;
                    true
                } else {
                    false
                }
            };
            if won {
                self.cluster_manager
                    .update_node_role(self.opts.node_id, NodeRole::Leader)
                    .await;
                let _ = self.apply_committed_entries(None).await;
                let commit_idx = self.core.lock().map(|g| g.commit_index).unwrap_or(0);
                self.send_leader_heartbeats(election_term, commit_idx).await;
            }
        }
    }
}

fn role_label(role: &NodeRole) -> &'static str {
    match role {
        NodeRole::Leader => "LEADER",
        NodeRole::Follower => "FOLLOWER",
        NodeRole::Candidate => "CANDIDATE",
        NodeRole::Learner => "LEARNER",
    }
}

fn load_persisted_state(data_dir: &Path) -> Result<PersistedRaftState, String> {
    let path = data_dir.join("raft_state.bin");
    let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
    bincode::deserialize(&bytes).map_err(|e| e.to_string())
}

fn save_persisted_state(data_dir: &Path, state: &PersistedRaftState) -> Result<(), String> {
    let _ = std::fs::create_dir_all(data_dir);
    let tmp = data_dir.join("raft_state.bin.tmp");
    let dst = data_dir.join("raft_state.bin");
    let bytes = bincode::serialize(state).map_err(|e| e.to_string())?;
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp).map_err(|e| e.to_string())?;
        f.write_all(&bytes).map_err(|e| e.to_string())?;
        let _ = f.sync_all();
    }
    std::fs::rename(tmp, dst).map_err(|e| e.to_string())
}

async fn send_rpc(
    addr: &str,
    req: &WireRpcRequest,
    timeout: Duration,
) -> Result<WireRpcResponse, String> {
    let fut = async {
        let mut stream = TcpStream::connect(addr)
            .await
            .map_err(|e| format!("connect {addr}: {e}"))?;
        let _ = stream.set_nodelay(true);
        write_frame(&mut stream, req).await?;
        match read_frame::<WireRpcResponse>(&mut stream).await? {
            Some(resp) => Ok(resp),
            None => Err("peer closed connection without reply (partitioned)".to_string()),
        }
    };
    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| format!("RPC timeout talking to {addr}"))?
}

async fn write_frame<T: Serialize>(stream: &mut TcpStream, msg: &T) -> Result<(), String> {
    let payload = serde_json::to_vec(msg).map_err(|e| e.to_string())?;
    let len = u32::try_from(payload.len()).map_err(|_| "frame too large".to_string())?;
    stream
        .write_all(&len.to_be_bytes())
        .await
        .map_err(|e| e.to_string())?;
    stream
        .write_all(&payload)
        .await
        .map_err(|e| e.to_string())?;
    stream.flush().await.map_err(|e| e.to_string())
}

async fn read_frame<T: for<'de> Deserialize<'de>>(
    stream: &mut TcpStream,
) -> Result<Option<T>, String> {
    let mut len_buf = [0u8; 4];
    match stream.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.to_string()),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > 64 * 1024 * 1024 {
        return Err("oversized Raft RPC frame".to_string());
    }
    let mut buf = vec![0u8; len];
    stream
        .read_exact(&mut buf)
        .await
        .map_err(|e| e.to_string())?;
    let val = serde_json::from_slice(&buf).map_err(|e| e.to_string())?;
    Ok(Some(val))
}

/// Parse `--node-id`, `--raft-addr`, `--peer <id>=<host:port>` (repeatable),
/// `--peers <id=host:port,...>`, and `--cluster-name` from CLI arguments / environment.
pub fn parse_cluster_cli_args(
    args: &[String],
    data_path: Option<&str>,
) -> Result<Option<RaftRuntimeOptions>, String> {
    let mut node_id: Option<RaftNodeId> = None;
    let mut raft_addr: Option<String> = None;
    let mut cluster_name = std::env::var("SAMYAMA_CLUSTER_NAME")
        .unwrap_or_else(|_| "samyama-cluster".to_string());
    let mut peers: BTreeMap<RaftNodeId, String> = BTreeMap::new();

    let mut i = 1usize;
    while i < args.len() {
        match args[i].as_str() {
            "--node-id" => {
                let raw = args
                    .get(i + 1)
                    .ok_or_else(|| "--node-id requires a positive integer ID".to_string())?;
                let parsed = raw
                    .parse::<u64>()
                    .map_err(|_| format!("--node-id expects a positive integer, got {raw:?}"))?;
                if parsed == 0 {
                    return Err("--node-id must be >= 1".to_string());
                }
                node_id = Some(parsed);
                i += 2;
                continue;
            }
            "--raft-addr" => {
                let raw = args
                    .get(i + 1)
                    .ok_or_else(|| "--raft-addr requires <host:port>".to_string())?;
                raft_addr = Some(raw.clone());
                i += 2;
                continue;
            }
            "--cluster-name" => {
                let raw = args
                    .get(i + 1)
                    .ok_or_else(|| "--cluster-name requires a name".to_string())?;
                cluster_name = raw.clone();
                i += 2;
                continue;
            }
            "--peer" => {
                let raw = args
                    .get(i + 1)
                    .ok_or_else(|| "--peer requires <id>=<host:port>".to_string())?;
                let (pid, paddr) = parse_peer_spec(raw)?;
                peers.insert(pid, paddr);
                i += 2;
                continue;
            }
            "--peers" | "--cluster-peers" => {
                let raw = args
                    .get(i + 1)
                    .ok_or_else(|| "--peers requires comma-separated <id>=<host:port>".to_string())?;
                for item in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    let (pid, paddr) = parse_peer_spec(item)?;
                    peers.insert(pid, paddr);
                }
                i += 2;
                continue;
            }
            _ => {}
        }
        i += 1;
    }

    if node_id.is_none() {
        if let Ok(raw) = std::env::var("SAMYAMA_NODE_ID") {
            let parsed = raw
                .parse::<u64>()
                .map_err(|_| format!("SAMYAMA_NODE_ID expects a positive integer, got {raw:?}"))?;
            node_id = Some(parsed);
        }
    }
    if raft_addr.is_none() {
        raft_addr = std::env::var("SAMYAMA_RAFT_ADDR").ok();
    }
    if peers.is_empty() {
        if let Ok(raw) = std::env::var("SAMYAMA_CLUSTER_PEERS") {
            for item in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let (pid, paddr) = parse_peer_spec(item)?;
                peers.insert(pid, paddr);
            }
        }
    }

    if node_id.is_none() && raft_addr.is_none() && peers.is_empty() {
        return Ok(None);
    }

    let nid = node_id.ok_or_else(|| {
        "cluster mode requires `--node-id <id>` whenever `--raft-addr` or `--peer` is given"
            .to_string()
    })?;
    let listen = raft_addr
        .or_else(|| peers.get(&nid).cloned())
        .ok_or_else(|| {
            format!(
                "cluster mode requires `--raft-addr <host:port>` (or `{nid}=<host:port>` in `--peer`)"
            )
        })?;
    peers.insert(nid, listen.clone());

    Ok(Some(RaftRuntimeOptions::new(
        cluster_name,
        nid,
        listen,
        peers,
        data_path.map(PathBuf::from),
    )))
}

fn parse_peer_spec(raw: &str) -> Result<(RaftNodeId, String), String> {
    let (id_str, addr) = raw
        .split_once('=')
        .ok_or_else(|| format!("invalid peer specification {raw:?}; expected `<id>=<host:port>`"))?;
    let id = id_str
        .trim()
        .parse::<u64>()
        .map_err(|_| format!("invalid peer node ID in {raw:?}; expected positive integer"))?;
    if id == 0 || addr.trim().is_empty() {
        return Err(format!("invalid peer specification {raw:?}"));
    }
    Ok((id, addr.trim().to_string()))
}

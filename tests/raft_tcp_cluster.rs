//! Three nodes elect a leader and replicate over the TCP transport (#1625).
//!
//! All three run in this process, each with its own listener, its own RocksDB
//! log and an in-memory applier, and they talk only over real sockets. The
//! test checks what the transport is for: a leader is elected, a write the
//! leader accepts reaches every node, and after the leader is stopped the
//! other two elect a new one and keep accepting writes.
//!
//! Stopping a process with SIGKILL is the 3-process test's job, later in
//! #1625; this one stops the leader's Raft and closes its listener.

// openraft's traits return its own `StorageError`, which is large; not ours to shrink.
#![allow(clippy::result_large_err)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use openraft::{BasicNode, Config, Raft, StorageError, StorageIOError};
use samyama::graph::{Node, NodeId};
use samyama::raft::log_store::RocksLogStore;
use samyama::raft::state_machine_v2::ReplicatedStateMachine;
use samyama::raft::transport::{serve, TcpNetwork};
use samyama::raft::types::{
    Applier, GraphLogId, GraphMembership, RowOp, TypeConfig, WriteEntry, WriteReply,
};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// Keeps the ids of the nodes written, which is all the test asks of it.
#[derive(Default)]
struct Ids(Mutex<(Option<GraphLogId>, GraphMembership, BTreeSet<u64>)>);

fn err(e: impl ToString) -> StorageError<u64> {
    StorageError::from(StorageIOError::write(&std::io::Error::other(e.to_string())))
}

impl Ids {
    fn written(&self) -> BTreeSet<u64> {
        self.0.lock().unwrap().2.clone()
    }
}

impl Applier for Ids {
    fn applied(&self) -> Result<(Option<GraphLogId>, GraphMembership), StorageError<u64>> {
        let s = self.0.lock().map_err(err)?;
        Ok((s.0, s.1.clone()))
    }

    fn apply(
        &self,
        log_id: &GraphLogId,
        entry: Option<&WriteEntry>,
        m: &GraphMembership,
    ) -> Result<WriteReply, StorageError<u64>> {
        let mut s = self.0.lock().map_err(err)?;
        let rows = entry.map(|e| e.rows.as_slice()).unwrap_or_default();
        for row in rows {
            if let RowOp::PutNode(n) = row {
                s.2.insert(n.id.as_u64());
            }
        }
        s.0 = Some(*log_id);
        s.1 = m.clone();
        Ok(WriteReply { rows: rows.len() })
    }

    #[allow(clippy::type_complexity)]
    fn export(&self) -> Result<(Vec<u8>, Option<GraphLogId>, GraphMembership), StorageError<u64>> {
        let s = self.0.lock().map_err(err)?;
        Ok((serde_json::to_vec(&s.2).map_err(err)?, s.0, s.1.clone()))
    }

    fn install(
        &self,
        data: &[u8],
        log_id: Option<&GraphLogId>,
        m: &GraphMembership,
    ) -> Result<(), StorageError<u64>> {
        let ids = serde_json::from_slice(data).map_err(err)?;
        *self.0.lock().map_err(err)? = (log_id.copied(), m.clone(), ids);
        Ok(())
    }
}

struct Member {
    raft: Raft<TypeConfig>,
    ids: Arc<Ids>,
    server: JoinHandle<()>,
    _dir: TempDir,
}

async fn start(id: u64, listener: TcpListener) -> Member {
    let config = Config {
        heartbeat_interval: 100,
        election_timeout_min: 300,
        election_timeout_max: 600,
        ..Default::default()
    };
    let dir = TempDir::new().unwrap();
    let log = RocksLogStore::open(dir.path().join("raft-log")).unwrap();
    let ids = Arc::new(Ids::default());
    let sm = ReplicatedStateMachine::new(Arc::clone(&ids));
    let raft = Raft::new(
        id,
        Arc::new(config.validate().unwrap()),
        TcpNetwork { id },
        log,
        sm,
    )
    .await
    .unwrap();
    let server = tokio::spawn(serve(listener, raft.clone()));
    Member {
        raft,
        ids,
        server,
        _dir: dir,
    }
}

fn write(id: u64) -> WriteEntry {
    WriteEntry {
        tenant: "default".into(),
        rows: vec![RowOp::PutNode(Node::new(NodeId::new(id), "Person"))],
    }
}

/// Wait until every member in `on` has applied a write of node `id`.
async fn reaches(members: &BTreeMap<u64, Member>, on: &[u64], id: u64) {
    for _ in 0..100 {
        if on.iter().all(|m| members[m].ids.written().contains(&id)) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("node {id} did not reach all of {on:?}");
}

async fn leader(members: &BTreeMap<u64, Member>, among: &[u64]) -> u64 {
    let m = members[&among[0]]
        .raft
        .wait(Some(Duration::from_secs(10)))
        .metrics(
            |m| m.current_leader.is_some_and(|l| among.contains(&l)),
            "a leader among the running members",
        )
        .await
        .unwrap();
    m.current_leader.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_nodes_elect_replicate_and_fail_over_over_tcp() {
    let mut listeners = BTreeMap::new();
    let mut addrs = BTreeMap::new();
    for id in 1..=3u64 {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        addrs.insert(id, BasicNode::new(l.local_addr().unwrap().to_string()));
        listeners.insert(id, l);
    }
    let mut members = BTreeMap::new();
    for (id, l) in listeners {
        members.insert(id, start(id, l).await);
    }
    members[&1].raft.initialize(addrs).await.unwrap();

    // A leader is elected and a write it accepts reaches all three.
    let first = leader(&members, &[1, 2, 3]).await;
    members[&first].raft.client_write(write(100)).await.unwrap();
    reaches(&members, &[1, 2, 3], 100).await;

    // The leader stops; the other two elect one of themselves and commit.
    let gone = members.remove(&first).unwrap();
    gone.server.abort();
    gone.raft.shutdown().await.unwrap();
    let rest: Vec<u64> = members.keys().copied().collect();
    let second = leader(&members, &rest).await;
    assert_ne!(second, first);
    members[&second]
        .raft
        .client_write(write(200))
        .await
        .unwrap();
    reaches(&members, &rest, 200).await;

    for m in members.into_values() {
        m.server.abort();
        m.raft.shutdown().await.unwrap();
    }
}

//! The Raft log and state machine pass openraft's own storage suite (#1625).
//!
//! `openraft::testing::Suite` is the conformance test openraft ships for a
//! storage implementation: vote and log persistence, truncation and purge,
//! the applied state and membership after each, and a snapshot built on one
//! store and installed on another. A hand-written test of the same ground
//! would test what its author thought openraft needs; this tests what it does.
//!
//! The applier here keeps rows in memory, so what it checks is the log store
//! and the state machine's bookkeeping. The graph's applier gets its own test.

// openraft's traits return its own `StorageError`, which is large; not ours to shrink.
#![allow(clippy::result_large_err)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use openraft::testing::{StoreBuilder, Suite};
use openraft::{StorageError, StorageIOError};
use samyama::graph::Node;
use samyama::raft::log_store::RocksLogStore;
use samyama::raft::state_machine_v2::ReplicatedStateMachine;
use samyama::raft::types::{
    Applier, GraphLogId, GraphMembership, RowOp, TypeConfig, WriteEntry, WriteReply,
};
use tempfile::TempDir;

#[derive(Default)]
struct State {
    applied: Option<GraphLogId>,
    membership: GraphMembership,
    nodes: BTreeMap<u64, Node>,
}

#[derive(Default)]
struct MemApplier(Mutex<State>);

fn err(e: impl ToString) -> StorageError<u64> {
    StorageError::from(StorageIOError::write(&std::io::Error::other(e.to_string())))
}

impl Applier for MemApplier {
    async fn applied(&self) -> Result<(Option<GraphLogId>, GraphMembership), StorageError<u64>> {
        let s = self.0.lock().map_err(err)?;
        Ok((s.applied, s.membership.clone()))
    }

    async fn apply(
        &self,
        log_id: &GraphLogId,
        entry: Option<&WriteEntry>,
        m: &GraphMembership,
    ) -> Result<WriteReply, StorageError<u64>> {
        let mut s = self.0.lock().map_err(err)?;
        let rows = entry.map_or(0, |e| e.rows.len());
        for row in entry.map(|e| e.rows.as_slice()).unwrap_or_default() {
            match row {
                RowOp::PutNode(n) => {
                    s.nodes.insert(n.id.as_u64(), n.clone());
                }
                RowOp::DeleteNode(id) => {
                    s.nodes.remove(id);
                }
                RowOp::PutEdge(_) | RowOp::DeleteEdge(_) => {}
            }
        }
        s.applied = Some(*log_id);
        s.membership = m.clone();
        Ok(WriteReply { rows })
    }

    #[allow(clippy::type_complexity)]
    async fn export(
        &self,
    ) -> Result<(Vec<u8>, Option<GraphLogId>, GraphMembership), StorageError<u64>> {
        let s = self.0.lock().map_err(err)?;
        let nodes: Vec<&Node> = s.nodes.values().collect();
        Ok((
            serde_json::to_vec(&nodes).map_err(err)?,
            s.applied,
            s.membership.clone(),
        ))
    }

    async fn install(
        &self,
        data: &[u8],
        log_id: Option<&GraphLogId>,
        m: &GraphMembership,
    ) -> Result<(), StorageError<u64>> {
        let nodes: Vec<Node> = serde_json::from_slice(data).map_err(err)?;
        let mut s = self.0.lock().map_err(err)?;
        s.nodes = nodes.into_iter().map(|n| (n.id.as_u64(), n)).collect();
        s.applied = log_id.copied();
        s.membership = m.clone();
        Ok(())
    }
}

struct Builder;

impl StoreBuilder<TypeConfig, RocksLogStore, ReplicatedStateMachine<MemApplier>, TempDir>
    for Builder
{
    async fn build(
        &self,
    ) -> Result<(TempDir, RocksLogStore, ReplicatedStateMachine<MemApplier>), StorageError<u64>>
    {
        let dir = TempDir::new().map_err(err)?;
        let log = RocksLogStore::open(dir.path().join("raft-log"))?;
        Ok((
            dir,
            log,
            ReplicatedStateMachine::new(Arc::new(MemApplier::default())),
        ))
    }
}

#[test]
fn the_log_store_and_state_machine_pass_openrafts_storage_suite() -> Result<(), StorageError<u64>> {
    Suite::test_all(Builder)
}

#[tokio::test]
async fn a_vote_survives_reopening_the_log() {
    // A vote that is gone after a restart lets a node vote twice in one term.
    use openraft::storage::RaftLogStorage;
    use openraft::Vote;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("raft-log");
    {
        let mut log = RocksLogStore::open(&path).unwrap();
        log.save_vote(&Vote::new(2, 1)).await.unwrap();
    }
    let mut log = RocksLogStore::open(&path).unwrap();
    assert_eq!(log.read_vote().await.unwrap(), Some(Vote::new(2, 1)));
}

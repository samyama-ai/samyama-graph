//! The openraft type configuration for a replicated graph (#1625, ADR-004).
//!
//! What Raft replicates is the rows a write produced, not the Cypher that
//! produced them. A statement is not deterministic across nodes --
//! `timestamp()`, `rand()` and `randomUUID()` answer differently on each, and
//! a follower that re-ran it would diverge from the leader -- so the leader
//! runs it once and ships the result: every node and edge it wrote, whole, and
//! every id it deleted. A follower applies those rows and nothing else.

// openraft's traits return its own `StorageError`, which is large; not ours to shrink.
#![allow(clippy::result_large_err)]

use std::future::Future;
use std::io::Cursor;

use openraft::{LogId, StorageError, StoredMembership};
use serde::{Deserialize, Serialize};

use crate::graph::{Edge, Node};

openraft::declare_raft_types!(
    /// The graph's Raft types: a [`WriteEntry`] in, a [`WriteReply`] out.
    pub TypeConfig:
        D = WriteEntry,
        R = WriteReply,
        NodeId = u64,
        Node = openraft::BasicNode,
        Entry = openraft::Entry<TypeConfig>,
        SnapshotData = Cursor<Vec<u8>>,
        AsyncRuntime = openraft::TokioRuntime,
);

/// One replicated row: a node or edge as it stands after the write, or an id
/// the write deleted.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum RowOp {
    PutNode(Node),
    DeleteNode(u64),
    PutEdge(Edge),
    DeleteEdge(u64),
}

/// The rows one committed write produced in one tenant, in the order they
/// were written. A node's edges are deleted before the node.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WriteEntry {
    pub tenant: String,
    pub rows: Vec<RowOp>,
}

/// What applying a [`WriteEntry`] did.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct WriteReply {
    /// Rows applied.
    pub rows: usize,
}

/// A Raft log id of this configuration.
pub type GraphLogId = LogId<u64>;
/// The membership a state machine has applied.
pub type GraphMembership = StoredMembership<u64, openraft::BasicNode>;

/// Where committed entries land: the graph and its durable state. Async,
/// because the graph sits behind the server's async store lock.
///
/// The one rule an implementation must keep is that the rows of an entry and
/// the log id that says it was applied reach disk together. Written apart, a
/// crash between them either loses an applied write (the id first) or applies
/// it twice on restart (the rows first) -- a node created twice, a counter
/// incremented twice.
pub trait Applier: Send + Sync + 'static {
    /// The last applied log id and membership, as durable state has them.
    fn applied(
        &self,
    ) -> impl Future<Output = Result<(Option<GraphLogId>, GraphMembership), StorageError<u64>>> + Send;

    /// Apply `entry`'s rows (none for a blank or membership entry) and record
    /// `log_id` and `membership` as applied, durably and together.
    fn apply(
        &self,
        log_id: &GraphLogId,
        entry: Option<&WriteEntry>,
        membership: &GraphMembership,
    ) -> impl Future<Output = Result<WriteReply, StorageError<u64>>> + Send;

    /// Everything applied so far, as bytes [`Applier::install`] can read, with
    /// the log id and membership those bytes include -- read together, since
    /// openraft builds a snapshot while entries are still being applied.
    #[allow(clippy::type_complexity)]
    fn export(
        &self,
    ) -> impl Future<
        Output = Result<(Vec<u8>, Option<GraphLogId>, GraphMembership), StorageError<u64>>,
    > + Send;

    /// Replace everything with `data` from [`Applier::export`], recording
    /// `log_id` and `membership` as applied in the same durable write.
    fn install(
        &self,
        data: &[u8],
        log_id: Option<&GraphLogId>,
        membership: &GraphMembership,
    ) -> impl Future<Output = Result<(), StorageError<u64>>> + Send;
}

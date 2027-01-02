//! openraft's state machine over an [`Applier`] (#1625).
//!
//! This layer only translates: openraft hands it committed entries in order,
//! and each becomes one [`Applier::apply`] call carrying the entry's rows (if
//! it has any), its log id and the membership in force after it. Whether the
//! rows and the id reach disk together is the applier's promise, not this
//! file's -- which is why the graph's applier, not this adapter, owns them.
//!
//! The current snapshot is kept in memory. One is rebuilt from the applier
//! whenever openraft asks, and openraft only purges log entries a snapshot
//! covers, so a restart that loses it loses nothing the log cannot replay.

// openraft's traits return its own `StorageError`, which is large; not ours to shrink.
#![allow(clippy::result_large_err)]

use std::io::Cursor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine, Snapshot, SnapshotMeta};
use openraft::{
    EntryPayload, OptionalSend, RaftLogId, StorageError, StorageIOError, StoredMembership,
};

use super::types::{Applier, GraphLogId, GraphMembership, TypeConfig, WriteReply};

type Entry = openraft::Entry<TypeConfig>;
type Meta = SnapshotMeta<u64, openraft::BasicNode>;
/// The current snapshot: its metadata and bytes.
type Current = Arc<Mutex<Option<(Meta, Vec<u8>)>>>;

/// The graph's Raft state machine.
pub struct ReplicatedStateMachine<A: Applier> {
    applier: Arc<A>,
    current: Current,
    builds: Arc<AtomicU64>,
}

impl<A: Applier> Clone for ReplicatedStateMachine<A> {
    fn clone(&self) -> Self {
        Self {
            applier: Arc::clone(&self.applier),
            current: Arc::clone(&self.current),
            builds: Arc::clone(&self.builds),
        }
    }
}

impl<A: Applier> ReplicatedStateMachine<A> {
    pub fn new(applier: Arc<A>) -> Self {
        Self {
            applier,
            current: Arc::default(),
            builds: Arc::default(),
        }
    }

    /// The applier entries land in.
    pub fn applier(&self) -> &Arc<A> {
        &self.applier
    }

    fn keep(&self, meta: Meta, data: Vec<u8>) {
        if let Ok(mut g) = self.current.lock() {
            *g = Some((meta, data));
        }
    }
}

impl<A: Applier> RaftSnapshotBuilder<TypeConfig> for ReplicatedStateMachine<A> {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<u64>> {
        let (data, last_log_id, last_membership) = self.applier.export().await?;
        let n = self.builds.fetch_add(1, Ordering::Relaxed);
        let snapshot_id = match last_log_id {
            Some(id) => format!("{}-{}-{n}", id.leader_id, id.index),
            None => format!("none-{n}"),
        };
        let meta = Meta {
            last_log_id,
            last_membership,
            snapshot_id,
        };
        self.keep(meta.clone(), data.clone());
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        })
    }
}

impl<A: Applier> RaftStateMachine<TypeConfig> for ReplicatedStateMachine<A> {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<GraphLogId>, GraphMembership), StorageError<u64>> {
        self.applier.applied().await
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<WriteReply>, StorageError<u64>>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let (_, mut membership) = self.applier.applied().await?;
        let mut replies = Vec::new();
        for entry in entries {
            let log_id = *entry.get_log_id();
            let rows = match entry.payload {
                EntryPayload::Blank => None,
                EntryPayload::Normal(w) => Some(w),
                EntryPayload::Membership(m) => {
                    membership = StoredMembership::new(Some(log_id), m);
                    None
                }
            };
            replies.push(
                self.applier
                    .apply(&log_id, rows.as_ref(), &membership)
                    .await?,
            );
        }
        Ok(replies)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<u64>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &Meta,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<u64>> {
        let data = snapshot.into_inner();
        self.applier
            .install(&data, meta.last_log_id.as_ref(), &meta.last_membership)
            .await?;
        self.keep(meta.clone(), data);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<u64>> {
        let g = self.current.lock().map_err(|e| {
            StorageError::from(StorageIOError::read(&std::io::Error::other(e.to_string())))
        })?;
        Ok(g.as_ref().map(|(meta, data)| Snapshot {
            meta: meta.clone(),
            snapshot: Box::new(Cursor::new(data.clone())),
        }))
    }
}

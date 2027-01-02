//! The Raft log, vote and committed id in RocksDB (#1625).
//!
//! A database of its own under the node's data directory, apart from the
//! graph's: the log is written on every append and truncated and purged by
//! openraft, and none of that should contend with the graph's column
//! families or appear in its backups. What must be atomic with the graph --
//! the id of the last applied entry -- is written with the graph's rows by the
//! [`Applier`](super::types::Applier), not here.
//!
//! Every write is synced before it is acknowledged: openraft counts an entry
//! towards a quorum once `append` reports it flushed, and a vote it cannot
//! read back after a crash lets a node vote twice in one term.

// openraft's traits return its own `StorageError`, which is large; not ours to shrink.
#![allow(clippy::result_large_err)]

use std::fmt::Debug;
use std::ops::{Bound, RangeBounds};
use std::path::Path;
use std::sync::Arc;

use openraft::storage::{LogFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::{OptionalSend, RaftLogId, StorageError, StorageIOError, Vote};
use rocksdb::{Direction, IteratorMode, WriteBatch, WriteOptions, DB};
use serde::de::DeserializeOwned;
use serde::Serialize;

use super::types::{GraphLogId, TypeConfig};

type Entry = openraft::Entry<TypeConfig>;

const VOTE: &[u8] = b"m:vote";
const COMMITTED: &[u8] = b"m:committed";
const PURGED: &[u8] = b"m:purged";
const LOG: u8 = b'l';

/// The key of entry `index`: big-endian, so RocksDB's order is the log's.
fn key(index: u64) -> [u8; 9] {
    let mut k = [LOG; 9];
    k[1..].copy_from_slice(&index.to_be_bytes());
    k
}

fn index_of(k: &[u8]) -> Option<u64> {
    (k.len() == 9 && k[0] == LOG).then(|| u64::from_be_bytes(k[1..].try_into().unwrap()))
}

/// The Raft log of one node, shared by its reader handles.
#[derive(Clone)]
pub struct RocksLogStore {
    db: Arc<DB>,
}

impl RocksLogStore {
    /// Open (or create) the log at `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError<u64>> {
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        let db =
            DB::open(&opts, path).map_err(|e| StorageError::from(StorageIOError::read_logs(&e)))?;
        Ok(Self { db: Arc::new(db) })
    }

    fn get<T: DeserializeOwned>(&self, k: &[u8]) -> Result<Option<T>, StorageError<u64>> {
        match self
            .db
            .get(k)
            .map_err(|e| StorageError::from(StorageIOError::read(&e)))?
        {
            Some(v) => serde_json::from_slice(&v)
                .map(Some)
                .map_err(|e| StorageError::from(StorageIOError::read(&e))),
            None => Ok(None),
        }
    }

    fn put<T: Serialize>(&self, k: &[u8], v: &T) -> Result<(), StorageError<u64>> {
        let v = serde_json::to_vec(v).map_err(|e| StorageError::from(StorageIOError::write(&e)))?;
        let mut batch = WriteBatch::default();
        batch.put(k, v);
        self.commit(batch)
            .map_err(|e| StorageError::from(StorageIOError::write(&e)))
    }

    fn commit(&self, batch: WriteBatch) -> Result<(), rocksdb::Error> {
        let mut opts = WriteOptions::default();
        opts.set_sync(true);
        self.db.write_opt(batch, &opts)
    }

    /// Delete entries `from..to` (half-open) in one synced write.
    fn delete_range(&self, from: u64, to: u64) -> Result<(), rocksdb::Error> {
        let mut batch = WriteBatch::default();
        batch.delete_range(key(from), key(to));
        self.commit(batch)
    }

    fn last_entry_id(&self) -> Result<Option<GraphLogId>, StorageError<u64>> {
        let mut it = self
            .db
            .iterator(IteratorMode::From(&key(u64::MAX), Direction::Reverse));
        match it.next() {
            Some(Ok((k, v))) if index_of(&k).is_some() => {
                let e: Entry = serde_json::from_slice(&v)
                    .map_err(|e| StorageError::from(StorageIOError::read_logs(&e)))?;
                Ok(Some(*e.get_log_id()))
            }
            Some(Err(e)) => Err(StorageError::from(StorageIOError::read_logs(&e))),
            _ => Ok(None),
        }
    }
}

impl RaftLogReader<TypeConfig> for RocksLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, StorageError<u64>> {
        let start = match range.start_bound() {
            Bound::Included(&s) => s,
            Bound::Excluded(&s) => s.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let mut out = Vec::new();
        for item in self
            .db
            .iterator(IteratorMode::From(&key(start), Direction::Forward))
        {
            let (k, v) = item.map_err(|e| StorageError::from(StorageIOError::read_logs(&e)))?;
            let Some(i) = index_of(&k) else { break };
            if !range.contains(&i) {
                break;
            }
            out.push(
                serde_json::from_slice(&v)
                    .map_err(|e| StorageError::from(StorageIOError::read_logs(&e)))?,
            );
        }
        Ok(out)
    }
}

impl RaftLogStorage<TypeConfig> for RocksLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<u64>> {
        let last_purged_log_id: Option<GraphLogId> = self.get(PURGED)?;
        let last_log_id = self.last_entry_id()?.or(last_purged_log_id);
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), StorageError<u64>> {
        self.put(VOTE, vote)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, StorageError<u64>> {
        self.get(VOTE)
    }

    async fn save_committed(
        &mut self,
        committed: Option<GraphLogId>,
    ) -> Result<(), StorageError<u64>> {
        self.put(COMMITTED, &committed)
    }

    async fn read_committed(&mut self) -> Result<Option<GraphLogId>, StorageError<u64>> {
        Ok(self.get::<Option<GraphLogId>>(COMMITTED)?.flatten())
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<TypeConfig>,
    ) -> Result<(), StorageError<u64>>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut batch = WriteBatch::default();
        for e in entries {
            let v = serde_json::to_vec(&e)
                .map_err(|e| StorageError::from(StorageIOError::write_logs(&e)))?;
            batch.put(key(e.get_log_id().index), v);
        }
        let done = self.commit(batch);
        let failed = done
            .as_ref()
            .err()
            .map(|e| StorageError::from(StorageIOError::write_logs(e)));
        callback.log_io_completed(done.map_err(std::io::Error::other));
        failed.map_or(Ok(()), Err)
    }

    async fn truncate(&mut self, log_id: GraphLogId) -> Result<(), StorageError<u64>> {
        self.delete_range(log_id.index, u64::MAX)
            .map_err(|e| StorageError::from(StorageIOError::write_logs(&e)))
    }

    async fn purge(&mut self, log_id: GraphLogId) -> Result<(), StorageError<u64>> {
        // The marker first: a crash after it and before the delete leaves
        // entries openraft no longer asks for, never a gap it does.
        self.put(PURGED, &log_id)?;
        self.delete_range(0, log_id.index + 1)
            .map_err(|e| StorageError::from(StorageIOError::write_logs(&e)))
    }
}

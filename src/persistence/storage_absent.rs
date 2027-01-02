//! What stands in for [`PersistentStorage`] in a build without the `rocksdb`
//! feature (#1692).
//!
//! RocksDB is a C++ library, and a browser build (HW-14) can neither compile
//! it nor use it: that tier reads a `.sgsnap` into memory. Without the feature
//! the engine keeps its whole in-memory side, and opening a data directory is
//! refused by name.
//!
//! [`PersistentStorage`] here has no values, so nothing can hold one: `open`
//! always answers [`StorageError::NotInThisBuild`], and every method that needs
//! an opened database is unreachable by construction rather than by a panic.
//! The signatures are `storage.rs`'s, so callers compile unchanged. Two of its
//! methods are left out because only its own tests call them or because they
//! return a RocksDB type: `create_snapshot` and `block_cache_capacities`.

use super::budget::StorageBudgetConfig;
use crate::graph::{Edge, Node};
use std::convert::Infallible;
use std::path::Path;
use thiserror::Error;

/// Storage errors
#[derive(Error, Debug)]
pub enum StorageError {
    /// The engine was built without RocksDB.
    #[error("persistent storage is not in this build: it was compiled without the `rocksdb` feature")]
    NotInThisBuild,
}

pub type StorageResult<T> = Result<T, StorageError>;

/// Persisted `.sgqueries` bytes and their uploaded SHA-256 (#2679).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredQueryCatalog {
    pub sha256: String,
    pub bytes: Vec<u8>,
}

/// Row writes staged for one commit. Never filled: staging needs a
/// [`PersistentStorage`].
#[derive(Default)]
pub struct RowBatch {}

impl RowBatch {
    pub fn len(&self) -> usize {
        0
    }

    pub fn is_empty(&self) -> bool {
        true
    }
}

/// RocksDB's write-stall figures. All zero: there is no RocksDB.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StallStats {
    pub write_stopped: bool,
    pub delayed_write_rate: u64,
    pub l0_files: u64,
    pub pending_compaction_bytes: u64,
    pub running_compactions: u64,
    pub running_flushes: u64,
    pub immutable_memtables: u64,
}

/// Persistent storage, which this build does not have.
pub struct PersistentStorage(Infallible);

/// This build has no persistent storage.
pub(super) fn available() -> StorageResult<()> {
    Err(StorageError::NotInThisBuild)
}

/// Is an acknowledged write forced to the platter? There is no platter.
pub fn fsync_enabled() -> bool {
    false
}

/// Methods on a value that cannot exist: the bodies are checked by the
/// compiler to be unreachable.
macro_rules! unreachable_methods {
    ($(fn $name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
        $(
            #[allow(unused_variables, clippy::too_many_arguments)]
            pub fn $name(&self, $($arg: $ty),*) -> $ret {
                match self.0 {}
            }
        )*
    };
}

impl PersistentStorage {
    /// Refused: see [`StorageError::NotInThisBuild`].
    pub fn open(path: impl AsRef<Path>) -> StorageResult<Self> {
        Self::open_with_budget(path, &StorageBudgetConfig::server())
    }

    /// Refused: see [`StorageError::NotInThisBuild`].
    pub fn open_with_budget(
        _path: impl AsRef<Path>,
        _budget: &StorageBudgetConfig,
    ) -> StorageResult<Self> {
        Err(StorageError::NotInThisBuild)
    }

    unreachable_methods! {
        fn budget() -> &StorageBudgetConfig;
        fn put_node(tenant: &str, node: &Node) -> StorageResult<()>;
        fn get_node(tenant: &str, node_id: u64) -> StorageResult<Option<Node>>;
        fn nodes_stored(tenant: &str, ids: &[u64]) -> StorageResult<Vec<Option<Node>>>;
        fn edges_stored(tenant: &str, ids: &[u64]) -> StorageResult<Vec<Option<Edge>>>;
        fn rows_exist(tenant: &str, edges: bool, ids: &[u64]) -> StorageResult<Vec<bool>>;
        fn put_edge(tenant: &str, edge: &Edge) -> StorageResult<()>;
        fn get_edge(tenant: &str, edge_id: u64) -> StorageResult<Option<Edge>>;
        fn delete_node(tenant: &str, node_id: u64) -> StorageResult<()>;
        fn delete_edge(tenant: &str, edge_id: u64) -> StorageResult<()>;
        fn stage_put_node(batch: &mut RowBatch, tenant: &str, node: &Node) -> StorageResult<()>;
        fn stage_put_edge(batch: &mut RowBatch, tenant: &str, edge: &Edge) -> StorageResult<()>;
        fn stage_delete_node(batch: &mut RowBatch, tenant: &str, node_id: u64) -> StorageResult<()>;
        fn stage_delete_edge(batch: &mut RowBatch, tenant: &str, edge_id: u64) -> StorageResult<()>;
        fn commit_rows(batch: &mut RowBatch) -> StorageResult<()>;
        fn stage_change_event(batch: &mut RowBatch, tenant: &str, offset: u64, event: &[u8]) -> StorageResult<()>;
        fn stage_change_meta(batch: &mut RowBatch, tenant: &str, meta: &[u8]) -> StorageResult<()>;
        fn stage_change_trim(batch: &mut RowBatch, tenant: &str, from: u64, to: u64) -> StorageResult<()>;
        fn change_meta(tenant: &str) -> StorageResult<Option<Vec<u8>>>;
        fn change_events(tenant: &str, after: u64, limit: usize) -> StorageResult<Vec<(u64, Vec<u8>)>>;
        fn stage_put_idempotency(batch: &mut RowBatch, tenant: &str, key: &str, record: &crate::idempotency::Record) -> StorageResult<()>;
        fn stage_delete_idempotency(batch: &mut RowBatch, tenant: &str, key: &str) -> StorageResult<()>;
        fn scan_idempotency(tenant: &str) -> StorageResult<Vec<(String, crate::idempotency::Record)>>;
        fn delete_idempotency(tenant: &str, key: &str) -> StorageResult<()>;
        fn flush() -> StorageResult<()>;
        fn stall_stats() -> StallStats;
        fn db_stats_text() -> Option<String>;
        fn put_index_catalog(tenant: &str, catalog: &crate::index::catalog::IndexCatalog) -> StorageResult<()>;
        fn get_index_catalog(tenant: &str) -> StorageResult<crate::index::catalog::IndexCatalog>;
        fn put_query_catalog(tenant: &str, sha256: &str, bytes: &[u8]) -> StorageResult<()>;
        fn get_query_catalog(tenant: &str) -> StorageResult<Option<StoredQueryCatalog>>;
        fn delete_query_catalog(tenant: &str) -> StorageResult<()>;
        fn scan_query_catalogs() -> StorageResult<Vec<(String, StoredQueryCatalog)>>;
        fn scan_nodes(tenant: &str) -> StorageResult<Vec<Node>>;
        fn scan_edges(tenant: &str) -> StorageResult<Vec<Edge>>;
        fn list_persisted_tenants() -> StorageResult<Vec<String>>;
        fn delete_graph(tenant: &str) -> StorageResult<()>;
    }
}

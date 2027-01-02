//! # Persistence Layer
//!
//! ## ACID guarantees
//!
//! Database persistence is built around the ACID properties:
//! - **Atomicity**: operations either fully complete or fully roll back — no partial writes
//! - **Consistency**: the database always moves from one valid state to another
//! - **Isolation**: concurrent transactions don't interfere with each other
//! - **Durability**: once a write is committed, it survives crashes and power loss
//!
//! ## Which log recovery reads (#1592)
//!
//! **RocksDB is the recovery source.** A restart loads every node and edge from
//! RocksDB ([`PersistenceManager::recover`]), and RocksDB replays its *own*
//! write-ahead log when it opens, so a write that reached RocksDB survives a
//! crash of this process; with `SAMYAMA_FSYNC=1` it also survives a crash of
//! the machine.
//!
//! Samyama's logical WAL (`wal/`, [`Wal`]) is **not** read at start-up and is
//! not part of recovery. It is a record of graph operations in the order they
//! were persisted, kept for audit, offline inspection and as the feed a future
//! replication or change-data-capture consumer would read. [`Wal::replay`]
//! exists for those readers. Deleting `wal/` loses no data, which
//! `tests/recovery_reads_rocksdb_alone.rs` pins.
//!
//! Both are written *after* the in-memory mutation, from the statement's write
//! log ([`PersistenceManager::apply_mutations`]): this is write-behind, not
//! write-ahead, and a crash between the mutation and that call loses the write
//! (`docs/ACID-GUARANTEES.md` §1).
//!
//! ## RocksDB
//!
//! RocksDB is Facebook's embedded key-value store, evolved from Google's LevelDB. It uses
//! an LSM-tree (Log-Structured Merge-tree) architecture optimized for write-heavy workloads:
//! writes go to an in-memory buffer (memtable), which periodically flushes to sorted disk
//! files (SSTables) that are compacted in the background. Column families provide logical
//! separation within a single database instance — each is an independent LSM-tree.
//!
//! ## Multi-tenancy
//!
//! Multiple isolated "tenants" share one database process. Each tenant gets its own RocksDB
//! column family (like a namespace), ensuring data isolation. Resource quotas (max nodes,
//! max edges, storage limits) prevent any single tenant from monopolizing shared resources.
//!
//! ## PersistenceManager
//!
//! The `PersistenceManager` orchestrates WAL + RocksDB + TenantManager. A
//! statement's changes are appended to the logical WAL and then put into RocksDB;
//! on start-up the in-memory graph is rebuilt from RocksDB alone. This comment
//! used to say the WAL was written first and replayed on start-up; neither has
//! been true (#1592).

pub mod budget;
pub mod cdc;
pub mod format;
pub mod health;
#[cfg(feature = "rocksdb")]
pub mod storage;
#[cfg(not(feature = "rocksdb"))]
#[path = "storage_absent.rs"]
pub mod storage;
pub mod tenant;
pub mod wal;
pub mod writer;

pub use budget::{RuntimeBudget, RuntimeProfile, StorageBudgetConfig};
pub use storage::{PersistentStorage, StallStats, StorageError, StorageResult};
pub use tenant::{
    ConnectionSlot, ResourceQuotas, ResourceUsage, Tenant, TenantError, TenantManager, TenantResult,
    AutoEmbedConfig, NLQConfig, AgentConfig, ToolConfig, LLMProvider,
};
pub use tenant::{AiBudget, AiSpend, MemoryLifetime};
pub use cdc::{ChangePage, ChangeReadError};
pub use wal::{Wal, WalEntry, WalError, WalResult};
pub use writer::{PersistedWriteError, PersistedWriter};

use crate::graph::{Edge, Node, PropertyMap, GraphStore};
use std::path::Path;
use std::sync::Arc;
// warn removed - was unused import causing compiler warning
use tracing::{info, warn};

/// Why [`PersistenceManager::commit_session_transaction_detailed`] refused a
/// COMMIT (#2241).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitRefusal {
    /// What the client of a COMMIT is told.
    pub message: String,
    /// Whether memory and disk still hold the same rows. True when the
    /// transaction was rolled back and the disk repaired; false when the
    /// rollback or the repair failed, which leaves part of the transaction in
    /// one and not the other until a restart.
    pub disk_matches_memory: bool,
}

/// Integrated persistence manager combining WAL, storage, and tenancy
pub struct PersistenceManager {
    /// Base path for all data
    base_path: std::path::PathBuf,
    /// RocksDB storage
    storage: Arc<PersistentStorage>,
    /// Write-Ahead Log
    wal: Arc<std::sync::Mutex<Wal>>,
    /// Tenant manager
    tenants: Arc<TenantManager>,
    /// Make the next `apply_mutations` fail. See that method.
    fail_next_apply: std::sync::atomic::AtomicBool,
    /// The change feed (#2025); off until a retention is set.
    cdc: cdc::ChangeFeed,
}

/// Each touched row as it was stored before a persist, for the change feed
/// to diff against (#2025).
#[derive(Default)]
struct Before {
    nodes: std::collections::HashMap<u64, Node>,
    edges: std::collections::HashMap<u64, Edge>,
}

impl PersistenceManager {
    /// Create a new persistence manager with the `server` storage budget.
    pub fn new(base_path: impl AsRef<Path>) -> Result<Self, PersistenceError> {
        Self::with_budget(base_path, &StorageBudgetConfig::server())
    }

    /// Create a persistence manager whose RocksDB is opened within `budget`
    /// (#2374).
    pub fn with_budget(
        base_path: impl AsRef<Path>,
        budget: &StorageBudgetConfig,
    ) -> Result<Self, PersistenceError> {
        let base_path = base_path.as_ref().to_path_buf();

        // A build without RocksDB refuses here, before it creates anything.
        storage::available()?;

        // Which format wrote this directory, asked before anything is created
        // or opened: a directory this engine refuses is left as it was found
        // (#1657).
        let found = format::check(&base_path)?;

        // Create subdirectories
        let storage_path = base_path.join("data");
        let wal_path = base_path.join("wal");
        let vector_path = base_path.join("vectors");

        std::fs::create_dir_all(&storage_path)?;
        std::fs::create_dir_all(&wal_path)?;
        std::fs::create_dir_all(&vector_path)?;

        info!("Initializing persistence manager at: {:?}", base_path);

        // Initialize storage
        let storage = PersistentStorage::open_with_budget(&storage_path, budget)?;
        info!("Storage initialized");

        // Initialize WAL
        let wal = Wal::new(&wal_path)?;
        info!("WAL initialized");

        // Initialize tenant manager
        let tenants = TenantManager::new();
        tenants.set_agent_memory_dir(crate::agent::memory_dir::AgentMemoryDir::for_data_path(
            Some(&base_path),
        ));
        info!("Tenant manager initialized");

        // Stamped only now, once both stores opened: a directory is marked as
        // this engine's format only when this engine could actually read it.
        format::stamp(&base_path, found)?;

        Ok(Self {
            base_path,
            storage: Arc::new(storage),
            wal: Arc::new(std::sync::Mutex::new(wal)),
            tenants: Arc::new(tenants),
            fail_next_apply: std::sync::atomic::AtomicBool::new(false),
            cdc: cdc::ChangeFeed::default(),
        })
    }

    /// Turn the change feed on, keeping the newest `events` events per
    /// tenant, or off with 0 (#2025). Off by default: see `cdc.rs`.
    pub fn set_cdc_retention(&self, events: u64) {
        self.cdc.set_retention(events);
    }

    /// Events the change feed keeps per tenant; 0 when it is off.
    pub fn cdc_retention(&self) -> u64 {
        self.cdc.retention()
    }

    /// Woken after every persist that added to the change feed, for a reader
    /// that waits for the next event rather than polling.
    pub fn change_notify(&self) -> &tokio::sync::Notify {
        self.cdc.notify()
    }

    /// The feed's committed position for `tenant`.
    fn feed_meta(&self, tenant: &str) -> Result<cdc::FeedMeta, PersistenceError> {
        self.cdc.meta_or_load(tenant, || match self.storage.change_meta(tenant)? {
            Some(bytes) => Ok(bincode::deserialize(&bytes)?),
            None => Ok(cdc::FeedMeta::default()),
        })
    }

    /// Up to `limit` of `tenant`'s committed change events with offsets above
    /// `after`, oldest first (#2025).
    ///
    /// `after = 0` reads from the beginning. When events after `after` have
    /// already been trimmed this says so, with the oldest offset still held,
    /// instead of returning the events that remain: a reader that resumed
    /// past a gap would have a copy that silently disagrees with the graph.
    pub fn read_changes(
        &self,
        tenant: &str,
        after: u64,
        limit: usize,
    ) -> Result<cdc::ChangePage, cdc::ChangeReadError> {
        use cdc::ChangeReadError;
        if self.cdc.retention() == 0 {
            return Err(ChangeReadError::Disabled);
        }
        let storage_err = |e: PersistenceError| ChangeReadError::Storage(e.to_string());
        let meta = self.feed_meta(tenant).map_err(storage_err)?;
        let trimmed = |m: &cdc::FeedMeta| ChangeReadError::Trimmed {
            after,
            oldest: m.first_offset,
            latest: m.next_offset - 1,
        };
        if after.saturating_add(1) < meta.first_offset {
            return Err(trimmed(&meta));
        }
        let rows = self
            .storage
            .change_events(tenant, after, limit.min(cdc::MAX_LIMIT))
            .map_err(|e| ChangeReadError::Storage(e.to_string()))?;
        // A trim can land between the position read above and the events: if
        // the first event is past `after + 1`, or the position has moved past
        // it, the reader would otherwise get a page with a hole in front.
        let now = self.feed_meta(tenant).map_err(storage_err)?;
        let first_returned = rows.first().map(|(o, _)| *o);
        if after.saturating_add(1) < now.first_offset
            || first_returned.is_some_and(|o| o > after.saturating_add(1) && o > now.first_offset)
        {
            return Err(trimmed(&now));
        }
        let mut events = Vec::with_capacity(rows.len());
        for (_, bytes) in &rows {
            events.push(
                serde_json::from_slice(bytes).map_err(|e| ChangeReadError::Storage(e.to_string()))?,
            );
        }
        let latest = (now.next_offset - 1).max(rows.last().map(|(o, _)| *o).unwrap_or(0));
        Ok(cdc::ChangePage { events, oldest: now.first_offset, latest })
    }

    /// Force the WAL's sync mode, overriding `SAMYAMA_FSYNC`.
    ///
    /// The benchmark that measures what fsync costs needs both modes in one
    /// process, on one host, alternated — two processes would be two hosts'
    /// worth of noise in a ratio between two numbers.
    ///
    /// Note this moves the **WAL** only. RocksDB's `WriteOptions` are fixed at
    /// open, so a measurement taken through this sees the WAL barrier and not
    /// the store's; that is stated in the example rather than hidden, because a
    /// cost that measures half the path is a cost that understates.
    #[doc(hidden)]
    pub fn set_wal_sync_for_test(&self, sync: bool) {
        wal::lock(&self.wal).set_sync_mode(sync);
    }

    /// Make the next [`Self::apply_mutations`] fail, once.
    ///
    /// Tests only, and `pub` because the durability tests are integration
    /// tests. Not settable from the environment on purpose: a switch that
    /// turns off durability should not be reachable by a stray variable on a
    /// production host.
    #[doc(hidden)]
    pub fn fail_next_apply_for_test(&self) {
        self.fail_next_apply
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Get tenant manager
    pub fn tenants(&self) -> &TenantManager {
        &self.tenants
    }

    /// Get a cloneable handle to the shared tenant registry (HA-09).
    pub fn tenants_arc(&self) -> Arc<TenantManager> {
        Arc::clone(&self.tenants)
    }

    /// The ceiling a statement against `tenant` is admitted under (#1483).
    ///
    /// The quota used to be checked here, inside `apply_mutations`, which runs
    /// after the statement has already written to the store. That made a breach
    /// a durability failure rather than a rejected write: the rows were in
    /// memory and not on disk, so `mark_degraded` fired and the whole process
    /// stopped accepting writes — including writes for labels and tenants that
    /// had nothing to do with the quota. It also made the ceiling soft by one
    /// batch, because the rows were counted only once they reached disk.
    ///
    /// Handing the numbers to the store before the statement runs turns the same
    /// limit into admission control. This call is two `O(1)` map reads and is
    /// made once per write statement, not once per row.
    ///
    /// `None` when the tenant is unknown or has no node or edge ceiling, which
    /// is the "admit everything" case and costs the store nothing.
    pub fn write_admission(&self, tenant: &str) -> Option<crate::graph::WriteAdmission> {
        let quotas = self.tenants.get_tenant(tenant).ok()?.quotas;
        if quotas.max_nodes.is_none() && quotas.max_edges.is_none() {
            return None;
        }
        let usage = self.tenants.get_usage(tenant).ok()?;
        Some(crate::graph::WriteAdmission {
            nodes_used: usage.node_count as u64,
            max_nodes: quotas.max_nodes.map(|v| v as u64),
            edges_used: usage.edge_count as u64,
            max_edges: quotas.max_edges.map(|v| v as u64),
        })
    }

    /// Start the background indexer for a store.
    ///
    /// Takes the shared handle rather than a borrow so auto-embed can write the
    /// embedding it computes back onto the node; without that the vector lives only in
    /// the in-memory index and the next rebuild drops it (#310).
    pub fn start_indexer(
        &self,
        store: Arc<tokio::sync::RwLock<GraphStore>>,
        receiver: tokio::sync::mpsc::UnboundedReceiver<crate::graph::event::IndexEvent>,
    ) {
        let tenant_manager = Arc::clone(&self.tenants);

        tokio::spawn(async move {
            let (vector_index, property_index) = {
                let guard = crate::store_lock::read(&store).await;
                (Arc::clone(&guard.vector_index), Arc::clone(&guard.property_index))
            };
            GraphStore::start_background_indexer_with_store(
                receiver,
                vector_index,
                property_index,
                tenant_manager,
                Some(store),
            ).await;
        });
    }

    /// Persist a node creation
    /// Persist a node exactly as given.
    ///
    /// **The caller owns the property merge.** This serialises `node.properties`,
    /// the row copy, and a node that arrived by snapshot import has an empty one —
    /// its values are in the column store (#545). Passing such a node here writes a
    /// node with no properties and reports success (#1129).
    ///
    /// Use `GraphStore::node_materialized(id)` to get a node whose row map holds
    /// every property wherever it lives, or use `apply_mutations`, which does that
    /// for you. Today nothing outside this module's own tests calls this; the
    /// contract is written down so that stays a choice rather than an accident.
    pub fn persist_create_node(&self, tenant: &str, node: &Node) -> Result<(), PersistenceError> {
        // Check tenant quota
        self.tenants.check_quota(tenant, "nodes")?;

        // Serialize properties
        let properties = bincode::serialize(&node.properties)?;

        // Write to WAL
        let entry = WalEntry::CreateNode {
            tenant: tenant.to_string(),
            node_id: node.id.as_u64(),
            labels: node.labels.iter().map(|l| l.as_str().to_string()).collect(),
            properties,
        };
        wal::lock(&self.wal).append(entry)?;

        // Write to storage
        self.storage.put_node(tenant, node)?;

        // Update usage
        self.tenants.increment_usage(tenant, "nodes", 1)?;

        Ok(())
    }

    /// Persist an edge creation
    pub fn persist_create_edge(&self, tenant: &str, edge: &Edge) -> Result<(), PersistenceError> {
        // Check tenant quota
        self.tenants.check_quota(tenant, "edges")?;

        // Serialize properties
        let properties = bincode::serialize(&edge.properties)?;

        // Write to WAL
        let entry = WalEntry::CreateEdge {
            tenant: tenant.to_string(),
            edge_id: edge.id.as_u64(),
            source: edge.source.as_u64(),
            target: edge.target.as_u64(),
            edge_type: edge.edge_type.as_str().to_string(),
            properties,
        };
        wal::lock(&self.wal).append(entry)?;

        // Write to storage
        self.storage.put_edge(tenant, edge)?;

        // Update usage
        self.tenants.increment_usage(tenant, "edges", 1)?;

        Ok(())
    }

    /// Persist a node deletion
    pub fn persist_delete_node(&self, tenant: &str, node_id: u64) -> Result<(), PersistenceError> {
        // Write to WAL
        let entry = WalEntry::DeleteNode {
            tenant: tenant.to_string(),
            node_id,
        };
        wal::lock(&self.wal).append(entry)?;

        // Write to storage
        self.storage.delete_node(tenant, node_id)?;

        // Update usage
        self.tenants.decrement_usage(tenant, "nodes", 1)?;

        Ok(())
    }

    /// Persist an edge deletion
    pub fn persist_delete_edge(&self, tenant: &str, edge_id: u64) -> Result<(), PersistenceError> {
        // Write to WAL
        let entry = WalEntry::DeleteEdge {
            tenant: tenant.to_string(),
            edge_id,
        };
        wal::lock(&self.wal).append(entry)?;

        // Write to storage
        self.storage.delete_edge(tenant, edge_id)?;

        // Update usage
        self.tenants.decrement_usage(tenant, "edges", 1)?;

        Ok(())
    }

    /// COMMIT the store's open session transaction, persisted first (#1274).
    ///
    /// The reply to COMMIT is a promise that the writes survive a restart, so
    /// they are written to disk before the transaction is closed. If that fails
    /// the transaction is rolled back instead, and whatever part of it already
    /// reached the disk is overwritten with the rolled-back state. Returns the
    /// commit version, or why the commit was refused.
    pub fn commit_session_transaction(&self, tenant: &str, store: &mut GraphStore) -> Result<u64, String> {
        self.commit_session_transaction_keyed(tenant, store, &Default::default())
    }

    /// [`Self::commit_session_transaction`], with idempotency records written in
    /// the same RocksDB commit as the transaction's rows (#2176), so a COMMIT is
    /// on disk as committed exactly when its writes are.
    pub fn commit_session_transaction_keyed(
        &self,
        tenant: &str,
        store: &mut GraphStore,
        keys: &crate::idempotency::PendingWrites,
    ) -> Result<u64, String> {
        self.commit_session_transaction_detailed_keyed(tenant, store, keys)
            .map_err(|refusal| refusal.message)
    }

    /// [`Self::commit_session_transaction`], saying also whether a refused
    /// commit left memory and disk in agreement (#2241).
    ///
    /// A refusal is usually clean: the transaction is rolled back and the disk
    /// repaired, so both hold the state from before it began and nothing needs
    /// to stop accepting writes. It is not clean when the rollback or the
    /// repair itself fails, and an in-process writer that has no client to
    /// tell has to know that, to mark the process degraded.
    pub fn commit_session_transaction_detailed(
        &self,
        tenant: &str,
        store: &mut GraphStore,
    ) -> Result<u64, CommitRefusal> {
        self.commit_session_transaction_detailed_keyed(tenant, store, &Default::default())
    }

    /// [`Self::commit_session_transaction_detailed`], with the idempotency
    /// records of [`Self::commit_session_transaction_keyed`] (#2176).
    fn commit_session_transaction_detailed_keyed(
        &self,
        tenant: &str,
        store: &mut GraphStore,
        keys: &crate::idempotency::PendingWrites,
    ) -> Result<u64, CommitRefusal> {
        use crate::graph::event::Mutation;
        let clean = |message: String| CommitRefusal { message, disk_matches_memory: true };
        if store.session_transaction_version().is_none() {
            return store.commit_session_transaction().map_err(|e| clean(e.to_string()));
        }
        let mutations = store.take_write_log();
        let failure = match self.apply_mutations_keyed(tenant, store, &mutations, keys) {
            Ok(_) => return store.commit_session_transaction().map_err(|e| clean(e.to_string())),
            Err(e) => e,
        };
        if let Err(e) = store.rollback_session_transaction() {
            return Err(CommitRefusal {
                message: format!("the transaction could not be persisted ({failure}) and its rollback failed: {e}"),
                disk_matches_memory: false,
            });
        }
        // Every entity the transaction or its rollback touched, as it now is.
        // One the rollback removed is a delete, since `apply_mutations` skips an
        // upsert of an absent entity and would leave it on disk.
        let repair: Vec<Mutation> = mutations
            .into_iter()
            .chain(store.take_write_log())
            .map(|m| match m {
                Mutation::NodeUpserted(id) if store.get_node(id).is_none() => Mutation::NodeDeleted(id),
                Mutation::EdgeUpserted(id) if store.get_edge(id).is_none() => Mutation::EdgeDeleted(id),
                m => m,
            })
            .collect();
        match self.apply_mutations(tenant, store, &repair) {
            Ok(_) => Err(clean(format!("the transaction could not be persisted and was rolled back: {failure}"))),
            Err(e) => Err(CommitRefusal {
                message: format!(
                    "the transaction could not be persisted ({failure}) and was rolled back in memory; \
                     restoring the disk also failed ({e}), so it may hold part of the transaction until restart"
                ),
                disk_matches_memory: false,
            }),
        }
    }

    /// Roll `store` back to checkpoint `version` and persist the rollback (#2093).
    ///
    /// A rollback is a write: it runs with the store's write log on, and what
    /// it journals goes through [`Self::apply_mutations`] like any statement.
    /// The log is left as it was found, on or off. If the persist fails the
    /// rollback stays in memory, which no longer matches the disk, so the
    /// server is marked degraded (`health::mark_degraded`) and the error says
    /// so. A refused rollback (`GraphError::RollbackConflict`, an unpinned
    /// checkpoint) changes nothing and persists nothing.
    pub fn rollback_to(
        &self,
        tenant: &str,
        store: &mut GraphStore,
        version: u64,
    ) -> Result<crate::graph::RollbackStats, String> {
        use crate::graph::event::Mutation;
        let was_logging = store.write_log_enabled();
        if !was_logging {
            store.enable_write_log();
        }
        let outcome = store.rollback_to(version);
        let mutations: Vec<Mutation> = store
            .take_write_log()
            .into_iter()
            .map(|m| match m {
                Mutation::NodeUpserted(id) if store.get_node(id).is_none() => Mutation::NodeDeleted(id),
                Mutation::EdgeUpserted(id) if store.get_edge(id).is_none() => Mutation::EdgeDeleted(id),
                m => m,
            })
            .collect();
        if !was_logging {
            store.disable_write_log();
        }
        let stats = outcome.map_err(|e| e.to_string())?;
        if let Err(e) = self.apply_mutations(tenant, store, &mutations) {
            let reason = format!(
                "rollback to checkpoint {version} applied in memory but could not be persisted: {e}"
            );
            health::mark_degraded(reason.clone());
            return Err(reason);
        }
        Ok(stats)
    }

    /// Persist a statement's changes, as recorded by [`GraphStore::take_write_log`] (#1094).
    ///
    /// This replaces reading durability off the *result* of a write query. That older
    /// call site walked the returned bindings for `Node`/`Edge` values, so what reached
    /// storage depended on the `RETURN` clause: `CREATE (:Person)` persisted nothing,
    /// and `DELETE` left the row on disk to be resurrected by the next restart. Every
    /// write returned success either way.
    ///
    /// The log carries ids, not payloads, so the final state of each touched entity is
    /// read from `store` here. Ids are coalesced to their last operation before anything
    /// is written: a node set five times in one statement is one write, and one created
    /// and then deleted is a delete of something never stored, which is a no-op rather
    /// than a resurrection. An `Upserted` id missing from the store was deleted later in
    /// the same statement and is skipped for the same reason.
    ///
    /// Returns the number of entities written.
    pub fn apply_mutations(
        &self,
        tenant: &str,
        store: &GraphStore,
        mutations: &[crate::graph::event::Mutation],
    ) -> Result<usize, PersistenceError> {
        self.apply_mutations_keyed(tenant, store, mutations, &Default::default())
    }

    /// [`Self::apply_mutations`], plus idempotency records written in the same
    /// RocksDB commit as the statement's last rows (#2176).
    ///
    /// A record is staged only if every row was: a key on disk means its write
    /// is on disk. A statement large enough to span several commits has its
    /// earlier rows on disk before the key, which is the order a crash must
    /// see -- a key without its write would turn a retry into a lost write.
    pub fn apply_mutations_keyed(
        &self,
        tenant: &str,
        store: &GraphStore,
        mutations: &[crate::graph::event::Mutation],
        keys: &crate::idempotency::PendingWrites,
    ) -> Result<usize, PersistenceError> {
        self.apply_mutations_marked(tenant, store, mutations, keys, None)
    }

    /// [`Self::apply_mutations`] for a replicated write (#1625): `applied`,
    /// the Raft state saying which log entry these rows are, is written in the
    /// same RocksDB commit as the last of them, as idempotency records are.
    /// A crash leaves either the rows and the marker, or a marker that still
    /// names the entry before -- and since a replicated row is the whole node
    /// or edge, re-applying a part-written entry on restart puts the same
    /// values again rather than adding to them.
    pub fn apply_replicated(
        &self,
        tenant: &str,
        store: &GraphStore,
        mutations: &[crate::graph::event::Mutation],
        applied: &[u8],
    ) -> Result<usize, PersistenceError> {
        self.apply_mutations_marked(tenant, store, mutations, &Default::default(), Some(applied))
    }

    /// The Raft state [`Self::apply_replicated`] last committed, if any.
    pub fn raft_applied(&self) -> Result<Option<Vec<u8>>, PersistenceError> {
        Ok(self.storage.raft_applied()?)
    }

    /// Remove the Raft state, before a snapshot replaces the graph: a crash
    /// part-way through the replacement must not leave a marker claiming
    /// entries the half-built graph does not have.
    pub fn clear_raft_applied(&self) -> Result<(), PersistenceError> {
        Ok(self.storage.clear_raft_applied()?)
    }

    fn apply_mutations_marked(
        &self,
        tenant: &str,
        store: &GraphStore,
        mutations: &[crate::graph::event::Mutation],
        keys: &crate::idempotency::PendingWrites,
        applied: Option<&[u8]>,
    ) -> Result<usize, PersistenceError> {
        // The one path auto-commit statements and transaction commits both
        // take to disk, so its USDT probes see every persist (#2219), and
        // `/metrics` counts it here so it cannot miss one (#2080). An empty
        // log is a read or a no-op write, not a persist.
        crate::usdt::persist_start(mutations.len());
        let started = std::time::Instant::now();
        let outcome = self.apply_mutations_uncounted(tenant, store, mutations, keys, applied);
        crate::usdt::persist_done(mutations.len(), started.elapsed(), outcome.is_err());
        if !mutations.is_empty() {
            health::record_persist(mutations.len(), outcome.is_ok());
        }
        outcome
    }

    fn apply_mutations_uncounted(
        &self,
        tenant: &str,
        store: &GraphStore,
        mutations: &[crate::graph::event::Mutation],
        keys: &crate::idempotency::PendingWrites,
        applied: Option<&[u8]>,
    ) -> Result<usize, PersistenceError> {
        use crate::graph::event::Mutation;
        use std::collections::HashMap;

        // A test hook, and deliberately not an environment variable: a switch
        // that turns off durability must not be reachable by a stray variable
        // in production. The durability path cannot be tested without a way to
        // make a write fail, and a read-only directory does not do it --
        // RocksDB buffers, so the failure surfaces somewhere else or not at
        // all. One relaxed load per persist, next to a RocksDB write.
        if self.fail_next_apply.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Err(PersistenceError::Io(std::io::Error::other(
                "injected failure (fail_next_apply_for_test)",
            )));
        }

        // Index definitions, before the rows of the same statement (#1477).
        //
        // Here rather than in a DDL-specific persist path because `CREATE INDEX`
        // produces no `Mutation` — the write log records rows — so a path that
        // only ran when there were mutations would never fire for the statement
        // that needs it. Every existing persist site calls this function, so all
        // of them get index durability without a fourth mechanism beside them.
        //
        // The flag is cleared after the write, not before: a failed write that
        // had already cleared it would lose the definition with nothing left to
        // say so.
        if store.index_catalog_is_dirty() {
            self.storage.put_index_catalog(tenant, &store.index_catalog())?;
            store.clear_index_catalog_dirty();
        }

        // Last operation wins, in order of first appearance. Order matters only for
        // reading a WAL by eye; correctness comes from each entry carrying final state.
        let mut order: Vec<(bool, u64)> = Vec::new();
        let mut last: HashMap<(bool, u64), bool> = HashMap::new(); // (is_edge, id) -> deleted
        for m in mutations {
            let (key, deleted) = match *m {
                Mutation::NodeUpserted(id) => ((false, id.as_u64()), false),
                Mutation::NodeDeleted(id) => ((false, id.as_u64()), true),
                Mutation::EdgeUpserted(id) => ((true, id.as_u64()), false),
                Mutation::EdgeDeleted(id) => ((true, id.as_u64()), true),
            };
            if last.insert(key, deleted).is_none() {
                order.push(key);
            }
        }

        // Existence for the whole batch, one batched read per kind of row
        // (#1109). It used to be a `get_node` per row, which read and decoded a
        // row only to learn whether it was there. Ids are unique after
        // coalescing, so no row of the batch can change another's answer.
        //
        // With the change feed on, the probe keeps the rows it reads (#2025):
        // the stored row is the state before this persist, and the feed's
        // events are the difference between it and the store. It is the same
        // single batched read per kind of row.
        let feed_on = self.cdc.retention() > 0 && !order.is_empty();
        if feed_on {
            // Creates and updates first, nodes before edges; then edge
            // deletes before node deletes. A reader applying the events in
            // order never sees an edge to a node it does not have. Stable, so
            // the order within each group is the order of first appearance.
            order.sort_by_key(|k| match (k.0, last[k]) {
                (false, false) => 0,
                (true, false) => 1,
                (true, true) => 2,
                (false, true) => 3,
            });
        }
        let mut before = Before::default();
        let mut exists: HashMap<(bool, u64), bool> = HashMap::with_capacity(order.len());
        for edges in [false, true] {
            let ids: Vec<u64> = order.iter().filter(|k| k.0 == edges).map(|k| k.1).collect();
            if ids.is_empty() {
                continue;
            }
            if !feed_on {
                let found = self.storage.rows_exist(tenant, edges, &ids)?;
                exists.extend(ids.into_iter().zip(found).map(|(id, f)| ((edges, id), f)));
            } else if edges {
                for (id, row) in ids.iter().zip(self.storage.edges_stored(tenant, &ids)?) {
                    exists.insert((true, *id), row.is_some());
                    before.edges.extend(row.map(|r| (*id, r)));
                }
            } else {
                for (id, row) in ids.iter().zip(self.storage.nodes_stored(tenant, &ids)?) {
                    exists.insert((false, *id), row.is_some());
                    before.nodes.extend(row.map(|r| (*id, r)));
                }
            }
        }

        // One quota check for the batch. An upsert of an id with no stored row
        // is counted as new even if the store has since dropped it, which can
        // only make this stricter. When it says the batch fits, no per-row
        // check could have failed; when it does not, every new id is checked
        // as before, so a refusal happens at the same row with the same error
        // and the rows ahead of it are written and counted as they were.
        let new_of = |edges: bool| {
            order
                .iter()
                .filter(|&&k| k.0 == edges && !last[&k] && !exists[&k])
                .count()
        };
        let (new_nodes, new_edges) = (new_of(false), new_of(true));
        let per_row = !self.tenants.admits_batch(tenant, new_nodes, new_edges);

        let mut usage = UsageDelta::default();
        let before = feed_on.then_some(&before);
        let result = self.write_batch(
            tenant, store, &order, &last, &exists, before, per_row, &mut usage, keys, applied,
        );
        // Counted even when a row failed: every row before it is on disk.
        let flushed = usage.flush(&self.tenants, tenant);
        let written = result?;
        flushed?;
        Ok(written)
    }

    /// The write loop of [`Self::apply_mutations`], under one WAL lock (#1109).
    ///
    /// Per row the order is what it always was — quota check, WAL record,
    /// storage write — and the WAL still gets one record per row, so its format
    /// and replay are unchanged; only the mutex is taken once rather than per
    /// row. Usage is collected in `usage` and applied once by the caller,
    /// unless `per_row` asks for the old behaviour of applying it row by row.
    ///
    /// The storage writes are **staged** and committed `ROWS_PER_COMMIT` at a
    /// time, as one RocksDB write each (#1666). They were one `put_cf` per row,
    /// and each of those is its own RocksDB log record and `write(2)` -- with
    /// `SAMYAMA_FSYNC=1`, its own fsync. Profiled under CH-PERF-WRITE's
    /// 1,000-node batches, persistence was 75% of a write request and the
    /// per-row `write(2)` alone 34%. A row's WAL record still precedes its
    /// storage write: the WAL append is immediate, the storage write lands at
    /// the next commit.
    ///
    /// A row that fails part-way still leaves every row before it on disk, as
    /// before: what was staged is committed before the error is returned.
    ///
    /// **The WAL is synced once per commit, not once per row.** Each row's
    /// record is appended without the durability barrier, and `Wal::sync` runs
    /// before every storage commit -- so a chunk's records are on disk before
    /// its rows are, and all of them before the statement is acknowledged. With
    /// `SAMYAMA_FSYNC=1` a 1,000-row statement was 1,000 fsyncs and ran at 50
    /// rows a second; it is now one (#1666). A sync that fails commits nothing:
    /// storage never gets ahead of a log that did not reach the disk.
    #[allow(clippy::too_many_arguments)]
    fn write_batch(
        &self,
        tenant: &str,
        store: &GraphStore,
        order: &[(bool, u64)],
        last: &std::collections::HashMap<(bool, u64), bool>,
        exists: &std::collections::HashMap<(bool, u64), bool>,
        before: Option<&Before>,
        per_row: bool,
        usage: &mut UsageDelta,
        keys: &crate::idempotency::PendingWrites,
        applied: Option<&[u8]>,
    ) -> Result<usize, PersistenceError> {
        let mut wal = wal::lock(&self.wal);
        // The feed's position is read under the WAL lock, which every persist
        // holds, so two persists of one tenant cannot take the same offsets.
        let mut feed = match before {
            Some(_) => Some(cdc::TxCursor::new(
                tenant,
                self.feed_meta(tenant)?,
                self.cdc.retention(),
            )),
            None => None,
        };
        let mut rows = storage::RowBatch::default();
        let result = self
            .stage_rows(
                tenant, store, order, last, exists, before, per_row, usage, &mut wal, &mut rows,
                &mut feed,
            )
            .and_then(|written| {
                self.stage_idempotency(keys, &mut rows)?;
                if let Some(a) = applied {
                    self.storage.stage_raft_applied(&mut rows, a)?;
                }
                Ok(written)
            });
        // The persist is complete: its last event says so. Not on a failure,
        // whose events stop where its rows do.
        if result.is_ok() {
            if let Some((offset, event)) = feed.as_ref().and_then(|f| f.commit_marker()) {
                self.storage
                    .stage_change_event(&mut rows, tenant, offset, &serde_json::to_vec(&event).map_err(std::io::Error::from)?)?;
            }
        }
        // Committed whether or not a row failed: the rows staged before the
        // failure are the ones the old per-row writes had already put on disk.
        // Their records first.
        let committed = self.commit_logged(&mut wal, &mut rows, &mut feed);
        if feed.as_ref().is_some_and(|f| f.wrote) {
            self.cdc.notify().notify_waiters();
        }
        let written = result?;
        committed?;
        Ok(written)
    }

    /// Stage idempotency records and the deletion of expired ones (#2176).
    fn stage_idempotency(
        &self,
        keys: &crate::idempotency::PendingWrites,
        rows: &mut storage::RowBatch,
    ) -> Result<(), PersistenceError> {
        for (tenant, key, record) in &keys.puts {
            self.storage
                .stage_put_idempotency(rows, tenant, key, record)?;
        }
        for (tenant, key) in &keys.deletes {
            self.storage.stage_delete_idempotency(rows, tenant, key)?;
        }
        Ok(())
    }

    /// Sync the WAL, then commit the staged rows: the order a crash must see.
    ///
    /// The change feed's events are in `rows` with the rows they describe;
    /// its new position and any trim are staged here, so they land in the
    /// same write, and the position is recorded as committed only after it.
    fn commit_logged(
        &self,
        wal: &mut Wal,
        rows: &mut storage::RowBatch,
        feed: &mut Option<cdc::TxCursor>,
    ) -> Result<(), PersistenceError> {
        if rows.is_empty() {
            return Ok(());
        }
        if let Some(f) = feed.as_mut().filter(|f| f.meta != f.committed) {
            if let Some((from, to)) = f.trim() {
                self.storage.stage_change_trim(rows, &f.tenant, from, to)?;
            }
            self.storage
                .stage_change_meta(rows, &f.tenant, &bincode::serialize(&f.meta)?)?;
        }
        wal.sync()?;
        self.storage.commit_rows(rows)?;
        // Once the batch is committed in RocksDB (the recovery source, #1592),
        // rotate full WAL segments and prune older closed segments so `wal/`
        // stays bounded under continuous churn (#2506).
        if let Err(e) = wal.rotate_and_prune_committed() {
            warn!("WAL post-commit segment rotation/prune warning: {e}");
        }
        if let Some(f) = feed.as_mut() {
            if f.meta != f.committed {
                f.wrote = true;
            }
            f.committed = f.meta;
            self.cdc.committed(&f.tenant, f.meta);
        }
        Ok(())
    }

    /// Stamp a row's change events and stage them beside it.
    fn stage_changes(
        &self,
        rows: &mut storage::RowBatch,
        feed: &mut Option<cdc::TxCursor>,
        events: impl FnOnce() -> Vec<serde_json::Value>,
    ) -> Result<(), PersistenceError> {
        let Some(f) = feed.as_mut() else { return Ok(()) };
        for body in events() {
            let (offset, event) = f.stamp(body);
            let bytes = serde_json::to_vec(&event).map_err(std::io::Error::from)?;
            self.storage.stage_change_event(rows, &f.tenant, offset, &bytes)?;
        }
        Ok(())
    }

    /// Rows a statement's storage writes are committed in. Bounds the memory a
    /// large statement holds staged; a 1,000-row batch is one commit.
    const ROWS_PER_COMMIT: usize = 10_000;

    #[allow(clippy::too_many_arguments)]
    fn stage_rows(
        &self,
        tenant: &str,
        store: &GraphStore,
        order: &[(bool, u64)],
        last: &std::collections::HashMap<(bool, u64), bool>,
        exists: &std::collections::HashMap<(bool, u64), bool>,
        before: Option<&Before>,
        per_row: bool,
        usage: &mut UsageDelta,
        wal: &mut Wal,
        rows: &mut storage::RowBatch,
        feed: &mut Option<cdc::TxCursor>,
    ) -> Result<usize, PersistenceError> {
        let mut written = 0usize;
        for &key in order {
            if rows.len() >= Self::ROWS_PER_COMMIT {
                self.commit_logged(wal, rows, feed)?;
            }
            let (is_edge, id) = key;
            let deleted = last[&key];
            let existed = exists[&key];
            match (is_edge, deleted) {
                (false, false) => {
                    // `node_materialized`, not `get_node`: a node that arrived by
                    // snapshot import has an **empty row copy** and holds its
                    // properties in the column store (#545). Serialising the row
                    // persisted only the keys a later `SET` happened to write back
                    // into it, so restore-a-snapshot, update-one-property, restart
                    // lost every property the update did not touch (#1129).
                    //
                    // Skipped when absent: deleted later in the same statement.
                    if let Some(node) = store.node_materialized(crate::graph::NodeId::new(id)) {
                        let node = &node;
                        // Before the write, not after: a refused node must not
                        // reach the disk (#1274).
                        if !existed && per_row {
                            self.tenants.check_quota(tenant, "nodes")?;
                        }
                        let properties = bincode::serialize(&node.properties)?;
                        wal.append_unsynced(WalEntry::CreateNode {
                            tenant: tenant.to_string(),
                            node_id: id,
                            labels: node.labels.iter().map(|l| l.as_str().to_string()).collect(),
                            properties,
                        })?;
                        self.storage.stage_put_node(rows, tenant, node)?;
                        self.stage_changes(rows, feed, || {
                            cdc::node_events(id, before.and_then(|b| b.nodes.get(&id)), Some(node))
                        })?;
                        if !existed {
                            usage.nodes.step(1);
                        }
                        written += 1;
                    }
                }
                (false, true) => {
                    if existed {
                        wal.append_unsynced(WalEntry::DeleteNode {
                            tenant: tenant.to_string(),
                            node_id: id,
                        })?;
                        self.storage.stage_delete_node(rows, tenant, id)?;
                        self.stage_changes(rows, feed, || {
                            cdc::node_events(id, before.and_then(|b| b.nodes.get(&id)), None)
                        })?;
                        usage.nodes.step(-1);
                        written += 1;
                    }
                }
                (true, false) => {
                    if let Some(edge) = store.get_edge(crate::graph::EdgeId::new(id)) {
                        if !existed && per_row {
                            self.tenants.check_quota(tenant, "edges")?;
                        }
                        let properties = bincode::serialize(&edge.properties)?;
                        wal.append_unsynced(WalEntry::CreateEdge {
                            tenant: tenant.to_string(),
                            edge_id: id,
                            source: edge.source.as_u64(),
                            target: edge.target.as_u64(),
                            edge_type: edge.edge_type.as_str().to_string(),
                            properties,
                        })?;
                        self.storage.stage_put_edge(rows, tenant, &edge)?;
                        self.stage_changes(rows, feed, || {
                            cdc::edge_events(id, before.and_then(|b| b.edges.get(&id)), Some(&edge))
                        })?;
                        if !existed {
                            usage.edges.step(1);
                        }
                        written += 1;
                    }
                }
                (true, true) => {
                    if existed {
                        wal.append_unsynced(WalEntry::DeleteEdge {
                            tenant: tenant.to_string(),
                            edge_id: id,
                        })?;
                        self.storage.stage_delete_edge(rows, tenant, id)?;
                        self.stage_changes(rows, feed, || {
                            cdc::edge_events(id, before.and_then(|b| b.edges.get(&id)), None)
                        })?;
                        usage.edges.step(-1);
                        written += 1;
                    }
                }
            }
            if per_row {
                usage.flush(&self.tenants, tenant)?;
            }
        }
        Ok(written)
    }

    /// Update node properties
    pub fn persist_update_node_properties(
        &self,
        tenant: &str,
        node_id: u64,
        properties: &PropertyMap,
    ) -> Result<(), PersistenceError> {
        self.persist_update_node_properties_versioned(tenant, node_id, properties, 0)
    }

    /// Persist node property update with MVCC version.
    pub fn persist_update_node_properties_versioned(
        &self,
        tenant: &str,
        node_id: u64,
        properties: &PropertyMap,
        version: u64,
    ) -> Result<(), PersistenceError> {
        let properties_bytes = bincode::serialize(properties)?;
        let entry = WalEntry::UpdateNodeProperties {
            tenant: tenant.to_string(),
            node_id,
            properties: properties_bytes,
            version,
        };
        wal::lock(&self.wal).append(entry)?;
        Ok(())
    }

    /// Persist edge property update with MVCC version.
    pub fn persist_update_edge_properties(
        &self,
        tenant: &str,
        edge_id: u64,
        properties: &PropertyMap,
        version: u64,
    ) -> Result<(), PersistenceError> {
        let properties_bytes = bincode::serialize(properties)?;
        let entry = WalEntry::UpdateEdgeProperties {
            tenant: tenant.to_string(),
            edge_id,
            properties: properties_bytes,
            version,
        };
        wal::lock(&self.wal).append(entry)?;
        Ok(())
    }

    /// List all tenants that have persisted data in RocksDB
    /// Drop a graph: its rows, and the usage counted against them.
    ///
    /// `GRAPH.DELETE` used to clear memory only (#1110). Three things then went
    /// wrong together, and all three are this function's job to prevent: the graph
    /// came back on restart; the id counters had been rewound, so later writes were
    /// persisted over rows still belonging to the deleted graph; and tenant usage
    /// kept counting rows nobody could see.
    ///
    /// Usage is assigned rather than decremented by a remembered count: after a drop
    /// the true count is zero whatever the counter had drifted to, and a counter that
    /// is already wrong cannot be corrected by subtracting from it.
    pub fn drop_graph(&self, tenant: &str) -> Result<(), PersistenceError> {
        self.storage.delete_graph(tenant)?;
        self.record_graph_dropped(tenant)?;
        self.storage.flush()?;
        self.tenants.set_usage(tenant, "nodes", 0)?;
        self.tenants.set_usage(tenant, "edges", 0)?;
        Ok(())
    }

    /// The change feed's record of a dropped graph (#2025): its events go
    /// with it, its offsets do not restart, and one `graph_dropped` event
    /// tells a reader to discard what it built from the ones before.
    fn record_graph_dropped(&self, tenant: &str) -> Result<(), PersistenceError> {
        let retention = self.cdc.retention();
        if retention == 0 {
            return Ok(());
        }
        let _wal = wal::lock(&self.wal);
        let mut feed = cdc::TxCursor::new(tenant, self.feed_meta(tenant)?, retention);
        let mut rows = storage::RowBatch::default();
        self.storage
            .stage_change_trim(&mut rows, tenant, feed.meta.first_offset, feed.meta.next_offset)?;
        feed.meta.first_offset = feed.meta.next_offset;
        let (offset, event) = feed.stamp(serde_json::json!({ "op": "graph_dropped", "commit": true }));
        let bytes = serde_json::to_vec(&event).map_err(std::io::Error::from)?;
        self.storage.stage_change_event(&mut rows, tenant, offset, &bytes)?;
        self.storage
            .stage_change_meta(&mut rows, tenant, &bincode::serialize(&feed.meta)?)?;
        self.storage.commit_rows(&mut rows)?;
        self.cdc.committed(tenant, feed.meta);
        self.cdc.notify().notify_waiters();
        Ok(())
    }

    pub fn list_persisted_tenants(&self) -> Result<Vec<String>, PersistenceError> {
        Ok(self.storage.list_persisted_tenants()?)
    }

    /// Recover from storage and WAL
    pub fn recover(&self, tenant: &str) -> Result<(Vec<Node>, Vec<Edge>), PersistenceError> {
        info!("Starting recovery for tenant: {}", tenant);

        // Load nodes from storage
        let nodes = self.storage.scan_nodes(tenant)?;
        info!("Recovered {} nodes from storage", nodes.len());

        // Load edges from storage
        let edges = self.storage.scan_edges(tenant)?;
        info!("Recovered {} edges from storage", edges.len());

        // Set, not increment. This used to add the graph's whole size to the
        // counter on every call, so a second recover for the same tenant counted
        // every row twice — and the counter gates `check_quota`, so an unchanged
        // graph drifted toward refusing writes (#1113). What was just read from
        // storage *is* the count.
        self.tenants.set_usage(tenant, "nodes", nodes.len())?;
        self.tenants.set_usage(tenant, "edges", edges.len())?;

        Ok((nodes, edges))
    }

    /// A tenant's index declarations, as last persisted.
    ///
    /// Empty for a database written before #1477, and empty is the pre-#1477
    /// behaviour: no index is declared and every query still answers correctly,
    /// just without an index.
    pub fn load_index_catalog(
        &self,
        tenant: &str,
    ) -> Result<crate::index::catalog::IndexCatalog, PersistenceError> {
        Ok(self.storage.get_index_catalog(tenant)?)
    }

    /// Write a store's index declarations now, without waiting for a statement
    /// that changes rows.
    pub fn persist_index_catalog(
        &self,
        tenant: &str,
        store: &GraphStore,
    ) -> Result<(), PersistenceError> {
        self.storage.put_index_catalog(tenant, &store.index_catalog())?;
        store.clear_index_catalog_dirty();
        Ok(())
    }

    /// Persist a graph's uploaded `.sgqueries` catalog bytes and SHA-256 (#2679).
    pub fn save_query_catalog(
        &self,
        tenant: &str,
        sha256: &str,
        bytes: &[u8],
    ) -> Result<(), PersistenceError> {
        Ok(self.storage.put_query_catalog(tenant, sha256, bytes)?)
    }

    /// Read one graph's persisted `.sgqueries` catalog `(sha256, bytes)` (#2679).
    pub fn load_query_catalog(
        &self,
        tenant: &str,
    ) -> Result<Option<(String, Vec<u8>)>, PersistenceError> {
        Ok(self
            .storage
            .get_query_catalog(tenant)?
            .map(|c| (c.sha256, c.bytes)))
    }

    /// Delete one graph's persisted `.sgqueries` catalog (#2679).
    pub fn delete_query_catalog(&self, tenant: &str) -> Result<(), PersistenceError> {
        Ok(self.storage.delete_query_catalog(tenant)?)
    }

    /// Scan all persisted `.sgqueries` catalogs `(tenant, sha256, bytes)` (#2679).
    pub fn load_all_query_catalogs(
        &self,
    ) -> Result<Vec<(String, String, Vec<u8>)>, PersistenceError> {
        Ok(self
            .storage
            .scan_query_catalogs()?
            .into_iter()
            .map(|(t, c)| (t, c.sha256, c.bytes))
            .collect())
    }

    /// Re-declare a tenant's indexes and build them from the rows already in
    /// `store` (#1477).
    ///
    /// **Call this after the rows are in.** `insert_recovered_node` maintains
    /// none of the three index registries, so declaring first leaves every index
    /// empty — and an empty vector index answers every search with no rows and
    /// no error, which is worse than the missing index it replaced.
    pub fn restore_index_catalog(
        &self,
        tenant: &str,
        store: &mut GraphStore,
    ) -> Result<crate::index::catalog::RestoredIndexes, PersistenceError> {
        let catalog = self.load_index_catalog(tenant)?;
        Ok(store.restore_index_catalog(&catalog))
    }

    /// Recover a tenant into a store the way a restart does: rows first, then
    /// the index definitions rebuilt from them (#1477).
    ///
    /// The one place that fixes the order. `recover` returns nodes and edges and
    /// says nothing about indexes, so every caller that used it rebuilt a store
    /// with no index in it; this is what they should call instead.
    pub fn recover_into(
        &self,
        tenant: &str,
        store: &mut GraphStore,
    ) -> Result<(usize, usize, crate::index::catalog::RestoredIndexes), PersistenceError> {
        let (nodes, edges) = self.recover(tenant)?;
        let (node_count, edge_count) = (nodes.len(), edges.len());
        for node in nodes {
            store.insert_recovered_node(node);
        }
        for edge in edges {
            if let Err(e) = store.insert_recovered_edge(edge) {
                warn!("edge recovery error for tenant {tenant}: {e}");
            }
        }
        // Recovery fills the label bitmaps one id at a time; run-encode them
        // once it is done (#2488). Size only: membership is unchanged.
        store.optimize_label_index();
        let indexes = self.restore_index_catalog(tenant, store)?;
        self.restore_idempotency(tenant, store)?;
        Ok((node_count, edge_count, indexes))
    }

    /// Reload a tenant's idempotency records, so a retry that arrives after a
    /// restart is still answered rather than run again (#2176). Records that
    /// expired while the server was down are deleted, not loaded.
    pub fn restore_idempotency(
        &self,
        tenant: &str,
        store: &mut GraphStore,
    ) -> Result<usize, PersistenceError> {
        let (now, ttl) = (crate::idempotency::now_ms(), crate::idempotency::ttl());
        let mut loaded = 0;
        for (key, record) in self.storage.scan_idempotency(tenant)? {
            if now.saturating_sub(record.created_ms) >= ttl.as_millis() as u64 {
                self.storage.delete_idempotency(tenant, &key)?;
            } else {
                store.idempotency_mut().restore(tenant, &key, record);
                loaded += 1;
            }
        }
        store.idempotency_mut().finish_restore();
        Ok(loaded)
    }

    /// Create a checkpoint and truncate pre-checkpoint logical WAL segments (#2506).
    pub fn checkpoint(&self) -> Result<(), PersistenceError> {
        info!("Creating checkpoint");

        // Flush WAL before flushing storage so both logs are caught up.
        wal::lock(&self.wal).flush()?;

        // Flush storage
        self.storage.flush()?;

        // Record checkpoint and delete pre-checkpoint WAL segments under one lock.
        {
            let mut wal = wal::lock(&self.wal);
            let sequence = wal.current_sequence();
            wal.checkpoint(sequence)?;
        }

        info!("Checkpoint created successfully");

        Ok(())
    }

    /// Override WAL segment rotation and retention limits (primarily for tests
    /// and embedded callers tuning `wal/` disk ceiling, #2506).
    pub fn set_wal_retention_limits(&self, max_segment_bytes: u64, max_retained_bytes: Option<u64>) {
        let mut wal = wal::lock(&self.wal);
        wal.set_max_segment_bytes(max_segment_bytes);
        wal.set_max_retained_bytes(max_retained_bytes);
    }

    /// Flush all pending writes
    pub fn flush(&self) -> Result<(), PersistenceError> {
        wal::lock(&self.wal).flush()?;
        self.storage.flush()?;
        Ok(())
    }

    /// Get storage reference
    pub fn storage(&self) -> &PersistentStorage {
        &self.storage
    }

    /// Save vector indices to disk
    pub fn checkpoint_vectors(&self, vector_index: &crate::vector::VectorIndexManager) -> Result<(), PersistenceError> {
        let vector_path = self.base_path.join("vectors");
        vector_index.checkpoint_all(&vector_path)
            .map_err(|e| PersistenceError::Io(std::io::Error::new(std::io::ErrorKind::Other, e.to_string())))
    }

    /// Load vector indices from disk
    pub fn recover_vectors(&self, vector_index: &crate::vector::VectorIndexManager) -> Result<(), PersistenceError> {
        let vector_path = self.base_path.join("vectors");
        vector_index.recover_checkpoint(&vector_path)
            .map(|_| ())
            .map_err(|e| PersistenceError::Io(std::io::Error::new(std::io::ErrorKind::Other, e.to_string())))
    }
}

/// Usage changes a batch has made and not yet applied (#1109).
#[derive(Debug, Default)]
struct UsageDelta {
    nodes: UsageRun,
    edges: UsageRun,
}

impl UsageDelta {
    /// Apply what has collected, and start again from nothing.
    fn flush(&mut self, tenants: &TenantManager, tenant: &str) -> Result<(), PersistenceError> {
        for (resource, run) in [("nodes", &mut self.nodes), ("edges", &mut self.edges)] {
            let taken = std::mem::take(run);
            if taken != UsageRun::default() {
                tenants.apply_usage_run(tenant, resource, taken.net, taken.low)?;
            }
        }
        Ok(())
    }
}

/// A run of `+1`/`-1` changes to one counter: their sum, and the lowest the
/// running sum went. The low point is what lets one update reproduce a
/// decrement that stopped at zero part way through.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct UsageRun {
    net: i64,
    low: i64,
}

impl UsageRun {
    fn step(&mut self, by: i64) {
        self.net += by;
        self.low = self.low.min(self.net);
    }
}

/// Persistence errors
#[derive(Debug, thiserror::Error)]
pub enum PersistenceError {
    #[error("Storage error: {0}")]
    Storage(#[from] StorageError),

    #[error("WAL error: {0}")]
    Wal(#[from] WalError),

    #[error("Tenant error: {0}")]
    Tenant(#[from] TenantError),

    #[error("Serialization error: {0}")]
    Serialization(#[from] bincode::Error),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    Format(#[from] format::FormatError),
}

pub type PersistenceResult<T> = Result<T, PersistenceError>;

#[cfg(test)]
mod tests {

    /// Nothing outside this module's tests may call the persistence functions that
    /// cannot merge a node's properties.
    ///
    /// `persist_create_node` and `PersistentStorage::put_node` serialise the row
    /// copy. A node from a snapshot import has an empty row copy and its values in
    /// the column store, so those functions write a node with no properties and
    /// report success — the loss in #1129, which reached a restart before anything
    /// noticed. `apply_mutations` merges first; a new caller that does not is the
    /// way the bug comes back.
    ///
    /// A doc comment says the contract. This one enforces it.
    #[test]
    fn nothing_persists_a_node_without_merging_its_properties() {
        let source = include_str!("mod.rs");
        let production = source
            .split("#[cfg(test)]")
            .next()
            .expect("mod.rs has a production region");

        let offenders: Vec<(usize, &str)> = production
            .lines()
            .enumerate()
            .filter(|(_, l)| {
                l.contains("persist_create_node(") || l.contains(".put_node(")
            })
            // The definition itself, and the one call inside it.
            .filter(|(_, l)| !l.contains("pub fn persist_create_node"))
            // `apply_mutations` is the merged path — it is fed `node_materialized`.
            .filter(|(i, _)| {
                let start = i.saturating_sub(25);
                !production.lines().collect::<Vec<_>>()[start..*i]
                    .iter()
                    .any(|l| l.contains("node_materialized"))
            })
            .map(|(i, l)| (i + 1, l.trim()))
            .collect();

        assert!(
            offenders.is_empty(),
            "these persist a node without merging its properties, so a node that \
             came from a snapshot import is written with none of them and the call \
             reports success (#1129). Pass `store.node_materialized(id)`, or route \
             the write through `apply_mutations`: {offenders:?}"
        );
    }
    use super::*;
    use crate::graph::{Label, NodeId, EdgeId, EdgeType, PropertyValue, PropertyMap};
    use tempfile::TempDir;

    #[test]
    fn test_persistence_manager_creation() {
        let temp_dir = TempDir::new().unwrap();
        let manager = PersistenceManager::new(temp_dir.path()).unwrap();
        assert!(manager.tenants().is_tenant_enabled("default"));
    }

    #[test]
    fn test_persist_node() {
        let temp_dir = TempDir::new().unwrap();
        let manager = PersistenceManager::new(temp_dir.path()).unwrap();

        let mut node = Node::new(NodeId::new(1), Label::new("Person"));
        node.set_property("name", "Alice");

        manager.persist_create_node("default", &node).unwrap();

        // Verify it was persisted
        let retrieved = manager.storage().get_node("default", 1).unwrap();
        assert!(retrieved.is_some());
    }

    #[test]
    fn test_recovery() {
        let temp_dir = TempDir::new().unwrap();

        // Create and persist some data
        {
            let manager = PersistenceManager::new(temp_dir.path()).unwrap();

            for i in 1..=5 {
                let node = Node::new(NodeId::new(i), Label::new("Person"));
                manager.persist_create_node("default", &node).unwrap();
            }

            manager.flush().unwrap();
        }

        // Recover in a new manager instance
        {
            let manager = PersistenceManager::new(temp_dir.path()).unwrap();
            let (nodes, _edges) = manager.recover("default").unwrap();
            assert_eq!(nodes.len(), 5);
        }
    }

    #[test]
    fn test_vector_index_persistence() {
        use crate::vector::{VectorIndexManager, DistanceMetric};
        use crate::graph::NodeId;

        let temp_dir = TempDir::new().unwrap();
        let manager = PersistenceManager::new(temp_dir.path()).unwrap();

        // Create and populate a vector index
        let vim = VectorIndexManager::new();
        vim.create_index("Person", "embedding", 3, DistanceMetric::Cosine).unwrap();
        vim.add_vector("Person", "embedding", NodeId::new(1), &vec![1.0, 0.0, 0.0]).unwrap();
        vim.add_vector("Person", "embedding", NodeId::new(2), &vec![0.0, 1.0, 0.0]).unwrap();
        vim.add_vector("Person", "embedding", NodeId::new(3), &vec![0.0, 0.0, 1.0]).unwrap();

        // Checkpoint vectors to disk
        manager.checkpoint_vectors(&vim).unwrap();

        // Load vectors into a fresh manager
        let vim2 = VectorIndexManager::new();
        manager.recover_vectors(&vim2).unwrap();

        // Verify search works after recovery
        let results = vim2.search("Person", "embedding", &[1.0, 0.1, 0.0], 2).unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, NodeId::new(1));
    }

    #[test]
    fn test_quota_enforcement() {
        let temp_dir = TempDir::new().unwrap();
        let manager = PersistenceManager::new(temp_dir.path()).unwrap();

        // Create tenant with small quota
        let mut quotas = ResourceQuotas::default();
        quotas.max_nodes = Some(3);
        manager.tenants().create_tenant(
            "limited".to_string(),
            "Limited Tenant".to_string(),
            Some(quotas),
        ).unwrap();

        // Should succeed for first 3 nodes
        for i in 1..=3 {
            let node = Node::new(NodeId::new(i), Label::new("Test"));
            manager.persist_create_node("limited", &node).unwrap();
        }

        // 4th should fail
        let node = Node::new(NodeId::new(4), Label::new("Test"));
        let result = manager.persist_create_node("limited", &node);
        assert!(result.is_err());
    }

    // ========== Batch 7: Additional Persistence Tests ==========

    #[test]
    fn test_persist_create_edge() {
        let temp_dir = TempDir::new().unwrap();
        let manager = PersistenceManager::new(temp_dir.path()).unwrap();

        // Create two nodes first
        let n1 = Node::new(NodeId::new(1), Label::new("Person"));
        let n2 = Node::new(NodeId::new(2), Label::new("Person"));
        manager.persist_create_node("default", &n1).unwrap();
        manager.persist_create_node("default", &n2).unwrap();

        // Create edge
        let edge = Edge::new(EdgeId::new(1), NodeId::new(1), NodeId::new(2), EdgeType::new("KNOWS"));
        let result = manager.persist_create_edge("default", &edge);
        assert!(result.is_ok());
    }

    #[test]
    fn test_persist_delete_node() {
        let temp_dir = TempDir::new().unwrap();
        let manager = PersistenceManager::new(temp_dir.path()).unwrap();

        let node = Node::new(NodeId::new(1), Label::new("Person"));
        manager.persist_create_node("default", &node).unwrap();

        let result = manager.persist_delete_node("default", 1);
        assert!(result.is_ok());
    }

    #[test]
    fn test_persist_delete_edge() {
        let temp_dir = TempDir::new().unwrap();
        let manager = PersistenceManager::new(temp_dir.path()).unwrap();

        let n1 = Node::new(NodeId::new(1), Label::new("A"));
        let n2 = Node::new(NodeId::new(2), Label::new("B"));
        manager.persist_create_node("default", &n1).unwrap();
        manager.persist_create_node("default", &n2).unwrap();

        let edge = Edge::new(EdgeId::new(1), NodeId::new(1), NodeId::new(2), EdgeType::new("E"));
        manager.persist_create_edge("default", &edge).unwrap();

        let result = manager.persist_delete_edge("default", 1);
        assert!(result.is_ok());
    }

    #[test]
    fn test_persist_update_node_properties() {
        let temp_dir = TempDir::new().unwrap();
        let manager = PersistenceManager::new(temp_dir.path()).unwrap();

        let node = Node::new(NodeId::new(1), Label::new("Person"));
        manager.persist_create_node("default", &node).unwrap();

        let mut props = PropertyMap::new();
        props.insert("name".to_string(), PropertyValue::String("Alice".to_string()));

        let result = manager.persist_update_node_properties("default", 1, &props);
        assert!(result.is_ok());
    }

    #[test]
    fn test_list_persisted_tenants() {
        let temp_dir = TempDir::new().unwrap();
        let manager = PersistenceManager::new(temp_dir.path()).unwrap();

        // Persist to default tenant
        let node = Node::new(NodeId::new(1), Label::new("Test"));
        manager.persist_create_node("default", &node).unwrap();

        let tenants = manager.list_persisted_tenants();
        assert!(tenants.is_ok());
    }
}

#[cfg(test)]
#[path = "persistence_cov_tests.rs"]
mod cov_tests;

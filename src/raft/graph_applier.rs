//! The graph's [`Applier`]: committed entries into the store and onto disk (#1625).
//!
//! An entry's rows go into the in-memory store first, then to RocksDB through
//! the same persist path a local write takes -- WAL, change feed, quota usage
//! and all -- with one addition: the Raft state saying which entry this was is
//! staged in the commit that carries the entry's last rows
//! ([`PersistenceManager::apply_replicated`]). So the log id never reaches disk
//! without its rows, and a restart resumes from the entry after the last one
//! whose rows are all there.
//!
//! A row is a whole node or edge, not a change to one, so putting it is
//! idempotent: a node that already exists is brought to the row's labels and
//! properties, and one that does not is created with the row's id. That is
//! what makes a crash in the middle of a large entry harmless -- the entry is
//! applied again on restart and lands on the same values.
//!
//! One node replicates one graph (`tenant`). The write path proposes entries
//! for that graph only; an entry for another is refused rather than written
//! where no snapshot would carry it.

// openraft's traits return its own `StorageError`, which is large; not ours to shrink.
#![allow(clippy::result_large_err)]

use std::sync::{Arc, Mutex};

use openraft::{StorageError, StorageIOError};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use super::types::{Applier, GraphLogId, GraphMembership, RowOp, WriteEntry, WriteReply};
use crate::graph::event::Mutation;
use crate::graph::{Edge, EdgeId, GraphError, GraphStore, Node, NodeId};
use crate::persistence::PersistenceManager;

/// What is on disk beside the rows: the last applied entry and membership.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Applied {
    log_id: Option<GraphLogId>,
    membership: GraphMembership,
}

/// A snapshot: every node and edge of the graph.
#[derive(Serialize, Deserialize)]
struct Image {
    nodes: Vec<Node>,
    edges: Vec<Edge>,
}

fn sm_err(e: impl std::fmt::Display) -> StorageError<u64> {
    StorageError::from(StorageIOError::write_state_machine(&std::io::Error::other(
        e.to_string(),
    )))
}

/// The graph a Raft node replicates.
pub struct GraphApplier {
    tenant: String,
    store: Arc<RwLock<GraphStore>>,
    persistence: Arc<PersistenceManager>,
    /// The state last committed, read once at open and kept beside the
    /// store: it changes only under the store's write lock, so a reader
    /// holding the read lock sees the rows and the id that go together.
    applied: Mutex<Applied>,
}

impl GraphApplier {
    /// Replicate `tenant` of `store`, resuming from the state `persistence`
    /// last committed. `store` must already hold what `persistence` recovered.
    pub fn open(
        tenant: impl Into<String>,
        store: Arc<RwLock<GraphStore>>,
        persistence: Arc<PersistenceManager>,
    ) -> Result<Self, StorageError<u64>> {
        let applied = match persistence.raft_applied().map_err(sm_err)? {
            Some(bytes) => serde_json::from_slice(&bytes).map_err(sm_err)?,
            None => Applied::default(),
        };
        Ok(Self {
            tenant: tenant.into(),
            store,
            persistence,
            applied: Mutex::new(applied),
        })
    }

    fn current(&self) -> Result<Applied, StorageError<u64>> {
        Ok(self.applied.lock().map_err(sm_err)?.clone())
    }

    /// Persist `mutations` of `store` with `applied` as the new state, and
    /// keep it.
    fn commit(
        &self,
        store: &GraphStore,
        mutations: &[Mutation],
        applied: Applied,
    ) -> Result<usize, StorageError<u64>> {
        let marker = serde_json::to_vec(&applied).map_err(sm_err)?;
        let n = self
            .persistence
            .apply_replicated(&self.tenant, store, mutations, &marker)
            .map_err(sm_err)?;
        *self.applied.lock().map_err(sm_err)? = applied;
        Ok(n)
    }
}

impl Applier for GraphApplier {
    async fn applied(&self) -> Result<(Option<GraphLogId>, GraphMembership), StorageError<u64>> {
        let a = self.current()?;
        Ok((a.log_id, a.membership))
    }

    async fn apply(
        &self,
        log_id: &GraphLogId,
        entry: Option<&WriteEntry>,
        membership: &GraphMembership,
    ) -> Result<WriteReply, StorageError<u64>> {
        if let Some(e) = entry.filter(|e| e.tenant != self.tenant) {
            return Err(sm_err(format!(
                "entry {log_id} is for graph {:?}, and this node replicates {:?}",
                e.tenant, self.tenant
            )));
        }
        let rows = entry.map(|e| e.rows.as_slice()).unwrap_or_default();
        let mut store = crate::store_lock::write(&self.store).await;
        let mutations = apply_rows(&mut store, &self.tenant, rows).map_err(sm_err)?;
        // The rows are journalled above as ids; anything the setters added to
        // the store's own write log is the same ids, and would otherwise be
        // persisted again by the next local write.
        let _ = store.take_write_log();
        let applied = Applied {
            log_id: Some(*log_id),
            membership: membership.clone(),
        };
        self.commit(&store, &mutations, applied)?;
        Ok(WriteReply { rows: rows.len() })
    }

    async fn export(
        &self,
    ) -> Result<(Vec<u8>, Option<GraphLogId>, GraphMembership), StorageError<u64>> {
        let store = crate::store_lock::read(&self.store).await;
        let a = self.current()?;
        let nodes = store
            .all_nodes()
            .iter()
            .filter_map(|n| store.node_materialized(n.id))
            .collect();
        let image = Image {
            nodes,
            edges: store.all_edges(),
        };
        let data = serde_json::to_vec(&image).map_err(sm_err)?;
        Ok((data, a.log_id, a.membership))
    }

    async fn install(
        &self,
        data: &[u8],
        log_id: Option<&GraphLogId>,
        membership: &GraphMembership,
    ) -> Result<(), StorageError<u64>> {
        let image: Image = serde_json::from_slice(data).map_err(sm_err)?;
        let mut store = crate::store_lock::write(&self.store).await;
        // The marker goes first: a crash while the graph is being replaced
        // then restarts with no applied entry, and openraft sends the
        // snapshot again, rather than trusting a marker the graph is behind.
        self.persistence.clear_raft_applied().map_err(sm_err)?;
        self.persistence.drop_graph(&self.tenant).map_err(sm_err)?;
        store.clear();
        let mut mutations = Vec::with_capacity(image.nodes.len() + image.edges.len());
        for node in image.nodes {
            mutations.push(Mutation::NodeUpserted(node.id));
            store.insert_recovered_node(node);
        }
        for edge in image.edges {
            mutations.push(Mutation::EdgeUpserted(edge.id));
            store.insert_recovered_edge(edge).map_err(sm_err)?;
        }
        let _ = store.take_write_log();
        let applied = Applied {
            log_id: log_id.copied(),
            membership: membership.clone(),
        };
        self.commit(&store, &mutations, applied)?;
        Ok(())
    }
}

/// Put `rows` into `store`, returning the ids touched for persistence.
///
/// A put brings an existing node or edge to the row's state, so applying the
/// same rows twice leaves what applying them once did. A delete of something
/// already gone is a no-op, for the same reason.
pub fn apply_rows(
    store: &mut GraphStore,
    tenant: &str,
    rows: &[RowOp],
) -> Result<Vec<Mutation>, GraphError> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        match row {
            RowOp::PutNode(n) => {
                put_node(store, tenant, n.clone())?;
                out.push(Mutation::NodeUpserted(n.id));
            }
            RowOp::DeleteNode(id) => {
                let id = NodeId::new(*id);
                if store.has_node(id) {
                    store.delete_node(tenant, id)?;
                }
                out.push(Mutation::NodeDeleted(id));
            }
            RowOp::PutEdge(e) => {
                put_edge(store, e.clone())?;
                out.push(Mutation::EdgeUpserted(e.id));
            }
            RowOp::DeleteEdge(id) => {
                let id = EdgeId::new(*id);
                if store.get_edge(id).is_some() {
                    store.delete_edge(id)?;
                }
                out.push(Mutation::EdgeDeleted(id));
            }
        }
    }
    Ok(out)
}

fn put_node(store: &mut GraphStore, tenant: &str, node: Node) -> Result<(), GraphError> {
    let Some(have) = store.get_node(node.id).map(|n| n.labels.clone()) else {
        store.insert_recovered_node(node);
        return Ok(());
    };
    let id = node.id;
    for label in have.difference(&node.labels) {
        store.remove_label_from_node(id, label)?;
    }
    for label in node.labels.difference(&have) {
        store.add_label_to_node(tenant, id, label.clone())?;
    }
    let props = store.node_properties_full(id);
    for key in props.keys().filter(|k| !node.properties.contains_key(*k)) {
        store.remove_node_property(id, key);
    }
    for (key, value) in node.properties {
        if props.get(&key) != Some(&value) {
            store.set_node_property(tenant, id, key, value)?;
        }
    }
    Ok(())
}

fn put_edge(store: &mut GraphStore, edge: Edge) -> Result<(), GraphError> {
    // An edge's endpoints and type never change; only its properties can.
    let Some(have) = store.get_edge(edge.id) else {
        return store.insert_recovered_edge(edge);
    };
    let id = edge.id;
    for key in have
        .properties
        .keys()
        .filter(|k| !edge.properties.contains_key(*k))
    {
        store.remove_edge_property(id, key);
    }
    for (key, value) in edge.properties {
        if have.properties.get(&key) != Some(&value) {
            store.set_edge_property(id, key, value)?;
        }
    }
    Ok(())
}

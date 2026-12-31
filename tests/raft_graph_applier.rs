//! The graph's Raft applier: rows and log id on disk together (#1625).
//!
//! What a follower must get right is that after any restart its graph and its
//! "last applied" agree: the entries it says it applied are all in the graph,
//! and none after them. These tests apply entries through the applier, reopen
//! the database the way a restart does, and check both halves.

// openraft's traits return its own `StorageError`, which is large; not ours to shrink.
#![allow(clippy::result_large_err)]

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use openraft::testing::{log_id, StoreBuilder, Suite};
use openraft::StorageError;
use samyama::graph::{Edge, EdgeId, GraphStore, Label, Node, NodeId, PropertyValue};
use samyama::persistence::PersistenceManager;
use samyama::raft::graph_applier::GraphApplier;
use samyama::raft::log_store::RocksLogStore;
use samyama::raft::state_machine_v2::ReplicatedStateMachine;
use samyama::raft::types::{Applier, GraphMembership, RowOp, TypeConfig, WriteEntry};
use tempfile::TempDir;
use tokio::sync::RwLock;

const GRAPH: &str = "default";

/// Open the graph at `dir` the way a restart does: recover the rows, then
/// read the applied state beside them.
fn open(dir: &Path) -> (Arc<RwLock<GraphStore>>, GraphApplier) {
    let pm = Arc::new(PersistenceManager::new(dir).unwrap());
    let mut store = GraphStore::new();
    pm.recover_into(GRAPH, &mut store).unwrap();
    let store = Arc::new(RwLock::new(store));
    let applier = GraphApplier::open(GRAPH, Arc::clone(&store), pm).unwrap();
    (store, applier)
}

fn person(id: u64, name: &str, labels: &[&str]) -> Node {
    let mut n = Node::new(NodeId::new(id), "Person");
    for l in labels {
        n.labels.insert(Label::new(*l));
    }
    n.properties
        .insert("name".into(), PropertyValue::String(name.into()));
    n
}

fn knows(id: u64, from: u64, to: u64) -> Edge {
    let mut e = Edge::new(EdgeId::new(id), NodeId::new(from), NodeId::new(to), "KNOWS");
    e.properties
        .insert("since".into(), PropertyValue::Integer(2020));
    e
}

fn entry(rows: Vec<RowOp>) -> WriteEntry {
    WriteEntry {
        tenant: GRAPH.into(),
        rows,
    }
}

async fn name_of(store: &RwLock<GraphStore>, id: u64) -> Option<PropertyValue> {
    let s = store.read().await;
    s.node_properties_full(NodeId::new(id)).get("name").cloned()
}

async fn labels_of(store: &RwLock<GraphStore>, id: u64) -> BTreeSet<String> {
    let s = store.read().await;
    s.get_node(NodeId::new(id))
        .map(|n| n.labels.iter().map(|l| l.as_str().to_string()).collect())
        .unwrap_or_default()
}

#[tokio::test]
async fn replicated_writes_and_the_last_log_id_survive_a_restart() {
    let dir = TempDir::new().unwrap();
    let m = GraphMembership::default();
    {
        let (_, a) = open(dir.path());
        let rows = vec![
            RowOp::PutNode(person(1, "Ada", &[])),
            RowOp::PutNode(person(2, "Bo", &[])),
            RowOp::PutEdge(knows(10, 1, 2)),
        ];
        a.apply(&log_id(1, 1, 1), Some(&entry(rows)), &m)
            .await
            .unwrap();
        // An update of node 1 -- new name, a label added -- and the edge gone.
        let rows = vec![
            RowOp::PutNode(person(1, "Ada L.", &["Admin"])),
            RowOp::DeleteEdge(10),
        ];
        a.apply(&log_id(1, 1, 2), Some(&entry(rows)), &m)
            .await
            .unwrap();
    }

    let (store, a) = open(dir.path());
    assert_eq!(a.applied().await.unwrap().0, Some(log_id(1, 1, 2)));
    assert_eq!(
        name_of(&store, 1).await,
        Some(PropertyValue::String("Ada L.".into()))
    );
    assert_eq!(
        labels_of(&store, 1).await,
        BTreeSet::from(["Admin".to_string(), "Person".to_string()])
    );
    assert!(store.read().await.get_edge(EdgeId::new(10)).is_none());
    assert_eq!(store.read().await.node_count(), 2);
}

#[tokio::test]
async fn applying_an_entry_again_lands_on_the_same_values() {
    // What a restart does after a crash part-way through an entry's commits.
    let dir = TempDir::new().unwrap();
    let (store, a) = open(dir.path());
    let m = GraphMembership::default();
    let rows = vec![
        RowOp::PutNode(person(1, "Ada", &["Admin"])),
        RowOp::PutNode(person(2, "Bo", &[])),
        RowOp::PutEdge(knows(10, 1, 2)),
    ];
    for index in 1..=2 {
        a.apply(&log_id(1, 1, index), Some(&entry(rows.clone())), &m)
            .await
            .unwrap();
    }
    let s = store.read().await;
    assert_eq!(s.node_count(), 2);
    assert_eq!(s.all_edges().len(), 1);
    drop(s);
    assert_eq!(
        name_of(&store, 1).await,
        Some(PropertyValue::String("Ada".into()))
    );
}

#[tokio::test]
async fn a_snapshot_installs_the_same_graph_and_log_id_and_survives_a_restart() {
    let (from_dir, to_dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let m = GraphMembership::default();
    let (_, from) = open(from_dir.path());
    let rows = vec![
        RowOp::PutNode(person(1, "Ada", &[])),
        RowOp::PutNode(person(2, "Bo", &[])),
        RowOp::PutEdge(knows(10, 1, 2)),
    ];
    from.apply(&log_id(2, 1, 7), Some(&entry(rows)), &m)
        .await
        .unwrap();
    let (data, at, membership) = from.export().await.unwrap();

    {
        // The receiving node already has a node the snapshot does not.
        let (store, to) = open(to_dir.path());
        to.apply(
            &log_id(1, 1, 1),
            Some(&entry(vec![RowOp::PutNode(person(9, "Stale", &[]))])),
            &m,
        )
        .await
        .unwrap();
        to.install(&data, at.as_ref(), &membership).await.unwrap();
        assert!(!store.read().await.has_node(NodeId::new(9)));
    }

    let (store, to) = open(to_dir.path());
    assert_eq!(to.applied().await.unwrap().0, Some(log_id(2, 1, 7)));
    let s = store.read().await;
    assert_eq!(
        s.node_count(),
        2,
        "the stale node is gone after a restart too"
    );
    assert_eq!(s.all_edges().len(), 1);
    drop(s);
    assert_eq!(
        name_of(&store, 2).await,
        Some(PropertyValue::String("Bo".into()))
    );
}

#[tokio::test]
async fn an_entry_for_another_graph_is_refused() {
    let dir = TempDir::new().unwrap();
    let (store, a) = open(dir.path());
    let other = WriteEntry {
        tenant: "other".into(),
        rows: vec![RowOp::PutNode(person(1, "Ada", &[]))],
    };
    let refused = a
        .apply(&log_id(1, 1, 1), Some(&other), &GraphMembership::default())
        .await;
    assert!(refused.is_err());
    assert_eq!(store.read().await.node_count(), 0);
    assert_eq!(a.applied().await.unwrap().0, None);
}

struct Builder;

impl StoreBuilder<TypeConfig, RocksLogStore, ReplicatedStateMachine<GraphApplier>, TempDir>
    for Builder
{
    async fn build(
        &self,
    ) -> Result<(TempDir, RocksLogStore, ReplicatedStateMachine<GraphApplier>), StorageError<u64>>
    {
        let dir = TempDir::new().unwrap();
        let log = RocksLogStore::open(dir.path().join("raft-log"))?;
        let (_, applier) = open(&dir.path().join("graph"));
        Ok((dir, log, ReplicatedStateMachine::new(Arc::new(applier))))
    }
}

#[test]
fn the_graph_applier_passes_openrafts_storage_suite() -> Result<(), StorageError<u64>> {
    Suite::test_all(Builder)
}

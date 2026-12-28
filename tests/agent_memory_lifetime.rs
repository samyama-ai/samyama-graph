//! Agent memory lifetime and the `agent_memory/` folder (#2244).
//!
//! - an archived episode's payload is read back by `agent.memory.inspect_trace`;
//! - archiving and retention persist: after a restart the stub is still a
//!   stub, and a deleted episode is still gone;
//! - deleting a tenant deletes its `agent_memory/` files and no one else's;
//! - start-up removes files that were never committed.
//!
//! The persistence tests share the process-global degraded flag
//! (`persistence::health`), and one test sets the server's folder, which is
//! process-global too, so they run one at a time.

use samyama::agent::lifetime::{
    archive_episodes, run_retention, ArchiveReader, MemoryLifetime, DAY_MS, TIER_ARCHIVED,
};
use samyama::agent::memory::{record_decision, DecisionInput};
use samyama::agent::memory_dir::{self, AgentMemoryDir, Area};
use samyama::agent::smriti::{remember, EpisodeInput, RememberInput};
use samyama::graph::{GraphStore, NodeId, PropertyValue};
use samyama::persistence::{health, PersistedWriter, PersistenceManager};
use samyama::query::executor::Value;
use samyama::query::QueryEngine;
use std::sync::Arc;
use tokio::sync::RwLock;

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn serial() -> tokio::sync::MutexGuard<'static, ()> {
    let guard = SERIAL.lock().await;
    health::reset_for_test();
    guard
}

const TENANT: &str = "tenant-a";

fn open(dir: &std::path::Path) -> Arc<PersistenceManager> {
    let pm = PersistenceManager::new(dir).expect("persistence");
    pm.tenants()
        .create_tenant(TENANT.to_string(), TENANT.to_string(), None)
        .ok();
    Arc::new(pm)
}

fn turn(content: &str) -> RememberInput {
    RememberInput {
        episode: EpisodeInput {
            session_id: "s1".into(),
            content: content.into(),
            ..EpisodeInput::default()
        },
        ..RememberInput::default()
    }
}

/// Drop the manager, reopen the directory and load `tenant` into a store.
fn restart(dir: &std::path::Path, pm: Arc<PersistenceManager>) -> GraphStore {
    pm.checkpoint().unwrap();
    let pm =
        Arc::try_unwrap(pm).unwrap_or_else(|_| panic!("a handle to the manager is still alive"));
    drop(pm);
    let pm = open(dir);
    let mut store = GraphStore::new();
    pm.recover_into(TENANT, &mut store).expect("recover");
    store
}

#[tokio::test]
async fn inspect_trace_reads_an_archived_payload_back_and_the_stub_survives_a_restart() {
    let _g = serial().await;
    let data = tempfile::tempdir().unwrap();
    let pm = open(data.path());
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let writer = PersistedWriter::new(store.clone(), Some(pm.clone()));
    let folder = AgentMemoryDir::for_data_path(Some(data.path())).unwrap();

    let episode = remember(&writer, TENANT, turn("the user prefers window seats"))
        .await
        .unwrap()
        .episode_id;
    record_decision(
        &writer,
        TENANT,
        DecisionInput {
            session_id: "s1",
            trace_id: Some("trace-a"),
            parent_step_id: None,
            action: "book",
            rationale: "seat preference",
            evidence_node_ids: &[episode],
            outcome: "booked 14A",
        },
    )
    .await
    .unwrap();
    assert!(!folder.exists(), "remembering created agent_memory/");

    let archived = archive_episodes(&writer, &folder, TENANT, &[episode])
        .await
        .unwrap();
    assert_eq!(archived.episodes, vec![episode]);
    let file = archived.file.unwrap();
    assert!(file.starts_with("archive/tenant-a/"), "{file}");
    assert!(memory_dir::is_committed(&folder.root().join(&file)));

    // In RAM: a stub.
    {
        let g = store.read().await;
        assert_eq!(g.node_property(episode, "content"), None);
        assert_eq!(
            g.node_property(episode, "tier"),
            Some(PropertyValue::String(TIER_ARCHIVED.into()))
        );
    }

    // From Cypher: the evidence comes back whole.
    memory_dir::set_server_dir(Some(folder.clone()));
    let batch = {
        let g = store.read().await;
        QueryEngine::new()
            .execute(
                "CALL agent.memory.inspect_trace('trace-a') \
                 YIELD retrieved_context_nodes RETURN retrieved_context_nodes",
                &g,
            )
            .unwrap()
    };
    memory_dir::set_server_dir(None);
    let content = match batch.records[0].get("retrieved_context_nodes") {
        Some(Value::List(items)) => match &items[0] {
            Value::Node(id, node) => {
                assert_eq!(*id, episode);
                node.properties.get("content").cloned()
            }
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    };
    assert_eq!(
        content,
        Some(PropertyValue::String(
            "the user prefers window seats".into()
        ))
    );

    // After a restart the stub is still a stub, and still finds its payload.
    drop(writer);
    let recovered = restart(data.path(), pm);
    assert_eq!(recovered.node_property(episode, "content"), None);
    assert_eq!(
        recovered.node_property(episode, "archive_file"),
        Some(PropertyValue::String(file))
    );
    let payload = ArchiveReader::new(folder)
        .payload(&recovered, episode)
        .unwrap()
        .unwrap();
    assert_eq!(
        payload.get("content"),
        Some(&PropertyValue::String(
            "the user prefers window seats".into()
        ))
    );
}

#[tokio::test]
async fn retention_deletes_persist_and_prune_the_archive() {
    let _g = serial().await;
    let data = tempfile::tempdir().unwrap();
    let pm = open(data.path());
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let writer = PersistedWriter::new(store.clone(), Some(pm.clone()));
    let folder = AgentMemoryDir::for_data_path(Some(data.path())).unwrap();

    let old = remember(&writer, TENANT, turn("an old turn"))
        .await
        .unwrap()
        .episode_id;
    let kept = remember(&writer, TENANT, turn("a newer turn"))
        .await
        .unwrap()
        .episode_id;
    // Make `old` idle: what matters is its timestamps, not the clock.
    let created = |id: NodeId| async move {
        match store.read().await.node_property(id, "created_at") {
            Some(PropertyValue::Integer(t)) => t,
            other => panic!("{other:?}"),
        }
    };
    let t0 = created(old).await;
    writer
        .write(TENANT, |s| {
            for key in ["created_at", "last_used"] {
                s.set_node_property(TENANT, old, key, PropertyValue::Integer(t0 - 100 * DAY_MS))?;
            }
            Ok::<_, samyama::graph::GraphError>(())
        })
        .await
        .unwrap();
    archive_episodes(&writer, &folder, TENANT, &[old])
        .await
        .unwrap();

    let report = run_retention(
        &writer,
        Some(&folder),
        TENANT,
        &MemoryLifetime::default(),
        t0,
    )
    .await
    .unwrap();
    assert_eq!(report.retained.deleted, vec![old]);
    assert_eq!(report.pruned_files.len(), 1);
    assert!(!folder.root().join(&report.pruned_files[0]).exists());

    drop(writer);
    let recovered = restart(data.path(), pm);
    assert!(
        !recovered.has_node(old),
        "a deleted episode came back after a restart"
    );
    assert!(recovered.has_node(kept));
}

#[test]
fn deleting_a_tenant_deletes_its_agent_memory_files() {
    let data = tempfile::tempdir().unwrap();
    let pm = PersistenceManager::new(data.path()).unwrap();
    let folder = AgentMemoryDir::for_data_path(Some(data.path())).unwrap();
    for tenant in ["acme", "globex"] {
        pm.tenants()
            .create_tenant(tenant.to_string(), tenant.to_string(), None)
            .unwrap();
        for area in [Area::Archive, Area::Consolidation, Area::Queue] {
            let path = folder
                .tenant_dir(area, tenant)
                .unwrap()
                .join("2026-12")
                .join("f.sgsnap");
            folder.write_committed(&path, b"x").unwrap();
        }
        let snap = folder
            .tenant_dir(Area::Snapshots, tenant)
            .unwrap()
            .join(format!("{tenant}-memory-20261211-0900.sgsnap"));
        folder.write_committed(&snap, b"x").unwrap();
    }

    pm.tenants().delete_tenant("acme").unwrap();

    for area in [Area::Archive, Area::Consolidation, Area::Queue] {
        assert!(!folder.root().join(area.dir_name()).join("acme").exists());
        assert!(folder.root().join(area.dir_name()).join("globex").exists());
    }
    assert!(folder.memory_snapshots("acme").unwrap().is_empty());
    assert_eq!(folder.memory_snapshots("globex").unwrap().len(), 1);
}

#[test]
fn start_up_removes_uncommitted_files() {
    let data = tempfile::tempdir().unwrap();
    let folder = AgentMemoryDir::for_data_path(Some(data.path())).unwrap();
    let month = folder
        .tenant_dir(Area::Archive, TENANT)
        .unwrap()
        .join("2026-12");
    let committed = month.join("episodes-20261211-0900.sgsnap");
    folder.write_committed(&committed, b"whole").unwrap();
    // What a crash between the rename and the marker leaves.
    let unmarked = month.join("episodes-20261211-0901.sgsnap");
    std::fs::write(&unmarked, b"never committed").unwrap();
    // What a crash mid-write leaves.
    let partial = folder
        .tenant_dir(Area::Snapshots, TENANT)
        .unwrap()
        .join("tenant-a-memory-20261211-0900.sgsnap.tmp");
    // The folder is made on first use, and nothing has written a snapshot yet.
    std::fs::create_dir_all(partial.parent().unwrap()).unwrap();
    std::fs::write(&partial, b"hal").unwrap();

    let cleanup = folder.remove_uncommitted().unwrap();
    assert_eq!(cleanup.uncommitted.len(), 2);
    assert!(memory_dir::is_committed(&committed));
    assert!(!unmarked.exists());
    assert!(!partial.exists());
}

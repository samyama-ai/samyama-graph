//! Regression tests for #2506: `wal/` must stay bounded under continuous churn,
//! `Wal::checkpoint` / `PersistenceManager::checkpoint` must truncate pre-checkpoint
//! segments, and sequence numbers must stay monotonic across restarts.

use samyama::graph::GraphStore;
use samyama::persistence::{PersistenceManager, Wal, WalEntry};
use samyama::query::QueryEngine;
use std::path::{Path, PathBuf};

const TENANT: &str = "default";

fn wal_files(base: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(base.join("wal"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "log"))
        .collect();
    files.sort();
    files
}

fn wal_dir_bytes(base: &Path) -> u64 {
    wal_files(base)
        .iter()
        .filter_map(|p| std::fs::metadata(p).ok().map(|m| m.len()))
        .sum()
}

#[test]
fn churn_soak_keeps_wal_directory_bounded_without_manual_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let pm = PersistenceManager::new(dir.path()).unwrap();
    // 4 KiB segments, 8 KiB retained closed-segment budget.
    pm.set_wal_retention_limits(4_096, Some(8_192));

    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    store.enable_write_log();

    let payload = "x".repeat(256);
    for cycle in 0..120 {
        let create_q = format!(
            "CREATE (:Soak {{cycle: {cycle}, blob: '{payload}'}})-[:REL]->(:Soak {{cycle: {cycle}, blob: '{payload}'}})"
        );
        engine.execute_mut(&create_q, &mut store, TENANT).unwrap();
        let muts = store.take_write_log();
        pm.apply_mutations(TENANT, &store, &muts).unwrap();

        engine
            .execute_mut("MATCH (n:Soak) DETACH DELETE n", &mut store, TENANT)
            .unwrap();
        let muts = store.take_write_log();
        pm.apply_mutations(TENANT, &store, &muts).unwrap();
    }
    pm.flush().unwrap();

    // 120 cycles * ~700+ bytes/cycle > 84 KiB of raw logical WAL traffic, yet
    // post-commit rotation + pruning bounds `wal/` to ~2-3 small segments.
    let on_disk = wal_dir_bytes(dir.path());
    let logs = wal_files(dir.path());
    assert!(
        !logs.is_empty(),
        "at least the newest segment must remain on disk"
    );
    assert!(
        on_disk <= 16_384,
        "expected wal/ to stay bounded under <= 16 KiB, found {on_disk} bytes across {} files",
        logs.len()
    );

    drop(pm);
    let pm2 = PersistenceManager::new(dir.path()).unwrap();
    let mut recovered = GraphStore::new();
    let (nodes, edges, _) = pm2.recover_into(TENANT, &mut recovered).unwrap();
    assert_eq!((nodes, edges), (0, 0), "empty churn graph recovers empty");
}

#[test]
fn checkpoint_truncates_all_prior_wal_segments_and_keeps_recovery_whole() {
    let dir = tempfile::tempdir().unwrap();
    let pm = PersistenceManager::new(dir.path()).unwrap();
    pm.set_wal_retention_limits(2_048, None); // Rotate at 2 KiB, no auto-prune until checkpoint.

    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    store.enable_write_log();

    let payload = "y".repeat(200);
    for i in 0..40 {
        let q = format!("CREATE (:Item {{idx: {i}, data: '{payload}'}})");
        engine.execute_mut(&q, &mut store, TENANT).unwrap();
        let muts = store.take_write_log();
        pm.apply_mutations(TENANT, &store, &muts).unwrap();
    }
    pm.flush().unwrap();

    let before_bytes = wal_dir_bytes(dir.path());
    let before_files = wal_files(dir.path());
    assert!(
        before_files.len() >= 3 && before_bytes > 8_000,
        "expected multiple segments before checkpoint, got {} files ({} bytes)",
        before_files.len(),
        before_bytes
    );

    pm.checkpoint().unwrap();

    let after_files = wal_files(dir.path());
    let after_bytes = wal_dir_bytes(dir.path());
    assert_eq!(
        after_files.len(),
        1,
        "checkpoint must delete all pre-checkpoint segments, leaving only the checkpoint segment"
    );
    assert!(
        after_bytes < 256,
        "checkpoint segment should hold only the checkpoint marker, got {after_bytes} bytes"
    );

    // Verify the remaining segment replays cleanly and carries the Checkpoint marker at seq >= 40.
    let wal = Wal::new(dir.path().join("wal")).unwrap();
    let mut checkpoint_seq = None;
    wal.replay(0, |entry| {
        if let WalEntry::Checkpoint { sequence, .. } = entry {
            checkpoint_seq = Some(*sequence);
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(checkpoint_seq, Some(40));

    // And RocksDB recovery restores all 40 nodes intact.
    drop(pm);
    let pm2 = PersistenceManager::new(dir.path()).unwrap();
    let mut recovered = GraphStore::new();
    let (nodes, edges, _) = pm2.recover_into(TENANT, &mut recovered).unwrap();
    assert_eq!((nodes, edges), (40, 0));
}

#[test]
fn wal_sequence_stays_monotonic_across_restart_within_single_segment() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut wal = Wal::new(dir.path()).unwrap();
        for id in 1..=15 {
            let seq = wal
                .append(WalEntry::CreateNode {
                    tenant: TENANT.to_string(),
                    node_id: id,
                    labels: vec!["N".to_string()],
                    properties: vec![],
                })
                .unwrap();
            assert_eq!(seq, id);
        }
        wal.flush().unwrap();
    }

    let mut reopened = Wal::new(dir.path()).unwrap();
    assert_eq!(
        reopened.current_sequence(),
        15,
        "reopened WAL must resume from highest record sequence, not segment start filename"
    );
    let next = reopened
        .append(WalEntry::DeleteNode {
            tenant: TENANT.to_string(),
            node_id: 1,
        })
        .unwrap();
    assert_eq!(next, 16);
}

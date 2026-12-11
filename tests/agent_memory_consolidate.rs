//! `agent.memory.consolidate` / `undo_consolidation` (#2132, Samyama Smriti
//! Phase 4).
//!
//! - from Cypher: three sessions agreeing on a fact promote it, three good
//!   trajectories become a candidate procedural rule, the episodes are marked
//!   consolidated and drop out of default recall, and the run can be undone;
//! - a dry run reports the plan and writes nothing;
//! - persistence: a run written through the `PersistedWriter` survives a
//!   restart, and is undone from the recovered graph alone.
//!
//! The persistence test shares the process-global degraded flag
//! (`persistence::health`), so it takes the lock the other agent-memory
//! suites use for the same reason.

use samyama::agent::consolidate::{self, ConsolidateParams};
use samyama::graph::{GraphStore, PropertyValue};
use samyama::persistence::{health, PersistedWriter, PersistenceManager};
use samyama::query::{QueryEngine, RecordBatch};
use std::sync::Arc;
use tokio::sync::RwLock;

/// Episodes carry no tenant stamp before #2544, and an unstamped one is the
/// default tenant's.
const T: &str = "default";

fn write(engine: &QueryEngine, s: &mut GraphStore, q: &str) -> RecordBatch {
    engine
        .execute_mut(q, s, T)
        .unwrap_or_else(|e| panic!("{q}: {e}"))
}

fn read(engine: &QueryEngine, s: &GraphStore, q: &str) -> RecordBatch {
    engine.execute(q, s).unwrap_or_else(|e| panic!("{q}: {e}"))
}

fn int(batch: &RecordBatch, row: usize, column: &str) -> i64 {
    match batch.records[row].get(column).and_then(|v| v.as_property()) {
        Some(PropertyValue::Integer(i)) => *i,
        other => panic!("{column} was {other:?}"),
    }
}

fn text(batch: &RecordBatch, row: usize, column: &str) -> String {
    match batch.records[row].get(column).and_then(|v| v.as_property()) {
        Some(PropertyValue::String(s)) => s.clone(),
        other => panic!("{column} was {other:?}"),
    }
}

/// `session` says the patient is allergic to penicillin, after running
/// search then summarise for a trial lookup that scored 0.9.
fn remember(session: &str) -> String {
    format!(
        "CALL agent.memory.remember('{session}', \
           {{content: 'The patient is allergic to penicillin', observed_at: 1000, \
             task: 'look up the trial for {session}', tools: ['search', 'summarise'], \
             reward: 0.9, latency_ms: 120.0}}, \
           ['patient', 'penicillin'], \
           [{{subject: 'patient', relation: 'allergic_to', object: 'penicillin'}}])"
    )
}

fn seed(engine: &QueryEngine, s: &mut GraphStore) {
    for session in ["s1", "s2", "s3"] {
        write(engine, s, &remember(session));
    }
}

const CONSOLIDATE: &str = "CALL agent.memory.consolidate(null, null, null, false) \
     YIELD run_id, dry_run, consolidated_episodes, new_semantic_facts, \
           new_procedural_rules, remaining_episodes \
     RETURN run_id, dry_run, consolidated_episodes, new_semantic_facts, \
            new_procedural_rules, remaining_episodes";

/// How many episodes default recall returns for the allergy.
fn recalled_episodes(engine: &QueryEngine, s: &GraphStore) -> usize {
    read(
        engine,
        s,
        "CALL agent.memory.recall('allergic penicillin', null, null, null, 50, 0) \
         YIELD node, memory_tier WHERE memory_tier = 'episodic' RETURN node",
    )
    .records
    .len()
}

#[test]
fn consolidation_promotes_mines_and_undoes_from_cypher() {
    let engine = QueryEngine::new();
    let mut s = GraphStore::new();
    seed(&engine, &mut s);
    assert_eq!(recalled_episodes(&engine, &s), 3);

    let r = write(&engine, &mut s, CONSOLIDATE);
    assert_eq!(int(&r, 0, "consolidated_episodes"), 3, "{r:?}");
    assert_eq!(int(&r, 0, "new_semantic_facts"), 1);
    assert_eq!(int(&r, 0, "new_procedural_rules"), 1);
    assert_eq!(int(&r, 0, "remaining_episodes"), 0);
    let run_id = text(&r, 0, "run_id");

    let rule = read(
        &engine,
        &s,
        "MATCH (r:AgentProceduralRule)-[:DISTILLED_FROM]->(e:AgentEpisode) \
         RETURN r.status AS status, r.intent_pattern AS intent, r.support_count AS support, \
                count(e) AS episodes",
    );
    assert_eq!(text(&rule, 0, "status"), "candidate");
    assert_eq!(text(&rule, 0, "intent"), "look up the trial for");
    assert_eq!(int(&rule, 0, "support"), 3);
    assert_eq!(int(&rule, 0, "episodes"), 3);
    let fact = read(
        &engine,
        &s,
        "MATCH (f:AgentFact) RETURN f.source_count AS sources",
    );
    assert_eq!(int(&fact, 0, "sources"), 3);

    // The episodes are kept, but recall reads the fact instead.
    assert_eq!(recalled_episodes(&engine, &s), 0);
    let kept = read(
        &engine,
        &s,
        "MATCH (e:AgentEpisode) WHERE e.consolidated_at IS NOT NULL RETURN e",
    );
    assert_eq!(kept.records.len(), 3);

    let r = write(
        &engine,
        &mut s,
        &format!(
            "CALL agent.memory.undo_consolidation('{run_id}') \
             YIELD deleted_rules, deleted_edges RETURN deleted_rules, deleted_edges"
        ),
    );
    assert_eq!(int(&r, 0, "deleted_rules"), 1);
    assert_eq!(int(&r, 0, "deleted_edges"), 3);
    assert_eq!(recalled_episodes(&engine, &s), 3);
    let rules = read(&engine, &s, "MATCH (r:AgentProceduralRule) RETURN r");
    assert!(rules.records.is_empty());
}

#[test]
fn a_dry_run_reports_and_writes_nothing() {
    let engine = QueryEngine::new();
    let mut s = GraphStore::new();
    seed(&engine, &mut s);
    let (nodes, edges) = (s.node_count(), s.edge_count());
    let r = write(
        &engine,
        &mut s,
        "CALL agent.memory.consolidate(['s1', 's2', 's3'], 3, 0.7, true) \
         YIELD run_id, dry_run, consolidated_episodes RETURN run_id, dry_run, \
               consolidated_episodes",
    );
    assert_eq!(int(&r, 0, "consolidated_episodes"), 3);
    assert_eq!(
        r.records[0].get("dry_run").and_then(|v| v.as_property()),
        Some(&PropertyValue::Boolean(true))
    );
    assert_eq!((s.node_count(), s.edge_count()), (nodes, edges));
}

#[test]
fn consolidation_is_refused_on_the_read_path_and_bad_options_write_nothing() {
    let engine = QueryEngine::new();
    let mut s = GraphStore::new();
    seed(&engine, &mut s);
    assert!(engine.execute(CONSOLIDATE, &s).is_err());
    let nodes = s.node_count();
    let err = engine
        .execute_mut(
            "CALL agent.memory.consolidate(null, null, null, false, {independent_by: 'team'})",
            &mut s,
            T,
        )
        .unwrap_err()
        .to_string();
    assert!(err.contains("independent_by"), "{err}");
    let err = engine
        .execute_mut(
            "CALL agent.memory.consolidate(null, null, null, false, {min_sorces: 2})",
            &mut s,
            T,
        )
        .unwrap_err()
        .to_string();
    assert!(err.contains("min_sorces"), "{err}");
    assert_eq!(s.node_count(), nodes);
}

// ------------------------------------------------------------ persistence --

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn serial() -> tokio::sync::MutexGuard<'static, ()> {
    let guard = SERIAL.lock().await;
    health::reset_for_test();
    guard
}

#[tokio::test]
async fn a_run_survives_a_restart_and_is_undone_from_the_graph() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let pm = Arc::new(PersistenceManager::new(dir.path()).expect("persistence"));
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let writer = PersistedWriter::new(store.clone(), Some(pm.clone()));
    let engine = QueryEngine::new();
    for session in ["s1", "s2", "s3"] {
        writer
            .write(T, |s| {
                engine
                    .execute_mut(&remember(session), s, T)
                    .map_err(|e| e.to_string())
            })
            .await
            .expect("remember");
    }
    let done = consolidate::consolidate(&writer, T, &ConsolidateParams::default(), 5_000)
        .await
        .expect("consolidate");
    assert_eq!(done.consolidated_episodes, 3);
    assert_eq!(done.new_procedural_rules, 1);
    drop(writer);
    drop(store);

    pm.checkpoint().unwrap();
    let pm =
        Arc::try_unwrap(pm).unwrap_or_else(|_| panic!("a handle to the manager is still alive"));
    drop(pm);
    let pm = PersistenceManager::new(dir.path()).expect("reopen");
    let mut recovered = GraphStore::new();
    pm.recover_into(T, &mut recovered).expect("recover");

    let consolidated = read(
        &engine,
        &recovered,
        "MATCH (e:AgentEpisode) WHERE e.consolidated_at = 5000 RETURN e",
    );
    assert_eq!(consolidated.records.len(), 3);
    let run = read(
        &engine,
        &recovered,
        "MATCH (r:AgentConsolidationRun) RETURN r.run_id AS id, r.status AS status, \
                r.schema AS schema",
    );
    assert_eq!(text(&run, 0, "id"), done.run_id);
    assert_eq!(text(&run, 0, "status"), "committed");
    assert_eq!(text(&run, 0, "schema"), consolidate::RUN_SCHEMA);

    let undone = consolidate::undo_in(&mut recovered, T, &done.run_id, 6_000).expect("undo");
    assert_eq!(undone.deleted_rules, 1);
    let left = read(
        &engine,
        &recovered,
        "MATCH (e:AgentEpisode) WHERE e.consolidated_at IS NOT NULL RETURN e",
    );
    assert!(left.records.is_empty());
}

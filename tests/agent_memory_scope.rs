//! Scoped recall: the four tiers of `MemoryScope` (#2133, Smriti Phase 5).
//!
//! Before #2133 `recall` knew nothing about who was asking: agent B, in its
//! own session, recalled agent A's private note with no filter at all (seen
//! on a 1.17.0 build, 2026-12-21). A reader now passes its own keys as
//! `scope`, and a memory reaches it only when the reader wrote it or the
//! memory's visibility (private, session, user, shared) reaches it. A recall
//! without `scope` is the trusted, unscoped read it was before.
use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::{QueryEngine, RecordBatch};

const T: &str = "default";

fn write(engine: &QueryEngine, s: &mut GraphStore, q: &str) -> RecordBatch {
    engine
        .execute_mut(q, s, T)
        .unwrap_or_else(|e| panic!("{q}: {e}"))
}

/// Remember `content` in `session` with the episode's other keys as written.
fn remember(engine: &QueryEngine, s: &mut GraphStore, session: &str, keys: &str, content: &str) {
    write(
        engine,
        s,
        &format!(
            "CALL agent.memory.remember('{session}', {{content: '{content}'{keys}}}, ['Orion'], \
             [{{subject: 'Orion', relation: 'note', object: '{content}'}}], null) \
             YIELD episode_id RETURN episode_id"
        ),
    );
}

/// The contents of the episodes and the objects of the facts a recall
/// returns, so a test can name exactly what leaked.
fn recalled(engine: &QueryEngine, s: &GraphStore, scope: &str) -> Vec<String> {
    let q = format!(
        "CALL agent.memory.recall('Orion password plan', null, null, null, 50, 1, {scope}) \
         YIELD node RETURN coalesce(node.content, node.object) AS t"
    );
    let batch = engine.execute(&q, s).unwrap_or_else(|e| panic!("{q}: {e}"));
    let mut out: Vec<String> = batch
        .records
        .iter()
        .filter_map(|r| match r.get("t").and_then(|v| v.as_property()) {
            Some(PropertyValue::String(t)) => Some(t.clone()),
            _ => None,
        })
        .collect();
    out.sort();
    out.dedup();
    out
}

fn site() -> (QueryEngine, GraphStore) {
    let engine = QueryEngine::new();
    let mut s = GraphStore::new();
    // Agent A, private by default (it names an agent and no visibility).
    remember(
        &engine,
        &mut s,
        "sess-a",
        ", agent_id: 'agent-a', user_id: 'u-1', namespace: 'team'",
        "password is blue-falcon",
    );
    // Agent A again, shared with the team.
    remember(
        &engine,
        &mut s,
        "sess-a",
        ", agent_id: 'agent-a', namespace: 'team', visibility: 'shared'",
        "plan ships Friday",
    );
    // Agent A, for its user across sessions.
    remember(
        &engine,
        &mut s,
        "sess-a",
        ", agent_id: 'agent-a', user_id: 'u-1', visibility: 'user'",
        "user prefers dark mode for Orion",
    );
    (engine, s)
}

#[test]
fn another_agent_never_recalls_a_private_memory() {
    let (engine, s) = site();
    let b = recalled(
        &engine,
        &s,
        "{agent_id: 'agent-b', session_id: 'sess-b', namespace: 'team'}",
    );
    assert!(
        !b.iter().any(|t| t.contains("blue-falcon")),
        "agent B recalled agent A's private memory: {b:?}"
    );
    assert!(
        b.iter().any(|t| t.contains("ships Friday")),
        "the shared memory is missing: {b:?}"
    );
    assert!(
        !b.iter().any(|t| t.contains("dark mode")),
        "a different user's memory reached agent B: {b:?}"
    );
}

#[test]
fn the_writer_recalls_its_own_memory_of_every_visibility() {
    let (engine, s) = site();
    let a = recalled(&engine, &s, "{agent_id: 'agent-a'}");
    for wanted in ["blue-falcon", "ships Friday", "dark mode"] {
        assert!(
            a.iter().any(|t| t.contains(wanted)),
            "agent A lost `{wanted}`: {a:?}"
        );
    }
}

#[test]
fn a_user_memory_follows_the_user_into_another_session_and_agent() {
    let (engine, s) = site();
    let u = recalled(
        &engine,
        &s,
        "{agent_id: 'agent-c', session_id: 'sess-c', user_id: 'u-1'}",
    );
    assert!(
        u.iter().any(|t| t.contains("dark mode")),
        "the user's memory is missing: {u:?}"
    );
    assert!(
        !u.iter().any(|t| t.contains("blue-falcon")),
        "a private memory leaked: {u:?}"
    );
}

#[test]
fn a_reader_from_another_team_sees_nothing() {
    let (engine, s) = site();
    let other = recalled(
        &engine,
        &s,
        "{agent_id: 'agent-x', session_id: 'sess-x', namespace: 'other'}",
    );
    assert!(
        other.iter().all(|t| t == "Orion"),
        "memory crossed into another team: {other:?}"
    );
}

#[test]
fn an_unscoped_recall_still_sees_everything() {
    let (engine, s) = site();
    let all = recalled(&engine, &s, "null");
    for wanted in ["blue-falcon", "ships Friday", "dark mode"] {
        assert!(
            all.iter().any(|t| t.contains(wanted)),
            "unscoped recall lost `{wanted}`: {all:?}"
        );
    }
}

#[test]
fn a_visibility_whose_key_is_missing_is_refused() {
    let engine = QueryEngine::new();
    let mut s = GraphStore::new();
    let q =
        "CALL agent.memory.remember('sess', {content: 'x', visibility: 'shared'}, [], [], null) \
             YIELD episode_id RETURN episode_id";
    let err = engine.execute_mut(q, &mut s, T).unwrap_err().to_string();
    assert!(err.contains("namespace"), "{err}");
    let bad =
        "CALL agent.memory.remember('sess', {content: 'x', visibility: 'everyone'}, [], [], null) \
               YIELD episode_id RETURN episode_id";
    assert!(
        engine.execute_mut(bad, &mut s, T).is_err(),
        "an unknown visibility was accepted"
    );
}

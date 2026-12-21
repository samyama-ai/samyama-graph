//! `agent.memory.ingest_trace` (#2133, Smriti Phase 5): an external agent's
//! tool trajectory is recorded like an internal run's, as telemetry and as an
//! episode in the caller's scope, so consolidation (#2132) can distil it.
use samyama::graph::{GraphStore, Label, PropertyValue};
use samyama::query::{QueryEngine, RecordBatch};

const T: &str = "default";

fn write(engine: &QueryEngine, s: &mut GraphStore, q: &str) -> RecordBatch {
    engine
        .execute_mut(q, s, T)
        .unwrap_or_else(|e| panic!("{q}: {e}"))
}

fn ingest(
    engine: &QueryEngine,
    s: &mut GraphStore,
    scope: &str,
    question: &str,
    reward: f64,
) -> RecordBatch {
    write(
        engine,
        s,
        &format!(
            "CALL agent.memory.ingest_trace({scope}, {{question: '{question}', reward: {reward}, \
             calls: [{{tool: 'search_kb', latency_ms: 120, token_cost: 40}}, \
                     {{tool: 'summarise', latency_ms: 300, token_cost: 90}}]}}) \
             YIELD question_id, episode_id, tool_calls RETURN question_id, episode_id, tool_calls"
        ),
    )
}

fn count(s: &GraphStore, label: &str) -> usize {
    s.get_nodes_by_label(&Label::new(label)).len()
}

#[test]
fn a_trace_is_recorded_with_the_telemetry_shape_of_an_internal_run() {
    let engine = QueryEngine::new();
    let mut s = GraphStore::new();
    let first = ingest(
        &engine,
        &mut s,
        "{session_id: 's1', agent_id: 'ext'}",
        "refund policy?",
        0.9,
    );
    ingest(
        &engine,
        &mut s,
        "{session_id: 's2', agent_id: 'ext'}",
        "refund policy?",
        0.8,
    );
    assert_eq!(
        count(&s, "AgentQuestion"),
        1,
        "the same question must reuse its node"
    );
    assert_eq!(count(&s, "AgentTool"), 2);
    assert_eq!(count(&s, "AgentEpisode"), 2);
    let calls = engine
        .execute(
            "MATCH (:AgentQuestion)-[u:USED_TOOL]->(t:AgentTool) \
             RETURN t.tid AS tool, u.latency_ms AS ms, u.token_cost AS cost, u.slot AS slot \
             ORDER BY slot, tool",
            &s,
        )
        .unwrap();
    assert_eq!(
        calls.records.len(),
        4,
        "one USED_TOOL edge per call per trace"
    );
    match first.records[0]
        .get("tool_calls")
        .and_then(|v| v.as_property())
    {
        Some(PropertyValue::Integer(2)) => {}
        other => panic!("tool_calls was {other:?}"),
    }
}

#[test]
fn a_private_trace_stays_out_of_another_agents_recall() {
    let engine = QueryEngine::new();
    let mut s = GraphStore::new();
    ingest(
        &engine,
        &mut s,
        "{session_id: 's1', agent_id: 'ext-a'}",
        "refund policy for order 42",
        0.9,
    );
    // Another agent's scoped recall (#2133): the trace is private to ext-a.
    let q = "CALL agent.memory.recall('refund policy order', null, null, null, 50, 1, \
             {agent_id: 'ext-b', session_id: 's9'}) YIELD node RETURN node.content AS t";
    let found = engine.execute(q, &s).unwrap();
    let text: Vec<String> = found
        .records
        .iter()
        .filter_map(|r| match r.get("t").and_then(|v| v.as_property()) {
            Some(PropertyValue::String(t)) => Some(t.clone()),
            _ => None,
        })
        .collect();
    assert!(
        !text.iter().any(|t| t.contains("order 42")),
        "a private trace leaked: {text:?}"
    );
    // ext-a itself recalls it.
    let own = engine
        .execute(
            "CALL agent.memory.recall('refund policy order', null, null, null, 50, 1, \
             {agent_id: 'ext-a'}) YIELD node RETURN node.content AS t",
            &s,
        )
        .unwrap();
    assert!(!own.records.is_empty(), "the writer lost its own trace");
}

#[test]
fn consolidation_distils_repeated_successful_traces_into_a_procedure() {
    let engine = QueryEngine::new();
    let mut s = GraphStore::new();
    for session in ["s1", "s2", "s3"] {
        ingest(
            &engine,
            &mut s,
            &format!("{{session_id: '{session}', agent_id: 'ext'}}"),
            "what is the refund policy",
            0.9,
        );
    }
    write(
        &engine,
        &mut s,
        "CALL agent.memory.consolidate(null, null, null, false, null) \
         YIELD run_id RETURN run_id",
    );
    assert!(
        count(&s, "AgentProceduralRule") >= 1,
        "three successful traces from three sessions were not distilled into a rule"
    );
}

#[test]
fn a_bad_trace_is_refused_and_writes_nothing() {
    let engine = QueryEngine::new();
    let mut s = GraphStore::new();
    for bad in [
        // no session
        "CALL agent.memory.ingest_trace({agent_id: 'x'}, {question: 'q', calls: [{tool: 't'}]}) YIELD episode_id RETURN episode_id",
        // no calls
        "CALL agent.memory.ingest_trace({session_id: 's'}, {question: 'q', calls: []}) YIELD episode_id RETURN episode_id",
        // reward out of range
        "CALL agent.memory.ingest_trace({session_id: 's'}, {question: 'q', reward: 2, calls: [{tool: 't'}]}) YIELD episode_id RETURN episode_id",
        // shared, but no namespace to share with
        "CALL agent.memory.ingest_trace({session_id: 's'}, {question: 'q', visibility: 'shared', calls: [{tool: 't'}]}) YIELD episode_id RETURN episode_id",
    ] {
        assert!(engine.execute_mut(bad, &mut s, T).is_err(), "accepted: {bad}");
    }
    assert_eq!(s.node_count(), 0, "a refused trace left nodes behind");
}

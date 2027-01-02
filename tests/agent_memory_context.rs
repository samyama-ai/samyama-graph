//! `agent.memory.compile_context` (#2133, Smriti Phase 5): one call returns
//! the facts, procedures and recent conversation an external agent should
//! put in its prompt, within a token budget, through the caller's scope.
//!
//! The acceptance test of #2133: agent A's private memory never reaches
//! agent B's context, while memory shared with their namespace reaches both.
use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::{QueryEngine, RecordBatch};

const T: &str = "default";

fn write(engine: &QueryEngine, s: &mut GraphStore, q: &str) {
    engine
        .execute_mut(q, s, T)
        .unwrap_or_else(|e| panic!("{q}: {e}"));
}

fn remember(
    engine: &QueryEngine,
    s: &mut GraphStore,
    session: &str,
    keys: &str,
    content: &str,
    fact: &str,
) {
    write(
        engine,
        s,
        &format!(
            "CALL agent.memory.remember('{session}', {{content: '{content}'{keys}}}, ['Orion'], \
             [{{subject: 'Orion', relation: 'note', object: '{fact}'}}], null) \
             YIELD episode_id RETURN episode_id"
        ),
    );
}

fn context(
    engine: &QueryEngine,
    s: &GraphStore,
    scope: &str,
    question: &str,
    budget: i64,
) -> RecordBatch {
    let q = format!(
        "CALL agent.memory.compile_context({scope}, '{question}', {budget}) \
         YIELD context_markdown, facts_used, episodes_used, provenance_envelope, token_count \
         RETURN context_markdown, facts_used, episodes_used, provenance_envelope, token_count"
    );
    engine.execute(&q, s).unwrap_or_else(|e| panic!("{q}: {e}"))
}

fn markdown(batch: &RecordBatch) -> String {
    match batch.records[0]
        .get("context_markdown")
        .and_then(|v| v.as_property())
    {
        Some(PropertyValue::String(m)) => m.clone(),
        other => panic!("context_markdown was {other:?}"),
    }
}

fn int(batch: &RecordBatch, column: &str) -> i64 {
    match batch.records[0].get(column).and_then(|v| v.as_property()) {
        Some(PropertyValue::Integer(n)) => *n,
        other => panic!("{column} was {other:?}"),
    }
}

fn team() -> (QueryEngine, GraphStore) {
    let engine = QueryEngine::new();
    let mut s = GraphStore::new();
    remember(
        &engine,
        &mut s,
        "sess-a",
        ", agent_id: 'agent-a', namespace: 'team'",
        "A notes the Orion launch password",
        "password blue-falcon",
    );
    remember(
        &engine,
        &mut s,
        "sess-a",
        ", agent_id: 'agent-a', namespace: 'team', visibility: 'shared'",
        "A shares that the Orion launch is on Friday",
        "launch on Friday",
    );
    remember(
        &engine,
        &mut s,
        "sess-b",
        ", agent_id: 'agent-b', namespace: 'team'",
        "B asked about the weather",
        "weather is sunny",
    );
    (engine, s)
}

#[test]
fn a_private_memory_never_reaches_another_agents_context_and_a_shared_one_reaches_both() {
    let (engine, s) = team();
    let b = markdown(&context(
        &engine,
        &s,
        "{agent_id: 'agent-b', session_id: 'sess-b', namespace: 'team'}",
        "Orion launch",
        500,
    ));
    assert!(
        !b.contains("blue-falcon") && !b.contains("password"),
        "A's private memory leaked:\n{b}"
    );
    assert!(
        b.contains("launch on Friday"),
        "the shared fact is missing:\n{b}"
    );

    let a = markdown(&context(
        &engine,
        &s,
        "{agent_id: 'agent-a', session_id: 'sess-a', namespace: 'team'}",
        "Orion launch",
        500,
    ));
    assert!(
        a.contains("blue-falcon") && a.contains("launch on Friday"),
        "A lost its own memory:\n{a}"
    );
}

#[test]
fn the_recent_conversation_is_included_even_when_it_does_not_match() {
    let (engine, s) = team();
    let b = markdown(&context(
        &engine,
        &s,
        "{agent_id: 'agent-b', session_id: 'sess-b'}",
        "Orion launch",
        500,
    ));
    assert!(
        b.contains("## Recent conversation") && b.contains("weather"),
        "{b}"
    );
}

#[test]
fn the_budget_is_kept_and_the_conversation_is_cut_before_the_facts() {
    let (engine, s) = team();
    let big = context(
        &engine,
        &s,
        "{agent_id: 'agent-a', session_id: 'sess-a', namespace: 'team'}",
        "Orion launch password",
        500,
    );
    let full = int(&big, "token_count");
    // Room for the facts but not for everything.
    let small = context(
        &engine,
        &s,
        "{agent_id: 'agent-a', session_id: 'sess-a', namespace: 'team'}",
        "Orion launch password",
        30,
    );
    let tight = markdown(&small);
    assert!(
        int(&small, "token_count") <= 30,
        "over budget: {}",
        int(&small, "token_count")
    );
    assert!(int(&small, "token_count") < full, "nothing was cut");
    assert!(tight.contains("## Facts"), "facts were cut first:\n{tight}");
    assert!(
        !tight.contains("## Recent conversation"),
        "the conversation outlived the facts:\n{tight}"
    );
}

#[test]
fn every_line_cites_the_memory_it_came_from() {
    let (engine, s) = team();
    let batch = context(
        &engine,
        &s,
        "{agent_id: 'agent-a', session_id: 'sess-a'}",
        "Orion launch",
        500,
    );
    let md = markdown(&batch);
    let lines: Vec<&str> = md.lines().filter(|l| l.starts_with("- ")).collect();
    assert!(!lines.is_empty(), "{md}");
    assert!(
        lines.iter().all(|l| l.contains("(memory:")),
        "a line has no provenance:\n{md}"
    );
}

#[test]
fn a_context_without_a_scope_or_a_budget_is_refused() {
    let (engine, s) = team();
    for q in [
        "CALL agent.memory.compile_context(null, 'Orion', 100) YIELD token_count RETURN token_count",
        "CALL agent.memory.compile_context({}, 'Orion', 100) YIELD token_count RETURN token_count",
        "CALL agent.memory.compile_context({agent_id: 'a'}, 'Orion', 0) YIELD token_count RETURN token_count",
    ] {
        assert!(engine.execute(q, &s).is_err(), "accepted: {q}");
    }
}

/// The MCP tool sends the scope, the question and the budget as parameters,
/// never spliced into the text, so a quote in a question is data (#2133).
#[test]
fn the_scope_question_and_budget_can_be_parameters() {
    let (engine, s) = team();
    let literal = context(&engine, &s, "{agent_id: 'agent-a', session_id: 'sess-a'}", "Orion launch", 500);

    let scope: std::collections::HashMap<String, PropertyValue> = [
        ("agent_id".to_string(), PropertyValue::String("agent-a".into())),
        ("session_id".to_string(), PropertyValue::String("sess-a".into())),
    ]
    .into_iter()
    .collect();
    let mut params = std::collections::HashMap::new();
    params.insert("scope".to_string(), PropertyValue::Map(scope.into_iter().collect()));
    params.insert("question".to_string(), PropertyValue::String("Orion launch".into()));
    params.insert("budget".to_string(), PropertyValue::Integer(500));
    let bound = engine
        .execute_with_params(
            "CALL agent.memory.compile_context($scope, $question, $budget) \
             YIELD context_markdown RETURN context_markdown",
            &s,
            &params,
        )
        .expect("compile_context with parameters");
    assert_eq!(markdown(&bound), markdown(&literal));

    params.insert("question".to_string(), PropertyValue::String("it's Orion's launch'); MATCH (n) DETACH DELETE n //".into()));
    engine
        .execute_with_params(
            "CALL agent.memory.compile_context($scope, $question, $budget) \
             YIELD token_count RETURN token_count",
            &s,
            &params,
        )
        .expect("a quote in the question is data");
}

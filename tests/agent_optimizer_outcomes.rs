//! The teleprompter's first part (#2131): a judged run's verified reward is
//! written onto its telemetry, and a tool's hit rate is learned from those
//! rewards rather than guessed from the shape of its answer.

use std::collections::HashMap;
use std::sync::Arc;

use samyama::agent::executor::PlanExecutor;
use samyama::agent::optimizer::{
    learned_hit_rate, question_node, record_outcome_in, run_edges, tool_stats, Outcome, RewardSource,
};
use samyama::agent::planner::{ToolCall, ToolPlan};
use samyama::agent::{AgentResult, Tool};
use samyama::graph::{GraphStore, PropertyValue};
use samyama::persistence::PersistedWriter;
use samyama::query::QueryEngine;
use serde_json::{json, Value};
use tokio::sync::RwLock;

/// Answers every call with one record: the executor's guess for it is 1.0.
struct Lookup;
#[async_trait::async_trait]
impl Tool for Lookup {
    fn name(&self) -> &str {
        "lookup"
    }
    fn description(&self) -> &str {
        "always answers"
    }
    fn parameters(&self) -> Value {
        json!({})
    }
    async fn execute(&self, args: Value) -> AgentResult<Value> {
        Ok(json!({"records": [args]}))
    }
}

/// Also always answers, so the guess cannot tell it from `lookup`.
struct Search;
#[async_trait::async_trait]
impl Tool for Search {
    fn name(&self) -> &str {
        "search"
    }
    fn description(&self) -> &str {
        "always answers, sometimes wrongly"
    }
    fn parameters(&self) -> Value {
        json!({})
    }
    async fn execute(&self, args: Value) -> AgentResult<Value> {
        Ok(json!({"records": [args]}))
    }
}

fn executor() -> (PlanExecutor, Arc<RwLock<GraphStore>>) {
    let mut tools: HashMap<String, Arc<dyn Tool>> = HashMap::new();
    tools.insert("lookup".into(), Arc::new(Lookup));
    tools.insert("search".into(), Arc::new(Search));
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let writer = PersistedWriter::in_memory(store.clone());
    (PlanExecutor::new(tools, writer, "default"), store)
}

fn plan(tools: &[&str]) -> ToolPlan {
    ToolPlan {
        calls: tools
            .iter()
            .map(|t| ToolCall { tool: t.to_string(), args: json!({"q": t}), parallel_with_prev: false })
            .collect(),
    }
}

fn prop(store: &GraphStore, edge: samyama::graph::EdgeId, key: &str) -> Option<PropertyValue> {
    store.get_edge(edge).and_then(|e| e.properties.get(key).cloned())
}

#[tokio::test]
async fn each_run_is_traced_and_an_outcome_lands_on_that_run_only() {
    let (exec, store) = executor();
    let (first, t1) = exec.execute_traced("who treats diabetes?", &plan(&["lookup", "search"])).await.unwrap();
    let (_, t2) = exec.execute_traced("who treats diabetes?", &plan(&["lookup", "search"])).await.unwrap();
    assert_ne!(t1, t2, "two runs, two traces");

    let done = exec
        .record_outcome(&Outcome {
            question_id: first.question_id.clone(),
            trace_id: t1.clone(),
            reward: 0.8,
            used_slots: Some(vec![0]),
            source: RewardSource::Verifier,
        })
        .await
        .unwrap();
    assert_eq!((done.used, done.unused, done.attested), (1, 1, false));

    let g = store.read().await;
    let q = question_node(&g, &first.question_id).unwrap();
    let run1 = run_edges(&g, q, &t1);
    let run2 = run_edges(&g, q, &t2);
    assert_eq!(run1.len(), 2);
    assert_eq!(prop(&g, run1[0].1, "reward"), Some(PropertyValue::Float(0.8)), "slot 0 used");
    assert_eq!(prop(&g, run1[1].1, "reward"), Some(PropertyValue::Float(0.0)), "slot 1 not used");
    assert_eq!(prop(&g, run1[1].1, "used"), Some(PropertyValue::Boolean(false)));
    assert_eq!(prop(&g, run1[0].1, "reward_source"), Some(PropertyValue::String("verifier".into())));
    for (_, e) in run2 {
        assert_eq!(prop(&g, e, "reward"), None, "the other run is untouched");
    }
}

#[tokio::test]
async fn the_learned_hit_rate_separates_tools_the_guess_cannot() {
    let (exec, store) = executor();
    // Both tools always answer, so the executor guesses 1.0 for both. The
    // judged answers say otherwise: every answer used lookup's result, and
    // only 2 of 10 used search's.
    for i in 0..10 {
        let (run, trace) = exec.execute_traced(&format!("question {i}"), &plan(&["lookup", "search"])).await.unwrap();
        let used = if i < 2 { vec![0, 1] } else { vec![0] };
        exec.record_outcome(&Outcome {
            question_id: run.question_id.clone(),
            trace_id: trace,
            reward: 1.0,
            used_slots: Some(used),
            source: RewardSource::Verifier,
        })
        .await
        .unwrap();
    }
    let g = store.read().await;
    let stats = tool_stats(&g);
    let by = |t: &str| stats.iter().find(|s| s.tool == t).unwrap().clone();
    let (lookup, search) = (by("lookup"), by("search"));
    assert_eq!(lookup.heuristic_hit_rate, Some(1.0));
    assert_eq!(search.heuristic_hit_rate, Some(1.0), "the guess cannot tell them apart");
    assert_eq!((lookup.calls, lookup.rewarded, search.rewarded), (10, 10, 10));
    assert_eq!(learned_hit_rate(&g, "lookup"), Some(1.0));
    assert!((learned_hit_rate(&g, "search").unwrap() - 0.2).abs() < 1e-9, "{search:?}");
    assert_eq!(search.hit_rate(), Some(0.2), "ranked by what was learned, not by the guess");
}

#[tokio::test]
async fn before_any_outcome_a_tool_is_ranked_by_the_guess() {
    let (exec, store) = executor();
    exec.execute_traced("q", &plan(&["lookup"])).await.unwrap();
    let g = store.read().await;
    let lookup = tool_stats(&g).into_iter().find(|t| t.tool == "lookup").unwrap();
    assert_eq!((lookup.learned_hit_rate, lookup.rewarded), (None, 0));
    assert_eq!(lookup.hit_rate(), Some(1.0));
}

#[tokio::test]
async fn a_person_attests_a_run_and_an_automatic_outcome_does_not_withdraw_it() {
    let (exec, store) = executor();
    let (run, trace) = exec.execute_traced("q", &plan(&["lookup"])).await.unwrap();
    let judge = |source| Outcome {
        question_id: run.question_id.clone(),
        trace_id: trace.clone(),
        reward: 1.0,
        used_slots: None,
        source,
    };
    assert!(!exec.record_outcome(&judge(RewardSource::Verifier)).await.unwrap().attested);
    assert!(exec.record_outcome(&judge(RewardSource::Human)).await.unwrap().attested);
    assert!(exec.record_outcome(&judge(RewardSource::Synthesis)).await.unwrap().attested, "stays attested");
    let g = store.read().await;
    let q = question_node(&g, &run.question_id).unwrap();
    let (_, e) = run_edges(&g, q, &trace)[0];
    assert_eq!(prop(&g, e, "attested"), Some(PropertyValue::Boolean(true)));
    assert_eq!(prop(&g, e, "reward_source"), Some(PropertyValue::String("synthesis".into())), "latest judgement");
}

#[tokio::test]
async fn bad_outcomes_are_refused_before_anything_is_written() {
    let (exec, store) = executor();
    let (run, trace) = exec.execute_traced("q", &plan(&["lookup"])).await.unwrap();
    let base = Outcome {
        question_id: run.question_id.clone(),
        trace_id: trace.clone(),
        reward: 0.5,
        used_slots: None,
        source: RewardSource::Verifier,
    };
    let mut g = store.write().await;
    for (bad, says) in [
        (Outcome { reward: 1.5, ..base.clone() }, "between 0 and 1"),
        (Outcome { reward: f64::NAN, ..base.clone() }, "between 0 and 1"),
        (Outcome { question_id: "nope".into(), ..base.clone() }, "no question"),
        (Outcome { trace_id: "nope".into(), ..base.clone() }, "no run"),
        (Outcome { used_slots: Some(vec![3]), ..base.clone() }, "used slot 3"),
    ] {
        let e = record_outcome_in(&mut g, &bad, 1).unwrap_err();
        assert!(e.contains(says), "{e}");
    }
    let q = question_node(&g, &run.question_id).unwrap();
    assert_eq!(prop(&g, run_edges(&g, q, &trace)[0].1, "reward"), None, "nothing written");
}

#[tokio::test]
async fn cypher_records_an_outcome_and_reads_the_tool_stats() {
    let (exec, store) = executor();
    let (run, trace) = exec.execute_traced("q", &plan(&["lookup", "search"])).await.unwrap();
    let engine = QueryEngine::new();
    let mut g = store.write().await;
    let q = format!(
        "CALL agent.optimizer.record_outcome('{}', '{}', 0.75, [1], 'human') \
         YIELD used, unused, attested RETURN used, unused, attested",
        run.question_id, trace
    );
    let b = engine.execute_mut(&q, &mut g, "default").unwrap();
    let row = &samyama::snapshot::results::rows_json(&b)[0];
    assert_eq!((row["used"].as_i64(), row["unused"].as_i64(), row["attested"].as_bool()), (Some(1), Some(1), Some(true)));

    let b = engine
        .execute("CALL agent.optimizer.tool_stats() YIELD tool, calls, rewarded, learned_hit_rate, hit_rate RETURN tool, calls, rewarded, learned_hit_rate, hit_rate ORDER BY tool", &g)
        .unwrap();
    let rows = samyama::snapshot::results::rows_json(&b);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1]["tool"], "search");
    assert_eq!(rows[1]["learned_hit_rate"].as_f64(), Some(0.75));
    assert_eq!(rows[0]["learned_hit_rate"].as_f64(), Some(0.0), "lookup unused in that answer");

    // Bad arguments are refused with the reason.
    for (call, says) in [
        (format!("CALL agent.optimizer.record_outcome('{}', '{}', 2)", run.question_id, trace), "between 0 and 1"),
        (format!("CALL agent.optimizer.record_outcome('{}', '{}', 0.5, null, 'robot')", run.question_id, trace), "one of verifier"),
        (format!("CALL agent.optimizer.record_outcome('{}', '{}', 0.5, [-1])", run.question_id, trace), "slot numbers"),
        ("CALL agent.optimizer.record_outcome('', 't', 0.5)".to_string(), "non-empty string"),
    ] {
        let e = engine.execute_mut(&call, &mut g, "default").unwrap_err().to_string();
        assert!(e.contains(says), "{call}: {e}");
    }
    assert!(engine
        .execute("CALL agent.optimizer.tool_statz()", &g)
        .unwrap_err()
        .to_string()
        .contains("agent.optimizer.tool_stats"), "did-you-mean names it");
}

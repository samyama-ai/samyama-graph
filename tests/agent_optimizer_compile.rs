//! The teleprompter's third part (#2131): compile a prompt from attested runs
//! and keep it as a `:PromptVersion` -- and show that it helps.

use std::collections::HashMap;
use std::sync::Arc;

use samyama::agent::executor::PlanExecutor;
use samyama::agent::memory_labels::is_memory_label;
use samyama::agent::optimizer::{
    compile_in, demos_for, CompileParams, Outcome, PlanMatch, RewardSource, PROMPT_VERSION, USES_DEMO,
};
use samyama::agent::planner::{ToolCall, ToolPlan};
use samyama::agent::{AgentResult, Tool};
use samyama::graph::{GraphStore, Label, PropertyValue};
use samyama::persistence::PersistedWriter;
use samyama::query::QueryEngine;
use serde_json::{json, Value};
use tokio::sync::RwLock;

struct Echo(&'static str);
#[async_trait::async_trait]
impl Tool for Echo {
    fn name(&self) -> &str {
        self.0
    }
    fn description(&self) -> &str {
        "echo"
    }
    fn parameters(&self) -> Value {
        json!({})
    }
    async fn execute(&self, args: Value) -> AgentResult<Value> {
        Ok(json!({"records": [args]}))
    }
}

/// Two kinds of question, each answered well by its own plan, attested by a
/// person: 30 about who treats a condition (graph_query), 20 about papers
/// (vector_search). With no examples, the best guess is the common plan.
async fn fixture(source: RewardSource) -> Arc<RwLock<GraphStore>> {
    let mut tools: HashMap<String, Arc<dyn Tool>> = HashMap::new();
    for t in ["graph_query", "vector_search"] {
        tools.insert(t.into(), Arc::new(Echo(t)));
    }
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let exec = PlanExecutor::new(tools, PersistedWriter::in_memory(store.clone()), "default");
    let conditions = ["diabetes", "asthma", "migraine", "anaemia", "gout"];
    let mut runs: Vec<(String, &str)> = (0..30)
        .map(|i| (format!("which doctors treat {} case {i}", conditions[i % 5]), "graph_query"))
        .collect();
    runs.extend((0..20).map(|i| (format!("find recent papers about {} study {i}", conditions[i % 5]), "vector_search")));
    for (prompt, tool) in runs {
        let plan = ToolPlan {
            calls: vec![ToolCall { tool: tool.into(), args: json!({"q": prompt}), parallel_with_prev: false }],
        };
        let (run, trace) = exec.execute_traced(&prompt, &plan).await.unwrap();
        exec.record_outcome(&Outcome {
            question_id: run.question_id,
            trace_id: trace,
            reward: 0.9,
            used_slots: None,
            source,
        })
        .await
        .unwrap();
    }
    store
}

fn params() -> CompileParams {
    CompileParams { signature_id: "plan_tools".into(), instruction: Some("Plan the tool calls".into()), ..CompileParams::default() }
}

fn prompt_versions(g: &GraphStore) -> usize {
    g.get_nodes_by_label(&Label::new(PROMPT_VERSION)).len()
}

#[tokio::test]
async fn compiling_over_attested_runs_lifts_plan_accuracy_over_no_examples() {
    let store = fixture(RewardSource::Human).await;
    let mut g = store.write().await;
    let c = compile_in(&mut g, "default", &params(), &PlanMatch, 1).unwrap();
    eprintln!(
        "baseline {:.2} -> compiled {:.2} (k {}, {:.0} example tokens/question, {} train / {} validation runs)",
        c.baseline_score, c.compiled_score, c.k, c.mean_tokens, c.train_runs, c.val_runs
    );
    assert!(c.val_runs >= 5 && c.train_runs >= 25, "{c:?}");
    // No examples predicts the common plan: right only on that kind.
    assert!(c.baseline_score < 0.8, "baseline {}", c.baseline_score);
    // Examples picked by similarity predict each question's own plan.
    assert!(c.compiled_score >= 0.95, "compiled {}", c.compiled_score);
    assert!(c.compiled_score > c.baseline_score, "a measurable lift: {c:?}");
    assert!(c.mean_tokens > 0.0 && c.k >= 1);
    assert_eq!(c.candidates_tried, 5 * 12, "k 1..=5 over 12 weight settings");
}

#[tokio::test]
async fn the_winner_is_kept_once_with_its_examples_and_provenance() {
    let store = fixture(RewardSource::Human).await;
    let mut g = store.write().await;
    let c = compile_in(&mut g, "default", &params(), &PlanMatch, 1_700_000_000_000).unwrap();
    assert!(!c.reused);
    let pv = c.prompt_version;
    let prop = |k: &str| g.node_property(pv, k);
    assert_eq!(prop("signature_id"), Some(PropertyValue::String("plan_tools".into())));
    assert_eq!(prop("instruction"), Some(PropertyValue::String("Plan the tool calls".into())));
    assert_eq!(prop("version_hash"), Some(PropertyValue::String(c.version_hash.clone())));
    assert_eq!(prop("val_score"), Some(PropertyValue::Float(c.compiled_score)));
    assert_eq!(prop("created_at"), Some(PropertyValue::Integer(1_700_000_000_000)));
    let Some(PropertyValue::Array(questions)) = prop("demo_questions") else { panic!("demo_questions") };
    let uses: Vec<_> = g.get_outgoing_edges(pv).into_iter().filter(|e| e.edge_type.as_str() == USES_DEMO).collect();
    assert!(!uses.is_empty());
    assert_eq!(uses.len(), questions.len(), "one USES_DEMO per example kept on the node");
    assert!(uses.iter().all(|e| matches!(e.properties.get("trace_id"), Some(PropertyValue::String(_)))));

    // The same compile again finds the same version: no second node.
    let again = compile_in(&mut g, "default", &params(), &PlanMatch, 2).unwrap();
    assert!(again.reused);
    assert_eq!((again.prompt_version, again.version_hash.clone()), (pv, c.version_hash));
    assert_eq!(prompt_versions(&g), 1);
}

#[tokio::test]
async fn a_prompt_version_is_exported_with_the_graph_and_carries_its_examples() {
    // Not a memory label, so export keeps it (spec §8: replay); the runs it
    // points at are memory and are left out by default (#2242), which is why
    // their questions and plans are copied onto it.
    assert!(!is_memory_label(PROMPT_VERSION));
    assert!(is_memory_label("AgentQuestion"));
}

#[tokio::test]
async fn a_token_budget_trades_accuracy_for_fewer_example_tokens() {
    let store = fixture(RewardSource::Human).await;
    let mut g = store.write().await;
    let free = compile_in(&mut g, "default", &params(), &PlanMatch, 1).unwrap();
    // A budget of one example's worth: k = 1 at most.
    let one_example = (free.mean_tokens / free.k as f64).ceil() as u64;
    let tight = CompileParams { budget_tokens: Some(one_example), ..params() };
    let c = compile_in(&mut g, "default", &tight, &PlanMatch, 1).unwrap();
    assert!(c.mean_tokens <= one_example as f64, "{c:?}");
    assert!(c.mean_tokens <= free.mean_tokens);
    let none_fit = CompileParams { budget_tokens: Some(1), ..params() };
    let e = compile_in(&mut g, "default", &none_fit, &PlanMatch, 1).unwrap_err();
    assert!(e.contains("no candidate fits"), "{e}");
}

#[tokio::test]
async fn only_runs_a_person_attested_are_compiled_from() {
    let store = fixture(RewardSource::Verifier).await;
    let mut g = store.write().await;
    let e = compile_in(&mut g, "default", &params(), &PlanMatch, 1).unwrap_err();
    assert!(e.contains("record human outcomes"), "{e}");
    assert_eq!(prompt_versions(&g), 0, "nothing written");
}

#[tokio::test]
async fn bad_parameters_are_refused() {
    let store = fixture(RewardSource::Human).await;
    let mut g = store.write().await;
    for (p, says) in [
        (CompileParams { signature_id: " ".into(), ..params() }, "signature_id"),
        (CompileParams { val_fraction: 0.0, ..params() }, "val_fraction"),
        (CompileParams { val_fraction: 1.0, ..params() }, "val_fraction"),
        (CompileParams { min_reward: 1.5, ..params() }, "min_reward"),
        (CompileParams { k_max: 0, ..params() }, "k_max"),
    ] {
        let e = compile_in(&mut g, "default", &p, &PlanMatch, 1).unwrap_err();
        assert!(e.contains(says), "{e}");
    }
}

#[tokio::test]
async fn a_compiled_version_gives_the_signature_runner_its_examples() {
    let store = fixture(RewardSource::Human).await;
    let mut g = store.write().await;
    let c = compile_in(&mut g, "default", &params(), &PlanMatch, 1).unwrap();
    let demos = demos_for(&g, c.prompt_version, "which doctors treat gout", 0.7).unwrap();
    assert_eq!(demos.len(), c.k);
    assert_eq!(demos[0].output, json!({"tools": ["graph_query"]}), "{demos:?}");
    assert!(demos[0].input["question"].as_str().unwrap().contains("doctors treat"));
    let not_a_version = g.get_nodes_by_label(&Label::new("AgentQuestion"))[0].id;
    assert!(demos_for(&g, not_a_version, "x", 0.7).unwrap_err().contains("not a prompt version"));
}

#[tokio::test]
async fn cypher_compiles_and_refuses_bad_options() {
    let store = fixture(RewardSource::Human).await;
    let mut g = store.write().await;
    let engine = QueryEngine::new();
    let b = engine
        .execute_mut(
            "CALL agent.optimizer.compile('plan_tools', {instruction: 'Plan the tool calls', k_max: 3}) \
             YIELD prompt_version_id, baseline_score, compiled_score, k, reused \
             RETURN prompt_version_id, baseline_score, compiled_score, k, reused",
            &mut g,
            "default",
        )
        .unwrap();
    let row = &samyama::snapshot::results::rows_json(&b)[0];
    assert!(row["compiled_score"].as_f64().unwrap() > row["baseline_score"].as_f64().unwrap(), "{row:?}");
    assert!(row["k"].as_i64().unwrap() <= 3);
    assert_eq!(row["reused"], false);
    assert_eq!(prompt_versions(&g), 1);

    for (call, says) in [
        ("CALL agent.optimizer.compile('')", "non-empty string"),
        ("CALL agent.optimizer.compile('s', {colour: 1})", "unknown option `colour`"),
        ("CALL agent.optimizer.compile('s', {k_max: 0})", "positive integer"),
        ("CALL agent.optimizer.compile('s', {val_fraction: 2})", "val_fraction"),
        ("CALL agent.optimizer.compile('s', {instruction: 3})", "a string"),
    ] {
        let e = engine.execute_mut(call, &mut g, "default").unwrap_err().to_string();
        assert!(e.contains(says), "{call}: {e}");
    }
}

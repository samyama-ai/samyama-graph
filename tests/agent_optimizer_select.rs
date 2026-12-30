//! The teleprompter's second part (#2131): which past runs are shown to the
//! model as examples for a new question.

use std::collections::HashMap;
use std::sync::Arc;

use samyama::agent::executor::PlanExecutor;
use samyama::agent::optimizer::{judged_runs, select_demos, Outcome, RewardSource, SelectQuery, SelectionWeights};
use samyama::agent::planner::{ToolCall, ToolPlan};
use samyama::agent::{AgentResult, Tool};
use samyama::graph::GraphStore;
use samyama::persistence::PersistedWriter;
use samyama::query::QueryEngine;
use serde_json::{json, Value};
use tokio::sync::RwLock;

/// Echoes its arguments: a bigger argument costs more tokens.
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

struct Fixture {
    exec: PlanExecutor,
    store: Arc<RwLock<GraphStore>>,
}

impl Fixture {
    fn new() -> Self {
        let mut tools: HashMap<String, Arc<dyn Tool>> = HashMap::new();
        for t in ["graph_query", "vector_search", "lookup"] {
            tools.insert(t.into(), Arc::new(Echo(t)));
        }
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let writer = PersistedWriter::in_memory(store.clone());
        Self { exec: PlanExecutor::new(tools, writer, "default"), store }
    }

    /// Run `prompt` with `tools` (each call padded by `pad` bytes), then
    /// judge it: `reward` from `source`.
    async fn run(&self, prompt: &str, tools: &[&str], pad: usize, reward: f64, source: RewardSource) -> String {
        let plan = ToolPlan {
            calls: tools
                .iter()
                .map(|t| ToolCall { tool: t.to_string(), args: json!({"p": "x".repeat(pad)}), parallel_with_prev: false })
                .collect(),
        };
        let (run, trace) = self.exec.execute_traced(prompt, &plan).await.unwrap();
        self.exec
            .record_outcome(&Outcome {
                question_id: run.question_id,
                trace_id: trace.clone(),
                reward,
                used_slots: None,
                source,
            })
            .await
            .unwrap();
        trace
    }
}

fn query(text: &str, scope: &[&str], k: usize) -> SelectQuery {
    SelectQuery {
        text: text.into(),
        tools_in_scope: scope.iter().map(|s| s.to_string()).collect(),
        k,
        ..SelectQuery::default()
    }
}

fn questions(demos: &[samyama::agent::optimizer::Demonstration]) -> Vec<&str> {
    demos.iter().map(|d| d.question.as_str()).collect()
}

#[tokio::test]
async fn only_attested_runs_above_the_reward_floor_are_examples() {
    let f = Fixture::new();
    f.run("which doctors treat diabetes", &["graph_query"], 0, 0.9, RewardSource::Human).await;
    f.run("which nurses treat diabetes", &["graph_query"], 0, 0.9, RewardSource::Verifier).await;
    f.run("which clinics treat diabetes", &["graph_query"], 0, 0.3, RewardSource::Human).await;
    // A run nobody judged is not a candidate at all.
    f.exec
        .execute_traced("which hospitals treat diabetes", &ToolPlan { calls: vec![] })
        .await
        .unwrap();
    let g = f.store.read().await;
    assert_eq!(judged_runs(&g).len(), 3, "the unjudged run is not a candidate");

    let got = select_demos(&g, &query("who treats diabetes", &[], 10)).unwrap();
    assert_eq!(questions(&got), ["which doctors treat diabetes"], "attested and above 0.7 only");
    assert!(got[0].attested);

    let all = select_demos(&g, &SelectQuery { require_attested: false, ..query("who treats diabetes", &[], 10) }).unwrap();
    let mut seen = questions(&all);
    seen.sort();
    assert_eq!(seen, ["which doctors treat diabetes", "which nurses treat diabetes"], "the 0.3 run stays out");
}

#[tokio::test]
async fn the_closest_question_comes_first() {
    let f = Fixture::new();
    for q in ["what is the weather in delhi", "which doctors treat diabetes", "list invoices for march"] {
        f.run(q, &["graph_query"], 0, 0.9, RewardSource::Human).await;
    }
    let g = f.store.read().await;
    // Shares four words with the doctors question, two with the weather one.
    let got = select_demos(&g, &query("which doctors treat diabetes in delhi", &[], 3)).unwrap();
    assert_eq!(got[0].question, "which doctors treat diabetes");
    assert!(got[0].similarity > got[1].similarity && got[1].similarity >= got[2].similarity, "{got:?}");
    assert_eq!(got[2].similarity, 0.0, "no shared words");
}

#[tokio::test]
async fn coverage_picks_examples_that_show_more_tools_not_copies_of_the_closest() {
    let f = Fixture::new();
    // Two near-identical runs with graph_query, and a less similar one with
    // vector_search: k = 2 over scope {graph_query, vector_search}.
    f.run("which doctors treat diabetes", &["graph_query"], 0, 0.9, RewardSource::Human).await;
    f.run("which doctors treat diabetes type 2", &["graph_query"], 0, 0.9, RewardSource::Human).await;
    f.run("papers about diabetes", &["vector_search"], 0, 0.9, RewardSource::Human).await;
    let g = f.store.read().await;
    let scope = ["graph_query", "vector_search"];

    // Coverage weighed as much as relevance: a new tool is worth as much as
    // a perfect match. (At the default 0.5 the two choices here differ by
    // 0.03, too close to show anything.)
    let diverse = SelectQuery {
        weights: SelectionWeights { coverage: 1.0, ..SelectionWeights::default() },
        ..query("which doctors treat diabetes", &scope, 2)
    };
    let diverse = select_demos(&g, &diverse).unwrap();
    let tools: Vec<&str> = diverse.iter().map(|d| d.tools[0].as_str()).collect();
    assert_eq!(tools, ["graph_query", "vector_search"], "the second example adds a tool: {diverse:?}");

    let no_coverage = SelectQuery {
        weights: SelectionWeights { coverage: 0.0, ..SelectionWeights::default() },
        ..query("which doctors treat diabetes", &scope, 2)
    };
    let copies = select_demos(&g, &no_coverage).unwrap();
    assert!(copies.iter().all(|d| d.tools[0] == "graph_query"), "without coverage, the two closest: {copies:?}");
}

#[tokio::test]
async fn the_cheaper_of_two_equal_examples_wins() {
    let f = Fixture::new();
    f.run("which doctors treat diabetes", &["graph_query"], 4000, 0.9, RewardSource::Human).await;
    f.run("which doctors treat diabetes", &["lookup"], 10, 0.9, RewardSource::Human).await;
    let g = f.store.read().await;
    let got = select_demos(&g, &query("which doctors treat diabetes", &[], 1)).unwrap();
    assert_eq!(got[0].tools, ["lookup"], "{got:?}");
    assert!(got[0].token_cost < 100);
}

#[tokio::test]
async fn each_choice_adds_no_more_than_the_one_before() {
    let f = Fixture::new();
    let tools = ["graph_query", "vector_search", "lookup"];
    for i in 0..12 {
        f.run(&format!("question {i} about diabetes and doctors"), &[tools[i % 3]], i * 50, 0.7 + (i % 4) as f64 * 0.1, RewardSource::Human)
            .await;
    }
    let g = f.store.read().await;
    let got = select_demos(&g, &query("doctors for diabetes", &tools, 6)).unwrap();
    assert_eq!(got.len(), 6);
    for w in got.windows(2) {
        assert!(w[0].gain >= w[1].gain - 1e-12, "greedy gains rise: {} then {}", w[0].gain, w[1].gain);
    }
    // The same call gives the same answer.
    assert_eq!(select_demos(&g, &query("doctors for diabetes", &tools, 6)).unwrap(), got);
}

#[tokio::test]
async fn cypher_selects_and_refuses_bad_arguments() {
    let f = Fixture::new();
    f.run("which doctors treat diabetes", &["graph_query"], 0, 0.9, RewardSource::Human).await;
    f.run("papers about diabetes", &["vector_search"], 0, 0.8, RewardSource::Human).await;
    let g = f.store.read().await;
    let engine = QueryEngine::new();
    let b = engine
        .execute(
            "CALL agent.optimizer.select_demos('who treats diabetes', ['graph_query', 'vector_search'], 2, {min_reward: 0.75}) \
             YIELD question, tools, reward, attested, gain RETURN question, tools, reward, attested, gain",
            &g,
        )
        .unwrap();
    let rows = samyama::snapshot::results::rows_json(&b);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["question"], "which doctors treat diabetes");
    assert_eq!(rows[0]["tools"], json!(["graph_query"]));
    assert_eq!(rows[0]["attested"], true);

    for (call, says) in [
        ("CALL agent.optimizer.select_demos('')", "non-empty string"),
        ("CALL agent.optimizer.select_demos('x', null, 0)", "from 1 to 50"),
        ("CALL agent.optimizer.select_demos('x', [1])", "list of tool names"),
        ("CALL agent.optimizer.select_demos('x', null, 3, {colour: 1})", "unknown option `colour`"),
        ("CALL agent.optimizer.select_demos('x', null, 3, {min_reward: 2})", "between 0 and 1"),
        ("CALL agent.optimizer.select_demos('x', null, 3, {w_coverage: -1})", "not negative"),
        ("CALL agent.optimizer.select_demos('x', null, 3, {require_attested: 'yes'})", "true or false"),
    ] {
        let e = engine.execute(call, &g).unwrap_err().to_string();
        assert!(e.contains(says), "{call}: {e}");
    }
}

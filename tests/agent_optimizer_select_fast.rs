//! The teleprompter's selection made fast (#2131): the prepared pool must
//! pick exactly what scoring every run word by word picks, and a kept pool
//! must never outlive a write.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use samyama::agent::memory_labels::{AGENT_QUESTION, AGENT_TOOL};
use samyama::agent::optimizer::{
    judged_runs, record_outcome_in, select_demos, DemoPool, Demonstration, Outcome, RewardSource,
    SelectQuery, SelectionWeights,
};
use samyama::graph::{GraphStore, Label, NodeId, PropertyMap, PropertyValue};
use samyama::query::QueryEngine;

// ------------------------------------------------ the reference selection --
// The selection as it was before the pool: every run's question split into
// words and scored against the query on every call.

fn words(text: &str) -> BTreeMap<String, f64> {
    let mut counts = BTreeMap::new();
    for w in text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
    {
        *counts.entry(w).or_insert(0.0) += 1.0;
    }
    counts
}

fn cosine(a: &BTreeMap<String, f64>, b: &BTreeMap<String, f64>) -> f64 {
    // `+ 0.0`: an empty sum of floats is -0.0, and the tie-break compares
    // similarities bit for bit, so the code before the pool ranked a run
    // with an empty question above one sharing no word with the query only
    // by the sign of a zero. Both have similarity 0; the pool ties them, and
    // the id order decides. That is the one behaviour the pool changes.
    let dot: f64 = a
        .iter()
        .filter_map(|(w, x)| b.get(w).map(|y| x * y))
        .sum::<f64>()
        + 0.0;
    let norm = |v: &BTreeMap<String, f64>| v.values().map(|x| x * x).sum::<f64>().sqrt();
    let (na, nb) = (norm(a), norm(b));
    if na == 0.0 || nb == 0.0 {
        0.0
    } else {
        dot / (na * nb)
    }
}

fn reference(pool: Vec<Demonstration>, query: &SelectQuery) -> Vec<Demonstration> {
    let w = query.weights;
    let q = words(&query.text);
    let mut pool: Vec<Demonstration> = pool
        .into_iter()
        .map(|mut d| {
            d.similarity = cosine(&q, &words(&d.question));
            d
        })
        .collect();
    let max_tokens = pool.iter().map(|d| d.token_cost).max().unwrap_or(0).max(1) as f64;
    let scope: BTreeSet<&str> = query.tools_in_scope.iter().map(String::as_str).collect();
    let mut covered: BTreeSet<String> = BTreeSet::new();
    let mut chosen = Vec::new();
    while chosen.len() < query.k && !pool.is_empty() {
        let gain = |d: &Demonstration| {
            let new = d
                .tools
                .iter()
                .filter(|t| scope.contains(t.as_str()) && !covered.contains(*t))
                .collect::<BTreeSet<_>>()
                .len() as f64;
            w.similarity * d.similarity + w.reward * d.reward
                - w.token_cost * d.token_cost as f64 / max_tokens
                + w.coverage * new
        };
        let (best, g) = pool
            .iter()
            .enumerate()
            .map(|(i, d)| (i, gain(d)))
            .max_by(|(i, a), (j, b)| {
                a.total_cmp(b)
                    .then(pool[*i].similarity.total_cmp(&pool[*j].similarity))
                    .then(pool[*j].question_id.cmp(&pool[*i].question_id))
                    .then(pool[*j].trace_id.cmp(&pool[*i].trace_id))
            })
            .unwrap();
        let mut d = pool.swap_remove(best);
        d.gain = g;
        covered.extend(
            d.tools
                .iter()
                .filter(|t| scope.contains(t.as_str()))
                .cloned(),
        );
        chosen.push(d);
    }
    chosen
}

// ------------------------------------------------------------- fixtures --

const WORDS: [&str; 12] = [
    "doctors", "treat", "diabetes", "papers", "invoices", "march", "delhi", "which", "drugs",
    "trials", "cancer", "Delhi",
];
const TOOLS: [&str; 6] = [
    "graph_query",
    "vector_search",
    "lookup",
    "hybrid_search",
    "algorithm",
    "web",
];

/// A deterministic spread of runs: repeated words, shared questions, equal
/// rewards and costs (so the tie rules are exercised), runs with no words.
fn runs(n: usize) -> Vec<Demonstration> {
    (0..n)
        .map(|i| {
            let len = i % 5; // 0..4 words; 0 gives an empty question
            let question: Vec<&str> = (0..len)
                .map(|k| WORDS[(i * 7 + k * 3) % WORDS.len()])
                .collect();
            let tools: Vec<String> = (0..1 + i % 3)
                .map(|k| TOOLS[(i + k * 2) % TOOLS.len()].to_string())
                .collect();
            Demonstration {
                question_id: format!("q{}", i % (n / 2).max(1)),
                trace_id: format!("t{i:04}"),
                question: question.join(" "),
                tools,
                reward: [0.5, 0.7, 0.9, 1.0][i % 4],
                token_cost: [0, 40, 40, 300, 1000][i % 5],
                attested: i % 3 != 0,
                similarity: 0.0,
                gain: 0.0,
            }
        })
        .collect()
}

fn same(a: &[Demonstration], b: &[Demonstration], what: &str) {
    let ids = |v: &[Demonstration]| {
        v.iter()
            .map(|d| format!("{}/{}", d.question_id, d.trace_id))
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(a), ids(b), "{what}: a different set or order");
    for (x, y) in a.iter().zip(b) {
        // Bit for bit, except the sign of a zero similarity.
        assert!(
            x.similarity == y.similarity,
            "{what}: similarity {} vs {}",
            x.similarity,
            y.similarity
        );
        assert!(x.gain == y.gain, "{what}: gain {} vs {}", x.gain, y.gain);
    }
}

#[test]
fn the_prepared_pool_picks_exactly_what_scoring_every_run_picks() {
    let all = runs(240);
    let pool = DemoPool::new(all.clone());
    let texts = [
        "which doctors treat diabetes",
        "DELHI delhi invoices",
        "cancer trials",
        "",
        "nothing shared",
        "march march drugs",
    ];
    let weights = [
        SelectionWeights::default(),
        SelectionWeights {
            similarity: 1.0,
            reward: 0.0,
            token_cost: 0.0,
            coverage: 0.0,
        },
        SelectionWeights {
            similarity: 0.0,
            reward: 1.0,
            token_cost: 1.0,
            coverage: 2.0,
        },
        SelectionWeights {
            similarity: 0.0,
            reward: 0.0,
            token_cost: 0.0,
            coverage: 0.0,
        },
    ];
    let scopes: [&[&str]; 3] = [&[], &["graph_query", "lookup"], &TOOLS];
    let mut compared = 0;
    for text in texts {
        for w in weights {
            for scope in scopes {
                for k in [1, 3, 7, 50] {
                    for (min_reward, attested) in [(0.0, false), (0.7, true), (0.95, false)] {
                        let q = SelectQuery {
                            text: text.into(),
                            tools_in_scope: scope.iter().map(|s| s.to_string()).collect(),
                            k,
                            min_reward,
                            require_attested: attested,
                            weights: w,
                        };
                        let keep =
                            |d: &Demonstration| d.reward >= min_reward && (d.attested || !attested);
                        let expected =
                            reference(all.iter().filter(|d| keep(d)).cloned().collect(), &q);
                        same(
                            &pool.select(&q, keep),
                            &expected,
                            &format!("{text:?} {w:?} {scope:?} k={k} min={min_reward}"),
                        );
                        compared += 1;
                    }
                }
            }
        }
    }
    assert_eq!(compared, 6 * 4 * 3 * 4 * 3);
    assert!(pool
        .select(
            &SelectQuery {
                text: "x".into(),
                ..SelectQuery::default()
            },
            |_| false
        )
        .is_empty());
}

// ------------------------------------------------ the pool kept on a graph --

fn tool(s: &mut GraphStore, name: &str) -> NodeId {
    let mut p = PropertyMap::new();
    p.insert("tid".into(), PropertyValue::String(name.into()));
    s.create_node_with_properties("default", vec![Label::new(AGENT_TOOL)], p)
}

/// One judged, attested run of one call, written as the executor and
/// `record_outcome` would.
fn judged(s: &mut GraphStore, t: NodeId, qid: &str, text: &str, reward: f64) {
    let mut p = PropertyMap::new();
    p.insert("qid".into(), PropertyValue::String(qid.into()));
    p.insert("text".into(), PropertyValue::String(text.into()));
    let q = s.create_node_with_properties("default", vec![Label::new(AGENT_QUESTION)], p);
    let mut e = PropertyMap::new();
    e.insert("slot".into(), PropertyValue::Integer(0));
    e.insert(
        "trace_id".into(),
        PropertyValue::String(format!("trace-{qid}")),
    );
    e.insert("token_cost".into(), PropertyValue::Integer(10));
    e.insert("reward".into(), PropertyValue::Float(reward));
    e.insert("used".into(), PropertyValue::Boolean(true));
    e.insert("attested".into(), PropertyValue::Boolean(true));
    s.create_edge_with_properties(q, t, "USED_TOOL", e).unwrap();
}

fn chosen(s: &GraphStore, text: &str) -> Vec<String> {
    let q = SelectQuery {
        text: text.into(),
        k: 5,
        ..SelectQuery::default()
    };
    select_demos(s, &q)
        .unwrap()
        .into_iter()
        .map(|d| d.question_id)
        .collect()
}

#[test]
fn a_kept_pool_is_reused_until_a_write_and_never_after() {
    let mut s = GraphStore::new();
    let t = tool(&mut s, "graph_query");
    judged(&mut s, t, "a", "which doctors treat diabetes", 0.9);

    let first = DemoPool::of(&s);
    assert!(
        Arc::ptr_eq(&first, &DemoPool::of(&s)),
        "no write: the same prepared pool"
    );
    assert_eq!(chosen(&s, "doctors"), ["a"]);

    // A write through the store API.
    judged(&mut s, t, "b", "doctors in delhi", 1.0);
    assert!(
        !Arc::ptr_eq(&first, &DemoPool::of(&s)),
        "a write: a new pool"
    );
    assert_eq!(chosen(&s, "doctors"), ["b", "a"]);

    // An outcome recorded later: the run's reward drops under min_reward.
    record_outcome_in(
        &mut s,
        &Outcome {
            question_id: "b".into(),
            trace_id: "trace-b".into(),
            reward: 0.1,
            used_slots: None,
            source: RewardSource::Human,
        },
        0,
    )
    .unwrap();
    assert_eq!(
        chosen(&s, "doctors"),
        ["a"],
        "the new reward is what selection sees"
    );

    // A write through Cypher.
    let engine = QueryEngine::new();
    engine
        .execute_mut(
            "MATCH (q:AgentQuestion {qid: 'a'}) DETACH DELETE q",
            &mut s,
            "default",
        )
        .unwrap();
    assert!(chosen(&s, "doctors").is_empty(), "a deleted run is gone");
}

#[test]
fn runs_read_from_a_restored_snapshot_are_the_same_runs() {
    // A restored graph keeps properties in columns only; the scan must read
    // them there (#554's failure was code reading the row map).
    let mut s = GraphStore::new();
    let t = tool(&mut s, "lookup");
    for i in 0..20 {
        judged(
            &mut s,
            t,
            &format!("q{i}"),
            &format!("question number {i} about delhi"),
            0.7 + (i % 4) as f64 * 0.1,
        );
    }
    let mut bytes = Vec::new();
    samyama::snapshot::export_tenant_with_options(
        &s,
        &mut bytes,
        &samyama::snapshot::WriteOptions {
            include_agent_memory: true,
            ..Default::default()
        },
    )
    .unwrap();
    let mut restored = GraphStore::new();
    samyama::snapshot::import_tenant(&mut restored, bytes.as_slice()).unwrap();

    let key = |v: Vec<Demonstration>| {
        let mut v: Vec<_> = v
            .into_iter()
            .map(|d| {
                (
                    d.question_id,
                    d.trace_id,
                    d.tools,
                    d.reward.to_bits(),
                    d.token_cost,
                    d.attested,
                )
            })
            .collect();
        v.sort();
        v
    };
    let original = key(judged_runs(&s));
    assert_eq!(original.len(), 20);
    assert_eq!(key(judged_runs(&restored)), original);
    assert_eq!(chosen(&restored, "delhi"), chosen(&s, "delhi"));
}

/// One call as the reference reads it: slot, tool, reward, tokens, attested.
type RefCall = (i64, String, Option<f64>, i64, bool);

/// `judged_runs` as it was: every question's edges materialised, in label
/// order, runs by trace id.
fn reference_judged_runs(store: &GraphStore) -> Vec<Demonstration> {
    let mut out = Vec::new();
    for q in store.get_nodes_by_label(&Label::new(AGENT_QUESTION)) {
        let text = |k: &str| match store.node_property(q.id, k) {
            Some(PropertyValue::String(s)) => s,
            _ => String::new(),
        };
        let mut runs: BTreeMap<String, Vec<RefCall>> = BTreeMap::new();
        for e in store.get_outgoing_edges(q.id) {
            if e.edge_type.as_str() != "USED_TOOL" {
                continue;
            }
            let Some(PropertyValue::String(trace)) = e.properties.get("trace_id") else {
                continue;
            };
            let Some(PropertyValue::String(tool)) = store.node_property(e.target, "tid") else {
                continue;
            };
            let int = |k: &str| match e.properties.get(k) {
                Some(PropertyValue::Integer(i)) => *i,
                _ => 0,
            };
            let reward = match (e.properties.get("reward"), e.properties.get("used")) {
                (Some(PropertyValue::Float(r)), Some(PropertyValue::Boolean(true))) => Some(*r),
                _ => None,
            };
            let attested = e.properties.get("attested") == Some(&PropertyValue::Boolean(true));
            runs.entry(trace.clone()).or_default().push((
                int("slot"),
                tool,
                reward,
                int("token_cost"),
                attested,
            ));
        }
        for (trace_id, mut calls) in runs {
            calls.sort_by_key(|c| c.0);
            if !calls.iter().any(|c| c.2.is_some()) {
                continue;
            }
            out.push(Demonstration {
                question_id: text("qid"),
                trace_id,
                question: text("text"),
                tools: calls.iter().map(|c| c.1.clone()).collect(),
                reward: calls.iter().filter_map(|c| c.2).fold(0.0, f64::max),
                token_cost: calls.iter().map(|c| c.3.max(0) as u64).sum(),
                attested: calls.iter().any(|c| c.4),
                similarity: 0.0,
                gain: 0.0,
            });
        }
    }
    out
}

#[test]
fn the_fast_scan_reads_the_same_runs_in_the_same_order() {
    let mut s = GraphStore::new();
    let tools: Vec<NodeId> = ["graph_query", "lookup", "vector_search"]
        .iter()
        .map(|t| tool(&mut s, t))
        .collect();
    // A node a USED_TOOL edge points at that is no tool: its calls do not count.
    let nameless =
        s.create_node_with_properties("default", vec![Label::new(AGENT_TOOL)], PropertyMap::new());
    // A USED_TOOL edge from something that is not a question.
    let other =
        s.create_node_with_properties("default", vec![Label::new("Person")], PropertyMap::new());
    let mut e = PropertyMap::new();
    e.insert("trace_id".into(), PropertyValue::String("x".into()));
    e.insert("reward".into(), PropertyValue::Float(1.0));
    e.insert("used".into(), PropertyValue::Boolean(true));
    s.create_edge_with_properties(other, tools[0], "USED_TOOL", e)
        .unwrap();

    for i in 0..60usize {
        let mut p = PropertyMap::new();
        p.insert(
            "qid".into(),
            PropertyValue::String(format!("q{:02}", (i * 37) % 60)),
        );
        p.insert(
            "text".into(),
            PropertyValue::String(format!("Question {i} about Delhi")),
        );
        let q = s.create_node_with_properties("default", vec![Label::new(AGENT_QUESTION)], p);
        // Two runs per question, calls written out of slot order.
        for run in 0..2usize {
            for slot in (0..1 + (i + run) % 3).rev() {
                let mut e = PropertyMap::new();
                e.insert("slot".into(), PropertyValue::Integer(slot as i64));
                if (i + slot) % 11 != 0 {
                    e.insert(
                        "trace_id".into(),
                        PropertyValue::String(format!("t{}-{run}", 59 - i)),
                    );
                }
                e.insert(
                    "token_cost".into(),
                    PropertyValue::Integer(((i * 13 + slot) % 90) as i64 - 5),
                );
                if (i + run) % 4 != 0 {
                    e.insert(
                        "reward".into(),
                        PropertyValue::Float(((i + slot) % 10) as f64 / 10.0),
                    );
                    e.insert("used".into(), PropertyValue::Boolean(slot % 2 == 0));
                }
                e.insert(
                    "attested".into(),
                    PropertyValue::Boolean((i + run + slot) % 3 == 0),
                );
                let target = if (i + slot) % 13 == 0 {
                    nameless
                } else {
                    tools[(i + slot + run) % tools.len()]
                };
                s.create_edge_with_properties(q, target, "USED_TOOL", e)
                    .unwrap();
            }
            // An edge of another type between the same nodes.
            s.create_edge(q, tools[0], "MENTIONS").unwrap();
        }
    }
    let expected = reference_judged_runs(&s);
    assert!(
        expected.len() > 40,
        "the fixture judges most runs: {}",
        expected.len()
    );
    assert_eq!(judged_runs(&s), expected);
}

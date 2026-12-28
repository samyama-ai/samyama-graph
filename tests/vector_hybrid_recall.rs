//! Recall of hybrid vector + graph + hierarchy queries at low selectivity
//! (#2256, NDS-07).
//!
//! CH-BENCH-HYBRID measured recall@10 of 0.332 at 2% selectivity, with the
//! search taking the k nearest of all nodes and the filter applied to them
//! afterwards. The fixture here has the same shape at a smaller scale:
//! clustered cosine embeddings, a topic that holds 2% of the documents, and
//! queries drawn from the other topics, so the passing documents are never
//! among the global nearest -- the case post-filtering cannot answer.
//!
//! Three ways to write the filter, each checked against an exact scan of the
//! passing documents:
//!
//! - a WHERE on the yielded node (`node.topic = 0`), the benchmark's HV-2;
//! - a MATCH from the node to a `:Topic` (graph reachability);
//! - a MATCH from the node to a `:Concept` under a hierarchy root, with
//!   `subsumes(c, r)` in its WHERE, the benchmark's HV-3 written as one
//!   statement.
//!
//! The same MATCH after a `WITH` keeps the k it was handed, so it still
//! filters afterwards; its low recall here shows the fixture does exercise
//! the case. Recall is asserted, never time.

use std::collections::HashMap;

use samyama::graph::{GraphStore, Label, NodeId, PropertyValue};
use samyama::query::executor::{MutQueryExecutor, QueryExecutor, Value};
use samyama::query::parser::parse_query;

const N: usize = 3_000;
const DIM: usize = 16;
const TOPICS: usize = 50;
/// A complete binary tree of 63 concepts; the parent of `i` is `(i - 1) / 2`.
const CONCEPTS: usize = 63;
/// `C15` with its children `C31` and `C32`: 3 of 63 concepts, about 4.8% of
/// the documents.
const ROOT: usize = 15;
const QUERIES: usize = 20;

fn write(s: &mut GraphStore, q: &str) {
    let query = parse_query(q).unwrap_or_else(|e| panic!("{q}: {e:?}"));
    MutQueryExecutor::new(s, "default".into())
        .execute(&query)
        .unwrap_or_else(|e| panic!("{q}: {e:?}"));
}

/// Deterministic values in [-1, 1).
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 40) as f32 / (1u64 << 24) as f32) * 2.0 - 1.0
    }
}

fn normalized(mut v: Vec<f32>) -> Vec<f32> {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-12);
    v.iter_mut().for_each(|x| *x /= norm);
    v
}

struct Fixture {
    store: GraphStore,
    vectors: Vec<Vec<f32>>,
    queries: Vec<Vec<f32>>,
}

fn topic(i: usize) -> usize {
    i % TOPICS
}

fn concept(i: usize) -> usize {
    (i * 37) % CONCEPTS
}

/// Whether concept `c` is `ROOT` or below it.
fn under_root(mut c: usize) -> bool {
    loop {
        if c == ROOT {
            return true;
        }
        if c == 0 {
            return false;
        }
        c = (c - 1) / 2;
    }
}

fn fixture() -> Fixture {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let centers: Vec<Vec<f32>> = (0..TOPICS)
        .map(|_| normalized((0..DIM).map(|_| rng.next()).collect()))
        .collect();
    let around =
        |rng: &mut Rng, c: &[f32]| normalized(c.iter().map(|x| x + 0.15 * rng.next()).collect());
    let vectors: Vec<Vec<f32>> = (0..N)
        .map(|i| around(&mut rng, &centers[topic(i)]))
        .collect();
    // Queries from every topic but the filtered one.
    let queries: Vec<Vec<f32>> = (0..QUERIES)
        .map(|j| around(&mut rng, &centers[1 + j % (TOPICS - 1)]))
        .collect();

    let mut s = GraphStore::new();
    write(
        &mut s,
        &format!(
            "CREATE VECTOR INDEX doc_vec FOR (d:Doc) ON (d.vec) \
             OPTIONS {{dimensions: {DIM}, similarity: 'cosine'}}"
        ),
    );
    write(&mut s, "CREATE INDEX ON :Doc(topic)");
    for chunk in (0..N).collect::<Vec<_>>().chunks(250) {
        let nodes: Vec<String> = chunk
            .iter()
            .map(|&i| {
                let v: Vec<String> = vectors[i].iter().map(|x| format!("{x:?}")).collect();
                format!(
                    "(:Doc {{id: {i}, topic: {}, vec: [{}]}})",
                    topic(i),
                    v.join(", ")
                )
            })
            .collect();
        write(&mut s, &format!("CREATE {}", nodes.join(", ")));
    }
    let topics: Vec<String> = (0..TOPICS)
        .map(|t| format!("(:Topic {{id: {t}}})"))
        .collect();
    write(&mut s, &format!("CREATE {}", topics.join(", ")));
    let concepts: Vec<String> = (0..CONCEPTS)
        .map(|c| format!("(:Concept {{cid: {c}, code: 'C{c}'}})"))
        .collect();
    write(&mut s, &format!("CREATE {}", concepts.join(", ")));

    let by_id = |s: &GraphStore, label: &str, key: &str| -> HashMap<i64, NodeId> {
        s.get_nodes_by_label(&Label::new(label))
            .iter()
            .map(|n| match s.node_property(n.id, key) {
                Some(PropertyValue::Integer(i)) => (i, n.id),
                other => panic!("{label}.{key}: {other:?}"),
            })
            .collect()
    };
    let docs = by_id(&s, "Doc", "id");
    let topic_nodes = by_id(&s, "Topic", "id");
    let concept_nodes = by_id(&s, "Concept", "cid");
    for c in 1..CONCEPTS {
        s.create_edge(
            concept_nodes[&(c as i64)],
            concept_nodes[&(((c - 1) / 2) as i64)],
            "IS_A",
        )
        .unwrap();
    }
    for i in 0..N {
        let d = docs[&(i as i64)];
        s.create_edge(d, topic_nodes[&(topic(i) as i64)], "IN_TOPIC")
            .unwrap();
        s.create_edge(d, concept_nodes[&(concept(i) as i64)], "TAGGED_WITH")
            .unwrap();
    }
    write(
        &mut s,
        "CREATE HIERARCHY INDEX concept_hier ON ()-[:IS_A]->()",
    );
    Fixture {
        store: s,
        vectors,
        queries,
    }
}

fn literal(v: &[f32]) -> String {
    let parts: Vec<String> = v.iter().map(|x| format!("{x:?}")).collect();
    format!("[{}]", parts.join(", "))
}

/// The `id` column, in order.
fn ids(s: &GraphStore, q: &str) -> Vec<i64> {
    let query = parse_query(q).unwrap_or_else(|e| panic!("{q}: {e:?}"));
    QueryExecutor::new(s)
        .execute(&query)
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .records
        .iter()
        .map(|r| match r.get("id") {
            Some(Value::Property(PropertyValue::Integer(i))) => *i,
            other => panic!("{q}: {other:?}"),
        })
        .collect()
}

fn explain(s: &GraphStore, q: &str) -> String {
    let query = parse_query(&format!("EXPLAIN {q}")).unwrap_or_else(|e| panic!("{q}: {e:?}"));
    let batch = QueryExecutor::new(s).execute(&query).unwrap();
    let text = match batch.records[0].get("plan") {
        Some(Value::Property(PropertyValue::String(t))) => t.clone(),
        other => panic!("{other:?}"),
    };
    assert!(
        samyama::query::executor::undescribed_plan_lines(&text).is_empty(),
        "{text}"
    );
    text
}

/// The 10 documents `pass` accepts with the highest cosine similarity to `q`.
fn exact(f: &Fixture, q: &[f32], pass: impl Fn(usize) -> bool) -> Vec<i64> {
    let mut scored: Vec<(usize, f32)> = (0..N)
        .filter(|&i| pass(i))
        .map(|i| {
            (
                i,
                f.vectors[i].iter().zip(q).map(|(a, b)| a * b).sum::<f32>(),
            )
        })
        .collect();
    scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());
    scored.iter().take(10).map(|p| p.0 as i64).collect()
}

/// Mean recall@10 over the queries of the statement `cypher` builds from a
/// query vector literal, against `pass`.
fn recall(f: &Fixture, cypher: impl Fn(&str) -> String, pass: impl Fn(usize) -> bool) -> f64 {
    let mut hits = 0;
    let mut total = 0;
    for q in &f.queries {
        let stmt = cypher(&literal(q));
        let got = ids(&f.store, &stmt);
        assert!(got.len() <= 10, "{stmt}: {got:?}");
        assert!(
            got.iter().all(|&id| pass(id as usize)),
            "a row fails the filter: {got:?}"
        );
        let want = exact(f, q, &pass);
        hits += got.iter().filter(|id| want.contains(id)).count();
        total += want.len();
    }
    hits as f64 / total as f64
}

/// The three filters, as the tail of a statement after `YIELD node, score`.
const WHERE_TOPIC: &str = "WHERE node.topic = 0";
const MATCH_TOPIC: &str = "MATCH (node)-[:IN_TOPIC]->(:Topic {id: 0})";
const MATCH_CONCEPT: &str = "MATCH (node)-[:TAGGED_WITH]->(c:Concept), (r:Concept {code: 'C15'}) \
                             WHERE subsumes(c, r)";

fn statement(k: usize, filter: &str) -> impl Fn(&str) -> String + '_ {
    move |q| {
        format!(
            "CALL db.index.vector.queryNodes('Doc', 'vec', {q}, {k}) YIELD node, score \
             {filter} RETURN node.id AS id, score ORDER BY score DESC LIMIT 10"
        )
    }
}

/// The benchmark's HV-2 statement: k = 200, then the top 10 by score.
#[test]
fn a_where_on_the_node_at_two_percent() {
    let f = fixture();
    for k in [10, 200] {
        let r = recall(&f, statement(k, WHERE_TOPIC), |i| topic(i) == 0);
        assert!(r >= 0.9, "k={k}: recall@10 {r:.3}");
    }
}

/// The same 2% written as a MATCH to the topic node.
#[test]
fn a_match_to_a_topic_at_two_percent() {
    let f = fixture();
    let plan = explain(
        &f.store,
        &statement(10, MATCH_TOPIC)(&literal(&f.queries[0])),
    );
    let search = plan
        .lines()
        .find(|l| l.contains("VectorSearch"))
        .unwrap_or_else(|| panic!("no vector search in\n{plan}"));
    assert!(
        search.contains("filter:"),
        "the MATCH is not applied in the search:\n{plan}"
    );
    for k in [10, 200] {
        let r = recall(&f, statement(k, MATCH_TOPIC), |i| topic(i) == 0);
        assert!(r >= 0.9, "k={k}: recall@10 {r:.3}");
    }
}

/// The benchmark's HV-3 as one statement: documents tagged with a concept
/// under `C15`.
#[test]
fn a_match_under_a_hierarchy_root() {
    let f = fixture();
    let plan = explain(
        &f.store,
        &statement(10, MATCH_CONCEPT)(&literal(&f.queries[0])),
    );
    let search = plan
        .lines()
        .find(|l| l.contains("VectorSearch"))
        .unwrap_or_else(|| panic!("no vector search in\n{plan}"));
    assert!(
        search.contains("filter:"),
        "the MATCH is not applied in the search:\n{plan}"
    );
    for k in [10, 200] {
        let r = recall(&f, statement(k, MATCH_CONCEPT), |i| under_root(concept(i)));
        assert!(r >= 0.9, "k={k}: recall@10 {r:.3}");
    }
}

/// After a `WITH`, the MATCH filters the k it was handed. At 2%, with the
/// queries away from the filtered topic, few of those pass: this is what the
/// tests above would measure if the filter did not reach the search, and the
/// gap between the two is what the fixture is for.
#[test]
fn after_a_with_the_match_still_filters_afterwards() {
    let f = fixture();
    let with = format!("WITH node, score {MATCH_TOPIC}");
    let post = recall(&f, statement(200, &with), |i| topic(i) == 0);
    let pushed = recall(&f, statement(200, MATCH_TOPIC), |i| topic(i) == 0);
    assert!(
        post < 0.5,
        "the fixture does not separate the plans: post-filter recall {post:.3}"
    );
    assert!(
        pushed >= 0.9 && pushed > post,
        "pushed {pushed:.3}, post-filter {post:.3}"
    );
}

//! A second MATCH that hangs off one bound variable but has its own anchor at
//! the far end is planned from that anchor and hash-joined (#2248).
//!
//! SNB BI-9 is the shape: `MATCH (f)-[:CONTAINER_OF]->(p2)-[:HAS_TAG]->(t2:Tag
//! {name: ...})` after a first MATCH that bound `f`. Chained, the walk from `f`
//! ran once per upstream row and met `t2`'s predicate only at the last hop:
//! 266,097 expanded posts and 870,866 checked tags for 332 rows at SF1. From
//! `t2` it is the tag's posts and their forums, joined on `f`.
//!
//! Each case is checked two ways: the plan (`HashJoin (on=f)` or not), and the
//! answer against the same question asked with a fresh variable `f2` and
//! `WHERE f = f2`, which shares nothing with the first clause and so cannot
//! take either the chain or the new join.

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::executor::{QueryExecutor, Value};
use samyama::query::parser::parse_query;

/// Four forums. Tag `A` and tag `B` posts are spread so that a forum has
/// both, one, or neither; one forum has several of each (the rows the chain
/// multiplied), and one post carries both tags (the row `p1 <> p2` removes).
fn fixture() -> GraphStore {
    let mut s = GraphStore::new();
    let node = |s: &mut GraphStore, label: &str, key: &str, v: PropertyValue| {
        let id = s.create_node(label);
        s.set_node_property("default", id, key.to_string(), v).unwrap();
        id
    };
    let tag_a = node(&mut s, "Tag", "name", PropertyValue::String("A".into()));
    let tag_b = node(&mut s, "Tag", "name", PropertyValue::String("B".into()));
    let tag_c = node(&mut s, "Tag", "name", PropertyValue::String("C".into()));
    let forums: Vec<_> =
        (0..4).map(|i| node(&mut s, "Forum", "id", PropertyValue::Integer(i))).collect();
    // (forum, tags) per post
    let posts: &[(usize, &[u8])] = &[
        (0, b"A"), (0, b"A"), (0, b"A"), (0, b"B"), (0, b"B"), (0, b"AB"), (0, b"C"),
        (1, b"A"), (1, b"C"),
        (2, b"B"), (2, b"C"),
        (3, b"A"), (3, b"B"),
    ];
    for (i, (f, tags)) in posts.iter().enumerate() {
        let p = node(&mut s, "Post", "id", PropertyValue::Integer(100 + i as i64));
        s.create_edge(forums[*f], p, "CONTAINER_OF").unwrap();
        for t in tags.iter() {
            let tag = match t { b'A' => tag_a, b'B' => tag_b, _ => tag_c };
            s.create_edge(p, tag, "HAS_TAG").unwrap();
        }
    }
    s
}

const LEGACY: &str = "CYPHER planner=legacy";

fn rows(store: &GraphStore, cypher: &str) -> Vec<String> {
    let q = parse_query(&format!("{LEGACY} {cypher}")).unwrap_or_else(|e| panic!("{cypher}: {e:?}"));
    let batch = QueryExecutor::new(store).execute(&q).unwrap();
    let mut out: Vec<String> = batch
        .records
        .iter()
        .map(|r| batch.columns.iter().map(|c| format!("{:?}", r.get(c))).collect::<Vec<_>>().join("|"))
        .collect();
    out.sort();
    out
}

fn plan(store: &GraphStore, cypher: &str) -> String {
    let q = parse_query(&format!("{LEGACY} EXPLAIN {cypher}")).unwrap();
    let batch = QueryExecutor::new(store).execute(&q).unwrap();
    match batch.records[0].get("plan") {
        Some(Value::Property(PropertyValue::String(t))) => t.clone(),
        other => panic!("{other:?}"),
    }
}

const FIRST: &str = "MATCH (f:Forum)-[:CONTAINER_OF]->(p1:Post)-[:HAS_TAG]->(t1:Tag {name: 'A'})";
const RET: &str = "RETURN f.id AS f, count(DISTINCT p1) AS a, count(DISTINCT p2) AS b";

/// The same question with nothing shared between the clauses.
fn reference(store: &GraphStore, second_from_tag: &str) -> Vec<String> {
    rows(store, &format!("{FIRST} MATCH {second_from_tag} WHERE f = f2 AND p1.id <> p2.id {RET}"))
}

#[test]
fn bi9_shape_is_joined_on_the_bound_variable_and_answers_the_same() {
    let s = fixture();
    for second in [
        "(f)-[:CONTAINER_OF]->(p2:Post)-[:HAS_TAG]->(t2:Tag {name: 'B'})",
        // Written from the anchor end, with the bound variable last.
        "(t2:Tag {name: 'B'})<-[:HAS_TAG]-(p2:Post)<-[:CONTAINER_OF]-(f)",
    ] {
        let q = format!("{FIRST} MATCH {second} WHERE p1.id <> p2.id {RET}");
        let text = plan(&s, &q);
        assert!(text.contains("HashJoin (on=f)"), "{second}:\n{text}");
        let got = rows(&s, &q);
        let want = reference(&s, "(t2:Tag {name: 'B'})<-[:HAS_TAG]-(p2:Post)<-[:CONTAINER_OF]-(f2:Forum)");
        assert_eq!(got, want, "{second}");
        // Forums 0 and 3 have both tags; forum 0's post tagged A and B is
        // both a p1 and a p2, and `p1 <> p2` only drops the pair with itself.
        assert_eq!(got.len(), 2, "{got:?}");
    }
}

#[test]
fn one_hop_and_unanchored_far_ends_keep_the_chain() {
    let s = fixture();
    for (second, reference_second) in [
        // One hop: an expand from `f` either way.
        ("(f)-[:CONTAINER_OF]->(p2:Post {id: 103})", "(f2:Forum)-[:CONTAINER_OF]->(p2:Post {id: 103})"),
        // A far end with a label but no property: nothing better to start from.
        ("(f)-[:CONTAINER_OF]->(p2:Post)-[:HAS_TAG]->(t2:Tag)", "(f2:Forum)-[:CONTAINER_OF]->(p2:Post)-[:HAS_TAG]->(t2:Tag)"),
        // A property but no label.
        ("(f)-[:CONTAINER_OF]->(p2:Post)-[:HAS_TAG]->(t2 {name: 'B'})", "(f2:Forum)-[:CONTAINER_OF]->(p2:Post)-[:HAS_TAG]->(t2 {name: 'B'})"),
    ] {
        let q = format!("{FIRST} MATCH {second} WHERE p1.id <> p2.id {RET}");
        let text = plan(&s, &q);
        assert!(!text.contains("HashJoin"), "{second}:\n{text}");
        assert_eq!(rows(&s, &q), reference(&s, reference_second), "{second}");
    }
}

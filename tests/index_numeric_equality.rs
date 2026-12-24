//! An index answers `=` the way the predicate does: `15 = 15.0` (#1664).
//!
//! With an index on an integer property, `WHERE p.id = 15.0` returned no rows
//! while the same predicate without the index, or in a `RETURN`, said `true`
//! for the node holding `15`. The index keyed `Integer(15)` and `Float(15.0)`
//! apart and looked up only the exact key. Nothing errored, so the caller
//! could not tell: a silent wrong answer, LANG-03's own class ("float-vs-int"
//! in its baseline). The CH-FUZZ partition oracle found it at 10^6 random
//! queries, as the one disagreement between `WHERE φ` and `RETURN (φ)`.
//!
//! Every case here is checked against the same query on a graph without the
//! index, so the expected answer is the engine's own unindexed one rather
//! than a number written into the test.
//!
//! **The unindexed plan was not a safe oracle on its own.** It pushes
//! `d.k = 5` into an expand, and an inline `{k: 5}` into a scan or a
//! relationship match, and each of those compared the stored value with the
//! derived `==`: `MATCH (v)-[:A]->(d:D) WHERE d.k = 5` missed a stored `5.0`
//! while `5 = d.k`, or the same predicate over a plain scan, found it. The
//! second half of this file uses the projection as the oracle instead --
//! `RETURN (φ)` per row, which nothing pushes down -- and checks every place
//! an equality is evaluated against the store rather than by the expression
//! evaluator.

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::QueryEngine;

fn graph(with_index: bool) -> (GraphStore, QueryEngine) {
    let mut s = GraphStore::new();
    let e = QueryEngine::new();
    for q in [
        "UNWIND range(1, 20) AS i CREATE (:P {id: i})",
        "CREATE (:P {id: 30.0})",
        "CREATE (:P {id: 0.0})",
        "CREATE (:P {id: 7.5})",
        "MATCH (a:P), (b:P) WHERE b.id = a.id + 1 CREATE (a)-[:R]->(b)",
    ] {
        e.execute_mut(q, &mut s, "default").unwrap();
    }
    if with_index {
        e.execute_mut("CREATE INDEX ON :P(id)", &mut s, "default")
            .unwrap();
    }
    (s, e)
}

fn ids(e: &QueryEngine, s: &GraphStore, q: &str) -> Vec<String> {
    let b = e.execute(q, s).unwrap_or_else(|err| panic!("{q}: {err}"));
    let mut out: Vec<String> = b
        .records
        .iter()
        .map(|r| format!("{:?}", r.get(&b.columns[0])))
        .collect();
    out.sort();
    out
}

#[test]
fn indexed_equality_agrees_with_the_unindexed_answer_across_integer_and_float() {
    let (plain_s, plain_e) = graph(false);
    let (idx_s, idx_e) = graph(true);
    let cases = [
        // The fuzz finding, as found and as minimised.
        "MATCH (:P)-[:R]->(p:P) WHERE (p.id IN [15, 15] AND 15.0 = p.id) RETURN p.id",
        "MATCH (p:P) WHERE p.id = 15.0 RETURN p.id",
        "MATCH (p:P) WHERE 15.0 = p.id RETURN p.id",
        // The other direction: an integer literal against a stored float.
        "MATCH (p:P) WHERE p.id = 30 RETURN p.id",
        "MATCH (p:P) WHERE p.id = 0 RETURN p.id",
        "MATCH (p:P) WHERE p.id = -0.0 RETURN p.id",
        // Not equal, so nothing either way.
        "MATCH (p:P) WHERE p.id = 7 RETURN p.id",
        "MATCH (p:P) WHERE p.id = 15.5 RETURN p.id",
        "MATCH (p:P) WHERE p.id = '15' RETURN p.id",
        // Unchanged: exact matches, and a non-integral float.
        "MATCH (p:P) WHERE p.id = 15 RETURN p.id",
        "MATCH (p:P) WHERE p.id = 7.5 RETURN p.id",
        // Ranges were already right; pinned so the fix cannot move them.
        "MATCH (p:P) WHERE p.id >= 15.0 RETURN p.id",
        "MATCH (p:P) WHERE p.id < 15.0 RETURN p.id",
        "MATCH (p:P) WHERE p.id > 15 RETURN p.id",
    ];
    let mut wrong = Vec::new();
    for q in cases {
        let want = ids(&plain_e, &plain_s, q);
        let got = ids(&idx_e, &idx_s, q);
        if got != want {
            wrong.push(format!(
                "{q}\n    without index: {want:?}\n    with index:    {got:?}"
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "the index disagrees with the scan:\n{}",
        wrong.join("\n")
    );

    // And the fixed cases really do find the row, so the agreement above is
    // not two empty answers agreeing.
    assert_eq!(
        ids(&idx_e, &idx_s, "MATCH (p:P) WHERE p.id = 15.0 RETURN p.id").len(),
        1
    );
    assert_eq!(
        ids(&idx_e, &idx_s, "MATCH (p:P) WHERE p.id = 30 RETURN p.id").len(),
        1
    );
}

#[test]
fn a_unique_constraint_treats_15_and_15_point_0_as_the_same_key() {
    let mut s = GraphStore::new();
    let e = QueryEngine::new();
    e.execute_mut(
        "CREATE CONSTRAINT FOR (n:U) REQUIRE n.k IS UNIQUE",
        &mut s,
        "default",
    )
    .unwrap();
    e.execute_mut("CREATE (:U {k: 15})", &mut s, "default")
        .unwrap();
    let dup = e.execute_mut("CREATE (:U {k: 15.0})", &mut s, "default");
    assert!(
        dup.is_err(),
        "15.0 = 15 in Cypher, so a second node holding it breaks the constraint"
    );
    let b = e.execute("MATCH (n:U) RETURN count(n)", &s).unwrap();
    assert_eq!(
        b.records[0].get(&b.columns[0]),
        Some(&samyama::query::Value::Property(PropertyValue::Integer(1)))
    );
}

/// A graph where every kind of number sits behind every kind of hop.
fn pushed_graph() -> (GraphStore, QueryEngine) {
    let mut s = GraphStore::new();
    let e = QueryEngine::new();
    for q in [
        "CREATE (:D {k: 5}), (:D {k: 5.0}), (:D {k: '5'}), (:D {k: 6}), (:D {k: true}), (:D {name: 'none'})",
        "MATCH (d:D) CREATE (:V)-[:A {w: d.k}]->(d)",
        "MATCH (d:D) CREATE (:W)-[:A]->(:M)-[:A]->(d)",
    ] {
        e.execute_mut(q, &mut s, "default").unwrap();
    }
    (s, e)
}

fn values(e: &QueryEngine, s: &GraphStore, q: &str) -> Vec<String> {
    let b = e.execute(q, s).unwrap_or_else(|err| panic!("{q}: {err}"));
    let mut out: Vec<String> = b
        .records
        .iter()
        .map(|r| format!("{:?}", r.get(&b.columns[0])))
        .collect();
    out.sort();
    out
}

/// The rows `pattern` keeps under `predicate`, by the projection: the same
/// pattern unfiltered, `RETURN x, (predicate)`, keeping the rows that say true.
fn by_projection(
    e: &QueryEngine,
    s: &GraphStore,
    pattern: &str,
    predicate: &str,
    x: &str,
) -> Vec<String> {
    let q = format!("MATCH {pattern} RETURN {x} AS x, ({predicate}) AS b");
    let b = e.execute(&q, s).unwrap_or_else(|err| panic!("{q}: {err}"));
    let mut out: Vec<String> = b
        .records
        .iter()
        .filter(|r| {
            matches!(
                r.get("b"),
                Some(samyama::query::Value::Property(PropertyValue::Boolean(
                    true
                )))
            )
        })
        .map(|r| format!("{:?}", r.get("x")))
        .collect();
    out.sort();
    out
}

#[test]
fn a_pushed_down_equality_agrees_with_the_projection_across_integer_and_float() {
    let (s, e) = pushed_graph();
    // (pattern, predicate, the same predicate written inline or as WHERE, returned value)
    let cases = [
        // An expand's pushed target equality (`ExpandOperator::target_props`),
        // and the planner's no-index fallback that resolves it to ids.
        (
            "(v:V)-[:A]->(d:D)",
            "d.k = 5",
            "MATCH (v:V)-[:A]->(d:D) WHERE d.k = 5",
            "d.k",
        ),
        (
            "(v:V)-[:A]->(d:D)",
            "d.k = 5.0",
            "MATCH (v:V)-[:A]->(d:D) WHERE d.k = 5.0",
            "d.k",
        ),
        (
            "(v:V)-[:A]->(d)",
            "d.k = 5",
            "MATCH (v:V)-[:A]->(d) WHERE d.k = 5",
            "d.k",
        ),
        // Inline properties on the target, the source scan, and a relationship.
        (
            "(v:V)-[:A]->(d:D)",
            "d.k = 5",
            "MATCH (v:V)-[:A]->(d:D {k: 5})",
            "d.k",
        ),
        ("(d:D)", "d.k = 5.0", "MATCH (d:D {k: 5.0})", "d.k"),
        (
            "(v:V)-[r:A]->(d:D)",
            "r.w = 5",
            "MATCH (v:V)-[r:A {w: 5}]->(d:D)",
            "r.w",
        ),
        (
            "(v:V)-[r:A]->(d:D)",
            "r.w = 5.0",
            "MATCH (v:V)-[r:A {w: 5.0}]->(d:D)",
            "r.w",
        ),
        // A variable-length expand's target.
        (
            "(w:W)-[:A*1..2]->(d:D)",
            "d.k = 5",
            "MATCH (w:W)-[:A*1..2]->(d:D {k: 5})",
            "d.k",
        ),
        // Not equal: a string, a different number, a boolean.
        (
            "(v:V)-[:A]->(d:D)",
            "d.k = '5'",
            "MATCH (v:V)-[:A]->(d:D) WHERE d.k = '5'",
            "d.k",
        ),
        (
            "(v:V)-[:A]->(d:D)",
            "d.k = 5.5",
            "MATCH (v:V)-[:A]->(d:D {k: 5.5})",
            "d.k",
        ),
    ];
    let mut wrong = Vec::new();
    for (pattern, predicate, query, x) in cases {
        let want = by_projection(&e, &s, pattern, predicate, x);
        let got = values(&e, &s, &format!("{query} RETURN {x}"));
        if got != want {
            wrong.push(format!(
                "{query}\n    projection: {want:?}\n    query:      {got:?}"
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "a pushed-down equality disagrees with RETURN (φ):\n{}",
        wrong.join("\n")
    );
    // Not two empty answers agreeing: 5 and 5.0 are both found behind a hop.
    assert_eq!(
        values(&e, &s, "MATCH (v:V)-[:A]->(d:D) WHERE d.k = 5 RETURN d.k").len(),
        2
    );
}

/// The store's own unique-key lookups (`try_create_node_with_properties`,
/// `find_node_by_unique`) re-check what the index returns. With the index now
/// answering `15.0` with the node holding `15`, an exact re-check would throw
/// that answer away again.
#[test]
fn the_store_unique_lookups_treat_15_and_15_point_0_as_one_key() {
    use samyama::graph::{Label, PropertyMap};
    let mut s = GraphStore::new();
    let e = QueryEngine::new();
    e.execute_mut(
        "CREATE CONSTRAINT FOR (n:U) REQUIRE n.k IS UNIQUE",
        &mut s,
        "default",
    )
    .unwrap();
    let props = |v: PropertyValue| -> PropertyMap { [("k".to_string(), v)].into_iter().collect() };
    let first = s
        .try_create_node_with_properties(
            "default",
            vec![Label::new("U")],
            props(PropertyValue::Integer(15)),
        )
        .expect("the first holder is admitted");
    let dup = s.try_create_node_with_properties(
        "default",
        vec![Label::new("U")],
        props(PropertyValue::Float(15.0)),
    );
    assert!(
        dup.is_err(),
        "15.0 = 15, so the checked create refuses a second holder"
    );
    let found = s.find_node_by_unique(&Label::new("U"), "k", &PropertyValue::Float(15.0));
    assert_eq!(
        found.unwrap(),
        Some(first),
        "find_node_by_unique(15.0) finds the node holding 15"
    );
}

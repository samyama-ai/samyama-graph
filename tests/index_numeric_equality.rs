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

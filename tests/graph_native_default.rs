//! Reads are planned by the rule-based planner unless asked otherwise (#1729).
//!
//! The graph-native, cost-based enumerator was the default from #1729. The
//! CH-REGRESS run for v1.18.0 measured 12 regressions against the LDBC BI
//! corpus with it on -- every one in the BI family, BI-3 at 136.6x, with the
//! IC, IS, CR and RW families unmoved -- so it is opt-in again until those
//! shapes are priced right. `SAMYAMA_GRAPH_NATIVE=true` is the way to it.
//!
//! The point of the default was VIS-06's plan diagram, which reads the cost
//! block EXPLAIN prints. That does not depend on the default: `CYPHER
//! planner=cost` asks for the enumerator per query, and
//! `dispatch_plan_match_inner` honours the per-query choice over the
//! server-wide one. The last test here is the one that keeps that true.
//!
//! One binary of its own: these tests set the process environment, which other
//! tests running in parallel would otherwise see.

use samyama::graph::GraphStore;
use samyama::query::QueryEngine;

fn store_with_a_pair() -> GraphStore {
    let mut store = GraphStore::new();
    QueryEngine::new()
        .execute_mut(
            "CREATE (:Person {n: 1})-[:KNOWS]->(:Person {n: 2})",
            &mut store,
            "default",
        )
        .unwrap();
    store
}

fn explain(store: &GraphStore, query: &str) -> String {
    let batch = QueryEngine::new().execute(query, store).expect("explain");
    format!("{:?}", batch.records[0].get("plan")).replace("\\n", "\n")
}

const PATTERN: &str = "EXPLAIN MATCH (p:Person)-[:KNOWS]->(q:Person) RETURN q";

#[test]
fn reads_are_rule_planned_unless_asked_for_the_enumerator() {
    let store = store_with_a_pair();

    std::env::remove_var("SAMYAMA_GRAPH_NATIVE");
    assert!(
        !samyama::query::graph_native_enabled(),
        "off when unset: the enumerator is opt-in"
    );
    let plan = explain(&store, PATTERN);
    assert!(
        !plan.contains("Candidates evaluated:"),
        "a default server plans with the rule-based planner, which has no cost block:\n{plan}"
    );

    for on in ["true", "1", "on", "yes", " true "] {
        std::env::set_var("SAMYAMA_GRAPH_NATIVE", on);
        assert!(samyama::query::graph_native_enabled(), "{on:?} turns it on");
        let plan = explain(&store, PATTERN);
        assert!(
            plan.contains("Candidates evaluated:"),
            "{on:?}: the enumerator reports its candidates:\n{plan}"
        );
        assert!(plan.contains("Chosen plan cost:"), "{on:?}: {plan}");
    }

    // Anything else is off, including the spellings that used to mean "on".
    for off in ["false", "0", "off", "no", "", "TRUE-ish", "2"] {
        std::env::set_var("SAMYAMA_GRAPH_NATIVE", off);
        assert!(
            !samyama::query::graph_native_enabled(),
            "{off:?} leaves it off"
        );
    }
    std::env::remove_var("SAMYAMA_GRAPH_NATIVE");
}

/// The reason reverting the default costs VIS-06 nothing: a caller that wants
/// plan costs names the planner, and gets it on a default server.
#[test]
fn the_cost_block_is_still_one_query_away_on_a_default_server() {
    let store = store_with_a_pair();
    std::env::remove_var("SAMYAMA_GRAPH_NATIVE");
    assert!(!samyama::query::graph_native_enabled(), "a default server");

    let plan = explain(
        &store,
        "CYPHER planner=cost EXPLAIN MATCH (p:Person)-[:KNOWS]->(q:Person) RETURN q",
    );
    assert!(
        plan.contains("Candidates evaluated:"),
        "`CYPHER planner=cost` overrides the server-wide default:\n{plan}"
    );
    assert!(plan.contains("Chosen plan cost:"), "{plan}");
}

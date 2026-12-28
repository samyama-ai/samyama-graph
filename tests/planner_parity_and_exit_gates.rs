//! Differential correctness & exit-gate parity suite between the rule-based
//! planner (`CYPHER planner=legacy`) and the cost-based graph-native planner
//! (`CYPHER planner=cost` and `CYPHER plan=1..K`), covering the exact query
//! shapes identified in ADR-045 (`EC-1`..`EC-5`):
//!
//! 1. Far-end-anchored two-`MATCH` analytical joins (`LDBC SNB BI-9` shape,
//!    #2515 / #2518).
//! 2. Cyclic triangles and 4-cycles in the presence of parallel edges and
//!    self-loops (`#2249` / `PERF-07` relationship uniqueness & multiplicity).
//! 3. `WITH` aggregation + post-`WITH` `WHERE` filtering + downstream `MATCH`.
//! 4. `OPTIONAL MATCH` combined with `count(...)` / `collect(...)` null-preserving
//!    anti-join and outer-join shapes.
//! 5. Non-enumerable fallback contract (`plan=1` succeeds via fallback, `plan=2`
//!    refuses cleanly with a `PlanningError` rather than silently running plan 1).

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::executor::{MutQueryExecutor, QueryExecutor, Value};
use samyama::query::parser::parse_query;

fn build_adr045_fixture() -> GraphStore {
    let mut store = GraphStore::new();
    let setup = [
        // Persons, Forums, Tags, Posts, Comments (miniature LDBC SNB-BI fixture).
        "UNWIND range(1, 24) AS i CREATE (:Person {id: i, country: CASE WHEN i % 4 = 0 THEN 'IN' ELSE 'US' END, active: i % 3 <> 0})",
        "UNWIND range(1, 6) AS i CREATE (:Tag {id: i, name: CASE WHEN i = 1 THEN 'GraphDB' WHEN i = 2 THEN 'Rust' ELSE 'Other' + toString(i) END})",
        "UNWIND range(1, 18) AS i CREATE (:Post {id: i, length: 40 + (i * 13) % 200})",
        "UNWIND range(1, 30) AS i CREATE (:Comment {id: i, length: 15 + (i * 7) % 90})",
        // Person <-[:HAS_CREATOR]- Post -[:HAS_TAG]-> Tag
        "MATCH (p:Person), (po:Post) WHERE po.id % 12 + 1 = p.id CREATE (po)-[:HAS_CREATOR]->(p)",
        "MATCH (po:Post), (t:Tag) WHERE (po.id % 6) + 1 = t.id CREATE (po)-[:HAS_TAG]->(t)",
        // Comment -[:REPLY_OF]-> Post, Comment -[:HAS_CREATOR]-> Person, Comment -[:HAS_TAG]-> Tag
        "MATCH (cm:Comment), (po:Post) WHERE (cm.id % 18) + 1 = po.id CREATE (cm)-[:REPLY_OF]->(po)",
        "MATCH (cm:Comment), (p:Person) WHERE ((cm.id * 5) % 24) + 1 = p.id CREATE (cm)-[:HAS_CREATOR]->(p)",
        "MATCH (cm:Comment), (t:Tag) WHERE ((cm.id + 1) % 6) + 1 = t.id CREATE (cm)-[:HAS_TAG]->(t)",
        // KNOWS graph with triangles, a 4-cycle, parallel edges, and a self-loop (#2249).
        "MATCH (a:Person), (b:Person) WHERE b.id = (a.id % 24) + 1 CREATE (a)-[:KNOWS]->(b)",
        "MATCH (a:Person), (b:Person) WHERE b.id = ((a.id + 1) % 24) + 1 CREATE (a)-[:KNOWS]->(b)",
        "MATCH (a:Person {id: 1}), (b:Person {id: 2}) CREATE (a)-[:KNOWS]->(b)", // parallel edge 1->2
        "MATCH (a:Person {id: 3}), (b:Person {id: 1}) CREATE (a)-[:KNOWS]->(b)", // closes directed triangle 1->2->3->1
        "MATCH (a:Person {id: 4}) CREATE (a)-[:KNOWS]->(a)",                     // self-loop on 4
        // Indexes so cost planner compares IndexLookup vs LabelScan + ExpandInto.
        "CREATE INDEX ON :Person(id)",
        "CREATE INDEX ON :Tag(name)",
        "CREATE INDEX ON :Post(id)",
    ];
    for q in setup {
        MutQueryExecutor::new(&mut store, "default".into())
            .execute(&parse_query(q).unwrap_or_else(|e| panic!("parse setup `{q}`: {e}")))
            .unwrap_or_else(|e| panic!("exec setup `{q}`: {e}"));
    }
    store
}

fn run_multiset(store: &GraphStore, cypher: &str) -> Result<Vec<String>, String> {
    let ast = parse_query(cypher).map_err(|e| e.to_string())?;
    let batch = QueryExecutor::new(store)
        .execute(&ast)
        .map_err(|e| e.to_string())?;
    let mut rows: Vec<String> = batch
        .records
        .iter()
        .map(|rec| {
            batch
                .columns
                .iter()
                .map(|col| match rec.get(col) {
                    Some(Value::Property(p)) => format!("{p:?}"),
                    None => "NULL".to_string(),
                    other => panic!("{cypher}: non-scalar column `{col}`: {other:?}"),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect();
    rows.sort();
    Ok(rows)
}

fn explain_text(store: &GraphStore, cypher: &str) -> String {
    let ast = parse_query(&format!("EXPLAIN {cypher}")).unwrap();
    let batch = QueryExecutor::new(store).execute(&ast).unwrap();
    match batch.records[0].get("plan") {
        Some(Value::Property(PropertyValue::String(s))) => s.clone(),
        other => panic!("unexpected EXPLAIN payload: {other:?}"),
    }
}

fn forceable_plan_count(explain: &str) -> Option<usize> {
    let line = explain
        .lines()
        .find(|l| l.starts_with("Forceable plans: "))?;
    line["Forceable plans: ".len()..]
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

const ADR045_EXIT_GATE_CORPUS: &[(&str, &str)] = &[
    // 1. Far-end-anchored two-MATCH joins (BI-9 style: selective Tag at far end of second MATCH).
    (
        "bi9_far_end_anchored_two_match",
        "MATCH (p:Person)<-[:HAS_CREATOR]-(po:Post) \
         MATCH (po)<-[:REPLY_OF]-(cm:Comment)-[:HAS_TAG]->(t:Tag {name: 'GraphDB'}) \
         RETURN p.id, po.id, cm.id",
    ),
    (
        "two_match_indexed_far_anchor_with_filter",
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.country = 'IN' \
         MATCH (b)<-[:HAS_CREATOR]-(po:Post)-[:HAS_TAG]->(t:Tag {name: 'Rust'}) \
         RETURN a.id, b.id, po.id",
    ),
    // 2. Cyclic patterns with parallel edges (1->2 x2) and self-loop (4->4).
    (
        "directed_triangle_with_parallel_edge_and_self_loop",
        "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person)-[:KNOWS]->(a) \
         RETURN a.id, b.id, c.id",
    ),
    (
        "mutual_knows_2_cycle_parallel_and_self_loop",
        "MATCH (a:Person)-[r1:KNOWS]->(b:Person)-[r2:KNOWS]->(a) \
         RETURN a.id, b.id",
    ),
    (
        "diamond_cycle_shared_endpoints",
        "MATCH (po:Post)-[:HAS_CREATOR]->(p:Person), \
               (cm:Comment)-[:REPLY_OF]->(po), \
               (cm)-[:HAS_CREATOR]->(p) \
         RETURN p.id, po.id, cm.id",
    ),
    // 3. WITH aggregation + post-WITH WHERE + second MATCH.
    (
        "with_aggregation_post_with_filter_and_join",
        "MATCH (p:Person)<-[:HAS_CREATOR]-(po:Post) \
         WITH p, count(po) AS post_cnt \
         WHERE post_cnt >= 1 AND p.country = 'IN' \
         MATCH (p)-[:KNOWS]->(friend:Person) \
         RETURN p.id, post_cnt, friend.id",
    ),
    (
        "tag_activity_rollup_with_having_filter",
        "MATCH (cm:Comment)-[:HAS_TAG]->(t:Tag) \
         WHERE cm.length > 30 \
         WITH t, count(cm) AS hits \
         WHERE hits >= 2 \
         RETURN t.name, hits",
    ),
    // 4. OPTIONAL MATCH + count / null handling (both 1-node outer MATCH -> min K=1, and 2-node outer MATCH -> min K>=2).
    (
        "optional_match_tag_filtered_replies_per_person",
        "MATCH (p:Person) WHERE p.id <= 10 \
         OPTIONAL MATCH (p)<-[:HAS_CREATOR]-(po:Post)-[:HAS_TAG]->(t:Tag {name: 'GraphDB'}) \
         RETURN p.id, count(po) AS graph_posts",
    ),
    (
        "optional_match_after_two_node_outer_match",
        "MATCH (a:Person)-[:KNOWS]->(p:Person) WHERE a.id <= 6 \
         OPTIONAL MATCH (p)<-[:HAS_CREATOR]-(po:Post)-[:HAS_TAG]->(t:Tag {name: 'GraphDB'}) \
         RETURN a.id, p.id, count(po) AS graph_posts",
    ),
    (
        "three_hop_chain_selective_far_tag_anchor",
        "MATCH (p:Person)<-[:HAS_CREATOR]-(po:Post)<-[:REPLY_OF]-(cm:Comment)-[:HAS_TAG]->(t:Tag {name: 'GraphDB'}) \
         RETURN p.id, po.id, cm.id",
    ),
];

#[test]
fn adr045_ec1_legacy_and_all_cost_plans_agree_across_exit_gate_corpus() {
    let store = build_adr045_fixture();
    let mut total_forced_plans = 0usize;
    let mut multi_plan_queries = 0usize;

    for &(name, query) in ADR045_EXIT_GATE_CORPUS {
        let legacy_rows = run_multiset(&store, &format!("CYPHER planner=legacy {query}"))
            .unwrap_or_else(|e| panic!("[{name}] legacy failed: {e}"));
        let cost_rows = run_multiset(&store, &format!("CYPHER planner=cost {query}"))
            .unwrap_or_else(|e| panic!("[{name}] cost failed: {e}"));

        assert_eq!(
            cost_rows, legacy_rows,
            "[{name}] CYPHER planner=cost diverged from CYPHER planner=legacy on `{query}`"
        );

        let cost_explain = explain_text(&store, &format!("CYPHER planner=cost {query}"));
        let k = forceable_plan_count(&cost_explain).unwrap_or_else(|| {
            panic!("[{name}] expected enumerable cost plan with `Forceable plans: K`, got:\n{cost_explain}")
        });
        assert!(k >= 1, "[{name}] expected K >= 1 for `{query}`, got K={k}");
        if k >= 2 {
            multi_plan_queries += 1;
        }

        for plan_idx in 1..=k {
            let forced_rows = run_multiset(&store, &format!("CYPHER plan={plan_idx} {query}"))
                .unwrap_or_else(|e| panic!("[{name}] CYPHER plan={plan_idx} failed: {e}"));
            assert_eq!(
                forced_rows, legacy_rows,
                "[{name}] CYPHER plan={plan_idx} (of {k}) diverged from legacy on `{query}`"
            );
            total_forced_plans += 1;
        }
    }

    assert!(
        multi_plan_queries >= 8,
        "expected >= 8 queries with multiple forceable plans, got {multi_plan_queries}"
    );
    assert!(
        total_forced_plans >= 20,
        "expected exit-gate corpus to exercise >= 20 forced candidate plans, ran {total_forced_plans}"
    );
}

#[test]
fn adr045_ec5_non_enumerable_pattern_falls_back_on_plan1_and_refuses_plan2() {
    let store = build_adr045_fixture();
    let varlen_query =
        "MATCH (a:Person {id: 1})-[:KNOWS*1..2]->(b:Person) RETURN DISTINCT b.id";

    let legacy_rows = run_multiset(&store, &format!("CYPHER planner=legacy {varlen_query}"))
        .expect("legacy varlen query should succeed");
    let cost_fallback_rows = run_multiset(&store, &format!("CYPHER planner=cost {varlen_query}"))
        .expect("cost planner should fall back cleanly to plan_match on variable-length paths");
    let plan1_rows = run_multiset(&store, &format!("CYPHER plan=1 {varlen_query}"))
        .expect("plan=1 on non-enumerable query must run the single fallback plan");

    assert!(!legacy_rows.is_empty(), "fixture should produce reachable 1..2 hop neighbors");
    assert_eq!(cost_fallback_rows, legacy_rows);
    assert_eq!(plan1_rows, legacy_rows);

    let plan2_err = run_multiset(&store, &format!("CYPHER plan=2 {varlen_query}"))
        .expect_err("plan=2 on non-enumerable variable-length MATCH must refuse cleanly");
    assert!(
        plan2_err.contains("cannot honour CYPHER plan=2")
            && plan2_err.contains("variable-length relationship"),
        "unexpected error for non-enumerable plan=2: {plan2_err}"
    );
}

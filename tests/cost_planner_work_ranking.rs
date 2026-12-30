//! The cost planner ranks candidates by estimated work (C_out), and a tie never
//! goes to the variable names (#2807).
//!
//! Every candidate plan for a query returns the same result, so ranking them by
//! estimated output rows separates them only through estimation error; ties
//! then went to the first start variable in alphabetical order, so renaming a
//! variable could change the plan.

use std::collections::HashSet;

use samyama::graph::GraphStore;
use samyama::query::executor::cost_model::{
    estimate_plan_cost, estimate_plan_work, CostModelContext,
};
use samyama::query::executor::logical_plan::PatternGraph;
use samyama::query::executor::plan_enumerator::{
    canonical_signature, enumerate_plans, EnumerationConfig,
};
use samyama::query::executor::plan_stability::{
    build_template_fixture, enumerate_multi_order_candidates, CostModelRegime, DiagramTemplate,
    ParametricCellContext,
};
use samyama::query::parser::parse_query;

/// A ring of `:P` nodes: every node looks alike to the catalog, so several
/// start variables estimate the same.
fn ring() -> GraphStore {
    let mut s = GraphStore::new();
    let nodes: Vec<_> = (0..30).map(|_| s.create_node("P")).collect();
    for i in 0..nodes.len() {
        s.create_edge(nodes[i], nodes[(i + 1) % nodes.len()], "K")
            .unwrap();
        s.create_edge(nodes[i], nodes[(i + 7) % nodes.len()], "K")
            .unwrap();
    }
    s
}

/// The chosen plan's signature with its variables renamed canonically.
fn chosen(store: &GraphStore, query: &str) -> String {
    let parsed = parse_query(query).unwrap();
    let pg = PatternGraph::from_match_clause(&parsed.match_clauses[0]);
    let vars: HashSet<String> = pg.nodes.keys().cloned().collect();
    let plans = enumerate_plans(
        &pg,
        parsed.where_clause.as_ref(),
        store.catalog(),
        &store.property_index,
        &EnumerationConfig::default(),
    );
    canonical_signature(&plans[0].0, &vars)
}

#[test]
fn renaming_a_variable_does_not_change_the_plan() {
    let s = ring();
    for shape in [
        "MATCH ({a}:P)-[:K]->({b}:P)-[:K]->({c}:P) RETURN {a}",
        "MATCH ({a}:P)-[:K]->({b}:P)<-[:K]-({c}:P) RETURN {b}",
        "MATCH ({a}:P)-[:K]->({b}:P)-[:K]->({c}:P), ({a})-[:K]->({c}) RETURN {a}",
    ] {
        let named =
            |a: &str, b: &str, c: &str| shape.replace("{a}", a).replace("{b}", b).replace("{c}", c);
        let base = chosen(&s, &named("a", "b", "c"));
        for (a, b, c) in [
            ("z", "y", "x"),
            ("c", "a", "b"),
            ("b", "c", "a"),
            ("node1", "m", "aa"),
        ] {
            assert_eq!(
                chosen(&s, &named(a, b, c)),
                base,
                "renamed to ({a}, {b}, {c}) in {shape}"
            );
        }
    }
}

#[test]
fn work_separates_the_bi6_candidates_that_rows_cannot() {
    let (pg, wc, catalog, index) = build_template_fixture(DiagramTemplate::LdbcBi6Complex).unwrap();
    let cell = ParametricCellContext {
        var_selectivity: Default::default(),
        hub_density: 0.05,
        hub_degree_multiplier: 40.0,
        direction_asymmetry: 1.0,
        regime: CostModelRegime::HistogramAndTopology,
    };
    let (candidates, _) =
        enumerate_multi_order_candidates(&pg, wc.as_ref(), &catalog, &index, &cell, 64, false);
    let ctx = CostModelContext::catalog_only(&catalog);
    let distinct = |xs: Vec<f64>| {
        let mut xs: Vec<u64> = xs.into_iter().map(|x| (x * 1e6).round() as u64).collect();
        xs.sort_unstable();
        xs.dedup();
        xs.len()
    };
    let rows = distinct(
        candidates
            .iter()
            .map(|(p, _)| estimate_plan_cost(p, &catalog))
            .collect(),
    );
    let work = distinct(
        candidates
            .iter()
            .map(|(p, _)| estimate_plan_work(p, &ctx))
            .collect(),
    );
    println!(
        "BI-6: {} candidates, {rows} distinct row estimates, {work} distinct work estimates",
        candidates.len()
    );
    assert_eq!(candidates.len(), 64);
    assert!(
        work > rows,
        "work ({work}) separates no more candidates than rows ({rows})"
    );
}

#[test]
fn work_counts_every_operator_and_rows_is_unchanged() {
    let s = ring();
    let parsed = parse_query("MATCH (a:P)-[:K]->(b:P) RETURN a").unwrap();
    let pg = PatternGraph::from_match_clause(&parsed.match_clauses[0]);
    let plans = enumerate_plans(
        &pg,
        None,
        s.catalog(),
        &s.property_index,
        &EnumerationConfig::default(),
    );
    let ctx = CostModelContext::catalog_only(s.catalog());
    for (plan, rows) in &plans {
        assert_eq!(
            *rows,
            estimate_plan_cost(plan, s.catalog()),
            "the returned number is still rows"
        );
        // A scan of 30 nodes, then an expand to their 60 neighbours: work counts both.
        assert!(
            estimate_plan_work(plan, &ctx) > *rows,
            "work did not count the scan under the expand"
        );
    }
}

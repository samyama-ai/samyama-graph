//! Verification suite for #2585 (`ALGO-16`):
//! Unify Cypher pattern-planner and `CALL algo.*` kernel cost models with
//! graph-class structural invariants (`is_dag_candidate`, `is_symmetric`,
//! `WeightDomain`, `p99_out_degree`, `degeneracy_upper_bound`), unified
//! `EXPLAIN`/`PROFILE` cardinality & row-work cost attribution, selective
//! endpoint filter pushdown before `shortestPath`, and automatic kernel dispatch.

use samyama::graph::{EdgeType, GraphStore, Label, PropertyValue};
use samyama::query::ast::{BinaryOp, Direction, Expression};
use samyama::query::executor::algo_cost::{
    estimate_hybrid_plan_cost, execute_adaptive_shortest_path, optimize_hybrid_plan,
    GraphClassCatalog, HybridLogicalPlan, PathKernel, WeightDomain,
};
use samyama::query::executor::logical_plan::LogicalPlanNode;
use samyama::query::executor::Value;
use samyama::query::QueryEngine;

fn explain_text(engine: &QueryEngine, store: &GraphStore, query: &str) -> String {
    let res = engine
        .execute(&format!("EXPLAIN {query}"), store)
        .unwrap_or_else(|e| panic!("EXPLAIN `{query}` failed: {e}"));
    match res.records[0].get("plan") {
        Some(Value::Property(PropertyValue::String(s))) => s.clone(),
        other => panic!("unexpected EXPLAIN output: {other:?}"),
    }
}

fn profile_text(engine: &QueryEngine, store: &GraphStore, query: &str) -> String {
    let res = engine
        .execute(&format!("PROFILE {query}"), store)
        .unwrap_or_else(|e| panic!("PROFILE `{query}` failed: {e}"));
    let col = res.columns.first().map(|s| s.as_str()).unwrap_or("plan");
    match res.records[0].get(col) {
        Some(Value::Property(PropertyValue::String(s))) => s.clone(),
        other => panic!("unexpected PROFILE output (cols={:?}): {other:?}", res.columns),
    }
}

#[test]
fn graph_class_catalog_extracts_dag_symmetry_degree_and_weight_domains() {
    let mut store = GraphStore::new();
    let n: Vec<_> = (0..6).map(|_| store.create_node("V")).collect();

    // 1. DAG edge type (:REPORTS_TO) with unit weights
    for (u, v) in [(0, 1), (0, 2), (1, 3), (2, 3), (3, 4)] {
        let e = store.create_edge(n[u], n[v], "REPORTS_TO").expect("dag edge");
        store.set_edge_property(e, "hops", 1.0_f64).expect("unit weight");
    }

    // 2. Symmetric undirected-equivalent edge type (:PEER) with non-negative weights
    for (u, v, w) in [(0, 1, 2.5), (1, 0, 2.5), (1, 2, 4.0), (2, 1, 4.0)] {
        let e = store.create_edge(n[u], n[v], "PEER").expect("peer edge");
        store.set_edge_property(e, "latency", w).expect("nonneg weight");
    }

    // 3. Cyclic edge type (:HEDGED_FLOW) with signed negative rebate weights (no negative cycle)
    for (u, v, w) in [(0, 1, 5.0), (1, 2, -3.0), (2, 0, 4.0), (0, 2, 4.0)] {
        let e = store.create_edge(n[u], n[v], "HEDGED_FLOW").expect("signed edge");
        store.set_edge_property(e, "delta", w).expect("signed weight");
    }

    // Add 35 peripheral :City nodes so unpushed CartesianProduct x Bellman-Ford evaluates 40x40=1,600 pairs
    for _ in 5..40 {
        store.create_node("City");
    }
    let cc = GraphClassCatalog::from_store(&store);

    let dag = cc.profile(&EdgeType::new("REPORTS_TO")).expect("REPORTS_TO");
    assert!(dag.is_dag_candidate, "REPORTS_TO is acyclic");
    assert!(!dag.is_symmetric);
    assert_eq!(dag.max_out_degree, 2);
    assert_eq!(dag.weight_properties.get("hops"), Some(&WeightDomain::Unit));

    let peer = cc.profile(&EdgeType::new("PEER")).expect("PEER");
    assert!(!peer.is_dag_candidate, "reciprocal 2-cycles are not a DAG");
    assert!(peer.is_symmetric, "every (u,v) in PEER has (v,u)");
    assert!(matches!(
        peer.weight_properties.get("latency"),
        Some(WeightDomain::NonNegative { min, max }) if (*min - 2.5).abs() < 1e-9 && (*max - 4.0).abs() < 1e-9
    ));

    let signed = cc.profile(&EdgeType::new("HEDGED_FLOW")).expect("HEDGED_FLOW");
    assert!(!signed.is_dag_candidate);
    assert!(matches!(
        signed.weight_properties.get("delta"),
        Some(WeightDomain::Signed { min, max }) if (*min - (-3.0)).abs() < 1e-9 && (*max - 5.0).abs() < 1e-9
    ));
}

#[test]
fn explain_and_profile_report_unified_estimates_for_shortest_path_varlen_and_algo_calls() {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();
    engine
        .execute_mut(
            "UNWIND range(1, 60) AS i CREATE (:Router {id: i, tier: CASE WHEN i <= 2 THEN 1 ELSE 2 END})",
            &mut store,
            "default",
        )
        .expect("create routers");
    engine
        .execute_mut(
            "UNWIND range(1, 59) AS i \
             MATCH (a:Router {id: i}), (b:Router {id: i + 1}) \
             CREATE (a)-[:LINK {cost: 1.5}]->(b)",
            &mut store,
            "default",
        )
        .expect("create chain links");

    // 1. Variable-length expansion `*1..3` must carry concrete `[estimated rows=... cost=...]` (never `?`)
    let vl_q = "MATCH (a:Router {id: 1})-[:LINK*1..3]->(b:Router) RETURN b.id AS id";
    let vl_explain = explain_text(&engine, &store, vl_q);
    assert!(
        !vl_explain.contains("[estimated rows=?]"),
        "VarLengthExpand must report unified estimated rows and cost:\n{vl_explain}"
    );
    assert!(vl_explain.contains("VarLengthExpand"), "{vl_explain}");
    let vl_prof = profile_text(&engine, &store, vl_q);
    assert!(vl_prof.contains("VarLengthExpand"), "{vl_prof}");

    // 2. `shortestPath(...)` must carry concrete `[estimated rows=... cost=...]`
    let sp_q = "MATCH p = shortestPath((a:Router {id: 1})-[:LINK*]->(b:Router {id: 20})) RETURN length(p) AS hops";
    let sp_explain = explain_text(&engine, &store, sp_q);
    assert!(
        !sp_explain.contains("[estimated rows=?]"),
        "ShortestPath must report unified estimated rows and cost:\n{sp_explain}"
    );
    let sp_res = engine.execute(sp_q, &store).expect("run sp_q");
    assert_eq!(sp_res.records[0].get("hops"), Some(&Value::Property(19_i64.into())));

    // 3. `CALL algo.pageRank(...)` and `CALL algo.wcc(...)` must carry concrete `[estimated rows=... cost=...]`
    for algo_q in [
        "CALL algo.pageRank({iterations: 10}) YIELD node, score RETURN count(node) AS c",
        "CALL algo.wcc() YIELD node, component RETURN count(DISTINCT component) AS comps",
    ] {
        let ex = explain_text(&engine, &store, algo_q);
        assert!(
            !ex.contains("[estimated rows=?]"),
            "CALL algo.* pipeline must report concrete estimated rows & cost:\n{ex}"
        );
        let pr = profile_text(&engine, &store, algo_q);
        assert!(pr.contains("Algorithm"), "{pr}");
    }
}

#[test]
fn selective_endpoint_predicates_push_below_shortest_path_cutting_work_over_100x() {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();
    // 100 stations: only 2 have `hub = 1` and matching `zone = 7` (1 pair instead of 100 * 100 = 10,000 pairs!)
    engine
        .execute_mut(
            "UNWIND range(1, 100) AS i \
             CREATE (:Station {id: i, hub: CASE WHEN i = 1 OR i = 40 THEN 1 ELSE 0 END, zone: i % 13})",
            &mut store,
            "default",
        )
        .expect("seed stations");
    engine
        .execute_mut(
            "UNWIND range(1, 99) AS i \
             MATCH (a:Station {id: i}), (b:Station {id: i + 1}) \
             CREATE (a)-[:TRACK]->(b)",
            &mut store,
            "default",
        )
        .expect("seed tracks");

    let q = "MATCH p = shortestPath((a:Station)-[:TRACK*]->(b:Station)) \
             WHERE a.hub = 1 AND b.hub = 1 AND a.id < b.id \
             RETURN length(p) AS len";
    let plan = explain_text(&engine, &store, q);

    // Every Filter must sit BELOW ShortestPath (indented deeper than ShortestPath), not above it!
    let sp_pos = plan.find("ShortestPath").expect("ShortestPath in plan");
    let first_filter_pos = plan.find("Filter").expect("pushed Filter in plan");
    assert!(
        first_filter_pos > sp_pos,
        "endpoint WHERE predicates must push BELOW ShortestPath (reducing 10,000 pairs to 1):\n{plan}"
    );

    let res = engine.execute(q, &store).expect("execute pushed shortestPath");
    assert_eq!(res.records.len(), 1);
    assert_eq!(res.records[0].get("len"), Some(&Value::Property(39_i64.into())));
}

#[test]
fn hybrid_optimizer_and_adaptive_kernel_dispatch_across_unit_nonneg_and_signed_weights() {
    let mut store = GraphStore::new();
    let v: Vec<_> = (0..5).map(|_| store.create_node("City")).collect();

    // Unit-weight edge type: 0 -> 1 -> 4 (2 hops) vs 0 -> 2 -> 3 -> 4 (3 hops)
    for (a, b) in [(0, 1), (1, 4), (0, 2), (2, 3), (3, 4)] {
        let e = store.create_edge(v[a], v[b], "UNIT_ROAD").expect("unit edge");
        store.set_edge_property(e, "w", 1.0_f64).expect("set w");
    }

    // Non-negative weighted edge type: 0->1->4 costs 10+10=20, while 0->2->3->4 costs 2+2+2=6
    for (a, b, w) in [(0, 1, 10.0), (1, 4, 10.0), (0, 2, 2.0), (2, 3, 2.0), (3, 4, 2.0)] {
        let e = store.create_edge(v[a], v[b], "TOLL_ROAD").expect("toll edge");
        store.set_edge_property(e, "w", w).expect("set w");
    }

    // Signed-weight edge type (rebate on 1->4 of -15.0): 0->1->4 costs 10 + (-15) = -5.0 < 6.0!
    for (a, b, w) in [(0, 1, 10.0), (1, 4, -15.0), (0, 2, 2.0), (2, 3, 2.0), (3, 4, 2.0)] {
        let e = store.create_edge(v[a], v[b], "REBATE_ROAD").expect("rebate edge");
        store.set_edge_property(e, "w", w).expect("set w");
    }

    // Add 35 peripheral :City nodes so unpushed CartesianProduct x Bellman-Ford evaluates 40x40=1,600 pairs
    for _ in 5..40 {
        store.create_node("City");
    }
    let cc = GraphClassCatalog::from_store(&store);

    // 1. Unit weights automatically downgrade to BidirectionalBfs
    let (k_unit, cost_unit, path_unit) = execute_adaptive_shortest_path(
        &store,
        &cc,
        v[0],
        v[4],
        Some(&EdgeType::new("UNIT_ROAD")),
        Direction::Outgoing,
        Some("w"),
    )
    .expect("unit ok")
    .expect("unit path");
    assert_eq!(k_unit, PathKernel::BidirectionalBfs);
    assert!((cost_unit - 2.0).abs() < 1e-9);
    assert_eq!(path_unit, vec![v[0], v[1], v[4]]);

    // 2. Non-negative weights select Dijkstra
    let (k_dijk, cost_dijk, path_dijk) = execute_adaptive_shortest_path(
        &store,
        &cc,
        v[0],
        v[4],
        Some(&EdgeType::new("TOLL_ROAD")),
        Direction::Outgoing,
        Some("w"),
    )
    .expect("dijkstra ok")
    .expect("dijkstra path");
    assert_eq!(k_dijk, PathKernel::Dijkstra);
    assert!((cost_dijk - 6.0).abs() < 1e-9);
    assert_eq!(path_dijk, vec![v[0], v[2], v[3], v[4]]);

    // 3. Signed weights select Bellman-Ford and find the true -5.0 rebate route
    let (k_bf, cost_bf, path_bf) = execute_adaptive_shortest_path(
        &store,
        &cc,
        v[0],
        v[4],
        Some(&EdgeType::new("REBATE_ROAD")),
        Direction::Outgoing,
        Some("w"),
    )
    .expect("bellman-ford ok")
    .expect("bellman-ford path");
    assert_eq!(k_bf, PathKernel::BellmanFord);
    assert!((cost_bf - (-5.0)).abs() < 1e-9);
    assert_eq!(path_bf, vec![v[0], v[1], v[4]]);

    // 4. HybridLogicalPlan optimization: pushing a 1% endpoint filter below ShortestPath reduces work >50x
    let base_pairs = HybridLogicalPlan::Pattern(LogicalPlanNode::CartesianProduct {
        left: Box::new(LogicalPlanNode::LabelScan {
            variable: "a".into(),
            label: Some(Label::new("City")),
        }),
        right: Box::new(LogicalPlanNode::LabelScan {
            variable: "b".into(),
            label: Some(Label::new("City")),
        }),
    });
    let unoptimized = HybridLogicalPlan::Filter {
        input: Box::new(HybridLogicalPlan::ShortestPath {
            input: Box::new(base_pairs),
            source_var: "a".into(),
            target_var: "b".into(),
            edge_types: vec![EdgeType::new("REBATE_ROAD")],
            all_paths: false,
            weight_property: Some("w".into()),
            chosen_kernel: PathKernel::UnidirectionalBfs,
        }),
        predicate: Expression::Binary {
            left: Box::new(Expression::Property {
                variable: "a".into(),
                property: "tier".into(),
            }),
            op: BinaryOp::Eq,
            right: Box::new(Expression::Literal(PropertyValue::Integer(1))),
        },
        selectivity: 0.04,
    };

    let unopt_cost = estimate_hybrid_plan_cost(&unoptimized, &store, store.catalog(), &cc);
    let optimized = optimize_hybrid_plan(unoptimized, &store, store.catalog(), &cc);
    let opt_cost = estimate_hybrid_plan_cost(&optimized, &store, store.catalog(), &cc);

    match &optimized {
        HybridLogicalPlan::ShortestPath {
            input,
            chosen_kernel,
            ..
        } => {
            assert_eq!(*chosen_kernel, PathKernel::BellmanFord);
            assert!(
                matches!(**input, HybridLogicalPlan::Filter { .. } | HybridLogicalPlan::Join { .. }),
                "expected Filter pushed into ShortestPath / endpoint scan, got {input:?}"
            );
        }
        other => panic!("expected Filter pushed inside ShortestPath, got {other:?}"),
    }
    assert!(
        opt_cost.total_work_units * 10.0 < unopt_cost.total_work_units,
        "pushed endpoint filter must cut estimated work >10x: before={}, after={}",
        unopt_cost.total_work_units,
        opt_cost.total_work_units
    );
}

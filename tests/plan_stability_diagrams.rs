//! Integration tests for `VIS-06` topology-axis plan-stability diagrams,
//! `CYPHER plan=N` oracle plan-regret harness, Haritsa anorexic reduction,
//! and Bellman dominated-prefix candidate pruning (`#2584`).

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::sync::RwLock;
use tower::ServiceExt;

use samyama::graph::{GraphStore, Label};
use samyama::http::HttpServer;
use samyama::query::executor::plan_enumerator::{enumerate_plans_pruned, EnumerationConfig};
use samyama::query::executor::plan_stability::{
    build_template_fixture, enumerate_multi_order_candidates, evaluate_oracle_regret_grid,
    generate_plan_diagram, reduce_plan_diagram_at_threshold, render_plan_diagram_svg,
    CostModelRegime, DiagramTemplate, GridMode, ParametricCellContext, PlanDiagramConfig,
};

#[test]
fn topology_and_histogram_diagrams_break_flat_degeneracy_at_32_and_100_resolutions() {
    // 1. Pre-histogram FlatConstants regime collapses to a flat degenerate diagram.
    let flat = generate_plan_diagram(&PlanDiagramConfig {
        mode: GridMode::Selectivity2d,
        regime: CostModelRegime::FlatConstants,
        template: DiagramTemplate::LdbcIc2Chain,
        grid_size: 32,
        ..PlanDiagramConfig::default()
    })
    .expect("flat 32x32 diagram");
    assert_eq!(flat.distinct_plans, 1, "flat constants should yield degenerate single-plan grid");
    assert!(flat.shannon_entropy_bits.abs() < 1e-9);

    // 2. Post-histogram + topology 32x32 Selectivity2D and 100x100 SelectivityByTopology
    //    expose distinct plan regions, direction-flip boundaries, and monotone anorexic reduction.
    let sel_2d = generate_plan_diagram(&PlanDiagramConfig {
        mode: GridMode::Selectivity2d,
        regime: CostModelRegime::HistogramAndTopology,
        template: DiagramTemplate::LdbcIc2Chain,
        grid_size: 32,
        ..PlanDiagramConfig::default()
    })
    .expect("32x32 selectivity2d diagram");
    assert!(
        sel_2d.distinct_plans >= 3,
        "expected >= 3 distinct plans across 2-D selectivity sweep, got {}",
        sel_2d.distinct_plans
    );
    assert!(sel_2d.shannon_entropy_bits > 0.35);

    let topo_100 = generate_plan_diagram(&PlanDiagramConfig {
        mode: GridMode::SelectivityByTopology,
        regime: CostModelRegime::HistogramAndTopology,
        template: DiagramTemplate::CyclicTriangleTag,
        grid_size: 100,
        ..PlanDiagramConfig::default()
    })
    .expect("100x100 topology diagram");
    assert_eq!(topo_100.plan_grid.len(), 100);
    assert_eq!(topo_100.plan_grid[0].len(), 100);
    assert!(
        topo_100.distinct_plans >= 3,
        "expected >= 3 distinct plans on 100x100 cyclic topology grid, got {}",
        topo_100.distinct_plans
    );
    assert!(
        !topo_100.direction_flip_boundaries.is_empty(),
        "expected non-empty traversal direction-flip boundary cells"
    );

    // Verify Haritsa cost-threshold reduction curve is monotonically non-increasing in plan count
    // and strictly obeys `max_observed_cost_increase <= lambda_threshold + 1e-9`.
    let mut prev_count = usize::MAX;
    for pt in &topo_100.anorexic_reduction_curve {
        assert!(
            pt.reduced_plan_count <= prev_count,
            "anorexic plan count must not increase with larger lambda: {:?}",
            topo_100.anorexic_reduction_curve
        );
        assert!(
            pt.max_observed_cost_increase <= pt.lambda_threshold + 1e-9,
            "observed cost increase {:.4} exceeded threshold {:.4}",
            pt.max_observed_cost_increase,
            pt.lambda_threshold
        );
        prev_count = pt.reduced_plan_count;
    }

    let (_, red_20) = reduce_plan_diagram_at_threshold(&topo_100, 0.20);
    assert!(red_20.reduced_plan_count <= topo_100.distinct_plans);

    let svg = render_plan_diagram_svg(&topo_100, None);
    assert!(svg.starts_with("<svg ") && svg.ends_with("</svg>"));
    assert!(svg.contains("Direction-Flip Boundary Cells"));
}

#[test]
fn cypher_plan_n_oracle_regret_verifies_equivalence_and_measures_utilization() {
    let mut store = GraphStore::new();
    let _ = store.create_property_index(&Label::new("Person"), "score");
    let _ = store.create_property_index(&Label::new("Message"), "length");

    let mut persons = Vec::with_capacity(80);
    for i in 0..80i64 {
        let p = store.create_node("Person");
        let _ = store.set_node_property("default", p, "id", i);
        let _ = store.set_node_property("default", p, "score", i * 10);
        persons.push(p);
    }
    for (idx, &src) in persons.iter().enumerate() {
        let fanout = if idx < 5 { 30 } else { 2 };
        for k in 1..=fanout {
            let dst = persons[(idx + k * 3) % persons.len()];
            if src != dst {
                let _ = store.create_edge(src, dst, "KNOWS");
            }
        }
    }
    for m_idx in 0..240i64 {
        let m = store.create_node("Message");
        let _ = store.set_node_property("default", m, "id", m_idx);
        let _ = store.set_node_property("default", m, "length", (m_idx % 80) * 5);
        let creator = persons[(m_idx as usize * 5) % persons.len()];
        let _ = store.create_edge(m, creator, "HAS_CREATOR");
    }

    let p_cuts = [10, 80, 300, 750];
    let m_cuts = [10, 60, 180, 390];
    let mut grid = Vec::new();
    for &mc in &m_cuts {
        let mut row = Vec::new();
        for &pc in &p_cuts {
            row.push(format!(
                "MATCH (p:Person)-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m:Message) \
                 WHERE p.score <= {pc} AND m.length <= {mc} \
                 RETURN p.id, m.id"
            ));
        }
        grid.push(row);
    }

    let report = evaluate_oracle_regret_grid(&store, &grid).expect("oracle evaluation");
    assert_eq!(report.total_cells, 16);
    assert!(
        report.max_forceable_plans_seen >= 3,
        "IC-2 3-variable MATCH must expose >= 3 forceable plans via CYPHER plan=1..K"
    );
    for cell in &report.cells {
        assert!(cell.work_regret_ratio >= 1.0 - 1e-9);
        assert!((1..=cell.forceable_plans).contains(&cell.oracle_best_plan));
    }
    // Multiple distinct candidate plans should be oracle-optimal across opposite corners of the grid!
    assert!(
        report.candidate_utilization.len() >= 2,
        "expected >= 2 distinct candidate plans to win across opposite selectivity corners, got {:?}",
        report.candidate_utilization
    );

    let diag = generate_plan_diagram(&PlanDiagramConfig {
        grid_size: 16,
        ..PlanDiagramConfig::default()
    })
    .expect("16x16 diagram");
    let svg = render_plan_diagram_svg(&diag, Some(&report));
    assert!(svg.contains("Oracle Regret (CYPHER plan=1.."));
}

#[test]
fn dominated_prefix_pruning_preserves_99_pct_oracle_quality_with_fewer_evaluations() {
    let (pg, wc, catalog, index) =
        build_template_fixture(DiagramTemplate::LdbcBi6Complex).expect("6-node 7-edge BI fixture");

    let mut total_unpruned_prefixes = 0usize;
    let mut total_pruned_prefixes = 0usize;
    let mut total_pruned_count = 0usize;
    let mut quality_ratios = Vec::new();

    for p_sel in [0.001, 0.01, 0.05, 0.20, 0.80] {
        for hub_d in [0.002, 0.02, 0.08, 0.20, 0.30] {
            let mut var_sel = HashMap::new();
            var_sel.insert("p".to_string(), p_sel);
            var_sel.insert("m".to_string(), 0.05);
            var_sel.insert("t".to_string(), 0.12);
            let cell = ParametricCellContext {
                var_selectivity: var_sel,
                hub_density: hub_d,
                hub_degree_multiplier: 40.0,
                direction_asymmetry: 1.0 + hub_d * 10.0,
                regime: CostModelRegime::HistogramAndTopology,
            };

            let (u_plans, u_stats) = enumerate_multi_order_candidates(
                &pg,
                wc.as_ref(),
                &catalog,
                &index,
                &cell,
                64,
                false,
            );
            let (p_plans, p_stats) = enumerate_multi_order_candidates(
                &pg,
                wc.as_ref(),
                &catalog,
                &index,
                &cell,
                64,
                true,
            );

            total_unpruned_prefixes += u_stats.prefixes_considered;
            total_pruned_prefixes += p_stats.prefixes_considered;
            total_pruned_count += p_stats.prefixes_pruned;

            let best_unpruned = u_plans[0].1;
            let best_pruned = p_plans[0].1;
            let quality = best_unpruned / best_pruned.max(1e-9);
            quality_ratios.push(quality);
        }
    }

    let min_quality = quality_ratios
        .iter()
        .copied()
        .fold(f64::INFINITY, f64::min);
    assert!(
        min_quality >= 0.99,
        "dominated-prefix pruning must preserve >= 99% of unpruned optimal plan quality, got {min_quality:.4}"
    );
    assert!(
        total_pruned_count > 0 && total_pruned_prefixes < total_unpruned_prefixes,
        "expected Bellman dominated-prefix pruning to cut prefix evaluations on 6-node/7-edge pattern (unpruned={total_unpruned_prefixes}, pruned={total_pruned_prefixes}, discarded={total_pruned_count})"
    );

    // Also verify `plan_enumerator::enumerate_plans_pruned` entry point directly.
    let (ep_plans, ep_stats) =
        enumerate_plans_pruned(&pg, wc.as_ref(), &catalog, &index, &EnumerationConfig::default());
    assert!(!ep_plans.is_empty());
    assert!(ep_stats.prefixes_pruned > 0);
}

#[tokio::test]
async fn http_planner_diagram_endpoint_serves_json_and_svg() {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let router = HttpServer::new(store, 0).router();

    // JSON request
    let req_json = Request::builder()
        .method("POST")
        .uri("/api/planner/diagram")
        .header("content-type", "application/json")
        .body(Body::from(
            json!({
                "mode": "selectivity_by_topology",
                "template": "ldbc_ic2_chain",
                "grid_size": 16,
                "format": "json"
            })
            .to_string(),
        ))
        .expect("request");
    let resp_json = router.clone().oneshot(req_json).await.expect("oneshot");
    assert_eq!(resp_json.status(), StatusCode::OK);
    let body_bytes = resp_json.into_body().collect().await.expect("collect").to_bytes();
    let parsed: Value = serde_json::from_slice(&body_bytes).expect("json");
    assert_eq!(parsed["grid_size"], json!(16));
    assert!(parsed["distinct_plans"].as_u64().unwrap_or(0) >= 2);

    // SVG request
    let req_svg = Request::builder()
        .method("POST")
        .uri("/api/planner/diagram")
        .header("content-type", "application/json")
        .body(Body::from(
            json!({
                "grid_size": 12,
                "format": "svg"
            })
            .to_string(),
        ))
        .expect("svg request");
    let resp_svg = router.oneshot(req_svg).await.expect("oneshot svg");
    assert_eq!(resp_svg.status(), StatusCode::OK);
    let ct = resp_svg
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(ct.starts_with("image/svg+xml"), "unexpected content-type: {ct}");
    let svg_bytes = resp_svg.into_body().collect().await.expect("collect").to_bytes();
    let svg_str = String::from_utf8_lossy(&svg_bytes);
    assert!(svg_str.starts_with("<svg ") && svg_str.ends_with("</svg>"));
}

async fn post_diagram(router: axum::Router, body: Value) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri("/api/planner/diagram")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("request");
    let resp = router.oneshot(req).await.expect("oneshot");
    let status = resp.status();
    let bytes = resp.into_body().collect().await.expect("collect").to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

/// One read-only request must not buy unbounded CPU or memory: every size field
/// is refused past its cap, and the cap is the one `openapi.yaml` states.
#[tokio::test]
async fn http_planner_diagram_refuses_sizes_past_its_caps() {
    let router = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0).router();
    for (body, field) in [
        (json!({"grid_size": 1}), "grid_size"),
        (json!({"grid_size": 101}), "grid_size"),
        (json!({"grid_size": 2, "max_candidates": 0}), "max_candidates"),
        (json!({"grid_size": 2, "max_candidates": 65}), "max_candidates"),
        // Overflowed `max_candidates * 14` before the cap.
        (json!({"grid_size": 2, "max_candidates": u64::MAX}), "max_candidates"),
        (json!({"grid_size": 2, "min_selectivity": -1.0}), "min_selectivity"),
        (json!({"grid_size": 2, "max_hub_density": 1.5}), "max_hub_density"),
    ] {
        let (status, reply) = post_diagram(router.clone(), body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        let msg = reply["error"].as_str().unwrap_or_default();
        assert!(msg.contains(field), "{body}: {msg}");
    }
    // `2.0` is an integer to JSON Schema, so the documented type covers it.
    for (body, want) in [
        (json!({"grid_size": 2, "max_candidates": 64}), StatusCode::OK),
        (json!({"grid_size": 2.0, "max_candidates": 64.0}), StatusCode::OK),
        (json!({"grid_size": 2.5}), StatusCode::BAD_REQUEST),
        (json!({"grid_size": -2}), StatusCode::BAD_REQUEST),
    ] {
        let (status, _) = post_diagram(router.clone(), body.clone()).await;
        assert_eq!(status, want, "{body}");
    }

    let spec = include_str!("../openapi/openapi.yaml");
    let route = spec.split("  /api/planner/diagram:").nth(1).expect("route in spec");
    let route = route.split("\n  /api/").next().expect("route body");
    for (cap, max) in [("grid_size", 100), ("max_candidates", 64)] {
        let field = route.split(&format!("{cap}:\n")).nth(1).expect("field in spec");
        assert!(field.lines().take(4).any(|l| l.trim() == format!("maximum: {max}")), "{cap} maximum");
    }
}

/// The sweep is CPU work: on a one-thread runtime another task must still run
/// while it is computed. Inline in the handler, it gets no turn at all.
#[tokio::test(flavor = "current_thread")]
async fn http_planner_diagram_does_not_hold_the_async_runtime() {
    let router = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0).router();
    let ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = ticks.clone();
    let ticker = tokio::spawn(async move {
        loop {
            seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    });
    let (status, _) = post_diagram(router, json!({"grid_size": 24})).await;
    let during = ticks.load(std::sync::atomic::Ordering::Relaxed);
    ticker.abort();
    assert_eq!(status, StatusCode::OK);
    assert!(during > 1, "the runtime was blocked for the whole sweep ({during} ticks)");
}

#[test]
fn a_sweep_past_its_deadline_stops_with_an_error() {
    use samyama::query::executor::plan_stability::generate_plan_diagram_until;
    let cfg = PlanDiagramConfig { grid_size: 100, ..Default::default() };
    let err = generate_plan_diagram_until(&cfg, Some(std::time::Instant::now()))
        .expect_err("a deadline already past");
    assert!(err.contains("grid_size"), "names what to reduce: {err}");
}

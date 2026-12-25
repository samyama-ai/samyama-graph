//! Offline benchmark & SVG/JSON artifact generator for `VIS-06` topology-axis
//! plan-stability diagrams, `CYPHER plan=N` oracle plan-regret, and Bellman
//! dominated-prefix pruning (`#2584`).

use std::collections::HashMap;

use samyama::graph::{GraphStore, Label};
use samyama::query::executor::plan_stability::{
    build_template_fixture, enumerate_multi_order_candidates, evaluate_oracle_regret_grid,
    generate_plan_diagram, render_plan_diagram_svg, CostModelRegime, DiagramTemplate, GridMode,
    ParametricCellContext, PlanDiagramConfig,
};

fn build_live_ic2_graph() -> GraphStore {
    let mut store = GraphStore::new();
    let _ = store.create_property_index(&Label::new("Person"), "score");
    let _ = store.create_property_index(&Label::new("Message"), "length");

    let mut persons = Vec::with_capacity(120);
    for i in 0..120i64 {
        let p = store.create_node("Person");
        let _ = store.set_node_property("default", p, "id", i);
        let _ = store.set_node_property("default", p, "score", i * 10);
        persons.push(p);
    }
    // First 6 persons are high-degree hubs; remaining 114 have tail out-degree 2.
    for (idx, &src) in persons.iter().enumerate() {
        let fanout = if idx < 6 { 45 } else { 2 };
        for k in 1..=fanout {
            let dst = persons[(idx + k * 2) % persons.len()];
            if src != dst {
                let _ = store.create_edge(src, dst, "KNOWS");
            }
        }
    }
    for m_idx in 0..360i64 {
        let m = store.create_node("Message");
        let _ = store.set_node_property("default", m, "id", m_idx);
        let _ = store.set_node_property("default", m, "length", (m_idx % 100) * 5);
        let creator = persons[(m_idx as usize * 7) % persons.len()];
        let _ = store.create_edge(m, creator, "HAS_CREATOR");
    }
    store
}

fn main() {
    let flat_cfg = PlanDiagramConfig {
        mode: GridMode::Selectivity2d,
        regime: CostModelRegime::FlatConstants,
        template: DiagramTemplate::LdbcIc2Chain,
        grid_size: 32,
        ..PlanDiagramConfig::default()
    };
    let flat_diag = generate_plan_diagram(&flat_cfg).expect("flat diagram");

    let topo_cfg = PlanDiagramConfig {
        mode: GridMode::SelectivityByTopology,
        regime: CostModelRegime::HistogramAndTopology,
        template: DiagramTemplate::LdbcIc2Chain,
        grid_size: 32,
        ..PlanDiagramConfig::default()
    };
    let topo_diag = generate_plan_diagram(&topo_cfg).expect("topology diagram");

    let store = build_live_ic2_graph();
    let p_thresholds = [20, 100, 400, 1100];
    let m_thresholds = [15, 80, 220, 480];
    let mut query_grid = Vec::with_capacity(m_thresholds.len());
    for &mt in &m_thresholds {
        let mut row = Vec::with_capacity(p_thresholds.len());
        for &pt in &p_thresholds {
            row.push(format!(
                "MATCH (p:Person)-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m:Message) \
                 WHERE p.score <= {pt} AND m.length <= {mt} \
                 RETURN p.id, m.id"
            ));
        }
        query_grid.push(row);
    }
    let oracle = evaluate_oracle_regret_grid(&store, &query_grid).expect("oracle regret");
    let svg = render_plan_diagram_svg(&topo_diag, Some(&oracle));

    // Pruning ablation on 6-node / 7-edge LdbcBi6Complex
    let (pg, wc, cat, idx) =
        build_template_fixture(DiagramTemplate::LdbcBi6Complex).expect("bi6 fixture");
    let mut var_sel = HashMap::new();
    var_sel.insert("p".to_string(), 0.02);
    var_sel.insert("m".to_string(), 0.10);
    var_sel.insert("t".to_string(), 0.15);
    let cell = ParametricCellContext {
        var_selectivity: var_sel,
        hub_density: 0.08,
        hub_degree_multiplier: 40.0,
        direction_asymmetry: 3.0,
        regime: CostModelRegime::HistogramAndTopology,
    };
    let (unpruned, u_stats) =
        enumerate_multi_order_candidates(&pg, wc.as_ref(), &cat, &idx, &cell, 64, false);
    let (pruned, p_stats) =
        enumerate_multi_order_candidates(&pg, wc.as_ref(), &cat, &idx, &cell, 64, true);

    println!(
        "FlatConstants 32x32: distinct_plans={} entropy={:.3} bits",
        flat_diag.distinct_plans, flat_diag.shannon_entropy_bits
    );
    println!(
        "HistogramAndTopology 32x32: distinct_plans={} entropy={:.3} bits flip_boundaries={}",
        topo_diag.distinct_plans,
        topo_diag.shannon_entropy_bits,
        topo_diag.direction_flip_boundaries.len()
    );
    println!(
        "Oracle Regret (4x4 live CYPHER plan=1..{}): agreement={:.1}% mean_regret={:.3}x active_slots={:.1}%",
        oracle.max_forceable_plans_seen,
        oracle.oracle_optimal_agreement_rate * 100.0,
        oracle.mean_work_regret,
        oracle.active_candidate_slot_fraction * 100.0
    );
    println!(
        "BI-6 Dominated-Prefix Pruning: prefixes {} -> {} (pruned {}), best_cost {:.2} vs {:.2}, svg_bytes={}",
        u_stats.prefixes_considered,
        p_stats.prefixes_considered,
        p_stats.prefixes_pruned,
        unpruned[0].1,
        pruned[0].1,
        svg.len()
    );
}

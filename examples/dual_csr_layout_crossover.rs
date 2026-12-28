//! Reproducible MVCC ID-only late-materialization & 4-layout Dual-CSR crossover
//! benchmark (`PERF-09` / `PERF-10`, `#2590`).
//!
//! Default scale (`200_000` edges) finishes in `<2s` for `scripts/verify-sweep.sh`;
//! pass `--edges 20000000` (or `SAMYAMA_CROSSOVER_EDGES=20000000`) on High-RAM VMs.

use samyama::graph::dual_csr::run_four_layout_crossover_benchmark;
use samyama::graph::{EdgeType, GraphStore, IsolationLevel, Label, PropertyValue};
use samyama::query::executor::mvcc_pipeline::{
    execute_eager_mvcc_baseline, execute_id_late_pipeline, MvccPipelineStage,
};

fn parse_edges_arg() -> usize {
    let args: Vec<String> = std::env::args().collect();
    if let Some(pos) = args.iter().position(|a| a == "--edges") {
        if let Some(v) = args.get(pos + 1).and_then(|s| s.replace('_', "").parse().ok()) {
            return v;
        }
    }
    std::env::var("SAMYAMA_CROSSOVER_EDGES")
        .ok()
        .and_then(|s| s.replace('_', "").parse().ok())
        .unwrap_or(200_000)
}

fn run_mvcc_pipeline_ablation() {
    let mut store = GraphStore::new();
    let mut persons = Vec::with_capacity(150);
    for i in 0..150i64 {
        let p = store.create_node("Person");
        let _ = store.set_node_property("default", p, "id", i);
        let _ = store.set_node_property("default", p, "tier", i % 10);
        // 10 realistic wide payload attributes (bio, location, browser, ip, email, ...)
        for col in 0..10 {
            let _ = store.set_node_property(
                "default",
                p,
                format!("attr_{col}"),
                format!("person_{i}_col_{col}_payload"),
            );
        }
        persons.push(p);
    }
    for (idx, &u) in persons.iter().enumerate() {
        for k in 1..=8 {
            let v = persons[(idx + k * 3) % persons.len()];
            if u != v {
                let _ = store.create_edge(u, v, "KNOWS");
            }
        }
    }

    // Pin snapshot before 4 waves of MVCC updates across attributes
    let snap_pin = store.pin_snapshot_epoch();
    let pinned_version = snap_pin.version();

    for wave in 1..=4i64 {
        let tx = store.begin_transaction(IsolationLevel::SnapshotIsolation);
        for (idx, &p) in persons.iter().enumerate() {
            let _ = store.txn_set_node_property(
                tx,
                p,
                format!("attr_{}", idx % 6),
                PropertyValue::String(format!("mutated_wave_{wave}_{idx}")),
            );
        }
        let _ = store.commit_transaction(tx);
    }

    let stages = vec![
        MvccPipelineStage::ScanLabel {
            label: Label::new("Person"),
        },
        MvccPipelineStage::ExpandIds {
            from_col: 0,
            edge_type: Some(EdgeType::new("KNOWS")),
            reverse: false,
            target_label: Some(Label::new("Person")),
        },
        MvccPipelineStage::ExpandIds {
            from_col: 1,
            edge_type: Some(EdgeType::new("KNOWS")),
            reverse: false,
            target_label: Some(Label::new("Person")),
        },
        MvccPipelineStage::FilterLateNodePropertyEq {
            node_col: 2,
            key: "tier".to_string(),
            expected: PropertyValue::Integer(0),
        },
        MvccPipelineStage::Limit { max_rows: 20 },
    ];
    let projections = vec![(0, "id".to_string()), (2, "attr_0".to_string())];

    let (late_rows, late_m) =
        execute_id_late_pipeline(&store, &stages, &projections, Some(pinned_version));
    let (eager_rows, eager_m) =
        execute_eager_mvcc_baseline(&store, &stages, &projections, Some(pinned_version));
    assert_eq!(late_rows, eager_rows);
    drop(snap_pin);

    let reduction = (eager_m.total_property_and_mvcc_reads() as f64)
        / (late_m.total_property_and_mvcc_reads().max(1) as f64);
    println!(
        "MVCC 2-Hop Selective Read (snap v{}): eager_reads={} (full_nodes={}) -> late_id_reads={} (full_nodes={}) => {:.2}x reduction",
        pinned_version,
        eager_m.total_property_and_mvcc_reads(),
        eager_m.full_node_materializations,
        late_m.total_property_and_mvcc_reads(),
        late_m.full_node_materializations,
        reduction
    );
}

fn main() {
    run_mvcc_pipeline_ablation();

    let num_edges = parse_edges_arg();
    let num_nodes = (num_edges / 10).max(1_000);
    let report = run_four_layout_crossover_benchmark(num_nodes, num_edges, 8_000);
    println!(
        "\nFour-Layout Crossover (V={}, E={}, checksum={}):",
        report.num_nodes, report.num_edges, report.checksum
    );
    for row in &report.rows {
        println!(
            "  {:?}: {:.2} B/edge | CL/1k={} | 2hop={:.2} Mops/s | WCOJ={:.2} Mops/s | RW(100:0={:.0}, 95:5={:.0}, 80:20={:.0}, 50:50={:.0})",
            row.layout,
            row.bytes_per_edge,
            row.cache_lines_per_1k_expands,
            row.two_hop_expand_mops,
            row.wcoj_triangle_mops,
            row.rw_100_0_ops_sec,
            row.rw_95_5_ops_sec,
            row.rw_80_20_ops_sec,
            row.rw_50_50_ops_sec,
        );
    }
}

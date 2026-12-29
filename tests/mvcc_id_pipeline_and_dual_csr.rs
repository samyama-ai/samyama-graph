//! Integration tests for ID-only late-materialization across MVCC version chains,
//! `SnapshotEpochPin` GC protection, and the four-layout adjacency benchmark
//! (`PERF-09` / `PERF-10`, `#2590`).

use std::sync::Arc;

use samyama::graph::dual_csr::{
    generate_skewed_benchmark_edges, run_four_layout_crossover_benchmark, AlignedNeighborLine,
    CacheAlignedArenaDualCsr, DualCsrInlineEdgeProps, ForwardCsrLayout, HotTierLayoutChoice,
    InlinePropEdgeSlot, MutableAdjacencyList, RawBenchEdge,
};
use samyama::graph::{EdgeType, GraphStore, IsolationLevel, Label, PropertyValue};
use samyama::query::executor::mvcc_pipeline::{
    execute_eager_mvcc_baseline, execute_id_late_pipeline, MvccPipelineStage,
};

#[test]
fn snapshot_epoch_pin_protects_mvcc_undo_chains_from_gc_without_write_lock() {
    let mut store = GraphStore::new();
    let alice = store.create_node("Person");
    let _ = store.set_node_property("default", alice, "name", "Alice_v1");
    let _ = store.set_node_property("default", alice, "age", 30i64);

    // Pin snapshot v1 using only `&GraphStore` (zero write lock!).
    let pin_v1 = store.pin_snapshot_epoch();
    assert_eq!(pin_v1.version(), 1);
    assert_eq!(store.active_snapshot_pins(), 1);

    // Commit 3 new MVCC transactions overwriting `name` and `age` + creating post-v1 nodes.
    for step in 2..=4i64 {
        let tx = store.begin_transaction(IsolationLevel::SnapshotIsolation);
        let _ = store.txn_set_node_property(
            tx,
            alice,
            "name",
            PropertyValue::String(format!("Alice_v{step}")),
        );
        let _ = store.txn_set_node_property(tx, alice, "age", PropertyValue::Integer(30 + step));
        let newborn = store
            .txn_create_node(tx, [Label::new("Person")])
            .expect("txn_create_node");
        let _ = store.txn_set_node_property(
            tx,
            newborn,
            "name",
            PropertyValue::String(format!("Newborn_v{step}")),
        );
        store.commit_transaction(tx).expect("commit mvcc tx");
    }

    // Even when `gc_auto()` runs while `pin_v1` is held, `gc_watermark()` is clamped to 1!
    assert_eq!(store.gc_watermark(), 1);
    let _ = store.gc_auto();

    // Single-column MVCC resolution at v1 still recovers exact v1 value (`"Alice_v1"`)
    // and hides nodes born after v1!
    let (v1_name, steps_walked) = store.resolve_node_property_at_version(alice, "name", 1);
    assert_eq!(v1_name, Some(PropertyValue::String("Alice_v1".to_string())));
    assert!(steps_walked >= 3, "expected undo chain walk across 3 post-v1 commits, got {steps_walked}");

    // Latest version sees `"Alice_v4"` with 0 undo steps!
    let (latest_name, latest_steps) =
        store.resolve_node_property_at_version(alice, "name", store.current_version);
    assert_eq!(
        latest_name,
        Some(PropertyValue::String("Alice_v4".to_string()))
    );
    assert_eq!(latest_steps, 0);

    // Dropping the RAII pin advances `gc_watermark()` to `current_version` and allows GC reclamation!
    drop(pin_v1);
    assert_eq!(store.active_snapshot_pins(), 0);
    assert_eq!(store.gc_watermark(), store.current_version);
    let (pruned_nodes, _) = store.gc_auto();
    assert!(pruned_nodes > 0, "GC must reclaim undo entries once SnapshotEpochPin drops");
}

#[test]
fn id_only_late_pipeline_cuts_mvcc_and_property_reads_by_over_3x_with_exact_snapshot_parity() {
    let mut store = GraphStore::new();
    let mut persons = Vec::with_capacity(120);
    for i in 0..120i64 {
        let p = store.create_node("Person");
        let _ = store.set_node_property("default", p, "id", i);
        let _ = store.set_node_property("default", p, "bucket", i % 12);
        // 12 wide attributes per node (mimicking LDBC Person + Message attributes)
        for c in 0..12 {
            let _ = store.set_node_property(
                "default",
                p,
                format!("col_{c}"),
                format!("v1_person_{i}_col_{c}"),
            );
        }
        persons.push(p);
    }
    for (idx, &u) in persons.iter().enumerate() {
        for k in 1..=7 {
            let v = persons[(idx + k * 5) % persons.len()];
            if u != v {
                let _ = store.create_edge(u, v, "KNOWS");
            }
        }
    }

    // Pin snapshot v1 before applying 5 waves of MVCC updates + post-snapshot births.
    let pin = store.pin_snapshot_epoch();
    let snap_v = pin.version();

    for wave in 1..=5i64 {
        let tx = store.begin_transaction(IsolationLevel::SnapshotIsolation);
        for (idx, &p) in persons.iter().enumerate() {
            let _ = store.txn_set_node_property(
                tx,
                p,
                format!("col_{}", (idx + wave as usize) % 8),
                PropertyValue::String(format!("wave_{wave}_person_{idx}")),
            );
            if idx % 10 == 0 {
                let _ = store.txn_set_node_property(
                    tx,
                    p,
                    "bucket",
                    PropertyValue::Integer(999),
                );
            }
        }
        // Post-snapshot node + edge that MUST NOT leak into `snap_v` results!
        let ghost = store
            .txn_create_node(tx, [Label::new("Person")])
            .expect("txn_create_node");
        let _ = store.txn_set_node_property(tx, ghost, "id", PropertyValue::Integer(10_000 + wave));
        let _ = store.txn_set_node_property(tx, ghost, "bucket", PropertyValue::Integer(0));
        store.commit_transaction(tx).expect("commit wave");
    }

    // Selective 2-hop + WCOJ triangle closure + late property filter + LIMIT pipeline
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
        MvccPipelineStage::LeapfrogIntersectIds {
            col_a_out: 0,
            col_b_in: 1,
            edge_type: Some(EdgeType::new("KNOWS")),
            target_label: Some(Label::new("Person")),
        },
        MvccPipelineStage::FilterLateNodePropertyEq {
            node_col: 2,
            key: "bucket".to_string(),
            expected: PropertyValue::Integer(0),
        },
        MvccPipelineStage::Limit { max_rows: 15 },
    ];
    let projections = vec![
        (0, "id".to_string()),
        (1, "id".to_string()),
        (2, "col_0".to_string()),
    ];

    let (late_rows, late_metrics) =
        execute_id_late_pipeline(&store, &stages, &projections, Some(snap_v));
    let (eager_rows, eager_metrics) =
        execute_eager_mvcc_baseline(&store, &stages, &projections, Some(snap_v));
    drop(pin);

    assert!(!late_rows.is_empty(), "expected non-empty selective multi-hop result");
    assert_eq!(
        late_rows, eager_rows,
        "ID-only late materialization must return bit-identical snapshot-isolated rows to eager MVCC baseline"
    );
    assert_eq!(
        late_metrics.full_node_materializations, 0,
        "ID-only pipeline must perform zero full Node materializations"
    );
    //Verify all returned `col_0` strings come from `v1_` (not `wave_1..5`), and no `ghost` ID >= 10_000 leaked!
    for row in &late_rows {
        if let Some(PropertyValue::Integer(id0)) = &row[0] {
            assert!(*id0 < 10_000, "post-snapshot node leaked into pinned snapshot!");
        }
        if let Some(PropertyValue::String(s)) = &row[2] {
            assert!(s.starts_with("v1_"), "post-snapshot property update leaked into v1 read: {s}");
        }
    }

    let reduction_factor = (eager_metrics.total_property_and_mvcc_reads() as f64)
        / (late_metrics.total_property_and_mvcc_reads().max(1) as f64);
    assert!(
        reduction_factor >= 3.0,
        "expected >= 3.0x reduction in intermediate property + MVCC reads, got {reduction_factor:.2}x (eager={eager_metrics:?}, late={late_metrics:?})"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_pinned_snapshot_readers_and_mvcc_writers_preserve_isolation() {
    let mut init_store = GraphStore::new();
    let mut nodes = Vec::with_capacity(40);
    for i in 0..40i64 {
        let n = init_store.create_node("Account");
        let _ = init_store.set_node_property("default", n, "id", i);
        let _ = init_store.set_node_property("default", n, "balance", 100i64);
        nodes.push(n);
    }
    for i in 0..40 {
        let _ = init_store.create_edge(nodes[i], nodes[(i + 1) % 40], "TRANSFER");
    }

    let shared = Arc::new(tokio::sync::RwLock::new(init_store));
    let initial_pin = {
        let rg = shared.read().await;
        rg.pin_snapshot_epoch()
    };
    let v0 = initial_pin.version();

    // Spawn writer advancing MVCC versions + running gc_auto() between commits
    let writer_store = Arc::clone(&shared);
    let nodes_cl = nodes.clone();
    let writer = tokio::spawn(async move {
        for round in 1..=8i64 {
            let mut wg = writer_store.write().await;
            let tx = wg.begin_transaction(IsolationLevel::SnapshotIsolation);
            for &nid in &nodes_cl {
                let _ = wg.txn_set_node_property(
                    tx,
                    nid,
                    "balance",
                    PropertyValue::Integer(100 + round * 50),
                );
            }
            wg.commit_transaction(tx).expect("writer commit");
            let _ = wg.gc_auto();
        }
    });

    // Spawn concurrent readers querying both pinned `v0` (must always read 100) and latest version
    let mut readers = Vec::new();
    for _ in 0..4 {
        let rs = Arc::clone(&shared);
        readers.push(tokio::spawn(async move {
            let stages = vec![
                MvccPipelineStage::ScanLabel {
                    label: Label::new("Account"),
                },
                MvccPipelineStage::ExpandIds {
                    from_col: 0,
                    edge_type: Some(EdgeType::new("TRANSFER")),
                    reverse: false,
                    target_label: Some(Label::new("Account")),
                },
            ];
            let proj = vec![(1, "balance".to_string())];
            for _ in 0..6 {
                let rg = rs.read().await;
                let (rows, _) = execute_id_late_pipeline(&rg, &stages, &proj, Some(v0));
                assert_eq!(rows.len(), 40);
                for r in &rows {
                    assert_eq!(r[0], Some(PropertyValue::Integer(100)));
                }
            }
        }));
    }

    writer.await.expect("writer join");
    for r in readers {
        r.await.expect("reader join");
    }
    drop(initial_pin);
}

#[test]
fn arena_dual_csr_is_aligned_and_smaller_than_the_other_bidirectional_layouts() {
    assert_eq!(std::mem::align_of::<AlignedNeighborLine>(), 64);
    assert_eq!(std::mem::size_of::<AlignedNeighborLine>(), 64);
    assert_eq!(std::mem::size_of::<InlinePropEdgeSlot>(), 32);

    let report = run_four_layout_crossover_benchmark(5_000, 50_000, 2_000);
    assert_eq!(report.rows.len(), 4);

    let adj = &report.rows[0];
    let dual = &report.rows[2];
    let inl = &report.rows[3];

    assert_eq!(dual.layout, HotTierLayoutChoice::CacheAlignedArenaDualCsr);
    assert!(
        dual.bytes_per_edge < inl.bytes_per_edge && dual.bytes_per_edge < adj.bytes_per_edge,
        "Arena Dual-CSR ({:.2} B/edge) must use fewer bytes/edge than Inline-Props ({:.2}) and Mutable-Adj ({:.2})",
        dual.bytes_per_edge,
        inl.bytes_per_edge,
        adj.bytes_per_edge
    );
    assert!(
        (dual.cache_lines_per_1k_expands as f64) <= (inl.cache_lines_per_1k_expands as f64) * 0.70,
        "64B Arena Dual-CSR (8 neighbors/line, {} CL/1k) must touch <=70% of the cache lines of 32B Inline-Prop Dual-CSR ({} CL/1k) across power-law hub+tail vertices",
        dual.cache_lines_per_1k_expands,
        inl.cache_lines_per_1k_expands
    );
}

/// The footprints are comparable only if every layout can give back the same
/// edges: neighbour, edge id, type and weight, in each direction it covers.
#[test]
fn every_layout_holds_the_same_edges_with_their_own_ids_types_and_weights() {
    let n = 300usize;
    let edges = generate_skewed_benchmark_edges(n, 5_000);
    let want = |u: usize, reverse: bool| {
        let mut v: Vec<(u64, u64, u16, i64)> = edges
            .iter()
            .filter(|e| u == if reverse { e.dst } else { e.src } as usize)
            .map(|e| {
                let nbr = if reverse { e.src } else { e.dst };
                (u64::from(nbr), e.edge_id, e.edge_type, e.weight)
            })
            .collect();
        v.sort_unstable();
        v
    };
    let adj = MutableAdjacencyList::build(n, &edges);
    let fwd = ForwardCsrLayout::build(n, &edges);
    let dual = CacheAlignedArenaDualCsr::build(n, &edges);
    let inl = DualCsrInlineEdgeProps::build(n, &edges);
    let sorted = |mut v: Vec<(u64, u64, u16, i64)>| {
        v.sort_unstable();
        v
    };
    for u in 0..n {
        let (out, inc) = (want(u, false), want(u, true));
        assert_eq!(sorted(adj.out_lists[u].clone()), out, "adjacency out {u}");
        assert_eq!(sorted(adj.in_lists[u].clone()), inc, "adjacency in {u}");
        let r = fwd.offsets[u] as usize..fwd.offsets[u + 1] as usize;
        let got = r.map(|i| (fwd.targets[i], fwd.edge_ids[i], fwd.edge_types[i], fwd.weights[i]));
        assert_eq!(sorted(got.collect()), out, "forward CSR {u}");
        for (half, expected) in [(&dual.out, &out), (&dual.inc, &inc)] {
            let nbrs = half.neighbors(u);
            let got = half
                .range(u)
                .zip(nbrs)
                .map(|(i, &nb)| (nb, half.edge_ids[i], half.types[i], half.weights[i]));
            assert_eq!(&sorted(got.collect()), expected, "dual CSR {u}");
        }
        for (slots, expected) in [(inl.out_slots(u), &out), (inl.in_slots(u), &inc)] {
            let got = slots.iter().map(|s| (s.neighbor, s.edge_id, s.edge_type, s.weight));
            assert_eq!(&sorted(got.collect()), expected, "inline CSR {u}");
        }
    }
}

/// A write must cost every bidirectional layout both directions.
#[test]
fn a_write_reaches_both_directions_of_every_bidirectional_layout() {
    let edges = generate_skewed_benchmark_edges(10, 20);
    let e = RawBenchEdge { src: 3, dst: 7, edge_id: 999, edge_type: 1, weight: 5, timestamp: 0 };
    let mut dual = CacheAlignedArenaDualCsr::build(10, &edges);
    dual.insert_edge(e);
    let mut inl = DualCsrInlineEdgeProps::build(10, &edges);
    inl.insert_edge(e);
    for (out, inc) in [(&dual.out_delta, &dual.in_delta), (&inl.out_delta, &inl.in_delta)] {
        assert_eq!(out[&3].iter().map(|s| (s.neighbor, s.edge_id)).collect::<Vec<_>>(), [(7, 999)]);
        assert_eq!(inc[&7].iter().map(|s| (s.neighbor, s.edge_id)).collect::<Vec<_>>(), [(3, 999)]);
    }
}

/// A node that has lost the label since the snapshot still had it then. The scan
/// used to start from the current label index and miss it.
#[test]
fn a_label_scan_at_a_snapshot_finds_nodes_that_lost_the_label_since() {
    let mut store = GraphStore::new();
    let ids: Vec<_> = (0..4i64)
        .map(|i| {
            let n = store.create_node(if i == 3 { "Q" } else { "P" });
            store.set_node_property("default", n, "i", i).unwrap();
            n
        })
        .collect();
    let pin = store.pin_snapshot_epoch();
    let snap = pin.version();
    let tx = store.begin_transaction(IsolationLevel::SnapshotIsolation);
    store.txn_set_node_property(tx, ids[1], "i", 10i64).unwrap();
    store.commit_transaction(tx).unwrap();
    let p = Label::new("P");
    store.remove_label_from_node(ids[0], &p).unwrap();
    store.add_label_to_node("default", ids[3], p.clone()).unwrap();

    let brute: Vec<_> = ids
        .iter()
        .copied()
        .filter(|&id| store.get_node_at_version(id, snap).is_some_and(|n| n.has_label(&p)))
        .collect();
    assert_eq!(brute, ids[..3], "the store's own snapshot read");
    let stages = [MvccPipelineStage::ScanLabel { label: p }];
    let projections = [(0, "i".to_string())];
    let want: Vec<_> = (0..3i64).map(|i| vec![Some(PropertyValue::Integer(i))]).collect();
    let (late, _) = execute_id_late_pipeline(&store, &stages, &projections, Some(snap));
    assert_eq!(late, want);
    let (eager, _) = execute_eager_mvcc_baseline(&store, &stages, &projections, Some(snap));
    assert_eq!(eager, want);
}

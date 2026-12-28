//! Criterion micro-benchmarks for the label index's Roaring bitmaps (#2488).
//!
//! Measures each thing the index is asked: the per-edge membership probe the
//! expand makes, a full and a `LIMIT`ed ascending scan, the count, a
//! two-label intersection, and a single-bit label change. Two layouts per
//! size: a **band** (contiguous ids, what a bulk import produces, run-encoded
//! by `optimize_label_index`) and **scattered** (every third id). The heap
//! bytes of each layout are printed once, before the timings.
//!
//! ```bash
//! cargo bench --bench label_index_benchmark
//! ```

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};

use samyama::graph::{GraphStore, Label, NodeId};

/// `n` nodes: every node is `Band`; every third is also `Scattered`; every
/// fifth is also `Fifth`. Run-encoded afterwards, as a bulk load leaves it.
fn build(n: u64) -> GraphStore {
    let mut store = GraphStore::new();
    for i in 0..n {
        let mut labels = vec![Label::new("Band")];
        if i % 3 == 0 {
            labels.push(Label::new("Scattered"));
        }
        if i % 5 == 0 {
            labels.push(Label::new("Fifth"));
        }
        store.create_node_with_labels(labels);
    }
    store.optimize_label_index();
    store
}

fn bench_label_index(c: &mut Criterion) {
    let sizes = [100_000u64, 1_000_000];
    let stores: Vec<(u64, GraphStore)> = sizes.iter().map(|&n| (n, build(n))).collect();

    for (n, store) in &stores {
        let r = store.memory_report();
        println!(
            "label index heap, {n} nodes (Band + Scattered + Fifth): {} bytes",
            r.label_index
        );
    }

    let mut group = c.benchmark_group("label_index/contains");
    for (n, store) in &stores {
        // Ids in a fixed pseudo-random order, so the probe is not a stream.
        let probes: Vec<NodeId> = (0..4096u64)
            .map(|i| NodeId::new(i.wrapping_mul(2_654_435_761) % n))
            .collect();
        group.throughput(Throughput::Elements(probes.len() as u64));
        for label in ["Band", "Scattered"] {
            let set = store.nodes_with_label(&Label::new(label)).expect("label");
            group.bench_with_input(BenchmarkId::new(label, n), &probes, |b, probes| {
                b.iter(|| probes.iter().filter(|id| set.contains(id)).count())
            });
        }
    }
    group.finish();

    let mut group = c.benchmark_group("label_index/scan");
    for (n, store) in &stores {
        for label in ["Band", "Scattered"] {
            let l = Label::new(label);
            group.bench_with_input(BenchmarkId::new(format!("{label}/all"), n), &l, |b, l| {
                b.iter(|| store.node_ids_by_label(black_box(l), None).len())
            });
            group.bench_with_input(
                BenchmarkId::new(format!("{label}/limit100"), n),
                &l,
                |b, l| b.iter(|| store.node_ids_by_label(black_box(l), Some(100)).len()),
            );
            group.bench_with_input(BenchmarkId::new(format!("{label}/count"), n), &l, |b, l| {
                b.iter(|| store.label_node_count(black_box(l)))
            });
        }
    }
    group.finish();

    let mut group = c.benchmark_group("label_index/intersection");
    let pair = [Label::new("Scattered"), Label::new("Fifth")];
    for (n, store) in &stores {
        group.bench_with_input(
            BenchmarkId::new("Scattered&Fifth/all", n),
            &pair,
            |b, pair| b.iter(|| store.node_ids_with_all_labels(black_box(pair), None).len()),
        );
        group.bench_with_input(
            BenchmarkId::new("Scattered&Fifth/limit100", n),
            &pair,
            |b, pair| {
                b.iter(|| {
                    store
                        .node_ids_with_all_labels(black_box(pair), Some(100))
                        .len()
                })
            },
        );
    }
    group.finish();

    // A label added and removed again: one bit each way, with no derived
    // structure to drop and rebuild.
    let mut group = c.benchmark_group("label_index/toggle");
    for (n, mut store) in stores {
        let id = NodeId::new(n / 2 + 1);
        let tag = Label::new("Tag");
        group.bench_function(BenchmarkId::new("add+remove", n), |b| {
            b.iter(|| {
                store.add_label_to_node("default", id, tag.clone()).unwrap();
                store.remove_label_from_node(id, &tag).unwrap()
            })
        });
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().sample_size(20);
    targets = bench_label_index
}
criterion_main!(benches);

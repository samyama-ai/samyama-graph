//! Sustained mixed hierarchy churn for NDS-02.
//!
//! Uses the generated HIER corpus (18,975 graph nodes, 33,974 relationships), interleaves
//! traversal-checked hierarchy reads with five topology mutation classes, and compares
//! incremental maintenance plus a periodic safe rebuild against rebuild-after-every-write.
//!
//! ```bash
//! cargo run --release --example hier_churn_benchmark -- --strategy incremental
//! cargo run --release --example hier_churn_benchmark -- --strategy rebuild-each-write
//! ```

#[global_allocator]
static GLOBAL: samyama::allocator::Shipped = samyama::allocator::SHIPPED;

#[path = "../benches/hier_common/mod.rs"]
mod hier_common;

use std::collections::{HashSet, VecDeque};
use std::time::{Duration, Instant};

use samyama::graph::{EdgeType, GraphStore, Label, NodeId};
use samyama::index::hierarchy::HierarchySpec;

const EDGE: &str = "IS_A";
const READS_PER_WRITE: usize = 8;
const RECOVERY_BATCH_EVENTS: usize = 20;
const EXTRA_NODES: usize = 40;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Strategy {
    Incremental,
    RebuildEachWrite,
}

impl Strategy {
    fn parse(value: &str) -> Self {
        match value {
            "incremental" => Self::Incremental,
            "rebuild-each-write" => Self::RebuildEachWrite,
            other => panic!("unknown --strategy {other}"),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Incremental => "incremental",
            Self::RebuildEachWrite => "rebuild-each-write",
        }
    }
}

#[derive(Default)]
struct Window {
    elapsed_ns: u128,
    writes: u64,
    reads: u64,
    fallback_reads: u64,
    invalidations: u64,
    rebuilds: u64,
    failed_rebuilds: u64,
    read_latencies_ns: Vec<u128>,
    event_counts: [u64; 5],
    reads_by_event: [u64; 5],
    fallback_reads_by_event: [u64; 5],
    rebuild_ns_by_event: [u128; 5],
    active_event: usize,
    read_mismatches: u64,
    read_mismatches_by_event: [u64; 5],
}

#[derive(Default)]
struct Totals {
    writes: u64,
    reads: u64,
    fallback_reads: u64,
    invalidations: u64,
    rebuilds: u64,
    failed_rebuilds: u64,
    correctness_checks: u64,
    event_counts: [u64; 5],
    reads_by_event: [u64; 5],
    fallback_reads_by_event: [u64; 5],
    rebuild_ns_by_event: [u128; 5],
    active_event: usize,
    read_mismatches: u64,
    read_mismatches_by_event: [u64; 5],
}

fn percentile(values: &[u128], q: f64) -> u128 {
    if values.is_empty() {
        return 0;
    }
    let mut ordered = values.to_vec();
    ordered.sort_unstable();
    ordered[((q * ordered.len() as f64).ceil() as usize)
        .saturating_sub(1)
        .min(ordered.len() - 1)]
}

fn traversal_subsumes(
    store: &GraphStore,
    child: NodeId,
    ancestor: NodeId,
    edge: &EdgeType,
) -> bool {
    let mut pending = VecDeque::from([child]);
    let mut seen = HashSet::new();
    while let Some(node) = pending.pop_front() {
        if node == ancestor {
            return true;
        }
        if !seen.insert(node) {
            continue;
        }
        store.for_each_outgoing_neighbor_of_type(node, edge, |parent| pending.push_back(parent));
    }
    false
}

fn rebuild(store: &GraphStore, window: &mut Window, totals: &mut Totals) -> bool {
    let started = Instant::now();
    let rebuilt = store.hierarchy_index.rebuild(store, "nds02").is_ok();
    let elapsed = started.elapsed().as_nanos();
    if rebuilt {
        window.rebuilds += 1;
        totals.rebuilds += 1;
        window.rebuild_ns_by_event[window.active_event] += elapsed;
        totals.rebuild_ns_by_event[totals.active_event] += elapsed;
        true
    } else {
        window.failed_rebuilds += 1;
        totals.failed_rebuilds += 1;
        window.rebuild_ns_by_event[window.active_event] += elapsed;
        totals.rebuild_ns_by_event[totals.active_event] += elapsed;
        false
    }
}

fn write_finished(
    store: &GraphStore,
    strategy: Strategy,
    window: &mut Window,
    totals: &mut Totals,
) {
    window.writes += 1;
    totals.writes += 1;
    let usable = store
        .hierarchy_index
        .usable_for_edge_type(&EdgeType::new(EDGE))
        .is_some();
    if strategy == Strategy::RebuildEachWrite {
        rebuild(store, window, totals);
    } else if !usable {
        window.invalidations += 1;
        totals.invalidations += 1;
    }
}

fn read_and_check(
    store: &GraphStore,
    pairs: &[(NodeId, NodeId)],
    dynamic_pair: Option<(NodeId, NodeId)>,
    window: &mut Window,
    totals: &mut Totals,
) {
    let edge = EdgeType::new(EDGE);
    for &(child, ancestor) in pairs.iter().take(READS_PER_WRITE) {
        let start = Instant::now();
        let indexed = store
            .hierarchy_index
            .usable_for_edge_type(&edge)
            .and_then(|entry| {
                let guard = entry.read().ok()?;
                guard.index.as_ref()?.subsumes_ids(child, ancestor)
            });
        let observed = match indexed {
            Some(value) => value,
            None => {
                let expected = traversal_subsumes(store, child, ancestor, &edge);
                window.fallback_reads += 1;
                totals.fallback_reads += 1;
                window.fallback_reads_by_event[window.active_event] += 1;
                totals.fallback_reads_by_event[totals.active_event] += 1;
                expected
            }
        };
        let elapsed = start.elapsed().as_nanos();
        let expected = traversal_subsumes(store, child, ancestor, &edge);
        if observed != expected {
            window.read_mismatches += 1;
            totals.read_mismatches += 1;
            window.read_mismatches_by_event[window.active_event] += 1;
            totals.read_mismatches_by_event[totals.active_event] += 1;
        }
        window.read_latencies_ns.push(elapsed);
        window.reads += 1;
        totals.reads += 1;
        window.reads_by_event[window.active_event] += 1;
        totals.reads_by_event[totals.active_event] += 1;
        totals.correctness_checks += 1;
    }
    if let Some((child, ancestor)) = dynamic_pair {
        let start = Instant::now();
        let indexed = store
            .hierarchy_index
            .usable_for_edge_type(&edge)
            .and_then(|entry| {
                let guard = entry.read().ok()?;
                guard.index.as_ref()?.subsumes_ids(child, ancestor)
            });
        let observed = match indexed {
            Some(value) => value,
            None => {
                window.fallback_reads += 1;
                totals.fallback_reads += 1;
                window.fallback_reads_by_event[window.active_event] += 1;
                totals.fallback_reads_by_event[totals.active_event] += 1;
                traversal_subsumes(store, child, ancestor, &edge)
            }
        };
        window.read_latencies_ns.push(start.elapsed().as_nanos());
        let expected = traversal_subsumes(store, child, ancestor, &edge);
        if observed != expected {
            window.read_mismatches += 1;
            totals.read_mismatches += 1;
            window.read_mismatches_by_event[window.active_event] += 1;
            totals.read_mismatches_by_event[totals.active_event] += 1;
        }
        window.reads += 1;
        totals.reads += 1;
        window.reads_by_event[window.active_event] += 1;
        totals.reads_by_event[totals.active_event] += 1;
        totals.correctness_checks += 1;
    }
}

fn create_edge(
    store: &mut GraphStore,
    child: NodeId,
    parent: NodeId,
    strategy: Strategy,
    window: &mut Window,
    totals: &mut Totals,
) -> samyama::graph::EdgeId {
    let id = store.create_edge(child, parent, EDGE).unwrap();
    write_finished(store, strategy, window, totals);
    id
}

fn delete_edge(
    store: &mut GraphStore,
    id: samyama::graph::EdgeId,
    strategy: Strategy,
    window: &mut Window,
    totals: &mut Totals,
) {
    store.delete_edge(id).unwrap();
    write_finished(store, strategy, window, totals);
}

fn hierarchy_nodes(store: &GraphStore) -> Vec<NodeId> {
    let mut nodes = store.node_ids_with_all_labels(&[Label::new("Term")], None);
    nodes.sort_unstable();
    nodes
}

fn run(strategy: Strategy, seconds: u64) -> serde_json::Value {
    let mut store = hier_common::build(&hier_common::HierScale::default()).store;
    let edge = EdgeType::new(EDGE);
    let terms = hierarchy_nodes(&store);
    assert!(terms.len() >= 9_331, "HIER ontology corpus was not built");

    let mut term_edges = store.get_edges_by_type(&edge);
    term_edges.sort_by_key(|e| e.id);
    let sources: HashSet<NodeId> = term_edges.iter().map(|e| e.source).collect();
    let root = terms
        .iter()
        .copied()
        .find(|node| !sources.contains(node))
        .expect("ontology root");
    let targets: HashSet<NodeId> = term_edges.iter().map(|e| e.target).collect();
    let leaf_edge = term_edges
        .iter()
        .find(|e| !targets.contains(&e.source))
        .expect("ontology leaf edge");
    let leaf = leaf_edge.source;
    let old_parent = leaf_edge.target;
    let alt_parent = term_edges
        .iter()
        .map(|e| e.target)
        .find(|&parent| {
            parent != old_parent
                && !traversal_subsumes(&store, leaf, parent, &edge)
                && !traversal_subsumes(&store, parent, leaf, &edge)
        })
        .expect("second non-descendant parent");
    let backbone = term_edges
        .iter()
        .find(|e| e.target == root)
        .expect("root backbone edge")
        .clone();

    // Detached Term nodes become newly indexed children/parents when their edge is added.
    let extra: Vec<NodeId> = (0..EXTRA_NODES)
        .map(|_| store.create_node("Term"))
        .collect();
    store
        .hierarchy_index
        .create(&store, HierarchySpec::new("nds02", vec![edge.clone()]))
        .unwrap();
    let pairs: Vec<(NodeId, NodeId)> = (0..64)
        .map(|i| {
            (
                terms[(i * 137) % terms.len()],
                terms[(i * 29 + 7) % terms.len()],
            )
        })
        .collect();

    let warmup = Instant::now();
    let mut warm_window = Window::default();
    let mut warm_totals = Totals::default();
    let mut event = 0usize;
    while warmup.elapsed() < Duration::from_secs(2) {
        run_event(
            &mut store,
            strategy,
            event,
            &terms,
            &extra,
            leaf,
            old_parent,
            alt_parent,
            (backbone.source, backbone.target),
            root,
            &pairs,
            &mut warm_window,
            &mut warm_totals,
        );
        event = event.wrapping_add(1);
        if strategy == Strategy::Incremental
            && event % RECOVERY_BATCH_EVENTS == 0
            && store.hierarchy_index.usable_for_edge_type(&edge).is_none()
        {
            rebuild(&store, &mut warm_window, &mut warm_totals);
        }
    }
    if store.hierarchy_index.usable_for_edge_type(&edge).is_none() {
        rebuild(&store, &mut warm_window, &mut warm_totals);
    }

    let started = Instant::now();
    let mut windows: Vec<Window> = Vec::new();
    let mut window = Window::default();
    let mut totals = Totals::default();
    let mut window_started = Instant::now();
    let mut event = 0usize;
    while started.elapsed() < Duration::from_secs(seconds) {
        run_event(
            &mut store,
            strategy,
            event,
            &terms,
            &extra,
            leaf,
            old_parent,
            alt_parent,
            (backbone.source, backbone.target),
            root,
            &pairs,
            &mut window,
            &mut totals,
        );
        event = event.wrapping_add(1);
        if strategy == Strategy::Incremental
            && event % RECOVERY_BATCH_EVENTS == 0
            && store.hierarchy_index.usable_for_edge_type(&edge).is_none()
        {
            rebuild(&store, &mut window, &mut totals);
        }
        if window_started.elapsed() >= Duration::from_secs(1) {
            window.elapsed_ns = window_started.elapsed().as_nanos();
            windows.push(window);
            window = Window::default();
            window_started = Instant::now();
        }
    }
    if window.writes > 0 {
        window.elapsed_ns = window_started.elapsed().as_nanos();
        windows.push(window);
    }

    serde_json::json!({
        "strategy": strategy.name(),
        "measurement_seconds": seconds,
        "graph_nodes": store.node_count(),
        "graph_edges": store.edge_count(),
        "indexed_hierarchy_nodes": terms.len(),
        "mutation_mix": {
            "existing_leaf_edge_toggle": "20%",
            "new_leaf_attach_detach": "20%",
            "new_parent_attach_detach": "20%",
            "reparent": "20%",
            "backbone_delete_restore_and_cycle_add_remove": "20%"
        },
        "recovery_batch_events": RECOVERY_BATCH_EVENTS,
        "reads_per_write": READS_PER_WRITE,
        "writes": totals.writes,
        "reads": totals.reads,
        "fallback_reads": totals.fallback_reads,
        "index_invalidations": totals.invalidations,
        "rebuilds": totals.rebuilds,
        "failed_rebuilds": totals.failed_rebuilds,
        "correctness_checks": totals.correctness_checks,
        "read_mismatches": totals.read_mismatches,
        "read_mismatches_by_event": totals.read_mismatches_by_event,
        "event_counts": totals.event_counts,
        "reads_by_event": totals.reads_by_event,
        "fallback_reads_by_event": totals.fallback_reads_by_event,
        "rebuild_ns_by_event": totals.rebuild_ns_by_event,
        "windows": windows.iter().map(|w| serde_json::json!({
            "elapsed_ns": w.elapsed_ns,
            "writes": w.writes,
            "reads": w.reads,
            "fallback_reads": w.fallback_reads,
            "invalidations": w.invalidations,
            "rebuilds": w.rebuilds,
            "failed_rebuilds": w.failed_rebuilds,
            "event_counts": w.event_counts,
            "read_mismatches": w.read_mismatches,
            "read_mismatches_by_event": w.read_mismatches_by_event,
            "reads_by_event": w.reads_by_event,
            "fallback_reads_by_event": w.fallback_reads_by_event,
            "rebuild_ns_by_event": w.rebuild_ns_by_event,
            "read_p99_ns": percentile(&w.read_latencies_ns, 0.99),
        })).collect::<Vec<_>>(),
    })
}

#[allow(clippy::too_many_arguments)]
fn run_event(
    store: &mut GraphStore,
    strategy: Strategy,
    event: usize,
    terms: &[NodeId],
    extra: &[NodeId],
    leaf: NodeId,
    old_parent: NodeId,
    alt_parent: NodeId,
    backbone: (NodeId, NodeId),
    root: NodeId,
    pairs: &[(NodeId, NodeId)],
    window: &mut Window,
    totals: &mut Totals,
) {
    let edge = EdgeType::new(EDGE);
    let event_class = event % 5;
    window.active_event = event_class;
    totals.active_event = event_class;
    window.event_counts[event_class] += 1;
    totals.event_counts[event_class] += 1;
    match event % 5 {
        0 => {
            let e = create_edge(store, leaf, alt_parent, strategy, window, totals);
            read_and_check(store, pairs, Some((leaf, alt_parent)), window, totals);
            delete_edge(store, e, strategy, window, totals);
            read_and_check(store, pairs, Some((leaf, alt_parent)), window, totals);
        }
        1 => {
            let child = extra[(event / 5) % (EXTRA_NODES / 2)];
            let e = create_edge(store, child, old_parent, strategy, window, totals);
            read_and_check(store, pairs, Some((child, old_parent)), window, totals);
            delete_edge(store, e, strategy, window, totals);
            read_and_check(store, pairs, Some((child, old_parent)), window, totals);
        }
        2 => {
            let parent = extra[EXTRA_NODES / 2 + (event / 5) % (EXTRA_NODES / 2)];
            let e = create_edge(store, leaf, parent, strategy, window, totals);
            read_and_check(store, pairs, Some((leaf, parent)), window, totals);
            delete_edge(store, e, strategy, window, totals);
            read_and_check(store, pairs, Some((leaf, parent)), window, totals);
        }
        3 => {
            let old = store
                .edge_between(leaf, old_parent, Some(&edge))
                .expect("original parent edge");
            delete_edge(store, old, strategy, window, totals);
            read_and_check(store, pairs, Some((leaf, old_parent)), window, totals);
            let moved = create_edge(store, leaf, alt_parent, strategy, window, totals);
            read_and_check(store, pairs, Some((leaf, alt_parent)), window, totals);
            delete_edge(store, moved, strategy, window, totals);
            let _ = create_edge(store, leaf, old_parent, strategy, window, totals);
            read_and_check(store, pairs, Some((leaf, old_parent)), window, totals);
        }
        _ => {
            let (child, parent) = backbone;
            let e = store
                .edge_between(child, parent, Some(&edge))
                .expect("backbone edge");
            delete_edge(store, e, strategy, window, totals);
            read_and_check(store, pairs, Some((child, parent)), window, totals);
            let _ = create_edge(store, child, parent, strategy, window, totals);
            read_and_check(store, pairs, Some((child, parent)), window, totals);
            // A root-to-leaf edge closes a cycle in the child -> parent orientation.
            let e = create_edge(
                store,
                root,
                terms[terms.len() - 1],
                strategy,
                window,
                totals,
            );
            read_and_check(
                store,
                pairs,
                Some((root, terms[terms.len() - 1])),
                window,
                totals,
            );
            delete_edge(store, e, strategy, window, totals);
            read_and_check(
                store,
                pairs,
                Some((root, terms[terms.len() - 1])),
                window,
                totals,
            );
        }
    }
}

fn arg_value(args: &[String], key: &str, default: &str) -> String {
    args.windows(2)
        .find(|pair| pair[0] == key)
        .map(|pair| pair[1].clone())
        .unwrap_or_else(|| default.to_string())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let strategy = Strategy::parse(&arg_value(&args, "--strategy", "incremental"));
    let seconds = arg_value(&args, "--seconds", "60")
        .parse::<u64>()
        .unwrap_or(60);
    let report = run(strategy, seconds);
    println!(
        "{}",
        serde_json::to_string(&report).expect("serialize churn report")
    );
}

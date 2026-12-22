//! COST-04 (#1744): a loaded graph must stay at or under 256 bytes of heap per
//! relationship, the H1 target that PERF-10 (#477) shares.
//!
//! The target is specified on LDBC SNB SF10 and measured by
//! `benches/memory_footprint.rs`, which needs the dataset and a release build:
//! 199.3 B/edge RSS at SF10 (ADR-038), 196.5 B/edge live heap at SF1 on
//! `c76daeb0`. Neither runs in CI, so nothing stopped the figure from creeping
//! back over the line. This test is that stop. It builds a graph with SF1's
//! shape -- 5.4 relationships per node, a handful of labels and types, two
//! properties per node -- and measures live heap bytes through a counting
//! allocator. Heap bytes depend on the data structures, not on the machine or
//! the build profile, so a debug build in CI measures the same number.
//!
//! It is a proxy, and the bench is the measurement: a synthetic graph's
//! bytes/edge moves with its degree and property mix. Two lines are checked:
//!
//!   * the target, 256 B -- the requirement itself;
//!   * a ratchet, 236 B -- today's 224.7 plus 5%. The target alone leaves 31 B
//!     of room, and one extra float property on every relationship costs
//!     only 16 B, so a regression could creep most of the way to 256 unseen.
//!     When a change makes the graph smaller, lower the ratchet with it; when
//!     a change must make it larger, raise it in the same PR and say why.
//!
//! A failure means a change made every relationship more expensive -- rerun
//! the bench at SF1 before arguing with it.
//!
//! Counts through a global allocator, so this file holds one test: a second
//! test on another thread would count into the same total.

use samyama::graph::{GraphStore, PropertyValue};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

static LIVE: AtomicUsize = AtomicUsize::new(0);

struct Counting;

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size(), Ordering::Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size(), Ordering::Relaxed);
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        LIVE.fetch_sub(l.size(), Ordering::Relaxed);
        LIVE.fetch_add(n, Ordering::Relaxed);
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static G: Counting = Counting;

fn live() -> usize {
    LIVE.load(Ordering::Relaxed)
}

/// COST-04's H1 target, bytes per relationship.
const TARGET: f64 = 256.0;
/// Today's figure for this graph (224.7 on `c76daeb0`) plus 5%.
const RATCHET: f64 = 236.0;
const NODES: usize = 50_000;
/// SF1 has 17,256,038 relationships over 3,181,724 nodes: 5.42 per node.
const DEGREE: usize = 5;
const EXTRA_EVERY: usize = 3; // one more edge on every third node: 5.33 per node

#[test]
fn a_loaded_graph_stays_within_256_bytes_per_relationship() {
    let labels = [
        "Person",
        "Post",
        "Comment",
        "Forum",
        "Tag",
        "Place",
        "Organisation",
        "TagClass",
    ];
    let types = [
        "KNOWS",
        "LIKES",
        "HAS_CREATOR",
        "REPLY_OF",
        "HAS_TAG",
        "IS_LOCATED_IN",
        "CONTAINER_OF",
        "HAS_MEMBER",
    ];

    let before = live();
    let mut store = GraphStore::new();
    let mut ids = Vec::with_capacity(NODES);
    for i in 0..NODES {
        let id = store.create_node(labels[i % labels.len()]);
        store
            .set_node_property(
                "default",
                id,
                "name".to_string(),
                PropertyValue::String(format!("n{i}")),
            )
            .unwrap();
        store
            .set_node_property(
                "default",
                id,
                "creationDate".to_string(),
                PropertyValue::Integer(i as i64),
            )
            .unwrap();
        ids.push(id);
    }
    let mut edges = 0usize;
    for (i, &src) in ids.iter().enumerate() {
        let degree = DEGREE + usize::from(i % EXTRA_EVERY == 0);
        for d in 0..degree {
            let tgt = ids[(i * 7 + d * 31 + 1) % NODES];
            store
                .create_edge(src, tgt, types[(i + d) % types.len()])
                .unwrap();
            edges += 1;
        }
    }
    let _ = store.statistics();
    let bytes = live().saturating_sub(before);
    let per_edge = bytes as f64 / edges as f64;

    eprintln!(
        "{NODES} nodes, {edges} relationships ({:.2}/node): {bytes} live heap bytes, {per_edge:.1} B/relationship (target <= {TARGET})",
        edges as f64 / NODES as f64
    );
    assert_eq!(store.edge_count(), edges);
    assert!(
        per_edge <= TARGET,
        "{per_edge:.1} heap bytes per relationship is over COST-04's {TARGET} B target; \
         measure the real figure with `cargo bench --bench memory_footprint -- --ldbc-data <sf1>`"
    );
    assert!(
        per_edge <= RATCHET,
        "{per_edge:.1} heap bytes per relationship is over the {RATCHET} B ratchet (224.7 + 5%): \
         a change made every relationship more expensive. If that is intended, raise RATCHET \
         in this PR and say why"
    );
}

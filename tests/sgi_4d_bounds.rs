//! Limits and axis order of the 4D spatiotemporal index (#2654): what
//! `sgi.encounters` may hold in memory, and what `sgi.rollup4d` counts at the
//! edges of its box and on an index that has no time axis.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use samyama::graph::{GraphStore, PropertyValue};
use samyama::index::hierarchy::{RollupOp, RollupValue};
use samyama::index::structure::{BoundingBox4d, ManifoldSpec, SgiIndex, StructuralConvention};
use samyama::query::{QueryEngine, Value};

/// Counts live heap bytes, so a test can say how much one call held at most.
struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let now = LIVE.fetch_add(l.size(), Ordering::SeqCst) + l.size();
        PEAK.fetch_max(now, Ordering::SeqCst);
        System.alloc(l)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size(), Ordering::SeqCst);
        System.dealloc(p, l)
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// The heap counter is process-wide, so the tests take turns.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

fn turn() -> std::sync::MutexGuard<'static, ()> {
    ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner())
}

fn convention(bit_budget: [u8; 4]) -> StructuralConvention {
    StructuralConvention {
        name: "fixes".to_string(),
        label: Some("Fix".to_string()),
        manifold: ManifoldSpec::Spatiotemporal4d {
            lat_prop: "lat".to_string(),
            lon_prop: "lon".to_string(),
            z_prop: "z".to_string(),
            time_prop: "t".to_string(),
            bit_budget,
            group_by_prop: None,
            crs: "EPSG:4326".to_string(),
            contact_radius_m: None,
            time_window_ms: None,
        },
        visual_preset: None,
        measure_prop: Some("load".to_string()),
    }
}

fn add_fix(store: &mut GraphStore, lat: f64, lon: f64, t: f64, load: Option<i64>) -> u64 {
    let id = store.create_node("Fix");
    for (key, value) in [("lat", lat), ("lon", lon), ("z", 0.0), ("t", t)] {
        store
            .set_node_property("default", id, key, PropertyValue::Float(value))
            .unwrap();
    }
    if let Some(load) = load {
        store
            .set_node_property("default", id, "load", PropertyValue::Integer(load))
            .unwrap();
    }
    id.as_u64()
}

/// 2,000 fixes within a few metres are 1,999,000 matching pairs. Asking for the
/// closest ten must not hold them all.
#[test]
fn encounters_hold_only_the_pairs_asked_for() {
    let _turn = turn();
    let mut store = GraphStore::new();
    for i in 0..2_000 {
        // Spacing grows along the line, so the closest pairs are the first ones.
        let i = i as f64;
        add_fix(&mut store, 10.0 + 1e-9 * i * i, 20.0, 0.0, None);
    }
    let index = SgiIndex::build(&store, convention([18, 18, 10, 18]));

    let before = LIVE.load(Ordering::SeqCst);
    PEAK.store(before, Ordering::SeqCst);
    let ten = index.spatiotemporal_encounters(&store, 10_000.0, None, 1_000.0, false, 10);
    let held = PEAK.load(Ordering::SeqCst) - before;

    assert_eq!(ten.len(), 10);
    assert!(
        held < 16 * 1024 * 1024,
        "ten pairs were asked for and the call held {held} bytes"
    );

    // And they are the ten closest: the head of the full, ordered answer.
    let all = index.spatiotemporal_encounters(&store, 10_000.0, None, 1_000.0, false, 2_000_000);
    assert_eq!(all.len(), 2_000 * 1_999 / 2);
    assert_eq!(ten[..], all[..10]);
}

#[test]
fn encounters_refuse_a_limit_that_would_not_bound_anything() {
    let _turn = turn();
    let mut store = GraphStore::new();
    add_fix(&mut store, 10.0, 20.0, 0.0, None);
    store
        .structure_registry
        .upsert(convention([18, 18, 10, 18]));
    let err = QueryEngine::new()
        .execute(
            "CALL sgi.encounters('fixes', {radiusM: 10.0, windowMs: 10, limit: 9000000000000}) \
             YIELD nodeA RETURN nodeA",
            &store,
        )
        .expect_err("a limit this large bounds nothing");
    assert!(err.to_string().contains("limit"), "{err}");
}

/// A geographic index lists its axes `(lon, lat, alt)`; the query box is
/// `(lat, lon, z, t)`.
#[test]
fn rollup_on_a_geographic_index_does_not_swap_latitude_and_longitude() {
    let _turn = turn();
    let mut store = GraphStore::new();
    let ship = store.create_node("Ship");
    store
        .set_node_property("default", ship, "lat", PropertyValue::Float(15.0))
        .unwrap();
    store
        .set_node_property("default", ship, "lon", PropertyValue::Float(75.0))
        .unwrap();
    let detected = store
        .structure_registry
        .effective_conventions(&store)
        .into_iter()
        .find(|c| c.name == "auto_geo_ship")
        .expect("lat/lon nodes are detected");
    let index = SgiIndex::build(&store, detected);
    let around_the_ship = BoundingBox4d {
        min: [10.0, 70.0, -1.0, f64::NEG_INFINITY],
        max: [20.0, 80.0, 1.0, f64::INFINITY],
    };
    assert_eq!(
        index.rollup_4d(&around_the_ship, RollupOp::Count),
        RollupValue::Int(1)
    );

    // The procedures take time bounds, which this index cannot answer.
    for call in [
        "CALL sgi.rollup4d('auto_geo_ship', {latMin: 10, latMax: 20, lonMin: 70, lonMax: 80}) YIELD value RETURN value",
        "CALL sgi.encounters('auto_geo_ship', {radiusM: 10, windowMs: 10}) YIELD nodeA RETURN nodeA",
    ] {
        let err = QueryEngine::new()
            .execute(call, &store)
            .expect_err("an index with no time axis cannot answer this");
        assert!(err.to_string().contains("time axis"), "{err}");
    }
}

/// With 32 bits on an axis the largest cell is `u32::MAX`, and the one-cell
/// margin added to it overflowed.
#[test]
fn rollup_counts_the_last_cell_of_a_32_bit_axis() {
    let _turn = turn();
    let mut store = GraphStore::new();
    for i in 0..100 {
        add_fix(&mut store, f64::from(i) * 0.5, 20.0, 0.0, Some(1));
    }
    let index = SgiIndex::build(&store, convention([32, 16, 8, 8]));
    let everything = BoundingBox4d {
        min: [f64::NEG_INFINITY; 4],
        max: [f64::INFINITY; 4],
    };
    let some = BoundingBox4d {
        min: [10.0, 0.0, -1.0, -1.0],
        max: [49.5, 30.0, 1.0, 1.0],
    };
    assert_eq!(
        index.rollup_4d(&everything, RollupOp::Count),
        RollupValue::Int(100)
    );
    assert_eq!(
        index.rollup_4d(&some, RollupOp::Count),
        RollupValue::Int(80)
    );
    assert_eq!(index.rollup_4d(&some, RollupOp::Sum), RollupValue::Int(80));
}

/// Null, however the index happens to split the box: whole cells folded in the
/// tree gave 0, single points gave null.
#[test]
fn sum_over_fixes_with_no_measure_is_null() {
    let _turn = turn();
    let mut store = GraphStore::new();
    for i in 0..200 {
        let i = f64::from(i);
        add_fix(&mut store, i * 0.1, i * 0.1, i, None);
    }
    add_fix(&mut store, 60.0, 60.0, 1_000.0, Some(7));
    store
        .structure_registry
        .upsert(convention([18, 18, 10, 18]));
    let value = |bounds: &str| {
        let q =
            format!("CALL sgi.rollup4d('fixes', {{{bounds}op: 'sum'}}) YIELD value RETURN value");
        QueryEngine::new().execute(&q, &store).unwrap().records[0]
            .get("value")
            .cloned()
    };
    assert_eq!(
        value("latMax: 25.0, "),
        Some(Value::Property(PropertyValue::Null))
    );
    assert_eq!(value(""), Some(Value::Property(PropertyValue::Integer(7))));
}

//! Routing and rerouting where the quickest way is not the obvious one, and
//! where the request itself is odd (#2649).

use samyama::graph::{EdgeId, GraphStore, NodeId, PropertyValue};
use samyama::query::executor::RecordBatch;
use samyama::query::parser::parse_query;
use samyama::query::{QueryEngine, Value};

fn run(store: &GraphStore, query: &str) -> Result<RecordBatch, String> {
    QueryEngine::new()
        .execute(query, store)
        .map_err(|e| e.to_string())
}

fn number(batch: &RecordBatch, row: usize, column: &str) -> f64 {
    match batch.records[row].get(column) {
        Some(Value::Property(PropertyValue::Float(f))) => *f,
        Some(Value::Property(PropertyValue::Integer(i))) => *i as f64,
        other => panic!("{column}: {other:?}"),
    }
}

fn road(store: &mut GraphStore, from: NodeId, to: NodeId, secs: f64) -> EdgeId {
    let edge = store.create_edge(from, to, "ROAD").unwrap();
    for (key, value) in [("base_cost_sec", secs), ("capacity", 1_000.0)] {
        store
            .set_edge_property(edge, key, PropertyValue::Float(value))
            .unwrap();
    }
    edge
}

/// A flight covers ground faster than the 50 m/s the search assumed nothing
/// could beat, so the way through the airport looked hopeless and was dropped.
#[test]
fn a_fast_leg_is_found_whatever_its_speed() {
    let mut store = GraphStore::new();
    let ids: Vec<_> = [(0.0, 0.0), (2.0, 0.0), (0.0, 0.5)]
        .into_iter()
        .map(|(lat, lon)| {
            let id = store.create_node("Stop");
            for (key, value) in [("lat", lat), ("lon", lon)] {
                store
                    .set_node_property("default", id, key, PropertyValue::Float(value))
                    .unwrap();
            }
            id
        })
        .collect();
    road(&mut store, ids[0], ids[2], 1_000.0);
    road(&mut store, ids[0], ids[1], 100.0);
    road(&mut store, ids[1], ids[2], 100.0);
    let batch = run(
        &store,
        &format!(
            "CALL algo.tdAStar({}, {}, 0) YIELD travel_sec RETURN travel_sec",
            ids[0].as_u64(),
            ids[2].as_u64()
        ),
    )
    .unwrap();
    assert_eq!(number(&batch, 0, "travel_sec"), 200.0);
}

/// The stopping train leaves first and the express overtakes it.
#[test]
fn a_later_train_that_arrives_sooner_is_taken() {
    let mut store = GraphStore::new();
    let (a, b) = (store.create_node("Stop"), store.create_node("Stop"));
    let line = store.create_edge(a, b, "RAIL").unwrap();
    let trips = [(60_000, 3_600_000), (120_000, 900_000)]
        .iter()
        .map(|&(d, r)| {
            PropertyValue::Array(vec![PropertyValue::Integer(d), PropertyValue::Integer(r)])
        })
        .collect();
    store
        .set_edge_property(line, "timetable", PropertyValue::Array(trips))
        .unwrap();
    let batch = run(
        &store,
        &format!(
            "CALL algo.tdAStar({}, {}, 0) YIELD arrive_ms, wait_sec RETURN arrive_ms, wait_sec",
            a.as_u64(),
            b.as_u64()
        ),
    )
    .unwrap();
    assert_eq!(number(&batch, 0, "arrive_ms"), 900_000.0);
    assert_eq!(
        number(&batch, 0, "wait_sec"),
        120.0,
        "the wait for the train taken"
    );
}

/// What `opt.rerouteFlow` writes is a proposal, not a road.
#[test]
fn a_written_proposal_is_not_a_road() {
    let mut store = GraphStore::new();
    let ids: Vec<_> = (0..3).map(|_| store.create_node("Stop")).collect();
    let (a, m, b) = (ids[0], ids[1], ids[2]);
    road(&mut store, a, m, 500.0);
    road(&mut store, m, b, 500.0);
    QueryEngine::new()
        .execute_mut(
            &format!(
                "CALL opt.rerouteFlow([{{origin: {}, destination: {}, flow: 100.0}}], [], {{mode: 'write'}})",
                a.as_u64(),
                b.as_u64()
            ),
            &mut store,
            "default",
        )
        .unwrap();
    assert_eq!(
        store.get_outgoing_edges(a).len(),
        2,
        "one road, one proposal"
    );
    let (a, b) = (a.as_u64(), b.as_u64());
    let route = run(
        &store,
        &format!("CALL algo.tdAStar({a}, {b}, 0) YIELD travel_sec RETURN travel_sec"),
    )
    .unwrap();
    assert_eq!(number(&route, 0, "travel_sec"), 1_000.0);
    let paths = run(
        &store,
        &format!("CALL algo.edgeDisjointPaths({a}, {b}, 3) YIELD cost RETURN cost"),
    )
    .unwrap();
    assert_eq!(paths.records.len(), 1);
}

/// It made every number in the answer NaN, for the other demands too.
#[test]
fn a_demand_that_is_already_there_travels_nothing() {
    let mut store = GraphStore::new();
    let (a, b) = (store.create_node("Stop"), store.create_node("Stop"));
    road(&mut store, a, b, 3_600.0);
    let (a, b) = (a.as_u64(), b.as_u64());
    let batch = run(
        &store,
        &format!(
            "CALL opt.rerouteFlow([{{origin: {a}, destination: {a}, flow: 10.0}}, \
             {{origin: {a}, destination: {b}, flow: 10.0}}], []) \
             YIELD origin, destination, assigned_flow, rerouted_delay_hrs \
             RETURN origin, destination, assigned_flow, rerouted_delay_hrs"
        ),
    )
    .unwrap();
    assert!(!batch.records.is_empty());
    for row in 0..batch.records.len() {
        assert_eq!(number(&batch, row, "assigned_flow"), 10.0);
        assert!(number(&batch, row, "rerouted_delay_hrs").is_finite());
    }
}

#[test]
fn mutate_is_a_write_whether_or_not_it_names_the_property() {
    let query = "CALL opt.rerouteFlow([{origin: 0, destination: 1, flow: 1.0}], [], {mode: 'mutate', graph: 'net'})";
    assert!(parse_query(query).unwrap().is_write());
}

/// A misspelt kind was taken for `closed`, and a relationship that is not there
/// for one that is still open.
#[test]
fn a_disruption_that_makes_no_sense_is_an_error() {
    let mut store = GraphStore::new();
    let (a, b) = (store.create_node("Stop"), store.create_node("Stop"));
    let edge = road(&mut store, a, b, 60.0).as_u64();
    let (a, b) = (a.as_u64(), b.as_u64());
    for (disruption, named) in [
        (format!("{{edge_id: {edge}, kind: 'slowed'}}"), "slowed"),
        ("{edge_id: 999, kind: 'closed'}".to_string(), "999"),
    ] {
        let err = run(
            &store,
            &format!(
                "CALL opt.rerouteFlow([{{origin: {a}, destination: {b}, flow: 1.0}}], [{disruption}]) \
                 YIELD feasible RETURN feasible"
            ),
        )
        .expect_err("refused");
        assert!(err.contains(named), "{err}");
    }
}

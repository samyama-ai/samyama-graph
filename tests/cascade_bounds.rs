//! What `algo.simulateCascade` does on a two-way line, with a horizon no
//! simulation can reach, and when it is asked to change something (#2648).

use std::sync::mpsc;
use std::time::{Duration, Instant};

use samyama::graph::{EdgeId, GraphStore, NodeId, PropertyValue};
use samyama::query::executor::RecordBatch;
use samyama::query::executor::{MutQueryExecutor, QueryExecutor};
use samyama::query::parser::parse_query;
use samyama::query::{QueryEngine, Value};

/// Four stations, track in both directions, every property at its default.
fn two_way_line() -> (GraphStore, Vec<EdgeId>, Vec<NodeId>) {
    let mut store = GraphStore::new();
    let stations: Vec<_> = (0..4).map(|_| store.create_node("Station")).collect();
    let mut tracks = Vec::new();
    for pair in stations.windows(2) {
        tracks.push(store.create_edge(pair[0], pair[1], "TRACK").unwrap());
        tracks.push(store.create_edge(pair[1], pair[0], "TRACK").unwrap());
    }
    (store, tracks, stations)
}

fn number(batch: &RecordBatch, row: usize, column: &str) -> f64 {
    match batch.records[row].get(column) {
        Some(Value::Property(PropertyValue::Float(f))) => *f,
        Some(Value::Property(PropertyValue::Integer(i))) => *i as f64,
        other => panic!("{column}: {other:?}"),
    }
}

/// The two directions of one track are a loop. A delay once went round it, growing
/// by an eighth each lap, to 1e76 seconds -- and because it also moved each edge's
/// arrival past the horizon, the call returned no rows.
#[test]
fn a_delay_on_a_two_way_line_does_not_feed_on_itself() {
    let (store, tracks, _) = two_way_line();
    let batch = QueryEngine::new()
        .execute(
            &format!(
                "CALL algo.simulateCascade([{{target: {}, kind: 'added_delay_sec', value: 600.0}}], \
                 {{model: 'headway_knockon', horizons_sec: [3600]}}) \
                 YIELD entity_id, predicted_delay_sec, onset_sec, causal_path \
                 RETURN entity_id, predicted_delay_sec, onset_sec ORDER BY onset_sec, entity_id",
                tracks[0].as_u64()
            ),
            &store,
        )
        .unwrap();
    assert_eq!(
        batch.records.len(),
        6,
        "all six directed tracks are reached"
    );
    assert_eq!(number(&batch, 0, "entity_id"), tracks[0].as_u64() as f64);
    assert_eq!(number(&batch, 0, "predicted_delay_sec"), 600.0);
    assert_eq!(number(&batch, 0, "onset_sec"), 0.0);
    // One hop: 600 less the 15 second buffer, 60 seconds later.
    assert_eq!(number(&batch, 1, "predicted_delay_sec"), 585.0);
    assert_eq!(number(&batch, 1, "onset_sec"), 60.0);
    for row in 0..6 {
        let delay = number(&batch, row, "predicted_delay_sec");
        assert!((500.0..=600.0).contains(&delay), "row {row}: {delay} s");
    }
}

#[test]
fn a_horizon_no_simulation_can_reach_is_refused() {
    let (store, tracks, _) = two_way_line();
    let query = format!(
        "CALL algo.simulateCascade([{{target: {}, kind: 'closed'}}], \
         {{horizons_sec: [9000000000000000000]}}) YIELD entity_id RETURN entity_id",
        tracks[0].as_u64()
    );
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(
            QueryEngine::new()
                .execute(&query, &store)
                .map(|_| ())
                .map_err(|e| e.to_string()),
        );
    });
    let answer = rx
        .recv_timeout(Duration::from_secs(20))
        .expect("the call is still running after 20 seconds");
    let err = answer.expect_err("refused");
    assert!(err.contains("horizon"), "{err}");
}

/// `mutateProperty` has a default, so a call can mutate without naming it.
#[test]
fn mutate_is_a_write_whether_or_not_it_names_the_property() {
    let (mut store, tracks, stations) = two_way_line();
    let projection = "CREATE GRAPH PROJECTION net NODES :Station RELATIONSHIPS :TRACK";
    MutQueryExecutor::new(&mut store, "default".to_string())
        .execute(&parse_query(projection).unwrap())
        .unwrap();
    let mutate = format!(
        "CALL algo.simulateCascade([{{target: {}, kind: 'closed'}}], {{mode: 'mutate', graph: 'net'}})",
        tracks[0].as_u64()
    );
    let parsed = parse_query(&mutate).unwrap();
    assert!(parsed.is_write());
    assert!(QueryEngine::new().execute(&mutate, &store).is_err());
    assert!(store
        .graph_projections
        .node_property("net", "predicted_delay_sec")
        .is_err());

    MutQueryExecutor::new(&mut store, "default".to_string())
        .execute(&parsed)
        .unwrap();
    let delays = store
        .graph_projections
        .node_property("net", "predicted_delay_sec")
        .unwrap();
    assert!(delays.contains_key(&stations[0].as_u64()));
}

#[test]
fn a_disruption_on_an_id_that_is_not_there_is_an_error() {
    let (store, _, _) = two_way_line();
    let err = QueryEngine::new()
        .execute(
            "CALL algo.simulateCascade([{target: 999, kind: 'closed'}]) YIELD entity_id RETURN entity_id",
            &store,
        )
        .expect_err("no relationship 999")
        .to_string();
    assert!(err.contains("999"), "{err}");
}

/// Twenty-four junctions, each with a short way on that has a buffer and a long way
/// without, sized so that each of the `2^24` ways through arrives later and larger
/// than the last. Every one of them is a wave to keep.
fn ways_that_multiply() -> (GraphStore, String) {
    let mut store = GraphStore::new();
    let stations: Vec<_> = (0..25).map(|_| store.create_node("Station")).collect();
    let mut first = None;
    for (i, pair) in stations.windows(2).enumerate() {
        let size = (1u64 << i) as f64;
        for (cost, buffer) in [(1.0, size), (1.0 + size * 1e-3, 0.0)] {
            let track = store.create_edge(pair[0], pair[1], "TRACK").unwrap();
            for (name, value) in [("base_cost_sec", cost), ("buffer_sec", buffer)] {
                store
                    .set_edge_property(track, name, PropertyValue::Float(value))
                    .unwrap();
            }
            first = first.or(Some(track));
        }
    }
    let query = format!(
        "CALL algo.simulateCascade([{{target: {}, kind: 'added_delay_sec', value: 67108864.0}}], \
         {{model: 'headway_knockon', horizons_sec: [100000]}}) YIELD entity_id RETURN entity_id",
        first.unwrap().as_u64()
    );
    (store, query)
}

#[test]
fn waves_that_multiply_stop_at_the_deadline() {
    let (store, query) = ways_that_multiply();
    let started = Instant::now();
    let answer = QueryExecutor::new(&store)
        .with_deadline(started + Duration::from_millis(50))
        .execute(&parse_query(&query).unwrap());
    let took = started.elapsed();
    let err = answer.expect_err("50 ms is not enough").to_string();
    assert!(!err.contains("delay waves"), "{err}");
    assert!(took < Duration::from_secs(1), "stopped after {took:?}");
}

#[test]
fn waves_that_multiply_are_refused_before_they_fill_memory() {
    let (store, query) = ways_that_multiply();
    let err = QueryEngine::new()
        .execute(&query, &store)
        .expect_err("more waves than one call may hold")
        .to_string();
    assert!(err.contains("delay waves"), "{err}");
}

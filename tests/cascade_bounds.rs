//! What `algo.simulateCascade` does on a two-way line, with a horizon no
//! simulation can reach, and when it is asked to change something (#2648).

use std::sync::mpsc;
use std::time::Duration;

use samyama::graph::{EdgeId, GraphStore, NodeId, PropertyValue};
use samyama::query::executor::MutQueryExecutor;
use samyama::query::executor::RecordBatch;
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

/// The two directions of one track are a loop. A delay went round it, growing by
/// an eighth each lap, to 1e76 seconds -- and because it also moved each edge's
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
    // One hop: (600 - 15) * (1 + 0.25 * 0.5), 60 seconds later.
    assert!((number(&batch, 1, "predicted_delay_sec") - 658.125).abs() < 1e-9);
    assert_eq!(number(&batch, 1, "onset_sec"), 60.0);
    for row in 0..6 {
        let delay = number(&batch, row, "predicted_delay_sec");
        assert!((600.0..900.0).contains(&delay), "row {row}: {delay} s");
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

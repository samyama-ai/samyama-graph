//! Graph signal procedures on graphs whose nodes differ: in degree, in whether
//! they carry a signal, and in when they reported it (#2655).

use samyama::graph::{GraphStore, NodeId, PropertyValue};
use samyama::query::{QueryEngine, Value};

fn list(values: &[f64]) -> PropertyValue {
    PropertyValue::Array(values.iter().map(|&v| PropertyValue::Float(v)).collect())
}

fn timed(values: &[(i64, f64)]) -> PropertyValue {
    PropertyValue::Array(
        values
            .iter()
            .map(|&(t, v)| {
                PropertyValue::Array(vec![PropertyValue::Integer(t), PropertyValue::Float(v)])
            })
            .collect(),
    )
}

/// A hub and its leaves; `signal(i)` is node i's property, hub first.
fn star(
    leaves: usize,
    signal: impl Fn(usize) -> Option<PropertyValue>,
) -> (GraphStore, Vec<NodeId>) {
    let mut store = GraphStore::new();
    let nodes: Vec<_> = (0..=leaves).map(|_| store.create_node("Sensor")).collect();
    for (i, &id) in nodes.iter().enumerate() {
        if i > 0 {
            store.create_edge(nodes[0], id, "FEEDS").unwrap();
        }
        if let Some(value) = signal(i) {
            store.set_node_property("default", id, "kv", value).unwrap();
        }
    }
    (store, nodes)
}

/// `column` for each node, in node order; `None` for null.
fn column(store: &GraphStore, call: &str, column: &str) -> Vec<Option<f64>> {
    let query =
        format!("CALL {call} YIELD node_id, {column} RETURN node_id, {column} ORDER BY node_id");
    let batch = QueryEngine::new().execute(&query, store).unwrap();
    batch
        .records
        .iter()
        .map(|r| match r.get(column) {
            Some(Value::Property(PropertyValue::Float(f))) => Some(*f),
            Some(Value::Property(PropertyValue::Integer(i))) => Some(*i as f64),
            Some(Value::Property(PropertyValue::Null)) | Some(Value::Null) => None,
            other => panic!("{column}: {other:?}"),
        })
        .collect()
}

/// There is nothing to smooth in a flat signal. It came back as 160 on the hub
/// and 78 on the leaves.
#[test]
fn a_flat_signal_stays_flat_whatever_the_degrees() {
    let (store, _) = star(8, |_| Some(list(&[100.0, 100.0, 100.0])));
    for order in [1, 4, 16] {
        let call =
            format!("algo.gsp.filter('kv', {{chebyshevOrder: {order}, lambdaSpatial: 2.0}})");
        for value in column(&store, &call, "filtered_last") {
            let value = value.unwrap();
            assert!((value - 100.0).abs() < 1e-9, "order {order}: {value}");
        }
    }
}

/// The leaves carry no signal. They counted as readings of 0, which pulled the
/// hub's forecast to 75.
#[test]
fn a_neighbour_without_a_signal_is_not_a_reading_of_zero() {
    let (store, _) = star(8, |i| (i == 0).then(|| list(&[100.0; 20])));
    let forecast = column(&store, "algo.gsp.conformalForecast('kv')", "point_est");
    assert!((forecast[0].unwrap() - 100.0).abs() < 1e-9, "{forecast:?}");
    assert_eq!(
        forecast[1..],
        [None; 8],
        "nothing was measured, so nothing is forecast"
    );
}

/// A window longer than the series is the whole series, not a request for memory.
#[test]
fn a_huge_window_costs_no_more_than_the_series() {
    let (store, _) = star(2, |i| {
        Some(list(&[
            1.0, 2.0, 4.0, 3.0, 5.0, 4.0, 6.0, 5.0, 7.0, i as f64,
        ]))
    });
    let whole = column(
        &store,
        "algo.gsp.conformalForecast('kv', {windowSize: 10})",
        "upper_q",
    );
    let huge = column(
        &store,
        "algo.gsp.conformalForecast('kv', {windowSize: 4000000000000000000})",
        "upper_q",
    );
    assert_eq!(whole, huge);
}

/// Two sensors that agree at every moment, one of which started later.
#[test]
fn timed_readings_are_compared_at_the_same_time() {
    let (store, _) = star(1, |i| {
        let from = if i == 0 { 0 } else { 4 };
        Some(timed(
            &(from..12)
                .map(|t| (t * 1_000, t as f64 * 10.0))
                .collect::<Vec<_>>(),
        ))
    });
    for residual in column(&store, "algo.gsp.anomalies('kv')", "spectral_residual") {
        assert_eq!(residual, Some(0.0));
    }
}

/// One node with a long history makes every node's series that long.
#[test]
fn a_call_that_would_not_fit_is_refused_before_it_is_laid_out() {
    let (store, _) = star(3_000, |i| (i == 0).then(|| list(&vec![1.0; 10_000])));
    let err = QueryEngine::new()
        .execute(
            "CALL algo.gsp.filter('kv') YIELD node_id RETURN node_id",
            &store,
        )
        .expect_err("30 million readings")
        .to_string();
    assert!(err.contains("label"), "{err}");
}

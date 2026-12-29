//! What `algo.ctdg.sample` may show for a past query time, and which split
//! `algo.ctdg.verifySplit` speaks about (#2656).

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::executor::RecordBatch;
use samyama::query::{QueryEngine, Value};

fn run(store: &GraphStore, query: &str) -> Result<RecordBatch, String> {
    QueryEngine::new()
        .execute(query, store)
        .map_err(|e| e.to_string())
}

/// `a -> b` at 100 and 900, `b -> c` at 850, everything carrying a present-day value.
fn payments() -> (GraphStore, u64) {
    let mut store = GraphStore::new();
    let ids: Vec<_> = (0..3).map(|_| store.create_node("Account")).collect();
    for &id in &ids {
        store
            .set_node_property("default", id, "risk", PropertyValue::Float(0.9))
            .unwrap();
    }
    for (from, to, at) in [(0, 1, 100), (0, 1, 900), (1, 2, 850)] {
        let edge = store.create_edge(ids[from], ids[to], "PAYS").unwrap();
        store
            .set_edge_property(edge, "timestamp", PropertyValue::Integer(at))
            .unwrap();
        store
            .set_edge_property(edge, "reviewed", PropertyValue::Boolean(true))
            .unwrap();
    }
    (store, ids[0].as_u64())
}

/// `risk` is 0.9 today. Nothing says what it was at 1000, so 0.9 is not an answer.
#[test]
fn todays_value_is_not_given_for_a_past_time() {
    let (store, a) = payments();
    for (features, name) in [
        ("nodeFeatures: ['risk']", "risk"),
        ("edgeFeatures: ['reviewed']", "reviewed"),
    ] {
        let call = |more: &str| {
            format!(
                "CALL algo.ctdg.sample([[{a}, 1000]], {{{features}{more}}}) \
                 YIELD src_features, edge_features RETURN src_features, edge_features"
            )
        };
        let err = run(&store, &call("")).expect_err("no history");
        assert!(
            err.contains(name) && err.contains("staticFeatures"),
            "{err}"
        );
        // The caller may state that it never changes.
        assert!(run(&store, &call(&format!(", staticFeatures: ['{name}']"))).is_ok());
    }
}

/// A start that cannot be read was taken as the beginning of time.
#[test]
fn a_history_with_an_unreadable_start_is_an_error() {
    let (mut store, a) = payments();
    let entry = PropertyValue::Array(vec![
        PropertyValue::String("2026-01-01".to_string()),
        PropertyValue::Null,
        PropertyValue::Float(0.9),
    ]);
    store
        .set_node_property(
            "default",
            samyama::graph::NodeId::new(a),
            "feature_history",
            PropertyValue::Array(vec![entry]),
        )
        .unwrap();
    let err = run(
        &store,
        &format!("CALL algo.ctdg.sample([[{a}, 1000]]) YIELD src RETURN src"),
    )
    .expect_err("unreadable interval");
    assert!(err.contains("feature_history"), "{err}");
}

/// The payment at 850 is in the past of the one at 900.
#[test]
fn repeated_interactions_do_not_hide_recent_history() {
    let (store, a) = payments();
    let batch = run(
        &store,
        &format!("CALL algo.ctdg.sample([[{a}, 1000]], {{direction: 'out'}}) YIELD hop, t_edge_ms RETURN hop, t_edge_ms"),
    )
    .unwrap();
    assert!(batch
        .records
        .iter()
        .any(|r| { r.get("t_edge_ms") == Some(&Value::Property(PropertyValue::Integer(850))) }));
}

#[test]
fn a_seed_that_is_not_there_is_an_error() {
    let (store, _) = payments();
    let err = run(
        &store,
        "CALL algo.ctdg.sample([[999, 1000]]) YIELD src RETURN src",
    )
    .expect_err("no node 999");
    assert!(err.contains("999"), "{err}");
}

/// Asked about a split that is not there, it built one of its own and passed that.
#[test]
fn a_split_nobody_labelled_does_not_pass() {
    let (store, _) = payments();
    let err = run(
        &store,
        "CALL algo.ctdg.verifySplit({splitProperty: 'spilt'}) YIELD passed RETURN passed",
    )
    .expect_err("no such split");
    assert!(err.contains("spilt"), "{err}");
}

#[test]
fn unlabelled_interactions_are_counted_and_unknown_labels_refused() {
    let (mut store, a) = payments();
    let edges: Vec<_> = store
        .get_outgoing_edges(samyama::graph::NodeId::new(a))
        .into_iter()
        .map(|e| e.id)
        .collect();
    let query = "CALL algo.ctdg.verifySplit({splitProperty: 'split'}) \
                 YIELD train_count, unlabelled_count, boundary_leaks \
                 RETURN train_count, unlabelled_count, boundary_leaks";
    let mut label = |edge, name: &str| {
        store
            .set_edge_property(edge, "split", PropertyValue::String(name.to_string()))
            .unwrap();
        run(&store, query)
    };
    let batch = label(edges[0], "train").unwrap();
    let count = |column: &str| batch.records[0].get(column).cloned();
    assert_eq!(
        count("train_count"),
        Some(Value::Property(PropertyValue::Integer(1)))
    );
    assert_eq!(
        count("unlabelled_count"),
        Some(Value::Property(PropertyValue::Integer(2)))
    );
    let err = label(edges[1], "trian").expect_err("not a split name");
    assert!(err.contains("trian"), "{err}");
}

//! HW-03 (#1678): the committed 50-query set is the one the generator defines,
//! and every query in it runs and finds rows on the graph it is measured on.
//!
//! The graph here is the Edge-tier graph at scale 0.02 (20,000 edges), which
//! keeps every id the set names; the measured run uses scale 1.0.

#[path = "../examples/edge_tier_kg/graph.rs"]
#[allow(dead_code)]
mod graph;

use samyama::query::{BoundParams, QueryEngine};

const COMMITTED: &str = include_str!("../benches/edge_tier/queries.json");

#[test]
fn the_committed_set_is_the_generated_one() {
    assert_eq!(
        COMMITTED,
        graph::query_set_json(),
        "benches/edge_tier/queries.json is stale: \
         cargo run --example edge_tier_kg -- --queries benches/edge_tier/queries.json"
    );
}

#[test]
fn the_set_has_fifty_queries_with_distinct_ids_in_the_stated_mix() {
    let set = graph::query_set();
    assert_eq!(set.len(), 50);
    let mut ids: Vec<&str> = set.iter().map(|q| q.id.as_str()).collect();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 50, "ids are distinct");
    let count = |k: &str| set.iter().filter(|q| q.kind == k).count();
    assert_eq!(
        [count("lookup"), count("one_hop"), count("two_hop"), count("aggregate"), count("vector"), count("vector_expand")],
        [10, 10, 8, 8, 10, 4]
    );
    for q in &set {
        assert!(!q.cypher.to_uppercase().contains("CREATE") && !q.cypher.to_uppercase().contains("SET "), "{} only reads", q.id);
    }
}

#[test]
fn the_shape_totals_a_million_edges_at_full_scale() {
    let s = graph::Shape::at(1.0);
    assert_eq!(s.edges(), 1_000_000);
    assert_eq!((s.documents, s.authors, s.topics), (50_000, 20_000, 2_000));
}

#[test]
fn every_query_runs_and_finds_rows_on_the_edge_graph() {
    let store = graph::build(0.02, 1678).expect("graph");
    let shape = graph::Shape::at(0.02);
    assert_eq!(store.edge_count(), shape.edges(), "the graph has the edges its shape says");
    let engine = QueryEngine::new();
    let mut failures = Vec::new();
    for q in graph::query_set() {
        let mut params = BoundParams::new();
        for (k, v) in q.params.as_object().unwrap() {
            params.insert(k.clone(), samyama::query::bind::property_from_json(v).unwrap());
        }
        match engine.execute_with_params(&q.cypher, &store, &params) {
            Ok(batch) if batch.records.is_empty() => failures.push(format!("{}: no rows", q.id)),
            Ok(_) => {}
            Err(e) => failures.push(format!("{}: {e}", q.id)),
        }
    }
    assert!(failures.is_empty(), "{} of 50 failed:\n{}", failures.len(), failures.join("\n"));
}

#[test]
fn a_vector_query_finds_documents_of_the_topic_it_is_centred_on() {
    // A document's embedding is its first topic's centroid plus noise, so the
    // top hits near topic t's centroid are documents whose id is t mod topics.
    let store = graph::build(0.02, 1678).expect("graph");
    let topics = graph::Shape::at(0.02).topics as i64;
    let engine = QueryEngine::new();
    let mut params = BoundParams::new();
    let v: Vec<serde_json::Value> = graph::topic_centroid(13).iter().map(|x| serde_json::json!(*x as f64)).collect();
    params.insert("v".into(), samyama::query::bind::property_from_json(&serde_json::Value::Array(v)).unwrap());
    let batch = engine
        .execute_with_params(
            "CALL db.index.vector.queryNodes('Document', 'embedding', $v, 10) YIELD node RETURN node.id AS id",
            &store,
            &params,
        )
        .unwrap();
    let ids: Vec<i64> = samyama::snapshot::results::rows_json(&batch)
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids.len(), 10);
    let on_topic = ids.iter().filter(|id| *id % topics == 13).count();
    assert!(on_topic >= 9, "{on_topic} of 10 hits are topic 13's: {ids:?}");
}

//! Integration tests for typed + undirected `algo.shortestPath`, `algo.weightedPath`,
//! and `algo.pageRank` (Gitea Samyama.ai/samyama-graph#53).
//!
//! Reference numbers are verified directly against NetworkX (`nx.shortest_path_length`,
//! `nx.dijkstra_path_length`, and `nx.pagerank` on an undirected `nx.Graph`).

use std::collections::HashMap;

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::executor::Record;
use samyama::query::QueryEngine;

const TENANT: &str = "default";

fn run(store: &mut GraphStore, engine: &QueryEngine, q: &str) -> Result<Vec<Record>, String> {
    engine
        .execute_mut(q, store, TENANT)
        .map(|r| r.records)
        .map_err(|e| e.to_string())
}

fn ok(store: &mut GraphStore, engine: &QueryEngine, q: &str) -> Vec<Record> {
    run(store, engine, q).unwrap_or_else(|e| panic!("{q}: {e}"))
}

fn refused(store: &mut GraphStore, engine: &QueryEngine, q: &str) -> String {
    run(store, engine, q).expect_err(&format!("{q} should have been refused"))
}

/// Heterogeneous KG with 6 `:Customer` nodes (c0..c5) and 1 `:Branch` hub:
/// - `OWNS` stored once in canonical order: `c0 -> c1` (w=2.0), `c2 -> c3` (w=1.5)
/// - `MEMBER_OF`: `c1 -> c2` (w=3.0), reciprocal `c2 -> c1` (w=1.0), and `c3 -> c4` (w=2.5)
/// - `HOME_BRANCH` hub edges connecting `c0 -> br`, `c4 -> br`, `c5 -> br` (so an unfiltered
///   undirected shortest path from `c0` to `c4` or `c5` would shortcut in 2 hops via `br`!).
fn build_fcb_style_fixture() -> (GraphStore, QueryEngine, Vec<u64>) {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();
    let rows = ok(
        &mut store,
        &engine,
        "CREATE \
         (c0:Customer {code: 'c0'}), \
         (c1:Customer {code: 'c1'}), \
         (c2:Customer {code: 'c2'}), \
         (c3:Customer {code: 'c3'}), \
         (c4:Customer {code: 'c4'}), \
         (c5:Customer {code: 'c5'}), \
         (br:Branch {code: 'hub'}), \
         (c0)-[:OWNS {w: 2.0}]->(c1), \
         (c1)-[:MEMBER_OF {w: 3.0}]->(c2), \
         (c2)-[:MEMBER_OF {w: 1.0}]->(c1), \
         (c2)-[:OWNS {w: 1.5}]->(c3), \
         (c3)-[:MEMBER_OF {w: 2.5}]->(c4), \
         (c0)-[:HOME_BRANCH {w: 0.1}]->(br), \
         (c4)-[:HOME_BRANCH {w: 0.1}]->(br), \
         (c5)-[:HOME_BRANCH {w: 0.1}]->(br) \
         RETURN id(c0) AS i0, id(c1) AS i1, id(c2) AS i2, id(c3) AS i3, id(c4) AS i4, id(c5) AS i5",
    );
    let ids: Vec<u64> = ["i0", "i1", "i2", "i3", "i4", "i5"]
        .into_iter()
        .map(|k| match rows[0].get(k).and_then(|v| v.as_property()) {
            Some(PropertyValue::Integer(n)) => *n as u64,
            other => panic!("{k}: {other:?}"),
        })
        .collect();
    (store, engine, ids)
}

#[test]
fn typed_undirected_bfs_matches_networkx_and_excludes_hub_edges() {
    let (mut store, engine, ids) = build_fcb_style_fixture();

    // Default (`undirected: false`) walks outgoing edges only: c4 -> c0 has no directed path.
    let directed_back = ok(
        &mut store,
        &engine,
        &format!(
            "CALL algo.shortestPath({}, {}, {{label: 'Customer', edgeType: ['OWNS', 'MEMBER_OF']}}) YIELD path, cost RETURN cost",
            ids[4], ids[0]
        ),
    );
    assert!(directed_back.is_empty(), "default shortestPath must stay directed");

    // Every ordered pair on the undirected chain 0 - 1 - 2 - 3 - 4 (with 5 isolated when HOME_BRANCH is excluded)
    // matches NetworkX `nx.all_pairs_shortest_path_length(G_unw)` exactly: |i - j| for i,j in 0..=4, and no path to/from 5.
    for i in 0..6usize {
        for j in 0..6usize {
            let rows = ok(
                &mut store,
                &engine,
                &format!(
                    "CALL algo.shortestPath({}, {}, {{label: 'Customer', edgeType: ['OWNS', 'MEMBER_OF'], undirected: true}}) \
                     YIELD path, cost RETURN path, cost",
                    ids[i], ids[j]
                ),
            );
            if i == j {
                assert_eq!(rows.len(), 1);
                assert_eq!(
                    rows[0].get("cost").and_then(|v| v.as_property()),
                    Some(&PropertyValue::Float(0.0))
                );
            } else if i < 5 && j < 5 {
                let expected_hops = i.abs_diff(j) as f64;
                assert_eq!(rows.len(), 1, "pair ({i}, {j}) should be connected");
                assert_eq!(
                    rows[0].get("cost").and_then(|v| v.as_property()),
                    Some(&PropertyValue::Float(expected_hops)),
                    "pair ({i}, {j}) hop count must not shortcut through Branch hub"
                );
            } else {
                assert!(
                    rows.is_empty(),
                    "pair ({i}, {j}) is connected only via HOME_BRANCH hub and must not be reached"
                );
            }
        }
    }
}

#[test]
fn typed_undirected_weighted_path_walks_reverse_stored_edges_and_excludes_hub() {
    let (mut store, engine, ids) = build_fcb_style_fixture();

    // Reverse weighted walk from c4 -> c0 over ['OWNS', 'MEMBER_OF']:
    // c4 <-(2.5)- c3 <-(1.5)- c2 -(1.0)-> c1 <-(2.0)- c0 => total cost = 7.0 (ignoring 0.1+0.1=0.2 HOME_BRANCH shortcut!).
    let rows = ok(
        &mut store,
        &engine,
        &format!(
            "CALL algo.weightedPath({}, {}, 'w', {{label: 'Customer', edgeType: ['OWNS', 'MEMBER_OF'], undirected: true}}) \
             YIELD path, cost RETURN path, cost",
            ids[4], ids[0]
        ),
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].get("cost").and_then(|v| v.as_property()),
        Some(&PropertyValue::Float(7.0))
    );
    assert_eq!(
        rows[0].get("path").and_then(|v| v.as_property()),
        Some(&PropertyValue::Array(vec![
            PropertyValue::Integer(ids[4] as i64),
            PropertyValue::Integer(ids[3] as i64),
            PropertyValue::Integer(ids[2] as i64),
            PropertyValue::Integer(ids[1] as i64),
            PropertyValue::Integer(ids[0] as i64),
        ]))
    );
}

#[test]
fn shortest_path_and_weighted_path_refuse_unknown_config_keys() {
    let (mut store, engine, ids) = build_fcb_style_fixture();
    for q in [
        format!("CALL algo.shortestPath({}, {}, {{edgType: 'OWNS'}})", ids[0], ids[1]),
        format!("CALL algo.shortestPath({}, {}, {{direction: 'both'}})", ids[0], ids[1]),
        format!("CALL algo.weightedPath({}, {}, 'w', {{undirectd: true}})", ids[0], ids[1]),
    ] {
        let err = refused(&mut store, &engine, &q);
        assert!(err.contains("unknown config key"), "{q}: {err}");
    }
}

#[test]
fn undirected_pagerank_matches_networkx_and_is_invariant_to_edge_direction() {
    let (mut store, engine, ids) = build_fcb_style_fixture();

    // Reference from `nx.pagerank(G_unw, alpha=0.85, max_iter=200, tol=1e-12)` on the 6-node undirected graph:
    // [0.1306087641, 0.2387824718, 0.2320913146, 0.2387824718, 0.1306087641, 0.0291262136]
    let expected_unweighted = [
        0.1306087641_f64,
        0.2387824718_f64,
        0.2320913146_f64,
        0.2387824718_f64,
        0.1306087641_f64,
        0.0291262136_f64,
    ];

    let rows = ok(
        &mut store,
        &engine,
        "CALL algo.pageRank({label: 'Customer', edgeType: ['OWNS', 'MEMBER_OF'], undirected: true, iterations: 100}) \
         YIELD node, score RETURN id(node) AS id, score",
    );
    assert_eq!(rows.len(), 6);
    let mut scores_by_id = HashMap::new();
    for r in &rows {
        let id = match r.get("id").and_then(|v| v.as_property()) {
            Some(PropertyValue::Integer(n)) => *n as u64,
            other => panic!("id: {other:?}"),
        };
        let sc = match r.get("score").and_then(|v| v.as_property()) {
            Some(PropertyValue::Float(f)) => *f,
            other => panic!("score: {other:?}"),
        };
        scores_by_id.insert(id, sc);
    }

    for (idx, &nid) in ids.iter().enumerate() {
        let got = scores_by_id[&nid];
        let want = expected_unweighted[idx];
        assert!(
            (got - want).abs() < 1e-4,
            "node c{idx} (id={nid}): got {got:.8}, nx.pagerank gave {want:.8}"
        );
    }
    // Exact symmetry on the chain: score(c0) == score(c4) and score(c1) == score(c3)
    // even though c0->c1->c2->c3->c4 was stored left-to-right and (c1, c2) had a reciprocal edge!
    assert!((scores_by_id[&ids[0]] - scores_by_id[&ids[4]]).abs() < 1e-12);
    assert!((scores_by_id[&ids[1]] - scores_by_id[&ids[3]]).abs() < 1e-12);

    // Weighted projection with `max` rule on reciprocal (1,2) (`max(3.0, 1.0) = 3.0`):
    // Reference from `nx.pagerank(G_w, alpha=0.85, weight='weight')`:
    // [0.1175070407, 0.2599436091, 0.2310642546, 0.2176213345, 0.1447375475, 0.0291262136]
    let expected_weighted = [
        0.1175070407_f64,
        0.2599436091_f64,
        0.2310642546_f64,
        0.2176213345_f64,
        0.1447375475_f64,
        0.0291262136_f64,
    ];
    ok(
        &mut store,
        &engine,
        "CREATE GRAPH PROJECTION fcb_w NODES :Customer RELATIONSHIPS :OWNS|:MEMBER_OF WEIGHT w",
    );
    let w_rows = ok(
        &mut store,
        &engine,
        "CALL algo.pageRank({graph: 'fcb_w', undirected: true, iterations: 100}) \
         YIELD node, score RETURN id(node) AS id, score",
    );
    let mut w_scores = HashMap::new();
    for r in &w_rows {
        let id = match r.get("id").and_then(|v| v.as_property()) {
            Some(PropertyValue::Integer(n)) => *n as u64,
            other => panic!("id: {other:?}"),
        };
        let sc = match r.get("score").and_then(|v| v.as_property()) {
            Some(PropertyValue::Float(f)) => *f,
            other => panic!("score: {other:?}"),
        };
        w_scores.insert(id, sc);
    }
    for (idx, &nid) in ids.iter().enumerate() {
        let got = w_scores[&nid];
        let want = expected_weighted[idx];
        assert!(
            (got - want).abs() < 1e-4,
            "weighted node c{idx}: got {got:.8}, nx.pagerank gave {want:.8}"
        );
    }
}

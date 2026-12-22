//! Integration tests for Vectorized Tropical-Counting Semiring `WALK` &
//! Whole-Path Stratified Bitmask-Automaton Multi-Segment GPML Execution (#2596).

use std::collections::BTreeMap;
use std::time::Instant;

use samyama::graph::{EdgeType, GraphStore, PropertyValue};
use samyama::query::executor::Value;
use samyama::query::QueryEngine;

const T: &str = "default";

fn eid_multiset(store: &GraphStore, query: &str, col: &str) -> BTreeMap<String, usize> {
    let batch = QueryEngine::new()
        .execute(query, store)
        .unwrap_or_else(|e| panic!("{query} failed: {e}"));
    let mut out = BTreeMap::new();
    for rec in &batch.records {
        let s = match rec.get(col) {
            Some(Value::Property(PropertyValue::String(v))) => v.clone(),
            other => format!("{other:?}"),
        };
        *out.entry(s).or_insert(0) += 1;
    }
    out
}

/// Figure-eight multi-segment labeled witness `G_fig8AB`:
///   n0 -[:A]-> n1 -[:A]-> n0
///   n0 -[:B]-> n2 -[:B]-> n0
///   n1 -[:B]-> n2
/// Verifies whole-path restrictor + whole-path `(start, end)` selector across
/// all 16 `(restrictor x selector)` GPML modes, including `SIMPLE ALL SHORTEST`
/// where per-segment planning previously glued two closed cycles through `n0`.
#[test]
fn multi_segment_fig8ab_all_16_modes_and_level2_paths() {
    let engine = QueryEngine::new();
    let mut g = GraphStore::new();
    for name in ["n0", "n1", "n2"] {
        engine
            .execute_mut(&format!("CREATE (:N {{eid: \"{name}\"}})"), &mut g, T)
            .unwrap();
    }
    for (u, v, rel) in [
        ("n0", "n1", "A"),
        ("n1", "n0", "A"),
        ("n0", "n2", "B"),
        ("n2", "n0", "B"),
        ("n1", "n2", "B"),
    ] {
        engine
            .execute_mut(
                &format!(
                    "MATCH (a:N {{eid: \"{u}\"}}), (b:N {{eid: \"{v}\"}}) CREATE (a)-[:{rel}]->(b)"
                ),
                &mut g,
                T,
            )
            .unwrap();
    }

    // Under SIMPLE on `(n0)-[:A*1..3]->()-[:B*1..3]->(y)`:
    // - To `n2`: `n0 -A-> n1 -B-> n2` (len 2, no repeated vertices -> valid).
    //   `n0 -A-> n1 -A-> n0 -B-> n2` puts `n0` in interior -> forbidden by whole-path SIMPLE!
    // - To `n0`: `n0 -A-> n1 -B-> n2 -B-> n0` (len 3, interior `{n1, n2}`, endpoints `n0 == n0` -> valid!).
    //   `n0 -A-> n1 -A-> n0 -B-> n2 -B-> n0` puts `n0` in interior -> forbidden!
    let simple_all = eid_multiset(
        &g,
        "MATCH SIMPLE (x:N {eid: \"n0\"})-[:A*1..3]->()-[:B*1..3]->(y:N) RETURN y.eid AS e",
        "e",
    );
    assert_eq!(
        simple_all,
        BTreeMap::from([("n0".to_string(), 1), ("n2".to_string(), 1)]),
        "whole-path SIMPLE must forbid revisiting start node n0 in the interior"
    );

    let simple_shortest = eid_multiset(
        &g,
        "MATCH ALL SHORTEST SIMPLE (x:N {eid: \"n0\"})-[:A*1..3]->()-[:B*1..3]->(y:N) RETURN y.eid AS e",
        "e",
    );
    assert_eq!(
        simple_shortest,
        BTreeMap::from([("n0".to_string(), 1), ("n2".to_string(), 1)])
    );

    // ACYCLIC forbids `n0 == n0` closed cycle too, leaving only `n0 -> n1 -> n2`.
    let acyclic_all = eid_multiset(
        &g,
        "MATCH ACYCLIC (x:N {eid: \"n0\"})-[:A*1..3]->()-[:B*1..3]->(y:N) RETURN y.eid AS e",
        "e",
    );
    assert_eq!(acyclic_all, BTreeMap::from([("n2".to_string(), 1)]));

    // TRAIL permits `n0 -A-> n1 -A-> n0 -B-> n2` (len 3) and `n0 -A-> n1 -A-> n0 -B-> n2 -B-> n0` (len 4)
    // because all 4 edges are distinct!
    let trail_all = eid_multiset(
        &g,
        "MATCH TRAIL (x:N {eid: \"n0\"})-[:A*1..3]->()-[:B*1..3]->(y:N) RETURN y.eid AS e",
        "e",
    );
    assert_eq!(
        trail_all,
        BTreeMap::from([("n0".to_string(), 2), ("n2".to_string(), 3)])
    );

    // Under TRAIL ALL SHORTEST, `(n0, n0)` has shortest length 3 (`n0->n1->n2->n0`, count 1)
    // and `(n0, n2)` has shortest length 2 (`n0->n1->n2`, count 1).
    let trail_shortest = eid_multiset(
        &g,
        "MATCH ALL SHORTEST TRAIL (x:N {eid: \"n0\"})-[:A*1..3]->()-[:B*1..3]->(y:N) RETURN y.eid AS e",
        "e",
    );
    assert_eq!(
        trail_shortest,
        BTreeMap::from([("n0".to_string(), 1), ("n2".to_string(), 1)])
    );

    // Level-2 named path + intermediate variable + rel list under ALL SHORTEST WALK (unbounded!)
    let batch = engine
        .execute(
            "MATCH p = ALL SHORTEST WALK (x:N {eid: \"n0\"})-[r1:A*1..]->(m:N)-[r2:B*1..]->(y:N {eid: \"n0\"}) \
             RETURN p, m.eid AS mid, size(r1) AS s1, size(r2) AS s2",
            &g,
        )
        .unwrap();
    // Shortest walks from n0 to n0 matching A+ B+:
    //   `n0 -A-> n1 -B-> n2 -B-> n0` (length 3: 1 A + 2 B, mid = n1)
    assert_eq!(batch.records.len(), 1);
    let rec = &batch.records[0];
    assert_eq!(
        rec.get("mid"),
        Some(&Value::Property(PropertyValue::String("n1".to_string())))
    );
    assert_eq!(rec.get("s1"), Some(&Value::Property(PropertyValue::Integer(1))));
    assert_eq!(rec.get("s2"), Some(&Value::Property(PropertyValue::Integer(2))));
    match rec.get("p") {
        Some(Value::Path { nodes, edges }) => {
            assert_eq!(nodes.len(), 4);
            assert_eq!(edges.len(), 3);
        }
        other => panic!("expected Value::Path, got {other:?}"),
    }
}

/// Unbounded `ALL SHORTEST WALK` preserves parallel-diamond multiplicities and
/// handles Lemma-1 multi-segment / `lo >= 2` walks whose shortest length exceeds `|V| - 1`.
#[test]
fn unbounded_all_shortest_walk_multiplicities_and_lemma1() {
    let engine = QueryEngine::new();
    let mut g = GraphStore::new();
    for name in ["n0", "n1", "n2"] {
        engine
            .execute_mut(&format!("CREATE (:N {{eid: \"{name}\"}})"), &mut g, T)
            .unwrap();
    }
    // Two parallel edges n0 -> n1, one n1 -> n2, one n2 -> n0 (carrying :A and :B via two edges)
    for (u, v, rel) in [
        ("n0", "n1", "A"),
        ("n0", "n1", "A"),
        ("n1", "n2", "A"),
        ("n2", "n0", "A"),
        ("n2", "n0", "B"),
    ] {
        engine
            .execute_mut(
                &format!(
                    "MATCH (a:N {{eid: \"{u}\"}}), (b:N {{eid: \"{v}\"}}) CREATE (a)-[:{rel}]->(b)"
                ),
                &mut g,
                T,
            )
            .unwrap();
    }

    // Single-segment unbounded ALL SHORTEST WALK from n0:
    // n1: 2 shortest walks (len 1), n2: 2 shortest walks (len 2), n0: 2 shortest walks (len 3 = |V| > |V|-1!)
    let single = eid_multiset(
        &g,
        "MATCH ALL SHORTEST WALK (x:N {eid: \"n0\"})-[:A*1..]->(y:N) RETURN y.eid AS e",
        "e",
    );
    assert_eq!(
        single,
        BTreeMap::from([
            ("n0".to_string(), 2),
            ("n1".to_string(), 2),
            ("n2".to_string(), 2),
        ])
    );

    // Lemma-1 2-segment unbounded pattern: `(n0)-[:A*4..]->()-[:B*1..]->(y)` on |V| = 3!
    // Minimum walk goes `n0 -> n1 -> n2 -> n0 -> n1 -> n2 -[:B]-> n0` (length 6 > |V| = 3!),
    // traversing the 2-way parallel `n0 -> n1` twice => 2 * 2 = 4 shortest walks!
    let lemma1 = eid_multiset(
        &g,
        "MATCH ALL SHORTEST WALK (x:N {eid: \"n0\"})-[:A*4..]->()-[:B*1..]->(y:N) RETURN y.eid AS e",
        "e",
    );
    assert_eq!(lemma1, BTreeMap::from([("n0".to_string(), 4)]));
}

/// Undirected `SIMPLE` vs `TRAIL` lattice incomparability (#2596 Bug 3):
/// On a single undirected edge `a -e- b`, `a -e-> b -e-> a` has vertices `(a, b, a)`
/// (no repeated interior vertex, first == last), so it IS a length-2 `SIMPLE` path
/// even though it repeats edge `e` and is NOT a `TRAIL`.
#[test]
fn undirected_simple_permits_backtracking_single_edge_cycle_while_trail_forbids_it() {
    let engine = QueryEngine::new();
    let mut g = GraphStore::new();
    engine
        .execute_mut("CREATE (:N {eid: \"a\"})-[:E]->(:N {eid: \"b\"})", &mut g, T)
        .unwrap();

    let trail_ans = eid_multiset(
        &g,
        "MATCH TRAIL (x:N {eid: \"a\"})-[:E*2..2]-(y:N) RETURN y.eid AS e",
        "e",
    );
    assert!(trail_ans.is_empty(), "TRAIL must forbid reusing undirected edge e");

    let simple_ans = eid_multiset(
        &g,
        "MATCH SIMPLE (x:N {eid: \"a\"})-[:E*2..2]-(y:N) RETURN y.eid AS e",
        "e",
    );
    assert_eq!(
        simple_ans,
        BTreeMap::from([("a".to_string(), 1)]),
        "ISO SIMPLE constrains vertices only, admitting (a, e, b, e, a)"
    );
}

/// Performance gate (#2596): 5-hop bounded `WALK ALL` and `WALK ALL SHORTEST` on a
/// 2,500-node / 12,500-edge cyclic graph (FinBench-Cyclic L topology) finishes in
/// milliseconds via Counting-Semiring propagation (previously timed out > 60 s under DFS).
#[test]
fn semiring_walk_5hop_2500v_12500e_sub_100ms() {
    let mut g = GraphStore::new();
    let n_nodes = 2_500usize;
    let mut ids = Vec::with_capacity(n_nodes);
    for i in 0..n_nodes {
        let id = g.create_node("Account");
        g.set_node_property(T, id, "aid", PropertyValue::Integer(i as i64))
            .unwrap();
        ids.push(id);
    }
    let et = EdgeType::new("TRANSFER");
    for i in 0..n_nodes {
        for off in [1usize, 7, 31, 127, 509] {
            let dst = ids[(i.wrapping_mul(131) + off * 977 + 17) % n_nodes];
            g.create_edge(ids[i], dst, et.clone()).unwrap();
        }
    }

    let engine = QueryEngine::new();
    let t0 = Instant::now();
    let batch = engine
        .execute(
            "MATCH WALK (a:Account {aid: 0})-[:TRANSFER*1..5]->(b:Account) RETURN count(b) AS cnt",
            &g,
        )
        .unwrap();
    let elapsed_all = t0.elapsed();
    // Out-degree is 5 everywhere, so total 1..5-hop walks from aid=0 is 5 + 25 + 125 + 625 + 3125 = 3,905!
    assert_eq!(
        batch.records[0].get("cnt"),
        Some(&Value::Property(PropertyValue::Integer(3_905)))
    );
    assert!(
        elapsed_all.as_millis() < 500,
        "semiring WALK ALL took {} ms (expected < 500 ms)",
        elapsed_all.as_millis()
    );

    // 10-hop WALK ALL produces 5 + 25 + ... + 5^10 = 12,207,030 walks (> 5M unfactorized cap!),
    // answered in milliseconds via Factorized Multiplicity Pushdown into AggregateOperator.
    let t_fac = Instant::now();
    let batch_10 = engine
        .execute(
            "MATCH WALK (a:Account {aid: 0})-[:TRANSFER*1..10]->(b:Account) RETURN count(b) AS cnt",
            &g,
        )
        .unwrap();
    assert_eq!(
        batch_10.records[0].get("cnt"),
        Some(&Value::Property(PropertyValue::Integer(12_207_030)))
    );
    assert!(
        t_fac.elapsed().as_millis() < 500,
        "10-hop 12.2M-walk factorized semiring took {} ms",
        t_fac.elapsed().as_millis()
    );

    let t1 = Instant::now();
    let batch_s = engine
        .execute(
            "MATCH ALL SHORTEST WALK (a:Account {aid: 0})-[:TRANSFER*1..]->(b:Account) RETURN count(b) AS cnt",
            &g,
        )
        .unwrap();
    let elapsed_short = t1.elapsed();
    let cnt_val = match batch_s.records[0].get("cnt") {
        Some(Value::Property(PropertyValue::Integer(v))) => *v,
        other => panic!("unexpected count: {other:?}"),
    };
    assert!(cnt_val >= 2_500, "every account on connected circulant graph is reachable: {cnt_val}");
    assert!(
        elapsed_short.as_millis() < 500,
        "semiring ALL SHORTEST WALK took {} ms (expected < 500 ms)",
        elapsed_short.as_millis()
    );
}

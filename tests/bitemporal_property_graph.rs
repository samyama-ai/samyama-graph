//! End-to-end integration & benchmark tests for Issue #2653 (`NDS-03` H2/H3 & `EVAL-08`):
//! - Native 2D Bi-Temporal (`Valid Time x System Time`) query syntax & planner:
//!   * `MATCH (p:Person)-[r:WORKS_AT]->(c:Company) AS OF VALID datetime(...)`
//!   * `MATCH (p)-[r:WORKS_AT]->(c) AS OF VALID $t_world SYSTEM $t_belief`
//!   * `MATCH (p)-[r:WORKS_AT]->(c) VALID BETWEEN $t1 AND $t2`
//!   * `EXPLAIN` plan inspection proving `BiTemporalIndexScan` with zero `NodeScan`!
//! - Declarative `EXCLUSIVE TEMPORAL` & `EXCLUSIVE TEMPORAL STRICT` rules:
//!   * Atomic contradiction superseding closing prior active intervals in valid & system time
//!     and preserving pre-correction agent beliefs in the 2D Bi-Temporal Historical Column.
//!   * Strict audit mode rejecting overlapping temporal intervals cleanly.
//! - `EVAL-08` `CALL eval.checkConsistency` suite covering `temporal_impossibility`,
//!   `cycle_in_causal_precedence`, and `mutually_exclusive_intervals`.
//! - Performance benchmark proving `>= 10x` speedup over property-predicate Cypher scans on
//!   evolving historical graphs.

use std::collections::HashMap;
use std::time::Instant;

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::executor::record::Value;
use samyama::query::QueryEngine;

fn rec_str(v: Option<&Value>) -> String {
    match v {
        Some(Value::Property(PropertyValue::String(s))) => s.clone(),
        other => panic!("expected string Value, got {other:?}"),
    }
}

#[test]
fn explain_uses_bitemporal_index_scan_without_full_label_node_scan() {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();

    engine
        .execute_mut(
            "CREATE (p:Person {name: 'Alice'})-[:WORKS_AT {valid_from: datetime('2025-01-01T00:00:00Z'), valid_to: datetime('2026-01-01T00:00:00Z')}]->(c:Company {name: 'Acme'})",
            &mut store,
            "default",
        )
        .unwrap();

    for q in [
        "EXPLAIN MATCH (p:Person)-[r:WORKS_AT]->(c:Company) AS OF VALID datetime('2025-09-15T00:00:00Z') RETURN c.name",
        "EXPLAIN MATCH (p:Person)-[r:WORKS_AT]->(c:Company) AS OF VALID datetime('2025-09-15T00:00:00Z') SYSTEM datetime('2025-10-01T00:00:00Z') RETURN c.name",
        "EXPLAIN MATCH (p:Person) VALID BETWEEN datetime('2025-01-01T00:00:00Z') AND datetime('2025-06-01T00:00:00Z') RETURN p.name",
    ] {
        let plan_res = engine.execute(q, &store).unwrap();
        let plan_txt: String = plan_res
            .records
            .iter()
            .filter_map(|r| {
                r.values()
                    .next()
                    .and_then(|v| match v {
                        Value::Property(PropertyValue::String(s)) => Some(s.as_str()),
                        _ => None,
                    })
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            plan_txt.contains("BiTemporalIndexScan"),
            "EXPLAIN must use BiTemporalIndexScan for `{q}`, got:\n{plan_txt}"
        );
        assert!(
            !plan_txt.contains("NodeScan"),
            "EXPLAIN must NOT fall back to full-label NodeScan for `{q}`, got:\n{plan_txt}"
        );
    }
}

#[test]
fn exclusive_temporal_superseding_reconstructs_agent_belief_vs_world_time_and_strict_mode_rejects() {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();

    // 1. Declare functional temporal exclusivity on (:Person)-[:PRIMARY_EMPLOYER]->(:Company):
    engine
        .execute_mut(
            "EXCLUSIVE TEMPORAL ON (:Person)-[:PRIMARY_EMPLOYER]->(:Company)",
            &mut store,
            "default",
        )
        .unwrap();

    // 2. At system time t_tx = 1000, agent believes Alice joined Acme at valid_from = 100 (open-ended):
    engine
        .execute_mut(
            "CREATE (p:Person {name: 'Alice'}), (c1:Company {name: 'Acme'}), (c2:Company {name: 'Globex'}), \
             (p)-[:PRIMARY_EMPLOYER {valid_from: 100, system_from: 1000}]->(c1)",
            &mut store,
            "default",
        )
        .unwrap();

    // 3. At system time t_tx = 2000, agent learns Alice actually moved to Globex at valid_from = 500!
    //    `EXCLUSIVE TEMPORAL` atomically closes Acme's valid_to <- 500 (at system_from = 2000) AND
    //    retains the superseded belief `([100, inf), [1000, 2000))` in the 2D Historical Column!
    engine
        .execute_mut(
            "MATCH (p:Person {name: 'Alice'}), (c2:Company {name: 'Globex'}) \
             CREATE (p)-[:PRIMARY_EMPLOYER {valid_from: 500, system_from: 2000}]->(c2)",
            &mut store,
            "default",
        )
        .unwrap();

    // Query A: What does our agent CURRENTLY believe was Alice's employer at valid time 600? -> Globex!
    let curr_600 = engine
        .execute(
            "MATCH (p:Person)-[r:PRIMARY_EMPLOYER]->(c:Company) AS OF VALID 600 RETURN c.name AS employer",
            &store,
        )
        .unwrap();
    assert_eq!(curr_600.records.len(), 1);
    assert_eq!(rec_str(curr_600.records[0].get("employer")), "Globex");

    // Query B: What did our agent believe AT SYSTEM TIME 1500 (before the t_tx=2000 update!)
    //          was Alice's employer at valid time 600? -> Acme! (Parameterized `$t_world` / `$t_belief`)
    let mut params = HashMap::new();
    params.insert("t_world".to_string(), PropertyValue::Integer(600));
    params.insert("t_belief".to_string(), PropertyValue::Integer(1500));
    let past_belief_600 = engine
        .execute_with_params(
            "MATCH (p:Person)-[r:PRIMARY_EMPLOYER]->(c:Company) AS OF VALID $t_world SYSTEM $t_belief RETURN c.name AS employer",
            &store,
            &params,
        )
        .unwrap();
    assert_eq!(past_belief_600.records.len(), 1);
    assert_eq!(
        rec_str(past_belief_600.records[0].get("employer")),
        "Acme",
        "at SYSTEM 1500 (< 2000), agent still believed Acme held open-ended from valid=100!"
    );

    // Query C: At SYSTEM TIME 2500 (after superseding), what was valid at 300 vs 600?
    let sys2500_v300 = engine
        .execute(
            "MATCH (p:Person)-[r:PRIMARY_EMPLOYER]->(c:Company) AS OF VALID 300 SYSTEM 2500 RETURN c.name AS employer",
            &store,
        )
        .unwrap();
    assert_eq!(sys2500_v300.records.len(), 1);
    assert_eq!(rec_str(sys2500_v300.records[0].get("employer")), "Acme");

    // Query D: Window overlap `VALID BETWEEN 200 AND 700` returns BOTH Acme ([100, 500)) and Globex ([500, inf))!
    let win = engine
        .execute(
            "MATCH (p:Person)-[r:PRIMARY_EMPLOYER]->(c:Company) VALID BETWEEN 200 AND 700 RETURN c.name AS employer ORDER BY employer",
            &store,
        )
        .unwrap();
    let names: Vec<String> = win
        .records
        .iter()
        .map(|r| rec_str(r.get("employer")))
        .collect();
    assert_eq!(names, vec!["Acme".to_string(), "Globex".to_string()]);

    // 4. `EXCLUSIVE TEMPORAL STRICT` rejects overlapping assertions without leaving dangling edges!
    engine
        .execute_mut(
            "EXCLUSIVE TEMPORAL STRICT ON (:Person)-[:SECURITY_CLEARANCE]->(:Level)",
            &mut store,
            "default",
        )
        .unwrap();
    engine
        .execute_mut(
            "MATCH (p:Person {name: 'Alice'}) \
             CREATE (l1:Level {code: 'L1'}), (l2:Level {code: 'L2'}), \
             (p)-[:SECURITY_CLEARANCE {valid_from: 100, valid_to: 400}]->(l1)",
            &mut store,
            "default",
        )
        .unwrap();
    let conflict = engine.execute_mut(
        "MATCH (p:Person {name: 'Alice'}), (l2:Level {code: 'L2'}) \
         CREATE (p)-[:SECURITY_CLEARANCE {valid_from: 250, valid_to: 600}]->(l2)",
        &mut store,
        "default",
    );
    assert!(
        conflict.is_err(),
        "EXCLUSIVE TEMPORAL STRICT must reject overlapping valid-time intervals"
    );
    let clearances = engine
        .execute(
            "MATCH (p:Person)-[r:SECURITY_CLEARANCE]->(l:Level) RETURN l.code AS code",
            &store,
        )
        .unwrap();
    assert_eq!(
        clearances.records.len(),
        1,
        "rejected overlapping edge must be cleanly rolled back"
    );
}

#[test]
fn eval08_consistency_suite_catches_temporal_impossibility_causal_cycles_and_overlapping_intervals() {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();

    // Seed three EVAL-08 temporal anomalies:
    // 1. `temporal_impossibility` on node properties (`valid_to < valid_from`) AND on a causal edge
    //    where effect starts BEFORE cause (`e1.valid_from = 500 -> e2.valid_from = 200`).
    // 2. `cycle_in_causal_precedence` (`e2 -[:CAUSES]-> e3 -[:CAUSES]-> e2`).
    // 3. `mutually_exclusive_intervals` (two overlapping `:PRIMARY_ROLE` edges without rule auto-supersede).
    engine
        .execute_mut(
            "CREATE \
             (bad:Event {valid_from: 900, valid_to: 300}), \
             (e1:Event {valid_from: 500}), \
             (e2:Event {valid_from: 200}), \
             (e3:Event {valid_from: 600}), \
             (e1)-[:CAUSES]->(e2), \
             (e2)-[:CAUSES]->(e3), \
             (e3)-[:CAUSES]->(e2), \
             (u:Person {name: 'Bob'}), (r1:Role {id: 1}), (r2:Role {id: 2}), \
             (u)-[:PRIMARY_ROLE {valid_from: 100, valid_to: 500}]->(r1), \
             (u)-[:PRIMARY_ROLE {valid_from: 300, valid_to: 800}]->(r2)",
            &mut store,
            "default",
        )
        .unwrap();

    let res = engine
        .execute(
            "CALL eval.checkConsistency({\
                temporal: [['valid_from', 'valid_to']], \
                causalPrecedence: ['CAUSES'], \
                exclusiveTemporal: ['PRIMARY_ROLE']\
             }) YIELD class, violation",
            &store,
        )
        .unwrap();
    let classes: Vec<String> = res
        .records
        .iter()
        .map(|r| rec_str(r.get("class")))
        .collect();
    assert!(
        classes.contains(&"temporal_impossibility".to_string()),
        "missing temporal_impossibility in {classes:?}"
    );
    assert!(
        classes.contains(&"cycle_in_causal_precedence".to_string()),
        "missing cycle_in_causal_precedence in {classes:?}"
    );
    assert!(
        classes.contains(&"mutually_exclusive_intervals".to_string()),
        "missing mutually_exclusive_intervals in {classes:?}"
    );
}

#[test]
fn bitemporal_index_scan_achieves_over_10x_speedup_vs_property_predicate_scan() {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();

    // Build an evolving graph of 100,000 non-overlapping / lightly-overlapping historical
    // employment intervals (`valid_from = i * 100`, `valid_to = i * 100 + 150`) so any
    // point-in-time query matches ~2 intervals out of 100,000!
    let n_companies = 64usize;
    let mut companies = Vec::with_capacity(n_companies);
    for i in 0..n_companies {
        let c = store.create_node("Company");
        store
            .set_node_property("default", c, "cid", PropertyValue::Integer(i as i64))
            .unwrap();
        companies.push(c);
    }
    let person = store.create_node("Person");
    store
        .set_node_property("default", person, "name", PropertyValue::String("Chronos".into()))
        .unwrap();

    let n_edges = 100_000usize;
    for i in 0..n_edges {
        let c = companies[i % n_companies];
        let eid = store.create_edge(person, c, "HIST_FACT").unwrap();
        let vf = (i as i64) * 100;
        let vt = vf + 150;
        store.set_edge_property_sparse(eid, "valid_from", PropertyValue::Integer(vf));
        store.set_edge_property_sparse(eid, "valid_to", PropertyValue::Integer(vt));
    }

    // Warm up the lazy epoch-cached 2D Centered Interval-Tree once
    let warmup = engine
        .execute(
            "MATCH (p:Person)-[r:HIST_FACT]->(c:Company) AS OF VALID 500025 RETURN count(r) AS cnt",
            &store,
        )
        .unwrap();
    assert!(!warmup.records.is_empty());

    let probes = [125_050i64, 1_500_050, 3_750_050, 6_200_050, 8_900_050, 9_500_050];

    let t_idx_start = Instant::now();
    let mut idx_counts = Vec::with_capacity(probes.len());
    for &t in &probes {
        let q = format!(
            "MATCH (p:Person)-[r:HIST_FACT]->(c:Company) AS OF VALID {t} RETURN count(r) AS cnt"
        );
        let r = engine.execute(&q, &store).unwrap();
        idx_counts.push(r.records[0].get("cnt").cloned());
    }
    let idx_us = t_idx_start.elapsed().as_secs_f64() * 1e6 / (probes.len() as f64);

    let t_scan_start = Instant::now();
    let mut scan_counts = Vec::with_capacity(probes.len());
    for &t in &probes {
        let q = format!(
            "MATCH (p:Person)-[r:HIST_FACT]->(c:Company) \
             WHERE r.valid_from <= {t} AND r.valid_to > {t} RETURN count(r) AS cnt"
        );
        let r = engine.execute(&q, &store).unwrap();
        scan_counts.push(r.records[0].get("cnt").cloned());
    }
    let scan_us = t_scan_start.elapsed().as_secs_f64() * 1e6 / (probes.len() as f64);

    assert_eq!(
        idx_counts, scan_counts,
        "2D Bi-Temporal Interval Tree must return exact set/count parity with property scan"
    );
    let speedup = scan_us / idx_us.max(0.1);
    eprintln!(
        "[#2653 100k-edge Bi-Temporal AS OF] index={:.1} us/query scan={:.1} us/query speedup={:.1}x",
        idx_us, scan_us, speedup
    );
    assert!(
        speedup >= 10.0,
        "expected >= 10x bi-temporal index speedup over property scan, got {speedup:.2}x (index={idx_us:.1}us, scan={scan_us:.1}us)"
    );
}

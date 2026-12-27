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

// ---------------------------------------------------------------------------
// `AS OF <time>` answers what the written-out predicate answers, wherever the
// bound comes from and whichever plan the rest of the query leads to.

fn write(engine: &QueryEngine, s: &mut GraphStore, q: &str) {
    engine.execute_mut(q, s, "default").unwrap_or_else(|e| panic!("{q}: {e}"));
}

/// Every row as text, sorted.
fn rows(engine: &QueryEngine, s: &GraphStore, q: &str) -> Vec<String> {
    let batch = engine.execute(q, s).unwrap_or_else(|e| panic!("{q}: {e}"));
    let mut out: Vec<String> = batch
        .records
        .iter()
        .map(|r| batch.columns.iter().map(|c| format!("{:?};", r.get(c))).collect())
        .collect();
    out.sort();
    out
}

fn periods() -> (GraphStore, QueryEngine) {
    let (mut s, engine) = (GraphStore::new(), QueryEngine::new());
    write(
        &engine,
        &mut s,
        "CREATE (a:E {id: 1, valid_from: 0, valid_to: 10}), (b:E {id: 2, valid_from: 10}), \
                (c:E {id: 3, valid_to: 5}), (d:E {id: 4}), (h:E {id: 5, valid_from: 0, valid_to: 5.5}), \
                (:D {id: 6, valid_from: '2024-01-01', valid_to: '2024-07-01'}), \
                (:D {id: 7, valid_from: '2024-07-01'}), \
                (a)-[:R {id: 10, valid_from: 3}]->(d), (b)-[:R {id: 11}]->(d), \
                (a)-[:R {id: 12, valid_to: 3}]->(c)",
    );
    (s, engine)
}

#[test]
fn as_of_answers_the_written_out_predicate_on_every_plan() {
    let (s, engine) = periods();
    let holds = |v: &str, at: &str| {
        format!("({v}.valid_from IS NULL OR {v}.valid_from <= {at}) AND ({v}.valid_to IS NULL OR {v}.valid_to > {at})")
    };
    for (pattern, names, before) in [
        ("(n:E)", vec!["n"], ""),
        ("(n:D)", vec!["n"], ""),
        ("(n)", vec!["n"], ""),
        ("(n:E)-[r:R]->(m:E)", vec!["n", "r", "m"], ""),
        ("(n:E)-[:R]->(m:E)", vec!["n", "m"], ""),
        ("(n:E)", vec!["n"], "UNWIND [2, 7, 20] AS t "),
        ("(n:E)", vec!["n"], "MATCH (x:E {id: 2}) WITH x.valid_from AS t "),
    ] {
        let bounds: &[&str] =
            if before.is_empty() { &["2", "5", "5.2", "10", "'2024-03-01'", "null"] } else { &["t"] };
        for at in bounds {
            let written = names.iter().map(|v| holds(v, at)).collect::<Vec<_>>().join(" AND ");
            for ret in ["n.id AS id", "count(n) AS c", "count(*) AS c", "n.id AS id, count(*) AS c"] {
                let as_of = format!("{before}MATCH {pattern} AS OF {at} RETURN {ret}");
                let plain = format!("{before}MATCH {pattern} WHERE {written} RETURN {ret}");
                assert_eq!(rows(&engine, &s, &as_of), rows(&engine, &s, &plain), "{as_of}");
            }
        }
    }
    // `valid` and `system` were ordinary variable names, and still are.
    for name in ["valid", "system"] {
        for at in [name.to_string(), format!("{name} - 5"), format!("{name}.x")] {
            let list = if at.ends_with(".x") { "[{x: 7}]" } else { "[7]" };
            let q = |cond: &str| format!("UNWIND {list} AS {name} MATCH (n:E) {cond} RETURN n.id AS id");
            assert_eq!(
                rows(&engine, &s, &q(&format!("AS OF {at}"))),
                rows(&engine, &s, &q(&format!("WHERE {}", holds("n", &at)))),
                "AS OF {at}"
            );
        }
    }
}

/// The new forms mean the same whether or not the index can answer them.
#[test]
fn bitemporal_forms_agree_with_and_without_the_index() {
    let (mut s, engine) = (GraphStore::new(), QueryEngine::new());
    write(&engine, &mut s, "EXCLUSIVE TEMPORAL ON (:P)-[:AT]->(:C)");
    write(&engine, &mut s, "CREATE (:P {name: 'x'}), (a:C {name: 'A'}), (b:C {name: 'B'}), (r:Reg {name: 'eu'}), (a)-[:IN]->(r), (b)-[:IN]->(r)");
    for (c, vf, sf) in [("A", 100, 1000), ("B", 500, 2000)] {
        write(&engine, &mut s, &format!("MATCH (p:P), (c:C {{name: '{c}'}}) CREATE (p)-[:AT {{valid_from: {vf}, system_from: {sf}}}]->(c)"));
    }
    for (clause, want) in [
        ("AS OF VALID 600", vec!["B"]),
        ("AS OF VALID 300", vec!["A"]),
        ("AS OF VALID 600 SYSTEM 1500", vec!["A"]),
        ("AS OF VALID 600 SYSTEM 2500", vec!["B"]),
        ("AS OF SYSTEM 1500", vec!["A"]),
        ("VALID BETWEEN 200 AND 700", vec!["A", "B"]),
        ("VALID BETWEEN 700 AND 200", vec![]),
        ("VALID BETWEEN 600 AND 700 SYSTEM 1500", vec!["A"]),
    ] {
        let want: Vec<String> = want
            .iter()
            .map(|n| format!("{:?};", Some(Value::Property(PropertyValue::String(n.to_string())))))
            .collect();
        for q in [
            format!("MATCH (p:P)-[r:AT]->(c:C) {clause} RETURN c.name AS n"),
            format!("MATCH (p:P)-[r:AT]->(c:C)-[i:IN]->(g:Reg) {clause} RETURN c.name AS n"),
            format!("MATCH (p:P) MATCH (p)-[r:AT]->(c:C) {clause} RETURN c.name AS n"),
            format!("MATCH (p:P) OPTIONAL MATCH (p)-[r:AT]->(c:C) {clause} WITH c WHERE c IS NOT NULL RETURN c.name AS n"),
        ] {
            assert_eq!(rows(&engine, &s, &q), want, "{q}");
        }
    }
    // A bound from a row, which no index can be asked for ahead of time.
    let q = "UNWIND [1500, 2500] AS t MATCH (p:P)-[r:AT]->(c:C) AS OF VALID 600 SYSTEM t RETURN t, c.name AS n";
    assert_eq!(rows(&engine, &s, q).len(), 2);
}

/// `(target, valid_from, valid_to)` of what is believed now.
fn believed(engine: &QueryEngine, s: &GraphStore) -> Vec<String> {
    let q = "MATCH (:P)-[r:AT]->(c:C) WHERE r.system_to IS NULL \
             RETURN c.name + ' ' + coalesce(toString(r.valid_from), '-') + ' ' + coalesce(toString(r.valid_to), '-') AS x";
    let batch = engine.execute(q, s).unwrap();
    let mut v: Vec<String> = batch.records.iter().map(|r| rec_str(r.get("x"))).collect();
    v.sort();
    v
}

fn ruled(mode: &str) -> (GraphStore, QueryEngine) {
    let (mut s, engine) = (GraphStore::new(), QueryEngine::new());
    write(&engine, &mut s, &format!("EXCLUSIVE TEMPORAL {mode} ON (:P)-[:AT]->(:C)"));
    write(&engine, &mut s, "CREATE (p:P), (:C {name: 'A'}), (:C {name: 'B'}), (p)-[:AT {valid_from: 100, valid_to: 900}]->(:C {name: 'Z'})");
    (s, engine)
}

/// The rule judges the interval a statement leaves behind, not the ones it
/// passes through, and closes only the part that is contradicted.
#[test]
fn a_superseding_write_keeps_what_it_does_not_contradict() {
    let pc = "MATCH (p:P), (c:C {name: 'A'})";
    for (statement, want) in [
        (format!("{pc} CREATE (p)-[:AT {{valid_from: 300}}]->(c)"), vec!["A 300 -", "Z 100 300"]),
        (format!("{pc} CREATE (p)-[:AT {{valid_from: 300, valid_to: 400}}]->(c)"), vec!["A 300 400", "Z 100 300", "Z 400 900"]),
        (format!("{pc} CREATE (p)-[:AT {{valid_from: 50, valid_to: 400}}]->(c)"), vec!["A 50 400", "Z 400 900"]),
        (format!("{pc} CREATE (p)-[:AT {{valid_from: 50}}]->(c)"), vec!["A 50 -"]),
        (format!("{pc} CREATE (p)-[r:AT]->(c) SET r.valid_from = 900, r.valid_to = 950"), vec!["A 900 950", "Z 100 900"]),
        (format!("{pc} CREATE (p)-[r:AT]->(c) SET r.valid_to = 400, r.valid_from = 300"), vec!["A 300 400", "Z 100 300", "Z 400 900"]),
        (format!("{pc} CREATE (p)-[r:AT]->(c) SET r += {{valid_from: 900}}"), vec!["A 900 -", "Z 100 900"]),
        (format!("{pc} MERGE (p)-[r:AT {{valid_from: 300}}]->(c)"), vec!["A 300 -", "Z 100 300"]),
        (format!("{pc} MERGE (p)-[r:AT]->(c) ON CREATE SET r.valid_from = 300"), vec!["A 300 -", "Z 100 300"]),
    ] {
        let (mut s, engine) = ruled("");
        write(&engine, &mut s, &statement);
        assert_eq!(believed(&engine, &s), want, "{statement}");
    }
}

/// A correction to an existing relationship keeps what was believed before it.
#[test]
fn a_corrected_relationship_keeps_its_earlier_belief() {
    let (mut s, engine) = ruled("");
    write(&engine, &mut s, "MATCH (:P)-[r:AT]->(:C) SET r.system_from = 1000");
    write(&engine, &mut s, "MATCH (:P)-[r:AT]->(:C) SET r.valid_from = 500, r.system_from = 2000");
    let at = |sys: i64| {
        rows(&engine, &s, &format!("MATCH (:P)-[r:AT]->(c:C) AS OF VALID 200 SYSTEM {sys} RETURN c.name AS n")).len()
    };
    assert_eq!((at(1500), at(2500)), (1, 0));
}

#[test]
fn a_strict_rule_refuses_the_statement_and_changes_nothing() {
    let (mut s, engine) = ruled("STRICT");
    write(&engine, &mut s, "MATCH (p:P), (c:C {name: 'A'}) CREATE (p)-[:AT {valid_from: 900}]->(c)");
    let before = believed(&engine, &s);
    for q in [
        "MATCH (:P)-[r:AT]->(:C {name: 'A'}) SET r.valid_from = 500",
        "MATCH (:P)-[r:AT]->(:C {name: 'A'}) REMOVE r.valid_from",
        "MATCH (p:P), (c:C {name: 'B'}) CREATE (p)-[:AT {valid_from: 850, valid_to: 860}]->(c)",
        "MATCH (p:P), (c:C {name: 'B'}) MERGE (p)-[:AT]->(c)",
    ] {
        let err = engine.execute_mut(q, &mut s, "default").expect_err(q).to_string();
        assert!(err.contains("TemporalExclusivityViolation"), "{q}: {err}");
        assert_eq!(believed(&engine, &s), before, "{q}");
    }
}

/// What was superseded belongs to its relationship and its transaction.
#[test]
fn superseded_beliefs_go_with_a_rollback_a_delete_and_a_clear() {
    let (mut s, engine) = ruled("");
    let supersede = "MATCH (p:P), (c:C {name: 'A'}) CREATE (p)-[:AT {valid_from: 300, system_from: 2000}]->(c)";
    write(&engine, &mut s, "MATCH (:P)-[r:AT]->(:C) SET r.system_from = 1000");
    let past = "MATCH (p:P)-[r:AT]->(c:C) AS OF VALID 600 SYSTEM 1500 RETURN c.name AS n";
    let held = rows(&engine, &s, past);
    assert_eq!(held.len(), 1);

    s.begin_session_transaction().unwrap();
    write(&engine, &mut s, supersede);
    s.rollback_session_transaction().unwrap();
    assert_eq!(s.bitemporal.history_len(), 0, "ROLLBACK left a belief nobody held");

    write(&engine, &mut s, supersede);
    assert_eq!(rows(&engine, &s, past), held);
    s.begin_session_transaction().unwrap();
    write(&engine, &mut s, "MATCH (:P)-[r:AT]->(:C {name: 'Z'}) DELETE r");
    s.rollback_session_transaction().unwrap();
    assert_eq!(rows(&engine, &s, past), held, "ROLLBACK of a delete lost the belief");

    write(&engine, &mut s, "MATCH (:P)-[r:AT]->(:C {name: 'Z'}) DELETE r");
    write(&engine, &mut s, "MATCH (p:P), (c:C {name: 'B'}) CREATE (p)-[:AT {valid_from: 1, valid_to: 2, system_from: 5000}]->(c)");
    assert!(rows(&engine, &s, past).is_empty(), "the id was reused and so was its past");

    s.clear();
    assert!(!s.bitemporal.has_exclusive_rules(), "clear() kept a rule");
    assert_eq!(s.bitemporal.history_len(), 0);
}

/// Rules and superseded beliefs are held in memory only, so a store whose
/// writes are being persisted must not accept one it would forget.
#[test]
fn a_persistent_store_refuses_a_rule_it_would_lose() {
    let (mut s, engine) = (GraphStore::new(), QueryEngine::new());
    s.enable_write_log();
    let err = engine
        .execute_mut("EXCLUSIVE TEMPORAL ON (:P)-[:AT]->(:C)", &mut s, "default")
        .expect_err("accepted")
        .to_string();
    assert!(err.contains("in memory only"), "{err}");
    assert!(!s.bitemporal.has_exclusive_rules());
}

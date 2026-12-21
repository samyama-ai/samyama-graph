//! `eval.verifyClaim`: support, contradiction or unknown, with the evidence
//! path and a confidence, deterministically (EVAL-07, #1731).
//!
//! Every verdict is tested beside the graph that should give another one: the
//! claim supported, then the same claim with its relationship gone, which
//! must read `unknown` and not `contradiction`. A check that answered
//! `support` to everything, or `unknown` to everything, fails one half.

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::executor::{Record, Value};
use samyama::query::QueryEngine;

fn store(create: &str) -> GraphStore {
    let mut store = GraphStore::new();
    QueryEngine::new()
        .execute_mut(create, &mut store, "default")
        .expect("fixture");
    store
}

/// Through the read-only path: verifying a claim never writes.
fn rows(store: &GraphStore, query: &str) -> Vec<Record> {
    QueryEngine::new()
        .execute(query, store)
        .unwrap_or_else(|e| panic!("`{query}`: {e}"))
        .records
}

fn refused(store: &GraphStore, query: &str) -> String {
    match QueryEngine::new().execute(query, store) {
        Ok(r) => panic!(
            "`{query}` returned {} rows; it should be refused",
            r.records.len()
        ),
        Err(e) => e.to_string(),
    }
}

fn text(r: &Record, column: &str) -> String {
    match r.get(column) {
        Some(Value::Property(PropertyValue::String(s))) => s.clone(),
        other => panic!("{column}: {other:?}"),
    }
}

fn float(r: &Record, column: &str) -> f64 {
    match r.get(column) {
        Some(Value::Property(PropertyValue::Float(f))) => *f,
        other => panic!("{column}: {other:?}"),
    }
}

fn names(r: &Record, column: &str) -> Option<Vec<String>> {
    match r.get(column) {
        Some(Value::Property(PropertyValue::Null)) => None,
        Some(Value::Property(PropertyValue::Array(a))) => Some(
            a.iter()
                .map(|v| match v {
                    PropertyValue::String(s) => s.clone(),
                    other => format!("{other:?}"),
                })
                .collect(),
        ),
        other => panic!("{column}: {other:?}"),
    }
}

/// `(verdict, confidence, reason)` and the names along `evidence` and
/// `counterEvidence`, for one claim.
struct Row {
    verdict: String,
    confidence: f64,
    reason: String,
    evidence: Option<Vec<String>>,
    counter: Option<Vec<String>>,
}

fn verify(store: &GraphStore, args: &str) -> Row {
    let q = format!(
        "CALL eval.verifyClaim({args}) \
         YIELD verdict, confidence, reason, evidence, counterEvidence \
         RETURN verdict, confidence, reason, \
                CASE WHEN evidence IS NULL THEN null ELSE [n IN nodes(evidence) | n.name] END AS ev, \
                CASE WHEN counterEvidence IS NULL THEN null ELSE [n IN nodes(counterEvidence) | n.name] END AS ce"
    );
    let rs = rows(store, &q);
    assert_eq!(rs.len(), 1, "`{q}`");
    let r = &rs[0];
    Row {
        verdict: text(r, "verdict"),
        confidence: float(r, "confidence"),
        reason: text(r, "reason"),
        evidence: names(r, "ev"),
        counter: names(r, "ce"),
    }
}

const ALICE_ACME: &str = "{subject: {label: 'Person', name: 'Alice'}, predicate: 'WORKS_AT', \
                          object: {label: 'Company', name: 'Acme'}}";

fn people() -> &'static str {
    "CREATE (a:Person {name: 'Alice', born: 1990}), (b:Person {name: 'Bob'}), \
            (acme:Company {name: 'Acme'}), (beta:Company {name: 'Beta'})"
}

// --- support, and the same claim with nothing behind it ---------------------------

#[test]
fn a_relationship_the_graph_holds_is_supported_with_its_path() {
    let g = store(&format!("{}, (a)-[:WORKS_AT]->(acme)", people()));
    let r = verify(&g, ALICE_ACME);
    assert_eq!(r.verdict, "support", "{}", r.reason);
    assert_eq!(r.confidence, 1.0);
    assert_eq!(r.evidence, Some(vec!["Alice".into(), "Acme".into()]));
    assert_eq!(r.counter, None);
}

#[test]
fn a_relationship_the_graph_does_not_hold_is_unknown_not_contradicted() {
    let g = store(people());
    let r = verify(&g, ALICE_ACME);
    assert_eq!(r.verdict, "unknown", "{}", r.reason);
    assert_eq!(r.confidence, 0.0);
    assert_eq!(r.evidence, None);
    assert!(r.reason.contains("no `:WORKS_AT` path"), "{}", r.reason);
}

#[test]
fn the_direction_of_the_relationship_counts() {
    let g = store(&format!("{}, (acme)-[:WORKS_AT]->(a)", people()));
    assert_eq!(verify(&g, ALICE_ACME).verdict, "unknown");
}

// --- contradiction: only what the caller says contradicts -------------------------

#[test]
fn a_functional_predicate_to_another_object_contradicts() {
    let g = store(&format!("{}, (a)-[:WORKS_AT]->(beta)", people()));
    let r = verify(&g, &format!("{ALICE_ACME}, {{functional: true}}"));
    assert_eq!(r.verdict, "contradiction", "{}", r.reason);
    assert_eq!(r.confidence, 1.0);
    assert_eq!(r.evidence, Some(vec!["Alice".into(), "Beta".into()]));
    assert!(r.reason.contains("has one object"), "{}", r.reason);

    // Without the rule, working at Beta says nothing about Acme.
    assert_eq!(verify(&g, ALICE_ACME).verdict, "unknown");
}

#[test]
fn a_denying_relationship_contradicts() {
    let g = store(&format!("{}, (a)-[:NOT_WORKS_AT]->(acme)", people()));
    let r = verify(
        &g,
        &format!("{ALICE_ACME}, {{contradictedBy: ['NOT_WORKS_AT']}}"),
    );
    assert_eq!(r.verdict, "contradiction", "{}", r.reason);
    assert!(r.reason.contains("denies `:WORKS_AT`"), "{}", r.reason);

    // A denial of someone else is not a denial of this claim.
    let g = store(&format!("{}, (b)-[:NOT_WORKS_AT]->(acme)", people()));
    let r = verify(
        &g,
        &format!("{ALICE_ACME}, {{contradictedBy: ['NOT_WORKS_AT']}}"),
    );
    assert_eq!(r.verdict, "unknown", "{}", r.reason);
}

// --- confidence ---------------------------------------------------------------------

#[test]
fn a_path_is_believed_as_far_as_its_relationships_are() {
    let g = store(&format!(
        "{}, (a)-[:WORKS_AT {{confidence: 0.8}}]->(acme)",
        people()
    ));
    let r = verify(&g, ALICE_ACME);
    assert_eq!(r.verdict, "support");
    assert!((r.confidence - 0.8).abs() < 1e-12, "{}", r.confidence);

    let g = store(&format!("{}, (a)-[:WORKS_AT {{p: 0.5}}]->(acme)", people()));
    let r = verify(&g, &format!("{ALICE_ACME}, {{confidenceProperty: 'p'}}"));
    assert!((r.confidence - 0.5).abs() < 1e-12, "{}", r.confidence);
}

#[test]
fn evidence_both_ways_is_weighed() {
    // 0.9 for, 0.5 against: holds 0.9 x 0.5 = 0.45, fails 0.5 x 0.1 = 0.05.
    let g = store(&format!(
        "{}, (a)-[:WORKS_AT {{confidence: 0.9}}]->(acme), \
             (a)-[:WORKS_AT {{confidence: 0.5}}]->(beta)",
        people()
    ));
    let r = verify(&g, &format!("{ALICE_ACME}, {{functional: true}}"));
    assert_eq!(r.verdict, "support", "{}", r.reason);
    assert!((r.confidence - 0.45).abs() < 1e-12, "{}", r.confidence);
    assert_eq!(r.evidence, Some(vec!["Alice".into(), "Acme".into()]));
    assert_eq!(r.counter, Some(vec!["Alice".into(), "Beta".into()]));

    // The other way round, the same weights contradict it.
    let g = store(&format!(
        "{}, (a)-[:WORKS_AT {{confidence: 0.5}}]->(acme), \
             (a)-[:WORKS_AT {{confidence: 0.9}}]->(beta)",
        people()
    ));
    let r = verify(&g, &format!("{ALICE_ACME}, {{functional: true}}"));
    assert_eq!(r.verdict, "contradiction", "{}", r.reason);
    assert!((r.confidence - 0.45).abs() < 1e-12, "{}", r.confidence);
    assert_eq!(r.counter, Some(vec!["Alice".into(), "Acme".into()]));
}

#[test]
fn evidence_both_ways_at_the_same_weight_is_unknown() {
    let g = store(&format!(
        "{}, (a)-[:WORKS_AT]->(acme), (a)-[:WORKS_AT]->(beta)",
        people()
    ));
    let r = verify(&g, &format!("{ALICE_ACME}, {{functional: true}}"));
    assert_eq!(r.verdict, "unknown", "{}", r.reason);
    assert_eq!(r.confidence, 0.0);
    assert!(r.reason.contains("same weight"), "{}", r.reason);
    // Both sides are still shown.
    assert!(r.evidence.is_some() && r.counter.is_some());
}

#[test]
fn a_confidence_that_is_not_one_is_refused_by_name() {
    let g = store(&format!(
        "{}, (a)-[:WORKS_AT {{confidence: 'high'}}]->(acme)",
        people()
    ));
    let e = refused(
        &g,
        &format!("CALL eval.verifyClaim({ALICE_ACME}) YIELD verdict RETURN verdict"),
    );
    assert!(e.contains("a confidence is a number from 0 to 1"), "{e}");
    let g = store(&format!(
        "{}, (a)-[:WORKS_AT {{confidence: 1.5}}]->(acme)",
        people()
    ));
    let e = refused(
        &g,
        &format!("CALL eval.verifyClaim({ALICE_ACME}) YIELD verdict RETURN verdict"),
    );
    assert!(e.contains("1.5"), "{e}");
}

// --- transitive predicates -------------------------------------------------------------

const PART_OF: &str = "CREATE (w:Part {name: 'wheel'}), (c:Part {name: 'car'}), (f:Part {name: 'fleet'}), \
                       (w)-[:PART_OF {confidence: 0.9}]->(c), (c)-[:PART_OF {confidence: 0.5}]->(f)";
const WHEEL_FLEET: &str =
    "{subject: {name: 'wheel'}, predicate: 'PART_OF', object: {name: 'fleet'}}";

#[test]
fn a_longer_path_supports_only_within_max_hops() {
    let g = store(PART_OF);
    assert_eq!(verify(&g, WHEEL_FLEET).verdict, "unknown");
    let r = verify(&g, &format!("{WHEEL_FLEET}, {{maxHops: 2}}"));
    assert_eq!(r.verdict, "support", "{}", r.reason);
    assert!((r.confidence - 0.45).abs() < 1e-12, "{}", r.confidence);
    assert_eq!(
        r.evidence,
        Some(vec!["wheel".into(), "car".into(), "fleet".into()])
    );
    assert!(r.reason.contains("2 relationships"), "{}", r.reason);
}

#[test]
fn the_most_believed_path_wins_over_the_shortest() {
    let g = store(
        "CREATE (a:N {name: 'a'}), (b:N {name: 'b'}), (c:N {name: 'c'}), \
                (a)-[:R {confidence: 0.3}]->(c), (a)-[:R]->(b), (b)-[:R {confidence: 0.9}]->(c)",
    );
    let r = verify(
        &g,
        "{subject: {name: 'a'}, predicate: 'R', object: {name: 'c'}}, {maxHops: 3}",
    );
    assert!((r.confidence - 0.9).abs() < 1e-12, "{}", r.confidence);
    assert_eq!(r.evidence, Some(vec!["a".into(), "b".into(), "c".into()]));
}

#[test]
fn among_equally_believed_paths_the_shorter_then_the_first_created_wins() {
    let g = store(
        "CREATE (a:N {name: 'a'}), (b:N {name: 'b'}), (x:N {name: 'x'}), (c:N {name: 'c'}), \
                (a)-[:R]->(b), (b)-[:R]->(c), (a)-[:R]->(x), (x)-[:R]->(c), (a)-[:R]->(c)",
    );
    let claim = "{subject: {name: 'a'}, predicate: 'R', object: {name: 'c'}}, {maxHops: 3}";
    let r = verify(&g, claim);
    assert_eq!(r.evidence, Some(vec!["a".into(), "c".into()]));

    let g = store(
        "CREATE (a:N {name: 'a'}), (b:N {name: 'b'}), (x:N {name: 'x'}), (c:N {name: 'c'}), \
                (a)-[:R]->(b), (b)-[:R]->(c), (a)-[:R]->(x), (x)-[:R]->(c)",
    );
    let first = verify(&g, claim);
    assert_eq!(
        first.evidence,
        Some(vec!["a".into(), "b".into(), "c".into()])
    );
    // And again, the same.
    for _ in 0..5 {
        let again = verify(&g, claim);
        assert_eq!(again.evidence, first.evidence);
        assert_eq!(again.reason, first.reason);
        assert_eq!(again.confidence, first.confidence);
    }
}

#[test]
fn a_cycle_is_not_walked() {
    let g = store(
        "CREATE (a:N {name: 'a'}), (b:N {name: 'b'}), (c:N {name: 'c'}), \
                (a)-[:R]->(b), (b)-[:R]->(a)",
    );
    let r = verify(
        &g,
        "{subject: {name: 'a'}, predicate: 'R', object: {name: 'c'}}, {maxHops: 10}",
    );
    assert_eq!(r.verdict, "unknown");
}

#[test]
fn a_claim_about_a_node_and_itself_needs_a_loop() {
    let g = store("CREATE (a:N {name: 'a'}), (b:N {name: 'b'}), (a)-[:R]->(b), (b)-[:R]->(a)");
    let claim = "{subject: {name: 'a'}, predicate: 'R', object: {name: 'a'}}, {maxHops: 2}";
    assert_eq!(verify(&g, claim).verdict, "unknown");
    let g = store("CREATE (a:N {name: 'a'}), (a)-[:R]->(a)");
    assert_eq!(verify(&g, claim).verdict, "support");
}

// --- property claims ---------------------------------------------------------------------

#[test]
fn a_property_claim_is_supported_contradicted_or_unknown() {
    let g = store(people());
    let claim = |v: &str| {
        format!("{{subject: {{label: 'Person', name: 'Alice'}}, property: 'born', value: {v}}}")
    };

    let r = verify(&g, &claim("1990"));
    assert_eq!(
        (r.verdict.as_str(), r.confidence),
        ("support", 1.0),
        "{}",
        r.reason
    );
    assert_eq!(r.evidence, Some(vec!["Alice".into()]));
    // Compared as `=` compares: 1990.0 is 1990.
    assert_eq!(verify(&g, &claim("1990.0")).verdict, "support");

    let r = verify(&g, &claim("1985"));
    assert_eq!(r.verdict, "contradiction", "{}", r.reason);
    assert!(r.reason.contains("`born` = 1990, not 1985"), "{}", r.reason);

    // A string and a number cannot be compared, so the claim is not decided.
    let r = verify(&g, &claim("'1990'"));
    assert_eq!(r.verdict, "unknown", "{}", r.reason);

    // Bob has no `born`: open-world, so unknown.
    let r = verify(
        &g,
        "{subject: {name: 'Bob'}, property: 'born', value: 1990}",
    );
    assert_eq!(r.verdict, "unknown", "{}", r.reason);
    assert!(r.reason.contains("has no `born`"), "{}", r.reason);
}

// --- which node a claim is about -----------------------------------------------------------

#[test]
fn a_claim_that_names_no_node_or_several_is_unknown() {
    let g = store(&format!("{}, (a)-[:WORKS_AT]->(acme)", people()));
    let r = verify(
        &g,
        "{subject: {name: 'Zed'}, predicate: 'WORKS_AT', object: {name: 'Acme'}}",
    );
    assert_eq!(r.verdict, "unknown");
    assert!(
        r.reason
            .contains("no node matches the subject ({name: 'Zed'})"),
        "{}",
        r.reason
    );

    let r = verify(
        &g,
        "{subject: {name: 'Alice'}, predicate: 'WORKS_AT', object: {label: 'Company', name: 'Zeta'}}",
    );
    assert_eq!(r.verdict, "unknown");
    assert!(
        r.reason
            .contains("no node matches the object (:Company {name: 'Zeta'})"),
        "{}",
        r.reason
    );
}

#[test]
fn an_ambiguous_subject_is_unknown() {
    let g = store(
        "CREATE (a1:Person {name: 'Al'}), (a2:Person {name: 'Al'}), (c:Company {name: 'Acme'}), \
                (a1)-[:WORKS_AT]->(c)",
    );
    let r = verify(
        &g,
        "{subject: {name: 'Al'}, predicate: 'WORKS_AT', object: {name: 'Acme'}}",
    );
    assert_eq!(r.verdict, "unknown");
    assert!(r.reason.contains("matches 2 nodes"), "{}", r.reason);
}

#[test]
fn a_label_narrows_the_node() {
    let g = store(
        "CREATE (p:Person {name: 'Acme'}), (c:Company {name: 'Acme'}), (a:Person {name: 'Alice'}), \
                (a)-[:WORKS_AT]->(c)",
    );
    assert_eq!(
        verify(
            &g,
            "{subject: {name: 'Alice'}, predicate: 'WORKS_AT', object: {name: 'Acme'}}"
        )
        .verdict,
        "unknown"
    );
    assert_eq!(
        verify(
            &g,
            "{subject: {name: 'Alice'}, predicate: 'WORKS_AT', object: {label: 'Company', name: 'Acme'}}"
        )
        .verdict,
        "support"
    );
}

// --- many claims at once ------------------------------------------------------------------

#[test]
fn a_list_of_claims_gives_one_row_each_in_order() {
    let g = store(&format!("{}, (a)-[:WORKS_AT]->(acme)", people()));
    let rs = rows(
        &g,
        "CALL eval.verifyClaim([\
           {subject: {name: 'Alice'}, predicate: 'WORKS_AT', object: {name: 'Acme'}}, \
           {subject: {name: 'Alice'}, predicate: 'WORKS_AT', object: {name: 'Beta'}}, \
           {subject: {name: 'Alice'}, property: 'born', value: 2000}\
         ], {functional: true}) YIELD claim, verdict RETURN claim.object.name AS o, verdict",
    );
    let got: Vec<(Option<String>, String)> = rs
        .iter()
        .map(|r| {
            let o = match r.get("o") {
                Some(Value::Property(PropertyValue::String(s))) => Some(s.clone()),
                _ => None,
            };
            (o, text(r, "verdict"))
        })
        .collect();
    assert_eq!(
        got,
        vec![
            (Some("Acme".into()), "support".into()),
            (Some("Beta".into()), "contradiction".into()),
            (None, "contradiction".into()),
        ]
    );
}

#[test]
fn every_column_is_yielded_without_yield() {
    let g = store(&format!("{}, (a)-[:WORKS_AT]->(acme)", people()));
    let rs = rows(&g, &format!("CALL eval.verifyClaim({ALICE_ACME})"));
    assert_eq!(rs.len(), 1);
    for c in [
        "claim",
        "verdict",
        "confidence",
        "evidence",
        "counterEvidence",
        "reason",
    ] {
        assert!(rs[0].get(c).is_some(), "no `{c}`");
    }
}

// --- refusals ------------------------------------------------------------------------------

#[test]
fn malformed_claims_and_options_are_refused_with_the_fix() {
    let g = store(people());
    let call = |args: &str| {
        refused(
            &g,
            &format!("CALL eval.verifyClaim({args}) YIELD verdict RETURN verdict"),
        )
    };

    let e = call("{subject: {name: 'Alice'}, predicat: 'WORKS_AT', object: {name: 'Acme'}}");
    assert!(
        e.contains("no `predicat`") && e.contains("Did you mean `predicate`?"),
        "{e}"
    );

    let e = call("{subject: {name: 'Alice'}, predicate: 'WORKS_AT'}");
    assert!(e.contains("one of a pair is missing"), "{e}");

    let e = call("{subject: {name: 'Alice'}, predicate: 'WORKS_AT', object: {name: 'Acme'}, property: 'born', value: 1}");
    assert!(e.contains("not both"), "{e}");

    let e = call("{predicate: 'WORKS_AT', object: {name: 'Acme'}}");
    assert!(e.contains("needs a `subject`"), "{e}");

    let e = call("{subject: {label: 'Person'}, property: 'born', value: 1}");
    assert!(e.contains("at least one property"), "{e}");

    let e = call("{subject: 'Alice', property: 'born', value: 1}");
    assert!(e.contains("takes a map naming one node"), "{e}");

    let e = call(&format!("{ALICE_ACME}, {{maxHops: 11}}"));
    assert!(e.contains("from 1 to 10"), "{e}");

    let e = call(&format!("{ALICE_ACME}, {{functionl: true}}"));
    assert!(e.contains("Did you mean `functional`?"), "{e}");

    let e = call(&format!("{ALICE_ACME}, {{contradictedBy: 'NOT_WORKS_AT'}}"));
    assert!(e.contains("takes a list of relationship types"), "{e}");

    let e = call("");
    assert!(e.contains("takes a claim"), "{e}");

    let e = refused(
        &g,
        &format!("CALL eval.verifyClaim({ALICE_ACME}) YIELD verdit RETURN verdit"),
    );
    assert!(e.contains("there is no `verdit`"), "{e}");
}

#[test]
fn a_misspelt_name_is_pointed_at_the_procedure() {
    let g = store(people());
    let e = refused(&g, &format!("CALL eval.verifyClam({ALICE_ACME})"));
    assert!(e.contains("eval.verifyClaim"), "{e}");
}

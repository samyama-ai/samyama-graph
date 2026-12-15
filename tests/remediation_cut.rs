//! `algo.or.remediationCut` (OPT-06, #2213): the cheapest fixes that leave no
//! attack path from the entry points to the crown jewels.

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::executor::Value;
use samyama::query::QueryEngine;
use std::collections::HashMap;

/// An attack graph:
///
/// ```text
/// internet -> web (fix 4) -> app (fix 10) -> db (crown jewel, fix 50)
/// internet -> vpn (fix 30) -> app
///             web -> db  (close 2)
/// ```
///
/// Every link costs 20 to close unless said otherwise.
fn attack_graph() -> (GraphStore, HashMap<&'static str, i64>) {
    let mut g = GraphStore::new();
    let engine = QueryEngine::new();
    engine
        .execute_mut(
            "CREATE (i:Asset {name: 'internet'}), \
                    (w:Asset {name: 'web', fix_hours: 4}), \
                    (v:Asset {name: 'vpn', fix_hours: 30}), \
                    (a:Asset {name: 'app', fix_hours: 10}), \
                    (d:Asset {name: 'db', fix_hours: 50}), \
                    (i)-[:REACHES {close_hours: 20}]->(w), \
                    (i)-[:REACHES {close_hours: 20}]->(v), \
                    (w)-[:REACHES {close_hours: 20}]->(a), \
                    (v)-[:REACHES {close_hours: 20}]->(a), \
                    (a)-[:REACHES {close_hours: 20}]->(d), \
                    (w)-[:REACHES {close_hours: 2}]->(d)",
            &mut g,
            "default",
        )
        .unwrap();
    let ids = engine
        .execute("MATCH (n:Asset) RETURN n.name AS name, id(n) AS id", &g)
        .unwrap()
        .records
        .iter()
        .map(|r| {
            let name = match r.get("name") {
                Some(Value::Property(PropertyValue::String(s))) => s.clone(),
                other => panic!("{other:?}"),
            };
            let id = match r.get("id") {
                Some(Value::Property(PropertyValue::Integer(i))) => *i,
                other => panic!("{other:?}"),
            };
            (Box::leak(name.into_boxed_str()) as &'static str, id)
        })
        .collect();
    (g, ids)
}

fn row(g: &GraphStore, q: &str) -> HashMap<String, Value> {
    let batch = QueryEngine::new().execute(q, g).unwrap_or_else(|e| panic!("{q}: {e}"));
    assert_eq!(batch.records.len(), 1, "always one row");
    batch.columns.iter().map(|c| (c.clone(), batch.records[0].get(c).cloned().unwrap())).collect()
}

fn ints(v: &Value) -> Vec<i64> {
    match v {
        Value::Property(PropertyValue::Array(xs)) => xs
            .iter()
            .map(|x| match x {
                PropertyValue::Integer(i) => *i,
                other => panic!("{other:?}"),
            })
            .collect(),
        other => panic!("expected a list, got {other:?}"),
    }
}

fn float(v: &Value) -> f64 {
    match v {
        Value::Property(PropertyValue::Float(f)) => *f,
        other => panic!("expected a float, got {other:?}"),
    }
}

#[test]
fn fixes_the_cheapest_set_of_assets_that_protects_the_crown_jewel() {
    let (g, id) = attack_graph();
    let r = row(
        &g,
        &format!(
            "CALL algo.or.remediationCut([{}], [{}], {{nodeCost: 'fix_hours', edgeCost: 'close_hours'}}) \
             YIELD nodes, relationships, cost, objective, feasible, gap, iterations \
             RETURN nodes, relationships, cost, objective, feasible, gap, iterations",
            id["internet"], id["db"]
        ),
    );
    // Fix app (10) and close web->db (2): 12. Every path runs through app
    // except web->db. Cheaper than fixing web and app (14), web and vpn (34)
    // or the db itself (50).
    assert_eq!(ints(&r["nodes"]), vec![id["app"]]);
    let web_db = QueryEngine::new()
        .execute("MATCH (:Asset {name: 'web'})-[r]->(:Asset {name: 'db'}) RETURN id(r) AS r", &g)
        .unwrap();
    let web_db = match web_db.records[0].get("r") {
        Some(Value::Property(PropertyValue::Integer(i))) => *i,
        other => panic!("{other:?}"),
    };
    assert_eq!(ints(&r["relationships"]), vec![web_db]);
    assert_eq!(float(&r["cost"]), 12.0);
    assert_eq!(float(&r["objective"]), 12.0);
    assert_eq!(r["feasible"], Value::Property(PropertyValue::Boolean(true)));
    assert_eq!(float(&r["gap"]), 0.0);
    assert!(matches!(r["iterations"], Value::Property(PropertyValue::Integer(n)) if n > 0));
}

#[test]
fn only_links_can_be_closed_when_only_edge_cost_is_given() {
    let (g, id) = attack_graph();
    let r = row(
        &g,
        &format!(
            "CALL algo.or.remediationCut([{}], [{}], {{edgeCost: 'close_hours'}}) YIELD relationships, cost \
             RETURN relationships, cost",
            id["internet"], id["db"]
        ),
    );
    // Close a->d (20) and w->d (2): 22, cheaper than both links out of the
    // internet (40).
    assert_eq!(float(&r["cost"]), 22.0);
    assert_eq!(ints(&r["relationships"]).len(), 2);
}

#[test]
fn several_entry_points_and_targets_are_separated_at_once() {
    let (g, id) = attack_graph();
    let r = row(
        &g,
        &format!(
            "CALL algo.or.remediationCut([{}, {}], [{}, {}], {{nodeCost: 'fix_hours'}}) YIELD nodes, cost \
             RETURN nodes, cost",
            id["web"], id["vpn"], id["app"], id["db"]
        ),
    );
    // An entry point can be cut itself: web (4) + app (10) = 14 beats both
    // entry points (34) and both targets (60).
    let mut want = vec![id["web"], id["app"]];
    want.sort();
    assert_eq!(ints(&r["nodes"]), want);
    assert_eq!(float(&r["cost"]), 14.0);
}

#[test]
fn nothing_cuttable_is_infeasible_not_an_error() {
    let (g, id) = attack_graph();
    // Only `internet` and links carry no `missing` property: nothing has a cost.
    let r = row(
        &g,
        &format!(
            "CALL algo.or.remediationCut([{}], [{}], {{nodeCost: 'missing'}}) YIELD nodes, cost, feasible, objective \
             RETURN nodes, cost, feasible, objective",
            id["internet"], id["db"]
        ),
    );
    assert_eq!(r["feasible"], Value::Property(PropertyValue::Boolean(false)));
    assert_eq!(r["cost"], Value::Property(PropertyValue::Null));
    assert_eq!(r["nodes"], Value::Property(PropertyValue::Null));
    assert_eq!(r["objective"], Value::Property(PropertyValue::Null));
}

#[test]
fn bad_calls_say_what_is_wrong() {
    let (g, id) = attack_graph();
    let engine = QueryEngine::new();
    let err = |q: String| engine.execute(&q, &g).expect_err(&q).to_string();
    let (i, d) = (id["internet"], id["db"]);
    assert!(err(format!("CALL algo.or.remediationCut([{i}], [{d}], {{}}) YIELD cost RETURN cost"))
        .contains("nodeCost"));
    assert!(err(format!("CALL algo.or.remediationCut([{i}], [{d}], {{nodeCost: 'x', bogus: 1}}) YIELD cost RETURN cost"))
        .contains("bogus"));
    assert!(err(format!("CALL algo.or.remediationCut([{i}], [99999], {{nodeCost: 'fix_hours'}}) YIELD cost RETURN cost"))
        .contains("99999"));
    assert!(err(format!("CALL algo.or.remediationCut(['web'], [{d}], {{nodeCost: 'fix_hours'}}) YIELD cost RETURN cost"))
        .contains("node id"));
    assert!(err(format!("CALL algo.or.remediationCut([{i}], [{d}], {{nodeCost: 'name'}}) YIELD cost RETURN cost"))
        .contains("must be a number"));
}

#[test]
fn a_single_id_is_taken_as_a_list_of_one() {
    let (g, id) = attack_graph();
    let r = row(
        &g,
        &format!(
            "CALL algo.or.remediationCut({}, {}, {{nodeCost: 'fix_hours'}}) YIELD cost RETURN cost",
            id["internet"], id["db"]
        ),
    );
    assert_eq!(float(&r["cost"]), 14.0);
}

#[test]
fn sources_targets_and_config_can_be_parameters() {
    let (g, id) = attack_graph();
    let mut params = HashMap::new();
    params.insert(
        "entry".to_string(),
        PropertyValue::Array(vec![PropertyValue::Integer(id["internet"])]),
    );
    params.insert(
        "jewels".to_string(),
        PropertyValue::Array(vec![PropertyValue::Integer(id["db"])]),
    );
    let mut config = HashMap::new();
    config.insert("nodeCost".to_string(), PropertyValue::String("fix_hours".into()));
    config.insert("edgeCost".to_string(), PropertyValue::String("close_hours".into()));
    params.insert("config".to_string(), PropertyValue::Map(Box::new(config)));
    let batch = QueryEngine::new()
        .execute_with_params(
            "CALL algo.or.remediationCut($entry, $jewels, $config) YIELD cost RETURN cost",
            &g,
            &params,
        )
        .unwrap();
    assert_eq!(float(batch.records[0].get("cost").unwrap()), 12.0);
}

//! The four sources loaded together resolve to one set of entities (INT-13).
//!
//! `fixtures/shop/` is a two-service namespace described four ways: its
//! Kubernetes objects, OTLP traces of `frontend` calling `cart`, Prometheus
//! samples and an Alertmanager webhook. The point of one ETL rather than four
//! is that the pod `cart-7d-x1` is the same node in all of them.

use samyama_observability::graph::{entity_key, ObsGraph, Value};
use samyama_observability::{load_dir, sniff, Kind, Report};
use std::path::Path;

fn shop() -> (ObsGraph, Report) {
    load_dir(&Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/shop"))
}

fn edges_from<'a>(g: &'a ObsGraph, from: &str, kind: &str) -> Vec<&'a str> {
    g.edges
        .iter()
        .filter(|e| e.from == from && e.kind == kind)
        .map(|e| e.to.as_str())
        .collect()
}

fn edges_to<'a>(g: &'a ObsGraph, to: &str, kind: &str) -> Vec<&'a str> {
    g.edges
        .iter()
        .filter(|e| e.to == to && e.kind == kind)
        .map(|e| e.from.as_str())
        .collect()
}

#[test]
fn the_cart_pod_is_one_node_seen_by_all_four_sources() {
    let (g, _) = shop();
    let pod = entity_key("Pod", "shop", "cart-7d-x1");
    assert_eq!(
        g.nodes.keys().filter(|k| k.contains("cart-7d-x1")).count(),
        1
    );
    // Kubernetes: its owner chain and its node.
    assert_eq!(
        edges_from(&g, &pod, "OWNED_BY"),
        [entity_key("ReplicaSet", "shop", "cart-7d")]
    );
    assert_eq!(
        edges_from(&g, &pod, "SCHEDULED_ON"),
        [entity_key("Node", "", "node-a")]
    );
    // Traces: the cart service ran in it.
    assert_eq!(
        edges_to(&g, &pod, "HAS_INSTANCE"),
        [entity_key("Service", "shop", "cart")]
    );
    // Metrics: one CPU sample is about it.
    assert_eq!(edges_to(&g, &pod, "ABOUT").len(), 1);
    // Alerts: CartLatencyHigh fired on it.
    let fired = edges_to(&g, &pod, "FIRED_ON");
    assert_eq!(fired.len(), 1);
    assert_eq!(
        g.nodes[fired[0]].props["name"],
        Value::from("CartLatencyHigh")
    );
}

#[test]
fn the_service_from_the_manifest_and_from_the_traces_is_one_node() {
    let (g, _) = shop();
    let svc = entity_key("Service", "shop", "cart");
    assert_eq!(
        g.nodes[&svc].props["uid"],
        Value::from("svc-cart"),
        "the manifest's"
    );
    assert_eq!(
        edges_from(&g, &svc, "SELECTS"),
        [entity_key("Pod", "shop", "cart-7d-x1")]
    );
    assert_eq!(
        edges_from(&g, &svc, "HAS_INSTANCE"),
        [entity_key("Pod", "shop", "cart-7d-x1")],
        "the traces'"
    );
}

#[test]
fn the_call_graph_counts_calls_errors_and_time_across_trace_files() {
    let (g, r) = shop();
    let calls: Vec<_> = g.edges.iter().filter(|e| e.kind == "CALLS").collect();
    assert_eq!(
        calls.len(),
        1,
        "frontend -> cart only; cart's own child span stays inside cart"
    );
    let c = calls[0];
    assert_eq!(
        (c.from.as_str(), c.to.as_str()),
        (
            entity_key("Service", "shop", "frontend").as_str(),
            entity_key("Service", "shop", "cart").as_str(),
        )
    );
    assert_eq!(c.props["calls"], Value::Int(2));
    assert_eq!(c.props["errors"], Value::Int(1));
    assert_eq!(c.props["max_duration_ms"], Value::Float(800.0));
    assert_eq!(c.props["total_duration_ms"], Value::Float(820.0));
    assert_eq!(
        r.spans_missing_parent, 1,
        "c4's parent `gone` is not in the input"
    );
}

#[test]
fn the_owner_chain_and_an_owner_not_in_the_input() {
    let (g, r) = shop();
    let rs = entity_key("ReplicaSet", "shop", "cart-7d");
    assert_eq!(
        edges_from(&g, &rs, "OWNED_BY"),
        [entity_key("Deployment", "shop", "cart")]
    );
    let absent = entity_key("ReplicaSet", "shop", "frontend-5c");
    assert_eq!(g.nodes[&absent].props["stub"], Value::Bool(true));
    assert_eq!(r.owners_not_in_input, 1);
    assert_eq!(g.nodes[&rs].props["stub"], Value::Bool(false));
}

#[test]
fn what_could_not_be_placed_is_counted() {
    let (g, r) = shop();
    assert_eq!(r.samples, 4);
    assert_eq!(
        r.unattached_samples, 1,
        "up{{job,instance}} names no entity"
    );
    assert_eq!(g.count("Signal"), 4, "an unattached sample is still kept");
    assert_eq!(r.alerts, 2);
    assert_eq!(r.unattached_alerts, 1, "Watchdog has no entity labels");
    assert_eq!(
        r.files.values().filter(|v| *v == "not recognised").count(),
        1
    );
    assert!(
        r.problems.iter().any(|p| p.contains("README.txt")),
        "{:?}",
        r.problems
    );
}

#[test]
fn every_edge_joins_two_nodes_and_loading_twice_adds_nothing() {
    let (g, _) = shop();
    for e in &g.edges {
        assert!(
            g.nodes.contains_key(&e.from) && g.nodes.contains_key(&e.to),
            "{e:?}"
        );
    }
    let mut l = samyama_observability::Loader::new();
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/shop");
    l.add_file(&dir.join("objects.yaml"));
    l.add_file(&dir.join("objects.yaml"));
    let (twice, _) = l.finish();
    assert_eq!(twice.count("Pod"), 2);
    assert_eq!(
        twice.count_edges("OWNED_BY"),
        3,
        "pod -> rs, rs -> deployment, frontend pod -> stub"
    );
}

#[test]
fn formats_are_recognised_by_content_not_by_name() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/shop");
    let kind = |f: &str| sniff(&std::fs::read_to_string(dir.join(f)).unwrap());
    assert_eq!(kind("objects.yaml"), Some(Kind::Kubernetes));
    assert_eq!(kind("traces.jsonl"), Some(Kind::Traces));
    assert_eq!(kind("metrics.prom"), Some(Kind::Metrics));
    assert_eq!(kind("alerts.json"), Some(Kind::Alerts));
    assert_eq!(kind("README.txt"), None);
    assert_eq!(
        sniff("up 1\nnode_load1{node=\"a\"} 0.5\n"),
        Some(Kind::Metrics),
        "no # TYPE lines"
    );
}

//! The graph as Neo4j `apoc.export.json` JSON Lines, which `samyama convert`
//! reads into a `.sgsnap` (#1905, #1909).
//!
//! That format is the hand-off to the engine rather than a writer of `.sgsnap`
//! itself: the engine's Neo4j reader already counts what it cannot carry, and
//! this crate stays free of the engine so that its parsing tests build in
//! seconds.
//!
//! Each node carries its loader key as the property `key`
//! (`Pod/shop/cart-7d-x1`, `Signal#12`), because the importer keeps a
//! record's `id` only for resolving relationships.
//!
//! JSON has no NaN or infinity, and Prometheus samples can be either. Such a
//! value is written as the property `value_special` with its exposition
//! spelling (`NaN`, `+Inf`, `-Inf`) in place of `value`, and counted in
//! [`Written::non_finite_values`].

use crate::graph::{ObsGraph, Value};
use serde_json::{json, Map, Value as J};
use std::collections::BTreeMap;
use std::io::{self, Write};

/// What [`write_neo4j_jsonl`] wrote.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Written {
    pub nodes: usize,
    pub relationships: usize,
    /// Float properties that were NaN or infinite, written as `<name>_special`.
    pub non_finite_values: usize,
}

fn properties(props: &BTreeMap<String, Value>, written: &mut Written) -> Map<String, J> {
    let mut out = Map::new();
    for (k, v) in props {
        let j = match v {
            Value::Str(s) => J::from(s.as_str()),
            Value::Int(i) => J::from(*i),
            Value::Bool(b) => J::from(*b),
            Value::Float(f) if f.is_finite() => J::from(*f),
            Value::Float(f) => {
                written.non_finite_values += 1;
                let spelling = if f.is_nan() {
                    "NaN"
                } else if *f > 0.0 {
                    "+Inf"
                } else {
                    "-Inf"
                };
                out.insert(format!("{k}_special"), J::from(spelling));
                continue;
            }
            Value::Map(m) => J::Object(
                m.iter()
                    .map(|(a, b)| (a.clone(), J::from(b.as_str())))
                    .collect(),
            ),
        };
        out.insert(k.clone(), j);
    }
    out
}

/// Write `g` to `out`, one record per line: every node, then every edge.
pub fn write_neo4j_jsonl(g: &ObsGraph, mut out: impl Write) -> io::Result<Written> {
    let mut written = Written::default();
    for (key, node) in &g.nodes {
        let mut props = properties(&node.props, &mut written);
        props.insert("key".to_string(), J::from(key.as_str()));
        let record = json!({
            "type": "node",
            "id": key,
            "labels": [node.label],
            "properties": props,
        });
        writeln!(out, "{record}")?;
        written.nodes += 1;
    }
    for (i, e) in g.edges.iter().enumerate() {
        let record = json!({
            "type": "relationship",
            "id": format!("r{i}"),
            "label": e.kind,
            "start": {"id": e.from},
            "end": {"id": e.to},
            "properties": properties(&e.props, &mut written),
        });
        writeln!(out, "{record}")?;
        written.relationships += 1;
    }
    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_node_and_edge_is_one_line_with_its_key() {
        let mut g = ObsGraph::default();
        let pod = g.entity("Pod", "shop", "cart-1");
        let mut props = BTreeMap::new();
        props.insert("value".to_string(), Value::Float(0.5));
        let sig = g.event("Signal", props);
        g.edge(&sig, &pod, "ABOUT", BTreeMap::new());

        let mut buf = Vec::new();
        let w = write_neo4j_jsonl(&g, &mut buf).unwrap();
        let lines: Vec<J> = String::from_utf8(buf)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        // Pod, its Namespace, the Signal; IN_NAMESPACE and ABOUT.
        assert_eq!((w.nodes, w.relationships), (3, 2));
        assert_eq!(lines.len(), 5);
        let pod_line = lines.iter().find(|l| l["id"] == pod.as_str()).unwrap();
        assert_eq!(pod_line["labels"], json!(["Pod"]));
        assert_eq!(pod_line["properties"]["key"], "Pod/shop/cart-1");
        let about = lines.iter().find(|l| l["label"] == "ABOUT").unwrap();
        assert_eq!(about["start"]["id"], sig.as_str());
        assert_eq!(about["end"]["id"], pod.as_str());
    }

    #[test]
    fn nan_and_infinity_are_spelled_out_and_counted() {
        let mut g = ObsGraph::default();
        for v in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1.0] {
            let mut p = BTreeMap::new();
            p.insert("value".to_string(), Value::Float(v));
            g.event("Signal", p);
        }
        let mut buf = Vec::new();
        let w = write_neo4j_jsonl(&g, &mut buf).unwrap();
        assert_eq!(w.non_finite_values, 3);
        let text = String::from_utf8(buf).unwrap();
        let specials: Vec<String> = text
            .lines()
            .map(|l| serde_json::from_str::<J>(l).unwrap())
            .filter_map(|l| l["properties"]["value_special"].as_str().map(String::from))
            .collect();
        assert_eq!(specials, ["NaN", "+Inf", "-Inf"]);
        assert!(
            !text.contains("null"),
            "no value became a JSON null: {text}"
        );
    }
}

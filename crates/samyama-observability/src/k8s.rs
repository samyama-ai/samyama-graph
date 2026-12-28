//! Kubernetes objects: YAML manifests (one or many documents) or JSON, as
//! `kubectl get -o yaml|json` writes them, including `List`s.

use serde::Deserialize as _;
use serde_json::Value as J;
use std::collections::BTreeMap;

/// One object, reduced to what the topology needs.
#[derive(Clone, Debug, PartialEq)]
pub struct Object {
    pub kind: String,
    pub name: String,
    /// Empty for a cluster-scoped object.
    pub namespace: String,
    pub uid: String,
    pub labels: BTreeMap<String, String>,
    pub owners: Vec<OwnerRef>,
    /// `spec.nodeName`, for a pod.
    pub node_name: Option<String>,
    /// `spec.selector`, for a Service (a plain label map).
    pub service_selector: BTreeMap<String, String>,
    /// `status.phase`, when present.
    pub phase: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OwnerRef {
    pub kind: String,
    pub name: String,
    pub uid: String,
    pub controller: bool,
}

fn s<'a>(v: &'a J, path: &[&str]) -> Option<&'a str> {
    path.iter()
        .try_fold(v, |acc, k| acc.get(*k))
        .and_then(J::as_str)
}

fn string_map(v: Option<&J>) -> BTreeMap<String, String> {
    v.and_then(J::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, v)| {
                    (
                        k.clone(),
                        v.as_str()
                            .map(str::to_string)
                            .unwrap_or_else(|| v.to_string()),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The objects in one document: itself, or the `items` of a `List`.
fn objects_in(doc: &J, out: &mut Vec<Object>, errors: &mut Vec<String>) {
    if let Some(items) = doc.get("items").and_then(J::as_array) {
        for item in items {
            objects_in(item, out, errors);
        }
        return;
    }
    let (Some(kind), Some(name)) = (s(doc, &["kind"]), s(doc, &["metadata", "name"])) else {
        if !doc.is_null() {
            errors.push("a document with no kind or no metadata.name".to_string());
        }
        return;
    };
    let namespace = match s(doc, &["metadata", "namespace"]) {
        Some(ns) => ns.to_string(),
        // The API server puts a namespaced object with no namespace in
        // `default`; a cluster-scoped one has none.
        None if crate::graph::CLUSTER_SCOPED.contains(&kind) => String::new(),
        None => "default".to_string(),
    };
    let owners = doc
        .pointer("/metadata/ownerReferences")
        .and_then(J::as_array)
        .into_iter()
        .flatten()
        .filter_map(|o| {
            Some(OwnerRef {
                kind: s(o, &["kind"])?.to_string(),
                name: s(o, &["name"])?.to_string(),
                uid: s(o, &["uid"]).unwrap_or("").to_string(),
                controller: o.get("controller").and_then(J::as_bool).unwrap_or(false),
            })
        })
        .collect();
    out.push(Object {
        kind: kind.to_string(),
        name: name.to_string(),
        namespace,
        uid: s(doc, &["metadata", "uid"]).unwrap_or("").to_string(),
        labels: string_map(doc.pointer("/metadata/labels")),
        owners,
        node_name: s(doc, &["spec", "nodeName"]).map(str::to_string),
        service_selector: if kind == "Service" {
            string_map(doc.pointer("/spec/selector"))
        } else {
            BTreeMap::new()
        },
        phase: s(doc, &["status", "phase"]).map(str::to_string),
    });
}

/// Every object in `text`, which may be JSON or YAML with several documents.
pub fn parse(text: &str) -> (Vec<Object>, Vec<String>) {
    let mut out = Vec::new();
    let mut errors = Vec::new();
    if let Ok(doc) = serde_json::from_str::<J>(text) {
        objects_in(&doc, &mut out, &mut errors);
        return (out, errors);
    }
    for (i, d) in serde_yaml::Deserializer::from_str(text).enumerate() {
        match serde_yaml::Value::deserialize(d)
            .map_err(|e| e.to_string())
            .and_then(|y| serde_json::to_value(y).map_err(|e| e.to_string()))
        {
            Ok(doc) => objects_in(&doc, &mut out, &mut errors),
            Err(e) => errors.push(format!("YAML document {}: {e}", i + 1)),
        }
    }
    (out, errors)
}

#[cfg(test)]
mod tests {
    use super::*;

    const PODS: &str = "apiVersion: v1\nkind: Pod\nmetadata:\n  name: cart-7d9\n  namespace: shop\n  uid: p1\n  labels: {app: cart}\n  ownerReferences:\n  - {apiVersion: apps/v1, kind: ReplicaSet, name: cart-7d, uid: rs1, controller: true}\nspec: {nodeName: node-a}\nstatus: {phase: Running}\n---\napiVersion: v1\nkind: Node\nmetadata: {name: node-a, uid: n1}\n";

    #[test]
    fn multi_document_yaml_with_owners_node_and_phase() {
        let (o, e) = parse(PODS);
        assert!(e.is_empty(), "{e:?}");
        assert_eq!(o.len(), 2);
        assert_eq!(o[0].owners[0].kind, "ReplicaSet");
        assert!(o[0].owners[0].controller);
        assert_eq!(o[0].node_name.as_deref(), Some("node-a"));
        assert_eq!(o[0].phase.as_deref(), Some("Running"));
        assert_eq!(o[1].namespace, "", "a Node is cluster-scoped");
    }

    #[test]
    fn a_json_list_is_its_items_and_a_namespaced_object_defaults_to_default() {
        let (o, _) = parse(
            r#"{"kind":"List","items":[{"kind":"Service","metadata":{"name":"cart"},"spec":{"selector":{"app":"cart"}}}]}"#,
        );
        assert_eq!(o[0].namespace, "default");
        assert_eq!(o[0].service_selector["app"], "cart");
    }

    #[test]
    fn a_document_without_a_kind_is_reported() {
        let (o, e) = parse("metadata: {name: x}\n");
        assert!(o.is_empty());
        assert_eq!(e.len(), 1);
    }
}

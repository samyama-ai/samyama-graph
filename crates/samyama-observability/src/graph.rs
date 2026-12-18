//! The graph the loaders build: entities and events, with stable keys.

use std::collections::{BTreeMap, BTreeSet};

/// A property value. Not `serde_json::Value`: a Prometheus sample can be NaN
/// or infinite, which JSON cannot hold.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Map(BTreeMap<String, String>),
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Value::Str(s.to_string())
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Value::Str(s)
    }
}

/// A node. Entities (a Pod, a Service) are keyed by `Kind/namespace/name`, so
/// the same pod seen in a manifest, a trace, a metric and an alert is one
/// node. Events (a metric sample, an alert, a span) have their own keys.
#[derive(Clone, Debug, PartialEq)]
pub struct Node {
    pub label: String,
    pub props: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Edge {
    pub from: String,
    pub to: String,
    pub kind: String,
    pub props: BTreeMap<String, Value>,
}

/// Nodes by key, and edges between keys. Every edge's ends are nodes.
#[derive(Clone, Debug, Default)]
pub struct ObsGraph {
    pub nodes: BTreeMap<String, Node>,
    pub edges: Vec<Edge>,
    seen_edges: BTreeSet<(String, String, String)>,
    events: u64,
}

/// Kinds that are not namespaced, so an object of one without a namespace is
/// cluster-scoped rather than in `default`.
pub const CLUSTER_SCOPED: &[&str] = &[
    "Node",
    "Namespace",
    "PersistentVolume",
    "StorageClass",
    "ClusterRole",
    "ClusterRoleBinding",
    "CustomResourceDefinition",
    "PriorityClass",
    "IngressClass",
    "MutatingWebhookConfiguration",
    "ValidatingWebhookConfiguration",
    "APIService",
    "CSIDriver",
    "CSINode",
    "RuntimeClass",
    "VolumeAttachment",
];

pub fn entity_key(kind: &str, namespace: &str, name: &str) -> String {
    format!("{kind}/{namespace}/{name}")
}

impl ObsGraph {
    /// The entity `kind/namespace/name`, created if absent, with an
    /// `IN_NAMESPACE` edge to its namespace when it has one.
    pub fn entity(&mut self, kind: &str, namespace: &str, name: &str) -> String {
        let key = entity_key(kind, namespace, name);
        if !self.nodes.contains_key(&key) {
            let mut props = BTreeMap::new();
            props.insert("name".to_string(), Value::from(name));
            if !namespace.is_empty() {
                props.insert("namespace".to_string(), Value::from(namespace));
            }
            self.nodes.insert(
                key.clone(),
                Node {
                    label: kind.to_string(),
                    props,
                },
            );
            if !namespace.is_empty() && kind != "Namespace" {
                let ns = self.entity("Namespace", "", namespace);
                self.edge(&key, &ns, "IN_NAMESPACE", BTreeMap::new());
            }
        }
        key
    }

    /// A new event node with a key of its own.
    pub fn event(&mut self, label: &str, props: BTreeMap<String, Value>) -> String {
        self.events += 1;
        let key = format!("{label}#{}", self.events);
        self.nodes.insert(
            key.clone(),
            Node {
                label: label.to_string(),
                props,
            },
        );
        key
    }

    /// Set a property on an existing node, keeping the first value seen.
    pub fn set_if_absent(&mut self, key: &str, name: &str, value: Value) {
        if let Some(n) = self.nodes.get_mut(key) {
            n.props.entry(name.to_string()).or_insert(value);
        }
    }

    /// Set a property on an existing node, replacing any earlier value.
    pub fn set(&mut self, key: &str, name: &str, value: Value) {
        if let Some(n) = self.nodes.get_mut(key) {
            n.props.insert(name.to_string(), value);
        }
    }

    /// An edge, once: a second edge of the same kind between the same two
    /// nodes is ignored, so loading a manifest twice does not double it.
    pub fn edge(&mut self, from: &str, to: &str, kind: &str, props: BTreeMap<String, Value>) {
        let id = (from.to_string(), to.to_string(), kind.to_string());
        if self.seen_edges.insert(id) {
            self.edges.push(Edge {
                from: from.to_string(),
                to: to.to_string(),
                kind: kind.to_string(),
                props,
            });
        }
    }

    /// How many nodes carry `label`.
    pub fn count(&self, label: &str) -> usize {
        self.nodes.values().filter(|n| n.label == label).count()
    }

    /// How many edges are of `kind`.
    pub fn count_edges(&self, kind: &str) -> usize {
        self.edges.iter().filter(|e| e.kind == kind).count()
    }
}

/// Which entity a set of labels describes: the one rule metric samples and
/// alerts are attached by.
///
/// The first match wins:
///
/// 1. `pod` -- a Pod, in `namespace`;
/// 2. `deployment`, `statefulset`, `daemonset`, `job`, `replicaset` -- that
///    workload, in `namespace`;
/// 3. `service` -- a Service, in `namespace` (Prometheus's own `job` label is
///    the scrape job, not a service, and is not used);
/// 4. `node` -- a Node (cluster-scoped);
/// 5. `namespace` alone -- the Namespace.
///
/// OpenTelemetry's attribute names, as Prometheus renders them
/// (`k8s_pod_name`, `k8s_namespace_name`, `service_name`, `k8s_node_name`,
/// `k8s_deployment_name`, ...), are read the same way. Labels that name none
/// of these attach nothing, and the loader counts the sample or alert as
/// unattached rather than guessing.
pub fn entity_from_labels(
    labels: &BTreeMap<String, String>,
) -> Option<(&'static str, String, String)> {
    let get = |names: &[&str]| {
        names
            .iter()
            .find_map(|n| labels.get(*n))
            .filter(|v| !v.is_empty())
            .cloned()
    };
    let ns = get(&[
        "namespace",
        "k8s_namespace_name",
        "kubernetes_namespace",
        "exported_namespace",
    ]);
    let in_ns =
        |kind: &'static str, name: String| Some((kind, ns.clone().unwrap_or_default(), name));
    if let Some(p) = get(&[
        "pod",
        "k8s_pod_name",
        "kubernetes_pod_name",
        "pod_name",
        "exported_pod",
    ]) {
        return in_ns("Pod", p);
    }
    for (kind, names) in [
        ("Deployment", &["deployment", "k8s_deployment_name"][..]),
        ("StatefulSet", &["statefulset", "k8s_statefulset_name"][..]),
        ("DaemonSet", &["daemonset", "k8s_daemonset_name"][..]),
        ("ReplicaSet", &["replicaset", "k8s_replicaset_name"][..]),
        ("Job", &["job_name", "k8s_job_name"][..]),
    ] {
        if let Some(n) = get(names) {
            return in_ns(kind, n);
        }
    }
    if let Some(s) = get(&["service", "service_name", "exported_service"]) {
        return in_ns("Service", s);
    }
    if let Some(n) = get(&["node", "k8s_node_name", "kubernetes_node"]) {
        return Some(("Node", String::new(), n));
    }
    ns.map(|n| ("Namespace", String::new(), n))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn a_pod_label_wins_over_everything_else() {
        let l = labels(&[
            ("pod", "cart-1"),
            ("namespace", "shop"),
            ("service", "cart"),
            ("node", "n1"),
        ]);
        assert_eq!(
            entity_from_labels(&l),
            Some(("Pod", "shop".into(), "cart-1".into()))
        );
    }

    #[test]
    fn otel_names_as_prometheus_renders_them_resolve_the_same() {
        let l = labels(&[("k8s_pod_name", "cart-1"), ("k8s_namespace_name", "shop")]);
        assert_eq!(
            entity_from_labels(&l),
            Some(("Pod", "shop".into(), "cart-1".into()))
        );
    }

    #[test]
    fn prometheus_job_is_not_a_service() {
        assert_eq!(
            entity_from_labels(&labels(&[
                ("job", "kubelet"),
                ("instance", "10.0.0.1:9100")
            ])),
            None
        );
    }

    #[test]
    fn a_namespace_alone_is_the_namespace() {
        assert_eq!(
            entity_from_labels(&labels(&[("namespace", "shop")])),
            Some(("Namespace", String::new(), "shop".into()))
        );
    }

    #[test]
    fn an_entity_is_created_once_with_its_namespace_edge() {
        let mut g = ObsGraph::default();
        let a = g.entity("Pod", "shop", "cart-1");
        let b = g.entity("Pod", "shop", "cart-1");
        assert_eq!(a, b);
        assert_eq!(g.count("Pod"), 1);
        assert_eq!(g.count("Namespace"), 1);
        assert_eq!(g.count_edges("IN_NAMESPACE"), 1);
    }
}

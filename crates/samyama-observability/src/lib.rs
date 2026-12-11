//! Observability data as one property graph (INT-13, #1622).
//!
//! Four sources, the formats a Kubernetes estate actually emits:
//!
//! | Source | Format | Becomes |
//! |---|---|---|
//! | traces | OTLP JSON ([`otlp`]) | a **call graph**: `(:Service)-[:CALLS]->(:Service)`, aggregated from parent and child spans |
//! | metrics | Prometheus / OpenMetrics text ([`prometheus`]) | **signals on entities**: `(:Signal)-[:ABOUT]->(entity)` |
//! | objects | Kubernetes YAML or JSON ([`k8s`]) | **topology**: `OWNED_BY` from `ownerReferences`, `SCHEDULED_ON`, `SELECTS`, `IN_NAMESPACE` |
//! | alerts | Alertmanager / Prometheus JSON ([`alerts`]) | **time-stamped events**: `(:Alert)-[:FIRED_ON]->(entity)` |
//!
//! **One ETL, not one per dataset.** What makes four loaders one graph is
//! that they agree on what an entity is. An entity is keyed by
//! `Kind/namespace/name`, and every source names entities by the same rule:
//!
//! - a Kubernetes object by its `kind`, `metadata.namespace` and `metadata.name`;
//! - a trace's resource by OpenTelemetry's semantic conventions:
//!   `service.name` with `service.namespace` or `k8s.namespace.name` is a
//!   Service, `k8s.pod.name` with `k8s.namespace.name` is a Pod, and a span
//!   carrying both links the two with `(:Service)-[:HAS_INSTANCE]->(:Pod)`;
//! - a metric sample or an alert by its labels, through
//!   [`graph::entity_from_labels`].
//!
//! So the pod a manifest declares, the pod a span ran in, the pod a CPU sample
//! measures and the pod an alert fired on are one node. Nothing here knows
//! which dataset it is reading: there are no names of particular services,
//! scenarios or clusters in this crate.
//!
//! **Nothing is dropped silently.** A sample or alert that names no entity, a
//! span whose parent is not in the input, an owner that is referenced but not
//! present, a line that cannot be parsed, a file whose format is not
//! recognised: each is counted in the [`Report`], with the first few reasons.
//!
//! **Into the engine.** [`export::write_neo4j_jsonl`] writes the graph as
//! Neo4j `apoc.export.json` lines, which `samyama convert` reads into a
//! `.sgsnap`; the `samyama-observability` binary does both steps' first half:
//!
//! ```text
//! samyama-observability scenario/ -o scenario.json
//! samyama convert scenario.json scenario.sgsnap
//! ```
//!
//! Not here (spec 14's H2): a live OTLP receiver or Prometheus scrape, and
//! incremental topology updates. Logs are not one of INT-13's four sources.

pub mod alerts;
pub mod export;
pub mod graph;
pub mod k8s;
pub mod otlp;
pub mod prometheus;

use graph::{entity_from_labels, ObsGraph, Value};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

/// What a load read, built, and could not place.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Report {
    pub files: BTreeMap<String, String>,
    pub k8s_objects: usize,
    pub spans: usize,
    pub samples: usize,
    pub alerts: usize,
    /// Samples whose labels name no entity: kept as `Signal` nodes, unlinked.
    pub unattached_samples: usize,
    /// Alerts whose labels name no entity: kept as `Alert` nodes, unlinked.
    pub unattached_alerts: usize,
    /// Spans with a parent id that is not in the input: a partial trace.
    pub spans_missing_parent: usize,
    /// Spans with no `service.name`, which the call graph cannot place.
    pub spans_without_service: usize,
    /// Owners named by `ownerReferences` and absent from the input, created as
    /// nodes with `stub: true`.
    pub owners_not_in_input: usize,
    /// Lines, documents or files that could not be read, the first 50.
    pub problems: Vec<String>,
    pub problem_count: usize,
}

impl Report {
    fn problem(&mut self, source: &str, what: String) {
        self.problem_count += 1;
        if self.problems.len() < 50 {
            self.problems.push(format!("{source}: {what}"));
        }
    }
}

/// Accumulates the four sources, then builds the graph with [`Loader::finish`].
///
/// Spans are kept until the end, because a span's parent may arrive in a later
/// file; everything else is placed as it is added.
#[derive(Default)]
pub struct Loader {
    graph: ObsGraph,
    report: Report,
    spans: Vec<otlp::Span>,
    objects: Vec<k8s::Object>,
}

/// The format of a file, from its content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Traces,
    Metrics,
    Kubernetes,
    Alerts,
}

/// Which source `text` is, by looking at it rather than its name.
pub fn sniff(text: &str) -> Option<Kind> {
    let head = &text[..text.len().min(4096)];
    let t = head.trim_start();
    if head.contains("\"resourceSpans\"") || head.contains("\"resource_spans\"") {
        return Some(Kind::Traces);
    }
    if t.starts_with('{') || t.starts_with('[') {
        if head.contains("\"apiVersion\"") && head.contains("\"kind\"") {
            return Some(Kind::Kubernetes);
        }
        if head.contains("\"labels\"")
            && (head.contains("\"alertname\"")
                || head.contains("\"startsAt\"")
                || head.contains("\"activeAt\""))
        {
            return Some(Kind::Alerts);
        }
        return None;
    }
    if t.starts_with("apiVersion:")
        || t.starts_with("kind:")
        || t.starts_with("---")
        || head.contains("\nkind: ")
    {
        return Some(Kind::Kubernetes);
    }
    if head.contains("# TYPE ") || head.contains("# HELP ") {
        return Some(Kind::Metrics);
    }
    // A bare exposition with no comments: every line `name{...} value` or `name value`.
    let sample_like = |l: &str| {
        let l = l.trim();
        l.is_empty() || l.starts_with('#') || prometheus::parse(l).1.is_empty()
    };
    if !t.is_empty() && head.lines().take(20).all(sample_like) {
        return Some(Kind::Metrics);
    }
    None
}

impl Loader {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add one file's text, of a known kind.
    pub fn add(&mut self, kind: Kind, text: &str, source: &str) {
        match kind {
            Kind::Traces => {
                let (spans, errors) = otlp::parse(text);
                self.report.spans += spans.len();
                self.spans.extend(spans);
                errors
                    .into_iter()
                    .for_each(|e| self.report.problem(source, e));
            }
            Kind::Kubernetes => {
                let (objects, errors) = k8s::parse(text);
                self.report.k8s_objects += objects.len();
                for o in &objects {
                    self.add_object(o);
                }
                self.objects.extend(objects);
                errors
                    .into_iter()
                    .for_each(|e| self.report.problem(source, e));
            }
            Kind::Metrics => {
                let (samples, errors) = prometheus::parse(text);
                self.report.samples += samples.len();
                for s in samples {
                    self.add_sample(s);
                }
                errors
                    .into_iter()
                    .for_each(|e| self.report.problem(source, e));
            }
            Kind::Alerts => {
                let (alerts, errors) = alerts::parse(text);
                self.report.alerts += alerts.len();
                for a in alerts {
                    self.add_alert(a);
                }
                errors
                    .into_iter()
                    .for_each(|e| self.report.problem(source, e));
            }
        }
    }

    /// Add a file, recognising its format from its content.
    pub fn add_file(&mut self, path: &Path) {
        let name = path.display().to_string();
        let text = match std::fs::read_to_string(path) {
            Ok(t) => t,
            Err(e) => {
                self.report.problem(&name, format!("could not read: {e}"));
                return;
            }
        };
        match sniff(&text) {
            Some(kind) => {
                self.report
                    .files
                    .insert(name.clone(), format!("{kind:?}").to_lowercase());
                self.add(kind, &text, &name);
            }
            None => {
                self.report
                    .files
                    .insert(name.clone(), "not recognised".to_string());
                self.report.problem(
                    &name,
                    "not recognised as traces, metrics, Kubernetes objects or alerts".into(),
                );
            }
        }
    }

    /// Add every file under `dir`, recursively, in name order.
    pub fn add_dir(&mut self, dir: &Path) {
        let mut paths = Vec::new();
        let mut stack = vec![dir.to_path_buf()];
        while let Some(d) = stack.pop() {
            match std::fs::read_dir(&d) {
                Ok(entries) => {
                    for e in entries.flatten() {
                        let p = e.path();
                        if p.is_dir() {
                            stack.push(p);
                        } else {
                            paths.push(p);
                        }
                    }
                }
                Err(e) => self
                    .report
                    .problem(&d.display().to_string(), format!("could not list: {e}")),
            }
        }
        paths.sort();
        for p in paths {
            self.add_file(&p);
        }
    }

    fn add_object(&mut self, o: &k8s::Object) {
        let key = self.graph.entity(&o.kind, &o.namespace, &o.name);
        if !o.uid.is_empty() {
            self.graph.set(&key, "uid", Value::from(o.uid.as_str()));
        }
        if !o.labels.is_empty() {
            self.graph.set(&key, "labels", Value::Map(o.labels.clone()));
        }
        if let Some(p) = &o.phase {
            self.graph.set(&key, "phase", Value::from(p.as_str()));
        }
        self.graph.set(&key, "stub", Value::Bool(false));
    }

    fn add_sample(&mut self, s: prometheus::Sample) {
        let mut props = BTreeMap::new();
        props.insert("metric".to_string(), Value::Str(s.metric.clone()));
        props.insert("value".to_string(), Value::Float(s.value));
        if let Some(t) = s.timestamp_ms {
            props.insert("timestamp_ms".to_string(), Value::Int(t));
        }
        if let Some(k) = &s.kind {
            props.insert("type".to_string(), Value::Str(k.clone()));
        }
        if !s.labels.is_empty() {
            props.insert("labels".to_string(), Value::Map(s.labels.clone()));
        }
        let signal = self.graph.event("Signal", props);
        match entity_from_labels(&s.labels) {
            Some((kind, ns, name)) => {
                let e = self.graph.entity(kind, &ns, &name);
                self.graph.edge(&signal, &e, "ABOUT", BTreeMap::new());
            }
            None => self.report.unattached_samples += 1,
        }
    }

    fn add_alert(&mut self, a: alerts::Alert) {
        let mut props = BTreeMap::new();
        let name = a.labels.get("alertname").cloned().unwrap_or_default();
        props.insert("name".to_string(), Value::Str(name));
        props.insert("status".to_string(), Value::Str(a.status.clone()));
        if let Some(s) = a.labels.get("severity") {
            props.insert("severity".to_string(), Value::Str(s.clone()));
        }
        for (field, t) in [("starts_at", &a.starts_at), ("ends_at", &a.ends_at)] {
            if let Some(t) = t {
                props.insert(field.to_string(), Value::Str(t.clone()));
                if let Some(ms) = alerts::epoch_ms(t) {
                    props.insert(format!("{field}_ms"), Value::Int(ms));
                }
            }
        }
        if let Some(f) = &a.fingerprint {
            props.insert("fingerprint".to_string(), Value::Str(f.clone()));
        }
        props.insert("labels".to_string(), Value::Map(a.labels.clone()));
        if !a.annotations.is_empty() {
            props.insert("annotations".to_string(), Value::Map(a.annotations.clone()));
        }
        let alert = self.graph.event("Alert", props);
        match entity_from_labels(&a.labels) {
            Some((kind, ns, name)) => {
                let e = self.graph.entity(kind, &ns, &name);
                self.graph.edge(&alert, &e, "FIRED_ON", BTreeMap::new());
            }
            None => self.report.unattached_alerts += 1,
        }
    }

    /// The Service and, when the resource names one, the Pod a span ran in.
    fn span_entities(&mut self, r: &BTreeMap<String, String>) -> (Option<String>, Option<String>) {
        let ns = r
            .get("service.namespace")
            .or_else(|| r.get("k8s.namespace.name"))
            .cloned()
            .unwrap_or_default();
        let service = r
            .get("service.name")
            .filter(|s| !s.is_empty())
            .map(|s| self.graph.entity("Service", &ns, s));
        let pod = match (r.get("k8s.pod.name"), r.get("k8s.namespace.name")) {
            (Some(p), Some(pns)) if !p.is_empty() => Some(self.graph.entity("Pod", pns, p)),
            _ => None,
        };
        if let (Some(s), Some(p)) = (&service, &pod) {
            self.graph.edge(s, p, "HAS_INSTANCE", BTreeMap::new());
        }
        (service, pod)
    }

    /// Build the call graph and the cross-object edges, and return the graph.
    pub fn finish(mut self) -> (ObsGraph, Report) {
        // Topology: owners by uid, else by kind and name in the same namespace.
        let by_uid: HashMap<String, String> = self
            .objects
            .iter()
            .filter(|o| !o.uid.is_empty())
            .map(|o| {
                (
                    o.uid.clone(),
                    graph::entity_key(&o.kind, &o.namespace, &o.name),
                )
            })
            .collect();
        let objects = std::mem::take(&mut self.objects);
        for o in &objects {
            let me = graph::entity_key(&o.kind, &o.namespace, &o.name);
            for r in &o.owners {
                let owner = match by_uid.get(&r.uid) {
                    Some(k) => k.clone(),
                    None => {
                        let k = graph::entity_key(&r.kind, &o.namespace, &r.name);
                        if !self.graph.nodes.contains_key(&k) {
                            self.report.owners_not_in_input += 1;
                            let k = self.graph.entity(&r.kind, &o.namespace, &r.name);
                            self.graph.set(&k, "stub", Value::Bool(true));
                        }
                        k
                    }
                };
                let mut props = BTreeMap::new();
                props.insert("controller".to_string(), Value::Bool(r.controller));
                self.graph.edge(&me, &owner, "OWNED_BY", props);
            }
            if let Some(n) = &o.node_name {
                let node = self.graph.entity("Node", "", n);
                self.graph.edge(&me, &node, "SCHEDULED_ON", BTreeMap::new());
            }
        }
        for svc in objects.iter().filter(|o| !o.service_selector.is_empty()) {
            let s = graph::entity_key(&svc.kind, &svc.namespace, &svc.name);
            for pod in objects
                .iter()
                .filter(|o| o.kind == "Pod" && o.namespace == svc.namespace)
            {
                if svc
                    .service_selector
                    .iter()
                    .all(|(k, v)| pod.labels.get(k) == Some(v))
                {
                    let p = graph::entity_key(&pod.kind, &pod.namespace, &pod.name);
                    self.graph.edge(&s, &p, "SELECTS", BTreeMap::new());
                }
            }
        }

        // Call graph: a child span in another service is a call from the
        // parent's service to the child's.
        let spans = std::mem::take(&mut self.spans);
        let mut placed: HashMap<(String, String), Option<String>> = HashMap::new();
        for s in &spans {
            let (service, _) = self.span_entities(&s.resource);
            if service.is_none() {
                self.report.spans_without_service += 1;
            }
            placed.insert((s.trace_id.clone(), s.span_id.clone()), service);
        }
        #[derive(Default)]
        struct Calls {
            n: i64,
            errors: i64,
            total_ns: u64,
            max_ns: u64,
        }
        let mut calls: BTreeMap<(String, String), Calls> = BTreeMap::new();
        for s in &spans {
            if s.parent_span_id.is_empty() {
                continue;
            }
            let Some(parent) = placed.get(&(s.trace_id.clone(), s.parent_span_id.clone())) else {
                self.report.spans_missing_parent += 1;
                continue;
            };
            let child = &placed[&(s.trace_id.clone(), s.span_id.clone())];
            if let (Some(p), Some(c)) = (parent, child) {
                if p != c {
                    let e = calls.entry((p.clone(), c.clone())).or_default();
                    let d = s.end_ns.saturating_sub(s.start_ns);
                    e.n += 1;
                    e.errors += s.error as i64;
                    e.total_ns += d;
                    e.max_ns = e.max_ns.max(d);
                }
            }
        }
        for ((from, to), c) in calls {
            let mut props = BTreeMap::new();
            props.insert("calls".to_string(), Value::Int(c.n));
            props.insert("errors".to_string(), Value::Int(c.errors));
            props.insert(
                "total_duration_ms".to_string(),
                Value::Float(c.total_ns as f64 / 1e6),
            );
            props.insert(
                "max_duration_ms".to_string(),
                Value::Float(c.max_ns as f64 / 1e6),
            );
            self.graph.edge(&from, &to, "CALLS", props);
        }
        (self.graph, self.report)
    }
}

impl std::fmt::Display for Report {
    /// The counts, one per line, then the problems recorded.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let read = self
            .files
            .values()
            .filter(|v| *v != "not recognised")
            .count();
        writeln!(f, "files read: {read} of {}", self.files.len())?;
        for (name, n) in [
            ("kubernetes objects", self.k8s_objects),
            ("spans", self.spans),
            ("samples", self.samples),
            ("alerts", self.alerts),
            ("samples naming no entity", self.unattached_samples),
            ("alerts naming no entity", self.unattached_alerts),
            (
                "spans whose parent is not in the input",
                self.spans_missing_parent,
            ),
            ("spans with no service", self.spans_without_service),
            (
                "owners referenced but not in the input",
                self.owners_not_in_input,
            ),
            ("problems", self.problem_count),
        ] {
            writeln!(f, "{name}: {n}")?;
        }
        for p in &self.problems {
            writeln!(f, "  {p}")?;
        }
        if self.problem_count > self.problems.len() {
            writeln!(
                f,
                "  ... and {} more",
                self.problem_count - self.problems.len()
            )?;
        }
        Ok(())
    }
}

/// Load every file under `dir`.
pub fn load_dir(dir: &Path) -> (ObsGraph, Report) {
    let mut l = Loader::new();
    l.add_dir(dir);
    l.finish()
}

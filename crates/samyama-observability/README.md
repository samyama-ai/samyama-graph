# samyama-observability

Observability data as one property graph (INT-13, #1622): OpenTelemetry traces,
Prometheus/OpenMetrics samples, Kubernetes objects and alerts, read from files
and resolved to one set of entities.

| Source | Format | Becomes |
|---|---|---|
| traces | OTLP JSON, one request per document or per line | `(:Service)-[:CALLS {calls, errors, total_duration_ms, max_duration_ms}]->(:Service)`, and `(:Service)-[:HAS_INSTANCE]->(:Pod)` |
| metrics | Prometheus text exposition, OpenMetrics text | `(:Signal {metric, value, timestamp_ms, type, labels})-[:ABOUT]->(entity)` |
| objects | Kubernetes YAML (multi-document) or JSON, `List`s included | one node per object, labelled by its kind; `OWNED_BY` (from `ownerReferences`), `SCHEDULED_ON`, `SELECTS`, `IN_NAMESPACE` |
| alerts | Alertmanager webhook, Alertmanager API v2, Prometheus `/api/v1/alerts` | `(:Alert {name, status, severity, starts_at_ms, ends_at_ms, labels})-[:FIRED_ON]->(entity)` |

Into the engine, through `samyama convert`
([docs/OBSERVABILITY-INGEST.md](../../docs/OBSERVABILITY-INGEST.md)):

```bash
cargo run --release -p samyama-observability -- scenario/ -o scenario.json
samyama convert scenario.json scenario.sgsnap
```

From Rust:

```rust
let (graph, report) = samyama_observability::load_dir("scenario/".as_ref());
println!("{} nodes, {} edges, {} samples unattached", graph.nodes.len(), graph.edges.len(), report.unattached_samples);
```

Files are recognised by their content, not their names.

**One ETL.** An entity is keyed by `Kind/namespace/name`, and every source names
entities by one rule:
- a Kubernetes object by its metadata;
- a span's resource by OpenTelemetry's semantic conventions (`service.name`, `k8s.pod.name`, `k8s.namespace.name`);
- a metric sample or an alert by its labels (`graph::entity_from_labels`, documented there).

The same pod in a manifest, a span, a sample and an alert is one node. The crate
contains no names of particular services, scenarios or clusters.

**Nothing is dropped silently.** A sample or alert with no entity, a span whose
parent is absent, an owner that is referenced but not loaded, and a line or file
that cannot be read are all counted in the `Report`.

Not here yet (spec 14, H2):
- a live OTLP receiver or Prometheus scrape, and incremental topology updates.

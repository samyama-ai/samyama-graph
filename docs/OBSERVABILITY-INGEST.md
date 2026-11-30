# Observability data as a graph

`samyama-observability` reads the four kinds of file a Kubernetes estate emits and
builds **one** graph from them (INT-13, #1622):

| Source | Format | Becomes |
|---|---|---|
| traces | OpenTelemetry OTLP JSON: one `ExportTraceServiceRequest` per file, or one per line as the collector's `file` exporter writes them | a call graph: `(:Service)-[:CALLS {calls, errors, total_duration_ms, max_duration_ms}]->(:Service)`, and `(:Service)-[:HAS_INSTANCE]->(:Pod)` |
| metrics | Prometheus text exposition, OpenMetrics text | signals on entities: `(:Signal {metric, value, timestamp_ms, type, labels})-[:ABOUT]->(entity)` |
| objects | Kubernetes YAML (multi-document) or JSON, `List`s included | topology: one node per object, labelled by its kind; `OWNED_BY` from `ownerReferences`, `SCHEDULED_ON`, `SELECTS`, `IN_NAMESPACE` |
| alerts | Alertmanager webhook payload, Alertmanager API v2, Prometheus `/api/v1/alerts` | time-stamped events: `(:Alert {name, status, severity, starts_at_ms, ends_at_ms, labels})-[:FIRED_ON]->(entity)` |

Files are recognised by their content, not their names, so a directory can hold
any mix of them.

## Loading it

```bash
cargo run --release -p samyama-observability -- scenario/ -o scenario.json
samyama convert scenario.json scenario.sgsnap
curl -X POST localhost:8080/api/tenants/default/snapshot/import -F "file=@scenario.sgsnap"
```

The first step writes the graph as Neo4j `apoc.export.json` lines, which
`samyama convert` already reads ([MOVING-DATA.md](./MOVING-DATA.md)). Both steps
report what they could not carry: the loader on stderr, the converter in its loss
report. Reading the loader's file loses nothing; writing the `.sgsnap` reports
one loss for every input, edges' creation times, which the format does not hold
(here they would only be the time of the conversion). So `--require-lossless`
refuses this conversion, as it does any conversion with edges.

Inputs can be files or directories, several at once. The loader's exit status is
2 for a usage error, 1 when nothing was recognised or the output could not be
written, and 0 otherwise.

From Rust, the same thing without the intermediate file's command line:

```rust
let (graph, report) = samyama_observability::load_dir("scenario/".as_ref());
let file = std::fs::File::create("scenario.json")?;
samyama_observability::export::write_neo4j_jsonl(&graph, file)?;
eprint!("{report}");
```

## One ETL: how entities are named

What makes four loaders one graph is that they agree on what an entity is. An
entity is keyed by `Kind/namespace/name`, and that key is stored on every node as
the property `key`. Every source names entities by one rule:

- **A Kubernetes object** by its `kind`, `metadata.namespace` and `metadata.name`.
  An object without a namespace is in `default`, unless its kind is cluster-scoped
  (`Node`, `Namespace`, `PersistentVolume`, ...).
- **A span's resource** by OpenTelemetry's semantic conventions: `service.name`
  with `service.namespace` or `k8s.namespace.name` is a Service, and
  `k8s.pod.name` with `k8s.namespace.name` is a Pod. A span carrying both links
  them with `HAS_INSTANCE`.
- **A metric sample or an alert** by its labels. The first match wins:
  1. `pod`: a Pod, in `namespace`;
  2. `deployment`, `statefulset`, `daemonset`, `replicaset`, `job_name`: that
     workload;
  3. `service`: a Service. Prometheus's own `job` label is the scrape job, not a
     service, and is not used;
  4. `node`: a Node;
  5. `namespace` alone: the Namespace.

  OpenTelemetry's names as Prometheus renders them (`k8s_pod_name`,
  `k8s_namespace_name`, `service_name`, ...) are read the same way.

So the pod a manifest declares, the pod a span ran in, the pod a CPU sample
measures and the pod an alert fired on are one node. The loader contains no names
of particular services, scenarios or clusters; there is nothing to tune per
dataset.

A call is counted when a span's parent is in a different service: the parent's
service calls the child's. Spans inside one service do not make edges.

## Nothing is dropped silently

Each of these is counted in the report, with the first 50 reasons:

| Count | What it means |
|---|---|
| samples naming no entity | the sample is kept as a `Signal` with no `ABOUT` edge, e.g. `up{job, instance}` |
| alerts naming no entity | the alert is kept with no `FIRED_ON` edge, e.g. Alertmanager's `Watchdog` |
| spans whose parent is not in the input | no call can be attributed to them |
| spans with no service | their resource has no `service.name` |
| owners referenced but not in the input | an `ownerReferences` entry naming an object that was not loaded; it becomes a node with `stub: true` |
| problems | a line or a file that could not be read, or a file in no recognised format |

JSON has no NaN or infinity, and a Prometheus sample can be either. Such a value
is written as `value_special` with its exposition spelling (`NaN`, `+Inf`,
`-Inf`) in place of `value`, and the loader says how many there were.

## Example queries

```cypher
// Which services call which, and how often the calls fail
MATCH (a:Service)-[c:CALLS]->(b:Service)
RETURN a.name, b.name, c.calls, c.errors ORDER BY c.errors DESC

// What an alert fired on, up its owner chain to the deployment
MATCH (al:Alert)-[:FIRED_ON]->(p:Pod)-[:OWNED_BY*1..2]->(d:Deployment)
RETURN al.name, p.name, d.name

// The signals about one pod
MATCH (s:Signal)-[:ABOUT]->(p:Pod {key: 'Pod/shop/cart-7d-x1'})
RETURN s.metric, s.value, s.timestamp_ms
```

## Not here yet

These are spec 14's H2 items:

- a live OTLP receiver or Prometheus scrape: the loader reads files;
- incremental topology updates: each load builds the graph from the files given.

Logs are not one of INT-13's four sources.

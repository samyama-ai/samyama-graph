# ID-Only Late Materialization Across MVCC Version Chains & Four-Layout Adjacency Report (`#2590`)

## 1. MVCC Late-Materialization vs. Version-Chain Tension (`PERF-09`)

In an in-memory MVCC property graph (`GraphStore` + `ColumnStore`), calling `GraphStore::get_node_at_version` eagerly during `Scan` or intermediate `Expand` hops pays two compounding overheads on intermediate vertices later discarded by `ExpandInto`, `Leapfrog` (WCOJ), selective predicates, or `LIMIT`:

1. **Wide columnar gather**: every column on the intermediate vertex is decoded into a transient `Node` / `PropertyMap`.
2. **All-key MVCC undo replay**: every `NodeUndo` entry newer than `snapshot_version` is replayed even when no property of that vertex is ever projected.

### What is implemented (`src/graph/store.rs`, `src/query/executor/mvcc_pipeline.rs`)

- **`SnapshotEpochPin` (`store.pin_snapshot_epoch()`)**: Read-only traversal pipelines pin their MVCC `snapshot_version` via `&GraphStore` (`Arc<SnapshotPinRegistry>`, no `&mut GraphStore`; a mutex guards the pin counts). `GraphStore::gc_watermark()` clamps `gc_versions` / `gc_auto` to `min(active_transactions, snapshot_pins)` while pins are live, and reclaims undo chains as soon as the RAII pin drops.
- **Zero-Materialization Point Visibility & Single-Column Delta Resolution**:
  - `is_node_visible_at_version` / `is_edge_visible_at_version`: $O(1)$ `born <= snapshot_version` check without reading `ColumnStore`.
  - `resolve_node_property_at_version` / `resolve_edge_property_at_version` / `node_has_label_at_version`: resolves a single `(entity_id, property_key)` at `snapshot_version`, walking `undo` only when `snapshot_version < node.version` and never allocating a `Node`.
- **Vectorized `(NodeId, EdgeId)` Pipeline (`IdTupleBatch`)**: Keeps `ScanLabel`, `ExpandIds`, `ExpandIntoIds`, `LeapfrogIntersectIds`, `FilterTopologyMinOutDegree`, and `Limit` purely over compact 8-byte `(NodeId, EdgeId)` vectors, deferring single-column MVCC gathers to final predicates and `Project`.

---

## 2. Four-Layout Adjacency Benchmark (`PERF-10`)

`src/graph/dual_csr.rs` builds the same synthetic edge set (5% of vertices take about
60% of sources) in four layouts. It is a harness: no engine code uses these types.

Bytes per edge follow from the slot sizes. Each bidirectional layout holds neighbour,
edge id, type and weight for each edge in both directions; `n/e` is vertices per edge.

| Layout | Directions | Bytes per edge, frozen |
|---|---|---:|
| `MutableAdjacencyList` | both | `2 x 32 + 48 n/e`, plus unused `Vec` capacity |
| `ForwardCsr` | forward only | `26 + 8 n/e` |
| `CacheAlignedArenaDualCsr` | both | `2 x 26 + 16 n/e` |
| `DualCsrInlineEdgeProps` | both | `2 x 32 + 16 n/e` |

At 10 edges per vertex, columnar Dual-CSR is 53.6 B/edge and inline-property Dual-CSR
65.6 B/edge: 18% smaller. Its neighbour ids pack 8 to a 64-byte line against 2 for
32-byte slots, which helps a traversal that reads neighbour ids alone.

No throughput figures are given and no default layout is recommended. An earlier
version of this report did both, from a harness that left edge ids and weights out of
the Dual-CSR footprint (21.6 B/edge), wrote its delta in one direction only and
ignored that delta on reads. Those timings do not compare like with like and are
withdrawn. `cargo run --release --example dual_csr_layout_crossover -- --edges N`
prints timings from the corrected harness.

Not measured: hardware cache misses (`cache_lines_per_1k_expands` is computed from
list lengths), LDBC data, and any layout inside the engine.

## 3. What remains of `#2590`

- The planner does not use the ID-only pipeline. The read reduction in
  `tests/mvcc_id_pipeline_and_dual_csr.rs` is a count on a 120-node synthetic graph
  against a comparator in the same module, not a query speed-up.
- LDBC multi-hop reads, `10^7`+ edge timings and cache-miss thresholds.

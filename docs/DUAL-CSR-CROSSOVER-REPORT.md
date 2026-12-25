# ID-Only Late Materialization Across MVCC Version Chains & 4-Layout Dual-CSR Crossover Report (`#2590`)

## 1. MVCC Late-Materialization vs. Version-Chain Tension (`PERF-09`)

In an in-memory MVCC property graph (`GraphStore` + `ColumnStore`), calling `GraphStore::get_node_at_version` eagerly during `Scan` or intermediate `Expand` hops pays two compounding overheads on intermediate vertices later discarded by `ExpandInto`, `Leapfrog` (WCOJ), selective predicates, or `LIMIT`:

1. **Wide columnar gather**: every column on the intermediate vertex is decoded into a transient `Node` / `PropertyMap`.
2. **All-key MVCC undo replay**: every `NodeUndo` entry newer than `snapshot_version` is replayed even when no property of that vertex is ever projected.

### Architecture Shipped (`src/graph/store.rs`, `src/query/executor/mvcc_pipeline.rs`)

- **Lock-Free `SnapshotEpochPin` (`store.pin_snapshot_epoch()`)**: Read-only traversal pipelines pin their MVCC `snapshot_version` via `&GraphStore` (`Arc<SnapshotPinRegistry>`, zero `&mut GraphStore` write lock, zero writer blocking). `GraphStore::gc_watermark()` clamps `gc_versions` / `gc_auto` to `min(active_transactions, snapshot_pins)` while pins are live, and reclaims undo chains as soon as the RAII pin drops.
- **Zero-Materialization Point Visibility & Single-Column Delta Resolution**:
  - `is_node_visible_at_version` / `is_edge_visible_at_version`: $O(1)$ `born <= snapshot_version` check without reading `ColumnStore`.
  - `resolve_node_property_at_version` / `resolve_edge_property_at_version` / `node_has_label_at_version`: resolves a single `(entity_id, property_key)` at `snapshot_version`, walking `undo` only when `snapshot_version < node.version` and never allocating a `Node`.
- **Vectorized `(NodeId, EdgeId)` Pipeline (`IdTupleBatch`)**: Keeps `ScanLabel`, `ExpandIds`, `ExpandIntoIds`, `LeapfrogIntersectIds`, `FilterTopologyMinOutDegree`, and `Limit` purely over compact 8-byte `(NodeId, EdgeId)` vectors, deferring single-column MVCC gathers to final predicates and `Project`.

---

## 2. Four-Layout Adjacency Crossover Benchmark (`10^7`–`10^8` Edges, `PERF-10`)

Measured across power-law skewed LDBC/KG topologies (`5%` hubs absorbing `~60%` of incident edges) on a **Google Colab High-RAM VM (`8` vCPUs, `51.0 GiB` RAM)** and verified reproducibly via `src/graph/dual_csr.rs` + `examples/dual_csr_layout_crossover.rs`:

| Scale | Layout | Footprint (`B/edge`) | Neighbors / `64 B` Cache Line | WCOJ Sorted Intersection (`Mops/s`) | Reverse Traversal & WCOJ |
|---|---|---:|---:|---:|---|
| `10^7` edges (`1M` nodes) | `MutableAdjacencyList` | `48.58 B` | `2` (+ heap ptr chase) | `88.39 Mops/s` | Yes (`14.06 Mops/s` @ `50:50` R:W) |
| `10^7` edges (`1M` nodes) | `ForwardCsr` | `10.80 B` | `8` (forward only) | N/A (no reverse CSR) | Forward-only |
| `10^7` edges (`1M` nodes) | **`CacheAlignedArenaDualCsr` (`64 B`)** | **`21.60 B`** | **`8`** | **`135.43 Mops/s` (`+53.2%`)** | **Yes ($O(1)$ fwd + rev)** |
| `10^7` edges (`1M` nodes) | `DualCsrInlineEdgeProps` (`32 B/slot`) | `65.60 B` | `2` | `103.87 Mops/s` | Yes ($3.04\times$ larger RAM) |
| `5 x 10^7` edges (`5M` nodes) | `MutableAdjacencyList` | `48.59 B` | `2` (+ heap ptr chase) | `77.70 Mops/s` | Yes (`8.83 Mops/s` @ `50:50` R:W) |
| `5 x 10^7` edges (`5M` nodes) | `ForwardCsr` | `10.80 B` | `8` (forward only) | N/A | Forward-only |
| `5 x 10^7` edges (`5M` nodes) | **`CacheAlignedArenaDualCsr` (`64 B`)** | **`21.60 B`** | **`8`** | **`111.00 Mops/s` (`+42.9%`)** | **Yes ($+33.1\%$ vs inline)** |
| `5 x 10^7` edges (`5M` nodes) | `DualCsrInlineEdgeProps` (`32 B/slot`) | `65.60 B` | `2` | `83.41 Mops/s` | Yes (`3.28 GB` vs `1.08 GB`) |
| `10^8` edges (`10M` nodes) | **`CacheAlignedArenaDualCsr` (`64 B`)** | **`21.60 B`** | **`8`** | **`93.41 Mops/s`** | **Yes (`2.16 GB` total Dual-CSR)** |

### Default Hot-Tier Adjacency Crossover Policy (`recommend_hot_tier_layout`)

1. **General OLAP & Transactional HTAP (`100:0`, `95:5`, `80:20` read:write, `read_fraction >= 0.55`)**: **`CacheAlignedArenaDualCsr` (`64 B` aligned) + bounded delta write buffer** is the optimal default hot-tier layout — packing `8` `u64` neighbor IDs per `64 B` cache line ($4\times$ higher cache-line density than `32 B` property-inlined slots, $+30\%\text{--}33\%$ higher LLC-bound WCOJ intersection throughput at `10M`–`50M` edges, and $3.04\times$ lower memory footprint: `21.60 B/edge` vs `65.60 B/edge`).
2. **Write-Saturated Streaming (`50:50` read:write, `read_fraction < 0.55` without batch compaction)**: Keep writes in `MutableAdjacencyList` / delta write buffer until read ratio recovers above `0.55` or delta buffer crosses compaction watermark.
3. **Single-Hop Weighted Edge Scans (`edge_property_filter_rate > 0.75`, non-WCOJ)**: Only materialize `DualCsrInlineEdgeProps` on specialized weighted-shortest-path projections (`GraphProjections`), never on the primary multi-hop store.

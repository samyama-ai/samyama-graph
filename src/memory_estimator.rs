//! Version-pinned graph memory sizing estimator (`#2524`).
//!
//! Computes analytical steady-state and bulk-load peak memory footprints directly
//! from `GraphStore`'s in-memory data structures in this build (`crate::VERSION`):
//! - Node arena (`Vec<Vec<Node>>` + `HashSet<Label>` + run-encoded `label_index`)
//! - CSR topology (`FrozenAdjacency` outgoing/incoming offset + `(NodeId, EdgeId)`
//!   tables, `edge_endpoints`, `edge_type_ids`, and `edge_type_index`)
//! - `finish_bulk_load()` high-water mark (`DeltaAdjacency` write buffers live
//!   alongside `FrozenAdjacency` inside `compact_adjacency()` before
//!   `rebuild_edge_type_index()`)
//! - Columnar property store (`ColumnStore`: `IntData` 1,024-row frame-of-reference
//!   bit-packed blocks, `ColumnData<String>` dense/sparse `String` headers + UTF-8
//!   heap payloads, `ColumnData<f64>`, and `Other` map entries)
//! - HNSW vector index (`NDS-14`: `f32` / `fp16` / `int8` vector storage, HNSW
//!   multi-layer neighbour links + `Point` records, `current`/`exact` maps, and
//!   optional node-property `PropertyValue::Vector` storage)
//! - Secondary B-tree property indexes (`IndexManager`) and OEH hierarchy indexes
//!   (`HierarchyIndex`)
//! - Runtime profile (`server`, `workstation`, `edge`, `micro`) allocator overhead
//!   and optional RocksDB memtable/block-cache ceiling.

use std::io::{BufReader, Read};
use std::path::Path;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::graph::types::{EdgeId, EdgeType, Label, NodeId};
use crate::graph::{Node, PropertyValue};
use crate::index::catalog::IndexDefinition;
use crate::persistence::budget::{RuntimeProfile, StorageBudgetConfig};
use crate::snapshot::format::{SnapshotEdge, SnapshotHeader, SnapshotIndexCatalog, SnapshotNode};
use crate::snapshot::{open_lines, BoundedLines, MAX_LINE_BYTES};
use crate::vector::index::Quantization;

/// Vector quantization / element representation for HNSW memory sizing (`NDS-14`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VectorDtype {
    #[default]
    F32,
    Fp16,
    Int8,
}

impl VectorDtype {
    pub fn as_str(self) -> &'static str {
        match self {
            VectorDtype::F32 => "f32",
            VectorDtype::Fp16 => "fp16",
            VectorDtype::Int8 => "int8",
        }
    }

    pub fn bytes_per_element(self) -> u64 {
        match self {
            VectorDtype::F32 => 4,
            VectorDtype::Fp16 => 2,
            VectorDtype::Int8 => 1,
        }
    }

    pub fn per_vector_overhead(self) -> u64 {
        match self {
            VectorDtype::F32 | VectorDtype::Fp16 => 0,
            VectorDtype::Int8 => 4, // f32 scale per vector (#1974)
        }
    }
}

impl FromStr for VectorDtype {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "f32" | "float32" | "none" => Ok(VectorDtype::F32),
            "fp16" | "f16" | "float16" => Ok(VectorDtype::Fp16),
            "int8" | "i8" => Ok(VectorDtype::Int8),
            _ => Err(format!(
                "unknown vector_dtype {s:?}; expected one of f32, fp16, int8"
            )),
        }
    }
}

/// Workload and schema parameters for [`estimate`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryEstimateInput {
    pub nodes: u64,
    pub edges: u64,
    /// Average non-vector properties per node stored in `ColumnStore`.
    pub avg_props_per_node: f64,
    /// Average UTF-8 payload length of string properties (bytes).
    pub avg_string_bytes: f64,
    /// Share of `avg_props_per_node` that are `String` columns (`0.0..=1.0`);
    /// the remainder are modeled as numeric/temporal columns (`IntData` / `f64`).
    pub string_prop_ratio: f64,
    /// Effective bit width of integer/date columns in `IntData` (`0..=64`).
    pub avg_int_bit_width: u32,
    /// Average labels per node.
    pub avg_labels_per_node: f64,
    /// Average UTF-8 byte length of a node label name.
    pub avg_label_bytes: f64,
    /// Distinct relationship types in the graph (`edge_type_index` partitions).
    pub edge_types_count: u32,
    /// Average properties per edge (`0.0` for stub edges).
    pub avg_props_per_edge: f64,
    /// Number of vectors indexed in HNSW.
    pub vector_count: u64,
    /// Vector dimensionality `D`.
    pub vector_dim: u32,
    /// In-index vector precision (`f32`, `fp16`, `int8`).
    pub vector_dtype: VectorDtype,
    /// Whether vectors are also retained as `PropertyValue::Vector` on nodes
    /// (`4*D + 24` B payload + `Column::Other` slot per `NDS-14`).
    pub vector_stored_as_property: bool,
    /// Number of B-tree / unique-constraint indexed node properties.
    pub btree_indexed_props: u32,
    /// Number of declared OEH hierarchy indexes (`ADR-035`).
    pub hierarchy_count: u32,
    /// Runtime resource profile (`server`, `workstation`, `edge`, `micro`).
    #[serde(with = "profile_serde")]
    pub profile: RuntimeProfile,
    /// Include RocksDB memtable + block-cache ceiling for persistent deployments.
    pub include_rocksdb_budget: bool,
    /// Whether `reserve_nodes` / `reserve_edges` pre-sized outer `Vec`s (`true`)
    /// vs power-of-two `Vec::push` growth (`false`).
    pub reserved_capacity: bool,
}

mod profile_serde {
    use super::RuntimeProfile;
    use serde::{Deserialize, Deserializer, Serializer};
    use std::str::FromStr;

    pub fn serialize<S: Serializer>(p: &RuntimeProfile, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(p.as_str())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<RuntimeProfile, D::Error> {
        let raw = String::deserialize(d)?;
        RuntimeProfile::from_str(&raw).map_err(serde::de::Error::custom)
    }
}

impl Default for MemoryEstimateInput {
    fn default() -> Self {
        Self {
            nodes: 0,
            edges: 0,
            avg_props_per_node: 2.0,
            avg_string_bytes: 24.0,
            string_prop_ratio: 0.5,
            avg_int_bit_width: 32,
            avg_labels_per_node: 1.0,
            avg_label_bytes: 8.0,
            edge_types_count: 4,
            avg_props_per_edge: 0.0,
            vector_count: 0,
            vector_dim: 0,
            vector_dtype: VectorDtype::F32,
            vector_stored_as_property: false,
            btree_indexed_props: 0,
            hierarchy_count: 0,
            profile: RuntimeProfile::Server,
            include_rocksdb_budget: false,
            reserved_capacity: false,
        }
    }
}

/// Version-pinned memory sizing breakdown (`#2524`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryEstimate {
    pub engine_version: String,
    pub profile: String,
    pub nodes: u64,
    pub edges: u64,
    pub steady_rss_bytes: u64,
    pub peak_load_rss_bytes: u64,
    pub steady_heap_bytes: u64,
    pub peak_load_heap_bytes: u64,
    pub topology_bytes: u64,
    pub property_columns_bytes: u64,
    pub vector_index_bytes: u64,
    pub oeh_btree_index_bytes: u64,
    pub rocksdb_budget_bytes: u64,
    pub allocator_overhead_bytes: u64,
    pub steady_bytes_per_edge: Option<f64>,
    pub peak_bytes_per_edge: Option<f64>,
    pub recommended_ram_gib: f64,
}

impl MemoryEstimate {
    /// Human-readable multi-line sizing report for `samyama estimate-memory`.
    pub fn render_text(&self) -> String {
        let fmt_gib = |b: u64| format!("{:.2} GiB ({} B)", b as f64 / (1024.0 * 1024.0 * 1024.0), b);
        let mut out = String::new();
        out.push_str(&format!(
            "Samyama Memory Sizing Estimate (v{}, profile: {})\n",
            self.engine_version, self.profile
        ));
        out.push_str(&format!(
            "  Graph shape:            {} nodes, {} edges\n",
            self.nodes, self.edges
        ));
        out.push_str(&format!(
            "  Topology & arena:       {}\n",
            fmt_gib(self.topology_bytes)
        ));
        out.push_str(&format!(
            "  Property columns:       {}\n",
            fmt_gib(self.property_columns_bytes)
        ));
        out.push_str(&format!(
            "  Vector indexes (HNSW):  {}\n",
            fmt_gib(self.vector_index_bytes)
        ));
        out.push_str(&format!(
            "  OEH & B-tree indexes:   {}\n",
            fmt_gib(self.oeh_btree_index_bytes)
        ));
        if self.rocksdb_budget_bytes > 0 {
            out.push_str(&format!(
                "  RocksDB budget ceiling: {}\n",
                fmt_gib(self.rocksdb_budget_bytes)
            ));
        }
        out.push_str(&format!(
            "  Steady RSS estimate:    {}{}\n",
            fmt_gib(self.steady_rss_bytes),
            match self.steady_bytes_per_edge {
                Some(bpe) => format!(" [{bpe:.1} B/edge]"),
                None => String::new(),
            }
        ));
        out.push_str(&format!(
            "  Peak load RSS (HWM):    {}{}\n",
            fmt_gib(self.peak_load_rss_bytes),
            match self.peak_bytes_per_edge {
                Some(bpe) => format!(" [{bpe:.1} B/edge]"),
                None => String::new(),
            }
        ));
        out.push_str(&format!(
            "  Recommended host RAM:   {:.1} GiB (20% headroom over peak load)\n",
            self.recommended_ram_gib
        ));
        out
    }
}

/// Deterministic `std::vec::Vec` capacity after pushing `n` items (or `reserve`).
#[inline]
fn vec_capacity(n: u64, reserved: bool) -> u64 {
    if n == 0 {
        0
    } else if reserved {
        n
    } else if n <= 4 {
        4
    } else {
        n.checked_next_power_of_two().unwrap_or(n)
    }
}

/// `hashbrown::raw::RawTable` allocation size in bytes for `entries` elements
/// of `elem_bytes` each (load factor `7/8`, power-of-two bucket count, 1 control
/// byte per bucket + 16-byte group mirror).
#[inline]
fn hashbrown_table_bytes(entries: u64, elem_bytes: u64) -> u64 {
    if entries == 0 {
        return 0;
    }
    let min_buckets = (entries.saturating_mul(8) / 7).saturating_add(1);
    let buckets = min_buckets.checked_next_power_of_two().unwrap_or(min_buckets).max(4);
    buckets.saturating_mul(elem_bytes + 1).saturating_add(16)
}

/// `String` heap allocation bytes (`len == 0` allocates nothing).
#[inline]
fn string_heap_bytes(avg_len: f64) -> f64 {
    if avg_len <= 0.0 {
        0.0
    } else {
        avg_len
    }
}

/// Compute the version-pinned memory estimate for `input`.
pub fn estimate(input: &MemoryEstimateInput) -> MemoryEstimate {
    let n = input.nodes;
    let e = input.edges;
    let reserved = input.reserved_capacity;

    // ── 1. Topology & Node Arena ──────────────────────────────────────────────
    // `GraphStore::nodes` is `Vec<Vec<Node>>` with slot 0 unused (`len = N + 1`).
    // Each live node sits in a 1-element `Vec<Node>` (`capacity = 1`).
    let nodes_outer_slots = if n == 0 { 0 } else { vec_capacity(n + 1, reserved) };
    let nodes_outer_bytes = nodes_outer_slots * (std::mem::size_of::<Vec<Node>>() as u64);
    let nodes_inner_bytes = n * (std::mem::size_of::<Node>() as u64);

    // Per-node `labels: HashSet<Label>`:
    // An unlabelled node holds an empty `HashSet` (0 heap bytes). A node with
    // 1..=3 labels allocates a 4-bucket `hashbrown` table plus each `Label(String)`'s
    // heap bytes.
    let avg_labels = input.avg_labels_per_node.max(0.0);
    let per_node_label_set = if avg_labels <= 0.0 {
        0.0
    } else {
        let count = avg_labels.ceil() as u64;
        hashbrown_table_bytes(count, std::mem::size_of::<Label>() as u64) as f64
            + avg_labels * string_heap_bytes(input.avg_label_bytes)
    };
    let node_labels_bytes = (n as f64 * per_node_label_set).round() as u64;

    // Run-encoded `label_index` (`optimize_label_index`, #2488): contiguous bands
    // take ~64 B per label; scattered multi-label assignments average ~1 B/node.
    let label_index_bytes = if n == 0 || avg_labels <= 0.0 {
        0
    } else {
        256 + n / 2
    };

    // Frozen CSR (`frozen_outgoing` + `frozen_incoming`):
    // `offsets: Vec<u32>` of exact length `N + 2`, `edges: Vec<(NodeId, EdgeId)>`
    // of exact length `E`, in each direction.
    let frozen_csr_bytes = if e == 0 {
        0
    } else {
        let offsets_one_dir = (n + 2) * (std::mem::size_of::<u32>() as u64);
        let edges_one_dir = e * (std::mem::size_of::<(NodeId, EdgeId)>() as u64);
        2 * (offsets_one_dir + edges_one_dir)
    };

    // `edge_endpoints: Vec<(NodeId, NodeId)>` and `edge_type_ids: Vec<u16>`
    // (slot 0 is the dummy sentinel, so `len = E + 1`).
    let edge_arena_slots = if e == 0 { 0 } else { vec_capacity(e + 1, reserved) };
    let edge_endpoints_bytes =
        edge_arena_slots * (std::mem::size_of::<(NodeId, NodeId)>() as u64);
    let edge_type_ids_bytes = edge_arena_slots * (std::mem::size_of::<u16>() as u64);

    // `edge_type_index: HashMap<EdgeType, HashSet<EdgeId>>`, rebuilt after
    // `compact_adjacency()` by `rebuild_edge_type_index()`.
    let edge_type_index_bytes = if e == 0 {
        0
    } else {
        let t = (input.edge_types_count.max(1) as u64).min(e);
        let base_per_type = e / t;
        let rem = e % t;
        let mut sum = hashbrown_table_bytes(
            t,
            (std::mem::size_of::<EdgeType>() + std::mem::size_of::<std::collections::HashSet<EdgeId>>())
                as u64,
        );
        for i in 0..t {
            let entries = base_per_type + u64::from(i < rem);
            sum += hashbrown_table_bytes(entries, std::mem::size_of::<EdgeId>() as u64);
        }
        sum
    };

    // Planner catalog (`rebuild_catalog`: degree histograms & triple counts).
    let catalog_stats_bytes = if n == 0 && e == 0 { 0 } else { n * 8 + e * 6 };

    let topology_bytes = nodes_outer_bytes
        + nodes_inner_bytes
        + node_labels_bytes
        + label_index_bytes
        + frozen_csr_bytes
        + edge_endpoints_bytes
        + edge_type_ids_bytes
        + edge_type_index_bytes
        + catalog_stats_bytes;

    // ── 2. Columnar Property Store (`ColumnStore`) ────────────────────────────
    let props_per_node = input.avg_props_per_node.max(0.0);
    let str_ratio = input.string_prop_ratio.clamp(0.0, 1.0);
    let str_cols = props_per_node * str_ratio;
    let num_cols = props_per_node * (1.0 - str_ratio);

    // Dense `ColumnData<String>` holds `Vec<String>` (24 B header per slot, grown
    // via `Vec` doubling or exact span) + 1 presence bit per slot + UTF-8 heap bytes.
    let dense_slot_cap = vec_capacity(n, reserved) as f64;
    let per_string_col_bytes = if n == 0 {
        0.0
    } else {
        dense_slot_cap * (std::mem::size_of::<String>() as f64 + 0.125)
            + (n as f64) * string_heap_bytes(input.avg_string_bytes)
    };

    // Dense `IntData` (`packed.rs`, #2489) packs 1,024-row blocks at
    // `avg_int_bit_width` bits/row + 1 presence bit/row + ~64 B block header.
    let bit_w = (input.avg_int_bit_width.min(64) as f64).max(8.0);
    let blocks = ((n + 1023) / 1024) as f64;
    let per_num_col_bytes = if n == 0 {
        0.0
    } else {
        blocks * (64.0 + 128.0 + (1024.0 * bit_w) / 8.0)
    };

    // Edge properties (`avg_props_per_edge`), when full edges carry attributes:
    // stored in `edge_columns` + `edge_properties` map when non-zero.
    let edge_props = input.avg_props_per_edge.max(0.0);
    let edge_prop_bytes = if e == 0 || edge_props <= 0.0 {
        0
    } else {
        let per_edge_prop = 32.0 + str_ratio * string_heap_bytes(input.avg_string_bytes);
        (e as f64 * edge_props * per_edge_prop).round() as u64
    };

    // Optional node-property copy of vectors (`PropertyValue::Vector` in
    // `Column::Other(FxHashMap<usize, PropertyValue>)`, `NDS-14`):
    // bucket `(8 + size_of::<PropertyValue>() + 1)` + `Vec<f32>` (`4 * D`).
    let vector_prop_bytes = if input.vector_stored_as_property
        && input.vector_count > 0
        && input.vector_dim > 0
    {
        let map_bytes = hashbrown_table_bytes(
            input.vector_count,
            (std::mem::size_of::<usize>() + std::mem::size_of::<PropertyValue>()) as u64,
        );
        let payload_bytes = input.vector_count * (input.vector_dim as u64) * 4;
        map_bytes + payload_bytes
    } else {
        0
    };

    let property_columns_bytes = (str_cols * per_string_col_bytes + num_cols * per_num_col_bytes)
        .round() as u64
        + edge_prop_bytes
        + vector_prop_bytes;

    // ── 3. Vector Index (`VectorIndex::resident_bytes`, NDS-14) ───────────────
    let vector_index_bytes = if input.vector_count == 0 || input.vector_dim == 0 {
        0
    } else {
        let v = input.vector_count;
        let d = input.vector_dim as u64;
        let vec_payload = v
            * (d * input.vector_dtype.bytes_per_element()
                + input.vector_dtype.per_vector_overhead());
        // HNSW navigable graph (`Point` behind `Arc`, neighbour `RwLock<Vec<Vec<...>>>`,
        // and ~14.5 `Arc<PointWithOrder>` links of 44 B each after heuristic pruning at `M = 16`).
        let hnsw_graph = v * (168 + 638);
        // Bookkeeping maps (`current`, `exact`, `node_ids`, `point_ids`).
        let maps = hashbrown_table_bytes(v, 16)
            + hashbrown_table_bytes(v, 32)
            + vec_capacity(v, false) * (8 + 16 + 8);
        vec_payload + hnsw_graph + maps
    };

    // ── 4. B-Tree Property Indexes & OEH Hierarchy Indexes ────────────────────
    // Rust `BTreeMap<PropertyValue, HashSet<NodeId>>`: each indexed key occupies
    // `(PropertyValue 56 B + HashSet 48 B) = 104 B` in `LeafNode` (~65% average
    // B-tree node occupancy = ~160 B/key) plus its `HashSet<NodeId>` heap table
    // (~88 B) and cloned key string buffer.
    let btree_bytes = if n == 0 || input.btree_indexed_props == 0 {
        0
    } else {
        let per_indexed_entry = 256u64 + (str_ratio * input.avg_string_bytes.max(0.0)) as u64;
        (input.btree_indexed_props as u64) * n * per_indexed_entry
    };
    let oeh_bytes = if n == 0 || input.hierarchy_count == 0 {
        0
    } else {
        // OEH Euler-tour intervals + DAG parent/child CSR + measure array.
        (input.hierarchy_count as u64) * (n * 32 + e.min(n * 4) * 8)
    };
    let oeh_btree_index_bytes = btree_bytes + oeh_bytes;

    // ── 5. Steady Heap vs Bulk-Load Peak Heap (`finish_bulk_load`) ────────────
    let steady_heap_bytes =
        topology_bytes + property_columns_bytes + vector_index_bytes + oeh_btree_index_bytes;

    // Inside `finish_bulk_load()` -> `compact_adjacency()`:
    // `DeltaAdjacency` (`outgoing` + `incoming` sparse write buffers: two
    // `FxHashMap<usize, Vec<(NodeId, EdgeId)>>` maps + per-node `Vec` capacities
    // averaging ~1.35x `16 B` per edge) is live simultaneously with the newly
    // built `FrozenAdjacency`, BEFORE `outgoing.clear()` and BEFORE
    // `rebuild_edge_type_index()` allocates `edge_type_index`.
    let delta_bytes = if e == 0 {
        0
    } else {
        let active_nodes = n.min(e);
        let delta_maps = 2
            * hashbrown_table_bytes(
                active_nodes,
                (std::mem::size_of::<usize>() + std::mem::size_of::<Vec<(NodeId, EdgeId)>>())
                    as u64,
            );
        let delta_edge_vecs = (2.0 * (e as f64) * 16.0 * 1.35).round() as u64;
        delta_maps + delta_edge_vecs
    };
    let hwm_from_edges = if e == 0 {
        steady_heap_bytes
    } else {
        let hwm_during_compact =
            (steady_heap_bytes.saturating_sub(edge_type_index_bytes)) + delta_bytes;
        // Also account for `rebuild_edge_type_index()` parallel per-thread scratch
        // (~8% of `edge_type_index_bytes`) after `DeltaAdjacency` is dropped.
        let hwm_during_type_index = steady_heap_bytes + edge_type_index_bytes / 12;
        hwm_during_compact.max(hwm_during_type_index)
    };
    // Inside `finish_bulk_load()`, `rebuild_vector_index()` runs BEFORE
    // `compact_adjacency()` and `rebuild_edge_type_index()`: at that instant
    // `DeltaAdjacency` (not `FrozenAdjacency` or `edge_type_index`) is live,
    // all `V` vectors are staged into a `Vec<(NodeId, Vec<f32>)>` (`4 * D` B
    // payload + 32 B slot), and the new `VectorIndex` is constructed before
    // swapping over the previous one.
    let hwm_during_vector_rebuild = if vector_index_bytes > 0 {
        let v = input.vector_count;
        let d = input.vector_dim as u64;
        let staging_batch = v * (d * 4) + vec_capacity(v, false) * 32;
        let pre_compact_heap = steady_heap_bytes
            .saturating_sub(frozen_csr_bytes + edge_type_index_bytes)
            + delta_bytes;
        pre_compact_heap + vector_index_bytes + staging_batch
    } else {
        0
    };
    let peak_load_heap_bytes = hwm_from_edges.max(hwm_during_vector_rebuild);

    // ── 6. Allocator (`mimalloc`) Page Overhead & Optional RocksDB Budget ─────
    let rocksdb_budget_bytes = if input.include_rocksdb_budget {
        let cfg = StorageBudgetConfig::for_profile(input.profile);
        let cache = cfg.block_cache_bytes.unwrap_or(32 * 1024 * 1024 * 4);
        (cfg.memtable_ceiling_bytes() + cache) as u64
    } else {
        0
    };

    // `mimalloc` segment alignment & metadata overhead (~3.5% on multi-MB heaps).
    let allocator_overhead_bytes = (steady_heap_bytes as f64 * 0.035).round() as u64;
    let peak_allocator_overhead = (peak_load_heap_bytes as f64 * 0.035).round() as u64;

    let steady_rss_bytes =
        steady_heap_bytes + allocator_overhead_bytes + rocksdb_budget_bytes;
    let peak_load_rss_bytes =
        peak_load_heap_bytes + peak_allocator_overhead + rocksdb_budget_bytes;

    let steady_bytes_per_edge = (e > 0).then(|| steady_rss_bytes as f64 / e as f64);
    let peak_bytes_per_edge = (e > 0).then(|| peak_load_rss_bytes as f64 / e as f64);
    let recommended_ram_gib =
        ((peak_load_rss_bytes as f64 * 1.20) / (1024.0 * 1024.0 * 1024.0) * 100.0).ceil() / 100.0;

    MemoryEstimate {
        engine_version: crate::VERSION.to_string(),
        profile: input.profile.as_str().to_string(),
        nodes: n,
        edges: e,
        steady_rss_bytes,
        peak_load_rss_bytes,
        steady_heap_bytes,
        peak_load_heap_bytes,
        topology_bytes,
        property_columns_bytes,
        vector_index_bytes,
        oeh_btree_index_bytes,
        rocksdb_budget_bytes,
        allocator_overhead_bytes,
        steady_bytes_per_edge,
        peak_bytes_per_edge,
        recommended_ram_gib,
    }
}

/// Summary extracted by streaming a `.sgsnap` header, index declarations, and a
/// bounded prefix sample of node/edge records without loading the graph.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotProbeSummary {
    pub version: u32,
    pub sampled_nodes: u64,
    pub sampled_edges: u64,
    pub derived_input: MemoryEstimateInput,
    pub estimate: MemoryEstimate,
}

/// Inspect an unloaded `.sgsnap` file (v1, v2, or v3 Parquet tar) by reading its
/// header, index/hierarchy declarations, and up to `sample_limit` records.
pub fn probe_snapshot_file(
    path: impl AsRef<Path>,
    sample_limit: usize,
    profile: RuntimeProfile,
    include_rocksdb_budget: bool,
) -> Result<SnapshotProbeSummary, Box<dyn std::error::Error>> {
    let file = std::fs::File::open(path)?;
    probe_snapshot_reader(
        BufReader::new(file),
        sample_limit,
        profile,
        include_rocksdb_budget,
    )
}

/// Streaming `.sgsnap` probe over any [`Read`].
pub fn probe_snapshot_reader(
    reader: impl Read,
    sample_limit: usize,
    profile: RuntimeProfile,
    include_rocksdb_budget: bool,
) -> Result<SnapshotProbeSummary, Box<dyn std::error::Error>> {
    let sample_limit = sample_limit.max(64);
    let decoder = open_lines(reader)?;
    let mut lines = BoundedLines::new(BufReader::new(decoder), MAX_LINE_BYTES);

    let header_line = lines.next().ok_or("empty snapshot file: missing header")??;
    let header: SnapshotHeader = serde_json::from_str(&header_line)?;
    if header.format != "sgsnap" {
        return Err(format!(
            "invalid snapshot format: expected \"sgsnap\", got {:?}",
            header.format
        )
        .into());
    }

    let mut btree_indexed_props = 0u32;
    let mut hierarchy_count = 0u32;
    let mut declared_vector_dim = 0u32;
    let mut declared_vector_dtype = VectorDtype::F32;

    let mut sampled_nodes = 0u64;
    let mut sampled_edges = 0u64;
    let mut total_labels = 0u64;
    let mut total_label_bytes = 0u64;
    let mut total_non_vec_props = 0u64;
    let mut total_str_props = 0u64;
    let mut total_str_bytes = 0u64;
    let mut sampled_vec_nodes = 0u64;
    let mut observed_vec_dim = 0u32;
    let mut total_edge_props = 0u64;

    for line in lines {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        // Fast tag dispatch without full DOM parse when unnecessary.
        if trimmed.contains("\"t\":\"i\"") || trimmed.contains("\"t\": \"i\"") {
            if let Ok(cat) = serde_json::from_str::<SnapshotIndexCatalog>(trimmed) {
                for def in &cat.definitions {
                    match def {
                        IndexDefinition::Property { .. }
                        | IndexDefinition::UniqueConstraint { .. } => {
                            btree_indexed_props += 1;
                        }
                        IndexDefinition::Vector {
                            dimensions,
                            quantization,
                            ..
                        } => {
                            declared_vector_dim = (*dimensions) as u32;
                            declared_vector_dtype = match quantization {
                                Quantization::None => VectorDtype::F32,
                                Quantization::Fp16 => VectorDtype::Fp16,
                                Quantization::Int8 => VectorDtype::Int8,
                            };
                        }
                        IndexDefinition::Hierarchy { .. } => {
                            hierarchy_count += 1;
                        }
                        _ => {}
                    }
                }
                continue;
            }
        }
        if trimmed.contains("\"t\":\"h\"") || trimmed.contains("\"t\": \"h\"") {
            hierarchy_count += 1;
            continue;
        }
        if (trimmed.contains("\"t\":\"n\"") || trimmed.contains("\"t\": \"n\""))
            && (sampled_nodes as usize) < sample_limit
        {
            if let Ok(node) = serde_json::from_str::<SnapshotNode>(trimmed) {
                sampled_nodes += 1;
                total_labels += node.labels.len() as u64;
                total_label_bytes += node.labels.iter().map(|l| l.len() as u64).sum::<u64>();
                for val in node.props.values() {
                    if let Some(obj) = val.as_object() {
                        if obj.get("__type").and_then(|t| t.as_str()) == Some("Vector") {
                            if let Some(arr) = obj.get("value").and_then(|v| v.as_array()) {
                                sampled_vec_nodes += 1;
                                observed_vec_dim = observed_vec_dim.max(arr.len() as u32);
                                continue;
                            }
                        }
                    }
                    total_non_vec_props += 1;
                    if let Some(s) = val.as_str() {
                        total_str_props += 1;
                        total_str_bytes += s.len() as u64;
                    }
                }
                continue;
            }
        }
        if trimmed.contains("\"t\":\"e\"") || trimmed.contains("\"t\": \"e\"") {
            if (sampled_edges as usize) < sample_limit {
                if let Ok(edge) = serde_json::from_str::<SnapshotEdge>(trimmed) {
                    sampled_edges += 1;
                    total_edge_props += edge.props.len() as u64;
                }
            }
            if (sampled_nodes as usize) >= sample_limit && (sampled_edges as usize) >= sample_limit
            {
                break;
            }
        } else if (sampled_nodes as usize) >= sample_limit && header.edge_count == 0 {
            break;
        }
    }

    let avg_labels_per_node = if sampled_nodes > 0 {
        total_labels as f64 / sampled_nodes as f64
    } else if !header.labels.is_empty() {
        1.0
    } else {
        0.0
    };
    let avg_label_bytes = if total_labels > 0 {
        total_label_bytes as f64 / total_labels as f64
    } else if !header.labels.is_empty() {
        header.labels.iter().map(|l| l.len()).sum::<usize>() as f64 / header.labels.len() as f64
    } else {
        8.0
    };
    let avg_props_per_node = if sampled_nodes > 0 {
        total_non_vec_props as f64 / sampled_nodes as f64
    } else {
        0.0
    };
    let string_prop_ratio = if total_non_vec_props > 0 {
        total_str_props as f64 / total_non_vec_props as f64
    } else {
        0.0
    };
    let avg_string_bytes = if total_str_props > 0 {
        total_str_bytes as f64 / total_str_props as f64
    } else {
        0.0
    };
    let avg_props_per_edge = if sampled_edges > 0 {
        total_edge_props as f64 / sampled_edges as f64
    } else {
        0.0
    };

    let vec_dim = if declared_vector_dim > 0 {
        declared_vector_dim
    } else {
        observed_vec_dim
    };
    let vector_count = if sampled_nodes > 0 && sampled_vec_nodes > 0 {
        ((sampled_vec_nodes as f64 / sampled_nodes as f64) * header.node_count as f64).round()
            as u64
    } else {
        0
    };

    let derived_input = MemoryEstimateInput {
        nodes: header.node_count,
        edges: header.edge_count,
        avg_props_per_node,
        avg_string_bytes,
        string_prop_ratio,
        avg_int_bit_width: 32,
        avg_labels_per_node,
        avg_label_bytes,
        edge_types_count: (header.edge_types.len() as u32).max(1),
        avg_props_per_edge,
        vector_count,
        vector_dim: vec_dim,
        vector_dtype: declared_vector_dtype,
        vector_stored_as_property: sampled_vec_nodes > 0,
        btree_indexed_props,
        hierarchy_count,
        profile,
        include_rocksdb_budget,
        // `import_tenant` pushes nodes and edges dynamically via `Vec` growth.
        reserved_capacity: false,
    };
    let est = estimate(&derived_input);

    Ok(SnapshotProbeSummary {
        version: header.version,
        sampled_nodes,
        sampled_edges,
        derived_input,
        estimate: est,
    })
}

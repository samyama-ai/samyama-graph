//! Four adjacency layouts under one synthetic benchmark (`PERF-09` / `PERF-10`, `#2590`).
//!
//! A measurement harness, not a storage engine: nothing in the query path uses it.
//! Every bidirectional layout holds the same facts for each edge in both directions
//! (neighbour, edge id, type, weight), answers reads over its frozen part and its
//! write buffer, and applies a write in both directions, so the rows compare layout
//! and nothing else:
//! 1. [`MutableAdjacencyList`]: per-vertex heap `Vec`, one tuple per edge.
//! 2. [`ForwardCsrLayout`]: flat forward CSR, columnar. Forward direction only, so its
//!    footprint and write cost cover half of what the others do.
//! 3. [`CacheAlignedArenaDualCsr`]: forward and reverse CSR, columnar, with neighbour
//!    ids in 64-byte-aligned lines.
//! 4. [`DualCsrInlineEdgeProps`]: forward and reverse CSR with one 32-byte slot per edge.

use rustc_hash::FxHashMap;
use crate::clock::Instant;

use serde::{Deserialize, Serialize};

/// 64-byte L1/L2 hardware cache-line block holding 8 contiguous 64-bit vertex IDs (`64 B`).
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, Default)]
pub struct AlignedNeighborLine {
    pub lanes: [u64; 8],
}

/// 32-byte property-inlined adjacency entry (`2` entries per 64-byte cache line).
#[repr(C, align(32))]
#[derive(Debug, Clone, Copy, Default)]
pub struct InlinePropEdgeSlot {
    pub neighbor: u64,
    pub edge_id: u64,
    pub weight: i64,
    pub timestamp: i32,
    pub edge_type: u16,
    pub flags: u16,
}

/// Input directed edge tuple `(src, dst, edge_id, edge_type, weight, timestamp)`.
#[derive(Debug, Clone, Copy)]
pub struct RawBenchEdge {
    pub src: u32,
    pub dst: u32,
    pub edge_id: u64,
    pub edge_type: u16,
    pub weight: i64,
    pub timestamp: i32,
}

// ============================================================================
// Layout 1: Mutable Per-Vertex Adjacency List
// ============================================================================

pub struct MutableAdjacencyList {
    pub out_lists: Vec<Vec<(u64, u64, u16, i64)>>,
    pub in_lists: Vec<Vec<(u64, u64, u16, i64)>>,
    pub edge_count: usize,
}

impl MutableAdjacencyList {
    pub fn build(num_nodes: usize, edges: &[RawBenchEdge]) -> Self {
        let mut out_lists = vec![Vec::new(); num_nodes];
        let mut in_lists = vec![Vec::new(); num_nodes];
        for e in edges {
            let s = e.src as usize;
            let d = e.dst as usize;
            if s < num_nodes && d < num_nodes {
                out_lists[s].push((d as u64, e.edge_id, e.edge_type, e.weight));
                in_lists[d].push((s as u64, e.edge_id, e.edge_type, e.weight));
            }
        }
        for list in &mut out_lists {
            list.sort_unstable_by_key(|x| x.0);
        }
        for list in &mut in_lists {
            list.sort_unstable_by_key(|x| x.0);
        }
        Self {
            out_lists,
            in_lists,
            edge_count: edges.len(),
        }
    }

    pub fn insert_edge(&mut self, e: RawBenchEdge) {
        let s = e.src as usize;
        let d = e.dst as usize;
        if s < self.out_lists.len() && d < self.in_lists.len() {
            self.out_lists[s].push((d as u64, e.edge_id, e.edge_type, e.weight));
            self.in_lists[d].push((s as u64, e.edge_id, e.edge_type, e.weight));
            self.edge_count += 1;
        }
    }

    pub fn resident_bytes(&self) -> usize {
        let vec_headers = (self.out_lists.capacity() + self.in_lists.capacity())
            * std::mem::size_of::<Vec<(u64, u64, u16, i64)>>();
        let payload: usize = self
            .out_lists
            .iter()
            .chain(self.in_lists.iter())
            .map(|v| v.capacity() * std::mem::size_of::<(u64, u64, u16, i64)>())
            .sum();
        vec_headers + payload
    }
}

// ============================================================================
// Layout 2: Forward CSR + write delta
// ============================================================================

pub struct ForwardCsrLayout {
    pub offsets: Vec<u64>,
    pub targets: Vec<u64>,
    pub edge_ids: Vec<u64>,
    pub edge_types: Vec<u16>,
    pub weights: Vec<i64>,
    pub out_delta: Delta,
    pub edge_count: usize,
}

/// Edges written since a CSR was frozen, by the vertex they are read from.
pub type Delta = FxHashMap<u32, Vec<InlinePropEdgeSlot>>;

fn delta_bytes(d: &Delta) -> usize {
    d.capacity() * (std::mem::size_of::<(u32, Vec<InlinePropEdgeSlot>)>() + 1)
        + d.values()
            .map(|v| v.capacity() * std::mem::size_of::<InlinePropEdgeSlot>())
            .sum::<usize>()
}

fn delta_degree(d: &Delta, u: usize) -> usize {
    if d.is_empty() {
        return 0;
    }
    d.get(&(u as u32)).map_or(0, Vec::len)
}

fn slot_of(e: &RawBenchEdge, reverse: bool) -> InlinePropEdgeSlot {
    InlinePropEdgeSlot {
        neighbor: u64::from(if reverse { e.src } else { e.dst }),
        edge_id: e.edge_id,
        weight: e.weight,
        timestamp: e.timestamp,
        edge_type: e.edge_type,
        flags: 0,
    }
}

impl ForwardCsrLayout {
    pub fn build(num_nodes: usize, edges: &[RawBenchEdge]) -> Self {
        let (offsets, slots) = build_inline_half(num_nodes, edges, false);
        Self {
            offsets,
            targets: slots.iter().map(|s| s.neighbor).collect(),
            edge_ids: slots.iter().map(|s| s.edge_id).collect(),
            edge_types: slots.iter().map(|s| s.edge_type).collect(),
            weights: slots.iter().map(|s| s.weight).collect(),
            out_delta: Delta::default(),
            edge_count: slots.len(),
        }
    }

    pub fn insert_edge(&mut self, e: RawBenchEdge) {
        self.out_delta
            .entry(e.src)
            .or_default()
            .push(slot_of(&e, false));
        self.edge_count += 1;
    }

    #[inline]
    pub fn out_neighbors(&self, u: usize) -> &[u64] {
        let lo = self.offsets[u] as usize;
        let hi = self.offsets[u + 1] as usize;
        &self.targets[lo..hi]
    }

    pub fn resident_bytes(&self) -> usize {
        self.offsets.capacity() * 8
            + (self.targets.capacity() + self.edge_ids.capacity() + self.weights.capacity()) * 8
            + self.edge_types.capacity() * 2
            + delta_bytes(&self.out_delta)
    }
}

// ============================================================================
// Layout 3: 64-Byte Cache-Line-Aligned Arena Dual-CSR, Columnar
// ============================================================================

/// One direction of [`CacheAlignedArenaDualCsr`]. Position `i` of every array is the
/// same edge.
pub struct AlignedHalf {
    pub offsets: Vec<u64>,
    pub arena: Vec<AlignedNeighborLine>,
    pub edge_ids: Vec<u64>,
    pub types: Vec<u16>,
    pub weights: Vec<i64>,
}

impl AlignedHalf {
    fn build(num_nodes: usize, edges: &[RawBenchEdge], reverse: bool) -> Self {
        let (offsets, slots) = build_inline_half(num_nodes, edges, reverse);
        let mut arena = vec![AlignedNeighborLine::default(); slots.len().div_ceil(8)];
        for (i, s) in slots.iter().enumerate() {
            arena[i / 8].lanes[i % 8] = s.neighbor;
        }
        Self {
            offsets,
            arena,
            edge_ids: slots.iter().map(|s| s.edge_id).collect(),
            types: slots.iter().map(|s| s.edge_type).collect(),
            weights: slots.iter().map(|s| s.weight).collect(),
        }
    }

    #[inline]
    pub fn range(&self, u: usize) -> std::ops::Range<usize> {
        self.offsets[u] as usize..self.offsets[u + 1] as usize
    }

    #[inline]
    pub fn neighbors(&self, u: usize) -> &[u64] {
        let r = self.range(u);
        arena_slice(&self.arena, r.start, r.end)
    }

    fn resident_bytes(&self) -> usize {
        (self.offsets.capacity() + self.edge_ids.capacity() + self.weights.capacity()) * 8
            + self.arena.capacity() * std::mem::size_of::<AlignedNeighborLine>()
            + self.types.capacity() * 2
    }
}

pub struct CacheAlignedArenaDualCsr {
    pub out: AlignedHalf,
    pub inc: AlignedHalf,
    pub out_delta: Delta,
    pub in_delta: Delta,
    pub num_nodes: usize,
    pub edge_count: usize,
}

impl CacheAlignedArenaDualCsr {
    pub fn build(num_nodes: usize, edges: &[RawBenchEdge]) -> Self {
        Self {
            out: AlignedHalf::build(num_nodes, edges, false),
            inc: AlignedHalf::build(num_nodes, edges, true),
            out_delta: Delta::default(),
            in_delta: Delta::default(),
            num_nodes,
            edge_count: edges.len(),
        }
    }

    pub fn insert_edge(&mut self, e: RawBenchEdge) {
        self.out_delta
            .entry(e.src)
            .or_default()
            .push(slot_of(&e, false));
        self.in_delta
            .entry(e.dst)
            .or_default()
            .push(slot_of(&e, true));
        self.edge_count += 1;
    }

    #[inline]
    pub fn out_neighbors(&self, u: usize) -> &[u64] {
        self.out.neighbors(u)
    }

    #[inline]
    pub fn in_neighbors(&self, u: usize) -> &[u64] {
        self.inc.neighbors(u)
    }

    pub fn resident_bytes(&self) -> usize {
        self.out.resident_bytes()
            + self.inc.resident_bytes()
            + delta_bytes(&self.out_delta)
            + delta_bytes(&self.in_delta)
    }
}

#[inline]
fn arena_slice(arena: &[AlignedNeighborLine], lo: usize, hi: usize) -> &[u64] {
    if lo >= hi {
        return &[];
    }
    let total_lanes = arena.len() * 8;
    let hi_clamped = hi.min(total_lanes);
    if lo >= hi_clamped {
        return &[];
    }
    // SAFETY: `AlignedNeighborLine` is `#[repr(C, align(64))]` wrapping `[u64; 8]`,
    // so `arena.as_ptr().cast::<u64>()` points to `arena.len() * 8` contiguous initialized `u64`s.
    let flat: &[u64] =
        unsafe { std::slice::from_raw_parts(arena.as_ptr().cast::<u64>(), total_lanes) };
    &flat[lo..hi_clamped]
}

// ============================================================================
// Layout 4: Dual-CSR with Inline Edge Properties (32 B / slot, 2 / cache line)
// ============================================================================

pub struct DualCsrInlineEdgeProps {
    pub out_offsets: Vec<u64>,
    pub out_slots: Vec<InlinePropEdgeSlot>,
    pub in_offsets: Vec<u64>,
    pub in_slots: Vec<InlinePropEdgeSlot>,
    pub out_delta: Delta,
    pub in_delta: Delta,
    pub num_nodes: usize,
    pub edge_count: usize,
}

impl DualCsrInlineEdgeProps {
    pub fn build(num_nodes: usize, edges: &[RawBenchEdge]) -> Self {
        let (out_offsets, out_slots) = build_inline_half(num_nodes, edges, false);
        let (in_offsets, in_slots) = build_inline_half(num_nodes, edges, true);
        Self {
            out_offsets,
            out_slots,
            in_offsets,
            in_slots,
            out_delta: Delta::default(),
            in_delta: Delta::default(),
            num_nodes,
            edge_count: edges.len(),
        }
    }

    pub fn insert_edge(&mut self, e: RawBenchEdge) {
        self.out_delta
            .entry(e.src)
            .or_default()
            .push(slot_of(&e, false));
        self.in_delta
            .entry(e.dst)
            .or_default()
            .push(slot_of(&e, true));
        self.edge_count += 1;
    }

    #[inline]
    pub fn out_slots(&self, u: usize) -> &[InlinePropEdgeSlot] {
        let lo = self.out_offsets[u] as usize;
        let hi = self.out_offsets[u + 1] as usize;
        &self.out_slots[lo..hi]
    }

    #[inline]
    pub fn in_slots(&self, u: usize) -> &[InlinePropEdgeSlot] {
        let lo = self.in_offsets[u] as usize;
        let hi = self.in_offsets[u + 1] as usize;
        &self.in_slots[lo..hi]
    }

    pub fn resident_bytes(&self) -> usize {
        (self.out_offsets.capacity() + self.in_offsets.capacity()) * 8
            + (self.out_slots.capacity() + self.in_slots.capacity())
                * std::mem::size_of::<InlinePropEdgeSlot>()
            + delta_bytes(&self.out_delta)
            + delta_bytes(&self.in_delta)
    }
}

fn build_inline_half(
    num_nodes: usize,
    edges: &[RawBenchEdge],
    reverse: bool,
) -> (Vec<u64>, Vec<InlinePropEdgeSlot>) {
    let mut counts = vec![0u64; num_nodes];
    for e in edges {
        let k = if reverse {
            e.dst as usize
        } else {
            e.src as usize
        };
        if k < num_nodes {
            counts[k] += 1;
        }
    }
    let mut offsets = Vec::with_capacity(num_nodes + 1);
    offsets.push(0);
    let mut acc = 0u64;
    for &c in &counts {
        acc += c;
        offsets.push(acc);
    }
    let total = acc as usize;
    let mut slots = vec![InlinePropEdgeSlot::default(); total];
    let mut cursor = offsets[..num_nodes].to_vec();
    for e in edges {
        let k = if reverse {
            e.dst as usize
        } else {
            e.src as usize
        };
        if k < num_nodes {
            slots[cursor[k] as usize] = slot_of(e, reverse);
            cursor[k] += 1;
        }
    }
    for u in 0..num_nodes {
        let lo = offsets[u] as usize;
        let hi = offsets[u + 1] as usize;
        slots[lo..hi].sort_unstable_by_key(|s| s.neighbor);
    }
    (offsets, slots)
}

// ============================================================================
// Four-Layout Benchmark
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HotTierLayoutChoice {
    MutableAdjacencyList,
    ForwardCsr,
    CacheAlignedArenaDualCsr,
    DualCsrInlineEdgeProps,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LayoutBenchmarkRow {
    pub layout: HotTierLayoutChoice,
    pub num_nodes: usize,
    pub num_edges: usize,
    pub resident_bytes: usize,
    pub bytes_per_edge: f64,
    /// 64-byte cache lines the neighbour lists span per 1,000 two-hop expansions.
    /// Computed from list lengths and slot sizes; no hardware counter is read.
    pub cache_lines_per_1k_expands: usize,
    pub two_hop_expand_mops: f64,
    pub wcoj_triangle_mops: f64,
    pub inline_prop_filter_mops: f64,
    /// Mixed read:write throughput (`ops/sec`) at `(100:0, 95:5, 80:20, 50:50)`.
    pub rw_100_0_ops_sec: f64,
    pub rw_95_5_ops_sec: f64,
    pub rw_80_20_ops_sec: f64,
    pub rw_50_50_ops_sec: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FourLayoutCrossoverReport {
    pub num_nodes: usize,
    pub num_edges: usize,
    pub rows: Vec<LayoutBenchmarkRow>,
    pub checksum: u64,
}

/// Generate deterministic power-law / LDBC-like skewed directed edges in O(E) time.
pub fn generate_skewed_benchmark_edges(num_nodes: usize, num_edges: usize) -> Vec<RawBenchEdge> {
    let n = num_nodes.max(4) as u64;
    let hub_pool = (n / 20).max(2); // 5% hub vertices absorb ~60% of incident edges
    let mut out = Vec::with_capacity(num_edges);
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    for i in 0..num_edges {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let src = if (i % 5) < 3 {
            (state % hub_pool) as u32
        } else {
            (state % n) as u32
        };
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let mut dst = if (i % 4) == 0 {
            (state % hub_pool) as u32
        } else {
            (state % n) as u32
        };
        if dst == src {
            dst = ((dst as u64 + 1) % n) as u32;
        }
        out.push(RawBenchEdge {
            src,
            dst,
            edge_id: (i as u64) + 1,
            edge_type: (i % 4) as u16,
            weight: ((i % 100) as i64) + 1,
            timestamp: 1_700_000_000 + (i as i32 % 86_400),
        });
    }
    out
}

/// Run the 4-layout storage benchmark across `100:0`, `95:5`, `80:20`, and `50:50`
/// read:write mixes, topology-only 2-hop `Expand`, Leapfrog WCOJ triangle intersection,
/// and edge-property-filtered traversal (`#2590` Deliverable 2).
pub fn run_four_layout_crossover_benchmark(
    num_nodes: usize,
    num_edges: usize,
    probe_ops: usize,
) -> FourLayoutCrossoverReport {
    let edges = generate_skewed_benchmark_edges(num_nodes, num_edges);
    let probes = probe_ops.max(256);
    let mut checksum = 0u64;

    // 1. MutableAdjacencyList
    let mut adj = MutableAdjacencyList::build(num_nodes, &edges);
    let adj_bytes = adj.resident_bytes();
    let (adj_2hop, c1, adj_cl) = bench_adj_two_hop(&adj, probes);
    let (adj_tri, c2) = bench_adj_triangle(&adj, probes / 2);
    let (adj_prop, c3) = bench_adj_prop_filter(&adj, probes);
    let adj_rw100 = adj_2hop;
    let adj_rw95 = bench_adj_mixed(&mut adj, probes, 5);
    let adj_rw80 = bench_adj_mixed(&mut adj, probes, 20);
    let adj_rw50 = bench_adj_mixed(&mut adj, probes, 50);
    checksum = checksum.wrapping_add(c1).wrapping_add(c2).wrapping_add(c3);
    drop(adj);

    // 2. ForwardCsrLayout
    let mut fcsr = ForwardCsrLayout::build(num_nodes, &edges);
    let fcsr_bytes = fcsr.resident_bytes();
    let (fcsr_2hop, c4, fcsr_cl) = bench_fcsr_two_hop(&fcsr, probes);
    // Forward-only CSR lacks reverse CSR index: WCOJ incoming intersection must scan or maintain reverse map
    let (fcsr_tri, c5) = bench_fcsr_triangle(&fcsr, (probes / 8).max(64));
    let (fcsr_prop, c12) = bench_fcsr_prop_filter(&fcsr, probes);
    let fcsr_rw100 = fcsr_2hop;
    let fcsr_rw95 = bench_fcsr_mixed(&mut fcsr, probes, 5);
    let fcsr_rw80 = bench_fcsr_mixed(&mut fcsr, probes, 20);
    let fcsr_rw50 = bench_fcsr_mixed(&mut fcsr, probes, 50);
    checksum = checksum.wrapping_add(c4).wrapping_add(c5).wrapping_add(c12);
    drop(fcsr);

    // 3. CacheAlignedArenaDualCsr
    let mut dual = CacheAlignedArenaDualCsr::build(num_nodes, &edges);
    let dual_bytes = dual.resident_bytes();
    let (dual_2hop, c6, dual_cl) = bench_dual_two_hop(&dual, probes);
    let (dual_tri, c7) = bench_dual_triangle(&dual, probes / 2);
    let (dual_prop, c8) = bench_dual_prop_filter(&dual, probes);
    let dual_rw100 = dual_2hop;
    let dual_rw95 = bench_dual_mixed(&mut dual, probes, 5);
    let dual_rw80 = bench_dual_mixed(&mut dual, probes, 20);
    let dual_rw50 = bench_dual_mixed(&mut dual, probes, 50);
    checksum = checksum.wrapping_add(c6).wrapping_add(c7).wrapping_add(c8);
    drop(dual);

    // 4. DualCsrInlineEdgeProps (32 B / slot, 2 neighbors / cache line)
    let mut inl = DualCsrInlineEdgeProps::build(num_nodes, &edges);
    let inl_bytes = inl.resident_bytes();
    let (inl_2hop, c9, inl_cl) = bench_inline_two_hop(&inl, probes);
    let (inl_tri, c10) = bench_inline_triangle(&inl, probes / 2);
    let (inl_prop, c11) = bench_inline_prop_filter(&inl, probes);
    let inl_rw100 = inl_2hop;
    let inl_rw95 = bench_inline_mixed(&mut inl, probes, 5);
    let inl_rw80 = bench_inline_mixed(&mut inl, probes, 20);
    let inl_rw50 = bench_inline_mixed(&mut inl, probes, 50);
    checksum = checksum
        .wrapping_add(c9)
        .wrapping_add(c10)
        .wrapping_add(c11);
    drop(inl);

    let e_f = num_edges.max(1) as f64;
    let rows = vec![
        LayoutBenchmarkRow {
            layout: HotTierLayoutChoice::MutableAdjacencyList,
            num_nodes,
            num_edges,
            resident_bytes: adj_bytes,
            bytes_per_edge: (adj_bytes as f64) / e_f,
            cache_lines_per_1k_expands: adj_cl,
            two_hop_expand_mops: adj_2hop / 1e6,
            wcoj_triangle_mops: adj_tri / 1e6,
            inline_prop_filter_mops: adj_prop / 1e6,
            rw_100_0_ops_sec: adj_rw100,
            rw_95_5_ops_sec: adj_rw95,
            rw_80_20_ops_sec: adj_rw80,
            rw_50_50_ops_sec: adj_rw50,
        },
        LayoutBenchmarkRow {
            layout: HotTierLayoutChoice::ForwardCsr,
            num_nodes,
            num_edges,
            resident_bytes: fcsr_bytes,
            bytes_per_edge: (fcsr_bytes as f64) / e_f,
            cache_lines_per_1k_expands: fcsr_cl,
            two_hop_expand_mops: fcsr_2hop / 1e6,
            wcoj_triangle_mops: fcsr_tri / 1e6,
            inline_prop_filter_mops: fcsr_prop / 1e6,
            rw_100_0_ops_sec: fcsr_rw100,
            rw_95_5_ops_sec: fcsr_rw95,
            rw_80_20_ops_sec: fcsr_rw80,
            rw_50_50_ops_sec: fcsr_rw50,
        },
        LayoutBenchmarkRow {
            layout: HotTierLayoutChoice::CacheAlignedArenaDualCsr,
            num_nodes,
            num_edges,
            resident_bytes: dual_bytes,
            bytes_per_edge: (dual_bytes as f64) / e_f,
            cache_lines_per_1k_expands: dual_cl,
            two_hop_expand_mops: dual_2hop / 1e6,
            wcoj_triangle_mops: dual_tri / 1e6,
            inline_prop_filter_mops: dual_prop / 1e6,
            rw_100_0_ops_sec: dual_rw100,
            rw_95_5_ops_sec: dual_rw95,
            rw_80_20_ops_sec: dual_rw80,
            rw_50_50_ops_sec: dual_rw50,
        },
        LayoutBenchmarkRow {
            layout: HotTierLayoutChoice::DualCsrInlineEdgeProps,
            num_nodes,
            num_edges,
            resident_bytes: inl_bytes,
            bytes_per_edge: (inl_bytes as f64) / e_f,
            cache_lines_per_1k_expands: inl_cl,
            two_hop_expand_mops: inl_2hop / 1e6,
            wcoj_triangle_mops: inl_tri / 1e6,
            inline_prop_filter_mops: inl_prop / 1e6,
            rw_100_0_ops_sec: inl_rw100,
            rw_95_5_ops_sec: inl_rw95,
            rw_80_20_ops_sec: inl_rw80,
            rw_50_50_ops_sec: inl_rw50,
        },
    ];

    FourLayoutCrossoverReport {
        num_nodes,
        num_edges,
        rows,
        checksum,
    }
}

fn bench_adj_two_hop(adj: &MutableAdjacencyList, ops: usize) -> (f64, u64, usize) {
    let n = adj.out_lists.len().max(1);
    let t0 = Instant::now();
    let mut visited = 0u64;
    let mut lines = 0usize;
    for i in 0..ops {
        let u = i.wrapping_mul(2654435761) % n;
        let l1 = &adj.out_lists[u];
        lines += 1 + (l1.len() * 32).div_ceil(64);
        for &(v, _, _, _) in l1.iter().take(16) {
            let l2 = &adj.out_lists[(v as usize) % n];
            lines += 1 + (l2.len().min(16) * 32).div_ceil(64);
            visited = visited.wrapping_add(l2.len() as u64);
        }
    }
    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    let cl_per_1k = (lines * 1000) / ops.max(1);
    ((visited.max(ops as u64) as f64) / secs, visited, cl_per_1k)
}

fn bench_adj_triangle(adj: &MutableAdjacencyList, ops: usize) -> (f64, u64) {
    let n = adj.out_lists.len().max(1);
    let t0 = Instant::now();
    let mut hits = 0u64;
    let mut probes = 0u64;
    for i in 0..ops.max(1) {
        let a = ((i as u64).wrapping_mul(11400714819323198485) % n as u64) as usize;
        let Some(&(b_u64, _, _, _)) = adj.out_lists[a].first() else {
            continue;
        };
        let b = (b_u64 as usize) % n;
        let la = &adj.out_lists[a];
        let lb = &adj.in_lists[b];
        let mut ia = 0usize;
        let mut ib = 0usize;
        while ia < la.len() && ib < lb.len() {
            probes += 1;
            match la[ia].0.cmp(&lb[ib].0) {
                std::cmp::Ordering::Less => ia += 1,
                std::cmp::Ordering::Greater => ib += 1,
                std::cmp::Ordering::Equal => {
                    hits += 1;
                    ia += 1;
                    ib += 1;
                }
            }
        }
    }
    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    ((probes.max(1) as f64) / secs, hits)
}

fn bench_adj_prop_filter(adj: &MutableAdjacencyList, ops: usize) -> (f64, u64) {
    let n = adj.out_lists.len().max(1);
    let t0 = Instant::now();
    let mut kept = 0u64;
    let mut scanned = 0u64;
    for i in 0..ops {
        let u = i.wrapping_mul(2654435761) % n;
        for &(_, _, _, w) in &adj.out_lists[u] {
            scanned += 1;
            if w > 50 {
                kept += 1;
            }
        }
    }
    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    ((scanned.max(1) as f64) / secs, kept)
}

fn bench_adj_mixed(adj: &mut MutableAdjacencyList, ops: usize, write_pct: usize) -> f64 {
    let n = adj.out_lists.len().max(2);
    let t0 = Instant::now();
    let mut acc = 0u64;
    for i in 0..ops {
        if (i % 100) < write_pct {
            adj.insert_edge(RawBenchEdge {
                src: (i % n) as u32,
                dst: (i.wrapping_mul(7).wrapping_add(1) % n) as u32,
                edge_id: (adj.edge_count + 1) as u64,
                edge_type: 0,
                weight: 42,
                timestamp: 1_700_000_100,
            });
        } else {
            let u = i.wrapping_mul(2654435761) % n;
            acc = acc.wrapping_add(adj.out_lists[u].len() as u64);
        }
    }
    std::hint::black_box(acc);
    (ops as f64) / t0.elapsed().as_secs_f64().max(1e-9)
}

fn bench_fcsr_two_hop(csr: &ForwardCsrLayout, ops: usize) -> (f64, u64, usize) {
    let n = csr.offsets.len().saturating_sub(1).max(1);
    let t0 = Instant::now();
    let mut visited = 0u64;
    let mut lines = 0usize;
    for i in 0..ops {
        let u = i.wrapping_mul(2654435761) % n;
        let l1 = csr.out_neighbors(u);
        lines += (l1.len() * 8).div_ceil(64).max(1);
        for &v in l1.iter().take(16) {
            let l2 = csr.out_neighbors((v as usize) % n);
            lines += (l2.len().min(16) * 8).div_ceil(64).max(1);
            visited = visited.wrapping_add(l2.len() as u64);
        }
    }
    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    let cl_per_1k = (lines * 1000) / ops.max(1);
    ((visited.max(ops as u64) as f64) / secs, visited, cl_per_1k)
}

fn bench_fcsr_triangle(csr: &ForwardCsrLayout, ops: usize) -> (f64, u64) {
    let n = csr.offsets.len().saturating_sub(1).max(1);
    let t0 = Instant::now();
    let mut hits = 0u64;
    let mut probes = 0u64;
    for i in 0..ops.max(1) {
        let a = i.wrapping_mul(2654435761) % n;
        let la = csr.out_neighbors(a);
        let Some(&b_u64) = la.first() else { continue };
        let lb = csr.out_neighbors((b_u64 as usize) % n);
        // Without reverse CSR, closing `a -> b -> c` against `a -> c` still requires forward probe per `c`
        for &c in lb.iter().take(32) {
            probes += (la.len().ilog2().max(1)) as u64;
            if la.binary_search(&c).is_ok() {
                hits += 1;
            }
        }
    }
    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    ((probes.max(1) as f64) / secs, hits)
}

fn bench_fcsr_prop_filter(csr: &ForwardCsrLayout, ops: usize) -> (f64, u64) {
    let n = csr.offsets.len().saturating_sub(1).max(1);
    let t0 = Instant::now();
    let mut kept = 0u64;
    let mut scanned = 0u64;
    for i in 0..ops {
        let u = i.wrapping_mul(2654435761) % n;
        for &w in &csr.weights[csr.offsets[u] as usize..csr.offsets[u + 1] as usize] {
            scanned += 1;
            if w > 50 {
                kept += 1;
            }
        }
    }
    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    ((scanned.max(1) as f64) / secs, kept)
}

fn bench_fcsr_mixed(csr: &mut ForwardCsrLayout, ops: usize, write_pct: usize) -> f64 {
    let n = csr.offsets.len().saturating_sub(1).max(2);
    let t0 = Instant::now();
    let mut acc = 0u64;
    for i in 0..ops {
        if (i % 100) < write_pct {
            csr.insert_edge(RawBenchEdge {
                src: (i % n) as u32,
                dst: (i.wrapping_mul(7).wrapping_add(1) % n) as u32,
                edge_id: (csr.edge_count + 1) as u64,
                edge_type: 0,
                weight: 42,
                timestamp: 1_700_000_100,
            });
        } else {
            let u = i.wrapping_mul(2654435761) % n;
            acc = acc.wrapping_add(
                (csr.out_neighbors(u).len() + delta_degree(&csr.out_delta, u)) as u64,
            );
        }
    }
    std::hint::black_box(acc);
    (ops as f64) / t0.elapsed().as_secs_f64().max(1e-9)
}

fn bench_dual_two_hop(dual: &CacheAlignedArenaDualCsr, ops: usize) -> (f64, u64, usize) {
    let n = dual.num_nodes.max(1);
    let t0 = Instant::now();
    let mut visited = 0u64;
    let mut lines = 0usize;
    for i in 0..ops {
        let u = i.wrapping_mul(2654435761) % n;
        let l1 = dual.out_neighbors(u);
        lines += (l1.len() * 8).div_ceil(64).max(1);
        for &v in l1.iter().take(16) {
            let l2 = dual.out_neighbors((v as usize) % n);
            lines += (l2.len().min(16) * 8).div_ceil(64).max(1);
            visited = visited.wrapping_add(l2.len() as u64);
        }
    }
    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    let cl_per_1k = (lines * 1000) / ops.max(1);
    ((visited.max(ops as u64) as f64) / secs, visited, cl_per_1k)
}

fn bench_dual_triangle(dual: &CacheAlignedArenaDualCsr, ops: usize) -> (f64, u64) {
    let n = dual.num_nodes.max(1);
    let t0 = Instant::now();
    let mut hits = 0u64;
    let mut probes = 0u64;
    for i in 0..ops.max(1) {
        let a = ((i as u64).wrapping_mul(11400714819323198485) % n as u64) as usize;
        let la = dual.out_neighbors(a);
        let Some(&b_u64) = la.first() else { continue };
        let lb = dual.in_neighbors((b_u64 as usize) % n);
        let mut ia = 0usize;
        let mut ib = 0usize;
        while ia < la.len() && ib < lb.len() {
            probes += 1;
            match la[ia].cmp(&lb[ib]) {
                std::cmp::Ordering::Less => ia += 1,
                std::cmp::Ordering::Greater => ib += 1,
                std::cmp::Ordering::Equal => {
                    hits += 1;
                    ia += 1;
                    ib += 1;
                }
            }
        }
    }
    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    ((probes.max(1) as f64) / secs, hits)
}

fn bench_dual_prop_filter(dual: &CacheAlignedArenaDualCsr, ops: usize) -> (f64, u64) {
    let n = dual.num_nodes.max(1);
    let t0 = Instant::now();
    let mut kept = 0u64;
    let mut scanned = 0u64;
    for i in 0..ops {
        let u = i.wrapping_mul(2654435761) % n;
        for &w in &dual.out.weights[dual.out.range(u)] {
            scanned += 1;
            if w > 50 {
                kept += 1;
            }
        }
    }
    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    ((scanned.max(1) as f64) / secs, kept)
}

fn bench_dual_mixed(dual: &mut CacheAlignedArenaDualCsr, ops: usize, write_pct: usize) -> f64 {
    let n = dual.num_nodes.max(2);
    let t0 = Instant::now();
    let mut acc = 0u64;
    for i in 0..ops {
        if (i % 100) < write_pct {
            dual.insert_edge(RawBenchEdge {
                src: (i % n) as u32,
                dst: (i.wrapping_mul(7).wrapping_add(1) % n) as u32,
                edge_id: (dual.edge_count + 1) as u64,
                edge_type: 0,
                weight: 42,
                timestamp: 1_700_000_100,
            });
        } else {
            let u = i.wrapping_mul(2654435761) % n;
            acc = acc.wrapping_add(
                (dual.out_neighbors(u).len() + delta_degree(&dual.out_delta, u)) as u64,
            );
        }
    }
    std::hint::black_box(acc);
    (ops as f64) / t0.elapsed().as_secs_f64().max(1e-9)
}

fn bench_inline_two_hop(inl: &DualCsrInlineEdgeProps, ops: usize) -> (f64, u64, usize) {
    let n = inl.num_nodes.max(1);
    let t0 = Instant::now();
    let mut visited = 0u64;
    let mut lines = 0usize;
    for i in 0..ops {
        let u = i.wrapping_mul(2654435761) % n;
        let l1 = inl.out_slots(u);
        lines += (l1.len() * 32).div_ceil(64).max(1);
        for slot in l1.iter().take(16) {
            let l2 = inl.out_slots((slot.neighbor as usize) % n);
            lines += (l2.len().min(16) * 32).div_ceil(64).max(1);
            visited = visited.wrapping_add(l2.len() as u64);
        }
    }
    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    let cl_per_1k = (lines * 1000) / ops.max(1);
    ((visited.max(ops as u64) as f64) / secs, visited, cl_per_1k)
}

fn bench_inline_triangle(inl: &DualCsrInlineEdgeProps, ops: usize) -> (f64, u64) {
    let n = inl.num_nodes.max(1);
    let t0 = Instant::now();
    let mut hits = 0u64;
    let mut probes = 0u64;
    for i in 0..ops.max(1) {
        let a = ((i as u64).wrapping_mul(11400714819323198485) % n as u64) as usize;
        let la = inl.out_slots(a);
        let Some(first) = la.first() else { continue };
        let lb = inl.in_slots((first.neighbor as usize) % n);
        let mut ia = 0usize;
        let mut ib = 0usize;
        while ia < la.len() && ib < lb.len() {
            probes += 1;
            match la[ia].neighbor.cmp(&lb[ib].neighbor) {
                std::cmp::Ordering::Less => ia += 1,
                std::cmp::Ordering::Greater => ib += 1,
                std::cmp::Ordering::Equal => {
                    hits += 1;
                    ia += 1;
                    ib += 1;
                }
            }
        }
    }
    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    ((probes.max(1) as f64) / secs, hits)
}

fn bench_inline_prop_filter(inl: &DualCsrInlineEdgeProps, ops: usize) -> (f64, u64) {
    let n = inl.num_nodes.max(1);
    let t0 = Instant::now();
    let mut kept = 0u64;
    let mut scanned = 0u64;
    for i in 0..ops {
        let u = i.wrapping_mul(2654435761) % n;
        for s in inl.out_slots(u) {
            scanned += 1;
            if s.weight > 50 {
                kept += 1;
            }
        }
    }
    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    ((scanned.max(1) as f64) / secs, kept)
}

fn bench_inline_mixed(inl: &mut DualCsrInlineEdgeProps, ops: usize, write_pct: usize) -> f64 {
    let n = inl.num_nodes.max(2);
    let t0 = Instant::now();
    let mut acc = 0u64;
    for i in 0..ops {
        if (i % 100) < write_pct {
            inl.insert_edge(RawBenchEdge {
                src: (i % n) as u32,
                dst: (i.wrapping_mul(7).wrapping_add(1) % n) as u32,
                edge_id: (inl.edge_count + 1) as u64,
                edge_type: 0,
                weight: 42,
                timestamp: 1_700_000_100,
            });
        } else {
            let u = i.wrapping_mul(2654435761) % n;
            acc =
                acc.wrapping_add((inl.out_slots(u).len() + delta_degree(&inl.out_delta, u)) as u64);
        }
    }
    std::hint::black_box(acc);
    (ops as f64) / t0.elapsed().as_secs_f64().max(1e-9)
}

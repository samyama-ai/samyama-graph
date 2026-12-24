//! # HNSW Vector Index Implementation
//!
//! ## How HNSW works
//!
//! HNSW (Hierarchical Navigable Small World) builds a proximity graph with multiple
//! layers. Each node is assigned a random maximum layer (exponentially distributed —
//! most nodes live only on layer 0, few reach the top). Insertion connects the new
//! point to its nearest neighbors on each layer. Search starts at the top layer's
//! entry point and greedily descends, refining the candidate set at each level.
//!
//! ## Key parameters
//!
//! - **`m`** (max connections per node): Controls graph density. Higher m = better recall
//!   but more memory and slower insertion. Typical values: 12-48. Layer 0 uses `2*m`
//!   connections.
//! - **`ef_construction`** (search width during insertion): How many candidates to
//!   consider when connecting a new node. Higher = better graph quality but slower build.
//!   Typical values: 100-400.
//! - **`ef_search`** (search width during query): How many candidates to track during
//!   search. Higher = better recall but slower queries. Must be >= k (number of results).
//!   This is the main recall-vs-speed knob at query time.
//!
//! ## Distance trait
//!
//! Rust's trait system enables polymorphic distance computation. The `hnsw_rs` crate
//! defines a `Distance<T>` trait, and this module implements it with `CosineDistance`
//! and `InnerProductDistance` structs. This allows the same HNSW data structure to work
//! with different distance metrics without runtime dispatch overhead (monomorphization).
//!
//! ## Cosine distance formula
//!
//! `cosine_distance(a, b) = 1 - (a . b) / (||a|| * ||b||)`
//!
//! This measures angular distance between vectors:
//! - **0** = identical direction (parallel vectors)
//! - **1** = orthogonal (perpendicular, no similarity)
//! - **2** = opposite direction (anti-correlated)
//!
//! ## Persistence strategy
//!
//! The HNSW graph holds the only copy of each vector (#1973). The index keeps,
//! per entry, the node it belongs to and where the graph put it, and reads the
//! values back from the graph's points: by position for an exact match, and by
//! walking the graph's point list for a scan or a dump. Until #1973 a second
//! copy was kept beside the graph for persistence, doubling the vector memory.
//! On serialization the current vectors are read from the graph and saved via
//! `bincode`; on load a fresh HNSW index is constructed and they are re-inserted.
//! A checkpoint generation also carries the graph itself (`graph_io`), and
//! recovery from a verified one reloads it without re-inserting (#1973).

use crate::graph::NodeId;
use crate::vector::distance;
use crate::vector::exact::{self, ExactBackend};
use half::f16;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use crate::vector::hnsw::*;
use thiserror::Error;

/// Graph dump and reload for checkpoints (#1973).
#[cfg(feature = "hnsw")]
pub(crate) mod graph_io;
#[cfg(not(feature = "hnsw"))]
#[path = "index/graph_io_absent.rs"]
pub(crate) mod graph_io;
/// The inverted-file index kind (#1975).
pub mod ivf;

/// Vector index errors
#[derive(Error, Debug)]
pub enum VectorError {
    #[error("Index error: {0}")]
    IndexError(String),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    // Naming only the two numbers left the caller reading it as "my embedding is
    // the wrong size", when the usual cause is an index configured with a
    // dimension nobody chose -- CREATE VECTOR INDEX defaults to 1536 when
    // `dimensions` is omitted (#474). Point at the index configuration, since
    // that is the side that is adjustable and the side that is usually wrong.
    #[error("Dimension mismatch: the index expects {expected}-dimensional vectors, got {got}. \
Set the index dimension with CREATE VECTOR INDEX ... OPTIONS {{dimensions: {got}}} \
(the default is 1536 when `dimensions` is omitted).")]
    DimensionMismatch { expected: usize, got: usize },

    #[error("Search failed: {0}")]
    SearchFailed(String),
}

pub type VectorResult<T> = Result<T, VectorError>;

/// Distance metric for vector search
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DistanceMetric {
    /// L2 (Euclidean) distance
    L2,
    /// Cosine similarity
    Cosine,
    /// Inner product
    InnerProduct,
}

impl DistanceMetric {
    /// The distance between two vectors, as an index declared with this
    /// metric reports it: `1 - cos` for cosine, the Euclidean distance for
    /// L2, `1 - a.b` for inner product. Computed by the index's own kernel,
    /// so it is the number a search would report for the same pair. The
    /// caller checks that the lengths agree.
    pub fn distance(self, a: &[f32], b: &[f32]) -> f32 {
        let kernel = MetricDistance(self);
        kernel.reported(kernel.eval(a, b))
    }

    /// The Neo4j 5 similarity score for a distance this metric reports
    /// (#1980). Higher is better, and it falls as the distance grows, so
    /// nearest-first is also highest-score-first:
    ///
    /// | metric | distance `d` | score |
    /// |---|---|---|
    /// | cosine | `1 - cos` | `(1 + cos) / 2` = `1 - d/2`, in [0, 1] |
    /// | L2 | Euclidean `d` | `1 / (1 + d²)`, in (0, 1] |
    /// | inner product | `1 - a.b` | `(1 + a.b) / 2` = `1 - d/2` |
    ///
    /// Cosine and L2 are Neo4j's `vector.similarity.cosine` and
    /// `vector.similarity.euclidean`. Neo4j 5 has no inner-product index; the
    /// mapping is Lucene's `DOT_PRODUCT` score, which equals the cosine score
    /// for unit vectors and is in [0, 1] only for them. For vectors that are
    /// not normalized it can leave [0, 1], but it still orders correctly.
    ///
    /// In f64, so that two near neighbours whose distances differ in f32
    /// still have scores that differ.
    pub fn score(self, distance: f32) -> f64 {
        let d = distance as f64;
        match self {
            DistanceMetric::Cosine | DistanceMetric::InnerProduct => 1.0 - d / 2.0,
            DistanceMetric::L2 => 1.0 / (1.0 + d * d),
        }
    }
}

/// A point in the vector space, associated with a NodeId
#[derive(Clone, Debug)]
pub struct VectorPoint {
    pub node_id: NodeId,
    pub vector: Vec<f32>,
}

/// Cosine distance implementation for hnsw_rs
#[derive(Clone, Copy, Debug, Default)]
pub struct CosineDistance;

impl Distance<f32> for CosineDistance {
    fn eval(&self, va: &[f32], vb: &[f32]) -> f32 {
        let mut dot = 0.0;
        let mut norm_a = 0.0;
        let mut norm_b = 0.0;
        
        for (a, b) in va.iter().zip(vb.iter()) {
            dot += a * b;
            norm_a += a * a;
            norm_b += b * b;
        }
        
        if norm_a <= 0.0 || norm_b <= 0.0 {
            return 1.0;
        }
        
        // Cosine distance = 1.0 - cosine similarity.
        // Cosine similarity is mathematically in [-1, 1], but floating-point
        // rounding on near-duplicate vectors can push it just past 1.0, yielding a
        // tiny NEGATIVE distance (or a tiny positive distance between two identical
        // vectors that should be exactly 0). Either violates hnsw_rs 0.2.1's internal
        // `dist_to_ref <= 0` invariant and panics mid-insert (hnsw.rs:938), aborting
        // the whole index rebuild. Clamp the similarity into range and floor the
        // distance at 0 so identical vectors give exactly 0 and the metric stays in
        // [0, 2].
        let sim = (dot / (norm_a.sqrt() * norm_b.sqrt())).clamp(-1.0, 1.0);
        (1.0 - sim).max(0.0)
    }
}

/// Cosine distance over f16-quantized vectors (NDS-09).
///
/// The arithmetic is done in f32. f16 has a 10-bit significand and a maximum
/// around 65504; accumulating a dot product of even a few hundred terms in f16
/// would overflow or lose the sum long before the distance mattered. What is
/// quantized is *storage* -- which is where the memory is -- and the comparison
/// is computed at full precision on the way past.
///
/// The clamp and the floor are the same as `CosineDistance` and for the same
/// reason: hnsw_rs panics on a negative distance, and quantization makes
/// near-duplicate vectors *more* likely to round past 1.0, not less.
#[derive(Clone, Copy, Debug, Default)]
pub struct CosineDistanceF16;

impl Distance<f16> for CosineDistanceF16 {
    fn eval(&self, va: &[f16], vb: &[f16]) -> f32 {
        let mut dot = 0.0f32;
        let mut norm_a = 0.0f32;
        let mut norm_b = 0.0f32;
        for (a, b) in va.iter().zip(vb.iter()) {
            let (a, b) = (a.to_f32(), b.to_f32());
            dot += a * b;
            norm_a += a * a;
            norm_b += b * b;
        }
        if norm_a <= 0.0 || norm_b <= 0.0 {
            return 1.0;
        }
        let sim = (dot / (norm_a.sqrt() * norm_b.sqrt())).clamp(-1.0, 1.0);
        (1.0 - sim).max(0.0)
    }
}

/// How vectors are stored in the index (NDS-09).
///
/// `Fp16` halves the bytes held per vector, in the HNSW's own copy **and** in
/// the copy kept for persistence. It costs recall, and how much is a property
/// of the corpus rather than a constant -- which is why
/// `tests/vector_quantization_recall.rs` measures it against the unquantized
/// index on the same vectors rather than asserting a figure here.
///
/// The on-disk format is unchanged: `dump` writes f32 whatever the index holds,
/// so a snapshot written by a quantized index loads into an unquantized one and
/// the reverse. Quantization is a runtime memory choice, not a file format.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Quantization {
    /// 32-bit floats, as stored before this existed.
    #[default]
    None,
    /// 16-bit floats. Half the memory, some recall.
    Fp16,
    /// 8-bit integer codes with one f32 scale per vector (#1974): about a
    /// quarter of f32's memory. The graph is built and searched on the
    /// codes; a search through the graph store then reranks a wider
    /// candidate set ([`Quantization::rerank_factor`]) with the node's own
    /// f32 vector, so the distances it reports are exact.
    Int8,
}

impl Quantization {
    /// Parse the `quantization` DDL option.
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "none" | "f32" | "fp32" => Some(Self::None),
            "fp16" | "f16" | "half" => Some(Self::Fp16),
            "int8" | "i8" | "sq8" => Some(Self::Int8),
            _ => None,
        }
    }

    /// Bytes per dimension held per vector.
    pub fn bytes_per_value(self) -> usize {
        match self {
            Self::None => std::mem::size_of::<f32>(),
            Self::Fp16 => std::mem::size_of::<f16>(),
            Self::Int8 => std::mem::size_of::<i8>(),
        }
    }

    /// Bytes held per vector beyond its values: `Int8`'s scale.
    pub fn bytes_per_vector_overhead(self) -> usize {
        match self {
            Self::Int8 => SCALE_CODES,
            _ => 0,
        }
    }

    /// How many candidates, per result asked for, a search through the graph
    /// store takes from the index before reranking them with the f32 vector
    /// held on the node (#1974). 1 means no rerank: the index's own
    /// distances are already the answer.
    pub fn rerank_factor(self) -> usize {
        match self {
            Self::Int8 => 4,
            _ => 1,
        }
    }
}

/// Trailing `i8`s of an int8 vector that hold its scale, as the bytes of an
/// f32. Kept inside the vector because hnsw_rs hands the distance only the
/// two slices it compares.
const SCALE_CODES: usize = 4;

/// Symmetric per-vector scalar quantization (#1974): `scale = max|v| / 127`,
/// `code = round(v / scale)`, and the scale appended. A vector of zeros has
/// scale 0 and all-zero codes. Non-finite values code as 0.
fn quantize_i8(v: &[f32]) -> Vec<i8> {
    let max = v.iter().filter(|x| x.is_finite()).fold(0f32, |m, x| m.max(x.abs()));
    let scale = if max > 0.0 { max / 127.0 } else { 0.0 };
    let mut out: Vec<i8> = Vec::with_capacity(v.len() + SCALE_CODES);
    out.extend(v.iter().map(|x| {
        if scale > 0.0 && x.is_finite() {
            (x / scale).round().clamp(-127.0, 127.0) as i8
        } else {
            0
        }
    }));
    out.extend(scale.to_bits().to_le_bytes().map(|b| b as i8));
    out
}

/// The codes of an int8 vector and its scale.
fn split_i8(codes: &[i8]) -> (&[i8], f32) {
    let (values, scale) = codes.split_at(codes.len().saturating_sub(SCALE_CODES));
    let mut bytes = [0u8; 4];
    for (b, s) in bytes.iter_mut().zip(scale) {
        *b = *s as u8;
    }
    (values, f32::from_bits(u32::from_le_bytes(bytes)))
}

/// An int8 vector widened back to f32: each code times the scale.
fn dequantize_i8(codes: &[i8]) -> Vec<f32> {
    let (values, scale) = split_i8(codes);
    values.iter().map(|c| *c as f32 * scale).collect()
}

/// The HNSW build and search parameters of one index (#1971).
///
/// Each is a point on the recall-latency curve, and which point is right
/// depends on the corpus and the caller, so none is fixed here. `m` and
/// `ef_construction` shape the graph and are set when it is built; `ef` is
/// only the default search width, and a query can pass its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HnswParams {
    /// Links per node on the upper layers; layer 0 keeps twice as many.
    pub m: usize,
    /// Candidates considered when linking a new node.
    pub ef_construction: usize,
    /// Default search width. `None` is `max(2 * k, 64)`, the width used
    /// before this could be set.
    pub ef: Option<usize>,
}

impl Default for HnswParams {
    fn default() -> Self {
        Self { m: 16, ef_construction: 200, ef: None }
    }
}

impl HnswParams {
    /// Accepted `m`. hnsw_rs refuses more than 256 links and reports the
    /// count as a `u8`, so 256 itself would read back as 0.
    pub const M_RANGE: std::ops::RangeInclusive<usize> = 2..=128;
    /// Accepted `ef_construction`, and `ef`.
    pub const EF_RANGE: std::ops::RangeInclusive<usize> = 1..=100_000;

    /// Refuse a value outside the accepted ranges, naming the option.
    pub fn validate(&self) -> Result<(), String> {
        if !Self::M_RANGE.contains(&self.m) {
            return Err(format!(
                "`m` must be between {} and {}, got {}",
                Self::M_RANGE.start(),
                Self::M_RANGE.end(),
                self.m
            ));
        }
        if !Self::EF_RANGE.contains(&self.ef_construction) {
            return Err(format!(
                "`ef_construction` must be between {} and {}, got {}",
                Self::EF_RANGE.start(),
                Self::EF_RANGE.end(),
                self.ef_construction
            ));
        }
        if let Some(ef) = self.ef {
            check_ef(ef)?;
        }
        Ok(())
    }

    /// Whether an index built with `self` has the graph `other` would build.
    /// The search width is not part of the graph.
    pub fn same_graph(&self, other: &Self) -> bool {
        self.m == other.m && self.ef_construction == other.ef_construction
    }
}

/// Refuse a search width outside [`HnswParams::EF_RANGE`].
pub fn check_ef(ef: usize) -> Result<(), String> {
    if HnswParams::EF_RANGE.contains(&ef) {
        Ok(())
    } else {
        Err(format!(
            "`ef` must be between {} and {}, got {ef}",
            HnswParams::EF_RANGE.start(),
            HnswParams::EF_RANGE.end()
        ))
    }
}

impl std::fmt::Display for HnswParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "m={}, ef_construction={}, ef=", self.m, self.ef_construction)?;
        match self.ef {
            Some(ef) => write!(f, "{ef}"),
            None => write!(f, "auto"),
        }
    }
}

/// The parameters of an IVF index (#1975). `None` is chosen from the data:
/// see [`ivf::auto_nlist`] and [`ivf::auto_nprobe`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IvfParams {
    /// Lists the vectors are partitioned into. `None` is `sqrt(n)` at the
    /// time the index is trained.
    pub nlist: Option<usize>,
    /// Lists a search scores by default. A query can pass its own.
    pub nprobe: Option<usize>,
}

impl IvfParams {
    /// Accepted `nlist` and `nprobe`.
    pub const RANGE: std::ops::RangeInclusive<usize> = 1..=65_536;

    /// Refuse a value outside [`Self::RANGE`], naming the option.
    pub fn validate(&self) -> Result<(), String> {
        for (name, value) in [("nlist", self.nlist), ("nprobe", self.nprobe)] {
            if let Some(v) = value.filter(|v| !Self::RANGE.contains(v)) {
                return Err(format!(
                    "`{name}` must be between {} and {}, got {v}",
                    Self::RANGE.start(),
                    Self::RANGE.end()
                ));
            }
        }
        Ok(())
    }
}

/// Which structure answers an index's searches (#1975). Declared with
/// `OPTIONS {kind: 'hnsw' | 'ivf'}`; HNSW is the default.
///
/// Both kinds keep the same vector list -- the one persisted, scanned by the
/// exact paths and filtered by the same rules -- and differ only in what
/// narrows a search: a navigable graph, or a partition into lists.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum IndexKind {
    /// Hierarchical navigable small world graph.
    #[default]
    Hnsw,
    /// Inverted file: k-means lists, the nearest `nprobe` of them scored
    /// exactly.
    Ivf(IvfParams),
}

impl IndexKind {
    /// Parse the `kind` DDL option, with no IVF parameters yet.
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "hnsw" => Some(Self::Hnsw),
            "ivf" | "ivf_flat" | "ivfflat" => Some(Self::Ivf(IvfParams::default())),
            _ => None,
        }
    }

    /// The kind's name, as `SHOW INDEXES` and `EXPLAIN` print it.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Hnsw => "hnsw",
            Self::Ivf(_) => "ivf",
        }
    }

    pub fn is_ivf(&self) -> bool {
        matches!(self, Self::Ivf(_))
    }

    /// Refuse parameters outside their ranges.
    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::Hnsw => Ok(()),
            Self::Ivf(p) => p.validate(),
        }
    }
}

/// Inner Product distance implementation for hnsw_rs
#[derive(Clone, Copy, Debug, Default)]
pub struct InnerProductDistance;

impl Distance<f32> for InnerProductDistance {
    fn eval(&self, va: &[f32], vb: &[f32]) -> f32 {
        let mut dot = 0.0;
        for (a, b) in va.iter().zip(vb.iter()) {
            dot += a * b;
        }
        // Inner product distance = 1.0 - dot product (for normalized vectors)
        1.0 - dot
    }
}

/// The distance an index declared with `metric` is built and searched with
/// (#1967). One type for both element widths: the metric is chosen when the
/// index is declared, so it is a value here rather than a type parameter.
///
/// hnsw_rs needs distances that are never negative (its `search_layer`
/// asserts it), so what the graph orders by is `rank`: cosine and L2 are
/// already non-negative, and inner product is mapped through a positive,
/// strictly decreasing function of the dot product. `VectorIndex::search`
/// turns a rank back into the distance it reports.
#[derive(Clone, Copy, Debug)]
pub struct MetricDistance(pub DistanceMetric);

impl MetricDistance {
    fn rank(self, pairs: impl Iterator<Item = (f32, f32)>) -> f32 {
        match self.0 {
            DistanceMetric::Cosine => {
                let (mut dot, mut norm_a, mut norm_b) = (0.0f32, 0.0f32, 0.0f32);
                for (a, b) in pairs {
                    dot += a * b;
                    norm_a += a * a;
                    norm_b += b * b;
                }
                cosine_rank(dot, norm_a, norm_b)
            }
            DistanceMetric::L2 => pairs.map(|(a, b)| (a - b) * (a - b)).sum::<f32>().sqrt(),
            DistanceMetric::InnerProduct => inner_product_rank(pairs.map(|(a, b)| a * b).sum()),
        }
    }

    /// [`rank`](Self::rank) for f32 slices, with the SIMD kernels of
    /// [`super::distance`] (#1976). Agrees with `rank` to rounding: the
    /// kernels add in a different order.
    fn rank_f32(self, va: &[f32], vb: &[f32]) -> f32 {
        match self.0 {
            DistanceMetric::Cosine => {
                let (dot, norm_a, norm_b) = distance::cosine_parts(va, vb);
                cosine_rank(dot, norm_a, norm_b)
            }
            DistanceMetric::L2 => distance::l2_sq(va, vb).sqrt(),
            DistanceMetric::InnerProduct => inner_product_rank(distance::dot(va, vb)),
        }
    }

    /// The distance reported for a rank: cosine and L2 as they are, inner
    /// product as `1 - dot`, as `InnerProductDistance` defines it.
    fn reported(self, rank: f32) -> f32 {
        match self.0 {
            DistanceMetric::InnerProduct => {
                let dot = if rank <= 1.0 { 1.0 / rank - 1.0 } else { 1.0 - rank };
                1.0 - dot
            }
            _ => rank,
        }
    }
}

impl Distance<f32> for MetricDistance {
    fn eval(&self, va: &[f32], vb: &[f32]) -> f32 {
        // Every distance the index computes, in the graph and in the exact
        // scans, comes through here, so this is where PROFILE counts them.
        super::work::distance();
        self.rank_f32(va, vb)
    }
}

/// Cosine distance from its three sums, with the clamp and floor of
/// `CosineDistance`, for its reason.
fn cosine_rank(dot: f32, norm_a: f32, norm_b: f32) -> f32 {
    if norm_a <= 0.0 || norm_b <= 0.0 {
        return 1.0;
    }
    let sim = (dot / (norm_a.sqrt() * norm_b.sqrt())).clamp(-1.0, 1.0);
    (1.0 - sim).max(0.0)
}

/// Continuous at 0 (both sides give 1), positive, and larger for a smaller
/// dot product: the order of `-dot`, without a negative value.
pub(super) fn inner_product_rank(dot: f32) -> f32 {
    if dot >= 0.0 {
        1.0 / (1.0 + dot)
    } else {
        1.0 - dot
    }
}

/// Computed in f32, as `CosineDistanceF16` is, for its reason.
impl Distance<f16> for MetricDistance {
    fn eval(&self, va: &[f16], vb: &[f16]) -> f32 {
        super::work::distance();
        self.rank(va.iter().zip(vb).map(|(a, b)| (a.to_f32(), b.to_f32())))
    }
}

/// Over the dequantized values, in f32, as for f16. The scale is per vector,
/// so the two sides are widened with their own.
impl Distance<i8> for MetricDistance {
    fn eval(&self, va: &[i8], vb: &[i8]) -> f32 {
        let (a, sa) = split_i8(va);
        let (b, sb) = split_i8(vb);
        self.rank(a.iter().zip(b).map(|(x, y)| (*x as f32 * sa, *y as f32 * sb)))
    }
}

/// Stored vector entry for persistence
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct StoredVector {
    pub node_id: u64,
    pub vector: Vec<f32>,
}

/// The HNSW graph, holding whichever element type the index was built for.
///
/// A variant per element type rather than one generic index because `Hnsw`
/// is typed on its element: an index that converted f16 to f32 at the
/// boundary would keep the f32 copy inside the graph, and the memory saving
/// -- the entire point of NDS-09's quantization -- would be a claim about
/// nothing the index holds.
///
/// An IVF index (#1975) has no graph: its lists hold positions into the same
/// stored vectors, at whichever precision the index keeps them.
enum Backend {
    F32(Hnsw<'static, f32, MetricDistance>),
    F16(Hnsw<'static, f16, MetricDistance>),
    /// Int8 codes, each with its scale appended (#1974).
    I8(Hnsw<'static, i8, MetricDistance>),
    Ivf(ivf::Ivf),
}

/// Wrapper around HNSW index
pub struct VectorIndex {
    /// Number of dimensions
    dimensions: usize,
    /// Distance metric
    metric: DistanceMetric,
    /// How values are stored (NDS-09).
    quantization: Quantization,
    /// Graph shape and default search width (#1971).
    params: HnswParams,
    /// HNSW or IVF, and the IVF parameters (#1975).
    kind: IndexKind,
    /// The actual HNSW index, and the only copy of its vectors (#1973); or
    /// the IVF lists, whose vectors are in `ivf_f32` / `ivf_f16` / `ivf_i8`.
    backend: Backend,
    /// The node behind each entry, by position. A position is the entry's data
    /// id in the graph.
    node_ids: Vec<u64>,
    /// Where the graph keeps each entry's vector, by position, so one vector
    /// is read back without a second copy or a walk of the graph (#1973).
    point_ids: Vec<PointId>,
    /// An IVF index's vectors, by position, at the index's precision (#1975).
    /// It has no graph to hold them, so this is its one copy; empty for HNSW.
    ivf_f32: Vec<Vec<f32>>,
    ivf_f16: Vec<Vec<f16>>,
    /// Int8 codes with their scale appended (#1974).
    ivf_i8: Vec<Vec<i8>>,
    /// Stored vectors by the hash of their exact bits, as positions, so a
    /// query with a vector that is in the index finds it whether or not the
    /// graph can reach it (#1498).
    exact: HashMap<u64, Vec<usize>>,
    /// Each node's current entry, as a position (#1968).
    /// HNSW has no delete, so a node that is deleted, leaves the label, or is
    /// given a new vector keeps its old entry in the graph; only the position
    /// named here answers for the node. The graph's data ids are positions,
    /// not node ids, so an old entry is told apart from the current one.
    current: HashMap<u64, usize>,
    /// Entries in the graph that no longer answer for a node. When they reach
    /// a fifth of the graph it is rebuilt from the current entries, so a
    /// search is never walking a graph that is mostly dead (#1968).
    superseded: usize,
}

/// Hash of a vector's exact bit pattern. Equal bits, equal hash; a hit is
/// confirmed by comparing the stored values, so collisions cost a compare.
fn bits_key<T: Copy>(values: &[T], to_bits: impl Fn(T) -> u64) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    for v in values {
        to_bits(*v).hash(&mut h);
    }
    h.finish()
}

/// Layers an `hnsw_rs` graph can have: the `16` every graph here is built
/// with, which is also the crate's own ceiling (`NB_LAYER_MAX`).
const LAYERS: usize = 16;

/// Points on each layer of the graph.
fn layer_sizes<T: Clone + Send + Sync>(points: &PointIndexation<'_, T>) -> [usize; LAYERS] {
    std::array::from_fn(|layer| points.get_layer_nb_point(layer))
}

/// Where the graph put the point just inserted with data id `pos`, given the
/// layer sizes from before the insert. `hnsw_rs` appends a new point to the
/// end of the one layer it draws for it, so that layer is the one that grew,
/// and the point's slot is its old size. Should the crate ever place points
/// otherwise, the point is found by its data id instead: slower, never wrong.
fn inserted_point<T: Clone + Send + Sync>(
    points: &PointIndexation<'_, T>,
    before: &[usize; LAYERS],
    pos: usize,
) -> PointId {
    let grown = (0..LAYERS).find(|&layer| points.get_layer_nb_point(layer) > before[layer]);
    if let Some(layer) = grown {
        let id = PointId(layer as u8, before[layer] as i32);
        if points.get_point_data(&id).is_some() {
            return id;
        }
    }
    points
        .into_iter()
        .find(|p| p.get_origin_id() == pos)
        .map(|p| p.get_point_id())
        .expect("a point just inserted is in the graph")
}

/// Every point of the graph whose data id `wanted` passes, scored by `eval`,
/// as `(position, distance)`. Points come in the graph's order, not by
/// position. An empty graph has no entry point, and its iterator would
/// unwrap one, so it is not walked.
fn scan_points<T: Clone + Send + Sync>(
    points: &PointIndexation<'_, T>,
    wanted: impl Fn(usize) -> bool,
    eval: impl Fn(&[T]) -> f32,
) -> Vec<(usize, f32)> {
    if points.get_nb_point() == 0 {
        return Vec::new();
    }
    points
        .into_iter()
        .filter(|p| wanted(p.get_origin_id()))
        .map(|p| (p.get_origin_id(), eval(p.get_v())))
        .collect()
}

/// Ranked by distance, ties by position: the order a scan over a position
/// list gave before the vectors moved into the graph (#1973), so an exact
/// search answers the same whichever way it reads them.
fn rank_scored(
    mut scored: Vec<(usize, f32)>,
    node_of: impl Fn(usize) -> u64,
) -> Vec<(NodeId, f32)> {
    scored.retain(|(_, d)| d.is_finite());
    scored.sort_by(|a, b| {
        a.1.partial_cmp(&b.1)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.0.cmp(&b.0))
    });
    scored
        .into_iter()
        .map(|(pos, d)| (NodeId::new(node_of(pos)), d))
        .collect()
}

// Implement Debug manually because Hnsw doesn't implement it
impl std::fmt::Debug for VectorIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VectorIndex")
            .field("dimensions", &self.dimensions)
            .field("metric", &self.metric)
            .field("quantization", &self.quantization)
            .field("params", &self.params)
            .field("kind", &self.kind)
            .field("len", &self.len())
            .finish()
    }
}

impl VectorIndex {
    /// Create a new vector index
    pub fn new(dimensions: usize, metric: DistanceMetric) -> Self {
        Self::with_quantization(dimensions, metric, Quantization::None)
    }

    /// Create an index that stores its vectors at the given precision (NDS-09).
    pub fn with_quantization(
        dimensions: usize,
        metric: DistanceMetric,
        quantization: Quantization,
    ) -> Self {
        Self::with_params(dimensions, metric, quantization, HnswParams::default())
    }

    /// Create an index with the given HNSW parameters (#1971). The caller
    /// validates them; see [`HnswParams::validate`].
    pub fn with_params(
        dimensions: usize,
        metric: DistanceMetric,
        quantization: Quantization,
        params: HnswParams,
    ) -> Self {
        Self::build(dimensions, metric, quantization, params, 0)
    }

    /// Create an index of the given kind (#1975). The caller validates the
    /// parameters; see [`IndexKind::validate`].
    pub fn with_kind(
        dimensions: usize,
        metric: DistanceMetric,
        quantization: Quantization,
        params: HnswParams,
        kind: IndexKind,
    ) -> Self {
        Self::build_kind(dimensions, metric, quantization, params, kind, 0)
    }

    /// `expected` sizes the graph's first allocation and nothing else: it is
    /// not a capacity, and the graph grows past it. It was a fixed 100,000,
    /// which reserved room for that many points in every index, the empty
    /// ones included (#1971).
    fn build(
        dimensions: usize,
        metric: DistanceMetric,
        quantization: Quantization,
        params: HnswParams,
        expected: usize,
    ) -> Self {
        Self::build_kind(dimensions, metric, quantization, params, IndexKind::Hnsw, expected)
    }

    fn build_kind(
        dimensions: usize,
        metric: DistanceMetric,
        quantization: Quantization,
        params: HnswParams,
        kind: IndexKind,
        expected: usize,
    ) -> Self {
        let HnswParams { m, ef_construction, .. } = params;
        // Built with the declared metric: before #1967 every index was
        // cosine, whatever `similarity` said.
        let distance = MetricDistance(metric);
        let backend = match (kind, quantization) {
            (IndexKind::Ivf(_), _) => Backend::Ivf(ivf::Ivf::default()),
            (IndexKind::Hnsw, Quantization::None) => Backend::F32(Hnsw::new(
                m, expected, 16, ef_construction, distance,
            )),
            (IndexKind::Hnsw, Quantization::Fp16) => Backend::F16(Hnsw::new(
                m, expected, 16, ef_construction, distance,
            )),
            (IndexKind::Hnsw, Quantization::Int8) => Backend::I8(Hnsw::new(
                m, expected, 16, ef_construction, distance,
            )),
        };
        Self {
            dimensions,
            metric,
            quantization,
            params,
            kind,
            backend,
            node_ids: Vec::new(),
            point_ids: Vec::new(),
            ivf_f32: Vec::new(),
            ivf_f16: Vec::new(),
            ivf_i8: Vec::new(),
            exact: HashMap::new(),
            current: HashMap::new(),
            superseded: 0,
        }
    }

    /// How this index stores its values.
    pub fn quantization(&self) -> Quantization {
        self.quantization
    }

    /// The HNSW parameters this index was built with (#1971).
    pub fn params(&self) -> HnswParams {
        self.params
    }

    /// Change the parameters. A new `m` or `ef_construction` rebuilds the
    /// graph from the current entries; a new default `ef` does not, since it
    /// changes only how the graph is searched. An IVF index has no graph,
    /// and only records them.
    pub fn set_params(&mut self, params: HnswParams) {
        if params.same_graph(&self.params) || self.kind.is_ivf() {
            self.params = params;
        } else {
            self.rebuild_with(params);
        }
    }

    /// The kind of index this is, with its IVF parameters (#1975).
    pub fn kind(&self) -> IndexKind {
        self.kind
    }

    /// Change the kind. Another kind, or another `nlist`, rebuilds the index
    /// from its current entries; a new default `nprobe` only changes how the
    /// lists are searched.
    pub fn set_kind(&mut self, kind: IndexKind) {
        match (self.kind, kind) {
            (IndexKind::Ivf(a), IndexKind::Ivf(b)) if a.nlist == b.nlist => self.kind = kind,
            (a, b) if a == b => {}
            _ => {
                let live: Vec<StoredVector> = self.current_vectors();
                let mut fresh = Self::build_kind(
                    self.dimensions,
                    self.metric,
                    self.quantization,
                    self.params,
                    kind,
                    live.len(),
                );
                for sv in &live {
                    let _ = fresh.insert(NodeId::new(sv.node_id), &sv.vector, false);
                }
                fresh.train_if_due();
                *self = fresh;
            }
        }
    }

    /// How SHOW INDEXES describes the index: the HNSW parameters as #1971
    /// printed them, or the IVF ones with `kind=ivf` (#1975).
    pub fn describe(&self) -> String {
        match &self.backend {
            Backend::Ivf(lists) => lists.describe(self.kind),
            _ => self.params.to_string(),
        }
    }

    /// Bytes held for the vectors themselves. Each kind keeps one copy: an
    /// HNSW index in its graph (#1973; before, a second copy kept for
    /// persistence doubled this), an IVF index in the list its lists point
    /// into. An int8 vector also holds its four-byte scale (#1974).
    ///
    /// Reported rather than asserted. A quantization that claims to halve
    /// memory has to be able to show it.
    pub fn vector_bytes(&self) -> usize {
        self.entries()
            * (self.dimensions * self.quantization.bytes_per_value()
                + self.quantization.bytes_per_vector_overhead())
    }

    /// Bytes held by the HNSW navigable graph: each point's per-layer
    /// neighbour lists, the shared pointers in them, and the point records
    /// themselves (NDS-14).
    ///
    /// This is what `vector_bytes` left out, and at the default `M = 16` it is
    /// the larger share for small dimensions: a point on layer 0 alone holds up
    /// to 32 links of 40 bytes each, against 4 bytes a dimension. Counted from
    /// the lists the graph actually holds rather than from `M`, because the
    /// layer distribution and pruning make the real count a fraction of the
    /// bound. A floor, like the other estimates: allocator slack is not visible.
    pub fn graph_bytes(&self) -> usize {
        fn walk<T: Clone + Send + Sync>(indexation: &PointIndexation<'_, T>) -> usize {
            use std::mem::size_of;
            // Per link: the `Arc<PointWithOrder>` in the list (one pointer), and
            // the `PointWithOrder` it points to (an `Arc<Point>`, an f32
            // distance) behind an Arc header of two counters.
            const LINK: usize = size_of::<usize>() + 2 * size_of::<usize>() + size_of::<usize>() + size_of::<f32>() + 4;
            let mut bytes = 0usize;
            for point in indexation {
                // The point record behind its Arc, and its neighbour table's
                // Arc + lock + outer Vec.
                bytes += 2 * size_of::<usize>() + size_of::<Point<'_, T>>();
                bytes += 2 * size_of::<usize>() + size_of::<usize>() + size_of::<Vec<Vec<usize>>>();
                for layer in point.get_neighborhood_id() {
                    bytes += size_of::<Vec<usize>>() + layer.len() * LINK;
                }
            }
            bytes
        }
        match &self.backend {
            Backend::F32(h) => walk(h.get_point_indexation()),
            Backend::F16(h) => walk(h.get_point_indexation()),
            // The IVF's own structure: its centroids and its lists.
            Backend::Ivf(lists) => lists.bytes(),
            Backend::I8(h) => walk(h.get_point_indexation()),
        }
    }

    /// Everything this index holds resident: the vectors, the HNSW graph,
    /// each entry's node and place in the graph, the exact-match table (#1498), and the map from each node to its
    /// current entry (#1968). What `SHOW INDEXES`, the memory endpoint and the
    /// metrics report for a vector index.
    pub fn resident_bytes(&self) -> usize {
        use std::mem::size_of;
        let exact: usize = self.exact.capacity() * (size_of::<u64>() + size_of::<Vec<usize>>() + 1)
            + self.exact.values().map(|v| v.capacity() * size_of::<usize>()).sum::<usize>();
        // One entry per live vector, which at low dimensions is a large share
        // of the index: at 8 f32 dimensions the vector is 32 bytes and this
        // entry 17.
        let current = self.current.capacity() * (size_of::<u64>() + size_of::<usize>() + 1);
        let records = self.node_ids.capacity() * size_of::<u64>()
            + self.point_ids.capacity() * size_of::<PointId>()
            + (self.ivf_f32.capacity() + self.ivf_f16.capacity() + self.ivf_i8.capacity())
                * size_of::<Vec<f32>>();
        self.vector_bytes() + self.graph_bytes() + exact + current + records
    }

    /// Add a vector to the index
    pub fn add(&mut self, node_id: NodeId, vector: &Vec<f32>) -> VectorResult<()> {
        self.insert(node_id, vector, true)
    }

    /// [`add`](Self::add) for a bulk load: an IVF index does not (re)train
    /// on the way, and [`train_if_due`](Self::train_if_due) is called once
    /// at the end instead. The same as `add` for HNSW.
    pub fn add_untrained(&mut self, node_id: NodeId, vector: &[f32]) -> VectorResult<()> {
        self.insert(node_id, vector, false)
    }

    fn insert(&mut self, node_id: NodeId, vector: &[f32], train: bool) -> VectorResult<()> {
        if vector.len() != self.dimensions {
            return Err(VectorError::DimensionMismatch {
                expected: self.dimensions,
                got: vector.len(),
            });
        }
        
        // Not wrapped in catch_unwind on purpose: hnsw_rs registers the point in its
        // layer index before doing any of the work that could panic, so catching would
        // leave a half-linked point live in the graph while this function returns Err
        // and skips the stored_vectors push below — desynchronising the HNSW from the
        // vector list that backs len(), dump() and the brute-force fallback.
        // MetricDistance never returns a negative distance, which is what the
        // search_layer assertions (hnsw.rs:937-938) actually require.
        let pos = self.entries();
        let point = match &mut self.backend {
            Backend::F32(h) => {
                let before = layer_sizes(h.get_point_indexation());
                h.insert((vector, pos));
                let key = bits_key(vector, |v: f32| v.to_bits() as u64);
                self.exact.entry(key).or_default().push(pos);
                Some(inserted_point(h.get_point_indexation(), &before, pos))
            }
            Backend::F16(h) => {
                // Quantized once, here, and the graph is built on the values a
                // search will actually compare. Inserting f32 and quantizing
                // only the stored copy would build the graph on one set of
                // vectors and answer from another.
                let q: Vec<f16> = vector.iter().map(|v| f16::from_f32(*v)).collect();
                let before = layer_sizes(h.get_point_indexation());
                h.insert((&q, pos));
                let key = bits_key(&q, |v: f16| v.to_bits() as u64);
                self.exact.entry(key).or_default().push(pos);
                Some(inserted_point(h.get_point_indexation(), &before, pos))
            }
            Backend::I8(h) => {
                // Quantized once, here, for the reason given for f16.
                let q = quantize_i8(vector);
                let before = layer_sizes(h.get_point_indexation());
                h.insert((&q, pos));
                let key = bits_key(&q, |v: i8| v as u8 as u64);
                self.exact.entry(key).or_default().push(pos);
                Some(inserted_point(h.get_point_indexation(), &before, pos))
            }
            // An IVF list is a list of positions. The vector is placed by
            // the value stored, so a quantized index partitions the values
            // its searches compare. With no graph to hold it, the vector is
            // kept beside the lists: still the one copy.
            Backend::Ivf(lists) => {
                match self.quantization {
                    Quantization::None => {
                        let key = bits_key(vector, |v: f32| v.to_bits() as u64);
                        self.exact.entry(key).or_default().push(pos);
                        lists.place(pos, vector, self.metric);
                        self.ivf_f32.push(vector.to_vec());
                    }
                    Quantization::Fp16 => {
                        let q: Vec<f16> = vector.iter().map(|v| f16::from_f32(*v)).collect();
                        let key = bits_key(&q, |v: f16| v.to_bits() as u64);
                        self.exact.entry(key).or_default().push(pos);
                        let widened: Vec<f32> = q.iter().map(|v| v.to_f32()).collect();
                        lists.place(pos, &widened, self.metric);
                        self.ivf_f16.push(q);
                    }
                    Quantization::Int8 => {
                        let q = quantize_i8(vector);
                        let key = bits_key(&q, |v: i8| v as u8 as u64);
                        self.exact.entry(key).or_default().push(pos);
                        lists.place(pos, &dequantize_i8(&q), self.metric);
                        self.ivf_i8.push(q);
                    }
                }
                None
            }
        };
        self.node_ids.push(node_id.0);
        if let Some(point) = point {
            self.point_ids.push(point);
        }
        // A node given a new vector: the old entry stops answering for it.
        if self.current.insert(node_id.0, pos).is_some() {
            self.superseded += 1;
            self.compact_if_mostly_dead();
        }
        if train {
            self.train_if_due();
        }

        Ok(())
    }

    /// Stop returning `node_id` from this index: it was deleted, lost the
    /// label, or lost the property (#1968). Its entry stays in the graph until
    /// the next rebuild. Returns whether the node was in the index.
    pub fn remove(&mut self, node_id: NodeId) -> bool {
        if self.current.remove(&node_id.0).is_none() {
            return false;
        }
        self.superseded += 1;
        self.compact_if_mostly_dead();
        true
    }

    /// Entries in the graph, current or not.
    fn entries(&self) -> usize {
        self.node_ids.len()
    }

    fn node_at(&self, pos: usize) -> u64 {
        self.node_ids[pos]
    }

    /// The vector at `pos`, read from the graph (or an IVF index's list), at
    /// the index's precision.
    /// `None` for a position the index does not have, or the other precision.
    fn f32_at(&self, pos: usize) -> Option<Vec<f32>> {
        match &self.backend {
            Backend::F32(h) => h.get_point_indexation().get_point_data(self.point_ids.get(pos)?),
            Backend::Ivf(_) => self.ivf_f32.get(pos).cloned(),
            _ => None,
        }
    }

    fn f16_at(&self, pos: usize) -> Option<Vec<f16>> {
        match &self.backend {
            Backend::F16(h) => h.get_point_indexation().get_point_data(self.point_ids.get(pos)?),
            Backend::Ivf(_) => self.ivf_f16.get(pos).cloned(),
            _ => None,
        }
    }

    /// The int8 codes at `pos`, scale appended (#1974).
    fn i8_at(&self, pos: usize) -> Option<Vec<i8>> {
        match &self.backend {
            Backend::I8(h) => h.get_point_indexation().get_point_data(self.point_ids.get(pos)?),
            Backend::Ivf(_) => self.ivf_i8.get(pos).cloned(),
            _ => None,
        }
    }

    /// Whether the entry at `pos` is its node's current one.
    fn is_current(&self, pos: usize) -> bool {
        self.current.get(&self.node_at(pos)) == Some(&pos)
    }

    /// Entries that no longer answer for a node, left in the graph.
    pub fn superseded(&self) -> usize {
        self.superseded
    }

    /// Rebuild from the current entries once a fifth of the graph is dead.
    /// Each rebuild costs the graph's size and clears what a fifth of it
    /// accrued, so a delete costs a constant share of a rebuild on average.
    fn compact_if_mostly_dead(&mut self) {
        if self.superseded > 0 && self.superseded * 5 >= self.entries() {
            self.compact();
        }
    }

    /// The same index, holding only the current entries.
    pub fn compact(&mut self) {
        self.rebuild_with(self.params);
    }

    /// Rebuild from the current entries with `params`. An IVF index keeps
    /// its centroids and re-places the entries, so compacting it does not
    /// re-run k-means (#1975).
    fn rebuild_with(&mut self, params: HnswParams) {
        let live: Vec<StoredVector> = self.current_vectors();
        let mut fresh = Self::build_kind(
            self.dimensions,
            self.metric,
            self.quantization,
            params,
            self.kind,
            live.len(),
        );
        if let (Backend::Ivf(old), Backend::Ivf(new)) = (&self.backend, &mut fresh.backend) {
            *new = old.emptied();
        }
        for sv in &live {
            // Every entry here was accepted at this dimension already.
            let _ = fresh.insert(NodeId::new(sv.node_id), &sv.vector, false);
        }
        fresh.train_if_due();
        *self = fresh;
    }

    /// Search for nearest neighbors
    pub fn search(&self, query: &[f32], k: usize) -> VectorResult<Vec<(NodeId, f32)>> {
        self.search_ef(query, k, None)
    }

    /// [`search`](Self::search) with a search width for this query only
    /// (#1971). `None` uses the index's default `ef`, and failing that
    /// `max(2 * k, 64)`. The width never goes below the number of results
    /// asked for, nor above the size of the graph.
    pub fn search_ef(
        &self,
        query: &[f32],
        k: usize,
        ef: Option<usize>,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        self.search_graph(query, k, ef, None)
    }

    /// The `k` nearest among the nodes `keep` passes, by a graph search that
    /// tests `keep` during the walk (#1999): the beam holds only current
    /// entries that pass, so one search fills `k` without widening, while
    /// the walk still passes through failing and dead entries to reach their
    /// neighbours. `ef` is as for [`search_ef`](Self::search_ef).
    ///
    /// The answer is as an exact filtered search would report it -- same
    /// distances, nearest first -- and has `k` rows whenever `k` nodes pass:
    /// a walk that comes back short, which a graph the predicate cuts into
    /// pieces can do, is answered by [`search_exact_where`](Self::search_exact_where).
    /// `keep` can be asked about a node more than once; a caller whose
    /// predicate is costly memoises it.
    pub fn search_inline_where(
        &self,
        query: &[f32],
        k: usize,
        ef: Option<usize>,
        keep: &dyn Fn(NodeId) -> bool,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        self.search_graph(query, k, ef, Some(keep))
    }

    /// The graph search behind [`search_ef`](Self::search_ef) and
    /// [`search_inline_where`](Self::search_inline_where); `keep`, when
    /// given, joins the liveness test inside the walk.
    ///
    /// Fires `vector__hnsw_search` (#2219) for both: the width the search
    /// used (0 for an exact scan) and the distances it computed, when that is
    /// known.
    fn search_graph(
        &self,
        query: &[f32],
        k: usize,
        ef: Option<usize>,
        keep: Option<&dyn Fn(NodeId) -> bool>,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        let started = crate::clock::Instant::now();
        let mut walked = (0usize, None);
        let out = self.search_graph_walked(query, k, ef, keep, &mut walked);
        crate::usdt::vector_search(k, walked.0, walked.1, started);
        out
    }

    fn search_graph_walked(
        &self,
        query: &[f32],
        k: usize,
        ef: Option<usize>,
        keep: Option<&dyn Fn(NodeId) -> bool>,
        walked: &mut (usize, Option<usize>),
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        let pass = |id: NodeId| keep.is_none_or(|keep| keep(id));
        if query.len() != self.dimensions {
            return Err(VectorError::DimensionMismatch {
                expected: self.dimensions,
                got: query.len(),
            });
        }
        // An IVF index's search width is its `nprobe` (#1975). It has no
        // walk to put the predicate in, so it scans its lists with it.
        if self.kind.is_ivf() {
            return Ok(self.report(self.ivf_search(query, k, ef, &pass)));
        }
        
        // ef_search drives recall (HNSW only returns from the ef candidate set), so
        // floor it for small k. But it must NOT exceed the number of indexed vectors
        // or hnsw_rs panics in search_layer (hnsw_rs 0.2.1 hnsw.rs:938); clamp both ef
        // and k into the index size. An empty index returns no neighbours rather than
        // searching a malformed graph.
        let n = self.len();
        if n == 0 {
            *walked = (0, Some(0));
            return Ok(Vec::new());
        }
        // Below this size, search exactly. HNSW is an approximation that earns its keep at
        // scale; on a tiny index its randomised layer assignment can produce a graph whose
        // search returns NOTHING for a vector that is present — observed on a 1-vector
        // index roughly one run in six, silently (#382). A linear scan over a handful of
        // vectors costs microseconds and is always right, so there is nothing to trade.
        const EXACT_SEARCH_MAX: usize = 128;
        if n <= EXACT_SEARCH_MAX {
            *walked = (0, Some(n));
            return Ok(self.report(self.brute_force_where(query, k.min(n), &pass)));
        }

        // The graph still holds entries that no longer answer for a node
        // (#1968). They are skipped during the walk, not after it (#1972):
        // the search passes through a dead entry to reach its neighbours but
        // never counts it among the results, so it neither takes a result
        // slot nor needs the width widened to make room for it.
        let total = self.entries();
        let want = k.min(n);
        let ef_search = match ef.or(self.params.ef) {
            Some(ef) => ef.max(want),
            None => (want * 2).max(64),
        }
        .min(total);
        // Once the estimated layer-0 neighbour work (ef * 2m) reaches the
        // live population, scanning the live vectors is a better bounded
        // choice than walking a deletion-polluted random graph.
        // Clean indexes retain their ANN path and configured search width.
        if self.superseded > 0
            && ef_search.saturating_mul(self.params.m).saturating_mul(2) >= n
        {
            *walked = (0, Some(n));
            return Ok(self.report(self.brute_force_where(query, want, &pass)));
        }
        *walked = (ef_search, None);
        let live = |id: &usize| self.is_current(*id);
        // The predicate joins the liveness test inside the walk (#1999), so
        // the beam keeps only current entries that pass.
        let live_and_kept = |id: &usize| self.is_current(*id) && pass(NodeId::new(self.node_at(*id)));
        let filter: Option<&dyn FilterT> = if keep.is_some() {
            Some(&live_and_kept)
        } else if self.superseded > 0 {
            Some(&live)
        } else {
            None
        };
        // hnsw_rs 0.2.1 can panic deep in search_layer (hnsw.rs:938,
        // `return_points.peek().unwrap()`) on certain graphs. A panic here would
        // unwind across the await point and take the whole server down, so a single
        // HTTP search must never be able to crash the process — contain it and
        // surface a clean error instead.
        let results = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            match &self.backend {
                Backend::F32(h) => h.search_filter(query, want, ef_search, filter),
                // The query is quantized to the stored precision before the
                // search, so the graph is walked with the same arithmetic it
                // was built with.
                Backend::F16(h) => {
                    let q: Vec<f16> = query.iter().map(|v| f16::from_f32(*v)).collect();
                    h.search_filter(&q, want, ef_search, filter)
                }
                Backend::I8(h) => h.search_filter(&quantize_i8(query), want, ef_search, filter),
                // Answered above.
                Backend::Ivf(_) => Vec::new(),
            }
        })) {
            Ok(r) => r,
            Err(_) => {
                // hnsw_rs 0.2.1 panics in multi-layer search_layer for some graphs
                // (large indexes). Rather than crash, fall back to an exact linear
                // scan — O(n·dim), trivial for typical indexes and always correct.
                eprintln!(
                    "[vector] HNSW search panicked on {}-vector index; using exact brute-force fallback",
                    n
                );
                *walked = (0, Some(n));
                return Ok(self.report(self.brute_force_where(query, k.min(n), &pass)));
            }
        };

        // Data ids are positions in the stored list; only a node's current
        // entry answers for it. The filter has already dropped the rest; this
        // keeps the guarantee local should the walk ever return one anyway.
        let mut neighbors: Vec<(NodeId, f32)> = results
            .into_iter()
            .filter(|res| self.is_current(res.d_id))
            .map(|res| (NodeId::new(self.node_at(res.d_id)), res.distance))
            .filter(|(id, _)| keep.is_none() || pass(*id))
            .take(want)
            .collect();

        // HNSW can build a graph in which a stored vector has no path from the
        // entry point, and then no search width finds it: measured, every miss
        // of a vector queried with itself was absent even at k = ef = n
        // (#1498). A query that IS a stored vector is the "more like this"
        // case, so answer it exactly: the stored copy is merged in at its true
        // distance and the list re-sorted, rather than trusting the graph.
        let mut present = self.exact_matches(query);
        present.retain(|(id, _)| pass(*id));
        if !present.is_empty() {
            neighbors.retain(|(id, _)| !present.iter().any(|(p, _)| p == id));
            let mut merged = present;
            merged.extend(neighbors);
            // Stable, so an exact match stays ahead of a tie.
            merged.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
            merged.truncate(k.min(n));
            neighbors = merged;
        }

        // An empty result from a non-empty index is not an answer, it is a failure of the
        // approximation — and unlike a panic it is silent. Fall back rather than report
        // "no matches" for data that is present. A short one is the same failure
        // when dead entries crowded out the live ones (#1968).
        // With a predicate a short walk is expected when fewer than `k` nodes
        // pass, and the exact scan is then the answer, so it is not reported.
        if neighbors.len() < k.min(n) {
            if keep.is_none() {
                eprintln!(
                    "[vector] HNSW returned no neighbours from a {n}-vector index; using exact fallback"
                );
            }
            return Ok(self.report(self.brute_force_where(query, k.min(n), &pass)));
        }

        Ok(self.report(neighbors))
    }

    /// Ranks, as the graph and the exact paths order by, as the distances a
    /// search reports.
    fn report(&self, mut ranked: Vec<(NodeId, f32)>) -> Vec<(NodeId, f32)> {
        let distance = MetricDistance(self.metric);
        for (_, d) in &mut ranked {
            *d = distance.reported(*d);
        }
        ranked
    }

    /// The stored vectors bit-identical to `query` (after quantizing it to the
    /// stored precision), with their distance to it.
    fn exact_matches(&self, query: &[f32]) -> Vec<(NodeId, f32)> {
        let distance = MetricDistance(self.metric);
        match self.quantization {
            Quantization::None => {
                let key = bits_key(query, |v: f32| v.to_bits() as u64);
                self.exact.get(&key).into_iter().flatten()
                    .filter(|&&i| self.is_current(i))
                    .filter_map(|&i| Some((i, self.f32_at(i)?)))
                    .filter(|(_, v)| v.as_slice() == query)
                    .map(|(i, v)| (NodeId::new(self.node_at(i)), distance.eval(query, &v)))
                    .collect()
            }
            Quantization::Fp16 => {
                let q: Vec<f16> = query.iter().map(|v| f16::from_f32(*v)).collect();
                let key = bits_key(&q, |v: f16| v.to_bits() as u64);
                self.exact.get(&key).into_iter().flatten()
                    .filter(|&&i| self.is_current(i))
                    .filter_map(|&i| Some((i, self.f16_at(i)?)))
                    .filter(|(_, v)| v.iter().zip(&q).all(|(a, b)| a.to_bits() == b.to_bits()))
                    .map(|(i, v)| (NodeId::new(self.node_at(i)), distance.eval(&q, &v)))
                    .collect()
            }
            Quantization::Int8 => {
                let q = quantize_i8(query);
                let key = bits_key(&q, |v: i8| v as u8 as u64);
                self.exact.get(&key).into_iter().flatten()
                    .filter(|&&i| self.is_current(i))
                    .filter_map(|&i| Some((i, self.i8_at(i)?)))
                    .filter(|(_, v)| *v == q)
                    .map(|(i, v)| (NodeId::new(self.node_at(i)), distance.eval(&q, &v)))
                    .collect()
            }
        }
    }

    /// Every current vector, at f32, whichever precision the index holds.
    /// A quantized value widens back exactly -- f16 to f32 is lossless -- so
    /// this is the original value only when the index is unquantized, and the
    /// rounded one otherwise. That is what was stored, and what a reload must
    /// reproduce. Int8 widens back to each code times its scale, which is not
    /// the original value: int8 is lossy where f16 to f32 is not. In position
    /// order, so a rebuild inserts them in the order they first went in, and
    /// the same index rebuilds into the same graph.
    fn current_vectors(&self) -> Vec<StoredVector> {
        fn collect<T: Clone + Send + Sync>(
            index: &VectorIndex,
            points: &PointIndexation<'_, T>,
            widen: impl Fn(&[T]) -> Vec<f32>,
        ) -> Vec<StoredVector> {
            let mut slots: Vec<Option<Vec<f32>>> = vec![None; index.entries()];
            if points.get_nb_point() > 0 {
                for p in points {
                    let pos = p.get_origin_id();
                    if pos < slots.len() && index.is_current(pos) {
                        slots[pos] = Some(widen(p.get_v()));
                    }
                }
            }
            slots
                .into_iter()
                .enumerate()
                .filter_map(|(pos, v)| {
                    Some(StoredVector { node_id: index.node_at(pos), vector: v? })
                })
                .collect()
        }
        match &self.backend {
            Backend::F32(h) => collect(self, h.get_point_indexation(), |v| v.to_vec()),
            Backend::F16(h) => collect(self, h.get_point_indexation(), |v| {
                v.iter().map(|x| x.to_f32()).collect()
            }),
            Backend::I8(h) => collect(self, h.get_point_indexation(), dequantize_i8),
            Backend::Ivf(_) => {
                let f32s = self.ivf_f32.iter().cloned();
                let f16s = self.ivf_f16.iter().map(|v| v.iter().map(|x| x.to_f32()).collect());
                let i8s = self.ivf_i8.iter().map(|v| dequantize_i8(v));
                f32s.chain(f16s)
                    .chain(i8s)
                    .enumerate()
                    .filter(|(pos, _)| self.is_current(*pos))
                    .map(|(pos, vector)| StoredVector { node_id: self.node_at(pos), vector })
                    .collect()
            }
        }
    }

    /// The `k` nearest among the nodes `keep` passes, by exact scan, with the
    /// distances a search reports (#1969). For a filter that passes few
    /// nodes, where widening a graph search would walk mostly nodes it then
    /// throws away. `keep` is asked only about the index's current entries.
    pub fn search_exact_where(
        &self,
        query: &[f32],
        k: usize,
        keep: &dyn Fn(NodeId) -> bool,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        if query.len() != self.dimensions {
            return Err(VectorError::DimensionMismatch {
                expected: self.dimensions,
                got: query.len(),
            });
        }
        Ok(self.report(self.brute_force_where(query, k, keep)))
    }

    /// `search_exact_where` over a candidate set rather than the whole index
    /// (#445): only `candidates` are read, so a hierarchy subtree is scored
    /// without visiting the vectors outside it. Candidates without a current
    /// entry are skipped. The answer equals `search_exact_where` with a `keep`
    /// that passes exactly the candidates, ties included: entries are scored
    /// in storage order, as the full scan scores them.
    pub fn search_exact_among(
        &self,
        query: &[f32],
        k: usize,
        candidates: &[NodeId],
        keep: &dyn Fn(NodeId) -> bool,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        if query.len() != self.dimensions {
            return Err(VectorError::DimensionMismatch {
                expected: self.dimensions,
                got: query.len(),
            });
        }
        let mut positions: Vec<usize> = candidates
            .iter()
            .filter_map(|id| self.current.get(&id.as_u64()).copied())
            .collect();
        positions.sort_unstable();
        positions.dedup();
        positions.retain(|&i| keep(NodeId::new(self.node_at(i))));
        let distance = MetricDistance(self.metric);
        let scored: Vec<(usize, f32)> = match self.quantization {
            Quantization::None => positions
                .into_iter()
                .filter_map(|i| Some((i, distance.eval(query, &self.f32_at(i)?))))
                .collect(),
            Quantization::Fp16 => {
                let q: Vec<f16> = query.iter().map(|v| f16::from_f32(*v)).collect();
                positions
                    .into_iter()
                    .filter_map(|i| Some((i, distance.eval(&q, &self.f16_at(i)?))))
                    .collect()
            }
            Quantization::Int8 => {
                let q = quantize_i8(query);
                positions
                    .into_iter()
                    .filter_map(|i| Some((i, distance.eval(&q, &self.i8_at(i)?))))
                    .collect()
            }
        };
        let mut scored = rank_scored(scored, |pos| self.node_at(pos));
        scored.truncate(k);
        Ok(self.report(scored))
    }

    /// Exact nearest-neighbour search by linear scan over the current
    /// entries `keep` passes. Small indexes, and the graph search when it
    /// panics or comes back short, fall back to it. It ranks by the index's
    /// own metric, so it matches the graph; non-finite distances are skipped.
    fn brute_force_where(
        &self,
        query: &[f32],
        k: usize,
        keep: &dyn Fn(NodeId) -> bool,
    ) -> Vec<(NodeId, f32)> {
        let (scored, backend) = self.brute_force_where_with(query, k, keep, exact::gpu_min_work());
        exact::record(backend);
        scored
    }

    /// [`brute_force_where`](Self::brute_force_where), sending an f32 scan of
    /// at least `gpu_min_work` candidates x dimensions to the GPU when the
    /// build and the host allow it (#1977; see [`exact`]), and saying which
    /// device answered.
    pub(super) fn brute_force_where_with(
        &self,
        query: &[f32],
        k: usize,
        keep: &dyn Fn(NodeId) -> bool,
        gpu_min_work: usize,
    ) -> (Vec<(NodeId, f32)>, ExactBackend) {
        let distance = MetricDistance(self.metric);
        let mut backend = ExactBackend::Cpu;
        // The query is quantized to match what is stored, so the exact search
        // answers the same question the graph does. Comparing a full-precision
        // query against quantized vectors would make the fallback disagree with
        // the index it is standing in for, which is worse than either.
        let wanted = |i: usize| {
            i < self.entries() && self.is_current(i) && keep(NodeId::new(self.node_at(i)))
        };
        // An f32 scan goes to the GPU when it can (#1977). Its rows borrow
        // the values where they are held, the graph's points or the IVF
        // list, rather than copying them out.
        let mut score_f32 = |positions: Vec<usize>, rows: Vec<&[f32]>| -> Vec<(usize, f32)> {
            match exact::gpu_ranks(self.metric, query, &rows, self.dimensions, gpu_min_work) {
                Some(ranks) => {
                    backend = ExactBackend::Gpu;
                    positions.into_iter().zip(ranks).collect()
                }
                None => positions
                    .into_iter()
                    .zip(rows)
                    .map(|(pos, v)| (pos, distance.eval(query, v)))
                    .collect(),
            }
        };
        let scored: Vec<(usize, f32)> = match &self.backend {
            Backend::F32(h) => {
                let points = h.get_point_indexation();
                // An empty graph has no entry point, and its iterator would
                // unwrap one, so it is not walked.
                let picked: Vec<_> = if points.get_nb_point() == 0 {
                    Vec::new()
                } else {
                    points.into_iter().filter(|p| wanted(p.get_origin_id())).collect()
                };
                let positions = picked.iter().map(|p| p.get_origin_id()).collect();
                score_f32(positions, picked.iter().map(|p| p.get_v()).collect())
            }
            Backend::Ivf(_) if self.quantization == Quantization::None => {
                let positions: Vec<usize> =
                    (0..self.ivf_f32.len()).filter(|&i| wanted(i)).collect();
                let rows = positions.iter().map(|&i| self.ivf_f32[i].as_slice()).collect();
                score_f32(positions, rows)
            }
            Backend::Ivf(_) if self.quantization == Quantization::Int8 => {
                let q = quantize_i8(query);
                (0..self.ivf_i8.len())
                    .filter(|&i| wanted(i))
                    .map(|i| (i, distance.eval(&q, &self.ivf_i8[i])))
                    .collect()
            }
            Backend::Ivf(_) => {
                let q: Vec<f16> = query.iter().map(|v| f16::from_f32(*v)).collect();
                (0..self.ivf_f16.len())
                    .filter(|&i| wanted(i))
                    .map(|i| (i, distance.eval(&q, &self.ivf_f16[i])))
                    .collect()
            }
            Backend::F16(h) => {
                let q: Vec<f16> = query.iter().map(|v| f16::from_f32(*v)).collect();
                scan_points(h.get_point_indexation(), wanted, |v| distance.eval(&q, v))
            }
            Backend::I8(h) => {
                let q = quantize_i8(query);
                scan_points(h.get_point_indexation(), wanted, |v| distance.eval(&q, v))
            }
        };
        let mut scored = rank_scored(scored, |pos| self.node_at(pos));
        scored.truncate(k);
        (scored, backend)
    }

    /// Get dimensions
    pub fn dimensions(&self) -> usize {
        self.dimensions
    }

    /// Get metric
    pub fn metric(&self) -> DistanceMetric {
        self.metric
    }

    /// Nodes the index answers for. Superseded entries are not counted.
    pub fn len(&self) -> usize {
        self.current.len()
    }

    /// Check if index is empty
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Save index to disk by serializing stored vectors via bincode.
    /// On load, vectors are re-inserted into a fresh HNSW index.
    pub fn dump(&self, path: &std::path::Path) -> VectorResult<()> {
        let file = std::fs::File::create(path)?;
        let writer = std::io::BufWriter::new(file);
        // Always f32 on disk, whatever the index holds. Quantization is a
        // runtime memory choice, not a file format: a snapshot written by a
        // quantized index has to load into an unquantized one and the reverse.
        let as_f32: Vec<StoredVector> = self.current_vectors();
        bincode::serialize_into(writer, &as_f32)
            .map_err(|e| VectorError::IndexError(format!("serialization error: {}", e)))?;
        Ok(())
    }

    /// Load index from disk: deserialize stored vectors and re-insert into HNSW.
    pub fn load(
        path: &std::path::Path,
        dimensions: usize,
        metric: DistanceMetric,
    ) -> VectorResult<Self> {
        Self::load_with_quantization(path, dimensions, metric, Quantization::None)
    }

    /// Load, re-quantizing to the requested precision (NDS-09).
    ///
    /// The file is f32 either way, so this is the only place the choice is
    /// made: an index reloaded as `Fp16` re-rounds on the way in, and one
    /// reloaded as `None` from a file a quantized index wrote gets the rounded
    /// values back at full width. Neither is a migration.
    pub fn load_with_quantization(
        path: &std::path::Path,
        dimensions: usize,
        metric: DistanceMetric,
        quantization: Quantization,
    ) -> VectorResult<Self> {
        Self::load_with_params(path, dimensions, metric, quantization, HnswParams::default())
    }

    /// Load, building the graph with `params` (#1971).
    pub fn load_with_params(
        path: &std::path::Path,
        dimensions: usize,
        metric: DistanceMetric,
        quantization: Quantization,
        params: HnswParams,
    ) -> VectorResult<Self> {
        Self::load_with_kind(path, dimensions, metric, quantization, params, IndexKind::Hnsw)
    }

    /// Load an index of the given kind (#1975). An IVF index is trained
    /// once, on everything loaded, rather than as the vectors arrive.
    pub fn load_with_kind(
        path: &std::path::Path,
        dimensions: usize,
        metric: DistanceMetric,
        quantization: Quantization,
        params: HnswParams,
        kind: IndexKind,
    ) -> VectorResult<Self> {
        let mut index = Self::load_untrained(path, dimensions, metric, quantization, params, kind)?;
        index.train_if_due();
        Ok(index)
    }

    /// The vector list at `path`, inserted without training.
    fn load_untrained(
        path: &std::path::Path,
        dimensions: usize,
        metric: DistanceMetric,
        quantization: Quantization,
        params: HnswParams,
        kind: IndexKind,
    ) -> VectorResult<Self> {
        if !path.exists() {
            return Ok(Self::with_kind(dimensions, metric, quantization, params, kind));
        }
        let file = std::fs::File::open(path)?;
        let reader = std::io::BufReader::new(file);
        let stored_vectors: Vec<StoredVector> = bincode::deserialize_from(reader)
            .map_err(|e| VectorError::IndexError(format!("deserialization error: {}", e)))?;

        let mut index = Self::build_kind(
            dimensions,
            metric,
            quantization,
            params,
            kind,
            stored_vectors.len(),
        );
        for sv in &stored_vectors {
            index.insert(NodeId::new(sv.node_id), &sv.vector, false)?;
        }
        Ok(index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_vector_index_basic() {
        let mut index = VectorIndex::new(3, DistanceMetric::Cosine);
        
        // Add some vectors
        index.add(NodeId::new(1), &vec![1.0, 0.0, 0.0]).unwrap();
        index.add(NodeId::new(2), &vec![0.0, 1.0, 0.0]).unwrap();
        index.add(NodeId::new(3), &vec![0.0, 0.1, 0.9]).unwrap();
        
        // Search — HNSW is approximate and may return fewer than k results on very small graphs
        let results = index.search(&[1.0, 0.1, 0.0], 2).unwrap();
        assert!(results.len() >= 1 && results.len() <= 2);
        assert_eq!(results[0].0, NodeId::new(1));
    }

    #[test]
    fn test_vector_index_persistence() {
        let dir = tempfile::TempDir::new().unwrap();
        let dump_path = dir.path().join("test_vectors.bin");

        // Create and populate index
        let mut index = VectorIndex::new(3, DistanceMetric::Cosine);
        index.add(NodeId::new(1), &vec![1.0, 0.0, 0.0]).unwrap();
        index.add(NodeId::new(2), &vec![0.0, 1.0, 0.0]).unwrap();
        index.add(NodeId::new(3), &vec![0.0, 0.1, 0.9]).unwrap();
        assert_eq!(index.len(), 3);

        // Dump to disk
        index.dump(&dump_path).unwrap();

        // Load from disk
        let loaded = VectorIndex::load(&dump_path, 3, DistanceMetric::Cosine).unwrap();
        assert_eq!(loaded.len(), 3);
        assert_eq!(loaded.dimensions(), 3);

        // Verify search still works after reload
        let results = loaded.search(&[1.0, 0.1, 0.0], 2).unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, NodeId::new(1));
    }

    #[test]
    fn test_distance_metrics() {
        let v1 = vec![1.0, 0.0];
        let v2 = vec![0.0, 1.0];
        let v3 = vec![1.0, 1.0]; // Not normalized

        let cosine = CosineDistance;
        // Orthogonal
        assert!((cosine.eval(&v1, &v2) - 1.0).abs() < 1e-6); 
        // Same
        assert!((cosine.eval(&v1, &v1) - 0.0).abs() < 1e-6);
        
        let inner = InnerProductDistance;
        // Dot product = 0
        assert!((inner.eval(&v1, &v2) - 1.0).abs() < 1e-6); // 1.0 - 0.0
    }

    /// The Neo4j score of each metric (#1980): best is highest, and a larger
    /// distance always scores lower.
    #[test]
    fn scores_follow_neo4j_and_fall_as_distance_grows() {
        let close = |a: f64, b: f64| (a - b).abs() < 1e-9;
        // Cosine: identical 1, orthogonal 0.5, opposite 0.
        assert!(close(DistanceMetric::Cosine.score(0.0), 1.0));
        assert!(close(DistanceMetric::Cosine.score(1.0), 0.5));
        assert!(close(DistanceMetric::Cosine.score(2.0), 0.0));
        // L2: 1 / (1 + d²).
        assert!(close(DistanceMetric::L2.score(0.0), 1.0));
        assert!(close(DistanceMetric::L2.score(2.0), 0.2));
        // Inner product: (1 + dot) / 2, with distance 1 - dot.
        assert!(close(DistanceMetric::InnerProduct.score(0.0), 1.0));
        assert!(close(DistanceMetric::InnerProduct.score(1.0), 0.5));
        for metric in [DistanceMetric::Cosine, DistanceMetric::L2, DistanceMetric::InnerProduct] {
            let mut last = f64::INFINITY;
            for i in 0..200 {
                let s = metric.score(i as f32 * 0.01);
                assert!(s < last, "{metric:?}: score did not fall at d={}", i as f32 * 0.01);
                last = s;
            }
        }
        // The distance is the one the index reports.
        let (a, b) = ([1.0f32, 0.0], [0.0f32, 1.0]);
        assert!((DistanceMetric::Cosine.distance(&a, &b) - 1.0).abs() < 1e-6);
        assert!((DistanceMetric::L2.distance(&a, &b) - 2f32.sqrt()).abs() < 1e-6);
        assert!((DistanceMetric::InnerProduct.distance(&a, &b) - 1.0).abs() < 1e-6);
    }

    /// `n` distinct unit-ish vectors of dimension 8, deterministic.
    fn spread(n: usize) -> Vec<Vec<f32>> {
        (0..n)
            .map(|i| {
                (0..8)
                    .map(|d| {
                        (((i * 31 + d * 17) % 97) as f32 / 97.0)
                            + if d == i % 8 { 1.0 } else { 0.0 }
                    })
                    .collect()
            })
            .collect()
    }

    #[test]
    fn zero_vectors_are_at_distance_one() {
        assert_eq!(CosineDistance.eval(&[0.0, 0.0], &[1.0, 0.0]), 1.0);
        let z = [f16::from_f32(0.0), f16::from_f32(0.0)];
        let x = [f16::from_f32(1.0), f16::from_f32(0.0)];
        assert_eq!(CosineDistanceF16.eval(&z, &x), 1.0);
        assert_eq!(CosineDistanceF16.eval(&x, &x), 0.0);
        let y = [f16::from_f32(0.0), f16::from_f32(1.0)];
        assert!((CosineDistanceF16.eval(&x, &y) - 1.0).abs() < 1e-6);
        assert!((InnerProductDistance.eval(&[1.0, 0.0], &[1.0, 0.0])).abs() < 1e-6);
    }

    #[test]
    fn quantization_parse_and_width() {
        assert_eq!(Quantization::parse("F32"), Some(Quantization::None));
        assert_eq!(Quantization::parse("none"), Some(Quantization::None));
        assert_eq!(Quantization::parse("half"), Some(Quantization::Fp16));
        assert_eq!(Quantization::parse("fp16"), Some(Quantization::Fp16));
        assert_eq!(Quantization::parse("int8"), Some(Quantization::Int8));
        assert_eq!(Quantization::parse("int4"), None);
        assert_eq!(Quantization::Int8.bytes_per_value(), 1);
        assert_eq!(Quantization::None.bytes_per_value(), 4);
        assert_eq!(Quantization::Fp16.bytes_per_value(), 2);
    }

    #[test]
    fn dimension_mismatch_is_reported_on_add_and_search() {
        let mut index = VectorIndex::new(3, DistanceMetric::Cosine);
        match index.add(NodeId::new(1), &vec![1.0, 2.0]) {
            Err(VectorError::DimensionMismatch {
                expected: 3,
                got: 2,
            }) => {}
            other => panic!("expected a dimension mismatch, got {other:?}"),
        }
        assert!(matches!(
            index.search(&[1.0], 1),
            Err(VectorError::DimensionMismatch {
                expected: 3,
                got: 1
            })
        ));
        assert!(
            index.search(&[1.0, 0.0, 0.0], 3).unwrap().is_empty(),
            "empty index"
        );
    }

    #[test]
    fn fp16_index_stores_half_the_bytes_and_searches_exactly_when_small() {
        let mut q = VectorIndex::with_quantization(4, DistanceMetric::Cosine, Quantization::Fp16);
        let mut f = VectorIndex::new(4, DistanceMetric::Cosine);
        for (i, v) in [
            [1.0, 0.0, 0.0, 0.0],
            [0.0, 1.0, 0.0, 0.0],
            [0.0, 0.0, 1.0, 0.0],
        ]
        .iter()
        .enumerate()
        {
            q.add(NodeId::new(i as u64 + 1), &v.to_vec()).unwrap();
            f.add(NodeId::new(i as u64 + 1), &v.to_vec()).unwrap();
        }
        assert_eq!(q.quantization(), Quantization::Fp16);
        assert_eq!(q.vector_bytes() * 2, f.vector_bytes());
        // Three vectors of four f32 values, held once (#1973).
        assert_eq!(f.vector_bytes(), 3 * 4 * 4);
        let hits = q.search(&[0.0, 1.0, 0.0, 0.0], 2).unwrap();
        assert_eq!(hits[0].0, NodeId::new(2));
        assert_eq!(hits.len(), 2);
        let text = format!("{q:?}");
        assert!(text.contains("Fp16") && text.contains("len: 3"), "{text}");
    }

    #[test]
    fn large_indexes_search_the_graph_and_find_stored_vectors_exactly() {
        for quant in [Quantization::None, Quantization::Fp16] {
            let vectors = spread(200);
            let mut index = VectorIndex::with_quantization(8, DistanceMetric::Cosine, quant);
            for (i, v) in vectors.iter().enumerate() {
                index.add(NodeId::new(i as u64), v).unwrap();
            }
            assert_eq!(index.len(), 200);
            // A query that is a stored vector finds that vector first, at distance ~0.
            for probe in [0usize, 57, 199] {
                let hits = index.search(&vectors[probe], 5).unwrap();
                assert_eq!(
                    hits[0].0,
                    NodeId::new(probe as u64),
                    "{quant:?} probe {probe}"
                );
                assert!(hits[0].1 < 1e-3, "{quant:?}: {}", hits[0].1);
                assert!(hits.len() <= 5);
                assert!(hits.windows(2).all(|w| w[0].1 <= w[1].1));
            }
            // A query that is not stored still returns neighbours.
            let off: Vec<f32> = vectors[3].iter().map(|x| x + 0.01).collect();
            assert!(!index.search(&off, 3).unwrap().is_empty());
        }
    }

    #[test]
    fn load_of_a_missing_file_is_an_empty_index() {
        let dir = tempfile::tempdir().unwrap();
        let idx =
            VectorIndex::load(&dir.path().join("absent.hnsw"), 3, DistanceMetric::Cosine).unwrap();
        assert!(idx.is_empty());
        assert_eq!(idx.dimensions(), 3);
    }

    #[test]
    fn a_quantized_dump_reloads_at_either_precision() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.hnsw");
        let mut q = VectorIndex::with_quantization(2, DistanceMetric::Cosine, Quantization::Fp16);
        q.add(NodeId::new(7), &vec![0.5, 0.25]).unwrap();
        q.dump(&path).unwrap();

        let full = VectorIndex::load(&path, 2, DistanceMetric::Cosine).unwrap();
        assert_eq!(full.quantization(), Quantization::None);
        assert_eq!(full.len(), 1);
        assert_eq!(full.search(&[0.5, 0.25], 1).unwrap()[0].0, NodeId::new(7));

        let half = VectorIndex::load_with_quantization(
            &path,
            2,
            DistanceMetric::Cosine,
            Quantization::Fp16,
        )
        .unwrap();
        assert_eq!(half.quantization(), Quantization::Fp16);
        assert_eq!(half.search(&[0.5, 0.25], 1).unwrap()[0].0, NodeId::new(7));
    }

    #[test]
    fn loading_a_corrupt_file_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.hnsw");
        std::fs::write(&path, b"\xff\xff\xff\xff\xff\xff\xff\xff\xff").unwrap();
        match VectorIndex::load(&path, 2, DistanceMetric::Cosine) {
            Err(VectorError::IndexError(msg)) => assert!(msg.contains("deserialization"), "{msg}"),
            other => panic!("expected a deserialization error, got {other:?}"),
        }
    }
}

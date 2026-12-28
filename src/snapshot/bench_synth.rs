//! Parameterized Graph Benchmark & Workload Synthesizer (`.sgsnap` + OpenCypher)
//! and Three-Level Structural Fidelity Validator (EVAL-16, #2593).
//!
//! Enables PII-free extraction of structural & statistical specifications ([`BenchmarkSpec`])
//! from any [`GraphStore`] or `.sgsnap`, deterministic seeded regeneration at arbitrary scale
//! factors, parameterized OpenCypher workload synthesis across six query-shape choke-point
//! families (`chain`, `star`, `tree`, `cycle`, `varlen`, `hybrid-vector`), and quantitative
//! three-level structural fidelity certification:
//! - **L1 (Degree & Assortativity)**: Per-triple out/in-degree Kolmogorov–Smirnov (`KS`) and
//!   1-Wasserstein Earth-Mover's Distance (`EMD`) + Joint-Degree assortativity correlation.
//! - **L2 (3- & 4-Node Motif Spectrum)**: Connected triad & 4-node subgraph profile census
//!   (Milo et al., *Science* 2002) compared via Jensen–Shannon Divergence (`JSD`).
//! - **L3 (Structural Neighborhood Embedding Distribution)**: Scale-invariant 8-D node
//!   structural/spectral feature distributions compared via RBF-kernel Maximum Mean Discrepancy (`MMD`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Cursor;

use serde::{Deserialize, Serialize};

use crate::graph::{GraphStore, Label, NodeId, PropertyValue};
use crate::query::QueryEngine;
use crate::vector::index::Quantization;
use crate::vector::{DistanceMetric, HnswParams};

/// Log-spaced degree CDF evaluation grid (`log2` steps from `0` up to `1024+`).
const DEGREE_CDF_GRID: [usize; 12] = [0, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024];

/// Synthetic property distribution profile (contains zero raw source values or PII).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SynthPropKind {
    /// Unique deterministic identifier `"syn_<label>_<idx>"`.
    SequentialKey,
    /// Zipf-distributed categorical bucket `"cat_0" .. "cat_{cardinality-1}"`.
    ZipfCategorical { cardinality: usize, skew_alpha: f64 },
    /// Uniform integer range `[min, max]`.
    UniformInt { min: i64, max: i64 },
    /// Longitudinal state-machine / temporal lifecycle epoch (`ms`), advancing monotonically with `step_order`.
    TemporalLifecycleEpoch {
        start_ms: i64,
        span_ms: i64,
        step_order: u32,
    },
}

/// Property generator specification attached to a [`LabelSpec`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PropertyProfile {
    pub name: String,
    pub kind: SynthPropKind,
    pub indexed: bool,
}

/// Node label cardinality, property profiles, and optional HNSW vector dimension.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LabelSpec {
    pub label: String,
    pub count: usize,
    pub properties: Vec<PropertyProfile>,
    pub vector_dim: Option<usize>,
}

/// Directed `(source_label, edge_type, target_label)` topology & degree-skew specification.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TripleSpec {
    pub source_label: String,
    pub edge_type: String,
    pub target_label: String,
    pub edge_count: usize,
    /// Power-law / Zipf attachment exponent `α_out >= 0` (`0.0` = uniform random, `1.2` = heavy hub skew).
    pub out_zipf_alpha: f64,
    /// Power-law / Zipf attachment exponent `α_in >= 0`.
    pub in_zipf_alpha: f64,
    /// Probability `[0.0, 1.0]` of preferring targets in the same modular community / attribute bucket.
    pub homophily: f64,
    /// Probability `[0.0, 1.0]` of closing 2-hop wedges into triangles when `source_label == target_label`
    /// or compatible transitive triples exist.
    pub triad_closure_prob: f64,
}

/// Parameterized OpenCypher query-shape families targeting distinct query-planner choke-points.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum QueryShapeFamily {
    Chain,
    Star,
    Tree,
    TriangleCycle,
    VarLenPath,
    HybridVector,
}

impl QueryShapeFamily {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Chain => "chain",
            Self::Star => "star",
            Self::Tree => "tree",
            Self::TriangleCycle => "cycle",
            Self::VarLenPath => "varlen",
            Self::HybridVector => "hybrid-vector",
        }
    }
}

/// Declarative, PII-free parameterized benchmark & workload specification.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BenchmarkSpec {
    pub name: String,
    pub seed: u64,
    pub scale_factor: f64,
    pub labels: Vec<LabelSpec>,
    pub triples: Vec<TripleSpec>,
    pub queries_per_family: usize,
}

/// One synthesized OpenCypher benchmark query with its recorded row count.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlantedWorkloadQuery {
    pub id: String,
    pub family: QueryShapeFamily,
    pub cypher: String,
    pub params: HashMap<String, PropertyValue>,
    /// Rows this query returned against the graph the synthesizer had just built, recorded
    /// so that [`verify_workload_on_snapshot`] can re-check it after an export/import round
    /// trip. It is a reload-parity reference produced by the engine itself, not a ground
    /// truth derived independently of it: an engine bug is reproduced, not caught.
    pub recorded_row_count: usize,
}

/// Synthesized benchmark bundle: populated [`GraphStore`], gzipped `.sgsnap` bytes, and planted workload.
pub struct SynthesizedBenchmark {
    pub store: GraphStore,
    pub sgsnap_bytes: Vec<u8>,
    pub workload: Vec<PlantedWorkloadQuery>,
}

// ---------------------------------------------------------------------------
// Deterministic Seeded PRNG & Discrete Zipfian Sampler
// ---------------------------------------------------------------------------

struct SynthRng {
    state: u64,
}

impl SynthRng {
    fn new(seed: u64) -> Self {
        Self {
            state: seed ^ 0x9e37_79b9_7f4a_7c15,
        }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn next_f64(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64) / ((1u64 << 53) as f64)
    }

    fn next_usize(&mut self, len: usize) -> usize {
        if len <= 1 {
            0
        } else {
            (self.next_u64() as usize) % len
        }
    }
}

struct ZipfTable {
    cdf: Vec<f64>,
}

impl ZipfTable {
    fn new(n: usize, alpha: f64) -> Self {
        if n == 0 {
            return Self { cdf: Vec::new() };
        }
        if alpha <= 1e-6 {
            let inv = 1.0 / (n as f64);
            let cdf = (1..=n).map(|i| (i as f64) * inv).collect();
            return Self { cdf };
        }
        let mut cdf = Vec::with_capacity(n);
        let mut sum = 0.0_f64;
        for i in 1..=n {
            sum += (i as f64).powf(-alpha);
            cdf.push(sum);
        }
        if sum > 0.0 {
            for v in &mut cdf {
                *v /= sum;
            }
        }
        if let Some(last) = cdf.last_mut() {
            *last = 1.0;
        }
        Self { cdf }
    }

    fn sample(&self, rng: &mut SynthRng) -> usize {
        if self.cdf.len() <= 1 {
            return 0;
        }
        let u = rng.next_f64();
        match self
            .cdf
            .binary_search_by(|p| p.partial_cmp(&u).unwrap_or(std::cmp::Ordering::Equal))
        {
            Ok(idx) | Err(idx) => idx.min(self.cdf.len() - 1),
        }
    }
}

// ---------------------------------------------------------------------------
// PII-Free `BenchmarkSpec` Extraction from an Existing `GraphStore`
// ---------------------------------------------------------------------------

fn estimate_zipf_alpha(degrees: &[usize]) -> f64 {
    let active: Vec<usize> = degrees.iter().copied().filter(|&d| d > 0).collect();
    if active.len() < 4 {
        return 0.0;
    }
    let sum: usize = active.iter().sum();
    let mean = (sum as f64) / (active.len() as f64);
    let max_d = active.iter().copied().max().unwrap_or(1) as f64;
    if mean <= 1e-6 || max_d <= mean * 1.35 {
        return 0.0;
    }
    // Calibrate Zipf exponent from empirical max-to-mean hub ratio `max_d / mean` over `N` active vertices.
    let n = active.len() as f64;
    let ratio = (max_d / mean).clamp(1.0, n);
    let alpha = (ratio.ln() / n.ln().max(1.0)) * 1.85;
    alpha.clamp(0.0, 2.2)
}

fn estimate_label_triad_closure(store: &GraphStore, nodes: &[NodeId]) -> f64 {
    if nodes.len() < 3 {
        return 0.0;
    }
    let sample_cap = nodes.len().min(200);
    let mut wedges = 0usize;
    let mut closed = 0usize;
    for &u in &nodes[..sample_cap] {
        let neigh: Vec<NodeId> = store
            .get_outgoing_edges(u)
            .into_iter()
            .map(|e| e.target)
            .filter(|&v| v != u)
            .collect();
        if neigh.len() < 2 {
            continue;
        }
        let neigh_set: HashSet<NodeId> = neigh.iter().copied().collect();
        let cap = neigh.len().min(16);
        for &v in &neigh[..cap] {
            for e2 in store.get_outgoing_edges(v) {
                if e2.target != u && e2.target != v {
                    wedges += 1;
                    if neigh_set.contains(&e2.target) {
                        closed += 1;
                    }
                }
            }
        }
    }
    if wedges == 0 {
        0.0
    } else {
        ((closed as f64) / (wedges as f64)).clamp(0.0, 0.95)
    }
}

impl BenchmarkSpec {
    /// Extract a [`BenchmarkSpec`] from `store` that carries no source value.
    ///
    /// Structural degree/motif descriptors and typed property summaries only: string values
    /// are hashed to a distinct-count, integer ranges are bucketed by
    /// [`bucketed_int_range`] to an order of magnitude rather than copied. Property values are
    /// read from at most the first 128 nodes per label, so the ranges and distinct counts
    /// describe that sample. Schema names
    /// (labels, edge types, property names) are kept, and are the one thing a reader of the
    /// spec can learn about the source.
    pub fn extract_from_store(
        store: &GraphStore,
        name: impl Into<String>,
        scale_factor: f64,
        seed: u64,
    ) -> Self {
        let sf = scale_factor.max(0.05);
        let mut nodes_by_label: BTreeMap<String, Vec<NodeId>> = BTreeMap::new();
        for node in store.all_nodes() {
            if let Some(first_lbl) = node.labels.iter().next() {
                nodes_by_label
                    .entry(first_lbl.as_str().to_string())
                    .or_default()
                    .push(node.id);
            }
        }

        let mut labels = Vec::with_capacity(nodes_by_label.len());
        let mut label_closure: HashMap<String, f64> = HashMap::new();

        for (lbl_idx, (lbl_name, nids)) in nodes_by_label.iter().enumerate() {
            label_closure.insert(lbl_name.clone(), estimate_label_triad_closure(store, nids));
            let scaled_count = ((nids.len() as f64) * sf).round().max(2.0) as usize;
            let sample_n = nids.len().min(128);

            // Inspect property types & numeric ranges without copying raw strings!
            let mut int_bounds: BTreeMap<String, (i64, i64, usize)> = BTreeMap::new();
            let mut str_distinct: BTreeMap<String, HashSet<u64>> = BTreeMap::new();
            let mut vec_dim: Option<usize> = None;

            for &nid in &nids[..sample_n] {
                for (k, v) in store.node_properties_merged(nid) {
                    if k.starts_with('_') {
                        continue;
                    }
                    match v {
                        PropertyValue::Integer(iv) => {
                            let e = int_bounds.entry(k).or_insert((iv, iv, 0));
                            e.0 = e.0.min(iv);
                            e.1 = e.1.max(iv);
                            e.2 += 1;
                        }
                        PropertyValue::String(sv) => {
                            // Hash string immediately so no PII string ever leaves this loop!
                            let mut h = 0xcbf2_9ce4_8422_2325_u64;
                            for &b in sv.as_bytes() {
                                h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
                            }
                            str_distinct.entry(k).or_default().insert(h);
                        }
                        PropertyValue::Vector(vec) => {
                            if !vec.is_empty() {
                                vec_dim = Some(vec.len());
                            }
                        }
                        _ => {}
                    }
                }
            }

            let mut props = vec![PropertyProfile {
                name: "syn_id".to_string(),
                kind: SynthPropKind::SequentialKey,
                indexed: true,
            }];

            for (k, hashes) in str_distinct {
                if k == "syn_id" {
                    continue;
                }
                // Sanitize property name if non-alphanumeric; never retain values.
                let safe_name = format!("cat_{}", sanitize_ident(&k));
                let card = hashes.len().clamp(2, 64);
                props.push(PropertyProfile {
                    name: safe_name,
                    kind: SynthPropKind::ZipfCategorical {
                        cardinality: card,
                        skew_alpha: 0.7,
                    },
                    indexed: true,
                });
            }

            for (k, (lo, hi, _)) in int_bounds {
                let safe_name = format!("num_{}", sanitize_ident(&k));
                let (min, max) = bucketed_int_range(lo, hi);
                props.push(PropertyProfile {
                    name: safe_name,
                    kind: SynthPropKind::UniformInt { min, max },
                    indexed: false,
                });
            }

            // Always include a deterministic lifecycle timestamp for temporal ordering queries
            props.push(PropertyProfile {
                name: "lifecycle_ts".to_string(),
                kind: SynthPropKind::TemporalLifecycleEpoch {
                    start_ms: 1_700_000_000_000 + (lbl_idx as i64) * 86_400_000,
                    span_ms: 30 * 86_400_000,
                    step_order: lbl_idx as u32,
                },
                indexed: false,
            });

            labels.push(LabelSpec {
                label: lbl_name.clone(),
                count: scaled_count,
                properties: props,
                vector_dim: vec_dim,
            });
        }

        // Collect per-triple edge counts and empirical out/in degree distributions
        let mut triple_outs: BTreeMap<(String, String, String), (usize, HashMap<NodeId, usize>, HashMap<NodeId, usize>)> =
            BTreeMap::new();
        for node in store.all_nodes() {
            let Some(sl) = node.labels.iter().next().map(|l| l.as_str().to_string()) else {
                continue;
            };
            for (_, _, tgt_id, et) in store.get_outgoing_edge_targets(node.id) {
                if let Some(tl) = store
                    .get_node(tgt_id)
                    .and_then(|n| n.labels.iter().next().map(|l| l.as_str().to_string()))
                {
                    let entry = triple_outs
                        .entry((sl.clone(), et.as_str().to_string(), tl))
                        .or_insert_with(|| (0, HashMap::new(), HashMap::new()));
                    entry.0 += 1;
                    *entry.1.entry(node.id).or_insert(0) += 1;
                    *entry.2.entry(tgt_id).or_insert(0) += 1;
                }
            }
        }

        let mut triples = Vec::with_capacity(triple_outs.len());
        for ((sl, et, tl), (cnt, out_map, in_map)) in triple_outs {
            let src_total = nodes_by_label.get(&sl).map_or(1, Vec::len);
            let tgt_total = nodes_by_label.get(&tl).map_or(1, Vec::len);
            let mut out_degs: Vec<usize> = out_map.values().copied().collect();
            out_degs.resize(src_total, 0);
            let mut in_degs: Vec<usize> = in_map.values().copied().collect();
            in_degs.resize(tgt_total, 0);

            let closure = if sl == tl {
                label_closure.get(&sl).copied().unwrap_or(0.0)
            } else {
                0.0
            };
            triples.push(TripleSpec {
                source_label: sl,
                edge_type: et,
                target_label: tl,
                edge_count: ((cnt as f64) * sf).round().max(1.0) as usize,
                out_zipf_alpha: estimate_zipf_alpha(&out_degs),
                in_zipf_alpha: estimate_zipf_alpha(&in_degs),
                homophily: 0.35,
                triad_closure_prob: closure,
            });
        }

        Self {
            name: name.into(),
            seed,
            scale_factor: sf,
            labels,
            triples,
            queries_per_family: 2,
        }
    }
}

/// Smallest power of ten that keeps at most two significant decimal digits of `magnitude`.
fn magnitude_granule(magnitude: u64) -> u64 {
    let mut g = 1u64;
    let mut m = magnitude;
    while m >= 100 {
        m /= 10;
        g = g.saturating_mul(10);
    }
    g
}

/// Bucket an observed integer range into a range that reproduces **no source value**.
///
/// The exact minimum and maximum of a column are themselves data: a single-row label with
/// `ssn: 123456789` would otherwise put that number in the spec, and from there into every
/// synthesized node. Only the order of magnitude of the range survives:
/// - bounds are rounded outward to a power-of-ten granule that keeps at most two significant
///   digits, and a bound that lands exactly on an observed value is pushed out one more granule;
/// - a small domain (everything below 100, where a granule of 1 would copy the values) becomes
///   a fixed bucket, `0..=9` or `0..=99`, mirrored below zero when the column goes negative.
///
/// Synthesis quality is unaffected: the generator needs a plausible range, not the real one.
fn bucketed_int_range(lo: i64, hi: i64) -> (i64, i64) {
    let (lo, hi) = if lo <= hi { (lo, hi) } else { (hi, lo) };
    let magnitude = lo.unsigned_abs().max(hi.unsigned_abs());
    let g = magnitude_granule(magnitude) as i128;
    if g <= 1 {
        // Small domain: a fixed bucket. The width is not kept either, because for a column
        // that starts at zero the width is the maximum.
        let cap = if magnitude < 10 { 9 } else { 99 };
        return (if lo < 0 { -cap } else { 0 }, cap);
    }
    let floor_to = |v: i128| -> i128 { v - v.rem_euclid(g) };
    let mut qlo = floor_to(lo as i128);
    let mut qhi = floor_to(hi as i128) + g;
    if qlo == lo as i128 {
        qlo -= g;
    }
    if qhi == hi as i128 {
        qhi += g;
    }
    let clamp = |v: i128| v.clamp(i64::MIN as i128, i64::MAX as i128) as i64;
    let qlo = clamp(qlo);
    let qhi = clamp(qhi);
    (qlo, qhi.max(qlo.saturating_add(1)))
}

fn sanitize_ident(raw: &str) -> String {
    let s: String = raw
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_lowercase() } else { '_' })
        .collect();
    if s.is_empty() {
        "field".to_string()
    } else {
        s
    }
}

// ---------------------------------------------------------------------------
// Deterministic `.sgsnap` + Planted OpenCypher Workload Synthesizer
// ---------------------------------------------------------------------------

/// Synthesize a deterministic [`GraphStore`], gzipped `.sgsnap` payload, and parameterized
/// OpenCypher query workload from `spec`.
///
/// Deterministic in content, not in bytes: the `.sgsnap` header carries a wall-clock
/// timestamp and nodes carry `created_at`/`updated_at`, so two runs of the same spec give
/// the same graph and the same workload, not the same file hash.
pub fn synthesize_benchmark(spec: &BenchmarkSpec) -> Result<SynthesizedBenchmark, String> {
    let mut rng = SynthRng::new(spec.seed);
    let mut store = GraphStore::new();

    let mut label_nodes: BTreeMap<String, Vec<NodeId>> = BTreeMap::new();
    let mut node_community: HashMap<NodeId, usize> = HashMap::new();
    let num_communities = 8usize;

    // 1. Create nodes, indexes, synthetic properties, and optional HNSW vectors
    for lspec in &spec.labels {
        let lbl = Label::new(lspec.label.as_str());
        for p in &lspec.properties {
            if p.indexed {
                store.create_property_index(&lbl, &p.name);
            }
        }
        if let Some(dim) = lspec.vector_dim.filter(|&d| d > 0) {
            store
                .vector_index
                .create_index_with_params(
                    Some(&format!("{}_vec_idx", lspec.label.to_lowercase())),
                    &lspec.label,
                    "embedding",
                    dim,
                    DistanceMetric::Cosine,
                    Quantization::None,
                    HnswParams {
                        m: 12,
                        ef_construction: 48,
                        ef: Some(32),
                    },
                )
                .map_err(|e| e.to_string())?;
        }

        let count = lspec.count.max(1);
        let mut ids = Vec::with_capacity(count);
        // Pre-build any Zipf tables for categorical properties
        let prop_zipfs: Vec<Option<ZipfTable>> = lspec
            .properties
            .iter()
            .map(|p| match p.kind {
                SynthPropKind::ZipfCategorical {
                    cardinality,
                    skew_alpha,
                } => Some(ZipfTable::new(cardinality.max(1), skew_alpha)),
                _ => None,
            })
            .collect();

        for i in 0..count {
            let nid = store.create_node(lspec.label.as_str());
            let comm = i % num_communities;
            node_community.insert(nid, comm);
            store
                .set_node_property("default", nid, "community_bucket", comm as i64)
                .map_err(|e| e.to_string())?;

            for (pi, p) in lspec.properties.iter().enumerate() {
                let val = match &p.kind {
                    SynthPropKind::SequentialKey => {
                        PropertyValue::String(format!("syn_{}_{}", lspec.label.to_lowercase(), i))
                    }
                    SynthPropKind::ZipfCategorical { .. } => {
                        let bucket = prop_zipfs[pi]
                            .as_ref()
                            .map_or(0, |zt| zt.sample(&mut rng));
                        PropertyValue::String(format!("cat_{bucket}"))
                    }
                    SynthPropKind::UniformInt { min, max } => {
                        // i128 throughout: `max - min` overflows i64 on a wide range, which
                        // panicked in debug and wrapped to a one-value span in release.
                        // `max` is inclusive, as the field documents.
                        let lo = (*min).min(*max) as i128;
                        let hi = (*min).max(*max) as i128;
                        let span = (hi - lo + 1).max(1) as u128;
                        let v = lo + ((u128::from(rng.next_u64()) % span) as i128);
                        PropertyValue::Integer(v.clamp(i64::MIN as i128, i64::MAX as i128) as i64)
                    }
                    SynthPropKind::TemporalLifecycleEpoch {
                        start_ms,
                        span_ms,
                        step_order,
                    } => {
                        let frac = (i as f64) / (count.max(1) as f64);
                        let ts = start_ms
                            + (*step_order as i64) * 3_600_000
                            + ((frac * (*span_ms as f64)) as i64);
                        PropertyValue::Integer(ts)
                    }
                };
                store
                    .set_node_property("default", nid, &p.name, val)
                    .map_err(|e| e.to_string())?;
            }

            if let Some(dim) = lspec.vector_dim.filter(|&d| d > 0) {
                let mut vec = Vec::with_capacity(dim);
                let mut norm_sq = 0.0_f32;
                for _ in 0..dim {
                    let x = (rng.next_f64() as f32) * 2.0 - 1.0;
                    norm_sq += x * x;
                    vec.push(x);
                }
                let norm = norm_sq.sqrt().max(1e-6);
                for x in &mut vec {
                    *x /= norm;
                }
                store
                    .set_node_property("default", nid, "embedding", PropertyValue::Vector(vec.clone()))
                    .map_err(|e| e.to_string())?;
                store
                    .vector_index
                    .add_vector(&lspec.label, "embedding", nid, &vec)
                    .map_err(|e| e.to_string())?;
            }

            ids.push(nid);
        }
        label_nodes.insert(lspec.label.clone(), ids);
    }

    // 2. Synthesize directed edges honoring Zipf hub-skew, homophily, and triadic closure
    for tspec in &spec.triples {
        let Some(srcs) = label_nodes.get(&tspec.source_label) else {
            continue;
        };
        let Some(tgts) = label_nodes.get(&tspec.target_label) else {
            continue;
        };
        if srcs.is_empty() || tgts.is_empty() {
            continue;
        }
        let out_zipf = ZipfTable::new(srcs.len(), tspec.out_zipf_alpha);
        let in_zipf = ZipfTable::new(tgts.len(), tspec.in_zipf_alpha);
        let same_label = tspec.source_label == tspec.target_label;

        // Track adjacency per source during generation to support fast wedge closure & duplicate avoidance
        let mut local_adj: HashMap<NodeId, Vec<NodeId>> = HashMap::new();
        let mut edge_set: HashSet<(NodeId, NodeId)> = HashSet::with_capacity(tspec.edge_count);

        let mut created = 0usize;
        let max_attempts = tspec.edge_count.saturating_mul(6).max(32);
        let mut attempts = 0usize;

        while created < tspec.edge_count && attempts < max_attempts {
            attempts += 1;
            let u = srcs[out_zipf.sample(&mut rng)];

            // Optional triadic wedge closure `u -> w -> v => add u -> v`
            let mut chosen_v: Option<NodeId> = None;
            if same_label
                && tspec.triad_closure_prob > 0.0
                && rng.next_f64() < tspec.triad_closure_prob
            {
                if let Some(u_neigh) = local_adj.get(&u).filter(|n| !n.is_empty()) {
                    let w = u_neigh[rng.next_usize(u_neigh.len())];
                    if let Some(w_neigh) = local_adj.get(&w).filter(|n| !n.is_empty()) {
                        let cand = w_neigh[rng.next_usize(w_neigh.len())];
                        if cand != u && !edge_set.contains(&(u, cand)) {
                            chosen_v = Some(cand);
                        }
                    }
                }
            }

            let v = match chosen_v {
                Some(c) => c,
                None => {
                    let mut idx = in_zipf.sample(&mut rng);
                    if tspec.homophily > 0.0 && rng.next_f64() < tspec.homophily {
                        let u_comm = node_community.get(&u).copied().unwrap_or(0);
                        // Probe up to 4 candidates from Zipf target distribution matching community
                        for _ in 0..4 {
                            let cand = tgts[idx];
                            if node_community.get(&cand).copied() == Some(u_comm) {
                                break;
                            }
                            idx = in_zipf.sample(&mut rng);
                        }
                    }
                    tgts[idx]
                }
            };

            if same_label && u == v {
                continue;
            }
            if !edge_set.insert((u, v)) {
                continue;
            }
            store
                .create_edge(u, v, tspec.edge_type.as_str())
                .map_err(|e| e.to_string())?;
            local_adj.entry(u).or_default().push(v);
            created += 1;
        }
    }

    // 3. Export `.sgsnap` bytes
    let mut sgsnap_bytes = Vec::new();
    crate::snapshot::export_tenant(&store, &mut sgsnap_bytes).map_err(|e| e.to_string())?;

    // 4. Generate parameterized OpenCypher workload across all 6 query-shape families & plant ground truth
    let workload = synthesize_workload(spec, &store)?;

    Ok(SynthesizedBenchmark {
        store,
        sgsnap_bytes,
        workload,
    })
}

/// `name` as Cypher accepts it: bare when it is an identifier, in backticks otherwise. An
/// extracted label such as `Adverse Event` is legal in a store and not in a bare pattern.
fn cypher_name(name: &str) -> String {
    let bare = name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if bare {
        name.to_string()
    } else {
        format!("`{}`", name.replace('`', "``"))
    }
}

fn synthesize_workload(
    spec: &BenchmarkSpec,
    store: &GraphStore,
) -> Result<Vec<PlantedWorkloadQuery>, String> {
    let engine = QueryEngine::new();
    let mut queries = Vec::new();

    let eval_and_push = |queries: &mut Vec<PlantedWorkloadQuery>,
                         id: String,
                         family: QueryShapeFamily,
                         cypher: String,
                         params: HashMap<String, PropertyValue>|
     -> Result<(), String> {
        let batch = engine
            .execute_with_params(&cypher, store, &params)
            .map_err(|e| format!("workload query `{id}` ({cypher}) failed: {e}"))?;
        queries.push(PlantedWorkloadQuery {
            id,
            family,
            cypher,
            params,
            recorded_row_count: batch.records.len(),
        });
        Ok(())
    };

    if let Some(t0) = spec.triples.first() {
        // Family 1: Chain (1-hop or 2-hop join chain with bound parameter)
        let mut params = HashMap::new();
        params.insert("bucket".to_string(), PropertyValue::Integer(0));
        let chain_cypher = if let Some(t1) = spec
            .triples
            .iter()
            .find(|t| t.source_label == t0.target_label)
        {
            format!(
                "MATCH (a:{})-[:{}]->(b:{})-[:{}]->(c:{}) WHERE a.community_bucket = $bucket RETURN a, c LIMIT 50",
                cypher_name(&t0.source_label), cypher_name(&t0.edge_type), cypher_name(&t0.target_label), cypher_name(&t1.edge_type), cypher_name(&t1.target_label)
            )
        } else {
            format!(
                "MATCH (a:{})-[:{}]->(b:{}) WHERE a.community_bucket = $bucket RETURN a, b LIMIT 50",
                cypher_name(&t0.source_label), cypher_name(&t0.edge_type), cypher_name(&t0.target_label)
            )
        };
        eval_and_push(
            &mut queries,
            "q_chain_1".to_string(),
            QueryShapeFamily::Chain,
            chain_cypher,
            params,
        )?;

        // Family 2: Star (central hub node joining two incident branches)
        let second_branch = spec
            .triples
            .iter()
            .find(|t| t.source_label == t0.source_label && t.edge_type != t0.edge_type)
            .unwrap_or(t0);
        let star_cypher = format!(
            "MATCH (hub:{})-[:{}]->(b1:{}), (hub)-[:{}]->(b2:{}) WHERE hub.community_bucket = $bucket RETURN hub, count(b1) AS fanout LIMIT 25",
            cypher_name(&t0.source_label),
            cypher_name(&t0.edge_type),
            cypher_name(&t0.target_label),
            cypher_name(&second_branch.edge_type),
            cypher_name(&second_branch.target_label)
        );
        let mut p_star = HashMap::new();
        p_star.insert("bucket".to_string(), PropertyValue::Integer(0));
        eval_and_push(
            &mut queries,
            "q_star_1".to_string(),
            QueryShapeFamily::Star,
            star_cypher,
            p_star,
        )?;

        // Family 3: Tree (root branching across 2 levels)
        let child_triple = spec
            .triples
            .iter()
            .find(|t| t.source_label == t0.target_label)
            .unwrap_or(t0);
        let tree_cypher = format!(
            "MATCH (root:{})-[:{}]->(mid:{}), (m2:{})-[:{}]->(leaf:{}) WHERE m2 = mid AND root.community_bucket = $bucket RETURN root, count(leaf) AS leaves LIMIT 25",
            cypher_name(&t0.source_label),
            cypher_name(&t0.edge_type),
            cypher_name(&t0.target_label),
            cypher_name(&child_triple.source_label),
            cypher_name(&child_triple.edge_type),
            cypher_name(&child_triple.target_label)
        );
        let mut p_tree = HashMap::new();
        p_tree.insert("bucket".to_string(), PropertyValue::Integer(1));
        eval_and_push(
            &mut queries,
            "q_tree_1".to_string(),
            QueryShapeFamily::Tree,
            tree_cypher,
            p_tree,
        )?;

        // Family 4: TriangleCycle (closed 3-cycle WCOJ choke-point when self-loop triple exists, else 2-path diamond)
        let cycle_cypher = if let Some(st) = spec
            .triples
            .iter()
            .find(|t| t.source_label == t.target_label)
        {
            format!(
                "MATCH (a:{0})-[:{1}]->(b:{0})-[:{1}]->(c:{0}), (a)-[:{1}]->(c) RETURN a, b, c LIMIT 40",
                cypher_name(&st.source_label), cypher_name(&st.edge_type)
            )
        } else {
            format!(
                "MATCH (a:{0})-[:{1}]->(b:{2}), (a2:{0})-[:{1}]->(b) WHERE a <> a2 RETURN a, a2, b LIMIT 40",
                cypher_name(&t0.source_label), cypher_name(&t0.edge_type), cypher_name(&t0.target_label)
            )
        };
        eval_and_push(
            &mut queries,
            "q_cycle_1".to_string(),
            QueryShapeFamily::TriangleCycle,
            cycle_cypher,
            HashMap::new(),
        )?;

        // Family 5: Variable-Length Path (`*1..3`)
        let varlen_cypher = format!(
            "MATCH (a:{})-[:{}*1..2]->(b) WHERE a.syn_id = $seed_id RETURN DISTINCT b LIMIT 50",
            cypher_name(&t0.source_label), cypher_name(&t0.edge_type)
        );
        let mut p_vl = HashMap::new();
        p_vl.insert(
            "seed_id".to_string(),
            PropertyValue::String(format!("syn_{}_0", t0.source_label.to_lowercase())),
        );
        eval_and_push(
            &mut queries,
            "q_varlen_1".to_string(),
            QueryShapeFamily::VarLenPath,
            varlen_cypher,
            p_vl,
        )?;
    }

    // Family 6: HybridVector (when any label carries `vector_dim`)
    if let Some(vlabel) = spec.labels.iter().find(|l| l.vector_dim.unwrap_or(0) > 0) {
        let dim = vlabel.vector_dim.unwrap_or(4);
        let qvec_lit = (0..dim)
            .map(|i| if i == 0 { "1.0" } else { "0.0" })
            .collect::<Vec<_>>()
            .join(", ");
        let idx_name = format!("{}_vec_idx", vlabel.label.to_lowercase());
        let hyb_cypher = if let Some(tr) = spec
            .triples
            .iter()
            .find(|t| t.source_label == vlabel.label)
        {
            format!(
                "CALL db.index.vector.queryNodes('{idx_name}', 5, [{qvec_lit}]) YIELD node, score MATCH (node)-[:{}]->(m:{}) RETURN node, m, score LIMIT 20",
                cypher_name(&tr.edge_type), cypher_name(&tr.target_label)
            )
        } else {
            format!(
                "CALL db.index.vector.queryNodes('{idx_name}', 5, [{qvec_lit}]) YIELD node, score RETURN node, score"
            )
        };
        eval_and_push(
            &mut queries,
            "q_hybrid_vec_1".to_string(),
            QueryShapeFamily::HybridVector,
            hyb_cypher,
            HashMap::new(),
        )?;
    }

    Ok(queries)
}

/// Verify that a restored `.sgsnap` reproduces every recorded workload row count.
///
/// `HybridVector` queries are skipped: the HNSW index is runtime state that an import does
/// not rebuild, so five of the six families are covered here, not all six.
pub fn verify_workload_on_snapshot(
    sgsnap_bytes: &[u8],
    workload: &[PlantedWorkloadQuery],
) -> Result<(), String> {
    let mut restored = GraphStore::new();
    crate::snapshot::import_tenant(&mut restored, Cursor::new(sgsnap_bytes))
        .map_err(|e| e.to_string())?;
    let engine = QueryEngine::new();
    for q in workload {
        // HybridVector requires rebuilding runtime HNSW index if node vectors were imported without index DDL
        if q.family == QueryShapeFamily::HybridVector {
            continue;
        }
        let batch = engine
            .execute_with_params(&q.cypher, &restored, &q.params)
            .map_err(|e| format!("restored query `{}` failed: {e}", q.id))?;
        if batch.records.len() != q.recorded_row_count {
            return Err(format!(
                "query `{}` expected {} rows on restored .sgsnap, got {}",
                q.id,
                q.recorded_row_count,
                batch.records.len()
            ));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Three-Level Structural Signature & Cross-Domain Fidelity Auditor (#2593)
// ---------------------------------------------------------------------------

/// Multi-level structural fingerprint of a property graph (`L1` Degree/JDM, `L2` Motif Spectrum, `L3` Node Embeddings).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StructuralSignature {
    pub graph_name: String,
    pub node_count: usize,
    pub edge_count: usize,
    pub label_count: usize,
    pub triple_count: usize,
    /// L1: Global out-degree and in-degree empirical CDFs over [`DEGREE_CDF_GRID`] + degree assortativity `[-1, 1]`.
    pub l1_out_degree_cdf: Vec<f64>,
    pub l1_in_degree_cdf: Vec<f64>,
    pub l1_per_triple_out_cdf: BTreeMap<String, Vec<f64>>,
    pub l1_assortativity: f64,
    /// L2: Normalized 7-component 3-node triad & 4-node motif probability simplex:
    /// `[OutStar3, InStar3, Chain3, FeedForwardTri3, CycleTri3, Star4, BiFanCycle4]`.
    pub l2_motif_spectrum: [f64; 7],
    /// L3: Sampled 8-D scale-invariant neighborhood structural feature vectors (`<= 256` vertices).
    pub l3_node_embeddings: Vec<[f64; 8]>,
}

/// Quantitative 3-level fidelity comparison between a reference graph and a candidate/synthesized graph.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct FidelityAuditReport {
    /// L1 Kolmogorov–Smirnov distance `sup_x |F_A(x) - F_B(x)| ∈ [0, 1]`, taken as the
    /// supremum over the global out/in-degree CDFs **and** every per-triple CDF. A triple
    /// present in only one of the two graphs scores the maximum distance `1.0`: a lost or
    /// invented edge type is a total mismatch, not an absence of evidence.
    pub l1_degree_ks: f64,
    /// Average of the same distances: half the mean of the global out/in distances, half the
    /// mean over triples. An average over many triples hides the one that is wrong, so read it
    /// beside [`Self::l1_degree_ks`], not in place of it.
    pub l1_degree_ks_mean: f64,
    /// L1 normalized 1-Wasserstein Earth-Mover's Distance across the log-degree grid,
    /// worst case over the same set of CDFs as [`Self::l1_degree_ks`] `∈ [0, 1]`.
    pub l1_degree_emd: f64,
    /// L1 Joint-Degree assortativity absolute difference.
    pub l1_assortativity_gap: f64,
    /// L2 Motif spectrum Jensen–Shannon Divergence `∈ [0, 1]` (`base-2` normalized).
    pub l2_motif_jsd: f64,
    /// L3 RBF-kernel Maximum Mean Discrepancy (`MMD`) over 8-D structural node embeddings.
    pub l3_structural_mmd: f64,
}

impl FidelityAuditReport {
    /// All three distances within tolerance. `max_l1_ks` bounds [`Self::l1_degree_ks_mean`];
    /// the worst single CDF, [`Self::l1_degree_ks`], is reported and not gated, because on
    /// graphs of a few hundred nodes it varies by seed as much as between good and random.
    ///
    /// Choose the tolerances against a null model, not by eye: on a graph of a few hundred
    /// nodes a uniform random graph with the same label and edge counts reaches `l1_degree_ks_mean`
    /// and `l3_structural_mmd` as good as a faithful synthesis, so those two terms admit noise
    /// unless the motif term is tight. `tests/parameterized_benchmark_synthesizer.rs` pins its
    /// values that way.
    pub fn passes_tolerance(&self, max_l1_ks: f64, max_l2_jsd: f64, max_l3_mmd: f64) -> bool {
        self.l1_degree_ks_mean <= max_l1_ks
            && self.l2_motif_jsd <= max_l2_jsd
            && self.l3_structural_mmd <= max_l3_mmd
    }
}

fn empirical_cdf_on_grid(degrees: &[usize]) -> Vec<f64> {
    if degrees.is_empty() {
        return vec![1.0; DEGREE_CDF_GRID.len()];
    }
    let n = degrees.len() as f64;
    DEGREE_CDF_GRID
        .iter()
        .map(|&bound| {
            let le = degrees.iter().filter(|&&d| d <= bound).count() as f64;
            le / n
        })
        .collect()
}

/// Compute the 3-level (`L1`, `L2`, `L3`) [`StructuralSignature`] of `store`.
pub fn compute_structural_signature(
    store: &GraphStore,
    graph_name: impl Into<String>,
) -> StructuralSignature {
    let all_nodes: Vec<NodeId> = store.all_nodes().into_iter().map(|n| n.id).collect();
    let n_vertices = all_nodes.len();

    let mut out_adj: HashMap<NodeId, Vec<NodeId>> = HashMap::with_capacity(n_vertices);
    let mut in_deg: HashMap<NodeId, usize> = HashMap::with_capacity(n_vertices);
    let mut node_type_counts: HashMap<NodeId, HashMap<String, usize>> = HashMap::new();
    let mut labels_seen: HashSet<String> = HashSet::new();
    let mut triple_out_degs: BTreeMap<String, HashMap<NodeId, usize>> = BTreeMap::new();
    let mut total_edges = 0usize;

    for &u in &all_nodes {
        if let Some(node) = store.get_node(u) {
            for l in node.labels.iter() {
                labels_seen.insert(l.as_str().to_string());
            }
        }
        let edges = store.get_outgoing_edge_targets(u);
        total_edges += edges.len();
        let src_lbl = store
            .get_node(u)
            .and_then(|n| n.labels.iter().next().map(|l| l.as_str().to_string()))
            .unwrap_or_else(|| "*".to_string());
        let mut targets = Vec::with_capacity(edges.len());
        for (_, _, v, et) in edges {
            targets.push(v);
            *in_deg.entry(v).or_insert(0) += 1;
            *node_type_counts
                .entry(u)
                .or_default()
                .entry(et.as_str().to_string())
                .or_insert(0) += 1;
            let tgt_lbl = store
                .get_node(v)
                .and_then(|n| n.labels.iter().next().map(|l| l.as_str().to_string()))
                .unwrap_or_else(|| "*".to_string());
            let tkey = format!("{src_lbl}-[:{}]->{tgt_lbl}", et.as_str());
            *triple_out_degs.entry(tkey).or_default().entry(u).or_insert(0) += 1;
        }
        out_adj.insert(u, targets);
    }

    // L1: Degree CDFs & Pearson degree assortativity across directed edges `(deg(u), deg(v))`
    let out_degs: Vec<usize> = all_nodes
        .iter()
        .map(|u| out_adj.get(u).map_or(0, Vec::len))
        .collect();
    let in_degs: Vec<usize> = all_nodes
        .iter()
        .map(|u| in_deg.get(u).copied().unwrap_or(0))
        .collect();
    let l1_out_degree_cdf = empirical_cdf_on_grid(&out_degs);
    let l1_in_degree_cdf = empirical_cdf_on_grid(&in_degs);

    let mut l1_per_triple_out_cdf = BTreeMap::new();
    for (tkey, dmap) in &triple_out_degs {
        let vals: Vec<usize> = dmap.values().copied().collect();
        l1_per_triple_out_cdf.insert(tkey.clone(), empirical_cdf_on_grid(&vals));
    }

    let mut edge_deg_pairs: Vec<(f64, f64)> = Vec::new();
    for &u in &all_nodes {
        let du = (out_adj.get(&u).map_or(0, Vec::len) + in_deg.get(&u).copied().unwrap_or(0)) as f64;
        if let Some(neigh) = out_adj.get(&u) {
            for &v in neigh.iter().take(32) {
                let dv = (out_adj.get(&v).map_or(0, Vec::len) + in_deg.get(&v).copied().unwrap_or(0)) as f64;
                edge_deg_pairs.push((du.ln_1p(), dv.ln_1p()));
            }
        }
    }
    let l1_assortativity = pearson_corr(&edge_deg_pairs);

    // L2: Deterministic sampled 3-node triad & 4-node motif spectrum
    // `[OutStar3, InStar3, Chain3, FeedForwardTri3, CycleTri3, Star4, BiFanCycle4]`
    let mut motif_counts = [0.0_f64; 7];
    let stride = (n_vertices / 250).max(1);
    let sampled_nodes: Vec<NodeId> = all_nodes.iter().step_by(stride).take(250).copied().collect();

    // Build incoming adjacency lists for sampled in-star / bi-fan checks
    let mut in_adj: HashMap<NodeId, Vec<NodeId>> = HashMap::new();
    for (&u, tgts) in &out_adj {
        for &v in tgts {
            in_adj.entry(v).or_default().push(u);
        }
    }

    for &u in &sampled_nodes {
        let outs: Vec<NodeId> = out_adj
            .get(&u)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|&x| x != u)
            .take(20)
            .collect();
        let out_set: HashSet<NodeId> = outs.iter().copied().collect();
        let ins: Vec<NodeId> = in_adj
            .get(&u)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|&x| x != u)
            .take(20)
            .collect();

        // Out-wedges & 4-out-stars
        if outs.len() >= 2 {
            let pairs = (outs.len() * (outs.len() - 1)) / 2;
            motif_counts[0] += pairs as f64;
        }
        if outs.len() >= 3 {
            let triples_c = (outs.len() * (outs.len() - 1) * (outs.len() - 2)) / 6;
            motif_counts[5] += (triples_c.min(50)) as f64;
        }
        // In-wedges
        if ins.len() >= 2 {
            let pairs = (ins.len() * (ins.len() - 1)) / 2;
            motif_counts[1] += pairs as f64;
        }

        // 2-hop chains, feed-forward triangles, 3-cycles, and 4-node bi-fans / diamonds
        let mut two_hop_counts: HashMap<NodeId, usize> = HashMap::new();
        for &v in &outs {
            if let Some(v_outs) = out_adj.get(&v) {
                for &w in v_outs.iter().take(20) {
                    if w == u || w == v {
                        continue;
                    }
                    *two_hop_counts.entry(w).or_insert(0) += 1;
                    if out_set.contains(&w) {
                        // Feed-forward triangle: u -> v -> w and u -> w
                        motif_counts[3] += 1.0;
                    } else if out_adj
                        .get(&w)
                        .is_some_and(|wo| wo.iter().take(24).any(|&z| z == u))
                    {
                        // Directed 3-cycle: u -> v -> w -> u
                        motif_counts[4] += 1.0 / 3.0;
                    } else {
                        // Open 2-chain: u -> v -> w
                        motif_counts[2] += 1.0;
                    }
                }
            }
        }
        // 4-node diamond / bi-fan: `u -> v1 -> w` and `u -> v2 -> w` (`c >= 2`)
        for &c in two_hop_counts.values() {
            if c >= 2 {
                motif_counts[6] += ((c * (c - 1)) / 2) as f64;
            }
        }
    }

    let motif_sum: f64 = motif_counts.iter().sum();
    let mut l2_motif_spectrum = [1.0 / 7.0; 7];
    if motif_sum > 0.0 {
        for (i, &c) in motif_counts.iter().enumerate() {
            l2_motif_spectrum[i] = c / motif_sum;
        }
    }

    // L3: 8-D Structural Neighborhood Feature Embeddings (2-layer deterministic GraphSAGE/NetLSD summary)
    let mut l3_node_embeddings = Vec::with_capacity(sampled_nodes.len());
    for &u in &sampled_nodes {
        let outs = out_adj.get(&u).map(Vec::as_slice).unwrap_or(&[]);
        let dout = outs.len() as f64;
        let din = in_deg.get(&u).copied().unwrap_or(0) as f64;

        // Neighbor degrees, local triangle clustering, reciprocity, 2-hop reach, edge-type Shannon entropy
        let cap = outs.len().min(20);
        let out_set: HashSet<NodeId> = outs[..cap].iter().copied().collect();
        let mut neigh_degs = Vec::with_capacity(cap);
        let mut closed_pairs = 0usize;
        let mut reciprocal = 0usize;
        let mut two_hop_set: HashSet<NodeId> = HashSet::new();

        for &v in &outs[..cap] {
            let v_outs = out_adj.get(&v).map(Vec::as_slice).unwrap_or(&[]);
            let dv = (v_outs.len() + in_deg.get(&v).copied().unwrap_or(0)) as f64;
            neigh_degs.push(dv.ln_1p());
            for &w in v_outs.iter().take(20) {
                if w == u {
                    reciprocal += 1;
                } else {
                    two_hop_set.insert(w);
                    if out_set.contains(&w) {
                        closed_pairs += 1;
                    }
                }
            }
        }

        let mean_nd = if neigh_degs.is_empty() {
            0.0
        } else {
            neigh_degs.iter().sum::<f64>() / (neigh_degs.len() as f64)
        };
        let std_nd = if neigh_degs.len() < 2 {
            0.0
        } else {
            let var = neigh_degs
                .iter()
                .map(|&x| (x - mean_nd).powi(2))
                .sum::<f64>()
                / (neigh_degs.len() as f64);
            var.sqrt()
        };
        let clustering = if cap < 2 {
            0.0
        } else {
            (closed_pairs as f64 / ((cap * (cap - 1)) as f64)).clamp(0.0, 1.0)
        };
        let reciprocity = if cap == 0 {
            0.0
        } else {
            (reciprocal as f64 / (cap as f64)).clamp(0.0, 1.0)
        };
        let expansion_2hop = ((two_hop_set.len() as f64) / (cap.max(1) as f64)).ln_1p();

        let type_entropy = match node_type_counts.get(&u) {
            Some(tmap) if dout > 0.0 => {
                let mut ent = 0.0_f64;
                for &cnt in tmap.values() {
                    let p = (cnt as f64) / dout;
                    if p > 0.0 {
                        ent -= p * p.ln();
                    }
                }
                ent
            }
            _ => 0.0,
        };

        l3_node_embeddings.push([
            dout.ln_1p(),
            din.ln_1p(),
            clustering,
            mean_nd,
            std_nd,
            expansion_2hop,
            reciprocity,
            type_entropy,
        ]);
    }

    StructuralSignature {
        graph_name: graph_name.into(),
        node_count: n_vertices,
        edge_count: total_edges,
        label_count: labels_seen.len(),
        triple_count: triple_out_degs.len(),
        l1_out_degree_cdf,
        l1_in_degree_cdf,
        l1_per_triple_out_cdf,
        l1_assortativity,
        l2_motif_spectrum,
        l3_node_embeddings,
    }
}

fn pearson_corr(pairs: &[(f64, f64)]) -> f64 {
    if pairs.len() < 4 {
        return 0.0;
    }
    let n = pairs.len() as f64;
    let mx = pairs.iter().map(|(x, _)| *x).sum::<f64>() / n;
    let my = pairs.iter().map(|(_, y)| *y).sum::<f64>() / n;
    let mut cov = 0.0_f64;
    let mut vx = 0.0_f64;
    let mut vy = 0.0_f64;
    for &(x, y) in pairs {
        let dx = x - mx;
        let dy = y - my;
        cov += dx * dy;
        vx += dx * dx;
        vy += dy * dy;
    }
    let denom = (vx * vy).sqrt();
    if denom <= 1e-12 {
        0.0
    } else {
        (cov / denom).clamp(-1.0, 1.0)
    }
}

fn cdf_ks_and_emd(a: &[f64], b: &[f64]) -> (f64, f64) {
    let n = a.len().min(b.len());
    if n == 0 {
        return (0.0, 0.0);
    }
    let mut ks = 0.0_f64;
    let mut l1 = 0.0_f64;
    for i in 0..n {
        let diff = (a[i] - b[i]).abs();
        if diff > ks {
            ks = diff;
        }
        l1 += diff;
    }
    (ks, l1 / (n as f64))
}

fn jensen_shannon_divergence(p: &[f64; 7], q: &[f64; 7]) -> f64 {
    let mut kl_pm = 0.0_f64;
    let mut kl_qm = 0.0_f64;
    for i in 0..7 {
        let pi = p[i].max(0.0);
        let qi = q[i].max(0.0);
        let mi = 0.5 * (pi + qi);
        if pi > 1e-15 && mi > 1e-15 {
            kl_pm += pi * (pi / mi).log2();
        }
        if qi > 1e-15 && mi > 1e-15 {
            kl_qm += qi * (qi / mi).log2();
        }
    }
    (0.5 * (kl_pm + kl_qm)).clamp(0.0, 1.0)
}

fn rbf_kernel(a: &[f64; 8], b: &[f64; 8], gamma: f64) -> f64 {
    let mut d2 = 0.0_f64;
    for i in 0..8 {
        let d = a[i] - b[i];
        d2 += d * d;
    }
    (-gamma * d2).exp()
}

fn compute_rbf_mmd(xs: &[[f64; 8]], ys: &[[f64; 8]]) -> f64 {
    if xs.is_empty() || ys.is_empty() {
        return 0.0;
    }
    let gamma = 0.25_f64;
    let mean_k = |a: &[[f64; 8]], b: &[[f64; 8]]| -> f64 {
        let mut s = 0.0_f64;
        for x in a {
            for y in b {
                s += rbf_kernel(x, y, gamma);
            }
        }
        s / ((a.len() * b.len()) as f64)
    };
    let mmd2 = (mean_k(xs, xs) + mean_k(ys, ys) - 2.0 * mean_k(xs, ys)).max(0.0);
    mmd2.sqrt()
}

/// Compare two [`StructuralSignature`] fingerprints across L1, L2, and L3 fidelity levels.
pub fn compare_structural_fidelity(
    reference: &StructuralSignature,
    candidate: &StructuralSignature,
) -> FidelityAuditReport {
    let (ks_out, emd_out) =
        cdf_ks_and_emd(&reference.l1_out_degree_cdf, &candidate.l1_out_degree_cdf);
    let (ks_in, emd_in) = cdf_ks_and_emd(&reference.l1_in_degree_cdf, &candidate.l1_in_degree_cdf);

    // Per-triple out-degree KS/EMD. A triple in one graph and not the other is scored as a
    // total mismatch rather than skipped, so dropping an edge type cannot improve the score.
    let mut per_ks = vec![ks_out, ks_in];
    let mut per_emd = vec![emd_out, emd_in];
    for (tkey, ref_cdf) in &reference.l1_per_triple_out_cdf {
        match candidate.l1_per_triple_out_cdf.get(tkey) {
            Some(cand_cdf) => {
                let (k, e) = cdf_ks_and_emd(ref_cdf, cand_cdf);
                per_ks.push(k);
                per_emd.push(e);
            }
            None => {
                per_ks.push(1.0);
                per_emd.push(1.0);
            }
        }
    }
    for tkey in candidate.l1_per_triple_out_cdf.keys() {
        if !reference.l1_per_triple_out_cdf.contains_key(tkey) {
            per_ks.push(1.0);
            per_emd.push(1.0);
        }
    }

    let l1_degree_ks = per_ks.iter().copied().fold(0.0_f64, f64::max);
    // `per_ks` starts with the two global distances; the rest are per triple.
    let global_ks = 0.5 * (ks_out + ks_in);
    let triple_ks = &per_ks[2..];
    let l1_degree_ks_mean = if triple_ks.is_empty() {
        global_ks
    } else {
        0.5 * (global_ks + triple_ks.iter().sum::<f64>() / (triple_ks.len() as f64))
    };
    let l1_degree_emd = per_emd.iter().copied().fold(0.0_f64, f64::max);

    FidelityAuditReport {
        l1_degree_ks,
        l1_degree_ks_mean,
        l1_degree_emd,
        l1_assortativity_gap: (reference.l1_assortativity - candidate.l1_assortativity).abs(),
        l2_motif_jsd: jensen_shannon_divergence(
            &reference.l2_motif_spectrum,
            &candidate.l2_motif_spectrum,
        ),
        l3_structural_mmd: compute_rbf_mmd(
            &reference.l3_node_embeddings,
            &candidate.l3_node_embeddings,
        ),
    }
}

/// Render a quantitative cross-domain structural comparison report in Markdown.
pub fn render_cross_domain_fidelity_report(signatures: &[StructuralSignature]) -> String {
    let mut md = String::new();
    md.push_str("## Cross-Domain Structural Signature Summary\n\n");
    md.push_str("| Graph | Nodes | Edges | Labels | Triples | Assortativity | Triad Closure (FF+Cyc) |\n");
    md.push_str("|---|---:|---:|---:|---:|---:|---:|\n");
    for s in signatures {
        let closure = s.l2_motif_spectrum[3] + s.l2_motif_spectrum[4];
        md.push_str(&format!(
            "| `{}` | {} | {} | {} | {} | {:.3} | {:.4} |\n",
            s.graph_name,
            s.node_count,
            s.edge_count,
            s.label_count,
            s.triple_count,
            s.l1_assortativity,
            closure
        ));
    }

    md.push_str("\n## Pairwise Three-Level Structural Divergence Matrix\n\n");
    md.push_str("| Pair | L1 Degree KS | L1 Degree EMD | L2 Motif JSD | L3 Structural MMD |\n");
    md.push_str("|---|---:|---:|---:|---:|\n");
    for i in 0..signatures.len() {
        for j in (i + 1)..signatures.len() {
            let cmp = compare_structural_fidelity(&signatures[i], &signatures[j]);
            md.push_str(&format!(
                "| `{}` vs `{}` | {:.4} | {:.4} | {:.4} | {:.4} |\n",
                signatures[i].graph_name,
                signatures[j].graph_name,
                cmp.l1_degree_ks,
                cmp.l1_degree_emd,
                cmp.l2_motif_jsd,
                cmp.l3_structural_mmd
            ));
        }
    }
    md
}

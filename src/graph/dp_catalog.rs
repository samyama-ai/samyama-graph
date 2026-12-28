//! Differentially private (edge-level) `GraphCatalog` statistics for sharing planner
//! statistics with other tenants and federation peers (TRUST-13, #2592).
//!
//! A raw [`GraphCatalog`] exposes per-vertex degrees, the exact largest hub, and
//! relationship types that occur once. This module releases noisy statistics instead.
//!
//! **What is protected.** Any single relationship: two graphs that differ in one edge
//! give almost the same distribution of outputs. A *node* is not protected: one node
//! can carry any number of edges, so its presence can shift these statistics by far
//! more than the noise. There is no node-level mode. A correct one needs a projection
//! that bounds a node's effect on every released statistic, not only on the edge count.
//!
//! **What is released.** Exactly the triples and labels the caller declares in
//! [`DpCatalogConfig::triples`], each with noise, including those with no edges. The
//! declaration must come from a public schema, never from the store: which triples
//! exist is itself private. Triples the store holds beyond the declaration are left
//! out without being reported.
//!
//! **Sensitivity.** Each node counts under at most `L = max_labels_per_node` of the
//! declared labels (the first in name order; the rest are ignored), so one edge falls
//! in at most `K = L * L` triples. Over all triples together, one edge changes the
//! counts by at most `K` (L1), the distinct endpoints by `2K`, and the degree
//! histograms by `2K`. The budget is split over the four families by sequential
//! composition. Label counts do not depend on edges; their noise additionally hides
//! one node that has no edges.
//!
//! **Post-processing** uses only noisy values: rounding, clamping, isotonic (PAVA)
//! projection of the degree CDF, and smoothed ratios, so `cost_model.rs` never sees a
//! negative or `NaN` degree.
//!
//! **Noise** is drawn from a ChaCha generator keyed by the operating system, and the
//! caller cannot choose the key: noise that can be recomputed can be subtracted.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::RwLock;

use rand::rngs::{OsRng, StdRng};
use rand::{RngCore, SeedableRng};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::graph::catalog::{GraphCatalog, TriplePattern};
use crate::graph::{EdgeType, GraphStore, Label, NodeId};
use crate::query::ast::MatchClause;
use crate::query::executor::cost_model::estimate_plan_cost;
use crate::query::executor::logical_plan::PatternGraph;
use crate::query::executor::plan_enumerator::{enumerate_plans, EnumerationConfig};

/// Log-spaced degree histogram upper bounds (`usize::MAX` denotes the `+Inf` tail bin).
pub const DEGREE_HIST_BOUNDS: [usize; 10] = [1, 2, 4, 8, 16, 32, 64, 128, 256, usize::MAX];

/// Differential privacy adjacency model for graph catalog sanitization.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DpPrivacyModel {
    /// Neighboring graphs differ by one edge.
    EdgeDp,
}

/// Additive noise distribution calibrated to `(ε, δ)` sensitivity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DpNoiseMechanism {
    /// Pure `ε`-DP Laplace mechanism (`scale = Δ_1 / ε`, valid for all `δ >= 0`).
    Laplace,
    /// Approximate `(ε, δ)`-DP Gaussian mechanism (`σ = Δ_2 * sqrt(2 ln(1.25 / δ)) / ε`).
    /// That formula is proven only for `ε < 1`, which must hold for every share of the budget.
    Gaussian,
}

/// Configuration for exporting a [`DpGraphCatalog`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DpCatalogConfig {
    /// Total privacy budget `ε`, finite and at least [`MIN_EPSILON`].
    pub epsilon: f64,
    /// Approximate DP failure probability `δ ∈ [0, 1)` (`0.0` enforces pure `ε`-DP Laplace).
    pub delta: f64,
    /// What two neighboring graphs may differ in.
    pub model: DpPrivacyModel,
    /// Noise distribution.
    pub mechanism: DpNoiseMechanism,
    /// How many of the declared labels one node counts under (`>= 1`). Enforced: a
    /// node with more counts under the first this many in name order.
    pub max_labels_per_node: usize,
    /// The `(source label, edge type, target label)` triples to release, from a public
    /// schema. All are released, with noise, whether or not the store has such edges.
    pub triples: Vec<(String, String, String)>,
}

impl Default for DpCatalogConfig {
    fn default() -> Self {
        Self {
            epsilon: 1.0,
            delta: 1e-6,
            model: DpPrivacyModel::EdgeDp,
            mechanism: DpNoiseMechanism::Laplace,
            max_labels_per_node: 1,
            triples: Vec::new(),
        }
    }
}

/// Errors returned by [`DpGraphCatalog`] configuration validation or [`PrivacyBudgetLedger`].
#[derive(Debug, Error, Clone, PartialEq)]
pub enum DpCatalogError {
    #[error("invalid privacy parameter: {0}")]
    InvalidParameter(String),

    #[error("the operating system gave no randomness for the noise: {0}")]
    NoRandomness(String),

    #[error(
        "privacy budget exhausted for peer '{peer}': requested (ε={req_eps:.4}, δ={req_delta:.2e}), remaining (ε={rem_eps:.4}, δ={rem_delta:.2e})"
    )]
    BudgetExhausted {
        peer: String,
        req_eps: f64,
        req_delta: f64,
        rem_eps: f64,
        rem_delta: f64,
    },
}

/// Smallest `ε` accepted. Far below any useful value; it keeps noise scales finite.
pub const MIN_EPSILON: f64 = 1e-6;
/// Smallest `δ` accepted by the Gaussian mechanism, for the same reason.
pub const MIN_GAUSSIAN_DELTA: f64 = 1e-30;

/// Shares of `ε` for label counts, triple counts, distinct endpoints and degree
/// histograms. They sum to 1.
const EPS_SHARES: [f64; 4] = [0.15, 0.35, 0.25, 0.25];

impl DpCatalogConfig {
    pub fn validate(&self) -> Result<(), DpCatalogError> {
        if !self.epsilon.is_finite() || self.epsilon < MIN_EPSILON {
            return Err(DpCatalogError::InvalidParameter(format!(
                "epsilon must be finite and at least {MIN_EPSILON}, got {}",
                self.epsilon
            )));
        }
        if self.delta.is_nan() || !(0.0..1.0).contains(&self.delta) {
            return Err(DpCatalogError::InvalidParameter(format!(
                "delta must be in [0.0, 1.0), got {}",
                self.delta
            )));
        }
        if matches!(self.mechanism, DpNoiseMechanism::Gaussian) {
            if self.delta < MIN_GAUSSIAN_DELTA {
                return Err(DpCatalogError::InvalidParameter(format!(
                    "Gaussian mechanism requires delta of at least {MIN_GAUSSIAN_DELTA:e}, got {}",
                    self.delta
                )));
            }
            let largest_share = EPS_SHARES.into_iter().fold(0.0, f64::max);
            if self.epsilon * largest_share >= 1.0 {
                return Err(DpCatalogError::InvalidParameter(format!(
                    "Gaussian mechanism is only valid below epsilon {:.3}, got {}; use Laplace",
                    1.0 / largest_share,
                    self.epsilon
                )));
            }
        }
        if self.triples.is_empty() {
            return Err(DpCatalogError::InvalidParameter(
                "declare the triples to release, from a public schema".to_string(),
            ));
        }
        Ok(())
    }
}

/// Sanitized per-triple statistics safe for cross-tenant and federated export.
///
/// Deliberately omits per-node degree maps and exact `max_out_degree`; `dp_upper_degree_p99`
/// is derived solely from the isotonic post-processed DP degree CDF.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DpTripleStats {
    pub source_label: String,
    pub edge_type: String,
    pub target_label: String,
    pub count: usize,
    pub distinct_sources: usize,
    pub distinct_targets: usize,
    pub avg_out_degree: f64,
    pub avg_in_degree: f64,
    /// Post-processed p99 degree upper bound from the isotonic DP degree CDF (never raw `max_out_degree`).
    pub dp_upper_degree_p99: usize,
    /// Monotonically non-decreasing isotonic degree CDF aligned with [`DEGREE_HIST_BOUNDS`].
    pub degree_cdf: Vec<f64>,
}

/// Sanitized, wire-serializable differentially-private graph catalog snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DpGraphCatalog {
    pub epsilon_spent: f64,
    pub delta_spent: f64,
    pub model: DpPrivacyModel,
    pub mechanism: DpNoiseMechanism,
    pub label_counts: HashMap<String, usize>,
    pub triples: Vec<DpTripleStats>,
}

/// Where the noise comes from.
struct NoiseSource {
    /// `None` adds no noise: the evaluator's non-private baseline.
    rng: Option<StdRng>,
}

impl NoiseSource {
    /// A ChaCha generator keyed from the operating system. The only source a release uses.
    fn from_os() -> Result<Self, DpCatalogError> {
        let mut key = <StdRng as SeedableRng>::Seed::default();
        OsRng
            .try_fill_bytes(&mut key)
            .map_err(|e| DpCatalogError::NoRandomness(e.to_string()))?;
        Ok(Self { rng: Some(StdRng::from_seed(key)) })
    }

    /// Open uniform `u ∈ (0, 1)` strictly away from `0.0` and `1.0` so `ln` never overflows.
    fn next_open_unit(rng: &mut StdRng) -> f64 {
        let bits = (rng.next_u64() >> 11) | 1; // odd integer in [1, 2^53 - 1]
        (bits as f64) / ((1u64 << 53) as f64)
    }

    fn sample_laplace(rng: &mut StdRng, scale: f64) -> f64 {
        let u = Self::next_open_unit(rng) - 0.5;
        let sign = if u < 0.0 { -1.0 } else { 1.0 };
        let abs_two_u = (2.0 * u.abs()).min(1.0 - 1e-15);
        -scale * sign * (1.0 - abs_two_u).ln()
    }

    fn sample_gaussian(rng: &mut StdRng, sigma: f64) -> f64 {
        let u1 = Self::next_open_unit(rng);
        let u2 = Self::next_open_unit(rng);
        let r = (-2.0 * u1.ln()).sqrt();
        let theta = std::f64::consts::TAU * u2;
        sigma * r * theta.cos()
    }

    /// `value` with noise, rounded to a whole number. Rounding every released value
    /// also removes the low-order bits through which a floating-point sampler leaks
    /// its input (Mironov, CCS 2012).
    fn release(&mut self, value: usize, noise: &NoiseScale) -> f64 {
        let Some(rng) = &mut self.rng else {
            return value as f64;
        };
        let drawn = match *noise {
            NoiseScale::Laplace(scale) => Self::sample_laplace(rng, scale),
            NoiseScale::Gaussian(sigma) => Self::sample_gaussian(rng, sigma),
        };
        (value as f64 + drawn).round().max(0.0)
    }
}

/// Noise calibrated to one family of statistics.
enum NoiseScale {
    Laplace(f64),
    Gaussian(f64),
}

impl NoiseScale {
    /// `changes` is how many counters one edge can move, each by at most 1, over the
    /// whole family: the L1 sensitivity, and the square of the L2 sensitivity.
    fn new(mechanism: DpNoiseMechanism, changes: f64, eps: f64, delta: f64) -> Self {
        match mechanism {
            DpNoiseMechanism::Laplace => Self::Laplace(changes / eps),
            DpNoiseMechanism::Gaussian => {
                Self::Gaussian(changes.sqrt() * (2.0 * (1.25 / delta).ln()).sqrt() / eps)
            }
        }
    }
}

/// Pool-Adjacent-Violators Algorithm (PAVA) projecting an arbitrary noisy sequence `y`
/// onto the closest monotonically non-decreasing sequence in $L_2$, clamped to `[0.0, 1.0]`
/// with `cdf[last] = 1.0`.
pub fn isotonic_pava_cdf(noisy_cdf: &[f64]) -> Vec<f64> {
    if noisy_cdf.is_empty() {
        return Vec::new();
    }
    // Each block stores `(sum, weight, start_idx, end_idx)`
    let mut blocks: Vec<(f64, usize)> = Vec::with_capacity(noisy_cdf.len());
    for &v in noisy_cdf {
        let clamped = if v.is_finite() { v } else { 0.0 };
        blocks.push((clamped, 1));
        while blocks.len() >= 2 {
            let n = blocks.len();
            let (s_prev, w_prev) = blocks[n - 2];
            let (s_curr, w_curr) = blocks[n - 1];
            if s_prev / (w_prev as f64) > s_curr / (w_curr as f64) {
                blocks.pop();
                blocks[n - 2] = (s_prev + s_curr, w_prev + w_curr);
            } else {
                break;
            }
        }
    }
    let mut out = Vec::with_capacity(noisy_cdf.len());
    for (sum, w) in blocks {
        let mean = (sum / (w as f64)).clamp(0.0, 1.0);
        for _ in 0..w {
            out.push(mean);
        }
    }
    // Enforce exact monotonicity after clamping and pin terminal probability to 1.0.
    let mut prev = 0.0_f64;
    for x in &mut out {
        *x = (*x).max(prev).min(1.0);
        prev = *x;
    }
    if let Some(last) = out.last_mut() {
        *last = 1.0;
    }
    out
}

fn degree_bucket_index(deg: usize) -> usize {
    let d = deg.max(1);
    for (idx, &upper) in DEGREE_HIST_BOUNDS.iter().enumerate() {
        if d <= upper {
            return idx;
        }
    }
    DEGREE_HIST_BOUNDS.len() - 1
}

fn p99_from_cdf(cdf: &[f64]) -> usize {
    let mut bound = 1usize;
    for (i, &p) in cdf.iter().enumerate() {
        if p >= 0.99 {
            let b = DEGREE_HIST_BOUNDS[i];
            bound = if b == usize::MAX { 512 } else { b };
            break;
        }
    }
    bound
}

/// The exact statistics of one declared triple.
#[derive(Default)]
struct TripleTally {
    count: usize,
    src_degrees: HashMap<NodeId, usize>,
    tgt_degrees: HashMap<NodeId, usize>,
}

impl TripleTally {
    /// Source nodes per out-degree bucket.
    fn histogram(&self) -> [usize; DEGREE_HIST_BOUNDS.len()] {
        let mut bins = [0usize; DEGREE_HIST_BOUNDS.len()];
        for &d in self.src_degrees.values() {
            bins[degree_bucket_index(d)] += 1;
        }
        bins
    }
}

type TripleName = (String, String, String);

/// Exact statistics for the declared labels and triples and nothing else, zeros
/// included. The keys depend only on `config`, and one edge of `store` moves at most
/// `max_labels_per_node²` triples.
fn tally(
    store: &GraphStore,
    config: &DpCatalogConfig,
) -> (BTreeMap<String, usize>, BTreeMap<TripleName, TripleTally>) {
    let mut triples: BTreeMap<TripleName, TripleTally> =
        config.triples.iter().map(|t| (t.clone(), TripleTally::default())).collect();
    let mut labels: BTreeMap<String, usize> = config
        .triples
        .iter()
        .flat_map(|(s, _, t)| [(s.clone(), 0), (t.clone(), 0)])
        .collect();
    let declared: BTreeSet<String> = labels.keys().cloned().collect();
    let counted_labels = |node: &crate::graph::Node| -> Vec<String> {
        let mut of_node: Vec<String> = node
            .labels
            .iter()
            .map(|l| l.as_str().to_string())
            .filter(|l| declared.contains(l))
            .collect();
        of_node.sort();
        of_node.dedup();
        of_node.truncate(config.max_labels_per_node.max(1));
        of_node
    };

    // By id, so a node stored in several versions is counted once, as it is now.
    let ids: BTreeSet<NodeId> = store.all_nodes().iter().map(|n| n.id).collect();
    for node in ids.into_iter().filter_map(|id| store.get_node(id)) {
        let src_labels = counted_labels(node);
        for l in &src_labels {
            if let Some(n) = labels.get_mut(l) {
                *n += 1;
            }
        }
        if src_labels.is_empty() {
            continue;
        }
        for (_, _, tgt_id, edge_type) in store.get_outgoing_edge_targets(node.id) {
            let Some(tgt_node) = store.get_node(tgt_id) else { continue };
            let tgt_labels = counted_labels(tgt_node);
            for sl in &src_labels {
                for tl in &tgt_labels {
                    let key = (sl.clone(), edge_type.as_str().to_string(), tl.clone());
                    if let Some(t) = triples.get_mut(&key) {
                        t.count += 1;
                        *t.src_degrees.entry(node.id).or_insert(0) += 1;
                        *t.tgt_degrees.entry(tgt_id).or_insert(0) += 1;
                    }
                }
            }
        }
    }
    (labels, triples)
}

impl DpGraphCatalog {
    /// Release the declared triples of `store` under edge-level `(ε, δ)`-DP.
    ///
    /// Charges no budget: use [`PrivacyBudgetLedger::authorize_and_export`] for anything
    /// that leaves the process.
    pub fn export_from_store(
        store: &GraphStore,
        config: &DpCatalogConfig,
    ) -> Result<Self, DpCatalogError> {
        config.validate()?;
        Ok(Self::sanitize(store, config, &mut NoiseSource::from_os()?))
    }

    fn sanitize(store: &GraphStore, config: &DpCatalogConfig, source: &mut NoiseSource) -> Self {
        let [eps_labels, eps_counts, eps_distinct, eps_hist] = EPS_SHARES.map(|s| s * config.epsilon);
        let delta_q = config.delta / EPS_SHARES.len() as f64;
        let l_max = config.max_labels_per_node.max(1) as f64;
        // Triples one edge can fall in; `tally` enforces it.
        let k = l_max * l_max;
        let scale = |changes: f64, eps: f64| NoiseScale::new(config.mechanism, changes, eps, delta_q);
        let label_noise = scale(l_max, eps_labels);
        let count_noise = scale(k, eps_counts);
        let distinct_noise = scale(2.0 * k, eps_distinct);
        let hist_noise = scale(2.0 * k, eps_hist);

        let (raw_labels, raw_triples) = tally(store, config);
        let dp_labels: HashMap<String, usize> = raw_labels
            .into_iter()
            .map(|(name, n)| (name, source.release(n, &label_noise) as usize))
            .collect();

        let mut dp_triples = Vec::with_capacity(raw_triples.len());
        for (key, raw) in raw_triples {
            let src_label_cap = dp_labels.get(&key.0).copied().unwrap_or(0);
            let tgt_label_cap = dp_labels.get(&key.2).copied().unwrap_or(0);
            let noisy_count = source.release(raw.count, &count_noise);
            let noisy_dsrc = source.release(raw.src_degrees.len(), &distinct_noise);
            let noisy_dtgt = source.release(raw.tgt_degrees.len(), &distinct_noise);
            let noisy_bins = raw.histogram().map(|n| source.release(n, &hist_noise));
            // Nothing below reads `raw`.

            // Post-processing consistency invariants:
            if src_label_cap == 0 || tgt_label_cap == 0 {
                dp_triples.push(DpTripleStats {
                    source_label: key.0,
                    edge_type: key.1,
                    target_label: key.2,
                    count: 0,
                    distinct_sources: 0,
                    distinct_targets: 0,
                    avg_out_degree: 0.0,
                    avg_in_degree: 0.0,
                    dp_upper_degree_p99: 0,
                    degree_cdf: vec![1.0; DEGREE_HIST_BOUNDS.len()],
                });
                continue;
            }

            let count = noisy_count as usize;
            let (distinct_sources, distinct_targets) = if count == 0 {
                (0, 0)
            } else {
                let ds = (noisy_dsrc.max(1.0) as usize).min(src_label_cap).min(count);
                let dt = (noisy_dtgt.max(1.0) as usize).min(tgt_label_cap).min(count);
                (ds, dt)
            };

            // Noisy histogram -> cumulative counts -> PAVA isotonic CDF projection
            let total_mass: f64 = noisy_bins.iter().sum();
            let raw_cdf: Vec<f64> = if total_mass <= 1e-12 {
                vec![1.0; DEGREE_HIST_BOUNDS.len()]
            } else {
                let mut cum = 0.0;
                noisy_bins
                    .iter()
                    .map(|&v| {
                        cum += v / total_mass;
                        cum
                    })
                    .collect()
            };
            let degree_cdf = isotonic_pava_cdf(&raw_cdf);

            // Regularized ratio smoothing (Hillebrand et al., KDD 2023): damp denominator noise
            // when `eps` is small while remaining exact as `eps -> inf`.
            let alpha = if source.rng.is_some() { (2.0 * k / eps_distinct).min(4.0) } else { 0.0 };
            let (avg_out_degree, avg_in_degree, dp_upper_degree_p99) = if count == 0 {
                (0.0, 0.0, 0)
            } else {
                let prior_deg = 2.0;
                let avg_out = ((count as f64 + alpha * prior_deg)
                    / (distinct_sources as f64 + alpha))
                    .max(1.0);
                let avg_in = ((count as f64 + alpha * prior_deg)
                    / (distinct_targets as f64 + alpha))
                    .max(1.0);
                let p99 = p99_from_cdf(&degree_cdf).max(avg_out.ceil() as usize);
                (avg_out, avg_in, p99)
            };

            dp_triples.push(DpTripleStats {
                source_label: key.0,
                edge_type: key.1,
                target_label: key.2,
                count,
                distinct_sources,
                distinct_targets,
                avg_out_degree,
                avg_in_degree,
                dp_upper_degree_p99,
                degree_cdf,
            });
        }

        Self {
            epsilon_spent: config.epsilon,
            delta_spent: config.delta,
            model: config.model,
            mechanism: config.mechanism,
            label_counts: dp_labels,
            triples: dp_triples,
        }
    }

    /// Materialize a drop-in [`GraphCatalog`] usable by `cost_model.rs` and `plan_enumerator.rs`
    /// with **empty** `source_degrees` and `target_degrees` maps.
    pub fn to_graph_catalog(&self) -> GraphCatalog {
        let labels: HashMap<Label, usize> = self
            .label_counts
            .iter()
            .map(|(k, &v)| (Label::new(k.as_str()), v))
            .collect();
        let triples = self.triples.iter().map(|t| {
            (
                TriplePattern::new(
                    Label::new(t.source_label.as_str()),
                    EdgeType::new(t.edge_type.as_str()),
                    Label::new(t.target_label.as_str()),
                ),
                t.count,
                t.avg_out_degree,
                t.avg_in_degree,
                t.distinct_sources,
                t.distinct_targets,
                t.dp_upper_degree_p99,
            )
        });
        GraphCatalog::from_sanitized_summary(labels, triples)
    }

    /// Verify all structural invariants required by `cost_model.rs`.
    pub fn verify_structural_invariants(&self) -> Result<(), String> {
        for (idx, t) in self.triples.iter().enumerate() {
            if !t.avg_out_degree.is_finite()
                || !t.avg_in_degree.is_finite()
                || t.avg_out_degree < 0.0
                || t.avg_in_degree < 0.0
            {
                return Err(format!("triple #{idx} has invalid average degree: {t:?}"));
            }
            let src_n = self.label_counts.get(&t.source_label).copied().unwrap_or(0);
            let tgt_n = self.label_counts.get(&t.target_label).copied().unwrap_or(0);
            if t.distinct_sources > src_n {
                return Err(format!(
                    "triple #{idx} distinct_sources {} > label_count {}",
                    t.distinct_sources, src_n
                ));
            }
            if t.distinct_targets > tgt_n {
                return Err(format!(
                    "triple #{idx} distinct_targets {} > label_count {}",
                    t.distinct_targets, tgt_n
                ));
            }
            if t.count == 0 && (t.distinct_sources != 0 || t.distinct_targets != 0) {
                return Err(format!("triple #{idx} has count=0 but non-zero distinct endpoints"));
            }
            if t.count > 0 && (t.distinct_sources == 0 || t.distinct_targets == 0) {
                return Err(format!("triple #{idx} has count>0 but zero distinct endpoints"));
            }
            if t.degree_cdf.len() != DEGREE_HIST_BOUNDS.len() {
                return Err(format!("triple #{idx} CDF length mismatch"));
            }
            let mut prev = 0.0_f64;
            for &p in &t.degree_cdf {
                if !p.is_finite() || p < prev - 1e-12 || !(0.0..=1.0 + 1e-12).contains(&p) {
                    return Err(format!("triple #{idx} degree CDF is not isotonic: {:?}", t.degree_cdf));
                }
                prev = p;
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Privacy Budget Ledger for Federation Peers & Multi-Tenant Roles (#2592)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct PeerBudgetEntry {
    max_epsilon: f64,
    max_delta: f64,
    spent_epsilon: f64,
    spent_delta: f64,
    exports: usize,
}

/// Thread-safe cumulative `(ε, δ)` privacy-budget ledger per tenant or federation peer.
///
/// Held in memory only: a restart forgets what was spent. Peers are budgeted apart, so
/// peers that pool their exports learn as much as one peer given the sum.
pub struct PrivacyBudgetLedger {
    default_max_epsilon: f64,
    default_max_delta: f64,
    peers: RwLock<HashMap<String, PeerBudgetEntry>>,
}

impl PrivacyBudgetLedger {
    pub fn new(default_max_epsilon: f64, default_max_delta: f64) -> Self {
        Self {
            default_max_epsilon: default_max_epsilon.max(0.0),
            default_max_delta: default_max_delta.clamp(0.0, 1.0),
            peers: RwLock::new(HashMap::new()),
        }
    }

    pub fn set_peer_budget(&self, peer: impl Into<String>, max_epsilon: f64, max_delta: f64) {
        if let Ok(mut g) = self.peers.write() {
            let p = peer.into();
            let entry = g.entry(p).or_insert(PeerBudgetEntry {
                max_epsilon,
                max_delta,
                spent_epsilon: 0.0,
                spent_delta: 0.0,
                exports: 0,
            });
            entry.max_epsilon = max_epsilon.max(0.0);
            entry.max_delta = max_delta.clamp(0.0, 1.0);
        }
    }

    /// Remaining `(ε_rem, δ_rem, exports_completed)` for `peer`.
    pub fn remaining(&self, peer: &str) -> (f64, f64, usize) {
        let Ok(g) = self.peers.read() else {
            return (0.0, 0.0, 0);
        };
        match g.get(peer) {
            Some(e) => (
                (e.max_epsilon - e.spent_epsilon).max(0.0),
                (e.max_delta - e.spent_delta).max(0.0),
                e.exports,
            ),
            None => (self.default_max_epsilon, self.default_max_delta, 0),
        }
    }

    /// Charge `(config.epsilon, config.delta)` against `peer`'s ceiling and export [`DpGraphCatalog`].
    pub fn authorize_and_export(
        &self,
        peer: &str,
        store: &GraphStore,
        config: &DpCatalogConfig,
    ) -> Result<DpGraphCatalog, DpCatalogError> {
        config.validate()?;
        {
            let mut g = self.peers.write().map_err(|_| {
                DpCatalogError::InvalidParameter("privacy ledger lock poisoned".to_string())
            })?;
            let entry = g.entry(peer.to_string()).or_insert(PeerBudgetEntry {
                max_epsilon: self.default_max_epsilon,
                max_delta: self.default_max_delta,
                spent_epsilon: 0.0,
                spent_delta: 0.0,
                exports: 0,
            });
            let rem_eps = (entry.max_epsilon - entry.spent_epsilon).max(0.0);
            let rem_delta = (entry.max_delta - entry.spent_delta).max(0.0);
            if config.epsilon > rem_eps + 1e-12 || config.delta > rem_delta + 1e-15 {
                return Err(DpCatalogError::BudgetExhausted {
                    peer: peer.to_string(),
                    req_eps: config.epsilon,
                    req_delta: config.delta,
                    rem_eps,
                    rem_delta,
                });
            }
            entry.spent_epsilon += config.epsilon;
            entry.spent_delta += config.delta;
            entry.exports += 1;
        }
        DpGraphCatalog::export_from_store(store, config)
    }
}

// ---------------------------------------------------------------------------
// Privacy–Plan-Quality Frontier Evaluator (#2592 Deliverable 2)
// ---------------------------------------------------------------------------

/// One `(ε, hub_density)` point on the privacy vs. optimizer plan-quality frontier.
#[derive(Debug, Clone)]
pub struct FrontierPoint {
    pub epsilon: f64,
    pub delta: f64,
    pub hub_density_max_over_mean: f64,
    pub median_q_error: f64,
    pub p90_q_error: f64,
    pub median_plan_regret: f64,
    pub max_plan_regret: f64,
}

/// Measure graph hub-density skew `max_out_degree / mean_out_degree` across all triples in `catalog`.
pub fn catalog_hub_density(catalog: &GraphCatalog) -> f64 {
    let mut max_ratio = 1.0_f64;
    for stats in catalog.all_triple_stats().values() {
        if stats.avg_out_degree > 0.0 {
            let r = (stats.max_out_degree as f64) / stats.avg_out_degree;
            if r > max_ratio {
                max_ratio = r;
            }
        }
    }
    max_ratio
}

/// Evaluate Q-error and plan-cost regret across `epsilons` (e.g. `[0.1, 0.5, 1.0, 2.0, 5.0, f64::INFINITY]`)
/// for a workload of `MatchClause` patterns on `store`; an infinite epsilon adds no noise.
///
/// For tuning by whoever may read `store`; the points are computed from the exact
/// catalog and are not private. Noise here is seeded, so a sweep is repeatable.
pub fn evaluate_privacy_plan_frontier(
    store: &GraphStore,
    workload: &[MatchClause],
    epsilons: &[f64],
    model: DpPrivacyModel,
    mechanism: DpNoiseMechanism,
    delta: f64,
    trials_per_eps: usize,
) -> Result<Vec<FrontierPoint>, DpCatalogError> {
    let true_catalog = store.catalog();
    let hub_density = catalog_hub_density(true_catalog);
    let enum_cfg = EnumerationConfig {
        max_candidate_plans: 32,
    };
    let triples: Vec<TripleName> = true_catalog
        .all_triple_stats()
        .keys()
        .map(|p| {
            (
                p.source_label.as_str().to_string(),
                p.edge_type.as_str().to_string(),
                p.target_label.as_str().to_string(),
            )
        })
        .collect();
    let trials = trials_per_eps.max(1);
    let mut frontier = Vec::with_capacity(epsilons.len());

    for (ei, &eps) in epsilons.iter().enumerate() {
        let mut q_errors = Vec::new();
        let mut regrets = Vec::new();

        for t in 0..trials {
            let cfg = DpCatalogConfig {
                epsilon: eps,
                delta: if matches!(mechanism, DpNoiseMechanism::Laplace) {
                    0.0
                } else {
                    delta
                },
                model,
                mechanism,
                max_labels_per_node: 1,
                triples: triples.clone(),
            };
            let mut source = if eps == f64::INFINITY {
                NoiseSource { rng: None }
            } else {
                cfg.validate()?;
                NoiseSource {
                    rng: Some(StdRng::seed_from_u64(0x2592_0000 + (ei as u64) * 1_000 + t as u64)),
                }
            };
            let dp_snap = DpGraphCatalog::sanitize(store, &cfg, &mut source);
            let dp_cat = dp_snap.to_graph_catalog();

            for mc in workload {
                let pg = PatternGraph::from_match_clause(mc);
                let exact_plans =
                    enumerate_plans(&pg, None, true_catalog, &store.property_index, &enum_cfg);
                let dp_plans =
                    enumerate_plans(&pg, None, &dp_cat, &store.property_index, &enum_cfg);
                if exact_plans.is_empty() || dp_plans.is_empty() {
                    continue;
                }
                let oracle_true_cost = exact_plans[0].1.max(1.0);
                let dp_chosen_plan = &dp_plans[0].0;
                let dp_est_cost = dp_plans[0].1.max(1.0);
                let dp_chosen_true_cost = estimate_plan_cost(dp_chosen_plan, true_catalog).max(1.0);

                let q_err = (dp_est_cost / dp_chosen_true_cost)
                    .max(dp_chosen_true_cost / dp_est_cost);
                let regret = (dp_chosen_true_cost / oracle_true_cost).max(1.0);
                q_errors.push(q_err);
                regrets.push(regret);
            }
        }

        q_errors.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        regrets.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

        let median_q = q_errors.get(q_errors.len() / 2).copied().unwrap_or(1.0);
        let p90_q = q_errors
            .get((q_errors.len() * 9) / 10)
            .copied()
            .unwrap_or(median_q);
        let median_reg = regrets.get(regrets.len() / 2).copied().unwrap_or(1.0);
        let max_reg = regrets.last().copied().unwrap_or(1.0);

        frontier.push(FrontierPoint {
            epsilon: eps,
            delta,
            hub_density_max_over_mean: hub_density,
            median_q_error: median_q,
            p90_q_error: p90_q,
            median_plan_regret: median_reg,
            max_plan_regret: max_reg,
        });
    }

    Ok(frontier)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> Vec<TripleName> {
        let mut out = Vec::new();
        for s in ["A", "B", "C"] {
            for t in ["A", "B", "C"] {
                out.push((s.to_string(), "R".to_string(), t.to_string()));
            }
        }
        out
    }

    /// 30 nodes with one to three labels, 120 edges including loops and parallels, less
    /// the edge numbered `skip`.
    fn graph(skip: Option<usize>) -> GraphStore {
        let mut rng = StdRng::seed_from_u64(7);
        let mut store = GraphStore::new();
        let nodes: Vec<NodeId> = (0..30)
            .map(|i| {
                let n = store.create_node(["A", "B", "C"][i % 3]);
                for extra in ["A", "B", "C"].into_iter().take(i % 4) {
                    store.add_label_to_node("default", n, extra).unwrap();
                }
                n
            })
            .collect();
        for e in 0..120 {
            // Half the edges leave one hub.
            let from = if e % 2 == 0 { 0 } else { rng.next_u64() as usize % 30 };
            let to = rng.next_u64() as usize % 30;
            if skip != Some(e) {
                store.create_edge(nodes[from], nodes[to], "R").unwrap();
            }
        }
        store
    }

    /// The noise is only as good as the sensitivity it is scaled to. Remove each edge in
    /// turn and measure how far every family of statistics really moves.
    #[test]
    fn one_edge_moves_no_statistic_past_its_sensitivity() {
        for l_max in [1usize, 2, 3] {
            let config = DpCatalogConfig {
                max_labels_per_node: l_max,
                triples: schema(),
                ..Default::default()
            };
            let k = l_max * l_max;
            let (labels, full) = tally(&graph(None), &config);
            let mut worst = [0usize; 3];
            for skip in 0..120 {
                let (labels_less, less) = tally(&graph(Some(skip)), &config);
                assert_eq!(labels, labels_less);
                assert!(full.keys().eq(less.keys()));
                let mut moved = [0usize; 3];
                for (a, b) in full.values().zip(less.values()) {
                    moved[0] += a.count.abs_diff(b.count);
                    moved[1] += a.src_degrees.len().abs_diff(b.src_degrees.len())
                        + a.tgt_degrees.len().abs_diff(b.tgt_degrees.len());
                    moved[2] += a
                        .histogram()
                        .iter()
                        .zip(b.histogram())
                        .map(|(x, y)| x.abs_diff(y))
                        .sum::<usize>();
                }
                for (w, m) in worst.iter_mut().zip(moved) {
                    *w = (*w).max(m);
                }
            }
            assert!(worst[0] <= k && worst[1] <= 2 * k && worst[2] <= 2 * k, "L={l_max}: {worst:?}");
            assert!(worst[0] > 0, "the test graph exercises the bound");
        }
    }

    /// Mean absolute Laplace deviation is the scale; Gaussian standard deviation is sigma.
    #[test]
    fn samplers_have_the_spread_they_are_calibrated_to() {
        let mut rng = StdRng::seed_from_u64(11);
        let n = 200_000;
        let lap: f64 =
            (0..n).map(|_| NoiseSource::sample_laplace(&mut rng, 3.0).abs()).sum::<f64>() / n as f64;
        assert!((lap - 3.0).abs() < 0.05, "laplace {lap}");
        let var: f64 =
            (0..n).map(|_| NoiseSource::sample_gaussian(&mut rng, 3.0).powi(2)).sum::<f64>() / n as f64;
        assert!((var.sqrt() - 3.0).abs() < 0.05, "gaussian {}", var.sqrt());
    }
}

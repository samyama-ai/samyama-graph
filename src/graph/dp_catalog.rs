//! Differentially-Private (`(ε, δ)` Edge-DP & Clipped Node-DP) `GraphCatalog` Statistics
//! for Privacy-Preserving Query Optimization (TRUST-13, #2592).
//!
//! Sharing raw [`GraphCatalog`] metadata across multi-tenant boundaries or cross-organization
//! federation peers (#320) leaks sensitive structural facts:
//! - Exact `source_degrees` / `target_degrees` maps expose per-vertex adjacency counts,
//! - Raw `TripleStats::max_out_degree` reveals outlier hub degree (e.g., a super-spreader
//!   account or high-profile clinical patient),
//! - Exact `(L_src, T, L_tgt)` counts reveal existence of rare 1-edge relationships.
//!
//! ## Mechanisms & Theoretical Foundations
//!
//! 1. **Edge-DP (`DpPrivacyModel::EdgeDp`)**:
//!    - Protects addition or removal of any single relationship $e = (u, v)$.
//!    - Under `max_labels_per_node = L_max` ($1$ for single-label schemas), by McSherry's
//!      Parallel Composition Theorem, disjoint `(L_src, T, L_tgt)` triples partition the
//!      edge space: one edge modifies at most $L_{\max}^2$ triples with $\Delta_1(\text{count}) = L_{\max}^2$,
//!      $\Delta_1(\text{distinct}) = L_{\max}^2$, and shifts the log-bucketed degree histogram by
//!      at most $\Delta_1(\text{hist}) = 2 L_{\max}^2$.
//! 2. **Bounded-Degree Node-DP (`DpPrivacyModel::BoundedNodeDp { degree_clip_tau }`)**:
//!    - Following Kasiviswanathan et al. (TCC 2013), projects every vertex's per-triple
//!      out-degree and in-degree onto $[0, \tau]$ before noise injection so adding/removing
//!      an arbitrary hub node of degree $d_{\max} \gg \tau$ has bounded sensitivity
//!      $\Delta_1(\text{count}) = 2 \tau$, $\Delta_1(\text{distinct}) = \tau + 1$ per active
//!      incident triple rather than $\Delta = d_{\max}$.
//! 3. **Post-Processing Consistency & Regularized Ratio Estimation**:
//!    - Applies Pool-Adjacent-Violators Algorithm (PAVA) isotonic regression onto noisy
//!      degree CDFs so $0 \le F(b_0) \le \dots \le F(b_{K-1}) = 1$,
//!    - Enforces `0 <= distinct_sources <= label_counts[src]`, `0 <= distinct_targets <= label_counts[tgt]`,
//!      non-negativity, and Hillebrand–Suppakitpaisarn–Shibuya (KDD 2023) variance-stabilized
//!      ratio smoothing so `cost_model.rs` never sees negative, zero-divide, or `NaN` degrees,
//!    - Never exports raw `source_degrees`, `target_degrees`, or unclipped `max_out_degree`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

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
    /// Neighboring graphs differ by 1 edge (`Δ_1 = 1` per single-label triple).
    EdgeDp,
    /// Neighboring graphs differ by 1 vertex and all its incident edges, projected onto `[0, τ]`.
    BoundedNodeDp {
        /// Per-vertex per-triple degree clipping threshold `τ >= 1`.
        degree_clip_tau: usize,
    },
}

/// Additive noise distribution calibrated to `(ε, δ)` sensitivity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DpNoiseMechanism {
    /// Pure `ε`-DP Laplace mechanism (`scale = Δ_1 / ε`, valid for all `δ >= 0`).
    Laplace,
    /// Approximate `(ε, δ)`-DP Gaussian mechanism (`σ = Δ_2 * sqrt(2 ln(1.25 / δ)) / ε`, requires `0 < δ < 1`).
    Gaussian,
}

/// Configuration for exporting a [`DpGraphCatalog`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DpCatalogConfig {
    /// Total privacy budget `ε > 0` (`f64::INFINITY` produces a deterministic clipped/unclipped baseline with zero noise).
    pub epsilon: f64,
    /// Approximate DP failure probability `δ ∈ [0, 1)` (`0.0` enforces pure `ε`-DP Laplace).
    pub delta: f64,
    /// Edge-DP vs. Bounded-Degree Node-DP model.
    pub model: DpPrivacyModel,
    /// Noise distribution (`Gaussian` automatically requires `0.0 < delta < 1.0`).
    pub mechanism: DpNoiseMechanism,
    /// Upper bound on labels carried by a single vertex (`1` for single-label schemas).
    pub max_labels_per_node: usize,
    /// Upper bound on distinct triple types a single vertex participates in under Node-DP (`>= 1`).
    pub max_triples_per_node: usize,
    /// Optional deterministic PRNG seed (for reproducible statistical DP unit tests; `None` mixes OS clock + counter).
    pub seed: Option<u64>,
}

impl Default for DpCatalogConfig {
    fn default() -> Self {
        Self {
            epsilon: 1.0,
            delta: 1e-6,
            model: DpPrivacyModel::EdgeDp,
            mechanism: DpNoiseMechanism::Laplace,
            max_labels_per_node: 1,
            max_triples_per_node: 4,
            seed: None,
        }
    }
}

/// Errors returned by [`DpGraphCatalog`] configuration validation or [`PrivacyBudgetLedger`].
#[derive(Debug, Error, Clone, PartialEq)]
pub enum DpCatalogError {
    #[error("invalid privacy parameter: {0}")]
    InvalidParameter(String),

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

impl DpCatalogConfig {
    pub fn validate(&self) -> Result<(), DpCatalogError> {
        if !self.epsilon.is_nan() && self.epsilon <= 0.0 {
            return Err(DpCatalogError::InvalidParameter(format!(
                "epsilon must be > 0, got {}",
                self.epsilon
            )));
        }
        if self.epsilon.is_nan() {
            return Err(DpCatalogError::InvalidParameter(
                "epsilon must not be NaN".to_string(),
            ));
        }
        if self.delta.is_nan() || !(0.0..1.0).contains(&self.delta) {
            return Err(DpCatalogError::InvalidParameter(format!(
                "delta must be in [0.0, 1.0), got {}",
                self.delta
            )));
        }
        if matches!(self.mechanism, DpNoiseMechanism::Gaussian)
            && self.epsilon.is_finite()
            && self.delta <= 0.0
        {
            return Err(DpCatalogError::InvalidParameter(
                "Gaussian mechanism requires delta in (0.0, 1.0)".to_string(),
            ));
        }
        if let DpPrivacyModel::BoundedNodeDp { degree_clip_tau } = self.model {
            if degree_clip_tau == 0 {
                return Err(DpCatalogError::InvalidParameter(
                    "BoundedNodeDp degree_clip_tau must be >= 1".to_string(),
                ));
            }
        }
        Ok(())
    }
}

/// Sanitized per-triple statistics safe for cross-tenant and federated export.
///
/// Deliberately omits per-node degree maps and exact `max_out_degree`; `dp_upper_degree_p99`
/// is derived solely from the isotonic post-processed DP degree CDF (and capped at `τ` under Node-DP).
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

/// Deterministic / entropy-mixed SplitMix64 stream for zero-dependency Laplace & Gaussian sampling.
struct DpRng {
    state: u64,
}

static ENTROPY_COUNTER: AtomicU64 = AtomicU64::new(0x517c_c1b7_2722_0a95);

impl DpRng {
    fn new(seed: Option<u64>) -> Self {
        let s = match seed {
            Some(v) => v ^ 0x9e37_79b9_7f4a_7c15,
            None => {
                let nanos = crate::clock::SystemTime::now()
                    .duration_since(crate::clock::UNIX_EPOCH)
                    .map_or(0u64, |d| d.as_nanos() as u64);
                let seq = ENTROPY_COUNTER.fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed);
                let addr = (&nanos as *const u64 as usize) as u64;
                nanos ^ seq ^ addr.rotate_left(17)
            }
        };
        Self { state: s }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Open uniform `u ∈ (0, 1)` strictly away from `0.0` and `1.0` so `ln` never overflows.
    fn next_open_unit(&mut self) -> f64 {
        let bits = (self.next_u64() >> 11) | 1; // odd integer in [1, 2^53 - 1]
        (bits as f64) / ((1u64 << 53) as f64)
    }

    fn sample_laplace(&mut self, scale: f64) -> f64 {
        if scale <= 0.0 || !scale.is_finite() {
            return 0.0;
        }
        let u = self.next_open_unit() - 0.5;
        let sign = if u < 0.0 { -1.0 } else { 1.0 };
        let abs_two_u = (2.0 * u.abs()).min(1.0 - 1e-15);
        -scale * sign * (1.0 - abs_two_u).ln()
    }

    fn sample_gaussian(&mut self, sigma: f64) -> f64 {
        if sigma <= 0.0 || !sigma.is_finite() {
            return 0.0;
        }
        let u1 = self.next_open_unit();
        let u2 = self.next_open_unit();
        let r = (-2.0 * u1.ln()).sqrt();
        let theta = std::f64::consts::TAU * u2;
        sigma * r * theta.cos()
    }

    fn sample_noise(
        &mut self,
        mechanism: DpNoiseMechanism,
        l1_sensitivity: f64,
        l2_sensitivity: f64,
        eps: f64,
        delta: f64,
    ) -> f64 {
        if !eps.is_finite() {
            return 0.0;
        }
        match mechanism {
            DpNoiseMechanism::Laplace => self.sample_laplace(l1_sensitivity / eps),
            DpNoiseMechanism::Gaussian => {
                let c = (2.0 * (1.25 / delta.max(1e-15)).ln()).sqrt();
                let sigma = l2_sensitivity * c / eps;
                self.sample_gaussian(sigma)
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

fn p99_from_cdf(cdf: &[f64], cap: Option<usize>) -> usize {
    let mut bound = 1usize;
    for (i, &p) in cdf.iter().enumerate() {
        if p >= 0.99 {
            let b = DEGREE_HIST_BOUNDS[i];
            bound = if b == usize::MAX { 512 } else { b };
            break;
        }
    }
    match cap {
        Some(tau) => bound.min(tau.max(1)),
        None => bound.max(1),
    }
}

#[derive(Default)]
struct RawTripleAccumulator {
    src_degrees: HashMap<NodeId, usize>,
    tgt_degrees: HashMap<NodeId, usize>,
    raw_count: usize,
}

impl DpGraphCatalog {
    /// Export a differentially-private catalog snapshot directly from `store` under `config`.
    ///
    /// Applies exact Edge-DP or $\tau$-projected Bounded-Degree Node-DP, calibrated Laplace/Gaussian
    /// noise, PAVA isotonic degree CDF projection, and structural invariant post-processing.
    pub fn export_from_store(
        store: &GraphStore,
        config: &DpCatalogConfig,
    ) -> Result<Self, DpCatalogError> {
        config.validate()?;
        let mut rng = DpRng::new(config.seed);

        // Collect raw label counts and per-triple vertex degree maps from `store`.
        let mut raw_labels: HashMap<String, usize> = HashMap::new();
        let mut raw_triples: HashMap<(String, String, String), RawTripleAccumulator> =
            HashMap::new();

        for node in store.all_nodes() {
            for lbl in node.labels.iter() {
                *raw_labels.entry(lbl.as_str().to_string()).or_insert(0) += 1;
            }
            for (_, _, tgt_id, edge_type) in store.get_outgoing_edge_targets(node.id) {
                if let Some(tgt_node) = store.get_node(tgt_id) {
                    for sl in node.labels.iter() {
                        for tl in tgt_node.labels.iter() {
                            let key = (
                                sl.as_str().to_string(),
                                edge_type.as_str().to_string(),
                                tl.as_str().to_string(),
                            );
                            let acc = raw_triples.entry(key).or_default();
                            acc.raw_count += 1;
                            *acc.src_degrees.entry(node.id).or_insert(0) += 1;
                            *acc.tgt_degrees.entry(tgt_id).or_insert(0) += 1;
                        }
                    }
                }
            }
        }

        // Split total (ε, δ) budget across 4 query families via sequential composition:
        //   15% label counts, 35% triple edge counts, 25% distinct endpoints, 25% degree histograms.
        let eps_labels = config.epsilon * 0.15;
        let eps_counts = config.epsilon * 0.35;
        let eps_distinct = config.epsilon * 0.25;
        let eps_hist = config.epsilon * 0.25;

        let delta_q = config.delta / 4.0;
        let l_max = config.max_labels_per_node.max(1) as f64;
        let t_max = match config.model {
            DpPrivacyModel::EdgeDp => (l_max * l_max).max(1.0),
            DpPrivacyModel::BoundedNodeDp { .. } => config.max_triples_per_node.max(1) as f64,
        };

        // 1. Sanitize label_counts (sorted key order so seeded runs are platform-deterministic)
        let mut sorted_label_names: Vec<String> = raw_labels.keys().cloned().collect();
        sorted_label_names.sort();
        let mut dp_labels: HashMap<String, usize> = HashMap::with_capacity(sorted_label_names.len());
        for name in sorted_label_names {
            let true_c = raw_labels[&name] as f64;
            let noise = rng.sample_noise(
                config.mechanism,
                l_max,
                l_max.sqrt(),
                eps_labels,
                delta_q,
            );
            let sanitized = (true_c + noise).round().max(0.0) as usize;
            dp_labels.insert(name, sanitized);
        }

        // 2. Sanitize each triple under Edge-DP or τ-clipped Node-DP
        let mut triple_keys: Vec<(String, String, String)> = raw_triples.keys().cloned().collect();
        triple_keys.sort();

        let tau_opt = match config.model {
            DpPrivacyModel::EdgeDp => None,
            DpPrivacyModel::BoundedNodeDp { degree_clip_tau } => Some(degree_clip_tau.max(1)),
        };

        let mut dp_triples = Vec::with_capacity(triple_keys.len());
        for key in triple_keys {
            let acc = &raw_triples[&key];
            let src_label_cap = dp_labels.get(&key.0).copied().unwrap_or(0);
            let tgt_label_cap = dp_labels.get(&key.2).copied().unwrap_or(0);

            // Project degrees onto [0, τ] when BoundedNodeDp is active.
            let (projected_count, proj_dist_src, proj_dist_tgt, hist_counts) = match tau_opt {
                None => {
                    let mut bins = [0usize; DEGREE_HIST_BOUNDS.len()];
                    for &d in acc.src_degrees.values() {
                        bins[degree_bucket_index(d)] += 1;
                    }
                    (
                        acc.raw_count,
                        acc.src_degrees.len(),
                        acc.tgt_degrees.len(),
                        bins,
                    )
                }
                Some(tau) => {
                    let mut out_sum = 0usize;
                    let mut bins = [0usize; DEGREE_HIST_BOUNDS.len()];
                    for &d in acc.src_degrees.values() {
                        let dc = d.min(tau);
                        out_sum += dc;
                        bins[degree_bucket_index(dc)] += 1;
                    }
                    let in_sum: usize = acc.tgt_degrees.values().map(|&d| d.min(tau)).sum();
                    // Symmetric τ-projection guarantees removing 1 vertex changes total weight by <= 2*τ.
                    let clipped_m = out_sum.min(in_sum);
                    (
                        clipped_m,
                        acc.src_degrees.len(),
                        acc.tgt_degrees.len(),
                        bins,
                    )
                }
            };

            let is_same_label = key.0 == key.2 || config.max_labels_per_node > 1;
            let (sens_count_l1, sens_count_l2, sens_dist_l1, sens_dist_l2, sens_hist_l1, sens_hist_l2) =
                match tau_opt {
                    None => (
                        1.0 * t_max,
                        1.0 * t_max.sqrt(),
                        2.0 * t_max,
                        std::f64::consts::SQRT_2 * t_max.sqrt(),
                        2.0 * t_max,
                        std::f64::consts::SQRT_2 * t_max.sqrt(),
                    ),
                    Some(tau) => {
                        let tf = tau as f64;
                        // When L_src != L_tgt under single-label vertices, one removed vertex sits on
                        // at most one side of the triple: clipped edge count changes by <= τ (<= 2τ if same label),
                        // and (distinct_src, distinct_tgt) changes by <= (1, τ) or (τ, 1) -> L1 = τ+1, L2 = sqrt(1+τ²).
                        let count_s = if is_same_label { 2.0 * tf } else { tf };
                        let dist_l1 = if is_same_label { 2.0 * (tf + 1.0) } else { tf + 1.0 };
                        let dist_l2 = if is_same_label {
                            std::f64::consts::SQRT_2 * (tf + 1.0)
                        } else {
                            (1.0 + tf * tf).sqrt()
                        };
                        (
                            count_s * t_max,
                            count_s * t_max.sqrt(),
                            dist_l1 * t_max,
                            dist_l2 * t_max.sqrt(),
                            (tf + 1.0) * t_max,
                            (2.0 + tf).sqrt() * t_max.sqrt(),
                        )
                    }
                };

            let noisy_count = (projected_count as f64)
                + rng.sample_noise(
                    config.mechanism,
                    sens_count_l1,
                    sens_count_l2,
                    eps_counts,
                    delta_q,
                );
            let noisy_dsrc = (proj_dist_src as f64)
                + rng.sample_noise(
                    config.mechanism,
                    sens_dist_l1,
                    sens_dist_l2,
                    eps_distinct,
                    delta_q / 2.0,
                );
            let noisy_dtgt = (proj_dist_tgt as f64)
                + rng.sample_noise(
                    config.mechanism,
                    sens_dist_l1,
                    sens_dist_l2,
                    eps_distinct,
                    delta_q / 2.0,
                );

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

            let mut count = noisy_count.round().max(0.0) as usize;
            let (distinct_sources, distinct_targets) = if count == 0 {
                (0, 0)
            } else {
                let mut ds = (noisy_dsrc.round().max(1.0) as usize)
                    .min(src_label_cap)
                    .min(count);
                let mut dt = (noisy_dtgt.round().max(1.0) as usize)
                    .min(tgt_label_cap)
                    .min(count);
                if let Some(tau) = tau_opt {
                    // Under τ-degree projection, total edges cannot exceed `distinct * τ`.
                    let max_possible = (ds.saturating_mul(tau)).min(dt.saturating_mul(tau));
                    if count > max_possible {
                        // Raise distinct endpoints within label cap first, then cap count at `cap * τ`.
                        let min_ds = ((count + tau - 1) / tau).min(src_label_cap).max(1);
                        let min_dt = ((count + tau - 1) / tau).min(tgt_label_cap).max(1);
                        ds = ds.max(min_ds);
                        dt = dt.max(min_dt);
                        count = count
                            .min(ds.saturating_mul(tau))
                            .min(dt.saturating_mul(tau));
                    }
                }
                if count == 0 {
                    (0, 0)
                } else {
                    (ds.min(count), dt.min(count))
                }
            };

            // Noisy histogram -> cumulative counts -> PAVA isotonic CDF projection
            let mut noisy_bins = [0.0_f64; DEGREE_HIST_BOUNDS.len()];
            let mut total_mass = 0.0_f64;
            for (i, &b) in hist_counts.iter().enumerate() {
                let nb = ((b as f64)
                    + rng.sample_noise(
                        config.mechanism,
                        sens_hist_l1,
                        sens_hist_l2,
                        eps_hist,
                        delta_q,
                    ))
                .max(0.0);
                noisy_bins[i] = nb;
                total_mass += nb;
            }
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
            let alpha = if config.epsilon.is_finite() {
                (sens_dist_l1 / eps_distinct.max(1e-6)).min(4.0)
            } else {
                0.0
            };
            let (avg_out_degree, avg_in_degree, dp_upper_degree_p99) = if count == 0 {
                (0.0, 0.0, 0)
            } else {
                let prior_deg = if let Some(tau) = tau_opt {
                    (tau as f64 * 0.5).max(1.0)
                } else {
                    2.0
                };
                let mut avg_out = ((count as f64 + alpha * prior_deg)
                    / (distinct_sources as f64 + alpha))
                    .max(1.0);
                let mut avg_in = ((count as f64 + alpha * prior_deg)
                    / (distinct_targets as f64 + alpha))
                    .max(1.0);
                if let Some(tau) = tau_opt {
                    let tf = tau as f64;
                    avg_out = avg_out.min(tf);
                    avg_in = avg_in.min(tf);
                }
                let mut p99 = p99_from_cdf(&degree_cdf, tau_opt)
                    .max(avg_out.ceil() as usize);
                if let Some(tau) = tau_opt {
                    p99 = p99.min(tau);
                }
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

        Ok(Self {
            epsilon_spent: config.epsilon,
            delta_spent: config.delta,
            model: config.model,
            mechanism: config.mechanism,
            label_counts: dp_labels,
            triples: dp_triples,
        })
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
        if !config.epsilon.is_finite() {
            return Err(DpCatalogError::InvalidParameter(
                "infinite epsilon (non-private export) cannot be authorized through PrivacyBudgetLedger".to_string(),
            ));
        }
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
/// for a workload of `MatchClause` patterns on `store`.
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
                max_triples_per_node: 3,
                seed: Some(0x2592_0000 + (ei as u64) * 1_000 + (t as u64)),
            };
            let dp_snap = DpGraphCatalog::export_from_store(store, &cfg)?;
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

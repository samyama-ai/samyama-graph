//! In-Engine Graph Signal Processing (`GSP`, `NDS-03b`, #2655).
//!
//! Operates over multivariate / time-indexed signals $X \in \mathbb{R}^{|V| \times T}$ on a
//! sparse CSR topology graph $G_{\text{space}} = (V, E)$ (forming the discrete spatiotemporal
//! product graph $G_{\text{space}} \square G_{\text{time}}$):
//! 1. **[`gsp_filter`] (`CALL algo.gsp.filter`):** $K$-order Chebyshev polynomial CSR SpMV
//!    Tikhonov low-pass denoising + Thomas $O(T)$ temporal smoothing + robust Huber heavy-tail
//!    outlier winsorization and $k$-hop missing-value (`NaN`) imputation ($O(K|E|T)$, zero
//!    dense matrix inversion).
//! 2. **[`gsp_anomalies`] (`CALL algo.gsp.anomalies`):** High-pass random-walk graph Laplacian
//!    spectral residual $r_v(t) = |(L_{\text{rw}} x(t))_v|$ normalized by rolling temporal /
//!    spatial Median Absolute Deviation (MAD).
//! 3. **[`gsp_conformal_forecast`] (`CALL algo.gsp.conformalForecast`):** Spatial-temporal ARX
//!    one-step-ahead predictor paired with Gibbs & Candès (2021) Adaptive Conformal Inference
//!    (ACI) tracking online miscoverage $\alpha_t$ to emit distribution-free calibrated
//!    intervals `[lower_q, point_est, upper_q]` at target coverage $1 - \alpha$ under
//!    heavy-tailed noise and non-stationary regime shifts.

use crate::common::GraphView;

/// Configuration for [`gsp_filter`].
#[derive(Debug, Clone)]
pub struct GspFilterConfig {
    /// Spatial Laplacian Tikhonov smoothness weight $\lambda_S \ge 0$ (`default = 1.0`).
    pub lambda_spatial: f64,
    /// Temporal finite-difference smoothness weight $\lambda_T \ge 0$ (`default = 0.5`).
    pub lambda_temporal: f64,
    /// Chebyshev polynomial order $K \in [1, 16]$ (`default = 4`).
    pub chebyshev_order: usize,
    /// Enable Huber heavy-tail spike clipping before polynomial diffusion (`default = true`).
    pub robust_huber: bool,
    /// Huber threshold in MAD units (`default = 3.0`).
    pub huber_delta_mad: f64,
}

impl Default for GspFilterConfig {
    fn default() -> Self {
        Self {
            lambda_spatial: 1.0,
            lambda_temporal: 0.5,
            chebyshev_order: 4,
            robust_huber: true,
            huber_delta_mad: 3.0,
        }
    }
}

/// Per-node output of [`gsp_filter`].
#[derive(Debug, Clone, PartialEq)]
pub struct GspFilteredNode {
    pub node_id: u64,
    /// Latest raw observation (or `NaN` if missing).
    pub raw_last: f64,
    /// Denoised / imputed value at the latest step.
    pub filtered_last: f64,
    /// Full denoised series across the $T$ steps.
    pub filtered_series: Vec<f64>,
    /// Number of missing (`NaN`) or Huber-clipped outlier samples repaired on this node.
    pub imputed_or_clipped_count: usize,
}

/// Configuration for [`gsp_anomalies`].
#[derive(Debug, Clone)]
pub struct GspAnomalyConfig {
    /// Robust MAD z-score threshold above which `is_anomaly` is flagged (`default = 3.5`).
    pub z_threshold: f64,
    /// Return only anomalous rows when `true` (`default = false`).
    pub only_anomalies: bool,
    /// Maximum rows returned (`default = 10_000`).
    pub limit: usize,
}

impl Default for GspAnomalyConfig {
    fn default() -> Self {
        Self {
            z_threshold: 3.5,
            only_anomalies: false,
            limit: 10_000,
        }
    }
}

/// One high-pass spectral residual observation emitted by [`gsp_anomalies`].
#[derive(Debug, Clone, PartialEq)]
pub struct GspAnomalyRow {
    pub node_id: u64,
    pub step_idx: usize,
    pub raw_value: f64,
    pub neighbor_mean: f64,
    pub spectral_residual: f64,
    pub mad_z_score: f64,
    pub is_anomaly: bool,
}

/// Configuration for [`gsp_conformal_forecast`].
#[derive(Debug, Clone)]
pub struct GspConformalConfig {
    /// Target miscoverage rate $\alpha \in (0.01, 0.5)$ (`default = 0.10` for 90% coverage).
    pub alpha: f64,
    /// Gibbs & Candès ACI step size $\gamma > 0$ (`default = 0.04`).
    pub gamma_aci: f64,
    /// Rolling nonconformity score window length $W$ (`default = 64`).
    pub window_size: usize,
    /// Spatial neighbor diffusion weight $\beta_{\text{nbr}} \in [0, 1]$ (`default = 0.25`).
    pub neighbor_weight: f64,
    /// Momentum / local trend weight $\phi \in [0, 1]$ (`default = 0.30`).
    pub trend_weight: f64,
    /// Warmup steps excluded when measuring post-burn-in empirical coverage (`default = 15`).
    pub warmup_steps: usize,
}

impl Default for GspConformalConfig {
    fn default() -> Self {
        Self {
            alpha: 0.10,
            gamma_aci: 0.04,
            window_size: 64,
            neighbor_weight: 0.25,
            trend_weight: 0.30,
            warmup_steps: 15,
        }
    }
}

/// Next-step calibrated forecast & online empirical backtest metrics for one node.
#[derive(Debug, Clone, PartialEq)]
pub struct GspConformalForecastRow {
    pub node_id: u64,
    /// `NaN`, like the two below, for a node with no reading at all.
    pub lower_q: f64,
    pub point_est: f64,
    pub upper_q: f64,
    /// Final adapted ACI miscoverage parameter $\tilde{\alpha}_T$.
    pub effective_alpha: f64,
    /// Empirical coverage achieved on this node across post-warmup historical steps (`[0.0, 1.0]`),
    /// against the intervals this function would have emitted; `NaN` when no step was evaluated.
    pub empirical_coverage: f64,
    /// Number of evaluated post-warmup historical steps on this node.
    pub evaluated_steps: usize,
}

/// Apply the shifted random-walk Laplacian $\hat{L} = L_{\text{rw}} - I = -D^{-1} A_{\text{sym}}$
/// (whose eigenvalues lie in $[-1, 1]$) to `x` into `out` in $O(|E| + |V|)$ time: minus the
/// mean over a node's neighbours, both directions, one term per edge.
///
/// The random-walk form, not the symmetric one: they have the same eigenvalues, but the vector
/// `L_sym` leaves alone is `sqrt(degree)`, so smoothing with it turned a flat signal into one
/// that follows the degrees. This one leaves a flat signal flat.
///
/// For isolated vertices $L x_v = 0 \implies \hat{L} x_v = -x_v$.
#[inline]
fn apply_shifted_rw_laplacian(view: &GraphView, x: &[f64], out: &mut [f64]) {
    for (i, slot) in out.iter_mut().enumerate() {
        let degree = view.out_degree(i) + view.in_degree(i);
        if degree == 0 {
            *slot = -x[i];
            continue;
        }
        let sum: f64 = view
            .successors(i)
            .iter()
            .chain(view.predecessors(i).iter())
            .map(|&nbr| x[nbr])
            .sum();
        *slot = -sum / (degree as f64);
    }
}

/// Compute Chebyshev coefficients $c_0, \dots, c_K$ for $g(u) = \frac{1}{1 + \lambda_S (u + 1)}$
/// on $u \in [-1, 1]$ via 32-node Gauss–Chebyshev quadrature, scaled so the truncated
/// polynomial is exactly 1 at $u = -1$, as $g$ is: a flat signal passes unchanged.
fn chebyshev_tikhonov_coeffs(lambda_spatial: f64, order: usize) -> Vec<f64> {
    let k_max = order.clamp(1, 16);
    let m = 32usize;
    let mut coeffs = vec![0.0_f64; k_max + 1];
    let lam = lambda_spatial.max(0.0);

    for k in 0..=k_max {
        let mut sum = 0.0_f64;
        for j in 0..m {
            let theta = std::f64::consts::PI * ((j as f64) + 0.5) / (m as f64);
            let u = theta.cos();
            let g_u = 1.0 / (1.0 + lam * (u + 1.0));
            sum += g_u * ((k as f64) * theta).cos();
        }
        coeffs[k] = (2.0 / (m as f64)) * sum;
    }
    // T_k(-1) = (-1)^k. The coefficients of this decreasing g alternate in sign,
    // so every term of the sum is positive and it cannot vanish.
    let flat_gain: f64 = 0.5 * coeffs[0]
        + (1..=k_max)
            .map(|k| if k % 2 == 0 { coeffs[k] } else { -coeffs[k] })
            .sum::<f64>();
    for c in &mut coeffs {
        *c /= flat_gain;
    }
    coeffs
}

/// Solve 1D temporal Tikhonov smoothing $(I + \lambda_T L_{\text{path}}) y = b$ in $O(T)$
/// via the Thomas tridiagonal algorithm.
fn solve_temporal_tikhonov_tridiag(rhs: &[f64], lambda_t: f64, out: &mut [f64]) {
    let t = rhs.len();
    if t == 0 {
        return;
    }
    if t == 1 || lambda_t <= 1e-12 {
        out.copy_from_slice(rhs);
        return;
    }
    let mut c_prime = vec![0.0_f64; t];
    let mut d_prime = vec![0.0_f64; t];

    // Row 0: (1 + lambda_t) y_0 - lambda_t y_1 = rhs_0
    let b0 = 1.0 + lambda_t;
    c_prime[0] = -lambda_t / b0;
    d_prime[0] = rhs[0] / b0;

    for i in 1..t {
        let diag = if i + 1 < t {
            1.0 + 2.0 * lambda_t
        } else {
            1.0 + lambda_t
        };
        let denom = diag - (-lambda_t) * c_prime[i - 1];
        c_prime[i] = if i + 1 < t { -lambda_t / denom } else { 0.0 };
        d_prime[i] = (rhs[i] - (-lambda_t) * d_prime[i - 1]) / denom;
    }

    out[t - 1] = d_prime[t - 1];
    for i in (0..t - 1).rev() {
        out[i] = d_prime[i] - c_prime[i] * out[i + 1];
    }
}

fn median_in_place(buf: &mut [f64]) -> f64 {
    if buf.is_empty() {
        return 0.0;
    }
    buf.sort_by(|a, b| a.total_cmp(b));
    let mid = buf.len() / 2;
    if buf.len() % 2 == 1 {
        buf[mid]
    } else {
        0.5 * (buf[mid - 1] + buf[mid])
    }
}

fn median_and_mad(values: &[f64]) -> (f64, f64) {
    if values.is_empty() {
        return (0.0, 0.0);
    }
    let mut scratch = values.to_vec();
    let med = median_in_place(&mut scratch);
    for v in &mut scratch {
        *v = (*v - med).abs();
    }
    let mad = 1.4826 * median_in_place(&mut scratch);
    (med, mad)
}

#[inline]
fn neighbor_mean_at(view: &GraphView, col: &[f64], i: usize) -> Option<f64> {
    let mut sum = 0.0_f64;
    let mut cnt = 0usize;
    for &u in view.successors(i) {
        if col[u].is_finite() {
            sum += col[u];
            cnt += 1;
        }
    }
    for &u in view.predecessors(i) {
        if col[u].is_finite() {
            sum += col[u];
            cnt += 1;
        }
    }
    if cnt > 0 {
        Some(sum / (cnt as f64))
    } else {
        None
    }
}

/// Spatiotemporal product-graph Chebyshev polynomial Laplacian denoising & Huber imputation (`#2655`).
///
/// `series_by_node` has length `view.node_count`, each holding `T` observations (`f64::NAN` for missing).
pub fn gsp_filter(
    view: &GraphView,
    series_by_node: &[Vec<f64>],
    config: &GspFilterConfig,
) -> Vec<GspFilteredNode> {
    gsp_filter_until(view, series_by_node, config, &|| false).unwrap_or_default()
}

/// [`gsp_filter`], asking `should_stop` as it goes and returning `None` once it says yes.
pub fn gsp_filter_until(
    view: &GraphView,
    series_by_node: &[Vec<f64>],
    config: &GspFilterConfig,
    should_stop: &dyn Fn() -> bool,
) -> Option<Vec<GspFilteredNode>> {
    let n = view.node_count;
    if n == 0 {
        return Some(Vec::new());
    }
    let t_len = series_by_node.iter().map(|s| s.len()).max().unwrap_or(0);
    if t_len == 0 {
        let empty = (0..n)
            .map(|i| GspFilteredNode {
                node_id: view.index_to_node[i],
                raw_last: f64::NAN,
                filtered_last: 0.0,
                filtered_series: Vec::new(),
                imputed_or_clipped_count: 0,
            })
            .collect();
        return Some(empty);
    }

    // Column-major working matrix `cols[t][i]` for cache-linear CSR SpMVs across `i in 0..n`.
    let mut cols: Vec<Vec<f64>> = vec![vec![f64::NAN; n]; t_len];
    let mut repaired_counts = vec![0usize; n];

    for i in 0..n {
        let row = &series_by_node[i];
        for t in 0..t_len {
            let v = row.get(t).copied().unwrap_or(f64::NAN);
            cols[t][i] = v;
        }
    }

    // 1. Impute missing (`NaN`) values via temporal carry/interpolation, then 1..3-hop topological diffusion.
    for i in 0..n {
        let mut last_valid: Option<f64> = None;
        for t in 0..t_len {
            if cols[t][i].is_finite() {
                last_valid = Some(cols[t][i]);
            } else if let Some(prev) = last_valid {
                cols[t][i] = prev;
                repaired_counts[i] += 1;
            }
        }
        let mut next_valid: Option<f64> = None;
        for t in (0..t_len).rev() {
            if cols[t][i].is_finite() {
                next_valid = Some(cols[t][i]);
            } else if let Some(nxt) = next_valid {
                cols[t][i] = nxt;
                repaired_counts[i] += 1;
            }
        }
    }

    // `seen_at[u]` is the last `(step, node)` whose neighbourhood `u` was counted in, so a
    // neighbour reached by two edges is found without searching the ones already taken.
    let mut seen_at = vec![usize::MAX; n];
    for t in 0..t_len {
        if should_stop() {
            return None;
        }
        let finite_vals: Vec<f64> = cols[t].iter().copied().filter(|x| x.is_finite()).collect();
        let global_med = if finite_vals.is_empty() {
            0.0
        } else {
            let (m, _) = median_and_mad(&finite_vals);
            m
        };

        for _hop in 0..3 {
            let mut any_nan = false;
            let prev = cols[t].clone();
            for i in 0..n {
                if !cols[t][i].is_finite() {
                    if let Some(nm) = neighbor_mean_at(view, &prev, i) {
                        cols[t][i] = nm;
                        repaired_counts[i] += 1;
                    } else {
                        any_nan = true;
                    }
                }
            }
            if !any_nan {
                break;
            }
        }
        for i in 0..n {
            if !cols[t][i].is_finite() {
                cols[t][i] = global_med;
                repaired_counts[i] += 1;
            }
        }

        // 2. Optional Huber heavy-tail outlier winsorization on the product-graph
        //    neighborhood N_space(i) U {(i, t-1), (i, t+1)} (with global median anchor
        //    when total product degree <= 2 so a single corrupted neighbor on a degree-2
        //    chain/ring cannot exceed the 50% median breakdown point).
        if config.robust_huber {
            let (_, global_mad) = median_and_mad(&cols[t]);
            let scale = global_mad.max(1e-6);
            let thresh = config.huber_delta_mad.max(1.0) * scale;
            let snapshot = cols[t].clone();
            let mut nbr_buf = Vec::with_capacity(16);
            for i in 0..n {
                nbr_buf.clear();
                let here = t * n + i;
                for &u in view.successors(i).iter().chain(view.predecessors(i).iter()) {
                    if u != i && seen_at[u] != here {
                        seen_at[u] = here;
                        nbr_buf.push(snapshot[u]);
                    }
                }
                if t > 0 {
                    if let Some(&prev_raw) = series_by_node[i].get(t - 1) {
                        if prev_raw.is_finite() {
                            nbr_buf.push(prev_raw);
                        }
                    }
                }
                if t + 1 < t_len {
                    if let Some(&next_raw) = series_by_node[i].get(t + 1) {
                        if next_raw.is_finite() {
                            nbr_buf.push(next_raw);
                        }
                    }
                }
                if nbr_buf.len() <= 2 {
                    nbr_buf.push(global_med);
                }
                if !nbr_buf.is_empty() {
                    let local_ref = median_in_place(&mut nbr_buf);
                    let diff = snapshot[i] - local_ref;
                    if diff.abs() > thresh {
                        cols[t][i] = local_ref + diff.signum() * thresh;
                        repaired_counts[i] += 1;
                    }
                }
            }
        }
    }

    // 3. Spatial K-order Chebyshev polynomial CSR SpMV filter per time slice.
    let coeffs = chebyshev_tikhonov_coeffs(config.lambda_spatial, config.chebyshev_order);
    let k_max = coeffs.len() - 1;

    if config.lambda_spatial > 1e-12 {
        let mut z_prev = vec![0.0_f64; n];
        let mut z_curr = vec![0.0_f64; n];
        let mut z_next = vec![0.0_f64; n];
        let mut out_col = vec![0.0_f64; n];

        for col in &mut cols {
            if should_stop() {
                return None;
            }
            z_prev.copy_from_slice(col);
            apply_shifted_rw_laplacian(view, &z_prev, &mut z_curr);

            for i in 0..n {
                out_col[i] = 0.5 * coeffs[0] * z_prev[i] + coeffs[1] * z_curr[i];
            }
            for c_k in coeffs.iter().copied().take(k_max + 1).skip(2) {
                apply_shifted_rw_laplacian(view, &z_curr, &mut z_next);
                for i in 0..n {
                    let tk = 2.0 * z_next[i] - z_prev[i];
                    out_col[i] += c_k * tk;
                    z_prev[i] = z_curr[i];
                    z_curr[i] = tk;
                }
            }
            col.copy_from_slice(&out_col);
        }
    }

    // 4. Temporal O(T) Thomas tridiagonal smoothing across time when T >= 2.
    let mut node_in = vec![0.0_f64; t_len];
    let mut node_out = vec![0.0_f64; t_len];
    let mut results = Vec::with_capacity(n);

    for i in 0..n {
        for t in 0..t_len {
            node_in[t] = cols[t][i];
        }
        solve_temporal_tikhonov_tridiag(&node_in, config.lambda_temporal, &mut node_out);
        let raw_last = series_by_node[i]
            .last()
            .copied()
            .unwrap_or(f64::NAN);
        let filtered_last = *node_out.last().unwrap_or(&0.0);
        results.push(GspFilteredNode {
            node_id: view.index_to_node[i],
            raw_last,
            filtered_last,
            filtered_series: node_out.clone(),
            imputed_or_clipped_count: repaired_counts[i],
        });
    }

    Some(results)
}

/// High-pass random-walk graph Laplacian spectral residual anomaly detector (`#2655`).
pub fn gsp_anomalies(
    view: &GraphView,
    series_by_node: &[Vec<f64>],
    config: &GspAnomalyConfig,
) -> Vec<GspAnomalyRow> {
    gsp_anomalies_until(view, series_by_node, config, &|| false).unwrap_or_default()
}

/// [`gsp_anomalies`], asking `should_stop` as it goes and returning `None` once it says yes.
pub fn gsp_anomalies_until(
    view: &GraphView,
    series_by_node: &[Vec<f64>],
    config: &GspAnomalyConfig,
    should_stop: &dyn Fn() -> bool,
) -> Option<Vec<GspAnomalyRow>> {
    let n = view.node_count;
    if n == 0 {
        return Some(Vec::new());
    }
    let t_len = series_by_node.iter().map(|s| s.len()).max().unwrap_or(0);
    if t_len == 0 {
        return Some(Vec::new());
    }

    let mut cols: Vec<Vec<f64>> = vec![vec![f64::NAN; n]; t_len];
    for i in 0..n {
        for t in 0..t_len {
            cols[t][i] = series_by_node[i].get(t).copied().unwrap_or(f64::NAN);
        }
    }

    // Compute localized high-pass energy `r_v(t) = |x_v(t) - mean_{u in N(v)} x_u(t)|`.
    let mut residuals: Vec<Vec<f64>> = vec![vec![0.0_f64; t_len]; n];
    let mut nbr_means: Vec<Vec<f64>> = vec![vec![0.0_f64; t_len]; n];
    let mut spatial_res_at_t: Vec<Vec<f64>> = vec![Vec::with_capacity(n); t_len];

    for t in 0..t_len {
        if should_stop() {
            return None;
        }
        for i in 0..n {
            let x = cols[t][i];
            if !x.is_finite() {
                continue;
            }
            let nm = neighbor_mean_at(view, &cols[t], i).unwrap_or(x);
            let r = (x - nm).abs();
            nbr_means[i][t] = nm;
            residuals[i][t] = r;
            spatial_res_at_t[t].push(r);
        }
    }

    let spatial_stats: Vec<(f64, f64)> = spatial_res_at_t
        .iter()
        .map(|rs| median_and_mad(rs))
        .collect();

    let mut rows = Vec::new();
    for i in 0..n {
        if i % 1_024 == 1_023 && should_stop() {
            return None;
        }
        // Steps with no reading have no residual; counted as 0 they made a sensor
        // that reports half the time look perfectly calm.
        let observed: Vec<f64> = (0..t_len)
            .filter(|&t| cols[t][i].is_finite())
            .map(|t| residuals[i][t])
            .collect();
        let temporal_stats = if observed.len() >= 6 {
            Some(median_and_mad(&observed))
        } else {
            None
        };
        for t in 0..t_len {
            let x = cols[t][i];
            if !x.is_finite() {
                continue;
            }
            let r = residuals[i][t];
            let (sp_med, sp_mad) = spatial_stats[t];
            let (base_med, base_mad) = match temporal_stats {
                // Blend node temporal baseline with spatial cross-sectional floor so dead-flat nodes don't divide by 0.
                Some((tm_med, tm_mad)) => (tm_med, tm_mad.max(0.25 * sp_mad).max(1e-6)),
                None => (sp_med, sp_mad.max(1e-6)),
            };
            let z = ((r - base_med).max(0.0)) / base_mad;
            let is_anom = z >= config.z_threshold;
            if !config.only_anomalies || is_anom {
                rows.push(GspAnomalyRow {
                    node_id: view.index_to_node[i],
                    step_idx: t,
                    raw_value: x,
                    neighbor_mean: nbr_means[i][t],
                    spectral_residual: r,
                    mad_z_score: z,
                    is_anomaly: is_anom,
                });
            }
        }
    }

    rows.sort_by(|a, b| {
        b.mad_z_score
            .total_cmp(&a.mad_z_score)
            .then_with(|| a.node_id.cmp(&b.node_id))
            .then_with(|| a.step_idx.cmp(&b.step_idx))
    });
    rows.truncate(config.limit.max(1));
    Some(rows)
}

/// Empirical `(1 - alpha_eff)` conformal quantile of nonconformity scores.
fn conformal_quantile(scores: &[f64], alpha_eff: f64) -> f64 {
    if scores.is_empty() {
        return 1.0;
    }
    let mut sorted = scores.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let m = sorted.len();
    if alpha_eff <= 0.0 {
        return sorted[m - 1] * 1.25 + 1e-6;
    }
    if alpha_eff >= 1.0 {
        return 0.0;
    }
    let level = ((1.0 - alpha_eff) * ((m + 1) as f64)).ceil() as usize;
    if level == 0 {
        sorted[0]
    } else if level > m {
        sorted[m - 1] * 1.15 + 1e-6
    } else {
        sorted[level - 1]
    }
}

/// Distribution-Free Adaptive Conformal Prediction (`ACI`, Gibbs & Candès 2021) over
/// spatial-temporal graph signals (`#2655`).
pub fn gsp_conformal_forecast(
    view: &GraphView,
    series_by_node: &[Vec<f64>],
    config: &GspConformalConfig,
) -> Vec<GspConformalForecastRow> {
    gsp_conformal_forecast_until(view, series_by_node, config, &|| false).unwrap_or_default()
}

/// [`gsp_conformal_forecast`], asking `should_stop` as it goes and returning `None` once it says yes.
pub fn gsp_conformal_forecast_until(
    view: &GraphView,
    series_by_node: &[Vec<f64>],
    config: &GspConformalConfig,
    should_stop: &dyn Fn() -> bool,
) -> Option<Vec<GspConformalForecastRow>> {
    let n = view.node_count;
    if n == 0 {
        return Some(Vec::new());
    }
    let t_len = series_by_node.iter().map(|s| s.len()).max().unwrap_or(0);
    let alpha_target = config.alpha.clamp(0.005, 0.95);
    let gamma = config.gamma_aci.clamp(0.001, 0.5);
    // A window longer than the series holds the whole series.
    let win = config.window_size.clamp(8, t_len.max(8));
    let beta_nbr = config.neighbor_weight.clamp(0.0, 1.0);
    let phi_trend = config.trend_weight.clamp(0.0, 1.0);

    let no_reading = |i: usize| GspConformalForecastRow {
        node_id: view.index_to_node[i],
        lower_q: f64::NAN,
        point_est: f64::NAN,
        upper_q: f64::NAN,
        effective_alpha: alpha_target,
        empirical_coverage: f64::NAN,
        evaluated_steps: 0,
    };

    if t_len == 0 {
        return Some((0..n).map(no_reading).collect());
    }

    // Column-major observations, each gap holding the reading before it. Steps before a node's
    // first reading stay `NaN`: a stand-in value would be averaged into its neighbours'
    // forecasts as if it had been measured.
    let mut cols = vec![vec![0.0_f64; n]; t_len];
    for i in 0..n {
        let mut last = f64::NAN;
        for t in 0..t_len {
            let v = series_by_node[i].get(t).copied().unwrap_or(last);
            if v.is_finite() {
                last = v;
            }
            cols[t][i] = last;
        }
    }

    // Precompute 1-hop neighbor average per `(t, i)` in O(|E| * T).
    let mut nbr_avg = vec![vec![0.0_f64; n]; t_len];
    for t in 0..t_len {
        if should_stop() {
            return None;
        }
        for i in 0..n {
            nbr_avg[t][i] = neighbor_mean_at(view, &cols[t], i).unwrap_or(cols[t][i]);
        }
    }

    // Cross-sectional initial scale when T == 1 so single-snapshot queries still yield sensible intervals.
    let (_, cross_mad) = {
        let finite: Vec<f64> = cols[t_len - 1].iter().copied().filter(|x| x.is_finite()).collect();
        median_and_mad(&finite)
    };
    let default_half_width = (cross_mad * 1.645).max(1e-3);

    let mut out = Vec::with_capacity(n);
    let mut scores_ring = Vec::with_capacity(win);

    for i in 0..n {
        if should_stop() {
            return None;
        }
        let Some(first) = (0..t_len).find(|&t| cols[t][i].is_finite()) else {
            out.push(no_reading(i));
            continue;
        };
        scores_ring.clear();
        // Unclamped Gibbs-Candes ACI online miscoverage state `alpha_t` guarantees exact
        // telescoping finite-sample coverage `|cov - (1 - alpha)| <= (1 + 2*gamma)/(gamma * T)`.
        let mut alpha_t = alpha_target;
        let mut covered_count = 0usize;
        let mut eval_count = 0usize;

        for t in first + 1..t_len {
            if t % 4_096 == 0 && should_stop() {
                return None;
            }
            // Nothing was measured here, so there is nothing to score a forecast against.
            if !series_by_node[i].get(t).is_some_and(|v| v.is_finite()) {
                continue;
            }
            let x_prev = cols[t - 1][i];
            let raw_trend = if t >= first + 2 {
                cols[t - 1][i] - cols[t - 2][i]
            } else {
                0.0
            };
            // Robust trend clipping prevents a single heavy-tailed spike at `t-1` from shooting
            // the point forecast off to infinity at `t`.
            let clipped_trend = if scores_ring.len() >= 4 {
                let cap = 2.0 * conformal_quantile(&scores_ring, 0.25).max(1e-6);
                raw_trend.clamp(-cap, cap)
            } else {
                raw_trend
            };
            let ar_pred = x_prev + phi_trend * clipped_trend;
            let pred_t = if view.out_degree(i) + view.in_degree(i) > 0 {
                (1.0 - beta_nbr) * ar_pred + beta_nbr * nbr_avg[t - 1][i]
            } else {
                ar_pred
            };

            let y_true = cols[t][i];
            let abs_err = (y_true - pred_t).abs();

            if !scores_ring.is_empty() {
                let hit = if alpha_t <= 0.0 {
                    // Unclamped ACI boundary rule: alpha_t <= 0 corresponds to infinite interval -> always covers!
                    true
                } else if alpha_t >= 1.0 {
                    // Unclamped ACI boundary rule: alpha_t >= 1 corresponds to empty interval -> never covers!
                    false
                } else {
                    let q = conformal_quantile(&scores_ring, alpha_t);
                    abs_err <= q
                };

                if t >= config.warmup_steps {
                    eval_count += 1;
                    // Scored against the interval as emitted, which is finite even where
                    // the update rule above treats it as unbounded.
                    if abs_err <= conformal_quantile(&scores_ring, alpha_t) {
                        covered_count += 1;
                    }
                }
                let err_ind = if hit { 0.0 } else { 1.0 };
                alpha_t += gamma * (alpha_target - err_ind);
            }

            if scores_ring.len() == win {
                scores_ring.remove(0);
            }
            scores_ring.push(abs_err);
        }

        // Emit next-step forecast `t = T` -> `T + 1`.
        let x_last = cols[t_len - 1][i];
        let raw_last_trend = if t_len >= first + 2 {
            cols[t_len - 1][i] - cols[t_len - 2][i]
        } else {
            0.0
        };
        let clipped_last_trend = if scores_ring.len() >= 4 {
            let cap = 2.0 * conformal_quantile(&scores_ring, 0.25).max(1e-6);
            raw_last_trend.clamp(-cap, cap)
        } else {
            raw_last_trend
        };
        let ar_next = x_last + phi_trend * clipped_last_trend;
        let point_est = if view.out_degree(i) + view.in_degree(i) > 0 {
            (1.0 - beta_nbr) * ar_next + beta_nbr * nbr_avg[t_len - 1][i]
        } else {
            ar_next
        };

        let eff_alpha = alpha_t.clamp(0.001, 0.999);
        let half_width = if scores_ring.is_empty() {
            default_half_width
        } else {
            conformal_quantile(&scores_ring, alpha_t)
        };
        let empirical_coverage = if eval_count > 0 {
            (covered_count as f64) / (eval_count as f64)
        } else {
            f64::NAN
        };

        out.push(GspConformalForecastRow {
            node_id: view.index_to_node[i],
            lower_q: point_est - half_width,
            point_est,
            upper_q: point_est + half_width,
            effective_alpha: eff_alpha,
            empirical_coverage,
            evaluated_steps: eval_count,
        });
    }

    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn ring_view(n: usize) -> GraphView {
        let index_to_node: Vec<u64> = (1..=(n as u64)).collect();
        let mut node_to_index = HashMap::new();
        for (i, &id) in index_to_node.iter().enumerate() {
            node_to_index.insert(id, i);
        }
        let mut out_offsets = vec![0usize; n + 1];
        let mut out_targets = Vec::with_capacity(2 * n);
        for i in 0..n {
            out_offsets[i] = out_targets.len();
            out_targets.push((i + 1) % n);
            out_targets.push((i + n - 1) % n);
        }
        out_offsets[n] = out_targets.len();
        GraphView {
            node_count: n,
            index_to_node,
            node_to_index,
            out_offsets: out_offsets.clone(),
            out_targets: out_targets.clone(),
            in_offsets: out_offsets,
            in_sources: out_targets,
            weights: None,
        }
    }

    #[test]
    fn every_procedure_ends_when_told_to_stop() {
        let view = ring_view(16);
        let series = vec![vec![1.0; 8]; 16];
        assert_eq!(gsp_filter_until(&view, &series, &GspFilterConfig::default(), &|| true), None);
        assert_eq!(gsp_anomalies_until(&view, &series, &GspAnomalyConfig::default(), &|| true), None);
        assert!(gsp_conformal_forecast_until(&view, &series, &GspConformalConfig::default(), &|| true).is_none());
    }

    #[test]
    fn chebyshev_filter_imputes_missing_and_suppresses_heavy_tail_spike() {
        let view = ring_view(16);
        // Smooth spatial cosine wave around 50.0, with node 4 missing (`NaN`) and node 10 hit by a +5000 spike!
        let mut series: Vec<Vec<f64>> = (0..16)
            .map(|i| {
                let base = 50.0 + 5.0 * ((i as f64) * 2.0 * std::f64::consts::PI / 16.0).cos();
                vec![base, base + 0.5, base + 1.0]
            })
            .collect();
        series[4] = vec![f64::NAN, f64::NAN, f64::NAN];
        series[10][2] = 5_000.0;

        let filtered = gsp_filter(&view, &series, &GspFilterConfig::default());
        assert!(filtered[4].filtered_last.is_finite());
        assert!(
            (filtered[4].filtered_last - 51.0).abs() < 8.0,
            "missing node 4 imputed from neighbors, got {}",
            filtered[4].filtered_last
        );
        assert!(
            filtered[10].filtered_last < 100.0,
            "5000.0 Cauchy spike suppressed by Huber + Chebyshev low-pass, got {}",
            filtered[10].filtered_last
        );
    }
}

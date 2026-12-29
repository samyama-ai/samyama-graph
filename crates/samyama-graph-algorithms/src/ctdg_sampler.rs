//! Zero-Leakage Continuous-Time Dynamic Graph (CTDG) Neighbor Sampler,
//! Point-in-Time Feature Materializer, and Temporal Purge/Embargo Split Auditor
//! (`ML-02` / `ML-05` / `ML-07` / `ML-08` / `ML-13`, Issue #2656).
//!
//! Designed for temporal graph neural networks (`TGN`, `TGAT`, `GraphMixer`,
//! `CTDG-SSM` / `CTT-HiPPO`) that require strict causal past-cone sampling:
//! - Every sampled hop-1 interaction satisfies `t_edge < t_query`.
//! - Under `strict_hop_causality = true` (the default), every hop-(h+1) interaction
//!   expanded from a hop-h edge at `t_parent` satisfies `t_edge < t_parent < t_query`,
//!   eliminating transitive multi-hop lookahead leakage.
//! - Deterministic `SplitMix64` PRNG (`ML-08`) guarantees bit-identical minibatches
//!   across OSes, CPU architectures, and dependency upgrades for fixed `(graph, query, seed)`.

use std::collections::HashMap;

/// Traversal direction for CTDG temporal neighbor sampling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CtdgDirection {
    Out,
    In,
    Both,
}

impl CtdgDirection {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "out" | "outgoing" => Ok(Self::Out),
            "in" | "incoming" => Ok(Self::In),
            "both" | "undirected" | "any" => Ok(Self::Both),
            other => Err(format!(
                "unknown CTDG direction {other:?}; expected 'out', 'in', or 'both'"
            )),
        }
    }
}

/// Temporal neighbor sampling distribution over the causal past cone `{e : t_e < t_cutoff}`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CtdgSamplingStrategy {
    /// Deterministic recency: selects up to `k` interactions with largest `t_e < t_cutoff`.
    MostRecentK,
    /// Uniform random sample without replacement over `{e : t_e < t_cutoff}`.
    UniformPast,
    /// Exponential recency-weighted sample without replacement proportional to
    /// `exp(-lambda * (t_cutoff - t_e) / 1000.0)` (`lambda` in `1/sec`), computed
    /// in log-space via Efraimidis-Spirakis exponential keys so large time deltas never underflow.
    ExpTimeDecay { lambda_per_sec: f64 },
}

impl CtdgSamplingStrategy {
    pub fn parse(raw: &str, lambda_per_sec: f64) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "most_recent_k" | "most_recent" | "recent" | "recency" => Ok(Self::MostRecentK),
            "uniform_past" | "uniform" => Ok(Self::UniformPast),
            "exp_time_decay" | "exp_decay" | "exponential" => {
                if !lambda_per_sec.is_finite() || lambda_per_sec <= 0.0 {
                    return Err(format!(
                        "`exp_time_decay` requires finite positive `lambda`, got {lambda_per_sec}"
                    ));
                }
                Ok(Self::ExpTimeDecay { lambda_per_sec })
            }
            other => Err(format!(
                "unknown CTDG strategy {other:?}; expected 'most_recent_k', 'uniform_past', or 'exp_time_decay'"
            )),
        }
    }
}

/// Fixed portable SplitMix64 generator (`ML-08` bit-exact reproducibility).
#[derive(Clone, Debug)]
struct PortableSplitMix64(u64);

impl PortableSplitMix64 {
    #[inline]
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform `(0, 1)` strictly positive `f64` for log-domain Efraimidis-Spirakis keys.
    #[inline]
    fn next_open_unit_f64(&mut self) -> f64 {
        let bits = (self.next_u64() >> 11) | 1;
        (bits as f64) * (1.0 / ((1u64 << 53) as f64))
    }
}

/// Input temporal interaction edge.
#[derive(Debug, Clone)]
pub struct CtdgInputEdge {
    pub edge_id: u64,
    pub src: u64,
    pub dst: u64,
    pub timestamp_ms: i64,
    pub features: Vec<f64>,
}

/// Historical interval-scoped node feature vector `[valid_from_ms, valid_to_ms)`.
#[derive(Debug, Clone)]
pub struct TemporalNodeFeatureSnapshot {
    pub node_id: u64,
    pub valid_from_ms: i64,
    /// Exclusive upper bound (`i64::MAX` for currently active assertions).
    pub valid_to_ms: i64,
    pub features: Vec<f64>,
}

/// Scalar telemetry sample `(timestamp_ms, value)` for windowed `[t_query - W, t_query)`
/// point-in-time aggregations (`avg`, `max`, `slope`).
#[derive(Debug, Clone, Copy)]
pub struct TemporalSignalPoint {
    pub timestamp_ms: i64,
    pub value: f64,
}

#[derive(Debug, Clone, Copy)]
struct AdjEntry {
    neighbor_idx: usize,
    edge_id: u64,
    timestamp_ms: i64,
    edge_pos: usize,
    is_outgoing: bool,
}

/// Time-sorted CSR index for `O(log deg(u))` causal past-cone binary search.
#[derive(Debug, Clone)]
pub struct CtdgGraph {
    pub nodes: Vec<u64>,
    pub node_to_idx: HashMap<u64, usize>,
    pub edges: Vec<CtdgInputEdge>,
    out_offsets: Vec<usize>,
    out_entries: Vec<AdjEntry>,
    in_offsets: Vec<usize>,
    in_entries: Vec<AdjEntry>,
    both_offsets: Vec<usize>,
    both_entries: Vec<AdjEntry>,
    /// Per-node snapshots sorted by `valid_from_ms`.
    node_snapshots: Vec<Vec<TemporalNodeFeatureSnapshot>>,
    /// Per-node scalar telemetry sorted by `timestamp_ms`.
    node_signals: Vec<Vec<TemporalSignalPoint>>,
    pub node_feature_dim: usize,
    pub edge_feature_dim: usize,
}

impl CtdgGraph {
    pub fn build(
        nodes_hint: &[u64],
        edges: Vec<CtdgInputEdge>,
        snapshots: Vec<TemporalNodeFeatureSnapshot>,
        signals: HashMap<u64, Vec<TemporalSignalPoint>>,
    ) -> Self {
        let mut nodes: Vec<u64> = nodes_hint.to_vec();
        for e in &edges {
            nodes.push(e.src);
            nodes.push(e.dst);
        }
        for s in &snapshots {
            nodes.push(s.node_id);
        }
        for &nid in signals.keys() {
            nodes.push(nid);
        }
        nodes.sort_unstable();
        nodes.dedup();

        let mut node_to_idx = HashMap::with_capacity(nodes.len());
        for (i, &nid) in nodes.iter().enumerate() {
            node_to_idx.insert(nid, i);
        }

        let n = nodes.len();
        let edge_feature_dim = edges.iter().map(|e| e.features.len()).max().unwrap_or(0);
        let node_feature_dim = snapshots
            .iter()
            .map(|s| s.features.len())
            .max()
            .unwrap_or(0);

        let mut out_adj: Vec<Vec<AdjEntry>> = vec![Vec::new(); n];
        let mut in_adj: Vec<Vec<AdjEntry>> = vec![Vec::new(); n];
        let mut both_adj: Vec<Vec<AdjEntry>> = vec![Vec::new(); n];

        for (epos, e) in edges.iter().enumerate() {
            let u = node_to_idx[&e.src];
            let v = node_to_idx[&e.dst];
            let out_e = AdjEntry {
                neighbor_idx: v,
                edge_id: e.edge_id,
                timestamp_ms: e.timestamp_ms,
                edge_pos: epos,
                is_outgoing: true,
            };
            let in_e = AdjEntry {
                neighbor_idx: u,
                edge_id: e.edge_id,
                timestamp_ms: e.timestamp_ms,
                edge_pos: epos,
                is_outgoing: false,
            };
            out_adj[u].push(out_e);
            in_adj[v].push(in_e);
            both_adj[u].push(out_e);
            if u != v {
                both_adj[v].push(in_e);
            }
        }

        let flatten = |mut buckets: Vec<Vec<AdjEntry>>| -> (Vec<usize>, Vec<AdjEntry>) {
            let total: usize = buckets.iter().map(Vec::len).sum();
            let mut offsets = Vec::with_capacity(buckets.len() + 1);
            let mut flat = Vec::with_capacity(total);
            offsets.push(0);
            for b in &mut buckets {
                b.sort_unstable_by(|a, c| {
                    a.timestamp_ms
                        .cmp(&c.timestamp_ms)
                        .then_with(|| a.edge_id.cmp(&c.edge_id))
                        .then_with(|| a.neighbor_idx.cmp(&c.neighbor_idx))
                });
                flat.extend_from_slice(b);
                offsets.push(flat.len());
            }
            (offsets, flat)
        };

        let (out_offsets, out_entries) = flatten(out_adj);
        let (in_offsets, in_entries) = flatten(in_adj);
        let (both_offsets, both_entries) = flatten(both_adj);

        let mut node_snapshots = vec![Vec::new(); n];
        for snap in snapshots {
            if let Some(&idx) = node_to_idx.get(&snap.node_id) {
                node_snapshots[idx].push(snap);
            }
        }
        for bucket in &mut node_snapshots {
            bucket.sort_by(|a, b| a.valid_from_ms.cmp(&b.valid_from_ms));
        }

        let mut node_signals = vec![Vec::new(); n];
        for (nid, mut pts) in signals {
            if let Some(&idx) = node_to_idx.get(&nid) {
                pts.sort_by(|a, b| a.timestamp_ms.cmp(&b.timestamp_ms));
                node_signals[idx] = pts;
            }
        }

        Self {
            nodes,
            node_to_idx,
            edges,
            out_offsets,
            out_entries,
            in_offsets,
            in_entries,
            both_offsets,
            both_entries,
            node_snapshots,
            node_signals,
            node_feature_dim,
            edge_feature_dim,
        }
    }

    #[inline]
    fn adj_slice(&self, u_idx: usize, dir: CtdgDirection) -> &[AdjEntry] {
        match dir {
            CtdgDirection::Out => &self.out_entries[self.out_offsets[u_idx]..self.out_offsets[u_idx + 1]],
            CtdgDirection::In => &self.in_entries[self.in_offsets[u_idx]..self.in_offsets[u_idx + 1]],
            CtdgDirection::Both => {
                &self.both_entries[self.both_offsets[u_idx]..self.both_offsets[u_idx + 1]]
            }
        }
    }

    /// Point-in-time feature vector for `u_idx` strictly valid before/at `as_of_ms`,
    /// optionally concatenated with `[avg, max, slope]` over `[as_of_ms - W, as_of_ms)`
    /// (`t < as_of_ms`, guaranteed zero lookahead, `ML-07`).
    pub fn materialize_pit_features(
        &self,
        u_idx: usize,
        as_of_ms: i64,
        signal_window_ms: Option<i64>,
    ) -> Vec<f64> {
        let mut out = vec![0.0; self.node_feature_dim];
        let snaps = &self.node_snapshots[u_idx];
        if !snaps.is_empty() {
            // Binary-search latest snapshot whose `valid_from_ms < as_of_ms` (or `<= as_of_ms`
            // only if `valid_from_ms < as_of_ms` is strict causal or point-in-time valid).
            // To guarantee zero same-tick label lookahead in CTDG event streams, only
            // snapshots with `valid_from_ms < as_of_ms && as_of_ms <= valid_to_ms` (or
            // `valid_from_ms == i64::MIN` static attributes) are visible!
            let upper = snaps.partition_point(|s| s.valid_from_ms < as_of_ms);
            for idx in (0..upper).rev() {
                let s = &snaps[idx];
                if as_of_ms <= s.valid_to_ms {
                    for (j, &v) in s.features.iter().enumerate() {
                        if j < out.len() {
                            out[j] = v;
                        }
                    }
                    break;
                }
            }
        }

        if let Some(win_ms) = signal_window_ms {
            let pts = &self.node_signals[u_idx];
            let lo_ms = as_of_ms.saturating_sub(win_ms.max(1));
            let hi_idx = pts.partition_point(|p| p.timestamp_ms < as_of_ms);
            let lo_idx = pts[..hi_idx].partition_point(|p| p.timestamp_ms < lo_ms);
            let window = &pts[lo_idx..hi_idx];
            if window.is_empty() {
                out.extend_from_slice(&[0.0, 0.0, 0.0]);
            } else {
                let cnt = window.len() as f64;
                let mut sum = 0.0;
                let mut max_v = f64::NEG_INFINITY;
                let t0 = window[0].timestamp_ms as f64;
                let mut sum_t = 0.0;
                let mut sum_tt = 0.0;
                let mut sum_tv = 0.0;
                for p in window {
                    let dt_sec = (p.timestamp_ms as f64 - t0) / 1_000.0;
                    sum += p.value;
                    if p.value > max_v {
                        max_v = p.value;
                    }
                    sum_t += dt_sec;
                    sum_tt += dt_sec * dt_sec;
                    sum_tv += dt_sec * p.value;
                }
                let avg = sum / cnt;
                let denom = cnt * sum_tt - sum_t * sum_t;
                let slope = if window.len() >= 2 && denom.abs() > 1e-12 {
                    (cnt * sum_tv - sum_t * sum) / denom
                } else {
                    0.0
                };
                out.extend_from_slice(&[avg, max_v, slope]);
            }
        }

        out
    }
}

/// Configuration for [`sample_ctdg_past_cone`].
#[derive(Debug, Clone)]
pub struct CtdgSampleConfig {
    /// Per-hop neighbor fanout `[k_1, k_2, ...]`.
    pub fanouts: Vec<usize>,
    pub direction: CtdgDirection,
    pub strategy: CtdgSamplingStrategy,
    /// If `true` (default), hop `h+1` edges must satisfy `t_{h+1} < t_h < t_query`.
    /// If `false`, all hops satisfy `t_e < t_query`.
    pub strict_hop_causality: bool,
    /// Optional lookback window `W` (ms) for point-in-time signal features `[t_query - W, t_query)`.
    pub signal_window_ms: Option<i64>,
    /// Seeds per minibatch (`>= 1`).
    pub batch_size: usize,
    /// Deterministic PRNG seed (`ML-08`).
    pub seed: u64,
}

impl Default for CtdgSampleConfig {
    fn default() -> Self {
        Self {
            fanouts: vec![10, 5],
            direction: CtdgDirection::Both,
            strategy: CtdgSamplingStrategy::MostRecentK,
            strict_hop_causality: true,
            signal_window_ms: None,
            batch_size: 256,
            seed: 42,
        }
    }
}

/// One time-causal sampled interaction row ready for Arrow `RecordBatch` streaming.
#[derive(Debug, Clone, PartialEq)]
pub struct CtdgSampledEdge {
    pub batch_idx: usize,
    pub seed_index: usize,
    pub seed_node: u64,
    pub t_query_ms: i64,
    pub hop: usize,
    pub src: u64,
    pub dst: u64,
    pub edge_id: u64,
    pub t_edge_ms: i64,
    /// Strictly positive `t_query_ms - t_edge_ms > 0`.
    pub delta_t_query_ms: i64,
    /// Strictly positive `t_parent_ms - t_edge_ms > 0` (`t_parent_ms = t_query_ms` at hop 1).
    pub delta_t_parent_ms: i64,
    pub src_features: Vec<f64>,
    pub dst_features: Vec<f64>,
    pub edge_features: Vec<f64>,
}

/// Sampled CTDG output containing both tabular Arrow-ready rows and compact per-batch local CSR.
#[derive(Debug, Clone)]
pub struct CtdgSampleOutput {
    pub rows: Vec<CtdgSampledEdge>,
    /// Local node IDs in the union subgraph of all sampled interactions.
    pub local_nodes: Vec<u64>,
    /// Local CSR `row_ptr` over `0..local_nodes.len()`.
    pub local_row_ptr: Vec<usize>,
    /// Local CSR target indices into `local_nodes`.
    pub local_col_idx: Vec<usize>,
    /// Corresponding edge timestamps aligned with `local_col_idx`.
    pub local_edge_timestamps_ms: Vec<i64>,
}

/// Sample time-causal $k$-hop past-cone neighborhoods for a list of `(seed_node, t_query_ms)` events.
///
/// Seeds that are not in `graph` contribute no rows.
pub fn sample_ctdg_past_cone(
    graph: &CtdgGraph,
    seeds: &[(u64, i64)],
    config: &CtdgSampleConfig,
) -> CtdgSampleOutput {
    match sample_ctdg_past_cone_until(graph, seeds, config, &|_| false) {
        Some(out) => out,
        None => unreachable!("nothing asked it to stop"),
    }
}

/// [`sample_ctdg_past_cone`], telling `should_stop` how many rows it holds before each node it
/// expands, and returning `None` once that says yes.
pub fn sample_ctdg_past_cone_until(
    graph: &CtdgGraph,
    seeds: &[(u64, i64)],
    config: &CtdgSampleConfig,
    should_stop: &dyn Fn(usize) -> bool,
) -> Option<CtdgSampleOutput> {
    let batch_size = config.batch_size.max(1);
    let mut rng = PortableSplitMix64(config.seed);
    let mut rows = Vec::new();
    let mut pit_cache: HashMap<(usize, i64), Vec<f64>> = HashMap::new();

    for (seed_idx, &(seed_nid, t_query_ms)) in seeds.iter().enumerate() {
        let Some(&seed_u) = graph.node_to_idx.get(&seed_nid) else {
            continue;
        };
        let batch_idx = seed_idx / batch_size;

        // Frontier holds `(u_idx, t_cutoff_ms)` pairs at the current hop.
        let mut frontier: Vec<(usize, i64)> = vec![(seed_u, t_query_ms)];
        // The latest cutoff each node was expanded at. A node reached again by a later
        // interaction has more history to offer; by an earlier one, nothing new.
        let mut expanded_at: HashMap<usize, i64> = HashMap::new();

        for (hop_zero, &fanout) in config.fanouts.iter().enumerate() {
            if fanout == 0 || frontier.is_empty() {
                break;
            }
            let hop = hop_zero + 1;
            let mut next_frontier: Vec<(usize, i64)> = Vec::new();

            // Latest first, so a node met by several interactions is expanded at the last of them.
            frontier.sort_by_key(|&(_, t)| std::cmp::Reverse(t));
            for &(u_idx, t_parent_ms) in &frontier {
                if should_stop(rows.len()) {
                    return None;
                }
                let t_cutoff = if config.strict_hop_causality {
                    t_parent_ms
                } else {
                    t_query_ms
                };

                match expanded_at.get(&u_idx) {
                    Some(&earlier) if earlier >= t_cutoff => continue,
                    _ => expanded_at.insert(u_idx, t_cutoff),
                };

                let adj = graph.adj_slice(u_idx, config.direction);
                // Binary-search strict causal past cone `t_edge < t_cutoff` in O(log deg(u))!
                let upper = adj.partition_point(|e| e.timestamp_ms < t_cutoff);
                if upper == 0 {
                    continue;
                }
                let past = &adj[..upper];
                let picked_indices: Vec<usize> = if past.len() <= fanout {
                    (0..past.len()).collect()
                } else {
                    match config.strategy {
                        CtdgSamplingStrategy::MostRecentK => {
                            (past.len() - fanout..past.len()).collect()
                        }
                        CtdgSamplingStrategy::UniformPast => {
                            // Partial Fisher-Yates without replacement over `0..past.len()`,
                            // then sorted ascending by index so output row ordering is canonical.
                            let m = past.len();
                            let mut pool: Vec<usize> = (0..m).collect();
                            for i in 0..fanout {
                                let j = i + (rng.next_u64() as usize % (m - i));
                                pool.swap(i, j);
                            }
                            pool.truncate(fanout);
                            pool.sort_unstable();
                            pool
                        }
                        CtdgSamplingStrategy::ExpTimeDecay { lambda_per_sec } => {
                            // Log-domain Efraimidis-Spirakis exponential-key sampling without replacement:
                            // key_i = ln(U_i) - lambda * (t_cutoff - t_i) / 1000.0
                            let mut keyed: Vec<(f64, usize)> = Vec::with_capacity(past.len());
                            for (idx, entry) in past.iter().enumerate() {
                                let dt_sec = (t_cutoff.saturating_sub(entry.timestamp_ms).max(0) as f64) / 1_000.0;
                                let u = rng.next_open_unit_f64();
                                let log_key = u.ln() - lambda_per_sec * dt_sec;
                                keyed.push((log_key, idx));
                            }
                            keyed.sort_by(|a, b| {
                                b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1))
                            });
                            let mut chosen: Vec<usize> =
                                keyed.into_iter().take(fanout).map(|(_, idx)| idx).collect();
                            chosen.sort_unstable();
                            chosen
                        }
                    }
                };

                for idx in picked_indices {
                    let entry = past[idx];
                    let raw_edge = &graph.edges[entry.edge_pos];
                    let (src_idx, dst_idx) = if entry.is_outgoing {
                        (u_idx, entry.neighbor_idx)
                    } else {
                        (entry.neighbor_idx, u_idx)
                    };
                    // Point-in-time node features strictly at `t_query_ms` (`ML-07` zero lookahead!)
                    let src_feat = pit_cache
                        .entry((src_idx, t_query_ms))
                        .or_insert_with(|| {
                            graph.materialize_pit_features(
                                src_idx,
                                t_query_ms,
                                config.signal_window_ms,
                            )
                        })
                        .clone();
                    let dst_feat = pit_cache
                        .entry((dst_idx, t_query_ms))
                        .or_insert_with(|| {
                            graph.materialize_pit_features(
                                dst_idx,
                                t_query_ms,
                                config.signal_window_ms,
                            )
                        })
                        .clone();
                    let mut edge_feat = raw_edge.features.clone();
                    if edge_feat.len() < graph.edge_feature_dim {
                        edge_feat.resize(graph.edge_feature_dim, 0.0);
                    }

                    rows.push(CtdgSampledEdge {
                        batch_idx,
                        seed_index: seed_idx,
                        seed_node: seed_nid,
                        t_query_ms,
                        hop,
                        src: graph.nodes[src_idx],
                        dst: graph.nodes[dst_idx],
                        edge_id: entry.edge_id,
                        t_edge_ms: entry.timestamp_ms,
                        delta_t_query_ms: t_query_ms.saturating_sub(entry.timestamp_ms),
                        delta_t_parent_ms: t_parent_ms.saturating_sub(entry.timestamp_ms),
                        src_features: src_feat,
                        dst_features: dst_feat,
                        edge_features: edge_feat,
                    });

                    next_frontier.push((entry.neighbor_idx, entry.timestamp_ms));
                }
            }

            frontier = next_frontier;
        }
    }

    // Build compact local minibatch CSR over the union of touched nodes
    let mut local_nodes: Vec<u64> = Vec::with_capacity(rows.len() * 2);
    for r in &rows {
        local_nodes.push(r.src);
        local_nodes.push(r.dst);
    }
    local_nodes.sort_unstable();
    local_nodes.dedup();
    let mut local_map = HashMap::with_capacity(local_nodes.len());
    for (i, &nid) in local_nodes.iter().enumerate() {
        local_map.insert(nid, i);
    }
    let mut local_buckets: Vec<Vec<(usize, i64)>> = vec![Vec::new(); local_nodes.len()];
    for r in &rows {
        let lu = local_map[&r.src];
        let lv = local_map[&r.dst];
        local_buckets[lu].push((lv, r.t_edge_ms));
    }
    let mut local_row_ptr = Vec::with_capacity(local_nodes.len() + 1);
    let mut local_col_idx = Vec::with_capacity(rows.len());
    let mut local_edge_timestamps_ms = Vec::with_capacity(rows.len());
    local_row_ptr.push(0);
    for b in local_buckets {
        for (lv, ts) in b {
            local_col_idx.push(lv);
            local_edge_timestamps_ms.push(ts);
        }
        local_row_ptr.push(local_col_idx.len());
    }

    Some(CtdgSampleOutput {
        rows,
        local_nodes,
        local_row_ptr,
        local_col_idx,
        local_edge_timestamps_ms,
    })
}

// ============================================================================
// Automated Temporal Purge/Embargo Split & Zero-Leakage Auditor (`ML-05`)
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemporalSplitBucket {
    Train,
    Val,
    Test,
    PurgedEmbargo,
}

impl TemporalSplitBucket {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Train => "train",
            Self::Val => "val",
            Self::Test => "test",
            Self::PurgedEmbargo => "purged",
        }
    }
}

#[derive(Debug, Clone)]
pub struct TemporalSplitConfig {
    pub train_ratio: f64,
    pub val_ratio: f64,
    /// Label horizon / lookahead purge buffer at split cutoffs (ms).
    pub purge_ms: i64,
    /// Additional embargo gap between train->val and val->test (ms) so feature
    /// rolling windows `[t - window_ms, t)` on `val`/`test` never overlap prior split targets.
    pub embargo_ms: i64,
    /// Feature rolling window `W` (ms) checked by the leakage verifier.
    pub feature_window_ms: i64,
}

impl Default for TemporalSplitConfig {
    fn default() -> Self {
        Self {
            train_ratio: 0.70,
            val_ratio: 0.15,
            purge_ms: 0,
            embargo_ms: 0,
            feature_window_ms: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemporalSplitAuditReport {
    pub passed: bool,
    pub train_count: usize,
    pub val_count: usize,
    pub test_count: usize,
    pub purged_count: usize,
    pub train_max_ms: Option<i64>,
    pub val_min_ms: Option<i64>,
    pub val_max_ms: Option<i64>,
    pub test_min_ms: Option<i64>,
    pub future_edge_leaks: usize,
    pub causal_chain_inversions: usize,
    pub boundary_leaks: usize,
    pub window_overlap_leaks: usize,
}

/// Chronologically partition timestamped events `(event_id, timestamp_ms)` into
/// `Train`, `Val`, `Test`, and `PurgedEmbargo` so equal timestamps never straddle a
/// cutoff AND `[t_cut, t_cut + purge_ms + embargo_ms)` is quarantined (`ML-05`).
pub fn generate_temporal_purge_split(
    events: &[(u64, i64)],
    cfg: &TemporalSplitConfig,
) -> Vec<(u64, i64, TemporalSplitBucket)> {
    if events.is_empty() {
        return Vec::new();
    }
    let mut sorted = events.to_vec();
    sorted.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    let n = sorted.len();

    let train_idx = ((cfg.train_ratio.clamp(0.05, 0.90) * n as f64).floor() as usize)
        .clamp(0, n.saturating_sub(1));
    let val_end_ratio = (cfg.train_ratio + cfg.val_ratio).clamp(0.05, 0.98);
    let val_idx = ((val_end_ratio * n as f64).floor() as usize).clamp(train_idx, n.saturating_sub(1));

    let t_train_cut = sorted[train_idx].1;
    let gap = cfg.purge_ms.max(0).saturating_add(cfg.embargo_ms.max(0));
    let t_val_start = t_train_cut.saturating_add(gap).max(t_train_cut.saturating_add(1));

    // Ensure `t_val_cut` sits at or after `t_val_start` when validation is enabled
    let has_val = cfg.val_ratio > 1e-9;
    let t_val_cut = if has_val {
        sorted[val_idx].1.max(t_val_start)
    } else {
        t_train_cut
    };
    let t_test_start = if has_val {
        t_val_cut.saturating_add(gap).max(t_val_cut.saturating_add(1))
    } else {
        t_val_start
    };

    let mut out = Vec::with_capacity(n);
    for (id, ts) in sorted {
        let bucket = if ts <= t_train_cut {
            TemporalSplitBucket::Train
        } else if ts < t_val_start {
            TemporalSplitBucket::PurgedEmbargo
        } else if has_val && ts <= t_val_cut {
            TemporalSplitBucket::Val
        } else if has_val && ts < t_test_start {
            TemporalSplitBucket::PurgedEmbargo
        } else {
            TemporalSplitBucket::Test
        };
        out.push((id, ts, bucket));
    }
    out
}

/// Independent zero-leakage auditor (`ML-05`) verifying BOTH:
/// 1. Split boundary & rolling-window purge/embargo separation across `(id, ts, bucket)`.
/// 2. Sampled CTDG minibatches (`sampled_rows`): zero future edges (`t_edge >= t_query`)
///    and zero causal-chain inversions (`delta_t_parent_ms <= 0` when `strict_hop_causality`).
///
/// Neither part looks at feature values: whether a feature was known at `t_query` is decided by
/// the snapshots the graph was built from.
pub fn audit_temporal_split_and_samples(
    assignments: &[(u64, i64, TemporalSplitBucket)],
    sampled_rows: &[CtdgSampledEdge],
    cfg: &TemporalSplitConfig,
    strict_hop_causality: bool,
) -> TemporalSplitAuditReport {
    let mut train_count = 0usize;
    let mut val_count = 0usize;
    let mut test_count = 0usize;
    let mut purged_count = 0usize;

    let mut train_max: Option<i64> = None;
    let mut val_min: Option<i64> = None;
    let mut val_max: Option<i64> = None;
    let mut test_min: Option<i64> = None;

    for &(_, ts, b) in assignments {
        match b {
            TemporalSplitBucket::Train => {
                train_count += 1;
                train_max = Some(train_max.map_or(ts, |m| m.max(ts)));
            }
            TemporalSplitBucket::Val => {
                val_count += 1;
                val_min = Some(val_min.map_or(ts, |m| m.min(ts)));
                val_max = Some(val_max.map_or(ts, |m| m.max(ts)));
            }
            TemporalSplitBucket::Test => {
                test_count += 1;
                test_min = Some(test_min.map_or(ts, |m| m.min(ts)));
            }
            TemporalSplitBucket::PurgedEmbargo => {
                purged_count += 1;
            }
        }
    }

    let mut boundary_leaks = 0usize;
    let mut window_overlap_leaks = 0usize;
    let min_gap = cfg
        .purge_ms
        .max(0)
        .saturating_add(cfg.embargo_ms.max(0))
        .max(cfg.feature_window_ms.max(0));

    for &(_, ts, b) in assignments {
        match b {
            TemporalSplitBucket::Val => {
                if let Some(tmax) = train_max {
                    if ts <= tmax {
                        boundary_leaks += 1;
                    } else if min_gap > 0 && ts.saturating_sub(tmax) < min_gap {
                        window_overlap_leaks += 1;
                    }
                }
            }
            TemporalSplitBucket::Test => {
                if let Some(tmax) = train_max {
                    if ts <= tmax {
                        boundary_leaks += 1;
                    } else if min_gap > 0 && ts.saturating_sub(tmax) < min_gap {
                        window_overlap_leaks += 1;
                    }
                }
                if let Some(vmax) = val_max {
                    if ts <= vmax {
                        boundary_leaks += 1;
                    } else if min_gap > 0 && ts.saturating_sub(vmax) < min_gap {
                        window_overlap_leaks += 1;
                    }
                }
            }
            _ => {}
        }
    }

    let mut future_edge_leaks = 0usize;
    let mut causal_chain_inversions = 0usize;
    for r in sampled_rows {
        if r.t_edge_ms >= r.t_query_ms || r.delta_t_query_ms <= 0 {
            future_edge_leaks += 1;
        }
        if strict_hop_causality && r.delta_t_parent_ms <= 0 {
            causal_chain_inversions += 1;
        }
    }

    let passed = future_edge_leaks == 0
        && causal_chain_inversions == 0
        && boundary_leaks == 0
        && window_overlap_leaks == 0;

    TemporalSplitAuditReport {
        passed,
        train_count,
        val_count,
        test_count,
        purged_count,
        train_max_ms: train_max,
        val_min_ms: val_min,
        val_max_ms: val_max,
        test_min_ms: test_min,
        future_edge_leaks,
        causal_chain_inversions,
        boundary_leaks,
        window_overlap_leaks,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(edge_id: u64, src: u64, dst: u64, timestamp_ms: i64) -> CtdgInputEdge {
        CtdgInputEdge { edge_id, src, dst, timestamp_ms, features: Vec::new() }
    }

    fn sampled(edges: Vec<CtdgInputEdge>, fanouts: Vec<usize>, seed: (u64, i64)) -> Vec<(usize, u64)> {
        let graph = CtdgGraph::build(&[], edges, Vec::new(), HashMap::new());
        let config = CtdgSampleConfig { fanouts, ..Default::default() };
        let out = sample_ctdg_past_cone(&graph, &[seed], &config);
        out.rows.iter().map(|r| (r.hop, r.edge_id)).collect()
    }

    /// 1 and 2 met at 100 and again at 900; what 2 did at 850 is history by then.
    #[test]
    fn a_node_met_twice_is_expanded_at_the_later_meeting() {
        let edges = vec![event(1, 1, 2, 100), event(2, 1, 2, 900), event(3, 2, 3, 850)];
        assert!(sampled(edges, vec![4, 4], (1, 1_000)).contains(&(2, 3)));
    }

    /// 2 is first expanded at hop 2, at 100, and met again at hop 2 through 3 at 850.
    #[test]
    fn a_node_met_later_at_a_deeper_hop_is_expanded_again() {
        let edges = vec![event(1, 1, 2, 100), event(2, 1, 3, 900), event(3, 3, 2, 850), event(4, 2, 4, 800)];
        assert!(sampled(edges, vec![4, 4, 4], (1, 1_000)).contains(&(3, 4)));
    }

    #[test]
    fn times_at_the_ends_of_the_range_do_not_overflow() {
        assert_eq!(sampled(vec![event(1, 1, 2, i64::MIN)], vec![4], (1, i64::MAX)), [(1, 1)]);
        let config = TemporalSplitConfig { feature_window_ms: 1, ..Default::default() };
        let split = generate_temporal_purge_split(&[(1, i64::MIN), (2, i64::MAX)], &config);
        assert_eq!(split.len(), 2);
        let ends = [(1, i64::MIN, TemporalSplitBucket::Train), (2, i64::MAX, TemporalSplitBucket::Test)];
        assert!(audit_temporal_split_and_samples(&ends, &[], &config, true).passed);
    }

    #[test]
    fn sampling_ends_when_told_to_stop() {
        let edges = (0..100).map(|i| event(i, i, i + 1, 100 - i as i64)).collect();
        let graph = CtdgGraph::build(&[], edges, Vec::new(), HashMap::new());
        let config = CtdgSampleConfig { fanouts: vec![2; 50], ..Default::default() };
        let out = sample_ctdg_past_cone_until(&graph, &[(0, 1_000)], &config, &|rows| rows >= 10);
        assert!(out.is_none());
    }

    #[test]
    fn past_cone_enforces_strict_multi_hop_causality_and_deterministic_seeds() {
        // Node 1 -> Node 2 at t=100; Node 2 -> Node 3 at t=150 (AFTER 100, BEFORE t_query=200!)
        // and Node 2 -> Node 4 at t=80 (BEFORE 100!).
        // Under `strict_hop_causality = true`, querying seed (1, t_query=200) at 2 hops MUST
        // include (2 -> 4 @ 80) and MUST EXCLUDE (2 -> 3 @ 150) because 150 >= 100!
        // Also Node 1 -> Node 5 at t=200 and t=250 MUST BE EXCLUDED (`t_edge >= t_query`).
        let edges = vec![
            CtdgInputEdge {
                edge_id: 10,
                src: 1,
                dst: 2,
                timestamp_ms: 100,
                features: vec![1.0],
            },
            CtdgInputEdge {
                edge_id: 11,
                src: 2,
                dst: 3,
                timestamp_ms: 150,
                features: vec![2.0],
            },
            CtdgInputEdge {
                edge_id: 12,
                src: 2,
                dst: 4,
                timestamp_ms: 80,
                features: vec![3.0],
            },
            CtdgInputEdge {
                edge_id: 13,
                src: 1,
                dst: 5,
                timestamp_ms: 200,
                features: vec![4.0],
            },
            CtdgInputEdge {
                edge_id: 14,
                src: 1,
                dst: 6,
                timestamp_ms: 250,
                features: vec![5.0],
            },
        ];
        // Node 1 feature snapshot at t=50 ([10.0]) superseded at t=220 ([999.0] future leak!)
        let snaps = vec![
            TemporalNodeFeatureSnapshot {
                node_id: 1,
                valid_from_ms: 50,
                valid_to_ms: 220,
                features: vec![10.0],
            },
            TemporalNodeFeatureSnapshot {
                node_id: 1,
                valid_from_ms: 220,
                valid_to_ms: i64::MAX,
                features: vec![999.0],
            },
        ];
        let mut sigs = HashMap::new();
        sigs.insert(
            1,
            vec![
                TemporalSignalPoint {
                    timestamp_ms: 120,
                    value: 20.0,
                },
                TemporalSignalPoint {
                    timestamp_ms: 180,
                    value: 40.0,
                },
                // Future point at t=210 MUST NOT leak into t_query=200!
                TemporalSignalPoint {
                    timestamp_ms: 210,
                    value: 5000.0,
                },
            ],
        );

        let g = CtdgGraph::build(&[1, 2, 3, 4, 5, 6], edges, snaps, sigs);
        let cfg = CtdgSampleConfig {
            fanouts: vec![4, 4],
            direction: CtdgDirection::Out,
            strategy: CtdgSamplingStrategy::ExpTimeDecay {
                lambda_per_sec: 0.05,
            },
            strict_hop_causality: true,
            signal_window_ms: Some(100),
            batch_size: 8,
            seed: 20261226,
        };

        let out1 = sample_ctdg_past_cone(&g, &[(1, 200)], &cfg);
        let out2 = sample_ctdg_past_cone(&g, &[(1, 200)], &cfg);
        assert_eq!(out1.rows, out2.rows, "ML-08 bit-identical deterministic seed requirement");

        let eids: Vec<u64> = out1.rows.iter().map(|r| r.edge_id).collect();
        assert_eq!(eids, vec![10, 12]);
        // Verify zero feature lookahead: node 1 feature must be 10.0 (not 999.0),
        // and signal avg/max over [100, 200) must be avg=30.0, max=40.0 (not 5000.0)!
        assert!((out1.rows[0].src_features[0] - 10.0).abs() < 1e-9);
        assert!((out1.rows[0].src_features[1] - 30.0).abs() < 1e-9);
        assert!((out1.rows[0].src_features[2] - 40.0).abs() < 1e-9);

        let split_cfg = TemporalSplitConfig {
            train_ratio: 0.6,
            val_ratio: 0.2,
            purge_ms: 10,
            embargo_ms: 10,
            feature_window_ms: 20,
        };
        let events: Vec<(u64, i64)> = (0..100).map(|i| (i, (i as i64) * 10)).collect();
        let split = generate_temporal_purge_split(&events, &split_cfg);
        let audit = audit_temporal_split_and_samples(&split, &out1.rows, &split_cfg, true);
        assert!(audit.passed, "audit failed: {audit:?}");
        assert!(audit.purged_count > 0);
    }
}

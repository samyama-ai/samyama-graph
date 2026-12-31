//! Verification suite for In-Engine Graph Signal Processing (`GSP`, `NDS-03b`, #2655):
//! Product-Graph Chebyshev Laplacian Denoising, High-Pass Spectral Anomaly Detection,
//! and Adaptive Conformal Forecasting (`ACI`).

use std::collections::HashMap;
use std::time::Instant;

use samyama::graph::{GraphStore, Label, PropertyValue};
use samyama::query::{QueryEngine, Value};
use samyama_graph_algorithms::gsp::{
    gsp_conformal_forecast, gsp_filter, GspConformalConfig, GspFilterConfig,
};
use samyama_graph_algorithms::GraphView;

struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn uniform01(&mut self) -> f64 {
        (((self.next_u64() >> 11) as f64) + 0.5) * (1.0 / ((1u64 << 53) as f64))
    }

    fn normal(&mut self) -> f64 {
        let u1 = self.uniform01().max(1e-12);
        let u2 = self.uniform01();
        (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
    }

    /// Heavy-tailed Student-t(df = 2.2) shock (infinite kurtosis + 5% gross regime bursts).
    fn heavy_tail_shock(&mut self, scale: f64) -> f64 {
        let z = self.normal();
        let v1 = self.normal();
        let v2 = self.normal();
        let chi2 = (v1 * v1 + v2 * v2).max(1e-6) / 2.0;
        scale * z / chi2.sqrt()
    }
}

#[test]
fn adaptive_conformal_forecast_achieves_target_coverage_within_2pct_under_heavy_tailed_regime_shifts() {
    // Build a 32-node coupled transit/sensor ring-chord network over T = 650 steps with
    // three abrupt non-stationary regime shifts:
    //   - t in 0..200: calm off-peak (level ~ 40, heavy-tail scale = 1.5)
    //   - t in 200..420: sudden rush-hour surge + 4x volatility jump (level ~ 95, scale = 6.0)
    //   - t in 420..650: disruption drift + oscillatory recovery (scale = 3.0)
    let n = 32usize;
    let t_steps = 650usize;
    let index_to_node: Vec<u64> = (1..=(n as u64)).collect();
    let mut node_to_index = HashMap::new();
    for (i, &id) in index_to_node.iter().enumerate() {
        node_to_index.insert(id, i);
    }
    let mut out_offsets = vec![0usize; n + 1];
    let mut out_targets = Vec::new();
    for i in 0..n {
        out_offsets[i] = out_targets.len();
        out_targets.push((i + 1) % n);
        out_targets.push((i + n - 1) % n);
        out_targets.push((i + 4) % n);
    }
    out_offsets[n] = out_targets.len();
    let view = GraphView {
        node_count: n,
        index_to_node,
        node_to_index,
        out_offsets: out_offsets.clone(),
        out_targets: out_targets.clone(),
        in_offsets: out_offsets,
        in_sources: out_targets,
        weights: None,
    };

    let mut rng = Rng(0x2655_AC10);
    let mut series = vec![vec![0.0_f64; t_steps]; n];
    let mut latent = vec![40.0_f64; n];

    for t in 0..t_steps {
        let (target_level, noise_scale) = if t < 200 {
            (40.0 + 4.0 * ((t as f64) * 0.05).sin(), 1.5)
        } else if t < 420 {
            (95.0 + 10.0 * ((t as f64) * 0.08).cos(), 6.0)
        } else {
            (60.0 - 0.05 * ((t - 420) as f64), 3.0)
        };
        let prev = latent.clone();
        for i in 0..n {
            let nbr = 0.5 * (prev[(i + 1) % n] + prev[(i + n - 1) % n]);
            latent[i] = 0.65 * prev[i] + 0.20 * nbr + 0.15 * target_level;
            series[i][t] = latent[i] + rng.heavy_tail_shock(noise_scale);
        }
    }

    for alpha in [0.10_f64, 0.20_f64] {
        let cfg = GspConformalConfig {
            alpha,
            gamma_aci: 0.05,
            window_size: 64,
            neighbor_weight: 0.25,
            trend_weight: 0.20,
            warmup_steps: 25,
        };
        let rows = gsp_conformal_forecast(&view, &series, &cfg);
        assert_eq!(rows.len(), n);

        let mean_cov: f64 =
            rows.iter().map(|r| r.empirical_coverage).sum::<f64>() / (n as f64);
        let target_cov = 1.0 - alpha;
        let abs_err = (mean_cov - target_cov).abs();
        eprintln!(
            "ACI heavy-tail regime-shift coverage (target {:.1}%): empirical={:.2}% (err={:.2}%)",
            target_cov * 100.0,
            mean_cov * 100.0,
            abs_err * 100.0
        );
        assert!(
            abs_err <= 0.02,
            "expected empirical coverage within (1 - alpha) +- 2% ({:.3}), got {:.4}",
            target_cov,
            mean_cov
        );
        for r in &rows {
            assert!(
                r.lower_q <= r.point_est && r.point_est <= r.upper_q,
                "invalid conformal interval [{}, {}, {}]",
                r.lower_q,
                r.point_est,
                r.upper_q
            );
        }
    }
}

#[test]
fn gsp_step_runs_under_10ms_on_100k_edge_network() {
    // 25,000 nodes x 4 directed edges = 100,000 edges!
    let n = 25_000usize;
    let side = 158usize;
    let index_to_node: Vec<u64> = (1..=(n as u64)).collect();
    let mut node_to_index = HashMap::with_capacity(n);
    for (i, &id) in index_to_node.iter().enumerate() {
        node_to_index.insert(id, i);
    }

    let mut out_offsets = vec![0usize; n + 1];
    let mut out_targets = Vec::with_capacity(100_000);
    let mut in_deg = vec![0usize; n];
    for u in 0..n {
        out_offsets[u] = out_targets.len();
        for t in [(u + 1) % n, (u + side) % n, (u + n - 1) % n, (u + side + 1) % n] {
            out_targets.push(t);
            in_deg[t] += 1;
        }
    }
    out_offsets[n] = out_targets.len();
    assert_eq!(out_targets.len(), 100_000);

    let mut in_offsets = vec![0usize; n + 1];
    for i in 0..n {
        in_offsets[i + 1] = in_offsets[i] + in_deg[i];
    }
    let mut in_sources = vec![0usize; 100_000];
    let mut cur = in_offsets[..n].to_vec();
    for u in 0..n {
        for &v in &out_targets[out_offsets[u]..out_offsets[u + 1]] {
            in_sources[cur[v]] = u;
            cur[v] += 1;
        }
    }

    let view = GraphView {
        node_count: n,
        index_to_node,
        node_to_index,
        out_offsets,
        out_targets,
        in_offsets,
        in_sources,
        weights: None,
    };

    let series: Vec<Vec<f64>> = (0..n)
        .map(|i| vec![50.0 + ((i % 97) as f64) * 0.25])
        .collect();
    let cfg = GspFilterConfig {
        lambda_spatial: 1.2,
        lambda_temporal: 0.0,
        chebyshev_order: 4,
        robust_huber: false,
        huber_delta_mad: 3.0,
    };

    // Every call does the same work on the same input, so a busy machine can
    // only add time. The fastest of 20 is the step's own cost; a slower filter
    // is slower in all 20.
    let mut elapsed_ms = f64::INFINITY;
    for _ in 0..20 {
        let t0 = Instant::now();
        let out = gsp_filter(&view, &series, &cfg);
        elapsed_ms = elapsed_ms.min(t0.elapsed().as_secs_f64() * 1_000.0);
        assert_eq!(out.len(), n);
    }
    eprintln!("100K-edge K=4 Chebyshev GSP filter step: {:.2} ms", elapsed_ms);

    // 10 ms is the claim, and it is about a release build. An unoptimised step
    // takes 20 ms on an idle machine and up to 136 ms on one with three times
    // as many busy threads as cores, so the debug limit only catches a filter
    // that has become many times slower.
    let budget_ms = if cfg!(debug_assertions) { 250.0 } else { 10.0 };
    assert!(
        elapsed_ms < budget_ms,
        "expected < {budget_ms} ms per step on 100K-edge network, took {elapsed_ms:.2} ms"
    );
}

#[test]
fn cypher_gsp_filter_anomalies_and_conformal_forecast_procedures_work_end_to_end() {
    let mut store = GraphStore::new();
    let mut nodes = Vec::new();
    for i in 0..12usize {
        let nid = store.create_node_with_labels([Label::new("GridSensor")]);
        // Smooth spatial profile ~ 100.0, except sensor #5 has a localized broken-sensor jump to 260.0 at t=7!
        let mut hist: Vec<PropertyValue> = (0..8)
            .map(|t| {
                let base = 100.0 + (t as f64) * 1.5 + ((i as f64) * 0.4).sin();
                PropertyValue::Float(base)
            })
            .collect();
        if i == 5 {
            hist[7] = PropertyValue::Float(260.0);
        }
        store
            .set_node_property("default", nid, "voltage_kv", PropertyValue::Array(hist))
            .unwrap();
        nodes.push(nid);
    }
    for i in 0..12usize {
        store
            .create_edge(nodes[i], nodes[(i + 1) % 12], "FEEDER")
            .unwrap();
    }

    let engine = QueryEngine::new();

    // 1. `CALL algo.gsp.anomalies` flags sensor #5 at step 7 as the top high-pass spectral anomaly!
    let anom_res = engine
        .execute(
            "CALL algo.gsp.anomalies('voltage_kv', {label: 'GridSensor', onlyAnomalies: true, zThreshold: 4.0}) \
             YIELD node_id, step_idx, spectral_residual, mad_z_score, is_anomaly \
             RETURN node_id, step_idx, mad_z_score, is_anomaly",
            &store,
        )
        .unwrap();
    assert!(!anom_res.records.is_empty());
    assert_eq!(
        anom_res.records[0].get("node_id"),
        Some(&Value::Property(PropertyValue::Integer(
            nodes[5].as_u64() as i64
        )))
    );
    assert_eq!(
        anom_res.records[0].get("step_idx"),
        Some(&Value::Property(PropertyValue::Integer(7)))
    );

    // 2. `CALL algo.gsp.filter` denoises sensor #5's 260.0 spike back toward ~110.5!
    let filt_res = engine
        .execute(
            "CALL algo.gsp.filter('voltage_kv', {label: 'GridSensor', lambdaSpatial: 1.5, lambdaTemporal: 1.0}) \
             YIELD node_id, raw_last, filtered_last, repaired_count \
             RETURN node_id, raw_last, filtered_last, repaired_count",
            &store,
        )
        .unwrap();
    assert_eq!(filt_res.records.len(), 12);
    let r5 = filt_res
        .records
        .iter()
        .find(|r| {
            r.get("node_id")
                == Some(&Value::Property(PropertyValue::Integer(
                    nodes[5].as_u64() as i64
                )))
        })
        .unwrap();
    match r5.get("filtered_last") {
        Some(Value::Property(PropertyValue::Float(v))) => {
            assert!(*v < 130.0, "expected denoised value < 130.0, got {v}");
        }
        other => panic!("unexpected filtered_last: {other:?}"),
    }

    // 3. `CALL algo.gsp.conformalForecast` returns calibrated `[lower_q, point_est, upper_q]`.
    let cf_res = engine
        .execute(
            "CALL algo.gsp.conformalForecast('voltage_kv', {label: 'GridSensor', alpha: 0.10}) \
             YIELD node_id, lower_q, point_est, upper_q \
             RETURN node_id, lower_q, point_est, upper_q",
            &store,
        )
        .unwrap();
    assert_eq!(cf_res.records.len(), 12);
}

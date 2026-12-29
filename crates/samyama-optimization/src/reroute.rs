//! Fleet-Level Capacitated Multi-Commodity & Multi-Objective Rerouting (`OPT-06` / `OPT-07` / `OPT-09`, #2649).
//!
//! Prevents **Herd-Rerouting / Braess Paradox**: when a primary corridor is closed or degraded,
//! sending 100% of displaced demand onto the single shortest alternative route overloads that
//! alternative and triggers a secondary BPR congestion spike. [`reroute_flow`] allocates displaced
//! flows across top-$k$ diverse candidate paths per Origin–Destination (OD) pair using:
//! 1. **System-Optimal Wardrop / Frank–Wolfe Traffic Assignment (`WardropSystemOptimal`):**
//!    Minimizes the travel time of the rerouted flow $\sum_e x_e \tau_e(b_e + x_e)$, where $b_e$ is
//!    the background flow and $\tau_e$ includes an overload penalty,
//!    over the path flows of the candidate paths.
//! 2. **Multi-Objective Pareto Rerouting (`ParetoMoo`):**
//!    Evaluates a fixed set of 24 splits -- three single-objective ones and blends of them -- and
//!    keeps the non-dominated ones. It does not search beyond that set. Uses
//!    [`crate::moo::fast_non_dominated_sort`] and [`crate::moo::crowding_distance`] over
//!    `[total_delay_hrs, fuel_or_emissions, cold_chain_sla_breach_risk]` to return the Pareto
//!    knee and objective extremes (`knee`, `min_delay`, `min_emissions`, `min_sla_risk`).

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::time::Instant;

use ndarray::Array1;
use serde::{Deserialize, Serialize};

use crate::common::MultiObjectiveIndividual;
use crate::moo::{crowding_distance, fast_non_dominated_sort};

/// One directed corridor edge in the capacitated transport network.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RerouteCorridorEdge {
    pub edge_id: u64,
    pub source: u64,
    pub target: u64,
    /// Free-flow traversal time in seconds (`> 0`).
    pub base_cost_sec: f64,
    /// Nominal capacity in flow units per hour (`> 0`).
    pub capacity_per_hr: f64,
    /// Pre-existing background flow in units per hour (`>= 0`).
    pub baseline_flow_per_hr: f64,
    /// Fuel / $\text{CO}_2$ emissions per unit flow traversing this corridor.
    pub emissions_per_unit: f64,
    /// Cold-chain thermal/spoilage risk score per hour spent on this corridor (`[0, 1]`).
    pub cold_chain_risk_rate: f64,
}

/// Origin–Destination commodity demand to route around disruptions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OdDemand {
    pub origin: u64,
    pub destination: u64,
    /// Displaced flow volume in units per hour (`> 0`).
    pub demand_flow: f64,
    /// Priority weight on cold-chain SLA protection (`default = 1.0`).
    pub cold_chain_priority: f64,
}

/// Edge disruption applied before computing residual capacities.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct EdgeDisruptionSpec {
    pub edge_id: u64,
    /// Multiplicative remaining capacity factor in `[0.0, 1.0]` (`0.0` = completely closed).
    pub remaining_capacity_factor: f64,
    /// Direct added delay in seconds (`>= 0.0`).
    pub added_delay_sec: f64,
}

/// Optimization regime for [`reroute_flow`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RerouteObjective {
    WardropSystemOptimal,
    ParetoMoo,
}

impl RerouteObjective {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "wardrop_system_optimal" | "wardrop" | "system_optimal" | "so" => {
                Ok(Self::WardropSystemOptimal)
            }
            "pareto_moo" | "pareto" | "multi_objective" | "moo" => Ok(Self::ParetoMoo),
            other => Err(format!(
                "unknown reroute objective {other:?}: expected 'wardrop_system_optimal' or 'pareto_moo'"
            )),
        }
    }
}

/// Configuration for [`reroute_flow`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RerouteConfig {
    pub objective: RerouteObjective,
    /// Number of diverse candidate corridors generated per OD pair (`default = 4`).
    pub candidate_paths_k: usize,
    /// Maximum Frank–Wolfe / Pareto search iterations (`default = 60`).
    pub max_iterations: usize,
    /// BPR $\alpha$ (`default = 0.15`).
    pub bpr_alpha: f64,
    /// BPR $\beta$ (`default = 4.0`).
    pub bpr_beta: f64,
}

impl Default for RerouteConfig {
    fn default() -> Self {
        Self {
            objective: RerouteObjective::WardropSystemOptimal,
            candidate_paths_k: 4,
            max_iterations: 60,
            bpr_alpha: 0.15,
            bpr_beta: 4.0,
        }
    }
}

/// One allocated corridor route for an OD pair.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AllocatedRouteFlow {
    pub od_index: usize,
    pub origin: u64,
    pub destination: u64,
    pub pareto_profile: String,
    pub node_path: Vec<u64>,
    pub edge_path: Vec<u64>,
    pub assigned_flow: f64,
    pub share_pct: f64,
    pub path_travel_sec: f64,
    pub delta_eta_sec: f64,
}

/// Complete `OPT-09` solution-quality report and route allocations from [`reroute_flow`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RerouteSolution {
    pub allocations: Vec<AllocatedRouteFlow>,
    pub objective_value: f64,
    pub feasible: bool,
    pub max_utilization_pct: f64,
    /// Total fleet travel delay (in vehicle/shipment-hours) if 100% of each OD took its single shortest path (Herd-Rerouting).
    pub naive_herd_delay_hrs: f64,
    /// Total fleet travel delay (in vehicle/shipment-hours) under the optimized capacitated split.
    pub rerouted_delay_hrs: f64,
    /// `naive_herd_delay_hrs - rerouted_delay_hrs`. Never negative for `WardropSystemOptimal`,
    /// which starts from the herd split if that is the better one; a Pareto knee can trade delay away.
    pub delay_saved_hrs: f64,
    pub total_emissions: f64,
    pub cold_chain_sla_risk: f64,
    pub pareto_front_size: usize,
    pub iterations: usize,
    pub wall_time_ms: f64,
}

#[derive(Clone, Copy, PartialEq)]
struct DState {
    cost: f64,
    u: usize,
}
impl Eq for DState {}
impl Ord for DState {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .cost
            .partial_cmp(&self.cost)
            .unwrap_or(Ordering::Equal)
            .then_with(|| other.u.cmp(&self.u))
    }
}
impl PartialOrd for DState {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Evaluate BPR travel time $\tau_e(f_e) = (\tau_e^0 + \Delta \tau_e)[1 + \alpha (f_e / C_e)^\beta]$
/// plus overload queue penalty when $f_e > C_e$.
#[inline]
fn edge_travel_sec(
    base_sec: f64,
    added_sec: f64,
    eff_cap: f64,
    total_flow: f64,
    alpha: f64,
    beta: f64,
) -> f64 {
    if eff_cap <= 1e-9 {
        return 1e9;
    }
    let ratio = (total_flow / eff_cap).max(0.0);
    let bpr = (base_sec + added_sec) * (1.0 + alpha * ratio.min(20.0).powf(beta));
    let overload_queue_sec = if ratio > 1.0 {
        // 1 hour of spillback queue growth = 3600s * (f - C)/C
        1_800.0 * (ratio - 1.0).powi(2) + 900.0 * (ratio - 1.0)
    } else {
        0.0
    };
    bpr + overload_queue_sec
}

/// Marginal cost $\frac{d}{dx_e}[x_e \tau_e(b_e + x_e)] = \tau_e + x_e \tau_e'$ of one more unit of
/// rerouted flow $x_e$ over background flow $b_e$: the gradient of the objective the line search
/// compares, which counts the rerouted flow's travel time only.
#[inline]
fn edge_marginal_system_sec(
    base_sec: f64,
    added_sec: f64,
    eff_cap: f64,
    total_flow: f64,
    rerouted_flow: f64,
    alpha: f64,
    beta: f64,
) -> f64 {
    if eff_cap <= 1e-9 {
        return 1e9;
    }
    let ratio = (total_flow / eff_cap).max(0.0);
    let t = edge_travel_sec(base_sec, added_sec, eff_cap, total_flow, alpha, beta);
    let dbpr_df =
        (base_sec + added_sec) * alpha * beta * ratio.min(20.0).powf((beta - 1.0).max(0.0))
            / eff_cap;
    let dover_df = if ratio > 1.0 {
        (3_600.0 * (ratio - 1.0) + 900.0) / eff_cap
    } else {
        0.0
    };
    t + rerouted_flow * (dbpr_df + dover_df)
}

#[derive(Clone)]
struct CandidatePath {
    nodes: Vec<u64>,
    edge_indices: Vec<usize>,
    free_flow_sec: f64,
}

/// Generate up to `k` diverse candidate loopless corridors for `(origin -> destination)` via
/// iterative edge-usage penalty routing (preventing overlapping bottleneck edges).
fn generate_diverse_candidates(
    nodes: &[u64],
    node_to_idx: &HashMap<u64, usize>,
    out_adj: &[Vec<usize>],
    corridors: &[RerouteCorridorEdge],
    eff_cap: &[f64],
    added_delay: &[f64],
    origin: u64,
    destination: u64,
    k: usize,
    should_stop: &dyn Fn() -> bool,
) -> Option<Vec<CandidatePath>> {
    if origin == destination {
        return Some(vec![CandidatePath {
            nodes: vec![origin],
            edge_indices: Vec::new(),
            free_flow_sec: 0.0,
        }]);
    }
    let (Some(&s), Some(&t)) = (node_to_idx.get(&origin), node_to_idx.get(&destination)) else {
        return Some(Vec::new());
    };
    let n = nodes.len();
    let m = corridors.len();
    let mut usage_mult = vec![1.0_f64; m];
    let mut out: Vec<CandidatePath> = Vec::with_capacity(k);

    for _ in 0..(k * 2) {
        if out.len() >= k {
            break;
        }
        if should_stop() {
            return None;
        }
        let mut dist = vec![f64::INFINITY; n];
        let mut par: Vec<Option<(usize, usize)>> = vec![None; n];
        let mut heap = BinaryHeap::new();
        dist[s] = 0.0;
        heap.push(DState { cost: 0.0, u: s });

        while let Some(DState { cost, u }) = heap.pop() {
            if cost > dist[u] + 1e-12 {
                continue;
            }
            if u == t {
                break;
            }
            for &eidx in &out_adj[u] {
                if eff_cap[eidx] <= 1e-9 {
                    continue;
                }
                let e = &corridors[eidx];
                let v = node_to_idx[&e.target];
                let base = (e.base_cost_sec + added_delay[eidx]).max(1.0);
                // Penalize already-picked edges + high baseline utilization so alternative corridors surface!
                let base_util = e.baseline_flow_per_hr / eff_cap[eidx].max(1e-6);
                let step_cost = base * usage_mult[eidx] * (1.0 + 0.25 * base_util);
                let cand = cost + step_cost;
                if cand + 1e-12 < dist[v] {
                    dist[v] = cand;
                    par[v] = Some((u, eidx));
                    heap.push(DState { cost: cand, u: v });
                }
            }
        }

        if !dist[t].is_finite() {
            break;
        }
        let mut npath = vec![nodes[t]];
        let mut eidxs = Vec::new();
        let mut ff_sec = 0.0;
        let mut cur = t;
        while cur != s {
            let Some((pu, eidx)) = par[cur] else { break };
            npath.push(nodes[pu]);
            eidxs.push(eidx);
            ff_sec += corridors[eidx].base_cost_sec + added_delay[eidx];
            usage_mult[eidx] *= 3.5;
            cur = pu;
        }
        npath.reverse();
        eidxs.reverse();

        if !out.iter().any(|p| p.edge_indices == eidxs) {
            out.push(CandidatePath {
                nodes: npath,
                edge_indices: eidxs,
                free_flow_sec: ff_sec,
            });
        }
    }
    Some(out)
}

/// Solve fleet-level capacitated multi-commodity / multi-objective rerouting (`#2649`).
pub fn reroute_flow(
    corridors: &[RerouteCorridorEdge],
    demands: &[OdDemand],
    disruptions: &[EdgeDisruptionSpec],
    config: &RerouteConfig,
) -> RerouteSolution {
    match reroute_flow_until(corridors, demands, disruptions, config, &|| false) {
        Some(solution) => solution,
        None => unreachable!("nothing asked it to stop"),
    }
}

/// [`reroute_flow`], asking `should_stop` as it goes and returning `None` once it says yes.
pub fn reroute_flow_until(
    corridors: &[RerouteCorridorEdge],
    demands: &[OdDemand],
    disruptions: &[EdgeDisruptionSpec],
    config: &RerouteConfig,
    should_stop: &dyn Fn() -> bool,
) -> Option<RerouteSolution> {
    let t_start = Instant::now();
    if demands.is_empty() {
        return Some(RerouteSolution {
            allocations: Vec::new(),
            objective_value: 0.0,
            feasible: true,
            max_utilization_pct: 0.0,
            naive_herd_delay_hrs: 0.0,
            rerouted_delay_hrs: 0.0,
            delay_saved_hrs: 0.0,
            total_emissions: 0.0,
            cold_chain_sla_risk: 0.0,
            pareto_front_size: 0,
            iterations: 0,
            wall_time_ms: t_start.elapsed().as_secs_f64() * 1_000.0,
        });
    }

    let mut nodes: Vec<u64> = Vec::with_capacity(corridors.len() * 2);
    for c in corridors {
        nodes.push(c.source);
        nodes.push(c.target);
    }
    nodes.sort_unstable();
    nodes.dedup();
    let mut node_to_idx = HashMap::with_capacity(nodes.len());
    for (i, &nid) in nodes.iter().enumerate() {
        node_to_idx.insert(nid, i);
    }
    let mut out_adj = vec![Vec::new(); nodes.len()];
    let mut edge_id_to_idx = HashMap::with_capacity(corridors.len());
    for (eidx, c) in corridors.iter().enumerate() {
        out_adj[node_to_idx[&c.source]].push(eidx);
        edge_id_to_idx.insert(c.edge_id, eidx);
    }

    let m = corridors.len();
    let mut eff_cap: Vec<f64> = corridors
        .iter()
        .map(|c| c.capacity_per_hr.max(1e-6))
        .collect();
    let mut added_delay = vec![0.0_f64; m];
    for d in disruptions {
        if let Some(&eidx) = edge_id_to_idx.get(&d.edge_id) {
            eff_cap[eidx] *= d.remaining_capacity_factor.clamp(0.0, 1.0);
            added_delay[eidx] += d.added_delay_sec.max(0.0);
        }
    }

    let k_cand = config.candidate_paths_k.clamp(1, 12);
    let mut od_candidates: Vec<Vec<CandidatePath>> = Vec::with_capacity(demands.len());
    let mut all_reachable = true;
    for od in demands {
        let cands = generate_diverse_candidates(
            &nodes,
            &node_to_idx,
            &out_adj,
            corridors,
            &eff_cap,
            &added_delay,
            od.origin,
            od.destination,
            k_cand,
            should_stop,
        )?;
        if cands.is_empty() && od.demand_flow > 0.0 {
            all_reachable = false;
        }
        od_candidates.push(cands);
    }

    // Helper evaluating `[total_delay_hrs, total_emissions, cold_chain_sla_risk, max_util_pct]`
    // for a per-OD path weight split `splits[od_idx][path_idx]` summing to 1.0.
    let eval_split = |splits: &[Vec<f64>]| -> (f64, f64, f64, f64, Vec<f64>) {
        let mut rerouted = vec![0.0_f64; m];
        for (od_idx, od) in demands.iter().enumerate() {
            for (p_idx, cand) in od_candidates[od_idx].iter().enumerate() {
                let f = od.demand_flow * splits[od_idx][p_idx];
                for &eidx in &cand.edge_indices {
                    rerouted[eidx] += f;
                }
            }
        }
        let mut edge_t = vec![0.0_f64; m];
        let mut max_util = 0.0_f64;
        for eidx in 0..m {
            if eff_cap[eidx] > 1e-9 {
                edge_t[eidx] = edge_travel_sec(
                    corridors[eidx].base_cost_sec,
                    added_delay[eidx],
                    eff_cap[eidx],
                    corridors[eidx].baseline_flow_per_hr.max(0.0) + rerouted[eidx],
                    config.bpr_alpha,
                    config.bpr_beta,
                );
                // An edge no rerouted flow uses says nothing about this solution.
                if rerouted[eidx] > 1e-9 {
                    let total = corridors[eidx].baseline_flow_per_hr.max(0.0) + rerouted[eidx];
                    max_util = max_util.max((total / eff_cap[eidx]) * 100.0);
                }
            }
        }

        let mut delay_hrs = 0.0_f64;
        let mut emissions = 0.0_f64;
        let mut sla_risk = 0.0_f64;
        for (od_idx, od) in demands.iter().enumerate() {
            for (p_idx, cand) in od_candidates[od_idx].iter().enumerate() {
                let f = od.demand_flow * splits[od_idx][p_idx];
                if f <= 1e-12 {
                    continue;
                }
                let mut path_sec = 0.0;
                let mut path_em = 0.0;
                let mut path_risk = 0.0;
                for &eidx in &cand.edge_indices {
                    path_sec += edge_t[eidx];
                    path_em += corridors[eidx].emissions_per_unit;
                    path_risk += corridors[eidx].cold_chain_risk_rate * (edge_t[eidx] / 3600.0);
                }
                delay_hrs += f * (path_sec / 3600.0);
                emissions += f * path_em;
                sla_risk += f * od.cold_chain_priority.max(0.1) * path_risk;
            }
        }
        (delay_hrs, emissions, sla_risk, max_util, edge_t)
    };

    // Baseline 0: Naive Herd-Rerouting (100% of every OD sent onto candidate path #0 — shortest free-flow alternative!).
    let herd_splits: Vec<Vec<f64>> = od_candidates
        .iter()
        .map(|cands| {
            let mut v = vec![0.0; cands.len()];
            if !v.is_empty() {
                v[0] = 1.0;
            }
            v
        })
        .collect();
    let (naive_herd_delay_hrs, _, _, _, _) = eval_split(&herd_splits);

    // Run convex Frank-Wolfe System-Optimal Wardrop Traffic Assignment!
    // Initialize proportional to residual bottleneck capacity across candidate paths.
    let mut fw_splits: Vec<Vec<f64>> = od_candidates
        .iter()
        .map(|cands| {
            if cands.is_empty() {
                return Vec::new();
            }
            let caps: Vec<f64> = cands
                .iter()
                .map(|p| {
                    p.edge_indices
                        .iter()
                        .map(|&e| (eff_cap[e] - corridors[e].baseline_flow_per_hr).max(1.0))
                        .fold(f64::INFINITY, f64::min)
                })
                // A path of no edges (origin = destination) has no bottleneck, and
                // infinity over infinity is not a share.
                .map(|c| if c.is_finite() { c } else { 1.0 })
                .collect();
            let sum_c: f64 = caps.iter().sum::<f64>().max(1e-9);
            caps.into_iter().map(|c| c / sum_c).collect()
        })
        .collect();

    // Descent only improves on where it starts, so start from the better of the two.
    if naive_herd_delay_hrs < eval_split(&fw_splits).0 {
        fw_splits.clone_from(&herd_splits);
    }

    let max_iters = config.max_iterations.clamp(5, 300);
    let mut iters_run = 0usize;
    for iter in 0..max_iters {
        if should_stop() {
            return None;
        }
        iters_run = iter + 1;
        let mut rerouted = vec![0.0_f64; m];
        for (od_idx, od) in demands.iter().enumerate() {
            for (p_idx, cand) in od_candidates[od_idx].iter().enumerate() {
                let f = od.demand_flow * fw_splits[od_idx][p_idx];
                for &eidx in &cand.edge_indices {
                    rerouted[eidx] += f;
                }
            }
        }

        // Compute marginal system delay gradient per candidate path and build All-or-Nothing direction `dir_splits`.
        let mut dir_splits: Vec<Vec<f64>> = Vec::with_capacity(demands.len());
        let mut gap_sum = 0.0_f64;
        for (od_idx, cands) in od_candidates.iter().enumerate() {
            if cands.is_empty() {
                dir_splits.push(Vec::new());
                continue;
            }
            let mut best_p = 0usize;
            let mut best_mc = f64::INFINITY;
            let mut cur_mc = 0.0_f64;
            for (p_idx, cand) in cands.iter().enumerate() {
                let mc: f64 = cand
                    .edge_indices
                    .iter()
                    .map(|&eidx| {
                        edge_marginal_system_sec(
                            corridors[eidx].base_cost_sec,
                            added_delay[eidx],
                            eff_cap[eidx],
                            corridors[eidx].baseline_flow_per_hr.max(0.0) + rerouted[eidx],
                            rerouted[eidx],
                            config.bpr_alpha,
                            config.bpr_beta,
                        )
                    })
                    .sum();
                cur_mc += fw_splits[od_idx][p_idx] * mc;
                if mc < best_mc {
                    best_mc = mc;
                    best_p = p_idx;
                }
            }
            gap_sum += (cur_mc - best_mc).max(0.0) * demands[od_idx].demand_flow;
            let mut ds = vec![0.0; cands.len()];
            ds[best_p] = 1.0;
            dir_splits.push(ds);
        }

        if gap_sum <= 1e-4 {
            break;
        }

        // Golden-section / grid line search over step `gamma in [0, 1]` minimizing exact system delay `eval_split`.
        let mut best_gamma = 0.0_f64;
        let (mut best_obj, _, _, _, _) = eval_split(&fw_splits);
        let mut trial_splits = fw_splits.clone();
        for g in [
            2.0 / ((iter + 2) as f64),
            0.05,
            0.10,
            0.20,
            0.35,
            0.50,
            0.75,
            1.0,
        ] {
            let gamma = g.clamp(0.0, 1.0);
            for od_idx in 0..demands.len() {
                for p_idx in 0..fw_splits[od_idx].len() {
                    trial_splits[od_idx][p_idx] = (1.0 - gamma) * fw_splits[od_idx][p_idx]
                        + gamma * dir_splits[od_idx][p_idx];
                }
            }
            let (obj, _, _, _, _) = eval_split(&trial_splits);
            if obj + 1e-12 < best_obj {
                best_obj = obj;
                best_gamma = gamma;
            }
        }
        if best_gamma <= 1e-12 {
            break;
        }
        for od_idx in 0..demands.len() {
            for p_idx in 0..fw_splits[od_idx].len() {
                fw_splits[od_idx][p_idx] = (1.0 - best_gamma) * fw_splits[od_idx][p_idx]
                    + best_gamma * dir_splits[od_idx][p_idx];
            }
        }
    }

    let build_allocations =
        |splits: &[Vec<f64>], edge_t: &[f64], profile_name: &str| -> Vec<AllocatedRouteFlow> {
            let mut rows = Vec::new();
            for (od_idx, od) in demands.iter().enumerate() {
                for (p_idx, cand) in od_candidates[od_idx].iter().enumerate() {
                    let w = splits[od_idx][p_idx];
                    let flow = od.demand_flow * w;
                    if flow <= 1e-4 {
                        continue;
                    }
                    let path_sec: f64 = cand.edge_indices.iter().map(|&e| edge_t[e]).sum();
                    let edge_path: Vec<u64> = cand
                        .edge_indices
                        .iter()
                        .map(|&e| corridors[e].edge_id)
                        .collect();
                    rows.push(AllocatedRouteFlow {
                        od_index: od_idx,
                        origin: od.origin,
                        destination: od.destination,
                        pareto_profile: profile_name.to_string(),
                        node_path: cand.nodes.clone(),
                        edge_path,
                        assigned_flow: flow,
                        share_pct: w * 100.0,
                        path_travel_sec: path_sec,
                        delta_eta_sec: (path_sec - cand.free_flow_sec).max(0.0),
                    });
                }
            }
            rows
        };

    // A demand with no route is reported, not left out: with no row for it, a caller could
    // not see that the solution is infeasible.
    let unroutable = demands
        .iter()
        .enumerate()
        .filter(|(i, _)| od_candidates[*i].is_empty())
        .map(|(i, od)| AllocatedRouteFlow {
            od_index: i,
            origin: od.origin,
            destination: od.destination,
            pareto_profile: "unreachable".to_string(),
            node_path: Vec::new(),
            edge_path: Vec::new(),
            assigned_flow: 0.0,
            share_pct: 0.0,
            path_travel_sec: 0.0,
            delta_eta_sec: 0.0,
        });

    match config.objective {
        RerouteObjective::WardropSystemOptimal => {
            let (rerouted_delay_hrs, total_emissions, cold_chain_sla_risk, max_util, edge_t) =
                eval_split(&fw_splits);
            let feasible = all_reachable && max_util <= 100.0 + 1e-6;
            let mut allocations = build_allocations(&fw_splits, &edge_t, "wardrop_so");
            allocations.extend(unroutable);
            Some(RerouteSolution {
                allocations,
                objective_value: rerouted_delay_hrs,
                feasible,
                max_utilization_pct: max_util,
                naive_herd_delay_hrs,
                rerouted_delay_hrs,
                delay_saved_hrs: naive_herd_delay_hrs - rerouted_delay_hrs,
                total_emissions,
                cold_chain_sla_risk,
                pareto_front_size: 1,
                iterations: iters_run,
                wall_time_ms: t_start.elapsed().as_secs_f64() * 1_000.0,
            })
        }
        RerouteObjective::ParetoMoo => {
            // Construct anchor policies (Wardrop min-delay, min-emissions, min-cold-chain-risk,
            // capacity-balanced) + convex simplex blends, then run Deb's Fast Non-Dominated Sort
            // (`crate::moo::fast_non_dominated_sort`) & crowding distance to extract the Pareto front!
            let em_splits: Vec<Vec<f64>> = od_candidates
                .iter()
                .map(|cands| {
                    if cands.is_empty() {
                        return Vec::new();
                    }
                    let mut best_i = 0;
                    let mut best_e = f64::INFINITY;
                    for (pi, p) in cands.iter().enumerate() {
                        let em: f64 = p
                            .edge_indices
                            .iter()
                            .map(|&e| corridors[e].emissions_per_unit)
                            .sum();
                        if em < best_e {
                            best_e = em;
                            best_i = pi;
                        }
                    }
                    let mut v = vec![0.0; cands.len()];
                    v[best_i] = 1.0;
                    v
                })
                .collect();

            let risk_splits: Vec<Vec<f64>> = od_candidates
                .iter()
                .map(|cands| {
                    if cands.is_empty() {
                        return Vec::new();
                    }
                    let mut best_i = 0;
                    let mut best_r = f64::INFINITY;
                    for (pi, p) in cands.iter().enumerate() {
                        let r: f64 = p
                            .edge_indices
                            .iter()
                            .map(|&e| {
                                corridors[e].cold_chain_risk_rate
                                    * ((corridors[e].base_cost_sec + added_delay[e]) / 3600.0)
                            })
                            .sum();
                        if r < best_r {
                            best_r = r;
                            best_i = pi;
                        }
                    }
                    let mut v = vec![0.0; cands.len()];
                    v[best_i] = 1.0;
                    v
                })
                .collect();

            let mut candidate_policies: Vec<Vec<Vec<f64>>> = Vec::with_capacity(28);
            candidate_policies.push(fw_splits.clone());
            candidate_policies.push(em_splits.clone());
            candidate_policies.push(risk_splits.clone());

            // Sample simplex convex combinations across the 3 anchor policies.
            for a_step in 0..=5 {
                for b_step in 0..=(5 - a_step) {
                    let c_step = 5 - a_step - b_step;
                    let wa = (a_step as f64) / 5.0;
                    let wb = (b_step as f64) / 5.0;
                    let wc = (c_step as f64) / 5.0;
                    let mut blend = fw_splits.clone();
                    for od_idx in 0..demands.len() {
                        for pi in 0..blend[od_idx].len() {
                            blend[od_idx][pi] = wa * fw_splits[od_idx][pi]
                                + wb * em_splits[od_idx][pi]
                                + wc * risk_splits[od_idx][pi];
                        }
                    }
                    candidate_policies.push(blend);
                }
            }

            let mut pop: Vec<MultiObjectiveIndividual> = Vec::with_capacity(candidate_policies.len());
            let mut meta_evals = Vec::with_capacity(candidate_policies.len());
            for (pidx, pol) in candidate_policies.iter().enumerate() {
                if should_stop() {
                    return None;
                }
                let (d_hrs, em, risk, max_u, edge_t) = eval_split(pol);
                let cv = if !all_reachable {
                    1e6
                } else {
                    (max_u - 100.0).max(0.0)
                };
                pop.push(MultiObjectiveIndividual {
                    variables: Array1::from_vec(vec![pidx as f64]),
                    fitness: vec![d_hrs, em, risk],
                    constraint_violation: cv,
                    rank: 0,
                    crowding_distance: 0.0,
                });
                meta_evals.push((d_hrs, em, risk, max_u, edge_t));
            }

            fast_non_dominated_sort(&mut pop);
            let mut front_indices: Vec<usize> = pop
                .iter()
                .enumerate()
                .filter(|(_, ind)| ind.rank == 0)
                .map(|(i, _)| i)
                .collect();
            if front_indices.is_empty() {
                front_indices.push(0);
            }
            let mut front_pop: Vec<MultiObjectiveIndividual> =
                front_indices.iter().map(|&i| pop[i].clone()).collect();
            let front_seq: Vec<usize> = (0..front_pop.len()).collect();
            crowding_distance(&mut front_pop, &front_seq);

            // Identify Pareto knee (min normalized L2 distance to utopia point) + objective extremes!
            let mut utopia = [f64::INFINITY; 3];
            let mut nadir = [f64::NEG_INFINITY; 3];
            for ind in &front_pop {
                for m_idx in 0..3 {
                    utopia[m_idx] = utopia[m_idx].min(ind.fitness[m_idx]);
                    nadir[m_idx] = nadir[m_idx].max(ind.fitness[m_idx]);
                }
            }
            let mut knee_pos = 0usize;
            let mut best_utopia_dist = f64::INFINITY;
            for (fi, ind) in front_pop.iter().enumerate() {
                let mut d2 = 0.0;
                for m_idx in 0..3 {
                    let span = (nadir[m_idx] - utopia[m_idx]).max(1e-9);
                    let norm = (ind.fitness[m_idx] - utopia[m_idx]) / span;
                    d2 += norm * norm;
                }
                if d2 < best_utopia_dist {
                    best_utopia_dist = d2;
                    knee_pos = fi;
                }
            }
            let knee_orig_idx = front_indices[knee_pos];
            let min_delay_idx = *front_indices
                .iter()
                .min_by(|&&a, &&b| {
                    pop[a].fitness[0]
                        .partial_cmp(&pop[b].fitness[0])
                        .unwrap_or(Ordering::Equal)
                })
                .unwrap_or(&knee_orig_idx);
            let min_em_idx = *front_indices
                .iter()
                .min_by(|&&a, &&b| {
                    pop[a].fitness[1]
                        .partial_cmp(&pop[b].fitness[1])
                        .unwrap_or(Ordering::Equal)
                })
                .unwrap_or(&knee_orig_idx);
            let min_risk_idx = *front_indices
                .iter()
                .min_by(|&&a, &&b| {
                    pop[a].fitness[2]
                        .partial_cmp(&pop[b].fitness[2])
                        .unwrap_or(Ordering::Equal)
                })
                .unwrap_or(&knee_orig_idx);

            let mut allocations = Vec::new();
            let mut emitted_profiles = Vec::new();
            for (label, idx) in [
                ("knee", knee_orig_idx),
                ("min_delay", min_delay_idx),
                ("min_emissions", min_em_idx),
                ("min_sla_risk", min_risk_idx),
            ] {
                if !emitted_profiles.contains(&idx) {
                    emitted_profiles.push(idx);
                    allocations.extend(build_allocations(
                        &candidate_policies[idx],
                        &meta_evals[idx].4,
                        label,
                    ));
                }
            }

            allocations.extend(unroutable);

            let (k_delay, k_em, k_risk, k_util, _) = meta_evals[knee_orig_idx];
            Some(RerouteSolution {
                allocations,
                objective_value: k_delay,
                feasible: all_reachable && k_util <= 100.0 + 1e-6,
                max_utilization_pct: k_util,
                naive_herd_delay_hrs,
                rerouted_delay_hrs: k_delay,
                delay_saved_hrs: naive_herd_delay_hrs - k_delay,
                total_emissions: k_em,
                cold_chain_sla_risk: k_risk,
                pareto_front_size: front_indices.len(),
                iterations: iters_run + candidate_policies.len(),
                wall_time_ms: t_start.elapsed().as_secs_f64() * 1_000.0,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn corridor(edge_id: u64, source: u64, target: u64, secs: f64, flow: f64) -> RerouteCorridorEdge {
        RerouteCorridorEdge {
            edge_id,
            source,
            target,
            base_cost_sec: secs,
            capacity_per_hr: 1_000.0,
            baseline_flow_per_hr: flow,
            emissions_per_unit: 1.0,
            cold_chain_risk_rate: 0.0,
        }
    }

    fn demand(origin: u64, destination: u64) -> OdDemand {
        OdDemand { origin, destination, demand_flow: 500.0, cold_chain_priority: 1.0 }
    }

    #[test]
    fn a_demand_that_is_already_there_does_not_spoil_the_others() {
        let net = [corridor(1, 1, 2, 100.0, 0.0), corridor(2, 1, 2, 120.0, 0.0)];
        for objective in [RerouteObjective::WardropSystemOptimal, RerouteObjective::ParetoMoo] {
            let config = RerouteConfig { objective, ..Default::default() };
            let alone = reroute_flow(&net, &[demand(1, 2)], &[], &config);
            let both = reroute_flow(&net, &[demand(1, 2), demand(1, 1)], &[], &config);
            assert!(both.rerouted_delay_hrs.is_finite(), "{both:?}");
            assert!((both.rerouted_delay_hrs - alone.rerouted_delay_hrs).abs() < 1e-9);
            assert!(both.allocations.iter().all(|a| a.assigned_flow.is_finite()));
        }
    }

    #[test]
    fn a_demand_with_no_route_is_reported() {
        let net = [corridor(1, 1, 2, 100.0, 0.0)];
        let sol = reroute_flow(&net, &[demand(2, 1)], &[], &RerouteConfig::default());
        assert!(!sol.feasible);
        assert_eq!(sol.allocations.len(), 1);
        assert_eq!(sol.allocations[0].pareto_profile, "unreachable");
    }

    #[test]
    fn a_jam_the_rerouted_flow_never_meets_does_not_make_it_infeasible() {
        let net = [corridor(1, 1, 2, 100.0, 0.0), corridor(2, 8, 9, 100.0, 5_000.0)];
        let sol = reroute_flow(&net, &[demand(1, 2)], &[], &RerouteConfig::default());
        assert!(sol.feasible, "{sol:?}");
        assert!((sol.max_utilization_pct - 50.0).abs() < 1e-9);
    }

    #[test]
    fn it_ends_when_told_to_stop() {
        let net = [corridor(1, 1, 2, 100.0, 0.0)];
        assert_eq!(
            reroute_flow_until(&net, &[demand(1, 2)], &[], &RerouteConfig::default(), &|| true),
            None
        );
    }

    #[test]
    fn wardrop_rerouting_prevents_herd_rerouting_overload_and_saves_delay() {
        // Maritime / highway network from Origin 1 -> Destination 4:
        // Primary canal 1 -> 4 (edge 100) is CLOSED.
        // Alternative A (1 -> 2 -> 4, edges 10, 11): shorter free-flow (3600s), capacity 500/hr.
        // Alternative B (1 -> 3 -> 4, edges 20, 21): slightly longer free-flow (4200s), capacity 700/hr.
        // Displaced demand = 1,000 ships/vehicles per hour!
        // Naive herd-rerouting dumps all 1,000 onto Alternative A (200% utilization -> massive BPR/queue delay!),
        // whereas Wardrop SO splits ~470 onto A and ~530 onto B (both <= 100% capacity, feasible = true)!
        let corridors = vec![
            RerouteCorridorEdge {
                edge_id: 100,
                source: 1,
                target: 4,
                base_cost_sec: 1800.0,
                capacity_per_hr: 1200.0,
                baseline_flow_per_hr: 0.0,
                emissions_per_unit: 10.0,
                cold_chain_risk_rate: 0.02,
            },
            RerouteCorridorEdge {
                edge_id: 10,
                source: 1,
                target: 2,
                base_cost_sec: 1800.0,
                capacity_per_hr: 500.0,
                baseline_flow_per_hr: 0.0,
                emissions_per_unit: 12.0,
                cold_chain_risk_rate: 0.03,
            },
            RerouteCorridorEdge {
                edge_id: 11,
                source: 2,
                target: 4,
                base_cost_sec: 1800.0,
                capacity_per_hr: 500.0,
                baseline_flow_per_hr: 0.0,
                emissions_per_unit: 12.0,
                cold_chain_risk_rate: 0.03,
            },
            RerouteCorridorEdge {
                edge_id: 20,
                source: 1,
                target: 3,
                base_cost_sec: 2100.0,
                capacity_per_hr: 700.0,
                baseline_flow_per_hr: 0.0,
                emissions_per_unit: 9.0,
                cold_chain_risk_rate: 0.01,
            },
            RerouteCorridorEdge {
                edge_id: 21,
                source: 3,
                target: 4,
                base_cost_sec: 2100.0,
                capacity_per_hr: 700.0,
                baseline_flow_per_hr: 0.0,
                emissions_per_unit: 9.0,
                cold_chain_risk_rate: 0.01,
            },
        ];
        let demands = vec![OdDemand {
            origin: 1,
            destination: 4,
            demand_flow: 1_000.0,
            cold_chain_priority: 1.0,
        }];
        let disruptions = vec![EdgeDisruptionSpec {
            edge_id: 100,
            remaining_capacity_factor: 0.0,
            added_delay_sec: 0.0,
        }];

        let sol = reroute_flow(&corridors, &demands, &disruptions, &RerouteConfig::default());
        assert!(sol.feasible, "split across A (500) + B (700) >= 1000 must be capacity-feasible: {sol:?}");
        assert!(sol.max_utilization_pct <= 100.0 + 1e-5);
        assert!(
            sol.delay_saved_hrs > 400.0,
            "capacitated Wardrop split must save major delay over herd-rerouting: {sol:?}"
        );
        assert_eq!(sol.allocations.len(), 2);
    }
}

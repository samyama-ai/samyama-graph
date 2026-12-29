//! Graph-Native Cascading Disruption & Queue-Spillback Simulator (`ALGO-14` / `ALGO-15`, #2648).
//!
//! Models non-linear capacity-driven cascades across transport, logistics, and
//! infrastructure networks:
//! 1. **`BprSpillback` (`bpr_spillback`):** Cell-transmission / kinematic-wave queue
//!    accumulation `dQ_e/dt = inflow_e - discharge_e` (`inflow_e` is the edge's baseline flow
//!    throughout: a closure upstream does not reduce it), non-linear Bureau of Public Roads
//!    (BPR) travel delay `tau_e^0 * alpha * (f_e / C_e)^beta + Q_e / C_e`, and upstream
//!    junction spillback throttling once `Q_e >= Q_e^max`.
//! 2. **`HeadwayKnockon` (`headway_knockon`):** Metro & rail block-occupancy knock-on delay
//!    propagation `Delta t_v = max(0, Delta t_u - buffer_uv)` with
//!    physical wave-arrival `onset_sec` and post-clearing recovery. An edge reports the largest
//!    delay among the waves that have reached it by the horizon, by any way and from any
//!    disruption; they are not added up. Bunching at platforms is not modelled.
//! 3. **`ThresholdLoadRedistribution` (`threshold_load_redistribution`):** Overload tripping
//!    and capacity-weighted flow redistribution across surviving parallel/adjacent corridors
//!    with exact flow/shed conservation.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};

/// Physics regime used by [`simulate_cascade`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CascadeModel {
    BprSpillback,
    HeadwayKnockon,
    ThresholdLoadRedistribution,
}

impl CascadeModel {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "bpr_spillback" | "bpr" | "spillback" => Ok(Self::BprSpillback),
            "headway_knockon" | "headway" | "knockon" => Ok(Self::HeadwayKnockon),
            "threshold_load_redistribution" | "threshold" | "load_redistribution" => {
                Ok(Self::ThresholdLoadRedistribution)
            }
            other => Err(format!(
                "unknown cascade model {other:?}: expected 'bpr_spillback', 'headway_knockon', or 'threshold_load_redistribution'"
            )),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BprSpillback => "bpr_spillback",
            Self::HeadwayKnockon => "headway_knockon",
            Self::ThresholdLoadRedistribution => "threshold_load_redistribution",
        }
    }
}

/// Whether a disruption or prediction applies to a graph node or directed edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CascadeEntityKind {
    Node,
    Edge,
}

impl CascadeEntityKind {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "node" | "vertex" | "station" | "hub" => Ok(Self::Node),
            "edge" | "rel" | "relationship" | "corridor" | "link" => Ok(Self::Edge),
            other => Err(format!(
                "invalid cascade target_kind {other:?}: expected 'node' or 'edge'"
            )),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Edge => "edge",
        }
    }
}

/// Type of primary exogenous disruption injected into the network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisruptionKind {
    /// Complete outage / closure (`effective_capacity = 0`).
    Closed,
    /// Multiplicative capacity degradation (`effective_capacity = factor * base_capacity`, `factor in [0, 1]`).
    CapacityFactor,
    /// Direct primary delay injection in seconds (e.g. signal fault, lock stall, dwell hold).
    AddedDelaySec,
}

impl DisruptionKind {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "closed" | "outage" | "blocked" => Ok(Self::Closed),
            "capacity_factor" | "capacity" | "degraded" => Ok(Self::CapacityFactor),
            "added_delay_sec" | "delay" | "delay_sec" => Ok(Self::AddedDelaySec),
            other => Err(format!(
                "unknown disruption kind {other:?}: expected 'closed', 'capacity_factor', or 'added_delay_sec'"
            )),
        }
    }
}

/// One primary disruption event supplied to [`simulate_cascade`].
#[derive(Debug, Clone, PartialEq)]
pub struct CascadeDisruption {
    pub target_id: u64,
    pub target_kind: CascadeEntityKind,
    pub kind: DisruptionKind,
    /// Unused for `Closed`; `[0.0, 1.0]` multiplier for `CapacityFactor`; seconds for `AddedDelaySec`.
    pub value: f64,
    /// Relative start offset in milliseconds from simulation `t = 0` (`<= 0` means active at `t = 0`).
    pub start_ms: i64,
    /// Duration of the primary disruption in milliseconds (`<= 0` means persistent across all horizons).
    pub duration_ms: i64,
}

/// Operational congestion state of an entity at a forecast horizon.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CascadeState {
    Normal,
    Congested,
    SpillbackBlocked,
}

impl CascadeState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Congested => "congested",
            Self::SpillbackBlocked => "spillback_blocked",
        }
    }
}

/// Simulation hyperparameters and horizon schedule.
#[derive(Debug, Clone)]
pub struct CascadeConfig {
    pub model: CascadeModel,
    /// Forecast horizons in seconds (sorted ascending; defaults to `[300, 900, 1800, 3600]`).
    pub horizons_sec: Vec<u64>,
    /// Integration time step in seconds (defaults to `60.0`).
    pub step_sec: f64,
    /// BPR alpha coefficient (`default = 0.15`).
    pub bpr_alpha: f64,
    /// BPR beta exponent (`default = 4.0`).
    pub bpr_beta: f64,
    /// Whether to emit `normal` unaffected entities in addition to impacted ones (`default = false`).
    pub include_normal: bool,
}

impl Default for CascadeConfig {
    fn default() -> Self {
        Self {
            model: CascadeModel::BprSpillback,
            horizons_sec: vec![300, 900, 1800, 3600],
            step_sec: 60.0,
            bpr_alpha: 0.15,
            bpr_beta: 4.0,
            include_normal: false,
        }
    }
}

/// One horizon forecast row emitted by [`simulate_cascade`] (`ALGO-14` / `ALGO-15`).
#[derive(Debug, Clone, PartialEq)]
pub struct CascadePrediction {
    pub entity_id: u64,
    pub entity_kind: CascadeEntityKind,
    pub horizon_sec: u64,
    pub predicted_delay_sec: f64,
    pub utilization_pct: f64,
    pub queue_len: f64,
    pub state: CascadeState,
    /// Seconds from `t = 0` when congestion/knock-on first reached this entity. For
    /// `HeadwayKnockon`, when the delay reported here did.
    pub onset_sec: f64,
    /// Estimated vehicles / trains / shipments / passengers impacted up to `horizon_sec`.
    pub affected_agents: f64,
    /// Supporting causal path of entity IDs from root disruption to this entity (`ALGO-15`).
    /// At most [`MAX_CAUSAL_PATH`]: a longer one keeps the disruption and the edges nearest to
    /// this entity, and leaves out those in between.
    pub causal_path: Vec<u64>,
}

/// Input specification for one directed corridor edge when building a [`CascadeNetwork`].
#[derive(Debug, Clone, Copy)]
pub struct CascadeEdgeSpec {
    pub edge_id: u64,
    pub source_node_id: u64,
    pub target_node_id: u64,
    /// Free-flow traversal time in seconds (`> 0`).
    pub base_cost_sec: f64,
    /// Nominal flow capacity in agents/vehicles per hour (`> 0`).
    pub capacity_per_hr: f64,
    /// Baseline demand inflow in agents/vehicles per hour (`>= 0`).
    pub flow_per_hr: f64,
    /// Maximum queue storage capacity (vehicles/trains/ships) before upstream spillback trips.
    pub storage_limit: f64,
    /// Scheduled headway / timetable slack buffer in seconds (used by `HeadwayKnockon`).
    pub headway_buffer_sec: f64,
}

/// CSR-indexed physical flow network for sub-50ms multi-horizon cascade simulation.
#[derive(Debug, Clone)]
pub struct CascadeNetwork {
    pub node_ids: Vec<u64>,
    pub node_to_idx: HashMap<u64, usize>,
    pub edge_ids: Vec<u64>,
    pub edge_to_idx: HashMap<u64, usize>,
    pub edge_source: Vec<usize>,
    pub edge_target: Vec<usize>,
    pub out_offsets: Vec<usize>,
    pub out_edges: Vec<usize>,
    pub in_offsets: Vec<usize>,
    pub in_edges: Vec<usize>,
    pub base_cost_sec: Vec<f64>,
    /// Capacity converted to units per second (`capacity_per_hr / 3600.0`).
    pub cap_per_sec: Vec<f64>,
    /// Baseline inflow converted to units per second (`flow_per_hr / 3600.0`).
    pub flow_per_sec: Vec<f64>,
    pub storage_limit: Vec<f64>,
    pub headway_buffer_sec: Vec<f64>,
}

impl CascadeNetwork {
    pub fn from_edges(node_ids_hint: &[u64], edges: &[CascadeEdgeSpec]) -> Self {
        let mut node_ids: Vec<u64> = node_ids_hint.to_vec();
        for e in edges {
            node_ids.push(e.source_node_id);
            node_ids.push(e.target_node_id);
        }
        node_ids.sort_unstable();
        node_ids.dedup();

        let mut node_to_idx = HashMap::with_capacity(node_ids.len());
        for (i, &nid) in node_ids.iter().enumerate() {
            node_to_idx.insert(nid, i);
        }

        let m = edges.len();
        let n = node_ids.len();
        let mut edge_ids = Vec::with_capacity(m);
        let mut edge_to_idx = HashMap::with_capacity(m);
        let mut edge_source = Vec::with_capacity(m);
        let mut edge_target = Vec::with_capacity(m);
        let mut base_cost_sec = Vec::with_capacity(m);
        let mut cap_per_sec = Vec::with_capacity(m);
        let mut flow_per_sec = Vec::with_capacity(m);
        let mut storage_limit = Vec::with_capacity(m);
        let mut headway_buffer_sec = Vec::with_capacity(m);

        let mut out_deg = vec![0usize; n];
        let mut in_deg = vec![0usize; n];

        for (eidx, spec) in edges.iter().enumerate() {
            let u = node_to_idx[&spec.source_node_id];
            let v = node_to_idx[&spec.target_node_id];
            edge_ids.push(spec.edge_id);
            edge_to_idx.insert(spec.edge_id, eidx);
            edge_source.push(u);
            edge_target.push(v);
            out_deg[u] += 1;
            in_deg[v] += 1;

            base_cost_sec.push(spec.base_cost_sec.max(1.0));
            let c_sec = (spec.capacity_per_hr.max(1e-3)) / 3600.0;
            let f_sec = (spec.flow_per_hr.max(0.0)) / 3600.0;
            cap_per_sec.push(c_sec);
            flow_per_sec.push(f_sec);
            storage_limit.push(spec.storage_limit.max(1.0));
            headway_buffer_sec.push(spec.headway_buffer_sec.max(0.0));
        }

        let mut out_offsets = vec![0usize; n + 1];
        let mut in_offsets = vec![0usize; n + 1];
        for i in 0..n {
            out_offsets[i + 1] = out_offsets[i] + out_deg[i];
            in_offsets[i + 1] = in_offsets[i] + in_deg[i];
        }

        let mut out_edges = vec![0usize; m];
        let mut in_edges = vec![0usize; m];
        let mut out_cur = out_offsets[..n].to_vec();
        let mut in_cur = in_offsets[..n].to_vec();
        for eidx in 0..m {
            let u = edge_source[eidx];
            let v = edge_target[eidx];
            out_edges[out_cur[u]] = eidx;
            out_cur[u] += 1;
            in_edges[in_cur[v]] = eidx;
            in_cur[v] += 1;
        }

        Self {
            node_ids,
            node_to_idx,
            edge_ids,
            edge_to_idx,
            edge_source,
            edge_target,
            out_offsets,
            out_edges,
            in_offsets,
            in_edges,
            base_cost_sec,
            cap_per_sec,
            flow_per_sec,
            storage_limit,
            headway_buffer_sec,
        }
    }

    #[inline]
    pub fn outgoing_edges(&self, u: usize) -> &[usize] {
        &self.out_edges[self.out_offsets[u]..self.out_offsets[u + 1]]
    }

    #[inline]
    pub fn incoming_edges(&self, v: usize) -> &[usize] {
        &self.in_edges[self.in_offsets[v]..self.in_offsets[v + 1]]
    }
}

/// The most ids in [`CascadePrediction::causal_path`].
pub const MAX_CAUSAL_PATH: usize = 65;

/// The ids from the disruption to `last`, following `parent`. `root` is the entity the
/// disruption named, which for a node is not the edge the chain starts on.
fn causal_path(
    last: usize,
    root: Option<u64>,
    parent: impl Fn(usize) -> Option<usize>,
    edge_id: impl Fn(usize) -> u64,
) -> Vec<u64> {
    let mut chain = Vec::with_capacity(8);
    let mut cur = Some(last);
    while let Some(step) = cur {
        chain.push(edge_id(step));
        cur = parent(step);
        if chain.len() == MAX_CAUSAL_PATH {
            break;
        }
    }
    if let Some(root) = root {
        if cur.is_some() || chain.last() != Some(&root) {
            chain.truncate(MAX_CAUSAL_PATH - 1);
            chain.push(root);
        }
    }
    chain.reverse();
    chain
}

/// [`causal_path`] where each edge has one parent, and `root_entity` was copied from the parent
/// when that was set.
fn reconstruct_edge_causal_path(
    net: &CascadeNetwork,
    parent_edge: &[Option<usize>],
    root_entity: &[Option<u64>],
    eidx: usize,
) -> Vec<u64> {
    causal_path(eidx, root_entity[eidx], |e| parent_edge[e], |e| net.edge_ids[e])
}

#[derive(Clone, Copy)]
struct ResolvedEdgeDisruption {
    edge_idx: usize,
    root_entity_id: u64,
    kind: DisruptionKind,
    value: f64,
    start_sec: f64,
    end_sec: f64,
}

fn expand_disruptions(
    net: &CascadeNetwork,
    disruptions: &[CascadeDisruption],
) -> Vec<ResolvedEdgeDisruption> {
    let mut out = Vec::new();
    for d in disruptions {
        let start_sec = if d.start_ms <= 0 {
            0.0
        } else {
            (d.start_ms as f64) * 1e-3
        };
        let end_sec = if d.duration_ms <= 0 {
            f64::INFINITY
        } else {
            start_sec + (d.duration_ms as f64) * 1e-3
        };
        match d.target_kind {
            CascadeEntityKind::Edge => {
                if let Some(&eidx) = net.edge_to_idx.get(&d.target_id) {
                    out.push(ResolvedEdgeDisruption {
                        edge_idx: eidx,
                        root_entity_id: d.target_id,
                        kind: d.kind,
                        value: d.value,
                        start_sec,
                        end_sec,
                    });
                }
            }
            CascadeEntityKind::Node => {
                // A disrupted station / hub / port degrades all incoming & outgoing corridors!
                if let Some(&nidx) = net.node_to_idx.get(&d.target_id) {
                    for &eidx in net
                        .incoming_edges(nidx)
                        .iter()
                        .chain(net.outgoing_edges(nidx).iter())
                    {
                        out.push(ResolvedEdgeDisruption {
                            edge_idx: eidx,
                            root_entity_id: d.target_id,
                            kind: d.kind,
                            value: d.value,
                            start_sec,
                            end_sec,
                        });
                    }
                }
            }
        }
    }
    out
}

/// How many edges are worked through between two calls to `should_stop`.
const STOP_CHECK_EVERY: usize = 8_192;

/// Run a deterministic multi-horizon cascade rollout over `net`.
///
/// The work grows with the last horizon; a caller taking horizons from a user
/// should bound them, or use [`simulate_cascade_until`].
pub fn simulate_cascade(
    net: &CascadeNetwork,
    disruptions: &[CascadeDisruption],
    config: &CascadeConfig,
) -> Vec<CascadePrediction> {
    simulate_cascade_until(net, disruptions, config, &|_| false).unwrap_or_default()
}

/// [`simulate_cascade`], asking `should_stop` as it goes and returning `None`
/// once it says yes. `should_stop` is told how many delay waves and rows are held, which
/// only `HeadwayKnockon` can run up; the other models say 0.
pub fn simulate_cascade_until(
    net: &CascadeNetwork,
    disruptions: &[CascadeDisruption],
    config: &CascadeConfig,
    should_stop: &dyn Fn(usize) -> bool,
) -> Option<Vec<CascadePrediction>> {
    let m = net.edge_ids.len();
    if m == 0 {
        return Some(Vec::new());
    }
    let mut horizons = if config.horizons_sec.is_empty() {
        vec![300, 900, 1800, 3600]
    } else {
        config.horizons_sec.clone()
    };
    horizons.sort_unstable();
    horizons.dedup();

    match config.model {
        CascadeModel::BprSpillback => {
            simulate_bpr_spillback(net, disruptions, config, &horizons, should_stop)
        }
        CascadeModel::HeadwayKnockon => {
            simulate_headway_knockon(net, disruptions, config, &horizons, should_stop)
        }
        CascadeModel::ThresholdLoadRedistribution => {
            simulate_threshold_redistribution(net, disruptions, config, &horizons, should_stop)
        }
    }
}

fn simulate_bpr_spillback(
    net: &CascadeNetwork,
    disruptions: &[CascadeDisruption],
    config: &CascadeConfig,
    horizons: &[u64],
    should_stop: &dyn Fn(usize) -> bool,
) -> Option<Vec<CascadePrediction>> {
    let m = net.edge_ids.len();
    let n = net.node_ids.len();
    let max_h = *horizons.last().unwrap_or(&3600) as f64;
    let dt = config.step_sec.clamp(1.0, 300.0);

    let resolved = expand_disruptions(net, disruptions);
    let mut edge_disruptions: HashMap<usize, Vec<ResolvedEdgeDisruption>> = HashMap::new();
    for rd in &resolved {
        edge_disruptions.entry(rd.edge_idx).or_default().push(*rd);
    }

    let mut queue = vec![0.0_f64; m];
    let mut delay_sec = vec![0.0_f64; m];
    let mut util_pct = vec![0.0_f64; m];
    let mut cum_affected = vec![0.0_f64; m];
    let mut state = vec![CascadeState::Normal; m];
    let mut onset_sec: Vec<Option<f64>> = vec![None; m];
    let mut parent_edge: Vec<Option<usize>> = vec![None; m];
    let mut root_entity: Vec<Option<u64>> = vec![None; m];

    // Active-cone frontier keeps sparse regional disruptions O(|cone|) on 100K-edge graphs!
    let mut in_active = vec![false; m];
    let mut active_list: Vec<usize> = Vec::new();
    for (eidx, (&f, &c)) in net.flow_per_sec.iter().zip(net.cap_per_sec.iter()).enumerate() {
        if f > c {
            in_active[eidx] = true;
            active_list.push(eidx);
            onset_sec[eidx] = Some(0.0);
            root_entity[eidx] = Some(net.edge_ids[eidx]);
        }
    }

    // Track node-level spillback throttle factor `theta_node in [0.0, 1.0]` (`1.0` = unthrottled).
    let mut node_throttle = vec![1.0_f64; n];
    let mut node_blocker_edge: Vec<Option<usize>> = vec![None; n];
    let mut dirty_nodes: Vec<usize> = Vec::new();

    let mut results = Vec::new();
    let mut h_idx = 0usize;
    let mut t = 0.0_f64;

    while t < max_h - 1e-9 && h_idx < horizons.len() {
        if should_stop(0) {
            return None;
        }
        let next_h = horizons[h_idx] as f64;
        let step = dt.min(next_h - t);

        // 1. Activate any primary disruptions whose window has started.
        for rd in &resolved {
            if rd.start_sec <= t + 1e-9 && t < rd.end_sec {
                if !in_active[rd.edge_idx] {
                    in_active[rd.edge_idx] = true;
                    active_list.push(rd.edge_idx);
                }
                if onset_sec[rd.edge_idx].is_none() {
                    onset_sec[rd.edge_idx] = Some(t);
                    root_entity[rd.edge_idx] = Some(rd.root_entity_id);
                }
            }
        }

        // 2. Compute junction spillback throttle from active edges whose queue >= 85% of storage_limit.
        for &u in &dirty_nodes {
            node_throttle[u] = 1.0;
            node_blocker_edge[u] = None;
        }
        dirty_nodes.clear();

        let mut newly_woken: Vec<usize> = Vec::new();
        for &eidx in &active_list {
            let occ = queue[eidx] / net.storage_limit[eidx];
            if occ >= 0.85 {
                let u = net.edge_source[eidx];
                // Linear ramp from 1.0 at 85% storage occupancy down to 0.0 at 100% storage limit.
                let theta = ((1.0 - occ) / 0.15).clamp(0.0, 1.0);
                if node_blocker_edge[u].is_none() {
                    dirty_nodes.push(u);
                }
                if theta < node_throttle[u] {
                    node_throttle[u] = theta;
                    node_blocker_edge[u] = Some(eidx);
                }
                // Wake upstream edges entering junction `u` when spillback throttles `u`!
                for &up_e in net.incoming_edges(u) {
                    if !in_active[up_e] && net.flow_per_sec[up_e] > 0.0 {
                        in_active[up_e] = true;
                        newly_woken.push(up_e);
                        if onset_sec[up_e].is_none() {
                            onset_sec[up_e] = Some(t);
                            parent_edge[up_e] = Some(eidx);
                            root_entity[up_e] = root_entity[eidx];
                        }
                    }
                }
            }
        }
        active_list.extend(newly_woken);

        // 3. Advance queue conservation & BPR travel delay on all active edges.
        for (done, &eidx) in active_list.iter().enumerate() {
            if done % STOP_CHECK_EVERY == STOP_CHECK_EVERY - 1 && should_stop(0) {
                return None;
            }
            let mut cap_mult = 1.0_f64;
            let mut added_delay = 0.0_f64;
            if let Some(rds) = edge_disruptions.get(&eidx) {
                for rd in rds {
                    if rd.start_sec <= t + 1e-9 && t < rd.end_sec {
                        match rd.kind {
                            DisruptionKind::Closed => cap_mult = 0.0,
                            DisruptionKind::CapacityFactor => {
                                cap_mult = cap_mult.min(rd.value.clamp(0.0, 1.0));
                            }
                            DisruptionKind::AddedDelaySec => {
                                added_delay += rd.value.max(0.0);
                            }
                        }
                    }
                }
            }

            let v = net.edge_target[eidx];
            let downstream_theta = node_throttle[v];
            if downstream_theta < 1.0 && onset_sec[eidx].is_none() {
                onset_sec[eidx] = Some(t);
                parent_edge[eidx] = node_blocker_edge[v];
                root_entity[eidx] = node_blocker_edge[v].and_then(|b| root_entity[b]);
            }

            let eff_cap_sec = net.cap_per_sec[eidx] * cap_mult * downstream_theta;
            let inflow_sec = net.flow_per_sec[eidx];

            // Exact cell-transmission mass conservation:
            // available = Q(t) + inflow * step; discharged = min(available, eff_cap * step);
            // Q(t + step) = available - discharged.
            let available = queue[eidx] + inflow_sec * step;
            let max_discharge = eff_cap_sec * step;
            let discharged = available.min(max_discharge);
            let q_next = (available - discharged).max(0.0);
            queue[eidx] = q_next;

            let nom_cap = net.cap_per_sec[eidx].max(1e-9);
            let util_ratio = if eff_cap_sec <= 1e-9 {
                if inflow_sec > 0.0 || q_next > 0.0 {
                    9.99
                } else {
                    0.0
                }
            } else {
                inflow_sec / eff_cap_sec
            };
            util_pct[eidx] = (util_ratio * 100.0).min(999.9);

            // BPR congestion curve + queue discharge wait time.
            let bpr_extra = if util_ratio > 0.01 {
                net.base_cost_sec[eidx]
                    * config.bpr_alpha
                    * util_ratio.min(10.0).powf(config.bpr_beta)
            } else {
                0.0
            };
            let discharge_denom = eff_cap_sec.max(0.05 * nom_cap);
            let queue_wait = q_next / discharge_denom;
            delay_sec[eidx] = added_delay + bpr_extra + queue_wait;

            if delay_sec[eidx] > 1.0 || q_next > 1e-6 {
                cum_affected[eidx] += inflow_sec * step;
            }

            let blocked_by_spillback =
                (downstream_theta <= 0.05 && q_next > 1e-6) || q_next >= net.storage_limit[eidx];
            state[eidx] = if cap_mult == 0.0 || blocked_by_spillback {
                CascadeState::SpillbackBlocked
            } else if delay_sec[eidx] >= 5.0 || util_ratio >= 0.85 || q_next > 1e-3 {
                CascadeState::Congested
            } else {
                CascadeState::Normal
            };
        }

        t += step;
        while h_idx < horizons.len() && (horizons[h_idx] as f64) <= t + 1e-9 {
            let h = horizons[h_idx];
            emit_horizon_snapshot(
                net,
                h,
                config.include_normal,
                &active_list,
                &in_active,
                &delay_sec,
                &util_pct,
                &queue,
                &state,
                &onset_sec,
                &cum_affected,
                &parent_edge,
                &root_entity,
                &mut results,
            );
            h_idx += 1;
        }
    }

    Some(results)
}

/// One way a disruption's delay reaches one edge.
struct Wave {
    edge: usize,
    /// The wave it came from, in the same list; `None` on a disrupted edge.
    parent: Option<usize>,
    /// The entity the disruption named.
    root: u64,
    arrival_sec: f64,
    delay: f64,
    /// When the delay starts to recover.
    end_sec: f64,
}

impl Wave {
    /// The delay left at `at_sec`: 10 seconds of it are recovered every minute after `end_sec`.
    fn delay_at(&self, at_sec: f64) -> f64 {
        if at_sec <= self.end_sec {
            self.delay
        } else {
            (self.delay - (at_sec - self.end_sec) * (10.0 / 60.0)).max(0.0)
        }
    }
}

/// Queue order for [`knockon_waves`]: earliest arrival first, then the larger delay, then the
/// later end. `f64::to_bits` orders non-negative floats as the numbers do. The last two fields
/// are the edge and the parent wave (`usize::MAX` for none).
type QueuedWave = (Reverse<u64>, u64, u64, Reverse<usize>, Reverse<usize>);

/// Follow every disruption's delay downstream until the buffers absorb it or
/// `last_horizon` is reached.
///
/// An edge keeps, for each disruption, every wave that brings more delay than all the waves
/// before it: one that arrives later by a way with smaller buffers raises the delay from
/// then on, and one that brings no more changes nothing. Delay only shrinks on the way, so a
/// wave coming back round a loop is always of the second kind and ends there.
///
/// Cost: `O(W * d * log(W * d))` for `W` waves kept and `d` edges leaving a node. `W` is about
/// the number of edges reached when ways differ little, but has no useful bound in general: a
/// row of `k` junctions with two ways each can bring `2^k` waves, each later and larger than
/// the last. `should_stop` is therefore told how many waves are held, at least once in every
/// [`STOP_CHECK_EVERY`] edges looked at, so a caller can limit memory as well as time.
fn knockon_waves(
    net: &CascadeNetwork,
    disruptions: &[CascadeDisruption],
    last_horizon: f64,
    should_stop: &dyn Fn(usize) -> bool,
) -> Option<Vec<Wave>> {
    let m = net.edge_ids.len();
    let mut waves: Vec<Wave> = Vec::new();
    let mut looked_at = 0usize;
    // Per edge, for the disruption at hand: the largest delay kept so far, and the
    // arrival, delay and end of the largest one queued.
    let mut kept = vec![0.0_f64; m];
    let mut queued = vec![(f64::INFINITY, 0.0_f64, 0.0_f64); m];
    let mut touched: Vec<usize> = Vec::new();

    for disruption in disruptions {
        for edge in touched.drain(..) {
            kept[edge] = 0.0;
            queued[edge] = (f64::INFINITY, 0.0, 0.0);
        }
        let mut queue: BinaryHeap<QueuedWave> = BinaryHeap::new();
        for rd in expand_disruptions(net, std::slice::from_ref(disruption)) {
            let delay = match rd.kind {
                DisruptionKind::AddedDelaySec => rd.value.max(0.0),
                DisruptionKind::Closed => 1_800.0,
                DisruptionKind::CapacityFactor => (1.0 - rd.value.clamp(0.0, 1.0)) * 900.0,
            };
            if delay > 0.5 && rd.start_sec <= last_horizon {
                touched.push(rd.edge_idx);
                queue.push((
                    Reverse(rd.start_sec.to_bits()),
                    delay.to_bits(),
                    rd.end_sec.to_bits(),
                    Reverse(rd.edge_idx),
                    Reverse(usize::MAX),
                ));
            }
        }

        while let Some((Reverse(arrival), delay, end, Reverse(edge), Reverse(parent))) = queue.pop() {
            looked_at += 1;
            if looked_at.is_multiple_of(STOP_CHECK_EVERY) && should_stop(waves.len() + queue.len()) {
                return None;
            }
            let (arrival_sec, delay, end_sec) =
                (f64::from_bits(arrival), f64::from_bits(delay), f64::from_bits(end));
            if delay <= kept[edge] {
                continue;
            }
            kept[edge] = delay;
            let this = waves.len();
            let parent = (parent != usize::MAX).then_some(parent);
            waves.push(Wave {
                edge,
                parent,
                root: disruption.target_id,
                arrival_sec,
                delay,
                end_sec,
            });

            let arrives = arrival_sec + net.base_cost_sec[edge];
            if arrives > last_horizon {
                continue;
            }
            for &next in net.outgoing_edges(net.edge_target[edge]) {
                looked_at += 1;
                if looked_at.is_multiple_of(STOP_CHECK_EVERY)
                    && should_stop(waves.len() + queue.len())
                {
                    return None;
                }
                let next_delay = delay - net.headway_buffer_sec[next];
                if next_delay <= 0.5 || next_delay <= kept[next] {
                    continue;
                }
                let next_end = end_sec + next_delay;
                let (q_arrival, q_delay, q_end) = queued[next];
                if q_arrival <= arrives
                    && q_delay >= next_delay
                    && (q_arrival < arrives || q_delay > next_delay || q_end >= next_end)
                {
                    continue;
                }
                if next_delay >= q_delay {
                    queued[next] = (arrives, next_delay, next_end);
                }
                if q_arrival.is_infinite() {
                    touched.push(next);
                }
                queue.push((
                    Reverse(arrives.to_bits()),
                    next_delay.to_bits(),
                    next_end.to_bits(),
                    Reverse(next),
                    Reverse(this),
                ));
            }
        }
    }
    Some(waves)
}

/// Report, at each horizon, the wave with the most delay left on each edge among those that
/// have arrived by then, whichever disruption it is from; of equal ones the earliest.
fn simulate_headway_knockon(
    net: &CascadeNetwork,
    disruptions: &[CascadeDisruption],
    config: &CascadeConfig,
    horizons: &[u64],
    should_stop: &dyn Fn(usize) -> bool,
) -> Option<Vec<CascadePrediction>> {
    let m = net.edge_ids.len();
    let last_horizon = horizons.last().copied().unwrap_or(3_600) as f64;
    let waves = knockon_waves(net, disruptions, last_horizon, should_stop)?;

    // Waves by edge: those of `edge` are `by_edge[offsets[edge]..offsets[edge + 1]]`.
    let mut offsets = vec![0usize; m + 1];
    for w in &waves {
        offsets[w.edge + 1] += 1;
    }
    for e in 0..m {
        offsets[e + 1] += offsets[e];
    }
    let mut by_edge = vec![0usize; waves.len()];
    let mut next_slot = offsets.clone();
    for (i, w) in waves.iter().enumerate() {
        by_edge[next_slot[w.edge]] = i;
        next_slot[w.edge] += 1;
    }

    let mut results = Vec::new();
    let mut looked_at = 0usize;
    for &h in horizons {
        let hf = h as f64;
        for eidx in 0..m {
            looked_at += 1;
            if looked_at.is_multiple_of(STOP_CHECK_EVERY) && should_stop(waves.len() + results.len()) {
                return None;
            }
            let mut worst: Option<(usize, f64)> = None;
            for &i in &by_edge[offsets[eidx]..offsets[eidx + 1]] {
                looked_at += 1;
                if looked_at.is_multiple_of(STOP_CHECK_EVERY)
                    && should_stop(waves.len() + results.len())
                {
                    return None;
                }
                if waves[i].arrival_sec > hf {
                    continue;
                }
                let left = waves[i].delay_at(hf);
                if worst.is_none_or(|(w, most)| {
                    left > most || (left == most && waves[i].arrival_sec < waves[w].arrival_sec)
                }) {
                    worst = Some((i, left));
                }
            }
            let base_util_pct =
                ((net.flow_per_sec[eidx] / net.cap_per_sec[eidx].max(1e-9)) * 100.0).min(999.9);
            let Some((wave, cur_delay)) = worst else {
                if config.include_normal {
                    results.push(CascadePrediction {
                        entity_id: net.edge_ids[eidx],
                        entity_kind: CascadeEntityKind::Edge,
                        horizon_sec: h,
                        predicted_delay_sec: 0.0,
                        utilization_pct: base_util_pct,
                        queue_len: 0.0,
                        state: CascadeState::Normal,
                        onset_sec: 0.0,
                        affected_agents: 0.0,
                        causal_path: Vec::new(),
                    });
                }
                continue;
            };
            if cur_delay <= 0.5 && !config.include_normal {
                continue;
            }
            let onset_sec = waves[wave].arrival_sec;
            let q_trains = cur_delay * net.flow_per_sec[eidx];
            let st = if q_trains >= net.storage_limit[eidx] || cur_delay >= 900.0 {
                CascadeState::SpillbackBlocked
            } else if cur_delay >= 15.0 {
                CascadeState::Congested
            } else {
                CascadeState::Normal
            };
            results.push(CascadePrediction {
                entity_id: net.edge_ids[eidx],
                entity_kind: CascadeEntityKind::Edge,
                horizon_sec: h,
                predicted_delay_sec: cur_delay,
                utilization_pct: (base_util_pct * (1.0 + cur_delay / 600.0)).min(999.9),
                queue_len: q_trains,
                state: st,
                onset_sec,
                affected_agents: net.flow_per_sec[eidx] * (hf - onset_sec).max(0.0),
                causal_path: causal_path(
                    wave,
                    Some(waves[wave].root),
                    |w| waves[w].parent,
                    |w| net.edge_ids[waves[w].edge],
                ),
            });
        }
    }

    Some(results)
}

fn simulate_threshold_redistribution(
    net: &CascadeNetwork,
    disruptions: &[CascadeDisruption],
    config: &CascadeConfig,
    horizons: &[u64],
    should_stop: &dyn Fn(usize) -> bool,
) -> Option<Vec<CascadePrediction>> {
    let m = net.edge_ids.len();
    let resolved = expand_disruptions(net, disruptions);
    let mut results = Vec::new();

    for &h in horizons {
        let hf = h as f64;
        let mut eff_cap = net.cap_per_sec.clone();
        let mut cur_flow = net.flow_per_sec.clone();
        let mut tripped = vec![false; m];
        let mut onset = vec![None; m];
        let mut parent_edge: Vec<Option<usize>> = vec![None; m];
        let mut root_entity: Vec<Option<u64>> = vec![None; m];

        // Seed primary outages / capacity drops active by horizon `hf`.
        for rd in &resolved {
            if rd.start_sec <= hf && hf <= rd.end_sec {
                match rd.kind {
                    DisruptionKind::Closed => {
                        eff_cap[rd.edge_idx] = 0.0;
                        tripped[rd.edge_idx] = true;
                        onset[rd.edge_idx] = Some(rd.start_sec);
                        root_entity[rd.edge_idx] = Some(rd.root_entity_id);
                    }
                    DisruptionKind::CapacityFactor => {
                        eff_cap[rd.edge_idx] *= rd.value.clamp(0.0, 1.0);
                        onset[rd.edge_idx] = Some(rd.start_sec);
                        root_entity[rd.edge_idx] = Some(rd.root_entity_id);
                    }
                    DisruptionKind::AddedDelaySec => {
                        onset[rd.edge_idx] = Some(rd.start_sec);
                        root_entity[rd.edge_idx] = Some(rd.root_entity_id);
                    }
                }
            }
        }

        // Iteratively trip overloaded edges and redistribute displaced load across surviving
        // parallel/sibling outgoing corridors from the same source hub `u`!
        let max_waves = (hf / 60.0).ceil() as usize;
        let mut redistributed_from = vec![false; m];
        for wave in 0..max_waves.clamp(1, 32) {
            let wave_time = (wave as f64) * 60.0;
            if wave_time > hf {
                break;
            }
            if should_stop(0) {
                return None;
            }
            let mut any_new_trip = false;
            for eidx in 0..m {
                if !tripped[eidx] && cur_flow[eidx] > eff_cap[eidx] + 1e-12 {
                    tripped[eidx] = true;
                    if onset[eidx].is_none() {
                        onset[eidx] = Some(wave_time);
                    }
                    any_new_trip = true;
                }
            }
            for eidx in 0..m {
                if tripped[eidx] && !redistributed_from[eidx] {
                    redistributed_from[eidx] = true;
                    let displaced = (cur_flow[eidx] - eff_cap[eidx]).max(0.0);
                    cur_flow[eidx] = eff_cap[eidx];
                    if displaced <= 1e-12 {
                        continue;
                    }
                    let u = net.edge_source[eidx];
                    let siblings: Vec<usize> = net
                        .outgoing_edges(u)
                        .iter()
                        .copied()
                        .filter(|&sib| !tripped[sib] && eff_cap[sib] > 1e-12)
                        .collect();
                    if siblings.is_empty() {
                        // Unserved / shed load stays queued at `eidx`.
                        continue;
                    }
                    let total_sib_cap: f64 = siblings.iter().map(|&s| eff_cap[s]).sum();
                    for sib in siblings {
                        let share = displaced * (eff_cap[sib] / total_sib_cap);
                        cur_flow[sib] += share;
                        if onset[sib].is_none() {
                            onset[sib] = Some((wave_time + 30.0).min(hf));
                            parent_edge[sib] = Some(eidx);
                            // An edge overloaded from the start has no disruption above it.
                            root_entity[sib] = root_entity[eidx].or(Some(net.edge_ids[eidx]));
                        }
                    }
                    any_new_trip = true;
                }
            }
            if !any_new_trip {
                break;
            }
        }

        for eidx in 0..m {
            let impacted =
                tripped[eidx] || onset[eidx].is_some() || (cur_flow[eidx] - net.flow_per_sec[eidx]).abs() > 1e-9;
            if !impacted && !config.include_normal {
                continue;
            }
            let util_ratio = if eff_cap[eidx] <= 1e-12 {
                if tripped[eidx] { 9.99 } else { 0.0 }
            } else {
                cur_flow[eidx] / eff_cap[eidx]
            };
            let st = if tripped[eidx] {
                CascadeState::SpillbackBlocked
            } else if util_ratio >= 0.85 || impacted {
                CascadeState::Congested
            } else {
                CascadeState::Normal
            };
            let delay = if tripped[eidx] {
                (hf - onset[eidx].unwrap_or(0.0)).max(60.0)
            } else if util_ratio > 0.01 {
                net.base_cost_sec[eidx] * config.bpr_alpha * util_ratio.min(10.0).powf(config.bpr_beta)
            } else {
                0.0
            };
            let shed_queue = if tripped[eidx] {
                (net.flow_per_sec[eidx] - eff_cap[eidx]).max(0.0)
                    * (hf - onset[eidx].unwrap_or(0.0)).max(0.0)
            } else {
                0.0
            };
            results.push(CascadePrediction {
                entity_id: net.edge_ids[eidx],
                entity_kind: CascadeEntityKind::Edge,
                horizon_sec: h,
                predicted_delay_sec: delay,
                utilization_pct: (util_ratio * 100.0).min(999.9),
                queue_len: shed_queue,
                state: st,
                onset_sec: onset[eidx].unwrap_or(0.0),
                affected_agents: cur_flow[eidx] * (hf - onset[eidx].unwrap_or(0.0)).max(0.0) + shed_queue,
                causal_path: if impacted {
                    reconstruct_edge_causal_path(net, &parent_edge, &root_entity, eidx)
                } else {
                    Vec::new()
                },
            });
        }
    }

    Some(results)
}

#[allow(clippy::too_many_arguments)]
fn emit_horizon_snapshot(
    net: &CascadeNetwork,
    horizon_sec: u64,
    include_normal: bool,
    active_list: &[usize],
    in_active: &[bool],
    delay_sec: &[f64],
    util_pct: &[f64],
    queue: &[f64],
    state: &[CascadeState],
    onset_sec: &[Option<f64>],
    cum_affected: &[f64],
    parent_edge: &[Option<usize>],
    root_entity: &[Option<u64>],
    out: &mut Vec<CascadePrediction>,
) {
    if include_normal {
        for eidx in 0..net.edge_ids.len() {
            if in_active[eidx] {
                out.push(CascadePrediction {
                    entity_id: net.edge_ids[eidx],
                    entity_kind: CascadeEntityKind::Edge,
                    horizon_sec,
                    predicted_delay_sec: delay_sec[eidx],
                    utilization_pct: util_pct[eidx],
                    queue_len: queue[eidx],
                    state: state[eidx],
                    onset_sec: onset_sec[eidx].unwrap_or(0.0),
                    affected_agents: cum_affected[eidx],
                    causal_path: reconstruct_edge_causal_path(
                        net,
                        parent_edge,
                        root_entity,
                        eidx,
                    ),
                });
            } else {
                let base_u =
                    ((net.flow_per_sec[eidx] / net.cap_per_sec[eidx].max(1e-9)) * 100.0).min(999.9);
                out.push(CascadePrediction {
                    entity_id: net.edge_ids[eidx],
                    entity_kind: CascadeEntityKind::Edge,
                    horizon_sec,
                    predicted_delay_sec: 0.0,
                    utilization_pct: base_u,
                    queue_len: 0.0,
                    state: CascadeState::Normal,
                    onset_sec: 0.0,
                    affected_agents: 0.0,
                    causal_path: Vec::new(),
                });
            }
        }
    } else {
        let mut sorted_active = active_list.to_vec();
        sorted_active.sort_unstable();
        for eidx in sorted_active {
            if state[eidx] == CascadeState::Normal && delay_sec[eidx] < 1.0 && queue[eidx] < 1e-3 {
                continue;
            }
            out.push(CascadePrediction {
                entity_id: net.edge_ids[eidx],
                entity_kind: CascadeEntityKind::Edge,
                horizon_sec,
                predicted_delay_sec: delay_sec[eidx],
                utilization_pct: util_pct[eidx],
                queue_len: queue[eidx],
                state: state[eidx],
                onset_sec: onset_sec[eidx].unwrap_or(0.0),
                affected_agents: cum_affected[eidx],
                causal_path: reconstruct_edge_causal_path(net, parent_edge, root_entity, eidx),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_model_ends_when_told_to_stop() {
        let edge = |edge_id, source_node_id, target_node_id| CascadeEdgeSpec {
            edge_id,
            source_node_id,
            target_node_id,
            base_cost_sec: 60.0,
            capacity_per_hr: 1800.0,
            flow_per_hr: 900.0,
            storage_limit: 100.0,
            headway_buffer_sec: 0.0,
        };
        let specs: Vec<_> = (0..20_000).map(|i| edge(i, i, i + 1)).collect();
        let net = CascadeNetwork::from_edges(&[], &specs);
        let cut = [CascadeDisruption {
            target_id: 0,
            target_kind: CascadeEntityKind::Edge,
            kind: DisruptionKind::Closed,
            value: 0.0,
            start_ms: 0,
            duration_ms: 0,
        }];
        for model in [
            CascadeModel::BprSpillback,
            CascadeModel::HeadwayKnockon,
            CascadeModel::ThresholdLoadRedistribution,
        ] {
            let config = CascadeConfig {
                model,
                horizons_sec: vec![2_592_000],
                ..Default::default()
            };
            assert_eq!(simulate_cascade_until(&net, &cut, &config, &|_| true), None, "{model:?}");
        }
    }

    /// 2 -> 4 -> 5 reaches the last edge at 120 s. 2 -> 3 -> 4 -> 5 reaches it at 180 s,
    /// one hop later, so it is not what that edge sees first.
    #[test]
    fn a_longer_way_round_does_not_add_its_delay() {
        let specs: Vec<_> = [(1, 2), (2, 3), (2, 4), (3, 4), (4, 5)]
            .into_iter()
            .zip(1..)
            .map(|((source_node_id, target_node_id), edge_id)| CascadeEdgeSpec {
                edge_id,
                source_node_id,
                target_node_id,
                base_cost_sec: 60.0,
                capacity_per_hr: 1800.0,
                flow_per_hr: 900.0,
                storage_limit: 100.0,
                headway_buffer_sec: 0.0,
            })
            .collect();
        let late = [CascadeDisruption {
            target_id: 1,
            target_kind: CascadeEntityKind::Edge,
            kind: DisruptionKind::AddedDelaySec,
            value: 600.0,
            start_ms: 0,
            duration_ms: 0,
        }];
        let config = CascadeConfig {
            model: CascadeModel::HeadwayKnockon,
            horizons_sec: vec![3_600],
            ..Default::default()
        };
        let out = simulate_cascade(&CascadeNetwork::from_edges(&[], &specs), &late, &config);
        let last = out.iter().find(|p| p.entity_id == 5).unwrap();
        assert_eq!(last.onset_sec, 120.0);
        assert!((last.predicted_delay_sec - 600.0).abs() < 1e-9, "{last:?}");
    }

    /// Buffers only absorb delay, so no edge downstream is later than the one that
    /// caused it, however far the wave runs and however busy the line is.
    #[test]
    fn a_headway_delay_never_grows_downstream() {
        let specs: Vec<_> = (1..=50u64)
            .map(|i| CascadeEdgeSpec {
                edge_id: i,
                source_node_id: i,
                target_node_id: i + 1,
                base_cost_sec: 30.0,
                capacity_per_hr: 1800.0,
                flow_per_hr: 1800.0,
                storage_limit: 100.0,
                headway_buffer_sec: 10.0,
            })
            .collect();
        let late = [CascadeDisruption {
            target_id: 1,
            target_kind: CascadeEntityKind::Edge,
            kind: DisruptionKind::AddedDelaySec,
            value: 600.0,
            start_ms: 0,
            duration_ms: 3_600_000,
        }];
        let config = CascadeConfig {
            model: CascadeModel::HeadwayKnockon,
            horizons_sec: vec![3_600],
            ..Default::default()
        };
        let out = simulate_cascade(&CascadeNetwork::from_edges(&[], &specs), &late, &config);
        assert_eq!(out.len(), 50);
        for p in &out {
            let expected = 600.0 - 10.0 * (p.entity_id - 1) as f64;
            assert!((p.predicted_delay_sec - expected).abs() < 1e-9, "{p:?}");
        }
    }

    /// Every junction offers a short way with a buffer and a long way without, sized so that
    /// each of the `2^30` ways through arrives later and larger than the last.
    #[test]
    fn waves_that_multiply_are_reported_to_the_caller_as_they_do() {
        let ways = |i: u64| [(1.0, (1u64 << i) as f64), (1.0 + (1u64 << i) as f64, 0.0)];
        let specs: Vec<_> = (0..30u64)
            .flat_map(|i| ways(i).map(|way| (i, way)))
            .zip(1..)
            .map(|((i, (base_cost_sec, headway_buffer_sec)), edge_id)| CascadeEdgeSpec {
                edge_id,
                source_node_id: i,
                target_node_id: i + 1,
                base_cost_sec,
                capacity_per_hr: 1800.0,
                flow_per_hr: 900.0,
                storage_limit: 100.0,
                headway_buffer_sec,
            })
            .collect();
        let late = [CascadeDisruption {
            target_id: 2,
            target_kind: CascadeEntityKind::Edge,
            kind: DisruptionKind::AddedDelaySec,
            value: (1u64 << 32) as f64,
            start_ms: 0,
            duration_ms: 0,
        }];
        let config = CascadeConfig {
            model: CascadeModel::HeadwayKnockon,
            horizons_sec: vec![1 << 40],
            ..Default::default()
        };
        let most = std::cell::Cell::new(0);
        let out = simulate_cascade_until(&CascadeNetwork::from_edges(&[], &specs), &late, &config, &|held| {
            most.set(held);
            held > 100_000
        });
        assert_eq!(out, None);
        // One wave looked at queues at most two, so it cannot have run far past the limit.
        assert!(most.get() < 100_000 + 2 * STOP_CHECK_EVERY, "{}", most.get());
    }

    #[test]
    fn bpr_spillback_conserves_queue_mass_and_propagates_upstream() {
        // 3-link corridor 1 -> 2 -> 3 -> 4:
        // Edge 10 (1->2), Edge 20 (2->3), Edge 30 (3->4).
        // Each carries 1800 veh/hr (0.5 veh/s) with nominal capacity 3600 veh/hr (1.0 veh/s),
        // and tight ramp/block storage_limit = 60 vehicles on Edge 30.
        // Closing Edge 30 (`Closed`) fills Edge 30's 60-vehicle storage in 120s (`60 / 0.5`),
        // then spills back upstream across node 3 onto Edge 20, and then across node 2 onto Edge 10!
        let net = CascadeNetwork::from_edges(
            &[1, 2, 3, 4],
            &[
                CascadeEdgeSpec {
                    edge_id: 10,
                    source_node_id: 1,
                    target_node_id: 2,
                    base_cost_sec: 60.0,
                    capacity_per_hr: 3600.0,
                    flow_per_hr: 1800.0,
                    storage_limit: 60.0,
                    headway_buffer_sec: 0.0,
                },
                CascadeEdgeSpec {
                    edge_id: 20,
                    source_node_id: 2,
                    target_node_id: 3,
                    base_cost_sec: 60.0,
                    capacity_per_hr: 3600.0,
                    flow_per_hr: 1800.0,
                    storage_limit: 60.0,
                    headway_buffer_sec: 0.0,
                },
                CascadeEdgeSpec {
                    edge_id: 30,
                    source_node_id: 3,
                    target_node_id: 4,
                    base_cost_sec: 60.0,
                    capacity_per_hr: 3600.0,
                    flow_per_hr: 1800.0,
                    storage_limit: 60.0,
                    headway_buffer_sec: 0.0,
                },
            ],
        );

        let disruptions = vec![CascadeDisruption {
            target_id: 30,
            target_kind: CascadeEntityKind::Edge,
            kind: DisruptionKind::Closed,
            value: 0.0,
            start_ms: 0,
            duration_ms: 3_600_000,
        }];
        let cfg = CascadeConfig {
            model: CascadeModel::BprSpillback,
            horizons_sec: vec![120, 600],
            step_sec: 30.0,
            ..Default::default()
        };

        let preds = simulate_cascade(&net, &disruptions, &cfg);
        // At t = 120s, Edge 30 has accumulated exactly 0.5 veh/s * 120s = 60.0 queued vehicles!
        let p30_120 = preds
            .iter()
            .find(|p| p.entity_id == 30 && p.horizon_sec == 120)
            .expect("edge 30 at 120s");
        assert!((p30_120.queue_len - 60.0).abs() < 1e-6);
        assert_eq!(p30_120.state, CascadeState::SpillbackBlocked);

        // By t = 600s, spillback has propagated upstream from 30 -> 20 -> 10 with causal path [30, 20, 10]!
        let p10_600 = preds
            .iter()
            .find(|p| p.entity_id == 10 && p.horizon_sec == 600)
            .expect("upstream edge 10 impacted by spillback at 600s");
        assert!(p10_600.queue_len > 0.0);
        assert_eq!(p10_600.causal_path, vec![30, 20, 10]);
    }
}

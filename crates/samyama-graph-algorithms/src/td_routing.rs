//! Time-Dependent A*, Suurballe $k$ Edge-Disjoint Paths, and Ramalingam–Reps
//! Incremental Dynamic SSSP (`ALGO-14`, #2649).

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};

use crate::progress::Stopped;

/// How many nodes are settled between two calls to `should_stop`.
const STOP_CHECK_EVERY: usize = 4_096;

/// Time-dependent traversal profile $w_e(t)$ for one directed corridor edge.
#[derive(Debug, Clone)]
pub enum EdgeTimeProfile {
    /// Constant free-flow traversal duration in seconds.
    ConstantSec(f64),
    /// Piecewise-linear FIFO congestion curve `[(epoch_ms, travel_sec), ...]` sorted by `epoch_ms`.
    PiecewiseLinear(Vec<(i64, f64)>),
    /// Scheduled timetable trips (e.g. GTFS metro/rail): sorted `(depart_ms, arrive_ms)` pairs.
    TimetableTrips(Vec<(i64, i64)>),
    /// Periodic tidal / canal-lock opening window: opens at `first_open_ms + k * period_ms`
    /// for `open_duration_ms`, followed by `traverse_sec` transit.
    PeriodicWindow {
        first_open_ms: i64,
        period_ms: i64,
        open_duration_ms: i64,
        traverse_sec: f64,
    },
}

impl EdgeTimeProfile {
    /// Evaluate `(arrival_ms_at_target, wait_sec)` when departing source at `depart_ms`.
    /// Returns `None` if no valid departure exists at or after `depart_ms`.
    pub fn evaluate_arrival(&self, depart_ms: i64) -> Option<(i64, f64)> {
        match self {
            Self::ConstantSec(sec) => {
                let dur_ms = (sec.max(0.0) * 1_000.0).round() as i64;
                Some((depart_ms.saturating_add(dur_ms), 0.0))
            }
            Self::PiecewiseLinear(pts) => {
                // No points, no travel time: the edge cannot be taken.
                let &(first_ms, _) = pts.first()?;
                let sec = if depart_ms <= first_ms {
                    pts[0].1
                } else if depart_ms >= pts[pts.len() - 1].0 {
                    pts[pts.len() - 1].1
                } else {
                    let idx = pts.partition_point(|&(t, _)| t <= depart_ms);
                    let (t0, v0) = pts[idx - 1];
                    let (t1, v1) = pts[idx];
                    let span = (t1 - t0).max(1) as f64;
                    let frac = ((depart_ms - t0) as f64 / span).clamp(0.0, 1.0);
                    v0 + frac * (v1 - v0)
                };
                let dur_ms = (sec.max(0.0) * 1_000.0).round() as i64;
                Some((depart_ms.saturating_add(dur_ms), 0.0))
            }
            Self::TimetableTrips(trips) => {
                let idx = trips.partition_point(|&(dep, _)| dep < depart_ms);
                // The next trip to leave need not be the first to arrive: an express
                // can overtake it. Nothing arrives before it departs, so the search
                // ends at the first trip leaving after the best arrival so far.
                let mut best: Option<(i64, i64)> = None;
                for &(dep, arr) in &trips[idx..] {
                    if best.is_some_and(|(arrives, _)| dep >= arrives) {
                        break;
                    }
                    let arrives = arr.max(dep);
                    if best.is_none_or(|(sooner, _)| arrives < sooner) {
                        best = Some((arrives, dep));
                    }
                }
                let (arrives, dep) = best?;
                Some((arrives, (dep.saturating_sub(depart_ms) as f64) * 1e-3))
            }
            Self::PeriodicWindow {
                first_open_ms,
                period_ms,
                open_duration_ms,
                traverse_sec,
            } => {
                let p = (*period_ms).max(1);
                let open_dur = (*open_duration_ms).clamp(1, p);
                let wait_ms = if depart_ms <= *first_open_ms {
                    first_open_ms.saturating_sub(depart_ms)
                } else {
                    let phase = depart_ms.saturating_sub(*first_open_ms).rem_euclid(p);
                    if phase < open_dur {
                        0
                    } else {
                        p - phase
                    }
                };
                let enter_ms = depart_ms.saturating_add(wait_ms);
                let trav_ms = (traverse_sec.max(0.0) * 1_000.0).round() as i64;
                Some((enter_ms.saturating_add(trav_ms), (wait_ms as f64) * 1e-3))
            }
        }
    }

    /// Does leaving later ever arrive earlier? Only a piecewise curve can: one that falls by
    /// more than a second per second. [`td_astar`] keeps the earliest arrival at each node, so
    /// it needs every edge to answer yes here.
    pub fn is_fifo(&self) -> bool {
        let Self::PiecewiseLinear(pts) = self else {
            return true;
        };
        pts.windows(2).all(|w| {
            let falls_ms = (w[0].1.max(0.0) - w[1].1.max(0.0)) * 1_000.0;
            falls_ms <= w[1].0.saturating_sub(w[0].0) as f64 + 1e-6
        })
    }

    /// Lower bound on traversal time in seconds, which keeps the A* estimate admissible;
    /// infinite for an edge that cannot be taken.
    pub fn min_travel_sec(&self) -> f64 {
        match self {
            Self::ConstantSec(s) => s.max(0.0),
            Self::PiecewiseLinear(pts) => pts
                .iter()
                .map(|&(_, s)| s.max(0.0))
                .fold(f64::INFINITY, f64::min),
            Self::TimetableTrips(trips) => trips
                .iter()
                .map(|&(d, a)| ((a - d).max(0) as f64) * 1e-3)
                .fold(f64::INFINITY, f64::min),
            Self::PeriodicWindow { traverse_sec, .. } => traverse_sec.max(0.0),
        }
    }
}

/// Physical & capability attributes on one directed edge in [`TdRoutingGraph`].
#[derive(Debug, Clone)]
pub struct TdEdge {
    pub edge_id: u64,
    pub source: u64,
    pub target: u64,
    pub profile: EdgeTimeProfile,
    /// Optional vessel/channel draft limit in metres (`None` = unconstrained).
    pub max_draft_m: Option<f64>,
    /// Optional rail/bridge axle-load limit in tonnes (`None` = unconstrained).
    pub max_axle_load: Option<f64>,
    /// Whether the corridor is electrified.
    pub electrified: bool,
    /// Whether the corridor supports refrigerated / cold-chain reefer power/handling.
    pub cold_chain_capable: bool,
}

/// Vehicle capability & dynamic disruption mask for [`td_astar`].
#[derive(Debug, Clone, Default)]
pub struct TdQueryConfig {
    pub avoid_nodes: HashSet<u64>,
    pub avoid_edges: HashSet<u64>,
    pub required_draft_m: Option<f64>,
    pub required_axle_load: Option<f64>,
    pub electrified_only: bool,
    pub cold_chain_only: bool,
}

impl TdQueryConfig {
    #[inline]
    pub fn admits_edge(&self, edge: &TdEdge) -> bool {
        if !self.avoid_edges.is_empty() && self.avoid_edges.contains(&edge.edge_id) {
            return false;
        }
        if !self.avoid_nodes.is_empty()
            && (self.avoid_nodes.contains(&edge.source) || self.avoid_nodes.contains(&edge.target))
        {
            return false;
        }
        if let (Some(req_draft), Some(lim_draft)) = (self.required_draft_m, edge.max_draft_m) {
            if req_draft > lim_draft + 1e-9 {
                return false;
            }
        }
        if let (Some(req_axle), Some(lim_axle)) = (self.required_axle_load, edge.max_axle_load) {
            if req_axle > lim_axle + 1e-9 {
                return false;
            }
        }
        if self.electrified_only && !edge.electrified {
            return false;
        }
        if self.cold_chain_only && !edge.cold_chain_capable {
            return false;
        }
        true
    }
}

/// Time-dependent routing network with optional geographic `(lat_deg, lon_deg)` node coordinates.
#[derive(Debug, Clone, Default)]
pub struct TdRoutingGraph {
    pub nodes: Vec<u64>,
    pub node_to_idx: HashMap<u64, usize>,
    pub coords_lat_lon: HashMap<u64, (f64, f64)>,
    pub node_coords: Vec<Option<(f64, f64)>>,
    pub edges: Vec<TdEdge>,
    pub edge_targets_idx: Vec<usize>,
    pub out_adj: Vec<Vec<usize>>,
    /// The fastest any edge covers ground, in metres per second: the speed at which the
    /// straight line to the target is still a lower bound on the time to reach it. `None`
    /// when there is no such speed -- an edge with an end that has no coordinates, or one
    /// that covers distance in no time -- and then the search uses no estimate.
    pub max_speed_mps: Option<f64>,
}

/// See [`TdRoutingGraph::max_speed_mps`].
fn fastest_edge_mps(edges: &[TdEdge], coords: &HashMap<u64, (f64, f64)>) -> Option<f64> {
    if coords.is_empty() {
        return None;
    }
    let mut fastest = 0.0_f64;
    for e in edges {
        // Travel times are rounded to the millisecond, so half of one may be missing.
        let least_sec = e.profile.min_travel_sec() - 0.000_5;
        if least_sec == f64::INFINITY {
            continue;
        }
        let (&(lat1, lon1), &(lat2, lon2)) = (coords.get(&e.source)?, coords.get(&e.target)?);
        let metres = haversine_m(lat1, lon1, lat2, lon2);
        if metres > 0.0 {
            if least_sec <= 0.0 {
                return None;
            }
            fastest = fastest.max(metres / least_sec);
        }
    }
    (fastest > 0.0 && fastest.is_finite()).then_some(fastest)
}

impl TdRoutingGraph {
    pub fn from_edges(
        nodes_hint: &[u64],
        edges: Vec<TdEdge>,
        coords_lat_lon: HashMap<u64, (f64, f64)>,
    ) -> Self {
        let mut nodes: Vec<u64> = nodes_hint.to_vec();
        for e in &edges {
            nodes.push(e.source);
            nodes.push(e.target);
        }
        nodes.sort_unstable();
        nodes.dedup();
        let mut node_to_idx = HashMap::with_capacity(nodes.len());
        let mut node_coords = Vec::with_capacity(nodes.len());
        for (i, &id) in nodes.iter().enumerate() {
            node_to_idx.insert(id, i);
            node_coords.push(coords_lat_lon.get(&id).copied());
        }
        let mut out_adj = vec![Vec::new(); nodes.len()];
        let mut edge_targets_idx = Vec::with_capacity(edges.len());
        for (eidx, e) in edges.iter().enumerate() {
            let u = node_to_idx[&e.source];
            let v = node_to_idx[&e.target];
            out_adj[u].push(eidx);
            edge_targets_idx.push(v);
        }
        let max_speed_mps = fastest_edge_mps(&edges, &coords_lat_lon);
        Self {
            nodes,
            node_to_idx,
            coords_lat_lon,
            node_coords,
            edges,
            edge_targets_idx,
            out_adj,
            max_speed_mps,
        }
    }
}

/// Result returned by [`td_astar`].
#[derive(Debug, Clone, PartialEq)]
pub struct TdRouteResult {
    pub node_path: Vec<u64>,
    pub edge_path: Vec<u64>,
    pub depart_ms: i64,
    pub arrive_ms: i64,
    pub total_travel_sec: f64,
    pub total_wait_sec: f64,
    pub nodes_expanded: usize,
}

#[inline]
fn haversine_m(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    const R: f64 = 6_371_008.8;
    let dlat = (lat2 - lat1).to_radians();
    let dlon = (lon2 - lon1).to_radians();
    let a = (0.5 * dlat).sin().powi(2)
        + lat1.to_radians().cos() * lat2.to_radians().cos() * (0.5 * dlon).sin().powi(2);
    2.0 * R * a.clamp(0.0, 1.0).sqrt().asin()
}

#[derive(Clone, Copy, PartialEq)]
struct TdHeapState {
    f_ms: i64,
    arrive_ms: i64,
    u_idx: usize,
}

impl Eq for TdHeapState {}
impl Ord for TdHeapState {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .f_ms
            .cmp(&self.f_ms)
            .then_with(|| other.arrive_ms.cmp(&self.arrive_ms))
            .then_with(|| other.u_idx.cmp(&self.u_idx))
    }
}
impl PartialOrd for TdHeapState {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Earliest-arrival Time-Dependent A* (`CALL algo.tdAStar`).
pub fn td_astar(
    graph: &TdRoutingGraph,
    source: u64,
    target: u64,
    depart_ms: i64,
    config: &TdQueryConfig,
) -> Option<TdRouteResult> {
    td_astar_until(graph, source, target, depart_ms, config, &|| false).unwrap_or_default()
}

/// [`td_astar`], asking `should_stop` as it goes and giving up once it says yes.
pub fn td_astar_until(
    graph: &TdRoutingGraph,
    source: u64,
    target: u64,
    depart_ms: i64,
    config: &TdQueryConfig,
    should_stop: &dyn Fn() -> bool,
) -> Result<Option<TdRouteResult>, Stopped> {
    if config.avoid_nodes.contains(&source) || config.avoid_nodes.contains(&target) {
        return Ok(None);
    }
    let (Some(&s_idx), Some(&t_idx)) =
        (graph.node_to_idx.get(&source), graph.node_to_idx.get(&target))
    else {
        return Ok(None);
    };
    if s_idx == t_idx {
        return Ok(Some(TdRouteResult {
            node_path: vec![source],
            edge_path: Vec::new(),
            depart_ms,
            arrive_ms: depart_ms,
            total_travel_sec: 0.0,
            total_wait_sec: 0.0,
            nodes_expanded: 1,
        }));
    }

    let target_coord = graph.node_coords.get(t_idx).copied().flatten();
    let heuristic_ms = |idx: usize| -> i64 {
        match (
            graph.max_speed_mps,
            target_coord,
            graph.node_coords.get(idx).copied().flatten(),
        ) {
            (Some(vmax), Some((tlat, tlon)), Some((lat, lon))) => {
                let dist_m = haversine_m(lat, lon, tlat, tlon);
                // A shade under, so that rounding cannot lift it over the true time.
                ((dist_m / vmax) * 1_000.0 * (1.0 - 1e-9)).floor() as i64
            }
            _ => 0,
        }
    };

    let n = graph.nodes.len();
    let mut best_arr = vec![i64::MAX; n];
    let mut wait_acc = vec![0.0_f64; n];
    let mut parent: Vec<Option<(usize, usize)>> = vec![None; n];
    let mut heap = BinaryHeap::new();

    best_arr[s_idx] = depart_ms;
    heap.push(TdHeapState {
        f_ms: depart_ms.saturating_add(heuristic_ms(s_idx)),
        arrive_ms: depart_ms,
        u_idx: s_idx,
    });

    let mut expanded = 0usize;
    while let Some(TdHeapState {
        arrive_ms, u_idx, ..
    }) = heap.pop()
    {
        if arrive_ms > best_arr[u_idx] {
            continue;
        }
        expanded += 1;
        if expanded.is_multiple_of(STOP_CHECK_EVERY) && should_stop() {
            return Err(Stopped { done: expanded, total: n });
        }
        if u_idx == t_idx {
            break;
        }
        for &eidx in &graph.out_adj[u_idx] {
            let edge = &graph.edges[eidx];
            if !config.admits_edge(edge) {
                continue;
            }
            let Some((next_arr, w_sec)) = edge.profile.evaluate_arrival(arrive_ms) else {
                continue;
            };
            let v_idx = graph.edge_targets_idx[eidx];
            if next_arr < best_arr[v_idx] {
                best_arr[v_idx] = next_arr;
                wait_acc[v_idx] = wait_acc[u_idx] + w_sec;
                parent[v_idx] = Some((u_idx, eidx));
                heap.push(TdHeapState {
                    f_ms: next_arr.saturating_add(heuristic_ms(v_idx)),
                    arrive_ms: next_arr,
                    u_idx: v_idx,
                });
            }
        }
    }

    let final_arr = best_arr[t_idx];
    if final_arr == i64::MAX {
        return Ok(None);
    }

    let mut node_path = vec![target];
    let mut edge_path = Vec::new();
    let mut cur = t_idx;
    while cur != s_idx {
        let Some((prev_u, eidx)) = parent[cur] else {
            return Ok(None);
        };
        node_path.push(graph.nodes[prev_u]);
        edge_path.push(graph.edges[eidx].edge_id);
        cur = prev_u;
    }
    node_path.reverse();
    edge_path.reverse();

    Ok(Some(TdRouteResult {
        node_path,
        edge_path,
        depart_ms,
        arrive_ms: final_arr,
        total_travel_sec: (final_arr.saturating_sub(depart_ms) as f64) * 1e-3,
        total_wait_sec: wait_acc[t_idx],
        nodes_expanded: expanded,
    }))
}

/// One edge-disjoint alternative route returned by [`suurballe_edge_disjoint_paths`].
#[derive(Debug, Clone, PartialEq)]
pub struct DisjointRoute {
    pub rank: usize,
    pub node_path: Vec<u64>,
    pub edge_path: Vec<u64>,
    pub cost: f64,
}

#[derive(Clone, Copy, PartialEq)]
struct FloatHeapState {
    cost: f64,
    u: usize,
}
impl Eq for FloatHeapState {}
impl Ord for FloatHeapState {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .cost
            .partial_cmp(&self.cost)
            .unwrap_or(Ordering::Equal)
            .then_with(|| other.u.cmp(&self.u))
    }
}
impl PartialOrd for FloatHeapState {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Suurballe's successive reduced-cost shortest augmenting path algorithm (`#2649`),
/// returning up to `k` edge-disjoint `source -> target` routes minimizing total combined cost
/// in $O(k \, m \log n)$ time.
///
/// Each input tuple is `(edge_id, source_node_id, target_node_id, non_negative_cost)`.
pub fn suurballe_edge_disjoint_paths(
    edges: &[(u64, u64, u64, f64)],
    source: u64,
    target: u64,
    k: usize,
) -> Vec<DisjointRoute> {
    suurballe_edge_disjoint_paths_until(edges, source, target, k, &|| false).unwrap_or_default()
}

/// [`suurballe_edge_disjoint_paths`], asking `should_stop` as it goes and returning `None` once
/// it says yes.
pub fn suurballe_edge_disjoint_paths_until(
    edges: &[(u64, u64, u64, f64)],
    source: u64,
    target: u64,
    k: usize,
    should_stop: &dyn Fn() -> bool,
) -> Option<Vec<DisjointRoute>> {
    if k == 0 || edges.is_empty() {
        return Some(Vec::new());
    }
    if source == target {
        return Some(vec![DisjointRoute {
            rank: 1,
            node_path: vec![source],
            edge_path: Vec::new(),
            cost: 0.0,
        }]);
    }

    let mut nodes: Vec<u64> = Vec::with_capacity(edges.len() * 2);
    for &(_, u, v, _) in edges {
        nodes.push(u);
        nodes.push(v);
    }
    nodes.sort_unstable();
    nodes.dedup();
    let (Some(&s_idx_ref), Some(&t_idx_ref)) = (
        nodes.binary_search(&source).ok().as_ref(),
        nodes.binary_search(&target).ok().as_ref(),
    ) else {
        return Some(Vec::new());
    };
    let s_idx = s_idx_ref;
    let t_idx = t_idx_ref;
    let n = nodes.len();

    #[derive(Clone, Copy)]
    struct ArcEntry {
        edge_id: u64,
        from: usize,
        to: usize,
        orig_cost: f64,
        used: bool,
    }

    let mut arcs: Vec<ArcEntry> = Vec::with_capacity(edges.len());
    let mut out_arcs: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut in_arcs: Vec<Vec<usize>> = vec![Vec::new(); n];

    for &(eid, u_id, v_id, w) in edges {
        if !w.is_finite() || w < 0.0 {
            continue;
        }
        let u = nodes.binary_search(&u_id).unwrap_or(0);
        let v = nodes.binary_search(&v_id).unwrap_or(0);
        let aidx = arcs.len();
        arcs.push(ArcEntry {
            edge_id: eid,
            from: u,
            to: v,
            orig_cost: w,
            used: false,
        });
        out_arcs[u].push(aidx);
        in_arcs[v].push(aidx);
    }

    // Node potentials `pi` ensuring non-negative reduced costs in the residual network!
    let mut pi = vec![0.0_f64; n];
    let mut found_units = 0usize;
    let mut popped = 0usize;

    while found_units < k {
        let mut dist = vec![f64::INFINITY; n];
        // `(prev_node, arc_idx, is_reverse_cancellation)`
        let mut prev: Vec<Option<(usize, usize, bool)>> = vec![None; n];
        let mut heap = BinaryHeap::new();
        dist[s_idx] = 0.0;
        heap.push(FloatHeapState {
            cost: 0.0,
            u: s_idx,
        });

        if should_stop() {
            return None;
        }
        while let Some(FloatHeapState { cost, u }) = heap.pop() {
            popped += 1;
            if popped.is_multiple_of(STOP_CHECK_EVERY) && should_stop() {
                return None;
            }
            if cost > dist[u] + 1e-12 {
                continue;
            }
            // Forward unused arcs `u -> v` with reduced cost `orig_cost + pi[u] - pi[v] >= 0`
            for &aidx in &out_arcs[u] {
                let a = &arcs[aidx];
                if a.used {
                    continue;
                }
                let rc = (a.orig_cost + pi[u] - pi[a.to]).max(0.0);
                let cand = cost + rc;
                if cand + 1e-12 < dist[a.to] {
                    dist[a.to] = cand;
                    prev[a.to] = Some((u, aidx, false));
                    heap.push(FloatHeapState {
                        cost: cand,
                        u: a.to,
                    });
                }
            }
            // Reverse residual arcs for currently used arcs `prev_v -> u` (traverse `u -> prev_v`
            // with reduced cost `(-orig_cost) + pi[u] - pi[prev_v] >= 0`).
            for &aidx in &in_arcs[u] {
                let a = &arcs[aidx];
                if !a.used {
                    continue;
                }
                let rc = (-a.orig_cost + pi[u] - pi[a.from]).max(0.0);
                let cand = cost + rc;
                if cand + 1e-12 < dist[a.from] {
                    dist[a.from] = cand;
                    prev[a.from] = Some((u, aidx, true));
                    heap.push(FloatHeapState {
                        cost: cand,
                        u: a.from,
                    });
                }
            }
        }

        if !dist[t_idx].is_finite() {
            break;
        }

        // Update Johnson/Suurballe node potentials before flipping augmenting path arcs.
        let dt = dist[t_idx];
        for v in 0..n {
            if dist[v].is_finite() {
                pi[v] += dist[v];
            } else {
                pi[v] += dt;
            }
        }

        let mut cur = t_idx;
        while cur != s_idx {
            let Some((p_node, aidx, is_rev)) = prev[cur] else {
                break;
            };
            arcs[aidx].used = !is_rev;
            cur = p_node;
        }
        found_units += 1;
    }

    if found_units == 0 {
        return Some(Vec::new());
    }

    // Decompose the `used` subgraph into `found_units` simple edge-disjoint `s -> t` paths!
    let mut consumed = vec![false; arcs.len()];
    let mut routes = Vec::with_capacity(found_units);

    for _ in 0..found_units {
        if should_stop() {
            return None;
        }
        // Shortest simple path among remaining `used && !consumed` arcs.
        let mut d = vec![f64::INFINITY; n];
        let mut par: Vec<Option<(usize, usize)>> = vec![None; n];
        let mut h = BinaryHeap::new();
        d[s_idx] = 0.0;
        h.push(FloatHeapState {
            cost: 0.0,
            u: s_idx,
        });
        while let Some(FloatHeapState { cost, u }) = h.pop() {
            if cost > d[u] + 1e-12 {
                continue;
            }
            if u == t_idx {
                break;
            }
            for &aidx in &out_arcs[u] {
                let a = &arcs[aidx];
                if a.used && !consumed[aidx] {
                    let cand = cost + a.orig_cost;
                    if cand + 1e-12 < d[a.to] {
                        d[a.to] = cand;
                        par[a.to] = Some((u, aidx));
                        h.push(FloatHeapState {
                            cost: cand,
                            u: a.to,
                        });
                    }
                }
            }
        }
        if !d[t_idx].is_finite() {
            break;
        }
        let mut npath = vec![nodes[t_idx]];
        let mut epath = Vec::new();
        let mut cur = t_idx;
        while cur != s_idx {
            let Some((pu, aidx)) = par[cur] else { break };
            consumed[aidx] = true;
            npath.push(nodes[pu]);
            epath.push(arcs[aidx].edge_id);
            cur = pu;
        }
        npath.reverse();
        epath.reverse();
        routes.push(DisjointRoute {
            rank: 0,
            node_path: npath,
            edge_path: epath,
            cost: d[t_idx],
        });
    }

    routes.sort_by(|a, b| a.cost.partial_cmp(&b.cost).unwrap_or(Ordering::Equal));
    for (i, r) in routes.iter_mut().enumerate() {
        r.rank = i + 1;
    }
    Some(routes)
}

/// Ramalingam & Reps (1996) Incremental Dynamic Single-Source Shortest-Path structure (`ALGO-14`, #2649).
///
/// Maintains exact SSSP distances from `source` under arbitrary localized edge weight increases
/// (disruptions/closures, `f64::INFINITY`) and decreases (recoveries/reopenings), touching only
/// the vertices whose shortest path may run over the changed edge.
#[derive(Debug, Clone)]
pub struct RamalingamRepsSssp {
    pub nodes: Vec<u64>,
    pub node_to_idx: HashMap<u64, usize>,
    edge_to_idx: HashMap<u64, usize>,
    edge_from: Vec<usize>,
    edge_to: Vec<usize>,
    edge_weight: Vec<f64>,
    out_adj: Vec<Vec<usize>>,
    in_adj: Vec<Vec<usize>>,
    source_idx: usize,
    pub dist: Vec<f64>,
}

impl RamalingamRepsSssp {
    /// Initialize SSSP from `source` over `(edge_id, u, v, non_negative_weight)`.
    pub fn build(edges: &[(u64, u64, u64, f64)], source: u64) -> Self {
        let mut nodes: Vec<u64> = vec![source];
        for &(_, u, v, _) in edges {
            nodes.push(u);
            nodes.push(v);
        }
        nodes.sort_unstable();
        nodes.dedup();
        let mut node_to_idx = HashMap::with_capacity(nodes.len());
        for (i, &id) in nodes.iter().enumerate() {
            node_to_idx.insert(id, i);
        }
        let n = nodes.len();
        let m = edges.len();
        let mut edge_to_idx = HashMap::with_capacity(m);
        let mut edge_from = Vec::with_capacity(m);
        let mut edge_to = Vec::with_capacity(m);
        let mut edge_weight = Vec::with_capacity(m);
        let mut out_adj = vec![Vec::new(); n];
        let mut in_adj = vec![Vec::new(); n];

        for (eidx, &(eid, u_id, v_id, w)) in edges.iter().enumerate() {
            let u = node_to_idx[&u_id];
            let v = node_to_idx[&v_id];
            edge_to_idx.insert(eid, eidx);
            edge_from.push(u);
            edge_to.push(v);
            edge_weight.push(w.max(0.0));
            out_adj[u].push(eidx);
            in_adj[v].push(eidx);
        }

        let source_idx = node_to_idx[&source];
        let mut sssp = Self {
            nodes,
            node_to_idx,
            edge_to_idx,
            edge_from,
            edge_to,
            edge_weight,
            out_adj,
            in_adj,
            source_idx,
            dist: vec![f64::INFINITY; n],
        };
        sssp.recompute_full();
        sssp
    }

    fn recompute_full(&mut self) {
        self.dist.fill(f64::INFINITY);
        self.dist[self.source_idx] = 0.0;
        let mut heap = BinaryHeap::new();
        heap.push(FloatHeapState {
            cost: 0.0,
            u: self.source_idx,
        });
        while let Some(FloatHeapState { cost, u }) = heap.pop() {
            if cost > self.dist[u] + 1e-12 {
                continue;
            }
            for &eidx in &self.out_adj[u] {
                let w = self.edge_weight[eidx];
                if !w.is_finite() {
                    continue;
                }
                let v = self.edge_to[eidx];
                let cand = cost + w;
                if cand + 1e-12 < self.dist[v] {
                    self.dist[v] = cand;
                    heap.push(FloatHeapState { cost: cand, u: v });
                }
            }
        }
    }

    /// Query current shortest-path distance to `node_id`.
    pub fn distance_to(&self, node_id: u64) -> Option<f64> {
        let &idx = self.node_to_idx.get(&node_id)?;
        let d = self.dist[idx];
        d.is_finite().then_some(d)
    }

    #[inline]
    fn best_incoming_rhs(&self, v: usize) -> f64 {
        if v == self.source_idx {
            return 0.0;
        }
        let mut best = f64::INFINITY;
        for &eidx in &self.in_adj[v] {
            let u = self.edge_from[eidx];
            let du = self.dist[u];
            let w = self.edge_weight[eidx];
            if du.is_finite() && w.is_finite() {
                let cand = du + w;
                if cand < best {
                    best = cand;
                }
            }
        }
        best
    }

    /// Incrementally update `edge_id`'s weight to `new_weight` (`f64::INFINITY` for closed edge),
    /// returning the number of affected vertices relaxed (vs `nodes.len()` for scratch Dijkstra).
    pub fn update_edge_weight(&mut self, edge_id: u64, new_weight: f64) -> usize {
        let Some(&eidx) = self.edge_to_idx.get(&edge_id) else {
            return 0;
        };
        let clean_w = if new_weight < 0.0 { 0.0 } else { new_weight };
        let old_w = self.edge_weight[eidx];
        if (clean_w - old_w).abs() <= 1e-15 {
            return 0;
        }
        self.edge_weight[eidx] = clean_w;
        let u = self.edge_from[eidx];
        let v = self.edge_to[eidx];

        if clean_w < old_w {
            // Weight Decrease: propagate improvement forward from `v` via priority queue!
            if !self.dist[u].is_finite() {
                return 0;
            }
            let cand = self.dist[u] + clean_w;
            if cand + 1e-12 >= self.dist[v] {
                return 0;
            }
            self.dist[v] = cand;
            let mut heap = BinaryHeap::new();
            heap.push(FloatHeapState { cost: cand, u: v });
            let mut touched = 0usize;
            while let Some(FloatHeapState { cost, u: cur }) = heap.pop() {
                if cost > self.dist[cur] + 1e-12 {
                    continue;
                }
                touched += 1;
                for &oe in &self.out_adj[cur] {
                    let w = self.edge_weight[oe];
                    if !w.is_finite() {
                        continue;
                    }
                    let nxt = self.edge_to[oe];
                    let nxt_cost = cost + w;
                    if nxt_cost + 1e-12 < self.dist[nxt] {
                        self.dist[nxt] = nxt_cost;
                        heap.push(FloatHeapState {
                            cost: nxt_cost,
                            u: nxt,
                        });
                    }
                }
            }
            touched
        } else {
            // Weight Increase / Edge Closure (2-phase invalidate + boundary repair).
            // Phase 1: every vertex reached over tight edges from `v` may have lost its
            // shortest path. All of them are recomputed, also those with another tight way
            // in: that way may itself lead back to `v` round a zero-weight cycle, whose
            // members would then vouch for each other's stale distances.
            let is_tight = |from: f64, weight: f64, to: f64| {
                from + weight <= to + 1e-12 * to.abs().max(1.0)
            };
            if v == self.source_idx
                || !self.dist[v].is_finite()
                || !is_tight(self.dist[u], old_w, self.dist[v])
            {
                return 0;
            }
            let mut invalidated: Vec<usize> = vec![v];
            let mut is_inv: HashSet<usize> = HashSet::from([v]);
            let mut q = VecDeque::from([v]);
            while let Some(x) = q.pop_front() {
                for &oe in &self.out_adj[x] {
                    let y = self.edge_to[oe];
                    if y != self.source_idx
                        && self.dist[y].is_finite()
                        && is_tight(self.dist[x], self.edge_weight[oe], self.dist[y])
                        && is_inv.insert(y)
                    {
                        invalidated.push(y);
                        q.push_back(y);
                    }
                }
            }
            for &x in &invalidated {
                self.dist[x] = f64::INFINITY;
            }

            // Phase 2: seed priority queue on invalidated vertices from non-invalidated boundary neighbors!
            let mut heap = BinaryHeap::new();
            let seeds: Vec<(usize, f64)> = invalidated
                .iter()
                .map(|&x| (x, self.best_incoming_rhs(x)))
                .filter(|(_, rhs)| rhs.is_finite())
                .collect();
            for (x, rhs) in seeds {
                self.dist[x] = rhs;
                heap.push(FloatHeapState { cost: rhs, u: x });
            }

            let mut touched = invalidated.len();
            while let Some(FloatHeapState { cost, u: cur }) = heap.pop() {
                if cost > self.dist[cur] + 1e-12 {
                    continue;
                }
                touched += 1;
                for &oe in &self.out_adj[cur] {
                    let w = self.edge_weight[oe];
                    if !w.is_finite() {
                        continue;
                    }
                    let nxt = self.edge_to[oe];
                    let nxt_cost = cost + w;
                    if nxt_cost + 1e-12 < self.dist[nxt] {
                        self.dist[nxt] = nxt_cost;
                        heap.push(FloatHeapState {
                            cost: nxt_cost,
                            u: nxt,
                        });
                    }
                }
            }
            touched
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edge(edge_id: u64, source: u64, target: u64, profile: EdgeTimeProfile) -> TdEdge {
        TdEdge {
            edge_id,
            source,
            target,
            profile,
            max_draft_m: None,
            max_axle_load: None,
            electrified: false,
            cold_chain_capable: true,
        }
    }

    #[test]
    fn a_curve_that_falls_faster_than_time_passes_is_not_fifo() {
        let curve = |pts: &[(i64, f64)]| EdgeTimeProfile::PiecewiseLinear(pts.to_vec());
        assert!(curve(&[(0, 100.0), (100_000, 10.0), (200_000, 300.0)]).is_fifo());
        assert!(!curve(&[(0, 100.0), (50_000, 10.0)]).is_fifo());
        assert!(!curve(&[(0, 100.0), (0, 10.0)]).is_fifo());
    }

    /// An estimate is only used where it is a lower bound.
    #[test]
    fn no_speed_bound_without_every_coordinate() {
        let edges = || vec![
            edge(1, 1, 2, EdgeTimeProfile::ConstantSec(10.0)),
            edge(2, 2, 3, EdgeTimeProfile::ConstantSec(10.0)),
        ];
        let all = HashMap::from([(1, (0.0, 0.0)), (2, (0.0, 1.0)), (3, (0.0, 1.5))]);
        let bound = TdRoutingGraph::from_edges(&[], edges(), all.clone()).max_speed_mps;
        assert!((bound.unwrap() - 11_120.0).abs() < 1.0, "{bound:?}");
        let mut some = all;
        some.remove(&3);
        assert_eq!(TdRoutingGraph::from_edges(&[], edges(), some).max_speed_mps, None);
    }

    #[test]
    fn searches_end_when_told_to_stop() {
        let n = 3 * STOP_CHECK_EVERY as u64;
        let edges: Vec<_> = (0..n).map(|i| edge(i, i, i + 1, EdgeTimeProfile::ConstantSec(1.0))).collect();
        let plain: Vec<_> = (0..n).map(|i| (i, i, i + 1, 1.0)).collect();
        let graph = TdRoutingGraph::from_edges(&[], edges, HashMap::new());
        let query = TdQueryConfig::default();
        assert!(td_astar_until(&graph, 0, n, 0, &query, &|| true).is_err());
        assert!(suurballe_edge_disjoint_paths_until(&plain, 0, n, 1, &|| true).is_none());
    }

    /// Nodes 2 and 3 are joined by free edges both ways. With the only road to them
    /// closed, each must not keep its old distance on the strength of the other's.
    #[test]
    fn a_free_cycle_does_not_keep_a_closed_road_open() {
        let mut sssp = RamalingamRepsSssp::build(
            &[(1, 1, 2, 5.0), (2, 2, 3, 0.0), (3, 3, 2, 0.0), (4, 1, 3, 9.0)],
            1,
        );
        assert_eq!(sssp.distance_to(3), Some(5.0));
        sssp.update_edge_weight(1, f64::INFINITY);
        assert_eq!(sssp.distance_to(2), Some(9.0));
        assert_eq!(sssp.distance_to(3), Some(9.0));
        sssp.update_edge_weight(4, f64::INFINITY);
        assert_eq!(sssp.distance_to(2), None);
        assert_eq!(sssp.distance_to(3), None);
    }

    #[test]
    fn suurballe_finds_minimum_total_cost_edge_disjoint_paths_where_greedy_fails() {
        // Classic trap where greedy shortest path + delete fails to find 2 disjoint paths!
        // Graph:
        //   1 -> 2 (cost 1), 2 -> 3 (cost 1), 3 -> 4 (cost 1)   [greedy picks 1-2-3-4 = cost 3, blocking 2->3!]
        //   1 -> 3 (cost 2), 2 -> 4 (cost 2)
        // True 2 edge-disjoint paths: (1 -> 2 -> 4, cost 3) and (1 -> 3 -> 4, cost 3) -> total cost 6!
        let edges = vec![
            (10, 1, 2, 1.0),
            (20, 2, 3, 1.0),
            (30, 3, 4, 1.0),
            (40, 1, 3, 2.0),
            (50, 2, 4, 2.0),
        ];
        let routes = suurballe_edge_disjoint_paths(&edges, 1, 4, 2);
        assert_eq!(routes.len(), 2, "Suurballe must find 2 disjoint paths via reverse residual cancellation");
        let total: f64 = routes.iter().map(|r| r.cost).sum();
        assert!((total - 6.0).abs() < 1e-9);
    }

    #[test]
    fn ramalingam_reps_matches_scratch_dijkstra_across_disruptions_and_recoveries() {
        let mut edges = vec![
            (1, 1, 2, 2.0),
            (2, 2, 3, 2.0),
            (3, 3, 4, 2.0),
            (4, 1, 3, 7.0),
            (5, 2, 4, 8.0),
            (6, 4, 5, 1.0),
        ];
        let mut rr = RamalingamRepsSssp::build(&edges, 1);
        assert_eq!(rr.distance_to(5), Some(7.0));

        // Disrupt edge 2 (2->3 closed = INFINITY)
        rr.update_edge_weight(2, f64::INFINITY);
        edges[1].3 = 1e18;
        let scratch1 = RamalingamRepsSssp::build(&edges, 1);
        for &nid in &rr.nodes {
            assert_eq!(rr.distance_to(nid), scratch1.distance_to(nid));
        }

        // Open express relief corridor on edge 5 (2->4 drops from 8.0 -> 3.0)
        rr.update_edge_weight(5, 3.0);
        edges[4].3 = 3.0;
        let scratch2 = RamalingamRepsSssp::build(&edges, 1);
        for &nid in &rr.nodes {
            assert_eq!(rr.distance_to(nid), scratch2.distance_to(nid));
        }
    }
}

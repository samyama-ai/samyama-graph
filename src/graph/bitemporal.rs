//! Snodgrass Bi-Temporal Property Graph Engine (`Valid Time x System Time`),
//! 2D Centered Augmented Interval-Tree Index, and Declarative `EXCLUSIVE TEMPORAL`
//! Atomic Contradiction Superseding (`NDS-03` H2/H3 & `EVAL-08`, Issue #2653).
//!
//! ## First-Principles Model
//!
//! Every node or relationship assertion carries two orthogonal half-open intervals:
//! 1. **Valid Time** $I_v = [t_v^+, t_v^-)$ (`valid_from` .. `valid_to`): when the fact
//!    held in the real world.
//! 2. **System / Transaction Time** $I_s = [t_s^+, t_s^-)$ (`system_from` .. `system_to`):
//!    when Samyama recorded or superseded that belief.
//!
//! - **Zero-overhead hot path**: Current facts with no temporal bounds remain untouched
//!   on the CSR + columnar hot path with zero write-time overhead (`has_exclusive_rules()`
//!   is a single relaxed `AtomicBool` load).
//! - **2D Centered Interval-Tree Index**: Built lazily per `:Label` / `:EdgeType` and cached
//!   across queries by `store.epoch()`. Answers point-in-time `AS OF VALID t_v [SYSTEM t_s]`
//!   and window-overlap `VALID BETWEEN t_1 AND t_2 [SYSTEM t_s]` in $O(\log N + k)$ without
//!   full-label property scans.
//! - **Historical Superseded Belief Log**: When an `EXCLUSIVE TEMPORAL` rule supersedes an
//!   active edge at `(valid_from = t_new, system_time = t_tx)`, the prior belief
//!   `([prev_vf, prev_vt), [prev_sf, t_tx))` is appended to the historical interval column
//!   while the live edge's `valid_to` is closed to `t_new` (`system_from = t_tx`). Consequently,
//!   `AS OF VALID t_world SYSTEM t_belief` faithfully reconstructs what an agent believed at
//!   `t_belief < t_tx` even after later corrections!

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, RwLock};

use super::property::PropertyValue;
use super::store::{GraphError, GraphResult, GraphStore};
use super::types::{EdgeId, EdgeType, Label, NodeId};

pub const NEG_INF_NS: i128 = i128::MIN / 2;
pub const POS_INF_NS: i128 = i128::MAX / 2;

/// Convert a temporal or numeric `PropertyValue` to a canonical order-preserving
/// epoch-nanosecond scalar (`i128`).
#[inline]
pub fn property_to_instant_ns(pv: &PropertyValue) -> Option<i128> {
    match pv {
        PropertyValue::Integer(i) => Some((*i as i128).saturating_mul(1_000_000)),
        PropertyValue::Float(f) if f.is_finite() => Some((*f as i128).saturating_mul(1_000_000)),
        PropertyValue::DateTime(ms) => Some((*ms as i128).saturating_mul(1_000_000)),
        PropertyValue::Date(days) => Some((*days as i128).saturating_mul(86_400_000_000_000)),
        PropertyValue::LocalDateTime { secs, nanos } => {
            Some((*secs as i128).saturating_mul(1_000_000_000) + (*nanos as i128))
        }
        PropertyValue::ZonedDateTime { secs, nanos, .. } => {
            Some((*secs as i128).saturating_mul(1_000_000_000) + (*nanos as i128))
        }
        _ => None,
    }
}

/// Read an entity's `[valid_from, valid_to) x [system_from, system_to)` bounds from properties.
/// Returns `(vf, vt, sf, st, is_unbounded)`.
#[inline]
pub fn extract_bounds_from_fn<F>(mut get_prop: F) -> (i128, i128, i128, i128, bool)
where
    F: FnMut(&str) -> Option<PropertyValue>,
{
    let vf_pv = get_prop("valid_from");
    let vt_pv = get_prop("valid_to");
    let sf_pv = get_prop("system_from");
    let st_pv = get_prop("system_to");

    let vf = vf_pv
        .as_ref()
        .and_then(property_to_instant_ns)
        .unwrap_or(NEG_INF_NS);
    let vt = vt_pv
        .as_ref()
        .and_then(property_to_instant_ns)
        .unwrap_or(POS_INF_NS);
    let sf = sf_pv
        .as_ref()
        .and_then(property_to_instant_ns)
        .unwrap_or(NEG_INF_NS);
    let st = st_pv
        .as_ref()
        .and_then(property_to_instant_ns)
        .unwrap_or(POS_INF_NS);

    let unbounded = vf == NEG_INF_NS && vt == POS_INF_NS && sf == NEG_INF_NS && st == POS_INF_NS;
    (vf, vt, sf, st, unbounded)
}

/// One 2D bi-temporal interval entry `(I_v, I_s)` associated with an entity `id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BiTemporalEntry<Id: Copy> {
    pub id: Id,
    pub valid_from_ns: i128,
    pub valid_to_ns: i128,
    pub system_from_ns: i128,
    pub system_to_ns: i128,
}

impl<Id: Copy> BiTemporalEntry<Id> {
    #[inline]
    pub fn holds_system(&self, sys_opt: Option<i128>) -> bool {
        match sys_opt {
            None => self.system_to_ns == POS_INF_NS,
            Some(ts) => self.system_from_ns <= ts && ts < self.system_to_ns,
        }
    }

    #[inline]
    pub fn holds_point(&self, valid_ns: i128, sys_opt: Option<i128>) -> bool {
        self.valid_from_ns <= valid_ns && valid_ns < self.valid_to_ns && self.holds_system(sys_opt)
    }

    /// Closed-closed query window `[lo_ns, hi_ns]` overlaps half-open `[valid_from_ns, valid_to_ns)`.
    #[inline]
    pub fn overlaps_window(&self, lo_ns: i128, hi_ns: i128, sys_opt: Option<i128>) -> bool {
        self.valid_from_ns <= hi_ns && self.valid_to_ns > lo_ns && self.holds_system(sys_opt)
    }
}

#[derive(Debug, Clone)]
struct IntervalTreeNode<Id: Copy> {
    center_ns: i128,
    /// Spanning intervals (`valid_from_ns <= center_ns < valid_to_ns`) sorted ascending by `valid_from_ns`.
    by_start: Vec<BiTemporalEntry<Id>>,
    /// Same spanning intervals sorted descending by `valid_to_ns`.
    by_end: Vec<BiTemporalEntry<Id>>,
    min_sys_from: i128,
    max_sys_to: i128,
    left: Option<Box<IntervalTreeNode<Id>>>,
    right: Option<Box<IntervalTreeNode<Id>>>,
}

impl<Id: Copy> IntervalTreeNode<Id> {
    fn build(mut entries: Vec<BiTemporalEntry<Id>>, depth: usize) -> Option<Box<Self>> {
        if entries.is_empty() {
            return None;
        }
        let mut min_sf = POS_INF_NS;
        let mut max_st = NEG_INF_NS;
        for e in &entries {
            if e.system_from_ns < min_sf {
                min_sf = e.system_from_ns;
            }
            if e.system_to_ns > max_st {
                max_st = e.system_to_ns;
            }
        }

        if entries.len() <= 16 || depth >= 40 {
            let mut by_start = entries.clone();
            by_start.sort_by_key(|e| e.valid_from_ns);
            entries.sort_by(|a, b| b.valid_to_ns.cmp(&a.valid_to_ns));
            return Some(Box::new(Self {
                center_ns: by_start[by_start.len() / 2].valid_from_ns,
                by_start,
                by_end: entries,
                min_sys_from: min_sf,
                max_sys_to: max_st,
                left: None,
                right: None,
            }));
        }

        // Choose median endpoint as pivot `center_ns`
        let mut pts = Vec::with_capacity(entries.len() * 2);
        for e in &entries {
            if e.valid_from_ns > NEG_INF_NS {
                pts.push(e.valid_from_ns);
            }
            if e.valid_to_ns < POS_INF_NS {
                pts.push(e.valid_to_ns);
            }
        }
        let center_ns = if pts.is_empty() {
            0
        } else {
            pts.sort_unstable();
            pts[pts.len() / 2]
        };

        let mut left_vec = Vec::new();
        let mut right_vec = Vec::new();
        let mut center_vec = Vec::new();
        for e in entries {
            if e.valid_to_ns <= center_ns {
                left_vec.push(e);
            } else if e.valid_from_ns > center_ns {
                right_vec.push(e);
            } else {
                center_vec.push(e);
            }
        }

        let mut by_start = center_vec.clone();
        by_start.sort_by_key(|e| e.valid_from_ns);
        let mut by_end = center_vec;
        by_end.sort_by(|a, b| b.valid_to_ns.cmp(&a.valid_to_ns));

        Some(Box::new(Self {
            center_ns,
            by_start,
            by_end,
            min_sys_from: min_sf,
            max_sys_to: max_st,
            left: Self::build(left_vec, depth + 1),
            right: Self::build(right_vec, depth + 1),
        }))
    }

    #[inline]
    fn system_can_match(&self, sys_opt: Option<i128>) -> bool {
        match sys_opt {
            None => self.max_sys_to == POS_INF_NS,
            Some(ts) => self.min_sys_from <= ts && ts < self.max_sys_to,
        }
    }

    fn query_point(&self, valid_ns: i128, sys_opt: Option<i128>, out: &mut Vec<Id>) {
        if !self.system_can_match(sys_opt) {
            return;
        }
        if self.left.is_none() && self.right.is_none() {
            // Leaf bucket: early-stop via `by_start`
            for e in &self.by_start {
                if e.valid_from_ns > valid_ns {
                    break;
                }
                if valid_ns < e.valid_to_ns && e.holds_system(sys_opt) {
                    out.push(e.id);
                }
            }
            return;
        }

        if valid_ns <= self.center_ns {
            for e in &self.by_start {
                if e.valid_from_ns > valid_ns {
                    break;
                }
                if valid_ns < e.valid_to_ns && e.holds_system(sys_opt) {
                    out.push(e.id);
                }
            }
            if let Some(ref l) = self.left {
                l.query_point(valid_ns, sys_opt, out);
            }
        } else {
            for e in &self.by_end {
                if e.valid_to_ns <= valid_ns {
                    break;
                }
                if e.valid_from_ns <= valid_ns && e.holds_system(sys_opt) {
                    out.push(e.id);
                }
            }
            if let Some(ref r) = self.right {
                r.query_point(valid_ns, sys_opt, out);
            }
        }
    }

    fn query_window(&self, lo_ns: i128, hi_ns: i128, sys_opt: Option<i128>, out: &mut Vec<Id>) {
        if !self.system_can_match(sys_opt) {
            return;
        }
        if self.left.is_none() && self.right.is_none() {
            for e in &self.by_start {
                if e.valid_from_ns > hi_ns {
                    break;
                }
                if e.valid_to_ns > lo_ns && e.holds_system(sys_opt) {
                    out.push(e.id);
                }
            }
            return;
        }

        if hi_ns < self.center_ns {
            for e in &self.by_start {
                if e.valid_from_ns > hi_ns {
                    break;
                }
                if e.valid_to_ns > lo_ns && e.holds_system(sys_opt) {
                    out.push(e.id);
                }
            }
            if let Some(ref l) = self.left {
                l.query_window(lo_ns, hi_ns, sys_opt, out);
            }
        } else if lo_ns > self.center_ns {
            for e in &self.by_end {
                if e.valid_to_ns <= lo_ns {
                    break;
                }
                if e.valid_from_ns <= hi_ns && e.holds_system(sys_opt) {
                    out.push(e.id);
                }
            }
            if let Some(ref r) = self.right {
                r.query_window(lo_ns, hi_ns, sys_opt, out);
            }
        } else {
            // Query window `[lo_ns, hi_ns]` straddles `center_ns`: every spanning interval overlaps `[lo_ns, hi_ns]`!
            for e in &self.by_start {
                if e.holds_system(sys_opt) {
                    out.push(e.id);
                }
            }
            if let Some(ref l) = self.left {
                l.query_window(lo_ns, hi_ns, sys_opt, out);
            }
            if let Some(ref r) = self.right {
                r.query_window(lo_ns, hi_ns, sys_opt, out);
            }
        }
    }
}

/// Epoch-cached 2D Bi-Temporal Index for one `:Label` or `:EdgeType`.
#[derive(Debug, Clone)]
pub struct BiTemporalIndexPartition<Id: Copy> {
    pub built_epoch: u64,
    pub built_history_len: usize,
    root: Option<Box<IntervalTreeNode<Id>>>,
    /// Entities with open-open `(-inf, +inf) x (-inf, +inf)` intervals (zero bounds set).
    unbounded: Vec<Id>,
}

impl<Id: Copy + Eq + std::hash::Hash + Ord> BiTemporalIndexPartition<Id> {
    pub fn build(
        epoch: u64,
        history_len: usize,
        bounded: Vec<BiTemporalEntry<Id>>,
        unbounded: Vec<Id>,
    ) -> Self {
        let mut valid_bounded = Vec::with_capacity(bounded.len());
        for e in bounded {
            if e.valid_from_ns < e.valid_to_ns && e.system_from_ns < e.system_to_ns {
                valid_bounded.push(e);
            }
        }
        Self {
            built_epoch: epoch,
            built_history_len: history_len,
            root: IntervalTreeNode::build(valid_bounded, 0),
            unbounded,
        }
    }

    pub fn query_point(&self, valid_ns: i128, sys_opt: Option<i128>) -> Vec<Id> {
        let mut out = Vec::with_capacity(self.unbounded.len() + 16);
        out.extend_from_slice(&self.unbounded);
        if let Some(ref root) = self.root {
            root.query_point(valid_ns, sys_opt, &mut out);
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    pub fn query_window(&self, lo_ns: i128, hi_ns: i128, sys_opt: Option<i128>) -> Vec<Id> {
        let mut out = Vec::with_capacity(self.unbounded.len() + 16);
        if lo_ns <= hi_ns {
            out.extend_from_slice(&self.unbounded);
            if let Some(ref root) = self.root {
                root.query_window(lo_ns, hi_ns, sys_opt, &mut out);
            }
        }
        out.sort_unstable();
        out.dedup();
        out
    }
}

/// Policy when a new temporal edge overlaps an active exclusive relationship.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExclusivityMode {
    /// Atomically close the prior active interval (`valid_to <- t_new`, historical `system_to <- t_tx`).
    Supersede,
    /// Refuse overlapping writes (`EVAL-08` strict audit mode).
    Strict,
}

/// Declarative temporal functional/exclusivity rule:
/// `EXCLUSIVE TEMPORAL [STRICT | SUPERSEDE] ON (:Person)-[:PRIMARY_EMPLOYER]->(:Company)`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExclusiveTemporalRule {
    pub source_label: Option<Label>,
    pub edge_type: EdgeType,
    pub target_label: Option<Label>,
    pub mode: ExclusivityMode,
}

/// Historical assertion preserved in the 2D Bi-Temporal Interval Column when an
/// active edge's interval is superseded at `system_to_ns = t_tx`.
#[derive(Debug, Clone)]
pub struct HistoricalEdgeAssertion {
    pub edge_id: EdgeId,
    pub edge_type: EdgeType,
    pub valid_from_ns: i128,
    pub valid_to_ns: i128,
    pub system_from_ns: i128,
    pub system_to_ns: i128,
}

/// Store-level Bi-Temporal Index & Exclusive Temporal Rule Registry (`GraphStore.bitemporal`).
pub struct BiTemporalStore {
    has_rules: AtomicBool,
    synthetic_sys_clock_ms: AtomicI64,
    rules: RwLock<HashMap<EdgeType, Vec<ExclusiveTemporalRule>>>,
    history: RwLock<Vec<HistoricalEdgeAssertion>>,
    label_cache: RwLock<HashMap<Label, Arc<BiTemporalIndexPartition<NodeId>>>>,
    edge_cache: RwLock<HashMap<EdgeType, Arc<BiTemporalIndexPartition<EdgeId>>>>,
}

impl std::fmt::Debug for BiTemporalStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BiTemporalStore")
            .field("has_rules", &self.has_rules.load(Ordering::Relaxed))
            .finish()
    }
}

impl Default for BiTemporalStore {
    fn default() -> Self {
        Self::new()
    }
}

impl BiTemporalStore {
    pub fn new() -> Self {
        Self {
            has_rules: AtomicBool::new(false),
            synthetic_sys_clock_ms: AtomicI64::new(1),
            rules: RwLock::new(HashMap::new()),
            history: RwLock::new(Vec::new()),
            label_cache: RwLock::new(HashMap::new()),
            edge_cache: RwLock::new(HashMap::new()),
        }
    }

    #[inline]
    pub fn has_exclusive_rules(&self) -> bool {
        self.has_rules.load(Ordering::Relaxed)
    }

    pub fn register_exclusive_rule(&self, rule: ExclusiveTemporalRule) {
        if let Ok(mut guard) = self.rules.write() {
            let bucket = guard.entry(rule.edge_type.clone()).or_default();
            bucket.retain(|r| {
                !(r.source_label == rule.source_label && r.target_label == rule.target_label)
            });
            bucket.push(rule);
            self.has_rules.store(!guard.is_empty(), Ordering::Release);
        }
    }

    pub fn rules_for_edge_type(&self, edge_type: &EdgeType) -> Vec<ExclusiveTemporalRule> {
        self.rules
            .read()
            .map(|g| g.get(edge_type).cloned().unwrap_or_default())
            .unwrap_or_default()
    }

    pub fn record_superseded_edge(&self, assertion: HistoricalEdgeAssertion) {
        if let Ok(mut h) = self.history.write() {
            h.push(assertion);
        }
    }

    pub fn history_len(&self) -> usize {
        self.history.read().map(|h| h.len()).unwrap_or(0)
    }

    /// Monotonic default system timestamp (epoch ms) when a write does not explicitly set `system_from`.
    pub fn next_system_timestamp_ms(&self) -> i64 {
        let now = chrono::Utc::now().timestamp_millis();
        let prev = self.synthetic_sys_clock_ms.load(Ordering::Relaxed);
        let next = now.max(prev + 1);
        self.synthetic_sys_clock_ms.store(next, Ordering::Relaxed);
        next
    }

    /// Get or lazily build the $O(\log N + k)$ 2D Centered Interval-Tree index for `:Label`.
    pub fn label_index(
        &self,
        store: &GraphStore,
        label: &Label,
    ) -> Arc<BiTemporalIndexPartition<NodeId>> {
        let epoch = store.epoch();
        let hlen = self.history_len();
        if let Ok(guard) = self.label_cache.read() {
            if let Some(cached) = guard.get(label) {
                if cached.built_epoch == epoch && cached.built_history_len == hlen {
                    return Arc::clone(cached);
                }
            }
        }

        let nodes = store.get_nodes_by_label(label);
        let mut bounded = Vec::new();
        let mut unbounded = Vec::new();
        for node in nodes {
            let nid = node.id;
            let (vf, vt, sf, st, is_unbounded) =
                extract_bounds_from_fn(|k| store.node_property(nid, k));
            if is_unbounded {
                unbounded.push(nid);
            } else {
                bounded.push(BiTemporalEntry {
                    id: nid,
                    valid_from_ns: vf,
                    valid_to_ns: vt,
                    system_from_ns: sf,
                    system_to_ns: st,
                });
            }
        }

        let built = Arc::new(BiTemporalIndexPartition::build(
            epoch, hlen, bounded, unbounded,
        ));
        if let Ok(mut guard) = self.label_cache.write() {
            guard.insert(label.clone(), Arc::clone(&built));
        }
        built
    }

    /// Get or lazily build the $O(\log N + k)$ 2D Centered Interval-Tree index for `:EdgeType`,
    /// combining live edges and superseded historical belief intervals!
    pub fn edge_type_index(
        &self,
        store: &GraphStore,
        edge_type: &EdgeType,
    ) -> Arc<BiTemporalIndexPartition<EdgeId>> {
        let epoch = store.epoch();
        let hlen = self.history_len();
        if let Ok(guard) = self.edge_cache.read() {
            if let Some(cached) = guard.get(edge_type) {
                if cached.built_epoch == epoch && cached.built_history_len == hlen {
                    return Arc::clone(cached);
                }
            }
        }

        let eids = store.edge_ids_of_type(edge_type);
        let mut bounded = Vec::with_capacity(eids.len());
        let mut unbounded = Vec::new();
        for eid in eids {
            let (vf, vt, sf, st, is_unbounded) =
                extract_bounds_from_fn(|k| store.edge_property(eid, k));
            if is_unbounded {
                unbounded.push(eid);
            } else {
                bounded.push(BiTemporalEntry {
                    id: eid,
                    valid_from_ns: vf,
                    valid_to_ns: vt,
                    system_from_ns: sf,
                    system_to_ns: st,
                });
            }
        }

        if let Ok(h_guard) = self.history.read() {
            for h in h_guard.iter() {
                if &h.edge_type == edge_type && store.has_edge(h.edge_id) {
                    bounded.push(BiTemporalEntry {
                        id: h.edge_id,
                        valid_from_ns: h.valid_from_ns,
                        valid_to_ns: h.valid_to_ns,
                        system_from_ns: h.system_from_ns,
                        system_to_ns: h.system_to_ns,
                    });
                }
            }
        }

        let built = Arc::new(BiTemporalIndexPartition::build(
            epoch, hlen, bounded, unbounded,
        ));
        if let Ok(mut guard) = self.edge_cache.write() {
            guard.insert(edge_type.clone(), Arc::clone(&built));
        }
        built
    }
}

/// Atomically enforce `EXCLUSIVE TEMPORAL` rules when `edge_id` is created or updated.
pub fn enforce_exclusive_temporal_on_store_edge(
    store: &mut GraphStore,
    edge_id: EdgeId,
) -> GraphResult<()> {
    if !store.bitemporal.has_exclusive_rules() {
        return Ok(());
    }
    let Some(edge) = store.get_edge(edge_id) else {
        return Ok(());
    };
    let rules = store.bitemporal.rules_for_edge_type(&edge.edge_type);
    if rules.is_empty() {
        return Ok(());
    }
    let src = edge.source;
    let dst = edge.target;
    let edge_type = edge.edge_type.clone();

    let matching_rule = rules.into_iter().find(|r| {
        let src_ok = match &r.source_label {
            None => true,
            Some(l) => store.get_node(src).is_some_and(|n| n.has_label(l)),
        };
        let dst_ok = match &r.target_label {
            None => true,
            Some(l) => store.get_node(dst).is_some_and(|n| n.has_label(l)),
        };
        src_ok && dst_ok
    });
    let Some(rule) = matching_rule else {
        return Ok(());
    };

    let new_vf_pv = store.edge_property(edge_id, "valid_from");
    let (new_vf, new_vt, new_sf_raw, new_st, _) =
        extract_bounds_from_fn(|k| store.edge_property(edge_id, k));
    if new_st != POS_INF_NS {
        // Already closed in system time; does not supersede active beliefs.
        return Ok(());
    }

    // Determine transaction system timestamp `t_tx`: use explicit `system_from` if supplied,
    // otherwise assign monotonic system clock and stamp `system_from` onto the new edge.
    let (tx_pv, tx_ns) = match store.edge_property(edge_id, "system_from") {
        Some(pv) => match property_to_instant_ns(&pv) {
            Some(ns) => (pv, ns),
            None => {
                let ms = store.bitemporal.next_system_timestamp_ms();
                (PropertyValue::Integer(ms), (ms as i128) * 1_000_000)
            }
        },
        None => {
            let ms = store.bitemporal.next_system_timestamp_ms();
            let pv = PropertyValue::Integer(ms);
            store.set_edge_property_sparse(edge_id, "system_from", pv.clone());
            (pv, (ms as i128) * 1_000_000)
        }
    };
    let _ = new_sf_raw;

    // Inspect sibling outgoing edges of `edge_type` from `src`
    let siblings: Vec<EdgeId> = store
        .get_outgoing_edges(src)
        .into_iter()
        .filter(|e| e.id != edge_id && e.edge_type == edge_type)
        .map(|e| e.id)
        .collect();

    let mut to_supersede = Vec::new();
    for sib_id in siblings {
        let (svf, svt, ssf, sst, _) =
            extract_bounds_from_fn(|k| store.edge_property(sib_id, k));
        if sst != POS_INF_NS {
            continue;
        }
        // Valid-time overlap between `[svf, svt)` and `[new_vf, new_vt)`:
        let overlaps = svf < new_vt && new_vf < svt;
        if overlaps {
            if rule.mode == ExclusivityMode::Strict {
                let _ = store.delete_edge(edge_id);
                return Err(GraphError::ConstraintViolation(format!(
                    "TemporalExclusivityViolation: `:{}` on node {} has overlapping valid-time \
                     interval with relationship {}",
                    edge_type.as_str(),
                    src.as_u64(),
                    sib_id.as_u64()
                )));
            }
            to_supersede.push((sib_id, svf, svt, ssf));
        }
    }

    for (sib_id, svf, svt, ssf) in to_supersede {
        // 1. Preserve the prior belief `([svf, svt), [ssf, tx_ns))` in the 2D Bi-Temporal
        //    Historical Column so `AS OF VALID ... SYSTEM t_belief` (`t_belief < tx_ns`)
        //    reconstructs the pre-superseding belief!
        if ssf < tx_ns {
            store
                .bitemporal
                .record_superseded_edge(HistoricalEdgeAssertion {
                    edge_id: sib_id,
                    edge_type: edge_type.clone(),
                    valid_from_ns: svf,
                    valid_to_ns: svt,
                    system_from_ns: ssf,
                    system_to_ns: tx_ns,
                });
        }

        // 2. Atomically close the sibling edge's valid interval at `new_vf` (or retire
        //    its system interval at `tx_pv` if the new assertion completely covers `svf >= new_vf`).
        if let Some(ref vf_val) = new_vf_pv {
            if svf < new_vf {
                store.set_edge_property_sparse(sib_id, "valid_to", vf_val.clone());
                store.set_edge_property_sparse(sib_id, "system_from", tx_pv.clone());
            } else {
                store.set_edge_property_sparse(sib_id, "system_to", tx_pv.clone());
            }
        } else {
            store.set_edge_property_sparse(sib_id, "system_to", tx_pv.clone());
        }
    }

    Ok(())
}

//! Snodgrass Bi-Temporal Property Graph Engine (`Valid Time x System Time`),
//! Centered Interval-Tree Index, and Declarative `EXCLUSIVE TEMPORAL`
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
//! - **Interval-tree index**: built per `:Label` / `:EdgeType` on first use and kept until a
//!   write that can change it: a node of that label or an edge of that type created or
//!   deleted, a label added or removed, or one of its four temporal properties written
//!   (#2777). A write elsewhere leaves it, so a mixed workload does not pay a rebuild of
//!   `O(N log N)` on every query after a write. Writes the store cannot scope this way
//!   (bulk loads, recovery, rollback, `get_node_mut`) still drop every index.
//!   The tree is over *valid time*; system time is checked entry by entry, with a
//!   minimum/maximum per subtree to skip what cannot match. A probe is therefore
//!   `O(log N + v)`, `v` being the entries whose valid time matches whatever their system
//!   time: output-sensitive in one dimension, and `O(N)` at worst with nothing to return.
//!   Entities with no bounds match every probe and are added to that.
//! - **Superseded beliefs**: when an `EXCLUSIVE TEMPORAL` rule closes an active edge, or a
//!   statement corrects one, what the edge said until then is kept with the system time it
//!   was believed for, so `AS OF VALID t_world SYSTEM t_belief` answers as of `t_belief`.
//!   The relationship is found by what it said then; its properties read as they are now.
//! - **Scope**: rules bind Cypher statements, judged once at the end of each. Bulk loads,
//!   imports and direct [`GraphStore`] calls are not checked. Rules and superseded beliefs
//!   are in memory only, which is why a store that persists its writes refuses a rule.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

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
        PropertyValue::Float(f) if f.is_finite() => Some((*f * 1e6) as i128),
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

/// [`property_to_instant_ns`] for the index, which must never lose a row the
/// predicate keeps. A float rounds here, so it is left unordered: as an entity's
/// bound it is open, and as a query's bound the index is not used.
pub fn indexable_instant_ns(pv: &PropertyValue) -> Option<i128> {
    match pv {
        PropertyValue::Float(_) => None,
        other => property_to_instant_ns(other),
    }
}

/// A bound the index can order by, or nothing, which leaves that side open.
fn index_bound(pv: Option<PropertyValue>) -> Option<PropertyValue> {
    pv.filter(|v| indexable_instant_ns(v).is_some())
}

/// `(valid_from, valid_to, system_from, system_to)` in nanoseconds.
pub type Bounds = (i128, i128, i128, i128);

pub(crate) fn is_temporal_key(key: &str) -> bool {
    matches!(key, "valid_from" | "valid_to" | "system_from" | "system_to")
}

pub(crate) fn edge_bounds(store: &GraphStore, id: EdgeId) -> Bounds {
    let (vf, vt, sf, st, _) = extract_bounds_from_fn(|k| store.edge_property(id, k));
    (vf, vt, sf, st)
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

/// Cached 2D Bi-Temporal Index for one `:Label` or `:EdgeType`. Kept until a
/// write drops it ([`BiTemporalStore::invalidate_label`] and the like) or the
/// superseded-belief history moves.
#[derive(Debug, Clone)]
pub struct BiTemporalIndexPartition<Id: Copy> {
    pub built_history_len: usize,
    root: Option<Box<IntervalTreeNode<Id>>>,
    /// Entities with open-open `(-inf, +inf) x (-inf, +inf)` intervals (zero bounds set).
    unbounded: Vec<Id>,
}

impl<Id: Copy + Eq + std::hash::Hash + Ord> BiTemporalIndexPartition<Id> {
    pub fn build(
        history_len: usize,
        bounded: Vec<BiTemporalEntry<Id>>,
        unbounded: Vec<Id>,
    ) -> Self {
        let mut valid_bounded = Vec::with_capacity(bounded.len());
        let mut unbounded = unbounded;
        for e in bounded {
            if e.valid_from_ns < e.valid_to_ns && e.system_from_ns < e.system_to_ns {
                valid_bounded.push(e);
            } else {
                // The tree cannot place an interval that ends before it starts,
                // and a window can still satisfy the predicate on one.
                unbounded.push(e.id);
            }
        }
        Self {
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

/// What one statement did to relationships' intervals: in order of first touch,
/// each with its bounds before the statement, or `None` if the statement made it.
#[derive(Default)]
struct StatementWrites {
    order: Vec<EdgeId>,
    before: HashMap<EdgeId, Option<Bounds>>,
}

/// Superseded beliefs by relationship.
#[derive(Default)]
struct History {
    by_edge: HashMap<EdgeId, Vec<HistoricalEdgeAssertion>>,
    /// Moves on every change, for the index to notice one.
    version: usize,
}

/// Store-level Bi-Temporal Index & Exclusive Temporal Rule Registry (`GraphStore.bitemporal`).
pub struct BiTemporalStore {
    has_rules: AtomicBool,
    /// Whether a statement is running that has rules to answer to.
    recording: AtomicBool,
    writes: Mutex<StatementWrites>,
    synthetic_sys_clock_ms: AtomicI64,
    rules: RwLock<HashMap<EdgeType, Vec<ExclusiveTemporalRule>>>,
    history: RwLock<History>,
    label_cache: RwLock<HashMap<Label, Arc<BiTemporalIndexPartition<NodeId>>>>,
    edge_cache: RwLock<HashMap<EdgeType, Arc<BiTemporalIndexPartition<EdgeId>>>>,
    /// Whether either cache holds anything: every write asks, and the answer
    /// is almost always no, so the common case is one relaxed load.
    cached_any: AtomicBool,
    /// Moves on every invalidation. A build that saw it move kept a view the
    /// write it raced has since changed, and is not cached.
    generation: AtomicU64,
    /// While above zero, a write that knows what it changes is running and
    /// drops what it changed itself, so `invalidate_all` from inside it is
    /// held back ([`BiTemporalStore::scoped_write`]).
    scoped_depth: AtomicU32,
    /// Index builds, for tests and the benchmark to see a rebuild happen.
    builds: AtomicU64,
}

/// What a scoped write changes, dropped from the caches when it ends.
#[derive(Debug, Default)]
pub(crate) struct WriteScope {
    pub labels: Vec<Label>,
    pub edge_types: Vec<EdgeType>,
}

/// Held for the length of a write that knows what it changes. On drop -- also
/// on an early return or a panic -- it drops exactly that and lets
/// `invalidate_all` through again.
pub(crate) struct ScopedWrite {
    store: Arc<BiTemporalStore>,
    scope: WriteScope,
}

impl Drop for ScopedWrite {
    fn drop(&mut self) {
        self.store.scoped_depth.fetch_sub(1, Ordering::Relaxed);
        for l in &self.scope.labels {
            self.store.invalidate_label(l);
        }
        for t in &self.scope.edge_types {
            self.store.invalidate_edge_type(t);
        }
    }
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
            recording: AtomicBool::new(false),
            writes: Mutex::new(StatementWrites::default()),
            synthetic_sys_clock_ms: AtomicI64::new(1),
            rules: RwLock::new(HashMap::new()),
            history: RwLock::new(History::default()),
            label_cache: RwLock::new(HashMap::new()),
            edge_cache: RwLock::new(HashMap::new()),
            cached_any: AtomicBool::new(false),
            generation: AtomicU64::new(0),
            scoped_depth: AtomicU32::new(0),
            builds: AtomicU64::new(0),
        }
    }

    /// Whether any index is cached: a write with nothing to drop skips the rest.
    #[inline]
    pub fn has_cached_index(&self) -> bool {
        self.cached_any.load(Ordering::Relaxed)
    }

    /// Index builds since the store was made.
    pub fn index_builds(&self) -> u64 {
        self.builds.load(Ordering::Relaxed)
    }

    /// Drop every cached index: a write the store cannot say the scope of.
    /// Held back while a [`ScopedWrite`] is open, which drops its own scope.
    pub fn invalidate_all(&self) {
        if !self.cached_any.load(Ordering::Relaxed) || self.scoped_depth.load(Ordering::Relaxed) > 0
        {
            return;
        }
        self.generation.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut g) = self.label_cache.write() {
            g.clear();
        }
        if let Ok(mut g) = self.edge_cache.write() {
            g.clear();
        }
        self.cached_any.store(false, Ordering::Relaxed);
    }

    /// Drop the index of `label`.
    pub fn invalidate_label(&self, label: &Label) {
        if !self.cached_any.load(Ordering::Relaxed) {
            return;
        }
        self.generation.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut g) = self.label_cache.write() {
            g.remove(label);
        }
    }

    /// Drop the index of `edge_type`.
    pub fn invalidate_edge_type(&self, edge_type: &EdgeType) {
        if !self.cached_any.load(Ordering::Relaxed) {
            return;
        }
        self.generation.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut g) = self.edge_cache.write() {
            g.remove(edge_type);
        }
    }

    /// Open a write that drops only `scope` when it ends. `None` when nothing
    /// is cached: the write then runs unscoped, and any index built while it
    /// runs is still dropped by the epoch bumps inside it.
    pub(crate) fn scoped_write(
        self: &Arc<Self>,
        scope: impl FnOnce() -> WriteScope,
    ) -> Option<ScopedWrite> {
        if !self.has_cached_index() {
            return None;
        }
        self.scoped_depth.fetch_add(1, Ordering::Relaxed);
        Some(ScopedWrite {
            store: Arc::clone(self),
            scope: scope(),
        })
    }

    /// Cache `built` under `key` unless an invalidation ran since `seen`.
    fn keep<K: std::hash::Hash + Eq, V>(
        &self,
        cache: &RwLock<HashMap<K, Arc<V>>>,
        key: K,
        built: &Arc<V>,
        seen: u64,
    ) {
        if let Ok(mut guard) = cache.write() {
            if self.generation.load(Ordering::Relaxed) == seen {
                guard.insert(key, Arc::clone(built));
                self.cached_any.store(true, Ordering::Relaxed);
            }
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

    /// Start collecting what a statement writes, if any rule could care.
    pub(crate) fn begin_statement(&self) {
        *self.statement_writes() = StatementWrites::default();
        self.recording.store(self.has_exclusive_rules(), Ordering::Release);
    }

    pub(crate) fn end_statement(&self) {
        self.recording.store(false, Ordering::Release);
    }

    #[inline]
    pub(crate) fn is_recording(&self) -> bool {
        self.recording.load(Ordering::Relaxed)
    }

    fn statement_writes(&self) -> std::sync::MutexGuard<'_, StatementWrites> {
        self.writes.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(crate) fn note_created(&self, id: EdgeId) {
        let mut w = self.statement_writes();
        w.order.push(id);
        w.before.insert(id, None);
    }

    pub(crate) fn note_changed(&self, id: EdgeId, before: impl FnOnce() -> Bounds) {
        let mut w = self.statement_writes();
        if !w.before.contains_key(&id) {
            w.order.push(id);
            w.before.insert(id, Some(before()));
        }
    }

    /// The collected writes; collecting stops, so that closing an interval does
    /// not count as a write of the statement's own.
    pub(crate) fn take_statement_writes(&self) -> Vec<(EdgeId, Option<Bounds>)> {
        self.end_statement();
        let StatementWrites { order, mut before } = std::mem::take(&mut *self.statement_writes());
        order.into_iter().filter_map(|id| before.remove(&id).map(|b| (id, b))).collect()
    }

    fn history_mut(&self) -> std::sync::RwLockWriteGuard<'_, History> {
        let mut h = self.history.write().unwrap_or_else(|p| p.into_inner());
        h.version += 1;
        h
    }

    fn history_ref(&self) -> std::sync::RwLockReadGuard<'_, History> {
        self.history.read().unwrap_or_else(|p| p.into_inner())
    }

    pub(crate) fn record_superseded_edge(&self, assertion: HistoricalEdgeAssertion) {
        self.history_mut().by_edge.entry(assertion.edge_id).or_default().push(assertion);
    }

    /// Take back the newest belief recorded for `id`, for ROLLBACK.
    pub(crate) fn drop_last_belief(&self, id: EdgeId) {
        let mut h = self.history_mut();
        if let Some(beliefs) = h.by_edge.get_mut(&id) {
            beliefs.pop();
            if beliefs.is_empty() {
                h.by_edge.remove(&id);
            }
        }
    }

    pub(crate) fn has_history(&self, id: EdgeId) -> bool {
        self.history_ref().by_edge.contains_key(&id)
    }

    pub(crate) fn forget_edge(&self, id: EdgeId) {
        self.history_mut().by_edge.remove(&id);
    }

    /// Whether `id` once said something, since superseded, that was believed at
    /// `system` and valid somewhere in the closed window `valid`.
    pub fn held_before(&self, id: EdgeId, valid: Option<(i128, i128)>, system: i128) -> bool {
        self.history_ref().by_edge.get(&id).is_some_and(|beliefs| {
            beliefs.iter().any(|b| {
                b.system_from_ns <= system
                    && system < b.system_to_ns
                    && valid.is_none_or(|(from, to)| b.valid_from_ns <= to && from < b.valid_to_ns)
            })
        })
    }

    /// Superseded beliefs held.
    pub fn history_len(&self) -> usize {
        self.history_ref().by_edge.values().map(Vec::len).sum()
    }

    /// Monotonic default system timestamp (epoch ms) when a write does not explicitly set `system_from`.
    pub fn next_system_timestamp_ms(&self) -> i64 {
        let now = chrono::Utc::now().timestamp_millis();
        let prev = self.synthetic_sys_clock_ms.load(Ordering::Relaxed);
        let next = now.max(prev + 1);
        self.synthetic_sys_clock_ms.store(next, Ordering::Relaxed);
        next
    }

    /// Get or lazily build the interval index for `:Label`.
    pub fn label_index(
        &self,
        store: &GraphStore,
        label: &Label,
    ) -> Arc<BiTemporalIndexPartition<NodeId>> {
        let hlen = self.history_ref().version;
        if let Ok(guard) = self.label_cache.read() {
            if let Some(cached) = guard.get(label) {
                if cached.built_history_len == hlen {
                    return Arc::clone(cached);
                }
            }
        }
        let seen = self.generation.load(Ordering::Relaxed);
        self.builds.fetch_add(1, Ordering::Relaxed);

        let nodes = store.get_nodes_by_label(label);
        let mut bounded = Vec::new();
        let mut unbounded = Vec::new();
        for node in nodes {
            let nid = node.id;
            let (vf, vt, sf, st, is_unbounded) =
                extract_bounds_from_fn(|k| index_bound(store.node_property(nid, k)));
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

        let built = Arc::new(BiTemporalIndexPartition::build(hlen, bounded, unbounded));
        self.keep(&self.label_cache, label.clone(), &built, seen);
        built
    }

    /// Get or lazily build the interval index for `:EdgeType`,
    /// combining live edges and superseded historical belief intervals!
    pub fn edge_type_index(
        &self,
        store: &GraphStore,
        edge_type: &EdgeType,
    ) -> Arc<BiTemporalIndexPartition<EdgeId>> {
        let hlen = self.history_ref().version;
        if let Ok(guard) = self.edge_cache.read() {
            if let Some(cached) = guard.get(edge_type) {
                if cached.built_history_len == hlen {
                    return Arc::clone(cached);
                }
            }
        }
        let seen = self.generation.load(Ordering::Relaxed);
        self.builds.fetch_add(1, Ordering::Relaxed);

        let eids = store.edge_ids_of_type(edge_type);
        let mut bounded = Vec::with_capacity(eids.len());
        let mut unbounded = Vec::new();
        for eid in eids {
            let (vf, vt, sf, st, is_unbounded) =
                extract_bounds_from_fn(|k| index_bound(store.edge_property(eid, k)));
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

        for h in self.history_ref().by_edge.values().flatten() {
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

        let built = Arc::new(BiTemporalIndexPartition::build(hlen, bounded, unbounded));
        self.keep(&self.edge_cache, edge_type.clone(), &built, seen);
        built
    }
}

/// Apply the `EXCLUSIVE TEMPORAL` rule `edge_id` falls under, if any, to the
/// interval the statement left it with. `before` is its bounds before the
/// statement, or `None` if the statement created it.
pub(crate) fn enforce_exclusive_temporal_on_store_edge(
    store: &mut GraphStore,
    edge_id: EdgeId,
    before: Option<Bounds>,
) -> GraphResult<()> {
    let Some(edge) = store.get_edge(edge_id) else {
        return Ok(());
    };
    let (src, dst, edge_type) = (edge.source, edge.target, edge.edge_type.clone());
    let has = |id: NodeId, label: &Option<Label>| match label {
        None => true,
        Some(l) => store.get_node(id).is_some_and(|n| n.has_label(l)),
    };
    let Some(rule) = store
        .bitemporal
        .rules_for_edge_type(&edge_type)
        .into_iter()
        .find(|r| has(src, &r.source_label) && has(dst, &r.target_label))
    else {
        return Ok(());
    };

    let now = edge_bounds(store, edge_id);
    let (new_vf, new_vt, new_sf, new_st) = now;
    // Closed in system time, unchanged, or holding at no time at all: it
    // contradicts nothing.
    if new_st != POS_INF_NS || before == Some(now) || new_vf >= new_vt {
        return Ok(());
    }

    // The transaction time: the `system_from` this statement wrote, or the clock.
    let written = match before {
        None => new_sf != NEG_INF_NS,
        Some((_, _, old_sf, _)) => new_sf != old_sf,
    };
    let (tx_pv, tx_ns) = match store.edge_property(edge_id, "system_from") {
        Some(pv) if written => (pv, new_sf),
        _ => {
            let ms = store.bitemporal.next_system_timestamp_ms();
            let pv = PropertyValue::Integer(ms);
            store.set_edge_property_sparse(edge_id, "system_from", pv.clone());
            (pv, i128::from(ms) * 1_000_000)
        }
    };

    // What an edge said until now, kept for `SYSTEM` queries.
    let remember = |store: &mut GraphStore, id: EdgeId, (vf, vt, sf, _): Bounds| {
        if sf < tx_ns {
            store.record_superseded(HistoricalEdgeAssertion {
                edge_id: id,
                edge_type: edge_type.clone(),
                valid_from_ns: vf,
                valid_to_ns: vt,
                system_from_ns: sf,
                system_to_ns: tx_ns,
            });
        }
    };
    if let Some(old) = before {
        if old.3 == POS_INF_NS && (old.0, old.1) != (new_vf, new_vt) {
            remember(store, edge_id, old);
        }
    }

    let siblings: Vec<(EdgeId, NodeId, Bounds)> = store
        .get_outgoing_edges(src)
        .into_iter()
        .filter(|e| e.id != edge_id && e.edge_type == edge_type)
        .map(|e| (e.id, e.target))
        .map(|(id, target)| (id, target, edge_bounds(store, id)))
        .filter(|(_, _, (vf, vt, _, st))| *st == POS_INF_NS && *vf < new_vt && new_vf < *vt)
        .collect();
    if let (ExclusivityMode::Strict, Some((sib_id, ..))) = (rule.mode, siblings.first()) {
        return Err(GraphError::ConstraintViolation(format!(
            "TemporalExclusivityViolation: `:{}` on node {} has overlapping valid-time \
             interval with relationship {}",
            edge_type.as_str(),
            src.as_u64(),
            sib_id.as_u64()
        )));
    }

    // A bound that is finite was read from its property.
    let new_from = store.edge_property(edge_id, "valid_from");
    let new_to = store.edge_property(edge_id, "valid_to");
    for (sib_id, target, old) in siblings {
        let (sib_vf, sib_vt, sib_sf, _) = old;
        remember(store, sib_id, old);
        // The parts of the sibling's interval the new one does not cover.
        let head = new_from.clone().filter(|_| sib_vf < new_vf);
        let tail = new_to.clone().filter(|_| new_vt < sib_vt);
        let copied = (head.is_some() && tail.is_some())
            .then(|| store.get_edge(sib_id).map(|e| e.properties.clone()))
            .flatten();
        match (head, tail) {
            (None, None) => {
                store.set_edge_property_sparse(sib_id, "system_to", tx_pv.clone());
                continue;
            }
            (Some(until), None) => store.set_edge_property_sparse(sib_id, "valid_to", until),
            (None, Some(from)) => store.set_edge_property_sparse(sib_id, "valid_from", from),
            (Some(until), Some(from)) => {
                store.set_edge_property_sparse(sib_id, "valid_to", until);
                let rest = store.create_edge(src, target, edge_type.clone())?;
                for (key, value) in copied.unwrap_or_default() {
                    store.set_edge_property_sparse(rest, key, value);
                }
                store.set_edge_property_sparse(rest, "valid_from", from);
                store.set_edge_property_sparse(rest, "system_from", tx_pv.clone());
            }
        }
        if sib_sf < tx_ns {
            store.set_edge_property_sparse(sib_id, "system_from", tx_pv.clone());
        }
    }

    Ok(())
}

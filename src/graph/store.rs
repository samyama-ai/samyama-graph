//! # In-Memory Graph Storage -- Adjacency Lists, Indices, and Statistics
//!
//! [`GraphStore`] is the central data structure of the Samyama graph engine. It
//! holds all nodes, edges, indices, and metadata in memory, optimized for the
//! access patterns of a graph query engine.
//!
//! ## Why adjacency lists, not adjacency matrices?
//!
//! An adjacency matrix for V vertices requires O(V^2) space and O(V) time to
//! find a node's neighbors. Real-world graphs are overwhelmingly **sparse** --
//! a social network with 1 million users might have 100 million edges, but a
//! matrix would need 10^12 cells. Adjacency lists use O(V + E) space and give
//! O(degree) neighbor iteration -- a far better fit.
//!
//! ## Arena allocation with MVCC versioning
//!
//! Nodes and edges are stored in `Vec<Vec<T>>` structures (arena allocation).
//! The outer `Vec` is indexed by entity ID (acting as a dense array), and the
//! inner `Vec` holds successive **MVCC versions** of that entity. This layout
//! gives O(1) lookup by ID (direct indexing, no hash computation), excellent
//! cache locality for sequential scans, and natural support for snapshot reads
//! at any historical version. This is similar to how PostgreSQL stores tuple
//! versions in heap pages, but without the overhead of disk I/O.
//!
//! ## Sorted adjacency lists and `edge_between()`
//!
//! The `outgoing` and `incoming` adjacency lists store `Vec<(NodeId, EdgeId)>`
//! tuples **sorted by NodeId**. This enables `edge_between(a, b)` to use
//! **binary search** with O(log d) complexity (where d = degree of the node),
//! which is critical for the `ExpandIntoOperator` that checks edge existence
//! between two already-bound nodes in triangle-pattern queries.
//!
//! ## Secondary indices: label and edge-type
//!
//! `label_index: HashMap<Label, NodeIdSet>` (a Roaring bitmap per label) and
//! `edge_type_index: HashMap<EdgeType, HashSet<EdgeId>>` act as secondary
//! indices, analogous to B-tree indices in an RDBMS. When a Cypher query
//! specifies `MATCH (n:Person)`, the engine looks up the `Person` entry in
//! `label_index` and scans only matching nodes, avoiding a full table scan.
//! We use `HashMap` (not `BTreeMap`) because we only need equality lookups
//! on labels, not range scans.
//!
//! ## ColumnStore integration (late materialization)
//!
//! `node_columns` and `edge_columns` provide **columnar storage** for
//! frequently accessed properties. In the traditional row store (`PropertyMap`
//! on each node), reading one property from 1000 nodes touches 1000 scattered
//! `HashMap`s. The columnar store groups all values of the same property
//! contiguously, enabling vectorized reads and better CPU cache utilization.
//! The query engine uses **late materialization**: scan operators produce
//! lightweight `Value::NodeRef(id)` references instead of cloning full nodes,
//! and properties are resolved on demand from the column store.
//!
//! ## GraphStatistics for cost-based optimization
//!
//! The query planner uses [`GraphStatistics`] to estimate the cardinality
//! (number of rows) at each stage of a query plan, choosing the plan with
//! the lowest estimated cost. See the struct documentation for details.
//!
//! ## Key Rust patterns
//!
//! - **`Vec<Vec<T>>` arena**: dense ID-indexed storage avoids HashMap overhead;
//!   inner Vec holds MVCC versions.
//! - **`HashMap` vs `BTreeMap`**: `HashMap` is used for indices because we need
//!   O(1) point lookups (label equality), not ordered iteration. `BTreeMap`
//!   would add an unnecessary O(log n) factor.
//! - **`Arc`**: `vector_index` and `property_index` are wrapped in `Arc`
//!   (atomic reference counting) for shared ownership across the query engine
//!   and background index-maintenance tasks.
//! - **`thiserror`**: the [`GraphError`] enum uses the `thiserror` crate's
//!   derive macro to auto-generate `Display` and `Error` implementations,
//!   reducing boilerplate for error types.
//!
//! ## Requirements coverage
//!
//! - REQ-GRAPH-001: Property graph data model
//! - REQ-MEM-001: In-memory storage
//! - REQ-MEM-003: Memory-optimized data structures

use super::catalog::GraphCatalog;
use super::edge::{Edge, EdgeView};
use super::node::Node;
use super::node_id_set::NodeIdSet;
use super::property::{PropertyMap, PropertyValue};
use super::signals::{SignalEntity, SignalIngestError};
use super::types::{EdgeId, EdgeType, Label, NodeId};
use crate::vector::{VectorIndexManager, DistanceMetric, VectorResult};
use crate::index::IndexManager;
use crate::index::hierarchy::HierarchyIndexManager;
use crate::graph::storage::ColumnStore;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use std::collections::{HashMap, HashSet};
use rustc_hash::FxHashMap;
use std::sync::Arc;
use thiserror::Error;
use crate::agent::{AgentRuntime, tools::WebSearchTool};

/// The values [`GraphStore::derived`] keeps: per type, the epoch it was built
/// at and the value.
#[derive(Default)]
struct DerivedCache(
    std::sync::RwLock<HashMap<std::any::TypeId, (u64, Arc<dyn std::any::Any + Send + Sync>)>>,
);

impl std::fmt::Debug for DerivedCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let n = self.0.read().map(|m| m.len()).unwrap_or(0);
        f.debug_struct("DerivedCache").field("entries", &n).finish()
    }
}

mod checkpoint;
pub use checkpoint::{EntityRef, GraphDiff, LabelChange, PropertyChange, RollbackConflict, RollbackStats};

// Add chrono dependency (local hack like in node.rs)
mod chrono {
    pub struct Utc;
    impl Utc {
        pub fn now() -> DateTime {
            DateTime
        }
    }
    pub struct DateTime;
    impl DateTime {
        pub fn timestamp_millis(&self) -> i64 {
            // Use system time for now
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX))
                .unwrap_or(0)
        }
    }
}

/// Errors that can occur during graph operations
#[derive(Error, Debug, PartialEq)]
pub enum GraphError {
    #[error("Node {0} not found")]
    NodeNotFound(NodeId),

    #[error("Edge {0} not found")]
    EdgeNotFound(EdgeId),

    #[error("Node {0} already exists")]
    NodeAlreadyExists(NodeId),

    #[error("Edge {0} already exists")]
    EdgeAlreadyExists(EdgeId),

    #[error("Invalid edge: source node {0} does not exist")]
    InvalidEdgeSource(NodeId),

    #[error("Invalid edge: target node {0} does not exist")]
    InvalidEdgeTarget(NodeId),

    #[error("Transaction {0} not found")]
    TransactionNotFound(TxnId),

    #[error("Transaction {0} is not active")]
    TransactionNotActive(TxnId),

    #[error("Write conflict: {0}")]
    WriteConflict(String),

    #[error("Constraint violation: {0}")]
    ConstraintViolation(String),

    /// The write would take the tenant past a configured resource quota, and
    /// is refused before it reaches the store (#1483).
    #[error("Quota exceeded: {0}")]
    QuotaExceeded(String),

    /// A key lookup named a `(label, property)` with no unique constraint, so
    /// no index can answer it with at most one node (#542).
    #[error("No unique constraint on :{label}({property})")]
    NoUniqueConstraint { label: String, property: String },

    /// A checkpoint version that is not pinned: never taken, already
    /// released, or already rolled back to (#2093).
    #[error("Checkpoint {0} is not pinned")]
    CheckpointNotPinned(u64),

    /// A checkpoint operation the store cannot run in its present state, such
    /// as one inside an open session transaction (#2093).
    #[error("Checkpoint refused: {0}")]
    CheckpointRefused(String),

    /// `rollback_to` refused because another writer committed changes to
    /// entities the rollback would undo. Carries the diff (#2093).
    #[error("{0}")]
    RollbackConflict(Box<RollbackConflict>),
}

pub type GraphResult<T> = Result<T, GraphError>;

/// How much a statement may add before its writes are refused (#1483).
///
/// # Why this is here and not in the quota checker
///
/// The tenant quota used to be checked inside `PersistenceManager::apply_mutations`,
/// which runs *after* the statement has already written to the store. A breach was
/// therefore not a rejected write: the rows were in memory and not on disk, the
/// durability invariant really was broken, and the process went read-only for every
/// write it served — including writes that had nothing to do with the quota. The
/// ceiling was also soft by one batch: 1,200,000 nodes were admitted against a
/// stated 1,000,000.
///
/// A quota is an admission decision, so it is taken before the row exists. The store
/// is the one place every write passes through, but it knows nothing about tenants.
/// So the caller resolves the tenant's numbers once per statement — one `O(1)` read
/// of the usage counter — and hands the store an absolute ceiling. The store then
/// charges each birth against it, which is a `u64` compare per row.
///
/// `used` is what the quota counter held when the statement began; the store adds
/// what the statement has created since. Splitting it this way keeps the message
/// honest — it reports the real total against the real limit, not a per-statement
/// budget nobody configured.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WriteAdmission {
    /// Nodes already counted against the quota when the statement began.
    pub nodes_used: u64,
    /// The node ceiling, or `None` for no limit.
    pub max_nodes: Option<u64>,
    /// Edges already counted against the quota when the statement began.
    pub edges_used: u64,
    /// The edge ceiling, or `None` for no limit.
    pub max_edges: Option<u64>,
}

/// Statistics about graph contents for **cost-based query optimization**.
///
/// # What is cardinality estimation?
///
/// Every query plan is a tree of operators (scan, filter, join, sort, ...).
/// The query planner must choose among many possible orderings of these
/// operators. To compare plans, it estimates the **cardinality** (number of
/// rows) flowing through each operator. For example, if `:Person` has 10,000
/// nodes and `:Company` has 500, the planner should scan `:Company` first in
/// a join -- fewer rows means less work at every subsequent stage.
///
/// # How selectivity works
///
/// **Selectivity** is the probability that a predicate evaluates to `true`
/// for a randomly chosen row. A selectivity of 0.01 on a 10,000-row scan
/// means the filter will pass approximately 100 rows. Selectivity is
/// estimated as `1 / distinct_count` for equality predicates (assuming a
/// uniform distribution). The `null_fraction` is subtracted before
/// estimation because NULL values never match equality predicates.
///
/// # Sampling approach for property stats
///
/// Computing exact statistics for every property on every label would be
/// expensive in a large graph. Instead, `compute_statistics()` samples the
/// first 1,000 nodes per label and extrapolates `distinct_count`,
/// `null_fraction`, and `selectivity`. This is similar to PostgreSQL's
/// `ANALYZE` command, which samples a configurable fraction of each table.
/// The trade-off is speed vs. accuracy -- sampling may miss rare values,
/// but is sufficient for plan selection in practice.
#[derive(Debug, Clone)]
pub struct GraphStatistics {
    /// Total number of nodes
    pub total_nodes: usize,
    /// Total number of edges
    pub total_edges: usize,
    /// Node count per label
    pub label_counts: HashMap<Label, usize>,
    /// Edge count per type
    pub edge_type_counts: HashMap<EdgeType, usize>,
    /// Average outgoing degree
    pub avg_out_degree: f64,
    /// Property statistics per (label, property_name)
    pub property_stats: HashMap<(Label, String), PropertyStats>,
}

/// Statistics about a specific property
#[derive(Debug, Clone)]
pub struct PropertyStats {
    /// Fraction of nodes with this label that have NULL for this property
    pub null_fraction: f64,
    /// Estimated number of distinct values
    pub distinct_count: usize,
    /// Selectivity: probability of matching a random value (1/distinct_count)
    ///
    /// This is the uniform-distribution assumption. It is exactly right when
    /// the data is uniform and wrong in both directions at once when it is
    /// not -- measured at 30% of values within 2x under heavy skew, with the
    /// most common value underestimated 5x while the rarest was overestimated
    /// 20x (`benches/cardinality_accuracy.rs`, #478). `most_common` is what
    /// corrects the head of the distribution, where that damage concentrates.
    pub selectivity: f64,
    /// The most frequently observed values and their sampled frequency, as a
    /// fraction of non-null observations. Bounded to `MAX_MCV` entries.
    ///
    /// Empty when a property was never sampled, which is why the value-aware
    /// estimator falls back rather than assuming absence means rarity.
    pub most_common: Vec<(PropertyValue, f64)>,
    /// Equi-depth histogram of the sampled values, for range predicates
    /// (#478). `None` when the values are not all of one orderable kind.
    pub histogram: Option<Histogram>,
}

/// How many values to retain per (label, property). Small on purpose: the
/// point is to capture the head of a skewed distribution, and the tail is what
/// histograms are for.
pub const MAX_MCV: usize = 16;

/// Buckets per equi-depth histogram (#478).
pub const HISTOGRAM_BUCKETS: usize = 64;

/// A string bound is kept to this many characters. Bounds are only compared,
/// and a long text property would otherwise hold 65 copies of its longest
/// values in the statistics.
const HISTOGRAM_TEXT_BOUND: usize = 64;

/// The axis a numeric histogram's values sit on. Cypher compares an integer
/// with a float but not a date with a number, so each temporal kind is its own
/// axis and a literal on another axis gets no estimate from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistogramAxis {
    /// `Integer` and `Float`.
    Number,
    /// An instant: `ZonedDateTime`, and the legacy millisecond `DateTime`,
    /// which reads as a UTC `ZonedDateTime`. In seconds.
    Instant,
    /// `LocalDateTime`, in wall-clock seconds.
    LocalDateTime,
    /// `Date`, in days.
    Date,
    /// `LocalTime`, in nanoseconds of the day.
    LocalTime,
}

impl HistogramAxis {
    /// `value` as a position on its axis, or `None` for a value no numeric
    /// histogram orders.
    pub fn of(value: &PropertyValue) -> Option<(HistogramAxis, f64)> {
        match value {
            PropertyValue::Integer(i) => Some((HistogramAxis::Number, *i as f64)),
            PropertyValue::Float(f) if !f.is_nan() => Some((HistogramAxis::Number, *f)),
            PropertyValue::DateTime(ms) => Some((HistogramAxis::Instant, *ms as f64 / 1000.0)),
            PropertyValue::ZonedDateTime { secs, nanos, .. } => {
                Some((HistogramAxis::Instant, *secs as f64 + *nanos as f64 / 1e9))
            }
            PropertyValue::LocalDateTime { secs, nanos } => {
                Some((HistogramAxis::LocalDateTime, *secs as f64 + *nanos as f64 / 1e9))
            }
            PropertyValue::Date(d) => Some((HistogramAxis::Date, *d as f64)),
            PropertyValue::LocalTime(n) => Some((HistogramAxis::LocalTime, *n as f64)),
            _ => None,
        }
    }
}

/// How `a` orders against `b` on a histogram's axes: numbers with numbers,
/// each temporal kind with itself, text with text. `None` across kinds, where
/// Cypher's comparison is null.
fn histogram_order(a: &PropertyValue, b: &PropertyValue) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (PropertyValue::String(x), PropertyValue::String(y)) => Some(x.cmp(y)),
        _ => {
            let ((ax, x), (bx, y)) = (HistogramAxis::of(a)?, HistogramAxis::of(b)?);
            if ax != bx {
                return None;
            }
            x.partial_cmp(&y)
        }
    }
}

/// An equi-depth histogram over the sampled non-null values of a property
/// (#478): `bounds[0]` is the least value, `bounds[k]` the greatest, and each
/// of the `k` buckets between two bounds holds about `1/k` of the values.
///
/// It answers what the 1/3 guess for every range predicate could not: on a
/// skewed property `x < 10` may keep almost nothing or almost everything. The
/// mass *at* a value comes from the most-common-value list, which is what the
/// histogram cannot see -- a value repeated across many buckets is a run of
/// equal bounds, and the estimate of `<` and `<=` must differ by exactly it.
#[derive(Debug, Clone, PartialEq)]
pub enum Histogram {
    Numeric { axis: HistogramAxis, bounds: Vec<f64> },
    Text { bounds: Vec<String> },
}

impl Histogram {
    /// Build from sampled values, or `None` unless at least two are of one
    /// orderable kind and no value is of another.
    pub fn build(values: &[PropertyValue]) -> Option<Histogram> {
        if values.len() < 2 {
            return None;
        }
        if let PropertyValue::String(_) = &values[0] {
            let mut texts: Vec<&str> = Vec::with_capacity(values.len());
            for v in values {
                let PropertyValue::String(t) = v else { return None };
                texts.push(t);
            }
            texts.sort_unstable();
            let bounds = Self::quantiles(&texts)
                .into_iter()
                .map(|t| t.chars().take(HISTOGRAM_TEXT_BOUND).collect())
                .collect();
            return Some(Histogram::Text { bounds });
        }
        let (axis, _) = HistogramAxis::of(&values[0])?;
        let mut keys: Vec<f64> = Vec::with_capacity(values.len());
        for v in values {
            match HistogramAxis::of(v) {
                Some((a, k)) if a == axis => keys.push(k),
                _ => return None,
            }
        }
        keys.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        Some(Histogram::Numeric { axis, bounds: Self::quantiles(&keys) })
    }

    /// `HISTOGRAM_BUCKETS + 1` quantiles of a sorted slice, or one per value
    /// when there are fewer.
    fn quantiles<T: Clone>(sorted: &[T]) -> Vec<T> {
        let n = sorted.len();
        let k = HISTOGRAM_BUCKETS.min(n - 1);
        (0..=k).map(|j| sorted[j * (n - 1) / k].clone()).collect()
    }

    /// The fraction of values strictly below `x`, or `None` when `x` is not
    /// on this histogram's axis -- a comparison Cypher answers with null.
    pub fn fraction_below(&self, x: &PropertyValue) -> Option<f64> {
        fn cdf<T: PartialOrd>(bounds: &[T], x: &T, within: impl Fn(&T, &T) -> f64) -> f64 {
            let k = bounds.len() - 1;
            // The first bound at or above x: the buckets before it are below.
            let j = bounds.partition_point(|b| b < x);
            if j == 0 {
                return 0.0;
            }
            if j > k {
                return 1.0;
            }
            ((j - 1) as f64 + within(&bounds[j - 1], &bounds[j])) / k as f64
        }
        match (self, x) {
            (Histogram::Text { bounds }, PropertyValue::String(t)) => {
                let t: String = t.chars().take(HISTOGRAM_TEXT_BOUND).collect();
                // No arithmetic between strings: half a bucket.
                Some(cdf(bounds, &t, |_, _| 0.5))
            }
            (Histogram::Numeric { axis, bounds }, _) => {
                let (a, v) = HistogramAxis::of(x)?;
                if a != *axis {
                    return None;
                }
                Some(cdf(bounds, &v, |lo, hi| if hi > lo { ((v - lo) / (hi - lo)).clamp(0.0, 1.0) } else { 1.0 }))
            }
            _ => None,
        }
    }
}

impl GraphStatistics {
    /// Estimate the number of rows from a label scan
    pub fn estimate_label_scan(&self, label: &Label) -> usize {
        self.label_counts.get(label).copied().unwrap_or(self.total_nodes)
    }

    /// Whether `edge_type_counts` accounts for every edge in the graph.
    ///
    /// `compute_statistics` builds the per-type counts by summing the lengths
    /// of `edge_type_index`, and `create_edge_stub` -- the bulk-load path --
    /// deliberately does not maintain that index while still invalidating the
    /// statistics cache. Mid-load the counts are therefore *short*: low for a
    /// type that has some ordinary edges, and absent entirely for a type that
    /// has only stubs. `rebuild_edge_type_index` (via `finish_bulk_load`)
    /// repairs it afterwards.
    ///
    /// Anything that answers a question with these counts rather than
    /// estimating with them has to ask this first, because a short count is a
    /// wrong answer rather than a slow one -- the same reasoning that guards
    /// the fast build in `GraphStore::type_adjacency`. Free to call: both
    /// sides come from the snapshot in hand, so there is no second pass over
    /// the store and no chance of reading the two from different states.
    pub fn edge_type_counts_are_complete(&self) -> bool {
        self.edge_type_counts.values().sum::<usize>() == self.total_edges
    }

    /// Estimate the number of rows after an expand (edge traversal)
    pub fn estimate_expand(&self, edge_type: Option<&EdgeType>) -> f64 {
        match edge_type {
            Some(et) => self.edge_type_counts.get(et).copied().unwrap_or(0) as f64,
            None => self.total_edges as f64,
        }
    }

    /// Estimate selectivity of an equality filter on a property.
    ///
    /// Value-agnostic, and therefore uniform-assuming. Prefer
    /// [`Self::estimate_equality_selectivity_for_value`] wherever the compared
    /// value is known -- which, at the one planner call site, it is.
    pub fn estimate_equality_selectivity(&self, label: &Label, property: &str) -> f64 {
        self.property_stats
            .get(&(label.clone(), property.to_string()))
            .map(|ps| ps.selectivity)
            .unwrap_or(0.1) // Default 10% selectivity
    }

    /// Estimate selectivity of `property = value`, using the most-common-value
    /// list when the value is in it.
    ///
    /// The uniform estimate is `1/distinct_count` for every value alike. Under
    /// skew that is wrong in both directions simultaneously -- too low for the
    /// values that dominate the scan and too high for the ones that barely
    /// occur -- which inverts the plan ordering rather than merely blurring it.
    /// An MCV hit answers with the frequency actually observed.
    ///
    /// A miss deliberately does **not** assume the value is rare. It could be
    /// absent from the list because it is genuinely uncommon, or because the
    /// sample missed it; guessing "rare" on the second case reintroduces the
    /// under-estimate this exists to remove. Instead the residual mass not
    /// covered by the MCVs is spread over the remaining distinct values, which
    /// is the standard treatment and degrades to the old answer when there are
    /// no MCVs at all.
    pub fn estimate_equality_selectivity_for_value(
        &self,
        label: &Label,
        property: &str,
        value: &PropertyValue,
    ) -> f64 {
        let Some(ps) = self.property_stats.get(&(label.clone(), property.to_string())) else {
            return 0.1;
        };
        if let Some((_, freq)) = ps.most_common.iter().find(|(v, _)| v == value) {
            return *freq;
        }
        if ps.most_common.is_empty() {
            return ps.selectivity;
        }
        let mcv_mass: f64 = ps.most_common.iter().map(|(_, f)| *f).sum();
        let remaining_mass = (1.0 - mcv_mass).max(0.0);
        let remaining_distinct = ps.distinct_count.saturating_sub(ps.most_common.len());
        if remaining_distinct == 0 {
            // Every distinct value is in the list and this is not one of them.
            // Still not zero: the sample may simply not have seen it.
            return ps.selectivity.min(remaining_mass.max(f64::EPSILON));
        }
        remaining_mass / remaining_distinct as f64
    }

    /// Estimate the selectivity of a range on `property` -- the fraction of
    /// `label`'s nodes with `lower <(=) value <(=) upper`, either end open --
    /// from the property's histogram (#478). Each bound is `(value,
    /// inclusive)`.
    ///
    /// `None` when there is no histogram, or a bound is not on its axis; the
    /// caller keeps its fixed guess, which is what it used for every range
    /// before. The mass at a bound is the equality estimate, so `<` and `<=`
    /// differ by the value's own frequency -- on a skewed property, the
    /// difference between none of the rows and half of them.
    pub fn estimate_range_selectivity(
        &self,
        label: &Label,
        property: &str,
        lower: Option<(&PropertyValue, bool)>,
        upper: Option<(&PropertyValue, bool)>,
    ) -> Option<f64> {
        let ps = self.property_stats.get(&(label.clone(), property.to_string()))?;
        let non_null = (1.0 - ps.null_fraction).clamp(0.0, 1.0);
        // Every distinct value the sample saw is in the most-common list: the
        // range is the sum of the ones it admits, exactly. A histogram's
        // buckets are 1/64 of the values wide, which cannot resolve a tail of
        // a few values holding 1% each -- the low-cardinality skewed property
        // this is most often asked of.
        if !ps.most_common.is_empty() && ps.most_common.len() >= ps.distinct_count {
            let mut kept = 0.0;
            for (v, freq) in &ps.most_common {
                let admits = |bound: Option<(&PropertyValue, bool)>, below: bool| -> Option<bool> {
                    let Some((b, inclusive)) = bound else { return Some(true) };
                    let ord = histogram_order(v, b)?;
                    Some(match (below, ord) {
                        (_, std::cmp::Ordering::Equal) => inclusive,
                        (true, o) => o == std::cmp::Ordering::Less,
                        (false, o) => o == std::cmp::Ordering::Greater,
                    })
                };
                if admits(upper, true)? && admits(lower, false)? {
                    kept += freq;
                }
            }
            return Some(kept.clamp(0.0, 1.0) * non_null);
        }
        let h = ps.histogram.as_ref()?;
        // The fraction of non-null values below (or at, when inclusive) `v`.
        let at_or_below = |v: &PropertyValue, inclusive: bool| -> Option<f64> {
            let below = h.fraction_below(v)?;
            let at = if inclusive { self.estimate_equality_selectivity_for_value(label, property, v) } else { 0.0 };
            Some((below + at).clamp(0.0, 1.0))
        };
        let hi = match upper {
            Some((v, inclusive)) => at_or_below(v, inclusive)?,
            None => 1.0,
        };
        // Below the lower bound is what the range excludes: everything under
        // it, and the bound itself when it is exclusive.
        let lo = match lower {
            Some((v, inclusive)) => at_or_below(v, !inclusive)?,
            None => 0.0,
        };
        Some((hi - lo).max(0.0) * non_null)
    }

    /// [`Self::estimate_range_selectivity`] for one comparison, `property op
    /// value`. `None` for an operator that is not a range.
    pub fn estimate_comparison_selectivity(
        &self,
        label: &Label,
        property: &str,
        op: &crate::query::ast::BinaryOp,
        value: &PropertyValue,
    ) -> Option<f64> {
        use crate::query::ast::BinaryOp;
        match op {
            BinaryOp::Lt => self.estimate_range_selectivity(label, property, None, Some((value, false))),
            BinaryOp::Le => self.estimate_range_selectivity(label, property, None, Some((value, true))),
            BinaryOp::Gt => self.estimate_range_selectivity(label, property, Some((value, false)), None),
            BinaryOp::Ge => self.estimate_range_selectivity(label, property, Some((value, true)), None),
            _ => None,
        }
    }

    /// Format statistics as human-readable text
    pub fn format(&self) -> String {
        let mut result = String::new();
        result.push_str(&format!("Graph Statistics:\n"));
        result.push_str(&format!("  Total nodes: {}\n", self.total_nodes));
        result.push_str(&format!("  Total edges: {}\n", self.total_edges));
        result.push_str(&format!("  Avg out-degree: {:.2}\n", self.avg_out_degree));
        result.push_str(&format!("  Labels:\n"));
        // By count, then by name. Sorting on the count alone left ties in hash
        // order, so the same graph formatted differently between runs -- and
        // this text is what EXPLAIN returns, which makes two plans for the same
        // query impossible to diff (#1353).
        let mut labels: Vec<_> = self.label_counts.iter().collect();
        labels.sort_by(|a, b| b.1.cmp(a.1).then(a.0.as_str().cmp(b.0.as_str())));
        for (label, count) in labels {
            result.push_str(&format!("    :{} = {} nodes\n", label.as_str(), count));
        }
        result.push_str(&format!("  Edge types:\n"));
        let mut types: Vec<_> = self.edge_type_counts.iter().collect();
        types.sort_by(|a, b| b.1.cmp(a.1).then(a.0.as_str().cmp(b.0.as_str())));
        for (etype, count) in types {
            result.push_str(&format!("    :{} = {} edges\n", etype.as_str(), count));
        }
        result
    }
}

/// In-memory graph storage engine.
///
/// `GraphStore` is the authoritative source of truth for all graph data.
/// Its data structure layout is designed for the access patterns of a
/// Cypher query engine:
///
/// | Field | Type | Purpose | Lookup cost |
/// |---|---|---|---|
/// | `nodes` | `Vec<Vec<Node>>` | Arena-allocated node versions, indexed by `NodeId` | O(1) |
/// | `edges` | `Vec<Vec<Edge>>` | Arena-allocated edge versions, indexed by `EdgeId` | O(1) |
/// | `outgoing` | `DeltaAdjacency` | Write buffer: adjacency per node with recent edges (outgoing) | O(1) hash + O(log d) |
/// | `incoming` | `DeltaAdjacency` | Write buffer: adjacency per node with recent edges (incoming) | O(1) hash + O(log d) |
/// | `label_index` | `HashMap<Label, NodeIdSet>` | Secondary index: label -> Roaring bitmap of nodes | O(1) lookup, O(n) ascending scan |
/// | `edge_type_index` | `HashMap<EdgeType, HashSet<EdgeId>>` | Secondary index: type -> edge set | O(1) lookup, O(n) scan |
/// | `node_columns` | `ColumnStore` | Columnar property storage for late materialization | O(1) per cell |
/// | `catalog` | `GraphCatalog` | Triple-level statistics for graph-native planning (ADR-015) | O(1) |
///
/// The `free_node_ids` / `free_edge_ids` vectors enable **ID reuse** after
/// deletions, avoiding unbounded growth of the arena vectors.
///
/// Thread safety: `GraphStore` is not `Sync` by itself. Concurrent access
/// is managed by the server layer, which wraps it in `Arc<RwLock<GraphStore>>`
/// for shared-nothing read parallelism with exclusive write access.
// ============================================================================
// CSR Frozen Adjacency Tier (DS-07)
// ============================================================================

/// Snapshot of two-tier adjacency memory layout for observability.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AdjacencyStats {
    /// Edges held in the immutable CSR tier (bulk-loaded, compacted).
    pub frozen_edges: usize,
    /// Edges held in the mutable Vec-of-Vec write buffer (recent CREATEs).
    pub buffer_edges: usize,
    /// Number of frozen CSR segments (grows by one per compact_adjacency call).
    pub frozen_segments: usize,
    /// Approximate bytes saved by storing frozen edges in CSR instead of
    /// Vec-of-Vec (one u32 offset per node vs one Vec header per node).
    pub bytes_saved_estimate: usize,
    /// Deleted edges still holding an entry in a frozen segment: walked and
    /// rejected on every traversal until `merge_frozen_segments` drops them
    /// (#740). Included in `frozen_edges`.
    pub frozen_dead_edges: usize,
}

/// Multi-segment frozen CSR — holds one or more immutable CSR segments.
/// Each `compact_adjacency()` call appends a new segment (no merge, no memory spike).
/// `neighbors()` iterates all segments.
#[derive(Debug, Clone, Default)]
pub struct FrozenAdjacencyStore {
    segments: Vec<FrozenAdjacency>,
    /// Cached total edge count across all segments
    total_edges: usize,
}

impl FrozenAdjacencyStore {
    fn new() -> Self { Self::default() }

    fn is_empty(&self) -> bool { self.total_edges == 0 }

    /// Append a new frozen segment from the current write buffer.
    fn push(&mut self, segment: FrozenAdjacency) {
        self.total_edges += segment.edge_count();
        self.segments.push(segment);
    }

    fn edge_count(&self) -> usize { self.total_edges }

    /// Resident bytes across every segment (capacity, not length).
    fn heap_bytes(&self) -> usize {
        self.segments.iter().map(FrozenAdjacency::heap_bytes).sum()
    }

    fn node_capacity(&self) -> usize {
        self.segments.iter().map(|s| s.node_capacity()).max().unwrap_or(0)
    }

    /// Collect all neighbors across all segments for a node. Returns a Vec.
    /// Every frozen entry for `node_idx`, across all segments, **sorted by
    /// neighbour id**.
    ///
    /// The sort is what makes the name honest. Each segment is sorted as it is
    /// built, but concatenating two sorted lists does not give a sorted list,
    /// and this used to return the bare concatenation while
    /// `frozen_outgoing_neighbors` advertised it as "sorted ... for LeapFrog
    /// joins". `AdjacencyIterator::seek` binary-searches those entries, and a
    /// leapfrog intersection over a mis-seeked iterator does not fail -- it
    /// returns the wrong set of matches (#1071).
    ///
    /// The single-segment case is the common one after a full compaction and
    /// still copies the slice as-is; only a store compacted more than once pays
    /// for the sort. Callers that merely iterate are indifferent to the order.
    fn neighbors_collected(&self, node_idx: usize) -> Vec<(NodeId, EdgeId)> {
        match self.segments.len() {
            0 => Vec::new(),
            1 => self.segments[0].neighbors(node_idx).to_vec(),
            _ => {
                let mut result = Vec::new();
                for seg in &self.segments {
                    result.extend_from_slice(seg.neighbors(node_idx));
                }
                result.sort_unstable_by_key(|&(nid, _)| nid);
                result
            }
        }
    }

    /// Get neighbors from the single segment (fast path for single-segment case).
    /// Panics if there are multiple segments — use neighbors_collected() instead.
    fn neighbors(&self, node_idx: usize) -> &[(NodeId, EdgeId)] {
        match self.segments.len() {
            0 => &[],
            1 => self.segments[0].neighbors(node_idx),
            _ => panic!("Use neighbors_collected() for multi-segment frozen stores"),
        }
    }

    /// Check if there's only one segment (common case for non-bulk-load usage)
    fn is_single_segment(&self) -> bool {
        self.segments.len() <= 1
    }

    fn clear(&mut self) {
        self.segments.clear();
        self.total_edges = 0;
    }
}

/// The adjacency write buffer for one direction: edges created since the last
/// `compact_adjacency`, keyed by node.
///
/// This used to be a `Vec<Vec<(NodeId, EdgeId)>>` with a slot for **every node
/// id in the store**, edges or not. Compaction emptied the inner `Vec`s but kept
/// their 24-byte headers, so a fully compacted store still paid 48 bytes per node
/// across the two directions for buffers holding nothing -- 15.7 GB of resident
/// zeroes at 328M nodes (#2487). Only nodes with at least one buffered edge hold
/// an entry here, and `clear` releases the table itself, so a compacted store
/// pays nothing.
///
/// A node's list is removed as soon as it becomes empty, so "has an entry" and
/// "has a buffered edge" are the same thing. Lookups on an empty buffer -- the
/// steady state after a load -- return before hashing.
#[derive(Debug, Clone, Default)]
pub(crate) struct DeltaAdjacency {
    lists: FxHashMap<u64, Vec<(NodeId, EdgeId)>>,
    /// One past the largest node index that has held an entry since the last
    /// `clear`. An upper bound for walks that visit nodes by index; it is not
    /// lowered when a list empties, which keeps it O(1) to maintain.
    span: usize,
}

impl DeltaAdjacency {
    /// This node's buffered entries, or `None` when it has none.
    #[inline]
    fn get(&self, idx: usize) -> Option<&Vec<(NodeId, EdgeId)>> {
        if self.lists.is_empty() {
            return None;
        }
        self.lists.get(&(idx as u64))
    }

    /// This node's list, created empty if it has none. A caller that may leave
    /// it empty must remove it again (see `remove_edge`).
    #[inline]
    fn list_mut(&mut self, idx: usize) -> &mut Vec<(NodeId, EdgeId)> {
        if idx >= self.span {
            self.span = idx + 1;
        }
        self.lists.entry(idx as u64).or_default()
    }

    /// Append without keeping the list sorted (`create_edge_stub`).
    #[inline]
    fn push(&mut self, idx: usize, entry: (NodeId, EdgeId)) {
        self.list_mut(idx).push(entry);
    }

    /// Insert keeping the list sorted by neighbour.
    #[inline]
    fn insert_sorted(&mut self, idx: usize, entry: (NodeId, EdgeId)) {
        let list = self.list_mut(idx);
        let pos = list
            .binary_search_by_key(&entry.0, |(nid, _)| *nid)
            .unwrap_or_else(|p| p);
        list.insert(pos, entry);
    }

    /// Remove and return every entry of this node.
    #[inline]
    fn take(&mut self, idx: usize) -> Vec<(NodeId, EdgeId)> {
        if self.lists.is_empty() {
            return Vec::new();
        }
        self.lists.remove(&(idx as u64)).unwrap_or_default()
    }

    /// Drop this node's entries for `edge`; returns how many went.
    fn remove_edge(&mut self, idx: usize, edge: EdgeId) -> usize {
        if self.lists.is_empty() {
            return 0;
        }
        let key = idx as u64;
        let Some(list) = self.lists.get_mut(&key) else {
            return 0;
        };
        let before = list.len();
        list.retain(|&(_, eid)| eid != edge);
        let removed = before - list.len();
        if list.is_empty() {
            self.lists.remove(&key);
        }
        removed
    }

    /// Upper bound on the node indexes holding entries (exclusive).
    #[inline]
    fn span(&self) -> usize {
        self.span
    }

    /// Entries across every node.
    #[cfg(test)]
    fn entry_count(&self) -> usize {
        self.lists.values().map(Vec::len).sum()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.lists.is_empty()
    }

    /// Every non-empty list with its node index, in no particular order.
    fn iter(&self) -> impl Iterator<Item = (usize, &Vec<(NodeId, EdgeId)>)> + '_ {
        self.lists.iter().map(|(&k, v)| (k as usize, v))
    }

    /// Resident bytes: the table's slots plus every list's capacity.
    fn heap_bytes(&self) -> usize {
        let slot = std::mem::size_of::<u64>() + std::mem::size_of::<Vec<(NodeId, EdgeId)>>() + 1;
        self.lists.capacity() * slot
            + self
                .lists
                .values()
                .map(|v| v.capacity() * std::mem::size_of::<(NodeId, EdgeId)>())
                .sum::<usize>()
    }

    fn shrink_to_fit(&mut self) {
        for v in self.lists.values_mut() {
            v.shrink_to_fit();
        }
        self.lists.shrink_to_fit();
    }

    /// Drop every entry and release the table.
    fn clear(&mut self) {
        self.lists = FxHashMap::default();
        self.span = 0;
    }
}

/// Compressed Sparse Row (CSR) storage for bulk-loaded adjacency data.
/// Immutable after construction — all new edges go to the write buffer (Vec-of-Vec).
/// Queries merge results from frozen tier + write buffer transparently.
/// Adjacency for **one edge type and direction**, derived on demand.
///
/// A typed expand walks every edge incident to a node and rejects the ones
/// whose type does not match. On LDBC SF10 that means IC11 visits ~6.6M edges
/// to use ~29,000 — an LDBC `Person` has ~495 outgoing edges, 438 of them
/// `LIKES` and 2.2 of them `WORK_AT` — and the walk is ~75% of the query
/// (#738).
///
/// This is the shape the label bitsets had before #2488: **derived, never authoritative,
/// and dropped wholesale when the thing it derives from changes.** It is built
/// by walking the adjacency exactly as `for_each_outgoing_neighbor` does, so
/// it contains precisely what that walk would have visited — including the
/// tombstone exclusion, which is why it cannot disagree with the slow path.
#[derive(Debug)]
pub struct TypeAdjacency {
    /// Node -> `(start, len)` into `entries`. Sparse: only nodes with at least
    /// one edge of this type appear, which is what keeps it small — `WORK_AT`
    /// touches 65,645 of SF10's 30M nodes.
    index: HashMap<NodeId, (u32, u32)>,
    entries: Vec<(NodeId, EdgeId)>,
}

impl TypeAdjacency {
    /// This node's neighbours of the indexed type, or empty.
    ///
    /// **Sorted by `(target, edge)`, ascending**, and both build paths sort.
    /// That is a promise, not an accident of the walk: it makes a neighbour
    /// list binary-searchable and two lists intersectable by sorted merge,
    /// which is what a cyclic pattern's closing hop wants (#1082). The
    /// measured ceiling for that is 170x on LDBC BI-17 (#1086), against which
    /// one sort per type at build time does not register.
    ///
    /// Sorting *here* rather than through `compact_adjacency` is the point:
    /// the frozen CSR sorts the whole store for every type and costs 7% across
    /// the BI suite (competitor-benchmarks#131), while this sorts one type's
    /// lists, in a structure that is already rebuilt from scratch whenever its
    /// source changes.
    ///
    /// The contents still match the walk exactly -- `tests/type_adjacency.rs`
    /// compares them as sets, and asserts the order separately, so neither
    /// property can quietly stand in for the other.
    #[inline]
    pub fn neighbors(&self, node: NodeId) -> &[(NodeId, EdgeId)] {
        match self.index.get(&node) {
            Some(&(start, len)) => &self.entries[start as usize..(start + len) as usize],
            None => &[],
        }
    }

    /// Entries held, for the memory cap and for tests.
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[derive(Debug, Clone)]
pub struct FrozenAdjacency {
    /// Offset table: offsets[node_idx] .. offsets[node_idx + 1] gives the range
    /// of entries in `edges` for that node. Length = max_node_id + 2.
    offsets: Vec<u32>,
    /// Packed edge entries: (neighbor_NodeId, EdgeId) sorted by neighbor within each node's range.
    edges: Vec<(NodeId, EdgeId)>,
}

impl FrozenAdjacency {
    /// Resident bytes of the offset table and the packed entries.
    fn heap_bytes(&self) -> usize {
        self.offsets.capacity() * std::mem::size_of::<u32>()
            + self.edges.capacity() * std::mem::size_of::<(NodeId, EdgeId)>()
    }

    /// Create an empty frozen tier
    fn empty() -> Self {
        Self { offsets: vec![0], edges: Vec::new() }
    }

    /// Build frozen tier from Vec-of-Vec adjacency lists.
    /// Per-node neighbor lists are sorted by NodeId so binary-search lookups
    /// (find_neighbor / find_all_neighbors) are correct. `create_edge_stub`
    /// appends unsorted, so the sort must happen here.
    #[cfg(test)]
    fn from_vec_of_vec(adj: &[Vec<(NodeId, EdgeId)>]) -> Self {
        let num_nodes = adj.len();
        let total_edges: usize = adj.iter().map(|v| v.len()).sum();

        let mut offsets = Vec::with_capacity(num_nodes + 1);
        let mut edges = Vec::with_capacity(total_edges);

        let mut offset: u32 = 0;
        for node_edges in adj {
            offsets.push(offset);
            let start = edges.len();
            edges.extend_from_slice(node_edges);
            // Stable sort preserves insertion order among parallel edges (same
            // neighbor, different EdgeId) so find_all_neighbors returns a
            // deterministic grouped run.
            edges[start..].sort_by_key(|(nid, _)| *nid);
            offset += node_edges.len() as u32;
        }
        offsets.push(offset); // sentinel

        Self { offsets, edges }
    }

    /// Build a segment from the sparse write buffer.
    ///
    /// Same result as `from_vec_of_vec` over the dense buffer this replaced:
    /// each node's entries in one run, sorted by neighbour, parallel edges to
    /// the same neighbour in insertion order (the sort is stable). Built by
    /// counting -- offsets first, then each list copied to its place -- so it
    /// needs no per-node scratch and visits only the nodes that have entries.
    fn from_delta(delta: &DeltaAdjacency) -> Self {
        let num_nodes = delta.span();
        let mut offsets = vec![0u32; num_nodes + 1];
        let mut total = 0usize;
        for (idx, list) in delta.iter() {
            offsets[idx + 1] = list.len() as u32;
            total += list.len();
        }
        for i in 1..offsets.len() {
            offsets[i] += offsets[i - 1];
        }

        let mut edges = vec![(NodeId::new(0), EdgeId::new(0)); total];
        for (idx, list) in delta.iter() {
            let start = offsets[idx] as usize;
            let run = &mut edges[start..start + list.len()];
            run.copy_from_slice(list);
            run.sort_by_key(|(nid, _)| *nid);
        }

        Self { offsets, edges }
    }

    /// One segment holding every live entry of `frozen`'s segments and of
    /// `delta`, for nodes `0..capacity` (`merge_frozen_segments`).
    ///
    /// Written straight into the CSR rather than through a per-node
    /// `Vec<Vec<..>>`, which would cost a 24-byte header per node on top of the
    /// result. Within a node, frozen entries come before buffered ones and the
    /// stable sort keeps that order among parallel edges, as before.
    fn from_merge(
        capacity: usize,
        frozen: &FrozenAdjacencyStore,
        delta: &DeltaAdjacency,
        live: impl Fn(EdgeId) -> bool,
    ) -> Self {
        let mut offsets = Vec::with_capacity(capacity + 1);
        let mut edges: Vec<(NodeId, EdgeId)> = Vec::with_capacity(frozen.edge_count());
        for idx in 0..capacity {
            offsets.push(edges.len() as u32);
            let start = edges.len();
            for seg in &frozen.segments {
                edges.extend(seg.neighbors(idx).iter().copied().filter(|&(_, e)| live(e)));
            }
            if let Some(buf) = delta.get(idx) {
                edges.extend(buf.iter().copied().filter(|&(_, e)| live(e)));
            }
            edges[start..].sort_by_key(|(nid, _)| *nid);
        }
        offsets.push(edges.len() as u32);
        edges.shrink_to_fit();
        Self { offsets, edges }
    }

    /// Get the neighbor list for a given node index.
    #[inline]
    fn neighbors(&self, node_idx: usize) -> &[(NodeId, EdgeId)] {
        if node_idx + 1 >= self.offsets.len() {
            return &[];
        }
        let start = self.offsets[node_idx] as usize;
        let end = self.offsets[node_idx + 1] as usize;
        &self.edges[start..end]
    }

    /// Check if the frozen tier has any data
    #[inline]
    fn is_empty(&self) -> bool {
        self.edges.is_empty()
    }

    /// Total number of edge entries across all nodes
    #[inline]
    fn edge_count(&self) -> usize {
        self.edges.len()
    }

    /// Number of nodes tracked
    #[inline]
    fn node_capacity(&self) -> usize {
        if self.offsets.len() > 0 { self.offsets.len() - 1 } else { 0 }
    }

    /// Binary search within a node's frozen neighbor list
    fn find_neighbor(&self, node_idx: usize, search_key: NodeId) -> Option<(NodeId, EdgeId)> {
        let neighbors = self.neighbors(node_idx);
        match neighbors.binary_search_by_key(&search_key, |(nid, _)| *nid) {
            Ok(pos) => Some(neighbors[pos]),
            Err(_) => None,
        }
    }

    /// The entries whose neighbour is `search_key`, as a slice of this segment.
    ///
    /// Binary search is only valid *within* a segment: `from_vec_of_vec` sorts
    /// each one as it is built, but `FrozenAdjacencyStore` holds a list of them
    /// and concatenating two sorted lists does not give a sorted list. Callers
    /// must therefore search segment by segment rather than over a collected
    /// run of them all (#1071).
    fn neighbor_range(&self, node_idx: usize, search_key: NodeId) -> &[(NodeId, EdgeId)] {
        let neighbors = self.neighbors(node_idx);
        match neighbors.binary_search_by_key(&search_key, |(nid, _)| *nid) {
            Ok(pos) => {
                let mut start = pos;
                while start > 0 && neighbors[start - 1].0 == search_key { start -= 1; }
                let mut end = pos + 1;
                while end < neighbors.len() && neighbors[end].0 == search_key { end += 1; }
                &neighbors[start..end]
            }
            Err(_) => &[],
        }
    }

    /// Find all edges to a specific neighbor (there may be multiple with different types)
    fn find_all_neighbors(&self, node_idx: usize, search_key: NodeId) -> Vec<(NodeId, EdgeId)> {
        let neighbors = self.neighbors(node_idx);
        match neighbors.binary_search_by_key(&search_key, |(nid, _)| *nid) {
            Ok(pos) => {
                // Walk back to first occurrence
                let mut start = pos;
                while start > 0 && neighbors[start - 1].0 == search_key { start -= 1; }
                // Walk forward to last
                let mut end = pos + 1;
                while end < neighbors.len() && neighbors[end].0 == search_key { end += 1; }
                neighbors[start..end].to_vec()
            }
            Err(_) => Vec::new(),
        }
    }
}

// ============================================================
// MVCC Transaction Types
// ============================================================

/// Transaction isolation level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationLevel {
    /// Each read sees the latest committed version at the time of that read.
    ReadCommitted,
    /// All reads see the version that was current when the transaction started.
    SnapshotIsolation,
}

/// Unique transaction identifier.
pub type TxnId = u64;

/// Transaction status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnStatus {
    Active,
    Committed,
    Aborted,
}

/// An MVCC transaction context.
#[derive(Debug, Clone)]
pub struct Transaction {
    pub id: TxnId,
    pub isolation: IsolationLevel,
    pub status: TxnStatus,
    /// The global version at the time the transaction started (used for snapshot reads).
    pub start_version: u64,
    /// The version assigned to this transaction's writes (set at commit time).
    pub commit_version: Option<u64>,
    /// Set of node IDs written (created or modified) by this transaction.
    pub node_write_set: HashSet<NodeId>,
    /// Set of edge IDs written (created or modified) by this transaction.
    pub edge_write_set: HashSet<EdgeId>,
    /// Node property writes buffered until commit (#1200 step 4); `None`
    /// removes the key. No other reader sees them. The transaction itself
    /// reads them over its snapshot, and commit applies them at a new version.
    pub node_writes: HashMap<NodeId, HashMap<String, Option<PropertyValue>>>,
    /// Nodes this transaction created, with their labels. The id is reserved
    /// when the node is created; the node enters the store at commit.
    pub created_nodes: Vec<(NodeId, Vec<Label>)>,
}

/// One write to a relationship that a read at an earlier version must undo
/// (#1200 step 5). The shape of `NodeUndo`: what a write replaced, per key, so
/// changing one property records one value rather than a copy of the map.
/// Endpoints and type are immutable; only properties are versioned.
#[derive(Debug, Clone)]
enum EdgeUndo {
    /// Before version `at`, property `key` held `old` (`None`: it was absent).
    Property { at: u64, key: String, old: Option<PropertyValue> },
    /// Before version `at`, the whole map was `old`. Only
    /// `get_edge_properties_mut` records this: it hands the map out without
    /// saying which key will change, so the one copy it costs is the price of
    /// that escape hatch.
    Map { at: u64, old: PropertyMap },
}

impl EdgeUndo {
    fn at(&self) -> u64 {
        match self {
            EdgeUndo::Property { at, .. } | EdgeUndo::Map { at, .. } => *at,
        }
    }
}

/// What a relationship looked like before its recent writes (#1200 step 5).
/// Held only for one created or written after version 1.
#[derive(Debug, Clone, Default)]
struct EdgeHistory {
    /// The version the relationship was created at, when that is after 1.
    born: Option<u64>,
    /// Oldest first, so `at` never decreases along the list.
    undo: Vec<EdgeUndo>,
    /// The newest `at` garbage collection dropped.
    pruned_to: u64,
}

/// One write to a node that a read at an earlier version must undo (#1200).
///
/// History is kept as what each write replaced, per key, not as a copy of the
/// whole node per version: changing one property of a 20-property node records
/// one value, not 20.
#[derive(Debug, Clone)]
enum NodeUndo {
    /// Before version `at`, property `key` held `old` (`None`: it was absent).
    Property { at: u64, key: String, old: Option<PropertyValue> },
    /// Before version `at`, the node did (`had`) or did not carry `label`.
    Label { at: u64, label: Label, had: bool },
}

impl NodeUndo {
    fn at(&self) -> u64 {
        match self {
            NodeUndo::Property { at, .. } | NodeUndo::Label { at, .. } => *at,
        }
    }
}

/// Registry of active read-only MVCC snapshot epoch pins (`#2590`), behind a
/// mutex held only to add, drop or read a count.
///
/// Allows ID-vector late-materialization pipelines holding `&GraphStore` to
/// pin their `snapshot_version` against `gc_versions` / `gc_auto` without
/// taking `&mut GraphStore` or blocking concurrent non-conflicting writers.
#[derive(Debug, Default)]
pub struct SnapshotPinRegistry {
    pins: std::sync::Mutex<std::collections::BTreeMap<u64, usize>>,
}

impl SnapshotPinRegistry {
    pub fn acquire(self: &Arc<Self>, version: u64) -> SnapshotEpochPin {
        if let Ok(mut g) = self.pins.lock() {
            *g.entry(version).or_insert(0) += 1;
        }
        SnapshotEpochPin {
            registry: Arc::clone(self),
            version,
        }
    }

    pub fn min_pinned(&self) -> Option<u64> {
        self.pins
            .lock()
            .ok()
            .and_then(|g| g.keys().next().copied())
    }

    pub fn active_count(&self) -> usize {
        self.pins
            .lock()
            .ok()
            .map(|g| g.values().sum())
            .unwrap_or(0)
    }

    fn release(&self, version: u64) {
        if let Ok(mut g) = self.pins.lock() {
            if let Some(cnt) = g.get_mut(&version) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    g.remove(&version);
                }
            }
        }
    }
}

/// RAII guard pinning an MVCC `snapshot_version` until dropped (`#2590`).
#[derive(Debug)]
pub struct SnapshotEpochPin {
    registry: Arc<SnapshotPinRegistry>,
    version: u64,
}

impl SnapshotEpochPin {
    pub fn version(&self) -> u64 {
        self.version
    }
}

impl Drop for SnapshotEpochPin {
    fn drop(&mut self) {
        self.registry.release(self.version);
    }
}

/// What a node looked like before its recent writes (#1200).
///
/// Held only for a node created or written after version 1, so a store whose
/// version never advances -- any store not using transactions -- holds none.
#[derive(Debug, Clone, Default)]
struct NodeHistory {
    /// The version the node was created at, when that is after version 1.
    born: Option<u64>,
    /// Oldest first, so `at` never decreases along the list.
    undo: Vec<NodeUndo>,
    /// The newest `at` garbage collection dropped: the version a read reports
    /// when every write it could name is gone.
    pruned_to: u64,
    /// True only if at least one `NodeUndo::Label` was pushed (`#2590`): lets
    /// `node_has_label_at_version` skip property-only undo chains in O(1).
    has_label_undo: bool,
}

/// Where a loaded graph's bytes are, by structure (`GraphStore::memory_report`).
///
/// Every field is heap bytes at **capacity**, since slack is resident. The point of
/// the type is that it decomposes rather than normalises: a `bytes/edge` figure
/// cannot say which structure to change and these can.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MemoryReport {
    /// Columnar node properties. Written on **every** `set_node_property`
    /// alongside the row copy in `node_properties`, so the two lines are the same
    /// data twice (#1123).
    pub node_columns: usize,
    /// Columnar edge properties, likewise duplicated with `edge_properties`.
    pub edge_columns: usize,
    /// Node arena including MVCC version chains — one `Vec<Node>` per node id.
    pub node_versions: usize,
    /// Node property tables, their key strings and their string values.
    pub node_properties: usize,
    /// Node label sets and their strings.
    pub node_labels: usize,
    /// `EdgeId -> (source, target)`.
    pub edge_endpoints: usize,
    /// `EdgeId -> type index`.
    pub edge_type_ids: usize,
    /// Sparse edge property maps.
    pub edge_properties: usize,
    /// Mutable write-buffer adjacency (`DeltaAdjacency`), both directions.
    pub adjacency_write_buffer: usize,
    /// Frozen CSR segments, both directions.
    pub adjacency_frozen: usize,
    /// `label -> nodes`.
    pub label_index: usize,
    /// `edge type -> edges`.
    pub edge_type_index: usize,
    /// In-RAM directory bytes of `Column::ColdString` columns (subset of `node_columns + edge_columns`, #2420).
    pub cold_string_index_bytes: usize,
    /// Resident RAM bytes currently held inside the shared `HotStringCache` LRU (#2420).
    pub cold_string_cache_bytes: usize,
    /// On-disk `.strblob` bytes held outside RAM by `Column::ColdString` columns (#2420).
    pub cold_string_disk_bytes: u64,
}

impl MemoryReport {
    /// Everything the walk attributes. Deliberately not called `total`: the
    /// indexes (vector and hierarchy included) are counted by
    /// `GraphStore::index_memory`, not here, and allocator slack by nothing, so
    /// this is a floor on the graph's footprint and not the process's.
    pub fn attributed(&self) -> usize {
        self.node_columns
            + self.edge_columns
            + self.node_versions
            + self.node_properties
            + self.node_labels
            + self.edge_endpoints
            + self.edge_type_ids
            + self.edge_properties
            + self.adjacency_write_buffer
            + self.adjacency_frozen
            + self.label_index
            + self.edge_type_index
            + self.cold_string_cache_bytes
    }

    /// Named lines, largest first — the order someone reading it wants.
    pub fn lines(&self) -> Vec<(&'static str, usize)> {
        let mut v = vec![
            ("node properties (columnar)", self.node_columns),
            ("edge properties (columnar)", self.edge_columns),
            ("node versions (arena)", self.node_versions),
            ("node properties (row)", self.node_properties),
            ("node labels", self.node_labels),
            ("edge endpoints", self.edge_endpoints),
            ("edge type ids", self.edge_type_ids),
            ("edge properties (row)", self.edge_properties),
            ("adjacency: write buffer", self.adjacency_write_buffer),
            ("adjacency: frozen CSR", self.adjacency_frozen),
            ("label index", self.label_index),
            ("edge type index", self.edge_type_index),
        ];
        if self.cold_string_cache_bytes > 0 {
            v.push(("cold string hot cache", self.cold_string_cache_bytes));
        }
        v.sort_by(|a, b| b.1.cmp(&a.1));
        v
    }
}

/// A broken store invariant (`GraphStore::check_integrity`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntegrityViolation {
    /// An edge whose `source` or `target` is not a node in the store.
    DanglingEdge {
        edge: EdgeId,
        /// `"source"` or `"target"`, so the message says which end.
        end: &'static str,
        node: NodeId,
    },
}

impl std::fmt::Display for IntegrityViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IntegrityViolation::DanglingEdge { edge, end, node } => write!(
                f,
                "edge {} has {} {}, which is not a node in the store",
                edge.as_u64(),
                end,
                node.as_u64()
            ),
        }
    }
}

/// A transaction whose statements run directly against the store, under the
/// writer's lock, for BEGIN/COMMIT/ROLLBACK over a connection (#1200 step 6).
///
/// Its writes are recorded at `version`, so the undo logs already hold what
/// each one replaced and which entities were born. Deletions are the one thing
/// the logs cannot reconstruct, so they are captured here in full.
#[derive(Debug, Default)]
struct SessionTxn {
    /// The version its writes are recorded at.
    version: u64,
    /// Nodes it deleted: the node, and its properties, which live in the
    /// columns rather than on the node since #1188.
    deleted_nodes: Vec<(Node, PropertyMap)>,
    /// Relationships it deleted, each with the properties `get_edge` gave it.
    deleted_edges: Vec<Edge>,
    /// Node ids it freed, held back from the free list until it ends. A
    /// `CREATE` after a `DELETE` in the same transaction would otherwise take
    /// the deleted node's id, and ROLLBACK would then put the deleted node
    /// back over a node it is about to remove as born, losing both (#2488).
    freed_node_ids: Vec<u64>,
    /// Relationship ids it freed, held back for the same reason.
    freed_edge_ids: Vec<u64>,
    /// Relationships it recorded a superseded belief for, one entry each, so
    /// ROLLBACK can take them back (#2653).
    superseded: Vec<EdgeId>,
    /// Relationships it deleted that had superseded beliefs. Dropped on COMMIT,
    /// when their ids can be reused.
    deleted_beliefs: Vec<EdgeId>,
    /// What it deleted that may have signals. They are dropped on COMMIT and
    /// kept on ROLLBACK: the overlay has no undo of its own.
    deleted_signals: Vec<SignalEntity>,
}

#[derive(Debug)]
pub struct GraphStore {
    /// Node storage (Arena with versioning: NodeId -> [Versions])
    nodes: Vec<Vec<Node>>,

    /// Edge type lookup table: maps type string → u16 index (DS-07c)
    edge_type_table: Vec<EdgeType>,            // index → EdgeType (small, ~6-20 entries)
    edge_type_to_id: HashMap<EdgeType, u16>,   // EdgeType → index

    /// Compact edge type array: EdgeId → type index. 2 bytes per edge (1B edges = 2 GB).
    /// Populated by create_edge_stub(). Replaces full Edge objects for type lookups.
    edge_type_ids: Vec<u16>,

    /// Edge endpoints: EdgeId → (source, target). 16 bytes per edge.
    /// Populated by both create_edge() and create_edge_stub(). Enables Edge arena removal (DS-07c).
    edge_endpoints: Vec<(NodeId, NodeId)>,

    /// Sparse edge properties: only edges that have properties get an entry.
    /// Replaces the PropertyMap inside the Edge arena (DS-07c).
    edge_properties: HashMap<EdgeId, PropertyMap>,

    /// MVCC version log for edges. Sparse — only edges that have been updated get entries.
    edge_history: HashMap<EdgeId, EdgeHistory>,

    /// Outgoing edges write buffer: new edges from CREATE go here, keyed by
    /// node and holding nothing for nodes without buffered edges (#2487).
    outgoing: DeltaAdjacency,

    /// Incoming edges write buffer, the mirror of `outgoing`.
    incoming: DeltaAdjacency,

    /// Number of entries across `outgoing`, kept in step with it.
    ///
    /// `edge_count` used to sum the lengths of `outgoing`, which had a slot per
    /// node id in the store whether or not the node had an edge in the buffer.
    /// That made a count of edges cost a pass over every node: 46 ms at 33M
    /// nodes, and the planner and `AdjacencyCountAggregate` each ask once per
    /// query to decide whether the catalog's degrees are exact -- so the
    /// shortcut that reads 3,000 degrees paid for 66M slots first (#1812).
    buffer_edge_count: usize,

    /// Frozen outgoing adjacency (CSR): bulk-loaded data, immutable, compact
    frozen_outgoing: FrozenAdjacencyStore,

    /// Frozen incoming adjacency (CSR): bulk-loaded data, immutable, compact
    frozen_incoming: FrozenAdjacencyStore,

    /// Current global version for MVCC (monotonically increasing)
    pub current_version: u64,

    /// Next transaction ID (monotonically increasing)
    next_txn_id: TxnId,

    /// Active transactions keyed by TxnId
    pub active_transactions: HashMap<TxnId, Transaction>,

    /// Last committed version per entity — used for write conflict detection.
    /// Maps NodeId/EdgeId → version at which it was last committed.
    node_last_commit: HashMap<NodeId, u64>,
    edge_last_commit: HashMap<EdgeId, u64>,

    /// Node history as an undo log beside the columns (#1200). Sparse: a node
    /// has an entry only once a write at a later version replaced something an
    /// earlier version can still read, or it was created after version 1.
    node_history: HashMap<NodeId, NodeHistory>,

    /// The open session transaction, if one is (#1200 step 6). One at a time:
    /// the caller holds the writer's lock for as long as it is open.
    session_txn: Option<SessionTxn>,

    /// Pinned checkpoints and what changed since the oldest of them (#2093).
    /// Empty, and never consulted past one `is_pinned` check, while no
    /// checkpoint is held.
    checkpoints: checkpoint::Checkpoints,

    /// Read-only MVCC snapshot epoch pins (#2590).
    snapshot_pins: Arc<SnapshotPinRegistry>,

    /// Free node IDs for reuse
    free_node_ids: Vec<u64>,

    /// Free edge IDs for reuse
    free_edge_ids: Vec<u64>,
    /// Per-`(type, direction)` adjacency, derived on demand and dropped whole
    /// on any edge change. See [`TypeAdjacency`]. `None` caches a *declined*
    /// build so a type over the cap is not re-attempted on every row.
    type_adj: std::sync::RwLock<HashMap<(u16, bool), Option<std::sync::Arc<TypeAdjacency>>>>,
    /// Values derived from the whole graph, one per type, each kept with the
    /// epoch it was built at. See [`GraphStore::derived`].
    derived: DerivedCache,
    /// Whether `type_adj` holds anything.
    ///
    /// Invalidation runs on every edge mutation, and a bulk load is 176M of
    /// them at SF10. A relaxed atomic load is free; taking a lock 176M times
    /// to clear an empty map is not.
    type_adj_live: std::sync::atomic::AtomicBool,
    /// Edge ids below this may be referenced by a frozen CSR segment and must
    /// never be reused.
    ///
    /// `delete_edge` removes an edge's entry from the **write buffer**, but the
    /// frozen segments are immutable and keep theirs. What hides a dead entry is
    /// the `EDGE_TYPE_UNSET` tombstone in `edge_type_ids[id]`, which is why even
    /// a wildcard walk consults that array.
    ///
    /// The same `delete_edge` pushed the id onto `free_edge_ids`, and
    /// `create_edge` pops from it — so the next edge created overwrote the
    /// tombstone with a real type and the stale entry became visible again,
    /// pointing at the *deleted* edge's endpoints. One `compact_adjacency`
    /// (which snapshot import always does), one delete and one unrelated
    /// create was enough to make a node report a neighbour it has no edge to.
    ///
    /// An id created *after* the last compaction lives only in the write
    /// buffer, where deletion really does remove it, so those stay reusable.
    /// The watermark is what separates the two.
    frozen_edge_watermark: u64,
    /// Deleted edges whose entries are still in a frozen segment, hidden by
    /// their `EDGE_TYPE_UNSET` tombstone. What `merge_frozen_segments` would
    /// drop; the measure `merge_frozen_segments_if_needed` judges by (#740).
    frozen_dead_edges: usize,

    /// Label index: the nodes carrying each label, as a Roaring bitmap.
    ///
    /// One structure for every reader (#2488). It used to be a
    /// `HashSet<NodeId>` plus a dense `Vec<u64>` bitset derived from it for
    /// the expand's per-edge membership test (#730), dropped and rebuilt
    /// wholesale on every label change. The bitmap answers that test without
    /// a hash, iterates in ascending id without a sort (#1448), counts, and
    /// intersects for multi-label scans; a label change is one bit. See
    /// `NodeIdSet` for why ids are held as `u32` with a `u64` overflow.
    ///
    /// An entry is removed when its last member goes: absent means "no node
    /// carries this label", which the expansion filter relies on (#592).
    label_index: HashMap<Label, NodeIdSet>,

    /// Edge type index for fast lookups
    edge_type_index: HashMap<EdgeType, HashSet<EdgeId>>,

    /// How many `begin_deferred_bulk_load` calls are outstanding (#1807).
    ///
    /// Non-zero means `finish_bulk_load` records what it owes instead of doing
    /// it, so N snapshot imports back to back pay for the accumulated store
    /// once rather than N times. Counted rather than a bool so nested
    /// sequences compose.
    bulk_load_defer_depth: u32,
    /// Whether a deferred `finish_bulk_load` is owed.
    bulk_load_pending: bool,
    /// How many times the deferred part of `finish_bulk_load` has actually run.
    ///
    /// Exists so a test can assert "N imports, one finish" directly rather
    /// than inferring it from the segment count, which a later change to
    /// compaction could make a false proxy for.
    bulk_load_finishes: u64,

    /// Vector indices manager
    pub vector_index: Arc<VectorIndexManager>,
    /// Named full-text indexes (NDS-06). Not behind an `Arc` like the vector
    /// manager: maintenance happens on the `&mut self` write paths, so the
    /// interior mutability the vector index needs for concurrent search has no
    /// counterpart here.
    pub fulltext: crate::index::fulltext::FullTextIndexes,
    /// R-tree point indexes (NDS-04, #1618), maintained on the same paths as
    /// the full-text indexes.
    pub point_index: crate::index::point::PointIndexes,
    /// Shard-striped ring-buffered scalar telemetry and 1D barycentric
    /// kinematic overlay column (NDS-03b, #2646).
    pub signals: Arc<super::signals::SignalOverlayStore>,

    /// Property indices manager
    pub property_index: Arc<IndexManager>,

    /// Has any of the three index catalogs changed since it was last persisted
    /// (#1477)?
    ///
    /// The definitions live in three registries with no on-disk form, so a
    /// restart lost every one of them while the rows came back. They are now
    /// written to the same RocksDB database as the rows, by the same
    /// `apply_mutations` call — and that call takes `&GraphStore`, which is why
    /// this is an atomic rather than a `bool`. Set by every DDL path, cleared
    /// once the catalog has reached disk.
    ///
    /// A flag rather than a comparison because the persist site has no copy of
    /// the previous catalog to compare against, and rewriting three registries
    /// worth of definitions on every statement would put a RocksDB write on the
    /// path of writes that changed no index at all.
    index_catalog_dirty: std::sync::atomic::AtomicBool,

    /// Replies to keyed writes, so a retried write is answered and not run
    /// again (#2176). Here rather than in a transport so that every transport
    /// sharing the store shares the keys, and under the same lock as the
    /// writes they describe.
    idempotency: crate::idempotency::IdempotencyLog,

    /// Hierarchy (OEH) index registry — subsumption + index-resident roll-up (ADR-035)
    pub hierarchy_index: Arc<HierarchyIndexManager>,

    /// Structural manifold conventions & geometric index registry (#2035, #2036)
    pub structure_registry: Arc<crate::index::structure::StructureRegistry>,

    /// The graph's node style (#2029) and where it came from: `header`,
    /// `api` or `none`. Kept in memory; a snapshot export writes it into the
    /// header, and an import replaces it.
    icon_style: Option<crate::snapshot::icons::IconStyle>,
    icon_style_source: &'static str,

    /// Named graph projections (ALGO-05): views kept for repeated analytics.
    /// In memory only; see `crate::graph::projection`.
    pub graph_projections: Arc<crate::graph::projection::GraphProjections>,

    /// Declarative feature definitions and their latest values (ML-07).
    /// In memory only; see `crate::graph::feature`.
    pub features: Arc<crate::graph::feature::FeatureRegistry>,

    /// Native 2D bi-temporal (`Valid Time x System Time`) interval index,
    /// historical superseded belief column, and `EXCLUSIVE TEMPORAL` rules (#2653).
    pub bitemporal: Arc<super::bitemporal::BiTemporalStore>,

    /// Per-label retention rules (#2217). Persisted through the index
    /// catalog; see [`crate::graph::retention`].
    retention: crate::graph::retention::RetentionRules,

    /// Named subgraphs, by name (#337). Persisted through the index catalog;
    /// see [`crate::graph::subgraph`].
    subgraphs: std::collections::BTreeMap<String, Arc<crate::graph::subgraph::SubgraphScope>>,

    /// Columnar storage for node properties
    pub node_columns: ColumnStore,

    /// Columnar storage for edge properties
    pub edge_columns: ColumnStore,

    /// Shared hot/cold string tiering cache (`#1656`, `#2420`, `PERF-11` / `HW-01`).
    cold_string_cache: Option<Arc<crate::graph::storage::HotStringCache>>,

    /// Async index event sender
    pub index_sender: Option<UnboundedSender<crate::graph::event::IndexEvent>>,

    /// Journal of graph changes, for callers that must persist them (#1094).
    /// `None` — the default — records nothing, so an embedded or benchmark store
    /// pays neither the allocation nor the push.
    write_log: Option<Vec<crate::graph::event::Mutation>>,

    /// The ceiling this statement's writes are admitted against (#1483).
    /// `None` — the default — admits everything, so an embedded store, a
    /// benchmark and every test behave exactly as before.
    admission: Option<WriteAdmission>,

    /// Nodes and edges born since `set_write_admission` last ran, i.e. within
    /// the current statement. Charged against `admission`.
    admission_births: (u64, u64),

    /// Next node ID
    next_node_id: u64,

    /// Next edge ID
    next_edge_id: u64,

    /// Triple-level statistics catalog for graph-native query planning (ADR-015)
    catalog: GraphCatalog,

    /// Cached compute_statistics() result. Built lazily; invalidated by
    /// any write that affects label counts, edge counts, or property
    /// distributions. Saves ~5ms of sampling+hashing per planner call.
    statistics_cache: std::sync::RwLock<Option<std::sync::Arc<GraphStatistics>>>,
    /// Monotonic counter bumped by every change to query-visible data (#1153).
    ///
    /// A result cache keyed on `(query, params, epoch)` is only correct if the
    /// epoch moves for *every* write. That is a stricter requirement than the
    /// statistics cache has: statistics describe counts and shapes, so a path
    /// that rewrites a property without changing any count is right to leave
    /// them alone and wrong to leave this alone. `set_column_property` is
    /// exactly that path.
    ///
    /// `AtomicU64` and not a lock, because reads happen on the hot path of
    /// every cached query and writes are already inside `&mut self`. Ordering
    /// is `Relaxed`: a reader that sees a stale epoch re-executes the query,
    /// which is the safe direction.
    epoch: std::sync::atomic::AtomicU64,

    /// Moves on with the epoch, except for the bumps that are housekeeping and
    /// change no data: the per-statement version cleanup (`gc_versions`) and
    /// re-laying adjacency out (`compact_adjacency`).
    ///
    /// The epoch is coarse on purpose -- every write statement moves it at
    /// least once, through `gc_versions`, data or not -- which is right for a
    /// cache and wrong for "has the data changed since?". A named graph
    /// projection (ALGO-05) asks the second question. Everything not excluded
    /// here counts, so a mutator added later makes a projection look stale,
    /// never fresh: the safe direction.
    data_changes: std::sync::atomic::AtomicU64,
    /// The nodes and relationships added since a point, for the incremental
    /// algorithms (ALGO-14). See `structure_log.rs`.
    structure_log: super::structure_log::StructureLog,
    /// The incremental algorithms' saved state for this graph (ALGO-14).
    /// Lives with the store so it is per tenant and goes when the graph does.
    incremental: crate::algo::incremental::IncrementalStates,
    /// The last content hash computed and the `data_changes` it was computed
    /// at (ML-08, #1747). A hash is one pass over the whole graph, so an
    /// export reuses it until the data changes.
    content_hash_memo: std::sync::Mutex<Option<(u64, String)>>,
    /// Where this graph's data came from, from the `.sgsnap` headers it was
    /// imported from or a converter that built it (#1911). Written back into
    /// the header of every export.
    snapshot_sources: Vec<crate::snapshot::format::SnapshotSource>,
    /// The data epoch when `snapshot_sources` was last added to. An export at
    /// a later epoch flags the sources as possibly stale.
    snapshot_sources_epoch: u64,
    /// Set once some recorded source is known not to describe the data any
    /// more -- it arrived flagged, or the graph changed before more sources
    /// were added -- and kept until `clear`, so adding sources never makes a
    /// stale one current again.
    snapshot_sources_stale: bool,
}


/// Can this value be a property?
///
/// A property is a scalar or a list of scalars. A **map inside a list** is
/// neither, at any depth: `SET a.maplist = [{num: 1}]` stored an
/// `Array([Map(..)])`, which `properties(a)` hands back and no Cypher
/// expression can build (#975).
///
/// A bare map is left alone. Storing one is a documented extension (NDS-08,
/// nested map properties) rather than an accident, and withdrawing it is a
/// separate decision.
///
/// Checked here rather than at each writer because there are four separate
/// value converters -- CREATE's, MERGE's, SET's, and the shared
/// `storable_property` -- and inline literal properties go through none of
/// them.
pub fn property_is_storable(p: &PropertyValue) -> bool {
    match p {
        PropertyValue::Array(items) => items
            .iter()
            .all(|i| !matches!(i, PropertyValue::Map(_)) && property_is_storable(i)),
        _ => true,
    }
}

impl GraphStore {
    /// Create a new empty graph store
    pub fn new() -> Self {
        GraphStore {
            nodes: Vec::with_capacity(1024),
            edge_type_table: Vec::new(),
            edge_type_to_id: HashMap::new(),
            edge_type_ids: Vec::new(),
            edge_endpoints: Vec::with_capacity(4096),
            edge_properties: HashMap::new(),
            edge_history: HashMap::new(),
            outgoing: DeltaAdjacency::default(),
            incoming: DeltaAdjacency::default(),
            buffer_edge_count: 0,
            frozen_outgoing: FrozenAdjacencyStore::new(),
            frozen_incoming: FrozenAdjacencyStore::new(),
            current_version: 1,
            next_txn_id: 1,
            active_transactions: HashMap::new(),
            node_last_commit: HashMap::new(),
            node_history: HashMap::new(),
            session_txn: None,
            checkpoints: checkpoint::Checkpoints::default(),
            snapshot_pins: Arc::new(SnapshotPinRegistry::default()),
            edge_last_commit: HashMap::new(),
            free_node_ids: Vec::new(),
            free_edge_ids: Vec::new(),
            type_adj: std::sync::RwLock::new(HashMap::new()),
            derived: DerivedCache::default(),
            type_adj_live: std::sync::atomic::AtomicBool::new(false),
            frozen_edge_watermark: 0,
            frozen_dead_edges: 0,
            label_index: HashMap::new(),
            edge_type_index: HashMap::new(),
            bulk_load_defer_depth: 0,
            bulk_load_pending: false,
            bulk_load_finishes: 0,
            vector_index: Arc::new(VectorIndexManager::new()),
            fulltext: Default::default(),
            point_index: Default::default(),
            signals: Arc::new(super::signals::SignalOverlayStore::new()),
            property_index: Arc::new(IndexManager::new()),
            index_catalog_dirty: std::sync::atomic::AtomicBool::new(false),
            idempotency: Default::default(),
            hierarchy_index: Arc::new(HierarchyIndexManager::new()),
            structure_registry: Arc::new(crate::index::structure::StructureRegistry::new()),
            icon_style: None,
            icon_style_source: "none",
            graph_projections: Arc::new(crate::graph::projection::GraphProjections::new()),
            features: Arc::new(crate::graph::feature::FeatureRegistry::new()),
            bitemporal: Arc::new(super::bitemporal::BiTemporalStore::new()),
            retention: Default::default(),
            subgraphs: Default::default(),
            node_columns: ColumnStore::new(),
            edge_columns: ColumnStore::new(),
            cold_string_cache: None,
            index_sender: None,
            write_log: None,
            admission: None,
            admission_births: (0, 0),
            next_node_id: 1,
            next_edge_id: 1,
            catalog: GraphCatalog::new(),
            statistics_cache: std::sync::RwLock::new(None),
            epoch: std::sync::atomic::AtomicU64::new(0),
            data_changes: std::sync::atomic::AtomicU64::new(0),
            structure_log: Default::default(),
            incremental: Default::default(),
            content_hash_memo: std::sync::Mutex::new(None),
            snapshot_sources: Vec::new(),
            snapshot_sources_epoch: 0,
            snapshot_sources_stale: false,
        }
    }

    /// Start recording every change to this store, for a caller that has to
    /// persist them (#1094).
    ///
    /// Off by default. Durability used to be read off the *result* of a write
    /// query -- the persist loop walked the returned bindings -- which made it a
    /// property of the `RETURN` clause: `CREATE (:Person)` with nothing returned
    /// reached no storage, and `DELETE` had no row to describe itself with at all.
    pub fn enable_write_log(&mut self) {
        if self.write_log.is_none() {
            self.write_log = Some(Vec::new());
        }
    }

    /// Stop recording changes, dropping any not yet taken. For a caller that
    /// enabled the log for one write only, such as a persisted rollback
    /// (#2093).
    pub fn disable_write_log(&mut self) {
        self.write_log = None;
    }

    /// Whether this store is recording changes.
    pub fn write_log_enabled(&self) -> bool {
        self.write_log.is_some()
    }

    /// Take the changes recorded since the last take, leaving recording on.
    pub fn take_write_log(&mut self) -> Vec<crate::graph::event::Mutation> {
        // The statement is over, so what it created is about to be counted by
        // the quota counter itself. Leaving the tally standing would charge the
        // next statement for this one's rows twice (#1483).
        self.admission_births = (0, 0);
        match &mut self.write_log {
            Some(log) => std::mem::take(log),
            None => Vec::new(),
        }
    }

    /// Number of mutations currently in the write log. A handler can take this
    /// before a statement and use [`Self::write_log_since`] afterwards to
    /// describe only that statement, while leaving the log intact for storage.
    pub fn write_log_len(&self) -> usize {
        self.write_log.as_ref().map_or(0, Vec::len)
    }

    /// Copy mutations appended since `start` without draining the log.
    pub fn write_log_since(&self, start: usize) -> Vec<crate::graph::event::Mutation> {
        self.write_log
            .as_ref()
            .and_then(|log| log.get(start..))
            .unwrap_or_default()
            .to_vec()
    }

    /// Discard mutations recorded after a statement checkpoint. Used only
    /// after the corresponding session transaction has been rolled back.
    pub fn truncate_write_log(&mut self, start: usize) {
        if let Some(log) = &mut self.write_log {
            log.truncate(start);
        }
    }

    /// A node and its complete property map as they stood at an MVCC version.
    /// During a session transaction this also sees entities deleted by that
    /// transaction, whose ordinary MVCC history is removed by `delete_node`.
    pub fn node_snapshot_at_version(
        &self,
        id: NodeId,
        version: u64,
    ) -> Option<(Node, PropertyMap)> {
        if let Some((node, properties)) = self
            .session_txn
            .as_ref()
            .and_then(|txn| txn.deleted_nodes.iter().find(|(node, _)| node.id == id))
        {
            return Some((node.clone(), properties.clone()));
        }

        let mut node = self.get_node_at_version(id, version)?;
        let mut properties = self.node_properties_full(id);
        if let Some(history) = self.node_history.get(&id) {
            for entry in history.undo.iter().rev().take_while(|entry| entry.at() > version) {
                if let NodeUndo::Property { key, old, .. } = entry {
                    match old {
                        Some(value) => { properties.insert(key.clone(), value.clone()); }
                        None => { properties.remove(key); }
                    }
                }
            }
        }
        node.properties = properties.clone();
        Some((node, properties))
    }

    /// An edge as it stood at an MVCC version, including an edge deleted by
    /// the open session transaction.
    pub fn edge_snapshot_at_version(&self, id: EdgeId, version: u64) -> Option<Edge> {
        if let Some(edge) = self
            .session_txn
            .as_ref()
            .and_then(|txn| txn.deleted_edges.iter().find(|edge| edge.id == id))
        {
            return Some(edge.clone());
        }
        self.get_edge_at_version(id, version)
    }

    /// Set the ceiling this statement's writes are admitted against, and start
    /// a fresh tally (#1483).
    ///
    /// Called once per write statement by whatever holds the tenant's quota —
    /// the HTTP and RESP write paths — immediately before the statement runs.
    /// `None` admits everything, which is the default and what every caller
    /// that does not set it gets.
    ///
    /// Deliberately does **not** clear the tally. `take_write_log` does that,
    /// because that is the point at which the statement's rows pass to the
    /// quota counter and stop needing to be tracked here. A session transaction
    /// runs many statements before one `take_write_log`, and the counter does
    /// not move until it commits — clearing per statement would let a
    /// transaction create an unbounded number of rows a statement at a time.
    pub fn set_write_admission(&mut self, admission: Option<WriteAdmission>) {
        self.admission = admission;
    }

    /// The ceiling in force, for a caller that needs to report it.
    pub fn write_admission(&self) -> Option<WriteAdmission> {
        self.admission
    }

    /// Run `body` under `admission` with a tally of its own, then put back the
    /// ceiling and tally that were in force before.
    ///
    /// For a write that does not go through a write log, so has no
    /// `take_write_log` to clear its births: `/api/snapshot/import` is one.
    /// Without the restore, an import's births would stay in the tally and be
    /// charged a second time to whatever statement ran next — or, inside an
    /// open session transaction, be mixed into that transaction's own count.
    pub fn with_write_admission<T>(
        &mut self,
        admission: Option<WriteAdmission>,
        body: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let saved = (self.admission, self.admission_births);
        self.admission = admission;
        self.admission_births = (0, 0);
        let out = body(self);
        (self.admission, self.admission_births) = saved;
        out
    }

    /// May one more node be created?
    ///
    /// Asked *before* the node exists. A creation path that does not ask is not
    /// bounded by the quota — see the module note on `WriteAdmission`.
    pub fn admit_node(&self) -> GraphResult<()> {
        let Some(a) = self.admission else { return Ok(()) };
        let Some(max) = a.max_nodes else { return Ok(()) };
        let total = a.nodes_used.saturating_add(self.admission_births.0);
        if total >= max {
            return Err(GraphError::QuotaExceeded(format!("nodes ({total}/{max})")));
        }
        Ok(())
    }

    /// Would `nodes` more nodes and `edges` more edges fit under the ceiling?
    ///
    /// `admit_node`/`admit_edge` charge one row at a time, which is what the
    /// query engine needs. A bulk import knows its size before it starts and
    /// cannot use them: `create_node` is infallible, so the loop has nowhere to
    /// refuse, and a limit reached on row 900 would leave 899 nodes behind.
    /// This asks the whole question once (#1495).
    pub fn admits_bulk(&self, nodes: u64, edges: u64) -> GraphResult<()> {
        let Some(a) = self.admission else { return Ok(()) };
        if let Some(max) = a.max_nodes {
            let total = a
                .nodes_used
                .saturating_add(self.admission_births.0)
                .saturating_add(nodes);
            if total > max {
                return Err(GraphError::QuotaExceeded(format!("nodes ({total}/{max})")));
            }
        }
        if let Some(max) = a.max_edges {
            let total = a
                .edges_used
                .saturating_add(self.admission_births.1)
                .saturating_add(edges);
            if total > max {
                return Err(GraphError::QuotaExceeded(format!("edges ({total}/{max})")));
            }
        }
        Ok(())
    }

    /// May one more edge be created? Enforced inside `create_edge*`, which is
    /// fallible, so every edge path is covered.
    pub fn admit_edge(&self) -> GraphResult<()> {
        let Some(a) = self.admission else { return Ok(()) };
        let Some(max) = a.max_edges else { return Ok(()) };
        let total = a.edges_used.saturating_add(self.admission_births.1);
        if total >= max {
            return Err(GraphError::QuotaExceeded(format!("edges ({total}/{max})")));
        }
        Ok(())
    }

    #[inline]
    fn journal(&mut self, m: crate::graph::event::Mutation) {
        if let Some(log) = &mut self.write_log {
            log.push(m);
        }
    }

    /// Return capacity the graph is not using.
    ///
    /// `Vec` grows by doubling, so a bulk load leaves the edge arrays at up to 2x
    /// the size they need. Measured on LDBC SF1: `edge_endpoints` and
    /// `edge_type_ids` both sit at **1.94x** their length — 293 MB, 3.4% of live
    /// heap, held and never read (#1118).
    ///
    /// Caller-driven rather than automatic, because it reallocates and copies: the
    /// right moment is the end of a load, not the middle of one. Incremental writers
    /// should not call it at all — they would pay a copy per growth step and get the
    /// slack straight back.
    pub fn shrink_to_fit(&mut self) {
        self.edge_endpoints.shrink_to_fit();
        self.edge_type_ids.shrink_to_fit();
        self.nodes.shrink_to_fit();
        for chain in &mut self.nodes {
            chain.shrink_to_fit();
        }
        // The adjacency write buffer, per node. Not the frozen segments: those are
        // built at exactly their size already.
        self.outgoing.shrink_to_fit();
        self.incoming.shrink_to_fit();
        self.free_node_ids.shrink_to_fit();
        self.free_edge_ids.shrink_to_fit();
    }

    /// Every edge references two nodes that exist (#1143).
    ///
    /// The invariant a dangling edge violates, checkable in one pass. Filed after an
    /// instance was found holding 813 edges whose endpoints resolved to null, plus
    /// edges referencing node ids from fixtures loaded much earlier — while the node
    /// side was clean. Every query against that instance was silently wrong, and it
    /// surfaced only as a row count nobody could explain.
    ///
    /// The cause was never reproduced: `DETACH DELETE` and reload is clean over a
    /// 60-round soak, so "it deletes nodes but not edges" is wrong. The suspicion is
    /// a write interrupted by a fault, which is exactly the case a periodic check
    /// catches and a unit test does not.
    ///
    /// Returns the violations, capped, rather than a boolean: "the store is corrupt"
    /// sends someone looking, and "edge 4 points at node 91, which does not exist"
    /// tells them where. Empty means the invariant holds.
    ///
    /// O(edges). A diagnostic to run after a suspicious event or on a schedule, not
    /// something to call per query.
    pub fn check_integrity(&self) -> Vec<IntegrityViolation> {
        /// Enough to characterise the damage; a corrupt store can have millions.
        const MAX_REPORTED: usize = 100;
        let mut out = Vec::new();
        for edge in self.all_edges() {
            for (end, node) in [("source", edge.source), ("target", edge.target)] {
                if self.get_node(node).is_none() {
                    out.push(IntegrityViolation::DanglingEdge {
                        edge: edge.id,
                        end,
                        node,
                    });
                    if out.len() >= MAX_REPORTED {
                        return out;
                    }
                }
            }
        }
        out
    }

    /// Bytes held by each of the store's structures, walked rather than divided.
    ///
    /// A per-node or per-edge figure is a **normalisation, not a decomposition**:
    /// `live_heap / nodes` divides the whole graph by the node count and reads high
    /// whatever the memory is actually in, which is how PERF-10 acquired the claim
    /// that its footprint was node-side when node-side is 28% of it (#1118). A
    /// number that is going to send someone to a particular structure has to be
    /// produced by looking at that structure.
    ///
    /// Capacity, not length: slack in a `Vec` is resident. Nested containers are
    /// walked, so this is O(nodes + edges) and is a diagnostic rather than
    /// something to call per query.
    ///
    /// Heap only, and the graph only. The `Arc`-held index managers report their
    /// own sizes through [`GraphStore::index_memory`] rather than being folded
    /// into a line here, so the two never count the same bytes.
    /// Resident bytes of every index the store holds, one row each, largest
    /// first (COST-06, NDS-14).
    ///
    /// All five kinds: property indexes and unique constraints, full-text,
    /// vector (with its HNSW graph), hierarchy and point. The property kinds alone
    /// were reported before, so an index overhead figure left out the two
    /// structures most likely to be the largest.
    pub fn index_memory(&self) -> Vec<crate::index::IndexMemory> {
        let mut out = self.property_index.index_memory();
        out.extend(self.fulltext.index_memory());
        out.extend(self.vector_index.index_memory());
        out.extend(self.hierarchy_index.list().into_iter().map(|h| crate::index::IndexMemory {
            kind: "hierarchy",
            entries: h.nodes,
            superseded: None,
            label: String::new(),
            property: h.edge_types.join("|"),
            name: Some(h.name),
            bytes: h.bytes,
        }));
        out.extend(self.graph_projections.list(self.data_changes()).into_iter().map(|p| {
            crate::index::IndexMemory {
                kind: "graph_projection",
                entries: p.nodes,
                superseded: None,
                label: p.spec.node_label.unwrap_or_default(),
                property: p.spec.edge_type.unwrap_or_default(),
                name: Some(p.name),
                bytes: p.bytes,
            }
        }));
        out.extend(self.point_index.index_memory().into_iter().map(
            |(name, label, property, bytes, entries)| crate::index::IndexMemory {
                kind: "point",
                entries,
                superseded: None,
                label,
                property,
                name: Some(name),
                bytes,
            },
        ));
        out.sort_by(|a, b| b.bytes.cmp(&a.bytes).then(a.label.cmp(&b.label)));
        out
    }

    /// Bytes of one node's version chain, its property tables and its label
    /// sets, by the same walk [`Self::memory_report`] sums: `(versions,
    /// properties, labels)`.
    fn chain_bytes(chain: &Vec<Node>) -> (usize, usize, usize) {
        let versions = chain.capacity() * std::mem::size_of::<Node>() + std::mem::size_of::<Vec<Node>>();
        let (mut properties, mut labels) = (0usize, 0usize);
        for n in chain {
            properties += n.properties.capacity()
                * (std::mem::size_of::<String>() + std::mem::size_of::<PropertyValue>() + 1);
            for (k, v) in n.properties.iter() {
                properties += k.len();
                if let PropertyValue::String(sv) = v {
                    properties += sv.len();
                }
            }
            labels += n.labels.capacity() * (std::mem::size_of::<Label>() + 1);
            for l in n.labels.iter() {
                labels += l.as_str().len();
            }
        }
        (versions, properties, labels)
    }

    /// Bytes one node takes in the node arena, by the walk
    /// [`Self::memory_report`] uses: its version chain, property tables and
    /// label sets. Summed over every node it is `node_versions +
    /// node_properties + node_labels`. Zero for an id the store has never had.
    /// Used to attribute part of the graph to agent memory (#2243).
    pub fn node_memory_bytes(&self, id: NodeId) -> usize {
        self.nodes.get(id.as_u64() as usize).map_or(0, |chain| {
            let (v, p, l) = Self::chain_bytes(chain);
            v + p + l
        })
    }

    /// Bytes one edge takes, by the walk [`Self::memory_report`] uses: its
    /// endpoint pair and type id, its property map if it has one, and its
    /// entry in each direction's adjacency.
    pub fn edge_memory_bytes(&self, id: EdgeId) -> usize {
        let mut bytes = std::mem::size_of::<(NodeId, NodeId)>()
            + std::mem::size_of::<u16>()
            + 2 * std::mem::size_of::<(NodeId, EdgeId)>();
        if let Some(props) = self.edge_properties.get(&id) {
            bytes += std::mem::size_of::<EdgeId>() + std::mem::size_of::<PropertyMap>() + 1;
            bytes += props.capacity() * (std::mem::size_of::<String>() + std::mem::size_of::<PropertyValue>() + 1);
            for (k, v) in props.iter() {
                bytes += k.len();
                if let PropertyValue::String(sv) = v {
                    bytes += sv.len();
                }
            }
        }
        bytes
    }

    pub fn memory_report(&self) -> MemoryReport {
        let (mut node_versions, mut node_properties, mut node_labels) = (0usize, 0usize, 0usize);
        for chain in &self.nodes {
            let (v, p, l) = Self::chain_bytes(chain);
            node_versions += v;
            node_properties += p;
            node_labels += l;
        }

        let write_buffer = self.outgoing.heap_bytes() + self.incoming.heap_bytes();
        let frozen = self.frozen_outgoing.heap_bytes() + self.frozen_incoming.heap_bytes();

        let edge_endpoints = self.edge_endpoints.capacity()
            * std::mem::size_of::<(NodeId, NodeId)>();
        let edge_type_ids = self.edge_type_ids.capacity() * std::mem::size_of::<u16>();
        let mut edge_properties = self.edge_properties.capacity()
            * (std::mem::size_of::<EdgeId>() + std::mem::size_of::<PropertyMap>() + 1);
        for props in self.edge_properties.values() {
            edge_properties += props.capacity()
                * (std::mem::size_of::<String>() + std::mem::size_of::<PropertyValue>() + 1);
            for (k, v) in props.iter() {
                edge_properties += k.len();
                if let PropertyValue::String(sv) = v {
                    edge_properties += sv.len();
                }
            }
        }

        let mut label_index = self.label_index.capacity()
            * (std::mem::size_of::<Label>() + std::mem::size_of::<NodeIdSet>() + 1);
        for (l, set) in self.label_index.iter() {
            label_index += l.as_str().len() + set.heap_bytes();
        }
        let mut edge_type_index = self.edge_type_index.capacity()
            * (std::mem::size_of::<EdgeType>() + std::mem::size_of::<HashSet<EdgeId>>() + 1);
        for (t, set) in self.edge_type_index.iter() {
            edge_type_index += t.as_str().len()
                + set.capacity() * (std::mem::size_of::<EdgeId>() + 1);
        }

        let cold_string_index_bytes = self.node_columns.cold_string_index_bytes()
            + self.edge_columns.cold_string_index_bytes();
        let cold_string_cache_bytes = self
            .cold_string_cache
            .as_ref()
            .map(|c| c.cached_bytes())
            .unwrap_or(0);
        let cold_string_disk_bytes = self.node_columns.cold_string_disk_bytes()
            + self.edge_columns.cold_string_disk_bytes();

        MemoryReport {
            node_columns: self.node_columns.heap_bytes(),
            edge_columns: self.edge_columns.heap_bytes(),
            node_versions,
            node_properties,
            node_labels,
            edge_endpoints,
            edge_type_ids,
            edge_properties,
            adjacency_write_buffer: write_buffer,
            adjacency_frozen: frozen,
            label_index,
            edge_type_index,
            cold_string_index_bytes,
            cold_string_cache_bytes,
            cold_string_disk_bytes,
        }
    }

    /// Configure hybrid RAM/disk columnar string tiering (`#1656`, `#2420`, `PERF-11`).
    pub fn configure_tiering(
        &mut self,
        config: &crate::graph::storage::TieringConfig,
        fallback_base_dir: Option<&std::path::Path>,
    ) -> std::io::Result<()> {
        if !config.is_enabled() {
            self.cold_string_cache = None;
            self.node_columns.set_cold_cache(None);
            self.edge_columns.set_cold_cache(None);
            return Ok(());
        }
        let cache = Arc::new(crate::graph::storage::HotStringCache::new(
            config,
            fallback_base_dir,
        )?);
        self.node_columns.set_cold_cache(Some(Arc::clone(&cache)));
        self.edge_columns.set_cold_cache(Some(Arc::clone(&cache)));
        self.cold_string_cache = Some(cache);
        Ok(())
    }

    /// Access the store's shared [`crate::graph::storage::HotStringCache`], if tiering is enabled.
    pub fn cold_string_cache(&self) -> Option<&Arc<crate::graph::storage::HotStringCache>> {
        self.cold_string_cache.as_ref()
    }

    /// Create a new GraphStore with async indexing enabled
    pub fn with_async_indexing() -> (Self, tokio::sync::mpsc::UnboundedReceiver<crate::graph::event::IndexEvent>) {
        let (tx, rx) = unbounded_channel();
        let mut store = Self::new();
        store.index_sender = Some(tx);
        (store, rx)
    }

    /// Start the background indexer loop
    pub async fn start_background_indexer(
        receiver: tokio::sync::mpsc::UnboundedReceiver<crate::graph::event::IndexEvent>,
        vector_index: Arc<VectorIndexManager>,
        property_index: Arc<IndexManager>,
        tenant_manager: Arc<crate::persistence::TenantManager>,
    ) {
        Self::start_background_indexer_with_store(
            receiver,
            vector_index,
            property_index,
            tenant_manager,
            None,
        )
        .await
    }

    /// The indexer loop, with a handle back to the store it indexes.
    ///
    /// Only auto-embed needs it, and only so the embedding it computes can be written
    /// onto the node — see [`spawn_auto_embed`]. Passing `None` keeps the old behaviour:
    /// the vector goes into the in-memory index and nowhere else.
    ///
    /// What is left here is the work no statement reads back: the HNSW insert,
    /// auto-embed and the agentic-enrichment trigger. The property and
    /// full-text indexes are maintained by the writing thread, because a query
    /// reads them back inside the statement that wrote them and a channel
    /// cannot promise that (#1467) -- see `apply_property_set_readback` for the
    /// criterion. `property_index` stays in the signature so the callers keep
    /// compiling and so the index this loop no longer touches is still named at
    /// the call site.
    pub async fn start_background_indexer_with_store(
        mut receiver: tokio::sync::mpsc::UnboundedReceiver<crate::graph::event::IndexEvent>,
        vector_index: Arc<VectorIndexManager>,
        _property_index: Arc<IndexManager>,
        tenant_manager: Arc<crate::persistence::TenantManager>,
        store: Option<Arc<tokio::sync::RwLock<GraphStore>>>,
    ) {
        use crate::graph::event::IndexEvent::*;
        
        while let Some(event) = receiver.recv().await {
            match event {
                NodeCreated { tenant_id, id, labels, properties } => {
                    for (key, value) in &properties {
                        // A numeric array counts, not only the `Vector`
                        // variant: a list literal stays a list now (#628), so
                        // `{embedding: [0.1, 0.2, 0.3]}` arrives as an `Array`
                        // and matching on `Vector` alone silently indexed
                        // nothing. The rebuild path already used `to_vector`,
                        // which is why this only showed up on write.
                        if let Some(vec) = value.to_vector() {
                            for label in &labels {
                                let _ = vector_index.add_vector(label.as_str(), key, id, &vec);
                            }
                        }
                        // The property index is *not* maintained here: the
                        // writer does it, because a statement reads it back
                        // (#1467). Two writers on one index would let a replay
                        // of this event re-insert a value a later write has
                        // already superseded.

                        // Auto-Embed check (#310)
                        if let PropertyValue::String(text) = value {
                            if let Ok(tenant) = tenant_manager.get_tenant(&tenant_id) {
                                if let Some(config) = tenant.embed_config {
                                    for label in &labels {
                                        if config.embedding_policies.get(label.as_str())
                                            .is_some_and(|keys| keys.contains(key))
                                        {
                                            spawn_auto_embed(
                                                config.clone(),
                                                label.as_str().to_string(),
                                                id,
                                                tenant_id.clone(),
                                                text.clone(),
                                                Arc::clone(&vector_index),
                                                store.clone(),
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }

                    // Agentic Enrichment Trigger
                    if let Ok(tenant) = tenant_manager.get_tenant(&tenant_id) {
                        if let Some(agent_config) = tenant.agent_config {
                            if agent_config.enabled {
                                for label in &labels {
                                    if let Some(trigger_prompt) = agent_config.policies.get(label.as_str()) {
                                        // Construct context from node properties
                                        let context = format!("Node: {} {:?}", label.as_str(), properties);
                                        let task = trigger_prompt.clone();
                                        let mut runtime = AgentRuntime::new(agent_config.clone());
                                        let label_str = label.as_str().to_string();
                                        
                                        // Register tools based on config/availability
                                        if let Some(api_key) = &agent_config.api_key {
                                            runtime.register_tool(Arc::new(WebSearchTool::new(api_key.clone())));
                                        } else {
                                            // Mock/Prototype mode
                                            runtime.register_tool(Arc::new(WebSearchTool::new("mock".to_string())));
                                        }

                                        tokio::spawn(async move {
                                            if let Ok(result) = runtime.process_trigger(&task, &context).await {
                                                println!("Agent Action [{}] -> {}", label_str, result);
                                                // Future: Write result back to graph properties using a GraphStore client
                                            }
                                        });
                                    }
                                }
                            }
                        }
                    }
                }
NodeDeleted { id, .. } => {
                    // The writer has already dropped the node's vectors. A
                    // create still queued ahead of this event put them back,
                    // and events arrive in order, so drop them again (#1968).
                    vector_index.remove_node(id);
                }
                PropertySet { tenant_id, id, labels, key, old_value, new_value } => {
                    if let Some(vec) = new_value.to_vector() {
                        for label in &labels {
                            let _ = vector_index.add_vector(label.as_str(), &key, id, &vec);
                        }
                    } else if old_value.as_ref().is_some_and(|v| v.to_vector().is_some()) {
                        // The property no longer holds a vector (#1968).
                        for label in &labels {
                            vector_index.remove_from(label.as_str(), Some(&key), id);
                        }
                    }
                    // Auto-Embed check (#310)
                    if let PropertyValue::String(text) = &new_value {
                        if let Ok(tenant) = tenant_manager.get_tenant(&tenant_id) {
                            if let Some(config) = tenant.embed_config {
                                for label in &labels {
                                    if config.embedding_policies.get(label.as_str())
                                        .is_some_and(|keys| keys.contains(&key))
                                    {
                                        spawn_auto_embed(
                                            config.clone(),
                                            label.as_str().to_string(),
                                            id,
                                            tenant_id.clone(),
                                            text.clone(),
                                            Arc::clone(&vector_index),
                                            store.clone(),
                                        );
                                    }
                                }
                            }
                        }
                    }

                    // Agentic Enrichment Trigger (PropertySet)
                    if let Ok(tenant) = tenant_manager.get_tenant(&tenant_id) {
                        if let Some(agent_config) = tenant.agent_config {
                            if agent_config.enabled {
                                for label in &labels {
                                    if let Some(trigger_prompt) = agent_config.policies.get(label.as_str()) {
                                        let context = format!("Node: {} (Property Updated: {})", label.as_str(), key);
                                        let task = trigger_prompt.clone();
                                        let mut runtime = AgentRuntime::new(agent_config.clone());
                                        let label_str = label.as_str().to_string();
                                        
                                        if let Some(api_key) = &agent_config.api_key {
                                            runtime.register_tool(Arc::new(WebSearchTool::new(api_key.clone())));
                                        } else {
                                            runtime.register_tool(Arc::new(WebSearchTool::new("mock".to_string())));
                                        }

                                        tokio::spawn(async move {
                                            if let Ok(result) = runtime.process_trigger(&task, &context).await {
                                                println!("Agent Action [{}] -> {}", label_str, result);
                                            }
                                        });
                                    }
                                }
                            }
                        }
                    }
                }
                LabelAdded { tenant_id, id, label, properties } => {
                    for (key, value) in properties {
                        if let Some(vec) = value.to_vector() {
                            let _ = vector_index.add_vector(label.as_str(), &key, id, &vec);
                        }
                        // Auto-Embed check (#310)
                        if let PropertyValue::String(text) = &value {
                            if let Ok(tenant) = tenant_manager.get_tenant(&tenant_id) {
                                if let Some(config) = tenant.embed_config {
                                    if config.embedding_policies.get(label.as_str())
                                        .is_some_and(|keys| keys.contains(&key))
                                    {
                                        spawn_auto_embed(
                                            config.clone(),
                                            label.as_str().to_string(),
                                            id,
                                            tenant_id.clone(),
                                            text.clone(),
                                            Arc::clone(&vector_index),
                                            store.clone(),
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /// Create a node with auto-generated ID and single label
    pub fn create_node(&mut self, label: impl Into<Label>) -> NodeId {
        self.create_node_with_labels(std::iter::once(label.into()))
    }

    /// Create a node with exactly the labels given, which may be none.
    ///
    /// Every caller building a node from a Cypher pattern went through
    /// `create_node`, which takes a single label -- so a pattern with no label
    /// passed `""` and a MERGE pattern with no label passed the invented
    /// string `"Node"`. Both ended up in the label index and the catalog, so
    /// an unlabelled node reported a label it did not have and `MATCH
    /// (n:Node)` matched nodes nobody labelled (#625). Callers that know the
    /// whole label set should use this.
    pub fn create_node_with_labels(&mut self, labels: impl IntoIterator<Item = Label>) -> NodeId {
        let labels: Vec<Label> = labels.into_iter().collect();
        let _bt = self.bitemporal.scoped_write(|| {
            super::bitemporal::WriteScope { labels: labels.clone(), ..Default::default() }
        });
        let node_id = self.allocate_node_id();
        self.insert_node_with_labels(node_id, labels.into_iter().collect());
        node_id
    }

    /// The id the next node takes: a freed one first, else a new one. Split
    /// from insertion so a transaction can reserve an id when it creates a
    /// node and insert the node at commit (#1200 step 4).
    fn allocate_node_id(&mut self) -> NodeId {
        let node_id_u64 = if let Some(id) = self.checkpoints.reuse(&mut self.free_node_ids) {
            id
        } else {
            let id = self.next_node_id;
            self.next_node_id += 1;
            id
        };
        NodeId::new(node_id_u64)
    }

    /// Put a node with exactly these labels into the store under `node_id`,
    /// which `allocate_node_id` handed out.
    fn insert_node_with_labels(&mut self, node_id: NodeId, labels: Vec<Label>) {
        self.invalidate_statistics_cache();
        let idx = node_id.as_u64() as usize;

        let mut node = Node::with_labels(node_id, labels.iter().cloned());
        node.version = self.current_version;
        self.note_node_birth(node_id);

        for label in &labels {
            self.label_index
                .entry(label.clone())
                .or_default()
                .insert(node_id);
            self.catalog.on_label_added(label);
        }

        // Ensure storage capacity
        if idx >= self.nodes.len() {
            self.nodes.resize(idx + 1, Vec::new());
        }

        // Build the event only where it is actually consumed. A subscriber may
        // care about a bare node creation, so the sender path always gets one;
        // the local path only indexes *properties*, and `Node::new` starts with
        // none, so constructing the event there allocated a tenant String, a
        // Vec of cloned labels and a properties clone to feed a loop that
        // iterates zero times (#491).
        if let Some(sender) = &self.index_sender {
            let _ = sender.send(crate::graph::event::IndexEvent::NodeCreated {
                tenant_id: "default".to_string(),
                id: node_id,
                labels: node.labels.iter().cloned().collect(),
                properties: node.properties.clone(),
            });
        } else if !node.properties.is_empty() {
            self.handle_index_event(
                crate::graph::event::IndexEvent::NodeCreated {
                    tenant_id: "default".to_string(),
                    id: node_id,
                    labels: node.labels.iter().cloned().collect(),
                    properties: node.properties.clone(),
                },
                None,
            );
        }

        // `Vec` grows 0 -> capacity 4 on first push, and `Node` is 128 bytes, so
        // the default path allocates 512 B per node for an MVCC version chain
        // that holds one entry in the overwhelming majority of cases -- 384 B
        // of it never used. Reserve exactly one; later versions grow normally
        // from there, which is the rare path (#491).
        {
            let versions = &mut self.nodes[idx];
            if versions.capacity() == 0 {
                versions.reserve_exact(1);
            }
            versions.push(node);
        }
        self.journal(crate::graph::event::Mutation::NodeUpserted(node_id));
        self.structure_log.node_added(node_id);
    }

    /// Create a node with multiple labels and properties, refusing one that
    /// would give a `UNIQUE` key a second holder (#1603).
    ///
    /// Checked before anything is written, so a refused node leaves no id, no
    /// label entry and no index entry behind. The refusal has the form
    /// [`set_node_property`](Self::set_node_property) uses. Use this wherever
    /// constraints can exist; [`create_node_with_properties`] does not check.
    ///
    /// [`create_node_with_properties`]: Self::create_node_with_properties
    pub fn try_create_node_with_properties(
        &mut self,
        tenant_id: &str,
        labels: Vec<Label>,
        properties: PropertyMap,
    ) -> GraphResult<NodeId> {
        if self.property_index.has_any_unique_constraints() {
            for label in &labels {
                for (key, value) in &properties {
                    if value.is_null() || !self.property_index.has_unique_constraint(label, key) {
                        continue;
                    }
                    // Holders checked against the node as it stands, as
                    // `find_node_by_unique` does, so an index entry a delete
                    // failed to drop does not refuse a legal node.
                    let holder = self
                        .property_index
                        .unique_constraint_holders(label, key, value)
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|&id| {
                            self.get_node(id).is_some_and(|n| n.labels.contains(label))
                                && PropertyValue::matches_stored(self.node_property(id, key).as_ref(), value)
                        })
                        .min();
                    if let Some(holder) = holder {
                        return Err(GraphError::ConstraintViolation(format!(
                            ":{}({}) already has value {:?} on node {}",
                            label.as_str(),
                            key,
                            value,
                            holder
                        )));
                    }
                }
            }
        }
        Ok(self.create_node_with_properties(tenant_id, labels, properties))
    }

    /// Create a node with multiple labels and properties.
    ///
    /// **Unchecked**: it does not enforce `UNIQUE` constraints, because it
    /// cannot refuse (#1603). It is for bulk loads into a graph that declares
    /// its constraints afterwards, where checking every node would only cost.
    /// Anywhere a constraint may already exist, use
    /// [`try_create_node_with_properties`](Self::try_create_node_with_properties).
    pub fn create_node_with_properties(
        &mut self,
        tenant_id: &str,
        labels: Vec<Label>,
        properties: PropertyMap,
    ) -> NodeId {
        let _bt = self.bitemporal.scoped_write(|| {
            super::bitemporal::WriteScope { labels: labels.clone(), ..Default::default() }
        });
        self.invalidate_statistics_cache();
        let node_id_u64 = if let Some(id) = self.checkpoints.reuse(&mut self.free_node_ids) {
            id
        } else {
            let id = self.next_node_id;
            self.next_node_id += 1;
            id
        };
        let node_id = NodeId::new(node_id_u64);
        let idx = node_id_u64 as usize;

        // Populate columnar storage
        for (key, value) in &properties {
            self.node_columns.set_property(idx, key, value.clone());
        }

        // The index event below is built from the properties *as given*, never
        // read back off the node (#1132): the row is left empty, because the
        // column above is the only copy of every value (#1188).
        let indexed_properties = properties;

        let mut node = Node::new_with_properties(node_id, labels.clone(), PropertyMap::new());
        node.version = self.current_version;
        self.note_node_birth(node_id);

        // Add to label indices
        for label in &labels {
            self.label_index
                .entry(label.clone())
                .or_default()
                .insert(node_id);
            // Update catalog label count
            self.catalog.on_label_added(label);
        }

        // Ensure storage capacity
        if idx >= self.nodes.len() {
            self.nodes.resize(idx + 1, Vec::new());
        }

        // Index here, on the writing thread, whether or not a subscriber
        // exists. The property index is read back by the very next operator --
        // a per-row MERGE looks up the node the previous row created -- so an
        // index maintained on a channel is an index that is not there yet, and
        // the lookup misses and creates a duplicate (#1467). The subscriber
        // still gets the event, and what it does with it is the HNSW insert,
        // auto-embed and the agent trigger -- none of which a statement reads
        // back. See `apply_property_set_readback` for the criterion.
        //
        // A property-less node indexes nothing, so the local call is skipped
        // rather than allocating to feed a loop that iterates zero times (#491).
        if !self.point_index.is_empty() {
            for (key, value) in &indexed_properties {
                for label in &labels {
                    self.point_index.on_property_set(label.as_str(), key, node_id, Some(value));
                }
            }
        }
        // Full-text, which neither branch below reaches: it is fed on the
        // property-set path only, so a node created with its properties
        // through this call was never findable by a full-text search on a
        // store that already had the index. Found while counting the index's
        // bytes (#1673), where 500 such documents indexed as zero.
        if !self.fulltext.is_empty() {
            for (key, value) in &indexed_properties {
                if let PropertyValue::String(text) = value {
                    for label in &labels {
                        self.fulltext.on_property_set(label.as_str(), key, node_id, text);
                    }
                }
            }
        }
        if !indexed_properties.is_empty() {
            if self.index_sender.is_some() {
                for (key, value) in &indexed_properties {
                    for label in &node.labels {
                        self.property_index.index_insert(label, key, value.clone(), node_id);
                    }
                }
            } else {
                self.handle_index_event(
                    crate::graph::event::IndexEvent::NodeCreated {
                        tenant_id: tenant_id.to_string(),
                        id: node_id,
                        labels: node.labels.iter().cloned().collect(),
                        properties: indexed_properties.clone(),
                    },
                    None,
                );
            }
        }
        // The unique-constraint index as well, or a node created here is not
        // found by `find_node_by_unique` and does not conflict with a later
        // write of the same key (#542). Registered, not enforced: this
        // constructor has no way to refuse.
        if self.property_index.has_any_unique_constraints() {
            for (key, value) in indexed_properties.iter().filter(|(_, v)| !v.is_null()) {
                for label in &labels {
                    self.property_index
                        .constraint_insert(label, key, value.clone(), node_id);
                }
            }
        }
        if let Some(sender) = &self.index_sender {
            let _ = sender.send(crate::graph::event::IndexEvent::NodeCreated {
                tenant_id: tenant_id.to_string(),
                id: node_id,
                labels: node.labels.iter().cloned().collect(),
                properties: indexed_properties,
            });
        }

        // `Vec` grows 0 -> capacity 4 on first push, and `Node` is 128 bytes, so
        // the default path allocates 512 B per node for an MVCC version chain
        // that holds one entry in the overwhelming majority of cases -- 384 B
        // of it never used. Reserve exactly one; later versions grow normally
        // from there, which is the rare path (#491).
        {
            let versions = &mut self.nodes[idx];
            if versions.capacity() == 0 {
                versions.reserve_exact(1);
            }
            versions.push(node);
        }
        self.journal(crate::graph::event::Mutation::NodeUpserted(node_id));
        self.structure_log.node_added(node_id);
        node_id
    }

    /// A node as it was at `version` (MVCC), or `None` if it did not exist yet.
    ///
    /// Owned, not borrowed: an earlier state is not stored anywhere to borrow.
    /// The arena holds only the current node, and its history is the list of
    /// writes to undo (`node_history`), one entry per key per version that
    /// overwrote it, not a full copy of the node per version (#1200). A read at
    /// or after the node's last write undoes nothing.
    pub fn get_node_at_version(&self, id: NodeId, version: u64) -> Option<Node> {
        let last_write = self.get_node(id)?.version;
        let history = self.node_history.get(&id);
        let born = history.and_then(|h| h.born).unwrap_or(1);
        if version < born {
            return None;
        }
        let mut node = self.node_materialized(id)?;
        let Some(history) = history.filter(|_| version < last_write) else {
            return Some(node);
        };
        for entry in history.undo.iter().rev().take_while(|e| e.at() > version) {
            match entry {
                NodeUndo::Property { key, old: Some(old), .. } => {
                    node.properties.insert(key.clone(), old.clone());
                }
                NodeUndo::Property { key, old: None, .. } => {
                    node.properties.remove(key);
                }
                NodeUndo::Label { label, had: true, .. } => {
                    node.labels.insert(label.clone());
                }
                NodeUndo::Label { label, had: false, .. } => {
                    node.labels.remove(label);
                }
            }
        }
        // The version of the state read: its newest write at or before `version`.
        node.version = history
            .undo
            .iter()
            .rev()
            .map(NodeUndo::at)
            .find(|&at| at <= version)
            .unwrap_or(0)
            .max(history.pruned_to)
            .max(born);
        Some(node)
    }

    /// Acquire a shared pin on the store's current MVCC version
    /// (`self.current_version`) so `gc_auto` / `gc_versions` retains undo deltas
    /// newer than this snapshot until the returned [`SnapshotEpochPin`] drops,
    /// without acquiring `&mut self` or blocking writers (`#2590`).
    pub fn pin_snapshot_epoch(&self) -> SnapshotEpochPin {
        self.pin_snapshot_version(self.current_version)
    }

    /// Acquire a shared pin on an explicit MVCC `version` (`#2590`).
    pub fn pin_snapshot_version(&self, version: u64) -> SnapshotEpochPin {
        self.snapshot_pins.acquire(version)
    }

    /// Number of currently active [`SnapshotEpochPin`] guards on this store.
    pub fn active_snapshot_pins(&self) -> usize {
        self.snapshot_pins.active_count()
    }

    /// O(1) MVCC point-visibility check for `id` at `version` **without**
    /// materializing `Node` properties or walking `NodeHistory::undo` (`#2590`).
    pub fn is_node_visible_at_version(&self, id: NodeId, version: u64) -> bool {
        if !self.has_node(id) {
            return false;
        }
        let born = self
            .node_history
            .get(&id)
            .and_then(|h| h.born)
            .unwrap_or(1);
        version >= born
    }

    /// O(1) MVCC point-visibility check for `id` at `version` without
    /// materializing edge property maps (`#2590`).
    pub fn is_edge_visible_at_version(&self, id: EdgeId, version: u64) -> bool {
        if !self.has_edge(id) {
            return false;
        }
        let born = self
            .edge_history
            .get(&id)
            .and_then(|h| h.born)
            .unwrap_or(1);
        version >= born
    }

    /// Nodes that carried `label` at MVCC `version`, in ascending id (`#2590`), and
    /// the undo entries walked to find out.
    ///
    /// The label index holds current members only, so nodes that have lost the
    /// label since are found through the histories that record a label change.
    pub fn node_ids_by_label_at_version(
        &self,
        label: &Label,
        version: u64,
    ) -> (Vec<NodeId>, usize) {
        let mut candidates = self.node_ids_by_label(label, None);
        candidates.extend(
            self.node_history
                .iter()
                .filter(|(_, h)| h.has_label_undo)
                .map(|(id, _)| *id),
        );
        candidates.sort_unstable();
        candidates.dedup();
        let mut walked = 0;
        candidates.retain(|&id| {
            let (had, steps) = self.node_has_label_at_version(id, label, version);
            walked += steps;
            had
        });
        (candidates, walked)
    }

    /// Resolve a single node label membership `(id, label)` at MVCC `version`
    /// without materializing `ColumnStore` properties (`#2590`).
    ///
    /// Returns `(has_label, undo_entries_walked)`.
    pub fn node_has_label_at_version(
        &self,
        id: NodeId,
        label: &Label,
        version: u64,
    ) -> (bool, usize) {
        let Some(node) = self.get_node(id) else {
            return (false, 0);
        };
        let history = self.node_history.get(&id);
        let born = history.and_then(|h| h.born).unwrap_or(1);
        if version < born {
            return (false, 0);
        }
        let present = node.has_label(label);
        let Some(history) = history.filter(|h| h.has_label_undo && version < node.version) else {
            return (present, 0);
        };
        let mut present = present;
        let mut steps = 0usize;
        for entry in history.undo.iter().rev().take_while(|e| e.at() > version) {
            steps += 1;
            if let NodeUndo::Label {
                label: l, had, ..
            } = entry
            {
                if l == label {
                    present = *had;
                }
            }
        }
        (present, steps)
    }

    /// Resolve **one** node property `(id, key)` at MVCC `version` without
    /// materializing other columns or allocating a `Node` (`#2590`).
    ///
    /// Returns `(value_or_none_if_invisible_or_absent, undo_entries_walked)`.
    pub fn resolve_node_property_at_version(
        &self,
        id: NodeId,
        key: &str,
        version: u64,
    ) -> (Option<PropertyValue>, usize) {
        let Some(node) = self.get_node(id) else {
            return (None, 0);
        };
        let history = self.node_history.get(&id);
        let born = history.and_then(|h| h.born).unwrap_or(1);
        if version < born {
            return (None, 0);
        }
        let Some(history) = history.filter(|_| version < node.version) else {
            return (self.node_property(id, key), 0);
        };
        let mut steps = 0usize;
        let mut overridden: Option<Option<PropertyValue>> = None;
        for entry in history.undo.iter().rev().take_while(|e| e.at() > version) {
            steps += 1;
            if let NodeUndo::Property { key: k, old, .. } = entry {
                if k == key {
                    overridden = Some(old.clone());
                }
            }
        }
        match overridden {
            Some(v) => (v, steps),
            None => (self.node_property(id, key), steps),
        }
    }

    /// Resolve **one** edge property `(id, key)` at MVCC `version` without
    /// cloning unrelated edge properties (`#2590`).
    ///
    /// Returns `(value_or_none_if_invisible_or_absent, undo_entries_walked)`.
    pub fn resolve_edge_property_at_version(
        &self,
        id: EdgeId,
        key: &str,
        version: u64,
    ) -> (Option<PropertyValue>, usize) {
        if !self.has_edge(id) {
            return (None, 0);
        }
        let history = self.edge_history.get(&id);
        let born = history.and_then(|h| h.born).unwrap_or(1);
        if version < born {
            return (None, 0);
        }
        let current_val = || self.edge_property(id, key);
        let Some(history) = history else {
            return (current_val(), 0);
        };
        let mut steps = 0usize;
        let mut overridden: Option<Option<PropertyValue>> = None;
        for entry in history.undo.iter().rev().take_while(|e| e.at() > version) {
            steps += 1;
            match entry {
                EdgeUndo::Property { key: k, old, .. } if k == key => {
                    overridden = Some(old.clone());
                }
                EdgeUndo::Map { old, .. } => {
                    overridden = Some(old.get(key).cloned());
                }
                _ => {}
            }
        }
        match overridden {
            Some(v) => (v, steps),
            None => (current_val(), steps),
        }
    }

    /// The current node. The arena holds only the current state; an earlier
    /// one is rebuilt by `get_node_at_version`.
    pub fn get_node(&self, id: NodeId) -> Option<&Node> {
        self.nodes.get(id.as_u64() as usize)?.last()
    }

    /// Get a mutable node by ID (always latest version)
    pub fn get_node_mut(&mut self, id: NodeId) -> Option<&mut Node> {
        // Handing out `&mut Node` is a write, whether or not the caller uses
        // it. Bumped here because there is no later point at which we learn
        // what was done with the reference. Over-invalidating costs a re-run;
        // under-invalidating returns a stale row (#1153).
        //
        // This cannot churn the epoch for read queries: `QueryExecutor` holds
        // `&GraphStore` and so cannot reach any `&mut self` method at all.
        self.bump_epoch();
        self.nodes.get_mut(id.as_u64() as usize).and_then(|v| v.last_mut())
    }

    /// Check if a node exists
    pub fn has_node(&self, id: NodeId) -> bool {
        self.get_node(id).is_some()
    }

    /// Get sorted frozen outgoing neighbors for a node (for LeapFrog joins).
    pub fn frozen_outgoing_neighbors(&self, idx: usize) -> Vec<(NodeId, EdgeId)> {
        self.frozen_outgoing.neighbors_collected(idx)
    }

    /// Get sorted frozen incoming neighbors for a node (for LeapFrog joins).
    pub fn frozen_incoming_neighbors(&self, idx: usize) -> Vec<(NodeId, EdgeId)> {
        self.frozen_incoming.neighbors_collected(idx)
    }

    /// Get write buffer outgoing neighbors for a node (may be unsorted for stub-loaded).
    pub fn get_outgoing_neighbor_slice(&self, node_id: NodeId) -> &[(NodeId, EdgeId)] {
        let idx = node_id.as_u64() as usize;
        self.outgoing.get(idx).map(|v| v.as_slice()).unwrap_or(&[])
    }

    /// Get write buffer incoming neighbors for a node.
    pub fn get_incoming_neighbor_slice(&self, node_id: NodeId) -> &[(NodeId, EdgeId)] {
        let idx = node_id.as_u64() as usize;
        self.incoming.get(idx).map(|v| v.as_slice()).unwrap_or(&[])
    }

    /// Create a lightweight node stub: label + identity only, no properties, no index events.
    /// Properties should be set via `set_column_property()` for two-phase bulk loading.
    pub fn create_node_stub(&mut self, label: impl Into<Label>) -> NodeId {
        self.invalidate_statistics_cache();
        let node_id_u64 = if let Some(id) = self.checkpoints.reuse(&mut self.free_node_ids) {
            id
        } else {
            let id = self.next_node_id;
            self.next_node_id += 1;
            id
        };
        let node_id = NodeId::new(node_id_u64);
        let idx = node_id_u64 as usize;

        let label = label.into();
        let mut node = Node::new_stub(node_id, label.clone());
        node.version = self.current_version;
        self.note_node_birth(node_id);

        self.label_index
            .entry(label.clone())
            .or_default()
            .insert(node_id);

        self.catalog.on_label_added(&label);

        if idx >= self.nodes.len() {
            self.nodes.resize(idx + 1, Vec::new());
        }

        // `Vec` grows 0 -> capacity 4 on first push, and `Node` is 128 bytes, so
        // the default path allocates 512 B per node for an MVCC version chain
        // that holds one entry in the overwhelming majority of cases -- 384 B
        // of it never used. Reserve exactly one; later versions grow normally
        // from there, which is the rare path (#491).
        {
            let versions = &mut self.nodes[idx];
            if versions.capacity() == 0 {
                versions.reserve_exact(1);
            }
            versions.push(node);
        }
        self.journal(crate::graph::event::Mutation::NodeUpserted(node_id));
        self.structure_log.node_added(node_id);
        node_id
    }

    /// Set a property directly in the columnar store, bypassing the Node's row HashMap.
    pub fn set_column_property(&mut self, node_id: NodeId, key: &str, value: PropertyValue) {
        self.bump_epoch();
        let idx = node_id.as_u64() as usize;
        // The copy is for the hierarchy index alone. Without one it was a
        // clone of every value written, a heap allocation per string, made
        // to be dropped unread -- once per property on every bulk load (#329).
        if self.hierarchy_index.is_empty() {
            self.node_columns.set_property(idx, key, value);
        } else {
            self.node_columns.set_property(idx, key, value.clone());
            self.update_hierarchies_for_property(node_id, key, &value);
        }
    }

    /// Intern an edge type string → u16 index. Returns existing index if already interned.
    pub fn intern_edge_type(&mut self, edge_type: &EdgeType) -> u16 {
        if let Some(&id) = self.edge_type_to_id.get(edge_type) {
            return id;
        }
        let id = self.edge_type_table.len() as u16;
        self.edge_type_table.push(edge_type.clone());
        self.edge_type_to_id.insert(edge_type.clone(), id);
        id
    }

    /// Pre-reserve capacity in `edge_type_ids` and `edge_endpoints` ahead of
    /// billion-edge bulk loads to avoid geometric `Vec` doubling spikes (#2525).
    pub fn reserve_edges(&mut self, total_edges: usize) {
        if total_edges > self.edge_type_ids.capacity() {
            self.edge_type_ids
                .reserve_exact(total_edges - self.edge_type_ids.len());
        }
        if total_edges > self.edge_endpoints.capacity() {
            self.edge_endpoints
                .reserve_exact(total_edges - self.edge_endpoints.len());
        }
    }

    /// Non-atomic epoch & data-change bump exploiting `&mut self` exclusive access (#2525).
    #[inline(always)]
    fn bump_epoch_mut(&mut self) {
        *self.epoch.get_mut() += 1;
        *self.data_changes.get_mut() += 1;
        self.bitemporal.invalidate_all();
    }

    /// Fast bulk stub-edge insertion using a pre-interned `type_id` from
    /// [`Self::intern_edge_type`] (#2525).
    ///
    /// Eliminates per-edge `EdgeType` allocation, `edge_type_to_id` hash lookup,
    /// and atomic `RwLock` / `AtomicU64` traffic by exploiting `&mut self`
    /// exclusive access (`get_mut()`), while preserving every cache-invalidation,
    /// admission-accounting, journal, and structure-log invariant of
    /// [`Self::create_edge_stub`].
    ///
    /// # Panics
    /// Panics if `type_id` was not previously returned by [`Self::intern_edge_type`]
    /// on this store.
    #[inline]
    pub fn create_edge_stub_fast(
        &mut self,
        source: NodeId,
        target: NodeId,
        type_id: u16,
    ) -> EdgeId {
        assert!(
            (type_id as usize) < self.edge_type_table.len(),
            "edge type_id {type_id} is out of range (interned types: {})",
            self.edge_type_table.len()
        );

        // Non-atomic epoch & cache invalidation via `&mut self` exclusive access.
        self.bump_epoch_mut();
        if let Ok(slot) = self.statistics_cache.get_mut() {
            *slot = None;
        } else {
            *self.statistics_cache.write().unwrap() = None;
        }
        if *self.type_adj_live.get_mut() {
            *self.type_adj_live.get_mut() = false;
            if let Ok(map) = self.type_adj.get_mut() {
                map.clear();
            } else {
                self.type_adj.write().unwrap().clear();
            }
        }
        if !self.hierarchy_index.is_empty() {
            let et = self.edge_type_table[type_id as usize].clone();
            self.invalidate_hierarchies_for_edge_type(&et);
        }

        let edge_id_u64 = if !self.free_edge_ids.is_empty() {
            if let Some(id) = self.checkpoints.reuse(&mut self.free_edge_ids) {
                id
            } else {
                let id = self.next_edge_id;
                self.next_edge_id += 1;
                id
            }
        } else {
            let id = self.next_edge_id;
            self.next_edge_id += 1;
            id
        };
        let edge_id = EdgeId::new(edge_id_u64);
        let idx = edge_id_u64 as usize;

        self.outgoing.push(source.as_u64() as usize, (target, edge_id));
        self.buffer_edge_count += 1;
        self.incoming.push(target.as_u64() as usize, (source, edge_id));

        if idx >= self.edge_type_ids.len() {
            self.edge_type_ids.resize(idx + 1, Self::EDGE_TYPE_UNSET);
        }
        self.edge_type_ids[idx] = type_id;

        if idx >= self.edge_endpoints.len() {
            self.edge_endpoints
                .resize(idx + 1, (NodeId::new(0), NodeId::new(0)));
        }
        self.edge_endpoints[idx] = (source, target);

        self.catalog.note_degrees_may_be_stale();
        self.note_edge_created(edge_id);
        if self.write_log.is_some() {
            self.journal(crate::graph::event::Mutation::EdgeUpserted(edge_id));
        }
        self.structure_log.edge_added(edge_id);
        edge_id
    }

    /// Get edge type for an edge — checks compact type array first, then full Edge store.
    /// Works for both stub-loaded and fully-loaded edges.
    /// Sentinel value for unset entries in edge_type_ids.
    /// Distinguishes "not set" from "type 0" so v1 full edges fall through to Edge arena.
    const EDGE_TYPE_UNSET: u16 = u16::MAX;

    /// `current_version` of a new store. Only the transaction API advances it.
    const FIRST_VERSION: u64 = 1;

    pub fn get_edge_type(&self, edge_id: EdgeId) -> Option<EdgeType> {
        let idx = edge_id.as_u64() as usize;
        if idx < self.edge_type_ids.len() {
            let type_id = self.edge_type_ids[idx];
            if type_id != Self::EDGE_TYPE_UNSET && (type_id as usize) < self.edge_type_table.len() {
                return Some(self.edge_type_table[type_id as usize].clone());
            }
        }
        None
    }

    /// Set a property on a node and update vector indices if necessary
    pub fn set_node_property(
        &mut self,
        tenant_id: &str,
        node_id: NodeId,
        key: impl Into<String>,
        value: impl Into<PropertyValue>,
    ) -> GraphResult<()> {
        let key_str = key.into();
        // Only a temporal key moves the node in its labels' indexes.
        let _bt = self.bitemporal.scoped_write(|| super::bitemporal::WriteScope {
            labels: if super::bitemporal::is_temporal_key(&key_str) { self.bitemporal_labels_of(node_id) } else { Vec::new() },
            ..Default::default()
        });
        self.invalidate_statistics_cache();
        let val = value.into();
        // Setting a property to null **removes** it. Cypher has no stored
        // null: `CREATE ({missing: null})` creates a node with no `missing`
        // key at all, so `keys(n)` and `properties(n)` must not report one.
        //
        // At the store rather than at each writer. The SET operator already
        // did this for itself, so `SET n.b = null` was right while
        // `CREATE ({b: null})` stored a `Null` and `'b' IN keys(n)` answered
        // true (#952) -- the engine disagreeing with itself across two paths
        // to the same state.
        if !property_is_storable(&val) {
            return Err(GraphError::ConstraintViolation(format!(
                "InvalidPropertyType: `{key_str}` cannot hold a map inside a list. \
                 A property is a scalar or a list of scalars. Use one property per map \
                 field instead, or store the map as a JSON string."
            )));
        }
        if matches!(val, PropertyValue::Null) {
            // Still checked for existence. The early return skipped the
            // `NodeNotFound` the non-null path raises, so setting a property
            // to null on a node that does not exist silently succeeded --
            // caught by `test_set_node_property`, which uses exactly that
            // case. A removal is still a write, and a write to nothing is
            // still an error.
            if self.get_node(node_id).is_none() {
                return Err(GraphError::NodeNotFound(node_id));
            }
            self.remove_node_property(node_id, &key_str);
            return Ok(());
        }
        let idx = node_id.as_u64() as usize;

        // Enforce unique constraints on the write path. The constraint registry, the
        // per-constraint index and `check_unique_constraint` all existed but nothing ever
        // called them, so `CREATE CONSTRAINT ... IS UNIQUE` was accepted, listed by
        // SHOW CONSTRAINTS, and enforced nothing -- a double load silently produced
        // duplicates. The `has_any_unique_constraints` guard keeps graphs without
        // constraints (every bulk load) off the per-label path entirely.
        let constrained_labels: Vec<Label> = if self.property_index.has_any_unique_constraints()
            && !val.is_null()
        {
            let labels: Vec<Label> = match self.get_node(node_id) {
                Some(node) => node.labels.iter().cloned().collect(),
                None => Vec::new(),
            };
            labels
                .into_iter()
                .filter(|l| self.property_index.has_unique_constraint(l, &key_str))
                .collect()
        } else {
            Vec::new()
        };
        for label in &constrained_labels {
            // Re-setting a property to the value this same node already holds is not a
            // violation; only another node holding it is.
            if let Some(holder) =
                self.property_index
                    .unique_constraint_holder(label, &key_str, &val)
            {
                if holder != node_id {
                    return Err(GraphError::ConstraintViolation(format!(
                        ":{}({}) already has value {:?} on node {}",
                        label.as_str(),
                        key_str,
                        val,
                        holder
                    )));
                }
            }
        }

        // The value this write replaces, read before the column is overwritten.
        // The column holds the current value and the row does not (#1188), so the
        // index learns what to drop, and history what to keep, from here.
        let last_write = self
            .get_node(node_id)
            .ok_or(GraphError::NodeNotFound(node_id))?
            .version;
        let old_val = self.node_property(node_id, &key_str);
        if self.undo_needed(node_id, last_write, |e| {
            matches!(e, NodeUndo::Property { key, .. } if *key == key_str)
        }) {
            let at = self.current_version;
            let old = old_val.clone();
            self.push_node_undo(node_id, NodeUndo::Property { at, key: key_str.clone(), old });
        }

        // Update columnar storage (always latest)
        self.node_columns.set_property(idx, &key_str, val.clone());
        self.update_hierarchies_for_property(node_id, &key_str, &val);

        // Scoped so the mutable borrow of `self.nodes` ends here; the indexing
        // below needs `&self` and the node's labels at the same time, which is
        // fine as two shared borrows but not while this one is live.
        {
            let current_version = self.current_version;
            let node = self
                .nodes
                .get_mut(idx)
                .and_then(|v| v.last_mut())
                .ok_or(GraphError::NodeNotFound(node_id))?;
            // In place. The history of this write is the undo entry above, not
            // a copy of the whole node pushed as a new version (#1200).
            node.version = current_version;
            node.updated_at = chrono::Utc::now().timestamp_millis();
            // No row copy: the column is the only one (#1188). A value put in
            // the row directly through `get_node_mut` is superseded by this
            // write, so it goes rather than shadowing the column in the map.
            node.remove_property(&key_str);
        }

        // Record the new value so subsequent writes can see it. Without this the
        // constraint index only ever holds what the backfill put there at CREATE
        // CONSTRAINT time, and nodes added afterwards would not conflict with each other.
        // The value it replaces goes, or the key stays taken by a node that no longer
        // holds it (#542).
        for label in &constrained_labels {
            if let Some(old) = old_val.as_ref().filter(|old| **old != val) {
                self.property_index
                    .constraint_remove(label, &key_str, old, node_id);
            }
            self.property_index
                .constraint_insert(label, &key_str, val.clone(), node_id);
        }

        // Index on this thread, subscriber or not -- the read-back indexes, at
        // least. The next operator of the same statement reads them:
        // `MERGE (n:N {id: row.id})` per CSV row looks for the node the row
        // before it wrote, so an index maintained on a channel is an index
        // that has not been written yet. Every row missed, every row created,
        // 500 rows made 1000 nodes, and nothing reported an error (#1467). The
        // unique-constraint index a few lines above was already maintained
        // here for exactly this reason; the plain index was not.
        //
        // Borrowed data, not a materialised event: the event exists only for
        // the subscriber, which builds nothing else from it.
        if let Some(labels) = self.nodes[idx].last().map(|n| &n.labels) {
            if self.index_sender.is_some() {
                self.apply_property_set_readback(node_id, labels, &key_str, old_val.as_ref(), &val);
            } else {
                // Nobody to hand the vector to; index everything here.
                self.apply_property_set(node_id, labels, &key_str, old_val.as_ref(), &val);
            }
        }
        // What is left for the subscriber is the HNSW insert, auto-embed and
        // the agent trigger -- see `apply_property_set_readback` for why those
        // three stay off the write path.
        if let Some(sender) = &self.index_sender {
            let _ = sender.send(crate::graph::event::IndexEvent::PropertySet {
                tenant_id: tenant_id.to_string(),
                id: node_id,
                labels: self.nodes[idx]
                    .last()
                    .map(|n| n.labels.iter().cloned().collect())
                    .unwrap_or_default(),
                key: key_str,
                old_value: old_val,
                new_value: val,
            });
        }

        self.journal(crate::graph::event::Mutation::NodeUpserted(node_id));
        Ok(())
    }

    /// Set a property on an edge, updating both columnar and row storage.
    ///
    /// MVCC contract: the first write to a key at a version later than the
    /// edge's creation records the value it replaces (`edge_history`), and
    /// `get_edge_at_version(eid, V)` undoes the entries newer than V. Later
    /// writes to the same key at the same version replace a value no earlier
    /// version saw, so they record nothing (#1200 step 5).
    pub fn set_edge_property(
        &mut self,
        edge_id: EdgeId,
        key: impl Into<String>,
        value: impl Into<PropertyValue>,
    ) -> GraphResult<()> {
        let key_str = key.into();
        let _bt = self.bitemporal.scoped_write(|| super::bitemporal::WriteScope {
            edge_types: if super::bitemporal::is_temporal_key(&key_str) { self.bitemporal_type_of(edge_id) } else { Vec::new() },
            ..Default::default()
        });
        let val = value.into();
        if !property_is_storable(&val) {
            return Err(GraphError::ConstraintViolation(format!(
                "InvalidPropertyType: `{key_str}` cannot hold a map inside a list. \
                 A property is a scalar or a list of scalars. Use one property per map \
                 field instead, or store the map as a JSON string."
            )));
        }
        // A write to an edge that does not exist is an error, for a value as
        // for Null. Only Null checked: any other value went into the column
        // and the row map under an id no edge holds, for the next edge to take
        // that id to read.
        if !self.has_edge(edge_id) {
            return Err(GraphError::EdgeNotFound(edge_id));
        }
        // Null removes, as on the node path above (#952).
        if matches!(val, PropertyValue::Null) {
            self.remove_edge_property(edge_id, &key_str);
            return Ok(());
        }
        // Column, row map, statistics cache and journal. This wrote the column
        // itself as well, and journalled the edge a second time.
        self.set_edge_property_sparse(edge_id, key_str, val);
        Ok(())
    }

    /// Delete a node and all its connected edges
    pub fn delete_node(
        &mut self,
        tenant_id: &str,
        id: NodeId
    ) -> GraphResult<Node> {
        // The node leaves its labels' indexes, and its edges their types'.
        let _bt = self.bitemporal.scoped_write(|| {
            let mut edge_types: Vec<EdgeType> = self
                .get_outgoing_edges(id)
                .into_iter()
                .chain(self.get_incoming_edges(id))
                .map(|e| e.edge_type)
                .collect();
            edge_types.sort();
            edge_types.dedup();
            super::bitemporal::WriteScope { labels: self.bitemporal_labels_of(id), edge_types }
        });
        self.invalidate_statistics_cache();
        let idx = id.as_u64() as usize;
        let latest_node = self.get_node(id).ok_or(GraphError::NodeNotFound(id))?.clone();
        if !self.hierarchy_index.is_empty() {
            self.hierarchy_index.node_deleted(id);
        }

        // A deletion is the one change the undo log cannot reconstruct, so an
        // open session transaction keeps the whole node to put back (#1200
        // step 6). Its relationships are captured by `delete_edge` below.
        //
        // As of the version before the transaction, not as it stands now: a
        // statement that wrote the node and then deleted it would otherwise be
        // restored with the value it wrote, since deleting drops the history
        // that would have undone it. `None` means the transaction created this
        // node, and rollback has nothing to put back.
        if let Some(version) = self.session_transaction_version() {
            if let Some(mut before) = self.get_node_at_version(id, version - 1) {
                let properties = std::mem::take(&mut before.properties);
                if let Some(txn) = &mut self.session_txn {
                    txn.deleted_nodes.push((before, properties));
                }
            }
        }

        // Create a tombstone version (we use a special property or metadata in a real system)
        // For now, we'll just not return it in get_node_at_version if we had a flag.
        // Let's add a `deleted` flag to Node/Edge for true MVCC.
        
        // While a checkpoint is pinned the node is kept whole, with the
        // version it was born at, so `rollback_to` can put it back and
        // `diff_since` can say what it was (#2093). Its history stays too: it
        // is what turns the node as it is now into the node at the checkpoint,
        // and no id is reused while a checkpoint is pinned, so no other node
        // can inherit it.
        let pinned = self.checkpoints.is_pinned();
        if pinned {
            let born = self.node_history.get(&id).and_then(|h| h.born);
            if let Some(whole) = self.node_materialized(id) {
                self.checkpoints.bury_node(self.current_version, born, whole);
            }
        }

        // Add to free list for reuse (In true MVCC, we only reuse after compaction/vacuum)
        // Not while a session transaction is open: its ROLLBACK puts this node
        // back under this id, so nothing else may take it first (#2488).
        match &mut self.session_txn {
            Some(txn) => txn.freed_node_ids.push(id.as_u64()),
            None => self.free_node_ids.push(id.as_u64()),
        }
        // The id is reused: a materialized feature must not answer for the
        // next node that takes it (ML-13).
        self.features.forget_node(id);
        self.forget_signals(SignalEntity::Node(id));
        // The history goes with the node. The id is reused, and the next node
        // to take it must not answer for this one's earlier states. A death
        // version is not recorded yet, so a snapshot loses a node deleted after
        // it (#1200).
        if !pinned {
            self.node_history.remove(&id);
        }

        // For this prototype, we'll keep the removal logic but wrap it in MVCC metadata if needed.
        // Actually, let's keep it simple: removal from the latest version effectively deletes it.
        // But to keep history, we should NOT remove from the Vec.
        
        // Remove from label indices and update catalog
        // A deleted node must leave the full-text index too. Without this the
        // index keeps its terms and a search returns a node that no longer
        // exists -- and the caller cannot tell that from a correct hit, which
        // is the whole failure mode a stale inverted index has. Not routed
        // through `on_property_removed` per label, because by the time a
        // reader asks, the labels are what is being torn down.
        self.fulltext.on_node_deleted(id);
        self.point_index.on_node_removed(None, id);
        // Same for the vector indexes, and more so: the id is reused, so the
        // old vector would answer for whichever node takes it next (#1968).
        self.vector_index.remove_node(id);

        for label in &latest_node.labels {
            if let Some(node_set) = self.label_index.get_mut(label) {
                node_set.remove(&id);
            }
            self.catalog.on_label_removed(label);
        }
        // Every property, wherever it is held: the row alone has been empty
        // since #1188, so the event a subscriber received carried none (#2000).
        let properties = self.node_properties_full(id);
        // Built only for a subscriber; nothing local reads it.
        let event = self.index_sender.as_ref().map(|_| crate::graph::event::IndexEvent::NodeDeleted {
            tenant_id: tenant_id.to_string(),
            id,
            labels: latest_node.labels.iter().cloned().collect(),
            properties: properties.clone(),
        });

        // Removed from the property index here, not on a channel: a delete the
        // index has not yet learned about hands the next lookup a node that is
        // gone (#1467, the mirror of the missing insert).
        //
        // Read with the column, not off the row: the row has been empty since
        // #1188, so the values were never removed at all, and a deleted node's
        // key stayed taken under its unique constraint (#542).
        for (key, value) in &properties {
            for label in &latest_node.labels {
                self.property_index.index_remove(label, key, value, id);
                self.property_index.constraint_remove(label, key, value, id);
            }
        }
        if let (Some(sender), Some(event)) = (&self.index_sender, event) {
            let _ = sender.send(event);
        }

        // Clear the columnar row. The id goes on the free list just above and will be
        // handed to the next create_node, which would otherwise inherit whatever this node
        // left in each column — deleted values reappearing on new nodes (#364).
        self.node_columns.clear_row(idx);

        // Remove from the versions (breaking historical reads for now, full MVCC is complex)
        // TODO: Implement proper tombstone versions
        let node = self.nodes[idx].pop().unwrap();

        // Remove all connected edges — collect from both frozen tier and write buffer
        let mut outgoing_edges: Vec<EdgeId> = self.frozen_outgoing.neighbors_collected(idx)
            .iter().map(|&(_, eid)| eid).collect();
        let buffered_out = self.outgoing.take(idx);
        self.buffer_edge_count -= buffered_out.len();
        outgoing_edges.extend(buffered_out.into_iter().map(|(_, eid)| eid));
        let mut incoming_edges: Vec<EdgeId> = self.frozen_incoming.neighbors_collected(idx)
            .iter().map(|&(_, eid)| eid).collect();
        incoming_edges.extend(
            self.incoming.take(idx).into_iter().map(|(_, eid)| eid)
        );

        // The node's labels came off above, before its edges come off here, so
        // the `on_edge_deleted` calls below see a node with no labels and
        // cannot find the triples their degrees were filed under. Said once,
        // here, rather than on every node deletion: a node with no edges leaves
        // no degree behind to go stale (#304).
        if !outgoing_edges.is_empty() || !incoming_edges.is_empty() {
            self.catalog.note_degrees_may_be_stale();
        }

        for edge_id in outgoing_edges.iter().chain(incoming_edges.iter()) {
            let _ = self.delete_edge(*edge_id);
        }

        self.journal(crate::graph::event::Mutation::NodeDeleted(id));
        self.structure_log.rewritten();
        Ok(node)
    }

    /// Add a label to an existing node AND update the label index
    ///
    /// This is the correct way to add labels to nodes after creation.
    /// Using `node.add_label()` directly will NOT update the label_index,
    /// making the node invisible to `get_nodes_by_label()` queries.
    /// Remove a label from a node, from the node and from `label_index`.
    ///
    /// The counterpart of `add_label_to_node`, and it has to update the index
    /// for the same reason: `MATCH (n:Label)` reads it, and so does expansion
    /// filtering since #592. A label removed from the node but left in the
    /// index makes the node findable by a label it no longer carries.
    ///
    /// Removing a label the node does not have is a no-op returning `false`,
    /// which is Cypher's behaviour and not an error.
    pub fn remove_label_from_node(
        &mut self,
        node_id: NodeId,
        label: &Label,
    ) -> GraphResult<bool> {
        let _bt = self.bitemporal.scoped_write(|| {
            super::bitemporal::WriteScope { labels: vec![label.clone()], ..Default::default() }
        });
        self.invalidate_statistics_cache();
        let idx = node_id.as_u64() as usize;

        let (had, last_write) = self
            .get_node(node_id)
            .map(|n| (n.labels.contains(label), n.version))
            .ok_or(GraphError::NodeNotFound(node_id))?;
        if had
            && self.undo_needed(node_id, last_write, |e| {
                matches!(e, NodeUndo::Label { label: l, .. } if l == label)
            })
        {
            let at = self.current_version;
            self.push_node_undo(node_id, NodeUndo::Label { at, label: label.clone(), had: true });
        }
        if had && !self.point_index.is_empty() {
            self.point_index.on_node_removed(Some(label.as_str()), node_id);
        }
        if had {
            self.vector_index.remove_from(label.as_str(), None, node_id);
        }
        let current_version = self.current_version;

        let node = self
            .nodes
            .get_mut(idx)
            .and_then(|v| v.last_mut())
            .ok_or(GraphError::NodeNotFound(node_id))?;
        let removed = node.remove_label(label);
        if !removed {
            return Ok(false);
        }
        node.version = current_version;

        // The node's values leave the label's property and constraint indexes
        // with it, or `MATCH (n:L {p: v})` keeps finding a node that is no
        // longer `:L`, and its key stays taken under `:L`'s unique constraint
        // (#1590). Read from the columns, where the values are (#1188).
        for (key, value) in &self.node_properties_full(node_id) {
            self.property_index.index_remove(label, key, value, node_id);
            self.property_index
                .constraint_remove(label, key, value, node_id);
        }

        // The planner's count for the label goes down with it (#1605).
        self.catalog.on_label_removed(label);
        // A degree was filed under the label this node had when its edges were
        // created. Taking the label away does not move the degree, so the maps
        // now answer for a triple the node is no longer in (#304). Only when
        // there is a degree to misfile.
        if self.has_any_incident_edge(node_id) {
            self.catalog.note_degrees_may_be_stale();
        }

        if let Some(members) = self.label_index.get_mut(label) {
            members.remove(&node_id);
            // An empty set is not the same as an absent one to the expansion
            // filter -- absent means "no node carries this", which is the
            // answer once the last member goes (#592).
            if members.is_empty() {
                self.label_index.remove(label);
            }
        }

        self.journal(crate::graph::event::Mutation::NodeUpserted(node_id));
        self.structure_log.rewritten();
        Ok(true)
    }

    pub fn add_label_to_node(
        &mut self,
        tenant_id: &str,
        node_id: NodeId,
        label: impl Into<Label>
    ) -> GraphResult<()> {
        let label = label.into();
        let _bt = self.bitemporal.scoped_write(|| {
            super::bitemporal::WriteScope { labels: vec![label.clone()], ..Default::default() }
        });
        self.add_label_to_node_inner(tenant_id, node_id, label, true)
    }

    /// `add_label_to_node`, with the unique-constraint check optional.
    ///
    /// Only a rollback passes `enforce_unique: false`: it puts back a label the
    /// transaction removed, and a node the same transaction created with the
    /// same key is still there until the rollback deletes it a step later.
    fn add_label_to_node_inner(
        &mut self,
        tenant_id: &str,
        node_id: NodeId,
        label: Label,
        enforce_unique: bool,
    ) -> GraphResult<()> {
        let idx = node_id.as_u64() as usize;
        let (had, last_write) = self
            .get_node(node_id)
            .map(|n| (n.labels.contains(&label), n.version))
            .ok_or(GraphError::NodeNotFound(node_id))?;

        // The node's values become indexable under the new label. Read from the
        // columns: the row copy has been empty since #1188, so reading it indexed
        // nothing, and a node that gained a label was missing from that label's
        // property index and unique constraints (#1590). A label the node already
        // carries has its entries already.
        let properties = if had {
            PropertyMap::new()
        } else {
            self.node_properties_full(node_id)
        };
        if !self.point_index.is_empty() {
            for (k, v) in &properties {
                self.point_index.on_property_set(label.as_str(), k, node_id, Some(v));
            }
        }
        let constrained: Vec<(&String, &PropertyValue)> =
            if self.property_index.has_any_unique_constraints() {
                properties
                    .iter()
                    .filter(|(k, v)| {
                        !v.is_null() && self.property_index.has_unique_constraint(&label, k)
                    })
                    .collect()
            } else {
                Vec::new()
            };
        // Refused before anything changes, so a refused label leaves the node,
        // its indexes and its history as they were.
        if enforce_unique {
            for (key, value) in &constrained {
                let other = self
                    .property_index
                    .unique_constraint_holders(&label, key, value)
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|&holder| holder != node_id)
                    .min();
                if let Some(holder) = other {
                    return Err(GraphError::ConstraintViolation(format!(
                        ":{}({}) already has value {:?} on node {}",
                        label.as_str(),
                        key,
                        value,
                        holder
                    )));
                }
            }
        }
        for (key, value) in &constrained {
            self.property_index
                .constraint_insert(&label, key, (*value).clone(), node_id);
        }

        self.invalidate_statistics_cache();

        if !had
            && self.undo_needed(
                node_id,
                last_write,
                |e| matches!(e, NodeUndo::Label { label: l, .. } if *l == label),
            )
        {
            let at = self.current_version;
            self.push_node_undo(
                node_id,
                NodeUndo::Label {
                    at,
                    label: label.clone(),
                    had: false,
                },
            );
        }
        let current_version = self.current_version;

        let node = self.nodes.get_mut(idx).and_then(|v| v.last_mut()).ok_or(GraphError::NodeNotFound(node_id))?;
        node.add_label(label.clone());
        if !had {
            node.version = current_version;
        }

        // Update the label index so queries can find this node by the new label
        self.label_index
            .entry(label.clone())
            .or_default()
            .insert(node_id);

        // Counted once per node: adding a label the node already has is not a
        // new member, and counting it again left the planner's cardinality for
        // the label too high (#1605).
        if !had {
            self.catalog.on_label_added(&label);
            // The node's existing edges stay filed under its old labels, so a
            // query on the new one would read a degree of zero from the maps
            // while the adjacency has the edges. A node with no edges yet --
            // which is what a loader that labels before connecting produces --
            // has nothing filed, so the maps stay usable (#304).
            if self.has_any_incident_edge(node_id) {
                self.catalog.note_degrees_may_be_stale();
            }
        }

        let event = crate::graph::event::IndexEvent::LabelAdded {
            tenant_id: tenant_id.to_string(),
            id: node_id,
            label: label.clone(),
            properties,
        };

        // A label makes the node's properties indexable under that label, and
        // the statement that added it may look the node up by it on the next
        // row, so the property index lands here rather than on the channel
        // (#1467). The vector index goes with the event.
        if self.index_sender.is_some() {
            if let crate::graph::event::IndexEvent::LabelAdded { properties, .. } = &event {
                for (key, value) in properties {
                    self.property_index.index_insert(&label, key, value.clone(), node_id);
                }
            }
        } else {
            self.handle_index_event(event.clone(), None);
        }
        if let Some(sender) = &self.index_sender {
            let _ = sender.send(event);
        }

        self.journal(crate::graph::event::Mutation::NodeUpserted(node_id));
        self.structure_log.rewritten();
        Ok(())
    }

    /// Create an edge between two nodes
    /// Create a lightweight edge stub: adjacency only, no Edge struct, no properties, no index events.
    /// Skips: Edge object allocation, edge_type_index, IndexEvent, PropertyMap, timestamp.
    /// For two-phase bulk loading where edge properties aren't needed.
    pub fn create_edge_stub(
        &mut self,
        source: NodeId,
        target: NodeId,
        edge_type: impl Into<EdgeType>,
    ) -> GraphResult<EdgeId> {
        let edge_type: EdgeType = edge_type.into();
        let _bt = self.bitemporal.scoped_write(|| super::bitemporal::WriteScope {
            edge_types: vec![edge_type.clone()],
            ..Default::default()
        });
        // Before the edge exists, not after it is persisted (#1483).
        self.admit_edge()?;
        self.invalidate_statistics_cache();
        let edge_id_u64 = if let Some(id) = self.checkpoints.reuse(&mut self.free_edge_ids) {
            id
        } else {
            let id = self.next_edge_id;
            self.next_edge_id += 1;
            id
        };
        let edge_id = EdgeId::new(edge_id_u64);
        let idx = edge_id_u64 as usize;
        self.invalidate_hierarchies_for_edge_type(&edge_type);

        // Unsorted append — O(1) per edge. Sorted at compact_adjacency().
        // Saves ~50% of edge phase time vs sorted insert (no binary search + shift).
        self.outgoing.push(source.as_u64() as usize, (target, edge_id));
        self.buffer_edge_count += 1;
        self.incoming.push(target.as_u64() as usize, (source, edge_id));

        // Compact edge type: 2 bytes per edge (DS-07c)
        let type_id = self.intern_edge_type(&edge_type);
        if idx >= self.edge_type_ids.len() {
            self.edge_type_ids.resize(idx + 1, Self::EDGE_TYPE_UNSET);
        }
        self.edge_type_ids[idx] = type_id;

        // DS-07c: Edge endpoints
        if idx >= self.edge_endpoints.len() {
            self.edge_endpoints.resize(idx + 1, (NodeId::new(0), NodeId::new(0)));
        }
        self.edge_endpoints[idx] = (source, target);

        // The catalog is skipped here along with the type index, so its degree
        // maps are short by this edge. `edges_counted` against `edge_count()`
        // already notices that, but say it outright: a reader that trusted the
        // maps on a stub-loaded graph would answer "no rows" for a node that
        // has plenty (#304). `finish_bulk_load` -> `rebuild_catalog` repairs it.
        self.catalog.note_degrees_may_be_stale();

        self.note_edge_created(edge_id);
        self.journal(crate::graph::event::Mutation::EdgeUpserted(edge_id));
        self.structure_log.edge_added(edge_id);
        Ok(edge_id)
    }

    pub fn create_edge(
        &mut self,
        source: NodeId,
        target: NodeId,
        edge_type: impl Into<EdgeType>,
    ) -> GraphResult<EdgeId> {
        let edge_type: EdgeType = edge_type.into();
        let _bt = self.bitemporal.scoped_write(|| super::bitemporal::WriteScope {
            edge_types: vec![edge_type.clone()],
            ..Default::default()
        });
        // Before the edge exists, not after it is persisted (#1483).
        self.admit_edge()?;
        self.invalidate_statistics_cache();
        // Validate nodes exist
        if !self.has_node(source) {
            return Err(GraphError::InvalidEdgeSource(source));
        }
        if !self.has_node(target) {
            return Err(GraphError::InvalidEdgeTarget(target));
        }

        let edge_id_u64 = if let Some(id) = self.checkpoints.reuse(&mut self.free_edge_ids) {
            id
        } else {
            let id = self.next_edge_id;
            self.next_edge_id += 1;
            id
        };
        let edge_id = EdgeId::new(edge_id_u64);
        let idx = edge_id_u64 as usize;

        // No `Edge` is built: endpoints, type id and properties each live in
        // their own array since DS-07c. One was built here anyway -- cloning
        // the type string and reading the clock -- and dropped unread (#491).

        // Update adjacency lists (sorted insert by target/source NodeId)
        self.outgoing.insert_sorted(source.as_u64() as usize, (target, edge_id));
        self.buffer_edge_count += 1;
        self.incoming.insert_sorted(target.as_u64() as usize, (source, edge_id));

        // DS-07c: Edge endpoints + compact type
        if idx >= self.edge_endpoints.len() {
            self.edge_endpoints.resize(idx + 1, (NodeId::new(0), NodeId::new(0)));
        }
        self.edge_endpoints[idx] = (source, target);
        let type_id = self.intern_edge_type(&edge_type);
        if idx >= self.edge_type_ids.len() {
            self.edge_type_ids.resize(idx + 1, Self::EDGE_TYPE_UNSET);
        }
        self.edge_type_ids[idx] = type_id;

        // Update edge type index. `get_mut` first so the common case -- a type
        // already seen, which after the first few edges is every case -- does
        // not clone the type string just to hand `entry()` a key it will throw
        // away (#491).
        match self.edge_type_index.get_mut(&edge_type) {
            Some(set) => {
                set.insert(edge_id);
            }
            None => {
                self.edge_type_index
                    .entry(edge_type.clone())
                    .or_default()
                    .insert(edge_id);
            }
        }

        // Update catalog triple stats
        // Borrow the label sets straight from the nodes rather than collecting
        // two `Vec<Label>` per edge. The collect existed only to end the borrow
        // on `self` before touching `self.catalog`; borrowing the two fields
        // disjointly does the same thing without cloning a `String` per label
        // on every single insert (#491).
        let version = self.current_version;
        let nodes = &self.nodes;
        let label_set = |id: NodeId| -> Option<&std::collections::HashSet<Label>> {
            nodes
                .get(id.as_u64() as usize)?
                .iter()
                .rev()
                .find(|n| n.version <= version)
                .map(|n| &n.labels)
        };
        static NO_LABELS: std::sync::OnceLock<std::collections::HashSet<Label>> =
            std::sync::OnceLock::new();
        let empty = NO_LABELS.get_or_init(std::collections::HashSet::new);
        let src_labels = label_set(source).unwrap_or(empty);
        let tgt_labels = label_set(target).unwrap_or(empty);
        self.catalog.on_edge_created(source, src_labels, &edge_type, target, tgt_labels);

        self.note_edge_created(edge_id);
        self.journal(crate::graph::event::Mutation::EdgeUpserted(edge_id));
        self.structure_log.edge_added(edge_id);
        self.update_hierarchies_for_edge_insert(&edge_type, source, target);
        Ok(edge_id)
    }

    /// Create an edge with properties
    pub fn create_edge_with_properties(
        &mut self,
        source: NodeId,
        target: NodeId,
        edge_type: impl Into<EdgeType>,
        properties: PropertyMap,
    ) -> GraphResult<EdgeId> {
        let edge_type: EdgeType = edge_type.into();
        let _bt = self.bitemporal.scoped_write(|| super::bitemporal::WriteScope {
            edge_types: vec![edge_type.clone()],
            ..Default::default()
        });
        // Before the edge exists, not after it is persisted (#1483).
        self.admit_edge()?;
        self.invalidate_statistics_cache();
        // Validate nodes exist
        if !self.has_node(source) {
            return Err(GraphError::InvalidEdgeSource(source));
        }
        if !self.has_node(target) {
            return Err(GraphError::InvalidEdgeTarget(target));
        }

        let edge_id_u64 = if let Some(id) = self.checkpoints.reuse(&mut self.free_edge_ids) {
            id
        } else {
            let id = self.next_edge_id;
            self.next_edge_id += 1;
            id
        };
        let edge_id = EdgeId::new(edge_id_u64);
        let idx = edge_id_u64 as usize;

        // Populate columnar storage
        for (key, value) in &properties {
            self.edge_columns.set_property(idx, key, value.clone());
        }

        // Update adjacency lists (sorted insert by target/source NodeId)
        self.outgoing.insert_sorted(source.as_u64() as usize, (target, edge_id));
        self.buffer_edge_count += 1;
        self.incoming.insert_sorted(target.as_u64() as usize, (source, edge_id));

        // DS-07c: Edge endpoints + compact type + sparse properties
        if idx >= self.edge_endpoints.len() {
            self.edge_endpoints.resize(idx + 1, (NodeId::new(0), NodeId::new(0)));
        }
        self.edge_endpoints[idx] = (source, target);
        let type_id = self.intern_edge_type(&edge_type);
        if idx >= self.edge_type_ids.len() {
            self.edge_type_ids.resize(idx + 1, Self::EDGE_TYPE_UNSET);
        }
        self.edge_type_ids[idx] = type_id;
        // No row copy: the columns above hold every value (#545, #1200 step 5).
        drop(properties);

        // Update edge type index. `get_mut` first so the common case -- a type
        // already seen, which after the first few edges is every case -- does
        // not clone the type string just to hand `entry()` a key it will throw
        // away (#491).
        match self.edge_type_index.get_mut(&edge_type) {
            Some(set) => {
                set.insert(edge_id);
            }
            None => {
                self.edge_type_index
                    .entry(edge_type.clone())
                    .or_default()
                    .insert(edge_id);
            }
        }

        // Update catalog triple stats
        // Borrow the label sets straight from the nodes rather than collecting
        // two `Vec<Label>` per edge. The collect existed only to end the borrow
        // on `self` before touching `self.catalog`; borrowing the two fields
        // disjointly does the same thing without cloning a `String` per label
        // on every single insert (#491).
        let version = self.current_version;
        let nodes = &self.nodes;
        let label_set = |id: NodeId| -> Option<&std::collections::HashSet<Label>> {
            nodes
                .get(id.as_u64() as usize)?
                .iter()
                .rev()
                .find(|n| n.version <= version)
                .map(|n| &n.labels)
        };
        static NO_LABELS: std::sync::OnceLock<std::collections::HashSet<Label>> =
            std::sync::OnceLock::new();
        let empty = NO_LABELS.get_or_init(std::collections::HashSet::new);
        let src_labels = label_set(source).unwrap_or(empty);
        let tgt_labels = label_set(target).unwrap_or(empty);
        self.catalog.on_edge_created(source, src_labels, &edge_type, target, tgt_labels);

        self.note_edge_created(edge_id);
        self.journal(crate::graph::event::Mutation::EdgeUpserted(edge_id));
        self.structure_log.edge_added(edge_id);
        self.update_hierarchies_for_edge_insert(&edge_type, source, target);
        Ok(edge_id)
    }

    /// Get an edge by ID at a specific version (MVCC)
    pub fn get_edge_at_version(&self, id: EdgeId, version: u64) -> Option<Edge> {
        let idx = id.as_u64() as usize;
        // Reconstruct from DS-07c fields
        let (source, target) = {
            if idx < self.edge_endpoints.len() {
                let (src, tgt) = self.edge_endpoints[idx];
                if src.as_u64() == 0 && tgt.as_u64() == 0 {
                    return None; // deleted or never created
                }
                (src, tgt)
            } else {
                return None;
            }
        };
        let edge_type = self.get_edge_type(id)?;

        // The live properties, with every recorded write newer than `version`
        // undone, newest first (#1200 step 5). A read at the current version
        // undoes nothing.
        let history = self.edge_history.get(&id);
        let born = history.and_then(|h| h.born).unwrap_or(Self::FIRST_VERSION);
        if version < born {
            return None; // the edge did not exist at this version
        }
        let mut properties = self.edge_properties_merged(id);
        let mut edge_version = born;
        if let Some(history) = history {
            for entry in history.undo.iter().rev().take_while(|e| e.at() > version) {
                match entry {
                    EdgeUndo::Property { key, old: Some(old), .. } => {
                        properties.insert(key.clone(), old.clone());
                    }
                    EdgeUndo::Property { key, old: None, .. } => {
                        properties.remove(key);
                    }
                    EdgeUndo::Map { old, .. } => properties = old.clone(),
                }
            }
            // The version of the state read: its newest write at or before `version`.
            edge_version = history
                .undo
                .iter()
                .rev()
                .map(EdgeUndo::at)
                .find(|&at| at <= version)
                .unwrap_or(0)
                .max(history.pruned_to)
                .max(born);
        }

        Some(Edge {
            id,
            version: edge_version,
            source,
            target,
            edge_type,
            properties,
            created_at: 0,
        })
    }

    /// Get an edge by ID (uses current version)
    pub fn get_edge(&self, id: EdgeId) -> Option<Edge> {
        self.get_edge_at_version(id, self.current_version)
    }

    /// Get a mutable reference to edge properties (for COW updates).
    /// Returns None if edge doesn't exist.
    ///
    /// Writes through this reach the row map only, and reads try
    /// `edge_columns` first: a value changed here while a column holds the
    /// same key is not seen. Set properties with `set_edge_property_sparse` or
    /// `set_edge_property`, and remove them with `remove_edge_property`.
    pub fn get_edge_properties_mut(&mut self, id: EdgeId) -> Option<&mut PropertyMap> {
        self.bump_epoch();
        let idx = id.as_u64() as usize;
        if idx >= self.edge_endpoints.len() { return None; }
        let (src, tgt) = self.edge_endpoints[idx];
        if src.as_u64() == 0 && tgt.as_u64() == 0 { return None; }
        self.log_edge_map(id);
        Some(self.edge_properties.entry(id).or_default())
    }

    /// Whether a write to `edge_id` at the current version must record what it
    /// replaces: only when an earlier version can still read the old state, so
    /// never for an edge created at this version, and never for a key already
    /// recorded at it (a `Map` entry records every key). A store whose version
    /// never advances records nothing (#1200 step 5).
    fn edge_undo_needed(&self, edge_id: EdgeId, key: Option<&str>) -> bool {
        let v = self.current_version;
        let history = self.edge_history.get(&edge_id);
        if history.and_then(|h| h.born).unwrap_or(Self::FIRST_VERSION) >= v {
            return false;
        }
        if !self.has_edge(edge_id) {
            return false;
        }
        !history.is_some_and(|h| {
            h.undo.iter().rev().take_while(|e| e.at() == v).any(|e| match (e, key) {
                (EdgeUndo::Map { .. }, _) => true,
                (EdgeUndo::Property { key: k, .. }, Some(key)) => k == key,
                (EdgeUndo::Property { .. }, None) => false,
            })
        })
    }

    /// Record the value a write to `key` is about to replace (#1200 step 5).
    /// Every setter calls this before it writes.
    fn log_edge_write(&mut self, edge_id: EdgeId, key: &str) {
        if self.bitemporal.is_recording() && super::bitemporal::is_temporal_key(key) {
            self.bitemporal.note_changed(edge_id, || super::bitemporal::edge_bounds(self, edge_id));
        }
        if !self.edge_undo_needed(edge_id, Some(key)) {
            return;
        }
        let at = self.current_version;
        self.checkpoints.touch_edge(at, edge_id);
        let old = self.edge_property(edge_id, key);
        let entry = EdgeUndo::Property { at, key: key.to_string(), old };
        self.edge_history.entry(edge_id).or_default().undo.push(entry);
    }

    /// Record the whole map before `get_edge_properties_mut` hands it out,
    /// since it does not say which key will change.
    fn log_edge_map(&mut self, edge_id: EdgeId) {
        if self.bitemporal.is_recording() {
            self.bitemporal.note_changed(edge_id, || super::bitemporal::edge_bounds(self, edge_id));
        }
        if !self.edge_undo_needed(edge_id, None) {
            return;
        }
        let at = self.current_version;
        self.checkpoints.touch_edge(at, edge_id);
        let old = self.edge_properties_merged(edge_id);
        self.edge_history.entry(edge_id).or_default().undo.push(EdgeUndo::Map { at, old });
    }

    /// An edge created after the first version did not exist at earlier ones.
    /// Also drops whatever history a reused id still carried.
    fn note_edge_created(&mut self, edge_id: EdgeId) {
        if self.bitemporal.is_recording() {
            self.bitemporal.note_created(edge_id);
        }
        self.admission_births.1 += 1;
        let current = self.current_version;
        self.checkpoints.touch_edge(current, edge_id);
        if current != Self::FIRST_VERSION {
            let born = Some(current);
            self.edge_history.insert(edge_id, EdgeHistory { born, ..EdgeHistory::default() });
        } else if !self.edge_history.is_empty() {
            self.edge_history.remove(&edge_id);
        }
    }

    /// Get a lightweight edge view reconstructed from DS-07c fields.
    /// Works for BOTH full edges and stubs (unlike get_edge() which returns None for stubs).
    pub fn get_edge_view(&self, edge_id: EdgeId) -> Option<EdgeView> {
        let (source, target) = self.get_edge_endpoints(edge_id)?;
        let edge_type = self.get_edge_type(edge_id)?;
        Some(EdgeView { id: edge_id, source, target, edge_type })
    }

    /// DS-07c: Get edge endpoints from compact storage
    pub fn get_edge_endpoints(&self, edge_id: EdgeId) -> Option<(NodeId, NodeId)> {
        let idx = edge_id.as_u64() as usize;
        if idx < self.edge_endpoints.len() {
            let (src, tgt) = self.edge_endpoints[idx];
            if src.as_u64() != 0 || tgt.as_u64() != 0 {
                return Some((src, tgt));
            }
        }
        None
    }

    /// DS-07c: Get sparse edge properties
    pub fn get_edge_properties(&self, edge_id: EdgeId) -> Option<&PropertyMap> {
        self.edge_properties.get(&edge_id)
    }

    /// DS-07c: Set a property on an edge via sparse map
    pub fn set_edge_property_sparse(&mut self, edge_id: EdgeId, key: impl Into<String>, value: impl Into<PropertyValue>) {
        let key = key.into();
        let _bt = self.bitemporal.scoped_write(|| super::bitemporal::WriteScope {
            edge_types: if super::bitemporal::is_temporal_key(&key) { self.bitemporal_type_of(edge_id) } else { Vec::new() },
            ..Default::default()
        });
        self.invalidate_statistics_cache();
        let value = value.into();
        // Null removes, as on the other two property setters (#952). This is
        // the one CREATE and MERGE use for relationships, so without it
        // `CREATE ()-[:R {p: null}]->()` stored a key Cypher says is not
        // there.
        if matches!(value, PropertyValue::Null) {
            self.remove_edge_property(edge_id, &key);
            return;
        }
        self.journal(crate::graph::event::Mutation::EdgeUpserted(edge_id));
        self.log_edge_write(edge_id, &key);
        // The column only. This is the setter CREATE, MERGE and SET use. It
        // once wrote the row map only, so reads fell back to a per-edge map
        // scattered across the heap (63% of a 2M-edge `WHERE r.p ... ORDER BY
        // r.p` scan); then it wrote both, which stored every value twice. The
        // column is now the only copy (#545, #1200 step 5). A value put in the
        // row through `get_edge_properties_mut` is superseded, so it goes.
        self.edge_columns.set_property(edge_id.as_u64() as usize, &key, value);
        if let Some(props) = self.edge_properties.get_mut(&edge_id) {
            props.remove(&key);
        }
    }

    /// Several properties of one relationship at once, into both stores.
    ///
    /// `set_edge_property_sparse` per property, but the statistics cache is
    /// invalidated and the mutation journalled once per edge rather than once
    /// per property. For bulk loaders, which used `get_edge_properties_mut`
    /// because the per-property setter was too slow and so wrote the row map
    /// only (#1127). A `Null` removes the key, as in the single setter.
    pub fn set_edge_properties_sparse<K, I>(&mut self, edge_id: EdgeId, props: I)
    where
        K: Into<String>,
        I: IntoIterator<Item = (K, PropertyValue)>,
    {
        let idx = edge_id.as_u64() as usize;
        let mut wrote = false;
        for (key, value) in props {
            let key = key.into();
            if matches!(value, PropertyValue::Null) {
                self.remove_edge_property(edge_id, &key);
                continue;
            }
            self.log_edge_write(edge_id, &key);
            // The column only, as in the single setter (#545).
            self.edge_columns.set_property(idx, &key, value);
            if let Some(row) = self.edge_properties.get_mut(&edge_id) {
                row.remove(&key);
            }
            wrote = true;
        }
        if wrote {
            self.invalidate_statistics_cache();
            self.journal(crate::graph::event::Mutation::EdgeUpserted(edge_id));
        }
    }

    /// Check if an edge exists
    pub fn has_edge(&self, id: EdgeId) -> bool {
        self.get_edge_endpoints(id).is_some()
    }

    /// Delete an edge
    pub fn delete_edge(&mut self, id: EdgeId) -> GraphResult<Edge> {
        let _bt = self.bitemporal.scoped_write(|| {
            super::bitemporal::WriteScope { edge_types: self.bitemporal_type_of(id), ..Default::default() }
        });
        self.invalidate_statistics_cache();
        let idx = id.as_u64() as usize;

        // Reconstruct edge from DS-07c before deletion
        let edge = self.get_edge(id).ok_or(GraphError::EdgeNotFound(id))?;
        // Kept whole while a session transaction is open, so ROLLBACK can put
        // it back under the same id, as of the version before the transaction
        // (#1200 step 6). `None` means the transaction created it.
        if let Some(version) = self.session_transaction_version() {
            if let Some(before) = self.get_edge_at_version(id, version - 1) {
                if let Some(txn) = &mut self.session_txn {
                    txn.deleted_edges.push(before);
                }
            }
        }
        // Kept whole while a checkpoint is pinned, as `delete_node` keeps a
        // node (#2093).
        let pinned = self.checkpoints.is_pinned();
        if pinned {
            let born = self.edge_history.get(&id).and_then(|h| h.born);
            self.checkpoints.bury_edge(self.current_version, born, edge.clone());
        }
        // Collect catalog info
        let src_labels: Vec<Label> = self.get_node(edge.source).map(|n| n.labels.iter().cloned().collect()).unwrap_or_default();
        let tgt_labels: Vec<Label> = self.get_node(edge.target).map(|n| n.labels.iter().cloned().collect()).unwrap_or_default();

        // Add to free list — but only if no frozen segment can be holding a
        // stale entry for this id. Reusing one that is frozen overwrites the
        // tombstone that hides it and resurrects a deleted edge.
        if id.as_u64() >= self.frozen_edge_watermark {
            // Held back while a session transaction is open, as for nodes.
            match &mut self.session_txn {
                Some(txn) => txn.freed_edge_ids.push(id.as_u64()),
                None => self.free_edge_ids.push(id.as_u64()),
            }
        } else {
            // Below the watermark every id is in a frozen segment: ids that
            // low are never handed out again until a merge releases them.
            self.frozen_dead_edges += 1;
        }
        // The id is reused; the next edge must not inherit this one's past.
        if self.bitemporal.has_history(id) {
            match &mut self.session_txn {
                Some(txn) => txn.deleted_beliefs.push(id),
                None => self.bitemporal.forget_edge(id),
            }
        }
        self.forget_signals(SignalEntity::Edge(id));

        // Remove from edge type index
        if let Some(edge_set) = self.edge_type_index.get_mut(&edge.edge_type) {
            edge_set.remove(&id);
        }

        // Remove from adjacency lists
        self.buffer_edge_count -= self.outgoing.remove_edge(edge.source.as_u64() as usize, id);
        self.incoming.remove_edge(edge.target.as_u64() as usize, id);

        // Clear DS-07c fields
        if idx < self.edge_endpoints.len() {
            self.edge_endpoints[idx] = (NodeId::new(0), NodeId::new(0));
        }
        if idx < self.edge_type_ids.len() {
            self.edge_type_ids[idx] = Self::EDGE_TYPE_UNSET;
        }
        self.edge_properties.remove(&id);
        // The columns too. The id goes onto `free_edge_ids`, reads try the
        // column first, and `delete_node` already clears its row; without this
        // the next relationship to take the id read the deleted one's values --
        // for a property it never had, and over one it was created with.
        self.edge_columns.clear_row(idx);
        // The id is reused; its next edge must not answer for this one's past.
        // Not while a checkpoint is pinned: no id is reused then, and the
        // history is what rebuilds the edge as it was (#2093).
        if !pinned {
            self.edge_history.remove(&id);
        }

        // Update catalog triple stats
        self.catalog.on_edge_deleted(edge.source, &src_labels, &edge.edge_type, edge.target, &tgt_labels);

        self.journal(crate::graph::event::Mutation::EdgeDeleted(id));
        self.structure_log.rewritten();
        self.update_hierarchies_for_edge_delete(&edge.edge_type, edge.source, edge.target);
        Ok(edge)
    }

    /// Get all outgoing edges from a node
    pub fn get_outgoing_edges(&self, node_id: NodeId) -> Vec<Edge> {
        let idx = node_id.as_u64() as usize;
        let mut result: Vec<Edge> = Vec::new();
        // Frozen tier (CSR)
        for &(_, eid) in &self.frozen_outgoing.neighbors_collected(idx) {
            if let Some(e) = self.get_edge(eid) { result.push(e); }
        }
        // Write buffer
        if let Some(entries) = self.outgoing.get(idx) {
            for &(_, eid) in entries {
                if let Some(e) = self.get_edge(eid) { result.push(e); }
            }
        }
        result
    }

    /// Get all incoming edges to a node
    pub fn get_incoming_edges(&self, node_id: NodeId) -> Vec<Edge> {
        let idx = node_id.as_u64() as usize;
        let mut result: Vec<Edge> = Vec::new();
        // Frozen tier
        for &(_, eid) in &self.frozen_incoming.neighbors_collected(idx) {
            if let Some(e) = self.get_edge(eid) { result.push(e); }
        }
        // Write buffer
        if let Some(entries) = self.incoming.get(idx) {
            for &(_, eid) in entries {
                if let Some(e) = self.get_edge(eid) { result.push(e); }
            }
        }
        result
    }

    /// Get outgoing edge targets as lightweight tuples.
    /// Returns (EdgeId, source NodeId, target NodeId, EdgeType) for each outgoing edge.
    /// Delegates to the DS-07c owned version.
    pub fn get_outgoing_edge_targets(&self, node_id: NodeId) -> Vec<(EdgeId, NodeId, NodeId, EdgeType)> {
        self.get_outgoing_edge_targets_owned(node_id)
    }

    /// Get outgoing edge targets with owned EdgeType — works for both full and stub edges.
    /// Uses compact edge_type_ids array (DS-07c) when Edge objects are not available.
    /// Every property a node has, from wherever it is stored.
    ///
    /// A graph built through the API writes both the columnar store and the
    /// row map on the `Node`; a graph restored from a `.sgsnap` writes only
    /// the columns, so its row maps are empty. `resolve_property` handles that
    /// by reading the column first and falling back to the row, and anything
    /// that reads `node.properties` directly gets nothing on an imported graph
    /// -- which is what #554 was.
    ///
    /// Columns win on a clash, matching `resolve_property`: the column holds
    /// the current value, the row can hold a superseded one.
    pub fn node_properties_merged(&self, node_id: NodeId) -> PropertyMap {
        let idx = node_id.as_u64() as usize;
        let mut merged: PropertyMap = PropertyMap::new();

        if let Some(node) = self.get_node(node_id) {
            for (key, value) in &node.properties {
                merged.insert(key.clone(), value.clone());
            }
        }
        for key in self.node_columns.get_property_keys(idx) {
            let value = self.node_columns.get_property(idx, &key);
            if !value.is_null() {
                merged.insert(key, value);
            }
        }
        merged
    }

    /// The interned id of an edge type, if the graph has ever seen one.
    ///
    /// `None` means no edge in the graph has this type, so a filter on it
    /// matches nothing — which is the right answer, not an error.
    pub fn edge_type_id(&self, edge_type: &EdgeType) -> Option<u16> {
        self.edge_type_to_id.get(edge_type).copied()
    }

    /// Visit each outgoing neighbour of `node`, without allocating.
    ///
    /// `type_ids` is `None` for "any type", or `Some(ids)` for the interned
    /// ids to accept. `Some(&[])` therefore matches **nothing** -- which is
    /// the right answer when a caller asked for an edge type the graph has
    /// never seen, and the reason this is an `Option` rather than a slice
    /// whose emptiness means "wildcard". Conflating the two makes
    /// `-[:NO_SUCH_TYPE*1..3]->` follow every edge in the graph.
    ///
    /// This exists because `get_outgoing_edge_targets_owned` — which the
    /// traversal operators used — allocates a `Vec` for the frozen tier, a
    /// second `Vec` for the result, and **clones an `EdgeType` string per
    /// edge**, only for the caller to compare that string against a filter and
    /// usually discard it.
    ///
    /// That is paid per *incident* edge, not per matching one, and the
    /// difference is the whole cost on a real graph: an LDBC `Person` has ~41
    /// `KNOWS` edges and ~900 other incident edges — inbound `HAS_CREATOR`
    /// from every post and comment they wrote, `LIKES`, `HAS_MEMBER`,
    /// `HAS_INTEREST`. Expanding `KNOWS*1..3` from one person enumerated
    /// roughly 9.3M edges to traverse 404K of them (#520).
    ///
    /// `incoming_degree_for_type` already took this approach and says so in its
    /// own doc comment; this generalises it.
    pub fn for_each_outgoing_neighbor(
        &self,
        node_id: NodeId,
        type_ids: Option<&[u16]>,
        mut visit: impl FnMut(NodeId, EdgeId),
    ) {
        let idx = node_id.as_u64() as usize;
        for seg in &self.frozen_outgoing.segments {
            for &(target, eid) in seg.neighbors(idx) {
                if self.edge_type_matches(eid, type_ids) {
                    visit(target, eid);
                }
            }
        }
        if let Some(entries) = self.outgoing.get(idx) {
            for &(target, eid) in entries {
                if self.edge_type_matches(eid, type_ids) {
                    visit(target, eid);
                }
            }
        }
    }

    /// Every edge from `source` to `target` accepted by `type_ids`, found by
    /// lookup rather than by walking `source`'s adjacency list.
    ///
    /// `type_ids` follows [`GraphStore::for_each_outgoing_neighbor`]: `None`
    /// is any type and `Some(&[])` is none. `visit` returns `true` to stop.
    ///
    /// This exists because an existence test between two *known* nodes should
    /// not cost the degree of either one. Walking one endpoint and discarding
    /// every neighbour but the other is how LDBC BI-11's anti-join came to
    /// cost a Tag's entire popularity: `(reply)-[:HAS_TAG]->(t)<-[:HAS_TAG]-
    /// (post)` arrives at `t` with `post` already bound, and at SF10 a popular
    /// tag carries millions of `HAS_TAG` edges, all but one of them discarded.
    ///
    /// Each frozen segment is searched on its own and the write buffer is
    /// scanned -- see `for_each_edge_between` for why neither may be treated
    /// as one sorted array (#1071).
    pub fn for_each_edge_between_typed(
        &self,
        source: NodeId,
        target: NodeId,
        type_ids: Option<&[u16]>,
        mut visit: impl FnMut(EdgeId) -> bool,
    ) {
        let idx = source.as_u64() as usize;
        for seg in &self.frozen_outgoing.segments {
            for &(_n, eid) in seg.neighbor_range(idx, target) {
                if self.edge_type_matches(eid, type_ids) && visit(eid) {
                    return;
                }
            }
        }
        if let Some(entries) = self.outgoing.get(idx) {
            for &(nid, eid) in entries {
                if nid == target && self.edge_type_matches(eid, type_ids) && visit(eid) {
                    return;
                }
            }
        }
    }

    /// Visit each incoming neighbour of `node`, without allocating.
    /// See [`GraphStore::for_each_outgoing_neighbor`].
    pub fn for_each_incoming_neighbor(
        &self,
        node_id: NodeId,
        type_ids: Option<&[u16]>,
        mut visit: impl FnMut(NodeId, EdgeId),
    ) {
        let idx = node_id.as_u64() as usize;
        for seg in &self.frozen_incoming.segments {
            for &(source, eid) in seg.neighbors(idx) {
                if self.edge_type_matches(eid, type_ids) {
                    visit(source, eid);
                }
            }
        }
        if let Some(entries) = self.incoming.get(idx) {
            for &(source, eid) in entries {
                if self.edge_type_matches(eid, type_ids) {
                    visit(source, eid);
                }
            }
        }
    }

    /// Compare an edge's interned type against a filter.
    ///
    /// `None` accepts every *typed* edge; `Some(ids)` accepts only those ids,
    /// so `Some(&[])` accepts nothing.
    ///
    /// An edge whose type is `EDGE_TYPE_UNSET` is rejected either way. Deleting
    /// an edge sets its slot to `UNSET`, and the owned-tuple accessors this
    /// replaced dropped such edges implicitly -- they resolved the type with
    /// `if let Some(et) = self.get_edge_type(eid)` and skipped the `None`.
    /// Keeping the exclusion explicit here preserves that, including for the
    /// wildcard case where a filter-based check would otherwise let a stale
    /// adjacency entry through.
    /// Public form of [`GraphStore::edge_type_matches`], for callers that need
    /// to ask whether a *particular* edge could be traversed by a type-filtered
    /// pattern segment.
    ///
    /// Used to decide whether relationship isomorphism can bite at all: an edge
    /// an earlier segment walked is only a candidate for re-traversal if this
    /// segment's type filter would accept it (#734).
    #[inline]
    pub fn edge_traversable_by(&self, edge_id: EdgeId, type_ids: Option<&[u16]>) -> bool {
        self.edge_type_matches(edge_id, type_ids)
    }

    #[inline]
    fn edge_type_matches(&self, edge_id: EdgeId, type_ids: Option<&[u16]>) -> bool {
        let id = self
            .edge_type_ids
            .get(edge_id.as_u64() as usize)
            .copied()
            .unwrap_or(Self::EDGE_TYPE_UNSET);
        if id == Self::EDGE_TYPE_UNSET {
            return false;
        }
        match type_ids {
            None => true,
            Some(ids) => ids.contains(&id),
        }
    }

    pub fn get_outgoing_edge_targets_owned(&self, node_id: NodeId) -> Vec<(EdgeId, NodeId, NodeId, EdgeType)> {
        let src_idx = node_id.as_u64() as usize;
        let mut result = Vec::new();
        // Frozen tier
        for &(target, eid) in &self.frozen_outgoing.neighbors_collected(src_idx) {
            if let Some(et) = self.get_edge_type(eid) {
                result.push((eid, node_id, target, et));
            }
        }
        // Write buffer
        if let Some(entries) = self.outgoing.get(src_idx) {
            for &(target, eid) in entries {
                if let Some(et) = self.get_edge_type(eid) {
                    result.push((eid, node_id, target, et));
                }
            }
        }
        result
    }

    /// Get incoming edge sources with owned EdgeType — works for both full and stub edges.
    pub fn get_incoming_edge_sources_owned(&self, node_id: NodeId) -> Vec<(EdgeId, NodeId, NodeId, EdgeType)> {
        let tgt_idx = node_id.as_u64() as usize;
        let mut result = Vec::new();
        // Frozen tier
        for &(source, eid) in &self.frozen_incoming.neighbors_collected(tgt_idx) {
            if let Some(et) = self.get_edge_type(eid) {
                result.push((eid, source, node_id, et));
            }
        }
        // Write buffer
        if let Some(entries) = self.incoming.get(tgt_idx) {
            for &(source, eid) in entries {
                if let Some(et) = self.get_edge_type(eid) {
                    result.push((eid, source, node_id, et));
                }
            }
        }
        result
    }

    /// Count incoming edges of `node_id` whose type matches `edge_type`,
    /// without allocating a Vec or cloning EdgeType.
    pub fn incoming_degree_for_type(&self, node_id: NodeId, edge_type: &EdgeType) -> usize {
        let type_id = match self.edge_type_to_id.get(edge_type) { Some(&id) => id, None => return 0 };
        let idx = node_id.as_u64() as usize;
        let mut count = 0usize;
        for seg in &self.frozen_incoming.segments {
            for &(_src, eid) in seg.neighbors(idx) {
                if self.edge_type_ids.get(eid.as_u64() as usize).copied().unwrap_or(Self::EDGE_TYPE_UNSET) == type_id {
                    count += 1;
                }
            }
        }
        if let Some(entries) = self.incoming.get(idx) {
            for &(_src, eid) in entries {
                if self.edge_type_ids.get(eid.as_u64() as usize).copied().unwrap_or(Self::EDGE_TYPE_UNSET) == type_id {
                    count += 1;
                }
            }
        }
        count
    }

    /// Outgoing-direction analogue.
    pub fn outgoing_degree_for_type(&self, node_id: NodeId, edge_type: &EdgeType) -> usize {
        let type_id = match self.edge_type_to_id.get(edge_type) { Some(&id) => id, None => return 0 };
        let idx = node_id.as_u64() as usize;
        let mut count = 0usize;
        for seg in &self.frozen_outgoing.segments {
            for &(_tgt, eid) in seg.neighbors(idx) {
                if self.edge_type_ids.get(eid.as_u64() as usize).copied().unwrap_or(Self::EDGE_TYPE_UNSET) == type_id {
                    count += 1;
                }
            }
        }
        if let Some(entries) = self.outgoing.get(idx) {
            for &(_tgt, eid) in entries {
                if self.edge_type_ids.get(eid.as_u64() as usize).copied().unwrap_or(Self::EDGE_TYPE_UNSET) == type_id {
                    count += 1;
                }
            }
        }
        count
    }

    /// Visit every incoming neighbor reachable through an edge of `edge_type`.
    pub fn for_each_incoming_neighbor_of_type<F: FnMut(NodeId)>(&self, node_id: NodeId, edge_type: &EdgeType, mut f: F) {
        let type_id = match self.edge_type_to_id.get(edge_type) { Some(&id) => id, None => return };
        let idx = node_id.as_u64() as usize;
        for seg in &self.frozen_incoming.segments {
            for &(src, eid) in seg.neighbors(idx) {
                if self.edge_type_ids.get(eid.as_u64() as usize).copied().unwrap_or(Self::EDGE_TYPE_UNSET) == type_id {
                    f(src);
                }
            }
        }
        if let Some(entries) = self.incoming.get(idx) {
            for &(src, eid) in entries {
                if self.edge_type_ids.get(eid.as_u64() as usize).copied().unwrap_or(Self::EDGE_TYPE_UNSET) == type_id {
                    f(src);
                }
            }
        }
    }

    /// Outgoing-direction analogue.
    pub fn for_each_outgoing_neighbor_of_type<F: FnMut(NodeId)>(&self, node_id: NodeId, edge_type: &EdgeType, mut f: F) {
        let type_id = match self.edge_type_to_id.get(edge_type) { Some(&id) => id, None => return };
        let idx = node_id.as_u64() as usize;
        for seg in &self.frozen_outgoing.segments {
            for &(tgt, eid) in seg.neighbors(idx) {
                if self.edge_type_ids.get(eid.as_u64() as usize).copied().unwrap_or(Self::EDGE_TYPE_UNSET) == type_id {
                    f(tgt);
                }
            }
        }
        if let Some(entries) = self.outgoing.get(idx) {
            for &(tgt, eid) in entries {
                if self.edge_type_ids.get(eid.as_u64() as usize).copied().unwrap_or(Self::EDGE_TYPE_UNSET) == type_id {
                    f(tgt);
                }
            }
        }
    }

    /// Get incoming edge sources as lightweight tuples (no Edge clone)
    /// Returns (EdgeId, source NodeId, target NodeId, &EdgeType) for each incoming edge
    /// Get incoming edge sources as owned tuples. Delegates to DS-07c owned version.
    pub fn get_incoming_edge_sources(&self, node_id: NodeId) -> Vec<(EdgeId, NodeId, NodeId, EdgeType)> {
        self.get_incoming_edge_sources_owned(node_id)
    }

    /// Does `eid`, reached as an adjacency entry from `source` towards
    /// `target`, satisfy the type filter?
    ///
    /// A stub edge has no `Edge` record, so its endpoints are implicit in the
    /// direction of the adjacency list that produced the entry and only the
    /// type can be re-checked.
    fn edge_between_matches(
        &self, eid: EdgeId, source: NodeId, target: NodeId, edge_type: Option<&EdgeType>,
    ) -> bool {
        match self.get_edge(eid) {
            Some(e) => {
                e.source == source
                    && e.target == target
                    && edge_type.is_none_or(|et| &e.edge_type == et)
            }
            None => match edge_type {
                Some(et) => self.get_edge_type(eid).is_some_and(|actual| &actual == et),
                None => true,
            },
        }
    }

    /// Every edge from `source` to `target`, without walking `source`'s
    /// adjacency list.
    ///
    /// Two things here are deliberate and were both wrong before (#1071):
    ///
    /// * Each frozen segment is searched **on its own**. The old code collected
    ///   every segment's entries into one Vec and binary-searched that. Each
    ///   part was sorted; their concatenation was not, so a store compacted
    ///   twice could report no edge where one existed.
    /// * The write buffer is **scanned**, not searched. It is appended to in
    ///   creation order and never sorted -- sorting happens on the way into a
    ///   frozen segment, which is exactly why the buffer it reads from need
    ///   not be. Binary-searching it found edges only when they happened to
    ///   have been created in ascending target order, which is what test
    ///   fixtures do and real workloads do not.
    ///
    /// Answering by lookup rather than by walking also makes an existence test
    /// between two known nodes independent of their degree, which is what
    /// LDBC BI-11 needs: its anti-join asks whether a specific Post carries a
    /// tag, and walking the *Tag* to find out costs the tag's whole
    /// popularity.
    fn for_each_edge_between(
        &self, source: NodeId, target: NodeId, edge_type: Option<&EdgeType>,
        mut visit: impl FnMut(EdgeId) -> bool,
    ) {
        let idx = source.as_u64() as usize;
        for seg in &self.frozen_outgoing.segments {
            for &(_nid, eid) in seg.neighbor_range(idx, target) {
                if self.edge_between_matches(eid, source, target, edge_type) && visit(eid) {
                    return;
                }
            }
        }
        if let Some(entries) = self.outgoing.get(idx) {
            for &(nid, eid) in entries {
                if nid == target
                    && self.edge_between_matches(eid, source, target, edge_type)
                    && visit(eid)
                {
                    return;
                }
            }
        }
    }

    /// Check if an edge exists between source and target, optionally filtered by edge type.
    /// Checks both frozen tier (CSR) and write buffer.
    /// Returns the first matching EdgeId, or None.
    pub fn edge_between(&self, source: NodeId, target: NodeId, edge_type: Option<&EdgeType>) -> Option<EdgeId> {
        let mut found = None;
        self.for_each_edge_between(source, target, edge_type, |eid| {
            found = Some(eid);
            true
        });
        found
    }

    /// Get all edges between source and target, optionally filtered by edge type.
    /// Merges results from frozen tier and write buffer.
    pub fn edges_between(&self, source: NodeId, target: NodeId, edge_type: Option<&EdgeType>) -> Vec<EdgeId> {
        let mut result = Vec::new();
        self.for_each_edge_between(source, target, edge_type, |eid| {
            result.push(eid);
            false
        });
        result
    }

    /// Get all nodes with a specific label
    /// Remove one property of a node from **both** stores.
    ///
    /// A node's properties live in the columnar store and in the per-node row
    /// map, and reads consult the column first. So removing from one alone
    /// leaves the value readable, which is what `REMOVE n.prop` was doing
    /// (#594). Anything that removes a property has to go through here.
    pub fn remove_node_property(&mut self, node_id: NodeId, key: &str) {
        let _bt = self.bitemporal.scoped_write(|| super::bitemporal::WriteScope {
            labels: if super::bitemporal::is_temporal_key(key) { self.bitemporal_labels_of(node_id) } else { Vec::new() },
            ..Default::default()
        });
        // A removed key frees its value under every unique constraint the node
        // is in, or the next node to take it is refused as a duplicate (#542).
        if self.property_index.has_any_unique_constraints() {
            if let (Some(old), Some(node)) =
                (self.node_property(node_id, key), self.get_node(node_id))
            {
                for label in &node.labels {
                    self.property_index
                        .constraint_remove(label, key, &old, node_id);
                }
            }
        }
        // A removal is a write, and history keeps what it removed (#1200).
        if let Some(last_write) = self.get_node(node_id).map(|n| n.version) {
            if self.undo_needed(node_id, last_write, |e| {
                matches!(e, NodeUndo::Property { key: k, .. } if k.as_str() == key)
            }) {
                if let Some(old) = self.node_property(node_id, key) {
                    let at = self.current_version;
                    self.push_node_undo(
                        node_id,
                        NodeUndo::Property { at, key: key.to_string(), old: Some(old) },
                    );
                }
            }
        }
        if !self.point_index.is_empty() {
            if let Some(node) = self.get_node(node_id) {
                for label in &node.labels {
                    self.point_index.on_property_set(label.as_str(), key, node_id, None);
                }
            }
        }
        // A removed vector leaves its index (#1968).
        if let Some(node) = self.get_node(node_id) {
            for label in &node.labels {
                self.vector_index.remove_from(label.as_str(), Some(key), node_id);
            }
        }
        self.node_columns.remove_property(node_id.as_u64() as usize, key);
        let current_version = self.current_version;
        if let Some(node) = self.get_node_mut(node_id) {
            node.remove_property(key);
            node.version = current_version;
        }
        self.journal(crate::graph::event::Mutation::NodeUpserted(node_id));
        self.invalidate_statistics_cache();
    }

    /// Remove one property of an edge from both stores. See
    /// `remove_node_property`.
    pub fn remove_edge_property(&mut self, edge_id: EdgeId, key: &str) {
        let _bt = self.bitemporal.scoped_write(|| super::bitemporal::WriteScope {
            edge_types: if super::bitemporal::is_temporal_key(key) { self.bitemporal_type_of(edge_id) } else { Vec::new() },
            ..Default::default()
        });
        // One key's history, not the whole map `get_edge_properties_mut` would
        // record for a caller that does not say which key it changes (#1200).
        self.bump_epoch();
        self.log_edge_write(edge_id, key);
        self.edge_columns.remove_property(edge_id.as_u64() as usize, key);
        if let Some(props) = self.edge_properties.get_mut(&edge_id) {
            props.remove(key);
        }
        self.journal(crate::graph::event::Mutation::EdgeUpserted(edge_id));
        self.invalidate_statistics_cache();
    }

    /// The set of nodes carrying a label, for membership tests.
    ///
    /// Exists so a caller testing many nodes against the same label resolves
    /// the set once and then probes by `NodeId`. The alternative --
    /// `get_node(id).has_label(label)` -- costs a `Vec` index, a version-chain
    /// walk, a 128-byte `Node`, and a `HashSet<Label>` probe that hashes a
    /// *string*, all per node tested. `ExpandOperator` was doing that once per
    /// edge visited, and it was 26.7% of a profiled LDBC IC9 run (#592).
    ///
    /// `None` means no node carries the label, which matches nothing --
    /// distinct from "no label required", and conflating the two makes
    /// `-[:R]->(x:NoSuchLabel)` match everything.
    ///
    /// The set is the label index's own Roaring bitmap, not a copy, so a
    /// membership test is a container lookup and a bit test with no hash, and
    /// it is never stale: there is no derived structure to rebuild after a
    /// label changes (#730, #2488). Iterates in ascending id.
    pub fn nodes_with_label(&self, label: &Label) -> Option<&NodeIdSet> {
        self.label_index.get(label)
    }

    /// Nodes carrying **every** label in `labels`, in ascending node id,
    /// optionally only the first `limit` (`None` = all).
    ///
    /// A bitmap intersection, smallest label first, so `MATCH (n:A:B)` costs
    /// the smaller label rather than a walk of each one into a `Vec` and a
    /// `HashSet` (#944, #2488). Any label no node carries makes the answer
    /// empty; an empty `labels` is empty too, not "every node" -- the caller
    /// handles the unlabelled scan, which is a different question.
    pub fn node_ids_with_all_labels(&self, labels: &[Label], limit: Option<usize>) -> Vec<NodeId> {
        if labels.is_empty() || limit == Some(0) {
            return Vec::new();
        }
        let Some(sets) = labels
            .iter()
            .map(|l| self.label_index.get(l))
            .collect::<Option<Vec<&NodeIdSet>>>()
        else {
            return Vec::new();
        };
        if let [only] = sets.as_slice() {
            return only.iter().take(limit.unwrap_or(usize::MAX)).collect();
        }
        if let Some(n) = limit {
            // With a limit, stop at the nth match instead of building the
            // whole intersection: walk the smallest set in ascending id and
            // probe the others.
            let mut sets = sets;
            sets.sort_by_key(|s| s.len());
            let (smallest, rest) = sets.split_first().expect("two or more labels");
            return smallest
                .iter()
                .filter(|id| rest.iter().all(|s| s.contains(id)))
                .take(n)
                .collect();
        }
        NodeIdSet::intersection_of(&sets).iter().collect()
    }

    /// Re-encode every label's bitmap in its smallest form.
    ///
    /// Roaring builds run containers only when asked, so a label loaded as a
    /// contiguous band of ids holds an 8 KB bitset per 65,536 ids until this
    /// runs, and a handful of intervals after. Membership and iteration are
    /// unchanged; later single-bit updates work on either form. Called after
    /// bulk loads -- snapshot import and recovery -- and safe to call any
    /// time.
    pub fn optimize_label_index(&mut self) {
        for set in self.label_index.values_mut() {
            set.optimize();
        }
    }

    /// Entries a single `(type, direction)` index may hold before it is
    /// declined.
    ///
    /// 4M entries is ~64 MB. Above that the index costs more than the walk it
    /// replaces: the point is a type that is *selective* against the degree of
    /// the nodes it hangs off, and a type holding a fifth of the graph's edges
    /// is not that. At SF10 `WORK_AT` (143k), `KNOWS` (1.9M) and
    /// `HAS_INTEREST` (1.5M) build; `LIKES` (28.7M) and `HAS_TAG` (38M) decline.
    const TYPE_ADJ_MAX_ENTRIES: usize = 4_000_000;

    /// Adjacency for one edge type and direction, building it if worthwhile.
    ///
    /// Returns `None` when the type is too large to index, and caches that
    /// decision. Built by walking the adjacency exactly as the typed walk
    /// does, so the two cannot disagree.
    pub fn type_adjacency(&self, type_id: u16, outgoing: bool) -> Option<std::sync::Arc<TypeAdjacency>> {
        if let Some(cached) = self.type_adj.read().unwrap().get(&(type_id, outgoing)) {
            return cached.clone();
        }

        // Fast build: iterate just this type's edges.
        //
        // The general build below walks every node's adjacency — one full pass,
        // ~176M edge visits at SF10, seconds. That is charged to whichever
        // query first crosses the row threshold, which in a server is a
        // multi-second stall on a user's first typed query. Iterating
        // `edge_type_index` instead touches only the type's own edges: 143k for
        // `WORK_AT` rather than 176M.
        //
        // Only sound when that index is complete. `create_edge_stub` (the
        // bulk-load path) deliberately skips it and `rebuild_edge_type_index`
        // repairs it afterwards, so a graph mid-load would silently produce a
        // *short* index — which is a wrong answer, not a slow one. The totals
        // are compared to decide, and the walk stands whenever they disagree.
        // When `edge_type_index` is complete it also answers, in O(1), whether
        // this type is worth indexing at all — and a *cheap decline* matters as
        // much as a cheap build. Falling through to the walk below for a type
        // that will be rejected anyway costs a partial adjacency pass, and for
        // a type whose owners sit late in node-id order (`HAS_TAG` hangs off
        // Comments, the last 21.8M ids at SF10) that partial pass is most of
        // the graph. Measured: 9.4 s across an LDBC suite, spent entirely on
        // types that were then declined.
        if self.edge_type_index_is_complete() {
            let too_big = self
                .edge_type_table
                .get(type_id as usize)
                .and_then(|name| self.edge_type_index.get(name))
                .map(|ids| ids.len() > Self::TYPE_ADJ_MAX_ENTRIES)
                .unwrap_or(false);
            if too_big {
                self.type_adj
                    .write()
                    .unwrap()
                    .insert((type_id, outgoing), None);
                self.type_adj_live
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                return None;
            }
            if let Some(built) = self.type_adjacency_from_type_index(type_id, outgoing) {
                self.type_adj
                    .write()
                    .unwrap()
                    .insert((type_id, outgoing), Some(built.clone()));
                self.type_adj_live
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                return Some(built);
            }
        }

        let filter = [type_id];
        let node_capacity = self
            .frozen_outgoing
            .node_capacity()
            .max(self.frozen_incoming.node_capacity())
            .max(self.outgoing.span())
            .max(self.incoming.span());

        let mut index: HashMap<NodeId, (u32, u32)> = HashMap::new();
        let mut entries: Vec<(NodeId, EdgeId)> = Vec::new();
        let mut over_cap = false;

        for idx in 0..node_capacity {
            let node = NodeId::new(idx as u64);
            let start = entries.len();
            if outgoing {
                self.for_each_outgoing_neighbor(node, Some(&filter), |t, e| entries.push((t, e)));
            } else {
                self.for_each_incoming_neighbor(node, Some(&filter), |t, e| entries.push((t, e)));
            }
            let len = entries.len() - start;
            if len > 0 {
                // Sorted per node, by target and then edge id. See the
                // `TypeAdjacency` doc comment: the order is now part of what
                // this structure promises, because an intersection needs it.
                //
                // By `(target, edge)` rather than by target alone, so parallel
                // edges between the same pair come out in a fixed order
                // instead of whichever the walk happened to produce. A
                // structure that is sorted except where it ties is one whose
                // ties are a source of run-to-run difference nobody looks at.
                entries[start..].sort_unstable_by_key(|&(t, e)| (t.as_u64(), e.as_u64()));
                index.insert(node, (start as u32, len as u32));
            }
            if entries.len() > Self::TYPE_ADJ_MAX_ENTRIES {
                over_cap = true;
                break;
            }
        }

        let built = if over_cap {
            None
        } else {
            Some(std::sync::Arc::new(TypeAdjacency { index, entries }))
        };
        self.type_adj
            .write()
            .unwrap()
            .insert((type_id, outgoing), built.clone());
        self.type_adj_live
            .store(true, std::sync::atomic::Ordering::Relaxed);
        built
    }

    /// The index for `(type_id, outgoing)` if one is already built, without
    /// building it. `None` when none is built or the type was declined.
    ///
    /// For a caller whose own work is too small to justify a build but that
    /// should not walk every edge when an earlier query already paid for one:
    /// a variable-length expand from a single anchor visits a few dozen nodes
    /// (#1197).
    pub fn type_adjacency_if_built(&self, type_id: u16, outgoing: bool) -> Option<std::sync::Arc<TypeAdjacency>> {
        self.type_adj.read().unwrap().get(&(type_id, outgoing)).cloned().flatten()
    }

    /// Whether `edge_type_index` accounts for every edge in the adjacency.
    ///
    /// `create_edge_stub` (the bulk-load path) deliberately skips that index
    /// and `rebuild_edge_type_index` repairs it afterwards, so mid-load it is
    /// **short** — and a type index built from a short set is a wrong answer
    /// rather than a slow one.
    ///
    /// The type index is not the only structure derived from that set:
    /// `compute_statistics` fills `edge_type_counts` the same way, so a short
    /// index makes an edge-type *count* low. That read is guarded by
    /// [`GraphStatistics::edge_type_counts_are_complete`], which asks the same
    /// question of a statistics snapshot rather than of the live store.
    fn edge_type_index_is_complete(&self) -> bool {
        let indexed: usize = self.edge_type_index.values().map(|s| s.len()).sum();
        indexed == self.edge_count()
    }

    /// Live edge counts per type, read from the adjacency rather than from
    /// `edge_type_index`.
    ///
    /// The authoritative answer, and the fallback for a graph whose edge-type
    /// index is incomplete. One pass over every node's outgoing adjacency, so
    /// each edge is counted exactly once — the same set a full
    /// `Expand` + `Aggregate` would visit, with the same tombstone rule
    /// (`edge_type_matches` rejects `EDGE_TYPE_UNSET`).
    ///
    /// O(edges). Only worth calling when the index cannot be trusted; when it
    /// can, `statistics().edge_type_counts` is already O(1).
    pub(crate) fn edge_type_counts_by_scan(&self) -> HashMap<EdgeType, usize> {
        let mut per_id = vec![0usize; self.edge_type_table.len()];
        let node_capacity = self
            .frozen_outgoing
            .node_capacity()
            .max(self.outgoing.span());
        for idx in 0..node_capacity {
            let node = NodeId::new(idx as u64);
            self.for_each_outgoing_neighbor(node, None, |_, eid| {
                let tid = self
                    .edge_type_ids
                    .get(eid.as_u64() as usize)
                    .copied()
                    .unwrap_or(Self::EDGE_TYPE_UNSET);
                // `for_each_outgoing_neighbor` already dropped `UNSET`, but a
                // type id past the end of the table would panic the index
                // below, so it is checked rather than assumed.
                if let Some(slot) = per_id.get_mut(tid as usize) {
                    *slot += 1;
                }
            });
        }
        per_id
            .into_iter()
            .enumerate()
            .filter(|&(_, n)| n > 0)
            .map(|(tid, n)| (self.edge_type_table[tid].clone(), n))
            .collect()
    }

    /// Build a type index from `edge_type_index`, or `None` if that cannot be
    /// trusted or the type is too large.
    ///
    /// Endpoints come from `edge_endpoints` and liveness from `edge_type_ids`,
    /// which is the same tombstone rule `edge_type_matches` applies — so an
    /// index built this way holds exactly what the walk would visit.
    fn type_adjacency_from_type_index(
        &self,
        type_id: u16,
        outgoing: bool,
    ) -> Option<std::sync::Arc<TypeAdjacency>> {
        if !self.edge_type_index_is_complete() {
            return None;
        }
        let name = self.edge_type_table.get(type_id as usize)?;
        let ids = self.edge_type_index.get(name)?;
        if ids.len() > Self::TYPE_ADJ_MAX_ENTRIES {
            return None;
        }

        let mut rows: Vec<(NodeId, NodeId, EdgeId)> = Vec::with_capacity(ids.len());
        for &eid in ids {
            let idx = eid.as_u64() as usize;
            if self.edge_type_ids.get(idx).copied().unwrap_or(Self::EDGE_TYPE_UNSET) != type_id {
                continue; // deleted, or retyped: the walk would not see it either
            }
            let (src, tgt) = *self.edge_endpoints.get(idx)?;
            if outgoing {
                rows.push((src, tgt, eid));
            } else {
                rows.push((tgt, src, eid));
            }
        }
        // By owner **and then target and edge**, so each owner's block comes
        // out sorted rather than merely contiguous. Grouping alone was enough
        // while `neighbors` promised nothing about order; it no longer is.
        rows.sort_unstable_by_key(|&(owner, t, e)| (owner.as_u64(), t.as_u64(), e.as_u64()));

        let mut index: HashMap<NodeId, (u32, u32)> = HashMap::new();
        let mut entries: Vec<(NodeId, EdgeId)> = Vec::with_capacity(rows.len());
        let mut i = 0;
        while i < rows.len() {
            let owner = rows[i].0;
            let start = entries.len() as u32;
            while i < rows.len() && rows[i].0 == owner {
                entries.push((rows[i].1, rows[i].2));
                i += 1;
            }
            index.insert(owner, (start, entries.len() as u32 - start));
        }
        Some(std::sync::Arc::new(TypeAdjacency { index, entries }))
    }

    /// Drop every derived type index.
    ///
    /// Called wherever adjacency or edge types change. Wholesale, for the same
    /// reason the derived label bitsets were before #2488 (#730): an index
    /// that can disagree with the thing it derives from is #491's shape, and a
    /// stale one here would silently drop or invent edges.
    fn invalidate_type_adj(&self) {
        if self
            .type_adj_live
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            self.type_adj.write().unwrap().clear();
        }
    }

    /// Whether any type index is currently held. Test-only observability: a
    /// cache whose invalidation cannot be seen is a cache whose invalidation
    /// cannot be tested.
    #[doc(hidden)]
    pub fn type_adjacency_cached(&self) -> usize {
        self.type_adj.read().unwrap().len()
    }

    /// Every node carrying `label`, **in ascending node id**.
    ///
    /// Read off the label's Roaring bitmap, which iterates in ascending id.
    /// It used to read a `HashSet<NodeId>`, and `std`'s default hasher is
    /// keyed per `HashSet` instance, so the hash set iterated in a different
    /// order on every store — measured: twelve stores built from identical
    /// data gave **twelve different orders**, while `all_nodes()` (a flattened
    /// `Vec`) gave one (#1448).
    ///
    /// That is the same defect `node_ids_by_label` was given an ordering
    /// guarantee for in #1364, and this sibling did not inherit it. Downstream,
    /// `samyama-sdk`'s PCA built its feature matrix by position in this vector,
    /// so the same data produced a different row order per process, and the
    /// graph-sample handler strided across it, so the same graph sampled twice
    /// returned different nodes.
    ///
    /// The order comes from the structure, not from a `sort_unstable` at the
    /// end: sorting the hash-set result cost 11.4 ms on a 1M-node label against
    /// a 13.3 ms scan (#1448).
    pub fn get_nodes_by_label(&self, label: &Label) -> Vec<&Node> {
        let Some(set) = self.label_index.get(label) else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(set.len());
        for id in set.iter() {
            if let Some(node) = self.get_node(id) {
                out.push(node);
            }
        }
        out
    }

    /// Get NodeIds for a label without resolving each `&Node`. Optionally takes
    /// only the first `limit` ids (`None` = all).
    ///
    /// **Ascending node id, with or without a limit.** `NodeScanOperator` sorts
    /// the unlimited result anyway, so a limited scan returning an arbitrary
    /// subset made `LIMIT k` a different k from the first k of the same query
    /// without it — and `SKIP`/`LIMIT` paging without `ORDER BY` could skip a
    /// row or return one twice, because page 2 came from a different ordering
    /// than page 1 (#1364). Cypher promises no order without `ORDER BY`, so
    /// that was legal and still wrong to ship: a query ported from an engine
    /// with a stable scan starts dropping rows here with nothing looking amiss.
    ///
    /// The limited path reads the label's **bitmap**, not a sort of a hash
    /// set. Members iterate in ascending id, so the scan stops at the `n`th
    /// one and never touches the rest of the label — which is the whole point
    /// of the pushdown, and what sorting the full set would have thrown away.
    pub fn node_ids_by_label(&self, label: &Label, limit: Option<usize>) -> Vec<NodeId> {
        let Some(set) = self.label_index.get(label) else {
            return Vec::new();
        };
        if limit == Some(0) {
            return Vec::new();
        }
        // Both paths walk the bitmap in ascending id (#1507). The unlimited
        // one once returned hash-set order while the doc above promised
        // ascending ids "with or without a limit"; the guarantee now comes
        // from the structure, and a limited walk stops at the `n`th member
        // without touching the rest of the label.
        set.iter().take(limit.unwrap_or(usize::MAX)).collect()
    }

    /// Get all edges of a specific type, in ascending edge id.
    ///
    /// The order is part of the contract (#1509). `edge_type_index` is a
    /// `HashMap<EdgeType, HashSet<EdgeId>>` and `std`'s hasher is keyed per
    /// `HashSet` instance, so collecting straight from the set gave a different
    /// order on every store and in every process — the same class as #1448 on
    /// the node side. The node side reads the label bitset, which is ascending
    /// by construction; there is no such bitset per edge type, so this sorts.
    ///
    /// No wrong answer came out of it: the two order-sensitive consumers,
    /// `type_adjacency_from_type_index` and `Poset::from_edges`, each sort for
    /// themselves. What was missing was the guarantee for every other caller —
    /// the HTTP handler and three sites in the executor walk this vector
    /// directly, so before this their row order was unpinnable.
    /// # Why this asks `edge_type_index_is_complete` first
    ///
    /// It read `edge_type_index` unconditionally, with no guard and no
    /// fallback, so a graph whose index was short came back **short** — and
    /// for a bulk load that had put every edge in through `create_edge_stub`
    /// and not yet rebuilt the index, short means empty. The index's two other
    /// readers both ask the completeness question (#1806); this one did not,
    /// and it is the one the HTTP handler and three executor sites walk
    /// directly as an answer rather than as an estimate.
    ///
    /// Nothing observed it before #1807 only because `import_tenant` always
    /// rebuilt the index before returning, so no caller held the store in that
    /// state. Deferring the rebuild across a sequence of imports creates
    /// exactly that window, which is why the guard goes in with it.
    pub fn get_edges_by_type(&self, edge_type: &EdgeType) -> Vec<Edge> {
        let mut ids: Vec<EdgeId> = if self.edge_type_index_is_complete() {
            let Some(edge_ids) = self.edge_type_index.get(edge_type) else {
                return Vec::new();
            };
            edge_ids.iter().copied().collect()
        } else {
            self.edge_ids_of_type_by_scan(edge_type)
        };
        ids.sort_unstable_by_key(|id| id.as_u64());
        ids.into_iter().filter_map(|id| self.get_edge(id)).collect()
    }

    /// The `limit` lowest edge ids of `edge_type`, without copying the type.
    ///
    /// For schema sampling, which runs once per SQL statement: `get_edges_by_type`
    /// clones and sorts every edge of the type to hand back the first few. A small
    /// type is read from its index; a large one by walking ids upward and stopping
    /// at the `limit`th hit.
    pub(crate) fn sample_edge_ids_by_type(&self, edge_type: &EdgeType, limit: usize) -> Vec<EdgeId> {
        const SMALL: usize = 4096;
        let indexed = self.edge_type_index.get(edge_type).filter(|ids| ids.len() <= SMALL);
        if let Some(ids) = indexed.filter(|_| self.edge_type_index_is_complete()) {
            let mut ids: Vec<EdgeId> = ids.iter().copied().collect();
            ids.sort_unstable_by_key(|id| id.as_u64());
            ids.truncate(limit);
            return ids;
        }
        let Some(wanted) = self.edge_type_id(edge_type) else {
            return Vec::new();
        };
        (0..self.edge_type_ids.len())
            .filter(|&idx| self.edge_type_ids[idx] == wanted)
            .map(|idx| EdgeId::new(idx as u64))
            .filter(|&id| self.has_edge(id))
            .take(limit)
            .collect()
    }

    /// The ids of every live edge of `edge_type`, ascending, without
    /// materialising the edges: [`Self::get_edges_by_type`] for a caller that
    /// reads a few properties per edge (#2131).
    pub fn edge_ids_by_type(&self, edge_type: &EdgeType) -> Vec<EdgeId> {
        let mut ids: Vec<EdgeId> = if self.edge_type_index_is_complete() {
            match self.edge_type_index.get(edge_type) {
                Some(edge_ids) => edge_ids.iter().copied().collect(),
                None => return Vec::new(),
            }
        } else {
            self.edge_ids_of_type_by_scan(edge_type)
        };
        ids.sort_unstable_by_key(|id| id.as_u64());
        ids
    }

    /// Every live edge id of `edge_type`, read from `edge_type_ids` rather than
    /// from `edge_type_index`.
    ///
    /// The authoritative answer and the fallback for a short index. Applies the
    /// same three rules `rebuild_edge_type_index` does — an unset type is a
    /// tombstone, a zeroed endpoint pair is a freed id, and a type id past the
    /// end of the table is not a type — so the set is exactly what a rebuild
    /// would have filed under this type. O(next_edge_id).
    fn edge_ids_of_type_by_scan(&self, edge_type: &EdgeType) -> Vec<EdgeId> {
        let Some(wanted) = self
            .edge_type_table
            .iter()
            .position(|t| t == edge_type)
            .and_then(|i| u16::try_from(i).ok())
        else {
            return Vec::new();
        };
        if wanted == Self::EDGE_TYPE_UNSET {
            return Vec::new();
        }
        let mut out = Vec::new();
        for idx in 0..self.edge_type_ids.len() {
            if self.edge_type_ids[idx] != wanted {
                continue;
            }
            match self.edge_endpoints.get(idx) {
                Some(&(src, tgt)) if src.as_u64() == 0 && tgt.as_u64() == 0 => continue,
                Some(_) => {}
                None => continue,
            }
            out.push(EdgeId::new(idx as u64));
        }
        out
    }

    /// Get total number of nodes
    pub fn node_count(&self) -> usize {
        self.nodes.iter().flatten().count()
    }

    /// Get total number of edges
    ///
    /// Live edges only. A relationship deleted after `compact_adjacency` keeps
    /// its entry in the frozen segment, behind its tombstone, until a merge;
    /// counting entries reported it as present, so `edges` in the HTTP stats and
    /// the type-index completeness check both saw one relationship per such
    /// delete that the graph did not have (#1096). `frozen_dead_edges` counts
    /// exactly those entries.
    pub fn edge_count(&self) -> usize {
        let frozen = self.frozen_outgoing.edge_count() - self.frozen_dead_edges;
        // The sum this replaced, kept as the check on the counter: every unit
        // test that counts edges also proves the two agree. `cfg(test)` rather
        // than `debug_assertions`, because CI runs the integration tests in a
        // debug build and the pass over every node is the cost being pinned
        // there (`tests/adjacency_count_semantics.rs`).
        #[cfg(test)]
        assert_eq!(
            self.buffer_edge_count,
            self.outgoing.entry_count(),
            "buffer_edge_count drifted from the outgoing write buffer"
        );
        frozen + self.buffer_edge_count
    }

    /// Snapshot of the two-tier adjacency store: how many edges live in the
    /// immutable frozen (CSR) tier vs the mutable write buffer, and an estimate
    /// of the bytes saved by packing edges into CSR rather than Vec-of-Vec.
    pub fn adjacency_stats(&self) -> AdjacencyStats {
        let frozen_edges = self.frozen_outgoing.edge_count();
        let buffer_edges = self.buffer_edge_count;
        let frozen_segments = self.frozen_outgoing.segments.len();

        // Vec-of-Vec pays ~24 bytes of Vec header per non-empty source node plus
        // the packed (NodeId, EdgeId) payload; CSR pays one u32 offset per node
        // plus the payload. The headroom is the Vec overhead we no longer pay.
        let vec_header_bytes = std::mem::size_of::<Vec<(NodeId, EdgeId)>>();
        let frozen_source_nodes = self
            .frozen_outgoing
            .segments
            .iter()
            .map(|s| s.node_capacity())
            .sum::<usize>();
        let bytes_saved_estimate = frozen_source_nodes
            .saturating_mul(vec_header_bytes)
            .saturating_sub(frozen_source_nodes.saturating_mul(std::mem::size_of::<u32>()));

        AdjacencyStats {
            frozen_edges,
            buffer_edges,
            frozen_segments,
            bytes_saved_estimate,
            frozen_dead_edges: self.frozen_dead_edges,
        }
    }

    /// Get all nodes in the graph
    pub fn all_nodes(&self) -> Vec<&Node> {
        self.nodes.iter().flatten().collect()
    }

    /// How many node slots the arena has, live or not.
    ///
    /// Slot-indexed rather than node-indexed so a caller can split the arena
    /// into disjoint ranges and scan them independently. `all_nodes()` cannot
    /// be split that way: it allocates a `Vec` of every version of every node
    /// first, which at 328M nodes is 2.6 GB of pointers before any work starts.
    pub(crate) fn node_slot_count(&self) -> usize {
        self.nodes.len()
    }

    /// Every version held in one slot, oldest first; empty for a free slot.
    ///
    /// The same sequence `all_nodes()` yields for that slot, so a slot-ranged
    /// scan sees exactly what the whole-arena scan does.
    pub(crate) fn node_slot_versions(&self, idx: usize) -> &[Node] {
        self.nodes.get(idx).map(|v| v.as_slice()).unwrap_or(&[])
    }

    /// An edge's interned type id, or `None` for an unallocated or deleted slot.
    ///
    /// The `u16` form of [`Self::get_edge_type`], which clones the type's
    /// `String`. A per-edge pass that only needs to group by type should group
    /// by the id and resolve the name once per type (#520's lesson applied to
    /// the rebuild passes).
    pub(crate) fn edge_type_id_at(&self, edge_id: EdgeId) -> Option<u16> {
        let id = self.edge_type_ids.get(edge_id.as_u64() as usize).copied()?;
        if id == Self::EDGE_TYPE_UNSET { None } else { Some(id) }
    }

    /// The name behind an interned edge-type id, borrowed.
    pub(crate) fn edge_type_name_at(&self, type_id: u16) -> Option<&EdgeType> {
        self.edge_type_table.get(type_id as usize)
    }

    /// Get all edges in the graph (reconstructed from DS-07c)
    pub fn all_edges(&self) -> Vec<Edge> {
        let mut result = Vec::new();
        for idx in 0..self.edge_endpoints.len() {
            let (src, tgt) = self.edge_endpoints[idx];
            if src.as_u64() != 0 || tgt.as_u64() != 0 {
                let edge_id = EdgeId::new(idx as u64);
                if let Some(edge) = self.get_edge(edge_id) {
                    result.push(edge);
                }
            }
        }
        result
    }

    // ============================================================
    // Graph Statistics (for cost-based query optimization)
    // ============================================================

    /// Compute statistics for the current graph state
    /// Cached statistics — Arc-wrapped so callers share without re-cloning.
    pub fn statistics(&self) -> std::sync::Arc<GraphStatistics> {
        if let Some(cached) = self.statistics_cache.read().unwrap().as_ref() {
            return cached.clone();
        }
        let stats = std::sync::Arc::new(self.compute_statistics());
        *self.statistics_cache.write().unwrap() = Some(stats.clone());
        stats
    }

    /// Invalidate the cached statistics. Called from every mutation path.
    /// Mark every hierarchy index built on `edge_type` stale when a mutation path cannot
    /// apply an incremental update (for example, a bulk-load stub or recovered edge).
    /// A stale index is invisible to the planner, which then uses a correct traversal.
    #[inline]
    pub fn invalidate_hierarchies_for_edge_type(&self, edge_type: &EdgeType) {
        if !self.hierarchy_index.is_empty() {
            self.hierarchy_index.mark_stale_for_edge_type(edge_type);
        }
    }

    /// Keep compatible hierarchy entries current after a covering-edge insertion.
    #[inline]
    fn update_hierarchies_for_edge_insert(
        &self,
        edge_type: &EdgeType,
        source: NodeId,
        target: NodeId,
    ) {
        if !self.hierarchy_index.is_empty() {
            self.hierarchy_index
                .edge_inserted(self, edge_type, source, target);
        }
    }

    /// Keep compatible hierarchy entries current after a covering-edge deletion.
    #[inline]
    fn update_hierarchies_for_edge_delete(
        &self,
        edge_type: &EdgeType,
        source: NodeId,
        target: NodeId,
    ) {
        if self.hierarchy_index.covers_edge_type(edge_type) {
            let covering_pair_remains = self.get_outgoing_edges(source).iter().any(|edge| {
                edge.target == target && &edge.edge_type == edge_type
            });
            self.hierarchy_index.edge_deleted(
                edge_type,
                source,
                target,
                covering_pair_remains,
            );
        }
    }

    /// Mark every hierarchy whose declared measure is `property` stale.
    #[inline]
    pub fn invalidate_hierarchies_for_property(&self, property: &str) {
        if !self.hierarchy_index.is_empty() {
            self.hierarchy_index.mark_stale_for_property(property);
        }
    }

    /// Apply a measure write to any hierarchy that declares `property`, in place.
    ///
    /// Only the value changes, not the shape of the poset, so the index absorbs it in
    /// O(log n) rather than being invalidated (ADR-035 §6, #351). Falls back to marking
    /// stale for any hierarchy that cannot take the update.
    #[inline]
    pub fn update_hierarchies_for_property(
        &self,
        node_id: NodeId,
        property: &str,
        value: &PropertyValue,
    ) {
        if !self.hierarchy_index.is_empty() {
            self.hierarchy_index.update_measure(node_id, property, value);
        }
    }

    /// The current data epoch. Changes whenever query-visible data changes.
    ///
    /// A cached result carrying a different epoch is dead. The rule is coarse
    /// on purpose -- any write kills every entry -- because the alternative,
    /// tracking which labels and edge types a query read, is where caches
    /// return a wrong answer that looks right.
    pub fn epoch(&self) -> u64 {
        self.epoch.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Where this graph's data came from (#1911). Empty for a graph built by
    /// queries alone.
    pub fn snapshot_sources(&self) -> &[crate::snapshot::format::SnapshotSource] {
        &self.snapshot_sources
    }

    /// Record inputs this graph's data now comes from: the file a converter
    /// just read. Appended, so two inputs into one graph keep both. The new
    /// sources are taken as describing the graph as it is now; the ones
    /// already held keep their state, so if the graph changed since they were
    /// recorded, they stay flagged as possibly stale.
    pub fn add_snapshot_sources(
        &mut self,
        sources: impl IntoIterator<Item = crate::snapshot::format::SnapshotSource>,
    ) {
        let earlier_current = self.snapshot_sources_are_current();
        self.record_snapshot_sources(sources, earlier_current, false);
    }

    /// [`add_snapshot_sources`](Self::add_snapshot_sources) for a caller that
    /// changed the graph itself before recording, as an import does: whether
    /// the sources already held were still current is judged by the caller
    /// before its own writes (`earlier_current`), and `incoming_stale` says the
    /// new sources arrived already flagged. Either one keeps the flag set.
    pub fn record_snapshot_sources(
        &mut self,
        sources: impl IntoIterator<Item = crate::snapshot::format::SnapshotSource>,
        earlier_current: bool,
        incoming_stale: bool,
    ) {
        if !earlier_current || incoming_stale {
            self.snapshot_sources_stale = true;
        }
        self.snapshot_sources.extend(sources);
        self.snapshot_sources_epoch = self.epoch();
    }

    /// Whether every recorded source still describes the data: none was
    /// flagged, and the data is unchanged since they were last recorded.
    /// `false` means an export should say they may be stale. True for a graph
    /// with no sources, which has nothing to be stale.
    pub fn snapshot_sources_are_current(&self) -> bool {
        self.snapshot_sources.is_empty()
            || (!self.snapshot_sources_stale && self.epoch() == self.snapshot_sources_epoch)
    }

    /// A value built from the graph by `build`, kept until the graph's data
    /// changes (#2131).
    ///
    /// For a structure a read path derives from many nodes and asks for again
    /// and again -- the teleprompter's prepared runs -- that is too slow to
    /// rebuild per call. One value is kept per type `T`, with the
    /// [`epoch`](Self::epoch) it was built at; any write moves the epoch, and
    /// the next call builds a new one. A value is not kept when a write
    /// landed while it was being built, as the result cache does not.
    pub fn derived<T: std::any::Any + Send + Sync>(&self, build: impl FnOnce(&Self) -> T) -> Arc<T> {
        let key = std::any::TypeId::of::<T>();
        let epoch = self.epoch();
        if let Some((at, value)) = self.derived.0.read().unwrap_or_else(|e| e.into_inner()).get(&key) {
            if *at == epoch {
                if let Ok(value) = Arc::clone(value).downcast::<T>() {
                    return value;
                }
            }
        }
        let value = Arc::new(build(self));
        if self.epoch() == epoch {
            let shared: Arc<dyn std::any::Any + Send + Sync> = value.clone();
            self.derived.0.write().unwrap_or_else(|e| e.into_inner()).insert(key, (epoch, shared));
        }
        value
    }

    /// Declare that query-visible data changed.
    ///
    /// `&self` rather than `&mut self` so the paths that hand out an interior
    /// mutable reference can call it before they give the reference away.
    pub fn bump_epoch(&self) {
        self.epoch.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.data_changes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // Data changed, and from here nothing says which: every bi-temporal
        // index goes. The writes that do know open a scoped write first, and
        // drop only the label or type they touch (#2777).
        self.bitemporal.invalidate_all();
    }

    /// The labels of `id` now, for a scoped write to drop.
    fn bitemporal_labels_of(&self, id: NodeId) -> Vec<Label> {
        self.get_node(id).map(|n| n.labels.iter().cloned().collect()).unwrap_or_default()
    }

    /// The type of `id` now, for a scoped write to drop.
    fn bitemporal_type_of(&self, id: EdgeId) -> Vec<EdgeType> {
        self.get_edge(id).map(|e| vec![e.edge_type]).unwrap_or_default()
    }

    /// Move the epoch for housekeeping that changes no data. See
    /// `data_changes`; only the two paths it names call this.
    fn bump_epoch_for_housekeeping(&self) {
        self.epoch.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// How many times data may have changed: the epoch, less housekeeping.
    /// Equal readings mean no node, relationship, label or property changed in
    /// between. See `data_changes`.
    /// The nodes and relationships added since a point, and whether anything
    /// was removed (ALGO-14).
    pub fn structure_log(&self) -> &super::structure_log::StructureLog {
        &self.structure_log
    }

    /// The incremental algorithms' saved state (ALGO-14).
    pub fn incremental_states(&self) -> &crate::algo::incremental::IncrementalStates {
        &self.incremental
    }

    /// The memo `snapshot::content_hash::cached_content_hash` keeps.
    pub(crate) fn content_hash_memo(&self) -> &std::sync::Mutex<Option<(u64, String)>> {
        &self.content_hash_memo
    }

    pub fn data_changes(&self) -> u64 {
        self.data_changes.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether a computed statistics set is currently cached.
    ///
    /// Exists for `ANALYZE`, which reports whether it replaced a cached set or
    /// merely populated an empty cache. Those are different facts and a caller
    /// diagnosing a bad plan wants to know which one happened.
    pub fn has_cached_statistics(&self) -> bool {
        self.statistics_cache.read().unwrap().is_some()
    }

    pub fn invalidate_statistics_cache(&self) {
        self.bump_epoch();
        *self.statistics_cache.write().unwrap() = None;
        // The derived per-type adjacency goes with it. Hooked here rather than
        // at each mutation site because every path that changes an edge already
        // calls this, so a new one cannot forget the index without also
        // forgetting statistics — the failure this codebase has had twice
        // (#491, and the edge-type index after stub loading).
        self.invalidate_type_adj();
    }

    /// Rebuild `edge_type_index` from the compact `edge_type_ids` array.
    ///
    /// `create_edge_stub` (the bulk-load fast path used by snapshot import)
    /// only writes to `edge_type_ids` for memory efficiency — it does not
    /// touch `edge_type_index`. Without this index, the planner reports
    /// 0 edges for every imported edge type and falls back to
    /// `NodeScan(all labels)` for OPTIONAL MATCH expansions, producing
    /// pathological plans on snapshot-imported graphs.
    ///
    /// Snapshot import calls this after `compact_adjacency()`.
    /// Finish a bulk load: compact adjacency and rebuild everything the stub
    /// inserts deliberately skipped.
    ///
    /// `create_node_stub` and `create_edge_stub` are fast because they omit
    /// index and statistics maintenance. That is a good trade only if the
    /// omitted work is done once at the end, and the failure mode when it is
    /// not is silent: the data is all present and correct, and only the
    /// planner is wrong.
    ///
    /// That has now happened twice. The edge-type index was missing after
    /// import until someone noticed `OPTIONAL MATCH` falling back to
    /// `NodeScan(all)` and timing out; the catalog's triple statistics were
    /// missing until `estimate_expand_out` was found returning its "1 edge per
    /// node" default on every imported graph. Both were a rebuild call nobody
    /// had added to a list that was not written down anywhere.
    ///
    /// So the list lives here, and callers take all of it or none. Each step
    /// no-ops on an empty store, so this is safe to call unconditionally.
    /// Three of the four may be held back across a sequence of bulk loads; the
    /// vector index may not. See [`Self::begin_deferred_bulk_load`].
    pub fn finish_bulk_load(&mut self) {
        self.bump_epoch();
        // Never deferred, and run first so a deferred sequence still leaves
        // every embedding searchable between imports.
        self.rebuild_vector_index();
        if self.bulk_load_defer_depth > 0 {
            self.bulk_load_pending = true;
            return;
        }
        self.run_deferred_bulk_load_finish();
    }

    /// The part of `finish_bulk_load` that a sequence may hold back.
    fn run_deferred_bulk_load_finish(&mut self) {
        self.compact_adjacency();
        self.rebuild_edge_type_index();
        self.rebuild_catalog();
        // Run-encode the label bitmaps a bulk load filled in id bands (#2488).
        self.optimize_label_index();
        self.bulk_load_pending = false;
        self.bulk_load_finishes += 1;
    }

    /// Hold back the whole-store part of `finish_bulk_load` until
    /// [`Self::end_deferred_bulk_load`] (#1807).
    ///
    /// # Why
    ///
    /// `finish_bulk_load` reads the **accumulated store**, not the snapshot
    /// that was just imported, so importing N snapshots back to back pays N
    /// times for a graph that only grows. Measured per phase at 8M nodes and
    /// 16M edges (`examples/import_tax_probe.rs`): `rebuild_catalog` 4.836 s,
    /// `rebuild_edge_type_index` 1.830 s, `compact_adjacency` 0.088 s. Those
    /// are the serial, glibc-allocator figures; both rebuilds are parallel
    /// since #1824 and read 0.555 s and 0.234 s on 16 cores at that size. The
    /// catalog is 72% of it and compaction is 1.3% — the tax tracks edges
    /// roughly twice as strongly as nodes, and segment count third-order. In
    /// the field an eleventh import of a 1,098-node snapshot into a 103M-node
    /// store took 201.3 s.
    ///
    /// # What a query sees mid-sequence
    ///
    /// The same answers. Deferring is safe because each held-back structure is
    /// already guarded against being read short:
    ///
    /// * **compaction** is a layout change only. Every adjacency read walks
    ///   the frozen segments *and* the write buffer, so an uncompacted buffer
    ///   is read in full. Only the *order* neighbours come back in differs,
    ///   which no read promises.
    /// * **the edge-type index** is left short, which
    ///   `edge_type_index_is_complete` detects by comparing the indexed count
    ///   against `edge_count()`; both readers consult it and fall back to a
    ///   scan. `create_edge_stub` already leaves it short mid-import — this
    ///   holds an existing state for longer, it does not create a new one.
    /// * **the catalog**'s degree maps are already refused by
    ///   `GraphCatalog::degrees_are_exact_for` from the first stub edge, which
    ///   calls `note_degrees_may_be_stale` and which only `rebuild_catalog`
    ///   clears. Label counts are maintained by `create_node_stub`, so they
    ///   stay exact. What is left stale is the triple statistics, which are
    ///   planner estimates: a worse plan, never a different answer.
    ///
    /// The **vector index is deliberately not deferred**. A vector query reads
    /// the HNSW graph rather than the node rows, and an HNSW graph missing a
    /// node returns fewer rows with nothing for the reader to check against —
    /// there is no `..._is_complete` to guard it. That is #1467's class, and a
    /// wrong answer is worse than a slow load. It is also not part of the tax:
    /// it is O(nodes carrying an embedding) and a no-op when no vector index is
    /// registered.
    ///
    /// One read *is* degraded mid-sequence, and it is introspection rather than
    /// a query answer: `/api/schema` derives its edge-type endpoints from the
    /// catalog's triple statistics, so inside a sequence it reports the edge
    /// types of the imports that have already been finished. The same is true
    /// on `main` between the first `create_edge_stub` and the end of the
    /// import; a sequence widens that window. A caller that serves schema
    /// introspection during a load should call
    /// [`Self::force_bulk_load_finish`] first.
    ///
    /// A caller that wants plan quality back mid-sequence calls
    /// [`Self::force_bulk_load_finish`].
    ///
    /// Nests: N `begin` calls need N `end` calls, and only the last one does
    /// the work. An `end` without a `begin` is a no-op, so a caller that drops
    /// out of a sequence early cannot wedge the store into permanent deferral —
    /// it only delays the finish until the next `end`.
    pub fn begin_deferred_bulk_load(&mut self) {
        self.bulk_load_defer_depth = self.bulk_load_defer_depth.saturating_add(1);
    }

    /// Close a deferred bulk-load sequence, running the held-back finish once
    /// if any import happened inside it.
    pub fn end_deferred_bulk_load(&mut self) {
        self.bulk_load_defer_depth = self.bulk_load_defer_depth.saturating_sub(1);
        if self.bulk_load_defer_depth == 0 && self.bulk_load_pending {
            self.bump_epoch();
            self.run_deferred_bulk_load_finish();
        }
    }

    /// Run the held-back finish now without closing the sequence.
    ///
    /// For a caller that will run a query mid-sequence and wants the planner's
    /// statistics to be current as well as its answers correct. A no-op when
    /// nothing is owed.
    pub fn force_bulk_load_finish(&mut self) {
        if self.bulk_load_pending {
            self.bump_epoch();
            self.run_deferred_bulk_load_finish();
        }
    }

    /// Whether a deferred `finish_bulk_load` is owed.
    pub fn bulk_load_finish_pending(&self) -> bool {
        self.bulk_load_pending
    }

    /// How many times the deferrable part of `finish_bulk_load` has run.
    ///
    /// The direct measure of "N imports, one finish". A test should assert on
    /// this rather than on the frozen segment count, which is only a proxy.
    pub fn bulk_load_finish_count(&self) -> u64 {
        self.bulk_load_finishes
    }

    /// Recompute the catalog from the current store contents.
    ///
    /// `create_edge_stub` skips `catalog.on_edge_created` for speed, so a
    /// bulk-loaded graph has label counts (the node stub does maintain those)
    /// and **no triple statistics at all**. `estimate_expand_out` then falls
    /// back to "assume 1 edge per node" -- a 20x under-estimate on a graph
    /// where each node has 20 outgoing edges, and worse as degree rises.
    ///
    /// That is the #303 failure mode in a different statistic: a plan chosen
    /// from statistics that were never computed. Rebuild after any bulk load.
    pub fn rebuild_catalog(&mut self) {
        self.bump_epoch();
        // The immutable borrow for the scan ends before the assignment.
        let catalog = GraphCatalog::recompute_full(self);
        self.catalog = catalog;
    }

    /// Rebuild the edge-type index from the edge arrays.
    ///
    /// Parallel above a threshold, and the two paths share
    /// [`Self::indexable_edge_type`] so they cannot disagree about which edges
    /// belong in the index. 27% of the deferred `finish_bulk_load` and, like
    /// the catalog, it ran on one core of 96 (#1824).
    pub fn rebuild_edge_type_index(&mut self) {
        // Below this the regroup costs more than the split saves.
        const PARALLEL_MIN_EDGE_SLOTS: usize = 64 * 1024;
        let index = if self.edge_type_ids.len() >= PARALLEL_MIN_EDGE_SLOTS
            && rayon::current_num_threads() > 1
        {
            self.collect_edge_type_index_parallel()
        } else {
            self.collect_edge_type_index_serial()
        };
        self.edge_type_index = index;
        self.invalidate_statistics_cache();
    }

    /// Whether edge slot `idx` belongs in the edge-type index, and under which
    /// interned type.
    ///
    /// The single definition of "an edge the index should hold": allocated,
    /// typed, not free-listed, and with a type the table can name.
    #[inline]
    fn indexable_edge_type(&self, idx: usize) -> Option<u16> {
        let type_id = *self.edge_type_ids.get(idx)?;
        if type_id == Self::EDGE_TYPE_UNSET {
            return None;
        }
        // Skip free-listed (deleted) edges — their endpoints are zeroed.
        // edge_endpoints is grown in lockstep with edge_type_ids; absence
        // implies the edge has not been allocated.
        let (src, tgt) = *self.edge_endpoints.get(idx)?;
        if src.as_u64() == 0 && tgt.as_u64() == 0 {
            return None;
        }
        if (type_id as usize) >= self.edge_type_table.len() {
            return None;
        }
        Some(type_id)
    }

    /// The reference build: one pass, one thread.
    pub(crate) fn collect_edge_type_index_serial(&self) -> HashMap<EdgeType, HashSet<EdgeId>> {
        let mut index: HashMap<EdgeType, HashSet<EdgeId>> = HashMap::new();
        for idx in 0..self.edge_type_ids.len() {
            if let Some(type_id) = self.indexable_edge_type(idx) {
                index
                    .entry(self.edge_type_table[type_id as usize].clone())
                    .or_default()
                    .insert(EdgeId::new(idx as u64));
            }
        }
        index
    }

    /// The same index, built over rayon's pool.
    ///
    /// Two stages, because they have different shapes. The scan is per edge
    /// slot and splits by slot range. The expensive part is not the scan but
    /// filling one `HashSet` per type with up to a billion ids, so the sets
    /// are built one per type in parallel rather than merged pairwise — a
    /// pairwise merge ends with one thread combining half the ids.
    ///
    /// Deterministic because each type's set is the union of disjoint id
    /// ranges: the same ids whatever order the chunks finish in. The grouping
    /// stage carries `Vec`s of ids rather than sets, since ids within a slot
    /// range are distinct by construction and need no hashing to dedupe.
    pub(crate) fn collect_edge_type_index_parallel(&self) -> HashMap<EdgeType, HashSet<EdgeId>> {
        use rayon::prelude::*;

        let len = self.edge_type_ids.len();
        let chunk = (len / (rayon::current_num_threads() * 8).max(1)).max(32 * 1024);
        let ranges: Vec<(usize, usize)> = (0..len)
            .step_by(chunk)
            .map(|start| (start, (start + chunk).min(len)))
            .collect();

        let per_task: Vec<HashMap<u16, Vec<EdgeId>>> = ranges
            .par_iter()
            .map(|&(start, end)| {
                let mut groups: HashMap<u16, Vec<EdgeId>> = HashMap::new();
                for idx in start..end {
                    if let Some(type_id) = self.indexable_edge_type(idx) {
                        groups.entry(type_id).or_default().push(EdgeId::new(idx as u64));
                    }
                }
                groups
            })
            .collect();

        // Regroup by type. Serial, and O(tasks x types): the id vectors move
        // by pointer, nothing is rehashed here.
        let mut by_type: HashMap<u16, Vec<Vec<EdgeId>>> = HashMap::new();
        for groups in per_task {
            for (type_id, ids) in groups {
                by_type.entry(type_id).or_default().push(ids);
            }
        }

        by_type
            .into_par_iter()
            .map(|(type_id, batches)| {
                let total: usize = batches.iter().map(|b| b.len()).sum();
                let mut set: HashSet<EdgeId> = HashSet::with_capacity(total);
                for batch in batches {
                    set.extend(batch);
                }
                (self.edge_type_table[type_id as usize].clone(), set)
            })
            .collect()
    }

    /// Rebuild all HNSW vector indices from node HashMap properties.
    ///
    /// Snapshot import (create_node_stub / create_node) bypasses the event loop
    /// that normally calls add_vector, so Vector properties land in node.properties
    /// but the HNSW graph stays empty — queryNodes returns 0 rows even though the
    /// vectors are present and readable via Cypher. This is the vector equivalent
    /// of rebuild_edge_type_index: a post-import scan that brings the HNSW indices
    /// into sync with the node data. No-op when no vector indices are registered.
    pub fn rebuild_vector_index(&mut self) {
        // A vector query reads the HNSW index, not the node rows, so a
        // rebuild changes answers without touching any count the statistics
        // cache watches. Bumped here for the same reason `set_column_property`
        // is (#1153).
        self.bump_epoch();
        let index_keys = self.vector_index.list_indices();
        if index_keys.is_empty() {
            return;
        }
        for key in &index_keys {
            let node_ids: Vec<crate::graph::types::NodeId> = self
                .get_nodes_by_label(&crate::graph::types::Label::new(&key.label))
                .iter()
                .map(|n| n.id)
                .collect();
            let mut vectors: Vec<(crate::graph::types::NodeId, Vec<f32>)> = Vec::new();
            for nid in node_ids {
                // The embedding may live inline (just-imported, not yet compacted) OR
                // in the column store (frozen by DS-07 compaction, which clears inline
                // props). Read inline first, fall back to columnar — the union covers
                // both tiers, so large labels (e.g. Problem) are no longer left empty.
                // Accept a numeric array as well as a Vector: an embedding written with
                // whole numbers (`[1, 0, 0]`) is a list of integers, not a float vector.
                //
                // One read through `node_property`, column first, as every other
                // reader resolves a property (#2000).
                let vec = self
                    .node_property(nid, &key.property_key)
                    .and_then(|p| p.to_vector());
                if let Some(vec) = vec {
                    vectors.push((nid, vec));
                }
            }
            let _ = self.vector_index.rebuild_for_label(
                &key.label,
                &key.property_key,
                &vectors,
            );
        }
    }

    /// A property that should be treated as an embedding when *registering* a
    /// vector index: all-numeric, non-empty, and carrying at least one float.
    ///
    /// Deliberately narrower than `PropertyValue::to_vector`, which any write
    /// path may use because it can only fill an index someone already asked
    /// for. See the call site for why the two differ.
    fn embedding_candidate(v: &PropertyValue) -> Option<Vec<f32>> {
        match v {
            PropertyValue::Vector(vec) if !vec.is_empty() => Some(vec.clone()),
            PropertyValue::Array(items)
                if !items.is_empty()
                    && items.iter().any(|i| matches!(i, PropertyValue::Float(_))) =>
            {
                v.to_vector()
            }
            _ => None,
        }
    }

    /// Discover all (label, property_key, dims) tuples from node Vector properties,
    /// register any missing HNSW indices, then populate them.
    /// This is the correct post-import call when no indices were pre-registered.
    pub fn rebuild_vector_index_full(&mut self) -> usize {
        // A vector query reads the HNSW index, not the node rows, so a
        // rebuild changes answers without touching any count the statistics
        // cache watches. Bumped here for the same reason `set_column_property`
        // is (#1153).
        self.bump_epoch();
        use std::collections::HashMap as HMap;

        // Pass 1: collect (label, property_key, dims) — immutable scan ends before mutations
        let mut discovered: HMap<(String, String), usize> = HMap::new();
        for node in self.all_nodes() {
            let label = node.labels.iter().next().map(|l| l.as_str().to_string()).unwrap_or_default();
            if label.is_empty() {
                continue;
            }
            // The merged view, not `node.properties`. Discovery works today only
            // because snapshot import happens to keep arrays in the row copy as
            // well as the column; a node whose embedding lives only in the column
            // -- which is where #545 is taking every property -- would be skipped,
            // and its index never registered. Nothing would error: vector search
            // would just return nothing for that label.
            let props = self.node_properties_full_no_cache(node.id);
            for (k, v) in props.iter() {
                // Discovery *registers* indices, so it must not treat every
                // numeric list as an embedding -- `{scores: [1, 2, 3]}` would
                // get an HNSW index built over it. The rule is the one that was
                // in force before list literals stopped being coerced to
                // vectors (#628): all-numeric, non-empty, and containing at
                // least one float. That keeps exactly the set of properties
                // that used to arrive here as `Vector`, while an embedding
                // written as a list literal -- now an `Array` -- is still
                // found. The *write* paths are deliberately more permissive:
                // they only fill an index that already exists.
                if let Some(vec) = Self::embedding_candidate(v) {
                    let vec = &vec;
                    // Use the MAX length seen for this (label, property): a stray
                    // empty/short embedding must not set the index dimension and
                    // cause every real vector to be skipped on rebuild.
                    discovered
                        .entry((label.clone(), k.clone()))
                        .and_modify(|d| *d = (*d).max(vec.len()))
                        .or_insert(vec.len());
                }
            }
        }

        // Pass 2: register missing HNSW indices (mutable only on vector_index)
        for ((label, prop), dims) in &discovered {
            if self.vector_index.get_index(label, prop).is_none() {
                let _ = self.vector_index.create_index(label, prop, *dims, DistanceMetric::Cosine);
                // Discovery declares indexes nobody wrote DDL for, and those are
                // as much a part of the catalog as the declared ones: without
                // this, an index a snapshot import discovered would be gone
                // again on the next restart (#1477).
                self.mark_index_catalog_changed();
            }
        }

        let count = discovered.len();
        // Pass 3: populate using the existing rebuild logic
        self.rebuild_vector_index();
        count
    }

    pub fn compute_statistics(&self) -> GraphStatistics {
        let total_nodes = self.node_count();
        let total_edges = self.edge_count();

        let mut label_counts = HashMap::new();
        for (label, node_ids) in &self.label_index {
            label_counts.insert(label.clone(), node_ids.len());
        }

        let mut edge_type_counts = HashMap::new();
        for (edge_type, edge_ids) in &self.edge_type_index {
            edge_type_counts.insert(edge_type.clone(), edge_ids.len());
        }

        // Compute average degree
        let avg_out_degree = if total_nodes > 0 {
            total_edges as f64 / total_nodes as f64
        } else {
            0.0
        };

        // Sample property selectivity for common properties
        let mut property_stats: HashMap<(Label, String), PropertyStats> = HashMap::new();
        for (label, node_ids) in &self.label_index {
            let sample_size = node_ids.len().min(1000);
            let mut property_presence: HashMap<String, usize> = HashMap::new();
            let mut property_distinct: HashMap<String, HashSet<u64>> = HashMap::new();
            // Observed counts per value, keyed by hash with one representative
            // value retained, so the most common values can be reported without
            // holding every distinct value seen.
            let mut property_values: HashMap<String, HashMap<u64, (PropertyValue, usize)>> =
                HashMap::new();
            // The sampled values a histogram can order (#478). Others -- maps,
            // lists, vectors -- are not kept, so an embedding property costs
            // nothing here.
            let mut property_samples: HashMap<String, Vec<PropertyValue>> = HashMap::new();
            let mut unorderable: HashSet<String> = HashSet::new();

            // Spread over the label, not its lowest ids: those are the oldest
            // nodes, and a property that varies with insertion order would be
            // estimated from one end of its range (#2488).
            for node_id in node_ids.sample(sample_size) {
                // Read the merged view, not `node.properties` alone. A snapshot import
                // populates only the columnar store, so sampling row storage found *no*
                // properties at all and produced zero statistics -- leaving every
                // selectivity estimate on the 10% default. On a large label that made an
                // index lookup look more expensive than scanning a smaller label, and the
                // planner anchored on the wrong end of the pattern and scanned it (#303).
                {
                    let props = self.node_properties_full_no_cache(node_id);
                    for (key, val) in &props {
                        *property_presence.entry(key.clone()).or_insert(0) += 1;

                        let hash = {
                            use std::hash::{Hash, Hasher};
                            let mut hasher = std::collections::hash_map::DefaultHasher::new();
                            val.hash(&mut hasher);
                            hasher.finish()
                        };
                        property_distinct.entry(key.clone()).or_default().insert(hash);

                        if matches!(val, PropertyValue::String(_)) || HistogramAxis::of(val).is_some() {
                            property_samples.entry(key.clone()).or_default().push(val.clone());
                        } else if !matches!(val, PropertyValue::Null) {
                            unorderable.insert(key.clone());
                        }

                        let counts = property_values.entry(key.clone()).or_default();
                        // Bound the working set: once enough distinct values
                        // have been seen to pick a head from, stop adding new
                        // ones and only keep counting the ones already tracked.
                        if counts.len() < MAX_MCV * 8 || counts.contains_key(&hash) {
                            let slot = counts.entry(hash).or_insert_with(|| (val.clone(), 0));
                            slot.1 += 1;
                        }
                    }
                }
            }

            for (prop, count) in &property_presence {
                let distinct = property_distinct.get(prop).map(|s| s.len()).unwrap_or(0);
                let selectivity = if distinct > 0 { 1.0 / distinct as f64 } else { 1.0 };

                // Most common values, as a fraction of the non-null
                // observations for this property.
                let mut most_common: Vec<(PropertyValue, f64)> = Vec::new();
                if let Some(counts) = property_values.get(prop) {
                    let observed = *count as f64;
                    if observed > 0.0 {
                        let mut ranked: Vec<&(PropertyValue, usize)> = counts.values().collect();
                        // Ties by value: `counts` is hash-ordered, so ranking by
                        // count alone put tied values in a different order on
                        // every build, and `db.schema.forLLM` showed different
                        // samples for one graph (#1509, #2095).
                        ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                        most_common = ranked
                            .into_iter()
                            .take(MAX_MCV)
                            .map(|(v, c)| (v.clone(), *c as f64 / observed))
                            .collect();
                    }
                }

                let histogram = if unorderable.contains(prop) {
                    None
                } else {
                    property_samples.get(prop).and_then(|v| Histogram::build(v))
                };

                property_stats.insert((label.clone(), prop.clone()), PropertyStats {
                    null_fraction: 1.0 - (*count as f64 / sample_size as f64),
                    distinct_count: distinct,
                    selectivity,
                    most_common,
                    histogram,
                });
            }
        }

        GraphStatistics {
            total_nodes,
            total_edges,
            label_counts,
            edge_type_counts,
            avg_out_degree,
            property_stats,
        }
    }

    /// Get the triple-level statistics catalog (for graph-native query planning)
    pub fn catalog(&self) -> &GraphCatalog {
        &self.catalog
    }

    /// Whether the catalog's per-node degree maps can be read as the answer to
    /// a degree question for `edge_type`, rather than only as an estimate.
    ///
    /// Pairs the catalog's own bookkeeping with this store's edge count, so the
    /// two cannot be read from different states. See
    /// [`GraphCatalog::degrees_are_exact_for`]; `false` means walk the
    /// adjacency.
    pub fn catalog_degrees_are_exact_for(&self, edge_type: &EdgeType) -> bool {
        self.catalog.degrees_are_exact_for(self.edge_count(), edge_type)
    }

    /// Whether this node has any incident edge, in either tier and either
    /// direction.
    ///
    /// Allocation-free -- the frozen tiers hand out slices -- because it gates
    /// the label-mutation hooks that mark the catalog's degree maps stale. A
    /// node with no edges has no filed degree to go stale, and marking anyway
    /// would turn off the #304 shortcut for an ordinary load that labels its
    /// nodes before connecting them.
    fn has_any_incident_edge(&self, id: NodeId) -> bool {
        let idx = id.as_u64() as usize;
        self.outgoing.get(idx).is_some()
            || self.incoming.get(idx).is_some()
            || self
                .frozen_outgoing
                .segments
                .iter()
                .any(|seg| !seg.neighbors(idx).is_empty())
            || self
                .frozen_incoming
                .segments
                .iter()
                .any(|seg| !seg.neighbors(idx).is_empty())
    }

    /// Get node count for a specific label (fast, O(1))
    pub fn label_node_count(&self, label: &Label) -> usize {
        self.label_index.get(label).map(|s| s.len()).unwrap_or(0)
    }

    /// Get the raw node ID set for a label (for sampling without full
    /// materialization). Ascending id; see `nodes_with_label`.
    pub fn label_index_ids(&self, label: &Label) -> Option<&NodeIdSet> {
        self.label_index.get(label)
    }

    /// Get edge count for a specific type (fast, O(1))
    pub fn edge_type_count(&self, edge_type: &EdgeType) -> usize {
        self.edge_type_index.get(edge_type).map(|s| s.len()).unwrap_or(0)
    }

    /// Return all live `EdgeId`s carrying `edge_type` (for lazy bi-temporal indexing, #2653).
    pub fn edge_ids_of_type(&self, edge_type: &EdgeType) -> Vec<EdgeId> {
        self.edge_type_index
            .get(edge_type)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Register a declarative `EXCLUSIVE TEMPORAL` rule (#2653).
    pub fn register_exclusive_temporal_rule(
        &mut self,
        rule: super::bitemporal::ExclusiveTemporalRule,
    ) {
        self.invalidate_statistics_cache();
        self.bitemporal.register_exclusive_rule(rule);
    }

    /// Apply the `EXCLUSIVE TEMPORAL` rules to every relationship the statement
    /// wrote (#2653). An error leaves the statement half applied, for
    /// [`Self::atomically`] to undo.
    pub fn enforce_temporal_rules(&mut self) -> GraphResult<()> {
        let written = self.bitemporal.take_statement_writes();
        if written.is_empty() {
            return Ok(());
        }
        self.invalidate_statistics_cache();
        for (edge_id, before) in written {
            super::bitemporal::enforce_exclusive_temporal_on_store_edge(self, edge_id, before)?;
        }
        Ok(())
    }

    /// Remember what `edge_id` said until now, for `AS OF ... SYSTEM ...`.
    pub(crate) fn record_superseded(
        &mut self,
        assertion: super::bitemporal::HistoricalEdgeAssertion,
    ) {
        self.bump_epoch();
        if let Some(txn) = &mut self.session_txn {
            txn.superseded.push(assertion.edge_id);
        }
        self.bitemporal.record_superseded_edge(assertion);
    }

    /// Get all label names in the graph
    pub fn all_labels(&self) -> Vec<&Label> {
        self.label_index.keys().collect()
    }

    /// The graph's node style (#2029), if it has one.
    pub fn icon_style(&self) -> Option<&crate::snapshot::icons::IconStyle> {
        self.icon_style.as_ref()
    }

    /// Where the style came from: `header`, `api`, or `none` when there is
    /// no style.
    pub fn icon_style_source(&self) -> &'static str {
        if self.icon_style.is_some() {
            self.icon_style_source
        } else {
            "none"
        }
    }

    /// Replaces the graph's style. An empty style is no style.
    pub fn set_icon_style(
        &mut self,
        style: Option<crate::snapshot::icons::IconStyle>,
        source: &'static str,
    ) {
        self.icon_style = style.filter(|s| !s.is_empty());
        self.icon_style_source = source;
    }

    /// Get all edge type names in the graph, sorted by name.
    ///
    /// The order is part of the contract (#1509). `edge_type_index` is a
    /// `HashMap`, whose key order is keyed per instance, so collecting its keys
    /// gave a different type order on every store and in every process. With
    /// `get_edges_by_type` ascending by edge id (#1519), walking the types in
    /// this order and each type's edges in turn is reproducible end to end.
    /// The sort is over the distinct types only -- a handful of names, not a
    /// per-edge cost.
    pub fn all_edge_types(&self) -> Vec<&EdgeType> {
        let mut types: Vec<&EdgeType> = self.edge_type_index.keys().collect();
        types.sort_unstable_by(|a, b| a.as_str().cmp(b.as_str()));
        types
    }

    /// Generate a schema summary for NLQ pipeline
    pub fn schema_summary(&self) -> String {
        // Every choice below is made by name or by lowest id, never by hash
        // order: `label_index`, `edge_type_index` and `Node::labels` are all
        // hash-keyed per instance, so reading "the first" of any of them gave a
        // different summary for the same graph on every start (#1509). This
        // text is the NLQ prompt's schema; an unstable one cannot be cached or
        // diffed.
        let mut labels: Vec<(&Label, usize)> =
            self.label_index.iter().map(|(l, ids)| (l, ids.len())).collect();
        labels.sort_unstable_by(|a, b| a.0.as_str().cmp(b.0.as_str()));

        let mut summary = String::new();
        summary.push_str("Node Labels:\n");
        for (label, count) in &labels {
            summary.push_str(&format!("  :{} ({} nodes)\n", label.as_str(), count));
        }

        // A node's label for a pattern: the smallest by name.
        let label_of = |id: NodeId| -> String {
            self.get_node(id)
                .and_then(|n| n.labels.iter().map(|l| l.as_str()).min().map(str::to_string))
                .unwrap_or_else(|| "Unknown".to_string())
        };

        // Discover relationship patterns by sampling edges: the lowest-id
        // readable edge of each type. Up to five candidates are kept in case
        // the lowest are unreadable; `select_nth_unstable` finds them in O(n)
        // rather than sorting the whole type.
        use std::collections::BTreeMap;
        let mut patterns: BTreeMap<String, usize> = BTreeMap::new();
        for edge_type in self.all_edge_types() {
            let edge_ids = &self.edge_type_index[edge_type];
            let mut candidates: Vec<EdgeId> = edge_ids.iter().copied().collect();
            let k = candidates.len().min(5);
            if k == 0 {
                continue;
            }
            if k < candidates.len() {
                candidates.select_nth_unstable_by_key(k - 1, |id| id.as_u64());
                candidates.truncate(k);
            }
            candidates.sort_unstable_by_key(|id| id.as_u64());
            for edge_id in &candidates {
                if let Some(edge) = self.get_edge(*edge_id) {
                    let src_label = label_of(edge.source);
                    let tgt_label = label_of(edge.target);
                    let key = format!("({})-[:{}]->({})", src_label, edge_type.as_str(), tgt_label);
                    patterns.entry(key).or_insert(edge_ids.len());
                    break;
                }
            }
        }

        summary.push_str("\nRelationship Patterns:\n");
        for (pattern, count) in &patterns {
            summary.push_str(&format!("  {} ({} edges)\n", pattern, count));
        }

        // Properties come from the merged view, not `node.properties`. Snapshot
        // import leaves the row copy empty for every scalar -- the values sit in
        // the column store -- so reading the row listed only a restored node's
        // arrays and dropped every string and number. This text is what the NLQ
        // prompt is given as the schema, so a restored KG was described to the
        // model without most of its properties.
        //
        // Sorted before `take`: a HashMap's key order changes per process, so the
        // same graph produced a different five-key sample on each start.
        summary.push_str("\nKey Properties:\n");
        for (label, _) in &labels {
            // The label's lowest node id, via the ascending bitset path.
            if let Some(first_id) = self.node_ids_by_label(label, Some(1)).first() {
                let mut keys: Vec<String> =
                    self.node_properties_full(*first_id).into_keys().collect();
                keys.sort();
                keys.truncate(5);
                if !keys.is_empty() {
                    summary.push_str(&format!(
                        "  :{} has properties: {}\n",
                        label.as_str(),
                        keys.join(", ")
                    ));
                }
            }
        }

        summary
    }

    /// Compact only if the write buffer has grown past `threshold` edges.
    /// Returns true when compaction ran. Opt-in: callers decide when to poll
    /// this (e.g. after a batch of writes). `threshold == 0` always compacts
    /// when there's anything to compact.
    pub fn compact_adjacency_if_needed(&mut self, threshold: usize) -> bool {
        let buffer_edges = self.buffer_edge_count;
        if buffer_edges == 0 || buffer_edges < threshold {
            return false;
        }
        self.compact_adjacency();
        true
    }

    /// Rebuild the frozen tiers into a single segment, dropping dead entries.
    ///
    /// `compact_adjacency` only ever **appends** a segment, which leaves two
    /// costs behind (#740):
    ///
    /// * A deleted edge's adjacency entry survives in an immutable segment,
    ///   hidden only by the `EDGE_TYPE_UNSET` tombstone. #739 stopped that id
    ///   being recycled — reuse overwrote the tombstone and resurrected the
    ///   edge — at the price of **retiring the id permanently**, and
    ///   `edge_type_ids` / `edge_endpoints` are indexed by id, so churn against
    ///   a compacted store grows them without bound.
    /// * `for_each_outgoing_neighbor` loops over every segment for every node,
    ///   so a store compacted N times pays N offset lookups per node on every
    ///   expand.
    ///
    /// This merges all segments plus the write buffer into one, keeping only
    /// live edges, and then **releases the ids of the dropped ones** and lowers
    /// the watermark — which is the part that makes the growth bounded rather
    /// than merely slower.
    ///
    /// O(edges) and it allocates a whole new CSR, so it is an explicit
    /// operation, not something a query triggers.
    pub fn merge_frozen_segments(&mut self) {
        if self.frozen_outgoing.is_empty() && self.frozen_incoming.is_empty() {
            return;
        }
        self.invalidate_statistics_cache();

        let capacity = self
            .frozen_outgoing
            .node_capacity()
            .max(self.frozen_incoming.node_capacity())
            .max(self.outgoing.span())
            .max(self.incoming.span());

        let (fo, fi) = {
            let types = &self.edge_type_ids;
            let live = |eid: EdgeId| -> bool {
                types
                    .get(eid.as_u64() as usize)
                    .copied()
                    .unwrap_or(Self::EDGE_TYPE_UNSET)
                    != Self::EDGE_TYPE_UNSET
            };
            let (fo_store, fi_store) = (&self.frozen_outgoing, &self.frozen_incoming);
            let (out_buf, in_buf) = (&self.outgoing, &self.incoming);
            rayon::join(
                || FrozenAdjacency::from_merge(capacity, fo_store, out_buf, live),
                || FrozenAdjacency::from_merge(capacity, fi_store, in_buf, live),
            )
        };
        self.frozen_outgoing.clear();
        self.frozen_incoming.clear();
        self.frozen_outgoing.push(fo);
        self.frozen_incoming.push(fi);
        self.outgoing.clear();
        self.incoming.clear();
        self.buffer_edge_count = 0;

        // Nothing references a dead id any more, so it can be reused — which is
        // what #739's watermark had to forbid. Every tombstoned id is free.
        //
        // This also consulted a `HashSet` of every live edge id, built during
        // the walk above -- one entry per edge in the graph, SipHashed -- but
        // only live ids went in, and a live id has a type, so the tombstone
        // test alone always decided.
        for id in 0..self.next_edge_id {
            if self
                .edge_type_ids
                .get(id as usize)
                .copied()
                .unwrap_or(Self::EDGE_TYPE_UNSET)
                == Self::EDGE_TYPE_UNSET
            {
                self.free_edge_ids.push(id);
            }
        }
        self.free_edge_ids.sort_unstable();
        self.free_edge_ids.dedup();
        self.frozen_edge_watermark = 0;
        self.frozen_dead_edges = 0;
    }

    /// `merge_frozen_segments`, when the frozen tier has split into more than
    /// `max_segments` segments or more than `max_dead_fraction` of its entries
    /// belong to deleted edges. Returns whether it merged.
    ///
    /// Both costs are per walk: each segment is an offsets lookup per node on
    /// every expand, and each dead entry is visited and rejected. The merge is
    /// O(edges) and allocates a whole CSR, so this is for a caller to run at a
    /// moment of its choosing -- after a batch of deletes, say -- not something
    /// a query triggers (#740).
    pub fn merge_frozen_segments_if_needed(&mut self, max_segments: usize, max_dead_fraction: f64) -> bool {
        let frozen = self.frozen_outgoing.edge_count();
        if frozen == 0 {
            return false;
        }
        let segments = self.frozen_outgoing.segments.len();
        let dead = self.frozen_dead_edges as f64 / frozen as f64;
        if segments > max_segments || dead > max_dead_fraction {
            self.merge_frozen_segments();
            true
        } else {
            false
        }
    }

    /// Compact the write buffer into the frozen CSR tier.
    /// After compaction, the write buffer is cleared and all adjacency data
    /// lives in the memory-efficient CSR format.
    /// Call this after bulk loading (snapshot import, batch CREATE) for memory savings.
    pub fn compact_adjacency(&mut self) {
        // The same relationships, laid out differently.
        self.bump_epoch_for_housekeeping();
        // A list is removed when it empties, so no entries means no lists.
        if self.outgoing.is_empty() && self.incoming.is_empty() {
            return; // Nothing to compact
        }

        // Build CSR segments in parallel (outgoing + incoming simultaneously)
        // Uses rayon's join for two independent tasks
        let (frozen_out, frozen_in) = rayon::join(
            || FrozenAdjacency::from_delta(&self.outgoing),
            || FrozenAdjacency::from_delta(&self.incoming),
        );
        self.frozen_outgoing.push(frozen_out);
        self.frozen_incoming.push(frozen_in);

        // Every id in existence is now referenced by a frozen segment, so none
        // of them may be recycled: reuse overwrites the tombstone that hides a
        // deleted edge's immutable entry. Ids minted after this point live in
        // the write buffer, where deletion removes the entry outright, and stay
        // reusable. Any id already queued for reuse was freed while it was
        // buffer-only, so it is still safe — except that it is about to be
        // frozen if it was re-created, which the watermark covers because the
        // re-created edge's entry is the one that got frozen.
        self.frozen_edge_watermark = self.next_edge_id;
        self.free_edge_ids.retain(|&id| id >= self.frozen_edge_watermark);

        // Release the write buffers outright: no per-node header survives
        // compaction, so `adjacency_write_buffer` reads 0 afterwards (#2487).
        self.outgoing.clear();
        self.incoming.clear();
        self.buffer_edge_count = 0;

        let frozen_edge_count = self.frozen_outgoing.edge_count();
        eprintln!(
            "[compact] Frozen: {} edges ({} segments, {} nodes). Buffer: 0 edges.",
            frozen_edge_count, self.frozen_outgoing.segments.len(), self.frozen_outgoing.node_capacity()
        );
    }

    // ============================================================
    // MVCC Transaction API
    // ============================================================

    /// Whether a write at the current version must record what it replaces.
    ///
    /// Only if a read at an earlier version could see the old state: not when
    /// the node was created at this version, and only for the first write to a
    /// key or label at this version -- a second one replaces a value no earlier
    /// version saw. So a store whose version never advances, which is any store
    /// not using transactions, records nothing (#1200).
    fn undo_needed(&self, id: NodeId, last_write: u64, same: impl Fn(&NodeUndo) -> bool) -> bool {
        let v = self.current_version;
        let history = self.node_history.get(&id);
        if history.and_then(|h| h.born).unwrap_or(1) >= v {
            return false;
        }
        if last_write < v {
            return true;
        }
        !history.is_some_and(|h| {
            h.undo.iter().rev().take_while(|e| e.at() == v).any(same)
        })
    }

    fn push_node_undo(&mut self, id: NodeId, entry: NodeUndo) {
        self.checkpoints.touch_node(entry.at(), id);
        let h = self.node_history.entry(id).or_default();
        if matches!(entry, NodeUndo::Label { .. }) {
            h.has_label_undo = true;
        }
        h.undo.push(entry);
    }

    /// A node created now did not exist at any earlier version. Also drops
    /// whatever history a reused id still carried.
    fn note_node_birth(&mut self, id: NodeId) {
        // Every node creation path funnels through here, so this is where the
        // statement's tally is kept (#1483). The *check* is at the call sites,
        // because `create_node*` returns a `NodeId` and cannot refuse.
        self.admission_births.0 += 1;
        self.checkpoints.touch_node(self.current_version, id);
        if self.current_version > 1 {
            let born = Some(self.current_version);
            self.node_history.insert(id, NodeHistory { born, ..NodeHistory::default() });
        } else if !self.node_history.is_empty() {
            self.node_history.remove(&id);
        }
    }

    /// BEGIN: open the session transaction, and return the version its writes
    /// are recorded at (#1200 step 6).
    ///
    /// Unlike `begin_transaction`, whose writes are buffered (step 4), a
    /// session transaction's statements run directly against the store. The
    /// caller holds the writer's lock for as long as it is open, so nobody can
    /// read what it has written: that is what makes direct writes safe here,
    /// and it is why a session transaction must not be left open.
    ///
    /// Its writes land at a new version, so the undo logs record what each one
    /// replaced and which entities were born, and `rollback_session_transaction`
    /// puts all of it back.
    pub fn begin_session_transaction(&mut self) -> GraphResult<u64> {
        if let Some(txn) = &self.session_txn {
            return Err(GraphError::TransactionNotActive(txn.version));
        }
        self.current_version += 1;
        let version = self.current_version;
        self.session_txn = Some(SessionTxn { version, ..SessionTxn::default() });
        Ok(version)
    }

    /// How long a session transaction may stay open before it is rolled back
    /// (#1200 step 6b). It holds the writer's lock, so every other reader and
    /// writer waits on it: an abandoned one would stop the server. Set with
    /// `SAMYAMA_TX_TIMEOUT_SECS`; 30 seconds by default.
    pub fn session_transaction_timeout() -> std::time::Duration {
        std::env::var("SAMYAMA_TX_TIMEOUT_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&secs| secs > 0)
            .map(std::time::Duration::from_secs)
            .unwrap_or(std::time::Duration::from_secs(30))
    }

    /// The version an open session transaction records its writes at.
    pub fn session_transaction_version(&self) -> Option<u64> {
        self.session_txn.as_ref().map(|txn| txn.version)
    }

    /// Check that every node and relationship a batch names exists, then hand
    /// it to the signal overlay. The caller holds the store's lock, so none can
    /// be deleted in between.
    pub fn ingest_signals(
        &self,
        signals: &[super::signals::SignalTickInput],
        kinematics: &[super::signals::KinematicTickInput],
    ) -> Result<super::signals::SignalIngestReport, SignalIngestError> {
        let node = |id: u64| match self.has_node(NodeId::new(id)) {
            true => Ok(()),
            false => Err(SignalIngestError::NotFound(format!("there is no node {id}"))),
        };
        let edge = |id: u64| match self.has_edge(EdgeId::new(id)) {
            true => Ok(()),
            false => Err(SignalIngestError::NotFound(format!("there is no relationship {id}"))),
        };
        // A malformed batch is that first, whatever it names.
        super::signals::check_batch(signals, kinematics).map_err(SignalIngestError::Invalid)?;
        for tick in signals {
            match SignalEntity::parse(&tick.entity_type, tick.entity_id)
                .map_err(SignalIngestError::Invalid)?
            {
                SignalEntity::Node(id) => node(id.as_u64())?,
                SignalEntity::Edge(id) => edge(id.as_u64())?,
            }
        }
        for tick in kinematics {
            node(tick.entity_id)?;
            edge(tick.carrier_edge_id)?;
        }
        self.signals.ingest_batch(signals, kinematics).map_err(SignalIngestError::Invalid)
    }

    /// Drop what a deleted entity recorded, now or when the open transaction
    /// commits. Its id is reused.
    fn forget_signals(&mut self, entity: SignalEntity) {
        if !self.signals.is_used() {
            return;
        }
        self.bump_epoch();
        match &mut self.session_txn {
            Some(txn) => txn.deleted_signals.push(entity),
            None => self.signals.forget(entity),
        }
    }

    /// COMMIT: keep everything the transaction wrote and stop recording.
    pub fn commit_session_transaction(&mut self) -> GraphResult<u64> {
        let txn = self.session_txn.take().ok_or(GraphError::TransactionNotFound(0))?;
        // The ids it freed stay free now that nothing can put them back.
        self.free_node_ids.extend(txn.freed_node_ids);
        self.free_edge_ids.extend(txn.freed_edge_ids);
        for id in txn.deleted_beliefs {
            self.bitemporal.forget_edge(id);
        }
        for entity in txn.deleted_signals {
            self.signals.forget(entity);
        }
        Ok(txn.version)
    }

    /// Run one write statement so that it lands whole or not at all (#1593).
    ///
    /// The statement runs as a session transaction of its own: on `Err` it is
    /// rolled back, and what it journalled for persistence is dropped with it,
    /// since none of it reached disk; on `Ok` it is committed and the undo
    /// history it recorded is collected, because nothing can read at the
    /// version before it once it is over.
    ///
    /// Inside a transaction the caller already opened, `body` just runs: that
    /// transaction is the unit of atomicity, and ROLLBACK undoes the statement
    /// along with the rest of it.
    pub fn atomically<T, E>(
        &mut self,
        body: impl FnOnce(&mut Self) -> Result<T, E>,
    ) -> Result<T, E> {
        if self.session_txn.is_some() || self.begin_session_transaction().is_err() {
            return body(self);
        }
        let journalled = self.write_log.as_ref().map(Vec::len);
        let tally = self.admission_births;
        let outcome = body(self);
        match outcome {
            Ok(_) => {
                let _ = self.commit_session_transaction();
                self.gc_auto();
            }
            Err(_) => {
                let _ = self.rollback_session_transaction();
                if let (Some(log), Some(len)) = (&mut self.write_log, journalled) {
                    log.truncate(len);
                }
                self.admission_births = tally;
            }
        }
        outcome
    }

    /// ROLLBACK: put the store back as it was when the transaction began.
    ///
    /// In order: what it deleted (nodes before the relationships that need
    /// them), then every write recorded at its version, undone newest first
    /// through the ordinary setters so the indexes and the catalog stay in
    /// step, then whatever it created. The history it wrote goes with it, and
    /// so does the version.
    pub fn rollback_session_transaction(&mut self) -> GraphResult<()> {
        let txn = self.session_txn.take().ok_or(GraphError::TransactionNotFound(0))?;
        self.bump_epoch();
        let version = txn.version;
        // Released before the restore below, which takes back the ids of
        // everything it puts back; what is left were ids of entities the
        // transaction both created and deleted.
        self.free_node_ids.extend(txn.freed_node_ids);
        self.free_edge_ids.extend(txn.freed_edge_ids);
        for id in txn.superseded.iter().rev() {
            self.bitemporal.drop_last_belief(*id);
        }

        for (node, properties) in txn.deleted_nodes {
            let id = node.id;
            let labels: Vec<Label> = node.labels.iter().cloned().collect();
            self.insert_recovered_node(node);
            let idx = id.as_u64() as usize;
            for (key, value) in properties {
                // Back into the indexes `delete_node` took it out of (#542).
                for label in &labels {
                    self.property_index
                        .index_insert(label, &key, value.clone(), id);
                    self.property_index
                        .constraint_insert(label, &key, value.clone(), id);
                }
                self.node_columns.set_property(idx, &key, value);
            }
            // `insert_recovered_node` restores the label index, not the catalog
            // counts `delete_node` decremented.
            for label in &labels {
                self.catalog.on_label_added(label);
            }
            self.free_node_ids.retain(|&free| free != id.as_u64());
        }
        for mut edge in txn.deleted_edges {
            let id = edge.id;
            let (source, target) = (edge.source, edge.target);
            let edge_type = edge.edge_type.clone();
            // The properties go to the column, which is where a relationship's
            // values live since #545; the recovery path would put them in the row.
            let properties = std::mem::take(&mut edge.properties);
            if self.insert_recovered_edge(edge).is_err() {
                continue;
            }
            let idx = id.as_u64() as usize;
            for (key, value) in properties {
                self.edge_columns.set_property(idx, &key, value);
            }
            let src_labels: Vec<Label> =
                self.get_node(source).map(|n| n.labels.iter().cloned().collect()).unwrap_or_default();
            let tgt_labels: Vec<Label> =
                self.get_node(target).map(|n| n.labels.iter().cloned().collect()).unwrap_or_default();
            self.catalog.on_edge_created(source, &src_labels, &edge_type, target, &tgt_labels);
            self.free_edge_ids.retain(|&free| free != id.as_u64());
        }

        // The entries are still in place while this runs, so the setters record
        // no new history: each key already has an entry at this version.
        let nodes: Vec<NodeId> = self.node_history.keys().copied().collect();
        for id in nodes {
            let entries: Vec<NodeUndo> = match self.node_history.get(&id) {
                Some(history) => {
                    history.undo.iter().rev().take_while(|e| e.at() == version).cloned().collect()
                }
                None => continue,
            };
            for entry in entries {
                match entry {
                    NodeUndo::Property { key, old: Some(value), .. } => {
                        let _ = self.set_node_property("default", id, key, value);
                    }
                    NodeUndo::Property { key, old: None, .. } => self.remove_node_property(id, &key),
                    NodeUndo::Label { label, had: true, .. } => {
                        let _ = self.add_label_to_node_inner("default", id, label, false);
                    }
                    NodeUndo::Label { label, had: false, .. } => {
                        let _ = self.remove_label_from_node(id, &label);
                    }
                }
            }
        }
        let edges: Vec<EdgeId> = self.edge_history.keys().copied().collect();
        for id in edges {
            let entries: Vec<EdgeUndo> = match self.edge_history.get(&id) {
                Some(history) => {
                    history.undo.iter().rev().take_while(|e| e.at() == version).cloned().collect()
                }
                None => continue,
            };
            for entry in entries {
                match entry {
                    EdgeUndo::Property { key, old: Some(value), .. } => {
                        self.set_edge_property_sparse(id, key, value)
                    }
                    EdgeUndo::Property { key, old: None, .. } => self.remove_edge_property(id, &key),
                    EdgeUndo::Map { old, .. } => {
                        let now: Vec<String> = self.edge_properties_merged(id).into_keys().collect();
                        for key in now {
                            if !old.contains_key(&key) {
                                self.remove_edge_property(id, &key);
                            }
                        }
                        for (key, value) in old {
                            self.set_edge_property_sparse(id, key, value);
                        }
                    }
                }
            }
        }

        let born_nodes: Vec<NodeId> = self
            .node_history
            .iter()
            .filter(|(_, h)| h.born == Some(version))
            .map(|(id, _)| *id)
            .collect();
        for id in born_nodes {
            let _ = self.delete_node("default", id);
        }
        let born_edges: Vec<EdgeId> = self
            .edge_history
            .iter()
            .filter(|(_, h)| h.born == Some(version))
            .map(|(id, _)| *id)
            .collect();
        for id in born_edges {
            let _ = self.delete_edge(id);
        }

        for history in self.node_history.values_mut() {
            history.undo.retain(|e| e.at() != version);
        }
        self.node_history.retain(|_, h| h.born.is_some() || !h.undo.is_empty());
        for history in self.edge_history.values_mut() {
            history.undo.retain(|e| e.at() != version);
        }
        self.edge_history.retain(|_, h| h.born.is_some() || !h.undo.is_empty());
        // What a checkpoint recorded at this version describes writes that no
        // longer happened (#2093). While one is pinned a deleted entity keeps
        // its history, so the ones this transaction created and the rollback
        // deleted would keep a birth at a version that is about to be reused.
        self.checkpoints.forget_version(version);
        if self.checkpoints.is_pinned() {
            let dead: Vec<NodeId> = self
                .node_history
                .iter()
                .filter(|(id, h)| h.born == Some(version) && self.get_node(**id).is_none())
                .map(|(id, _)| *id)
                .collect();
            for id in dead {
                self.node_history.remove(&id);
            }
            let dead: Vec<EdgeId> = self
                .edge_history
                .iter()
                .filter(|(id, h)| h.born == Some(version) && self.get_edge(**id).is_none())
                .map(|(id, _)| *id)
                .collect();
            for id in dead {
                self.edge_history.remove(&id);
            }
        }

        // What the transaction both created and deleted is not coming back.
        for entity in txn.deleted_signals {
            let exists = match entity {
                SignalEntity::Node(id) => self.has_node(id),
                SignalEntity::Edge(id) => self.has_edge(id),
            };
            if !exists {
                self.signals.forget(entity);
            }
        }

        self.current_version = version - 1;
        Ok(())
    }

    /// Begin a new transaction with the specified isolation level.
    /// Returns the transaction ID.
    pub fn begin_transaction(&mut self, isolation: IsolationLevel) -> TxnId {
        let txn_id = self.next_txn_id;
        self.next_txn_id += 1;
        let txn = Transaction {
            id: txn_id,
            isolation,
            status: TxnStatus::Active,
            start_version: self.current_version,
            commit_version: None,
            node_write_set: HashSet::new(),
            edge_write_set: HashSet::new(),
            node_writes: HashMap::new(),
            created_nodes: Vec::new(),
        };
        self.active_transactions.insert(txn_id, txn);
        txn_id
    }

    /// Get a node visible to the given transaction, respecting its isolation level.
    /// - ReadCommitted: returns the latest committed version.
    /// - SnapshotIsolation: returns the version at txn start.
    ///
    /// Over that, the transaction's own buffered writes and the nodes it
    /// created: a transaction reads its own writes, and nobody else does until
    /// it commits (#1200 step 4).
    pub fn get_node_for_txn(&self, txn_id: TxnId, node_id: NodeId) -> Option<Node> {
        let txn = self.active_transactions.get(&txn_id)?;
        let read_version = match txn.isolation {
            IsolationLevel::ReadCommitted => self.current_version,
            IsolationLevel::SnapshotIsolation => txn.start_version,
        };
        let mut node = match txn.created_nodes.iter().find(|(id, _)| *id == node_id) {
            Some((_, labels)) => {
                let mut fresh = Node::with_labels(node_id, labels.iter().cloned());
                fresh.version = read_version;
                fresh
            }
            None => self.get_node_at_version(node_id, read_version)?,
        };
        if let Some(writes) = txn.node_writes.get(&node_id) {
            for (key, value) in writes {
                match value {
                    Some(v) => {
                        node.properties.insert(key.clone(), v.clone());
                    }
                    None => {
                        node.properties.remove(key);
                    }
                }
            }
        }
        Some(node)
    }

    /// Get an edge visible to the given transaction, respecting its isolation level.
    pub fn get_edge_for_txn(&self, txn_id: TxnId, edge_id: EdgeId) -> Option<Edge> {
        let txn = self.active_transactions.get(&txn_id)?;
        let read_version = match txn.isolation {
            IsolationLevel::ReadCommitted => self.current_version,
            IsolationLevel::SnapshotIsolation => txn.start_version,
        };
        self.get_edge_at_version(edge_id, read_version)
    }

    /// Record a node write in the transaction's write set.
    pub fn txn_write_node(&mut self, txn_id: TxnId, node_id: NodeId) {
        if let Some(txn) = self.active_transactions.get_mut(&txn_id) {
            txn.node_write_set.insert(node_id);
        }
    }

    /// Record an edge write in the transaction's write set.
    pub fn txn_write_edge(&mut self, txn_id: TxnId, edge_id: EdgeId) {
        if let Some(txn) = self.active_transactions.get_mut(&txn_id) {
            txn.edge_write_set.insert(edge_id);
        }
    }

    /// The transaction, if it exists and is still open.
    fn active_txn(&self, txn_id: TxnId) -> GraphResult<&Transaction> {
        let txn = self
            .active_transactions
            .get(&txn_id)
            .ok_or(GraphError::TransactionNotFound(txn_id))?;
        if txn.status != TxnStatus::Active {
            return Err(GraphError::TransactionNotActive(txn_id));
        }
        Ok(txn)
    }

    /// Set a node property inside a transaction; `Null` removes it, as on the
    /// store (#952).
    ///
    /// Buffered, not written: no other reader sees it until the commit, which
    /// applies it at a new version, and an abort drops it (#1200 step 4). The
    /// transaction reads it back through `get_node_for_txn`.
    pub fn txn_set_node_property(
        &mut self,
        txn_id: TxnId,
        node_id: NodeId,
        key: impl Into<String>,
        value: impl Into<PropertyValue>,
    ) -> GraphResult<()> {
        let key = key.into();
        let value = value.into();
        if !property_is_storable(&value) {
            return Err(GraphError::ConstraintViolation(format!(
                "InvalidPropertyType: `{key}` cannot hold a map inside a list. \
                 A property is a scalar or a list of scalars. Use one property per map \
                 field instead, or store the map as a JSON string."
            )));
        }
        let txn = self.active_txn(txn_id)?;
        let created_here = txn.created_nodes.iter().any(|(id, _)| *id == node_id);
        if !created_here && self.get_node(node_id).is_none() {
            return Err(GraphError::NodeNotFound(node_id));
        }
        let txn = self.active_transactions.get_mut(&txn_id).expect("checked above");
        let value = (!matches!(value, PropertyValue::Null)).then_some(value);
        txn.node_writes.entry(node_id).or_default().insert(key, value);
        txn.node_write_set.insert(node_id);
        Ok(())
    }

    /// Create a node inside a transaction. The id is reserved now and is what
    /// the node has after commit; until then only this transaction sees the
    /// node, and a snapshot taken before the commit never does (#1200 step 4).
    pub fn txn_create_node(
        &mut self,
        txn_id: TxnId,
        labels: impl IntoIterator<Item = Label>,
    ) -> GraphResult<NodeId> {
        self.active_txn(txn_id)?;
        let node_id = self.allocate_node_id();
        let txn = self.active_transactions.get_mut(&txn_id).expect("checked above");
        txn.created_nodes.push((node_id, labels.into_iter().collect()));
        txn.node_write_set.insert(node_id);
        Ok(node_id)
    }

    /// Apply a committing transaction's buffer at the current version.
    ///
    /// All or nothing. On the first error what was applied is put back and the
    /// created nodes are removed, so a failed commit leaves the current state
    /// as it was. Transactions carry no tenant, so index events go to
    /// `"default"`, as writes made through the store's tests do.
    fn apply_txn_writes(
        &mut self,
        created: Vec<(NodeId, Vec<Label>)>,
        writes: HashMap<NodeId, HashMap<String, Option<PropertyValue>>>,
    ) -> GraphResult<()> {
        let mut inserted: Vec<NodeId> = Vec::new();
        for (id, labels) in created {
            self.insert_node_with_labels(id, labels);
            inserted.push(id);
        }
        let mut replaced: Vec<(NodeId, String, Option<PropertyValue>)> = Vec::new();
        let mut result = Ok(());
        'apply: for (id, props) in writes {
            for (key, value) in props {
                let old = self.node_property(id, &key);
                let step = match value {
                    Some(v) => self.set_node_property("default", id, key.clone(), v),
                    None if self.get_node(id).is_none() => Err(GraphError::NodeNotFound(id)),
                    None => {
                        self.remove_node_property(id, &key);
                        Ok(())
                    }
                };
                if let Err(e) = step {
                    result = Err(e);
                    break 'apply;
                }
                replaced.push((id, key, old));
            }
        }
        if result.is_err() {
            for (id, key, old) in replaced.into_iter().rev() {
                match old {
                    Some(v) => {
                        let _ = self.set_node_property("default", id, key, v);
                    }
                    None => self.remove_node_property(id, &key),
                }
            }
            for id in inserted.into_iter().rev() {
                let _ = self.delete_node("default", id);
            }
        }
        result
    }

    /// Commit a transaction. Returns Err if a write conflict is detected (first-writer-wins).
    ///
    /// Conflict detection: for each entity in the write set, check if it was committed
    /// by another transaction after this transaction started. If so, abort.
    pub fn commit_transaction(&mut self, txn_id: TxnId) -> GraphResult<u64> {
        self.bump_epoch();
        let txn = self.active_transactions.get(&txn_id)
            .ok_or_else(|| GraphError::TransactionNotFound(txn_id))?
            .clone();

        if txn.status != TxnStatus::Active {
            return Err(GraphError::TransactionNotActive(txn_id));
        }

        // Write conflict detection: first-writer-wins
        for &nid in &txn.node_write_set {
            if let Some(&committed_at) = self.node_last_commit.get(&nid) {
                if committed_at > txn.start_version {
                    // Another transaction committed a write to this node after we started
                    self.active_transactions.get_mut(&txn_id).unwrap().status = TxnStatus::Aborted;
                    return Err(GraphError::WriteConflict(format!(
                        "Node {} was modified by another transaction (committed at version {}, txn started at {})",
                        nid.as_u64(), committed_at, txn.start_version
                    )));
                }
            }
        }
        for &eid in &txn.edge_write_set {
            if let Some(&committed_at) = self.edge_last_commit.get(&eid) {
                if committed_at > txn.start_version {
                    self.active_transactions.get_mut(&txn_id).unwrap().status = TxnStatus::Aborted;
                    return Err(GraphError::WriteConflict(format!(
                        "Edge {} was modified by another transaction (committed at version {}, txn started at {})",
                        eid.as_u64(), committed_at, txn.start_version
                    )));
                }
            }
        }

        // No conflicts. The buffer is applied at a new version, so a snapshot
        // taken before it reads the replaced values through the undo log, and
        // a node created here is born at it (#1200 step 4).
        self.current_version += 1;
        let commit_version = self.current_version;

        let (created, writes) = match self.active_transactions.get_mut(&txn_id) {
            Some(t) => (std::mem::take(&mut t.created_nodes), std::mem::take(&mut t.node_writes)),
            None => (Vec::new(), HashMap::new()),
        };
        if let Err(e) = self.apply_txn_writes(created, writes) {
            if let Some(t) = self.active_transactions.get_mut(&txn_id) {
                t.status = TxnStatus::Aborted;
            }
            return Err(e);
        }

        // Update last-commit tracking for all written entities
        for &nid in &txn.node_write_set {
            self.node_last_commit.insert(nid, commit_version);
        }
        for &eid in &txn.edge_write_set {
            self.edge_last_commit.insert(eid, commit_version);
        }

        // Mark transaction as committed
        if let Some(t) = self.active_transactions.get_mut(&txn_id) {
            t.status = TxnStatus::Committed;
            t.commit_version = Some(commit_version);
        }

        Ok(commit_version)
    }

    /// Abort a transaction: ROLLBACK. Its writes were only ever buffered, so
    /// dropping the buffer undoes them, and the ids reserved for nodes it
    /// created go back to the free list (#1200 step 4).
    pub fn abort_transaction(&mut self, txn_id: TxnId) -> GraphResult<()> {
        let txn = self.active_transactions.get_mut(&txn_id)
            .ok_or_else(|| GraphError::TransactionNotFound(txn_id))?;

        if txn.status != TxnStatus::Active {
            return Err(GraphError::TransactionNotActive(txn_id));
        }

        txn.status = TxnStatus::Aborted;
        txn.node_writes.clear();
        let reserved = std::mem::take(&mut txn.created_nodes);
        self.free_node_ids.extend(reserved.into_iter().map(|(id, _)| id.as_u64()));
        Ok(())
    }

    // ============================================================
    // MVCC Version Garbage Collection
    // ============================================================

    /// Garbage-collect old MVCC versions that are no longer needed.
    ///
    /// Removes node versions and edge version log entries with version < `min_version`.
    /// For each node, at least one version (the latest <= min_version) is always kept
    /// so that current reads still work.
    ///
    /// Returns `(nodes_pruned, edge_entries_pruned)`.
    pub fn gc_versions(&mut self, min_version: u64) -> (usize, usize) {
        // Old versions are invisible to every reader left, so dropping them
        // changes no data a query can see.
        self.bump_epoch_for_housekeeping();
        // Never past a pinned checkpoint or an active SnapshotEpochPin (#2093, #2590).
        let min_version = match self.checkpoints.oldest() {
            Some(pinned) => min_version.min(pinned),
            None => min_version,
        };
        let min_version = match self.snapshot_pins.min_pinned() {
            Some(pinned) => min_version.min(pinned),
            None => min_version,
        };
        let mut nodes_pruned = 0usize;
        let mut edges_pruned = 0usize;

        // Node history. An entry at version `at` is undone only by a read before
        // `at`, and no reader is left below `min_version`, so every entry at or
        // below it goes; so does a birth at or below it (#1200).
        for history in self.node_history.values_mut() {
            let drop = history.undo.partition_point(|e| e.at() <= min_version);
            if drop > 0 {
                history.pruned_to = history.pruned_to.max(history.undo[drop - 1].at());
                history.undo.drain(..drop);
                nodes_pruned += drop;
            }
            if history.born.is_some_and(|b| b <= min_version) {
                history.born = None;
            }
        }
        self.node_history.retain(|_, h| h.born.is_some() || !h.undo.is_empty());

        // Relationship history, by the same rule (#1200 step 5).
        for history in self.edge_history.values_mut() {
            let drop = history.undo.partition_point(|e| e.at() <= min_version);
            if drop > 0 {
                history.pruned_to = history.pruned_to.max(history.undo[drop - 1].at());
                history.undo.drain(..drop);
                edges_pruned += drop;
            }
            if history.born.is_some_and(|b| b <= min_version) {
                history.born = None;
            }
        }
        self.edge_history.retain(|_, h| h.born.is_some() || !h.undo.is_empty());

        // Clean up completed/aborted transactions older than min_version
        self.active_transactions.retain(|_, txn| {
            txn.status == TxnStatus::Active || txn.start_version >= min_version
        });

        (nodes_pruned, edges_pruned)
    }

    /// Compute the safe GC watermark: the minimum start_version across all active transactions.
    /// Versions below this watermark are safe to garbage-collect.
    /// Returns `current_version` if no active transactions exist.
    pub fn gc_watermark(&self) -> u64 {
        let txn_min = self
            .active_transactions
            .values()
            .filter(|txn| txn.status == TxnStatus::Active)
            .map(|txn| txn.start_version)
            .min();
        let pin_min = self.snapshot_pins.min_pinned();
        match (txn_min, pin_min) {
            (Some(a), Some(b)) => a.min(b),
            (Some(a), None) => a,
            (None, Some(b)) => b,
            (None, None) => self.current_version,
        }
    }

    /// Run GC using the safe watermark (respects active transactions).
    /// Returns `(nodes_pruned, edge_entries_pruned)`.
    pub fn gc_auto(&mut self) -> (usize, usize) {
        let watermark = self.gc_watermark();
        self.gc_versions(watermark)
    }

    /// Clear all data from the graph
    pub fn clear(&mut self) {
        self.invalidate_statistics_cache();
        self.structure_log.rewritten();
        self.snapshot_sources.clear();
        self.snapshot_sources_stale = false;
        self.structure_registry.clear();
        self.icon_style = None;
        self.icon_style_source = "none";
        self.nodes.clear();
        self.edge_type_table.clear();
        self.edge_type_to_id.clear();
        self.edge_type_ids.clear();
        self.edge_endpoints.clear();
        self.edge_properties.clear();
        self.edge_history.clear();
        self.node_history.clear();
        self.session_txn = None;
        self.checkpoints = checkpoint::Checkpoints::default();
        self.outgoing.clear();
        self.incoming.clear();
        self.buffer_edge_count = 0;
        self.frozen_outgoing.clear();
        self.frozen_incoming.clear();
        self.free_node_ids.clear();
        self.free_edge_ids.clear();
        self.frozen_edge_watermark = 0;
        self.frozen_dead_edges = 0;
        self.label_index.clear();
        self.edge_type_index.clear();
        self.vector_index = Arc::new(VectorIndexManager::new());
        self.property_index = Arc::new(IndexManager::new());
        self.hierarchy_index = Arc::new(HierarchyIndexManager::new());
        // A projection is a copy of data that `clear` just removed.
        self.graph_projections = Arc::new(crate::graph::projection::GraphProjections::new());
        // Materialized feature values name nodes `clear` just removed.
        self.features = Arc::new(crate::graph::feature::FeatureRegistry::new());
        // Rules go with the constraints, and beliefs name relationships that
        // are gone.
        self.bitemporal = Arc::new(super::bitemporal::BiTemporalStore::new());
        self.signals.clear();
        self.retention.clear();
        self.subgraphs.clear();
        self.node_columns = ColumnStore::new();
        self.edge_columns = ColumnStore::new();
        self.next_node_id = 1;
        self.next_edge_id = 1;
        self.catalog.clear();
    }

    // ============================================================
    // Event Handling
    // ============================================================

    /// The `PropertySet` index update, taking borrowed arguments.
    ///
    /// `handle_index_event` needs an owned `IndexEvent` because the same type
    /// crosses a channel to any subscriber. On the local path there is no
    /// channel, and building one cost a tenant `String` the handler discards
    /// (`tenant_id: _`), a `Vec<Label>` of cloned label strings, and clones of
    /// the key and value -- per property set, on every bulk load (#491).
    fn apply_property_set(
        &self,
        id: NodeId,
        labels: &std::collections::HashSet<Label>,
        key: &str,
        old_value: Option<&PropertyValue>,
        new_value: &PropertyValue,
    ) {
        self.apply_property_set_readback(id, labels, key, old_value, new_value);
        if let Some(vec) = new_value.to_vector() {
            for label in labels {
                let _ = self.vector_index.add_vector(label.as_str(), key, id, &vec);
            }
        } else if old_value.is_some_and(|v| v.to_vector().is_some()) {
            // A vector overwritten by something that is not one leaves the
            // index; a new vector supersedes the old in `add` (#1968).
            for label in labels {
                self.vector_index.remove_from(label.as_str(), Some(key), id);
            }
        }
    }

    /// The indexes a statement can read back **within itself**, maintained on
    /// the writing thread.
    ///
    /// *This is the criterion for which side of the channel a new index belongs
    /// on: can an operator in the same statement read it?* If it can, it is
    /// maintained here, synchronously, or the statement answers from an index
    /// that does not yet contain its own writes -- `MERGE` per CSV row read a
    /// property index that was still empty and created a duplicate for every
    /// row (#1467). If it cannot, it belongs on the channel, where its cost is
    /// somebody else's thread.
    ///
    /// - **Property index** -- `MERGE` and an index-backed `MATCH` read it. Here.
    /// - **Full-text** -- `db.index.fulltext.queryNodes` reads it, and nothing
    ///   else maintains it at all: the channel never carried a full-text event,
    ///   so on a store with a subscriber a search returned nothing for a
    ///   document that existed. Here.
    /// - **Vector (HNSW)** -- nothing reads it back mid-statement, and an insert
    ///   is a graph descent with distance computations at every level: 10,000
    ///   768-dimension writes ran 1.8x slower with it on the write path. On the
    ///   channel.
    fn apply_property_set_readback(
        &self,
        id: NodeId,
        labels: &std::collections::HashSet<Label>,
        key: &str,
        old_value: Option<&PropertyValue>,
        new_value: &PropertyValue,
    ) {
        if let Some(old) = old_value {
            for label in labels {
                self.property_index.index_remove(label, key, old, id);
            }
        }
        for label in labels {
            self.property_index.index_insert(label, key, new_value.clone(), id);
        }
        // Point indexes on the same choke point (#1618): a value that is not
        // a point removes the node from the index.
        if !self.point_index.is_empty() {
            for label in labels {
                self.point_index.on_property_set(label.as_str(), key, id, Some(new_value));
            }
        }
        // Full-text maintenance on the same choke point as the property
        // index. A full-text index maintained from the callers of
        // this function instead would go stale at whichever caller was
        // forgotten, and a stale inverted index does not report anything --
        // it returns a document that no longer holds the word.
        if !self.fulltext.is_empty() {
            match new_value {
                PropertyValue::String(text) => {
                    for label in labels {
                        self.fulltext.on_property_set(label.as_str(), key, id, text);
                    }
                }
                // A property that stops being a string stops being indexable,
                // and leaving the old text in is the same silent staleness.
                _ => {
                    for label in labels {
                        self.fulltext.on_property_removed(label.as_str(), key, id);
                    }
                }
            }
        }
    }

    // ============================================================
    // Index catalog: what the three index registries declare (#1477)
    // ============================================================

    /// Record that an index was created or dropped, so the next persist writes
    /// the catalog.
    ///
    /// Takes `&self` because the vector registry is behind an `Arc` and is
    /// mutated through a shared reference, and because the persist site reads
    /// the store immutably.
    pub fn mark_index_catalog_changed(&self) {
        self.index_catalog_dirty
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Is there an index change that has not reached disk?
    pub fn index_catalog_is_dirty(&self) -> bool {
        self.index_catalog_dirty
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Clear the flag. Called only after the catalog has been written, never
    /// before: clearing first and failing the write loses the definition with
    /// nothing to say it happened.
    pub fn clear_index_catalog_dirty(&self) {
        self.index_catalog_dirty
            .store(false, std::sync::atomic::Ordering::Relaxed);
    }

    /// Set `label`'s retention rule, replacing any it had (#2217). Returns
    /// the rule it replaced.
    pub fn set_retention(
        &mut self,
        label: &str,
        rule: crate::graph::retention::RetentionRule,
    ) -> Option<crate::graph::retention::RetentionRule> {
        let old = self.retention.insert(label.to_string(), rule);
        if old != Some(rule) {
            // A cached `db.retention.list` must not outlive the rule it shows.
            self.bump_epoch();
            self.mark_index_catalog_changed();
        }
        old
    }

    /// Remove `label`'s retention rule. Returns it, or `None` if it had none.
    pub fn drop_retention(&mut self, label: &str) -> Option<crate::graph::retention::RetentionRule> {
        let old = self.retention.remove(label);
        if old.is_some() {
            self.bump_epoch();
            self.mark_index_catalog_changed();
        }
        old
    }

    /// Define a named subgraph (#337). Refuses a name already in use: a
    /// definition is replaced by dropping it first, so a typo cannot silently
    /// rewrite a view other callers depend on.
    pub fn create_subgraph(
        &mut self,
        definition: crate::graph::subgraph::SubgraphDefinition,
    ) -> Result<Arc<crate::graph::subgraph::SubgraphScope>, String> {
        let scope = Arc::new(crate::graph::subgraph::SubgraphScope::compile(definition)?);
        if self.subgraphs.contains_key(scope.name()) {
            return Err(format!("subgraph '{}' already exists; drop it first to redefine it", scope.name()));
        }
        self.subgraphs.insert(scope.name().to_string(), Arc::clone(&scope));
        // A cached scoped answer must not outlive the definition it used.
        self.bump_epoch();
        self.mark_index_catalog_changed();
        Ok(scope)
    }

    /// Remove a named subgraph. The data it viewed is untouched. Returns the
    /// definition, or `None` if there was none by that name.
    pub fn drop_subgraph(&mut self, name: &str) -> Option<Arc<crate::graph::subgraph::SubgraphScope>> {
        let old = self.subgraphs.remove(name);
        if old.is_some() {
            self.bump_epoch();
            self.mark_index_catalog_changed();
        }
        old
    }

    /// The named subgraph called `name`, if there is one.
    pub fn subgraph(&self, name: &str) -> Option<Arc<crate::graph::subgraph::SubgraphScope>> {
        self.subgraphs.get(name).cloned()
    }

    /// Every named subgraph, by name.
    pub fn subgraphs(&self) -> impl Iterator<Item = &Arc<crate::graph::subgraph::SubgraphScope>> {
        self.subgraphs.values()
    }

    /// Every label's retention rule, by label.
    pub fn retention_rules(&self) -> &crate::graph::retention::RetentionRules {
        &self.retention
    }

    /// Delete every node the retention rules no longer cover at `now_ms`,
    /// with its relationships, and return how many nodes went (#2217).
    ///
    /// Each deletion is journalled like any other, so a caller with the
    /// write log enabled persists the sweep the way it persists a statement.
    pub fn sweep_retention(&mut self, tenant_id: &str, now_ms: i64) -> usize {
        if self.retention.is_empty() {
            return 0;
        }
        let doomed = crate::graph::retention::expired(self, &self.retention, now_ms);
        doomed
            .into_iter()
            .filter(|id| self.delete_node(tenant_id, *id).is_ok())
            .count()
    }

    /// The replies remembered for keyed writes (#2176).
    pub fn idempotency(&self) -> &crate::idempotency::IdempotencyLog {
        &self.idempotency
    }

    /// The replies remembered for keyed writes, to record one (#2176).
    pub fn idempotency_mut(&mut self) -> &mut crate::idempotency::IdempotencyLog {
        &mut self.idempotency
    }

    /// Every index declaration in the store, in the order `SHOW INDEXES` sorts
    /// them.
    ///
    /// Read from the same three registries `ShowIndexesOperator` reads, so what
    /// is persisted is by construction what the user was shown. The contents are
    /// deliberately absent — see `crate::index::catalog`.
    pub fn index_catalog(&self) -> crate::index::catalog::IndexCatalog {
        use crate::index::catalog::{IndexCatalog, IndexDefinition};
        let mut definitions: Vec<IndexDefinition> = self
            .property_index
            .list_indexes()
            .into_iter()
            .map(|(label, property)| IndexDefinition::Property {
                label: label.as_str().to_string(),
                property,
            })
            .collect();
        definitions.extend(
            self.property_index
                .list_constraints()
                .into_iter()
                .map(|(label, property)| IndexDefinition::UniqueConstraint {
                    label: label.as_str().to_string(),
                    property,
                }),
        );
        definitions.extend(
            self.property_index
                .list_upsert_constraints()
                .into_iter()
                .map(
                    |(label, property)| IndexDefinition::UniqueConstraintUpsert {
                        label: label.as_str().to_string(),
                        property,
                    },
                ),
        );
        definitions.extend(self.fulltext.listing().into_iter().map(
            |(name, label, property)| IndexDefinition::FullText { name, label, property },
        ));
        definitions.extend(self.vector_index.definitions());
        definitions.extend(self.point_index.listing().into_iter().map(
            |(name, label, property)| IndexDefinition::Point { name, label, property },
        ));
        definitions.extend(self.retention.iter().map(|(label, rule)| IndexDefinition::Retention {
            label: label.clone(),
            max_age_ms: rule.max_age_ms,
            max_records: rule.max_records,
        }));
        definitions.extend(self.subgraphs.values().map(|scope| {
            let d = scope.definition();
            IndexDefinition::Subgraph {
                name: d.name.clone(),
                labels: d.labels.clone(),
                edge_types: d.edge_types.clone(),
                predicates: d.predicates.iter().map(|(l, p)| (l.clone(), p.clone())).collect(),
            }
        }));
        // Hierarchy indexes (ADR-035), which until #2254 were the one structure
        // the index contract names that a restart forgot.
        definitions.extend(self.hierarchy_index.specs().into_iter().map(|spec| {
            let (measure_label, measure_property) = match spec.measure {
                Some(m) => (m.label.map(|l| l.as_str().to_string()), Some(m.property)),
                None => (None, None),
            };
            IndexDefinition::Hierarchy {
                name: spec.name,
                edge_types: spec.edge_types.iter().map(|t| t.as_str().to_string()).collect(),
                reverse: spec.reverse,
                measure_label,
                measure_property,
                ops: spec.ops.iter().map(|o| o.name().to_string()).collect(),
            }
        }));
        definitions.extend(self.graph_projections.list(self.data_changes()).into_iter().map(|projection| {
            IndexDefinition::Projection {
                name: projection.name,
                node_label: projection.spec.node_label,
                edge_type: projection.spec.edge_type,
                weight_property: projection.spec.weight_property,
            }
        }));
        definitions.extend(self.structure_registry.list().into_iter().map(|convention| {
            IndexDefinition::Structure { convention }
        }));
        // Sorted so two runs of the same DDL produce byte-identical records and
        // a diff of the catalog is a diff of the indexes, not of hash order.
        definitions.sort_by_key(|d| match d {
            IndexDefinition::Property { label, property } => {
                (0u8, label.clone(), property.clone(), String::new())
            }
            IndexDefinition::UniqueConstraint { label, property } => {
                (1u8, label.clone(), property.clone(), String::new())
            }
            IndexDefinition::FullText { name, label, property } => {
                (2u8, label.clone(), property.clone(), name.clone())
            }
            IndexDefinition::Vector { name, label, property, .. } => (
                3u8,
                label.clone(),
                property.clone(),
                name.clone().unwrap_or_default(),
            ),
            IndexDefinition::Point { name, label, property } => {
                (4u8, label.clone(), property.clone(), name.clone())
            }
            IndexDefinition::VectorParams { label, property, .. } => {
                (5u8, label.clone(), property.clone(), String::new())
            }
            IndexDefinition::VectorKind { label, property, .. } => {
                (6u8, label.clone(), property.clone(), String::new())
            }
            IndexDefinition::Retention { label, .. } => {
                (7u8, label.clone(), String::new(), String::new())
            }
            IndexDefinition::Subgraph { name, .. } => {
                (8u8, name.clone(), String::new(), String::new())
            }
            IndexDefinition::Hierarchy { name, .. } => {
                (9u8, name.clone(), String::new(), String::new())
            }
            IndexDefinition::Projection { name, .. } => {
                (10u8, name.clone(), String::new(), String::new())
            }
            IndexDefinition::Structure { convention } => {
                (11u8, convention.name.clone(), String::new(), String::new())
            }
            IndexDefinition::UniqueConstraintUpsert { label, property } => {
                (12u8, label.clone(), property.clone(), String::new())
            }
        });
        IndexCatalog { definitions }
    }

    /// `CREATE INDEX ON :Label(property)` — declare the index and fill it from
    /// the nodes already present.
    ///
    /// Was inlined in `CreateIndexOperator` and again in
    /// `CompositeCreateIndexOperator`, which is two places for the catalog flag
    /// to be forgotten and two copies of the columnar fallback. Returns the
    /// number of entries backfilled, as `create_fulltext_index` does.
    pub fn create_property_index(&mut self, label: &Label, property: &str) -> usize {
        // A new index changes the plan, not the answer — but `EXPLAIN` is a
        // query whose result this does change, and the cost of a bump here is
        // one statement's cache.
        self.bump_epoch();
        self.property_index
            .create_index(label.clone(), property.to_string());
        self.mark_index_catalog_changed();

        // Both tiers: a node loaded from a snapshot holds its properties in the
        // column store and has an empty row copy (#545), so reading only
        // `node.properties` indexes a graph built by CREATE and misses one that
        // was imported.
        let mut entries = Vec::new();
        //
        // Through `node_property`, column first: reading the row first indexed a
        // value the row still held after a store write had replaced it in the
        // column, so the index disagreed with every read (#2000).
        for node in self.get_nodes_by_label(label) {
            if let Some(val) = self.node_property(node.id, property) {
                entries.push((node.id, val));
            }
        }
        let filled = entries.len();
        for (node_id, val) in entries {
            self.property_index.index_insert(label, property, val, node_id);
        }
        filled
    }

    /// `CREATE CONSTRAINT ... REQUIRE n.property IS UNIQUE` — check the rows
    /// already present, declare the constraint, and fill it from them.
    ///
    /// Returns the number of values registered, or the duplicate that makes the
    /// constraint impossible. Reads through `node_property`, not the row copy:
    /// on a restored graph the row is empty, so the check saw no values and the
    /// constraint was created over data that already violated it (#1187).
    pub fn create_unique_constraint(
        &mut self,
        label: &Label,
        property: &str,
    ) -> Result<usize, String> {
        let mut entries = Vec::new();
        let mut seen: std::collections::HashSet<PropertyValue> = std::collections::HashSet::new();
        for node in self.get_nodes_by_label(label) {
            if let Some(val) = self.node_property(node.id, property) {
                if val.is_null() {
                    continue;
                }
                if !seen.insert(val.clone()) {
                    return Err(format!(
                        "Cannot create unique constraint: duplicate value {:?} for :{}({})",
                        val,
                        label.as_str(),
                        property
                    ));
                }
                entries.push((node.id, val));
            }
        }

        self.bump_epoch();
        self.property_index
            .create_unique_constraint(label.clone(), property.to_string());
        self.mark_index_catalog_changed();

        let filled = entries.len();
        for (node_id, val) in entries {
            self.property_index
                .constraint_insert(label, property, val.clone(), node_id);
            // `create_unique_constraint` also creates the plain index; fill it
            // too, or the constraint is enforced and the predicate still scans.
            self.property_index.index_insert(label, property, val, node_id);
        }
        Ok(filled)
    }

    /// Declare what a `CREATE` that repeats a key of the unique constraint on
    /// `label.property` does: update the node holding the key (`update`), or
    /// be refused, which is the default (#2176).
    ///
    /// `CREATE CONSTRAINT ... OPTIONS {onDuplicate: 'update'}` sets it, and
    /// `OPTIONS {onDuplicate: 'error'}` puts it back. Persisted in the index
    /// catalog beside the constraint, so a restart does not quietly turn
    /// retried writes back into refusals.
    pub fn set_unique_constraint_on_duplicate(
        &mut self,
        label: &Label,
        property: &str,
        update: bool,
    ) -> Result<(), String> {
        if !self.property_index.has_unique_constraint(label, property) {
            return Err(format!(
                "no unique constraint on :{}({})",
                label.as_str(),
                property
            ));
        }
        if self
            .property_index
            .set_constraint_upsert(label, property, update)
        {
            self.bump_epoch();
            self.mark_index_catalog_changed();
        }
        Ok(())
    }

    /// The existing node a `CREATE` of `labels` with `properties` updates
    /// instead of creating a new one, or `None` to create (#2176).
    ///
    /// Only keys whose unique constraint was declared `onDuplicate: 'update'`
    /// are consulted; under any other constraint a repeated key is still
    /// refused by the write itself. Two such keys held by two different nodes
    /// are refused here: one `CREATE` updates one node and does not merge two.
    pub fn upsert_target<'a>(
        &self,
        labels: &[Label],
        properties: impl IntoIterator<Item = (&'a String, &'a PropertyValue)>,
    ) -> GraphResult<Option<NodeId>> {
        if !self.property_index.has_any_upsert_constraints() {
            return Ok(None);
        }
        let properties: Vec<(&String, &PropertyValue)> = properties.into_iter().collect();
        let mut found: Option<(NodeId, &Label, &String)> = None;
        for label in labels {
            for &(key, value) in &properties {
                if value.is_null() || !self.property_index.is_upsert_constraint(label, key) {
                    continue;
                }
                let Some(holder) = self.find_node_by_unique(label, key, value)? else {
                    continue;
                };
                match found {
                    None => found = Some((holder, label, key)),
                    Some((first, first_label, first_key)) if first != holder => {
                        return Err(GraphError::ConstraintViolation(format!(
                            ":{}({}) is held by node {} and :{}({}) by node {}; \
                             a CREATE updates one node, it does not merge two",
                            first_label.as_str(),
                            first_key,
                            first,
                            label.as_str(),
                            key,
                            holder
                        )));
                    }
                    Some(_) => {}
                }
            }
        }
        Ok(found.map(|(node, _, _)| node))
    }

    /// Apply a `CREATE` to the node [`upsert_target`](Self::upsert_target)
    /// returned: add the labels it lacks and set every property given, each
    /// write a new version of the node, as `SET n += {...}` would make
    /// (#2176). Properties the `CREATE` does not mention are kept.
    ///
    /// Every unique constraint the node will be under afterwards is checked
    /// before anything is written, so a refused update leaves the node as it
    /// was rather than half-updated.
    pub fn upsert_node<'a>(
        &mut self,
        tenant_id: &str,
        node_id: NodeId,
        labels: &[Label],
        properties: impl IntoIterator<Item = (&'a String, &'a PropertyValue)>,
    ) -> GraphResult<()> {
        let properties: Vec<(String, PropertyValue)> = properties
            .into_iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let held: Vec<Label> = self
            .get_node(node_id)
            .ok_or(GraphError::NodeNotFound(node_id))?
            .labels
            .iter()
            .cloned()
            .collect();
        let added: Vec<Label> = {
            let mut added: Vec<Label> = Vec::new();
            for label in labels {
                if !held.contains(label) && !added.contains(label) {
                    added.push(label.clone());
                }
            }
            added
        };

        if self.property_index.has_any_unique_constraints() {
            let mut after = self.node_properties_full(node_id);
            for (key, value) in &properties {
                if value.is_null() {
                    after.remove(key);
                } else {
                    after.insert(key.clone(), value.clone());
                }
            }
            for label in held.iter().chain(added.iter()) {
                for (key, value) in &after {
                    if !self.property_index.has_unique_constraint(label, key) {
                        continue;
                    }
                    let other = self
                        .property_index
                        .unique_constraint_holders(label, key, value)
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|&id| {
                            id != node_id
                                && self.get_node(id).is_some_and(|n| n.labels.contains(label))
                                && PropertyValue::matches_stored(self.node_property(id, key).as_ref(), value)
                        })
                        .min();
                    if let Some(other) = other {
                        return Err(GraphError::ConstraintViolation(format!(
                            ":{}({}) already has value {:?} on node {}",
                            label.as_str(),
                            key,
                            value,
                            other
                        )));
                    }
                }
            }
        }

        for label in added {
            self.add_label_to_node(tenant_id, node_id, label)?;
        }
        for (key, value) in properties {
            self.set_node_property(tenant_id, node_id, key, value)?;
        }
        Ok(())
    }

    /// The node holding `value` for `:label(property)` under a unique
    /// constraint: a lookup by external key (#542).
    ///
    /// Answered from the constraint's own index, so no node is visited but the
    /// one returned, whatever the size of the label. Without a constraint on
    /// `(label, property)` it refuses with [`GraphError::NoUniqueConstraint`]
    /// instead of scanning: a scan is neither fast nor sure to find one node,
    /// and a caller who asked for a key lookup would not see that it had
    /// become one. `CREATE CONSTRAINT FOR (n:Label) REQUIRE n.prop IS UNIQUE`
    /// first.
    ///
    /// Equality is the index's: exact, so `Integer(1)` does not find a node
    /// holding `Float(1.0)`.
    ///
    /// Each candidate is checked against the node as it stands -- alive, still
    /// carrying `label`, still holding `value` -- so an index entry some write
    /// path failed to drop answers `None`, not the wrong node. Two nodes
    /// holding the key, which only the unchecked `create_node_with_properties`
    /// can produce, is a `ConstraintViolation` rather than a pick.
    pub fn find_node_by_unique(
        &self,
        label: &Label,
        property: &str,
        value: &PropertyValue,
    ) -> GraphResult<Option<NodeId>> {
        let candidates = self
            .property_index
            .unique_constraint_holders(label, property, value)
            .ok_or_else(|| GraphError::NoUniqueConstraint {
                label: label.as_str().to_string(),
                property: property.to_string(),
            })?;
        let mut holders: Vec<NodeId> = candidates
            .into_iter()
            .filter(|&id| {
                self.get_node(id).is_some_and(|n| n.labels.contains(label))
                    && PropertyValue::matches_stored(self.node_property(id, property).as_ref(), value)
            })
            .collect();
        holders.sort();
        match holders.as_slice() {
            [] => Ok(None),
            [id] => Ok(Some(*id)),
            _ => Err(GraphError::ConstraintViolation(format!(
                ":{}({}) value {:?} is held by nodes {:?}",
                label.as_str(),
                property,
                value,
                holders
            ))),
        }
    }

    /// `DROP INDEX ON :Label(property)`.
    pub fn drop_property_index(&mut self, label: &Label, property: &str) -> bool {
        if !self.property_index.has_index(label, property) {
            return false;
        }
        self.bump_epoch();
        self.property_index.drop_index(label, property);
        self.mark_index_catalog_changed();
        true
    }

    /// Remove a uniqueness constraint while leaving its backing property index
    /// in place. A later catalog diff decides whether that index was itself
    /// introduced by the constraint and should also be dropped.
    pub fn drop_unique_constraint(&mut self, label: &Label, property: &str) -> bool {
        if !self.property_index.has_unique_constraint(label, property) {
            return false;
        }
        self.bump_epoch();
        self.property_index.drop_unique_constraint(label, property);
        self.mark_index_catalog_changed();
        true
    }

    /// Replace one index catalog family only if the live catalog still equals
    /// `expected`. This prevents a partial apply or rollback from discarding a
    /// concurrent schema change.
    pub fn replace_schema_catalog(
        &mut self,
        expected: &crate::index::catalog::IndexCatalog,
        target: &crate::index::catalog::IndexCatalog,
    ) -> Result<(), String> {
        use crate::index::catalog::IndexDefinition;
        if &self.index_catalog() != expected {
            return Err("schema catalog changed since the proposal was recorded".to_string());
        }
        let family = |definition: &IndexDefinition| match definition {
            IndexDefinition::Property { .. } | IndexDefinition::UniqueConstraint { .. } => 0,
            IndexDefinition::FullText { .. } => 1,
            IndexDefinition::Vector { .. } | IndexDefinition::VectorParams { .. } | IndexDefinition::VectorKind { .. } => 2,
            IndexDefinition::Point { .. } => 3,
            IndexDefinition::Retention { .. } => 4,
            IndexDefinition::Subgraph { .. } => 5,
            IndexDefinition::Projection { .. } => 6,
            IndexDefinition::Hierarchy { .. } => 7,
            IndexDefinition::Structure { .. } => 8,
            IndexDefinition::UniqueConstraintUpsert { .. } => 0,
        };
        let changed_families: Vec<u8> = (0..=8)
            .filter(|id| {
                let definitions = |catalog: &crate::index::catalog::IndexCatalog| {
                    catalog.definitions.iter().filter(|definition| family(definition) == *id).cloned().collect::<Vec<_>>()
                };
                definitions(expected) != definitions(target)
            })
            .collect();
        if changed_families.len() != 1 || changed_families[0] > 8 {
            return Err("this operation must change exactly one supported schema family".to_string());
        }
        // Some declarations (notably projections, hierarchy and structure
        // metadata) are held outside the ordinary index managers. Mark the
        // catalog before applying so persistence also records a partial state
        // if a manager reports an unexpected failure after mutation.
        self.mark_index_catalog_changed();

        let property_pairs = |catalog: &crate::index::catalog::IndexCatalog| {
            catalog.definitions.iter().filter_map(|definition| match definition {
                IndexDefinition::Property { label, property } => Some((label.clone(), property.clone())),
                _ => None,
            }).collect::<std::collections::BTreeSet<_>>()
        };
        let unique_pairs = |catalog: &crate::index::catalog::IndexCatalog| {
            catalog.definitions.iter().filter_map(|definition| match definition {
                IndexDefinition::UniqueConstraint { label, property } => Some((label.clone(), property.clone())),
                _ => None,
            }).collect::<std::collections::BTreeSet<_>>()
        };
        if changed_families[0] == 0 {
        let current_unique = unique_pairs(expected);
        let target_properties = property_pairs(target);
        let target_unique = unique_pairs(target);

        // Constraints first: creating one also creates its backing property
        // index, and validation fails before any destructive step is reached.
        for (label, property) in target_unique.difference(&current_unique) {
            self.create_unique_constraint(&Label::new(label), property)?;
        }
        let after_constraints = property_pairs(&self.index_catalog());
        for (label, property) in target_properties.difference(&after_constraints) {
            self.create_property_index(&Label::new(label), property);
        }
        // Upsert flags while every constraint they name still exists: the
        // flag is cleared before its constraint is dropped, set after it is made.
        // Dropping a constraint clears its flag too, so a flag removed together
        // with its constraint needs no step of its own; clearing it here first
        // is harmless and keeps this loop correct for a flag removed alone.
        let upsert_pairs = |catalog: &crate::index::catalog::IndexCatalog| {
            catalog.definitions.iter().filter_map(|definition| match definition {
                IndexDefinition::UniqueConstraintUpsert { label, property } => Some((label.clone(), property.clone())),
                _ => None,
            }).collect::<std::collections::BTreeSet<_>>()
        };
        let current_upsert = upsert_pairs(expected);
        let target_upsert = upsert_pairs(target);
        for (label, property) in current_upsert.difference(&target_upsert) {
            self.set_unique_constraint_on_duplicate(&Label::new(label), property, false)?;
        }
        for (label, property) in target_upsert.difference(&current_upsert) {
            self.set_unique_constraint_on_duplicate(&Label::new(label), property, true)?;
        }
        for (label, property) in current_unique.difference(&target_unique) {
            self.drop_unique_constraint(&Label::new(label), property);
        }
        let after_drops = property_pairs(&self.index_catalog());
        for (label, property) in after_drops.difference(&target_properties) {
            self.drop_property_index(&Label::new(label), property);
        }
        } else if changed_families[0] == 1 {
            let named = |catalog: &crate::index::catalog::IndexCatalog| {
                catalog.definitions.iter().filter_map(|definition| match definition {
                    IndexDefinition::FullText { name, label, property } => Some((name.clone(), (label.clone(), property.clone()))),
                    _ => None,
                }).collect::<std::collections::BTreeMap<String, (String, String)>>()
            };
            let current = named(expected);
            let desired = named(target);
            for (name, old) in &current {
                if desired.get(name) != Some(old) { self.drop_fulltext_index(name); }
            }
            for (name, (label, property)) in &desired {
                if current.get(name) != Some(&(label.clone(), property.clone())) {
                    self.create_fulltext_index(name, label, property);
                }
            }
        } else if changed_families[0] == 3 {
            let named = |catalog: &crate::index::catalog::IndexCatalog| {
                catalog.definitions.iter().filter_map(|definition| match definition {
                    IndexDefinition::Point { name, label, property } => Some((name.clone(), (label.clone(), property.clone()))),
                    _ => None,
                }).collect::<std::collections::BTreeMap<String, (String, String)>>()
            };
            let current = named(expected);
            let desired = named(target);
            for (name, old) in &current {
                if desired.get(name) != Some(old) { self.drop_point_index(name); }
            }
            for (name, (label, property)) in &desired {
                if current.get(name) != Some(&(label.clone(), property.clone())) {
                    self.create_point_index(name, label, property);
                }
            }
        } else if changed_families[0] == 2 {
            let vector_defs = |catalog: &crate::index::catalog::IndexCatalog| {
                catalog.definitions.iter().filter_map(|definition| match definition {
                    IndexDefinition::Vector { name, label, property, dimensions, metric, quantization } => {
                        Some(((label.clone(), property.clone()), (name.clone(), *dimensions, *metric, *quantization)))
                    }
                    _ => None,
                }).collect::<std::collections::BTreeMap<_, _>>()
            };
            let current = vector_defs(expected);
            let desired = vector_defs(target);
            let params_for = |catalog: &crate::index::catalog::IndexCatalog, key: &(String, String)| {
                catalog.definitions.iter().find_map(|definition| match definition {
                    IndexDefinition::VectorParams { label, property, m, ef_construction, ef } if label == &key.0 && property == &key.1 => {
                        Some(crate::vector::HnswParams { m: *m, ef_construction: *ef_construction, ef: *ef })
                    }
                    _ => None,
                }).unwrap_or_default()
            };
            let kind_for = |catalog: &crate::index::catalog::IndexCatalog, key: &(String, String)| {
                catalog.definitions.iter().find_map(|definition| match definition {
                    IndexDefinition::VectorKind { label, property, kind } if label == &key.0 && property == &key.1 => Some(*kind),
                    _ => None,
                }).unwrap_or_default()
            };
            for (key, (name, dimensions, metric, quantization)) in &desired {
                if let Some(name) = name {
                    if desired.iter().any(|(other_key, (other_name, ..))| other_key != key && other_name.as_ref() == Some(name)) {
                        return Err(format!("vector index name '{name}' is used by multiple definitions"));
                    }
                }
                params_for(target, key).validate().map_err(|error| error.to_string())?;
                kind_for(target, key).validate().map_err(|error| error.to_string())?;
                if *dimensions == 0 { return Err("vector index dimensions must be positive".to_string()); }
                let _ = (metric, quantization);
            }
            for key in current.keys().filter(|key| !desired.contains_key(*key)) {
                self.drop_vector_index(&key.0, &key.1);
            }
            let mut rebuild = false;
            for (key, (name, dimensions, metric, quantization)) in &desired {
                if current.get(key) == Some(&(name.clone(), *dimensions, *metric, *quantization)) {
                    self.vector_index.set_params(&key.0, &key.1, params_for(target, key)).map_err(|error| error.to_string())?;
                    self.vector_index.set_kind(&key.0, &key.1, kind_for(target, key)).map_err(|error| error.to_string())?;
                } else {
                    self.drop_vector_index(&key.0, &key.1);
                    self.create_vector_index_with_kind(
                        name.as_deref(), &key.0, &key.1, *dimensions, *metric, *quantization,
                        params_for(target, key), kind_for(target, key),
                    ).map_err(|error| error.to_string())?;
                    rebuild = true;
                }
            }
            if rebuild { self.rebuild_vector_index(); }
        } else if changed_families[0] == 4 {
            let rules = |catalog: &crate::index::catalog::IndexCatalog| {
                catalog.definitions.iter().filter_map(|definition| match definition {
                    IndexDefinition::Retention { label, max_age_ms, max_records } => Some((
                        label.clone(), crate::graph::retention::RetentionRule { max_age_ms: *max_age_ms, max_records: *max_records },
                    )),
                    _ => None,
                }).collect::<std::collections::BTreeMap<_, _>>()
            };
            let current = rules(expected);
            let desired = rules(target);
            for label in current.keys().filter(|label| !desired.contains_key(*label)) {
                self.drop_retention(label);
            }
            for (label, rule) in &desired {
                if current.get(label) != Some(rule) {
                    self.set_retention(label, *rule);
                }
            }
        } else if changed_families[0] == 5 {
            let definitions = |catalog: &crate::index::catalog::IndexCatalog| {
                catalog.definitions.iter().filter_map(|definition| match definition {
                    IndexDefinition::Subgraph { name, labels, edge_types, predicates } => Some((
                        name.clone(), crate::graph::subgraph::SubgraphDefinition {
                            name: name.clone(), labels: labels.clone(), edge_types: edge_types.clone(),
                            predicates: predicates.iter().cloned().collect(),
                        },
                    )),
                    _ => None,
                }).collect::<std::collections::BTreeMap<_, _>>()
            };
            let current = definitions(expected);
            let desired = definitions(target);
            for (name, definition) in &desired {
                if current.get(name) != Some(definition) {
                    crate::graph::subgraph::SubgraphScope::compile(definition.clone())?;
                }
            }
            for (name, definition) in &current {
                if desired.get(name) != Some(definition) {
                    self.drop_subgraph(name);
                }
            }
            for (name, definition) in &desired {
                if current.get(name) != Some(definition) {
                    self.create_subgraph(definition.clone())?;
                }
            }
        } else if changed_families[0] == 6 {
            let definitions = |catalog: &crate::index::catalog::IndexCatalog| {
                catalog.definitions.iter().filter_map(|definition| match definition {
                    IndexDefinition::Projection { name, node_label, edge_type, weight_property } => Some((
                        name.clone(), crate::graph::projection::ProjectionSpec {
                            node_label: node_label.clone(), edge_type: edge_type.clone(), weight_property: weight_property.clone(),
                        },
                    )),
                    _ => None,
                }).collect::<std::collections::BTreeMap<_, _>>()
            };
            let current = definitions(expected);
            let desired = definitions(target);
            for (name, spec) in &current {
                if desired.get(name) != Some(spec) {
                    self.graph_projections.drop_projection(name, true).map_err(|error| error.to_string())?;
                }
            }
            for (name, spec) in &desired {
                if current.get(name) != Some(spec) {
                    self.graph_projections.create(self, name, spec.clone(), false).map_err(|error| error.to_string())?;
                }
            }
            self.mark_index_catalog_changed();
        } else if changed_families[0] == 7 {
            let specs = |catalog: &crate::index::catalog::IndexCatalog| {
                catalog.definitions.iter().filter_map(|definition| match definition {
                    IndexDefinition::Hierarchy { name, edge_types, reverse, measure_label, measure_property, ops } => {
                        let mut spec = crate::index::hierarchy::HierarchySpec::new(
                            name.clone(), edge_types.iter().map(EdgeType::new).collect(),
                        );
                        spec.reverse = *reverse;
                        if let Some(property) = measure_property {
                            let parsed = ops.iter().filter_map(|name| crate::index::hierarchy::RollupOp::parse(name)).collect::<Vec<_>>();
                            spec = spec.with_measure(measure_label.as_deref().map(Label::new), property.clone(), parsed);
                        }
                        Some((name.clone(), spec))
                    }
                    _ => None,
                }).collect::<std::collections::BTreeMap<_, _>>()
            };
            let current = specs(expected);
            let desired = specs(target);
            for name in current.keys().filter(|name| !desired.contains_key(*name)) {
                self.hierarchy_index.drop_index(name).map_err(|error| error.to_string())?;
            }
            for (name, spec) in &desired {
                if current.get(name) != Some(spec) {
                    let manager = Arc::clone(&self.hierarchy_index);
                    if current.contains_key(name) {
                        manager.replace(self, spec.clone()).map_err(|error| error.to_string())?;
                    } else {
                        manager.create(self, spec.clone()).map_err(|error| error.to_string())?;
                    }
                }
            }
            self.mark_index_catalog_changed();
        } else {
            let conventions = |catalog: &crate::index::catalog::IndexCatalog| {
                catalog.definitions.iter().filter_map(|definition| match definition {
                    IndexDefinition::Structure { convention } => Some((convention.name.clone(), convention.clone())),
                    _ => None,
                }).collect::<std::collections::BTreeMap<_, _>>()
            };
            let current = conventions(expected);
            let desired = conventions(target);
            for name in current.keys().filter(|name| !desired.contains_key(*name)) {
                self.structure_registry.remove(name);
            }
            for (name, convention) in &desired {
                if current.get(name) != Some(convention) {
                    self.structure_registry.upsert(convention.clone());
                }
            }
            self.mark_index_catalog_changed();
        }
        if &self.index_catalog() != target {
            return Err("schema catalog did not match the requested target after restoration".to_string());
        }
        Ok(())
    }

    /// Re-declare every index in `catalog` and build it from the rows already in
    /// the store (#1477).
    ///
    /// **Rows first, definitions second.** `insert_recovered_node` maintains none
    /// of the three registries, so a definition restored before the rows arrive
    /// would be declared and empty — which for the vector index turns a missing
    /// index into a plausible-looking one that answers every search with nothing.
    /// Every branch below therefore populates from what is in the store at the
    /// time it runs, and `recover_into` is ordered to match.
    ///
    /// Not idempotent-by-accident: re-declaring an index that already exists
    /// rebuilds it from the rows, which is correct but not free, so callers run
    /// this once per boot.
    pub fn restore_index_catalog(
        &mut self,
        catalog: &crate::index::catalog::IndexCatalog,
    ) -> crate::index::catalog::RestoredIndexes {
        use crate::index::catalog::{IndexDefinition, RestoredIndexes};
        let mut report = RestoredIndexes::default();
        let mut any_vector = false;
        // Applied after every index is declared, so a record that comes before
        // its index's declaration still finds it (#1971).
        let mut vector_params = Vec::new();
        // And its kind (#1975).
        let mut vector_kinds = Vec::new();
        // Built after the loop: a hierarchy reads edges and the measure, never
        // another index, but building it last keeps the order independent of
        // where its record sorts (#2254).
        let mut hierarchies = Vec::new();
        // Likewise: the mode of a constraint is set once the constraint exists.
        let mut upserts = Vec::new();

        for def in &catalog.definitions {
            match def {
                IndexDefinition::Property { label, property } => {
                    self.create_property_index(&Label::new(label), property);
                    report.property += 1;
                }
                IndexDefinition::UniqueConstraint { label, property } => {
                    match self.create_unique_constraint(&Label::new(label), property) {
                        Ok(_) => report.unique += 1,
                        Err(e) => {
                            // The rows on disk already violate it, which can
                            // only happen if it was not being enforced. Declare
                            // nothing: a constraint restored over data that
                            // breaks it would reject the next legal write and
                            // accept nothing about the duplicates already in.
                            tracing::warn!("could not restore unique constraint on {label}.{property}: {e}");
                            report.failed += 1;
                        }
                    }
                }
                IndexDefinition::FullText { name, label, property } => {
                    // Declares and backfills in one call.
                    self.create_fulltext_index(name, label, property);
                    report.fulltext += 1;
                }
                IndexDefinition::Point { name, label, property } => {
                    self.create_point_index(name, label, property);
                    report.point += 1;
                }
                IndexDefinition::VectorKind { label, property, kind } => {
                    vector_kinds.push((label, property, *kind));
                }
                IndexDefinition::Retention { label, max_age_ms, max_records } => {
                    self.retention.insert(
                        label.clone(),
                        crate::graph::retention::RetentionRule {
                            max_age_ms: *max_age_ms,
                            max_records: *max_records,
                        },
                    );
                }
                IndexDefinition::Subgraph { name, labels, edge_types, predicates } => {
                    let definition = crate::graph::subgraph::SubgraphDefinition {
                        name: name.clone(),
                        labels: labels.clone(),
                        edge_types: edge_types.clone(),
                        predicates: predicates.iter().cloned().collect(),
                    };
                    match crate::graph::subgraph::SubgraphScope::compile(definition) {
                        Ok(scope) => {
                            self.subgraphs.insert(name.clone(), Arc::new(scope));
                        }
                        Err(e) => {
                            // Accepted when it was created, so this is a rule
                            // tightened since. Dropped with a warning rather
                            // than failing the boot over a view.
                            tracing::warn!("could not restore subgraph '{name}': {e}");
                            report.failed += 1;
                        }
                    }
                }
                IndexDefinition::Hierarchy {
                    name,
                    edge_types,
                    reverse,
                    measure_label,
                    measure_property,
                    ops,
                } => {
                    let mut spec = crate::index::hierarchy::HierarchySpec::new(
                        name.clone(),
                        edge_types.iter().map(|t| EdgeType::new(t.as_str())).collect(),
                    );
                    spec.reverse = *reverse;
                    spec.ops = ops
                        .iter()
                        .filter_map(|o| crate::index::hierarchy::RollupOp::parse(o))
                        .collect();
                    if let Some(property) = measure_property {
                        spec.measure = Some(crate::index::hierarchy::MeasureSpec {
                            label: measure_label.as_deref().map(Label::new),
                            property: property.clone(),
                        });
                    }
                    hierarchies.push(spec);
                }
                IndexDefinition::Projection { name, node_label, edge_type, weight_property } => {
                    let spec = crate::graph::projection::ProjectionSpec {
                        node_label: node_label.clone(),
                        edge_type: edge_type.clone(),
                        weight_property: weight_property.clone(),
                    };
                    let projections = Arc::clone(&self.graph_projections);
                    match projections.create(self, name, spec, false) {
                        Ok(_) => {}
                        Err(error) => {
                            tracing::warn!("could not restore graph projection '{name}': {error}");
                            report.failed += 1;
                        }
                    }
                }
                IndexDefinition::Structure { convention } => {
                    self.structure_registry.upsert(convention.clone());
                }
                IndexDefinition::UniqueConstraintUpsert { label, property } => {
                    upserts.push((label, property));
                }
                IndexDefinition::VectorParams { label, property, m, ef_construction, ef } => {
                    vector_params.push((
                        label,
                        property,
                        crate::vector::HnswParams { m: *m, ef_construction: *ef_construction, ef: *ef },
                    ));
                }
                IndexDefinition::Vector {
                    name,
                    label,
                    property,
                    dimensions,
                    metric,
                    quantization,
                } => match self.create_vector_index_named(
                    name.as_deref(),
                    label,
                    property,
                    *dimensions,
                    *metric,
                    *quantization,
                ) {
                    Ok(()) => {
                        report.vector += 1;
                        any_vector = true;
                    }
                    Err(e) => {
                        tracing::warn!(
                            "could not restore vector index on {label}.{property}: {e}"
                        );
                        report.failed += 1;
                    }
                },
            }
        }

        for (label, property) in upserts {
            // A constraint that could not be restored is already counted as
            // failed; its mode has nothing to attach to.
            self.property_index
                .set_constraint_upsert(&Label::new(label), property, true);
        }

        for (label, property, params) in vector_params {
            match self.vector_index.set_params(label, property, params) {
                Ok(true) => {}
                Ok(false) => {
                    tracing::warn!("HNSW parameters for {label}.{property}, which has no vector index");
                    report.failed += 1;
                }
                Err(e) => {
                    tracing::warn!("could not restore HNSW parameters on {label}.{property}: {e}");
                    report.failed += 1;
                }
            }
        }
        for (label, property, kind) in vector_kinds {
            match self.vector_index.set_kind(label, property, kind) {
                Ok(true) => {}
                Ok(false) => {
                    tracing::warn!("vector index kind for {label}.{property}, which has no vector index");
                    report.failed += 1;
                }
                Err(e) => {
                    tracing::warn!("could not restore the vector index kind on {label}.{property}: {e}");
                    report.failed += 1;
                }
            }
        }

        // One pass for every vector index, after they are all declared: the
        // rebuild walks the nodes of each indexed label, and doing it per
        // definition would walk them once per index.
        if any_vector {
            self.rebuild_vector_index();
        }

        // Hierarchies, built from the recovered edges (#2254). Re-declaring one
        // that exists (a snapshot import into a store that has it) is skipped,
        // not rebuilt: the target's index is the one that matches its data.
        if !hierarchies.is_empty() {
            let mgr = Arc::clone(&self.hierarchy_index);
            for spec in hierarchies {
                if mgr.get(&spec.name).is_some() {
                    continue;
                }
                let name = spec.name.clone();
                match mgr.create(self, spec) {
                    Ok(_) => report.hierarchy += 1,
                    Err(e) => {
                        // A cycle in the covering relation: a data error the
                        // build refuses, as `CREATE HIERARCHY INDEX` would.
                        tracing::warn!("could not restore hierarchy index '{name}': {e}");
                        report.failed += 1;
                    }
                }
            }
        }

        // Restoring is not a change to persist. Leaving the flag set would make
        // the first write after every boot rewrite a catalog identical to the
        // one it was just read from.
        self.clear_index_catalog_dirty();
        report
    }

    /// Create a named full-text index and fill it from the nodes already
    /// present (NDS-06).
    ///
    /// Backfilled, not registered-and-left-empty. The normal order for a bulk
    /// load is data first, DDL second, and an index that registers without
    /// populating returns nothing for every search with no error to say why --
    /// the bug the vector index had (`create_vector_index_backfills_existing_embeddings`).
    pub fn create_fulltext_index(&mut self, name: &str, label: &str, property: &str) -> usize {
        // Creating the index changes what `db.index.fulltext.queryNodes`
        // returns -- from an error to rows -- so a result cache keyed on the
        // epoch would serve the old answer. Caught by
        // `every_mutator_bumps_the_epoch_or_is_listed`, which is the kind of
        // guard that pays for itself on exactly this sort of addition.
        self.bump_epoch();
        self.mark_index_catalog_changed();
        self.fulltext.create(name, label, property);
        let docs: Vec<(NodeId, String)> = self
            .node_ids_by_label(&Label::new(label), None)
            .into_iter()
            .filter_map(|id| match self.node_properties_merged(id).get(property) {
                // The merged view: a property written through Cypher lands on
                // the columnar side and `node.properties` does not see it
                // (#554). Reading the row map here would index a bulk load and
                // miss everything written by a query.
                Some(PropertyValue::String(s)) => Some((id, s.clone())),
                _ => None,
            })
            .collect();
        self.fulltext.rebuild(name, docs)
    }

    /// `CREATE POINT INDEX` — declare the R-tree and fill it from the nodes
    /// already present (#1618). Returns the points indexed.
    pub fn create_point_index(&mut self, name: &str, label: &str, property: &str) -> usize {
        self.bump_epoch();
        self.mark_index_catalog_changed();
        self.point_index.create(name, label, property);
        let points: Vec<(NodeId, PropertyValue)> = self
            .node_ids_by_label(&Label::new(label), None)
            .into_iter()
            .filter_map(|id| self.node_properties_merged(id).get(property).cloned().map(|v| (id, v)))
            .collect();
        self.point_index.rebuild(name, points)
    }

    pub fn drop_point_index(&mut self, name: &str) -> bool {
        self.bump_epoch();
        let dropped = self.point_index.drop_index(name);
        if dropped {
            self.mark_index_catalog_changed();
        }
        dropped
    }

    pub fn drop_fulltext_index(&mut self, name: &str) -> bool {
        self.bump_epoch();
        let dropped = self.fulltext.drop_index(name);
        if dropped {
            self.mark_index_catalog_changed();
        }
        dropped
    }

    pub fn handle_index_event(&self, event: crate::graph::event::IndexEvent, _tenant_manager: Option<Arc<crate::persistence::TenantManager>>) {
        use crate::graph::event::IndexEvent::*;
        match event {
            NodeCreated { tenant_id: _, id, labels, properties } => {
                for (key, value) in properties {
                    if let Some(vec) = value.to_vector() {
                        for label in &labels {
                            let _ = self.vector_index.add_vector(label.as_str(), &key, id, &vec);
                        }
                    }
                    for label in &labels {
                        self.property_index.index_insert(label, &key, value.clone(), id);
                    }
                }
            }
            NodeDeleted { tenant_id: _, id, labels, properties } => {
                for (key, value) in properties {
                    for label in &labels {
                        self.property_index.index_remove(label, &key, &value, id);
                    }
                }
            }
            PropertySet { tenant_id: _, id, labels, key, old_value, new_value } => {
                if let Some(old) = old_value {
                    for label in &labels {
                        self.property_index.index_remove(label, &key, &old, id);
                    }
                }
                for label in &labels {
                    self.property_index.index_insert(label, &key, new_value.clone(), id);
                }
                if let Some(vec) = new_value.to_vector() {
                    for label in &labels {
                        let _ = self.vector_index.add_vector(label.as_str(), &key, id, &vec);
                    }
                }
            }
            LabelAdded { tenant_id: _, id, label, properties } => {
                for (key, value) in properties {
                    if let Some(vec) = value.to_vector() {
                        let _ = self.vector_index.add_vector(label.as_str(), &key, id, &vec);
                    }
                    self.property_index.index_insert(&label, &key, value.clone(), id);
                }
            }
        }
    }

    // ============================================================
    // Vector Index methods
    // ============================================================

    /// Create a vector index for a specific label and property
    pub fn create_vector_index(
        &self,
        label: &str,
        property_key: &str,
        dimensions: usize,
        metric: DistanceMetric,
    ) -> VectorResult<()> {
        self.vector_index.create_index(label, property_key, dimensions, metric)?;
        self.mark_index_catalog_changed();
        Ok(())
    }

    /// Create a vector index under the name the DDL gave it (#1041).
    pub fn create_vector_index_named(
        &self,
        name: Option<&str>,
        label: &str,
        property_key: &str,
        dimensions: usize,
        metric: DistanceMetric,
        quantization: crate::vector::index::Quantization,
    ) -> VectorResult<()> {
        self.create_vector_index_with_params(
            name,
            label,
            property_key,
            dimensions,
            metric,
            quantization,
            crate::vector::HnswParams::default(),
        )
    }

    /// Create a named vector index with the given HNSW parameters (#1971).
    #[allow(clippy::too_many_arguments)]
    pub fn create_vector_index_with_params(
        &self,
        name: Option<&str>,
        label: &str,
        property_key: &str,
        dimensions: usize,
        metric: DistanceMetric,
        quantization: crate::vector::index::Quantization,
        params: crate::vector::HnswParams,
    ) -> VectorResult<()> {
        self.create_vector_index_with_kind(
            name,
            label,
            property_key,
            dimensions,
            metric,
            quantization,
            params,
            crate::vector::IndexKind::Hnsw,
        )
    }

    /// Create a named vector index of the given kind (#1975).
    #[allow(clippy::too_many_arguments)]
    pub fn create_vector_index_with_kind(
        &self,
        name: Option<&str>,
        label: &str,
        property_key: &str,
        dimensions: usize,
        metric: DistanceMetric,
        quantization: crate::vector::index::Quantization,
        params: crate::vector::HnswParams,
        kind: crate::vector::IndexKind,
    ) -> VectorResult<()> {
        self.vector_index.create_index_with_kind(
            name,
            label,
            property_key,
            dimensions,
            metric,
            quantization,
            params,
            kind,
        )?;
        self.mark_index_catalog_changed();
        Ok(())
    }

    /// Drop the vector index declaration on `label.property_key`.
    pub fn drop_vector_index(&self, label: &str, property_key: &str) -> bool {
        let dropped = self.vector_index.drop_index(label, property_key);
        if dropped {
            self.bump_epoch();
            self.mark_index_catalog_changed();
        }
        dropped
    }

    /// The (label, property) a vector index name refers to, and every known name.
    pub fn resolve_vector_index(&self, name: &str) -> Option<(String, String)> {
        self.vector_index.resolve_name(name)
    }

    pub fn vector_index_names(&self) -> Vec<String> {
        self.vector_index.index_names()
    }

    /// True when `(label, property_key)` has a registered vector index.
    pub fn has_vector_index(&self, label: &str, property_key: &str) -> bool {
        self.vector_index.get_index(label, property_key).is_some()
    }

    /// Search for nearest neighbors using a vector index
    pub fn vector_search(
        &self,
        label: &str,
        property_key: &str,
        query: &[f32],
        k: usize,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        self.vector_search_where(label, property_key, query, k, None, |_| true)
    }

    /// The `k` nearest among the nodes `keep` passes (#1969): the search
    /// widens, and falls back to an exact scan, until it has `k` of them or
    /// there are no more. `ef` is this query's search width (#1971); `None`
    /// is the index's default.
    pub fn vector_search_where(
        &self,
        label: &str,
        property_key: &str,
        query: &[f32],
        k: usize,
        ef: Option<usize>,
        keep: impl Fn(NodeId) -> bool,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        self.vector_search_where_planned(label, property_key, query, k, ef, None, keep)
    }

    /// Execute the planner's priced strategy; unknown estimates retain adaptive widening.
    #[allow(clippy::too_many_arguments)]
    pub fn vector_search_where_planned(
        &self,
        label: &str,
        property_key: &str,
        query: &[f32],
        k: usize,
        ef: Option<usize>,
        strategy: Option<crate::vector::strategy::FilterStrategy>,
        keep: impl Fn(NodeId) -> bool,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        // An int8 index answers from its codes (#1974). Take more candidates
        // than asked for and rerank them with the f32 vector on the node.
        let (factor, metric) = match self.vector_index.get_index(label, property_key) {
            Some(index) => {
                let index = index.read().unwrap();
                (index.quantization().rerank_factor(), index.metric())
            }
            None => (1, crate::vector::DistanceMetric::Cosine),
        };
        let fetch = k.saturating_mul(factor);
        let hits = if strategy == Some(crate::vector::strategy::FilterStrategy::Exact) {
            let index = self.vector_index.get_index(label, property_key).ok_or_else(|| {
                crate::vector::VectorError::IndexError(format!("no vector index on :{label}({property_key})"))
            })?;
            let label_key = Label::new(label);
            let result = index.read().unwrap().search_exact_where(query, fetch, &|id| {
                self.get_node(id).is_some_and(|n| n.labels.contains(&label_key)) && keep(id)
            });
            result?
        } else {
            // Only nodes that still carry the label: the HNSW graph cannot drop a
            // node, so one that lost the label, or was deleted, is still in it and
            // must not be returned (#1605).
            let label_key = Label::new(label);
            let live = |id| {
                self.get_node(id)
                    .is_some_and(|n| n.labels.contains(&label_key))
                    && keep(id)
            };
            if strategy == Some(crate::vector::strategy::FilterStrategy::Inline) {
                // The predicate inside the walk (#1999): one search, no widening.
                self.vector_index
                    .search_inline_ef(label, property_key, query, fetch, ef, live)?
            } else {
                self.vector_index
                    .search_filtered_ef(label, property_key, query, fetch, ef, live)?
            }
        };
        if factor > 1 {
            Ok(self.rerank_vector_hits(property_key, metric, query, hits, k))
        } else {
            Ok(hits)
        }
    }

    /// The `k` nearest of `hits` by the f32 vector each node holds in
    /// `property_key` (#1974), at the distance an unquantized index would
    /// report. A node whose property is not a vector of the query's length
    /// keeps the index's own distance.
    fn rerank_vector_hits(
        &self,
        property_key: &str,
        metric: crate::vector::DistanceMetric,
        query: &[f32],
        mut hits: Vec<(NodeId, f32)>,
        k: usize,
    ) -> Vec<(NodeId, f32)> {
        for (id, d) in &mut hits {
            // Column first, row as fallback (#1187): a node's properties
            // live in the column store, so its row copy may not hold them.
            let exact = self
                .node_property(*id, property_key)
                .and_then(|p| p.to_vector())
                .filter(|v| v.len() == query.len());
            if let Some(v) = exact {
                *d = metric.distance(query, &v);
            }
        }
        hits.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        hits.truncate(k);
        hits
    }

    /// The `k` nearest among `candidates` that still carry the label and pass
    /// `keep`, by exact distance, reading only the candidates (#445). The
    /// hierarchy-first plan: the candidates are a subtree from the OEH index.
    pub fn vector_search_among(
        &self,
        label: &str,
        property_key: &str,
        query: &[f32],
        k: usize,
        candidates: &[NodeId],
        keep: impl Fn(NodeId) -> bool,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        let index = self.vector_index.get_index(label, property_key).ok_or_else(|| {
            crate::vector::VectorError::IndexError(format!("no vector index on :{label}({property_key})"))
        })?;
        let label_key = Label::new(label);
        let result = index.read().unwrap().search_exact_among(query, k, candidates, &|id| {
            self.get_node(id).is_some_and(|n| n.labels.contains(&label_key)) && keep(id)
        });
        result
    }

    /// Vector search across ALL indices (every label + property), merged to a
    /// global top-k. Backs the "no label given" default in the vector-search API.
    pub fn vector_search_all(&self, query: &[f32], k: usize) -> VectorResult<Vec<(NodeId, f32)>> {
        // Per index, only nodes that still carry its label (#1605).
        self.vector_index
            .search_all_filtered(query, k, |label, id| {
                self.get_node(id)
                    .is_some_and(|n| n.labels.iter().any(|l| l.as_str() == label))
            })
    }

    /// Resolve the FULL property set of a node: inline `Node.properties` HashMap
    /// merged with the ColumnStore (late-materialized scalar props). Row HashMap
    /// wins on conflict. This is what the Cypher `RETURN n.<prop>` path sees;
    /// callers that iterate only `node.properties` miss ColumnStore-backed scalars
    /// (name/title/ids from stub/bulk loads and v2 snapshot import).
    /// A node with its properties filled in from wherever they live.
    ///
    /// After a snapshot import the row copy is **empty by design** and the values
    /// are in the column store (#545), so cloning the row alone hands back a node
    /// with `properties: {}`. Reading a single property already consulted the
    /// columns first, which is why `RETURN n.name` was right on an imported graph
    /// while `RETURN n` returned an empty property bag for every node (#1125) — one
    /// of the pair was moved to the columnar store and the other was not.
    ///
    /// Store writes keep no row copy (#1188), so every column value is filled
    /// in, and a column value wins over a row value for the same key, as in
    /// `node_properties_merged`. Row-only keys, written through `get_node_mut`,
    /// are kept.
    pub fn node_materialized(&self, id: NodeId) -> Option<Node> {
        let mut node = self.get_node(id)?.clone();
        let idx = id.as_u64() as usize;
        for key in self.node_columns.get_property_keys(idx) {
            let value = self.node_columns.get_property(idx, &key);
            if !value.is_null() {
                node.properties.insert(key, value);
            }
        }
        Some(node)
    }

    /// One property of one node, wherever it is held (#1187).
    ///
    /// Column first, the row copy as fallback -- the order `resolve_property`
    /// uses. `Node::get_property` reads only the row, and snapshot import leaves
    /// the row empty for every scalar, so a caller holding a `&Node` from the
    /// store and asking it directly gets `None` on any restored graph. Five
    /// production readers did exactly that; three returned wrong answers.
    ///
    /// Per key rather than `node_properties_full`, which builds the whole map --
    /// the wrong cost for a predicate tested once per candidate node.
    /// One property of one relationship, by reference to where it is stored.
    ///
    /// The edge counterpart of `node_property`, and for the same reason:
    /// `get_edge(id)` answers by building an owned `Edge` -- the type string
    /// and the whole property map cloned -- and reading one key of it. CREATE,
    /// MERGE and the bulk loaders write edge properties to the row map only, so
    /// the column read in front of that fallback misses and the clone ran on
    /// every read: three per row on a `WHERE r.p ... ORDER BY r.p` scan.
    /// Every property of a relationship: the row map, which only
    /// `get_edge_properties_mut` still writes, overlaid by the column, which
    /// holds every value a store write made (#545, #1200 step 5). The column
    /// wins on a clash, as in `node_properties_merged`.
    pub fn edge_properties_merged(&self, id: EdgeId) -> PropertyMap {
        let mut out = self.edge_properties.get(&id).cloned().unwrap_or_default();
        let idx = id.as_u64() as usize;
        for key in self.edge_columns.get_property_keys(idx) {
            let value = self.edge_columns.get_property(idx, &key);
            if !value.is_null() {
                out.insert(key, value);
            }
        }
        out
    }

    pub fn edge_property(&self, id: EdgeId, key: &str) -> Option<PropertyValue> {
        let v = self.edge_columns.get_property(id.as_u64() as usize, key);
        if !v.is_null() {
            return Some(v);
        }
        if !self.has_edge(id) {
            return None;
        }
        self.edge_properties.get(&id).and_then(|props| props.get(key).cloned())
    }

    pub fn node_property(&self, id: NodeId, key: &str) -> Option<PropertyValue> {
        let v = self.node_columns.get_property(id.as_u64() as usize, key);
        if !v.is_null() {
            return Some(v);
        }
        self.get_node(id).and_then(|n| n.get_property(key).cloned())
    }

    pub fn node_properties_full(&self, id: NodeId) -> HashMap<String, PropertyValue> {
        self.node_properties_full_inner(id, true)
    }

    /// Merged property view that bypasses [`HotStringCache`] population on
    /// `Column::ColdString` columns (`#2420`: planner statistics sampling and
    /// background vector discovery must not evict hot working sets).
    pub(crate) fn node_properties_full_no_cache(
        &self,
        id: NodeId,
    ) -> HashMap<String, PropertyValue> {
        self.node_properties_full_inner(id, false)
    }

    fn node_properties_full_inner(
        &self,
        id: NodeId,
        populate_cache: bool,
    ) -> HashMap<String, PropertyValue> {
        let mut out: HashMap<String, PropertyValue> = HashMap::new();
        if let Some(node) = self.get_node(id) {
            for (k, v) in &node.properties {
                out.insert(k.clone(), v.clone());
            }
        }
        // The column wins on a clash: it holds the current value, and a row value
        // for the same key is one a store write has since superseded (#1188).
        let idx = id.as_u64() as usize;
        for key in self.node_columns.get_property_keys(idx) {
            let value = if populate_cache {
                self.node_columns.get_property(idx, &key)
            } else {
                self.node_columns.get_property_no_cache(idx, &key)
            };
            if !value.is_null() {
                out.insert(key, value);
            }
        }
        out
    }

    // ============================================================
    // Recovery methods - used to rebuild graph from persisted data
    // ============================================================

    /// Insert a recovered node (used during recovery from persistence)
    /// Unlike create_node(), this preserves the node's existing ID
    ///
    /// The node's properties go to the column store, and the row it carried
    /// in is left empty (#2000). Every store write keeps the column as the only
    /// copy (#1188), but recovery put a restarted graph's every value in the
    /// row, so after a restart the row was the main copy, not a legacy one,
    /// and any reader that asked the column alone missed all of it. A stored
    /// `Null` is no value at all, as on every setter (#952), so it is dropped.
    pub fn insert_recovered_node(&mut self, mut node: Node) {
        self.bump_epoch();
        let node_id = node.id;
        self.structure_log.node_added(node_id);
        let idx = node_id.as_u64() as usize;
        for (key, value) in std::mem::take(&mut node.properties) {
            if !value.is_null() {
                self.node_columns.set_property(idx, &key, value);
            }
        }

        // Ensure storage capacity
        if idx >= self.nodes.len() {
            self.nodes.resize(idx + 1, Vec::new());
        }

        // Update label indices for all labels
        for label in &node.labels {
            self.label_index
                .entry(label.clone())
                .or_default()
                .insert(node_id);
        }

        // Insert the node
        // `Vec` grows 0 -> capacity 4 on first push, and `Node` is 128 bytes, so
        // the default path allocates 512 B per node for an MVCC version chain
        // that holds one entry in the overwhelming majority of cases -- 384 B
        // of it never used. Reserve exactly one; later versions grow normally
        // from there, which is the rare path (#491).
        {
            let versions = &mut self.nodes[idx];
            if versions.capacity() == 0 {
                versions.reserve_exact(1);
            }
            versions.push(node);
        }

        // Update next_node_id to be higher than any recovered node
        if node_id.as_u64() >= self.next_node_id {
            self.next_node_id = node_id.as_u64() + 1;
        }
    }

    /// Insert a recovered edge (used during recovery from persistence)
    /// Unlike create_edge(), this preserves the edge's existing ID
    /// Note: Source and target nodes must already exist
    pub fn insert_recovered_edge(&mut self, edge: Edge) -> GraphResult<()> {
        self.bump_epoch();
        let edge_id = edge.id;
        let idx = edge_id.as_u64() as usize;
        let source = edge.source;
        let target = edge.target;

        // Validate nodes exist
        if !self.has_node(source) {
            return Err(GraphError::InvalidEdgeSource(source));
        }
        if !self.has_node(target) {
            return Err(GraphError::InvalidEdgeTarget(target));
        }
        self.invalidate_hierarchies_for_edge_type(&edge.edge_type);
        self.structure_log.edge_added(edge_id);

        // Update adjacency lists (sorted insert)
        self.outgoing.insert_sorted(source.as_u64() as usize, (target, edge_id));
        self.buffer_edge_count += 1;
        self.incoming.insert_sorted(target.as_u64() as usize, (source, edge_id));

        // DS-07c: populate endpoints + compact type + properties
        if idx >= self.edge_endpoints.len() {
            self.edge_endpoints.resize(idx + 1, (NodeId::new(0), NodeId::new(0)));
        }
        self.edge_endpoints[idx] = (source, target);
        let type_id = self.intern_edge_type(&edge.edge_type);
        if idx >= self.edge_type_ids.len() {
            self.edge_type_ids.resize(idx + 1, Self::EDGE_TYPE_UNSET);
        }
        self.edge_type_ids[idx] = type_id;
        // Into the column, as every store write does since #545: the row map
        // is left to `get_edge_properties_mut` alone (#2000).
        for (key, value) in edge.properties {
            if !value.is_null() {
                self.edge_columns.set_property(idx, &key, value);
            }
        }

        // Update edge type index
        self.edge_type_index
            .entry(self.edge_type_table[type_id as usize].clone())
            .or_default()
            .insert(edge_id);

        // Update next_edge_id to be higher than any recovered edge
        if edge_id.as_u64() >= self.next_edge_id {
            self.next_edge_id = edge_id.as_u64() + 1;
        }

        Ok(())
    }
}

impl Default for GraphStore {
    fn default() -> Self {
        Self::new()
    }
}

/// One auto-embed trigger: embed `text`, then make the vector findable *after a rebuild*.
///
/// The vector used to go into the in-memory index and nowhere else.
/// [`GraphStore::rebuild_vector_index`] rebuilds from node properties — and it runs on
/// snapshot import, on the reindex endpoint, and implicitly on every restart — so every
/// auto-embedded vector vanished and vector search went back to answering zero rows with
/// a 200 (#310). Writing the embedding onto the node is what survives that: the
/// `PropertySet` event it emits indexes the vector through the `to_vector` branch, and
/// cannot re-trigger auto-embed, which fires only on a `String`.
///
/// With no store handle — the embedded and test wirings — it indexes directly, which is
/// still lost on rebuild but is all that path can reach.
fn spawn_auto_embed(
    config: crate::persistence::tenant::AutoEmbedConfig,
    label: String,
    id: NodeId,
    tenant_id: String,
    text: String,
    vector_index: Arc<VectorIndexManager>,
    store: Option<Arc<tokio::sync::RwLock<GraphStore>>>,
) {
    // The vector is indexed under the *target* property, not the source text property it
    // was generated from: an index is created on `Person.embedding`, never on
    // `Person.headline`, so indexing under the source key put every vector in an index
    // nobody queried (#310).
    let target_key = config.embedding_property.clone();
    // The first model to write into an index with no recorded model is the
    // one that built it (#275), so a later text query embedded by a different
    // model can be refused instead of searching the wrong space.
    if let Some(bound) =
        vector_index.bind_model_if_unset(&label, &target_key, &config.embedding_model)
    {
        if bound != config.embedding_model.trim() {
            tracing::warn!(
                "auto-embed: {}.{} was built by embedding model '{}' but is being written by '{}'; \
                 vectors from different models are not comparable -- reindex with one model",
                label, target_key, bound, config.embedding_model
            );
        }
    }
    tokio::spawn(async move {
        let pipeline = match crate::embed::EmbedPipeline::new(config) {
            // Never refused: a node skipped here stays without an embedding.
            Ok(p) => p.for_background(),
            Err(e) => {
                tracing::warn!("auto-embed: pipeline unavailable for {}.{}: {}", label, target_key, e);
                return;
            }
        };
        // The first chunk only. Indexing every chunk put several vectors under one node id
        // in an index keyed by node id, where they could only overwrite each other; the
        // other two trigger sites already took the first.
        let embedding = match pipeline.process_text(&text).await {
            Ok(chunks) => match chunks.into_iter().next() {
                Some(chunk) => chunk.embedding,
                None => return,
            },
            Err(e) => {
                tracing::warn!("auto-embed: embedding failed for {}.{}: {}", label, target_key, e);
                return;
            }
        };
        if let Some(store) = store {
            let mut guard = crate::store_lock::write(&store).await;
            match guard.set_node_property(
                &tenant_id,
                id,
                target_key.clone(),
                PropertyValue::Vector(embedding.clone()),
            ) {
                Ok(()) => return,
                Err(e) => tracing::warn!(
                    "auto-embed: could not store {}.{} on node {}: {}",
                    label, target_key, id.as_u64(), e
                ),
            }
        }
        if let Err(e) = vector_index.add_vector(&label, &target_key, id, &embedding) {
            tracing::warn!(
                "auto-embed: could not index {}.{} for node {}: {}",
                label, target_key, id.as_u64(), e
            );
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A graph above the parallel threshold, with several edge types and some
    /// deleted edges, so the two index builds have something to disagree about.
    fn many_typed_edges_store() -> GraphStore {
        let mut store = GraphStore::new();
        let types = ["KNOWS", "WORKS_AT", "LIVES_IN", "RATED", "TAGGED"];
        let n = 20_000usize;
        let ids: Vec<_> = (0..n).map(|i| store.create_node_stub(if i % 2 == 0 { "A" } else { "B" })).collect();
        let mut edges = Vec::new();
        for i in 0..n {
            for k in 0..5 {
                edges.push(
                    store
                        .create_edge_stub(ids[i], ids[(i * 7 + k) % n], types[k])
                        .expect("edge"),
                );
            }
        }
        // Free-listed slots: the index must skip them on both paths.
        for (slot, edge) in edges.iter().enumerate() {
            if slot % 997 == 0 {
                let _ = store.delete_edge(*edge);
            }
        }
        store
    }

    #[test]
    fn parallel_edge_type_index_matches_serial() {
        let store = many_typed_edges_store();
        let serial = store.collect_edge_type_index_serial();
        // Not vacuous: there are five types and 100k edges to place.
        assert_eq!(serial.len(), 5, "types: {}", serial.len());
        assert!(serial.values().map(|s| s.len()).sum::<usize>() > 99_000);

        let parallel = store.collect_edge_type_index_parallel();
        assert_eq!(serial, parallel);
    }

    /// `CH-DETERM-THREADS`: the index may not depend on the thread count.
    #[test]
    fn parallel_edge_type_index_is_independent_of_thread_count() {
        let store = many_typed_edges_store();
        let serial = store.collect_edge_type_index_serial();
        for threads in [1usize, 2, 3, 8, 16] {
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(threads)
                .build()
                .expect("rayon pool");
            let parallel = pool.install(|| store.collect_edge_type_index_parallel());
            assert_eq!(serial, parallel, "{threads} threads");
        }
    }

    /// Every public mutator either bumps the data epoch or says why it does not
    /// (#1153).
    ///
    /// A result cache keyed on `(query, params, epoch)` is correct only while
    /// this holds. The failure it guards against is not a wrong epoch, it is a
    /// *new* mutation path added later that nobody remembered to hook -- after
    /// which the cache serves a stale row and every test still passes, because
    /// nothing in the suite compares a cached answer to a fresh one for a
    /// mutation path that did not exist when the suite was written.
    ///
    /// Reading our own source is deliberate. A runtime test can only cover the
    /// mutators that exist today; the whole point is to fail when a new one
    /// arrives.
    #[test]
    fn every_mutator_bumps_the_epoch_or_is_listed() {
        // Allowed not to bump. An entry here is a claim that the function
        // cannot change what any query returns -- not that it delegates to
        // something that bumps, which the call-graph walk below already
        // handles. Keeping delegation out of this list matters: "delegates to
        // X, which bumps" is exactly the sentence a real gap hides behind
        // once X stops bumping.
        const EXEMPT: &[(&str, &str)] = &[
            ("enable_write_log", "recording flag; the writes it records bump on their own path"),
            ("disable_write_log", "recording flag; turning it off changes no row (#2093)"),
            ("truncate_write_log", "truncates audit bookkeeping after a rolled-back statement; it does not change graph data or query results"),
            ("begin_deferred_bulk_load", "raises the deferral counter; it changes when the held-back finish runs, not what any read returns -- every structure it holds back is guarded against being read short (#1807)"),
            ("take_write_log", "drains the journal; the data it describes is committed and already bumped"),
            ("set_write_admission", "stores the quota ceiling this statement is admitted under; it refuses writes, it does not change one (#1483)"),
            ("with_write_admission", "swaps the quota ceiling and tally around a caller's body; the body's writes go through mutators that bump on their own"),
            ("log_edge_write", "records what an edge write replaces for reads at an earlier version; a query reads the current version, which never consults it (#1200)"),
            ("log_edge_map", "records an edge's whole map for reads at an earlier version; a query reads the current version, which never consults it (#1200)"),
            ("note_edge_created", "records a new edge's creation version for reads at an earlier version; a query reads the current version, which never consults it (#1200)"),
            ("push_node_undo", "records what a write replaced for reads at an earlier version; a query reads the current version, which never consults it (#1200)"),
            ("note_node_birth", "records a new node's creation version for reads at an earlier version; a query reads the current version, which never consults it (#1200)"),
            ("journal", "appends to the journal, which no query reads"),
            ("shrink_to_fit", "returns unused capacity; every element and every id is unchanged"),
            ("reserve_edges", "pre-allocates edge array capacity ahead of bulk loading; every element, count and id is unchanged (#2525)"),
            ("optimize_label_index", "re-encodes each label's bitmap in its smallest container form; every member, count and order is unchanged (#2488)"),
            ("intern_edge_type", "adds a type name to the table; no edge exists at that type until the caller creates one, and that path bumps"),
            ("begin_transaction", "opens a transaction record; nothing is visible until commit_transaction, which bumps"),
            ("txn_write_node", "records an id in the write set for conflict detection; the write itself bumps"),
            ("txn_write_edge", "records an id in the write set for conflict detection; the write itself bumps"),
            ("abort_transaction", "drops the transaction's buffered writes and reserved ids; nothing was applied, so no committed row changes (#1200)"),
            ("allocate_node_id", "hands out an id; no node exists at it until insert_node_with_labels, which bumps"),
            ("txn_set_node_property", "buffers a write inside the transaction; no other reader sees it until commit_transaction, which bumps (#1200)"),
            ("txn_create_node", "reserves an id inside the transaction; the node enters the store at commit_transaction, which bumps (#1200)"),
            ("begin_session_transaction", "opens the session transaction and advances the version; no row changes, and the statements that follow bump on their own paths (#1200 step 6)"),
            ("commit_session_transaction", "drops the rollback journal, keeping every write already applied and already bumped; rollback_session_transaction, which does change rows, bumps (#1200 step 6)"),
            ("add_snapshot_sources", "records where the data came from, for the next export's header; no query reads it, and it must not bump: it records the current epoch to tell later writes apart (#1911)"),
            ("record_snapshot_sources", "records where the data came from, for the next export's header; no query reads it, and it must not bump: it records the current epoch to tell later writes apart (#1911)"),
            ("set_icon_style", "replaces the graph's display style, which only GET /api/icons and a snapshot export read; no query returns it, so no cached result can go stale (#2029)"),
            ("idempotency_mut", "hands out the log of replies remembered for keyed writes; no query reads it, and the write a key guards bumps on its own path (#2176)"),
            ("configure_tiering", "attaches or detaches the physical hot/cold string tiering LRU cache without changing any logical node or edge value (#1656, #2420)"),
        ];

        let src = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"), "/src/graph/store.rs"
        )).expect("read own source");
        let lines: Vec<&str> = src.lines().collect();

        // Bounded to the inherent `impl GraphStore` block. A `&mut self` on
        // GraphStatistics or TypeAdjacency is not a store mutation, and the
        // test module's own helpers are past the end of it.
        let start = lines.iter().position(|l| l.starts_with("impl GraphStore {"))
            .expect("inherent impl GraphStore");
        let end = lines.iter().enumerate()
            .position(|(i, l)| i > start && l.starts_with("impl "))
            .expect("a later impl block closes it");

        struct Fun { name: String, mutator: bool, body: String }
        let mut funs: Vec<Fun> = Vec::new();
        let mut i = start;
        while i < end {
            let l = lines[i];
            if !(l.starts_with("    pub fn ") || l.starts_with("    fn ")
                || l.starts_with("    pub(crate) fn ")) {
                i += 1;
                continue;
            }
            let name = l.rsplit("fn ").next().unwrap_or("")
                .split(['(', '<', ' ']).next().unwrap_or("").to_string();
            // A signature can wrap across lines; read to the opening brace.
            let mut sig = String::new();
            let mut j = i;
            while j < end {
                sig.push_str(lines[j]);
                sig.push(' ');
                if lines[j].contains('{') { break; }
                j += 1;
            }
            // Body ends where brace depth returns to zero.
            let (mut depth, mut k, mut body) = (0i32, j, String::new());
            while k < end {
                depth += lines[k].matches('{').count() as i32
                       - lines[k].matches('}').count() as i32;
                body.push_str(lines[k]);
                body.push('\n');
                if depth <= 0 { break; }
                k += 1;
            }
            funs.push(Fun { name, mutator: sig.contains("&mut self"), body });
            i = k + 1;
        }

        // A function bumps if it calls a bumper, or calls something that does.
        // Without this closure every delegating mutator needs an EXEMPT entry,
        // and the list stops meaning "cannot change query results".
        // `bump_epoch_for_housekeeping` moves the epoch too; it only leaves
        // `data_changes` alone (ALGO-05), which is not what this test guards.
        let mut bumps: std::collections::HashSet<String> =
            ["bump_epoch", "bump_epoch_mut", "bump_epoch_for_housekeeping", "invalidate_statistics_cache"]
                .iter().map(|s| s.to_string()).collect();
        loop {
            let mut grew = false;
            for f in &funs {
                if bumps.contains(&f.name) { continue; }
                let calls_bumper = bumps.iter().any(|b| f.body.contains(&format!("self.{b}(")));
                if calls_bumper { bumps.insert(f.name.clone()); grew = true; }
            }
            if !grew { break; }
        }

        let offenders: Vec<&str> = funs.iter()
            .filter(|f| f.mutator && !bumps.contains(&f.name))
            .filter(|f| !EXEMPT.iter().any(|(n, _)| *n == f.name))
            .map(|f| f.name.as_str())
            .collect();

        assert!(
            offenders.is_empty(),
            "these `&mut self` methods on GraphStore change data without reaching \
             `bump_epoch`, so a result cache keyed on the epoch would serve stale \
             rows after they run: {offenders:?}\n\nEither call `self.bump_epoch()` \
             (or a callee that does), or add the name to EXEMPT with a reason saying \
             why it cannot change what a query returns."
        );

        // The walk itself has to be load-bearing. If the parse silently found
        // nothing, every offender list is empty and the test passes forever --
        // the shape of failure this whole file is here to prevent.
        let mutators = funs.iter().filter(|f| f.mutator).count();
        assert!(
            mutators >= 30,
            "parsed only {mutators} `&mut self` methods out of impl GraphStore; \
             the signature scan has drifted and this test is no longer checking \
             anything"
        );
        for (name, _) in EXEMPT {
            assert!(
                funs.iter().any(|f| f.name == *name),
                "EXEMPT lists `{name}`, which no longer exists in impl GraphStore -- \
                 drop the entry so the list keeps describing the code"
            );
        }
    }

    /// The epoch moves for a property write that changes no count.
    ///
    /// `set_column_property` is the case the statistics cache is right to
    /// ignore and a result cache must not: the row a query returns changes
    /// while every count stays identical.
    #[test]
    fn a_property_write_that_changes_no_count_still_moves_the_epoch() {
        let mut store = GraphStore::new();
        let n = store.create_node_with_labels([Label::new("Paper")]);
        let before = store.epoch();
        store.set_column_property(n, "title", PropertyValue::String("after".into()));
        assert!(
            store.epoch() > before,
            "columnar property write left the epoch at {before}; a result cache \
             would keep serving the old title"
        );
    }

    /// Reads do not move it, or nothing would ever stay cached.
    #[test]
    fn reads_do_not_move_the_epoch() {
        let mut store = GraphStore::new();
        let n = store.create_node_with_labels([Label::new("Paper")]);
        let settled = store.epoch();
        let _ = store.get_node(n);
        let _ = store.get_nodes_by_label(&Label::new("Paper"));
        let _ = store.node_count();
        assert_eq!(store.epoch(), settled, "a read moved the epoch");
    }


    /// The detector detects (#1143).
    ///
    /// Built by writing the edge arrays directly, because **no public API can
    /// produce this state** — `insert_recovered_edge` validates both endpoints and
    /// `DETACH DELETE` removes the edges. That is consistent with the report's own
    /// guess that a fault interrupted a write, and is why four reproduction attempts
    /// from the query language came back clean.
    #[test]
    fn check_integrity_names_the_edge_the_end_and_the_missing_node() {
        let mut store = GraphStore::new();
        let a = store.create_node("N");
        assert!(store.check_integrity().is_empty());

        // An edge from a real node to one that does not exist.
        let missing = NodeId::new(9_999);
        assert!(store.get_node(missing).is_none());
        let id = store.edge_endpoints.len() as u64;
        store.edge_endpoints.push((a, missing));
        store.edge_type_ids.push(0);
        if store.edge_type_table.is_empty() {
            store.edge_type_table.push(EdgeType::new("E"));
        }

        let found = store.check_integrity();
        assert_eq!(found.len(), 1, "{found:?}");
        let text = found[0].to_string();
        assert!(text.contains(&id.to_string()), "names the edge: {text}");
        assert!(text.contains("target"), "names the end: {text}");
        assert!(text.contains("9999"), "names the missing node: {text}");
    }
    use super::*;

    #[test]
    fn test_create_and_get_node() {
        let mut store = GraphStore::new();
        let node_id = store.create_node("Person");

        assert_eq!(store.node_count(), 1);
        let node = store.get_node(node_id).unwrap();
        assert_eq!(node.id, node_id);
        assert!(node.has_label(&Label::new("Person")));
    }

    #[test]
    fn test_create_node_with_properties() {
        let mut store = GraphStore::new();
        let mut props = PropertyMap::new();
        props.insert("name".to_string(), "Alice".into());
        props.insert("age".to_string(), 30i64.into());

        let node_id = store.create_node_with_properties(
            "default",
            vec![Label::new("Person"), Label::new("Employee")],
            props,
        );

        let node = store.get_node(node_id).unwrap();
        assert_eq!(node.label_count(), 2);
        assert_eq!(store.node_property(node.id, "name").as_ref().unwrap().as_string(), Some("Alice"));
        assert_eq!(store.node_property(node.id, "age").as_ref().unwrap().as_integer(), Some(30));
    }

    #[test]
    fn test_create_and_get_edge() {
        let mut store = GraphStore::new();
        let node1 = store.create_node("Person");
        let node2 = store.create_node("Person");

        let edge_id = store.create_edge(node1, node2, "KNOWS").unwrap();

        assert_eq!(store.edge_count(), 1);
        let edge = store.get_edge(edge_id).unwrap();
        assert_eq!(edge.source, node1);
        assert_eq!(edge.target, node2);
        assert_eq!(edge.edge_type, EdgeType::new("KNOWS"));
    }

    #[test]
    fn test_edge_validation() {
        let mut store = GraphStore::new();
        let node1 = store.create_node("Person");
        let invalid_node = NodeId::new(999);

        // Invalid source node
        let result = store.create_edge(invalid_node, node1, "KNOWS");
        assert_eq!(result, Err(GraphError::InvalidEdgeSource(invalid_node)));

        // Invalid target node
        let result = store.create_edge(node1, invalid_node, "KNOWS");
        assert_eq!(result, Err(GraphError::InvalidEdgeTarget(invalid_node)));
    }

    #[test]
    fn test_adjacency_lists() {
        let mut store = GraphStore::new();
        let node1 = store.create_node("Person");
        let node2 = store.create_node("Person");
        let node3 = store.create_node("Person");

        store.create_edge(node1, node2, "KNOWS").unwrap();
        store.create_edge(node1, node3, "KNOWS").unwrap();
        store.create_edge(node2, node3, "FOLLOWS").unwrap();

        // Node1 has 2 outgoing edges
        let outgoing = store.get_outgoing_edges(node1);
        assert_eq!(outgoing.len(), 2);

        // Node2 has 1 outgoing, 1 incoming
        let outgoing = store.get_outgoing_edges(node2);
        assert_eq!(outgoing.len(), 1);
        let incoming = store.get_incoming_edges(node2);
        assert_eq!(incoming.len(), 1);

        // Node3 has 0 outgoing, 2 incoming
        let outgoing = store.get_outgoing_edges(node3);
        assert_eq!(outgoing.len(), 0);
        let incoming = store.get_incoming_edges(node3);
        assert_eq!(incoming.len(), 2);
    }

    #[test]
    fn test_label_index() {
        let mut store = GraphStore::new();
        store.create_node("Person");
        store.create_node("Person");
        store.create_node("Company");

        let persons = store.get_nodes_by_label(&Label::new("Person"));
        assert_eq!(persons.len(), 2);

        let companies = store.get_nodes_by_label(&Label::new("Company"));
        assert_eq!(companies.len(), 1);
    }

    #[test]
    fn test_edge_type_index() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");
        let n3 = store.create_node("Person");

        store.create_edge(n1, n2, "KNOWS").unwrap();
        store.create_edge(n2, n3, "KNOWS").unwrap();
        store.create_edge(n1, n3, "FOLLOWS").unwrap();

        let knows_edges = store.get_edges_by_type(&EdgeType::new("KNOWS"));
        assert_eq!(knows_edges.len(), 2);

        let follows_edges = store.get_edges_by_type(&EdgeType::new("FOLLOWS"));
        assert_eq!(follows_edges.len(), 1);
    }

    #[test]
    fn test_delete_node() {
        let mut store = GraphStore::new();
        let node1 = store.create_node("Person");
        let node2 = store.create_node("Person");
        store.create_edge(node1, node2, "KNOWS").unwrap();

        assert_eq!(store.node_count(), 2);
        assert_eq!(store.edge_count(), 1);

        // Delete node1 (should also delete connected edge)
        let deleted = store.delete_node("default", node1);
        assert!(deleted.is_ok());
        assert_eq!(store.node_count(), 1);
        assert_eq!(store.edge_count(), 0);
    }

    #[test]
    fn test_delete_edge() {
        let mut store = GraphStore::new();
        let node1 = store.create_node("Person");
        let node2 = store.create_node("Person");
        let edge_id = store.create_edge(node1, node2, "KNOWS").unwrap();

        assert_eq!(store.edge_count(), 1);

        let deleted = store.delete_edge(edge_id);
        assert!(deleted.is_ok());
        assert_eq!(store.edge_count(), 0);

        // Edge removed from adjacency lists
        assert_eq!(store.get_outgoing_edges(node1).len(), 0);
        assert_eq!(store.get_incoming_edges(node2).len(), 0);
    }

    #[test]
    fn test_multiple_edges_between_nodes() {
        // REQ-GRAPH-008: Multiple edges between same nodes
        let mut store = GraphStore::new();
        let node1 = store.create_node("Person");
        let node2 = store.create_node("Person");

        let edge1 = store.create_edge(node1, node2, "KNOWS").unwrap();
        let edge2 = store.create_edge(node1, node2, "WORKS_WITH").unwrap();
        let edge3 = store.create_edge(node1, node2, "KNOWS").unwrap();

        assert_eq!(store.edge_count(), 3);
        assert_ne!(edge1, edge2);
        assert_ne!(edge1, edge3);

        let outgoing = store.get_outgoing_edges(node1);
        assert_eq!(outgoing.len(), 3);
    }

    #[test]
    fn test_clear() {
        let mut store = GraphStore::new();
        store.create_node("Person");
        store.create_node("Person");

        assert_eq!(store.node_count(), 2);

        store.clear();
        assert_eq!(store.node_count(), 0);
        assert_eq!(store.edge_count(), 0);
    }

    #[test]
    fn test_add_label_to_node() {
        let mut store = GraphStore::new();
        let node_id = store.create_node("Person");

        // Initially only "Person" label is indexed
        assert_eq!(store.get_nodes_by_label(&Label::new("Person")).len(), 1);
        assert_eq!(store.get_nodes_by_label(&Label::new("Employee")).len(), 0);

        // Add "Employee" label using the proper method
        store.add_label_to_node("default", node_id, "Employee").unwrap();

        // Now both labels should be indexed and queryable
        assert_eq!(store.get_nodes_by_label(&Label::new("Person")).len(), 1);
        assert_eq!(store.get_nodes_by_label(&Label::new("Employee")).len(), 1);

        // Verify the node actually has both labels
        let node = store.get_node(node_id).unwrap();
        assert!(node.has_label(&Label::new("Person")));
        assert!(node.has_label(&Label::new("Employee")));
    }

    #[test]
    fn test_add_label_to_nonexistent_node() {
        let mut store = GraphStore::new();
        let invalid_id = NodeId::new(999);

        let result = store.add_label_to_node("default", invalid_id, "Employee");
        assert_eq!(result, Err(GraphError::NodeNotFound(invalid_id)));
    }

    #[test]
    fn test_mvcc_node_versioning() {
        let mut store = GraphStore::new();
        
        // Version 1: Create node
        let node_id = store.create_node("Person");
        store.set_node_property("default", node_id, "name", "Alice").unwrap();
        
        // Check version 1
        let v1_node = store.get_node_at_version(node_id, 1).unwrap();
        assert_eq!(v1_node.version, 1);
        assert_eq!(v1_node.get_property("name").unwrap().as_string(), Some("Alice"));

        // Version 2: Update property (creates new version)
        store.current_version = 2;
        store.set_node_property("default", node_id, "name", "Alice Cooper").unwrap();

        // Check version 2
        let v2_node = store.get_node_at_version(node_id, 2).unwrap();
        assert_eq!(v2_node.version, 2);
        assert_eq!(v2_node.get_property("name").unwrap().as_string(), Some("Alice Cooper"));

        // Historical read (Version 1 should still be Alice)
        let v1_lookup = store.get_node_at_version(node_id, 1).unwrap();
        assert_eq!(v1_lookup.version, 1);
        assert_eq!(v1_lookup.get_property("name").unwrap().as_string(), Some("Alice"));
        
        let node = store.get_node(node_id).unwrap();
        assert_eq!(node.version, 2); // Should be latest version
    }

    #[test]
    fn test_arena_resize() {
        let mut store = GraphStore::new();
        // Default capacity is 1024. Let's force a resize.
        // We can't easily peek capacity, but we can add > 1024 nodes.
        
        for _ in 0..1100 {
            store.create_node("Item");
        }
        
        assert_eq!(store.node_count(), 1100);
        let last_id = NodeId::new(1100);
        assert!(store.has_node(last_id));
    }

    #[test]
    fn test_id_reuse() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("A");
        let _n2 = store.create_node("B");

        store.delete_node("default", n1).unwrap();

        // Next creation should reuse n1's ID (which is 1)
        // n2 is 2.
        let n3 = store.create_node("C");

        assert_eq!(n3, n1); // ID reuse
        assert_eq!(store.node_count(), 2); // B and C
    }

    #[test]
    fn test_schema_summary_deterministic_patterns() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Company");
        let n3 = store.create_node("Person");
        store.create_edge(n1, n2, "WORKS_AT").unwrap();
        store.create_edge(n3, n2, "WORKS_AT").unwrap();
        store.create_edge(n1, n3, "KNOWS").unwrap();

        // Call schema_summary multiple times; BTreeMap ensures stable ordering
        let s1 = store.schema_summary();
        let s2 = store.schema_summary();
        assert_eq!(s1, s2, "schema_summary should be deterministic");

        // Verify it contains expected patterns
        assert!(s1.contains("Relationship Patterns:"));
        assert!(s1.contains("WORKS_AT"));
        assert!(s1.contains("KNOWS"));
    }

    // ========== Batch 5: Additional Store Tests ==========

    #[test]
    fn test_get_node() {
        let mut store = GraphStore::new();
        let id = store.create_node("Person");
        let node = store.get_node(id);
        assert!(node.is_some());
        assert!(node.unwrap().labels.contains(&Label::new("Person")));

        // Non-existent node
        assert!(store.get_node(NodeId::new(9999)).is_none());
    }

    #[test]
    fn test_get_node_mut() {
        let mut store = GraphStore::new();
        let id = store.create_node("Person");
        {
            let node = store.get_node_mut(id).unwrap();
            node.set_property("name".to_string(), PropertyValue::String("Alice".to_string()));
        }
        let node = store.get_node(id).unwrap();
        assert_eq!(
            node.get_property("name"),
            Some(&PropertyValue::String("Alice".to_string()))
        );

        // Non-existent node
        assert!(store.get_node_mut(NodeId::new(9999)).is_none());
    }

    #[test]
    fn test_has_node() {
        let mut store = GraphStore::new();
        let id = store.create_node("A");
        assert!(store.has_node(id));
        store.delete_node("default", id).unwrap();
        assert!(!store.has_node(id));
    }

    #[test]
    fn test_set_node_property() {
        let mut store = GraphStore::new();
        let id = store.create_node("Person");
        store.set_node_property("default", id, "age", PropertyValue::Integer(30)).unwrap();
        let node = store.get_node(id).unwrap();
        assert_eq!(
            store.node_property(node.id, "age").as_ref(),
            Some(&PropertyValue::Integer(30))
        );

        // Update existing property
        store.set_node_property("default", id, "age", PropertyValue::Integer(31)).unwrap();
        let node = store.get_node(id).unwrap();
        assert_eq!(
            store.node_property(node.id, "age").as_ref(),
            Some(&PropertyValue::Integer(31))
        );

        // Non-existent node
        let result = store.set_node_property("default", NodeId::new(9999), "x", PropertyValue::Null);
        assert!(result.is_err());
    }

    #[test]
    fn test_create_edge_with_properties() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Person");

        let mut props = std::collections::HashMap::new();
        props.insert("since".to_string(), PropertyValue::Integer(2020));
        props.insert("weight".to_string(), PropertyValue::Float(0.8));

        let eid = store.create_edge_with_properties(a, b, "KNOWS", props).unwrap();
        let edge = store.get_edge(eid).unwrap();
        assert_eq!(edge.source, a);
        assert_eq!(edge.target, b);
        assert_eq!(edge.get_property("since"), Some(&PropertyValue::Integer(2020)));
        assert_eq!(edge.get_property("weight"), Some(&PropertyValue::Float(0.8)));
    }

    #[test]
    fn test_create_edge_with_properties_invalid_nodes() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let props = std::collections::HashMap::new();

        // Invalid target
        let result = store.create_edge_with_properties(a, NodeId::new(9999), "E", props.clone());
        assert!(result.is_err());

        // Invalid source
        let result = store.create_edge_with_properties(NodeId::new(9999), a, "E", props);
        assert!(result.is_err());
    }

    #[test]
    fn test_get_edge_and_has_edge() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let eid = store.create_edge(a, b, "LINKS").unwrap();

        assert!(store.has_edge(eid));
        let edge = store.get_edge(eid).unwrap();
        assert_eq!(edge.source, a);
        assert_eq!(edge.target, b);

        // Non-existent
        assert!(!store.has_edge(EdgeId::new(9999)));
        assert!(store.get_edge(EdgeId::new(9999)).is_none());
    }

    #[test]
    fn test_get_edge_properties_mut() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let eid = store.create_edge(a, b, "LINKS").unwrap();

        {
            let props = store.get_edge_properties_mut(eid).unwrap();
            props.insert("weight".to_string(), PropertyValue::Float(1.5));
        }
        let edge = store.get_edge(eid).unwrap();
        assert_eq!(edge.get_property("weight"), Some(&PropertyValue::Float(1.5)));

        assert!(store.get_edge_properties_mut(EdgeId::new(9999)).is_none());
    }

    #[test]
    fn test_get_outgoing_edge_targets() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let c = store.create_node("C");
        let e1 = store.create_edge(a, b, "KNOWS").unwrap();
        let e2 = store.create_edge(a, c, "LIKES").unwrap();

        let targets = store.get_outgoing_edge_targets(a);
        assert_eq!(targets.len(), 2);
        // Each tuple is (EdgeId, source, target, EdgeType)
        let edge_ids: Vec<EdgeId> = targets.iter().map(|t| t.0).collect();
        assert!(edge_ids.contains(&e1));
        assert!(edge_ids.contains(&e2));

        // Node with no outgoing edges
        let targets = store.get_outgoing_edge_targets(b);
        assert!(targets.is_empty());
    }

    #[test]
    fn test_get_incoming_edge_sources() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let c = store.create_node("C");
        store.create_edge(a, c, "KNOWS").unwrap();
        store.create_edge(b, c, "LIKES").unwrap();

        let sources = store.get_incoming_edge_sources(c);
        assert_eq!(sources.len(), 2);
        let src_nodes: Vec<NodeId> = sources.iter().map(|t| t.1).collect();
        assert!(src_nodes.contains(&a));
        assert!(src_nodes.contains(&b));

        // Node with no incoming edges
        let sources = store.get_incoming_edge_sources(a);
        assert!(sources.is_empty());
    }

    #[test]
    fn test_all_nodes() {
        let mut store = GraphStore::new();
        assert!(store.all_nodes().is_empty());

        store.create_node("A");
        store.create_node("B");
        store.create_node("C");
        assert_eq!(store.all_nodes().len(), 3);
    }

    #[test]
    fn test_all_edges() {
        let mut store = GraphStore::new();
        assert!(store.all_edges().is_empty());

        let a = store.create_node("A");
        let b = store.create_node("B");
        let c = store.create_node("C");
        store.create_edge(a, b, "R1").unwrap();
        store.create_edge(b, c, "R2").unwrap();
        assert_eq!(store.all_edges().len(), 2);
    }

    #[test]
    fn test_compute_statistics() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Person");
        let c = store.create_node("Company");
        store.get_node_mut(a).unwrap().set_property("name".to_string(), PropertyValue::String("Alice".to_string()));
        store.get_node_mut(b).unwrap().set_property("name".to_string(), PropertyValue::String("Bob".to_string()));
        store.get_node_mut(c).unwrap().set_property("name".to_string(), PropertyValue::String("Acme".to_string()));
        store.create_edge(a, b, "KNOWS").unwrap();
        store.create_edge(a, c, "WORKS_AT").unwrap();

        let stats = store.compute_statistics();
        assert_eq!(stats.total_nodes, 3);
        assert_eq!(stats.total_edges, 2);
        assert_eq!(*stats.label_counts.get(&Label::new("Person")).unwrap(), 2);
        assert_eq!(*stats.label_counts.get(&Label::new("Company")).unwrap(), 1);
        assert_eq!(*stats.edge_type_counts.get(&EdgeType::new("KNOWS")).unwrap(), 1);
        assert_eq!(*stats.edge_type_counts.get(&EdgeType::new("WORKS_AT")).unwrap(), 1);
        assert!(stats.avg_out_degree > 0.0);
        // Property stats should exist for Person.name
        let person_name_stats = stats.property_stats.get(&(Label::new("Person"), "name".to_string()));
        assert!(person_name_stats.is_some());
        let ps = person_name_stats.unwrap();
        assert_eq!(ps.null_fraction, 0.0); // All Person nodes have "name"
        assert_eq!(ps.distinct_count, 2); // Alice, Bob
    }

    #[test]
    fn test_compute_statistics_empty_graph() {
        let store = GraphStore::new();
        let stats = store.compute_statistics();
        assert_eq!(stats.total_nodes, 0);
        assert_eq!(stats.total_edges, 0);
        assert_eq!(stats.avg_out_degree, 0.0);
        assert!(stats.label_counts.is_empty());
        assert!(stats.edge_type_counts.is_empty());
    }

    #[test]
    fn test_label_node_count() {
        let mut store = GraphStore::new();
        store.create_node("Person");
        store.create_node("Person");
        store.create_node("Company");

        assert_eq!(store.label_node_count(&Label::new("Person")), 2);
        assert_eq!(store.label_node_count(&Label::new("Company")), 1);
        assert_eq!(store.label_node_count(&Label::new("NotExist")), 0);
    }

    #[test]
    fn test_edge_type_count() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let c = store.create_node("C");
        store.create_edge(a, b, "KNOWS").unwrap();
        store.create_edge(a, c, "KNOWS").unwrap();
        store.create_edge(b, c, "LIKES").unwrap();

        assert_eq!(store.edge_type_count(&EdgeType::new("KNOWS")), 2);
        assert_eq!(store.edge_type_count(&EdgeType::new("LIKES")), 1);
        assert_eq!(store.edge_type_count(&EdgeType::new("NOPE")), 0);
    }

    #[test]
    fn test_all_labels() {
        let mut store = GraphStore::new();
        store.create_node("Person");
        store.create_node("Company");
        store.create_node("Person"); // duplicate label

        let labels = store.all_labels();
        assert_eq!(labels.len(), 2);
        let label_strs: Vec<&str> = labels.iter().map(|l| l.as_str()).collect();
        assert!(label_strs.contains(&"Person"));
        assert!(label_strs.contains(&"Company"));
    }

    #[test]
    fn test_all_edge_types() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let c = store.create_node("C");
        store.create_edge(a, b, "KNOWS").unwrap();
        store.create_edge(b, c, "LIKES").unwrap();

        let types = store.all_edge_types();
        assert_eq!(types.len(), 2);
        let type_strs: Vec<&str> = types.iter().map(|t| t.as_str()).collect();
        assert!(type_strs.contains(&"KNOWS"));
        assert!(type_strs.contains(&"LIKES"));
    }

    #[test]
    fn test_get_node_at_version() {
        let mut store = GraphStore::new();
        let id = store.create_node("Person");
        let v0 = store.get_node(id).unwrap().version;

        // Node at its creation version should exist
        let node = store.get_node_at_version(id, v0);
        assert!(node.is_some());
        assert!(node.unwrap().labels.contains(&Label::new("Person")));

        // Node at a version before creation should not exist
        // (only if v0 > 0, otherwise any version >= 0 finds it)
        if v0 > 0 {
            assert!(store.get_node_at_version(id, v0 - 1).is_none());
        }

        // Non-existent node
        assert!(store.get_node_at_version(NodeId::new(9999), 0).is_none());
    }

    #[test]
    fn test_get_edge_at_version() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let eid = store.create_edge(a, b, "KNOWS").unwrap();
        let v0 = store.get_edge(eid).unwrap().version;

        // Edge at version 0 should exist
        assert!(store.get_edge_at_version(eid, v0).is_some());

        // Non-existent edge
        assert!(store.get_edge_at_version(EdgeId::new(9999), 0).is_none());
    }

    #[test]
    fn test_edge_view_from_create_edge() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Company");
        let eid = store.create_edge(a, b, "WORKS_AT").unwrap();

        let view = store.get_edge_view(eid).unwrap();
        assert_eq!(view.id, eid);
        assert_eq!(view.source, a);
        assert_eq!(view.target, b);
        assert_eq!(view.edge_type.as_str(), "WORKS_AT");
    }

    #[test]
    fn test_edge_view_from_stub() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let eid = store.create_edge_stub(a, b, "LINKS").unwrap();

        let view = store.get_edge_view(eid).unwrap();
        assert_eq!(view.id, eid);
        assert_eq!(view.source, a);
        assert_eq!(view.target, b);
        assert_eq!(view.edge_type.as_str(), "LINKS");

        // With arena removal, stubs are now fully queryable via DS-07c reconstruction
        let edge = store.get_edge(eid).unwrap();
        assert_eq!(edge.source, a);
        assert_eq!(edge.target, b);
        assert_eq!(edge.edge_type.as_str(), "LINKS");
    }

    #[test]
    fn test_edge_endpoints_populated() {
        let mut store = GraphStore::new();
        let a = store.create_node("X");
        let b = store.create_node("Y");
        let eid = store.create_edge(a, b, "REL").unwrap();

        let (src, tgt) = store.get_edge_endpoints(eid).unwrap();
        assert_eq!(src, a);
        assert_eq!(tgt, b);
    }

    #[test]
    fn test_edge_endpoints_nonexistent() {
        let store = GraphStore::new();
        assert!(store.get_edge_endpoints(EdgeId::new(999)).is_none());
    }

    #[test]
    fn test_sparse_edge_properties() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");

        // Edge without properties
        let e1 = store.create_edge(a, b, "PLAIN").unwrap();
        assert!(store.get_edge_properties(e1).is_none());

        // Edge with properties
        let mut props = PropertyMap::new();
        props.insert("weight".into(), PropertyValue::Float(0.5));
        let e2 = store.create_edge_with_properties(a, b, "WEIGHTED", props).unwrap();
        // The column holds it; the row keeps no copy (#545, #1200 step 5).
        assert_eq!(store.edge_property(e2, "weight"), Some(PropertyValue::Float(0.5)));
        assert!(store.get_edge_properties(e2).is_none_or(|p| p.is_empty()));
    }

    #[test]
    fn set_edge_properties_sparse_writes_the_column_and_null_removes() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let eid = store.create_edge(a, b, "R").unwrap();
        store.set_edge_properties_sparse(
            eid,
            [("w", PropertyValue::Float(2.5)), ("k", PropertyValue::Integer(7))],
        );
        let idx = eid.as_u64() as usize;
        assert_eq!(store.edge_columns.get_property(idx, "w"), PropertyValue::Float(2.5));
        assert_eq!(store.edge_property(eid, "k"), Some(PropertyValue::Integer(7)));
        assert!(
            store.get_edge_properties(eid).is_none_or(|p| p.is_empty()),
            "the row keeps a second copy (#545)"
        );
        store.set_edge_properties_sparse(eid, [("w", PropertyValue::Null)]);
        assert!(store.edge_columns.get_property(idx, "w").is_null());
        assert_eq!(store.edge_property(eid, "w"), None);
        assert_eq!(store.edge_property(eid, "k"), Some(PropertyValue::Integer(7)));
    }

    #[test]
    fn set_edge_property_sparse_writes_the_column() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let eid = store.create_edge(a, b, "R").unwrap();
        store.set_edge_property_sparse(eid, "w", PropertyValue::Float(2.5));
        assert_eq!(
            store.edge_columns.get_property(eid.as_u64() as usize, "w"),
            PropertyValue::Float(2.5)
        );
        assert_eq!(store.edge_property(eid, "w"), Some(PropertyValue::Float(2.5)));
    }

    #[test]
    fn test_set_edge_property_sparse() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let eid = store.create_edge_stub(a, b, "REL").unwrap();

        // Stub starts with no properties
        assert!(store.get_edge_properties(eid).is_none());

        // Add property via sparse map
        store.set_edge_property_sparse(eid, "key", PropertyValue::String("val".into()));
        assert_eq!(store.edge_property(eid, "key"), Some(PropertyValue::String("val".into())));
        assert!(store.get_edge_properties(eid).is_none_or(|p| p.is_empty()), "the row keeps a second copy");
    }

    #[test]
    fn test_edge_view_nonexistent() {
        let store = GraphStore::new();
        assert!(store.get_edge_view(EdgeId::new(42)).is_none());
    }

    #[test]
    fn test_edge_view_multiple_types() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Person");

        let e1 = store.create_edge(a, b, "KNOWS").unwrap();
        let e2 = store.create_edge(a, b, "FOLLOWS").unwrap();
        let e3 = store.create_edge_stub(b, a, "BLOCKS").unwrap();

        let v1 = store.get_edge_view(e1).unwrap();
        let v2 = store.get_edge_view(e2).unwrap();
        let v3 = store.get_edge_view(e3).unwrap();

        assert_eq!(v1.edge_type.as_str(), "KNOWS");
        assert_eq!(v2.edge_type.as_str(), "FOLLOWS");
        assert_eq!(v3.edge_type.as_str(), "BLOCKS");
        assert_eq!(v3.source, b);
        assert_eq!(v3.target, a);
    }

    #[test]
    fn test_create_vector_index() {
        let store = GraphStore::new();
        let result = store.create_vector_index("Person", "embedding", 128, crate::vector::DistanceMetric::Cosine);
        assert!(result.is_ok());

        // Creating a second index with different label should also succeed
        let result2 = store.create_vector_index("Document", "vec", 256, crate::vector::DistanceMetric::L2);
        assert!(result2.is_ok());
    }

    #[test]
    fn test_set_node_property_updates_in_place() {
        let mut store = GraphStore::new();
        let id = store.create_node("Person");
        store.set_node_property("default", id, "name", PropertyValue::String("Alice".to_string())).unwrap();

        // Same version update — in-place
        store.set_node_property("default", id, "name", PropertyValue::String("Bob".to_string())).unwrap();
        let node = store.get_node(id).unwrap();
        assert_eq!(store.node_property(node.id, "name").as_ref(), Some(&PropertyValue::String("Bob".to_string())));

        // Add another property
        store.set_node_property("default", id, "age", PropertyValue::Integer(30)).unwrap();
        let node = store.get_node(id).unwrap();
        assert_eq!(store.node_property(node.id, "age").as_ref(), Some(&PropertyValue::Integer(30)));
        assert_eq!(store.node_property(node.id, "name").as_ref(), Some(&PropertyValue::String("Bob".to_string())));
    }

    // ========== Coverage Enhancement Tests ==========

    #[test]
    fn test_graph_error_display_node_not_found() {
        let err = GraphError::NodeNotFound(NodeId::new(42));
        assert_eq!(format!("{}", err), "Node NodeId(42) not found");
    }

    #[test]
    fn test_graph_error_display_edge_not_found() {
        let err = GraphError::EdgeNotFound(EdgeId::new(7));
        assert_eq!(format!("{}", err), "Edge EdgeId(7) not found");
    }

    #[test]
    fn test_graph_error_display_node_already_exists() {
        let err = GraphError::NodeAlreadyExists(NodeId::new(1));
        assert_eq!(format!("{}", err), "Node NodeId(1) already exists");
    }

    #[test]
    fn test_graph_error_display_edge_already_exists() {
        let err = GraphError::EdgeAlreadyExists(EdgeId::new(3));
        assert_eq!(format!("{}", err), "Edge EdgeId(3) already exists");
    }

    #[test]
    fn test_graph_error_display_invalid_edge_source() {
        let err = GraphError::InvalidEdgeSource(NodeId::new(99));
        assert_eq!(format!("{}", err), "Invalid edge: source node NodeId(99) does not exist");
    }

    #[test]
    fn test_graph_error_display_invalid_edge_target() {
        let err = GraphError::InvalidEdgeTarget(NodeId::new(88));
        assert_eq!(format!("{}", err), "Invalid edge: target node NodeId(88) does not exist");
    }

    #[test]
    fn test_graph_error_equality() {
        assert_eq!(GraphError::NodeNotFound(NodeId::new(1)), GraphError::NodeNotFound(NodeId::new(1)));
        assert_ne!(GraphError::NodeNotFound(NodeId::new(1)), GraphError::NodeNotFound(NodeId::new(2)));
        assert_ne!(GraphError::NodeNotFound(NodeId::new(1)), GraphError::EdgeNotFound(EdgeId::new(1)));
    }

    #[test]
    fn test_graph_statistics_estimate_label_scan() {
        let mut store = GraphStore::new();
        for _ in 0..50 {
            store.create_node("Person");
        }
        for _ in 0..20 {
            store.create_node("Company");
        }
        let stats = store.compute_statistics();
        assert_eq!(stats.estimate_label_scan(&Label::new("Person")), 50);
        assert_eq!(stats.estimate_label_scan(&Label::new("Company")), 20);
        // Unknown label falls back to total_nodes (all-node scan estimate)
        assert_eq!(stats.estimate_label_scan(&Label::new("Unknown")), 70);
    }

    #[test]
    fn test_graph_statistics_estimate_expand() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let c = store.create_node("C");
        store.create_edge(a, b, "KNOWS").unwrap();
        store.create_edge(a, c, "KNOWS").unwrap();
        store.create_edge(b, c, "LIKES").unwrap();

        let stats = store.compute_statistics();
        assert_eq!(stats.estimate_expand(Some(&EdgeType::new("KNOWS"))) as usize, 2);
        assert_eq!(stats.estimate_expand(Some(&EdgeType::new("LIKES"))) as usize, 1);
        assert_eq!(stats.estimate_expand(Some(&EdgeType::new("NOPE"))) as usize, 0);
        // None means all edges
        assert_eq!(stats.estimate_expand(None) as usize, 3);
    }

    #[test]
    fn test_graph_statistics_estimate_equality_selectivity() {
        let mut store = GraphStore::new();
        for i in 0..10 {
            let id = store.create_node("Person");
            store.get_node_mut(id).unwrap().set_property(
                "city".to_string(),
                PropertyValue::String(format!("City{}", i % 5)),
            );
        }
        let stats = store.compute_statistics();
        // 5 distinct cities among 10 Person nodes => selectivity = 1/5 = 0.2
        let sel = stats.estimate_equality_selectivity(&Label::new("Person"), "city");
        assert!((sel - 0.2).abs() < 0.01);
        // Unknown property should return default 0.1
        let default_sel = stats.estimate_equality_selectivity(&Label::new("Person"), "unknown_prop");
        assert!((default_sel - 0.1).abs() < 0.01);
        // Unknown label should return default 0.1
        let default_sel2 = stats.estimate_equality_selectivity(&Label::new("NotExist"), "city");
        assert!((default_sel2 - 0.1).abs() < 0.01);
    }

    #[test]
    fn test_graph_statistics_format() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Company");
        store.create_edge(a, b, "WORKS_AT").unwrap();

        let stats = store.compute_statistics();
        let formatted = stats.format();
        assert!(formatted.contains("Graph Statistics:"));
        assert!(formatted.contains("Total nodes: 2"));
        assert!(formatted.contains("Total edges: 1"));
        assert!(formatted.contains("Avg out-degree:"));
        assert!(formatted.contains(":Person"));
        assert!(formatted.contains(":Company"));
        assert!(formatted.contains(":WORKS_AT"));
    }

    #[test]
    fn test_graph_statistics_property_null_fraction() {
        let mut store = GraphStore::new();
        // Create 4 Person nodes, only 2 have the "email" property
        for i in 0..4 {
            let id = store.create_node("Person");
            store.get_node_mut(id).unwrap().set_property(
                "name".to_string(),
                PropertyValue::String(format!("Person{}", i)),
            );
            if i < 2 {
                store.get_node_mut(id).unwrap().set_property(
                    "email".to_string(),
                    PropertyValue::String(format!("person{}@example.com", i)),
                );
            }
        }
        let stats = store.compute_statistics();
        // name should have null_fraction = 0.0 (all 4 have it)
        let name_stats = stats.property_stats.get(&(Label::new("Person"), "name".to_string())).unwrap();
        assert_eq!(name_stats.null_fraction, 0.0);
        // email should have null_fraction = 0.5 (2 out of 4 have it)
        let email_stats = stats.property_stats.get(&(Label::new("Person"), "email".to_string())).unwrap();
        assert!((email_stats.null_fraction - 0.5).abs() < 0.01);
    }

    #[test]
    fn test_vector_search_with_data() {
        let mut store = GraphStore::new();
        // Create a 4-dimensional index
        store.create_vector_index("Document", "embedding", 4, crate::vector::DistanceMetric::Cosine).unwrap();

        // Add some vectors, for nodes that exist and carry the label: search
        // returns no other (#1605).
        let n1 = store.create_node("Document");
        let n2 = store.create_node("Document");
        let n3 = store.create_node("Document");
        let v1 = vec![1.0, 0.0, 0.0, 0.0];
        let v2 = vec![0.0, 1.0, 0.0, 0.0];
        let v3 = vec![0.9, 0.1, 0.0, 0.0]; // close to v1

        store.vector_index.add_vector("Document", "embedding", n1, &v1).unwrap();
        store.vector_index.add_vector("Document", "embedding", n2, &v2).unwrap();
        store.vector_index.add_vector("Document", "embedding", n3, &v3).unwrap();

        // Search for vectors similar to v1
        let results = store.vector_search("Document", "embedding", &[1.0, 0.0, 0.0, 0.0], 2).unwrap();
        assert_eq!(results.len(), 2);
        // n1 should be the closest (exact match)
        assert_eq!(results[0].0, n1);
    }

    #[test]
    fn test_vector_search_nonexistent_index() {
        let store = GraphStore::new();
        // A search over an index that does not exist is an error that names
        // it, not an empty answer that looks like "nothing matched" (#1660).
        let err = store.vector_search("NoLabel", "noprop", &[1.0, 2.0], 5).unwrap_err();
        assert!(err.to_string().contains("no vector index on :NoLabel(noprop)"), "{err}");
    }

    #[test]
    fn test_clear_thorough() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Company");
        store.set_node_property("default", a, "name", PropertyValue::String("Alice".to_string())).unwrap();
        let eid = store.create_edge(a, b, "WORKS_AT").unwrap();

        // Verify state before clear
        assert_eq!(store.node_count(), 2);
        assert_eq!(store.edge_count(), 1);
        assert_eq!(store.all_labels().len(), 2);
        assert_eq!(store.all_edge_types().len(), 1);
        assert!(store.has_node(a));
        assert!(store.has_edge(eid));

        store.clear();

        // Verify everything is cleaned up
        assert_eq!(store.node_count(), 0);
        assert_eq!(store.edge_count(), 0);
        assert!(store.all_labels().is_empty());
        assert!(store.all_edge_types().is_empty());
        assert!(!store.has_node(a));
        assert!(!store.has_edge(eid));
        assert!(store.get_nodes_by_label(&Label::new("Person")).is_empty());
        assert!(store.get_edges_by_type(&EdgeType::new("WORKS_AT")).is_empty());

        // After clear, creating new nodes should start from ID 1 again
        let new_node = store.create_node("NewLabel");
        assert_eq!(new_node, NodeId::new(1));
    }

    #[test]
    fn test_delete_edge_verifies_edge_type_index_cleanup() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let c = store.create_node("C");

        let e1 = store.create_edge(a, b, "KNOWS").unwrap();
        let e2 = store.create_edge(a, c, "KNOWS").unwrap();
        assert_eq!(store.get_edges_by_type(&EdgeType::new("KNOWS")).len(), 2);

        // Delete one edge
        store.delete_edge(e1).unwrap();
        assert_eq!(store.get_edges_by_type(&EdgeType::new("KNOWS")).len(), 1);

        // Delete the other
        store.delete_edge(e2).unwrap();
        assert_eq!(store.get_edges_by_type(&EdgeType::new("KNOWS")).len(), 0);
    }

    #[test]
    fn test_delete_edge_nonexistent() {
        let mut store = GraphStore::new();
        let result = store.delete_edge(EdgeId::new(999));
        assert_eq!(result, Err(GraphError::EdgeNotFound(EdgeId::new(999))));
    }

    #[test]
    fn test_delete_node_nonexistent() {
        let mut store = GraphStore::new();
        let result = store.delete_node("default", NodeId::new(999));
        assert_eq!(result, Err(GraphError::NodeNotFound(NodeId::new(999))));
    }

    #[test]
    fn test_delete_node_removes_from_label_index() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let _b = store.create_node("Person");
        assert_eq!(store.get_nodes_by_label(&Label::new("Person")).len(), 2);

        store.delete_node("default", a).unwrap();
        assert_eq!(store.get_nodes_by_label(&Label::new("Person")).len(), 1);
    }

    #[test]
    fn test_delete_node_cascades_edges() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let c = store.create_node("C");
        store.create_edge(a, b, "E1").unwrap();
        store.create_edge(c, a, "E2").unwrap();

        assert_eq!(store.edge_count(), 2);
        store.delete_node("default", a).unwrap();
        assert_eq!(store.edge_count(), 0);
        // b and c should still exist
        assert!(store.has_node(b));
        assert!(store.has_node(c));
    }

    #[test]
    fn test_edge_id_reuse() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let c = store.create_node("C");

        let e1 = store.create_edge(a, b, "X").unwrap();
        store.delete_edge(e1).unwrap();

        // Next edge should reuse e1's ID
        let e2 = store.create_edge(a, c, "Y").unwrap();
        assert_eq!(e2, e1);
    }

    #[test]
    fn test_insert_recovered_node() {
        let mut store = GraphStore::new();
        let node = Node::new(NodeId::new(10), Label::new("Recovered"));

        store.insert_recovered_node(node);
        assert!(store.has_node(NodeId::new(10)));
        assert_eq!(store.get_nodes_by_label(&Label::new("Recovered")).len(), 1);

        // Next node created should have ID > 10
        let new_id = store.create_node("New");
        assert!(new_id.as_u64() > 10);
    }

    #[test]
    fn test_insert_recovered_edge() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");

        let edge = Edge::new(EdgeId::new(50), a, b, EdgeType::new("RECOVERED"));
        store.insert_recovered_edge(edge).unwrap();

        assert!(store.has_edge(EdgeId::new(50)));
        assert_eq!(store.get_outgoing_edges(a).len(), 1);
        assert_eq!(store.get_incoming_edges(b).len(), 1);
        assert_eq!(store.get_edges_by_type(&EdgeType::new("RECOVERED")).len(), 1);

        // Next edge should have ID > 50
        let new_eid = store.create_edge(a, b, "NEW").unwrap();
        assert!(new_eid.as_u64() > 50);
    }

    #[test]
    fn test_insert_recovered_edge_invalid_source() {
        let mut store = GraphStore::new();
        let b = store.create_node("B");
        let edge = Edge::new(EdgeId::new(1), NodeId::new(999), b, EdgeType::new("E"));
        let result = store.insert_recovered_edge(edge);
        assert_eq!(result, Err(GraphError::InvalidEdgeSource(NodeId::new(999))));
    }

    #[test]
    fn test_insert_recovered_edge_invalid_target() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let edge = Edge::new(EdgeId::new(1), a, NodeId::new(999), EdgeType::new("E"));
        let result = store.insert_recovered_edge(edge);
        assert_eq!(result, Err(GraphError::InvalidEdgeTarget(NodeId::new(999))));
    }

    #[test]
    fn test_default_impl() {
        let store = GraphStore::default();
        assert_eq!(store.node_count(), 0);
        assert_eq!(store.edge_count(), 0);
    }

    #[test]
    fn test_mvcc_cow_versioning() {
        let mut store = GraphStore::new();
        let id = store.create_node("Person");
        store.set_node_property("default", id, "name", PropertyValue::String("Alice".to_string())).unwrap();

        // Bump version to trigger COW
        store.current_version = 2;
        store.set_node_property("default", id, "name", PropertyValue::String("Bob".to_string())).unwrap();

        // Latest version should be Bob
        let latest = store.get_node(id).unwrap();
        assert_eq!(store.node_property(latest.id, "name").as_ref(), Some(&PropertyValue::String("Bob".to_string())));
        assert_eq!(latest.version, 2);

        // Version 1 should still be Alice
        let v1 = store.get_node_at_version(id, 1).unwrap();
        assert_eq!(v1.get_property("name"), Some(&PropertyValue::String("Alice".to_string())));
        assert_eq!(v1.version, 1);
    }

    #[test]
    fn test_get_outgoing_edge_targets_detail() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let c = store.create_node("C");
        let e1 = store.create_edge(a, b, "KNOWS").unwrap();
        let e2 = store.create_edge(a, c, "LIKES").unwrap();

        let targets = store.get_outgoing_edge_targets(a);
        assert_eq!(targets.len(), 2);

        // Check that tuples contain correct (edge_id, source, target, edge_type)
        for (eid, src, tgt, etype) in &targets {
            assert_eq!(*src, a);
            if *eid == e1 {
                assert_eq!(*tgt, b);
                assert_eq!(etype.as_str(), "KNOWS");
            } else if *eid == e2 {
                assert_eq!(*tgt, c);
                assert_eq!(etype.as_str(), "LIKES");
            } else {
                panic!("Unexpected edge ID");
            }
        }

        // Non-existent node returns empty
        let empty = store.get_outgoing_edge_targets(NodeId::new(9999));
        assert!(empty.is_empty());
    }

    #[test]
    fn test_get_incoming_edge_sources_detail() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let c = store.create_node("C");
        let e1 = store.create_edge(a, c, "KNOWS").unwrap();
        let e2 = store.create_edge(b, c, "LIKES").unwrap();

        let sources = store.get_incoming_edge_sources(c);
        assert_eq!(sources.len(), 2);

        for (eid, src, tgt, etype) in &sources {
            assert_eq!(*tgt, c);
            if *eid == e1 {
                assert_eq!(*src, a);
                assert_eq!(etype.as_str(), "KNOWS");
            } else if *eid == e2 {
                assert_eq!(*src, b);
                assert_eq!(etype.as_str(), "LIKES");
            } else {
                panic!("Unexpected edge ID");
            }
        }

        // Non-existent node returns empty
        let empty = store.get_incoming_edge_sources(NodeId::new(9999));
        assert!(empty.is_empty());
    }

    #[test]
    fn test_all_labels_empty() {
        let store = GraphStore::new();
        assert!(store.all_labels().is_empty());
    }

    #[test]
    fn test_all_edge_types_empty() {
        let store = GraphStore::new();
        assert!(store.all_edge_types().is_empty());
    }

    #[test]
    fn test_columnar_storage_integration() {
        let mut store = GraphStore::new();
        let id = store.create_node_with_properties(
            "default",
            vec![Label::new("Person")],
            {
                let mut props = PropertyMap::new();
                props.insert("name".to_string(), PropertyValue::String("Alice".to_string()));
                props.insert("age".to_string(), PropertyValue::Integer(30));
                props
            },
        );

        // Verify columnar storage has the values
        let idx = id.as_u64() as usize;
        let name_col = store.node_columns.get_property(idx, "name");
        assert_eq!(name_col, PropertyValue::String("Alice".to_string()));
        let age_col = store.node_columns.get_property(idx, "age");
        assert_eq!(age_col, PropertyValue::Integer(30));
    }

    #[test]
    fn test_edge_columnar_storage_integration() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let mut props = std::collections::HashMap::new();
        props.insert("weight".to_string(), PropertyValue::Float(0.75));
        let eid = store.create_edge_with_properties(a, b, "WEIGHTED", props).unwrap();

        let idx = eid.as_u64() as usize;
        let weight_col = store.edge_columns.get_property(idx, "weight");
        assert_eq!(weight_col, PropertyValue::Float(0.75));
    }

    #[test]
    fn test_set_node_property_updates_columnar_storage() {
        let mut store = GraphStore::new();
        let id = store.create_node("Person");
        store.set_node_property("default", id, "score", PropertyValue::Float(1.0)).unwrap();

        let idx = id.as_u64() as usize;
        assert_eq!(store.node_columns.get_property(idx, "score"), PropertyValue::Float(1.0));

        // Update
        store.set_node_property("default", id, "score", PropertyValue::Float(2.5)).unwrap();
        assert_eq!(store.node_columns.get_property(idx, "score"), PropertyValue::Float(2.5));
    }

    #[test]
    fn test_get_nodes_by_label_after_deletions() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b_id = store.create_node("Person");
        let c = store.create_node("Person");

        store.delete_node("default", b_id).unwrap();
        let persons = store.get_nodes_by_label(&Label::new("Person"));
        assert_eq!(persons.len(), 2);
        let ids: Vec<NodeId> = persons.iter().map(|n| n.id).collect();
        assert!(ids.contains(&a));
        assert!(ids.contains(&c));
        assert!(!ids.contains(&b_id));
    }

    #[test]
    fn test_get_edges_by_type_after_deletion() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let c = store.create_node("C");
        let e1 = store.create_edge(a, b, "KNOWS").unwrap();
        let e2 = store.create_edge(b, c, "KNOWS").unwrap();

        store.delete_edge(e1).unwrap();
        let knows_edges = store.get_edges_by_type(&EdgeType::new("KNOWS"));
        assert_eq!(knows_edges.len(), 1);
        assert_eq!(knows_edges[0].id, e2);
    }

    #[test]
    fn test_all_nodes_after_operations() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        store.create_node("B");
        store.create_node("C");
        store.delete_node("default", a).unwrap();

        let all = store.all_nodes();
        assert_eq!(all.len(), 2);
    }

    #[test]
    fn test_compute_statistics_with_large_sample() {
        let mut store = GraphStore::new();
        // Create more than 1000 nodes to test sample limiting
        for i in 0..1100 {
            let id = store.create_node("BigLabel");
            store.get_node_mut(id).unwrap().set_property(
                "idx".to_string(),
                PropertyValue::Integer(i),
            );
        }
        let stats = store.compute_statistics();
        assert_eq!(stats.total_nodes, 1100);
        // Property stats should exist (sampled from first 1000)
        let idx_stats = stats.property_stats.get(&(Label::new("BigLabel"), "idx".to_string()));
        assert!(idx_stats.is_some());
        let ps = idx_stats.unwrap();
        // All sampled nodes have the property => null_fraction = 0
        assert_eq!(ps.null_fraction, 0.0);
        // distinct_count is from the sample (first 1000 nodes), each has unique value
        assert_eq!(ps.distinct_count, 1000);
    }

    #[test]
    fn test_add_label_then_label_count() {
        let mut store = GraphStore::new();
        let id = store.create_node("Person");
        store.add_label_to_node("default", id, "Employee").unwrap();

        assert_eq!(store.label_node_count(&Label::new("Person")), 1);
        assert_eq!(store.label_node_count(&Label::new("Employee")), 1);
    }

    #[test]
    fn test_insert_recovered_node_with_multiple_labels() {
        let mut store = GraphStore::new();
        let mut node = Node::new(NodeId::new(5), Label::new("Person"));
        node.add_label(Label::new("Employee"));

        store.insert_recovered_node(node);
        assert_eq!(store.get_nodes_by_label(&Label::new("Person")).len(), 1);
        assert_eq!(store.get_nodes_by_label(&Label::new("Employee")).len(), 1);
    }

    #[test]
    fn test_graph_statistics_avg_out_degree() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let c = store.create_node("C");
        let d = store.create_node("D");
        // a -> b, a -> c, a -> d (3 edges, 4 nodes)
        store.create_edge(a, b, "E").unwrap();
        store.create_edge(a, c, "E").unwrap();
        store.create_edge(a, d, "E").unwrap();

        let stats = store.compute_statistics();
        assert!((stats.avg_out_degree - 0.75).abs() < 0.01); // 3/4 = 0.75
    }

    #[test]
    fn test_self_loop_edge() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let eid = store.create_edge(a, a, "SELF").unwrap();

        assert_eq!(store.get_outgoing_edges(a).len(), 1);
        assert_eq!(store.get_incoming_edges(a).len(), 1);

        store.delete_edge(eid).unwrap();
        assert_eq!(store.get_outgoing_edges(a).len(), 0);
        assert_eq!(store.get_incoming_edges(a).len(), 0);
    }

    #[test]
    fn test_get_outgoing_edges_nonexistent_node() {
        let store = GraphStore::new();
        let edges = store.get_outgoing_edges(NodeId::new(999));
        assert!(edges.is_empty());
    }

    #[test]
    fn test_get_incoming_edges_nonexistent_node() {
        let store = GraphStore::new();
        let edges = store.get_incoming_edges(NodeId::new(999));
        assert!(edges.is_empty());
    }

    #[test]
    fn test_get_nodes_by_label_nonexistent() {
        let store = GraphStore::new();
        let nodes = store.get_nodes_by_label(&Label::new("NoSuch"));
        assert!(nodes.is_empty());
    }

    #[test]
    fn test_get_edges_by_type_nonexistent() {
        let store = GraphStore::new();
        let edges = store.get_edges_by_type(&EdgeType::new("NoSuch"));
        assert!(edges.is_empty());
    }

    // ---- edge_between / edges_between tests (TDD) ----

    #[test]
    fn test_edge_between_exists() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");
        let eid = store.create_edge(n1, n2, "KNOWS").unwrap();

        assert_eq!(store.edge_between(n1, n2, Some(&EdgeType::new("KNOWS"))), Some(eid));
    }

    #[test]
    fn test_edge_between_not_exists() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");

        assert_eq!(store.edge_between(n1, n2, Some(&EdgeType::new("KNOWS"))), None);
    }

    #[test]
    fn test_edge_between_wrong_type() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");
        store.create_edge(n1, n2, "KNOWS").unwrap();

        assert_eq!(store.edge_between(n1, n2, Some(&EdgeType::new("FOLLOWS"))), None);
    }

    #[test]
    fn test_edge_between_any_type() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");
        let eid = store.create_edge(n1, n2, "KNOWS").unwrap();

        // None edge_type means any type
        assert_eq!(store.edge_between(n1, n2, None), Some(eid));
    }

    #[test]
    fn test_edge_between_reverse_direction() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");
        store.create_edge(n1, n2, "KNOWS").unwrap();

        // Reverse direction should NOT find the edge
        assert_eq!(store.edge_between(n2, n1, Some(&EdgeType::new("KNOWS"))), None);
    }

    #[test]
    fn test_edges_between_multi() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");
        let eid1 = store.create_edge(n1, n2, "KNOWS").unwrap();
        let eid2 = store.create_edge(n1, n2, "FOLLOWS").unwrap();
        let eid3 = store.create_edge(n1, n2, "KNOWS").unwrap();

        // All edges between n1 and n2 (any type)
        let all = store.edges_between(n1, n2, None);
        assert_eq!(all.len(), 3);

        // Only KNOWS edges
        let knows = store.edges_between(n1, n2, Some(&EdgeType::new("KNOWS")));
        assert_eq!(knows.len(), 2);
        assert!(knows.contains(&eid1));
        assert!(knows.contains(&eid3));

        // Only FOLLOWS edges
        let follows = store.edges_between(n1, n2, Some(&EdgeType::new("FOLLOWS")));
        assert_eq!(follows.len(), 1);
        assert!(follows.contains(&eid2));
    }

    // ---- Sorted adjacency list tests (Phase 1B TDD) ----

    #[test]
    fn test_sorted_adjacency_insert_order() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n3 = store.create_node("Person");
        let n2 = store.create_node("Person");

        // Insert edges to n3 first, then n2 — adjacency should still be sorted by target NodeId
        store.create_edge(n1, n3, "KNOWS").unwrap();
        store.create_edge(n1, n2, "KNOWS").unwrap();

        // Outgoing from n1 should be sorted by target: n2 before n3
        let out = store.outgoing.get(n1.as_u64() as usize).unwrap();
        assert_eq!(out.len(), 2);
        assert!(out[0].0 <= out[1].0, "outgoing adjacency should be sorted by target NodeId");
    }

    #[test]
    fn test_sorted_adjacency_delete() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");
        let n3 = store.create_node("Person");

        let e1 = store.create_edge(n1, n2, "KNOWS").unwrap();
        let _e2 = store.create_edge(n1, n3, "KNOWS").unwrap();

        store.delete_edge(e1).unwrap();

        let out = store.outgoing.get(n1.as_u64() as usize).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].0, n3); // only n3 remains
    }

    #[test]
    fn test_sorted_adjacency_multiple_edges_same_target() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("Person");
        let n2 = store.create_node("Person");

        let e1 = store.create_edge(n1, n2, "KNOWS").unwrap();
        let e2 = store.create_edge(n1, n2, "FOLLOWS").unwrap();

        // Both edges should be to the same target
        let out = store.outgoing.get(n1.as_u64() as usize).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].0, n2);
        assert_eq!(out[1].0, n2);

        // edge_between with binary search should find the right one
        assert!(store.edge_between(n1, n2, Some(&EdgeType::new("KNOWS"))).is_some());
        assert!(store.edge_between(n1, n2, Some(&EdgeType::new("FOLLOWS"))).is_some());
    }

    #[test]
    fn test_edge_between_binary_search_high_degree() {
        let mut store = GraphStore::new();
        let hub = store.create_node("Hub");

        // Create 100 target nodes and edges from hub
        let mut targets = Vec::new();
        for _ in 0..100 {
            let t = store.create_node("Target");
            store.create_edge(hub, t, "LINKS").unwrap();
            targets.push(t);
        }

        // Binary search should find any of them
        for &t in &targets {
            assert!(
                store.edge_between(hub, t, Some(&EdgeType::new("LINKS"))).is_some(),
                "edge_between should find edge to target {:?}", t
            );
        }

        // Non-existent target
        let fake = NodeId::new(9999);
        assert!(store.edge_between(hub, fake, Some(&EdgeType::new("LINKS"))).is_none());
    }

    // ============================
    // DS-07: CSR Compaction Tests
    // ============================

    #[test]
    fn test_compact_adjacency_basic() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Person");
        let c = store.create_node("Person");
        store.create_edge(a, b, "KNOWS").unwrap();
        store.create_edge(a, c, "KNOWS").unwrap();
        store.create_edge(b, c, "LIKES").unwrap();

        // Before compaction: edges in write buffer
        assert_eq!(store.get_outgoing_edges(a).len(), 2);
        assert_eq!(store.get_outgoing_edges(b).len(), 1);
        assert!(store.frozen_outgoing.is_empty());

        // Compact
        store.compact_adjacency();

        // After compaction: same results, data now in frozen tier
        assert!(!store.frozen_outgoing.is_empty());
        assert_eq!(store.get_outgoing_edges(a).len(), 2);
        assert_eq!(store.get_outgoing_edges(b).len(), 1);
        assert_eq!(store.get_incoming_edges(c).len(), 2);

        // edge_between still works
        assert!(store.edge_between(a, b, None).is_some());
        assert!(store.edge_between(a, c, None).is_some());
        assert!(store.edge_between(b, c, None).is_some());
        assert!(store.edge_between(c, a, None).is_none());
    }

    #[test]
    fn test_compact_then_create_edge() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Person");
        let c = store.create_node("Person");
        store.create_edge(a, b, "KNOWS").unwrap();

        // Compact
        store.compact_adjacency();
        assert_eq!(store.get_outgoing_edges(a).len(), 1);

        // Create new edge after compaction — goes to write buffer
        store.create_edge(a, c, "LIKES").unwrap();

        // Should see both: frozen (a→b) + buffer (a→c)
        assert_eq!(store.get_outgoing_edges(a).len(), 2);
        assert!(store.edge_between(a, b, None).is_some()); // frozen
        assert!(store.edge_between(a, c, None).is_some()); // buffer
    }

    #[test]
    fn test_compact_twice() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Person");
        let c = store.create_node("Person");
        store.create_edge(a, b, "KNOWS").unwrap();

        // First compaction
        store.compact_adjacency();
        assert_eq!(store.frozen_outgoing.edge_count(), 1);

        // Add more edges
        store.create_edge(a, c, "LIKES").unwrap();
        store.create_edge(b, c, "FOLLOWS").unwrap();

        // Second compaction — merges frozen + buffer
        store.compact_adjacency();
        assert_eq!(store.frozen_outgoing.edge_count(), 3);
        assert_eq!(store.get_outgoing_edges(a).len(), 2);
        assert_eq!(store.get_outgoing_edges(b).len(), 1);
    }

    #[test]
    fn test_compact_empty_graph() {
        let mut store = GraphStore::new();
        store.compact_adjacency(); // Should not panic
        assert!(store.frozen_outgoing.is_empty());
    }

    #[test]
    fn test_compact_edge_targets() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        store.get_node_mut(a).unwrap().set_property("name", PropertyValue::String("Alice".to_string()));
        let b = store.create_node("Person");
        store.get_node_mut(b).unwrap().set_property("name", PropertyValue::String("Bob".to_string()));
        store.create_edge(a, b, "KNOWS").unwrap();

        store.compact_adjacency();

        // get_outgoing_edge_targets should work with frozen tier
        let targets = store.get_outgoing_edge_targets(a);
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].2, b); // target is b
    }

    #[test]
    fn test_compact_incoming_edges() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Person");
        let c = store.create_node("Person");
        store.create_edge(a, c, "KNOWS").unwrap();
        store.create_edge(b, c, "KNOWS").unwrap();

        store.compact_adjacency();

        // c should have 2 incoming edges from frozen tier
        let incoming = store.get_incoming_edge_sources(c);
        assert_eq!(incoming.len(), 2);
    }

    #[test]
    fn test_compact_edges_between() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Person");
        store.create_edge(a, b, "KNOWS").unwrap();
        store.create_edge(a, b, "LIKES").unwrap();

        store.compact_adjacency();

        // Should find both edges in frozen tier
        let edges = store.edges_between(a, b, None);
        assert_eq!(edges.len(), 2);

        // Filtered
        let knows = store.edges_between(a, b, Some(&EdgeType::new("KNOWS")));
        assert_eq!(knows.len(), 1);
    }

    #[test]
    fn test_compact_memory_savings() {
        // Verify that write buffer is actually cleared after compaction
        let mut store = GraphStore::new();
        let nodes: Vec<NodeId> = (0..100).map(|_| store.create_node("Node")).collect();
        for i in 0..99 {
            store.create_edge(nodes[i], nodes[i + 1], "NEXT").unwrap();
        }

        // Before compaction: write buffer has data
        let buffer_non_empty: usize = store.outgoing.iter().filter(|(_, v)| !v.is_empty()).count();
        assert!(buffer_non_empty > 0);

        store.compact_adjacency();

        // After compaction: write buffer should be empty
        let buffer_non_empty: usize = store.outgoing.iter().filter(|(_, v)| !v.is_empty()).count();
        assert_eq!(buffer_non_empty, 0, "Write buffer should be empty after compaction");
        assert_eq!(store.frozen_outgoing.edge_count(), 99);
    }

    /// A compacted store keeps no per-node write-buffer state: the buffer holds
    /// entries only for nodes with buffered edges, and compaction releases it
    /// (#2487). Before, two empty `Vec` headers per node survived compaction.
    #[test]
    fn test_write_buffer_is_sparse_and_released_by_compaction() {
        let mut store = GraphStore::new();
        let nodes: Vec<NodeId> = (0..1_000).map(|_| store.create_node("Node")).collect();
        // Nodes without edges hold nothing in the buffer.
        assert_eq!(store.memory_report().adjacency_write_buffer, 0);

        store.create_edge(nodes[0], nodes[999], "LINK").unwrap();
        store.create_edge(nodes[0], nodes[500], "LINK").unwrap();
        assert_eq!(store.outgoing.iter().count(), 1);
        assert_eq!(store.incoming.iter().count(), 2);
        assert!(store.memory_report().adjacency_write_buffer > 0);

        store.compact_adjacency();
        assert_eq!(store.memory_report().adjacency_write_buffer, 0);
        assert_eq!(store.outgoing.iter().count(), 0);
        assert_eq!(store.edge_count(), 2);
        let targets: Vec<NodeId> = store
            .get_outgoing_edge_targets(nodes[0])
            .into_iter()
            .map(|(_, _, t, _)| t)
            .collect();
        assert_eq!(targets, vec![nodes[500], nodes[999]]);
        assert_eq!(store.get_incoming_edges(nodes[999]).len(), 1);

        // A write after compaction buffers one node's entry, not one per node.
        let e = store.create_edge(nodes[10], nodes[20], "LINK").unwrap();
        assert_eq!(store.outgoing.iter().count(), 1);
        store.delete_edge(e).unwrap();
        // Emptied lists are removed, not kept as empty headers.
        assert_eq!(store.outgoing.iter().count(), 0);
        assert_eq!(store.incoming.iter().count(), 0);
        assert_eq!(store.edge_count(), 2);

        // Merging keeps every live edge and leaves the buffer released.
        store.create_edge(nodes[999], nodes[0], "BACK").unwrap();
        store.merge_frozen_segments();
        assert_eq!(store.memory_report().adjacency_write_buffer, 0);
        assert_eq!(store.edge_count(), 3);
        assert_eq!(store.get_outgoing_edges(nodes[999]).len(), 1);
        assert_eq!(store.get_incoming_edges(nodes[0]).len(), 1);
    }

    #[test]
    fn test_frozen_adjacency_sorted_and_binary_searchable() {
        // create_edge_stub (used by bulk loaders + snapshot import) appends unsorted
        // and documents "sorted at compact_adjacency()". Enforce that contract here:
        // after compaction, per-node neighbor lists must be sorted by NodeId so
        // binary_search_by_key-based lookups (find_neighbor, find_all_neighbors)
        // work correctly.
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let targets: Vec<NodeId> = (0..8).map(|_| store.create_node("Person")).collect();
        // Insert edges in deliberately unsorted target order via the bulk-load path.
        let order = [5usize, 0, 7, 2, 4, 1, 6, 3];
        for &i in &order {
            store.create_edge_stub(a, targets[i], "KNOWS").unwrap();
        }

        store.compact_adjacency();

        let a_idx = a.0 as usize;
        assert_eq!(store.frozen_outgoing.segments.len(), 1);
        let seg = &store.frozen_outgoing.segments[0];
        let neighbors = seg.neighbors(a_idx);
        assert_eq!(neighbors.len(), 8);

        for w in neighbors.windows(2) {
            assert!(w[0].0 <= w[1].0, "frozen neighbors must be sorted by NodeId");
        }

        for &i in &order {
            assert!(
                seg.find_neighbor(a_idx, targets[i]).is_some(),
                "find_neighbor failed for target {:?}",
                targets[i]
            );
        }
        let absent = NodeId::new(9999);
        assert!(seg.find_neighbor(a_idx, absent).is_none());
    }

    #[test]
    fn test_compact_if_needed_below_threshold_is_noop() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Person");
        store.create_edge_stub(a, b, "KNOWS").unwrap();

        // Threshold is 10, only 1 edge in buffer → no compaction.
        let ran = store.compact_adjacency_if_needed(10);
        assert!(!ran, "should not compact below threshold");
        assert!(store.frozen_outgoing.is_empty());
        assert_eq!(store.adjacency_stats().buffer_edges, 1);
    }

    #[test]
    fn test_compact_if_needed_triggers_at_threshold() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let targets: Vec<NodeId> = (0..5).map(|_| store.create_node("Person")).collect();
        for t in &targets {
            store.create_edge_stub(a, *t, "KNOWS").unwrap();
        }

        let ran = store.compact_adjacency_if_needed(5);
        assert!(ran, "threshold met → compaction must run");
        let stats = store.adjacency_stats();
        assert_eq!(stats.frozen_edges, 5);
        assert_eq!(stats.buffer_edges, 0);
    }

    /// Two compactions leave two frozen segments. Each is sorted by neighbour
    /// id *within itself*, but `neighbors_collected` concatenates them, and
    /// `search_adjacency_slice` binary-searches the result. A concatenation of
    /// sorted lists is not sorted, so the search can miss an edge that is
    /// present -- and `edge_between` reports "no such edge" rather than
    /// failing, which is a wrong answer no caller can detect.
    #[test]
    fn test_edge_between_finds_edge_across_two_frozen_segments() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let targets: Vec<NodeId> = (0..3).map(|_| store.create_node("T")).collect();
        let (n1, n2, n3) = (targets[0], targets[1], targets[2]);

        // Segment one holds the two higher neighbour ids ...
        store.create_edge_stub(a, n2, "R").unwrap();
        store.create_edge_stub(a, n3, "R").unwrap();
        store.compact_adjacency();
        // ... segment two the lowest, so the concatenation runs [n2, n3, n1].
        let e1 = store.create_edge_stub(a, n1, "R").unwrap();
        store.compact_adjacency();
        assert_eq!(store.frozen_outgoing.segments.len(), 2, "two segments is the premise");

        // Every edge is still reachable by walking adjacency ...
        let mut walked = Vec::new();
        store.for_each_outgoing_neighbor(a, None, |t, _| walked.push(t));
        walked.sort();
        assert_eq!(walked, vec![n1, n2, n3], "the walk sees all three");

        // ... so a lookup that claims to answer the same question must agree.
        assert_eq!(
            store.edge_between(a, n1, Some(&EdgeType::new("R"))),
            Some(e1),
            "edge_between missed an edge the adjacency walk finds"
        );
        assert_eq!(store.edges_between(a, n1, Some(&EdgeType::new("R"))), vec![e1]);
    }

    /// The same binary search also runs over the **write buffer**, which is
    /// appended to in creation order and never sorted -- `from_vec_of_vec`
    /// sorts on the way into a frozen segment, which is precisely why the
    /// buffer it reads from need not be. So this needs no compaction at all:
    /// create two edges in descending target order and the search can miss one.
    ///
    /// Tests create nodes and then edges in ascending id order, which leaves
    /// the buffer accidentally sorted and the search accidentally correct.
    #[test]
    fn test_edge_between_finds_edge_in_unsorted_write_buffer() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let targets: Vec<NodeId> = (0..4).map(|_| store.create_node("T")).collect();

        // Descending target order: the buffer holds [t3, t2, t1, t0].
        let mut made = Vec::new();
        for t in targets.iter().rev() {
            made.push((*t, store.create_edge_stub(a, *t, "R").unwrap()));
        }

        for (t, eid) in made {
            assert_eq!(
                store.edge_between(a, t, Some(&EdgeType::new("R"))),
                Some(eid),
                "edge_between missed a->{t:?}, present in the write buffer"
            );
        }
    }

    /// `frozen_outgoing_neighbors` is documented "sorted ... for LeapFrog
    /// joins", and `AdjacencyIterator::seek` binary-searches what it returns.
    /// Across two segments it used to return the bare concatenation, so the
    /// contract the joiner is written against did not hold and a mis-seeked
    /// iterator silently dropped matches (#1071).
    #[test]
    fn test_frozen_neighbors_are_sorted_across_segments() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let targets: Vec<NodeId> = (0..6).map(|_| store.create_node("T")).collect();

        for t in &targets[3..] {
            store.create_edge_stub(a, *t, "R").unwrap();
        }
        store.compact_adjacency();
        for t in &targets[..3] {
            store.create_edge_stub(a, *t, "R").unwrap();
        }
        store.compact_adjacency();
        assert_eq!(store.frozen_outgoing.segments.len(), 2, "two segments is the premise");

        let got = store.frozen_outgoing_neighbors(a.0 as usize);
        assert_eq!(got.len(), 6);
        for w in got.windows(2) {
            assert!(w[0].0 <= w[1].0, "frozen_outgoing_neighbors returned {got:?}, not sorted");
        }
    }

    #[test]
    fn test_compact_if_needed_empty_buffer_is_noop() {
        let mut store = GraphStore::new();
        // Threshold 0 + empty buffer → still a no-op (nothing to do).
        assert!(!store.compact_adjacency_if_needed(0));
        assert!(store.frozen_outgoing.is_empty());
    }

    #[test]
    fn test_frozen_find_all_neighbors_parallel_edges() {
        // Multiple edges to the same neighbor via the unsorted bulk-load path.
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Person");
        let c = store.create_node("Person");
        store.create_edge_stub(a, c, "KNOWS").unwrap();
        store.create_edge_stub(a, b, "KNOWS").unwrap();
        store.create_edge_stub(a, c, "LIKES").unwrap();
        store.create_edge_stub(a, b, "LIKES").unwrap();
        store.create_edge_stub(a, c, "FOLLOWS").unwrap();

        store.compact_adjacency();

        let seg = &store.frozen_outgoing.segments[0];
        let to_b = seg.find_all_neighbors(a.0 as usize, b);
        let to_c = seg.find_all_neighbors(a.0 as usize, c);
        assert_eq!(to_b.len(), 2, "expected 2 edges from a to b");
        assert_eq!(to_c.len(), 3, "expected 3 edges from a to c");
    }

    // ============================================================
    // MVCC Transaction Tests
    // ============================================================

    #[test]
    fn test_begin_transaction() {
        let mut store = GraphStore::new();
        let txn1 = store.begin_transaction(IsolationLevel::ReadCommitted);
        let txn2 = store.begin_transaction(IsolationLevel::SnapshotIsolation);
        assert_eq!(txn1, 1);
        assert_eq!(txn2, 2);
        assert_eq!(store.active_transactions.len(), 2);
        assert_eq!(store.active_transactions[&txn1].isolation, IsolationLevel::ReadCommitted);
        assert_eq!(store.active_transactions[&txn2].isolation, IsolationLevel::SnapshotIsolation);
        assert_eq!(store.active_transactions[&txn1].status, TxnStatus::Active);
    }

    #[test]
    fn test_commit_transaction_bumps_version() {
        let mut store = GraphStore::new();
        let initial_version = store.current_version;
        let txn = store.begin_transaction(IsolationLevel::ReadCommitted);
        let nid = store.create_node("Person");
        store.txn_write_node(txn, nid);
        let commit_v = store.commit_transaction(txn).unwrap();
        assert_eq!(commit_v, initial_version + 1);
        assert_eq!(store.current_version, initial_version + 1);
        assert_eq!(store.active_transactions[&txn].status, TxnStatus::Committed);
    }

    #[test]
    fn test_abort_transaction() {
        let mut store = GraphStore::new();
        let txn = store.begin_transaction(IsolationLevel::ReadCommitted);
        store.abort_transaction(txn).unwrap();
        assert_eq!(store.active_transactions[&txn].status, TxnStatus::Aborted);
        // Can't abort again
        assert!(store.abort_transaction(txn).is_err());
    }

    #[test]
    fn test_snapshot_isolation_reads_start_version() {
        let mut store = GraphStore::new();
        let nid = store.create_node("Person");
        store.set_node_property("default", nid, "name", "Alice").unwrap();

        // Start snapshot txn — sees version 1
        let txn = store.begin_transaction(IsolationLevel::SnapshotIsolation);

        // Another transaction modifies the node
        store.current_version = 2;
        store.set_node_property("default", nid, "name", "Bob").unwrap();

        // Snapshot txn should still see "Alice" (version 1)
        let node = store.get_node_for_txn(txn, nid).unwrap();
        assert_eq!(node.get_property("name").unwrap().as_string(), Some("Alice"));

        // Current version sees "Bob"
        let latest = store.get_node(nid).unwrap();
        assert_eq!(store.node_property(latest.id, "name").as_ref().unwrap().as_string(), Some("Bob"));
    }

    #[test]
    fn test_read_committed_sees_latest() {
        let mut store = GraphStore::new();
        let nid = store.create_node("Person");
        store.set_node_property("default", nid, "name", "Alice").unwrap();

        // Start read-committed txn
        let txn = store.begin_transaction(IsolationLevel::ReadCommitted);

        // Modify after txn starts
        store.current_version = 2;
        store.set_node_property("default", nid, "name", "Bob").unwrap();

        // Read-committed should see "Bob" (latest)
        let node = store.get_node_for_txn(txn, nid).unwrap();
        assert_eq!(node.get_property("name").unwrap().as_string(), Some("Bob"));
    }

    #[test]
    fn test_write_conflict_detection() {
        let mut store = GraphStore::new();
        let nid = store.create_node("Person");
        store.set_node_property("default", nid, "name", "Alice").unwrap();

        // Txn A starts
        let txn_a = store.begin_transaction(IsolationLevel::SnapshotIsolation);
        store.txn_write_node(txn_a, nid);

        // Txn B starts, writes same node, commits first
        let txn_b = store.begin_transaction(IsolationLevel::SnapshotIsolation);
        store.txn_write_node(txn_b, nid);
        store.commit_transaction(txn_b).unwrap(); // B commits → nid.last_commit = version 2

        // Txn A tries to commit → should fail (nid was committed after A started)
        let result = store.commit_transaction(txn_a);
        assert!(result.is_err());
        match result {
            Err(GraphError::WriteConflict(_)) => {} // expected
            other => panic!("Expected WriteConflict, got {:?}", other),
        }
        assert_eq!(store.active_transactions[&txn_a].status, TxnStatus::Aborted);
    }

    #[test]
    fn test_no_conflict_on_disjoint_writes() {
        let mut store = GraphStore::new();
        let n1 = store.create_node("A");
        let n2 = store.create_node("B");

        let txn_a = store.begin_transaction(IsolationLevel::SnapshotIsolation);
        store.txn_write_node(txn_a, n1);

        let txn_b = store.begin_transaction(IsolationLevel::SnapshotIsolation);
        store.txn_write_node(txn_b, n2);

        // Both should commit successfully — no overlap
        store.commit_transaction(txn_a).unwrap();
        store.commit_transaction(txn_b).unwrap();
    }

    #[test]
    fn test_edge_write_conflict() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let eid = store.create_edge(a, b, "REL").unwrap();

        let txn_a = store.begin_transaction(IsolationLevel::SnapshotIsolation);
        store.txn_write_edge(txn_a, eid);

        let txn_b = store.begin_transaction(IsolationLevel::SnapshotIsolation);
        store.txn_write_edge(txn_b, eid);

        let version_a = store.commit_transaction(txn_a).expect("A commits first");

        // `is_err()` was the whole assertion here. It confirmed a call failed
        // and not that the conflict was detected, nor that A's write survived
        // it -- a commit that failed for any other reason passed this test
        // (#1311).
        let err = store
            .commit_transaction(txn_b)
            .expect_err("B wrote the same edge and must conflict");
        assert!(
            matches!(err, GraphError::WriteConflict { .. }),
            "the failure must be a write conflict, not any error: {err:?}"
        );

        // And the half that matters to a user: losing B must not lose A.
        assert!(store.has_edge(eid), "A's edge is gone after B's conflict");
        assert!(
            version_a > 0,
            "A's commit produced a version, so it really did commit"
        );
    }

    #[test]
    fn test_snapshot_isolation_edge_read() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let eid = store.create_edge(a, b, "REL").unwrap();
        store.set_edge_property_sparse(eid, "weight", PropertyValue::Float(1.0));

        // Start snapshot txn
        let txn = store.begin_transaction(IsolationLevel::SnapshotIsolation);

        // Modify edge after txn starts. The write records what it replaces
        // (#1200 step 5), so the test no longer builds a log entry by hand.
        store.current_version = 2;
        store.set_edge_property_sparse(eid, "weight", PropertyValue::Float(9.9));

        // Snapshot sees version-1 properties
        let edge = store.get_edge_for_txn(txn, eid).unwrap();
        // The edge should reconstruct with version-1 properties
        assert_eq!(edge.properties.get("weight"), Some(&PropertyValue::Float(1.0)));
    }

    #[test]
    fn test_transaction_not_found() {
        let mut store = GraphStore::new();
        assert!(store.commit_transaction(999).is_err());
        assert!(store.abort_transaction(999).is_err());
    }

    #[test]
    fn test_double_commit_fails() {
        let mut store = GraphStore::new();
        let txn = store.begin_transaction(IsolationLevel::ReadCommitted);
        store.commit_transaction(txn).unwrap();
        assert!(store.commit_transaction(txn).is_err());
    }

    // ============================================================
    // Version GC Tests
    // ============================================================

    #[test]
    fn test_gc_node_versions() {
        let mut store = GraphStore::new();
        let nid = store.create_node("Person");
        store.set_node_property("default", nid, "name", "v1").unwrap();

        store.current_version = 2;
        store.set_node_property("default", nid, "name", "v2").unwrap();

        store.current_version = 3;
        store.set_node_property("default", nid, "name", "v3").unwrap();

        // Two overwrites are two undo entries; the node is stored once (#1200).
        assert_eq!(store.nodes[nid.as_u64() as usize].len(), 1);
        assert_eq!(store.node_history[&nid].undo.len(), 2);

        // GC below 2: the entry undoing v2 goes; the one undoing v3 stays.
        let (nodes_pruned, _) = store.gc_versions(2);
        assert_eq!(nodes_pruned, 1);
        assert_eq!(store.node_history[&nid].undo.len(), 1);
        let at2 = store.get_node_at_version(nid, 2).unwrap();
        assert_eq!(at2.get_property("name").unwrap().as_string(), Some("v2"));

        // Latest still works
        let latest = store.get_node(nid).unwrap();
        assert_eq!(store.node_property(latest.id, "name").as_ref().unwrap().as_string(), Some("v3"));
    }

    #[test]
    fn test_gc_edge_history() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let eid = store.create_edge(a, b, "REL").unwrap();
        store.set_edge_property_sparse(eid, "w", PropertyValue::Float(1.0));
        store.current_version = 2;
        store.set_edge_property_sparse(eid, "w", PropertyValue::Float(2.0));
        store.current_version = 3;
        store.set_edge_property_sparse(eid, "w", PropertyValue::Float(3.0));

        // Two overwrites, two undo entries (#1200 step 5).
        assert_eq!(store.edge_history[&eid].undo.len(), 2);

        // GC below 2: the entry undoing v2 goes; the one undoing v3 stays.
        let (_, edges_pruned) = store.gc_versions(2);
        assert_eq!(edges_pruned, 1);
        assert_eq!(store.edge_history[&eid].undo.len(), 1);
        let at2 = store.get_edge_at_version(eid, 2).unwrap();
        assert_eq!(at2.properties.get("w"), Some(&PropertyValue::Float(2.0)));
    }

    #[test]
    fn test_gc_watermark_respects_active_txns() {
        let mut store = GraphStore::new();
        store.current_version = 10;

        // Active txn started at version 5
        let txn = store.begin_transaction(IsolationLevel::SnapshotIsolation);
        assert_eq!(store.active_transactions[&txn].start_version, 10);

        store.current_version = 20;

        // Watermark should be 10 (oldest active txn)
        assert_eq!(store.gc_watermark(), 10);

        // After committing the txn, watermark should be current_version (commit bumped it)
        store.commit_transaction(txn).unwrap();
        assert_eq!(store.gc_watermark(), store.current_version);
    }

    #[test]
    fn test_gc_auto() {
        let mut store = GraphStore::new();
        let nid = store.create_node("X");
        store.set_node_property("default", nid, "v", "a").unwrap();

        store.current_version = 2;
        store.set_node_property("default", nid, "v", "b").unwrap();

        store.current_version = 3;
        store.set_node_property("default", nid, "v", "c").unwrap();

        // Two overwrites, two undo entries (#1200).
        assert_eq!(store.node_history[&nid].undo.len(), 2);

        // No active txns → watermark = current_version = 3
        let (pruned, _) = store.gc_auto();
        assert_eq!(pruned, 2); // both entries go; no reader is left below v3
        assert!(!store.node_history.contains_key(&nid));
    }

    #[test]
    fn test_gc_preserves_single_version() {
        let mut store = GraphStore::new();
        let nid = store.create_node("X");
        store.set_node_property("default", nid, "v", "only").unwrap();

        // Single version — GC should be a no-op
        let (pruned, _) = store.gc_versions(100);
        assert_eq!(pruned, 0);
        assert_eq!(store.nodes[nid.as_u64() as usize].len(), 1);
    }

    #[test]
    fn test_gc_cleans_old_transactions() {
        let mut store = GraphStore::new();
        let txn1 = store.begin_transaction(IsolationLevel::ReadCommitted);
        store.commit_transaction(txn1).unwrap();

        store.current_version = 5;
        let txn2 = store.begin_transaction(IsolationLevel::ReadCommitted);
        store.commit_transaction(txn2).unwrap();

        assert_eq!(store.active_transactions.len(), 2);

        // GC with min_version=5 should clean txn1 (committed, start_version=1)
        store.gc_versions(5);
        assert_eq!(store.active_transactions.len(), 1);
        assert!(store.active_transactions.contains_key(&txn2));
    }

    // ============================================================
    // Node history as an undo log (#1200 step 2)
    // ============================================================

    fn prop_at(store: &GraphStore, n: NodeId, version: u64, key: &str) -> Option<PropertyValue> {
        store.get_node_at_version(n, version).and_then(|node| node.get_property(key).cloned())
    }

    #[test]
    fn test_history_is_one_entry_per_changed_key_not_a_node_copy() {
        let mut store = GraphStore::new();
        let n = store.create_node("N");
        for i in 0..20i64 {
            store.set_node_property("default", n, format!("p{i}"), i).unwrap();
        }
        store.current_version = 2;
        store.set_node_property("default", n, "p3", 99i64).unwrap();

        assert_eq!(store.nodes[n.as_u64() as usize].len(), 1, "the write copied the node");
        assert_eq!(store.node_history[&n].undo.len(), 1, "one changed key, one entry");
        assert_eq!(prop_at(&store, n, 1, "p3"), Some(PropertyValue::Integer(3)));
        assert_eq!(prop_at(&store, n, 1, "p4"), Some(PropertyValue::Integer(4)));
        assert_eq!(prop_at(&store, n, 2, "p3"), Some(PropertyValue::Integer(99)));
    }

    #[test]
    fn test_a_store_whose_version_never_advances_keeps_no_history() {
        let mut store = GraphStore::new();
        let n = store.create_node("N");
        for i in 0..100i64 {
            store.set_node_property("default", n, "x", i).unwrap();
        }
        store.remove_node_property(n, "x");
        store.add_label_to_node("default", n, "M").unwrap();
        store.remove_label_from_node(n, &Label::new("N")).unwrap();
        assert!(store.node_history.is_empty(), "history without a version to read it at");
    }

    #[test]
    fn test_two_writes_to_one_key_in_one_version_are_one_entry() {
        let mut store = GraphStore::new();
        let n = store.create_node("N");
        store.set_node_property("default", n, "x", 1i64).unwrap();
        store.current_version = 2;
        store.set_node_property("default", n, "x", 2i64).unwrap();
        store.set_node_property("default", n, "x", 3i64).unwrap();

        assert_eq!(store.node_history[&n].undo.len(), 1);
        assert_eq!(prop_at(&store, n, 1, "x"), Some(PropertyValue::Integer(1)));
        assert_eq!(prop_at(&store, n, 2, "x"), Some(PropertyValue::Integer(3)));
    }

    #[test]
    fn test_keys_added_and_removed_later_are_undone_before_it() {
        let mut store = GraphStore::new();
        let n = store.create_node("N");
        store.set_node_property("default", n, "x", 1i64).unwrap();
        store.current_version = 2;
        store.set_node_property("default", n, "y", 5i64).unwrap();
        // Null removes (#952), and a removal is a write to undo.
        store.set_node_property("default", n, "x", PropertyValue::Null).unwrap();

        assert_eq!(prop_at(&store, n, 1, "x"), Some(PropertyValue::Integer(1)), "removal not undone");
        assert_eq!(prop_at(&store, n, 1, "y"), None, "a key added at v2 is visible at v1");
        assert_eq!(prop_at(&store, n, 2, "x"), None);
        assert_eq!(prop_at(&store, n, 2, "y"), Some(PropertyValue::Integer(5)));
    }

    #[test]
    fn test_label_changes_are_undone_for_an_earlier_version() {
        let mut store = GraphStore::new();
        let n = store.create_node("A");
        store.current_version = 2;
        store.add_label_to_node("default", n, "B").unwrap();
        store.remove_label_from_node(n, &Label::new("A")).unwrap();

        let at1 = store.get_node_at_version(n, 1).unwrap();
        assert!(at1.labels.contains(&Label::new("A")) && !at1.labels.contains(&Label::new("B")));
        let at2 = store.get_node_at_version(n, 2).unwrap();
        assert!(at2.labels.contains(&Label::new("B")) && !at2.labels.contains(&Label::new("A")));
        assert_eq!(store.get_node(n).unwrap().version, 2);
    }

    #[test]
    fn test_a_node_created_after_a_version_is_absent_at_it() {
        let mut store = GraphStore::new();
        store.current_version = 2;
        let n = store.create_node("N");
        assert!(store.get_node_at_version(n, 1).is_none(), "a node was visible before it existed");
        assert!(store.get_node_at_version(n, 2).is_some());

        // No reader is left below v2 once nothing is open, so the birth goes too.
        store.gc_auto();
        assert!(store.node_history.is_empty());
    }

    #[test]
    fn test_a_reused_id_does_not_inherit_the_deleted_nodes_history() {
        let mut store = GraphStore::new();
        let old = store.create_node("Old");
        store.set_node_property("default", old, "x", 1i64).unwrap();
        store.current_version = 2;
        store.set_node_property("default", old, "x", 2i64).unwrap();
        store.delete_node("default", old).unwrap();

        let fresh = store.create_node("Fresh");
        assert_eq!(fresh, old, "the test needs the id reused");
        assert!(store.get_node_at_version(fresh, 1).is_none(), "the new node existed before it was created");
        assert_eq!(prop_at(&store, fresh, 2, "x"), None, "the new node carries the old one's value");
    }

    #[test]
    fn test_history_keeps_a_value_held_only_in_the_column() {
        let mut store = GraphStore::new();
        let n = store.create_node("N");
        // A restored graph holds scalars in the column with an empty row.
        store.node_columns.set_property(n.as_u64() as usize, "x", PropertyValue::Integer(1));
        store.current_version = 2;
        store.set_node_property("default", n, "x", 2i64).unwrap();

        assert_eq!(prop_at(&store, n, 1, "x"), Some(PropertyValue::Integer(1)));
        assert_eq!(prop_at(&store, n, 2, "x"), Some(PropertyValue::Integer(2)));
    }

    // ============================================================
    // Relationship history as an undo log (#1200 step 5)
    // ============================================================

    fn edge_prop_at(store: &GraphStore, e: EdgeId, version: u64, key: &str) -> Option<PropertyValue> {
        store.get_edge_at_version(e, version).and_then(|edge| edge.properties.get(key).cloned())
    }

    fn one_edge_store() -> (GraphStore, EdgeId) {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let e = store.create_edge(a, b, "R").unwrap();
        (store, e)
    }

    #[test]
    fn test_edge_history_is_one_entry_per_changed_key_not_a_map_copy() {
        let (mut store, e) = one_edge_store();
        for i in 0..10i64 {
            store.set_edge_property(e, format!("p{i}"), i).unwrap();
        }
        store.current_version = 2;
        store.set_edge_property(e, "p3", 99i64).unwrap();

        assert_eq!(store.edge_history[&e].undo.len(), 1, "one changed key, one entry");
        assert!(
            matches!(store.edge_history[&e].undo[0], EdgeUndo::Property { .. }),
            "a property write copied the whole map"
        );
        assert_eq!(edge_prop_at(&store, e, 1, "p3"), Some(PropertyValue::Integer(3)));
        assert_eq!(edge_prop_at(&store, e, 1, "p4"), Some(PropertyValue::Integer(4)));
        assert_eq!(edge_prop_at(&store, e, 2, "p3"), Some(PropertyValue::Integer(99)));
    }

    #[test]
    fn test_an_edge_store_whose_version_never_advances_keeps_no_history() {
        let (mut store, e) = one_edge_store();
        for i in 0..100i64 {
            store.set_edge_property(e, "w", i).unwrap();
        }
        store.remove_edge_property(e, "w");
        store.get_edge_properties_mut(e).unwrap().insert("z".to_string(), PropertyValue::Integer(1));
        assert!(store.edge_history.is_empty(), "history without a version to read it at");
    }

    #[test]
    fn test_a_key_added_through_the_mutable_map_is_absent_before_it() {
        let (mut store, e) = one_edge_store();
        store.set_edge_property(e, "w", 1i64).unwrap();
        store.current_version = 2;
        store.get_edge_properties_mut(e).unwrap().insert("z".to_string(), PropertyValue::Integer(7));

        assert_eq!(edge_prop_at(&store, e, 1, "z"), None, "a key added at v2 is visible at v1");
        assert_eq!(edge_prop_at(&store, e, 1, "w"), Some(PropertyValue::Integer(1)));
        assert_eq!(edge_prop_at(&store, e, 2, "z"), Some(PropertyValue::Integer(7)));
    }

    #[test]
    fn test_a_reused_edge_id_does_not_inherit_the_deleted_edges_history() {
        let (mut store, old) = one_edge_store();
        let (a, b) = store.get_edge_endpoints(old).unwrap();
        store.set_edge_property(old, "w", 1i64).unwrap();
        store.current_version = 2;
        store.set_edge_property(old, "w", 2i64).unwrap();
        store.delete_edge(old).unwrap();

        let fresh = store.create_edge(a, b, "R").unwrap();
        assert_eq!(fresh, old, "the test needs the id reused");
        assert!(store.get_edge_at_version(fresh, 1).is_none(), "the new edge existed before it was created");
        assert_eq!(edge_prop_at(&store, fresh, 2, "w"), None, "the new edge carries the old one's value");
    }

    // ============================================================
    // Session transactions: BEGIN / COMMIT / ROLLBACK (#1200 step 6)
    // ============================================================

    #[test]
    fn test_rollback_undoes_a_property_write() {
        let mut store = GraphStore::new();
        let n = store.create_node("N");
        store.set_node_property("default", n, "x", 1i64).unwrap();

        store.begin_session_transaction().unwrap();
        store.set_node_property("default", n, "x", 2i64).unwrap();
        store.add_label_to_node("default", n, "M").unwrap();
        assert_eq!(store.node_property(n, "x"), Some(PropertyValue::Integer(2)));

        store.rollback_session_transaction().unwrap();
        assert_eq!(store.node_property(n, "x"), Some(PropertyValue::Integer(1)), "the write survived a rollback");
        assert!(!store.get_node(n).unwrap().labels.contains(&Label::new("M")), "the label survived a rollback");
        assert_eq!(store.current_version, 1, "the version did not go back");
    }

    #[test]
    fn test_rollback_removes_what_the_transaction_created() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");

        store.begin_session_transaction().unwrap();
        let fresh = store.create_node("B");
        store.set_node_property("default", fresh, "x", 1i64).unwrap();
        let e = store.create_edge(a, fresh, "R").unwrap();
        store.set_edge_property(e, "w", 1i64).unwrap();

        store.rollback_session_transaction().unwrap();
        assert!(store.get_node(fresh).is_none(), "a created node survived a rollback");
        assert_eq!(store.node_count(), 1);
        assert_eq!(store.edge_count(), 0, "a created relationship survived a rollback");
        assert!(store.node_history.is_empty() && store.edge_history.is_empty(), "history outlived the rollback");
    }

    #[test]
    fn test_rollback_restores_a_deleted_node_with_its_relationships() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let e = store.create_edge(a, b, "R").unwrap();
        store.set_node_property("default", a, "x", 1i64).unwrap();
        store.set_edge_property(e, "w", 2i64).unwrap();

        store.begin_session_transaction().unwrap();
        store.delete_node("default", a).unwrap();
        assert!(store.get_node(a).is_none());

        store.rollback_session_transaction().unwrap();
        assert!(store.get_node(a).is_some(), "the deleted node was not restored");
        assert_eq!(store.node_property(a, "x"), Some(PropertyValue::Integer(1)));
        assert_eq!(store.get_nodes_by_label(&Label::new("A")).len(), 1, "the label index was not restored");
        assert_eq!(store.edge_count(), 1, "the deleted relationship was not restored");
        assert_eq!(store.edge_property(e, "w"), Some(PropertyValue::Integer(2)));
    }

    #[test]
    fn test_rollback_restores_a_node_written_then_deleted_in_one_transaction() {
        // Deleting drops the node's history, so a capture taken at deletion
        // time would put back the value the same transaction had written.
        let mut store = GraphStore::new();
        let n = store.create_node("N");
        store.set_node_property("default", n, "x", 1i64).unwrap();

        store.begin_session_transaction().unwrap();
        store.set_node_property("default", n, "x", 2i64).unwrap();
        store.delete_node("default", n).unwrap();

        store.rollback_session_transaction().unwrap();
        assert_eq!(
            store.node_property(n, "x"),
            Some(PropertyValue::Integer(1)),
            "the node came back with the value the rolled-back transaction wrote"
        );
    }

    #[test]
    fn test_commit_keeps_the_writes_and_the_version() {
        let mut store = GraphStore::new();
        let n = store.create_node("N");
        store.set_node_property("default", n, "x", 1i64).unwrap();

        let version = store.begin_session_transaction().unwrap();
        assert_eq!(version, 2);
        store.set_node_property("default", n, "x", 2i64).unwrap();
        assert_eq!(store.commit_session_transaction().unwrap(), 2);

        assert_eq!(store.node_property(n, "x"), Some(PropertyValue::Integer(2)));
        assert_eq!(store.current_version, 2);
        // The committed write is history now: a read before it still sees the old value.
        assert_eq!(prop_at(&store, n, 1, "x"), Some(PropertyValue::Integer(1)));
        assert!(store.session_transaction_version().is_none());
    }

    #[test]
    fn test_only_one_session_transaction_at_a_time() {
        let mut store = GraphStore::new();
        assert_eq!(store.begin_session_transaction().unwrap(), 2);
        assert!(store.begin_session_transaction().is_err(), "a second transaction opened");
        assert_eq!(store.session_transaction_version(), Some(2));
        store.commit_session_transaction().unwrap();
        assert!(store.commit_session_transaction().is_err(), "committing twice succeeded");
        assert!(store.rollback_session_transaction().is_err(), "rolling back with none open succeeded");
    }

    /// A key lookup reads the one node it returns and no other (#542).
    ///
    /// Counted in property reads, not timed: the same lookup against a label of
    /// 10 and of 2,000 nodes reads the same number of values, and a scan of the
    /// larger label -- the control -- reads every one of them.
    #[test]
    fn test_find_node_by_unique_reads_only_the_node_it_returns() {
        use crate::graph::storage::columnar::COLUMN_READS;
        fn keyed(n: i64) -> GraphStore {
            let mut store = GraphStore::new();
            store
                .create_unique_constraint(&Label::new("Acct"), "krid")
                .unwrap();
            for i in 0..n {
                let id = store.create_node("Acct");
                store.set_node_property("default", id, "krid", i).unwrap();
            }
            store
        }
        let reads = |store: &GraphStore, key: i64| {
            let before = COLUMN_READS.with(|c| c.get());
            let found = store
                .find_node_by_unique(&Label::new("Acct"), "krid", &PropertyValue::Integer(key))
                .unwrap();
            assert!(found.is_some(), "key {key} not found");
            COLUMN_READS.with(|c| c.get()) - before
        };

        let small = keyed(10);
        let large = keyed(2_000);
        assert_eq!(reads(&small, 7), reads(&large, 1_999));
        assert!(
            reads(&large, 1_999) <= 1,
            "more than the returned node was read"
        );

        let before = COLUMN_READS.with(|c| c.get());
        let scanned = large
            .get_nodes_by_label(&Label::new("Acct"))
            .iter()
            .filter(|n| large.node_property(n.id, "krid") == Some(PropertyValue::Integer(1_999)))
            .count();
        assert_eq!(scanned, 1);
        assert!(
            COLUMN_READS.with(|c| c.get()) - before >= 2_000,
            "the counter does not see a scan, so it cannot see its absence"
        );
    }

    /// With a subscriber attached, a label added after creation is indexed on
    /// the writing thread, and the event the subscriber gets carries the
    /// node's values, read from the columns rather than the empty row (#1590).
    #[test]
    fn test_add_label_with_subscriber_indexes_and_sends_real_properties() {
        let (mut store, mut rx) = GraphStore::with_async_indexing();
        store.create_property_index(&Label::new("M"), "p");
        let n = store.create_node("N");
        store.set_node_property("default", n, "p", 5i64).unwrap();
        while rx.try_recv().is_ok() {}

        store.add_label_to_node("default", n, "M").unwrap();

        let index = store
            .property_index
            .get_index(&Label::new("M"), "p")
            .unwrap();
        assert_eq!(
            index.read().unwrap().get(&PropertyValue::Integer(5)),
            vec![n]
        );
        match rx.try_recv() {
            Ok(crate::graph::event::IndexEvent::LabelAdded { properties, .. }) => {
                assert_eq!(properties.get("p"), Some(&PropertyValue::Integer(5)));
            }
            other => panic!("expected LabelAdded, got {other:?}"),
        }

        store.remove_label_from_node(n, &Label::new("M")).unwrap();
        assert!(index
            .read()
            .unwrap()
            .get(&PropertyValue::Integer(5))
            .is_empty());
    }
}

#[cfg(test)]
#[path = "store_cov_tests.rs"]
mod cov_tests;

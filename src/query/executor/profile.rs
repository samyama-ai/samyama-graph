//! Per-operator wall-clock and row attribution for `PROFILE` (`CH-PROFILE-01`).
//!
//! # What this answers
//!
//! `PROFILE` used to report one number: how long the whole query took. That is
//! the same information the client already had, so the first question anyone
//! asks about a 6-second complex read — *where did the six seconds go?* — had
//! no answer inside the engine, and the only way to get one was a sampling
//! profiler on a debug build.
//!
//! The roadmap gate is explicit about the bar: **≥90% of wall-clock
//! attributed** for `IC1/IC6/IC9/BI-6/CR-7`. The charter is equally explicit
//! about why it comes first — deep multi-hop traversal is 1–4 orders of
//! magnitude behind competitors, and "measurement before construction" is the
//! rule that the fabricated-speedup episode exists to enforce. Optimising the
//! wrong operator is the expensive failure here, and it is the one that a
//! single total makes likely.
//!
//! # How it works
//!
//! The plan is a Volcano tree of `Box<dyn PhysicalOperator>`. Instrumentation
//! wraps every node in a [`ProfiledOperator`] that times the call and counts
//! the rows that come back. Because a parent's `next()` calls its children's
//! `next()`, a node's measured time **includes its children**; the exclusive
//! ("self") time is that total minus the totals of its children, which is what
//! the report ranks by.
//!
//! Two consequences worth stating rather than discovering:
//!
//! * **The instrumented run is slower than the real one.** Two `Instant::now()`
//!   calls per `next()` is ~40 ns against operators that can do useful work in
//!   less than that. On a row-at-a-time plan producing millions of intermediate
//!   rows the overhead is real, so the report prints the instrumented total
//!   next to the uninstrumented one and never claims the two are the same
//!   number. Proportions are what a profile is for; absolute latency comes from
//!   the benchmark.
//! * **Nothing is instrumented unless `PROFILE` was asked for.** The wrapper
//!   is built at profile time and the ordinary execution path never allocates
//!   it, so a normal query pays nothing at all — not a branch, not a counter.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::graph::GraphStore;
use crate::query::executor::column_kernels::RowMask;
use crate::query::executor::operator::{
    OperatorBox, OperatorDescription, PhysicalOperator,
};
use crate::query::executor::{ExecutionResult, Record, RecordBatch};

/// Counters written by one instrumented operator.
///
/// Atomics rather than a `Cell` because `PhysicalOperator` is `Send`; the
/// operations are all `Relaxed` since nothing orders on them and the reader
/// runs after execution has finished.
#[derive(Debug, Default)]
pub struct NodeCounters {
    /// Nanoseconds spent inside this operator's `next`/`next_batch`,
    /// **including** its children.
    nanos: AtomicU64,
    /// Rows this operator handed to its parent.
    rows: AtomicU64,
    /// Times this operator was pulled from. A high call count against a low
    /// row count is an operator being asked and answering nothing.
    calls: AtomicU64,
    /// The largest `PhysicalOperator::memory_bytes` read from the operator,
    /// plus one so that 0 can mean "never reported" (#2078).
    memory_plus_one: AtomicU64,
    /// The operator's own work counters (`PhysicalOperator::work`, #1970),
    /// as last read.
    work: std::sync::Mutex<Vec<(&'static str, u64)>>,
}

/// One node of the instrumented plan, in pre-order.
pub struct ProfileNode {
    pub name: String,
    pub details: String,
    pub depth: usize,
    /// Index into the same `Vec`; `None` for the root.
    pub parent: Option<usize>,
    /// Rows the operator was expected to produce, from the graph's statistics
    /// (#1624). `None` where the operator has no model, or the plan was
    /// instrumented without a store to estimate from.
    pub estimated: Option<f64>,
    counters: Arc<NodeCounters>,
}

impl ProfileNode {
    /// Time in this operator and everything below it.
    pub fn inclusive(&self) -> Duration {
        Duration::from_nanos(self.counters.nanos.load(Ordering::Relaxed))
    }

    /// Rows produced.
    pub fn rows(&self) -> u64 {
        self.counters.rows.load(Ordering::Relaxed)
    }

    /// Pull calls received.
    pub fn calls(&self) -> u64 {
        self.counters.calls.load(Ordering::Relaxed)
    }

    /// The most this operator held in buffered rows, in bytes, or `None` for
    /// an operator that buffers nothing (#2078). An estimate from a walk of
    /// the rows, like `/api/memory`, not an allocator reading.
    pub fn memory_bytes(&self) -> Option<u64> {
        self.counters.memory_plus_one.load(Ordering::Relaxed).checked_sub(1)
    }

    /// The operator's own work counters (#1970), such as the distances a
    /// vector search computed. Empty for an operator that reports none.
    pub fn work(&self) -> Vec<(&'static str, u64)> {
        self.counters.work.lock().map(|w| w.clone()).unwrap_or_default()
    }

    /// How far the estimate was from what happened: the larger of the two
    /// over the smaller, so 1.0 is exact and over- and under-estimates read
    /// alike. Zero counts as one row, or every empty result would be infinitely
    /// wrong.
    pub fn q_error(&self) -> Option<f64> {
        let estimated = self.estimated?.max(1.0);
        let actual = (self.rows() as f64).max(1.0);
        Some(estimated.max(actual) / estimated.min(actual))
    }
}

/// The q-error above which PROFILE flags an estimate (#1624).
pub const Q_ERROR_FLAG: f64 = 2.0;

/// A wrapper that times the operator it holds and forwards everything else.
///
/// Deliberately forwards rather than reimplements: an operator that overrides
/// `next_batch` for vectorised execution must keep using its own override, and
/// `try_push_limit` must still reach the scan underneath or instrumenting a
/// query would change the plan it measures.
struct ProfiledOperator {
    inner: OperatorBox,
    counters: Arc<NodeCounters>,
}

impl ProfiledOperator {
    fn record<T>(&self, started: Instant, produced: usize, out: T) -> T {
        self.counters
            .nanos
            .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        self.counters.calls.fetch_add(1, Ordering::Relaxed);
        // Memory is read when the first row leaves and when the operator says
        // it is done. The operator recorded its own peak when it built its
        // buffer (`track_memory`), so this is a field read, not a walk.
        let first_output = produced > 0 && self.counters.rows.load(Ordering::Relaxed) == 0;
        if produced > 0 {
            self.counters.rows.fetch_add(produced as u64, Ordering::Relaxed);
        }
        if first_output || produced == 0 {
            if let Some(bytes) = self.inner.memory_bytes() {
                self.counters
                    .memory_plus_one
                    .fetch_max(bytes as u64 + 1, Ordering::Relaxed);
            }
            let work = self.inner.work();
            if !work.is_empty() {
                if let Ok(mut slot) = self.counters.work.lock() {
                    *slot = work;
                }
            }
        }
        out
    }
}

impl PhysicalOperator for ProfiledOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        let started = Instant::now();
        let result = self.inner.next(store);
        let produced = usize::from(matches!(result, Ok(Some(_))));
        self.record(started, produced, result)
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        let started = Instant::now();
        let result = self.inner.next_mut(store, tenant_id);
        let produced = usize::from(matches!(result, Ok(Some(_))));
        self.record(started, produced, result)
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        let started = Instant::now();
        let result = self.inner.next_batch(store, batch_size);
        let produced = match &result {
            Ok(Some(batch)) => batch.records.len(),
            _ => 0,
        };
        self.record(started, produced, result)
    }

    fn next_batch_mut(
        &mut self,
        store: &mut GraphStore,
        tenant_id: &str,
        batch_size: usize,
    ) -> ExecutionResult<Option<RecordBatch>> {
        let started = Instant::now();
        let result = self.inner.next_batch_mut(store, tenant_id, batch_size);
        let produced = match &result {
            Ok(Some(batch)) => batch.records.len(),
            _ => 0,
        };
        self.record(started, produced, result)
    }

    fn try_push_limit(&mut self, n: usize) -> bool {
        self.inner.try_push_limit(n)
    }

    /// Forwarded like `try_push_limit`, so a profiled plan sorts the way the
    /// unprofiled one does (#593).
    fn hint_early_stop(&mut self, n: usize) -> bool {
        self.inner.hint_early_stop(n)
    }

    /// Forwarded, so a profiled `WHERE p ... ORDER BY p` reads `p` as often
    /// as the unprofiled one does (#593).
    fn retain_property_reads(&mut self, variable: &str, property: &str) -> bool {
        self.inner.retain_property_reads(variable, property)
    }

    fn take_retained_reads(&mut self) -> Option<Vec<Option<crate::graph::PropertyValue>>> {
        self.inner.take_retained_reads()
    }

    fn take_internal_rows(&mut self) -> usize {
        self.inner.take_internal_rows()
    }

    /// Forwarded, so a profiled aggregate reads columns as the unprofiled one
    /// does (#1688), and its scan still reports the rows it selected.
    fn select_rows(&mut self, variable: Option<&str>, store: &GraphStore) -> ExecutionResult<Option<RowMask>> {
        let started = Instant::now();
        let result = self.inner.select_rows(variable, store);
        match &result {
            Ok(Some(rows)) => {
                let produced = rows.count();
                self.record(started, produced, result)
            }
            _ => result,
        }
    }

    fn reset(&mut self) {
        self.inner.reset()
    }

    fn is_mutating(&self) -> bool {
        self.inner.is_mutating()
    }

    /// Forwarded, so a profiled write drains its input the way the
    /// unprofiled one does (#870).
    fn is_materialized(&self) -> bool {
        self.inner.is_materialized()
    }

    /// Forwarded, so the row budget still wraps a profiled cartesian product
    /// or expansion (#2290). The budget is applied after PROFILE wraps the
    /// plan, and wraps only what answers `true` here: answering the default
    /// `false` left every operator of a profiled plan unbudgeted, so `PROFILE`
    /// of a runaway product built all of it before the plain run refused it.
    fn amplifies_rows(&self) -> bool {
        self.inner.amplifies_rows()
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        self.inner.children_mut()
    }

    fn describe(&self) -> OperatorDescription {
        self.inner.describe()
    }

    fn estimate_rows(&self, store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        self.inner.estimate_rows(store, children)
    }

    fn memory_bytes(&self) -> Option<usize> {
        self.inner.memory_bytes()
    }

    fn work(&self) -> Vec<(&'static str, u64)> {
        self.inner.work()
    }
}

/// A stand-in used only while a slot is being swapped. Never executed.
struct Vacated;

impl PhysicalOperator for Vacated {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Ok(None)
    }
    fn reset(&mut self) {}
}

/// Wrap every node of `root` in a [`ProfiledOperator`], returning the nodes in
/// pre-order so the report can be printed as a tree.
///
/// Names and details are taken **before** wrapping, so the report shows the
/// plan the planner produced rather than a tree of wrappers.
pub fn instrument(root: &mut OperatorBox) -> Vec<ProfileNode> {
    let mut nodes = Vec::new();
    wrap(root, None, 0, &mut nodes, None);
    nodes
}

/// [`instrument`], and estimate each operator's rows from `store`'s statistics
/// so the report can set them beside the actual counts (#1624).
pub fn instrument_with_estimates(root: &mut OperatorBox, store: &GraphStore) -> Vec<ProfileNode> {
    let mut nodes = Vec::new();
    wrap(root, None, 0, &mut nodes, Some(store));
    nodes
}

/// Wrap `slot` and its subtree; returns `slot`'s row estimate, which its
/// parent's estimate is built from.
fn wrap(
    slot: &mut OperatorBox,
    parent: Option<usize>,
    depth: usize,
    nodes: &mut Vec<ProfileNode>,
    store: Option<&GraphStore>,
) -> Option<f64> {
    let description = slot.describe();
    let index = nodes.len();
    let counters = Arc::new(NodeCounters::default());
    nodes.push(ProfileNode {
        name: description.name,
        details: description.details,
        depth,
        parent,
        estimated: None,
        counters: Arc::clone(&counters),
    });

    let children: Vec<Option<f64>> = slot
        .children_mut()
        .into_iter()
        .map(|child| wrap(child, Some(index), depth + 1, nodes, store))
        .collect();
    let estimated = store.and_then(|store| slot.estimate_rows(store, &children));
    nodes[index].estimated = estimated;

    let mut inner = std::mem::replace(slot, Box::new(Vacated));
    inner.track_memory();
    *slot = Box::new(ProfiledOperator { inner, counters });
    estimated
}

/// Exclusive time per node: its own total minus its children's totals.
///
/// Clamped at zero. A child can out-measure its parent by a few nanoseconds
/// because the two timers are taken at slightly different points; reporting a
/// negative self-time would be worse than reporting nothing.
pub(crate) fn self_times(nodes: &[ProfileNode]) -> Vec<Duration> {
    let mut child_totals = vec![Duration::ZERO; nodes.len()];
    for node in nodes {
        if let Some(parent) = node.parent {
            child_totals[parent] += node.inclusive();
        }
    }
    nodes
        .iter()
        .zip(&child_totals)
        .map(|(node, children)| node.inclusive().saturating_sub(*children))
        .collect()
}

/// Each operator's estimated rows against its actual rows (#1624), one line
/// per operator in plan order, flagged where the q-error exceeds
/// [`Q_ERROR_FLAG`].
///
/// One `key=value` line per operator because that is what a plan viewer reads:
/// the table above is for people, and a column header is not attached to the
/// number under it once the line is taken on its own. An operator with no
/// estimate prints `estimated=-` rather than a number it does not have.
///
/// Printed for every plan, with the operator's details **in full**: this is the
/// section a viewer parses, and it used to vanish whenever no operator had an
/// estimate and to cut details at 24 characters, hiding which index or
/// predicate an operator used (#2078). The table above keeps its truncation;
/// it is for people.
fn estimate_section(nodes: &[ProfileNode], selves: &[Duration]) -> String {
    let mut out = format!(
        "\nEstimated vs actual rows (q-error = larger / smaller; ! above {Q_ERROR_FLAG}):\n"
    );
    for (node, self_time) in nodes.iter().zip(selves) {
        let mut label = format!("{}{}", "  ".repeat(node.depth), node.name);
        if !node.details.is_empty() {
            label.push_str(&format!(" ({})", node.details));
        }
        let (estimated, q_error, flag) = match (node.estimated, node.q_error()) {
            (Some(e), Some(q)) => (
                format!("{}", e.round() as u64),
                format!("{q:.2}"),
                if q > Q_ERROR_FLAG { " !" } else { "" },
            ),
            _ => ("-".to_string(), "-".to_string(), ""),
        };
        // Only for an operator that reports work, so every other line reads
        // exactly as before (#1970).
        let work: String = node.work().iter().map(|(k, v)| format!(" {k}={v}")).collect();
        out.push_str(&format!(
            "  {label:<38} estimated={estimated} actual={} q-error={q_error} time={:.3}ms memory={}{work}{flag}\n",
            node.rows(),
            self_time.as_secs_f64() * 1000.0,
            node.memory_bytes().map_or_else(|| "-".to_string(), |b| format!("{b}B")),
        ));
    }
    out
}

/// Render the profile: the plan tree annotated with time and rows, then the
/// operators ranked by exclusive time.
///
/// `wall` is the measured duration of the instrumented execution. The
/// attributed fraction is printed because the gate is stated as a fraction,
/// and because a low one means this report is not yet answering the question.
pub fn report(nodes: &[ProfileNode], wall: Duration, uninstrumented: Option<Duration>) -> String {
    let mut out = String::new();
    if nodes.is_empty() {
        return "--- Profile ---\n(no operators instrumented)\n".to_string();
    }

    let selves = self_times(nodes);
    let root_total = nodes[0].inclusive();
    let attributed: Duration = selves.iter().copied().sum();
    let pct = |d: Duration| {
        if wall.is_zero() {
            0.0
        } else {
            d.as_secs_f64() / wall.as_secs_f64() * 100.0
        }
    };

    out.push_str("--- Profile (per operator) ---\n");
    out.push_str(&format!(
        "{:<38} {:>10} {:>10} {:>7} {:>12} {:>10}\n",
        "operator", "self", "total", "self %", "rows", "calls"
    ));
    for (node, self_time) in nodes.iter().zip(&selves) {
        let indent = "  ".repeat(node.depth);
        let mut label = format!("{}{}", indent, node.name);
        if !node.details.is_empty() {
            // The details can be a whole predicate; a plan tree that wraps is
            // unreadable, so it is truncated here and printed in full by
            // EXPLAIN, which exists for exactly that.
            let detail: String = node.details.chars().take(24).collect();
            label.push_str(&format!(" ({})", detail));
        }
        // `String::truncate` is byte-indexed and panics when the cut is not on
        // a char boundary. The details above are taken by CHARS, and the
        // `{:<38}` below pads by chars, so the cut has to be by chars as well:
        // #1614 gave TrieJoin a details string containing `∈` and `∩`, three
        // bytes each, and PROFILE on a cyclic pattern nested two deep landed
        // byte 38 inside `∩` and killed the process.
        let label: String = label.chars().take(38).collect();
        out.push_str(&format!(
            "{:<38} {:>9.2}ms {:>9.2}ms {:>6.1}% {:>12} {:>10}\n",
            label,
            self_time.as_secs_f64() * 1000.0,
            node.inclusive().as_secs_f64() * 1000.0,
            pct(*self_time),
            node.rows(),
            node.calls(),
        ));
    }

    // Ranked, because on a deep plan the tree order is not the cost order and
    // the whole purpose is to say what to look at first.
    let mut ranked: Vec<(usize, Duration)> = selves.iter().copied().enumerate().collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1));
    out.push_str("\nHottest operators by exclusive time:\n");
    for (i, (index, self_time)) in ranked.iter().take(5).enumerate() {
        if self_time.is_zero() {
            break;
        }
        out.push_str(&format!(
            "  {}. {:<28} {:>9.2}ms  {:>5.1}%  {} rows\n",
            i + 1,
            nodes[*index].name,
            self_time.as_secs_f64() * 1000.0,
            pct(*self_time),
            nodes[*index].rows(),
        ));
    }

    out.push_str(&estimate_section(nodes, &selves));

    if let Some(cliff_idx) = find_first_zero_row_cliff(nodes) {
        let cliff = &nodes[cliff_idx];
        let child_summary = direct_children_of(nodes, cliff_idx)
            .into_iter()
            .map(|c| format!("{}={}", nodes[c].name, nodes[c].rows()))
            .collect::<Vec<_>>();
        let transition = if child_summary.is_empty() {
            "leaf produced 0 rows".to_string()
        } else {
            format!("children [{}] -> 0 rows", child_summary.join(", "))
        };
        let detail_part = if cliff.details.is_empty() {
            String::new()
        } else {
            format!(" ({})", cliff.details)
        };
        out.push_str(&format!(
            "\nZero-row cliff: {}{} [node #{}, {}]\n",
            cliff.name, detail_part, cliff_idx, transition
        ));
    }

    out.push_str(&format!(
        "\nInstrumented execution: {:.2}ms; attributed to operators: {:.2}ms ({:.1}%)\n",
        wall.as_secs_f64() * 1000.0,
        attributed.as_secs_f64() * 1000.0,
        pct(attributed),
    ));
    if root_total < wall {
        out.push_str(&format!(
            "Outside the operator tree: {:.2}ms (planning, result assembly, deadline checks)\n",
            (wall - root_total).as_secs_f64() * 1000.0
        ));
    }
    if let Some(plain) = uninstrumented {
        out.push_str(&format!(
            "Uninstrumented execution of the same plan: {:.2}ms — instrumentation costs {:.1}x.\n\
             Use the proportions above; take absolute latency from the benchmark, not from here.\n",
            plain.as_secs_f64() * 1000.0,
            if plain.is_zero() { 0.0 } else { wall.as_secs_f64() / plain.as_secs_f64() },
        ));
    }
    out
}

// ── Zero-row & budget-cliff RepairWitness extraction (#2588) ────────────────

/// What kind of cardinality collapse or budget cliff triggered witness extraction.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WitnessKind {
    /// A leaf scan or index seek produced 0 rows directly.
    ZeroRowLeaf,
    /// An interior operator (`Expand`, `ExpandInto`, `Filter`, `HashJoin`, etc.)
    /// produced 0 rows even though every direct child produced `> 0` rows.
    ZeroRowCliff,
    /// Execution aborted on a row-budget or work-ceiling refusal.
    BudgetCliff {
        cliff: crate::query::executor::budget::BudgetCliffWitness,
    },
}

/// Whether an empty / budget-cliff query reflects a recoverable query-formulation
/// defect or a genuine empty answer (`correct_empty`) against the live store.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmptyClassification {
    /// Live store evidence shows a reversed edge direction, alternative incident
    /// edge type, 2-hop bridge, case/substring/CURIE property near-match, near
    /// label match, or unjoined cartesian blowup.
    RecoverableFormulation,
    /// No evidence of a formulation defect was found, so the empty answer is
    /// kept. Property near-matches are looked for in a bounded sample of nodes,
    /// so this is not proof that nothing similar is stored.
    CorrectEmpty,
}

/// Schema orientation evidence for an edge pattern that collapsed to 0 rows.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EdgeOrientationHint {
    pub dead_src_label: Option<String>,
    pub edge_type: String,
    pub dead_dst_label: Option<String>,
    /// Live `(src_label, edge_type, dst_label)` orientations present in `GraphStore`.
    pub live_orientations: Vec<(String, String, String)>,
    /// Populated 2-hop bridges `(L_src)-[:R1]-(L_mid)-[:R2]-(L_dst)` when no
    /// direct 1-hop edge connects `dead_src_label` and `dead_dst_label`.
    pub two_hop_bridges: Vec<String>,
}

/// Data near-match evidence for a string equality predicate that matched 0 rows.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PropertyNearMatchHint {
    pub label: Option<String>,
    pub property: String,
    pub queried_value: String,
    /// Actual values in `GraphStore` matching case-insensitively, by substring,
    /// or by CURIE/punctuation normalization.
    pub sample_matches: Vec<String>,
    pub suggest_contains_or_tolower: bool,
}

/// Structured diagnostic pinpointing why a profiled/monitored query returned 0
/// rows or tripped a row-budget cliff (#2588).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RepairWitness {
    pub kind: WitnessKind,
    pub classification: EmptyClassification,
    /// Pre-order index of the collapsing operator in `ProfileNode`s (`None` for budget cliffs).
    pub cliff_node_index: Option<usize>,
    pub cliff_operator: String,
    pub cliff_details: String,
    /// Direct child `(operator_name, actual_rows)` inputs feeding the cliff operator.
    pub child_rows: Vec<(String, u64)>,
    /// Dead `(src_label, edge_type, dst_label)` triples that have 0 edges in the store
    /// and MUST NOT be repeated on regeneration.
    pub banned_orientations: Vec<(String, String, String)>,
    /// Orientation and 2-hop bridge hints for edge patterns in the query.
    pub edge_hints: Vec<EdgeOrientationHint>,
    /// Populated neighbor edge types incident on labels bound in the query.
    pub neighbor_edge_types: Vec<String>,
    /// Near-matching property values for string equality predicates that matched 0 rows.
    pub property_hints: Vec<PropertyNearMatchHint>,
    /// Label spelling / near-match suggestions when a queried label has 0 nodes in the store.
    pub label_hints: Vec<(String, Vec<String>)>,
    /// Most-common values (MCVs) from `PropertyStats` for `(Label.property)` referenced in the query.
    pub mcv_samples: Vec<(String, Vec<String>)>,
}

impl RepairWitness {
    /// Whether trace-guided repair should attempt to rewrite the query (`true`)
    /// or preserve the empty result as `correct_empty` (`false`).
    pub fn is_recoverable(&self) -> bool {
        self.classification == EmptyClassification::RecoverableFormulation
    }
}

/// Shortest value, in characters, that may count as contained in another.
const MIN_CONTAINED_CHARS: usize = 3;

/// Whether `needle` occurs in `haystack` as whole words. Both are lowercase.
///
/// Whole words, because a plain substring test makes "ann" a match for "joanna",
/// and an empty stored value a match for everything.
fn contains_words(haystack: &str, needle: &str) -> bool {
    let needle = needle.trim();
    if needle.chars().filter(|c| c.is_alphanumeric()).count() < MIN_CONTAINED_CHARS {
        return false;
    }
    haystack.match_indices(needle).any(|(at, found)| {
        let before = haystack[..at].chars().next_back();
        let after = haystack[at + found.len()..].chars().next();
        !before.is_some_and(char::is_alphanumeric) && !after.is_some_and(char::is_alphanumeric)
    })
}

fn direct_children_of(nodes: &[ProfileNode], parent_idx: usize) -> Vec<usize> {
    nodes
        .iter()
        .enumerate()
        .filter_map(|(idx, n)| (n.parent == Some(parent_idx)).then_some(idx))
        .collect()
}

/// Pinpoint the exact first zero-cardinality cliff operator in a `0`-row
/// instrumented plan tree.
///
/// Returns `None` when `nodes` is empty or the root produced `> 0` rows.
/// When `nodes[0].rows() == 0`, walks downward into the first child with
/// `0` rows until reaching a node `i` with `nodes[i].rows() == 0` whose direct
/// children **all** produced `> 0` rows (vacuously true at a `0`-row leaf).
/// The tree is finite, so this always ends at an operator. An operator that was
/// never pulled (under `LIMIT 0`, say) also shows `0` rows and can be the one named.
pub fn find_first_zero_row_cliff(nodes: &[ProfileNode]) -> Option<usize> {
    let root = nodes.first()?;
    if root.rows() > 0 {
        return None;
    }
    let mut children: Vec<Vec<usize>> = vec![Vec::new(); nodes.len()];
    for (idx, node) in nodes.iter().enumerate() {
        if let Some(p) = node.parent {
            if p < children.len() {
                children[p].push(idx);
            }
        }
    }
    let mut cur = 0usize;
    loop {
        if let Some(&zero_child) = children[cur].iter().find(|&&c| nodes[c].rows() == 0) {
            cur = zero_child;
        } else {
            return Some(cur);
        }
    }
}

/// Extract a structured [`RepairWitness`] from an instrumented `0`-row execution.
///
/// Returns `None` when `nodes` is empty or `nodes[0].rows() > 0`.
pub fn extract_repair_witness(
    nodes: &[ProfileNode],
    query: Option<&crate::query::ast::Query>,
    store: &GraphStore,
) -> Option<RepairWitness> {
    let cliff_idx = find_first_zero_row_cliff(nodes)?;
    let cliff = &nodes[cliff_idx];
    let child_indices = direct_children_of(nodes, cliff_idx);
    let kind = if child_indices.is_empty() {
        WitnessKind::ZeroRowLeaf
    } else {
        WitnessKind::ZeroRowCliff
    };
    let child_rows: Vec<(String, u64)> = child_indices
        .into_iter()
        .map(|c| (nodes[c].name.clone(), nodes[c].rows()))
        .collect();

    Some(enrich_witness_from_store(
        kind,
        Some(cliff_idx),
        cliff.name.clone(),
        cliff.details.clone(),
        child_rows,
        query,
        store,
    ))
}

/// Build a structured [`RepairWitness`] when execution aborts on a row-budget cliff.
pub fn extract_budget_repair_witness(
    cliff: crate::query::executor::budget::BudgetCliffWitness,
    query: Option<&crate::query::ast::Query>,
    store: &GraphStore,
) -> RepairWitness {
    let op = cliff.operator.clone();
    let details = format!(
        "produced_rows={}, budget_limit={}, per_query_total={}",
        cliff.produced_rows, cliff.budget_limit, cliff.per_query_total
    );
    let mut witness = enrich_witness_from_store(
        WitnessKind::BudgetCliff { cliff },
        None,
        op,
        details,
        Vec::new(),
        query,
        store,
    );
    witness.classification = EmptyClassification::RecoverableFormulation;
    witness
}

fn enrich_witness_from_store(
    kind: WitnessKind,
    cliff_node_index: Option<usize>,
    cliff_operator: String,
    cliff_details: String,
    child_rows: Vec<(String, u64)>,
    query: Option<&crate::query::ast::Query>,
    store: &GraphStore,
) -> RepairWitness {
    use crate::graph::{Label, PropertyValue};
    use crate::query::ast::{BinaryOp, Clause, Direction, Expression, MatchClause};
    use std::collections::{BTreeMap, BTreeSet};

    // 1. Collect live `(src_label, edge_type, dst_label)` orientations in `store`
    //    deterministically (sampling up to 32 lowest-ID edges per edge type).
    let label_of = |id: crate::graph::NodeId| -> Vec<String> {
        store
            .get_node(id)
            .map(|n| {
                let mut ls: Vec<String> = n.labels.iter().map(|l| l.as_str().to_string()).collect();
                ls.sort();
                ls
            })
            .unwrap_or_default()
    };

    let mut live_triples: BTreeSet<(String, String, String)> = BTreeSet::new();
    let mut all_store_labels: BTreeSet<String> = BTreeSet::new();
    for lbl in store.all_labels() {
        if !store.node_ids_by_label(lbl, Some(1)).is_empty() {
            all_store_labels.insert(lbl.as_str().to_string());
        }
    }
    for (tp, ts) in store.catalog().all_triple_stats() {
        if ts.count > 0 {
            live_triples.insert((
                tp.source_label.as_str().to_string(),
                tp.edge_type.as_str().to_string(),
                tp.target_label.as_str().to_string(),
            ));
        }
    }
    // Fallback for bulk stub-loaded stores whose incremental catalog was bypassed:
    if live_triples.is_empty() {
        for lbl_name in &all_store_labels {
            let lbl = Label::new(lbl_name.as_str());
            for nid in store.node_ids_by_label(&lbl, Some(16)) {
                for edge_type in store.all_edge_types() {
                    let mut sampled = 0usize;
                    store.for_each_outgoing_neighbor_of_type(nid, edge_type, |dst| {
                        if sampled < 4 {
                            sampled += 1;
                            for d_lbl in label_of(dst) {
                                live_triples.insert((
                                    lbl_name.clone(),
                                    edge_type.as_str().to_string(),
                                    d_lbl,
                                ));
                            }
                        }
                    });
                }
            }
        }
    }

    // 2. Extract variable->label bindings, edge patterns, and string equality
    //    predicates from `query` (if provided).
    let mut var_labels: BTreeMap<String, String> = BTreeMap::new();
    let mut queried_labels: BTreeSet<String> = BTreeSet::new();
    // (src_var, edge_types, direction, dst_var, max_hops)
    let mut edge_patterns: Vec<(Option<String>, Vec<String>, Direction, Option<String>, usize)> =
        Vec::new();
    // (var, prop, queried_string)
    let mut eq_filters: Vec<(Option<String>, String, String)> = Vec::new();

    let mut record_match =
        |mc: &MatchClause, eq_out: &mut Vec<(Option<String>, String, String)>| {
        for path in &mc.pattern.paths {
            if let Some(lbl) = path.start.labels.first() {
                queried_labels.insert(lbl.as_str().to_string());
                if let Some(v) = &path.start.variable {
                    var_labels.entry(v.clone()).or_insert_with(|| lbl.as_str().to_string());
                }
            }
            if let Some(props) = &path.start.properties {
                for (k, v) in props {
                    if let PropertyValue::String(s) = v {
                        eq_out.push((path.start.variable.clone(), k.clone(), s.clone()));
                    }
                }
            }
            let mut prev_var = path.start.variable.clone();
            let mut prev_inline_label = path.start.labels.first().map(|l| l.as_str().to_string());
            for seg in &path.segments {
                if let Some(lbl) = seg.node.labels.first() {
                    queried_labels.insert(lbl.as_str().to_string());
                    if let Some(v) = &seg.node.variable {
                        var_labels.entry(v.clone()).or_insert_with(|| lbl.as_str().to_string());
                    }
                }
                if let Some(props) = &seg.node.properties {
                    for (k, v) in props {
                        if let PropertyValue::String(s) = v {
                            eq_out.push((seg.node.variable.clone(), k.clone(), s.clone()));
                        }
                    }
                }
                // Synthesize an anonymous anchor key if an endpoint had a label without a variable.
                let src_key = match (&prev_var, &prev_inline_label) {
                    (Some(v), _) => Some(v.clone()),
                    (None, Some(l)) => {
                        let synth = format!("__anon_{l}");
                        var_labels.entry(synth.clone()).or_insert_with(|| l.clone());
                        Some(synth)
                    }
                    (None, None) => None,
                };
                let dst_inline = seg.node.labels.first().map(|l| l.as_str().to_string());
                let dst_key = match (&seg.node.variable, &dst_inline) {
                    (Some(v), _) => Some(v.clone()),
                    (None, Some(l)) => {
                        let synth = format!("__anon_{l}");
                        var_labels.entry(synth.clone()).or_insert_with(|| l.clone());
                        Some(synth)
                    }
                    (None, None) => None,
                };
                let max_hops = seg
                    .edge
                    .length
                    .as_ref()
                    .map(|lp| lp.max.unwrap_or(usize::MAX))
                    .unwrap_or(1);
                let types: Vec<String> = seg.edge.types.iter().map(|t| t.as_str().to_string()).collect();
                edge_patterns.push((src_key, types, seg.edge.direction.clone(), dst_key, max_hops));
                prev_var = seg.node.variable.clone();
                prev_inline_label = dst_inline;
            }
        }
    };

    fn collect_eq_expr(expr: &Expression, out: &mut Vec<(Option<String>, String, String)>) {
        match expr {
            Expression::Binary { left, op: BinaryOp::Eq, right } => match (&**left, &**right) {
                (
                    Expression::Property { variable, property },
                    Expression::Literal(PropertyValue::String(s)),
                )
                | (
                    Expression::Literal(PropertyValue::String(s)),
                    Expression::Property { variable, property },
                ) => {
                    out.push((Some(variable.clone()), property.clone(), s.clone()));
                }
                _ => {
                    collect_eq_expr(left, out);
                    collect_eq_expr(right, out);
                }
            },
            Expression::Binary { left, right, .. } => {
                collect_eq_expr(left, out);
                collect_eq_expr(right, out);
            }
            Expression::Unary { expr, .. } => collect_eq_expr(expr, out),
            _ => {}
        }
    }

    if let Some(q) = query {
        if q.needs_clause_pipeline {
            for c in &q.clauses {
                match c {
                    Clause::Match(mc) => record_match(mc, &mut eq_filters),
                    Clause::Where(wc) => collect_eq_expr(&wc.predicate, &mut eq_filters),
                    _ => {}
                }
            }
        } else {
            for mc in &q.match_clauses {
                record_match(mc, &mut eq_filters);
            }
            if let Some(wc) = &q.where_clause {
                collect_eq_expr(&wc.predicate, &mut eq_filters);
            }
            if let Some(wc) = &q.post_with_where_clause {
                collect_eq_expr(&wc.predicate, &mut eq_filters);
            }
            for (_, _, mcs, wc) in &q.extra_with_stages {
                for mc in mcs {
                    record_match(mc, &mut eq_filters);
                }
                if let Some(w) = wc {
                    collect_eq_expr(&w.predicate, &mut eq_filters);
                }
            }
        }
    }

    // 3. Check missing / misspelled labels.
    let mut label_hints: Vec<(String, Vec<String>)> = Vec::new();
    for ql in &queried_labels {
        if !all_store_labels.contains(ql) {
            let ql_low = ql.to_ascii_lowercase();
            let near: Vec<String> = all_store_labels
                .iter()
                .filter(|sl| {
                    let sl_low = sl.to_ascii_lowercase();
                    sl_low == ql_low || sl_low.contains(&ql_low) || ql_low.contains(&sl_low)
                })
                .cloned()
                .collect();
            if !near.is_empty() {
                label_hints.push((ql.clone(), near));
            }
        }
    }

    // 4. Analyze edge patterns against live store triples (orientation, alternate type, 2-hop bridge).
    let mut banned_orientations: Vec<(String, String, String)> = Vec::new();
    let mut edge_hints: Vec<EdgeOrientationHint> = Vec::new();
    let mut neighbor_set: BTreeSet<String> = BTreeSet::new();

    for ql in &queried_labels {
        for (s, t, d) in &live_triples {
            if s == ql {
                neighbor_set.insert(format!("(:{s})-[:{t}]->(:{d})"));
            } else if d == ql {
                neighbor_set.insert(format!("(:{s})-[:{t}]->(:{d})"));
            }
        }
    }

    for (src_var, types, dir, dst_var, max_hops) in &edge_patterns {
        let src_lbl = src_var.as_ref().and_then(|v| var_labels.get(v)).cloned();
        let dst_lbl = dst_var.as_ref().and_then(|v| var_labels.get(v)).cloned();

        // Effective directed endpoints `(from_lbl, to_lbl)` for directed patterns.
        let (eff_src, eff_dst, directed) = match dir {
            Direction::Outgoing => (src_lbl.clone(), dst_lbl.clone(), true),
            Direction::Incoming => (dst_lbl.clone(), src_lbl.clone(), true),
            Direction::Both => (src_lbl.clone(), dst_lbl.clone(), false),
        };

        let check_types: Vec<String> = if types.is_empty() {
            vec!["*".to_string()]
        } else {
            types.clone()
        };

        for et in check_types {
            let exact_exists = live_triples.iter().any(|(s, t, d)| {
                let type_ok = et == "*" || t == &et;
                if !type_ok {
                    return false;
                }
                if directed {
                    eff_src.as_ref().map_or(true, |es| es == s)
                        && eff_dst.as_ref().map_or(true, |ed| ed == d)
                } else {
                    (eff_src.as_ref().map_or(true, |es| es == s)
                        && eff_dst.as_ref().map_or(true, |ed| ed == d))
                        || (eff_src.as_ref().map_or(true, |es| es == d)
                            && eff_dst.as_ref().map_or(true, |ed| ed == s))
                }
            });

            if !exact_exists {
                if directed {
                    if let (Some(es), Some(ed)) = (&eff_src, &eff_dst) {
                        if et != "*" {
                            banned_orientations.push((es.clone(), et.clone(), ed.clone()));
                        }
                    }
                }
                // Find live orientations involving these labels or this edge type:
                // (a) reversed orientation `(ed, et, es)`,
                // (b) alternative edge type `(es, other_t, ed)` or `(ed, other_t, es)`,
                // (c) valid endpoints of `et` when one label was wrong.
                let mut live_for_hint: Vec<(String, String, String)> = Vec::new();
                for (s, t, d) in &live_triples {
                    let reversed_same_type = directed
                        && (et == "*" || t == &et)
                        && eff_src.as_ref().map_or(true, |es| es == d)
                        && eff_dst.as_ref().map_or(true, |ed| ed == s);
                    let same_endpoints_other_type = match (&eff_src, &eff_dst) {
                        (Some(es), Some(ed)) => (s == es && d == ed) || (s == ed && d == es),
                        _ => false,
                    };
                    let same_type_any_endpoint = et != "*"
                        && t == &et
                        && (eff_src.as_ref().map_or(false, |es| es == s || es == d)
                            || eff_dst.as_ref().map_or(false, |ed| ed == s || ed == d));
                    if reversed_same_type || same_endpoints_other_type || same_type_any_endpoint {
                        live_for_hint.push((s.clone(), t.clone(), d.clone()));
                    }
                }

                // Check 2-hop bridges `(es)-[r1]-(mid)-[r2]-(ed)` when `max_hops == 1`.
                let mut bridges: Vec<String> = Vec::new();
                if *max_hops == 1 {
                    if let (Some(es), Some(ed)) = (&eff_src, &eff_dst) {
                        for (s1, t1, d1) in &live_triples {
                            let (mid_opt, leg1) = if s1 == es {
                                (Some(d1), format!("(:{es})-[:{t1}]->(:{d1})"))
                            } else if d1 == es {
                                (Some(s1), format!("(:{es})<-[:{t1}]-(:{s1})"))
                            } else {
                                (None, String::new())
                            };
                            if let Some(mid) = mid_opt {
                                if mid == es || mid == ed {
                                    continue;
                                }
                                for (s2, t2, d2) in &live_triples {
                                    if s2 == mid && d2 == ed {
                                        bridges.push(format!("{leg1}-[:{t2}]->(:{ed})"));
                                    } else if d2 == mid && s2 == ed {
                                        bridges.push(format!("{leg1}<-[:{t2}]-(:{ed})"));
                                    }
                                }
                            }
                        }
                        bridges.sort();
                        bridges.dedup();
                        bridges.truncate(6);
                    }
                }

                if !live_for_hint.is_empty() || !bridges.is_empty() {
                    edge_hints.push(EdgeOrientationHint {
                        dead_src_label: eff_src.clone(),
                        edge_type: et,
                        dead_dst_label: eff_dst.clone(),
                        live_orientations: live_for_hint,
                        two_hop_bridges: bridges,
                    });
                }
            }
        }
    }
    banned_orientations.sort();
    banned_orientations.dedup();

    // 5. Inspect string equality filters against MCVs and a bounded node sample
    //    (up to 512 nodes per label) to distinguish recoverable near-matches
    //    (case mismatch, substring, CURIE/synonym punctuation) from true `correct_empty`.
    let stats = store.statistics();
    let mut mcv_samples: Vec<(String, Vec<String>)> = Vec::new();
    let mut seen_mcv_keys: BTreeSet<(String, String)> = BTreeSet::new();
    let mut property_hints: Vec<PropertyNearMatchHint> = Vec::new();

    let normalize_alnum = |s: &str| -> String {
        s.chars()
            .filter(|c| c.is_alphanumeric())
            .flat_map(|c| c.to_lowercase())
            .collect()
    };

    for (var_opt, prop, queried_val) in &eq_filters {
        let lbl_opt = var_opt.as_ref().and_then(|v| var_labels.get(v)).cloned();
        let candidate_labels: Vec<String> = match &lbl_opt {
            Some(l) => vec![l.clone()],
            None => all_store_labels.iter().cloned().collect(),
        };

        let q_low = queried_val.trim().to_lowercase();
        let q_norm = normalize_alnum(queried_val);
        if q_low.is_empty() {
            continue;
        }

        let mut near_matches: BTreeSet<String> = BTreeSet::new();
        for lbl_name in &candidate_labels {
            let lbl = Label::new(lbl_name.as_str());
            if seen_mcv_keys.insert((lbl_name.clone(), prop.clone())) {
                if let Some(pstats) = stats.property_stats.get(&(lbl.clone(), prop.clone())) {
                    let vals: Vec<String> = pstats
                        .most_common
                        .iter()
                        .take(8)
                        .filter_map(|(pv, _)| match pv {
                            PropertyValue::String(s) => Some(s.clone()),
                            other => Some(other.to_cypher_string()),
                        })
                        .collect();
                    if !vals.is_empty() {
                        mcv_samples.push((format!("{lbl_name}.{prop}"), vals));
                    }
                }
            }

            let sample_ids = store.node_ids_by_label(&lbl, Some(512));
            for nid in sample_ids {
                // Check main property as well as common synonym/identifier columns on the same node.
                if let Some(PropertyValue::String(actual)) = store.node_property(nid, prop) {
                    let a_low = actual.to_lowercase();
                    let a_norm = normalize_alnum(&actual);
                    let is_near = actual != *queried_val
                        && (a_low == q_low
                            || contains_words(&a_low, &q_low)
                            || contains_words(&q_low, &a_low)
                            || (!q_norm.is_empty() && a_norm == q_norm));
                    if is_near {
                        near_matches.insert(actual);
                    }
                }
                for alt_key in ["curie", "id", "code", "alias", "synonyms", "symbol"] {
                    if alt_key == prop {
                        continue;
                    }
                    match store.node_property(nid, alt_key) {
                        Some(PropertyValue::String(alt_val)) => {
                            let alt_low = alt_val.to_lowercase();
                            if alt_low == q_low || contains_words(&alt_low, &q_low) {
                                if let Some(PropertyValue::String(primary)) = store.node_property(nid, prop) {
                                    near_matches.insert(format!("{primary} (matched via {alt_key}='{alt_val}')"));
                                } else {
                                    near_matches.insert(format!("{alt_key}='{alt_val}'"));
                                }
                            }
                        }
                        Some(PropertyValue::Array(items)) => {
                            for item in items {
                                if let PropertyValue::String(s) = item {
                                    let s_low = s.to_lowercase();
                                    if s_low == q_low || contains_words(&s_low, &q_low)
                                    {
                                        if let Some(PropertyValue::String(primary)) =
                                            store.node_property(nid, prop)
                                        {
                                            near_matches
                                                .insert(format!("{primary} (synonym '{s}' in {alt_key})"));
                                        }
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
                if near_matches.len() >= 6 {
                    break;
                }
            }
        }

        if !near_matches.is_empty() {
            property_hints.push(PropertyNearMatchHint {
                label: lbl_opt,
                property: prop.clone(),
                queried_value: queried_val.clone(),
                sample_matches: near_matches.into_iter().take(6).collect(),
                suggest_contains_or_tolower: true,
            });
        }
    }

    // Also inspect narrow variable-length hop bounds (`*1..k` where `k < 4`)
    // when endpoints exist with valid edge orientations that need a wider hop bound.
    let has_narrow_varlen_with_live_edges = edge_patterns.iter().any(|(sv, types, _, _, max_hops)| {
        *max_hops >= 1
            && *max_hops <= 2
            && query
                .map(|q| {
                    q.match_clauses.iter().any(|mc| {
                        mc.pattern
                            .paths
                            .iter()
                            .any(|p| p.segments.iter().any(|s| s.edge.length.is_some()))
                    })
                })
                .unwrap_or(false)
            && types.iter().any(|et| live_triples.iter().any(|(_, t, _)| t == et))
            && sv
                .as_ref()
                .and_then(|v| var_labels.get(v))
                .map_or(true, |sl| all_store_labels.contains(sl))
    });

    let recoverable = matches!(kind, WitnessKind::BudgetCliff { .. })
        || !edge_hints.is_empty()
        || !property_hints.is_empty()
        || !label_hints.is_empty()
        || has_narrow_varlen_with_live_edges;

    let classification = if recoverable {
        EmptyClassification::RecoverableFormulation
    } else {
        EmptyClassification::CorrectEmpty
    };

    RepairWitness {
        kind,
        classification,
        cliff_node_index,
        cliff_operator,
        cliff_details,
        child_rows,
        banned_orientations,
        edge_hints,
        neighbor_edge_types: neighbor_set.into_iter().take(16).collect(),
        property_hints,
        label_hints,
        mcv_samples,
    }
}

/// Execute a read-only `Query` in a **single** instrumented + budgeted pass,
/// returning a structured [`RepairWitness`] whenever the query produces `0`
/// rows or trips a row-budget ceiling (#2588).
pub fn execute_monitored_with_witness(
    query: &crate::query::ast::Query,
    store: &GraphStore,
    row_budget: u64,
    deadline: Option<std::time::Instant>,
) -> Result<(RecordBatch, Option<RepairWitness>), (crate::query::executor::ExecutionError, Option<RepairWitness>)> {
    use crate::query::executor::{
        budget,
        operator::{self, notifications, statement_clock},
        planner::{PlannerConfig, QueryPlanner},
        ExecutionError, QueryExecutor,
    };

    if query.is_write() {
        let clause = query.write_clause().unwrap_or("this query");
        return Err((
            ExecutionError::write_in_read(format!(
                "`{clause}` writes, and this connection is read-only. Send the \
                 statement on a write path instead."
            )),
            None,
        ));
    }

    // Compound queries (UNION, outer CALL subquery, EXPLAIN/PROFILE meta-queries)
    // delegate to QueryExecutor and attach store/budget witness metadata on 0 rows or budget cliff.
    if !query.union_queries.is_empty()
        || query.call_subquery.is_some()
        || query.explain
        || query.profile
        || !query.params.is_empty()
        || query.has_deferred_row_counts()
    {
        let mut exec = if crate::query::graph_native_enabled() {
            QueryExecutor::with_planner(
                store,
                QueryPlanner::with_config(PlannerConfig {
                    graph_native: true,
                    max_candidate_plans: 64,
                }),
            )
        } else {
            QueryExecutor::new(store)
        }
        .with_row_budget(row_budget);
        if let Some(dl) = deadline {
            exec = exec.with_deadline(dl);
        }
        return match exec.execute(query) {
            Ok(batch) => {
                let witness = if batch.records.is_empty() && !query.explain && !query.profile {
                    Some(enrich_witness_from_store(
                        WitnessKind::ZeroRowCliff,
                        None,
                        "CompoundQuery".to_string(),
                        String::new(),
                        Vec::new(),
                        Some(query),
                        store,
                    ))
                } else {
                    None
                };
                Ok((batch, witness))
            }
            Err(err) => {
                let witness = budget::extract_budget_cliff(&err)
                    .map(|c| extract_budget_repair_witness(c, Some(query), store));
                Err((err, witness))
            }
        };
    }

    let _clock = statement_clock::begin();
    notifications::begin();
    let planner = if crate::query::graph_native_enabled() {
        QueryPlanner::with_config(PlannerConfig {
            graph_native: true,
            max_candidate_plans: 64,
        })
    } else {
        QueryPlanner::new()
    };

    let mut plan = planner.plan(query, store).map_err(|e| (e, None))?;
    if plan.is_write {
        let clause = query.write_clause().unwrap_or("this query");
        return Err((
            ExecutionError::write_in_read(format!(
                "`{clause}` writes, and this connection is read-only. Send the \
                 statement on a write path instead."
            )),
            None,
        ));
    }

    let nodes = instrument_with_estimates(&mut plan.root, store);
    budget::enforce(&mut plan.root, row_budget);
    operator::set_query_deadline(deadline);

    let mut records = Vec::new();
    let pull_outcome = (|| -> ExecutionResult<()> {
        while let Some(mut batch) = plan.root.next_batch(store, 1024)? {
            records.append(&mut batch.records);
            if let Some(dl) = deadline {
                if std::time::Instant::now() > dl {
                    return Err(ExecutionError::RuntimeError(format!(
                        "Query timed out after {} rows",
                        records.len()
                    )));
                }
            }
        }
        Ok(())
    })();
    operator::set_query_deadline(None);

    match pull_outcome {
        Ok(()) => {
            let witness = if records.is_empty() {
                extract_repair_witness(&nodes, Some(query), store)
            } else {
                None
            };
            Ok((
                RecordBatch {
                    records,
                    columns: plan.output_columns,
                    plan_hash: None,
                },
                witness,
            ))
        }
        Err(err) => {
            let witness = budget::extract_budget_cliff(&err)
                .map(|c| extract_budget_repair_witness(c, Some(query), store));
            Err((err, witness))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Regression for the nightly `sweep (examples)` failure: `report` cut the
    /// per-operator label with `String::truncate(38)`, which is byte-indexed
    /// and panics when byte 38 is not a char boundary.
    ///
    /// #1614 gave TrieJoin a details string carrying `∈` and `∩`, three bytes
    /// each. At indent depth 2 the label reaches 43 bytes and byte 38 lands
    /// *inside* the `∩`, so PROFILE aborted the process rather than printing a
    /// plan. `examples/cycle_close_pin` plans exactly that shape, which is how
    /// a release shipped with it.
    ///
    /// Driven directly rather than through a cyclic Cypher query on purpose: a
    /// planner that stops choosing TrieJoin would make a query-level test pass
    /// while leaving `report` able to panic on the next multi-byte label.
    #[test]
    fn a_multibyte_operator_label_is_cut_on_a_char_boundary() {
        let node = |depth: usize, details: &str| ProfileNode {
            name: "TrieJoin".to_string(),
            details: details.to_string(),
            depth,
            parent: None,
            estimated: None,
            counters: Arc::new(NodeCounters::default()),
        };

        // The real details string from operator.rs's TrieJoin arm.
        let details = "c ∈ N_out(b)[:KNOWS] ∩ N_in(a)[:KNOWS]";
        assert!(details.len() > details.chars().count(), "the fixture must be multi-byte");

        // Depth 2 is the case that panicked; 0 and 1 happened to land on a
        // boundary, which is why this survived every shallower plan.
        for depth in 0..=4 {
            let text = report(&[node(depth, details)], Duration::from_millis(5), None);
            assert!(
                text.contains("TrieJoin"),
                "the operator must still be named at depth {depth}:\n{text}"
            );
        }

        // The cut is by chars, which is what `{:<38}` pads by, so the label
        // column is 38 wide however many bytes the symbols took.
        let text = report(&[node(2, details)], Duration::from_millis(5), None);
        let row = text
            .lines()
            .find(|l| l.contains("TrieJoin"))
            .expect("the operator row must be printed");
        let label: String = row.chars().take(38).collect();
        assert_eq!(
            label.chars().count(),
            38,
            "the label column is 38 chars wide whatever the symbols cost in bytes:\n{row}"
        );
        assert_eq!(
            row.chars().nth(38),
            Some(' '),
            "the timing columns must still start where the format string puts them:\n{row}"
        );
        assert!(
            label.contains('\u{2208}'),
            "the details survive up to the cut rather than being dropped:\n{row}"
        );
    }

    /// Yields a fixed list of records, then nothing. A leaf, so it has no
    /// `children_mut` override and the walk must stop at it.
    struct FixedRows {
        records: Vec<Record>,
        cursor: usize,
    }

    impl PhysicalOperator for FixedRows {
        fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
            let out = self.records.get(self.cursor).cloned();
            if out.is_some() {
                self.cursor += 1;
            }
            Ok(out)
        }
        fn reset(&mut self) {
            self.cursor = 0;
        }
        fn describe(&self) -> OperatorDescription {
            OperatorDescription {
                name: "FixedRows".to_string(),
                details: format!("{} rows", self.records.len()),
                children: Vec::new(),
            }
        }
    }

    /// A plan of `FixedRows -> Limit`, so there is a parent and a child to
    /// attribute between.
    fn two_level_plan(rows: usize) -> OperatorBox {
        use crate::query::executor::operator::LimitOperator;
        let mut records = Vec::new();
        for i in 0..rows {
            let mut r = Record::new();
            r.bind(
                "n".to_string(),
                crate::query::executor::Value::Property(crate::graph::PropertyValue::Integer(i as i64)),
            );
            records.push(r);
        }
        Box::new(LimitOperator::new(
            Box::new(FixedRows { records, cursor: 0 }),
            rows,
        ))
    }

    fn drain(op: &mut OperatorBox, store: &GraphStore) -> usize {
        let mut n = 0;
        while let Some(_r) = op.next(store).unwrap() {
            n += 1;
        }
        n
    }

    #[test]
    fn instrumentation_finds_every_node_of_the_tree() {
        let mut plan = two_level_plan(3);
        let nodes = instrument(&mut plan);
        assert_eq!(nodes.len(), 2, "root and its input");
        assert_eq!(nodes[0].depth, 0);
        assert_eq!(nodes[0].parent, None);
        assert_eq!(nodes[1].depth, 1);
        assert_eq!(nodes[1].parent, Some(0));
    }

    #[test]
    fn instrumentation_does_not_change_the_answer() {
        // The failure that would make a profile worse than useless: measuring
        // a plan that no longer produces what the real one does.
        let store = GraphStore::new();
        let mut plain = two_level_plan(5);
        let expected = drain(&mut plain, &store);

        let mut profiled = two_level_plan(5);
        let _nodes = instrument(&mut profiled);
        assert_eq!(drain(&mut profiled, &store), expected);
    }

    #[test]
    fn rows_are_counted_per_operator() {
        let store = GraphStore::new();
        let mut plan = two_level_plan(4);
        let nodes = instrument(&mut plan);
        drain(&mut plan, &store);
        assert_eq!(nodes[0].rows(), 4, "the limit passed 4 rows up");
        assert_eq!(nodes[1].rows(), 4, "the input produced 4");
        assert!(nodes[0].calls() >= 5, "one pull per row plus the terminating one");
    }

    #[test]
    fn a_parents_total_includes_its_child() {
        let store = GraphStore::new();
        let mut plan = two_level_plan(200);
        let nodes = instrument(&mut plan);
        drain(&mut plan, &store);
        assert!(
            nodes[0].inclusive() >= nodes[1].inclusive(),
            "parent {:?} should include child {:?}",
            nodes[0].inclusive(),
            nodes[1].inclusive()
        );
    }

    #[test]
    fn self_time_never_goes_negative() {
        let store = GraphStore::new();
        let mut plan = two_level_plan(50);
        let nodes = instrument(&mut plan);
        drain(&mut plan, &store);
        // Duration cannot be negative, so the check that matters is that the
        // saturating subtraction is what produced them: the sum of self times
        // must not exceed the root's inclusive time.
        let selves = self_times(&nodes);
        let sum: Duration = selves.iter().copied().sum();
        assert!(sum <= nodes[0].inclusive() + Duration::from_millis(1));
    }

    #[test]
    fn the_report_names_the_hottest_operator_and_states_the_attributed_fraction() {
        let store = GraphStore::new();
        let mut plan = two_level_plan(500);
        let nodes = instrument(&mut plan);
        let started = Instant::now();
        drain(&mut plan, &store);
        let wall = started.elapsed();

        let text = report(&nodes, wall, None);
        assert!(text.contains("Hottest operators by exclusive time"), "{text}");
        assert!(text.contains("attributed to operators"), "{text}");
        assert!(text.contains("Limit"), "the tree must name real operators: {text}");
        assert!(text.contains("FixedRows"), "children must appear too: {text}");
    }

    #[test]
    fn an_empty_tree_reports_rather_than_panicking() {
        let text = report(&[], Duration::from_millis(1), None);
        assert!(text.contains("no operators instrumented"), "{text}");
    }
}

#[cfg(test)]
#[path = "profile_cov_tests.rs"]
mod cov_tests;

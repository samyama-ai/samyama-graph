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

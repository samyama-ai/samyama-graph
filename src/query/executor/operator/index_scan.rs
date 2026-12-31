//! Index-driven operators: index scan, correlated index lookup and vector search.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// Whether `v = v` is true in Cypher. It is not for NaN, nor for a list or map
/// holding a null or a NaN, so an equality on such a value matches nothing. The
/// index keys values by total order, where each of these does equal itself, and
/// an operator that reports the equality as answered must not return those.
fn equals_itself(v: &PropertyValue) -> bool {
    v.cypher_eq(v) == Some(true)
}

/// Index scan operator: MATCH (n:Person) WHERE n.id = 1
/// A batch lookup: for each input row, evaluate `key`, look it up in the
/// `label.property` index, and emit the row once per node found with
/// `variable` bound (#1219).
///
/// `UNWIND $rows AS r MATCH (n:N) WHERE n.id = r.id` otherwise joins every
/// row against a scan of the whole label and filters: on 200,000 nodes, 1,000
/// rows took 63 s where 1,000 single index lookups took 10 ms. A null key
/// matches nothing, as `n.id = null` does. Values are matched as the index
/// stores them, exactly as the literal `IndexScanOperator` matches them.
pub struct CorrelatedIndexLookupOperator {
    input: OperatorBox,
    variable: String,
    label: Label,
    property: String,
    key: Expression,
    satisfied: Option<Expression>,
    pending: Option<(Record, Vec<NodeId>, usize)>,
}

impl CorrelatedIndexLookupOperator {
    pub fn new(input: OperatorBox, variable: String, label: Label, property: String, key: Expression) -> Self {
        Self { input, variable, label, property, key, satisfied: None, pending: None }
    }

    pub fn with_satisfied(mut self, predicate: Expression) -> Self {
        self.satisfied = Some(predicate);
        self
    }

    /// The next output row from the pending input row, if it has one left.
    fn drain_pending(&mut self, store: &GraphStore) -> Option<Record> {
        let (row, ids, pos) = self.pending.as_mut()?;
        while *pos < ids.len() {
            let id = ids[*pos];
            *pos += 1;
            if store.has_node(id) {
                let mut out = row.clone();
                out.bind(self.variable.clone(), Value::NodeRef(id));
                return Some(out);
            }
        }
        self.pending = None;
        None
    }

    fn probe(&self, row: &Record, store: &GraphStore) -> ExecutionResult<Vec<NodeId>> {
        Ok(match eval_expression(&self.key, row, store)? {
            Value::Property(PropertyValue::Null) | Value::Null => Vec::new(),
            Value::Property(v) if !equals_itself(&v) => Vec::new(),
            Value::Property(v) => match store.property_index.get_index(&self.label, &self.property) {
                Some(index) => index
                    .read()
                    .map_err(|_| {
                        ExecutionError::GraphError(format!(
                            "property index lock poisoned for :{}({})",
                            self.label, self.property
                        ))
                    })?
                    .get(&v),
                None => Vec::new(),
            },
            // A node, relationship or list is never equal to a stored
            // property value.
            _ => Vec::new(),
        })
    }
}

impl PhysicalOperator for CorrelatedIndexLookupOperator {
    fn live_read(&self) -> Option<LiveRead<'_>> {
        Some(LiveRead::Lookup { label: &self.label, property: &self.property, key: &self.key })
    }

    fn filter_predicate(&self) -> Option<&Expression> {
        self.satisfied.as_ref()
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        loop {
            if let Some(out) = self.drain_pending(store) {
                return Ok(Some(out));
            }
            let Some(row) = self.input.next(store)? else { return Ok(None) };
            let ids = self.probe(&row, store)?;
            self.pending = Some((row, ids, 0));
        }
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        loop {
            if let Some(out) = self.drain_pending(store) {
                return Ok(Some(out));
            }
            let Some(row) = self.input.next_mut(store, tenant_id)? else { return Ok(None) };
            let ids = self.probe(&row, store)?;
            self.pending = Some((row, ids, 0));
        }
    }

    fn reset(&mut self) {
        self.input.reset();
        self.pending = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "CorrelatedIndexLookup".to_string(),
            details: format!("{}:{:?}.{} = <per row>", self.variable, self.label, self.property),
            children: vec![self.input.describe()],
        }
    }
}

pub struct IndexScanOperator {
    variable: String,
    label: Label,
    property: String,
    op: BinaryOp,
    value: PropertyValue,
    node_ids: Vec<NodeId>,
    current: usize,
    /// The predicate this scan has already answered, when it has answered one
    /// exactly (#1380).
    ///
    /// `MATCH (p:Person) WHERE p.age = 30` planned `Filter(p.age = 30)` over
    /// `IndexScan(Person.age = 30)`: the index emits only rows where the
    /// predicate holds, and every one of them then paid a property read and a
    /// comparison that could not change the outcome. The inline spelling
    /// `(p:Person {age: 30})` did not, because that path removes the conjunct
    /// it consumes -- so the two spellings of one question planned
    /// differently, which is how this was found.
    ///
    /// **Only `=`.** A range scan (`>`, `<=`) narrows the rows but does not
    /// decide them for every comparison the planner might have folded in, and
    /// dropping a filter the scan has not fully answered turns a cost into a
    /// wrong answer.
    satisfied: Option<Expression>,
    /// The other end of a range, from a second conjunct on the same property
    /// (#1482): `p.id > $k AND p.id < $k + 50` read only the `>` from the
    /// index, so every node above `$k` -- half the label on average -- came
    /// out of the scan for a filter to discard all but fifty. On CH-PERF-CONC
    /// that one query was 68 ms of CPU, a quarter of the mix, and the whole
    /// of the read-throughput ceiling.
    ///
    /// **Inclusive and loose at the bound, on purpose.** The conjunct it came
    /// from keeps its filter, so this may only drop rows that filter would
    /// drop; it never decides one. The planner widens a numeric bound across
    /// the `Integer`/`Float` tie (see `PropertyValue::cmp`), so `p.id <= 150`
    /// keeps `150.0`.
    other_end: Option<OtherEnd>,
    /// Read the scan's own range bound inclusively and across the numeric
    /// tie, as `other_end` already is. Only for a caller that keeps the range
    /// predicate as a filter, which the legacy planner does: a range scan
    /// answers no predicate there (`filter_predicate` is `None`).
    ///
    /// Without it `p.id >= 100.0` missed `Integer(100)` and `p.id <= 150`
    /// missed `Float(150.0)`: `PropertyValue::cmp` orders `Integer(n)` just
    /// below `Float(n)`, and an exact bound on one variant cuts the other off.
    loose: bool,
    /// The named subgraph this scan is confined to (#337).
    subgraph: Option<SubgraphScopeRef>,
}

/// The value at the low end of `v`'s numeric tie (`Integer(n)` for `n` or
/// `n.0`), or at the high end (`Float(n.0)`), so an inclusive bound keeps both
/// spellings of the same number. `None` for an integer an `f64` cannot hold
/// exactly, where the caller keeps its exact bound.
pub(crate) fn numeric_tie_end(v: &PropertyValue, high: bool) -> Option<PropertyValue> {
    const EXACT: i64 = 1 << 53;
    Some(match (v, high) {
        (PropertyValue::Float(x), _) if x.is_nan() => return None,
        (PropertyValue::Integer(n), true) if n.abs() < EXACT => PropertyValue::Float(*n as f64),
        (PropertyValue::Integer(_), true) => return None,
        (PropertyValue::Float(x), false) if x.fract() == 0.0 && x.abs() < EXACT as f64 => {
            PropertyValue::Integer(*x as i64)
        }
        (other, _) => other.clone(),
    })
}

/// The second, opposite bound of a range index scan. See
/// `IndexScanOperator::other_end`.
#[derive(Debug, Clone)]
pub enum OtherEnd {
    /// Keep keys at or below this one.
    AtMost(PropertyValue),
    /// Keep keys at or above this one.
    AtLeast(PropertyValue),
}

impl IndexScanOperator {
    /// Bound the scan's other end too. Meaningful only for a range scan whose
    /// own op points the other way: an `AtMost` on a `>`/`>=` scan, an
    /// `AtLeast` on a `<`/`<=` one. Ignored otherwise.
    pub fn with_other_end(mut self, end: OtherEnd) -> Self {
        self.other_end = Some(end);
        self
    }

    /// See `loose`. The caller promises the range predicate stays a filter.
    pub fn with_loose_bounds(mut self) -> Self {
        self.loose = true;
        self
    }

    pub fn new(variable: String, label: Label, property: String, op: BinaryOp, value: PropertyValue) -> Self {
        // Built to match what the parser produces for `var.prop = literal`, so
        // the planner's structural comparison against the WHERE conjunct finds
        // it. The reversed spelling `30 = p.age` does not match and simply
        // keeps its filter, which costs a comparison and is never wrong.
        let satisfied = (op == BinaryOp::Eq).then(|| Expression::Binary {
            left: Box::new(Expression::Property {
                variable: variable.clone(),
                property: property.clone(),
            }),
            op: BinaryOp::Eq,
            right: Box::new(Expression::Literal(value.clone())),
        });
        Self {
            variable,
            label,
            property,
            op,
            value,
            node_ids: Vec::new(),
            current: 0,
            satisfied,
            other_end: None,
            loose: false,
            subgraph: None,
        }
    }

    fn initialize(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        if !self.node_ids.is_empty() {
            return Ok(());
        }

        if let Some(index_lock) = store.property_index.get_index(&self.label, &self.property) {
            use std::ops::Bound::{Excluded, Included, Unbounded};
            let index = index_lock.read().map_err(|_| {
                ExecutionError::GraphError(format!(
                    "property index lock poisoned for :{}({})",
                    self.label, self.property
                ))
            })?;
            let v = self.value.clone();
            // The scan's own bound -- exact, or inclusive across the numeric
            // tie when the filter above decides -- and the other end when a
            // second conjunct supplied one.
            let own_low = |exact: std::ops::Bound<PropertyValue>| match self.loose {
                true => numeric_tie_end(&self.value, false).map_or(exact, Included),
                false => exact,
            };
            let own_high = |exact: std::ops::Bound<PropertyValue>| match self.loose {
                true => numeric_tie_end(&self.value, true).map_or(exact, Included),
                false => exact,
            };
            let (lower, upper) = match (&self.op, &self.other_end) {
                (BinaryOp::Eq, _) => {
                    self.node_ids =
                        if equals_itself(&self.value) { index.get(&self.value) } else { Vec::new() };
                    return Ok(());
                }
                (BinaryOp::Gt, Some(OtherEnd::AtMost(hi))) => (own_low(Excluded(v)), Included(hi.clone())),
                (BinaryOp::Gt, _) => (own_low(Excluded(v)), Unbounded),
                (BinaryOp::Ge, Some(OtherEnd::AtMost(hi))) => (own_low(Included(v)), Included(hi.clone())),
                (BinaryOp::Ge, _) => (own_low(Included(v)), Unbounded),
                (BinaryOp::Lt, Some(OtherEnd::AtLeast(lo))) => (Included(lo.clone()), own_high(Excluded(v))),
                (BinaryOp::Lt, _) => (Unbounded, own_high(Excluded(v))),
                (BinaryOp::Le, Some(OtherEnd::AtLeast(lo))) => (Included(lo.clone()), own_high(Included(v))),
                (BinaryOp::Le, _) => (Unbounded, own_high(Included(v))),
                _ => {
                    self.node_ids = Vec::new();
                    return Ok(());
                }
            };
            // `BTreeMap::range` panics on a start past its end, which is what
            // `p.id > 100 AND p.id < 50` asks for. That range is empty.
            let inverted = match (&lower, &upper) {
                (Included(a) | Excluded(a), Included(b) | Excluded(b)) => {
                    a > b || (a == b && !(matches!(lower, Included(_)) && matches!(upper, Included(_))))
                }
                _ => false,
            };
            self.node_ids = if inverted { Vec::new() } else { index.range((lower, upper)) };
        }
        Ok(())
    }
}

impl PhysicalOperator for IndexScanOperator {
    fn restrict_to_subgraph(&mut self, scope: &SubgraphScopeRef) -> bool {
        self.subgraph = Some(std::sync::Arc::clone(scope));
        true
    }

    fn estimate_rows(&self, store: &GraphStore, _children: &[Option<f64>]) -> Option<f64> {
        let stats = store.statistics();
        let selectivity = match self.op {
            BinaryOp::Eq => stats.estimate_equality_selectivity_for_value(
                &self.label,
                &self.property,
                &self.value,
            ),
            // From the property's histogram, both ends when the scan has two
            // (#478); the fixed third only when there is none.
            _ => {
                let own = (&self.value, matches!(self.op, BinaryOp::Le | BinaryOp::Ge));
                let other = self.other_end.as_ref().map(|e| match e {
                    OtherEnd::AtMost(v) | OtherEnd::AtLeast(v) => (v, true),
                });
                let (lower, upper) = match (&self.op, &self.other_end) {
                    (BinaryOp::Gt | BinaryOp::Ge, Some(OtherEnd::AtMost(_))) => (Some(own), other),
                    (BinaryOp::Lt | BinaryOp::Le, Some(OtherEnd::AtLeast(_))) => (other, Some(own)),
                    (BinaryOp::Gt | BinaryOp::Ge, _) => (Some(own), None),
                    _ => (None, Some(own)),
                };
                stats
                    .estimate_range_selectivity(&self.label, &self.property, lower, upper)
                    .unwrap_or(RANGE_SELECTIVITY)
            }
        };
        Some(store.label_node_count(&self.label) as f64 * selectivity)
    }

    /// What this scan has already decided, so the planner does not add a
    /// Filter that re-checks it (#1380). `None` for anything but `=`.
    fn filter_predicate(&self) -> Option<&Expression> {
        self.satisfied.as_ref()
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        self.initialize(store)?;

        while self.current < self.node_ids.len() {
            let node_id = self.node_ids[self.current];
            self.current += 1;

            if store.has_node(node_id) && self.subgraph.as_ref().is_none_or(|s| s.contains_node(store, node_id)) {
                let mut record = Record::new();
                record.bind(self.variable.clone(), Value::NodeRef(node_id));
                return Ok(Some(record));
            }
        }

        Ok(None)
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        self.initialize(store)?;

        if self.current >= self.node_ids.len() {
            return Ok(None);
        }

        let mut records = Vec::with_capacity(batch_size);
        while records.len() < batch_size && self.current < self.node_ids.len() {
            let node_id = self.node_ids[self.current];
            self.current += 1;

            if store.has_node(node_id) && self.subgraph.as_ref().is_none_or(|s| s.contains_node(store, node_id)) {
                let mut record = Record::new();
                record.bind(self.variable.clone(), Value::NodeRef(node_id));
                records.push(record);
            }
        }

        if records.is_empty() {
            Ok(None)
        } else {
            Ok(Some(RecordBatch { records, columns: vec![self.variable.clone()], plan_hash: None }))
        }
    }

    fn reset(&mut self) {
        self.current = 0;
    }

    fn describe(&self) -> OperatorDescription {
        let op_str = match self.op {
            BinaryOp::Eq => "=", BinaryOp::Gt => ">", BinaryOp::Ge => ">=",
            BinaryOp::Lt => "<", BinaryOp::Le => "<=", _ => "?",
        };
        let other_end = match &self.other_end {
            Some(OtherEnd::AtMost(hi)) if matches!(self.op, BinaryOp::Gt | BinaryOp::Ge) => {
                format!(", <= {:?}", hi)
            }
            Some(OtherEnd::AtLeast(lo)) if matches!(self.op, BinaryOp::Lt | BinaryOp::Le) => {
                format!(", >= {:?}", lo)
            }
            _ => String::new(),
        };
        OperatorDescription {
            name: "IndexScan".to_string(),
            details: format!("var={}, {}.{} {} {:?}{other_end}", self.variable, self.label, self.property, op_str, self.value),
            children: Vec::new(),
        }
    }
}

/// A vector search restricted to the reflexive subtree under one hierarchy
/// root (#445): `CALL db.index.vector.queryNodes(...) YIELD node MATCH (r:L
/// {k: v}) WHERE subsumes(node, r)`, with `r` pinned to one node.
#[derive(Debug, Clone)]
pub struct HierarchyScope {
    /// The pinned root.
    pub root: NodeId,
    /// The hierarchy index that answers `subsumes(node, r)` for this root.
    pub index: String,
    /// The variable the root is bound to, for EXPLAIN.
    pub anchor: String,
}

/// Vector search operator: CALL db.index.vector.queryNodes(...)
pub struct VectorSearchOperator {
    /// Label to search in
    label: String,
    /// Property key to search in
    property_key: String,
    /// Query vector
    query_vector: Vec<f32>,
    /// Number of neighbors to return
    k: usize,
    /// Variable name for matched nodes
    node_var: String,
    /// Variable for `score`: Neo4j's similarity, higher is better (#1980).
    score_var: Option<String>,
    /// Variable for `distance`: the raw distance the index ranks by, lower
    /// is better. What `score` was before #1980.
    distance_var: Option<String>,
    /// The index's metric, read when the search runs; it decides how a
    /// distance becomes a score.
    metric: Option<crate::vector::DistanceMetric>,
    /// The part of a following WHERE that names only the node, applied
    /// inside the search so it decides which nodes count towards k (#1969).
    filter: Option<Expression>,
    /// This query's search width, from `{ef: ...}` (#1971). `None` is the
    /// index's default.
    ef: Option<usize>,
    plan: Option<crate::vector::strategy::FilterPlan>,
    /// The index's kind, when the planner knew it, for EXPLAIN (#1975).
    kind: Option<crate::vector::IndexKind>,
    /// The hierarchy subtree the search is restricted to (#445).
    scope: Option<HierarchyScope>,
    /// Search results
    results: Vec<(NodeId, f32)>,
    /// Current index in results
    current: usize,
    /// What the search did, for PROFILE (#1970); `None` until it has run.
    work: Option<SearchWork>,
}

/// The work one vector search did (#1970): what its strategy cost, which its
/// time alone does not say.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct SearchWork {
    /// Distances computed, by the graph walk and by exact scans.
    distances: u64,
    /// HNSW searches the widening loop ran; 0 when the plan went straight to
    /// an exact scan.
    graph_searches: u64,
    /// Times widening abandoned the graph for an exact scan.
    exact_fallbacks: u64,
    /// Times the WHERE pushed into the search (#1969), or the hierarchy
    /// scope (#445), was evaluated for a candidate.
    filter_checks: u64,
}

impl VectorSearchOperator {
    pub fn new(
        label: String,
        property_key: String,
        query_vector: Vec<f32>,
        k: usize,
        node_var: String,
        score_var: Option<String>,
    ) -> Self {
        Self {
            label,
            property_key,
            query_vector,
            k,
            node_var,
            score_var,
            distance_var: None,
            metric: None,
            filter: None,
            ef: None,
            plan: None,
            kind: None,
            scope: None,
            results: Vec::new(),
            current: 0,
            work: None,
        }
    }

    /// Search only among the nodes `filter` passes (#1969).
    pub fn with_filter(mut self, filter: Option<Expression>) -> Self {
        self.filter = filter;
        self
    }

    /// Search with this width rather than the index's default (#1971).
    pub fn with_ef(mut self, ef: Option<usize>) -> Self {
        self.ef = ef;
        self
    }

    /// The kind of the index searched, so EXPLAIN can name it (#1975).
    pub fn with_kind(mut self, kind: Option<crate::vector::IndexKind>) -> Self {
        self.kind = kind;
        self
    }

    pub fn with_plan(mut self, plan: Option<crate::vector::strategy::FilterPlan>) -> Self {
        self.plan = plan;
        self
    }

    /// Search only the subtree under a hierarchy root (#445).
    pub fn with_scope(mut self, scope: Option<HierarchyScope>) -> Self {
        self.scope = scope;
        self
    }

    /// Bind the raw distance to this variable (`YIELD distance`, #1980).
    pub fn with_distance_var(mut self, distance_var: Option<String>) -> Self {
        self.distance_var = distance_var;
        self
    }

    fn initialize(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        if !self.results.is_empty() || self.current > 0 {
            return Ok(());
        }
        let before = crate::vector::work::Work::now();
        let checks = std::cell::Cell::new(0u64);
        let outcome = self.search(store, &checks);
        let did = crate::vector::work::Work::now().since(before);
        // Added to, not replaced: a search that found nothing runs again on
        // the next pull, and PROFILE's time covers both runs.
        let w = self.work.get_or_insert_with(SearchWork::default);
        w.distances += did.distances;
        w.graph_searches += did.graph_searches;
        w.exact_fallbacks += did.exact_fallbacks;
        w.filter_checks += checks.get();
        outcome
    }

    /// Run the search into `self.results`, counting each filter evaluation
    /// in `checks`.
    fn search(&mut self, store: &GraphStore, checks: &std::cell::Cell<u64>) -> ExecutionResult<()> {
        // A missing index is reported by the search itself (#1660), so a
        // missing metric here only means there is nothing to score.
        self.metric = store.vector_index.metric(&self.label, &self.property_key);

        // The subtree, from the index named when the plan was made. An index
        // that has since become unusable drops the restriction: the WHERE
        // above still applies, so the rows stay right and only the k
        // guarantee is lost, as it is without the scope.
        let entry = self
            .scope
            .as_ref()
            .and_then(|scope| store.hierarchy_index.usable_named(&scope.index).map(|e| (scope.root, e)));
        let guard = entry
            .as_ref()
            .map(|(root, entry)| {
                entry
                    .read()
                    .map(|index| (*root, index))
                    .map_err(|_| {
                        ExecutionError::RuntimeError("hierarchy index lock is poisoned".into())
                    })
            })
            .transpose()?;
        let hierarchy = guard.as_ref().and_then(|(root, g)| {
            let index = g.index.as_ref()?;
            Some((index, index.poset().idx(*root)?))
        });
        let in_scope = |id: NodeId| match hierarchy {
            Some((index, root)) => index
                .poset()
                .idx(id)
                .is_some_and(|x| index.subsumes(x, root)),
            None => true,
        };

        if self.filter.is_none() && hierarchy.is_none() {
            self.results = store
                .vector_search_where(
                    &self.label,
                    &self.property_key,
                    &self.query_vector,
                    self.k,
                    self.ef,
                    |_| true,
                )
                .map_err(|e| ExecutionError::GraphError(e.to_string()))?;
            return Ok(());
        }
        // The search asks about one node at a time and takes a yes or no, so
        // the first error is kept and raised after it: a predicate that fails
        // must fail the query, as it would above the search, not read as
        // "no match".
        let error = std::cell::RefCell::new(None);
        let keep = |id: NodeId| {
            checks.set(checks.get() + 1);
            if error.borrow().is_some() || !in_scope(id) {
                return false;
            }
            let Some(filter) = &self.filter else { return true };
            let mut record = Record::new();
            record.bind(self.node_var.clone(), Value::NodeRef(id));
            eval_predicate_standalone(filter, &record, store).unwrap_or_else(|e| {
                *error.borrow_mut() = Some(e);
                false
            })
        };
        let strategy = self.plan.as_ref().map(|p| p.strategy);
        let results = match hierarchy {
            // Hierarchy-first: enumerate the subtree from the index and score
            // only it.
            Some((index, root)) if strategy == Some(crate::vector::strategy::FilterStrategy::Exact) => {
                let candidates: Vec<NodeId> = index
                    .descendants(root)
                    .into_iter()
                    .map(|i| index.poset().node_at(i))
                    .collect();
                store.vector_search_among(&self.label, &self.property_key, &self.query_vector, self.k, &candidates, keep)
            }
            // Vector-first: the graph search, with the subtree test as its filter.
            _ => store.vector_search_where_planned(&self.label, &self.property_key, &self.query_vector, self.k, self.ef, strategy, keep),
        }
        .map_err(|e| ExecutionError::GraphError(e.to_string()))?;
        if let Some(e) = error.into_inner() {
            return Err(e);
        }
        self.results = results;
        Ok(())
    }
}

impl PhysicalOperator for VectorSearchOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        self.initialize(store)?;

        if self.current >= self.results.len() {
            return Ok(None);
        }

        let (node_id, distance) = self.results[self.current];
        self.current += 1;

        let mut record = Record::new();
        record.bind(self.node_var.clone(), Value::NodeRef(node_id));

        // `score` is Neo4j's: a similarity, higher is better. The rows are
        // still nearest first, and the score falls as the distance grows, so
        // that is also highest score first (#1980).
        if let Some(score_var) = &self.score_var {
            let metric = self.metric.ok_or_else(|| {
                ExecutionError::GraphError(format!(
                    "no vector index on :{}({})",
                    self.label, self.property_key
                ))
            })?;
            record.bind(
                score_var.clone(),
                Value::Property(PropertyValue::Float(metric.score(distance))),
            );
        }
        if let Some(distance_var) = &self.distance_var {
            record.bind(
                distance_var.clone(),
                Value::Property(PropertyValue::Float(distance as f64)),
            );
        }

        Ok(Some(record))
    }

    fn reset(&mut self) {
        self.current = 0;
    }

    fn estimate_rows(&self, store: &GraphStore, _children: &[Option<f64>]) -> Option<f64> {
        let indexed = store
            .vector_index
            .get_index(&self.label, &self.property_key)
            .and_then(|idx| idx.read().ok().map(|g| g.len()))
            .unwrap_or_else(|| store.label_node_count(&Label::new(self.label.as_str())));
        let surviving = match &self.plan {
            Some(p) => ((indexed as f64 * p.selectivity).ceil() as usize).min(self.k),
            None => self.k.min(indexed),
        };
        Some(surviving as f64)
    }

    fn work(&self) -> Vec<(&'static str, u64)> {
        let Some(w) = self.work else { return Vec::new() };
        vec![
            ("distances", w.distances),
            ("graph_searches", w.graph_searches),
            ("exact_fallbacks", w.exact_fallbacks),
            ("filter_checks", w.filter_checks),
        ]
    }

    fn describe(&self) -> OperatorDescription {
        let mut details = format!("{}.{}, k={}", self.label, self.property_key, self.k);
        if let Some(kind) = self.kind {
            details.push_str(&format!(", index={}", kind.name()));
        }
        if let Some(ef) = self.ef {
            // An IVF index's search width is its `nprobe` (#1975).
            let width = if self.kind.is_some_and(|k| k.is_ivf()) { "nprobe" } else { "ef" };
            details.push_str(&format!(", {width}={ef}"));
        }
        if let Some(f) = &self.filter {
            details.push_str(&format!(", filter: {}", format_expression(f)));
        }
        if let Some(scope) = &self.scope {
            details.push_str(&format!(
                ", hierarchy: subsumes({}, {}) via {} (root id {})",
                self.node_var, scope.anchor, scope.index, scope.root.as_u64()
            ));
        }
        if let Some(plan) = &self.plan {
            details.push_str(&format!(", {}", plan.describe()));
        } else if self.filter.is_some() {
            details.push_str(", strategy=adaptive, selectivity=unknown, reason=unsupported predicate statistics");
        }
        OperatorDescription {
            name: "VectorSearch".to_string(),
            details,
            children: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn property_index_scan_returns_an_error_when_its_lock_is_poisoned() {
        let mut store = GraphStore::new();
        let label = Label::new("P");
        store.create_property_index(&label, "age");
        let index = store.property_index.get_index(&label, "age").unwrap();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = index.write().unwrap();
            panic!("poison property index for regression test");
        }));

        let mut scan = IndexScanOperator::new(
            "p".to_string(),
            label,
            "age".to_string(),
            BinaryOp::Eq,
            PropertyValue::Integer(1),
        );
        let err = scan
            .next(&store)
            .err()
            .expect("poisoned index must return a query error");
        assert!(matches!(
            err,
            ExecutionError::GraphError(message) if message.contains("lock poisoned")
        ));
    }
}

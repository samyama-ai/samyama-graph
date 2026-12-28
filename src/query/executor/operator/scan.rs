//! Scan operators: node scans, label and edge counts, and lookup by id.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// Node scan operator: MATCH (n:Person)
pub struct NodeScanOperator {
    /// Variable name to bind nodes to
    variable: String,
    /// Labels to filter by
    labels: Vec<Label>,
    /// NodeIds to iterate. Populated lazily on first `next()` via `initialize()`.
    node_ids: Vec<NodeId>,
    /// True after `initialize()` has run — distinguishes "not yet initialized"
    /// from "initialized but label legitimately empty".
    initialized: bool,
    /// Current index
    current: usize,
    /// Early limit: stop producing after this many rows (for LIMIT pushdown).
    /// When set on a single-label scan, the store is asked for only that
    /// many ids — avoiding the full label-set materialization.
    early_limit: Option<usize>,
    /// Count of rows produced (for early limit tracking)
    produced: usize,
    /// A filter fused into the scan (#1615): a node is bound and tested here,
    /// and becomes a row only if it passes. `produced` counts rows that
    /// passed, so a pushed-down LIMIT still means the LIMIT of the query.
    filter: Option<Box<FilterOperator>>,
    /// The fused filter's retained reads for the last batch (#593).
    retained: Option<Vec<Option<PropertyValue>>>,
    /// Nodes the fused filter tested since `take_internal_rows` last asked.
    tested: usize,
    /// The named subgraph this scan is confined to (#337).
    subgraph: Option<SubgraphScopeRef>,
    /// Whether the plan allows answering from whole columns (#1688).
    kernels: bool,
    /// What the columns say about each node, once asked. `Some(None)`: nothing.
    decided: Option<Option<Decided>>,
    /// Rows a column decided, for PROFILE.
    by_column: u64,
}

impl NodeScanOperator {
    /// Create a new node scan operator
    pub fn new(variable: String, labels: Vec<Label>) -> Self {
        Self {
            variable,
            labels,
            node_ids: Vec::new(),
            initialized: false,
            current: 0,
            early_limit: None,
            produced: 0,
            filter: None,
            retained: None,
            tested: 0,
            subgraph: None,
            kernels: false,
            decided: None,
            by_column: 0,
        }
    }

    /// Set early limit for LIMIT pushdown optimization
    pub fn with_early_limit(mut self, limit: usize) -> Self {
        self.early_limit = Some(limit);
        self
    }

    fn initialize(&mut self, store: &GraphStore) {
        if self.initialized {
            return;
        }
        self.initialized = true;

        // Inside a named subgraph (#337) the candidates are the view's own
        // labels, not every node, and the view's predicates are applied here
        // rather than by a filter above: an early limit has to count members,
        // and a limit taken before the membership test would count nodes the
        // view excludes.
        if let Some(scope) = self.subgraph.clone() {
            let mut ids: Vec<NodeId> = match self.labels.first() {
                None => store.subgraph_node_ids(&scope),
                Some(first) => {
                    let mut ids: Vec<NodeId> = store
                        .node_ids_by_label(first, None)
                        .into_iter()
                        .filter(|id| {
                            store.get_node(*id).is_some_and(|n| self.labels.iter().all(|l| n.has_label(l)))
                                && scope.contains_node(store, *id)
                        })
                        .collect();
                    ids.sort_unstable_by_key(|id| id.as_u64());
                    ids
                }
            };
            if let Some(limit) = self.early_limit {
                ids.truncate(limit);
            }
            self.node_ids = ids;
            return;
        }

        // Three cases:
        //   1. No labels  → scan all nodes (rare)
        //   2. Single label → direct copy of label_index entry; no dedup
        //   3. Multi-label → **intersection**
        //
        // Case 3 used to be a union, and said so. `(a:A:B)` in Cypher is a
        // conjunction: the node carries A *and* B. Returning the union made
        // `MATCH (a:A:B)` answer six rows where two are correct, and
        // `(a:A:B:C)` return every labelled node in the graph (#944) --
        // strictly more rows than asked for, from a query that reported
        // success, so the filter failed open.
        //
        // Both paths end up in ascending node id, by different means:
        //   - With early_limit (LIMIT pushdown): the store walks the label
        //     bitset and stops at the nth set bit, so the ids arrive sorted
        //     without a sort and without touching the rest of the label.
        //   - Without early_limit (full scan): sort here. Sorted NodeIds give
        //     sequential memory access during downstream Expand, which improves
        //     cache locality and dominates the sort cost on full scans.
        //     Empirically: removing the sort unconditionally regressed
        //     full-scan aggregations by 10-30%.
        //
        // It has to be the *same* order both ways. When the limited path took
        // an arbitrary subset, `LIMIT k` returned a different k from the first
        // k of the unlimited query, and `SKIP`/`LIMIT` paging could skip or
        // repeat a row (#1364).
        if self.labels.is_empty() {
            self.node_ids = store.all_nodes().into_iter().map(|n| n.id).collect();
        } else if self.labels.len() == 1 {
            self.node_ids = store.node_ids_by_label(&self.labels[0], self.early_limit);
        } else {
            // Intersection: the answer is a subset of the smallest label, so
            // every other label can only remove. Done on the label bitmaps
            // (#2488), smallest first, rather than by collecting each label
            // into a `Vec` and all but one into a `HashSet`.
            //
            // `early_limit` counts nodes that actually match. The union this
            // once was counted insertions, so with a LIMIT it could stop before
            // finding any node carrying all the labels. And the prefix taken
            // under a limit is the answer, so it is a prefix of the same
            // ascending order the unlimited scan produces (#1364): the store
            // returns ascending ids either way.
            self.node_ids = store.node_ids_with_all_labels(&self.labels, self.early_limit);
        }

        // Sort only when no early_limit (preserves cache locality on full scans).
        if self.early_limit.is_none() {
            self.node_ids.sort_unstable_by_key(|id| id.as_u64());
        }
    }
}

impl NodeScanOperator {
    /// What the columns say about each node, asked for the first time once
    /// `after` rows have been tested one at a time.
    fn decided(&mut self, after: usize, store: &GraphStore) -> Option<&Decided> {
        if self.decided.is_none() {
            if self.current < after {
                return None;
            }
            let filter = self.filter.as_ref().filter(|_| self.kernels && worth_it(&self.node_ids));
            self.decided = Some(filter.and_then(|f| {
                ColumnFilter::compile(&f.predicate, &self.variable)?.run(store, *self.node_ids.last()?)
            }));
        }
        self.decided.as_ref()?.as_ref()
    }
}

impl PhysicalOperator for NodeScanOperator {
    fn use_column_kernels(&mut self) {
        self.kernels = column_kernels::enabled();
    }

    fn work(&self) -> Vec<(&'static str, u64)> {
        if self.by_column == 0 {
            return Vec::new();
        }
        vec![("rows_by_column", self.by_column)]
    }

    fn select_rows(&mut self, variable: Option<&str>, store: &GraphStore) -> ExecutionResult<Option<RowMask>> {
        let named = variable.is_none_or(|v| v == self.variable);
        if !self.kernels || !named || self.early_limit.is_some() || self.current > 0 {
            return Ok(None);
        }
        self.initialize(store);
        if !worth_it(&self.node_ids) {
            return Ok(None);
        }
        let rows = RowMask::of(&self.node_ids);
        let all = self.node_ids.len();
        let selected = if self.filter.is_none() {
            self.by_column += all as u64;
            rows
        } else {
            let Some(decided) = self.decided(0, store) else {
                return Ok(None);
            };
            let (mut passed, undecided) = decided.split(&rows);
            self.by_column += (all - undecided.count()) as u64;
            let mut failure = None;
            let mut probe = Record::new();
            let variable: std::sync::Arc<str> = self.variable.as_str().into();
            let filter = self.filter.as_ref().expect("checked above");
            let mut since_check = 0;
            undecided.for_each(|id| {
                if failure.is_some() {
                    return;
                }
                since_check += 1;
                if since_check % AGGREGATE_BATCH_ROWS == 0 {
                    if let Err(e) = check_deadline() {
                        failure = Some(e);
                        return;
                    }
                }
                probe.bind(variable.clone(), Value::NodeRef(NodeId::new(id as u64)));
                match filter.evaluate_predicate(&probe, store) {
                    Ok(true) => passed.insert(id),
                    Ok(false) => {}
                    Err(e) => failure = Some(e),
                }
            });
            if let Some(e) = failure {
                return Err(e);
            }
            self.tested += all;
            passed
        };
        self.current = all;
        self.produced += selected.count();
        Ok(Some(selected))
    }

    fn restrict_to_subgraph(&mut self, scope: &SubgraphScopeRef) -> bool {
        self.subgraph = Some(std::sync::Arc::clone(scope));
        self.initialized = false;
        true
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        self.initialize(store);

        if self.current >= self.node_ids.len() {
            return Ok(None);
        }

        // Check early limit
        if let Some(limit) = self.early_limit {
            if self.produced >= limit {
                return Ok(None);
            }
        }

        if let Some(filter) = &self.filter {
            // One record, rebound per node, until a node passes: a node
            // that fails costs no allocation.
            let mut record = Record::new();
            while self.current < self.node_ids.len() {
                let node_id = self.node_ids[self.current];
                self.current += 1;
                self.tested += 1;
                record.bind(self.variable.as_str(), Value::NodeRef(node_id));
                if filter.evaluate_predicate(&record, store)? {
                    self.produced += 1;
                    return Ok(Some(record));
                }
            }
            return Ok(None);
        }

        let node_id = self.node_ids[self.current];
        self.current += 1;
        self.produced += 1;

        let mut record = Record::new();
        record.bind(self.variable.clone(), Value::NodeRef(node_id));

        Ok(Some(record))
    }

    fn can_absorb_filter(&self) -> bool {
        // A LIMIT already pushed here counted unfiltered rows; it cannot be
        // reinterpreted as counting filtered ones.
        self.filter.is_none() && self.early_limit.is_none()
    }

    fn absorb_filter(&mut self, filter: FilterOperator) {
        self.filter = Some(Box::new(filter));
    }

    fn filter_predicate(&self) -> Option<&Expression> {
        self.filter.as_ref().map(|f| &f.predicate)
    }

    fn retain_property_reads(&mut self, variable: &str, property: &str) -> bool {
        self.filter
            .as_mut()
            .is_some_and(|f| f.retain_property_reads(variable, property))
    }

    fn take_retained_reads(&mut self) -> Option<Vec<Option<PropertyValue>>> {
        self.retained.take()
    }

    fn take_internal_rows(&mut self) -> usize {
        std::mem::take(&mut self.tested)
    }

    fn estimate_rows(&self, store: &GraphStore, _children: &[Option<f64>]) -> Option<f64> {
        let scanned = if self.labels.is_empty() {
            store.node_count()
        } else {
            self.labels
                .iter()
                .map(|l| store.label_node_count(l))
                .min()
                .unwrap_or(0)
        } as f64;
        let mut rows = match &self.filter {
            Some(f) => scanned * predicate_selectivity(&f.predicate),
            None => scanned,
        };
        if let Some(limit) = self.early_limit {
            rows = rows.min(limit as f64);
        }
        Some(rows)
    }

    fn try_push_limit(&mut self, n: usize) -> bool {
        // Honor the most restrictive limit if one is already set.
        self.early_limit = Some(match self.early_limit {
            None => n,
            Some(existing) => existing.min(n),
        });
        true
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        self.initialize(store);

        if self.current >= self.node_ids.len() {
            return Ok(None);
        }

        // Apply early limit to batch size
        let effective_batch = if let Some(limit) = self.early_limit {
            let remaining = limit.saturating_sub(self.produced);
            if remaining == 0 { return Ok(None); }
            batch_size.min(remaining)
        } else {
            batch_size
        };

        if let Some(filter) = &self.filter {
            // Fill the batch with passing rows, testing each node on one
            // reused record and cloning only the ones that pass.
            let variable: std::sync::Arc<str> = self.variable.as_str().into();
            let mut retained = filter.retain.as_ref().map(|_| Vec::new());
            let mut records: Vec<Record> = Vec::new();
            let mut probe = Record::new();
            while records.len() < effective_batch && self.current < self.node_ids.len() {
                let node_id = self.node_ids[self.current];
                let verdict = self.decided(ROWS_BEFORE_KERNELS, store).and_then(|d| d.verdict(node_id));
                self.current += 1;
                self.tested += 1;
                self.by_column += u64::from(verdict.is_some());
                if verdict == Some(false) {
                    continue;
                }
                probe.bind(variable.clone(), Value::NodeRef(node_id));
                // A consumer that wants the value the filter read still needs
                // the filter to read it.
                if verdict == Some(true) && retained.is_none() {
                    records.push(probe.clone());
                    continue;
                }
                let filter = self.filter.as_ref().expect("checked above");
                let (passed, value) = filter.admit(&probe, store)?;
                if passed {
                    records.push(probe.clone());
                    if let Some(kept) = retained.as_mut() {
                        kept.push(value);
                    }
                }
            }
            self.produced += records.len();
            if records.is_empty() {
                return Ok(None);
            }
            self.retained = retained;
            return Ok(Some(RecordBatch {
                records,
                columns: vec![self.variable.clone()],
                plan_hash: None,
            }));
        }

        let end = (self.current + effective_batch).min(self.node_ids.len());
        let slice = &self.node_ids[self.current..end];
        self.current = end;

        // Share one `Arc<str>` across the batch instead of allocating a fresh
        // `String` + `Arc<str>` per row, and only fan out to Rayon on large
        // scans (>= 65,536 rows) so 4,096-row bounded-sort pulls do not
        // contend on the global thread pool and allocator locks (#2519).
        let var: std::sync::Arc<str> = self.variable.as_str().into();
        let records: Vec<Record> = if slice.len() >= 65_536 {
            slice.par_iter().map(|&node_id| {
                let mut record = Record::new();
                record.bind(std::sync::Arc::clone(&var), Value::NodeRef(node_id));
                record
            }).collect()
        } else {
            let mut out = Vec::with_capacity(slice.len());
            for &node_id in slice {
                let mut record = Record::new();
                record.bind(std::sync::Arc::clone(&var), Value::NodeRef(node_id));
                out.push(record);
            }
            out
        };
        self.produced += records.len();

        Ok(Some(RecordBatch {
            records,
            columns: vec![self.variable.clone()],
            plan_hash: None,
        }))
    }

    fn reset(&mut self) {
        self.current = 0;
        self.produced = 0;
        self.retained = None;
    }

    fn describe(&self) -> OperatorDescription {
        let mut details = if self.labels.is_empty() {
            format!("var={}, all labels", self.variable)
        } else {
            format!("var={}, labels={:?}", self.variable, self.labels.iter().map(|l| l.as_str()).collect::<Vec<_>>())
        };
        // One operator, named for both halves so a reader of EXPLAIN still
        // finds the scan and the filter in it (#1615).
        let name = match &self.filter {
            Some(f) => {
                details.push_str(&format!(", predicate={}", format_expression(&f.predicate)));
                "FilteredNodeScan"
            }
            None => "NodeScan",
        };
        OperatorDescription {
            name: name.to_string(),
            details,
            children: Vec::new(),
        }
    }
}

/// Label count operator: O(1) shortcut for `MATCH (n:Label) RETURN count(n)`.
/// Instead of scanning all nodes and counting, reads the count directly from the label index.
pub struct LabelCountOperator {
    labels: Vec<Label>,
    alias: String,
    emitted: bool,
}

impl LabelCountOperator {
    pub fn new(labels: Vec<Label>, alias: String) -> Self {
        Self {
            labels,
            alias,
            emitted: false,
        }
    }
}

impl PhysicalOperator for LabelCountOperator {
    fn estimate_rows(&self, _store: &GraphStore, _children: &[Option<f64>]) -> Option<f64> {
        Some(1.0)
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.emitted {
            return Ok(None);
        }
        self.emitted = true;

        let count = if self.labels.is_empty() {
            store.node_count() as i64
        } else {
            self.labels
                .iter()
                .map(|l| store.label_node_count(l) as i64)
                .min()
                .unwrap_or(0)
        };

        let mut record = Record::new();
        record.bind(
            self.alias.clone(),
            Value::Property(PropertyValue::Integer(count)),
        );
        Ok(Some(record))
    }

    fn reset(&mut self) {
        self.emitted = false;
    }

    fn describe(&self) -> OperatorDescription {
        let label_str = if self.labels.is_empty() {
            "all".to_string()
        } else {
            self.labels.iter().map(|l| l.as_str()).collect::<Vec<_>>().join(", ")
        };
        OperatorDescription {
            name: "LabelCount".to_string(),
            details: format!("labels=[{}], alias={}", label_str, self.alias),
            children: Vec::new(),
        }
    }
}

/// Edge count operator: resolves `MATCH ()-[r:TYPE]->() RETURN count(r)` from the stats
/// cache, for one edge type or for all of them.
///
/// The *grouped* form (`RETURN type(r), count(r)`) already had an O(1) path, and node label
/// counts have had one for longer -- but a count filtered to a single edge type fell back to
/// a full Expand + Aggregate. On a billion-edge federation that is the difference between
/// answering from metadata and hitting the 120s timeout (#304), while the structurally
/// simpler grouped query returned instantly.
pub struct EdgeCountOperator {
    /// `None` counts every edge, whatever its type.
    edge_type: Option<String>,
    alias: String,
    executed: bool,
}

impl EdgeCountOperator {
    pub fn new(edge_type: Option<String>, alias: String) -> Self {
        Self { edge_type, alias, executed: false }
    }

    fn count(&self, store: &GraphStore) -> i64 {
        // `edge_type_counts` is derived from `edge_type_index`, which
        // `create_edge_stub` (the bulk-load path) deliberately does not
        // maintain while still invalidating the statistics cache. On such a
        // graph the recomputed counts are *short* by every stub edge, so the
        // shortcut would answer low: a fast, confident, wrong number. The
        // sibling read in `type_adjacency()` guards itself the same way.
        let stats = store.statistics();
        if stats.edge_type_counts_are_complete() {
            return match &self.edge_type {
                Some(t) => stats
                    .edge_type_counts
                    .iter()
                    .find(|(et, _)| et.as_str() == t.as_str())
                    .map(|(_, c)| *c as i64)
                    .unwrap_or(0),
                None => stats.edge_type_counts.values().map(|c| *c as i64).sum(),
            };
        }
        let scanned = store.edge_type_counts_by_scan();
        match &self.edge_type {
            Some(t) => scanned
                .iter()
                .find(|(et, _)| et.as_str() == t.as_str())
                .map(|(_, c)| *c as i64)
                .unwrap_or(0),
            None => scanned.values().map(|c| *c as i64).sum(),
        }
    }
}

impl PhysicalOperator for EdgeCountOperator {
    fn estimate_rows(&self, _store: &GraphStore, _children: &[Option<f64>]) -> Option<f64> {
        Some(1.0)
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }
        self.executed = true;
        let mut record = Record::new();
        record.bind(
            self.alias.clone(),
            Value::Property(PropertyValue::Integer(self.count(store))),
        );
        Ok(Some(record))
    }

    fn reset(&mut self) {
        self.executed = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "EdgeCount".to_string(),
            details: match &self.edge_type {
                Some(t) => format!("type={}, alias={}", t, self.alias),
                None => format!("all types, alias={}", self.alias),
            },
            children: Vec::new(),
        }
    }
}

/// Edge type count operator: resolves `MATCH ()-[r]->() RETURN type(r), count(r)` from stats cache.
/// Returns one row per edge type with its count, avoiding a full edge scan.
pub struct EdgeTypeCountOperator {
    type_alias: String,
    count_alias: String,
    results: std::vec::IntoIter<Record>,
    executed: bool,
}

impl EdgeTypeCountOperator {
    pub fn new(type_alias: String, count_alias: String) -> Self {
        Self {
            type_alias,
            count_alias,
            results: Vec::new().into_iter(),
            executed: false,
        }
    }
}

impl PhysicalOperator for EdgeTypeCountOperator {
    fn estimate_rows(&self, _store: &GraphStore, _children: &[Option<f64>]) -> Option<f64> {
        Some(1.0)
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if !self.executed {
            // Same short-index hazard as `EdgeCountOperator::count`: a
            // stub-loaded graph omits whole types from `edge_type_counts`, so
            // the grouped form would lose rows, not just undercount them.
            let stats = store.statistics();
            let counts = if stats.edge_type_counts_are_complete() {
                stats.edge_type_counts.clone()
            } else {
                store.edge_type_counts_by_scan()
            };
            let mut records = Vec::new();
            for (edge_type, count) in &counts {
                let mut record = Record::new();
                record.bind(
                    self.type_alias.clone(),
                    Value::Property(PropertyValue::String(edge_type.to_string())),
                );
                record.bind(
                    self.count_alias.clone(),
                    Value::Property(PropertyValue::Integer(*count as i64)),
                );
                records.push(record);
            }
            self.results = records.into_iter();
            self.executed = true;
        }
        Ok(self.results.next())
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        if !self.executed {
            // Same short-index hazard as `EdgeCountOperator::count`: a
            // stub-loaded graph omits whole types from `edge_type_counts`, so
            // the grouped form would lose rows, not just undercount them.
            let stats = store.statistics();
            let counts = if stats.edge_type_counts_are_complete() {
                stats.edge_type_counts.clone()
            } else {
                store.edge_type_counts_by_scan()
            };
            let mut records = Vec::new();
            for (edge_type, count) in &counts {
                let mut record = Record::new();
                record.bind(
                    self.type_alias.clone(),
                    Value::Property(PropertyValue::String(edge_type.to_string())),
                );
                record.bind(
                    self.count_alias.clone(),
                    Value::Property(PropertyValue::Integer(*count as i64)),
                );
                records.push(record);
            }
            self.results = records.into_iter();
            self.executed = true;
        }
        let mut batch = Vec::with_capacity(batch_size);
        for _ in 0..batch_size {
            if let Some(record) = self.results.next() {
                batch.push(record);
            } else {
                break;
            }
        }
        if batch.is_empty() {
            Ok(None)
        } else {
            Ok(Some(RecordBatch { records: batch, columns: Vec::new(), plan_hash: None }))
        }
    }

    fn reset(&mut self) {
        self.executed = false;
        self.results = Vec::new().into_iter();
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "EdgeTypeCount".to_string(),
            details: format!("type_alias={}, count_alias={}", self.type_alias, self.count_alias),
            children: Vec::new(),
        }
    }
}

/// NodeById operator: start from a specific set of node IDs.
///
/// Useful when the planner knows the exact starting nodes (e.g., from an index lookup
/// or from a previous query stage).
pub struct NodeByIdOperator {
    node_ids: Vec<NodeId>,
    position: usize,
    variable: String,
    /// Labels the pattern required, checked per id.
    ///
    /// A scan by id bypasses the label index, so `MATCH (n:Person) WHERE
    /// id(n) = 5` would otherwise match a node of any label that happens to
    /// hold that id (#538).
    labels: Vec<Label>,
    /// The named subgraph this lookup is confined to (#337).
    subgraph: Option<SubgraphScopeRef>,
}

impl NodeByIdOperator {
    pub fn new(node_ids: Vec<NodeId>, variable: String) -> Self {
        Self {
            node_ids,
            position: 0,
            variable,
            labels: Vec::new(),
            subgraph: None,
        }
    }

    /// Require the node to carry every one of these labels.
    pub fn with_labels(mut self, labels: Vec<Label>) -> Self {
        self.labels = labels;
        self
    }
}

impl PhysicalOperator for NodeByIdOperator {
    fn restrict_to_subgraph(&mut self, scope: &SubgraphScopeRef) -> bool {
        self.subgraph = Some(std::sync::Arc::clone(scope));
        true
    }

    fn estimate_rows(&self, _store: &GraphStore, _children: &[Option<f64>]) -> Option<f64> {
        Some(self.node_ids.len() as f64)
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        while self.position < self.node_ids.len() {
            let node_id = self.node_ids[self.position];
            self.position += 1;

            // Verify the node still exists and carries the pattern's labels.
            let matches = match store.get_node(node_id) {
                Some(node) => {
                    self.labels.iter().all(|l| node.has_label(l))
                        && self.subgraph.as_ref().is_none_or(|s| s.contains_node(store, node_id))
                }
                None => false,
            };
            if matches {
                let mut record = Record::new();
                record.bind(self.variable.clone(), Value::NodeRef(node_id));
                return Ok(Some(record));
            }
        }
        Ok(None)
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        let mut records = Vec::new();
        for _ in 0..batch_size {
            match self.next(store)? {
                Some(r) => records.push(r),
                None => break,
            }
        }
        if records.is_empty() {
            Ok(None)
        } else {
            Ok(Some(RecordBatch {
                records,
                columns: vec![self.variable.clone()],
                plan_hash: None,
            }))
        }
    }

    fn reset(&mut self) {
        self.position = 0;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "NodeById".to_string(),
            details: format!("var={}, ids={:?}", self.variable, self.node_ids.iter().map(|id| id.as_u64()).collect::<Vec<_>>()),
            children: Vec::new(),
        }
    }
}

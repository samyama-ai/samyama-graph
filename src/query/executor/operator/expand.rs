//! Expansion operators: single hop, variable length, `ExpandInto` and shortest path.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// Expand operator: `-[:KNOWS]->`
/// The path the walk has built so far, with this hop added.
///
/// Every expand in a chain binds the *same* path variable, and each one used
/// to bind a fresh two-node path for its own hop — so the last hop won and
/// `MATCH p = (a)-[:R]->(b)-[:R]->(c)` produced a path of two nodes with
/// `length(p) = 1` (#631). The variable-length expand assembles its whole path
/// in one place and never had the defect; the fixed multi-hop spelling is
/// built hop by hop, so each hop has to add to what came before.
///
/// A path is only continued when it actually ends where this hop starts.
/// Anything else — a comma-separated pattern, a path variable rebound across
/// disconnected parts — starts afresh rather than inventing an edge between
/// two unrelated nodes.
pub(super) fn extend_path(
    base: Option<&Value>,
    source_id: NodeId,
    target_id: NodeId,
    edge_id: crate::graph::EdgeId,
) -> Value {
    if let Some(Value::Path { nodes, edges }) = base {
        if nodes.last() == Some(&source_id) {
            let mut nodes = nodes.clone();
            let mut edges = edges.clone();
            nodes.push(target_id);
            edges.push(edge_id);
            return Value::Path { nodes, edges };
        }
    }
    Value::Path {
        nodes: vec![source_id, target_id],
        edges: vec![edge_id],
    }
}

/// Per-direction type indexes for one expand: `(outgoing, incoming)`.
///
/// `None` = not yet asked. `Some(None)` = asked and declined, so the walk
/// stands and is not re-asked per row.
pub(super) type TypeIndexPair = (
    Option<std::sync::Arc<crate::graph::TypeAdjacency>>,
    Option<std::sync::Arc<crate::graph::TypeAdjacency>>,
);
pub(super) type TypeIndexSlot = Option<Option<TypeIndexPair>>;

/// The run of entries for one target in a sorted `TypeAdjacency` list.
///
/// A closing hop is an existence test between two nodes that are both already
/// known, and it should not cost the degree of either (#1071 made that true for
/// the variable-length walk; this is the single-hop expand). The list is sorted
/// by `(target, edge)`, so the entries for one target are a contiguous run and
/// two binary searches find it. Parallel edges are why this returns the run
/// rather than one entry: each of them is a separate match.
pub(super) fn pinned_run<'a>(
    list: &'a [(NodeId, crate::graph::EdgeId)],
    target: NodeId,
) -> &'a [(NodeId, crate::graph::EdgeId)] {
    let t = target.as_u64();
    let start = list.partition_point(|&(n, _)| n.as_u64() < t);
    let end = start + list[start..].partition_point(|&(n, _)| n.as_u64() == t);
    &list[start..end]
}

/// Membership in a closing node's adjacency, walked with forward-only cursors.
///
/// The cyclic-close prune asks, for every candidate the expand walks, whether
/// that candidate neighbours the node the pattern closes onto (#1082). Both
/// sides are `TypeAdjacency` lists, sorted by `(target, edge)`, and the
/// candidates arrive in that same order — so the question can be answered by
/// advancing a cursor rather than by a binary search per candidate: O(m + n)
/// over the pair instead of O(m log n).
///
/// The cursors only ever move forward, which is why [`Self::restart`] exists:
/// an undirected walk reads the outgoing list and then the incoming one, and
/// the second starts from the beginning again.
///
/// Duplicate targets are what parallel edges look like here, and the cursor
/// stops *at* the first entry for a target rather than past it, so a repeated
/// candidate is answered the same way twice.
pub(super) struct CoCursor<'a> {
    lists: &'a [&'a [(NodeId, crate::graph::EdgeId)]],
    pos: Vec<usize>,
}

impl<'a> CoCursor<'a> {
    pub(super) fn new(lists: &'a [&'a [(NodeId, crate::graph::EdgeId)]]) -> Self {
        Self { lists, pos: vec![0; lists.len()] }
    }

    /// Begin a new sorted candidate list.
    pub(super) fn restart(&mut self) {
        self.pos.iter_mut().for_each(|p| *p = 0);
    }

    /// Does `target` appear in any of the closing node's lists?
    pub(super) fn contains(&mut self, target: NodeId) -> bool {
        let t = target.as_u64();
        let mut found = false;
        for (list, pos) in self.lists.iter().zip(self.pos.iter_mut()) {
            while *pos < list.len() && list[*pos].0.as_u64() < t {
                *pos += 1;
            }
            if *pos < list.len() && list[*pos].0.as_u64() == t {
                found = true;
            }
        }
        found
    }
}

/// A comparison between a property of an expand's target and a value already
/// bound on the input row -- `b.p < a.p` in `MATCH (a)-[:R]->(b)` -- applied
/// during the walk. See `ExpandOperator::target_comparisons` (#1069).
#[derive(Debug, Clone)]
pub struct TargetComparison {
    /// The target's property.
    pub property: String,
    /// One of `=`, `<>`, `<`, `<=`, `>`, `>=`.
    pub op: BinaryOp,
    /// The other operand. Reads only variables bound before this expand, so
    /// it is evaluated once per input row rather than once per edge.
    pub bound: Expression,
    /// Whether the target's property is the left operand, as written. Kept
    /// rather than flipping `op`, so the comparison is handed its operands in
    /// the order the filter hands them.
    pub target_on_left: bool,
}

#[cfg(test)]
thread_local! {
    /// Rows a single-type `ExpandOperator` walked without the type index. A
    /// test of *when* the index is taken cannot see it in the answer, which is
    /// the same either way.
    pub(super) static EXPAND_UNINDEXED_ROWS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

pub struct ExpandOperator {
    /// Input operator
    input: OperatorBox,
    /// Source variable.
    ///
    /// `Arc<str>` rather than `String` because `Record::bind` takes
    /// `impl Into<Arc<str>>`: passing a `String` allocates twice per bind --
    /// once to clone the `String`, once to build the `Arc<str>` from it -- for
    /// a name that is fixed for the whole query. On IC5 that was 3.4 million
    /// allocations for the target variable alone (#564).
    source_var: Arc<str>,
    /// Target variable
    target_var: Arc<str>,
    /// Edge variable (optional)
    edge_var: Option<Arc<str>>,
    /// Edge types to expand (empty = all types)
    edge_types: Vec<String>,
    /// Target node labels to filter (empty = any label)
    target_labels: Vec<Label>,
    /// Equality predicates on the *target* node, checked during the adjacency
    /// walk rather than after it.
    ///
    /// LDBC IC11 is the case this exists for. Its plan is
    /// `Filter(org.name = ...) <- Expand((friend)-[:WORK_AT]->(org))`, so
    /// every friend-of-friend's employer was materialised into a record and
    /// then discarded — 11.5x Neo4j, and the only complex read still outside
    /// the PERF-01 target. Applied here, a non-matching employer never
    /// becomes a row (#656).
    target_props: Vec<(String, PropertyValue)>,
    /// Comparisons between the target and a variable already bound, checked
    /// during the walk like `target_props`.
    ///
    /// `target_props` holds equalities against a literal, which cannot say
    /// `b.id < c.id` with `b` bound upstream. That shape built a record for
    /// every neighbour and a filter then read `b.id` again for each one -- on
    /// LDBC BI-17 before its cyclic prune, 25M records to keep 8.5M, and the
    /// filter was 48% of the query (#1069).
    ///
    /// **Pruning only.** An edge is rejected when `eval_binary_op` -- the
    /// function the filter itself calls -- answers false or null for it, and
    /// kept on anything else, errors included. The planner's filter stays in
    /// place and decides every row kept here.
    target_comparisons: Vec<TargetComparison>,
    /// The variables to bind to null when a source record matches nothing.
    ///
    /// `Some` marks this expand as an `OPTIONAL MATCH`: a source row that finds
    /// no edge still produces a row, with the variables the clause introduces
    /// set to null. `None` is an ordinary expand, where such a row disappears.
    ///
    /// Only the variables the clause *introduces* are listed. In
    /// `OPTIONAL MATCH (op)-[k:KNOWS]-(author)` with both endpoints already
    /// bound, that is `k` alone — nulling `author` would erase a binding the
    /// row already had (#726).
    optional_null_vars: Option<Vec<String>>,
    /// Whether the current source record has emitted anything yet.
    emitted_for_current: bool,
    /// The exact set of nodes the target may be, resolved once at plan time.
    ///
    /// `target_props` above still costs a `get_node` and a property compare per
    /// candidate edge. On LDBC IC11 that is ~29,000 lookups at ~10us each and
    /// the expand became 74% of the query — the filter moved earlier and got
    /// *more* expensive per candidate. Resolving `org.name = "..."` to the one
    /// matching Organisation once, and testing membership here, replaces that
    /// with a hash lookup (#665).
    target_ids: Option<std::collections::HashSet<NodeId>>,
    /// Source records this expand has processed, for amortising the type index.
    ///
    /// `GraphStore::type_adjacency` costs one pass over the adjacency to build.
    /// That is a large loss for a query touching a handful of rows and a large
    /// win for one touching thousands, and the operator is the only place that
    /// knows which it is — so it counts, and asks only once the walk it would
    /// replace has clearly become the dominant cost (#738).
    rows_seen: usize,
    /// The type index for this expand's single edge type, once requested.
    /// `Some(None)` means asked and declined, so it is not asked again.
    #[allow(clippy::type_complexity)]
    type_index: TypeIndexSlot,
    /// Direction
    direction: Direction,
    /// Current input record
    current_record: Option<Record>,
    /// Current edges as `(EdgeId, source, target)`.
    ///
    /// The edge *type* is deliberately absent. It is read only when the
    /// pattern binds an edge variable, and resolving it means cloning a
    /// `String`; carrying it here cost one clone per surviving edge — 409,960
    /// of them on LDBC IC9, whose pattern binds no edge variable at all
    /// (#520).
    current_edges: Vec<(crate::graph::EdgeId, NodeId, NodeId)>,
    /// Current edge index
    edge_index: usize,
    /// Path variable name for named paths (CY-04)
    path_variable: Option<String>,
    /// `edge_types` resolved to interned ids, cached after the first use.
    /// `Some(vec)` once resolved; the wildcard case never populates it.
    type_ids: Option<Vec<u16>>,
    /// Enforce relationship isomorphism: refuse an edge this pattern has
    /// already traversed, and record the ones it takes (#684).
    ///
    /// Off for a single-hop pattern, which cannot violate the rule and should
    /// not pay for the bookkeeping.
    track_edges: bool,
    /// Pin the target to whatever this variable is bound to on the current
    /// row, resolved per input record rather than at plan time.
    ///
    /// A pattern that closes back onto a bound variable — LDBC BI-17's
    /// `(a)-[:KNOWS]-(b)-[:KNOWS]-(c)-[:KNOWS]-(a)` — is planned as an expand
    /// into a synthetic `__self_a_2` followed by `__self_a_2 = a`. That is
    /// correct and enumerates every neighbour of `c` to keep one: ~41 per
    /// person on SF1, over ~17.8M candidate paths. Pinning here rejects the
    /// other 40 during the adjacency walk, before a record exists (#195).
    ///
    /// Distinct from `target_ids`, which is a plan-time constant set; this one
    /// changes with every row.
    target_bound_var: Option<Arc<str>>,
    /// This expand begins a MATCH clause, so it clears the inherited history
    /// first. Isomorphism is per-clause — `MATCH (a)-[:R]-(b) MATCH (b)-[:R]-(c)`
    /// may legitimately reuse the edge.
    starts_clause: bool,
    /// Restrict targets to nodes that are *also* neighbours of this variable.
    ///
    /// Set when the very next segment closes the pattern back onto an
    /// already-bound variable — LDBC BI-17's
    /// `(a)-[:KNOWS]-(b)-[:KNOWS]-(c)-[:KNOWS]-(a)`, where this expand binds
    /// `c` and the next hop requires `c` to neighbour `a`. Without it every
    /// `c` in `N(b)` becomes a row and the closing hop discards all but the
    /// few that close a triangle: at SF1 that is ~3.2M rows built to keep
    /// 387,573.
    ///
    /// This is the row-count half of #1082. The full idea is a sorted-merge
    /// intersection replacing the walk; this tests membership in `N(a)` by
    /// binary search *during* the walk, which needs the same sorted adjacency
    /// and cuts the same rows without a new operator. The ceiling for the full
    /// version measured 170x on BI-17 (#1086).
    ///
    /// **Pruning, never widening.** A row kept here still faces the closing
    /// hop, which additionally enforces relationship isomorphism; a row
    /// rejected here could not have closed at all, because closing requires an
    /// edge between the two nodes and this asks exactly that. The planner sets
    /// it only when both segments are undirected over the same edge type, so
    /// "is a neighbour" has one unambiguous meaning.
    co_neighbour_var: Option<Arc<str>>,
    /// Which of the closing variable's neighbour lists proves the close.
    ///
    /// The closing segment runs `target -> co_neighbour_var`, so an
    /// `Outgoing` close means the target must be an *incoming* neighbour of
    /// that variable, and vice versa. `Both` searches either.
    ///
    /// It has to be carried separately from `direction`, which is *this*
    /// expand's. FinBench CR-4 --
    /// `(a)-[:TRANSFER]->(b)-[:TRANSFER]->(c)-[:TRANSFER]->(a)` -- has an
    /// outgoing middle hop and needs `a`'s incoming list; reading `direction`
    /// would search the wrong one (#1090).
    co_neighbour_dir: Direction,
    /// Bind the closing hop here too, so the pattern's cycle is one operator.
    ///
    /// With `co_neighbour_var` alone the walk keeps the candidates that close
    /// and the planner still emits an `Expand` into a synthetic `__self` name
    /// plus a `Filter` proving it equal -- a row per surviving candidate that
    /// exists only to be checked. This is the fused form #1082 left open:
    /// the candidate is the intersection of the source's list and the closing
    /// node's list, and every element of it is a match, so the closing edge
    /// is bound on the row the walk emits and nothing is built to be
    /// discarded. One row per closing edge, because parallel edges are
    /// separate matches, and none for an edge the clause already walked.
    ///
    /// `EXPLAIN` then prints the operator as the join it is rather than as the
    /// expand it started from (#1614).
    fused_close: Option<FusedClose>,
    /// The closing edge of each entry of `current_edges`, when fused.
    current_close_edges: Vec<crate::graph::EdgeId>,
    /// The named subgraph this expand is confined to (#337).
    subgraph: Option<SubgraphScopeRef>,
}

/// The closing hop a fused expand binds. See `ExpandOperator::fused_close`.
#[derive(Debug, Clone)]
pub struct FusedClose {
    /// The closing segment's relationship variable, if the pattern names it.
    pub edge_var: Option<Arc<str>>,
}

impl ExpandOperator {
    /// Create a new expand operator
    pub fn new(
        input: OperatorBox,
        source_var: String,
        target_var: String,
        edge_var: Option<String>,
        edge_types: Vec<String>,
        direction: Direction,
    ) -> Self {
        Self {
            input,
            source_var: source_var.into(),
            target_var: target_var.into(),
            edge_var: edge_var.map(Into::into),
            edge_types,
            target_labels: Vec::new(),
            target_props: Vec::new(),
            target_comparisons: Vec::new(),
            target_ids: None,
            rows_seen: 0,
            type_index: None,
            optional_null_vars: None,
            emitted_for_current: false,
            track_edges: false,
            starts_clause: false,
            co_neighbour_var: None,
            co_neighbour_dir: Direction::Both,
            fused_close: None,
            current_close_edges: Vec::new(),
            target_bound_var: None,
            direction,
            current_record: None,
            current_edges: Vec::new(),
            edge_index: 0,
            path_variable: None,
            type_ids: None,
            subgraph: None,
        }
    }

    /// Set path variable for named path materialization (CY-04)
    pub fn with_path_variable(mut self, var: String) -> Self {
        self.path_variable = Some(var.into());
        self
    }

    /// Set target node labels to filter during expansion
    pub fn with_target_labels(mut self, labels: Vec<Label>) -> Self {
        self.target_labels = labels;
        self
    }

    /// Equality predicates the target node must satisfy, applied during the
    /// walk. Additive: the planner leaves its own filter in place, so this can
    /// only reduce what is materialised, never change what is returned.
    pub fn with_target_props(mut self, props: Vec<(String, PropertyValue)>) -> Self {
        self.target_props = props;
        self
    }

    /// Comparisons against already-bound values the target must not fail,
    /// applied during the walk. Additive like `with_target_props`.
    pub fn with_target_comparisons(mut self, comparisons: Vec<TargetComparison>) -> Self {
        self.target_comparisons = comparisons;
        self
    }

    /// The resolved node set for the target, when the planner could compute it.
    /// Preferred over `target_props`: an id membership test costs a hash
    /// lookup where the property check costs a node fetch (#665).
    /// Pin this expand's target to the node already bound to `var`.
    pub fn with_target_bound_var(mut self, var: String) -> Self {
        self.target_bound_var = Some(var.into());
        self
    }

    /// Keep only targets that also neighbour `var`, in the direction the
    /// closing segment requires. See `co_neighbour_var`.
    pub fn with_co_neighbour(mut self, var: String, closing: Direction) -> Self {
        self.co_neighbour_var = Some(var.into());
        self.co_neighbour_dir = closing;
        self
    }

    /// The variable a cyclic close prunes against, if `with_co_neighbour` set one.
    pub fn closes_onto(&self) -> Option<&str> {
        self.co_neighbour_var.as_deref()
    }

    /// Bind the closing hop onto `co_neighbour_var` on the rows this expand
    /// emits, instead of leaving it to a following expand and filter. Requires
    /// `with_co_neighbour` to have named the closing variable and direction.
    pub fn with_fused_close(mut self, edge_var: Option<String>) -> Self {
        debug_assert!(self.co_neighbour_var.is_some(), "a fused close needs a closing variable");
        self.fused_close = Some(FusedClose { edge_var: edge_var.map(Into::into) });
        self
    }

    /// Which halves of the type index this expand reads: `(outgoing, incoming)`.
    ///
    /// The walk's halves and the close's. **They are different questions.**
    /// Asking only the first left a cyclic close whose direction wanted the
    /// other half with an empty list: it skipped its test and did nothing, an
    /// optimisation that compiles, looks implemented, and never runs. FinBench
    /// CR-4's middle hop is `Outgoing` and its close needs `a`'s *incoming*
    /// list, which is precisely that case (#1090). So the requirement is the
    /// union.
    fn type_index_halves(&self) -> (bool, bool) {
        let (close_out, close_in) = match self.co_neighbour_var {
            None => (false, false),
            // The close runs `target -> co_var`, so an outgoing close is
            // proved by `co_var`'s incoming list.
            Some(_) => match self.co_neighbour_dir {
                Direction::Outgoing => (false, true),
                Direction::Incoming => (true, false),
                Direction::Both => (true, true),
            },
        };
        (
            !matches!(self.direction, Direction::Incoming) || close_out,
            !matches!(self.direction, Direction::Outgoing) || close_in,
        )
    }

    /// Rows after which the type index is worth its build.
    ///
    /// Below this the walk is cheaper than one pass over the adjacency; above
    /// it, decisively not. IC11 feeds this expand 13,306 rows.
    const TYPE_INDEX_AFTER_ROWS: usize = 512;

    /// The type indexes this expand reads for edge type `t`, or `None` when
    /// they cannot serve its walk.
    ///
    /// `build` asks the store to build a missing index; without it only an
    /// index already built is returned.
    ///
    /// An undirected pattern walks both sides, so it needs both indexes or
    /// neither -- half an index would mean half the walk takes the fast path
    /// and the accounting for self-loops stops lining up.
    ///
    /// **The halves the walk needs and the halves the close needs are
    /// different questions.** Asking only the first meant a cyclic close whose
    /// direction wanted the other half found an empty list, skipped its test,
    /// and did nothing -- an optimisation that compiles, looks implemented,
    /// and never runs. FinBench CR-4's middle hop is `Outgoing` and its close
    /// needs `a`'s *incoming* list, which is precisely that case (#1090). So
    /// the request is the union.
    fn type_index_pair(&self, t: u16, store: &GraphStore, build: bool) -> Option<TypeIndexPair> {
        let (want_out, want_in) = self.type_index_halves();
        let fetch = |outgoing: bool| {
            if build {
                store.type_adjacency(t, outgoing)
            } else {
                store.type_adjacency_if_built(t, outgoing)
            }
        };
        let out = if want_out { fetch(true) } else { None };
        let inc = if want_in { fetch(false) } else { None };
        // Usability is judged on what the *walk* needs: the close is an
        // optimisation and its absence costs rows, never answers, so a
        // missing close-half must not disable the walk's fast path.
        let usable = match self.direction {
            Direction::Outgoing => out.is_some(),
            Direction::Incoming => inc.is_some(),
            Direction::Both => out.is_some() && inc.is_some(),
        };
        usable.then_some((out, inc))
    }

    /// Enforce relationship isomorphism for this expand.
    ///
    /// `starts_clause` marks the first expand of a MATCH clause, which drops
    /// any history inherited from an earlier clause.
    pub fn with_edge_isolation(mut self, starts_clause: bool) -> Self {
        self.track_edges = true;
        self.starts_clause = starts_clause;
        self
    }

    /// Make this expand an `OPTIONAL MATCH`: a source row that matches nothing
    /// still emits, with `null_vars` bound to null.
    pub fn with_optional(mut self, null_vars: Vec<String>) -> Self {
        self.optional_null_vars = Some(null_vars);
        self
    }

    pub fn with_target_ids(mut self, ids: std::collections::HashSet<NodeId>) -> Self {
        self.target_ids = Some(ids);
        self
    }

    /// The edge-type filter as interned ids, resolved once per query.
    ///
    /// `None` means the pattern named no types — the wildcard. A pattern that
    /// named types none of which exist returns `Some(empty)`, which matches
    /// nothing; conflating the two makes `-[:NO_SUCH_TYPE]->` follow every
    /// edge in the graph (#520).
    fn ensure_type_ids(&mut self, store: &GraphStore) {
        if self.edge_types.is_empty() || self.type_ids.is_some() {
            return;
        }
        let ids = self
            .edge_types
            .iter()
            .filter_map(|t| store.edge_type_id(&EdgeType::new(t.as_str())))
            .collect();
        self.type_ids = Some(ids);
    }

    /// The null-filled row an `OPTIONAL MATCH` owes a source record that
    /// matched nothing, or `None` if it owes nothing.
    ///
    /// Consumes `current_record`, so it fires at most once per source row; the
    /// caller then falls through to pulling the next input.
    fn take_unmatched_optional_row(&mut self) -> Option<Record> {
        let null_vars = self.optional_null_vars.as_ref()?;
        if self.emitted_for_current {
            return None;
        }
        let base = self.current_record.take()?;
        let mut rec = base.clone_with_capacity(null_vars.len());
        for v in null_vars {
            rec.bind(v.clone(), Value::Null);
        }
        self.emitted_for_current = true;
        Some(rec)
    }

    /// Build the output record for one traversed edge.
    ///
    /// **One implementation, called by both `next` and `next_batch`.** Those two
    /// carried separate copies of this logic, and the copies had already drifted
    /// once: the isomorphism bookkeeping and the `OPTIONAL MATCH` unmatched-row
    /// rule each have a comment in the batch path saying that missing them
    /// "would make the answer depend on whether the plan happened to run
    /// batched", which is the shape of #684. A rule that has to be remembered in
    /// two places is a rule that will be applied in one.
    ///
    /// Everything here is a function of `base`, the edge, and the store, with no
    /// cursor state -- which is also what makes a parallel caller possible
    /// (#1457). It is the reason to extract it now rather than alongside that
    /// change.
    fn expanded_record(
        &self,
        base: &Record,
        edge_id: crate::graph::EdgeId,
        src: NodeId,
        tgt: NodeId,
        close: Option<crate::graph::EdgeId>,
        store: &GraphStore,
    ) -> Record {
        // Room for the target, and for the edge and path variables when the
        // pattern names them -- otherwise the first bind below reallocates a Vec
        // that was cloned at exact capacity (#562).
        let extra = 1
            + self.edge_var.is_some() as usize
            + self.path_variable.is_some() as usize
            + self.fused_close.as_ref().is_some_and(|f| f.edge_var.is_some()) as usize;
        let mut new_record = base.clone_with_capacity(extra);

        let target_id = match self.direction {
            Direction::Outgoing => tgt,
            Direction::Incoming => src,
            Direction::Both => {
                let source_val = new_record.get(&self.source_var).unwrap();
                let source_id = source_val.node_id().unwrap();
                if src == source_id { tgt } else { src }
            }
        };

        new_record.bind(self.target_var.clone(), Value::NodeRef(target_id));

        if let Some(edge_var) = &self.edge_var {
            // Resolved here rather than carried: only a pattern that names the
            // edge ever reads its type.
            let edge_type = store
                .get_edge_type(edge_id)
                .unwrap_or_else(|| EdgeType::new(""));
            new_record.bind(edge_var.clone(), Value::EdgeRef(edge_id, src, tgt, edge_type));
        }

        // CY-04: materialize a named path variable.
        if let Some(ref path_var) = self.path_variable {
            let source_id = new_record.get(&self.source_var)
                .and_then(|v| v.node_id())
                .unwrap_or(src);
            let extended =
                extend_path(new_record.get(path_var), source_id, target_id, edge_id);
            new_record.bind(path_var.clone(), extended);
        }

        // Relationship isomorphism (#684): remember what this pattern has walked
        // so a later segment cannot take the same edge back.
        if self.track_edges {
            if self.starts_clause {
                new_record.clear_used_edges();
            }
            new_record.mark_edge_used(edge_id);
        }

        // The closing hop, bound on the same row: its relationship variable,
        // the path it extends, and the edge it takes from the clause.
        if let (Some(fused), Some(close_id)) = (&self.fused_close, close) {
            let (close_src, close_tgt) = store
                .get_edge_endpoints(close_id)
                .unwrap_or((target_id, target_id));
            if let Some(edge_var) = &fused.edge_var {
                let edge_type = store
                    .get_edge_type(close_id)
                    .unwrap_or_else(|| EdgeType::new(""));
                new_record.bind(
                    edge_var.clone(),
                    Value::EdgeRef(close_id, close_src, close_tgt, edge_type),
                );
            }
            if let Some(ref path_var) = self.path_variable {
                let far = if close_src == target_id { close_tgt } else { close_src };
                let extended = extend_path(new_record.get(path_var), target_id, far, close_id);
                new_record.bind(path_var.clone(), extended);
            }
            if self.track_edges {
                new_record.mark_edge_used(close_id);
            }
        }

        new_record
    }

    fn load_edges(&mut self, record: &Record, store: &GraphStore) -> ExecutionResult<()> {
        let source_val = record.get(&self.source_var)
            .ok_or_else(|| ExecutionError::VariableNotFound(self.source_var.to_string()))?;

        // Expanding from null yields nothing; it is not an error. An
        // `OPTIONAL MATCH` that matched nothing binds null, and a following
        // `MATCH (a)-->(b)` on that row must simply produce no rows — Cypher
        // says so, and raising "a is not a node" fails the whole query over a
        // row that should quietly disappear (#671).
        if matches!(source_val, Value::Null) || matches!(source_val.as_property(), Some(PropertyValue::Null)) {
            self.current_edges.clear();
            self.edge_index = 0;
            return Ok(());
        }

        let node_id = source_val.node_id()
            .ok_or_else(|| ExecutionError::TypeError(format!("{} is not a node", self.source_var)))?;

        // A source outside the view has no relationships in it (#337).
        let subgraph = self.subgraph.clone();
        if subgraph.as_ref().is_some_and(|s| !s.contains_node(store, node_id)) {
            self.current_edges.clear();
            self.current_close_edges.clear();
            self.edge_index = 0;
            return Ok(());
        }

        // Filter on the interned edge-type id *during* the adjacency walk, and
        // resolve the `EdgeType` string only for the edges that survive.
        //
        // This used to materialise every incident edge as
        // `(EdgeId, NodeId, NodeId, EdgeType)` -- cloning a type string per
        // edge -- and filter the resulting Vec by comparing those strings. An
        // LDBC `Person` has ~41 `KNOWS` edges and ~900 others (inbound
        // `HAS_CREATOR` from every post and comment they wrote, `LIKES`,
        // `HAS_MEMBER`, `HAS_INTEREST`), so a `[:KNOWS]` expansion cloned ~900
        // strings to keep 41 (#520).
        self.ensure_type_ids(store);

        // Refill the existing buffer. Allocating a fresh `Vec` per source
        // record meant one allocation plus roughly log2(degree) reallocations
        // as it doubled, and a free of the previous one -- once per source, for
        // a buffer that is the same shape every time (#564).
        let mut collected = std::mem::take(&mut self.current_edges);
        collected.clear();
        let mut closes = std::mem::take(&mut self.current_close_edges);
        closes.clear();
        let type_filter = self.type_ids.as_deref();

        // Target-label sets, resolved once per source record rather than per
        // edge, and applied *during* the walk rather than by a `retain`
        // afterwards.
        //
        // The old code collected every incident edge and then retained the ones
        // whose target carried the labels, testing each with
        // `get_node(id).has_label(label)` -- a `Vec` index, a version-chain
        // walk, a 128-byte `Node`, and a `HashSet<Label>` probe hashing a
        // *string*. At 2.22M edges visited per LDBC IC9 run that was **26.7% of
        // the profile**, the single largest symbol, ahead of every property
        // read. Probing `label_index` by `NodeId` instead is one hash of a u64
        // (#592).
        //
        // A label no node carries yields `None`, which matches nothing -- so
        // the whole expansion is empty, which is correct and is why the empty
        // case is distinguished from "no labels required".
        // ...and by a bit rather than a hash, since #592's `HashSet<NodeId>`
        // probe is itself a random access into a structure the size of the
        // label. Measured, that grows 10.2 -> 36.7 ns per candidate edge as the
        // label goes from 300k to 1.2M nodes — 35% of the whole traversal —
        // while the storage walk under it stays flat (#730).
        //
        // Since #2488 the set is the label index's own `NodeIdSet`, borrowed
        // rather than cloned into a derived bitset: no hash, and no rebuild
        // after a label changes. A dense label still answers from a bitset,
        // one the set updates on every write rather than one rebuilt here.
        let label_sets: Option<Vec<&crate::graph::NodeIdSet>> =
            if self.target_labels.is_empty() {
                None
            } else {
                Some(
                    self.target_labels
                        .iter()
                        .map(|l| store.nodes_with_label(l))
                        .collect::<Option<Vec<_>>>()
                        .unwrap_or_default(),
                )
            };
        let target_props = &self.target_props;
        let target_ids = self.target_ids.as_ref();
        // Relationship isomorphism (#684): an edge this pattern already walked
        // is not a candidate. Checked here, during the adjacency walk, so a
        // rejected edge never becomes a record.
        //
        // Filtered to the edges this expand could actually walk. An edge of a
        // type outside `type_filter` is not a candidate for re-traversal, so
        // keeping it only lengthens a `contains` that runs **per candidate
        // edge**. On LDBC IC6 the clause walks `HAS_TAG`, `HAS_CREATOR` and
        // `KNOWS`, so each expand inherits edges it could never take; the same
        // reasoning applied to `VarLengthExpandOperator` is what took IC6 from
        // forty minutes back to 309 ms (#734).
        let used_owned: Vec<crate::graph::EdgeId>;
        let used_edges: &[crate::graph::EdgeId] = if self.track_edges && !self.starts_clause {
            let inherited = record.used_edge_slice();
            if inherited.is_empty() {
                &[]
            } else {
                used_owned = inherited
                    .iter()
                    .copied()
                    .filter(|&e| store.edge_traversable_by(e, type_filter))
                    .collect();
                &used_owned
            }
        } else {
            &[]
        };
        // A selective type against a high-degree node is the case #738 is
        // about: IC11 visits ~6.6M edges to use ~29,000, because an LDBC
        // `Person` has ~495 outgoing edges of which 2.2 are `WORK_AT`. Once
        // enough rows have gone through to pay for it, ask the store for an
        // index of just this type and walk that instead.
        //
        // Only for a single type: with two, the union would have to be merged
        // and the saving no longer obviously beats the walk.
        let single_type = match type_filter {
            Some([t]) => Some(*t),
            _ => None,
        };
        self.rows_seen += 1;
        // The threshold is there so a small query does not pay for a build.
        // An index an earlier query already built costs nothing to use, so it
        // is taken from the first row. Waiting cost a cyclic close the most:
        // without the index each candidate walks its whole adjacency to find
        // the closing edge, and on LDBC BI-17 the 512 rows before the switch
        // were 25% of the query (1.7 s -> 1.27 s at SF1, #2248).
        let already_built = self.type_index.is_none()
            && self.rows_seen <= Self::TYPE_INDEX_AFTER_ROWS
            && single_type.is_some_and(|t| {
                let (out, inc) = self.type_index_halves();
                (!out || store.type_adjacency_if_built(t, true).is_some())
                    && (!inc || store.type_adjacency_if_built(t, false).is_some())
            });
        if self.type_index.is_none()
            && (already_built || self.rows_seen > Self::TYPE_INDEX_AFTER_ROWS)
        {
            if let Some(t) = single_type {
                self.type_index = Some(self.type_index_pair(t, store, true));
            }
        }
        let typed = match (&self.type_index, single_type) {
            (Some(Some(pair)), Some(_)) => Some(pair.clone()),
            // Below the threshold this expand does not *build* an index, but it
            // must not ignore one an earlier query already paid for. A
            // single-anchor expand -- LDBC IS3's `(p {id})-[:KNOWS]-(friend)`
            // -- otherwise never reaches row 512, so it type-checked every
            // incident edge of `p`, all types and both directions, while the
            // exact `KNOWS` lists sat in the store (#1066). The variable-length
            // expand has read a built index from its first walk since #1197.
            //
            // Peeked per input row and not kept in `type_index`: the store
            // drops its indexes on every write, and an `Arc` held across rows
            // would go on serving the edges as they were. A peek is two
            // read-locked hash lookups, and a row reaching it is about to walk
            // a whole adjacency list.
            (None, Some(t)) => self.type_index_pair(t, store, false),
            _ => None,
        };
        #[cfg(test)]
        if single_type.is_some() && typed.is_none() {
            EXPAND_UNINDEXED_ROWS.with(|c| c.set(c.get() + 1));
        }
        // Borrowed, not copied. These returned `Vec` and reached it with
        // `.to_vec()`, so taking the type-index fast path allocated and
        // memcpy'd the node's entire neighbour list once per input record --
        // twice for `Direction::Both`, which calls both. The list is then read
        // once, in order, and dropped.
        //
        // The copy bought nothing: `neighbors` already returns a slice, and the
        // only reason for an owned value was that the `_` arm had nothing of
        // the right lifetime to return. A `static` empty slice does, so both
        // arms can borrow -- the fallback array was a local.
        //
        // This is also the walk a pinned closing hop uses (#195), where every
        // input record pays for a copy of a neighbour list it visits once and
        // keeps at most one entry from.
        static EMPTY: [(NodeId, crate::graph::EdgeId); 0] = [];
        fn out_of<'a>(p: &'a Option<TypeIndexPair>, n: NodeId) -> &'a [(NodeId, crate::graph::EdgeId)] {
            match p { Some((Some(i), _)) => i.neighbors(n), _ => &EMPTY }
        }
        fn in_of<'a>(p: &'a Option<TypeIndexPair>, n: NodeId) -> &'a [(NodeId, crate::graph::EdgeId)] {
            match p { Some((_, Some(i))) => i.neighbors(n), _ => &EMPTY }
        }

        // Resolved once per input record: the node the pattern must close on.
        let pinned_target: Option<NodeId> = self
            .target_bound_var
            .as_ref()
            .and_then(|v| record.get(v))
            .and_then(|v| v.node_id());
        // The node the *next* hop closes onto, when this expand feeds a cyclic
        // close. Resolved per input record like `pinned_target`.
        let co_node: Option<NodeId> = self
            .co_neighbour_var
            .as_ref()
            .and_then(|v| record.get(v))
            .and_then(|v| v.node_id());
        // The sorted neighbour lists of `co_node`, or empty when the type index
        // is not available. Resolved once per input record, not per candidate.
        //
        // The half the *closing segment* requires, not the half this expand
        // walks. `(c)-[:R]->(a)` is proved by `a`'s incoming list; `(c)<-[:R]-(a)`
        // by its outgoing one; an undirected close by either.
        //
        // The index answers the close only when it holds *every* half the
        // close reads. `usable` judged the walk's halves, not these (#1090).
        // This used to test the halves the wrong way round -- an outgoing
        // close asked for the outgoing index -- which never showed while the
        // only index this expand saw was one it built itself, with the close
        // halves included. An index peeked from the store (#1066) can hold
        // the walk's half alone: the inverted test then took the close from
        // an empty list and dropped every closing edge, and an undirected
        // close with one half would have pruned on that half alone.
        let close_dir = self.co_neighbour_dir.clone();
        let close_via_index = typed.as_ref().is_some_and(|(out, inc)| match close_dir {
            Direction::Outgoing => inc.is_some(),
            Direction::Incoming => out.is_some(),
            Direction::Both => out.is_some() && inc.is_some(),
        });
        let co_lists: Vec<&[(NodeId, crate::graph::EdgeId)]> = match co_node {
            Some(c) if close_via_index => {
                let mut v: Vec<&[(NodeId, crate::graph::EdgeId)]> = Vec::new();
                if !matches!(self.co_neighbour_dir, Direction::Outgoing) {
                    let l = out_of(&typed, c);
                    if !l.is_empty() {
                        v.push(l);
                    }
                }
                if !matches!(self.co_neighbour_dir, Direction::Incoming) {
                    let l = in_of(&typed, c);
                    if !l.is_empty() {
                        v.push(l);
                    }
                }
                v
            }
            _ => Vec::new(),
        };
        // The bound side of each target comparison, read once for this row
        // rather than once per edge. One that cannot be evaluated is dropped
        // here and left to the filter, which raises whatever it raises.
        //
        // The target's column is looked up by name here too, once per row: per
        // candidate it was a string hash and compare, ~8% of LDBC BI-17 (#2248).
        let comparisons: Vec<(
            &TargetComparison,
            Value,
            Option<crate::graph::storage::columnar::ColumnId>,
        )> = self
            .target_comparisons
            .iter()
            .filter_map(|c| {
                let bound = eval_expression(&c.bound, record, store).ok()?;
                Some((c, bound, store.node_columns.column_id(&c.property)))
            })
            .collect();
        let keeps = |target: NodeId, eid: crate::graph::EdgeId| -> bool {
            // The induced-edge rule: the type and the far end in the view.
            if let Some(scope) = &subgraph {
                if !scope.contains_edge_to(store, eid, target) {
                    return false;
                }
            }
            // A closing hop can only land on the node it closes onto.
            if let Some(p) = pinned_target {
                if target != p {
                    return false;
                }
            }
            // Relationship isomorphism first: it is a comparison of a few u64s
            // against a slice that is empty for every single-hop pattern, so it
            // is cheaper than anything below and rejects the most rows on the
            // patterns that need it.
            if used_edges.contains(&eid) {
                return false;
            }
            // Then the cheapest discriminator: if the planner resolved the
            // target to a known set, membership settles it without touching the node.
            if let Some(ids) = target_ids {
                if !ids.contains(&target) {
                    return false;
                }
            }
            let label_ok = match &label_sets {
                None => true,
                // `Some(empty)` means a required label exists on no node.
                Some(sets) if sets.len() < self.target_labels.len() => false,
                Some(sets) => sets
                    .iter()
                    .all(|s| s.contains(&target)),
            };
            if !label_ok {
                return false;
            }
            // The cyclic close is answered by `CoCursor` at the walk below,
            // not here: it reads the candidates in the order the sorted list
            // produces them, which is what lets it advance a cursor instead of
            // binary-searching per candidate (#1082). `keeps` is called from
            // the unsorted walks too, where no cursor is possible.
            if !target_props.is_empty() {
                let props_ok = match store.get_node(target) {
                    Some(node) => target_props
                        .iter()
                        .all(|(k, v)| PropertyValue::matches_stored(store.node_property(node.id, k).as_ref(), v)),
                    None => false,
                };
                if !props_ok {
                    return false;
                }
            }
            // Read and compared exactly as the filter does -- `resolve_property`
            // is what `read_property` returns for a node -- so a row is dropped
            // here only when the filter would drop it too.
            for (c, bound, column) in &comparisons {
                // What `resolve_property` returns for a node: the column value,
                // else the row's (`GraphStore::node_property`), else null.
                let own = match column {
                    Some(id) => {
                        let v = store.node_columns.get_by_id(*id, target.as_u64() as usize);
                        if v.is_null() {
                            store
                                .get_node(target)
                                .and_then(|n| n.get_property(&c.property).cloned())
                                .unwrap_or(PropertyValue::Null)
                        } else {
                            v
                        }
                    }
                    None => Value::NodeRef(target).resolve_property(&c.property, store),
                };
                // Two integers -- every LDBC id -- compare directly; anything
                // else goes through `eval_binary_op` exactly as before.
                if let (PropertyValue::Integer(o), Value::Property(PropertyValue::Integer(b))) =
                    (&own, bound)
                {
                    let (l, r) = if c.target_on_left { (*o, *b) } else { (*b, *o) };
                    let holds = match c.op {
                        BinaryOp::Lt => Some(l < r),
                        BinaryOp::Le => Some(l <= r),
                        BinaryOp::Gt => Some(l > r),
                        BinaryOp::Ge => Some(l >= r),
                        BinaryOp::Eq => Some(l == r),
                        BinaryOp::Ne => Some(l != r),
                        _ => None,
                    };
                    match holds {
                        Some(false) => return false,
                        Some(true) => continue,
                        None => {}
                    }
                }
                let own = Value::Property(own);
                let (l, r) = if c.target_on_left {
                    (own, bound.clone())
                } else {
                    (bound.clone(), own)
                };
                if matches!(
                    eval_binary_op(&c.op, l, r),
                    Ok(Value::Null
                        | Value::Property(PropertyValue::Null | PropertyValue::Boolean(false)))
                ) {
                    return false;
                }
            }
            true
        };

        // One cursor per record, shared by both lists an undirected walk reads.
        // `None` when there is no close to test, which is every non-cyclic
        // expand and any walk the type index declined.
        let mut co = (!co_lists.is_empty()).then(|| CoCursor::new(&co_lists));
        // The closing edges between a candidate and the closing node, for a
        // fused close. From the closing node's sorted lists when the type index
        // is up -- the run for the candidate is two binary searches, and the
        // candidate has already been proved to be in it -- and from the
        // candidate's own adjacency otherwise, which is what the closing expand
        // this replaces walked.
        //
        // Not the edge this expand is taking, and not one the clause already
        // walked (#684): the closing hop is a segment of the pattern like any
        // other and relationship isomorphism applies to it. A self-loop on the
        // closing node sits in both of its lists and is taken once (#640).
        let fused = self.fused_close.is_some();
        // `close_via_index` is resolved with `co_lists` above.
        let closing_edges = |target: NodeId, eid: crate::graph::EdgeId, out: &mut Vec<crate::graph::EdgeId>| {
            out.clear();
            let Some(c) = co_node else { return };
            if subgraph.as_ref().is_some_and(|s| !s.contains_node(store, c)) {
                return;
            }
            if close_via_index {
                for list in &co_lists {
                    for &(_, e2) in pinned_run(list, target) {
                        if e2 != eid
                            && !used_edges.contains(&e2)
                            && !out.contains(&e2)
                            && subgraph.as_ref().is_none_or(|s| s.contains_edge_to(store, e2, c))
                        {
                            out.push(e2);
                        }
                    }
                }
            } else {
                let mut keep = |e2: crate::graph::EdgeId| {
                    if e2 != eid
                        && !used_edges.contains(&e2)
                        && !out.contains(&e2)
                        && subgraph.as_ref().is_none_or(|s| s.contains_edge_to(store, e2, c))
                    {
                        out.push(e2);
                    }
                };
                if !matches!(close_dir, Direction::Incoming) {
                    store.for_each_outgoing_neighbor(target, type_filter, |t, e2| {
                        if t == c {
                            keep(e2);
                        }
                    });
                }
                if !matches!(close_dir, Direction::Outgoing) {
                    store.for_each_incoming_neighbor(target, type_filter, |s, e2| {
                        if s == c {
                            keep(e2);
                        }
                    });
                }
            }
        };
        let mut close_buf: Vec<crate::graph::EdgeId> = Vec::new();
        // Emit one entry per closing edge when fused, else the entry itself.
        macro_rules! emit {
            ($eid:expr, $src:expr, $tgt:expr, $cand:expr) => {
                if fused {
                    closing_edges($cand, $eid, &mut close_buf);
                    for &e2 in &close_buf {
                        collected.push(($eid, $src, $tgt));
                        closes.push(e2);
                    }
                } else {
                    collected.push(($eid, $src, $tgt));
                }
            };
        }
        // A pinned far end turns the walk into a lookup: the sorted list is cut
        // to that target's run before it is read, so a closing hop costs two
        // binary searches instead of the node's degree.
        macro_rules! walk_list {
            ($list:expr) => {
                match pinned_target {
                    Some(p) => pinned_run($list, p),
                    None => $list,
                }
            };
        }
        macro_rules! closes {
            ($target:expr) => {
                match co.as_mut() {
                    Some(c) => c.contains($target),
                    None => true,
                }
            };
        }

        match self.direction {
            Direction::Outgoing => {
                if typed.is_some() {
                    for &(target, eid) in walk_list!(out_of(&typed, node_id)) {
                        if closes!(target) && keeps(target, eid) {
                            emit!(eid, node_id, target, target);
                        }
                    }
                } else {
                    store.for_each_outgoing_neighbor(node_id, type_filter, |target, eid| {
                        if keeps(target, eid) {
                            emit!(eid, node_id, target, target);
                        }
                    });
                }
            }
            Direction::Incoming => {
                if typed.is_some() {
                    for &(source, eid) in walk_list!(in_of(&typed, node_id)) {
                        if closes!(source) && keeps(source, eid) {
                            emit!(eid, source, node_id, source);
                        }
                    }
                } else {
                    store.for_each_incoming_neighbor(node_id, type_filter, |source, eid| {
                        if keeps(source, eid) {
                            emit!(eid, source, node_id, source);
                        }
                    });
                }
            }
            Direction::Both if typed.is_some() => {
                for &(target, eid) in walk_list!(out_of(&typed, node_id)) {
                    if closes!(target) && keeps(target, eid) {
                        emit!(eid, node_id, target, target);
                    }
                }
                // A second sorted list, so the cursors start over.
                if let Some(c) = co.as_mut() {
                    c.restart();
                }
                for &(source, eid) in walk_list!(in_of(&typed, node_id)) {
                    // Same self-loop rule as the walk below: an edge incident
                    // to its own node appears in both indexes and must be
                    // taken once (#640).
                    if source == node_id {
                        continue;
                    }
                    if closes!(source) && keeps(source, eid) {
                        emit!(eid, source, node_id, source);
                    }
                }
            }
            Direction::Both => {
                store.for_each_outgoing_neighbor(node_id, type_filter, |target, eid| {
                    if keeps(target, eid) {
                        emit!(eid, node_id, target, target);
                    }
                });
                store.for_each_incoming_neighbor(node_id, type_filter, |source, eid| {
                    // A self-relationship is incident to its node twice -- once
                    // outgoing, once incoming -- and the walk above has already
                    // taken it. Undirected matching traverses each
                    // relationship once, so `MATCH ()--()` over a single
                    // `(a)-[:LOOP]->(a)` is one match and not two (#640).
                    if source == node_id {
                        return;
                    }
                    if keeps(source, eid) {
                        emit!(eid, source, node_id, source);
                    }
                });
            }
        }

        // No `retain` here any more: the labels were applied during the walk
        // above, so a non-matching edge was never pushed. The retain also
        // compacted the vector, and its `Direction::Both` arm ran
        // `store.get_node(node_id)` per edge purely to recover a value it
        // already had (#592).
        self.current_edges = collected;
        self.current_close_edges = closes;

        self.edge_index = 0;
        Ok(())
    }
}

impl PhysicalOperator for ExpandOperator {
    fn live_read(&self) -> Option<LiveRead<'_>> {
        let compared = self.target_comparisons.iter().map(|c| c.property.as_str());
        Some(LiveRead::Edges {
            types: &self.edge_types,
            labels: &self.target_labels,
            properties: self.target_props.iter().map(|(k, _)| k.as_str()).chain(compared).collect(),
        })
    }

    fn restrict_to_subgraph(&mut self, scope: &SubgraphScopeRef) -> bool {
        scoped_edge_types(&mut self.edge_types, scope);
        self.type_ids = None;
        self.subgraph = Some(std::sync::Arc::clone(scope));
        true
    }

    fn estimate_rows(&self, store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        let input = children.first().copied().flatten()?;
        let nodes = store.node_count().max(1) as f64;
        let edges = if self.edge_types.is_empty() {
            store.edge_count()
        } else {
            self.edge_types
                .iter()
                .map(|t| store.edge_type_count(&EdgeType::new(t.as_str())))
                .sum()
        } as f64;
        // Average edges per node, both ends of each edge for an undirected hop.
        let mut fanout = edges / nodes;
        if matches!(self.direction, Direction::Both) {
            fanout *= 2.0;
        }
        if let Some(smallest) = self
            .target_labels
            .iter()
            .map(|l| store.label_node_count(l))
            .min()
        {
            fanout *= smallest as f64 / nodes;
        }
        fanout *= EQUALITY_SELECTIVITY.powi(self.target_props.len() as i32);
        for c in &self.target_comparisons {
            fanout *= comparison_selectivity(&c.op);
        }
        let rows = input * fanout;
        // An optional expand keeps every input row.
        Some(if self.optional_null_vars.is_some() {
            rows.max(input)
        } else {
            rows
        })
    }

    // A write beneath this operator refused with "requires mutable store
    // access", because the default `next_mut` delegates to `next` and `next`
    // reads its input read-only. Shared body rather than a second, mutable copy
    // of this operator's own logic -- see `drain_input_for_write` (#870).
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        drain_input_for_write(&mut self.input, store, tenant_id)?;
        self.next(store)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        loop {
            // If we have edges from current record, return them
            if self.edge_index < self.current_edges.len() {
                let (edge_id, src, tgt) = self.current_edges[self.edge_index];
                let close = self.current_close_edges.get(self.edge_index).copied();
                self.edge_index += 1;

                // `&Record` out of `self`, and `expanded_record` also borrows
                // `self` -- both immutable, so no clone of the source row.
                let base = self.current_record.as_ref().unwrap();
                let new_record = self.expanded_record(base, edge_id, src, tgt, close, store);

                self.emitted_for_current = true;
                return Ok(Some(new_record));
            }

            // An OPTIONAL MATCH source row that matched nothing still emits,
            // once, with the variables this clause introduces set to null.
            if let Some(row) = self.take_unmatched_optional_row() {
                return Ok(Some(row));
            }

            // Need new input record
            if let Some(record) = self.input.next(store)? {
                self.current_record = Some(record.clone());
                self.emitted_for_current = false;
                self.load_edges(&record, store)?;
            } else {
                return Ok(None);
            }
        }
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        let mut expanded_records = Vec::with_capacity(batch_size);

        while expanded_records.len() < batch_size {
            // If we have edges from current record, process them
            if self.edge_index < self.current_edges.len() {
                let take = (batch_size - expanded_records.len()).min(self.current_edges.len() - self.edge_index);

                for i in 0..take {
                    let (edge_id, src, tgt) = self.current_edges[self.edge_index + i];
                    let close = self.current_close_edges.get(self.edge_index + i).copied();
                    // Same one implementation the row-at-a-time path uses. The
                    // isomorphism bookkeeping and the path-variable handling
                    // used to be written out again here, and the comments said
                    // why that was dangerous rather than removing the danger.
                    let base = self.current_record.as_ref().unwrap();
                    expanded_records.push(
                        self.expanded_record(base, edge_id, src, tgt, close, store));
                }
                self.edge_index += take;
                self.emitted_for_current = true;
            } else {
                // Same rule as the single-row path: an OPTIONAL MATCH source
                // row that matched nothing still emits once. Missing it here
                // would make the answer depend on whether the plan happened to
                // run batched, which is the shape of #684.
                if let Some(row) = self.take_unmatched_optional_row() {
                    expanded_records.push(row);
                    continue;
                }
                // Need new input record
                if let Some(record) = self.input.next(store)? {
                    self.current_record = Some(record.clone());
                    self.emitted_for_current = false;
                    self.load_edges(&record, store)?;
                } else {
                    break;
                }
            }
        }

        if expanded_records.is_empty() {
            Ok(None)
        } else {
            Ok(Some(RecordBatch {
                records: expanded_records,
                columns: Vec::new(), // Columns determined by output variables
                plan_hash: None,
            }))
        }
    }

    fn reset(&mut self) {
        self.input.reset();
        self.current_record = None;
        self.current_edges.clear();
        self.current_close_edges.clear();
        self.edge_index = 0;
        // Without this, a re-run would think the first source record had
        // already emitted and would swallow its null row (#726).
        self.emitted_for_current = false;
    }

    fn describe(&self) -> OperatorDescription {
        let dir_str = match self.direction {
            Direction::Outgoing => format!("({})-[:{}]->({})", self.source_var, if self.edge_types.is_empty() { "*".to_string() } else { self.edge_types.join("|") }, self.target_var),
            Direction::Incoming => format!("({})<-[:{}]-({})", self.source_var, if self.edge_types.is_empty() { "*".to_string() } else { self.edge_types.join("|") }, self.target_var),
            Direction::Both => format!("({})--[:{}]--({})", self.source_var, if self.edge_types.is_empty() { "*".to_string() } else { self.edge_types.join("|") }, self.target_var),
        };
        if let (Some(fused), Some(close_var)) = (&self.fused_close, &self.co_neighbour_var) {
            // Two sorted adjacency lists walked with forward-only cursors is
            // the two-way case of a leapfrog trie join: the name says what the
            // operator computes, the details say over which lists.
            let types = if self.edge_types.is_empty() { "*".to_string() } else { self.edge_types.join("|") };
            let own = match self.direction {
                Direction::Outgoing => format!("N_out({})", self.source_var),
                Direction::Incoming => format!("N_in({})", self.source_var),
                Direction::Both => format!("N_both({})", self.source_var),
            };
            // The close runs target -> close_var, so an outgoing close is a
            // membership of close_var's *incoming* list.
            let close = match self.co_neighbour_dir {
                Direction::Outgoing => format!("N_in({close_var})"),
                Direction::Incoming => format!("N_out({close_var})"),
                Direction::Both => format!("N_both({close_var})"),
            };
            let edges = match (&self.edge_var, &fused.edge_var) {
                (None, None) => String::new(),
                (a, b) => format!(
                    " binds {}",
                    [a, b].iter().filter_map(|v| v.as_ref().map(|v| v.to_string())).collect::<Vec<_>>().join(", ")
                ),
            };
            return OperatorDescription {
                name: "TrieJoin".to_string(),
                details: format!("{} ∈ {own}[:{types}] ∩ {close}[:{types}]{edges}", self.target_var),
                children: vec![self.input.describe()],
            };
        }
        OperatorDescription {
            name: "Expand".to_string(),
            details: dir_str,
            children: vec![self.input.describe()],
        }
    }
}

/// Variable-length expand operator: `(a)-[:R*min..max]-(b)`.
///
/// For each input record it performs a breadth-first traversal from the source
/// node along the given direction/edge-types and emits one output record per
/// **distinct** target node reachable in `[min, max]` hops (BFS guarantees the
/// shortest depth is seen first, so each target is emitted once). This is the
/// node-reachability semantics relied on by traversal/failure-propagation
/// queries; enumerating every distinct path is the job of `shortestPath` /
/// `allShortestPaths` instead.
///
/// `target_labels` restrict only the *emitted* endpoint (intermediate nodes are
/// unrestricted, matching Cypher). An optional `path_variable` is materialized
/// with the BFS route (shortest path source→target).
pub struct VarLengthExpandOperator {
    /// GQL path restrictor. `Trail` is the default and is what this operator has
    /// always enforced, so an unannotated pattern is unchanged (#1141).
    pub(super) restrictor: crate::query::ast::PathRestrictor,
    /// Whether the query named the restrictor. See `with_restrictor_explicit`.
    pub(super) restrictor_explicit: bool,
    pub(super) input: OperatorBox,
    pub(super) source_var: String,
    pub(super) target_var: std::sync::Arc<str>,
    pub(super) edge_types: Vec<String>,
    pub(super) target_labels: Vec<Label>,
    pub(super) direction: Direction,
    pub(super) min_hops: usize,
    pub(super) max_hops: usize,
    pub(super) path_variable: Option<std::sync::Arc<str>>,
    /// The pattern's own name for the relationships traversed, bound to a
    /// list of them (#652).
    pub(super) rel_variable: Option<std::sync::Arc<str>>,
    /// This segment is being walked against the direction it was written in.
    ///
    /// The planner may anchor a variable-length segment at whichever end is
    /// more selective and walk back along it -- `(a)-[:R*1..2]->(b)` read from
    /// `b` is `(b)<-[:R*1..2]-(a)`, and the pairs are identical. The *order* of
    /// what it collects is not: the walk produces relationships starting from
    /// the anchor, and `r` must list them in the pattern's direction.
    ///
    /// `MATCH (a)-[r:REL*2..2]->(b:End) RETURN r` anchored on `b:End` and
    /// answered `[{num: 2}, {num: 1}]` where the graph reads 1 then 2 (#933).
    /// Two right relationships in the wrong order, from a query that reported
    /// success.
    pub(super) reversed_walk: bool,
    /// Inline property constraints on the relationship, e.g.
    /// `-[:R* {year: 1988}]->`.
    ///
    /// Applies to **every** hop, not just the first or last: `-[:R* {k: v}]->`
    /// means every relationship on the path has `k = v`. So it is enforced
    /// inside the walk rather than as a filter above this operator -- a filter
    /// above cannot see the intermediate hops at all.
    ///
    /// The planner had nowhere to put these and dropped them, so
    /// `MATCH (a)-[:WORKED_WITH* {year: 1988}]->(b)` returned every path in
    /// the graph (#934). A filter that silently does not filter, failing
    /// *open*.
    ///
    /// Pruning, not cost: a hop that fails the predicate ends that branch.
    pub(super) edge_properties: std::collections::HashMap<String, PropertyValue>,
    /// Output records buffered for the current input record.
    pub(super) pending: std::collections::VecDeque<Record>,
    /// `(end node, path length)` for each entry of `pending`, in lockstep.
    ///
    /// The GQL selectors partition on the endpoint pair and then choose by length,
    /// so applying one needs both facts and a `Record` carries neither reliably —
    /// the path variable is bound only when the pattern names it. Recorded at the
    /// single sink every walk goes through, so the two cannot fall out of step
    /// (#1141).
    pub(super) pending_ends: std::collections::VecDeque<(NodeId, usize)>,
    /// GQL path selector, applied once the expansion for one input record is
    /// complete. `All` is the default and skips the pass entirely.
    pub(super) selector: crate::query::ast::PathSelector,
    /// `edge_types` resolved to interned ids, cached after the first use.
    ///
    /// Resolving is a hash lookup per type against the store, and the answer
    /// cannot change during a query. Empty vec inside the `Some` means "no
    /// filter"; a requested type the graph has never seen simply contributes
    /// no id, so it matches nothing -- which is correct.
    pub(super) type_ids: Option<Vec<u16>>,
    /// The target is pinned to exactly this node.
    ///
    /// Set when the planner can resolve the far endpoint to a single node at
    /// plan time — `MATCH (p:Person {id: 42})-[:KNOWS*1..2]-(friend)` read from
    /// the `friend` side. The question is then not "what is reachable from each
    /// friend" but "is *this one node* reachable from each friend", and those
    /// have very different costs.
    pub(super) pinned_target: Option<NodeId>,
    /// The node this row already binds the target variable to, if it does
    /// (#1237). Set per input record by `expand_from_inner`.
    ///
    /// A pattern that names its target twice -- `(x)-[*]->(x)`, or a target an
    /// earlier clause bound -- asks for walks that *end* there. The walk used
    /// to rebind the variable to wherever each path stopped, so the second
    /// `(x)` constrained nothing: `MATCH (x:N)-[:T*]->(x)` counted every `:T`
    /// path of a graph with no `:T` cycle.
    pub(super) bound_end: Option<NodeId>,
    /// Nodes from which `pinned_target` is reachable within the hop bounds,
    /// computed once on first use.
    ///
    /// One BFS outward from the pinned node, reversed, answers the question for
    /// every input row. Without it each row runs its own BFS: LDBC IC6 feeds
    /// thousands of candidate friends into this operator and each one expanded
    /// its own two-hop neighbourhood to discover whether one specific person
    /// was in it. At SF10 that is the difference between finishing and hitting
    /// the query timeout.
    pub(super) target_reach: Option<std::collections::HashSet<NodeId>>,
    /// Enumerate trails even when `min_hops < 2`, because the query can see
    /// how many times a node is reached.
    ///
    /// The BFS marks a node visited at the depth it is first reached, so
    /// `(a)-[:R*1..2]-(x)` over a triangle answers `b, c` where openCypher
    /// answers `b, b, c, c` — `b` is reached directly and again via `c`. That
    /// is a wrong answer, and the only correct walk is to enumerate trails.
    ///
    /// It is not the default because enumeration is not affordable where
    /// nothing can observe the difference: LDBC IC1's `KNOWS*1..3` reaches
    /// ~4,900 nodes and every LDBC var-length query dedups its result. The
    /// planner sets this when the multiplicity is observable and leaves the
    /// BFS in place when a `DISTINCT` absorbs it (#710).
    pub(super) enumerate_trails: bool,
    /// Enforce relationship isomorphism across the clause, not just within
    /// this segment.
    ///
    /// The BFS already cannot repeat an edge *inside* one walk — a node-visited
    /// set makes every emitted path simple — but it never knew what the rest of
    /// the clause had walked. `MATCH (a)-[:R]-(y)-[:R*1..1]-(z)` over a single
    /// edge therefore answered one row where openCypher answers none: the
    /// segment took the same edge back (#710).
    ///
    /// `ExpandOperator` has carried this since #684; the var-length operator is
    /// the path that did not inherit it.
    pub(super) track_edges: bool,
    /// Marks the first expand of a MATCH clause, which starts with a clean
    /// history rather than inheriting one from an earlier clause.
    pub(super) starts_clause: bool,
    /// Inline property constraints on the *target* node pattern, applied before
    /// a record is built rather than by a `Filter` above.
    ///
    /// `emit_ok` has always pruned on target labels. It never pruned on target
    /// properties, so `(p)-[:KNOWS*1..3]-(f:Person {firstName: "..."})` walked
    /// the neighbourhood and built a record for every node in it, for a filter
    /// above to discard all but a handful. On LDBC IC1 that is 9,118 records to
    /// keep 2, and emission is where the operator's time goes: walking the same
    /// neighbourhood while emitting nothing costs 1.48 ms against 17.55 ms to
    /// walk and emit, so **92% of this operator is building records** (#1063,
    /// `examples/varlen_emit_cost.rs`).
    ///
    /// `ExpandOperator` has done this since #656; this is the path that did not
    /// inherit it — the third time that has been the finding in this file.
    pub(super) target_props: Vec<(String, PropertyValue)>,
    /// The exact set of nodes the target may be, resolved once at plan time.
    ///
    /// Preferred over `target_props`, which costs a `get_node` and a property
    /// compare per emitted candidate; membership is a hash lookup. Same
    /// resolution the plain expand uses (#665).
    pub(super) target_ids: Option<std::sync::Arc<std::collections::HashSet<NodeId>>>,
    /// The per-type index each direction reads instead of the adjacency, with
    /// the store epoch it was taken at. See `type_index`.
    pub(super) out_index: std::cell::RefCell<Option<(u64, Option<std::sync::Arc<crate::graph::TypeAdjacency>>)>>,
    pub(super) in_index: std::cell::RefCell<Option<(u64, Option<std::sync::Arc<crate::graph::TypeAdjacency>>)>>,
    /// Neighbour walks so far, against `TYPE_INDEX_AFTER_WALKS`.
    pub(super) type_walks: std::cell::Cell<usize>,
    /// The named subgraph this walk is confined to (#337).
    pub(super) subgraph: Option<SubgraphScopeRef>,
    /// Emit one factorized `Record` per endpoint carrying `multiplicity` (#2596).
    pub(super) factorized_multiplicity: bool,
    /// True when the last `expand_from_inner` call already applied `self.selector`.
    pub(super) gpml_preselected: bool,
    /// `expand_trails` saw the implicit path mode change the answer (#1149).
    /// A flag rather than an `emit` there, because notifications are kept per
    /// thread and the walk may be on a rayon worker.
    pub(super) mode_mattered: bool,
    /// Walking several sources at once (HW-13, #1690). See `expand_morsel`.
    pub(super) morsels: SourceMorsels,
}

impl VarLengthExpandOperator {
    /// Create a new variable-length expand operator. `max_hops == usize::MAX`
    /// means unbounded (BFS still terminates via the visited set).
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        input: OperatorBox,
        source_var: String,
        target_var: String,
        edge_types: Vec<String>,
        direction: Direction,
        min_hops: usize,
        max_hops: usize,
    ) -> Self {
        Self {
            input,
            source_var,
            target_var: target_var.into(),
            edge_types,
            target_labels: Vec::new(),
            direction,
            min_hops,
            restrictor: crate::query::ast::PathRestrictor::default(),
            restrictor_explicit: false,
            max_hops,
            path_variable: None,
            rel_variable: None,
            reversed_walk: false,
            edge_properties: std::collections::HashMap::new(),
            pending: std::collections::VecDeque::new(),
            pending_ends: std::collections::VecDeque::new(),
            selector: crate::query::ast::PathSelector::default(),
            type_ids: None,
            pinned_target: None,
            bound_end: None,
            target_reach: None,
            enumerate_trails: false,
            target_props: Vec::new(),
            target_ids: None,
            track_edges: false,
            starts_clause: false,
            out_index: std::cell::RefCell::new(None),
            in_index: std::cell::RefCell::new(None),
            type_walks: std::cell::Cell::new(0),
            subgraph: None,
            factorized_multiplicity: false,
            gpml_preselected: false,
            mode_mattered: false,
            morsels: SourceMorsels::default(),
        }
    }

    /// A copy of this operator's settings with no input, for one rayon worker
    /// to walk sources with. The walk itself is then the same code on every
    /// thread. The type index is lent per morsel, by `expand_morsel`.
    fn worker(&self) -> Self {
        Self {
            input: Box::new(NoInput),
            source_var: self.source_var.clone(),
            target_var: self.target_var.clone(),
            edge_types: self.edge_types.clone(),
            target_labels: self.target_labels.clone(),
            direction: self.direction.clone(),
            min_hops: self.min_hops,
            max_hops: self.max_hops,
            restrictor: self.restrictor,
            restrictor_explicit: self.restrictor_explicit,
            path_variable: self.path_variable.clone(),
            rel_variable: self.rel_variable.clone(),
            reversed_walk: self.reversed_walk,
            edge_properties: self.edge_properties.clone(),
            pending: std::collections::VecDeque::new(),
            pending_ends: std::collections::VecDeque::new(),
            selector: self.selector,
            type_ids: self.type_ids.clone(),
            pinned_target: None,
            bound_end: None,
            target_reach: None,
            enumerate_trails: self.enumerate_trails,
            target_props: self.target_props.clone(),
            target_ids: self.target_ids.clone(),
            track_edges: self.track_edges,
            starts_clause: self.starts_clause,
            out_index: std::cell::RefCell::new(None),
            in_index: std::cell::RefCell::new(None),
            type_walks: std::cell::Cell::new(0),
            subgraph: self.subgraph.clone(),
            // A plan-time setting, so a worker must inherit it: a morsel walked
            // without it emits unweighted records (#2596).
            factorized_multiplicity: self.factorized_multiplicity,
            // Scratch, reset per `expand_from_inner` call like `mode_mattered`.
            gpml_preselected: false,
            mode_mattered: false,
            morsels: SourceMorsels::default(),
        }
    }

    /// Walk the next `size` input rows across the rayon pool (HW-13, #1690).
    ///
    /// One walk is a chain of dependent reads and splits badly; a query with
    /// many sources has as many independent walks. Each worker takes a run of
    /// consecutive sources, and the runs are queued in input order, so the rows
    /// come out exactly as the serial loop produces them.
    ///
    /// What a worker could not finish stays in its run: `todo` when the morsel
    /// reached `MORSEL_MAX_ROWS`, `error` when a walk failed. `next` takes them
    /// up in place, after the rows that come before them.
    fn expand_morsel(&mut self, size: usize, store: &GraphStore) {
        let mut sources = Vec::with_capacity(size);
        let mut input_error = None;
        while sources.len() < size {
            match self.input.next(store) {
                Ok(Some(record)) => sources.push(record),
                Ok(None) => break,
                Err(e) => {
                    input_error = Some(e);
                    break;
                }
            }
        }
        if !sources.is_empty() {
            self.ensure_type_ids(store);
            let type_ids = self.type_ids.clone();
            let indexes = self.level_indexes(type_ids.as_deref(), sources.len(), store);
            let epoch = store.epoch();

            let chunk = sources
                .len()
                .div_ceil(rayon::current_num_threads() * 4)
                .max(self.morsels.least_run())
                .max(1);
            let mut runs: Vec<std::collections::VecDeque<Record>> = Vec::new();
            let mut left = sources.into_iter();
            loop {
                let run: std::collections::VecDeque<Record> = left.by_ref().take(chunk).collect();
                if run.is_empty() {
                    break;
                }
                runs.push(run);
            }
            while self.morsels.workers.len() < runs.len() {
                let worker = self.worker();
                self.morsels.workers.push(worker);
            }

            let buffered = std::sync::atomic::AtomicUsize::new(0);
            let done: Vec<SourceRun> = self.morsels.workers[..runs.len()]
                .par_iter_mut()
                .zip(runs)
                .map(|(worker, mut todo)| {
                    worker.type_ids = type_ids.clone();
                    *worker.out_index.borrow_mut() = Some((epoch, indexes.0.clone()));
                    *worker.in_index.borrow_mut() = Some((epoch, indexes.1.clone()));
                    let (mut rows, mut error) = (std::collections::VecDeque::new(), None);
                    // Every worker is busy already, so a wide level inside one
                    // walk is not split again.
                    with_varlen_parallel_frontier(None, || {
                        while buffered.load(std::sync::atomic::Ordering::Relaxed) < MORSEL_MAX_ROWS {
                            let Some(record) = todo.pop_front() else { break };
                            let walked = worker.expand_from(&record, store);
                            buffered.fetch_add(worker.pending.len(), std::sync::atomic::Ordering::Relaxed);
                            rows.append(&mut worker.pending);
                            worker.pending_ends.clear();
                            if let Err(e) = walked {
                                error = Some(e);
                                todo.clear();
                                break;
                            }
                        }
                    });
                    let mode_mattered = std::mem::take(&mut worker.mode_mattered);
                    SourceRun { rows, todo, error, mode_mattered }
                })
                .collect();
            self.morsels.ready.extend(done);
            VARLEN_SOURCE_MORSELS.with(|c| c.set(c.get() + 1));
        }
        if let Some(e) = input_error {
            self.morsels.ready.push_back(SourceRun { error: Some(e), ..SourceRun::default() });
        }
    }

    /// How many sources to walk together next, or `None` to walk one here.
    fn morsel_size(&self) -> Option<usize> {
        // A pinned target is one shared reachability set and a lookup per row.
        if self.morsels.writes_beneath || self.pinned_target.is_some() {
            return None;
        }
        match varlen_sources() {
            VarlenSources::Serial => None,
            VarlenSources::Every(n) => Some(n.max(1)),
            VarlenSources::Auto if rayon::current_num_threads() < 2 => None,
            VarlenSources::Auto => self.morsels.size(),
        }
    }

    /// `expand_from` on this thread, reporting what a worker's run reports.
    fn expand_here(&mut self, record: &Record, store: &GraphStore) -> ExecutionResult<()> {
        let result = self.expand_from(record, store);
        if std::mem::take(&mut self.mode_mattered) {
            notify_mode_mattered();
        }
        result
    }

    /// Set target node labels to filter the emitted endpoint.
    pub fn with_target_labels(mut self, labels: Vec<Label>) -> Self {
        self.target_labels = labels;
        self
    }

    /// Set path variable for named-path materialization.
    pub fn with_path_variable(mut self, var: String) -> Self {
        self.path_variable = Some(var.into());
        self
    }

    /// Bind the pattern's relationship variable to the relationships traversed.
    ///
    /// `MATCH (a)-[r:T*]->(b)` makes `r` a **list of relationships**, one per
    /// hop. The variable was simply dropped, so the query failed with
    /// "Variable not found: r" -- the traversal was right and its own name for
    /// what it traversed did not exist (#652).
    /// Mark this segment as walked against its written direction, so a bound
    /// path or relationship list is emitted in the pattern's order rather than
    /// the walk's. See [`Self::reversed_walk`].
    pub fn with_reversed_walk(mut self) -> Self {
        self.reversed_walk = true;
        self
    }

    /// Constrain every relationship on the path by these properties. See
    /// [`Self::edge_properties`].
    pub fn with_edge_properties(
        mut self,
        props: std::collections::HashMap<String, PropertyValue>,
    ) -> Self {
        self.edge_properties = props;
        self
    }

    /// Does this edge satisfy the segment's inline property constraints?
    fn edge_props_ok(&self, eid: crate::graph::EdgeId, store: &GraphStore) -> bool {
        // Inside a named subgraph every hop is checked against the view
        // (#337). The far end is checked by the walk's visit wrapper, which
        // knows it; here the edge's own endpoints are read.
        if let Some(scope) = &self.subgraph {
            if !scope.contains_edge(store, eid) {
                return false;
            }
        }
        if self.edge_properties.is_empty() {
            return true;
        }
        self.edge_properties
            .iter()
            .all(|(k, v)| PropertyValue::matches_stored(store.edge_property(eid, k).as_ref(), v))
    }

    /// Is this segment's relationship variable already bound to a list?
    ///
    /// Only a *list* counts. A relationship variable bound to a single
    /// relationship is a different question -- and an error the validator
    /// still rejects -- so this must not fire on one.
    fn walk_is_bound(&self, record: &Record) -> bool {
        let Some(rv) = self.rel_variable.as_ref() else { return false };
        matches!(
            record.get(rv),
            Some(Value::List(_)) | Some(Value::Property(PropertyValue::Array(_)))
        )
    }

    /// Verify the one path `rs` names, and emit it if it is legal.
    ///
    /// Everything the search would enforce is enforced here too, because a
    /// pattern does not stop meaning what it says when its walk is handed to
    /// it: the length bounds, the type filter, the inline property filter,
    /// relationship isomorphism, and the direction each edge is traversed in.
    /// Leaving any of them out would make the bound form quietly more
    /// permissive than the searched form -- the same query, two answers.
    fn walk_bound_list(&mut self, record: &Record, store: &GraphStore) -> ExecutionResult<()> {
        let Some(rv) = self.rel_variable.clone() else { return Ok(()) };
        let source_val = record
            .get(&self.source_var)
            .ok_or_else(|| ExecutionError::VariableNotFound(self.source_var.clone()))?;
        if matches!(source_val, Value::Null)
            || matches!(source_val.as_property(), Some(PropertyValue::Null))
        {
            return Ok(());
        }
        let source_id = source_val.node_id().ok_or_else(|| {
            ExecutionError::TypeError(format!("{} is not a node", self.source_var))
        })?;

        let ids: Vec<crate::graph::EdgeId> = match record.get(&rv) {
            Some(Value::List(items)) => items.iter().filter_map(|v| v.edge_id()).collect(),
            // A list that reached here as a property array cannot hold an
            // entity (see `Value` vs `PropertyValue`), so it can never name a
            // relationship. An empty walk is the honest reading.
            Some(Value::Property(PropertyValue::Array(_))) => Vec::new(),
            _ => return Ok(()),
        };
        // A non-relationship somewhere in the list means the list is not a
        // walk. Matching nothing is right; matching the prefix that happened
        // to be relationships is not.
        let named = match record.get(&rv) {
            Some(Value::List(items)) => items.len(),
            _ => 0,
        };
        if ids.len() != named || ids.len() < self.min_hops || ids.len() > self.max_hops {
            return Ok(());
        }

        self.ensure_type_ids(store);
        let mut at = source_id;
        let mut nodes = vec![at];
        let mut seen: Vec<crate::graph::EdgeId> = Vec::with_capacity(ids.len());
        for eid in &ids {
            // Relationship isomorphism inside the list itself: a walk that
            // reuses an edge is not a walk, whether a BFS built it or a WITH
            // did.
            if seen.contains(eid) {
                return Ok(());
            }
            // Endpoints and type only. `get_edge` copied the property map too,
            // for every relationship of every bound list (#1190).
            let (Some((edge_source, edge_target)), Some(edge_type)) =
                (store.get_edge_endpoints(*eid), store.get_edge_type(*eid))
            else {
                return Ok(());
            };
            if !self.edge_types.is_empty()
                && !self.edge_types.iter().any(|t| t.as_str() == edge_type.as_str())
            {
                return Ok(());
            }
            if !self.edge_props_ok(*eid, store) {
                return Ok(());
            }
            // Where this edge lands, given where we stand and which way the
            // pattern lets us cross it. `Both` may be crossed either way; the
            // directed forms may not, and an edge that does not touch `at` at
            // all fails whichever direction is written.
            let next = match self.direction {
                Direction::Outgoing if edge_source == at => edge_target,
                Direction::Incoming if edge_target == at => edge_source,
                Direction::Both if edge_source == at => edge_target,
                Direction::Both if edge_target == at => edge_source,
                _ => return Ok(()),
            };
            seen.push(*eid);
            at = next;
            nodes.push(at);
        }

        // An edge this clause already walked is not available to this segment
        // (#710), exactly as in the searched form.
        if self.track_edges && !self.starts_clause {
            let used = record.used_edge_slice();
            if ids.iter().any(|e| used.contains(e)) {
                return Ok(());
            }
        }
        // A bound target must be the node the walk actually reaches.
        if let Some(bound) = record.get(&self.target_var).and_then(|v| v.node_id()) {
            if bound != at {
                return Ok(());
            }
        }
        if let Some(pinned) = self.pinned_target {
            if pinned != at {
                return Ok(());
            }
        }
        if !self.target_labels.is_empty() {
            let ok = store.get_node(at).is_some_and(|n| {
                self.target_labels.iter().all(|l| n.labels.contains(l))
            });
            if !ok {
                return Ok(());
            }
        }
        // `buffer_walk` rebinds `rs` from `edges`, which is the same list it
        // was given -- so the binding survives unchanged, which is what the
        // pattern asks for. `reversed_walk` does not apply: the list is
        // already in the pattern's order.
        let base = record.clone();
        let reversed = std::mem::replace(&mut self.reversed_walk, false);
        self.buffer_walk(&base, at, nodes, ids, store);
        self.reversed_walk = reversed;
        Ok(())
    }

    pub fn with_rel_variable(mut self, var: String) -> Self {
        self.rel_variable = Some(var.into());
        self
    }

    /// The edge-type filter as interned ids, resolved once per query.
    ///
    /// Returns `None` when the pattern named no types at all -- the wildcard.
    /// A pattern that named types none of which exist in the graph returns
    /// `Some(empty)`, which matches nothing. Collapsing those two cases makes
    /// `-[:NO_SUCH_TYPE*1..3]->` follow every edge in the graph; a test does
    /// exactly that, and it failed against the first version of this.
    fn ensure_type_ids(&mut self, store: &GraphStore) {
        if self.edge_types.is_empty() || self.type_ids.is_some() {
            return;
        }
        let ids = self
            .edge_types
            .iter()
            .filter_map(|t| store.edge_type_id(&EdgeType::new(t.as_str())))
            .collect();
        self.type_ids = Some(ids);
    }

    /// Visit each one-hop neighbour of `node` honouring direction and the
    /// edge-type filter, without allocating.
    ///
    /// This used to build a `Vec` of `(EdgeId, NodeId, NodeId, EdgeType)` per
    /// node -- three allocations and an `EdgeType` **string clone per incident
    /// edge** -- and then filter it by comparing those strings. The filter was
    /// therefore paid *after* materialising every incident edge, which on a
    /// real graph is most of the cost: an LDBC `Person` has ~41 `KNOWS` edges
    /// and ~900 others (inbound `HAS_CREATOR` from every post and comment they
    /// wrote, `LIKES`, `HAS_MEMBER`, `HAS_INTEREST`), so `KNOWS*1..3` from one
    /// person enumerated ~9.3M edges to traverse 404K (#520).
    ///
    /// Filtering on the interned type id inside the walk skips a non-matching
    /// edge in a compare rather than a string clone.
    /// Neighbours in an explicitly given direction.
    ///
    /// `for_each_neighbor` uses `self.direction`; the reversed BFS needs the
    /// opposite one, and taking the direction as an argument keeps a second
    /// near-copy of the match out of the file.
    ///
    /// `out_index` / `in_index` are the per-type indexes for the segment's one
    /// type, when there are any: read instead of walking every edge and
    /// type-checking it, as `walk_side` does for the forward walk (#1197).
    #[allow(clippy::too_many_arguments)]
    fn neighbors_in(
        node: NodeId,
        type_ids: Option<&[u16]>,
        direction: &Direction,
        out_index: Option<&crate::graph::TypeAdjacency>,
        in_index: Option<&crate::graph::TypeAdjacency>,
        edge_properties: &std::collections::HashMap<String, PropertyValue>,
        subgraph: Option<&SubgraphScopeRef>,
        store: &GraphStore,
        visit: &mut impl FnMut(NodeId, crate::graph::EdgeId),
    ) {
        // The reachability BFS has to honour the same constraint as the
        // forward walk, or a pinned target is reported reachable by a path the
        // pattern excludes -- and the two would then disagree about the same
        // question depending on which end the planner anchored.
        let mut with_edge = |nb: NodeId, e: crate::graph::EdgeId| {
            if subgraph.is_some_and(|s| !s.contains_edge(store, e)) {
                return;
            }
            if edge_properties.is_empty()
                || edge_properties
                    .iter()
                    .all(|(k, v)| PropertyValue::matches_stored(store.edge_property(e, k).as_ref(), v))
            {
                visit(nb, e)
            }
        };
        let mut side = |outgoing: bool, index: Option<&crate::graph::TypeAdjacency>| match index {
            Some(index) => {
                for &(nb, e) in index.neighbors(node) {
                    with_edge(nb, e);
                }
            }
            None if outgoing => store.for_each_outgoing_neighbor(node, type_ids, &mut with_edge),
            None => store.for_each_incoming_neighbor(node, type_ids, &mut with_edge),
        };
        match direction {
            Direction::Outgoing => side(true, out_index),
            Direction::Incoming => side(false, in_index),
            Direction::Both => {
                side(true, out_index);
                side(false, in_index);
            }
        }
    }

    fn for_each_neighbor(
        &self,
        node: NodeId,
        type_ids: Option<&[u16]>,
        store: &GraphStore,
        mut visit: impl FnMut(NodeId, crate::graph::EdgeId),
    ) {
        // Wrapped here rather than at each call site: every walk in this
        // operator enumerates through this one function, so the constraint
        // cannot be missed by a path that forgot to check it.
        let mut visit = |nb: NodeId, eid: crate::graph::EdgeId| {
            if self.edge_props_ok(eid, store) {
                visit(nb, eid);
            }
        };
        match self.direction {
            Direction::Outgoing => self.walk_side(node, type_ids, true, store, &mut visit),
            Direction::Incoming => self.walk_side(node, type_ids, false, store, &mut visit),
            Direction::Both => {
                self.walk_side(node, type_ids, true, store, &mut visit);
                self.walk_side(node, type_ids, false, store, &mut visit);
            }
        }
    }

    /// The per-type indexes one parallel BFS level reads, resolved here
    /// because `type_index` keeps its cache in a `RefCell` and cannot be
    /// reached from a rayon worker (#479).
    ///
    /// The serial level asks `type_index` once per frontier node and
    /// direction, and that count is what decides when the operator builds an
    /// index for itself. The level is charged the same count, so going
    /// parallel does not change when the index gets built -- only that it is
    /// asked for at the start of the level rather than part-way through.
    #[allow(clippy::type_complexity)]
    fn level_indexes(
        &self,
        type_ids: Option<&[u16]>,
        walks: usize,
        store: &GraphStore,
    ) -> (
        Option<std::sync::Arc<crate::graph::TypeAdjacency>>,
        Option<std::sync::Arc<crate::graph::TypeAdjacency>>,
    ) {
        let (out, inc) = match self.direction {
            Direction::Outgoing => (true, false),
            Direction::Incoming => (false, true),
            Direction::Both => (true, true),
        };
        let sides = usize::from(out) + usize::from(inc);
        self.type_walks
            .set(self.type_walks.get() + walks.saturating_sub(1) * sides);
        let out_index = if out { self.type_index(type_ids, true, store) } else { None };
        let in_index = if inc { self.type_index(type_ids, false, store) } else { None };
        (out_index, in_index)
    }

    /// Walks before this operator builds a type index for itself. One
    /// anchor's `*1..3` visits a few dozen nodes, where a build costs more than
    /// it saves; LDBC IC1's reaches ~4,900 (#1197). An index an earlier query
    /// built is read from the first walk.
    const TYPE_INDEX_AFTER_WALKS: usize = 256;

    /// One direction of `node`'s neighbours of the segment's type: from the
    /// per-type index when there is one, else by walking the adjacency and
    /// type-checking every edge.
    ///
    /// The walk was 84.5% of IC1 at SF10: `KNOWS*1..3` type-checked ~1,200
    /// edges of every visited Person to keep ~60 (#1197). The index holds
    /// exactly what the walk visits (`tests/type_adjacency.rs`), sorted by
    /// `(target, edge)`; `ExpandOperator` has read it since #748.
    fn walk_side(
        &self,
        node: NodeId,
        type_ids: Option<&[u16]>,
        outgoing: bool,
        store: &GraphStore,
        visit: &mut impl FnMut(NodeId, crate::graph::EdgeId),
    ) {
        if let Some(index) = self.type_index(type_ids, outgoing, store) {
            for &(nb, eid) in index.neighbors(node) {
                visit(nb, eid);
            }
        } else if outgoing {
            store.for_each_outgoing_neighbor(node, type_ids, &mut *visit);
        } else {
            store.for_each_incoming_neighbor(node, type_ids, &mut *visit);
        }
    }

    /// The per-type index for one direction, when the segment names exactly
    /// one type and the store has one or builds one.
    ///
    /// Kept with the store's epoch and dropped when that moves. The store
    /// clears its own cache on every write; an `Arc` held here would otherwise
    /// go on serving the old edges to a query that writes while it reads.
    fn type_index(
        &self,
        type_ids: Option<&[u16]>,
        outgoing: bool,
        store: &GraphStore,
    ) -> Option<std::sync::Arc<crate::graph::TypeAdjacency>> {
        let [t] = type_ids? else { return None };
        let slot = if outgoing { &self.out_index } else { &self.in_index };
        let epoch = store.epoch();
        if let Some((at, index)) = &*slot.borrow() {
            if *at == epoch {
                return index.clone();
            }
        }
        let index = match store.type_adjacency_if_built(*t, outgoing) {
            Some(index) => Some(index),
            None => {
                let walks = self.type_walks.get() + 1;
                self.type_walks.set(walks);
                if walks <= Self::TYPE_INDEX_AFTER_WALKS {
                    return None;
                }
                store.type_adjacency(*t, outgoing)
            }
        };
        *slot.borrow_mut() = Some((epoch, index.clone()));
        index
    }

    /// Pin the target to a single node the planner resolved at plan time.
    ///
    /// Only valid when the destination really is that one node; the operator
    /// then answers "can this source reach it" rather than enumerating.
    ///
    /// Ignored when the operator enumerates trails. A pinned target answers
    /// "can this source reach it" -- one row per source -- and that is sound
    /// only when the query cannot count the paths. With trails enumerated,
    /// `count(q)` over two paths to the pinned node answered 1 instead of 2.
    /// Every setter that turns enumeration on also drops a pin, so the two are
    /// never both set whatever order the planner calls them in.
    pub fn with_pinned_target(mut self, target: NodeId) -> Self {
        if !self.enumerate_trails {
            self.pinned_target = Some(target);
        }
        self
    }

    /// Enumerate trails rather than walking shortest paths, because the query
    /// can observe how many times a node is reached. See `enumerate_trails`.
    /// Set the GQL path selector (#1141).
    ///
    /// A selector other than `All` needs every candidate path before it can choose
    /// among them, so it turns enumeration on: the first-reach BFS keeps one path
    /// per end node and cannot answer `ALL SHORTEST` at all.
    pub fn with_selector(mut self, selector: crate::query::ast::PathSelector) -> Self {
        self.selector = selector;
        if selector != crate::query::ast::PathSelector::All {
            self.enumerate_trails = true;
            self.pinned_target = None;
        }
        self
    }

    /// Set the GQL path restrictor (#1141).
    ///
    /// `Acyclic`, `Simple` and `Walk` all imply enumeration: each is a statement
    /// about whole paths, and the first-reach BFS cannot express any of them — it
    /// keeps one path per end node and so cannot tell a repeated node from a
    /// repeated visit. Setting a non-default restrictor therefore turns enumeration
    /// on rather than relying on the caller to remember.
    pub fn with_restrictor(mut self, restrictor: crate::query::ast::PathRestrictor) -> Self {
        self.restrictor = restrictor;
        if restrictor != crate::query::ast::PathRestrictor::Trail {
            self.enumerate_trails = true;
            self.pinned_target = None;
        }
        self
    }

    /// Whether the query wrote the restrictor down (#1149).
    ///
    /// Only an *implicit* `Trail` is worth a notification. A pattern that said
    /// `TRAIL` chose it, and telling that user their explicit choice was applied
    /// is noise.
    pub fn with_restrictor_explicit(mut self, explicit: bool) -> Self {
        self.restrictor_explicit = explicit;
        self
    }

    pub fn with_trail_enumeration(mut self) -> Self {
        self.enumerate_trails = true;
        self.pinned_target = None;
        self
    }

    /// Inline properties on the target node pattern, tested before a record is
    /// built. See `target_props`.
    pub fn with_target_props(mut self, props: Vec<(String, PropertyValue)>) -> Self {
        self.target_props = props;
        self
    }

    /// The resolved set of nodes the target may be. See `target_ids`.
    pub fn with_target_ids(mut self, ids: std::collections::HashSet<NodeId>) -> Self {
        self.target_ids = Some(std::sync::Arc::new(ids));
        self
    }

    /// Enforce relationship isomorphism for this segment against the whole
    /// clause, not just within the segment. Same contract as
    /// `ExpandOperator::with_edge_isolation`: `starts_clause` marks the first
    /// expand of a MATCH, which begins with a clean history.
    pub fn with_edge_isolation(mut self, starts_clause: bool) -> Self {
        self.track_edges = true;
        self.starts_clause = starts_clause;
        self
    }

    /// Can the pinned target be reached from `source` within the hop bounds?
    ///
    /// Answered from a set built by one BFS *outward from the target*, walking
    /// edges in the opposite direction, which is the same relation read the
    /// other way round. Built once and reused for every input row.
    ///
    /// Restricted by the caller to `min_hops <= 1` and no path variable, and
    /// both restrictions are load-bearing:
    ///
    /// * with `min_hops >= 2` a node whose *shortest* distance is 1 may still
    ///   have a conforming longer walk, and a set keyed on shortest distance
    ///   would wrongly exclude it;
    /// * a path variable needs the actual path, which a membership test does
    ///   not produce.
    fn target_reaches(&mut self, source: NodeId, store: &GraphStore) -> bool {
        let target = match self.pinned_target {
            Some(t) => t,
            None => return false,
        };
        if self.target_reach.is_none() {
            self.ensure_type_ids(store);
            let type_ids = self.type_ids.clone();
            let type_filter = type_ids.as_deref();

            // Reversed: the operator walks source -> target, so reaching the
            // target from a source means walking target -> source backwards.
            let reversed = match self.direction {
                Direction::Outgoing => Direction::Incoming,
                Direction::Incoming => Direction::Outgoing,
                Direction::Both => Direction::Both,
            };

            // The per-type index, as the forward walk reads it (#1197) --
            // only the halves this reversed search walks, so a half nothing
            // needs is never built.
            let out_index = match reversed {
                Direction::Incoming => None,
                _ => self.type_index(type_filter, true, store),
            };
            let in_index = match reversed {
                Direction::Outgoing => None,
                _ => self.type_index(type_filter, false, store),
            };

            let mut reach: std::collections::HashSet<NodeId> = std::collections::HashSet::new();
            let mut visited: std::collections::HashSet<NodeId> = std::collections::HashSet::new();
            visited.insert(target);
            if self.min_hops == 0 && self.subgraph.as_ref().is_none_or(|s| s.contains_node(store, target)) {
                reach.insert(target);
            }
            let mut frontier = vec![target];
            let mut depth = 0usize;
            let (edge_properties, subgraph) = (&self.edge_properties, self.subgraph.as_ref());
            let walk = |cur: NodeId, visit: &mut dyn FnMut(NodeId, crate::graph::EdgeId)| {
                Self::neighbors_in(cur, type_filter, &reversed, out_index.as_deref(), in_index.as_deref(), edge_properties, subgraph, store, &mut |nb, eid| visit(nb, eid));
            };
            while !frontier.is_empty() && depth < self.max_hops {
                depth += 1;
                let mut next = Vec::new();
                // Same discoveries in the same order either way (#479): see
                // `gather_level`. The set is only membership, but `next` is the
                // next level's frontier and its order is kept regardless.
                if varlen_level_is_parallel(frontier.len()) {
                    for window in frontier.chunks(VARLEN_GATHER_WINDOW) {
                        for part in gather_level(window, &visited, &walk) {
                            for (_, nb, _) in part {
                                if visited.insert(nb) {
                                    next.push(nb);
                                    if depth >= self.min_hops {
                                        reach.insert(nb);
                                    }
                                }
                            }
                        }
                    }
                } else {
                    for &cur in &frontier {
                        walk(cur, &mut |nb, _| {
                            if visited.insert(nb) {
                                next.push(nb);
                                if depth >= self.min_hops {
                                    reach.insert(nb);
                                }
                            }
                        });
                    }
                }
                frontier = next;
            }
            self.target_reach = Some(reach);
        }
        self.target_reach.as_ref().is_some_and(|r| r.contains(&source))
    }

    /// Enumerate every path from `source` of length `min_hops..=max_hops`
    /// whose relationships are distinct, and emit its far end.
    ///
    /// Used only when `min_hops >= 2`, where the shortest-path walk in
    /// `expand_from` returns an empty result rather than a smaller one (#710).
    /// Nodes may repeat along the path; relationships may not — that is
    /// openCypher's rule, and the same one #684 established for fixed-length
    /// patterns.
    ///
    /// Depth-first with an explicit stack, so the working set is one path
    /// rather than one frontier. An unbounded upper bound is still bounded in
    /// practice by edge-distinctness, but the number of trails is not, so
    /// `MAX_TRAILS` caps the walk and the cap is reported rather than
    /// silently truncating: a benchmark that quietly runs a subset reports a
    /// denominator that does not exist (#683), and the same is true of a
    /// query.
    fn expand_trails(
        &mut self,
        record: &Record,
        source_id: NodeId,
        store: &GraphStore,
    ) -> ExecutionResult<()> {
        /// Enough for any pattern a person writes by hand, small enough that a
        /// runaway `*2..` cannot hang the query.
        const MAX_TRAILS: usize = 1_000_000;

        // An empty interval matches nothing. `*1..0` and `*..0` (which parses
        // as `*1..0`) are legal and must return no rows — TCK Match5 [12] and
        // [13].
        //
        // The emit test below is `depth >= min_hops`, checked *before* the
        // `depth < max_hops` that decides whether to descend, so without this
        // a `*1..0` emits every neighbour at depth 1 and then stops. The bug
        // was latent while this path was reachable only for `min_hops >= 2`:
        // `*2..1` walks to depth 1, never reaches depth 2, and emits nothing by
        // accident. `*1..0` has no such accident to save it.
        if self.min_hops > self.max_hops {
            return Ok(());
        }

        self.ensure_type_ids(store);
        let type_ids: Option<Vec<u16>> = self.type_ids.clone();
        let type_filter = type_ids.as_deref();

        // The path so far, as (node, edge-that-reached-it). `edges` is what
        // enforces relationship uniqueness.
        let mut path: Vec<(NodeId, crate::graph::EdgeId)> = Vec::new();
        // Seeded with what the clause has already walked, so a trail cannot
        // retake an edge an earlier segment used (#710) — filtered to the edges
        // this segment could actually walk, for the reason in `expand_from`.
        let mut edges: Vec<crate::graph::EdgeId> = if self.track_edges && !self.starts_clause {
            record
                .used_edge_slice()
                .iter()
                .copied()
                .filter(|&e| store.edge_traversable_by(e, type_filter))
                .collect()
        } else {
            Vec::new()
        };
        let inherited_len = edges.len();
        // Frontier per depth: the neighbours still to try at each level.
        let mut stack: Vec<Vec<(NodeId, crate::graph::EdgeId)>> = Vec::new();

        // Not a closure over `self`: `buffer` below needs `&mut self`, and a
        // captured `&self` would still be alive.
        // `WALK` and `SIMPLE` may reuse an undirected edge; `SIMPLE` constrains
        // only vertices (ISO/IEC 39075 Sec. 16.9), whereas `TRAIL` forbids
        // repeated edges (#2596).
        let reuse_edges = matches!(
            self.restrictor,
            crate::query::ast::PathRestrictor::Walk | crate::query::ast::PathRestrictor::Simple
        );
        // #1149. An implicit `Trail` is the only case where the user did not say
        // which path mode they meant, so it is the only case where being told the
        // mode mattered is news. Computed once; the check inside the loop is a
        // single `&&` against a bool that is false for every explicit pattern.
        let watch_mode = !reuse_edges && !self.restrictor_explicit
            && self.restrictor == crate::query::ast::PathRestrictor::Trail;
        let mut mode_mattered = false;
        macro_rules! collect {
            ($cur:expr, $used:expr, $depth:expr) => {{
                let mut out = Vec::new();
                let mut mattered = false;
                self.for_each_neighbor($cur, type_filter, store, |nb, eid| {
                    if reuse_edges || !$used.contains(&eid) {
                        out.push((nb, eid));
                    } else if watch_mode && !mattered {
                        // This neighbour was rejected *only* because the edge is
                        // already on the path. Under the standard's unrestricted
                        // reading (WALK) it would extend the path. It is a real
                        // extra answer, rather than a candidate that dies later,
                        // exactly when the extension lands inside the hop bounds
                        // and the end-node pattern accepts it.
                        let d = $depth + 1;
                        if d >= self.min_hops && d <= self.max_hops && self.emit_ok(nb, store) {
                            mattered = true;
                        }
                    }
                });
                if mattered {
                    mode_mattered = true;
                }
                out
            }};
        }

        stack.push(collect!(source_id, edges, 0usize));
        let mut trails = 0usize;

        while let Some(frontier) = stack.last_mut() {
            let Some((nb, eid)) = frontier.pop() else {
                stack.pop();
                path.pop();
                if edges.len() > inherited_len {
                    edges.pop();
                }
                continue;
            };
            // Node restrictors (#1141). `Trail` and `Walk` say nothing about nodes,
            // so they skip this entirely.
            //
            // `Acyclic` forbids any repeat, including the source. `Simple` forbids a
            // repeat of an interior node but permits returning to the source — a
            // cycle is a simple path — and a path that has done so may not continue,
            // which is handled at the descend guard below rather than here. That
            // asymmetry is why `Simple` is not prefix-closed: rejecting `nb ==
            // source` outright would refuse every cycle, and accepting it without
            // stopping would admit paths through the source.
            match self.restrictor {
                crate::query::ast::PathRestrictor::Acyclic => {
                    if nb == source_id || path.iter().any(|&(n, _)| n == nb) {
                        continue;
                    }
                }
                crate::query::ast::PathRestrictor::Simple => {
                    if path.iter().any(|&(n, _)| n == nb) {
                        continue;
                    }
                }
                _ => {}
            }
            path.push((nb, eid));
            edges.push(eid);
            let depth = path.len();

            // Both bounds. `depth >= min_hops` alone was sufficient while this
            // path was reachable only for `min_hops >= 1`, because the
            // `depth < max_hops` descend guard below then implied the upper bound.
            // At `*0..0` it does not: depth 1 satisfies `1 >= 0` and is emitted
            // before anything checks it against `max_hops == 0`. Stated as the
            // interval it is, rather than relying on a guard elsewhere (#1140).
            if depth >= self.min_hops && depth <= self.max_hops && self.emit_ok(nb, store) {
                trails += 1;
                if trails > MAX_TRAILS {
                    return Err(ExecutionError::PlanningError(format!(
                        "variable-length pattern produced more than {MAX_TRAILS} paths; \
                         bound it with an upper hop limit or a more selective start"
                    )));
                }
                // The trail, handed over directly.
                //
                // It used to be flattened into a `parent` map keyed by node and
                // reconstructed from that -- which cannot represent a trail
                // that **revisits a node**. Every later visit overwrote the
                // earlier one, so reconstruction walked back along the wrong
                // edges and stopped early: an undirected `*3..3` came back as
                // a two-hop path (#976). Undirected walks over a small graph
                // revisit constantly, which is why this shows up there and not
                // on a directed chain.
                //
                // `path` is already the walk, in order. There was never a
                // reason to go through a lossy intermediate.
                let mut trail_nodes = Vec::with_capacity(path.len() + 1);
                trail_nodes.push(source_id);
                trail_nodes.extend(path.iter().map(|(n, _)| *n));
                let trail_edges: Vec<crate::graph::EdgeId> =
                    path.iter().map(|(_, e)| *e).collect();
                self.buffer_trail(record, nb, trail_nodes, trail_edges, store);
            }

            // A `Simple` path that has returned to its source is complete: extending
            // it would put the source in the interior, which `Simple` forbids. So it
            // is emitted above and not descended from.
            let simple_closed = self.restrictor == crate::query::ast::PathRestrictor::Simple
                && nb == source_id;
            if depth < self.max_hops && !simple_closed {
                stack.push(collect!(nb, edges, depth));
            } else {
                path.pop();
                edges.pop();
            }
        }
        if mode_mattered {
            self.mode_mattered = true;
        }
        Ok(())
    }

    /// BFS from the source bound in `record`, buffering one output record per
    /// distinct reachable target in `[min_hops, max_hops]`.
    /// Expand one input record, then apply the GQL path selector to what it
    /// produced (#1141).
    ///
    /// The selector partitions on the endpoint pair and chooses within each part,
    /// so it cannot be applied while walking: `ALL SHORTEST` does not know which
    /// length is shortest until the walk is done. Applied per input record rather
    /// than per operator, because the pair is `(this record's source, end)` and two
    /// input rows are two different partitions.
    fn expand_from(&mut self, record: &Record, store: &GraphStore) -> ExecutionResult<()> {
        let first_new = self.pending.len();
        self.gpml_preselected = false;
        let result = self.expand_from_inner(record, store);
        if self.selector != crate::query::ast::PathSelector::All && !self.gpml_preselected {
            self.apply_selector(first_new);
        }
        result
    }

    /// Keep only the paths the selector asks for, among those just produced.
    ///
    /// Two passes: the minimum length per end node, then the choice. Stable — the
    /// surviving records keep their relative order, so `ANY` returns the path the
    /// walk found first, which is a conforming choice and a reproducible one.
    fn apply_selector(&mut self, from: usize) {
        use crate::query::ast::PathSelector;
        let mut best: std::collections::HashMap<NodeId, usize> = std::collections::HashMap::new();
        if self.selector.is_shortest() {
            for &(end, len) in self.pending_ends.iter().skip(from) {
                best.entry(end).and_modify(|b| *b = (*b).min(len)).or_insert(len);
            }
        }
        let mut taken: std::collections::HashSet<NodeId> = std::collections::HashSet::new();
        let mut keep: Vec<bool> = Vec::with_capacity(self.pending.len() - from);
        for &(end, len) in self.pending_ends.iter().skip(from) {
            let long_enough = !self.selector.is_shortest() || best.get(&end) == Some(&len);
            let wanted = long_enough && (!self.selector.is_single() || taken.insert(end));
            keep.push(wanted);
        }
        // Rebuilt rather than filtered in place: `VecDeque::retain` would have to
        // walk both deques in step, and one of them getting out of step is the
        // failure this pairing exists to prevent.
        let mut records: Vec<Record> = Vec::with_capacity(self.pending.len());
        let mut ends: Vec<(NodeId, usize)> = Vec::with_capacity(self.pending_ends.len());
        for (i, (rec, meta)) in self
            .pending
            .drain(..)
            .zip(self.pending_ends.drain(..))
            .enumerate()
        {
            if i < from || keep[i - from] {
                records.push(rec);
                ends.push(meta);
            }
        }
        self.pending = records.into();
        self.pending_ends = ends.into();
        let _ = PathSelector::All;
    }

    fn expand_from_inner(&mut self, record: &Record, store: &GraphStore) -> ExecutionResult<()> {
        self.bound_end = None;
        // `MATCH (first)-[rs*]->(second)` where `rs` is *already bound* to a
        // list of relationships is not a search at all. openCypher reads it as
        // "the walk is exactly `rs`", so there is one candidate path and the
        // only question is whether it is legal. Running the BFS here would
        // rebind `rs` to whatever it found and answer a different question
        // (#984).
        if self.walk_is_bound(record) {
            return self.walk_bound_list(record, store);
        }
        let source_val = record
            .get(&self.source_var)
            .ok_or_else(|| ExecutionError::VariableNotFound(self.source_var.clone()))?;
        // See `ExpandOperator::load_edges`: a null source expands to nothing
        // rather than failing (#671).
        if matches!(source_val, Value::Null) || matches!(source_val.as_property(), Some(PropertyValue::Null)) {
            self.pending.clear();
            self.pending_ends.clear();
            return Ok(());
        }
        let source_id = source_val.node_id().ok_or_else(|| {
            ExecutionError::TypeError(format!("{} is not a node", self.source_var))
        })?;

        // The target variable already bound on this row -- the pattern's own
        // start in `(x)-[*]->(x)`, or an earlier clause's -- is where every
        // match must end (#1237). `emit_ok` enforces it.
        self.bound_end = record.get(&self.target_var).and_then(|v| v.node_id());
        // Back to the start: the BFS marks the source visited and can never
        // reach it again, so a cycle is only found by enumerating trails, which
        // repeat nodes and not relationships.
        let closes_on_source = self.bound_end == Some(source_id);

        // Edges an earlier segment of this clause already walked. This segment
        // may not retake them (#710). Empty for the first segment of a clause
        // and for any single-segment pattern.
        let inherited: Vec<crate::graph::EdgeId> = if self.track_edges && !self.starts_clause {
            self.ensure_type_ids(store);
            let types = self.type_ids.clone();
            record
                .used_edge_slice()
                .iter()
                .copied()
                .filter(|&e| store.edge_traversable_by(e, types.as_deref()))
                .collect()
        } else {
            Vec::new()
        };

        // Tropical-Counting Semiring & Stratified Shortest GPML fast paths (#2596):
        // 1. All `WALK` queries (bounded or unbounded, across `ALL`, `ANY`,
        //    `ALL SHORTEST`, `ANY SHORTEST`).
        // 2. All single-segment `SHORTEST` queries (`ALL SHORTEST`, `ANY SHORTEST`),
        //    exploiting Regime-A Class-I Semiring Collapse (`min_hops <= 1`) or
        //    length-stratified bitmask BFS (`min_hops >= 2`).
        let legacy_dfs = std::env::var("SAMYAMA_LEGACY_GPML_DFS").as_deref() == Ok("1")
            && !(self.restrictor == crate::query::ast::PathRestrictor::Walk
                && self.max_hops == usize::MAX);
        if !legacy_dfs
            && (self.restrictor == crate::query::ast::PathRestrictor::Walk
                || self.selector.is_shortest())
        {
            return self.expand_gpml_fast(record, source_id, &inherited, store);
        }

        // Pinned target: one membership test instead of a BFS per row. The
        // planner only sets this when the destination resolves to a single
        // node, there is no path variable, and `min_hops <= 1`.
        //
        // Skipped when the clause has already walked edges: the reachability
        // set is built once, before any row, so it cannot know which edges this
        // row is forbidden. Falling through to the BFS below answers the same
        // question with the ban applied.
        //
        // The shortcut still does not *record* what it walked — it answers
        // "reachable" without knowing by which route — so a later segment of
        // the same clause may retake one of those edges. That is the behaviour
        // this operator had everywhere before isolation existed, so it is a
        // remaining gap and not a regression; closing it means either
        // reconstructing the route (which is what the shortcut exists to avoid)
        // or knowing at plan time that no segment follows. #710.
        if let (true, Some(target)) = (inherited.is_empty(), self.pinned_target) {
            if self.target_reaches(source_id, store) && self.emit_ok(target, store) {
                let empty: std::collections::HashMap<NodeId, (NodeId, crate::graph::EdgeId)> =
                    std::collections::HashMap::new();
                self.buffer(record, target, &empty, source_id, store);
            }
            return Ok(());
        }

        // A lower bound above one cannot be answered by a shortest-path walk.
        //
        // The BFS below marks a node visited at the depth it is first reached
        // and never reconsiders it, so `*2..2` over a triangle finds `b` and
        // `c` at depth 1, declines to emit them (depth < min_hops), and then
        // has nothing left at depth 2 — **zero rows, no error**, where
        // openCypher matches `a-b-c` and `a-c-b`. Nodes may repeat in a
        // variable-length match; only relationships may not.
        //
        // Enumerating trails is the general answer and is not affordable on
        // the shapes that matter (#710): LDBC IC1's `KNOWS*1..3` reaches ~4,900
        // nodes, and IC6 needs the pinned-target walk to stay cheap. Both have
        // `min_hops == 1`, as does every LDBC pattern, so the enumeration is
        // taken only where the BFS is not merely lossy but wrong.
        // `min_hops == 0` used to stay on the BFS, because `expand_trails` walks
        // outward from the source and cannot emit the source itself — routing
        // `*0..n` into it dropped the zero-length match, which
        // `zero_hops_includes_the_target_itself` catches.
        //
        // That reasoning was right about `expand_trails` and wrong about the
        // conclusion. Staying on the BFS means `*0..n` gets first-reach dedup with
        // the multiplicity guard never consulted, so `(a)-[:E*0..2]->(y)` over two
        // parallel `a->b` edges answered `a, b, c` where the correct multiset is
        // `a, b, b, c, c` — while `*1..2` on the same graph was right (#1140). A
        // silent wrong answer through an interface reporting success.
        //
        // The fix is the invariant rather than a second traversal:
        //
        //     A(0, n)  ==  A(0, 0)  union  A(1, n)      as multisets
        //
        // true under every ISO/IEC 39075 path mode — WALK, TRAIL, ACYCLIC and
        // SIMPLE — because a path has exactly one length and no restrictor mentions
        // the quantifier bounds. `A(0,0)` is the single zero-length match, emitted
        // here; `A(1,n)` is what `expand_trails` already computes, since its emit
        // test is `depth >= min_hops` and its first depth is 1. So the two halves
        // cannot diverge again: there is only one traversal.
        if (self.enumerate_trails || closes_on_source) && self.min_hops == 0 {
            if self.emit_ok(source_id, store) {
                let empty = std::collections::HashMap::new();
                self.buffer(record, source_id, &empty, source_id, store);
            }
            return self.expand_trails(record, source_id, store);
        }
        if self.min_hops >= 2 || ((self.enumerate_trails || closes_on_source) && self.min_hops >= 1) {
            return self.expand_trails(record, source_id, store);
        }

        // parent[node] = (predecessor, edge used) for path reconstruction.
        let mut parent: std::collections::HashMap<NodeId, (NodeId, crate::graph::EdgeId)> =
            std::collections::HashMap::new();
        let mut visited: std::collections::HashSet<NodeId> = std::collections::HashSet::new();
        visited.insert(source_id);

        // Depth 0 endpoint (only relevant when min_hops == 0).
        if self.min_hops == 0 && self.emit_ok(source_id, store) {
            self.buffer(record, source_id, &parent, source_id, store);
        }

        // Cloned rather than borrowed: the BFS below calls `&mut self` methods
        // to buffer output records, so an outstanding borrow of `self.type_ids`
        // would not live. This is once per source record, not once per row.
        self.ensure_type_ids(store);
        let type_ids: Option<Vec<u16>> = self.type_ids.clone();
        let type_filter = type_ids.as_deref();

        let mut frontier = vec![source_id];
        let mut depth = 0usize;
        while !frontier.is_empty() && depth < self.max_hops {
            depth += 1;
            let mut next = Vec::new();
            // A wide level reads its neighbours across the rayon pool and
            // records them here, on this thread, in frontier order (#479). The
            // first discoverer of a node is therefore the same node it is on
            // the serial path, so `parent`, `next` and every emitted row are
            // identical; only the adjacency reads moved.
            if varlen_level_is_parallel(frontier.len()) {
                let (out_index, in_index) = self.level_indexes(type_filter, frontier.len(), store);
                let (direction, edge_properties, subgraph) =
                    (&self.direction, &self.edge_properties, self.subgraph.as_ref());
                let inherited = &inherited;
                let walk = |cur: NodeId, visit: &mut dyn FnMut(NodeId, crate::graph::EdgeId)| {
                    Self::neighbors_in(cur, type_filter, direction, out_index.as_deref(), in_index.as_deref(), edge_properties, subgraph, store, &mut |nb, eid| {
                        // As on the serial path: an edge an earlier segment of
                        // this clause walked is not available (#710).
                        if !inherited.contains(&eid) {
                            visit(nb, eid);
                        }
                    });
                };
                for window in frontier.chunks(VARLEN_GATHER_WINDOW) {
                    for part in gather_level(window, &visited, &walk) {
                        for (cur, nb, eid) in part {
                            if visited.insert(nb) {
                                parent.insert(nb, (cur, eid));
                                next.push(nb);
                            }
                        }
                    }
                }
            } else {
                for &cur in &frontier {
                    // The closure borrows the BFS state; buffering an output
                    // record needs `&mut self`, so discovery and emission are
                    // separated. The emission order is unchanged: `next` is filled
                    // in exactly the order the old code emitted in.
                    self.for_each_neighbor(cur, type_filter, store, |nb, eid| {
                        // An edge an earlier segment of this clause already walked
                        // is not available to this one (#710).
                        if inherited.contains(&eid) {
                            return;
                        }
                        if visited.insert(nb) {
                            parent.insert(nb, (cur, eid));
                            next.push(nb);
                        }
                    });
                }
            }
            if depth >= self.min_hops {
                for &nb in &next {
                    if self.emit_ok(nb, store) {
                        self.buffer(record, nb, &parent, source_id, store);
                    }
                }
            }
            frontier = next;
        }
        Ok(())
    }

    /// One shortest walk per end node, for `ANY` and `ANY SHORTEST` over an
    /// unbounded WALK (#1648).
    ///
    /// The standard allows the query because the answer is finite: one walk per
    /// endpoint pair. The search has to be finite too, and neither existing route
    /// is. Enumerating walks never ends on a graph with a cycle. The first-reach
    /// BFS ends, but it marks the source visited at depth zero, so the `(v, v)`
    /// pair a cycle produces is lost: on `a -> b -> c -> a`,
    /// `ANY SHORTEST (a)-[*1..]->(y)` must answer `a` (three hops) as well as `b`
    /// and `c`.
    ///
    /// So the search is breadth-first over **states** `(node, k)`, where
    /// `k = min(depth, min_hops)` says whether the walk is long enough yet. Each
    /// state is visited once, which is what bounds it: at most
    /// `|N| * (min_hops + 1)` states, whatever the length bound. A walk reaches
    /// `(n, min_hops)` exactly when it ends at `n` with at least `min_hops` edges,
    /// and breadth-first reaches it first by the shortest such walk. That one walk
    /// is a conforming answer to `ANY SHORTEST`, and so to `ANY`.
    ///
    /// The walk may repeat nodes and edges, as WALK allows: the shortest walk of
    /// at least five edges from `a` to `c` on that triangle goes round once. Edges
    /// an earlier segment walked are not banned, as in `expand_trails`, whose
    /// WALK branch reuses edges too.
    /// Unified Tropical-Counting Semiring & Stratified Shortest fast path (#2596).
    fn expand_gpml_fast(
        &mut self,
        record: &Record,
        source_id: NodeId,
        inherited: &[crate::graph::EdgeId],
        store: &GraphStore,
    ) -> ExecutionResult<()> {
        use crate::query::ast::{PathRestrictor, PathSelector};
        use crate::query::executor::gpml_automaton::eval_stratified_automaton;
        use crate::query::executor::gpml_dag_witness::eval_walk_shortest_paths;
        use crate::query::executor::gpml_semiring::{eval_walk_counts_only, GpmlSegmentSpec};

        if self.min_hops > self.max_hops {
            return Ok(());
        }
        self.gpml_preselected = true;
        self.ensure_type_ids(store);
        let seg = GpmlSegmentSpec {
            edge_types: self.edge_types.clone(),
            type_ids: self.type_ids.clone(),
            direction: self.direction.clone(),
            min_hops: self.min_hops,
            max_hops: self.max_hops,
            edge_properties: self.edge_properties.clone(),
            rel_variable: self.rel_variable.clone(),
            rel_is_list: true,
            target_var: self.target_var.clone(),
            target_var_named: true,
            target_labels: self.target_labels.clone(),
            target_props: self.target_props.clone(),
            target_ids: self.target_ids.clone(),
        };
        let req_nodes = [self.bound_end];
        let needs_witness =
            self.path_variable.is_some() || self.rel_variable.is_some() || self.track_edges;

        // Class-I Semiring eligibility:
        // - Always valid for `WALK`.
        // - By Regime-A Bellman Collapse (Proposition 1 / Theorem 1), for a single
        //   segment with `min_hops <= 1` and no inherited forbidden edges under
        //   `ALL SHORTEST` / `ANY SHORTEST`:
        //     * `SIMPLE` (directed or undirected) has identical shortest-path sets to `WALK`;
        //     * `ACYCLIC` is identical to `WALK` except positive-length `(s, s)` cycles are absent;
        //     * `TRAIL` on directed segments is identical to `WALK`.
        let regime_a_semiring = self.selector.is_shortest()
            && self.min_hops <= 1
            && inherited.is_empty()
            && (matches!(self.restrictor, PathRestrictor::Simple | PathRestrictor::Acyclic)
                || (self.restrictor == PathRestrictor::Trail
                    && self.direction != Direction::Both));

        if self.restrictor == PathRestrictor::Walk || regime_a_semiring {
            let suppress_self =
                self.restrictor == PathRestrictor::Acyclic && self.min_hops >= 1;
            if !needs_witness {
                let base_mult = record.multiplicity();
                for (end_node, len, cnt) in eval_walk_counts_only(
                    source_id,
                    std::slice::from_ref(&seg),
                    self.selector,
                    &req_nodes,
                    suppress_self,
                    self.factorized_multiplicity,
                    self.subgraph.as_ref(),
                    store,
                )? {
                    if cnt == 0 {
                        continue;
                    }
                    let mut template = record.clone();
                    template.bind(self.target_var.clone(), Value::NodeRef(end_node));
                    if self.factorized_multiplicity {
                        template.set_multiplicity(base_mult.saturating_mul(cnt));
                        self.pending_ends.push_back((end_node, len));
                        self.pending.push_back(template);
                    } else {
                        for _ in 1..cnt {
                            self.pending_ends.push_back((end_node, len));
                            self.pending.push_back(template.clone());
                        }
                        self.pending_ends.push_back((end_node, len));
                        self.pending.push_back(template);
                    }
                }
                return Ok(());
            }
            if self.selector != PathSelector::All {
                for w in eval_walk_shortest_paths(
                    source_id,
                    std::slice::from_ref(&seg),
                    self.selector,
                    &req_nodes,
                    suppress_self,
                    self.subgraph.as_ref(),
                    store,
                )? {
                    self.buffer_walk(record, w.end_node, w.all_nodes, w.all_edges, store);
                }
                return Ok(());
            }
        }

        for w in eval_stratified_automaton(
            source_id,
            std::slice::from_ref(&seg),
            &[None],
            self.restrictor,
            self.selector,
            &req_nodes,
            inherited,
            self.subgraph.as_ref(),
            store,
        )? {
            self.buffer_walk(record, w.end_node, w.all_nodes, w.all_edges, store);
        }
        Ok(())
    }

    /// Whether `node` qualifies as an emitted endpoint (target-label filter).
    fn emit_ok(&self, node: NodeId, store: &GraphStore) -> bool {
        // A target the row already binds: only that node ends a match (#1237).
        if let Some(bound) = self.bound_end {
            if node != bound {
                return false;
            }
        }
        // Cheapest discriminator first: a plan-time set settles it without
        // touching the node at all.
        if let Some(ids) = &self.target_ids {
            if !ids.contains(&node) {
                return false;
            }
        }
        if self.target_labels.is_empty() && self.target_props.is_empty() {
            return true;
        }
        match store.get_node(node) {
            Some(n) => {
                self.target_labels.iter().all(|l| n.has_label(l))
                    // Same comparison `ExpandOperator` applies to its own
                    // `target_props`: a node without the property does not
                    // match, which is what `Filter` above concludes for a null.
                    && self
                        .target_props
                        .iter()
                        .all(|(k, v)| PropertyValue::matches_stored(store.node_property(n.id, k).as_ref(), v))
            }
            None => false,
        }
    }

    /// Build and buffer an output record binding the target (and optional path).
    /// `buffer`, given the walk directly instead of a parent map.
    ///
    /// The BFS has only a parent map, which is fine there: it visits each node
    /// once. A trail may revisit one, and a map keyed by node cannot hold that
    /// (#976).
    fn buffer_trail(
        &mut self,
        base: &Record,
        target: NodeId,
        nodes: Vec<NodeId>,
        edges: Vec<crate::graph::EdgeId>,
        store: &GraphStore,
    ) {
        self.buffer_walk(base, target, nodes, edges, store)
    }

    fn buffer(
        &mut self,
        base: &Record,
        target: NodeId,
        parent: &std::collections::HashMap<NodeId, (NodeId, crate::graph::EdgeId)>,
        source: NodeId,
        store: &GraphStore,
    ) {
        // Record what this segment walked, so a later segment of the same
        // clause cannot retake it (#710). Reconstructed from `parent` rather
        // than from the path variable, because isolation applies whether or not
        // the pattern names the path.
        let (nodes, edges) = reconstruct_path(parent, source, target);
        self.buffer_walk(base, target, nodes, edges, store)
    }

    /// Shared by both walks: bind the target, record isolation, and materialise
    /// a path or relationship list from the walk it was given.
    fn buffer_walk(
        &mut self,
        base: &Record,
        target: NodeId,
        nodes: Vec<NodeId>,
        edges: Vec<crate::graph::EdgeId>,
        store: &GraphStore,
    ) {
        // Length is the edge count, which is the definition a selector orders by
        // and is right for a zero-length match too.
        self.pending_ends.push_back((target, edges.len()));
        let binds = 1 + usize::from(self.path_variable.is_some()) + usize::from(self.rel_variable.is_some());
        let mut rec = base.clone_with_capacity(binds);
        rec.bind(self.target_var.clone(), Value::NodeRef(target));

        if self.track_edges {
            if self.starts_clause {
                rec.clear_used_edges();
            }
            for &e in &edges {
                rec.mark_edge_used(e);
            }
        }
        if self.path_variable.is_some() || self.rel_variable.is_some() {
            let (mut nodes, mut edges) = (nodes, edges);
            // `reconstruct_path` returns the walk in the order it was walked,
            // which is the pattern's order only when the two agree. When the
            // planner anchored the far end and walked back, they do not.
            if self.reversed_walk {
                nodes.reverse();
                edges.reverse();
            }
            if let Some(ref rv) = self.rel_variable {
                // A list of relationships, not of ids: `r` is the same kind of
                // thing a single-hop `[r]` binds, one per hop.
                // Resolved from the store rather than left as placeholders:
                // an `EdgeRef` carrying a blank type renders as `[:]`, which
                // is not what any caller means by a relationship.
                rec.bind(
                    rv.clone(),
                    Value::List(
                        edges
                            .iter()
                            .map(|e| edge_ref(store, *e).unwrap_or(Value::Null))
                            .collect(),
                    ),
                );
            }
            if let Some(ref pv) = self.path_variable {
                // **Extend** an already-bound path rather than replacing it.
                //
                // Every segment of a pattern gets the same path variable, so
                // with two of them the second overwrote the first and `p` held
                // only the last segment's walk:
                // `MATCH p = (a)-[:KNOWS*0..1]->(b)-[:FRIEND*0..1]->(c)`
                // returned three paths of the right count and every one a
                // segment short (#966).
                //
                // The incoming path ends where this walk begins, so its final
                // node is dropped to avoid repeating the join node.
                let (nodes, edges) = match base.get(pv) {
                    Some(Value::Path { nodes: pn, edges: pe }) if !pn.is_empty() => {
                        let mut n = pn.clone();
                        n.pop();
                        n.extend(nodes);
                        let mut e = pe.clone();
                        e.extend(edges);
                        (n, e)
                    }
                    _ => (nodes, edges),
                };
                rec.bind(pv.clone(), Value::Path { nodes, edges });
            }
        }
        self.pending.push_back(rec);
    }
}


/// Frontier size from which a variable-length BFS level reads its
/// neighbours across the rayon pool (#479, PERF-06).
///
/// **Not measured.** It is chosen so a point read never pays for dispatch:
/// one anchor's `KNOWS*1..2` on LDBC reaches a few hundred nodes and stays
/// serial, while a level the size of IC1's third hop goes parallel. Whether
/// that level is actually faster in parallel depends on what the walk costs
/// per edge -- a single-type walk served from the type index is a slice read,
/// which leaves little to win against the serial merge -- and has to be
/// settled with `benches/traversal_parallelism.rs` before the default is
/// trusted. `SAMYAMA_VARLEN_PARALLEL_FRONTIER` moves it.
pub const VARLEN_PARALLEL_FRONTIER: usize = 1024;

/// Frontier nodes gathered per round of one parallel level. Bounds the
/// gathered `(from, to, edge)` buffer whatever the size of the level, so the
/// parallel path holds no more than a window of the level's edges at once on
/// top of the frontier the serial path already holds (PERF-05's hazard).
pub(super) const VARLEN_GATHER_WINDOW: usize = 64 * 1024;

thread_local! {
    /// A per-thread override of the threshold. See
    /// [`with_varlen_parallel_frontier`].
    static VARLEN_PARALLEL_OVERRIDE: std::cell::Cell<Option<Option<usize>>> =
        const { std::cell::Cell::new(None) };
}

/// The frontier threshold in force on this thread: `None` means a level
/// never goes parallel.
///
/// `SAMYAMA_VARLEN_PARALLEL_FRONTIER` sets it for the process, read once:
/// a number is the threshold (`0` makes every level parallel), `off` turns
/// the parallel path off. Unset, it is [`VARLEN_PARALLEL_FRONTIER`].
pub fn varlen_parallel_frontier() -> Option<usize> {
    if let Some(local) = VARLEN_PARALLEL_OVERRIDE.with(|c| c.get()) {
        return local;
    }
    static FROM_ENV: std::sync::OnceLock<Option<usize>> = std::sync::OnceLock::new();
    *FROM_ENV.get_or_init(|| match std::env::var("SAMYAMA_VARLEN_PARALLEL_FRONTIER") {
        Ok(v) if v.trim().eq_ignore_ascii_case("off") => None,
        Ok(v) => Some(v.trim().parse().unwrap_or(VARLEN_PARALLEL_FRONTIER)),
        Err(_) => Some(VARLEN_PARALLEL_FRONTIER),
    })
}

/// Run `f` with the variable-length frontier threshold overridden on the
/// calling thread: `Some(n)` is a threshold, `None` forces the serial path.
///
/// Per thread rather than per process so tests running side by side cannot
/// change each other's path, and so a bench can run both sides interleaved in
/// one process (#529). The decision is taken on the thread that drives the
/// operator, so the override must be set on that thread -- inside
/// `ThreadPool::install` when the query runs there.
pub fn with_varlen_parallel_frontier<R>(threshold: Option<usize>, f: impl FnOnce() -> R) -> R {
    struct Restore(Option<Option<usize>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            VARLEN_PARALLEL_OVERRIDE.with(|c| c.set(self.0));
        }
    }
    let _restore = Restore(VARLEN_PARALLEL_OVERRIDE.with(|c| c.replace(Some(threshold))));
    f()
}

thread_local! {
    static VARLEN_PARALLEL_LEVELS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// BFS levels this thread has run on the parallel path so far.
///
/// For tests: a suite that compares the serial and parallel paths proves
/// nothing if the parallel one never ran, so it checks this moved.
#[doc(hidden)]
pub fn varlen_parallel_levels() -> u64 {
    VARLEN_PARALLEL_LEVELS.with(|c| c.get())
}

pub(super) fn varlen_level_is_parallel(frontier: usize) -> bool {
    let parallel = varlen_parallel_frontier().is_some_and(|t| frontier >= t);
    if parallel {
        VARLEN_PARALLEL_LEVELS.with(|c| c.set(c.get() + 1));
    }
    parallel
}

/// One BFS level's candidate discoveries, `(from, to, edge)`, read across the
/// rayon pool and returned in exactly the order the serial loop visits them:
/// frontier order, then each node's neighbour order (#479).
///
/// Only the reads are parallel. The caller still applies `seen.insert` to the
/// result on its own thread, in this order, so whichever node first discovers
/// a neighbour is the same one it is serially -- which is what makes the
/// parent map, the next frontier and every emitted row identical, not merely
/// the same set. `par_chunks(..).collect()` is indexed and keeps chunk order;
/// nodes inside a chunk are walked in sequence.
///
/// `seen` is read, never written, while the pool runs. A neighbour already in
/// it would fail the caller's `insert` anyway, so dropping it here changes
/// nothing but the size of what comes back -- and on a dense graph past the
/// first hop or two, most neighbours are already seen.
///
/// One buffer per chunk, not per frontier node: a per-node `Vec` on a
/// degree-one walk is an allocation per edge, the mistake #520 removed.
#[allow(clippy::type_complexity)]
pub(super) fn gather_level<W>(
    window: &[NodeId],
    seen: &std::collections::HashSet<NodeId>,
    walk: &W,
) -> Vec<Vec<(NodeId, NodeId, crate::graph::EdgeId)>>
where
    W: Fn(NodeId, &mut dyn FnMut(NodeId, crate::graph::EdgeId)) + Sync,
{
    let chunk = window.len().div_ceil(rayon::current_num_threads() * 4).max(1);
    window
        .par_chunks(chunk)
        .map(|nodes| {
            let mut part = Vec::new();
            for &cur in nodes {
                walk(cur, &mut |nb, eid| {
                    if !seen.contains(&nb) {
                        part.push((cur, nb, eid));
                    }
                });
            }
            part
        })
        .collect()
}

/// How `VarLengthExpandOperator` divides its input rows, its sources, among
/// threads (HW-13, #1690).
///
/// `SAMYAMA_VARLEN_PARALLEL_SOURCES=0` or `off` makes `Serial` the process
/// default, read once; otherwise it is `Auto`.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VarlenSources {
    /// One source at a time, on the query's thread.
    Serial,
    /// Start serially, then go parallel in morsels sized from the cost seen.
    Auto,
    /// Parallel from the first row, this many sources at a time. For tests.
    Every(usize),
}

thread_local! {
    static VARLEN_SOURCES_OVERRIDE: std::cell::Cell<Option<VarlenSources>> =
        const { std::cell::Cell::new(None) };
    static VARLEN_SOURCE_MORSELS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn varlen_sources() -> VarlenSources {
    if let Some(local) = VARLEN_SOURCES_OVERRIDE.with(|c| c.get()) {
        return local;
    }
    static FROM_ENV: std::sync::OnceLock<VarlenSources> = std::sync::OnceLock::new();
    *FROM_ENV.get_or_init(|| match std::env::var("SAMYAMA_VARLEN_PARALLEL_SOURCES") {
        Ok(v) if matches!(v.trim(), "0" | "off") => VarlenSources::Serial,
        _ => VarlenSources::Auto,
    })
}

/// Run `f` with [`VarlenSources`] set for this thread, for the benchmark and
/// the tests that compare the two paths in one process.
#[doc(hidden)]
pub fn with_varlen_sources<R>(mode: VarlenSources, f: impl FnOnce() -> R) -> R {
    struct Restore(Option<VarlenSources>);
    impl Drop for Restore {
        fn drop(&mut self) {
            VARLEN_SOURCES_OVERRIDE.with(|c| c.set(self.0));
        }
    }
    let _restore = Restore(VARLEN_SOURCES_OVERRIDE.with(|c| c.replace(Some(mode))));
    f()
}

/// Morsels this thread's queries have run so far, so a test can tell that the
/// parallel path was taken.
#[doc(hidden)]
pub fn varlen_source_morsels() -> u64 {
    VARLEN_SOURCE_MORSELS.with(|c| c.get())
}

/// Time spent walking sources serially before any morsel. A query that is cheap
/// or stops early (`LIMIT`, `EXISTS`) never leaves this.
const MORSEL_AFTER: std::time::Duration = std::time::Duration::from_millis(2);
/// Serial work one worker's run should hold at least.
const MORSEL_RUN: std::time::Duration = std::time::Duration::from_micros(50);
/// Serial work a full-sized morsel should hold. Well above what waking the
/// pool costs, which is what #1460 lost to.
const MORSEL_WORK: std::time::Duration = std::time::Duration::from_millis(40);
const MORSEL_MAX_SOURCES: usize = 8192;
/// Rows a morsel may buffer before its workers stop taking new sources. Checked
/// between sources, so each worker can pass it by one source's rows.
const MORSEL_MAX_ROWS: usize = 256 * 1024;

/// One worker's consecutive sources, in the order `next` must return them:
/// `rows`, then whatever `todo` expands to, then `error`.
#[derive(Default)]
struct SourceRun {
    rows: std::collections::VecDeque<Record>,
    todo: std::collections::VecDeque<Record>,
    error: Option<ExecutionError>,
    mode_mattered: bool,
}

#[derive(Default)]
struct SourceMorsels {
    workers: Vec<VarLengthExpandOperator>,
    ready: std::collections::VecDeque<SourceRun>,
    /// The run being returned; its rows are in the operator's `pending`.
    current: SourceRun,
    /// The serial start: sources walked, and how long they took.
    walked: usize,
    spent: std::time::Duration,
    /// Size of the last morsel. The next may be at most twice it, so a query
    /// that stops early has not walked far past what it read.
    last: usize,
    /// The query writes. A row's walk must then see the writes made for the
    /// rows before it, so nothing may be walked ahead.
    writes_beneath: bool,
}

impl SourceMorsels {
    fn size(&self) -> Option<usize> {
        if self.spent < MORSEL_AFTER {
            return None;
        }
        let grown = self.walked.max(self.last) * 2;
        Some(self.sources_in(MORSEL_WORK).min(grown).clamp(rayon::current_num_threads(), MORSEL_MAX_SOURCES))
    }

    /// How many sources hold `work`, going by the serial start.
    fn sources_in(&self, work: std::time::Duration) -> usize {
        (work.as_nanos() * self.walked as u128 / self.spent.as_nanos().max(1)) as usize
    }

    /// Fewest sources worth handing to one worker.
    fn least_run(&self) -> usize {
        self.sources_in(MORSEL_RUN)
    }

    fn reset(&mut self) {
        // The workers keep only settings and an index they are re-lent.
        *self = Self {
            workers: std::mem::take(&mut self.workers),
            writes_beneath: self.writes_beneath,
            ..Self::default()
        };
    }
}

/// The input of a worker's operator, which is handed its sources instead.
struct NoInput;

impl PhysicalOperator for NoInput {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Ok(None)
    }

    fn reset(&mut self) {}

    fn describe(&self) -> OperatorDescription {
        OperatorDescription { name: "NoInput".to_string(), details: String::new(), children: vec![] }
    }
}

#[cfg(test)]
mod varlen_sources_tests {
    use super::*;

    /// Notifications are kept per thread, so one raised by a worker's walk has
    /// to be handed back to the query's thread or it is lost (#1149).
    #[test]
    fn a_notification_raised_on_a_worker_reaches_the_query() {
        let mut store = GraphStore::new();
        let ids: Vec<NodeId> = (0..64).map(|_| store.create_node("N")).collect();
        for w in ids.windows(2) {
            store.create_edge(w[0], w[1], "E").expect("edge");
        }
        let notified = |mode, cypher: &str| {
            let q = crate::query::parser::parse_query(cypher).expect("parse");
            let before = varlen_source_morsels();
            with_varlen_sources(mode, || {
                crate::query::executor::QueryExecutor::new(&store).execute(&q).expect("runs")
            });
            (notifications::take().len(), varlen_source_morsels() - before)
        };
        // Undirected, so a walk could turn back along the edge it came by.
        let implicit = "MATCH (a:N)-[:E*2..3]-(b) RETURN count(b)";
        let named = "MATCH TRAIL (a:N)-[:E*2..3]-(b) RETURN count(b)";
        assert_eq!(notified(VarlenSources::Serial, implicit), (1, 0));
        assert_eq!(notified(VarlenSources::Every(8), implicit), (1, 8));
        assert_eq!(notified(VarlenSources::Every(8), named), (0, 8));
    }
}

fn notify_mode_mattered() {
    notifications::emit(notifications::Notification {
        code: notifications::PATH_MODE_AFFECTS_RESULT,
        severity: "INFORMATION",
        title: "The path mode changed this answer",
        description:
            "A quantified pattern was evaluated under TRAIL, openCypher's \
             relationship uniqueness, because the query did not name a path \
             mode. Under the unrestricted reading in ISO/IEC 39075:2024 \
             (WALK) it matches additional paths. Write WALK or TRAIL to say \
             which you mean."
                .to_string(),
    });
}

/// Reconstruct the BFS path source→target from a parent map.
pub(super) fn reconstruct_path(
    parent: &std::collections::HashMap<NodeId, (NodeId, crate::graph::EdgeId)>,
    source: NodeId,
    target: NodeId,
) -> (Vec<NodeId>, Vec<crate::graph::EdgeId>) {
    let mut nodes = vec![target];
    let mut edges = Vec::new();
    let mut cur = target;
    while cur != source {
        if let Some(&(prev, eid)) = parent.get(&cur) {
            edges.push(eid);
            nodes.push(prev);
            cur = prev;
        } else {
            break;
        }
    }
    nodes.reverse();
    edges.reverse();
    (nodes, edges)
}

impl PhysicalOperator for VarLengthExpandOperator {
    fn enable_factorized_multiplicity(&mut self) -> bool {
        self.factorized_multiplicity = true;
        true
    }

    fn live_read(&self) -> Option<LiveRead<'_>> {
        let on_edges = self.edge_properties.keys().map(String::as_str);
        Some(LiveRead::Edges {
            types: &self.edge_types,
            labels: &self.target_labels,
            properties: self.target_props.iter().map(|(k, _)| k.as_str()).chain(on_edges).collect(),
        })
    }

    fn restrict_to_subgraph(&mut self, scope: &SubgraphScopeRef) -> bool {
        scoped_edge_types(&mut self.edge_types, scope);
        self.type_ids = None;
        self.subgraph = Some(std::sync::Arc::clone(scope));
        self.morsels.workers.clear();
        true
    }

    // A write beneath this operator refused with "requires mutable store
    // access", because the default `next_mut` delegates to `next` and `next`
    // reads its input read-only. Shared body rather than a second, mutable copy
    // of this operator's own logic -- see `drain_input_for_write` (#870).
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        self.morsels.writes_beneath = true;
        drain_input_for_write(&mut self.input, store, tenant_id)?;
        self.next(store)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        loop {
            if let Some(rec) = self.pending.pop_front() {
                // In step with `pending`, always. `apply_selector` reads the ends of
                // the rows the *current* input record produced as `skip(first_new)`,
                // where `first_new` is `pending.len()`. An end left behind for a row
                // already returned shifted that window onto the previous record's
                // ends, so from the second input row on a selector partitioned on
                // stale endpoints: `ANY SHORTEST (a)-[:E*1..3]->(b)` over a
                // three-node cycle answered 6 rows where every one of the 3 sources
                // reaches all 3 (#1648).
                self.pending_ends.pop_front();
                return Ok(Some(rec));
            }
            // What is left of a morsel comes before any more input.
            if let Some(record) = self.morsels.current.todo.pop_front() {
                self.expand_here(&record, store)?;
                continue;
            }
            if let Some(e) = self.morsels.current.error.take() {
                self.morsels.ready.clear();
                return Err(e);
            }
            if let Some(mut run) = self.morsels.ready.pop_front() {
                if run.mode_mattered {
                    notify_mode_mattered();
                }
                self.pending = std::mem::take(&mut run.rows);
                self.pending_ends.clear();
                self.morsels.current = run;
                continue;
            }
            if let Some(size) = self.morsel_size() {
                self.expand_morsel(size, store);
                if self.morsels.ready.is_empty() {
                    return Ok(None);
                }
                self.morsels.last = size;
                continue;
            }
            match self.input.next(store)? {
                Some(record) => {
                    let started = crate::clock::Instant::now();
                    self.expand_here(&record, store)?;
                    self.morsels.walked += 1;
                    self.morsels.spent += started.elapsed();
                }
                None => return Ok(None),
            }
        }
    }

    fn reset(&mut self) {
        self.input.reset();
        self.pending.clear();
        self.pending_ends.clear();
        self.morsels.reset();
    }

    fn estimate_rows(&self, store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        let input = children.first().copied().flatten()?;
        let (rows, _) = crate::query::executor::algo_cost::estimate_var_length_expand(
            store,
            input,
            &self.edge_types,
            self.min_hops,
            self.max_hops,
            self.pinned_target.is_some(),
        );
        Some(rows)
    }

    fn estimate_self_work(&self, store: &GraphStore, children: &[Option<f64>], own_rows: f64) -> f64 {
        let Some(input) = children.first().copied().flatten() else {
            return own_rows;
        };
        let (_, work) = crate::query::executor::algo_cost::estimate_var_length_expand(
            store,
            input,
            &self.edge_types,
            self.min_hops,
            self.max_hops,
            self.pinned_target.is_some(),
        );
        work
    }

    fn describe(&self) -> OperatorDescription {
        let types = if self.edge_types.is_empty() {
            "*".to_string()
        } else {
            self.edge_types.join("|")
        };
        let max = if self.max_hops == usize::MAX {
            String::new()
        } else {
            self.max_hops.to_string()
        };
        OperatorDescription {
            name: "VarLengthExpand".to_string(),
            details: format!(
                "({})-[:{}*{}..{}]-({}){}",
                self.source_var,
                types,
                self.min_hops,
                max,
                self.target_var,
                // Whether the pinned-target path is in use changes the cost of
                // this operator by orders of magnitude, so it belongs in the
                // plan. An optimisation you cannot see in EXPLAIN is one nobody
                // can tell has stopped firing.
                match self.pinned_target {
                    Some(t) => format!(" [target pinned to node {}]", t.as_u64()),
                    None => String::new(),
                }
            ),
            children: vec![self.input.describe()],
        }
    }
}

/// ShortestPathOperator - finds shortest path(s) between two nodes using BFS
pub struct ShortestPathOperator {
    input: OperatorBox,
    source_var: String,
    target_var: String,
    path_var: Option<String>,
    edge_types: Vec<String>,
    direction: Direction,
    all_paths: bool,  // false = shortestPath, true = allShortestPaths
    results: std::vec::IntoIter<Record>,
    executed: bool,
    /// `edge_types` resolved to interned ids, cached after the first use.
    /// `None` from `type_ids()` means the pattern named no types.
    type_ids: Option<Vec<u16>>,
}

impl ShortestPathOperator {
    pub fn new(
        input: OperatorBox,
        source_var: String,
        target_var: String,
        path_var: Option<String>,
        edge_types: Vec<String>,
        direction: Direction,
        all_paths: bool,
    ) -> Self {
        Self {
            input,
            source_var,
            target_var,
            path_var,
            edge_types,
            direction,
            all_paths,
            results: Vec::new().into_iter(),
            executed: false,
            type_ids: None,
        }
    }

    /// The edge-type filter as interned ids. `None` is the wildcard; an
    /// unknown type yields `Some(empty)`, which matches nothing.
    fn ensure_type_ids(&mut self, store: &GraphStore) {
        if self.edge_types.is_empty() || self.type_ids.is_some() {
            return;
        }
        let ids = self
            .edge_types
            .iter()
            .filter_map(|t| store.edge_type_id(&EdgeType::new(t.as_str())))
            .collect();
        self.type_ids = Some(ids);
    }

    fn for_each_neighbor(
        &self,
        node: NodeId,
        type_ids: Option<&[u16]>,
        store: &GraphStore,
        mut visit: impl FnMut(NodeId, crate::graph::EdgeId),
    ) {
        match self.direction {
            Direction::Outgoing => store.for_each_outgoing_neighbor(node, type_ids, &mut visit),
            Direction::Incoming => store.for_each_incoming_neighbor(node, type_ids, &mut visit),
            Direction::Both => {
                store.for_each_outgoing_neighbor(node, type_ids, &mut visit);
                store.for_each_incoming_neighbor(node, type_ids, &mut visit);
            }
        }
    }

    fn execute_all(&mut self, store: &GraphStore) -> ExecutionResult<()> {
        let mut all_results = Vec::new();
        // Cloned rather than borrowed: the loop below pulls from `self.input`,
        // which needs `&mut self`. Once per query, not once per row.
        self.ensure_type_ids(store);
        let type_ids = self.type_ids.clone();
        let type_filter = type_ids.as_deref();

        while let Some(record) = self.input.next(store)? {
            // A null endpoint -- an OPTIONAL MATCH upstream that found
            // nothing -- has no path, as it has no match when the endpoints
            // are scanned and joined (#1633).
            let is_null = |var: &str| {
                matches!(
                    record.get(var),
                    Some(Value::Null | Value::Property(PropertyValue::Null))
                )
            };
            if is_null(&self.source_var) || is_null(&self.target_var) {
                continue;
            }
            let source_id = record.get(&self.source_var)
                .and_then(|v| v.node_id())
                .ok_or_else(|| ExecutionError::RuntimeError("shortestPath source not a node".to_string()))?;
            let target_id = record.get(&self.target_var)
                .and_then(|v| v.node_id())
                .ok_or_else(|| ExecutionError::RuntimeError("shortestPath target not a node".to_string()))?;

            // BFS to find shortest path(s)
            let paths = self.bfs_shortest(store, source_id, target_id, type_filter);

            if self.all_paths {
                for path in paths {
                    let mut new_record = record.clone();
                    if let Some(ref pv) = self.path_var {
                        new_record.bind(pv.clone(), Value::Path {
                            nodes: path.0,
                            edges: path.1,
                        });
                    }
                    all_results.push(new_record);
                }
            } else if let Some(path) = paths.into_iter().next() {
                let mut new_record = record.clone();
                if let Some(ref pv) = self.path_var {
                    new_record.bind(pv.clone(), Value::Path {
                        nodes: path.0,
                        edges: path.1,
                    });
                }
                all_results.push(new_record);
            }
        }

        self.results = all_results.into_iter();
        self.executed = true;
        Ok(())
    }

    /// Every shortest path from `source` to `target`, or one of them.
    ///
    /// # What this replaced, and why it timed out
    ///
    /// The previous implementation carried a full `Vec<NodeId>` and
    /// `Vec<EdgeId>` on every queue entry and — for `allShortestPaths` —
    /// **disabled the visited set entirely**:
    ///
    /// ```text
    /// if !visited.contains(&next_node) || self.all_paths {
    ///     if !self.all_paths { visited.insert(next_node); }
    /// ```
    ///
    /// So it enumerated every *walk* of length ≤ d rather than every shortest
    /// path, cloning both path vectors at each expansion, and materialised a
    /// full `Edge` per incident edge to read its type. On LDBC with the
    /// endpoints three hops apart and an average undirected degree around 41,
    /// that is on the order of 41³ ≈ 69,000 walks, each enumerating ~900
    /// incident edges as owned `Edge` objects. It did not finish inside 120 s
    /// (#516).
    ///
    /// # What this does
    ///
    /// The textbook two-phase approach:
    ///
    /// 1. **A level BFS** that records, for each node, its distance and *all*
    ///    predecessors that reach it at that distance — a shortest-path DAG.
    ///    Each node is expanded once, so this is O(V + E), and it stops at the
    ///    level where the target appears.
    /// 2. **Backtracking** from the target through that DAG to enumerate
    ///    paths. The cost is proportional to the paths actually returned
    ///    rather than to the walks that might have led anywhere.
    ///
    /// Neighbours come from the allocation-free visitor with the edge type
    /// filtered on its interned id, so an incident edge of the wrong type
    /// costs a comparison rather than an `Edge` clone (#520).
    /// Neighbours as seen from the *target* end, for the backward half of a
    /// bidirectional search.
    ///
    /// The reversal is the whole correctness of that search. Walking backwards
    /// from the target of `(a)-[:R*]->(b)` means following edges that point
    /// *into* the current node, so `Outgoing` and `Incoming` swap. `Both` is
    /// its own mirror and does not.
    fn for_each_neighbor_reverse(
        &self,
        node: NodeId,
        type_ids: Option<&[u16]>,
        store: &GraphStore,
        mut visit: impl FnMut(NodeId, crate::graph::EdgeId),
    ) {
        match self.direction {
            Direction::Outgoing => store.for_each_incoming_neighbor(node, type_ids, &mut visit),
            Direction::Incoming => store.for_each_outgoing_neighbor(node, type_ids, &mut visit),
            Direction::Both => {
                store.for_each_outgoing_neighbor(node, type_ids, &mut visit);
                store.for_each_incoming_neighbor(node, type_ids, &mut visit);
            }
        }
    }

    /// Bidirectional BFS for the single-shortest-path case.
    ///
    /// A one-sided BFS explores on the order of `b^d` nodes; searching from
    /// both ends and meeting in the middle explores `2 * b^(d/2)`. On LDBC
    /// FinBench SF10 -- 6.2M TRANSFER edges, high fan-out --
    /// `shortestPath((a1)-[:TRANSFER*]-(a2))` took 541 ms one-sided against
    /// Neo4j's 14 ms, which is that exponent difference and nothing else.
    ///
    /// Only for `shortestPath`, not `allShortestPaths`. Enumerating *every*
    /// shortest path from a two-sided search means stitching two predecessor
    /// DAGs at every meeting point, and getting that subtly wrong yields
    /// missing paths rather than slow ones. `all_paths` keeps the one-sided
    /// walk, which is already correct.
    ///
    /// Termination is the part worth reading. It does **not** stop at the
    /// first meeting: an alternating level-synchronous search can meet on a
    /// node that is not on any shortest path. It tracks the best total seen
    /// and keeps expanding while `depth_f + depth_b < best`, which is the
    /// point past which no shorter path can still exist.
    fn bfs_shortest_bidirectional(
        &self,
        store: &GraphStore,
        source: NodeId,
        target: NodeId,
        type_ids: Option<&[u16]>,
    ) -> Option<(Vec<NodeId>, Vec<crate::graph::EdgeId>)> {
        use rustc_hash::FxHashMap;

        let mut dist_f: FxHashMap<NodeId, u32> = FxHashMap::default();
        let mut dist_b: FxHashMap<NodeId, u32> = FxHashMap::default();
        // (predecessor, edge that reached this node)
        let mut pred_f: FxHashMap<NodeId, (NodeId, crate::graph::EdgeId)> = FxHashMap::default();
        let mut pred_b: FxHashMap<NodeId, (NodeId, crate::graph::EdgeId)> = FxHashMap::default();
        dist_f.insert(source, 0);
        dist_b.insert(target, 0);

        let mut frontier_f = vec![source];
        let mut frontier_b = vec![target];
        let (mut depth_f, mut depth_b) = (0u32, 0u32);
        let mut best: Option<(u32, NodeId)> = None;

        while !frontier_f.is_empty() && !frontier_b.is_empty() {
            if let Some((b, _)) = best {
                if depth_f + depth_b >= b {
                    break;
                }
            }
            // Expand the cheaper side, which is what keeps the exponent halved
            // on graphs whose fan-out differs by direction.
            let forward = frontier_f.len() <= frontier_b.len();
            let mut next = Vec::new();
            if forward {
                depth_f += 1;
                for &current in &frontier_f {
                    self.for_each_neighbor(current, type_ids, store, |nb, eid| {
                        if !dist_f.contains_key(&nb) {
                            dist_f.insert(nb, depth_f);
                            pred_f.insert(nb, (current, eid));
                            next.push(nb);
                        }
                        if let Some(&db) = dist_b.get(&nb) {
                            let total = depth_f + db;
                            if best.is_none_or(|(b, _)| total < b) {
                                best = Some((total, nb));
                            }
                        }
                    });
                }
                frontier_f = next;
            } else {
                depth_b += 1;
                for &current in &frontier_b {
                    self.for_each_neighbor_reverse(current, type_ids, store, |nb, eid| {
                        if !dist_b.contains_key(&nb) {
                            dist_b.insert(nb, depth_b);
                            pred_b.insert(nb, (current, eid));
                            next.push(nb);
                        }
                        if let Some(&df) = dist_f.get(&nb) {
                            let total = df + depth_b;
                            if best.is_none_or(|(b, _)| total < b) {
                                best = Some((total, nb));
                            }
                        }
                    });
                }
                frontier_b = next;
            }
        }

        let (_, meet) = best?;

        // source -> meet, walking `pred_f` back and reversing.
        let mut nodes = vec![meet];
        let mut edges: Vec<crate::graph::EdgeId> = Vec::new();
        let mut cur = meet;
        while cur != source {
            let (parent, eid) = *pred_f.get(&cur)?;
            nodes.push(parent);
            edges.push(eid);
            cur = parent;
        }
        nodes.reverse();
        edges.reverse();

        // meet -> target, walking `pred_b` forward; it already points that way.
        let mut cur = meet;
        while cur != target {
            let (nextn, eid) = *pred_b.get(&cur)?;
            nodes.push(nextn);
            edges.push(eid);
            cur = nextn;
        }
        Some((nodes, edges))
    }

    fn bfs_shortest(
        &self,
        store: &GraphStore,
        source: NodeId,
        target: NodeId,
        type_ids: Option<&[u16]>,
    ) -> Vec<(Vec<NodeId>, Vec<crate::graph::EdgeId>)> {
        if source == target {
            return vec![(vec![source], vec![])];
        }
        if !self.all_paths {
            return self
                .bfs_shortest_bidirectional(store, source, target, type_ids)
                .into_iter()
                .collect();
        }

        // Phase 1: level BFS building the shortest-path DAG.
        let mut dist: rustc_hash::FxHashMap<NodeId, u32> = rustc_hash::FxHashMap::default();
        let mut preds: rustc_hash::FxHashMap<NodeId, Vec<(NodeId, crate::graph::EdgeId)>> =
            rustc_hash::FxHashMap::default();
        dist.insert(source, 0);

        let mut frontier = vec![source];
        let mut depth = 0u32;
        let mut reached = false;

        while !frontier.is_empty() && !reached {
            depth += 1;
            let mut next = Vec::new();
            for &current in &frontier {
                self.for_each_neighbor(current, type_ids, store, |neighbour, edge_id| {
                    match dist.get(&neighbour) {
                        None => {
                            dist.insert(neighbour, depth);
                            preds.entry(neighbour).or_default().push((current, edge_id));
                            next.push(neighbour);
                            if neighbour == target {
                                reached = true;
                            }
                        }
                        // Another predecessor at the *same* distance is another
                        // shortest way in, and `allShortestPaths` wants it. A
                        // node already seen at a shorter distance is not.
                        Some(&d) if d == depth && self.all_paths => {
                            preds.entry(neighbour).or_default().push((current, edge_id));
                        }
                        _ => {}
                    }
                });
            }
            frontier = next;
        }

        if !reached {
            return Vec::new();
        }

        // Phase 2: walk the DAG backwards from the target.
        let mut results = Vec::new();
        let mut nodes_rev = vec![target];
        let mut edges_rev = Vec::new();
        self.collect_paths(
            target,
            source,
            &preds,
            &mut nodes_rev,
            &mut edges_rev,
            &mut results,
        );
        results
    }

    /// Depth-first backtrack through the predecessor DAG, emitting one path
    /// per distinct chain. Stops after the first path when only one is wanted.
    fn collect_paths(
        &self,
        current: NodeId,
        source: NodeId,
        preds: &rustc_hash::FxHashMap<NodeId, Vec<(NodeId, crate::graph::EdgeId)>>,
        nodes_rev: &mut Vec<NodeId>,
        edges_rev: &mut Vec<crate::graph::EdgeId>,
        results: &mut Vec<(Vec<NodeId>, Vec<crate::graph::EdgeId>)>,
    ) {
        if !self.all_paths && !results.is_empty() {
            return;
        }
        if current == source {
            let mut nodes: Vec<NodeId> = nodes_rev.clone();
            nodes.reverse();
            let mut edges: Vec<crate::graph::EdgeId> = edges_rev.clone();
            edges.reverse();
            results.push((nodes, edges));
            return;
        }
        let Some(parents) = preds.get(&current) else {
            return;
        };
        for &(parent, edge_id) in parents {
            nodes_rev.push(parent);
            edges_rev.push(edge_id);
            self.collect_paths(parent, source, preds, nodes_rev, edges_rev, results);
            nodes_rev.pop();
            edges_rev.pop();
            if !self.all_paths && !results.is_empty() {
                return;
            }
        }
    }
}

impl PhysicalOperator for ShortestPathOperator {
    fn live_read(&self) -> Option<LiveRead<'_>> {
        Some(LiveRead::Drained)
    }

    fn estimate_rows(&self, store: &GraphStore, children: &[Option<f64>]) -> Option<f64> {
        let input = children.first().copied().flatten()?;
        let (rows, _, _) = crate::query::executor::algo_cost::estimate_shortest_path(
            store,
            None,
            input,
            &self.edge_types,
            self.all_paths,
            None,
        );
        Some(rows)
    }

    fn estimate_self_work(&self, store: &GraphStore, children: &[Option<f64>], own_rows: f64) -> f64 {
        let Some(input) = children.first().copied().flatten() else {
            return own_rows;
        };
        let (_, work, _) = crate::query::executor::algo_cost::estimate_shortest_path(
            store,
            None,
            input,
            &self.edge_types,
            self.all_paths,
            None,
        );
        work
    }

    // A write beneath this operator refused with "requires mutable store
    // access", because the default `next_mut` delegates to `next` and `next`
    // reads its input read-only. Shared body rather than a second, mutable copy
    // of this operator's own logic -- see `drain_input_for_write` (#870).
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        drain_input_for_write(&mut self.input, store, tenant_id)?;
        self.next(store)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    /// Without this, EXPLAIN and PROFILE rendered a shortest-path plan as
    /// `Unknown` — the operator inherited the trait's default. A plan nobody
    /// can read is a plan nobody profiles, which is how #516 went unexamined.
    fn describe(&self) -> OperatorDescription {
        let kind = if self.all_paths { "AllShortestPaths" } else { "ShortestPath" };
        let types = if self.edge_types.is_empty() {
            String::new()
        } else {
            format!(":{}", self.edge_types.join("|"))
        };
        OperatorDescription {
            name: kind.to_string(),
            details: format!(
                "({})-[{}*]-({}), {:?}",
                self.source_var, types, self.target_var, self.direction
            ),
            children: vec![self.input.describe()],
        }
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if !self.executed {
            self.execute_all(store)?;
        }
        Ok(self.results.next())
    }

    fn next_batch(&mut self, store: &GraphStore, batch_size: usize) -> ExecutionResult<Option<RecordBatch>> {
        if !self.executed {
            self.execute_all(store)?;
        }
        let mut records = Vec::new();
        for _ in 0..batch_size {
            match self.results.next() {
                Some(r) => records.push(r),
                None => break,
            }
        }
        if records.is_empty() { Ok(None) } else { Ok(Some(RecordBatch { records, columns: vec![], plan_hash: None })) }
    }

    fn reset(&mut self) {
        self.input.reset();
        self.executed = false;
        self.results = Vec::new().into_iter();
    }
}

// ============================================================================
// WITH BARRIER OPERATOR
// ============================================================================

/// ExpandInto operator: checks whether an edge exists between two already-bound endpoints.
///
/// Unlike ExpandOperator (which fans out from one bound node to discover new neighbors),
/// ExpandInto takes a record where BOTH source and target are already bound, and emits
/// it once per connecting edge (with the edge optionally bound); with none, the record is
/// filtered out.
///
/// Once per edge, not once: two parallel `KNOWS` between `a` and `b` are two matches of
/// `(a)-[r:KNOWS]->(b)`, and an enumerated plan that closed a pattern with this operator
/// returned one row where every other plan returned two (#1616).
pub struct ExpandIntoOperator {
    input: OperatorBox,
    source_binding: String,
    target_binding: String,
    edge_type: Option<String>,
    edge_binding: Option<String>,
    /// The current input record and the edges still to emit it with.
    pending: Option<(Record, std::vec::IntoIter<crate::graph::EdgeId>)>,
    /// The named subgraph this check is confined to (#337).
    subgraph: Option<SubgraphScopeRef>,
}

impl ExpandIntoOperator {
    pub fn new(
        input: OperatorBox,
        source_binding: String,
        target_binding: String,
        edge_type: Option<String>,
        edge_binding: Option<String>,
    ) -> Self {
        Self {
            input,
            source_binding,
            target_binding,
            edge_type,
            edge_binding,
            pending: None,
            subgraph: None,
        }
    }
}

impl PhysicalOperator for ExpandIntoOperator {
    fn live_read(&self) -> Option<LiveRead<'_>> {
        Some(LiveRead::Edges {
            types: self.edge_type.as_slice(),
            labels: &[],
            properties: Vec::new(),
        })
    }

    fn restrict_to_subgraph(&mut self, scope: &SubgraphScopeRef) -> bool {
        self.subgraph = Some(std::sync::Arc::clone(scope));
        true
    }

    // A write beneath this operator refused with "requires mutable store
    // access", because the default `next_mut` delegates to `next` and `next`
    // reads its input read-only. Shared body rather than a second, mutable copy
    // of this operator's own logic -- see `drain_input_for_write` (#870).
    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        drain_input_for_write(&mut self.input, store, tenant_id)?;
        self.next(store)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        loop {
            if let Some((record, edges)) = &mut self.pending {
                if let Some(edge_id) = edges.next() {
                    let mut new_record = record.clone();
                    if let Some(ref edge_var) = self.edge_binding {
                        // Try full Edge first, fall back to edge_type_ids for stubs
                        if let Some(edge) = store.get_edge(edge_id) {
                            new_record.bind(
                                edge_var.clone(),
                                Value::EdgeRef(edge_id, edge.source, edge.target, edge.edge_type.clone()),
                            );
                        } else if let Some(edge_type) = store.get_edge_type(edge_id) {
                            let (s, t) = (
                                record.get(&self.source_binding).and_then(|v| v.node_id()),
                                record.get(&self.target_binding).and_then(|v| v.node_id()),
                            );
                            if let (Some(s), Some(t)) = (s, t) {
                                new_record.bind(edge_var.clone(), Value::EdgeRef(edge_id, s, t, edge_type));
                            }
                        }
                    }
                    return Ok(Some(new_record));
                }
                self.pending = None;
            }

            let record = match self.input.next(store)? {
                Some(r) => r,
                None => return Ok(None),
            };

            let source_id = record.get(&self.source_binding)
                .and_then(|v| v.node_id())
                .ok_or_else(|| ExecutionError::VariableNotFound(self.source_binding.clone()))?;

            let target_id = record.get(&self.target_binding)
                .and_then(|v| v.node_id())
                .ok_or_else(|| ExecutionError::VariableNotFound(self.target_binding.clone()))?;

            let et = self.edge_type.as_ref().map(|t| EdgeType::new(t.as_str()));
            let mut edges = store.edges_between(source_id, target_id, et.as_ref());
            if let Some(scope) = &self.subgraph {
                edges.retain(|e| scope.contains_edge(store, *e));
            }
            // None -- the record is filtered out, and the next one tried.
            if !edges.is_empty() {
                self.pending = Some((record, edges.into_iter()));
            }
        }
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
                columns: Vec::new(),
                plan_hash: None,
            }))
        }
    }

    fn reset(&mut self) {
        self.pending = None;
        self.input.reset();
    }

    fn describe(&self) -> OperatorDescription {
        let type_str = self.edge_type.as_deref().unwrap_or("*");
        OperatorDescription {
            name: "ExpandInto".to_string(),
            details: format!("({})--[:{}]-->({})", self.source_binding, type_str, self.target_binding),
            children: vec![self.input.describe()],
        }
    }
}

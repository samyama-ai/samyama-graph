//! Anchor and index selection, cost estimates and constant folding.
//!
//! Split out of `planner.rs` (#2001); its public items are re-exported there.

use super::*;

/// Propagate node labels and inline properties for variables shared across multiple
/// MATCH clauses (planned independently and later joined on the shared variable).
/// If a variable is typed or constrained in one clause but referenced bare (e.g.
/// `(m)`) in another, copy the known labels/properties over so the second clause's
/// scan can also be narrowed/indexed instead of falling back to an all-nodes scan.
/// Safe because the same variable name within a query always refers to the same
/// node, so any constraint declared for it anywhere already applies everywhere.
pub(super) fn propagate_shared_variable_labels(clauses: &[MatchClause]) -> Vec<MatchClause> {
    fn record_node(
        var_labels: &mut HashMap<String, Vec<Label>>,
        var_properties: &mut HashMap<String, HashMap<String, PropertyValue>>,
        node: &NodePattern,
    ) {
        let var = match &node.variable {
            Some(v) => v,
            None => return,
        };
        if !node.labels.is_empty() {
            var_labels.entry(var.clone()).or_insert_with(|| node.labels.clone());
        }
        if let Some(props) = &node.properties {
            let entry = var_properties.entry(var.clone()).or_default();
            for (k, v) in props {
                entry.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
    }

    fn enrich_node(
        var_labels: &HashMap<String, Vec<Label>>,
        var_properties: &HashMap<String, HashMap<String, PropertyValue>>,
        node: &mut NodePattern,
    ) {
        let var = match &node.variable {
            Some(v) => v.clone(),
            None => return,
        };
        if node.labels.is_empty() {
            if let Some(labels) = var_labels.get(&var) {
                node.labels = labels.clone();
            }
        }
        if let Some(known_props) = var_properties.get(&var) {
            let existing = node.properties.get_or_insert_with(HashMap::new);
            for (k, v) in known_props {
                existing.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
    }

    let mut var_labels: HashMap<String, Vec<Label>> = HashMap::new();
    let mut var_properties: HashMap<String, HashMap<String, PropertyValue>> = HashMap::new();

    for clause in clauses {
        for path in &clause.pattern.paths {
            record_node(&mut var_labels, &mut var_properties, &path.start);
            for seg in &path.segments {
                record_node(&mut var_labels, &mut var_properties, &seg.node);
            }
        }
    }

    if var_labels.is_empty() && var_properties.is_empty() {
        return clauses.to_vec();
    }

    let mut result: Vec<MatchClause> = clauses.to_vec();
    for clause in &mut result {
        for path in &mut clause.pattern.paths {
            enrich_node(&var_labels, &var_properties, &mut path.start);
            for seg in &mut path.segments {
                enrich_node(&var_labels, &var_properties, &mut seg.node);
            }
        }
    }
    result
}

/// A `PointIndexScan` for `var` when one of `preds` confines a property of
/// `var` that a point index covers under one of its labels (#1618). The
/// predicate is left where it is, so the scan can only narrow the work.
pub(super) fn point_index_scan(
    var: &str,
    labels: &[Label],
    preds: &[Expression],
    store: &GraphStore,
) -> Option<OperatorBox> {
    if store.point_index.is_empty() {
        return None;
    }
    for pred in preds.iter().flat_map(flatten_and_predicates) {
        let Some((property, region)) = crate::query::executor::point_ops::spatial_region(var, &pred, store) else { continue };
        for label in labels {
            if store.point_index.name_for(label.as_str(), &property).is_some() {
                return Some(Box::new(crate::query::executor::point_ops::PointIndexScanOperator::new(
                    var.to_string(),
                    label.clone(),
                    property,
                    region,
                )));
            }
        }
    }
    None
}

/// A single-node `MATCH (n:L) RETURN ... ORDER BY point.distance(n.p, c)
/// LIMIT k` that a point index on `:L(p)` can answer from its k nearest
/// (#2255). Found from the whole query, because the scan choice that uses it
/// never sees the ORDER BY or the LIMIT.
#[derive(Debug, Clone)]
pub(super) struct NearestTopK {
    var: String,
    label: Label,
    property: String,
    centre: (f64, f64, bool),
    k: usize,
}

/// The nearest-first scan a query can start from, or `None`.
///
/// Declined unless every row the label scan would produce reaches the sort, so
/// the index's k nearest are a superset of the rows the `LIMIT` keeps:
///
/// * one MATCH, not OPTIONAL, of one node with one label and no inline
///   properties -- a filter, a join or a second label would drop some of the
///   k nearest and leave fewer than k rows;
/// * nothing else in the query: no WHERE, WITH, UNWIND, CALL, UNION or write.
///   The check compares against an empty query, so a clause added to the AST
///   later is declined until someone decides it is safe;
/// * no DISTINCT and no aggregate in RETURN, which would change the row count
///   between the scan and the sort;
/// * the first ORDER BY key is ascending `point.distance(n.p, c)` with `c`
///   constant, written out or through its RETURN alias. Later keys are fine:
///   the scan includes every node tied with the k-th;
/// * the index holds at least `SKIP + LIMIT` points. With fewer, a node with
///   no point -- a null distance, sorted last -- would be in the answer and
///   not in the index.
///
/// A node whose `p` is not a point at all is not in the index, and the scan
/// never meets it. Over the whole label `point.distance` raises an error on
/// such a node; through the index the query answers. The spatial predicate
/// scan above has the same property.
pub(super) fn nearest_top_k(query: &Query, store: &GraphStore) -> Option<NearestTopK> {
    if store.point_index.is_empty() {
        return None;
    }
    let first = query.order_by.as_ref()?.items.first()?;
    if !first.ascending {
        return None;
    }
    let k = query.skip.unwrap_or(0).checked_add(query.limit?)?;
    if k == 0 {
        return None;
    }
    let ret = query.return_clause.as_ref()?;
    if ret.distinct {
        return None;
    }
    let [mc] = query.match_clauses.as_slice() else { return None };
    let [path] = mc.pattern.paths.as_slice() else { return None };
    if mc.optional || !path.segments.is_empty() || path.path_variable.is_some() || path.path_type != PathType::Normal {
        return None;
    }
    let node = &path.start;
    let var = node.variable.clone()?;
    let [label] = node.labels.as_slice() else { return None };
    if node.properties.as_ref().is_some_and(|p| !p.is_empty())
        || node.property_exprs.as_ref().is_some_and(|p| !p.is_empty())
    {
        return None;
    }
    let mut counter = 0usize;
    if ret.items.iter().any(|i| !extract_nested_aggregates(&i.expression, &mut counter).1.is_empty()) {
        return None;
    }
    let mut rest = query.clone();
    rest.match_clauses.clear();
    rest.return_clause = None;
    rest.order_by = None;
    rest.limit = None;
    rest.skip = None;
    rest.clauses.clear();
    rest.params.clear();
    rest.hints.clear();
    rest.plan_options = PlanOptions::default();
    rest.explain = false;
    rest.profile = false;
    rest.plan_json = false;
    if rest != Query::new() {
        return None;
    }
    // `ORDER BY d` where the RETURN wrote `point.distance(...) AS d`.
    let key = match &first.expression {
        Expression::Variable(a) => ret
            .items
            .iter()
            .find(|i| i.alias.as_deref() == Some(a.as_str()))
            .map_or(&first.expression, |i| &i.expression),
        e => e,
    };
    let (property, centre) = crate::query::executor::point_ops::distance_sort_key(&var, key, store)?;
    let held = store.point_index.with(label.as_str(), &property, |i| i.len())?;
    if held < k {
        return None;
    }
    Some(NearestTopK { var, label: label.clone(), property, centre, k })
}

impl QueryPlanner {
    /// The nearest-first scan `nearest_top_k` found, if it is for `var` and
    /// nothing is left to filter it.
    pub(super) fn nearest_scan(&self, var: &str, preds: &[Expression]) -> Option<OperatorBox> {
        if !preds.is_empty() {
            return None;
        }
        let mut slot = self.nearest.lock().unwrap();
        if !slot.as_ref().is_some_and(|n| n.var == var) {
            return None;
        }
        let n = slot.take()?;
        Some(Box::new(crate::query::executor::point_ops::PointNearestScanOperator::new(n.var, n.label, n.property, n.centre, n.k)))
    }
}

/// What remains of a closing segment after a fused cyclic close bound it
/// (#1614): a filter on the closing relationship's inline properties, if any.
pub(super) struct FusedCloseSegment {
    pub(super) edge_predicate: Option<Expression>,
}

/// The same path read from its end: directions flipped, nodes shifted one
/// segment along. The pairs it matches are the ones the written path matches.
pub(super) fn reversed_path(p: &PathPattern) -> PathPattern {
    let mut out = p.clone();
    out.start = p.segments.last().map(|s| s.node.clone()).unwrap_or_else(|| p.start.clone());
    out.segments = (0..p.segments.len())
        .rev()
        .map(|k| {
            let mut edge = p.segments[k].edge.clone();
            edge.direction = match edge.direction {
                Direction::Outgoing => Direction::Incoming,
                Direction::Incoming => Direction::Outgoing,
                Direction::Both => Direction::Both,
            };
            let node = if k == 0 { p.start.clone() } else { p.segments[k - 1].node.clone() };
            PathSegment { edge, node }
        })
        .collect();
    out
}

/// A single node within a path pattern, resolved to a concrete variable name
/// (anonymous nodes get an auto-generated `_anon_N` name). Used by anchor
/// selection to consider indexing/scanning any node in the pattern, not just
/// the first one written.
pub(super) struct PathNodeRef {
    pub(super) var: String,
    pub(super) labels: Vec<Label>,
    pub(super) properties: Option<HashMap<String, PropertyValue>>,
}

/// Flip a comparison operator to normalize a reversed-operand predicate.
/// E.g. `5 < n.age` is equivalent to `n.age > 5`, so `Lt` flips to `Gt`.
/// A literal, or `+`, `-`, `*` over literals, folded to its value (#1482).
///
/// Parameters arrive as literals, so `p.id < $k + 50` reaches the planner as
/// `Integer(k) + Integer(50)`: a constant the index could use, written as an
/// expression it could not. Only integer and float arithmetic, with integer
/// overflow declining rather than wrapping; anything else is `None` and the
/// predicate stays what it was.
pub(super) fn fold_constant(expr: &Expression) -> Option<PropertyValue> {
    match expr {
        Expression::Literal(v) => Some(v.clone()),
        Expression::Binary { left, op, right }
            if matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) =>
        {
            let (l, r) = (fold_constant(left)?, fold_constant(right)?);
            use PropertyValue::{Float, Integer};
            Some(match (l, r) {
                (Integer(a), Integer(b)) => Integer(match op {
                    BinaryOp::Add => a.checked_add(b)?,
                    BinaryOp::Sub => a.checked_sub(b)?,
                    _ => a.checked_mul(b)?,
                }),
                (a, b) => {
                    let f = |v: PropertyValue| match v {
                        Integer(i) => Some(i as f64),
                        Float(x) => Some(x),
                        _ => None,
                    };
                    let (a, b) = (f(a)?, f(b)?);
                    Float(match op {
                        BinaryOp::Add => a + b,
                        BinaryOp::Sub => a - b,
                        _ => a * b,
                    })
                }
            })
        }
        _ => None,
    }
}

/// The opposite end of a range index scan on `var.property`, from another
/// conjunct in `preds` (#1482). `scan_op` is the scan's own, already-normalised
/// op; `skip` is the conjunct it came from.
///
/// The returned bound is **inclusive and widened across the numeric tie**,
/// because the conjunct keeps its filter and the bound may only drop rows that
/// filter drops. `PropertyValue::cmp` orders `Integer(n)` just below
/// `Float(n as f64)`, so an upper bound of `150` is taken as `150.0` (the
/// larger of the pair) and a lower bound of `100.0` as `100`. Declines a value
/// in a different type bucket from the scan's own -- the B-tree orders buckets,
/// not values, across them -- and an integer too large for an `f64` to hold
/// exactly.
pub(super) fn range_other_end(
    var: &str,
    property: &str,
    scan_op: &BinaryOp,
    scan_value: &PropertyValue,
    preds: &[Expression],
    skip: usize,
) -> Option<OtherEnd> {
    use PropertyValue::{Float, Integer};
    let numeric = |v: &PropertyValue| matches!(v, Integer(_) | Float(_));
    let same_bucket = |v: &PropertyValue| {
        (numeric(v) && numeric(scan_value))
            || std::mem::discriminant(v) == std::mem::discriminant(scan_value)
    };
    let want_upper = matches!(scan_op, BinaryOp::Gt | BinaryOp::Ge);
    let want_lower = matches!(scan_op, BinaryOp::Lt | BinaryOp::Le);
    if !(want_upper || want_lower) {
        return None;
    }
    for (i, pred) in preds.iter().enumerate() {
        if i == skip {
            continue;
        }
        let Expression::Binary { left, op, right } = pred else { continue };
        let (op, value) = match (left.as_ref(), right.as_ref()) {
            (Expression::Property { variable, property: p }, other)
                if variable == var && p == property =>
            {
                (op.clone(), fold_constant(other))
            }
            (other, Expression::Property { variable, property: p })
                if variable == var && p == property =>
            {
                (flip_comparison_op(op), fold_constant(other))
            }
            _ => continue,
        };
        let Some(value) = value else { continue };
        if !same_bucket(&value) {
            continue;
        }
        match op {
            BinaryOp::Lt | BinaryOp::Le if want_upper => {
                let Some(hi) = numeric_tie_end(&value, true) else { continue };
                return Some(OtherEnd::AtMost(hi));
            }
            BinaryOp::Gt | BinaryOp::Ge if want_lower => {
                let Some(lo) = numeric_tie_end(&value, false) else { continue };
                return Some(OtherEnd::AtLeast(lo));
            }
            _ => {}
        }
    }
    None
}

pub(super) fn flip_comparison_op(op: &BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::Le => BinaryOp::Ge,
        BinaryOp::Ge => BinaryOp::Le,
        other => other.clone(),
    }
}

/// Find a predicate in `preds` usable as an index lookup for `var`, matching
/// either operand order (`var.prop OP literal` or `literal OP var.prop`).
/// Returns the predicate's index within `preds` plus the matched label,
/// property, normalized operator, and literal value.
/// Find an `id(var) = <literal>` or `id(var) IN [...]` predicate.
///
/// Returns the predicate's position and the node ids it pins, so the caller
/// can drop it and scan those ids directly.
///
/// `id()` is unique by construction, so this needs no cost model and no
/// statistics: the predicate selects at most one node per literal. Without it
/// `MATCH (n) WHERE id(n) = 5` lowered to a full label scan plus a filter, and
/// `shortestPath((a)-[:KNOWS*]-(b)) WHERE id(a) = 1 AND id(b) = 3500` ran
/// ~1000x slower than the same query written with inline properties (#538).
pub(super) fn find_id_predicate(var: &str, preds: &[Expression]) -> Option<(usize, Vec<crate::graph::NodeId>)> {
    /// `id(x)` applied to exactly this variable.
    fn is_id_of(expr: &Expression, var: &str) -> bool {
        matches!(
            expr,
            Expression::Function { name, args, .. }
                if name.eq_ignore_ascii_case("id")
                    && args.len() == 1
                    && matches!(&args[0], Expression::Variable(v) if v == var)
        )
    }

    fn as_node_id(value: &PropertyValue) -> Option<crate::graph::NodeId> {
        match value {
            // Negative ids cannot exist, and `as u64` would wrap one into a
            // very large positive id that matches nothing slowly.
            PropertyValue::Integer(i) if *i >= 0 => Some(crate::graph::NodeId::new(*i as u64)),
            _ => None,
        }
    }

    for (i, pred) in preds.iter().enumerate() {
        let Expression::Binary { left, op, right } = pred else {
            continue;
        };
        // Accept the literal on either side: `id(n) = 5` and `5 = id(n)`.
        let literal = match (left.as_ref(), right.as_ref()) {
            (l, Expression::Literal(v)) if is_id_of(l, var) => Some(v),
            (Expression::Literal(v), r) if is_id_of(r, var) => Some(v),
            _ => None,
        };
        let Some(literal) = literal else { continue };

        match op {
            BinaryOp::Eq => {
                if let Some(id) = as_node_id(literal) {
                    return Some((i, vec![id]));
                }
            }
            BinaryOp::In => {
                if let PropertyValue::Array(items) = literal {
                    let ids: Vec<crate::graph::NodeId> = items.iter().filter_map(as_node_id).collect();
                    // Only if every element was a usable id -- dropping one
                    // silently would lose rows.
                    if !ids.is_empty() && ids.len() == items.len() {
                        return Some((i, ids));
                    }
                }
            }
            _ => {}
        }
    }
    None
}

/// An `IndexScan` for an inline property, when one of the node's labels has an
/// index on it.
///
/// The property filter stays above this regardless: an index answers one
/// equality, and a pattern may carry several inline properties. Narrowing the
/// scan is the win; the filter still decides correctness.
pub(super) fn inline_index_scan(
    var: &str,
    labels: &[Label],
    properties: Option<&HashMap<String, PropertyValue>>,
    store: &GraphStore,
) -> Option<OperatorBox> {
    let props = properties?;
    if props.is_empty() || labels.is_empty() {
        return None;
    }
    // Deterministic: a pattern with two indexed properties must plan the same
    // way on every run, and `HashMap` iteration order does not.
    let mut keys: Vec<&String> = props.keys().collect();
    keys.sort();
    for label in labels {
        for key in &keys {
            if store.property_index.has_index(label, key) {
                return Some(Box::new(IndexScanOperator::new(
                    var.to_string(),
                    label.clone(),
                    (*key).clone(),
                    BinaryOp::Eq,
                    props[*key].clone(),
                )) as OperatorBox);
            }
        }
    }
    None
}

pub(super) fn find_index_predicate(
    var: &str,
    labels: &[Label],
    preds: &[Expression],
    store: &GraphStore,
) -> Option<(usize, Label, String, BinaryOp, PropertyValue)> {
    for (i, pred) in preds.iter().enumerate() {
        if let Expression::Binary { left, op, right } = pred {
            let matched = match (left.as_ref(), right.as_ref()) {
                (Expression::Property { variable, property }, Expression::Literal(val)) if variable == var => {
                    Some((property.clone(), op.clone(), val.clone()))
                }
                (Expression::Literal(val), Expression::Property { variable, property }) if variable == var => {
                    Some((property.clone(), flip_comparison_op(op), val.clone()))
                }
                _ => None,
            };
            if let Some((property, norm_op, val)) = matched {
                if matches!(norm_op, BinaryOp::Eq | BinaryOp::Gt | BinaryOp::Ge | BinaryOp::Lt | BinaryOp::Le) {
                    for label in labels {
                        if store.property_index.has_index(label, &property) {
                            return Some((i, label.clone(), property, norm_op, val));
                        }
                    }
                }
            }
        }
    }
    None
}

/// Choose the cheapest node in a path pattern to anchor the scan at: prefer a
/// node with an indexable predicate (cost ~= label cardinality * selectivity),
/// falling back to plain label-scan cardinality, and finally an all-nodes scan
/// for label-free nodes. Ties favor the earliest (first-written) node so
/// behavior is unchanged when no node is strictly cheaper than the start.
/// What the anchor scan reads, and how many rows survive its own predicates.
///
/// These are different numbers and conflating them is what made anchor
/// selection pick the wrong end. A `Tag {name: "…"}` with no index on `name`
/// must **read** all 16,080 tags, but it **emits** one — and it is the emitted
/// row count that every subsequent expand multiplies.
pub(super) fn anchor_cardinality(
    node: &PathNodeRef,
    path_preds: &[Expression],
    store: &GraphStore,
) -> (f64, f64) {
    let stats = store.statistics();

    let mut candidates: Vec<Expression> = Vec::new();
    if let Some(props) = &node.properties {
        for (prop_name, prop_value) in props {
            candidates.push(Expression::Binary {
                left: Box::new(Expression::Property {
                    variable: node.var.clone(),
                    property: prop_name.clone(),
                }),
                op: BinaryOp::Eq,
                right: Box::new(Expression::Literal(prop_value.clone())),
            });
        }
    }
    candidates.extend(path_preds.iter().cloned());

    // `id()` pins exactly one node per literal, whatever the label holds.
    if let Some((_, ids)) = find_id_predicate(&node.var, &candidates) {
        let n = ids.len() as f64;
        return (n, n);
    }

    if let Some((_, label, property, op, val)) =
        find_index_predicate(&node.var, &node.labels, &candidates, store)
    {
        // An indexed equality: ask the index how many nodes match rather than
        // estimating. `estimate_equality_selectivity` falls back to 10% when a
        // property has no statistics, which on a large label costed an index
        // lookup at a tenth of the label -- more than a full scan of a smaller
        // one -- and inverted the choice (#303). One probe at plan time also
        // makes a missing anchor cost 0, so the plan short-circuits.
        let exact = if matches!(op, BinaryOp::Eq) {
            store.property_index.indexed_equality_count(&label, &property, &val)
        } else {
            None
        };
        let rows = match exact {
            Some(n) => n as f64,
            None => {
                let base = stats.estimate_label_scan(&label) as f64;
                let selectivity = if matches!(op, BinaryOp::Eq) {
                    stats.estimate_equality_selectivity_for_value(&label, &property, &val)
                } else {
                    // From the histogram (#478): a range on a skewed property
                    // keeps anywhere from nothing to everything, and the fixed
                    // 0.3 costed both alike.
                    stats.estimate_comparison_selectivity(&label, &property, &op, &val).unwrap_or(0.3)
                };
                (base * selectivity).max(1.0)
            }
        };
        // An index read costs what it returns.
        return (rows, rows);
    }

    let Some(label) = node.labels.first() else {
        return (f64::MAX, f64::MAX);
    };
    let scan = stats.estimate_label_scan(label) as f64;

    // No index, so the scan reads the whole label -- but an equality on a
    // property still cuts what comes *out* of it, and that is what the rest of
    // the path multiplies.
    //
    // Both sources of equality count. Reading only the inline form made
    // `MATCH (org:Organisation) WHERE org.name = '…'` look like all 7,955
    // organisations while the identical `MATCH (org:Organisation {name: '…'})`
    // looked like one — the same query costed two ways depending on where the
    // author put the predicate. On LDBC IC11 that is the difference between
    // anchoring on one organisation and anchoring on a person whose two-hop
    // neighbourhood then has to be enumerated.
    let mut emitted = scan;
    let mut apply = |prop_name: &str, prop_value: &PropertyValue| {
        emitted *= stats.estimate_equality_selectivity_for_value(label, prop_name, prop_value);
    };
    if let Some(props) = &node.properties {
        for (prop_name, prop_value) in props {
            apply(prop_name, prop_value);
        }
    }
    for pred in path_preds {
        let Expression::Binary { left, op: BinaryOp::Eq, right } = pred else { continue };
        let (var, prop, value) = match (left.as_ref(), right.as_ref()) {
            (Expression::Property { variable, property }, Expression::Literal(v)) => (variable, property, v),
            (Expression::Literal(v), Expression::Property { variable, property }) => (variable, property, v),
            _ => continue,
        };
        if var == &node.var {
            apply(prop, value);
        }
    }
    (scan, emitted.max(1.0))
}

/// Rows out per row in, for one traversal step.
///
/// `forward` is the direction the pattern was written; anchoring elsewhere in
/// the path means traversing some segments against it, and the fan-out of an
/// edge type is not symmetric -- `HAS_CREATOR` is ~1 outgoing from a Post and
/// ~337 incoming to a Person.
pub(super) fn segment_fanout(
    segment: &crate::query::ast::PathSegment,
    from: &PathNodeRef,
    to: &PathNodeRef,
    forward: bool,
    store: &GraphStore,
) -> f64 {
    let catalog = store.catalog();
    let edge_types = &segment.edge.types;

    let step = |source: &PathNodeRef, target: &PathNodeRef, outgoing: bool| -> f64 {
        if edge_types.is_empty() {
            // No type named: fall back to the graph-wide average degree.
            return store.statistics().estimate_expand(None).max(1.0);
        }
        edge_types
            .iter()
            .map(|et| {
                if outgoing {
                    match source.labels.first() {
                        Some(l) => catalog.estimate_expand_out(l, et),
                        None => store.statistics().estimate_expand(Some(et)),
                    }
                } else {
                    match target.labels.first() {
                        Some(l) => catalog.estimate_expand_in(l, et),
                        None => store.statistics().estimate_expand(Some(et)),
                    }
                }
            })
            .sum::<f64>()
            .max(0.01)
    };

    let one_hop = match (&segment.edge.direction, forward) {
        (Direction::Outgoing, true) | (Direction::Incoming, false) => step(from, to, true),
        (Direction::Incoming, true) | (Direction::Outgoing, false) => step(to, from, false),
        // Undirected reads both adjacencies.
        (Direction::Both, _) => step(from, to, true) + step(to, from, false),
    };

    // A variable-length segment compounds: reaching depth k costs roughly
    // d + d^2 + … + d^k. Capped, because an unbounded `*` would otherwise
    // produce infinity and make every anchor look equally bad.
    match &segment.edge.length {
        None => one_hop,
        Some(length) => {
            let max_hops = length.max.unwrap_or(3).min(6) as i32;
            let mut total = 0.0;
            for hop in 1..=max_hops.max(1) {
                total += one_hop.powi(hop);
            }
            total.min(1e12)
        }
    }
}

/// `pinned_node_for` over the `WHERE` predicates, then over the target's inline
/// properties turned into the same equalities.
///
/// `(q:P {id: 7})` and `WHERE q.id = 7` pin the same node. Only the anchored
/// path tried the inline form; on a single-segment pattern the inline
/// properties were applied as a filter after the walk and never pinned, so the
/// operator expanded every candidate's neighbourhood instead of answering one
/// reachability question (#1199). The filter still runs either way: pinning
/// changes the plan, not the answer.
pub(super) fn pinned_target_for(
    var: &str,
    preds: &[Expression],
    inline: Option<&HashMap<String, PropertyValue>>,
    store: &GraphStore,
) -> Option<crate::graph::NodeId> {
    pinned_node_for(var, preds, store).or_else(|| {
        let inline: Vec<Expression> = inline?
            .iter()
            .map(|(k, v)| Expression::Binary {
                left: Box::new(Expression::Property {
                    variable: var.to_string(),
                    property: k.clone(),
                }),
                op: BinaryOp::Eq,
                right: Box::new(Expression::Literal(v.clone())),
            })
            .collect();
        pinned_node_for(var, &inline, store)
    })
}

/// Total intermediate rows for a plan anchored at `nodes[anchor]`.
///
/// The sum of every operator's output, not just the scan's. That distinction
/// is the whole point: anchoring LDBC IC6 on the person costs 1 row to start
/// and then 3,272 -> 409,960 -> 400,257, while anchoring on the tag costs
/// 16,080 rows to scan and almost nothing after it.
/// The single node a variable is pinned to, if the predicates pin it to one.
///
/// Resolved at plan time by asking the property index, so this only fires when
/// the pin is exact — an indexed equality matching exactly one node, or an
/// `id()` literal. A predicate that merely narrows the variable is not a pin,
/// and treating it as one would silently drop rows.
pub(super) fn pinned_node_for(
    var: &str,
    preds: &[Expression],
    store: &GraphStore,
) -> Option<crate::graph::NodeId> {
    if let Some((_, ids)) = find_id_predicate(var, preds) {
        if ids.len() == 1 {
            return Some(ids[0]);
        }
        return None;
    }
    for pred in preds {
        let Expression::Binary { left, op: BinaryOp::Eq, right } = pred else { continue };
        let (prop_var, prop_name, value) = match (left.as_ref(), right.as_ref()) {
            (Expression::Property { variable, property }, Expression::Literal(v)) => (variable, property, v),
            (Expression::Literal(v), Expression::Property { variable, property }) => (variable, property, v),
            _ => continue,
        };
        if prop_var != var {
            continue;
        }
        // Ask the index for the actual matches rather than estimating: a pin
        // has to be exactly one node, and an estimate cannot establish that.
        for label in store.catalog().label_counts.keys() {
            let Some(index) = store.property_index.get_index(label, prop_name) else { continue };
            let nodes = index.read().unwrap().get(value);
            if nodes.len() == 1 {
                return nodes.first().copied();
            }
            if !nodes.is_empty() {
                return None;
            }
        }
    }
    None
}

pub(super) fn estimate_path_cost(
    path: &PathPattern,
    nodes: &[PathNodeRef],
    anchor: usize,
    path_preds: &[Expression],
    store: &GraphStore,
) -> f64 {
    let (scan_rows, anchor_rows) = anchor_cardinality(&nodes[anchor], path_preds, store);
    if scan_rows == f64::MAX {
        return f64::MAX;
    }
    let mut total = scan_rows;

    // Backward toward earlier-written nodes, against the written direction.
    let mut rows = anchor_rows;
    for seg_idx in (0..anchor).rev() {
        rows = step_rows(
            rows,
            &path.segments[seg_idx],
            &nodes[seg_idx + 1],
            &nodes[seg_idx],
            false,
            path_preds,
            store,
        );
        total += rows;
        if !total.is_finite() {
            return f64::MAX;
        }
    }

    // Forward toward later-written nodes.
    let mut rows = anchor_rows;
    for seg_idx in anchor..path.segments.len() {
        rows = step_rows(
            rows,
            &path.segments[seg_idx],
            &nodes[seg_idx],
            &nodes[seg_idx + 1],
            true,
            path_preds,
            store,
        );
        total += rows;
        if !total.is_finite() {
            return f64::MAX;
        }
    }

    total
}

/// Rows after one traversal step, bounded by **both** ends.
///
/// A step cannot produce more rows than its destination can supply. Multiplying
/// the incoming rows by a fan-out ignores that, and on a pattern whose far end
/// is pinned it is wrong by orders of magnitude: LDBC IC6 anchors `p` with
/// `{id: …}`, so traversing `KNOWS*1..2` *toward* `p` is a check against one
/// person, not a 41² expansion. Costing it as an expansion made every
/// alternative anchor look expensive and the planner never left the first node.
///
/// The bound is the standard one for a join: the result is at most what either
/// side can produce, so take the smaller of "rows in × fan-out forward" and
/// "rows the destination has × fan-out back".
pub(super) fn step_rows(
    rows_in: f64,
    segment: &crate::query::ast::PathSegment,
    from: &PathNodeRef,
    to: &PathNodeRef,
    forward: bool,
    path_preds: &[Expression],
    store: &GraphStore,
) -> f64 {
    let forward_estimate = rows_in * segment_fanout(segment, from, to, forward, store);

    // What the destination side can supply, if it is constrained at all.
    let (_, dest_rows) = anchor_cardinality(to, path_preds, store);
    if dest_rows == f64::MAX {
        return forward_estimate;
    }
    let reverse_estimate = dest_rows * segment_fanout(segment, to, from, !forward, store);

    forward_estimate.min(reverse_estimate).max(1.0)
}

/// Which node to start the scan from.
///
/// Costed by the **whole path**, not by the anchor's own scan. The previous
/// version compared only scan cardinalities and therefore always preferred an
/// indexed endpoint, however expensive the traversal away from it was. On
/// LDBC IC6:
///
/// ```text
///   anchored on p:Person {id: …}   scan 1     -> 3,272 -> 409,960 -> 400,257
///   anchored on tag:Tag {name: …}  scan 16,080 -> ~1 -> a handful
/// ```
///
/// Scanning 16,080 rows to avoid 800,000 is the better trade, and only a model
/// that sums the intermediates can see it.
pub(super) fn choose_anchor_index(
    path: &PathPattern,
    nodes: &[PathNodeRef],
    path_preds: &[Expression],
    store: &GraphStore,
) -> usize {
    let mut best_idx = 0usize;
    let mut best_cost = f64::MAX;

    // `SAMYAMA_EXPLAIN_ANCHORS=1` prints the cost of every candidate anchor.
    // Anchor choice is the difference between a plan that finishes and one
    // that times out, and `EXPLAIN` shows only the winner — so when the winner
    // looks wrong there is otherwise nothing to inspect but the source.
    let trace = std::env::var("SAMYAMA_EXPLAIN_ANCHORS").is_ok_and(|v| v == "1");

    for i in 0..nodes.len() {
        let cost = estimate_path_cost(path, nodes, i, path_preds, store);
        if trace {
            let (scan, emitted) = anchor_cardinality(&nodes[i], path_preds, store);
            eprintln!(
                "[anchor] {:<12} labels={:?} scan={:.0} emitted={:.0} path_cost={:.0}",
                nodes[i].var, nodes[i].labels.iter().map(|l| l.as_str()).collect::<Vec<_>>(),
                scan, emitted, cost
            );
        }
        // Strict, so node 0 wins ties: re-anchoring has a real cost the model
        // does not capture (a reversed traversal reads the other adjacency,
        // which may be colder), and the written order is the better default
        // when the estimate cannot tell them apart.
        if cost < best_cost {
            best_cost = cost;
            best_idx = i;
        }
    }

    best_idx
}

/// Whether `expr` can give a different answer when evaluated twice for the
/// same row within one statement (#1969).
///
/// `timestamp()` and the temporal constructors read the statement clock, which
/// is fixed for the statement, so they are not volatile. `rand()`,
/// `randomUUID()` and the `*.realtime` functions read a fresh value each call.
pub(crate) fn is_volatile(expr: &Expression) -> bool {
    match expr {
        Expression::Function { name, args, .. } => {
            let name = name.to_ascii_lowercase();
            name == "rand"
                || name == "randomuuid"
                || name.ends_with(".realtime")
                || args.iter().any(is_volatile)
        }
        Expression::Property { .. }
        | Expression::Literal(_)
        | Expression::Variable(_)
        | Expression::PathVariable(_)
        | Expression::Parameter(_) => false,
        Expression::Binary { left, right, .. } => is_volatile(left) || is_volatile(right),
        Expression::Unary { expr, .. } => is_volatile(expr),
        Expression::Case { operand, when_clauses, else_result } => {
            operand.as_deref().is_some_and(is_volatile)
                || when_clauses.iter().any(|(w, t)| is_volatile(w) || is_volatile(t))
                || else_result.as_deref().is_some_and(is_volatile)
        }
        Expression::Index { expr, index } => is_volatile(expr) || is_volatile(index),
        Expression::ListSlice { expr, start, end } => {
            is_volatile(expr)
                || start.as_deref().is_some_and(is_volatile)
                || end.as_deref().is_some_and(is_volatile)
        }
        // A subquery with a body of its own is planned, not evaluated in
        // place, and is not looked into here: take it as volatile.
        Expression::ExistsSubquery { where_clause, body, .. } => {
            body.is_some() || where_clause.as_ref().is_some_and(|w| is_volatile(&w.predicate))
        }
        Expression::ListComprehension { list_expr, filter, map_expr, .. } => {
            is_volatile(list_expr)
                || filter.as_deref().is_some_and(is_volatile)
                || is_volatile(map_expr)
        }
        Expression::PredicateFunction { list_expr, predicate, .. } => {
            is_volatile(list_expr) || is_volatile(predicate)
        }
        Expression::Reduce { init, list_expr, expression, .. } => {
            is_volatile(init) || is_volatile(list_expr) || is_volatile(expression)
        }
        Expression::PatternComprehension { filter, projection, .. } => {
            filter.as_deref().is_some_and(is_volatile) || is_volatile(projection)
        }
        Expression::ListExpr(items) => items.iter().any(is_volatile),
        Expression::MapExpr(entries) => entries.iter().any(|(_, e)| is_volatile(e)),
    }
}

/// The `ef` of `db.index.vector.queryNodes`'s options map (#1971), or its
/// `nprobe` (#1975): the search width, which for an IVF index is the number
/// of lists it scores. Either name is accepted for either kind, since the
/// options are read before the index is. Any other key is refused: an option
/// the search ignored would answer at a width the caller did not ask for,
/// and say nothing.
pub(super) fn vector_query_ef(options: &Expression) -> ExecutionResult<Option<usize>> {
    let bad = |msg: String| ExecutionError::PlanningError(format!("db.index.vector.queryNodes: {msg}"));
    let entries: Vec<(String, Option<i64>)> = match options {
        Expression::MapExpr(entries) => entries
            .iter()
            .map(|(k, v)| {
                let n = match v {
                    Expression::Literal(PropertyValue::Integer(i)) => Some(*i),
                    _ => None,
                };
                (k.clone(), n)
            })
            .collect(),
        Expression::Literal(PropertyValue::Map(map)) => map
            .iter()
            .map(|(k, v)| {
                let n = match v {
                    PropertyValue::Integer(i) => Some(*i),
                    _ => None,
                };
                (k.clone(), n)
            })
            .collect(),
        _ => return Err(bad("the options must be a map literal, such as {ef: 200}".to_string())),
    };
    let mut ef = None;
    for (key, value) in entries {
        if key != "ef" && key != "nprobe" {
            return Err(bad(format!(
                "unknown option `{key}`; the accepted options are `ef` (HNSW) and `nprobe` (IVF)"
            )));
        }
        if ef.is_some() {
            return Err(bad("give one of `ef` and `nprobe`, not both".to_string()));
        }
        let value = value
            .filter(|v| *v > 0)
            .ok_or_else(|| bad(format!("`{key}` must be a positive integer literal")))?;
        if key == "ef" {
            crate::vector::index::check_ef(value as usize).map_err(bad)?;
        } else {
            crate::vector::IvfParams { nlist: None, nprobe: Some(value as usize) }
                .validate()
                .map_err(bad)?;
        }
        ef = Some(value as usize);
    }
    Ok(ef)
}

/// The lists an IVF index has and the number a search of width `width`
/// would probe, for pricing a filtered search (#1975). `None` for HNSW. An
/// untrained index is one list, probed whole: it scans everything.
pub(super) fn ivf_probe(index: &crate::vector::VectorIndex, width: Option<usize>) -> Option<(usize, usize)> {
    let crate::vector::IndexKind::Ivf(p) = index.kind() else {
        return None;
    };
    let nlist = index.ivf_lists().max(1);
    let nprobe = width
        .or(p.nprobe)
        .unwrap_or_else(|| crate::vector::index::ivf::auto_nprobe(nlist))
        .clamp(1, nlist);
    Some((nlist, nprobe))
}

/// Flatten an AND-chain expression into a list of individual predicates.
/// E.g., `a AND b AND c` → `[a, b, c]`
pub(super) fn flatten_and_predicates(expr: &Expression) -> Vec<Expression> {
    match expr {
        Expression::Binary { left, op: BinaryOp::And, right } => {
            let mut result = flatten_and_predicates(left);
            result.extend(flatten_and_predicates(right));
            result
        }
        _ => vec![expr.clone()],
    }
}

/// Whether two expressions are the same equality, either way round.
pub(super) fn same_equality(a: &Expression, b: &Expression) -> bool {
    match (a, b) {
        (
            Expression::Binary { left: al, op: BinaryOp::Eq, right: ar },
            Expression::Binary { left: bl, op: BinaryOp::Eq, right: br },
        ) => (al == bl && ar == br) || (al == br && ar == bl),
        _ => false,
    }
}

/// `b.k = <literal>`, derived from `a.k = b.k AND a.k = <literal>` (#1813).
///
/// Two MATCH clauses sharing no variable plan as a `CartesianProduct` with the
/// `WHERE` above it, because the join key is variable identity and an equality
/// between a property of one pattern and a property of the other shares no
/// variable. OM08 --
///
/// ```text
/// MATCH (v:Variant)-[:ASSOCIATED_WITH_DISEASE]->(d1:Disease)
/// MATCH (t:Target)-[:ASSOCIATED_WITH_DISEASE]->(d2:Disease)
/// WHERE d1.mondo_id = d2.mondo_id AND d1.mondo_id = 'MONDO:0007254'
/// ```
///
/// -- was refused after 13.8 s at 1.44B edges, the cartesian product having
/// crossed the 50M per-operator row budget. But the two conjuncts together pin
/// **both** sides to one value: equality is transitive, so `d2.mondo_id` is
/// `'MONDO:0007254'` too. `find_index_predicate` only ever matches a property
/// against a *literal*, so the clause that is merely equal to another pattern's
/// property can never use an index, however selective the value is. Writing
/// the implied conjunct down gives it one.
///
/// This **adds** conjuncts and removes none. Every original predicate is still
/// applied where it was, so a derived predicate cannot change an answer unless
/// `=` is not transitive — it can only let a clause be anchored earlier.
///
/// `usable_source[i]` says conjunct `i` is a fact about the row rather than an
/// `OPTIONAL MATCH`'s join condition, which asserts nothing about the rows that
/// fail it. `emit_for_variable` says a mandatory filter on that variable is
/// legal: a variable only an `OPTIONAL MATCH` introduces must not acquire one,
/// because the derived predicate would be applied above the outer join and
/// delete exactly the null-filled row the clause exists to produce.
///
/// Declined, each with a test in `tests/cross_pattern_equality_constant.rs`:
/// an equality under `OR` or `NOT` (never a top-level conjunct, so never
/// reached), a comparison that is not `=`, an operand that is not a bare
/// property or a literal, and a class pinned to two different literals — a
/// contradiction whose original conjuncts already answer nothing, and choosing
/// which of the two to propagate would mean choosing which to believe.
pub(super) fn propagated_equality_constants(
    conjuncts: &[Expression],
    usable_source: &[bool],
    emit_for_variable: &dyn Fn(&str) -> bool,
) -> Vec<Expression> {
    fn as_term(e: &Expression) -> Option<(String, String)> {
        match e {
            Expression::Property { variable, property } => {
                Some((variable.clone(), property.clone()))
            }
            _ => None,
        }
    }
    fn as_literal(e: &Expression) -> Option<&PropertyValue> {
        match e {
            Expression::Literal(v) => Some(v),
            _ => None,
        }
    }
    fn find(parent: &mut [usize], mut x: usize) -> usize {
        while parent[x] != x {
            let p = parent[x];
            parent[x] = parent[p];
            x = p;
        }
        x
    }

    /// The operands of a usable top-level `=`. An equality under `OR` or `NOT`
    /// is not a top-level conjunct, so it never arrives here.
    fn operands<'e>(
        i: usize,
        c: &'e Expression,
        usable_source: &[bool],
    ) -> Option<(&'e Expression, &'e Expression)> {
        match c {
            Expression::Binary { left, op: BinaryOp::Eq, right }
                if usable_source.get(i).copied().unwrap_or(false) =>
            {
                Some((left.as_ref(), right.as_ref()))
            }
            _ => None,
        }
    }

    // Intern the property terms first, so the union-find has a fixed universe.
    let mut terms: Vec<(String, String)> = Vec::new();
    for (i, c) in conjuncts.iter().enumerate() {
        if let Some((l, r)) = operands(i, c, usable_source) {
            for side in [l, r] {
                if let Some(t) = as_term(side) {
                    if !terms.contains(&t) {
                        terms.push(t);
                    }
                }
            }
        }
    }
    if terms.len() < 2 {
        return Vec::new();
    }
    let mut parent: Vec<usize> = (0..terms.len()).collect();
    let index_of = |t: &(String, String)| terms.iter().position(|u| u == t).expect("interned above");

    // An equality between two property terms links them; one against a literal
    // pins the term's class.
    let mut pinned: Vec<(usize, PropertyValue)> = Vec::new();
    for (i, c) in conjuncts.iter().enumerate() {
        let Some((l, r)) = operands(i, c, usable_source) else { continue };
        match (as_term(l), as_term(r)) {
            (Some(a), Some(b)) => {
                let (ra, rb) = (index_of(&a), index_of(&b));
                let (ra, rb) = (find(&mut parent, ra), find(&mut parent, rb));
                parent[ra] = rb;
            }
            (Some(a), None) => {
                if let Some(v) = as_literal(r) {
                    pinned.push((index_of(&a), v.clone()));
                }
            }
            (None, Some(b)) => {
                if let Some(v) = as_literal(l) {
                    pinned.push((index_of(&b), v.clone()));
                }
            }
            (None, None) => {}
        }
    }

    // One class, one constant. `None` = unpinned, `Some(None)` = two different
    // constants, which is declined.
    let mut class_literal: Vec<Option<Option<PropertyValue>>> = vec![None; terms.len()];
    for (t, v) in &pinned {
        let r = find(&mut parent, *t);
        match &class_literal[r] {
            None => class_literal[r] = Some(Some(v.clone())),
            Some(Some(existing)) if existing == v => {}
            _ => class_literal[r] = Some(None),
        }
    }

    let mut out: Vec<Expression> = Vec::new();
    for ti in 0..terms.len() {
        let r = find(&mut parent, ti);
        let Some(Some(v)) = class_literal[r].clone() else { continue };
        let (variable, property) = terms[ti].clone();
        if !emit_for_variable(&variable) {
            continue;
        }
        let derived = Expression::Binary {
            left: Box::new(Expression::Property { variable, property }),
            op: BinaryOp::Eq,
            right: Box::new(Expression::Literal(v)),
        };
        if conjuncts.iter().any(|c| same_equality(c, &derived))
            || out.iter().any(|c| same_equality(c, &derived))
        {
            continue;
        }
        out.push(derived);
    }
    out
}

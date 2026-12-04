//! Detector for the hierarchy patterns the OEH index can answer (ADR-035 §8).
//!
//! Recognizes queries of the form
//!
//! ```text
//! MATCH (d)-[:IS_A*0..]->(r:Class {code: "C0"}) RETURN sum(d.units)   -- roll-up
//! MATCH (d)-[:IS_A*0..]->(r:Class {code: "C0"}) RETURN d              -- descendant scan
//! ```
//!
//! and their reversed spelling `MATCH (r:Class {code: "C0"})<-[:IS_A*0..]-(d)`.
//!
//! Like [`super::adjacency_agg_detector`], this is deliberately conservative: any
//! constraint that fails returns `None`, which means "use the standard plan" and is never
//! an error. The rewrite must be invisible except in cost.
//!
//! ## Why `*0..` specifically
//!
//! A roll-up folds the measure over `{y} ∪ descendants(y)` — the *reflexive* descendant
//! set. `*0..` is the reflexive spelling; the default `*` (`*1..`) excludes the root, and
//! `*1..3` excludes both the root and everything deeper than three hops. The index answers
//! the reflexive unbounded question and nothing else, so those other spellings are left to
//! the standard planner rather than answered approximately. For SUM we could subtract the
//! root's own measure to recover the strict form, but MIN and MAX have no inverse — a
//! rewrite that worked for two monoids and silently misanswered the other two would be
//! worse than no rewrite at all.

use crate::graph::{GraphStore, Label, NodeId, PropertyValue};
use crate::index::hierarchy::RollupOp;
use crate::query::ast::{BinaryOp, Direction, Expression, NodePattern, Query};

/// What the detector found.
#[derive(Debug, Clone, PartialEq)]
pub enum HierarchyRewrite {
    /// Answer a subtree aggregate from the index in one step.
    Rollup {
        /// Index that answers it.
        index_name: String,
        /// Pinned subtree root.
        root: NodeId,
        /// Monoid.
        op: RollupOp,
        /// Output column name.
        alias: String,
    },
    /// Filter a scan by an O(1) subsumption test instead of evaluating `subsumes()` as a
    /// generic expression once per row.
    OrderTest {
        /// Index that answers it.
        index_name: String,
        /// Pinned ancestor.
        root: NodeId,
        /// Variable being tested.
        var: String,
        /// Label to scan, if the pattern gave one.
        labels: Vec<Label>,
        /// `NOT subsumes(...)` keeps the rows *outside* the subtree.
        negated: bool,
        /// What the query asks for once the rows are filtered.
        output: OrderTestOutput,
    },
    /// Enumerate one subtree and exclude a nested subtree, instead of scanning the
    /// whole label and evaluating two independent subsumption predicates per row.
    SubtreeDifference {
        /// Index that answers both order predicates.
        index_name: String,
        /// Root of the included subtree.
        root: NodeId,
        /// Root of the nested subtree to exclude.
        excluded_root: NodeId,
        /// Variable being tested.
        var: String,
        /// Labels on the tested node.
        labels: Vec<Label>,
        /// What the query asks for once the rows are filtered.
        output: OrderTestOutput,
    },
    /// Drive from a subtree into the fact table, instead of scanning facts and testing
    /// each one against the hierarchy.
    HierarchyDriven {
        /// Index that answers it.
        index_name: String,
        /// Pinned subtree root.
        root: NodeId,
        /// Variable bound to each hierarchy member.
        hier_var: String,
        /// Variable bound to the fact node.
        fact_var: String,
        /// Labels on the fact node, if the pattern gave any.
        fact_labels: Vec<Label>,
        /// Relationship joining fact to hierarchy member.
        edge_type: String,
        /// Direction to walk *from the hierarchy member back to the fact*.
        to_fact: Direction,
        /// What the query asks for.
        output: DrivenOutput,
    },
    /// A conjunction over several hierarchies: drive from the smallest subtree into the
    /// fact table, then test each fact against the remaining axes.
    CrossHierarchyDriven {
        /// Variable bound to the fact node.
        fact_var: String,
        /// Labels on the fact node, from every occurrence of it in the pattern.
        fact_labels: Vec<Label>,
        /// The axis whose subtree is enumerated.
        driving: DrivenAxis,
        /// The axes checked per fact, in pattern order.
        residual: Vec<DrivenAxis>,
        /// What the query asks for.
        output: DrivenOutput,
    },
    /// Enumerate the reflexive descendant set from the index.
    DescendantScan {
        /// Index that answers it.
        index_name: String,
        /// Pinned subtree root.
        root: NodeId,
        /// Variable each descendant binds to.
        var: String,
    },
}

/// What a hierarchy-driven query projects.
#[derive(Debug, Clone, PartialEq)]
pub enum DrivenOutput {
    /// `RETURN count(e)` — with `distinct` when the query said `count(DISTINCT e)`.
    Count { alias: String, distinct: bool },
    /// `RETURN sum(e.prop)`.
    Sum { alias: String, property: String },
}

/// One `(fact)-[:REL]->(x), (r {pin}) WHERE subsumes(x, r)` term of a cross-hierarchy
/// conjunction.
#[derive(Debug, Clone, PartialEq)]
pub struct DrivenAxis {
    /// Index that answers it.
    pub index_name: String,
    /// Pinned subtree root.
    pub root: NodeId,
    /// Variable bound to the hierarchy member.
    pub hier_var: String,
    /// Relationship joining fact to hierarchy member.
    pub edge_type: String,
    /// Direction to walk *from the fact to the hierarchy member*.
    pub from_fact: Direction,
    /// `|{root} ∪ descendants(root)|` — the selectivity the driving axis is chosen by.
    pub subtree_size: usize,
}

/// What an order-test query projects.
#[derive(Debug, Clone, PartialEq)]
pub enum OrderTestOutput {
    /// `RETURN count(x)` / `count(*)` — one scalar row.
    Count(String),
    /// `RETURN x` — the surviving rows themselves.
    Nodes,
}

/// The shape common to both rewrites, extracted once.
struct HierarchyPattern {
    index_name: String,
    root: NodeId,
    /// Variable bound to the descendant side.
    descendant_var: String,
    /// Measure declared on the index, if any.
    measure: Option<String>,
}

/// Try to rewrite `query` into a hierarchy-index plan.
pub fn detect(query: &Query, store: &GraphStore) -> Option<HierarchyRewrite> {
    if store.hierarchy_index.is_empty() {
        return None;
    }
    if let Some(rewrite) = detect_order_test(query, store) {
        return Some(rewrite);
    }
    if let Some(rewrite) = detect_hierarchy_driven(query, store) {
        return Some(rewrite);
    }
    if let Some(rewrite) = detect_cross_hierarchy_driven(query, store) {
        return Some(rewrite);
    }

    let pattern = match_pattern(query, store)?;
    let ret = query.return_clause.as_ref()?;

    // --- roll-up: exactly one aggregate over the descendant variable -------------
    if ret.items.len() == 1 && !ret.distinct {
        if let Expression::Function {
            name,
            args,
            distinct,
        } = &ret.items[0].expression
        {
            if *distinct {
                return None;
            }
            let op = RollupOp::parse(name)?;
            let measured_property = match args.as_slice() {
                // sum(d.units) / min(d.units) / max(d.units)
                [Expression::Property { variable, property }]
                    if *variable == pattern.descendant_var =>
                {
                    Some(property.clone())
                }
                // count(d) — needs no measure at all, the index answers it structurally
                [Expression::Variable(v)] if *v == pattern.descendant_var => None,
                _ => return None,
            };

            match (op, &measured_property) {
                // COUNT is answered from the interval arithmetic; a counted property would
                // mean "count non-null", which is a different question.
                (RollupOp::Count, None) => {}
                (RollupOp::Count, Some(_)) => return None,
                // Every other monoid needs the aggregated property to be *the* declared
                // measure. Aggregating some other property would need a different index.
                (_, Some(p)) => {
                    if pattern.measure.as_deref() != Some(p.as_str()) {
                        return None;
                    }
                }
                (_, None) => return None,
            }

            // The index must actually carry a structure for this monoid.
            let entry = store.hierarchy_index.usable_named(&pattern.index_name)?;
            let has = {
                let g = entry.read().unwrap();
                g.index.as_ref().is_some_and(|i| i.has_rollup(op))
            };
            if !has {
                return None;
            }

            let alias = ret.items[0]
                .alias
                .clone()
                .unwrap_or_else(|| match &measured_property {
                    Some(p) => format!("{}({}.{})", op.name(), pattern.descendant_var, p),
                    None => format!("{}({})", op.name(), pattern.descendant_var),
                });
            return Some(HierarchyRewrite::Rollup {
                index_name: pattern.index_name,
                root: pattern.root,
                op,
                alias,
            });
        }
    }

    // --- descendant scan: RETURN the descendant variable itself ------------------
    if ret.items.len() == 1 && !ret.distinct && query.order_by.is_none() {
        if let Expression::Variable(v) = &ret.items[0].expression {
            if *v == pattern.descendant_var && ret.items[0].alias.is_none() {
                return Some(HierarchyRewrite::DescendantScan {
                    index_name: pattern.index_name,
                    root: pattern.root,
                    var: pattern.descendant_var,
                });
            }
        }
    }

    None
}

/// Recognize `MATCH (e:F)-[:REL]->(x), (r:L {pin}) WHERE subsumes(x, r) RETURN count(e) | sum(e.p)`
/// and turn it inside out.
///
/// The default plan scans the whole fact table and tests each row against the hierarchy.
/// That is backwards when the subtree is the selective side: the index can enumerate
/// `{r} ∪ descendants(r)` directly, and the facts are then reachable by walking the
/// relationship *backwards* from those nodes. Facts outside the subtree are never touched.
///
/// Row multiplicity is preserved exactly, which is what makes this answer-preserving: the
/// original enumerates every `(e, x)` pair where `x ⊑ r`, and so does the driven plan —
/// the same pairs, discovered from the other end.
///
/// This is the plan HIER class H5 needed. Measured against Neo4j it was the one class where
/// a hierarchy query lost outright, because Neo4j drives from the pinned root while we
/// scanned 5,000 facts to keep a few hundred.
fn detect_hierarchy_driven(query: &Query, store: &GraphStore) -> Option<HierarchyRewrite> {
    if query.match_clauses.len() != 1
        || query.with_clause.is_some()
        || query.create_clause.is_some()
        || query.delete_clause.is_some()
        || query.call_clause.is_some()
        || query.call_subquery.is_some()
        || query.unwind_clause.is_some()
        || query.merge_clause.is_some()
        || query.foreach_clause.is_some()
        || !query.set_clauses.is_empty()
        || !query.remove_clauses.is_empty()
        || !query.union_queries.is_empty()
        || query.order_by.is_some()
        || query.limit.is_some()
        || query.skip.is_some()
    {
        return None;
    }
    let clause = &query.match_clauses[0];
    if clause.optional || clause.pattern.paths.len() != 2 {
        return None;
    }

    // Exactly one path carries an edge (fact -> hierarchy member); the other pins the root.
    let (fact_path, root_path) = {
        let a = &clause.pattern.paths[0];
        let b = &clause.pattern.paths[1];
        match (a.segments.len(), b.segments.len()) {
            (1, 0) => (a, b),
            (0, 1) => (b, a),
            _ => return None,
        }
    };
    if fact_path.path_variable.is_some() || root_path.path_variable.is_some() {
        return None;
    }
    let segment = &fact_path.segments[0];
    if segment.edge.types.len() != 1
        || segment.edge.length.is_some()
        || segment.edge.variable.is_some()
        // A property constraint on the relationship is a filter the walk would not apply.
        || segment.edge.properties.is_some()
        || segment.edge.property_exprs.is_some()
    {
        return None;
    }
    let fact_var = fact_path.start.variable.clone()?;
    let hier_var = segment.node.variable.clone()?;
    if segment.node.properties.is_some() || !segment.node.labels.is_empty() {
        // A constraint on the hierarchy side would filter the subtree the scan enumerates.
        return None;
    }
    if fact_path.start.properties.is_some() {
        return None;
    }
    // Walking back from the hierarchy member to the fact reverses the pattern's direction.
    let to_fact = match segment.edge.direction {
        Direction::Outgoing => Direction::Incoming,
        Direction::Incoming => Direction::Outgoing,
        Direction::Both => return None,
    };

    // WHERE must be exactly `subsumes(hier_var, root_var)` — no negation: the complement of
    // a subtree is not something the descendant scan can enumerate.
    let predicate = &query.where_clause.as_ref()?.predicate;
    let (child, root_var) = match predicate {
        Expression::Function {
            name,
            args,
            distinct: false,
        } if name.eq_ignore_ascii_case("subsumes") && args.len() == 2 => {
            match (&args[0], &args[1]) {
                (Expression::Variable(a), Expression::Variable(b)) => (a.clone(), b.clone()),
                _ => return None,
            }
        }
        _ => return None,
    };
    if child != hier_var || root_path.start.variable.as_deref() != Some(root_var.as_str()) {
        return None;
    }

    let root = resolve_pinned_node(store, &root_path.start)?;
    let entry = store.hierarchy_index.usable_containing(&[root])?;
    let index_name = entry.read().unwrap().spec.name.clone();

    let output = driven_output(query, &fact_var)?;

    Some(HierarchyRewrite::HierarchyDriven {
        index_name,
        root,
        hier_var,
        fact_var,
        fact_labels: fact_path.start.labels.clone(),
        edge_type: segment.edge.types[0].as_str().to_string(),
        to_fact,
        output,
    })
}

/// The projection a hierarchy-driven plan can produce: `count([DISTINCT] fact)` or
/// `sum(fact.p)`, alone.
fn driven_output(query: &Query, fact_var: &str) -> Option<DrivenOutput> {
    let ret = query.return_clause.as_ref()?;
    if ret.items.len() != 1 || ret.distinct {
        return None;
    }
    let item = &ret.items[0];
    let output = match &item.expression {
        Expression::Function {
            name,
            args,
            distinct,
        } if name.eq_ignore_ascii_case("count") => match args.as_slice() {
            [Expression::Variable(v)] if *v == fact_var => DrivenOutput::Count {
                alias: item
                    .alias
                    .clone()
                    .unwrap_or_else(|| format!("count({fact_var})")),
                distinct: *distinct,
            },
            _ => return None,
        },
        Expression::Function {
            name,
            args,
            distinct: false,
        } if name.eq_ignore_ascii_case("sum") => match args.as_slice() {
            [Expression::Property { variable, property }] if *variable == fact_var => {
                DrivenOutput::Sum {
                    alias: item
                        .alias
                        .clone()
                        .unwrap_or_else(|| format!("sum({fact_var}.{property})")),
                    property: property.clone(),
                }
            }
            _ => return None,
        },
        _ => return None,
    };
    Some(output)
}

/// Recognize the cross-hierarchy conjunction (HIER class H4, #350):
///
/// ```text
/// MATCH (e:F)-[:A]->(x), (e)-[:B]->(y), (rx:L {pin}), (ry:M {pin})
/// WHERE subsumes(x, rx) AND subsumes(y, ry)
/// RETURN count(e) | sum(e.p)
/// ```
///
/// with two or more axes. The default plan scans every fact, walks out along every axis
/// and evaluates each `subsumes()` per row; #1345 measured it 11–49x slower than the
/// unindexed traversal, which at least starts from a pinned root.
///
/// The rewrite starts from the axis whose subtree is smallest — `descendant_count` is
/// O(1) in nested-set mode, so the choice costs nothing — enumerates that subtree from
/// the index, walks back into the facts, and tests each remaining axis with
/// `HierarchyOrderTest`. It is the single-axis plan of [`detect_hierarchy_driven`] with
/// the other axes as residual predicates, and it enumerates exactly the same
/// `(e, x, y, …)` tuples as the query, so counts and sums are preserved.
///
/// Two conditions beyond the single-axis ones keep it exact:
///
/// - **distinct relationship types per axis.** Within one `MATCH` two pattern
///   relationships may not bind the same edge; axes over distinct types can never
///   collide, so the plan need not track which edges it walked;
/// - **each pinned root in exactly one usable hierarchy.** `subsumes()` picks the index
///   from both of its arguments; committing to one from the root alone agrees with it for
///   every candidate only when no other index holds that root.
fn detect_cross_hierarchy_driven(query: &Query, store: &GraphStore) -> Option<HierarchyRewrite> {
    if query.match_clauses.len() != 1
        || query.with_clause.is_some()
        || query.create_clause.is_some()
        || query.delete_clause.is_some()
        || query.call_clause.is_some()
        || query.call_subquery.is_some()
        || query.correlated_call.is_some()
        || query.unwind_clause.is_some()
        || query.load_csv_clause.is_some()
        || query.load_parquet_clause.is_some()
        || query.merge_clause.is_some()
        || query.foreach_clause.is_some()
        || !query.set_clauses.is_empty()
        || !query.remove_clauses.is_empty()
        || !query.union_queries.is_empty()
        || query.order_by.is_some()
        || query.limit.is_some()
        || query.skip.is_some()
        || query.deferred_limit.is_some()
        || query.deferred_skip.is_some()
    {
        return None;
    }
    let clause = &query.match_clauses[0];
    let paths = &clause.pattern.paths;
    if clause.optional || paths.len() < 4 || paths.iter().any(|p| p.path_variable.is_some()) {
        return None;
    }

    // Split into fact paths `(e)-[:T]->(x)` and pinned roots `(r:L {pin})`.
    let mut fact_paths = Vec::new();
    let mut root_nodes = Vec::new();
    for p in paths {
        match p.segments.len() {
            0 => root_nodes.push(&p.start),
            1 => fact_paths.push(p),
            _ => return None,
        }
    }
    if fact_paths.len() < 2 || fact_paths.len() != root_nodes.len() {
        return None;
    }

    // Every fact path starts at the same unconstrained-by-property fact variable.
    let fact_var = fact_paths[0].start.variable.clone()?;
    // Each pinned root is its own variable: one shared with the fact, a hierarchy member
    // or another root would be a join the plan does not perform.
    let mut root_vars: Vec<&str> = Vec::with_capacity(root_nodes.len());
    for n in &root_nodes {
        let v = n.variable.as_deref()?;
        if v == fact_var || root_vars.contains(&v) {
            return None;
        }
        root_vars.push(v);
    }
    let mut fact_labels: Vec<Label> = Vec::new();
    // (hier_var, edge_type, from_fact), in pattern order.
    let mut axes: Vec<(String, String, Direction)> = Vec::new();
    for p in &fact_paths {
        if p.start.variable.as_deref() != Some(fact_var.as_str())
            || p.start.properties.is_some()
            || p.start.property_exprs.is_some()
        {
            return None;
        }
        for l in &p.start.labels {
            if !fact_labels.contains(l) {
                fact_labels.push(l.clone());
            }
        }
        let seg = &p.segments[0];
        let edge = &seg.edge;
        if edge.types.len() != 1
            || edge.length.is_some()
            || edge.variable.is_some()
            || edge.properties.is_some()
            || edge.property_exprs.is_some()
            || edge.direction == Direction::Both
        {
            return None;
        }
        // A label or property on the hierarchy side would filter the subtree the scan
        // enumerates, or the member the order test accepts.
        let hier_var = seg.node.variable.clone()?;
        if !seg.node.labels.is_empty()
            || seg.node.properties.is_some()
            || seg.node.property_exprs.is_some()
            || hier_var == fact_var
            || root_vars.contains(&hier_var.as_str())
        {
            return None;
        }
        let edge_type = edge.types[0].as_str().to_string();
        if axes
            .iter()
            .any(|(h, t, _)| *h == hier_var || *t == edge_type)
        {
            return None;
        }
        axes.push((hier_var, edge_type, edge.direction.clone()));
    }

    // WHERE is exactly one `subsumes(hier_var, root_var)` per axis, ANDed together.
    let mut terms = Vec::new();
    flatten_and(&query.where_clause.as_ref()?.predicate, &mut terms);
    if terms.len() != axes.len() {
        return None;
    }
    let mut root_of: Vec<Option<String>> = vec![None; axes.len()];
    for term in terms {
        let (child, root_var) = match term {
            Expression::Function {
                name,
                args,
                distinct: false,
            } if name.eq_ignore_ascii_case("subsumes") && args.len() == 2 => {
                match (&args[0], &args[1]) {
                    (Expression::Variable(a), Expression::Variable(b)) => (a, b),
                    _ => return None,
                }
            }
            _ => return None,
        };
        let i = axes.iter().position(|(h, _, _)| h == child)?;
        if root_of[i].is_some() || root_of.iter().flatten().any(|r| r == root_var) {
            return None;
        }
        root_of[i] = Some(root_var.clone());
    }

    let mut resolved = Vec::with_capacity(axes.len());
    for ((hier_var, edge_type, from_fact), root_var) in axes.into_iter().zip(root_of) {
        let root_var = root_var?;
        let root_pattern = root_nodes
            .iter()
            .find(|n| n.variable.as_deref() == Some(root_var.as_str()))?;
        if root_pattern.property_exprs.is_some() {
            return None;
        }
        let root = resolve_pinned_node(store, root_pattern)?;
        let entry = store.hierarchy_index.only_usable_containing(root)?;
        let (index_name, subtree_size) = {
            let g = entry.read().unwrap();
            let index = g.index.as_ref()?;
            (
                g.spec.name.clone(),
                index.descendant_count(index.poset().idx(root)?),
            )
        };
        resolved.push(DrivenAxis {
            index_name,
            root,
            hier_var,
            edge_type,
            from_fact,
            subtree_size,
        });
    }
    // Every root variable is one of the pinned nodes, and there are as many of those as
    // axes, so no pinned node is left over to multiply the result.
    let output = driven_output(query, &fact_var)?;

    // Ties go to the axis written first, so the plan is a function of the query.
    let driving_at = (0..resolved.len()).min_by_key(|&i| resolved[i].subtree_size)?;
    let driving = resolved.remove(driving_at);
    Some(HierarchyRewrite::CrossHierarchyDriven {
        fact_var,
        fact_labels,
        driving,
        residual: resolved,
        output,
    })
}

/// Collect the operands of a tree of `AND`s.
fn flatten_and<'a>(expr: &'a Expression, out: &mut Vec<&'a Expression>) {
    match expr {
        Expression::Binary {
            left,
            op: crate::query::ast::BinaryOp::And,
            right,
        } => {
            flatten_and(left, out);
            flatten_and(right, out);
        }
        other => out.push(other),
    }
}

/// Recognize `MATCH (d:L), (r:L2 {pin}) WHERE subsumes(d, r) RETURN count(d) | d`.
///
/// Without this the predicate is evaluated as a generic expression once per row: an
/// expression-tree walk, a `Value` clone per argument, a function dispatch, and a registry
/// probe to find the covering index — against two integer comparisons for the same answer.
/// ADR-035 §8 specifies the rewrite; the operator has existed and been tested since #344,
/// but nothing emitted it, which is why HIER classes H1 and H6 ran *slower* with the index
/// than without and H5 lost outright to Neo4j.
///
/// Deliberately narrow: the pinned side must resolve to exactly one node in the hierarchy,
/// and the projection must be a plain count or the rows themselves. Anything else returns
/// `None` and takes the standard plan.
fn detect_order_test(query: &Query, store: &GraphStore) -> Option<HierarchyRewrite> {
    if query.match_clauses.len() != 1
        || query.with_clause.is_some()
        || query.create_clause.is_some()
        || query.delete_clause.is_some()
        || query.call_clause.is_some()
        || query.call_subquery.is_some()
        || query.unwind_clause.is_some()
        || query.merge_clause.is_some()
        || query.foreach_clause.is_some()
        || !query.set_clauses.is_empty()
        || !query.remove_clauses.is_empty()
        || !query.union_queries.is_empty()
        || query.order_by.is_some()
        || query.limit.is_some()
        || query.skip.is_some()
    {
        return None;
    }
    let clause = &query.match_clauses[0];
    if clause.optional || !(clause.pattern.paths.len() == 2 || clause.pattern.paths.len() == 3) {
        return None;
    }
    // Both paths must be bare nodes — no edges to expand.
    if clause
        .pattern
        .paths
        .iter()
        .any(|p| !p.segments.is_empty() || p.path_variable.is_some())
    {
        return None;
    }

    // A positive subtree minus one nested subtree can be driven directly from the
    // positive root. This is the common anti-subsumption shape in H6.
    let where_expr = &query.where_clause.as_ref()?.predicate;
    if let Expression::Binary {
        left,
        op: BinaryOp::And,
        right,
    } = where_expr
    {
        let left = order_test_term(left)?;
        let right = order_test_term(right)?;
        let (included, excluded) = match (left.0, right.0) {
            (false, true) => (left, right),
            (true, false) => (right, left),
            _ => return None,
        };
        if included.1 != excluded.1
            || included.1 == included.2
            || included.1 == excluded.2
            || included.2 == excluded.2
            || clause.pattern.paths.len() != 3
        {
            return None;
        }
        let node_of = |var: &str| {
            clause
                .pattern
                .paths
                .iter()
                .map(|p| &p.start)
                .find(|n| n.variable.as_deref() == Some(var))
        };
        let names: Vec<&str> = clause
            .pattern
            .paths
            .iter()
            .filter_map(|p| p.start.variable.as_deref())
            .collect();
        if names.len() != 3
            || names
                .iter()
                .copied()
                .collect::<std::collections::HashSet<_>>()
                .len()
                != 3
            || !names.contains(&included.1.as_str())
            || !names.contains(&included.2.as_str())
            || !names.contains(&excluded.2.as_str())
        {
            return None;
        }
        let child = node_of(&included.1)?;
        let included_pattern = node_of(&included.2)?;
        let excluded_pattern = node_of(&excluded.2)?;
        if child.properties.is_some() {
            return None;
        }
        let root = resolve_pinned_node(store, included_pattern)?;
        let excluded_root = resolve_pinned_node(store, excluded_pattern)?;
        let entry = store
            .hierarchy_index
            .usable_containing(&[root, excluded_root])?;
        let index_name = {
            let guard = entry.read().unwrap();
            let index = guard.index.as_ref()?;
            if !index.subsumes_ids(excluded_root, root).unwrap_or(false) {
                return None;
            }
            guard.spec.name.clone()
        };
        let output = order_test_output(query, &included.1)?;
        return Some(HierarchyRewrite::SubtreeDifference {
            index_name,
            root,
            excluded_root,
            var: included.1,
            labels: child.labels.clone(),
            output,
        });
    }
    if clause.pattern.paths.len() != 2 {
        return None;
    }

    // The WHERE must be exactly `subsumes(a, b)` or `NOT subsumes(a, b)`.
    let (negated, call) = match where_expr {
        Expression::Unary {
            op: crate::query::ast::UnaryOp::Not,
            expr,
        } => (true, expr.as_ref()),
        other => (false, other),
    };
    let (child_var, root_var) = match call {
        Expression::Function {
            name,
            args,
            distinct: false,
        } if name.eq_ignore_ascii_case("subsumes") && args.len() == 2 => {
            match (&args[0], &args[1]) {
                (Expression::Variable(a), Expression::Variable(b)) => (a.clone(), b.clone()),
                _ => return None,
            }
        }
        _ => return None,
    };

    // Identify which path is the tested side and which is the pinned ancestor.
    let node_of = |var: &str| {
        clause
            .pattern
            .paths
            .iter()
            .map(|p| &p.start)
            .find(|n| n.variable.as_deref() == Some(var))
    };
    let child = node_of(&child_var)?;
    let root_pattern = node_of(&root_var)?;
    if child.properties.is_some() {
        // A property constraint on the scanned side is a filter the scan does not apply.
        return None;
    }

    let entry = {
        // The pinned node has to belong to a usable hierarchy; which one is decided by the
        // hierarchy that contains it, since no edge type is named in this shape.
        let root = resolve_pinned_node(store, root_pattern)?;
        store.hierarchy_index.usable_containing(&[root])?
    };
    let root = resolve_pinned_node(store, root_pattern)?;
    let index_name = entry.read().unwrap().spec.name.clone();

    let output = order_test_output(query, &child_var)?;

    Some(HierarchyRewrite::OrderTest {
        index_name,
        root,
        var: child_var,
        labels: child.labels.clone(),
        negated,
        output,
    })
}

/// Parse one `subsumes(child, root)` term, with an optional leading NOT.
fn order_test_term(expr: &Expression) -> Option<(bool, String, String)> {
    let (negated, call) = match expr {
        Expression::Unary {
            op: crate::query::ast::UnaryOp::Not,
            expr,
        } => (true, expr.as_ref()),
        other => (false, other),
    };
    let (child, root) = match call {
        Expression::Function {
            name,
            args,
            distinct: false,
        } if name.eq_ignore_ascii_case("subsumes") && args.len() == 2 => {
            match (&args[0], &args[1]) {
                (Expression::Variable(child), Expression::Variable(root)) => {
                    (child.clone(), root.clone())
                }
                _ => return None,
            }
        }
        _ => return None,
    };
    Some((negated, child, root))
}

fn order_test_output(query: &Query, child_var: &str) -> Option<OrderTestOutput> {
    let ret = query.return_clause.as_ref()?;
    if ret.items.len() != 1 || ret.distinct {
        return None;
    }
    let item = &ret.items[0];
    match &item.expression {
        Expression::Function {
            name,
            args,
            distinct: false,
        } if name.eq_ignore_ascii_case("count") => {
            let counts_child = match args.as_slice() {
                [Expression::Variable(v)] => v == child_var,
                [Expression::Literal(_)] => true,
                _ => false,
            };
            counts_child.then(|| {
                OrderTestOutput::Count(
                    item.alias
                        .clone()
                        .unwrap_or_else(|| format!("count({child_var})")),
                )
            })
        }
        Expression::Variable(v) if v == child_var && item.alias.is_none() => {
            Some(OrderTestOutput::Nodes)
        }
        _ => None,
    }
}

/// Match `MATCH (d)-[:T*0..]->(root {pinned})` (or its reversed spelling) against a usable
/// hierarchy index, and resolve the pinned root to exactly one node.
fn match_pattern(query: &Query, store: &GraphStore) -> Option<HierarchyPattern> {
    // The rewrite replaces the whole plan, so anything else in the query disqualifies it.
    if query.match_clauses.len() != 1
        || query.where_clause.is_some()
        || query.with_clause.is_some()
        || query.create_clause.is_some()
        || query.delete_clause.is_some()
        || query.call_clause.is_some()
        || query.call_subquery.is_some()
        || query.unwind_clause.is_some()
        || query.merge_clause.is_some()
        || query.foreach_clause.is_some()
        || !query.set_clauses.is_empty()
        || !query.remove_clauses.is_empty()
        || !query.union_queries.is_empty()
        || query.limit.is_some()
        || query.skip.is_some()
    {
        return None;
    }

    let clause = &query.match_clauses[0];
    if clause.optional || clause.pattern.paths.len() != 1 {
        return None;
    }
    let path = &clause.pattern.paths[0];
    if path.segments.len() != 1 || path.path_variable.is_some() {
        return None;
    }
    let segment = &path.segments[0];
    let edge = &segment.edge;

    // Exactly one covering edge type, reflexive and unbounded.
    if edge.types.len() != 1 || edge.variable.is_some() || edge.properties.is_some() {
        return None;
    }
    let length = edge.length.as_ref()?;
    if length.min != Some(0) || length.max.is_some() {
        return None;
    }

    // Orientation decides which endpoint is the root.
    let (descendant, root_pattern) = match edge.direction {
        Direction::Outgoing => (&path.start, &segment.node), // (d)-[:T*0..]->(root)
        Direction::Incoming => (&segment.node, &path.start), // (root)<-[:T*0..]-(d)
        Direction::Both => return None, // an undirected hierarchy walk is not subsumption
    };

    let descendant_var = descendant.variable.clone()?;
    // A label or property constraint on the descendant side would filter the subtree, and
    // the index enumerates it unfiltered — leave those to the standard planner.
    if !descendant.labels.is_empty() || descendant.properties.is_some() {
        return None;
    }

    let entry = store.hierarchy_index.usable_for_edge_type(&edge.types[0])?;
    let (index_name, measure, poset_has_root) = {
        let g = entry.read().unwrap();
        let root = resolve_pinned_node(store, root_pattern)?;
        // Both halves of "this index can answer this query": the root is in the
        // hierarchy, and the subtree under it has one path per node.
        //
        // The second is #1343. `-[:T*0..]->` is defined over paths and this
        // index is defined over sets, so on a subtree where a node is reachable
        // two ways the rewrite returns a different number from the traversal it
        // replaces. Declining is the only one of the two readings that is
        // always right: the query as written asks the path question, and
        // `subsumes()` is the spelling for the set one.
        let has = g.index.as_ref().is_some_and(|i| {
            i.poset()
                .idx(root)
                .is_some_and(|dense| i.subtree_has_one_path_per_node(dense))
        });
        (
            g.spec.name.clone(),
            g.spec.measure.as_ref().map(|m| m.property.clone()),
            (root, has),
        )
    };
    let (root, usable) = poset_has_root;
    if !usable {
        // Either the pinned node is not part of this hierarchy — the index cannot answer,
        // and pretending its subtree is empty would be wrong — or its subtree is not a
        // tree, where the index's set answer and the pattern's path answer differ (#1343).
        // Both are "use the standard plan", which is always correct and never an error.
        return None;
    }

    Some(HierarchyPattern {
        index_name,
        root,
        descendant_var,
        measure,
    })
}

/// Resolve a node pattern pinned by label + inline properties to exactly one node.
///
/// Requires a label (so the search is a label scan, not a full scan) and at least one
/// property. Ambiguity is a rejection, not a coin flip: if two nodes match the pin, the
/// query means something the index cannot express in one roll-up.
pub(crate) fn resolve_pinned_node(store: &GraphStore, pattern: &NodePattern) -> Option<NodeId> {
    let props = pattern.properties.as_ref()?;
    if props.is_empty() || pattern.labels.is_empty() {
        return None;
    }
    let label: &Label = &pattern.labels[0];

    // Prefer a property index when one covers the pin. Without this the rewrite pays an
    // O(label size) scan *per execution* to find the subtree root — which on a 9k-node
    // ontology costs more than the O(log n) roll-up it is setting up, and turns a
    // thousand-fold win into a fifty-fold one. The index lookup is the same one an
    // ordinary `MATCH (r:Term {code: ...})` would use.
    let candidates: Vec<NodeId> = props
        .iter()
        .find(|(k, _)| store.property_index.has_index(label, k))
        .and_then(|(k, v)| {
            store
                .property_index
                .get_index(label, k)
                .map(|idx| idx.read().unwrap().get(v))
        })
        .unwrap_or_else(|| store.node_ids_by_label(label, None));

    let mut found: Option<NodeId> = None;
    for id in candidates {
        if props
            .iter()
            .all(|(k, v)| node_property_equals(store, id, k, v))
        {
            if found.is_some() {
                return None; // ambiguous pin
            }
            found = Some(id);
        }
    }
    found
}

/// Compare a node property, reading the columnar store first (ADR-021): an imported graph
/// has nothing in the sparse map, and a pin that silently never matched would turn the
/// rewrite off exactly where it matters most.
fn node_property_equals(store: &GraphStore, id: NodeId, key: &str, want: &PropertyValue) -> bool {
    let columnar = store.node_columns.get_property(id.as_u64() as usize, key);
    let actual = match columnar {
        PropertyValue::Null => match store.get_node(id).and_then(|n| n.get_property(key)) {
            Some(v) => v.clone(),
            None => return false,
        },
        v => v,
    };
    &actual == want
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::EdgeType;
    use crate::index::hierarchy::{HierarchySpec, RollupOp};
    use crate::query::parse_query;

    fn store_with_index() -> GraphStore {
        let mut store = GraphStore::new();
        let root = store.create_node("Class");
        store.set_column_property(root, "code", PropertyValue::String("ROOT".into()));
        let mut n = 1i64;
        for c in 0..3 {
            let mid = store.create_node("Class");
            store.set_column_property(mid, "code", PropertyValue::String(format!("C{c}")));
            store.create_edge(mid, root, "IS_A").unwrap();
            for _ in 0..3 {
                let leaf = store.create_node("Drug");
                store.create_edge(leaf, mid, "IS_A").unwrap();
                store.set_column_property(leaf, "units", PropertyValue::Integer(n));
                n += 1;
            }
        }
        let mgr = std::sync::Arc::clone(&store.hierarchy_index);
        mgr.create(
            &store,
            HierarchySpec::new("atc", vec![EdgeType::new("IS_A")]).with_measure(
                None,
                "units",
                vec![RollupOp::Sum, RollupOp::Max, RollupOp::Count],
            ),
        )
        .unwrap();
        store
    }

    fn detect_str(q: &str, store: &GraphStore) -> Option<HierarchyRewrite> {
        let query = parse_query(q).unwrap();
        detect(&query, store)
    }

    #[test]
    fn detects_a_reflexive_rollup() {
        let store = store_with_index();
        let r = detect_str(
            "MATCH (d)-[:IS_A*0..]->(r:Class {code: \"C0\"}) RETURN sum(d.units) AS total",
            &store,
        );
        match r {
            Some(HierarchyRewrite::Rollup { op, alias, .. }) => {
                assert_eq!(op, RollupOp::Sum);
                assert_eq!(alias, "total");
            }
            other => panic!("expected a roll-up rewrite, got {other:?}"),
        }
    }

    #[test]
    fn detects_the_reversed_spelling() {
        let store = store_with_index();
        assert!(matches!(
            detect_str(
                "MATCH (r:Class {code: \"C0\"})<-[:IS_A*0..]-(d) RETURN sum(d.units)",
                &store
            ),
            Some(HierarchyRewrite::Rollup { .. })
        ));
    }

    #[test]
    fn detects_count_without_a_measure_argument() {
        let store = store_with_index();
        assert!(matches!(
            detect_str(
                "MATCH (d)-[:IS_A*0..]->(r:Class {code: \"C0\"}) RETURN count(d)",
                &store
            ),
            Some(HierarchyRewrite::Rollup {
                op: RollupOp::Count,
                ..
            })
        ));
    }

    #[test]
    fn detects_a_descendant_scan() {
        let store = store_with_index();
        assert!(matches!(
            detect_str(
                "MATCH (d)-[:IS_A*0..]->(r:Class {code: \"ROOT\"}) RETURN d",
                &store
            ),
            Some(HierarchyRewrite::DescendantScan { .. })
        ));
    }

    // --- the conservative rejections ---------------------------------------

    #[test]
    fn rejects_the_strict_default_star() {
        // `*` is `*1..` — it excludes the root, which is a different set from the one the
        // index folds. Answering it with a reflexive roll-up would be wrong.
        let store = store_with_index();
        assert_eq!(
            detect_str(
                "MATCH (d)-[:IS_A*]->(r:Class {code: \"C0\"}) RETURN sum(d.units)",
                &store
            ),
            None
        );
    }

    #[test]
    fn rejects_a_bounded_depth() {
        let store = store_with_index();
        assert_eq!(
            detect_str(
                "MATCH (d)-[:IS_A*0..2]->(r:Class {code: \"C0\"}) RETURN sum(d.units)",
                &store
            ),
            None
        );
    }

    #[test]
    fn rejects_an_undeclared_edge_type() {
        let store = store_with_index();
        assert_eq!(
            detect_str(
                "MATCH (d)-[:TREATS*0..]->(r:Class {code: \"C0\"}) RETURN sum(d.units)",
                &store
            ),
            None
        );
    }

    #[test]
    fn rejects_aggregating_a_property_that_is_not_the_measure() {
        let store = store_with_index();
        assert_eq!(
            detect_str(
                "MATCH (d)-[:IS_A*0..]->(r:Class {code: \"C0\"}) RETURN sum(d.price)",
                &store
            ),
            None
        );
    }

    #[test]
    fn rejects_a_monoid_with_no_built_structure() {
        // The index declared sum/max/count; min has no range structure, so the rewrite
        // must decline rather than return the identity.
        let store = store_with_index();
        assert_eq!(
            detect_str(
                "MATCH (d)-[:IS_A*0..]->(r:Class {code: \"C0\"}) RETURN min(d.units)",
                &store
            ),
            None
        );
    }

    #[test]
    fn a_property_index_on_the_pin_finds_the_same_root_as_a_scan() {
        // Same rewrite either way — the property index only changes how the root is
        // located, never which node it is.
        let store = store_with_index();
        let without = detect_str(
            "MATCH (d)-[:IS_A*0..]->(r:Class {code: \"C0\"}) RETURN sum(d.units)",
            &store,
        );
        store
            .property_index
            .create_index(Label::new("Class"), "code".to_string());
        for id in store.node_ids_by_label(&Label::new("Class"), None) {
            let v = store
                .node_columns
                .get_property(id.as_u64() as usize, "code");
            store
                .property_index
                .index_insert(&Label::new("Class"), "code", v, id);
        }
        let with = detect_str(
            "MATCH (d)-[:IS_A*0..]->(r:Class {code: \"C0\"}) RETURN sum(d.units)",
            &store,
        );
        assert!(with.is_some());
        assert_eq!(with, without);
    }

    #[test]
    fn rejects_an_ambiguous_root_pin() {
        // Two classes share a code: the query means something the index cannot answer with
        // a single roll-up.
        let mut store = store_with_index();
        let dup = store.create_node("Class");
        store.set_column_property(dup, "code", PropertyValue::String("C0".into()));
        assert_eq!(
            detect_str(
                "MATCH (d)-[:IS_A*0..]->(r:Class {code: \"C0\"}) RETURN sum(d.units)",
                &store
            ),
            None
        );
    }

    #[test]
    fn rejects_an_unpinned_root() {
        let store = store_with_index();
        assert_eq!(
            detect_str(
                "MATCH (d)-[:IS_A*0..]->(r:Class) RETURN sum(d.units)",
                &store
            ),
            None
        );
    }

    #[test]
    fn rejects_a_root_outside_the_hierarchy() {
        let mut store = store_with_index();
        let orphan = store.create_node("Class");
        store.set_column_property(orphan, "code", PropertyValue::String("ORPHAN".into()));
        assert_eq!(
            detect_str(
                "MATCH (d)-[:IS_A*0..]->(r:Class {code: \"ORPHAN\"}) RETURN sum(d.units)",
                &store
            ),
            None
        );
    }

    #[test]
    fn rejects_a_filtered_descendant_side() {
        // A label on the descendant filters the subtree; the index enumerates it whole.
        let store = store_with_index();
        assert_eq!(
            detect_str(
                "MATCH (d:Drug)-[:IS_A*0..]->(r:Class {code: \"C0\"}) RETURN sum(d.units)",
                &store
            ),
            None
        );
    }

    #[test]
    fn rejects_when_a_where_clause_is_present() {
        let store = store_with_index();
        assert_eq!(
            detect_str(
                "MATCH (d)-[:IS_A*0..]->(r:Class {code: \"C0\"}) WHERE d.units > 1 RETURN sum(d.units)",
                &store
            ),
            None
        );
    }

    #[test]
    fn rejects_a_stale_index() {
        let mut store = store_with_index();
        let extra = store.create_node("Drug");
        let root = store.node_ids_by_label(&Label::new("Class"), Some(1))[0];
        store.create_edge(extra, root, "IS_A").unwrap();
        assert_eq!(
            detect_str(
                "MATCH (d)-[:IS_A*0..]->(r:Class {code: \"C0\"}) RETURN sum(d.units)",
                &store
            ),
            None,
            "a stale index must fall back to the standard plan"
        );
    }

    #[test]
    fn rejects_when_no_hierarchy_is_declared() {
        let mut store = GraphStore::new();
        let root = store.create_node("Class");
        store.set_column_property(root, "code", PropertyValue::String("C0".into()));
        assert_eq!(
            detect_str(
                "MATCH (d)-[:IS_A*0..]->(r:Class {code: \"C0\"}) RETURN sum(d.units)",
                &store
            ),
            None
        );
    }

    #[test]
    fn rejects_distinct_and_ordered_forms() {
        let store = store_with_index();
        assert_eq!(
            detect_str(
                "MATCH (d)-[:IS_A*0..]->(r:Class {code: \"ROOT\"}) RETURN DISTINCT d",
                &store
            ),
            None
        );
    }
}

#[cfg(test)]
#[path = "hierarchy_detector_cov_tests.rs"]
mod cov_tests;

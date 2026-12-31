//! Pattern planning: `MATCH` dispatch, anchors, path building and index lookups.
//!
//! Split out of `planner.rs` (#2001); its public items are re-exported there.

use super::*;

impl QueryPlanner {
    /// Plan one MATCH clause, keeping its relationships distinct across its
    /// comma-separated patterns (#1233): see `isolate_relationships`.
    pub(super) fn dispatch_plan_match(&self, match_clause: &MatchClause, where_clause: Option<&WhereClause>, store: &GraphStore) -> ExecutionResult<OperatorBox> {
        let unrolled = Self::unroll_fixed_length_closes(match_clause);
        let match_clause = unrolled.as_ref().unwrap_or(match_clause);
        let stitched = Self::stitch_paths(match_clause);
        let match_clause = stitched.as_ref().unwrap_or(match_clause);
        if let Some((clause, distinct)) = Self::isolate_relationships(match_clause, where_clause) {
            let plan = self.dispatch_plan_match_inner(&clause, where_clause, store)?;
            return Ok(Box::new(FilterOperator::new(plan, distinct)));
        }
        self.dispatch_plan_match_inner(match_clause, where_clause, store)
    }

    /// `(a)-[:R*3]->(a)` is `(a)-[:R]->()-[:R]->()-[:R]->(a)` (#1614).
    ///
    /// A fixed-length relationship pattern is a trail of exactly that many
    /// hops -- the same relation the single hops describe, with the same
    /// relationship isomorphism along it. Written as hops, a loop back to its
    /// own start is a cycle the path builder can see and close with the fused
    /// join; as one variable-length segment it is a BFS that ends on a bound
    /// node and tests each path it finds.
    ///
    /// Only where it matters and only where it is the same question: the
    /// segment lands on a variable that occurs elsewhere in the path, names no
    /// relationship variable (`[r:R*3]` binds `r` to a list, which three hops
    /// cannot), and the path carries no written restrictor or selector. The
    /// hop count is capped so an absurd exact length does not build an absurd
    /// plan. Inline relationship properties apply to every hop, as they did to
    /// the segment.
    pub(super) fn unroll_fixed_length_closes(match_clause: &MatchClause) -> Option<MatchClause> {
        const MAX_HOPS: usize = 8;
        let occurs_elsewhere = |path: &PathPattern, seg_idx: usize, var: &str| {
            (path.start.variable.as_deref() == Some(var))
                || path.segments.iter().enumerate().any(|(i, s)| i != seg_idx && s.node.variable.as_deref() == Some(var))
        };
        let unrollable = |path: &PathPattern, seg_idx: usize, seg: &PathSegment| -> Option<usize> {
            if !matches!(path.path_type, PathType::Normal) || path.restrictor_explicit || !matches!(path.selector, PathSelector::All) {
                return None;
            }
            let len = seg.edge.length.as_ref()?;
            let k = len.min?;
            if len.max != Some(k) || k == 0 || k > MAX_HOPS || seg.edge.variable.is_some() {
                return None;
            }
            let var = seg.node.variable.as_deref()?;
            occurs_elsewhere(path, seg_idx, var).then_some(k)
        };
        let any = match_clause.pattern.paths.iter().any(|p| {
            p.segments.iter().enumerate().any(|(i, s)| unrollable(p, i, s).is_some())
        });
        if !any {
            return None;
        }
        let mut clause = match_clause.clone();
        for path in &mut clause.pattern.paths {
            let original = path.clone();
            let mut segments = Vec::with_capacity(original.segments.len());
            for (i, seg) in original.segments.iter().enumerate() {
                match unrollable(&original, i, seg) {
                    Some(k) => {
                        let mut hop = seg.edge.clone();
                        hop.length = None;
                        for _ in 1..k {
                            segments.push(PathSegment {
                                edge: hop.clone(),
                                node: NodePattern { variable: None, labels: Vec::new(), properties: None, property_exprs: None },
                            });
                        }
                        segments.push(PathSegment { edge: hop, node: seg.node.clone() });
                    }
                    None => segments.push(seg.clone()),
                }
            }
            path.segments = segments;
        }
        Some(clause)
    }

    /// Comma-separated patterns that meet end to end are one path (#1614).
    ///
    /// `MATCH (a)-[:R]->(b), (b)-[:R]->(c), (c)-[:R]->(a)` and
    /// `MATCH (a)-[:R]->(b)-[:R]->(c)-[:R]->(a)` ask the same question: the
    /// segments are the same, and relationship isomorphism holds across a
    /// clause whichever way it is punctuated. Planned apart they were joined by
    /// hash, and the cycle they describe was never visible to the path builder
    /// -- so the fused close it picks for the second phrasing was never offered
    /// to the first. Joined here, before any path is planned, both get it.
    ///
    /// Two paths are joined where the end of one is the start of the other, in
    /// either orientation; a path read backwards is the same relation with its
    /// directions flipped. The node pattern at the join is kept from the path
    /// that is read first, so the one dropped may carry nothing the kept one
    /// does not: `propagate_shared_variable_labels` has usually copied the
    /// kept one's labels onto it by now. Only plain paths take part -- no path variable, no
    /// shortestPath, no written restrictor or selector, no variable-length
    /// segment -- because each of those binds something to the path as
    /// written, and a stitched path is not the path that was written.
    ///
    /// `None` when nothing joins, so the common case clones nothing.
    pub(super) fn stitch_paths(match_clause: &MatchClause) -> Option<MatchClause> {
        let paths = &match_clause.pattern.paths;
        if paths.len() < 2 {
            return None;
        }
        fn plain(p: &PathPattern) -> bool {
            p.path_variable.is_none()
                && matches!(p.path_type, PathType::Normal)
                && !p.restrictor_explicit
                && matches!(p.selector, PathSelector::All)
                && !p.segments.is_empty()
                && p.segments.iter().all(|s| s.edge.length.is_none())
        }
        /// `dropped` constrains nothing that `kept` does not already.
        fn covered(dropped: &NodePattern, kept: &NodePattern) -> bool {
            dropped.labels.iter().all(|l| kept.labels.contains(l))
                && dropped.properties.iter().flat_map(|p| p.iter()).all(|(k, v)| {
                    kept.properties.as_ref().is_some_and(|d| d.get(k) == Some(v))
                })
                && dropped.property_exprs.as_ref().is_none_or(|p| p.is_empty())
        }
        fn end_node(p: &PathPattern) -> &NodePattern {
            p.segments.last().map(|s| &s.node).unwrap_or(&p.start)
        }
        /// `a` then `b`, where `a` ends on the variable `b` starts on and `b`'s
        /// start pattern constrains nothing `a`'s end does not.
        fn join(a: &PathPattern, b: &PathPattern) -> Option<PathPattern> {
            let shared = end_node(a).variable.as_ref()?;
            if b.start.variable.as_ref() != Some(shared) || !covered(&b.start, end_node(a)) {
                return None;
            }
            // `(p)-[r]->(q), (q)-[r]->(s)` names one relationship twice, which
            // means the same relationship; as two hops of one path it would
            // mean two distinct ones (#684), so it stays two paths.
            let names = |p: &PathPattern| {
                p.segments.iter().filter_map(|s| s.edge.variable.clone()).collect::<HashSet<_>>()
            };
            if !names(a).is_disjoint(&names(b)) {
                return None;
            }
            let mut out = a.clone();
            out.segments.extend(b.segments.iter().cloned());
            Some(out)
        }

        let mut paths = paths.clone();
        let mut changed = false;
        'again: loop {
            for i in 0..paths.len() {
                for j in 0..paths.len() {
                    if i == j || !plain(&paths[i]) || !plain(&paths[j]) {
                        continue;
                    }
                    let merged = join(&paths[i], &paths[j])
                        .or_else(|| join(&paths[i], &reversed_path(&paths[j])))
                        .or_else(|| join(&reversed_path(&paths[j]), &paths[i]));
                    if let Some(merged) = merged {
                        let (lo, hi) = (i.min(j), i.max(j));
                        paths.remove(hi);
                        paths[lo] = merged;
                        changed = true;
                        continue 'again;
                    }
                }
            }
            break;
        }
        if !changed {
            return None;
        }
        let mut clause = match_clause.clone();
        clause.pattern.paths = paths;
        Some(clause)
    }

    /// Relationship isomorphism between the comma-separated patterns of one
    /// MATCH clause (#1233).
    ///
    /// A relationship may appear once in a clause. #684 enforces that along one
    /// path, where the expand carries the relationships the path has walked; the
    /// patterns of `MATCH (p)-[:K]->(q), (q)-[:K]->(r)` are planned apart and
    /// joined, so each could claim the same relationship -- a self-loop answered
    /// `(d, d, d)` where Neo4j finds nothing. This returns the clause with its
    /// anonymous fixed-length relationships named, and the predicate that every
    /// two of them in different patterns differ.
    ///
    /// Only pairs that could be the same relationship are compared: two with
    /// disjoint types never are, so `MATCH (a)-[:K]->(b), (a)-[:L]->(c)` gets no
    /// filter and no extra bindings. A variable-length relationship across
    /// patterns is not covered. `None` when there is nothing to compare.
    ///
    /// Nor are pairs the clause's WHERE already keeps apart. Two relationships
    /// that share an endpoint variable are the same relationship only if their
    /// other endpoints are the same node, so `(p)-[:HAS_TAG]->(t1),
    /// (p)-[:HAS_TAG]->(t2) WHERE t1.name < t2.name` -- the usual way to ask
    /// for unordered pairs -- needs no check: with `t1 = t2` the WHERE is
    /// `x < x` and fails anyway. The check binds both relationships on every
    /// row, which cost LDBC BI-2 35% before this rule.
    pub(super) fn isolate_relationships(
        match_clause: &MatchClause,
        where_clause: Option<&WhereClause>,
    ) -> Option<(MatchClause, Expression)> {
        let paths = &match_clause.pattern.paths;
        if paths.len() < 2 {
            return None;
        }
        // (path, segment, variable, types, endpoint variables) of every
        // fixed-length relationship.
        type Rel<'a> = (usize, usize, Option<String>, &'a Vec<EdgeType>, [Option<String>; 2]);
        let rels: Vec<Rel> = paths
            .iter()
            .enumerate()
            .flat_map(|(pi, path)| {
                path.segments.iter().enumerate().filter(|(_, s)| s.edge.length.is_none()).map(move |(si, s)| {
                    let before = if si == 0 { &path.start.variable } else { &path.segments[si - 1].node.variable };
                    (pi, si, s.edge.variable.clone(), &s.edge.types, [before.clone(), s.node.variable.clone()])
                })
            })
            .collect();
        let conjuncts = where_clause.map(|w| flatten_and_predicates(&w.predicate)).unwrap_or_default();
        // The WHERE keeps the pair apart: they share one endpoint variable and
        // the WHERE makes their other endpoints differ.
        let kept_apart = |a: &[Option<String>; 2], b: &[Option<String>; 2]| -> bool {
            let (Some(a0), Some(a1), Some(b0), Some(b1)) = (&a[0], &a[1], &b[0], &b[1]) else { return false };
            if a0 == a1 || b0 == b1 {
                return false;
            }
            let (x, y) = if a0 == b0 && a1 != b1 {
                (a1, b1)
            } else if a0 == b1 && a1 != b0 {
                (a1, b0)
            } else if a1 == b0 && a0 != b1 {
                (a0, b1)
            } else if a1 == b1 && a0 != b0 {
                (a0, b0)
            } else {
                return false;
            };
            conjuncts.iter().any(|c| Self::implies_distinct(c, x, y))
        };
        let may_share = |a: &[EdgeType], b: &[EdgeType]| a.is_empty() || b.is_empty() || a.iter().any(|t| b.contains(t));
        let mut pairs = Vec::new();
        for i in 0..rels.len() {
            for j in i + 1..rels.len() {
                let same_name = matches!((&rels[i].2, &rels[j].2), (Some(x), Some(y)) if x == y);
                if rels[i].0 != rels[j].0
                    && !same_name
                    && may_share(rels[i].3, rels[j].3)
                    && !kept_apart(&rels[i].4, &rels[j].4)
                {
                    pairs.push((i, j));
                }
            }
        }
        if pairs.is_empty() {
            return None;
        }
        let mut clause = match_clause.clone();
        let mut names: Vec<Option<String>> = vec![None; rels.len()];
        let mut minted = 0;
        for &(i, j) in &pairs {
            for k in [i, j] {
                if names[k].is_none() {
                    names[k] = Some(match &rels[k].2 {
                        Some(v) => v.clone(),
                        None => {
                            let v = format!("__iso_rel_{minted}");
                            minted += 1;
                            clause.pattern.paths[rels[k].0].segments[rels[k].1].edge.variable = Some(v.clone());
                            v
                        }
                    });
                }
            }
        }
        let distinct = pairs
            .iter()
            .map(|&(i, j)| Expression::Binary {
                left: Box::new(Expression::Variable(names[i].clone().expect("named above"))),
                op: BinaryOp::Ne,
                right: Box::new(Expression::Variable(names[j].clone().expect("named above"))),
            })
            .reduce(|a, b| Expression::Binary { left: Box::new(a), op: BinaryOp::And, right: Box::new(b) })
            .expect("pairs is not empty");
        Some((clause, distinct))
    }

    /// Whether the conjunct `c` fails whenever `x` and `y` are the same node:
    /// `x <> y`, or `L < R`, `L > R`, `L <> R` where `R` is `L` with `x`
    /// renamed to `y`. With `x = y` both sides are one value, and a strict
    /// comparison of a value with itself is false or null.
    pub(super) fn implies_distinct(c: &Expression, x: &str, y: &str) -> bool {
        let Expression::Binary { left, op, right } = c else { return false };
        if !matches!(op, BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Gt) {
            return false;
        }
        fn rename(e: &Expression, from: &str, to: &str) -> Option<Expression> {
            // Only the shapes a pair comparison uses: a variable, a property of
            // one, a function over them. Anything else is not claimed.
            match e {
                Expression::Variable(v) => Some(Expression::Variable(if v == from { to.to_string() } else { v.clone() })),
                Expression::Property { variable, property } => Some(Expression::Property {
                    variable: if variable == from { to.to_string() } else { variable.clone() },
                    property: property.clone(),
                }),
                Expression::Function { name, args, distinct } => Some(Expression::Function {
                    name: name.clone(),
                    args: args.iter().map(|a| rename(a, from, to)).collect::<Option<Vec<_>>>()?,
                    distinct: *distinct,
                }),
                _ => None,
            }
        }
        let pairs_up = |l: &Expression, r: &Expression, a: &str, b: &str| {
            let mut vars = HashSet::new();
            Self::collect_expression_variables(l, &mut vars);
            vars.contains(a) && !vars.contains(b) && rename(l, a, b).as_ref() == Some(r)
        };
        pairs_up(left, right, x, y) || pairs_up(left, right, y, x)
    }

    pub(super) fn dispatch_plan_match_inner(&self, match_clause: &MatchClause, where_clause: Option<&WhereClause>, store: &GraphStore) -> ExecutionResult<OperatorBox> {
        let (graph_native, forced, asked_for_cost) = {
            let f = self.forcing.lock().unwrap();
            (f.graph_native.unwrap_or(self.config.graph_native), f.plan, f.graph_native == Some(true))
        };
        // The cost-based enumerator can choose operators no subgraph can
        // confine (a worst-case-optimal join); a scoped plan takes the
        // default planner, whose operators all can (#337).
        let graph_native = graph_native && self.subgraph.is_none();
        if let Some(n) = forced {
            // A pattern the enumerator cannot plan has the one plan the
            // default planner gives it, so `plan=1` is that plan and any
            // other number does not exist. Refused rather than run as plan 1:
            // a harness comparing "plan 2" with plan 1 would be comparing a
            // plan with itself and could never fail.
            if let Some(why) = Self::not_enumerable(match_clause) {
                if n == 1 {
                    note_forceable_plans(1);
                    return self.plan_match(match_clause, where_clause, store);
                }
                return Err(ExecutionError::PlanningError(format!(
                    "cannot honour CYPHER plan={n}: this MATCH has one plan, because the \
                     cost-based enumerator does not plan {why}"
                )));
            }
            let plan = self.plan_match_native(match_clause, where_clause, store, n - 1)?;
            Self::note_native_plan_count();
            return Ok(plan);
        }
        if graph_native && !asked_for_cost && Self::is_cyclic(match_clause) {
            // A cyclic pattern closes on a TrieJoin in the default planner,
            // which counts parallel relationships correctly. The enumerator's
            // plan closes it with an ExpandInto behind relationship-uniqueness
            // Filters, which its TrieJoin rewrite cannot merge across, so with
            // the graph-native planner on (the default from #1729 until
            // v1.18.0, opt-in since) cyclic
            // patterns lost their worst-case-optimal join (#2249, PERF-07).
            // Until the enumerator's TrieJoin binds relationships with their
            // multiplicity, a cycle goes to the planner that plans it right.
            // Only by default: `CYPHER planner=cost` asks for the enumerator
            // by name, and gets it.
            return self.plan_match(match_clause, where_clause, store);
        }
        let nearest_pending = self.nearest.lock().unwrap().is_some();
        if graph_native
            && !asked_for_cost
            && (nearest_pending || where_clause.is_some_and(|w| Self::uses_default_only_index(&w.predicate)))
        {
            // The same, for predicates only the default planner answers from an
            // index: `subsumes()` from a hierarchy (OEH) index and the
            // `point.*` functions from a point index (NDS-04). The enumerator
            // plans them as generic filters, which on a hierarchy query meant
            // a plan that ran past its deadline and on a point query a full
            // scan (hier_cross_hierarchy, index_definitions_survive_restart).
            // A pending nearest scan (`ORDER BY point.distance(...) LIMIT k`,
            // found before the MATCH is planned) is consumed only there too.
            return self.plan_match(match_clause, where_clause, store);
        }
        if graph_native {
            match self.plan_match_native(match_clause, where_clause, store, 0) {
                Ok(plan) => {
                    Self::note_native_plan_count();
                    Ok(plan)
                }
                Err(_) => {
                    // Fallback to legacy planner for patterns the graph-native
                    // planner can't handle (e.g., no labels, variable-length paths)
                    //
                    // `plan=1` takes the same fallback for a pattern the
                    // enumerator does not plan, so that MATCH has one plan.
                    // Any other refusal fails `plan=1` too: it has none.
                    note_forceable_plans(usize::from(Self::not_enumerable(match_clause).is_some()));
                    self.plan_match(match_clause, where_clause, store)
                }
            }
        } else {
            self.plan_match(match_clause, where_clause, store)
        }
    }

    /// Whether a WHERE calls a function only the default planner answers from
    /// an index: `subsumes` (hierarchy index) or `point.*` (point index). Looks
    /// through AND/OR/NOT and comparisons, where those planners find them.
    pub(super) fn uses_default_only_index(e: &Expression) -> bool {
        match e {
            Expression::Function { name, args, .. } => {
                let n = name.to_ascii_lowercase();
                n == "subsumes" || n.starts_with("point.") || args.iter().any(Self::uses_default_only_index)
            }
            Expression::Binary { left, right, .. } => {
                Self::uses_default_only_index(left) || Self::uses_default_only_index(right)
            }
            Expression::Unary { expr, .. } => Self::uses_default_only_index(expr),
            _ => false,
        }
    }

    /// Whether this MATCH's pattern closes a cycle: some relationship joins two
    /// node variables its other relationships already connect (#2249). Each
    /// anonymous node is its own; a relationship from a node to itself is a
    /// cycle of one.
    pub(super) fn is_cyclic(match_clause: &MatchClause) -> bool {
        let mut parent: Vec<usize> = Vec::new();
        let mut named: HashMap<String, usize> = HashMap::new();
        fn find(parent: &mut Vec<usize>, mut x: usize) -> usize {
            while parent[x] != x {
                parent[x] = parent[parent[x]];
                x = parent[x];
            }
            x
        }
        let mut id = |node: &crate::query::ast::NodePattern, parent: &mut Vec<usize>| -> usize {
            let fresh = |parent: &mut Vec<usize>| {
                parent.push(parent.len());
                parent.len() - 1
            };
            match &node.variable {
                Some(v) => *named.entry(v.clone()).or_insert_with(|| fresh(parent)),
                None => fresh(parent),
            }
        };
        for path in &match_clause.pattern.paths {
            let mut prev = id(&path.start, &mut parent);
            for segment in &path.segments {
                let next = id(&segment.node, &mut parent);
                let (a, b) = (find(&mut parent, prev), find(&mut parent, next));
                if a == b {
                    return true;
                }
                parent[a] = b;
                prev = next;
            }
        }
        false
    }

    /// Fold the candidate count of the MATCH `plan_match_native` just planned
    /// into [`FORCEABLE_PLANS`]; it left that count in `PLAN_DIAGNOSTICS`.
    pub(super) fn note_native_plan_count() {
        if let Some(n) = PLAN_DIAGNOSTICS.with(|d| d.borrow().as_ref().map(|d| d.candidates_evaluated)) {
            note_forceable_plans(n);
        }
    }

    /// Why the cost-based enumerator cannot plan this MATCH exactly, or `None`
    /// when it can (#1616).
    ///
    /// Its pattern graph keeps nodes, single-type relationships in a stated
    /// direction and literal inline properties. Anything else it would drop
    /// rather than plan -- a length bound, a path variable, `shortestPath` --
    /// and a plan that drops part of the pattern answers a different query.
    /// Such a MATCH goes to the default planner, as `SAMYAMA_GRAPH_NATIVE` has
    /// always done on an error; checking up front makes that fallback cover
    /// the shapes that used to be planned wrongly instead of refused.
    pub(super) fn not_enumerable(match_clause: &MatchClause) -> Option<&'static str> {
        use crate::query::ast::{Direction, PathRestrictor, PathSelector, PathType};
        if match_clause.pattern.paths.is_empty() {
            return Some("an empty pattern");
        }
        for path in &match_clause.pattern.paths {
            if path.path_variable.is_some() {
                return Some("a named path");
            }
            if path.path_type != PathType::Normal || path.selector != PathSelector::All {
                return Some("a shortest-path or selector pattern");
            }
            if path.restrictor != PathRestrictor::Trail {
                return Some("a path restrictor other than TRAIL");
            }
            let nodes = std::iter::once(&path.start).chain(path.segments.iter().map(|s| &s.node));
            for node in nodes {
                if node.property_exprs.as_ref().is_some_and(|m| !m.is_empty()) {
                    return Some("an inline property that is not a literal");
                }
            }
            for seg in &path.segments {
                let e = &seg.edge;
                if e.length.is_some() {
                    return Some("a variable-length relationship");
                }
                if e.direction == Direction::Both {
                    return Some("an undirected relationship");
                }
                if e.types.len() > 1 {
                    return Some("a relationship with more than one type");
                }
                if e.properties.as_ref().is_some_and(|m| !m.is_empty())
                    || e.property_exprs.as_ref().is_some_and(|m| !m.is_empty())
                {
                    return Some("a relationship with inline properties");
                }
            }
        }
        None
    }

    /// The clause the enumerator plans, and the predicates its pattern graph
    /// does not carry by itself (#1616):
    ///
    /// - every anonymous node and relationship named, since the pattern
    ///   graph keys on names and dropped the unnamed ones;
    /// - every label of every occurrence of a node, since a scan reads only
    ///   the first label and an expand reads none;
    /// - every literal inline property of every occurrence, since the
    ///   pattern graph keeps only the first occurrence's;
    /// - that two relationships which could be the same one are not, since
    ///   nothing else in an enumerated plan keeps a pattern from walking one
    ///   relationship twice.
    pub(super) fn prepare_for_enumeration(match_clause: &MatchClause) -> (MatchClause, Vec<Expression>) {
        let mut clause = match_clause.clone();
        let mut extra = Vec::new();
        let mut minted = 0usize;
        let mut mint = |prefix: &str| {
            minted += 1;
            format!("__{prefix}_{}", minted - 1)
        };
        let mut rels: Vec<(String, Vec<EdgeType>)> = Vec::new();
        for path in clause.pattern.paths.iter_mut() {
            let nodes = std::iter::once(&mut path.start).chain(path.segments.iter_mut().map(|s| &mut s.node));
            for node in nodes {
                let var = node.variable.get_or_insert_with(|| mint("enum_node")).clone();
                if !node.labels.is_empty() {
                    extra.push(Expression::Function {
                        name: "hasLabels".to_string(),
                        args: vec![
                            Expression::Variable(var.clone()),
                            Expression::Literal(PropertyValue::Array(
                                node.labels.iter().map(|l| PropertyValue::String(l.as_str().to_string())).collect(),
                            )),
                        ],
                        distinct: false,
                    });
                }
                for (k, v) in node.properties.iter().flatten() {
                    extra.push(Expression::Binary {
                        left: Box::new(Expression::Property { variable: var.clone(), property: k.clone() }),
                        op: BinaryOp::Eq,
                        right: Box::new(Expression::Literal(v.clone())),
                    });
                }
            }
            for seg in path.segments.iter_mut() {
                let var = seg.edge.variable.get_or_insert_with(|| mint("enum_rel")).clone();
                rels.push((var, seg.edge.types.clone()));
            }
        }
        let may_share = |a: &[EdgeType], b: &[EdgeType]| a.is_empty() || b.is_empty() || a.iter().any(|t| b.contains(t));
        for i in 0..rels.len() {
            for j in i + 1..rels.len() {
                if rels[i].0 != rels[j].0 && may_share(&rels[i].1, &rels[j].1) {
                    extra.push(Expression::Binary {
                        left: Box::new(Expression::Variable(rels[i].0.clone())),
                        op: BinaryOp::Ne,
                        right: Box::new(Expression::Variable(rels[j].0.clone())),
                    });
                }
            }
        }
        (clause, extra)
    }

    /// Graph-native planner (ADR-015): enumerate candidate plans and run the
    /// `pick`-th cheapest, counting from 0 -- the cheapest unless `CYPHER
    /// plan=N` forced another (#1616).
    pub(super) fn plan_match_native(&self, match_clause: &MatchClause, where_clause: Option<&WhereClause>, store: &GraphStore, pick: usize) -> ExecutionResult<OperatorBox> {
        use crate::query::executor::cost_model::CostModelContext;
        use crate::query::executor::logical_plan::PatternGraph;
        use crate::query::executor::plan_enumerator::{enumerate_plans_with_context, EnumerationConfig};
        use crate::query::executor::physical_planner::logical_to_physical_with_estimates;

        if let Some(why) = Self::not_enumerable(match_clause) {
            return Err(ExecutionError::PlanningError(format!("the cost-based enumerator does not plan {why}")));
        }
        let (clause, extra) = Self::prepare_for_enumeration(match_clause);
        let predicate = where_clause
            .map(|w| w.predicate.clone())
            .into_iter()
            .chain(extra)
            .reduce(|a, b| Expression::Binary { left: Box::new(a), op: BinaryOp::And, right: Box::new(b) });
        let where_clause = predicate.map(|predicate| WhereClause { predicate });

        let pg = PatternGraph::from_match_clause(&clause);
        let catalog = store.catalog();
        let stats = store.statistics();
        // No correlation sketches: the enumerator gives every conjunct its own
        // `Filter`, so the pairwise estimate that reads them is never reached
        // from here, and building them samples 512 nodes of every label.
        let ctx = CostModelContext::with_store_stats(catalog, &stats, None);
        let config = EnumerationConfig {
            max_candidate_plans: self.config.max_candidate_plans,
        };

        let candidates = enumerate_plans_with_context(&pg, where_clause.as_ref(), &ctx, &store.property_index, &config);
        if candidates.is_empty() {
            return Err(ExecutionError::PlanningError("No valid plans enumerated".to_string()));
        }
        if pick >= candidates.len() {
            return Err(ExecutionError::PlanningError(format!(
                "cannot honour CYPHER plan={}: this MATCH has {} candidate plan{}; EXPLAIN \
                 under CYPHER planner=cost lists them",
                pick + 1,
                candidates.len(),
                if candidates.len() == 1 { "" } else { "s" }
            )));
        }

        // Collect candidate diagnostics before consuming
        let num_candidates = candidates.len();
        let candidate_summaries: Vec<(String, f64)> = candidates.iter().map(|(plan, cost)| {
            let desc = plan.display_plan(0);
            (desc, *cost)
        }).collect();
        let chosen_cost = candidates[pick].1;

        let (chosen_plan, _) = candidates.into_iter().nth(pick).expect("pick is in range");
        let physical = logical_to_physical_with_estimates(&chosen_plan, &ctx);

        // Store diagnostics in thread-local for EXPLAIN to pick up
        PLAN_DIAGNOSTICS.with(|diag| {
            *diag.borrow_mut() = Some(PlanDiagnostics {
                candidates_evaluated: num_candidates,
                chosen_plan_cost: chosen_cost,
                candidate_costs: candidate_summaries,
                chosen: pick,
            });
        });

        Ok(physical)
    }

    pub(super) fn plan_match(&self, match_clause: &MatchClause, where_clause: Option<&WhereClause>, store: &GraphStore) -> ExecutionResult<OperatorBox> {
        let pattern = &match_clause.pattern;

        if pattern.paths.is_empty() {
            return Err(ExecutionError::PlanningError("Match pattern has no paths".to_string()));
        }

        // QP-02/QP-03: Cost-based optimization — reorder paths by estimated cardinality (smallest first)
        let stats = store.statistics();
        let mut paths_with_cost: Vec<(usize, f64)> = pattern.paths.iter().enumerate().map(|(i, path)| {
            let cost = if let Some(label) = path.start.labels.first() {
                stats.estimate_label_scan(label) as f64
            } else {
                f64::MAX // All-nodes scan is most expensive
            };
            (i, cost)
        }).collect();
        paths_with_cost.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));

        // Handle multiple paths — use JoinOperator when paths share variables,
        // CartesianProductOperator otherwise.
        let mut operators: Vec<OperatorBox> = Vec::new();
        let mut path_vars: Vec<HashSet<String>> = Vec::new();

        // Pre-compute variable sets for each path
        let path_var_sets: Vec<HashSet<String>> = pattern.paths.iter().map(|path| {
            let mut vars = HashSet::new();
            if let Some(v) = &path.start.variable { vars.insert(v.clone()); }
            for seg in &path.segments {
                if let Some(v) = &seg.node.variable { vars.insert(v.clone()); }
                if let Some(v) = &seg.edge.variable { vars.insert(v.clone()); }
            }
            vars
        }).collect();

        // Decompose WHERE clause: assign each predicate to the first path that contains
        // all its referenced variables. Cross-path predicates are applied after path join.
        let all_where_preds = where_clause
            .map(|wc| flatten_and_predicates(&wc.predicate))
            .unwrap_or_default();
        let mut per_path_preds: Vec<Vec<Expression>> = vec![Vec::new(); pattern.paths.len()];
        let mut cross_path_predicates: Vec<Expression> = Vec::new();

        for pred in all_where_preds {
            let mut pred_vars = HashSet::new();
            Self::collect_expression_variables(&pred, &mut pred_vars);

            let target_path = path_var_sets.iter().position(|pvars| {
                pred_vars.is_empty() || pred_vars.iter().all(|v| pvars.contains(v))
            });
            if let Some(i) = target_path {
                per_path_preds[i].push(pred);
            } else {
                cross_path_predicates.push(pred);
            }
        }

        let mut anon_counter: usize = 0;

        for &(path_idx, _) in &paths_with_cost {
            let path = &pattern.paths[path_idx];

            // Build the ordered list of pattern nodes (start + each segment's node),
            // assigning variable names in written order (including anonymous nodes).
            // This is computed up front so anchor selection below can consider any
            // node in the pattern, not just the first one written.
            let mut path_nodes: Vec<PathNodeRef> = Vec::with_capacity(path.segments.len() + 1);
            path_nodes.push(PathNodeRef {
                var: path.start.variable.clone().unwrap_or_else(|| {
                    let name = format!("_anon_{}", anon_counter);
                    anon_counter += 1;
                    name
                }),
                labels: path.start.labels.clone(),
                properties: path.start.properties.clone(),
            });
            for segment in &path.segments {
                path_nodes.push(PathNodeRef {
                    var: segment.node.variable.clone().unwrap_or_else(|| {
                        let name = format!("_anon_{}", anon_counter);
                        anon_counter += 1;
                        name
                    }),
                    labels: segment.node.labels.clone(),
                    properties: segment.node.properties.clone(),
                });
            }
            let start_var = path_nodes[0].var.clone();

            // QP-05: Anchor selection — pick the node the *whole path* is
            // cheapest from, not the node with the cheapest scan. Traversal
            // toward earlier-written nodes uses the reversed edge direction.
            //
            // shortestPath and named path variables stay excluded: both
            // materialise a path and assume forward traversal order from the
            // start. Variable-length hops used to be excluded too, which meant
            // any pattern containing a `*` always started at its first written
            // node — LDBC IC6 among them. `build_path_from_anchor` now
            // reverses those segments, so the restriction is no longer needed.
            let uses_fused_gpml = std::env::var("SAMYAMA_LEGACY_GPML_DFS").as_deref() != Ok("1")
                && path.segments.len() > 1
                && matches!(path.path_type, PathType::Normal)
                && (path.restrictor_explicit
                    || path.restrictor != crate::query::ast::PathRestrictor::Trail
                    || path.selector != crate::query::ast::PathSelector::All);
            let anchor_eligible = path.path_variable.is_none()
                && !uses_fused_gpml
                && !matches!(path.path_type, PathType::Shortest | PathType::AllShortest);
            let anchor_idx = match self.hinted_anchor(&path_nodes, anchor_eligible)? {
                // A `USING` hint names where to start (#1675).
                Some(i) => i,
                None if anchor_eligible => {
                    choose_anchor_index(path, &path_nodes, &per_path_preds[path_idx], store)
                }
                None => 0,
            };

            let (mut path_operator, deferred_predicates): (OperatorBox, Vec<Expression>) =
                if anchor_eligible && anchor_idx > 0 {
                    self.build_path_from_anchor(path, &path_nodes, anchor_idx, &per_path_preds[path_idx], store)?
                } else {
            // Merge inline start node properties into predicates for index selection.
            // Without this, {prop: val} in MATCH patterns falls back to NodeScan + Filter
            // instead of IndexScan. See ADR-015 for context.
            if let Some(ref props) = path.start.properties {
                for (prop_name, prop_value) in props {
                    per_path_preds[path_idx].push(Expression::Binary {
                        left: Box::new(Expression::Property {
                            variable: start_var.clone(),
                            property: prop_name.clone(),
                        }),
                        op: BinaryOp::Eq,
                        right: Box::new(Expression::Literal(prop_value.clone())),
                    });
                }
            }

            // Optimization: Check for index usage (using this path's assigned predicates).
            // Recognizes both `n.prop OP literal` and `literal OP n.prop` operand orders.
            let mut remaining_predicates: Vec<Expression> = per_path_preds[path_idx].clone();
            let hinted = self.hinted_scan(&start_var, &path.start.labels, &remaining_predicates, store)?;
            let mut path_operator: OperatorBox = if let Some(op) = hinted {
                op
            } else if let Some((idx, ids)) =
                find_id_predicate(&start_var, &remaining_predicates)
            {
                // `id()` before any index: it is unique by construction, so
                // there is nothing for a cost model to weigh. Without this,
                // `MATCH (n) WHERE id(n) = 5` scanned the whole label and
                // filtered (#538).
                //
                // The label, if the pattern named one, still has to be
                // checked -- `MATCH (n:Person) WHERE id(n) = 5` must not
                // match a node of another label that happens to hold that id.
                remaining_predicates.remove(idx);
                Box::new(
                    NodeByIdOperator::new(ids, start_var.clone())
                        .with_labels(path.start.labels.clone()),
                )
            } else if let Some((idx, label, property, op, val)) =
                find_index_predicate(&start_var, &path.start.labels, &remaining_predicates, store)
            {
                // Before the remove, so the index it skips is still the scan's.
                let other_end =
                    range_other_end(&start_var, &property, &op, &val, &remaining_predicates, idx);
                // The range conjunct stays in the WHERE filter (a range scan
                // answers none), so the scan's bounds may be loose -- and it
                // stays *here*, in this subplan, rather than by grace of the
                // re-application at the end of `plan_inner`. That net is
                // skipped whenever the query has a `WITH`, and an
                // optional-scoped conjunct is routed past it to a join that
                // does not apply it, so both shapes returned the excluded
                // bound: `p.id > 100 WITH p` answered 100 (#2107).
                if op == BinaryOp::Eq {
                    remaining_predicates.remove(idx);
                }
                let scan = IndexScanOperator::new(start_var.clone(), label, property, op, val)
                    .with_loose_bounds();
                Box::new(match other_end {
                    Some(end) => scan.with_other_end(end),
                    None => scan,
                })
            } else if let Some(op) = point_index_scan(&start_var, &path.start.labels, &remaining_predicates, store) {
                // A spatial predicate on an R-tree-indexed property (#1618).
                // The predicate stays in the filter: the region is a superset.
                op
            } else if let Some(op) = self.nearest_scan(&start_var, &remaining_predicates) {
                // `ORDER BY point.distance(n.p, c) LIMIT k` over the R-tree
                // (#2255). The Sort and Limit above stay: this is a superset.
                op
            } else {
                Box::new(NodeScanOperator::new(
                    start_var.clone(),
                    path.start.labels.clone(),
                ))
            };

            // Note: start node inline properties are already merged into per_path_preds
            // above, so they're handled via IndexScan or remaining_predicates Filter.
            // No separate FilterOperator needed here.

            // Split remaining predicates: those referencing only start_var can be pushed
            // down now; those referencing later-path variables must be deferred until
            // after all ExpandOperators have materialized those variables.
            let mut early_predicates: Vec<Expression> = Vec::new();
            let mut deferred_predicates: Vec<Expression> = Vec::new();
            for pred in remaining_predicates {
                let mut pred_vars = HashSet::new();
                Self::collect_expression_variables(&pred, &mut pred_vars);
                // Push down only if predicate references exclusively the start variable
                // (or no variables at all, e.g., literal expressions)
                if pred_vars.is_empty() || pred_vars.iter().all(|v| v == &start_var) {
                    early_predicates.push(pred);
                } else {
                    deferred_predicates.push(pred);
                }
            }
            if !early_predicates.is_empty() {
                let filter_expr = early_predicates.into_iter().reduce(|acc, pred| {
                    Expression::Binary {
                        left: Box::new(acc),
                        op: BinaryOp::And,
                        right: Box::new(pred),
                    }
                }).unwrap();
                path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
            }

            // Check for shortestPath / allShortestPaths
            if matches!(path.path_type, PathType::Shortest | PathType::AllShortest) && !path.segments.is_empty() {
                // shortestPath: use BFS-based ShortestPathOperator
                let last_segment = path.segments.last().unwrap();
                let target_var = last_segment.node.variable.as_ref()
                    .ok_or_else(|| ExecutionError::PlanningError("shortestPath target must have a variable".to_string()))?
                    .clone();
                let edge_types: Vec<String> = last_segment.edge.types.iter()
                    .map(|t| t.as_str().to_string())
                    .collect();
                let all_paths = matches!(path.path_type, PathType::AllShortest);

                // We need the target node to be scanned too — create a CartesianProduct with target scan.
                //
                // The target gets the same `id()` anchoring the start already
                // got (#538), because without it only *one* endpoint was
                // pinned: `WHERE id(a) = 1 AND id(b) = 6` planned as
                // `NodeById(a) x NodeScan(b)`, so the BFS ran once per node in
                // the label and a filter above discarded all but one result.
                // Measured against the same query written with inline
                // properties, that cost 329x (#584).
                let target_id_pred = find_id_predicate(&target_var, &deferred_predicates);
                let target_scan: OperatorBox = match &target_id_pred {
                    Some((_, ids)) => {
                        let mut op = NodeByIdOperator::new(ids.clone(), target_var.clone());
                        if !last_segment.node.labels.is_empty() {
                            // A scan by id bypasses the label index, so the
                            // pattern's labels still have to be checked.
                            op = op.with_labels(last_segment.node.labels.clone());
                        }
                        Box::new(op) as OperatorBox
                    }
                    // Then an indexed property, for the same reason and by the
                    // same argument. `WHERE a.seq = 0 AND b.seq = 5` planned as
                    // `IndexScan(a) x NodeScan(b)` -- the WHERE form of what the
                    // inline form `(b:N {seq: 5})` already got right, which is
                    // why this went unnoticed (#584).
                    None => match find_index_predicate(
                        &target_var,
                        &last_segment.node.labels,
                        &deferred_predicates,
                        store,
                    ) {
                        Some((_, label, property, op, val)) => Box::new(IndexScanOperator::new(
                            target_var.clone(),
                            label,
                            property,
                            op,
                            val,
                        )),
                        // Then an indexed **inline** property. `#584` taught
                        // the `WHERE` form to use the index and left this one
                        // behind, so `shortestPath((a {id: 1})-[*]-(b {id: 2}))`
                        // -- which is how the pattern is actually written --
                        // planned `IndexScan(a) x NodeScan(b)`: the source
                        // seeked and the target scanned the whole label.
                        //
                        // On FinBench SF10 that scan was the entire cost of
                        // CR-3. Making the BFS bidirectional first (#1050)
                        // moved it 541 ms -> 547 ms, because the search was
                        // never what the query was spending its time on.
                        None => match inline_index_scan(
                            &target_var,
                            &last_segment.node.labels,
                            last_segment.node.properties.as_ref(),
                            store,
                        ) {
                            Some(op) => op,
                            None => Box::new(NodeScanOperator::new(
                                target_var.clone(),
                                last_segment.node.labels.clone(),
                            )),
                        },
                    },
                };
                // Add property filter for target node, and push ready `WHERE`
                // predicates on `{target_var}` (and cross-endpoint predicates
                // on `{start_var, target_var}`) BEFORE `ShortestPathOperator`
                // (#2585, ALGO-16) so selective endpoint predicates prune
                // candidate pairs prior to path search instead of after.
                let target_op = if let Some(ref props) = last_segment.node.properties {
                    if !props.is_empty() {
                        let filter_expr = self.build_property_filter(&target_var, props);
                        Box::new(FilterOperator::new(target_scan, filter_expr)) as OperatorBox
                    } else {
                        target_scan
                    }
                } else {
                    target_scan
                };
                let mut target_bound = HashSet::new();
                target_bound.insert(target_var.clone());
                let target_op =
                    Self::apply_ready_predicates(target_op, &mut deferred_predicates, &target_bound);

                let combined: OperatorBox =
                    Box::new(CartesianProductOperator::new(path_operator, target_op));
                let mut pair_bound = HashSet::new();
                pair_bound.insert(start_var.clone());
                pair_bound.insert(target_var.clone());
                let combined =
                    Self::apply_ready_predicates(combined, &mut deferred_predicates, &pair_bound);
                path_operator = Box::new(ShortestPathOperator::new(
                    combined,
                    start_var.clone(),
                    target_var.clone(),
                    path.path_variable.clone(),
                    edge_types,
                    last_segment.edge.direction.clone(),
                    all_paths,
                ));
            } else if uses_fused_gpml {
                use crate::query::executor::gpml_automaton::GpmlPathAutomatonOperator;
                use crate::query::executor::gpml_semiring::GpmlSegmentSpec;

                let m = path.segments.len();
                let mut gpml_segs = Vec::with_capacity(m);
                let mut same_as_earlier = Vec::with_capacity(m);
                let mut bound: HashSet<String> = HashSet::new();
                bound.insert(start_var.clone());

                for (seg_idx, segment) in path.segments.iter().enumerate() {
                    let target_var = path_nodes[seg_idx + 1].var.clone();
                    let earlier = path_nodes[..=seg_idx]
                        .iter()
                        .position(|pn| pn.var == target_var);
                    same_as_earlier.push(earlier);

                    let (min_hops, max_hops, rel_is_list) = match &segment.edge.length {
                        Some(len) => (len.min.unwrap_or(1), len.max.unwrap_or(usize::MAX), true),
                        None => (1, 1, false),
                    };
                    let mut target_props: Vec<(String, PropertyValue)> = segment
                        .node
                        .properties
                        .as_ref()
                        .map(|m_props| m_props.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
                        .unwrap_or_default();
                    target_props.sort_by(|a, b| a.0.cmp(&b.0));
                    let target_ids = if target_props.is_empty() {
                        None
                    } else {
                        self.resolve_target_ids(&segment.node.labels, &target_props, store)
                    };

                    gpml_segs.push(GpmlSegmentSpec {
                        edge_types: segment
                            .edge
                            .types
                            .iter()
                            .map(|t| t.as_str().to_string())
                            .collect(),
                        type_ids: None,
                        direction: segment.edge.direction.clone(),
                        min_hops,
                        max_hops,
                        edge_properties: segment.edge.properties.clone().unwrap_or_default(),
                        rel_variable: segment
                            .edge
                            .variable
                            .as_deref()
                            .map(std::sync::Arc::from),
                        rel_is_list,
                        target_var: std::sync::Arc::from(target_var.as_str()),
                        target_var_named: segment.node.variable.is_some(),
                        target_labels: segment.node.labels.clone(),
                        target_props,
                        target_ids: target_ids.map(std::sync::Arc::new),
                    });
                    bound.insert(target_var);
                    if let Some(ref ev) = segment.edge.variable {
                        bound.insert(ev.clone());
                    }
                }

                let track_edges_clause =
                    pattern.paths.len() > 1 && path.restrictor == crate::query::ast::PathRestrictor::Trail;
                path_operator = Box::new(GpmlPathAutomatonOperator::new(
                    path_operator,
                    start_var.clone(),
                    gpml_segs,
                    same_as_earlier,
                    path.restrictor,
                    path.selector,
                    path.path_variable.clone(),
                    track_edges_clause,
                    true,
                ));
                path_operator = Self::apply_ready_predicates(
                    path_operator,
                    &mut deferred_predicates,
                    &bound,
                );
            } else {
                // Normal path: use ExpandOperator for each segment
                let mut current_var = start_var.clone();
                // Variables bound so far, so a deferred predicate can be
                // applied the moment its last variable arrives rather than
                // after the whole path (#328).
                let mut bound: HashSet<String> = HashSet::new();
                bound.insert(start_var.clone());
                // Relationship isomorphism (#684): a pattern with more than one
                // segment must not walk the same edge twice. The first expand
                // built is the first to execute, so it clears history from an
                // earlier clause — the rule is per-clause.
                let track_edges = path.segments.len() > 1;
                let mut first_expand = true;
                // A closing segment the previous expand has already bound as a
                // fused cyclic close (#1614). What is left of it is its
                // bookkeeping: the relationship variable it names, a filter on
                // that relationship's inline properties, and the walk
                // continuing from the node it closed onto.
                let mut fused_close: Option<FusedCloseSegment> = None;
                for (seg_idx, segment) in path.segments.iter().enumerate() {
                    let target_var = path_nodes[seg_idx + 1].var.clone();

                    if let Some(close) = fused_close.take() {
                        if let Some(predicate) = close.edge_predicate {
                            path_operator = Box::new(FilterOperator::new(path_operator, predicate));
                        }
                        if let Some(ev) = &segment.edge.variable {
                            bound.insert(ev.clone());
                        }
                        path_operator = Self::apply_ready_predicates(
                            path_operator,
                            &mut deferred_predicates,
                            &bound,
                        );
                        current_var = target_var;
                        continue;
                    }

                    // An inline relationship property constraint has to be
                    // applied; it used to be dropped, so
                    // `MATCH ()-[r:R {num: 2}]->()` returned every `:R` (#649).
                    // An anonymous relationship gets a name to filter on.
                    let edge_filter = self.edge_property_filter(&segment.edge, seg_idx);
                    let edge_var = match &edge_filter {
                        Some((var, _)) => Some(var.clone()),
                        None => segment.edge.variable.clone(),
                    };
                    let edge_types: Vec<String> = segment.edge.types.iter()
                        .map(|t| t.as_str().to_string())
                        .collect();

                    if let Some(ref length) = segment.edge.length {
                        // Variable-length traversal: BFS expand over [min, max] hops.
                        let min_hops = length.min.unwrap_or(1);
                        let max_hops = length.max.unwrap_or(usize::MAX);
                        let mut expand = VarLengthExpandOperator::new(
                            path_operator,
                            current_var.clone(),
                            target_var.clone(),
                            edge_types,
                            segment.edge.direction.clone(),
                            min_hops,
                            max_hops,
                        );
                // Inline relationship properties, e.g. `-[:R* {year: 1988}]->`.
                // The operator had nowhere to put these and the planner
                // dropped them, so the pattern matched every path and the
                // filter failed *open* (#934).
                if let Some(props) = &segment.edge.properties {
                    if !props.is_empty() {
                        expand = expand.with_edge_properties(props.clone());
                    }
                }
                if self
                    .trail_enumeration
                    .load(std::sync::atomic::Ordering::Relaxed)
                {
                    expand = expand.with_trail_enumeration();
                }
                // The restrictor the query asked for, which overrides the inference
                // above: `multiplicity_is_observable` guesses at intent from query
                // shape, and a written `ACYCLIC` is not a guess (#1141).
                expand = expand.with_restrictor(path.restrictor);
                expand = expand.with_restrictor_explicit(path.restrictor_explicit);
                    expand = expand.with_selector(path.selector);
                        // Relationship isomorphism applies to a var-length segment too: an
                        // edge an earlier segment of this clause walked is not available to
                        // it. `ExpandOperator` has done this since #684; this path did not
                        // inherit it, so `(a)-[:R]-(y)-[:R*1..1]-(z)` over one edge answered
                        // a row where openCypher answers none (#710).
                        if track_edges {
                            expand = expand.with_edge_isolation(first_expand);
                            first_expand = false;
                        }
                        if let Some(ref pv) = path.path_variable {
                            expand = expand.with_path_variable(pv.clone());
                        }
                        // `MATCH (a)-[r:T*]->(b)` binds `r` to the list of
                        // relationships traversed. Dropping it made the query
                        // fail with "Variable not found: r" (#652).
                        if let Some(ref rv) = segment.edge.variable {
                            expand = expand.with_rel_variable(rv.clone());
                        }
                        // If the destination resolves to exactly one node, the
                        // question is "can each source reach *this* node",
                        // which one reversed BFS answers for every row. LDBC
                        // IC6 reaches this operator with thousands of candidate
                        // friends and one pinned person; without the pin each
                        // candidate expands its own two-hop neighbourhood.
                        //
                        // `min_hops <= 1` because a set keyed on shortest
                        // distance cannot answer `*2..n` correctly, and no path
                        // variable because a membership test yields no path.
                        if path.path_variable.is_none() && min_hops <= 1 {
                            if let Some(pinned) = pinned_target_for(
                                &target_var,
                                &deferred_predicates,
                                segment.node.properties.as_ref(),
                                store,
                            ) {
                                expand = expand.with_pinned_target(pinned);
                            }
                        }
                        // Prune non-matching endpoints before a record is
                        // built. The filter below stays: this is pruning, not a
                        // replacement (#1063).
                        expand = self.push_varlen_target_props(
                            expand,
                            &target_var,
                            &segment.node.labels,
                            segment.node.properties.as_ref(),
                            store,
                        );
                        path_operator = if !segment.node.labels.is_empty() {
                            Box::new(expand.with_target_labels(segment.node.labels.clone()))
                        } else {
                            Box::new(expand)
                        };
                        if let Some(ref props) = segment.node.properties {
                            if !props.is_empty() {
                                let filter_expr = self.build_property_filter(&target_var, props);
                                path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
                            }
                        }
                        bound.insert(target_var.clone());
                        if let Some(ev) = &segment.edge.variable {
                            bound.insert(ev.clone());
                        }
                        path_operator = Self::apply_ready_predicates(
                            path_operator,
                            &mut deferred_predicates,
                            &bound,
                        );
                        current_var = target_var;
                        continue;
                    }

                    // A variable already bound has to be *matched*, not
                    // rebound. `ExpandOperator` binds its target
                    // unconditionally, so `MATCH (b)-->(b)` bound the far end
                    // of each edge over the near one and every edge matched --
                    // a graph containing no self-relationships at all returned
                    // one row per edge (#639). Expanding into a synthetic name
                    // and requiring the two to be equal is what a repeated
                    // variable means; the walk then continues from the
                    // original, which the filter has just proved is the same
                    // node.
                    let self_ref = bound.contains(&target_var);
                    let expand_var = if self_ref {
                        format!("__self_{target_var}_{seg_idx}")
                    } else {
                        target_var.clone()
                    };
                    let mut expand = ExpandOperator::new(
                        path_operator,
                        current_var.clone(),
                        expand_var.clone(),
                        edge_var,
                        edge_types,
                        segment.edge.direction.clone(),
                    );
                    if track_edges {
                        expand = expand.with_edge_isolation(first_expand);
                        first_expand = false;
                    }
                    // A closing hop back onto an already-bound variable can
                    // only land on that node. Without this the expand walks
                    // every neighbour and the `__self_x = x` filter below
                    // discards all but one — BI-17's triangle close is ~41
                    // neighbours per person over ~17.8M paths (#195).
                    if self_ref {
                        expand = expand.with_target_bound_var(target_var.clone());
                    }
                    // If the *next* segment closes the pattern back onto a
                    // variable already bound, this expand's target must be a
                    // neighbour of that variable — so test it here, during the
                    // walk, instead of building a row for every candidate and
                    // discarding it two operators later.
                    //
                    // LDBC BI-17 is the case:
                    // `(a)-[:KNOWS]-(b)-[:KNOWS]-(c)-[:KNOWS]-(a)`. This
                    // expand binds `c`, and at SF1 it builds ~3.2M rows for
                    // the closing hop to reduce to 387,573 triangles. Pruning
                    // during the walk is the row-count half of #1082, whose
                    // full form (a sorted-merge intersection) measured a 170x
                    // ceiling (#1086).
                    //
                    // Directions are carried through rather than required to
                    // be undirected. The closing segment runs
                    // `target -> next_target`, so an `Outgoing` close is
                    // proved by `next_target`'s *incoming* list. FinBench CR-4
                    // -- `(a)-[:TRANSFER]->(b)-[:TRANSFER]->(c)-[:TRANSFER]->(a)`,
                    // the money-laundering motif -- is exactly this shape, and
                    // the first version refused it (#1090).
                    //
                    // Same edge types on both segments, and neither
                    // variable-length: the test binary-searches one type's
                    // sorted list, so it has to be the type the close will
                    // traverse.
                    //
                    // This prunes and never widens: a row it rejects has no
                    // edge to close on, and a row it keeps still faces the
                    // closing hop, which also enforces relationship
                    // isomorphism.
                    if !self_ref {
                        if let Some(next) = path.segments.get(seg_idx + 1) {
                            let next_target = &path_nodes[seg_idx + 2].var;
                            let same_types = !segment.edge.types.is_empty()
                                && next.edge.types.len() == segment.edge.types.len()
                                && next.edge.types.iter().zip(segment.edge.types.iter())
                                    .all(|(a, b)| a.as_str() == b.as_str());
                            // Not `current_var`: `(a)-[:R]-(b)-[:R]-(c)-[:R]-(b)`
                            // closes back onto this expand's *source*, and
                            // every `c` it produces is a neighbour of `b` by
                            // construction. The test would be satisfied by
                            // every candidate and cost a binary search each
                            // time to reject none. The closing hop still does
                            // the real work there, which is finding a second,
                            // distinct `b`-`c` edge.
                            let closes_onto_bound = bound.contains(next_target)
                                && *next_target != target_var
                                && *next_target != current_var;
                            if closes_onto_bound
                                && same_types
                                && next.edge.length.is_none()
                                && segment.edge.length.is_none()
                            {
                                expand = expand.with_co_neighbour(
                                    next_target.clone(),
                                    next.edge.direction.clone(),
                                );
                            }
                            // The fused form of the same close (#1614): this
                            // expand binds the closing relationship too, so
                            // the closing segment needs no expand into a
                            // synthetic name and no equality filter. The
                            // candidate set is the intersection of the two
                            // adjacency lists, and every element of it is a
                            // match -- the worst-case-optimal join for a
                            // cycle, which PERF-07 asks the planner to pick
                            // by itself.
                            if let Some((close_edge_var, predicate)) = self.fused_close_for(
                                segment, next, seg_idx + 1, next_target, &target_var, &current_var, &bound,
                                &path_nodes, seg_idx + 2,
                            ) {
                                if expand.closes_onto().is_none() {
                                    expand = expand.with_co_neighbour(
                                        next_target.clone(),
                                        next.edge.direction.clone(),
                                    );
                                }
                                expand = expand.with_fused_close(close_edge_var);
                                fused_close = Some(FusedCloseSegment { edge_predicate: predicate });
                            }
                        }
                    }
                    // A selective equality on the far side of the expansion —
                    // LDBC IC11's `org.name = "..."` — applied during the walk
                    // rather than to the rows it produces (#656).
                    expand = self.push_hop_target_props(
                        expand,
                        &target_var,
                        &segment.node.labels,
                        segment.node.properties.as_ref(),
                        &deferred_predicates,
                        store,
                    );
                    // `c.id > b.id` with `b` already bound: the same idea
                    // against a value that changes per row (#1069). Not for a
                    // self-reference, whose target is the synthetic name.
                    if !self_ref {
                        let compared =
                            Self::target_bound_comparisons(&deferred_predicates, &target_var, &bound);
                        if !compared.is_empty() {
                            expand = expand.with_target_comparisons(compared);
                        }
                    }

                    // CY-04: Set path variable for named path materialization
                    if let Some(ref pv) = path.path_variable {
                        expand = expand.with_path_variable(pv.clone());
                    }

                    // Add target label filter if labels specified on target node
                    path_operator = if !segment.node.labels.is_empty() {
                        Box::new(expand.with_target_labels(segment.node.labels.clone()))
                    } else {
                        Box::new(expand)
                    };
                    if self_ref {
                        path_operator = Box::new(FilterOperator::new(
                            path_operator,
                            Expression::Binary {
                                left: Box::new(Expression::Variable(expand_var)),
                                op: BinaryOp::Eq,
                                right: Box::new(Expression::Variable(target_var.clone())),
                            },
                        ));
                    }

                    // Add property filter for target node if properties specified
                    if let Some(ref props) = segment.node.properties {
                        if !props.is_empty() {
                            let filter_expr = self.build_property_filter(&target_var, props);
                            path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
                        }
                    }

                    // Single-hop only; see the note at the other two sites.
                    // A variable-length segment's inline properties are
                    // enforced inside the expand (#934).
                    if let (Some((_, predicate)), None) =
                        (edge_filter, segment.edge.length.as_ref())
                    {
                        path_operator = Box::new(FilterOperator::new(path_operator, predicate));
                    }

                    bound.insert(target_var.clone());
                    if let Some(ev) = &segment.edge.variable {
                        bound.insert(ev.clone());
                    }
                    path_operator = Self::apply_ready_predicates(
                        path_operator,
                        &mut deferred_predicates,
                        &bound,
                    );

                    current_var = target_var;
                }
            }
                    (path_operator, deferred_predicates)
                };

            // Apply deferred WHERE predicates after all path expansions
            if !deferred_predicates.is_empty() {
                let filter_expr = deferred_predicates.into_iter().reduce(|acc, pred| {
                    Expression::Binary {
                        left: Box::new(acc),
                        op: BinaryOp::And,
                        right: Box::new(pred),
                    }
                }).unwrap();
                path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
            }

            // Collect variables used in this path for join detection
            let mut vars = HashSet::new();
            if let Some(v) = &path.start.variable { vars.insert(v.clone()); }
            for seg in &path.segments {
                if let Some(v) = &seg.node.variable { vars.insert(v.clone()); }
                if let Some(v) = &seg.edge.variable { vars.insert(v.clone()); }
            }
            path_vars.push(vars);

            operators.push(path_operator);
        }

        // Combine operators: use JoinOperator when paths share a variable, CartesianProduct otherwise
        let mut result = operators.remove(0);
        let mut combined_vars = path_vars.remove(0);
        for (op, vars) in operators.into_iter().zip(path_vars.into_iter()) {
            let shared: Vec<String> = combined_vars.intersection(&vars).cloned().collect();
            if !shared.is_empty() {
                result = Box::new(JoinOperator::new(result, op, shared.clone()));
            } else {
                result = Box::new(CartesianProductOperator::new(result, op));
            }
            combined_vars.extend(vars);
        }

        // Apply cross-path predicates after all paths are joined
        if !cross_path_predicates.is_empty() {
            let filter_expr = cross_path_predicates.into_iter().reduce(|acc, pred| {
                Expression::Binary {
                    left: Box::new(acc),
                    op: BinaryOp::And,
                    right: Box::new(pred),
                }
            }).unwrap();
            result = Box::new(FilterOperator::new(result, filter_expr));
        }

        Ok(result)
    }

    /// The exact node set a target's equality predicates admit, when that can
    /// be computed without scanning the whole store.
    ///
    /// The profile of LDBC IC11 at SF10 is what motivates this. Pushing
    /// `org.name = "..."` into the expand (#656) correctly cut its output to
    /// 190 rows, and the expand still took **74% of the query** — because the
    /// check costs a `get_node` and a property compare per candidate edge, and
    /// there are ~29,000 of them. Moving a filter earlier made it more
    /// expensive per candidate.
    ///
    /// Resolving the predicate to node ids once turns that into a hash lookup.
    /// The property index answers it directly when one exists; otherwise a
    /// label scan is used, which is worth it only because it happens once at
    /// plan time against a small label — 7,955 Organisations against 29,000
    /// edge candidates. The scan is capped for that reason: above the cap the
    /// per-candidate check is the cheaper of the two (#665).
    /// Push a var-length target's inline properties into the operator so a
    /// non-matching endpoint never becomes a record.
    ///
    /// The `Filter` above is deliberately **left in place**. This is pruning,
    /// not a replacement: if the operator's test is ever narrower than the
    /// filter's the filter still decides, so the worst case is wasted work
    /// rather than a dropped row. Every other pushdown in this file that
    /// removed its filter had to be reasoned about for null and type
    /// coercion; this one does not.
    /// The single-hop form of [`Self::push_varlen_target_props`]: equalities
    /// the target must satisfy, from the WHERE (#656) **and from the node
    /// pattern itself**, applied during the walk.
    ///
    /// `(p2)-[:HAS_TAG]->(t2:Tag {name: "Afghanistan"})` carried its property
    /// as a filter over the expand's rows, so the walk visited every tag of
    /// every post and built a row for each, to keep one in sixteen thousand.
    /// The WHERE spelling of the same constraint had been pushed into the walk
    /// since #656 and the var-length spelling since #1063; this one was the
    /// gap, and on LDBC BI-9 it was the whole query (#1613). Resolved to an id
    /// set where an index answers, so a candidate is rejected by a hash
    /// lookup rather than a node fetch (#665). Additive: the filter above
    /// stays, so a pushdown that is too narrow costs work, never rows.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn push_hop_target_props(
        &self,
        mut expand: ExpandOperator,
        target_var: &str,
        labels: &[Label],
        properties: Option<&HashMap<String, PropertyValue>>,
        deferred: &[Expression],
        store: &GraphStore,
    ) -> ExpandOperator {
        let mut pushed = Self::target_equality_props(deferred, target_var);
        if let Some(props) = properties {
            // Deterministic: `HashMap` iteration order is not, and the
            // resolved set depends on which property is consulted first.
            let mut inline: Vec<(String, PropertyValue)> =
                props.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            inline.sort_by(|a, b| a.0.cmp(&b.0));
            pushed.extend(inline);
        }
        if pushed.is_empty() {
            return expand;
        }
        if let Some(ids) = self.resolve_target_ids(labels, &pushed, store) {
            expand = expand.with_target_ids(ids);
        }
        expand.with_target_props(pushed)
    }

    pub(super) fn push_varlen_target_props(
        &self,
        expand: VarLengthExpandOperator,
        target_var: &str,
        labels: &[Label],
        properties: Option<&HashMap<String, PropertyValue>>,
        store: &GraphStore,
    ) -> VarLengthExpandOperator {
        let _ = target_var;
        // An off switch, so the two arms can be measured in one binary on one
        // host. Comparing a build from before this change against one after it
        // means comparing two runs, and on this machine the host calibration
        // moved from 29 ms to 75 ms between them -- a 2.6x difference in the
        // ruler, which is larger than anything being measured.
        if std::env::var("SAMYAMA_VARLEN_TARGET_PRUNING").as_deref() == Ok("0") {
            return expand;
        }
        let Some(props) = properties else { return expand };
        if props.is_empty() {
            return expand;
        }
        // Deterministic: `HashMap` iteration order is not, and the resolved
        // set depends on which property is consulted first.
        let mut pairs: Vec<(String, PropertyValue)> =
            props.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        pairs.sort_by(|a, b| a.0.cmp(&b.0));

        // An id set answers without touching a node; the property compare is
        // the fallback when nothing resolves it.
        if let Some(ids) = self.resolve_target_ids(labels, &pairs, store) {
            return expand.with_target_ids(ids);
        }
        expand.with_target_props(pairs)
    }

    pub(super) fn resolve_target_ids(
        &self,
        labels: &[Label],
        props: &[(String, PropertyValue)],
        store: &GraphStore,
    ) -> Option<HashSet<crate::graph::NodeId>> {
        let (key, value) = props.first()?;

        // An unlabelled target cannot be resolved: a property index covers one
        // label, and a node of any label may carry the property. Answering
        // from one label's index would return the wrong set, not a wider one.
        let label = labels.first()?;

        // Preferred: an index answers without touching any node. Only this
        // label's index — indexes are keyed by `(label, property)`, so
        // consulting another label's answers a different question. Reading
        // whichever index happened to hold the value first returned, say,
        // `Person` ids for an `:Organisation` target: not a superset of the
        // right answer but a disjoint set, so every correct row was dropped.
        //
        // A multi-label target resolves from the first label alone, which *is*
        // a superset — the expand still applies `with_target_labels` and
        // `target_props`, so a wider set only costs work, never rows.
        if let Some(index) = store.property_index.get_index(label, key) {
            let ids = index.read().unwrap().get(value);
            if !ids.is_empty() {
                return Some(ids.into_iter().collect());
            }
        }

        // Fallback: scan one label, once. Only worth doing when the label is
        // small — otherwise this trades a per-candidate cost for a per-query
        // one that is larger.
        const MAX_SCAN: usize = 50_000;
        let nodes = store.get_nodes_by_label(label);
        if nodes.len() > MAX_SCAN {
            return None;
        }
        Some(
            nodes
                .iter()
                .filter(|n| PropertyValue::matches_stored(store.node_property(n.id, key).as_ref(), value))
                .map(|n| n.id)
                .collect(),
        )
    }

    /// Equality predicates of the form `<var>.<prop> = <literal>` for one
    /// variable, read out of the deferred set **without removing them**.
    ///
    /// Additive on purpose. The filter the planner would have built stays
    /// where it is, so pushing these into an expand cannot change what the
    /// query returns — only how much is materialised on the way. Getting a
    /// pushdown subtly wrong is a wrong answer; getting this one wrong is a
    /// slow query.
    pub(super) fn target_equality_props(
        deferred: &[Expression],
        var: &str,
    ) -> Vec<(String, PropertyValue)> {
        let mut out = Vec::new();
        for pred in deferred {
            for part in flatten_and_predicates(pred) {
                if let Expression::Binary { left, op: BinaryOp::Eq, right } = &part {
                    if let (
                        Expression::Property { variable, property },
                        Expression::Literal(value),
                    ) = (left.as_ref(), right.as_ref())
                    {
                        if variable == var {
                            out.push((property.clone(), value.clone()));
                        }
                    }
                }
            }
        }
        out
    }

    /// Comparisons of the form `<var>.<prop> <op> <bound>.<prop>`, either way
    /// round, where `<bound>` is a variable in `bound` other than `var` --
    /// read out of the deferred set **without removing them**, like
    /// `target_equality_props`.
    ///
    /// Only top-level conjuncts, so a row one of these fails is a row the
    /// whole predicate fails: false or null in a conjunct makes the conjunction
    /// false or null, and `WHERE` keeps neither (#1069).
    pub(super) fn target_bound_comparisons(
        deferred: &[Expression],
        var: &str,
        bound: &HashSet<String>,
    ) -> Vec<TargetComparison> {
        let mut out = Vec::new();
        for pred in deferred {
            for part in flatten_and_predicates(pred) {
                let Expression::Binary { left, op, right } = &part else {
                    continue;
                };
                if !matches!(
                    op,
                    BinaryOp::Eq
                        | BinaryOp::Ne
                        | BinaryOp::Lt
                        | BinaryOp::Le
                        | BinaryOp::Gt
                        | BinaryOp::Ge
                ) {
                    continue;
                }
                let (
                    Expression::Property {
                        variable: lv,
                        property: lp,
                    },
                    Expression::Property {
                        variable: rv,
                        property: rp,
                    },
                ) = (left.as_ref(), right.as_ref())
                else {
                    continue;
                };
                let is_bound = |v: &String| v != var && bound.contains(v);
                let (property, other, target_on_left) = if lv == var && is_bound(rv) {
                    (lp, right, true)
                } else if rv == var && is_bound(lv) {
                    (rp, left, false)
                } else {
                    continue;
                };
                out.push(TargetComparison {
                    property: property.clone(),
                    op: op.clone(),
                    bound: other.as_ref().clone(),
                    target_on_left,
                });
            }
        }
        out
    }

    /// Attach any deferred predicate whose variables are all bound by now.
    ///
    /// The path builders used to hold every predicate that mentions a
    /// non-anchor variable until the **whole path** was expanded. On LDBC IC3
    /// that meant `m.creationDate >= … AND m.creationDate < …` -- which
    /// references only `m`, bound by the *first* expand -- was evaluated after
    /// the second expand had already produced 409,960 rows, of which 622
    /// survived. The predicate could have cut the second expand's input by
    /// ~80% (#328).
    ///
    /// Applying a conjunct as soon as its variables are bound cannot change
    /// the answer of a conjunctive pattern: the rows it removes are rows the
    /// later filter would have removed. `OPTIONAL MATCH` is not affected --
    /// this runs inside a single path of a single MATCH, and the outer join is
    /// built above it.
    /// Whether the segment after `segment` (in walk order) closes the pattern
    /// back onto a variable already bound, in a form the expand binding
    /// `segment`'s target can take on as a fused cyclic close (#1614).
    ///
    /// `next_target` is the node the closing segment lands on, `close_dir` the
    /// direction the close runs in *walk* order (target -> next_target): as
    /// written when walking forward, reversed when walking back from an
    /// anchor. Returns the closing relationship's variable and the filter on
    /// its inline properties, which the caller applies once the fused expand
    /// has bound it.
    ///
    /// Equal type lists, empty included: an untyped close walks the candidate's
    /// adjacency instead of the type index, which is what the expand it
    /// replaces did. The fused operator does not re-check the closing node's
    /// labels or properties, so it may carry only what every other occurrence
    /// of the variable in the path carries -- whichever of those bound it has
    /// checked them. `propagate_shared_variable_labels` copies a variable's
    /// labels onto its bare occurrences, which is how `(a:P)-->(b)-->(a)`
    /// arrives here. Not onto the source: every candidate neighbours it by
    /// construction, and a second edge back to it is what the closing hop
    /// still has to find.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn fused_close_for(
        &self,
        segment: &PathSegment,
        next: &PathSegment,
        next_seg_idx: usize,
        next_target: &str,
        target_var: &str,
        current_var: &str,
        bound: &HashSet<String>,
        nodes: &[PathNodeRef],
        closing_node_idx: usize,
    ) -> Option<(Option<String>, Option<Expression>)> {
        let closes_onto_bound =
            bound.contains(next_target) && next_target != target_var && next_target != current_var;
        let types_equal = next.edge.types.len() == segment.edge.types.len()
            && next
                .edge
                .types
                .iter()
                .zip(segment.edge.types.iter())
                .all(|(a, b)| a.as_str() == b.as_str());
        let others = || {
            nodes.iter().enumerate().filter(|(i, n)| *i != closing_node_idx && n.var == next_target).map(|(_, n)| n)
        };
        let checked_elsewhere = others().count() > 0
            && next.node.labels.iter().all(|l| others().all(|n| n.labels.contains(l)))
            && next.node.properties.iter().flat_map(|p| p.iter()).all(|(k, v)| {
                others().all(|n| n.properties.as_ref().is_some_and(|d| d.get(k) == Some(v)))
            });
        if !(closes_onto_bound
            && types_equal
            && next.edge.length.is_none()
            && segment.edge.length.is_none()
            && checked_elsewhere)
        {
            return None;
        }
        let close_filter = self.edge_property_filter(&next.edge, next_seg_idx);
        let close_edge_var = match &close_filter {
            Some((var, _)) => Some(var.clone()),
            None => next.edge.variable.clone(),
        };
        Some((close_edge_var, close_filter.map(|(_, p)| p)))
    }

    pub(super) fn apply_ready_predicates(
        operator: OperatorBox,
        deferred: &mut Vec<Expression>,
        bound: &HashSet<String>,
    ) -> OperatorBox {
        if deferred.is_empty() {
            return operator;
        }
        let mut ready: Vec<Expression> = Vec::new();
        deferred.retain(|pred| {
            let mut vars = HashSet::new();
            Self::collect_expression_variables(pred, &mut vars);
            // A predicate with no variables at all is a constant; leave it to
            // the existing early-predicate path rather than moving it here.
            if !vars.is_empty() && vars.iter().all(|v| bound.contains(v)) {
                ready.push(pred.clone());
                false
            } else {
                true
            }
        });
        if ready.is_empty() {
            return operator;
        }
        let filter_expr = ready
            .into_iter()
            .reduce(|acc, pred| Expression::Binary {
                left: Box::new(acc),
                op: BinaryOp::And,
                right: Box::new(pred),
            })
            .unwrap();
        Box::new(FilterOperator::new(operator, filter_expr))
    }

    /// Build a path plan anchored at `nodes[anchor_idx]` instead of the pattern's first
    /// node. Traverses backward (reversed edge direction) toward earlier-written nodes
    /// and forward (written direction) toward later-written nodes. Only invoked when
    /// `choose_anchor_index` found a cheaper starting point than the first node.
    pub(super) fn build_path_from_anchor(
        &self,
        path: &PathPattern,
        nodes: &[PathNodeRef],
        anchor_idx: usize,
        path_preds: &[Expression],
        store: &GraphStore,
    ) -> ExecutionResult<(OperatorBox, Vec<Expression>)> {
        let anchor = &nodes[anchor_idx];
        let anchor_var = anchor.var.clone();

        // Relationship isomorphism (#684). A single-hop pattern cannot reuse an
        // edge, so it does not pay for the bookkeeping; anything longer must.
        //
        // The first expand built here is also the first to execute — each one
        // wraps the previous — so it is the one that drops history inherited
        // from an earlier clause. That matters because the rule is scoped to a
        // clause: `MATCH (a)-[:R]-(b) MATCH (b)-[:R]-(c)` may legitimately walk
        // the same edge twice, and Neo4j agrees.
        let track_edges = path.segments.len() > 1;
        let mut first_expand = true;

        // Predicates referencing only the anchor variable can be evaluated at the
        // anchor scan; everything else is deferred until the whole path is built,
        // mirroring the conservative deferral used by the start-anchored builder.
        let mut anchor_only_preds: Vec<Expression> = Vec::new();
        let mut deferred_predicates: Vec<Expression> = Vec::new();
        for pred in path_preds {
            let mut pred_vars = HashSet::new();
            Self::collect_expression_variables(pred, &mut pred_vars);
            if pred_vars.iter().all(|v| v == &anchor_var) {
                anchor_only_preds.push(pred.clone());
            } else {
                deferred_predicates.push(pred.clone());
            }
        }

        let mut candidates: Vec<Expression> = Vec::new();
        if let Some(props) = &anchor.properties {
            for (prop_name, prop_value) in props {
                candidates.push(Expression::Binary {
                    left: Box::new(Expression::Property { variable: anchor_var.clone(), property: prop_name.clone() }),
                    op: BinaryOp::Eq,
                    right: Box::new(Expression::Literal(prop_value.clone())),
                });
            }
        }
        candidates.extend(anchor_only_preds);

        // `id()` first: it is unique by construction, so it beats any index
        // and needs no statistics to know that (#538).
        let hinted = self.hinted_scan(&anchor_var, &anchor.labels, &candidates, store)?;
        let mut path_operator: OperatorBox = if let Some(op) = hinted {
            op
        } else if let Some((idx, ids)) =
            find_id_predicate(&anchor_var, &candidates)
        {
            candidates.remove(idx);
            Box::new(
                NodeByIdOperator::new(ids, anchor_var.clone())
                    .with_labels(anchor.labels.clone()),
            )
        } else if let Some((idx, label, property, op, val)) =
            find_index_predicate(&anchor_var, &anchor.labels, &candidates, store)
        {
            let other_end = range_other_end(&anchor_var, &property, &op, &val, &candidates, idx);
            // Kept for a range, for the reason at the start-anchored site: the
            // loose bound is only sound while this conjunct is re-checked, and
            // `WITH` and `OPTIONAL MATCH` both bypass the net that used to do
            // it (#2107).
            if op == BinaryOp::Eq {
                candidates.remove(idx);
            }
            let scan = IndexScanOperator::new(anchor_var.clone(), label, property, op, val)
                .with_loose_bounds();
            Box::new(match other_end {
                Some(end) => scan.with_other_end(end),
                None => scan,
            })
        } else if let Some(op) = point_index_scan(&anchor_var, &anchor.labels, &candidates, store) {
            op
        } else {
            Box::new(NodeScanOperator::new(anchor_var.clone(), anchor.labels.clone()))
        };
        if !candidates.is_empty() {
            let filter_expr = candidates.into_iter().reduce(|acc, pred| {
                Expression::Binary { left: Box::new(acc), op: BinaryOp::And, right: Box::new(pred) }
            }).unwrap();
            path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
        }

        // Variables bound so far, so a deferred predicate can be applied the
        // moment its last variable arrives rather than after the whole path
        // (#328). This builder is the one that runs whenever the cheapest
        // anchor is not the pattern's first node -- which on LDBC IC3 and IC6
        // is most of the time.
        let mut bound: HashSet<String> = HashSet::new();
        bound.insert(anchor_var.clone());

        // Walk backward toward earlier-written nodes using reversed edge direction:
        // the anchor is now the traversal source, so an originally-outgoing edge from
        // the earlier node must be read as incoming from the anchor's perspective.
        let mut current_var = anchor_var.clone();
        // A closing segment already bound by a fused cyclic close (#1614); see
        // the main path builder. Both walks here can meet one.
        let mut fused_close: Option<FusedCloseSegment> = None;
        for seg_idx in (0..anchor_idx).rev() {
            let segment = &path.segments[seg_idx];
            let target = &nodes[seg_idx];
            if let Some(close) = fused_close.take() {
                if let Some(predicate) = close.edge_predicate {
                    path_operator = Box::new(FilterOperator::new(path_operator, predicate));
                }
                if let Some(ev) = &segment.edge.variable {
                    bound.insert(ev.clone());
                }
                path_operator =
                    Self::apply_ready_predicates(path_operator, &mut deferred_predicates, &bound);
                current_var = target.var.clone();
                continue;
            }
            // Same rule as the main path builder: an inline relationship
            // property constraint is applied rather than dropped (#649). Which
            // of these builders runs depends on where the cheapest anchor is,
            // so a fix in only one of them is a fix that depends on the
            // optimiser's mood.
            let edge_filter = self.edge_property_filter(&segment.edge, seg_idx);
            let edge_var = match &edge_filter {
                Some((var, _)) => Some(var.clone()),
                None => segment.edge.variable.clone(),
            };
            let edge_types: Vec<String> = segment.edge.types.iter().map(|t| t.as_str().to_string()).collect();
            let reversed_dir = match segment.edge.direction {
                Direction::Outgoing => Direction::Incoming,
                Direction::Incoming => Direction::Outgoing,
                Direction::Both => Direction::Both,
            };
            path_operator = if let Some(length) = &segment.edge.length {
                // A variable-length segment traversed against the written
                // direction is the same relation read the other way:
                // `(a)-[:R*1..2]->(b)` from `b` is `(b)<-[:R*1..2]-(a)`. The
                // pairs are identical, and the BFS deduplicates by node at
                // whichever end it starts from.
                //
                // Before this, any path containing a `*` was excluded from
                // anchor selection outright, which is why LDBC IC6 always
                // started at the person and expanded to 400,257 rows rather
                // than starting at the tag that selects seven.
                let mut expand = VarLengthExpandOperator::new(
                    path_operator,
                    current_var.clone(),
                    target.var.clone(),
                    edge_types,
                    reversed_dir,
                    length.min.unwrap_or(1),
                    length.max.unwrap_or(usize::MAX),
                );
                // Walked against the written direction, so anything this
                // segment binds -- the relationship list, a named path -- has
                // to come back in the pattern's order, not the walk's (#933).
                expand = expand.with_reversed_walk();
                // Inline relationship properties, e.g. `-[:R* {year: 1988}]->`.
                // The operator had nowhere to put these and the planner
                // dropped them, so the pattern matched every path and the
                // filter failed *open* (#934).
                if let Some(props) = &segment.edge.properties {
                    if !props.is_empty() {
                        expand = expand.with_edge_properties(props.clone());
                    }
                }
                if self
                    .trail_enumeration
                    .load(std::sync::atomic::Ordering::Relaxed)
                {
                    expand = expand.with_trail_enumeration();
                }
                // The restrictor the query asked for, which overrides the inference
                // above: `multiplicity_is_observable` guesses at intent from query
                // shape, and a written `ACYCLIC` is not a guess (#1141).
                expand = expand.with_restrictor(path.restrictor);
                expand = expand.with_restrictor_explicit(path.restrictor_explicit);
                    expand = expand.with_selector(path.selector);
                // Relationship isomorphism applies to a var-length segment too: an
                // edge an earlier segment of this clause walked is not available to
                // it. `ExpandOperator` has done this since #684; this path did not
                // inherit it, so `(a)-[:R]-(y)-[:R*1..1]-(z)` over one edge answered
                // a row where openCypher answers none (#710).
                if track_edges {
                    expand = expand.with_edge_isolation(first_expand);
                    first_expand = false;
                }
                // `MATCH (a)-[r:T*]->(b)` binds `r` to the list of
                // relationships traversed. Dropping it made the query fail
                // with "Variable not found: r" (#652).
                if let Some(ref rv) = segment.edge.variable {
                    expand = expand.with_rel_variable(rv.clone());
                }
                // When the far end resolves to a single node, one reversed BFS
                // from it answers every input row — see `with_pinned_target`.
                // This is the shape anchoring produces on LDBC IC6: the walk
                // ends at the pinned person, and without the pin each of
                // thousands of candidates expands its own neighbourhood to
                // discover whether that one person is in it.
                if path.path_variable.is_none() && length.min.unwrap_or(1) <= 1 {
                    if let Some(pinned) =
                        pinned_target_for(&target.var, path_preds, target.properties.as_ref(), store)
                    {
                        expand = expand.with_pinned_target(pinned);
                    }
                }
                // Prune non-matching endpoints before a record is built; the
                // filter above stays (#1063). Applied at all three sites that
                // build a var-length expand, because `Query` has two AST
                // shapes and a rule added to one silently no-ops the other.
                let expand = self.push_varlen_target_props(
                    expand,
                    &target.var,
                    &target.labels,
                    target.properties.as_ref(),
                    store,
                );
                if !target.labels.is_empty() {
                    Box::new(expand.with_target_labels(target.labels.clone())) as OperatorBox
                } else {
                    Box::new(expand) as OperatorBox
                }
            } else {
                // A variable already bound has to be *matched*, not rebound.
                // `ExpandOperator` binds its target unconditionally, so
                // `MATCH (b)-->(b)` bound the far end of each edge over the
                // near one and every edge matched -- a graph containing no
                // self-relationships at all returned one row per edge (#639).
                // Expanding into a synthetic name and requiring the two to be
                // equal is what a repeated variable means; the walk continues
                // from the original, which the filter has just proved is the
                // same node.
                let self_ref = bound.contains(&target.var);
                let expand_var = if self_ref {
                    format!("__self_{}_{}", target.var, seg_idx)
                } else {
                    target.var.clone()
                };
                let mut expand = ExpandOperator::new(path_operator, current_var.clone(), expand_var.clone(), edge_var, edge_types, reversed_dir);
                if track_edges {
                    expand = expand.with_edge_isolation(first_expand);
                    first_expand = false;
                }
                // Walking back, the next segment is the one written before
                // this, and its close runs against its written direction.
                if !self_ref && seg_idx > 0 {
                    let next = &path.segments[seg_idx - 1];
                    let next_target = &nodes[seg_idx - 1].var;
                    if let Some((close_edge_var, predicate)) = self.fused_close_for(
                        segment, next, seg_idx - 1, next_target, &target.var, &current_var, &bound,
                        nodes, seg_idx - 1,
                    ) {
                        let close_dir = match next.edge.direction {
                            Direction::Outgoing => Direction::Incoming,
                            Direction::Incoming => Direction::Outgoing,
                            Direction::Both => Direction::Both,
                        };
                        expand = expand
                            .with_co_neighbour(next_target.clone(), close_dir)
                            .with_fused_close(close_edge_var);
                        fused_close = Some(FusedCloseSegment { edge_predicate: predicate });
                    }
                }
                // A selective equality on the far side of the expansion,
                // applied during the walk (#656, #1613). Not for a
                // self-reference, whose target is the synthetic name.
                if !self_ref {
                    expand = self.push_hop_target_props(
                        expand,
                        &target.var,
                        &target.labels,
                        target.properties.as_ref(),
                        &deferred_predicates,
                        store,
                    );
                }
                let expanded: OperatorBox = if !target.labels.is_empty() {
                    Box::new(expand.with_target_labels(target.labels.clone()))
                } else {
                    Box::new(expand)
                };
                if self_ref {
                    Box::new(FilterOperator::new(
                        expanded,
                        Expression::Binary {
                            left: Box::new(Expression::Variable(expand_var)),
                            op: BinaryOp::Eq,
                            right: Box::new(Expression::Variable(target.var.clone())),
                        },
                    )) as OperatorBox
                } else {
                    expanded
                }
            };
            if let Some(ref props) = target.properties {
                if !props.is_empty() {
                    let filter_expr = self.build_property_filter(&target.var, props);
                    path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
                }
            }
            // Only for a single-hop segment. On a variable-length one the
            // constraint belongs to every relationship on the path, which is
            // the expand operator's job (#934) -- and this filter cannot do it
            // anyway: it names either the *list* variable, comparing a list to
            // a scalar, or an invented name nothing binds, which raised
            // VariableNotFound.
            if let (Some((_, predicate)), None) = (edge_filter, segment.edge.length.as_ref()) {
                path_operator = Box::new(FilterOperator::new(path_operator, predicate));
            }
            bound.insert(target.var.clone());
            if let Some(ev) = &segment.edge.variable {
                bound.insert(ev.clone());
            }
            path_operator =
                Self::apply_ready_predicates(path_operator, &mut deferred_predicates, &bound);
            current_var = target.var.clone();
        }

        // Walk forward toward later-written nodes using the written edge direction.
        let mut current_var = anchor_var;
        let mut fused_close: Option<FusedCloseSegment> = None;
        for seg_idx in anchor_idx..path.segments.len() {
            let segment = &path.segments[seg_idx];
            let target = &nodes[seg_idx + 1];
            if let Some(close) = fused_close.take() {
                if let Some(predicate) = close.edge_predicate {
                    path_operator = Box::new(FilterOperator::new(path_operator, predicate));
                }
                if let Some(ev) = &segment.edge.variable {
                    bound.insert(ev.clone());
                }
                path_operator =
                    Self::apply_ready_predicates(path_operator, &mut deferred_predicates, &bound);
                current_var = target.var.clone();
                continue;
            }
            // Same rule as the main path builder: an inline relationship
            // property constraint is applied rather than dropped (#649). Which
            // of these builders runs depends on where the cheapest anchor is,
            // so a fix in only one of them is a fix that depends on the
            // optimiser's mood.
            let edge_filter = self.edge_property_filter(&segment.edge, seg_idx);
            let edge_var = match &edge_filter {
                Some((var, _)) => Some(var.clone()),
                None => segment.edge.variable.clone(),
            };
            let edge_types: Vec<String> = segment.edge.types.iter().map(|t| t.as_str().to_string()).collect();
            path_operator = if let Some(length) = &segment.edge.length {
                let mut expand = VarLengthExpandOperator::new(
                    path_operator,
                    current_var.clone(),
                    target.var.clone(),
                    edge_types,
                    segment.edge.direction.clone(),
                    length.min.unwrap_or(1),
                    length.max.unwrap_or(usize::MAX),
                );
                // Inline relationship properties, e.g. `-[:R* {year: 1988}]->`.
                // The operator had nowhere to put these and the planner
                // dropped them, so the pattern matched every path and the
                // filter failed *open* (#934).
                if let Some(props) = &segment.edge.properties {
                    if !props.is_empty() {
                        expand = expand.with_edge_properties(props.clone());
                    }
                }
                if self
                    .trail_enumeration
                    .load(std::sync::atomic::Ordering::Relaxed)
                {
                    expand = expand.with_trail_enumeration();
                }
                // The restrictor the query asked for, which overrides the inference
                // above: `multiplicity_is_observable` guesses at intent from query
                // shape, and a written `ACYCLIC` is not a guess (#1141).
                expand = expand.with_restrictor(path.restrictor);
                expand = expand.with_restrictor_explicit(path.restrictor_explicit);
                    expand = expand.with_selector(path.selector);
                // Relationship isomorphism applies to a var-length segment too: an
                // edge an earlier segment of this clause walked is not available to
                // it. `ExpandOperator` has done this since #684; this path did not
                // inherit it, so `(a)-[:R]-(y)-[:R*1..1]-(z)` over one edge answered
                // a row where openCypher answers none (#710).
                if track_edges {
                    expand = expand.with_edge_isolation(first_expand);
                    first_expand = false;
                }
                // `MATCH (a)-[r:T*]->(b)` binds `r` to the list of
                // relationships traversed. Dropping it made the query fail
                // with "Variable not found: r" (#652).
                if let Some(ref rv) = segment.edge.variable {
                    expand = expand.with_rel_variable(rv.clone());
                }
                // Prune non-matching endpoints before a record is built; the
                // filter above stays (#1063). Applied at all three sites that
                // build a var-length expand, because `Query` has two AST
                // shapes and a rule added to one silently no-ops the other.
                let expand = self.push_varlen_target_props(
                    expand,
                    &target.var,
                    &target.labels,
                    target.properties.as_ref(),
                    store,
                );
                if !target.labels.is_empty() {
                    Box::new(expand.with_target_labels(target.labels.clone())) as OperatorBox
                } else {
                    Box::new(expand) as OperatorBox
                }
            } else {
                // A variable already bound has to be *matched*, not rebound.
                // `ExpandOperator` binds its target unconditionally, so
                // `MATCH (b)-->(b)` bound the far end of each edge over the
                // near one and every edge matched -- a graph containing no
                // self-relationships at all returned one row per edge (#639).
                // Expanding into a synthetic name and requiring the two to be
                // equal is what a repeated variable means; the walk continues
                // from the original, which the filter has just proved is the
                // same node.
                let self_ref = bound.contains(&target.var);
                let expand_var = if self_ref {
                    format!("__self_{}_{}", target.var, seg_idx)
                } else {
                    target.var.clone()
                };
                let mut expand = ExpandOperator::new(path_operator, current_var.clone(), expand_var.clone(), edge_var, edge_types, segment.edge.direction.clone());
                if track_edges {
                    expand = expand.with_edge_isolation(first_expand);
                    first_expand = false;
                }
                if !self_ref {
                    if let Some(next) = path.segments.get(seg_idx + 1) {
                        let next_target = &nodes[seg_idx + 2].var;
                        if let Some((close_edge_var, predicate)) = self.fused_close_for(
                            segment, next, seg_idx + 1, next_target, &target.var, &current_var, &bound,
                            nodes, seg_idx + 2,
                        ) {
                            expand = expand
                                .with_co_neighbour(next_target.clone(), next.edge.direction.clone())
                                .with_fused_close(close_edge_var);
                            fused_close = Some(FusedCloseSegment { edge_predicate: predicate });
                        }
                    }
                }
                // A selective equality on the far side of the expansion,
                // applied during the walk (#656, #1613). Not for a
                // self-reference, whose target is the synthetic name.
                if !self_ref {
                    expand = self.push_hop_target_props(
                        expand,
                        &target.var,
                        &target.labels,
                        target.properties.as_ref(),
                        &deferred_predicates,
                        store,
                    );
                }
                let expanded: OperatorBox = if !target.labels.is_empty() {
                    Box::new(expand.with_target_labels(target.labels.clone()))
                } else {
                    Box::new(expand)
                };
                if self_ref {
                    Box::new(FilterOperator::new(
                        expanded,
                        Expression::Binary {
                            left: Box::new(Expression::Variable(expand_var)),
                            op: BinaryOp::Eq,
                            right: Box::new(Expression::Variable(target.var.clone())),
                        },
                    )) as OperatorBox
                } else {
                    expanded
                }
            };
            if let Some(ref props) = target.properties {
                if !props.is_empty() {
                    let filter_expr = self.build_property_filter(&target.var, props);
                    path_operator = Box::new(FilterOperator::new(path_operator, filter_expr));
                }
            }
            // Only for a single-hop segment. On a variable-length one the
            // constraint belongs to every relationship on the path, which is
            // the expand operator's job (#934) -- and this filter cannot do it
            // anyway: it names either the *list* variable, comparing a list to
            // a scalar, or an invented name nothing binds, which raised
            // VariableNotFound.
            if let (Some((_, predicate)), None) = (edge_filter, segment.edge.length.as_ref()) {
                path_operator = Box::new(FilterOperator::new(path_operator, predicate));
            }
            bound.insert(target.var.clone());
            if let Some(ev) = &segment.edge.variable {
                bound.insert(ev.clone());
            }
            path_operator =
                Self::apply_ready_predicates(path_operator, &mut deferred_predicates, &bound);
            current_var = target.var.clone();
        }

        Ok((path_operator, deferred_predicates))
    }

    /// Build a filter expression from node properties.
    /// Converts {name: "Alice", age: 30} into (n.name = "Alice" AND n.age = 30)
    /// A filter for an inline relationship property constraint, if it has one.
    ///
    /// `MATCH ()-[r:R {num: 2}]->()` was planned with the type filter only and
    /// the properties dropped, so it returned **every** `:R` -- a silent
    /// over-match, and the same query written `WHERE r.num = 2` answered
    /// correctly. The node side of the pattern has always been filtered; this
    /// is the relationship side of the same rule (#649).
    ///
    /// An anonymous relationship needs a name to filter on, so one is invented
    /// when the pattern did not give it one. Nothing reads it: `RETURN *`
    /// expands from the query's own variables, not from the record's keys.
    pub(super) fn edge_property_filter(
        &self,
        edge: &crate::query::ast::EdgePattern,
        seg_idx: usize,
    ) -> Option<(String, Expression)> {
        let props = edge.properties.as_ref().filter(|p| !p.is_empty())?;
        let var = edge
            .variable
            .clone()
            .unwrap_or_else(|| format!("__edge_props_{seg_idx}"));
        Some((var.clone(), self.build_property_filter(&var, props)))
    }

    pub(super) fn build_property_filter(&self, var: &str, props: &HashMap<String, PropertyValue>) -> Expression {
        let mut conditions: Vec<Expression> = Vec::new();

        for (prop_name, prop_value) in props {
            let condition = Expression::Binary {
                left: Box::new(Expression::Property {
                    variable: var.to_string(),
                    property: prop_name.clone(),
                }),
                op: BinaryOp::Eq,
                right: Box::new(Expression::Literal(prop_value.clone())),
            };
            conditions.push(condition);
        }

        // Combine with AND if multiple properties
        if conditions.len() == 1 {
            conditions.remove(0)
        } else {
            let mut result = conditions.remove(0);
            for condition in conditions {
                result = Expression::Binary {
                    left: Box::new(result),
                    op: BinaryOp::And,
                    right: Box::new(condition),
                };
            }
            result
        }
    }

    /// The node a batch lookup would bind from one pattern's start: a named
    /// node with exactly one label (the index covers one label), no path
    /// variable and no inline properties. `lookup_hop` judges the rest.
    pub(super) fn lookup_node(path: &PathPattern) -> Option<(&String, &Label)> {
        let start = &path.start;
        if path.path_variable.is_some()
            || start.labels.len() != 1
            || start.properties.as_ref().is_some_and(|p| !p.is_empty())
            || start.property_exprs.as_ref().is_some_and(|p| !p.is_empty())
        {
            return None;
        }
        Some((start.variable.as_ref()?, &start.labels[0]))
    }

    /// What follows a lookup node in its pattern: nothing (`Some(None)`), or
    /// one fixed-length relationship with no properties to a named node with
    /// no non-literal properties (`Some(Some(segment))`). `None` is a shape
    /// the lookup does not plan -- a longer path, a variable length, a
    /// relationship property -- and the general plan takes it.
    pub(super) fn lookup_hop(path: &PathPattern) -> Option<Option<&PathSegment>> {
        match path.segments.as_slice() {
            [] => Some(None),
            [seg] => {
                let (edge, node) = (&seg.edge, &seg.node);
                if edge.length.is_some()
                    || edge.properties.as_ref().is_some_and(|p| !p.is_empty())
                    || edge.property_exprs.as_ref().is_some_and(|p| !p.is_empty())
                    || node.variable.is_none()
                    || node.property_exprs.as_ref().is_some_and(|p| !p.is_empty())
                {
                    return None;
                }
                Some(Some(seg))
            }
            _ => None,
        }
    }

    /// The OPTIONAL MATCH among `clauses` that `pred` was written after, from
    /// the parser's record (#1231). Takes one occurrence from `left`, so a
    /// conjunct written after a plain MATCH and again after the OPTIONAL MATCH
    /// is claimed once.
    pub(super) fn optional_owner(
        left: &mut Vec<(Pattern, Expression)>,
        pred: &Expression,
        clauses: &[&MatchClause],
    ) -> Option<usize> {
        let pos = left
            .iter()
            .position(|(p, e)| e == pred && clauses.iter().any(|mc| mc.optional && mc.pattern == *p))?;
        let (pattern, _) = left.remove(pos);
        clauses.iter().position(|mc| mc.optional && mc.pattern == pattern)
    }

    /// Whether a conjunct owned by the OPTIONAL MATCH `own` names only that
    /// clause's variables and at least one it introduces -- the one kind that
    /// can filter inside the clause. Any other conjunct it owns (one naming
    /// only outer variables, or none) is its join condition (#1231).
    pub(super) fn inside_optional(pred_vars: &HashSet<String>, own: &HashSet<String>, earlier: &HashSet<&String>) -> bool {
        !pred_vars.is_empty()
            && pred_vars.iter().all(|v| own.contains(v))
            && pred_vars.iter().any(|v| !earlier.contains(v))
    }

    /// An indexed equality `var.prop = key` among `preds` whose `key` reads
    /// only variables `bound` accepts: its position, the property, the key.
    pub(super) fn lookup_key(
        var: &str,
        label: &Label,
        preds: &[Expression],
        bound: impl Fn(&str) -> bool,
        store: &GraphStore,
    ) -> Option<(usize, String, Expression)> {
        preds.iter().enumerate().find_map(|(i, pred)| {
            let Expression::Binary { left, op: BinaryOp::Eq, right } = pred else { return None };
            let (property, key) = match (left.as_ref(), right.as_ref()) {
                (Expression::Property { variable, property }, key) if variable == var => (property, key),
                (key, Expression::Property { variable, property }) if variable == var => (property, key),
                _ => return None,
            };
            let mut vars = HashSet::new();
            Self::collect_expression_variables(key, &mut vars);
            if vars.is_empty() || vars.contains(var) || !vars.iter().all(|v| bound(v)) {
                return None;
            }
            if !store.property_index.has_index(label, property) {
                return None;
            }
            Some((i, property.clone(), key.clone()))
        })
    }

    /// A MATCH whose every pattern is a `lookup_node`, each pinned by an indexed
    /// equality to what is already bound -- `bound` upstream, or a node looked
    /// up earlier in the chain: an index probe per node per row, stacked on
    /// `base`, with the clause's own WHERE on top (#1219). This is the bulk
    /// relationship load, `UNWIND $rels AS r MATCH (a:N {id: r.src}),
    /// (b:N {id: r.dst})`, which otherwise joins two full label scans per row.
    ///
    /// Keys come from `preds` and from the clause's own WHERE (`b.id = a.next`
    /// is the clause's own). Returns the positions in `preds` it used. If any
    /// node has no key, `base` comes back and the plan is unchanged.
    ///
    /// One pattern may go on by one relationship, `(a:N {id: r.id})-[:R]->(b)`:
    /// an expand from the looked-up node. Before this it planned as the
    /// UNWIND over an expand from a scan of `:N`, walking every `:R` of the
    /// label once per row. One hop at most, so no two relationships of the
    /// clause need to be kept distinct.
    pub(super) fn lookup_chain(
        base: OperatorBox,
        match_clause: &MatchClause,
        own_where: Option<&WhereClause>,
        preds: &[Expression],
        bound: impl Fn(&str) -> bool,
        store: &GraphStore,
    ) -> Result<(OperatorBox, Vec<usize>), OperatorBox> {
        use crate::query::executor::operator::CorrelatedIndexLookupOperator;
        let paths = &match_clause.pattern.paths;
        if match_clause.optional || paths.is_empty() {
            return Err(base);
        }
        let Some(mut pending) = paths.iter().map(Self::lookup_node).collect::<Option<Vec<_>>>() else {
            return Err(base);
        };
        let Some(hops) = paths.iter().map(Self::lookup_hop).collect::<Option<Vec<_>>>() else {
            return Err(base);
        };
        let hops: Vec<(String, &PathSegment)> =
            pending.iter().zip(hops).filter_map(|((v, _), h)| h.map(|s| ((*v).clone(), s))).collect();
        if hops.len() > 1 {
            return Err(base);
        }
        let mut seen = HashSet::new();
        if pending.iter().any(|(v, _)| bound(v) || !seen.insert(v.as_str())) {
            return Err(base);
        }
        // A hop binds its target and relationship; neither may already be bound
        // or be a name the clause binds elsewhere, which would make the expand
        // a match against it rather than a new binding.
        for (_, seg) in &hops {
            let target = seg.node.variable.as_deref().expect("lookup_hop requires a named target");
            let edge = seg.edge.variable.as_deref();
            if bound(target) || !seen.insert(target) || edge.is_some_and(|e| bound(e) || !seen.insert(e)) {
                return Err(base);
            }
        }
        let mut candidates: Vec<Expression> = preds.to_vec();
        if let Some(w) = own_where {
            candidates.extend(flatten_and_predicates(&w.predicate));
        }
        let mut looked: Vec<String> = Vec::new();
        let mut steps: Vec<(String, Label, String, Expression, Option<Expression>)> = Vec::new();
        let mut used: Vec<usize> = Vec::new();
        while !pending.is_empty() {
            let is_bound = |x: &str| bound(x) || looked.iter().any(|y| y == x);
            let found = pending.iter().enumerate().find_map(|(pos, (v, l))| {
                Self::lookup_key(v, l, &candidates, is_bound, store).map(|k| (pos, k))
            });
            let Some((pos, (i, property, key))) = found else { return Err(base) };
            let (v, l) = pending.remove(pos);
            let satisfied = if i < preds.len() {
                used.push(i);
                Some(candidates[i].clone())
            } else {
                None
            };
            looked.push(v.clone());
            steps.push((v.clone(), l.clone(), property, key, satisfied));
        }
        let mut op = base;
        for (v, l, property, key, satisfied) in steps {
            let mut lookup = CorrelatedIndexLookupOperator::new(op, v, l, property, key);
            if let Some(pred) = satisfied {
                lookup = lookup.with_satisfied(pred);
            }
            op = Box::new(lookup);
        }
        for (start, seg) in hops {
            let target = seg.node.variable.clone().expect("lookup_hop requires a named target");
            let types = seg.edge.types.iter().map(|t| t.as_str().to_string()).collect();
            let mut expand =
                ExpandOperator::new(op, start, target.clone(), seg.edge.variable.clone(), types, seg.edge.direction.clone());
            if !seg.node.labels.is_empty() {
                expand = expand.with_target_labels(seg.node.labels.clone());
            }
            op = Box::new(expand);
            if let Some(props) = seg.node.properties.as_ref().filter(|p| !p.is_empty()) {
                let filter = props
                    .iter()
                    .map(|(k, v)| Expression::Binary {
                        left: Box::new(Expression::Property { variable: target.clone(), property: k.clone() }),
                        op: BinaryOp::Eq,
                        right: Box::new(Expression::Literal(v.clone())),
                    })
                    .reduce(|a, b| Expression::Binary { left: Box::new(a), op: BinaryOp::And, right: Box::new(b) })
                    .expect("non-empty properties");
                op = Box::new(FilterOperator::new(op, filter));
            }
        }
        if let Some(w) = own_where {
            op = Box::new(FilterOperator::new(op, w.predicate.clone()));
        }
        Ok((op, used))
    }

    /// A later MATCH joined to what came before (`MATCH ... MATCH (n:N) WHERE
    /// n.id = x.id`): the `lookup_chain` over the cross-clause predicates, the
    /// ones it used taken out of `cross_preds`. `existing` comes back when the
    /// shape does not apply.
    /// Disjoint inner patterns may join on top-level property equalities.
    /// Retain the predicates as filters, and leave OPTIONAL/OR/NOT unchanged.
    pub(super) fn join_disjoint(
        mut left: OperatorBox,
        mut right: OperatorBox,
        left_vars: &HashSet<String>,
        right_vars: &HashSet<String>,
        predicates: &[Expression],
        allow_hash: bool,
        store: &GraphStore,
    ) -> OperatorBox {
        let mut keys = Vec::new();
        if allow_hash {
            for predicate in predicates {
                for conjunct in flatten_and_predicates(predicate) {
                    if let Expression::Binary { left, op: BinaryOp::Eq, right } = conjunct {
                        if let (Expression::Property { variable: a, .. }, Expression::Property { variable: b, .. }) = (&*left, &*right) {
                            if left_vars.contains(a) && right_vars.contains(b) {
                                keys.push((*left, *right));
                            } else if left_vars.contains(b) && right_vars.contains(a) {
                                keys.push((*right, *left));
                            }
                        }
                    }
                }
            }
        }
        // With LIMIT a lazy filtered product can stop early, whereas the hash
        // join materializes both inputs. Preserve that cheaper startup plan.
        fn estimate(op: &mut OperatorBox, store: &GraphStore) -> Option<f64> {
            // Expansion estimates can floor to one even for many matching
            // paths. Only use direct scan counts to prove a product is tiny.
            match op.describe().name.as_str() {
                "NodeScan" | "SingleRow" => op.estimate_rows(store, &[]),
                _ => None,
            }
        }
        let product_is_cheaper = match (estimate(&mut left, store), estimate(&mut right, store)) {
            (Some(l), Some(r)) => l * r <= l + r,
            _ => false,
        };
        if keys.is_empty() || product_is_cheaper {
            Box::new(CartesianProductOperator::new(left, right))
        } else {
            Box::new(JoinOperator::on_expressions(left, right, keys))
        }
    }

    pub(super) fn try_correlated_index_lookup(
        existing: OperatorBox,
        match_clause: &MatchClause,
        own_where: Option<&WhereClause>,
        known_vars: &HashSet<String>,
        cross_preds: &mut Vec<Expression>,
        store: &GraphStore,
    ) -> Result<OperatorBox, OperatorBox> {
        let (op, mut used) =
            Self::lookup_chain(existing, match_clause, own_where, cross_preds, |v| known_vars.contains(v), store)?;
        used.sort_unstable();
        for i in used.into_iter().rev() {
            cross_preds.remove(i);
        }
        Ok(op)
    }

    /// The leading-UNWIND form: `UNWIND $rows AS r MATCH (n:N) WHERE n.id = r.id`.
    /// A leading UNWIND is placed above the match plan, so the equality never
    /// reaches a join site; this builds Unwind -> the `lookup_chain` in place
    /// of that plan. The keys stay among the late-bound predicates and are
    /// checked again on each output row, which cannot change an answer.
    pub(super) fn leading_unwind_index_lookup(
        unwind: &UnwindClause,
        match_clause: &MatchClause,
        own_where: Option<&WhereClause>,
        late_preds: &[Expression],
        store: &GraphStore,
    ) -> Option<OperatorBox> {
        use crate::query::executor::operator::SingleRowOperator;
        let base: OperatorBox = Box::new(UnwindOperator::new(
            Box::new(SingleRowOperator::new()),
            unwind.expression.clone(),
            unwind.variable.clone(),
        ));
        Self::lookup_chain(base, match_clause, own_where, late_preds, |v| v == unwind.variable, store)
            .ok()
            .map(|(op, _)| op)
    }

    /// Collect variables referenced by an expression
    /// The variables an expression reads, for callers outside the planner.
    pub(crate) fn collect_vars(expr: &Expression, vars: &mut HashSet<String>) {
        Self::collect_expression_variables(expr, vars)
    }

    pub(super) fn collect_expression_variables(expr: &Expression, vars: &mut HashSet<String>) {
        match expr {
            Expression::Variable(v) => { vars.insert(v.clone()); }
            Expression::Property { variable, .. } => { vars.insert(variable.clone()); }
            Expression::Binary { left, right, .. } => {
                Self::collect_expression_variables(left, vars);
                Self::collect_expression_variables(right, vars);
            }
            Expression::Unary { expr: e, .. } => { Self::collect_expression_variables(e, vars); }
            Expression::Function { args, .. } => {
                for arg in args { Self::collect_expression_variables(arg, vars); }
            }
            Expression::ExistsSubquery { pattern, where_clause, .. } => {
                // An EXISTS subquery's pattern routinely references variables bound
                // by the enclosing query — `NOT EXISTS { MATCH (a)-[:KNOWS]-(b) }`
                // where both `a` and `b` come from the outer MATCH. Those are real
                // dependencies: the predicate cannot be evaluated until they are
                // bound. Reporting no variables (the previous behaviour) made this
                // predicate look constant, so it was applied at the initial scan —
                // before the expansion that binds `b`. With `b` free the subquery
                // degenerates to "does `a` have any such edge at all", which is
                // true for almost every row, so `NOT EXISTS` silently eliminated
                // the entire result set.
                //
                // Collecting every variable named in the subquery over-approximates:
                // a variable local to the subquery is counted as a dependency too.
                // That only ever defers the filter to a later, still-correct point
                // (deferred predicates and cross-path predicates are both applied
                // after the joins), never evaluates it too early.
                for path in &pattern.paths {
                    if let Some(v) = &path.start.variable { vars.insert(v.clone()); }
                    for seg in &path.segments {
                        if let Some(v) = &seg.node.variable { vars.insert(v.clone()); }
                        if let Some(v) = &seg.edge.variable { vars.insert(v.clone()); }
                    }
                }
                if let Some(wc) = where_clause {
                    Self::collect_expression_variables(&wc.predicate, vars);
                }
            }
            // Everything else that *contains* expressions.
            //
            // These used to fall into `_ => {}`, so a predicate whose only
            // variables sat inside a comprehension looked **constant** and was
            // pushed down to the initial scan, where those variables are not
            // bound yet:
            //
            //   MATCH (n)-->(b) WHERE n.name IN [x IN labels(b) | toLower(x)]
            //   -> VariableNotFound("b")
            //
            // Same failure the `ExistsSubquery` arm above was added for, in
            // every other compound expression (#948). The reasoning there
            // applies unchanged: over-approximating only ever defers a filter
            // to a later, still-correct point, while under-approximating
            // evaluates it too early.
            Expression::ListExpr(items) => {
                for e in items {
                    Self::collect_expression_variables(e, vars);
                }
            }
            Expression::MapExpr(entries) => {
                for (_, e) in entries {
                    Self::collect_expression_variables(e, vars);
                }
            }
            Expression::Index { expr, index } => {
                Self::collect_expression_variables(expr, vars);
                Self::collect_expression_variables(index, vars);
            }
            Expression::ListSlice { expr, start, end } => {
                Self::collect_expression_variables(expr, vars);
                for e in start.iter().chain(end.iter()) {
                    Self::collect_expression_variables(e, vars);
                }
            }
            Expression::Case { operand, when_clauses, else_result } => {
                for e in operand.iter() {
                    Self::collect_expression_variables(e, vars);
                }
                for (w, t) in when_clauses {
                    Self::collect_expression_variables(w, vars);
                    Self::collect_expression_variables(t, vars);
                }
                for e in else_result.iter() {
                    Self::collect_expression_variables(e, vars);
                }
            }
            // The binder cases. Each introduces a variable of its own, which
            // is *not* an outer dependency -- deferring a predicate on a name
            // nothing outside ever binds would defer it past every point that
            // could apply it.
            Expression::ListComprehension { variable, list_expr, filter, map_expr } => {
                let mut inner = HashSet::new();
                Self::collect_expression_variables(list_expr, &mut inner);
                for e in filter.iter() {
                    Self::collect_expression_variables(e, &mut inner);
                }
                Self::collect_expression_variables(map_expr, &mut inner);
                inner.remove(variable);
                vars.extend(inner);
            }
            Expression::PredicateFunction { variable, list_expr, predicate, .. } => {
                let mut inner = HashSet::new();
                Self::collect_expression_variables(list_expr, &mut inner);
                Self::collect_expression_variables(predicate, &mut inner);
                inner.remove(variable);
                vars.extend(inner);
            }
            Expression::Reduce { accumulator, init, variable, list_expr, expression } => {
                let mut inner = HashSet::new();
                Self::collect_expression_variables(init, &mut inner);
                Self::collect_expression_variables(list_expr, &mut inner);
                Self::collect_expression_variables(expression, &mut inner);
                inner.remove(accumulator);
                inner.remove(variable);
                vars.extend(inner);
            }
            Expression::PatternComprehension { pattern, filter, projection } => {
                // The pattern's own variables are over-approximated as
                // dependencies, exactly as in the `ExistsSubquery` arm.
                for path in &pattern.paths {
                    if let Some(v) = &path.start.variable { vars.insert(v.clone()); }
                    for seg in &path.segments {
                        if let Some(v) = &seg.node.variable { vars.insert(v.clone()); }
                        if let Some(v) = &seg.edge.variable { vars.insert(v.clone()); }
                    }
                }
                for e in filter.iter() {
                    Self::collect_expression_variables(e, vars);
                }
                Self::collect_expression_variables(projection, vars);
            }
            Expression::PathVariable(v) => {
                vars.insert(v.clone());
            }
            _ => {}
        }
    }
}

//! Keeps a statement's reads from seeing that statement's own later writes.
//!
//! A `MATCH` answers from the graph as it was before the clauses after it ran.
//! Operators pull one row at a time, so a read that goes back to the store per
//! row -- an index probe, an expand, a filter -- sees what the write above it
//! did for the rows before (#2640):
//!
//! ```text
//! LOAD CSV WITH HEADERS FROM 'tree.csv' AS row
//! MATCH (p:Cat {id: toInteger(row.parent)})
//! CREATE (:Cat {id: toInteger(row.id)})-[:CHILD_OF]->(p)
//! ```
//!
//! With an index on `:Cat(id)`, row 2 found the node row 1 had just created;
//! without one, the label was scanned before the first write and it did not. So
//! the graph depended on the index and on the order of the file. An `Eager`
//! between the reads and the write runs every read first. It is added only when
//! the write can touch something the reads look at, so an ordinary bulk edge
//! load, `MATCH (a), (b) CREATE (a)-[:R]->(b)`, still streams.

use super::*;
use crate::query::executor::operator::{EagerOperator, LiveRead};

/// What the updating clauses of a statement can change, by name.
#[derive(Default)]
struct Writes {
    /// Labels and property keys of each node a CREATE or MERGE can add.
    nodes: Vec<(Vec<Label>, HashSet<String>)>,
    /// Types of the relationships a CREATE or MERGE can add.
    edge_types: HashSet<String>,
    /// Property keys set or removed on something already there.
    properties: HashSet<String>,
    /// Labels added or removed.
    labels: HashSet<Label>,
    /// A write with no names to go by: `SET n = $map`, or a DELETE in FOREACH.
    anything: bool,
}

impl Writes {
    fn is_empty(&self) -> bool {
        !self.anything
            && self.nodes.is_empty()
            && self.edge_types.is_empty()
            && self.properties.is_empty()
            && self.labels.is_empty()
    }

    fn pattern(&mut self, pattern: &Pattern) {
        for path in &pattern.paths {
            for node in std::iter::once(&path.start).chain(path.segments.iter().map(|s| &s.node)) {
                let keys = node.properties.iter().flat_map(|p| p.keys());
                let computed = node.property_exprs.iter().flat_map(|p| p.keys());
                self.nodes.push((node.labels.clone(), keys.chain(computed).cloned().collect()));
            }
            for seg in &path.segments {
                if seg.edge.types.is_empty() {
                    self.edge_types.insert("RELATED_TO".to_string());
                }
                self.edge_types.extend(seg.edge.types.iter().map(|t| t.as_str().to_string()));
            }
        }
    }

    fn set_ops(&mut self, ops: &[SetOp]) {
        for op in ops {
            match op {
                SetOp::Property(i) => {
                    self.properties.insert(i.property.clone());
                }
                SetOp::Labels(i) => self.labels.extend(i.labels.iter().cloned()),
                SetOp::Entity(_) => self.anything = true,
            }
        }
    }

    fn merge(&mut self, m: &MergeClause) {
        self.pattern(&m.pattern);
        self.set_ops(&m.on_create);
        self.set_ops(&m.on_match);
    }

    fn remove(&mut self, r: &RemoveClause) {
        for item in &r.items {
            match item {
                RemoveItem::Property { property, .. } => {
                    self.properties.insert(property.clone());
                }
                RemoveItem::Label { label, .. } => {
                    self.labels.insert(label.clone());
                }
            }
        }
    }

    fn foreach(&mut self, f: &ForeachClause) {
        for body in &f.body {
            match body {
                ForeachBody::Set(s) => self.set_ops(&s.ops),
                ForeachBody::Remove(r) => self.remove(r),
                ForeachBody::Delete(_) => self.anything = true,
                ForeachBody::Create(c) => self.pattern(&c.pattern),
                ForeachBody::Merge(m) => self.merge(m),
                ForeachBody::Foreach(inner) => self.foreach(inner),
            }
        }
    }

    /// The updating clauses of a by-kind query, all of which follow its reads.
    /// DELETE is not here: `attach_delete` always drains its input.
    fn of_query(query: &Query) -> Self {
        let mut w = Self::default();
        if let Some(c) = &query.create_clause {
            w.pattern(&c.pattern);
        }
        if let Some(m) = &query.merge_clause {
            w.merge(m);
        }
        for s in &query.set_clauses {
            w.set_ops(&s.ops);
        }
        for r in &query.remove_clauses {
            w.remove(r);
        }
        if let Some(f) = &query.foreach_clause {
            w.foreach(f);
        }
        w
    }

    fn of_clause(clause: &Clause) -> Self {
        let mut w = Self::default();
        match clause {
            Clause::Create(c) => w.pattern(&c.pattern),
            Clause::Merge(m) => w.merge(m),
            Clause::Set(s) => w.set_ops(&s.ops),
            Clause::Remove(r) => w.remove(r),
            Clause::Foreach(f) => w.foreach(f),
            _ => {}
        }
        w
    }

    /// Can a node appear in, or leave, the answer to `label.property = value`?
    fn touches_lookup(&self, label: &Label, property: &str) -> bool {
        self.anything
            || self.labels.contains(label)
            || self.properties.contains(property)
            || self.nodes.iter().any(|(labels, keys)| labels.contains(label) && keys.contains(property))
    }

    fn touches_edges(&self, types: &[String]) -> bool {
        !self.edge_types.is_empty()
            && (types.is_empty() || types.iter().any(|t| self.edge_types.contains(t)))
    }

    /// Can evaluating `expr` for a later row answer differently after these
    /// writes? `maps` names variables that hold data from outside the graph.
    /// A form not listed here is assumed to read anything.
    fn touches_expression(&self, expr: &Expression, maps: &HashSet<String>) -> bool {
        match expr {
            Expression::Literal(_) | Expression::Parameter(_) | Expression::Variable(_) => false,
            Expression::Property { variable, property } => {
                !maps.contains(variable) && (self.anything || self.properties.contains(property))
            }
            Expression::Binary { left, right, .. } => {
                self.touches_expression(left, maps) || self.touches_expression(right, maps)
            }
            Expression::Unary { expr, .. } => self.touches_expression(expr, maps),
            Expression::Index { expr, index } => {
                self.reads_whole(expr, maps)
                    || self.touches_expression(expr, maps)
                    || self.touches_expression(index, maps)
            }
            Expression::Function { name, args, .. } => {
                // These answer from the value they are given. Any other
                // function handed a bare variable may read the entity behind it.
                let by_value = matches!(
                    name.to_lowercase().as_str(),
                    "tointeger" | "tofloat" | "tostring" | "toboolean" | "trim" | "tolower" | "toupper" | "id"
                );
                args.iter().any(|a| {
                    (!by_value && self.reads_whole(a, maps)) || self.touches_expression(a, maps)
                })
            }
            _ => !self.is_empty(),
        }
    }

    fn reads_whole(&self, expr: &Expression, maps: &HashSet<String>) -> bool {
        matches!(expr, Expression::Variable(v) if !maps.contains(v)) && !self.is_empty()
    }
}

/// What the reads below a write look at, from the plan as built.
#[derive(Default)]
struct Reads {
    /// Whether one stored entity can be read for more than one row.
    repeated: bool,
    touched: bool,
}

impl Reads {
    fn collect(&mut self, op: &mut OperatorBox, writes: &Writes, maps: &HashSet<String>) {
        match op.live_read() {
            Some(LiveRead::Drained) => return,
            Some(LiveRead::Rows) => self.repeated = true,
            Some(LiveRead::Lookup { label, property, key }) => {
                self.repeated = true;
                self.touched |=
                    writes.touches_lookup(label, property) || writes.touches_expression(key, maps);
            }
            Some(LiveRead::Edges { types, labels, properties }) => {
                self.touched |= writes.anything
                    || writes.touches_edges(types)
                    || labels.iter().any(|l| writes.labels.contains(l))
                    || properties.iter().any(|p| writes.properties.contains(*p));
            }
            None => {
                if let Some(p) = op.filter_predicate() {
                    self.touched |= writes.touches_expression(p, maps);
                }
            }
        }
        let children = op.children_mut();
        self.repeated |= children.len() > 1;
        for child in children {
            self.collect(child, writes, maps);
        }
    }
}

/// Variables that hold a value from outside the graph for the whole statement:
/// a `LOAD CSV` / `LOAD PARQUET` row, or an UNWIND over parameters or literals.
/// `row.id` on one of these is not a read of the store. A name a WITH binds to
/// something else is left out.
fn data_variables(query: &Query) -> HashSet<String> {
    let from_unwind = |u: &UnwindClause| {
        let mut vars = HashSet::new();
        QueryPlanner::collect_expression_variables(&u.expression, &mut vars);
        let constant = matches!(u.expression, Expression::Parameter(_) | Expression::Literal(_));
        (constant && vars.is_empty()).then(|| u.variable.clone())
    };
    let mut maps: HashSet<String> = HashSet::new();
    maps.extend(query.load_csv_clause.iter().map(|l| l.variable.clone()));
    maps.extend(query.load_parquet_clause.iter().map(|l| l.variable.clone()));
    maps.extend(query.unwind_clause.iter().filter_map(from_unwind));
    let mut withs: Vec<&WithClause> = query.with_clause.iter().collect();
    withs.extend(query.extra_with_stages.iter().map(|(w, ..)| w));
    for clause in &query.clauses {
        match clause {
            Clause::LoadCsv(l) => {
                maps.insert(l.variable.clone());
            }
            Clause::LoadParquet(l) => {
                maps.insert(l.variable.clone());
            }
            Clause::Unwind(u) => maps.extend(from_unwind(u)),
            Clause::With(w) => withs.push(w),
            _ => {}
        }
    }
    maps.retain(|v| {
        withs.iter().flat_map(|w| &w.items).all(|i| {
            i.alias.as_ref() != Some(v) || matches!(&i.expression, Expression::Variable(e) if e == v)
        })
    });
    maps
}

impl QueryPlanner {
    fn isolate(mut operator: OperatorBox, writes: &Writes, query: &Query) -> OperatorBox {
        if writes.is_empty() {
            return operator;
        }
        let mut reads = Reads::default();
        reads.collect(&mut operator, writes, &data_variables(query));
        if reads.repeated && reads.touched {
            return Box::new(EagerOperator::new(operator, 0, None));
        }
        operator
    }

    /// `operator`, the reads of a by-kind query, drained first if any of the
    /// query's updating clauses can change what those reads answer.
    pub(super) fn isolate_reads_from_writes(operator: OperatorBox, query: &Query) -> OperatorBox {
        Self::isolate(operator, &Writes::of_query(query), query)
    }

    /// The same for one updating clause of the clause pipeline. `operator` is
    /// everything written before it.
    pub(super) fn isolate_reads_from_clause(
        operator: OperatorBox,
        clause: &Clause,
        query: &Query,
    ) -> OperatorBox {
        Self::isolate(operator, &Writes::of_clause(clause), query)
    }
}

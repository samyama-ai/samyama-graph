//! `graph_execute_plan` (#2220): several steps in one call.
//!
//! A question that takes four tools -- find, traverse, filter, rank -- costs
//! four model turns, and every intermediate answer stays in the conversation.
//! A plan runs the steps here and returns one step's rows, so the rest never
//! reach the model.
//!
//! ```json
//! {"steps": [
//!   {"op": "lookup_entity", "label": "Drug", "key": "name", "value": "warfarin"},
//!   {"op": "traverse", "start_id": "$step_1", "edge_types": ["INTERACTS_WITH"]},
//!   {"op": "filter", "where": [{"column": "node.approved", "op": "=", "value": true}]},
//!   {"op": "project", "columns": ["node.name AS drug"], "order_by": "drug", "limit": 5}
//! ]}
//! ```
//!
//! **Bindings.** An argument that is exactly `"$step_N"` is replaced by step
//! N's values: `$step_2.score` a column, `$step_2.node.name` a property of it,
//! `$step_2[0].node` the value in one row. Without a row the binding is the
//! list of distinct values that are not null; a node stands for its id. A
//! bound value reaches the engine as a query parameter, never as query text.
//!
//! **One snapshot.** Every step reads the same `&GraphStore`, under the one
//! read lock its message holds, so no step sees a write another missed. The
//! steps share one time limit.
//!
//! **Read-only**, as every tool here is: `cypher_read` refuses a statement
//! that writes and `run_algorithm` an algorithm that does.
//!
//! **Never silently short.** A step over [`MAX_STEP_ROWS`] fails and says so.
//! Cutting it would let a later step rank or count part of the data and
//! present the answer as whole.

use std::cmp::Ordering;
use std::collections::HashSet;
use crate::clock::Instant;

use serde_json::{json, Map, Value as J};

use super::{
    identifier, include_vectors_arg, int_arg, known, str_arg, Cell, McpServer, RenderOpts, ToolError, ToolResult,
};
use crate::graph::{GraphStore, NodeId, PropertyValue};
use crate::query::executor::record::{cypher_order_value, Record};
use crate::query::{BoundParams, QueryEngine, RecordBatch};

/// The tool.
pub const EXECUTE_PLAN: &str = "graph_execute_plan";

/// The same tool as a `lazy` session's entry point, with a short schema.
pub const LAZY_EXECUTE_PLAN: &str = "samyama_execute_plan";

/// Steps one plan may have.
pub const MAX_PLAN_STEPS: usize = 20;

/// Rows one step may produce.
pub const MAX_STEP_ROWS: usize = 100_000;

/// Nodes a traversal expands between two looks at the clock.
const NODES_PER_CLOCK_CHECK: usize = 256;

const COMPARISONS: &[&str] =
    &["=", "<>", "<", "<=", ">", ">=", "in", "contains", "starts_with", "is_null", "is_not_null"];

/// Each operation and the arguments it takes. An argument not listed is
/// refused by name: a model that invents one would otherwise get an answer to
/// a question it did not ask.
const OPS: &[(&str, &[&str])] = &[
    ("lookup_entity", &["label", "key", "value", "limit"]),
    (
        "vector_search",
        &["fulltext_index", "query_text", "vector_index", "query_vector", "label_filter", "hierarchy_root", "k"],
    ),
    ("traverse", &["start_id", "edge_types", "direction", "max_hops", "limit"]),
    ("cypher_read", &["cypher", "params"]),
    ("run_algorithm", &["algorithm", "config", "args", "limit"]),
    ("filter", &["from", "where"]),
    ("project", &["from", "columns", "distinct", "order_by", "descending", "limit"]),
];

/// The tool's definition for `tools/list`.
pub(super) fn definition(annotations: &J) -> J {
    let d = |text: &str| json!({"description": text});
    let ops: Vec<&str> = OPS.iter().map(|(name, _)| *name).collect();
    // In two halves: one literal this long is past `json!`'s recursion limit.
    let mut step = json!({
        "op": {"type": "string", "enum": ops},
        "label": d("lookup_entity"),
        "key": d("lookup_entity: property name"),
        "value": d("lookup_entity: the value, or a list of them"),
        "start_id": d("traverse: a node id, a list, or a binding"),
        "edge_types": {"type": "array", "items": {"type": "string"}, "description": "traverse; default any"},
        "direction": {"type": "string", "enum": ["out", "in", "both"]},
        "max_hops": {"type": "integer", "description": "traverse: 1 to 5, default 1"},
        "cypher": d("cypher_read: one read-only statement"),
        "params": d("cypher_read: values for its $names; bindings allowed"),
        "algorithm": d("run_algorithm, e.g. algo.pageRank"),
        "config": d("run_algorithm: settings map"),
        "args": d("run_algorithm: positional arguments")
    });
    let more = json!({
        "vector_index": d("vector_search, with query_vector"),
        "query_vector": d("vector_search: the embedded query"),
        "fulltext_index": d("vector_search, with query_text"),
        "query_text": d("vector_search"),
        "k": d("vector_search: results"),
        "from": d("filter, project: \"$step_N\"; default the step before"),
        "where": {"type": "array", "description": "filter: conditions that must all hold",
            "items": {"type": "object", "required": ["column", "op"], "properties": {
                "column": d("e.g. score or node.year"),
                "op": {"type": "string", "enum": COMPARISONS},
                "value": d("for in, a list or a binding")}}},
        "columns": {"type": "array", "items": {"type": "string"}, "description": "project: e.g. \"node.name AS drug\"; default all"},
        "order_by": d("project: a column"),
        "descending": {"type": "boolean"},
        "distinct": {"type": "boolean"},
        "limit": {"type": "integer", "minimum": 1}
    });
    if let (Some(step), J::Object(more)) = (step.as_object_mut(), more) {
        step.extend(more);
    }
    json!({
        "name": EXECUTE_PLAN,
        "title": "Run several steps",
        "description": "Run several read-only steps in one call and get only the last step's rows; use it instead of chaining tools. \
            A step's argument can be \"$step_N\": the values of step N (1 is the first), as in \"$step_1\", \"$step_1.score\", \"$step_1.node.name\", or one row's, \"$step_1[0].node\". \
            Columns: lookup_entity gives node; traverse node, hops; vector_search node, score; run_algorithm the algorithm's (usually node, score); cypher_read what it returns.",
        "inputSchema": {"type": "object", "required": ["steps"], "properties": {
            "steps": {"type": "array", "minItems": 1, "maxItems": MAX_PLAN_STEPS, "description": "the steps, in order",
                "items": {"type": "object", "required": ["op"], "properties": step}},
            "return": {"type": "string", "description": "\"$step_N\" to return; default the last"},
            "include_vectors": {"type": "boolean", "description": "return raw vectors; default false"}}},
        "annotations": annotations,
    })
}

/// The `lazy` entry point's definition: short, because it is on every turn.
pub(super) fn lazy_definition() -> J {
    json!({"name": LAZY_EXECUTE_PLAN, "title": "Run several steps",
        "description": "graph_execute_plan: several steps in one call, only the last one's rows returned. Search \"execute plan\" for the step format.",
        "inputSchema": {"type": "object", "required": ["steps"], "properties": {
            "steps": {"type": "array", "items": {"type": "object"}, "description": "the steps, in order"}}},
        "annotations": {"readOnlyHint": true, "openWorldHint": false}})
}

/// `$step_N`, `$step_N.path`, `$step_N[row]` or `$step_N[row].path`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Binding {
    /// Zero-based.
    step: usize,
    row: Option<usize>,
    path: Option<String>,
}

impl Binding {
    /// The binding `s` is; `None` when it is an ordinary string.
    fn parse(s: &str) -> Option<Result<Binding, String>> {
        let rest = s.strip_prefix("$step_")?;
        let bad = || Err(format!("{s:?} is not a binding; write $step_N, $step_N.column or $step_N[row].column"));
        let digits = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
        let (number, mut rest) = rest.split_at(digits);
        let Some(step) = number.parse::<usize>().ok().and_then(|n| n.checked_sub(1)) else {
            return Some(bad());
        };
        let mut row = None;
        if let Some(inner) = rest.strip_prefix('[') {
            let Some((n, after)) = inner.split_once(']') else { return Some(bad()) };
            let Ok(n) = n.parse::<usize>() else { return Some(bad()) };
            row = Some(n);
            rest = after;
        }
        let path = match rest.strip_prefix('.') {
            Some(p) if !p.is_empty() => Some(p.to_string()),
            None if rest.is_empty() => None,
            _ => return Some(bad()),
        };
        Some(Ok(Binding { step, row, path }))
    }
}

/// Every binding in an argument, wherever it is nested.
fn bindings_in(v: &J, found: &mut Vec<Binding>) -> Result<(), String> {
    match v {
        J::String(s) => {
            if let Some(b) = Binding::parse(s) {
                found.push(b?);
            }
        }
        J::Array(items) => items.iter().try_for_each(|i| bindings_in(i, found))?,
        J::Object(m) => m.values().try_for_each(|i| bindings_in(i, found))?,
        _ => {}
    }
    Ok(())
}

/// A checked step: a known operation, arguments it takes, and bindings only to
/// steps before it.
struct Step<'a> {
    op: &'static str,
    args: &'a Map<String, J>,
}

/// Check the whole plan before any of it runs.
fn parse_steps(args: &J) -> Result<Vec<Step<'_>>, ToolError> {
    let steps = args.get("steps").and_then(J::as_array).ok_or("steps must be an array")?;
    if steps.is_empty() || steps.len() > MAX_PLAN_STEPS {
        return Err(format!("a plan has 1 to {MAX_PLAN_STEPS} steps, not {}", steps.len()).into());
    }
    steps
        .iter()
        .enumerate()
        .map(|(i, step)| {
            let fail = |why: String| ToolError(format!("step {}: {why}", i + 1));
            let args = step.as_object().ok_or_else(|| fail("must be an object".into()))?;
            let asked = args.get("op").and_then(J::as_str).ok_or_else(|| fail("needs an op".into()))?;
            let Some(&(op, takes)) = OPS.iter().find(|(name, _)| *name == asked) else {
                let ops: Vec<&str> = OPS.iter().map(|(name, _)| *name).collect();
                return Err(fail(format!("no op {asked:?}; the ops are {}", ops.join(", "))));
            };
            if let Some(extra) = args.keys().find(|k| *k != "op" && !takes.contains(&k.as_str())) {
                return Err(fail(format!("{op} takes no {extra:?}; it takes {}", takes.join(", "))));
            }
            let mut found = Vec::new();
            for v in args.values() {
                bindings_in(v, &mut found).map_err(&fail)?;
            }
            if let Some(b) = found.iter().find(|b| b.step >= i) {
                return Err(fail(format!("$step_{} has not run yet; a step can use only the steps before it", b.step + 1)));
            }
            Ok(Step { op, args })
        })
        .collect()
}

/// Which column of `columns` a path names, and the property path after it. A
/// column's own name can hold a dot (`RETURN n.name`), so the longest column
/// that matches wins.
fn split_path<'p>(columns: &[String], path: &'p str) -> Result<(String, &'p str), ToolError> {
    let rest_after = |c: &String| -> Option<&'p str> {
        let rest = path.strip_prefix(c.as_str())?;
        if rest.is_empty() { Some(rest) } else { rest.strip_prefix('.') }
    };
    columns
        .iter()
        .filter_map(|c| rest_after(c).map(|rest| (c.clone(), rest)))
        .max_by_key(|(c, _)| c.len())
        .ok_or_else(|| ToolError(format!("no column {path:?}; the step has {}", columns.join(", "))))
}

/// The value at `rest` inside `cell`, read as an answer shows it: `_id` and
/// `_labels` of a node, `_id`, `_type`, `_start` and `_end` of a relationship,
/// and otherwise a property. Null when there is none.
fn value_at(cell: &Cell, rest: &str, store: &GraphStore) -> Cell {
    let mut now = cell.clone();
    for part in rest.split('.').filter(|p| !p.is_empty()) {
        let int = |n: u64| Cell::Property(PropertyValue::Integer(n as i64));
        let string = |s: &str| Cell::Property(PropertyValue::String(s.to_string()));
        now = match (part, now.node_id(), now.edge_id()) {
            ("_id", Some(n), _) => int(n.as_u64()),
            ("_id", _, Some(e)) => int(e.as_u64()),
            ("_labels", Some(n), _) => {
                let mut labels: Vec<String> = store
                    .node_materialized(n)
                    .map(|n| n.labels.iter().map(|l| l.as_str().to_string()).collect())
                    .unwrap_or_default();
                labels.sort_unstable();
                Cell::Property(PropertyValue::Array(labels.into_iter().map(PropertyValue::String).collect()))
            }
            ("_type", _, Some(_)) => now.edge_type().map_or(Cell::Null, |t| string(t.as_str())),
            ("_start", _, Some(_)) => now.edge_endpoints().map_or(Cell::Null, |(s, _)| int(s.as_u64())),
            ("_end", _, Some(_)) => now.edge_endpoints().map_or(Cell::Null, |(_, e)| int(e.as_u64())),
            _ => match &now {
                Cell::Map(m) => m.get(part).cloned().unwrap_or(Cell::Null),
                Cell::Null | Cell::List(_) => Cell::Null,
                other => match other.resolve_property(part, store) {
                    PropertyValue::Null => Cell::Null,
                    p => Cell::Property(p),
                },
            },
        };
    }
    match now {
        Cell::Property(PropertyValue::Null) => Cell::Null,
        v => v,
    }
}

/// A value as JSON for another step to use; a node or relationship is its id.
/// Kinds JSON would turn into something else (a date into a string, which then
/// equals no date) are refused, with where to compare them instead.
fn plain(cell: &Cell) -> Result<J, String> {
    fn property(p: &PropertyValue) -> Result<J, String> {
        match p {
            PropertyValue::Null
            | PropertyValue::String(_)
            | PropertyValue::Integer(_)
            | PropertyValue::Float(_)
            | PropertyValue::Boolean(_)
            | PropertyValue::Vector(_) => Ok(p.to_json()),
            PropertyValue::Array(items) => items.iter().map(property).collect::<Result<_, _>>().map(J::Array),
            _ => Err("a date, time or map cannot be passed between steps; compare it inside a cypher_read".into()),
        }
    }
    if let Some(id) = cell.node_id().map(|n| n.as_u64()).or_else(|| cell.edge_id().map(|e| e.as_u64())) {
        return Ok(json!(id));
    }
    match cell {
        Cell::Null => Ok(J::Null),
        Cell::Property(p) => property(p),
        Cell::List(items) => items.iter().map(plain).collect::<Result<_, _>>().map(J::Array),
        _ => Err("a path or map cannot be passed between steps; compare it inside a cypher_read".into()),
    }
}

/// Two values that are equal have the same key: 1 and 1.0 are, 1 and "1" are not.
fn key(v: &J) -> String {
    match v.as_f64() {
        // Every i64 a double holds exactly, so the cast loses nothing.
        Some(f) if !v.is_i64() && !v.is_u64() && f.fract() == 0.0 && f.abs() < 9e15 => (f as i64).to_string(),
        _ => v.to_string(),
    }
}

/// How two plain values order; `None` when they do not (a number and a string).
fn order(a: &J, b: &J) -> Option<Ordering> {
    match (a, b) {
        (J::Number(x), J::Number(y)) => match (x.as_i64(), y.as_i64()) {
            (Some(x), Some(y)) => Some(x.cmp(&y)),
            _ => x.as_f64()?.partial_cmp(&y.as_f64()?),
        },
        (J::String(x), J::String(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

/// One condition of a `filter`, ready to test rows.
struct Condition {
    column: String,
    rest: String,
    op: String,
    value: J,
    /// `value`'s members, for `in`.
    members: HashSet<String>,
}

impl Condition {
    fn parse(c: &J, columns: &[String]) -> Result<Condition, ToolError> {
        let path = str_arg(c, "column")?.ok_or("a condition needs a column")?;
        let op = str_arg(c, "op")?.ok_or("a condition needs an op")?;
        if !COMPARISONS.contains(&op.as_str()) {
            return Err(format!("no comparison {op:?}; there are {}", COMPARISONS.join(", ")).into());
        }
        let value = c.get("value").cloned().unwrap_or(J::Null);
        let members = match (op.as_str(), &value) {
            ("in", J::Array(items)) => items.iter().map(key).collect(),
            ("in", _) => return Err("in needs a list".into()),
            ("contains" | "starts_with", v) if !v.is_string() => {
                return Err(format!("{op} needs a string value").into());
            }
            ("is_null" | "is_not_null", J::Null) => HashSet::new(),
            ("is_null" | "is_not_null", _) => return Err(format!("{op} takes no value").into()),
            // Nothing equals null, so this would keep no row at all.
            (_, J::Null) => return Err(format!("{op} needs a value; use is_null or is_not_null for null").into()),
            // One row's worth of values where one value was meant.
            (_, J::Array(_)) => return Err(format!("{op} needs one value, not a list; use in, or $step_N[0]").into()),
            _ => HashSet::new(),
        };
        let (column, rest) = split_path(columns, &path)?;
        Ok(Condition { column, rest: rest.to_string(), op, value, members })
    }

    fn holds(&self, row: &Record, store: &GraphStore) -> Result<bool, ToolError> {
        let cell = row.get(&self.column).map_or(Cell::Null, |c| value_at(c, &self.rest, store));
        match (self.op.as_str(), &cell) {
            ("is_null", c) => return Ok(matches!(c, Cell::Null)),
            ("is_not_null", c) => return Ok(!matches!(c, Cell::Null)),
            (_, Cell::Null) => return Ok(false),
            _ => {}
        }
        let have = plain(&cell)?;
        let ordered = |want: fn(Ordering) -> bool| order(&have, &self.value).is_some_and(want);
        let text = |test: fn(&str, &str) -> bool| match (&have, &self.value) {
            (J::String(a), J::String(b)) => test(a, b),
            _ => false,
        };
        Ok(match self.op.as_str() {
            "=" => key(&have) == key(&self.value),
            "<>" => key(&have) != key(&self.value),
            "in" => self.members.contains(&key(&have)),
            "<" => ordered(Ordering::is_lt),
            "<=" => ordered(Ordering::is_le),
            ">" => ordered(Ordering::is_gt),
            ">=" => ordered(Ordering::is_ge),
            "contains" => text(|a, b| a.contains(b)),
            _ => text(|a, b| a.starts_with(b)),
        })
    }
}

fn filter(input: &RecordBatch, args: &J, store: &GraphStore) -> Result<RecordBatch, ToolError> {
    let conditions = args
        .get("where")
        .and_then(J::as_array)
        .filter(|w| !w.is_empty())
        .ok_or("filter needs where, a list of {column, op, value}")?
        .iter()
        .map(|c| Condition::parse(c, &input.columns))
        .collect::<Result<Vec<_>, _>>()?;
    let mut out = RecordBatch::new(input.columns.clone());
    for row in &input.records {
        let mut keep = true;
        for c in &conditions {
            if !c.holds(row, store)? {
                keep = false;
                break;
            }
        }
        if keep {
            out.push(row.clone());
        }
    }
    Ok(out)
}

/// `path AS name`, or `path` under its own name.
fn split_alias(column: &str) -> (&str, &str) {
    let lower = column.to_ascii_lowercase();
    match lower.rfind(" as ") {
        Some(at) => (column[..at].trim(), column[at + 4..].trim()),
        None => (column.trim(), column.trim()),
    }
}

fn project(input: &RecordBatch, args: &J, store: &GraphStore) -> Result<RecordBatch, ToolError> {
    // Each output column: its name, the input column, and the path inside it.
    let columns: Vec<(String, String, String)> = match args.get("columns") {
        None | Some(J::Null) => input.columns.iter().map(|c| (c.clone(), c.clone(), String::new())).collect(),
        Some(J::Array(items)) if !items.is_empty() => items
            .iter()
            .map(|c| {
                let (path, name) = split_alias(c.as_str().ok_or("columns must be strings")?);
                let (column, rest) = split_path(&input.columns, path)?;
                Ok((name.to_string(), column, rest.to_string()))
            })
            .collect::<Result<_, ToolError>>()?,
        Some(_) => return Err("columns must be a list of strings".into()),
    };
    let names: Vec<String> = columns.iter().map(|(n, _, _)| n.clone()).collect();
    let mut seen = HashSet::new();
    if let Some(twice) = names.iter().find(|n| !seen.insert(n.as_str())) {
        return Err(format!("two columns are named {twice:?}; rename one with AS").into());
    }

    let mut rows: Vec<&Record> = input.records.iter().collect();
    if let Some(by) = str_arg(args, "order_by")? {
        // A new name, or a path into the input.
        let (column, rest) = match columns.iter().find(|(n, _, _)| *n == by) {
            Some((_, column, rest)) => (column.clone(), rest.clone()),
            None => split_path(&input.columns, &by).map(|(c, r)| (c, r.to_string()))?,
        };
        let descending = super::bool_arg(args, "descending")?.unwrap_or(false);
        let mut keyed: Vec<(Cell, &Record)> = rows
            .into_iter()
            .map(|r| (r.get(&column).map_or(Cell::Null, |c| value_at(c, &rest, store)), r))
            .collect();
        // Rows with no value come last either way: they are not the top.
        keyed.sort_by(|(a, _), (b, _)| match (matches!(a, Cell::Null), matches!(b, Cell::Null)) {
            (false, false) if descending => cypher_order_value(b, a),
            (false, false) => cypher_order_value(a, b),
            (a_null, b_null) => a_null.cmp(&b_null),
        });
        rows = keyed.into_iter().map(|(_, r)| r).collect();
    }
    let distinct = super::bool_arg(args, "distinct")?.unwrap_or(false);
    let limit = positive(args, "limit")?.unwrap_or(usize::MAX);
    let mut out = RecordBatch::new(names.clone());
    let mut kept: HashSet<Vec<Cell>> = HashSet::new();
    for row in rows {
        if out.len() >= limit {
            break;
        }
        let cells: Vec<Cell> = columns
            .iter()
            .map(|(_, column, rest)| row.get(column).map_or(Cell::Null, |c| value_at(c, rest, store)))
            .collect();
        if distinct && !kept.insert(cells.clone()) {
            continue;
        }
        let mut record = Record::new();
        for (name, cell) in names.iter().zip(cells) {
            record.bind(name.as_str(), cell);
        }
        out.push(record);
    }
    Ok(out)
}

fn positive(args: &J, name: &str) -> Result<Option<usize>, ToolError> {
    match int_arg(args, name)? {
        Some(n) if n < 1 => Err(format!("{name} must be at least 1").into()),
        n => Ok(n.map(|n| n as usize)),
    }
}

/// The steps run so far and what they share.
struct Run<'a> {
    /// The server, allowed a step's rows rather than an answer's.
    wide: McpServer,
    store: &'a GraphStore,
    engine: &'a QueryEngine,
    done: Vec<RecordBatch>,
    deadline: Option<Instant>,
}

impl Run<'_> {
    /// `v` with each binding replaced by what it is bound to.
    fn substitute(&self, v: &J) -> Result<J, ToolError> {
        Ok(match v {
            J::String(s) => match Binding::parse(s) {
                Some(b) => self.bound(&b?)?,
                None => v.clone(),
            },
            J::Array(items) => J::Array(items.iter().map(|i| self.substitute(i)).collect::<Result<_, _>>()?),
            J::Object(m) => {
                J::Object(m.iter().map(|(k, i)| Ok((k.clone(), self.substitute(i)?))).collect::<Result<_, ToolError>>()?)
            }
            _ => v.clone(),
        })
    }

    fn bound(&self, b: &Binding) -> Result<J, ToolError> {
        let name = format!("$step_{}", b.step + 1);
        let table = &self.done[b.step];
        let path = match (&b.path, table.columns.as_slice()) {
            (Some(p), _) => p.as_str(),
            (None, [only]) => only.as_str(),
            (None, columns) if columns.iter().any(|c| c == "node") => "node",
            (None, columns) => {
                return Err(format!("{name} has the columns {}; say which, as {name}.column", columns.join(", ")).into())
            }
        };
        let (column, rest) = split_path(&table.columns, path)?;
        let read = |row: &Record| -> Result<J, ToolError> {
            let cell = row.get(&column).map_or(Cell::Null, |c| value_at(c, rest, self.store));
            plain(&cell).map_err(|why| ToolError(format!("{name}.{path}: {why}")))
        };
        if let Some(n) = b.row {
            let row = table
                .get(n)
                .ok_or_else(|| ToolError(format!("{name}[{n}]: the step has {} rows (the first is 0)", table.len())))?;
            return read(row);
        }
        let mut seen = HashSet::new();
        let mut values = Vec::new();
        for row in &table.records {
            let v = read(row)?;
            if !v.is_null() && seen.insert(key(&v)) {
                values.push(v);
            }
        }
        Ok(J::Array(values))
    }

    fn check_time(&self) -> Result<(), ToolError> {
        match self.deadline {
            Some(d) if Instant::now() >= d => Err("the plan ran out of time".into()),
            _ => Ok(()),
        }
    }

    fn run(&mut self, step: &Step<'_>) -> Result<RecordBatch, ToolError> {
        self.check_time()?;
        self.wide.config.time_limit = self.deadline.map(|d| d.saturating_duration_since(Instant::now()));
        if matches!(step.op, "filter" | "project") {
            let from = match step.args.get("from") {
                None | Some(J::Null) => self.done.len().checked_sub(1).ok_or("there is no step before this one")?,
                Some(v) => match v.as_str().and_then(Binding::parse) {
                    Some(Ok(Binding { step, row: None, path: None })) => step,
                    _ => return Err("from must be a whole step, \"$step_N\"".into()),
                },
            };
            let args = J::Object(
                step.args
                    .iter()
                    .filter(|(k, _)| *k != "from")
                    .map(|(k, v)| Ok((k.clone(), self.substitute(v)?)))
                    .collect::<Result<_, ToolError>>()?,
            );
            let input = &self.done[from];
            return if step.op == "filter" { filter(input, &args, self.store) } else { project(input, &args, self.store) };
        }
        let args = self.substitute(&J::Object(step.args.clone()))?;
        match step.op {
            "lookup_entity" => self.lookup(&args),
            "traverse" => self.traverse(&args),
            "vector_search" => self.wide.hybrid_batch(&args, self.store, self.engine),
            "cypher_read" => self.wide.readonly_batch(&args, self.store, self.engine),
            _ => {
                let mut batch = self.wide.algorithm_batch(&args, self.store, self.engine)?;
                if let Some(limit) = positive(&args, "limit")? {
                    batch.records.truncate(limit);
                }
                Ok(batch)
            }
        }
    }

    /// Nodes with a label whose property is a value, or one of a list.
    fn lookup(&self, args: &J) -> Result<RecordBatch, ToolError> {
        let label = str_arg(args, "label")?.ok_or("label is required")?;
        let label = known(&label, self.store.all_labels().iter().map(|l| l.as_str()), "label")?;
        let key = identifier(&str_arg(args, "key")?.ok_or("key is required")?, "key")?;
        let value = args.get("value").ok_or("value is required")?;
        let test = if value.is_array() { "IN" } else { "=" };
        let mut params = BoundParams::new();
        params.insert("value".into(), crate::query::bind::property_from_json(value)?);
        let limit = positive(args, "limit")?.map(|n| format!(" LIMIT {n}")).unwrap_or_default();
        // The label exists in the graph, the key is an identifier and the
        // limit an integer parsed here; the value is a parameter.
        let cypher = format!("MATCH (node:`{label}`) WHERE node.`{key}` {test} $value RETURN node{limit}");
        self.wide.read(self.engine, self.store, &cypher, &params)
    }

    /// The nodes within `max_hops` of any start, nearest first, each once with
    /// its distance. Breadth-first over the store: a variable-length pattern
    /// would walk every path between the same nodes, from every start.
    fn traverse(&self, args: &J) -> Result<RecordBatch, ToolError> {
        let id = |v: &J| -> Result<NodeId, ToolError> {
            let id = NodeId::new(v.as_u64().ok_or_else(|| ToolError(format!("start_id {v} is not a node id")))?);
            self.store.get_node(id).map(|_| id).ok_or_else(|| ToolError(format!("no node with id {v}")))
        };
        let starts: Vec<NodeId> = match args.get("start_id") {
            None | Some(J::Null) => return Err("start_id is required".into()),
            Some(J::Array(items)) => items.iter().map(id).collect::<Result<_, _>>()?,
            Some(one) => vec![id(one)?],
        };
        let hops = super::hops_arg(args)?;
        let types: HashSet<String> = super::edge_types_arg(args, self.store)?.into_iter().collect();
        let direction = str_arg(args, "direction")?;
        let (out, into) = match direction.as_deref().unwrap_or("out") {
            "out" => (true, false),
            "in" => (false, true),
            "both" => (true, true),
            other => return Err(format!("direction must be out, in or both, not {other}").into()),
        };
        let limit = positive(args, "limit")?.unwrap_or(usize::MAX);
        let mut batch = RecordBatch::new(vec!["node".into(), "hops".into()]);
        let mut seen: HashSet<NodeId> = starts.iter().copied().collect();
        let mut frontier = starts;
        let mut expanded = 0usize;
        for hop in 1..=hops {
            let mut next = Vec::new();
            for node in &frontier {
                if expanded % NODES_PER_CLOCK_CHECK == 0 {
                    self.check_time()?;
                }
                expanded += 1;
                let mut edges = Vec::new();
                if out {
                    edges.extend(self.store.get_outgoing_edge_targets_owned(*node).into_iter().map(|(_, _, m, t)| (m, t)));
                }
                if into {
                    edges.extend(self.store.get_incoming_edge_sources_owned(*node).into_iter().map(|(_, m, _, t)| (m, t)));
                }
                for (m, t) in edges {
                    if (!types.is_empty() && !types.contains(t.as_str())) || !seen.insert(m) {
                        continue;
                    }
                    next.push(m);
                    let mut row = Record::new();
                    row.bind("node", Cell::NodeRef(m));
                    row.bind("hops", Cell::Property(PropertyValue::Integer(hop)));
                    batch.push(row);
                    // One past the limit a step may have is enough to refuse it.
                    if batch.len() >= limit.min(MAX_STEP_ROWS + 1) {
                        return Ok(batch);
                    }
                }
            }
            if next.is_empty() {
                break;
            }
            frontier = next;
        }
        Ok(batch)
    }
}

impl McpServer {
    /// `graph_execute_plan`: run the steps and return one step's rows, bounded
    /// like any tool's answer, plus `step_rows`, how many rows each step had.
    pub(super) fn execute_plan(&self, args: &J, store: &GraphStore, engine: &QueryEngine) -> ToolResult {
        if let Some(extra) =
            args.as_object().and_then(|m| m.keys().find(|k| !["steps", "return", "include_vectors"].contains(&k.as_str())))
        {
            return Err(format!("a plan takes steps, return and include_vectors, not {extra:?}").into());
        }
        let steps = parse_steps(args)?;
        let raw_vectors = include_vectors_arg(args)?;
        let returned = match str_arg(args, "return")? {
            None => steps.len() - 1,
            Some(s) => match Binding::parse(&s) {
                Some(Ok(Binding { step, row: None, path: None })) if step < steps.len() => step,
                _ => return Err(format!("return must be one of this plan's steps, \"$step_N\", not {s:?}").into()),
            },
        };
        let mut wide = self.clone();
        wide.config.max_rows = MAX_STEP_ROWS;
        let mut run = Run {
            wide,
            store,
            engine,
            done: Vec::with_capacity(steps.len()),
            deadline: self.config.time_limit.map(|t| Instant::now() + t),
        };
        for (i, step) in steps.iter().enumerate() {
            let batch = run.run(step).and_then(|b| {
                if b.len() > MAX_STEP_ROWS {
                    return Err(format!("more than {MAX_STEP_ROWS} rows; narrow it, or give it a limit").into());
                }
                Ok(b)
            });
            run.done.push(batch.map_err(|ToolError(why)| ToolError(format!("step {} ({}): {why}", i + 1, step.op)))?);
        }
        let mut answer =
            self.bounded_with(&run.done[returned], store, self.config.max_rows, RenderOpts::tool(raw_vectors));
        answer["step_rows"] = json!(run.done.iter().map(RecordBatch::len).collect::<Vec<_>>());
        Ok(answer)
    }
}

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;

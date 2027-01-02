//! Budgeted relational & Volcano execution engine for `src/sql/` (`ADR-044`, `#2383`).
//!
//! Executes lowered [`LogicalPlanNode`] scans (`LabelScan`, `IndexLookup`,
//! `AdjacencyCountAggregate`), `GRAPH_TABLE` GPML queries (`Dialect::Gql` via
//! `QueryExecutor` + `budget::wrap`), virtual edge views, `INFORMATION_SCHEMA`,
//! hash/nested-loop joins, three-valued `NULL` predicates, `GROUP BY` / `HAVING`
//! (honoring the `ADR-017` non-unique property guard), window functions, set operations,
//! and `ORDER BY` / `LIMIT` / `OFFSET` into [`RecordBatch`].

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use crate::clock::Instant;

use crate::graph::{EdgeId, GraphStore, NodeId, PropertyValue};
use crate::query::error_code;
use crate::query::executor::budget;
use crate::query::executor::physical_planner::logical_to_physical;
use crate::query::executor::planner::{PlannerConfig, QueryPlanner};
use crate::query::executor::{QueryExecutor, Record, RecordBatch, Value};
use crate::query::BoundParams;
use crate::sql::ast::*;
use crate::sql::binder::*;
use crate::sql::planner::{format_explain, lower_select, LoweredAdjacencyDegreeAgg, LoweredNodeScan};
use crate::sql::SqlError;

/// Execution options governing row budgets, parameters, and query deadlines.
#[derive(Clone)]
pub struct SqlExecContext<'a> {
    pub store: &'a GraphStore,
    pub catalog: &'a VirtualCatalog,
    pub params: &'a BoundParams,
    pub row_budget: u64,
    pub deadline: Option<Instant>,
}

impl<'a> SqlExecContext<'a> {
    fn check_deadline(&self) -> Result<(), SqlError> {
        if let Some(dl) = self.deadline {
            if Instant::now() > dl {
                return Err(SqlError::new(
                    error_code::RUNTIME,
                    "SQL/PGQ query exceeded configured execution timeout",
                ));
            }
        }
        Ok(())
    }

    fn charge_amplified_rows(&self, produced: u64, op_name: &str) -> Result<(), SqlError> {
        if self.row_budget > 0 && produced > self.row_budget {
            return Err(SqlError::new(
                error_code::ROW_BUDGET_EXCEEDED,
                format!(
                    "SQL operator {op_name} produced more than {} rows (per-operator row budget exceeded); refine the join predicate or adjust SAMYAMA_ROW_BUDGET",
                    self.row_budget
                ),
            ));
        }
        Ok(())
    }
}

/// One row during SQL relational evaluation.
///
/// Stores qualified cells `(alias_lower, col_name) -> Value` in deterministic column order,
/// plus optional node/edge IDs per alias so schemaless sparse properties not seen in the
/// 64-row catalog sample can still be fetched lazily on demand from `GraphStore`.
#[derive(Debug, Clone, Default)]
struct SqlRow {
    /// Ordered `(qualifier_original, column_name, Value)` entries.
    cells: Vec<(String, String, Value)>,
    /// Optional underlying `NodeId` for virtual node-view aliases.
    node_ids: HashMap<String, NodeId>,
    /// Optional underlying `EdgeId` for virtual edge-view aliases.
    edge_ids: HashMap<String, EdgeId>,
    /// Values of the `SELECT`'s window functions, by [`SqlExpr::WindowRef`] index.
    windows: Vec<Value>,
}

impl SqlRow {
    fn combine(&self, right: &SqlRow) -> SqlRow {
        let mut cells = Vec::with_capacity(self.cells.len() + right.cells.len());
        cells.extend(self.cells.iter().cloned());
        cells.extend(right.cells.iter().cloned());
        let mut node_ids = self.node_ids.clone();
        for (k, v) in &right.node_ids {
            node_ids.insert(k.clone(), *v);
        }
        let mut edge_ids = self.edge_ids.clone();
        for (k, v) in &right.edge_ids {
            edge_ids.insert(k.clone(), *v);
        }
        SqlRow {
            cells,
            node_ids,
            edge_ids,
            windows: Vec::new(),
        }
    }

    /// This row with the enclosing query's row behind it. An inner alias hides an
    /// outer one of the same name, as SQL scoping requires.
    fn with_outer(mut self, outer: Option<&SqlRow>) -> SqlRow {
        let Some(outer) = outer else { return self };
        let own: HashSet<String> =
            self.cells.iter().map(|(q, _, _)| q.to_ascii_lowercase()).collect();
        let hidden = |q: &str| own.contains(&q.to_ascii_lowercase());
        self.cells
            .extend(outer.cells.iter().filter(|(q, _, _)| !hidden(q)).cloned());
        for (k, v) in outer.node_ids.iter().filter(|(k, _)| !hidden(k)) {
            self.node_ids.insert(k.clone(), *v);
        }
        for (k, v) in outer.edge_ids.iter().filter(|(k, _)| !hidden(k)) {
            self.edge_ids.insert(k.clone(), *v);
        }
        self
    }

    fn null_padded(rels: &[&BoundRelation]) -> SqlRow {
        let cells = rels
            .iter()
            .flat_map(|r| {
                r.declared_columns()
                    .into_iter()
                    .map(|c| (r.alias().to_string(), c, Value::Null))
            })
            .collect();
        SqlRow {
            cells,
            node_ids: HashMap::new(),
            edge_ids: HashMap::new(),
            windows: Vec::new(),
        }
    }

    fn lookup_qualified(&self, qual: &str, col: &str, store: &GraphStore) -> Option<Value> {
        // 1. Exact column match on qualifier
        for (q, c, v) in &self.cells {
            if q.eq_ignore_ascii_case(qual) && c == col {
                return Some(normalize_null(v.clone()));
            }
        }
        // 2. Case-insensitive column match on qualifier
        for (q, c, v) in &self.cells {
            if q.eq_ignore_ascii_case(qual) && c.eq_ignore_ascii_case(col) {
                return Some(normalize_null(v.clone()));
            }
        }
        // 3. Lazy sparse property fallback on virtual node/edge views
        let qkey = qual.to_ascii_lowercase();
        if let Some(&nid) = self.node_ids.get(&qkey) {
            return match store.node_property(nid, col) {
                Some(pv) => Some(prop_to_val(pv)),
                None => Some(Value::Null),
            };
        }
        if let Some(&eid) = self.edge_ids.get(&qkey) {
            let props = store.edge_properties_merged(eid);
            return match props.get(col) {
                Some(pv) => Some(prop_to_val(pv.clone())),
                None => Some(Value::Null),
            };
        }
        // The binder has checked the name, so on an outer join's padded row, which
        // has no id to look a sparse property up by, the value is `NULL`.
        self.cells
            .iter()
            .any(|(q, _, _)| q.eq_ignore_ascii_case(qual))
            .then_some(Value::Null)
    }
}

fn prop_to_val(pv: PropertyValue) -> Value {
    match pv {
        PropertyValue::Null => Value::Null,
        other => Value::Property(other),
    }
}

fn normalize_null(v: Value) -> Value {
    match v {
        Value::Property(PropertyValue::Null) => Value::Null,
        other => other,
    }
}

fn is_sql_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Property(PropertyValue::Null))
}

/// Three-valued SQL boolean logic (`TRUE`, `FALSE`, `UNKNOWN`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Truth {
    True,
    False,
    Unknown,
}

impl Truth {
    fn from_value(v: &Value) -> Result<Self, SqlError> {
        match v {
            Value::Null | Value::Property(PropertyValue::Null) => Ok(Truth::Unknown),
            Value::Property(PropertyValue::Boolean(true)) => Ok(Truth::True),
            Value::Property(PropertyValue::Boolean(false)) => Ok(Truth::False),
            other => Err(SqlError::new(
                error_code::TYPE_MISMATCH,
                format!("expected boolean predicate value, got {other:?}"),
            )),
        }
    }

    fn to_value(self) -> Value {
        match self {
            Truth::True => Value::Property(PropertyValue::Boolean(true)),
            Truth::False => Value::Property(PropertyValue::Boolean(false)),
            Truth::Unknown => Value::Null,
        }
    }

    fn not(self) -> Self {
        match self {
            Truth::True => Truth::False,
            Truth::False => Truth::True,
            Truth::Unknown => Truth::Unknown,
        }
    }

    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Truth::False, _) | (_, Truth::False) => Truth::False,
            (Truth::True, Truth::True) => Truth::True,
            _ => Truth::Unknown,
        }
    }

    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Truth::True, _) | (_, Truth::True) => Truth::True,
            (Truth::False, Truth::False) => Truth::False,
            _ => Truth::Unknown,
        }
    }
}

#[derive(Debug, Clone)]
struct TableData {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
}

/// Execute a bound [`BoundStatement`] into a [`RecordBatch`].
pub fn execute_statement(
    stmt: &BoundStatement,
    ctx: &SqlExecContext<'_>,
) -> Result<RecordBatch, SqlError> {
    match stmt {
        BoundStatement::Explain(q) => {
            let plan_text = format_explain(q, ctx.store, ctx.params, ctx.row_budget);
            let mut rec = Record::new();
            rec.bind(
                "plan".to_string(),
                Value::Property(PropertyValue::String(plan_text)),
            );
            let mut batch = RecordBatch::new(vec!["plan".to_string()]);
            batch.push(rec);
            Ok(batch)
        }
        BoundStatement::Query(q) => {
            let empty_ctes = HashMap::new();
            let td = eval_query(q, ctx, &empty_ctes, None)?;
            Ok(table_data_to_record_batch(td))
        }
    }
}

fn table_data_to_record_batch(td: TableData) -> RecordBatch {
    let mut batch = RecordBatch::new(td.columns.clone());
    batch.records.reserve(td.rows.len());
    for row in td.rows {
        let mut rec = Record::new();
        for (col, val) in td.columns.iter().zip(row) {
            rec.bind(col.clone(), normalize_null(val));
        }
        batch.push(rec);
    }
    batch
}

fn eval_query(
    q: &BoundQuery,
    ctx: &SqlExecContext<'_>,
    inherited_ctes: &HashMap<String, TableData>,
    outer_row: Option<&SqlRow>,
) -> Result<TableData, SqlError> {
    ctx.check_deadline()?;
    let mut cte_results = inherited_ctes.clone();
    for cte in &q.ctes {
        let mut data = eval_query(&cte.query, ctx, &cte_results, outer_row)?;
        data.columns = cte.columns.clone();
        cte_results.insert(cte.name.to_ascii_lowercase(), data);
    }

    let mut td = match &q.body {
        // Not cut to the output columns yet: the rest are sort keys.
        BoundSetExpr::Select(sel) => eval_select(sel, ctx, &cte_results, outer_row)?,
        body => eval_set_expr(body, ctx, &cte_results, outer_row)?,
    };
    if !q.order_by.is_empty() {
        sort_rows(&mut td.rows, &q.order_by);
    }
    trim_to_output(&mut td);

    // Apply OFFSET and LIMIT
    if let Some(off) = q.offset {
        let off_usize = (off as usize).min(td.rows.len());
        td.rows.drain(0..off_usize);
    }
    if let Some(lim) = q.limit {
        td.rows.truncate(lim as usize);
    }
    Ok(td)
}

fn eval_set_expr(
    body: &BoundSetExpr,
    ctx: &SqlExecContext<'_>,
    ctes: &HashMap<String, TableData>,
    outer_row: Option<&SqlRow>,
) -> Result<TableData, SqlError> {
    match body {
        BoundSetExpr::Select(sel) => eval_select(sel, ctx, ctes, outer_row),
        BoundSetExpr::SetOperation {
            op,
            all,
            left,
            right,
            output_columns,
        } => {
            let l = eval_set_expr(left, ctx, ctes, outer_row)?;
            let r = eval_set_expr(right, ctx, ctes, outer_row)?;
            let rows = apply_set_operation(*op, *all, l.rows, r.rows);
            Ok(TableData {
                columns: output_columns.clone(),
                rows,
            })
        }
    }
}

fn apply_set_operation(
    op: SetOp,
    all: bool,
    left: Vec<Vec<Value>>,
    right: Vec<Vec<Value>>,
) -> Vec<Vec<Value>> {
    match op {
        SetOp::Union => {
            if all {
                let mut out = left;
                out.extend(right);
                out
            } else {
                let mut seen = HashSet::new();
                let mut out = Vec::new();
                for r in left.into_iter().chain(right) {
                    let key = canonical_row_key(&r);
                    if seen.insert(key) {
                        out.push(r);
                    }
                }
                out
            }
        }
        SetOp::Intersect => {
            if all {
                let mut right_counts: HashMap<Vec<CanonKey>, usize> = HashMap::new();
                for r in &right {
                    *right_counts.entry(canonical_row_key(r)).or_insert(0) += 1;
                }
                let mut out = Vec::new();
                for r in left {
                    let key = canonical_row_key(&r);
                    if let Some(c) = right_counts.get_mut(&key) {
                        if *c > 0 {
                            *c -= 1;
                            out.push(r);
                        }
                    }
                }
                out
            } else {
                let right_set: HashSet<Vec<CanonKey>> =
                    right.iter().map(|r| canonical_row_key(r)).collect();
                let mut seen = HashSet::new();
                let mut out = Vec::new();
                for r in left {
                    let key = canonical_row_key(&r);
                    if right_set.contains(&key) && seen.insert(key) {
                        out.push(r);
                    }
                }
                out
            }
        }
        SetOp::Except => {
            if all {
                let mut right_counts: HashMap<Vec<CanonKey>, usize> = HashMap::new();
                for r in &right {
                    *right_counts.entry(canonical_row_key(r)).or_insert(0) += 1;
                }
                let mut out = Vec::new();
                for r in left {
                    let key = canonical_row_key(&r);
                    if let Some(c) = right_counts.get_mut(&key) {
                        if *c > 0 {
                            *c -= 1;
                            continue;
                        }
                    }
                    out.push(r);
                }
                out
            } else {
                let right_set: HashSet<Vec<CanonKey>> =
                    right.iter().map(|r| canonical_row_key(r)).collect();
                let mut seen = HashSet::new();
                let mut out = Vec::new();
                for r in left {
                    let key = canonical_row_key(&r);
                    if !right_set.contains(&key) && seen.insert(key) {
                        out.push(r);
                    }
                }
                out
            }
        }
    }
}

/// Drop the sort-key columns that follow the declared output columns.
fn trim_to_output(td: &mut TableData) {
    let width = td.columns.len();
    for row in &mut td.rows {
        row.truncate(width);
    }
}

/// Evaluate a `SELECT`. Each row holds the output columns, then any sort keys the
/// binder appended for `ORDER BY`.
fn eval_select(
    sel: &BoundSelect,
    ctx: &SqlExecContext<'_>,
    ctes: &HashMap<String, TableData>,
    outer_row: Option<&SqlRow>,
) -> Result<TableData, SqlError> {
    ctx.check_deadline()?;
    let lowered = lower_select(sel, ctx.store, ctx.params);

    // Fast-path: `ADR-017` unique `_node_id` degree aggregate (`LogicalPlanNode::AdjacencyCountAggregate`)
    if let Some(adj) = &lowered.adjacency_degree_agg {
        return execute_adr017_degree_fast_path(adj, &sel.output_columns, ctx);
    }

    let node_scan_map: HashMap<String, &LoweredNodeScan> = lowered
        .node_scans
        .iter()
        .map(|ns| (ns.alias.to_ascii_lowercase(), ns))
        .collect();

    // 1. Evaluate `FROM` & `JOIN` clauses into `Vec<SqlRow>`
    let mut base_rows = if sel.from.is_empty() {
        vec![outer_row.cloned().unwrap_or_default()]
    } else {
        let mut acc: Option<Vec<SqlRow>> = None;
        for twj in &sel.from {
            let mut cur = scan_relation(&twj.relation, &node_scan_map, ctx, ctes, outer_row)?;
            let mut left_rels = vec![&twj.relation];
            for join in &twj.joins {
                let right = scan_relation(&join.relation, &node_scan_map, ctx, ctes, outer_row)?;
                cur = execute_join(
                    cur,
                    right,
                    &left_rels,
                    &join.relation,
                    join.join_type,
                    &join.constraint,
                    ctx,
                    ctes,
                    outer_row,
                )?;
                left_rels.push(&join.relation);
            }
            acc = Some(match acc {
                None => cur,
                Some(prev) => execute_cross_product(prev, cur, ctx)?,
            });
        }
        acc.unwrap_or_default()
            .into_iter()
            .map(|r| r.with_outer(outer_row))
            .collect()
    };

    // 2. Apply `WHERE` filter (3VL: keep only `Truth::True`)
    if let Some(where_expr) = &sel.selection {
        let mut filtered = Vec::with_capacity(base_rows.len());
        for row in base_rows {
            ctx.check_deadline()?;
            let val = eval_scalar_expr(where_expr, &row, ctx, ctes)?;
            if Truth::from_value(&val)? == Truth::True {
                filtered.push(row);
            }
        }
        base_rows = filtered;
    }

    // 3. `GROUP BY` / Aggregation + `HAVING`, window functions, projection
    // Note (`ADR-017` guard): non-unique property `GROUP BY` ALWAYS passes through this full
    // relational hash-group aggregator so rows from multiple nodes sharing a property value
    // are collapsed into one group.
    let mut rows = if !sel.group_by.is_empty() || sel.has_aggregates {
        evaluate_grouped_select(sel, base_rows, ctx, ctes, outer_row)?
    } else {
        evaluate_ungrouped_select(sel, base_rows, ctx, ctes)?
    };

    // 4. `SELECT DISTINCT`. The binder adds no sort key to a distinct select.
    if sel.distinct {
        let mut seen = HashSet::new();
        rows.retain(|vals| seen.insert(canonical_row_key(vals)));
    }

    Ok(TableData {
        columns: sel.output_columns.clone(),
        rows,
    })
}

fn execute_adr017_degree_fast_path(
    adj: &LoweredAdjacencyDegreeAgg,
    output_columns: &[String],
    ctx: &SqlExecContext<'_>,
) -> Result<TableData, SqlError> {
    let mut op = logical_to_physical(&adj.logical_plan);
    budget::enforce(&mut op, ctx.row_budget);
    let mut rows = Vec::new();
    while let Some(rec) = op
        .next(ctx.store)
        .map_err(|e| SqlError::from_exec_err(&e))?
    {
        ctx.check_deadline()?;
        let nid = match rec.get(&adj.node_alias) {
            Some(Value::Node(id, _)) | Some(Value::NodeRef(id)) => id.as_u64() as i64,
            _ => continue,
        };
        let deg = match rec.get(&adj.count_alias) {
            Some(Value::Property(PropertyValue::Integer(n))) => *n,
            _ => 0,
        };
        // SQL `INNER JOIN` includes only nodes with >= 1 incident edge of that type.
        if deg > 0 {
            rows.push(vec![
                Value::Property(PropertyValue::Integer(nid)),
                Value::Property(PropertyValue::Integer(deg)),
            ]);
        }
    }
    Ok(TableData {
        columns: output_columns.to_vec(),
        rows,
    })
}

fn scan_relation(
    rel: &BoundRelation,
    node_scan_map: &HashMap<String, &LoweredNodeScan>,
    ctx: &SqlExecContext<'_>,
    ctes: &HashMap<String, TableData>,
    outer_row: Option<&SqlRow>,
) -> Result<Vec<SqlRow>, SqlError> {
    ctx.check_deadline()?;
    match rel {
        BoundRelation::InfoSchemaTables { alias } => {
            let tables = ctx.catalog.all_tables();
            let mut out = Vec::with_capacity(tables.len());
            for t in tables {
                out.push(SqlRow {
                    cells: vec![
                        (
                            alias.clone(),
                            "table_catalog".to_string(),
                            Value::Property(PropertyValue::String("default".to_string())),
                        ),
                        (
                            alias.clone(),
                            "table_schema".to_string(),
                            Value::Property(PropertyValue::String("public".to_string())),
                        ),
                        (
                            alias.clone(),
                            "table_name".to_string(),
                            Value::Property(PropertyValue::String(t.table_name)),
                        ),
                        (
                            alias.clone(),
                            "table_type".to_string(),
                            Value::Property(PropertyValue::String(t.table_type.to_string())),
                        ),
                    ],
                    ..Default::default()
                });
            }
            Ok(out)
        }
        BoundRelation::InfoSchemaColumns { alias } => {
            let tables = ctx.catalog.all_tables();
            let mut out = Vec::new();
            for t in tables {
                for (idx, col) in t.columns.iter().enumerate() {
                    out.push(SqlRow {
                        cells: vec![
                            (
                                alias.clone(),
                                "table_catalog".to_string(),
                                Value::Property(PropertyValue::String("default".to_string())),
                            ),
                            (
                                alias.clone(),
                                "table_schema".to_string(),
                                Value::Property(PropertyValue::String("public".to_string())),
                            ),
                            (
                                alias.clone(),
                                "table_name".to_string(),
                                Value::Property(PropertyValue::String(t.table_name.clone())),
                            ),
                            (
                                alias.clone(),
                                "column_name".to_string(),
                                Value::Property(PropertyValue::String(col.name.clone())),
                            ),
                            (
                                alias.clone(),
                                "ordinal_position".to_string(),
                                Value::Property(PropertyValue::Integer((idx + 1) as i64)),
                            ),
                            (
                                alias.clone(),
                                "data_type".to_string(),
                                Value::Property(PropertyValue::String(col.sql_type.to_string())),
                            ),
                            (
                                alias.clone(),
                                "is_nullable".to_string(),
                                Value::Property(PropertyValue::String(
                                    if col.nullable { "YES" } else { "NO" }.to_string(),
                                )),
                            ),
                        ],
                        ..Default::default()
                    });
                }
            }
            Ok(out)
        }
        BoundRelation::CteRef {
            cte_name,
            alias,
            columns,
        } => {
            let Some(td) = ctes.get(cte_name) else {
                return Err(SqlError::new(
                    error_code::SEMANTIC,
                    format!("CTE '{cte_name}' was not found during execution"),
                ));
            };
            Ok(table_data_to_sql_rows(alias, columns, &td.rows))
        }
        BoundRelation::Subquery {
            query,
            alias,
            columns,
        } => {
            let td = eval_query(query, ctx, ctes, outer_row)?;
            Ok(table_data_to_sql_rows(alias, columns, &td.rows))
        }
        BoundRelation::NodeView {
            label,
            alias,
            columns,
        } => {
            let logical_plan = if let Some(ns) = node_scan_map.get(&alias.to_ascii_lowercase()) {
                ns.logical_plan.clone()
            } else {
                crate::query::executor::logical_plan::LogicalPlanNode::LabelScan {
                    variable: alias.clone(),
                    label: Some(label.clone()),
                }
            };
            let mut op = logical_to_physical(&logical_plan);
            budget::enforce(&mut op, ctx.row_budget);
            let mut rows = Vec::new();
            let alias_lower = alias.to_ascii_lowercase();
            while let Some(rec) = op
                .next(ctx.store)
                .map_err(|e| SqlError::from_exec_err(&e))?
            {
                ctx.check_deadline()?;
                let nid = match rec.get(alias) {
                    Some(Value::Node(id, _)) | Some(Value::NodeRef(id)) => *id,
                    _ => continue,
                };
                let mut props = ctx.store.node_properties_full(nid);
                let mut cells = Vec::with_capacity(columns.len());
                for col in columns {
                    if col.name == "_node_id" {
                        cells.push((
                            alias.clone(),
                            "_node_id".to_string(),
                            Value::Property(PropertyValue::Integer(nid.as_u64() as i64)),
                        ));
                    } else {
                        let val = props
                            .remove(&col.name)
                            .map(prop_to_val)
                            .unwrap_or(Value::Null);
                        cells.push((alias.clone(), col.name.clone(), val));
                    }
                }
                let mut node_ids = HashMap::with_capacity(1);
                node_ids.insert(alias_lower.clone(), nid);
                rows.push(SqlRow {
                    cells,
                    node_ids,
                    ..Default::default()
                });
            }
            Ok(rows)
        }
        BoundRelation::EdgeView {
            edge_type,
            alias,
            columns,
        } => {
            let edges = ctx.store.get_edges_by_type(edge_type);
            let mut rows = Vec::with_capacity(edges.len());
            let alias_lower = alias.to_ascii_lowercase();
            for edge in edges {
                ctx.check_deadline()?;
                let mut props = ctx.store.edge_properties_merged(edge.id);
                let mut cells = Vec::with_capacity(columns.len());
                for col in columns {
                    match col.name.as_str() {
                        "_edge_id" => cells.push((
                            alias.clone(),
                            "_edge_id".to_string(),
                            Value::Property(PropertyValue::Integer(edge.id.as_u64() as i64)),
                        )),
                        "_src_id" => cells.push((
                            alias.clone(),
                            "_src_id".to_string(),
                            Value::Property(PropertyValue::Integer(edge.source.as_u64() as i64)),
                        )),
                        "_dst_id" => cells.push((
                            alias.clone(),
                            "_dst_id".to_string(),
                            Value::Property(PropertyValue::Integer(edge.target.as_u64() as i64)),
                        )),
                        other => {
                            let val = props.remove(other).map(prop_to_val).unwrap_or(Value::Null);
                            cells.push((alias.clone(), col.name.clone(), val));
                        }
                    }
                }
                let mut edge_ids = HashMap::with_capacity(1);
                edge_ids.insert(alias_lower.clone(), edge.id);
                rows.push(SqlRow {
                    cells,
                    edge_ids,
                    ..Default::default()
                });
            }
            Ok(rows)
        }
        BoundRelation::GraphTable {
            spec,
            subgraph,
            alias,
            columns,
        } => {
            let planner = if let Some(sg) = subgraph {
                QueryPlanner::new().with_subgraph(Arc::clone(sg))
            } else if crate::query::graph_native_enabled() {
                QueryPlanner::with_config(PlannerConfig {
                    graph_native: true,
                    max_candidate_plans: 64,
                })
            } else {
                QueryPlanner::new()
            };
            let mut exec = QueryExecutor::with_planner(ctx.store, planner)
                .with_row_budget(ctx.row_budget)
                .with_params(ctx.params.clone());
            if let Some(dl) = ctx.deadline {
                exec = exec.with_deadline(dl);
            }
            let batch = exec
                .execute(&spec.gql_query)
                .map_err(|e| SqlError::from_exec_err(&e))?;

            let mut rows = Vec::with_capacity(batch.records.len());
            for rec in batch.records {
                let mut cells = Vec::with_capacity(spec.columns.len());
                for (idx, gt_col) in spec.columns.iter().enumerate() {
                    let out_name = columns
                        .get(idx)
                        .cloned()
                        .unwrap_or_else(|| gt_col.alias.clone());
                    let val = rec
                        .get(&gt_col.alias)
                        .cloned()
                        .map(normalize_null)
                        .unwrap_or(Value::Null);
                    cells.push((alias.clone(), out_name, val));
                }
                rows.push(SqlRow {
                    cells,
                    ..Default::default()
                });
            }
            Ok(rows)
        }
    }
}

fn table_data_to_sql_rows(alias: &str, columns: &[String], rows: &[Vec<Value>]) -> Vec<SqlRow> {
    rows.iter()
        .map(|vals| {
            let cells = columns
                .iter()
                .enumerate()
                .map(|(i, col)| {
                    (
                        alias.to_string(),
                        col.clone(),
                        vals.get(i).cloned().unwrap_or(Value::Null),
                    )
                })
                .collect();
            SqlRow {
                cells,
                ..Default::default()
            }
        })
        .collect()
}

fn execute_cross_product(
    left: Vec<SqlRow>,
    right: Vec<SqlRow>,
    ctx: &SqlExecContext<'_>,
) -> Result<Vec<SqlRow>, SqlError> {
    let expected = (left.len() as u64).saturating_mul(right.len() as u64);
    ctx.charge_amplified_rows(expected, "CrossJoin")?;
    let mut out = Vec::with_capacity(expected as usize);
    for l in &left {
        ctx.check_deadline()?;
        for r in &right {
            out.push(l.combine(r));
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn execute_join(
    left: Vec<SqlRow>,
    right: Vec<SqlRow>,
    left_rels: &[&BoundRelation],
    right_rel: &BoundRelation,
    join_type: SqlJoinType,
    constraint: &JoinConstraint,
    ctx: &SqlExecContext<'_>,
    ctes: &HashMap<String, TableData>,
    outer_row: Option<&SqlRow>,
) -> Result<Vec<SqlRow>, SqlError> {
    if join_type == SqlJoinType::Cross {
        return execute_cross_product(left, right, ctx);
    }

    // Attempt O(N + M) hash-join probe when the join condition is an equality on columns!
    if let Some((left_key_expr, right_key_expr, residual)) =
        extract_equi_join_keys(constraint, left_rels, right_rel.alias())
    {
        return execute_hash_join(
            left,
            right,
            left_rels,
            right_rel,
            join_type,
            &left_key_expr,
            &right_key_expr,
            residual.as_ref(),
            ctx,
            ctes,
            outer_row,
        );
    }

    // Nested-loop fallback with row-budget enforcement and full 3VL support
    let left_null = SqlRow::null_padded(left_rels);
    let right_null = SqlRow::null_padded(&[right_rel]);
    let mut right_matched = vec![false; right.len()];
    let mut out = Vec::new();
    let mut produced = 0u64;

    for l in &left {
        ctx.check_deadline()?;
        let mut l_matched = false;
        for (ri, r) in right.iter().enumerate() {
            ctx.check_deadline()?;
            let combined = l.combine(r);
            let matches = match constraint {
                JoinConstraint::On(pred) => {
                    join_predicate_holds(pred, &combined, outer_row, ctx, ctes)?
                }
                // The binder turns `USING` into `ON`.
                JoinConstraint::Using(_) | JoinConstraint::None => true,
            };
            if matches {
                produced += 1;
                ctx.charge_amplified_rows(produced, "NestedLoopJoin")?;
                l_matched = true;
                right_matched[ri] = true;
                out.push(combined);
            }
        }
        if !l_matched && matches!(join_type, SqlJoinType::LeftOuter | SqlJoinType::FullOuter) {
            out.push(l.combine(&right_null));
        }
    }

    if matches!(join_type, SqlJoinType::RightOuter | SqlJoinType::FullOuter) {
        for (ri, r) in right.iter().enumerate() {
            if !right_matched[ri] {
                out.push(left_null.combine(r));
            }
        }
    }

    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn execute_hash_join(
    left: Vec<SqlRow>,
    right: Vec<SqlRow>,
    left_rels: &[&BoundRelation],
    right_rel: &BoundRelation,
    join_type: SqlJoinType,
    left_key_expr: &SqlExpr,
    right_key_expr: &SqlExpr,
    residual: Option<&SqlExpr>,
    ctx: &SqlExecContext<'_>,
    ctes: &HashMap<String, TableData>,
    outer_row: Option<&SqlRow>,
) -> Result<Vec<SqlRow>, SqlError> {
    let mut right_buckets: HashMap<CanonKey, Vec<usize>> = HashMap::with_capacity(right.len());
    for (ri, r) in right.iter().enumerate() {
        let kval = eval_scalar_expr(right_key_expr, r, ctx, ctes)?;
        // In SQL `JOIN ON a.k = b.k`, `NULL = NULL` is `UNKNOWN` (never matches).
        if !is_sql_null(&kval) {
            right_buckets
                .entry(CanonKey::from_value(&kval))
                .or_default()
                .push(ri);
        }
    }

    let left_null = SqlRow::null_padded(left_rels);
    let right_null = SqlRow::null_padded(&[right_rel]);
    let mut right_matched = vec![false; right.len()];
    let mut out = Vec::new();
    let mut produced = 0u64;

    for l in &left {
        ctx.check_deadline()?;
        let mut l_matched = false;
        let lval = eval_scalar_expr(left_key_expr, l, ctx, ctes)?;
        if !is_sql_null(&lval) {
            if let Some(indices) = right_buckets.get(&CanonKey::from_value(&lval)) {
                for &ri in indices {
                    let r = &right[ri];
                    let combined = l.combine(r);
                    let pass = match residual {
                        None => true,
                        Some(pred) => {
                            ctx.check_deadline()?;
                            join_predicate_holds(pred, &combined, outer_row, ctx, ctes)?
                        }
                    };
                    if pass {
                        produced += 1;
                        ctx.charge_amplified_rows(produced, "HashJoin")?;
                        l_matched = true;
                        right_matched[ri] = true;
                        out.push(combined);
                    }
                }
            }
        }
        if !l_matched && matches!(join_type, SqlJoinType::LeftOuter | SqlJoinType::FullOuter) {
            out.push(l.combine(&right_null));
        }
    }

    if matches!(join_type, SqlJoinType::RightOuter | SqlJoinType::FullOuter) {
        for (ri, r) in right.iter().enumerate() {
            if !right_matched[ri] {
                out.push(left_null.combine(r));
            }
        }
    }

    Ok(out)
}

fn join_predicate_holds(
    pred: &SqlExpr,
    combined: &SqlRow,
    outer_row: Option<&SqlRow>,
    ctx: &SqlExecContext<'_>,
    ctes: &HashMap<String, TableData>,
) -> Result<bool, SqlError> {
    let v = match outer_row {
        Some(_) => eval_scalar_expr(pred, &combined.clone().with_outer(outer_row), ctx, ctes)?,
        None => eval_scalar_expr(pred, combined, ctx, ctes)?,
    };
    Ok(Truth::from_value(&v)? == Truth::True)
}

/// Split `ON` into a left key, a right key and what is left to check per match.
fn extract_equi_join_keys(
    constraint: &JoinConstraint,
    left_rels: &[&BoundRelation],
    right_alias: &str,
) -> Option<(SqlExpr, SqlExpr, Option<SqlExpr>)> {
    match constraint {
        JoinConstraint::On(expr) => split_equi_on(expr, left_rels, right_alias),
        _ => None,
    }
}

fn split_equi_on(
    expr: &SqlExpr,
    left_rels: &[&BoundRelation],
    right_alias: &str,
) -> Option<(SqlExpr, SqlExpr, Option<SqlExpr>)> {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: SqlBinaryOp::Eq,
            right,
        } => {
            if expr_mentions_only_right(right, right_alias)
                && expr_reads_only(left, left_rels)
            {
                Some(((**left).clone(), (**right).clone(), None))
            } else if expr_mentions_only_right(left, right_alias)
                && expr_reads_only(right, left_rels)
            {
                Some(((**right).clone(), (**left).clone(), None))
            } else {
                None
            }
        }
        SqlExpr::BinaryOp {
            left,
            op: SqlBinaryOp::And,
            right,
        } => {
            if let Some((lk, rk, res)) = split_equi_on(left, left_rels, right_alias) {
                let merged_res = match res {
                    None => (**right).clone(),
                    Some(prev) => SqlExpr::BinaryOp {
                        left: Box::new(prev),
                        op: SqlBinaryOp::And,
                        right: right.clone(),
                    },
                };
                Some((lk, rk, Some(merged_res)))
            } else if let Some((lk, rk, res)) = split_equi_on(right, left_rels, right_alias) {
                let merged_res = match res {
                    None => (**left).clone(),
                    Some(prev) => SqlExpr::BinaryOp {
                        left: left.clone(),
                        op: SqlBinaryOp::And,
                        right: Box::new(prev),
                    },
                };
                Some((lk, rk, Some(merged_res)))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn expr_mentions_only_right(expr: &SqlExpr, right_alias: &str) -> bool {
    match expr {
        SqlExpr::CompoundIdentifier(q, _) => q.eq_ignore_ascii_case(right_alias),
        _ => false,
    }
}

/// Whether `expr` can be evaluated on a row of `rels` alone. A column of an
/// enclosing query or a subquery cannot, and goes through the nested loop.
fn expr_reads_only(expr: &SqlExpr, rels: &[&BoundRelation]) -> bool {
    match expr {
        SqlExpr::CompoundIdentifier(q, _) => {
            rels.iter().any(|r| r.alias().eq_ignore_ascii_case(q))
        }
        SqlExpr::BoundSubquery { .. } => false,
        other => other.children().into_iter().all(|c| expr_reads_only(c, rels)),
    }
}

fn evaluate_ungrouped_select(
    sel: &BoundSelect,
    mut rows: Vec<SqlRow>,
    ctx: &SqlExecContext<'_>,
    ctes: &HashMap<String, TableData>,
) -> Result<Vec<Vec<Value>>, SqlError> {
    evaluate_windows(&sel.windows, &mut rows, ctx, ctes)?;
    rows.iter()
        .map(|row| {
            ctx.check_deadline()?;
            sel.projection
                .iter()
                .map(|e| eval_scalar_expr(e, row, ctx, ctes))
                .collect()
        })
        .collect()
}

fn evaluate_grouped_select(
    sel: &BoundSelect,
    rows: Vec<SqlRow>,
    ctx: &SqlExecContext<'_>,
    ctes: &HashMap<String, TableData>,
    outer_row: Option<&SqlRow>,
) -> Result<Vec<Vec<Value>>, SqlError> {
    // Partition `rows` into ordered groups; in SQL `GROUP BY`, `NULL` equals `NULL`!
    let mut group_index: HashMap<Vec<CanonKey>, usize> = HashMap::new();
    let mut groups: Vec<(Vec<Value>, Vec<SqlRow>)> = Vec::new();

    if sel.group_by.is_empty() {
        // Global aggregate (`SELECT COUNT(*) FROM ...`): always produces 1 group even if `rows` is empty!
        groups.push((Vec::new(), rows));
    } else {
        for row in rows {
            ctx.check_deadline()?;
            let mut key_vals = Vec::with_capacity(sel.group_by.len());
            for gexpr in &sel.group_by {
                key_vals.push(eval_scalar_expr(gexpr, &row, ctx, ctes)?);
            }
            let canon = canonical_row_key(&key_vals);
            if let Some(&idx) = group_index.get(&canon) {
                groups[idx].1.push(row);
            } else {
                let idx = groups.len();
                group_index.insert(canon, idx);
                groups.push((key_vals, vec![row]));
            }
        }
    }

    // One row per group stands for it. The binder has checked that nothing but
    // grouped and enclosing-query columns is read from it.
    let mut kept = Vec::with_capacity(groups.len());
    let mut reps = Vec::with_capacity(groups.len());
    for (key_vals, rows) in groups {
        ctx.check_deadline()?;
        let rep = rows
            .first()
            .cloned()
            .unwrap_or_else(|| outer_row.cloned().unwrap_or_default());
        if let Some(having) = &sel.having {
            let v = eval_group_expr(having, &sel.group_by, &key_vals, &rows, &rep, ctx, ctes)?;
            if Truth::from_value(&v)? != Truth::True {
                continue;
            }
        }
        kept.push((key_vals, rows));
        reps.push(rep);
    }

    evaluate_windows(&sel.windows, &mut reps, ctx, ctes)?;

    kept.iter()
        .zip(&reps)
        .map(|((key_vals, rows), rep)| {
            ctx.check_deadline()?;
            sel.projection
                .iter()
                .map(|e| eval_group_expr(e, &sel.group_by, key_vals, rows, rep, ctx, ctes))
                .collect()
        })
        .collect()
}

fn eval_group_expr(
    expr: &SqlExpr,
    group_exprs: &[SqlExpr],
    group_vals: &[Value],
    group_rows: &[SqlRow],
    rep_row: &SqlRow,
    ctx: &SqlExecContext<'_>,
    ctes: &HashMap<String, TableData>,
) -> Result<Value, SqlError> {
    // Direct match against a `GROUP BY` expression
    for (ge, gv) in group_exprs.iter().zip(group_vals.iter()) {
        if format!("{ge:?}") == format!("{expr:?}") {
            return Ok(gv.clone());
        }
    }

    match expr {
        SqlExpr::Function {
            name,
            args,
            distinct,
            filter,
            over: None,
        } if is_aggregate_function_name(&name.to_ascii_uppercase()) => {
            eval_aggregate_function(
                &name.to_ascii_uppercase(),
                args,
                *distinct,
                filter.as_deref(),
                &group_rows.iter().collect::<Vec<_>>(),
                ctx,
                ctes,
            )
        }
        SqlExpr::UnaryOp { op, expr: inner } => {
            let v = eval_group_expr(inner, group_exprs, group_vals, group_rows, rep_row, ctx, ctes)?;
            apply_unary_op(*op, v)
        }
        SqlExpr::BinaryOp { left, op, right } => {
            let lv = eval_group_expr(left, group_exprs, group_vals, group_rows, rep_row, ctx, ctes)?;
            let rv = eval_group_expr(right, group_exprs, group_vals, group_rows, rep_row, ctx, ctes)?;
            apply_binary_op(*op, lv, rv)
        }
        SqlExpr::IsNull { expr: inner, negated } => {
            let v = eval_group_expr(inner, group_exprs, group_vals, group_rows, rep_row, ctx, ctes)?;
            let res = if *negated { !is_sql_null(&v) } else { is_sql_null(&v) };
            Ok(Value::Property(PropertyValue::Boolean(res)))
        }
        SqlExpr::IsBool {
            expr: inner,
            val,
            negated,
        } => {
            let v = eval_group_expr(inner, group_exprs, group_vals, group_rows, rep_row, ctx, ctes)?;
            let is_match = matches!(v, Value::Property(PropertyValue::Boolean(b)) if b == *val);
            let res = if *negated { !is_match } else { is_match };
            Ok(Value::Property(PropertyValue::Boolean(res)))
        }
        SqlExpr::Between {
            expr: target,
            low,
            high,
            negated,
        } => {
            let tv = eval_group_expr(target, group_exprs, group_vals, group_rows, rep_row, ctx, ctes)?;
            let lv = eval_group_expr(low, group_exprs, group_vals, group_rows, rep_row, ctx, ctes)?;
            let hv = eval_group_expr(high, group_exprs, group_vals, group_rows, rep_row, ctx, ctes)?;
            eval_between_values(tv, lv, hv, *negated)
        }
        SqlExpr::InList {
            expr: target,
            list,
            negated,
        } => {
            let tv = eval_group_expr(target, group_exprs, group_vals, group_rows, rep_row, ctx, ctes)?;
            let mut lvals = Vec::with_capacity(list.len());
            for item in list {
                lvals.push(eval_group_expr(
                    item,
                    group_exprs,
                    group_vals,
                    group_rows,
                    rep_row,
                    ctx,
                    ctes,
                )?);
            }
            Ok(eval_in_values(&tv, &lvals, *negated).to_value())
        }
        SqlExpr::Case {
            operand,
            conditions,
            else_result,
        } => {
            let op_val = match operand {
                Some(o) => Some(eval_group_expr(
                    o,
                    group_exprs,
                    group_vals,
                    group_rows,
                    rep_row,
                    ctx,
                    ctes,
                )?),
                None => None,
            };
            for (cond, res) in conditions {
                let cval = eval_group_expr(
                    cond,
                    group_exprs,
                    group_vals,
                    group_rows,
                    rep_row,
                    ctx,
                    ctes,
                )?;
                let matched = match &op_val {
                    Some(ov) => compare_values_3vl(ov, &cval) == Some(Ordering::Equal),
                    None => Truth::from_value(&cval)? == Truth::True,
                };
                if matched {
                    return eval_group_expr(
                        res,
                        group_exprs,
                        group_vals,
                        group_rows,
                        rep_row,
                        ctx,
                        ctes,
                    );
                }
            }
            match else_result {
                Some(el) => eval_group_expr(
                    el,
                    group_exprs,
                    group_vals,
                    group_rows,
                    rep_row,
                    ctx,
                    ctes,
                ),
                None => Ok(Value::Null),
            }
        }
        SqlExpr::Cast {
            expr: inner,
            target_type,
        } => {
            let v = eval_group_expr(inner, group_exprs, group_vals, group_rows, rep_row, ctx, ctes)?;
            apply_cast(v, *target_type)
        }
        SqlExpr::Function {
            name,
            args,
            over: None,
            ..
        } => {
            let mut avals = Vec::with_capacity(args.len());
            for a in args {
                avals.push(eval_group_expr(
                    a,
                    group_exprs,
                    group_vals,
                    group_rows,
                    rep_row,
                    ctx,
                    ctes,
                )?);
            }
            apply_scalar_function(&name.to_ascii_uppercase(), avals)
        }
        _ => eval_scalar_expr(expr, rep_row, ctx, ctes),
    }
}

fn eval_aggregate_function(
    upper_name: &str,
    args: &[SqlExpr],
    distinct: bool,
    filter: Option<&SqlExpr>,
    group_rows: &[&SqlRow],
    ctx: &SqlExecContext<'_>,
    ctes: &HashMap<String, TableData>,
) -> Result<Value, SqlError> {
    if upper_name == "COUNT" && args.len() == 1 && matches!(args[0], SqlExpr::Wildcard) {
        let mut cnt = 0i64;
        for r in group_rows {
            if let Some(f) = filter {
                let fv = eval_scalar_expr(f, r, ctx, ctes)?;
                if Truth::from_value(&fv)? != Truth::True {
                    continue;
                }
            }
            cnt += 1;
        }
        return Ok(Value::Property(PropertyValue::Integer(cnt)));
    }

    if args.is_empty() {
        return Err(SqlError::new(
            error_code::BAD_ARGUMENT,
            format!("aggregate '{upper_name}' requires at least 1 argument"),
        ));
    }

    let mut seen_distinct = HashSet::new();
    let mut non_null_vals = Vec::new();
    let mut extra_sep: Option<String> = None;
    if upper_name == "STRING_AGG" && args.len() >= 2 {
        if let Some(first_row) = group_rows.first() {
            if let Value::Property(PropertyValue::String(s)) =
                eval_scalar_expr(&args[1], first_row, ctx, ctes)?
            {
                extra_sep = Some(s);
            }
        }
    }

    for r in group_rows {
        ctx.check_deadline()?;
        if let Some(f) = filter {
            let fv = eval_scalar_expr(f, r, ctx, ctes)?;
            if Truth::from_value(&fv)? != Truth::True {
                continue;
            }
        }
        let v = eval_scalar_expr(&args[0], r, ctx, ctes)?;
        if is_sql_null(&v) {
            continue;
        }
        if distinct && !seen_distinct.insert(CanonKey::from_value(&v)) {
            continue;
        }
        non_null_vals.push(v);
    }

    match upper_name {
        "COUNT" => Ok(Value::Property(PropertyValue::Integer(
            non_null_vals.len() as i64,
        ))),
        "SUM" => {
            if non_null_vals.is_empty() {
                return Ok(Value::Null);
            }
            let mut int_sum: i128 = 0;
            let mut float_sum: f64 = 0.0;
            let mut has_float = false;
            for v in non_null_vals {
                match v {
                    Value::Property(PropertyValue::Integer(i)) => {
                        int_sum += i as i128;
                        float_sum += i as f64;
                    }
                    Value::Property(PropertyValue::Float(f)) => {
                        has_float = true;
                        float_sum += f;
                    }
                    other => {
                        return Err(SqlError::new(
                            error_code::TYPE_MISMATCH,
                            format!("SUM requires numeric inputs, got {other:?}"),
                        ))
                    }
                }
            }
            if has_float {
                Ok(Value::Property(PropertyValue::Float(float_sum)))
            } else {
                let clamped = i64::try_from(int_sum).map_err(|_| {
                    SqlError::new(error_code::RUNTIME, "SUM integer overflow exceeds i64")
                })?;
                Ok(Value::Property(PropertyValue::Integer(clamped)))
            }
        }
        "AVG" => {
            if non_null_vals.is_empty() {
                return Ok(Value::Null);
            }
            let n = non_null_vals.len() as f64;
            let mut sum = 0.0f64;
            for v in non_null_vals {
                match v {
                    Value::Property(PropertyValue::Integer(i)) => sum += i as f64,
                    Value::Property(PropertyValue::Float(f)) => sum += f,
                    other => {
                        return Err(SqlError::new(
                            error_code::TYPE_MISMATCH,
                            format!("AVG requires numeric inputs, got {other:?}"),
                        ))
                    }
                }
            }
            Ok(Value::Property(PropertyValue::Float(sum / n)))
        }
        "MIN" => {
            let mut best: Option<Value> = None;
            for v in non_null_vals {
                best = Some(match best {
                    None => v,
                    Some(cur) => {
                        if compare_values_total(&v, &cur) == Ordering::Less {
                            v
                        } else {
                            cur
                        }
                    }
                });
            }
            Ok(best.unwrap_or(Value::Null))
        }
        "MAX" => {
            let mut best: Option<Value> = None;
            for v in non_null_vals {
                best = Some(match best {
                    None => v,
                    Some(cur) => {
                        if compare_values_total(&v, &cur) == Ordering::Greater {
                            v
                        } else {
                            cur
                        }
                    }
                });
            }
            Ok(best.unwrap_or(Value::Null))
        }
        "ARRAY_AGG" | "COLLECT" => Ok(Value::List(non_null_vals)),
        "STRING_AGG" => {
            if non_null_vals.is_empty() {
                return Ok(Value::Null);
            }
            let sep = extra_sep.unwrap_or_else(|| ",".to_string());
            let parts: Vec<String> = non_null_vals.iter().map(value_to_string).collect();
            Ok(Value::Property(PropertyValue::String(parts.join(&sep))))
        }
        _ => Err(SqlError::new(
            error_code::UNKNOWN_FUNCTION,
            format!("unsupported aggregate function '{upper_name}'"),
        )),
    }
}

/// Fill `windows` of every row, one value per window function.
fn evaluate_windows(
    windows: &[SqlExpr],
    rows: &mut [SqlRow],
    ctx: &SqlExecContext<'_>,
    ctes: &HashMap<String, TableData>,
) -> Result<(), SqlError> {
    for w in windows {
        let SqlExpr::Function {
            name,
            args,
            distinct,
            filter,
            over: Some(spec),
        } = w
        else {
            continue;
        };
        let values = compute_window(
            &name.to_ascii_uppercase(),
            args,
            *distinct,
            filter.as_deref(),
            spec,
            rows,
            ctx,
            ctes,
        )?;
        for (row, v) in rows.iter_mut().zip(values) {
            row.windows.push(v);
        }
    }
    Ok(())
}

/// One window function's value for each of `rows`, in their order.
#[allow(clippy::too_many_arguments)]
fn compute_window(
    upper_name: &str,
    args: &[SqlExpr],
    distinct: bool,
    filter: Option<&SqlExpr>,
    win: &WindowSpec,
    rows: &[SqlRow],
    ctx: &SqlExecContext<'_>,
    ctes: &HashMap<String, TableData>,
) -> Result<Vec<Value>, SqlError> {
    let mut out = vec![Value::Null; rows.len()];

    // Partition row indices by `PARTITION BY`
    let mut partitions: HashMap<Vec<CanonKey>, Vec<usize>> = HashMap::new();
    for (idx, row) in rows.iter().enumerate() {
        ctx.check_deadline()?;
        let mut pvals = Vec::with_capacity(win.partition_by.len());
        for pexpr in &win.partition_by {
            pvals.push(eval_scalar_expr(pexpr, row, ctx, ctes)?);
        }
        partitions
            .entry(canonical_row_key(&pvals))
            .or_default()
            .push(idx);
    }

    for indices in partitions.into_values() {
        // Compute order keys for each row in this partition
        let mut keyed: Vec<(usize, Vec<Value>)> = Vec::with_capacity(indices.len());
        for ri in indices {
            let mut ovals = Vec::with_capacity(win.order_by.len());
            for o in &win.order_by {
                ovals.push(eval_scalar_expr(&o.expr, &rows[ri], ctx, ctes)?);
            }
            keyed.push((ri, ovals));
        }
        keyed.sort_by(|a, b| compare_order_tuples(&a.1, &b.1, &win.order_by));

        // Walk runs of peers (rows with equal `ORDER BY` keys; without `ORDER BY`
        // the whole partition). The frame is standard SQL's `RANGE BETWEEN UNBOUNDED
        // PRECEDING AND CURRENT ROW`, so every peer has the same value.
        let mut start = 0usize;
        let mut dense = 0i64;
        while start < keyed.len() {
            ctx.check_deadline()?;
            let peers = canonical_row_key(&keyed[start].1);
            let mut end = start + 1;
            while end < keyed.len() && canonical_row_key(&keyed[end].1) == peers {
                end += 1;
            }
            dense += 1;
            let shared = match upper_name {
                "ROW_NUMBER" => None,
                "RANK" => Some(int_value(start as i64 + 1)),
                "DENSE_RANK" => Some(int_value(dense)),
                _ => {
                    let frame: Vec<&SqlRow> = keyed[..end].iter().map(|(ri, _)| &rows[*ri]).collect();
                    Some(eval_aggregate_function(
                        upper_name, args, distinct, filter, &frame, ctx, ctes,
                    )?)
                }
            };
            for (pos, (ri, _)) in keyed.iter().enumerate().take(end).skip(start) {
                out[*ri] = shared.clone().unwrap_or_else(|| int_value(pos as i64 + 1));
            }
            start = end;
        }
    }
    Ok(out)
}

fn int_value(n: i64) -> Value {
    Value::Property(PropertyValue::Integer(n))
}

/// Sort `rows` by the 1-based column positions in `order_by`.
fn sort_rows(rows: &mut Vec<Vec<Value>>, order_by: &[OrderByItem]) {
    let mut keyed: Vec<(Vec<Value>, Vec<Value>)> = std::mem::take(rows)
        .into_iter()
        .map(|row| {
            let key = order_by
                .iter()
                .map(|item| match item.expr {
                    SqlExpr::Int(pos) => row.get(pos as usize - 1).cloned().unwrap_or(Value::Null),
                    _ => Value::Null,
                })
                .collect();
            (key, row)
        })
        .collect();
    keyed.sort_by(|a, b| compare_order_tuples(&a.0, &b.0, order_by));
    rows.extend(keyed.into_iter().map(|(_, row)| row));
}

fn compare_order_tuples(a: &[Value], b: &[Value], specs: &[OrderByItem]) -> Ordering {
    for (i, spec) in specs.iter().enumerate() {
        let va = &a[i];
        let vb = &b[i];
        let a_null = is_sql_null(va);
        let b_null = is_sql_null(vb);
        if a_null && b_null {
            continue;
        }
        // SQL standard defaults (`ADR-044` §3.2): `ASC -> NULLS LAST`, `DESC -> NULLS FIRST`.
        let nulls_first = spec.nulls_first.unwrap_or(!spec.asc);
        if a_null {
            return if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }
        if b_null {
            return if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            };
        }
        let ord = compare_values_total(va, vb);
        if ord != Ordering::Equal {
            return if spec.asc { ord } else { ord.reverse() };
        }
    }
    Ordering::Equal
}

// ---- Scalar & Subquery Expression Evaluator ----

fn eval_scalar_expr(
    expr: &SqlExpr,
    row: &SqlRow,
    ctx: &SqlExecContext<'_>,
    ctes: &HashMap<String, TableData>,
) -> Result<Value, SqlError> {
    match expr {
        SqlExpr::Null => Ok(Value::Null),
        SqlExpr::Bool(b) => Ok(Value::Property(PropertyValue::Boolean(*b))),
        SqlExpr::Int(n) => Ok(Value::Property(PropertyValue::Integer(*n))),
        SqlExpr::Float(f) => Ok(Value::Property(PropertyValue::Float(*f))),
        SqlExpr::Str(s) => Ok(Value::Property(PropertyValue::String(s.clone()))),
        SqlExpr::Parameter(p) => match ctx.params.get(p) {
            Some(pv) => Ok(prop_to_val(pv.clone())),
            None => Err(SqlError::new(
                error_code::VARIABLE_NOT_BOUND,
                format!("missing bound SQL parameter '${p}'"),
            )),
        },
        SqlExpr::WindowRef(i) => Ok(row.windows.get(*i).cloned().unwrap_or(Value::Null)),
        SqlExpr::Identifier(_)
        | SqlExpr::InSubquery { .. }
        | SqlExpr::Exists { .. }
        | SqlExpr::ScalarSubquery(_) => Err(SqlError::new(
            error_code::PLANNING,
            format!("SQL expression was not bound: {expr:?}"),
        )),
        SqlExpr::CompoundIdentifier(qual, col) => row
            .lookup_qualified(qual, col, ctx.store)
            .ok_or_else(|| {
                SqlError::new(
                    error_code::VARIABLE_NOT_BOUND,
                    format!("unknown column `{qual}.{col}`"),
                )
            }),
        SqlExpr::Wildcard => Err(SqlError::new(
            error_code::SYNTAX,
            "`*` is not valid as a standalone scalar expression",
        )),
        SqlExpr::UnaryOp { op, expr: inner } => {
            let v = eval_scalar_expr(inner, row, ctx, ctes)?;
            apply_unary_op(*op, v)
        }
        SqlExpr::BinaryOp { left, op, right } => {
            // Short-circuit 3VL `AND` / `OR`
            if *op == SqlBinaryOp::And {
                let lt = Truth::from_value(&eval_scalar_expr(left, row, ctx, ctes)?)?;
                if lt == Truth::False {
                    return Ok(Truth::False.to_value());
                }
                let rt = Truth::from_value(&eval_scalar_expr(right, row, ctx, ctes)?)?;
                return Ok(lt.and(rt).to_value());
            }
            if *op == SqlBinaryOp::Or {
                let lt = Truth::from_value(&eval_scalar_expr(left, row, ctx, ctes)?)?;
                if lt == Truth::True {
                    return Ok(Truth::True.to_value());
                }
                let rt = Truth::from_value(&eval_scalar_expr(right, row, ctx, ctes)?)?;
                return Ok(lt.or(rt).to_value());
            }
            let lv = eval_scalar_expr(left, row, ctx, ctes)?;
            let rv = eval_scalar_expr(right, row, ctx, ctes)?;
            apply_binary_op(*op, lv, rv)
        }
        SqlExpr::IsNull {
            expr: inner,
            negated,
        } => {
            let v = eval_scalar_expr(inner, row, ctx, ctes)?;
            let res = if *negated {
                !is_sql_null(&v)
            } else {
                is_sql_null(&v)
            };
            Ok(Value::Property(PropertyValue::Boolean(res)))
        }
        SqlExpr::IsBool {
            expr: inner,
            val,
            negated,
        } => {
            let v = eval_scalar_expr(inner, row, ctx, ctes)?;
            let is_match = matches!(v, Value::Property(PropertyValue::Boolean(b)) if b == *val);
            let res = if *negated { !is_match } else { is_match };
            Ok(Value::Property(PropertyValue::Boolean(res)))
        }
        SqlExpr::InList {
            expr: target,
            list,
            negated,
        } => {
            let tv = eval_scalar_expr(target, row, ctx, ctes)?;
            let mut lvals = Vec::with_capacity(list.len());
            for item in list {
                lvals.push(eval_scalar_expr(item, row, ctx, ctes)?);
            }
            Ok(eval_in_values(&tv, &lvals, *negated).to_value())
        }
        SqlExpr::BoundSubquery {
            kind,
            query,
            negated,
            ..
        } => {
            // Evaluated first, so an error in it does not depend on the subquery.
            let target = match kind {
                SubqueryKind::In(target) => Some(eval_scalar_expr(target, row, ctx, ctes)?),
                _ => None,
            };
            let td = eval_query(query, ctx, ctes, Some(row))?;
            if let Some(target) = target {
                let list: Vec<Value> = td.rows.into_iter().flatten().collect();
                return Ok(eval_in_values(&target, &list, *negated).to_value());
            }
            if matches!(kind, SubqueryKind::Exists) {
                return Ok(Value::Property(PropertyValue::Boolean(
                    td.rows.is_empty() == *negated,
                )));
            }
            if td.rows.len() > 1 {
                return Err(SqlError::new(
                    error_code::RUNTIME,
                    format!(
                        "scalar subquery returned {} rows (expected at most 1)",
                        td.rows.len()
                    ),
                ));
            }
            Ok(td.rows.into_iter().flatten().next().unwrap_or(Value::Null))
        }
        SqlExpr::Between {
            expr: target,
            low,
            high,
            negated,
        } => {
            let tv = eval_scalar_expr(target, row, ctx, ctes)?;
            let lv = eval_scalar_expr(low, row, ctx, ctes)?;
            let hv = eval_scalar_expr(high, row, ctx, ctes)?;
            eval_between_values(tv, lv, hv, *negated)
        }
        SqlExpr::Like {
            expr: target,
            pattern,
            case_insensitive,
            negated,
        } => {
            let tv = eval_scalar_expr(target, row, ctx, ctes)?;
            let pv = eval_scalar_expr(pattern, row, ctx, ctes)?;
            if is_sql_null(&tv) || is_sql_null(&pv) {
                return Ok(Value::Null);
            }
            let s = value_to_string(&tv);
            let pat = value_to_string(&pv);
            let matched = sql_like_match(&s, &pat, *case_insensitive);
            let res = if *negated { !matched } else { matched };
            Ok(Value::Property(PropertyValue::Boolean(res)))
        }
        SqlExpr::Case {
            operand,
            conditions,
            else_result,
        } => {
            let op_val = match operand {
                Some(o) => Some(eval_scalar_expr(o, row, ctx, ctes)?),
                None => None,
            };
            for (cond, res) in conditions {
                let cval = eval_scalar_expr(cond, row, ctx, ctes)?;
                let matched = match &op_val {
                    Some(ov) => compare_values_3vl(ov, &cval) == Some(Ordering::Equal),
                    None => Truth::from_value(&cval)? == Truth::True,
                };
                if matched {
                    return eval_scalar_expr(res, row, ctx, ctes);
                }
            }
            match else_result {
                Some(el) => eval_scalar_expr(el, row, ctx, ctes),
                None => Ok(Value::Null),
            }
        }
        SqlExpr::Cast {
            expr: inner,
            target_type,
        } => {
            let v = eval_scalar_expr(inner, row, ctx, ctes)?;
            apply_cast(v, *target_type)
        }
        SqlExpr::Extract { field, expr: inner } => {
            let v = eval_scalar_expr(inner, row, ctx, ctes)?;
            apply_extract(field, v)
        }
        SqlExpr::Function {
            name,
            args,
            over: None,
            ..
        } => {
            let mut avals = Vec::with_capacity(args.len());
            for a in args {
                avals.push(eval_scalar_expr(a, row, ctx, ctes)?);
            }
            apply_scalar_function(&name.to_ascii_uppercase(), avals)
        }
        // The binder moves these to `BoundSelect::windows`.
        SqlExpr::Function { over: Some(_), .. } => Err(SqlError::new(
            error_code::AGGREGATE_MISUSE,
            "window function is not allowed here",
        )),
    }
}

fn apply_unary_op(op: SqlUnaryOp, v: Value) -> Result<Value, SqlError> {
    match op {
        SqlUnaryOp::Not => Ok(Truth::from_value(&v)?.not().to_value()),
        SqlUnaryOp::Plus => {
            if is_sql_null(&v) {
                return Ok(Value::Null);
            }
            match v {
                Value::Property(PropertyValue::Integer(_))
                | Value::Property(PropertyValue::Float(_)) => Ok(v),
                other => Err(SqlError::new(
                    error_code::TYPE_MISMATCH,
                    format!("unary '+' requires numeric operand, got {other:?}"),
                )),
            }
        }
        SqlUnaryOp::Minus => {
            if is_sql_null(&v) {
                return Ok(Value::Null);
            }
            match v {
                Value::Property(PropertyValue::Integer(i)) => {
                    Ok(int_value(i.checked_neg().ok_or_else(|| {
                        SqlError::new(error_code::RUNTIME, "integer negation overflow")
                    })?))
                }
                Value::Property(PropertyValue::Float(f)) => {
                    Ok(Value::Property(PropertyValue::Float(-f)))
                }
                other => Err(SqlError::new(
                    error_code::TYPE_MISMATCH,
                    format!("unary '-' requires numeric operand, got {other:?}"),
                )),
            }
        }
    }
}

fn apply_binary_op(op: SqlBinaryOp, left: Value, right: Value) -> Result<Value, SqlError> {
    match op {
        SqlBinaryOp::And => Ok(Truth::from_value(&left)?
            .and(Truth::from_value(&right)?)
            .to_value()),
        SqlBinaryOp::Or => Ok(Truth::from_value(&left)?
            .or(Truth::from_value(&right)?)
            .to_value()),
        SqlBinaryOp::Eq
        | SqlBinaryOp::Neq
        | SqlBinaryOp::Lt
        | SqlBinaryOp::Lte
        | SqlBinaryOp::Gt
        | SqlBinaryOp::Gte => {
            let Some(ord) = compare_values_3vl(&left, &right) else {
                return Ok(Value::Null);
            };
            let b = match op {
                SqlBinaryOp::Eq => ord == Ordering::Equal,
                SqlBinaryOp::Neq => ord != Ordering::Equal,
                SqlBinaryOp::Lt => ord == Ordering::Less,
                SqlBinaryOp::Lte => ord != Ordering::Greater,
                SqlBinaryOp::Gt => ord == Ordering::Greater,
                SqlBinaryOp::Gte => ord != Ordering::Less,
                _ => false,
            };
            Ok(Value::Property(PropertyValue::Boolean(b)))
        }
        SqlBinaryOp::Concat => {
            if is_sql_null(&left) || is_sql_null(&right) {
                return Ok(Value::Null);
            }
            Ok(Value::Property(PropertyValue::String(format!(
                "{}{}",
                value_to_string(&left),
                value_to_string(&right)
            ))))
        }
        SqlBinaryOp::Add
        | SqlBinaryOp::Sub
        | SqlBinaryOp::Mul
        | SqlBinaryOp::Div
        | SqlBinaryOp::Mod => {
            if is_sql_null(&left) || is_sql_null(&right) {
                return Ok(Value::Null);
            }
            match (&left, &right) {
                (
                    Value::Property(PropertyValue::Integer(a)),
                    Value::Property(PropertyValue::Integer(b)),
                ) => match op {
                    SqlBinaryOp::Add => Ok(Value::Property(PropertyValue::Integer(
                        a.checked_add(*b).ok_or_else(|| {
                            SqlError::new(error_code::RUNTIME, "integer addition overflow")
                        })?,
                    ))),
                    SqlBinaryOp::Sub => Ok(Value::Property(PropertyValue::Integer(
                        a.checked_sub(*b).ok_or_else(|| {
                            SqlError::new(error_code::RUNTIME, "integer subtraction overflow")
                        })?,
                    ))),
                    SqlBinaryOp::Mul => Ok(Value::Property(PropertyValue::Integer(
                        a.checked_mul(*b).ok_or_else(|| {
                            SqlError::new(error_code::RUNTIME, "integer multiplication overflow")
                        })?,
                    ))),
                    SqlBinaryOp::Div => {
                        if *b == 0 {
                            return Err(SqlError::new(
                                error_code::RUNTIME,
                                "division by zero in SQL expression",
                            ));
                        }
                        // `i64::MIN / -1` has no i64 result, and `/` panics on it.
                        Ok(int_value(a.checked_div(*b).ok_or_else(|| {
                            SqlError::new(error_code::RUNTIME, "integer division overflow")
                        })?))
                    }
                    SqlBinaryOp::Mod => {
                        if *b == 0 {
                            return Err(SqlError::new(
                                error_code::RUNTIME,
                                "modulo by zero in SQL expression",
                            ));
                        }
                        // `%` panics on `i64::MIN % -1`, which is 0.
                        Ok(int_value(a.wrapping_rem(*b)))
                    }
                    _ => Ok(Value::Null),
                },
                _ => {
                    let fa = as_numeric_f64(&left).ok_or_else(|| {
                        SqlError::new(
                            error_code::TYPE_MISMATCH,
                            format!("arithmetic operator requires numeric operands, got {left:?}"),
                        )
                    })?;
                    let fb = as_numeric_f64(&right).ok_or_else(|| {
                        SqlError::new(
                            error_code::TYPE_MISMATCH,
                            format!("arithmetic operator requires numeric operands, got {right:?}"),
                        )
                    })?;
                    let res = match op {
                        SqlBinaryOp::Add => fa + fb,
                        SqlBinaryOp::Sub => fa - fb,
                        SqlBinaryOp::Mul => fa * fb,
                        SqlBinaryOp::Div => {
                            if fb == 0.0 {
                                return Err(SqlError::new(
                                    error_code::RUNTIME,
                                    "division by zero in SQL expression",
                                ));
                            }
                            fa / fb
                        }
                        SqlBinaryOp::Mod => {
                            if fb == 0.0 {
                                return Err(SqlError::new(
                                    error_code::RUNTIME,
                                    "modulo by zero in SQL expression",
                                ));
                            }
                            fa % fb
                        }
                        _ => 0.0,
                    };
                    Ok(Value::Property(PropertyValue::Float(res)))
                }
            }
        }
    }
}

fn eval_in_values(target: &Value, list: &[Value], negated: bool) -> Truth {
    if list.is_empty() {
        return if negated { Truth::True } else { Truth::False };
    }
    if is_sql_null(target) {
        return Truth::Unknown;
    }
    let mut saw_null = false;
    for item in list {
        match compare_values_3vl(target, item) {
            Some(Ordering::Equal) => {
                return if negated { Truth::False } else { Truth::True };
            }
            None => saw_null = true,
            Some(_) => {}
        }
    }
    if saw_null {
        Truth::Unknown
    } else if negated {
        Truth::True
    } else {
        Truth::False
    }
}

fn eval_between_values(
    target: Value,
    low: Value,
    high: Value,
    negated: bool,
) -> Result<Value, SqlError> {
    let ge_low = match compare_values_3vl(&target, &low) {
        Some(ord) => {
            if ord != Ordering::Less {
                Truth::True
            } else {
                Truth::False
            }
        }
        None => Truth::Unknown,
    };
    let le_high = match compare_values_3vl(&target, &high) {
        Some(ord) => {
            if ord != Ordering::Greater {
                Truth::True
            } else {
                Truth::False
            }
        }
        None => Truth::Unknown,
    };
    let t = ge_low.and(le_high);
    let final_t = if negated { t.not() } else { t };
    Ok(final_t.to_value())
}

fn apply_cast(v: Value, target_type: SqlDataType) -> Result<Value, SqlError> {
    if is_sql_null(&v) {
        return Ok(Value::Null);
    }
    match target_type {
        SqlDataType::BigInt => match v {
            Value::Property(PropertyValue::Integer(i)) => {
                Ok(Value::Property(PropertyValue::Integer(i)))
            }
            Value::Property(PropertyValue::Float(f)) => {
                Ok(Value::Property(PropertyValue::Integer(f as i64)))
            }
            Value::Property(PropertyValue::Boolean(b)) => {
                Ok(Value::Property(PropertyValue::Integer(i64::from(b))))
            }
            Value::Property(PropertyValue::String(s)) => {
                let parsed = s.trim().parse::<i64>().map_err(|_| {
                    SqlError::new(
                        error_code::INVALID_LITERAL,
                        format!("cannot CAST '{s}' to BIGINT"),
                    )
                })?;
                Ok(Value::Property(PropertyValue::Integer(parsed)))
            }
            other => Err(SqlError::new(
                error_code::TYPE_MISMATCH,
                format!("cannot CAST {other:?} to BIGINT"),
            )),
        },
        SqlDataType::Double => match v {
            Value::Property(PropertyValue::Integer(i)) => {
                Ok(Value::Property(PropertyValue::Float(i as f64)))
            }
            Value::Property(PropertyValue::Float(f)) => {
                Ok(Value::Property(PropertyValue::Float(f)))
            }
            Value::Property(PropertyValue::String(s)) => {
                let parsed = s.trim().parse::<f64>().map_err(|_| {
                    SqlError::new(
                        error_code::INVALID_LITERAL,
                        format!("cannot CAST '{s}' to DOUBLE PRECISION"),
                    )
                })?;
                Ok(Value::Property(PropertyValue::Float(parsed)))
            }
            other => Err(SqlError::new(
                error_code::TYPE_MISMATCH,
                format!("cannot CAST {other:?} to DOUBLE PRECISION"),
            )),
        },
        SqlDataType::Boolean => match v {
            Value::Property(PropertyValue::Boolean(b)) => {
                Ok(Value::Property(PropertyValue::Boolean(b)))
            }
            Value::Property(PropertyValue::Integer(i)) => {
                Ok(Value::Property(PropertyValue::Boolean(i != 0)))
            }
            Value::Property(PropertyValue::String(s)) => match s.trim().to_ascii_lowercase().as_str()
            {
                "true" | "t" | "1" | "yes" => Ok(Value::Property(PropertyValue::Boolean(true))),
                "false" | "f" | "0" | "no" => Ok(Value::Property(PropertyValue::Boolean(false))),
                _ => Err(SqlError::new(
                    error_code::INVALID_LITERAL,
                    format!("cannot CAST '{s}' to BOOLEAN"),
                )),
            },
            other => Err(SqlError::new(
                error_code::TYPE_MISMATCH,
                format!("cannot CAST {other:?} to BOOLEAN"),
            )),
        },
        SqlDataType::Varchar | SqlDataType::Date | SqlDataType::Timestamp => Ok(Value::Property(
            PropertyValue::String(value_to_string(&v)),
        )),
    }
}

fn apply_extract(field: &str, v: Value) -> Result<Value, SqlError> {
    if is_sql_null(&v) {
        return Ok(Value::Null);
    }
    let s = value_to_string(&v);
    // Parse ISO-8601 prefix `YYYY-MM-DD[THH:MM:SS]`
    let date_part = s.split(['T', ' ']).next().unwrap_or("");
    let mut d_iter = date_part.split('-');
    let y = d_iter.next().and_then(|x| x.parse::<i64>().ok());
    let m = d_iter.next().and_then(|x| x.parse::<i64>().ok());
    let d = d_iter.next().and_then(|x| x.parse::<i64>().ok());
    let val = match field {
        "YEAR" => y,
        "MONTH" => m,
        "DAY" => d,
        "HOUR" | "MINUTE" | "SECOND" => {
            let time_part = s.split(['T', ' ']).nth(1).unwrap_or("");
            let clean_time = time_part
                .split(['Z', '+', '-'])
                .next()
                .unwrap_or(time_part);
            let mut t_iter = clean_time.split(':');
            let hh = t_iter.next().and_then(|x| x.parse::<i64>().ok());
            let mm = t_iter.next().and_then(|x| x.parse::<i64>().ok());
            let ss = t_iter
                .next()
                .and_then(|x| x.split('.').next())
                .and_then(|x| x.parse::<i64>().ok());
            match field {
                "HOUR" => hh,
                "MINUTE" => mm,
                _ => ss,
            }
        }
        _ => {
            return Err(SqlError::new(
                error_code::BAD_ARGUMENT,
                format!("unsupported EXTRACT field '{field}' (supported: YEAR, MONTH, DAY, HOUR, MINUTE, SECOND)"),
            ))
        }
    };
    match val {
        Some(n) => Ok(Value::Property(PropertyValue::Integer(n))),
        None => Err(SqlError::new(
            error_code::INVALID_LITERAL,
            format!("cannot EXTRACT({field}) from '{s}'"),
        )),
    }
}

fn apply_scalar_function(upper: &str, args: Vec<Value>) -> Result<Value, SqlError> {
    match upper {
        "COALESCE" | "IFNULL" | "NVL" => {
            for a in args {
                if !is_sql_null(&a) {
                    return Ok(a);
                }
            }
            Ok(Value::Null)
        }
        "NULLIF" => {
            if args.len() != 2 {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    "NULLIF requires exactly 2 arguments",
                ));
            }
            if compare_values_3vl(&args[0], &args[1]) == Some(Ordering::Equal) {
                Ok(Value::Null)
            } else {
                Ok(args[0].clone())
            }
        }
        "LOWER" => unary_str(&args, upper, |s| Value::Property(PropertyValue::String(s.to_lowercase()))),
        "UPPER" => unary_str(&args, upper, |s| Value::Property(PropertyValue::String(s.to_uppercase()))),
        "TRIM" => unary_str(&args, upper, |s| Value::Property(PropertyValue::String(s.trim().to_string()))),
        "LTRIM" => unary_str(&args, upper, |s| {
            Value::Property(PropertyValue::String(s.trim_start().to_string()))
        }),
        "RTRIM" => unary_str(&args, upper, |s| {
            Value::Property(PropertyValue::String(s.trim_end().to_string()))
        }),
        "LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH" => unary_str(&args, upper, |s| {
            Value::Property(PropertyValue::Integer(s.chars().count() as i64))
        }),
        "CONCAT" => {
            let mut out = String::new();
            for a in &args {
                if !is_sql_null(a) {
                    out.push_str(&value_to_string(a));
                }
            }
            Ok(Value::Property(PropertyValue::String(out)))
        }
        "SUBSTRING" | "SUBSTR" => {
            if args.len() < 2 || args.len() > 3 {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    "SUBSTRING requires 2 or 3 arguments: SUBSTRING(str, start_1based [, len])",
                ));
            }
            if args.iter().any(is_sql_null) {
                return Ok(Value::Null);
            }
            let s = value_to_string(&args[0]);
            let start_1 = as_i64(&args[1])?;
            let chars: Vec<char> = s.chars().collect();
            let start_idx = if start_1 <= 1 {
                0usize
            } else {
                ((start_1 - 1) as usize).min(chars.len())
            };
            let end_idx = if args.len() == 3 {
                let len = as_i64(&args[2])?.max(0) as usize;
                (start_idx + len).min(chars.len())
            } else {
                chars.len()
            };
            let sub: String = chars[start_idx..end_idx].iter().collect();
            Ok(Value::Property(PropertyValue::String(sub)))
        }
        "REPLACE" => {
            if args.len() != 3 {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    "REPLACE requires 3 arguments: REPLACE(str, from, to)",
                ));
            }
            if args.iter().any(is_sql_null) {
                return Ok(Value::Null);
            }
            let s = value_to_string(&args[0]);
            let from = value_to_string(&args[1]);
            let to = value_to_string(&args[2]);
            Ok(Value::Property(PropertyValue::String(s.replace(&from, &to))))
        }
        "LEFT" | "RIGHT" => {
            if args.len() != 2 {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    format!("{upper} requires 2 arguments: {upper}(str, n)"),
                ));
            }
            if args.iter().any(is_sql_null) {
                return Ok(Value::Null);
            }
            let s = value_to_string(&args[0]);
            let n = as_i64(&args[1])?.max(0) as usize;
            let chars: Vec<char> = s.chars().collect();
            let sub: String = if upper == "LEFT" {
                chars.iter().take(n).collect()
            } else {
                let skip = chars.len().saturating_sub(n);
                chars.iter().skip(skip).collect()
            };
            Ok(Value::Property(PropertyValue::String(sub)))
        }
        "STARTS_WITH" | "ENDS_WITH" | "CONTAINS" => {
            if args.len() != 2 {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    format!("{upper} requires 2 arguments"),
                ));
            }
            if args.iter().any(is_sql_null) {
                return Ok(Value::Null);
            }
            let s = value_to_string(&args[0]);
            let p = value_to_string(&args[1]);
            let b = match upper {
                "STARTS_WITH" => s.starts_with(&p),
                "ENDS_WITH" => s.ends_with(&p),
                _ => s.contains(&p),
            };
            Ok(Value::Property(PropertyValue::Boolean(b)))
        }
        "SPLIT_PART" => {
            if args.len() != 3 {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    "SPLIT_PART requires 3 arguments: SPLIT_PART(str, delim, index_1based)",
                ));
            }
            if args.iter().any(is_sql_null) {
                return Ok(Value::Null);
            }
            let s = value_to_string(&args[0]);
            let d = value_to_string(&args[1]);
            let idx = as_i64(&args[2])?;
            if idx < 1 {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    "SPLIT_PART field position must be >= 1",
                ));
            }
            let part = s.split(&d).nth((idx - 1) as usize).unwrap_or("");
            Ok(Value::Property(PropertyValue::String(part.to_string())))
        }
        "ABS" => {
            if args.len() != 1 {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    "ABS requires 1 argument",
                ));
            }
            if is_sql_null(&args[0]) {
                return Ok(Value::Null);
            }
            match &args[0] {
                Value::Property(PropertyValue::Integer(i)) => {
                    Ok(int_value(i.checked_abs().ok_or_else(|| {
                        SqlError::new(error_code::RUNTIME, "ABS integer overflow")
                    })?))
                }
                Value::Property(PropertyValue::Float(f)) => {
                    Ok(Value::Property(PropertyValue::Float(f.abs())))
                }
                other => Err(SqlError::new(
                    error_code::TYPE_MISMATCH,
                    format!("ABS requires numeric argument, got {other:?}"),
                )),
            }
        }
        "ROUND" => {
            if args.is_empty() || args.len() > 2 {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    "ROUND requires 1 or 2 arguments",
                ));
            }
            if args.iter().any(is_sql_null) {
                return Ok(Value::Null);
            }
            let f = as_numeric_f64(&args[0]).ok_or_else(|| {
                SqlError::new(error_code::TYPE_MISMATCH, "ROUND requires numeric input")
            })?;
            let places = if args.len() == 2 {
                as_i64(&args[1])?
            } else {
                0
            };
            let factor = 10f64.powi(places as i32);
            Ok(Value::Property(PropertyValue::Float(
                (f * factor).round() / factor,
            )))
        }
        "CEIL" | "CEILING" => unary_num(&args, upper, |f, is_int, i| {
            if is_int {
                Value::Property(PropertyValue::Integer(i))
            } else {
                Value::Property(PropertyValue::Integer(f.ceil() as i64))
            }
        }),
        "FLOOR" => unary_num(&args, upper, |f, is_int, i| {
            if is_int {
                Value::Property(PropertyValue::Integer(i))
            } else {
                Value::Property(PropertyValue::Integer(f.floor() as i64))
            }
        }),
        "SQRT" => unary_num(&args, upper, |f, _, _| {
            Value::Property(PropertyValue::Float(f.sqrt()))
        }),
        "LN" => unary_num(&args, upper, |f, _, _| {
            Value::Property(PropertyValue::Float(f.ln()))
        }),
        "LOG10" => unary_num(&args, upper, |f, _, _| {
            Value::Property(PropertyValue::Float(f.log10()))
        }),
        "EXP" => unary_num(&args, upper, |f, _, _| {
            Value::Property(PropertyValue::Float(f.exp()))
        }),
        "SIGN" => unary_num(&args, upper, |f, is_int, i| {
            if is_int {
                Value::Property(PropertyValue::Integer(i.signum()))
            } else if f > 0.0 {
                Value::Property(PropertyValue::Integer(1))
            } else if f < 0.0 {
                Value::Property(PropertyValue::Integer(-1))
            } else {
                Value::Property(PropertyValue::Integer(0))
            }
        }),
        "POWER" | "POW" => {
            if args.len() != 2 {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    "POWER requires 2 arguments",
                ));
            }
            if args.iter().any(is_sql_null) {
                return Ok(Value::Null);
            }
            let a = as_numeric_f64(&args[0]).ok_or_else(|| {
                SqlError::new(error_code::TYPE_MISMATCH, "POWER requires numeric arguments")
            })?;
            let b = as_numeric_f64(&args[1]).ok_or_else(|| {
                SqlError::new(error_code::TYPE_MISMATCH, "POWER requires numeric arguments")
            })?;
            Ok(Value::Property(PropertyValue::Float(a.powf(b))))
        }
        "MOD" => {
            if args.len() != 2 {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    "MOD requires 2 arguments",
                ));
            }
            apply_binary_op(SqlBinaryOp::Mod, args[0].clone(), args[1].clone())
        }
        "GREATEST" | "LEAST" => {
            if args.is_empty() {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    format!("{upper} requires at least 1 argument"),
                ));
            }
            let mut best: Option<Value> = None;
            for a in args {
                if is_sql_null(&a) {
                    continue;
                }
                best = Some(match best {
                    None => a,
                    Some(cur) => {
                        let ord = compare_values_total(&a, &cur);
                        let take_a = if upper == "GREATEST" {
                            ord == Ordering::Greater
                        } else {
                            ord == Ordering::Less
                        };
                        if take_a {
                            a
                        } else {
                            cur
                        }
                    }
                });
            }
            Ok(best.unwrap_or(Value::Null))
        }
        "DATE" | "TIMESTAMP" => {
            if args.len() != 1 {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    format!("{upper} requires 1 argument"),
                ));
            }
            if is_sql_null(&args[0]) {
                return Ok(Value::Null);
            }
            let s = value_to_string(&args[0]);
            if upper == "DATE" {
                let d = s.split(['T', ' ']).next().unwrap_or(&s).to_string();
                Ok(Value::Property(PropertyValue::String(d)))
            } else {
                Ok(Value::Property(PropertyValue::String(s)))
            }
        }
        "YEAR" => {
            if args.len() != 1 {
                return Err(SqlError::new(error_code::BAD_ARGUMENT, "YEAR requires 1 argument"));
            }
            apply_extract("YEAR", args[0].clone())
        }
        "MONTH" => {
            if args.len() != 1 {
                return Err(SqlError::new(error_code::BAD_ARGUMENT, "MONTH requires 1 argument"));
            }
            apply_extract("MONTH", args[0].clone())
        }
        "DAY" => {
            if args.len() != 1 {
                return Err(SqlError::new(error_code::BAD_ARGUMENT, "DAY requires 1 argument"));
            }
            apply_extract("DAY", args[0].clone())
        }
        "CARDINALITY" | "ARRAY_LENGTH" | "SIZE" => {
            if args.len() != 1 {
                return Err(SqlError::new(
                    error_code::BAD_ARGUMENT,
                    format!("{upper} requires 1 argument"),
                ));
            }
            if is_sql_null(&args[0]) {
                return Ok(Value::Null);
            }
            let len = match &args[0] {
                Value::List(xs) => xs.len() as i64,
                Value::Property(PropertyValue::Array(xs)) => xs.len() as i64,
                Value::Property(PropertyValue::Vector(xs)) => xs.len() as i64,
                Value::Property(PropertyValue::String(s)) => s.chars().count() as i64,
                other => {
                    return Err(SqlError::new(
                        error_code::TYPE_MISMATCH,
                        format!("{upper} requires an array or list, got {other:?}"),
                    ))
                }
            };
            Ok(Value::Property(PropertyValue::Integer(len)))
        }
        _ => Err(SqlError::new(
            error_code::UNKNOWN_FUNCTION,
            format!("unknown SQL scalar function '{upper}'"),
        )),
    }
}

fn unary_str<F: FnOnce(&str) -> Value>(
    args: &[Value],
    fname: &str,
    f: F,
) -> Result<Value, SqlError> {
    if args.len() != 1 {
        return Err(SqlError::new(
            error_code::BAD_ARGUMENT,
            format!("{fname} requires exactly 1 argument"),
        ));
    }
    if is_sql_null(&args[0]) {
        return Ok(Value::Null);
    }
    Ok(f(&value_to_string(&args[0])))
}

fn unary_num<F: FnOnce(f64, bool, i64) -> Value>(
    args: &[Value],
    fname: &str,
    f: F,
) -> Result<Value, SqlError> {
    if args.len() != 1 {
        return Err(SqlError::new(
            error_code::BAD_ARGUMENT,
            format!("{fname} requires exactly 1 argument"),
        ));
    }
    if is_sql_null(&args[0]) {
        return Ok(Value::Null);
    }
    match &args[0] {
        Value::Property(PropertyValue::Integer(i)) => Ok(f(*i as f64, true, *i)),
        Value::Property(PropertyValue::Float(x)) => Ok(f(*x, false, 0)),
        other => Err(SqlError::new(
            error_code::TYPE_MISMATCH,
            format!("{fname} requires numeric input, got {other:?}"),
        )),
    }
}

fn as_numeric_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Property(PropertyValue::Integer(i)) => Some(*i as f64),
        Value::Property(PropertyValue::Float(f)) => Some(*f),
        _ => None,
    }
}

fn as_i64(v: &Value) -> Result<i64, SqlError> {
    match v {
        Value::Property(PropertyValue::Integer(i)) => Ok(*i),
        other => Err(SqlError::new(
            error_code::TYPE_MISMATCH,
            format!("expected integer argument, got {other:?}"),
        )),
    }
}

fn value_to_string(v: &Value) -> String {
    match v {
        Value::Null | Value::Property(PropertyValue::Null) => String::new(),
        Value::Property(PropertyValue::String(s)) => s.clone(),
        Value::Property(PropertyValue::Integer(i)) => i.to_string(),
        Value::Property(PropertyValue::Float(f)) => f.to_string(),
        Value::Property(PropertyValue::Boolean(b)) => b.to_string(),
        Value::Property(p) => p.to_cypher_string(),
        other => crate::export::value_as_json(other).to_string(),
    }
}

/// Three-valued comparison: returns `None` (`UNKNOWN`) if either operand is `NULL` or if
/// operand types are incomparable.
fn compare_values_3vl(a: &Value, b: &Value) -> Option<Ordering> {
    if is_sql_null(a) || is_sql_null(b) {
        return None;
    }
    match (a, b) {
        (
            Value::Property(PropertyValue::Integer(ia)),
            Value::Property(PropertyValue::Integer(ib)),
        ) => Some(ia.cmp(ib)),
        (
            Value::Property(PropertyValue::Float(fa)),
            Value::Property(PropertyValue::Float(fb)),
        ) => fa.partial_cmp(fb),
        (
            Value::Property(PropertyValue::Integer(ia)),
            Value::Property(PropertyValue::Float(fb)),
        ) => cmp_int_float(*ia, *fb),
        (
            Value::Property(PropertyValue::Float(fa)),
            Value::Property(PropertyValue::Integer(ib)),
        ) => cmp_int_float(*ib, *fa).map(Ordering::reverse),
        (
            Value::Property(PropertyValue::Boolean(ba)),
            Value::Property(PropertyValue::Boolean(bb)),
        ) => Some(ba.cmp(bb)),
        (
            Value::Property(PropertyValue::String(sa)),
            Value::Property(PropertyValue::String(sb)),
        ) => Some(sa.cmp(sb)),
        // Allow ISO-8601 temporal values to compare against each other or against ISO date strings
        (Value::Property(pa), Value::Property(pb)) if is_temporal_or_str(pa) && is_temporal_or_str(pb) => {
            Some(temporal_or_str_text(pa).cmp(&temporal_or_str_text(pb)))
        }
        _ => None,
    }
}

fn is_temporal_or_str(p: &PropertyValue) -> bool {
    matches!(
        p,
        PropertyValue::String(_)
            | PropertyValue::Date(_)
            | PropertyValue::LocalTime(_)
            | PropertyValue::Time { .. }
            | PropertyValue::LocalDateTime { .. }
            | PropertyValue::ZonedDateTime { .. }
            | PropertyValue::DateTime(_)
    )
}

fn temporal_or_str_text(p: &PropertyValue) -> String {
    match p {
        PropertyValue::String(s) => s.clone(),
        other => other.to_cypher_string(),
    }
}

/// Compare exactly. Through `f64`, 2^53 + 1 would equal 2^53, and an order with
/// such ties is not transitive.
fn cmp_int_float(i: i64, f: f64) -> Option<Ordering> {
    const TWO_63: f64 = 9_223_372_036_854_775_808.0;
    if f.is_nan() {
        return None;
    }
    if f >= TWO_63 {
        return Some(Ordering::Less);
    }
    if f < -TWO_63 {
        return Some(Ordering::Greater);
    }
    let whole = f.trunc();
    Some(i.cmp(&(whole as i64)).then_with(|| {
        if f > whole {
            Ordering::Less
        } else if f < whole {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    }))
}

/// Total ordering for `ORDER BY`, `MIN`, `MAX`, `GREATEST`, `LEAST`.
///
/// Values of different kinds order by kind, in Cypher's order (boolean, number,
/// text and temporal, the rest), and only like kinds by value. Comparing a number
/// with a string as text put 10 < '5' < 9 < 10, and `sort_by` may panic on a cycle.
fn compare_values_total(a: &Value, b: &Value) -> Ordering {
    fn kind(v: &Value) -> u8 {
        match v {
            Value::Property(PropertyValue::Boolean(_)) => 0,
            Value::Property(PropertyValue::Integer(_)) => 1,
            // `NaN` compares with nothing, so it goes after every number.
            Value::Property(PropertyValue::Float(f)) => 1 + u8::from(f.is_nan()),
            Value::Property(p) if is_temporal_or_str(p) => 3,
            Value::Null | Value::Property(PropertyValue::Null) => 6,
            Value::Property(_) => 4,
            _ => 5,
        }
    }
    kind(a).cmp(&kind(b)).then_with(|| match (a, b) {
        (Value::Property(pa), Value::Property(pb)) if kind(a) == 4 => pa.cmp(pb),
        _ if kind(a) == 5 => value_to_string(a).cmp(&value_to_string(b)),
        _ => compare_values_3vl(a, b).unwrap_or(Ordering::Equal),
    })
}

/// Canonical hash/equality key where `NULL == NULL` and `Int(5) == Float(5.0)`
/// (used for `GROUP BY`, `SELECT DISTINCT`, `UNION`, and hash-join buckets).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CanonKey {
    Null,
    Bool(bool),
    Int(i64),
    FloatBits(u64),
    Str(String),
    List(Vec<CanonKey>),
    Other(String),
}

impl CanonKey {
    fn from_value(v: &Value) -> Self {
        match v {
            Value::Null | Value::Property(PropertyValue::Null) => CanonKey::Null,
            Value::Property(PropertyValue::Boolean(b)) => CanonKey::Bool(*b),
            Value::Property(PropertyValue::Integer(i)) => CanonKey::Int(*i),
            Value::Property(PropertyValue::Float(f)) => {
                if f.fract() == 0.0 && *f >= (i64::MIN as f64) && *f < (i64::MAX as f64) {
                    CanonKey::Int(*f as i64)
                } else {
                    let norm = if *f == 0.0 { 0.0f64 } else { *f };
                    CanonKey::FloatBits(norm.to_bits())
                }
            }
            Value::Property(PropertyValue::String(s)) => CanonKey::Str(s.clone()),
            // `=` compares a temporal with text, so a hash join has to as well.
            Value::Property(p) if is_temporal_or_str(p) => CanonKey::Str(temporal_or_str_text(p)),
            Value::Property(PropertyValue::Array(xs)) => CanonKey::List(
                xs.iter()
                    .map(|p| CanonKey::from_value(&prop_to_val(p.clone())))
                    .collect(),
            ),
            Value::Property(PropertyValue::Vector(xs)) => CanonKey::List(
                xs.iter()
                    .map(|x| {
                        CanonKey::from_value(&Value::Property(PropertyValue::Float(*x as f64)))
                    })
                    .collect(),
            ),
            Value::List(xs) => CanonKey::List(xs.iter().map(CanonKey::from_value).collect()),
            other => CanonKey::Other(value_to_string(other)),
        }
    }
}

fn canonical_row_key(vals: &[Value]) -> Vec<CanonKey> {
    vals.iter().map(CanonKey::from_value).collect()
}

/// Non-recursive dynamic-programming SQL `LIKE` / `ILIKE` matcher (`%` any sequence, `_` one char,
/// `\` escape).
fn sql_like_match(text: &str, pattern: &str, case_insensitive: bool) -> bool {
    let t_chars: Vec<char> = if case_insensitive {
        text.to_lowercase().chars().collect()
    } else {
        text.chars().collect()
    };
    let p_raw: Vec<char> = if case_insensitive {
        pattern.to_lowercase().chars().collect()
    } else {
        pattern.chars().collect()
    };

    #[derive(Clone, Copy)]
    enum PatAtom {
        AnySeq,
        AnyOne,
        Lit(char),
    }
    let mut pat = Vec::with_capacity(p_raw.len());
    let mut idx = 0usize;
    while idx < p_raw.len() {
        let c = p_raw[idx];
        if c == '\\' && idx + 1 < p_raw.len() {
            pat.push(PatAtom::Lit(p_raw[idx + 1]));
            idx += 2;
        } else if c == '%' {
            if !matches!(pat.last(), Some(PatAtom::AnySeq)) {
                pat.push(PatAtom::AnySeq);
            }
            idx += 1;
        } else if c == '_' {
            pat.push(PatAtom::AnyOne);
            idx += 1;
        } else {
            pat.push(PatAtom::Lit(c));
            idx += 1;
        }
    }

    let n = t_chars.len();
    let m = pat.len();
    let mut dp = vec![false; m + 1];
    dp[0] = true;
    for j in 1..=m {
        if matches!(pat[j - 1], PatAtom::AnySeq) {
            dp[j] = dp[j - 1];
        }
    }
    for &tc in &t_chars {
        let mut next = vec![false; m + 1];
        for j in 1..=m {
            next[j] = match pat[j - 1] {
                PatAtom::AnySeq => next[j - 1] || dp[j],
                PatAtom::AnyOne => dp[j - 1],
                PatAtom::Lit(pc) => pc == tc && dp[j - 1],
            };
        }
        dp = next;
    }
    let _ = n;
    dp[m]
}

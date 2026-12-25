//! Lowering from bound SQL/PGQ queries to [`LogicalPlanNode`] (`ADR-015`, `ADR-044`, `#2383`).
//!
//! Responsibilities:
//! 1. Lower virtual node-label views into `LogicalPlanNode::IndexLookup` (when an index exists
//!    on `(Label, property)` and `WHERE` provides an equality predicate) or
//!    `LogicalPlanNode::LabelScan` (+ `LogicalPlanNode::Filter`).
//! 2. Lower `GRAPH_TABLE` inner GPML queries through Samyama's `PatternGraph` + `enumerate_plans`
//!    (`LogicalPlanNode::Expand`, `ExpandInto`, `TrieJoin`) and `hierarchy_detector` (`ADR-035`
//!    `OEH` subtree roll-ups).
//! 3. Enforce the **`ADR-017` Non-Unique Property Grouping Guard**:
//!    - When `GROUP BY` groups on unique `_node_id` over a single-hop virtual node+edge join
//!      (`FROM Person p JOIN KNOWS k ON p._node_id = k._src_id GROUP BY p._node_id`), lower to
//!      `LogicalPlanNode::AdjacencyCountAggregate`.
//!    - When `GROUP BY` groups on any non-unique property (e.g. `GROUP BY p.country`),
//!      **refuse** terminal `AdjacencyCountAggregate` lowering and emit a full relational
//!      `HashAggregate` over the non-unique grouping key.

use crate::graph::{GraphStore, Label, PropertyValue};
use crate::query::ast::{BinaryOp as CypherBinOp, Expression as CypherExpr};
use crate::query::executor::hierarchy_detector::{self, HierarchyRewrite};
use crate::query::executor::logical_plan::{ExpandDirection, LogicalPlanNode, PatternGraph};
use crate::query::executor::plan_enumerator::{enumerate_plans, EnumerationConfig};
use crate::sql::ast::*;
use crate::sql::binder::*;
use crate::query::BoundParams;

/// Lowered plan for a virtual node-label scan.
#[derive(Debug, Clone)]
pub struct LoweredNodeScan {
    pub alias: String,
    pub label: Label,
    pub logical_plan: LogicalPlanNode,
}

/// Lowered `ADR-017` degree fast-path when `GROUP BY` keys functionally include `_node_id`.
#[derive(Debug, Clone)]
pub struct LoweredAdjacencyDegreeAgg {
    pub node_alias: String,
    pub logical_plan: LogicalPlanNode,
    pub count_alias: String,
}

/// Lowered diagnostic & execution metadata for a `GRAPH_TABLE` relation.
#[derive(Debug, Clone)]
pub struct LoweredGraphTable {
    pub alias: String,
    pub logical_plan: Option<LogicalPlanNode>,
    pub hierarchy_rewrite: Option<HierarchyRewrite>,
}

/// Lowering annotations computed for one `BoundSelect`.
#[derive(Debug, Clone)]
pub struct SelectLoweringPlan {
    pub node_scans: Vec<LoweredNodeScan>,
    pub graph_tables: Vec<LoweredGraphTable>,
    pub adjacency_degree_agg: Option<LoweredAdjacencyDegreeAgg>,
    pub adr017_guard: Adr017GroupingGuard,
}

/// Lower a `BoundSelect` against `store` and `params`, choosing `LogicalPlanNode` trees
/// for virtual node scans, `GRAPH_TABLE` patterns, and `ADR-017`-guarded degree aggregates.
pub fn lower_select(
    sel: &BoundSelect,
    store: &GraphStore,
    params: &BoundParams,
) -> SelectLoweringPlan {
    let mut node_scans = Vec::new();
    let mut graph_tables = Vec::new();

    for twj in &sel.from {
        collect_lowered_relation(
            &twj.relation,
            sel.selection.as_ref(),
            true,
            store,
            params,
            &mut node_scans,
            &mut graph_tables,
        );
        for j in &twj.joins {
            let allow_where_pushdown = matches!(j.join_type, SqlJoinType::Inner | SqlJoinType::Cross);
            collect_lowered_relation(
                &j.relation,
                sel.selection.as_ref(),
                allow_where_pushdown,
                store,
                params,
                &mut node_scans,
                &mut graph_tables,
            );
        }
    }

    let adjacency_degree_agg = try_lower_adr017_degree_aggregate(sel, store);

    SelectLoweringPlan {
        node_scans,
        graph_tables,
        adjacency_degree_agg,
        adr017_guard: sel.adr017_guard.clone(),
    }
}

fn collect_lowered_relation(
    rel: &BoundRelation,
    where_expr: Option<&SqlExpr>,
    allow_where_pushdown: bool,
    store: &GraphStore,
    params: &BoundParams,
    node_scans: &mut Vec<LoweredNodeScan>,
    graph_tables: &mut Vec<LoweredGraphTable>,
) {
    match rel {
        BoundRelation::NodeView { label, alias, .. } => {
            let logical_plan = lower_node_view_scan(
                alias,
                label,
                if allow_where_pushdown { where_expr } else { None },
                store,
                params,
            );
            node_scans.push(LoweredNodeScan {
                alias: alias.clone(),
                label: label.clone(),
                logical_plan,
            });
        }
        BoundRelation::GraphTable { spec, alias, .. } => {
            let hierarchy_rewrite = hierarchy_detector::detect(&spec.gql_query, store);
            let logical_plan = lower_graph_table_diagnostic(&spec.gql_query, store);
            graph_tables.push(LoweredGraphTable {
                alias: alias.clone(),
                logical_plan,
                hierarchy_rewrite,
            });
        }
        _ => {}
    }
}

fn lower_node_view_scan(
    alias: &str,
    label: &Label,
    where_expr: Option<&SqlExpr>,
    store: &GraphStore,
    params: &BoundParams,
) -> LogicalPlanNode {
    if let Some(pred) = where_expr {
        if let Some((prop, val)) = find_indexed_equality(pred, alias, label, store, params) {
            return LogicalPlanNode::IndexLookup {
                variable: alias.to_string(),
                label: label.clone(),
                property: prop,
                op: CypherBinOp::Eq,
                value: property_value_to_cypher_expr(&val),
            };
        }
    }
    LogicalPlanNode::LabelScan {
        variable: alias.to_string(),
        label: Some(label.clone()),
    }
}

fn find_indexed_equality(
    expr: &SqlExpr,
    alias: &str,
    label: &Label,
    store: &GraphStore,
    params: &BoundParams,
) -> Option<(String, PropertyValue)> {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: SqlBinaryOp::And,
            right,
        } => find_indexed_equality(left, alias, label, store, params)
            .or_else(|| find_indexed_equality(right, alias, label, store, params)),
        SqlExpr::BinaryOp {
            left,
            op: SqlBinaryOp::Eq,
            right,
        } => match_col_eq_lit(left, right, alias, label, store, params)
            .or_else(|| match_col_eq_lit(right, left, alias, label, store, params)),
        _ => None,
    }
}

fn match_col_eq_lit(
    col_side: &SqlExpr,
    val_side: &SqlExpr,
    alias: &str,
    label: &Label,
    store: &GraphStore,
    params: &BoundParams,
) -> Option<(String, PropertyValue)> {
    let prop = match col_side {
        SqlExpr::CompoundIdentifier(q, c) if q.eq_ignore_ascii_case(alias) => c.clone(),
        SqlExpr::Identifier(c) => c.clone(),
        _ => return None,
    };
    if prop == "_node_id" || !store.property_index.has_index(label, &prop) {
        return None;
    }
    let val = literal_property_value(val_side, params)?;
    if matches!(val, PropertyValue::Null) {
        return None;
    }
    Some((prop, val))
}

fn literal_property_value(expr: &SqlExpr, params: &BoundParams) -> Option<PropertyValue> {
    match expr {
        SqlExpr::Int(n) => Some(PropertyValue::Integer(*n)),
        SqlExpr::Float(f) => Some(PropertyValue::Float(*f)),
        SqlExpr::Bool(b) => Some(PropertyValue::Boolean(*b)),
        SqlExpr::Str(s) => Some(PropertyValue::String(s.clone())),
        SqlExpr::Parameter(p) => params.get(p).cloned(),
        _ => None,
    }
}

fn property_value_to_cypher_expr(v: &PropertyValue) -> CypherExpr {
    CypherExpr::Literal(v.clone())
}

fn lower_graph_table_diagnostic(
    q: &crate::query::ast::Query,
    store: &GraphStore,
) -> Option<LogicalPlanNode> {
    let mc = q.match_clauses.first()?;
    // Variable-length or shortest-path patterns use specialized physical operators
    // (`VarLengthExpandOperator` / `ShortestPathOperator`).
    let has_varlen_or_selector = mc.pattern.paths.iter().any(|p| {
        p.selector != crate::query::ast::PathSelector::All
            || p.segments.iter().any(|s| s.edge.length.is_some())
    });
    if has_varlen_or_selector {
        return None;
    }
    let pg = PatternGraph::from_match_clause(mc);
    if pg.nodes.is_empty() {
        return None;
    }
    let plans = enumerate_plans(
        &pg,
        q.where_clause.as_ref(),
        store.catalog(),
        &store.property_index,
        &EnumerationConfig::default(),
    );
    plans.into_iter().next().map(|(plan, _cost)| plan)
}

/// Lower `FROM <Label> a JOIN <EdgeType> e ON a._node_id = e._src_id GROUP BY a._node_id`
/// with `SELECT a._node_id, COUNT(e._dst_id)` directly to `LogicalPlanNode::AdjacencyCountAggregate`
/// **only** when [`Adr017GroupingGuard::UniqueNodeIdentity`] holds (`key_column == "_node_id"`).
///
/// Under `Adr017GroupingGuard::NonUniquePropertyRequiresHashGroup` (e.g. `GROUP BY a.country`),
/// this function returns `None`, preventing per-node degree emission from misanswering a
/// non-unique property `GROUP BY`.
fn try_lower_adr017_degree_aggregate(
    sel: &BoundSelect,
    _store: &GraphStore,
) -> Option<LoweredAdjacencyDegreeAgg> {
    let Adr017GroupingGuard::UniqueNodeIdentity {
        qualifier,
        label,
        key_column,
    } = &sel.adr017_guard
    else {
        return None;
    };
    if key_column != "_node_id" || sel.group_by.len() != 1 || sel.selection.is_some() || sel.having.is_some() {
        return None;
    }
    if sel.from.len() != 1 || sel.from[0].joins.len() != 1 {
        return None;
    }
    let twj = &sel.from[0];
    let join = &twj.joins[0];
    if join.join_type != SqlJoinType::Inner {
        return None;
    }
    let BoundRelation::NodeView {
        alias: n_alias, ..
    } = &twj.relation
    else {
        return None;
    };
    if !n_alias.eq_ignore_ascii_case(qualifier) {
        return None;
    }
    let BoundRelation::EdgeView {
        edge_type,
        alias: e_alias,
        ..
    } = &join.relation
    else {
        return None;
    };
    let JoinConstraint::On(on_pred) = &join.constraint else {
        return None;
    };
    let direction = match_node_edge_endpoint_eq(on_pred, n_alias, e_alias)?;

    // Check projection is `[n._node_id, COUNT(...)]` (2 items: the `_node_id` key + 1 non-distinct COUNT)
    if sel.projection.len() != 2 {
        return None;
    }
    let first_is_id = matches!(
        &sel.projection[0],
        SelectItem::Expr { expr: SqlExpr::CompoundIdentifier(q, c), .. }
            if q.eq_ignore_ascii_case(n_alias) && c == "_node_id"
    );
    if !first_is_id {
        return None;
    }
    let count_alias = match &sel.projection[1] {
        SelectItem::Expr {
            expr:
                SqlExpr::Function {
                    name,
                    args,
                    distinct: false,
                    filter: None,
                    over: None,
                },
            alias,
            default_name,
        } if name.eq_ignore_ascii_case("COUNT") && args.len() == 1 => {
            let valid_arg = match &args[0] {
                SqlExpr::Wildcard => true,
                SqlExpr::CompoundIdentifier(q, c)
                    if q.eq_ignore_ascii_case(e_alias)
                        && (c == "_edge_id" || c == "_src_id" || c == "_dst_id") =>
                {
                    true
                }
                _ => false,
            };
            if !valid_arg {
                return None;
            }
            alias.clone().unwrap_or_else(|| default_name.clone())
        }
        _ => return None,
    };

    // Note: SQL `INNER JOIN` excludes degree-0 nodes, whereas `AdjacencyCountAggregate` emits
    // degree 0 for isolated nodes; the executor filters `count > 0` on `INNER JOIN` so SQL
    // inner-join semantics remain 100% exact while reading O(1) CSR degrees!
    let logical_plan = LogicalPlanNode::AdjacencyCountAggregate {
        input: Box::new(LogicalPlanNode::LabelScan {
            variable: n_alias.clone(),
            label: Some(label.clone()),
        }),
        grouped_var: n_alias.clone(),
        neighbor_var: "_neighbor".to_string(),
        edge_type: edge_type.clone(),
        direction,
        neighbor_label: None,
        distinct: false,
        count_alias: count_alias.clone(),
    };

    Some(LoweredAdjacencyDegreeAgg {
        node_alias: n_alias.clone(),
        logical_plan,
        count_alias,
    })
}

fn match_node_edge_endpoint_eq(
    pred: &SqlExpr,
    node_alias: &str,
    edge_alias: &str,
) -> Option<ExpandDirection> {
    let SqlExpr::BinaryOp {
        left,
        op: SqlBinaryOp::Eq,
        right,
    } = pred
    else {
        return None;
    };
    check_endpoint_pair(left, right, node_alias, edge_alias)
        .or_else(|| check_endpoint_pair(right, left, node_alias, edge_alias))
}

fn check_endpoint_pair(
    a: &SqlExpr,
    b: &SqlExpr,
    node_alias: &str,
    edge_alias: &str,
) -> Option<ExpandDirection> {
    let SqlExpr::CompoundIdentifier(qa, ca) = a else {
        return None;
    };
    let SqlExpr::CompoundIdentifier(qb, cb) = b else {
        return None;
    };
    if !qa.eq_ignore_ascii_case(node_alias) || ca != "_node_id" || !qb.eq_ignore_ascii_case(edge_alias)
    {
        return None;
    }
    if cb == "_src_id" {
        Some(ExpandDirection::Forward)
    } else if cb == "_dst_id" {
        Some(ExpandDirection::Reverse)
    } else {
        None
    }
}

/// Format a deterministic multi-line `EXPLAIN` description for a bound SQL/PGQ query,
/// surfacing lowered `LogicalPlanNode` trees and the `ADR-017` grouping guard verdict.
pub fn format_explain(
    query: &BoundQuery,
    store: &GraphStore,
    params: &BoundParams,
    row_budget: u64,
) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "SQL/PGQ Read-Only Plan (ADR-044, row_budget={})\n",
        row_budget
    ));
    format_explain_query(query, store, params, 0, &mut out);
    out
}

fn format_explain_query(
    q: &BoundQuery,
    store: &GraphStore,
    params: &BoundParams,
    indent: usize,
    out: &mut String,
) {
    let pad = "  ".repeat(indent);
    for cte in &q.ctes {
        out.push_str(&format!(
            "{pad}CTE {} ({})\n",
            cte.name,
            cte.columns.join(", ")
        ));
        format_explain_query(&cte.query, store, params, indent + 1, out);
    }
    format_explain_set_expr(&q.body, store, params, indent, out);
    if !q.order_by.is_empty() {
        out.push_str(&format!("{pad}Sort ({} keys)\n", q.order_by.len()));
    }
    if q.limit.is_some() || q.offset.is_some() {
        out.push_str(&format!(
            "{pad}Slice (limit={:?}, offset={:?})\n",
            q.limit, q.offset
        ));
    }
}

fn format_explain_set_expr(
    body: &BoundSetExpr,
    store: &GraphStore,
    params: &BoundParams,
    indent: usize,
    out: &mut String,
) {
    let pad = "  ".repeat(indent);
    match body {
        BoundSetExpr::SetOperation {
            op,
            all,
            left,
            right,
            ..
        } => {
            out.push_str(&format!("{pad}SetOp ({:?}, all={})\n", op, all));
            format_explain_set_expr(left, store, params, indent + 1, out);
            format_explain_set_expr(right, store, params, indent + 1, out);
        }
        BoundSetExpr::Select(sel) => {
            let lowered = lower_select(sel, store, params);
            out.push_str(&format!(
                "{pad}Project (distinct={}, cols=[{}])\n",
                sel.distinct,
                sel.output_columns.join(", ")
            ));
            match &lowered.adr017_guard {
                Adr017GroupingGuard::NoGrouping => {}
                Adr017GroupingGuard::GlobalAggregate => {
                    out.push_str(&format!("{pad}  GlobalAggregate\n"));
                }
                Adr017GroupingGuard::UniqueNodeIdentity {
                    qualifier,
                    label,
                    key_column,
                } => {
                    out.push_str(&format!(
                        "{pad}  GroupBy [ADR-017: unique node identity {qualifier}.{key_column} on :{}]\n",
                        label.as_str()
                    ));
                }
                Adr017GroupingGuard::NonUniquePropertyRequiresHashGroup => {
                    out.push_str(&format!(
                        "{pad}  HashAggregate [ADR-017 guard: non-unique property GROUP BY -> terminal AdjacencyCountAggregate forbidden]\n"
                    ));
                }
            }
            if let Some(adj) = &lowered.adjacency_degree_agg {
                out.push_str(&format!(
                    "{pad}  Lowered LogicalPlanNode (ADR-017 degree fast-path):\n{}",
                    indent_lines(&format!("{:?}", adj.logical_plan), indent + 2)
                ));
                return;
            }
            for ns in &lowered.node_scans {
                out.push_str(&format!(
                    "{pad}  VirtualNodeView ({} AS {}) -> LogicalPlanNode: {:?}\n",
                    ns.label.as_str(),
                    ns.alias,
                    ns.logical_plan
                ));
            }
            for gt in &lowered.graph_tables {
                out.push_str(&format!(
                    "{pad}  GraphTable (AS {}, Dialect::Gql)\n",
                    gt.alias
                ));
                if let Some(hr) = &gt.hierarchy_rewrite {
                    out.push_str(&format!("{pad}    OEH HierarchyRewrite: {:?}\n", hr));
                }
                if let Some(lp) = &gt.logical_plan {
                    out.push_str(&format!(
                        "{pad}    LogicalPlanNode: {:?}\n",
                        lp
                    ));
                }
            }
            for twj in &sel.from {
                format_other_relation(&twj.relation, store, params, indent + 1, out);
                for j in &twj.joins {
                    out.push_str(&format!("{pad}  Join ({:?})\n", j.join_type));
                    format_other_relation(&j.relation, store, params, indent + 2, out);
                }
            }
        }
    }
}

fn format_other_relation(
    rel: &BoundRelation,
    store: &GraphStore,
    params: &BoundParams,
    indent: usize,
    out: &mut String,
) {
    let pad = "  ".repeat(indent);
    match rel {
        BoundRelation::InfoSchemaTables { alias } => {
            out.push_str(&format!("{pad}InformationSchemaTables (AS {alias})\n"));
        }
        BoundRelation::InfoSchemaColumns { alias } => {
            out.push_str(&format!("{pad}InformationSchemaColumns (AS {alias})\n"));
        }
        BoundRelation::EdgeView {
            edge_type, alias, ..
        } => {
            out.push_str(&format!(
                "{pad}VirtualEdgeView (:{} AS {alias})\n",
                edge_type.as_str()
            ));
        }
        BoundRelation::CteRef {
            cte_name, alias, ..
        } => {
            out.push_str(&format!("{pad}CteScan ({cte_name} AS {alias})\n"));
        }
        BoundRelation::Subquery { query, alias, .. } => {
            out.push_str(&format!("{pad}Subquery (AS {alias})\n"));
            format_explain_query(query, store, params, indent + 1, out);
        }
        _ => {}
    }
}

fn indent_lines(text: &str, indent: usize) -> String {
    let pad = "  ".repeat(indent);
    text.lines()
        .map(|l| format!("{pad}{l}\n"))
        .collect::<String>()
}

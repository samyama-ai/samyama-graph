//! Vectorized `(NodeId, EdgeId)` ID-only late-materialization pipeline across
//! MVCC version chains (`PERF-09` / `PERF-10`, `#2590`).
//!
//! # First-Principles Design
//!
//! In an MVCC property graph (`GraphStore` + `ColumnStore`), calling
//! [`GraphStore::get_node_at_version`] early during `Scan` or intermediate
//! `Expand` hops pays two compounding penalties on tuples that downstream
//! `ExpandInto`, `Leapfrog` (WCOJ), selective `Filter`, or `LIMIT` discard:
//! 1. **All-column eager gather**: every column of the intermediate node is read
//!    and cloned into a transient `PropertyMap`.
//! 2. **Full MVCC undo-chain replay**: every `NodeUndo` delta newer than
//!    `snapshot_version` is replayed across all modified keys of intermediate nodes.
//!
//! [`execute_id_late_pipeline`] pins a lock-free [`SnapshotEpochPin`](crate::graph::store::SnapshotEpochPin)
//! on `&GraphStore` (preventing `gc_auto` / `gc_versions` from truncating needed
//! undo deltas without blocking concurrent writers), executes intermediate
//! `Scan`, `Expand`, `ExpandInto`, `LeapfrogIntersect`, topology filters, and
//! `LIMIT` strictly over compact 8-byte `(NodeId, EdgeId)` column vectors, and
//! resolves single-column [`GraphStore::resolve_node_property_at_version`] ONLY
//! at the latest required predicate or final projection!

use std::collections::HashMap;
use serde::{Deserialize, Serialize};

use crate::graph::{EdgeId, EdgeType, GraphStore, Label, NodeId, PropertyValue};

/// Vectorized batch of compact `(NodeId, EdgeId)` binding tuples.
#[derive(Debug, Clone, Default)]
pub struct IdTupleBatch {
    /// Columnar `NodeId` lanes: `node_cols[col_idx][row_idx]`.
    pub node_cols: Vec<Vec<NodeId>>,
    /// Columnar `EdgeId` lanes: `edge_cols[edge_col_idx][row_idx]`.
    pub edge_cols: Vec<Vec<EdgeId>>,
    pub num_rows: usize,
}

impl IdTupleBatch {
    pub fn with_single_node_col(ids: Vec<NodeId>) -> Self {
        let n = ids.len();
        Self {
            node_cols: vec![ids],
            edge_cols: Vec::new(),
            num_rows: n,
        }
    }

    pub fn empty(num_node_cols: usize, num_edge_cols: usize) -> Self {
        Self {
            node_cols: vec![Vec::new(); num_node_cols],
            edge_cols: vec![Vec::new(); num_edge_cols],
            num_rows: 0,
        }
    }
}

/// Declarative operators in an ID-only MVCC late-materialization traversal pipeline.
#[derive(Debug, Clone)]
pub enum MvccPipelineStage {
    /// Seed `node_col = 0` with all nodes carrying `label` visible at `snapshot_version`.
    ScanLabel { label: Label },
    /// Expand from `from_col` along `edge_type` (`reverse = false` outgoing, `true` incoming),
    /// appending a new `NodeId` column and `EdgeId` column.
    ExpandIds {
        from_col: usize,
        edge_type: Option<EdgeType>,
        reverse: bool,
        target_label: Option<Label>,
    },
    /// Semi-join / closure check verifying an MVCC-visible edge exists from `src_col -> dst_col`.
    ExpandIntoIds {
        src_col: usize,
        dst_col: usize,
        edge_type: Option<EdgeType>,
    },
    /// Sorted WCOJ Leapfrog intersection finding `c` in `N_out(col_a) ∩ N_in(col_b)`
    /// purely over `NodeId` slices under MVCC visibility.
    LeapfrogIntersectIds {
        col_a_out: usize,
        col_b_in: usize,
        edge_type: Option<EdgeType>,
        target_label: Option<Label>,
    },
    /// Pure topology filter (`out_degree(node_col) >= min_degree`) requiring zero property reads.
    FilterTopologyMinOutDegree {
        node_col: usize,
        min_degree: usize,
    },
    /// Late single-column equality filter resolved at `snapshot_version`.
    FilterLateNodePropertyEq {
        node_col: usize,
        key: String,
        expected: PropertyValue,
    },
    /// Late single-column integer range filter `[min_inclusive, max_inclusive]` at `snapshot_version`.
    FilterLateNodePropertyRange {
        node_col: usize,
        key: String,
        min_inclusive: i64,
        max_inclusive: i64,
    },
    /// Truncate surviving ID tuples prior to downstream final projection.
    Limit { max_rows: usize },
}

/// Exact work attribution comparing ID-only late materialization against eager MVCC materialization.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MvccPipelineMetrics {
    pub snapshot_version: u64,
    pub intermediate_tuples_traversed: usize,
    pub surviving_tuples: usize,
    /// Number of individual `(entity_id, property_key)` reads performed.
    pub column_gathers: usize,
    /// Number of `NodeUndo` / `EdgeUndo` delta entries walked across MVCC version chains.
    pub mvcc_undo_entries_walked: usize,
    /// Number of full `Node` structs materialized (`0` for the ID-only pipeline!).
    pub full_node_materializations: usize,
}

impl MvccPipelineMetrics {
    /// Total property + MVCC undo read operations (`column_gathers + mvcc_undo_entries_walked`).
    pub fn total_property_and_mvcc_reads(&self) -> usize {
        self.column_gathers + self.mvcc_undo_entries_walked
    }
}

/// Execute `stages` using the **ID-only late-materialization pipeline** under a
/// lock-free [`SnapshotEpochPin`](crate::graph::store::SnapshotEpochPin) (`#2590`).
pub fn execute_id_late_pipeline(
    store: &GraphStore,
    stages: &[MvccPipelineStage],
    projections: &[(usize, String)],
    explicit_snapshot: Option<u64>,
) -> (Vec<Vec<Option<PropertyValue>>>, MvccPipelineMetrics) {
    let pin = match explicit_snapshot {
        Some(v) => store.pin_snapshot_version(v),
        None => store.pin_snapshot_epoch(),
    };
    let snap = pin.version();
    let mut metrics = MvccPipelineMetrics {
        snapshot_version: snap,
        ..MvccPipelineMetrics::default()
    };

    let mut batch = IdTupleBatch::default();

    for stage in stages {
        match stage {
            MvccPipelineStage::ScanLabel { label } => {
                // Seed IDs from label bitmap + O(1) MVCC birth/label check (zero property gather!)
                let mut candidates = store.node_ids_by_label(label, None);
                candidates.sort_unstable_by_key(|id| id.as_u64());
                let mut visible = Vec::with_capacity(candidates.len());
                for id in candidates {
                    let (has_lbl, undo_steps) = store.node_has_label_at_version(id, label, snap);
                    metrics.mvcc_undo_entries_walked += undo_steps;
                    if has_lbl {
                        visible.push(id);
                    }
                }
                metrics.intermediate_tuples_traversed += visible.len();
                batch = IdTupleBatch::with_single_node_col(visible);
            }
            MvccPipelineStage::ExpandIds {
                from_col,
                edge_type,
                reverse,
                target_label,
            } => {
                if *from_col >= batch.node_cols.len() || batch.num_rows == 0 {
                    batch = IdTupleBatch::empty(
                        batch.node_cols.len() + 1,
                        batch.edge_cols.len() + 1,
                    );
                    continue;
                }
                let mut next_nodes: Vec<Vec<NodeId>> =
                    vec![Vec::new(); batch.node_cols.len() + 1];
                let mut next_edges: Vec<Vec<EdgeId>> =
                    vec![Vec::new(); batch.edge_cols.len() + 1];
                let new_ncol = batch.node_cols.len();
                let new_ecol = batch.edge_cols.len();

                for row in 0..batch.num_rows {
                    let src_id = batch.node_cols[*from_col][row];
                    let neighbors = collect_visible_neighbors(
                        store,
                        src_id,
                        edge_type.as_ref(),
                        *reverse,
                        snap,
                    );
                    for (nbr_id, eid) in neighbors {
                        if let Some(ref req_lbl) = target_label {
                            let (ok, steps) =
                                store.node_has_label_at_version(nbr_id, req_lbl, snap);
                            metrics.mvcc_undo_entries_walked += steps;
                            if !ok {
                                continue;
                            }
                        } else if !store.is_node_visible_at_version(nbr_id, snap) {
                            continue;
                        }
                        for c in 0..batch.node_cols.len() {
                            next_nodes[c].push(batch.node_cols[c][row]);
                        }
                        next_nodes[new_ncol].push(nbr_id);
                        for ec in 0..batch.edge_cols.len() {
                            next_edges[ec].push(batch.edge_cols[ec][row]);
                        }
                        next_edges[new_ecol].push(eid);
                    }
                }
                let new_len = next_nodes.first().map(Vec::len).unwrap_or(0);
                metrics.intermediate_tuples_traversed += new_len;
                batch = IdTupleBatch {
                    node_cols: next_nodes,
                    edge_cols: next_edges,
                    num_rows: new_len,
                };
            }
            MvccPipelineStage::ExpandIntoIds {
                src_col,
                dst_col,
                edge_type,
            } => {
                if *src_col >= batch.node_cols.len()
                    || *dst_col >= batch.node_cols.len()
                    || batch.num_rows == 0
                {
                    batch = IdTupleBatch::empty(batch.node_cols.len(), batch.edge_cols.len());
                    continue;
                }
                let mut keep_rows = Vec::new();
                for row in 0..batch.num_rows {
                    let u = batch.node_cols[*src_col][row];
                    let v = batch.node_cols[*dst_col][row];
                    let found = collect_visible_neighbors(store, u, edge_type.as_ref(), false, snap)
                        .into_iter()
                        .any(|(nbr, _)| nbr == v);
                    if found {
                        keep_rows.push(row);
                    }
                }
                batch = retain_rows(&batch, &keep_rows);
            }
            MvccPipelineStage::LeapfrogIntersectIds {
                col_a_out,
                col_b_in,
                edge_type,
                target_label,
            } => {
                if *col_a_out >= batch.node_cols.len()
                    || *col_b_in >= batch.node_cols.len()
                    || batch.num_rows == 0
                {
                    batch = IdTupleBatch::empty(batch.node_cols.len() + 1, batch.edge_cols.len());
                    continue;
                }
                let mut next_nodes: Vec<Vec<NodeId>> =
                    vec![Vec::new(); batch.node_cols.len() + 1];
                let mut next_edges: Vec<Vec<EdgeId>> = vec![Vec::new(); batch.edge_cols.len()];
                let new_ncol = batch.node_cols.len();

                for row in 0..batch.num_rows {
                    let a = batch.node_cols[*col_a_out][row];
                    let b = batch.node_cols[*col_b_in][row];
                    let mut a_out: Vec<u64> =
                        collect_visible_neighbors(store, a, edge_type.as_ref(), false, snap)
                            .into_iter()
                            .map(|(n, _)| n.as_u64())
                            .collect();
                    let mut b_in: Vec<u64> =
                        collect_visible_neighbors(store, b, edge_type.as_ref(), true, snap)
                            .into_iter()
                            .map(|(n, _)| n.as_u64())
                            .collect();
                    a_out.sort_unstable();
                    a_out.dedup();
                    b_in.sort_unstable();
                    b_in.dedup();

                    // Sorted two-pointer Leapfrog intersection over raw 8-byte u64 IDs!
                    let mut ia = 0usize;
                    let mut ib = 0usize;
                    while ia < a_out.len() && ib < b_in.len() {
                        match a_out[ia].cmp(&b_in[ib]) {
                            std::cmp::Ordering::Less => ia += 1,
                            std::cmp::Ordering::Greater => ib += 1,
                            std::cmp::Ordering::Equal => {
                                let cand = NodeId::new(a_out[ia]);
                                ia += 1;
                                ib += 1;
                                let ok = if let Some(ref lbl) = target_label {
                                    let (has_l, steps) =
                                        store.node_has_label_at_version(cand, lbl, snap);
                                    metrics.mvcc_undo_entries_walked += steps;
                                    has_l
                                } else {
                                    store.is_node_visible_at_version(cand, snap)
                                };
                                if ok {
                                    for c in 0..batch.node_cols.len() {
                                        next_nodes[c].push(batch.node_cols[c][row]);
                                    }
                                    next_nodes[new_ncol].push(cand);
                                    for ec in 0..batch.edge_cols.len() {
                                        next_edges[ec].push(batch.edge_cols[ec][row]);
                                    }
                                }
                            }
                        }
                    }
                }
                let new_len = next_nodes.first().map(Vec::len).unwrap_or(0);
                metrics.intermediate_tuples_traversed += new_len;
                batch = IdTupleBatch {
                    node_cols: next_nodes,
                    edge_cols: next_edges,
                    num_rows: new_len,
                };
            }
            MvccPipelineStage::FilterTopologyMinOutDegree {
                node_col,
                min_degree,
            } => {
                if *node_col >= batch.node_cols.len() {
                    continue;
                }
                let mut keep = Vec::new();
                for row in 0..batch.num_rows {
                    let nid = batch.node_cols[*node_col][row];
                    let deg = collect_visible_neighbors(store, nid, None, false, snap).len();
                    if deg >= *min_degree {
                        keep.push(row);
                    }
                }
                batch = retain_rows(&batch, &keep);
            }
            MvccPipelineStage::FilterLateNodePropertyEq {
                node_col,
                key,
                expected,
            } => {
                if *node_col >= batch.node_cols.len() {
                    continue;
                }
                let mut distinct_cache: HashMap<NodeId, Option<PropertyValue>> = HashMap::new();
                let mut keep = Vec::new();
                for row in 0..batch.num_rows {
                    let nid = batch.node_cols[*node_col][row];
                    let val = distinct_cache.entry(nid).or_insert_with(|| {
                        metrics.column_gathers += 1;
                        let (v, steps) = store.resolve_node_property_at_version(nid, key, snap);
                        metrics.mvcc_undo_entries_walked += steps;
                        v
                    });
                    if val.as_ref() == Some(expected) {
                        keep.push(row);
                    }
                }
                batch = retain_rows(&batch, &keep);
            }
            MvccPipelineStage::FilterLateNodePropertyRange {
                node_col,
                key,
                min_inclusive,
                max_inclusive,
            } => {
                if *node_col >= batch.node_cols.len() {
                    continue;
                }
                let mut distinct_cache: HashMap<NodeId, Option<PropertyValue>> = HashMap::new();
                let mut keep = Vec::new();
                for row in 0..batch.num_rows {
                    let nid = batch.node_cols[*node_col][row];
                    let val = distinct_cache.entry(nid).or_insert_with(|| {
                        metrics.column_gathers += 1;
                        let (v, steps) = store.resolve_node_property_at_version(nid, key, snap);
                        metrics.mvcc_undo_entries_walked += steps;
                        v
                    });
                    if let Some(PropertyValue::Integer(n)) = val {
                        if *n >= *min_inclusive && *n <= *max_inclusive {
                            keep.push(row);
                        }
                    }
                }
                batch = retain_rows(&batch, &keep);
            }
            MvccPipelineStage::Limit { max_rows } => {
                if batch.num_rows > *max_rows {
                    for col in &mut batch.node_cols {
                        col.truncate(*max_rows);
                    }
                    for ecol in &mut batch.edge_cols {
                        ecol.truncate(*max_rows);
                    }
                    batch.num_rows = *max_rows;
                }
            }
        }
    }

    metrics.surviving_tuples = batch.num_rows;

    // Final late materialization: gather ONLY the projected columns on surviving tuples!
    let mut out_rows = Vec::with_capacity(batch.num_rows);
    for row in 0..batch.num_rows {
        let mut proj = Vec::with_capacity(projections.len());
        for (ncol, key) in projections {
            if let Some(col) = batch.node_cols.get(*ncol) {
                metrics.column_gathers += 1;
                let (val, steps) = store.resolve_node_property_at_version(col[row], key, snap);
                metrics.mvcc_undo_entries_walked += steps;
                proj.push(val);
            } else {
                proj.push(None);
            }
        }
        out_rows.push(proj);
    }

    drop(pin);
    (out_rows, metrics)
}

/// Reference **eager MVCC materialization** baseline executing the exact same
/// `stages` and `projections` by calling [`GraphStore::get_node_at_version`]
/// at every scan and expand hop (`#2590` ablation comparator).
pub fn execute_eager_mvcc_baseline(
    store: &GraphStore,
    stages: &[MvccPipelineStage],
    projections: &[(usize, String)],
    explicit_snapshot: Option<u64>,
) -> (Vec<Vec<Option<PropertyValue>>>, MvccPipelineMetrics) {
    let snap = explicit_snapshot.unwrap_or(store.current_version);
    let mut metrics = MvccPipelineMetrics {
        snapshot_version: snap,
        ..MvccPipelineMetrics::default()
    };

    // Each tuple in the eager baseline carries materialized `crate::graph::Node` snapshots!
    let mut rows: Vec<Vec<crate::graph::Node>> = Vec::new();

    for stage in stages {
        match stage {
            MvccPipelineStage::ScanLabel { label } => {
                let mut candidates = store.node_ids_by_label(label, None);
                candidates.sort_unstable_by_key(|id| id.as_u64());
                let mut next = Vec::new();
                for id in candidates {
                    let (_, steps) = store.node_has_label_at_version(id, label, snap);
                    metrics.mvcc_undo_entries_walked += steps;
                    metrics.full_node_materializations += 1;
                    if let Some(mat_node) = store.get_node_at_version(id, snap) {
                        metrics.column_gathers += mat_node.properties.len().max(1);
                        if mat_node.has_label(label) {
                            next.push(vec![mat_node]);
                        }
                    }
                }
                metrics.intermediate_tuples_traversed += next.len();
                rows = next;
            }
            MvccPipelineStage::ExpandIds {
                from_col,
                edge_type,
                reverse,
                target_label,
            } => {
                let mut next = Vec::new();
                for tup in &rows {
                    let Some(src_node) = tup.get(*from_col) else {
                        continue;
                    };
                    let neighbors = collect_visible_neighbors(
                        store,
                        src_node.id,
                        edge_type.as_ref(),
                        *reverse,
                        snap,
                    );
                    for (nbr_id, _) in neighbors {
                        let (_, steps) = store.resolve_node_property_at_version(nbr_id, "__probe", snap);
                        metrics.mvcc_undo_entries_walked += steps;
                        metrics.full_node_materializations += 1;
                        if let Some(mat_nbr) = store.get_node_at_version(nbr_id, snap) {
                            metrics.column_gathers += mat_nbr.properties.len().max(1);
                            if target_label
                                .as_ref()
                                .is_none_or(|req| mat_nbr.has_label(req))
                            {
                                let mut extended = tup.clone();
                                extended.push(mat_nbr);
                                next.push(extended);
                            }
                        }
                    }
                }
                metrics.intermediate_tuples_traversed += next.len();
                rows = next;
            }
            MvccPipelineStage::ExpandIntoIds {
                src_col,
                dst_col,
                edge_type,
            } => {
                rows.retain(|tup| {
                    let (Some(u), Some(v)) = (tup.get(*src_col), tup.get(*dst_col)) else {
                        return false;
                    };
                    collect_visible_neighbors(store, u.id, edge_type.as_ref(), false, snap)
                        .into_iter()
                        .any(|(nbr, _)| nbr == v.id)
                });
            }
            MvccPipelineStage::LeapfrogIntersectIds {
                col_a_out,
                col_b_in,
                edge_type,
                target_label,
            } => {
                let mut next = Vec::new();
                for tup in &rows {
                    let (Some(a), Some(b)) = (tup.get(*col_a_out), tup.get(*col_b_in)) else {
                        continue;
                    };
                    let mut a_out: Vec<u64> =
                        collect_visible_neighbors(store, a.id, edge_type.as_ref(), false, snap)
                            .into_iter()
                            .map(|(n, _)| n.as_u64())
                            .collect();
                    let mut b_in: Vec<u64> =
                        collect_visible_neighbors(store, b.id, edge_type.as_ref(), true, snap)
                            .into_iter()
                            .map(|(n, _)| n.as_u64())
                            .collect();
                    a_out.sort_unstable();
                    a_out.dedup();
                    b_in.sort_unstable();
                    b_in.dedup();
                    for cand_raw in a_out {
                        if b_in.binary_search(&cand_raw).is_ok() {
                            let cid = NodeId::new(cand_raw);
                            let (_, steps) =
                                store.resolve_node_property_at_version(cid, "__probe", snap);
                            metrics.mvcc_undo_entries_walked += steps;
                            metrics.full_node_materializations += 1;
                            if let Some(mat) = store.get_node_at_version(cid, snap) {
                                metrics.column_gathers += mat.properties.len().max(1);
                                if target_label.as_ref().is_none_or(|req| mat.has_label(req)) {
                                    let mut ext = tup.clone();
                                    ext.push(mat);
                                    next.push(ext);
                                }
                            }
                        }
                    }
                }
                metrics.intermediate_tuples_traversed += next.len();
                rows = next;
            }
            MvccPipelineStage::FilterTopologyMinOutDegree {
                node_col,
                min_degree,
            } => {
                rows.retain(|tup| {
                    tup.get(*node_col).is_some_and(|n| {
                        collect_visible_neighbors(store, n.id, None, false, snap).len()
                            >= *min_degree
                    })
                });
            }
            MvccPipelineStage::FilterLateNodePropertyEq {
                node_col,
                key,
                expected,
            } => {
                rows.retain(|tup| {
                    tup.get(*node_col)
                        .and_then(|n| n.get_property(key))
                        .is_some_and(|v| v == expected)
                });
            }
            MvccPipelineStage::FilterLateNodePropertyRange {
                node_col,
                key,
                min_inclusive,
                max_inclusive,
            } => {
                rows.retain(|tup| {
                    tup.get(*node_col)
                        .and_then(|n| n.get_property(key))
                        .is_some_and(|v| {
                            matches!(v, PropertyValue::Integer(x) if *x >= *min_inclusive && *x <= *max_inclusive)
                        })
                });
            }
            MvccPipelineStage::Limit { max_rows } => {
                rows.truncate(*max_rows);
            }
        }
    }

    metrics.surviving_tuples = rows.len();
    let out = rows
        .into_iter()
        .map(|tup| {
            projections
                .iter()
                .map(|(ncol, key)| tup.get(*ncol).and_then(|n| n.get_property(key).cloned()))
                .collect()
        })
        .collect();
    (out, metrics)
}

fn collect_visible_neighbors(
    store: &GraphStore,
    node_id: NodeId,
    edge_type: Option<&EdgeType>,
    reverse: bool,
    snap: u64,
) -> Vec<(NodeId, EdgeId)> {
    let idx = node_id.as_u64() as usize;
    let mut pairs = if reverse {
        let mut v = store.frozen_incoming_neighbors(idx);
        v.extend_from_slice(store.get_incoming_neighbor_slice(node_id));
        v
    } else {
        let mut v = store.frozen_outgoing_neighbors(idx);
        v.extend_from_slice(store.get_outgoing_neighbor_slice(node_id));
        v
    };
    pairs.retain(|&(_, eid)| {
        if !store.is_edge_visible_at_version(eid, snap) {
            return false;
        }
        match edge_type {
            None => true,
            Some(req) => store
                .get_edge_type(eid)
                .is_some_and(|et| et.as_str() == req.as_str()),
        }
    });
    pairs
}

fn retain_rows(batch: &IdTupleBatch, keep: &[usize]) -> IdTupleBatch {
    let mut next_nodes = Vec::with_capacity(batch.node_cols.len());
    for col in &batch.node_cols {
        let mut filtered = Vec::with_capacity(keep.len());
        for &r in keep {
            filtered.push(col[r]);
        }
        next_nodes.push(filtered);
    }
    let mut next_edges = Vec::with_capacity(batch.edge_cols.len());
    for ecol in &batch.edge_cols {
        let mut filtered = Vec::with_capacity(keep.len());
        for &r in keep {
            filtered.push(ecol[r]);
        }
        next_edges.push(filtered);
    }
    IdTupleBatch {
        node_cols: next_nodes,
        edge_cols: next_edges,
        num_rows: keep.len(),
    }
}

//! The vectorized kernels (#1688) on a real store's dense columns give what
//! reading the same rows one property at a time gives.

use samyama::graph::storage::simd::{self, CmpOp};
use samyama::graph::{GraphStore, NodeId, PropertyValue};

/// 5,000 nodes, of which every seventh has no `score` and no `rank`.
fn store() -> (GraphStore, Vec<NodeId>) {
    let mut store = GraphStore::new();
    let mut ids = Vec::new();
    for i in 0..5_000i64 {
        let id = store.create_node("Item");
        if i % 7 != 0 {
            store.set_column_property(id, "score", PropertyValue::Float((i % 113) as f64 * 0.5 - 20.0));
            store.set_column_property(id, "rank", PropertyValue::Integer((i * 7919) % 1009 - 500));
        }
        ids.push(id);
    }
    (store, ids)
}

#[test]
fn a_bulk_loaded_numeric_column_is_dense_and_the_kernels_read_it_as_row_reads_do() {
    let (store, ids) = store();
    let score = store.node_columns.get_column("score").expect("score column");
    let rank = store.node_columns.get_column("rank").expect("rank column");
    let (fbase, fvals, fpresent) = score.dense_f64().expect("a 6/7-full float column is dense");
    let (ibase, ivals, ipresent) = rank.dense_i64().expect("a 6/7-full integer column is dense");

    // Row reads, the reference.
    let rows: Vec<(usize, Option<f64>, Option<i64>)> = ids
        .iter()
        .map(|id| {
            let idx = id.as_u64() as usize;
            let f = match score.get(idx) {
                PropertyValue::Float(f) if score.has(idx) => Some(f),
                _ => None,
            };
            let i = match rank.get(idx) {
                PropertyValue::Integer(i) if rank.has(idx) => Some(i),
                _ => None,
            };
            (idx, f, i)
        })
        .collect();

    for op in CmpOp::ALL {
        let mask = simd::filter_f64(fvals, fpresent, op, 3.0);
        let mut got = Vec::new();
        simd::for_each_selected(fvals.len(), &mask, |s| got.push(fbase + s));
        let want: Vec<usize> = rows
            .iter()
            .filter(|(_, f, _)| f.is_some_and(|v| match op {
                CmpOp::Eq => v == 3.0,
                CmpOp::Ne => v != 3.0,
                CmpOp::Lt => v < 3.0,
                CmpOp::Le => v <= 3.0,
                CmpOp::Gt => v > 3.0,
                CmpOp::Ge => v >= 3.0,
            }))
            .map(|(idx, ..)| *idx)
            .collect();
        assert_eq!(got, want, "score {op:?} 3.0");

        let mask = simd::filter_i64(ivals, ipresent, op, 0);
        let mut got = Vec::new();
        simd::for_each_selected(ivals.len(), &mask, |s| got.push(ibase + s));
        let want: Vec<usize> = rows
            .iter()
            .filter(|(_, _, i)| i.is_some_and(|v| match op {
                CmpOp::Eq => v == 0,
                CmpOp::Ne => v != 0,
                CmpOp::Lt => v < 0,
                CmpOp::Le => v <= 0,
                CmpOp::Gt => v > 0,
                CmpOp::Ge => v >= 0,
            }))
            .map(|(idx, ..)| *idx)
            .collect();
        assert_eq!(got, want, "rank {op:?} 0");
    }

    // Aggregates over every present row.
    let ints: Vec<i64> = rows.iter().filter_map(|r| r.2).collect();
    assert_eq!(simd::sum_i64(ivals, ipresent), ints.iter().map(|v| *v as i128).sum::<i128>());
    assert_eq!(simd::min_max_i64(ivals, ipresent), Some((*ints.iter().min().unwrap(), *ints.iter().max().unwrap())));
    assert_eq!(simd::count(ivals.len(), ipresent), ints.len());
    let floats: Vec<f64> = rows.iter().filter_map(|r| r.1).collect();
    let want: f64 = floats.iter().sum();
    assert!((simd::sum_f64(fvals, fpresent) - want).abs() < 1e-6, "sum of score");
    let lo = floats.iter().copied().fold(f64::INFINITY, f64::min);
    let hi = floats.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    assert_eq!(simd::min_max_f64(fvals, fpresent), Some((lo, hi)));

    // A filter composes with an aggregate: sum(rank) where rank > 0.
    let positive = simd::filter_i64(ivals, ipresent, CmpOp::Gt, 0);
    assert_eq!(
        simd::sum_i64(ivals, &positive),
        ints.iter().filter(|v| **v > 0).map(|v| *v as i128).sum::<i128>()
    );
}

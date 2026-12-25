//! Regression & plan-shape suite for #2640:
//! `LOAD CSV` and `LOAD PARQUET` followed directly by `MATCH` must treat the
//! `LOAD` variable as an upstream row binding and plan `CorrelatedIndexLookup`
//! per row (just like `WITH row` or `UNWIND`), never scanning every node pair.

use std::sync::Mutex;

use samyama::graph::{GraphStore, Label, PropertyValue};
use samyama::query::csv_source::set_import_root;
use samyama::query::executor::Value;
use samyama::query::QueryEngine;

static IMPORT_ROOT_LOCK: Mutex<()> = Mutex::new(());

fn explain_plan(engine: &QueryEngine, store: &GraphStore, query: &str) -> String {
    let res = engine
        .execute(&format!("EXPLAIN {query}"), store)
        .unwrap_or_else(|e| panic!("EXPLAIN `{query}` failed: {e}"));
    let text = match res.records[0].get("plan") {
        Some(Value::Property(PropertyValue::String(s))) => s.clone(),
        other => panic!("unexpected EXPLAIN record: {other:?}"),
    };
    assert!(
        samyama::query::executor::undescribed_plan_lines(&text).is_empty(),
        "plan tree truncated at undescribed operator (#1826):\n{text}"
    );
    text
}

fn seed_indexed_store(engine: &QueryEngine, count: i64, indexed: bool) -> GraphStore {
    let mut store = GraphStore::new();
    engine
        .execute_mut(
            &format!("UNWIND range(1, {count}) AS i CREATE (:P {{id: i, tag: i % 3}})"),
            &mut store,
            "default",
        )
        .expect("seed :P nodes");
    if indexed {
        engine
            .execute_mut("CREATE INDEX ON :P(id)", &mut store, "default")
            .expect("create index on :P(id)");
    }
    store
}

#[test]
fn load_csv_direct_match_plans_correlated_index_lookup_without_with_barrier() {
    let _guard = IMPORT_ROOT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    set_import_root(Some(dir.path())).expect("set_import_root");

    // 500 edges over 2,000 :P nodes — the exact #2640 reproducer that took >10 min before.
    let mut csv = String::from("src,dst\n");
    for i in 1..=500 {
        let dst = (i * 7) % 2000 + 1;
        csv.push_str(&format!("{i},{dst}\n"));
    }
    std::fs::write(dir.path().join("k.csv"), &csv).expect("write k.csv");

    let engine = QueryEngine::new();
    let mut store = seed_indexed_store(&engine, 2000, true);

    let direct_q = "LOAD CSV WITH HEADERS FROM 'k.csv' AS row \
                    MATCH (a:P {id: toInteger(row.src)}), (b:P {id: toInteger(row.dst)}) \
                    CREATE (a)-[:KNOWS]->(b)";
    let with_q = "LOAD CSV WITH HEADERS FROM 'k.csv' AS row \
                  WITH row \
                  MATCH (a:P {id: toInteger(row.src)}), (b:P {id: toInteger(row.dst)}) \
                  CREATE (a)-[:KNOWS]->(b)";

    let direct_plan = explain_plan(&engine, &store, direct_q);
    let with_plan = explain_plan(&engine, &store, with_q);

    // Both forms must plan two CorrelatedIndexLookup operators over LoadCsv with NO CartesianProduct or NodeScan.
    assert_eq!(
        direct_plan.matches("CorrelatedIndexLookup").count(),
        2,
        "direct LOAD CSV -> MATCH must plan 2 CorrelatedIndexLookup operators:\n{direct_plan}"
    );
    assert_eq!(
        direct_plan.matches("CorrelatedIndexLookup").count(),
        with_plan.matches("CorrelatedIndexLookup").count(),
        "direct plan vs WITH row plan mismatch:\ndirect:\n{direct_plan}\nwith:\n{with_plan}"
    );
    assert!(
        !direct_plan.contains("CartesianProduct"),
        "direct LOAD CSV -> MATCH must not plan CartesianProduct:\n{direct_plan}"
    );
    assert!(
        !direct_plan.contains("NodeScan"),
        "direct LOAD CSV -> MATCH must not plan NodeScan:\n{direct_plan}"
    );
    assert!(
        !direct_plan.contains("Filter ("),
        "exact CorrelatedIndexLookup equalities must not leave a redundant top-level Filter:\n{direct_plan}"
    );

    // Execute all 500 edge creations against the 2,000-node graph and verify exact edge count.
    engine
        .execute_mut(direct_q, &mut store, "default")
        .expect("execute 500 CSV edge creates");
    let cnt = engine
        .execute("MATCH (:P)-[r:KNOWS]->(:P) RETURN count(r) AS c", &store)
        .expect("count KNOWS edges");
    assert_eq!(cnt.records[0].get("c"), Some(&Value::Property(500_i64.into())));
}

#[test]
fn load_csv_direct_match_preserves_exact_semantics_across_where_and_optional_match() {
    let _guard = IMPORT_ROOT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    set_import_root(Some(dir.path())).expect("set_import_root");

    // Duplicate rows, missing target (9999), and extra residual predicate check.
    let csv = "src,dst\n1,2\n1,2\n3,9999\n4,6\n5,6\n";
    std::fs::write(dir.path().join("edges.csv"), csv).expect("write edges.csv");

    let engine = QueryEngine::new();
    let indexed = seed_indexed_store(&engine, 20, true);
    let plain = seed_indexed_store(&engine, 20, false);

    // 1. Explicit WHERE with extra non-index residual predicate (`b.tag = 0`, satisfied by b.id = 6)
    let where_q = "LOAD CSV WITH HEADERS FROM 'edges.csv' AS row \
                   MATCH (a:P), (b:P) \
                   WHERE a.id = toInteger(row.src) AND b.id = toInteger(row.dst) AND b.tag = 0 \
                   RETURN a.id AS s, b.id AS d ORDER BY s, d";
    let where_plan = explain_plan(&engine, &indexed, where_q);
    assert_eq!(
        where_plan.matches("CorrelatedIndexLookup").count(),
        2,
        "{where_plan}"
    );
    let pair_vec = |recs: &[samyama::query::Record]| -> Vec<(Option<Value>, Option<Value>)> {
        recs.iter()
            .map(|r| (r.get("s").cloned(), r.get("d").cloned()))
            .collect()
    };

    let idx_rows = pair_vec(&engine.execute(where_q, &indexed).expect("indexed where_q").records);
    let pln_rows = pair_vec(&engine.execute(where_q, &plain).expect("plain where_q").records);
    assert_eq!(idx_rows, pln_rows);
    assert_eq!(idx_rows.len(), 2); // (4, 6) and (5, 6)

    // 2. OPTIONAL MATCH after LOAD CSV must preserve unmatched CSV rows (row 3 -> 9999 emits null `b`)
    let opt_q = "LOAD CSV WITH HEADERS FROM 'edges.csv' AS row \
                 OPTIONAL MATCH (b:P {id: toInteger(row.dst)}) \
                 RETURN toInteger(row.src) AS s, b.id AS d ORDER BY s";
    let opt_idx = pair_vec(&engine.execute(opt_q, &indexed).expect("indexed optional").records);
    let opt_pln = pair_vec(&engine.execute(opt_q, &plain).expect("plain optional").records);
    assert_eq!(opt_idx, opt_pln);
    assert_eq!(opt_idx.len(), 5);
    let row3 = opt_idx
        .iter()
        .find(|(s, _)| *s == Some(Value::Property(3_i64.into())))
        .expect("row src=3 retained");
    assert!(matches!(
        &row3.1,
        Some(Value::Null) | Some(Value::Property(PropertyValue::Null))
    ));
}

#[test]
fn mid_pipeline_and_dynamic_path_load_csv_plan_correctly() {
    let _guard = IMPORT_ROOT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    set_import_root(Some(dir.path())).expect("set_import_root");

    std::fs::write(dir.path().join("batch1.csv"), "src,dst\n2,5\n7,9\n").expect("write batch1.csv");

    let engine = QueryEngine::new();
    let mut store = seed_indexed_store(&engine, 20, true);
    let fid = store.create_node(Label::new("BatchFile"));
    store
        .set_node_property("default", fid, "file", "batch1.csv")
        .expect("set file prop");

    // Non-leading LOAD CSV reading `f.file` from an earlier MATCH, followed by indexed MATCH
    let dyn_q = "MATCH (f:BatchFile) \
                 LOAD CSV WITH HEADERS FROM f.file AS row \
                 MATCH (a:P {id: toInteger(row.src)}), (b:P {id: toInteger(row.dst)}) \
                 RETURN a.id AS s, b.id AS d ORDER BY s";
    let dyn_plan = explain_plan(&engine, &store, dyn_q);
    assert_eq!(
        dyn_plan.matches("CorrelatedIndexLookup").count(),
        2,
        "mid-pipeline LOAD CSV -> MATCH must also plan CorrelatedIndexLookup:\n{dyn_plan}"
    );
    let res = engine.execute(dyn_q, &store).expect("execute dyn_q");
    assert_eq!(res.records.len(), 2);
    assert_eq!(res.records[0].get("s"), Some(&Value::Property(2_i64.into())));
    assert_eq!(res.records[1].get("s"), Some(&Value::Property(7_i64.into())));
}

#[cfg(feature = "arrow")]
#[test]
fn load_parquet_direct_match_plans_correlated_index_lookup_per_row() {
    use std::sync::Arc;
    use arrow::array::{ArrayRef, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    let _guard = IMPORT_ROOT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    set_import_root(Some(dir.path())).expect("set_import_root");

    let srcs: Vec<i64> = (1..=300).collect();
    let dsts: Vec<i64> = (1..=300).map(|i| (i * 11) % 1000 + 1).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("src", DataType::Int64, false),
        Field::new("dst", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(srcs)) as ArrayRef,
            Arc::new(Int64Array::from(dsts)) as ArrayRef,
        ],
    )
    .expect("build arrow RecordBatch");
    let file = std::fs::File::create(dir.path().join("rels.parquet")).expect("create parquet");
    let mut writer = ArrowWriter::try_new(file, schema, None).expect("ArrowWriter");
    writer.write(&batch).expect("write batch");
    writer.close().expect("close writer");

    let engine = QueryEngine::new();
    let mut store = seed_indexed_store(&engine, 1000, true);

    let pq_q = "LOAD PARQUET FROM 'rels.parquet' AS row \
                MATCH (a:P {id: row.src}), (b:P {id: row.dst}) \
                CREATE (a)-[:KNOWS]->(b)";
    let pq_plan = explain_plan(&engine, &store, pq_q);
    assert_eq!(
        pq_plan.matches("CorrelatedIndexLookup").count(),
        2,
        "direct LOAD PARQUET -> MATCH must plan 2 CorrelatedIndexLookup operators:\n{pq_plan}"
    );
    assert!(!pq_plan.contains("CartesianProduct"), "{pq_plan}");
    assert!(!pq_plan.contains("NodeScan"), "{pq_plan}");

    engine
        .execute_mut(pq_q, &mut store, "default")
        .expect("execute 300 Parquet edge creates");
    let cnt = engine
        .execute("MATCH (:P)-[r:KNOWS]->(:P) RETURN count(r) AS c", &store)
        .expect("count KNOWS edges");
    assert_eq!(cnt.records[0].get("c"), Some(&Value::Property(300_i64.into())));
}

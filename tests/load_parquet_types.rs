//! `LOAD PARQUET` keeps native Arrow types (#2101): narrower integers and
//! floats, dates, timestamps with and without a zone, and -- the point of the
//! issue -- an embedding column (`FixedSizeList<Float32>` or `List<Float32>`)
//! arrives as a `Vector`, ready for a vector index, never as text.
//!
//! One test, because the import root is process-global (as in
//! `load_parquet.rs`).

use std::sync::Arc;

use arrow::array::{
    ArrayRef, Date32Array, FixedSizeListArray, Float32Array, Float32Builder, Int16Array, Int32Array, ListArray,
    ListBuilder, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray, UInt16Array, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Float32Type, Int32Type, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;

use samyama::graph::{GraphStore, Label, PropertyValue};
use samyama::query::csv_source::set_import_root;
use samyama::query::QueryEngine;

const T: &str = "default";

fn write(path: &std::path::Path, batch: &RecordBatch) {
    let file = std::fs::File::create(path).unwrap();
    let mut w = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    w.write(batch).unwrap();
    w.close().unwrap();
}

/// Two rows of every newly converted type, plus an id.
fn typed() -> RecordBatch {
    let fixed = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        vec![Some(vec![Some(1.0), Some(0.0), Some(0.0), Some(0.0)]), Some(vec![Some(0.0), Some(1.0), Some(0.0), Some(0.0)])],
        4,
    );
    let mut varlen = ListBuilder::new(Float32Builder::new());
    varlen.values().append_slice(&[0.5, 0.25]);
    varlen.append(true);
    // A list with a null element cannot be a vector: it stays an array.
    varlen.values().append_value(1.5);
    varlen.values().append_null();
    varlen.append(true);
    let ints = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(7), Some(8)]), None]);
    let fields: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(StringArray::from(vec!["a", "b"]))),
        ("i16", Arc::new(Int16Array::from(vec![-3, 300]))),
        ("i32", Arc::new(Int32Array::from(vec![Some(2_000_000_000), None]))),
        ("u16", Arc::new(UInt16Array::from(vec![65_535, 1]))),
        ("f32", Arc::new(Float32Array::from(vec![0.5, -2.25]))),
        ("day", Arc::new(Date32Array::from(vec![19_000, 0]))),
        // 2024-01-01T10:30:00.123 as a wall clock, no zone.
        ("local", Arc::new(TimestampMillisecondArray::from(vec![1_704_105_000_123, 0]))),
        // The same instant in UTC, shown in three zones.
        ("utc", Arc::new(TimestampMicrosecondArray::from(vec![1_704_105_000_123_000, 0]).with_timezone("UTC"))),
        ("ist", Arc::new(TimestampMicrosecondArray::from(vec![1_704_105_000_123_000, 0]).with_timezone("+05:30"))),
        (
            "kolkata",
            Arc::new(TimestampMicrosecondArray::from(vec![1_704_105_000_123_000, 0]).with_timezone("Asia/Kolkata")),
        ),
        ("embedding", Arc::new(fixed)),
        ("varlen", Arc::new(varlen.finish())),
        ("ints", Arc::new(ints)),
    ];
    let schema = Schema::new(
        fields
            .iter()
            .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
            .collect::<Vec<_>>(),
    );
    RecordBatch::try_new(Arc::new(schema), fields.into_iter().map(|(_, a)| a).collect()).unwrap()
}

fn prop(store: &GraphStore, id: &str, key: &str) -> Option<PropertyValue> {
    let n = store
        .get_nodes_by_label(&Label::new("Row"))
        .into_iter()
        .find(|n| store.node_property(n.id, "id") == Some(PropertyValue::String(id.into())))
        .unwrap();
    store.node_property(n.id, key)
}

#[test]
fn native_arrow_types_and_embeddings_arrive_as_themselves() {
    let dir = tempfile::tempdir().unwrap();
    write(&dir.path().join("typed.parquet"), &typed());
    set_import_root(Some(dir.path())).unwrap();
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    let cols = [
        "id", "i16", "i32", "u16", "f32", "day", "local", "utc", "ist", "kolkata", "embedding", "varlen", "ints",
    ];
    let set: Vec<String> = cols.iter().map(|c| format!("{c}: row.{c}")).collect();
    engine
        .execute_mut(
            &format!("LOAD PARQUET FROM 'typed.parquet' AS row CREATE (:Row {{{}}})", set.join(", ")),
            &mut store,
            T,
        )
        .unwrap();
    assert_eq!(store.node_count(), 2);

    // Integers and floats of every width.
    assert_eq!(prop(&store, "a", "i16"), Some(PropertyValue::Integer(-3)));
    assert_eq!(prop(&store, "a", "i32"), Some(PropertyValue::Integer(2_000_000_000)));
    assert_eq!(prop(&store, "b", "i32"), None, "a null cell sets nothing");
    assert_eq!(prop(&store, "a", "u16"), Some(PropertyValue::Integer(65_535)));
    assert_eq!(prop(&store, "b", "f32"), Some(PropertyValue::Float(-2.25)));

    // Dates and timestamps, with and without a zone.
    assert_eq!(prop(&store, "a", "day"), Some(PropertyValue::Date(19_000)));
    assert_eq!(
        prop(&store, "a", "local"),
        Some(PropertyValue::LocalDateTime { secs: 1_704_105_000, nanos: 123_000_000 })
    );
    assert_eq!(
        prop(&store, "a", "utc"),
        Some(PropertyValue::ZonedDateTime { secs: 1_704_105_000, nanos: 123_000_000, offset_seconds: 0, zone: None })
    );
    assert_eq!(
        prop(&store, "a", "ist"),
        Some(PropertyValue::ZonedDateTime { secs: 1_704_105_000, nanos: 123_000_000, offset_seconds: 19_800, zone: None })
    );
    assert_eq!(
        prop(&store, "a", "kolkata"),
        Some(PropertyValue::ZonedDateTime {
            secs: 1_704_105_000,
            nanos: 123_000_000,
            offset_seconds: 19_800,
            zone: Some("Asia/Kolkata".into())
        }),
        "a named zone keeps its name and its offset at that instant"
    );

    // Embeddings: Vector, not text, not an array of floats.
    assert_eq!(prop(&store, "a", "embedding"), Some(PropertyValue::Vector(vec![1.0, 0.0, 0.0, 0.0])));
    assert_eq!(prop(&store, "a", "varlen"), Some(PropertyValue::Vector(vec![0.5, 0.25])));
    assert_eq!(
        prop(&store, "b", "varlen"),
        Some(PropertyValue::Array(vec![PropertyValue::Float(1.5), PropertyValue::Null])),
        "a null element: an array, not a vector"
    );
    assert_eq!(
        prop(&store, "a", "ints"),
        Some(PropertyValue::Array(vec![PropertyValue::Integer(7), PropertyValue::Integer(8)]))
    );

    // Ready for a vector index straight away: no conversion step.
    engine
        .execute_mut(
            "CREATE VECTOR INDEX row_emb FOR (r:Row) ON (r.embedding) OPTIONS {dimensions: 4, similarity: 'cosine'}",
            &mut store,
            T,
        )
        .unwrap();
    let hits = engine
        .execute(
            "CALL db.index.vector.queryNodes('Row', 'embedding', [0.0, 0.9, 0.1, 0.0], 1) YIELD node RETURN node.id AS id",
            &store,
        )
        .unwrap();
    let ids = samyama::snapshot::results::rows_json(&hits);
    assert_eq!(ids[0]["id"], "b", "the imported embeddings are searchable: {ids:?}");

    // Still refused, by name: UInt64 (a value above i64::MAX has no Integer).
    let schema = Arc::new(Schema::new(vec![Field::new("big", DataType::UInt64, false)]));
    let big = RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vec![u64::MAX]))]).unwrap();
    write(&dir.path().join("big.parquet"), &big);
    let e = engine
        .execute("LOAD PARQUET FROM 'big.parquet' AS row RETURN row", &store)
        .expect_err("a UInt64 column was read");
    assert!(e.to_string().contains("no property type for column big"), "{e}");

    // An unknown time zone is refused by name too, not read as UTC.
    let schema = Arc::new(Schema::new(vec![Field::new(
        "at",
        DataType::Timestamp(TimeUnit::Second, Some("Mars/Olympus".into())),
        false,
    )]));
    let mars = RecordBatch::try_new(
        schema,
        vec![Arc::new(arrow::array::TimestampSecondArray::from(vec![0]).with_timezone("Mars/Olympus"))],
    )
    .unwrap();
    write(&dir.path().join("mars.parquet"), &mars);
    let e = engine
        .execute("LOAD PARQUET FROM 'mars.parquet' AS row RETURN row", &store)
        .expect_err("an unknown zone was read");
    assert!(e.to_string().contains("no property type for column at"), "{e}");

    set_import_root(None).unwrap();
}

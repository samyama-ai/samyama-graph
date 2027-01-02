//! Arrow and Parquet export for query results (INT-05, ML-01 — #1097).
//!
//! A Cypher result is a list of records; Arrow is columnar and needs one type
//! per column. The whole of this module is that reconciliation, and the
//! interesting part is what it refuses to guess.
//!
//! **A column's type is inferred from the values actually in it**, in one pass,
//! by unifying a per-value kind:
//!
//! | values in the column | Arrow type |
//! |---|---|
//! | booleans (and nulls) | `Boolean` |
//! | integers | `Int64` |
//! | integers and floats | `Float64` |
//! | strings | `Utf8` |
//! | lists of integers | `List<Int64>` |
//! | vectors, or lists with any fractional number | `List<Float64>` |
//! | lists of strings | `List<Utf8>` |
//! | anything else, or a mix of the above | `Utf8` holding JSON |
//!
//! Null is absorbed by every kind and every column is nullable, so a column
//! that is entirely null comes out as `Null`-typed rather than being guessed
//! at.
//!
//! **Temporal values are exported as ISO-8601 text, not as Arrow timestamps**,
//! and that is a decision rather than a shortcut. Arrow carries one time zone
//! per *column*; Cypher carries a zone per *value*, and a `ZonedDateTime` may
//! carry a named IANA zone that an offset cannot reconstruct across a DST
//! boundary. Mapping the five temporal types onto `Timestamp` would silently
//! drop that for exactly the values where it matters, and a lossy export is
//! worse than a text one — the text round-trips, and `pandas.to_datetime`
//! reads it.
//!
//! Nodes, relationships, paths and maps become JSON text for the same reason:
//! Arrow has no type for them, and inventing a flattening here would produce a
//! column whose meaning depends on which query wrote it.

#[cfg(feature = "arrow")]
use std::sync::Arc;

#[cfg(feature = "arrow")]
use arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, ListBuilder, NullArray, StringBuilder,
};
#[cfg(feature = "arrow")]
use arrow::datatypes::{DataType, Field, Schema};
#[cfg(feature = "arrow")]
use arrow::record_batch::RecordBatch as ArrowBatch;

#[cfg(feature = "arrow")]
use crate::graph::PropertyValue;
use crate::query::executor::record::{RecordBatch, Value};

/// Why an export could not be produced.
#[derive(Debug, thiserror::Error)]
pub enum ExportError {
    /// Arrow itself refused the batch — a schema/array length mismatch, and a
    /// bug here rather than in the caller's query.
    #[error("arrow: {0}")]
    Arrow(String),
    /// Parquet writing failed.
    #[error("parquet: {0}")]
    Parquet(String),
    /// The file would take the graph past its tenant quota (#1495). Raised
    /// before a single row is written, from the row count the file declares:
    /// a bulk import calls `create_node`, which is infallible and so cannot be
    /// charged against the admission ceiling one row at a time.
    #[error("quota exceeded: {0}")]
    QuotaExceeded(String),
    /// This build was made without the `arrow` feature (HW-05, #1623), as the
    /// Edge build is, so it has no Arrow or Parquet code to run. Answered 501
    /// over HTTP: the request is fine, this binary cannot serve it.
    #[error("{0} is not in this build: it was built without the `arrow` feature, as the Edge build is; use CSV or GraphML, or a build with default features")]
    NotInThisBuild(&'static str),
}

/// The Arrow type a single value would need, before unification.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg(feature = "arrow")]
enum Kind {
    /// Absorbed by everything: a null fits in any column.
    Null,
    Bool,
    Int,
    Float,
    Str,
    ListInt,
    ListFloat,
    ListStr,
    /// A list with no elements, which cannot say what it is a list of. It
    /// takes the column's word for it, rather than forcing the column to JSON
    /// because one row happened to be `[]`.
    ListEmpty,
    /// JSON text — either a value Arrow has no type for, or a column whose
    /// values disagree.
    Json,
}

#[cfg(feature = "arrow")]
impl Kind {
    /// The narrowest kind that can hold both.
    fn unify(self, other: Kind) -> Kind {
        use Kind::*;
        match (self, other) {
            (Null, k) | (k, Null) => k,
            (a, b) if a == b => a,
            // The one widening worth having: a column of counts that happens to
            // contain an average is a Float64 column, not a JSON one.
            (Int, Float) | (Float, Int) => Float,
            // `[]` next to `["a"]` is a column of string lists with an empty
            // one in it, not a type conflict.
            (ListEmpty, ListInt) | (ListInt, ListEmpty) => ListInt,
            (ListEmpty, ListFloat) | (ListFloat, ListEmpty) => ListFloat,
            (ListEmpty, ListStr) | (ListStr, ListEmpty) => ListStr,
            // A list of ids stays a list of ids unless something in the column
            // is fractional. `[1, 2, 3]` arriving as `[1.0, 2.0, 3.0]` is a
            // small wrongness that a downstream join on those ids would feel.
            (ListInt, ListFloat) | (ListFloat, ListInt) => ListFloat,
            _ => Json,
        }
    }
}

#[cfg(feature = "arrow")]
fn kind_of_property(p: &PropertyValue) -> Kind {
    match p {
        PropertyValue::Null => Kind::Null,
        PropertyValue::Boolean(_) => Kind::Bool,
        PropertyValue::Integer(_) => Kind::Int,
        PropertyValue::Float(_) => Kind::Float,
        PropertyValue::String(_) => Kind::Str,
        // See the module docs: text, deliberately.
        PropertyValue::Date(_)
        | PropertyValue::LocalTime(_)
        | PropertyValue::Time { .. }
        | PropertyValue::LocalDateTime { .. }
        | PropertyValue::ZonedDateTime { .. }
        | PropertyValue::DateTime(_)
        | PropertyValue::Duration { .. } => Kind::Str,
        PropertyValue::Vector(_) => Kind::ListFloat,
        PropertyValue::Array(items) if items.is_empty() => Kind::ListEmpty,
        PropertyValue::Array(items) => {
            let mut k = Kind::Null;
            for it in items {
                k = k.unify(kind_of_property(it));
            }
            match k {
                // All-null elements have no type either; float is as good a
                // carrier as any and keeps the column a list.
                Kind::Null | Kind::Float => Kind::ListFloat,
                Kind::Int => Kind::ListInt,
                Kind::Str => Kind::ListStr,
                _ => Kind::Json,
            }
        }
        PropertyValue::Map(_) => Kind::Json,
    }
}

#[cfg(feature = "arrow")]
fn kind_of(v: &Value) -> Kind {
    match v {
        Value::Null => Kind::Null,
        Value::Property(p) => kind_of_property(p),
        Value::List(items) if items.is_empty() => Kind::ListEmpty,
        Value::List(items) => {
            let mut k = Kind::Null;
            for it in items {
                k = k.unify(kind_of(it));
            }
            match k {
                Kind::Null | Kind::Float => Kind::ListFloat,
                Kind::Int => Kind::ListInt,
                Kind::Str => Kind::ListStr,
                _ => Kind::Json,
            }
        }
        _ => Kind::Json,
    }
}

#[cfg(feature = "arrow")]
fn as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Property(PropertyValue::Integer(i)) => Some(*i as f64),
        Value::Property(PropertyValue::Float(f)) => Some(*f),
        _ => None,
    }
}

#[cfg(feature = "arrow")]
fn prop_as_f64(p: &PropertyValue) -> Option<f64> {
    match p {
        PropertyValue::Integer(i) => Some(*i as f64),
        PropertyValue::Float(f) => Some(*f),
        _ => None,
    }
}

/// The float sequence behind a value that a `List<Float64>` column holds, or
/// `None` for a null.
#[cfg(feature = "arrow")]
fn float_list(v: &Value) -> Option<Vec<Option<f64>>> {
    match v {
        Value::Null | Value::Property(PropertyValue::Null) => None,
        Value::Property(PropertyValue::Vector(xs)) => {
            Some(xs.iter().map(|x| Some(*x as f64)).collect())
        }
        Value::Property(PropertyValue::Array(items)) => {
            Some(items.iter().map(prop_as_f64).collect())
        }
        Value::List(items) => Some(items.iter().map(as_f64).collect()),
        _ => None,
    }
}

#[cfg(feature = "arrow")]
fn int_list(v: &Value) -> Option<Vec<Option<i64>>> {
    let one = |p: &PropertyValue| match p {
        PropertyValue::Integer(i) => Some(*i),
        _ => None,
    };
    match v {
        Value::Null | Value::Property(PropertyValue::Null) => None,
        Value::Property(PropertyValue::Array(items)) => Some(items.iter().map(one).collect()),
        Value::List(items) => Some(
            items
                .iter()
                .map(|it| match it {
                    Value::Property(p) => one(p),
                    _ => None,
                })
                .collect(),
        ),
        _ => None,
    }
}

#[cfg(feature = "arrow")]
fn string_list(v: &Value) -> Option<Vec<Option<String>>> {
    let one = |p: &PropertyValue| match p {
        PropertyValue::String(s) => Some(s.clone()),
        PropertyValue::Null => None,
        other => Some(other.to_cypher_string()),
    };
    match v {
        Value::Null | Value::Property(PropertyValue::Null) => None,
        Value::Property(PropertyValue::Array(items)) => Some(items.iter().map(one).collect()),
        Value::List(items) => Some(
            items
                .iter()
                .map(|it| match it {
                    Value::Property(p) => one(p),
                    Value::Null => None,
                    other => Some(json_of(other).to_string()),
                })
                .collect(),
        ),
        _ => None,
    }
}

/// The text an `Utf8` column holds for a value whose kind is `Str`.
#[cfg(feature = "arrow")]
fn as_text(v: &Value) -> Option<String> {
    match v {
        Value::Null | Value::Property(PropertyValue::Null) => None,
        Value::Property(PropertyValue::String(s)) => Some(s.clone()),
        Value::Property(p) => Some(p.to_cypher_string()),
        _ => None,
    }
}

/// Replace every node in a result with the node as the store holds it (#545).
///
/// A record carries `Value::Node(id, node)` where `node` is a clone of the row
/// copy taken at bind time. Snapshot import leaves that copy empty for every
/// scalar, so an exported node rendered `"properties": {}` for a node whose
/// values are all present -- and once #545 stops writing the row copy, every
/// node would. `json_of` cannot fix it: it sees a value, not the store.
///
/// Run while the caller still holds the store; export itself then needs no
/// store, and no lock is held across Parquet encoding. Recurses into lists and
/// maps because `json_of` renders nodes found there too.
pub fn resolve_nodes(batch: &mut RecordBatch, store: &crate::graph::GraphStore) {
    fn resolve(v: Value, store: &crate::graph::GraphStore) -> Value {
        match v {
            Value::Node(id, node) => match store.node_materialized(id) {
                Some(full) => Value::Node(id, Box::new(full)),
                None => Value::Node(id, node),
            },
            // Late materialization (ADR-012) leaves a node inside a list, and a
            // node in the JSON fallback column, as a bare reference -- which
            // `json_of` renders as `{"id": n}` with no labels or properties at
            // all. Resolving it here is what makes an exported node carry the
            // data it holds, whichever form the executor happened to leave it in.
            Value::NodeRef(id) => match store.node_materialized(id) {
                Some(full) => Value::Node(id, Box::new(full)),
                None => Value::NodeRef(id),
            },
            Value::List(items) => Value::List(items.into_iter().map(|i| resolve(i, store)).collect()),
            Value::Map(entries) => Value::Map(
                entries.into_iter().map(|(k, v)| (k, resolve(v, store))).collect(),
            ),
            other => other,
        }
    }
    for rec in &mut batch.records {
        let names: Vec<_> = rec.bindings().iter().map(|(n, _)| n.clone()).collect();
        for name in names {
            if let Some(v) = rec.get(&name).cloned() {
                rec.bind(name, resolve(v, store));
            }
        }
    }
}

/// JSON for the fallback column, and for entities inside a list.
/// A `Value` as JSON, for the exports that need one field of text where the
/// result holds a structure. Shared so CSV and Arrow do not disagree about
/// what a node looks like in a string column.
pub(crate) fn value_as_json(v: &Value) -> serde_json::Value {
    json_of(v)
}

fn json_of(v: &Value) -> serde_json::Value {
    use serde_json::json;
    match v {
        Value::Null => serde_json::Value::Null,
        Value::Property(p) => p.to_json(),
        Value::List(items) => serde_json::Value::Array(items.iter().map(json_of).collect()),
        Value::Map(entries) => serde_json::Value::Object(
            entries.iter().map(|(k, v)| (k.clone(), json_of(v))).collect(),
        ),
        Value::Node(id, node) => json!({
            "id": id.as_u64(),
            "labels": node.labels.iter().map(|l| l.as_str().to_string()).collect::<Vec<_>>(),
            "properties": node.properties.iter()
                .map(|(k, v)| (k.clone(), v.to_json()))
                .collect::<serde_json::Map<_, _>>(),
        }),
        Value::NodeRef(id) => json!({ "id": id.as_u64() }),
        Value::Edge(id, edge) => json!({
            "id": id.as_u64(),
            "type": edge.edge_type.as_str(),
            "source": edge.source.as_u64(),
            "target": edge.target.as_u64(),
        }),
        Value::EdgeRef(id, src, tgt, ty) => json!({
            "id": id.as_u64(), "type": ty.as_str(),
            "source": src.as_u64(), "target": tgt.as_u64(),
        }),
        Value::Path { nodes, edges } => json!({
            "nodes": nodes.iter().map(|n| n.as_u64()).collect::<Vec<_>>(),
            "edges": edges.iter().map(|e| e.as_u64()).collect::<Vec<_>>(),
        }),
    }
}

#[cfg(feature = "arrow")]
fn build_column(kind: Kind, values: &[Option<&Value>]) -> (DataType, ArrayRef) {
    match kind {
        Kind::Null => (
            DataType::Null,
            Arc::new(NullArray::new(values.len())) as ArrayRef,
        ),
        Kind::Bool => {
            let mut b = BooleanBuilder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(Value::Property(PropertyValue::Boolean(x))) => b.append_value(*x),
                    _ => b.append_null(),
                }
            }
            (DataType::Boolean, Arc::new(b.finish()) as ArrayRef)
        }
        Kind::Int => {
            let mut b = Int64Builder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(Value::Property(PropertyValue::Integer(x))) => b.append_value(*x),
                    _ => b.append_null(),
                }
            }
            (DataType::Int64, Arc::new(b.finish()) as ArrayRef)
        }
        Kind::Float => {
            let mut b = Float64Builder::with_capacity(values.len());
            for v in values {
                match v.and_then(|v| as_f64(v)) {
                    Some(x) => b.append_value(x),
                    None => b.append_null(),
                }
            }
            (DataType::Float64, Arc::new(b.finish()) as ArrayRef)
        }
        Kind::Str => {
            let mut b = StringBuilder::new();
            for v in values {
                match v.and_then(as_text) {
                    Some(s) => b.append_value(s),
                    None => b.append_null(),
                }
            }
            (DataType::Utf8, Arc::new(b.finish()) as ArrayRef)
        }
        // A column whose lists are all empty has no element type to read off the
        // data; `Float64` carries it, and every list in it is empty anyway.
        Kind::ListFloat | Kind::ListEmpty => {
            let mut b = ListBuilder::new(Float64Builder::new());
            for v in values {
                match v.and_then(float_list) {
                    Some(items) => {
                        for x in items {
                            match x {
                                Some(x) => b.values().append_value(x),
                                None => b.values().append_null(),
                            }
                        }
                        b.append(true);
                    }
                    None => b.append(false),
                }
            }
            let arr = b.finish();
            let dt = arrow::array::Array::data_type(&arr).clone();
            (dt, Arc::new(arr) as ArrayRef)
        }
        Kind::ListInt => {
            let mut b = ListBuilder::new(Int64Builder::new());
            for v in values {
                match v.and_then(int_list) {
                    Some(items) => {
                        for x in items {
                            match x {
                                Some(x) => b.values().append_value(x),
                                None => b.values().append_null(),
                            }
                        }
                        b.append(true);
                    }
                    None => b.append(false),
                }
            }
            let arr = b.finish();
            let dt = arrow::array::Array::data_type(&arr).clone();
            (dt, Arc::new(arr) as ArrayRef)
        }
        Kind::ListStr => {
            let mut b = ListBuilder::new(StringBuilder::new());
            for v in values {
                match v.and_then(string_list) {
                    Some(items) => {
                        for s in items {
                            match s {
                                Some(s) => b.values().append_value(s),
                                None => b.values().append_null(),
                            }
                        }
                        b.append(true);
                    }
                    None => b.append(false),
                }
            }
            let arr = b.finish();
            let dt = arrow::array::Array::data_type(&arr).clone();
            (dt, Arc::new(arr) as ArrayRef)
        }
        Kind::Json => {
            let mut b = StringBuilder::new();
            for v in values {
                match v {
                    None | Some(Value::Null) | Some(Value::Property(PropertyValue::Null)) => {
                        b.append_null()
                    }
                    Some(v) => b.append_value(json_of(v).to_string()),
                }
            }
            (DataType::Utf8, Arc::new(b.finish()) as ArrayRef)
        }
    }
}

/// A query result as an Arrow record batch.
///
/// Column order is the result's own; a column the records never bound is all
/// null, which is what a projection of a missing property means in Cypher.
#[cfg(feature = "arrow")]
pub fn to_arrow(batch: &RecordBatch) -> Result<ArrowBatch, ExportError> {
    let mut fields = Vec::with_capacity(batch.columns.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(batch.columns.len());

    for name in &batch.columns {
        let values: Vec<Option<&Value>> =
            batch.records.iter().map(|r| r.get(name)).collect();
        let kind = values
            .iter()
            .map(|v| v.map(kind_of).unwrap_or(Kind::Null))
            .fold(Kind::Null, Kind::unify);
        let (dt, arr) = build_column(kind, &values);
        // Every column is nullable: a Cypher projection can always be null,
        // and a non-nullable Arrow column that later meets one is a panic
        // rather than a null.
        fields.push(Field::new(name, dt, true));
        arrays.push(arr);
    }

    let schema = Arc::new(Schema::new(fields));
    // A result with columns but no rows is a real answer and must survive as an
    // empty batch with the schema intact, which `try_new` alone cannot express.
    if batch.records.is_empty() {
        return Ok(ArrowBatch::new_empty(schema));
    }
    ArrowBatch::try_new(schema, arrays).map_err(|e| ExportError::Arrow(e.to_string()))
}

/// The Arrow IPC *stream* format — what a client reads incrementally.
#[cfg(feature = "arrow")]
pub fn to_ipc(batch: &RecordBatch) -> Result<Vec<u8>, ExportError> {
    let arrow_batch = to_arrow(batch)?;
    let mut buf: Vec<u8> = Vec::new();
    {
        let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut buf, &arrow_batch.schema())
            .map_err(|e| ExportError::Arrow(e.to_string()))?;
        writer
            .write(&arrow_batch)
            .map_err(|e| ExportError::Arrow(e.to_string()))?;
        writer
            .finish()
            .map_err(|e| ExportError::Arrow(e.to_string()))?;
    }
    Ok(buf)
}

/// The same batch as a Parquet file, Snappy-compressed.
#[cfg(feature = "arrow")]
pub fn to_parquet(batch: &RecordBatch) -> Result<Vec<u8>, ExportError> {
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Compression;
    use parquet::file::properties::WriterProperties;

    let arrow_batch = to_arrow(batch)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut buf: Vec<u8> = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut buf, arrow_batch.schema(), Some(props))
            .map_err(|e| ExportError::Parquet(e.to_string()))?;
        writer
            .write(&arrow_batch)
            .map_err(|e| ExportError::Parquet(e.to_string()))?;
        writer
            .close()
            .map_err(|e| ExportError::Parquet(e.to_string()))?;
    }
    Ok(buf)
}

/// Reading Parquet back in.
///
/// Deliberately the node direction only. Edges need identity resolution — a
/// `source` column names *something*, and which property it names is a decision
/// the file cannot make — and guessing it here would produce an importer whose
/// meaning depends on which exporter wrote the file. `LOAD PARQUET` (#1098) is
/// where that belongs, with the mapping written in the query.
pub mod csv;
pub mod graphml;

/// Arrow IPC export in a build without the `arrow` feature: refused by name.
#[cfg(not(feature = "arrow"))]
pub fn to_ipc(_batch: &RecordBatch) -> Result<Vec<u8>, ExportError> {
    Err(ExportError::NotInThisBuild("Arrow export"))
}

/// Parquet export in a build without the `arrow` feature: refused by name.
#[cfg(not(feature = "arrow"))]
pub fn to_parquet(_batch: &RecordBatch) -> Result<Vec<u8>, ExportError> {
    Err(ExportError::NotInThisBuild("Parquet export"))
}

/// Parquet import in a build without the `arrow` feature: refused by name,
/// before the store is touched.
#[cfg(not(feature = "arrow"))]
pub mod import {
    use super::ExportError;
    use crate::graph::GraphStore;

    /// Never produced: there is nothing to import with.
    #[derive(Debug, Default, serde::Serialize)]
    pub struct ImportStats {}

    pub fn parquet_to_nodes(
        _store: &mut GraphStore,
        _tenant: &str,
        _label: &str,
        _bytes: Vec<u8>,
    ) -> Result<ImportStats, ExportError> {
        Err(ExportError::NotInThisBuild("Parquet import"))
    }
}
#[cfg(test)] #[path = "export_cov_tests.rs"] mod cov_tests;

#[cfg(feature = "arrow")]
pub mod import {
    use std::collections::HashMap;

    use arrow::array::{Array, AsArray};
    use arrow::datatypes::{DataType, TimeUnit};

    use crate::graph::{GraphStore, PropertyValue};

    use super::ExportError;

    /// What an import did, for the caller to check against what it sent.
    #[derive(Debug, Default, serde::Serialize)]
    pub struct ImportStats {
        pub nodes_created: usize,
        pub columns: Vec<String>,
        /// Columns whose Arrow type has no `PropertyValue` and were skipped.
        /// Named rather than dropped: a column that silently does not arrive is
        /// the failure an importer is least able to notice.
        pub skipped_columns: Vec<String>,
    }

    /// Whether a column of this Arrow type has a `PropertyValue` — the types
    /// [`cell`] converts. Checked against a file's schema up front by
    /// `LOAD PARQUET`, which has no response to name a skipped column in.
    ///
    /// | Arrow | `PropertyValue` |
    /// |---|---|
    /// | `Boolean` | `Boolean` |
    /// | `Int8`-`Int64`, `UInt8`-`UInt32` | `Integer` |
    /// | `Float32`, `Float64` | `Float` |
    /// | `Utf8`, `LargeUtf8` | `String` |
    /// | `Date32`, `Date64` | `Date` |
    /// | `Timestamp` without a zone | `LocalDateTime` |
    /// | `Timestamp` with a zone (an offset or an IANA name) | `ZonedDateTime` |
    /// | `List`/`LargeList`/`FixedSizeList` of `Float32` | `Vector` (an embedding, #2101) |
    /// | `List`/`LargeList`/`FixedSizeList` of another scalar above | `Array` |
    ///
    /// `UInt64` is not converted: a value above `i64::MAX` has no `Integer`,
    /// and a column that sometimes fails is worse than one refused up front.
    pub(crate) fn converts(data_type: &DataType) -> bool {
        match data_type {
            DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
                scalar(field.data_type())
            }
            other => scalar(other),
        }
    }

    fn scalar(data_type: &DataType) -> bool {
        match data_type {
            DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Date32
            | DataType::Date64 => true,
            DataType::Timestamp(_, None) => true,
            DataType::Timestamp(_, Some(tz)) => {
                crate::query::executor::temporal::parse_timezone_spec(tz).is_ok()
            }
            _ => false,
        }
    }

    /// Seconds and nanoseconds of a timestamp in `unit`.
    fn split_timestamp(value: i64, unit: &TimeUnit) -> (i64, u32) {
        let per_sec: i64 = match unit {
            TimeUnit::Second => 1,
            TimeUnit::Millisecond => 1_000,
            TimeUnit::Microsecond => 1_000_000,
            TimeUnit::Nanosecond => 1_000_000_000,
        };
        let secs = value.div_euclid(per_sec);
        let nanos = (value.rem_euclid(per_sec) * (1_000_000_000 / per_sec)) as u32;
        (secs, nanos)
    }

    /// One scalar cell, already known not to be null.
    fn scalar_cell(col: &dyn Array, row: usize) -> Option<PropertyValue> {
        use arrow::datatypes::*;
        Some(match col.data_type() {
            DataType::Boolean => PropertyValue::Boolean(col.as_boolean().value(row)),
            DataType::Int8 => PropertyValue::Integer(col.as_primitive::<Int8Type>().value(row).into()),
            DataType::Int16 => PropertyValue::Integer(col.as_primitive::<Int16Type>().value(row).into()),
            DataType::Int32 => PropertyValue::Integer(col.as_primitive::<Int32Type>().value(row).into()),
            DataType::Int64 => PropertyValue::Integer(col.as_primitive::<Int64Type>().value(row)),
            DataType::UInt8 => PropertyValue::Integer(col.as_primitive::<UInt8Type>().value(row).into()),
            DataType::UInt16 => PropertyValue::Integer(col.as_primitive::<UInt16Type>().value(row).into()),
            DataType::UInt32 => PropertyValue::Integer(col.as_primitive::<UInt32Type>().value(row).into()),
            DataType::Float32 => PropertyValue::Float(col.as_primitive::<Float32Type>().value(row).into()),
            DataType::Float64 => PropertyValue::Float(col.as_primitive::<Float64Type>().value(row)),
            DataType::Utf8 => PropertyValue::String(col.as_string::<i32>().value(row).to_string()),
            DataType::LargeUtf8 => PropertyValue::String(col.as_string::<i64>().value(row).to_string()),
            DataType::Date32 => PropertyValue::Date(col.as_primitive::<Date32Type>().value(row).into()),
            DataType::Date64 => {
                PropertyValue::Date(col.as_primitive::<Date64Type>().value(row).div_euclid(86_400_000))
            }
            DataType::Timestamp(unit, tz) => {
                let raw = match unit {
                    TimeUnit::Second => col.as_primitive::<TimestampSecondType>().value(row),
                    TimeUnit::Millisecond => col.as_primitive::<TimestampMillisecondType>().value(row),
                    TimeUnit::Microsecond => col.as_primitive::<TimestampMicrosecondType>().value(row),
                    TimeUnit::Nanosecond => col.as_primitive::<TimestampNanosecondType>().value(row),
                };
                let (secs, nanos) = split_timestamp(raw, unit);
                match tz {
                    // A wall clock with no zone.
                    None => PropertyValue::LocalDateTime { secs, nanos },
                    // An instant in UTC, shown in the column's zone: the
                    // zone's offset at that instant.
                    Some(tz) => {
                        use crate::query::executor::temporal::{parse_timezone_spec, zone_name, TzSpec};
                        let spec = parse_timezone_spec(tz).ok()?;
                        let offset_seconds = match &spec {
                            TzSpec::Offset(o) => *o,
                            TzSpec::Named(zone) => {
                                use chrono::{Offset as _, TimeZone as _};
                                let utc = chrono::DateTime::from_timestamp(secs, nanos)?.naive_utc();
                                zone.offset_from_utc_datetime(&utc).fix().local_minus_utc()
                            }
                        };
                        PropertyValue::ZonedDateTime { secs, nanos, offset_seconds, zone: zone_name(&spec) }
                    }
                }
            }
            _ => return None,
        })
    }

    /// One cell as a `PropertyValue`: `None` for a null, and for a type
    /// [`converts`] rejects. Shared with `LOAD PARQUET` (#1098), so a file reads
    /// the same through the clause as through `/api/import/parquet`.
    ///
    /// A list of `Float32` with no null element becomes a `Vector`, so an
    /// embedding column arrives ready for a vector index, never as text
    /// (#2101). Any other list becomes an `Array`, a null element as `Null`.
    pub(crate) fn cell(col: &dyn Array, row: usize) -> Option<PropertyValue> {
        if col.is_null(row) {
            return None;
        }
        let items = match col.data_type() {
            DataType::List(_) => col.as_list::<i32>().value(row),
            DataType::LargeList(_) => col.as_list::<i64>().value(row),
            DataType::FixedSizeList(_, _) => col.as_fixed_size_list().value(row),
            _ => return scalar_cell(col, row),
        };
        if *items.data_type() == DataType::Float32 && items.null_count() == 0 {
            return Some(PropertyValue::Vector(
                items.as_primitive::<arrow::datatypes::Float32Type>().values().to_vec(),
            ));
        }
        if !scalar(items.data_type()) {
            return None;
        }
        Some(PropertyValue::Array(
            (0..items.len())
                .map(|i| {
                    if items.is_null(i) {
                        PropertyValue::Null
                    } else {
                        scalar_cell(items.as_ref(), i).unwrap_or(PropertyValue::Null)
                    }
                })
                .collect(),
        ))
    }

    /// Create one node per row, with the file's columns as its properties.
    ///
    /// A null cell sets no property at all, which is what a null means in
    /// Cypher — there is no stored null — and is what makes the round-trip with
    /// [`super::to_parquet`] exact rather than approximate.
    pub fn parquet_to_nodes(
        store: &mut GraphStore,
        tenant: &str,
        label: &str,
        bytes: Vec<u8>,
    ) -> Result<ImportStats, ExportError> {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .map_err(|e| ExportError::Parquet(e.to_string()))?;

        // Refuse the file whole, before any of it is written (#1495). The
        // footer declares its row count, so this costs nothing, and it is the
        // only ceiling this path has: `create_node` returns a `NodeId` and
        // cannot refuse, so the admission the caller's `mutate` installed
        // charges nothing here.
        let declared_rows = builder.metadata().file_metadata().num_rows().max(0) as u64;
        store
            .admits_bulk(declared_rows, 0)
            .map_err(|e| ExportError::QuotaExceeded(e.to_string()))?;

        let reader = builder
            .build()
            .map_err(|e| ExportError::Parquet(e.to_string()))?;

        let mut stats = ImportStats::default();
        let mut skipped: HashMap<String, ()> = HashMap::new();

        for batch in reader {
            let batch = batch.map_err(|e| ExportError::Parquet(e.to_string()))?;
            if stats.columns.is_empty() {
                stats.columns = batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect();
            }
            for row in 0..batch.num_rows() {
                let id = store.create_node(label);
                for (i, field) in batch.schema().fields().iter().enumerate() {
                    let col = batch.column(i);
                    match cell(col.as_ref(), row) {
                        Some(v) => {
                            store
                                .set_node_property(tenant, id, field.name().clone(), v)
                                .map_err(|e| ExportError::Parquet(e.to_string()))?;
                        }
                        None if col.is_null(row) => {}
                        None => {
                            skipped.insert(field.name().clone(), ());
                        }
                    }
                }
                stats.nodes_created += 1;
            }
        }
        stats.skipped_columns = {
            let mut v: Vec<String> = skipped.into_keys().collect();
            v.sort();
            v
        };
        Ok(stats)
    }
}

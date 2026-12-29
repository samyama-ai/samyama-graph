//! `LOAD CSV` and `LOAD PARQUET`.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// `LOAD CSV` — one row per CSV record (LANG-09).
///
/// Streams. The obvious alternative is to desugar `LOAD CSV ... AS row` into
/// `UNWIND <the whole file> AS row`, which needs no operator at all and inherits
/// every UNWIND optimisation — but `UnwindOperator` materialises its list into a
/// `Vec<Record>`, one clone per row, so a bulk-ingest clause would hold the entire
/// file *and* a record per line in memory. This holds a `csv::Reader` and yields one
/// record at a time, which is the only version that can honestly use the word bulk.
///
/// The reader is opened lazily, on the first `next()`, so a query that is planned
/// and never pulled does not touch the filesystem, and `reset()` can drop it.
pub struct LoadCsvOperator {
    input: OperatorBox,
    clause: crate::query::ast::LoadCsvClause,
    /// The row this file is being read for. `LOAD CSV` is a source and its input is
    /// a single empty row in every realistic query, but the operator is written for
    /// the general case rather than assuming it.
    current: Option<Record>,
    reader: Option<csv::Reader<std::fs::File>>,
    headers: Vec<String>,
    exhausted: bool,
}

impl LoadCsvOperator {
    pub fn new(input: OperatorBox, clause: crate::query::ast::LoadCsvClause) -> Self {
        Self {
            input,
            clause,
            current: None,
            reader: None,
            headers: Vec::new(),
            exhausted: false,
        }
    }

    fn open(&mut self, record: &Record, store: &GraphStore) -> ExecutionResult<()> {
        let source = match eval_expression(&self.clause.source, record, store)? {
            Value::Property(PropertyValue::String(s)) => s,
            other => {
                return Err(ExecutionError::TypeError(format!(
                    "LOAD CSV FROM expects a string path, got {other:?}"
                )))
            }
        };
        let path = crate::query::csv_source::resolve(&source)
            .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;
        let file = std::fs::File::open(&path)
            .map_err(|e| ExecutionError::RuntimeError(format!("LOAD CSV cannot open '{}': {e}", path.display())))?;

        let mut reader = csv::ReaderBuilder::new()
            .delimiter(self.clause.field_terminator.unwrap_or(',') as u8)
            .has_headers(self.clause.with_headers)
            // A ragged row is an error, not a row with some fields missing. Without
            // headers the row is a list and a short one changes what `row[3]` means.
            .flexible(false)
            .from_reader(file);

        self.headers = if self.clause.with_headers {
            reader
                .headers()
                .map_err(|e| ExecutionError::RuntimeError(format!("LOAD CSV cannot read the header row: {e}")))?
                .iter()
                .map(|h| h.trim().to_string())
                .collect()
        } else {
            Vec::new()
        };
        self.reader = Some(reader);
        Ok(())
    }

    /// A field becomes a string. Cypher's `LOAD CSV` does not infer types — every
    /// field arrives as a string and the query converts with `toInteger`/`toFloat` —
    /// and guessing here would make `007` an integer and lose the zeros, silently,
    /// in an ingest path.
    fn field(raw: &str) -> Value {
        Value::Property(PropertyValue::String(raw.to_string()))
    }
}

impl PhysicalOperator for LoadCsvOperator {
    fn live_read(&self) -> Option<LiveRead<'_>> {
        Some(LiveRead::Rows)
    }

    fn next_mut(&mut self, store: &mut GraphStore, tenant_id: &str) -> ExecutionResult<Option<Record>> {
        drain_input_for_write(&mut self.input, store, tenant_id)?;
        self.next(store)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        loop {
            if self.reader.is_none() {
                if self.exhausted {
                    return Ok(None);
                }
                let record = match self.input.next(store)? {
                    Some(r) => r,
                    None => {
                        self.exhausted = true;
                        return Ok(None);
                    }
                };
                self.open(&record, store)?;
                self.current = Some(record);
            }

            let reader = self.reader.as_mut().expect("opened above");
            let mut row = csv::StringRecord::new();
            let more = reader
                .read_record(&mut row)
                .map_err(|e| ExecutionError::RuntimeError(format!("LOAD CSV: {e}")))?;
            if !more {
                // This file is done; the next input row, if any, opens the next one.
                self.reader = None;
                self.current = None;
                continue;
            }

            let value = if self.clause.with_headers {
                let mut map = std::collections::BTreeMap::new();
                for (i, header) in self.headers.iter().enumerate() {
                    map.insert(header.clone(), Self::field(row.get(i).unwrap_or("")));
                }
                Value::Map(map)
            } else {
                Value::List(row.iter().map(Self::field).collect())
            };

            let mut out = self.current.clone().unwrap_or_default();
            out.bind(self.clause.variable.clone(), value);
            return Ok(Some(out));
        }
    }

    fn reset(&mut self) {
        self.input.reset();
        self.reader = None;
        self.current = None;
        self.headers.clear();
        self.exhausted = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "LoadCsv".to_string(),
            details: format!(
                "{} AS {}{}",
                format_expression(&self.clause.source),
                self.clause.variable,
                if self.clause.with_headers { " (with headers)" } else { "" }
            ),
            children: vec![self.input.describe()],
        }
    }
}

/// `LOAD PARQUET` — one row per Parquet record, bound as a map of column name to
/// value (LANG-09, #1098).
///
/// Streams the same way [`LoadCsvOperator`] does: it holds a
/// `ParquetRecordBatchReader` and one decoded record batch at a time, never the
/// file. The reader is opened lazily, on the first `next()`, behind the same import
/// gate as `LOAD CSV` ([`crate::query::csv_source::resolve`]).
///
/// Cells convert exactly as `/api/import/parquet` converts them
/// ([`crate::export::import::cell`]), so a file means the same thing through either
/// door. A null cell binds its key to `null`. A column whose Arrow type has no
/// `PropertyValue` is refused by name when the file is opened: the HTTP importer
/// names such a column in its response, and a query has nowhere to put that, so
/// the loud equivalent is an error rather than a column that silently does not
/// arrive.
///
/// This adds the clause, not a speedup: ingest is bound by the single-core
/// `&mut GraphStore` write path (#503), not by parsing, so a Parquet source loads
/// at the same rate a CSV one does.
#[cfg(feature = "arrow")]
pub struct LoadParquetOperator {
    input: OperatorBox,
    clause: crate::query::ast::LoadParquetClause,
    /// The row this file is being read for, as in [`LoadCsvOperator`].
    current: Option<Record>,
    reader: Option<parquet::arrow::arrow_reader::ParquetRecordBatchReader>,
    /// The record batch being read from, and the next row in it.
    batch: Option<arrow::record_batch::RecordBatch>,
    row: usize,
    columns: Vec<String>,
    exhausted: bool,
}

#[cfg(feature = "arrow")]
impl LoadParquetOperator {
    pub fn new(input: OperatorBox, clause: crate::query::ast::LoadParquetClause) -> Self {
        Self {
            input,
            clause,
            current: None,
            reader: None,
            batch: None,
            row: 0,
            columns: Vec::new(),
            exhausted: false,
        }
    }

    fn open(&mut self, record: &Record, store: &GraphStore) -> ExecutionResult<()> {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let source = match eval_expression(&self.clause.source, record, store)? {
            Value::Property(PropertyValue::String(s)) => s,
            other => {
                return Err(ExecutionError::TypeError(format!(
                    "LOAD PARQUET FROM expects a string path, got {other:?}"
                )))
            }
        };
        let path = crate::query::csv_source::resolve(&source)
            .map_err(|e| ExecutionError::RuntimeError(e.message_for("LOAD PARQUET")))?;
        let file = std::fs::File::open(&path).map_err(|e| {
            ExecutionError::RuntimeError(format!(
                "LOAD PARQUET cannot open '{}': {e}",
                path.display()
            ))
        })?;
        let not_parquet = |e: parquet::errors::ParquetError| {
            ExecutionError::RuntimeError(format!(
                "LOAD PARQUET cannot read '{}' as Parquet: {e}",
                path.display()
            ))
        };
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(not_parquet)?;

        let unsupported: Vec<String> = builder
            .schema()
            .fields()
            .iter()
            .filter(|f| !crate::export::import::converts(f.data_type()))
            .map(|f| format!("{} ({})", f.name(), f.data_type()))
            .collect();
        if !unsupported.is_empty() {
            return Err(ExecutionError::RuntimeError(format!(
                "LOAD PARQUET cannot read '{}': no property type for column {}",
                path.display(),
                unsupported.join(", ")
            )));
        }

        self.columns = builder
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        self.reader = Some(builder.build().map_err(not_parquet)?);
        self.batch = None;
        self.row = 0;
        Ok(())
    }
}

#[cfg(feature = "arrow")]
impl PhysicalOperator for LoadParquetOperator {
    fn live_read(&self) -> Option<LiveRead<'_>> {
        Some(LiveRead::Rows)
    }

    fn next_mut(
        &mut self,
        store: &mut GraphStore,
        tenant_id: &str,
    ) -> ExecutionResult<Option<Record>> {
        drain_input_for_write(&mut self.input, store, tenant_id)?;
        self.next(store)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        loop {
            if self.reader.is_none() {
                if self.exhausted {
                    return Ok(None);
                }
                let record = match self.input.next(store)? {
                    Some(r) => r,
                    None => {
                        self.exhausted = true;
                        return Ok(None);
                    }
                };
                self.open(&record, store)?;
                self.current = Some(record);
            }

            let has_row = matches!(&self.batch, Some(b) if self.row < b.num_rows());
            if !has_row {
                let reader = self.reader.as_mut().expect("opened above");
                match reader.next() {
                    Some(batch) => {
                        self.batch = Some(batch.map_err(|e| {
                            ExecutionError::RuntimeError(format!("LOAD PARQUET: {e}"))
                        })?);
                        self.row = 0;
                        continue;
                    }
                    None => {
                        // This file is done; the next input row, if any, opens the next one.
                        self.reader = None;
                        self.batch = None;
                        self.current = None;
                        continue;
                    }
                }
            }

            let batch = self.batch.as_ref().expect("checked above");
            let mut map = std::collections::BTreeMap::new();
            for (i, name) in self.columns.iter().enumerate() {
                let value = match crate::export::import::cell(batch.column(i).as_ref(), self.row) {
                    Some(v) => Value::Property(v),
                    // Every column's type was checked on open, so `None` is a null.
                    None => Value::Null,
                };
                map.insert(name.clone(), value);
            }
            self.row += 1;

            let mut out = self.current.clone().unwrap_or_default();
            out.bind(self.clause.variable.clone(), Value::Map(map));
            return Ok(Some(out));
        }
    }

    fn reset(&mut self) {
        self.input.reset();
        self.reader = None;
        self.batch = None;
        self.row = 0;
        self.current = None;
        self.columns.clear();
        self.exhausted = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "LoadParquet".to_string(),
            details: format!(
                "{} AS {}",
                format_expression(&self.clause.source),
                self.clause.variable
            ),
            children: vec![self.input.describe()],
        }
    }
}

/// `LOAD PARQUET` in a build without the `arrow` feature (HW-05, #1623): the
/// clause still parses and plans, and running it is refused by name, so a query
/// written for the full build fails loudly on an Edge build instead of binding
/// nothing.
#[cfg(not(feature = "arrow"))]
pub struct LoadParquetOperator {
    input: OperatorBox,
    clause: crate::query::ast::LoadParquetClause,
}

#[cfg(not(feature = "arrow"))]
impl LoadParquetOperator {
    pub fn new(input: OperatorBox, clause: crate::query::ast::LoadParquetClause) -> Self {
        Self { input, clause }
    }
}

#[cfg(not(feature = "arrow"))]
impl PhysicalOperator for LoadParquetOperator {
    fn live_read(&self) -> Option<LiveRead<'_>> {
        Some(LiveRead::Rows)
    }

    fn next_mut(&mut self, store: &mut GraphStore, _tenant_id: &str) -> ExecutionResult<Option<Record>> {
        self.next(store)
    }

    fn children_mut(&mut self) -> Vec<&mut OperatorBox> {
        vec![&mut self.input]
    }

    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "LOAD PARQUET: this build has no Parquet support (built without the `arrow` \
             feature, as the Edge build is); use LOAD CSV, or a build with default features"
                .to_string(),
        ))
    }

    fn reset(&mut self) {
        self.input.reset();
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "LoadParquet".to_string(),
            details: format!("{} AS {}", format_expression(&self.clause.source), self.clause.variable),
            children: vec![self.input.describe()],
        }
    }
}

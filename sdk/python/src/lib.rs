//! Python bindings for the Samyama Graph Database SDK
//!
//! Exposes SamyamaClient with both embedded and remote modes to Python.

use pyo3::prelude::*;
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::{PyImportError, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::types::{PyBytes, PyDict};
use samyama_sdk::{
    ConnectionConfig, EmbeddedClient, ExportFormat, NlqSettings, RemoteClient, RowStream, SamyamaClient as SamyamaClientTrait,
    QueryResult as SdkQueryResult,
    AlgorithmClient, PageRankConfig, PcaConfig,
    VectorClient, DistanceMetric, NodeId,
};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::runtime::Runtime;

mod env;

pyo3::create_exception!(
    samyama,
    RequestTimeoutError,
    PyRuntimeError,
    "The server did not answer in time (#2175).\n\n\
     If the request was a write, the server may or may not have applied it. A \
     write without an idempotency key was not sent again; a keyed one was \
     retried and still got no answer (#2176). Retry it only under the same key \
     (query_with_idempotency_key) or if the statement is safe to run twice \
     (MERGE on a key, a write under a unique constraint, SET to a fixed value). \
     A subclass of RuntimeError, so existing `except RuntimeError` handlers \
     still catch it."
);

/// The Python exception for an SDK error.
///
/// A timeout raises `RequestTimeoutError`, everything else `RuntimeError`.
/// Both used to raise `RuntimeError: HTTP error: error sending request`, so a
/// caller could not tell a write that may have happened from one that
/// certainly did not (#2175).
fn sdk_err(e: samyama_sdk::SamyamaError) -> PyErr {
    match e {
        samyama_sdk::SamyamaError::Timeout(_) => RequestTimeoutError::new_err(e.to_string()),
        e => PyRuntimeError::new_err(e.to_string()),
    }
}

/// Create a shared tokio runtime for all async operations
fn get_runtime() -> &'static Runtime {
    use std::sync::OnceLock;
    static RT: OnceLock<Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        Runtime::new().expect("Failed to create tokio runtime")
    })
}

pyo3::create_exception!(
    samyama,
    RequestCancelled,
    pyo3::exceptions::PyException,
    "A request stopped by its `CancelToken` before it finished (API-06, #1741)."
);

pyo3::create_exception!(
    samyama,
    RollbackConflict,
    pyo3::exceptions::PyException,
    "A rollback refused because another writer committed changes to the same \
     entities since the checkpoint (#2093). `checkpoint`, `entities` and `diff` \
     say which, and the graph is unchanged."
);

/// The client of a checkpoint method; a remote client is refused (#2093).
fn embedded_for_checkpoint<'a>(inner: &'a ClientInner, method: &str) -> PyResult<&'a EmbeddedClient> {
    match inner {
        ClientInner::Embedded(c) => Ok(c),
        ClientInner::Remote(_) => Err(PyRuntimeError::new_err(format!(
            "{method} is only available in embedded mode (SamyamaClient.embedded()): \
             checkpoints live in the process that holds the graph, and the server does \
             not expose them over HTTP yet"
        ))),
    }
}

fn entity_json(entity: &samyama_sdk::EntityRef) -> serde_json::Value {
    match entity {
        samyama_sdk::EntityRef::Node(id) => serde_json::json!({"kind": "node", "id": id.as_u64()}),
        samyama_sdk::EntityRef::Edge(id) => serde_json::json!({"kind": "edge", "id": id.as_u64()}),
    }
}

/// A diff as plain JSON: ids as integers, values as the query results render
/// them, an absent property as `None`.
fn diff_json(diff: &samyama_sdk::GraphDiff) -> serde_json::Value {
    let value = |v: &Option<samyama_sdk::PropertyValue>| v.as_ref().map(|v| v.to_json()).unwrap_or(serde_json::Value::Null);
    serde_json::json!({
        "from_version": diff.from_version,
        "to_version": diff.to_version,
        "nodes_added": diff.nodes_added.iter().map(|id| id.as_u64()).collect::<Vec<_>>(),
        "nodes_deleted": diff.nodes_deleted.iter().map(|id| id.as_u64()).collect::<Vec<_>>(),
        "edges_added": diff.edges_added.iter().map(|id| id.as_u64()).collect::<Vec<_>>(),
        "edges_deleted": diff.edges_deleted.iter().map(|id| id.as_u64()).collect::<Vec<_>>(),
        "property_changes": diff.property_changes.iter().map(|c| {
            let mut entity = entity_json(&c.entity);
            entity["key"] = serde_json::json!(c.key);
            entity["old"] = value(&c.old);
            entity["new"] = value(&c.new);
            entity
        }).collect::<Vec<_>>(),
        "label_changes": diff.label_changes.iter().map(|c| serde_json::json!({
            "node": c.node.as_u64(),
            "label": c.label.as_str(),
            "added": c.added,
        })).collect::<Vec<_>>(),
    })
}

fn rollback_stats_json(stats: &samyama_sdk::RollbackStats) -> serde_json::Value {
    serde_json::json!({
        "checkpoint": stats.checkpoint,
        "version": stats.version,
        "nodes_removed": stats.nodes_removed,
        "nodes_restored": stats.nodes_restored,
        "edges_removed": stats.edges_removed,
        "edges_restored": stats.edges_restored,
        "properties_reverted": stats.properties_reverted,
        "labels_reverted": stats.labels_reverted,
        "failures": stats.failures,
    })
}

/// `diff_since` on the embedded client, as a dict.
fn diff_since_py(py: Python<'_>, client: &EmbeddedClient, version: u64) -> PyResult<Py<PyAny>> {
    let diff = wait(py, None, client.diff_since(version))?
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    json_to_py(py, &diff_json(&diff))
}

/// `rollback_to` on the embedded client, as a dict; a conflict raises
/// `RollbackConflict` carrying the entities and the diff.
fn rollback_to_py(py: Python<'_>, client: &EmbeddedClient, version: u64) -> PyResult<Py<PyAny>> {
    match wait(py, None, client.rollback_to(version))? {
        Ok(stats) => json_to_py(py, &rollback_stats_json(&stats)),
        Err(samyama_sdk::RollbackError::Conflict(conflict)) => {
            let err = RollbackConflict::new_err(conflict.to_string());
            let value = err.value(py);
            value.setattr("checkpoint", conflict.checkpoint)?;
            let entities: Vec<serde_json::Value> = conflict.entities.iter().map(entity_json).collect();
            value.setattr("entities", json_to_py(py, &serde_json::Value::Array(entities))?)?;
            value.setattr("diff", json_to_py(py, &diff_json(&conflict.diff))?)?;
            Err(err)
        }
        Err(e) => Err(PyValueError::new_err(e.to_string())),
    }
}

/// A checkpoint as a `with` block (#2093): `with client.branch() as b:`.
///
/// Leaving the block rolls the graph back to the checkpoint, unless
/// `b.commit()` was called, which keeps every change and releases it. An
/// exception in the block is never suppressed; the rollback runs first.
#[pyclass]
struct Branch {
    inner: Arc<ClientInner>,
    version: u64,
    open: bool,
}

#[pymethods]
impl Branch {
    /// The checkpoint's version.
    #[getter]
    fn version(&self) -> u64 {
        self.version
    }

    /// Whether the branch is still open: neither committed nor rolled back.
    #[getter]
    fn open(&self) -> bool {
        self.open
    }

    /// What changed since the branch began, as `SamyamaClient.diff_since`.
    fn diff(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let client = embedded_for_checkpoint(&self.inner, "Branch.diff")?;
        diff_since_py(py, client, self.version)
    }

    /// Keep every change and release the checkpoint.
    fn commit(&mut self, py: Python<'_>) -> PyResult<()> {
        if !self.open {
            return Err(PyRuntimeError::new_err("the branch is already closed"));
        }
        let client = embedded_for_checkpoint(&self.inner, "Branch.commit")?;
        wait(py, None, client.release_checkpoint(self.version))?;
        self.open = false;
        Ok(())
    }

    /// Undo every change since the branch began, now. Returns what was done,
    /// as `SamyamaClient.rollback_to`.
    fn rollback(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if !self.open {
            return Err(PyRuntimeError::new_err("the branch is already closed"));
        }
        let client = embedded_for_checkpoint(&self.inner, "Branch.rollback")?;
        let stats = rollback_to_py(py, client, self.version)?;
        self.open = false;
        Ok(stats)
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    #[pyo3(signature = (*_exc))]
    fn __exit__(&mut self, py: Python<'_>, _exc: &Bound<'_, pyo3::types::PyTuple>) -> PyResult<bool> {
        if self.open {
            self.rollback(py)?;
        }
        Ok(false)
    }

    fn __repr__(&self) -> String {
        let state = if self.open { "open" } else { "closed" };
        format!("Branch(version={}, {state})", self.version)
    }
}

/// Stops a request in flight (API-06, #1741).
///
/// Pass one as `cancel=` to `query`, `query_readonly`, `query_stream` or
/// `nlq`, and call `cancel()` from any thread -- a timer, a UI callback, the
/// `asyncio` wrapper when its task is cancelled. The waiting call raises
/// `RequestCancelled` within about 50 ms, and the request is dropped, which
/// closes its connection.
///
/// What that stops on the server: a **stream** stops producing rows when its
/// connection closes (#1393). A buffered query that the server has already
/// started is not interrupted -- the engine has no cancel-this-query call --
/// and runs to its end or to the query deadline. What the token guarantees is
/// that the *caller* is no longer held by it.
///
/// A token stays cancelled: one used again cancels the next call at once,
/// before anything is sent.
#[pyclass]
#[derive(Clone)]
struct CancelToken {
    flag: Arc<std::sync::atomic::AtomicBool>,
}

#[pymethods]
impl CancelToken {
    #[new]
    fn new() -> Self {
        CancelToken { flag: Arc::new(std::sync::atomic::AtomicBool::new(false)) }
    }

    /// Ask every call using this token to stop. Safe from any thread.
    fn cancel(&self) {
        self.flag.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether `cancel()` has been called.
    #[getter]
    fn cancelled(&self) -> bool {
        self.flag.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// How often a blocked call looks up from the network to see whether it has
/// been asked to stop: by its `CancelToken`, or by Ctrl-C.
const CANCEL_POLL: std::time::Duration = std::time::Duration::from_millis(50);

/// Run `fut` to completion on the shared runtime, without the GIL, and stop
/// early if the caller asks (API-06, #1741).
///
/// `py.detach(|| block_on(fut))` -- what every call did -- cannot be stopped:
/// the thread is inside `block_on` until the server answers, so Ctrl-C waited
/// for the query, and a cancelled `asyncio` task left its worker thread
/// waiting behind it. Here the future is polled in `CANCEL_POLL` slices; in
/// between, the GIL is taken back just long enough to run Python's signal
/// handlers (Ctrl-C raises `KeyboardInterrupt` out of this call) and to read
/// the token. Either way out drops the future, which aborts the request.
///
/// A slice that ends because the future finished returns at once: the poll
/// interval bounds how long a *cancel* takes to land, never how long a
/// result takes to arrive.
fn wait<F>(py: Python<'_>, cancel: Option<&CancelToken>, fut: F) -> PyResult<F::Output>
where
    F: std::future::Future + Send,
    F::Output: Send,
{
    let mut fut = std::pin::pin!(fut);
    loop {
        if cancel.is_some_and(|c| c.cancelled()) {
            return Err(RequestCancelled::new_err(
                "the request was cancelled by its CancelToken",
            ));
        }
        // The timer is made inside `block_on`: a tokio timer needs the
        // runtime's context when it is created, not only when it is polled.
        let step = py.detach(|| {
            get_runtime().block_on(async { tokio::time::timeout(CANCEL_POLL, fut.as_mut()).await })
        });
        if let Ok(out) = step {
            return Ok(out);
        }
        py.check_signals()?;
    }
}

/// Query result returned from Cypher queries
#[pyclass]
struct QueryResult {
    #[pyo3(get)]
    columns: Vec<String>,
    records_json: Vec<Vec<serde_json::Value>>,
    nodes_json: Vec<serde_json::Value>,
    edges_json: Vec<serde_json::Value>,
}

#[pymethods]
impl QueryResult {
    fn __len__(&self) -> usize {
        self.records_json.len()
    }

    fn __repr__(&self) -> String {
        format!("QueryResult(columns={:?}, records={})", self.columns, self.records_json.len())
    }

    #[getter]
    fn records(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        json_to_py(py, &serde_json::Value::Array(
            self.records_json.iter().map(|row| serde_json::Value::Array(row.clone())).collect()
        ))
    }

    #[getter]
    fn nodes(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        json_to_py(py, &serde_json::Value::Array(self.nodes_json.clone()))
    }

    #[getter]
    fn edges(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        json_to_py(py, &serde_json::Value::Array(self.edges_json.clone()))
    }
}

/// The rows of a streamed query, one dict per row keyed by column (#1632).
///
/// Iterating pulls rows from the server as they are needed; nothing is
/// buffered whole. Stopping early -- `break`, `close()`, leaving a `with`
/// block, or dropping the iterator -- closes the connection, and the server
/// stops producing rows. A server error, or a body that ends without its
/// trailer, raises `RuntimeError` from the iteration.
#[pyclass]
struct QueryStream {
    #[pyo3(get)]
    columns: Vec<String>,
    inner: Option<StreamSource>,
    /// The token the stream was opened with; it can stop the stream between
    /// rows as well as while it opens.
    cancel: Option<CancelToken>,
}

enum StreamSource {
    Remote(RowStream),
    /// Embedded mode: the engine is in-process, so there is no connection to
    /// stream over; the rows are the query's result, iterated.
    Buffered(std::vec::IntoIter<Vec<serde_json::Value>>),
}

#[pymethods]
impl QueryStream {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(mut slf: PyRefMut<'_, Self>, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        let row = match slf.inner.as_mut() {
            None => return Ok(None),
            Some(StreamSource::Buffered(rows)) => rows.next(),
            Some(StreamSource::Remote(_)) => {
                let token = slf.cancel.clone();
                let Some(StreamSource::Remote(stream)) = slf.inner.as_mut() else {
                    unreachable!("matched above")
                };
                let next = match wait(py, token.as_ref(), stream.next_row()) {
                    Ok(next) => next,
                    Err(e) => {
                        // Cancelled or interrupted: drop the stream, which
                        // closes the connection, and the server stops.
                        slf.inner = None;
                        return Err(e);
                    }
                };
                match next {
                    Ok(row) => row,
                    Err(e) => {
                        slf.inner = None;
                        return Err(sdk_err(e));
                    }
                }
            }
        };
        let Some(row) = row else {
            slf.inner = None;
            return Ok(None);
        };
        let dict = PyDict::new(py);
        for (col, value) in slf.columns.iter().zip(row.iter()) {
            dict.set_item(col, json_to_py(py, value)?)?;
        }
        Ok(Some(dict.into_any().unbind()))
    }

    /// Stop reading: closes the connection, so the server stops producing.
    fn close(&mut self) {
        self.inner = None;
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __exit__(
        &mut self,
        _exc_type: Option<Py<PyAny>>,
        _exc: Option<Py<PyAny>>,
        _tb: Option<Py<PyAny>>,
    ) -> bool {
        self.inner = None;
        false
    }
}

/// Server status information
#[pyclass]
#[derive(Clone)]
struct ServerStatus {
    #[pyo3(get)]
    status: String,
    #[pyo3(get)]
    version: String,
    #[pyo3(get)]
    nodes: u64,
    #[pyo3(get)]
    edges: u64,
}

#[pymethods]
impl ServerStatus {
    fn __repr__(&self) -> String {
        format!(
            "ServerStatus(status='{}', version='{}', nodes={}, edges={})",
            self.status, self.version, self.nodes, self.edges
        )
    }
}

/// Convert SDK QueryResult to Python QueryResult
fn convert_query_result(result: SdkQueryResult) -> PyResult<QueryResult> {
    let nodes_json: Vec<serde_json::Value> = result.nodes.iter().map(|n| {
        serde_json::json!({
            "id": n.id,
            "labels": n.labels,
            "properties": n.properties,
        })
    }).collect();

    let edges_json: Vec<serde_json::Value> = result.edges.iter().map(|e| {
        serde_json::json!({
            "id": e.id,
            "source": e.source,
            "target": e.target,
            "type": e.edge_type,
            "properties": e.properties,
        })
    }).collect();

    Ok(QueryResult {
        columns: result.columns,
        records_json: result.records,
        nodes_json,
        edges_json,
    })
}

/// A query's `params` dict as JSON, for binding as `$name` (#2215).
///
/// Keys must be strings. Values may be None, bool, int, float, str, or a list
/// or dict of those; anything else is a `TypeError` naming the parameter,
/// rather than its `str()` sent in its place.
fn params_from_py(params: Option<&Bound<'_, PyDict>>) -> PyResult<HashMap<String, serde_json::Value>> {
    let mut out = HashMap::new();
    if let Some(d) = params {
        for (k, v) in d.iter() {
            let name: String = k
                .extract()
                .map_err(|_| PyTypeError::new_err(format!("parameter names must be str, not {}", k.get_type())))?;
            let value = py_to_json(&v)
                .map_err(|e| PyTypeError::new_err(format!("parameter ${name}: {e}")))?;
            out.insert(name, value);
        }
    }
    Ok(out)
}

/// How deeply lists and dicts may nest in a parameter. Deeper is refused,
/// which also stops a list that contains itself before it exhausts the stack.
const MAX_PARAM_DEPTH: usize = 64;

fn py_to_json(v: &Bound<'_, PyAny>) -> Result<serde_json::Value, String> {
    py_to_json_at(v, 0)
}

fn py_to_json_at(v: &Bound<'_, PyAny>, depth: usize) -> Result<serde_json::Value, String> {
    use pyo3::types::{PyBool, PyFloat, PyInt, PyList, PyString, PyTuple};
    if depth > MAX_PARAM_DEPTH {
        return Err(format!("a value nested more than {MAX_PARAM_DEPTH} deep cannot be bound"));
    }
    if v.is_none() {
        return Ok(serde_json::Value::Null);
    }
    // bool before int: Python's True is an int.
    if v.is_instance_of::<PyBool>() {
        return v.extract::<bool>().map(serde_json::Value::Bool).map_err(|e| e.to_string());
    }
    if v.is_instance_of::<PyInt>() {
        return v
            .extract::<i64>()
            .map(serde_json::Value::from)
            .map_err(|_| "an int outside the 64-bit range".to_string());
    }
    if v.is_instance_of::<PyFloat>() {
        let f = v.extract::<f64>().map_err(|e| e.to_string())?;
        return serde_json::Number::from_f64(f)
            .map(serde_json::Value::Number)
            .ok_or_else(|| format!("{f} cannot be bound"));
    }
    if v.is_instance_of::<PyString>() {
        return v.extract::<String>().map(serde_json::Value::String).map_err(|e| e.to_string());
    }
    if v.is_instance_of::<PyList>() || v.is_instance_of::<PyTuple>() {
        let items = v
            .try_iter()
            .map_err(|e| e.to_string())?
            .map(|item| item.map_err(|e| e.to_string()).and_then(|i| py_to_json_at(&i, depth + 1)))
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(serde_json::Value::Array(items));
    }
    if let Ok(d) = v.extract::<Bound<'_, PyDict>>() {
        let mut map = serde_json::Map::new();
        for (k, item) in d.iter() {
            let key: String = k.extract().map_err(|_| "map keys must be str".to_string())?;
            map.insert(key, py_to_json_at(&item, depth + 1)?);
        }
        return Ok(serde_json::Value::Object(map));
    }
    Err(format!("a {} cannot be bound", v.get_type()))
}

/// Convert a serde_json::Value to a Python object
fn json_to_py(py: Python<'_>, value: &serde_json::Value) -> PyResult<Py<PyAny>> {
    match value {
        serde_json::Value::Null => Ok(py.None()),
        serde_json::Value::Bool(b) => b.into_py_any(py),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.into_py_any(py)
            } else if let Some(f) = n.as_f64() {
                f.into_py_any(py)
            } else {
                Ok(py.None())
            }
        }
        serde_json::Value::String(s) => s.into_py_any(py),
        serde_json::Value::Array(arr) => {
            let list: Vec<Py<PyAny>> = arr.iter()
                .map(|v| json_to_py(py, v))
                .collect::<PyResult<_>>()?;
            list.into_py_any(py)
        }
        serde_json::Value::Object(map) => {
            let dict = PyDict::new(py);
            for (k, v) in map {
                dict.set_item(k, json_to_py(py, v)?)?;
            }
            dict.into_py_any(py)
        }
    }
}

/// Internal enum to hold either embedded or remote client
enum ClientInner {
    Embedded(EmbeddedClient),
    Remote(RemoteClient),
}

/// Python client for the Samyama Graph Database.
///
/// Create with `SamyamaClient.embedded()` for in-process mode
/// or `SamyamaClient.connect(url)` for remote mode.
#[pyclass]
struct SamyamaClient {
    inner: Arc<ClientInner>,
}

impl SamyamaClient {
    fn require_embedded(&self) -> PyResult<&EmbeddedClient> {
        match &*self.inner {
            ClientInner::Embedded(c) => Ok(c),
            ClientInner::Remote(_) => Err(PyRuntimeError::new_err(
                "Algorithm methods are only available in embedded mode. Use SamyamaClient.embedded()."
            )),
        }
    }

    /// The embedded client, for a snapshot method; a remote client is refused
    /// with where to go instead (#2092).
    fn embedded_for_snapshot(&self, method: &str) -> PyResult<&EmbeddedClient> {
        match &*self.inner {
            ClientInner::Embedded(c) => Ok(c),
            ClientInner::Remote(_) => Err(PyRuntimeError::new_err(format!(
                "{method} reads or writes a file in this process, so it is only available in \
                 embedded mode (SamyamaClient.embedded() or SamyamaClient.open_snapshot(path)). \
                 A server imports and exports snapshots itself: \
                 POST /api/snapshot/import and POST /api/snapshot/export."
            ))),
        }
    }

    /// A read query's result as Arrow IPC or Parquet bytes, from whichever
    /// client this is (#2267).
    fn export_bytes(
        &self,
        py: Python<'_>,
        cypher: &str,
        graph: &str,
        format: ExportFormat,
        cancel: Option<&CancelToken>,
    ) -> PyResult<Vec<u8>> {
        let result = match &*self.inner {
            ClientInner::Embedded(c) => wait(py, cancel, c.export(graph, cypher, format))?,
            ClientInner::Remote(c) => wait(py, cancel, c.export(graph, cypher, format))?,
        };
        result.map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    /// Import `path` into `client`, as `import_snapshot` does.
    fn import_into(
        py: Python<'_>,
        client: &EmbeddedClient,
        path: &str,
        dedup_keys: Option<Vec<String>>,
        allow_conflicts: bool,
    ) -> PyResult<Py<PyAny>> {
        if allow_conflicts && dedup_keys.is_none() {
            // Conflicts are between nodes a dedup key merges; with no keys,
            // nothing merges and the flag would be accepted and ignored.
            return Err(PyValueError::new_err(
                "allow_conflicts only applies with dedup_keys: without keys nothing is merged",
            ));
        }
        let path = std::path::PathBuf::from(path);
        let started = std::time::Instant::now();
        // The SDK's error is not `Send`, so it is turned into text before it
        // leaves the detached section.
        let stats = py
            .detach(|| {
                let rt = get_runtime();
                match &dedup_keys {
                    None => rt.block_on(client.import_snapshot("default", &path)),
                    Some(keys) => {
                        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
                        rt.block_on(client.import_snapshot_dedup_options(
                            "default", &path, &keys, allow_conflicts,
                        ))
                    }
                }
                .map_err(|e| e.to_string())
            })
            .map_err(|e| {
                PyRuntimeError::new_err(format!("import_snapshot({}): {e}", path.display()))
            })?;
        let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
        // The keys of the server's `POST /api/snapshot/import` response, so a
        // caller reads one shape whichever way the snapshot came in.
        let report = serde_json::json!({
            "nodes_imported": stats.node_count,
            "edges_imported": stats.edge_count,
            "nodes_merged": stats.merged_count,
            "merges_refused_conflicting": stats.merges_refused_conflicting,
            "edges_deduplicated": stats.edges_deduplicated,
            "parallel_edges_kept": stats.parallel_edges_kept,
            "merge_groups": stats.merge_groups,
            "largest_merge_group": stats.largest_merge_group,
            "merges_by_key": stats.merges_by_key.iter()
                .map(|(k, n)| serde_json::json!({"key": k, "merged": n}))
                .collect::<Vec<_>>(),
            "property_conflicts_by_key": stats.property_conflicts_by_key.iter()
                .map(|(k, n)| serde_json::json!({"key": k, "conflicts": n}))
                .collect::<Vec<_>>(),
            "property_conflict_samples": stats.property_conflict_samples.iter()
                .map(|c| serde_json::json!({"key": c.key, "kept": c.kept, "discarded": c.discarded}))
                .collect::<Vec<_>>(),
            "dedup_keys_unused": stats.dedup_keys_unused.iter()
                .map(|u| serde_json::json!({"key": u.key, "incoming_nodes_with_key": u.incoming_nodes_with_key}))
                .collect::<Vec<_>>(),
            "labels": stats.labels,
            "edge_types": stats.edge_types,
            "indexes_restored": stats.indexes.map(|r| serde_json::json!({
                "property": r.property,
                "unique": r.unique,
                "fulltext": r.fulltext,
                "vector": r.vector,
                "failed": r.failed,
                "conflicts": stats.index_conflicts,
            })),
            "duration_ms": duration_ms,
        });
        json_to_py(py, &report)
    }
}

/// This build serves one graph. The embedded client's snapshot methods have no
/// graph of their own to select, so another name is refused rather than
/// accepted and ignored -- the same rule `query` follows (#366).
fn require_default_graph(method: &str, graph: &str) -> PyResult<()> {
    if graph == "default" {
        Ok(())
    } else {
        Err(PyValueError::new_err(format!(
            "{method}: this build serves a single graph, \"default\"; got graph=\"{graph}\""
        )))
    }
}

#[pymethods]
impl SamyamaClient {
    /// Create an in-process embedded client (no server needed)
    #[staticmethod]
    fn embedded() -> PyResult<Self> {
        Ok(SamyamaClient {
            inner: Arc::new(ClientInner::Embedded(EmbeddedClient::new())),
        })
    }

    /// True when backed by an in-process `EmbeddedClient`, false for `connect(url)` (#2292).
    #[getter]
    fn is_embedded(&self) -> bool {
        matches!(&*self.inner, ClientInner::Embedded(_))
    }

    /// Connect to a running Samyama server via HTTP.
    ///
    /// `timeout_seconds` bounds a whole request and `connect_timeout_seconds`
    /// just the TCP connect; `max_retries` retries a timeout or connection
    /// failure with exponential backoff starting at `retry_base_delay_ms`.
    ///
    /// The defaults are the point of the arguments existing. This used to build
    /// a client with no request timeout, so a server that accepted the
    /// connection and then stopped talking hung the caller until the process
    /// was killed -- with no way for a notebook, a web request or an agent loop
    /// to recover (samyama-graph#1326). Pass `timeout_seconds=None` to restore
    /// the old behaviour deliberately.
    #[staticmethod]
    ///
    /// The client keeps a pool of connections and reuses them (API-06,
    /// #1741): `pool_max_idle_per_host` is how many idle connections it keeps
    /// open for reuse, and `pool_idle_timeout_seconds` how long an unused one
    /// is kept before it is closed (`None` keeps them until the server closes
    /// them). `pool_max_idle_per_host=0` turns reuse off: every request opens
    /// a fresh connection.
    ///
    /// `idempotency_keys` sends every write with an `Idempotency-Key` of its
    /// own (#2176), so a write whose reply timed out is retried and still
    /// applied once. Turn it off for a server older than #2176, which ignores
    /// the header: writes then carry no key, and a write that times out is
    /// sent once and raises `RequestTimeoutError` (#2175).
    #[pyo3(signature = (url, timeout_seconds=30.0, connect_timeout_seconds=5.0, max_retries=2, retry_base_delay_ms=100, pool_max_idle_per_host=8, pool_idle_timeout_seconds=90.0, idempotency_keys=true, token=None))]
    #[allow(clippy::too_many_arguments)]
    fn connect(
        url: &str,
        timeout_seconds: Option<f64>,
        connect_timeout_seconds: Option<f64>,
        max_retries: u32,
        retry_base_delay_ms: u64,
        pool_max_idle_per_host: usize,
        pool_idle_timeout_seconds: Option<f64>,
        idempotency_keys: bool,
        token: Option<String>,
    ) -> PyResult<Self> {
        let secs = |v: Option<f64>| -> PyResult<Option<std::time::Duration>> {
            match v {
                None => Ok(None),
                Some(s) if s > 0.0 && s.is_finite() => {
                    Ok(Some(std::time::Duration::from_secs_f64(s)))
                }
                Some(s) => Err(PyRuntimeError::new_err(format!(
                    "timeout must be a positive number of seconds, or None for no \
                     timeout; got {s}"
                ))),
            }
        };
        let config = ConnectionConfig {
            timeout: secs(timeout_seconds)?,
            connect_timeout: secs(connect_timeout_seconds)?,
            max_retries,
            retry_base_delay: std::time::Duration::from_millis(retry_base_delay_ms),
            pool_max_idle_per_host,
            pool_idle_timeout: secs(pool_idle_timeout_seconds)?,
            ..Default::default()
        };
        let mut client =
            RemoteClient::with_config(url, config).with_idempotency_keys(idempotency_keys);
        if let Some(tok) = token {
            if !tok.is_empty() {
                client = client.with_bearer_token(tok);
            }
        }
        Ok(SamyamaClient {
            inner: Arc::new(ClientInner::Remote(client)),
        })
    }

    /// Execute a Cypher query.
    ///
    /// `params` are bound as `$name` (#2215): `query("MATCH (p {id: $id}) RETURN p",
    /// params={"id": 42})`. A value is never written into the query text, so a
    /// quote in it is a character, not syntax, and `42` stays a number.
    ///
    /// `graph` selects the target graph. This build serves a single graph, `"default"`,
    /// and the server rejects any other name. It previously accepted and ignored the
    /// argument, so datasets written under different graph names silently merged into one
    /// (#366). To keep datasets apart here, run a separate instance per dataset.
    #[pyo3(signature = (cypher, graph="default", cancel=None, params=None))]
    fn query(
        &self,
        py: Python<'_>,
        cypher: &str,
        graph: &str,
        cancel: Option<CancelToken>,
        params: Option<Bound<'_, PyDict>>,
    ) -> PyResult<QueryResult> {
        let params = params_from_py(params.as_ref())?;
        let result = match &*self.inner {
            ClientInner::Embedded(c) => wait(py, cancel.as_ref(), c.query_with_params(graph, cypher, &params))?,
            ClientInner::Remote(c) => wait(py, cancel.as_ref(), c.query_with_params(graph, cypher, &params))?,
        };
        match result {
            Ok(r) => convert_query_result(r),
            Err(e) => Err(sdk_err(e)),
        }
    }

    /// Execute a Cypher query under an idempotency key the caller chose (#2176).
    ///
    /// Every `query` against a server is already sent with a key of its own,
    /// so the client's own retries cannot apply a write twice. That key is new
    /// per call, though: if the call raises, calling again is a second write.
    /// A caller that wants to try again after an error that does not say
    /// whether the write landed (a timeout, a dropped connection) picks the
    /// key itself and sends it again: a write that committed under it answers
    /// with its first result and does not run again, for as long as the server
    /// keeps the key (`SAMYAMA_IDEMPOTENCY_TTL_SECS`, 24 h by default). The
    /// same key with a different statement is refused.
    ///
    /// Visible ASCII, no spaces, at most 255 bytes. Refused on an embedded
    /// client, which has no reply to lose and no server to keep the key.
    #[pyo3(signature = (cypher, key, graph="default"))]
    fn query_with_idempotency_key(
        &self,
        py: Python<'_>,
        cypher: &str,
        key: &str,
        graph: &str,
    ) -> PyResult<QueryResult> {
        let result = py.detach(|| {
            let rt = get_runtime();
            match &*self.inner {
                ClientInner::Embedded(_) => Err(samyama_sdk::SamyamaError::QueryError(
                    "an idempotency key needs a server to keep it; an embedded client \
                     has no reply to lose, so call query instead"
                        .to_string(),
                )),
                ClientInner::Remote(c) => {
                    rt.block_on(c.query_with_idempotency_key(graph, cypher, key))
                }
            }
        });
        match result {
            Ok(r) => convert_query_result(r),
            Err(e) => Err(PyRuntimeError::new_err(e.to_string())),
        }
    }

    /// Execute a read-only Cypher query.
    ///
    /// See `query` for `params`, and for what `graph` does -- and does not -- select.
    #[pyo3(signature = (cypher, graph="default", cancel=None, params=None))]
    fn query_readonly(
        &self,
        py: Python<'_>,
        cypher: &str,
        graph: &str,
        cancel: Option<CancelToken>,
        params: Option<Bound<'_, PyDict>>,
    ) -> PyResult<QueryResult> {
        let params = params_from_py(params.as_ref())?;
        let result = match &*self.inner {
            ClientInner::Embedded(c) => wait(py, cancel.as_ref(), c.query_readonly_with_params(graph, cypher, &params))?,
            ClientInner::Remote(c) => wait(py, cancel.as_ref(), c.query_readonly_with_params(graph, cypher, &params))?,
        };
        match result {
            Ok(r) => convert_query_result(r),
            Err(e) => Err(sdk_err(e)),
        }
    }

    /// Run a read query and iterate its rows as the server produces them,
    /// one dict per row (#1632).
    ///
    /// ```python
    /// for row in client.query_stream("MATCH (n:Person) RETURN n.name AS name"):
    ///     print(row["name"])
    /// ```
    ///
    /// Remote mode streams with backpressure over `application/x-ndjson`; a
    /// write is refused before it runs. Embedded mode has no connection to
    /// stream over and iterates the read query's result.
    #[pyo3(signature = (cypher, graph="default", cancel=None))]
    fn query_stream(
        &self,
        py: Python<'_>,
        cypher: &str,
        graph: &str,
        cancel: Option<CancelToken>,
    ) -> PyResult<QueryStream> {
        match &*self.inner {
            ClientInner::Remote(c) => {
                let stream = wait(py, cancel.as_ref(), c.query_stream(graph, cypher))?
                    .map_err(|e| sdk_err(e))?;
                Ok(QueryStream {
                    columns: stream.columns().to_vec(),
                    inner: Some(StreamSource::Remote(stream)),
                    cancel,
                })
            }
            ClientInner::Embedded(c) => {
                let result = wait(py, cancel.as_ref(), c.query_readonly(graph, cypher))?
                    .map_err(|e| sdk_err(e))?;
                Ok(QueryStream {
                    columns: result.columns,
                    inner: Some(StreamSource::Buffered(result.records.into_iter())),
                    cancel,
                })
            }
        }
    }

    /// Run a read query and return its result as a `pyarrow.Table` (ML-01,
    /// #2267), with no file in between.
    ///
    /// ```python
    /// tbl = client.query_arrow("MATCH (p:Person) RETURN p.name AS name, p.age AS age")
    /// df = tbl.to_pandas()          # or polars.from_arrow(tbl)
    /// ```
    ///
    /// Columns are typed -- an integer property is `int64`, a float `double`,
    /// a list of strings `list<string>` -- by the engine's own export encoder,
    /// the one behind `POST /api/query/export`. Embedded mode runs that encoder
    /// in this process, so there is no server and no HTTP; remote mode reads
    /// the endpoint. Both give the same table.
    ///
    /// pyarrow is not a dependency of this SDK: it is imported when this is
    /// called, and `ImportError` names the package if it is missing. Reads
    /// only, as the endpoint is: a write raises `RuntimeError` before it runs.
    #[pyo3(signature = (cypher, graph="default", cancel=None))]
    fn query_arrow(
        &self,
        py: Python<'_>,
        cypher: &str,
        graph: &str,
        cancel: Option<CancelToken>,
    ) -> PyResult<Py<PyAny>> {
        // Before the query, so a missing pyarrow does not cost a full read.
        let pa = py.import("pyarrow").map_err(|e| {
            PyImportError::new_err(format!(
                "query_arrow needs pyarrow: pip install pyarrow ({e})"
            ))
        })?;
        let ipc = py.import("pyarrow.ipc")?;
        let bytes = self.export_bytes(py, cypher, graph, ExportFormat::Arrow, cancel.as_ref())?;
        let buffer = pa.call_method1("BufferReader", (PyBytes::new(py, &bytes),))?;
        Ok(ipc
            .call_method1("open_stream", (buffer,))?
            .call_method0("read_all")?
            .unbind())
    }

    /// Run a read query and return its result as encoded bytes: an Arrow IPC
    /// stream (`format="arrow"`) or a Parquet file (`format="parquet"`).
    ///
    /// For writing a `.parquet` or `.arrows` file, or handing the bytes to a
    /// reader of its own, without pyarrow installed. `query_arrow` is the same
    /// result decoded into a table.
    #[pyo3(signature = (cypher, graph="default", format="arrow", cancel=None))]
    fn export(
        &self,
        py: Python<'_>,
        cypher: &str,
        graph: &str,
        format: &str,
        cancel: Option<CancelToken>,
    ) -> PyResult<Py<PyBytes>> {
        let format = ExportFormat::parse(format).ok_or_else(|| {
            let choices: Vec<String> =
                ExportFormat::NAMES.iter().map(|n| format!("'{n}'")).collect();
            PyValueError::new_err(format!(
                "unknown export format '{format}'; use {}",
                choices.join(" or ")
            ))
        })?;
        let bytes = self.export_bytes(py, cypher, graph, format, cancel.as_ref())?;
        Ok(PyBytes::new(py, &bytes).unbind())
    }

    /// Translate a natural-language question into Cypher.
    ///
    /// Returns the generated query; it does not run it. Pass the result to
    /// `query_readonly` for results. A generated query that writes is
    /// refused, and that refusal, like an unconfigured provider, raises
    /// `RuntimeError`.
    ///
    /// Embedded mode translates in-process (#2092): the model is shown this
    /// graph's schema, and the provider comes from `NLQ_PROVIDER`,
    /// `NLQ_MODEL`, the provider's own key variable (`OPENAI_API_KEY`,
    /// `GEMINI_API_KEY`) and `NLQ_API_BASE_URL`. `provider`, `model`,
    /// `api_key` and `api_base_url` take the place of those for this call.
    ///
    /// Remote mode asks the server (`POST /api/nlq`), which chooses its own
    /// provider, so passing any of the four to a remote client raises
    /// `ValueError` rather than being ignored.
    #[pyo3(signature = (question, provider=None, model=None, api_key=None, api_base_url=None, cancel=None))]
    #[allow(clippy::too_many_arguments)]
    fn nlq(
        &self,
        py: Python<'_>,
        question: &str,
        provider: Option<String>,
        model: Option<String>,
        api_key: Option<String>,
        api_base_url: Option<String>,
        cancel: Option<CancelToken>,
    ) -> PyResult<String> {
        let settings = NlqSettings { provider, model, api_key, api_base_url };
        let result = match &*self.inner {
            ClientInner::Remote(c) => {
                let given: Vec<&str> = [
                    ("provider", settings.provider.is_some()),
                    ("model", settings.model.is_some()),
                    ("api_key", settings.api_key.is_some()),
                    ("api_base_url", settings.api_base_url.is_some()),
                ]
                .into_iter()
                .filter_map(|(name, set)| set.then_some(name))
                .collect();
                if !given.is_empty() {
                    return Err(PyValueError::new_err(format!(
                        "nlq settings only apply in embedded mode (got: {}). A server \
                         chooses its own NLQ provider (NLQ_PROVIDER on the server, or the \
                         tenant's nlq_config).",
                        given.join(", ")
                    )));
                }
                wait(py, cancel.as_ref(), c.nlq(question))?
            }
            ClientInner::Embedded(c) => {
                wait(py, cancel.as_ref(), c.nlq_with(question, &settings))?
            }
        };
        result.map_err(|e| sdk_err(e))
    }

    /// Get server status
    fn status(&self, py: Python<'_>) -> PyResult<ServerStatus> {
        let result = match &*self.inner {
            ClientInner::Embedded(c) => wait(py, None, c.status())?,
            ClientInner::Remote(c) => wait(py, None, c.status())?,
        };
        match result {
            Ok(s) => Ok(ServerStatus {
                status: s.status,
                version: s.version,
                nodes: s.storage.nodes,
                edges: s.storage.edges,
            }),
            Err(e) => Err(sdk_err(e)),
        }
    }

    /// Ping the server
    fn ping(&self, py: Python<'_>) -> PyResult<String> {
        let result = match &*self.inner {
            ClientInner::Embedded(c) => wait(py, None, c.ping())?,
            ClientInner::Remote(c) => wait(py, None, c.ping())?,
        };
        result.map_err(|e| sdk_err(e))
    }

    /// Delete a graph
    #[pyo3(signature = (graph="default"))]
    fn delete_graph(&self, py: Python<'_>, graph: &str) -> PyResult<()> {
        let result = match &*self.inner {
            ClientInner::Embedded(c) => wait(py, None, c.delete_graph(graph))?,
            ClientInner::Remote(c) => wait(py, None, c.delete_graph(graph))?,
        };
        result.map_err(|e| sdk_err(e))
    }

    /// List graphs
    fn list_graphs(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let result = py.detach(|| {
            let rt = get_runtime();
            match &*self.inner {
                ClientInner::Embedded(c) => rt.block_on(c.list_graphs()),
                ClientInner::Remote(c) => rt.block_on(c.list_graphs()),
            }
        });
        result.map_err(|e| sdk_err(e))
    }

    // ========================================================================
    // Snapshots (embedded mode only, #2092)
    // ========================================================================

    /// An embedded client holding the `.sgsnap` snapshot at `path`, ready to
    /// query: `SamyamaClient.embedded()` followed by `import_snapshot(path)`.
    ///
    /// ```python
    /// client = SamyamaClient.open_snapshot("pubmed.sgsnap")
    /// client.query_readonly("MATCH (a:Article) RETURN count(a)")
    /// ```
    ///
    /// No server and no network socket: the graph is in this process.
    /// `dedup_keys` and `allow_conflicts` are as for `import_snapshot`.
    #[staticmethod]
    #[pyo3(signature = (path, dedup_keys=None, allow_conflicts=false))]
    fn open_snapshot(
        py: Python<'_>,
        path: &str,
        dedup_keys: Option<Vec<String>>,
        allow_conflicts: bool,
    ) -> PyResult<Self> {
        let client = EmbeddedClient::new();
        Self::import_into(py, &client, path, dedup_keys, allow_conflicts)?;
        Ok(SamyamaClient {
            inner: Arc::new(ClientInner::Embedded(client)),
        })
    }

    /// Import the `.sgsnap` snapshot at `path` into this client's graph, and
    /// return what happened as a dict.
    ///
    /// The snapshot is **added** to what the graph already holds. With
    /// `dedup_keys` (node properties such as `["drugbank_id"]`), an incoming
    /// node that shares a key value with a node already there is merged into
    /// it instead of added; `allow_conflicts=True` lets a merge go ahead when
    /// another of the keys differs.
    ///
    /// The dict has the keys of the server's `POST /api/snapshot/import`
    /// response -- `nodes_imported`, `edges_imported`, `nodes_merged`,
    /// `merge_groups`, `merges_by_key`, `dedup_keys_unused`, `labels`,
    /// `edge_types`, `indexes_restored` and the rest -- plus `duration_ms`.
    /// A file that is missing or is not a snapshot raises `RuntimeError`, and
    /// leaves the graph as it was.
    #[pyo3(signature = (path, graph="default", dedup_keys=None, allow_conflicts=false))]
    fn import_snapshot(
        &self,
        py: Python<'_>,
        path: &str,
        graph: &str,
        dedup_keys: Option<Vec<String>>,
        allow_conflicts: bool,
    ) -> PyResult<Py<PyAny>> {
        require_default_graph("import_snapshot", graph)?;
        let client = self.embedded_for_snapshot("import_snapshot")?;
        Self::import_into(py, client, path, dedup_keys, allow_conflicts)
    }

    /// Write this client's graph to a `.sgsnap` snapshot at `path`, and return
    /// what was written as a dict: `nodes_exported`, `edges_exported`,
    /// `bytes_written`, `labels`, `edge_types`, `duration_ms`, and `dropped`
    /// -- what the format does not carry, one `{what, count, detail}` per
    /// kind, empty when nothing was lost. An existing file at `path` is
    /// replaced.
    ///
    /// Agent memory -- Smriti's nodes, LangGraph checkpoints -- is left out
    /// unless `include_agent_memory=True` (#2242, #2134), and counted in
    /// `dropped` when it is.
    #[pyo3(signature = (path, graph="default", include_agent_memory=false))]
    fn export_snapshot(
        &self,
        py: Python<'_>,
        path: &str,
        graph: &str,
        include_agent_memory: bool,
    ) -> PyResult<Py<PyAny>> {
        require_default_graph("export_snapshot", graph)?;
        let client = self.embedded_for_snapshot("export_snapshot")?;
        let path = std::path::PathBuf::from(path);
        let started = std::time::Instant::now();
        let stats = py
            .detach(|| {
                get_runtime()
                    .block_on(client.export_snapshot_with_memory("default", &path, include_agent_memory))
                    .map_err(|e| e.to_string())
            })
            .map_err(|e| {
                PyRuntimeError::new_err(format!("export_snapshot({}): {e}", path.display()))
            })?;
        let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
        let report = serde_json::json!({
            "nodes_exported": stats.node_count,
            "edges_exported": stats.edge_count,
            "bytes_written": stats.bytes_written,
            "labels": stats.labels,
            "edge_types": stats.edge_types,
            "dropped": stats.dropped.iter()
                .map(|d| serde_json::json!({"what": d.what, "count": d.count, "detail": d.detail}))
                .collect::<Vec<_>>(),
            "duration_ms": duration_ms,
        });
        json_to_py(py, &report)
    }

    // ========================================================================
    // Algorithm methods (embedded mode only)
    // ========================================================================

    /// Run PageRank on the graph.
    /// Returns dict mapping node_id -> score.
    #[pyo3(signature = (label=None, edge_type=None, damping=0.85, iterations=20, tolerance=1e-6))]
    fn page_rank(
        &self,
        py: Python<'_>,
        label: Option<&str>,
        edge_type: Option<&str>,
        damping: f64,
        iterations: usize,
        tolerance: f64,
    ) -> PyResult<Py<PyAny>> {
        let client = self.require_embedded()?;
        let rt = get_runtime();
        let config = PageRankConfig {
            damping_factor: damping,
            iterations,
            tolerance,
            ..Default::default()
        };
        let scores: HashMap<u64, f64> = py.detach(|| rt.block_on(client.page_rank(config, label, edge_type)));
        let dict = PyDict::new(py);
        for (k, v) in &scores {
            dict.set_item(k, v)?;
        }
        dict.into_py_any(py)
    }

    /// Detect weakly connected components.
    /// Returns dict with 'components' (dict of component_id -> list of node IDs) and 'component_count'.
    #[pyo3(signature = (label=None, edge_type=None))]
    fn wcc(&self, py: Python<'_>, label: Option<&str>, edge_type: Option<&str>) -> PyResult<Py<PyAny>> {
        let client = self.require_embedded()?;
        let rt = get_runtime();
        let result = py.detach(|| rt.block_on(client.weakly_connected_components(label, edge_type)));
        let dict = PyDict::new(py);
        let component_count = result.components.len();
        let components_dict = PyDict::new(py);
        for (k, v) in &result.components {
            components_dict.set_item(k, v.into_py_any(py)?)?;
        }
        dict.set_item("components", components_dict)?;
        dict.set_item("component_count", component_count)?;
        dict.into_py_any(py)
    }

    /// Detect strongly connected components.
    /// Returns dict with 'components' and 'component_count'.
    #[pyo3(signature = (label=None, edge_type=None))]
    fn scc(&self, py: Python<'_>, label: Option<&str>, edge_type: Option<&str>) -> PyResult<Py<PyAny>> {
        let client = self.require_embedded()?;
        let rt = get_runtime();
        let result = py.detach(|| rt.block_on(client.strongly_connected_components(label, edge_type)));
        let dict = PyDict::new(py);
        let component_count = result.components.len();
        let components_dict = PyDict::new(py);
        for (k, v) in &result.components {
            components_dict.set_item(k, v.into_py_any(py)?)?;
        }
        dict.set_item("components", components_dict)?;
        dict.set_item("component_count", component_count)?;
        dict.into_py_any(py)
    }

    /// Breadth-first search from source to target.
    /// Returns dict with 'path' (list of node IDs) and 'distance', or None if no path.
    #[pyo3(signature = (source, target, label=None, edge_type=None))]
    fn bfs(
        &self,
        py: Python<'_>,
        source: u64,
        target: u64,
        label: Option<&str>,
        edge_type: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let client = self.require_embedded()?;
        let rt = get_runtime();
        let result = py.detach(|| rt.block_on(client.bfs(source, target, label, edge_type)));
        match result {
            Some(path) => {
                let dict = PyDict::new(py);
                dict.set_item("path", path.path.into_py_any(py)?)?;
                dict.set_item("cost", path.cost)?;
                dict.into_py_any(py)
            }
            None => Ok(py.None()),
        }
    }

    /// Dijkstra's shortest path from source to target (weighted).
    /// Returns dict with 'path' and 'distance', or None if no path.
    #[pyo3(signature = (source, target, label=None, edge_type=None, weight_property=None))]
    fn dijkstra(
        &self,
        py: Python<'_>,
        source: u64,
        target: u64,
        label: Option<&str>,
        edge_type: Option<&str>,
        weight_property: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let client = self.require_embedded()?;
        let rt = get_runtime();
        let result = py.detach(|| rt.block_on(client.dijkstra(source, target, label, edge_type, weight_property)));
        match result {
            Ok(Some(path)) => {
                let dict = PyDict::new(py);
                dict.set_item("path", path.path.into_py_any(py)?)?;
                dict.set_item("cost", path.cost)?;
                dict.into_py_any(py)
            }
            Ok(None) => Ok(py.None()),
            // A refusal is not "no path". #1303 was exactly this conflation on
            // the Rust side: a graph holding a cheap negative-weight route was
            // reported as having no route at all, and the caller could not
            // tell. Mapping Err to None here would reintroduce that bug for
            // every Python caller, and silently.
            Err(e) => Err(PyRuntimeError::new_err(e.to_string())),
        }
    }

    /// Run PCA on node numeric properties.
    /// Returns dict with 'components', 'explained_variance', 'explained_variance_ratio',
    /// 'mean', 'std_dev', 'n_samples', 'n_features'.
    #[pyo3(signature = (properties, label=None, n_components=2))]
    fn pca(
        &self,
        py: Python<'_>,
        properties: Vec<String>,
        label: Option<&str>,
        n_components: usize,
    ) -> PyResult<Py<PyAny>> {
        let client = self.require_embedded()?;
        let rt = get_runtime();
        let config = PcaConfig {
            n_components,
            ..PcaConfig::default()
        };
        let props_refs: Vec<&str> = properties.iter().map(|s| s.as_str()).collect();
        let result = py.detach(|| rt.block_on(client.pca(label, &props_refs, config)));
        let dict = PyDict::new(py);
        // Convert components (Vec<Vec<f64>>) to list of lists
        let components: Vec<Vec<f64>> = result.components;
        dict.set_item("components", components.into_py_any(py)?)?;
        dict.set_item("explained_variance", result.explained_variance.into_py_any(py)?)?;
        dict.set_item("explained_variance_ratio", result.explained_variance_ratio.into_py_any(py)?)?;
        dict.set_item("mean", result.mean.into_py_any(py)?)?;
        dict.set_item("std_dev", result.std_dev.into_py_any(py)?)?;
        dict.set_item("n_samples", result.n_samples)?;
        dict.set_item("n_features", result.n_features)?;
        dict.into_py_any(py)
    }

    /// Count triangles in the graph.
    #[pyo3(signature = (label=None, edge_type=None))]
    fn triangle_count(
        &self,
        py: Python<'_>,
        label: Option<&str>,
        edge_type: Option<&str>,
    ) -> PyResult<usize> {
        let client = self.require_embedded()?;
        let rt = get_runtime();
        Ok(py.detach(|| rt.block_on(client.count_triangles(label, edge_type))))
    }

    /// Run the graph-native cascading disruption & queue-spillback simulator (`#2648`)
    /// in both embedded and remote HTTP modes.
    #[pyo3(signature = (disruptions_cypher, config_cypher="{}", graph="default", write_mode=false))]
    fn simulate_cascade(
        &self,
        py: Python<'_>,
        disruptions_cypher: &str,
        config_cypher: &str,
        graph: &str,
        write_mode: bool,
    ) -> PyResult<QueryResult> {
        let res = match &*self.inner {
            ClientInner::Embedded(c) => wait(
                py,
                None,
                c.simulate_cascade(graph, disruptions_cypher, config_cypher, write_mode),
            )?,
            ClientInner::Remote(c) => wait(
                py,
                None,
                c.simulate_cascade(graph, disruptions_cypher, config_cypher, write_mode),
            )?,
        }
        .map_err(sdk_err)?;
        convert_query_result(res)
    }

    // ========================================================================
    // Vector methods (embedded mode only)
    // ========================================================================

    /// Create a vector index for a label/property.
    /// metric: "cosine", "l2", or "dot"
    #[pyo3(signature = (label, property, dimensions, metric="cosine"))]
    fn create_vector_index(
        &self,
        py: Python<'_>,
        label: &str,
        property: &str,
        dimensions: usize,
        metric: &str,
    ) -> PyResult<()> {
        let client = self.require_embedded()?;
        let rt = get_runtime();
        let dist = match metric {
            "l2" => DistanceMetric::L2,
            "dot" | "inner_product" => DistanceMetric::InnerProduct,
            _ => DistanceMetric::Cosine,
        };
        py.detach(|| rt.block_on(client.create_vector_index(label, property, dimensions, dist)))
            .map_err(|e| sdk_err(e))
    }

    /// Add a vector for a node in a vector index.
    fn add_vector(
        &self,
        py: Python<'_>,
        label: &str,
        property: &str,
        node_id: u64,
        vector: Vec<f32>,
    ) -> PyResult<()> {
        let client = self.require_embedded()?;
        let rt = get_runtime();
        py.detach(|| rt.block_on(client.add_vector(label, property, NodeId(node_id), &vector)))
            .map_err(|e| sdk_err(e))
    }

    /// Search for k nearest neighbors. Returns list of (node_id, distance) tuples.
    #[pyo3(signature = (label, property, query_vector, k=10))]
    fn vector_search(
        &self,
        py: Python<'_>,
        label: &str,
        property: &str,
        query_vector: Vec<f32>,
        k: usize,
    ) -> PyResult<Vec<(u64, f32)>> {
        let client = self.require_embedded()?;
        let rt = get_runtime();
        let results = py.detach(|| rt.block_on(client.vector_search(label, property, &query_vector, k)))
            .map_err(|e| sdk_err(e))?;
        Ok(results.into_iter().map(|(nid, dist)| (nid.0, dist)).collect())
    }

    /// Ingest batch scalar telemetry ticks and 1D barycentric kinematic updates
    /// (`NDS-03b`, #2646). Works in both embedded and remote HTTP modes.
    #[pyo3(signature = (signals=None, kinematics=None, graph="default"))]
    fn ingest_signals(
        &self,
        py: Python<'_>,
        signals: Option<&Bound<'_, PyAny>>,
        kinematics: Option<&Bound<'_, PyAny>>,
        graph: &str,
    ) -> PyResult<Py<PyAny>> {
        let json_mod = py.import("json")?;
        let sig_vec: Vec<samyama_sdk::SignalTickInput> = match signals {
            None => Vec::new(),
            Some(obj) => {
                let dumped: String = json_mod.call_method1("dumps", (obj,))?.extract()?;
                serde_json::from_str(&dumped)
                    .map_err(|e| PyValueError::new_err(format!("invalid signals list: {e}")))?
            }
        };
        let kin_vec: Vec<samyama_sdk::KinematicTickInput> = match kinematics {
            None => Vec::new(),
            Some(obj) => {
                let dumped: String = json_mod.call_method1("dumps", (obj,))?.extract()?;
                serde_json::from_str(&dumped)
                    .map_err(|e| PyValueError::new_err(format!("invalid kinematics list: {e}")))?
            }
        };
        let report = match &*self.inner {
            ClientInner::Embedded(c) => wait(py, None, c.ingest_signals(graph, &sig_vec, &kin_vec))?,
            ClientInner::Remote(c) => wait(py, None, c.ingest_signals(graph, &sig_vec, &kin_vec))?,
        }
        .map_err(sdk_err)?;
        let raw = serde_json::to_string(&report)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        Ok(json_mod.call_method1("loads", (raw,))?.unbind())
    }

    /// Poll a coalesced dirty-entity telemetry and kinematic delta frame since
    /// `since_seq` (`VIS-14`, #2646). Works in both embedded and remote HTTP modes.
    #[pyo3(signature = (since_seq=0, graph="default"))]
    fn signal_delta(
        &self,
        py: Python<'_>,
        since_seq: u64,
        graph: &str,
    ) -> PyResult<Py<PyAny>> {
        let frame = match &*self.inner {
            ClientInner::Embedded(c) => wait(py, None, c.signal_delta(graph, since_seq))?,
            ClientInner::Remote(c) => wait(py, None, c.signal_delta(graph, since_seq))?,
        }
        .map_err(sdk_err)?;
        let json_mod = py.import("json")?;
        let raw = serde_json::to_string(&frame)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        Ok(json_mod.call_method1("loads", (raw,))?.unbind())
    }

    /// Pin the graph's current version and return it (#2093). Every change
    /// after it can be listed with `diff_since` and undone with `rollback_to`.
    /// Release it with `release_checkpoint` when done: while it is pinned the
    /// history after it is kept. Checkpoints are not durable. Embedded only.
    fn checkpoint(&self, py: Python<'_>) -> PyResult<u64> {
        let client = embedded_for_checkpoint(&self.inner, "checkpoint")?;
        wait(py, None, client.checkpoint())?.map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    /// Release a checkpoint, keeping every change since. Returns whether it
    /// was pinned.
    fn release_checkpoint(&self, py: Python<'_>, version: u64) -> PyResult<bool> {
        let client = embedded_for_checkpoint(&self.inner, "release_checkpoint")?;
        wait(py, None, client.release_checkpoint(version))
    }

    /// What changed since checkpoint `version`, as a dict: `nodes_added`,
    /// `nodes_deleted`, `edges_added`, `edges_deleted` (ids),
    /// `property_changes` (`{kind, id, key, old, new}`, `None` for an absent
    /// key), `label_changes` (`{node, label, added}`), `from_version` and
    /// `to_version`. A checkpoint not pinned raises `ValueError`.
    fn diff_since(&self, py: Python<'_>, version: u64) -> PyResult<Py<PyAny>> {
        let client = embedded_for_checkpoint(&self.inner, "diff_since")?;
        diff_since_py(py, client, version)
    }

    /// Put the graph back as it was at checkpoint `version` and release it.
    /// Returns what was done as a dict. Raises `RollbackConflict`, changing
    /// nothing, if another writer committed changes to the same entities.
    fn rollback_to(&self, py: Python<'_>, version: u64) -> PyResult<Py<PyAny>> {
        let client = embedded_for_checkpoint(&self.inner, "rollback_to")?;
        rollback_to_py(py, client, version)
    }

    /// Take a checkpoint for a `with` block, which rolls back on leaving it
    /// unless `commit()` was called (#2093).
    fn branch(&self, py: Python<'_>) -> PyResult<Branch> {
        let version = self.checkpoint(py)?;
        Ok(Branch { inner: self.inner.clone(), version, open: true })
    }

    fn __repr__(&self) -> String {
        match &*self.inner {
            ClientInner::Embedded(_) => "SamyamaClient(mode='embedded')".to_string(),
            ClientInner::Remote(_) => "SamyamaClient(mode='remote')".to_string(),
        }
    }
}

/// `samyama mcp` with the arguments after `mcp`, on this process's stdin and
/// stdout, until stdin ends. Returns the exit status. For `samyama_cli`
/// (#2523); the native binary runs the same function.
#[pyfunction]
fn _mcp_serve_stdio(py: Python<'_>, args: Vec<String>) -> i32 {
    py.detach(|| {
        samyama_engine::mcp::launch::main(
            &args,
            std::io::stdin().lock(),
            std::io::stdout().lock(),
            &mut std::io::stderr(),
        )
    })
}

/// Python module for the Samyama Graph Database
#[pymodule]
fn samyama(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SamyamaClient>()?;
    m.add_class::<QueryResult>()?;
    m.add_class::<ServerStatus>()?;
    m.add_class::<QueryStream>()?;
    m.add_class::<CancelToken>()?;
    m.add_class::<env::PyEnv>()?;
    m.add("RequestCancelled", m.py().get_type::<RequestCancelled>())?;
    m.add(
        "RequestTimeoutError",
        m.py().get_type::<RequestTimeoutError>(),
    )?;
    m.add_class::<Branch>()?;
    m.add_function(wrap_pyfunction!(_mcp_serve_stdio, m)?)?;
    m.add("RollbackConflict", m.py().get_type::<RollbackConflict>())?;
    Ok(())
}

//! HTTP handlers for the Visualizer API

use crate::graph::PropertyValue;
use crate::http::server::{AppState, AuditEnabled, AuditedChange, Subject};
use crate::query::Value;
use axum::http::StatusCode;
use axum::{
    extract::{Extension, Json, Multipart, Path, Query, State},
    response::IntoResponse,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Request for executing a Cypher query
#[derive(Deserialize)]
pub struct QueryRequest {
    pub query: String,
    /// Attribute this write to the calling agent. Agent-attributed writes are
    /// accepted only with the audit log enabled; the engine records their
    /// affected entities and before/after values in the same transaction.
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default = "default_graph")]
    pub graph: String,
    /// Which language's defaults to read this statement under (#1642, #1644).
    ///
    /// `"cypher"` (the default, and what every existing caller gets) keeps the
    /// openCypher readings: an unprefixed variable-length pattern is a TRAIL and a
    /// bare `*` is `{1,}`. `"gql"` selects the ISO/IEC 39075 readings -- WALK and
    /// `{0,}`. Per query rather than per server, because a deployment serves both
    /// kinds of client, and changing either default globally would change the answer
    /// to every query a Cypher user already has.
    #[serde(default)]
    pub dialect: Option<String>,
    /// Per-query override of the result cache (#1153).
    ///
    /// `None` uses the server default, which is off unless
    /// `SAMYAMA_RESULT_CACHE=1`. `Some(false)` is the bypass the issue requires
    /// to be query-level rather than config-only: a caller measuring latency
    /// must be able to opt out of a warm cache without restarting the server.
    #[serde(default)]
    pub cache: Option<bool>,
    /// Run the statement inside this open transaction (`POST /api/tx/begin`)
    /// instead of on its own (#1200 step 6b).
    #[serde(default)]
    pub tx: Option<String>,
    /// Values for the `$name` parameters the query references (#1463).
    ///
    /// The field used to not exist: a `params` object was accepted by the JSON
    /// body, dropped, and the query then failed with `Unresolved parameter` —
    /// so the only way to pass a runtime value was to build the query text
    /// around it. The values here are **bound**, never interpolated; see
    /// [`crate::query::bind`] for the JSON type mapping.
    #[serde(default)]
    pub params: HashMap<String, serde_json::Value>,
    /// Refuse the statement if it writes (#1628).
    ///
    /// What the SDKs' `query_readonly` / `queryReadonly` set. They used to post
    /// to this route with nothing that said so, and a `DETACH DELETE` handed to
    /// the "read-only" call ran. The parser decides, as it does for
    /// `GRAPH.RO_QUERY` and `/api/nlq`; a refused statement is answered 403
    /// before anything runs.
    #[serde(default)]
    pub read_only: bool,
    /// Return `snapshot_hash`, the content hash of the graph the statement saw
    /// (TRUST-06, #1706). Opt-in: the hash is one pass over the graph the first
    /// time after a write, so it is computed only for a caller that asks.
    #[serde(default)]
    pub include_snapshot_hash: bool,
    /// `CYPHER plan=N` as a body field (LANG-06, #2252): run the N-th
    /// candidate plan of each MATCH. Exactly as if the query began with
    /// `CYPHER plan=N`, so a plan the query does not have is refused, never
    /// run as plan 1.
    ///
    /// The field used to be absent, and serde dropped it: a `plan` key came
    /// back 200 with the default plan, which reads exactly like a forced plan
    /// that happened to equal it.
    #[serde(default)]
    pub plan: Option<usize>,
    /// `CYPHER planner=…` as a body field: `cost` or `legacy` (#2252).
    #[serde(default)]
    pub planner: Option<String>,
    /// `CYPHER runtime=…` as a body field: `volcano`, the one runtime (#2252).
    #[serde(default)]
    pub runtime: Option<String>,
}

/// Fold the body's `plan`, `planner` and `runtime` fields into the query
/// text as a `CYPHER` prefix (#2252), so they are checked by the same code
/// as the prefix and cannot mean anything it does not.
///
/// A value is spliced into the statement, so it must be the shape an option
/// value is (letters, digits, `_`, `-`, `.`); anything else is refused here
/// rather than parsed as Cypher.
fn apply_plan_fields(payload: &mut QueryRequest) -> Result<(), String> {
    let mut opts = Vec::new();
    for (key, value) in [("planner", &payload.planner), ("runtime", &payload.runtime)] {
        if let Some(v) = value {
            let shaped = !v.is_empty()
                && v.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'));
            if !shaped {
                return Err(format!(
                    "`{key}` must be a bare word such as \"cost\"; got {v:?}"
                ));
            }
            opts.push(format!("{key}={v}"));
        }
    }
    if let Some(n) = payload.plan {
        opts.push(format!("plan={n}"));
    }
    if !opts.is_empty() {
        payload.query = format!("CYPHER {} {}", opts.join(" "), payload.query);
    }
    Ok(())
}

/// The request's parameters as bound values, or the 400 the caller gets.
///
/// Two refusals, both before the query runs: a value that cannot be
/// represented exactly, and a key the query never mentions.
pub(crate) fn bound_params(payload: &QueryRequest) -> Result<crate::query::BoundParams, String> {
    let bound = crate::query::bind::properties_from_json(&payload.params)?;
    crate::query::bind::reject_unused(&payload.query, &bound)?;
    Ok(bound)
}

/// Whether the result cache is on for a request that did not say.
///
/// Off unless asked for. A benchmark that forgets to set the field measures
/// the engine, not the cache -- the failure mode is silent and would be
/// reported as a speedup.
fn result_cache_default() -> bool {
    std::env::var("SAMYAMA_RESULT_CACHE")
        .map(|v| v == "1" || v == "true")
        .unwrap_or(false)
}

fn default_graph() -> String {
    "default".to_string()
}

/// Refuse a `graph` argument this build cannot honour, or `None` to proceed.
///
/// This build serves one graph. Three handlers already refused a foreign name
/// with their own copy of the message; `/api/vector-search` had no check at all
/// and served the default graph's contents for any value, including a tenant id
/// that does not exist (#1476). A tenant that *does* exist read another
/// tenant's data.
///
/// One implementation so the four cannot drift, and so the next handler that
/// takes a `graph` has something to call. The refusal names both graphs: an
/// operator who sees only "does not exist" cannot tell a typo from a build that
/// serves one graph.
pub(crate) fn reject_foreign_graph(graph: &str) -> Option<axum::response::Response> {
    if graph == default_graph() {
        return None;
    }
    Some(
        (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": format!(
                    "This build serves a single graph ('{}'); the requested graph '{}' does \
                     not exist and the argument cannot be honoured.",
                    default_graph(), graph
                ),
                "graph": graph,
            })),
        )
            .into_response(),
    )
}

/// Request for exporting a query result as Arrow or Parquet (#1097).
///
/// `deny_unknown_fields` because a field this struct did not declare was
/// dropped with HTTP 200: `seed` was, and the bytes came back identical to the
/// call without it, so a caller believed a sample was seeded when it was not
/// (ML-08, #1747).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportRequest {
    pub query: String,
    #[serde(default = "default_graph")]
    pub graph: String,
    /// `arrow` (IPC stream) or `parquet`. Defaults to `arrow`, which is the
    /// one that needs no intermediate file at either end.
    #[serde(default = "default_export_format")]
    pub format: String,
    /// Seeds `rand()` and `randomUUID()` for this statement, so the same query
    /// over the same graph with the same seed returns the same bytes.
    #[serde(default)]
    pub seed: Option<u64>,
    /// The graph this export must run against, as an earlier export's
    /// manifest reported it. When the graph's content hash differs, the export
    /// is refused with 409 instead of quietly building a different dataset.
    #[serde(default)]
    pub snapshot_hash: Option<String>,
}

/// The manifest an export carries (ML-08, #1747): what the bytes are, and
/// everything needed to rebuild them -- `(snapshot_hash, query, seed)` plus
/// the format and the engine whose random stream the seed drove.
#[derive(Serialize)]
pub struct DatasetManifest {
    pub snapshot_hash: String,
    pub query: String,
    pub seed: Option<u64>,
    pub format: String,
    pub graph: String,
    pub engine_version: String,
    pub rows: usize,
    pub content_hash: String,
}

/// JSON with every non-ASCII character escaped, so it can travel as an HTTP
/// header value: a query can hold any text, and a header holds ASCII.
fn ascii_json(value: &impl Serialize) -> String {
    let json = serde_json::to_string(value).unwrap_or_default();
    let mut out = String::with_capacity(json.len());
    for c in json.chars() {
        if c.is_ascii() {
            out.push(c);
        } else {
            let mut units = [0u16; 2];
            for u in c.encode_utf16(&mut units) {
                out.push_str(&format!("\\u{:04x}", u));
            }
        }
    }
    out
}

fn default_export_format() -> String {
    "arrow".to_string()
}

/// `POST /api/query/export` — a read query's result as Arrow IPC or Parquet.
///
/// Read-only on purpose. A write whose result is streamed to a column store is
/// a shape nobody asked for and one where a partially consumed stream leaves
/// the caller unable to say whether the write happened; `/api/query` remains
/// the way to write.
///
/// The column types are inferred from the values in the result — see
/// [`crate::export`] for the table and for why temporal values leave as
/// ISO-8601 text rather than as Arrow timestamps.
pub async fn export_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    body: Result<Json<ExportRequest>, axum::extract::rejection::JsonRejection>,
) -> impl IntoResponse {
    // 400 naming the field, rather than axum's bare 422: an unknown field is
    // now refused, and the caller who typed `sed` needs to be told which one.
    let payload = match body {
        Ok(Json(p)) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("invalid export request: {}", e.body_text()) })),
            )
                .into_response()
        }
    };
    // Export runs its statement, writes included, so it is checked the same
    // way as `/api/query`.
    if let Some(Extension(Subject(user))) = &subject {
        let is_write = state.engine.statement_is_write(&payload.query);
        if let Err(e) = user.authorize_statement(&payload.graph, is_write) {
            return (StatusCode::FORBIDDEN, Json(json!({ "error": e }))).into_response();
        }
    }
    if payload.graph != default_graph() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": format!(
                    "This build serves a single graph ('{}'); the requested graph '{}' does \
                     not exist and the argument cannot be honoured.",
                    default_graph(), payload.graph
                ),
            })),
        )
            .into_response();
    }

    let format = payload.format.to_lowercase();
    if format != "arrow" && format != "parquet" && format != "csv" {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": format!(
                    "unknown format '{}'; use 'arrow', 'parquet' or 'csv'", payload.format
                ),
            })),
        )
            .into_response();
    }

    // Nodes are resolved to the store's merged view *inside* the read guard, so
    // export renders their real properties without holding the lock through
    // Parquet encoding (#545).
    //
    // The content hash is taken under the same guard as the query, so it names
    // the graph the rows were read from and not one a write produced between.
    let (batch, snapshot_hash) = {
        let store_guard = crate::store_lock::read(&state.store).await;
        let snapshot_hash = crate::snapshot::content_hash::cached_content_hash(&store_guard);
        if let Some(pinned) = &payload.snapshot_hash {
            if *pinned != snapshot_hash {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "error": format!(
                            "the graph is not the one this export was pinned to: its content \
                             hash is {snapshot_hash}, not {pinned}. Load that snapshot to \
                             rebuild the dataset, or drop `snapshot_hash` to export from the \
                             graph as it is now."
                        ),
                        "snapshot_hash": snapshot_hash,
                    })),
                )
                    .into_response();
            }
        }
        let _seeded = payload.seed.map(crate::query::executor::operator::statement_rng::seed);
        let rag = crate::auth::rag_policy_of(subject.as_ref().map(|Extension(Subject(u))| u));
        let batch = crate::query::executor::rag_policy::with(rag, || state.engine.execute(&payload.query, &*store_guard))
            .map(|mut b| {
                crate::export::resolve_nodes(&mut b, &*store_guard);
                b
            });
        (batch, snapshot_hash)
    };
    let batch = match batch {
        Ok(b) => b,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    };

    // CSV carries a loss report, which the other two do not need: Parquet and
    // Arrow have a null and a list type, and CSV has neither. The counts go in
    // headers rather than the body because the body is the file the caller
    // asked for -- a report mixed into it would corrupt the data it describes.
    let mut csv_report: Option<crate::export::csv::CsvReport> = None;

    let (bytes, content_type, filename) = if format == "csv" {
        let (text, report) = crate::export::csv::to_csv(&batch);
        csv_report = Some(report);
        (text.into_bytes(), "text/csv; charset=utf-8", "result.csv")
    } else if format == "parquet" {
        match crate::export::to_parquet(&batch) {
            Ok(b) => (b, "application/vnd.apache.parquet", "result.parquet"),
            Err(e) => {
                return (
                    export_error_status(&e),
                    Json(json!({ "error": e.to_string() })),
                )
                    .into_response()
            }
        }
    } else {
        match crate::export::to_ipc(&batch) {
            Ok(b) => (b, "application/vnd.apache.arrow.stream", "result.arrows"),
            Err(e) => {
                return (
                    export_error_status(&e),
                    Json(json!({ "error": e.to_string() })),
                )
                    .into_response()
            }
        }
    };

    (
        StatusCode::OK,
        {
            let mut headers = axum::http::HeaderMap::new();
            if let Ok(ct) = content_type.parse() {
                headers.insert(axum::http::header::CONTENT_TYPE, ct);
            }
            if let Ok(v) = format!("attachment; filename=\"{filename}\"").parse() {
                headers.insert(axum::http::header::CONTENT_DISPOSITION, v);
            }
            // The dataset manifest (ML-08, #1747), in headers for the same
            // reason as the CSV report: the body is the file. The three
            // headers anyone needs most are also given on their own.
            let manifest = DatasetManifest {
                snapshot_hash: snapshot_hash.clone(),
                query: payload.query.clone(),
                seed: payload.seed,
                format: format.clone(),
                graph: payload.graph.clone(),
                engine_version: crate::VERSION.to_string(),
                rows: batch.records.len(),
                content_hash: crate::snapshot::content_hash::bytes_hash(&bytes),
            };
            for (name, value) in [
                ("x-samyama-dataset-manifest", ascii_json(&manifest)),
                ("x-samyama-snapshot-hash", manifest.snapshot_hash.clone()),
                ("x-samyama-content-hash", manifest.content_hash.clone()),
                (
                    "x-samyama-seed",
                    manifest.seed.map(|s| s.to_string()).unwrap_or_else(|| "none".to_string()),
                ),
            ] {
                if let Ok(v) = value.parse() {
                    headers.insert(axum::http::HeaderName::from_static(name), v);
                }
            }
            if let Some(r) = &csv_report {
                // Header values are ASCII-only; the report is counts and field
                // names from our own struct, so this parses, and a failure
                // drops the header rather than the file the caller asked for.
                if let Ok(v) = serde_json::to_string(r).unwrap_or_default().parse() {
                    headers.insert(
                        axum::http::HeaderName::from_static("x-samyama-export-report"),
                        v,
                    );
                }
            }
            headers
        },
        bytes,
    )
        .into_response()
}

/// Query parameters for `POST /api/import/parquet`.
#[derive(Deserialize)]
pub struct ParquetImportParams {
    /// The label every created node gets. Required: a Parquet file carries a
    /// schema, not a label, and inventing one from the filename would make the
    /// import depend on what the file was called.
    pub label: String,
    #[serde(default = "default_graph")]
    pub graph: String,
}

/// `POST /api/import/parquet?label=Doc` — one node per row, columns as
/// properties (#1098, the bulk-load half).
///
/// The node direction only. Edges need identity resolution — a `source` column
/// names *something*, and which property it names is a decision the file cannot
/// make — so guessing it here would produce an importer whose meaning depends
/// on which exporter wrote the file. That belongs in `LOAD PARQUET`, where the
/// mapping is written in the query.
pub async fn import_parquet_handler(
    State(state): State<AppState>,
    Query(params): Query<ParquetImportParams>,
    mut multipart: Multipart,
) -> impl IntoResponse {
    if params.graph != default_graph() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": format!(
                    "This build serves a single graph ('{}'); '{}' does not exist.",
                    default_graph(), params.graph
                ),
            })),
        )
            .into_response();
    }
    if params.label.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "label must not be empty" })),
        )
            .into_response();
    }

    let mut data: Option<Vec<u8>> = None;
    // Not `while let Ok(Some(..))`: that ended the loop on a read error, and an
    // upload past the body limit was answered "no `file` field" (#336).
    loop {
        let field = match multipart.next_field().await {
            Ok(Some(field)) => field,
            Ok(None) => break,
            Err(e) => return multipart_refusal("could not read the multipart request", e),
        };
        if field.name().unwrap_or("") == "file" {
            match field.bytes().await {
                Ok(b) => data = Some(b.to_vec()),
                Err(e) => return multipart_refusal("could not read the file", e),
            }
        }
    }
    let Some(data) = data else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "no `file` field in the multipart request" })),
        )
            .into_response();
    };

    let outcome = state
        .mutate(&params.graph, |store| {
            crate::export::import::parquet_to_nodes(store, &params.graph, &params.label, data)
        })
        .await;
    match outcome {
        Ok(stats) => (
            StatusCode::OK,
            Json(json!({ "status": "ok", "stats": stats })),
        )
            .into_response(),
        // A quota refusal is not a malformed request: the file is fine and the
        // graph is full. 429 is what the other three import paths answer with,
        // and a 400 here would send the caller looking at their file (#1495).
        Err(e @ crate::export::ExportError::QuotaExceeded(_)) => (
            axum::http::StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "error": e.to_string(), "stats": null })),
        )
            .into_response(),
        // A build without the `arrow` feature (the Edge build, #1623).
        Err(e @ crate::export::ExportError::NotInThisBuild(_)) => (
            StatusCode::NOT_IMPLEMENTED,
            Json(json!({ "error": e.to_string(), "stats": null })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

/// The status for an export that could not be produced: 501 when this build
/// has no code for the format (built without the `arrow` feature, #1623), 500
/// for a failure in the encoder itself.
fn export_error_status(e: &crate::export::ExportError) -> StatusCode {
    match e {
        crate::export::ExportError::NotInThisBuild(_) => StatusCode::NOT_IMPLEMENTED,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// Response containing both graph data and raw tabular data
#[derive(Serialize)]
pub struct QueryResponse {
    nodes: Vec<serde_json::Value>,
    edges: Vec<serde_json::Value>,
    columns: Vec<String>,
    records: Vec<Vec<serde_json::Value>>,
    /// The build that produced this result (TRUST-06).
    engine_version: &'static str,
    /// Whether these rows came from the result cache rather than being
    /// computed (#1153). A latency measured over a hit is not engine latency,
    /// so the envelope says which it was rather than leaving the caller to
    /// guess.
    cached: bool,
    /// Diagnostics the statement produced (#1149). Empty for almost every
    /// query; a notification reports that the engine made a semantic choice the
    /// query did not state and that the choice was observable in the rows.
    notifications: Vec<crate::query::executor::operator::notifications::Notification>,
    /// The MVCC version the read saw, so a result can be tied to the data that
    /// produced it. Named `_version` and not `_hash` deliberately: it
    /// identifies the snapshot, it is not a content hash of it, and calling it
    /// a hash would claim a property it does not have.
    snapshot_version: u64,
    /// Structural hash of the plan that produced these rows (TRUST-06), as 16
    /// hex digits. Taken from the plan that ran, not from a re-plan: the
    /// planner reads statistics that move with the data, so a re-plan could
    /// describe a different plan. Absent on paths that record none (UNION, a
    /// CALL subquery).
    #[serde(skip_serializing_if = "Option::is_none")]
    plan_hash: Option<String>,
    /// Content hash of the graph the statement saw, `sha256:<hex>` (TRUST-06,
    /// #1706), when the request set `include_snapshot_hash`. The same value
    /// `snapshot export` reports for the same data, and the same after a
    /// restart, because it is computed from the data, not from a counter.
    /// Taken while the statement's lock is still held, so it is the data this
    /// result was computed against.
    #[serde(skip_serializing_if = "Option::is_none")]
    snapshot_hash: Option<String>,
    /// What this statement cost (#2079, COST-06).
    stats: QueryStats,
}

/// What one statement cost, on every query response (#2079, COST-06).
///
/// Only what is measured for free: two clock readings around work the handler
/// does anyway, and counts it already holds. Rows examined and peak memory
/// are not here: either needs a counter in every operator on every query, and
/// `PROFILE` already reports rows per operator for a query worth looking at.
#[derive(Serialize, Debug, Clone, Copy, Default)]
pub struct QueryStats {
    /// Parsing, planning and running the statement, in milliseconds. A result
    /// served from the result cache reports the lookup, not the original run.
    pub elapsed_ms: f64,
    /// Waiting for the store's read or write lock before the statement could
    /// start. Contention shows here and not in `elapsed_ms`. `0` inside a
    /// transaction, which already holds the lock.
    pub lock_wait_ms: f64,
    /// Rows in the result.
    pub rows: usize,
    /// Whether the statement was run as a write.
    pub is_write: bool,
}

pub(crate) fn ms(d: std::time::Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

/// Handler for Cypher queries
/// Merge row-storage and columnar properties for every node in `batch`.
///
/// A snapshot import populates only the columnar store, so serializing `node.properties`
/// directly reported imported nodes as having no properties -- `"properties": {}` -- even
/// while `n.name` returned a value (#333). Resolving only the nodes in one result keeps
/// late materialization intact; materializing on every scan would not.
///
/// Synchronous, and called while the store guard is already held: a `RecordBatch` is not
/// `Send`, so awaiting anything after the query has run would make the handler's future
/// non-`Send`.
pub(crate) fn merged_node_properties(
    records: &[crate::query::Record],
    store: &crate::graph::GraphStore,
) -> HashMap<u64, HashMap<String, PropertyValue>> {
    records
        .iter()
        .flat_map(|r| r.values())
        .filter_map(|v| match v {
            Value::Node(id, _) => Some(*id),
            Value::NodeRef(id) => Some(*id),
            _ => None,
        })
        .map(|id| (id.as_u64(), store.node_properties_full(id)))
        .collect()
}

/// The 403 a `read_only` request gets for a statement that writes (#1628),
/// or `None` when it may run.
///
/// A statement that does not parse is let through: it fails with its parse
/// error on the read path, which cannot write.
pub(crate) fn read_only_refusal(state: &AppState, payload: &QueryRequest) -> Option<axum::response::Response> {
    if !payload.read_only
        || !state
            .engine
            .statement_is_write(&payload.query)
            .unwrap_or(false)
    {
        return None;
    }
    Some(
        (
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": "this request is read-only (`read_only: true`) and the statement \
                          writes; it was not run. Send it without `read_only` to write.",
                "code": crate::query::error_code::WRITE_IN_READ,
            })),
        )
            .into_response(),
    )
}

pub async fn query_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    audit_enabled: Option<Extension<AuditEnabled>>,
    headers: axum::http::HeaderMap,
    Json(mut payload): Json<QueryRequest>,
) -> axum::response::Response {
    // The graph is in the body, which the request layer never reads; name it
    // on the request's span here so every event below carries it (#2076).
    tracing::Span::current().record("tenant", crate::logging::loggable_name(&payload.graph));
    // Before anything reads the statement: authorization, the read-only check
    // and the audit hash all see the query that runs (#2252).
    if let Err(e) = apply_plan_fields(&mut payload) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e, "code": crate::query::error_code::BAD_ARGUMENT })),
        )
            .into_response();
    }
    if let Some(agent_id) = payload.agent_id.as_deref() {
        if !valid_agent_id(agent_id) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "agent_id must be 1-128 ASCII letters, digits, or -_.:/" })),
            )
                .into_response();
        }
        if audit_enabled.is_none() {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "agent-attributed writes require --audit-log" })),
            )
                .into_response();
        }
        if !state.engine.statement_is_write(&payload.query).unwrap_or(false) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "agent_id is valid only for a write statement" })),
            )
                .into_response();
        }
        if is_schema_ddl(&payload.query) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "agent schema DDL must use the schema proposal workflow" })),
            )
                .into_response();
        }
        if payload.graph != default_graph() {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "agent-attributed writes currently require the default graph" })),
            )
                .into_response();
        }
        if payload.tx.is_some() || accepts_ndjson(&headers) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "agent-attributed writes cannot use an open transaction or streaming response" })),
            )
                .into_response();
        }
    }
    // What the audit layer cannot see from outside: it never reads the body,
    // so the statement's kind, graph and hash travel back on the response
    // (#2081). A statement that does not parse counts as a write, as on RESP.
    let audit = crate::http::server::AuditedQuery {
        tenant: payload.graph.clone(),
        is_write: state.engine.statement_is_write(&payload.query).unwrap_or(true),
        query_hash: crate::http::server::query_hash(&payload.query),
    };
    let audit_log = audit_enabled.map(|Extension(enabled)| enabled.0);
    let mut res = run_query(State(state), subject, headers, Json(payload), audit_log)
        .await
        .into_response();
    res.extensions_mut().insert(audit);
    res
}

async fn run_query(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<QueryRequest>,
    audit_log: Option<std::sync::Arc<crate::http::server::AuditLog>>,
) -> impl IntoResponse {
    // A capability grant's caveats (#2216), before anything else looks at the
    // statement: a subgraph is a graph name like any other to a grant, and a
    // refused statement must not reach the subgraph path either. Checking also
    // charges the grant's budgets, so this runs once per request.
    if let Some(Extension(Subject(user))) = &subject {
        if let Err(e) = user.authorize_grant_query(&payload.graph, &payload.query) {
            return (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": e }))).into_response();
        }
    }

    // A named subgraph of the tenant graph is addressed by `graph` (#337).
    if payload.graph != default_graph() {
        let scope = crate::store_lock::read(&state.store).await.subgraph(&payload.graph);
        if let Some(scope) = scope {
            return crate::http::subgraphs::query_subgraph(&state, subject, &headers, &payload, &scope).await;
        }
    }

    // Tenant binding and the statement's role (#1328). The route itself was
    // let through at Read by `require_credential`.
    if let Some(Extension(Subject(user))) = &subject {
        let is_write = state.engine.statement_is_write(&payload.query);
        if let Err(e) = user.authorize_statement(&payload.graph, is_write) {
            return (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": e }))).into_response();
        }
    }
    // The caller's GraphRAG retrieval rules (#2233), applied around every
    // execution below, on the thread that runs it.
    let rag = crate::auth::rag_policy_of(subject.as_ref().map(|Extension(Subject(u))| u));

    // OSS serves exactly one graph. The `graph` argument used to be accepted and then
    // ignored: every read and write landed in the same store, so two datasets loaded into
    // what looked like separate graphs silently merged, and the merge was only discoverable
    // by noticing the row counts were wrong. Rejecting the argument turns that into a loud,
    // actionable failure at the first query rather than silent corruption of a loaded
    // dataset. See #366.
    if payload.graph != default_graph() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": format!(
                    "This build serves a single graph ('{}'); the requested graph '{}' does not \
                     exist, no named subgraph has that name, and the argument cannot be \
                     honoured. Previously it was ignored and \
                     the query silently ran against '{}', merging datasets. Omit the argument, \
                     or use a separate data directory per dataset.",
                    default_graph(), payload.graph, default_graph()
                ),
                "graph": payload.graph,
            })),
        )
            .into_response();
    }

    if let Some(refusal) = read_only_refusal(&state, &payload) {
        return refusal;
    }

    let params = match bound_params(&payload) {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e })),
            )
                .into_response()
        }
    };

    let idempotency_key = match idempotency_key(&headers) {
        Ok(k) => k,
        Err(refusal) => return refusal,
    };

    // Streaming is opt-in by content negotiation (API-07, #1393): a client
    // that does not send `Accept: application/x-ndjson` gets the buffered JSON
    // envelope it always got. See `stream_query` for what the stream promises.
    if accepts_ndjson(&headers) {
        return stream_query(&state, payload, params, rag).await;
    }

    if let Some(tx) = payload.tx.as_deref() {
        if idempotency_key.is_some() {
            return key_not_supported("inside a transaction");
        }
        return query_in_transaction(&state, tx, &payload, &params, rag).await;
    }

    // Asked of the parser, not of the query text. Two string matchers used to
    // answer this, one per transport, and they disagreed: this one only looked
    // past the first keyword when the statement began with `MATCH`, so
    // `UNWIND [1] AS x CREATE (:X)` was sent to the read-only executor and came
    // back 400 (#1111). A statement that does not parse is treated as a read and
    // fails with its parse error a beat later, which is where it failed before.
    let is_write = state
        .engine
        .statement_is_write(&payload.query)
        .unwrap_or(false);

    // Writes are never served from the result cache -- `execute_mut` has no
    // cached form, so this is structural rather than a rule to remember.
    let use_cache = !is_write && payload.cache.unwrap_or_else(result_cache_default);
    let time_limit = state.query_time_limit(&payload.graph);
    let mut served_from_cache = false;

    // A key on a read changes nothing: running a read twice is already safe.
    if is_write {
        if let Some(key) = idempotency_key.as_deref() {
            return keyed_write(&state, key, &payload, &params, time_limit).await;
        }
    }

    // A write refused because an earlier one did not reach disk (#1274). Asked
    // before the write rather than after, so the client gets 503 and the store
    // does not move further ahead of the disk.
    if is_write {
        if let Some(refusal) = state.writes_refused() {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": refusal })),
            )
                .into_response();
        }
    }

    let snapshot_version: u64;
    let snapshot_hash: Option<String>;
    let want_hash = payload.include_snapshot_hash;
    let mut stats = QueryStats { is_write, ..QueryStats::default() };
    let asked = std::time::Instant::now();
    let mut agent_change = None;
    let ((result, version, props), persist_err) = if is_write {
        // `try_mutate` records the changes and persists them: a write here used to reach
        // memory only, and returned 200 all the same (#1094); if the disk write fails
        // (`ENOSPC` / `EIO`), we refuse to answer 200 for an unpersisted write (#1655, #2208).
        match state
            .try_mutate(&payload.graph, |store| {
                stats.lock_wait_ms = ms(asked.elapsed());
                let started = std::time::Instant::now();
                let agent_log_start = if audit_log.is_some() && payload.agent_id.is_some() {
                    store.enable_write_log();
                    let start = store.write_log_len();
                    let _ = store.begin_session_transaction();
                    Some((start, store.current_version.saturating_sub(1)))
                } else {
                    None
                };
                let result = crate::query::executor::rag_policy::with(rag.clone(), || {
                    state.engine.execute_mut_with_params_within(
                        &payload.query,
                        store,
                        &payload.graph,
                        &params,
                        time_limit,
                    )
                });
                stats.elapsed_ms = ms(started.elapsed());
                if let (Some((log_start, before_version)), Some(agent_id)) =
                    (agent_log_start, payload.agent_id.as_deref())
                {
                    match &result {
                        Ok(_) => {
                            let mutations = store.write_log_since(log_start);
                            let (before, after, node_ids, edge_ids) =
                                agent_write_audit_snapshots(store, &mutations, before_version);
                            let _ = store.commit_session_transaction();
                            agent_change = Some(AuditedChange {
                                statement: payload.query.clone(),
                                agent_id: Some(agent_id.to_string()),
                                change_id: Some(new_agent_change_id()),
                                change_kind: Some("data".to_string()),
                                node_ids,
                                edge_ids,
                                before,
                                after,
                            });
                            let _ = store.gc_auto();
                            if state.persistence.is_none() {
                                let _ = store.take_write_log();
                            }
                        }
                        Err(_) => {
                            let _ = store.rollback_session_transaction();
                            store.truncate_write_log(log_start);
                        }
                    }
                }
                let props = result
                    .as_ref()
                    .map(|b| merged_node_properties(&b.records, store))
                    .unwrap_or_default();
                let hash = want_hash.then(|| crate::snapshot::content_hash::cached_content_hash(store));
                (result, (store.current_version, hash), props)
            })
            .await
        {
            Ok(v) => (v, None),
            Err((v, e)) => (v, Some(e)),
        }
    } else {
        let store_guard = {
            use tracing::Instrument;
            // A stage of the request's trace (#2077).
            crate::store_lock::read(&state.store).instrument(tracing::debug_span!("samyama.lock.acquire", mode = "read")).await
        };
        // Measured after the span closes, so the wait in `stats` is the wait
        // the trace shows (#2079).
        stats.lock_wait_ms = ms(asked.elapsed());
        let started = std::time::Instant::now();
        // The result cache is keyed on the statement text, which does not say which
        // dialect it was read under, so a GQL request must not be served from it until
        // the key carries the dialect. Bypassing is the conservative half of that:
        // a slower answer rather than a Cypher answer to a GQL question.
        let use_cache = use_cache && requested_dialect(&payload) == crate::query::Dialect::Cypher;
        let result = crate::query::executor::rag_policy::with(rag.clone(), || if use_cache {
            match state.engine.execute_cached_with_params_within(
                &payload.query,
                &*store_guard,
                &params,
                time_limit,
            ) {
                Ok((batch, hit)) => {
                    served_from_cache = hit;
                    Ok(batch)
                }
                Err(e) => Err(e),
            }
        } else {
            state.engine.execute_within_with_dialect(
                &payload.query,
                &*store_guard,
                &params,
                time_limit,
                requested_dialect(&payload),
            )
        });
        stats.elapsed_ms = ms(started.elapsed());
        // Read while the guard is still held: taken afterwards it could name a
        // version this result was not computed against, which is worse than
        // no provenance at all.
        let sv = store_guard.current_version;
        let sh = want_hash.then(|| crate::snapshot::content_hash::cached_content_hash(&store_guard));
        let props = result
            .as_ref()
            .map(|b| merged_node_properties(&b.records, &store_guard))
            .unwrap_or_default();
        ((result, (sv, sh), props), None)
    };
    (snapshot_version, snapshot_hash) = version;
    let full_props = props;
    if let (Ok(_), Some(e)) = (&result, persist_err) {
        return not_saved(&e);
    }

    let mut response = render_query_result(
        result,
        &full_props,
        served_from_cache,
        snapshot_version,
        snapshot_hash,
        stats,
    )
    .into_response();
    if let Some(change) = agent_change {
        if let Some(log) = &audit_log {
            log.register_change(change.clone());
        }
        if let Some(id) = &change.change_id {
            if let Ok(value) = axum::http::HeaderValue::from_str(id) {
                response.headers_mut().insert("x-samyama-change-id", value);
            }
        }
        response.extensions_mut().insert(change);
    }
    response
}

pub(crate) fn new_agent_change_id() -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros();
    format!("{now}-{}", NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

pub(crate) fn valid_agent_id(agent_id: &str) -> bool {
    !agent_id.trim().is_empty()
        && agent_id.len() <= 128
        && agent_id.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.:/".contains(&b))
}

pub(crate) fn validate_agent_attribution(
    agent_id: Option<String>,
    audit_enabled: bool,
) -> Result<Option<String>, axum::response::Response> {
    if let Some(id) = agent_id.as_deref() {
        if !valid_agent_id(id) {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "agent_id must be 1-128 ASCII letters, digits, or -_.:/" })),
            )
                .into_response());
        }
        if !audit_enabled {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "agent-attributed lifecycle operations require --audit-log" })),
            )
                .into_response());
        }
    }
    Ok(agent_id)
}

pub(crate) fn attach_agent_change(
    response: &mut axum::response::Response,
    audit: Option<&Extension<AuditEnabled>>,
    change: AuditedChange,
) {
    if let Some(id) = &change.change_id {
        if let Some(Extension(audit)) = audit {
            audit.0.register_change(change.clone());
        }
        if let Ok(value) = axum::http::HeaderValue::from_str(id) {
            response.headers_mut().insert("x-samyama-change-id", value);
        }
    }
    response.extensions_mut().insert(change);
}

fn is_schema_ddl(statement: &str) -> bool {
    let Ok(query) = crate::query::parser::parse_query(statement) else {
        return false;
    };
    query.create_index_clause.is_some()
        || query.drop_index_clause.is_some()
        || query.create_constraint_clause.is_some()
        || query.create_vector_index_clause.is_some()
        || query.create_fulltext_index_clause.is_some()
        || query.drop_fulltext_index_clause.is_some()
        || query.point_index_ddl.is_some()
        || query.create_hierarchy_index_clause.is_some()
        || query.drop_hierarchy_index.is_some()
        || query.rebuild_hierarchy_index.is_some()
        || query.create_structure_index_clause.is_some()
        || query.drop_structure_index.is_some()
        || query.rebuild_structure_index.is_some()
        || query.graph_projection_ddl.is_some()
        || query.call_clause.as_ref().is_some_and(|call| {
            matches!(call.procedure_name.to_ascii_lowercase().as_str(), "db.retention.set" | "db.retention.drop")
        })
}

/// The media type a client sends in `Accept` to ask for a streamed result.
pub const NDJSON: &str = "application/x-ndjson";

/// Rows per streamed chunk: the unit the executor is pulled in and the unit
/// of one channel send.
const STREAM_CHUNK_ROWS: usize = 256;

/// Rendered chunks allowed in flight between the query and the socket. With
/// `STREAM_CHUNK_ROWS` this bounds what the server holds for a stream at
/// about `(STREAM_CHANNEL_CHUNKS + 1) * STREAM_CHUNK_ROWS` rendered rows, plus
/// whatever the transport buffers, however large the result.
const STREAM_CHANNEL_CHUNKS: usize = 4;

/// How long a streamed query waits for the consumer to take one chunk before
/// it gives up and releases the read lock. `SAMYAMA_STREAM_STALL_MS`,
/// default 5000; read per request so a test (or an operator) can change it
/// without a restart.
fn stream_stall_budget() -> std::time::Duration {
    std::time::Duration::from_millis(
        std::env::var("SAMYAMA_STREAM_STALL_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(5000),
    )
}

/// Did the client ask for `application/x-ndjson`?
pub(crate) fn accepts_ndjson(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get_all(axum::http::header::ACCEPT)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|m| m.split(';').next().unwrap_or("").trim().eq_ignore_ascii_case(NDJSON))
}

/// What the query thread hands the response body.
enum StreamMsg {
    /// Encoded NDJSON lines.
    Data(bytes::Bytes),
    /// The query failed before its first row: the handler answers 400 with
    /// the same envelope the buffered path uses.
    Failed(String),
}

/// `POST /api/query` with `Accept: application/x-ndjson` (API-07, #1393).
///
/// **What it does.** The query runs on a blocking thread under the store's
/// read lock and hands rows to the response *as the pipeline pulls them*,
/// `STREAM_CHUNK_ROWS` at a time, through a channel `STREAM_CHANNEL_CHUNKS`
/// deep. When the consumer stops reading, the channel fills, the send blocks,
/// and the executor stops pulling: that is the backpressure. Nothing collects
/// the result -- no `RecordBatch`, no `nodes`/`edges` index -- so peak memory
/// is bounded by the channel, not by the result.
///
/// **What it promises.** One consistent read. The read lock is held from the
/// first row to the last, so every row comes from the store as it was at
/// `snapshot_version` in the header line. This is the property ADR-039 option
/// B gives up, and the reason this path does not release and re-take the lock.
///
/// **What it costs, and the bound on it.** Writers wait while a stream is
/// running, as they already wait while a buffered query runs. Two limits keep
/// that from being "for as long as the client likes":
///
/// - a consumer that does not accept a chunk within `SAMYAMA_STREAM_STALL_MS`
///   (default 5 s) ends the stream: the lock is released and the body ends
///   with an `error` trailer, not a `done` one;
/// - the query deadline (`SAMYAMA_QUERY_TIMEOUT`) covers time spent waiting on
///   the consumer, so a slow-but-live consumer holds the lock no longer than a
///   slow query already can.
///
/// The lock is dropped *before* the trailer is sent, so waiting for the
/// consumer to take the last line holds nothing.
///
/// **Wire format.** One JSON object per line: a header
/// `{"columns", "snapshot_version", "engine_version"}`, then one `{"row": [...]}`
/// per result row (graph elements inline, as in `records` of the buffered
/// response), then exactly one trailer, `{"done": true, "rows", ...}` or
/// `{"error", "rows"}`. A body without a trailer was cut off and is not a
/// complete result. Errors found before the first row (parse, plan) are a 400
/// with the buffered envelope, as without streaming.
///
/// **Scope.** Autocommit reads only. A write, or a statement in a transaction,
/// is refused with 406: both run under the writer's lock, which is exactly the
/// lock a stream must not hand to the client's read speed. The result cache is
/// not consulted.
async fn stream_query(
    state: &AppState,
    payload: QueryRequest,
    params: crate::query::BoundParams,
    rag: std::sync::Arc<crate::query::executor::rag_policy::RagPolicy>,
) -> axum::response::Response {
    let refuse = |why: &str| {
        (
            StatusCode::NOT_ACCEPTABLE,
            Json(json!({
                "error": format!(
                    "{why} cannot be streamed: only autocommit reads are served as {NDJSON}. \
                     Send the request without `Accept: {NDJSON}` for the buffered JSON response."
                )
            })),
        )
            .into_response()
    };
    if payload.tx.is_some() {
        return refuse("A statement inside a transaction");
    }
    if state.engine.statement_is_write(&payload.query).unwrap_or(false) {
        return refuse("A write");
    }

    let (tx, mut rx) = tokio::sync::mpsc::channel::<StreamMsg>(STREAM_CHANNEL_CHUNKS);
    let guard = {
        use tracing::Instrument;
        // A stage of the request's trace (#2077).
        crate::store_lock::read_owned(std::sync::Arc::clone(&state.store))
            .instrument(tracing::debug_span!("samyama.lock.acquire", mode = "read"))
            .await
    };
    let engine = std::sync::Arc::clone(&state.engine);
    let time_limit = state.query_time_limit(&payload.graph);
    let runtime = tokio::runtime::Handle::current();
    let stall = stream_stall_budget();
    let want_hash = payload.include_snapshot_hash;
    let query = payload.query;
    // A blocking thread inherits neither the caller's span nor its subscriber;
    // carry both across, so a slow streamed query is logged under its request
    // like any other, by the same subscriber (#2076).
    let span = tracing::Span::current();
    let dispatch = tracing::dispatcher::get_default(|d| d.clone());

    tokio::task::spawn_blocking(move || {
        let _subscriber = tracing::dispatcher::set_default(&dispatch);
        let _request = span.enter();
        // A send that waits at most `stall` for room in the channel.
        let send = |msg: StreamMsg| -> Result<(), String> {
            match runtime.block_on(tokio::time::timeout(stall, tx.send(msg))) {
                Ok(Ok(())) => Ok(()),
                Ok(Err(_)) => Err("the client went away; stream aborted".to_string()),
                Err(_) => Err(format!(
                    "the client did not read for {} ms; stream aborted to release the read \
                     lock (SAMYAMA_STREAM_STALL_MS)",
                    stall.as_millis()
                )),
            }
        };
        let snapshot_version = guard.current_version;
        // Opt-in, as on the buffered path (#1706); computed under the same read
        // lock the rows are streamed from.
        let snapshot_hash = want_hash.then(|| crate::snapshot::content_hash::cached_content_hash(&guard));
        let header = |columns: &[String]| {
            let mut head = json!({
                "columns": columns,
                "snapshot_version": snapshot_version,
                "engine_version": crate::VERSION,
            });
            if let Some(h) = &snapshot_hash {
                head["snapshot_hash"] = json!(h);
            }
            let mut line = serde_json::to_vec(&head)
            .unwrap_or_default();
            line.push(b'\n');
            line
        };

        let mut started = false;
        let mut sent_rows = 0usize;
        // On this blocking thread, where the statement runs (#2233).
        let outcome = crate::query::executor::rag_policy::with(rag, || engine.execute_streaming_with_params_within(
            &query,
            &guard,
            &params,
            STREAM_CHUNK_ROWS,
            &mut |columns, records| {
                let mut buf = if started { Vec::new() } else { header(columns) };
                started = true;
                let props = merged_node_properties(&records, &guard);
                let (mut nodes, mut edges) = (HashMap::new(), HashMap::new());
                for record in &records {
                    let row = render_row(record, columns, &props, &mut nodes, &mut edges);
                    nodes.clear();
                    edges.clear();
                    serde_json::to_writer(&mut buf, &json!({ "row": row }))
                        .map_err(|e| e.to_string())?;
                    buf.push(b'\n');
                }
                // Rendered, so the rows can go; the chunk is all that is held.
                let n = records.len();
                drop(records);
                send(StreamMsg::Data(buf.into()))?;
                sent_rows += n;
                Ok(())
            },
            time_limit,
        ));
        let notifications = crate::query::executor::operator::notifications::take();
        // The last row has been handed over: nothing the trailer says needs
        // the store, so writers may go before the consumer reads it.
        drop(guard);

        match outcome {
            Ok(done) => {
                let mut buf = if started { Vec::new() } else { header(&done.columns) };
                let _ = serde_json::to_writer(
                    &mut buf,
                    &json!({
                        "done": true,
                        "rows": done.rows,
                        "cached": false,
                        "notifications": notifications,
                        "plan_hash": done.plan_hash.map(|h| format!("{h:016x}")),
                    }),
                );
                buf.push(b'\n');
                let _ = send(StreamMsg::Data(buf.into()));
            }
            Err(e) if !started => {
                let _ = send(StreamMsg::Failed(e.to_string()));
            }
            Err(e) => {
                let mut buf =
                    serde_json::to_vec(&json!({ "error": e.to_string(), "rows": sent_rows }))
                    .unwrap_or_default();
                buf.push(b'\n');
                let _ = send(StreamMsg::Data(buf.into()));
            }
        }
    });

    // The status line waits for the first chunk, so an error found before any
    // row -- a parse or planning failure -- is still a 400.
    let first = match rx.recv().await {
        Some(StreamMsg::Data(bytes)) => bytes,
        Some(StreamMsg::Failed(e)) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response()
        }
        None => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "the query thread ended without a result" })),
            )
                .into_response()
        }
    };
    let rest = tokio_stream::wrappers::ReceiverStream::new(rx);
    let body = futures::StreamExt::map(
        futures::StreamExt::chain(futures::stream::iter([StreamMsg::Data(first)]), rest),
        |msg| match msg {
            StreamMsg::Data(bytes) => Ok::<_, std::convert::Infallible>(bytes),
            // Only ever sent before the first chunk.
            StreamMsg::Failed(_) => Ok(bytes::Bytes::new()),
        },
    );
    (
        [(axum::http::header::CONTENT_TYPE, NDJSON)],
        axum::body::Body::from_stream(body),
    )
        .into_response()
}

/// A statement inside an open HTTP transaction, run against the writer's lock
/// the transaction holds (#1200 step 6b). Its writes are persisted at COMMIT,
/// not here, and a ROLLBACK undoes them.
async fn query_in_transaction(
    state: &AppState,
    tx: &str,
    payload: &QueryRequest,
    params: &crate::query::BoundParams,
    rag: std::sync::Arc<crate::query::executor::rag_policy::RagPolicy>,
) -> axum::response::Response {
    let mut sessions = state.transactions.lock().await;
    let past_deadline = match sessions.get_mut(tx) {
        None => return sessions.refused(tx),
        Some(txn) => (std::time::Instant::now() > txn.deadline).then_some(txn.limit),
    };
    if let Some(limit) = past_deadline {
        if let Some(expired) = sessions.expire(tx, limit) {
            crate::http::transactions::roll_back(expired);
        }
        return sessions.refused(tx);
    }
    let Some(txn) = sessions.get_mut(tx) else {
        return sessions.refused(tx);
    };
    let store: &mut crate::graph::GraphStore = &mut txn.guard;
    let is_write = state
        .engine
        .statement_is_write(&payload.query)
        .unwrap_or(false);
    let time_limit = state.query_time_limit(&payload.graph);
    let started = std::time::Instant::now();
    let result = crate::query::executor::rag_policy::with(rag, || if is_write {
        state.engine.execute_mut_with_params_within(
            &payload.query,
            store,
            &payload.graph,
            params,
            time_limit,
        )
    } else {
        state
            .engine
            .execute_with_params_within(&payload.query, store, params, time_limit)
    });
    let stats = QueryStats { elapsed_ms: ms(started.elapsed()), is_write, ..QueryStats::default() };
    let props = result
        .as_ref()
        .map(|b| merged_node_properties(&b.records, store))
        .unwrap_or_default();
    let version = store.current_version;
    // Inside a transaction: the data this transaction sees, uncommitted writes included.
    let hash = payload
        .include_snapshot_hash
        .then(|| crate::snapshot::content_hash::cached_content_hash(store));
    render_query_result(result, &props, false, version, hash, stats)
}

/// One result row as JSON, in column order.
///
/// Graph elements are also recorded in `nodes` / `edges`, which the buffered
/// response lists separately for visualisation. The streamed response passes
/// maps it throws away: collecting them across the result is exactly the
/// whole-result state a stream must not hold.
fn render_row(
    record: &crate::query::Record,
    columns: &[String],
    full_props: &HashMap<u64, HashMap<String, PropertyValue>>,
    nodes: &mut HashMap<String, serde_json::Value>,
    edges: &mut HashMap<String, serde_json::Value>,
) -> Vec<serde_json::Value> {
    columns
        .iter()
        .map(|col| {
            let val = record.get(col).unwrap_or(&Value::Null);
            render_value(val, full_props, nodes, edges)
        })
        .collect()
}

/// One result value as JSON, recording any graph element in `nodes` / `edges`.
///
/// Lists and maps recurse, so a value inside one renders exactly as it would
/// in a column of its own. They used to render each item with `{:?}`, which
/// sent `[n.name]` to every remote SDK as `["Property(String(\"a\"))"]`: the
/// Rust debug text of the value, not the value (API-04, #1728). A list or map
/// written only of literals did not show it, because the parser folds those
/// into one property value; anything built from an expression did.
pub(crate) fn render_value(
    val: &Value,
    full_props: &HashMap<u64, HashMap<String, PropertyValue>>,
    nodes: &mut HashMap<String, serde_json::Value>,
    edges: &mut HashMap<String, serde_json::Value>,
) -> serde_json::Value {
    // Extract graph elements for visualization
    match val {
        Value::Map(entries) => {
            // Sorted, as before: a map's keys have no order of their own.
            let rendered: std::collections::BTreeMap<_, _> = entries
                .iter()
                .map(|(k, v)| (k.clone(), render_value(v, full_props, nodes, edges)))
                .collect();
            json!(rendered)
        }
        Value::List(items) => serde_json::Value::Array(
            items
                .iter()
                .map(|i| render_value(i, full_props, nodes, edges))
                .collect(),
        ),
        Value::Node(id, node) => {
            let mut properties = serde_json::Map::new();
            if let Some(merged) = full_props.get(&id.as_u64()) {
                for (k, v) in merged {
                    properties.insert(k.clone(), v.to_json());
                }
            }
            // fall back to whatever the value itself carries if the node is
            // no longer in the store (e.g. one returned by a DELETE)
            if properties.is_empty() {
                for (k, v) in &node.properties {
                    properties.insert(k.clone(), v.to_json());
                }
            }
            let node_json = json!({
                "id": id.as_u64().to_string(),
                // Sorted: a node's labels are a set, and
                // serialising the hash order made the same
                // node come back as ["Employee","Person"] on
                // one call and ["Person","Employee"] on the
                // next. Cypher's `labels()` has sorted since
                // it was written; this is the same contract
                // (#1353).
                "labels": sorted_label_strs(&node.labels),
                "properties": properties,
            });
            nodes.insert(id.as_u64().to_string(), node_json.clone());
            node_json
        }
        Value::NodeRef(id) => {
            // Lazy ref — minimal JSON (no properties available without store)
            let node_json = json!({
                "id": id.as_u64().to_string(),
                "labels": [],
                "properties": {},
            });
            nodes.insert(id.as_u64().to_string(), node_json.clone());
            node_json
        }
        Value::Edge(id, edge) => {
            let mut properties = serde_json::Map::new();
            for (k, v) in &edge.properties {
                properties.insert(k.clone(), v.to_json());
            }
            let edge_json = json!({
                "id": id.as_u64().to_string(),
                "source": edge.source.as_u64().to_string(),
                "target": edge.target.as_u64().to_string(),
                "type": edge.edge_type.as_str(),
                "properties": properties,
            });
            edges.insert(id.as_u64().to_string(), edge_json.clone());
            edge_json
        }
        Value::EdgeRef(id, src, tgt, et) => {
            let edge_json = json!({
                "id": id.as_u64().to_string(),
                "source": src.as_u64().to_string(),
                "target": tgt.as_u64().to_string(),
                "type": et.as_str(),
                "properties": {},
            });
            edges.insert(id.as_u64().to_string(), edge_json.clone());
            edge_json
        }
        Value::Property(p) => p.to_json(),
        Value::Path {
            nodes: path_nodes,
            edges: path_edges,
        } => {
            let path_json = json!({
                "nodes": path_nodes.iter().map(|n| n.as_u64().to_string()).collect::<Vec<_>>(),
                "edges": path_edges.iter().map(|e| e.as_u64().to_string()).collect::<Vec<_>>(),
                "length": path_edges.len(),
            });
            path_json
        }
        Value::Null => serde_json::Value::Null,
    }
}

pub(crate) fn render_query_result(
    result: Result<crate::query::RecordBatch, Box<dyn std::error::Error>>,
    full_props: &HashMap<u64, HashMap<String, PropertyValue>>,
    served_from_cache: bool,
    snapshot_version: u64,
    snapshot_hash: Option<String>,
    stats: QueryStats,
) -> axum::response::Response {
    let (status, body) = query_result_body(
        result,
        full_props,
        served_from_cache,
        snapshot_version,
        snapshot_hash,
        stats,
    );
    json_bytes(status, body)
}

/// A JSON reply from a body already serialised.
fn json_bytes(status: StatusCode, body: Vec<u8>) -> axum::response::Response {
    (
        status,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

/// The status and serialised body of a query's reply.
///
/// Bytes rather than a `Response` so a keyed write can keep exactly what it
/// sent and send it again (#2176).
fn query_result_body(
    result: Result<crate::query::RecordBatch, Box<dyn std::error::Error>>,
    full_props: &HashMap<u64, HashMap<String, PropertyValue>>,
    served_from_cache: bool,
    snapshot_version: u64,
    snapshot_hash: Option<String>,
    stats: QueryStats,
) -> (StatusCode, Vec<u8>) {
    let serialised = |status: StatusCode, body: Result<Vec<u8>, serde_json::Error>| match body {
        Ok(b) => (status, b),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({ "error": format!("could not serialise the result: {e}") })
                .to_string()
                .into_bytes(),
        ),
    };
    match result {
        Ok(batch) => {
            let stats = QueryStats { rows: batch.records.len(), ..stats };
            let mut nodes = HashMap::new();
            let mut edges = HashMap::new();
            let mut records = Vec::new();

            // Properties live in row storage and in the columnar store; a snapshot import
            // populates only the latter, so serializing `node.properties` alone reported
            // imported nodes as having none -- `"properties": {}` -- while `n.name`
            // returned a value (#333). Resolve the merged view for the nodes actually in
            // this result, rather than materializing it on every scan, which would defeat
            // late materialization.

            for record in &batch.records {
                records.push(render_row(record, &batch.columns, full_props, &mut nodes, &mut edges));
            }

            // Sorted by numeric id, not `HashMap` order. Rust seeds its hasher
            // per process, so the `nodes` and `edges` arrays came back in a
            // different order in every process -- the same defect class as
            // samyama-graph#610, on the HTTP surface, where a client diffing two
            // responses sees a change that did not happen.
            let mut node_list: Vec<_> = nodes.into_iter().collect();
            node_list.sort_by_key(|(k, _)| k.parse::<u64>().unwrap_or(u64::MAX));
            let mut edge_list: Vec<_> = edges.into_iter().collect();
            edge_list.sort_by_key(|(k, _)| k.parse::<u64>().unwrap_or(u64::MAX));

            let body = serde_json::to_vec(&QueryResponse {
                nodes: node_list.into_iter().map(|(_, v)| v).collect(),
                edges: edge_list.into_iter().map(|(_, v)| v).collect(),
                columns: batch.columns,
                records,
                engine_version: crate::VERSION,
                cached: served_from_cache,
                notifications: crate::query::executor::operator::notifications::take(),
                snapshot_version,
                plan_hash: batch.plan_hash.map(|h| format!("{h:016x}")),
                snapshot_hash,
                stats,
            });
            serialised(StatusCode::OK, body)
        }
        Err(e) => serialised(
            StatusCode::BAD_REQUEST,
            serde_json::to_vec(&json!({ "error": e.to_string() })),
        ),
    }
}

/// The `Idempotency-Key` header, if the request has one (#2176). A malformed
/// key is refused rather than ignored: ignoring it is what made a retried
/// write a duplicate.
#[allow(clippy::result_large_err)]
pub(crate) fn idempotency_key(
    headers: &axum::http::HeaderMap,
) -> Result<Option<String>, axum::response::Response> {
    let refuse = |e: String| (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response();
    let mut values = headers.get_all(crate::idempotency::HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(refuse("more than one Idempotency-Key header".to_string()));
    }
    let key = value
        .to_str()
        .map_err(|_| refuse("the Idempotency-Key header is not visible ASCII".to_string()))?;
    crate::idempotency::validate_key(key).map_err(refuse)?;
    Ok(Some(key.to_string()))
}

/// An `Idempotency-Key` where it is not implemented yet. Refused, not
/// ignored: a client that sent one is relying on it.
pub(crate) fn key_not_supported(where_: &str) -> axum::response::Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({
            "error": format!(
                "Idempotency-Key is not supported {where_}; the request was not run. \
                 Send the key on an autocommit write to /api/query or on the transaction's \
                 COMMIT, or drop the header."
            ),
        })),
    )
        .into_response()
}

/// The reply to a key that has already been used: the first reply again, or a
/// refusal if the key was used for a different request. `None` for a miss.
pub(crate) fn answer_seen(seen: crate::idempotency::Lookup) -> Option<axum::response::Response> {
    use crate::idempotency::Lookup;
    match seen {
        Lookup::Miss => None,
        Lookup::Replay(r) => {
            let status = StatusCode::from_u16(r.status).unwrap_or(StatusCode::OK);
            let mut res = json_bytes(status, r.body);
            res.headers_mut().insert(
                crate::idempotency::REPLAYED_HEADER,
                axum::http::HeaderValue::from_static("true"),
            );
            Some(res)
        }
        Lookup::Conflict => Some(
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({
                    "error": "this Idempotency-Key was already used for a different request; \
                              it was not run. Use a new key for each distinct write.",
                    "code": crate::query::error_code::IDEMPOTENCY_KEY_REUSED,
                })),
            )
                .into_response(),
        ),
    }
}

/// The reply to a write that is in memory and did not reach disk (#1655).
fn not_saved(e: &crate::persistence::PersistenceError) -> axum::response::Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({
            "error": format!(
                "[Samyama.DatabaseError.Transaction.TransactionCommitFailed] \
                 write could not be saved to disk and will not survive a restart: {e}"
            )
        })),
    )
        .into_response()
}

/// An autocommit write sent with an `Idempotency-Key` (#2176).
///
/// The key is looked up and recorded under the store's write lock, in the same
/// critical section as the write, so two requests with one key cannot both
/// run: the second waits for the lock, finds the first's record and gets its
/// reply. A first look under the read lock answers a retry without queueing
/// behind writers, and without being refused when writes are.
///
/// Only a write that succeeded is recorded. A failed statement is undone, so
/// running it again on a retry is right.
async fn keyed_write(
    state: &AppState,
    key: &str,
    payload: &QueryRequest,
    params: &HashMap<String, PropertyValue>,
    time_limit: Option<std::time::Duration>,
) -> axum::response::Response {
    use crate::idempotency as idem;
    let fingerprint = idem::fingerprint(
        &payload.query,
        &payload.graph,
        payload.dialect.as_deref(),
        &payload.params,
    );
    let ttl = idem::ttl();
    let seen = crate::store_lock::read(&state.store).await.idempotency().lookup(
        &payload.graph,
        key,
        &fingerprint,
        idem::now_ms(),
        ttl,
    );
    if let Some(answer) = answer_seen(seen) {
        return answer;
    }

    if let Some(refusal) = state.writes_refused() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": refusal })),
        )
            .into_response();
    }

    // Measured as an unkeyed write measures them (#2079), and the hash taken
    // under the same lock (#1706). A replay sends back the first reply's.
    let mut stats = QueryStats { is_write: true, ..QueryStats::default() };
    let want_hash = payload.include_snapshot_hash;
    let asked = std::time::Instant::now();
    let outcome = state
        .try_mutate(&payload.graph, |store| {
            stats.lock_wait_ms = ms(asked.elapsed());
            let seen =
                store
                    .idempotency()
                    .lookup(&payload.graph, key, &fingerprint, idem::now_ms(), ttl);
            if let Some(reply) = answer_seen(seen) {
                return Err(Box::new(reply));
            }
            let started = std::time::Instant::now();
            let result = state.engine.execute_mut_with_params_within(
                &payload.query,
                store,
                &payload.graph,
                params,
                time_limit,
            );
            stats.elapsed_ms = ms(started.elapsed());
            let props = result
                .as_ref()
                .map(|b| merged_node_properties(&b.records, store))
                .unwrap_or_default();
            let version = store.current_version;
            let hash = want_hash.then(|| crate::snapshot::content_hash::cached_content_hash(store));
            let (status, body) = query_result_body(result, &props, false, version, hash, stats);
            if status.is_success() {
                let record = idem::Record {
                    fingerprint: fingerprint.clone(),
                    status: status.as_u16(),
                    body: body.clone(),
                    version,
                    created_ms: idem::now_ms(),
                };
                store
                    .idempotency_mut()
                    .record(&payload.graph, key, record, ttl);
            }
            Ok((status, body))
        })
        .await;
    match outcome {
        // Undone in the key's log too, so a retry is not told it succeeded.
        Err((Ok((status, _)), e)) if status.is_success() => not_saved(&e),
        Ok(Ok((status, body))) | Err((Ok((status, body)), _)) => json_bytes(status, body),
        Ok(Err(reply)) | Err((Err(reply), _)) => *reply,
    }
}

/// `GET /api/requests/:key`: did a write sent with this `Idempotency-Key`
/// commit? (#2176)
///
/// Taken under the read lock, so a keyed write still running is waited for
/// rather than reported as unknown. A 404 means no write with this key
/// committed within the retention period: it was never sent, it failed, it
/// had not reached the server, or its record has expired.
pub async fn request_status_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Path(key): Path<String>,
) -> axum::response::Response {
    use crate::idempotency as idem;
    let graph = default_graph();
    if let Some(Extension(Subject(user))) = &subject {
        if let Err(e) = user.authorize_graph(&graph) {
            return (StatusCode::FORBIDDEN, Json(json!({ "error": e }))).into_response();
        }
    }
    let ttl = idem::ttl();
    let store = crate::store_lock::read(&state.store).await;
    match store.idempotency().get(&graph, &key, idem::now_ms(), ttl) {
        Some(r) => Json(json!({
            "key": key,
            "committed": true,
            "version": r.version,
            "status": r.status,
            "committed_at_ms": r.created_ms,
        }))
        .into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({
                "key": key,
                "committed": false,
                "retention_secs": ttl.as_secs(),
                "error": "no write with this Idempotency-Key committed within the retention \
                          period: it was not sent, it failed, it never reached the server, or \
                          its record expired",
            })),
        )
            .into_response(),
    }
}

/// Handler for system status
pub async fn status_handler(State(state): State<AppState>) -> impl IntoResponse {
    let store_guard = crate::store_lock::read(&state.store).await;
    let stats = state.engine.cache_stats();
    // The one thing here that can stop being true of a running server: after a
    // failed persist, every write is refused until a restart (#2082).
    let degraded = crate::persistence::health::is_degraded();
    Json(json!({
        "status": if degraded { "degraded" } else { "healthy" },
        "version": crate::VERSION,
        "storage": {
            "nodes": store_guard.node_count(),
            "edges": store_guard.edge_count(),
            "persistence_degraded": degraded,
        },
        "cache": {
            "hits": stats.hits(),
            "misses": stats.misses(),
            "size": state.engine.cache_len(),
        }
    }))
}

/// Query string for `GET /api/changes`.
#[derive(Deserialize, Debug, Default)]
pub struct ChangesParams {
    /// The token from an earlier reply. Absent means "I have seen nothing".
    pub since: Option<String>,
}

/// Names this server process in a change token. A restart starts the data
/// counter again from zero, so without it a client holding `…-42` could see
/// `…-42` again after a restart and forty-two writes of different data, and
/// keep a stale view. Random, not the start time: two processes started in
/// the same instant must still differ.
fn process_token_prefix() -> &'static str {
    static PREFIX: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PREFIX.get_or_init(|| uuid::Uuid::new_v4().simple().to_string()[..16].to_string())
}

/// The change token for a store: this process, and how many times its data
/// has changed. Opaque to clients; compared only for equality.
pub fn change_token(store: &crate::graph::GraphStore) -> String {
    format!("{}-{}", process_token_prefix(), store.data_changes())
}

/// `GET /api/changes[?since=<token>]` — has the graph's data changed? (#1771)
///
/// A view that wants to stay current polls this instead of re-running its
/// query: `changed: false` means no node, relationship, label or property
/// changed since `since` was issued, so the result it holds is still the
/// answer. The token moves on every data change and on nothing else -- not on
/// reads, not on cache or index housekeeping (`GraphStore::data_changes`).
///
/// It says *that* the graph changed, not *what* changed: any write moves it,
/// as any write invalidates the result cache. It errs only towards
/// "changed": a write that fails part-way can move it too, which costs a
/// poller one re-run, never a stale view. A token from another server
/// process, or one that does not parse, reads as changed; the safe answer to
/// "is my copy current?" when we cannot tell is "no".
pub async fn changes_handler(
    State(state): State<AppState>,
    Query(params): Query<ChangesParams>,
) -> impl IntoResponse {
    let token = change_token(&*crate::store_lock::read(&state.store).await);
    let changed = params.since.as_deref() != Some(token.as_str());
    (
        // A cached "unchanged" is the one wrong answer this route can give.
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(json!({ "token": token, "changed": changed })),
    )
}

/// `GET /api/algorithms/catalog` — every algorithm `CALL algo.*` runs (#2013).
///
/// A client listed algorithms from its own hard-coded array, eight of the
/// sixty-eight dispatched; this is the list `is_algorithm` itself reads, so
/// it cannot name one that does not run or miss one that does.
pub async fn algorithm_catalog_handler() -> impl IntoResponse {
    let algorithms = crate::query::executor::algorithm_catalog::ALGORITHM_CATALOG;
    Json(json!({ "count": algorithms.len(), "algorithms": algorithms }))
}

/// The RocksDB stall gauges `/metrics` serves (#2128). Gauges: each is the
/// state at the moment of the scrape, not a count over time.
fn render_rocksdb_stalls(s: &crate::persistence::StallStats) -> String {
    let rows: [(&str, &str, u64); 7] = [
        (
            "samyama_rocksdb_write_stopped",
            "1 while RocksDB has stopped writes until a flush or compaction catches up (rocksdb.is-write-stopped). A write statement holds the graph write lock while it waits.",
            u64::from(s.write_stopped),
        ),
        (
            "samyama_rocksdb_delayed_write_rate_bytes",
            "Rate RocksDB is throttling writes to, bytes per second; 0 when writes are not delayed (rocksdb.actual-delayed-write-rate).",
            s.delayed_write_rate,
        ),
        (
            "samyama_rocksdb_l0_files",
            "Level-0 SST files in the fullest column family (rocksdb.num-files-at-level0). Writes slow at 20 and stop at 36 by default.",
            s.l0_files,
        ),
        (
            "samyama_rocksdb_pending_compaction_bytes",
            "Estimated bytes compaction must rewrite, over all column families (rocksdb.estimate-pending-compaction-bytes).",
            s.pending_compaction_bytes,
        ),
        (
            "samyama_rocksdb_running_compactions",
            "Compactions running now (rocksdb.num-running-compactions).",
            s.running_compactions,
        ),
        (
            "samyama_rocksdb_running_flushes",
            "Memtable flushes running now (rocksdb.num-running-flushes).",
            s.running_flushes,
        ),
        (
            "samyama_rocksdb_immutable_memtables",
            "Full memtables waiting to be flushed, over all column families (rocksdb.num-immutable-mem-table).",
            s.immutable_memtables,
        ),
    ];
    let mut out = String::new();
    for (name, help, value) in rows {
        out.push_str(&format!(
            "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}\n"
        ));
    }
    out
}

/// `GET /metrics` — Prometheus text exposition (REL-10).
///
/// Hand-rolled rather than pulling in a metrics crate: what is exported here
/// is a handful of gauges already computed for `/api/memory`, and the text
/// format is four lines of rules. A registry, a collector trait and a
/// dependency would be the shape of a metrics system without any more metrics
/// in it.
///
/// Gauges only, and no counters over time: nothing in the engine keeps a
/// monotonic request count today, and a "counter" that resets whenever it is
/// asked is worse than an absent one -- Prometheus reads a reset as a restart
/// and produces a spike.
pub async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    let store_guard = crate::store_lock::read(&state.store).await;
    let r = store_guard.memory_report();
    let stats = state.engine.cache_stats();
    let indexes = store_guard.index_memory();

    let mut out = String::new();
    let mut gauge = |name: &str, help: &str, value: String| {
        out.push_str(&format!(
            "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}\n"
        ));
    };
    gauge(
        "samyama_nodes",
        "Nodes in the graph.",
        store_guard.node_count().to_string(),
    );
    gauge(
        "samyama_edges",
        "Edges in the graph.",
        store_guard.edge_count().to_string(),
    );
    gauge(
        "samyama_memory_attributed_bytes",
        "Resident bytes attributed to the graph. An estimate from a walk of the structures, and a floor: allocator slack is not counted, and the indexes are reported separately in samyama_index_memory_bytes.",
        r.attributed().to_string(),
    );
    gauge(
        "samyama_cold_string_index_bytes",
        "In-RAM offset and German-string prefix directory bytes for Column::ColdString columns (PERF-11).",
        r.cold_string_index_bytes.to_string(),
    );
    gauge(
        "samyama_cold_string_cache_bytes",
        "Resident RAM bytes held in the bounded HotStringCache LRU for Column::ColdString columns (PERF-11).",
        r.cold_string_cache_bytes.to_string(),
    );
    gauge(
        "samyama_cold_string_disk_bytes",
        "On-disk .strblob bytes stored in the cold tier for Column::ColdString columns (PERF-11).",
        r.cold_string_disk_bytes.to_string(),
    );
    // What the OS says the process holds, so the estimates above have something
    // to be compared against (#2080). Absent, not zero, where there is no
    // procfs to read it from: a zero would plot as a process using no memory.
    if let Some(rss) = process_resident_bytes() {
        gauge(
            "samyama_process_resident_memory_bytes",
            "Resident set size of the server process, from /proc/self/status (VmRSS). Not an estimate. Its gap to attributed + index + result cache bytes is allocator slack and memory no walk reaches.",
            rss.to_string(),
        );
    }
    gauge(
        "samyama_index_memory_bytes",
        "Resident bytes held by every index: property, unique constraint, full-text, vector (including its HNSW graph) and hierarchy.",
        indexes.iter().map(|i| i.bytes).sum::<usize>().to_string(),
    );
    gauge(
        "samyama_query_cache_entries",
        "Parsed statements held in the AST cache.",
        state.engine.cache_len().to_string(),
    );
    gauge(
        "samyama_query_cache_hits",
        "AST cache hits since start.",
        stats.hits().to_string(),
    );
    gauge(
        "samyama_query_cache_misses",
        "AST cache misses since start.",
        stats.misses().to_string(),
    );
    // The result cache holds whole answers, up to `result_cache_budget` bytes
    // (256 MB by default), and was on neither this page nor `/api/memory`: the
    // biggest structure the engine keeps outside the graph was invisible
    // (#2080).
    let result_stats = state.engine.result_cache_stats();
    gauge(
        "samyama_result_cache_entries",
        "Query results held in the result cache.",
        state.engine.result_cache_len().to_string(),
    );
    gauge(
        "samyama_result_cache_bytes",
        "Estimated bytes held by the result cache.",
        state.engine.result_cache_bytes().to_string(),
    );
    gauge(
        "samyama_result_cache_hits",
        "Reads answered from the result cache since start.",
        result_stats.hits().to_string(),
    );
    gauge(
        "samyama_result_cache_misses",
        "Cacheable reads the result cache could not answer since start.",
        result_stats.misses().to_string(),
    );

    // Agent memory per label, from the one memory label list (#2242), so the
    // share of the graph that is memory -- left out of exports by default --
    // is visible. Only labels with nodes are listed.
    out.push_str(
        "# HELP samyama_agent_memory_nodes Nodes of one agent-memory label.\n\
         # TYPE samyama_agent_memory_nodes gauge\n",
    );
    for (label, count) in crate::agent::memory_labels::memory_node_counts(&store_guard) {
        out.push_str(&format!("samyama_agent_memory_nodes{{label=\"{label}\"}} {count}\n"));
    }
    // Its bytes and share, and whether the share is over the alert share
    // (#2243); `ops/prometheus/agent-memory.rules.yml` alerts on the last.
    let agent = agent_memory_json(&store_guard, r.attributed(), process_resident_bytes());
    out.push_str(&format!(
        "# HELP samyama_agent_memory_bytes Bytes of agent memory nodes and their relationships, part of the graph's attributed bytes.\n\
         # TYPE samyama_agent_memory_bytes gauge\nsamyama_agent_memory_bytes {}\n",
        agent["bytes"]
    ));
    if let Some(share) = agent["share"].as_f64() {
        out.push_str(&format!(
            "# HELP samyama_agent_memory_share Agent memory's share of resident memory, or of the graph where that cannot be read.\n\
             # TYPE samyama_agent_memory_share gauge\nsamyama_agent_memory_share{{basis=\"{}\"}} {share}\n",
            agent["share_basis"].as_str().unwrap_or("")
        ));
    }
    out.push_str(&format!(
        "# HELP samyama_agent_memory_alert_share The share past which agent memory is over budget.\n\
         # TYPE samyama_agent_memory_alert_share gauge\nsamyama_agent_memory_alert_share {}\n\
         # HELP samyama_agent_memory_over_threshold 1 when agent memory's share is over the alert share.\n\
         # TYPE samyama_agent_memory_over_threshold gauge\nsamyama_agent_memory_over_threshold {}\n",
        agent["alert_share"],
        u8::from(agent["over_threshold"].as_bool().unwrap_or(false))
    ));

    // Per-index, because "indexes cost 4 GB" and "this one index costs 4 GB"
    // lead to different actions.
    out.push_str("# HELP samyama_index_bytes Resident bytes of one index.\n");
    out.push_str("# TYPE samyama_index_bytes gauge\n");
    for i in &indexes {
        out.push_str(&format!(
            "samyama_index_bytes{{label=\"{}\",property=\"{}\",kind=\"{}\",name=\"{}\"}} {}\n",
            i.label.replace('"', ""),
            i.property.replace('"', ""),
            i.kind,
            i.name.as_deref().unwrap_or("").replace('"', ""),
            i.bytes
        ));
    }

    // Dead entries a vector index still walks through (#1972). A ratio that
    // climbs towards a fifth means a rebuild is near; one that stays high
    // means deletes are outpacing it.
    out.push_str(
        "# HELP samyama_vector_index_superseded Entries in a vector index's graph that no longer answer for a node.\n",
    );
    out.push_str("# TYPE samyama_vector_index_superseded gauge\n");
    for i in &indexes {
        if let Some(dead) = i.superseded {
            out.push_str(&format!(
                "samyama_vector_index_superseded{{label=\"{}\",property=\"{}\",name=\"{}\"}} {}\n",
                i.label.replace('"', ""),
                i.property.replace('"', ""),
                i.name.as_deref().unwrap_or("").replace('"', ""),
                dead
            ));
        }
    }

    // Clients being served now: RESP connections and HTTP requests in flight,
    // the same count `max_connections` admits against (#1594, #2080). Absent
    // where the server runs without a tenant manager, which counts nothing.
    if let Some(usage) = state
        .tenant_manager
        .as_ref()
        .and_then(|tm| tm.get_usage("default").ok())
    {
        out.push_str(&format!(
            "# HELP samyama_active_connections Clients being served now: open RESP connections and HTTP requests in progress, as max_connections counts them. This scrape is one of them.\n\
             # TYPE samyama_active_connections gauge\n\
             samyama_active_connections {}\n",
            usage.active_connections
        ));
    }
    // RocksDB's write back-pressure (#2128). A write statement persists while
    // it holds the graph's write lock, so a stalled RocksDB write is time
    // every reader waits; these say whether that is happening. Absent on a
    // server with no persistence, which has no RocksDB to ask.
    if let Some(pm) = state.persistence.as_ref() {
        out.push_str(&render_rocksdb_stalls(&pm.storage().stall_stats()));
    }
    // Query latency last, because it is the part an operator opens this page
    // for. Everything above describes the graph; this describes what asking it
    // questions costs (REL-10).
    out.push_str(&crate::query::metrics::render());
    // And what the model calls behind NLQ cost (COST-07).
    out.push_str(&crate::nlq::metrics::render());
    // Live MCP sessions and bounded result-cursor memory (#2548).
    out.push_str(&crate::http::mcp::render_metrics());

    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4",
        )],
        out,
    )
}

/// `GET /api/memory` — where the memory goes (COST-06).
///
/// COST-06 asks that the engine report memory per graph, index and tenant so a
/// customer can attribute cost. `GraphStore::memory_report` has had the
/// per-component walk for some time and nothing exposed it, which is the same
/// as not having it: the number has to leave the process for anyone outside to
/// act on it.
///
/// **Every figure is an estimate and the response says so.** It is a walk of
/// the structures, not a reading of the allocator: `HashMap` load factor,
/// `BTreeMap` node overhead and allocator slack are not visible from here.
/// Every index, vector and hierarchy included, is in `indexes`, outside
/// `attributed_bytes`. `attributed_bytes` is a floor on the graph's footprint,
/// not the process's RSS, and calling it `total` would invite exactly the
/// comparison it cannot survive.
///
/// The RSS is in `process`, beside what the walks account for, so the gap
/// between them is a number on the page and not a subtraction somebody has to
/// know to do (#2080).
pub async fn memory_handler(State(state): State<AppState>) -> impl IntoResponse {
    let store_guard = crate::store_lock::read(&state.store).await;
    let r = store_guard.memory_report();
    let indexes = store_guard.index_memory();
    let index_bytes: usize = indexes.iter().map(|i| i.bytes).sum();
    let nodes = store_guard.node_count();
    let edges = store_guard.edge_count();
    let result_cache_bytes = state.engine.result_cache_bytes();
    let accounted = (r.attributed() + index_bytes + result_cache_bytes) as u64;
    let rss = process_resident_bytes();
    Json(json!({
        "estimate": true,
        "note": concat!(
            "A walk of the graph's structures, not a reading of the allocator. ",
            "Allocator slack and hash-map load factor are not included, so these ",
            "are floors. Indexes, vector and hierarchy included, are under ",
            "indexes, outside attributed_bytes."),
        "graph": {
            "nodes": nodes,
            "edges": edges,
            "attributed_bytes": r.attributed(),
            // Null, not zero, on an edgeless graph: 0.0 bytes per edge is a
            // claim, and it is false.
            "bytes_per_edge": if edges > 0 {
                Some(r.attributed() as f64 / edges as f64)
            } else {
                None
            },
            "components": {
                "node_columns": r.node_columns,
                "edge_columns": r.edge_columns,
                "node_versions": r.node_versions,
                "node_properties": r.node_properties,
                "node_labels": r.node_labels,
                "edge_endpoints": r.edge_endpoints,
                "edge_type_ids": r.edge_type_ids,
                "edge_properties": r.edge_properties,
                "adjacency_write_buffer": r.adjacency_write_buffer,
                "adjacency_frozen": r.adjacency_frozen,
                "label_index": r.label_index,
                "edge_type_index": r.edge_type_index,
                "cold_string_index_bytes": r.cold_string_index_bytes,
                "cold_string_cache_bytes": r.cold_string_cache_bytes,
                "cold_string_disk_bytes": r.cold_string_disk_bytes,
            },
        },
        "index_memory_bytes": index_bytes,
        "indexes": indexes,
        // Outside the graph and the indexes, so outside `attributed_bytes` too.
        "result_cache": {
            "entries": state.engine.result_cache_len(),
            "bytes": result_cache_bytes,
            "budget_bytes": state.engine.result_cache_budget(),
        },
        // The one figure here that is a reading and not an estimate. Null where
        // the platform has no procfs. The gap is signed: the walks count
        // capacity, so on a small graph they can exceed what is resident, and
        // clamping that to 0 would hide an over-count.
        "process": {
            "resident_bytes": rss,
            "accounted_bytes": accounted,
            "rss_minus_accounted_bytes": rss.map(|r| r as i64 - accounted as i64),
        },
        "tenants": state.tenant_manager.as_ref().map(|tm| tm.list_tenants().len()),
        // Inside `graph` (a part of attributed_bytes), reported on its own
        // so agent memory is not mistaken for domain data (#2243).
        "agent_memory": agent_memory_json(&store_guard, r.attributed(), rss),
    }))
}

/// Agent memory against the rest (#2243, Smriti spec §13 item 5): its bytes,
/// its share of the process's resident memory where that can be read and of
/// the graph's attributed bytes otherwise, and whether that share is over
/// `SAMYAMA_AGENT_MEMORY_ALERT_SHARE` (default 20%).
pub fn agent_memory_json(store: &crate::graph::GraphStore, graph_bytes: usize, rss: Option<u64>) -> serde_json::Value {
    use crate::agent::memory_labels as m;
    let used = m::agent_memory_use(store);
    let alert_share = m::alert_share_from(std::env::var(m::ALERT_SHARE_ENV).ok().as_deref());
    let share_of = |total: u64| (total > 0).then(|| used.bytes as f64 / total as f64);
    let (share, basis) = match rss.and_then(share_of) {
        Some(s) => (Some(s), "resident_bytes"),
        None => (share_of(graph_bytes as u64), "graph_attributed_bytes"),
    };
    let labels: serde_json::Map<String, serde_json::Value> = m::memory_node_counts(store)
        .into_iter()
        .map(|(l, n)| (l.to_string(), json!(n)))
        .collect();
    json!({
        "nodes": used.nodes,
        "edges": used.edges,
        "bytes": used.bytes,
        "share": share,
        "share_basis": basis,
        "alert_share": alert_share,
        "over_threshold": share.is_some_and(|s| s > alert_share),
        "labels": labels,
    })
}

/// Query parameters for `GET /api/memory/estimate` (#2524).
#[derive(Debug, Default, Deserialize)]
pub struct MemoryEstimateQueryParams {
    pub nodes: Option<u64>,
    pub edges: Option<u64>,
    pub avg_props_per_node: Option<f64>,
    pub avg_string_bytes: Option<f64>,
    pub string_prop_ratio: Option<f64>,
    pub vector_count: Option<u64>,
    pub vector_dim: Option<u32>,
    pub vector_dtype: Option<String>,
    pub vector_stored_as_property: Option<bool>,
    pub btree_indexed_props: Option<u32>,
    pub hierarchy_count: Option<u32>,
    pub edge_types_count: Option<u32>,
    pub profile: Option<String>,
    pub include_rocksdb_budget: Option<bool>,
    pub reserved_capacity: Option<bool>,
}

/// `GET /api/memory/estimate` — version-pinned graph memory sizing estimator (#2524).
///
/// Accepts parametric graph shape query parameters; any omitted count defaults to
/// the server's currently loaded graph when both `nodes` and `edges` are omitted.
pub async fn memory_estimate_handler(
    State(state): State<AppState>,
    params: Result<Query<MemoryEstimateQueryParams>, axum::extract::rejection::QueryRejection>,
) -> impl IntoResponse {
    use crate::memory_estimator::{estimate, MemoryEstimateInput, VectorDtype};
    use crate::persistence::budget::RuntimeProfile;
    use std::str::FromStr;

    let Query(p) = match params {
        Ok(q) => q,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("invalid estimate query parameters: {}", e.body_text()) })),
            )
                .into_response()
        }
    };

    let mut input = MemoryEstimateInput::default();
    if p.nodes.is_none() && p.edges.is_none() {
        let store_guard = crate::store_lock::read(&state.store).await;
        input.nodes = store_guard.node_count() as u64;
        input.edges = store_guard.edge_count() as u64;
        input.include_rocksdb_budget = state.persistence.is_some();
    } else {
        input.nodes = p.nodes.unwrap_or(0);
        input.edges = p.edges.unwrap_or(0);
    }

    if let Some(v) = p.avg_props_per_node {
        if !v.is_finite() || v < 0.0 {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "avg_props_per_node must be >= 0" })),
            )
                .into_response();
        }
        input.avg_props_per_node = v;
    }
    if let Some(v) = p.avg_string_bytes {
        if !v.is_finite() || v < 0.0 {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "avg_string_bytes must be >= 0" })),
            )
                .into_response();
        }
        input.avg_string_bytes = v;
    }
    if let Some(v) = p.string_prop_ratio {
        if !v.is_finite() || !(0.0..=1.0).contains(&v) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "string_prop_ratio must be in 0.0..=1.0" })),
            )
                .into_response();
        }
        input.string_prop_ratio = v;
    }
    if let Some(v) = p.vector_count {
        input.vector_count = v;
    }
    if let Some(v) = p.vector_dim {
        input.vector_dim = v;
    }
    if let Some(raw) = p.vector_dtype.as_deref() {
        match VectorDtype::from_str(raw) {
            Ok(dt) => input.vector_dtype = dt,
            Err(e) => {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response()
            }
        }
    }
    if let Some(v) = p.vector_stored_as_property {
        input.vector_stored_as_property = v;
    }
    if let Some(v) = p.btree_indexed_props {
        input.btree_indexed_props = v;
    }
    if let Some(v) = p.hierarchy_count {
        input.hierarchy_count = v;
    }
    if let Some(v) = p.edge_types_count {
        if v == 0 {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "edge_types_count must be >= 1" })),
            )
                .into_response();
        }
        input.edge_types_count = v;
    }
    if let Some(raw) = p.profile.as_deref() {
        match RuntimeProfile::from_str(raw) {
            Ok(prof) => input.profile = prof,
            Err(e) => {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response()
            }
        }
    }
    if let Some(v) = p.include_rocksdb_budget {
        input.include_rocksdb_budget = v;
    }
    if let Some(v) = p.reserved_capacity {
        input.reserved_capacity = v;
    }

    Json(estimate(&input)).into_response()
}

/// Request body for `POST /api/tiers` (`#1656`, `#2420`, `PERF-11`).
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TierUpdateRequest {
    #[serde(default, deserialize_with = "whole_number")]
    pub hot_budget_bytes: Option<usize>,
    #[serde(default)]
    pub evict: bool,
}

/// A whole number from 0 to 2^53 - 1, written as `65536` or `65536.0`.
///
/// JSON Schema counts both as an `integer`, and some clients have only one
/// number type. Read as plain `usize` the second was a 400 for a request the
/// spec allows, and anything above the spec's maximum was a 200 for one it does
/// not (ST202 and ST201 in SEC-API-FUZZ). The field may be left out; `null` is
/// a 400, as the spec says.
fn whole_number<'de, D>(d: D) -> Result<Option<usize>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    const MAX: u64 = 9_007_199_254_740_991;
    let n = serde_json::Number::deserialize(d)?;
    let whole = n.as_u64().or_else(|| {
        n.as_f64()
            .filter(|f| f.fract() == 0.0 && (0.0..=MAX as f64).contains(f))
            .map(|f| f as u64)
    });
    whole
        .filter(|&v| v <= MAX)
        .and_then(|v| usize::try_from(v).ok())
        .map(Some)
        .ok_or_else(|| {
            serde::de::Error::custom(format!("expected a whole number from 0 to {MAX}, got {n}"))
        })
}

/// `GET /api/tiers` — inspect hot/cold storage tiering state (`PERF-11`).
pub async fn get_tiers_handler(State(state): State<AppState>) -> impl IntoResponse {
    let store_guard = crate::store_lock::read(&state.store).await;
    let r = store_guard.memory_report();
    match store_guard.cold_string_cache() {
        Some(cache) => {
            let s = cache.stats();
            Json(json!({
                "enabled": true,
                "mode": s.mode.as_str(),
                "header_mode": s.header_mode.as_str(),
                "hot_budget_bytes": s.hot_budget_bytes,
                "min_cold_string_bytes": s.min_cold_string_bytes,
                "cold_path": s.cold_path.display().to_string(),
                "hot_resident_bytes": r.attributed(),
                "cold_string_index_bytes": r.cold_string_index_bytes,
                "cold_string_cache_bytes": s.cached_bytes,
                "cold_string_cached_entries": s.cached_entries,
                "cold_string_disk_bytes": r.cold_string_disk_bytes,
                "cache_hits": s.hits,
                "cache_misses": s.misses,
                "evictions": s.evictions,
                "disk_reads": s.disk_reads,
            }))
        }
        None => Json(json!({
            "enabled": false,
            "mode": "hot",
            "header_mode": null,
            "hot_budget_bytes": 0,
            "min_cold_string_bytes": null,
            "cold_path": null,
            "hot_resident_bytes": r.attributed(),
            "cold_string_index_bytes": 0,
            "cold_string_cache_bytes": 0,
            "cold_string_cached_entries": 0,
            "cold_string_disk_bytes": 0,
            "cache_hits": 0,
            "cache_misses": 0,
            "evictions": 0,
            "disk_reads": 0,
        })),
    }
}

/// `POST /api/tiers` — dynamically adjust `hot_budget_bytes`, enable hybrid tiering,
/// or evict the hot `ColdString` LRU cache (`PERF-11`).
pub async fn post_tiers_handler(
    State(state): State<AppState>,
    Json(req): Json<TierUpdateRequest>,
) -> impl IntoResponse {
    // persistence: runtime hot-cache LRU budget / eviction tunes ephemeral RAM residency only; startup flags configure persistent tiering (#1656, #2420).
    let mut store_guard = crate::store_lock::write(&state.store).await;
    if store_guard.cold_string_cache().is_none() {
        if let Some(budget) = req.hot_budget_bytes.filter(|&b| b > 0) {
            let cfg = crate::graph::storage::TieringConfig {
                mode: crate::graph::storage::TieringMode::Hybrid,
                header_mode: crate::graph::storage::ColdHeaderMode::Prefix16,
                hot_budget_bytes: budget,
                min_cold_string_bytes: 32,
                cold_path: None,
            };
            if let Err(e) = store_guard.configure_tiering(
                &cfg,
                state.data_path.as_deref().map(std::path::Path::new),
            ) {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": format!("failed to initialize cold string tiering: {e}") })),
                )
                    .into_response();
            }
        }
    }
    let mut evicted_bytes = 0usize;
    if let Some(cache) = store_guard.cold_string_cache() {
        if let Some(budget) = req.hot_budget_bytes {
            cache.set_budget_bytes(budget);
        }
        if req.evict {
            evicted_bytes = cache.evict_all();
        }
    }
    drop(store_guard);
    let store_guard = crate::store_lock::read(&state.store).await;
    let r = store_guard.memory_report();
    let (enabled, budget, cached) = match store_guard.cold_string_cache() {
        Some(c) => (true, c.budget_bytes(), c.cached_bytes()),
        None => (false, 0, 0),
    };
    Json(json!({
        "enabled": enabled,
        "hot_budget_bytes": budget,
        "cold_string_cache_bytes": cached,
        "cold_string_index_bytes": r.cold_string_index_bytes,
        "cold_string_disk_bytes": r.cold_string_disk_bytes,
        "evicted_bytes": evicted_bytes,
    }))
    .into_response()
}

/// The server process's resident set size in bytes, from `/proc/self/status`.
///
/// `None` where there is no procfs (macOS, Windows), so callers report the
/// figure as absent rather than as a process holding no memory. `VmRSS` and not
/// `/proc/self/statm`: statm counts pages, and the page size differs between
/// the x86 and ARM machines this runs on.
pub fn process_resident_bytes() -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .as_deref()
        .and_then(parse_vm_rss)
}

/// `VmRSS:     1234 kB` from a `/proc/<pid>/status` body, in bytes. The kernel
/// always writes kB; any other unit is refused rather than guessed at.
pub fn parse_vm_rss(status: &str) -> Option<u64> {
    let rest = status.lines().find_map(|l| l.strip_prefix("VmRSS:"))?;
    let mut parts = rest.split_whitespace();
    let kib: u64 = parts.next()?.parse().ok()?;
    (parts.next()? == "kB").then(|| kib * 1024)
}

/// `?limit=N` on `GET /api/slowlog`.
#[derive(Debug, Deserialize)]
pub struct SlowlogParams {
    #[serde(default, deserialize_with = "saturating_limit")]
    limit: Option<usize>,
}

/// A non-negative integer of any size, held as `usize` and saturating there
/// (#2540).
///
/// The spec gives `limit` a minimum and no maximum, and the handler caps it at
/// the ring's size anyway, so `?limit=99999999999999999999` asks for the whole
/// ring. Read as plain `usize` it was a 400 instead: a request the spec calls
/// valid, rejected, which is what SEC-API-FUZZ reports as ST202. Anything that
/// is not a run of ASCII digits is still a 400.
fn saturating_limit<'de, D>(d: D) -> Result<Option<usize>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let Some(s) = Option::<String>::deserialize(d)? else {
        return Ok(None);
    };
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(serde::de::Error::custom(format!(
            "limit must be a non-negative integer, got {s:?}"
        )));
    }
    Ok(Some(s.parse::<usize>().unwrap_or(usize::MAX)))
}

/// `GET /api/slowlog` — the most recent queries past `SLOW_QUERY_MS`, newest
/// first (#2079). `limit` defaults to, and is capped at, the ring's size.
///
/// `samyama_slow_queries_total` said slow queries happened; this says which,
/// without access to the server's stderr.
pub async fn slowlog_handler(Query(params): Query<SlowlogParams>) -> impl IntoResponse {
    use crate::query::slowlog;
    let limit = params.limit.unwrap_or(slowlog::max_len()).min(slowlog::max_len());
    Json(json!({
        "len": slowlog::len(),
        "max_len": slowlog::max_len(),
        "entries": slowlog::recent(limit),
    }))
}

/// `DELETE /api/slowlog` — empty the ring; reports how many entries it held.
pub async fn slowlog_reset_handler() -> impl IntoResponse {
    Json(json!({ "cleared": crate::query::slowlog::reset() }))
}

/// `GET /api/algorithms/running` — every graph algorithm call in progress, with
/// how far it has got (ALGO-12, #1693).
///
/// `phase` says what `done` of `total` counts: nodes read into the algorithm's
/// graph view, then the algorithm's own iterations or sweeps. Answered without
/// the store lock, so it answers while the algorithm it reports on holds it.
pub async fn running_algorithms_handler() -> impl IntoResponse {
    Json(json!({ "running": crate::query::running::list() }))
}

/// `POST /api/algorithms/running/{id}/cancel` — stop one algorithm call.
///
/// 202: the call stops at its next progress report and its query fails with
/// `Query cancelled: ...`; the server, the store and every other query carry
/// on. 404: no call with that id is running -- it never existed or has
/// already ended, and either way there is nothing to stop.
///
/// The id is read as text, as `POST /optimize/solve/{id}/cancel` reads its
/// own. A `Path<u64>` answered `-1`, `abc` or a number past `u64::MAX` with
/// axum's plain-text 400, which the spec does not document; none of them can
/// name a running call, so each gets the same JSON 404 as an id that has
/// ended.
pub async fn cancel_running_algorithm_handler(
    axum::extract::Path(raw): axum::extract::Path<String>,
) -> impl IntoResponse {
    let id = raw.parse::<u64>().ok();
    if let Some(id) = id.filter(|&id| crate::query::running::cancel(id)) {
        (StatusCode::ACCEPTED, Json(json!({ "id": id, "cancel_requested": true })))
    } else {
        let id = id.map_or(raw, |id| id.to_string());
        (
            StatusCode::NOT_FOUND,
            Json(json!({
                "error": format!(
                    "no algorithm call {id} is running; GET /api/algorithms/running lists the ones that are"
                )
            })),
        )
    }
}

/// Handler for graph schema introspection
/// How many nodes of a label `/api/schema` reads to work out which properties
/// it has. A property graph lets two nodes of a label carry different keys, so
/// this is a sample; `properties_sampled_from` in the response reports how big
/// it was, because a partial answer that looks complete is worse than one that
/// says so.
/// A node's labels as a sorted list.
///
/// Labels are held in a `HashSet`, so iterating one and serialising the result
/// makes the response depend on hash order -- the same node came back as
/// `["Employee","Person"]` on one call and `["Person","Employee"]` on the next
/// (#1353). Sorted is deterministic and matches what Cypher's `labels()`
/// already returns.
pub fn sorted_label_strs(labels: &std::collections::HashSet<crate::graph::Label>) -> Vec<String> {
    let mut v: Vec<String> = labels.iter().map(|l| l.as_str().to_string()).collect();
    v.sort_unstable();
    v
}

pub(crate) const SCHEMA_PROPERTY_SAMPLE: usize = 1000;

/// `GET /api/schema` query string.
#[derive(Deserialize, Default)]
pub struct SchemaQuery {
    /// Describe this named subgraph instead of the whole graph (#337).
    #[serde(default)]
    pub subgraph: Option<String>,
}

pub async fn schema_handler(
    State(state): State<AppState>,
    query: Option<Query<SchemaQuery>>,
) -> axum::response::Response {
    let store_guard = crate::store_lock::read(&state.store).await;
    if let Some(name) = query.and_then(|Query(q)| q.subgraph) {
        return crate::http::subgraphs::subgraph_schema_response(&store_guard, &name);
    }

    let total_nodes = store_guard.node_count();
    let total_edges = store_guard.edge_count();

    // Build node types: counts from label_index, property types from a bounded
    // sample of nodes per label.
    //
    // This used to read **one** node, taken with `.iter().next()` over a hash
    // set -- so it was an arbitrary node, not the first one. Two consequences,
    // both of which reached the client as fact: a property that node happened
    // not to carry was reported as absent for the whole label, and the same
    // graph answered differently on successive calls. `properties_sampled_from`
    // is reported beside the property map so a caller can tell a complete
    // answer from a partial one instead of assuming.
    let mut labels_sorted = store_guard.all_labels();
    labels_sorted.sort_by_key(|l| l.as_str().to_string());
    let mut node_types = Vec::new();
    for label in labels_sorted {
        let count = store_guard.label_node_count(label);
        let mut properties = BTreeMap::new();

        let sample_ids: Vec<_> = store_guard
            .label_index_ids(label)
            .map(|ids| ids.iter().take(SCHEMA_PROPERTY_SAMPLE).collect())
            .unwrap_or_default();
        let sampled = sample_ids.len();
        for sample_id in sample_ids {
            // Merged, not `node.properties`: a snapshot-imported graph keeps
            // its properties in the columnar store and its row maps are
            // empty, so reading the row reported "this label has no
            // properties" for every published `.sgsnap` (#554).
            if store_guard.get_node(sample_id).is_some() {
                for (key, val) in &store_guard.node_properties_merged(sample_id) {
                    let prop_type = match val {
                        PropertyValue::String(_) => "String",
                        PropertyValue::Integer(_) => "Integer",
                        PropertyValue::Float(_) => "Float",
                        PropertyValue::Boolean(_) => "Boolean",
                        PropertyValue::Vector(_) => "Vector",
                        _ => "Unknown",
                    };
                    properties.insert(key.clone(), prop_type.to_string());
                }
            }
        }

        node_types.push(json!({
            "label": label.as_str(),
            "count": count,
            "properties": properties,
            "properties_sampled_from": sampled,
        }));
    }

    // Build edge types: use catalog triple stats for source/target labels (O(1))
    let catalog = store_guard.catalog();
    let triple_stats = catalog.all_triple_stats();

    let mut edge_source_targets: BTreeMap<String, (BTreeSet<String>, BTreeSet<String>)> =
        BTreeMap::new();
    for (pattern, _stats) in triple_stats {
        let entry = edge_source_targets
            .entry(pattern.edge_type.as_str().to_string())
            .or_insert_with(|| (BTreeSet::new(), BTreeSet::new()));
        entry.0.insert(pattern.source_label.as_str().to_string());
        entry.1.insert(pattern.target_label.as_str().to_string());
    }

    // Sorted for the same reason as the labels: an unordered response is a
    // response no client can diff and no recorded corpus can defend (API-16).
    let mut edge_types_sorted = store_guard.all_edge_types();
    edge_types_sorted.sort_by_key(|t| t.as_str().to_string());
    let mut edge_types = Vec::new();
    for edge_type in edge_types_sorted {
        let count = store_guard.edge_type_count(edge_type);
        let (source_labels, target_labels) = edge_source_targets
            .get(edge_type.as_str())
            .cloned()
            .unwrap_or_default();

        edge_types.push(json!({
            "type": edge_type.as_str(),
            "count": count,
            "source_labels": source_labels.into_iter().collect::<Vec<_>>(),
            "target_labels": target_labels.into_iter().collect::<Vec<_>>(),
        }));
    }

    let index_list = store_guard.property_index.list_indexes();
    let indexes: Vec<_> = index_list
        .iter()
        .map(|(l, p)| json!({ "label": l.as_str(), "property": p, "type": "BTREE" }))
        .collect();

    let constraint_list = store_guard.property_index.list_constraints();
    let constraints: Vec<_> = constraint_list
        .iter()
        .map(|(l, p)| json!({ "label": l.as_str(), "property": p, "type": "UNIQUE" }))
        .collect();

    let avg_out_degree = if total_nodes > 0 {
        total_edges as f64 / total_nodes as f64
    } else {
        0.0
    };

    Json(json!({
        "node_types": node_types,
        "edge_types": edge_types,
        "indexes": indexes,
        "constraints": constraints,
        "statistics": {
            "total_nodes": total_nodes,
            "total_edges": total_edges,
            "avg_out_degree": avg_out_degree,
        }
    }))
    .into_response()
}

/// Request for sampling a subgraph for visualization
#[derive(Deserialize)]
pub struct SampleRequest {
    /// Maximum number of nodes to return (default: 200)
    #[serde(default = "default_max_nodes")]
    pub max_nodes: usize,
    /// Optional: only include these labels (empty = all)
    #[serde(default)]
    pub labels: Vec<String>,
    /// Tenant/graph name
    #[serde(default = "default_graph")]
    pub graph: String,
}

fn default_max_nodes() -> usize {
    200
}

/// Handler for subgraph sampling — returns a representative subset for visualization
pub async fn sample_handler(
    State(state): State<AppState>,
    Json(payload): Json<SampleRequest>,
) -> impl IntoResponse {
    let store_guard = crate::store_lock::read(&state.store).await;
    let max_nodes = payload.max_nodes.min(1000); // Cap at 1000

    // Determine which labels to sample
    let all_labels = store_guard.all_labels();
    let target_labels: Vec<&crate::graph::Label> = if payload.labels.is_empty() {
        all_labels
    } else {
        let label_set: std::collections::HashSet<&str> =
            payload.labels.iter().map(|s| s.as_str()).collect();
        all_labels
            .into_iter()
            .filter(|l| label_set.contains(l.as_str()))
            .collect()
    };

    // Calculate total nodes across target labels
    let total: usize = target_labels
        .iter()
        .map(|l| store_guard.label_node_count(l))
        .sum();
    if total == 0 {
        return Json(json!({ "nodes": [], "edges": [], "total_nodes": 0, "total_edges": 0 }));
    }

    // Proportionally sample nodes per label
    let mut sampled_ids: std::collections::HashSet<crate::graph::NodeId> =
        std::collections::HashSet::new();
    let mut node_list = Vec::new();

    for label in &target_labels {
        let count = store_guard.label_node_count(label);
        let sample_size = ((max_nodes as f64 * count as f64 / total as f64).ceil() as usize)
            .max(1)
            .min(count);
        let nodes = store_guard.get_nodes_by_label(label);

        // Sample evenly across the label's nodes using stride
        let stride = if nodes.len() <= sample_size {
            1
        } else {
            nodes.len() / sample_size
        };
        let mut taken = 0;
        for (i, node) in nodes.iter().enumerate() {
            if taken >= sample_size {
                break;
            }
            if i % stride == 0 {
                sampled_ids.insert(node.id);

                // Merged, not `node.properties`: an imported graph's row
                // maps are empty and every node came back with `{}` and a
                // numeric name (#554).
                let merged = store_guard.node_properties_merged(node.id);
                let mut props = serde_json::Map::new();
                for (k, v) in &merged {
                    props.insert(
                        k.clone(),
                        match v {
                            PropertyValue::String(s) => json!(s),
                            PropertyValue::Integer(i) => json!(i),
                            PropertyValue::Float(f) => json!(f),
                            PropertyValue::Boolean(b) => json!(b),
                            PropertyValue::Null => json!(null),
                            _ => json!(v.to_string()),
                        },
                    );
                }

                // Determine node name (first string property, or id)
                let name = ["name", "title", "label"]
                    .iter()
                    .find_map(|k| match merged.get(*k) {
                        Some(PropertyValue::String(s)) => Some(s.clone()),
                        _ => None,
                    })
                    .unwrap_or_else(|| format!("{}", node.id.as_u64()));

                node_list.push(json!({
                    "id": node.id.as_u64(),
                    "label": label.as_str(),
                    "name": name,
                    "properties": props,
                }));
                taken += 1;
            }
        }
    }

    // Find edges between sampled nodes
    let mut edge_list = Vec::new();
    for edge_type in store_guard.all_edge_types() {
        for edge in store_guard.get_edges_by_type(edge_type) {
            if sampled_ids.contains(&edge.source) && sampled_ids.contains(&edge.target) {
                let mut props = serde_json::Map::new();
                for (k, v) in &edge.properties {
                    props.insert(
                        k.clone(),
                        match v {
                            PropertyValue::String(s) => json!(s),
                            PropertyValue::Integer(i) => json!(i),
                            PropertyValue::Float(f) => json!(f),
                            PropertyValue::Boolean(b) => json!(b),
                            _ => json!(v.to_string()),
                        },
                    );
                }
                edge_list.push(json!({
                    "id": edge.id.as_u64(),
                    "source": edge.source.as_u64(),
                    "target": edge.target.as_u64(),
                    "type": edge_type.as_str(),
                    "properties": props,
                }));
            }
        }
    }

    Json(json!({
        "nodes": node_list,
        "edges": edge_list,
        "total_nodes": total,
        "total_edges": store_guard.edge_count(),
        "sampled_nodes": node_list.len(),
        "sampled_edges": edge_list.len(),
    }))
}

/// A CSV cell as the property value it most plausibly is.
///
/// `None` for an empty cell: an empty field leaves the property unset rather
/// than setting it to null. That is not what `LOAD CSV` does in other engines
/// and it is kept deliberately: changing it would silently alter the shape of
/// every node existing callers already import.
fn csv_cell_value(value: &str) -> Option<PropertyValue> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(if let Ok(int_val) = trimmed.parse::<i64>() {
        PropertyValue::Integer(int_val)
    } else if let Ok(float_val) = trimmed.parse::<f64>() {
        PropertyValue::Float(float_val)
    } else if trimmed.eq_ignore_ascii_case("true") {
        PropertyValue::Boolean(true)
    } else if trimmed.eq_ignore_ascii_case("false") {
        PropertyValue::Boolean(false)
    } else {
        PropertyValue::String(trimmed.to_string())
    })
}

/// A JSON scalar as a property value; `None` for anything that is not one.
fn json_scalar_value(val: &serde_json::Value) -> Option<PropertyValue> {
    match val {
        serde_json::Value::String(s) => Some(PropertyValue::String(s.clone())),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(PropertyValue::Integer(i))
            } else {
                n.as_f64().map(PropertyValue::Float)
            }
        }
        serde_json::Value::Bool(b) => Some(PropertyValue::Boolean(*b)),
        _ => None,
    }
}

/// A JSON value as an imported property (#2047).
///
/// `Ok(None)` for `null`, which leaves the property unset as it always has.
/// A list of scalars is a list property -- an embedding among them, which the
/// store hands to any vector index on that label and key. Anything else is an
/// error naming what was wrong: this used to be `None` too, so an `embedding`
/// list was dropped from every node and the import still answered `ok`.
fn json_property_value(val: &serde_json::Value) -> Result<Option<PropertyValue>, String> {
    match val {
        serde_json::Value::Null => Ok(None),
        serde_json::Value::Array(items) => items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                json_scalar_value(item).ok_or_else(|| {
                    format!(
                        "element {i} of the list is {}; a list property holds \
                         strings, numbers or booleans",
                        json_kind(item)
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|v| Some(PropertyValue::Array(v))),
        serde_json::Value::Object(_) => Err(
            "a map is not a property value; a property is a scalar or a list of scalars"
                .to_string(),
        ),
        scalar => Ok(json_scalar_value(scalar)),
    }
}

fn json_kind(val: &serde_json::Value) -> &'static str {
    match val {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "a boolean",
        serde_json::Value::Number(_) => "a number",
        serde_json::Value::String(_) => "a string",
        serde_json::Value::Array(_) => "a list",
        serde_json::Value::Object(_) => "a map",
    }
}

/// Why `value` cannot be imported as `label.key`, when a vector index covers
/// that property and the value is not a vector of the index's dimensions.
///
/// The store indexes a vector without reporting a mismatch -- a wrong-length
/// embedding is stored on the node and left out of the index -- so the import
/// checks first, while it can still refuse the whole request.
fn vector_import_mismatch(
    store: &crate::graph::GraphStore,
    label: &str,
    key: &str,
    value: &PropertyValue,
) -> Option<String> {
    let index = store.vector_index.get_index(label, key)?;
    let dimensions = index.read().ok()?.dimensions();
    match value.to_vector() {
        Some(v) if v.len() == dimensions => None,
        Some(v) => Some(format!(
            "the vector index on :{label}({key}) has {dimensions} dimensions; \
             this vector has {}",
            v.len()
        )),
        None => Some(format!(
            "the vector index on :{label}({key}) holds lists of {dimensions} numbers; \
             this value is not one"
        )),
    }
}

/// The text an endpoint key is matched on.
///
/// CSV node import stores `101` as an integer and an edge file carries it as
/// the text `101`, so endpoints are matched on a rendering both sides share
/// rather than on the typed value; otherwise every numeric key would miss.
fn endpoint_key_text(v: &PropertyValue) -> Option<String> {
    match v {
        PropertyValue::String(s) => Some(s.clone()),
        PropertyValue::Integer(i) => Some(i.to_string()),
        PropertyValue::Float(f) => Some(f.to_string()),
        PropertyValue::Boolean(b) => Some(b.to_string()),
        _ => None,
    }
}

/// Refuse an import aimed at a graph the caller may not address, or that this
/// build does not serve, or `None` to proceed (#336).
///
/// Both import handlers accepted a `graph` and then wrote to the one store this
/// build has, while `mutate` persisted the rows under the *named* tenant -- so
/// an import "into tenant B" was visible in the default graph and recorded on
/// disk as B's. The same stance `/api/query` takes (#366): a loud refusal, not
/// a silent merge. A credential bound to a tenant is held to it first, as on
/// `/api/query` (#1328).
fn refuse_import_graph(
    subject: &Option<Extension<Subject>>,
    graph: &str,
) -> Option<axum::response::Response> {
    if let Some(Extension(Subject(user))) = subject {
        if let Err(e) = user.authorize_graph(graph) {
            return Some((StatusCode::FORBIDDEN, Json(json!({ "error": e }))).into_response());
        }
    }
    reject_foreign_graph(graph)
}

/// `node` (the default, and the only mode before #336) or `edge`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ImportMode {
    Node,
    Edge,
}

fn parse_import_mode(s: &str) -> Result<ImportMode, axum::response::Response> {
    match s.trim().to_ascii_lowercase().as_str() {
        "" | "node" | "nodes" => Ok(ImportMode::Node),
        "edge" | "edges" => Ok(ImportMode::Edge),
        other => Err((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": format!("unknown import_mode '{other}'; use 'node' or 'edge'")
            })),
        )
            .into_response()),
    }
}

/// How an edge import finds its endpoints (#336).
#[derive(Default, Clone, PartialEq)]
struct EdgeImportSpec {
    source_label: String,
    source_key_col: String,
    target_label: String,
    target_key_col: String,
    edge_type: String,
    /// The node property the source key is matched against, when it is not
    /// named the same as its column -- which it cannot be for an edge between
    /// two nodes of one label keyed on one property (`(:P {id})-->(:P {id})`),
    /// since a file cannot have two columns called `id`.
    source_key_prop: String,
    target_key_prop: String,
}

impl EdgeImportSpec {
    fn source_prop(&self) -> &str {
        if self.source_key_prop.trim().is_empty() {
            self.source_key_col.trim()
        } else {
            self.source_key_prop.trim()
        }
    }

    fn target_prop(&self) -> &str {
        if self.target_key_prop.trim().is_empty() {
            self.target_key_col.trim()
        } else {
            self.target_key_prop.trim()
        }
    }

    /// Every field but the two `*_key_prop`s is required: an edge import that guessed a label or a key
    /// would connect whatever happened to match.
    fn validate(&self) -> Result<(), axum::response::Response> {
        let missing: Vec<&str> = [
            ("source_label", &self.source_label),
            ("source_key_col", &self.source_key_col),
            ("target_label", &self.target_label),
            ("target_key_col", &self.target_key_col),
            ("edge_type", &self.edge_type),
        ]
        .iter()
        .filter(|(_, v)| v.trim().is_empty())
        .map(|(k, _)| *k)
        .collect();
        if missing.is_empty() {
            return Ok(());
        }
        Err((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": format!("edge import is missing: {}", missing.join(", ")),
            })),
        )
            .into_response())
    }
}

/// One edge to create. A key is `None` when the record had no usable value.
struct EdgeRow {
    source: Option<String>,
    target: Option<String>,
    props: Vec<(String, PropertyValue)>,
}

#[derive(Default, Serialize)]
struct EdgeImportStats {
    processed: usize,
    created: usize,
    skipped: usize,
    failed: usize,
    missing_sources: usize,
    missing_targets: usize,
    ambiguous: usize,
    /// How many batches a CSV import was written in (#336). A JSON import is
    /// one document written at once, and reports none.
    #[serde(skip_serializing_if = "Option::is_none")]
    batches: Option<usize>,
    /// The first few problems, each naming its record. Capped so a file of a
    /// million dangling rows does not produce a response of the same size.
    errors: Vec<String>,
}

const MAX_REPORTED_ERRORS: usize = 20;

impl EdgeImportStats {
    fn note(&mut self, msg: String) {
        if self.errors.len() < MAX_REPORTED_ERRORS {
            self.errors.push(msg);
        }
    }
}

type EndpointIndex = HashMap<String, Vec<crate::graph::NodeId>>;

/// `key text -> nodes` for every node of `label`, built once per import.
///
/// One pass over the label rather than a scan per record: the issue's case is
/// tens of millions of edges, and a per-row scan is quadratic in that.
fn endpoint_index(store: &crate::graph::GraphStore, label: &str, key: &str) -> EndpointIndex {
    let mut index = EndpointIndex::new();
    for node in store.get_nodes_by_label(&label.into()) {
        if let Some(k) = store
            .node_property(node.id, key)
            .as_ref()
            .and_then(endpoint_key_text)
        {
            index.entry(k).or_default().push(node.id);
        }
    }
    index
}

/// `Ok` for exactly one match; `Err(true)` for several, `Err(false)` for none.
fn resolve_endpoint(
    index: &EndpointIndex,
    key: &Option<String>,
) -> Result<crate::graph::NodeId, bool> {
    match key.as_ref().and_then(|k| index.get(k)) {
        Some(ids) if ids.len() == 1 => Ok(ids[0]),
        Some(_) => Err(true),
        None => Err(false),
    }
}

/// A resolved edge: source, target and the properties to set on it.
type ResolvedEdge = (
    crate::graph::NodeId,
    crate::graph::NodeId,
    Vec<(String, PropertyValue)>,
);

/// The endpoint indexes an edge import resolves against, built once per import.
struct EdgeEndpoints {
    sources: EndpointIndex,
    /// `None` when both ends are one label keyed on one property.
    targets: Option<EndpointIndex>,
}

impl EdgeEndpoints {
    fn new(store: &crate::graph::GraphStore, spec: &EdgeImportSpec) -> Self {
        let sources = endpoint_index(store, &spec.source_label, spec.source_prop());
        let targets =
            if spec.source_label == spec.target_label && spec.source_prop() == spec.target_prop() {
                None
            } else {
                Some(endpoint_index(
                    store,
                    &spec.target_label,
                    spec.target_prop(),
                ))
            };
        Self { sources, targets }
    }

    /// The rows of `rows` whose endpoints each match exactly one node. Every
    /// other row is counted in `stats` and named by its record number, which
    /// starts at `first_record` so a file read in batches numbers them as one.
    fn resolve(
        &self,
        spec: &EdgeImportSpec,
        rows: Vec<EdgeRow>,
        first_record: usize,
        stats: &mut EdgeImportStats,
    ) -> Vec<ResolvedEdge> {
        let targets = self.targets.as_ref().unwrap_or(&self.sources);
        let mut resolved = Vec::with_capacity(rows.len());
        for (i, row) in rows.into_iter().enumerate() {
            stats.processed += 1;
            let record = first_record + i;
            let src = resolve_endpoint(&self.sources, &row.source);
            let tgt = resolve_endpoint(targets, &row.target);
            if let (Ok(s), Ok(t)) = (src, tgt) {
                resolved.push((s, t, row.props));
                continue;
            }
            stats.skipped += 1;
            for (is_source, res, label, key) in [
                (true, src, &spec.source_label, &row.source),
                (false, tgt, &spec.target_label, &row.target),
            ] {
                let end = if is_source { "source" } else { "target" };
                match res {
                    Ok(_) => {}
                    Err(true) => {
                        stats.ambiguous += 1;
                        stats.note(format!(
                            "record {record}: {end} key {key:?} matches more than one :{label}"
                        ));
                    }
                    Err(false) => {
                        if is_source {
                            stats.missing_sources += 1;
                        } else {
                            stats.missing_targets += 1;
                        }
                        stats.note(format!(
                            "record {record}: no :{label} with {end} key {key:?}"
                        ));
                    }
                }
            }
        }
        resolved
    }
}

/// Write edges whose endpoints are already resolved, recording each one
/// created in `created`.
fn write_edges(
    store: &mut crate::graph::GraphStore,
    spec: &EdgeImportSpec,
    resolved: Vec<ResolvedEdge>,
    stats: &mut EdgeImportStats,
    created: &mut Vec<crate::graph::EdgeId>,
) {
    for (s, t, props) in resolved {
        match store.create_edge(s, t, spec.edge_type.as_str()) {
            Ok(edge_id) => {
                for (k, v) in props {
                    let _ = store.set_edge_property(edge_id, k, v);
                }
                created.push(edge_id);
                stats.created += 1;
            }
            Err(e) => {
                stats.failed += 1;
                stats.note(format!("{e}"));
            }
        }
    }
}

/// Create the edges `rows` describe, or none of them.
///
/// Every endpoint is resolved before the first edge is written. With `strict`
/// (the default) a record whose source or target is missing, or matches more
/// than one node, refuses the whole file -- the stance the node import takes on
/// a ragged row. Without it such records are skipped and counted. Either way no
/// edge is created with a dangling endpoint (#1143).
fn import_edges(
    store: &mut crate::graph::GraphStore,
    spec: &EdgeImportSpec,
    rows: Vec<EdgeRow>,
    strict: bool,
) -> Result<EdgeImportStats, EdgeImportStats> {
    let mut stats = EdgeImportStats::default();
    let resolved = EdgeEndpoints::new(store, spec).resolve(spec, rows, 1, &mut stats);
    if strict && stats.skipped > 0 {
        return Err(stats);
    }
    write_edges(store, spec, resolved, &mut stats, &mut Vec::new());
    Ok(stats)
}

/// The response for an edge import, success or refusal alike.
fn edge_import_response(
    graph: &str,
    spec: &EdgeImportSpec,
    strict: bool,
    outcome: Result<EdgeImportStats, EdgeImportStats>,
) -> axum::response::Response {
    let (status, ok, stats) = match outcome {
        Ok(s) => (StatusCode::OK, true, s),
        Err(s) => (StatusCode::BAD_REQUEST, false, s),
    };
    let mut body = json!({
        "status": if ok { "ok" } else { "error" },
        "graph": graph,
        "import_mode": "edge",
        "edge_type": spec.edge_type,
        "strict": strict,
    });
    if let (Some(obj), Ok(serde_json::Value::Object(s))) =
        (body.as_object_mut(), serde_json::to_value(&stats))
    {
        obj.extend(s);
    }
    if !ok {
        body["error"] = json!(format!(
            "{} of {} records have a missing or ambiguous endpoint; nothing was imported \
             (send strict=false to skip them instead)",
            stats.skipped, stats.processed
        ));
    }
    (status, Json(body)).into_response()
}

fn parse_bool_field(s: &str) -> bool {
    !matches!(
        s.trim().to_ascii_lowercase().as_str(),
        "false" | "0" | "no" | "off"
    )
}

/// Rows written per store lock when the form names no `batch_size` (#336).
const DEFAULT_IMPORT_BATCH_ROWS: usize = 5000;

/// A multipart read failure, answered with its cause (#336).
///
/// These used to end the field loop with `Err(_) => break`, so an upload past
/// the body limit or cut off in transit was reported as "No file field".
/// `MultipartError`'s `Display` says only that multipart parsing failed; the
/// cause is its `body_text`. 413 when the body passed the route's limit, 400
/// for anything else: a body that cannot be read is the request's fault.
fn multipart_refusal(
    context: &str,
    e: axum::extract::multipart::MultipartError,
) -> axum::response::Response {
    multipart_refusal_hinted(
        context,
        e,
        "the upload is larger than this server accepts for an import; \
         see --import-max-bytes",
    )
}

/// [`multipart_refusal`] for a route whose body limit is not the one
/// `--import-max-bytes` sets: `too_large` is the hint a 413 carries (#1596).
fn multipart_refusal_hinted(
    context: &str,
    e: axum::extract::multipart::MultipartError,
    too_large: &str,
) -> axum::response::Response {
    let (status, hint) = if e.status() == StatusCode::PAYLOAD_TOO_LARGE {
        (StatusCode::PAYLOAD_TOO_LARGE, format!(" ({too_large})"))
    } else {
        (StatusCode::BAD_REQUEST, String::new())
    };
    (
        status,
        Json(json!({ "error": format!("{context}: {}{hint}", e.body_text()) })),
    )
        .into_response()
}

/// A multipart read failure on `/api/snapshot/import`, whose body limit is
/// [`SNAPSHOT_IMPORT_BODY_LIMIT`](crate::http::server::SNAPSHOT_IMPORT_BODY_LIMIT)
/// and not `--import-max-bytes` (#1596).
fn snapshot_multipart_refusal(
    context: &str,
    e: axum::extract::multipart::MultipartError,
) -> axum::response::Response {
    let gib = crate::http::server::SNAPSHOT_IMPORT_BODY_LIMIT >> 30;
    multipart_refusal_hinted(
        context,
        e,
        &format!(
            "the snapshot is larger than this server accepts; /api/snapshot/import \
             takes at most {gib} GiB, and no flag raises it"
        ),
    )
}

/// An RFC 4180 reader fed one upload chunk at a time (#336).
///
/// `csv::Reader` pulls from a blocking `Read`, and a multipart field is an async
/// stream, so the file used to be read whole with `field.text()` before any of
/// it was parsed. This drives the parser `csv` is built on, `csv_core`, with
/// each chunk as it arrives; a record split across two chunks is carried in
/// `out`. It enforces what the `csv::Reader` did: the first record is the
/// header, and every record has as many fields as the header (#1105).
struct CsvChunkReader {
    core: csv_core::Reader,
    out: Vec<u8>,
    ends: Vec<usize>,
    outlen: usize,
    endlen: usize,
    headers: Option<Vec<String>>,
    rows: usize,
}

impl CsvChunkReader {
    fn new(delimiter: u8) -> Self {
        Self {
            core: csv_core::ReaderBuilder::new().delimiter(delimiter).build(),
            out: vec![0; 4096],
            ends: vec![0; 64],
            outlen: 0,
            endlen: 0,
            headers: None,
            rows: 0,
        }
    }

    /// Parse `input`, appending each complete data record to `rows`. An empty
    /// `input` is the end of the file, and flushes a last record that has no
    /// line terminator.
    fn feed(&mut self, mut input: &[u8], rows: &mut Vec<csv::StringRecord>) -> Result<(), String> {
        use csv_core::ReadRecordResult;
        let eof = input.is_empty();
        loop {
            let (res, nin, nout, nend) = self.core.read_record(
                input,
                &mut self.out[self.outlen..],
                &mut self.ends[self.endlen..],
            );
            input = &input[nin..];
            self.outlen += nout;
            self.endlen += nend;
            match res {
                ReadRecordResult::InputEmpty | ReadRecordResult::End => return Ok(()),
                ReadRecordResult::OutputFull => {
                    let n = self.out.len();
                    self.out.resize(n * 2, 0);
                }
                ReadRecordResult::OutputEndsFull => {
                    let n = self.ends.len();
                    self.ends.resize(n * 2, 0);
                }
                ReadRecordResult::Record => self.finish_record(eof, rows)?,
            }
        }
    }

    fn finish_record(
        &mut self,
        eof: bool,
        rows: &mut Vec<csv::StringRecord>,
    ) -> Result<(), String> {
        let (n, len) = (self.endlen, self.outlen);
        self.endlen = 0;
        self.outlen = 0;
        if self.headers.is_some() {
            self.rows += 1;
        }
        // The line the record ends on. `line()` has counted the terminator of
        // a record that had one; the last record of a file need not.
        let line = self.core.line() - u64::from(!eof);
        let at = match self.headers {
            None => "CSV header".to_string(),
            Some(_) => format!("CSV row {} (line {line})", self.rows),
        };
        let mut record = csv::StringRecord::with_capacity(len, n);
        let mut start = 0;
        for (i, &end) in self.ends[..n].iter().enumerate() {
            let field = std::str::from_utf8(&self.out[start..end])
                .map_err(|_| format!("{at}: field {} is not valid UTF-8", i + 1))?;
            record.push_field(field);
            start = end;
        }
        match &self.headers {
            // `csv_core` strips a byte-order mark only when its first input
            // holds all three bytes of it, and a chunk need not.
            None => {
                self.headers = Some(
                    record
                        .iter()
                        .enumerate()
                        .map(|(i, h)| {
                            let h = if i == 0 {
                                h.trim_start_matches('\u{feff}')
                            } else {
                                h
                            };
                            h.trim().to_string()
                        })
                        .collect(),
                )
            }
            Some(h) if record.len() != h.len() => {
                return Err(format!(
                    "{at}: found record with {} fields, but the header has {}",
                    record.len(),
                    h.len()
                ))
            }
            Some(_) => rows.push(record),
        }
        Ok(())
    }
}

/// The CSV import's form fields other than `file`.
#[derive(Clone, PartialEq)]
struct CsvImportForm {
    label: String,
    delimiter: u8,
    graph: String,
    import_mode: String,
    spec: EdgeImportSpec,
    strict: bool,
    batch_size: String,
}

impl Default for CsvImportForm {
    fn default() -> Self {
        Self {
            label: String::new(),
            delimiter: b',',
            graph: "default".to_string(),
            import_mode: String::new(),
            spec: EdgeImportSpec::default(),
            strict: true,
            batch_size: String::new(),
        }
    }
}

impl CsvImportForm {
    /// Record a field; `false` when the import does not read one of that name.
    fn set(&mut self, name: &str, text: String) -> bool {
        match name {
            "label" => self.label = text,
            // Accepted and ignored, as it always was in effect: the map it
            // keyed was built and then dropped.
            "id_column" => {}
            "delimiter" => {
                if let Some(&ch) = text.as_bytes().first() {
                    self.delimiter = ch;
                }
            }
            "graph" => self.graph = text,
            "import_mode" => self.import_mode = text,
            "source_label" => self.spec.source_label = text,
            "source_key_col" => self.spec.source_key_col = text,
            "target_label" => self.spec.target_label = text,
            "target_key_col" => self.spec.target_key_col = text,
            "edge_type" => self.spec.edge_type = text,
            "source_key_prop" => self.spec.source_key_prop = text,
            "target_key_prop" => self.spec.target_key_prop = text,
            "strict" => self.strict = parse_bool_field(&text),
            "batch_size" => self.batch_size = text,
            _ => return false,
        }
        true
    }

    /// The mode and batch size to import with, or why the form cannot be.
    // `Response` as the error, as in `parse_import_mode` and `validate`, which
    // this passes on.
    #[allow(clippy::result_large_err)]
    fn check(
        &self,
        subject: &Option<Extension<Subject>>,
    ) -> Result<(ImportMode, usize), axum::response::Response> {
        if let Some(refusal) = refuse_import_graph(subject, &self.graph) {
            return Err(refusal);
        }
        let mode = parse_import_mode(&self.import_mode)?;
        match mode {
            ImportMode::Node if self.label.is_empty() => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "Missing 'label' field" })),
                )
                    .into_response());
            }
            ImportMode::Edge => self.spec.validate()?,
            _ => {}
        }
        let batch = match self.batch_size.trim() {
            "" => DEFAULT_IMPORT_BATCH_ROWS,
            s => match s.parse::<usize>() {
                Ok(n) if n > 0 => n,
                _ => {
                    return Err((
                        StatusCode::BAD_REQUEST,
                        Json(json!({
                            "error": format!("batch_size must be a positive integer, got {s:?}")
                        })),
                    )
                        .into_response())
                }
            },
        };
        Ok((mode, batch))
    }
}

/// What an import has written, so a refusal after the first batch can take it
/// back out.
#[derive(Default)]
struct ImportWrites {
    nodes: Vec<crate::graph::NodeId>,
    edges: Vec<crate::graph::EdgeId>,
}

/// Delete what an import wrote before it was refused (#336).
///
/// A CSV upload is applied a batch at a time, so a ragged row, a quota breach or
/// a late form field can be found after earlier batches are in the store. The
/// import was whole-file-or-nothing when the file was read into memory first
/// (#1105, #1483), and a caller that retries a refused file relies on that, so
/// the batches already written are removed. Readers could see them in between;
/// what a refused import cannot do is leave them behind.
async fn undo_import(state: &AppState, graph: &str, writes: ImportWrites) {
    if writes.nodes.is_empty() && writes.edges.is_empty() {
        return;
    }
    state
        .mutate(graph, |store| {
            for id in writes.edges.into_iter().rev() {
                let _ = store.delete_edge(id);
            }
            for id in writes.nodes.into_iter().rev() {
                let _ = store.delete_node(graph, id);
            }
        })
        .await;
}

/// An edge import's per-file state, carried across batches.
struct CsvEdgeState {
    src_idx: usize,
    tgt_idx: usize,
    endpoints: EdgeEndpoints,
    stats: EdgeImportStats,
    /// A strict import has met a bad endpoint: nothing more is written, and the
    /// rest of the file is only read so the refusal can count all of it.
    refused: bool,
}

/// One CSV upload being applied, batch by batch.
struct CsvImport<'a> {
    state: &'a AppState,
    form: &'a CsvImportForm,
    mode: ImportMode,
    batch: usize,
    headers: Option<Vec<String>>,
    edge: Option<CsvEdgeState>,
    processed: usize,
    batches: usize,
    writes: ImportWrites,
}

/// Where a CSV import reads its file from.
enum CsvSource<'r, 'f> {
    /// The upload itself, as it arrives: every field the import reads came
    /// before the file.
    Field(&'r mut axum::extract::multipart::Field<'f>),
    /// The copy [`spool_csv`] made of it, because the form was not complete
    /// when the file arrived.
    Spool(tokio::fs::File),
}

impl CsvSource<'_, '_> {
    async fn next_chunk(&mut self) -> Result<Option<bytes::Bytes>, axum::response::Response> {
        match self {
            CsvSource::Field(field) => field
                .chunk()
                .await
                .map_err(|e| multipart_refusal("Failed to read file", e)),
            CsvSource::Spool(file) => {
                use tokio::io::AsyncReadExt;
                let mut buf = vec![0u8; 64 * 1024];
                let n = file.read(&mut buf).await.map_err(spool_error)?;
                buf.truncate(n);
                Ok((n > 0).then(|| bytes::Bytes::from(buf)))
            }
        }
    }
}

fn spool_error(e: std::io::Error) -> axum::response::Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": format!("could not spool the upload to disk: {e}") })),
    )
        .into_response()
}

#[cfg(test)]
thread_local! {
    /// Every spool file this thread created, so a test can check each was removed.
    static SPOOLED: std::cell::RefCell<Vec<std::path::PathBuf>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Copy the `file` field to a temporary file, chunk by chunk (#336).
///
/// For a form whose fields follow the file -- which is the order the
/// TypeScript SDK has always sent -- the file cannot be parsed as it arrives,
/// since its label or delimiter is not known yet. It is copied to disk and
/// imported once the form has ended, so memory stays bounded either way; the
/// body limit bounds the copy. The file is removed when the returned handle is
/// dropped, whatever the outcome.
async fn spool_csv(
    field: &mut axum::extract::multipart::Field<'_>,
) -> Result<tempfile::NamedTempFile, axum::response::Response> {
    use tokio::io::AsyncWriteExt;
    let spool = tempfile::Builder::new()
        .prefix("samyama-csv-import-")
        .tempfile()
        .map_err(spool_error)?;
    #[cfg(test)]
    SPOOLED.with(|s| s.borrow_mut().push(spool.path().to_path_buf()));
    let mut out = tokio::fs::File::from_std(spool.reopen().map_err(spool_error)?);
    while let Some(chunk) = field
        .chunk()
        .await
        .map_err(|e| multipart_refusal("Failed to read file", e))?
    {
        out.write_all(&chunk).await.map_err(spool_error)?;
    }
    out.flush().await.map_err(spool_error)?;
    Ok(spool)
}

/// What the `file` field of a CSV import became.
enum CsvFile {
    /// Imported as it arrived, with the form as it stood then. Boxed: it
    /// holds a response and a form, and the spool is a handle.
    Imported(Box<(CsvImported, CsvImportForm)>),
    /// Copied to disk, to import once the rest of the form has arrived.
    Spooled(tempfile::NamedTempFile),
}

/// A CSV import that has been written, and what it wrote.
struct CsvImported {
    graph: String,
    writes: ImportWrites,
    response: axum::response::Response,
}

impl<'a> CsvImport<'a> {
    /// Read the file from `source` into the store. On a refusal whatever was
    /// already written has been taken back out.
    async fn run(
        state: &'a AppState,
        form: &'a CsvImportForm,
        mode: ImportMode,
        batch: usize,
        source: CsvSource<'_, '_>,
    ) -> Result<CsvImported, axum::response::Response> {
        let mut import = CsvImport {
            state,
            form,
            mode,
            batch,
            headers: None,
            edge: None,
            processed: 0,
            batches: 0,
            writes: ImportWrites::default(),
        };
        let outcome = match import.read(source).await {
            // A strict edge import that met a bad endpoint read to the end
            // only to count the file; it is still a refusal.
            Ok(()) if import.edge.as_ref().is_some_and(|e| e.refused) => Err(import.finish()),
            Ok(()) => Ok(import.finish()),
            Err(r) => Err(r),
        };
        match outcome {
            Ok(response) => Ok(CsvImported {
                graph: form.graph.clone(),
                writes: import.writes,
                response,
            }),
            Err(r) => {
                undo_import(state, &form.graph, import.writes).await;
                Err(r)
            }
        }
    }

    async fn read(
        &mut self,
        mut source: CsvSource<'_, '_>,
    ) -> Result<(), axum::response::Response> {
        // A parse error is answered as the whole-file reader answered it.
        let parse_error = |e: String| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": e, "nodes_created": 0 })),
            )
                .into_response()
        };
        let mut reader = CsvChunkReader::new(self.form.delimiter);
        let mut pending: Vec<csv::StringRecord> = Vec::new();
        while let Some(chunk) = source.next_chunk().await? {
            reader.feed(&chunk, &mut pending).map_err(parse_error)?;
            self.flush(&reader, &mut pending, false).await?;
        }
        reader.feed(&[], &mut pending).map_err(parse_error)?;
        self.flush(&reader, &mut pending, true).await
    }

    /// Apply every full batch in `pending`, and at end of file the rest.
    async fn flush(
        &mut self,
        reader: &CsvChunkReader,
        pending: &mut Vec<csv::StringRecord>,
        eof: bool,
    ) -> Result<(), axum::response::Response> {
        if self.headers.is_none() {
            match &reader.headers {
                Some(h) if !h.is_empty() => self.prepare(h.clone()).await?,
                _ if eof => {
                    return Err((
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "error": "Empty CSV file" })),
                    )
                        .into_response())
                }
                _ => return Ok(()),
            }
        }
        while pending.len() >= self.batch || (eof && !pending.is_empty()) {
            let n = pending.len().min(self.batch);
            let rows: Vec<csv::StringRecord> = pending.drain(..n).collect();
            self.apply(rows).await?;
        }
        Ok(())
    }

    /// Take the header; for an edge import, find its key columns and index the
    /// endpoints once for the whole file.
    async fn prepare(&mut self, headers: Vec<String>) -> Result<(), axum::response::Response> {
        if self.mode == ImportMode::Edge {
            let spec = &self.form.spec;
            let col = |name: &str| headers.iter().position(|h| h == name.trim());
            let (Some(src_idx), Some(tgt_idx)) =
                (col(&spec.source_key_col), col(&spec.target_key_col))
            else {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "error": format!(
                            "the CSV header {:?} must name both source_key_col '{}' and \
                             target_key_col '{}'",
                            headers, spec.source_key_col, spec.target_key_col
                        ),
                    })),
                )
                    .into_response());
            };
            let endpoints = EdgeEndpoints::new(&*crate::store_lock::read(&self.state.store).await, spec);
            self.edge = Some(CsvEdgeState {
                src_idx,
                tgt_idx,
                endpoints,
                stats: EdgeImportStats::default(),
                refused: false,
            });
        }
        self.headers = Some(headers);
        Ok(())
    }

    async fn apply(
        &mut self,
        rows: Vec<csv::StringRecord>,
    ) -> Result<(), axum::response::Response> {
        let graph = self.form.graph.as_str();
        let headers = self.headers.as_deref().unwrap_or_default();
        self.batches += 1;
        self.processed += rows.len();

        if let Some(edge) = self.edge.as_mut() {
            // Before resolution, and counting every row, as when the file was
            // checked whole: the quota answer does not depend on the graph.
            if !edge.refused {
                if let Some(e) = self.state.quota_refuses(graph, 0, rows.len() as u64) {
                    return Err((
                        StatusCode::TOO_MANY_REQUESTS,
                        Json(json!({ "error": e, "created": 0 })),
                    )
                        .into_response());
                }
            }
            let (src_idx, tgt_idx) = (edge.src_idx, edge.tgt_idx);
            let key = |r: &csv::StringRecord, i: usize| {
                r.get(i)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            };
            let rows: Vec<EdgeRow> = rows
                .iter()
                .map(|r| EdgeRow {
                    source: key(r, src_idx),
                    target: key(r, tgt_idx),
                    props: headers
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| *i != src_idx && *i != tgt_idx)
                        .filter_map(|(i, h)| {
                            r.get(i).and_then(csv_cell_value).map(|v| (h.clone(), v))
                        })
                        .collect(),
                })
                .collect();
            let first = edge.stats.processed + 1;
            let resolved = edge
                .endpoints
                .resolve(&self.form.spec, rows, first, &mut edge.stats);
            if self.form.strict && edge.stats.skipped > 0 {
                edge.refused = true;
            }
            if !edge.refused {
                let (spec, stats, created) =
                    (&self.form.spec, &mut edge.stats, &mut self.writes.edges);
                self.state
                    .mutate(graph, |store| {
                        write_edges(store, spec, resolved, stats, created)
                    })
                    .await;
            }
            return Ok(());
        }

        // The quota is asked per batch, with the rows of the batches before
        // this one already counted as used; a breach takes those back out
        // (#1483).
        if let Some(e) = self.state.quota_refuses(graph, rows.len() as u64, 0) {
            return Err((
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({ "error": e, "nodes_created": 0 })),
            )
                .into_response());
        }
        let (label, created) = (self.form.label.as_str(), &mut self.writes.nodes);
        self.state
            .mutate(graph, |store_guard| {
                for record in &rows {
                    let node_id = store_guard.create_node(label);
                    created.push(node_id);

                    // Collected first, then written through `set_node_property`
                    // (#1505). Setting them on the `&mut Node` from `get_node_mut`
                    // maintains nothing: the full-text index is updated from
                    // `apply_property_set_readback`, which only the setter runs, so
                    // a corpus imported here was searchable by `MATCH` and returned
                    // nothing from `db.index.fulltext.queryNodes` — no error, no
                    // warning. The two-step exists because `get_node_mut` borrows
                    // the store mutably and `set_node_property` needs it again.
                    let props: Vec<(String, PropertyValue)> = headers
                        .iter()
                        .enumerate()
                        .filter_map(|(i, header)| {
                            record
                                .get(i)
                                .and_then(csv_cell_value)
                                .map(|v| (header.to_string(), v))
                        })
                        .collect();
                    for (k, v) in props {
                        let _ = store_guard.set_node_property(graph, node_id, k, v);
                    }
                }
            })
            .await;
        Ok(())
    }

    /// The response for a file read to its end.
    fn finish(&mut self) -> axum::response::Response {
        let form = self.form;
        if let Some(edge) = self.edge.as_mut() {
            let mut stats = std::mem::take(&mut edge.stats);
            stats.batches = Some(self.batches);
            let outcome = if edge.refused {
                // What the earlier batches wrote is about to be removed.
                stats.created = 0;
                Err(stats)
            } else {
                Ok(stats)
            };
            return edge_import_response(&form.graph, &form.spec, form.strict, outcome);
        }
        Json(json!({
            "status": "ok",
            "import_mode": "node",
            "nodes_created": self.writes.nodes.len(),
            "processed": self.processed,
            "batches": self.batches,
            "label": form.label,
            "graph": form.graph,
            "columns": self.headers,
        }))
        .into_response()
    }
}

/// Handler for CSV file upload and import
///
/// `import_mode=node` (the default) creates one `label` node per row.
/// `import_mode=edge` creates one `edge_type` relationship per row, from the
/// `source_label` node whose `source_key_col` property (or `source_key_prop`,
/// if given) equals that column's value to the `target_label` node matched the
/// same way; the remaining columns become the relationship's properties (#336).
///
/// The file is parsed and written `batch_size` rows (default 5000) at a time,
/// so an upload is not held in memory whole (#336). When every field it needs
/// came before `file`, it is parsed as it arrives; otherwise it is copied to a
/// temporary file and imported from there once the form has ended, so the
/// fields may come in any order.
pub async fn import_csv_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    mut multipart: Multipart,
) -> impl IntoResponse {
    let mut form = CsvImportForm::default();
    let mut file: Option<CsvFile> = None;
    let mut second_file = false;
    // The first field read after a file that was already imported.
    let mut late: Option<String> = None;

    let refusal = loop {
        let mut field = match multipart.next_field().await {
            Ok(Some(field)) => field,
            Ok(None) => break None,
            Err(e) => break Some(multipart_refusal("Failed to read multipart request", e)),
        };
        let name = field.name().unwrap_or("").to_string();
        if name == "file" {
            if file.is_some() {
                second_file = true;
                continue;
            }
            file = Some(match form.check(&subject) {
                // A refused import has already taken back what it wrote.
                Ok((mode, batch)) => {
                    let source = CsvSource::Field(&mut field);
                    match CsvImport::run(&state, &form, mode, batch, source).await {
                        Ok(done) => CsvFile::Imported(Box::new((done, form.clone()))),
                        Err(r) => return r,
                    }
                }
                // The field the form lacks may yet arrive.
                Err(_) => match spool_csv(&mut field).await {
                    Ok(spool) => CsvFile::Spooled(spool),
                    Err(r) => return r,
                },
            });
            continue;
        }
        let text = match field.text().await {
            Ok(text) => text,
            Err(e) => {
                break Some(multipart_refusal(
                    &format!("Failed to read field '{name}'"),
                    e,
                ))
            }
        };
        if form.set(&name, text) && matches!(file, Some(CsvFile::Imported(..))) {
            late.get_or_insert(name);
        }
    };

    let refusal = refusal.or_else(|| {
        let error = if second_file {
            "more than one 'file' field; send one file per import".to_string()
        } else {
            // The file was imported with the fields sent before it, and a field
            // after it would have read it differently -- a delimiter or graph
            // sent late. Rare: it needs the required fields before the file and
            // an optional one after it. Refused, and the import taken back out,
            // rather than kept under settings the caller did not ask for.
            match (&file, &late) {
                (Some(CsvFile::Imported(done)), Some(name)) if done.1 != form => format!(
                    "'{name}' was sent after 'file' had been imported with the fields \
                     before it, and would change how it is read; send it before 'file'"
                ),
                _ => return None,
            }
        };
        Some((StatusCode::BAD_REQUEST, Json(json!({ "error": error }))).into_response())
    });
    match (refusal, file) {
        (Some(refusal), Some(CsvFile::Imported(done))) => {
            let (done, _) = *done;
            undo_import(&state, &done.graph, done.writes).await;
            refusal
        }
        // A spool is removed as it goes out of scope, here and below.
        (Some(refusal), _) => refusal,
        (None, Some(CsvFile::Imported(done))) => done.0.response,
        (None, Some(CsvFile::Spooled(spool))) => {
            let (mode, batch) = match form.check(&subject) {
                Ok(checked) => checked,
                Err(r) => return r,
            };
            let source = match tokio::fs::File::open(spool.path()).await {
                Ok(f) => CsvSource::Spool(f),
                Err(e) => return spool_error(e),
            };
            match CsvImport::run(&state, &form, mode, batch, source).await {
                Ok(done) => done.response,
                Err(r) => r,
            }
        }
        (None, None) => {
            // The graph and mode refusals come before the missing file, as
            // they always have; a missing label does not.
            if let Some(r) = refuse_import_graph(&subject, &form.graph) {
                return r;
            }
            if let Err(r) = parse_import_mode(&form.import_mode) {
                return r;
            }
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "No file field in multipart request" })),
            )
                .into_response()
        }
    }
}

/// Request for JSON import
///
/// `import_mode: "node"` (the default) takes `label` and `nodes`;
/// `import_mode: "edge"` takes `edges` plus the same endpoint fields as the CSV
/// edge import (#336).
#[derive(Deserialize)]
pub struct JsonImportRequest {
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub nodes: Vec<serde_json::Value>,
    #[serde(default = "default_graph")]
    pub graph: String,
    #[serde(default)]
    pub import_mode: String,
    #[serde(default)]
    pub edges: Vec<serde_json::Value>,
    #[serde(default)]
    pub source_label: String,
    #[serde(default)]
    pub source_key_col: String,
    #[serde(default)]
    pub target_label: String,
    #[serde(default)]
    pub target_key_col: String,
    #[serde(default)]
    pub edge_type: String,
    #[serde(default)]
    pub source_key_prop: String,
    #[serde(default)]
    pub target_key_prop: String,
    #[serde(default)]
    pub strict: Option<bool>,
}

/// Handler for JSON node and edge import
pub async fn import_json_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Json(payload): Json<JsonImportRequest>,
) -> impl IntoResponse {
    if let Some(refusal) = refuse_import_graph(&subject, &payload.graph) {
        return refusal;
    }
    let mode = match parse_import_mode(&payload.import_mode) {
        Ok(m) => m,
        Err(r) => return r,
    };

    if mode == ImportMode::Edge {
        let spec = EdgeImportSpec {
            source_label: payload.source_label.clone(),
            source_key_col: payload.source_key_col.clone(),
            target_label: payload.target_label.clone(),
            target_key_col: payload.target_key_col.clone(),
            edge_type: payload.edge_type.clone(),
            source_key_prop: payload.source_key_prop.clone(),
            target_key_prop: payload.target_key_prop.clone(),
        };
        if let Err(r) = spec.validate() {
            return r;
        }
        let strict = payload.strict.unwrap_or(true);
        if let Some(e) = state.quota_refuses(&payload.graph, 0, payload.edges.len() as u64) {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({ "error": e, "created": 0 })),
            )
                .into_response();
        }
        let key = |obj: Option<&serde_json::Map<String, serde_json::Value>>, k: &str| {
            obj.and_then(|o| o.get(k))
                .and_then(json_scalar_value)
                .as_ref()
                .and_then(endpoint_key_text)
        };
        // A property that cannot be imported refuses the request before
        // anything is written, as it does for nodes below (#2047).
        let rows: Result<Vec<EdgeRow>, String> = payload
            .edges
            .iter()
            .enumerate()
            .map(|(i, e)| {
                let obj = e.as_object();
                let mut props = Vec::new();
                for (k, v) in obj.into_iter().flatten() {
                    if k.as_str() == spec.source_key_col || k.as_str() == spec.target_key_col {
                        continue;
                    }
                    if let Some(v) = json_property_value(v)
                        .map_err(|e| format!("edge {i}, property `{k}`: {e}"))?
                    {
                        props.push((k.clone(), v));
                    }
                }
                Ok(EdgeRow {
                    source: key(obj, &spec.source_key_col),
                    target: key(obj, &spec.target_key_col),
                    props,
                })
            })
            .collect();
        let rows = match rows {
            Ok(rows) => rows,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": e, "created": 0 })),
                )
                    .into_response()
            }
        };
        let outcome = state
            .mutate(&payload.graph, |store| {
                import_edges(store, &spec, rows, strict)
            })
            .await;
        return edge_import_response(&payload.graph, &spec, strict, outcome);
    }

    if payload.label.is_empty() {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Missing 'label' field" })),
        )
            .into_response();
    }

    if let Some(e) = state.quota_refuses(&payload.graph, payload.nodes.len() as u64, 0) {
        return (
            axum::http::StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "error": e, "nodes_created": 0 })),
        )
            .into_response();
    }

    // Every property is converted before any node is created, so a value that
    // cannot be imported refuses the request with nothing written, rather than
    // being left off the node it belonged to (#2047).
    let mut rows: Vec<Vec<(String, PropertyValue)>> = Vec::with_capacity(payload.nodes.len());
    for (i, node_json) in payload.nodes.iter().enumerate() {
        let mut props = Vec::new();
        for (k, v) in node_json.as_object().into_iter().flatten() {
            match json_property_value(v) {
                Ok(Some(v)) => props.push((k.clone(), v)),
                Ok(None) => {}
                Err(e) => {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({
                            "error": format!("node {i}, property `{k}`: {e}"),
                            "nodes_created": 0,
                        })),
                    )
                        .into_response()
                }
            }
        }
        rows.push(props);
    }

    // What the store reports per property. A uniqueness violation is the
    // case that reaches here; it used to be discarded with `let _`.
    const REPORTED_ERRORS: usize = 20;
    let outcome = state
        .mutate(&payload.graph, |store_guard| {
            // Checked against the store under the write lock, before the
            // first node, so an index created between the check and the
            // write cannot slip a mismatch past it.
            for (i, props) in rows.iter().enumerate() {
                for (k, v) in props {
                    if let Some(e) = vector_import_mismatch(store_guard, &payload.label, k, v) {
                        return Err(format!("node {i}, property `{k}`: {e}"));
                    }
                }
            }
            let mut count = 0usize;
            let mut failed = 0usize;
            let mut errors: Vec<String> = Vec::new();
            for (i, props) in rows.into_iter().enumerate() {
                let node_id = store_guard.create_node(payload.label.as_str());

                // Through `set_node_property`, not the `&mut Node` (#1505) —
                // see the CSV handler above for why.
                for (k, v) in props {
                    if let Err(e) = store_guard.set_node_property(&payload.graph, node_id, k.clone(), v) {
                        failed += 1;
                        if errors.len() < REPORTED_ERRORS {
                            errors.push(format!("node {i}, property `{k}`: {e}"));
                        }
                    }
                }
                count += 1;
            }
            Ok((count, failed, errors))
        })
        .await;

    let (count, failed, errors) = match outcome {
        Ok(o) => o,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": e, "nodes_created": 0 })),
            )
                .into_response()
        }
    };

    let mut body = json!({
        "status": if failed == 0 { "ok" } else { "partial" },
        "import_mode": "node",
        "nodes_created": count,
        "label": payload.label,
        "graph": payload.graph,
    });
    if failed > 0 {
        body["properties_not_written"] = json!(failed);
        body["errors"] = json!(errors);
    }
    Json(body).into_response()
}

// ==================== Snapshot Handlers ====================

/// Query parameters of `POST /api/snapshot/export`.
#[derive(Debug, Default, Deserialize)]
pub struct SnapshotExportParams {
    /// The `.sgsnap` version to write: 2 (gzip JSON lines, the default) or 3
    /// (Parquet, #1099).
    #[serde(default)]
    pub version: Option<u32>,
    /// Write agent memory too, for a full backup (#2242). Off by default:
    /// memory can hold personal data and is left out of an ordinary export.
    #[serde(default)]
    pub include_agent_memory: bool,
}

/// POST /api/snapshot/export — export a .sgsnap snapshot
///
/// Agent memory is left out unless `?include_agent_memory=true` (#2242); the
/// loss header and the file's own `dropped` list say how much was left out.
pub async fn export_snapshot_handler(
    State(state): State<AppState>,
    params: Result<Query<SnapshotExportParams>, axum::extract::rejection::QueryRejection>,
) -> impl IntoResponse {
    // A value that is not a boolean is refused by name, as JSON, rather than
    // read as "no" and handed back an export that silently lacks the memory.
    let params = match params {
        Ok(Query(p)) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("invalid export parameters: {}", e.body_text()) })),
            )
                .into_response()
        }
    };
    let opts = crate::snapshot::WriteOptions {
        version: params.version.unwrap_or(crate::snapshot::format::SNAPSHOT_VERSION),
        include_agent_memory: params.include_agent_memory,
        ..Default::default()
    };
    if !crate::snapshot::WRITABLE_VERSIONS.contains(&opts.version) {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("version is 2 or 3, not {}", opts.version) })),
        )
            .into_response();
    }
    // v3 is Parquet; a build without `arrow` (the Edge build, #1623) refuses
    // it by name, as it does Parquet export and import.
    #[cfg(not(feature = "arrow"))]
    if opts.version == crate::snapshot::v3::VERSION {
        return (
            axum::http::StatusCode::NOT_IMPLEMENTED,
            Json(json!({ "error": "snapshot version 3 (Parquet) is not in this build: it was built without the `arrow` feature, as the Edge build is; export version 2, or use a build with default features" })),
        )
            .into_response();
    }
    let store_guard = crate::store_lock::read(&state.store).await;
    let loaded_catalog = state
        .query_catalogs
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .get(&default_graph())
        .map(|c| c.catalog.clone());

    let mut buf = Vec::new();
    // Encrypted when a key is configured (REL-09). The filename below says so
    // too, because a `.sgsnap` an operator cannot open without a key should not
    // be indistinguishable from one they can. When the graph has a loaded query
    // catalog, it is embedded in `header.catalog` (#2680) so export -> import
    // preserves data, icons and queries in one file.
    let exported = match &state.snapshot_key {
        None => crate::snapshot::export_tenant_with_options_and_catalog(
            &store_guard,
            &mut buf,
            &opts,
            loaded_catalog.as_ref(),
        ),
        Some(k) => crate::snapshot::export_tenant_encrypted_with_options_and_catalog(
            &store_guard,
            &mut buf,
            k,
            &opts,
            loaded_catalog.as_ref(),
        ),
    };
    match exported {
        Ok(stats) => {
            // The loss report rides on a header as well as inside the file
            // (INT-06). The body is the snapshot, so there is nowhere else to
            // put it for a client that is streaming the download to disk and
            // will not parse the gzip to find out what it did not get.
            let losses = serde_json::to_string(&stats.dropped).unwrap_or_else(|_| "[]".to_string());
            (
                axum::http::StatusCode::OK,
                [
                    (
                        axum::http::header::CONTENT_TYPE,
                        "application/octet-stream".to_string(),
                    ),
                    (
                        axum::http::header::CONTENT_DISPOSITION,
                        if state.snapshot_key.is_some() {
                            "attachment; filename=\"snapshot.sgsnap.enc\"".to_string()
                        } else {
                            "attachment; filename=\"snapshot.sgsnap\"".to_string()
                        },
                    ),
                    (
                        axum::http::HeaderName::from_static("x-samyama-export-dropped"),
                        losses,
                    ),
                ],
                buf,
            )
                .into_response()
        }
        Err(e) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

/// Query parameters for snapshot import
#[derive(Deserialize, Default)]
pub struct SnapshotImportParams {
    /// Comma-separated property keys for cross-KG entity deduplication.
    /// e.g. ?dedup_key=name,go_id
    #[serde(default)]
    pub dedup_key: Option<String>,
    /// Explicitly permit merges despite conflicting declared identifiers.
    #[serde(default)]
    pub dedup_allow_conflicts: bool,
    #[serde(default)]
    pub merge_edges: crate::snapshot::MergeEdges,
    /// Record each merge on the node it merged into, so
    /// `POST /api/snapshot/unmerge` can undo it (#1796). On unless
    /// `merge_provenance=false`.
    #[serde(default = "merge_provenance_default")]
    pub merge_provenance: bool,
    /// Replace the graph's reference data with this snapshot instead of adding
    /// it, matching nodes on this property (#2217). Nodes with none of the
    /// snapshot's labels are local data and are left alone.
    #[serde(default)]
    pub replace_key: Option<String>,
}

fn merge_provenance_default() -> bool {
    true
}

/// POST /api/snapshot/unmerge — undo the most recent dedup merge into a node
/// (KG-10, #1796).
///
/// The body names the node: `{"node_id": 7}`, or properties it carries,
/// `{"name": "Pregabalin"}`. Only nodes with a merge record are candidates, so
/// a property selector finds the merged node and not the one that never took
/// part. More than one candidate is refused with their ids rather than
/// guessed at.
pub async fn unmerge_handler(
    State(state): State<AppState>,
    Json(body): Json<serde_json::Value>,
) -> axum::response::Response {
    use crate::snapshot::unmerge::{self, UnmergeError};
    let Some(fields) = body.as_object() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "the body must be an object: {\"node_id\": 7} or {\"name\": \"...\"}" })),
        )
            .into_response();
    };
    let by_id = match fields.get("node_id") {
        None => None,
        // `7.0` is an integer to JSON Schema, so it is one here too.
        Some(v) => match v
            .as_u64()
            .or_else(|| v.as_f64().filter(|f| f.fract() == 0.0 && *f >= 0.0 && *f < u64::MAX as f64).map(|f| f as u64))
        {
            Some(id) => Some(id),
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "`node_id` must be a non-negative integer" })),
                )
                    .into_response()
            }
        },
    };
    let selector: crate::graph::property::PropertyMap = fields
        .iter()
        .filter(|(k, _)| k.as_str() != "node_id")
        .map(|(k, v)| (k.clone(), crate::snapshot::codec::json_to_property(v)))
        .collect();
    if by_id.is_none() && selector.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "name the node: `node_id`, or properties it carries" })),
        )
            .into_response();
    }

    let outcome = state
        .mutate(&default_graph(), |store| {
            let target = match by_id {
                Some(id) => crate::graph::NodeId::new(id),
                None => {
                    let found = unmerge::merged_nodes_matching(store, &selector);
                    match found.as_slice() {
                        [one] => *one,
                        [] => return Err((StatusCode::NOT_FOUND, json!({
                            "error": "no merged node carries those properties",
                        }))),
                        many => return Err((StatusCode::CONFLICT, json!({
                            "error": "more than one merged node carries those properties; name one by `node_id`",
                            "node_ids": many.iter().map(|n| n.as_u64()).collect::<Vec<_>>(),
                        }))),
                    }
                }
            };
            unmerge::unmerge(store, target).map_err(|e| {
                let status = match e {
                    UnmergeError::NodeNotFound(_) | UnmergeError::NotMerged(_) => StatusCode::NOT_FOUND,
                    UnmergeError::CorruptRecord { .. } => StatusCode::UNPROCESSABLE_ENTITY,
                    UnmergeError::Refused(_) => StatusCode::CONFLICT,
                };
                (status, json!({ "error": e.to_string() }))
            })
        })
        .await;
    match outcome {
        Ok(report) => (StatusCode::OK, Json(json!({ "status": "ok", "unmerged": report }))).into_response(),
        Err((status, body)) => (status, Json(body)).into_response(),
    }
}

/// `POST /api/snapshot/import?replace_key=<key>`: swap the graph's reference
/// data for the uploaded snapshot's (#2217).
///
/// The file is read whole into a scratch store first, with no lock held, so a
/// truncated, corrupt or wrongly keyed upload is refused while queries keep
/// running and the graph is untouched. Only the swap itself takes the write
/// lock, and it lands whole or not at all.
async fn replace_reference_from_upload(
    state: &AppState,
    data: &[u8],
    key: &str,
) -> axum::response::Response {
    let mut incoming = crate::graph::GraphStore::new();
    if let Err(e) = crate::snapshot::import_tenant_maybe_encrypted(
        &mut incoming,
        std::io::Cursor::new(data),
        state.snapshot_key.as_deref(),
    ) {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("the snapshot could not be read, nothing was replaced: {e}") })),
        )
            .into_response();
    }

    let mut store_guard = crate::store_lock::write(&state.store).await;
    if state.persistence.is_some() {
        store_guard.enable_write_log();
    }
    let admission = state
        .persistence
        .as_ref()
        .and_then(|pm| pm.write_admission(&default_graph()))
        .map(|mut a| {
            a.nodes_used = a.nodes_used.max(store_guard.node_count() as u64);
            a.edges_used = a.edges_used.max(store_guard.edge_count() as u64);
            a
        });
    let replaced = store_guard.with_write_admission(admission, |store| {
        crate::snapshot::replace::replace_reference(store, &incoming, key)
    });
    let journal = if state.persistence.is_some() {
        store_guard.take_write_log()
    } else {
        Vec::new()
    };
    let stats = match replaced {
        Ok(stats) => stats,
        Err(e) => {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("nothing was replaced: {e}") })),
            )
                .into_response()
        }
    };
    if let Some(pm) = &state.persistence {
        if let Err(e) = pm.apply_mutations(&default_graph(), &store_guard, &journal) {
            crate::persistence::health::mark_degraded(e.to_string());
            return (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({
                    "error": format!(
                        "the reference data was replaced but could not be saved, \
                         so it will not survive a restart: {e}"
                    ),
                })),
            )
                .into_response();
        }
    }
    Json(json!({
        "status": "ok",
        "replaced_on": key,
        "nodes_updated": stats.nodes_updated,
        "nodes_added": stats.nodes_added,
        "nodes_removed": stats.nodes_removed,
        "edges_removed": stats.edges_removed,
        "edges_added": stats.edges_added,
        "local_edges_cut": stats.local_edges_cut,
    }))
    .into_response()
}

/// POST /api/snapshot/import — import a .sgsnap snapshot
/// Optional query param: ?dedup_key=name,go_id (comma-separated)
pub async fn restore_snapshot_handler(
    State(state): State<AppState>,
    Query(params): Query<SnapshotImportParams>,
    mut multipart: Multipart,
) -> impl IntoResponse {
    // Read the snapshot file from multipart, and the optional `.sgqueries`
    // sidecar the header links to (#2026).
    let mut snapshot_data: Option<Vec<u8>> = None;
    let mut queries_data: Option<Vec<u8>> = None;

    // A read error used to end this loop as the end of the form would, so an
    // upload past the body limit or cut off in transit was answered "No file
    // field" (#1596).
    loop {
        let field = match multipart.next_field().await {
            Ok(Some(field)) => field,
            Ok(None) => break,
            Err(e) => return snapshot_multipart_refusal("Failed to read multipart request", e),
        };
        match field.name().unwrap_or("") {
            "file" => match field.bytes().await {
                Ok(bytes) => snapshot_data = Some(bytes.to_vec()),
                Err(e) => return snapshot_multipart_refusal("Failed to read file", e),
            },
            "queries" => match field.bytes().await {
                Ok(bytes) => queries_data = Some(bytes.to_vec()),
                Err(e) => return snapshot_multipart_refusal("Failed to read queries", e),
            },
            _ => {}
        }
    }

    let data = match snapshot_data {
        Some(d) => d,
        None => {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                Json(json!({ "error": "No file field in multipart request" })),
            )
                .into_response()
        }
    };

    if let Some(key) = params.replace_key.as_deref() {
        if params.dedup_key.is_some() {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                Json(json!({ "error": "replace_key and dedup_key cannot be combined: a replace matches on its own key" })),
            )
                .into_response();
        }
        return replace_reference_from_upload(&state, &data, key).await;
    }

    // #1495: a file whose header declares more than the quota allows is
    // refused whole, before any of it is written. This is only the early
    // answer. The header is whatever the uploader wrote, so a header declaring
    // zero over a body of millions passes it; the limit itself is the
    // admission installed around the import below, which every row is charged
    // against.
    //
    // A header that cannot be read is left to the import below to report: the
    // peek's checks are a subset of the import's, so anything that fails here
    // fails there too, and nothing is written either way.
    let peeked = crate::snapshot::peek_header_maybe_encrypted(
        std::io::Cursor::new(&data),
        state.snapshot_key.as_deref(),
    )
    .ok();
    let queries_link = peeked.as_ref().and_then(|h| h.queries.clone());
    let embedded_raw = peeked.as_ref().and_then(|h| h.catalog.clone());

    // An embedded catalog (#2680) is validated with the exact same checks and
    // size limit as `POST /api/queries/import` before anything is written to
    // the graph. If a `queries` multipart part is also uploaded alongside an
    // embedded catalog and differs from it, refuse with 409 `catalog_mismatch`
    // and write nothing, just as for a linked sidecar.
    let embedded_catalog = match embedded_raw {
        None => None,
        Some(cat) => {
            let bytes = match crate::snapshot::verify::embedded_catalog_bytes(&cat) {
                Ok(b) => b,
                Err(e) => {
                    return super::queries::refusal(
                        axum::http::StatusCode::BAD_REQUEST,
                        "invalid_catalog",
                        e,
                        Default::default(),
                    )
                }
            };
            let validated = match super::queries::parse_catalog(&bytes) {
                Ok(c) => c,
                Err(e) => {
                    return super::queries::refusal(
                        axum::http::StatusCode::BAD_REQUEST,
                        "invalid_catalog",
                        e,
                        Default::default(),
                    )
                }
            };
            if let Some(uploaded) = &queries_data {
                if let Err((expected, got, msg)) =
                    crate::snapshot::verify::check_embedded_catalog(&validated, uploaded)
                {
                    return super::queries::refusal(
                        axum::http::StatusCode::CONFLICT,
                        "catalog_mismatch",
                        msg,
                        [
                            ("expected".to_string(), json!(expected)),
                            ("got".to_string(), json!(got)),
                        ]
                        .into_iter()
                        .collect(),
                    );
                }
            }
            Some((bytes, validated))
        }
    };

    // A sidecar is checked, and parsed, before anything is written: a catalog
    // that is not the one the header names answers questions about some other
    // graph, and refusing it after the import would leave the data replaced
    // and the catalog gone.
    let sidecar = if embedded_catalog.is_some() {
        None
    } else {
        match (&queries_data, &queries_link) {
            (None, _) => None,
            (Some(_), None) => {
                return super::queries::refusal(
                    axum::http::StatusCode::CONFLICT,
                    "catalog_mismatch",
                    "a `queries` part was sent, but this snapshot's header links no catalog, \
                     so there is nothing to check it against"
                        .into(),
                    [("expected".to_string(), serde_json::Value::Null)]
                        .into_iter()
                        .collect(),
                )
            }
            (Some(bytes), Some(link)) => {
                if let Err(e) = crate::snapshot::verify::check_queries_ref(link, bytes) {
                    return super::queries::refusal(
                        axum::http::StatusCode::CONFLICT,
                        "catalog_mismatch",
                        e,
                        [
                            ("expected".to_string(), json!(link.sha256)),
                            (
                                "got".to_string(),
                                json!(crate::snapshot::verify::queries_sha256(bytes)),
                            ),
                        ]
                        .into_iter()
                        .collect(),
                    );
                }
                match super::queries::parse_catalog(bytes) {
                    Ok(c) => Some((bytes, c)),
                    Err(e) => {
                        return super::queries::refusal(
                            axum::http::StatusCode::BAD_REQUEST,
                            "invalid_catalog",
                            e,
                            Default::default(),
                        )
                    }
                }
            }
        }
    };

    if let Some(header) = &peeked {
        if let Some(e) =
            state.quota_refuses(&default_graph(), header.node_count, header.edge_count)
        {
            return (
                axum::http::StatusCode::TOO_MANY_REQUESTS,
                Json(json!({ "error": e, "nodes_imported": 0, "edges_imported": 0 })),
            )
                .into_response();
        }
    }

    // Persistence (#2348): with a persistence layer the import is journalled
    // like any other write -- every node and edge it creates or merges is
    // written to RocksDB before the reply, and a restart recovers it with the
    // rest of the graph.
    //
    // It used to skip the journal and keep the snapshot bytes under
    // `data_path/snapshots` instead, replayed at boot only when RocksDB
    // recovered nothing, so a server that also had ordinary writes lost the
    // import on restart. The side file is still written when there is no
    // persistence layer, the one case where replaying it is all there is.
    let mut store_guard = crate::store_lock::write(&state.store).await;
    if state.persistence.is_some() {
        store_guard.enable_write_log();
    }

    // The ceiling every row of the import is charged against. The import takes
    // the store lock itself rather than going through `AppState::mutate`, so
    // nothing else installs one, and without it a body longer than its header
    // was unbounded.
    //
    // "Used" is the larger of the quota counter and what the store holds.
    // Imports made before #2348 were not journalled, so the counter never
    // learnt of their rows; taken alone it would let each upload start again
    // from the count before the last one.
    let admission = state
        .persistence
        .as_ref()
        .and_then(|pm| pm.write_admission(&default_graph()))
        .map(|mut a| {
            a.nodes_used = a.nodes_used.max(store_guard.node_count() as u64);
            a.edges_used = a.edges_used.max(store_guard.edge_count() as u64);
            a
        });

    let cursor = std::io::Cursor::new(&data);
    let dedup_keys: Vec<String> = params
        .dedup_key
        .map(|s| {
            s.split(',')
                .map(|k| k.trim().to_string())
                .filter(|k| !k.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let dedup_key_refs: Vec<&str> = dedup_keys.iter().map(|s| s.as_str()).collect();

    // Sniffs the file: an encrypted snapshot needs the key, a plaintext one is
    // read exactly as before. Dedup keys are not threaded through the encrypted
    // path yet and are refused rather than silently ignored.
    let imported = store_guard.with_write_admission(admission, |store| {
        if crate::snapshot::encryption::looks_encrypted(&data) {
            match state.snapshot_key.as_deref() {
                None => Err(
                    "this snapshot is encrypted and the server has no --snapshot-key".into(),
                ),
                Some(_) if !dedup_key_refs.is_empty() => Err(
                    "deduplication on an encrypted snapshot is not supported yet".into(),
                ),
                Some(k) => crate::snapshot::import_tenant_maybe_encrypted(store, cursor, Some(k)),
            }
        } else {
            crate::snapshot::import_tenant_with_merge_options(
                store,
                cursor,
                &dedup_key_refs,
                params.dedup_allow_conflicts,
                params.merge_edges,
                params.merge_provenance,
            )
        }
    });
    // Drained whatever happened: a failed import has been rolled back, and
    // its entries name rows that are no longer there.
    let journal = if state.persistence.is_some() {
        store_guard.take_write_log()
    } else {
        Vec::new()
    };
    match imported {
        Ok(stats) => {
            // HA-08: without a persistence layer, keep the snapshot atomically
            // (tmp → fsync → rename → marker) so it survives a restart.
            // Crash-before-marker = ignored on boot.
            if let (None, Some(data_path)) = (&state.persistence, &state.data_path) {
                match crate::snapshot::persist::persist_snapshot(data_path, &data) {
                    Ok(_) => eprintln!(
                        "[snapshot-persist] Committed snapshot to {}/snapshots ({} bytes)",
                        data_path,
                        data.len()
                    ),
                    Err(e) => eprintln!("[snapshot-persist] Failed to persist: {}", e),
                }
            }

            // A snapshot that carries its index catalog (#1506) has already had
            // exactly those indexes declared and built by the import. Rediscovery
            // would add a Cosine, full-precision, unnamed index over any other
            // embedding-shaped property -- an index the source never had.
            //
            // A snapshot without one (written before #1506, or by another tool)
            // says nothing about its indexes, so the old behaviour stands:
            // rebuild HNSW indices from the Vector properties, because import
            // bypasses the add_vector event loop and vector search would
            // otherwise return nothing.
            let (vector_indices_rebuilt, indexes_restored) = match stats.indexes {
                Some(r) => (r.vector, Some(r)),
                None => (store_guard.rebuild_vector_index_full(), None),
            };

            // The graph's data was replaced, so its catalog's questions are
            // about a graph that is gone (#2026). Persist the replacement (or
            // drop) alongside the rows so a restart sees the same catalog
            // state (#2679).
            let graph = default_graph();
            if let Some(pm) = &state.persistence {
                if let Err(e) = pm.apply_mutations(&default_graph(), &store_guard, &journal) {
                    // The rows are in memory but not on disk. Said so here
                    // rather than answered "ok": a restart would lose them.
                    crate::persistence::health::mark_degraded(e.to_string());
                    // The old catalog's questions are about the replaced graph.
                    super::queries::drop_catalog(&state.query_catalogs, &graph);
                    return (
                        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({
                            "error": format!(
                                "the snapshot was imported but could not be saved, \
                                 so it will not survive a restart: {e}"
                            ),
                            "nodes_imported": stats.node_count,
                            "edges_imported": stats.edge_count,
                        })),
                    )
                        .into_response();
                }
            }

            // The snapshot's own catalog, embedded (#2680) or linked (#1154):
            // both are saved the same way.
            let embedded = embedded_catalog.is_some();
            let incoming = match &embedded_catalog {
                Some((bytes, c)) => Some((bytes.as_slice(), c)),
                None => sidecar.as_ref().map(|(bytes, c)| (&bytes[..], c)),
            };
            let saved = match incoming {
                Some((bytes, c)) => super::queries::install_persisted(
                    &state.query_catalogs,
                    state.persistence.as_deref(),
                    &graph,
                    bytes,
                    c.clone(),
                )
                .map(Some),
                None => super::queries::drop_catalog_persisted(
                    &state.query_catalogs,
                    state.persistence.as_deref(),
                    &graph,
                )
                .map(|_| None),
            };
            let installed = match saved {
                Ok(summary) => summary,
                Err(e) => {
                    super::queries::drop_catalog(&state.query_catalogs, &graph);
                    crate::persistence::health::mark_degraded(e.clone());
                    return (
                        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({
                            "error": format!(
                                "the snapshot was imported but its query catalog could not be saved: {e}"
                            ),
                            "nodes_imported": stats.node_count,
                            "edges_imported": stats.edge_count,
                        })),
                    )
                        .into_response();
                }
            };
            let queries = if embedded {
                json!({
                    "embedded": true,
                    "loaded": true,
                    "sha256": installed.as_ref().map(|s| &s["sha256"]),
                })
            } else {
                json!({
                    "linked": queries_link.is_some(),
                    "expected_file": queries_link.as_ref().map(|l| &l.file),
                    "sha256": queries_link.as_ref().map(|l| &l.sha256),
                    "loaded": installed.is_some(),
                })
            };

            Json(json!({
                "status": "ok",
                "nodes_imported": stats.node_count,
                "nodes_merged": stats.merged_count,
                "merges_refused_conflicting": stats.merges_refused_conflicting,
                "edges_deduplicated": stats.edges_deduplicated,
                "parallel_edges_kept": stats.parallel_edges_kept,
                // The shape of those merges, not just the count (#1808). A caller
                // reading only `nodes_merged` cannot tell duplicate pairs from a
                // collapse, and the larger number reads as the better result.
                "merge_groups": stats.merge_groups,
                "largest_merge_group": stats.largest_merge_group,
                "merges_by_key": stats.merges_by_key.iter()
                    .map(|(k, n)| json!({"key": k, "merged": n}))
                    .collect::<Vec<_>>(),
                // Values a merge dropped because the existing node had a
                // different one; first writer wins (#1951).
                "property_conflicts_by_key": stats.property_conflicts_by_key.iter()
                    .map(|(k, n)| json!({"key": k, "conflicts": n}))
                    .collect::<Vec<_>>(),
                "property_conflict_samples": stats.property_conflict_samples.iter()
                    .map(|c| json!({"key": c.key, "kept": c.kept, "discarded": c.discarded}))
                    .collect::<Vec<_>>(),
                // Keys that merged nothing; 0 carriers means no incoming node
                // had the property under any of its names (#1948).
                "dedup_keys_unused": stats.dedup_keys_unused.iter()
                    .map(|u| json!({"key": u.key, "incoming_nodes_with_key": u.incoming_nodes_with_key}))
                    .collect::<Vec<_>>(),
                "edges_imported": stats.edge_count,
                "labels": stats.labels,
                "edge_types": stats.edge_types,
                "vector_indices_rebuilt": vector_indices_rebuilt,
                "indexes_restored": indexes_restored.map(|r| json!({
                    "property": r.property,
                    "unique": r.unique,
                    "fulltext": r.fulltext,
                    "vector": r.vector,
                    "failed": r.failed,
                    "conflicts": stats.index_conflicts,
                })),
                "queries": queries,
                // The header's style, now the graph's (#2029): what it covers
                // and what was skipped. `source: "none"` when it had none.
                "icons": stats.icons,
            }))
            .into_response()
        }
        // The import has already been rolled back, so nothing it read is left
        // in the graph.
        Err(e) if matches!(
            e.downcast_ref::<crate::graph::GraphError>(),
            Some(crate::graph::GraphError::QuotaExceeded(_))
        ) => (
            axum::http::StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "error": e.to_string(), "nodes_imported": 0, "edges_imported": 0 })),
        )
            .into_response(),
        Err(e) => (
            axum::http::StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

// ─────────────────────────── governed GAK endpoints (epic #696: #699-#701)
use crate::agent::enrich::{self, EnrichConfig};

/// Request carrying a Cypher query that surfaces the nodes to act on.
#[derive(Deserialize)]
pub struct EnrichRequest {
    pub query: String,
    /// Attribute this lifecycle operation to the calling agent. When present,
    /// the request requires the audit log and its response returns a change ID
    /// that can be looked up or reverted through `/api/agent/changes`.
    #[serde(default)]
    pub agent_id: Option<String>,
}

/// [`EnrichRequest`] naming the tenant whose AI config and budget pay for it.
#[derive(Deserialize)]
pub struct TenantEnrichRequest {
    #[serde(flatten)]
    pub request: EnrichRequest,
    /// The paying tenant. The writes always go to the one graph this build
    /// serves. Defaults to "default".
    #[serde(default = "default_graph")]
    pub graph: String,
}

#[derive(Deserialize)]
pub struct AgentSchemaProposalRequest {
    pub agent_id: String,
    pub statement: String,
    pub rationale: String,
}

fn sorted_index_catalog(mut catalog: crate::index::catalog::IndexCatalog) -> crate::index::catalog::IndexCatalog {
    use crate::index::catalog::IndexDefinition;
    catalog.definitions.sort_by_key(|definition| match definition {
        IndexDefinition::Property { label, property } => (0u8, label.clone(), property.clone(), String::new()),
        IndexDefinition::UniqueConstraint { label, property } => (1u8, label.clone(), property.clone(), String::new()),
        IndexDefinition::FullText { name, label, property } => (2u8, label.clone(), property.clone(), name.clone()),
        IndexDefinition::Vector { name, label, property, .. } => (3u8, label.clone(), property.clone(), name.clone().unwrap_or_default()),
        IndexDefinition::Point { name, label, property } => (4u8, label.clone(), property.clone(), name.clone()),
        IndexDefinition::VectorParams { label, property, .. } => (5u8, label.clone(), property.clone(), String::new()),
        IndexDefinition::VectorKind { label, property, .. } => (6u8, label.clone(), property.clone(), String::new()),
        IndexDefinition::Retention { label, .. } => (7u8, label.clone(), String::new(), String::new()),
        IndexDefinition::Subgraph { name, .. } => (8u8, name.clone(), String::new(), String::new()),
        IndexDefinition::Hierarchy { name, .. } => (9u8, name.clone(), String::new(), String::new()),
        IndexDefinition::Projection { name, .. } => (10u8, name.clone(), String::new(), String::new()),
        IndexDefinition::Structure { convention } => (11u8, convention.name.clone(), String::new(), String::new()),
        IndexDefinition::UniqueConstraintUpsert { label, property } => (12u8, label.clone(), property.clone(), String::new()),
    });
    catalog
}

fn agent_schema_target(
    statement: &str,
    before: &crate::index::catalog::IndexCatalog,
    store: &crate::graph::GraphStore,
) -> Result<crate::index::catalog::IndexCatalog, String> {
    use crate::index::catalog::IndexDefinition;
    use crate::query::ast::PointIndexDdl;
    let query = crate::query::parser::parse_query(statement).map_err(|error| error.to_string())?;
    let supported = [
        query.create_index_clause.is_some(),
        query.drop_index_clause.is_some(),
        query.create_constraint_clause.is_some(),
        query.create_fulltext_index_clause.is_some(),
        query.drop_fulltext_index_clause.is_some(),
        query.create_vector_index_clause.is_some(),
        query.point_index_ddl.is_some(),
        query.call_clause.as_ref().is_some_and(|call| {
            matches!(call.procedure_name.to_ascii_lowercase().as_str(), "db.retention.set" | "db.retention.drop")
        }),
        query.graph_projection_ddl.as_ref().is_some_and(|ddl| {
            matches!(ddl, crate::query::ast::GraphProjectionDdl::Create { .. } | crate::query::ast::GraphProjectionDdl::Drop { .. })
        }),
        query.create_hierarchy_index_clause.is_some(),
        query.drop_hierarchy_index.is_some(),
        query.create_structure_index_clause.is_some(),
        query.drop_structure_index.is_some(),
    ];
    if supported.iter().filter(|enabled| **enabled).count() != 1 {
        return Err("schema proposals support one catalog-backed index, retention, projection, hierarchy, or structure create/drop operation; subgraph definitions use `/api/subgraphs`".to_string());
    }

    let mut target = before.clone();
    if let Some(clause) = query.create_index_clause {
        for property in std::iter::once(clause.property).chain(clause.additional_properties) {
            let definition = IndexDefinition::Property { label: clause.label.as_str().to_string(), property };
            if !target.definitions.contains(&definition) {
                target.definitions.push(definition);
            }
        }
    } else if let Some(clause) = query.drop_index_clause {
        target.definitions.retain(|definition| !matches!(definition,
            IndexDefinition::Property { label, property }
                if label == clause.label.as_str() && property == &clause.property));
    } else if let Some(clause) = query.create_constraint_clause {
        let label = clause.label.as_str().to_string();
        for definition in [
            IndexDefinition::Property { label: label.clone(), property: clause.property.clone() },
            IndexDefinition::UniqueConstraint { label, property: clause.property },
        ] {
            if !target.definitions.contains(&definition) {
                target.definitions.push(definition);
            }
        }
    } else if let Some(clause) = query.create_fulltext_index_clause {
        if clause.property_keys.len() != 1 {
            return Err("agent schema proposals currently support one property per full-text index".to_string());
        }
        target.definitions.retain(|definition| !matches!(definition,
            IndexDefinition::FullText { name, .. } if name == &clause.index_name));
        let Some(property) = clause.property_keys.into_iter().next() else {
            return Err("agent schema proposals require one property for a full-text index".to_string());
        };
        target.definitions.push(IndexDefinition::FullText {
            name: clause.index_name,
            label: clause.label.as_str().to_string(),
            property,
        });
    } else if let Some(clause) = query.drop_fulltext_index_clause {
        target.definitions.retain(|definition| !matches!(definition,
            IndexDefinition::FullText { name, .. } if name == &clause.index_name));
    } else if let Some(clause) = query.create_vector_index_clause {
        let metric = match clause.similarity.to_ascii_lowercase().as_str() {
            "cosine" => crate::vector::DistanceMetric::Cosine,
            "l2" | "euclidean" => crate::vector::DistanceMetric::L2,
            "inner_product" | "dot" => crate::vector::DistanceMetric::InnerProduct,
            _ => return Err(format!("unsupported vector similarity metric: {}", clause.similarity)),
        };
        let label = clause.label.as_str().to_string();
        let property = clause.property_key;
        if let Some(name) = clause.index_name.as_deref() {
            if before.definitions.iter().any(|definition| matches!(definition,
                IndexDefinition::Vector { name: Some(existing), label: old_label, property: old_property, .. }
                    if existing == name && (old_label != &label || old_property != &property)))
            {
                return Err(format!("vector index name '{name}' is already used by another definition"));
            }
        }
        target.definitions.retain(|definition| !matches!(definition,
            IndexDefinition::Vector { label: old_label, property: old_property, .. }
                | IndexDefinition::VectorParams { label: old_label, property: old_property, .. }
                | IndexDefinition::VectorKind { label: old_label, property: old_property, .. }
                if old_label == &label && old_property == &property));
        target.definitions.push(IndexDefinition::Vector {
            name: clause.index_name,
            label: label.clone(),
            property: property.clone(),
            dimensions: clause.dimensions,
            metric,
            quantization: clause.quantization,
        });
        if clause.params != crate::vector::HnswParams::default() {
            target.definitions.push(IndexDefinition::VectorParams {
                label: label.clone(), property: property.clone(),
                m: clause.params.m, ef_construction: clause.params.ef_construction, ef: clause.params.ef,
            });
        }
        if clause.kind != crate::vector::IndexKind::Hnsw {
            target.definitions.push(IndexDefinition::VectorKind { label, property, kind: clause.kind });
        }
    } else if let Some(ddl) = query.point_index_ddl {
        match ddl {
            PointIndexDdl::Create { name, label, property } => {
                target.definitions.retain(|definition| !matches!(definition,
                    IndexDefinition::Point { name: old_name, .. } if old_name == &name));
                target.definitions.push(IndexDefinition::Point {
                    name, label: label.as_str().to_string(), property,
                });
            }
            PointIndexDdl::Drop { name } => {
                target.definitions.retain(|definition| !matches!(definition,
                    IndexDefinition::Point { name: old_name, .. } if old_name == &name));
            }
        }
    } else if let Some(call) = query.call_clause {
        use crate::query::executor::operator::eval_expression;
        use crate::query::executor::Record;
        let procedure = call.procedure_name.to_ascii_lowercase();
        if procedure == "db.retention.drop" {
            if call.arguments.len() != 1 {
                return Err("db.retention.drop takes one label argument".to_string());
            }
            let label = match eval_expression(&call.arguments[0], &Record::new(), store)
                .map_err(|error| error.to_string())?
            {
                crate::query::Value::Property(crate::graph::PropertyValue::String(label)) if !label.trim().is_empty() => label,
                other => return Err(format!("db.retention.drop label must be a non-empty string, got {other:?}")),
            };
            target.definitions.retain(|definition| !matches!(definition,
                IndexDefinition::Retention { label: old_label, .. } if old_label == &label));
        } else if procedure == "db.retention.set" {
            if call.arguments.len() != 2 {
                return Err("db.retention.set takes a label and a rule map".to_string());
            }
            let label = match eval_expression(&call.arguments[0], &Record::new(), store)
                .map_err(|error| error.to_string())?
            {
                crate::query::Value::Property(crate::graph::PropertyValue::String(label)) if !label.trim().is_empty() => label,
                other => return Err(format!("db.retention.set label must be a non-empty string, got {other:?}")),
            };
            let config = match eval_expression(&call.arguments[1], &Record::new(), store)
                .map_err(|error| error.to_string())?
            {
                crate::query::Value::Property(crate::graph::PropertyValue::Map(map)) => map,
                other => return Err(format!("db.retention.set rule must be a map, got {other:?}")),
            };
            if let Some(key) = config.keys().find(|key| key.as_str() != "maxAge" && key.as_str() != "maxRecords") {
                return Err(format!("db.retention.set has unknown rule key '{key}'"));
            }
            let max_age_ms = match config.get("maxAge") {
                None | Some(crate::graph::PropertyValue::Null) => None,
                Some(crate::graph::PropertyValue::String(value)) => Some(crate::graph::retention::parse_duration(value)?),
                Some(crate::graph::PropertyValue::Integer(value)) if *value > 0 => Some(*value as u64),
                Some(other) => return Err(format!("db.retention.set maxAge is invalid: {other:?}")),
            };
            let max_records = match config.get("maxRecords") {
                None | Some(crate::graph::PropertyValue::Null) => None,
                Some(crate::graph::PropertyValue::Integer(value)) if *value > 0 => Some(*value as u64),
                Some(other) => return Err(format!("db.retention.set maxRecords is invalid: {other:?}")),
            };
            if max_age_ms.is_none() && max_records.is_none() {
                return Err("db.retention.set requires maxAge, maxRecords, or both".to_string());
            }
            target.definitions.retain(|definition| !matches!(definition,
                IndexDefinition::Retention { label: old_label, .. } if old_label == &label));
            target.definitions.push(IndexDefinition::Retention { label, max_age_ms, max_records });
        }
    } else if let Some(ddl) = query.graph_projection_ddl {
        match ddl {
            crate::query::ast::GraphProjectionDdl::Create { name, spec, if_not_exists } => {
                let exists = before.definitions.iter().any(|definition| matches!(definition,
                    IndexDefinition::Projection { name: existing_name, .. } if existing_name == &name));
                if exists {
                    if if_not_exists { return Err("the projection already exists; IF NOT EXISTS would make no change".to_string()); }
                    return Err(format!("graph projection '{name}' already exists; drop it before proposing a replacement"));
                }
                target.definitions.push(IndexDefinition::Projection {
                    name, node_label: spec.node_label, edge_type: spec.edge_type, weight_property: spec.weight_property,
                });
            }
            crate::query::ast::GraphProjectionDdl::Drop { name, if_exists: _ } => {
                target.definitions.retain(|definition| !matches!(definition,
                    IndexDefinition::Projection { name: old_name, .. } if old_name == &name));
            }
            crate::query::ast::GraphProjectionDdl::Refresh { .. } | crate::query::ast::GraphProjectionDdl::Show => {
                return Err("graph projection refresh/show is not a reversible schema proposal".to_string());
            }
        }
    } else if let Some(clause) = query.create_hierarchy_index_clause {
        if before.definitions.iter().any(|definition| matches!(definition,
            IndexDefinition::Hierarchy { name, .. } if name == &clause.name)) {
            return Err(format!("hierarchy index '{}' already exists; drop it before proposing a replacement", clause.name));
        }
        let aggregates = if clause.measure_property.is_none() {
            vec!["count".to_string()]
        } else if clause.aggregates.is_empty() {
            vec!["sum".to_string()]
        } else {
            clause.aggregates.iter().map(|name| {
                crate::index::hierarchy::RollupOp::parse(name)
                    .map(|op| op.name().to_string())
                    .ok_or_else(|| format!("unsupported hierarchy aggregate '{name}'"))
            }).collect::<Result<Vec<_>, _>>()?
        };
        target.definitions.push(IndexDefinition::Hierarchy {
            name: clause.name,
            edge_types: clause.edge_types.iter().map(|edge_type| edge_type.as_str().to_string()).collect(),
            reverse: clause.reverse,
            measure_label: clause.measure_label.map(|label| label.as_str().to_string()),
            measure_property: clause.measure_property,
            // The catalog field is `ops` (#2254); the local keeps the AST's
            // name, which is `clause.aggregates`.
            ops: aggregates,
        });
    } else if let Some(name) = query.drop_hierarchy_index {
        target.definitions.retain(|definition| !matches!(definition,
            IndexDefinition::Hierarchy { name: old_name, .. } if old_name == &name));
    } else if let Some(clause) = query.create_structure_index_clause {
        let convention = crate::query::executor::structure_ops::convention_from_clause(&clause);
        let index = crate::index::structure::SgiIndex::build(store, convention.clone());
        if index.points.is_empty() {
            return Err(format!("structure index '{}' has no nodes with the declared coordinates", convention.name));
        }
        target.definitions.retain(|definition| !matches!(definition,
            IndexDefinition::Structure { convention: old } if old.name == convention.name));
        target.definitions.push(IndexDefinition::Structure { convention });
    } else if let Some(name) = query.drop_structure_index {
        target.definitions.retain(|definition| !matches!(definition,
            IndexDefinition::Structure { convention } if convention.name == name));
    }
    let target = sorted_index_catalog(target);
    if &target == before {
        return Err("the proposed DDL does not change the current schema catalog".to_string());
    }
    Ok(target)
}

/// Let an agent submit a schema proposal. The response contains the exact
/// catalog diff; a separate Admin action is required to apply it.
pub async fn propose_agent_schema_handler(
    State(state): State<AppState>,
    audit: Option<Extension<AuditEnabled>>,
    Json(request): Json<AgentSchemaProposalRequest>,
) -> axum::response::Response {
    let Some(Extension(audit)) = audit else {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": "schema proposals require --audit-log" }))).into_response();
    };
    if !valid_agent_id(&request.agent_id) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "agent_id must be 1-128 ASCII letters, digits, or -_.:/" }))).into_response();
    }
    if request.rationale.trim().is_empty() || request.rationale.len() > 2_000 {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "rationale must contain 1-2000 characters" }))).into_response();
    }
    let store = crate::store_lock::read(&state.store).await;
    let before = store.index_catalog();
    let after = match agent_schema_target(&request.statement, &before, &store) {
        Ok(catalog) => catalog,
        Err(error) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": error }))).into_response(),
    };
    let added: Vec<_> = after.definitions.iter().filter(|definition| !before.definitions.contains(definition)).cloned().collect();
    let removed: Vec<_> = before.definitions.iter().filter(|definition| !after.definitions.contains(definition)).cloned().collect();
    let change = AuditedChange {
        statement: request.statement,
        agent_id: Some(request.agent_id),
        change_id: Some(new_agent_change_id()),
        change_kind: Some("schema_proposal".to_string()),
        node_ids: Vec::new(),
        edge_ids: Vec::new(),
        before: json!({ "catalog": before, "rationale": request.rationale }),
        after: json!({ "catalog": after }),
    };
    audit.0.register_change(change.clone());
    let id = change.change_id.clone().unwrap_or_default();
    let mut response = (StatusCode::OK, Json(json!({
        "proposal_id": id,
        "status": "proposed",
        "added": added,
        "removed": removed,
        "requires_admin_approval": true,
    }))).into_response();
    if let Ok(value) = axum::http::HeaderValue::from_str(&id) {
        response.headers_mut().insert("x-samyama-change-id", value);
    }
    response.extensions_mut().insert(change);
    response
}

/// Apply a recorded schema proposal after an Admin explicitly approves it.
pub async fn apply_agent_schema_proposal_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    audit: Option<Extension<AuditEnabled>>,
    Path(proposal_id): Path<String>,
) -> axum::response::Response {
    let Some(Extension(approver)) = subject else {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "schema application requires an authenticated Admin approver" }))).into_response();
    };
    if !approver.0.roles.contains(&crate::auth::Role::Admin) {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "schema application requires an Admin approver" }))).into_response();
    }
    let Some(Extension(audit)) = audit else {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": "schema application requires --audit-log" }))).into_response();
    };
    let Some(proposal) = audit.0.change(&proposal_id).filter(|change| change.change_kind.as_deref() == Some("schema_proposal")) else {
        return (StatusCode::NOT_FOUND, Json(json!({ "error": "schema proposal not found" }))).into_response();
    };
    if let Some(refusal) = state.writes_refused() {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": refusal }))).into_response();
    }
    let before: crate::index::catalog::IndexCatalog = match serde_json::from_value(proposal.before["catalog"].clone()) {
        Ok(catalog) => catalog,
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("invalid proposal catalog: {error}") }))).into_response(),
    };
    let after: crate::index::catalog::IndexCatalog = match serde_json::from_value(proposal.after["catalog"].clone()) {
        Ok(catalog) => catalog,
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("invalid proposed catalog: {error}") }))).into_response(),
    };
    let proposal_for_apply = proposal.clone();
    let before_for_apply = before.clone();
    let after_for_apply = after.clone();
    let apply = state.mutate("default", move |store| {
        store.replace_schema_catalog(&before_for_apply, &after_for_apply)
    }).await;
    if let Err(error) = apply {
        return (StatusCode::CONFLICT, Json(json!({ "error": error }))).into_response();
    }
    let applied = AuditedChange {
        statement: proposal_for_apply.statement,
        agent_id: proposal_for_apply.agent_id,
        change_id: Some(new_agent_change_id()),
        change_kind: Some("schema".to_string()),
        node_ids: Vec::new(),
        edge_ids: Vec::new(),
        before: json!({ "catalog": before }),
        after: json!({ "catalog": after }),
    };
    audit.0.register_change(applied.clone());
    let id = applied.change_id.clone().unwrap_or_default();
    let mut response = (StatusCode::OK, Json(json!({ "applied": proposal_id, "change_id": id }))).into_response();
    if let Ok(value) = axum::http::HeaderValue::from_str(&id) {
        response.headers_mut().insert("x-samyama-change-id", value);
    }
    response.extensions_mut().insert(applied);
    response
}

/// Return an agent write's durable before/after record by its response header
/// `x-samyama-change-id`.
pub async fn get_agent_change_handler(
    subject: Option<Extension<Subject>>,
    audit: Option<Extension<AuditEnabled>>,
    Path(change_id): Path<String>,
) -> axum::response::Response {
    if !subject.as_ref().is_some_and(|Extension(subject)| subject.0.roles.contains(&crate::auth::Role::Admin)) {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "agent change lookup requires an authenticated Admin" }))).into_response();
    }
    let Some(Extension(audit)) = audit else {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": "agent change lookup requires --audit-log" }))).into_response();
    };
    match audit.0.change(&change_id) {
        Some(change) if change.agent_id.is_some() => (StatusCode::OK, Json(change)).into_response(),
        _ => (StatusCode::NOT_FOUND, Json(json!({ "error": "agent change not found" }))).into_response(),
    }
}

#[derive(Deserialize)]
struct AgentNodeImage {
    id: u64,
    labels: BTreeSet<String>,
    properties: crate::graph::PropertyMap,
}

#[derive(Deserialize)]
struct AgentEdgeImage {
    id: u64,
    source: u64,
    target: u64,
    #[serde(rename = "type")]
    edge_type: String,
    properties: crate::graph::PropertyMap,
}

#[derive(Deserialize)]
struct AgentGraphImage {
    nodes: Vec<AgentNodeImage>,
    edges: Vec<AgentEdgeImage>,
}

/// Revert an agent-attributed query only if every affected entity still has
/// the exact post-write image recorded at commit time.
pub async fn revert_agent_change_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    audit: Option<Extension<AuditEnabled>>,
    Path(change_id): Path<String>,
) -> axum::response::Response {
    if !subject.as_ref().is_some_and(|Extension(subject)| subject.0.roles.contains(&crate::auth::Role::Admin)) {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "agent change revert requires an authenticated Admin" }))).into_response();
    }
    let Some(Extension(audit)) = audit else {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": "agent change revert requires --audit-log" }))).into_response();
    };
    let Some(change) = audit.0.change(&change_id).filter(|change| change.agent_id.is_some()) else {
        return (StatusCode::NOT_FOUND, Json(json!({ "error": "agent change not found" }))).into_response();
    };
    if matches!(change.change_kind.as_deref(), Some("schema" | "schema_revert")) {
        return revert_agent_schema_change(state, audit.0.clone(), change_id, change).await;
    }
    if change.change_kind.as_deref() == Some("schema_proposal") {
        return (StatusCode::CONFLICT, Json(json!({ "error": "a proposal cannot be reverted because it was not applied" }))).into_response();
    }
    if let Some(refusal) = state.writes_refused() {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": refusal }))).into_response();
    }
    let before_image: AgentGraphImage = match serde_json::from_value(change.before.clone()) {
        Ok(image) => image,
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("invalid stored before image: {error}") }))).into_response(),
    };
    let after_image: AgentGraphImage = match serde_json::from_value(change.after.clone()) {
        Ok(image) => image,
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("invalid stored after image: {error}") }))).into_response(),
    };

    let expected = change.clone();
    let has_persistence = state.persistence.is_some();
    let outcome = state.mutate("default", move |store| {
        let mutations = expected.node_ids.iter().map(|id| crate::graph::event::Mutation::NodeUpserted(crate::graph::NodeId(*id)))
            .chain(expected.edge_ids.iter().map(|id| crate::graph::event::Mutation::EdgeUpserted(crate::graph::EdgeId(*id))))
            .collect::<Vec<_>>();
        let (_, live, _, _) = agent_write_audit_snapshots(store, &mutations, store.current_version);
        if live != expected.after {
            return Err((StatusCode::CONFLICT, "an affected node or edge changed after this agent write".to_string()));
        }
        let changed_edges: BTreeSet<u64> = expected.edge_ids.iter().copied().collect();
        for node in &after_image.nodes {
            if before_image.nodes.iter().all(|old| old.id != node.id) {
                let id = crate::graph::NodeId(node.id);
                let attached: BTreeSet<u64> = store.get_outgoing_edges(id).into_iter()
                    .chain(store.get_incoming_edges(id)).map(|edge| edge.id.as_u64()).collect();
                if !attached.is_subset(&changed_edges) {
                    return Err((StatusCode::CONFLICT, format!("node {} has relationships created after the agent write", node.id)));
                }
            }
        }

        store.enable_write_log();
        let log_start = store.write_log_len();
        if store.begin_session_transaction().is_err() {
            return Err((StatusCode::CONFLICT, "another graph transaction is active".to_string()));
        }
        match apply_agent_revert(store, &before_image, &after_image) {
            Ok(id_maps) => {
                let _ = store.commit_session_transaction();
                let mut mutations = store.write_log_since(log_start);
                mutations.extend(expected.node_ids.iter().map(|id| {
                    crate::graph::event::Mutation::NodeUpserted(crate::graph::NodeId(*id))
                }));
                mutations.extend(expected.edge_ids.iter().map(|id| {
                    crate::graph::event::Mutation::EdgeUpserted(crate::graph::EdgeId(*id))
                }));
                let (_, after, node_ids, edge_ids) = agent_write_audit_snapshots(
                    store,
                    &mutations,
                    store.current_version.saturating_sub(1),
                );
                let before = expected.after.clone();
                let _ = store.gc_auto();
                if !has_persistence {
                    let _ = store.take_write_log();
                }
                Ok((before, after, node_ids, edge_ids, id_maps))
            }
            Err(error) => {
                let _ = store.rollback_session_transaction();
                store.truncate_write_log(log_start);
                Err((StatusCode::CONFLICT, error))
            }
        }
    }).await;

    match outcome {
        Ok((before, after, node_ids, edge_ids, id_maps)) => {
            let reverted = AuditedChange {
                statement: format!("revert agent change {change_id}"),
                agent_id: change.agent_id.clone(),
                change_id: Some(new_agent_change_id()),
                change_kind: Some("revert".to_string()),
                node_ids,
                edge_ids,
                before,
                after,
            };
            audit.0.register_change(reverted.clone());
            let mut response = (StatusCode::OK, Json(json!({ "reverted": change_id, "id_maps": id_maps, "revert_change_id": reverted.change_id }))).into_response();
            if let Some(id) = &reverted.change_id {
                if let Ok(value) = axum::http::HeaderValue::from_str(id) {
                    response.headers_mut().insert("x-samyama-change-id", value);
                }
            }
            response.extensions_mut().insert(reverted);
            response
        }
        Err((status, error)) => (status, Json(json!({ "error": error }))).into_response(),
    }
}

async fn revert_agent_schema_change(
    state: AppState,
    audit: std::sync::Arc<crate::http::server::AuditLog>,
    change_id: String,
    change: AuditedChange,
) -> axum::response::Response {
    if let Some(refusal) = state.writes_refused() {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": refusal }))).into_response();
    }
    let before: crate::index::catalog::IndexCatalog = match serde_json::from_value(change.before["catalog"].clone()) {
        Ok(catalog) => catalog,
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("invalid stored schema before image: {error}") }))).into_response(),
    };
    let after: crate::index::catalog::IndexCatalog = match serde_json::from_value(change.after["catalog"].clone()) {
        Ok(catalog) => catalog,
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("invalid stored schema after image: {error}") }))).into_response(),
    };
    let expected = after.clone();
    let target = before.clone();
    let restored = state.mutate("default", move |store| {
        store.replace_schema_catalog(&expected, &target)
    }).await;
    if let Err(error) = restored {
        return (StatusCode::CONFLICT, Json(json!({ "error": error }))).into_response();
    }
    let reverted = AuditedChange {
        statement: format!("revert schema change {change_id}"),
        agent_id: change.agent_id,
        change_id: Some(new_agent_change_id()),
        change_kind: Some("schema_revert".to_string()),
        node_ids: Vec::new(),
        edge_ids: Vec::new(),
        before: json!({ "catalog": after }),
        after: json!({ "catalog": before }),
    };
    audit.register_change(reverted.clone());
    let mut response = (StatusCode::OK, Json(json!({ "reverted": change_id, "change_id": reverted.change_id }))).into_response();
    if let Some(id) = &reverted.change_id {
        if let Ok(value) = axum::http::HeaderValue::from_str(id) {
            response.headers_mut().insert("x-samyama-change-id", value);
        }
    }
    response.extensions_mut().insert(reverted);
    response
}

fn apply_agent_revert(
    store: &mut crate::graph::GraphStore,
    before: &AgentGraphImage,
    after: &AgentGraphImage,
) -> Result<serde_json::Value, String> {
    use crate::graph::{EdgeId, Label, NodeId};

    let before_nodes: HashMap<u64, &AgentNodeImage> = before.nodes.iter().map(|image| (image.id, image)).collect();
    let after_nodes: HashMap<u64, &AgentNodeImage> = after.nodes.iter().map(|image| (image.id, image)).collect();
    let before_edges: HashMap<u64, &AgentEdgeImage> = before.edges.iter().map(|image| (image.id, image)).collect();
    let after_edges: HashMap<u64, &AgentEdgeImage> = after.edges.iter().map(|image| (image.id, image)).collect();
    let mut node_map = HashMap::<u64, u64>::new();
    let mut edge_map = HashMap::<u64, u64>::new();

    // Remove relationships created by the original write before removing nodes.
    for id in after_edges.keys().filter(|id| !before_edges.contains_key(id)) {
        store.delete_edge(EdgeId(*id)).map_err(|error| error.to_string())?;
    }

    // Restore deleted nodes with new engine IDs, and remove nodes created by the
    // original write. Existing IDs remain stable for updates.
    for old in before.nodes.iter().filter(|old| !after_nodes.contains_key(&old.id)) {
        let labels = old.labels.iter().map(Label::new).collect::<Vec<_>>();
        let new_id = store.create_node_with_labels(labels);
        for (key, value) in &old.properties {
            store.set_node_property("default", new_id, key.clone(), value.clone()).map_err(|error| error.to_string())?;
        }
        node_map.insert(old.id, new_id.as_u64());
    }
    for id in after_nodes.keys().filter(|id| !before_nodes.contains_key(id)) {
        store.delete_node("default", NodeId(*id)).map_err(|error| error.to_string())?;
    }
    for (id, old) in &before_nodes {
        let Some(current) = after_nodes.get(id) else { continue };
        let node_id = NodeId(*id);
        let current_props = store.node_properties_full(node_id);
        for key in current_props.keys().filter(|key| !old.properties.contains_key(*key)) {
            store.remove_node_property(node_id, key);
        }
        for (key, value) in &old.properties {
            store.set_node_property("default", node_id, key.clone(), value.clone()).map_err(|error| error.to_string())?;
        }
        let current_labels: Vec<Label> = store.get_node(node_id).ok_or_else(|| format!("node {id} disappeared during revert"))?
            .labels.iter().cloned().collect();
        for label in current_labels.iter().filter(|label| !old.labels.contains(label.as_str())) {
            store.remove_label_from_node(node_id, label).map_err(|error| error.to_string())?;
        }
        for label in old.labels.iter().filter(|label| !current.labels.contains(*label)) {
            store.add_label_to_node("default", node_id, Label::new(label)).map_err(|error| error.to_string())?;
        }
    }

    // Recreate relationships removed by the original write after their endpoint
    // nodes have been restored. Relationship IDs may change and are returned.
    for old in before.edges.iter().filter(|old| !after_edges.contains_key(&old.id)) {
        let source = *node_map.get(&old.source).unwrap_or(&old.source);
        let target = *node_map.get(&old.target).unwrap_or(&old.target);
        let id = store.create_edge_with_properties(NodeId(source), NodeId(target), old.edge_type.clone(), old.properties.clone())
            .map_err(|error| error.to_string())?;
        edge_map.insert(old.id, id.as_u64());
    }
    for (id, old) in &before_edges {
        if !after_edges.contains_key(id) { continue; }
        let edge_id = EdgeId(*id);
        let current_props = store.edge_properties_merged(edge_id);
        for key in current_props.keys().filter(|key| !old.properties.contains_key(*key)) {
            store.remove_edge_property(edge_id, key);
        }
        for (key, value) in &old.properties {
            store.set_edge_property_sparse(edge_id, key.clone(), value.clone());
        }
    }

    Ok(json!({
        "nodes": node_map.iter().map(|(old, new)| (old.to_string(), *new)).collect::<HashMap<_, _>>(),
        "edges": edge_map.iter().map(|(old, new)| (old.to_string(), *new)).collect::<HashMap<_, _>>(),
    }))
}

/// POST /api/enrich/policy — set the single-graph enrichment policy (`EnrichConfig`).
pub async fn set_enrich_policy_handler(Json(cfg): Json<EnrichConfig>) -> impl IntoResponse {
    let declared: usize = cfg.policies.values().map(|m| m.len()).sum();
    *enrich::global_config()
        .write()
        .unwrap_or_else(|p| p.into_inner()) = cfg;
    (
        StatusCode::OK,
        Json(json!({ "status": "ok", "declared_properties": declared })),
    )
        .into_response()
}

/// Refuse an AI request `graph` may not pay for, or `None` to proceed.
///
/// A credential bound to a tenant spends only that tenant's budget. A name no
/// tenant has is refused: it carries no budget, so serving it would let any
/// caller past every limit by making one up.
fn refuse_ai_tenant(
    state: &AppState,
    subject: &Option<Extension<Subject>>,
    graph: &str,
) -> Option<axum::response::Response> {
    if let Some(Extension(Subject(user))) = subject {
        if let Err(e) = user.authorize_graph(graph) {
            return Some((StatusCode::FORBIDDEN, Json(json!({ "error": e }))).into_response());
        }
    }
    let tm = state.tenant_manager.as_ref()?;
    if tm.get_tenant(graph).is_err() {
        return Some(
            (
                StatusCode::NOT_FOUND,
                Json(json!({
                    "error": format!("unknown tenant '{graph}'"),
                    "error_kind": "unknown_tenant",
                })),
            )
                .into_response(),
        );
    }
    let refusal = tm.check_ai_budget(graph).err()?;
    crate::nlq::metrics::record_budget_refusal();
    Some(
        (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({
                "error": refusal,
                "error_kind": "budget_exceeded",
                "tenant": graph,
            })),
        )
            .into_response(),
    )
}

/// [`tenant_enrich_handler`] for the default tenant and no credential.
pub async fn enrich_handler(
    state: State<AppState>,
    audit_enabled: Option<Extension<AuditEnabled>>,
    Json(request): Json<EnrichRequest>,
) -> axum::response::Response {
    let request = TenantEnrichRequest { request, graph: default_graph() };
    tenant_enrich_handler(state, audit_enabled, None, Json(request)).await
}

/// POST /api/enrich — run `query` to surface nodes, detect declared-enrichable gaps on them,
/// fill each from the LLM, and **quarantine** under `_enrichment` (honest-decline on UNKNOWN).
/// Real properties are untouched until POST /api/verify.
pub async fn tenant_enrich_handler(
    State(state): State<AppState>,
    audit_enabled: Option<Extension<AuditEnabled>>,
    subject: Option<Extension<Subject>>,
    Json(TenantEnrichRequest { request: req, graph }): Json<TenantEnrichRequest>,
) -> axum::response::Response {
    let capture_audit = audit_enabled.is_some();
    let agent_id = match validate_agent_attribution(req.agent_id, capture_audit) {
        Ok(agent_id) => agent_id,
        Err(response) => return response,
    };
    if let Some(refusal) = refuse_ai_tenant(&state, &subject, &graph) {
        return refusal;
    }
    let statement = req.query;
    let cfg = enrich::global_config()
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .clone();

    // Read phase: nothing async is awaited while the store guard or the (non-Send) batch lives.
    let (gaps, ctxs) = {
        let store = crate::store_lock::read(&state.store).await;
        let batch = match state.engine.execute(&statement, &store) {
            Ok(b) => b,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": format!("{:?}", e) })),
                )
                    .into_response();
            }
        };
        let nodes = enrich::collect_result_nodes(&batch);
        let gaps = enrich::detect_gaps(&cfg, &store, &nodes);
        let mut ctxs: HashMap<u64, Vec<(String, String)>> = HashMap::new();
        for g in &gaps {
            let props = store.node_properties_merged(crate::graph::NodeId(g.node_id));
            let ctx: Vec<(String, String)> = props
                .iter()
                .map(|(k, v)| {
                    let sv = match v {
                        PropertyValue::String(s) => s.clone(),
                        other => format!("{:?}", other),
                    };
                    (k.clone(), sv)
                })
                .collect();
            ctxs.insert(g.node_id, ctx);
        }
        (gaps, ctxs)
    };

    // Fill phase: async LLM calls, no locks held.
    let worker_res = match state.tenant_manager.as_ref() {
        Some(tm) => enrich::worker_for_tenant(tm, &graph),
        None => enrich::worker_from_env(),
    };
    let worker = match worker_res {
        Ok(w) => w,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e })),
            )
                .into_response()
        }
    };
    let mut outcomes = Vec::new();
    let mut declined = 0usize;
    let mut spent = enrich::Spent::default();
    for g in &gaps {
        if let Some(tm) = state.tenant_manager.as_ref() {
            if tm.check_ai_budget(&graph).is_err() {
                declined += 1;
                continue;
            }
        }
        let ctx = ctxs.get(&g.node_id).cloned().unwrap_or_default();
        match worker.fill(g, &ctx).await {
            Some(o) => outcomes.push(o),
            None => declined += 1,
        }
        // Taken per gap: one call with an unknown token count makes only its
        // own gap's total unknown, not every later one's.
        let gap_spent = worker.take_spent();
        if let Some(tm) = state.tenant_manager.as_ref() {
            let usage = gap_spent.usage();
            let cost = crate::nlq::pricing::cost_usd(&usage, worker.model());
            tm.record_ai_spend(&graph, gap_spent.calls, &usage, cost);
        }
        spent.merge(gap_spent);
    }

    // Write phase: quarantine. Always the default graph, whoever pays: the
    // store holds one graph, and `mutate` persists under the name it is given,
    // so another name would save these nodes a second time as that tenant's.
    let mut node_ids: Vec<crate::graph::NodeId> = outcomes
        .iter()
        .map(|outcome| crate::graph::NodeId(outcome.node_id))
        .collect();
    node_ids.sort_unstable();
    node_ids.dedup();
    let (filled, before, after) = state
        .mutate("default", |store| {
            let before = capture_audit.then(|| agent_data_audit_snapshot(store, &node_ids));
            let mut filled = 0usize;
            for o in &outcomes {
                if enrich::quarantine(store, o).is_ok() {
                    filled += 1;
                }
            }
            let after = capture_audit.then(|| agent_data_audit_snapshot(store, &node_ids));
            (filled, before, after)
        })
        .await;

    // What the model calls cost (AI-15, #1732): every call this request made,
    // summed. A token total is null when any call left its count unknown, and
    // `cost_usd` is null when the model has no price in `NLQ_PRICES`.
    let usage = spent.usage();
    let mut response = (
        StatusCode::OK,
        Json(json!({
            "gaps": gaps.len(),
            "filled": filled,
            "declined": declined,
            "llm_calls": spent.calls,
            "usage": usage,
            "llm_latency_ms": spent.latency.as_secs_f64() * MILLIS_PER_SECOND,
            "cost_usd": crate::nlq::pricing::cost_usd(&usage, worker.model()),
            "model": worker.model(),
        })),
    )
    .into_response();
    if let (Some(before), Some(after)) = (before, after) {
        let (node_ids, edge_ids) = audit_entity_ids(&before, &after);
        let change_id = (agent_id.is_some() && before != after).then(new_agent_change_id);
        let change = AuditedChange {
            statement,
            agent_id,
            change_id,
            change_kind: Some("enrich".to_string()),
            node_ids,
            edge_ids,
            before,
            after,
        };
        attach_agent_change(&mut response, audit_enabled.as_ref(), change);
    }
    response
}

/// POST /api/verify — promote pending enrichments on the nodes `query` surfaces, iff each
/// clears its spec's `trust_floor`; sets the real property, retains provenance.
pub async fn verify_handler(
    State(state): State<AppState>,
    audit_enabled: Option<Extension<AuditEnabled>>,
    Json(req): Json<EnrichRequest>,
) -> axum::response::Response {
    let capture_audit = audit_enabled.is_some();
    let agent_id = match validate_agent_attribution(req.agent_id, capture_audit) {
        Ok(agent_id) => agent_id,
        Err(response) => return response,
    };
    if state.engine.statement_is_write(&req.query).unwrap_or(true) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "verify query must be read-only" })),
        )
            .into_response();
    }
    if let Some(refusal) = state.writes_refused() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": refusal })),
        )
            .into_response();
    }
    let cfg = enrich::global_config()
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let statement = req.query;
    let engine = state.engine.clone();
    // Select, snapshot and promote under the same writer lock so the audit
    // record describes exactly the nodes this request changed.
    let outcome = state
        .mutate("default", |store| {
            let batch = engine.execute(&statement, store).map_err(|err| format!("{:?}", err))?;
            let mut node_ids = enrich::collect_result_nodes(&batch);
            node_ids.sort_unstable();
            let before = capture_audit.then(|| agent_data_audit_snapshot(store, &node_ids));
            let report = enrich::verify(&cfg, store, &node_ids);
            let after = capture_audit.then(|| agent_data_audit_snapshot(store, &node_ids));
            Ok::<_, String>((node_ids, report, before, after))
        })
        .await;
    let (_node_ids, report, before, after) = match outcome {
        Ok(result) => result,
        Err(err) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": err }))).into_response();
        }
    };
    let mut response = (StatusCode::OK, Json(report)).into_response();
    if let (Some(before), Some(after)) = (before, after) {
        let (node_ids, edge_ids) = audit_entity_ids(&before, &after);
        let change_id = (agent_id.is_some() && before != after).then(new_agent_change_id);
        let change = AuditedChange {
            statement,
            agent_id,
            change_id,
            change_kind: Some("verify".to_string()),
            node_ids,
            edge_ids,
            before,
            after,
        };
        attach_agent_change(&mut response, audit_enabled.as_ref(), change);
    }
    response
}

/// Snapshot the selected nodes and model-generated outgoing subgraph for the
/// before/after record attached to an agent retraction audit entry.
fn agent_write_audit_snapshots(
    store: &crate::graph::GraphStore,
    mutations: &[crate::graph::event::Mutation],
    before_version: u64,
) -> (serde_json::Value, serde_json::Value, Vec<u64>, Vec<u64>) {
    use crate::graph::event::Mutation;

    let mut node_ids = BTreeSet::new();
    let mut edge_ids = BTreeSet::new();
    for mutation in mutations {
        match mutation {
            Mutation::NodeUpserted(id) | Mutation::NodeDeleted(id) => {
                node_ids.insert(id.as_u64());
            }
            Mutation::EdgeUpserted(id) | Mutation::EdgeDeleted(id) => {
                edge_ids.insert(id.as_u64());
            }
        }
    }

    fn snapshot(
        store: &crate::graph::GraphStore,
        node_ids: &BTreeSet<u64>,
        edge_ids: &BTreeSet<u64>,
        version: Option<u64>,
    ) -> serde_json::Value {
        let mut nodes = Vec::new();
        for raw_id in node_ids {
            let id = crate::graph::NodeId(*raw_id);
            let captured = match version {
                Some(version) => store.node_snapshot_at_version(id, version),
                None => store.get_node(id).cloned().map(|node| {
                    let properties = store.node_properties_full(id);
                    (node, properties)
                }),
            };
            if let Some((node, properties)) = captured {
                let labels: BTreeSet<String> = node
                    .labels
                    .iter()
                    .map(|label| label.as_str().to_owned())
                    .collect();
                nodes.push(json!({ "id": raw_id, "labels": labels, "properties": properties }));
            }
        }

        let mut edges = Vec::new();
        for raw_id in edge_ids {
            let id = crate::graph::EdgeId(*raw_id);
            let edge = match version {
                Some(version) => store.edge_snapshot_at_version(id, version),
                None => store.get_edge(id),
            };
            if let Some(edge) = edge {
                let properties = match version {
                    Some(_) => edge.properties.clone(),
                    None => store.edge_properties_merged(id),
                };
                edges.push(json!({
                    "id": raw_id,
                    "source": edge.source.as_u64(),
                    "target": edge.target.as_u64(),
                    "type": edge.edge_type.as_str(),
                    "properties": properties,
                }));
            }
        }
        json!({ "nodes": nodes, "edges": edges })
    }

    let before = snapshot(store, &node_ids, &edge_ids, Some(before_version));
    let after = snapshot(store, &node_ids, &edge_ids, None);
    (
        before,
        after,
        node_ids.into_iter().collect(),
        edge_ids.into_iter().collect(),
    )
}

fn agent_data_audit_snapshot(
    store: &crate::graph::GraphStore,
    roots: &[crate::graph::NodeId],
) -> serde_json::Value {
    fn node_snapshot(
        store: &crate::graph::GraphStore,
        id: crate::graph::NodeId,
    ) -> Option<serde_json::Value> {
        let node = store.get_node(id)?;
        let labels: BTreeSet<String> = node.labels.iter().map(|label| label.as_str().to_owned()).collect();
        Some(json!({
            "id": id.0,
            "labels": labels,
            "properties": store.node_properties_merged(id),
        }))
    }

    let mut nodes = BTreeMap::<u64, serde_json::Value>::new();
    let mut edges = BTreeMap::<u64, serde_json::Value>::new();
    for &root in roots {
        let agent_state = store.node_properties_merged(root);
        let generated_edges: Vec<_> = store
            .get_outgoing_edges(root)
            .into_iter()
            .filter(|edge| {
                store
                    .edge_properties_merged(edge.id)
                    .contains_key(enrich::GENERATED_PROPERTY)
            })
            .collect();
        if !agent_state.contains_key(enrich::ENRICHMENT_PROPERTY)
            && !agent_state.contains_key(enrich::GENERATED_PROPERTY)
            && generated_edges.is_empty()
        {
            continue;
        }
        if let Some(node) = node_snapshot(store, root) {
            nodes.insert(root.0, node);
        }
        for edge in generated_edges {
            edges.insert(
                edge.id.0,
                json!({
                    "id": edge.id.0,
                    "source": edge.source.0,
                    "target": edge.target.0,
                    "type": edge.edge_type.as_str(),
                    "properties": store.edge_properties_merged(edge.id),
                }),
            );
            if let Some(target) = node_snapshot(store, edge.target) {
                nodes.insert(edge.target.0, target);
            }
        }
    }
    json!({
        "nodes": nodes.into_values().collect::<Vec<_>>(),
        "edges": edges.into_values().collect::<Vec<_>>(),
    })
}

/// Explicit IDs for every node and edge represented on either side of an
/// agent-change snapshot. Taking the union preserves IDs for entities that
/// were created or removed by the operation.
fn audit_entity_ids(
    before: &serde_json::Value,
    after: &serde_json::Value,
) -> (Vec<u64>, Vec<u64>) {
    fn ids<'a>(snapshot: &'a serde_json::Value, key: &str) -> impl Iterator<Item = u64> + 'a {
        snapshot
            .get(key)
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|entity| entity.get("id").and_then(serde_json::Value::as_u64))
    }

    let node_ids = ids(before, "nodes")
        .chain(ids(after, "nodes"))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let edge_ids = ids(before, "edges")
        .chain(ids(after, "edges"))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    (node_ids, edge_ids)
}

/// POST /api/retract — withdraw only model-generated properties and edges
/// from nodes selected by a read-only Cypher query. The audit entry includes
/// the selection statement, affected node IDs, and entity snapshots on both
/// sides of the operation.
pub async fn retract_handler(
    State(state): State<AppState>,
    audit_enabled: Option<Extension<AuditEnabled>>,
    Json(req): Json<EnrichRequest>,
) -> axum::response::Response {
    let capture_audit = audit_enabled.is_some();
    let agent_id = match validate_agent_attribution(req.agent_id, capture_audit) {
        Ok(agent_id) => agent_id,
        Err(response) => return response,
    };
    if state.engine.statement_is_write(&req.query).unwrap_or(true) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "retract query must be read-only" })),
        )
            .into_response();
    }
    if let Some(refusal) = state.writes_refused() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": refusal })),
        )
            .into_response();
    }

    let statement = req.query;
    let engine = state.engine.clone();
    // Select and retract under one writer lock. Otherwise a concurrent update
    // between the selection read and retract could change what this request
    // withdraws, while the audit entry describes the earlier selection.
    let outcome = state
        .mutate("default", |store| {
            let batch = engine.execute(&statement, store).map_err(|err| format!("{:?}", err))?;
            let mut node_ids = enrich::collect_result_nodes(&batch);
            node_ids.sort_unstable();
            let before = capture_audit.then(|| agent_data_audit_snapshot(store, &node_ids));
            let report = enrich::retract(store, &node_ids);
            let after = capture_audit.then(|| agent_data_audit_snapshot(store, &node_ids));
            Ok::<_, String>((node_ids, report, before, after))
        })
        .await;
    let (node_ids, report, before, after) = match outcome {
        Ok(result) => result,
        Err(err) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": err }))).into_response();
        }
    };
    let ids_for_audit: Vec<u64> = node_ids.iter().map(|id| id.0).collect();

    let mut response = (
        StatusCode::OK,
        Json(json!({ "selected_node_ids": ids_for_audit.clone(), "report": report })),
    )
        .into_response();
    if let (Some(before), Some(after)) = (before, after) {
        let (node_ids, edge_ids) = audit_entity_ids(&before, &after);
        let change_id = (agent_id.is_some() && before != after).then(new_agent_change_id);
        let change = AuditedChange {
            statement,
            agent_id,
            change_id,
            change_kind: Some("retract".to_string()),
            node_ids,
            edge_ids,
            before,
            after,
        };
        attach_agent_change(&mut response, audit_enabled.as_ref(), change);
    }
    response
}

/// Seconds to milliseconds, for `llm_latency_ms`.
const MILLIS_PER_SECOND: f64 = 1_000.0;

/// Request for a natural-language query (NLQ -> Cypher). Epic #696, step #697.
#[derive(Deserialize)]
pub struct NlqRequest {
    pub question: String,
    /// Tenant/graph whose `nlq_config` to use. Defaults to "default".
    #[serde(default = "default_graph")]
    pub graph: String,
}

/// [`tenant_nlq_handler`] for a server with no credentials.
pub async fn nlq_handler(
    state: State<AppState>,
    payload: Json<NlqRequest>,
) -> impl IntoResponse {
    tenant_nlq_handler(state, None, payload).await
}

/// POST /api/nlq -- translate a natural-language question into read-only Cypher using the
/// schema-grounded NLQ pipeline, and return it. Execution is left to the caller (`/api/query`)
/// so this stays a thin, side-effect-free translation endpoint.
///
/// LLM config is read from the environment by [`crate::nlq::config_from_env`]:
/// `NLQ_PROVIDER` (**no default** — an unset or unrecognised value is refused rather than
/// sent to OpenAI), `NLQ_MODEL` (default `gpt-4o`), the provider's own key variable
/// (`OPENAI_API_KEY`, `GEMINI_API_KEY`), optional `NLQ_API_BASE_URL`. `text_to_cypher`
/// already rejects any generated query that contains write operations.
pub async fn tenant_nlq_handler(
    State(state): State<AppState>,
    subject: Option<Extension<Subject>>,
    Json(payload): Json<NlqRequest>,
) -> axum::response::Response {
    use crate::nlq::NLQPipeline;

    if let Some(refusal) = refuse_ai_tenant(&state, &subject, &payload.graph) {
        return refusal;
    }

    // The tenant's own `nlq_config` first, the environment when it has none
    // (#438). Before this, a tenant's saved provider was never read by any
    // request path, so setting it changed nothing.
    //
    // Refused, not defaulted. `NLQ_PROVIDER=claudecode` was not on the old list
    // and fell through to OpenAI, so an operator asking for the local CLI sent
    // the question and the schema summary to a third party instead.
    let resolved = match state.tenant_manager.as_ref() {
        Some(tm) => crate::nlq::config_for_tenant(tm, &payload.graph),
        None => crate::nlq::config_from_env(),
    };
    let config = match resolved {
        Ok(c) => c,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": e,
                    "error_kind": "config_error",
                })),
            )
                .into_response();
        }
    };

    let model = config.model.clone();
    let pipeline = match NLQPipeline::new(config) {
        Ok(p) => p,
        Err(e) => {
            return nlq_error_response(&e, None);
        }
    };

    // Snapshot the schema summary and drop the read guard before the async LLM call.
    let schema = {
        let store_guard = crate::store_lock::read(&state.store).await;
        store_guard.schema_summary()
    };

    // Charged per model call, not per answer: a question the pipeline refuses
    // after its repair attempts has still been paid for.
    let charge = |usage: Option<&crate::nlq::client::TokenUsage>| {
        if let Some(tm) = state.tenant_manager.as_ref() {
            let usage = usage.cloned().unwrap_or_default();
            let cost = crate::nlq::pricing::cost_usd(&usage, &model);
            tm.record_ai_spend(&payload.graph, 1, &usage, cost);
        }
    };
    let translated = pipeline
        .translate_observed(&payload.question, &schema, charge)
        .await;
    match translated {
        // What the call cost, so a caller can account for it per access
        // method (COST-07 #1790, AI-15 #1732): tokens, latency and dollars.
        // `cost_usd` is priced from `NLQ_PRICES` for the model that ran, and is
        // null when that model has no listed price or the provider reported no
        // token counts -- never a guess. A cached translation made no call, so
        // it cost nothing.
        Ok(t) => {
            let cost_usd = if t.cached {
                Some(0.0)
            } else {
                crate::nlq::pricing::cost_usd(&t.usage, &model)
            };
            (
                StatusCode::OK,
                Json(json!({
                    "cypher": t.cypher,
                    "usage": t.usage,
                    "llm_latency_ms": t.llm_latency.as_secs_f64() * MILLIS_PER_SECOND,
                    "cost_usd": cost_usd,
                    "model": model,
                    // From the translation cache: no model call, no tokens (AI-13).
                    "cached": t.cached,
                    // How the model was held to its answer (EVAL-09, #1743).
                    "decoding": t.decoding.as_str(),
                })),
            )
                .into_response()
        }
        // Refused because the provider is down: say when to try again (#2220).
        Err(failure) => match (&failure.error, pipeline.unavailable()) {
            (crate::nlq::NLQError::NetworkError(_) | crate::nlq::NLQError::ApiError(_), Some(u)) => {
                backend_unavailable(&u, Some(failure.error.error_kind()))
            }
            _ => nlq_error_response(&failure.error, failure.cypher.as_deref()),
        },
    }
}

/// 503 for a provider that is not answering: which, why, and when to try
/// again, in the body and in `Retry-After` (#2220). `kind` is the `error_kind`
/// of a route that has one.
pub(crate) fn backend_unavailable(
    u: &crate::breaker::Unavailable,
    kind: Option<&str>,
) -> axum::response::Response {
    let mut body = u.to_json();
    body["error"] = json!(u.to_string());
    if let Some(kind) = kind {
        body["error_kind"] = json!(kind);
    }
    let retry = [(axum::http::header::RETRY_AFTER, u.retry_after_secs().to_string())];
    (StatusCode::SERVICE_UNAVAILABLE, retry, Json(body)).into_response()
}

/// Map [`crate::nlq::NLQError`] variants to proper HTTP status codes (#2692)
/// and attach the rejected generated query text when present (#2362).
fn nlq_error_response(
    err: &crate::nlq::NLQError,
    rejected_cypher: Option<&str>,
) -> axum::response::Response {
    use crate::nlq::NLQError;
    let status = match err {
        NLQError::ValidationError(_) => StatusCode::BAD_REQUEST,
        NLQError::ConfigError(_) => StatusCode::SERVICE_UNAVAILABLE,
        NLQError::NetworkError(_) | NLQError::ApiError(_) | NLQError::SerializationError(_) => {
            StatusCode::BAD_GATEWAY
        }
    };
    let mut body = serde_json::Map::new();
    body.insert("error".into(), json!(err.to_string()));
    body.insert("error_kind".into(), json!(err.error_kind()));
    if let Some(cypher) = rejected_cypher {
        body.insert("cypher".into(), json!(cypher));
    }
    (status, Json(serde_json::Value::Object(body))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::GraphStore;
    use crate::query::QueryEngine;
    use axum::{
        body::Body,
        http::{Request, StatusCode},
        routing::{get, post},
        Router,
    };
    use http_body_util::BodyExt;
    use std::sync::Arc;
    use tokio::sync::RwLock;
    use tower::util::ServiceExt;

    /// Build a test router with fresh state and return (router, state).
    fn test_app() -> (Router, AppState) {
        let state = AppState {
            store: Arc::new(RwLock::new(GraphStore::new())),
            engine: Arc::new(QueryEngine::new()),
            data_path: None,
            tenant_manager: None,
            embed_pipeline: None,
            embed_cache: Arc::new(RwLock::new(std::collections::HashMap::new())),
            persistence: None,
            snapshot_key: None,
            transactions: Default::default(),
            query_catalogs: Default::default(),
        };
        let app = Router::new()
            .route("/api/query", post(query_handler))
            .route("/api/status", get(status_handler))
            .with_state(state.clone());
        (app, state)
    }

    /// A graph whose properties live only in the columnar store, as every
    /// snapshot-imported graph's do.
    ///
    /// Built by exporting and re-importing rather than by poking the store
    /// directly, so the fixture is the real thing: `import_tenant` writes
    /// columns and leaves `Node.properties` empty.
    fn imported_graph() -> GraphStore {
        use crate::graph::PropertyValue;
        let mut built = GraphStore::new();
        for i in 0..5 {
            let id = built.create_node("Person");
            let _ = built.set_node_property(
                "default",
                id,
                "name".to_string(),
                PropertyValue::String(format!("p{i}")),
            );
            let _ = built.set_node_property(
                "default",
                id,
                "age".to_string(),
                PropertyValue::Integer(i),
            );
        }

        let mut bytes = Vec::new();
        crate::snapshot::export_tenant(&built, &mut bytes).expect("export");
        let mut restored = GraphStore::new();
        crate::snapshot::import_tenant(&mut restored, bytes.as_slice()).expect("import");

        // The premise of the test: the row maps really are empty.
        let first = restored
            .get_node(crate::graph::NodeId::new(1))
            .expect("node 1");
        assert!(
            first.properties.is_empty(),
            "fixture is wrong: an imported graph should keep properties in columns only"
        );
        restored
    }

    #[tokio::test]
    async fn schema_lists_properties_of_an_imported_graph() {
        // Reading `node.properties` here reported "this label has no
        // properties" for every published .sgsnap (#554).
        let state = AppState {
            store: Arc::new(RwLock::new(imported_graph())),
            engine: Arc::new(QueryEngine::new()),
            data_path: None,
            tenant_manager: None,
            embed_pipeline: None,
            embed_cache: Arc::new(RwLock::new(std::collections::HashMap::new())),
            persistence: None,
            snapshot_key: None,
            transactions: Default::default(),
            query_catalogs: Default::default(),
        };
        let app = Router::new()
            .route("/api/schema", get(schema_handler))
            .with_state(state);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/schema")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

        let person = json["node_types"]
            .as_array()
            .and_then(|types| types.iter().find(|t| t["label"] == "Person"))
            .expect("Person label in schema");
        let props = person["properties"].as_object().expect("properties object");

        assert_eq!(
            props.get("name").and_then(|v| v.as_str()),
            Some("String"),
            "{json}"
        );
        assert_eq!(
            props.get("age").and_then(|v| v.as_str()),
            Some("Integer"),
            "{json}"
        );
    }

    /// #1149. The engine tells the user when a path mode it was not asked for
    /// changed the answer -- and stays quiet the rest of the time.
    ///
    /// The rows are asserted alongside the notification in every case. A
    /// diagnostic that came at the cost of a changed answer would be a
    /// regression, not a feature, and this is the test that would catch it.
    #[tokio::test]
    async fn an_implicit_path_mode_that_changed_the_answer_is_reported() {
        async fn ask(setup: &[&str], q: &str) -> (usize, Vec<String>) {
            let state = AppState {
                store: Arc::new(RwLock::new(GraphStore::new())),
                engine: Arc::new(QueryEngine::new()),
                data_path: None,
                tenant_manager: None,
                embed_pipeline: None,
                embed_cache: Arc::new(RwLock::new(std::collections::HashMap::new())),
                persistence: None,
            snapshot_key: None,
                transactions: Default::default(),
                query_catalogs: Default::default(),
            };
            let app = Router::new()
                .route("/api/query", axum::routing::post(query_handler))
                .with_state(state);
            let mut last = serde_json::Value::Null;
            for stmt in setup.iter().chain(std::iter::once(&q)) {
                let body = serde_json::json!({ "query": stmt, "graph": "default" });
                let req = Request::builder()
                    .method("POST")
                    .uri("/api/query")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap();
                let response = app.clone().oneshot(req).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK, "{stmt}");
                let bytes = response.into_body().collect().await.unwrap().to_bytes();
                last = serde_json::from_slice(&bytes).unwrap();
            }
            let codes = last["notifications"]
                .as_array()
                .expect("notifications array")
                .iter()
                .map(|n| n["code"].as_str().unwrap().to_string())
                .collect();
            (last["records"].as_array().expect("records").len(), codes)
        }

        // Two nodes and two edges, so `m -> n -> m` is a cycle. A bare `*1..4`
        // is TRAIL and finds 2 paths; the standard's unrestricted reading finds 4.
        const CYCLE: &[&str] = &[
            r#"CREATE (a:N {name:"m"})-[:E]->(b:N {name:"n"})"#,
            r#"MATCH (a:N {name:"n"}),(b:N {name:"m"}) CREATE (a)-[:E]->(b)"#,
        ];
        const CHAIN: &[&str] =
            &[r#"CREATE (a:N {name:"a"})-[:E]->(b:N {name:"b"})-[:E]->(c:N {name:"c"})"#];
        let code = crate::query::executor::operator::notifications::PATH_MODE_AFFECTS_RESULT;

        // The mode was not stated and it mattered: say so, and return TRAIL's rows.
        let (rows, codes) = ask(
            CYCLE,
            r#"MATCH p=(x:N)-[:E*1..4]->(y:N) WHERE x.name="m" RETURN x.name"#,
        )
        .await;
        assert_eq!(rows, 2, "TRAIL's answer must not change");
        assert_eq!(codes, vec![code.to_string()]);

        // The same query with no named path takes a different route through the
        // planner. It must report the same thing, or the diagnostic is a lottery.
        let (rows, codes) = ask(
            CYCLE,
            r#"MATCH (x:N)-[:E*1..4]->(y:N) WHERE x.name="m" RETURN x.name"#,
        )
        .await;
        assert_eq!(rows, 2);
        assert_eq!(
            codes,
            vec![code.to_string()],
            "unnamed path must report too"
        );

        // The user wrote TRAIL. They chose; telling them is noise.
        let (rows, codes) = ask(
            CYCLE,
            r#"MATCH p=TRAIL (x:N)-[:E*1..4]->(y:N) WHERE x.name="m" RETURN x.name"#,
        )
        .await;
        assert_eq!(rows, 2);
        assert!(
            codes.is_empty(),
            "an explicit TRAIL must be silent: {codes:?}"
        );

        // The user wrote WALK. They get the standard's four paths and no advice.
        let (rows, codes) = ask(
            CYCLE,
            r#"MATCH p=WALK (x:N)-[:E*1..4]->(y:N) WHERE x.name="m" RETURN x.name"#,
        )
        .await;
        assert_eq!(rows, 4, "WALK's answer must not change");
        assert!(
            codes.is_empty(),
            "an explicit WALK must be silent: {codes:?}"
        );

        // One hop cannot reuse an edge, so the mode cannot matter.
        let (rows, codes) = ask(
            CYCLE,
            r#"MATCH p=(x:N)-[:E*1..1]->(y:N) WHERE x.name="m" RETURN x.name"#,
        )
        .await;
        assert_eq!(rows, 1);
        assert!(codes.is_empty(), "*1..1 must be silent: {codes:?}");

        // No cycle, so no edge is ever reused and the two readings agree.
        let (rows, codes) = ask(
            CHAIN,
            r#"MATCH p=(x:N)-[:E*1..4]->(y:N) WHERE x.name="a" RETURN x.name"#,
        )
        .await;
        assert_eq!(rows, 2);
        assert!(
            codes.is_empty(),
            "an acyclic graph must be silent: {codes:?}"
        );
    }

    /// The result cache is opt-in per request, and the envelope says which
    /// answer you got (#1153).
    #[tokio::test]
    async fn the_result_cache_is_opt_in_and_declared_in_the_envelope() {
        use crate::graph::Label;
        let mut store = GraphStore::new();
        for _ in 0..5 {
            store.create_node_with_labels([Label::new("Row")]);
        }
        let state = AppState {
            store: Arc::new(RwLock::new(store)),
            engine: Arc::new(QueryEngine::new()),
            data_path: None,
            tenant_manager: None,
            embed_pipeline: None,
            embed_cache: Arc::new(RwLock::new(std::collections::HashMap::new())),
            persistence: None,
            snapshot_key: None,
            transactions: Default::default(),
            query_catalogs: Default::default(),
        };
        let engine = state.engine.clone();
        let app = Router::new()
            .route("/api/query", axum::routing::post(query_handler))
            .with_state(state);

        async fn ask(app: &Router, body: &str) -> serde_json::Value {
            let req = Request::builder()
                .method("POST")
                .uri("/api/query")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            let response = app.clone().oneshot(req).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            serde_json::from_slice(&bytes).unwrap()
        }

        const Q: &str = r#"{"query":"MATCH (n:Row) RETURN count(n) AS n","graph":"default""#;

        // No `cache` field: off. A benchmark that forgets the field must
        // measure the engine.
        let j = ask(&app, &format!("{Q}}}")).await;
        assert_eq!(j["cached"], serde_json::json!(false), "{j}");
        let j = ask(&app, &format!("{Q}}}")).await;
        assert_eq!(
            j["cached"],
            serde_json::json!(false),
            "repeat still uncached: {j}"
        );
        assert_eq!(
            engine.result_cache_len(),
            0,
            "default path populated the cache"
        );

        // Opt in: first call computes, second is served.
        let j = ask(&app, &format!("{Q},\"cache\":true}}")).await;
        assert_eq!(
            j["cached"],
            serde_json::json!(false),
            "first opt-in call: {j}"
        );
        let j = ask(&app, &format!("{Q},\"cache\":true}}")).await;
        assert_eq!(
            j["cached"],
            serde_json::json!(true),
            "second opt-in call missed: {j}"
        );
        let rows_cached = j["records"].clone();

        // Bypass on a warm cache, without restarting anything.
        let j = ask(&app, &format!("{Q},\"cache\":false}}")).await;
        assert_eq!(
            j["cached"],
            serde_json::json!(false),
            "bypass was ignored: {j}"
        );
        assert_eq!(j["records"], rows_cached, "bypass returned different rows");
    }

    #[tokio::test]
    async fn query_results_are_ordered_and_carry_provenance() {
        use crate::graph::Label;
        // Twelve nodes, because with two the `HashMap` order this replaced
        // would come out ascending half the time and the test would flake
        // green rather than fail.
        let mut store = GraphStore::new();
        for _ in 0..12 {
            store.create_node_with_labels([Label::new("Row")]);
        }
        let state = AppState {
            store: Arc::new(RwLock::new(store)),
            engine: Arc::new(QueryEngine::new().with_plan_hash(true)),
            data_path: None,
            tenant_manager: None,
            embed_pipeline: None,
            embed_cache: Arc::new(RwLock::new(std::collections::HashMap::new())),
            persistence: None,
            snapshot_key: None,
            transactions: Default::default(),
            query_catalogs: Default::default(),
        };
        let app = Router::new()
            .route("/api/query", axum::routing::post(query_handler))
            .with_state(state);

        let req = Request::builder()
            .method("POST")
            .uri("/api/query")
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"query":"MATCH (n:Row) RETURN n","graph":"default"}"#,
            ))
            .unwrap();
        let response = app.oneshot(req).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

        let ids: Vec<u64> = json["nodes"]
            .as_array()
            .expect("nodes array")
            .iter()
            .map(|n| n["id"].as_str().unwrap().parse::<u64>().unwrap())
            .collect();
        assert_eq!(ids.len(), 12, "{json}");
        assert!(
            ids.windows(2).all(|w| w[0] < w[1]),
            "nodes came back unordered, so two identical queries can differ: {ids:?}"
        );

        // TRUST-06: a result names the build and the snapshot it came from.
        assert_eq!(
            json["engine_version"].as_str(),
            Some(crate::VERSION),
            "{json}"
        );
        assert!(json["snapshot_version"].is_u64(), "{json}");
        let h = json["plan_hash"].as_str().expect("plan_hash");
        assert!(
            h.len() == 16 && h.chars().all(|c| c.is_ascii_hexdigit()),
            "{json}"
        );
    }

    #[test]
    fn merged_properties_prefer_the_column_over_the_row() {
        use crate::graph::PropertyValue;
        // The column holds the current value; the row can hold a superseded
        // one, so the column wins -- the same order `resolve_property` uses.
        let mut store = GraphStore::new();
        let id = store.create_node("N");
        if let Some(node) = store.get_node_mut(id) {
            node.set_property("k", PropertyValue::Integer(1));
            node.set_property("row_only", PropertyValue::Integer(9));
        }
        store.set_column_property(id, "k", PropertyValue::Integer(2));

        let merged = store.node_properties_merged(id);
        assert_eq!(
            merged.get("k"),
            Some(&PropertyValue::Integer(2)),
            "column wins"
        );
        assert_eq!(
            merged.get("row_only"),
            Some(&PropertyValue::Integer(9)),
            "a row-only property is still returned"
        );
    }

    #[test]
    fn merged_properties_of_an_imported_graph_are_not_empty() {
        use crate::graph::PropertyValue;
        let store = imported_graph();
        let merged = store.node_properties_merged(crate::graph::NodeId::new(1));
        assert_eq!(merged.len(), 2, "{merged:?}");
        assert_eq!(
            merged.get("name"),
            Some(&PropertyValue::String("p0".to_string()))
        );
        assert_eq!(merged.get("age"), Some(&PropertyValue::Integer(0)));
    }

    /// A state with an empty store and nothing else, for `snapshot_hash`.
    fn bare_state() -> AppState {
        AppState {
            store: Arc::new(RwLock::new(GraphStore::new())),
            engine: Arc::new(QueryEngine::new()),
            data_path: None,
            tenant_manager: None,
            embed_pipeline: None,
            embed_cache: Arc::new(RwLock::new(std::collections::HashMap::new())),
            persistence: None,
            snapshot_key: None,
            transactions: Default::default(),
            query_catalogs: Default::default(),
        }
    }

    #[tokio::test]
    async fn snapshot_hash_is_returned_when_asked_and_names_the_data() {
        // TRUST-06 (#1706): engine version, plan hash and a content hash of the
        // snapshot, the last on request.
        let state = bare_state();
        let store = Arc::clone(&state.store);
        let app = Router::new()
            .route("/api/query", axum::routing::post(query_handler))
            .with_state(state);
        let hash_of = |s: &GraphStore| crate::snapshot::content_hash::content_hash(s);

        let (status, j) = post_query(app.clone(), r#"{"query":"CREATE (:T {n: 1})"}"#).await;
        assert_eq!(status, StatusCode::OK, "{j}");
        assert!(j.get("snapshot_hash").is_none(), "not asked for, so not computed: {j}");
        assert!(j["snapshot_version"].is_u64(), "{j}");

        let (_, j) = post_query(
            app.clone(),
            r#"{"query":"MATCH (t:T) RETURN t.n","include_snapshot_hash":true}"#,
        )
        .await;
        let read = j["snapshot_hash"].as_str().expect("asked for").to_string();
        assert!(read.starts_with("sha256:") && read.len() == 7 + 64, "{read}");
        assert_eq!(read, hash_of(&*store.read().await), "the hash of the data the read saw");
        assert!(j["snapshot_version"].is_u64(), "snapshot_version stays on every response: {j}");

        let (_, j) = post_query(
            app.clone(),
            r#"{"query":"CREATE (:T {n: 2})","include_snapshot_hash":true}"#,
        )
        .await;
        let written = j["snapshot_hash"].as_str().expect("asked for").to_string();
        assert_ne!(written, read, "a write changes the data, so the hash");
        assert_eq!(written, hash_of(&*store.read().await), "the data after the write");

        // Derived from the data, not a counter: another server holding the same
        // graph answers the same hash, as the same server would after a restart.
        let other = Router::new()
            .route("/api/query", axum::routing::post(query_handler))
            .with_state(bare_state());
        post_query(other.clone(), r#"{"query":"CREATE (:T {n: 1})"}"#).await;
        post_query(other.clone(), r#"{"query":"CREATE (:T {n: 2})"}"#).await;
        let (_, j) = post_query(other, r#"{"query":"RETURN 1","include_snapshot_hash":true}"#).await;
        assert_eq!(j["snapshot_hash"].as_str(), Some(written.as_str()), "{j}");
    }

    /// Helper: send a POST /api/query with the given body and return (status, json).
    async fn post_query(app: Router, body: &str) -> (StatusCode, serde_json::Value) {
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/query")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        (status, json)
    }

    /// Helper: send a GET /api/status and return (status, json).
    async fn get_status(app: Router) -> (StatusCode, serde_json::Value) {
        let response = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/api/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        (status, json)
    }

    // ==================== status_handler tests ====================

    #[tokio::test]
    async fn test_status_handler_empty_store() {
        let (app, _state) = test_app();
        let (status, json) = get_status(app).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["status"], "healthy");
        assert_eq!(json["version"], crate::VERSION);
        assert_eq!(json["storage"]["nodes"], 0);
        assert_eq!(json["storage"]["edges"], 0);
        assert_eq!(json["cache"]["hits"], 0);
        assert_eq!(json["cache"]["misses"], 0);
        assert_eq!(json["cache"]["size"], 0);
    }

    #[tokio::test]
    async fn test_status_handler_after_data_and_queries() {
        let (app, state) = test_app();

        // Seed data into the store
        {
            let mut store = crate::store_lock::write(&state.store).await;
            let alice = store.create_node("Person");
            store
                .get_node_mut(alice)
                .unwrap()
                .set_property("name", "Alice");
            let bob = store.create_node("Person");
            store.get_node_mut(bob).unwrap().set_property("name", "Bob");
            store.create_edge(alice, bob, "KNOWS").unwrap();
        }

        // Run a query through the engine to populate cache stats
        {
            let store_guard = crate::store_lock::read(&state.store).await;
            let _ = state
                .engine
                .execute("MATCH (n:Person) RETURN n", &*store_guard);
        }

        let (status, json) = get_status(app).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["status"], "healthy");
        assert_eq!(json["storage"]["nodes"], 2);
        assert_eq!(json["storage"]["edges"], 1);
        assert_eq!(json["cache"]["misses"], 1);
        assert_eq!(json["cache"]["size"], 1);
    }

    // ==================== query_handler read tests ====================

    #[tokio::test]
    async fn test_query_handler_match_empty_store() {
        let (app, _state) = test_app();

        let (status, json) = post_query(app, r#"{"query": "MATCH (n:Person) RETURN n"}"#).await;

        assert_eq!(status, StatusCode::OK);
        assert!(json["nodes"].as_array().unwrap().is_empty());
        assert!(json["edges"].as_array().unwrap().is_empty());
        assert_eq!(json["columns"], json!(["n"]));
        assert!(json["records"].as_array().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_query_handler_match_returns_nodes() {
        let (app, state) = test_app();

        // Seed data
        {
            let mut store = crate::store_lock::write(&state.store).await;
            let alice = store.create_node("Person");
            store
                .get_node_mut(alice)
                .unwrap()
                .set_property("name", "Alice");
            store
                .get_node_mut(alice)
                .unwrap()
                .set_property("age", 30i64);
        }

        let (status, json) = post_query(app, r#"{"query": "MATCH (n:Person) RETURN n"}"#).await;

        assert_eq!(status, StatusCode::OK);
        // Should return exactly 1 node
        let nodes = json["nodes"].as_array().unwrap();
        assert_eq!(nodes.len(), 1);

        let node = &nodes[0];
        assert!(node["id"].is_string());
        assert!(node["labels"]
            .as_array()
            .unwrap()
            .contains(&json!("Person")));
        assert_eq!(node["properties"]["name"], "Alice");
        assert_eq!(node["properties"]["age"], 30);

        // Records should also contain 1 row
        let records = json["records"].as_array().unwrap();
        assert_eq!(records.len(), 1);
    }

    #[tokio::test]
    async fn test_query_handler_match_property_projection() {
        let (app, state) = test_app();

        // Seed data
        {
            let mut store = crate::store_lock::write(&state.store).await;
            let n = store.create_node("Person");
            store.get_node_mut(n).unwrap().set_property("name", "Bob");
        }

        let (status, json) =
            post_query(app, r#"{"query": "MATCH (n:Person) RETURN n.name"}"#).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["columns"], json!(["n.name"]));

        // Property values go through Value::Property branch
        let records = json["records"].as_array().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0][0], "Bob");
    }

    #[tokio::test]
    async fn test_query_handler_match_edge_traversal() {
        let (app, state) = test_app();

        // Seed data: Alice -[:KNOWS]-> Bob
        {
            let mut store = crate::store_lock::write(&state.store).await;
            let alice = store.create_node("Person");
            store
                .get_node_mut(alice)
                .unwrap()
                .set_property("name", "Alice");
            let bob = store.create_node("Person");
            store.get_node_mut(bob).unwrap().set_property("name", "Bob");
            store.create_edge(alice, bob, "KNOWS").unwrap();
        }

        let (status, json) = post_query(
            app,
            r#"{"query": "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r, b"}"#,
        )
        .await;

        assert_eq!(status, StatusCode::OK);

        let records = json["records"].as_array().unwrap();
        assert_eq!(records.len(), 1);

        // Should have edges populated
        let edges = json["edges"].as_array().unwrap();
        assert_eq!(edges.len(), 1);
        let edge = &edges[0];
        assert!(edge["id"].is_string());
        assert!(edge["source"].is_string());
        assert!(edge["target"].is_string());
        assert_eq!(edge["type"], "KNOWS");

        // Should have 2 nodes (Alice and Bob)
        let nodes = json["nodes"].as_array().unwrap();
        assert_eq!(nodes.len(), 2);
    }

    // ==================== query_handler write tests ====================

    #[tokio::test]
    async fn test_query_handler_create_node() {
        let (app, state) = test_app();

        let (status, _json) = post_query(
            app,
            r#"{"query": "CREATE (n:Movie {title: \"Inception\", year: 2010})"}"#,
        )
        .await;

        assert_eq!(status, StatusCode::OK);

        // Verify the node was actually created in the store
        let store = crate::store_lock::read(&state.store).await;
        assert_eq!(store.node_count(), 1);
    }

    #[tokio::test]
    async fn test_query_handler_create_with_edge() {
        let (app, state) = test_app();

        let (status, _json) =
            post_query(app, r#"{"query": "CREATE (a:Person {name: 'Alice'})"}"#).await;

        assert_eq!(status, StatusCode::OK);

        // Verify node was created
        let store = crate::store_lock::read(&state.store).await;
        assert_eq!(store.node_count(), 1);
    }

    #[tokio::test]
    async fn test_query_handler_return_integer_property() {
        let (app, state) = test_app();

        // Seed data with integer property
        {
            let mut store = crate::store_lock::write(&state.store).await;
            let n = store.create_node("Person");
            store.get_node_mut(n).unwrap().set_property("age", 30i64);
        }

        let (status, json) = post_query(app, r#"{"query": "MATCH (n:Person) RETURN n.age"}"#).await;

        assert_eq!(status, StatusCode::OK);
        let records = json["records"].as_array().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0][0], 30);
    }

    // ==================== query_handler error tests ====================

    #[tokio::test]
    async fn test_query_handler_parse_error() {
        let (app, _state) = test_app();

        let (status, json) = post_query(app, r#"{"query": "THIS IS NOT VALID CYPHER!!!"}"#).await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(json["error"].is_string());
        assert!(!json["error"].as_str().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_query_handler_malformed_json_returns_error() {
        let (app, _state) = test_app();

        // Sending malformed JSON — axum's Json extractor returns 422
        let req: Request<Body> = Request::builder()
            .method("POST")
            .uri("/api/query")
            .header("content-type", "application/json")
            .body(Body::from("not json"))
            .unwrap();
        let response = app.oneshot(req).await.unwrap();

        // Axum returns 400 Bad Request for deserialization failures
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_query_handler_missing_content_type() {
        let (app, _state) = test_app();

        // Missing content-type header — axum's Json extractor rejects
        let req: Request<Body> = Request::builder()
            .method("POST")
            .uri("/api/query")
            .body(Body::from(r#"{"query": "MATCH (n) RETURN n"}"#))
            .unwrap();
        let response = app.oneshot(req).await.unwrap();

        // Axum returns 415 Unsupported Media Type when content-type is missing
        assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    // ==================== Value branch coverage tests ====================

    #[tokio::test]
    async fn test_query_handler_null_value() {
        let (app, state) = test_app();

        // Seed a node without 'age' property
        {
            let mut store = crate::store_lock::write(&state.store).await;
            let n = store.create_node("Person");
            store.get_node_mut(n).unwrap().set_property("name", "Alice");
        }

        // Accessing a missing property returns null
        let (status, json) = post_query(app, r#"{"query": "MATCH (n:Person) RETURN n.age"}"#).await;

        assert_eq!(status, StatusCode::OK);
        let records = json["records"].as_array().unwrap();
        assert_eq!(records.len(), 1);
        assert!(records[0][0].is_null(), "Missing property should be null");
    }

    #[tokio::test]
    async fn test_query_handler_named_path() {
        let (app, state) = test_app();

        // Seed data with a path
        {
            let mut store = crate::store_lock::write(&state.store).await;
            let a = store.create_node("Person");
            store.get_node_mut(a).unwrap().set_property("name", "Alice");
            let b = store.create_node("Person");
            store.get_node_mut(b).unwrap().set_property("name", "Bob");
            store.create_edge(a, b, "KNOWS").unwrap();
        }

        // Named path query: p = (a)-[]->(b) RETURN p
        let (status, json) = post_query(
            app,
            r#"{"query": "MATCH p = (a:Person)-[:KNOWS]->(b:Person) RETURN p"}"#,
        )
        .await;

        assert_eq!(status, StatusCode::OK);
        let records = json["records"].as_array().unwrap();
        assert_eq!(records.len(), 1);

        // Path JSON should have nodes, edges, and length
        let path = &records[0][0];
        assert!(path["nodes"].is_array());
        assert!(path["edges"].is_array());
        assert!(path["length"].is_number());
        assert_eq!(path["nodes"].as_array().unwrap().len(), 2);
        assert_eq!(path["edges"].as_array().unwrap().len(), 1);
        assert_eq!(path["length"], 1);
    }

    #[tokio::test]
    async fn test_query_handler_multiple_columns() {
        let (app, state) = test_app();

        {
            let mut store = crate::store_lock::write(&state.store).await;
            let n = store.create_node("Person");
            store.get_node_mut(n).unwrap().set_property("name", "Alice");
            store.get_node_mut(n).unwrap().set_property("age", 30i64);
        }

        let (status, json) = post_query(
            app,
            r#"{"query": "MATCH (n:Person) RETURN n.name, n.age, n"}"#,
        )
        .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["columns"].as_array().unwrap().len(), 3);

        // Each record row should have 3 values
        let records = json["records"].as_array().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].as_array().unwrap().len(), 3);
        // First value: property string
        assert_eq!(records[0][0], "Alice");
        // Second value: property integer
        assert_eq!(records[0][1], 30);
        // Third value: node object
        assert!(records[0][2]["id"].is_string());
    }

    #[tokio::test]
    async fn test_query_handler_node_deduplication() {
        let (app, state) = test_app();

        // Create 2 nodes with edges between them
        {
            let mut store = crate::store_lock::write(&state.store).await;
            let a = store.create_node("Person");
            store.get_node_mut(a).unwrap().set_property("name", "Alice");
            let b = store.create_node("Person");
            store.get_node_mut(b).unwrap().set_property("name", "Bob");
            store.create_edge(a, b, "KNOWS").unwrap();
        }

        // Query returns both nodes
        let (status, json) = post_query(
            app,
            r#"{"query": "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, b"}"#,
        )
        .await;

        assert_eq!(status, StatusCode::OK);

        // The nodes map should deduplicate — 2 unique nodes
        let nodes = json["nodes"].as_array().unwrap();
        assert_eq!(nodes.len(), 2);
    }

    #[tokio::test]
    async fn test_query_handler_profile_no_panic() {
        let (app, state) = test_app();

        // Seed data
        {
            let mut store = crate::store_lock::write(&state.store).await;
            let n = store.create_node("Person");
            store.get_node_mut(n).unwrap().set_property("name", "Alice");
        }

        // PROFILE should not panic — returns plan-format RecordBatch
        let (status, json) =
            post_query(app, r#"{"query": "PROFILE MATCH (n:Person) RETURN n"}"#).await;

        assert_eq!(status, StatusCode::OK);
        // Should have plan column in records
        let records = json["records"].as_array().unwrap();
        assert_eq!(records.len(), 1);
    }

    #[tokio::test]
    async fn test_query_handler_count_star() {
        let (app, state) = test_app();

        {
            let mut store = crate::store_lock::write(&state.store).await;
            store.create_node("Person");
            store.create_node("Person");
        }

        let (status, json) = post_query(
            app,
            r#"{"query": "MATCH (n:Person) RETURN count(*) AS total"}"#,
        )
        .await;

        assert_eq!(status, StatusCode::OK);
        let records = json["records"].as_array().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0][0], 2);
    }

    #[tokio::test]
    async fn test_query_handler_edge_with_properties() {
        let (app, state) = test_app();

        // Create an edge with properties
        {
            let mut store = crate::store_lock::write(&state.store).await;
            let a = store.create_node("Person");
            store.get_node_mut(a).unwrap().set_property("name", "Alice");
            let b = store.create_node("Person");
            store.get_node_mut(b).unwrap().set_property("name", "Bob");
            let eid = store.create_edge(a, b, "FRIENDS").unwrap();
            store.set_edge_property_sparse(eid, "since", PropertyValue::Integer(2020));
        }

        let (status, json) = post_query(
            app,
            r#"{"query": "MATCH (a:Person)-[r:FRIENDS]->(b:Person) RETURN r"}"#,
        )
        .await;

        assert_eq!(status, StatusCode::OK);

        let edges = json["edges"].as_array().unwrap();
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0]["type"], "FRIENDS");
        assert_eq!(edges[0]["properties"]["since"], 2020);
    }

    // ==================== query_handler graph param tests ====================

    #[tokio::test]
    async fn test_query_handler_default_graph_param() {
        // When no graph field is sent, should default to "default"
        let (app, _state) = test_app();

        let (status, _json) = post_query(app, r#"{"query": "MATCH (n) RETURN n"}"#).await;

        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn test_query_handler_rejects_non_default_graph() {
        // This previously asserted OK, on the belief that the graph argument selected a
        // graph. It never did -- the query ran against the single default store, so two
        // datasets loaded into different graph names merged with no error (#366). A build
        // that serves one graph must refuse the argument rather than quietly ignore it.
        let (app, _state) = test_app();

        let (status, json) = post_query(
            app,
            r#"{"query": "MATCH (n) RETURN n", "graph": "test_graph"}"#,
        )
        .await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["graph"], "test_graph");
        assert!(
            json["error"]
                .as_str()
                .unwrap_or_default()
                .contains("single graph"),
            "error should explain why: {json:?}"
        );
    }

    #[tokio::test]
    async fn test_query_handler_accepts_default_graph_explicitly() {
        let (app, _state) = test_app();

        let (status, _json) = post_query(
            app,
            r#"{"query": "MATCH (n) RETURN n", "graph": "default"}"#,
        )
        .await;

        assert_eq!(status, StatusCode::OK);
    }

    /// The reproduction from #1094: writes over HTTP returned 200 and reached no
    /// storage, so a restart with `--data-path` set found an empty graph. Neither
    /// statement here has a `RETURN` clause, which is the case the older persist
    /// loop -- it walked the result bindings -- could not see at all.
    #[tokio::test]
    async fn http_writes_reach_storage() {
        let dir = tempfile::tempdir().unwrap();
        let pm =
            std::sync::Arc::new(crate::persistence::PersistenceManager::new(dir.path()).unwrap());
        pm.tenants()
            .create_tenant("default".to_string(), "default".to_string(), None)
            .ok();

        let state = AppState {
            store: Arc::new(RwLock::new(GraphStore::new())),
            engine: Arc::new(QueryEngine::new()),
            data_path: None,
            tenant_manager: None,
            embed_pipeline: None,
            embed_cache: Arc::new(RwLock::new(std::collections::HashMap::new())),
            persistence: Some(std::sync::Arc::clone(&pm)),
            snapshot_key: None,
            transactions: Default::default(),
            query_catalogs: Default::default(),
        };
        let app = Router::new()
            .route("/api/query", post(query_handler))
            .with_state(state.clone());

        for name in ["ada", "grace"] {
            let (status, _) = post_query(
                app.clone(),
                &format!(
                    r#"{{"query": "CREATE (p:Person {{name: \"{name}\"}})", "graph": "default"}}"#
                ),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
        }

        // What a restart would load.
        pm.checkpoint().unwrap();
        let (nodes, _edges) = pm.recover("default").unwrap();
        let mut names: Vec<String> = nodes
            .iter()
            .map(|n| n.properties.get("name").unwrap().to_string())
            .collect();
        names.sort();
        assert_eq!(names.len(), 2, "two 200s and {} nodes on disk", names.len());
        assert!(
            names[0].contains("ada") && names[1].contains("grace"),
            "{names:?}"
        );
    }

    /// Build an `AppState` backed by a real `PersistenceManager`, and hand back the
    /// manager so a test can ask what a restart would load.
    fn state_with_persistence() -> (
        AppState,
        std::sync::Arc<crate::persistence::PersistenceManager>,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let pm =
            std::sync::Arc::new(crate::persistence::PersistenceManager::new(dir.path()).unwrap());
        pm.tenants()
            .create_tenant("default".to_string(), "default".to_string(), None)
            .ok();
        let state = AppState {
            store: Arc::new(RwLock::new(GraphStore::new())),
            engine: Arc::new(QueryEngine::new()),
            data_path: None,
            tenant_manager: None,
            embed_pipeline: None,
            embed_cache: Arc::new(RwLock::new(std::collections::HashMap::new())),
            persistence: Some(std::sync::Arc::clone(&pm)),
            snapshot_key: None,
            transactions: Default::default(),
            query_catalogs: Default::default(),
        };
        (state, pm, dir)
    }

    /// `/api/import/json` is an ingest path, and REL-06 is about ingest paths. It
    /// wrote to memory and returned `{"status":"ok"}` with nothing on disk (#1106).
    #[tokio::test]
    async fn json_import_reaches_storage() {
        let (state, pm, _dir) = state_with_persistence();
        let app = Router::new()
            .route("/api/import/json", post(import_json_handler))
            .with_state(state.clone());

        let body = r#"{"label":"Person","nodes":[{"name":"ada"},{"name":"grace"}]}"#;
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/import/json")
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        assert_eq!(
            crate::store_lock::read(&state.store).await.node_count(),
            2,
            "imported into memory"
        );
        pm.checkpoint().unwrap();
        let (nodes, _) = pm.recover("default").unwrap();
        assert_eq!(
            nodes.len(),
            2,
            "the import returned ok and a restart found {} nodes",
            nodes.len()
        );
    }

    /// Post a CSV upload as multipart, the way the endpoint is actually called.
    async fn post_csv(app: Router, label: &str, csv: &str) -> (StatusCode, serde_json::Value) {
        const B: &str = "X-BOUNDARY";
        let body = format!(
            "--{B}\r\nContent-Disposition: form-data; name=\"label\"\r\n\r\n{label}\r\n\
             --{B}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"x.csv\"\r\n\r\n{csv}\r\n\
             --{B}--\r\n"
        );
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/import/csv")
                    .header("content-type", format!("multipart/form-data; boundary={B}"))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    /// `/api/import/csv` split on the delimiter, so a comma inside a quoted field
    /// became a field separator and every column after it shifted by one. The
    /// import still reported `"status": "ok"` with the right node count, which is
    /// what made it a LANG-03 case rather than a crash (#1105).
    #[tokio::test]
    async fn a_quoted_comma_does_not_shift_the_columns() {
        let (state, _pm, _dir) = state_with_persistence();
        let app = Router::new()
            .route("/api/import/csv", post(import_csv_handler))
            .with_state(state.clone());

        let (status, json) =
            post_csv(app, "Person", "name,age,city\n\"Doe, Jane\",42,Pune\n").await;
        assert_eq!(status, StatusCode::OK, "{json}");
        assert_eq!(json["nodes_created"], 1);

        let store = crate::store_lock::read(&state.store).await;
        let node_id = store.get_nodes_by_label(&"Person".into())[0].id;
        // Through the merged view, not `node.properties` (#1505). Since #1188
        // `set_node_property` writes the column and deliberately drops the row
        // shadow, so a node written by any ordinary path has an empty
        // `properties` map. This test read the map directly and passed only
        // because CSV import was the outlier that still wrote row storage --
        // it was asserting where the value was stored, not the column shift it
        // is named for. `merged_node_properties` exists for exactly this
        // reason (#333).
        let merged = store.node_properties_full(node_id);
        let prop = |k: &str| merged.get(k).cloned();
        // Compared as values, not as rendered strings: `PropertyValue`'s `Display`
        // quotes strings, so `to_string()` would pass on a shifted column too.
        assert_eq!(
            prop("name"),
            Some(PropertyValue::String("Doe, Jane".into()))
        );
        assert_eq!(prop("age"), Some(PropertyValue::Integer(42)));
        assert_eq!(prop("city"), Some(PropertyValue::String("Pune".into())));
    }

    /// A quoted field containing a newline is one record, not two. The old reader
    /// walked `csv_text.lines()`, so it made a second, short row.
    #[tokio::test]
    async fn a_quoted_newline_is_one_record() {
        let (state, _pm, _dir) = state_with_persistence();
        let app = Router::new()
            .route("/api/import/csv", post(import_csv_handler))
            .with_state(state.clone());

        let (status, json) =
            post_csv(app, "Note", "title,body\nfirst,\"line one\nline two\"\n").await;
        assert_eq!(status, StatusCode::OK, "{json}");
        assert_eq!(
            json["nodes_created"], 1,
            "a quoted newline made a second node"
        );
        assert_eq!(crate::store_lock::read(&state.store).await.node_count(), 1);
    }

    /// A row with the wrong number of fields used to be truncated in silence: the
    /// node was created with a subset of its properties and the response still said
    /// ok. It is now a 400, and -- because the file is validated before the store is
    /// touched -- the rows before it are not left behind either.
    #[tokio::test]
    async fn a_ragged_row_is_rejected_and_leaves_nothing_behind() {
        let (state, _pm, _dir) = state_with_persistence();
        let app = Router::new()
            .route("/api/import/csv", post(import_csv_handler))
            .with_state(state.clone());

        let (status, json) = post_csv(app, "Person", "name,age\nada,36\ngrace\nalan,41\n").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{json}");
        assert_eq!(
            crate::store_lock::read(&state.store).await.node_count(),
            0,
            "the rows before the ragged one were committed anyway"
        );
    }

    /// Post a multipart CSV upload with arbitrary text fields beside `file`.
    async fn post_csv_fields(
        app: Router,
        fields: &[(&str, &str)],
        csv: &str,
    ) -> (StatusCode, serde_json::Value) {
        const B: &str = "X-BOUNDARY";
        let mut body = String::new();
        for (k, v) in fields {
            body.push_str(&format!(
                "--{B}\r\nContent-Disposition: form-data; name=\"{k}\"\r\n\r\n{v}\r\n"
            ));
        }
        body.push_str(&format!(
            "--{B}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"x.csv\"\r\n\r\n{csv}\r\n--{B}--\r\n"
        ));
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/import/csv")
                    .header("content-type", format!("multipart/form-data; boundary={B}"))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    async fn post_json_import(
        app: Router,
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/import/json")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    fn import_router(state: AppState) -> Router {
        Router::new()
            .route("/api/import/csv", post(import_csv_handler))
            .route("/api/import/json", post(import_json_handler))
            .with_state(state)
    }

    /// An import "into tenant B" wrote to the one store this build serves --
    /// the default graph -- and `mutate` persisted it under B, so the rows were
    /// visible where they were not sent and recorded where they were not
    /// visible (#336). It is refused, as `/api/query` refuses it (#366), and
    /// neither graph is touched.
    #[tokio::test]
    async fn csv_import_into_another_tenant_does_not_land_in_the_default_graph() {
        let (state, pm, _dir) = state_with_persistence();
        let (status, json) = post_csv_fields(
            import_router(state.clone()),
            &[("label", "Person"), ("graph", "tenant_b")],
            "name\nada\n",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{json}");
        assert_eq!(
            crate::store_lock::read(&state.store).await.node_count(),
            0,
            "an import sent to tenant_b landed in the default graph"
        );
        pm.checkpoint().unwrap();
        let on_disk = pm.recover("tenant_b").map(|(n, _)| n.len()).unwrap_or(0);
        assert_eq!(on_disk, 0, "tenant_b's storage holds rows it never served");
    }

    #[tokio::test]
    async fn json_import_into_another_tenant_does_not_land_in_the_default_graph() {
        let (state, pm, _dir) = state_with_persistence();
        let (status, json) = post_json_import(
            import_router(state.clone()),
            serde_json::json!({"label": "Person", "graph": "tenant_b", "nodes": [{"name": "ada"}]}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{json}");
        assert_eq!(crate::store_lock::read(&state.store).await.node_count(), 0);
        pm.checkpoint().unwrap();
        let on_disk = pm.recover("tenant_b").map(|(n, _)| n.len()).unwrap_or(0);
        assert_eq!(on_disk, 0);
    }

    /// A credential bound to a tenant may not import into another graph --
    /// the default one included -- the check `/api/query` already makes (#1328).
    #[tokio::test]
    async fn a_tenant_bound_credential_cannot_import_into_the_default_graph() {
        const D: &str = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
        let cred = crate::auth::Credential::parse(&format!("bob:{D}:tenant=acme:roles=write"))
            .unwrap()
            .unwrap();
        let (state, _pm, _dir) = state_with_persistence();
        let app =
            import_router(state.clone()).layer(axum::Extension(crate::http::server::Subject(cred)));

        let (status, json) =
            post_csv_fields(app.clone(), &[("label", "Person")], "name\nada\n").await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{json}");
        let (status, json) = post_json_import(
            app,
            serde_json::json!({"label": "Person", "nodes": [{"name": "ada"}]}),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{json}");
        assert_eq!(crate::store_lock::read(&state.store).await.node_count(), 0);
    }

    /// Nodes, then the edges between them, the way the issue's loader does it:
    /// numeric keys imported as integers are matched by the text in the edge
    /// file, the other columns become the relationship's properties, and the
    /// edges reach storage.
    #[tokio::test]
    async fn csv_edge_import_connects_existing_nodes() {
        let (state, pm, _dir) = state_with_persistence();
        let app = import_router(state.clone());
        let (s, j) = post_csv_fields(
            app.clone(),
            &[("label", "Customer")],
            "c_custkey,name\n101,ada\n102,grace\n",
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{j}");
        let (s, j) = post_csv_fields(
            app.clone(),
            &[("label", "Order")],
            "o_orderkey\n50001\n50002\n50003\n",
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{j}");

        let (status, json) = post_csv_fields(
            app,
            &[
                ("import_mode", "edge"),
                ("source_label", "Customer"),
                ("source_key_col", "c_custkey"),
                ("target_label", "Order"),
                ("target_key_col", "o_orderkey"),
                ("edge_type", "PLACED"),
            ],
            "c_custkey,o_orderkey,channel\n101,50001,web\n101,50002,web\n102,50003,phone\n",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{json}");
        assert_eq!(json["import_mode"], "edge");
        assert_eq!(json["processed"], 3);
        assert_eq!(json["created"], 3);
        assert_eq!(json["skipped"], 0);

        let store = crate::store_lock::read(&state.store).await;
        assert_eq!(store.edge_count(), 3);
        let placed = store.get_edges_by_type(&"PLACED".into());
        assert_eq!(placed.len(), 3);
        for e in &placed {
            assert!(store
                .get_node(e.source)
                .unwrap()
                .has_label(&"Customer".into()));
            assert!(store.get_node(e.target).unwrap().has_label(&"Order".into()));
        }
        let ada = store
            .get_nodes_by_label(&"Customer".into())
            .into_iter()
            .find(|n| {
                store.node_property(n.id, "name") == Some(PropertyValue::String("ada".into()))
            })
            .unwrap()
            .id;
        let from_ada: Vec<_> = placed.iter().filter(|e| e.source == ada).collect();
        assert_eq!(from_ada.len(), 2);
        assert_eq!(
            store.edge_property(from_ada[0].id, "channel"),
            Some(PropertyValue::String("web".into())),
            "the non-key column did not become an edge property"
        );
        assert!(store.check_integrity().is_empty());
        drop(store);

        pm.checkpoint().unwrap();
        let (_, edges) = pm.recover("default").unwrap();
        assert_eq!(edges.len(), 3, "the edges did not reach storage");
    }

    /// A record whose endpoint does not exist never becomes a dangling edge
    /// (#1143). Strict, the default, refuses the whole file and writes nothing;
    /// `strict=false` skips and counts the bad records and imports the rest.
    #[tokio::test]
    async fn csv_edge_import_refuses_dangling_endpoints() {
        let (state, _pm, _dir) = state_with_persistence();
        let app = import_router(state.clone());
        let (s, j) = post_csv_fields(app.clone(), &[("label", "P")], "id\na\nb\n").await;
        assert_eq!(s, StatusCode::OK, "{j}");
        // Both ends are `:P` keyed on `id`, which one file cannot name twice,
        // so the columns are `from`/`to` and the property is given explicitly.
        let fields = [
            ("import_mode", "edge"),
            ("source_label", "P"),
            ("source_key_col", "from"),
            ("source_key_prop", "id"),
            ("target_label", "P"),
            ("target_key_col", "to"),
            ("target_key_prop", "id"),
            ("edge_type", "KNOWS"),
        ];
        let csv = "from,to\na,b\na,zzz\nqqq,b\n";

        let (status, json) = post_csv_fields(app.clone(), &fields, csv).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{json}");
        assert_eq!(json["missing_sources"], 1, "{json}");
        assert_eq!(json["missing_targets"], 1, "{json}");
        assert_eq!(json["created"], 0);
        assert_eq!(
            crate::store_lock::read(&state.store).await.edge_count(),
            0,
            "a strict import with a dangling record wrote the good ones anyway"
        );

        let mut lenient = fields.to_vec();
        lenient.push(("strict", "false"));
        let (status, json) = post_csv_fields(app, &lenient, csv).await;
        assert_eq!(status, StatusCode::OK, "{json}");
        assert_eq!(json["processed"], 3);
        assert_eq!(json["created"], 1);
        assert_eq!(json["skipped"], 2);
        let store = crate::store_lock::read(&state.store).await;
        assert_eq!(store.edge_count(), 1);
        assert!(store.check_integrity().is_empty());
    }

    /// Two nodes carrying the same key make the key ambiguous: the edge is not
    /// attached to whichever one a hash map happened to keep.
    #[tokio::test]
    async fn an_ambiguous_endpoint_key_is_refused() {
        let (state, _pm, _dir) = state_with_persistence();
        let app = import_router(state.clone());
        post_csv_fields(app.clone(), &[("label", "P")], "id\na\na\nb\n").await;
        let (status, json) = post_csv_fields(
            app,
            &[
                ("import_mode", "edge"),
                ("source_label", "P"),
                ("source_key_col", "from"),
                ("source_key_prop", "id"),
                ("target_label", "P"),
                ("target_key_col", "to"),
                ("target_key_prop", "id"),
                ("edge_type", "KNOWS"),
            ],
            "from,to\na,b\n",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{json}");
        assert_eq!(json["ambiguous"], 1, "{json}");
        assert_eq!(crate::store_lock::read(&state.store).await.edge_count(), 0);
    }

    /// The JSON importer takes the same edge mode, and its keys may be numbers.
    #[tokio::test]
    async fn json_edge_import_connects_existing_nodes() {
        let (state, _pm, _dir) = state_with_persistence();
        let app = import_router(state.clone());
        let (s, j) = post_json_import(
            app.clone(),
            serde_json::json!({"label": "City", "nodes": [{"id": 1}, {"id": 2}, {"id": 3}]}),
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{j}");

        let (status, json) = post_json_import(
            app,
            serde_json::json!({
                "import_mode": "edge",
                "source_label": "City", "source_key_col": "from", "source_key_prop": "id",
                "target_label": "City", "target_key_col": "to", "target_key_prop": "id",
                "edge_type": "ROAD",
                "strict": false,
                "edges": [
                    {"from": 1, "to": 2, "km": 12.5},
                    {"from": 2, "to": 3, "km": 4},
                    {"from": 3, "to": 99}
                ]
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{json}");
        assert_eq!(json["created"], 2, "{json}");
        assert_eq!(json["missing_targets"], 1, "{json}");
        let store = crate::store_lock::read(&state.store).await;
        assert_eq!(store.get_edges_by_type(&"ROAD".into()).len(), 2);
        assert!(store.check_integrity().is_empty());
    }

    /// An edge import with a field missing is refused rather than guessed.
    #[tokio::test]
    async fn an_edge_import_without_its_endpoint_fields_is_refused() {
        let (state, _pm, _dir) = state_with_persistence();
        let (status, json) = post_json_import(
            import_router(state),
            serde_json::json!({"import_mode": "edge", "edge_type": "R", "edges": [{}]}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{json}");
        assert!(
            json["error"].as_str().unwrap().contains("source_label"),
            "{json}"
        );
    }

    /// `UNWIND $rows AS row CREATE (...)` is the standard parameterised bulk insert
    /// and it was refused over HTTP with a 400: the write check only looked past the
    /// first keyword when the statement began with `MATCH`, so this went to the
    /// read-only executor (#1111). Two shapes here, both previously rejected, and
    /// each is checked all the way to what a restart would find.
    #[tokio::test]
    async fn writes_that_do_not_begin_with_match_reach_storage() {
        for (query, expected) in [
            ("UNWIND [1, 2, 3] AS x CREATE (:X {v: x})", 3),
            ("WITH 7 AS x CREATE (:X {v: x})", 1),
        ] {
            let (state, pm, _dir) = state_with_persistence();
            let app = Router::new()
                .route("/api/query", post(query_handler))
                .with_state(state.clone());

            let body = serde_json::json!({"query": query, "graph": "default"}).to_string();
            let (status, json) = post_query(app, &body).await;
            assert_eq!(status, StatusCode::OK, "{query} -> {json}");

            assert_eq!(crate::store_lock::read(&state.store).await.node_count(), expected, "{query}");
            pm.checkpoint().unwrap();
            let (nodes, _) = pm.recover("default").unwrap();
            assert_eq!(
                nodes.len(),
                expected,
                "{query} returned 200 and a restart found {} nodes",
                nodes.len()
            );
        }
    }

    /// The miss in #1106 was not that five handlers each forgot to persist. It was
    /// that each one took the write lock itself, so there was nowhere for the fix to
    /// live and nothing for a new handler to inherit. `AppState::mutate` is that
    /// place; this test is what keeps handlers in it.
    ///
    /// A handler that genuinely must not go through `mutate` says so on the line,
    /// with the mechanism that makes it durable instead.
    #[test]
    fn no_handler_takes_the_write_lock_outside_mutate() {
        let source = include_str!("handler.rs");
        let production = source
            .split("#[cfg(test)]")
            .next()
            .expect("handler.rs has a production region");

        let lines: Vec<&str> = production.lines().collect();
        let offenders: Vec<(usize, &str)> = lines
            .iter()
            .enumerate()
            .filter(|(_, l)| l.contains("store_lock::write("))
            // The waiver is a `persistence:` note in the comment block above the
            // line, so it has room to say *how* the path is durable instead.
            .filter(|(i, _)| {
                !lines[i.saturating_sub(6)..*i]
                    .iter()
                    .any(|c| c.trim_start().starts_with("//") && c.contains("persistence:"))
            })
            .map(|(i, l)| (i + 1, l.trim()))
            .collect();

        assert!(
            offenders.is_empty(),
            "these take the write lock directly, so whatever they change is not \
             journalled and does not survive a restart. Route them through \
             `AppState::mutate`, or write a `// persistence: <how>` note above the line if \
             the path is durable by another mechanism: {offenders:?}"
        );
    }
}

/// Which dialect a request asked for, defaulting to openCypher.
///
/// An unrecognised value is read as Cypher rather than refused: the field is an
/// opt-in to a different reading, and a typo should give the historical behaviour
/// rather than an error on a query that is otherwise fine. The chosen dialect is
/// echoed in the response so a caller can see which reading it got.
fn requested_dialect(payload: &QueryRequest) -> crate::query::Dialect {
    match payload.dialect.as_deref().map(str::to_ascii_lowercase).as_deref() {
        Some("gql") | Some("iso") | Some("iso-gql") => crate::query::Dialect::Gql,
        _ => crate::query::Dialect::Cypher,
    }
}

#[cfg(test)]
#[path = "handler_cov_tests.rs"]
mod cov_tests;

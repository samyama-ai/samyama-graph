//! MCP Resources (#2220): data a client reads when it needs it, by a
//! `samyama://` address, instead of every byte arriving in a tool's answer.
//!
//! | URI | What it reads |
//! |---|---|
//! | `samyama://default/schema` | the token-budgeted schema `graph_discover_schema` returns |
//! | `samyama://default/schema/{label}` | one label: its node count, and each property's types and sample values |
//! | `samyama://default/catalog/queries` | the question catalogue's entries, when one is served |
//! | `samyama://default/node/{id}` | one node with all its properties |
//! | `samyama://default/node/{id}/provenance` | where that node came from: source, licence, derivation path |
//! | `samyama://default/results/{cursor}?offset=N&limit=M` | a page of a tool answer that was cut |
//! | `samyama://default/diagnostics/slowlog` | the slow-query log, to an operator only |
//! | `samyama://default/diagnostics/backends` | which embedding and model providers are answering |
//! | `samyama://default/sdk/tools.d.ts` | the session's tools as TypeScript declarations |
//!
//! **Result cursors.** A tool answer cut by `max_rows` or the byte budget
//! keeps its first rows, and in a session it also carries a `resource_uri`
//! and a `summary` of every row: the client reads the rest a page at a time,
//! only if it needs them. The rows are held when the answer is made, so every
//! page is of the same answer even if the graph changes meanwhile. A session
//! holds at most [`MAX_CURSORS`]; the oldest goes first. A cursor holds at most
//! [`MAX_CURSOR_ROWS`] rows and [`MAX_CURSOR_BYTES`] of JSON, and says so
//! (`complete: false`) when it was cut. A request outside a session (HTTP with
//! no `Mcp-Session-Id`) has nowhere to keep a cursor, and its answer says how
//! to get one.
//!
//! **Subscriptions.** `resources/subscribe` on a schema URI asks to hear when
//! the graph's labels, relationship types or indexes change. The check runs
//! after each message the session sends; a change is announced with
//! `notifications/resources/updated` alongside that message's answer. Over
//! stdio the graph is a snapshot and never changes; over HTTP the
//! notification arrives on an event-stream answer, as `list_changed` does.
//!
//! **Not here.** `samyama://default/diagnostics/doctor` from #2220: `doctor`
//! is a `samyama-cli` command that checks a server from outside, and the
//! engine has nothing of its own to answer it with.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use serde_json::{json, Map, Value as J};

use super::{
    cell, known, node_json_raw, str_arg, McpServer, RenderOpts, Session, ToolError, ToolResult,
    INVALID_PARAMS,
};
use crate::graph::{GraphStore, Label, NodeId, PropertyValue};
use crate::query::RecordBatch;
use crate::query::QueryEngine;

/// Every URI this server answers starts with this.
pub const SCHEME: &str = "samyama://";

/// The graph MCP serves: over stdio the snapshot, over HTTP the default graph.
pub const GRAPH: &str = "default";

/// MCP's error code for a resource that does not exist.
pub const RESOURCE_NOT_FOUND: i64 = -32002;

/// The MIME type of `sdk/tools.d.ts`.
const TYPESCRIPT: &str = "application/typescript";

/// Result cursors one session keeps; the oldest is dropped past this.
pub const MAX_CURSORS: usize = 16;

/// Rows one cursor keeps.
pub const MAX_CURSOR_ROWS: usize = 10_000;

/// Bytes of JSON one cursor keeps.
pub const MAX_CURSOR_BYTES: usize = 4 * 1024 * 1024;

/// Default process-wide memory budget for all live MCP result cursors (256 MiB).
pub const DEFAULT_CURSOR_BUDGET_BYTES: usize = 256 * 1024 * 1024;

/// Environment variable overriding [`DEFAULT_CURSOR_BUDGET_BYTES`].
pub const CURSOR_BUDGET_ENV: &str = "SAMYAMA_MCP_CURSOR_BUDGET_BYTES";

/// Recently evicted cursor ids remembered so a later read can report eviction.
const RECENT_EVICTED_CAP: usize = 4096;

/// The most rows one page of a cursor returns, whatever `limit` asks.
pub const MAX_PAGE_ROWS: usize = 100;

/// Nodes of a label read to describe its properties.
pub const SAMPLE_NODES: usize = 100;

/// Sample values shown per property.
pub const SAMPLES_PER_PROPERTY: usize = 3;

/// Slow-query log entries the diagnostics resource returns.
pub const SLOWLOG_ENTRIES: usize = 50;

/// Distinct values counted per column in a cursor's summary; past this the
/// count is reported as at least this many.
pub const SUMMARY_DISTINCT_CAP: usize = 1000;

/// The key under which `bounded_as` hands a cut answer's rows to `call_tool`,
/// which moves them into a cursor and removes the key. Never sent.
pub(super) const ALL_ROWS: &str = "__all_rows";

/// Whether the rows under [`ALL_ROWS`] are every row of the answer.
pub(super) const ALL_ROWS_COMPLETE: &str = "__all_rows_complete";
/// The first row, when it alone was over `inline_budget_bytes` and so left
/// out of `rows` (#2549). A caller without a session gets it back, since it
/// has no cursor to page it from.
pub(super) const FIRST_ROW: &str = "__first_row";

/// Parse [`CURSOR_BUDGET_ENV`], falling back to [`DEFAULT_CURSOR_BUDGET_BYTES`]
/// when unset or invalid.
pub fn cursor_budget_from(value: Option<&str>) -> usize {
    let Some(raw) = value else { return DEFAULT_CURSOR_BUDGET_BYTES };
    match raw.trim().parse::<usize>() {
        Ok(bytes) => bytes,
        Err(e) => {
            tracing::warn!("{CURSOR_BUDGET_ENV}: invalid byte budget {raw:?} ({e}); using {DEFAULT_CURSOR_BUDGET_BYTES}");
            DEFAULT_CURSOR_BUDGET_BYTES
        }
    }
}

/// A cut answer's rows, stored serialized as `Box<str>` and parsed only on page
/// read so heap use matches what [`CursorPool`] accounts for (#2548).
#[derive(Debug)]
pub struct Cursor {
    pub columns: Vec<String>,
    pub rows: Vec<Box<str>>,
    /// Rows the answer had, which can be more than `rows` holds.
    pub row_count: usize,
    /// The tool whose answer this is.
    pub tool: String,
    /// Approximate in-memory footprint (struct + `Vec` buffers + string allocations).
    pub approx_bytes: usize,
}

impl Cursor {
    pub fn new(mut columns: Vec<String>, mut rows: Vec<Box<str>>, row_count: usize, mut tool: String) -> Self {
        columns.shrink_to_fit();
        rows.shrink_to_fit();
        tool.shrink_to_fit();
        let approx_bytes = std::mem::size_of::<Self>()
            + tool.capacity()
            + columns.capacity() * std::mem::size_of::<String>()
            + columns.iter().map(String::capacity).sum::<usize>()
            + rows.capacity() * std::mem::size_of::<Box<str>>()
            + rows.iter().map(|r| r.len()).sum::<usize>();
        Cursor { columns, rows, row_count, tool, approx_bytes }
    }

    /// True when the cursor holds every row of the answer.
    pub fn complete(&self) -> bool {
        self.rows.len() == self.row_count
    }
}

#[derive(Debug)]
struct PoolEntry {
    scope_id: u64,
    seq: u64,
    last_used_tick: u64,
    cursor: Arc<Cursor>,
}

#[derive(Debug, Default)]
struct PoolInner {
    entries: HashMap<String, PoolEntry>,
    total_bytes: usize,
    evictions_total: u64,
    next_tick: u64,
    evicted: VecDeque<String>,
}

impl PoolInner {
    fn bump_tick(&mut self) -> u64 {
        self.next_tick += 1;
        self.next_tick
    }

    fn record_eviction(&mut self, id: String) {
        self.evictions_total += 1;
        if self.evicted.len() >= RECENT_EVICTED_CAP {
            self.evicted.pop_front();
        }
        self.evicted.push_back(id);
    }

    fn evict_entry(&mut self, id: &str) {
        if let Some(removed) = self.entries.remove(id) {
            self.total_bytes = self.total_bytes.saturating_sub(removed.cursor.approx_bytes);
            self.record_eviction(id.to_string());
        }
    }

    fn enforce_session_cap(&mut self, scope_id: u64, cap: usize) {
        while self.entries.values().filter(|e| e.scope_id == scope_id).count() > cap {
            let oldest = self
                .entries
                .iter()
                .filter(|(_, e)| e.scope_id == scope_id)
                .min_by_key(|(_, e)| e.seq)
                .map(|(k, _)| k.clone());
            match oldest {
                Some(k) => self.evict_entry(&k),
                None => break,
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CursorMiss {
    Evicted,
    Unknown,
}

/// Process-wide (or server-scoped) bounded pool of live MCP result cursors (#2548).
#[derive(Debug)]
pub struct CursorPool {
    budget_bytes: usize,
    inner: Mutex<PoolInner>,
}

impl CursorPool {
    /// Create a pool capped at `budget_bytes` across all sessions.
    pub fn with_budget(budget_bytes: usize) -> Arc<Self> {
        Arc::new(CursorPool { budget_bytes, inner: Mutex::new(PoolInner::default()) })
    }

    /// The process-wide cursor pool configured via [`CURSOR_BUDGET_ENV`].
    pub fn global() -> Arc<Self> {
        static GLOBAL: OnceLock<Arc<CursorPool>> = OnceLock::new();
        Arc::clone(GLOBAL.get_or_init(|| {
            let budget = cursor_budget_from(std::env::var(CURSOR_BUDGET_ENV).ok().as_deref());
            CursorPool::with_budget(budget)
        }))
    }

    pub fn budget_bytes(&self) -> usize {
        self.budget_bytes
    }

    pub fn bytes_used(&self) -> usize {
        self.lock().total_bytes
    }

    pub fn cursors_live(&self) -> usize {
        self.lock().entries.len()
    }

    pub fn evictions_total(&self) -> u64 {
        self.lock().evictions_total
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, PoolInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Keep `cursor` for the session `scope_id`, and return its id; `None`
    /// when the cursor alone is bigger than the whole pool. Such a cursor is
    /// not kept and evicts nothing: one session's oversized answer must not
    /// wipe every other session's paging state (#2608).
    fn insert(&self, scope_id: u64, cursor: Cursor) -> Option<String> {
        if cursor.approx_bytes > self.budget_bytes {
            return None;
        }
        let id = uuid::Uuid::new_v4().simple().to_string();
        let mut inner = self.lock();
        // Enforce per-session MAX_CURSORS before inserting the new cursor.
        inner.enforce_session_cap(scope_id, MAX_CURSORS.saturating_sub(1));

        // Evict least-recently-used cursors across ALL sessions until there is room.
        while inner.total_bytes + cursor.approx_bytes > self.budget_bytes {
            let lru = inner
                .entries
                .iter()
                .min_by_key(|(_, e)| e.last_used_tick)
                .map(|(k, _)| k.clone());
            match lru {
                Some(k) => inner.evict_entry(&k),
                None => break,
            }
        }

        let tick = inner.bump_tick();
        inner.total_bytes += cursor.approx_bytes;
        inner.entries.insert(
            id.clone(),
            PoolEntry { scope_id, seq: tick, last_used_tick: tick, cursor: Arc::new(cursor) },
        );
        Some(id)
    }

    fn get_for_session(&self, scope_id: u64, id: &str) -> Result<Arc<Cursor>, CursorMiss> {
        let mut inner = self.lock();
        let found_scope = inner.entries.get(id).map(|e| e.scope_id);
        match found_scope {
            Some(s) if s == scope_id => {
                let tick = inner.bump_tick();
                let entry = inner.entries.get_mut(id).expect("just checked");
                entry.last_used_tick = tick;
                Ok(Arc::clone(&entry.cursor))
            }
            Some(_) => Err(CursorMiss::Unknown),
            None if inner.evicted.iter().any(|e| e == id) => Err(CursorMiss::Evicted),
            None => Err(CursorMiss::Unknown),
        }
    }

    fn list_for_session(&self, scope_id: u64) -> Vec<(String, Arc<Cursor>)> {
        let inner = self.lock();
        let mut list: Vec<(u64, String, Arc<Cursor>)> = inner
            .entries
            .iter()
            .filter(|(_, e)| e.scope_id == scope_id)
            .map(|(k, e)| (e.seq, k.clone(), Arc::clone(&e.cursor)))
            .collect();
        list.sort_by_key(|(seq, _, _)| *seq);
        list.into_iter().map(|(_, k, c)| (k, c)).collect()
    }

    fn merge_sessions(&self, target_scope: u64, source_scope: u64) {
        if target_scope == source_scope {
            return;
        }
        let mut inner = self.lock();
        for entry in inner.entries.values_mut() {
            if entry.scope_id == source_scope {
                entry.scope_id = target_scope;
            }
        }
        inner.enforce_session_cap(target_scope, MAX_CURSORS);
    }

    fn drop_session(&self, scope_id: u64) {
        let mut inner = self.lock();
        let mut freed = 0usize;
        inner.entries.retain(|_, e| {
            if e.scope_id == scope_id {
                freed += e.cursor.approx_bytes;
                false
            } else {
                true
            }
        });
        inner.total_bytes = inner.total_bytes.saturating_sub(freed);
    }
}

#[derive(Debug)]
struct SessionScope {
    id: u64,
    pool: Mutex<Weak<CursorPool>>,
}

impl SessionScope {
    fn new() -> Arc<Self> {
        static NEXT_SCOPE: AtomicU64 = AtomicU64::new(1);
        Arc::new(SessionScope {
            id: NEXT_SCOPE.fetch_add(1, Ordering::Relaxed),
            pool: Mutex::new(Weak::new()),
        })
    }

    fn bind_pool(&self, pool: &Arc<CursorPool>) {
        let mut guard = self.pool.lock().unwrap_or_else(|p| p.into_inner());
        *guard = Arc::downgrade(pool);
    }

    fn pool(&self) -> Option<Arc<CursorPool>> {
        self.pool.lock().unwrap_or_else(|p| p.into_inner()).upgrade()
    }
}

impl Drop for SessionScope {
    fn drop(&mut self) {
        if let Some(pool) = self.pool() {
            pool.drop_session(self.id);
        }
    }
}

/// Session state for resources: cursors (held in [`CursorPool`]), and schema subscriptions.
#[derive(Debug, Clone, Default)]
pub struct ResourceState {
    scope: Option<Arc<SessionScope>>,
    pub(super) subscriptions: BTreeSet<String>,
    /// The schema fingerprint last reported to this session's subscriptions.
    pub(super) schema_seen: Option<u64>,
}

impl ResourceState {
    pub(super) fn persistent() -> Self {
        ResourceState { scope: Some(SessionScope::new()), ..Self::default() }
    }

    /// Take in another copy's cursors and subscriptions (see `Session::absorb`).
    pub fn absorb(&mut self, other: &ResourceState) {
        match (&self.scope, &other.scope) {
            (Some(a), Some(b)) if a.id != b.id => {
                if let Some(pool) = b.pool().or_else(|| a.pool()) {
                    a.bind_pool(&pool);
                    pool.merge_sessions(a.id, b.id);
                }
            }
            (None, Some(b)) => self.scope = Some(Arc::clone(b)),
            _ => {}
        }
        self.subscriptions.extend(other.subscriptions.iter().cloned());
        self.schema_seen = self.schema_seen.or(other.schema_seen);
    }

    pub(super) fn cursor_ids(&self) -> Vec<String> {
        let Some(scope) = &self.scope else { return Vec::new() };
        let Some(pool) = scope.pool() else { return Vec::new() };
        pool.list_for_session(scope.id).into_iter().map(|(id, _)| id).collect()
    }

    pub(super) fn list_cursors(&self, pool: &Arc<CursorPool>) -> Vec<(String, Arc<Cursor>)> {
        let Some(scope) = &self.scope else { return Vec::new() };
        pool.list_for_session(scope.id)
    }

    pub(super) fn get_cursor(&self, pool: &Arc<CursorPool>, id: &str) -> Result<Arc<Cursor>, CursorMiss> {
        let Some(scope) = &self.scope else { return Err(CursorMiss::Unknown) };
        pool.get_for_session(scope.id, id)
    }

    /// Keep `cursor` in `pool`; its URI.
    fn keep(&mut self, pool: &Arc<CursorPool>, cursor: Cursor) -> Option<String> {
        let scope = self.scope.get_or_insert_with(SessionScope::new);
        scope.bind_pool(pool);
        pool.insert(scope.id, cursor)
    }
}

/// Every row of `batch` as JSON, up to the cursor limits, and whether that is
/// all of them. The rows stop before the first one over `max_row_bytes` and
/// before the one that would take the cursor over [`MAX_CURSOR_BYTES`], row 0
/// included: no cursor is ever bigger than that (#2608).
pub(super) fn all_rows(batch: &RecordBatch, store: &GraphStore, opts: RenderOpts, max_row_bytes: usize) -> (Vec<J>, bool) {
    let mut rows = Vec::new();
    let mut bytes = 0usize;
    for record in &batch.records {
        if rows.len() >= MAX_CURSOR_ROWS {
            return (rows, false);
        }
        let row: Map<String, J> = batch
            .columns
            .iter()
            .map(|c| (c.clone(), record.get(c).map_or(J::Null, |v| cell(v, store, opts))))
            .collect();
        let row = J::Object(row);
        let size = row.to_string().len();
        if size > max_row_bytes || bytes + size > MAX_CURSOR_BYTES {
            return (rows, false);
        }
        bytes += size;
        rows.push(row);
    }
    (rows, true)
}

/// A summary of every row: per column, how many are not null, numbers' range
/// and mean, how many distinct values, and for nodes how many of each label.
/// What the client sees of the rows it was not sent.
pub fn summarize(columns: &[String], rows: &[J]) -> J {
    let mut out = Map::new();
    for c in columns {
        let mut non_null = 0usize;
        let (mut min, mut max, mut sum, mut numbers) = (f64::INFINITY, f64::NEG_INFINITY, 0.0, 0usize);
        let mut distinct: BTreeSet<String> = BTreeSet::new();
        let mut labels: BTreeMap<String, usize> = BTreeMap::new();
        for row in rows {
            let v = &row[c];
            if v.is_null() {
                continue;
            }
            non_null += 1;
            if let Some(n) = v.as_f64() {
                numbers += 1;
                min = min.min(n);
                max = max.max(n);
                sum += n;
            }
            if let Some(ls) = v.get("_labels").and_then(J::as_array) {
                for l in ls.iter().filter_map(J::as_str) {
                    *labels.entry(l.to_string()).or_default() += 1;
                }
            }
            if distinct.len() < SUMMARY_DISTINCT_CAP {
                distinct.insert(v.to_string());
            }
        }
        let mut col = json!({"non_null": non_null});
        if numbers > 0 {
            col["min"] = json!(min);
            col["max"] = json!(max);
            col["mean"] = json!(sum / numbers as f64);
        }
        if labels.is_empty() {
            col["distinct"] = json!(distinct.len());
            if distinct.len() >= SUMMARY_DISTINCT_CAP {
                col["distinct_at_least"] = json!(true);
            }
        } else {
            col["labels"] = json!(labels);
        }
        out.insert(c.clone(), col);
    }
    J::Object(out)
}

/// A fingerprint of the graph's shape: its labels, relationship types and
/// indexes. Counts are left out, so ordinary writes do not change it.
pub fn schema_fingerprint(store: &GraphStore) -> u64 {
    let mut labels: Vec<&str> = store.all_labels().iter().map(|l| l.as_str()).collect();
    let mut types: Vec<&str> = store.all_edge_types().iter().map(|t| t.as_str()).collect();
    labels.sort_unstable();
    types.sort_unstable();
    let mut h = DefaultHasher::new();
    labels.hash(&mut h);
    types.hash(&mut h);
    format!("{:?}", store.index_catalog()).hash(&mut h);
    h.finish()
}

/// Percent-decoding for one URI path segment or query value, so a label with
/// a space (`My%20Label`) can be named. Malformed escapes are refused.
fn decode(s: &str) -> Result<String, String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = s.get(i + 1..i + 3).ok_or_else(|| format!("bad escape in {s:?}"))?;
            out.push(u8::from_str_radix(hex, 16).map_err(|_| format!("bad escape in {s:?}"))?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| format!("{s:?} is not UTF-8 once decoded"))
}

/// A resource that is not there, as MCP reports it.
fn not_found(uri: &str, why: impl std::fmt::Display) -> (i64, String) {
    (RESOURCE_NOT_FOUND, format!("resource not found: {uri}: {why}"))
}

impl McpServer {
    /// `resources/list`: the fixed resources, and this session's cursors.
    pub(super) fn list_resources(&self, session: &Session) -> J {
        let res = |path: &str, name: &str, title: &str, description: &str| {
            json!({"uri": format!("{SCHEME}{}/{path}", self.config.graph), "name": name, "title": title,
                   "description": description, "mimeType": "application/json"})
        };
        let mut list = vec![res(
            "schema",
            "schema",
            "Graph schema",
            "Labels with counts, property types and samples, relationship triples, an example query.",
        )];
        let mut sdk = res(
            "sdk/tools.d.ts",
            "tools.d.ts",
            "Tool declarations",
            "This session's tools as TypeScript declarations, for writing code that calls them.",
        );
        sdk["mimeType"] = json!(TYPESCRIPT);
        list.push(sdk);
        list.push(res(
            "diagnostics/backends",
            "backends",
            "Outside services",
            "Which embedding and language-model providers are answering, and when to retry one that is not.",
        ));
        if self.config.catalog.is_some() {
            list.push(res(
                "catalog/queries",
                "catalog",
                "Question catalogue",
                "The catalogued questions: ids, wording and parameters.",
            ));
        }
        if self.config.diagnostics {
            list.push(res(
                "diagnostics/slowlog",
                "slowlog",
                "Slow queries",
                "The most recent queries that ran past the slow-query threshold.",
            ));
        }
        for (id, c) in session.resources.list_cursors(&self.config.cursor_pool) {
            list.push(res(
                &format!("results/{id}"),
                &format!("results-{id}"),
                &format!("All rows of a {} answer", c.tool),
                &format!("{} rows; read with ?offset=N&limit=M.", c.rows.len()),
            ));
        }
        json!({"resources": list})
    }

    /// `resources/templates/list`: the parameterised URIs.
    pub(super) fn resource_templates(&self) -> J {
        let t = |template: &str, name: &str, description: &str| {
            json!({"uriTemplate": format!("{SCHEME}{}/{template}", self.config.graph), "name": name,
                   "description": description, "mimeType": "application/json"})
        };
        json!({"resourceTemplates": [
            t("schema/{label}", "label-schema", "One label: node count, and each property's types and sample values."),
            t("node/{id}", "node", "One node with every property."),
            t("node/{id}/provenance", "node-provenance", "Where a node came from: source, licence, derivation path."),
            t("results/{cursor}{?offset,limit}", "results", "A page of a tool answer that was cut; the answer gives the URI."),
        ]})
    }

    /// `resources/read`, as MCP's `ReadResourceResult`.
    pub(super) fn read_resource(
        &self,
        params: &J,
        session: &Session,
        store: &GraphStore,
        engine: &QueryEngine,
    ) -> Result<J, (i64, String)> {
        let uri = params
            .get("uri")
            .and_then(J::as_str)
            .ok_or((INVALID_PARAMS, "resources/read needs a uri".to_string()))?;
        let mode = self.config.injection_guard;
        let mut value = self
            .resource_value(uri, session, store, engine)
            .map_err(|(code, message)| (code, super::guard::guard_message(message, mode)))?;
        if value.is_object() {
            super::guard::guard_answer(&mut value, mode);
        }
        let (mime, text) = match value {
            // Source text, not a JSON string of it.
            J::String(source) => (TYPESCRIPT, source),
            value => ("application/json", value.to_string()),
        };
        Ok(json!({"contents": [{"uri": uri, "mimeType": mime, "text": text}]}))
    }

    /// The JSON a resource holds; a string for `tools.d.ts`, which is source.
    pub(super) fn resource_value(
        &self,
        uri: &str,
        session: &Session,
        store: &GraphStore,
        engine: &QueryEngine,
    ) -> Result<J, (i64, String)> {
        let rest = uri.strip_prefix(SCHEME).ok_or_else(|| not_found(uri, format!("URIs start {SCHEME}")))?;
        let (path, query) = match rest.split_once('?') {
            Some((p, q)) => (p, Some(q)),
            None => (rest, None),
        };
        let segments: Vec<String> = path
            .split('/')
            .map(decode)
            .collect::<Result<_, _>>()
            .map_err(|e| not_found(uri, e))?;
        let segs: Vec<&str> = segments.iter().map(String::as_str).collect();
        let Some((graph, segs)) = segs.split_first() else {
            return Err(not_found(uri, "no graph"));
        };
        if *graph != self.config.graph {
            let serves = match self.config.graphs.as_slice() {
                [only] => format!("this server serves the graph {only:?}"),
                several => format!("this server serves the graphs {}", several.join(", ")),
            };
            return Err(not_found(uri, serves));
        }
        if query.is_some() && !matches!(segs, ["results", _]) {
            return Err(not_found(uri, "only results take ?offset and ?limit"));
        }
        let tool = |r: ToolResult| r.map_err(|ToolError(e)| not_found(uri, e));
        match segs {
            ["schema"] => tool(self.discover_schema(&json!({}), store, engine)),
            ["schema", label] => tool(label_schema(store, label)),
            ["sdk", "tools.d.ts"] => {
                let mode = session.mode().or(self.config.tool_mode).unwrap_or_else(|| super::auto_mode(store));
                Ok(J::String(super::dts::declarations(&self.listed_tools(mode, session, store))))
            }
            ["catalog", "queries"] => match &self.config.catalog {
                Some(c) => Ok(json!({"entries": c.entries.iter().map(|e| json!({
                    "entry_id": e.id, "question": e.question, "paraphrases": e.paraphrases,
                    "params": e.params.iter().map(|p| json!({"name": p.name, "type": p.kind, "example": p.sample})).collect::<Vec<_>>(),
                })).collect::<Vec<_>>()})),
                None => Err(not_found(uri, "this server has no catalogue")),
            },
            ["node", id] => {
                let id = node_id(store, id).map_err(|e| not_found(uri, e))?;
                Ok(node_json_raw(id, store))
            }
            ["node", id, "provenance"] => {
                let id = node_id(store, id).map_err(|e| not_found(uri, e))?;
                Ok(json!({
                    "node": id.as_u64(),
                    "provenance": crate::provenance::of(store, id),
                    "redistributable": format!("{:?}", crate::provenance::redistributable(store, id)),
                    "derived_from": crate::provenance::derivation_path(store, id),
                }))
            }
            ["results", cursor] => {
                let c = session
                    .resources
                    .get_cursor(&self.config.cursor_pool, cursor)
                    .map_err(|miss| match miss {
                        CursorMiss::Evicted => not_found(
                            uri,
                            "no such cursor in this session (evicted under the cursor limit or memory budget; re-run the tool call to get a fresh cursor)",
                        ),
                        CursorMiss::Unknown => not_found(
                            uri,
                            "no such cursor in this session (cursors end with the session or are evicted first; re-run the tool call to get a fresh cursor)",
                        ),
                    })?;
                self.page(&c, query).map_err(|e| not_found(uri, e))
            }
            // Names and states only, no addresses: for any caller.
            ["diagnostics", "backends"] => Ok(crate::breaker::report()),
            ["diagnostics", "slowlog"] if self.config.diagnostics => Ok(json!({
                "entries": crate::query::slowlog::recent(SLOWLOG_ENTRIES),
                "kept": crate::query::slowlog::len(),
                "capacity": crate::query::slowlog::max_len(),
            })),
            ["diagnostics", "slowlog"] => Err(not_found(
                uri,
                "the slow-query log holds every tenant's query text and needs an operator's (Admin) credential",
            )),
            _ => Err(not_found(uri, "see resources/list and resources/templates/list")),
        }
    }

    /// One page of `cursor`: `?offset=N&limit=M`, cut to the byte budget.
    fn page(&self, cursor: &Cursor, query: Option<&str>) -> Result<J, String> {
        let (mut offset, mut limit) = (0usize, self.config.max_rows);
        for pair in query.unwrap_or("").split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').ok_or_else(|| format!("{pair:?} is not name=value"))?;
            let n: usize = decode(v)?.parse().map_err(|_| format!("{k} must be a whole number, not {v:?}"))?;
            match k {
                "offset" => offset = n,
                "limit" if n >= 1 => limit = n,
                "limit" => return Err("limit must be at least 1".into()),
                other => return Err(format!("unknown parameter {other:?}; use offset and limit")),
            }
        }
        if offset > cursor.rows.len() {
            return Err(format!("offset {offset} is past the {} rows held", cursor.rows.len()));
        }
        let limit = limit.min(MAX_PAGE_ROWS);
        let mut rows = Vec::new();
        let mut bytes = 0usize;
        for row_str in cursor.rows.iter().skip(offset).take(limit) {
            let size = row_str.len() + 1;
            // Cursors hold no such row (`all_rows`), but a page never sends
            // one either, whatever the cursor holds (#2608).
            if size > self.config.max_row_bytes {
                if rows.is_empty() {
                    return Err(format!(
                        "row {offset} is {size} bytes, over max_row_bytes ({})",
                        self.config.max_row_bytes
                    ));
                }
                break;
            }
            if bytes + size > self.config.inline_budget_bytes && !rows.is_empty() {
                break;
            }
            bytes += size;
            let row: J = serde_json::from_str(row_str)
                .map_err(|e| format!("corrupt cursor row JSON: {e}"))?;
            rows.push(row);
        }
        let end = offset + rows.len();
        Ok(json!({
            "columns": cursor.columns,
            "row_count": cursor.row_count,
            "held": cursor.rows.len(),
            "complete": cursor.complete(),
            "offset": offset,
            "returned": rows.len(),
            "next_offset": if end < cursor.rows.len() { json!(end) } else { J::Null },
            "rows": rows,
        }))
    }

    /// Move a cut answer's rows into a cursor in `session`, and point the
    /// answer at it. An answer that was not cut is returned as it is.
    pub(super) fn attach_cursor(&self, mut answer: J, tool: &str, session: &mut Session) -> J {
        let Some(obj) = answer.as_object_mut() else { return answer };
        if let Some(first) = obj.remove(FIRST_ROW) {
            if !session.persistent {
                obj.insert("rows".into(), J::Array(vec![first]));
                obj.insert("returned".into(), json!(1));
            }
        }
        let complete = obj.remove(ALL_ROWS_COMPLETE).and_then(|v| v.as_bool()).unwrap_or(true);
        let Some(J::Array(rows)) = obj.remove(ALL_ROWS) else { return answer };
        // Nothing fit a cursor: row 0, with its strings whole, is over
        // `max_row_bytes`. There is nothing to summarize or page (#2608).
        if rows.is_empty() {
            if session.persistent {
                obj.entry("hint").or_insert_with(|| json!(super::MAX_ROW_BYTES_HINT));
            }
            return answer;
        }
        let columns: Vec<String> = obj
            .get("columns")
            .and_then(J::as_array)
            .map(|cs| cs.iter().filter_map(|c| c.as_str().map(str::to_string)).collect())
            .unwrap_or_default();
        let row_count = obj.get("row_count").and_then(J::as_u64).unwrap_or(rows.len() as u64) as usize;
        obj.insert("summary".into(), summarize(&columns, &rows));
        if !complete {
            obj.insert("summary_of_first".into(), json!(rows.len()));
        }
        if !session.persistent {
            obj.insert(
                "paging".into(),
                json!("this answer was cut; in a session (initialize, then send the Mcp-Session-Id it returns) it carries a resource_uri to page through every row"),
            );
            return answer;
        }
        let serialized_rows: Vec<Box<str>> = rows.into_iter().map(|r| r.to_string().into_boxed_str()).collect();
        let kept = session.resources.keep(
            &self.config.cursor_pool,
            Cursor::new(columns, serialized_rows, row_count, tool.to_string()),
        );
        match kept {
            Some(id) => {
                obj.insert("resource_uri".into(), json!(format!("{SCHEME}{}/results/{id}", self.config.graph)));
            }
            None => {
                obj.insert(
                    "paging".into(),
                    json!("this answer was cut, and its rows are more than the server's cursor memory holds, so it has no resource_uri; ask for fewer rows or columns"),
                );
            }
        }
        answer
    }

    /// `resources/subscribe`: schema URIs only.
    pub(super) fn subscribe(&self, params: &J, session: &mut Session, store: &GraphStore, on: bool) -> Result<J, (i64, String)> {
        let uri = params
            .get("uri")
            .and_then(J::as_str)
            .ok_or((INVALID_PARAMS, "needs a uri".to_string()))?;
        let schema = format!("{SCHEME}{}/schema", self.config.graph);
        if uri != schema && !uri.starts_with(&format!("{schema}/")) {
            return Err((INVALID_PARAMS, format!("only {schema} and {schema}/{{label}} can be subscribed to")));
        }
        if on {
            session.resources.subscriptions.insert(uri.to_string());
            session.resources.schema_seen.get_or_insert_with(|| schema_fingerprint(store));
        } else {
            session.resources.subscriptions.remove(uri);
        }
        Ok(json!({}))
    }

    /// `notifications/resources/updated` for each subscription, when the
    /// graph's shape changed since the session last heard.
    pub(super) fn schema_updates(&self, session: &mut Session, store: &GraphStore) -> Vec<J> {
        if session.resources.subscriptions.is_empty() {
            return Vec::new();
        }
        let now = schema_fingerprint(store);
        if session.resources.schema_seen == Some(now) {
            return Vec::new();
        }
        session.resources.schema_seen = Some(now);
        session
            .resources
            .subscriptions
            .iter()
            .map(|uri| json!({"jsonrpc": "2.0", "method": "notifications/resources/updated", "params": {"uri": uri}}))
            .collect()
    }

    /// `samyama_read_resource`: a resource as a tool, for clients that do
    /// not read resources themselves.
    pub(super) fn read_resource_tool(
        &self,
        args: &J,
        session: &Session,
        store: &GraphStore,
        engine: &QueryEngine,
    ) -> ToolResult {
        let uri = str_arg(args, "uri")?.ok_or("uri is required")?;
        match self.resource_value(&uri, session, store, engine) {
            // A tool's structured answer is an object.
            Ok(J::String(source)) => Ok(json!({"text": source})),
            other => other.map_err(|(_, e)| ToolError(e)),
        }
    }
}

/// A node id from a URI segment, which must name a node that exists.
fn node_id(store: &GraphStore, s: &str) -> Result<NodeId, String> {
    let n: u64 = s.parse().map_err(|_| format!("{s:?} is not a node id"))?;
    let id = NodeId::new(n);
    store.get_node(id).map(|_| id).ok_or_else(|| format!("no node with id {n}"))
}

/// One label: how many nodes, and each property's types and sample values,
/// read from [`SAMPLE_NODES`] of its nodes (the first the label index yields,
/// which is no particular order).
fn label_schema(store: &GraphStore, label: &str) -> ToolResult {
    let label = known(label, store.all_labels().iter().map(|l| l.as_str()), "label")?;
    let l = Label::new(label.as_str());
    let mut props: BTreeMap<String, (BTreeSet<&'static str>, Vec<J>)> = BTreeMap::new();
    let mut sampled = 0usize;
    for id in store.nodes_with_label(&l).into_iter().flat_map(|set| set.iter()).take(SAMPLE_NODES) {
        let Some(node) = store.node_materialized(id) else { continue };
        sampled += 1;
        for (k, v) in &node.properties {
            let (types, samples) = props.entry(k.clone()).or_default();
            types.insert(type_name(v));
            let sample = match v {
                PropertyValue::Vector(vec) => json!({"_vector_dims": vec.len()}),
                _ => v.to_json(),
            };
            if samples.len() < SAMPLES_PER_PROPERTY && !samples.contains(&sample) {
                samples.push(sample);
            }
        }
    }
    let properties: Map<String, J> = props
        .into_iter()
        .map(|(k, (types, samples))| (k, json!({"types": types, "samples": samples})))
        .collect();
    Ok(json!({
        "label": label,
        "count": store.label_node_count(&l),
        "sampled": sampled,
        "properties": properties,
    }))
}

fn type_name(v: &PropertyValue) -> &'static str {
    match v {
        PropertyValue::String(_) => "String",
        PropertyValue::Integer(_) => "Integer",
        PropertyValue::Float(_) => "Float",
        PropertyValue::Boolean(_) => "Boolean",
        PropertyValue::Null => "Null",
        PropertyValue::Array(_) => "List",
        PropertyValue::Map(_) => "Map",
        PropertyValue::Vector(_) => "Vector",
        _ => "Other",
    }
}

#[cfg(test)]
#[path = "resources_tests.rs"]
mod tests;

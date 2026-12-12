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
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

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

/// Result cursors one session keeps; the oldest is dropped past this.
pub const MAX_CURSORS: usize = 16;

/// Rows one cursor keeps.
pub const MAX_CURSOR_ROWS: usize = 10_000;

/// Bytes of JSON one cursor keeps.
pub const MAX_CURSOR_BYTES: usize = 4 * 1024 * 1024;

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

/// A cut answer's rows, kept so a client can page through them.
#[derive(Debug)]
pub struct Cursor {
    pub columns: Vec<String>,
    pub rows: Vec<J>,
    /// Rows the answer had, which can be more than `rows` holds.
    pub row_count: usize,
    /// The tool whose answer this is.
    pub tool: String,
    /// Order of creation within the session, for dropping the oldest.
    pub seq: u64,
}

impl Cursor {
    /// True when the cursor holds every row of the answer.
    pub fn complete(&self) -> bool {
        self.rows.len() == self.row_count
    }
}

/// Session state for resources: cursors, and schema subscriptions.
#[derive(Debug, Clone, Default)]
pub struct ResourceState {
    pub(super) cursors: BTreeMap<String, Arc<Cursor>>,
    pub(super) next_seq: u64,
    pub(super) subscriptions: BTreeSet<String>,
    /// The schema fingerprint last reported to this session's subscriptions.
    pub(super) schema_seen: Option<u64>,
}

impl ResourceState {
    /// Take in another copy's cursors and subscriptions (see `Session::absorb`).
    pub fn absorb(&mut self, other: &ResourceState) {
        for (id, c) in &other.cursors {
            self.cursors.entry(id.clone()).or_insert_with(|| Arc::clone(c));
        }
        self.next_seq = self.next_seq.max(other.next_seq);
        self.subscriptions.extend(other.subscriptions.iter().cloned());
        self.schema_seen = self.schema_seen.or(other.schema_seen);
        self.evict();
    }

    fn evict(&mut self) {
        while self.cursors.len() > MAX_CURSORS {
            let oldest = self.cursors.iter().min_by_key(|(_, c)| c.seq).map(|(k, _)| k.clone());
            match oldest {
                Some(k) => self.cursors.remove(&k),
                None => break,
            };
        }
    }

    /// Keep `cursor`; its URI.
    fn keep(&mut self, mut cursor: Cursor) -> String {
        let id = uuid::Uuid::new_v4().simple().to_string();
        cursor.seq = self.next_seq;
        self.next_seq += 1;
        self.cursors.insert(id.clone(), Arc::new(cursor));
        self.evict();
        format!("{SCHEME}{GRAPH}/results/{id}")
    }
}

/// Every row of `batch` as JSON, up to the cursor limits, and whether that is
/// all of them.
pub(super) fn all_rows(batch: &RecordBatch, store: &GraphStore, opts: RenderOpts) -> (Vec<J>, bool) {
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
        bytes += row.to_string().len();
        if bytes > MAX_CURSOR_BYTES && !rows.is_empty() {
            return (rows, false);
        }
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
            json!({"uri": format!("{SCHEME}{GRAPH}/{path}"), "name": name, "title": title,
                   "description": description, "mimeType": "application/json"})
        };
        let mut list = vec![res(
            "schema",
            "schema",
            "Graph schema",
            "Labels with counts, property types and samples, relationship triples, an example query.",
        )];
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
        let mut cursors: Vec<(&String, &Arc<Cursor>)> = session.resources.cursors.iter().collect();
        cursors.sort_by_key(|(_, c)| c.seq);
        for (id, c) in cursors {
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
            json!({"uriTemplate": format!("{SCHEME}{GRAPH}/{template}"), "name": name,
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
        let value = self.resource_value(uri, session, store, engine)?;
        Ok(json!({"contents": [{"uri": uri, "mimeType": "application/json", "text": value.to_string()}]}))
    }

    /// The JSON a resource holds.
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
        if *graph != GRAPH {
            return Err(not_found(uri, format!("this server serves the graph {GRAPH:?}")));
        }
        if query.is_some() && !matches!(segs, ["results", _]) {
            return Err(not_found(uri, "only results take ?offset and ?limit"));
        }
        let tool = |r: ToolResult| r.map_err(|ToolError(e)| not_found(uri, e));
        match segs {
            ["schema"] => tool(self.discover_schema(&json!({}), store, engine)),
            ["schema", label] => tool(label_schema(store, label)),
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
                    .cursors
                    .get(*cursor)
                    .ok_or_else(|| not_found(uri, "no such cursor in this session (cursors end with it, and the oldest go first)"))?;
                self.page(c, query).map_err(|e| not_found(uri, e))
            }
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
        for row in cursor.rows.iter().skip(offset).take(limit) {
            let size = row.to_string().len() + 1;
            if bytes + size > self.config.inline_budget_bytes && !rows.is_empty() {
                break;
            }
            bytes += size;
            rows.push(row.clone());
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
        let complete = obj.remove(ALL_ROWS_COMPLETE).and_then(|v| v.as_bool()).unwrap_or(true);
        let Some(J::Array(rows)) = obj.remove(ALL_ROWS) else { return answer };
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
        let uri = session.resources.keep(Cursor { columns, rows, row_count, tool: tool.to_string(), seq: 0 });
        obj.insert("resource_uri".into(), json!(uri));
        answer
    }

    /// `resources/subscribe`: schema URIs only.
    pub(super) fn subscribe(&self, params: &J, session: &mut Session, store: &GraphStore, on: bool) -> Result<J, (i64, String)> {
        let uri = params
            .get("uri")
            .and_then(J::as_str)
            .ok_or((INVALID_PARAMS, "needs a uri".to_string()))?;
        let schema = format!("{SCHEME}{GRAPH}/schema");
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
        self.resource_value(&uri, session, store, engine).map_err(|(_, e)| ToolError(e))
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
    for id in store.nodes_with_label(&l).into_iter().flatten().take(SAMPLE_NODES) {
        let Some(node) = store.node_materialized(*id) else { continue };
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

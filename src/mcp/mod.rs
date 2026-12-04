//! A Model Context Protocol server in the engine (AI-03, AI-16, #2215).
//!
//! MCP used to exist only in the Python SDK (`sdk/python/samyama_mcp`), which
//! registers one tool per label, relationship type, vector index and algorithm.
//! On a graph of 30 labels and 50 relationship types that is 165 tools
//! (about 31,700 tokens), and every one of their schemas is sent to the model on every turn,
//! including turns that have nothing to do with the graph. It also means a
//! binary, a minimal container or an edge node cannot serve MCP without Python.
//!
//! This server is the engine's own, with a **fixed** set of tools whatever the
//! graph's size: the graph's shape is something a tool returns
//! (`graph_discover_schema`), not something baked into the tool list. It is
//! served two ways from the same code:
//!
//! - `samyama mcp --snapshot g.sgsnap` over stdio, for a local client;
//! - `POST /mcp` on the HTTP server, under the server's own credentials.
//!
//! **Values are bound, never spliced.** Every value a caller passes reaches the
//! executor as a `$parameter`. The only text this module puts into a query is a
//! label, relationship type or property name that has been checked against the
//! graph (or against `[A-Za-z_][A-Za-z0-9_]*`) and an integer it parsed itself.
//!
//! **Read-only.** Every tool runs on the read path, which takes `&GraphStore`
//! and cannot change the graph, and says so with MCP's `readOnlyHint`.
//! Algorithms the catalogue marks as writing are refused.
//!
//! **Bounded answers.** A result is cut to `max_rows` rows and then to
//! `inline_budget_bytes` of JSON, and says that it was cut and how many rows
//! there were, so one call cannot fill a model's context window. Handing the
//! rest back as a resource to page through is #2220.
//!
//! Not here yet: the `lazy` and `progressive` tool modes with
//! `notifications/tools/list_changed` (the next part of #2215), MCP resources
//! and prompts and `graph_execute_plan` (#2220), and per-grant capability
//! checks (#2216; the HTTP route is held to the server's roles today).

use crate::graph::{GraphStore, NodeId, PropertyValue};
use crate::query::executor::algorithm_catalog::{AlgorithmCategory, AlgorithmEntry, ALGORITHM_CATALOG};
use crate::query::executor::record::Value as Cell;
use crate::query::{BoundParams, QueryEngine, RecordBatch};
use crate::snapshot::verify::QueryCatalog;
use serde_json::{json, Map, Value as J};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{BufRead, Write};
use std::time::Duration;

/// Protocol revisions this server speaks, newest first. A client asking for
/// one of them gets it; any other gets the newest, as the specification says.
pub const PROTOCOL_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

/// What a server instance is allowed to return, and from which catalogue.
#[derive(Debug, Clone)]
pub struct McpConfig {
    /// Rows a tool returns at most.
    pub max_rows: usize,
    /// Bytes of JSON a tool's rows may take; rows past it are dropped.
    pub inline_budget_bytes: usize,
    /// Each query's time limit.
    pub time_limit: Option<Duration>,
    /// The graph's question catalogue (`*.queries.json`), when one is served.
    pub catalog: Option<QueryCatalog>,
}

/// Rows a tool returns at most, unless configured (`--max-rows`).
pub const DEFAULT_MAX_ROWS: usize = 20;

/// Bytes of JSON a tool's rows may take, unless configured
/// (`--inline-budget-bytes`).
pub const DEFAULT_INLINE_BUDGET_BYTES: usize = 4096;

/// Each query's time limit, unless configured (`--timeout-ms`).
pub const DEFAULT_TIME_LIMIT: Duration = Duration::from_secs(30);

/// `graph_discover_schema`'s token budget when the caller gives none.
pub const DEFAULT_SCHEMA_TOKENS: i64 = 2000;

/// The least and most tokens `graph_discover_schema` will spend.
pub const SCHEMA_TOKENS_RANGE: (i64, i64) = (100, 20_000);

/// Results `graph_search_tools` returns when the caller gives no `k`.
pub const DEFAULT_SEARCH_K: i64 = 5;

/// The most results `graph_search_tools` returns.
pub const MAX_SEARCH_K: i64 = 20;

/// The longest `intent_query`, in characters. An intent is a sentence; a
/// longer one is refused rather than ranked, since ranking costs time in
/// proportion to its words.
pub const MAX_INTENT_CHARS: usize = 1000;

/// Names an error lists when it says which ones exist.
const MAX_NAMES_SHOWN: usize = 30;

/// BM25's term-frequency saturation (`k1`) and length normalisation (`b`),
/// the usual values.
const BM25_K1: f64 = 1.2;
const BM25_B: f64 = 0.75;

/// Search scores are rounded to three decimal places.
const SCORE_SCALE: f64 = 1000.0;

impl Default for McpConfig {
    fn default() -> Self {
        McpConfig {
            max_rows: DEFAULT_MAX_ROWS,
            inline_budget_bytes: DEFAULT_INLINE_BUDGET_BYTES,
            time_limit: Some(DEFAULT_TIME_LIMIT),
            catalog: None,
        }
    }
}

/// Deepest traversal `graph_traverse` will run.
pub const MAX_HOPS: u32 = 5;

/// Results `graph_hybrid_search` returns when the caller gives no `k`.
pub const DEFAULT_HYBRID_K: i64 = 10;

/// The most results `graph_hybrid_search` returns.
pub const MAX_HYBRID_K: i64 = 100;

/// With `label_filter` or `hierarchy_root`, `graph_hybrid_search` asks the
/// procedure for this many times `k` candidates and filters those, so a filter
/// that drops some still leaves `k` when there are `k` to find.
pub const HYBRID_FILTER_OVERSAMPLE: i64 = 4;

/// The server: a configuration and the protocol on top of it. It holds no
/// graph; each message is answered against the store the caller passes, so
/// the HTTP route can take its read lock per request.
#[derive(Debug, Clone, Default)]
pub struct McpServer {
    pub config: McpConfig,
}

// JSON-RPC 2.0 error codes.
const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;

fn rpc_error(id: J, code: i64, message: impl Into<String>) -> J {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message.into()}})
}

fn rpc_result(id: J, result: J) -> J {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

/// A tool's failure, reported inside the result as MCP says tool errors are,
/// so the model sees it and can correct its call.
struct ToolError(String);

impl<T: std::fmt::Display> From<T> for ToolError {
    fn from(e: T) -> Self {
        ToolError(e.to_string())
    }
}

type ToolResult = Result<J, ToolError>;

impl McpServer {
    pub fn new(config: McpConfig) -> Self {
        McpServer { config }
    }

    /// One line (or HTTP body) of JSON-RPC, answered. `None` for a
    /// notification, which has no answer.
    pub fn handle_text(&self, text: &str, store: &GraphStore, engine: &QueryEngine) -> Option<String> {
        let reply = match serde_json::from_str::<J>(text) {
            Err(e) => Some(rpc_error(J::Null, PARSE_ERROR, format!("not JSON: {e}"))),
            Ok(msg) => self.handle(&msg, store, engine),
        };
        reply.map(|r| r.to_string())
    }

    /// One JSON-RPC message, answered; `None` for a notification or a response.
    pub fn handle(&self, msg: &J, store: &GraphStore, engine: &QueryEngine) -> Option<J> {
        let Some(obj) = msg.as_object() else {
            // Batches were removed from MCP in 2025-06-18.
            return Some(rpc_error(J::Null, INVALID_REQUEST, "expected one JSON-RPC object"));
        };
        if obj.get("jsonrpc").and_then(J::as_str) != Some("2.0") {
            // A notification gets no reply, even a malformed one (JSON-RPC 2.0, section 4.1).
            if !obj.contains_key("id") {
                return None;
            }
            return Some(rpc_error(
                obj.get("id").cloned().unwrap_or(J::Null),
                INVALID_REQUEST,
                "jsonrpc must be \"2.0\"",
            ));
        }
        let Some(method) = obj.get("method").and_then(J::as_str) else {
            // A response to a request we never send, or garbage: nothing to say.
            return None;
        };
        let Some(id) = obj.get("id").cloned() else {
            // Notifications (`notifications/initialized`, cancellations) need no reply.
            return None;
        };
        let params = obj.get("params").cloned().unwrap_or_else(|| json!({}));
        Some(match method {
            "initialize" => rpc_result(id, self.initialize(&params)),
            "ping" => rpc_result(id, json!({})),
            "tools/list" => rpc_result(id, json!({"tools": self.tool_definitions()})),
            "tools/call" => match self.call_tool(&params, store, engine) {
                Ok(result) => rpc_result(id, result),
                Err((code, message)) => rpc_error(id, code, message),
            },
            other => rpc_error(id, METHOD_NOT_FOUND, format!("method not found: {other}")),
        })
    }

    fn initialize(&self, params: &J) -> J {
        let asked = params.get("protocolVersion").and_then(J::as_str).unwrap_or("");
        let version = PROTOCOL_VERSIONS
            .iter()
            .find(|v| **v == asked)
            .copied()
            .unwrap_or(PROTOCOL_VERSIONS[0]);
        json!({
            "protocolVersion": version,
            "capabilities": {"tools": {"listChanged": false}},
            "serverInfo": {"name": "samyama", "version": env!("CARGO_PKG_VERSION")},
            "instructions": "A Samyama graph. Call graph_discover_schema first to see its labels, \
                properties and relationships; graph_search_tools finds a catalogued question or \
                tool by intent. Every tool is read-only and returns at most a bounded number of rows.",
        })
    }

    /// Every tool this server offers. A fixed set: the graph's shape is what
    /// `graph_discover_schema` returns, not a tool per label.
    pub fn tool_definitions(&self) -> Vec<J> {
        let read_only = json!({
            "readOnlyHint": true, "destructiveHint": false,
            "idempotentHint": true, "openWorldHint": false,
        });
        let tool = |name: &str, title: &str, description: &str, schema: J| {
            json!({"name": name, "title": title, "description": description,
                   "inputSchema": schema, "annotations": read_only})
        };
        let mut tools = vec![
            tool("graph_discover_schema", "Graph schema",
                "Labels with counts, property types and sample values, relationship triples, and an example query, cut to a token budget. Call first.",
                json!({"type": "object", "properties": {
                    "token_budget": {"type": "integer", "minimum": SCHEMA_TOKENS_RANGE.0, "maximum": SCHEMA_TOKENS_RANGE.1,
                        "description": format!("Approximate tokens to spend; default {DEFAULT_SCHEMA_TOKENS}.")}}})),
            tool("graph_search_tools", "Find a tool or question",
                "Rank this server's tools and catalogued questions by how well they match an intent, e.g. \"which drugs interact with warfarin\".",
                json!({"type": "object", "required": ["intent_query"], "properties": {
                    "intent_query": {"type": "string", "maxLength": MAX_INTENT_CHARS, "description": "what you want to find out, in words"},
                    "k": {"type": "integer", "minimum": 1, "maximum": MAX_SEARCH_K, "description": format!("how many results; default {DEFAULT_SEARCH_K}")}}})),
            tool("graph_query_readonly", "Read-only Cypher",
                "Run one read-only Cypher statement. Pass values as params and refer to them as $name; never put them in the text.",
                json!({"type": "object", "required": ["cypher"], "properties": {
                    "cypher": {"type": "string", "description": "one read-only Cypher statement"},
                    "params": {"type": "object", "description": "values for the statement's $names"}}})),
            tool("graph_lookup_entity", "Look up nodes",
                "Nodes with a label whose property equals a value.",
                json!({"type": "object", "required": ["label", "key", "value"], "properties": {
                    "label": {"type": "string", "description": "a label in the graph"},
                    "key": {"type": "string", "description": "Property name."},
                    "value": {"description": "String, number or boolean."},
                    "limit": {"type": "integer", "minimum": 1, "description": "most rows; default and cap the server's max_rows"}}})),
            tool("graph_traverse", "Traverse",
                "Distinct nodes reachable from a node id within max_hops, optionally over given relationship types and in one direction.",
                json!({"type": "object", "required": ["start_id"], "properties": {
                    "start_id": {"type": "integer", "minimum": 0, "description": "the node to start from (an _id from another tool)"},
                    "edge_types": {"type": "array", "items": {"type": "string"}, "description": "relationship types to follow; default any"},
                    "direction": {"type": "string", "enum": ["out", "in", "both"], "description": "default out"},
                    "max_hops": {"type": "integer", "minimum": 1, "maximum": MAX_HOPS, "description": "default 1"},
                    "limit": {"type": "integer", "minimum": 1, "description": "most rows; default and cap the server's max_rows"}}})),
            tool("graph_hybrid_search", "Hybrid search",
                "Full-text and/or vector search fused into one ranking (db.hybrid.search). Give a full-text index with query_text, a vector index with query_vector, or both. The engine embeds nothing: pass the vector. label_filter keeps nodes with that label; hierarchy_root keeps nodes under that node in a declared hierarchy index.",
                json!({"type": "object", "properties": {
                    "fulltext_index": {"type": "string", "description": "a full-text index's name"},
                    "query_text": {"type": "string", "description": "the words to search for"},
                    "vector_index": {"type": "string", "description": "a vector index's name"},
                    "query_vector": {"type": "array", "items": {"type": "number"}, "description": "the embedded query, as long as the index's vectors"},
                    "label_filter": {"type": "string", "description": "keep only nodes with this label"},
                    "hierarchy_root": {"type": "integer", "minimum": 0, "description": "keep only nodes under the node with this id, by a CREATE HIERARCHY INDEX"},
                    "k": {"type": "integer", "minimum": 1, "maximum": MAX_HYBRID_K, "description": "how many results"}}})),
            tool("graph_run_algorithm", "Run an algorithm",
                "Run a read-only graph algorithm from the engine's catalogue, e.g. algo.pageRank with config {iterations: 20}. Pass config for algorithms that take a map, args for positional ones.",
                json!({"type": "object", "required": ["algorithm"], "properties": {
                    "algorithm": {"type": "string", "description": "e.g. algo.pageRank, algo.wcc, algo.louvain"},
                    "config": {"type": "object", "description": "the algorithm's settings, for one that takes a map"},
                    "args": {"type": "array", "description": "positional arguments, for one that takes them; not with config"}}})),
        ];
        if self.config.catalog.is_some() {
            tools.push(tool("graph_invoke_catalog_query", "Catalogued question",
                "Run a question from the graph's catalogue by id, with its parameters. graph_search_tools finds the id.",
                json!({"type": "object", "required": ["entry_id"], "properties": {
                    "entry_id": {"type": "string", "description": "an entry_id graph_search_tools returned"},
                    "params": {"type": "object", "description": "the entry's parameters by name"}}})));
        }
        tools
    }

    fn call_tool(&self, params: &J, store: &GraphStore, engine: &QueryEngine) -> Result<J, (i64, String)> {
        let name = params
            .get("name")
            .and_then(J::as_str)
            .ok_or((INVALID_PARAMS, "tools/call needs a tool name".to_string()))?;
        let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
        if !args.is_object() {
            return Err((INVALID_PARAMS, "arguments must be an object".into()));
        }
        let outcome = match name {
            "graph_discover_schema" => self.discover_schema(&args, store, engine),
            "graph_search_tools" => self.search_tools(&args),
            "graph_query_readonly" => self.query_readonly(&args, store, engine),
            "graph_lookup_entity" => self.lookup_entity(&args, store, engine),
            "graph_traverse" => self.traverse(&args, store, engine),
            "graph_hybrid_search" => self.hybrid_search(&args, store, engine),
            "graph_run_algorithm" => self.run_algorithm(&args, store, engine),
            "graph_invoke_catalog_query" if self.config.catalog.is_some() => {
                self.invoke_catalog_query(&args, store)
            }
            other => return Err((INVALID_PARAMS, format!("unknown tool: {other}"))),
        };
        Ok(match outcome {
            Ok(structured) => json!({
                "content": [{"type": "text", "text": structured.to_string()}],
                "structuredContent": structured,
                "isError": false,
            }),
            Err(ToolError(message)) => json!({
                "content": [{"type": "text", "text": message}],
                "isError": true,
            }),
        })
    }

    // ---- the tools ---------------------------------------------------------

    fn discover_schema(&self, args: &J, store: &GraphStore, engine: &QueryEngine) -> ToolResult {
        let budget = int_arg(args, "token_budget")?
            .unwrap_or(DEFAULT_SCHEMA_TOKENS)
            .clamp(SCHEMA_TOKENS_RANGE.0, SCHEMA_TOKENS_RANGE.1);
        // An integer this function parsed and clamped; not caller text.
        let cypher = format!(
            "CALL db.schema.forLLM({budget}) YIELD schema, estimated_tokens, complete \
             RETURN schema, estimated_tokens, complete"
        );
        let batch = self.read(engine, store, &cypher, &BoundParams::new())?;
        Ok(self.bounded(&batch, store, usize::MAX))
    }

    fn search_tools(&self, args: &J) -> ToolResult {
        let query = str_arg(args, "intent_query")?.ok_or("intent_query is required")?;
        let chars = query.chars().count();
        if chars > MAX_INTENT_CHARS {
            return Err(format!("intent_query is {chars} characters; at most {MAX_INTENT_CHARS}").into());
        }
        let k = int_arg(args, "k")?.unwrap_or(DEFAULT_SEARCH_K).clamp(1, MAX_SEARCH_K) as usize;
        let mut docs: Vec<(J, String)> = self
            .tool_definitions()
            .into_iter()
            .filter(|t| t["name"] != "graph_search_tools")
            .map(|t| {
                let text = format!("{} {} {}", t["name"], t["title"], t["description"]);
                (json!({"kind": "tool", "name": t["name"], "description": t["description"]}), text)
            })
            .collect();
        if let Some(catalog) = &self.config.catalog {
            for e in &catalog.entries {
                let text = format!("{} {} {}", e.id, e.question, e.paraphrases.join(" "));
                let params: Vec<J> = e
                    .params
                    .iter()
                    .map(|p| json!({"name": p.name, "type": p.kind, "example": p.sample}))
                    .collect();
                docs.push((
                    json!({"kind": "catalog_query", "entry_id": e.id, "question": e.question,
                           "params": params, "call": "graph_invoke_catalog_query"}),
                    text,
                ));
            }
        }
        let ranked = rank(&query, &docs, k);
        Ok(json!({"matches": ranked}))
    }

    fn query_readonly(&self, args: &J, store: &GraphStore, engine: &QueryEngine) -> ToolResult {
        let cypher = str_arg(args, "cypher")?.ok_or("cypher is required")?;
        let params = object_params(args.get("params"))?;
        crate::query::bind::reject_unused(&cypher, &params)?;
        if engine.statement_is_write(&cypher).map_err(|e| e.to_string())? {
            return Err(ToolError(
                "this tool is read-only: the statement writes to the graph".into(),
            ));
        }
        let batch = self.read(engine, store, &cypher, &params)?;
        Ok(self.bounded(&batch, store, self.config.max_rows))
    }

    fn lookup_entity(&self, args: &J, store: &GraphStore, engine: &QueryEngine) -> ToolResult {
        let label = str_arg(args, "label")?.ok_or("label is required")?;
        let key = str_arg(args, "key")?.ok_or("key is required")?;
        let value = args.get("value").ok_or("value is required")?;
        let label = known(&label, store.all_labels().iter().map(|l| l.as_str()), "label")?;
        let key = identifier(&key, "key")?;
        let limit = self.limit(args)?;
        let mut params = BoundParams::new();
        params.insert("value".into(), crate::query::bind::property_from_json(value)?);
        let cypher = format!("MATCH (n:`{label}`) WHERE n.`{key}` = $value RETURN n LIMIT {limit}");
        let batch = self.read(engine, store, &cypher, &params)?;
        Ok(self.bounded(&batch, store, limit))
    }

    fn traverse(&self, args: &J, store: &GraphStore, engine: &QueryEngine) -> ToolResult {
        let start = int_arg(args, "start_id")?.ok_or("start_id is required")?;
        if start < 0 {
            return Err("start_id must not be negative".into());
        }
        let hops = int_arg(args, "max_hops")?.unwrap_or(1);
        if !(1..=MAX_HOPS as i64).contains(&hops) {
            return Err(format!("max_hops must be 1 to {MAX_HOPS}").into());
        }
        let types: Vec<String> = match args.get("edge_types") {
            None | Some(J::Null) => Vec::new(),
            Some(J::Array(items)) => {
                let known_types: Vec<&str> = store.all_edge_types().iter().map(|t| t.as_str()).collect();
                items
                    .iter()
                    .map(|t| {
                        let t = t.as_str().ok_or("edge_types must be strings")?;
                        known(t, known_types.iter().copied(), "relationship type")
                    })
                    .collect::<Result<_, ToolError>>()?
            }
            Some(_) => return Err("edge_types must be an array".into()),
        };
        let rel = if types.is_empty() {
            format!("[*1..{hops}]")
        } else {
            let alts: Vec<String> = types.iter().map(|t| format!("`{t}`")).collect();
            format!("[:{}*1..{hops}]", alts.join("|"))
        };
        let pattern = match str_arg(args, "direction")?.as_deref().unwrap_or("out") {
            "out" => format!("(s)-{rel}->(m)"),
            "in" => format!("(s)<-{rel}-(m)"),
            "both" => format!("(s)-{rel}-(m)"),
            other => return Err(format!("direction must be out, in or both, not {other}").into()),
        };
        let limit = self.limit(args)?;
        let mut params = BoundParams::new();
        params.insert("start".into(), PropertyValue::Integer(start));
        let cypher = format!(
            "MATCH {pattern} WHERE id(s) = $start AND id(m) <> $start RETURN DISTINCT m LIMIT {limit}"
        );
        let batch = self.read(engine, store, &cypher, &params)?;
        Ok(self.bounded(&batch, store, limit))
    }

    fn hybrid_search(&self, args: &J, store: &GraphStore, engine: &QueryEngine) -> ToolResult {
        let k = int_arg(args, "k")?.unwrap_or(DEFAULT_HYBRID_K).clamp(1, MAX_HYBRID_K);
        let label = match str_arg(args, "label_filter")? {
            Some(l) => Some(known(&l, store.all_labels().iter().map(|l| l.as_str()), "label")?),
            None => None,
        };
        let root = int_arg(args, "hierarchy_root")?;
        if let Some(r) = root {
            if r < 0 || store.get_node(crate::graph::NodeId::new(r as u64)).is_none() {
                return Err(format!("hierarchy_root: no node with id {r}").into());
            }
        }
        let mut params = BoundParams::new();
        let mut bind = |name: &str, v: Option<&J>| -> Result<bool, ToolError> {
            let value = match v {
                None | Some(J::Null) => PropertyValue::Null,
                Some(v) => crate::query::bind::property_from_json(v)?,
            };
            let given = !matches!(value, PropertyValue::Null);
            params.insert(name.to_string(), value);
            Ok(given)
        };
        let ft = bind("ft", args.get("fulltext_index"))?;
        let qt = bind("qt", args.get("query_text"))?;
        let vi = bind("vi", args.get("vector_index"))?;
        let qv = bind("qv", args.get("query_vector"))?;
        if !(ft && qt) && !(vi && qv) {
            return Err(
                "give fulltext_index with query_text, vector_index with query_vector, or both".into(),
            );
        }
        // Integers this function parsed and clamped, and a label checked
        // against the graph; every caller value is a parameter.
        let filtered = label.is_some() || root.is_some();
        let fetch = if filtered { k * HYBRID_FILTER_OVERSAMPLE } else { k };
        let mut cypher = format!("CALL db.hybrid.search($ft, $qt, $vi, $qv, {{k: {fetch}}}) YIELD node, score");
        if let Some(r) = root {
            params.insert("root".into(), PropertyValue::Integer(r));
            cypher.push_str(" MATCH (root) WHERE id(root) = $root AND subsumes(node, root)");
        }
        if let Some(l) = &label {
            cypher.push_str(&format!(" WITH node, score WHERE node:`{l}`"));
        }
        cypher.push_str(&format!(" RETURN node, score ORDER BY score DESC LIMIT {k}"));
        let batch = self.read(engine, store, &cypher, &params)?;
        Ok(self.bounded(&batch, store, self.config.max_rows))
    }

    fn run_algorithm(&self, args: &J, store: &GraphStore, engine: &QueryEngine) -> ToolResult {
        let asked = str_arg(args, "algorithm")?.ok_or("algorithm is required")?;
        let entry = find_algorithm(&asked).ok_or_else(|| {
            let names: Vec<&str> = ALGORITHM_CATALOG.iter().filter(|a| !a.writes).map(|a| a.name).collect();
            ToolError(format!("unknown algorithm {asked}; read-only ones are: {}", names.join(", ")))
        })?;
        if entry.writes {
            return Err(format!("{} writes to the graph, and this server is read-only", entry.name).into());
        }
        let mut params = BoundParams::new();
        let given = |name: &str| args.get(name).is_some_and(|v| !v.is_null());
        if given("config") && given("args") {
            return Err("give config or args, not both".into());
        }
        let call_args = match (args.get("config"), args.get("args")) {
            (Some(c), _) if !c.is_null() => {
                if !c.is_object() {
                    return Err("config must be an object".into());
                }
                params.insert("config".into(), crate::query::bind::property_from_json(c)?);
                "$config".to_string()
            }
            (_, Some(J::Array(items))) => {
                let mut names = Vec::new();
                for (i, v) in items.iter().enumerate() {
                    let name = format!("a{i}");
                    params.insert(name.clone(), crate::query::bind::property_from_json(v)?);
                    names.push(format!("${name}"));
                }
                names.join(", ")
            }
            (_, Some(other)) if !other.is_null() => return Err("args must be an array".into()),
            _ => String::new(),
        };
        let yields = entry.yields.join(", ");
        // A ranking is read from the top: the highest-scoring nodes first, so
        // the rows that fit the budget are the ones worth having.
        let order = if entry.category == AlgorithmCategory::Centrality && entry.yields.contains(&"score") {
            " ORDER BY score DESC"
        } else {
            ""
        };
        let cypher = format!("CALL {}({call_args}) YIELD {yields} RETURN {yields}{order}", entry.name);
        let batch = self.read(engine, store, &cypher, &params)?;
        Ok(self.bounded_as(&batch, store, self.config.max_rows, Nodes::Compact))
    }

    fn invoke_catalog_query(&self, args: &J, store: &GraphStore) -> ToolResult {
        let catalog = self.config.catalog.as_ref().ok_or("no catalogue is served")?;
        let id = str_arg(args, "entry_id")?.ok_or("entry_id is required")?;
        let entry = catalog
            .entries
            .iter()
            .find(|e| e.id == id)
            .ok_or_else(|| ToolError(format!("no catalogued question {id}")))?;
        let values: BTreeMap<String, J> = match args.get("params") {
            None | Some(J::Null) => BTreeMap::new(),
            Some(J::Object(m)) => m.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            Some(_) => return Err("params must be an object".into()),
        };
        let batch = crate::snapshot::verify::run_template(store, entry, &values)?;
        let mut out = self.bounded(&batch, store, self.config.max_rows);
        out["question"] = json!(entry.question);
        Ok(out)
    }

    // ---- shared ------------------------------------------------------------

    fn read(&self, engine: &QueryEngine, store: &GraphStore, cypher: &str, params: &BoundParams) -> Result<RecordBatch, ToolError> {
        engine
            .execute_within_with_dialect(cypher, store, params, self.config.time_limit, crate::query::Dialect::Cypher)
            .map_err(|e| ToolError(e.to_string()))
    }

    fn limit(&self, args: &J) -> Result<usize, ToolError> {
        let limit = int_arg(args, "limit")?.unwrap_or(self.config.max_rows as i64);
        if limit < 1 {
            return Err("limit must be at least 1".into());
        }
        Ok((limit as usize).min(self.config.max_rows))
    }

    /// The batch as `{columns, rows, row_count, returned, truncated}`, cut to
    /// `max_rows` (never more than the configured `max_rows`; `usize::MAX`
    /// for no row cap) and then to the byte budget. The first row is always
    /// kept, so a single large answer -- the schema -- is returned whole.
    fn bounded(&self, batch: &RecordBatch, store: &GraphStore, max_rows: usize) -> J {
        self.bounded_as(batch, store, max_rows, Nodes::Full)
    }

    fn bounded_as(&self, batch: &RecordBatch, store: &GraphStore, max_rows: usize, nodes: Nodes) -> J {
        let cap = if max_rows == usize::MAX {
            usize::MAX
        } else {
            max_rows.min(self.config.max_rows).max(1)
        };
        let total = batch.records.len();
        let mut rows: Vec<J> = Vec::new();
        let mut bytes = 0usize;
        let mut cut: Option<&str> = None;
        for record in &batch.records {
            if rows.len() >= cap {
                cut = Some("max_rows");
                break;
            }
            let row: Map<String, J> = batch
                .columns
                .iter()
                .map(|c| (c.clone(), record.get(c).map_or(J::Null, |v| cell(v, store, nodes))))
                .collect();
            let row = J::Object(row);
            let size = row.to_string().len() + 1;
            if bytes + size > self.config.inline_budget_bytes && !rows.is_empty() {
                cut = Some("inline_budget_bytes");
                break;
            }
            bytes += size;
            rows.push(row);
        }
        let mut out = json!({
            "columns": batch.columns,
            "row_count": total,
            "returned": rows.len(),
            "truncated": cut.is_some(),
            "rows": rows,
        });
        if let Some(reason) = cut {
            out["truncated_by"] = json!(reason);
        }
        out
    }
}

/// How a node in a result is rendered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Nodes {
    /// Id, labels and every property.
    Full,
    /// Id, labels and the first of `name`, `title`, `id` it has: an
    /// algorithm's rows are about many nodes, and full properties would let
    /// only a handful of them into the byte budget. `graph_lookup_entity` or
    /// `graph_query_readonly` reads the rest.
    Compact,
}

fn compact_node_json(id: NodeId, store: &GraphStore) -> J {
    match store.node_materialized(id) {
        Some(n) => {
            let mut labels: Vec<&str> = n.labels.iter().map(|l| l.as_str()).collect();
            labels.sort_unstable();
            let mut out = json!({"_id": id.as_u64(), "_labels": labels});
            if let Some((k, v)) = ["name", "title", "id"]
                .iter()
                .find_map(|k| n.properties.get(*k).map(|v| (*k, v)))
            {
                out[k] = v.to_json();
            }
            out
        }
        None => json!({"_id": id.as_u64()}),
    }
}

/// One cell as JSON. A node is its id, labels and properties; an edge its id,
/// type, ends and properties, read from the store so late-materialised
/// references carry their data.
fn cell(v: &Cell, store: &GraphStore, nodes: Nodes) -> J {
    match v {
        Cell::Node(id, _) | Cell::NodeRef(id) => match nodes {
            Nodes::Full => node_json(*id, store),
            Nodes::Compact => compact_node_json(*id, store),
        },
        Cell::Edge(id, e) => json!({
            "_id": id.as_u64(), "_type": e.edge_type.as_str(),
            "_start": e.source.as_u64(), "_end": e.target.as_u64(),
            "properties": props_json(e.properties.iter()),
        }),
        Cell::EdgeRef(id, s, t, ty) => {
            let props = store.get_edge(*id).map(|e| props_json(e.properties.iter())).unwrap_or_default();
            json!({"_id": id.as_u64(), "_type": ty.as_str(), "_start": s.as_u64(), "_end": t.as_u64(),
                   "properties": props})
        }
        Cell::List(items) => J::Array(items.iter().map(|i| cell(i, store, nodes)).collect()),
        Cell::Map(m) => J::Object(m.iter().map(|(k, v)| (k.clone(), cell(v, store, nodes))).collect()),
        other => crate::snapshot::results::cell_json(other),
    }
}

fn node_json(id: NodeId, store: &GraphStore) -> J {
    match store.node_materialized(id) {
        Some(n) => {
            let mut labels: Vec<&str> = n.labels.iter().map(|l| l.as_str()).collect();
            labels.sort_unstable();
            json!({"_id": id.as_u64(), "_labels": labels, "properties": props_json(n.properties.iter())})
        }
        None => json!({"_id": id.as_u64()}),
    }
}

fn props_json<'a>(props: impl Iterator<Item = (&'a String, &'a PropertyValue)>) -> Map<String, J> {
    // Sorted, so the same node renders the same way twice.
    let sorted: BTreeMap<&String, J> = props.map(|(k, v)| (k, v.to_json())).collect();
    sorted.into_iter().map(|(k, v)| (k.clone(), v)).collect()
}

fn str_arg(args: &J, name: &str) -> Result<Option<String>, ToolError> {
    match args.get(name) {
        None | Some(J::Null) => Ok(None),
        Some(J::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(ToolError(format!("{name} must be a string"))),
    }
}

fn int_arg(args: &J, name: &str) -> Result<Option<i64>, ToolError> {
    match args.get(name) {
        None | Some(J::Null) => Ok(None),
        Some(v) => v
            .as_i64()
            .map(Some)
            .ok_or_else(|| ToolError(format!("{name} must be an integer"))),
    }
}

fn object_params(v: Option<&J>) -> Result<BoundParams, ToolError> {
    match v {
        None | Some(J::Null) => Ok(BoundParams::new()),
        Some(J::Object(m)) => {
            let map: HashMap<String, J> = m.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            Ok(crate::query::bind::properties_from_json(&map)?)
        }
        Some(_) => Err("params must be an object".into()),
    }
}

/// `name`, if it is one of `existing`. Quoted into a query afterwards, so it
/// must not be able to close the quote.
fn known<'a>(name: &str, existing: impl Iterator<Item = &'a str>, what: &str) -> Result<String, ToolError> {
    let all: BTreeSet<&str> = existing.collect();
    if name.contains('`') || !all.contains(name) {
        let shown: Vec<&str> = all.iter().take(MAX_NAMES_SHOWN).copied().collect();
        return Err(ToolError(format!(
            "no {what} {name:?} in this graph; it has: {}",
            shown.join(", ")
        )));
    }
    Ok(name.to_string())
}

/// A property name: `[A-Za-z_][A-Za-z0-9_]*`. Not checked against the graph,
/// because a missing property is a legitimate empty answer.
fn identifier(name: &str, what: &str) -> Result<String, ToolError> {
    let mut chars = name.chars();
    let ok = chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if !ok {
        return Err(ToolError(format!("{what} must match [A-Za-z_][A-Za-z0-9_]*, not {name:?}")));
    }
    Ok(name.to_string())
}

/// The catalogue entry `name` resolves to: its spelling or an alias, in any
/// case, with or without the `samyama.` prefix, as the executor resolves it.
pub(crate) fn find_algorithm(name: &str) -> Option<&'static AlgorithmEntry> {
    let n = name.trim().to_ascii_lowercase();
    let n = n.strip_prefix("samyama.").unwrap_or(&n);
    let matches = |n: &str| {
        ALGORITHM_CATALOG.iter().find(|a| {
            a.name.eq_ignore_ascii_case(n) || a.aliases.iter().any(|al| al.eq_ignore_ascii_case(n))
        })
    };
    // `pageRank` as well as `algo.pageRank`, as the catalogue route promises.
    matches(n).or_else(|| matches(&format!("algo.{n}")))
}

fn words(s: &str) -> Vec<String> {
    s.split(|c: char| !c.is_alphanumeric())
        // Characters, not bytes: a one-character word in any script is noise.
        .filter(|w| w.chars().count() > 1)
        .map(|w| w.to_lowercase())
        .collect()
}

/// The `k` documents sharing most with `query`, by BM25 over their words.
fn rank(query: &str, docs: &[(J, String)], k: usize) -> Vec<J> {
    let tokenised: Vec<Vec<String>> = docs.iter().map(|(_, t)| words(t)).collect();
    let n = tokenised.len().max(1) as f64;
    let avg = tokenised.iter().map(Vec::len).sum::<usize>() as f64 / n;
    let terms: BTreeSet<String> = words(query).into_iter().collect();
    // Each term's inverse document frequency, once, not once per document.
    let idf: Vec<(&String, f64)> = terms
        .iter()
        .map(|t| {
            let df = tokenised.iter().filter(|d| d.contains(t)).count() as f64;
            (t, ((n - df + 0.5) / (df + 0.5) + 1.0).ln())
        })
        .collect();
    let (k1, b) = (BM25_K1, BM25_B);
    let mut scored: Vec<(f64, usize)> = tokenised
        .iter()
        .enumerate()
        .map(|(i, doc)| {
            let mut score = 0.0;
            for (t, idf) in &idf {
                let tf = doc.iter().filter(|w| w == t).count() as f64;
                if tf == 0.0 {
                    continue;
                }
                score += idf * tf * (k1 + 1.0) / (tf + k1 * (1.0 - b + b * doc.len() as f64 / avg.max(1.0)));
            }
            (score, i)
        })
        .filter(|(s, _)| *s > 0.0)
        .collect();
    scored.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
    scored
        .into_iter()
        .take(k)
        .map(|(score, i)| {
            let mut d = docs[i].0.clone();
            d["score"] = json!((score * SCORE_SCALE).round() / SCORE_SCALE);
            d
        })
        .collect()
}

/// Serve MCP over stdio: one JSON-RPC message per line in, one per line out
/// (the transport MCP calls stdio). Returns when the input ends.
pub fn serve_stdio(
    server: &McpServer,
    store: &GraphStore,
    engine: &QueryEngine,
    input: impl BufRead,
    mut output: impl Write,
) -> std::io::Result<()> {
    for line in input.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        if let Some(reply) = server.handle_text(&line, store, engine) {
            writeln!(output, "{reply}")?;
            output.flush()?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;

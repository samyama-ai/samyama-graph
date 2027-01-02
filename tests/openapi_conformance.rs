//! Every operation in `openapi/openapi.yaml` answers as the document says (API-01, #1723).
//!
//! The document is the contract a client is generated from. An answer whose
//! status the operation does not list, or whose Content-Type the listed status
//! does not declare, breaks such a client at exactly the moment something went
//! wrong -- a 400 sent as `text/plain` to a client that parses `{"error": ...}`
//! fails on the error it was meant to report. The CH-API check in the
//! benchmarks repo found 8 such operations; nothing in this repo caught drift.
//!
//! Each operation is called through the real router (`HttpServer::router`)
//! with a well-formed request and with malformed ones, and every answer is held
//! to the document: its status must be listed for that operation, and its
//! Content-Type must be one that status declares. The operations are read from
//! the YAML, so a documented operation with no probe here fails the run rather
//! than being skipped.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request};
use http_body_util::BodyExt;
use samyama::graph::GraphStore;
use samyama::http::server::HttpServer;
use samyama::persistence::TenantManager;
use tokio::sync::RwLock;
use tower::ServiceExt;

const DOC: &str = "openapi/openapi.yaml";

/// `(METHOD, path)` -> status -> the media types that status declares.
/// A status with no `content` maps to an empty list: it promises no body type.
type Contract = BTreeMap<(String, String), BTreeMap<String, Vec<String>>>;

fn contract() -> Contract {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(DOC);
    let doc: serde_yaml::Value =
        serde_yaml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let components = &doc["components"]["responses"];
    let mut out = Contract::new();
    for (p, ops) in doc["paths"].as_mapping().unwrap() {
        let p = p.as_str().unwrap().to_string();
        for (m, op) in ops.as_mapping().unwrap() {
            let m = m.as_str().unwrap().to_ascii_uppercase();
            if !["GET", "POST", "PUT", "PATCH", "DELETE"].contains(&m.as_str()) {
                continue;
            }
            let mut statuses = BTreeMap::new();
            for (status, resp) in op["responses"].as_mapping().unwrap() {
                let status = match status {
                    serde_yaml::Value::Number(n) => n.to_string(),
                    other => other.as_str().unwrap().to_string(),
                };
                // A `$ref` to a shared response is followed.
                let resp = match resp["$ref"].as_str() {
                    Some(r) => &components[r.rsplit('/').next().unwrap()],
                    None => resp,
                };
                let types = resp["content"]
                    .as_mapping()
                    .map(|c| c.keys().map(|k| k.as_str().unwrap().to_string()).collect())
                    .unwrap_or_default();
                statuses.insert(status, types);
            }
            out.insert((m, p.clone()), statuses);
        }
    }
    out
}

/// One request to send: a body and its Content-Type.
struct Probe {
    what: &'static str,
    path: &'static str,
    body: Option<(&'static str, Vec<u8>)>,
}

fn json(what: &'static str, path: &'static str, body: &str) -> Probe {
    Probe {
        what,
        path,
        body: Some(("application/json", body.as_bytes().to_vec())),
    }
}

fn bare(what: &'static str, path: &'static str) -> Probe {
    Probe {
        what,
        path,
        body: None,
    }
}

fn raw(what: &'static str, path: &'static str, ct: &'static str, body: &str) -> Probe {
    Probe {
        what,
        path,
        body: Some((ct, body.as_bytes().to_vec())),
    }
}

/// The requests each documented operation gets: a well-formed one where one
/// can be made without outside services, and the malformed ones a client
/// actually sends -- broken JSON, a missing required field, the wrong
/// Content-Type, an unknown id.
fn probes(method: &str, path: &str) -> Option<Vec<Probe>> {
    const BROKEN: &str = "{";
    let p = match (method, path) {
        ("POST", "/api/query") => vec![
            json("a read", "/api/query", r#"{"query": "RETURN 1 AS x"}"#),
            json("a syntax error", "/api/query", r#"{"query": "RETRUN 1"}"#),
            json("no query field", "/api/query", r#"{}"#),
            json("broken JSON", "/api/query", BROKEN),
            raw("not JSON", "/api/query", "text/plain", "RETURN 1"),
        ],
        ("POST", "/api/tx/begin") => vec![bare("begin", "/api/tx/begin")],
        ("POST", "/api/tx/{id}/commit") => vec![bare("unknown id", "/api/tx/nope/commit")],
        ("POST", "/api/tx/{id}/rollback") => vec![bare("unknown id", "/api/tx/nope/rollback")],
        ("GET", "/api/requests/{key}") => vec![bare("unknown key", "/api/requests/nope")],
        ("GET", "/api/schema") => vec![
            bare("schema", "/api/schema"),
            bare("unknown subgraph", "/api/schema?subgraph=nope"),
        ],
        ("GET", "/api/subgraphs") => vec![bare("list", "/api/subgraphs")],
        ("POST", "/api/subgraphs") => vec![
            json(
                "a definition",
                "/api/subgraphs",
                r#"{"name": "people", "labels": ["Person"], "edge_types": ["KNOWS"]}"#,
            ),
            json("no labels", "/api/subgraphs", r#"{"name": "empty", "labels": []}"#),
            json(
                "a bad predicate",
                "/api/subgraphs",
                r#"{"name": "p", "labels": ["Person"], "where": {"Person": "count(*) > 1"}}"#,
            ),
            json("no name", "/api/subgraphs", r#"{"labels": ["Person"]}"#),
            json("broken JSON", "/api/subgraphs", BROKEN),
        ],
        ("GET", "/api/subgraphs/{name}") => vec![bare("unknown name", "/api/subgraphs/nope")],
        ("DELETE", "/api/subgraphs/{name}") => vec![bare("unknown name", "/api/subgraphs/nope")],
        ("GET", "/api/algorithms/catalog") => vec![bare("catalog", "/api/algorithms/catalog")],
        ("POST", "/api/planner/diagram") => vec![
            json("default json diagram", "/api/planner/diagram", r#"{"grid_size": 8}"#),
            json("svg diagram", "/api/planner/diagram", r#"{"grid_size": 8, "format": "svg"}"#),
            json("invalid grid size", "/api/planner/diagram", r#"{"grid_size": 1}"#),
            json("broken JSON", "/api/planner/diagram", BROKEN),
        ],
        ("POST", "/api/import/csv") => vec![
            raw("not multipart", "/api/import/csv", "application/json", "{}"),
            raw(
                "multipart with no file",
                "/api/import/csv",
                "multipart/form-data; boundary=X",
                "--X--\r\n",
            ),
        ],
        ("POST", "/api/import/parquet") => vec![
            raw(
                "no label",
                "/api/import/parquet",
                "application/octet-stream",
                "PAR1",
            ),
            raw(
                "not parquet",
                "/api/import/parquet?label=Doc",
                "application/octet-stream",
                "nope",
            ),
        ],
        ("POST", "/api/query/export") => vec![
            json(
                "an export",
                "/api/query/export",
                r#"{"query": "RETURN 1 AS x"}"#,
            ),
            json(
                "unknown format",
                "/api/query/export",
                r#"{"query": "RETURN 1", "format": "xls"}"#,
            ),
            json("broken JSON", "/api/query/export", BROKEN),
        ],
        ("POST", "/api/import/json") => vec![
            json(
                "an import",
                "/api/import/json",
                r#"{"label": "P", "nodes": [{"name": "a"}]}"#,
            ),
            json("no nodes", "/api/import/json", r#"{"label": "P"}"#),
            json("broken JSON", "/api/import/json", BROKEN),
        ],
        ("GET", "/") => vec![bare("root", "/")],
        ("GET", "/optimize/algorithms") => vec![bare("list", "/optimize/algorithms")],
        ("GET", "/optimize/benchmarks") => vec![bare("list", "/optimize/benchmarks")],
        ("POST", "/optimize/solve") => vec![
            json(
                "unknown algorithm",
                "/optimize/solve",
                r#"{"algorithm": "nope"}"#,
            ),
            json("broken JSON", "/optimize/solve", BROKEN),
        ],
        ("GET", "/optimize/solve/{id}/stream") => {
            vec![bare("unknown id", "/optimize/solve/nope/stream")]
        }
        ("POST", "/optimize/solve/{id}/cancel") => {
            vec![bare("unknown id", "/optimize/solve/nope/cancel")]
        }
        // Mem0-compatible memory (#2134).
        ("POST", "/v1/memories/") => vec![
            json("an add", "/v1/memories/", r#"{"messages": [{"role": "user", "content": "I like tea"}], "user_id": "u"}"#),
            json("one string", "/v1/memories/", r#"{"messages": "I like tea", "agent_id": "a"}"#),
            json("only a system message", "/v1/memories/", r#"{"messages": [{"role": "system", "content": "x"}], "run_id": "r"}"#),
            json("no identifier", "/v1/memories/", r#"{"messages": "I like tea"}"#),
            json("no messages", "/v1/memories/", r#"{"user_id": "u"}"#),
            json("broken JSON", "/v1/memories/", BROKEN),
            raw("not JSON", "/v1/memories/", "text/plain", "I like tea"),
        ],
        ("GET", "/v1/memories/") => vec![
            bare("a list", "/v1/memories/?user_id=u"),
            bare("no identifier", "/v1/memories/"),
            bare("a bad limit", "/v1/memories/?user_id=u&limit=0"),
        ],
        ("POST", "/v1/memories") => vec![
            json("an add", "/v1/memories", r#"{"messages": [{"role": "user", "content": "I like tea"}], "user_id": "u"}"#),
            json("one string", "/v1/memories", r#"{"messages": "I like tea", "agent_id": "a"}"#),
            json("only a system message", "/v1/memories", r#"{"messages": [{"role": "system", "content": "x"}], "run_id": "r"}"#),
            json("no identifier", "/v1/memories", r#"{"messages": "I like tea"}"#),
            json("no messages", "/v1/memories", r#"{"user_id": "u"}"#),
            json("broken JSON", "/v1/memories", BROKEN),
            raw("not JSON", "/v1/memories", "text/plain", "I like tea"),
        ],
        ("GET", "/v1/memories") => vec![
            bare("a list", "/v1/memories?user_id=u"),
            bare("no identifier", "/v1/memories"),
            bare("a bad limit", "/v1/memories?user_id=u&limit=0"),
        ],
        ("POST", "/v1/memories/search/") => vec![
            json("a search", "/v1/memories/search/", r#"{"query": "tea", "user_id": "u"}"#),
            json("ids in filters", "/v1/memories/search/", r#"{"query": "tea", "filters": {"user_id": "u", "topic": "x"}}"#),
            json("no identifier", "/v1/memories/search/", r#"{"query": "tea"}"#),
            json("a nested filter", "/v1/memories/search/", r#"{"query": "tea", "user_id": "u", "filters": {"AND": []}}"#),
            json("no query", "/v1/memories/search/", r#"{"user_id": "u"}"#),
            json("broken JSON", "/v1/memories/search/", BROKEN),
        ],
        ("POST", "/v1/memories/search") => vec![
            json("a search", "/v1/memories/search", r#"{"query": "tea", "user_id": "u"}"#),
            json("ids in filters", "/v1/memories/search", r#"{"query": "tea", "filters": {"user_id": "u", "topic": "x"}}"#),
            json("no identifier", "/v1/memories/search", r#"{"query": "tea"}"#),
            json("a nested filter", "/v1/memories/search", r#"{"query": "tea", "user_id": "u", "filters": {"AND": []}}"#),
            json("no query", "/v1/memories/search", r#"{"user_id": "u"}"#),
            json("broken JSON", "/v1/memories/search", BROKEN),
        ],
        ("GET", "/v1/memories/{id}/") => vec![
            bare("unknown id", "/v1/memories/987654321/"),
            bare("not an id", "/v1/memories/nope/"),
        ],
        ("DELETE", "/v1/memories/{id}/") => vec![
            bare("unknown id", "/v1/memories/987654321/"),
            bare("not an id", "/v1/memories/nope/"),
        ],
        ("GET", "/v1/memories/{id}") => vec![
            bare("unknown id", "/v1/memories/987654321"),
            bare("not an id", "/v1/memories/nope"),
        ],
        ("DELETE", "/v1/memories/{id}") => vec![
            bare("unknown id", "/v1/memories/987654321"),
            bare("not an id", "/v1/memories/nope"),
        ],
        ("GET", "/api/memory") => vec![bare("memory", "/api/memory")],
        ("POST", "/api/memory/context") => vec![
            json("a context", "/api/memory/context", r#"{"scope": {"agent_id": "a"}, "query_text": "tea", "token_budget": 200}"#),
            json("no scope keys", "/api/memory/context", r#"{"scope": {}, "token_budget": 200}"#),
            json("an unknown scope key", "/api/memory/context", r#"{"scope": {"team": "x"}, "token_budget": 200}"#),
            json("no budget", "/api/memory/context", r#"{"scope": {"agent_id": "a"}}"#),
            json("another graph", "/api/memory/context", r#"{"graph": "other", "scope": {"agent_id": "a"}, "token_budget": 200}"#),
            json("broken JSON", "/api/memory/context", BROKEN),
            raw("not JSON", "/api/memory/context", "text/plain", "tea"),
        ],
        ("GET", "/api/memory/estimate") => vec![
            bare("default estimate", "/api/memory/estimate"),
            bare("parametric estimate", "/api/memory/estimate?nodes=1000&edges=5000"),
            bare("invalid snapshot path", "/api/memory/estimate?snapshot=/nonexistent/missing.sgsnap"),
        ],
        ("GET", "/api/tiers") => vec![bare("tiers", "/api/tiers")],
        ("POST", "/api/tiers") => vec![
            json(
                "update hot budget",
                "/api/tiers",
                r#"{"hot_budget_bytes": 65536, "evict": true}"#,
            ),
            json("broken JSON", "/api/tiers", BROKEN),
        ],
        // Started without --shard-* flags: the answer is `mode: standalone`.
        ("GET", "/api/cluster") => vec![bare("standalone", "/api/cluster")],
        ("GET", "/api/slowlog") => vec![
            bare("slowlog", "/api/slowlog"),
            bare("a limit", "/api/slowlog?limit=1"),
            bare("a negative limit", "/api/slowlog?limit=-1"),
        ],
        ("DELETE", "/api/slowlog") => vec![bare("reset", "/api/slowlog")],
        // ALGO-12 (#1693): nothing is running in the test server, so the list
        // is empty and a cancel finds no call -- the 404 the document lists.
        ("GET", "/api/algorithms/running") => vec![bare("running", "/api/algorithms/running")],
        ("POST", "/api/algorithms/running/{id}/cancel") => {
            vec![bare("no such call", "/api/algorithms/running/987654321/cancel")]
        }
        ("POST", "/api/sparql") => vec![
            json("a SELECT", "/api/sparql", r#"{"query": "SELECT ?s WHERE { ?s ?p ?o } LIMIT 1"}"#),
            json("an ASK", "/api/sparql", r#"{"query": "ASK { ?s ?p ?o }"}"#),
            raw("a SPARQL body", "/api/sparql", "application/sparql-query", "SELECT ?s WHERE { ?s ?p ?o } LIMIT 1"),
            json("a syntax error", "/api/sparql", r#"{"query": "SELEKT ?s"}"#),
            json("a CONSTRUCT", "/api/sparql", r#"{"query": "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }"}"#),
            json("another graph", "/api/sparql", r#"{"query": "ASK { ?s ?p ?o }", "graph": "other"}"#),
            json("broken JSON", "/api/sparql", BROKEN),
        ],
        ("POST", "/api/sql") => vec![
            json("a SELECT", "/api/sql", r#"{"query": "SELECT 1 AS x"}"#),
            json("a CSV export", "/api/sql", r#"{"query": "SELECT 1 AS x", "format": "csv"}"#),
            json("an Arrow export", "/api/sql", r#"{"query": "SELECT 1 AS x", "format": "arrow"}"#),
            raw("a SQL body", "/api/sql", "application/sql", "SELECT table_name FROM INFORMATION_SCHEMA.TABLES"),
            json("a syntax error", "/api/sql", r#"{"query": "SELEKT 1"}"#),
            json("a DDL refusal", "/api/sql", r#"{"query": "CREATE TABLE t (x INT)"}"#),
            json("unknown format", "/api/sql", r#"{"query": "SELECT 1", "format": "xls"}"#),
            json("another graph", "/api/sql", r#"{"query": "SELECT 1", "graph": "other"}"#),
            json("broken JSON", "/api/sql", BROKEN),
        ],
        ("GET", "/api/changes") => vec![
            bare("no token", "/api/changes"),
            bare("a token that does not parse", "/api/changes?since=nope"),
        ],
        ("GET", "/api/subscribe") => vec![
            bare("bounded subgraph snapshot", "/api/subscribe?node_ids=1&max_frames=1"),
            bare("empty watch_subgraph", "/api/subscribe"),
            bare("interval out of range", "/api/subscribe?node_ids=1&frame_interval_ms=5"),
        ],
        ("POST", "/api/subscribe") => vec![
            json(
                "bounded query snapshot",
                "/api/subscribe",
                r#"{"mode": "watch_query", "query": "MATCH (n) RETURN n LIMIT 1", "max_frames": 1}"#,
            ),
            json(
                "write query refused",
                "/api/subscribe",
                r#"{"mode": "watch_query", "query": "CREATE (:Hack)"}"#,
            ),
            json("broken JSON", "/api/subscribe", BROKEN),
        ],
        ("GET", "/api/cdc/events") => vec![
            bare("no data directory", "/api/cdc/events"),
            bare("an offset that does not parse", "/api/cdc/events?after=x"),
            bare("a zero limit", "/api/cdc/events?limit=0"),
        ],
        ("GET", "/metrics") => vec![bare("metrics", "/metrics")],
        ("GET", "/api/status") => vec![bare("status", "/api/status")],
        ("GET", "/api/tenants") => vec![bare("list", "/api/tenants")],
        ("POST", "/api/tenants") => vec![
            json(
                "a tenant",
                "/api/tenants",
                r#"{"id": "probe", "name": "Probe"}"#,
            ),
            json(
                "the same tenant again",
                "/api/tenants",
                r#"{"id": "probe", "name": "Probe"}"#,
            ),
            json("broken JSON", "/api/tenants", BROKEN),
        ],
        ("GET", "/api/tenants/{id}") => vec![bare("unknown id", "/api/tenants/nope")],
        ("DELETE", "/api/tenants/{id}") => vec![bare("unknown id", "/api/tenants/nope")],
        ("PATCH", "/api/tenants/{id}") => vec![
            json("unknown id", "/api/tenants/nope", r#"{}"#),
            json("broken JSON", "/api/tenants/nope", BROKEN),
        ],
        ("POST", "/api/sample") => vec![
            json("a sample", "/api/sample", r#"{}"#),
            json("broken JSON", "/api/sample", BROKEN),
        ],
        ("POST", "/api/signals/ingest") => vec![
            json("empty batch", "/api/signals/ingest", r#"{"signals": [], "kinematics": []}"#),
            raw(
                "ndjson tick",
                "/api/signals/ingest",
                "application/x-ndjson",
                r#"{"entity_type":"node","entity_id":1,"channel":"speed_kmh","timestamp_ms":1700000000000,"value":85.5}"#,
            ),
            json("broken JSON", "/api/signals/ingest", BROKEN),
        ],
        ("GET", "/api/signals/delta") => vec![
            bare("from zero", "/api/signals/delta?since_seq=0"),
            bare("bad since_seq", "/api/signals/delta?since_seq=nope"),
        ],
        ("POST", "/mcp") => vec![
            json("a ping", "/mcp", r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#),
            json("tools/list", "/mcp", r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#),
            json(
                "a tool call",
                "/mcp",
                r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"graph_query_readonly","arguments":{"cypher":"MATCH (n) RETURN count(n) AS c"}}}"#,
            ),
            json("a notification", "/mcp", r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#),
            json("an unknown method", "/mcp", r#"{"jsonrpc":"2.0","id":4,"method":"nope"}"#),
            json("broken JSON", "/mcp", BROKEN),
        ],
        ("DELETE", "/mcp") => vec![bare("no session header", "/mcp")],
        ("GET", "/api/vector/indexes") => vec![bare("list", "/api/vector/indexes")],
        ("POST", "/api/vector/indexes") => vec![
            json("no fields", "/api/vector/indexes", r#"{}"#),
            json("broken JSON", "/api/vector/indexes", BROKEN),
        ],
        ("POST", "/api/vector-search") => vec![
            json("no fields", "/api/vector-search", r#"{}"#),
            json("broken JSON", "/api/vector-search", BROKEN),
        ],
        ("POST", "/api/snapshot/export") => vec![
            bare("export", "/api/snapshot/export"),
            // #2242: a full backup, and a value that is not a boolean.
            bare("with agent memory", "/api/snapshot/export?include_agent_memory=true"),
            bare("a flag that is not a boolean", "/api/snapshot/export?include_agent_memory=yes"),
        ],
        ("POST", "/api/snapshot/import") => vec![raw(
            "not multipart",
            "/api/snapshot/import",
            "application/json",
            "{}",
        )],
        // A fresh server has no catalog, so these answer `no_catalog`; the
        // loaded paths are covered by tests/query_catalog_http.rs (#2026).
        ("POST", "/api/queries/import") => vec![
            raw("not multipart", "/api/queries/import", "application/json", "{}"),
            raw(
                "multipart with no file",
                "/api/queries/import",
                "multipart/form-data; boundary=X",
                "--X--\r\n",
            ),
            raw(
                "not a catalog",
                "/api/queries/import",
                "multipart/form-data; boundary=X",
                "--X\r\nContent-Disposition: form-data; name=\"file\"; filename=\"c.sgqueries\"\r\n\r\nnope\r\n--X--\r\n",
            ),
        ],
        ("GET", "/api/queries") => vec![
            bare("no catalog", "/api/queries"),
            bare("another graph", "/api/queries?graph=other"),
        ],
        ("GET", "/api/queries/{id}") => vec![bare("no catalog", "/api/queries/nope")],
        ("POST", "/api/queries/{id}/run") => vec![
            json("no catalog", "/api/queries/nope/run", r#"{"params": {}}"#),
            json("an unknown field", "/api/queries/nope/run", r#"{"param": {}}"#),
            json("broken JSON", "/api/queries/nope/run", BROKEN),
        ],
        ("POST", "/api/enrich/policy") => vec![
            json("no fields", "/api/enrich/policy", r#"{}"#),
            json("broken JSON", "/api/enrich/policy", BROKEN),
        ],
        ("POST", "/api/enrich") => vec![
            json("no fields", "/api/enrich", r#"{}"#),
            json("broken JSON", "/api/enrich", BROKEN),
        ],
        ("POST", "/api/verify") => vec![
            json("no fields", "/api/verify", r#"{}"#),
            json("broken JSON", "/api/verify", BROKEN),
        ],
        ("POST", "/api/retract") => vec![
            json("no fields", "/api/retract", r#"{}"#),
            json("broken JSON", "/api/retract", BROKEN),
        ],
        ("POST", "/api/evidence/query") => vec![
            json("read query", "/api/evidence/query", r#"{"query": "MATCH (n) RETURN n LIMIT 1"}"#),
            json("write refused", "/api/evidence/query", r#"{"query": "CREATE (:X)"}"#),
            json("broken JSON", "/api/evidence/query", BROKEN),
        ],
        ("GET", "/api/evidence/compliance") => vec![
            bare("default mode", "/api/evidence/compliance"),
            bare("commercial mode", "/api/evidence/compliance?mode=commercial_saas"),
            bare("invalid mode", "/api/evidence/compliance?mode=nope"),
        ],
        ("POST", "/api/evidence/sync") => vec![
            json(
                "empty sync batch",
                "/api/evidence/sync",
                r#"{"source_system":"clinicaltrials.gov","source_version":"2026-06","license":"Public-Domain-NLM","redistributable":true,"synced_at":"2026-06-01T00:00:00Z"}"#,
            ),
            json("broken JSON", "/api/evidence/sync", BROKEN),
        ],
        // #1716. The router these probes run against has no credentials and no
        // audit log, which is the state each of these routes refuses in: the
        // two lookup/revert routes want an authenticated Admin (401) and the
        // proposal route wants `--audit-log` (503). Both are documented, so the
        // refusal path is what gets probed here; the applied-and-reverted round
        // trip is covered in `http::server::cov_tests`, which can configure a
        // log and an Admin.
        ("GET", "/api/agent/changes/{id}") => {
            vec![bare("no credential", "/api/agent/changes/nope")]
        }
        ("POST", "/api/agent/changes/{id}/revert") => {
            vec![bare("no credential", "/api/agent/changes/nope/revert")]
        }
        ("POST", "/api/agent/schema/proposals") => vec![
            json(
                "audit logging disabled",
                "/api/agent/schema/proposals",
                r#"{"agent_id": "a", "statement": "CREATE INDEX ON :P(name)", "rationale": "why"}"#,
            ),
            json("broken JSON", "/api/agent/schema/proposals", BROKEN),
        ],
        ("POST", "/api/agent/schema/proposals/{id}/apply") => {
            vec![bare("no credential", "/api/agent/schema/proposals/nope/apply")]
        }
        ("POST", "/api/nlq") => vec![
            json("no fields", "/api/nlq", r#"{}"#),
            json("broken JSON", "/api/nlq", BROKEN),
        ],
        ("GET", "/api/hierarchies") => vec![bare("list", "/api/hierarchies")],
        ("POST", "/api/hierarchies/{name}/cues") => vec![
            json("unknown hierarchy", "/api/hierarchies/nope/cues", r#"{}"#),
            json("broken JSON", "/api/hierarchies/nope/cues", BROKEN),
        ],
        ("GET", "/api/icons") => vec![
            bare("get", "/api/icons"),
            bare("another graph", "/api/icons?graph=other"),
        ],
        ("PUT", "/api/icons") => vec![
            json("empty style", "/api/icons", r#"{}"#),
            json(
                "bad colour",
                "/api/icons",
                r##"{"nodes": {"A": {"color": "red"}}}"##,
            ),
            json("broken JSON", "/api/icons", BROKEN),
        ],
        ("GET", "/api/structure") => vec![bare("get", "/api/structure")],
        ("PUT", "/api/structure") => vec![
            json("no fields", "/api/structure", r#"{}"#),
            json("broken JSON", "/api/structure", BROKEN),
        ],
        ("POST", "/api/structure/cues") => vec![
            json("no fields", "/api/structure/cues", r#"{}"#),
            json("broken JSON", "/api/structure/cues", BROKEN),
        ],
        // #2216: the test server requires no credentials, so there is nobody
        // to be Admin and both answer the documented 403.
        ("POST", "/api/auth/grants") => vec![
            json(
                "caveats",
                "/api/auth/grants",
                r#"{"exp": 4102444800, "tenants": ["default"], "ops": ["read"]}"#,
            ),
            json("an unknown caveat", "/api/auth/grants", r#"{"nope": 1}"#),
            json("broken JSON", "/api/auth/grants", BROKEN),
        ],
        ("POST", "/api/auth/grants/{id}/revoke") => vec![bare(
            "an id",
            "/api/auth/grants/0123456789abcdef0123456789abcdef/revoke",
        )],
        _ => return None,
    };
    Some(p)
}

fn router() -> axum::Router {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    HttpServer::new(store, 0)
        .with_tenant_manager(Arc::new(TenantManager::new()))
        .router()
}

#[tokio::test]
async fn every_documented_operation_answers_with_a_status_and_type_the_document_lists() {
    let contract = contract();
    assert!(
        contract.len() >= 39,
        "read only {} operations from {DOC}",
        contract.len()
    );
    let mut wrong = Vec::new();
    let mut unprobed = Vec::new();
    let mut sent = 0;
    for ((method, path), statuses) in &contract {
        let Some(probes) = probes(method, path) else {
            unprobed.push(format!("{method} {path}"));
            continue;
        };
        // A fresh server per operation: a transaction `tx/begin` leaves open
        // would otherwise make every later write wait for its timeout.
        let app = router();
        for probe in probes {
            let mut req = Request::builder()
                .method(Method::from_bytes(method.as_bytes()).unwrap())
                .uri(probe.path);
            let body = match probe.body {
                Some((ct, bytes)) => {
                    req = req.header("content-type", ct);
                    Body::from(bytes)
                }
                None => Body::empty(),
            };
            let resp = app.clone().oneshot(req.body(body).unwrap()).await.unwrap();
            sent += 1;
            let status = resp.status().as_u16().to_string();
            let ct = resp.headers().get("content-type").map(|v| {
                v.to_str()
                    .unwrap()
                    .split(';')
                    .next()
                    .unwrap()
                    .trim()
                    .to_string()
            });
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            let shown = String::from_utf8_lossy(&body[..body.len().min(120)]).to_string();
            let call = format!("{method} {path} ({}, sent to {})", probe.what, probe.path);
            let Some(types) = statuses.get(&status).or_else(|| statuses.get("default")) else {
                wrong.push(format!(
                    "{call}: status {status} is not documented (documents {:?}); body {shown:?}",
                    statuses.keys().collect::<Vec<_>>()
                ));
                continue;
            };
            match (&ct, types.is_empty()) {
                (_, true) => {}
                (Some(ct), false) if types.iter().any(|t| t == ct) => {}
                _ => wrong.push(format!(
                    "{call}: {status} answered Content-Type {ct:?}, the document declares \
                     {types:?}; body {shown:?}"
                )),
            }
            // Every error the document declares is an `ErrorResponse`: an
            // object with an `error` string.
            if status.starts_with('4') || status.starts_with('5') {
                let error = serde_json::from_slice::<serde_json::Value>(&body)
                    .ok()
                    .and_then(|v| v.get("error").and_then(|e| e.as_str()).map(str::to_string));
                if error.as_deref().is_none_or(str::is_empty) {
                    wrong.push(format!(
                        "{call}: {status} body is not {{\"error\": \"...\"}}: {shown:?}"
                    ));
                }
            }
        }
    }
    assert!(
        unprobed.is_empty(),
        "documented operations with no probe: {unprobed:?}"
    );
    assert!(
        wrong.is_empty(),
        "{} of {sent} answers break {DOC}:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

async fn call(
    app: axum::Router,
    method: &str,
    uri: &str,
    ct: Option<&str>,
    body: Vec<u8>,
) -> (u16, Option<String>, serde_json::Value) {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(ct) = ct {
        req = req.header("content-type", ct);
    }
    let resp = app
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = resp.status().as_u16();
    let ct = resp
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap().to_string());
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        ct,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}

#[tokio::test]
async fn a_request_the_server_cannot_read_is_a_json_400_that_names_the_problem() {
    // Before: 422 text/plain, 400 text/plain and 415 text/plain, one per extractor.
    let cases: [(&str, Option<&str>, &str, &str); 4] = [
        (
            "/api/query",
            Some("application/json"),
            "{}",
            "missing field `query`",
        ),
        (
            "/api/query",
            Some("application/json"),
            "{",
            "EOF while parsing",
        ),
        (
            "/api/query",
            Some("text/plain"),
            "RETURN 1",
            "Content-Type: application/json",
        ),
        (
            "/api/import/parquet",
            Some("application/octet-stream"),
            "PAR1",
            "missing field `label`",
        ),
    ];
    for (uri, ct, body, says) in cases {
        let (status, got_ct, json) = call(router(), "POST", uri, ct, body.into()).await;
        assert_eq!(status, 400, "{uri} {body:?}");
        assert_eq!(
            got_ct.as_deref(),
            Some("application/json"),
            "{uri} {body:?}"
        );
        let error = json["error"].as_str().unwrap_or_default();
        assert!(
            error.contains(says),
            "{uri} {body:?}: {error:?} should say {says:?}"
        );
    }
}

#[tokio::test]
async fn a_body_over_the_limit_keeps_413_and_is_json_too() {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let app = HttpServer::new(store, 0)
        .with_import_body_limit(16)
        .router();
    let (status, ct, json) = call(
        app,
        "POST",
        "/api/import/json",
        Some("application/json"),
        format!(
            r#"{{"label": "P", "nodes": [{{"name": "{}"}}]}}"#,
            "x".repeat(200)
        )
        .into_bytes(),
    )
    .await;
    assert_eq!(status, 413, "a size limit is not a malformed request");
    assert_eq!(ct.as_deref(), Some("application/json"));
    assert!(
        json["error"].as_str().is_some_and(|e| !e.is_empty()),
        "{json}"
    );
}

#[tokio::test]
async fn answers_that_were_already_right_are_left_alone() {
    // A handler's own JSON error keeps its status and its words.
    let (status, _, json) = call(
        router(),
        "POST",
        "/api/query",
        Some("application/json"),
        br#"{"query": "RETRUN 1"}"#.to_vec(),
    )
    .await;
    assert_eq!(status, 400);
    assert!(
        json["error"].as_str().unwrap().contains("SyntaxError"),
        "{json}"
    );
    // `/metrics` is a 200 in Prometheus's text format, and stays one.
    let resp = router()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert!(resp.headers()["content-type"]
        .to_str()
        .unwrap()
        .starts_with("text/plain"));
}

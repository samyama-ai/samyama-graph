//! Command handler for GRAPH.* commands
//!
//! Implements REQ-REDIS-004 (Redis-compatible graph commands)
//! Now with persistence support - writes are persisted to disk when enabled

use crate::graph::GraphStore;
use crate::persistence::{PersistenceManager, TenantManager};
use crate::protocol::resp::RespValue;
use crate::query::{QueryEngine, Value};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::RwLock;
use tracing::{debug, error, warn};

/// How long `INFO` waits for the store. A connection holding a transaction open
/// keeps the writer's lock for up to the transaction timeout, and a monitoring
/// poll must not hang behind it.
const INFO_STORE_WAIT: Duration = Duration::from_millis(100);

/// The trailing argument pair that carries an idempotency key (#2176).
pub const IDEMPOTENCY_KEY_ARG: &str = "IDEMPOTENCY_KEY";

/// What a RESP command will put in the audit log once its reply is known.
pub(crate) struct AuditEntry {
    command: String,
    tenant: Option<String>,
    query_hash: Option<String>,
}

/// Command handler for processing GRAPH.* commands
pub struct CommandHandler {
    query_engine: QueryEngine,
    /// Optional persistence manager - when Some, writes are persisted to disk
    persistence: Option<Arc<PersistenceManager>>,
    /// Shared tenant registry — HA-09 unifies HTTP + RESP views
    tenant_manager: Arc<TenantManager>,
    /// The log `--audit-log` opened, shared with the HTTP server (#2081). Set
    /// once, before the first connection.
    audit: OnceLock<Arc<crate::http::server::AuditLog>>,
    /// What this server serves read-only, once set (`--serve-snapshot`,
    /// #1679). A `OnceLock`, like `audit`, so it is set through the shared
    /// handler after construction.
    read_only: OnceLock<String>,
}

impl CommandHandler {
    /// Create a new command handler
    /// Pass Some(persistence) to enable persistence, or None for in-memory only.
    /// When persistence is Some, its TenantManager is reused; otherwise a fresh
    /// one is created. For tests/integrations that need to share a registry
    /// across HTTP+RESP, use `new_with_tenants` instead.
    pub fn new(persistence: Option<Arc<PersistenceManager>>) -> Self {
        let tenant_manager = persistence
            .as_ref()
            .map(|p| p.tenants_arc())
            .unwrap_or_else(|| Arc::new(TenantManager::new()));
        Self {
            query_engine: QueryEngine::new(),
            persistence,
            tenant_manager,
            audit: OnceLock::new(),
            read_only: OnceLock::new(),
        }
    }

    /// Create a command handler that shares a pre-existing `TenantManager`.
    /// Both the RESP path and the HTTP tenant routes must see the same `Arc`
    /// to satisfy HA-09 (cross-registry visibility).
    pub fn new_with_tenants(
        persistence: Option<Arc<PersistenceManager>>,
        tenant_manager: Arc<TenantManager>,
    ) -> Self {
        Self {
            query_engine: QueryEngine::new(),
            persistence,
            tenant_manager,
            audit: OnceLock::new(),
            read_only: OnceLock::new(),
        }
    }

    /// Record this server's writes in `log`.
    pub fn set_audit_log(&self, log: Arc<crate::http::server::AuditLog>) {
        let _ = self.audit.set(log);
    }

    /// The audit entry `value` calls for, or `None` if it changes nothing.
    ///
    /// Asked before the command runs, so a refused write is recorded too: it is
    /// the entry the log exists for. A statement that does not parse counts as a
    /// write, for the reason HTTP records by method: a log that occasionally
    /// over-records is worth more than one that occasionally misses a write.
    pub(crate) fn audit_entry_for(&self, value: &RespValue) -> Option<AuditEntry> {
        self.audit.get()?;
        let args = value.as_array().ok()?;
        let (command, tenant, query_hash) = self.state_change(args)?;
        Some(AuditEntry { command, tenant, query_hash })
    }

    /// Serve read-only (#1679): every command that would change the graph or
    /// the server's state is refused, naming `what`.
    pub fn set_read_only(&self, what: impl Into<String>) {
        let _ = self.read_only.set(what.into());
    }

    /// The refusal for `value` on a read-only server, or `None` to run it.
    ///
    /// Refused: what the audit log records as a change (`state_change`: a
    /// write statement by either query command, `GRAPH.DELETE`, `GRAPH.SLOWLOG
    /// RESET`, subgraph definitions, commit and rollback), and `GRAPH.BEGIN`,
    /// whose transaction exists to write. One classification for both, so the
    /// audit log and read-only serving cannot disagree on what a write is.
    pub(crate) fn read_only_refusal(&self, value: &RespValue) -> Option<RespValue> {
        let what = self.read_only.get()?;
        let args = value.as_array().ok()?;
        let command = args.first()?.as_string().ok()??.to_uppercase();
        if command == "GRAPH.BEGIN" || self.state_change(args).is_some() {
            return Some(RespValue::Error(format!(
                "ERR this server serves {what} read-only (--serve-snapshot): {command} would change it, \
                 so it was not run"
            )));
        }
        None
    }

    /// `(command, tenant, query hash)` for a command that changes the graph
    /// or the server's state, or `None` for one that only reads.
    fn state_change(&self, args: &[RespValue]) -> Option<(String, Option<String>, Option<String>)> {
        let command = args.first()?.as_string().ok()??.to_uppercase();
        let named_graph = || args.get(1).and_then(|v| v.as_string().ok().flatten());
        let (tenant, query_hash) = match command.as_str() {
            "GRAPH.QUERY" | "GRAPH.RO_QUERY" => {
                let query = args.get(2)?.as_string().ok()??;
                if matches!(self.query_engine.statement_is_write(&query), Ok(false)) {
                    return None;
                }
                (named_graph(), Some(Self::query_hash(&query)))
            }
            "GRAPH.DELETE" => (named_graph(), None),
            // Emptying the slow-query log changes server state, as HTTP's
            // `DELETE /api/slowlog` does, and is recorded like it (#2079).
            // `RESET` as our subcommand, or after a graph name in FalkorDB's form.
            "GRAPH.SLOWLOG"
                if args.iter().skip(1).take(2).any(|v| {
                    v.as_string().ok().flatten().is_some_and(|s| s.eq_ignore_ascii_case("RESET"))
                }) =>
            {
                (None, None)
            }
            // These name no graph: the transaction is on the only one served.
            "GRAPH.COMMIT" | "GRAPH.ROLLBACK" => (Some("default".to_string()), None),
            // A subgraph definition is part of the tenant graph's catalog (#337).
            "GRAPH.SUBGRAPH.CREATE" | "GRAPH.SUBGRAPH.DROP" => (Some("default".to_string()), None),
            "GRAPH.SIGNAL.ADD" => (named_graph(), None),
            _ => return None,
        };
        Some((command, tenant, query_hash))
    }

    /// Write `entry`, now that the reply says how the command ended.
    pub(crate) fn audit(&self, entry: &AuditEntry, subject: &str, ok: bool) {
        if let Some(log) = self.audit.get() {
            log.record_resp(
                subject,
                &entry.command,
                entry.tenant.as_deref(),
                entry.query_hash.as_deref(),
                ok,
            );
        }
    }

    fn query_hash(query: &str) -> String {
        crate::http::server::query_hash(query)
    }

    /// Access the shared tenant registry (for HTTP wiring in main).
    pub fn tenant_manager(&self) -> Arc<TenantManager> {
        Arc::clone(&self.tenant_manager)
    }

    /// Handle a RESP command
    pub async fn handle_command(
        &self,
        value: &RespValue,
        store: &Arc<RwLock<GraphStore>>,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        // Parse command from RESP array
        let args = match value.as_array() {
            Ok(arr) => arr,
            Err(e) => {
                return RespValue::Error(format!("ERR {}", e));
            }
        };

        if args.is_empty() {
            return RespValue::Error("ERR empty command".to_string());
        }

        // Extract command name
        let cmd_name = match args[0].as_string() {
            Ok(Some(s)) => s.to_uppercase(),
            Ok(None) => {
                return RespValue::Error("ERR null command".to_string());
            }
            Err(e) => {
                return RespValue::Error(format!("ERR {}", e));
            }
        };

        debug!("Received command: {}", cmd_name);

        // Route to appropriate handler
        match cmd_name.as_str() {
            "GRAPH.QUERY" => self.handle_graph_query(args, store, auth).await,
            "GRAPH.RO_QUERY" => self.handle_graph_ro_query(args, store, auth).await,
            "GRAPH.SQL" => self.handle_graph_sql(args, store, auth).await,
            "GRAPH.NLQ" => self.handle_graph_nlq(args, store, auth).await,
            "GRAPH.DELETE" => self.handle_graph_delete(args, store, auth).await,
            "GRAPH.LIST" => self.handle_graph_list(args, store, auth).await,
            "GRAPH.SLOWLOG" => self.handle_graph_slowlog(args, auth),
            "GRAPH.SUBGRAPH.CREATE" => self.handle_subgraph_create(args, store, auth).await,
            "GRAPH.SUBGRAPH.DROP" => self.handle_subgraph_drop(args, store, auth).await,
            "GRAPH.SUBGRAPH.LIST" => self.handle_subgraph_list(args, store, auth).await,
            "GRAPH.SUBGRAPH.INFO" => self.handle_subgraph_info(args, store, auth).await,
            "GRAPH.SIGNAL.ADD" => self.handle_signal_add(args, store, auth).await,
            "PING" => self.handle_ping(args),
            "ECHO" => self.handle_echo(args),
            "INFO" => self.handle_info(store).await,
            _ => RespValue::Error(format!("ERR unknown command '{}'", cmd_name)),
        }
    }

    /// GRAPH.BEGIN, on a connection that already holds the writer's lock
    /// (#1200 step 6b). Replies with the version the transaction writes at.
    pub fn begin_transaction_on(&self, store: &mut GraphStore) -> RespValue {
        match store.begin_session_transaction() {
            Ok(version) => {
                if let Some(pm) = &self.persistence {
                    store.enable_write_log();
                    // Set once for the whole transaction: the quota counter does
                    // not move until COMMIT, so the store's own tally is what
                    // bounds the transaction's creates (#1483).
                    store.set_write_admission(pm.write_admission("default"));
                }
                RespValue::Integer(version as i64)
            }
            Err(e) => RespValue::Error(format!("ERR {e}")),
        }
    }

    /// GRAPH.COMMIT: persist the transaction's writes, all at once, then keep
    /// them. If they cannot be persisted the transaction is rolled back and the
    /// reply is an error (#1274).
    pub fn commit_transaction_on(&self, store: &mut GraphStore) -> RespValue {
        self.commit_keyed_on(store, None)
    }

    /// `GRAPH.COMMIT [IDEMPOTENCY_KEY key]` (#2176).
    ///
    /// For a client that lost the COMMIT reply with its connection and runs
    /// the transaction again from GRAPH.BEGIN. When a COMMIT under the key has
    /// already succeeded, this transaction is rolled back and the first reply
    /// returned. `Err` is a refusal that leaves the transaction open — a
    /// malformed key, or one used for a different request — so the caller
    /// keeps the lock and the client can commit without the key.
    pub fn commit_transaction_with_args_on(
        &self,
        args: &[RespValue],
        store: &mut GraphStore,
    ) -> Result<RespValue, RespValue> {
        let key = match Self::split_idempotency_key(args.get(1..).unwrap_or(&[])) {
            Ok((key, rest)) if rest.is_empty() => key,
            Ok(_) => {
                return Err(RespValue::Error(format!(
                    "ERR GRAPH.COMMIT takes no arguments but {IDEMPOTENCY_KEY_ARG} key; \
                     the transaction is still open"
                )))
            }
            Err(e) => {
                return Err(RespValue::Error(format!(
                    "ERR {e}; the transaction is still open"
                )))
            }
        };
        if let Some(key) = &key {
            let seen = store.idempotency().lookup(
                "default",
                key,
                &Self::resp_commit_fingerprint(),
                crate::idempotency::now_ms(),
                crate::idempotency::ttl(),
            );
            let replay = matches!(seen, crate::idempotency::Lookup::Replay(_));
            if let Some(reply) = Self::answer_seen(seen) {
                if !replay {
                    // A conflict: refused, and the transaction is left open.
                    return Err(reply);
                }
                let _ = self.rollback_transaction_on(store);
                return Ok(reply);
            }
        }
        Ok(self.commit_keyed_on(store, key.as_deref()))
    }

    /// COMMIT, recording `key` in the same write as the rows when there is one.
    /// Remembered in memory only once on disk, so a failed commit is never
    /// replayed as a committed one.
    fn commit_keyed_on(&self, store: &mut GraphStore, key: Option<&str>) -> RespValue {
        let Some(version) = store.session_transaction_version() else {
            return RespValue::Error("ERR no transaction is open".to_string());
        };
        let reply = RespValue::Integer(version as i64);
        let record = key.map(|k| {
            (
                k,
                Self::reply_record(Self::resp_commit_fingerprint(), &reply, version),
            )
        });
        let outcome = match &self.persistence {
            Some(pm) => {
                let keys = crate::idempotency::PendingWrites {
                    puts: record
                        .iter()
                        .map(|(k, r)| ("default".to_string(), k.to_string(), r.clone()))
                        .collect(),
                    deletes: Vec::new(),
                };
                pm.commit_session_transaction_keyed("default", store, &keys)
            }
            None => store.commit_session_transaction().map_err(|e| e.to_string()),
        };
        if let Err(e) = outcome {
            return RespValue::Error(format!("ERR {e}"));
        }
        if let Some((k, r)) = record {
            let log = store.idempotency_mut();
            log.record("default", k, r, crate::idempotency::ttl());
            // Already written with the commit above.
            let _ = log.take_pending();
        }
        reply
    }

    /// GRAPH.ROLLBACK: undo the transaction. What it logged for persistence
    /// is dropped, since none of it reached disk.
    pub fn rollback_transaction_on(&self, store: &mut GraphStore) -> RespValue {
        let outcome = store.rollback_session_transaction();
        let _ = store.take_write_log();
        match outcome {
            Ok(()) => RespValue::SimpleString("OK".to_string()),
            Err(e) => RespValue::Error(format!("ERR {e}")),
        }
    }

    /// GRAPH.QUERY or GRAPH.RO_QUERY inside an open transaction, against the
    /// lock the connection holds. Nothing is persisted until COMMIT.
    pub fn query_in_transaction(
        &self,
        args: &[RespValue],
        store: &mut GraphStore,
        read_only: bool,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        if args.len() < 3 {
            return RespValue::Error("ERR wrong number of arguments for a query".to_string());
        }
        let graph_name = match args[1].as_string() {
            Ok(Some(s)) => s,
            Ok(None) => return RespValue::Error("ERR null graph name".to_string()),
            Err(e) => return RespValue::Error(format!("ERR {}", e)),
        };
        let query_str = match args[2].as_string() {
            Ok(Some(s)) => s,
            Ok(None) => return RespValue::Error("ERR null query".to_string()),
            Err(e) => return RespValue::Error(format!("ERR {}", e)),
        };
        if let Some(refusal) = Self::refuse_by_grant(auth, &graph_name, &query_str) {
            return refusal;
        }
        match Self::split_idempotency_key(&args[3..]) {
            Ok((None, _)) => {}
            Ok((Some(_), _)) => {
                return RespValue::Error(format!(
                    "ERR {IDEMPOTENCY_KEY_ARG} is not supported on a statement inside a \
                     transaction; the statement was not run. Send it on GRAPH.COMMIT."
                ))
            }
            Err(e) => return RespValue::Error(format!("ERR {e}")),
        }
        let params = match Self::params_from_args(&query_str, &args[3..]) {
            Ok(p) => p,
            Err(e) => return RespValue::Error(format!("ERR {e}")),
        };
        if graph_name != "default" {
            // A read of a named subgraph sees the transaction's own writes (#337).
            if let Some(scope) = store.subgraph(&graph_name) {
                return self.run_in_subgraph(&scope, &query_str, &params, store, auth);
            }
            return RespValue::Error(format!(
                "ERR this build serves a single graph ('default'); graph '{}' does not exist, \
                 and no named subgraph has that name",
                graph_name
            ));
        }
        // Tenant binding and the statement's role (#1328).
        if let Some(user) = auth {
            if let Err(e) = user.authorize_statement(&graph_name, self.query_engine.statement_is_write(&query_str)) {
                return RespValue::Error(format!("ERR {e}"));
            }
        }

        let is_write = self.query_engine.statement_is_write(&query_str).unwrap_or(false);
        let time_limit = self.tenant_manager.query_time_limit(&graph_name);
        if read_only && is_write {
            return RespValue::Error("ERR GRAPH.RO_QUERY was given a write; use GRAPH.QUERY".to_string());
        }
        // The caller's GraphRAG retrieval rules, for this statement (#2233).
        let result = crate::query::executor::rag_policy::with(crate::auth::rag_policy_of(auth), || {
            if is_write {
                self.query_engine
                    .execute_mut_with_params_within(&query_str, store, &graph_name, &params, time_limit)
            } else {
                self.query_engine
                    .execute_with_params_within(&query_str, store, &params, time_limit)
            }
        });
        match result {
            Ok(batch) => self.format_query_result(batch),
            Err(e) => RespValue::Error(format!("ERR {}", e)),
        }
    }

    /// Take the idempotency key out of the trailing `name value` pairs (#2176).
    ///
    /// `GRAPH.QUERY default "CREATE ..." IDEMPOTENCY_KEY order-17` is the RESP
    /// form of the HTTP `Idempotency-Key` header: the pair is reserved, in any
    /// case, and is not a query parameter. A malformed key, or two, is refused
    /// rather than ignored: ignoring it is what made a retried write a
    /// duplicate. An odd trailing argument is left for `params_from_args` to
    /// refuse with its own message.
    pub fn split_idempotency_key(
        rest: &[RespValue],
    ) -> Result<(Option<String>, Vec<RespValue>), String> {
        let mut key = None;
        let mut others = Vec::with_capacity(rest.len());
        let (pairs, remainder) = rest.as_chunks::<2>();
        for pair in pairs {
            let is_key = matches!(pair[0].as_string(), Ok(Some(ref n)) if n.eq_ignore_ascii_case(IDEMPOTENCY_KEY_ARG));
            if !is_key {
                others.extend_from_slice(pair);
                continue;
            }
            if key.is_some() {
                return Err(format!("more than one {IDEMPOTENCY_KEY_ARG}"));
            }
            let value = match pair[1].as_string() {
                Ok(Some(v)) => v,
                Ok(None) => return Err(format!("null {IDEMPOTENCY_KEY_ARG}")),
                Err(e) => return Err(e.to_string()),
            };
            crate::idempotency::validate_key(&value)?;
            key = Some(value);
        }
        others.extend_from_slice(remainder);
        Ok((key, others))
    }

    /// What a keyed `GRAPH.QUERY` is, for its fingerprint: the parameters as
    /// sent, before typing, so the same text sent again is the same request.
    /// `resp` as the dialect keeps it apart from an HTTP request, whose reply
    /// is JSON and could not be replayed here.
    fn resp_fingerprint(query: &str, graph: &str, params: &[RespValue]) -> String {
        let params = params
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| {
                let text = |v: &RespValue| v.as_string().ok().flatten();
                let value =
                    text(&pair[1]).map_or(serde_json::Value::Null, serde_json::Value::String);
                (text(&pair[0]).unwrap_or_default(), value)
            })
            .collect();
        crate::idempotency::fingerprint(query, graph, Some("resp"), &params)
    }

    /// A `GRAPH.COMMIT` under a key, for its fingerprint. Never the same request
    /// as a query, nor as an HTTP COMMIT, whose reply is JSON.
    fn resp_commit_fingerprint() -> String {
        crate::idempotency::fingerprint("COMMIT", "default", Some("resp-tx"), &Default::default())
    }

    /// The reply to a key already used: the first reply again, or a refusal
    /// if the key was used for a different request. `None` for a miss.
    fn answer_seen(seen: crate::idempotency::Lookup) -> Option<RespValue> {
        use crate::idempotency::Lookup;
        match seen {
            Lookup::Miss => None,
            Lookup::Replay(record) => {
                let mut buf = bytes::BytesMut::from(&record.body[..]);
                Some(match RespValue::decode(&mut buf) {
                    Ok(Some(reply)) => reply,
                    _ => RespValue::Error(
                        "ERR the reply recorded for this IDEMPOTENCY_KEY could not be read; \
                         the write committed and was not run again"
                            .to_string(),
                    ),
                })
            }
            Lookup::Conflict => Some(RespValue::Error(format!(
                "ERR {}: this IDEMPOTENCY_KEY was already used for a different request; \
                 it was not run. Use a new key for each distinct write.",
                crate::query::error_code::IDEMPOTENCY_KEY_REUSED
            ))),
        }
    }

    /// The record of a reply, to replay it to a retry.
    fn reply_record(
        fingerprint: String,
        reply: &RespValue,
        version: u64,
    ) -> crate::idempotency::Record {
        let mut body = Vec::new();
        let _ = reply.encode(&mut body);
        crate::idempotency::Record {
            fingerprint,
            status: 200,
            body,
            version,
            created_ms: crate::idempotency::now_ms(),
        }
    }

    /// Parameter values from the trailing `key value ...` arguments of a
    /// `GRAPH.QUERY` (#1463).
    ///
    /// Redis-style commands carry optional arguments as pairs, so the command
    /// is `GRAPH.QUERY default "MATCH (n) WHERE n.name = $name RETURN n" name alice`.
    /// The values are **bound**: nothing here builds query text from one, so a
    /// value of `1 RETURN 1` is a string and not a second clause. Typing rules
    /// are in [`crate::query::bind::property_from_resp_text`].
    ///
    /// Two refusals: a dangling key with no value, which is a caller off by
    /// one and would otherwise bind nothing silently, and a key the query
    /// never mentions, which is a typo.
    fn params_from_args(query: &str, rest: &[RespValue]) -> Result<crate::query::BoundParams, String> {
        if rest.len() % 2 != 0 {
            return Err(format!(
                "parameters are key/value pairs; got {} trailing argument{} after the query",
                rest.len(),
                if rest.len() == 1 { "" } else { "s" }
            ));
        }
        let mut params = crate::query::BoundParams::new();
        for pair in rest.chunks(2) {
            let name = match pair[0].as_string() {
                Ok(Some(s)) => s,
                Ok(None) => return Err("null parameter name".to_string()),
                Err(e) => return Err(e.to_string()),
            };
            // A null value is `null`, not an absent parameter: RESP can send
            // one, and dropping it would turn it into `Unresolved parameter`.
            let value = match pair[1].as_string() {
                Ok(Some(s)) => crate::query::bind::property_from_resp_text(&s),
                Ok(None) => crate::graph::PropertyValue::Null,
                Err(e) => return Err(e.to_string()),
            };
            params.insert(name, value);
        }
        crate::query::bind::reject_unused(query, &params)?;
        Ok(params)
    }

    /// Handle GRAPH.QUERY command
    /// Format: GRAPH.QUERY graph_name "MATCH (n) RETURN n" [param value ...]
    async fn handle_graph_query(
        &self,
        args: &[RespValue],
        store: &Arc<RwLock<GraphStore>>,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        if args.len() < 3 {
            return RespValue::Error("ERR wrong number of arguments for 'GRAPH.QUERY' command".to_string());
        }

        // Extract graph name. This build serves a single graph: the name used to be
        // accepted and ignored, so two datasets written under different names landed in the
        // same store and silently merged (#366). Refuse the name instead -- a loud error on
        // the first query beats corrupting a loaded dataset.
        let graph_name = match args[1].as_string() {
            Ok(Some(s)) => s,
            Ok(None) => return RespValue::Error("ERR null graph name".to_string()),
            Err(e) => return RespValue::Error(format!("ERR {}", e)),
        };
        // A capability grant's caveats (#2216), before the subgraph branch so
        // both paths are covered by one check, and once per statement because
        // checking charges the grant's budgets. GRAPH.RO_QUERY arrives here too.
        if let Some(Ok(Some(query))) = args.get(2).map(|a| a.as_string()) {
            if let Some(refusal) = Self::refuse_by_grant(auth, &graph_name, &query) {
                return refusal;
            }
        }
        if graph_name != "default" {
            // A named subgraph of the tenant graph is addressed the same way (#337).
            if let Some(reply) = self.query_named_subgraph(&graph_name, args, store, auth).await {
                return reply;
            }
            return RespValue::Error(format!(
                "ERR this build serves a single graph ('default'); graph '{}' does not exist, \
                 and no named subgraph has that name (GRAPH.SUBGRAPH.LIST). \
                 The name was previously ignored and the query ran against 'default', \
                 merging datasets. Use 'default', or run a separate instance per dataset.",
                graph_name
            ));
        }

        // Extract query string
        let query_str = match args[2].as_string() {
            Ok(Some(s)) => s,
            Ok(None) => return RespValue::Error("ERR null query".to_string()),
            Err(e) => return RespValue::Error(format!("ERR {}", e)),
        };

        let (idem_key, param_args) = match Self::split_idempotency_key(&args[3..]) {
            Ok(split) => split,
            Err(e) => return RespValue::Error(format!("ERR {e}")),
        };
        let params = match Self::params_from_args(&query_str, &param_args) {
            Ok(p) => p,
            Err(e) => return RespValue::Error(format!("ERR {e}")),
        };

        debug!("Executing query: {}", query_str);

        // Asked of the parser, not of the query text. This used to be a list of
        // keywords that had no `REMOVE` in it, while the HTTP server kept a
        // different list with different holes (#1111).
        let is_write_query = self
            .query_engine
            .statement_is_write(&query_str)
            .unwrap_or(false);

        let time_limit = self.tenant_manager.query_time_limit(&graph_name);

        // A key on a read is accepted and has nothing to do, as over HTTP.
        let idem = idem_key.filter(|_| is_write_query).map(|key| {
            (
                key,
                Self::resp_fingerprint(&query_str, &graph_name, &param_args),
            )
        });

        // Execute query with appropriate method
        let result = if is_write_query {
            // The caller's role and tenant are checked before anything is
            // answered, a replayed reply included: a replay must not hand a
            // write's reply to a credential that may not run the write (#2176).
            if let Some(user) = auth {
                if let Err(e) = user.authorize_statement(
                    &graph_name,
                    self.query_engine.statement_is_write(&query_str),
                ) {
                    return RespValue::Error(format!("ERR {e}"));
                }
            }
            // A retry of a keyed write that committed is answered under the
            // read lock: without queueing behind writers, and without being
            // refused when writes are (#2176).
            if let Some((key, fp)) = &idem {
                let seen = crate::store_lock::read(store).await.idempotency().lookup(
                    &graph_name,
                    key,
                    fp,
                    crate::idempotency::now_ms(),
                    crate::idempotency::ttl(),
                );
                if let Some(reply) = Self::answer_seen(seen) {
                    return reply;
                }
            }
            // Once one write has not reached disk, the store is ahead of the
            // disk and every later write widens the gap: a restart replays a
            // prefix that does not include the first failure and may not
            // include anything after it. Refusing is the only lever: the
            // statement that failed to persist had succeeded, and a success
            // is not rolled back (#1274).
            if crate::persistence::health::is_degraded() {
                return RespValue::Error(format!(
                    "ERR {}",
                    crate::persistence::health::refusal()
                ));
            }
        // Stages of the command's trace (#2077), as on HTTP.
        let mut store_guard = {
            use tracing::Instrument;
            crate::store_lock::write(store).instrument(tracing::debug_span!("samyama.lock.acquire", mode = "write")).await
        };

            // Looked up again under the write lock, in the same critical
            // section as the write: two requests with one key cannot both run.
            if let Some((key, fp)) = &idem {
                let seen = store_guard.idempotency().lookup(
                    &graph_name,
                    key,
                    fp,
                    crate::idempotency::now_ms(),
                    crate::idempotency::ttl(),
                );
                if let Some(reply) = Self::answer_seen(seen) {
                    return reply;
                }
            }

            // Record what the statement changes, so persistence does not depend on
            // what it returns (#1094).
            if let Some(ref persist_mgr) = self.persistence {
                store_guard.enable_write_log();
                // The quota, resolved before the statement runs, so a breach is
                // a rejected statement rather than rows in memory that are not
                // on disk (#1483).
                store_guard.set_write_admission(persist_mgr.write_admission(&graph_name));
            }

            // Set current tenant for indexing events
            // In a more complex architecture, the store_guard would be isolated
            let res =
                crate::query::executor::rag_policy::with(crate::auth::rag_policy_of(auth), || {
                    self.query_engine.execute_mut_with_params_within(
                        &query_str,
                        &mut *store_guard,
                        &graph_name,
                        &params,
                        time_limit,
                    )
                })
                .map(|batch| self.format_query_result(batch));

            // Only a write that succeeded is recorded: a failed statement is
            // undone, so running it again on a retry is right.
            if let (Some((key, fp)), Ok(reply)) = (&idem, &res) {
                let version = store_guard.current_version;
                let record = Self::reply_record(fp.clone(), reply, version);
                store_guard.idempotency_mut().record(
                    &graph_name,
                    key,
                    record,
                    crate::idempotency::ttl(),
                );
            }
            // Taken without persistence too, so they do not pile up in a queue
            // nothing drains.
            let keys = store_guard.idempotency_mut().take_pending();

            // Persist on the outcome of the *store*, not of the statement. A
            // statement that fails is now undone along with what it journalled
            // (#1593), so the log holds nothing of it; skipping the log on error
            // was the REL-06 violation when it did not (#1106), and reading the
            // store keeps this right whichever way a statement ends.
            let persist_failed = if let Some(ref persist_mgr) = self.persistence {
                let mutations = store_guard.take_write_log();
                let _persist =
                    tracing::debug_span!("samyama.storage.persist", mutations = mutations.len() as i64, entities = tracing::field::Empty).entered();
                match persist_mgr.apply_mutations_keyed(
                    &graph_name,
                    &store_guard,
                    &mutations,
                    &keys,
                ) {
                    Ok(n) => {
                        _persist.record("entities", n as i64);
                        debug!("Persisted {} entities from {} mutations", n, mutations.len());
                        None
                    }
                    Err(e) => {
                        // Was a `warn!` and a success reply. The client was
                        // told the write landed, the store kept it and the
                        // disk did not, so a restart silently threw it away
                        // (#1274). The statement succeeded and is not undone,
                        // so the rows stay in memory; what changes is that the
                        // client is told, and that nothing further is accepted.
                        warn!("Failed to persist write: {}", e);
                        crate::persistence::health::mark_degraded(e.to_string());
                        store_guard.idempotency_mut().forget(&keys);
                        Some(e.to_string())
                    }
                }
            } else {
                None
            };

            drop(store_guard);
            match persist_failed {
                None => res,
                Some(e) => Err(Box::<dyn std::error::Error>::from(format!(
                    "the write was applied in memory and did not reach disk ({e}); \
                     it will be lost on restart, and further writes are refused"
                ))),
            }
        } else {
            let store_guard = {
                use tracing::Instrument;
                crate::store_lock::read(store).instrument(tracing::debug_span!("samyama.lock.acquire", mode = "read")).await
            };
            let res =
                crate::query::executor::rag_policy::with(crate::auth::rag_policy_of(auth), || {
                    self.query_engine.execute_with_params_within(
                        &query_str,
                        &*store_guard,
                        &params,
                        time_limit,
                    )
                })
                .map(|batch| self.format_query_result(batch));
            drop(store_guard);
            res
        };

        match result {
            Ok(reply) => reply,
            Err(e) => {
                error!("Query error: {}", e);
                RespValue::Error(format!("ERR {}", e))
            }
        }
    }

    /// GRAPH.SLOWLOG GET [count] | LEN | RESET: the slow-query log over RESP
    /// (#2079), as `GET`/`DELETE /api/slowlog` serve it over HTTP.
    ///
    /// The shape follows Redis's `SLOWLOG`: GET returns the newest entries
    /// first, each a flat field/value array so a RESP2 client reads it without
    /// a map type; LEN an integer; RESET the number of entries cleared, as the
    /// HTTP route reports it. Admin only when credentials are configured, as on
    /// HTTP: entries hold query text from every tenant, literals included.
    ///
    /// FalkorDB's form, `GRAPH.SLOWLOG <graph>` and `GRAPH.SLOWLOG <graph>
    /// RESET`, is answered too, in FalkorDB's reply shape, so a client moving
    /// over keeps working. As everywhere else, the graph must be `default`;
    /// `GET`, `LEN` and `RESET` are read as subcommands, never as a graph.
    fn handle_graph_slowlog(&self, args: &[RespValue], auth: Option<&crate::auth::Credential>) -> RespValue {
        use crate::query::slowlog;
        if let Some(user) = auth {
            if let Err(e) = user.authorize_role(crate::auth::Role::Admin) {
                return RespValue::Error(format!("ERR {e}"));
            }
        }
        let arg = |i: usize| args.get(i).and_then(|v| v.as_string().ok().flatten());
        let usage = || {
            RespValue::Error(
                "ERR usage: GRAPH.SLOWLOG GET [count] | GRAPH.SLOWLOG LEN | GRAPH.SLOWLOG RESET"
                    .to_string(),
            )
        };
        let int = |n: u64| RespValue::Integer(i64::try_from(n).unwrap_or(i64::MAX));
        let text = |s: &str| RespValue::BulkString(Some(s.as_bytes().to_vec()));
        match (arg(1).map(|s| s.to_ascii_uppercase()).as_deref(), args.len()) {
            (Some("GET"), 2 | 3) => {
                let limit = match arg(2) {
                    None => slowlog::max_len(),
                    Some(n) => match n.parse::<usize>() {
                        Ok(n) => n.min(slowlog::max_len()),
                        Err(_) => return RespValue::Error(format!("ERR count must be a non-negative integer, got '{n}'")),
                    },
                };
                RespValue::Array(
                    slowlog::recent(limit)
                        .into_iter()
                        .map(|e| {
                            RespValue::Array(vec![
                                text("id"), int(e.id),
                                text("timestamp_ms"), int(e.timestamp_ms),
                                text("elapsed_ms"), int(e.elapsed_ms),
                                text("threshold_ms"), int(e.threshold_ms),
                                text("rows"), int(e.rows as u64),
                                text("failed"), int(e.failed as u64),
                                text("query"), text(&e.query),
                            ])
                        })
                        .collect(),
                )
            }
            (Some("LEN"), 2) => int(slowlog::len() as u64),
            (Some("RESET"), 2) => int(slowlog::reset() as u64),
            (Some("GET" | "LEN" | "RESET"), _) | (None, _) => usage(),
            (Some(_), 2 | 3) if arg(1).as_deref() != Some("default") => RespValue::Error(format!(
                "ERR this build serves a single graph ('default'); graph '{}' does not exist",
                arg(1).unwrap_or_default()
            )),
            // FalkorDB: each entry is [timestamp (s), command, query, duration (ms)].
            (Some(_), 2) => RespValue::Array(
                slowlog::recent(slowlog::max_len())
                    .into_iter()
                    .map(|e| {
                        RespValue::Array(vec![
                            text(&(e.timestamp_ms / 1000).to_string()),
                            text("GRAPH.QUERY"),
                            text(&e.query),
                            text(&e.elapsed_ms.to_string()),
                        ])
                    })
                    .collect(),
            ),
            (Some(_), 3) if arg(2).is_some_and(|s| s.eq_ignore_ascii_case("RESET")) => {
                slowlog::reset();
                RespValue::SimpleString("OK".to_string())
            }
            _ => usage(),
        }
    }

    /// A GRAPH.QUERY or GRAPH.RO_QUERY whose graph name is a named subgraph
    /// of the tenant graph (#337). `None` if there is no subgraph by that name.
    ///
    /// The query runs as written, under a planner that confines every operator
    /// to the view. A write is refused: a view has no clear meaning for one.
    async fn query_named_subgraph(
        &self,
        name: &str,
        args: &[RespValue],
        store: &Arc<RwLock<GraphStore>>,
        auth: Option<&crate::auth::Credential>,
    ) -> Option<RespValue> {
        let guard = {
            use tracing::Instrument;
            crate::store_lock::read(store).instrument(tracing::debug_span!("samyama.lock.acquire", mode = "read")).await
        };
        let scope = guard.subgraph(name)?;
        let query_str = match args[2].as_string() {
            Ok(Some(s)) => s,
            Ok(None) => return Some(RespValue::Error("ERR null query".to_string())),
            Err(e) => return Some(RespValue::Error(format!("ERR {}", e))),
        };
        let params = match Self::params_from_args(&query_str, &args[3..]) {
            Ok(p) => p,
            Err(e) => return Some(RespValue::Error(format!("ERR {e}"))),
        };
        Some(self.run_in_subgraph(&scope, &query_str, &params, &guard, auth))
    }

    /// The refusal for `query` on `graph` if `auth` is a capability grant whose
    /// caveats do not allow it (#2216); `None` otherwise.
    fn refuse_by_grant(
        auth: Option<&crate::auth::Credential>,
        graph: &str,
        query: &str,
    ) -> Option<RespValue> {
        auth?
            .authorize_grant_query(graph, query)
            .err()
            .map(|e| RespValue::Error(format!("ERR {e}")))
    }

    /// Run a read in `scope` against `store`. Shared by the plain and the
    /// transaction paths.
    fn run_in_subgraph(
        &self,
        scope: &crate::query::executor::operator::SubgraphScopeRef,
        query_str: &str,
        params: &crate::query::BoundParams,
        store: &GraphStore,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        // The view is part of the tenant graph, so the tenant's binding and
        // roles apply as to any query of it.
        if let Some(user) = auth {
            if let Err(e) = user.authorize_statement("default", self.query_engine.statement_is_write(query_str)) {
                return RespValue::Error(format!("ERR {e}"));
            }
        }
        if self.query_engine.statement_is_write(query_str).unwrap_or(false) {
            return RespValue::Error(format!("ERR {}", crate::graph::subgraph::WRITE_REFUSED));
        }
        let time_limit = self.tenant_manager.query_time_limit("default");
        match self.query_engine.execute_in_subgraph(query_str, store, params, time_limit, scope) {
            Ok(batch) => self.format_query_result(batch),
            Err(e) => RespValue::Error(format!("ERR {e}")),
        }
    }

    /// GRAPH.SUBGRAPH.CREATE name LABELS a,b [EDGETYPES x,y] [WHERE Label predicate]...
    ///
    /// Defines a named subgraph of the tenant graph (#337). A `WHERE` names the
    /// label it restricts; when the subgraph has one label the label may be
    /// left out. The definition is written to the index catalog before the
    /// reply, so it survives a restart.
    async fn handle_subgraph_create(
        &self,
        args: &[RespValue],
        store: &Arc<RwLock<GraphStore>>,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        if let Some(user) = auth {
            if let Err(e) = user.authorize_statement("default", Ok::<bool, ()>(true)) {
                return RespValue::Error(format!("ERR {e}"));
            }
        }
        let words: Vec<String> = match args[1..]
            .iter()
            .map(|a| a.as_string().map_err(|e| e.to_string()).and_then(|s| s.ok_or_else(|| "null argument".to_string())))
            .collect::<Result<_, _>>()
        {
            Ok(w) => w,
            Err(e) => return RespValue::Error(format!("ERR {e}")),
        };
        let definition = match Self::parse_subgraph_definition(&words) {
            Ok(d) => d,
            Err(e) => return RespValue::Error(format!("ERR {e}")),
        };
        // persistence: the catalog is written below, before the reply, and the
        // definition taken back out if that write fails.
        let mut guard = crate::store_lock::write(store).await;
        let scope = match guard.create_subgraph(definition) {
            Ok(s) => s,
            Err(e) => return RespValue::Error(format!("ERR {e}")),
        };
        if let Some(pm) = &self.persistence {
            if let Err(e) = pm.persist_index_catalog("default", &guard) {
                guard.drop_subgraph(scope.name());
                return RespValue::Error(format!("ERR the subgraph could not be saved: {e}"));
            }
        }
        RespValue::SimpleString("OK".to_string())
    }

    /// The arguments of GRAPH.SUBGRAPH.CREATE, read into a definition.
    fn parse_subgraph_definition(words: &[String]) -> Result<crate::graph::subgraph::SubgraphDefinition, String> {
        const USAGE: &str = "usage: GRAPH.SUBGRAPH.CREATE <name> LABELS <label>[,<label>...] \
                             [EDGETYPES <type>[,<type>...]] [WHERE [<label>] <predicate>]...";
        let list = |s: &str| -> Vec<String> {
            s.split(',').map(str::trim).filter(|x| !x.is_empty()).map(str::to_string).collect()
        };
        let mut it = words.iter().peekable();
        let name = it.next().ok_or(USAGE)?.clone();
        let mut labels = Vec::new();
        let mut edge_types = Vec::new();
        let mut wheres: Vec<Vec<String>> = Vec::new();
        while let Some(word) = it.next() {
            match word.to_ascii_uppercase().as_str() {
                "LABELS" => labels.extend(list(it.next().ok_or(USAGE)?)),
                "EDGETYPES" | "TYPES" => edge_types.extend(list(it.next().ok_or(USAGE)?)),
                "WHERE" => {
                    let mut parts = Vec::new();
                    while let Some(next) = it.peek() {
                        if matches!(next.to_ascii_uppercase().as_str(), "LABELS" | "EDGETYPES" | "TYPES" | "WHERE") {
                            break;
                        }
                        parts.push(it.next().cloned().unwrap_or_default());
                    }
                    if parts.is_empty() {
                        return Err(USAGE.to_string());
                    }
                    wheres.push(parts);
                }
                other => return Err(format!("unexpected '{other}'; {USAGE}")),
            }
        }
        let mut predicates = std::collections::BTreeMap::new();
        for parts in wheres {
            // `WHERE Label pred` as two or more arguments, or one argument
            // `Label: pred`, or the predicate alone when there is one label.
            let (label, text) = if parts.len() >= 2 && labels.contains(&parts[0]) {
                (parts[0].clone(), parts[1..].join(" "))
            } else if parts.len() == 1 && labels.len() == 1 {
                (labels[0].clone(), parts[0].clone())
            } else {
                return Err(format!(
                    "WHERE must name the label it restricts, one of {labels:?}: \
                     WHERE <label> \"<predicate>\""
                ));
            };
            if predicates.insert(label.clone(), text).is_some() {
                return Err(format!("label '{label}' has more than one WHERE; combine them with AND"));
            }
        }
        Ok(crate::graph::subgraph::SubgraphDefinition { name, labels, edge_types, predicates })
    }

    /// GRAPH.SUBGRAPH.DROP name. The data the view showed is untouched.
    async fn handle_subgraph_drop(
        &self,
        args: &[RespValue],
        store: &Arc<RwLock<GraphStore>>,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        if let Some(user) = auth {
            if let Err(e) = user.authorize_statement("default", Ok::<bool, ()>(true)) {
                return RespValue::Error(format!("ERR {e}"));
            }
        }
        let name = match (args.len(), args.get(1).map(|a| a.as_string())) {
            (2, Some(Ok(Some(n)))) => n,
            _ => return RespValue::Error("ERR usage: GRAPH.SUBGRAPH.DROP <name>".to_string()),
        };
        // persistence: the catalog is written below, before the reply, and the
        // definition put back if that write fails.
        let mut guard = crate::store_lock::write(store).await;
        let Some(old) = guard.drop_subgraph(&name) else {
            return RespValue::Error(format!("ERR no named subgraph '{name}'"));
        };
        if let Some(pm) = &self.persistence {
            if let Err(e) = pm.persist_index_catalog("default", &guard) {
                let _ = guard.create_subgraph(old.definition().clone());
                return RespValue::Error(format!("ERR the drop could not be saved: {e}"));
            }
        }
        RespValue::Integer(1)
    }

    /// GRAPH.SUBGRAPH.LIST: the names of the tenant graph's subgraphs.
    async fn handle_subgraph_list(
        &self,
        _args: &[RespValue],
        store: &Arc<RwLock<GraphStore>>,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        if let Some(user) = auth {
            if let Err(e) = user.authorize_statement("default", Ok::<bool, ()>(false)) {
                return RespValue::Error(format!("ERR {e}"));
            }
        }
        let guard = crate::store_lock::read(store).await;
        RespValue::Array(
            guard
                .subgraphs()
                .map(|s| RespValue::BulkString(Some(s.name().as_bytes().to_vec())))
                .collect(),
        )
    }

    /// GRAPH.SUBGRAPH.INFO name: the definition, as JSON, and the view's
    /// node and relationship counts, as a flat field/value array.
    async fn handle_subgraph_info(
        &self,
        args: &[RespValue],
        store: &Arc<RwLock<GraphStore>>,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        if let Some(user) = auth {
            if let Err(e) = user.authorize_statement("default", Ok::<bool, ()>(false)) {
                return RespValue::Error(format!("ERR {e}"));
            }
        }
        let name = match (args.len(), args.get(1).map(|a| a.as_string())) {
            (2, Some(Ok(Some(n)))) => n,
            _ => return RespValue::Error("ERR usage: GRAPH.SUBGRAPH.INFO <name>".to_string()),
        };
        let guard = crate::store_lock::read(store).await;
        let Some(scope) = guard.subgraph(&name) else {
            return RespValue::Error(format!("ERR no named subgraph '{name}'"));
        };
        let schema = guard.subgraph_schema(&scope);
        let text = |s: &str| RespValue::BulkString(Some(s.as_bytes().to_vec()));
        RespValue::Array(vec![
            text("name"),
            text(scope.name()),
            text("definition"),
            text(&serde_json::to_string(scope.definition()).unwrap_or_default()),
            text("nodes"),
            RespValue::Integer(schema.total_nodes as i64),
            text("relationships"),
            RespValue::Integer(schema.total_edges as i64),
        ])
    }

    /// Handle GRAPH.RO_QUERY (read-only query)
    async fn handle_graph_ro_query(
        &self,
        args: &[RespValue],
        store: &Arc<RwLock<GraphStore>>,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        // The command exists so a caller can send reads somewhere a write must not
        // land — a replica, a reader pool. It used to delegate straight to
        // `GRAPH.QUERY`, with a comment saying read-only was not enforced, so the
        // guarantee in the name was not one (#1111). Now that the parser decides
        // what a write is, refusing one here is a single check.
        if let Some(Ok(Some(query))) = args.get(2).map(|a| a.as_string()) {
            if self.query_engine.statement_is_write(&query).unwrap_or(false) {
                return RespValue::Error(
                    "ERR GRAPH.RO_QUERY was given a write; use GRAPH.QUERY".to_string(),
                );
            }
        }
        self.handle_graph_query(args, store, auth).await
    }

    /// Parse key/value parameter pairs for `GRAPH.SQL` without running Cypher's
    /// AST unused-parameter check (`src/sql/` validates bound `$param` names itself).
    fn sql_params_from_args(rest: &[RespValue]) -> Result<crate::query::BoundParams, String> {
        if !rest.len().is_multiple_of(2) {
            return Err(format!(
                "parameters are key/value pairs; got {} trailing argument{} after the query",
                rest.len(),
                if rest.len() == 1 { "" } else { "s" }
            ));
        }
        let mut params = crate::query::BoundParams::new();
        for pair in rest.chunks(2) {
            let name = match pair[0].as_string() {
                Ok(Some(s)) => s,
                Ok(None) => return Err("null parameter name".to_string()),
                Err(e) => return Err(e.to_string()),
            };
            let value = match pair[1].as_string() {
                Ok(Some(s)) => crate::query::bind::property_from_resp_text(&s),
                Ok(None) => crate::graph::PropertyValue::Null,
                Err(e) => return Err(e.to_string()),
            };
            params.insert(name, value);
        }
        Ok(params)
    }

    /// Execute `GRAPH.SQL <graph> <sql> [param value ...]` against an already-acquired `&GraphStore`
    /// (shared by top-level `GRAPH.SQL` and in-transaction `GRAPH.SQL`).
    pub fn sql_on_store(
        &self,
        args: &[RespValue],
        store: &GraphStore,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        if args.len() < 3 {
            return RespValue::Error(
                "ERR wrong number of arguments for 'GRAPH.SQL' command".to_string(),
            );
        }
        let graph_name = match args[1].as_string() {
            Ok(Some(s)) => s,
            Ok(None) => return RespValue::Error("ERR null graph name".to_string()),
            Err(e) => return RespValue::Error(format!("ERR {e}")),
        };
        if graph_name != "default" {
            return RespValue::Error(format!(
                "ERR this build serves a single graph ('default'); graph '{}' does not exist",
                graph_name
            ));
        }
        if let Some(user) = auth {
            if let Err(e) = user.authorize_statement(&graph_name, Ok::<bool, ()>(false)) {
                return RespValue::Error(format!("ERR {e}"));
            }
        }
        let sql_str = match args[2].as_string() {
            Ok(Some(s)) => s,
            Ok(None) => return RespValue::Error("ERR null SQL query".to_string()),
            Err(e) => return RespValue::Error(format!("ERR {e}")),
        };
        let params = match Self::sql_params_from_args(&args[3..]) {
            Ok(p) => p,
            Err(e) => return RespValue::Error(format!("ERR {e}")),
        };
        let time_limit = self.tenant_manager.query_time_limit(&graph_name);
        let engine = crate::sql::SqlEngine::new().with_time_limit(time_limit);
        match engine.execute_with_params(&sql_str, store, &params) {
            Ok(batch) => self.format_query_result(batch),
            Err(e) => RespValue::Error(format!("ERR {e}")),
        }
    }

    /// Handle `GRAPH.SQL <graph> <sql> [param value ...]` (`ADR-044`, `#2383`).
    async fn handle_graph_sql(
        &self,
        args: &[RespValue],
        store: &Arc<RwLock<GraphStore>>,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        if args.len() < 3 {
            return RespValue::Error(
                "ERR wrong number of arguments for 'GRAPH.SQL' command".to_string(),
            );
        }
        let store_guard = crate::store_lock::read(store).await;
        self.sql_on_store(args, &store_guard, auth)
    }

    /// Handle GRAPH.NLQ: translate a natural-language question into read-only
    /// Cypher and reply with it as a bulk string (#438).
    /// Format: GRAPH.NLQ graph_name "Who does Alice know?"
    ///
    /// The RESP counterpart of `POST /api/nlq`, with the same configuration
    /// (the graph's tenant `nlq_config`, else `crate::nlq::config_from_env`)
    /// and the same refusal of any generated
    /// query that writes. Like the HTTP route it does not run the query; the
    /// caller passes the reply to GRAPH.RO_QUERY.
    async fn handle_graph_nlq(
        &self,
        args: &[RespValue],
        store: &Arc<RwLock<GraphStore>>,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        if args.len() != 3 {
            return RespValue::Error(
                "ERR wrong number of arguments for 'GRAPH.NLQ' command; quote the question \
                 as one argument"
                    .to_string(),
            );
        }
        let graph_name = match args[1].as_string() {
            Ok(Some(s)) => s,
            Ok(None) => return RespValue::Error("ERR null graph name".to_string()),
            Err(e) => return RespValue::Error(format!("ERR {}", e)),
        };
        if graph_name != "default" {
            return RespValue::Error(format!(
                "ERR this build serves a single graph ('default'); graph '{}' does not exist",
                graph_name
            ));
        }
        let question = match args[2].as_string() {
            Ok(Some(s)) => s,
            Ok(None) => return RespValue::Error("ERR null question".to_string()),
            Err(e) => return RespValue::Error(format!("ERR {}", e)),
        };
        // The schema summary is read from the graph, so this needs what a read does.
        if let Some(user) = auth {
            if let Err(e) = user.authorize_statement(&graph_name, Ok::<bool, ()>(false)) {
                return RespValue::Error(format!("ERR {e}"));
            }
        }
        // The tenant's own `nlq_config` first, the environment when it has none
        // (#438), matching `POST /api/nlq`.
        self.translate_nlq(
            &question,
            store,
            crate::nlq::config_for_tenant(&self.tenant_manager, &graph_name),
        )
        .await
    }

    /// The translation half of GRAPH.NLQ, with the configuration passed in so
    /// tests do not depend on the process environment.
    async fn translate_nlq(
        &self,
        question: &str,
        store: &Arc<RwLock<GraphStore>>,
        config: Result<crate::persistence::tenant::NLQConfig, String>,
    ) -> RespValue {
        let pipeline =
            match config.and_then(|c| crate::nlq::NLQPipeline::new(c).map_err(|e| e.to_string())) {
                Ok(p) => p,
                Err(e) => return RespValue::Error(format!("ERR {e}")),
            };
        // Snapshot the schema and drop the read guard before the LLM call.
        let schema = crate::store_lock::read(store).await.schema_summary();
        // `text_to_cypher` refuses a generated write, as it does for /api/nlq.
        match pipeline.text_to_cypher(question, &schema).await {
            Ok(cypher) => RespValue::BulkString(Some(cypher.into_bytes())),
            Err(e) => RespValue::Error(format!("ERR {e}")),
        }
    }

    /// Handle GRAPH.DELETE command
    async fn handle_graph_delete(
        &self,
        args: &[RespValue],
        store: &Arc<RwLock<GraphStore>>,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        if args.len() < 2 {
            return RespValue::Error("ERR wrong number of arguments for 'GRAPH.DELETE' command".to_string());
        }

        let graph_name = match args[1].as_string() {
            Ok(Some(s)) => s,
            Ok(None) => return RespValue::Error("ERR null graph name".to_string()),
            Err(e) => return RespValue::Error(format!("ERR {}", e)),
        };
        // The name used to be parsed and thrown away, and then the *whole store*
        // was cleared -- so `GRAPH.DELETE analytics` also emptied `default`
        // (#1110). `GRAPH.QUERY` already refuses a name this build does not serve;
        // a destructive command has more reason to, not less.
        if graph_name != "default" {
            return RespValue::Error(format!(
                "ERR this build serves a single graph ('default'); graph '{}' does not exist. \
                 The name was previously ignored and the whole store was cleared.",
                graph_name
            ));
        }

        // Dropping a graph is a write whatever else is on the line. Checked
        // before `drop_graph`: after it, a refusal would come too late for the disk.
        if let Some(user) = auth {
            if let Err(e) = user
                .authorize_graph(&graph_name)
                .and_then(|()| user.authorize_role(crate::auth::Role::Write))
            {
                return RespValue::Error(format!("ERR {e}"));
            }
        }

        // Disk first, then memory. The other order leaves a window where a
        // concurrent write is journalled against ids the drop is about to reuse.
        if let Some(ref persist_mgr) = self.persistence {
            if let Err(e) = persist_mgr.drop_graph(&graph_name) {
                // Do not clear memory after a failed drop: memory and disk would
                // then disagree, which is the state this command used to leave
                // behind unconditionally.
                return RespValue::Error(format!("ERR failed to delete graph: {}", e));
            }
        }

        // persistence: the durable half is `drop_graph` above, which removes the
        // rows outright. `clear()` journals nothing and does not need to -- one
        // journal entry per node of a dropped graph is the wrong shape for it.
        let mut store_guard = crate::store_lock::write(store).await;
        store_guard.clear();
        let _ = store_guard.take_write_log();
        drop(store_guard);

        RespValue::SimpleString("OK".to_string())
    }

    /// Handle GRAPH.LIST command — reads from the shared TenantManager (HA-09).
    async fn handle_graph_list(
        &self,
        _args: &[RespValue],
        _store: &Arc<RwLock<GraphStore>>,
        _auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        let mut ids: Vec<String> = self
            .tenant_manager
            .list_tenants()
            .into_iter()
            .map(|t| t.id)
            .collect();
        ids.sort();
        RespValue::Array(
            ids.into_iter()
                .map(|id| RespValue::BulkString(Some(id.into_bytes())))
                .collect(),
        )
    }

    /// Handle PING command
    fn handle_ping(&self, args: &[RespValue]) -> RespValue {
        if args.len() > 1 {
            // PING with message - echo it back
            match args[1].as_string() {
                Ok(Some(s)) => RespValue::BulkString(Some(s.into_bytes())),
                Ok(None) => RespValue::BulkString(None),
                Err(_) => RespValue::BulkString(Some(b"PONG".to_vec())),
            }
        } else {
            RespValue::SimpleString("PONG".to_string())
        }
    }

    /// Handle ECHO command
    fn handle_echo(&self, args: &[RespValue]) -> RespValue {
        if args.len() < 2 {
            return RespValue::Error("ERR wrong number of arguments for 'ECHO' command".to_string());
        }

        match args[1].as_bulk_string() {
            Ok(Some(data)) => RespValue::BulkString(Some(data.to_vec())),
            Ok(None) => RespValue::BulkString(None),
            Err(e) => RespValue::Error(format!("ERR {}", e)),
        }
    }

    /// Handle INFO command
    async fn handle_info(&self, store: &Arc<RwLock<GraphStore>>) -> RespValue {
        match tokio::time::timeout(INFO_STORE_WAIT, crate::store_lock::read(store)).await {
            Ok(guard) => self.info_on(Some(&guard)),
            Err(_) => self.info_on(None),
        }
    }

    /// The INFO reply (#2081). `store` is `None` when the store could not be
    /// read in time: the lines it answers are then left out and `store_busy:1`
    /// says why, because a `used_memory:0` on a loaded graph is the fiction this
    /// replaced.
    ///
    /// `used_memory` is the walk `/api/memory` reports, a floor and not a
    /// reading of the allocator. `connected_clients` counts RESP connections.
    /// The two cache counters are this port's own engine; the HTTP server has
    /// another. The query counters are process-wide, as on `/metrics`.
    pub fn info_on(&self, store: Option<&GraphStore>) -> RespValue {
        let clients = self
            .tenant_manager
            .get_usage("default")
            .map_or(0, |u| u.active_connections);
        let mut info = format!(
            "# Server\r\n\
             samyama_version:{}\r\n\
             redis_mode:standalone\r\n\
             # Clients\r\n\
             connected_clients:{clients}\r\n",
            crate::VERSION
        );
        let graphs = self.tenant_manager.list_tenants().len();
        match store {
            Some(s) => info.push_str(&format!(
                "# Memory\r\n\
                 used_memory:{}\r\n\
                 # Graph\r\n\
                 nodes_total:{}\r\n\
                 edges_total:{}\r\n\
                 graphs_total:{graphs}\r\n",
                s.memory_report().attributed(),
                s.node_count(),
                s.edge_count(),
            )),
            None => info.push_str(&format!(
                "# Graph\r\n\
                 graphs_total:{graphs}\r\n\
                 store_busy:1\r\n"
            )),
        }
        let m = crate::query::metrics::snapshot();
        info.push_str(&format!(
            "# Stats\r\n\
             total_queries_processed:{}\r\n\
             total_queries_failed:{}\r\n\
             slow_queries_total:{}\r\n\
             ast_cache_hits:{}\r\n\
             result_cache_hits:{}\r\n",
            m.total,
            m.failed,
            m.slow,
            self.query_engine.cache_stats().hits(),
            self.query_engine.result_cache_stats().hits(),
        ));
        RespValue::BulkString(Some(info.into_bytes()))
    }

    /// Format query results as RESP value
    fn format_query_result(&self, batch: crate::query::RecordBatch) -> RespValue {
        let mut result_rows = Vec::new();

        // Add header row with column names
        let mut header = Vec::new();
        for col in &batch.columns {
            header.push(RespValue::BulkString(Some(col.clone().into_bytes())));
        }
        result_rows.push(RespValue::Array(header));

        // Add data rows
        for record in &batch.records {
            let mut row = Vec::new();
            for col_name in &batch.columns {
                if let Some(value) = record.get(col_name) {
                    row.push(self.format_value(value));
                } else {
                    row.push(RespValue::Null);
                }
            }
            result_rows.push(RespValue::Array(row));
        }

        // Return array of [header, data1, data2, ...]
        RespValue::Array(result_rows)
    }

    /// Format a query value as RESP
    fn format_value(&self, value: &Value) -> RespValue {
        match value {
            // _node prefixed with underscore - node data available but not used in
            // simple string formatting (only showing id for RESP compatibility)
            Value::List(items) => {
                RespValue::Array(items.iter().map(|i| self.format_value(i)).collect())
            }
            Value::Map(entries) => RespValue::Array(
                entries
                    .iter()
                    .flat_map(|(k, v)| {
                        [
                            RespValue::BulkString(Some(k.clone().into_bytes())),
                            self.format_value(v),
                        ]
                    })
                    .collect(),
            ),
            Value::Node(id, _node) => {
                // Format node as JSON-like string
                let node_str = format!("Node({:?})", id);
                RespValue::BulkString(Some(node_str.into_bytes()))
            }
            Value::NodeRef(id) => {
                let node_str = format!("Node({:?})", id);
                RespValue::BulkString(Some(node_str.into_bytes()))
            }
            Value::Edge(id, edge) => {
                // Format edge as JSON-like string
                let edge_str = format!("Edge({:?}, {} -> {})", id, edge.source, edge.target);
                RespValue::BulkString(Some(edge_str.into_bytes()))
            }
            Value::EdgeRef(id, src, tgt, _) => {
                let edge_str = format!("Edge({:?}, {} -> {})", id, src, tgt);
                RespValue::BulkString(Some(edge_str.into_bytes()))
            }
            Value::Property(prop) => {
                // Format property value
                match prop {
                    crate::graph::PropertyValue::String(s) => {
                        RespValue::BulkString(Some(s.clone().into_bytes()))
                    }
                    crate::graph::PropertyValue::Integer(i) => {
                        RespValue::Integer(*i)
                    }
                    crate::graph::PropertyValue::Float(f) => {
                        RespValue::BulkString(Some(f.to_string().into_bytes()))
                    }
                    crate::graph::PropertyValue::Boolean(b) => {
                        RespValue::BulkString(Some(b.to_string().into_bytes()))
                    }
                    // Lists and maps are RESP arrays, as `Value::List`/`Value::Map`
                    // are, not Rust debug text (#1567). A map's keys are sorted:
                    // it is a `HashMap`, and the reply must not depend on its order.
                    crate::graph::PropertyValue::Array(items) => RespValue::Array(
                        items
                            .iter()
                            .map(|p| self.format_value(&Value::Property(p.clone())))
                            .collect(),
                    ),
                    crate::graph::PropertyValue::Map(entries) => {
                        let mut keys: Vec<&String> = entries.keys().collect();
                        keys.sort();
                        RespValue::Array(
                            keys.into_iter()
                                .flat_map(|k| {
                                    [
                                        RespValue::BulkString(Some(k.clone().into_bytes())),
                                        self.format_value(&Value::Property(entries[k].clone())),
                                    ]
                                })
                                .collect(),
                        )
                    }
                    crate::graph::PropertyValue::Vector(v) => RespValue::Array(
                        v.iter()
                            .map(|f| RespValue::BulkString(Some(f.to_string().into_bytes())))
                            .collect(),
                    ),
                    crate::graph::PropertyValue::Null => RespValue::Null,
                    // Temporal values and durations in their Cypher form.
                    _ => RespValue::BulkString(Some(prop.to_string().into_bytes())),
                }
            }
            Value::Path { nodes, edges } => {
                let path_str = format!("Path(nodes: {:?}, edges: {:?})", nodes, edges);
                RespValue::BulkString(Some(path_str.into_bytes()))
            }
            Value::Null => RespValue::Null,
        }
    }

    /// Handle `GRAPH.SIGNAL.ADD` (`NDS-03b`, #2646).
    ///
    /// Formats:
    /// - Scalar series ticks:
    ///   `GRAPH.SIGNAL.ADD <graph> NODE|EDGE <id> <channel> <timestamp_ms> <value> [<timestamp_ms> <value> ...]`
    /// - 1D barycentric kinematic coordinate update:
    ///   `GRAPH.SIGNAL.ADD <graph> KINEMATIC <entity_id> <carrier_edge_id> <progress_alpha> <velocity> <heading_deg> <updated_at_ms>`
    async fn handle_signal_add(
        &self,
        args: &[RespValue],
        store: &Arc<RwLock<GraphStore>>,
        auth: Option<&crate::auth::Credential>,
    ) -> RespValue {
        let arg_str = |idx: usize, label: &str| -> Result<String, RespValue> {
            match args.get(idx).map(|v| v.as_string()) {
                Some(Ok(Some(s))) => Ok(s),
                Some(Ok(None)) => Err(RespValue::Error(format!("ERR null {label}"))),
                Some(Err(e)) => Err(RespValue::Error(format!("ERR {e}"))),
                None => Err(RespValue::Error(format!("ERR missing {label}"))),
            }
        };

        if args.len() < 7 {
            return RespValue::Error(
                "ERR wrong number of arguments for 'GRAPH.SIGNAL.ADD': expected \
                 `GRAPH.SIGNAL.ADD <graph> NODE|EDGE <id> <channel> <ts_ms> <val> [...]` or \
                 `GRAPH.SIGNAL.ADD <graph> KINEMATIC <entity_id> <edge_id> <alpha> <velocity> <heading_deg> <ts_ms>`"
                    .to_string(),
            );
        }

        let graph_name = match arg_str(1, "graph name") {
            Ok(g) => g,
            Err(e) => return e,
        };
        if let Some(user) = auth {
            if let Err(e) = user.authorize_statement(&graph_name, Ok::<bool, ()>(true)) {
                return RespValue::Error(format!("ERR {e}"));
            }
        }
        if graph_name != "default" {
            return RespValue::Error(format!(
                "ERR this build serves a single graph ('default'); graph '{}' does not exist",
                graph_name
            ));
        }

        let mode = match arg_str(2, "target kind") {
            Ok(m) => m,
            Err(e) => return e,
        };

        if mode.eq_ignore_ascii_case("KINEMATIC") {
            if args.len() != 9 {
                return RespValue::Error(
                    "ERR GRAPH.SIGNAL.ADD KINEMATIC requires `<graph> KINEMATIC <entity_id> <carrier_edge_id> <progress_alpha> <velocity> <heading_deg> <updated_at_ms>`"
                        .to_string(),
                );
            }
            let entity_id = match arg_str(3, "entity_id").and_then(|s| {
                s.parse::<u64>()
                    .map_err(|_| RespValue::Error(format!("ERR invalid entity_id {s:?}")))
            }) {
                Ok(v) => v,
                Err(e) => return e,
            };
            let carrier_edge_id = match arg_str(4, "carrier_edge_id").and_then(|s| {
                s.parse::<u64>()
                    .map_err(|_| RespValue::Error(format!("ERR invalid carrier_edge_id {s:?}")))
            }) {
                Ok(v) => v,
                Err(e) => return e,
            };
            let progress_alpha = match arg_str(5, "progress_alpha").and_then(|s| {
                s.parse::<f32>()
                    .map_err(|_| RespValue::Error(format!("ERR invalid progress_alpha {s:?}")))
            }) {
                Ok(v) => v,
                Err(e) => return e,
            };
            let velocity = match arg_str(6, "velocity").and_then(|s| {
                s.parse::<f32>()
                    .map_err(|_| RespValue::Error(format!("ERR invalid velocity {s:?}")))
            }) {
                Ok(v) => v,
                Err(e) => return e,
            };
            let heading_deg = match arg_str(7, "heading_deg").and_then(|s| {
                s.parse::<f32>()
                    .map_err(|_| RespValue::Error(format!("ERR invalid heading_deg {s:?}")))
            }) {
                Ok(v) => v,
                Err(e) => return e,
            };
            let updated_at_ms = match arg_str(8, "updated_at_ms").and_then(|s| {
                s.parse::<i64>()
                    .map_err(|_| RespValue::Error(format!("ERR invalid updated_at_ms {s:?}")))
            }) {
                Ok(v) => v,
                Err(e) => return e,
            };

            let guard = crate::store_lock::read(store).await;
            let tick = crate::graph::signals::KinematicTickInput {
                entity_id,
                carrier_edge_id,
                progress_alpha,
                velocity,
                heading_deg,
                updated_at_ms,
            };
            match guard.ingest_signals(&[], &[tick]) {
                Ok(_) => RespValue::Integer(1),
                Err(e) => RespValue::Error(format!("ERR {e}")),
            }
        } else {
            if !(args.len() - 5).is_multiple_of(2) {
                return RespValue::Error(
                    "ERR GRAPH.SIGNAL.ADD signal ticks must come in `<timestamp_ms> <value>` pairs"
                        .to_string(),
                );
            }
            let entity_id = match arg_str(3, "entity_id").and_then(|s| {
                s.parse::<u64>()
                    .map_err(|_| RespValue::Error(format!("ERR invalid entity_id {s:?}")))
            }) {
                Ok(v) => v,
                Err(e) => return e,
            };
            let channel = match arg_str(4, "channel") {
                Ok(c) => c,
                Err(e) => return e,
            };

            let pair_count = (args.len() - 5) / 2;
            let mut batch = Vec::with_capacity(pair_count);
            for i in 0..pair_count {
                let ts_raw = match arg_str(5 + 2 * i, "timestamp_ms") {
                    Ok(s) => s,
                    Err(e) => return e,
                };
                let timestamp_ms = match ts_raw.parse::<i64>() {
                    Ok(t) => t,
                    Err(_) => {
                        return RespValue::Error(format!(
                            "ERR invalid timestamp_ms {ts_raw:?}"
                        ))
                    }
                };
                let val_raw = match arg_str(6 + 2 * i, "value") {
                    Ok(s) => s,
                    Err(e) => return e,
                };
                let scalar = if let Ok(iv) = val_raw.parse::<i64>() {
                    crate::graph::signals::SignalScalar::Integer(iv)
                } else if let Ok(fv) = val_raw.parse::<f64>() {
                    crate::graph::signals::SignalScalar::Float(fv)
                } else {
                    return RespValue::Error(format!("ERR invalid numeric signal value {val_raw:?}"));
                };
                batch.push(crate::graph::signals::SignalTickInput {
                    entity_type: mode.clone(),
                    entity_id,
                    channel: channel.clone(),
                    timestamp_ms,
                    value: scalar,
                });
            }

            let guard = crate::store_lock::read(store).await;
            match guard.ingest_signals(&batch, &[]) {
                Ok(report) => RespValue::Integer(report.ingested_signals as i64),
                Err(e) => RespValue::Error(format!("ERR {e}")),
            }
        }
    }
}

impl Default for CommandHandler {
    fn default() -> Self {
        Self::new(None)  // Default is in-memory only (no persistence)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The RESP counterpart of `no_handler_takes_the_write_lock_outside_mutate`
    /// (#1107). That guard covers `handler.rs` only, which is how `GRAPH.DELETE`
    /// stayed missed: it cleared the store on this side of the wall, returned `OK`,
    /// and wrote nothing to disk (#1110).
    ///
    /// A command that takes the write lock either journals what it changed and
    /// applies the log, or says on the lines above it which other mechanism makes it
    /// durable.
    #[test]
    fn no_command_takes_the_write_lock_without_saying_how_it_persists() {
        let source = include_str!("command.rs");
        let production = source
            .split("#[cfg(test)]")
            .next()
            .expect("command.rs has a production region");
        let lines: Vec<&str> = production.lines().collect();

        let offenders: Vec<(usize, &str)> = lines
            .iter()
            .enumerate()
            .filter(|(_, l)| l.contains("store_lock::write("))
            .filter(|(i, _)| {
                let above = &lines[i.saturating_sub(8)..*i];
                let waived = above
                    .iter()
                    .any(|c| c.trim_start().starts_with("//") && c.contains("persistence:"));
                // Or it journals: `enable_write_log` in the same command body.
                let journals = lines[*i..lines.len().min(i + 30)]
                    .iter()
                    .any(|l| l.contains("enable_write_log"));
                !(waived || journals)
            })
            .map(|(i, l)| (i + 1, l.trim()))
            .collect();

        assert!(
            offenders.is_empty(),
            "these take the write lock without journalling what they change, so a \
             restart will not see it. Enable the write log and apply it, or write a \
             `// persistence: <how>` note above the line: {offenders:?}"
        );
    }

    #[tokio::test]
    async fn test_ping() {
        let handler = CommandHandler::new(None);  // No persistence for tests
        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"PING".to_vec())),
        ]);

        let store = Arc::new(RwLock::new(GraphStore::new()));
        let response = handler.handle_command(&cmd, &store, None).await;

        assert_eq!(response, RespValue::SimpleString("PONG".to_string()));
    }

    #[tokio::test]
    async fn test_echo() {
        let handler = CommandHandler::new(None);  // No persistence for tests
        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"ECHO".to_vec())),
            RespValue::BulkString(Some(b"hello".to_vec())),
        ]);

        let store = Arc::new(RwLock::new(GraphStore::new()));
        let response = handler.handle_command(&cmd, &store, None).await;

        assert_eq!(response, RespValue::BulkString(Some(b"hello".to_vec())));
    }

    #[tokio::test]
    async fn test_graph_query() {
        let handler = CommandHandler::new(None);  // No persistence for tests

        // Create test data
        let mut graph_store = GraphStore::new();
        let alice = graph_store.create_node("Person");
        if let Some(node) = graph_store.get_node_mut(alice) {
            node.set_property("name", "Alice");
        }

        let store = Arc::new(RwLock::new(graph_store));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.QUERY".to_vec())),
            RespValue::BulkString(Some(b"default".to_vec())),
            RespValue::BulkString(Some(b"MATCH (n:Person) RETURN n".to_vec())),
        ]);

        let response = handler.handle_command(&cmd, &store, None).await;

        // Should return an array (results)
        assert!(matches!(response, RespValue::Array(_)));
    }

    // ========== Batch 6: Additional Command Tests ==========

    #[tokio::test]
    async fn test_command_handler_default() {
        let handler = CommandHandler::default();
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"PING".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert_eq!(response, RespValue::SimpleString("PONG".to_string()));
    }

    #[tokio::test]
    async fn test_graph_ro_query() {
        let handler = CommandHandler::new(None);
        let mut graph_store = GraphStore::new();
        let n = graph_store.create_node("Person");
        if let Some(node) = graph_store.get_node_mut(n) {
            node.set_property("name", "Bob");
        }
        let store = Arc::new(RwLock::new(graph_store));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.RO_QUERY".to_vec())),
            RespValue::BulkString(Some(b"default".to_vec())),
            RespValue::BulkString(Some(b"MATCH (n:Person) RETURN n.name".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert!(matches!(response, RespValue::Array(_)));
    }

    #[tokio::test]
    async fn test_graph_delete() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.DELETE".to_vec())),
            RespValue::BulkString(Some(b"default".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        // Should return OK or similar
        assert!(!matches!(response, RespValue::Null));
    }

    #[tokio::test]
    async fn test_graph_list() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.LIST".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert!(matches!(response, RespValue::Array(_)));
    }

    #[tokio::test]
    async fn test_info_command() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"INFO".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        // Should return a bulk string with info
        assert!(matches!(response, RespValue::BulkString(_)));
    }

    #[tokio::test]
    async fn test_unknown_command() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"NONEXISTENT".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        // Should return an error
        assert!(matches!(response, RespValue::Error(_)));
    }

    #[tokio::test]
    async fn test_empty_command() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert!(matches!(response, RespValue::Error(_)));
    }

    #[tokio::test]
    async fn test_graph_query_create() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.QUERY".to_vec())),
            RespValue::BulkString(Some(b"default".to_vec())),
            RespValue::BulkString(Some(b"CREATE (n:Person {name: 'Alice'})".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert!(matches!(response, RespValue::Array(_)));
    }

    #[tokio::test]
    async fn test_graph_query_rejects_non_default_graph_name() {
        // The name used to be parsed and thrown away, so `GRAPH.QUERY analytics ...` and
        // `GRAPH.QUERY staging ...` both ran against the one store and silently merged
        // their data (#366). A single-graph build must refuse the name, not ignore it.
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.QUERY".to_vec())),
            RespValue::BulkString(Some(b"analytics".to_vec())),
            RespValue::BulkString(Some(b"MATCH (n) RETURN n".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;

        match response {
            RespValue::Error(msg) => {
                assert!(msg.contains("analytics"), "should name the rejected graph: {msg}");
                assert!(msg.contains("single graph"), "should explain why: {msg}");
            }
            other => panic!("expected an error, got {other:?}"),
        }

        // and writes under a rejected name must not have landed anywhere
        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.QUERY".to_vec())),
            RespValue::BulkString(Some(b"analytics".to_vec())),
            RespValue::BulkString(Some(b"CREATE (:Leak {id: 1})".to_vec())),
        ]);
        let _ = handler.handle_command(&cmd, &store, None).await;
        assert_eq!(
            crate::store_lock::read(&store).await.get_nodes_by_label(&crate::graph::Label::new("Leak")).len(),
            0,
            "a rejected query must not write to the default graph"
        );
    }

    // ========== Coverage expansion tests ==========

    #[tokio::test]
    async fn test_graph_query_wrong_args() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        // Only 2 args (command + graph name, missing query)
        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.QUERY".to_vec())),
            RespValue::BulkString(Some(b"default".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert_eq!(
            response,
            RespValue::Error("ERR wrong number of arguments for 'GRAPH.QUERY' command".to_string())
        );

        // Only 1 arg (command only)
        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.QUERY".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert_eq!(
            response,
            RespValue::Error("ERR wrong number of arguments for 'GRAPH.QUERY' command".to_string())
        );
    }

    #[tokio::test]
    async fn test_graph_query_null_graph_name() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.QUERY".to_vec())),
            RespValue::BulkString(None), // null graph name
            RespValue::BulkString(Some(b"MATCH (n) RETURN n".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert_eq!(
            response,
            RespValue::Error("ERR null graph name".to_string())
        );
    }

    #[tokio::test]
    async fn test_graph_query_null_query() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.QUERY".to_vec())),
            RespValue::BulkString(Some(b"default".to_vec())),
            RespValue::BulkString(None), // null query
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert_eq!(
            response,
            RespValue::Error("ERR null query".to_string())
        );
    }

    #[tokio::test]
    async fn test_graph_delete_wrong_args() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        // Only 1 arg (command only, missing graph name)
        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.DELETE".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert_eq!(
            response,
            RespValue::Error("ERR wrong number of arguments for 'GRAPH.DELETE' command".to_string())
        );
    }

    #[tokio::test]
    async fn test_echo_wrong_args() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        // Only 1 arg (command only, missing message)
        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"ECHO".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert_eq!(
            response,
            RespValue::Error("ERR wrong number of arguments for 'ECHO' command".to_string())
        );
    }

    #[tokio::test]
    async fn test_ping_with_message() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"PING".to_vec())),
            RespValue::BulkString(Some(b"hello world".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert_eq!(
            response,
            RespValue::BulkString(Some(b"hello world".to_vec()))
        );
    }

    #[tokio::test]
    async fn test_ping_with_null_message() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"PING".to_vec())),
            RespValue::BulkString(None), // null message
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert_eq!(response, RespValue::BulkString(None));
    }

    #[tokio::test]
    async fn test_ping_with_non_string_message() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        // PING with an Integer argument (not a bulk string)
        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"PING".to_vec())),
            RespValue::Integer(42),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        // Should fall back to PONG when as_string fails
        assert_eq!(
            response,
            RespValue::BulkString(Some(b"PONG".to_vec()))
        );
    }

    #[tokio::test]
    async fn test_format_value_node() {
        use crate::graph::{Node, NodeId};

        let handler = CommandHandler::new(None);
        let node = Node::new(NodeId::new(1), "Person");
        let value = Value::Node(NodeId::new(1), Box::new(node));
        let result = handler.format_value(&value);
        match result {
            RespValue::BulkString(Some(bytes)) => {
                let s = String::from_utf8(bytes).unwrap();
                assert!(s.contains("Node("));
                assert!(s.contains("NodeId(1)"));
            }
            _ => panic!("Expected BulkString for Node"),
        }
    }

    #[tokio::test]
    async fn test_format_value_node_ref() {
        use crate::graph::NodeId;

        let handler = CommandHandler::new(None);
        let value = Value::NodeRef(NodeId::new(42));
        let result = handler.format_value(&value);
        match result {
            RespValue::BulkString(Some(bytes)) => {
                let s = String::from_utf8(bytes).unwrap();
                assert!(s.contains("Node("));
                assert!(s.contains("NodeId(42)"));
            }
            _ => panic!("Expected BulkString for NodeRef"),
        }
    }

    #[tokio::test]
    async fn test_format_value_edge() {
        use crate::graph::{Edge, EdgeId, NodeId};

        let handler = CommandHandler::new(None);
        let edge = Edge::new(EdgeId::new(10), NodeId::new(1), NodeId::new(2), "KNOWS");
        let value = Value::Edge(EdgeId::new(10), Box::new(edge));
        let result = handler.format_value(&value);
        match result {
            RespValue::BulkString(Some(bytes)) => {
                let s = String::from_utf8(bytes).unwrap();
                assert!(s.contains("Edge("));
                assert!(s.contains("NodeId(1)"));
                assert!(s.contains("NodeId(2)"));
            }
            _ => panic!("Expected BulkString for Edge"),
        }
    }

    #[tokio::test]
    async fn test_format_value_edge_ref() {
        use crate::graph::{EdgeId, EdgeType, NodeId};

        let handler = CommandHandler::new(None);
        let value = Value::EdgeRef(
            EdgeId::new(5),
            NodeId::new(10),
            NodeId::new(20),
            EdgeType::new("FOLLOWS"),
        );
        let result = handler.format_value(&value);
        match result {
            RespValue::BulkString(Some(bytes)) => {
                let s = String::from_utf8(bytes).unwrap();
                assert!(s.contains("Edge("));
                assert!(s.contains("NodeId(10)"));
                assert!(s.contains("NodeId(20)"));
            }
            _ => panic!("Expected BulkString for EdgeRef"),
        }
    }

    #[tokio::test]
    async fn test_format_value_property_integer() {
        use crate::graph::PropertyValue;

        let handler = CommandHandler::new(None);
        let value = Value::Property(PropertyValue::Integer(42));
        let result = handler.format_value(&value);
        assert_eq!(result, RespValue::Integer(42));
    }

    #[tokio::test]
    async fn test_format_value_property_float() {
        use crate::graph::PropertyValue;

        let handler = CommandHandler::new(None);
        let value = Value::Property(PropertyValue::Float(3.14));
        let result = handler.format_value(&value);
        match result {
            RespValue::BulkString(Some(bytes)) => {
                let s = String::from_utf8(bytes).unwrap();
                assert!(s.contains("3.14"));
            }
            _ => panic!("Expected BulkString for Float"),
        }
    }

    #[tokio::test]
    async fn test_format_value_property_boolean() {
        use crate::graph::PropertyValue;

        let handler = CommandHandler::new(None);
        let value_true = Value::Property(PropertyValue::Boolean(true));
        let result = handler.format_value(&value_true);
        assert_eq!(
            result,
            RespValue::BulkString(Some(b"true".to_vec()))
        );

        let value_false = Value::Property(PropertyValue::Boolean(false));
        let result = handler.format_value(&value_false);
        assert_eq!(
            result,
            RespValue::BulkString(Some(b"false".to_vec()))
        );
    }

    #[tokio::test]
    async fn test_format_value_property_other() {
        use crate::graph::PropertyValue;

        let handler = CommandHandler::new(None);
        // DateTime is one of the "other" property variants (not String/Integer/Float/Boolean)
        let value = Value::Property(PropertyValue::DateTime(1709712000000));
        let result = handler.format_value(&value);
        match result {
            RespValue::BulkString(Some(bytes)) => {
                let s = String::from_utf8(bytes).unwrap();
                assert!(s.contains("DateTime"));
            }
            _ => panic!("Expected BulkString for DateTime property"),
        }
    }

    #[tokio::test]
    async fn test_format_value_path() {
        use crate::graph::{EdgeId, NodeId};

        let handler = CommandHandler::new(None);
        let value = Value::Path {
            nodes: vec![NodeId::new(1), NodeId::new(2), NodeId::new(3)],
            edges: vec![EdgeId::new(10), EdgeId::new(20)],
        };
        let result = handler.format_value(&value);
        match result {
            RespValue::BulkString(Some(bytes)) => {
                let s = String::from_utf8(bytes).unwrap();
                assert!(s.contains("Path("));
                assert!(s.contains("nodes:"));
                assert!(s.contains("edges:"));
            }
            _ => panic!("Expected BulkString for Path"),
        }
    }

    #[tokio::test]
    async fn test_format_value_null() {
        let handler = CommandHandler::new(None);
        let value = Value::Null;
        let result = handler.format_value(&value);
        assert_eq!(result, RespValue::Null);
    }

    #[tokio::test]
    async fn test_format_query_result_multiple_columns_rows() {
        use crate::graph::PropertyValue;
        use crate::query::{Record, RecordBatch};

        let handler = CommandHandler::new(None);

        let mut batch = RecordBatch::new(vec!["name".to_string(), "age".to_string()]);

        let mut r1 = Record::new();
        r1.bind("name".to_string(), Value::Property(PropertyValue::String("Alice".to_string())));
        r1.bind("age".to_string(), Value::Property(PropertyValue::Integer(30)));
        batch.push(r1);

        let mut r2 = Record::new();
        r2.bind("name".to_string(), Value::Property(PropertyValue::String("Bob".to_string())));
        r2.bind("age".to_string(), Value::Property(PropertyValue::Integer(25)));
        batch.push(r2);

        let result = handler.format_query_result(batch);
        match result {
            RespValue::Array(rows) => {
                // First row is the header
                assert_eq!(rows.len(), 3); // 1 header + 2 data rows
                // Check header
                match &rows[0] {
                    RespValue::Array(header) => {
                        assert_eq!(header.len(), 2);
                        assert_eq!(header[0], RespValue::BulkString(Some(b"name".to_vec())));
                        assert_eq!(header[1], RespValue::BulkString(Some(b"age".to_vec())));
                    }
                    _ => panic!("Expected Array for header row"),
                }
                // Check first data row
                match &rows[1] {
                    RespValue::Array(data) => {
                        assert_eq!(data.len(), 2);
                        assert_eq!(data[0], RespValue::BulkString(Some(b"Alice".to_vec())));
                        assert_eq!(data[1], RespValue::Integer(30));
                    }
                    _ => panic!("Expected Array for first data row"),
                }
                // Check second data row
                match &rows[2] {
                    RespValue::Array(data) => {
                        assert_eq!(data.len(), 2);
                        assert_eq!(data[0], RespValue::BulkString(Some(b"Bob".to_vec())));
                        assert_eq!(data[1], RespValue::Integer(25));
                    }
                    _ => panic!("Expected Array for second data row"),
                }
            }
            _ => panic!("Expected Array for format_query_result"),
        }
    }

    #[tokio::test]
    async fn test_format_query_result_missing_column_value() {
        use crate::graph::PropertyValue;
        use crate::query::{Record, RecordBatch};

        let handler = CommandHandler::new(None);

        // Record only has "name" bound, but batch declares "name" + "age" columns
        let mut batch = RecordBatch::new(vec!["name".to_string(), "age".to_string()]);
        let mut r = Record::new();
        r.bind("name".to_string(), Value::Property(PropertyValue::String("Alice".to_string())));
        // "age" is NOT bound
        batch.push(r);

        let result = handler.format_query_result(batch);
        match result {
            RespValue::Array(rows) => {
                assert_eq!(rows.len(), 2); // 1 header + 1 data row
                match &rows[1] {
                    RespValue::Array(data) => {
                        assert_eq!(data.len(), 2);
                        assert_eq!(data[0], RespValue::BulkString(Some(b"Alice".to_vec())));
                        assert_eq!(data[1], RespValue::Null); // missing column -> Null
                    }
                    _ => panic!("Expected Array for data row"),
                }
            }
            _ => panic!("Expected Array for format_query_result"),
        }
    }

    #[tokio::test]
    async fn test_non_array_command() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        // Send a SimpleString instead of an Array
        let cmd = RespValue::SimpleString("PING".to_string());
        let response = handler.handle_command(&cmd, &store, None).await;
        match response {
            RespValue::Error(msg) => {
                assert!(msg.contains("ERR"));
            }
            _ => panic!("Expected Error for non-array command"),
        }
    }

    #[tokio::test]
    async fn test_command_with_null_first_element() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        // Array with a null bulk string as the first element
        let cmd = RespValue::Array(vec![
            RespValue::BulkString(None), // null command name
            RespValue::BulkString(Some(b"arg".to_vec())),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert_eq!(
            response,
            RespValue::Error("ERR null command".to_string())
        );
    }

    #[tokio::test]
    async fn test_command_with_non_string_first_element() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        // Array where first element is an Integer (not a BulkString)
        let cmd = RespValue::Array(vec![
            RespValue::Integer(123),
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        match response {
            RespValue::Error(msg) => {
                assert!(msg.contains("ERR"));
            }
            _ => panic!("Expected Error for non-string first element"),
        }
    }

    #[tokio::test]
    async fn test_graph_delete_null_graph_name() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.DELETE".to_vec())),
            RespValue::BulkString(None), // null graph name
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert_eq!(
            response,
            RespValue::Error("ERR null graph name".to_string())
        );
    }

    #[tokio::test]
    async fn test_echo_with_null_message() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"ECHO".to_vec())),
            RespValue::BulkString(None), // null message
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        assert_eq!(response, RespValue::BulkString(None));
    }

    #[tokio::test]
    async fn test_echo_with_non_string_arg() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"ECHO".to_vec())),
            RespValue::Integer(99), // not a bulk string
        ]);
        let response = handler.handle_command(&cmd, &store, None).await;
        match response {
            RespValue::Error(msg) => {
                assert!(msg.contains("ERR"));
            }
            _ => panic!("Expected Error for non-string ECHO arg"),
        }
    }

    #[tokio::test]
    async fn test_graph_query_with_write_keywords_in_middle() {
        let handler = CommandHandler::new(None);
        let store = Arc::new(RwLock::new(GraphStore::new()));

        // Test a query that has write keywords in the middle (e.g., MATCH ... SET ...)
        let cmd = RespValue::Array(vec![
            RespValue::BulkString(Some(b"GRAPH.QUERY".to_vec())),
            RespValue::BulkString(Some(b"default".to_vec())),
            RespValue::BulkString(Some(b"MATCH (n:Person {name: 'Alice'}) SET n.age = 30 RETURN n".to_vec())),
        ]);
        // Should detect " SET " and treat as write query
        let response = handler.handle_command(&cmd, &store, None).await;
        // May error since no Alice exists, but the important thing is it routes through the write path
        // without panicking
        assert!(matches!(response, RespValue::Array(_) | RespValue::Error(_)));
    }

    #[tokio::test]
    async fn test_format_value_property_string() {
        use crate::graph::PropertyValue;

        let handler = CommandHandler::new(None);
        let value = Value::Property(PropertyValue::String("hello".to_string()));
        let result = handler.format_value(&value);
        assert_eq!(result, RespValue::BulkString(Some(b"hello".to_vec())));
    }

    /// Edge cases of argument parsing, parameters, transactions and
    /// authorisation that the tests above do not reach.
    mod coverage {
        use super::*;
        use crate::graph::PropertyValue;

        /// sha256("test"), as a credential file stores it.
        const D: &str = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";

        fn bulk(s: &str) -> RespValue {
            RespValue::BulkString(Some(s.as_bytes().to_vec()))
        }

        fn cmd(parts: &[&str]) -> RespValue {
            RespValue::Array(parts.iter().map(|p| bulk(p)).collect())
        }

        fn cred(line: &str) -> crate::auth::Credential {
            crate::auth::Credential::parse(line).unwrap().unwrap()
        }

        fn err_text(v: &RespValue) -> &str {
            match v {
                RespValue::Error(e) => e,
                other => panic!("expected an error, got {other:?}"),
            }
        }

        fn store() -> Arc<RwLock<GraphStore>> {
            Arc::new(RwLock::new(GraphStore::new()))
        }

        #[tokio::test]
        async fn a_handler_built_with_shared_tenants_lists_them() {
            let tm = Arc::new(TenantManager::new());
            let handler = CommandHandler::new_with_tenants(None, Arc::clone(&tm));
            assert!(Arc::ptr_eq(&handler.tenant_manager(), &tm));
            tm.create_tenant("zeta".into(), "Zeta".into(), None)
                .unwrap();
            tm.create_tenant("alpha".into(), "Alpha".into(), None)
                .unwrap();
            let r = handler
                .handle_command(&cmd(&["GRAPH.LIST"]), &store(), None)
                .await;
            assert_eq!(
                r,
                RespValue::Array(vec![bulk("alpha"), bulk("default"), bulk("zeta")]),
                "sorted, and including the tenants created on the shared registry"
            );
        }

        #[tokio::test]
        async fn a_persistent_handler_shares_the_persistence_tenant_registry() {
            let dir = tempfile::tempdir().unwrap();
            let pm = Arc::new(PersistenceManager::new(dir.path()).unwrap());
            let handler = CommandHandler::new(Some(Arc::clone(&pm)));
            assert!(Arc::ptr_eq(&handler.tenant_manager(), &pm.tenants_arc()));
            let default = CommandHandler::default();
            assert!(!Arc::ptr_eq(&default.tenant_manager(), &pm.tenants_arc()));
        }

        #[test]
        fn begin_twice_and_rollback_or_commit_with_none_open_are_errors() {
            let handler = CommandHandler::new(None);
            let mut s = GraphStore::new();
            assert!(matches!(
                handler.begin_transaction_on(&mut s),
                RespValue::Integer(_)
            ));
            assert!(err_text(&handler.begin_transaction_on(&mut s)).starts_with("ERR "));
            assert_eq!(
                handler.rollback_transaction_on(&mut s),
                RespValue::SimpleString("OK".into())
            );
            assert!(err_text(&handler.rollback_transaction_on(&mut s)).starts_with("ERR "));
            assert!(err_text(&handler.commit_transaction_on(&mut s)).starts_with("ERR "));
        }

        #[test]
        fn a_persistent_transaction_commits_through_the_persistence_manager() {
            let dir = tempfile::tempdir().unwrap();
            let pm = Arc::new(PersistenceManager::new(dir.path()).unwrap());
            let handler = CommandHandler::new(Some(Arc::clone(&pm)));
            let mut s = GraphStore::new();
            assert!(matches!(
                handler.begin_transaction_on(&mut s),
                RespValue::Integer(_)
            ));
            let r = handler.query_in_transaction(
                &[
                    bulk("GRAPH.QUERY"),
                    bulk("default"),
                    bulk("CREATE (:Tx {v: 1})"),
                ],
                &mut s,
                false,
                None,
            );
            assert!(matches!(r, RespValue::Array(_)), "{r:?}");
            assert!(matches!(
                handler.commit_transaction_on(&mut s),
                RespValue::Integer(_)
            ));
            let (nodes, _) = pm.recover("default").unwrap();
            assert_eq!(nodes.len(), 1, "the committed node did not reach disk");
        }

        #[test]
        fn query_in_transaction_refuses_malformed_arguments() {
            let handler = CommandHandler::new(None);
            let mut s = GraphStore::new();
            let q = |args: Vec<RespValue>, s: &mut GraphStore| {
                handler.query_in_transaction(&args, s, false, None)
            };
            let r = q(vec![bulk("GRAPH.QUERY"), bulk("default")], &mut s);
            assert!(err_text(&r).contains("wrong number of arguments"));
            let r = q(
                vec![
                    bulk("GRAPH.QUERY"),
                    RespValue::BulkString(None),
                    bulk("RETURN 1"),
                ],
                &mut s,
            );
            assert_eq!(err_text(&r), "ERR null graph name");
            let r = q(
                vec![bulk("GRAPH.QUERY"), RespValue::Integer(1), bulk("RETURN 1")],
                &mut s,
            );
            assert!(err_text(&r).contains("Expected bulk string"), "{r:?}");
            let r = q(
                vec![bulk("GRAPH.QUERY"), bulk("other"), bulk("RETURN 1")],
                &mut s,
            );
            assert!(
                err_text(&r).contains("graph 'other' does not exist"),
                "{r:?}"
            );
            let r = q(
                vec![
                    bulk("GRAPH.QUERY"),
                    bulk("default"),
                    RespValue::BulkString(None),
                ],
                &mut s,
            );
            assert_eq!(err_text(&r), "ERR null query");
            let r = q(
                vec![bulk("GRAPH.QUERY"), bulk("default"), RespValue::Integer(3)],
                &mut s,
            );
            assert!(err_text(&r).contains("Expected bulk string"), "{r:?}");
            let r = q(
                vec![
                    bulk("GRAPH.QUERY"),
                    bulk("default"),
                    bulk("RETURN $x"),
                    bulk("x"),
                ],
                &mut s,
            );
            assert!(err_text(&r).contains("key/value pairs"), "{r:?}");
        }

        #[test]
        fn query_in_transaction_reads_writes_and_reports_errors() {
            let handler = CommandHandler::new(None);
            let mut s = GraphStore::new();
            handler.begin_transaction_on(&mut s);
            let w = handler.query_in_transaction(
                &[
                    bulk("GRAPH.QUERY"),
                    bulk("default"),
                    bulk("CREATE (:P {n: $n})"),
                    bulk("n"),
                    bulk("7"),
                ],
                &mut s,
                false,
                None,
            );
            assert!(matches!(w, RespValue::Array(_)), "{w:?}");
            let r = handler.query_in_transaction(
                &[
                    bulk("GRAPH.RO_QUERY"),
                    bulk("default"),
                    bulk("MATCH (p:P) RETURN p.n AS n"),
                ],
                &mut s,
                true,
                None,
            );
            assert_eq!(
                r,
                RespValue::Array(vec![
                    RespValue::Array(vec![bulk("n")]),
                    RespValue::Array(vec![RespValue::Integer(7)]),
                ])
            );
            let ro_write = handler.query_in_transaction(
                &[bulk("GRAPH.RO_QUERY"), bulk("default"), bulk("CREATE (:P)")],
                &mut s,
                true,
                None,
            );
            assert!(err_text(&ro_write).contains("RO_QUERY was given a write"));
            let bad = handler.query_in_transaction(
                &[
                    bulk("GRAPH.QUERY"),
                    bulk("default"),
                    bulk("MATCH (n RETURN n"),
                ],
                &mut s,
                false,
                None,
            );
            assert!(err_text(&bad).starts_with("ERR "));
        }

        #[test]
        fn query_in_transaction_holds_a_credential_to_its_tenant() {
            let handler = CommandHandler::new(None);
            let mut s = GraphStore::new();
            handler.begin_transaction_on(&mut s);
            let bound = cred(&format!("b:{D}:tenant=acme"));
            let r = handler.query_in_transaction(
                &[bulk("GRAPH.QUERY"), bulk("default"), bulk("RETURN 1")],
                &mut s,
                false,
                Some(&bound),
            );
            assert!(err_text(&r).contains("bound to tenant 'acme'"), "{r:?}");
        }

        #[test]
        fn parameters_must_come_in_pairs_and_be_used() {
            let one = CommandHandler::params_from_args("RETURN $a", &[bulk("a")]).unwrap_err();
            assert!(one.contains("got 1 trailing argument after"), "{one}");
            let three =
                CommandHandler::params_from_args("RETURN $a", &[bulk("a"), bulk("1"), bulk("b")])
                    .unwrap_err();
            assert!(three.contains("got 3 trailing arguments after"), "{three}");
            let unused =
                CommandHandler::params_from_args("RETURN 1", &[bulk("a"), bulk("1")]).unwrap_err();
            assert!(unused.contains('a'), "{unused}");
        }

        #[test]
        fn parameter_names_must_be_strings_and_null_values_bind_null() {
            let e = CommandHandler::params_from_args(
                "RETURN $a",
                &[RespValue::BulkString(None), bulk("1")],
            )
            .unwrap_err();
            assert_eq!(e, "null parameter name");
            let e = CommandHandler::params_from_args("RETURN $a", &[RespValue::Integer(1), bulk("1")])
                .unwrap_err();
            assert!(e.contains("Expected bulk string"), "{e}");
            let e = CommandHandler::params_from_args("RETURN $a", &[bulk("a"), RespValue::Integer(1)])
                .unwrap_err();
            assert!(e.contains("Expected bulk string"), "{e}");
            let p = CommandHandler::params_from_args(
                "RETURN $a",
                &[bulk("a"), RespValue::BulkString(None)],
            )
            .unwrap();
            assert_eq!(p.get("a"), Some(&PropertyValue::Null));
        }

        #[tokio::test]
        async fn a_bound_parameter_is_a_value_not_query_text() {
            let handler = CommandHandler::new(None);
            let st = store();
            let r = handler
                .handle_command(
                    &cmd(&[
                        "GRAPH.QUERY",
                        "default",
                        "RETURN $v AS v",
                        "v",
                        "1 RETURN 2",
                    ]),
                    &st,
                    None,
                )
                .await;
            assert_eq!(
                r,
                RespValue::Array(vec![
                    RespValue::Array(vec![bulk("v")]),
                    RespValue::Array(vec![bulk("1 RETURN 2")]),
                ])
            );
        }

        #[tokio::test]
        async fn graph_query_refuses_non_string_arguments_and_bad_params() {
            let handler = CommandHandler::new(None);
            let st = store();
            let r = handler
                .handle_command(
                    &RespValue::Array(vec![
                        bulk("GRAPH.QUERY"),
                        RespValue::Integer(1),
                        bulk("RETURN 1"),
                    ]),
                    &st,
                    None,
                )
                .await;
            assert!(err_text(&r).contains("Expected bulk string"), "{r:?}");
            let r = handler
                .handle_command(
                    &RespValue::Array(vec![
                        bulk("GRAPH.QUERY"),
                        bulk("default"),
                        RespValue::Integer(1),
                    ]),
                    &st,
                    None,
                )
                .await;
            assert!(err_text(&r).contains("Expected bulk string"), "{r:?}");
            let r = handler
                .handle_command(
                    &cmd(&["GRAPH.QUERY", "default", "RETURN 1", "dangling"]),
                    &st,
                    None,
                )
                .await;
            assert!(err_text(&r).contains("key/value pairs"), "{r:?}");
        }

        #[tokio::test]
        async fn a_read_that_fails_to_parse_is_an_error_reply() {
            let handler = CommandHandler::new(None);
            let r = handler
                .handle_command(
                    &cmd(&["GRAPH.QUERY", "default", "MATCH (n RETURN n"]),
                    &store(),
                    None,
                )
                .await;
            assert!(err_text(&r).starts_with("ERR "), "{r:?}");
        }

        #[tokio::test]
        async fn a_write_by_a_credential_bound_elsewhere_is_refused_before_it_runs() {
            let handler = CommandHandler::new(None);
            let st = store();
            let bound = cred(&format!("b:{D}:tenant=acme"));
            let r = handler
                .handle_command(
                    &cmd(&["GRAPH.QUERY", "default", "CREATE (:X)"]),
                    &st,
                    Some(&bound),
                )
                .await;
            assert!(err_text(&r).contains("bound to tenant 'acme'"), "{r:?}");
            assert_eq!(crate::store_lock::read(&st).await.node_count(), 0);
        }

        #[tokio::test]
        async fn ro_query_refuses_a_write_and_runs_a_read() {
            let handler = CommandHandler::new(None);
            let st = store();
            let r = handler
                .handle_command(
                    &cmd(&["GRAPH.RO_QUERY", "default", "CREATE (:X)"]),
                    &st,
                    None,
                )
                .await;
            assert_eq!(
                err_text(&r),
                "ERR GRAPH.RO_QUERY was given a write; use GRAPH.QUERY"
            );
            assert_eq!(crate::store_lock::read(&st).await.node_count(), 0);
            let r = handler
                .handle_command(
                    &cmd(&["GRAPH.RO_QUERY", "default", "RETURN 5 AS five"]),
                    &st,
                    None,
                )
                .await;
            assert_eq!(
                r,
                RespValue::Array(vec![
                    RespValue::Array(vec![bulk("five")]),
                    RespValue::Array(vec![RespValue::Integer(5)]),
                ])
            );
        }

        #[tokio::test]
        async fn graph_delete_refuses_foreign_and_non_string_names_and_keeps_the_data() {
            let handler = CommandHandler::new(None);
            let st = store();
            crate::store_lock::write(&st).await.create_node("Keep");
            let r = handler
                .handle_command(&cmd(&["GRAPH.DELETE", "analytics"]), &st, None)
                .await;
            assert!(
                err_text(&r).contains("graph 'analytics' does not exist"),
                "{r:?}"
            );
            let r = handler
                .handle_command(
                    &RespValue::Array(vec![bulk("GRAPH.DELETE"), RespValue::Integer(0)]),
                    &st,
                    None,
                )
                .await;
            assert!(err_text(&r).contains("Expected bulk string"), "{r:?}");
            let bound = cred(&format!("b:{D}:tenant=acme"));
            let r = handler
                .handle_command(&cmd(&["GRAPH.DELETE", "default"]), &st, Some(&bound))
                .await;
            assert!(err_text(&r).contains("bound to tenant"), "{r:?}");
            assert_eq!(
                crate::store_lock::read(&st).await.node_count(),
                1,
                "a refused delete cleared the store"
            );
        }

        #[tokio::test]
        async fn graph_delete_with_persistence_clears_memory_and_disk() {
            let dir = tempfile::tempdir().unwrap();
            let pm = Arc::new(PersistenceManager::new(dir.path()).unwrap());
            let handler = CommandHandler::new(Some(Arc::clone(&pm)));
            let st = store();
            let r = handler
                .handle_command(
                    &cmd(&["GRAPH.QUERY", "default", "CREATE (:A), (:B)"]),
                    &st,
                    None,
                )
                .await;
            assert!(matches!(r, RespValue::Array(_)), "{r:?}");
            assert_eq!(pm.recover("default").unwrap().0.len(), 2);
            let admin = cred(&format!("ops:{D}"));
            let r = handler
                .handle_command(&cmd(&["GRAPH.DELETE", "default"]), &st, Some(&admin))
                .await;
            assert_eq!(r, RespValue::SimpleString("OK".into()));
            assert_eq!(crate::store_lock::read(&st).await.node_count(), 0);
            assert_eq!(
                pm.recover("default").unwrap().0.len(),
                0,
                "the drop did not reach disk"
            );
        }

        #[test]
        fn lists_and_maps_are_formatted_recursively() {
            let handler = CommandHandler::new(None);
            let list = Value::List(vec![
                Value::Property(PropertyValue::Integer(1)),
                Value::Null,
                Value::List(vec![Value::Property(PropertyValue::String("x".into()))]),
            ]);
            assert_eq!(
                handler.format_value(&list),
                RespValue::Array(vec![
                    RespValue::Integer(1),
                    RespValue::Null,
                    RespValue::Array(vec![bulk("x")]),
                ])
            );
            let map = Value::Map(
                vec![(
                    "k".to_string(),
                    Value::Property(PropertyValue::Boolean(true)),
                )]
                .into_iter()
                .collect(),
            );
            assert_eq!(
                handler.format_value(&map),
                RespValue::Array(vec![bulk("k"), bulk("true")])
            );
        }

        // ---------- GRAPH.NLQ (#438) ----------

        fn nlq_config(
            provider: crate::persistence::tenant::LLMProvider,
            base_url: Option<String>,
        ) -> Result<crate::persistence::tenant::NLQConfig, String> {
            Ok(crate::persistence::tenant::NLQConfig {
                enabled: true,
                provider,
                model: "m".to_string(),
                api_key: None,
                api_base_url: base_url,
                system_prompt: None,
            })
        }

        #[tokio::test]
        async fn graph_nlq_returns_the_generated_cypher_and_it_runs_read_only() {
            use crate::persistence::tenant::LLMProvider;
            let handler = CommandHandler::new(None);
            let s = store();
            let r = handler
                .translate_nlq(
                    "show me some nodes",
                    &s,
                    nlq_config(LLMProvider::Mock, None),
                )
                .await;
            // The Mock provider's fixed answer.
            assert_eq!(r, bulk("MATCH (n) RETURN n LIMIT 10"));

            // What the caller does next.
            let RespValue::BulkString(Some(cypher)) = r else {
                unreachable!()
            };
            let cypher = String::from_utf8(cypher).unwrap();
            let ran = handler
                .handle_command(&cmd(&["GRAPH.RO_QUERY", "default", &cypher]), &s, None)
                .await;
            assert!(!matches!(ran, RespValue::Error(_)), "{ran:?}");
        }

        #[tokio::test]
        async fn graph_nlq_refuses_a_generated_write() {
            use crate::nlq::test_http::MockHttp;
            use crate::persistence::tenant::LLMProvider;
            let handler = CommandHandler::new(None);
            let s = store();
            crate::store_lock::write(&s).await.create_node("Person");
            // A model that answers with a destructive statement beginning MATCH,
            // the shape the old prefix check let through (#1156).
            let srv = MockHttp::serve(vec![(
                200,
                r#"{"response":"{\"cypher\":\"MATCH (n) DETACH DELETE n\"}"}"#.to_string(),
            ); 3]);
            let r = handler
                .translate_nlq(
                    "delete everything",
                    &s,
                    nlq_config(LLMProvider::Ollama, Some(srv.base_url.clone())),
                )
                .await;
            assert!(err_text(&r).contains("write operations"), "{r:?}");
            assert_eq!(srv.requests().len(), 3, "invalid structured output is repaired twice");
            assert_eq!(crate::store_lock::read(&s).await.node_count(), 1, "nothing was deleted");
        }

        #[tokio::test]
        async fn graph_nlq_reports_a_configuration_error() {
            use crate::persistence::tenant::LLMProvider;
            let handler = CommandHandler::new(None);
            let r = handler
                .translate_nlq("q", &store(), Err("NLQ_PROVIDER is not set.".to_string()))
                .await;
            assert_eq!(err_text(&r), "ERR NLQ_PROVIDER is not set.");
            let r = handler
                .translate_nlq("q", &store(), nlq_config(LLMProvider::AzureOpenAI, None))
                .await;
            assert!(err_text(&r).contains("not implemented"), "{r:?}");
        }

        #[tokio::test]
        async fn graph_nlq_checks_its_arguments_before_reading_any_config() {
            let handler = CommandHandler::new(None);
            let s = store();
            for args in [
                &["GRAPH.NLQ", "default"][..],
                &["GRAPH.NLQ", "default", "who", "knows", "ada"][..],
            ] {
                let r = handler.handle_command(&cmd(args), &s, None).await;
                assert!(err_text(&r).contains("wrong number of arguments"), "{r:?}");
            }
            let r = handler
                .handle_command(&cmd(&["GRAPH.NLQ", "other", "who?"]), &s, None)
                .await;
            assert!(err_text(&r).contains("single graph"), "{r:?}");
            let bound = cred(&format!("b:{D}:tenant=acme"));
            let r = handler
                .handle_command(&cmd(&["GRAPH.NLQ", "default", "who?"]), &s, Some(&bound))
                .await;
            assert!(err_text(&r).contains("unauthorized"), "{r:?}");
        }

        /// A list or map *literal* reaches `format_value` as
        /// `Value::Property(PropertyValue::Array/Map)`, not `Value::List/Map`.
        /// It used to fall through to a `{:?}` arm, so the client received Rust
        /// debug text such as `Array([Integer(1), Integer(2)])` (#1567).
        #[tokio::test]
        async fn a_query_returning_a_map_and_list_round_trips_through_resp() {
            let handler = CommandHandler::new(None);
            let r = handler
                .handle_command(
                    &cmd(&[
                        "GRAPH.QUERY",
                        "default",
                        "RETURN [1, 2] AS l, {a: 'b'} AS m",
                    ]),
                    &store(),
                    None,
                )
                .await;
            assert_eq!(
                r,
                RespValue::Array(vec![
                    RespValue::Array(vec![bulk("l"), bulk("m")]),
                    RespValue::Array(vec![
                        RespValue::Array(vec![RespValue::Integer(1), RespValue::Integer(2)]),
                        RespValue::Array(vec![bulk("a"), bulk("b")]),
                    ]),
                ])
            );
        }
    }
}

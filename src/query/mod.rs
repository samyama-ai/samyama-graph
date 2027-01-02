//! # Query Processing Pipeline
//!
//! This module implements the full **query processing pipeline** for Samyama's OpenCypher
//! dialect, following the same staged architecture used by virtually every database engine
//! and compiler:
//!
//! ```text
//!   Source Text          Pest PEG Parser        Abstract Syntax Tree
//!  ┌──────────┐        ┌──────────────┐        ┌──────────────────┐
//!  │ MATCH    │──Lex──>│  cypher.pest │──AST──>│  Query struct    │
//!  │ (n:Foo)  │ +Parse │  (PEG rules) │        │  (ast.rs)        │
//!  │ RETURN n │        └──────────────┘        └────────┬─────────┘
//!  └──────────┘                                         │
//!                                                       │ plan()
//!                                                       v
//!                     Execution Plan             ┌──────────────┐
//!                    ┌──────────────┐            │ QueryPlanner │
//!                    │ Operator tree│<───────────│ (planner.rs) │
//!                    │ (Volcano)    │            └──────────────┘
//!                    └──────┬───────┘
//!                           │ next() / next_mut()
//!                           v
//!                    ┌──────────────┐
//!                    │  RecordBatch │  (final output)
//!                    └──────────────┘
//! ```
//!
//! This mirrors how compilers work: source code is lexed into tokens, parsed into an AST,
//! lowered to an intermediate representation (the execution plan), and finally "executed"
//! (in a compiler, that means code generation; here, it means pulling records through
//! operators). The analogy is not accidental -- query languages *are* domain-specific
//! programming languages.
//!
//! ## Parsing: PEG via Pest
//!
//! The parser uses [Pest](https://pest.rs), a Rust crate that implements **Parsing Expression
//! Grammars (PEGs)**. Unlike context-free grammars (CFGs) used by yacc/bison, PEGs use an
//! ordered-choice operator (`/`) that tries alternatives left-to-right and commits to the
//! first match. This makes PEGs **always unambiguous** -- there is exactly one parse tree for
//! any input, which eliminates an entire class of grammar debugging. The grammar lives in
//! [`cypher.pest`](cypher.pest) and is compiled into a Rust parser at build time via a proc
//! macro (`#[derive(Parser)]`).
//!
//! ## Execution: Volcano Iterator Model (ADR-007)
//!
//! Query execution follows the **Volcano iterator model** invented by Goetz Graefe. Each
//! physical operator (scan, filter, expand, project, etc.) implements a `next()` method that
//! **pulls** a single record from its child operator. Records flow upward through the
//! operator tree one at a time, like a lazy iterator chain in Rust (`iter().filter().map()`).
//! This is memory-efficient because intermediate results are never fully materialized -- each
//! operator processes one record and immediately passes it upstream.
//!
//! ## LRU Parse Cache
//!
//! Parsing is expensive (PEG matching, AST construction, string allocation). Since many
//! applications execute the same queries repeatedly with different parameters, this module
//! maintains an **LRU (Least Recently Used) cache** of parsed ASTs. On a cache hit, we skip
//! parsing entirely and jump straight to planning. The cache uses `Mutex<LruCache>` for
//! thread safety, with lock-free `AtomicU64` counters for hit/miss statistics.
//!
//! ## Read vs Write Execution Paths
//!
//! Queries are split into two execution paths based on mutability:
//! - **[`QueryExecutor`]**: read-only queries (MATCH, RETURN, EXPLAIN). Takes `&GraphStore`.
//! - **[`MutQueryExecutor`]**: write queries (CREATE, DELETE, SET, MERGE). Takes `&mut GraphStore`.
//!
//! This separation mirrors Rust's ownership model -- shared references (`&T`) allow
//! concurrent reads, while exclusive references (`&mut T`) guarantee single-writer access.
//! The type system enforces at compile time that no read query can accidentally modify the
//! graph.

pub mod ast;
pub mod bind;
pub mod dialect;
pub mod error_code;
pub mod parser;
pub mod star;
pub mod validate;
pub mod executor;
pub mod csv_source;
pub mod span;
pub mod suggest;
pub mod metrics;
pub mod slowlog;
pub mod running;

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicU64, Ordering};
use lru::LruCache;

// Re-export main types
pub use ast::{Dialect, Query};
pub use parser::{parse_query, ParseError, ParseResult};
pub use executor::{
    QueryExecutor, ExecutionError, ExecutionResult,
    Record, RecordBatch, Value,
    MutQueryExecutor,  // Added for CREATE/DELETE/SET support
};
pub use executor::memory_budget::QueryMemoryPool;

/// Parameter values a caller supplied for one statement (#1463).
///
/// A named type rather than the bare map so the surfaces, the engine and the
/// tests all say the same thing, and so `execute_with_params(.., &BoundParams)`
/// reads as "bound", which is the property that matters: these values are
/// handed to the executor, never concatenated into query text.
pub type BoundParams = std::collections::HashMap<String, crate::graph::PropertyValue>;

/// Default LRU cache capacity
const DEFAULT_CACHE_CAPACITY: usize = 1024;

/// Bytes the result cache may hold before it evicts, regardless of entry count.
///
/// An entry count cannot bound this cache. Measured on LDBC SF1
/// (`crates/samyama-examples/benches/result_cache_gain.rs`), a 256-row entry costs 8.3 KB and a
/// 100,000-row entry 32.1 MB -- a **3,867x spread** -- so the same 1024-entry
/// setting holds 8 MB of one workload or 32.8 GB of another. PERF-10 is a
/// bytes/edge budget; a cache capped in entries cannot be budgeted against it.
///
/// 256 MB by default, overridable with `SAMYAMA_RESULT_CACHE_BYTES`.
const DEFAULT_RESULT_CACHE_BYTES: usize = 256 * 1024 * 1024;

/// Lock-free cache hit/miss counters.
pub struct CacheStats {
    hits: AtomicU64,
    misses: AtomicU64,
}

impl CacheStats {
    fn new() -> Self {
        Self {
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    /// Total cache hits since engine creation.
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    /// Total cache misses since engine creation.
    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    fn record_hit(&self) {
        self.hits.fetch_add(1, Ordering::Relaxed);
    }

    fn record_miss(&self) {
        self.misses.fetch_add(1, Ordering::Relaxed);
    }
}

/// Whether reads are planned by the graph-native, cost-based planner (#1729).
///
/// Off by default, and opt-in with `SAMYAMA_GRAPH_NATIVE=true` (or `1`, `on`,
/// `yes`). It was the default from #1729 until the CH-REGRESS run for v1.18.0
/// measured 12 regressions against the LDBC BI corpus -- every regression in
/// the BI family, BI-3 at 136.6x -- while the IC, IS, CR and RW families were
/// unmoved. That is a cost-model error choosing a bad plan for one query
/// shape, not execution that got slower, so the default is opt-in again until
/// the BI shapes are priced right. Tracked on #1729.
///
/// Turning it off server-wide does **not** take away the cost block that the
/// plan diagram (VIS-06) and EXPLAIN read: `CYPHER planner=cost` asks for the
/// enumerator per query and `dispatch_plan_match_inner` honours that over this
/// default, so a caller that wants plan costs names the planner it wants.
///
/// Read on every query, so it can be changed without a restart.
pub fn graph_native_enabled() -> bool {
    matches!(
        std::env::var("SAMYAMA_GRAPH_NATIVE").as_deref().map(str::trim),
        Ok("true" | "1" | "on" | "yes")
    )
}

/// Query engine - high-level interface for executing queries
///
/// Includes an LRU AST cache that eliminates repeated parsing overhead
/// for identical queries. The cache is keyed by whitespace-normalized
/// query strings and evicts least-recently-used entries when full.
pub struct QueryEngine {
    /// Parsed AST cache: normalized query string -> Query AST
    ///
    /// `Arc` so a hit hands out a pointer, not a copy. It held `Query` and
    /// cloned the whole AST under the lock, so every request -- twice, once to
    /// classify the statement and once to run it -- held this one mutex for
    /// a deep copy. At 64 clients that was most of what the server did: the
    /// threads sat in `__psynch_mutexwait` here while only 6 of 16 cores did
    /// work, and the tail latency was the queue (#1672).
    ast_cache: Mutex<LruCache<String, Arc<Query>>>,
    /// Lock-free hit/miss counters
    stats: CacheStats,
    /// Per-query timeout in seconds (0 = no timeout)
    query_timeout_secs: u64,
    /// Log a query that takes longer than this, in milliseconds. `0` disables
    /// the log. See `SLOW_QUERY_MS`.
    slow_query_ms: u64,
    /// Rows a single operator may produce before the query is refused
    /// (0 = unlimited). See `executor::budget`.
    row_budget: u64,
    /// Bytes a single query's intermediate + result buffers may hold before
    /// the query is refused with `MemoryBudgetExceeded` (0 = unlimited, #2276).
    memory_budget: usize,
    /// Server-wide cap across concurrent in-flight queries (#2276).
    memory_pool: Option<Arc<executor::memory_budget::QueryMemoryPool>>,
    /// Result cache: (normalized query, bound params, graph epoch) -> rows (#1153).
    ///
    /// Deliberately **not** consulted by `execute`. A caller opts in by calling
    /// `execute_cached`, so a benchmark cannot measure the cache by accident --
    /// which is the failure mode that turns a cache into a fake speedup in
    /// CH-REGRESS. Opt-in at the call site is a stronger guarantee than a
    /// config flag defaulting to off.
    result_cache: Mutex<LruCache<ResultKey, RecordBatch>>,
    /// Bytes currently held by `result_cache`, kept in step with it under the
    /// same lock. Tracked rather than recomputed: summing every entry on each
    /// insert would walk the whole cache per query.
    result_cache_bytes: Mutex<usize>,
    /// The byte ceiling this engine enforces.
    result_cache_budget: usize,
    /// Hit/miss counters for the result cache, separate from the AST cache's.
    result_stats: CacheStats,
    /// Record each result's plan hash (TRUST-06). See `with_plan_hash`.
    plan_hash: bool,
}

/// What a cached result is keyed on.
///
/// The epoch is the correctness-critical component: any write to the store
/// bumps it (`GraphStore::bump_epoch`), so every entry from before that write
/// is unreachable rather than stale. Coarse on purpose -- a write kills the
/// whole cache -- because the alternative, tracking which labels and edge types
/// a query read, is where caches return a wrong answer that looks right.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ResultKey {
    /// Whitespace-normalized query text, as the AST cache uses.
    query: String,
    /// Bound parameters, canonicalized. Two calls with the same text and
    /// different parameters are different questions.
    params: String,
    /// The store's data epoch at the time the answer was computed.
    epoch: u64,
    /// The store's graph projection generation then (ALGO-05). A query that
    /// runs an algorithm on a projection is answered from that projection, and
    /// a refresh, drop or re-create changes the answer without changing any
    /// data, so the epoch alone would serve the old one.
    projections: u64,
    /// `GraphStore::features`' generation: a `feature.get` answered before
    /// the latest materialization is not served after it (ML-07).
    features: u64,
    /// The signal overlay's generation, or 0 for a query that cannot read it.
    /// Ticks arrive many times a second; a query that reads none of them keeps
    /// its entry.
    signals: u64,
    /// The user-function registry's generation (LANG-10, #1674): an answer
    /// computed before a function was replaced or removed is not served after.
    udf: u64,
    /// The GraphRAG retrieval rules the answer was computed under (#2233), so
    /// one principal's retrieval is never served to another with fewer rules.
    rag_policy: Option<String>,
}

/// Canonical, order-independent rendering of bound parameters.
///
/// A `HashMap` iterates in an arbitrary order that changes per process, so
/// formatting it directly would give the same parameters two different keys
/// and silently halve the hit rate.
fn canonical_params(params: &std::collections::HashMap<String, crate::graph::PropertyValue>) -> String {
    if params.is_empty() {
        return String::new();
    }
    let mut pairs: Vec<(&String, &crate::graph::PropertyValue)> = params.iter().collect();
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    pairs.iter().map(|(k, v)| format!("{k}={v:?}")).collect::<Vec<_>>().join("\u{1f}")
}

/// A query slower than this is logged at `warn`. Overridable with
/// `SLOW_QUERY_MS`; `0` switches the log off.
///
/// 1000 ms because PERF-19 puts the agent-loop budget at a p95 of 500 ms and a
/// p99 of 2 s: a query past a second is already outside the band the product
/// promises, and one that nobody can see is one nobody fixes (REL-10).
const DEFAULT_SLOW_QUERY_MS: u64 = 1000;

/// What `execute_streaming_with_params` returns once the last row has been
/// handed over: the rows themselves are already gone, to the sink.
#[derive(Debug, Clone)]
pub struct StreamedResult {
    /// Output columns, in order.
    pub columns: Vec<String>,
    /// Rows handed to the sink.
    pub rows: usize,
    /// The plan's structural hash, when the engine records one (TRUST-06).
    pub plan_hash: Option<u64>,
}

/// `SAMYAMA_QUERY_TIMEOUT` in seconds, 120 unless set. `0` is no limit.
pub(crate) fn configured_timeout_secs() -> u64 {
    std::env::var("SAMYAMA_QUERY_TIMEOUT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(120)
}

/// The shorter of a server timeout of `server_secs` (0 is none) and `time_limit`.
fn limit_from(
    server_secs: u64,
    time_limit: Option<std::time::Duration>,
) -> Option<std::time::Duration> {
    let server = (server_secs > 0).then(|| std::time::Duration::from_secs(server_secs));
    match (server, time_limit) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The deadline of a statement that starts now, under a server timeout of
/// `server_secs` and a tenant's `time_limit`: the shorter of the two (#1593).
pub(crate) fn deadline_from(
    server_secs: u64,
    time_limit: Option<std::time::Duration>,
) -> Option<crate::clock::Instant> {
    Some(crate::clock::Instant::now() + limit_from(server_secs, time_limit)?)
}

impl QueryEngine {
    /// Create a new query engine with the default cache capacity (1024 entries)
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_CACHE_CAPACITY)
    }

    /// Create a new query engine with a specific cache capacity
    pub fn with_capacity(capacity: usize) -> Self {
        let cap = NonZeroUsize::new(capacity.max(1)).unwrap_or(NonZeroUsize::MIN);
        Self {
            ast_cache: Mutex::new(LruCache::new(cap)),
            stats: CacheStats::new(),
            query_timeout_secs: configured_timeout_secs(),
            slow_query_ms: std::env::var("SLOW_QUERY_MS")
                .ok().and_then(|s| s.parse().ok()).unwrap_or(DEFAULT_SLOW_QUERY_MS),
            row_budget: executor::budget::configured_budget(),
            memory_budget: executor::memory_budget::configured_query_memory_budget(),
            memory_pool: executor::memory_budget::process_pool(),
            result_cache: Mutex::new(LruCache::new(cap)),
            result_cache_bytes: Mutex::new(0),
            result_cache_budget: std::env::var("SAMYAMA_RESULT_CACHE_BYTES")
                .ok().and_then(|v| v.parse().ok())
                .unwrap_or(DEFAULT_RESULT_CACHE_BYTES),
            result_stats: CacheStats::new(),
            plan_hash: false,
        }
    }

    /// Log a query that ran past `slow_query_ms`.
    ///
    /// The **query text** is in the line, not just a duration. A slow-query
    /// log that says "a query took 4.2 s" tells an operator that something is
    /// wrong and nothing about what; the text is the only part they can act on
    /// without us (REL-10).
    /// Record one executed query: the metric always, the log if it was slow.
    ///
    /// Both from one place, because a metric and a log that count different
    /// things are two numbers an operator trusts neither of. `slow` here is
    /// whatever `SLOW_QUERY_MS` decided, so tuning that threshold moves the
    /// log and the dashboard together.
    fn log_if_slow(
        &self,
        query_str: &str,
        elapsed: std::time::Duration,
        rows: usize,
        succeeded: bool,
        is_write: bool,
    ) {
        // Every statement ends here, run or refused, so its USDT probe does
        // too (#2219).
        crate::usdt::query_done(query_str, elapsed, rows, !succeeded, is_write);
        let ms = elapsed.as_millis() as u64;
        let slow = self.slow_query_ms != 0 && ms >= self.slow_query_ms;

        // Unconditional, and before the early return below. The latency of
        // every query was already measured and thrown away unless it crossed
        // the threshold, so `/metrics` could say how large the graph was and
        // not whether anything had got slower (REL-10).
        crate::query::metrics::record_query(elapsed, slow, !succeeded);

        if !slow {
            return;
        }
        // Kept as well as logged, so `/api/slowlog` can answer what the log
        // line says without access to the server's stderr (#2079).
        crate::query::slowlog::record(query_str, ms, self.slow_query_ms, rows, !succeeded);
        // Truncated: a generated query can be megabytes, and a log line that
        // fills the disk is its own outage.
        let text: String = query_str.chars().take(512).collect();
        tracing::warn!(
            elapsed_ms = ms,
            rows,
            threshold_ms = self.slow_query_ms,
            failed = !succeeded,
            is_write,
            // Groups repeats of one statement without reading 512 characters
            // of each, and survives the truncation above (#2076).
            query_hash = %query_hash(query_str),
            query = %text,
            "slow query"
        );
    }

    /// Log a query slower than `ms`; `0` switches the log off.
    ///
    /// The environment variable supplies the default. This exists so a caller
    /// -- a test, or an embedding application with its own idea of slow -- can
    /// set it without touching process-wide state, which is both racy across
    /// threads and, in recent Rust, unsafe.
    pub fn with_slow_query_ms(mut self, ms: u64) -> Self {
        self.slow_query_ms = ms;
        self
    }

    /// Set the per-operator row budget; `0` disables enforcement entirely.
    ///
    /// Present so a caller that knows its query is legitimately enormous can
    /// raise the bound for that engine, rather than having to unset a
    /// process-wide environment variable and lose the guard everywhere.
    pub fn with_row_budget(mut self, rows: u64) -> Self {
        self.row_budget = rows;
        self
    }

    /// Record the structural hash of the plan behind every result
    /// (`RecordBatch::plan_hash`, TRUST-06). Off by default, for the cost
    /// `QueryExecutor::with_plan_hash` describes; the HTTP server, which
    /// reports provenance, turns it on.
    pub fn with_plan_hash(mut self, on: bool) -> Self {
        self.plan_hash = on;
        self
    }

    /// The per-operator row budget in force.
    pub fn row_budget(&self) -> u64 {
        self.row_budget
    }

    /// Set the per-query memory budget in bytes (`0` disables enforcement) (#2276).
    ///
    /// A query exceeding `bytes` in intermediate or result buffers is refused
    /// with `Samyama.ClientError.Statement.MemoryBudgetExceeded`.
    pub fn with_memory_budget(mut self, bytes: usize) -> Self {
        self.memory_budget = bytes;
        self
    }

    /// The per-query memory budget in force (`0` = unlimited) (#2276).
    pub fn memory_budget(&self) -> usize {
        self.memory_budget
    }

    /// Set a ceiling on the combined memory of this engine's concurrent
    /// queries (`0` disables the pool) (#2276).
    ///
    /// The pool is this engine's own. Engines built without this call share
    /// one pool per process, from `SAMYAMA_IN_FLIGHT_QUERY_MEMORY_CAP`.
    pub fn with_in_flight_memory_cap(mut self, bytes: usize) -> Self {
        self.memory_pool = (bytes > 0)
            .then(|| Arc::new(executor::memory_budget::QueryMemoryPool::new(bytes)));
        self
    }

    /// Share an explicit [`QueryMemoryPool`] across multiple `QueryEngine` instances (#2276).
    pub fn with_memory_pool(
        mut self,
        pool: Arc<executor::memory_budget::QueryMemoryPool>,
    ) -> Self {
        self.memory_pool = (pool.cap() > 0).then_some(pool);
        self
    }

    /// The server-wide in-flight query memory cap in force (`0` = unlimited) (#2276).
    pub fn in_flight_memory_cap(&self) -> usize {
        self.memory_pool.as_ref().map_or(0, |p| p.cap())
    }

    /// Return a reference to the cache statistics (hits/misses).
    pub fn cache_stats(&self) -> &CacheStats {
        &self.stats
    }

    /// Return the current number of entries in the cache.
    pub fn cache_len(&self) -> usize {
        self.ast_cache.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    /// Parse with caching — normalizes whitespace for cache hits.
    ///
    /// Returns the shared AST. The lock is held for the lookup and the LRU
    /// promotion only; a caller that needs to change the query copies it
    /// after the lock is gone (#1672).
    fn cached_parse(&self, query_str: &str) -> Result<Arc<Query>, Box<dyn std::error::Error>> {
        // A stage of the request's trace (#2077): debug, so it costs nothing
        // unless trace export is on.
        let span = tracing::debug_span!("samyama.query.parse", cache_hit = tracing::field::Empty);
        let _parse = span.enter();
        let normalized = query_str.split_whitespace().collect::<Vec<_>>().join(" ");

        // Check cache (LruCache::get promotes to most-recently-used)
        let hit = self
            .ast_cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&normalized)
            .cloned();
        span.record("cache_hit", hit.is_some());
        if let Some(cached) = hit {
            self.stats.record_hit();
            return Ok(cached);
        }

        self.stats.record_miss();

        // Parse and cache (LRU evicts automatically when full)
        // Annotated here as well as after execution. Semantic checks -- an
        // unbound variable, an unknown function -- are raised by the parser,
        // so half the errors a user sees never reach the executor and a hook
        // on execution alone missed exactly those. `pest`'s own grammar errors
        // already carry a caret and are left alone.
        let query = Arc::new(parse_query(query_str).map_err(|e| with_span(Box::new(e), query_str))?);
        self.ast_cache.lock().unwrap_or_else(|p| p.into_inner()).put(normalized, Arc::clone(&query));
        Ok(query)
    }

    /// `cached_parse` for a statement about to run: one that does not parse is
    /// a failed query and is counted as one (#2080).
    ///
    /// The parse ran before the timer and before `log_if_slow`, so a syntax
    /// error left `samyama_queries_total` and `samyama_queries_failed_total`
    /// where they were -- a client sending nothing but broken statements showed
    /// a clean failure rate. `statement_is_write` keeps the uncounted form: it
    /// classifies, and the run that follows it is the one that counts.
    fn parse_to_run(&self, query_str: &str) -> Result<Arc<Query>, Box<dyn std::error::Error>> {
        let started = crate::clock::Instant::now();
        self.cached_parse(query_str).inspect_err(|_| {
            self.log_if_slow(query_str, started.elapsed(), 0, false, false);
        })
    }

    /// Whether this statement can change the graph, answered by the parser.
    ///
    /// The servers each matched strings against the query text to decide which
    /// executor to use, and the two lists disagreed (#1111). The AST already knows,
    /// and `cached_parse` means asking it costs a cache lookup on the second and
    /// later sight of a statement — the same parse the execute call is about to do.
    ///
    /// A statement that does not parse is not classified here. The caller gets the
    /// parse error, which is the same error it would have got a beat later.
    pub fn statement_is_write(
        &self,
        query_str: &str,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        Ok(self.cached_parse(query_str)?.is_write())
    }

    /// Does the statement write more than graph data: a schema change, or a
    /// procedure that writes ([`ast::Query::writes_beyond_data`])? Such a
    /// write is not undone by a checkpoint's `rollback_to`.
    pub fn statement_writes_beyond_data(
        &self,
        query_str: &str,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        Ok(self.cached_parse(query_str)?.writes_beyond_data())
    }

    /// Parse and execute a read-only Cypher query (MATCH, RETURN, etc.)
    pub fn execute(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
    ) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        self.execute_with_params(query_str, store, &BoundParams::new())
    }

    /// The same read path, read under `dialect`'s defaults.
    ///
    /// Two defaults differ between openCypher and ISO GQL -- the path mode of an
    /// unprefixed variable-length pattern, and what a bare `*` abbreviates -- and
    /// changing either unconditionally would change the answer to every query a user
    /// already has. So the reading is chosen per statement. `Dialect::Cypher` is
    /// exactly `execute`: the rewrite is a no-op by construction, because the parser
    /// already fills in the openCypher defaults.
    pub fn execute_with_dialect(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
        dialect: crate::query::ast::Dialect,
    ) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        self.execute_with_params_and_dialect(query_str, store, &BoundParams::new(), dialect)
    }

    /// The same read path with the caller's parameters **bound** (#1463).
    ///
    /// The values reach the executor as bindings, never as text: nothing on
    /// this path concatenates a value into the query, so a value cannot become
    /// syntax. `execute` is this method with an empty map.
    pub fn execute_with_params(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
        params: &BoundParams,
    ) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        self.execute_with_params_within(query_str, store, params, None)
    }

    /// `execute_with_params` under the tenant's own time limit as well as the
    /// server's: whichever is shorter (#1593). `None` is the server's alone.
    pub fn execute_with_params_within(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
        params: &BoundParams,
        time_limit: Option<std::time::Duration>,
    ) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        self.execute_within_with_dialect(
            query_str, store, params, time_limit, crate::query::ast::Dialect::Cypher)
    }

    /// `execute_with_params`, under a chosen dialect (#1642, #1644).
    pub fn execute_with_params_and_dialect(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
        params: &BoundParams,
        dialect: crate::query::ast::Dialect,
    ) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        self.execute_within_with_dialect(query_str, store, params, None, dialect)
    }

    /// The one read path the others delegate to: parameters, an optional tenant time
    /// limit, and the dialect the statement is read under.
    ///
    /// The dialect rewrite happens **after** the parse cache, on the owned clone the
    /// cache hands back, so a statement read one way never poisons the entry for the
    /// other. `Dialect::Cypher` rewrites nothing by construction.
    pub fn execute_within_with_dialect(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
        params: &BoundParams,
        time_limit: Option<std::time::Duration>,
        dialect: crate::query::ast::Dialect,
    ) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        self.execute_read(query_str, store, params, time_limit, dialect, None)
    }

    /// A read confined to a named subgraph (#337): the query sees only the
    /// view's nodes and the relationships between them.
    ///
    /// The scope is enforced by the plan's operators -- see
    /// [`executor::QueryPlanner::with_subgraph`] -- so the query text is run
    /// as written. A write is refused, as is anything the operators cannot
    /// confine.
    pub fn execute_in_subgraph(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
        params: &BoundParams,
        time_limit: Option<std::time::Duration>,
        subgraph: &executor::operator::SubgraphScopeRef,
    ) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        self.execute_read(
            query_str,
            store,
            params,
            time_limit,
            crate::query::ast::Dialect::Cypher,
            Some(subgraph),
        )
    }

    fn execute_read(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
        params: &BoundParams,
        time_limit: Option<std::time::Duration>,
        dialect: crate::query::ast::Dialect,
        subgraph: Option<&executor::operator::SubgraphScopeRef>,
    ) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        // `|`, not `||`: the sampler counts every query (#2077).
        let traced = crate::usdt::query_start(query_str, false)
            | executor::operator_trace::sample();
        let _in_flight = crate::query::metrics::in_flight();
        let parse_started = crate::clock::Instant::now();
        let mut query = self.parse_to_run(query_str)?;
        // Only a non-Cypher dialect rewrites the AST, so only that pays for a
        // private copy; the shared one is never modified.
        if dialect != crate::query::ast::Dialect::Cypher {
            let mut own = (*query).clone();
            crate::query::dialect::apply(&mut own, dialect).map_err(|e| {
                // Refused before it ran, like a parse error, and counted as one.
                self.log_if_slow(query_str, parse_started.elapsed(), 0, false, false);
                with_span(
                    Box::new(crate::query::ParseError::Coded {
                        code: e.code(),
                        message: e.to_string(),
                    }),
                    query_str,
                )
            })?;
            query = Arc::new(own);
        }

        let deadline = self.deadline(time_limit);
        // Both sides of this: the span on the error (#1358) and the timing
        // for the slow-query log. Taking either alone would silently revert
        // the other -- two correct fixes at one call site.
        let started = crate::clock::Instant::now();
        let mut min_hint = 0usize;
        let outcome = loop {
            let attempt = tracing::debug_span!("samyama.query.execute").in_scope(|| {
                let _mem_scope = executor::memory_budget::MemoryScope::enter(
                    self.memory_budget,
                    self.memory_pool.as_ref(),
                    min_hint,
                    deadline,
                )?;
                let mut executor = if let Some(scope) = subgraph {
                    QueryExecutor::with_planner(
                        store,
                        executor::planner::QueryPlanner::new().with_subgraph(Arc::clone(scope)),
                    )
                } else if graph_native_enabled() {
                    QueryExecutor::with_planner(
                        store,
                        executor::planner::QueryPlanner::with_config(
                            executor::planner::PlannerConfig {
                                graph_native: true,
                                max_candidate_plans: 64,
                            },
                        ),
                    )
                } else {
                    QueryExecutor::new(store)
                };
                if let Some(dl) = deadline {
                    executor = executor.with_deadline(dl);
                }
                executor
                    .with_row_budget(self.row_budget)
                    .with_memory_budget(self.memory_budget)
                    .with_plan_hash(self.plan_hash)
                    .with_step_trace(traced)
                    .with_params(params.clone())
                    .execute(&query)
            });
            // `attempt`'s partial buffers are already dropped here, so nothing
            // is held while the retry waits at admission.
            match attempt.as_ref().err().and_then(|e| {
                executor::memory_budget::contention_retry_hint(e, min_hint)
            }) {
                Some(hint) => min_hint = hint,
                None => break attempt,
            }
        };
        // Logged before the `?`, so a query that ran for two minutes and then
        // failed is in the log. That one is usually the more interesting of
        // the two.
        self.log_if_slow(
            query_str,
            started.elapsed(),
            outcome.as_ref().map(|b| b.records.len()).unwrap_or(0),
            outcome.is_ok(),
            false,
        );
        let result = outcome.map_err(|e| with_span(Box::new(e), query_str))?;

        Ok(result)
    }

    /// Execute a read-only Cypher query in a single instrumented + budgeted
    /// pass, returning a structured [`executor::profile::RepairWitness`]
    /// whenever the query yields `0` rows or trips a row-budget ceiling (#2588).
    pub fn execute_with_repair_witness(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
    ) -> Result<
        (RecordBatch, Option<executor::profile::RepairWitness>),
        (Box<dyn std::error::Error>, Option<executor::profile::RepairWitness>),
    > {
        let _in_flight = crate::query::metrics::in_flight();
        let query = self.parse_to_run(query_str).map_err(|e| (e, None))?;
        let started = crate::clock::Instant::now();
        let outcome = executor::profile::execute_monitored_with_witness(
            &query,
            store,
            self.row_budget,
            self.deadline(None),
        );
        self.log_if_slow(
            query_str,
            started.elapsed(),
            outcome.as_ref().map(|(b, _)| b.records.len()).unwrap_or(0),
            outcome.is_ok(),
            false,
        );
        outcome.map_err(|(e, witness)| (with_span(Box::new(e), query_str), witness))
    }

    /// The read path with rows handed to `sink` while the query is still
    /// running, at most `chunk_rows` per call (API-07, #1393).
    ///
    /// Same planning, parameters, deadline, row budget, slow-query log and
    /// error spans as `execute_with_params` -- that method is this one with a
    /// collecting sink, at the executor level. What differs is that nothing
    /// here holds the result: the rows are the sink's once it is called, and
    /// a sink that returns an error stops the pull at the next batch boundary.
    ///
    /// The result cache is not consulted: a cached answer is by definition
    /// already materialised, and caching a streamed one would mean holding it.
    pub fn execute_streaming_with_params(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
        params: &BoundParams,
        chunk_rows: usize,
        sink: &mut dyn FnMut(&[String], Vec<executor::Record>) -> Result<(), String>,
    ) -> Result<StreamedResult, Box<dyn std::error::Error>> {
        self.execute_streaming_with_params_within(query_str, store, params, chunk_rows, sink, None)
    }

    /// `execute_streaming_with_params` under the tenant's time limit too. See
    /// `execute_with_params_within`.
    pub fn execute_streaming_with_params_within(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
        params: &BoundParams,
        chunk_rows: usize,
        sink: &mut dyn FnMut(&[String], Vec<executor::Record>) -> Result<(), String>,
        time_limit: Option<std::time::Duration>,
    ) -> Result<StreamedResult, Box<dyn std::error::Error>> {
        // `|`, not `||`: the sampler counts every query (#2077).
        let traced = crate::usdt::query_start(query_str, false)
            | executor::operator_trace::sample();
        let _in_flight = crate::query::metrics::in_flight();
        let query = self.parse_to_run(query_str)?;

        let deadline = self.deadline(time_limit);
        let mut executor = if graph_native_enabled() {
            QueryExecutor::with_planner(store, executor::planner::QueryPlanner::with_config(
                executor::planner::PlannerConfig { graph_native: true, max_candidate_plans: 64 }
            ))
        } else {
            QueryExecutor::new(store)
        };
        if let Some(dl) = deadline {
            executor = executor.with_deadline(dl);
        }
        let executor = executor
            .with_row_budget(self.row_budget)
            .with_memory_budget(self.memory_budget)
            .with_plan_hash(self.plan_hash)
            .with_step_trace(traced)
            .with_params(params.clone());

        let started = crate::clock::Instant::now();
        let mut rows = 0usize;
        let mut sent = false;
        let mut min_hint = 0usize;
        let outcome = loop {
            let attempt = tracing::debug_span!("samyama.query.execute").in_scope(|| {
                let _mem_scope = executor::memory_budget::MemoryScope::enter(
                    self.memory_budget,
                    self.memory_pool.as_ref(),
                    min_hint,
                    deadline,
                )?;
                executor.execute_each(&query, chunk_rows, &mut |columns, records| {
                    sent = true;
                    rows += records.len();
                    sink(columns, records).map_err(executor::ExecutionError::RuntimeError)
                })
            });
            // Once the sink has had rows, running again would send them twice.
            match attempt.as_ref().err().filter(|_| !sent).and_then(|e| {
                executor::memory_budget::contention_retry_hint(e, min_hint)
            }) {
                Some(hint) => min_hint = hint,
                None => break attempt,
            }
        }
        .map_err(|e| {
            if let Some(needed) = executor::memory_budget::contention_retry_hint(&e, 0) {
                executor::ExecutionError::Coded {
                    code: error_code::MEMORY_BUDGET_EXCEEDED,
                    message: format!(
                        "streamed query exceeded available in-flight query memory capacity ({needed} bytes requested)"
                    ),
                }
            } else {
                e
            }
        });
        self.log_if_slow(query_str, started.elapsed(), rows, outcome.is_ok(), false);
        let (columns, plan_hash) = outcome.map_err(|e| with_span(Box::new(e), query_str))?;
        Ok(StreamedResult { columns, rows, plan_hash })
    }

    /// Result-cache statistics, separate from the AST cache's.
    pub fn result_cache_stats(&self) -> &CacheStats {
        &self.result_stats
    }

    /// Entries currently held in the result cache.
    pub fn result_cache_len(&self) -> usize {
        self.result_cache.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    /// Execute a read-only query, serving it from the result cache when the
    /// store has not changed since the answer was computed (#1153).
    ///
    /// Returns the rows and whether they came from the cache, so the caller can
    /// say so in the response envelope. A benchmark that reports a cached
    /// latency as engine latency is the failure this second return value
    /// exists to make impossible to do silently.
    ///
    /// Correctness rests on one rule: `GraphStore::epoch()` changes on every
    /// write, and it is part of the key. So an entry is never stale -- it is
    /// unreachable. Nothing here checks whether a write was *relevant* to this
    /// query, deliberately.
    ///
    /// Only the read path has this. `execute_mut` takes `&mut GraphStore` and
    /// is never cached, so a write cannot be served from a cache by mistake.
    pub fn execute_cached(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
    ) -> Result<(RecordBatch, bool), Box<dyn std::error::Error>> {
        self.execute_cached_with_params(query_str, store, &BoundParams::new())
    }

    /// The cached read path with the caller's parameters bound (#1463).
    ///
    /// The bound values are **part of the key**. They have to be: the key is
    /// otherwise the query text, and two requests that differ only in their
    /// parameters have identical text — the second would be served the first
    /// one's answer, which is a wrong answer that looks right.
    pub fn execute_cached_with_params(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
        params: &BoundParams,
    ) -> Result<(RecordBatch, bool), Box<dyn std::error::Error>> {
        self.execute_cached_with_params_within(query_str, store, params, None)
    }

    /// `execute_cached_with_params` under the tenant's time limit too. A hit
    /// costs no time, so the limit applies to a miss only.
    pub fn execute_cached_with_params_within(
        &self,
        query_str: &str,
        store: &crate::graph::GraphStore,
        params: &BoundParams,
        time_limit: Option<std::time::Duration>,
    ) -> Result<(RecordBatch, bool), Box<dyn std::error::Error>> {
        let started = crate::clock::Instant::now();
        let query = self.parse_to_run(query_str)?;
        let mut effective = query.params.clone();
        effective.extend(params.clone());
        let params_key = canonical_params(&effective);
        // `signal.*` is the only way in. A registered procedure is handed the
        // store and may read what it likes, so with one present nothing is
        // assumed.
        let mentions = |text: &str| text.to_ascii_lowercase().contains("signal");
        let reads_signals =
            crate::udf::generation() != 0 || mentions(query_str) || mentions(&params_key);
        let signals_now = || if reads_signals { store.signals.generation() } else { 0 };
        let key = ResultKey {
            query: query_str.split_whitespace().collect::<Vec<_>>().join(" "),
            params: params_key,
            epoch: store.epoch(),
            projections: store.graph_projections.generation(),
            features: store.features.generation(),
            signals: signals_now(),
            udf: crate::udf::generation(),
            rag_policy: executor::rag_policy::active_fingerprint(),
        };

        {
            let mut cache = self.result_cache.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(hit) = cache.get(&key) {
                self.result_stats.record_hit();
                // A hit is a query answered, and it returned before anything
                // was counted: `/metrics` showed fewer queries than were served
                // and a latency histogram of misses only (#2080).
                // Served without running, so its start is reported here, at
                // once before its end (#2219).
                crate::usdt::query_start(query_str, false);
                self.log_if_slow(query_str, started.elapsed(), hit.records.len(), true, false);
                return Ok((hit.clone(), true));
            }
        }
        self.result_stats.record_miss();

        let batch = self.execute_with_params_within(query_str, store, params, time_limit)?;

        // Re-read the epoch rather than reusing the one read above. A write can
        // land while the query runs, and caching the result under the *old*
        // epoch would publish an answer computed partly before it. Storing
        // nothing when the epoch moved is the honest outcome: the answer is
        // still returned, it is just not remembered.
        if store.epoch() == key.epoch
            && store.graph_projections.generation() == key.projections
            && store.features.generation() == key.features
            && signals_now() == key.signals
            && crate::udf::generation() == key.udf
        {
            self.insert_with_budget(key, batch.clone());
        }
        Ok((batch, false))
    }

    /// Bytes the result cache currently holds.
    pub fn result_cache_bytes(&self) -> usize {
        *self
            .result_cache_bytes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    /// The byte ceiling in force for this engine.
    pub fn result_cache_budget(&self) -> usize {
        self.result_cache_budget
    }

    /// Set the result cache's byte ceiling for this engine.
    ///
    /// A method rather than only the environment variable, because the budget
    /// has to be settable per engine: tests run in one process and share it,
    /// so an env var would make them fight over a global.
    pub fn with_result_cache_budget(mut self, bytes: usize) -> Self {
        self.result_cache_budget = bytes;
        self
    }

    /// Insert under the byte budget, evicting least-recently-used entries until
    /// the total fits.
    ///
    /// A single answer larger than the whole budget is **not cached at all**
    /// rather than evicting everything to make room for it. Admitting it would
    /// flush a warm cache to hold one result that the next query evicts again,
    /// which is worse than not caching it: the memory spike happens *and* the
    /// hit rate drops.
    fn insert_with_budget(&self, key: ResultKey, batch: RecordBatch) {
        let cost = batch.approx_heap_bytes();
        if cost > self.result_cache_budget {
            return;
        }

        let mut cache = self.result_cache.lock().unwrap_or_else(|p| p.into_inner());
        let mut held = self
            .result_cache_bytes
            .lock()
            .unwrap_or_else(|p| p.into_inner());

        // Replacing an existing key returns what it displaced; charge the
        // difference rather than the new entry, or the total drifts up forever.
        if let Some(old) = cache.put(key, batch) {
            *held = held.saturating_sub(old.approx_heap_bytes());
        }
        *held += cost;

        while *held > self.result_cache_budget {
            match cache.pop_lru() {
                Some((_, evicted)) => {
                    *held = held.saturating_sub(evicted.approx_heap_bytes());
                }
                // Nothing left to evict: the accounting and the map disagree,
                // so trust the map and reset rather than spin.
                None => {
                    *held = 0;
                    break;
                }
            }
        }
    }

    /// When a statement started now must stop: the server's
    /// `SAMYAMA_QUERY_TIMEOUT` or the tenant's `max_query_time_ms`, whichever
    /// comes first (#1593). `None` when neither is set.
    ///
    /// The shorter, not the server's alone: a tenant limit is a quota, and a
    /// quota the server's setting could lift would not be one. What made
    /// `SAMYAMA_QUERY_TIMEOUT` unable to raise anything was the shipped tenant
    /// default of 60 s, which every tenant carried whether or not anyone had
    /// set it. That default is now no limit, so the server's timeout governs
    /// until a tenant is given one, and the default tenant's can be set with
    /// `--max-query-time-ms` (#2046).
    fn deadline(&self, time_limit: Option<std::time::Duration>) -> Option<crate::clock::Instant> {
        deadline_from(self.query_timeout_secs, time_limit)
    }

    /// The shorter of the server's `SAMYAMA_QUERY_TIMEOUT` and `time_limit`; `None` when
    /// neither is set. For work that runs beside a query and has to stop when one would.
    pub fn effective_time_limit(
        &self,
        time_limit: Option<std::time::Duration>,
    ) -> Option<std::time::Duration> {
        limit_from(self.query_timeout_secs, time_limit)
    }

    /// Drop every cached result. For tests and for an operator who wants the
    /// memory back; correctness never depends on calling this.
    pub fn clear_result_cache(&self) {
        self.result_cache.lock().unwrap_or_else(|p| p.into_inner()).clear();
        *self
            .result_cache_bytes
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = 0;
    }

    /// Parse and execute a write Cypher query (CREATE, DELETE, SET, etc.)
    /// This method takes a mutable reference to the graph store
    pub fn execute_mut(
        &self,
        query_str: &str,
        store: &mut crate::graph::GraphStore,
        tenant_id: &str,
    ) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        self.execute_mut_with_params(query_str, store, tenant_id, &BoundParams::new())
    }

    /// The write path with the caller's parameters bound (#1463).
    ///
    /// Writes are where interpolation hurts most — a value spliced into a
    /// `CREATE` can close the literal and add a clause — so the write surface
    /// binds on the same terms as the read one. Never cached: `execute_mut`
    /// has no cached form.
    pub fn execute_mut_with_params(
        &self,
        query_str: &str,
        store: &mut crate::graph::GraphStore,
        tenant_id: &str,
        params: &BoundParams,
    ) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        self.execute_mut_with_params_within(query_str, store, tenant_id, params, None)
    }

    /// The write path under the same deadline as reads, the tenant's time
    /// limit included (#1593).
    ///
    /// Writes had no deadline at all, so a runaway `MATCH … SET` held the
    /// writer's lock for as long as it ran. A deadline alone would make that
    /// worse -- a statement stopped halfway, its first rows written -- so the
    /// statement runs through `GraphStore::atomically`: a statement that fails,
    /// by timing out or otherwise, leaves the store as it found it.
    pub fn execute_mut_with_params_within(
        &self,
        query_str: &str,
        store: &mut crate::graph::GraphStore,
        tenant_id: &str,
        params: &BoundParams,
        time_limit: Option<std::time::Duration>,
    ) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        // `|`, not `||`: the sampler counts every query (#2077).
        let traced = crate::usdt::query_start(query_str, true)
            | executor::operator_trace::sample();
        let _in_flight = crate::query::metrics::in_flight();
        let query = self.parse_to_run(query_str)?;
        let deadline = self.deadline(time_limit);

        // Both sides of this: the span on the error (#1358) and the timing
        // for the slow-query log. Taking either alone would silently revert
        // the other -- two correct fixes at one call site.
        let started = crate::clock::Instant::now();
        let execute = tracing::debug_span!("samyama.query.execute");
        let outcome = execute.in_scope(|| store.atomically(|store| {
            let _mem_scope = executor::memory_budget::MemoryScope::enter(
                self.memory_budget,
                self.memory_pool.as_ref(),
                0,
                deadline,
            )?;
            let mut executor =
                MutQueryExecutor::new(store, tenant_id.to_string()).with_params(params.clone());
            if let Some(deadline) = deadline {
                executor = executor.with_deadline(deadline);
            }
            executor
                .with_row_budget(self.row_budget)
                .with_memory_budget(self.memory_budget)
                .with_plan_hash(self.plan_hash)
                .with_step_trace(traced)
                .execute(&query)
        })).map_err(|e| {
            if let Some(needed) = executor::memory_budget::contention_retry_hint(&e, 0) {
                executor::ExecutionError::Coded {
                    code: error_code::MEMORY_BUDGET_EXCEEDED,
                    message: format!(
                        "write query exceeded available in-flight query memory capacity ({needed} bytes requested)"
                    ),
                }
            } else {
                e
            }
        });
        // Logged before the `?`, so a query that ran for two minutes and then
        // failed is in the log. That one is usually the more interesting of
        // the two.
        self.log_if_slow(
            query_str,
            started.elapsed(),
            outcome.as_ref().map(|b| b.records.len()).unwrap_or(0),
            outcome.is_ok(),
            query.is_write(),
        );
        let result = outcome.map_err(|e| with_span(Box::new(e), query_str))?;

        Ok(result)
    }
}

/// A short, stable digest of a statement, for logs (#2076).
///
/// The first 16 hex digits of the SHA-256 of the whitespace-normalised text,
/// the same normalisation the parse cache keys on, so two spellings of one
/// statement that differ only in spacing hash alike. Stable across processes
/// and releases, unlike `DefaultHasher`, so a hash read in one log can be
/// searched for in another.
pub fn query_hash(query_str: &str) -> String {
    use sha2::{Digest, Sha256};
    let normalized = query_str.split_whitespace().collect::<Vec<_>>().join(" ");
    Sha256::digest(normalized.as_bytes())
        .iter()
        .take(8)
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// An error carrying the message it had plus a caret pointing into the query.
///
/// A separate type rather than a field on every error: the span is a property
/// of *this execution of this text*, not of the error value, and the same
/// `ExecutionError` raised from a prepared statement or an internal call has no
/// query text to point into.
#[derive(Debug)]
pub struct SpannedError {
    message: String,
    /// The error as it was before the span was added, so a caller that wants
    /// the bare message or the code can still get at it.
    source: Box<dyn std::error::Error>,
}

impl SpannedError {
    /// The original error.
    pub fn inner(&self) -> &(dyn std::error::Error + 'static) {
        self.source.as_ref()
    }
}

impl std::fmt::Display for SpannedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for SpannedError {}

/// Point an error at the query text, when the message names something findable.
///
/// Returns the error unchanged otherwise. LANG-12 asks for a span on every
/// error; giving one to an error that names nothing would satisfy the count
/// and help nobody, so the ones that cannot be located stay as they are and
/// the measurement stays honest about them.
fn with_span(
    e: Box<dyn std::error::Error>,
    query_str: &str,
) -> Box<dyn std::error::Error> {
    match span::annotate(&e.to_string(), query_str) {
        Some(message) => Box::new(SpannedError { message, source: e }),
        None => e,
    }
}

impl Default for QueryEngine {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{GraphStore, Label};

    #[test]
    fn test_query_engine_creation() {
        let engine = QueryEngine::new();
        drop(engine);
    }

    #[test]
    fn test_end_to_end_simple_query() {
        let mut store = GraphStore::new();

        // Create test data
        let alice = store.create_node("Person");
        if let Some(node) = store.get_node_mut(alice) {
            node.set_property("name", "Alice");
            node.set_property("age", 30i64);
        }

        let bob = store.create_node("Person");
        if let Some(node) = store.get_node_mut(bob) {
            node.set_property("name", "Bob");
            node.set_property("age", 25i64);
        }

        // Execute query
        let engine = QueryEngine::new();
        let result = engine.execute("MATCH (n:Person) RETURN n", &store);

        assert!(result.is_ok());
        let batch = result.unwrap();
        assert_eq!(batch.len(), 2);
        assert_eq!(batch.columns.len(), 1);
        assert_eq!(batch.columns[0], "n");
    }

    #[test]
    fn test_query_with_filter() {
        let mut store = GraphStore::new();

        let alice = store.create_node("Person");
        if let Some(node) = store.get_node_mut(alice) {
            node.set_property("name", "Alice");
            node.set_property("age", 30i64);
        }

        let bob = store.create_node("Person");
        if let Some(node) = store.get_node_mut(bob) {
            node.set_property("name", "Bob");
            node.set_property("age", 25i64);
        }

        let engine = QueryEngine::new();
        let result = engine.execute("MATCH (n:Person) WHERE n.age > 28 RETURN n", &store);

        assert!(result.is_ok());
        let batch = result.unwrap();
        assert_eq!(batch.len(), 1); // Only Alice
    }

    #[test]
    fn test_query_with_limit() {
        let mut store = GraphStore::new();

        for i in 0..10 {
            let node = store.create_node("Person");
            if let Some(n) = store.get_node_mut(node) {
                n.set_property("id", i as i64);
            }
        }

        let engine = QueryEngine::new();
        let result = engine.execute("MATCH (n:Person) RETURN n LIMIT 5", &store);

        assert!(result.is_ok());
        let batch = result.unwrap();
        assert_eq!(batch.len(), 5);
    }

    #[test]
    fn test_query_with_edge_traversal() {
        let mut store = GraphStore::new();

        let alice = store.create_node("Person");
        if let Some(node) = store.get_node_mut(alice) {
            node.set_property("name", "Alice");
        }

        let bob = store.create_node("Person");
        if let Some(node) = store.get_node_mut(bob) {
            node.set_property("name", "Bob");
        }

        store.create_edge(alice, bob, "KNOWS").unwrap();

        let engine = QueryEngine::new();
        let result = engine.execute(
            "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b",
            &store
        );

        assert!(result.is_ok());
        let batch = result.unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch.columns.len(), 2);
    }

    #[test]
    fn test_property_projection() {
        let mut store = GraphStore::new();

        let alice = store.create_node("Person");
        if let Some(node) = store.get_node_mut(alice) {
            node.set_property("name", "Alice");
            node.set_property("age", 30i64);
        }

        let engine = QueryEngine::new();
        let result = engine.execute("MATCH (n:Person) RETURN n.name, n.age", &store);

        assert!(result.is_ok());
        let batch = result.unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch.columns.len(), 2);
        assert_eq!(batch.columns[0], "n.name");
        assert_eq!(batch.columns[1], "n.age");
    }

    // ==================== CREATE TESTS ====================

    #[test]
    fn test_create_single_node() {
        // Test: CREATE (n:Person)
        let mut store = GraphStore::new();
        let engine = QueryEngine::new();

        // Execute CREATE query
        let result = engine.execute_mut(r#"CREATE (n:Person)"#, &mut store, "default");

        assert!(result.is_ok(), "CREATE query should succeed");

        // Verify node was created by querying it
        let query_result = engine.execute("MATCH (n:Person) RETURN n", &store);
        assert!(query_result.is_ok());
        let batch = query_result.unwrap();
        assert_eq!(batch.len(), 1, "Should have created 1 Person node");
    }

    #[test]
    fn test_create_node_with_properties() {
        // Test: CREATE (n:Person {name: "Alice", age: 30})
        let mut store = GraphStore::new();
        let engine = QueryEngine::new();

        // Execute CREATE query with properties
        let result = engine.execute_mut(
            r#"CREATE (n:Person {name: "Alice", age: 30})"#,
            &mut store,
            "default"
        );

        assert!(result.is_ok(), "CREATE query with properties should succeed");

        // Verify node was created with correct properties
        let query_result = engine.execute("MATCH (n:Person) RETURN n.name, n.age", &store);
        assert!(query_result.is_ok());
        let batch = query_result.unwrap();
        assert_eq!(batch.len(), 1, "Should have created 1 Person node");
    }

    #[test]
    fn test_create_multiple_nodes() {
        // Test multiple CREATE operations
        let mut store = GraphStore::new();
        let engine = QueryEngine::new();

        // Create first node
        let result1 = engine.execute_mut(r#"CREATE (a:Person {name: "Alice"})"#, &mut store, "default");
        assert!(result1.is_ok());

        // Create second node
        let result2 = engine.execute_mut(r#"CREATE (b:Person {name: "Bob"})"#, &mut store, "default");
        assert!(result2.is_ok());

        // Verify both nodes exist
        let query_result = engine.execute("MATCH (n:Person) RETURN n", &store);
        assert!(query_result.is_ok());
        let batch = query_result.unwrap();
        assert_eq!(batch.len(), 2, "Should have created 2 Person nodes");
    }

    #[test]
    fn test_create_returns_error_on_readonly_executor() {
        // Test that using read-only executor for CREATE fails
        let store = GraphStore::new();
        let engine = QueryEngine::new();

        // Try to execute CREATE with read-only execute() - should fail
        let result = engine.execute(r#"CREATE (n:Person)"#, &store);

        assert!(result.is_err(), "CREATE should fail with read-only executor");
    }

    // ==================== CREATE EDGE TESTS ====================

    #[test]
    fn test_create_edge_simple() {
        // Test: CREATE (a:Person)-[:KNOWS]->(b:Person)
        let mut store = GraphStore::new();
        let engine = QueryEngine::new();

        // Execute CREATE query with edge
        let result = engine.execute_mut(
            r#"CREATE (a:Person {name: "Alice"})-[:KNOWS]->(b:Person {name: "Bob"})"#,
            &mut store,
            "default"
        );

        assert!(result.is_ok(), "CREATE with edge should succeed: {:?}", result.err());

        // Verify nodes were created
        let query_result = engine.execute("MATCH (n:Person) RETURN n", &store);
        assert!(query_result.is_ok());
        let batch = query_result.unwrap();
        assert_eq!(batch.len(), 2, "Should have created 2 Person nodes");

        // Verify edge was created by querying the relationship
        let edge_result = engine.execute(
            "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b",
            &store
        );
        assert!(edge_result.is_ok(), "Edge query should succeed");
        let edge_batch = edge_result.unwrap();
        assert_eq!(edge_batch.len(), 1, "Should have 1 KNOWS relationship");
    }

    #[test]
    fn test_create_edge_with_properties() {
        // Test: CREATE (a:Person)-[:KNOWS {since: 2020}]->(b:Person)
        let mut store = GraphStore::new();
        let engine = QueryEngine::new();

        // Execute CREATE query with edge properties
        let result = engine.execute_mut(
            r#"CREATE (a:Person {name: "Alice"})-[:FRIENDS {since: 2020}]->(b:Person {name: "Bob"})"#,
            &mut store,
            "default"
        );

        assert!(result.is_ok(), "CREATE with edge properties should succeed: {:?}", result.err());

        // Verify edge was created
        let edge_result = engine.execute(
            "MATCH (a:Person)-[r:FRIENDS]->(b:Person) RETURN a, r, b",
            &store
        );
        assert!(edge_result.is_ok(), "Edge query should succeed");
        let edge_batch = edge_result.unwrap();
        assert_eq!(edge_batch.len(), 1, "Should have 1 FRIENDS relationship");
    }

    #[test]
    fn test_create_chain_pattern() {
        // Test: CREATE (a:Person)-[:KNOWS]->(b:Person)-[:LIKES]->(c:Movie)
        let mut store = GraphStore::new();
        let engine = QueryEngine::new();

        // Execute CREATE query with chain of edges
        let result = engine.execute_mut(
            r#"CREATE (a:Person {name: "Alice"})-[:KNOWS]->(b:Person {name: "Bob"})-[:LIKES]->(c:Movie {title: "Matrix"})"#,
            &mut store,
            "default"
        );

        assert!(result.is_ok(), "CREATE chain should succeed: {:?}", result.err());

        // Verify 2 Person nodes and 1 Movie node created
        let person_result = engine.execute("MATCH (n:Person) RETURN n", &store);
        assert!(person_result.is_ok());
        assert_eq!(person_result.unwrap().len(), 2, "Should have 2 Person nodes");

        let movie_result = engine.execute("MATCH (n:Movie) RETURN n", &store);
        assert!(movie_result.is_ok());
        assert_eq!(movie_result.unwrap().len(), 1, "Should have 1 Movie node");

        // Verify both edges were created
        let knows_result = engine.execute(
            "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b",
            &store
        );
        assert!(knows_result.is_ok());
        assert_eq!(knows_result.unwrap().len(), 1, "Should have 1 KNOWS relationship");

        let likes_result = engine.execute(
            "MATCH (a:Person)-[:LIKES]->(b:Movie) RETURN a, b",
            &store
        );
        assert!(likes_result.is_ok());
        assert_eq!(likes_result.unwrap().len(), 1, "Should have 1 LIKES relationship");
    }

    #[test]
    fn test_cache_hit_miss_tracking() {
        let store = GraphStore::new();
        let engine = QueryEngine::new();

        // First execution — cache miss
        let _ = engine.execute("MATCH (n:Person) RETURN n", &store);
        assert_eq!(engine.cache_stats().hits(), 0);
        assert_eq!(engine.cache_stats().misses(), 1);
        assert_eq!(engine.cache_len(), 1);

        // Second identical query — cache hit
        let _ = engine.execute("MATCH (n:Person) RETURN n", &store);
        assert_eq!(engine.cache_stats().hits(), 1);
        assert_eq!(engine.cache_stats().misses(), 1);

        // Different query — cache miss
        let _ = engine.execute("MATCH (n:Movie) RETURN n", &store);
        assert_eq!(engine.cache_stats().hits(), 1);
        assert_eq!(engine.cache_stats().misses(), 2);
        assert_eq!(engine.cache_len(), 2);

        // Whitespace-normalized hit
        let _ = engine.execute("MATCH  (n:Person)  RETURN  n", &store);
        assert_eq!(engine.cache_stats().hits(), 2);
        assert_eq!(engine.cache_stats().misses(), 2);
    }

    #[test]
    fn test_lru_eviction() {
        let store = GraphStore::new();
        let engine = QueryEngine::with_capacity(2);

        // Fill cache to capacity
        let _ = engine.execute("MATCH (a:Person) RETURN a", &store);
        let _ = engine.execute("MATCH (b:Movie) RETURN b", &store);
        assert_eq!(engine.cache_len(), 2);

        // Third distinct query should evict the LRU entry
        let _ = engine.execute("MATCH (c:Company) RETURN c", &store);
        assert_eq!(engine.cache_len(), 2); // Still 2, not 3

        // The first query should have been evicted (was LRU)
        let _ = engine.execute("MATCH (a:Person) RETURN a", &store);
        // If evicted: miss count goes up; if still cached: hit count goes up
        // We had 3 misses so far, this should be a 4th miss
        assert_eq!(engine.cache_stats().misses(), 4);
    }
}

#[cfg(test)]
#[path = "mod_cov_tests.rs"]
mod cov_tests;

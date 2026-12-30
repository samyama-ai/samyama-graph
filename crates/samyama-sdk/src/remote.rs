//! RemoteClient — network client for a running Samyama server
//!
//! Connects via HTTP to the Samyama HTTP API.

use std::time::Duration;

use async_trait::async_trait;
use reqwest::Client;

use crate::client::SamyamaClient;
use crate::error::{SamyamaError, SamyamaResult};
use crate::models::{ExportFormat, QueryResult, ServerStatus};

/// How a `RemoteClient` treats the network (API-06).
///
/// Every value here has a default, and the defaults are the point: a client
/// built with `RemoteClient::new` used `Client::new()`, which sets **no request
/// timeout at all**. A server that accepts a connection and then stops talking
/// hangs the caller until the process is killed, and an agent loop or a web
/// request has no way to recover from that (samyama-graph#1326).
#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    /// Deadline for a whole request, including the body. `None` waits forever,
    /// which is what this type exists to stop being the default.
    pub timeout: Option<Duration>,
    /// Deadline for establishing the TCP connection. Separate from `timeout`
    /// because an unreachable host and a slow query are different failures and
    /// a caller usually wants a much shorter bound on the first.
    pub connect_timeout: Option<Duration>,
    /// How long an idle pooled connection is kept.
    pub pool_idle_timeout: Option<Duration>,
    /// Idle connections kept per host.
    pub pool_max_idle_per_host: usize,
    /// How many times a *retryable* failure is retried. Zero disables retry.
    ///
    /// A connection failure is retryable for every request. A timeout is
    /// retryable for requests that cannot write (`query_readonly`, streaming
    /// reads, `nlq`, `status`) and for a write that carries an idempotency key
    /// (see [`RemoteClient::with_idempotency_keys`]): the server answers
    /// a repeated key with the first reply, so the retry cannot apply the
    /// write twice (#2176). A write without a key that timed out may already
    /// have been applied, so it is reported as [`SamyamaError::Timeout`]
    /// rather than sent again (#2175).
    pub max_retries: u32,
    /// Delay before the first retry; doubled each attempt.
    ///
    /// Constant-delay retry is deliberately not what this does: it is what
    /// turns one slow server into a thundering herd of clients all waking at
    /// the same moment.
    pub retry_base_delay: Duration,
}

impl Default for ConnectionConfig {
    fn default() -> Self {
        Self {
            timeout: Some(Duration::from_secs(30)),
            connect_timeout: Some(Duration::from_secs(5)),
            pool_idle_timeout: Some(Duration::from_secs(90)),
            pool_max_idle_per_host: 8,
            max_retries: 2,
            retry_base_delay: Duration::from_millis(100),
        }
    }
}

/// Network client that connects to a running Samyama server.
///
/// Uses HTTP transport for `/api/query` and `/api/status` endpoints.
pub struct RemoteClient {
    http_base_url: String,
    http_client: Client,
    config: ConnectionConfig,
    // On the client rather than in `ConnectionConfig`: a new public field
    // there would break every caller that builds the struct with a literal.
    idempotency_keys: bool,
    bearer_token: Option<String>,
}

impl RemoteClient {
    /// Create a new RemoteClient connecting to the given HTTP base URL.
    ///
    /// Uses [`ConnectionConfig::default`], which sets a 30 s request timeout.
    ///
    /// # Example
    /// ```no_run
    /// # use samyama_sdk::RemoteClient;
    /// let client = RemoteClient::new("http://localhost:8080");
    /// ```
    pub fn new(http_base_url: &str) -> Self {
        Self::with_config(http_base_url, ConnectionConfig::default())
    }

    /// Create a client with explicit connection settings.
    ///
    /// # Example
    /// ```no_run
    /// # use samyama_sdk::{RemoteClient, ConnectionConfig};
    /// # use std::time::Duration;
    /// let client = RemoteClient::with_config(
    ///     "http://localhost:8080",
    ///     ConnectionConfig { timeout: Some(Duration::from_secs(5)), ..Default::default() },
    /// );
    /// ```
    pub fn with_config(http_base_url: &str, config: ConnectionConfig) -> Self {
        let mut builder = Client::builder()
            .pool_max_idle_per_host(config.pool_max_idle_per_host);
        if let Some(t) = config.timeout {
            builder = builder.timeout(t);
        }
        if let Some(t) = config.connect_timeout {
            builder = builder.connect_timeout(t);
        }
        if let Some(t) = config.pool_idle_timeout {
            builder = builder.pool_idle_timeout(t);
        }
        // `build` fails only on a bad TLS backend, which is a programming error
        // here rather than a runtime condition; falling back to a default
        // client would silently drop the timeout this type exists to set.
        let http_client = builder.build().unwrap_or_else(|e| {
            panic!("could not build HTTP client: {e}")
        });
        Self {
            http_base_url: http_base_url.trim_end_matches('/').to_string(),
            http_client,
            config,
            idempotency_keys: true,
            bearer_token: None,
        }
    }

    /// Attach a bearer token (`Authorization: Bearer <token>`) to every HTTP
    /// request sent by this client (#2292). Passing an empty string clears any
    /// previously configured token.
    pub fn with_bearer_token(mut self, token: impl Into<String>) -> Self {
        let t = token.into();
        self.bearer_token = if t.is_empty() { None } else { Some(t) };
        self
    }

    /// Whether a bearer token is configured on this client.
    pub fn has_bearer_token(&self) -> bool {
        self.bearer_token.is_some()
    }

    /// Send every write with an `Idempotency-Key` of its own (#2176), made
    /// once per call and reused on each retry of it, so that a write whose
    /// reply timed out can be sent again and still be applied once.
    ///
    /// On by default. Turn it off for a server older than #2176: such a
    /// server ignores the header, so a retried write would run twice. With it
    /// off, writes carry no key and a write that times out is sent once and
    /// reported as [`SamyamaError::Timeout`] (#2175).
    /// [`RemoteClient::query_with_idempotency_key`] sends its key either way.
    ///
    /// ```no_run
    /// # use samyama_sdk::RemoteClient;
    /// let client = RemoteClient::new("http://localhost:8080").with_idempotency_keys(false);
    /// ```
    pub fn with_idempotency_keys(mut self, on: bool) -> Self {
        self.idempotency_keys = on;
        self
    }

    /// Whether writes carry an idempotency key; see
    /// [`with_idempotency_keys`](Self::with_idempotency_keys).
    pub fn idempotency_keys(&self) -> bool {
        self.idempotency_keys
    }

    /// `GET path` on the server: the status code and the body as text, whatever
    /// the code. For a caller that reads an endpoint the SDK has no model for,
    /// and for whom a 404 is an answer rather than an error.
    pub async fn get_raw(&self, path: &str) -> SamyamaResult<(u16, String)> {
        let url = format!("{}{path}", self.http_base_url);
        let response = self.send_with_retry(Replay::Safe, || self.http_client.get(&url)).await?;
        let code = response.status().as_u16();
        Ok((code, response.text().await?))
    }

    /// The settings this client was built with.
    pub fn config(&self) -> &ConnectionConfig {
        &self.config
    }

    /// Is this failure worth retrying?
    ///
    /// A connection failure always: the request never reached the server, so
    /// sending it again cannot apply it twice. A timeout only when `replay` is
    /// [`Replay::Safe`]: a timed-out request may already have been executed,
    /// and repeating a write the server has applied, without a key for the
    /// server to recognise it by, is how one `CREATE` became three with the
    /// default settings (#2175).
    ///
    /// A 4xx is the server answering, and retrying it repeats a request the
    /// server has already refused; a 5xx may have had an effect, so neither is
    /// retried.
    fn is_retryable(err: &reqwest::Error, replay: Replay) -> bool {
        err.is_connect() || (replay == Replay::Safe && err.is_timeout())
    }

    /// Send with retry and exponential backoff, attaching the configured bearer
    /// token (if any) on every attempt.
    async fn send_with_retry(
        &self,
        replay: Replay,
        make: impl Fn() -> reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, reqwest::Error> {
        let mut delay = self.config.retry_base_delay;
        let mut attempt = 0;
        loop {
            let mut req = make();
            if let Some(token) = &self.bearer_token {
                req = req.bearer_auth(token);
            }
            match req.send().await {
                Ok(r) => return Ok(r),
                Err(e) if attempt < self.config.max_retries && Self::is_retryable(&e, replay) => {
                    tokio::time::sleep(delay).await;
                    delay *= 2;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Run a query, giving up if `cancel` resolves first.
    ///
    /// A timeout bounds how long a request may take; cancellation is the
    /// caller deciding it no longer wants the answer — a user closing a tab, an
    /// agent abandoning a branch, a shutdown signal. They are different
    /// questions and a deadline cannot express the second, which is why this
    /// exists alongside [`ConnectionConfig::timeout`].
    ///
    /// Dropping the returned future also cancels the request; this is the
    /// version that says so in the type, and that composes with a token or a
    /// channel the caller already has.
    ///
    /// # Example
    /// ```no_run
    /// # use samyama_sdk::RemoteClient;
    /// # async fn f(client: RemoteClient, mut stop: tokio::sync::oneshot::Receiver<()>) {
    /// let result = client.query_cancellable("default", "MATCH (n) RETURN n", async {
    ///     let _ = (&mut stop).await;
    /// }).await;
    /// # }
    /// ```
    pub async fn query_cancellable(
        &self,
        graph: &str,
        cypher: &str,
        cancel: impl std::future::Future<Output = ()>,
    ) -> SamyamaResult<QueryResult> {
        tokio::select! {
            // Biased towards the request so that an already-resolved
            // cancellation does not beat a response that is also ready, which
            // would report a completed query as cancelled.
            biased;
            r = self.post_query(graph, cypher) => r,
            _ = cancel => Err(SamyamaError::ConnectionError(
                "request cancelled by the caller".to_string()
            )),
        }
    }

    /// Translate a natural-language question into Cypher (`POST /api/nlq`, #438).
    ///
    /// Returns the generated query; it does **not** run it. The server keeps
    /// translation side-effect free and leaves execution to the caller, so a
    /// caller that wants results passes the returned Cypher to
    /// [`SamyamaClient::query_readonly`]. The server refuses any generated
    /// query that contains a write operation before it is returned.
    ///
    /// The LLM provider is chosen by the server (`NLQ_PROVIDER`), not the
    /// client. A server with no provider configured, or one whose model
    /// produced an unsafe query, answers with an error, which arrives here as
    /// [`SamyamaError::QueryError`] carrying the server's message.
    ///
    /// # Example
    /// ```no_run
    /// # use samyama_sdk::{RemoteClient, SamyamaClient};
    /// # async fn f(client: RemoteClient) -> samyama_sdk::SamyamaResult<()> {
    /// let cypher = client.nlq("Who does Alice know?").await?;
    /// let result = client.query_readonly("default", &cypher).await?;
    /// # Ok(()) }
    /// ```
    pub async fn nlq(&self, question: &str) -> SamyamaResult<String> {
        let url = format!("{}/api/nlq", self.http_base_url);
        let body = serde_json::json!({ "question": question });

        // Translation has no side effects on the server, so a timeout is
        // retried as well as a connection failure.
        let response = self
            .send_with_retry(Replay::Safe, || self.http_client.post(&url).json(&body))
            .await?;

        let status = response.status();
        let payload: serde_json::Value = response.json().await
            .unwrap_or_else(|_| serde_json::json!({"error": "Unknown error"}));
        if status.is_success() {
            payload.get("cypher")
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .ok_or_else(|| SamyamaError::ProtocolError(
                    "/api/nlq response has no `cypher` string".to_string()
                ))
        } else {
            let msg = payload.get("error")
                .and_then(|v| v.as_str())
                .unwrap_or("Unknown error")
                .to_string();
            Err(SamyamaError::QueryError(msg))
        }
    }

    /// The node holding an external key under a unique constraint (#542).
    ///
    /// The remote counterpart of `EmbeddedClient::find_node_by_unique`, sent
    /// as one read-only query with the key **bound** as a parameter, never
    /// spliced into the text:
    ///
    /// ```text
    /// MATCH (n:`Label` {`property`: $key}) RETURN id(n) AS id LIMIT 2
    /// ```
    ///
    /// The server answers it from the index the constraint creates. Unlike
    /// the embedded call it does not check that the constraint exists -- that
    /// would be a second round trip per key -- so without one the server plans
    /// a label scan. Two matching nodes are an error either way.
    ///
    /// The key must be a string, integer, float or boolean: the types a JSON
    /// parameter carries exactly.
    pub async fn find_node_by_unique(
        &self,
        graph: &str,
        label: &str,
        property: &str,
        value: impl Into<samyama::graph::PropertyValue>,
    ) -> SamyamaResult<Option<samyama::graph::NodeId>> {
        use samyama::graph::PropertyValue;
        let value = value.into();
        if !matches!(
            value,
            PropertyValue::String(_)
                | PropertyValue::Integer(_)
                | PropertyValue::Float(_)
                | PropertyValue::Boolean(_)
        ) {
            return Err(SamyamaError::QueryError(format!(
                "a {} key cannot be sent as a query parameter exactly",
                value.type_name()
            )));
        }
        let quote = |name: &str| format!("`{}`", name.replace('`', "``"));
        let cypher = format!(
            "MATCH (n:{} {{{}: $key}}) RETURN id(n) AS id LIMIT 2",
            quote(label),
            quote(property)
        );
        let params = serde_json::json!({ "key": value.to_json() });
        let result = self.post_query_with(graph, &cypher, params, true).await?;
        let ids = result
            .records
            .iter()
            .map(|row| {
                row.first().and_then(|v| v.as_u64()).ok_or_else(|| {
                    SamyamaError::ProtocolError(format!("id(n) came back as {row:?}"))
                })
            })
            .collect::<SamyamaResult<Vec<u64>>>()?;
        match ids.as_slice() {
            [] => Ok(None),
            [id] => Ok(Some(samyama::graph::NodeId::new(*id))),
            _ => Err(SamyamaError::QueryError(format!(
                "more than one :{label} node holds {property} = {value:?}; is there a unique constraint?"
            ))),
        }
    }

    /// Run a read query and receive its rows as they are produced (API-07,
    /// #1632), rather than as one buffered document.
    ///
    /// Sends `Accept: application/x-ndjson`, so the server streams the result
    /// with backpressure: rows are read from the socket as
    /// [`RowStream::next_row`] asks for them, and dropping the stream closes
    /// the connection, which stops the server producing more. Only autocommit
    /// reads stream; the server refuses a write (406), and the request is sent
    /// `read_only`, so a write is refused before it runs.
    ///
    /// [`ConnectionConfig::timeout`] bounds the wait for the response and for
    /// each chunk after it, not the stream as a whole: a large result that
    /// keeps arriving is not cut off at 30 s, and one that stalls is.
    pub async fn query_stream(&self, graph: &str, cypher: &str) -> SamyamaResult<RowStream> {
        let url = format!("{}/api/query", self.http_base_url);
        let body = serde_json::json!({ "query": cypher, "graph": graph, "read_only": true });
        // The client-wide timeout is a deadline for the whole body, which a
        // stream must not have; the per-wait bound below replaces it.
        let whole_stream = std::time::Duration::from_secs(60 * 60 * 24 * 365);
        // Sent `read_only`: the server refuses a write, so a replay is safe.
        let send = self.send_with_retry(Replay::Safe, || {
            self.http_client
                .post(&url)
                .header(reqwest::header::ACCEPT, NDJSON)
                .timeout(whole_stream)
                .json(&body)
        });
        let response = bounded(self.config.timeout, send).await??;
        if !response.status().is_success() {
            let msg = extract_error_message(response).await;
            return Err(SamyamaError::QueryError(msg));
        }
        let mut stream = RowStream {
            response,
            buffer: Vec::new(),
            columns: Vec::new(),
            stall: self.config.timeout,
            finished: false,
        };
        // The header line names the columns; reading it here means a caller
        // has them before the first row.
        match stream.next_line().await? {
            Some(line) => match line.get("columns").and_then(|c| c.as_array()) {
                Some(cols) => {
                    stream.columns = cols
                        .iter()
                        .map(|c| c.as_str().unwrap_or_default().to_string())
                        .collect()
                }
                None => {
                    return Err(SamyamaError::ProtocolError(format!(
                        "the stream's first line is not a header: {line}"
                    )))
                }
            },
            None => {
                return Err(SamyamaError::ProtocolError(
                    "the stream ended before its header".to_string(),
                ))
            }
        }
        Ok(stream)
    }

    /// A read query's result as Arrow IPC or Parquet bytes, from
    /// `POST /api/query/export` (ML-01, #2267).
    ///
    /// The bytes are the server's response body, undecoded: Arrow IPC *stream*
    /// format, or a Parquet file. The server refuses a write, and that refusal
    /// -- like an unknown graph or a query that does not parse -- arrives as
    /// [`SamyamaError::QueryError`] carrying the server's message.
    ///
    /// [`ConnectionConfig::timeout`] bounds the whole download, as it does a
    /// buffered query; a large export needs a client built with a longer one.
    /// The request reads only -- the server runs it through the read path and
    /// refuses a write -- so it is [`Replay::Safe`]: a connection failure or a
    /// timeout is retried, as for a `read_only` query (#2175).
    pub async fn export(
        &self,
        graph: &str,
        cypher: &str,
        format: ExportFormat,
    ) -> SamyamaResult<Vec<u8>> {
        let url = format!("{}/api/query/export", self.http_base_url);
        let body = serde_json::json!({
            "query": cypher,
            "graph": graph,
            "format": format.as_str(),
        });
        let response = self
            .send_with_retry(Replay::Safe, || self.http_client.post(&url).json(&body))
            .await?;
        let status = response.status();
        if status.is_success() {
            return Ok(response.bytes().await?.to_vec());
        }
        let error_body: serde_json::Value = response
            .json()
            .await
            .unwrap_or_else(|_| serde_json::json!({"error": "Unknown error"}));
        let msg = error_body
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or("Unknown error")
            .to_string();
        Err(SamyamaError::QueryError(format!(
            "{} from /api/query/export: {msg}",
            status.as_u16()
        )))
    }

    /// Execute a POST request to /api/query
    async fn post_query(&self, graph: &str, cypher: &str) -> SamyamaResult<QueryResult> {
        self.post_query_with(graph, cypher, serde_json::json!({}), false)
            .await
    }

    /// Ingest batch scalar telemetry ticks and 1D barycentric kinematic updates
    /// via `POST /api/signals/ingest` (`NDS-03b`, #2646).
    pub async fn ingest_signals(
        &self,
        graph: &str,
        signals: &[samyama::graph::SignalTickInput],
        kinematics: &[samyama::graph::KinematicTickInput],
    ) -> SamyamaResult<samyama::graph::SignalIngestReport> {
        let url = format!("{}/api/signals/ingest", self.http_base_url);
        let body = serde_json::json!({
            "graph": graph,
            "signals": signals,
            "kinematics": kinematics,
        });
        // The server keeps no idempotency record for this route, so sending a
        // batch again would store its samples twice.
        let response = self
            .send_with_retry(Replay::Unsafe, || self.http_client.post(&url).json(&body))
            .await?;
        let status = response.status();
        if status.is_success() {
            return Ok(response.json().await?);
        }
        let error_body: serde_json::Value = response
            .json()
            .await
            .unwrap_or_else(|_| serde_json::json!({"error": "Unknown error"}));
        let msg = error_body
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or("Unknown error")
            .to_string();
        Err(SamyamaError::QueryError(format!(
            "{} from /api/signals/ingest: {msg}",
            status.as_u16()
        )))
    }

    /// Poll a coalesced dirty-entity telemetry and kinematic delta frame via
    /// `GET /api/signals/delta` (`VIS-14`, #2646).
    pub async fn signal_delta(
        &self,
        graph: &str,
        since_seq: u64,
    ) -> SamyamaResult<samyama::graph::SignalDeltaFrame> {
        let url = format!(
            "{}/api/signals/delta?since_seq={}&graph={}",
            self.http_base_url, since_seq, graph
        );
        let response = self
            .send_with_retry(Replay::Safe, || self.http_client.get(&url))
            .await?;
        let status = response.status();
        if status.is_success() {
            return Ok(response.json().await?);
        }
        let error_body: serde_json::Value = response
            .json()
            .await
            .unwrap_or_else(|_| serde_json::json!({"error": "Unknown error"}));
        let msg = error_body
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or("Unknown error")
            .to_string();
        Err(SamyamaError::QueryError(format!(
            "{} from /api/signals/delta: {msg}",
            status.as_u16()
        )))
    }

    /// Run `cypher` under an idempotency key the caller chose (#2176).
    ///
    /// Every call that may write is already sent with a key of its own, so
    /// the client's own retries cannot apply it twice. That key is new per
    /// call, though: if this call fails, a second call is a second write.
    /// A caller that wants to try again after an error that does not say
    /// whether the write landed — a timeout, a dropped connection — picks
    /// the key itself and sends it again: a write that committed under it
    /// answers with its first reply and does not run again, for as long as
    /// the server keeps the key (`SAMYAMA_IDEMPOTENCY_TTL_SECS`, 24 h by
    /// default). The same key with a different statement is refused.
    ///
    /// Visible ASCII, no spaces, at most 255 bytes.
    pub async fn query_with_idempotency_key(
        &self,
        graph: &str,
        cypher: &str,
        key: &str,
    ) -> SamyamaResult<QueryResult> {
        self.post_query_keyed(graph, cypher, serde_json::json!({}), false, Some(key.to_string()))
            .await
    }

    /// Execute a POST request to /api/query with bound `params`.
    ///
    /// `read_only` asks the server to refuse the statement if it writes
    /// (#1628), rather than trusting the method name the caller chose.
    async fn post_query_with(
        &self,
        graph: &str,
        cypher: &str,
        params: serde_json::Value,
        read_only: bool,
    ) -> SamyamaResult<QueryResult> {
        // A request that may write carries a key, made once here and not per
        // attempt, so a retry of a write the server already applied is
        // answered with the first reply instead of running again (#2176). A
        // server older than the key ignores the header, which is what
        // `with_idempotency_keys(false)` is for.
        let key = (!read_only && self.idempotency_keys).then(new_idempotency_key);
        self.post_query_keyed(graph, cypher, params, read_only, key)
            .await
    }

    async fn post_query_keyed(
        &self,
        graph: &str,
        cypher: &str,
        params: serde_json::Value,
        read_only: bool,
        key: Option<String>,
    ) -> SamyamaResult<QueryResult> {
        let url = format!("{}/api/query", self.http_base_url);
        let mut body = serde_json::json!({ "query": cypher, "graph": graph });
        if read_only {
            body["read_only"] = serde_json::Value::Bool(true);
        }
        // Only when there are some, so a plain query's body is what it always was.
        if params.as_object().is_some_and(|p| !p.is_empty()) {
            body["params"] = params;
        }

        // A `read_only` request is refused by the server if it writes, so it
        // can be repeated after a timeout. So can a keyed write: the server
        // answers a key it has seen with the first reply instead of running
        // the write again (#2176). A write without a key is sent once.
        let replay = if read_only || key.is_some() {
            Replay::Safe
        } else {
            Replay::Unsafe
        };
        let response = self
            .send_with_retry(replay, || {
                let request = self.http_client.post(&url).json(&body);
                match &key {
                    Some(key) => request.header(IDEMPOTENCY_KEY, key),
                    None => request,
                }
            })
            .await?;

        if response.status().is_success() {
            let result: QueryResult = response.json().await?;
            Ok(result)
        } else {
            let msg = extract_error_message(response).await;
            Err(SamyamaError::QueryError(msg))
        }
    }
}

#[async_trait]
impl SamyamaClient for RemoteClient {
    async fn query(&self, graph: &str, cypher: &str) -> SamyamaResult<QueryResult> {
        self.post_query(graph, cypher).await
    }

    /// Refused by the server, before it runs, if the statement writes (#1628).
    async fn query_readonly(&self, graph: &str, cypher: &str) -> SamyamaResult<QueryResult> {
        self.post_query_with(graph, cypher, serde_json::json!({}), true)
            .await
    }

    async fn query_with_params(
        &self,
        graph: &str,
        cypher: &str,
        params: &std::collections::HashMap<String, serde_json::Value>,
    ) -> SamyamaResult<QueryResult> {
        self.post_query_with(graph, cypher, serde_json::json!(params), false)
            .await
    }

    /// Refused by the server, before it runs, if the statement writes (#1628).
    async fn query_readonly_with_params(
        &self,
        graph: &str,
        cypher: &str,
        params: &std::collections::HashMap<String, serde_json::Value>,
    ) -> SamyamaResult<QueryResult> {
        self.post_query_with(graph, cypher, serde_json::json!(params), true)
            .await
    }

    async fn delete_graph(&self, graph: &str) -> SamyamaResult<()> {
        // The HTTP API doesn't expose GRAPH.DELETE directly.
        // We can execute a Cypher that deletes all nodes/edges.
        self.post_query(graph, "MATCH (n) DELETE n").await?;
        Ok(())
    }

    async fn list_graphs(&self) -> SamyamaResult<Vec<String>> {
        // Single-graph mode in OSS
        Ok(vec!["default".to_string()])
    }

    async fn status(&self) -> SamyamaResult<ServerStatus> {
        let url = format!("{}/api/status", self.http_base_url);
        let response = self
            .send_with_retry(Replay::Safe, || self.http_client.get(&url))
            .await?;

        if response.status().is_success() {
            let status: ServerStatus = response.json().await?;
            Ok(status)
        } else {
            Err(SamyamaError::ConnectionError(
                format!("Status endpoint returned {}", response.status())
            ))
        }
    }

    async fn ping(&self) -> SamyamaResult<String> {
        let status = self.status().await?;
        if status.status == "healthy" {
            Ok("PONG".to_string())
        } else {
            Err(SamyamaError::ConnectionError(
                format!("Server unhealthy: {}", status.status)
            ))
        }
    }
}

const NDJSON: &str = "application/x-ndjson";

/// Extract the `"error"` string from a JSON error response, or fall back to
/// `HTTP <status>[: <body>]` for non-JSON responses such as `401 Unauthorized`
/// from the auth middleware (#2292).
async fn extract_error_message(response: reqwest::Response) -> String {
    let status = response.status();
    let text = response.text().await.unwrap_or_default();
    if let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) {
        if let Some(err) = json.get("error").and_then(|v| v.as_str()) {
            return err.to_string();
        }
    }
    if matches!(
        status,
        reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
    ) {
        let trimmed = text.trim();
        return if trimmed.is_empty() {
            format!("HTTP {status}")
        } else {
            format!("HTTP {status}: {trimmed}")
        };
    }
    "Unknown error".to_string()
}

/// May a request be sent again after it timed out (#2175)?
///
/// A timeout says nothing about whether the server ran the request. A request
/// that cannot change anything (a `read_only` query, NLQ translation, a status
/// check) is [`Safe`](Replay::Safe) to repeat, and so is a write that carries
/// an idempotency key, which the server applies once however often it is sent
/// (#2176). A write without a key is not. A connection failure is retried
/// either way, since the request never arrived.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Replay {
    /// Has no effect on the server; repeat it after a timeout.
    Safe,
    /// May write and carries no key; after a timeout report
    /// [`SamyamaError::Timeout`] instead.
    Unsafe,
}

/// The header that makes a write safe to send again (#2176).
const IDEMPOTENCY_KEY: &str = "Idempotency-Key";

/// A key no other write will have.
fn new_idempotency_key() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// `fut`, or a timeout error if `limit` passes first. `None` waits forever.
async fn bounded<T>(
    limit: Option<std::time::Duration>,
    fut: impl std::future::Future<Output = T>,
) -> SamyamaResult<T> {
    match limit {
        None => Ok(fut.await),
        Some(d) => tokio::time::timeout(d, fut)
            .await
            .map_err(|_| SamyamaError::Timeout(format!("no data from the server for {d:?}"))),
    }
}

/// The rows of a streamed query ([`RemoteClient::query_stream`]).
///
/// Each row is a list of values in [`columns`](Self::columns) order, as in
/// `QueryResult::records`. The stream ends with the server's trailer: `Ok(None)`
/// after `{"done": true}`, an error after `{"error": ...}`, and an error too if
/// the body ends with no trailer at all, since that is a result cut off rather
/// than a complete one (#1554).
pub struct RowStream {
    response: reqwest::Response,
    buffer: Vec<u8>,
    columns: Vec<String>,
    stall: Option<std::time::Duration>,
    finished: bool,
}

impl RowStream {
    /// The result's column names, from the stream's header.
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// The next row, `None` once the stream has ended cleanly.
    pub async fn next_row(&mut self) -> SamyamaResult<Option<Vec<serde_json::Value>>> {
        if self.finished {
            return Ok(None);
        }
        let Some(line) = self.next_line().await? else {
            self.finished = true;
            return Err(SamyamaError::ProtocolError(
                "the stream ended without a trailer; the result is incomplete".to_string(),
            ));
        };
        if let Some(row) = line.get("row").and_then(|r| r.as_array()) {
            return Ok(Some(row.clone()));
        }
        self.finished = true;
        if line.get("done").and_then(|d| d.as_bool()) == Some(true) {
            return Ok(None);
        }
        if let Some(err) = line.get("error") {
            return Err(SamyamaError::QueryError(
                err.as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| err.to_string()),
            ));
        }
        Err(SamyamaError::ProtocolError(format!(
            "unexpected line in the stream: {line}"
        )))
    }

    /// The next complete line as JSON, reading chunks as needed. `None` at the
    /// end of the body.
    async fn next_line(&mut self) -> SamyamaResult<Option<serde_json::Value>> {
        loop {
            if let Some(nl) = self.buffer.iter().position(|b| *b == b'\n') {
                let line: Vec<u8> = self.buffer.drain(..=nl).collect();
                let text = &line[..line.len() - 1];
                if text.iter().all(u8::is_ascii_whitespace) {
                    continue;
                }
                return Ok(Some(serde_json::from_slice(text)?));
            }
            match bounded(self.stall, self.response.chunk()).await?? {
                Some(chunk) => self.buffer.extend_from_slice(&chunk),
                None if self.buffer.iter().all(u8::is_ascii_whitespace) => return Ok(None),
                // A last line without its newline is still a line.
                None => {
                    let rest = std::mem::take(&mut self.buffer);
                    return Ok(Some(serde_json::from_slice(&rest)?));
                }
            }
        }
    }
}

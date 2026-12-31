//! RESP protocol server implementation
//!
//! Implements REQ-REDIS-001, REQ-REDIS-002 (RESP server, Redis clients)

use crate::graph::GraphStore;
use crate::persistence::PersistenceManager;
use crate::protocol::resp::{RespValue, RespError};
use crate::protocol::command::CommandHandler;
use crate::sharding::{Router, Proxy, RouteResult};
use crate::raft::ClusterManager;
use bytes::BytesMut;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;
use tracing::{info, error, debug, warn};

/// Server configuration
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Bind address
    pub address: String,
    /// Port
    pub port: u16,
    /// Maximum connections
    pub max_connections: usize,
    /// Data directory for persistence (None = in-memory only)
    pub data_path: Option<String>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            address: "127.0.0.1".to_string(),
            port: 6379,
            max_connections: 10000,
            data_path: Some("./samyama_data".to_string()),
        }
    }
}

/// RESP protocol server
pub struct RespServer {
    /// Server configuration
    config: ServerConfig,
    /// Shared graph store
    store: Arc<RwLock<GraphStore>>,
    /// Command handler
    handler: Arc<CommandHandler>,
    /// Optional persistence manager for durability
    /// When Some, writes are persisted to disk via WAL + RocksDB
    persistence: Option<Arc<PersistenceManager>>,
    /// Optional sharding router
    router: Option<Arc<Router>>,
    /// Optional proxy client
    proxy: Option<Arc<Proxy>>,
    /// Optional cluster manager for resolving node addresses
    cluster_manager: Option<Arc<ClusterManager>>,
    credentials: Option<Arc<Vec<crate::auth::Credential>>>,
}

impl RespServer {
    /// Create a new RESP server (in-memory only, no persistence)
    pub fn new(config: ServerConfig, store: Arc<RwLock<GraphStore>>) -> Self {
        let handler = Arc::new(CommandHandler::new(None));
        Self {
            config,
            store,
            handler,
            persistence: None,
            router: None,
            proxy: None,
            cluster_manager: None,
            credentials: None,
        }
    }

    /// Create a new RESP server with persistence enabled
    /// Data will be persisted to disk via WAL + RocksDB
    pub fn new_with_persistence(
        config: ServerConfig,
        store: Arc<RwLock<GraphStore>>,
        persistence: Arc<PersistenceManager>,
    ) -> Self {
        let handler = Arc::new(CommandHandler::new(Some(Arc::clone(&persistence))));
        Self {
            config,
            store,
            handler,
            persistence: Some(persistence),
            router: None,
            proxy: None,
            cluster_manager: None,
            credentials: None,
        }
    }

    /// HA-09: Create a RESP server that shares a pre-existing `TenantManager`
    /// with HTTP routes, so tenants created via either path are visible to both.
    pub fn new_with_tenants(
        config: ServerConfig,
        store: Arc<RwLock<GraphStore>>,
        persistence: Option<Arc<PersistenceManager>>,
        tenants: Arc<crate::persistence::TenantManager>,
    ) -> Self {
        let handler = Arc::new(CommandHandler::new_with_tenants(
            persistence.as_ref().map(Arc::clone),
            tenants,
        ));
        Self {
            config,
            store,
            handler,
            persistence,
            router: None,
            proxy: None,
            cluster_manager: None,
            credentials: None,
        }
    }

    /// Record this server's writes in `log`, the one the HTTP server writes to.
    /// Serve read-only (HW-04, #1679): refuse every command that would change
    /// the graph or the server's state, naming `what` in the refusal.
    pub fn with_read_only(self, what: impl Into<String>) -> Self {
        self.handler.set_read_only(what);
        self
    }

    pub fn with_audit_log(self, log: Arc<crate::http::server::AuditLog>) -> Self {
        self.handler.set_audit_log(log);
        self
    }

    /// Access the shared tenant registry (for wiring HTTP routes).
    pub fn tenant_manager(&self) -> Arc<crate::persistence::TenantManager> {
        self.handler.tenant_manager()
    }

    /// Enable sharding for this server
    pub fn with_sharding(
        mut self,
        router: Arc<Router>,
        proxy: Arc<Proxy>,
        cluster_manager: Arc<ClusterManager>,
    ) -> Self {
        self.router = Some(router);
        self.proxy = Some(proxy);
        self.cluster_manager = Some(cluster_manager);
        self
    }

    /// Require `AUTH <name> <secret>` on every connection, checked against the
    /// same credential file as the HTTP API.
    pub fn with_credentials(mut self, credentials: Arc<Vec<crate::auth::Credential>>) -> Self {
        self.credentials = Some(credentials);
        self
    }

    /// Start the server
    pub async fn start(&self) -> Result<(), Box<dyn std::error::Error>> {
        let addr = format!("{}:{}", self.config.address, self.config.port);
        let listener = TcpListener::bind(&addr).await?;

        info!("RESP server listening on {}", addr);

        loop {
            let (socket, peer_addr) = listener.accept().await?;
            debug!("New connection from {}", peer_addr);

            let store = Arc::clone(&self.store);
            let handler = Arc::clone(&self.handler);
            let router = self.router.clone();
            let proxy = self.proxy.clone();
            let cluster = self.cluster_manager.clone();
            let creds = self.credentials.clone();

            // Spawn a new task for each connection
            tokio::spawn(async move {
                if let Err(e) =
                    admit_and_serve(socket, store, handler, router, proxy, cluster, creds).await
                {
                    error!("Error handling connection from {}: {}", peer_addr, e);
                }
            });
        }
    }
}

/// A transaction open on one RESP connection: the writer's lock, held from
/// GRAPH.BEGIN until GRAPH.COMMIT or GRAPH.ROLLBACK (#1200 step 6b).
///
/// Holding the lock is what keeps the transaction's writes from every other
/// connection, and it is why the transaction has a deadline: while it is open
/// nobody else can read or write.
struct OpenTxn {
    guard: tokio::sync::OwnedRwLockWriteGuard<GraphStore>,
    deadline: tokio::time::Instant,
}

/// Per-connection transaction state.
#[derive(Default)]
struct ConnTxn {
    open: Option<OpenTxn>,
    /// The last transaction ended by its deadline, so a later COMMIT can say so.
    timed_out: bool,
    authenticated_as: Option<crate::auth::Credential>,
}

/// Answer one command and put it in the audit log if it can change state
/// (#2081). Every path to a reply goes through here, so a write refused for
/// want of a credential is recorded as well as one that ran.
async fn respond(
    handler: &CommandHandler,
    value: &RespValue,
    store: &Arc<RwLock<GraphStore>>,
    txn: &mut ConnTxn,
    credentials: Option<&[crate::auth::Credential]>,
) -> RespValue {
    use tracing::Instrument;
    // One id per command, as one per HTTP request (#2076). RESP has no header
    // to return it in, so it is for the log alone: it ties together the lines
    // one command causes.
    let span = crate::logging::request_span(&crate::logging::new_request_id(), "resp");
    if let Ok(args) = value.as_array() {
        if let Some(Ok(Some(name))) = args.first().map(|v| v.as_string()) {
            // Both are the client's bytes, so both pass the same rule as an id.
            let name = name.to_uppercase();
            span.record("command", crate::logging::loggable_name(&name));
            if name.starts_with("GRAPH.") {
                if let Some(Ok(Some(graph))) = args.get(1).map(|v| v.as_string()) {
                    span.record("tenant", crate::logging::loggable_name(&graph));
                }
            }
        }
    }
    let entry = handler.audit_entry_for(value);
    let reply = respond_unaudited(handler, value, store, txn, credentials)
        .instrument(span)
        .await;
    if let Some(entry) = entry {
        // `unauthenticated` is a state, not a name, as in the HTTP entries.
        let subject = txn.authenticated_as.as_ref().map_or("unauthenticated", |c| c.name.as_str());
        handler.audit(&entry, subject, !matches!(reply, RespValue::Error(_)));
    }
    reply
}

/// Route the transaction commands and anything run inside an open transaction
/// to the lock the connection holds.
async fn respond_unaudited(
    handler: &CommandHandler,
    value: &RespValue,
    store: &Arc<RwLock<GraphStore>>,
    txn: &mut ConnTxn,
    credentials: Option<&[crate::auth::Credential]>,
) -> RespValue {
    let name = value
        .as_array()
        .ok()
        .and_then(|args| args.first())
        .and_then(|v| v.as_string().ok().flatten())
        .map(|s| s.to_uppercase());
    let limit = GraphStore::session_transaction_timeout();
    
    // REL-08 (#1328): with credentials configured, a connection may send only
    // AUTH and PING until it has authenticated. INFO is not on the list: it
    // describes the server to whoever asks.
    if credentials.is_some()
        && txn.authenticated_as.is_none()
        && !matches!(name.as_deref(), Some("AUTH") | Some("PING"))
    {
        return RespValue::Error("NOAUTH Authentication required.".to_string());
    }

    // Read-only serving (#1679): after authentication, so an unauthenticated
    // connection is told that first, and before anything runs -- inside a
    // transaction or not.
    if let Some(refusal) = handler.read_only_refusal(value) {
        return refusal;
    }
    // A capability grant (#2216) is checked per statement, and only the query
    // commands check it; anything else would let a grant act outside its
    // caveats, so it is refused until it is taught to check them.
    if txn.authenticated_as.as_ref().is_some_and(|c| c.is_grant())
        && !matches!(
            name.as_deref(),
            Some("AUTH" | "PING" | "ECHO" | "GRAPH.QUERY" | "GRAPH.RO_QUERY" | "GRAPH.BEGIN"
                | "GRAPH.COMMIT" | "GRAPH.ROLLBACK")
        )
    {
        return RespValue::Error(format!(
            "ERR unauthorized: a capability grant may not use {}",
            name.as_deref().unwrap_or("this command")
        ));
    }

    match (name.as_deref(), txn.open.as_mut()) {
        // `AUTH <grant token>`: one argument, told apart from Redis's
        // `AUTH <password>` by the token's prefix, so a two-argument AUTH that
        // is not a grant is still the error it was.
        (Some("AUTH"), _)
            if credentials.is_some()
                && value.as_array().is_ok_and(|a| {
                    a.len() == 2
                        && a[1].as_string().ok().flatten().is_some_and(|t| {
                            t.starts_with(crate::auth::grant::TOKEN_PREFIX)
                        })
                }) =>
        {
            let token = value.as_array().ok().and_then(|a| a[1].as_string().ok().flatten()).unwrap_or_default();
            match crate::auth::authenticate_grant(&token) {
                Ok(user) => {
                    txn.authenticated_as = Some(user);
                    RespValue::SimpleString("OK".to_string())
                }
                Err(e) => RespValue::Error(format!("ERR invalid grant: {e}")),
            }
        }
        // `AUTH.REVOKE <grant id>` (#2216): an operator's command, as the
        // HTTP route is.
        (Some("AUTH.REVOKE"), _) => {
            let args = value.as_array().unwrap_or(&[]);
            if args.len() != 2 {
                return RespValue::Error("ERR wrong number of arguments for 'auth.revoke' command".to_string());
            }
            match txn.authenticated_as.as_ref() {
                Some(c) if !c.is_grant() && c.has_role(crate::auth::Role::Admin) => {}
                _ => return RespValue::Error("ERR unauthorized: missing Admin role".to_string()),
            }
            let Some(authority) = crate::auth::grant::authority() else {
                return RespValue::Error("ERR capability grants are not enabled on this server".to_string());
            };
            let id = args[1].as_string().ok().flatten().unwrap_or_default();
            match authority.registry().revoke(&id) {
                Ok(_) => RespValue::SimpleString("OK".to_string()),
                Err(e) => RespValue::Error(format!("ERR {e}")),
            }
        }
        (Some("AUTH"), _) => {
            if let Some(creds) = credentials {
                let args = value.as_array().unwrap_or(&[]);
                if args.len() != 3 {
                    return RespValue::Error("ERR wrong number of arguments for 'auth' command".to_string());
                }
                let username = args[1].as_string().unwrap_or(None).unwrap_or_default();
                let password = args[2].as_string().unwrap_or(None).unwrap_or_default();

                if let Some(user) = crate::auth::authenticate_user(creds, &username, &password) {
                    txn.authenticated_as = Some(user);
                    return RespValue::SimpleString("OK".to_string());
                } else {
                    return RespValue::Error("ERR invalid username-password pair".to_string());
                }
            } else {
                return RespValue::Error("ERR Client sent AUTH, but no password is set".to_string());
            }
        }

        (Some("GRAPH.BEGIN"), Some(_)) => {
            RespValue::Error("ERR a transaction is already open on this connection".to_string())
        }
        (Some("GRAPH.BEGIN"), None) => {
            let mut guard = crate::store_lock::write_owned(Arc::clone(store)).await;
            let reply = handler.begin_transaction_on(&mut guard);
            if !matches!(reply, RespValue::Error(_)) {
                txn.open = Some(OpenTxn { guard, deadline: tokio::time::Instant::now() + limit });
                txn.timed_out = false;
            }
            reply
        }
        (Some("GRAPH.COMMIT"), Some(_)) => {
            let Some(mut open) = txn.open.take() else {
                return RespValue::Error("ERR no transaction is open on this connection".to_string());
            };
            let args = value.as_array().unwrap_or(&[]);
            match handler.commit_transaction_with_args_on(args, &mut open.guard) {
                Ok(reply) => reply,
                // Refused with the transaction left open: keep the lock.
                Err(refused) => {
                    txn.open = Some(open);
                    refused
                }
            }
        }
        (Some("GRAPH.ROLLBACK"), Some(_)) => {
            let Some(mut open) = txn.open.take() else {
                return RespValue::Error("ERR no transaction is open on this connection".to_string());
            };
            handler.rollback_transaction_on(&mut open.guard)
        }
        (Some("GRAPH.COMMIT") | Some("GRAPH.ROLLBACK"), None) => RespValue::Error(if txn.timed_out {
            format!(
                "ERR the transaction was open longer than {}s and was rolled back",
                limit.as_secs()
            )
        } else {
            "ERR no transaction is open on this connection".to_string()
        }),
        (Some("GRAPH.QUERY"), Some(open)) => {
            let args = value.as_array().unwrap_or(&[]);
            handler.query_in_transaction(args, &mut open.guard, false, txn.authenticated_as.as_ref())
        }
        (Some("GRAPH.RO_QUERY"), Some(open)) => {
            let args = value.as_array().unwrap_or(&[]);
            handler.query_in_transaction(args, &mut open.guard, true, txn.authenticated_as.as_ref())
        }
        (Some("GRAPH.SQL"), Some(open)) => {
            let args = value.as_array().unwrap_or(&[]);
            handler.sql_on_store(args, &open.guard, txn.authenticated_as.as_ref())
        }
        // Reads the store through the lock this connection holds: asking for it
        // again would wait out the transaction.
        (Some("INFO"), Some(open)) => handler.info_on(Some(&open.guard)),
        // These never touch the store, so they cannot wait on the lock this
        // connection itself holds.
        (Some("PING") | Some("ECHO"), Some(_)) => {
            handler.handle_command(value, store, txn.authenticated_as.as_ref()).await
        }
        // Anything else would take the store's lock, which this connection
        // already holds, and wait on itself for good.
        (_, Some(_)) => RespValue::Error(
            "ERR inside a transaction only GRAPH.QUERY, GRAPH.RO_QUERY, GRAPH.COMMIT, \
             GRAPH.ROLLBACK, PING, ECHO and INFO are accepted"
                .to_string(),
        ),
        (_, None) => handler.handle_command(value, store, txn.authenticated_as.as_ref()).await,
    }
}

/// Count the connection against the tenant's `max_connections`, then serve
/// it (#1594).
///
/// The quota existed, defaulted to 100, and nothing counted against it. This
/// build serves one graph, `default`, so every connection is that tenant's.
/// At the limit the client gets the quota error and the socket is closed; under
/// it, the slot is held for as long as the connection is served and given back
/// however it ends, because dropping the slot is what gives it back.
async fn admit_and_serve(
    mut socket: TcpStream,
    store: Arc<RwLock<GraphStore>>,
    handler: Arc<CommandHandler>,
    router: Option<Arc<Router>>,
    proxy: Option<Arc<Proxy>>,
    cluster: Option<Arc<ClusterManager>>,
    credentials: Option<Arc<Vec<crate::auth::Credential>>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let _slot = match handler.tenant_manager().admit_connection("default") {
        Ok(slot) => slot,
        Err(e) => {
            let mut buf = Vec::new();
            RespValue::Error(format!("ERR {e}")).encode(&mut buf)?;
            socket.write_all(&buf).await?;
            socket.shutdown().await?;
            return Ok(());
        }
    };
    handle_connection(socket, store, handler, router, proxy, cluster, credentials).await
}

/// Handle a single client connection
async fn handle_connection(
    mut socket: TcpStream,
    store: Arc<RwLock<GraphStore>>,
    handler: Arc<CommandHandler>,
    router: Option<Arc<Router>>,
    proxy: Option<Arc<Proxy>>,
    cluster: Option<Arc<ClusterManager>>,
    credentials: Option<Arc<Vec<crate::auth::Credential>>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut txn = ConnTxn::default();
    let result =
        serve_connection(&mut socket, &store, &handler, router, proxy, cluster, &mut txn, credentials).await;
    // However the connection ends -- a clean close, a protocol error, a failed
    // write -- a transaction still open is rolled back, or its partial writes
    // would stay and the lock it held would be gone with no one to finish it.
    if let Some(mut open) = txn.open.take() {
        handler.rollback_transaction_on(&mut open.guard);
        debug!("connection closed with a transaction open; rolled back");
    }
    result
}

enum Wake {
    Read(std::io::Result<usize>),
    Expired,
}

#[allow(clippy::too_many_arguments)]
async fn serve_connection(
    socket: &mut TcpStream,
    store: &Arc<RwLock<GraphStore>>,
    handler: &Arc<CommandHandler>,
    router: Option<Arc<Router>>,
    proxy: Option<Arc<Proxy>>,
    cluster: Option<Arc<ClusterManager>>,
    txn: &mut ConnTxn,
    credentials: Option<Arc<Vec<crate::auth::Credential>>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut buffer = BytesMut::with_capacity(4096);

    loop {
        // Read data from socket, unless an open transaction reaches its
        // deadline first: then it is rolled back and the lock released.
        let wake = match txn.open.as_ref().map(|t| t.deadline) {
            Some(deadline) => tokio::select! {
                r = socket.read_buf(&mut buffer) => Wake::Read(r),
                _ = tokio::time::sleep_until(deadline) => Wake::Expired,
            },
            None => Wake::Read(socket.read_buf(&mut buffer).await),
        };
        let n = match wake {
            Wake::Expired => {
                if let Some(mut open) = txn.open.take() {
                    handler.rollback_transaction_on(&mut open.guard);
                    warn!("a RESP transaction reached its deadline and was rolled back");
                }
                txn.timed_out = true;
                continue;
            }
            Wake::Read(r) => r?,
        };

        if n == 0 {
            // Connection closed
            debug!("Connection closed by client");
            return Ok(());
        }

        // Try to parse RESP commands
        loop {
            match RespValue::decode(&mut buffer) {
                Ok(Some(value)) => {
                    let mut forwarded = false;

                    // Attempt routing if configured
                    if let (Some(router), Some(proxy), Some(cluster)) = (&router, &proxy, &cluster) {
                        if let Ok(args) = value.as_array() {
                            if args.len() >= 2 {
                                if let Ok(Some(cmd)) = args[0].as_string() {
                                    if cmd.to_uppercase().starts_with("GRAPH.") {
                                        if let Ok(Some(key)) = args[1].as_string() {
                                            if let Some(RouteResult::Remote(node_id)) = router.route(&key) {
                                                // Resolve address from ClusterConfig
                                                let config = cluster.get_config().await;
                                                if let Some(node_config) = config.nodes.iter().find(|n| n.id == node_id) {
                                                    debug!("Routing command for tenant '{}' to node {} ({})", key, node_id, node_config.address);
                                                    
                                                    // Re-encode command
                                                    let mut cmd_bytes = Vec::new();
                                                    value.encode(&mut cmd_bytes)?;

                                                    // Forward
                                                    match proxy.forward(&node_config.address, &cmd_bytes).await {
                                                        Ok(response_bytes) => {
                                                            socket.write_all(&response_bytes).await?;
                                                            forwarded = true;
                                                        }
                                                        Err(e) => {
                                                            error!("Failed to forward request: {}", e);
                                                            let err = RespValue::Error(format!("ERR routing failed: {}", e));
                                                            let mut buf = Vec::new();
                                                            err.encode(&mut buf)?;
                                                            socket.write_all(&buf).await?;
                                                            forwarded = true; // Handled as error
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }

                    if !forwarded {
                        // Process command locally
                        let response = respond(handler, &value, store, txn, credentials.as_deref().map(|v| v.as_slice())).await;

                        // Encode and send response
                        let mut response_buf = Vec::new();
                        response.encode(&mut response_buf)?;
                        socket.write_all(&response_buf).await?;
                    }
                }
                Ok(None) => {
                    // Need more data
                    break;
                }
                Err(RespError::Incomplete) => {
                    // Need more data
                    break;
                }
                Err(e) => {
                    // Protocol error
                    error!("Protocol error: {}", e);
                    let error_response = RespValue::Error(format!("ERR {}", e));
                    let mut response_buf = Vec::new();
                    error_response.encode(&mut response_buf)?;
                    socket.write_all(&response_buf).await?;
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(parts: &[&str]) -> RespValue {
        RespValue::Array(parts.iter().map(|p| RespValue::BulkString(Some(p.as_bytes().to_vec()))).collect())
    }

    fn is_error(v: &RespValue) -> bool {
        matches!(v, RespValue::Error(_))
    }

    /// sha256("test"), as a credential file stores it.
    const TEST_DIGEST: &str = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";

    fn creds(lines: &[&str]) -> Vec<crate::auth::Credential> {
        lines
            .iter()
            .map(|l| crate::auth::Credential::parse(l).unwrap().unwrap())
            .collect()
    }

    /// #1328: with credentials configured, nothing but AUTH and PING answers
    /// before a connection authenticates.
    #[tokio::test]
    async fn an_unauthenticated_connection_gets_only_auth_and_ping() {
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = CommandHandler::new(None);
        let c = creds(&[&format!("svc:{TEST_DIGEST}")]);
        let mut txn = ConnTxn::default();
        for q in [
            cmd(&["GRAPH.QUERY", "default", "RETURN 1"]),
            cmd(&["GRAPH.LIST"]),
            cmd(&["INFO"]),
            cmd(&["GRAPH.BEGIN"]),
        ] {
            let r = respond(&handler, &q, &store, &mut txn, Some(&c)).await;
            assert!(matches!(&r, RespValue::Error(e) if e.starts_with("NOAUTH")), "{q:?} answered {r:?}");
        }
        assert!(!is_error(&respond(&handler, &cmd(&["PING"]), &store, &mut txn, Some(&c)).await));
    }

    /// #1328: the file stores sha256(token). Presenting that digest must not
    /// log in, or reading the file is as good as holding the token.
    #[tokio::test]
    async fn auth_takes_the_token_not_the_digest_stored_for_it() {
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = CommandHandler::new(None);
        let c = creds(&[&format!("svc:{TEST_DIGEST}")]);
        let mut txn = ConnTxn::default();
        let r = respond(&handler, &cmd(&["AUTH", "svc", TEST_DIGEST]), &store, &mut txn, Some(&c)).await;
        assert!(is_error(&r), "the stored digest was accepted as a password");
        assert!(txn.authenticated_as.is_none());
        let r = respond(&handler, &cmd(&["AUTH", "svc", "test"]), &store, &mut txn, Some(&c)).await;
        assert!(!is_error(&r), "{r:?}");
        let r = respond(&handler, &cmd(&["GRAPH.QUERY", "default", "CREATE (:T)"]), &store, &mut txn, Some(&c)).await;
        assert!(!is_error(&r), "a role-less (admin) credential could not write: {r:?}");
    }

    /// #1328: a Read credential runs reads, and is refused a write on every
    /// path a write can take -- a query, a transaction, and GRAPH.DELETE.
    #[tokio::test]
    async fn a_read_credential_cannot_write_by_any_command() {
        // With persistence, so a refused GRAPH.DELETE is shown to leave the
        // disk alone as well as memory. The check used to sit after
        // `drop_graph`, so the refusal came after the disk was already cleared.
        let dir = tempfile::tempdir().unwrap();
        let pm = Arc::new(PersistenceManager::new(dir.path()).unwrap());
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = CommandHandler::new(Some(Arc::clone(&pm)));
        let mut setup = ConnTxn::default();
        let r = respond(&handler, &cmd(&["GRAPH.QUERY", "default", "CREATE (:Keep)"]), &store, &mut setup, None).await;
        assert!(!is_error(&r), "{r:?}");
        let keep = crate::store_lock::read(&store).await.get_nodes_by_label(&crate::graph::Label::new("Keep"))[0].id;
        assert!(pm.storage().get_node("default", keep.as_u64()).unwrap().is_some(), "setup did not persist");

        let c = creds(&[&format!("ro:{TEST_DIGEST}:roles=read")]);
        let mut txn = ConnTxn::default();
        assert!(!is_error(&respond(&handler, &cmd(&["AUTH", "ro", "test"]), &store, &mut txn, Some(&c)).await));

        let read = cmd(&["GRAPH.QUERY", "default", "MATCH (n) RETURN count(n)"]);
        assert!(!is_error(&respond(&handler, &read, &store, &mut txn, Some(&c)).await));
        for w in [
            cmd(&["GRAPH.QUERY", "default", "CREATE (:T)"]),
            cmd(&["GRAPH.DELETE", "default"]),
        ] {
            let r = respond(&handler, &w, &store, &mut txn, Some(&c)).await;
            assert!(matches!(&r, RespValue::Error(e) if e.contains("Write")), "{w:?} answered {r:?}");
        }
        respond(&handler, &cmd(&["GRAPH.BEGIN"]), &store, &mut txn, Some(&c)).await;
        let r = respond(&handler, &cmd(&["GRAPH.QUERY", "default", "CREATE (:T)"]), &store, &mut txn, Some(&c)).await;
        assert!(is_error(&r), "a write ran inside a transaction: {r:?}");
        respond(&handler, &cmd(&["GRAPH.ROLLBACK"]), &store, &mut txn, Some(&c)).await;
        assert_eq!(crate::store_lock::read(&store).await.node_count(), 1, "the store changed under a read-only credential");
        assert!(
            pm.storage().get_node("default", keep.as_u64()).unwrap().is_some(),
            "a refused GRAPH.DELETE still dropped the graph on disk"
        );
    }

    #[tokio::test]
    async fn a_rolled_back_transaction_leaves_nothing_and_a_committed_one_stays() {
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = CommandHandler::new(None);
        let mut txn = ConnTxn::default();

        assert!(!is_error(&respond(&handler, &cmd(&["GRAPH.BEGIN"]), &store, &mut txn, None).await));
        let r = respond(&handler, &cmd(&["GRAPH.QUERY", "default", "CREATE (:T {x: 1})"]), &store, &mut txn, None).await;
        assert!(!is_error(&r), "{r:?}");
        assert!(!is_error(&respond(&handler, &cmd(&["GRAPH.ROLLBACK"]), &store, &mut txn, None).await));
        assert_eq!(crate::store_lock::read(&store).await.node_count(), 0, "a rolled-back CREATE survived");

        respond(&handler, &cmd(&["GRAPH.BEGIN"]), &store, &mut txn, None).await;
        respond(&handler, &cmd(&["GRAPH.QUERY", "default", "CREATE (:T {x: 1})"]), &store, &mut txn, None).await;
        assert!(!is_error(&respond(&handler, &cmd(&["GRAPH.COMMIT"]), &store, &mut txn, None).await));
        assert_eq!(crate::store_lock::read(&store).await.node_count(), 1, "a committed CREATE was lost");
    }

    #[tokio::test]
    async fn nobody_else_can_read_while_a_connection_holds_a_transaction() {
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = CommandHandler::new(None);
        let mut txn = ConnTxn::default();
        respond(&handler, &cmd(&["GRAPH.BEGIN"]), &store, &mut txn, None).await;
        assert!(store.try_read().is_err(), "another reader got in during a transaction");
        respond(&handler, &cmd(&["GRAPH.ROLLBACK"]), &store, &mut txn, None).await;
        assert!(store.try_read().is_ok(), "the lock was not released");
    }

    #[tokio::test]
    async fn a_command_that_would_take_the_lock_is_refused_inside_a_transaction() {
        // GRAPH.LIST takes the store's lock, which this connection holds; run
        // as-is it would wait on itself forever.
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = CommandHandler::new(None);
        let mut txn = ConnTxn::default();
        respond(&handler, &cmd(&["GRAPH.BEGIN"]), &store, &mut txn, None).await;
        let r = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            respond(&handler, &cmd(&["GRAPH.LIST"]), &store, &mut txn, None),
        )
        .await
        .expect("GRAPH.LIST inside a transaction deadlocked");
        assert!(is_error(&r));
        let pong = respond(&handler, &cmd(&["PING"]), &store, &mut txn, None).await;
        assert!(!is_error(&pong), "PING was refused inside a transaction");
        respond(&handler, &cmd(&["GRAPH.ROLLBACK"]), &store, &mut txn, None).await;
    }

    #[tokio::test]
    async fn begin_twice_and_commit_with_none_open_are_errors() {
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = CommandHandler::new(None);
        let mut txn = ConnTxn::default();
        assert!(is_error(&respond(&handler, &cmd(&["GRAPH.COMMIT"]), &store, &mut txn, None).await));
        respond(&handler, &cmd(&["GRAPH.BEGIN"]), &store, &mut txn, None).await;
        assert!(is_error(&respond(&handler, &cmd(&["GRAPH.BEGIN"]), &store, &mut txn, None).await));
        let r = respond(&handler, &cmd(&["GRAPH.RO_QUERY", "default", "CREATE (:T)"]), &store, &mut txn, None).await;
        assert!(is_error(&r), "RO_QUERY ran a write inside a transaction");
        respond(&handler, &cmd(&["GRAPH.ROLLBACK"]), &store, &mut txn, None).await;
        assert!(is_error(&respond(&handler, &cmd(&["GRAPH.ROLLBACK"]), &store, &mut txn, None).await));
    }

    /// #1594: `max_connections` was configured, defaulted to 100, and nothing
    /// counted against it. With a limit of two, the third connection is told
    /// why and closed; when one of the two leaves, a new one is admitted; when
    /// all have gone the count is back to zero.
    #[tokio::test]
    async fn connections_past_the_tenants_limit_are_refused_and_slots_come_back() {
        use crate::persistence::{ResourceQuotas, TenantManager};
        let tm = Arc::new(TenantManager::new());
        tm.update_quotas(
            "default",
            ResourceQuotas {
                max_connections: Some(2),
                ..ResourceQuotas::unlimited()
            },
        )
        .unwrap();
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = Arc::new(CommandHandler::new_with_tenants(None, Arc::clone(&tm)));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (s, h) = (Arc::clone(&store), Arc::clone(&handler));
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let (s, h) = (Arc::clone(&s), Arc::clone(&h));
                tokio::spawn(async move {
                    let _ = admit_and_serve(socket, s, h, None, None, None, None).await;
                });
            }
        });

        let mut ping = Vec::new();
        cmd(&["PING"]).encode(&mut ping).unwrap();
        // Connect and get an answer to PING, or whatever the server said first.
        let open = |ping: Vec<u8>| async move {
            let mut c = TcpStream::connect(addr).await.unwrap();
            let _ = c.write_all(&ping).await;
            let mut reply = vec![0u8; 256];
            let n = c.read(&mut reply).await.unwrap_or(0);
            (c, String::from_utf8_lossy(&reply[..n]).to_string())
        };
        let active = || tm.get_usage("default").unwrap().active_connections;
        let settle = |want: usize| {
            let tm = Arc::clone(&tm);
            async move {
                for _ in 0..1000 {
                    if tm.get_usage("default").unwrap().active_connections == want {
                        return;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                panic!("active connections never settled at {want}");
            }
        };

        let (c1, r1) = open(ping.clone()).await;
        let (c2, r2) = open(ping.clone()).await;
        assert!(r1.contains("PONG") && r2.contains("PONG"), "{r1:?} {r2:?}");
        assert_eq!(active(), 2);

        // Sends nothing: the refusal is the server's first word, and a client
        // that had sent bytes the server never read would see the close as a
        // reset that can arrive before the refusal does.
        let mut c3 = TcpStream::connect(addr).await.unwrap();
        let mut reply = vec![0u8; 256];
        let n = c3.read(&mut reply).await.unwrap();
        let r3 = String::from_utf8_lossy(&reply[..n]).to_string();
        assert!(
            r3.starts_with("-ERR") && r3.contains("connections (2/2)"),
            "the third connection got {r3:?}"
        );
        let mut rest = [0u8; 16];
        assert_eq!(
            c3.read(&mut rest).await.unwrap_or(0),
            0,
            "a refused connection was left open"
        );
        assert_eq!(active(), 2, "a refused connection took a slot");

        drop(c1);
        settle(1).await;
        let (c4, r4) = open(ping.clone()).await;
        assert!(
            r4.contains("PONG"),
            "a slot given back was not reusable: {r4:?}"
        );

        drop((c2, c4));
        settle(0).await;
    }

    #[tokio::test]
    async fn a_connection_that_closes_mid_transaction_rolls_it_back() {
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = Arc::new(CommandHandler::new(None));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (s, h) = (Arc::clone(&store), Arc::clone(&handler));
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let _ = handle_connection(socket, s, h, None, None, None, None).await;
        });
        let mut client = TcpStream::connect(addr).await.unwrap();
        let send = |parts: &[&str]| {
            let mut bytes = Vec::new();
            cmd(parts).encode(&mut bytes).unwrap();
            bytes
        };
        let begin = send(&["GRAPH.BEGIN"]);
        let create = send(&["GRAPH.QUERY", "default", "CREATE (:T {x: 1})"]);
        client.write_all(&begin).await.unwrap();
        let mut reply = [0u8; 256];
        let _ = client.read(&mut reply).await.unwrap();
        client.write_all(&create).await.unwrap();
        let _ = client.read(&mut reply).await.unwrap();
        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(10), server).await.unwrap().unwrap();
        let guard = crate::store_lock::read(&store).await;
        assert_eq!(guard.node_count(), 0, "a transaction left open by a closed connection kept its write");
        assert!(guard.session_transaction_version().is_none(), "the store still has a transaction open");
    }

    /// #1311 item 5: the transaction deadline had never been tripped.
    ///
    /// `session_transaction_timeout()` was read at BEGIN, `ConnTxn.timed_out`
    /// was set when the deadline fired, and the COMMIT arm had a branch that
    /// produced a specific message for it -- and no test set, tripped or
    /// asserted any of them. A timeout nobody has watched is a timeout nobody
    /// knows the shape of: whether the write is rolled back, whether the store
    /// is left with a transaction open, and what the client is actually told.
    ///
    /// All three are asserted here, because the useful part of a timeout is
    /// not that it fires but what it leaves behind.
    ///
    /// `SAMYAMA_TX_TIMEOUT_SECS` has a one-second floor, so this test costs a
    /// second. It sets the variable for the whole process, which is safe only
    /// because every other transaction test in this binary finishes in
    /// milliseconds and so cannot reach a one-second deadline.
    #[tokio::test]
    async fn a_transaction_left_open_past_its_deadline_is_rolled_back() {
        std::env::set_var("SAMYAMA_TX_TIMEOUT_SECS", "1");

        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = Arc::new(CommandHandler::new(None));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (s, h) = (Arc::clone(&store), Arc::clone(&handler));
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let _ = handle_connection(socket, s, h, None, None, None, None).await;
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        let send = |parts: &[&str]| {
            let mut bytes = Vec::new();
            cmd(parts).encode(&mut bytes).unwrap();
            bytes
        };
        let mut reply = [0u8; 512];

        client.write_all(&send(&["GRAPH.BEGIN"])).await.unwrap();
        let _ = client.read(&mut reply).await.unwrap();
        client
            .write_all(&send(&["GRAPH.QUERY", "default", "CREATE (:T {x: 1})"]))
            .await
            .unwrap();
        let _ = client.read(&mut reply).await.unwrap();

        // The next `store.read()` blocks until the transaction releases its
        // write guard, which happens when the deadline fires. So the wait *is*
        // the measurement, and the elapsed time is asserted below: without it
        // this test passes under the 30-second default too, just thirty times
        // slower, and could not tell a honoured deadline from an ignored one.
        let opened = std::time::Instant::now();

        // 1. The write is gone, and the deadline that removed it was the
        //    configured one.
        {
            let guard = crate::store_lock::read(&store).await;
            let waited = opened.elapsed();
            assert!(
                waited < std::time::Duration::from_secs(5),
                "the transaction held its guard for {waited:?}; the 1s deadline was \
                 not honoured (the 30s default would also end up here, eventually)"
            );
            assert_eq!(
                guard.node_count(),
                0,
                "a transaction past its deadline kept its write"
            );
            assert!(
                guard.session_transaction_version().is_none(),
                "the store still has a transaction open after the deadline"
            );
        }

        // 2. The client is told *why*, not just that nothing is open. The
        //    distinction is the whole point of `timed_out`: "you have no
        //    transaction" and "your transaction was taken away from you" are
        //    different things for an operator to read in a log.
        client.write_all(&send(&["GRAPH.COMMIT"])).await.unwrap();
        let n = client.read(&mut reply).await.unwrap();
        let msg = String::from_utf8_lossy(&reply[..n]).to_string();
        assert!(
            msg.contains("rolled back") && msg.contains("longer than"),
            "the reply must say the transaction timed out, not merely that none is open: {msg}"
        );

        drop(client);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), server).await;
        std::env::remove_var("SAMYAMA_TX_TIMEOUT_SECS");
    }

    /// #1274: a COMMIT that could not be persisted used to log a warning and
    /// reply with the version, so the client was told a write was durable that a
    /// restart would lose. It must be refused and rolled back, in memory and on
    /// disk, where a write that got through before the failure is put back too.
    #[tokio::test]
    async fn a_commit_that_cannot_be_persisted_is_refused_and_rolled_back() {
        let dir = tempfile::TempDir::new().unwrap();
        let pm = Arc::new(PersistenceManager::new(dir.path()).unwrap());
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = CommandHandler::new(Some(Arc::clone(&pm)));
        let mut txn = ConnTxn::default();

        let r = respond(&handler, &cmd(&["GRAPH.QUERY", "default", "CREATE (:P {x: 1})"]), &store, &mut txn, None).await;
        assert!(!is_error(&r), "{r:?}");
        let p = crate::store_lock::read(&store).await.get_nodes_by_label(&crate::graph::Label::new("P"))[0].id;
        // The failure is injected, not provoked with a `max_nodes: Some(1)`
        // quota as it was. A quota is checked before the row is created now, so
        // it refuses the statement rather than the commit and this test would be
        // measuring admission control instead of the durability path it is for
        // (#1483). `fail_next_apply_for_test` fires once, so the commit's apply
        // fails and the repair that follows it succeeds.
        respond(&handler, &cmd(&["GRAPH.BEGIN"]), &store, &mut txn, None).await;
        let r = respond(&handler, &cmd(&["GRAPH.QUERY", "default", "MATCH (p:P) SET p.x = 2 CREATE (:T)"]), &store, &mut txn, None).await;
        assert!(!is_error(&r), "{r:?}");
        pm.fail_next_apply_for_test();
        let r = respond(&handler, &cmd(&["GRAPH.COMMIT"]), &store, &mut txn, None).await;
        assert!(is_error(&r), "a COMMIT that was not persisted reported success: {r:?}");

        let guard = crate::store_lock::read(&store).await;
        assert!(guard.session_transaction_version().is_none(), "the transaction is still open");
        assert_eq!(guard.node_count(), 1, "the refused CREATE is still in memory");
        assert_eq!(guard.node_property(p, "x"), Some(crate::graph::PropertyValue::Integer(1)), "the refused SET is still in memory");
        drop(guard);

        let on_disk = pm.storage().get_node("default", p.as_u64()).unwrap().expect("P left the disk");
        assert_eq!(on_disk.properties.get("x"), Some(&crate::graph::PropertyValue::Integer(1)), "the refused SET reached the disk");
        assert!(pm.storage().get_node("default", p.as_u64() + 1).unwrap().is_none(), "the refused CREATE reached the disk");
    }

    #[test]
    fn test_server_config_default() {
        let config = ServerConfig::default();
        assert_eq!(config.address, "127.0.0.1");
        assert_eq!(config.port, 6379);
        assert_eq!(config.max_connections, 10000);
    }

    #[test]
    fn test_server_creation() {
        let config = ServerConfig::default();
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let server = RespServer::new(config, store);
        // In-memory server should have no persistence
        assert!(server.persistence.is_none());
    }

    #[tokio::test]
    async fn test_connection_handling() {
        // This is a basic test structure
        // Real integration tests would require a running server
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = Arc::new(CommandHandler::new(None));  // No persistence for tests

        // Would need to set up mock socket for full test
        drop(store);
        drop(handler);
    }

    #[test]
    fn test_server_config_custom() {
        let config = ServerConfig {
            address: "0.0.0.0".to_string(),
            port: 16379,
            max_connections: 500,
            data_path: Some("/tmp/samyama_test".to_string()),
        };
        assert_eq!(config.address, "0.0.0.0");
        assert_eq!(config.port, 16379);
        assert_eq!(config.max_connections, 500);
        assert_eq!(config.data_path, Some("/tmp/samyama_test".to_string()));
    }

    #[test]
    fn test_server_config_no_persistence() {
        let config = ServerConfig {
            address: "127.0.0.1".to_string(),
            port: 6379,
            max_connections: 10000,
            data_path: None,
        };
        assert!(config.data_path.is_none());
    }

    #[test]
    fn test_server_config_default_has_data_path() {
        let config = ServerConfig::default();
        assert!(config.data_path.is_some());
        assert_eq!(config.data_path.unwrap(), "./samyama_data");
    }

    #[test]
    fn test_server_config_debug() {
        let config = ServerConfig::default();
        let debug_str = format!("{:?}", config);
        assert!(debug_str.contains("127.0.0.1"));
        assert!(debug_str.contains("6379"));
    }

    #[test]
    fn test_server_config_clone() {
        let config = ServerConfig::default();
        let cloned = config.clone();
        assert_eq!(config.address, cloned.address);
        assert_eq!(config.port, cloned.port);
        assert_eq!(config.max_connections, cloned.max_connections);
        assert_eq!(config.data_path, cloned.data_path);
    }

    #[test]
    fn test_server_new_stores_config() {
        let config = ServerConfig {
            address: "192.168.1.1".to_string(),
            port: 9999,
            max_connections: 42,
            data_path: None,
        };
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let server = RespServer::new(config, store);

        assert_eq!(server.config.address, "192.168.1.1");
        assert_eq!(server.config.port, 9999);
        assert_eq!(server.config.max_connections, 42);
        assert!(server.config.data_path.is_none());
    }

    #[test]
    fn test_server_new_has_no_router() {
        let config = ServerConfig::default();
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let server = RespServer::new(config, store);

        assert!(server.router.is_none());
        assert!(server.proxy.is_none());
        assert!(server.cluster_manager.is_none());
    }

    #[test]
    fn test_server_new_shared_store() {
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let store_clone = Arc::clone(&store);
        let config = ServerConfig::default();
        let server = RespServer::new(config, store);

        // Both Arc references point to the same store
        assert!(Arc::ptr_eq(&server.store, &store_clone));
    }

    #[tokio::test]
    async fn test_server_start_invalid_port_fails() {
        // Bind to a port that we'll then try to bind again
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let config = ServerConfig {
            address: "127.0.0.1".to_string(),
            port,
            max_connections: 10,
            data_path: None,
        };
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let server = RespServer::new(config, store);

        // Starting on already-bound port should fail
        let result = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            server.start(),
        ).await;

        // Either times out (somehow bound) or errors
        assert!(result.is_err() || result.unwrap().is_err());
    }

    #[tokio::test]
    async fn test_handle_connection_close() {
        // Create a TCP pair: a server-side socket and a client-side socket
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = Arc::new(CommandHandler::new(None));

        let client_task = tokio::spawn(async move {
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            // Send a PING inline command
            use tokio::io::AsyncWriteExt;
            stream.write_all(b"PING\r\n").await.unwrap();
            // Read response
            use tokio::io::AsyncReadExt;
            let mut buf = vec![0u8; 256];
            let n = stream.read(&mut buf).await.unwrap();
            assert!(n > 0);
            // Close the connection by dropping
            drop(stream);
        });

        let (socket, _peer) = listener.accept().await.unwrap();
        let result = handle_connection(socket, store, handler, None, None, None, None).await;
        assert!(result.is_ok());

        client_task.await.unwrap();
    }

    #[tokio::test]
    async fn test_handle_connection_resp_command() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = Arc::new(CommandHandler::new(None));

        let client_task = tokio::spawn(async move {
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            use tokio::io::{AsyncWriteExt, AsyncReadExt};
            // Send RESP-formatted PING: *1\r\n$4\r\nPING\r\n
            stream.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
            let mut buf = vec![0u8; 256];
            let n = stream.read(&mut buf).await.unwrap();
            assert!(n > 0);
            // The response should be a simple string "+PONG\r\n"
            let response = String::from_utf8_lossy(&buf[..n]);
            assert!(response.contains("PONG"), "Expected PONG in response, got: {}", response);
            drop(stream);
        });

        let (socket, _peer) = listener.accept().await.unwrap();
        let result = handle_connection(socket, store, handler, None, None, None, None).await;
        assert!(result.is_ok());

        client_task.await.unwrap();
    }

    #[tokio::test]
    async fn test_handle_connection_protocol_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = Arc::new(CommandHandler::new(None));

        let client_task = tokio::spawn(async move {
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            use tokio::io::{AsyncWriteExt, AsyncReadExt};
            // Send invalid RESP data: bad array length
            stream.write_all(b"*abc\r\n").await.unwrap();
            let mut buf = vec![0u8; 256];
            let n = stream.read(&mut buf).await.unwrap();
            // Should get an error response
            let response = String::from_utf8_lossy(&buf[..n]);
            // The old assertion was `contains("ERR") || contains("-")`. Every
            // RESP error frame begins with `-`, and so does any reply carrying
            // a minus sign anywhere, so it was close to unfalsifiable: it could
            // not tell an error from a success that happened to contain a
            // hyphen (#1311).
            //
            // What a client actually needs from a protocol error is that the
            // frame is an error frame, that it is terminated so the client can
            // move on, and that it says what was wrong with the bytes rather
            // than just that something was.
            assert!(
                response.starts_with('-'),
                "a protocol error must come back as a RESP error frame, got: {response:?}"
            );
            assert!(
                response.ends_with("\r\n"),
                "the frame must be terminated or the client hangs: {response:?}"
            );
            assert!(
                response.to_lowercase().contains("protocol error"),
                "the reply must name the class of fault: {response:?}"
            );
            assert!(
                response.contains("array length"),
                "and what was wrong with these bytes -- a bad array length: {response:?}"
            );
            drop(stream);
        });

        let (socket, _peer) = listener.accept().await.unwrap();
        let result = handle_connection(socket, store, handler, None, None, None, None).await;
        // Connection may close after error, which is still OK
        assert!(result.is_ok());

        client_task.await.unwrap();
    }

    // ========== Additional Server Coverage Tests ==========

    #[test]
    fn test_server_with_persistence() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let persistence = Arc::new(
            crate::persistence::PersistenceManager::new(temp_dir.path()).unwrap()
        );
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let config = ServerConfig::default();

        let server = RespServer::new_with_persistence(config, store, persistence);
        assert!(server.persistence.is_some());
        assert!(server.router.is_none());
        assert!(server.proxy.is_none());
        assert!(server.cluster_manager.is_none());
    }

    #[test]
    fn test_server_with_persistence_stores_config() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let persistence = Arc::new(
            crate::persistence::PersistenceManager::new(temp_dir.path()).unwrap()
        );
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let config = ServerConfig {
            address: "0.0.0.0".to_string(),
            port: 16379,
            max_connections: 500,
            data_path: Some("/tmp/test".to_string()),
        };

        let server = RespServer::new_with_persistence(config, store, persistence);
        assert_eq!(server.config.port, 16379);
        assert_eq!(server.config.address, "0.0.0.0");
    }

    #[tokio::test]
    async fn test_handle_connection_graph_query_command() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = Arc::new(CommandHandler::new(None));

        let client_task = tokio::spawn(async move {
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            use tokio::io::{AsyncWriteExt, AsyncReadExt};
            // Use inline command format which is simpler
            stream.write_all(
                b"GRAPH.QUERY default \"MATCH (n) RETURN n\"\r\n"
            ).await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = stream.read(&mut buf).await.unwrap();
            assert!(n > 0, "Expected response from GRAPH.QUERY");
            drop(stream);
        });

        let (socket, _peer) = listener.accept().await.unwrap();
        let result = handle_connection(socket, store, handler, None, None, None, None).await;
        assert!(result.is_ok());

        client_task.await.unwrap();
    }

    #[tokio::test]
    async fn test_handle_connection_multiple_commands() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = Arc::new(CommandHandler::new(None));

        let server_store = Arc::clone(&store);
        let server_handler = Arc::clone(&handler);

        let server_task = tokio::spawn(async move {
            let (socket, _peer) = listener.accept().await.unwrap();
            // handle_connection returns Ok on clean disconnect (n=0)
            let _result = handle_connection(socket, server_store, server_handler, None, None, None, None).await;
        });

        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        use tokio::io::{AsyncWriteExt, AsyncReadExt};

        // Send two PING commands back-to-back
        stream.write_all(b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n").await.unwrap();

        let mut buf = vec![0u8; 1024];
        let n = stream.read(&mut buf).await.unwrap();
        let response = String::from_utf8_lossy(&buf[..n]);
        // Should contain at least one PONG response
        let pong_count = response.matches("PONG").count();
        assert!(pong_count >= 1, "Expected at least one PONG, got: {}", response);

        drop(stream);
        let _ = server_task.await;
    }

    #[test]
    fn test_server_config_address_variants() {
        let configs = vec![
            ("127.0.0.1", 6379),
            ("0.0.0.0", 6379),
            ("localhost", 6380),
            ("192.168.1.100", 9999),
        ];

        for (addr, port) in configs {
            let config = ServerConfig {
                address: addr.to_string(),
                port,
                max_connections: 100,
                data_path: None,
            };
            assert_eq!(config.address, addr);
            assert_eq!(config.port, port);
        }
    }

    /// Construction variants, AUTH edge cases, the accept loop and sharded
    /// forwarding.
    mod coverage {
        use super::*;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        fn resp_cmd(parts: &[&str]) -> Vec<u8> {
            let mut buf = Vec::new();
            cmd(parts).encode(&mut buf).unwrap();
            buf
        }

        /// Send `bytes` on `stream` and read one reply.
        async fn ask(stream: &mut tokio::net::TcpStream, bytes: &[u8]) -> String {
            stream.write_all(bytes).await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = stream.read(&mut buf).await.unwrap();
            String::from_utf8_lossy(&buf[..n]).into_owned()
        }

        /// A port nothing is listening on right now.
        fn free_port() -> u16 {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        }

        async fn connect_when_up(port: u16) -> tokio::net::TcpStream {
            for _ in 0..200 {
                if let Ok(s) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await {
                    return s;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            panic!("the server never started listening on {port}");
        }

        fn config(port: u16) -> ServerConfig {
            ServerConfig {
                address: "127.0.0.1".to_string(),
                port,
                max_connections: 8,
                data_path: None,
            }
        }

        #[tokio::test]
        async fn a_server_built_with_shared_tenants_exposes_that_registry() {
            let tm = Arc::new(crate::persistence::TenantManager::new());
            let store = Arc::new(RwLock::new(GraphStore::new()));
            let server = RespServer::new_with_tenants(config(0), store, None, Arc::clone(&tm));
            assert!(Arc::ptr_eq(&server.tenant_manager(), &tm));
            assert!(server.persistence.is_none());
            assert!(server.credentials.is_none());

            let dir = tempfile::tempdir().unwrap();
            let pm = Arc::new(PersistenceManager::new(dir.path()).unwrap());
            let store = Arc::new(RwLock::new(GraphStore::new()));
            let server =
                RespServer::new_with_tenants(config(0), store, Some(Arc::clone(&pm)), Arc::clone(&tm));
            assert!(server.persistence.is_some());
            assert!(
                Arc::ptr_eq(&server.tenant_manager(), &tm),
                "the given registry wins"
            );
        }

        #[tokio::test]
        async fn with_sharding_installs_the_router_proxy_and_cluster() {
            let store = Arc::new(RwLock::new(GraphStore::new()));
            let router = Arc::new(Router::new(1));
            let cluster = cluster_with(&[(1, "127.0.0.1:1".into())]);
            let server = RespServer::new(config(0), store).with_sharding(
                Arc::clone(&router),
                Arc::new(Proxy::new()),
                Arc::clone(&cluster),
            );
            assert!(Arc::ptr_eq(server.router.as_ref().unwrap(), &router));
            assert!(server.proxy.is_some());
            assert!(Arc::ptr_eq(
                server.cluster_manager.as_ref().unwrap(),
                &cluster
            ));
        }

        #[tokio::test]
        async fn auth_with_the_wrong_arity_or_no_credentials_configured_is_refused() {
            let store = Arc::new(RwLock::new(GraphStore::new()));
            let handler = CommandHandler::new(None);
            let c = creds(&[&format!("svc:{TEST_DIGEST}")]);
            let mut txn = ConnTxn::default();
            let r = respond(
                &handler,
                &cmd(&["AUTH", "test"]),
                &store,
                &mut txn,
                Some(&c),
            )
            .await;
            assert_eq!(
                r,
                RespValue::Error("ERR wrong number of arguments for 'auth' command".into())
            );
            let r = respond(
                &handler,
                &cmd(&["AUTH", "svc", "test"]),
                &store,
                &mut txn,
                None,
            )
            .await;
            assert_eq!(
                r,
                RespValue::Error("ERR Client sent AUTH, but no password is set".into())
            );
            assert!(txn.authenticated_as.is_none());
        }

        #[tokio::test]
        async fn start_serves_connections_until_stopped() {
            let port = free_port();
            let store = Arc::new(RwLock::new(GraphStore::new()));
            let server = RespServer::new(config(port), store);
            let task = tokio::spawn(async move { server.start().await.map_err(|e| e.to_string()) });

            let mut s = connect_when_up(port).await;
            assert_eq!(ask(&mut s, b"PING\r\n").await, "+PONG\r\n");
            let reply = ask(
                &mut s,
                &resp_cmd(&["GRAPH.QUERY", "default", "RETURN 1 AS one"]),
            )
            .await;
            assert_eq!(reply, "*2\r\n*1\r\n$3\r\none\r\n*1\r\n:1\r\n");
            drop(s);
            task.abort();
        }

        #[tokio::test]
        async fn a_server_with_credentials_refuses_an_unauthenticated_connection() {
            let port = free_port();
            let store = Arc::new(RwLock::new(GraphStore::new()));
            let server = RespServer::new(config(port), store)
                .with_credentials(Arc::new(creds(&[&format!("svc:{TEST_DIGEST}")])));
            let task = tokio::spawn(async move { server.start().await.map_err(|e| e.to_string()) });

            let mut s = connect_when_up(port).await;
            let r = ask(&mut s, &resp_cmd(&["GRAPH.LIST"])).await;
            assert_eq!(r, "-NOAUTH Authentication required.\r\n");
            assert_eq!(
                ask(&mut s, &resp_cmd(&["AUTH", "svc", "test"])).await,
                "+OK\r\n"
            );
            let r = ask(&mut s, &resp_cmd(&["GRAPH.LIST"])).await;
            assert_eq!(r, "*1\r\n$7\r\ndefault\r\n");
            drop(s);
            task.abort();
        }

        #[tokio::test]
        async fn an_incomplete_frame_gets_no_reply_before_the_client_closes() {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let store = Arc::new(RwLock::new(GraphStore::new()));
            let handler = Arc::new(CommandHandler::new(None));
            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                handle_connection(socket, store, handler, None, None, None, None)
                    .await
                    .map_err(|e| e.to_string())
            });

            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            s.write_all(b"*1\r\n$4\r\nPI").await.unwrap();
            s.shutdown().await.unwrap();
            let mut rest = Vec::new();
            s.read_to_end(&mut rest).await.unwrap();
            assert!(
                rest.is_empty(),
                "an incomplete frame was answered: {rest:?}"
            );
            assert_eq!(server.await.unwrap(), Ok(()));
        }

        /// A single-shot stand-in for another node: answers whatever it is
        /// sent with `reply` and closes.
        async fn fake_node(reply: &'static [u8]) -> (String, tokio::task::JoinHandle<Vec<u8>>) {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = l.local_addr().unwrap().to_string();
            let h = tokio::spawn(async move {
                let (mut sock, _) = l.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                sock.write_all(reply).await.unwrap();
                buf.truncate(n);
                buf
            });
            (addr, h)
        }

        async fn sharded_connection(
            router: Arc<Router>,
            cluster: Arc<ClusterManager>,
        ) -> (tokio::net::TcpStream, tokio::task::JoinHandle<()>) {
            sharded_connection_with(router, cluster, Proxy::new()).await
        }

        async fn sharded_connection_with(
            router: Arc<Router>,
            cluster: Arc<ClusterManager>,
            proxy: Proxy,
        ) -> (tokio::net::TcpStream, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let store = Arc::new(RwLock::new(GraphStore::new()));
            let handler = Arc::new(CommandHandler::new(None));
            let proxy = Arc::new(proxy);
            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let _ = handle_connection(
                    socket,
                    store,
                    handler,
                    Some(router),
                    Some(proxy),
                    Some(cluster),
                    None,
                )
                .await;
            });
            (tokio::net::TcpStream::connect(addr).await.unwrap(), server)
        }

        fn cluster_with(nodes: &[(u64, String)]) -> Arc<ClusterManager> {
            let mut cfg = crate::raft::ClusterConfig::new("test".into(), 1);
            for (id, addr) in nodes {
                cfg.add_node(*id, addr.clone(), true);
            }
            Arc::new(ClusterManager::new(cfg).unwrap())
        }

        #[tokio::test]
        async fn a_command_for_a_remote_tenant_is_forwarded_and_its_reply_relayed() {
            let (remote_addr, remote) = fake_node(b"+FROM-REMOTE\r\n").await;
            let router = Arc::new(Router::new(1));
            router.update_route("remote".into(), 2);
            let cluster = cluster_with(&[(1, "127.0.0.1:1".into()), (2, remote_addr)]);
            let (mut s, server) = sharded_connection(router, cluster).await;

            let sent = resp_cmd(&["GRAPH.QUERY", "remote", "RETURN 1"]);
            assert_eq!(ask(&mut s, &sent).await, "+FROM-REMOTE\r\n");
            assert_eq!(
                remote.await.unwrap(),
                sent,
                "the command was re-encoded unchanged"
            );

            // Not routed: a non-GRAPH command, and a tenant with no route, are local.
            assert_eq!(
                ask(&mut s, &resp_cmd(&["ECHO", "remote"])).await,
                "$6\r\nremote\r\n"
            );
            let r = ask(
                &mut s,
                &resp_cmd(&["GRAPH.QUERY", "default", "RETURN 2 AS two"]),
            )
            .await;
            assert_eq!(r, "*2\r\n*1\r\n$3\r\ntwo\r\n*1\r\n:2\r\n");
            drop(s);
            server.await.unwrap();
        }

        #[tokio::test]
        async fn a_route_to_an_unreachable_node_is_an_error_reply() {
            let router = Arc::new(Router::new(1));
            router.update_route("remote".into(), 2);
            // Nothing listens on node 2's address.
            let dead = format!("127.0.0.1:{}", free_port());
            let cluster = cluster_with(&[(1, "127.0.0.1:1".into()), (2, dead)]);
            let (mut s, server) = sharded_connection(router, cluster).await;

            let r = ask(&mut s, &resp_cmd(&["GRAPH.QUERY", "remote", "RETURN 1"])).await;
            assert!(
                r.starts_with("-ERR routing failed: Failed to connect"),
                "{r}"
            );
            drop(s);
            server.await.unwrap();
        }

        /// #2002 from the client's side: a peer that takes the command and
        /// never answers used to leave the client waiting forever, with the
        /// connection unusable. Now the client gets `routing failed` once the
        /// proxy's reply limit passes, and the same connection still works.
        #[tokio::test]
        async fn a_route_to_a_node_that_never_answers_is_an_error_reply_not_a_hang() {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let hung_addr = l.local_addr().unwrap().to_string();
            let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
            let hung = tokio::spawn(async move {
                let (mut sock, _) = l.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let _ = sock.read(&mut buf).await.unwrap();
                let _ = done_rx.await; // never answers, never closes
            });
            let router = Arc::new(Router::new(1));
            router.update_route("remote".into(), 2);
            let cluster = cluster_with(&[(1, "127.0.0.1:1".into()), (2, hung_addr)]);
            let limit = std::time::Duration::from_millis(300);
            let proxy = Proxy::with_timeouts(std::time::Duration::from_secs(1), Some(limit));
            let (mut s, server) = sharded_connection_with(router, cluster, proxy).await;

            let r = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                ask(&mut s, &resp_cmd(&["GRAPH.QUERY", "remote", "RETURN 1"])),
            )
            .await
            .expect("the client was still waiting after 10s: the forward has no deadline");
            assert!(
                r.starts_with("-ERR routing failed: Failed to read from")
                    && r.contains("no complete reply after"),
                "{r}"
            );
            // The connection is not wedged: a local command is answered next.
            assert_eq!(
                ask(&mut s, &resp_cmd(&["ECHO", "still-here"])).await,
                "$10\r\nstill-here\r\n"
            );
            let _ = done_tx.send(());
            hung.await.unwrap();
            drop(s);
            server.await.unwrap();
        }

        #[tokio::test]
        async fn a_route_to_a_node_missing_from_the_cluster_is_served_locally() {
            let router = Arc::new(Router::new(1));
            router.update_route("ghost".into(), 9);
            router.update_route("default".into(), 1);
            let cluster = cluster_with(&[(1, "127.0.0.1:1".into())]);
            let (mut s, server) = sharded_connection(router, cluster).await;

            // Node 9 has no address, so the command is handled here -- and
            // this build refuses the graph name.
            let r = ask(&mut s, &resp_cmd(&["GRAPH.QUERY", "ghost", "RETURN 1"])).await;
            assert!(
                r.starts_with("-ERR this build serves a single graph"),
                "{r}"
            );
            // A tenant routed to this node is local too.
            let r = ask(
                &mut s,
                &resp_cmd(&["GRAPH.QUERY", "default", "RETURN 3 AS t"]),
            )
            .await;
            assert_eq!(r, "*2\r\n*1\r\n$1\r\nt\r\n*1\r\n:3\r\n");
            drop(s);
            server.await.unwrap();
        }
    }

    /// #2216: a grant authenticates with one-argument AUTH, is held to its
    /// caveats on every query path, may use no other command, and a revocation
    /// by an admin on another connection refuses its very next statement.
    #[tokio::test]
    async fn a_grant_is_enforced_over_resp_and_revocation_stops_it() {
        use crate::auth::grant::{test_authority, Caveats, Op};
        let authority = test_authority();
        let g = authority
            .mint(
                None,
                &Caveats {
                    exp: Some(crate::auth::grant::now_secs() + 600),
                    tenants: Some(vec!["default".into()]),
                    ops: Some(vec![Op::CreateNode { labels: Some(vec!["Finding".into()]) }]),
                    ..Default::default()
                },
            )
            .unwrap();
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let handler = CommandHandler::new(None);
        let c = creds(&[&format!("ops:{TEST_DIGEST}")]);

        let mut agent = ConnTxn::default();
        let r = respond(&handler, &cmd(&["AUTH", "sg1.garbage"]), &store, &mut agent, Some(&c)).await;
        assert!(is_error(&r) && agent.authenticated_as.is_none(), "{r:?}");
        let r = respond(&handler, &cmd(&["AUTH", &g.token]), &store, &mut agent, Some(&c)).await;
        assert!(!is_error(&r), "{r:?}");

        let ok = cmd(&["GRAPH.QUERY", "default", "CREATE (:Finding)"]);
        assert!(!is_error(&respond(&handler, &ok, &store, &mut agent, Some(&c)).await));
        for refused in [
            cmd(&["GRAPH.QUERY", "default", "MATCH (n) DETACH DELETE n"]),
            cmd(&["GRAPH.QUERY", "default", "CREATE (:Person)"]),
            cmd(&["GRAPH.QUERY", "other", "CREATE (:Finding)"]),
            cmd(&["GRAPH.DELETE", "default"]),
            cmd(&["GRAPH.LIST"]),
            cmd(&["AUTH.REVOKE", &g.id]),
        ] {
            let r = respond(&handler, &refused, &store, &mut agent, Some(&c)).await;
            assert!(matches!(&r, RespValue::Error(e) if e.contains("unauthorized")), "{refused:?} answered {r:?}");
        }
        // Inside a transaction too.
        respond(&handler, &cmd(&["GRAPH.BEGIN"]), &store, &mut agent, Some(&c)).await;
        let r = respond(&handler, &cmd(&["GRAPH.QUERY", "default", "MATCH (n) DELETE n"]), &store, &mut agent, Some(&c)).await;
        assert!(is_error(&r), "{r:?}");
        respond(&handler, &cmd(&["GRAPH.ROLLBACK"]), &store, &mut agent, Some(&c)).await;
        assert_eq!(crate::store_lock::read(&store).await.node_count(), 1);

        let mut admin = ConnTxn::default();
        assert!(!is_error(&respond(&handler, &cmd(&["AUTH", "ops", "test"]), &store, &mut admin, Some(&c)).await));
        let r = respond(&handler, &cmd(&["AUTH.REVOKE", &g.id]), &store, &mut admin, Some(&c)).await;
        assert!(!is_error(&r), "{r:?}");
        let r = respond(&handler, &ok, &store, &mut agent, Some(&c)).await;
        assert!(matches!(&r, RespValue::Error(e) if e.contains("revoked")), "{r:?}");
        assert_eq!(crate::store_lock::read(&store).await.node_count(), 1);
    }

    /// #2176: the RESP side of the idempotency key, through the same
    /// per-connection dispatch a socket uses.
    mod idempotency_key {
        use super::*;

        async fn ask(
            handler: &CommandHandler,
            store: &Arc<RwLock<GraphStore>>,
            txn: &mut ConnTxn,
            parts: &[&str],
        ) -> RespValue {
            respond(handler, &cmd(parts), store, txn, None).await
        }

        async fn count(
            handler: &CommandHandler,
            store: &Arc<RwLock<GraphStore>>,
            label: &str,
        ) -> i64 {
            let q = format!("MATCH (n:{label}) RETURN count(n)");
            match ask(
                handler,
                store,
                &mut ConnTxn::default(),
                &["GRAPH.QUERY", "default", &q],
            )
            .await
            {
                RespValue::Array(rows) => match &rows[1] {
                    RespValue::Array(cells) => match cells[0] {
                        RespValue::Integer(n) => n,
                        ref other => panic!("count was {other:?}"),
                    },
                    other => panic!("row was {other:?}"),
                },
                other => panic!("count failed: {other:?}"),
            }
        }

        #[tokio::test]
        async fn the_same_key_twice_creates_one_node_and_replays_the_reply() {
            let (handler, store) = (
                CommandHandler::new(None),
                Arc::new(RwLock::new(GraphStore::new())),
            );
            let mut c = ConnTxn::default();
            let q = [
                "GRAPH.QUERY",
                "default",
                "CREATE (n:Order {id: $id}) RETURN n.id",
                "id",
                "7",
                "IDEMPOTENCY_KEY",
                "o-7",
            ];
            let first = ask(&handler, &store, &mut c, &q).await;
            assert!(!is_error(&first), "{first:?}");
            let second = ask(&handler, &store, &mut c, &q).await;
            assert_eq!(second, first, "the first reply");
            assert_eq!(count(&handler, &store, "Order").await, 1);

            // The pair may come first and in any case; it is not a parameter.
            let lower = [
                "GRAPH.QUERY",
                "default",
                "CREATE (n:Order {id: $id}) RETURN n.id",
                "idempotency_key",
                "o-7",
                "id",
                "7",
            ];
            assert_eq!(ask(&handler, &store, &mut c, &lower).await, first);
            assert_eq!(count(&handler, &store, "Order").await, 1);

            // Without a key a repeated write still runs twice.
            ask(
                &handler,
                &store,
                &mut c,
                &["GRAPH.QUERY", "default", "CREATE (:Plain)"],
            )
            .await;
            ask(
                &handler,
                &store,
                &mut c,
                &["GRAPH.QUERY", "default", "CREATE (:Plain)"],
            )
            .await;
            assert_eq!(count(&handler, &store, "Plain").await, 2);
        }

        #[tokio::test]
        async fn a_key_reused_for_a_different_request_is_refused_and_not_run() {
            let (handler, store) = (
                CommandHandler::new(None),
                Arc::new(RwLock::new(GraphStore::new())),
            );
            let mut c = ConnTxn::default();
            ask(
                &handler,
                &store,
                &mut c,
                &[
                    "GRAPH.QUERY",
                    "default",
                    "CREATE (:A)",
                    "IDEMPOTENCY_KEY",
                    "k",
                ],
            )
            .await;
            let other = ask(
                &handler,
                &store,
                &mut c,
                &[
                    "GRAPH.QUERY",
                    "default",
                    "CREATE (:B)",
                    "IDEMPOTENCY_KEY",
                    "k",
                ],
            )
            .await;
            assert!(
                matches!(&other, RespValue::Error(e) if e.contains("IdempotencyKeyReused")),
                "{other:?}"
            );
            assert_eq!(count(&handler, &store, "B").await, 0);
        }

        #[tokio::test]
        async fn a_malformed_or_doubled_key_is_refused_not_ignored() {
            let (handler, store) = (
                CommandHandler::new(None),
                Arc::new(RwLock::new(GraphStore::new())),
            );
            let mut c = ConnTxn::default();
            for q in [
                &[
                    "GRAPH.QUERY",
                    "default",
                    "CREATE (:Bad)",
                    "IDEMPOTENCY_KEY",
                    "has space",
                ][..],
                &[
                    "GRAPH.QUERY",
                    "default",
                    "CREATE (:Bad)",
                    "IDEMPOTENCY_KEY",
                    "a",
                    "IDEMPOTENCY_KEY",
                    "b",
                ][..],
            ] {
                assert!(is_error(&ask(&handler, &store, &mut c, q).await), "{q:?}");
            }
            assert_eq!(count(&handler, &store, "Bad").await, 0);
        }

        #[tokio::test]
        async fn a_failed_write_is_not_remembered_and_its_retry_runs() {
            let (handler, store) = (
                CommandHandler::new(None),
                Arc::new(RwLock::new(GraphStore::new())),
            );
            let mut c = ConnTxn::default();
            ask(
                &handler,
                &store,
                &mut c,
                &[
                    "GRAPH.QUERY",
                    "default",
                    "CREATE CONSTRAINT FOR (n:U) REQUIRE n.id IS UNIQUE",
                ],
            )
            .await;
            ask(
                &handler,
                &store,
                &mut c,
                &["GRAPH.QUERY", "default", "CREATE (:U {id: 1})"],
            )
            .await;
            let q = [
                "GRAPH.QUERY",
                "default",
                "CREATE (:U {id: 1})",
                "IDEMPOTENCY_KEY",
                "u",
            ];
            assert!(is_error(&ask(&handler, &store, &mut c, &q).await));
            ask(
                &handler,
                &store,
                &mut c,
                &["GRAPH.QUERY", "default", "MATCH (n:U) DELETE n"],
            )
            .await;
            assert!(
                !is_error(&ask(&handler, &store, &mut c, &q).await),
                "the retry did not run"
            );
            assert_eq!(count(&handler, &store, "U").await, 1);
        }

        #[tokio::test]
        async fn a_key_on_a_statement_inside_a_transaction_is_refused() {
            let (handler, store) = (
                CommandHandler::new(None),
                Arc::new(RwLock::new(GraphStore::new())),
            );
            let mut c = ConnTxn::default();
            ask(&handler, &store, &mut c, &["GRAPH.BEGIN"]).await;
            let r = ask(
                &handler,
                &store,
                &mut c,
                &[
                    "GRAPH.QUERY",
                    "default",
                    "CREATE (:T)",
                    "IDEMPOTENCY_KEY",
                    "k",
                ],
            )
            .await;
            assert!(
                matches!(&r, RespValue::Error(e) if e.contains("GRAPH.COMMIT")),
                "{r:?}"
            );
            ask(&handler, &store, &mut c, &["GRAPH.COMMIT"]).await;
            assert_eq!(count(&handler, &store, "T").await, 0);
        }

        /// The connection dropped before the COMMIT reply arrived, and the
        /// client runs the transaction again from GRAPH.BEGIN under its key.
        #[tokio::test]
        async fn a_transaction_run_again_under_a_committed_key_is_rolled_back() {
            async fn run(
                handler: &CommandHandler,
                store: &Arc<RwLock<GraphStore>>,
                c: &mut ConnTxn,
            ) -> RespValue {
                ask(handler, store, c, &["GRAPH.BEGIN"]).await;
                ask(
                    handler,
                    store,
                    c,
                    &["GRAPH.QUERY", "default", "CREATE (:Paid)"],
                )
                .await;
                ask(
                    handler,
                    store,
                    c,
                    &["GRAPH.COMMIT", "IDEMPOTENCY_KEY", "pay-1"],
                )
                .await
            }
            let (handler, store) = (
                CommandHandler::new(None),
                Arc::new(RwLock::new(GraphStore::new())),
            );
            let first = run(&handler, &store, &mut ConnTxn::default()).await;
            assert!(matches!(first, RespValue::Integer(_)), "{first:?}");
            let mut again = ConnTxn::default();
            let second = run(&handler, &store, &mut again).await;
            assert_eq!(second, first, "the first commit's reply");
            assert!(again.open.is_none(), "the re-run still holds the lock");
            assert_eq!(count(&handler, &store, "Paid").await, 1);
        }

        #[tokio::test]
        async fn a_refused_commit_key_leaves_the_transaction_open() {
            let (handler, store) = (
                CommandHandler::new(None),
                Arc::new(RwLock::new(GraphStore::new())),
            );
            let mut c = ConnTxn::default();
            ask(
                &handler,
                &store,
                &mut c,
                &[
                    "GRAPH.QUERY",
                    "default",
                    "CREATE (:Other)",
                    "IDEMPOTENCY_KEY",
                    "shared",
                ],
            )
            .await;
            ask(&handler, &store, &mut c, &["GRAPH.BEGIN"]).await;
            ask(
                &handler,
                &store,
                &mut c,
                &["GRAPH.QUERY", "default", "CREATE (:Mine)"],
            )
            .await;
            for q in [
                &["GRAPH.COMMIT", "IDEMPOTENCY_KEY", "shared"][..],
                &["GRAPH.COMMIT", "IDEMPOTENCY_KEY", "has space"][..],
                &["GRAPH.COMMIT", "extra"][..],
            ] {
                let r = ask(&handler, &store, &mut c, q).await;
                assert!(is_error(&r), "{q:?} answered {r:?}");
                assert!(c.open.is_some(), "{q:?} closed the transaction");
            }
            assert!(matches!(
                ask(&handler, &store, &mut c, &["GRAPH.COMMIT"]).await,
                RespValue::Integer(_)
            ));
            assert_eq!(count(&handler, &store, "Mine").await, 1);
        }

        /// The record is written with the rows, so it survives a restart.
        #[tokio::test]
        async fn keys_survive_a_restart() {
            let dir = tempfile::tempdir().unwrap();
            let q = [
                "GRAPH.QUERY",
                "default",
                "CREATE (:Durable)",
                "IDEMPOTENCY_KEY",
                "d-1",
            ];
            let (first, committed) = {
                let pm = Arc::new(crate::persistence::PersistenceManager::new(dir.path()).unwrap());
                let (handler, store) = (
                    CommandHandler::new(Some(pm)),
                    Arc::new(RwLock::new(GraphStore::new())),
                );
                let mut c = ConnTxn::default();
                let first = ask(&handler, &store, &mut c, &q).await;
                ask(&handler, &store, &mut c, &["GRAPH.BEGIN"]).await;
                ask(
                    &handler,
                    &store,
                    &mut c,
                    &["GRAPH.QUERY", "default", "CREATE (:InTx)"],
                )
                .await;
                let committed = ask(
                    &handler,
                    &store,
                    &mut c,
                    &["GRAPH.COMMIT", "IDEMPOTENCY_KEY", "t-1"],
                )
                .await;
                (first, committed)
            };
            assert!(
                !is_error(&first) && !is_error(&committed),
                "{first:?} {committed:?}"
            );

            let pm = Arc::new(crate::persistence::PersistenceManager::new(dir.path()).unwrap());
            let mut recovered = GraphStore::new();
            pm.recover_into("default", &mut recovered).unwrap();
            let (handler, store) = (
                CommandHandler::new(Some(pm)),
                Arc::new(RwLock::new(recovered)),
            );
            let mut c = ConnTxn::default();
            assert_eq!(ask(&handler, &store, &mut c, &q).await, first);
            ask(&handler, &store, &mut c, &["GRAPH.BEGIN"]).await;
            ask(
                &handler,
                &store,
                &mut c,
                &["GRAPH.QUERY", "default", "CREATE (:InTx)"],
            )
            .await;
            assert_eq!(
                ask(
                    &handler,
                    &store,
                    &mut c,
                    &["GRAPH.COMMIT", "IDEMPOTENCY_KEY", "t-1"]
                )
                .await,
                committed
            );
            assert_eq!(count(&handler, &store, "Durable").await, 1);
            assert_eq!(count(&handler, &store, "InTx").await, 1);
        }

        /// A replay is answered only to a credential that may run the write:
        /// a read-only one gets the refusal, not the first caller's reply.
        #[tokio::test]
        async fn a_replay_is_refused_to_a_credential_that_may_not_write() {
            let (handler, store) = (
                CommandHandler::new(None),
                Arc::new(RwLock::new(GraphStore::new())),
            );
            let c = creds(&[
                &format!("svc:{TEST_DIGEST}"),
                &format!("ro:{TEST_DIGEST}:roles=read"),
            ]);
            let q = cmd(&[
                "GRAPH.QUERY",
                "default",
                "CREATE (n:Order {id: 1}) RETURN n.id",
                "IDEMPOTENCY_KEY",
                "o-1",
            ]);
            let mut writer = ConnTxn::default();
            respond(
                &handler,
                &cmd(&["AUTH", "svc", "test"]),
                &store,
                &mut writer,
                Some(&c),
            )
            .await;
            let first = respond(&handler, &q, &store, &mut writer, Some(&c)).await;
            assert!(!is_error(&first), "{first:?}");

            let mut reader = ConnTxn::default();
            respond(
                &handler,
                &cmd(&["AUTH", "ro", "test"]),
                &store,
                &mut reader,
                Some(&c),
            )
            .await;
            let r = respond(&handler, &q, &store, &mut reader, Some(&c)).await;
            assert!(
                matches!(&r, RespValue::Error(e) if e.contains("Write")),
                "a read-only credential was answered {r:?}"
            );
            assert_eq!(
                respond(&handler, &q, &store, &mut writer, Some(&c)).await,
                first
            );
        }
    }
}

//! SamyamaClient trait — the unified interface for embedded and remote modes

use std::collections::HashMap;

use async_trait::async_trait;
use crate::error::{SamyamaError, SamyamaResult};
use crate::models::{QueryResult, ServerStatus};

/// Unified client interface for the Samyama graph database.
///
/// Implemented by:
/// - `EmbeddedClient` — in-process, no network (for examples, tests, embedded use)
/// - `RemoteClient` — connects to a running Samyama server via HTTP
#[async_trait]
pub trait SamyamaClient: Send + Sync {
    /// Execute a read-write Cypher query
    async fn query(&self, graph: &str, cypher: &str) -> SamyamaResult<QueryResult>;

    /// Execute a read-only Cypher query
    async fn query_readonly(&self, graph: &str, cypher: &str) -> SamyamaResult<QueryResult>;

    /// Execute a read-write Cypher query with `params` bound as `$name` (#2215).
    ///
    /// The values reach the executor as bindings, never as query text, so a
    /// quote in a value is a character in it, not syntax, and `42` stays a
    /// number. The default serves an empty map and refuses any other, for an
    /// implementation outside this crate that has no way to bind.
    async fn query_with_params(
        &self,
        graph: &str,
        cypher: &str,
        params: &HashMap<String, serde_json::Value>,
    ) -> SamyamaResult<QueryResult> {
        if !params.is_empty() {
            return Err(SamyamaError::QueryError("this client cannot bind parameters".into()));
        }
        self.query(graph, cypher).await
    }

    /// `query_readonly` with `params` bound as `$name`; see `query_with_params`.
    async fn query_readonly_with_params(
        &self,
        graph: &str,
        cypher: &str,
        params: &HashMap<String, serde_json::Value>,
    ) -> SamyamaResult<QueryResult> {
        if !params.is_empty() {
            return Err(SamyamaError::QueryError("this client cannot bind parameters".into()));
        }
        self.query_readonly(graph, cypher).await
    }

    /// Delete a graph
    async fn delete_graph(&self, graph: &str) -> SamyamaResult<()>;

    /// List all graphs
    async fn list_graphs(&self) -> SamyamaResult<Vec<String>>;

    /// Get server status
    async fn status(&self) -> SamyamaResult<ServerStatus>;

    /// Ping the server
    async fn ping(&self) -> SamyamaResult<String>;

    /// Run `CALL algo.simulateCascade(disruptions, config)` over embedded or remote HTTP (`#2648`).
    async fn simulate_cascade(
        &self,
        graph: &str,
        disruptions_cypher: &str,
        config_cypher: &str,
        write_mode: bool,
    ) -> SamyamaResult<QueryResult> {
        let cypher = format!(
            "CALL algo.simulateCascade({disruptions_cypher}, {config_cypher}) \
             YIELD entity_id, entity_kind, horizon_sec, predicted_delay_sec, utilization_pct, \
                   queue_len, state, onset_sec, affected_agents, causal_path \
             RETURN entity_id, entity_kind, horizon_sec, predicted_delay_sec, utilization_pct, \
                    queue_len, state, onset_sec, affected_agents, causal_path"
        );
        if write_mode {
            self.query(graph, &cypher).await
        } else {
            self.query_readonly(graph, &cypher).await
        }
    }
}

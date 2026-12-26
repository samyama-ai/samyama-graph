//! SamyamaClient trait — the unified interface for embedded and remote modes

use async_trait::async_trait;
use crate::error::SamyamaResult;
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

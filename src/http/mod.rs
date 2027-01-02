//! HTTP module for Web UI and REST API

pub mod server;
pub mod cdc;
pub mod cluster;
pub mod evidence;
pub mod grants;
pub mod handler;
pub mod optimize;
pub mod plan_diagram;
pub mod queries;
pub mod signals;
pub mod tenants;
pub mod transactions;
pub mod uc_problems;
pub mod vector;
pub mod structure;
pub mod subgraphs;
pub mod sparql;
pub mod subscribe;
pub mod sql;
pub mod mcp;
pub mod memory_gateway;
pub mod icons;
pub mod mem0;

pub use server::HttpServer;

/// Build an axum Router wired with the optimize endpoints, for integration
/// tests that don't need the full visualizer / graph routes.
pub fn build_router_for_tests(_store: std::sync::Arc<tokio::sync::RwLock<crate::graph::GraphStore>>) -> axum::Router {
    use std::sync::Arc;
    let state = Arc::new(optimize::OptimizeState::default());
    optimize::router().with_state(state)
}

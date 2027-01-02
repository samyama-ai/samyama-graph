//! Sharding and Distributed Routing module
//!
//! Implements Tenant-Level Sharding (Phase 10) and Partition/Cut-Aware Placement (PERF-13, #2591).

pub mod placement;
pub mod router;
pub mod proxy;
pub mod topology;

pub use router::{Router, RouteResult};
pub use proxy::Proxy;
pub use topology::{ShardRow, ShardTopology};
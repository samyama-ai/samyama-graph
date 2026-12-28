//! Sharding and Distributed Routing module
//!
//! Implements Tenant-Level Sharding (Phase 10) and Partition/Cut-Aware Placement (PERF-13, #2591).

pub mod placement;
// The planner's network costs read `placement`. Routing and proxying are the
// network side.
#[cfg(feature = "server")]
pub mod router;
#[cfg(feature = "server")]
pub mod proxy;

#[cfg(feature = "server")]
pub use router::{Router, RouteResult};
#[cfg(feature = "server")]
pub use proxy::Proxy;
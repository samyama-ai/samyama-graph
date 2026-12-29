pub mod algorithms;
pub mod benchmarks;
pub mod budget;
pub mod common;
pub mod constraints;
pub mod interop;
pub mod linear;
pub mod moo;
pub mod reroute;
pub mod stats;

/// Re-export common types
pub use common::*;

/// Initialize the optimization engine
pub fn init() {
    tracing::info!("Samyama Optimization Engine Initialized");
}

#[cfg(test)]
#[path = "lib_cov_tests.rs"]
mod cov_tests;
#[cfg(test)]
mod interop_tests;

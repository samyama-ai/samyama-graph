//! The engine's self-contained `unsafe` modules, compiled from `src/` for
//! Miri. See `Cargo.toml` for why this is a separate crate.

#[path = "../../../src/vector/distance.rs"]
pub mod distance;

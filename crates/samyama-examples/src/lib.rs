//! Nothing to import. This crate holds the examples, dataset loaders,
//! benchmarks and tests that drive the engine through `samyama-sdk` (#1757);
//! they are its `examples/`, `benches/` and `tests/` targets.
//!
//! They used to be the engine crate's own targets, which needed `samyama-sdk`
//! as a dev-dependency of `samyama` while `samyama-sdk` depends on `samyama`:
//! a cycle that Cargo builds but that stops either crate being released on its
//! own. The workspace lists this crate in `default-members`, so
//! `cargo run --example <name>` and `cargo bench --bench <name>` from the
//! repository root find these targets as before.

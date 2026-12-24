//! The clocks the engine reads (HW-14, #1692).
//!
//! `std::time`, except in a browser build: there `Instant::now` and
//! `SystemTime::now` compile and then panic, so the same types come from
//! `web-time`, which asks JavaScript. Engine code takes them from here;
//! `tests/without_rocksdb.rs` checks that it does.

#[cfg(not(all(target_family = "wasm", target_os = "unknown")))]
pub use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
#[cfg(all(target_family = "wasm", target_os = "unknown"))]
pub use web_time::{Duration, Instant, SystemTime, UNIX_EPOCH};

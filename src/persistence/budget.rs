//! # Runtime resource profiles and RocksDB memory budgets (#2374)
//!
//! A profile names a class of host and fixes how much memory and how many
//! threads RocksDB may use on it:
//!
//! | Profile | Write buffer per column family | Block cache | Background jobs |
//! |---|---|---|---|
//! | `server` (default) | 64 MiB x 2 | RocksDB default: 32 MiB per column family, not shared | RocksDB default (2) |
//! | `workstation` | 32 MiB x 2 | 128 MiB, shared | 4 |
//! | `edge` | 8 MiB x 2 | 32 MiB, shared | 2 |
//! | `micro` | 2 MiB x 2 | 8 MiB, shared | 1 |
//!
//! ## `server` is what the engine already ran with
//!
//! `server` is the default, so it has to be exactly what `PersistentStorage::open`
//! did before profiles existed, and what it did is not what its source said.
//! The old code set `64 MB x 3` on the **database** `Options`, but every column
//! family, `default` included, was opened from its own descriptor with its own
//! `Options`, and a column family's write buffer comes from its descriptor. The
//! `x 3` never reached a column family: each ran with RocksDB's defaults, a
//! 64 MiB write buffer, two of them, and a private 32 MiB block cache. Those are
//! the `server` figures, so choosing no profile changes nothing.
//!
//! ## What a smaller profile changes besides the sizes
//!
//! With a block cache configured, the cache is one LRU shared by every column
//! family, and index and filter blocks are charged to it. Without that a
//! cache's size is not a ceiling: index and filter blocks would sit on the heap
//! beside it, unbounded. The smaller profiles also turn on a 10 bits/key Bloom
//! filter, which spends cache to save reads from disk, and `edge` and `micro`
//! sync written files every 1 MiB so flash sees a steady trickle of writes
//! rather than a large burst at each flush.
//!
//! ## Precedence
//!
//! An explicit flag beats its environment variable, which beats the profile's
//! figure. A value that does not parse, or is out of range, stops the server:
//! a typo that fell back to the default would run with the budget the operator
//! was trying to change.

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use crate::graph::storage::{ColdHeaderMode, TieringConfig, TieringMode};

const MIB: usize = 1024 * 1024;

/// The column families `PersistentStorage` opens, for the memtable ceiling.
const COLUMN_FAMILY_COUNT: usize = 4;

/// A class of host, each with its own RocksDB memory and thread budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RuntimeProfile {
    /// Large hosts. The default, and identical to the engine before profiles.
    #[default]
    Server,
    /// A developer machine: 8 to 16 cores, 16 to 64 GB.
    Workstation,
    /// A Raspberry Pi 5 or Jetson Orin Nano class device: 4 to 8 GB.
    Edge,
    /// A 512 MB, single-core device.
    Micro,
}

impl RuntimeProfile {
    /// Every profile, in the order they are documented.
    pub const ALL: [RuntimeProfile; 4] = [
        RuntimeProfile::Server,
        RuntimeProfile::Workstation,
        RuntimeProfile::Edge,
        RuntimeProfile::Micro,
    ];

    /// The name `--profile` takes.
    pub fn as_str(self) -> &'static str {
        match self {
            RuntimeProfile::Server => "server",
            RuntimeProfile::Workstation => "workstation",
            RuntimeProfile::Edge => "edge",
            RuntimeProfile::Micro => "micro",
        }
    }
}

impl fmt::Display for RuntimeProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for RuntimeProfile {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let wanted = s.trim();
        RuntimeProfile::ALL
            .into_iter()
            .find(|p| p.as_str().eq_ignore_ascii_case(wanted))
            .ok_or_else(|| {
                format!("unknown profile {s:?}; expected one of server, workstation, edge, micro")
            })
    }
}

/// How much memory and how many threads RocksDB may use.
///
/// `None` means "leave RocksDB's own default", which is what `server` does for
/// everything it did not set before profiles existed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageBudgetConfig {
    /// Size of one memtable, per column family.
    pub write_buffer_bytes: usize,
    /// Memtables a column family may hold, the active one included.
    pub max_write_buffers: i32,
    /// One LRU block cache shared by every column family, charged with index
    /// and filter blocks. `None` keeps RocksDB's private per-column-family cache.
    pub block_cache_bytes: Option<usize>,
    /// Flush and compaction threads. `None` keeps RocksDB's default.
    pub max_background_jobs: Option<i32>,
    /// Bloom filter bits per key. `None` builds no filter.
    pub bloom_bits_per_key: Option<u32>,
    /// Sync written SST and WAL files every this many bytes. `None` keeps
    /// RocksDB's default, which does not.
    pub bytes_per_sync: Option<u64>,
}

impl StorageBudgetConfig {
    /// The `server` budget: what `PersistentStorage::open` ran with before
    /// profiles existed. See the module documentation for why that is
    /// `64 MiB x 2` and not the `x 3` its source used to say.
    pub fn server() -> Self {
        Self {
            write_buffer_bytes: 64 * MIB,
            max_write_buffers: 2,
            block_cache_bytes: None,
            max_background_jobs: None,
            bloom_bits_per_key: None,
            bytes_per_sync: None,
        }
    }

    /// The budget a profile starts from, before any override.
    pub fn for_profile(profile: RuntimeProfile) -> Self {
        match profile {
            RuntimeProfile::Server => Self::server(),
            RuntimeProfile::Workstation => Self {
                write_buffer_bytes: 32 * MIB,
                max_write_buffers: 2,
                block_cache_bytes: Some(128 * MIB),
                max_background_jobs: Some(4),
                bloom_bits_per_key: Some(10),
                bytes_per_sync: None,
            },
            RuntimeProfile::Edge => Self {
                write_buffer_bytes: 8 * MIB,
                max_write_buffers: 2,
                block_cache_bytes: Some(32 * MIB),
                max_background_jobs: Some(2),
                bloom_bits_per_key: Some(10),
                bytes_per_sync: Some(MIB as u64),
            },
            RuntimeProfile::Micro => Self {
                write_buffer_bytes: 2 * MIB,
                max_write_buffers: 2,
                block_cache_bytes: Some(8 * MIB),
                max_background_jobs: Some(1),
                bloom_bits_per_key: Some(10),
                bytes_per_sync: Some(MIB as u64),
            },
        }
    }

    /// The most memtable memory the store can hold: every memtable of every
    /// column family full at once.
    pub fn memtable_ceiling_bytes(&self) -> usize {
        self.write_buffer_bytes * self.max_write_buffers.max(0) as usize * COLUMN_FAMILY_COUNT
    }
}

impl Default for StorageBudgetConfig {
    fn default() -> Self {
        Self::server()
    }
}

/// A profile, the RocksDB storage budget, and the columnar hot/cold string
/// tiering policy resolved from flags and environment (`#2374`, `#1656`, `#2420`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeBudget {
    pub profile: RuntimeProfile,
    pub storage: StorageBudgetConfig,
    pub tiering: TieringConfig,
    pub max_memory_bytes: Option<usize>,
}

impl RuntimeBudget {
    /// The line the server logs once at start-up.
    pub fn describe(&self) -> String {
        let s = &self.storage;
        let mib = |b: usize| b / MIB;
        let cache = match s.block_cache_bytes {
            Some(b) => format!("{} MiB shared", mib(b)),
            None => "RocksDB default (32 MiB per column family)".to_string(),
        };
        let jobs = match s.max_background_jobs {
            Some(j) => j.to_string(),
            None => "RocksDB default (2)".to_string(),
        };
        let bloom = match s.bloom_bits_per_key {
            Some(b) => format!("{b} bits/key"),
            None => "off".to_string(),
        };
        let tier_desc = if self.tiering.is_enabled() {
            let max_mem = self
                .max_memory_bytes
                .map(|m| format!(", sized from --max-memory {} MiB (process memory is not capped)", mib(m)))
                .unwrap_or_default();
            let cold_dir = self
                .tiering
                .cold_path
                .as_ref()
                .map(|p| format!(", cold-path {}", p.display()))
                .unwrap_or_default();
            format!(
                "; storage tier {} ({}, hot-budget {} B / {} MiB{}{})",
                self.tiering.mode.as_str(),
                self.tiering.header_mode.as_str(),
                self.tiering.hot_budget_bytes,
                mib(self.tiering.hot_budget_bytes),
                max_mem,
                cold_dir
            )
        } else {
            "; storage tier hot (all columns in RAM)".to_string()
        };
        format!(
            "runtime profile {}: RocksDB write buffer {} MiB x {} per column family \
             (memtable ceiling {} MiB over {} column families), block cache {}, \
             background jobs {}, bloom filter {}{}",
            self.profile,
            mib(s.write_buffer_bytes),
            s.max_write_buffers,
            mib(s.memtable_ceiling_bytes()),
            COLUMN_FAMILY_COUNT,
            cache,
            jobs,
            bloom,
            tier_desc,
        )
    }
}

/// Default [`TieringConfig`] for a [`RuntimeProfile`] before explicit CLI/env overrides (#2420).
pub fn tiering_for_profile(profile: RuntimeProfile) -> TieringConfig {
    match profile {
        RuntimeProfile::Server => TieringConfig {
            mode: TieringMode::Hot,
            header_mode: ColdHeaderMode::Prefix16,
            hot_budget_bytes: 0,
            min_cold_string_bytes: usize::MAX,
            cold_path: None,
        },
        RuntimeProfile::Workstation => TieringConfig {
            mode: TieringMode::Hybrid,
            header_mode: ColdHeaderMode::Prefix16,
            hot_budget_bytes: 256 * MIB,
            min_cold_string_bytes: 32,
            cold_path: None,
        },
        RuntimeProfile::Edge => TieringConfig {
            mode: TieringMode::Hybrid,
            header_mode: ColdHeaderMode::Compact8,
            hot_budget_bytes: 32 * MIB,
            min_cold_string_bytes: 0,
            cold_path: None,
        },
        RuntimeProfile::Micro => TieringConfig {
            mode: TieringMode::Cold,
            header_mode: ColdHeaderMode::Compact8,
            hot_budget_bytes: 4 * MIB,
            min_cold_string_bytes: 0,
            cold_path: None,
        },
    }
}

/// Parse a byte budget such as `64MB`, `64MiB`, `2g`, `512KiB`, or plain integer bytes.
pub fn parse_byte_budget(raw: &str, source: &str) -> Result<usize, String> {
    let cleaned = raw.trim().replace('_', "");
    if cleaned.is_empty() {
        return Err(format!("{source} expects a byte size (e.g. 64MB, 256MiB, 1G), got empty string"));
    }
    let split_idx = cleaned
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(cleaned.len());
    let (digits, unit) = cleaned.split_at(split_idx);
    if digits.is_empty() {
        return Err(format!(
            "{source} expects a positive byte size (e.g. 64MB, 256MiB, 1G), got {raw:?}"
        ));
    }
    let base: u64 = digits
        .parse()
        .map_err(|_| format!("{source} expects a positive byte size, got {raw:?}"))?;
    let mult: u64 = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" => 1_000,
        "kib" => 1_024,
        "m" | "mb" => 1_000_000,
        "mib" => 1_024 * 1_024,
        "g" | "gb" => 1_000_000_000,
        "gib" => 1_024 * 1_024 * 1_024,
        "t" | "tb" => 1_000_000_000_000,
        "tib" => 1_024u64 * 1_024 * 1_024 * 1_024,
        other => {
            return Err(format!(
                "{source}: unknown size unit {other:?} in {raw:?}; use B, KB, KiB, MB, MiB, GB, or GiB"
            ))
        }
    };
    let bytes = base
        .checked_mul(mult)
        .ok_or_else(|| format!("{source}: size {raw:?} overflows u64"))?;
    if bytes < 64 * 1024 {
        return Err(format!(
            "{source} must be at least 65536 bytes (64 KiB), got {bytes}"
        ));
    }
    usize::try_from(bytes).map_err(|_| format!("{source}: size {raw:?} exceeds platform address space"))
}

/// The value of `flag` in `argv`, as `--flag value` or `--flag=value`.
///
/// `Ok(None)` when absent. A flag with no value, or given more than once, is an
/// error: the second of two values silently winning, or losing, is a budget
/// nobody chose.
fn flag_value(argv: &[String], flag: &str) -> Result<Option<String>, String> {
    let prefix = format!("{flag}=");
    let mut found: Option<String> = None;
    for (i, a) in argv.iter().enumerate() {
        let value = if a == flag {
            match argv.get(i + 1) {
                Some(v) if !v.starts_with("--") => v.clone(),
                _ => return Err(format!("{flag} requires a value")),
            }
        } else if let Some(v) = a.strip_prefix(&prefix) {
            v.to_string()
        } else {
            continue;
        };
        if found.is_some() {
            return Err(format!("{flag} is given more than once"));
        }
        found = Some(value);
    }
    Ok(found)
}

/// The flag's value if given, else the environment variable's if set and not
/// empty, with where it came from for the error message.
fn pick(
    argv: &[String],
    env: &impl Fn(&str) -> Option<String>,
    flag: &str,
    var: &str,
) -> Result<Option<(String, String)>, String> {
    if let Some(v) = flag_value(argv, flag)? {
        return Ok(Some((v, flag.to_string())));
    }
    Ok(env(var)
        .filter(|v| !v.trim().is_empty())
        .map(|v| (v, var.to_string())))
}

/// A whole number in `min..=max`, or an error naming where it came from.
fn parse_bounded(raw: &str, source: &str, min: u64, max: u64) -> Result<u64, String> {
    let cleaned = raw.trim().replace('_', "");
    match cleaned.parse::<u64>() {
        Ok(n) if (min..=max).contains(&n) => Ok(n),
        Ok(n) => Err(format!("{source} must be between {min} and {max}, got {n}")),
        Err(_) => Err(format!("{source} expects a whole number, got {raw:?}")),
    }
}

/// Resolve the profile and storage budget from the command line and the
/// environment. `env` is injected so tests do not have to mutate the
/// process environment.
///
/// - profile: `--profile`, else `SAMYAMA_PROFILE`, else `server`;
/// - `--rocksdb-write-buffer-mb` / `SAMYAMA_ROCKSDB_WRITE_BUFFER_MB`: 1 to 4096;
/// - `--rocksdb-block-cache-mb` / `SAMYAMA_ROCKSDB_BLOCK_CACHE_MB`: 1 to 1048576;
/// - `--rocksdb-max-bg-jobs` / `SAMYAMA_ROCKSDB_MAX_BG_JOBS`: 1 to 256.
///
/// `--max-memory` and `--hot-budget` are refused until #1656 gives them
/// something to set.
pub fn resolve(
    argv: &[String],
    env: impl Fn(&str) -> Option<String>,
) -> Result<RuntimeBudget, String> {
    let profile = match pick(argv, &env, "--profile", "SAMYAMA_PROFILE")? {
        Some((v, source)) => v
            .parse::<RuntimeProfile>()
            .map_err(|e| format!("{source}: {e}"))?,
        None => RuntimeProfile::Server,
    };
    let mut storage = StorageBudgetConfig::for_profile(profile);
    let mut tiering = tiering_for_profile(profile);

    if let Some((v, source)) = pick(
        argv,
        &env,
        "--rocksdb-write-buffer-mb",
        "SAMYAMA_ROCKSDB_WRITE_BUFFER_MB",
    )? {
        storage.write_buffer_bytes = parse_bounded(&v, &source, 1, 4096)? as usize * MIB;
    }
    if let Some((v, source)) = pick(
        argv,
        &env,
        "--rocksdb-block-cache-mb",
        "SAMYAMA_ROCKSDB_BLOCK_CACHE_MB",
    )? {
        storage.block_cache_bytes = Some(parse_bounded(&v, &source, 1, 1_048_576)? as usize * MIB);
    }
    if let Some((v, source)) = pick(
        argv,
        &env,
        "--rocksdb-max-bg-jobs",
        "SAMYAMA_ROCKSDB_MAX_BG_JOBS",
    )? {
        storage.max_background_jobs = Some(parse_bounded(&v, &source, 1, 256)? as i32);
    }

    // Hot/cold storage tiering knobs (#1656, #2420, PERF-11):
    if let Some((v, source)) = pick(argv, &env, "--tier", "SAMYAMA_STORAGE_TIER")? {
        let mode = v
            .parse::<TieringMode>()
            .map_err(|e| format!("{source}: {e}"))?;
        tiering.mode = mode;
        if mode == TieringMode::Hot {
            tiering.hot_budget_bytes = 0;
            tiering.min_cold_string_bytes = usize::MAX;
        } else if tiering.hot_budget_bytes == 0 {
            tiering.hot_budget_bytes = 256 * MIB;
            tiering.min_cold_string_bytes = if mode == TieringMode::Cold { 0 } else { 32 };
        }
    }

    // `--max-memory` / `SAMYAMA_MAX_MEMORY` allocates 25% of the memory cap to
    // the hot string cache (at least 64 KiB) and enables hybrid tiering when
    // `--hot-budget` is not explicitly given.
    let mut max_memory_bytes = None;
    if let Some((v, source)) = pick(argv, &env, "--max-memory", "SAMYAMA_MAX_MEMORY")? {
        let total = parse_byte_budget(&v, &source)?;
        max_memory_bytes = Some(total);
        if tiering.mode == TieringMode::Hot {
            tiering.mode = TieringMode::Hybrid;
            tiering.min_cold_string_bytes = 32;
        }
        tiering.hot_budget_bytes = (total / 4).max(64 * 1024);
    }

    if let Some((v, source)) = pick(argv, &env, "--hot-budget", "SAMYAMA_HOT_BUDGET")? {
        let budget = parse_byte_budget(&v, &source)?;
        if tiering.mode == TieringMode::Hot {
            tiering.mode = TieringMode::Hybrid;
            tiering.min_cold_string_bytes = 32;
        }
        tiering.hot_budget_bytes = budget;
    }

    if let Some((v, _source)) = pick(argv, &env, "--cold-path", "SAMYAMA_COLD_PATH")? {
        tiering.cold_path = Some(PathBuf::from(v));
        if tiering.mode == TieringMode::Hot {
            tiering.mode = TieringMode::Hybrid;
            tiering.hot_budget_bytes = 256 * MIB;
            tiering.min_cold_string_bytes = 32;
        }
    }

    Ok(RuntimeBudget {
        profile,
        storage,
        tiering,
        max_memory_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(a: &[&str]) -> Vec<String> {
        std::iter::once("samyama")
            .chain(a.iter().copied())
            .map(String::from)
            .collect()
    }

    fn no_env(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn a_flag_followed_by_another_flag_has_no_value() {
        let e = resolve(&args(&["--profile", "--ephemeral"]), no_env).unwrap_err();
        assert!(e.contains("requires a value"), "{e}");
    }

    #[test]
    fn the_equals_form_is_read() {
        let b = resolve(&args(&["--profile=micro"]), no_env).unwrap();
        assert_eq!(b.profile, RuntimeProfile::Micro);
    }

    #[test]
    fn max_memory_bytes_is_not_mistaken_for_max_memory() {
        let b = resolve(&args(&["--max-memory-bytes", "100"]), no_env).unwrap();
        assert_eq!(b.profile, RuntimeProfile::Server);
    }

    #[test]
    fn the_memtable_ceiling_counts_every_column_family() {
        let edge = StorageBudgetConfig::for_profile(RuntimeProfile::Edge);
        assert_eq!(edge.memtable_ceiling_bytes(), 8 * MIB * 2 * 4);
    }
}

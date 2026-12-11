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
use std::str::FromStr;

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

/// A profile and the storage budget resolved from it and its overrides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeBudget {
    pub profile: RuntimeProfile,
    pub storage: StorageBudgetConfig,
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
        format!(
            "runtime profile {}: RocksDB write buffer {} MiB x {} per column family \
             (memtable ceiling {} MiB over {} column families), block cache {}, \
             background jobs {}, bloom filter {}",
            self.profile,
            mib(s.write_buffer_bytes),
            s.max_write_buffers,
            mib(s.memtable_ceiling_bytes()),
            COLUMN_FAMILY_COUNT,
            cache,
            jobs,
            bloom,
        )
    }
}

/// Flags the issue names whose mechanism does not exist yet. They are refused,
/// not ignored: an operator who sets a memory cap must not believe it applies.
const NOT_YET: [(&str, &str); 2] = [
    (
        "--max-memory",
        "a process-wide memory cap needs hot/cold tiering (#1656), which is not built; \
         the per-tenant quota is --max-memory-bytes",
    ),
    (
        "--hot-budget",
        "a hot-set budget needs hot/cold tiering (#1656), which is not built",
    ),
];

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
    for (flag, why) in NOT_YET {
        let prefix = format!("{flag}=");
        if argv.iter().any(|a| a == flag || a.starts_with(&prefix)) {
            return Err(format!("{flag} is not supported yet: {why}"));
        }
    }

    let profile = match pick(argv, &env, "--profile", "SAMYAMA_PROFILE")? {
        Some((v, source)) => v
            .parse::<RuntimeProfile>()
            .map_err(|e| format!("{source}: {e}"))?,
        None => RuntimeProfile::Server,
    };
    let mut storage = StorageBudgetConfig::for_profile(profile);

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

    Ok(RuntimeBudget { profile, storage })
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

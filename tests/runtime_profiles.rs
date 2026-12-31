//! Runtime resource profiles and RocksDB budgets (#2374).
//!
//! Resolution is tested through `resolve` with an injected environment, so no
//! test mutates the process environment another test may be reading. What
//! RocksDB actually opened with is read back from the `OPTIONS` file it writes
//! and from its block-cache property, not from the struct that was passed in.

use samyama::persistence::budget::resolve;
use samyama::persistence::{PersistenceManager, RuntimeProfile, StorageBudgetConfig};
use std::collections::{BTreeMap, HashMap};

const MIB: usize = 1024 * 1024;

fn args(a: &[&str]) -> Vec<String> {
    std::iter::once("samyama")
        .chain(a.iter().copied())
        .map(String::from)
        .collect()
}

fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let m: HashMap<String, String> = pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    move |k: &str| m.get(k).cloned()
}

#[test]
fn no_profile_is_server() {
    let b = resolve(&args(&[]), env(&[])).unwrap();
    assert_eq!(b.profile, RuntimeProfile::Server);
    assert_eq!(b.storage, StorageBudgetConfig::server());
}

#[test]
fn every_profile_parses_by_name_in_any_case() {
    for p in RuntimeProfile::ALL {
        assert_eq!(p.as_str().parse::<RuntimeProfile>().unwrap(), p);
        assert_eq!(
            p.as_str().to_uppercase().parse::<RuntimeProfile>().unwrap(),
            p
        );
        let b = resolve(&args(&["--profile", p.as_str()]), env(&[])).unwrap();
        assert_eq!(b.profile, p);
        assert_eq!(b.storage, StorageBudgetConfig::for_profile(p));
    }
}

/// The figures each profile is documented with.
#[test]
fn each_profile_resolves_to_its_documented_budget() {
    let cases = [
        (RuntimeProfile::Workstation, 32, Some(128), Some(4)),
        (RuntimeProfile::Edge, 8, Some(32), Some(2)),
        (RuntimeProfile::Micro, 2, Some(8), Some(1)),
    ];
    for (p, wb, cache, jobs) in cases {
        let s = StorageBudgetConfig::for_profile(p);
        assert_eq!(s.write_buffer_bytes, wb * MIB, "{p}");
        assert_eq!(s.max_write_buffers, 2, "{p}");
        assert_eq!(s.block_cache_bytes, cache.map(|c| c * MIB), "{p}");
        assert_eq!(s.max_background_jobs, jobs, "{p}");
        assert_eq!(s.bloom_bits_per_key, Some(10), "{p}");
    }
}

/// `server` is what the engine ran with before profiles: RocksDB's defaults
/// for every column family. The old source's `64 MB x 3` was set on the
/// database options, which no column family read (see `budget.rs`); the
/// storage unit test compares the two OPTIONS files option by option.
#[test]
fn server_is_the_budget_the_engine_already_ran_with() {
    let s = StorageBudgetConfig::server();
    assert_eq!(s.write_buffer_bytes, 64 * MIB);
    assert_eq!(s.max_write_buffers, 2);
    assert_eq!(s.block_cache_bytes, None);
    assert_eq!(s.max_background_jobs, None);
    assert_eq!(s.bloom_bits_per_key, None);
    assert_eq!(s.bytes_per_sync, None);
    assert_eq!(StorageBudgetConfig::default(), s);
}

#[test]
fn the_environment_selects_a_profile() {
    let b = resolve(&args(&[]), env(&[("SAMYAMA_PROFILE", "edge")])).unwrap();
    assert_eq!(b.profile, RuntimeProfile::Edge);
}

#[test]
fn an_empty_environment_variable_is_unset() {
    let b = resolve(&args(&[]), env(&[("SAMYAMA_PROFILE", "")])).unwrap();
    assert_eq!(b.profile, RuntimeProfile::Server);
}

#[test]
fn the_flag_beats_the_environment() {
    let b = resolve(
        &args(&["--profile", "micro"]),
        env(&[("SAMYAMA_PROFILE", "workstation")]),
    )
    .unwrap();
    assert_eq!(b.profile, RuntimeProfile::Micro);
}

/// flag > env > profile default, for each override.
#[test]
fn overrides_beat_the_profile_and_flags_beat_the_environment() {
    let edge = StorageBudgetConfig::for_profile(RuntimeProfile::Edge);

    // Environment over the profile.
    let b = resolve(
        &args(&["--profile", "edge"]),
        env(&[
            ("SAMYAMA_ROCKSDB_WRITE_BUFFER_MB", "16"),
            ("SAMYAMA_ROCKSDB_BLOCK_CACHE_MB", "64"),
            ("SAMYAMA_ROCKSDB_MAX_BG_JOBS", "3"),
        ]),
    )
    .unwrap();
    assert_eq!(b.storage.write_buffer_bytes, 16 * MIB);
    assert_eq!(b.storage.block_cache_bytes, Some(64 * MIB));
    assert_eq!(b.storage.max_background_jobs, Some(3));
    // What was not overridden stays the profile's.
    assert_eq!(b.storage.max_write_buffers, edge.max_write_buffers);
    assert_eq!(b.storage.bloom_bits_per_key, edge.bloom_bits_per_key);

    // Flags over the environment.
    let b = resolve(
        &args(&[
            "--profile",
            "edge",
            "--rocksdb-write-buffer-mb",
            "4",
            "--rocksdb-block-cache-mb=16",
            "--rocksdb-max-bg-jobs",
            "1",
        ]),
        env(&[
            ("SAMYAMA_ROCKSDB_WRITE_BUFFER_MB", "16"),
            ("SAMYAMA_ROCKSDB_BLOCK_CACHE_MB", "64"),
            ("SAMYAMA_ROCKSDB_MAX_BG_JOBS", "3"),
        ]),
    )
    .unwrap();
    assert_eq!(b.storage.write_buffer_bytes, 4 * MIB);
    assert_eq!(b.storage.block_cache_bytes, Some(16 * MIB));
    assert_eq!(b.storage.max_background_jobs, Some(1));
}

/// An override applies on `server` too, and only to what it names.
#[test]
fn an_override_on_server_changes_only_what_it_names() {
    let b = resolve(&args(&["--rocksdb-block-cache-mb", "256"]), env(&[])).unwrap();
    assert_eq!(b.profile, RuntimeProfile::Server);
    assert_eq!(b.storage.block_cache_bytes, Some(256 * MIB));
    assert_eq!(b.storage.write_buffer_bytes, 64 * MIB);
    assert_eq!(b.storage.max_background_jobs, None);
}

/// Arguments, environment, and a fragment the refusal must contain.
type Refusal = (
    &'static [&'static str],
    &'static [(&'static str, &'static str)],
    &'static str,
);

#[test]
fn invalid_values_are_refused() {
    let refused: &[Refusal] = &[
        (&["--profile", "laptop"], &[], "unknown profile"),
        (&[], &[("SAMYAMA_PROFILE", "tiny")], "SAMYAMA_PROFILE"),
        (&["--profile"], &[], "requires a value"),
        (
            &["--profile", "edge", "--profile", "micro"],
            &[],
            "more than once",
        ),
        (
            &["--rocksdb-write-buffer-mb", "0"],
            &[],
            "between 1 and 4096",
        ),
        (&["--rocksdb-write-buffer-mb", "8MB"], &[], "whole number"),
        (&["--rocksdb-write-buffer-mb", "-1"], &[], "whole number"),
        (&["--rocksdb-block-cache-mb", "0"], &[], "between 1"),
        (&["--rocksdb-max-bg-jobs", "0"], &[], "between 1 and 256"),
        (&["--rocksdb-max-bg-jobs", "1000"], &[], "between 1 and 256"),
        (
            &[],
            &[("SAMYAMA_ROCKSDB_MAX_BG_JOBS", "many")],
            "SAMYAMA_ROCKSDB_MAX_BG_JOBS",
        ),
        // Invalid hot-budget / max-memory / tier values (#1656, #2420).
        (&["--max-memory", "100"], &[], "at least 65536"),
        (&["--hot-budget=512"], &[], "at least 65536"),
        (&["--hot-budget", "64XB"], &[], "unknown size unit"),
        (&["--tier", "mars"], &[], "unknown storage tier"),
    ];
    for (a, e, want) in refused {
        let err = resolve(&args(a), env(e)).expect_err(&format!("{a:?} {e:?} accepted"));
        assert!(err.contains(want), "{a:?} {e:?}: {err}");
    }
}

/// A flag's bad value is refused even when the environment holds a good one:
/// the flag is what the operator typed last.
#[test]
fn a_bad_flag_is_not_rescued_by_a_good_environment() {
    let err = resolve(
        &args(&["--profile", "nope"]),
        env(&[("SAMYAMA_PROFILE", "edge")]),
    )
    .unwrap_err();
    assert!(err.contains("--profile"), "{err}");
}

#[test]
fn the_log_line_names_the_profile_and_its_caps() {
    let b = resolve(&args(&["--profile", "edge"]), env(&[])).unwrap();
    let line = b.describe();
    for want in [
        "runtime profile edge",
        "8 MiB x 2",
        "memtable ceiling 64 MiB",
        "block cache 32 MiB shared",
        "background jobs 2",
    ] {
        assert!(line.contains(want), "{want:?} not in {line:?}");
    }
}

/// The newest `OPTIONS-*` file in `dir`, as section -> key -> value.
fn options_file(dir: &std::path::Path) -> BTreeMap<String, BTreeMap<String, String>> {
    let newest = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            let n: u64 = name.strip_prefix("OPTIONS-")?.parse().ok()?;
            Some((n, e.path()))
        })
        .max()
        .expect("RocksDB writes an OPTIONS file on open")
        .1;
    let mut out: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    let mut section = String::new();
    for line in std::fs::read_to_string(newest)
        .unwrap()
        .lines()
        .map(str::trim)
    {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if line.starts_with('[') {
            section = line.to_string();
        } else if let Some((k, v)) = line.split_once('=') {
            out.entry(section.clone())
                .or_default()
                .insert(k.to_string(), v.to_string());
        }
    }
    out
}

/// Through the public manager, as the server opens it: the resolved `edge`
/// budget is what RocksDB records for every column family, and the shared
/// block cache is the size asked for.
#[test]
fn the_manager_opens_rocksdb_with_the_resolved_budget() {
    let dir = tempfile::TempDir::new().unwrap();
    let b = resolve(
        &args(&["--profile", "edge", "--rocksdb-write-buffer-mb", "4"]),
        env(&[]),
    )
    .unwrap();
    let pm = PersistenceManager::with_budget(dir.path(), &b.storage).unwrap();
    assert_eq!(pm.storage().budget(), &b.storage);

    let caps = pm.storage().block_cache_capacities();
    assert_eq!(caps.len(), 4);
    for (cf, cap) in &caps {
        assert_eq!(*cap, (32 * MIB) as u64, "{cf}");
    }

    let o = options_file(&dir.path().join("data"));
    assert_eq!(o["[DBOptions]"]["max_background_jobs"], "2");
    for cf in ["default", "nodes", "edges", "indices"] {
        let opts = &o[&format!("[CFOptions \"{cf}\"]")];
        assert_eq!(opts["write_buffer_size"], (4 * MIB).to_string(), "{cf}");
        assert_eq!(opts["max_write_buffer_number"], "2", "{cf}");
    }
}

//! Truncated and bit-flipped WAL and `.sgsnap` files give typed errors, never
//! panics, and never data that was not written (#2208).
//!
//! A disk that returns damaged bytes is the storage fault no failpoint can
//! model, because the damage happens below the engine: the write succeeded,
//! and the bytes that come back are not the bytes that went in. These tests
//! damage real files the engine wrote -- cut them at a random offset or flip
//! one random bit -- and read them back the way a restart, a CDC reader or a
//! restore would.
//!
//! What must hold for every case:
//!
//! - **No panic.** Every read is under `catch_unwind`.
//! - **A WAL replay yields a prefix** of what was written, in order: it may
//!   stop early, it may return an error, but it never yields a record that was
//!   not written. A *truncated* WAL replays to `Ok` (a torn tail is the
//!   ordinary shape of a crash, #1311), with every record wholly before the cut.
//! - **A snapshot import is all or nothing.** `Ok` means the whole graph came
//!   back and is whole; `Err` means the store is as it was before.
//!
//! Runs in the ordinary test job with a few cases per shape. The nightly job
//! raises the count with `SAMYAMA_CORRUPTION_CASES`; a failing case prints its
//! seed, and `SAMYAMA_CORRUPTION_SEED=<seed>` replays that one case.

#[path = "fault_support/invariants.rs"]
mod invariants;

use std::panic::AssertUnwindSafe;

use samyama::graph::GraphStore;
use samyama::persistence::wal::{Wal, WalEntry};

/// splitmix64: a seed in, a reproducible stream out, no dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

/// The seeds to run: one when `SAMYAMA_CORRUPTION_SEED` names it, otherwise
/// `SAMYAMA_CORRUPTION_CASES` of them (default `default`) from a fixed base,
/// so the ordinary run is the same every time.
fn seeds(base: u64, default: u64) -> Vec<u64> {
    if let Some(s) = std::env::var("SAMYAMA_CORRUPTION_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        return vec![s];
    }
    let n = std::env::var("SAMYAMA_CORRUPTION_CASES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default);
    (0..n).map(|i| base.wrapping_add(i)).collect()
}

#[derive(Clone, Copy, Debug)]
// The fields are read through `Debug`, in the message that names a failing case.
#[allow(dead_code)]
enum Damage {
    /// Cut the file to this many bytes.
    Truncate(usize),
    /// Flip this bit of this byte.
    Flip(usize, u8),
}

fn damage(bytes: &[u8], rng: &mut Rng) -> (Vec<u8>, Damage) {
    let mut out = bytes.to_vec();
    if rng.below(2) == 0 {
        let at = rng.below(bytes.len() as u64) as usize;
        out.truncate(at);
        (out, Damage::Truncate(at))
    } else {
        let at = rng.below(bytes.len() as u64) as usize;
        let bit = rng.below(8) as u8;
        out[at] ^= 1 << bit;
        (out, Damage::Flip(at, bit))
    }
}

fn panic_text(p: &(dyn std::any::Any + Send)) -> String {
    p.downcast_ref::<String>()
        .cloned()
        .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_else(|| "<non-string panic>".into())
}

// --------------------------------------------------------------------- WAL

fn entry(i: u64) -> WalEntry {
    match i % 3 {
        0 => WalEntry::CreateNode {
            tenant: "default".into(),
            node_id: i,
            labels: vec!["N".into()],
            properties: bincode::serialize(&format!("value-{i}")).unwrap(),
        },
        1 => WalEntry::CreateEdge {
            tenant: "default".into(),
            edge_id: i,
            source: i - 1,
            target: i,
            edge_type: "NEXT".into(),
            properties: Vec::new(),
        },
        _ => WalEntry::DeleteNode {
            tenant: "default".into(),
            node_id: i,
        },
    }
}

const WAL_RECORDS: u64 = 40;

/// The WAL file the engine writes for `WAL_RECORDS` entries, with the byte
/// offset at which each record ends.
fn wal_bytes() -> (Vec<u8>, Vec<usize>, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let mut ends = Vec::new();
    {
        let mut w = Wal::new(dir.path()).unwrap();
        for i in 1..=WAL_RECORDS {
            w.append(entry(i)).unwrap();
            w.flush().unwrap();
            ends.push(
                wal_file(dir.path())
                    .map(|p| std::fs::metadata(p).unwrap().len() as usize)
                    .unwrap(),
            );
        }
    }
    let bytes = std::fs::read(wal_file(dir.path()).unwrap()).unwrap();
    let written = (1..=WAL_RECORDS)
        .map(|i| format!("{:?}", entry(i)))
        .collect();
    (bytes, ends, written)
}

fn wal_file(dir: &std::path::Path) -> Option<std::path::PathBuf> {
    std::fs::read_dir(dir)
        .ok()?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| p.is_file())
}

/// Replay `bytes` as the only WAL file of a fresh directory.
fn replay(
    bytes: &[u8],
    name: &std::ffi::OsStr,
) -> std::thread::Result<Result<Vec<String>, String>> {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(name), bytes).unwrap();
    std::panic::catch_unwind(AssertUnwindSafe(|| {
        let w = Wal::new(dir.path()).map_err(|e| e.to_string())?;
        let mut seen = Vec::new();
        w.replay(0, |e| {
            seen.push(format!("{e:?}"));
            Ok(())
        })
        .map_err(|e| e.to_string())?;
        Ok(seen)
    }))
}

fn wal_file_name() -> std::ffi::OsString {
    let dir = tempfile::tempdir().unwrap();
    let mut w = Wal::new(dir.path()).unwrap();
    w.append(entry(1)).unwrap();
    w.flush().unwrap();
    wal_file(dir.path())
        .unwrap()
        .file_name()
        .unwrap()
        .to_owned()
}

#[test]
fn a_damaged_wal_never_panics_and_never_replays_what_was_not_written() {
    let (bytes, ends, written) = wal_bytes();
    let name = wal_file_name();
    for seed in seeds(0x5741_4c00, 48) {
        let mut rng = Rng(seed);
        let (damaged, what) = damage(&bytes, &mut rng);
        let ctx = format!(
            "SAMYAMA_CORRUPTION_SEED={seed} ({what:?} of a {}-byte WAL)",
            bytes.len()
        );
        let got = match replay(&damaged, &name) {
            Ok(r) => r,
            Err(p) => panic!("{ctx}: replay panicked: {}", panic_text(&*p)),
        };
        match (what, got) {
            (Damage::Truncate(at), Ok(seen)) => {
                let whole = ends.iter().filter(|&&e| e <= at).count();
                assert_eq!(
                    seen.len(),
                    whole,
                    "{ctx}: a torn tail replays every record before the cut"
                );
                assert_eq!(seen[..], written[..whole], "{ctx}");
            }
            (Damage::Truncate(_), Err(e)) => {
                panic!("{ctx}: a truncated WAL is a torn tail, not an error: {e}")
            }
            (Damage::Flip(..), Ok(seen)) => {
                assert!(
                    seen.len() <= written.len(),
                    "{ctx}: more records than were written"
                );
                assert_eq!(
                    seen[..],
                    written[..seen.len()],
                    "{ctx}: replayed a record that was not written"
                );
            }
            (Damage::Flip(..), Err(_)) => {}
        }
    }
}

/// A bit flipped in the length word of a record in the *middle* of the file.
///
/// The replay reads a length that runs past the end of the file and takes it
/// for a torn tail, so it returns `Ok` having dropped every later record --
/// the same silent loss #1311 kept a checksum failure from causing. A torn
/// tail can only be at the end; damage with whole records after it is
/// corruption, and must be reported as an error.
#[test]
#[ignore = "known bug: a damaged length word in a non-final WAL record is read as a torn tail; replay returns Ok and silently drops every later record (9 of 40 kept) (#2208)"]
fn a_damaged_length_word_before_the_last_record_is_reported_not_skipped() {
    let (bytes, ends, written) = wal_bytes();
    let name = wal_file_name();
    // Record 10's length word starts where record 9 ends. Bit 20 makes the
    // length about a megabyte, longer than the whole file.
    let at = ends[8];
    let mut damaged = bytes.clone();
    damaged[at + 2] ^= 1 << 4;
    let got =
        replay(&damaged, &name).unwrap_or_else(|p| panic!("replay panicked: {}", panic_text(&*p)));
    match got {
        Err(_) => {}
        Ok(seen) => panic!(
            "replay returned Ok with {} of {} records: damage in record 10 dropped the {} after it silently",
            seen.len(),
            written.len(),
            written.len() - seen.len()
        ),
    }
}

// ------------------------------------------------------------------ sgsnap

fn graph() -> GraphStore {
    let mut s = GraphStore::new();
    let mut prev = None;
    for i in 0..60i64 {
        let id = s.create_node(if i % 2 == 0 { "Even" } else { "Odd" });
        s.set_node_property("default", id, "i", i).unwrap();
        s.set_node_property("default", id, "name", format!("node-{i}"))
            .unwrap();
        if let Some(p) = prev {
            s.create_edge(p, id, "NEXT").unwrap();
        }
        prev = Some(id);
    }
    s
}

#[test]
fn a_damaged_snapshot_never_panics_and_imports_all_or_nothing() {
    let g = graph();
    let mut bytes = Vec::new();
    samyama::snapshot::export_tenant(&g, &mut bytes).unwrap();
    for seed in seeds(0x5347_5300, 48) {
        let mut rng = Rng(seed);
        let (damaged, what) = damage(&bytes, &mut rng);
        let ctx = format!(
            "SAMYAMA_CORRUPTION_SEED={seed} ({what:?} of a {}-byte .sgsnap)",
            bytes.len()
        );
        let mut store = GraphStore::new();
        let r = std::panic::catch_unwind(AssertUnwindSafe(|| {
            samyama::snapshot::import_tenant(&mut store, &damaged[..])
                .map(|_| ())
                .map_err(|e| e.to_string())
        }))
        .unwrap_or_else(|p| panic!("{ctx}: import panicked: {}", panic_text(&*p)));
        match (what, r) {
            (Damage::Truncate(_), Ok(())) => {
                panic!("{ctx}: a truncated snapshot imported without an error")
            }
            (_, Err(_)) => {
                assert_eq!(
                    store.node_count(),
                    0,
                    "{ctx}: a refused import left nodes behind"
                );
                assert_eq!(
                    store.edge_count(),
                    0,
                    "{ctx}: a refused import left edges behind"
                );
            }
            (Damage::Flip(..), Ok(())) => {
                // A flip the format does not cover: the gzip header's
                // timestamp or OS byte. The graph must then be the one written.
                assert_eq!(
                    store.node_count(),
                    g.node_count(),
                    "{ctx}: imported a different graph"
                );
                assert_eq!(
                    store.edge_count(),
                    g.edge_count(),
                    "{ctx}: imported a different graph"
                );
                assert_eq!(
                    invariants::values(&store, "Even", "i"),
                    invariants::values(&g, "Even", "i"),
                    "{ctx}: imported different properties"
                );
                invariants::assert_whole(&store, &ctx);
            }
        }
    }
}

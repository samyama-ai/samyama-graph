//! What a fault-injection point injects (#2208).
//!
//! Compiled only with the `failpoints` feature. Each point in the engine is a
//! `failpoint!` naming one of the constants below; a test arms it with
//! `fail::cfg(name, action)`, where the action is `fail`'s own grammar:
//! `return(eio)`, `panic`, `3*off->return(enospc)` and so on.
//!
//! The argument of `return(...)` chooses the error, so one point covers both
//! of the storage faults that matter in practice:
//!
//! | argument | error |
//! |---|---|
//! | `enospc` | `ENOSPC`, "No space left on device" |
//! | `eio` (or none) | `EIO`, "Input/output error" |
//!
//! They are real OS error codes rather than `ErrorKind::Other`, so the error a
//! test sees is the error a full or failing disk produces, and code that
//! branches on `raw_os_error` is exercised as it would be in production.

/// Before a WAL record is written. `short-enospc` / `short-eio` first write the
/// record's length word and half its body, as a `write(2)` that ran out of
/// space part-way does, then fail.
pub const WAL_APPEND: &str = "wal::append";
/// The WAL's durability barrier (`sync_data`), when sync mode is on.
pub const WAL_SYNC: &str = "wal::sync";
/// The one RocksDB write that commits a batch of staged rows.
pub const STORAGE_COMMIT: &str = "storage::commit_rows";
/// Every write an `.sgsnap` export makes to its destination.
pub const SNAPSHOT_EXPORT_WRITE: &str = "snapshot::export::write";
/// `write_file`'s `fsync` of the finished temporary file, before the rename.
pub const SNAPSHOT_FILE_SYNC: &str = "snapshot::write_file::sync";
/// Each record (line) of an `.sgsnap` body as an import reads it.
pub const SNAPSHOT_IMPORT_RECORD: &str = "snapshot::import::record";

/// Every point above. `FAILPOINTS` naming anything else is refused: a typo
/// would otherwise arm a point no code reaches, and the run would test nothing
/// while looking armed.
pub const ALL: &[&str] = &[
    WAL_APPEND,
    WAL_SYNC,
    STORAGE_COMMIT,
    SNAPSHOT_EXPORT_WRITE,
    SNAPSHOT_FILE_SYNC,
    SNAPSHOT_IMPORT_RECORD,
    GPU_READBACK,
];

/// Every GPU kernel's read-back, in the `samyama-gpu` crate (HW-10, #2260).
/// Named here so `FAILPOINTS` accepts it; it fires only in a `gpu` build.
pub const GPU_READBACK: &str = "gpu::readback";

/// Arm the points `spec` names, in `FAILPOINTS`' format:
/// `name=actions[;name=actions...]`, with `actions` in `fail`'s grammar
/// (`return(eio)`, `sleep(2000)`, `3*off->return(enospc)`, ...).
///
/// The server reads `FAILPOINTS` at startup through this (#1652), so a fault
/// can be injected into a running server -- a WAL fsync that stalls, a commit
/// that fails -- from outside the process. `fail::FailScenario::setup` reads
/// the same variable, but nothing in the binary called it, so a server built
/// with `failpoints` ignored `FAILPOINTS` entirely.
///
/// Returns the entries armed. An entry with no `=`, an unknown point or an
/// action `fail` cannot parse is an error naming the entry, and nothing after
/// it is armed: a fault run that half-started is worse than one that refused.
pub fn arm(spec: &str) -> Result<Vec<String>, String> {
    let mut armed = Vec::new();
    for entry in spec.split(';').map(str::trim).filter(|e| !e.is_empty()) {
        let (name, actions) = entry
            .split_once('=')
            .ok_or_else(|| format!("FAILPOINTS entry `{entry}` has no `=`"))?;
        let (name, actions) = (name.trim(), actions.trim());
        if !ALL.contains(&name) {
            return Err(format!(
                "FAILPOINTS names `{name}`, which is not a failpoint; the points are {}",
                ALL.join(", ")
            ));
        }
        fail::cfg(name, actions).map_err(|e| format!("FAILPOINTS entry `{entry}`: {e}"))?;
        armed.push(format!("{name}={actions}"));
    }
    Ok(armed)
}

/// `ENOSPC` on Linux and macOS alike.
const ENOSPC: i32 = 28;
/// `EIO` on Linux and macOS alike.
const EIO: i32 = 5;

/// The I/O error a point's `return(...)` argument names.
pub fn io_error(arg: Option<&str>) -> std::io::Error {
    let code = match arg.map(str::trim) {
        Some("enospc") => ENOSPC,
        _ => EIO,
    };
    std::io::Error::from_raw_os_error(code)
}

/// `short-enospc` -> `Some("enospc")`: the argument asks for a short write first.
pub fn short_write(arg: Option<&str>) -> Option<&str> {
    arg.and_then(|a| a.trim().strip_prefix("short-"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_argument_names_the_os_error() {
        assert_eq!(io_error(Some("enospc")).raw_os_error(), Some(ENOSPC));
        assert_eq!(io_error(Some("eio")).raw_os_error(), Some(EIO));
        assert_eq!(io_error(None).raw_os_error(), Some(EIO));
        assert_eq!(short_write(Some("short-enospc")), Some("enospc"));
        assert_eq!(short_write(Some("enospc")), None);
    }

    // One test, not several: the fail registry is process-wide, and tests in
    // one binary run in parallel threads.
    #[test]
    fn failpoints_arms_named_points_and_refuses_the_rest() {
        let armed = arm(" wal::sync=sleep(10) ; storage::commit_rows=return(eio) ;").unwrap();
        assert_eq!(
            armed,
            ["wal::sync=sleep(10)", "storage::commit_rows=return(eio)"]
        );
        assert!(fail::list()
            .iter()
            .any(|(n, a)| n == WAL_SYNC && a.contains("sleep(10)")));

        let e = arm("wal::synk=return").unwrap_err();
        assert!(e.contains("`wal::synk`") && e.contains(WAL_SYNC), "{e}");
        let e = arm("wal::sync").unwrap_err();
        assert!(e.contains("no `=`"), "{e}");
        let e = arm("wal::sync=nonsense(").unwrap_err();
        assert!(e.contains("wal::sync=nonsense("), "{e}");
        assert_eq!(arm("").unwrap(), Vec::<String>::new());
        // The GPU crate's point is accepted too, though only a `gpu` build reaches it.
        assert_eq!(arm("gpu::readback=off").unwrap(), ["gpu::readback=off"]);

        for p in ALL {
            fail::remove(p);
        }
    }
}

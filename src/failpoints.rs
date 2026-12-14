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
}

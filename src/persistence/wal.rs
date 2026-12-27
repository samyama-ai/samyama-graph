//! # Write-Ahead Log (WAL)
//!
//! ## Core theory
//!
//! The fundamental insight behind WAL is that **sequential writes are fast** (especially
//! on SSDs and spinning disks), while random writes are slow. By appending each operation
//! to a log file before modifying the in-memory data structures, we get durability without
//! expensive random I/O. If the process crashes after writing to the log but before
//! updating the main data, we can reconstruct the correct state from the log.
//!
//! ## Not the recovery source
//!
//! The server does not replay this log at start-up: it rebuilds from RocksDB,
//! whose own write-ahead log is what makes a persisted write survive a crash
//! (#1592, `src/persistence/mod.rs`). This log is appended just before the
//! RocksDB write, both after the in-memory mutation, as a record of graph
//! operations for audit, inspection and a future replication or CDC reader;
//! [`Wal::replay`] is for those readers. Checkpoints record a "safe point" -- everything before
//! it is in RocksDB -- so the log can be truncated.
//!
//! ## Record format and checksums
//!
//! Every record on disk is a 4-byte little-endian length word followed by the
//! record body. There are two body formats, told apart by the top bit of the
//! length word (#1311):
//!
//! - **Format 1** (top bit set; everything this code writes). The low 31 bits
//!   are the body length. The body is
//!   `[format: u8 = 1][sequence: u64 LE][bincode(entry)][crc: u32 LE]`, and
//!   `crc` is CRC-32 (IEEE, via `crc32fast`) over every body byte before it —
//!   the format byte, the sequence number and the entry. The CRC is checked
//!   **before** the entry is decoded.
//! - **Legacy** (top bit clear; written before #1311). The body is
//!   `bincode(WalRecord { sequence, entry, checksum })`, where `checksum` is
//!   an XOR of the entry's bytes: it keeps only 8 bits, does not cover the
//!   sequence number, and cannot see the same bit flipped in two bytes. It is
//!   still verified, so old WALs replay exactly as they did.
//!
//! A single file may hold both: a process that restarts on an old WAL appends
//! format-1 records after the legacy ones.
//!
//! During replay a checksum mismatch **stops** the replay with
//! [`WalError::Corruption`] carrying the byte offset of the damaged record in
//! its file. Records before it have already been handed to the callback; the
//! damaged record and everything after it are not. It is not skipped: a record
//! written in full and then damaged means a damaged disk, and applying the
//! records after a hole could apply a write whose predecessor was lost. A
//! record that is *short* (the file ends inside it) is a torn tail from a
//! write that never finished, and replay stops there cleanly instead.
//!
//! ## Sequence numbers
//!
//! Every WAL entry gets a monotonically increasing sequence number. These provide a
//! total ordering of operations, which is essential for exactly-once replay during
//! recovery (skip entries already applied) and for coordinating with checkpoints.
//!
//! ## Sync modes
//!
//! There is a fundamental trade-off between durability and performance:
//! - **`fsync` after every write**: guarantees the data is on stable storage, but each
//!   fsync can take 1-10ms (limits throughput to ~100-1000 writes/sec)
//! - **Buffered writes**: the OS may cache writes in its page cache, risking loss of
//!   the most recent writes on crash, but achieving much higher throughput
//!
//! Most databases offer both modes and let users choose based on their requirements.

use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use thiserror::Error;
use tracing::{debug, info, warn};

#[cfg(test)]
thread_local! {
    /// WAL mutex acquisitions through [`lock`] and records written by
    /// [`Wal::append`], for tests that pin how often a batch takes the lock (#1109).
    pub(crate) static WAL_LOCKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub(crate) static WAL_APPENDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Durability barriers asked for through [`Wal::sync`], whether or not
    /// sync mode made them reach the disk (#1666).
    pub(crate) static WAL_SYNCS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Take the WAL mutex. One place to acquire it, so a test can count how often
/// the write path does (#1109).
pub(crate) fn lock(wal: &std::sync::Mutex<Wal>) -> std::sync::MutexGuard<'_, Wal> {
    #[cfg(test)]
    WAL_LOCKS.with(|c| c.set(c.get() + 1));
    wal.lock().unwrap_or_else(|p| p.into_inner())
}

/// WAL errors
#[derive(Error, Debug)]
pub enum WalError {
    /// I/O error
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    /// Serialization error
    #[error("Serialization error: {0}")]
    Serialization(#[from] bincode::Error),

    /// A record written in full failed its checksum. The value is the byte
    /// offset of the record's length word within its WAL file.
    #[error("WAL corruption detected at offset {0}")]
    Corruption(u64),

    /// Invalid log entry
    #[error("Invalid log entry: {0}")]
    InvalidEntry(String),
}

pub type WalResult<T> = Result<T, WalError>;

/// Write-Ahead Log entry types
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WalEntry {
    /// Create node
    CreateNode {
        tenant: String,
        node_id: u64,
        labels: Vec<String>,
        properties: Vec<u8>, // Serialized property map
    },
    /// Create edge
    CreateEdge {
        tenant: String,
        edge_id: u64,
        source: u64,
        target: u64,
        edge_type: String,
        properties: Vec<u8>, // Serialized property map
    },
    /// Delete node
    DeleteNode {
        tenant: String,
        node_id: u64,
    },
    /// Delete edge
    DeleteEdge {
        tenant: String,
        edge_id: u64,
    },
    /// Update node properties
    UpdateNodeProperties {
        tenant: String,
        node_id: u64,
        properties: Vec<u8>,
        /// MVCC version at which this update was made (0 = legacy entry without version)
        #[serde(default)]
        version: u64,
    },
    /// Update edge properties
    UpdateEdgeProperties {
        tenant: String,
        edge_id: u64,
        properties: Vec<u8>,
        /// MVCC version at which this update was made (0 = legacy entry without version)
        #[serde(default)]
        version: u64,
    },
    /// Checkpoint marker
    Checkpoint {
        sequence: u64,
        timestamp: i64,
    },
}

/// Top bit of the length word: set on format-1 records, clear on legacy ones.
const FORMAT_FLAG: u32 = 0x8000_0000;
/// The body-format byte of records written by this code.
const FORMAT_V1: u8 = 1;
/// Format byte + sequence number.
const V1_HEADER_LEN: usize = 1 + 8;
/// Trailing CRC-32.
const V1_CRC_LEN: usize = 4;

/// A record as written before #1311: read-only, kept so old WALs replay.
#[derive(Debug, Deserialize)]
struct LegacyWalRecord {
    sequence: u64,
    entry: WalEntry,
    /// XOR of the entry's bincode bytes -- not a CRC, despite what the docs
    /// used to say. Only the low 8 bits can ever be set.
    checksum: u32,
}

impl LegacyWalRecord {
    fn verify_checksum(&self) -> bool {
        let bytes = bincode::serialize(&self.entry).unwrap_or_default();
        self.checksum == bytes.iter().fold(0u32, |acc, &b| acc ^ (b as u32))
    }
}

/// Encode a format-1 record body (without the length word).
fn encode_v1(sequence: u64, entry: &WalEntry) -> WalResult<Vec<u8>> {
    let payload = bincode::serialize(entry)?;
    let mut body = Vec::with_capacity(V1_HEADER_LEN + payload.len() + V1_CRC_LEN);
    body.push(FORMAT_V1);
    body.extend_from_slice(&sequence.to_le_bytes());
    body.extend_from_slice(&payload);
    let crc = crc32fast::hash(&body);
    body.extend_from_slice(&crc.to_le_bytes());
    Ok(body)
}

/// Why a record body could not be turned into an entry.
enum DecodeError {
    /// The checksum does not match: the bytes were damaged after being written.
    Checksum,
    /// Anything else (unknown format byte, undecodable entry).
    Other(WalError),
}

/// Decode a record body. `versioned` is the length word's top bit.
fn decode_body(versioned: bool, body: &[u8]) -> Result<(u64, WalEntry), DecodeError> {
    if !versioned {
        let record: LegacyWalRecord =
            bincode::deserialize(body).map_err(|e| DecodeError::Other(e.into()))?;
        if !record.verify_checksum() {
            return Err(DecodeError::Checksum);
        }
        return Ok((record.sequence, record.entry));
    }

    if body.len() < V1_HEADER_LEN + V1_CRC_LEN {
        // Too short to carry its own checksum: treat as damage, not as an
        // unknown format -- a well-formed writer never produces this.
        return Err(DecodeError::Checksum);
    }
    let (covered, crc_bytes) = body.split_at(body.len() - V1_CRC_LEN);
    let stored = u32::from_le_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
    if crc32fast::hash(covered) != stored {
        return Err(DecodeError::Checksum);
    }
    if covered[0] != FORMAT_V1 {
        return Err(DecodeError::Other(WalError::InvalidEntry(format!(
            "unknown WAL record format {}",
            covered[0]
        ))));
    }
    let sequence = u64::from_le_bytes([
        covered[1], covered[2], covered[3], covered[4],
        covered[5], covered[6], covered[7], covered[8],
    ]);
    let entry: WalEntry = bincode::deserialize(&covered[V1_HEADER_LEN..])
        .map_err(|e| DecodeError::Other(e.into()))?;
    Ok((sequence, entry))
}

/// Default WAL segment rotation threshold (16 MiB).
pub const DEFAULT_WAL_SEGMENT_BYTES: u64 = 16 * 1024 * 1024;

/// Default ceiling on retained closed WAL segments on disk (32 MiB).
///
/// RocksDB's own WAL and SSTs are the recovery source (#1592); Samyama's
/// logical `wal/` exists for audit/inspection, so keeping a bounded rolling
/// window prevents unbounded disk growth under continuous churn (#2506).
pub const DEFAULT_WAL_MAX_BYTES: u64 = 32 * 1024 * 1024;

/// Write-Ahead Log manager
pub struct Wal {
    /// Path to WAL directory
    path: PathBuf,
    /// Current WAL file
    current_file: Option<BufWriter<File>>,
    /// Path of the currently open WAL segment file
    current_file_path: Option<PathBuf>,
    /// Bytes written to `current_file` so far
    current_file_bytes: u64,
    /// Rotate `current_file` once it reaches this many bytes (`0` disables rotation)
    max_segment_bytes: u64,
    /// Maximum total bytes of closed WAL segments retained on disk (`None` keeps all until `checkpoint`)
    max_retained_bytes: Option<u64>,
    /// Current sequence number
    sequence: u64,
    /// Sync mode (flush after every write)
    sync_mode: bool,
    /// Bytes appended since the last `sync`, for the `wal__fsync_start` probe.
    unsynced_bytes: u64,
}

impl Wal {
    /// Create a new WAL
    pub fn new(path: impl AsRef<Path>) -> WalResult<Self> {
        let path = path.as_ref().to_path_buf();

        // Create directory if it doesn't exist
        std::fs::create_dir_all(&path)?;

        // Find the latest sequence number from existing WAL files
        let sequence = Self::find_latest_sequence(&path)?;
        let max_segment_bytes = Self::segment_bytes_from_env();
        let max_retained_bytes = Self::max_retained_bytes_from_env();

        info!("Initializing WAL at {:?}, sequence: {}", path, sequence);

        let mut wal = Self {
            path,
            current_file: None,
            current_file_path: None,
            current_file_bytes: 0,
            max_segment_bytes,
            max_retained_bytes,
            sequence,
            sync_mode: Self::sync_mode_from_env(),
            unsynced_bytes: 0,
        };
        // Enforce retention ceiling on any segments left over from prior runs.
        wal.prune_closed_segments()?;
        Ok(wal)
    }

    fn segment_bytes_from_env() -> u64 {
        std::env::var("SAMYAMA_WAL_SEGMENT_BYTES")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_WAL_SEGMENT_BYTES)
    }

    fn max_retained_bytes_from_env() -> Option<u64> {
        match std::env::var("SAMYAMA_WAL_MAX_BYTES") {
            Ok(v) => match v.trim().parse::<u64>() {
                Ok(0) => None,
                Ok(n) => Some(n),
                Err(_) => Some(DEFAULT_WAL_MAX_BYTES),
            },
            Err(_) => Some(DEFAULT_WAL_MAX_BYTES),
        }
    }

    /// Configure the segment rotation threshold in bytes (`0` disables size-based rotation).
    pub fn set_max_segment_bytes(&mut self, bytes: u64) {
        self.max_segment_bytes = bytes;
    }

    /// Configure the maximum bytes of closed WAL segments kept on disk (`None` keeps all until `checkpoint`).
    pub fn set_max_retained_bytes(&mut self, max_bytes: Option<u64>) {
        self.max_retained_bytes = max_bytes;
    }

    /// Total bytes across all WAL segment files currently in `wal/`.
    pub fn total_disk_bytes(&self) -> WalResult<u64> {
        let mut total = 0u64;
        for file in self.get_wal_files()? {
            if self.current_file_path.as_deref() == Some(file.as_path()) {
                total += self.current_file_bytes;
            } else if let Ok(meta) = std::fs::metadata(&file) {
                total += meta.len();
            }
        }
        Ok(total)
    }

    /// Whether an acknowledged write has been forced to the platter.
    ///
    /// `SAMYAMA_FSYNC=1` turns it on. **Off by default**, which is what the
    /// engine has always done, and the default is the honest one to keep: this
    /// is a change of what users can choose, not a change of what they get
    /// without asking. `docs/ACID-GUARANTEES.md` §4 states both costs.
    ///
    /// Read once, at construction. A durability level that could change under
    /// a running process would make "was this write durable?" unanswerable for
    /// any particular write.
    fn sync_mode_from_env() -> bool {
        matches!(
            std::env::var("SAMYAMA_FSYNC").unwrap_or_default().to_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    }

    /// Set sync mode.
    ///
    /// Exists so a caller can override the environment — the benchmark that
    /// measures what fsync costs needs both modes in one process.
    pub fn set_sync_mode(&mut self, sync: bool) {
        self.sync_mode = sync;
        debug!("WAL sync mode: {}", sync);
    }

    /// Is an acknowledged write forced to the platter?
    pub fn sync_mode(&self) -> bool {
        self.sync_mode
    }

    /// Get current sequence number
    ///
    /// Returns the current WAL sequence number which increments with each write.
    /// This is needed by PersistenceManager::checkpoint() to record the actual
    /// checkpoint sequence instead of always using 0, which was causing misleading
    /// output in the banking demo (WAL checkpoint always showed sequence 0).
    pub fn current_sequence(&self) -> u64 {
        self.sequence
    }

    /// Append an entry to the WAL, durably when sync mode is on.
    ///
    /// [`Self::append_unsynced`] followed by [`Self::sync`]: with
    /// `SAMYAMA_FSYNC=1` the entry is on the platter when this returns.
    pub fn append(&mut self, entry: WalEntry) -> WalResult<u64> {
        let sequence = self.append_unsynced(entry)?;
        self.sync()?;
        Ok(sequence)
    }

    /// Append an entry **without** the durability barrier.
    ///
    /// For a caller writing many entries for one acknowledgement: it appends
    /// each, then calls [`Self::sync`] once before acknowledging -- one fsync
    /// for the batch rather than one per entry (#1666). The caller owns the
    /// promise: nothing appended this way may be acknowledged before `sync`
    /// has returned.
    pub fn append_unsynced(&mut self, entry: WalEntry) -> WalResult<u64> {
        #[cfg(test)]
        WAL_APPENDS.with(|c| c.set(c.get() + 1));
        let sequence = self.sequence + 1;

        // Encode as a format-1 record (see the module docs).
        let data = encode_v1(sequence, &entry)?;
        if data.len() as u64 >= FORMAT_FLAG as u64 {
            return Err(WalError::InvalidEntry(format!(
                "WAL record of {} bytes exceeds the 2 GiB record limit",
                data.len()
            )));
        }

        // Ensure we have an open file and record the exact byte offset before
        // this record so a failed or torn write (`ENOSPC` / `EIO`) can truncate
        // any partial prefix instead of stranding later records (#1655, #2208).
        if self.current_file.is_none() {
            self.open_new_file_at(sequence)?;
        }
        // Every byte before this record, buffered or written.
        let clean_len = self.current_file_bytes;

        let write_res: WalResult<()> = (|| {
            // A disk that fails this write (#2208). `short-*` leaves the bytes a
            // write that ran out of space part-way leaves: a length word promising
            // a body, and half of it.
            failpoint!(crate::failpoints::WAL_APPEND, |arg: Option<String>| {
                if let Some(kind) = crate::failpoints::short_write(arg.as_deref()) {
                    if let Some(ref mut file) = self.current_file {
                        let _ = file.write_all(&(data.len() as u32 | FORMAT_FLAG).to_le_bytes());
                        let _ = file.write_all(&data[..data.len() / 2]);
                    }
                    return Err(WalError::Io(crate::failpoints::io_error(Some(kind))));
                }
                Err(WalError::Io(crate::failpoints::io_error(arg.as_deref())))
            });

            if let Some(ref mut file) = self.current_file {
                file.write_all(&(data.len() as u32 | FORMAT_FLAG).to_le_bytes())?;
                file.write_all(&data)?;
            }
            Ok(())
        })();

        if let Err(err) = write_res {
            // Closed either way: the next append opens a segment of its own.
            self.current_file_path = None;
            self.current_file_bytes = 0;
            if let Some(mut bw) = self.current_file.take() {
                let _ = bw.flush();
                // Without the buffer, which a drop would write a second time.
                let (file, _) = bw.into_parts();
                // Cut only: if earlier records did not all reach the file it
                // is shorter than `clean_len`, and growing it would add zeros.
                if file.metadata().is_ok_and(|m| m.len() > clean_len) {
                    let _ = file.set_len(clean_len);
                }
            }
            return Err(err);
        }

        self.sequence = sequence;
        let written = 4 + data.len() as u64;
        self.unsynced_bytes += written;
        self.current_file_bytes += written;
        Ok(sequence)
    }

    /// Make every entry appended so far durable, when sync mode is on; a
    /// no-op otherwise, as the per-append barrier always was.
    ///
    /// `flush()` alone moves bytes out of the `BufWriter` into the OS page
    /// cache and is **not** a durability barrier — a host crash or power loss
    /// still loses them. `sync_data()` is the barrier, and it is what "durable"
    /// has to mean for a write that has been acknowledged (#1309).
    ///
    /// `sync_data` rather than `sync_all`: the file's length and contents are
    /// what a replay needs, and skipping the metadata flush is the cheaper of
    /// the two barriers.
    pub fn sync(&mut self) -> WalResult<()> {
        #[cfg(test)]
        WAL_SYNCS.with(|c| c.set(c.get() + 1));
        if self.sync_mode {
            if let Some(ref mut file) = self.current_file {
                // The probes bracket the barrier and nothing else: the bytes it
                // makes durable, then how long the disk took (#2219).
                let started = crate::usdt::wal_fsync_start(self.unsynced_bytes);
                file.flush()?;
                // The barrier failing, as `fsync` does on a dying disk (#2208).
                failpoint!(crate::failpoints::WAL_SYNC, |arg: Option<String>| {
                    Err(WalError::Io(crate::failpoints::io_error(arg.as_deref())))
                });
                file.get_ref().sync_data()?;
                crate::usdt::wal_fsync_done(started);
            }
        }
        self.unsynced_bytes = 0;
        Ok(())
    }

    /// Force flush the WAL
    pub fn flush(&mut self) -> WalResult<()> {
        if let Some(ref mut file) = self.current_file {
            file.flush()?;
        }
        Ok(())
    }

    /// Replay the WAL from a specific sequence number
    pub fn replay<F>(&self, from_sequence: u64, mut callback: F) -> WalResult<u64>
    where
        F: FnMut(&WalEntry) -> WalResult<()>,
    {
        info!("Replaying WAL from sequence {}", from_sequence);

        let files = self.get_wal_files()?;
        let mut replayed = 0u64;
        let mut last_sequence = from_sequence;

        for file_path in files {
            let file = File::open(&file_path)?;
            let mut reader = BufReader::new(file);
            let mut buf = Vec::new();
            // Byte offset of the current record's length word in this file.
            let mut offset = 0u64;

            loop {
                // Read length prefix
                let mut len_bytes = [0u8; 4];
                match reader.read_exact(&mut len_bytes) {
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                    Err(e) => return Err(e.into()),
                }

                let word = u32::from_le_bytes(len_bytes);
                let versioned = word & FORMAT_FLAG != 0;
                let len = (word & !FORMAT_FLAG) as usize;

                // Read record data.
                //
                // A record whose body is short is a **torn tail**: the process
                // died between writing the length prefix and writing the bytes
                // it promised. That is the ordinary shape of a crash, and the
                // record was never acknowledged to anyone, so dropping it is
                // correct.
                //
                // Propagating the error here was not. It abandoned the whole
                // replay and took every complete record before it down with the
                // torn one -- so a clean crash made the WAL unreplayable rather
                // than replayable up to the last good record. The length-prefix
                // read above has always stopped cleanly on a short read; this
                // is the same stop, for the same reason, one field later
                // (samyama-graph#1311).
                //
                // A failed **checksum** still errors. That is corruption of a
                // record that was written in full, which is a different fact
                // from a write that did not finish, and quietly discarding it
                // would hide a damaged disk.
                buf.resize(len, 0);
                match reader.read_exact(&mut buf) {
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                        warn!(
                            "WAL {}: a record promising {} bytes is short; the write \
                             did not finish. Replaying up to the previous record.",
                            file_path.display(),
                            len
                        );
                        break;
                    }
                    Err(e) => return Err(e.into()),
                }

                let record_offset = offset;
                offset += 4 + len as u64;

                // Verify the checksum and decode. Format 1 checks the CRC
                // before decoding, so damage anywhere in the body -- sequence
                // included -- is reported as corruption.
                let (sequence, entry) = match decode_body(versioned, &buf) {
                    Ok(decoded) => decoded,
                    Err(DecodeError::Checksum) => {
                        warn!(
                            "WAL {}: checksum mismatch in the record at byte {}; \
                             stopping replay",
                            file_path.display(),
                            record_offset
                        );
                        return Err(WalError::Corruption(record_offset));
                    }
                    Err(DecodeError::Other(e)) => return Err(e),
                };

                // Skip if before from_sequence
                if sequence < from_sequence {
                    continue;
                }

                // Apply entry
                callback(&entry)?;
                replayed += 1;
                last_sequence = sequence;
            }
        }

        info!("Replayed {} WAL entries, last sequence: {}", replayed, last_sequence);
        Ok(last_sequence)
    }

    /// Create a checkpoint and truncate all older WAL segment files (#2506).
    ///
    /// Flushes and closes the active segment, writes the checkpoint marker as
    /// the first record of a fresh segment file, flushes (and syncs when sync
    /// mode is on), and deletes every prior segment file. Writing the new
    /// segment before unlinking old ones ensures `wal/` is never empty and
    /// preserves the monotonic sequence watermark across restarts.
    pub fn checkpoint(&mut self, sequence: u64) -> WalResult<()> {
        info!("Creating WAL checkpoint at sequence {}", sequence);

        // Flush and sync any pending records before closing the active segment.
        self.sync()?;
        self.flush()?;
        self.current_file = None;
        self.current_file_path = None;
        self.current_file_bytes = 0;

        let prior_files = self.get_wal_files()?;

        // Append checkpoint marker into a brand-new segment file.
        let timestamp = chrono::Utc::now().timestamp();
        self.append(WalEntry::Checkpoint {
            sequence,
            timestamp,
        })?;
        self.flush()?;

        // Delete all pre-checkpoint WAL segment files.
        for old_path in prior_files {
            if self.current_file_path.as_deref() != Some(old_path.as_path()) {
                if let Err(e) = std::fs::remove_file(&old_path) {
                    if e.kind() != io::ErrorKind::NotFound {
                        return Err(e.into());
                    }
                }
            }
        }

        Ok(())
    }

    /// Rotate the active WAL segment when it reaches the segment threshold and
    /// prune oldest closed segments to stay within `max_retained_bytes` (#2506).
    ///
    /// Call only after the corresponding records have been synced (`Wal::sync`)
    /// and committed to RocksDB, so no unpersisted record is ever rotated or
    /// trimmed. On the common path (`current_file_bytes < threshold`), this is
    /// a single integer check with zero syscalls.
    pub fn rotate_and_prune_committed(&mut self) -> WalResult<()> {
        let effective_segment_limit = match (self.max_segment_bytes, self.max_retained_bytes) {
            (0, None) => return Ok(()),
            (0, Some(max_ret)) => (max_ret / 2).max(1),
            (seg, None) => seg,
            (seg, Some(max_ret)) => seg.min((max_ret / 2).max(1)),
        };

        if self.current_file_bytes < effective_segment_limit {
            return Ok(());
        }

        self.flush()?;
        self.current_file = None;
        self.current_file_path = None;
        self.current_file_bytes = 0;

        self.prune_closed_segments()
    }

    /// Remove oldest closed WAL segments until total closed bytes fit within
    /// `max_retained_bytes`, always keeping at least the newest closed segment
    /// so `wal/` retains its sequence watermark and is never empty.
    fn prune_closed_segments(&mut self) -> WalResult<()> {
        let Some(max_bytes) = self.max_retained_bytes else {
            return Ok(());
        };

        let files = self.get_wal_files()?;
        let mut closed: Vec<(PathBuf, u64)> = Vec::with_capacity(files.len());
        let mut total_bytes = self.current_file_bytes;

        for path in files {
            if self.current_file_path.as_deref() == Some(path.as_path()) {
                continue;
            }
            let len = match std::fs::metadata(&path) {
                Ok(m) => m.len(),
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            total_bytes += len;
            closed.push((path, len));
        }

        // Keep at least one segment on disk when no active file is currently open.
        let min_keep = usize::from(self.current_file.is_none());
        let mut idx = 0usize;
        while total_bytes > max_bytes && closed.len().saturating_sub(idx) > min_keep {
            let (ref victim, len) = closed[idx];
            match std::fs::remove_file(victim) {
                Ok(()) => {
                    debug!("Pruned old WAL segment {:?} ({} bytes)", victim, len);
                    total_bytes = total_bytes.saturating_sub(len);
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    total_bytes = total_bytes.saturating_sub(len);
                }
                Err(e) => return Err(e.into()),
            }
            idx += 1;
        }
        Ok(())
    }

    /// Open a new WAL file
    fn open_new_file_at(&mut self, seq: u64) -> WalResult<()> {
        let filename = format!("wal-{:016x}.log", seq);
        let file_path = self.path.join(filename);

        debug!("Opening new WAL file: {:?}", file_path);

        let existing_len = std::fs::metadata(&file_path).map(|m| m.len()).unwrap_or(0);
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&file_path)?;

        self.current_file = Some(BufWriter::new(file));
        self.current_file_path = Some(file_path);
        self.current_file_bytes = existing_len;
        Ok(())
    }

    /// Find the latest sequence number from existing WAL files
    fn find_latest_sequence(path: &Path) -> WalResult<u64> {
        let files = match std::fs::read_dir(path) {
            Ok(entries) => entries,
            Err(_) => return Ok(0), // No directory yet
        };

        let mut max_sequence = 0u64;
        let mut newest_file: Option<(u64, PathBuf)> = None;

        for entry in files.flatten() {
            if let Some(filename) = entry.file_name().to_str() {
                if filename.starts_with("wal-") && filename.ends_with(".log") {
                    // Parse sequence from filename
                    if let Some(seq_str) = filename.strip_prefix("wal-").and_then(|s| s.strip_suffix(".log")) {
                        if let Ok(seq) = u64::from_str_radix(seq_str, 16) {
                            max_sequence = max_sequence.max(seq);
                            if newest_file.as_ref().is_none_or(|(best, _)| seq >= *best) {
                                newest_file = Some((seq, entry.path()));
                            }
                        }
                    }
                }
            }
        }

        // Best-effort scan of the newest valid segment so sequence numbers stay
        // strictly monotonic across restarts instead of rewinding to the
        // segment's first sequence. Any EOF or decode error stops cleanly so
        // corrupt-tail fixtures still open and report errors through `replay`.
        if let Some((_, ref newest_path)) = newest_file {
            if let Ok(file) = File::open(newest_path) {
                let mut reader = BufReader::new(file);
                let mut buf = Vec::new();
                loop {
                    let mut len_bytes = [0u8; 4];
                    if reader.read_exact(&mut len_bytes).is_err() {
                        break;
                    }
                    let word = u32::from_le_bytes(len_bytes);
                    let versioned = word & FORMAT_FLAG != 0;
                    let len = (word & !FORMAT_FLAG) as usize;
                    if len > 64 * 1024 * 1024 {
                        break;
                    }
                    buf.resize(len, 0);
                    if reader.read_exact(&mut buf).is_err() {
                        break;
                    }
                    match decode_body(versioned, &buf) {
                        Ok((seq, _)) => max_sequence = max_sequence.max(seq),
                        Err(_) => break,
                    }
                }
            }
        }

        Ok(max_sequence)
    }

    /// Get all WAL files in sequence order
    fn get_wal_files(&self) -> WalResult<Vec<PathBuf>> {
        let mut files = Vec::new();

        let entries = std::fs::read_dir(&self.path)?;

        for entry in entries.flatten() {
            if let Some(filename) = entry.file_name().to_str() {
                if filename.starts_with("wal-") && filename.ends_with(".log") {
                    files.push(entry.path());
                }
            }
        }

        // Sort by filename (which includes sequence)
        files.sort();

        Ok(files)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sync_reports_the_bytes_appended_since_the_last_one() {
        // `wal__fsync_start(bytes)` (#2219): what the barrier makes durable.
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::new(dir.path()).unwrap();
        assert_eq!(wal.unsynced_bytes, 0);
        wal.append_unsynced(WalEntry::Checkpoint { sequence: 1, timestamp: 0 }).unwrap();
        let one = wal.unsynced_bytes;
        assert!(one > 4, "length prefix plus a record: {one}");
        wal.append_unsynced(WalEntry::Checkpoint { sequence: 2, timestamp: 0 }).unwrap();
        assert_eq!(wal.unsynced_bytes, 2 * one, "two records of the same size");
        wal.sync().unwrap();
        assert_eq!(wal.unsynced_bytes, 0, "a sync starts the count again");
    }
    use tempfile::TempDir;

    #[test]
    fn test_wal_creation() {
        let temp_dir = TempDir::new().unwrap();
        let wal = Wal::new(temp_dir.path()).unwrap();
        assert_eq!(wal.sequence, 0);
    }

    #[test]
    fn test_wal_append() {
        let temp_dir = TempDir::new().unwrap();
        let mut wal = Wal::new(temp_dir.path()).unwrap();

        let entry = WalEntry::CreateNode {
            tenant: "default".to_string(),
            node_id: 1,
            labels: vec!["Person".to_string()],
            properties: vec![],
        };

        let seq = wal.append(entry).unwrap();
        assert_eq!(seq, 1);

        wal.flush().unwrap();
    }

    #[test]
    fn test_wal_replay() {
        let temp_dir = TempDir::new().unwrap();
        let mut wal = Wal::new(temp_dir.path()).unwrap();

        // Append some entries
        for i in 1..=5 {
            let entry = WalEntry::CreateNode {
                tenant: "default".to_string(),
                node_id: i,
                labels: vec![],
                properties: vec![],
            };
            wal.append(entry).unwrap();
        }

        wal.flush().unwrap();

        // Replay
        let mut count = 0;
        wal.replay(0, |_entry| {
            count += 1;
            Ok(())
        }).unwrap();

        assert_eq!(count, 5);
    }

    #[test]
    fn test_wal_checkpoint() {
        let temp_dir = TempDir::new().unwrap();
        let mut wal = Wal::new(temp_dir.path()).unwrap();

        // Append entries
        for i in 1..=10 {
            let entry = WalEntry::CreateNode {
                tenant: "default".to_string(),
                node_id: i,
                labels: vec![],
                properties: vec![],
            };
            wal.append(entry).unwrap();
        }

        // Create checkpoint
        wal.checkpoint(10).unwrap();

        // Verify checkpoint was appended
        let mut found_checkpoint = false;
        wal.replay(0, |entry| {
            if matches!(entry, WalEntry::Checkpoint { .. }) {
                found_checkpoint = true;
            }
            Ok(())
        }).unwrap();

        assert!(found_checkpoint);
    }

    #[test]
    fn test_wal_versioned_node_update() {
        let dir = TempDir::new().unwrap();
        let mut wal = Wal::new(dir.path()).unwrap();

        let entry = WalEntry::UpdateNodeProperties {
            tenant: "default".to_string(),
            node_id: 42,
            properties: vec![1, 2, 3],
            version: 5,
        };
        let seq = wal.append(entry).unwrap();
        assert_eq!(seq, 1);
        wal.flush().unwrap();

        let mut found = false;
        wal.replay(0, |entry| {
            if let WalEntry::UpdateNodeProperties { node_id, version, .. } = entry {
                assert_eq!(*node_id, 42);
                assert_eq!(*version, 5);
                found = true;
            }
            Ok(())
        }).unwrap();
        assert!(found);
    }

    #[test]
    fn test_wal_versioned_edge_update() {
        let dir = TempDir::new().unwrap();
        let mut wal = Wal::new(dir.path()).unwrap();

        let entry = WalEntry::UpdateEdgeProperties {
            tenant: "default".to_string(),
            edge_id: 99,
            properties: vec![4, 5, 6],
            version: 3,
        };
        wal.append(entry).unwrap();
        wal.flush().unwrap();

        let mut found = false;
        wal.replay(0, |entry| {
            if let WalEntry::UpdateEdgeProperties { edge_id, version, .. } = entry {
                assert_eq!(*edge_id, 99);
                assert_eq!(*version, 3);
                found = true;
            }
            Ok(())
        }).unwrap();
        assert!(found);
    }

    #[test]
    fn test_wal_legacy_entry_defaults_version_zero() {
        let dir = TempDir::new().unwrap();
        let mut wal = Wal::new(dir.path()).unwrap();

        let entry = WalEntry::UpdateNodeProperties {
            tenant: "t".to_string(),
            node_id: 1,
            properties: vec![],
            version: 0,
        };
        wal.append(entry).unwrap();
        wal.flush().unwrap();

        let mut found_version = None;
        wal.replay(0, |entry| {
            if let WalEntry::UpdateNodeProperties { version, .. } = entry {
                found_version = Some(*version);
            }
            Ok(())
        }).unwrap();
        assert_eq!(found_version, Some(0));
    }

    fn node_entry(id: u64) -> WalEntry {
        WalEntry::CreateNode {
            tenant: "default".to_string(),
            node_id: id,
            labels: vec!["L".to_string()],
            properties: vec![],
        }
    }

    /// Write raw records (length word, body) into a WAL file of the directory.
    fn write_records(dir: &Path, name: &str, records: &[(u32, Vec<u8>)]) {
        let mut f = File::create(dir.join(name)).unwrap();
        for (word, body) in records {
            f.write_all(&word.to_le_bytes()).unwrap();
            f.write_all(body).unwrap();
        }
    }

    fn legacy_body(sequence: u64, entry: &WalEntry, corrupt: bool) -> Vec<u8> {
        let bytes = bincode::serialize(entry).unwrap();
        let mut checksum = bytes.iter().fold(0u32, |acc, &b| acc ^ (b as u32));
        if corrupt {
            checksum ^= 0xff;
        }
        bincode::serialize(&(sequence, entry, checksum)).unwrap()
    }

    fn replay_all(wal: &Wal, from: u64) -> WalResult<Vec<u64>> {
        let mut ids = Vec::new();
        wal.replay(from, |e| {
            if let WalEntry::CreateNode { node_id, .. } = e {
                ids.push(*node_id);
            }
            Ok(())
        })?;
        Ok(ids)
    }

    #[test]
    fn a_legacy_record_still_replays() {
        let dir = TempDir::new().unwrap();
        let body = legacy_body(1, &node_entry(7), false);
        write_records(
            dir.path(),
            "wal-0000000000000000.log",
            &[(body.len() as u32, body)],
        );
        let wal = Wal::new(dir.path()).unwrap();
        assert_eq!(replay_all(&wal, 0).unwrap(), vec![7]);
    }

    #[test]
    fn a_legacy_record_with_a_bad_checksum_is_corruption() {
        let dir = TempDir::new().unwrap();
        let body = legacy_body(1, &node_entry(7), true);
        write_records(
            dir.path(),
            "wal-0000000000000000.log",
            &[(body.len() as u32, body)],
        );
        let wal = Wal::new(dir.path()).unwrap();
        assert!(matches!(replay_all(&wal, 0), Err(WalError::Corruption(0))));
    }

    #[test]
    fn a_legacy_record_that_does_not_decode_is_an_error() {
        let dir = TempDir::new().unwrap();
        write_records(
            dir.path(),
            "wal-0000000000000000.log",
            &[(3, vec![1, 2, 3])],
        );
        let wal = Wal::new(dir.path()).unwrap();
        assert!(matches!(
            replay_all(&wal, 0),
            Err(WalError::Serialization(_))
        ));
    }

    #[test]
    fn a_versioned_record_too_short_for_its_checksum_is_corruption() {
        let dir = TempDir::new().unwrap();
        write_records(
            dir.path(),
            "wal-0000000000000000.log",
            &[(3 | FORMAT_FLAG, vec![1, 2, 3])],
        );
        let wal = Wal::new(dir.path()).unwrap();
        assert!(matches!(replay_all(&wal, 0), Err(WalError::Corruption(0))));
    }

    #[test]
    fn an_unknown_record_format_is_refused_by_name() {
        let dir = TempDir::new().unwrap();
        let mut body = encode_v1(1, &node_entry(1)).unwrap();
        // Change the format byte and re-seal it so the checksum still holds.
        body.truncate(body.len() - V1_CRC_LEN);
        body[0] = 9;
        let crc = crc32fast::hash(&body);
        body.extend_from_slice(&crc.to_le_bytes());
        write_records(
            dir.path(),
            "wal-0000000000000000.log",
            &[(body.len() as u32 | FORMAT_FLAG, body)],
        );
        let wal = Wal::new(dir.path()).unwrap();
        match replay_all(&wal, 0) {
            Err(WalError::InvalidEntry(msg)) => assert!(msg.contains("format 9"), "{msg}"),
            other => panic!("expected an invalid-entry error, got {other:?}"),
        }
    }

    #[test]
    fn a_body_that_does_not_decode_under_a_valid_checksum_is_an_error() {
        let dir = TempDir::new().unwrap();
        let mut body = vec![FORMAT_V1];
        body.extend_from_slice(&1u64.to_le_bytes());
        body.extend_from_slice(&[0xff, 0xff, 0xff, 0xff]);
        let crc = crc32fast::hash(&body);
        body.extend_from_slice(&crc.to_le_bytes());
        write_records(
            dir.path(),
            "wal-0000000000000000.log",
            &[(body.len() as u32 | FORMAT_FLAG, body)],
        );
        let wal = Wal::new(dir.path()).unwrap();
        assert!(matches!(
            replay_all(&wal, 0),
            Err(WalError::Serialization(_))
        ));
    }

    #[test]
    fn replay_skips_records_before_the_requested_sequence() {
        let dir = TempDir::new().unwrap();
        let mut wal = Wal::new(dir.path()).unwrap();
        for id in 1..=4 {
            wal.append(node_entry(id)).unwrap();
        }
        wal.flush().unwrap();
        assert_eq!(replay_all(&wal, 3).unwrap(), vec![3, 4]);
    }

    #[test]
    fn sync_mode_can_be_forced_and_still_appends() {
        let dir = TempDir::new().unwrap();
        let mut wal = Wal::new(dir.path()).unwrap();
        wal.set_sync_mode(true);
        assert!(wal.sync_mode());
        assert_eq!(wal.append(node_entry(1)).unwrap(), 1);
        wal.set_sync_mode(false);
        assert!(!wal.sync_mode());
        assert_eq!(wal.current_sequence(), 1);
        assert_eq!(replay_all(&wal, 0).unwrap(), vec![1]);
    }

    #[test]
    fn unrelated_and_unparseable_files_are_ignored() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("notes.txt"), b"hello").unwrap();
        std::fs::write(dir.path().join("wal-zzzz.log"), b"").unwrap();
        let wal = Wal::new(dir.path()).unwrap();
        assert_eq!(
            wal.current_sequence(),
            0,
            "a non-hex name does not set the sequence"
        );
        assert!(replay_all(&wal, 0).unwrap().is_empty());
    }

    #[test]
    fn a_torn_tail_is_dropped_and_earlier_records_replay() {
        let dir = TempDir::new().unwrap();
        let good = encode_v1(1, &node_entry(5)).unwrap();
        write_records(
            dir.path(),
            "wal-0000000000000000.log",
            &[
                (good.len() as u32 | FORMAT_FLAG, good),
                // Promises 100 bytes, delivers 3: the write did not finish.
                (100 | FORMAT_FLAG, vec![1, 2, 3]),
            ],
        );
        let wal = Wal::new(dir.path()).unwrap();
        assert_eq!(replay_all(&wal, 0).unwrap(), vec![5]);
    }

    #[test]
    fn a_versioned_record_with_a_bad_crc_is_corruption_at_its_offset() {
        let dir = TempDir::new().unwrap();
        let good = encode_v1(1, &node_entry(5)).unwrap();
        let mut bad = encode_v1(2, &node_entry(6)).unwrap();
        let last = bad.len() - 1;
        bad[last] ^= 0xff;
        let first_len = good.len() as u64;
        write_records(
            dir.path(),
            "wal-0000000000000000.log",
            &[
                (good.len() as u32 | FORMAT_FLAG, good),
                (bad.len() as u32 | FORMAT_FLAG, bad),
            ],
        );
        let wal = Wal::new(dir.path()).unwrap();
        match replay_all(&wal, 0) {
            Err(WalError::Corruption(offset)) => assert_eq!(offset, 4 + first_len),
            other => panic!("expected corruption, got {other:?}"),
        }
    }
}

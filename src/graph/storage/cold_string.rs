//! Hybrid RAM/disk columnar string tiering (`Column::ColdString`, `#1656`, `#2420`, `PERF-11` / `HW-01`).
//!
//! Keeps graph topology, numeric/temporal columns, and compact string offset/prefix
//! directories resident in RAM while storing heavy string payloads in per-column
//! append-only files read via `pread` (`FileExt::read_at` / `seek_read`)
//! behind a shared byte-bounded LRU cache (`--hot-budget`).
//!
//! The files are a cache of what the server already holds elsewhere, not a store:
//! each is unnamed (`tempfile_in`), so it belongs to one process, is never reused
//! after a restart, and is freed by the OS when its column goes or the process dies.
//!
//! A string that cannot be written (disk full, IO error) stays in RAM in
//! [`ColdStringColumn`]'s `unwritten` map: running out of cold storage costs memory,
//! never a value.
//!
//! Deliberately avoids `mmap` (`#2420` Trap B): faulted `mmap` pages count directly
//! against process `VmRSS` (`/proc/self/status`) and an unindexed string scan would
//! evict hot CSR/numeric working-set pages. Instead:
//! - Point reads (`get`) consult [`HotStringCache`] and issue `pread` on miss.
//! - Filter comparisons on `Prefix16` ("German string") columns reject `=` / `<>` /
//!   `STARTS WITH` / ordering mismatches in RAM from `(len, prefix[4])` with zero
//!   disk I/O, and resolve strings of `<= 4` bytes directly from the inline prefix.
//! - Full-string scan comparisons (`CONTAINS`, `ENDS WITH`, or long prefix ties)
//!   read via `pread` into a reusable buffer without inserting into [`HotStringCache`]
//!   and issue `posix_fadvise(..., POSIX_FADV_DONTNEED)` on Linux so sequential scans
//!   leave `VmRSS` bounded.

use std::collections::VecDeque;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rustc_hash::FxHashMap;

use super::columnar::ColumnData;

/// In-RAM directory entry layout for a [`ColdStringColumn`] (`#2420`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColdHeaderMode {
    /// 16 B/row "German string" header: `(offset: u64, len: u32, prefix: [u8; 4])`.
    /// Used by `workstation` and `--hot-budget`-enabled `server`.
    /// Strings `<= 4` bytes live inline in `prefix` with zero blob bytes.
    Prefix16,
    /// 8 B/row compact header: `(offset_u48 | (len_u16 << 48))`.
    /// Used by `edge` and `micro` profiles for maximum RAM density.
    Compact8,
}

impl ColdHeaderMode {
    pub fn as_str(self) -> &'static str {
        match self {
            ColdHeaderMode::Prefix16 => "prefix16",
            ColdHeaderMode::Compact8 => "compact8",
        }
    }
}

/// Storage tiering mode (`--tier` / `SAMYAMA_STORAGE_TIER`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TieringMode {
    /// Keep all string columns resident in RAM (`server` default when no budget is set).
    #[default]
    Hot,
    /// Keep short strings (`< min_cold_string_bytes`) in RAM or inline, and tier
    /// heavy strings (`>= min_cold_string_bytes`) into blob files.
    Hybrid,
    /// Tier all non-inline string columns into blob files.
    Cold,
}

impl TieringMode {
    pub fn as_str(self) -> &'static str {
        match self {
            TieringMode::Hot => "hot",
            TieringMode::Hybrid => "hybrid",
            TieringMode::Cold => "cold",
        }
    }
}

impl std::str::FromStr for TieringMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "hot" | "ram" | "memory" => Ok(TieringMode::Hot),
            "hybrid" | "auto" | "tiered" => Ok(TieringMode::Hybrid),
            "cold" | "disk" => Ok(TieringMode::Cold),
            _ => Err(format!(
                "unknown storage tier {s:?}; expected one of hot, hybrid, cold"
            )),
        }
    }
}

/// Resolved hot/cold string tiering policy (`#1656`, `#2420`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TieringConfig {
    pub mode: TieringMode,
    pub header_mode: ColdHeaderMode,
    /// Maximum RAM bytes held by [`HotStringCache`]. `0` disables caching (pure `pread`).
    pub hot_budget_bytes: usize,
    /// Minimum UTF-8 byte length that triggers `ColdString` tiering (`0` tiers all strings).
    pub min_cold_string_bytes: usize,
    /// Directory for blob files (`--cold-path`), or `None` to use
    /// `<data_path>/cold_strings` / an ephemeral temp directory.
    pub cold_path: Option<PathBuf>,
}

impl Default for TieringConfig {
    fn default() -> Self {
        Self {
            mode: TieringMode::Hot,
            header_mode: ColdHeaderMode::Prefix16,
            hot_budget_bytes: 0,
            min_cold_string_bytes: usize::MAX,
            cold_path: None,
        }
    }
}

impl TieringConfig {
    pub fn is_enabled(&self) -> bool {
        self.mode != TieringMode::Hot
    }
}

/// Snapshot of [`HotStringCache`] metrics for `/api/tiers`, `/api/memory`, and `CALL db.tier()`.
#[derive(Debug, Clone)]
pub struct HotCacheStats {
    pub mode: TieringMode,
    pub header_mode: ColdHeaderMode,
    pub hot_budget_bytes: usize,
    pub min_cold_string_bytes: usize,
    pub cached_bytes: usize,
    pub cached_entries: usize,
    pub cold_path: PathBuf,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub disk_reads: u64,
}

#[derive(Default)]
struct LruInner {
    /// `(blob_id, offset) -> (generation, Arc<str>)`
    entries: FxHashMap<(u64, u64), (u64, Arc<str>)>,
    /// FIFO queue of `(blob_id, offset, generation)`; stale generations are skipped on pop.
    order: VecDeque<(u64, u64, u64)>,
    next_gen: u64,
    used_bytes: usize,
}

/// Shared byte-bounded hot string cache and blob directory manager.
pub struct HotStringCache {
    mode: TieringMode,
    header_mode: ColdHeaderMode,
    min_cold_string_bytes: usize,
    budget_bytes: AtomicUsize,
    root_dir: PathBuf,
    _ephemeral_dir: Option<tempfile::TempDir>,
    next_blob_id: AtomicU64,
    lru: Mutex<LruInner>,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    disk_reads: AtomicU64,
}

impl std::fmt::Debug for HotStringCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HotStringCache")
            .field("mode", &self.mode)
            .field("header_mode", &self.header_mode)
            .field("budget_bytes", &self.budget_bytes.load(Ordering::Relaxed))
            .field("root_dir", &self.root_dir)
            .finish()
    }
}

impl HotStringCache {
    /// Create a tiering manager from `config`, falling back to `fallback_base_dir`
    /// (such as `<data_path>/cold_strings`) or an auto-cleaned temporary directory.
    pub fn new(config: &TieringConfig, fallback_base_dir: Option<&Path>) -> std::io::Result<Self> {
        let (root_dir, ephemeral_dir) = if let Some(explicit) = &config.cold_path {
            std::fs::create_dir_all(explicit)?;
            (explicit.clone(), None)
        } else if let Some(base) = fallback_base_dir {
            let dir = base.join("cold_strings");
            std::fs::create_dir_all(&dir)?;
            (dir, None)
        } else {
            let tmp = tempfile::Builder::new()
                .prefix("samyama-cold-str-")
                .tempdir()?;
            let path = tmp.path().to_path_buf();
            (path, Some(tmp))
        };

        Ok(Self {
            mode: config.mode,
            header_mode: config.header_mode,
            min_cold_string_bytes: match config.mode {
                TieringMode::Hot => usize::MAX,
                TieringMode::Hybrid => config.min_cold_string_bytes,
                TieringMode::Cold => 0,
            },
            budget_bytes: AtomicUsize::new(config.hot_budget_bytes),
            root_dir,
            _ephemeral_dir: ephemeral_dir,
            next_blob_id: AtomicU64::new(1),
            lru: Mutex::new(LruInner::default()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            disk_reads: AtomicU64::new(0),
        })
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.mode != TieringMode::Hot
    }

    #[inline]
    pub fn header_mode(&self) -> ColdHeaderMode {
        self.header_mode
    }

    #[inline]
    pub fn should_tier_string(&self, byte_len: usize) -> bool {
        self.is_enabled() && byte_len >= self.min_cold_string_bytes
    }

    #[inline]
    pub fn budget_bytes(&self) -> usize {
        self.budget_bytes.load(Ordering::Relaxed)
    }

    /// Resident bytes currently held by cached strings and LRU bookkeeping.
    pub fn cached_bytes(&self) -> usize {
        let guard = self.lru.lock().unwrap_or_else(|p| p.into_inner());
        guard.used_bytes
    }

    /// Dynamically update the hot string cache byte ceiling, evicting excess entries.
    pub fn set_budget_bytes(&self, new_budget: usize) -> usize {
        self.budget_bytes.store(new_budget, Ordering::Relaxed);
        let mut guard = self.lru.lock().unwrap_or_else(|p| p.into_inner());
        self.evict_to(&mut guard, new_budget);
        guard.used_bytes
    }

    /// Evict all cached hot strings, returning how many bytes were freed.
    pub fn evict_all(&self) -> usize {
        let mut guard = self.lru.lock().unwrap_or_else(|p| p.into_inner());
        let freed = guard.used_bytes;
        let evicted_count = guard.entries.len() as u64;
        guard.entries.clear();
        guard.order.clear();
        guard.used_bytes = 0;
        if evicted_count > 0 {
            self.evictions.fetch_add(evicted_count, Ordering::Relaxed);
        }
        freed
    }

    pub fn stats(&self) -> HotCacheStats {
        let guard = self.lru.lock().unwrap_or_else(|p| p.into_inner());
        HotCacheStats {
            mode: self.mode,
            header_mode: self.header_mode,
            hot_budget_bytes: self.budget_bytes(),
            min_cold_string_bytes: self.min_cold_string_bytes,
            cached_bytes: guard.used_bytes,
            cached_entries: guard.entries.len(),
            cold_path: self.root_dir.clone(),
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            disk_reads: self.disk_reads.load(Ordering::Relaxed),
        }
    }

    fn allocate_blob(&self) -> std::io::Result<(u64, File)> {
        let id = self.next_blob_id.fetch_add(1, Ordering::Relaxed);
        Ok((id, tempfile::tempfile_in(&self.root_dir)?))
    }

    fn lookup(&self, key: (u64, u64)) -> Option<Arc<str>> {
        if self.budget_bytes() == 0 {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let mut guard = self.lru.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((gen_slot, val)) = guard.entries.get(&key) {
            let val = Arc::clone(val);
            let _ = gen_slot;
            guard.next_gen += 1;
            let g = guard.next_gen;
            if let Some(entry) = guard.entries.get_mut(&key) {
                entry.0 = g;
            }
            guard.order.push_back((key.0, key.1, g));
            // Compact stale queue entries periodically so `order` never grows past 4x `entries`.
            if guard.order.len() > (guard.entries.len() * 4).max(1024) {
                let entries_ref = &guard.entries;
                let compacted: VecDeque<_> = guard
                    .order
                    .iter()
                    .copied()
                    .filter(|&(b, o, gen_id)| {
                        entries_ref.get(&(b, o)).is_some_and(|&(cur, _)| cur == gen_id)
                    })
                    .collect();
                guard.order = compacted;
            }
            drop(guard);
            self.hits.fetch_add(1, Ordering::Relaxed);
            Some(val)
        } else {
            drop(guard);
            self.misses.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    fn insert(&self, key: (u64, u64), value: &str) {
        let budget = self.budget_bytes();
        let entry_cost = value.len() + 64;
        // Single values exceeding 25% of the hot budget bypass cache insertion so
        // one giant document does not flush the working set.
        if budget == 0 || entry_cost > (budget / 4).max(64) {
            return;
        }
        let mut guard = self.lru.lock().unwrap_or_else(|p| p.into_inner());
        if guard.entries.contains_key(&key) {
            return;
        }
        self.evict_to(&mut guard, budget.saturating_sub(entry_cost));
        guard.next_gen += 1;
        let g = guard.next_gen;
        guard.entries.insert(key, (g, Arc::from(value)));
        guard.order.push_back((key.0, key.1, g));
        guard.used_bytes += entry_cost;
    }

    fn evict_to(&self, guard: &mut LruInner, target_bytes: usize) {
        let mut evicted = 0u64;
        while guard.used_bytes > target_bytes {
            let Some((b, o, g)) = guard.order.pop_front() else {
                guard.entries.clear();
                guard.used_bytes = 0;
                break;
            };
            let is_current = guard
                .entries
                .get(&(b, o))
                .is_some_and(|&(cur_gen, _)| cur_gen == g);
            if is_current {
                if let Some((_, val)) = guard.entries.remove(&(b, o)) {
                    let cost = val.len() + 64;
                    guard.used_bytes = guard.used_bytes.saturating_sub(cost);
                    evicted += 1;
                }
            }
        }
        if evicted > 0 {
            self.evictions.fetch_add(evicted, Ordering::Relaxed);
        }
    }

    #[inline]
    fn note_disk_read(&self) {
        self.disk_reads.fetch_add(1, Ordering::Relaxed);
    }
}

/// 16-byte prefix-accelerated "German string" cold reference (`#2420`).
#[derive(Debug, Clone, Copy, Default)]
#[repr(C)]
pub struct PrefixColdRef {
    pub offset: u64,
    pub len: u32,
    pub prefix: [u8; 4],
}

const _: [(); 16] = [(); std::mem::size_of::<PrefixColdRef>()];

/// 8-byte compact cold reference (`48-bit offset | 16-bit length`, `#2420`).
#[derive(Debug, Clone, Copy, Default)]
#[repr(C)]
pub struct CompactColdRef {
    packed: u64,
}

const _: [(); 8] = [(); std::mem::size_of::<CompactColdRef>()];

const COMPACT_OFFSET_MASK: u64 = 0x0000_FFFF_FFFF_FFFF;
const COMPACT_SPILL_LEN: u16 = 0xFFFF;

impl CompactColdRef {
    #[inline]
    fn new(offset: u64, len16: u16) -> Self {
        Self {
            packed: (offset & COMPACT_OFFSET_MASK) | ((len16 as u64) << 48),
        }
    }

    #[inline]
    fn offset(self) -> u64 {
        self.packed & COMPACT_OFFSET_MASK
    }

    #[inline]
    fn len16(self) -> u16 {
        (self.packed >> 48) as u16
    }
}

#[derive(Debug, Clone)]
enum ColdDirectory {
    Prefix16(ColumnData<PrefixColdRef>),
    Compact8(ColumnData<CompactColdRef>),
}

struct BlobFile {
    id: u64,
    file: File,
    /// Bytes written so far: where the next string goes.
    end: Mutex<u64>,
}

impl std::fmt::Debug for BlobFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let len = *self.end.lock().unwrap_or_else(|p| p.into_inner());
        f.debug_struct("BlobFile")
            .field("id", &self.id)
            .field("bytes", &len)
            .finish()
    }
}

/// Platform `pread` into `buf` at `offset` without moving the file cursor and
/// without `mmap` (`#2420` Trap B).
fn pread_exact(file: &File, mut offset: u64, mut buf: &mut [u8]) -> std::io::Result<()> {
    while !buf.is_empty() {
        #[cfg(unix)]
        let n = {
            use std::os::unix::fs::FileExt;
            match file.read_at(buf, offset) {
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                other => other?,
            }
        };
        #[cfg(windows)]
        let n = {
            use std::os::windows::fs::FileExt;
            file.seek_read(buf, offset)?
        };
        #[cfg(not(any(unix, windows)))]
        let n = return Err(std::io::ErrorKind::Unsupported.into());
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated cold cold string segment",
            ));
        }
        offset += n as u64;
        buf = &mut buf[n..];
    }
    Ok(())
}

/// Platform `pwrite` of all of `buf` at `offset`.
fn pwrite_all(file: &File, mut offset: u64, mut buf: &[u8]) -> std::io::Result<()> {
    while !buf.is_empty() {
        #[cfg(unix)]
        let n = {
            use std::os::unix::fs::FileExt;
            file.write_at(buf, offset)
        };
        #[cfg(windows)]
        let n = {
            use std::os::windows::fs::FileExt;
            file.seek_write(buf, offset)
        };
        #[cfg(not(any(unix, windows)))]
        let n: std::io::Result<usize> = Err(std::io::ErrorKind::Unsupported.into());
        match n {
            Ok(0) => return Err(std::io::ErrorKind::WriteZero.into()),
            Ok(n) => {
                offset += n as u64;
                buf = &buf[n..];
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Advise the Linux page cache to drop cold scan pages so unindexed scans do not
/// evict hot graph/model pages (`#2420` Acceptance Criterion 3).
#[inline]
fn advise_dontneed(file: &File, offset: u64, len: usize) {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        if len >= 4096 {
            let page_aligned = (offset & !4095) as libc::off_t;
            let span = (len as u64 + (offset & 4095)) as libc::off_t;
            unsafe {
                let _ = libc::posix_fadvise(
                    file.as_raw_fd(),
                    page_aligned,
                    span,
                    libc::POSIX_FADV_DONTNEED,
                );
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (file, offset, len);
    }
}

/// A disk-tiered string column (`Column::ColdString`, `#2420`).
#[derive(Debug)]
pub struct ColdStringColumn {
    dir: ColdDirectory,
    /// Rows whose string could not be written to the blob, kept whole. A row is
    /// here or in `dir`, never both. Empty unless a write has failed.
    unwritten: FxHashMap<usize, String>,
    blob: Arc<BlobFile>,
    cache: Arc<HotStringCache>,
}

impl Clone for ColdStringColumn {
    fn clone(&self) -> Self {
        // Clone snapshots the in-RAM directory and shares the immutable prefixes
        // of the underlying append-only blob file.
        Self {
            dir: self.dir.clone(),
            unwritten: self.unwritten.clone(),
            blob: Arc::clone(&self.blob),
            cache: Arc::clone(&self.cache),
        }
    }
}

impl ColdStringColumn {
    pub fn new(cache: Arc<HotStringCache>) -> std::io::Result<Self> {
        let (id, file) = cache.allocate_blob()?;
        let dir = match cache.header_mode() {
            ColdHeaderMode::Prefix16 => ColdDirectory::Prefix16(ColumnData::new()),
            ColdHeaderMode::Compact8 => ColdDirectory::Compact8(ColumnData::new()),
        };
        Ok(Self {
            dir,
            unwritten: FxHashMap::default(),
            blob: Arc::new(BlobFile { id, file, end: Mutex::new(0) }),
            cache,
        })
    }

    /// Resident RAM bytes of this column's offset/prefix directory (excludes disk bytes),
    /// plus any strings held in RAM because they could not be written.
    pub fn ram_index_bytes(&self) -> usize {
        let unwritten = self.unwritten.capacity()
            * (std::mem::size_of::<usize>() + std::mem::size_of::<String>() + 1)
            + self.unwritten.values().map(String::len).sum::<usize>();
        unwritten + match &self.dir {
            ColdDirectory::Prefix16(d) => d.heap_bytes(std::mem::size_of::<PrefixColdRef>(), |_| 0),
            ColdDirectory::Compact8(d) => {
                d.heap_bytes(std::mem::size_of::<CompactColdRef>(), |_| 0)
            }
        }
    }

    /// Bytes written to this column's blob file on disk.
    pub fn disk_bytes(&self) -> u64 {
        *self.blob.end.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Store `val` for row `idx`, on disk or, if the write fails, in RAM.
    pub fn set(&mut self, idx: usize, val: &str) {
        match self.write(idx, val) {
            Ok(()) => {
                if !self.unwritten.is_empty() {
                    self.unwritten.remove(&idx);
                }
            }
            Err(e) => {
                if self.unwritten.is_empty() {
                    tracing::error!("cold string tier: write failed, keeping strings in RAM: {e}");
                }
                match &mut self.dir {
                    ColdDirectory::Prefix16(d) => d.remove(idx),
                    ColdDirectory::Compact8(d) => d.remove(idx),
                }
                self.unwritten.insert(idx, val.to_string());
            }
        }
    }

    fn write(&mut self, idx: usize, val: &str) -> std::io::Result<()> {
        let bytes = val.as_bytes();
        match &mut self.dir {
            ColdDirectory::Prefix16(d) => {
                let mut prefix = [0u8; 4];
                let copy_n = bytes.len().min(4);
                prefix[..copy_n].copy_from_slice(&bytes[..copy_n]);
                if bytes.len() <= 4 {
                    // Inline inside the 16 B header — 0 disk I/O!
                    d.set(
                        idx,
                        PrefixColdRef {
                            offset: u64::MAX,
                            len: bytes.len() as u32,
                            prefix,
                        },
                    );
                    return Ok(());
                }
                let offset = Self::append_blob(&self.blob, bytes, None)?;
                d.set(
                    idx,
                    PrefixColdRef {
                        offset,
                        len: bytes.len() as u32,
                        prefix,
                    },
                );
            }
            ColdDirectory::Compact8(d) => {
                if bytes.is_empty() {
                    d.set(idx, CompactColdRef::new(0, 0));
                    return Ok(());
                }
                if bytes.len() < COMPACT_SPILL_LEN as usize {
                    let offset = Self::append_blob(&self.blob, bytes, None)?;
                    d.set(idx, CompactColdRef::new(offset, bytes.len() as u16));
                } else {
                    let len32 = (bytes.len() as u32).to_le_bytes();
                    let offset = Self::append_blob(&self.blob, bytes, Some(&len32))?;
                    d.set(idx, CompactColdRef::new(offset, COMPACT_SPILL_LEN));
                }
            }
        }
        Ok(())
    }

    /// Append `payload`, returning its offset. A failed write leaves `end` where
    /// it was, so the next string overwrites whatever part of this one landed.
    fn append_blob(
        blob: &BlobFile,
        payload: &[u8],
        len_prefix: Option<&[u8; 4]>,
    ) -> std::io::Result<u64> {
        let mut end = blob.end.lock().unwrap_or_else(|p| p.into_inner());
        let start = *end;
        let mut at = start;
        if let Some(lp) = len_prefix {
            pwrite_all(&blob.file, at, lp)?;
            at += lp.len() as u64;
        }
        pwrite_all(&blob.file, at, payload)?;
        *end = at + payload.len() as u64;
        Ok(start)
    }

    pub fn remove(&mut self, idx: usize) {
        self.unwritten.remove(&idx);
        match &mut self.dir {
            ColdDirectory::Prefix16(d) => d.remove(idx),
            ColdDirectory::Compact8(d) => d.remove(idx),
        }
    }

    pub fn has(&self, idx: usize) -> bool {
        let on_disk = match &self.dir {
            ColdDirectory::Prefix16(d) => d.has(idx),
            ColdDirectory::Compact8(d) => d.has(idx),
        };
        on_disk || self.unwritten.contains_key(&idx)
    }

    pub fn len(&self) -> usize {
        self.unwritten.len() + match &self.dir {
            ColdDirectory::Prefix16(d) => d.len(),
            ColdDirectory::Compact8(d) => d.len(),
        }
    }

    pub fn is_dense(&self) -> bool {
        match &self.dir {
            ColdDirectory::Prefix16(d) => matches!(d, ColumnData::Dense { .. }),
            ColdDirectory::Compact8(d) => matches!(d, ColumnData::Dense { .. }),
        }
    }

    /// Point read (`get`): serves `<= 4` B `Prefix16` strings inline, checks
    /// [`HotStringCache`], and issues `pread` on cache miss.
    pub fn get_owned(&self, idx: usize) -> Option<String> {
        self.read_owned(idx, true)
    }

    /// Background/sampling read (`compute_statistics`, index discovery): checks
    /// [`HotStringCache`] without promoting or inserting on miss, and drops OS
    /// page cache on large pages so background scans never evict hot working sets.
    pub fn get_owned_no_cache(&self, idx: usize) -> Option<String> {
        self.read_owned(idx, false)
    }

    fn read_owned(&self, idx: usize, populate_cache: bool) -> Option<String> {
        if let Some(s) = self.unwritten.get(&idx) {
            return Some(s.clone());
        }
        let (offset, len) = match &self.dir {
            ColdDirectory::Prefix16(d) => {
                let r = d.get(idx)?;
                let len = r.len as usize;
                if len <= 4 {
                    return Some(
                        std::str::from_utf8(&r.prefix[..len])
                            .unwrap_or_default()
                            .to_string(),
                    );
                }
                (r.offset, len)
            }
            ColdDirectory::Compact8(d) => {
                let r = d.get(idx)?;
                self.resolve_compact_span(*r)?
            }
        };
        if len == 0 {
            return Some(String::new());
        }
        let key = (self.blob.id, offset);
        if populate_cache {
            if let Some(cached) = self.cache.lookup(key) {
                return Some(cached.to_string());
            }
        } else if self.cache.budget_bytes() > 0 {
            let guard = self.cache.lru.lock().unwrap_or_else(|p| p.into_inner());
            if let Some((_, cached)) = guard.entries.get(&key) {
                return Some(cached.to_string());
            }
        }
        let mut buf = vec![0u8; len];
        self.read_at(offset, &mut buf)?;
        self.cache.note_disk_read();
        if !populate_cache {
            advise_dontneed(&self.blob.file, offset, len);
        }
        let s = String::from_utf8(buf).ok()?;
        if populate_cache {
            self.cache.insert(key, &s);
        }
        Some(s)
    }

    /// Fill `buf` from the blob, or log why not. A caller has no way to return the
    /// error, and a string that reads as absent must not do so quietly.
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Option<()> {
        pread_exact(&self.blob.file, offset, buf)
            .map_err(|e| {
                tracing::error!("cold string tier: read of {} B at {offset} failed: {e}", buf.len());
            })
            .ok()
    }

    /// Where a compact row's bytes are; `None` if its spilled length cannot be read.
    fn resolve_compact_span(&self, r: CompactColdRef) -> Option<(u64, usize)> {
        let l16 = r.len16();
        if l16 == 0 {
            return Some((0, 0));
        }
        if l16 != COMPACT_SPILL_LEN {
            return Some((r.offset(), l16 as usize));
        }
        let mut len_buf = [0u8; 4];
        self.read_at(r.offset(), &mut len_buf)?;
        self.cache.note_disk_read();
        Some((r.offset() + 4, u32::from_le_bytes(len_buf) as usize))
    }

    /// Prefix-accelerated and cache-bypassing predicate evaluation against a
    /// string literal (`n.prop <op> 'lit'` or `'lit' <op> n.prop`, `#2420`):
    /// - Under `Prefix16`, mismatches on `Eq`, `Ne`, `StartsWith` (when property
    ///   is on the left), and `<`/`<=`/`>`/`>=` prefix differences are decided
    ///   100% in RAM with zero disk reads and zero cache pollution!
    /// - When full payload inspection is required (`Contains`, `EndsWith`, or a
    ///   4-byte prefix tie), reads into a thread-local scratch buffer via `pread`
    ///   without inserting into [`HotStringCache`] and drops OS page cache on
    ///   large pages (`POSIX_FADV_DONTNEED`).
    pub fn compare_with_literal(
        &self,
        idx: usize,
        prop_on_left: bool,
        op: &crate::query::ast::BinaryOp,
        lit: &str,
    ) -> Option<bool> {
        use crate::query::ast::BinaryOp;
        let lit_bytes = lit.as_bytes();
        let in_ram = |s: &str| {
            if prop_on_left { eval_str_op(op, s, lit) } else { eval_str_op(op, lit, s) }
        };
        if let Some(s) = self.unwritten.get(&idx) {
            return in_ram(s);
        }

        let (offset, len) = match &self.dir {
            ColdDirectory::Prefix16(d) => {
                let r = d.get(idx)?;
                let len = r.len as usize;
                if len <= 4 {
                    let inline_s = std::str::from_utf8(&r.prefix[..len]).ok()?;
                    return in_ram(inline_s);
                }
                let cmp_n = lit_bytes.len().min(4);
                let prop_prefix = &r.prefix[..cmp_n];
                let lit_prefix = &lit_bytes[..cmp_n];
                match op {
                    BinaryOp::Eq => {
                        if len != lit_bytes.len() || prop_prefix != lit_prefix {
                            return Some(false);
                        }
                    }
                    BinaryOp::Ne => {
                        if len != lit_bytes.len() || prop_prefix != lit_prefix {
                            return Some(true);
                        }
                    }
                    BinaryOp::StartsWith if prop_on_left => {
                        if len < lit_bytes.len() || prop_prefix != lit_prefix {
                            return Some(false);
                        }
                        if lit_bytes.len() <= 4 {
                            return Some(true);
                        }
                    }
                    BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => {
                        if prop_prefix != lit_prefix {
                            let (a, b) = if prop_on_left {
                                (prop_prefix, lit_prefix)
                            } else {
                                (lit_prefix, prop_prefix)
                            };
                            return Some(match op {
                                BinaryOp::Lt => a < b,
                                BinaryOp::Le => a <= b,
                                BinaryOp::Gt => a > b,
                                BinaryOp::Ge => a >= b,
                                _ => unreachable!(),
                            });
                        }
                    }
                    _ => {}
                }
                (r.offset, len)
            }
            ColdDirectory::Compact8(d) => {
                let r = d.get(idx)?;
                let (off, len) = self.resolve_compact_span(*r)?;
                // An empty string has no bytes in the blob. Its offset is 0, which
                // is also where the first stored string is, so it must not reach
                // the cache lookup below.
                if len == 0 {
                    return in_ram("");
                }
                match op {
                    BinaryOp::Eq if len != lit_bytes.len() => return Some(false),
                    BinaryOp::Ne if len != lit_bytes.len() => return Some(true),
                    BinaryOp::StartsWith if prop_on_left && len < lit_bytes.len() => {
                        return Some(false)
                    }
                    BinaryOp::EndsWith if prop_on_left && len < lit_bytes.len() => {
                        return Some(false)
                    }
                    BinaryOp::Contains if prop_on_left && len < lit_bytes.len() => {
                        return Some(false)
                    }
                    _ => {}
                }
                (off, len)
            }
        };

        // Check if already warm in `HotStringCache` without inserting on miss!
        if self.cache.budget_bytes() > 0 {
            let guard = self.cache.lru.lock().unwrap_or_else(|p| p.into_inner());
            if let Some((_, cached)) = guard.entries.get(&(self.blob.id, offset)) {
                let s = Arc::clone(cached);
                drop(guard);
                self.cache.hits.fetch_add(1, Ordering::Relaxed);
                return in_ram(&s);
            }
        }

        // Bypass `HotStringCache` using a thread-local scratch buffer so an
        // unindexed scan never evicts hot working-set entries or grows RSS.
        thread_local! {
            static SCAN_SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
        }
        SCAN_SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            scratch.resize(len, 0);
            self.read_at(offset, &mut scratch)?;
            self.cache.note_disk_read();
            advise_dontneed(&self.blob.file, offset, len);
            let s = std::str::from_utf8(&scratch).ok()?;
            let res = in_ram(s);
            if scratch.capacity() > 256 * 1024 {
                *scratch = Vec::new();
            }
            res
        })
    }

    /// Visit every `(row_idx, String)` without polluting [`HotStringCache`].
    pub fn for_each_no_cache(&self, mut visit: impl FnMut(usize, String)) {
        for (idx, s) in &self.unwritten {
            visit(*idx, s.clone());
        }
        let mut pairs: Vec<(usize, u64, usize)> = Vec::with_capacity(self.len());
        match &self.dir {
            ColdDirectory::Prefix16(d) => {
                d.for_each(|idx, r| {
                    let len = r.len as usize;
                    if len <= 4 {
                        if let Ok(s) = std::str::from_utf8(&r.prefix[..len]) {
                            visit(idx, s.to_string());
                        }
                    } else {
                        pairs.push((idx, r.offset, len));
                    }
                });
            }
            ColdDirectory::Compact8(d) => {
                d.for_each(|idx, r| {
                    let Some((off, len)) = self.resolve_compact_span(*r) else { return };
                    if len == 0 {
                        visit(idx, String::new());
                    } else {
                        pairs.push((idx, off, len));
                    }
                });
            }
        }
        // Sort by physical blob offset so disk reads stream sequentially in 256 KiB windows.
        pairs.sort_unstable_by_key(|&(_, off, _)| off);
        const CHUNK: usize = 256 * 1024;
        let mut window_buf = Vec::new();
        let mut window_start = 0u64;
        let mut window_end = 0u64;
        let total_blob_len = self.disk_bytes();

        for (idx, off, len) in pairs {
            if off >= window_start && off + (len as u64) <= window_end {
                let rel = (off - window_start) as usize;
                if let Ok(s) = std::str::from_utf8(&window_buf[rel..rel + len]) {
                    visit(idx, s.to_string());
                }
                continue;
            }
            if window_end > window_start {
                advise_dontneed(
                    &self.blob.file,
                    window_start,
                    (window_end - window_start) as usize,
                );
            }
            let read_len = ((total_blob_len.saturating_sub(off)) as usize)
                .min(CHUNK.max(len));
            // Nothing is in the buffer until the read below succeeds.
            (window_start, window_end) = (0, 0);
            window_buf.resize(read_len, 0);
            if self.read_at(off, &mut window_buf).is_some() {
                self.cache.note_disk_read();
                window_start = off;
                window_end = off + (read_len as u64);
                if let Ok(s) = std::str::from_utf8(&window_buf[..len]) {
                    visit(idx, s.to_string());
                }
            }
        }
        if window_end > window_start {
            advise_dontneed(
                &self.blob.file,
                window_start,
                (window_end - window_start) as usize,
            );
        }
    }
}

fn eval_str_op(op: &crate::query::ast::BinaryOp, l: &str, r: &str) -> Option<bool> {
    use crate::query::ast::BinaryOp;
    Some(match op {
        BinaryOp::Eq => l == r,
        BinaryOp::Ne => l != r,
        BinaryOp::Lt => l < r,
        BinaryOp::Le => l <= r,
        BinaryOp::Gt => l > r,
        BinaryOp::Ge => l >= r,
        BinaryOp::StartsWith => l.starts_with(r),
        BinaryOp::EndsWith => l.ends_with(r),
        BinaryOp::Contains => l.contains(r),
        _ => return None,
    })
}

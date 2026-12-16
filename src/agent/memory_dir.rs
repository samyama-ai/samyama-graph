//! The `agent_memory/` data folder (#2244, Smriti spec §9).
//!
//! ```text
//! <data-path>/agent_memory/
//! ├── snapshots/      <tenant>-memory-<YYYYMMDD-HHMM>.sgsnap (+ .committed)
//! ├── archive/        <tenant>/<YYYY-MM>/episodes-<YYYYMMDD-HHMM>.sgsnap (+ .committed)
//! ├── consolidation/  <tenant>/<run_id>.json (+ .committed)
//! └── queue/          <tenant>/<sequence>.jsonl (+ .committed)
//! ```
//!
//! It holds only what is **not** live graph data: memory backups, raw
//! episodes moved out of RAM, consolidation run records and queued ingest
//! work. Live memory stays in `data/` with the rest of the graph, so losing
//! this folder never loses live memory.
//!
//! The rules, all enforced here so that no caller can skip one:
//!
//! - **Whole or absent.** Every file is written to `<name>.tmp`, fsynced,
//!   renamed to `<name>`, and then given an empty `<name>.committed` marker.
//!   A file without its marker is treated as absent and
//!   [`AgentMemoryDir::remove_uncommitted`] deletes it at start-up, as it
//!   does every `.tmp` and every marker whose file is gone.
//! - **Split by tenant.** `archive/`, `consolidation/` and `queue/` have one
//!   subfolder per tenant; `snapshots/` keeps the spec's flat
//!   `<tenant>-memory-<stamp>` names. [`AgentMemoryDir::remove_tenant`]
//!   deletes everything a tenant has in all four.
//! - **Created on first use.** Nothing here creates a folder until a file is
//!   written, so a server without agents has no empty `agent_memory/`.
//! - **`--ephemeral` writes nothing.** There is no data path then, so
//!   [`AgentMemoryDir::for_data_path`] returns `None` and there is no folder
//!   to write to.
//!
//! A tenant id becomes a path component, so only ids made of ASCII letters,
//! digits, `-`, `_` and `.` (not starting with `.`) are accepted; anything
//! else is refused rather than encoded.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::RwLock;

/// The folder's name under the data path.
pub const DIR_NAME: &str = "agent_memory";
/// The marker that makes a file count.
pub const COMMITTED_SUFFIX: &str = ".committed";
/// What a file is written as before it is renamed into place.
const TMP_SUFFIX: &str = ".tmp";
/// The longest tenant id that may name a folder.
const MAX_TENANT_LEN: usize = 128;

/// The four subfolders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Area {
    /// Scheduled and pre-consolidation memory backups.
    Snapshots,
    /// Archived raw episodes moved out of RAM.
    Archive,
    /// One record per consolidation run (#2132).
    Consolidation,
    /// Pending async ingest requests.
    Queue,
}

impl Area {
    pub const ALL: [Area; 4] = [
        Area::Snapshots,
        Area::Archive,
        Area::Consolidation,
        Area::Queue,
    ];

    pub fn dir_name(self) -> &'static str {
        match self {
            Area::Snapshots => "snapshots",
            Area::Archive => "archive",
            Area::Consolidation => "consolidation",
            Area::Queue => "queue",
        }
    }
}

/// Whether `tenant` may name a folder or a file prefix.
pub fn check_tenant(tenant: &str) -> Result<(), String> {
    let ok = !tenant.is_empty()
        && tenant.len() <= MAX_TENANT_LEN
        && !tenant.starts_with('.')
        && tenant
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if ok {
        Ok(())
    } else {
        Err(format!(
            "tenant `{tenant}` cannot name an agent_memory folder: use ASCII letters, \
             digits, `-`, `_` and `.`, not starting with `.`"
        ))
    }
}

/// What [`AgentMemoryDir::remove_uncommitted`] removed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Cleanup {
    /// Files without a `.committed` marker, `.tmp` files included.
    pub uncommitted: Vec<PathBuf>,
    /// Markers whose file was gone.
    pub orphan_markers: Vec<PathBuf>,
}

/// The `agent_memory/` folder of one data path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentMemoryDir {
    root: PathBuf,
}

impl AgentMemoryDir {
    /// The folder under `data_path`, or `None` without one (`--ephemeral`),
    /// in which case nothing is ever written. Creates nothing.
    pub fn for_data_path(data_path: Option<&Path>) -> Option<Self> {
        data_path.map(|p| Self {
            root: p.join(DIR_NAME),
        })
    }

    /// A folder at exactly `root`, for tests and tools.
    pub fn at(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Whether the folder has been created yet.
    pub fn exists(&self) -> bool {
        self.root.is_dir()
    }

    /// The folder holding `tenant`'s files in `area`. `snapshots/` is flat,
    /// with the tenant in each file name.
    pub fn tenant_dir(&self, area: Area, tenant: &str) -> Result<PathBuf, String> {
        check_tenant(tenant)?;
        let base = self.root.join(area.dir_name());
        Ok(match area {
            Area::Snapshots => base,
            _ => base.join(tenant),
        })
    }

    /// Write `bytes` to `path` (under this folder) whole: temp file, fsync,
    /// rename, `.committed` marker, directory fsync. Creates the parent
    /// folders, which is how the folder comes to exist on first use. A
    /// failure before the rename leaves `path` as it was.
    pub fn write_committed(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        if !path.starts_with(&self.root) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{} is outside {}", path.display(), self.root.display()),
            ));
        }
        let dir = path.parent().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "a file needs a parent folder")
        })?;
        fs::create_dir_all(dir)?;
        let tmp = with_suffix(path, TMP_SUFFIX);
        let written = (|| {
            let mut f = File::create(&tmp)?;
            f.write_all(bytes)?;
            f.sync_all()
        })();
        if let Err(e) = written {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
        fs::rename(&tmp, path)?;
        File::create(with_suffix(path, COMMITTED_SUFFIX))?.sync_all()?;
        // The rename and the marker are durable once the directory entry is.
        // Unix only: Windows cannot open a directory as a file (#1696).
        #[cfg(unix)]
        File::open(dir)?.sync_all()?;
        Ok(())
    }

    /// Delete a committed file: the marker first, so a crash in between
    /// leaves a file without a marker, which start-up removes.
    pub fn remove_committed(path: &Path) -> io::Result<()> {
        remove_if_present(&with_suffix(path, COMMITTED_SUFFIX))?;
        remove_if_present(path)
    }

    /// Remove every file without its marker, every `.tmp` and every marker
    /// whose file is gone. Run at start-up, before anything reads the
    /// folder. A folder that does not exist is left uncreated.
    pub fn remove_uncommitted(&self) -> io::Result<Cleanup> {
        let mut cleanup = Cleanup::default();
        if !self.exists() {
            return Ok(cleanup);
        }
        let mut files = Vec::new();
        walk(&self.root, &mut files)?;
        files.sort();
        for path in files {
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            if let Some(stem) = name.strip_suffix(COMMITTED_SUFFIX) {
                if !path.with_file_name(stem).is_file() {
                    remove_if_present(&path)?;
                    cleanup.orphan_markers.push(path);
                }
            } else if name.ends_with(TMP_SUFFIX) || !is_committed(&path) {
                remove_if_present(&path)?;
                cleanup.uncommitted.push(path);
            }
        }
        Ok(cleanup)
    }

    /// Delete everything `tenant` has in the folder: its subfolder of
    /// `archive/`, `consolidation/` and `queue/`, and its memory snapshots.
    /// Returns the number of files removed, markers not counted. An id that cannot name a folder
    /// has nothing here.
    pub fn remove_tenant(&self, tenant: &str) -> io::Result<usize> {
        if check_tenant(tenant).is_err() || !self.exists() {
            return Ok(0);
        }
        let mut removed = 0;
        for area in [Area::Archive, Area::Consolidation, Area::Queue] {
            let dir = self.root.join(area.dir_name()).join(tenant);
            if dir.is_dir() {
                let mut files = Vec::new();
                walk(&dir, &mut files)?;
                removed += files
                    .iter()
                    .filter(|f| !f.to_string_lossy().ends_with(COMMITTED_SUFFIX))
                    .count();
                fs::remove_dir_all(&dir)?;
            }
        }
        for path in self.memory_snapshots(tenant)? {
            Self::remove_committed(&path)?;
            removed += 1;
        }
        // Stray temp files and markers of its snapshots.
        let snapshots = self.root.join(Area::Snapshots.dir_name());
        if snapshots.is_dir() {
            for entry in fs::read_dir(&snapshots)? {
                let path = entry?.path();
                let name = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or_default();
                let base = name
                    .strip_suffix(TMP_SUFFIX)
                    .or_else(|| name.strip_suffix(COMMITTED_SUFFIX));
                if base.is_some_and(|b| snapshot_stamp(b, tenant).is_some()) {
                    remove_if_present(&path)?;
                }
            }
        }
        Ok(removed)
    }

    /// `tenant`'s committed memory snapshots, oldest first.
    pub fn memory_snapshots(&self, tenant: &str) -> io::Result<Vec<PathBuf>> {
        let dir = self.root.join(Area::Snapshots.dir_name());
        if check_tenant(tenant).is_err() || !dir.is_dir() {
            return Ok(Vec::new());
        }
        let mut found = Vec::new();
        for entry in fs::read_dir(&dir)? {
            let path = entry?.path();
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            if let Some(stamp) = snapshot_stamp(name, tenant) {
                if is_committed(&path) {
                    found.push((stamp.to_owned(), path));
                }
            }
        }
        found.sort();
        Ok(found.into_iter().map(|(_, p)| p).collect())
    }

    /// Resolve an `archive_file` property -- a path relative to this folder
    /// -- to a committed file under `archive/`. The property can be set by
    /// any Cypher write, so anything that is not
    /// `archive/<tenant>/<YYYY-MM>/<name>.sgsnap` is refused: it must not
    /// become a way to read another file.
    pub fn resolve_archive_file(&self, relative: &str) -> Result<PathBuf, String> {
        let rel = Path::new(relative);
        let parts: Vec<&str> = rel
            .components()
            .map(|c| match c {
                Component::Normal(s) => s.to_str().ok_or(()),
                _ => Err(()),
            })
            .collect::<Result<_, _>>()
            .map_err(|_| format!("archive_file `{relative}` is not a plain relative path"))?;
        let shaped = parts.len() == 4
            && parts[0] == Area::Archive.dir_name()
            && check_tenant(parts[1]).is_ok()
            && check_tenant(parts[2]).is_ok()
            && check_tenant(parts[3]).is_ok()
            && parts[3].ends_with(".sgsnap");
        if !shaped {
            return Err(format!(
                "archive_file `{relative}` is not archive/<tenant>/<YYYY-MM>/<file>.sgsnap"
            ));
        }
        let path = self.root.join(rel);
        if !is_committed(&path) {
            return Err(format!("archive file {relative} is missing or uncommitted"));
        }
        Ok(path)
    }
}

/// Whether `path` and its marker both exist.
pub fn is_committed(path: &Path) -> bool {
    path.is_file() && with_suffix(path, COMMITTED_SUFFIX).is_file()
}

/// The `<YYYYMMDD-HHMM>` of `<tenant>-memory-<YYYYMMDD-HHMM>.sgsnap`, when
/// `name` is exactly that for this tenant. Exact, so that deleting tenant
/// `a` never matches tenant `a-memory`'s files.
fn snapshot_stamp<'a>(name: &'a str, tenant: &str) -> Option<&'a str> {
    let stamp = name
        .strip_prefix(tenant)?
        .strip_prefix("-memory-")?
        .strip_suffix(".sgsnap")?;
    let b = stamp.as_bytes();
    let shaped = b.len() == 13
        && b[8] == b'-'
        && b.iter()
            .enumerate()
            .all(|(i, c)| i == 8 || c.is_ascii_digit());
    shaped.then_some(stamp)
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(suffix);
    PathBuf::from(s)
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

/// Every file under `dir`, recursively. Symlinks are not followed.
fn walk(dir: &Path, out: &mut Vec<PathBuf>) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            walk(&entry.path(), out)?;
        } else {
            out.push(entry.path());
        }
    }
    Ok(())
}

// ------------------------------------------------- the server's folder --

/// The server's `agent_memory/` folder, for the read paths that have no
/// other way to reach it (`agent.memory.inspect_trace` runs inside the query
/// engine, which is not given the data path). Set once at start-up; `None`
/// under `--ephemeral` and in a process that never sets it.
static SERVER_DIR: RwLock<Option<AgentMemoryDir>> = RwLock::new(None);

/// Set (or clear) the server's folder.
pub fn set_server_dir(dir: Option<AgentMemoryDir>) {
    *SERVER_DIR.write().unwrap_or_else(|e| e.into_inner()) = dir;
}

/// The server's folder, if it has one.
pub fn server_dir() -> Option<AgentMemoryDir> {
    SERVER_DIR.read().unwrap_or_else(|e| e.into_inner()).clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir() -> (tempfile::TempDir, AgentMemoryDir) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = AgentMemoryDir::for_data_path(Some(tmp.path())).unwrap();
        (tmp, dir)
    }

    #[test]
    fn ephemeral_has_no_folder() {
        assert!(AgentMemoryDir::for_data_path(None).is_none());
    }

    #[test]
    fn nothing_is_created_until_a_file_is_written() {
        let (_tmp, dir) = dir();
        assert!(dir.tenant_dir(Area::Archive, "acme").is_ok());
        assert!(dir.memory_snapshots("acme").unwrap().is_empty());
        assert_eq!(dir.remove_uncommitted().unwrap(), Cleanup::default());
        assert_eq!(dir.remove_tenant("acme").unwrap(), 0);
        assert!(!dir.exists(), "a read or a cleanup created the folder");

        let path = dir.tenant_dir(Area::Queue, "acme").unwrap().join("1.jsonl");
        dir.write_committed(&path, b"{}\n").unwrap();
        assert!(is_committed(&path));
        assert!(!with_suffix(&path, TMP_SUFFIX).exists());
    }

    #[test]
    fn startup_removes_what_was_never_committed() {
        let (_tmp, dir) = dir();
        let archive = dir
            .tenant_dir(Area::Archive, "acme")
            .unwrap()
            .join("2026-12");
        let kept = archive.join("episodes-20261201-0900.sgsnap");
        dir.write_committed(&kept, b"whole").unwrap();
        // A crash after the rename and before the marker.
        let unmarked = archive.join("episodes-20261201-0901.sgsnap");
        fs::write(&unmarked, b"whole but unmarked").unwrap();
        // A crash before the rename.
        let tmp = with_suffix(&archive.join("episodes-20261201-0902.sgsnap"), TMP_SUFFIX);
        fs::write(&tmp, b"half").unwrap();
        // A deletion that removed the file and not the marker.
        let orphan = with_suffix(&archive.join("gone.sgsnap"), COMMITTED_SUFFIX);
        fs::write(&orphan, b"").unwrap();

        let cleanup = dir.remove_uncommitted().unwrap();
        let mut uncommitted = cleanup.uncommitted.clone();
        uncommitted.sort();
        assert_eq!(uncommitted, vec![unmarked.clone(), tmp.clone()]);
        assert_eq!(cleanup.orphan_markers, vec![orphan.clone()]);
        assert!(is_committed(&kept));
        assert!(!unmarked.exists() && !tmp.exists() && !orphan.exists());
    }

    #[test]
    fn removing_a_tenant_leaves_the_others_alone() {
        let (_tmp, dir) = dir();
        for tenant in ["a", "a-memory", "b"] {
            for area in [Area::Archive, Area::Consolidation, Area::Queue] {
                let path = dir
                    .tenant_dir(area, tenant)
                    .unwrap()
                    .join("2026-12")
                    .join("x.json");
                dir.write_committed(&path, b"{}").unwrap();
            }
            let snap = dir
                .tenant_dir(Area::Snapshots, tenant)
                .unwrap()
                .join(format!("{tenant}-memory-20261201-0900.sgsnap"));
            dir.write_committed(&snap, b"s").unwrap();
        }

        assert_eq!(dir.remove_tenant("a").unwrap(), 4);
        assert!(dir.memory_snapshots("a").unwrap().is_empty());
        assert_eq!(dir.memory_snapshots("a-memory").unwrap().len(), 1);
        assert_eq!(dir.memory_snapshots("b").unwrap().len(), 1);
        assert!(!dir.root().join("archive/a").exists());
        assert!(dir.root().join("archive/a-memory").exists());
        assert!(dir.root().join("queue/b").exists());
    }

    #[test]
    fn tenants_that_cannot_name_a_folder_are_refused() {
        let (_tmp, dir) = dir();
        for bad in ["", "..", ".hidden", "a/b", "a\\b", "ä"] {
            assert!(dir.tenant_dir(Area::Archive, bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn an_archive_file_property_cannot_point_outside_archive() {
        let (_tmp, dir) = dir();
        let good = dir
            .root()
            .join("archive/acme/2026-12/episodes-20261201-0900.sgsnap");
        dir.write_committed(&good, b"x").unwrap();
        assert_eq!(
            dir.resolve_archive_file("archive/acme/2026-12/episodes-20261201-0900.sgsnap")
                .unwrap(),
            good
        );
        for bad in [
            "../../etc/passwd",
            "/etc/passwd",
            "archive/acme/../../data/CURRENT",
            "snapshots/acme-memory-20261201-0900.sgsnap",
            "archive/acme/2026-12/notes.txt",
            "archive/acme/2026-12/missing.sgsnap",
        ] {
            assert!(dir.resolve_archive_file(bad).is_err(), "{bad}");
        }
    }
}

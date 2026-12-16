//! How long agent memory lives (#2244, Smriti spec §9 and §13).
//!
//! The whole graph lives in RAM, and agent memory grows with every turn.
//! This module gives it a lifetime, using the `agent_memory/` folder of
//! [`crate::agent::memory_dir`]:
//!
//! - **Archive.** [`archive_episodes_in`] moves episodes' raw payload
//!   (`content`, `embedding` and every other property that is not part of
//!   the stub) to `agent_memory/archive/<tenant>/<YYYY-MM>/episodes-<YYYYMMDD-HHMM>.sgsnap`
//!   and leaves a stub in the graph: its id, scope keys, `tier: 'archived'`,
//!   timestamps, `archive_file`, and its edges, provenance included. The
//!   payload is read back only when something needs it -- the
//!   [`ArchiveReader`], which `agent.memory.inspect_trace` and recall's
//!   `provenance_episode` use.
//! - **Retention.** [`apply_retention_in`] deletes the tenant's episodes,
//!   hot or archived, idle longer than its [`MemoryLifetime::retention_days`]
//!   (90 by default), by the later of `created_at` and `last_used`. Two
//!   things keep an expired episode: being the **last** support of an active
//!   fact, and being the evidence of a recorded decision. Deleting it would
//!   leave the fact with no provenance or the trace with a hole. Consolidation
//!   (#2132) is what moves a fact's support onto consolidated memory; it
//!   marks an episode it has done that for with `consolidated_at`, and such
//!   an episode is no longer kept for its facts. That property is the seam:
//!   nothing writes it until #2132 lands. Archive files that no stub refers
//!   to any more are then deleted by [`prune_archive`].
//! - **Snapshots.** [`snapshot_memory`] writes a tenant's memory nodes and
//!   the edges between them to
//!   `agent_memory/snapshots/<tenant>-memory-<YYYYMMDD-HHMM>.sgsnap` and
//!   keeps the last [`MemoryLifetime::keep_snapshots`].
//!
//! Every tenant's memory shares one in-memory store, so whose memory a node
//! is comes from its `tenant` property, which `remember` and
//! `record_decision` stamp. A memory node written before that stamp existed
//! has none and is counted as `default`'s.
//!
//! Writes to the graph go through [`PersistedWriter`] (the async wrappers),
//! so a stub or a deletion is persisted under the tenant like any other
//! write. An archive file is written, committed, **before** the stubs that
//! point at it; a failure after the file leaves an unreferenced file, which
//! the next [`prune_archive`] removes, and never a stub without its payload.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;

use crate::agent::memory::{DECISION_LABEL, EVIDENCED_BY};
use crate::agent::memory_dir::{AgentMemoryDir, Area};
use crate::agent::smriti::{labels, STATUS_ACTIVE};
use crate::graph::{GraphStore, Label, Node, NodeId, PropertyMap, PropertyValue};
use crate::persistence::{PersistedWriter, TenantManager};

pub use crate::persistence::MemoryLifetime;

/// One day, in the milliseconds memory timestamps are kept in.
pub const DAY_MS: i64 = 86_400_000;
/// `tier` of an episode whose payload is in RAM.
pub const TIER_HOT: &str = "hot";
/// `tier` of an episode whose payload is in `agent_memory/archive/`.
pub const TIER_ARCHIVED: &str = "archived";
/// The tenant a memory node without a `tenant` property belongs to.
pub const UNSTAMPED_TENANT: &str = "default";

/// What an archived episode keeps in RAM. Everything else is payload.
pub const STUB_KEYS: &[&str] = &[
    "tenant",
    "session_id",
    "agent_id",
    "user_id",
    "namespace",
    "run_id",
    "tier",
    "created_at",
    "last_used",
    "observed_at",
    "archive_file",
    "archived_at",
    "consolidated_at",
];

/// In an archive file: the id of the stub a record belongs to.
const STUB_ID: &str = "stub_id";
/// In an archive file: the stub's `created_at`, so that a node id reused
/// after a deletion never picks up another episode's payload.
const STUB_CREATED_AT: &str = "stub_created_at";

/// Whose memory a node is.
pub fn node_tenant(store: &GraphStore, id: NodeId) -> String {
    match store.node_property(id, "tenant") {
        Some(PropertyValue::String(t)) => t,
        _ => UNSTAMPED_TENANT.to_owned(),
    }
}

fn has_label(store: &GraphStore, id: NodeId, label: &str) -> bool {
    store
        .get_node(id)
        .is_some_and(|n| n.has_label(&Label::new(label)))
}

fn int_property(store: &GraphStore, id: NodeId, key: &str) -> Option<i64> {
    match store.node_property(id, key) {
        Some(PropertyValue::Integer(v)) => Some(v),
        _ => None,
    }
}

fn string_property(store: &GraphStore, id: NodeId, key: &str) -> Option<String> {
    match store.node_property(id, key) {
        Some(PropertyValue::String(v)) => Some(v),
        _ => None,
    }
}

/// When an episode was last touched: the later of `created_at` and
/// `last_used`. `None` when it has neither, and then it never expires.
fn last_activity(store: &GraphStore, id: NodeId) -> Option<i64> {
    let created = int_property(store, id, "created_at");
    let used = int_property(store, id, "last_used");
    created.max(used)
}

/// `tenant`'s episodes, in id order.
fn tenant_episodes(store: &GraphStore, tenant: &str) -> Vec<NodeId> {
    let mut ids: Vec<NodeId> = store
        .nodes_with_label(&Label::new(labels::EPISODE))
        .map(|ids| ids.iter().collect())
        .unwrap_or_default();
    ids.retain(|&id| node_tenant(store, id) == tenant);
    ids.sort_unstable();
    ids
}

/// Whether the episode's payload is in the archive.
pub fn is_archived(store: &GraphStore, id: NodeId) -> bool {
    string_property(store, id, "tier").as_deref() == Some(TIER_ARCHIVED)
}

/// `YYYYMMDD-HHMM` and `YYYY-MM` for `millis`, in UTC.
fn stamps(millis: i64) -> (String, String) {
    let at = chrono::DateTime::from_timestamp_millis(millis).unwrap_or_default();
    (
        at.format("%Y%m%d-%H%M").to_string(),
        at.format("%Y-%m").to_string(),
    )
}

// --------------------------------------------------------------- archive --

/// What [`archive_episodes_in`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Archived {
    /// The file the payloads went to, relative to `agent_memory/`; `None`
    /// when nothing was archived.
    pub file: Option<String>,
    /// The episodes now stubs.
    pub episodes: Vec<NodeId>,
}

/// Move the payload of `ids` -- `tenant`'s hot episodes among them; others
/// are skipped -- to one new archive file, then turn each into a stub.
///
/// Runs inside a transaction (the body of [`PersistedWriter::write`], or a
/// test's store). The file is committed before the first stub is written; a
/// failure after that is rolled back by the transaction and leaves only an
/// unreferenced file, which [`prune_archive`] removes.
pub fn archive_episodes_in(
    store: &mut GraphStore,
    dir: &AgentMemoryDir,
    tenant: &str,
    ids: &[NodeId],
    now: i64,
) -> Result<Archived, String> {
    let tenant_dir = dir.tenant_dir(Area::Archive, tenant)?;
    let mut episodes: Vec<NodeId> = ids
        .iter()
        .copied()
        .filter(|&id| {
            has_label(store, id, labels::EPISODE)
                && node_tenant(store, id) == tenant
                && !is_archived(store, id)
        })
        .collect();
    episodes.sort_unstable();
    episodes.dedup();
    if episodes.is_empty() {
        return Ok(Archived::default());
    }

    // The payloads, as one small graph: one node per episode.
    let mut payloads: Vec<(NodeId, Vec<String>)> = Vec::with_capacity(episodes.len());
    let mut file_store = GraphStore::new();
    for &id in &episodes {
        let properties = store.node_properties_merged(id);
        let record = file_store.create_node(labels::EPISODE);
        let mut moved = Vec::new();
        let mut keys: Vec<&String> = properties.keys().collect();
        keys.sort();
        for key in keys {
            if STUB_KEYS.contains(&key.as_str()) {
                continue;
            }
            file_store
                .set_node_property(tenant, record, key.clone(), properties[key].clone())
                .map_err(|e| format!("could not archive episode {id} field `{key}`: {e}"))?;
            moved.push(key.clone());
        }
        let created_at = int_property(store, id, "created_at").unwrap_or(0);
        for (key, value) in [
            (STUB_ID, PropertyValue::Integer(id.as_u64() as i64)),
            (STUB_CREATED_AT, PropertyValue::Integer(created_at)),
        ] {
            file_store
                .set_node_property(tenant, record, key, value)
                .map_err(|e| format!("could not archive episode {id}: {e}"))?;
        }
        payloads.push((id, moved));
    }
    let mut bytes = Vec::new();
    // The archive is memory and nothing else, so it is written with memory
    // included: a default export would leave every record out (#2242).
    crate::snapshot::export_tenant_with_options(&file_store, &mut bytes, &MEMORY_INCLUDED)
        .map_err(|e| format!("could not encode the archive: {e}"))?;

    // A name not taken yet: two runs in one minute must not overwrite.
    let (stamp, month) = stamps(now);
    let month_dir = tenant_dir.join(&month);
    let mut name = format!("episodes-{stamp}.sgsnap");
    let mut n = 2;
    while month_dir.join(&name).exists()
        || month_dir
            .join(format!(
                "{name}{}",
                crate::agent::memory_dir::COMMITTED_SUFFIX
            ))
            .exists()
    {
        name = format!("episodes-{stamp}-{n}.sgsnap");
        n += 1;
    }
    let path = month_dir.join(&name);
    dir.write_committed(&path, &bytes)
        .map_err(|e| format!("could not write {}: {e}", path.display()))?;
    let relative = format!("{}/{tenant}/{month}/{name}", Area::Archive.dir_name());

    // Now the stubs.
    for (id, moved) in &payloads {
        for key in moved {
            store
                .set_node_property(tenant, *id, key.clone(), PropertyValue::Null)
                .map_err(|e| format!("could not stub episode {id}: {e}"))?;
        }
        for (key, value) in [
            ("tier", PropertyValue::String(TIER_ARCHIVED.into())),
            ("archive_file", PropertyValue::String(relative.clone())),
            ("archived_at", PropertyValue::Integer(now)),
        ] {
            store
                .set_node_property(tenant, *id, key, value)
                .map_err(|e| format!("could not stub episode {id}: {e}"))?;
        }
    }
    Ok(Archived {
        file: Some(relative),
        episodes,
    })
}

/// [`archive_episodes_in`] as one persisted transaction for `tenant`.
pub async fn archive_episodes(
    writer: &PersistedWriter,
    dir: &AgentMemoryDir,
    tenant: &str,
    ids: &[NodeId],
) -> Result<Archived, String> {
    let now = crate::agent::smriti::now_millis();
    writer
        .write(tenant, |store| {
            archive_episodes_in(store, dir, tenant, ids, now)
        })
        .await
        .map_err(|e| e.to_string())
}

/// One archive file's payloads, by `(stub id, stub created_at)`.
type Payloads = HashMap<(i64, i64), PropertyMap>;

/// Reads archived payloads back, each file at most once per reader.
pub struct ArchiveReader {
    dir: AgentMemoryDir,
    /// Per `archive_file`: `(stub id, stub created_at)` to payload, or why
    /// the file could not be read.
    files: HashMap<String, Result<Payloads, String>>,
}

impl ArchiveReader {
    pub fn new(dir: AgentMemoryDir) -> Self {
        Self {
            dir,
            files: HashMap::new(),
        }
    }

    /// A reader for the server's folder, if it has one.
    pub fn for_server() -> Option<Self> {
        crate::agent::memory_dir::server_dir().map(Self::new)
    }

    /// The archived payload of episode `id`: `Ok(None)` when it is not an
    /// archived episode, an error when its file cannot be read or does not
    /// hold it.
    pub fn payload(
        &mut self,
        store: &GraphStore,
        id: NodeId,
    ) -> Result<Option<PropertyMap>, String> {
        if !has_label(store, id, labels::EPISODE) || !is_archived(store, id) {
            return Ok(None);
        }
        let Some(file) = string_property(store, id, "archive_file") else {
            return Err(format!("archived episode {id} has no archive_file"));
        };
        let key = (
            id.as_u64() as i64,
            int_property(store, id, "created_at").unwrap_or(0),
        );
        let dir = &self.dir;
        let records = self
            .files
            .entry(file.clone())
            .or_insert_with(|| read_archive(dir, &file));
        match records {
            Ok(records) => records
                .get(&key)
                .cloned()
                .map(Some)
                .ok_or_else(|| format!("{file} holds no payload for episode {id}")),
            Err(e) => Err(e.clone()),
        }
    }

    /// The node as a reader should see it: an archived episode with its
    /// payload put back (on a copy; the stub in the store is unchanged), any
    /// other node as it is. A payload that cannot be read leaves the stub,
    /// with the reason logged.
    pub fn hydrate(&mut self, store: &GraphStore, id: NodeId) -> Option<Node> {
        let mut node = store.get_node(id)?.clone();
        node.properties = store.node_properties_merged(id);
        match self.payload(store, id) {
            Ok(Some(payload)) => node.properties.extend(payload),
            Ok(None) => {}
            Err(e) => tracing::warn!("agent memory: {e}"),
        }
        Some(node)
    }
}

fn read_archive(dir: &AgentMemoryDir, relative: &str) -> Result<Payloads, String> {
    let path = dir.resolve_archive_file(relative)?;
    let bytes = std::fs::read(&path).map_err(|e| format!("could not read {relative}: {e}"))?;
    let mut file_store = GraphStore::new();
    crate::snapshot::import_tenant(&mut file_store, std::io::Cursor::new(bytes))
        .map_err(|e| format!("could not decode {relative}: {e}"))?;
    let mut out = HashMap::new();
    let Some(records) = file_store.nodes_with_label(&Label::new(labels::EPISODE)) else {
        return Ok(out);
    };
    for record in records.iter() {
        let mut properties = file_store.node_properties_merged(record);
        let stub = properties.remove(STUB_ID);
        let created = properties.remove(STUB_CREATED_AT);
        if let (Some(PropertyValue::Integer(stub)), Some(PropertyValue::Integer(created))) =
            (stub, created)
        {
            out.insert((stub, created), properties);
        }
    }
    Ok(out)
}

// ------------------------------------------------------------- retention --

/// What a retention pass did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Retained {
    /// Hot episodes archived for age ([`MemoryLifetime::archive_after_days`]).
    pub archived: Archived,
    /// Expired episodes deleted, stubs included.
    pub deleted: Vec<NodeId>,
    /// Expired episodes kept because an active fact rests on them alone or a
    /// decision cites them.
    pub kept_for_provenance: Vec<NodeId>,
}

/// One retention pass over `tenant`'s episodes at `now`.
///
/// 1. With [`MemoryLifetime::archive_after_days`] and a folder, hot
///    episodes idle that long are archived.
/// 2. Episodes idle longer than [`MemoryLifetime::retention_days`] are
///    deleted, in id order, except one that is evidence of a decision, or
///    the last remaining support of an active fact and not yet consolidated
///    (`consolidated_at`, written by #2132).
///
/// Runs inside a transaction. Archive files are not deleted here -- a
/// rollback would bring back stubs pointing at them -- but by
/// [`prune_archive`] after the transaction commits.
pub fn apply_retention_in(
    store: &mut GraphStore,
    dir: Option<&AgentMemoryDir>,
    tenant: &str,
    lifetime: &MemoryLifetime,
    now: i64,
) -> Result<Retained, String> {
    let mut out = Retained::default();

    if let (Some(days), Some(dir)) = (lifetime.archive_after_days, dir) {
        let cutoff = now.saturating_sub(i64::from(days).saturating_mul(DAY_MS));
        let idle: Vec<NodeId> = tenant_episodes(store, tenant)
            .into_iter()
            .filter(|&id| !is_archived(store, id))
            .filter(|&id| last_activity(store, id).is_some_and(|at| at < cutoff))
            .collect();
        out.archived = archive_episodes_in(store, dir, tenant, &idle, now)?;
    }

    let cutoff = now.saturating_sub(i64::from(lifetime.retention_days).saturating_mul(DAY_MS));
    let expired: Vec<NodeId> = tenant_episodes(store, tenant)
        .into_iter()
        .filter(|&id| last_activity(store, id).is_some_and(|at| at < cutoff))
        .collect();
    if expired.is_empty() {
        return Ok(out);
    }

    // Per active fact, how many episodes still support it.
    let mut support: BTreeMap<NodeId, usize> = BTreeMap::new();
    let supported_facts = |store: &GraphStore, episode: NodeId| -> Vec<NodeId> {
        let mut facts: Vec<NodeId> = store
            .get_incoming_edge_sources_owned(episode)
            .into_iter()
            .filter(|(_, fact, _, t)| {
                t.as_str() == labels::SUPPORTED_BY
                    && has_label(store, *fact, labels::FACT)
                    && string_property(store, *fact, "status").as_deref() == Some(STATUS_ACTIVE)
            })
            .map(|(_, fact, _, _)| fact)
            .collect();
        facts.sort_unstable();
        facts.dedup();
        facts
    };
    for &episode in &expired {
        for fact in supported_facts(store, episode) {
            support.entry(fact).or_insert_with(|| {
                let mut episodes: Vec<NodeId> = store
                    .get_outgoing_edge_targets_owned(fact)
                    .into_iter()
                    .filter(|(_, _, target, t)| {
                        t.as_str() == labels::SUPPORTED_BY
                            && has_label(store, *target, labels::EPISODE)
                    })
                    .map(|(_, _, target, _)| target)
                    .collect();
                episodes.sort_unstable();
                episodes.dedup();
                episodes.len()
            });
        }
    }

    for episode in expired {
        let cited = store
            .get_incoming_edge_sources_owned(episode)
            .into_iter()
            .any(|(_, source, _, t)| {
                t.as_str() == EVIDENCED_BY && has_label(store, source, DECISION_LABEL)
            });
        let consolidated = store.node_property(episode, "consolidated_at").is_some();
        let facts = supported_facts(store, episode);
        let last_support = !consolidated && facts.iter().any(|f| support[f] <= 1);
        if cited || last_support {
            out.kept_for_provenance.push(episode);
            continue;
        }
        for fact in &facts {
            if let Some(n) = support.get_mut(fact) {
                *n = n.saturating_sub(1);
            }
        }
        store
            .delete_node(tenant, episode)
            .map_err(|e| format!("could not delete episode {episode}: {e}"))?;
        out.deleted.push(episode);
    }
    Ok(out)
}

/// Delete `tenant`'s archive files that no stub in `store` refers to.
///
/// Pass the store under a read lock: every archive file is written and
/// referenced under the write lock, so while it is held no file is between
/// being written and being referenced, and an unreferenced file is one whose
/// stubs are gone or whose transaction was rolled back. Empty month folders
/// are removed with their last file.
pub fn prune_archive(
    dir: &AgentMemoryDir,
    store: &GraphStore,
    tenant: &str,
) -> Result<Vec<String>, String> {
    let tenant_dir = dir.tenant_dir(Area::Archive, tenant)?;
    if !tenant_dir.is_dir() {
        return Ok(Vec::new());
    }
    let referenced: HashSet<String> = store
        .nodes_with_label(&Label::new(labels::EPISODE))
        .map(|ids| {
            ids.iter()
                .filter_map(|id| string_property(store, id, "archive_file"))
                .collect()
        })
        .unwrap_or_default();
    let io = |e: std::io::Error| format!("could not prune {}: {e}", tenant_dir.display());
    let mut removed = Vec::new();
    let mut months: Vec<PathBuf> = std::fs::read_dir(&tenant_dir)
        .map_err(io)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.is_dir())
        .collect();
    months.sort();
    for month_dir in months {
        let month = month_dir
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_owned();
        let mut names: Vec<String> = std::fs::read_dir(&month_dir)
            .map_err(io)?
            .filter_map(|e| e.ok()?.file_name().into_string().ok())
            .filter(|n| n.ends_with(".sgsnap"))
            .collect();
        names.sort();
        for name in names {
            let relative = format!("{}/{tenant}/{month}/{name}", Area::Archive.dir_name());
            if !referenced.contains(&relative) {
                AgentMemoryDir::remove_committed(&month_dir.join(&name)).map_err(io)?;
                removed.push(relative);
            }
        }
        // Only succeeds when empty, which is the point.
        let _ = std::fs::remove_dir(&month_dir);
    }
    let _ = std::fs::remove_dir(&tenant_dir);
    Ok(removed)
}

/// What [`run_retention`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RetentionReport {
    pub retained: Retained,
    /// Archive files deleted, relative to `agent_memory/`.
    pub pruned_files: Vec<String>,
}

/// A retention pass for `tenant`, persisted as one transaction, then the
/// archive files it left unreferenced deleted. Without a folder
/// (`--ephemeral`) nothing is archived or pruned, and expired episodes are
/// still deleted.
pub async fn run_retention(
    writer: &PersistedWriter,
    dir: Option<&AgentMemoryDir>,
    tenant: &str,
    lifetime: &MemoryLifetime,
    now: i64,
) -> Result<RetentionReport, String> {
    let retained = writer
        .write(tenant, |store| {
            apply_retention_in(store, dir, tenant, lifetime, now)
        })
        .await
        .map_err(|e| e.to_string())?;
    let pruned_files = match dir {
        Some(dir) => {
            let store = writer.store().read().await;
            prune_archive(dir, &store, tenant)?
        }
        None => Vec::new(),
    };
    Ok(RetentionReport {
        retained,
        pruned_files,
    })
}

// ------------------------------------------------------------- snapshots --

/// How a memory archive or backup is written: as a v2 snapshot with agent
/// memory included, since memory is all it holds (#2242).
const MEMORY_INCLUDED: crate::snapshot::WriteOptions = crate::snapshot::WriteOptions {
    compression_level: crate::snapshot::DEFAULT_SNAPSHOT_COMPRESSION,
    version: crate::snapshot::format::SNAPSHOT_VERSION,
    include_agent_memory: true,
};

/// Every label agent memory writes: the one memory label list (#2242).
pub fn memory_labels() -> impl Iterator<Item = &'static str> {
    crate::agent::memory_labels::MEMORY_LABELS.iter().copied()
}

/// Write `tenant`'s memory -- its memory nodes and the edges between them --
/// to `agent_memory/snapshots/<tenant>-memory-<YYYYMMDD-HHMM>.sgsnap`, then
/// delete all but the newest `keep` (at least one) of its memory snapshots.
///
/// A tenant with no memory gets no file, so a server without agents never
/// creates the folder. Edges from memory to domain nodes (a fact `ABOUT` a
/// domain node, a decision's evidence) are not in the snapshot: it is a
/// backup of memory, and the domain graph has its own.
pub fn snapshot_memory(
    store: &GraphStore,
    dir: &AgentMemoryDir,
    tenant: &str,
    now: i64,
    keep: usize,
) -> Result<Option<PathBuf>, String> {
    let snapshots = dir.tenant_dir(Area::Snapshots, tenant)?;
    let mut ids: Vec<NodeId> = memory_labels()
        .filter_map(|label| store.nodes_with_label(&Label::new(label)))
        .flat_map(|ids| ids.iter())
        .filter(|&id| node_tenant(store, id) == tenant)
        .collect();
    ids.sort_unstable();
    ids.dedup();
    if ids.is_empty() {
        return Ok(None);
    }

    let mut copy = GraphStore::new();
    let mut new_id: HashMap<NodeId, NodeId> = HashMap::with_capacity(ids.len());
    for &id in &ids {
        let Some(node) = store.get_node(id) else {
            continue;
        };
        let copied = copy.create_node_with_labels(node.labels.iter().cloned());
        for (key, value) in store.node_properties_merged(id) {
            copy.set_node_property(tenant, copied, key, value)
                .map_err(|e| format!("could not copy memory node {id}: {e}"))?;
        }
        new_id.insert(id, copied);
    }
    for &id in &ids {
        for (edge, source, target, edge_type) in store.get_outgoing_edge_targets_owned(id) {
            let (Some(&s), Some(&t)) = (new_id.get(&source), new_id.get(&target)) else {
                continue;
            };
            copy.create_edge_with_properties(s, t, edge_type, store.edge_properties_merged(edge))
                .map_err(|e| format!("could not copy memory edge {edge}: {e}"))?;
        }
    }
    let mut bytes = Vec::new();
    crate::snapshot::export_tenant_with_options(&copy, &mut bytes, &MEMORY_INCLUDED)
        .map_err(|e| format!("could not encode the memory snapshot: {e}"))?;
    let (stamp, _) = stamps(now);
    let path = snapshots.join(format!("{tenant}-memory-{stamp}.sgsnap"));
    dir.write_committed(&path, &bytes)
        .map_err(|e| format!("could not write {}: {e}", path.display()))?;

    let existing = dir
        .memory_snapshots(tenant)
        .map_err(|e| format!("could not list memory snapshots: {e}"))?;
    let surplus = existing.len().saturating_sub(keep.max(1));
    for old in &existing[..surplus] {
        AgentMemoryDir::remove_committed(old)
            .map_err(|e| format!("could not delete {}: {e}", old.display()))?;
    }
    Ok(Some(path))
}

// ------------------------------------------------------------- the pass --

/// One scheduled pass over every tenant: a memory snapshot, then retention,
/// each with the tenant's [`MemoryLifetime`]. A tenant's failure is reported
/// and does not stop the others.
pub async fn run_scheduled_pass(
    writer: &PersistedWriter,
    dir: &AgentMemoryDir,
    tenants: &TenantManager,
) -> Vec<(String, Result<RetentionReport, String>)> {
    let mut ids: Vec<String> = tenants.list_tenants().into_iter().map(|t| t.id).collect();
    ids.sort();
    let mut out = Vec::with_capacity(ids.len());
    for tenant in ids {
        let lifetime = tenants.memory_lifetime(&tenant);
        let now = crate::agent::smriti::now_millis();
        let snapshot = {
            let store = writer.store().read().await;
            snapshot_memory(&store, dir, &tenant, now, lifetime.keep_snapshots)
        };
        let result = match snapshot {
            Ok(_) => run_retention(writer, Some(dir), &tenant, &lifetime, now).await,
            Err(e) => Err(e),
        };
        out.push((tenant, result));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::memory::{record_decision_in, DecisionInput};
    use crate::agent::smriti::{remember_in, EpisodeInput, RelationInput, RememberInput};

    const T: &str = "acme";

    fn episode(store: &mut GraphStore, content: &str, at: i64) -> NodeId {
        let input = RememberInput {
            episode: EpisodeInput {
                session_id: "s1".into(),
                content: content.into(),
                ..EpisodeInput::default()
            },
            embedding: Some(vec![0.25, 0.5]),
            ..RememberInput::default()
        };
        remember_in(store, T, &input, at).unwrap().episode_id
    }

    fn folder() -> (tempfile::TempDir, AgentMemoryDir) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = AgentMemoryDir::for_data_path(Some(tmp.path())).unwrap();
        (tmp, dir)
    }

    #[test]
    fn an_archived_payload_round_trips_and_the_stub_stays_small() {
        let (_tmp, dir) = folder();
        let mut store = GraphStore::new();
        let id = episode(&mut store, "the user prefers window seats", 1_000);
        let before = store.node_properties_merged(id);

        let now = 1_765_000_000_000; // 2025-12-06
        let done = archive_episodes_in(&mut store, &dir, T, &[id], now).unwrap();
        let file = done.file.clone().unwrap();
        assert!(
            file.starts_with("archive/acme/2025-12/episodes-20251206-"),
            "{file}"
        );
        assert_eq!(done.episodes, vec![id]);

        let stub = store.node_properties_merged(id);
        assert!(
            stub.keys().all(|k| STUB_KEYS.contains(&k.as_str())),
            "{stub:?}"
        );
        assert!(!stub.contains_key("content") && !stub.contains_key("embedding"));
        assert_eq!(
            stub.get("tier"),
            Some(&PropertyValue::String(TIER_ARCHIVED.into()))
        );

        let mut reader = ArchiveReader::new(dir.clone());
        let node = reader.hydrate(&store, id).unwrap();
        for key in ["content", "embedding", "observed_at", "session_id"] {
            assert_eq!(node.properties.get(key), before.get(key), "{key}");
        }
        // Archiving again does nothing: it is no longer hot.
        let again = archive_episodes_in(&mut store, &dir, T, &[id], now).unwrap();
        assert_eq!(again, Archived::default());
    }

    #[test]
    fn two_archives_in_one_minute_do_not_overwrite_each_other() {
        let (_tmp, dir) = folder();
        let mut store = GraphStore::new();
        let a = episode(&mut store, "first", 1_000);
        let b = episode(&mut store, "second", 1_000);
        let now = 1_765_000_000_000;
        let fa = archive_episodes_in(&mut store, &dir, T, &[a], now)
            .unwrap()
            .file;
        let fb = archive_episodes_in(&mut store, &dir, T, &[b], now)
            .unwrap()
            .file;
        assert_ne!(fa, fb);
        let mut reader = ArchiveReader::new(dir);
        assert_eq!(
            reader.payload(&store, a).unwrap().unwrap().get("content"),
            Some(&PropertyValue::String("first".into()))
        );
        assert_eq!(
            reader.payload(&store, b).unwrap().unwrap().get("content"),
            Some(&PropertyValue::String("second".into()))
        );
    }

    #[test]
    fn only_the_named_tenants_episodes_are_archived() {
        let (_tmp, dir) = folder();
        let mut store = GraphStore::new();
        let other = remember_in(
            &mut store,
            "other",
            &RememberInput {
                episode: EpisodeInput {
                    session_id: "s".into(),
                    content: "not acme's".into(),
                    ..EpisodeInput::default()
                },
                ..RememberInput::default()
            },
            1_000,
        )
        .unwrap()
        .episode_id;
        let done = archive_episodes_in(&mut store, &dir, T, &[other], 2_000).unwrap();
        assert!(done.episodes.is_empty());
        assert!(
            !dir.exists(),
            "nothing to archive must not create the folder"
        );
    }

    #[test]
    fn retention_deletes_idle_episodes_and_keeps_provenance() {
        let mut store = GraphStore::new();
        let lifetime = MemoryLifetime::default();
        let old = 0;
        let now = old + 91 * DAY_MS;

        let idle = episode(&mut store, "idle", old);
        let recent = episode(&mut store, "recent", now - DAY_MS);
        // The only support of an active fact.
        let sole = remember_in(
            &mut store,
            T,
            &RememberInput {
                episode: EpisodeInput {
                    session_id: "s1".into(),
                    content: "alice lives in paris".into(),
                    ..EpisodeInput::default()
                },
                relations: vec![RelationInput {
                    subject: "alice".into(),
                    relation: "lives_in".into(),
                    object: "paris".into(),
                    ..RelationInput::default()
                }],
                ..RememberInput::default()
            },
            old,
        )
        .unwrap()
        .episode_id;
        // Cited by a decision.
        let cited = episode(&mut store, "cited", old);
        record_decision_in(
            &mut store,
            T,
            DecisionInput {
                session_id: "s1",
                trace_id: Some("t"),
                parent_step_id: None,
                action: "answer",
                rationale: "",
                evidence_node_ids: &[cited],
                outcome: "",
            },
        )
        .unwrap();

        let done = apply_retention_in(&mut store, None, T, &lifetime, now).unwrap();
        assert_eq!(done.deleted, vec![idle]);
        assert_eq!(done.kept_for_provenance, vec![sole, cited]);
        assert!(!store.has_node(idle));
        assert!(store.has_node(recent) && store.has_node(sole) && store.has_node(cited));

        // Once consolidation has taken over its facts, it goes.
        store
            .set_node_property(T, sole, "consolidated_at", PropertyValue::Integer(now))
            .unwrap();
        let done = apply_retention_in(&mut store, None, T, &lifetime, now).unwrap();
        assert_eq!(done.deleted, vec![sole]);
    }

    #[test]
    fn retention_is_per_tenant_and_configurable() {
        let mut store = GraphStore::new();
        let mine = episode(&mut store, "mine", 0);
        let theirs = remember_in(
            &mut store,
            "other",
            &RememberInput {
                episode: EpisodeInput {
                    session_id: "s".into(),
                    content: "theirs".into(),
                    ..EpisodeInput::default()
                },
                ..RememberInput::default()
            },
            0,
        )
        .unwrap()
        .episode_id;
        let short = MemoryLifetime {
            retention_days: 7,
            ..MemoryLifetime::default()
        };
        let now = 8 * DAY_MS;
        // Within the default 90 days, nothing goes.
        let done =
            apply_retention_in(&mut store, None, T, &MemoryLifetime::default(), now).unwrap();
        assert!(done.deleted.is_empty());
        let done = apply_retention_in(&mut store, None, T, &short, now).unwrap();
        assert_eq!(done.deleted, vec![mine]);
        assert!(
            store.has_node(theirs),
            "another tenant's episode was deleted"
        );
    }

    #[test]
    fn age_archiving_then_retention_then_pruning() {
        let (_tmp, dir) = folder();
        let mut store = GraphStore::new();
        let lifetime = MemoryLifetime {
            retention_days: 90,
            archive_after_days: Some(30),
            keep_snapshots: 3,
        };
        let id = episode(&mut store, "old turn", 0);
        let done = apply_retention_in(&mut store, Some(&dir), T, &lifetime, 31 * DAY_MS).unwrap();
        assert_eq!(done.archived.episodes, vec![id]);
        assert!(done.deleted.is_empty());
        let file = done.archived.file.unwrap();
        assert!(
            prune_archive(&dir, &store, T).unwrap().is_empty(),
            "a referenced file was pruned"
        );

        let done = apply_retention_in(&mut store, Some(&dir), T, &lifetime, 91 * DAY_MS).unwrap();
        assert_eq!(done.deleted, vec![id]);
        assert_eq!(prune_archive(&dir, &store, T).unwrap(), vec![file]);
        assert!(!dir.root().join("archive/acme").exists());
    }

    #[test]
    fn snapshots_keep_the_last_n_per_tenant() {
        let (_tmp, dir) = folder();
        let mut store = GraphStore::new();
        assert_eq!(snapshot_memory(&store, &dir, T, 0, 2).unwrap(), None);
        assert!(!dir.exists(), "a tenant without memory created the folder");

        episode(&mut store, "remember me", 0);
        let mut written = Vec::new();
        for minute in 0..4 {
            let path = snapshot_memory(&store, &dir, T, minute * 60_000, 2)
                .unwrap()
                .unwrap();
            written.push(path);
        }
        assert_eq!(dir.memory_snapshots(T).unwrap(), written[2..].to_vec());
        assert!(snapshot_memory(&store, &dir, "other", 0, 2)
            .unwrap()
            .is_none());

        let mut restored = GraphStore::new();
        let bytes = std::fs::read(&written[3]).unwrap();
        crate::snapshot::import_tenant(&mut restored, std::io::Cursor::new(bytes)).unwrap();
        assert_eq!(restored.node_count(), 1);
    }
}

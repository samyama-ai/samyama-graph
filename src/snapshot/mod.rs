//! Snapshot export and import for GraphStore.
//!
//! The `.sgsnap` format is gzip-compressed JSON-lines:
//! - Line 0: SnapshotHeader with metadata
//! - Line 1: SnapshotIndexCatalog (`"t":"i"`, #1506), then any
//!   SnapshotHierarchyIndex declarations (`"t":"h"`)
//! - Lines ..N: SnapshotNode records
//! - Lines N+1..M: SnapshotEdge records
//!
//! On import, old node IDs are remapped to new IDs via a HashMap.

pub mod align;
pub mod codec;
pub mod content_hash;
pub mod encryption;
pub mod eval_gen;
pub mod format;
pub mod icons;
pub mod keys;
pub mod bench_synth;
pub mod mapping;
pub mod moiety;
pub mod provenance_coverage;
pub mod content;
pub mod persist;
pub mod replace;
pub mod verify;
pub mod results;
#[cfg(feature = "arrow")]
pub mod v3;
// Without Parquet (the Edge build, #1623): v3 is recognised and refused by name.
#[cfg(not(feature = "arrow"))]
#[path = "v3_absent.rs"]
pub mod v3;
pub mod publish_gate;
pub mod unmerge;

use std::collections::{HashMap, HashSet};

use crate::graph::Label;
use std::io::{BufRead, BufReader, Read, Write};

use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;

use crate::graph::property::PropertyValue;
use crate::graph::store::GraphStore;
use crate::graph::types::NodeId;
use codec::{json_to_property, property_to_json};
use format::{
    ExportStats, ImportStats, PropertyConflict, UnusedDedupKey, SnapshotEdge, SnapshotHeader, SnapshotHierarchyIndex,
    SnapshotIndexCatalog, SnapshotNode, SNAPSHOT_VERSION,
};

/// Export all nodes and edges from the store into a gzip-compressed .sgsnap stream.
///
/// v2 format: merges ColumnStore properties into node records and exports stub
/// edges from adjacency lists (not just the Edge arena). This captures the full
/// graph state including bulk-loaded data from create_node_stub/create_edge_stub.
/// A dense set of edge ids, used to tell adjacency-only (stub) edges from full ones.
///
/// This is probed once per adjacency entry -- twice over the whole graph, since the header
/// pre-pass counts before the body writes. At 1.35B edges a `HashSet<u64>` is both ~20 GB
/// and a random-access cache miss on every probe, which is most of why export ran at
/// 0.77 MB/s and was CPU-bound rather than IO-bound (#314). Edge ids are dense, so one bit
/// each is enough: ~170 MB for the same 1.35B edges, contiguous and cache-friendly.
struct EdgeIdSet {
    bits: Vec<u64>,
}

impl EdgeIdSet {
    fn from_ids(ids: impl Iterator<Item = u64>) -> Self {
        let ids: Vec<u64> = ids.collect();
        let max = ids.iter().copied().max().unwrap_or(0);
        let mut set = Self {
            bits: vec![0u64; (max as usize / 64) + 1],
        };
        for id in ids {
            set.insert(id);
        }
        set
    }

    fn insert(&mut self, id: u64) {
        let word = id as usize / 64;
        if word < self.bits.len() {
            self.bits[word] |= 1u64 << (id % 64);
        }
    }

    fn contains(&self, id: u64) -> bool {
        let word = id as usize / 64;
        word < self.bits.len() && (self.bits[word] >> (id % 64)) & 1 == 1
    }
}

/// Default gzip level for snapshot export.
///
/// Was `Compression::default()` (6), which is the slowest part of an export and runs on one
/// core. On a representative snapshot payload level 3 is **2.25x faster for 3% more bytes**,
/// and level 1 is 3.6x faster for 24% more -- worth having, but 24% of a 22 GB federation
/// snapshot is another 5 GB to store and move, so 3 is the better default (#314).
pub const DEFAULT_SNAPSHOT_COMPRESSION: u32 = 3;

/// Export at the default compression level.
pub fn export_tenant(
    store: &GraphStore,
    writer: impl Write,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    export_tenant_with_compression(store, writer, DEFAULT_SNAPSHOT_COMPRESSION)
}

/// How an export, or [`write_file`], writes.
///
/// **Agent memory is left out unless asked for** (#2242). Memory -- the labels
/// in [`crate::agent::memory_labels::MEMORY_LABELS`] -- shares the tenant with
/// the domain data and can hold user conversations and agent decisions, which
/// is personal data in a file that is easy to hand on. A default export is the
/// knowledge graph alone: memory nodes are not written, and neither is any
/// relationship that touches one, so a data node linked to memory exports
/// cleanly without the link. What was left out is counted in the header's
/// `dropped` list ([`AGENT_MEMORY_NODES`], [`AGENT_MEMORY_EDGES`]). A full
/// backup sets `include_agent_memory`. Both format versions follow the rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteOptions {
    /// gzip level, 0-9. See [`DEFAULT_SNAPSHOT_COMPRESSION`]. A v3 file is
    /// not gzip and ignores it.
    pub compression_level: u32,
    /// The format version to write: 2 (gzip JSON lines, the default) or 3
    /// (Parquet, [`v3`]). Anything else is refused by the export.
    pub version: u32,
    /// Write agent memory as well: for a full backup that must lose nothing.
    pub include_agent_memory: bool,
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self {
            compression_level: DEFAULT_SNAPSHOT_COMPRESSION,
            version: SNAPSHOT_VERSION,
            include_agent_memory: false,
        }
    }
}

/// `dropped` row naming the agent-memory nodes an export left out (#2242).
pub const AGENT_MEMORY_NODES: &str = "agent_memory_nodes";
/// `dropped` row naming the relationships left out with them.
pub const AGENT_MEMORY_EDGES: &str = "agent_memory_edges";

/// The agent-memory nodes an export leaves out (#2242): empty when memory is
/// included or there is none. One rule for every writer -- v2, v3 -- so the
/// formats cannot disagree about what a default export holds.
pub(crate) struct MemoryFilter {
    ids: HashSet<NodeId>,
}

impl MemoryFilter {
    pub(crate) fn new(store: &GraphStore, include_agent_memory: bool) -> Self {
        let ids = if include_agent_memory {
            HashSet::new()
        } else {
            crate::agent::memory_labels::memory_node_ids(store)
        };
        Self { ids }
    }

    /// Is `id` a memory node this export leaves out?
    pub(crate) fn excludes(&self, id: NodeId) -> bool {
        !self.ids.is_empty() && self.ids.contains(&id)
    }

    /// Is a relationship from `src` to `tgt` left out with the memory?
    pub(crate) fn excludes_edge(&self, src: NodeId, tgt: NodeId) -> bool {
        self.excludes(src) || self.excludes(tgt)
    }

    /// The `dropped` rows for what was left out: none when nothing was.
    pub(crate) fn dropped(&self, edges_left_out: u64) -> Vec<crate::snapshot::format::Dropped> {
        let mut out = Vec::new();
        if !self.ids.is_empty() {
            out.push(crate::snapshot::format::Dropped {
                what: AGENT_MEMORY_NODES.to_string(),
                count: self.ids.len() as u64,
                detail: "Agent memory (decisions, episodes, facts, rules, agent questions and \
                         tools, extraction telemetry) is left out of an export unless it is \
                         asked for, because it can hold personal data. Export with \
                         include_agent_memory for a full backup."
                    .to_string(),
            });
        }
        if edges_left_out > 0 {
            out.push(crate::snapshot::format::Dropped {
                what: AGENT_MEMORY_EDGES.to_string(),
                count: edges_left_out,
                detail: "Relationships with agent memory at either end are left out with it; \
                         the data nodes they joined are exported without them."
                    .to_string(),
            });
        }
        out
    }
}

/// The format versions an export can write. Import reads these and v1.
pub const WRITABLE_VERSIONS: [u32; 2] = [SNAPSHOT_VERSION, v3::VERSION];

/// Export as `opts` says: v2 at `opts.compression_level`, or v3 (#1099).
///
/// v2 stays the default everywhere; v3 is written only when a caller asks for
/// it, so nothing that consumes `.sgsnap` files today sees a new format it did
/// not opt into.
pub fn export_tenant_with_options(
    store: &GraphStore,
    writer: impl Write,
    opts: &WriteOptions,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    export_tenant_with_options_and_catalog(store, writer, opts, None)
}

/// [`export_tenant_with_options`], embedding `catalog` into the snapshot header
/// when one is loaded for the graph (#2680).
pub fn export_tenant_with_options_and_catalog(
    store: &GraphStore,
    writer: impl Write,
    opts: &WriteOptions,
    catalog: Option<&verify::QueryCatalog>,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    if let Some(cat) = catalog {
        check_embedded_catalog_limits(cat)?;
    }
    match opts.version {
        SNAPSHOT_VERSION => export_v2_with_catalog(
            store,
            writer,
            opts.compression_level,
            opts.include_agent_memory,
            catalog,
        ),
        v3::VERSION => v3::export_with_catalog(store, writer, opts.include_agent_memory, catalog),
        other => Err(format!(
            "unsupported snapshot version {other} to write: expected {} or {}",
            SNAPSHOT_VERSION,
            v3::VERSION
        )
        .into()),
    }
}

/// Export as a v3 (Parquet) snapshot. See [`v3`].
pub fn export_tenant_v3(
    store: &GraphStore,
    writer: impl Write,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    v3::export_with(store, writer, false)
}

/// Write `store` to `path` as a `.sgsnap`, from any `GraphStore`, with no
/// server involved (#1907).
///
/// The one call a converter makes (`samyama convert`, #1905), so every one of
/// them gets the same file handling:
///
/// - **Parent directories are created.**
/// - **The file appears whole or not at all.** The export goes to
///   `<path>.tmp`, is flushed and synced, and is renamed over `path` only
///   after it completed. A crash, a full disk or an export error leaves the
///   previous `path` (or none) and never a truncated `.sgsnap` that a later
///   import would read as short. On failure the temporary file is removed.
/// - **The loss report comes back.** The returned [`ExportStats`] is the
///   export's own, `dropped` included.
pub fn write_file(
    store: &GraphStore,
    path: impl AsRef<std::path::Path>,
    opts: &WriteOptions,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    write_file_if(store, path, opts, |_| true).map(|(stats, _)| stats)
}

/// [`write_file`], with `keep` deciding from the finished export's
/// [`ExportStats`] whether it replaces `path`.
///
/// `keep` runs after the temporary file is complete and before the rename. If
/// it returns `false` the temporary file is removed and `path` is left as it
/// was, existing or absent; the stats come back with `false`. This is how a
/// caller refuses a lossy export (`samyama convert --require-lossless`)
/// without having already overwritten the destination, which may be the
/// conversion's own input.
pub fn write_file_if(
    store: &GraphStore,
    path: impl AsRef<std::path::Path>,
    opts: &WriteOptions,
    keep: impl FnOnce(&ExportStats) -> bool,
) -> Result<(ExportStats, bool), Box<dyn std::error::Error>> {
    let path = path.as_ref();
    let dir = path.parent().filter(|d| !d.as_os_str().is_empty());
    if let Some(dir) = dir {
        std::fs::create_dir_all(dir)?;
    }
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = std::path::PathBuf::from(tmp);

    let written = (|| -> Result<ExportStats, Box<dyn std::error::Error>> {
        let mut out = std::io::BufWriter::new(std::fs::File::create(&tmp)?);
        let stats = export_tenant_with_options(store, &mut out, opts)?;
        let file = out.into_inner().map_err(|e| e.into_error())?;
        failpoint!(crate::failpoints::SNAPSHOT_FILE_SYNC, |arg: Option<String>| {
            Err(Box::new(crate::failpoints::io_error(arg.as_deref())) as Box<dyn std::error::Error>)
        });
        file.sync_all()?;
        Ok(stats)
    })();
    let stats = match written {
        Ok(stats) => stats,
        Err(e) => {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
    };
    if !keep(&stats) {
        let _ = std::fs::remove_file(&tmp);
        return Ok((stats, false));
    }
    std::fs::rename(&tmp, path)?;
    // The rename is durable only once the directory entry is. Unix lets a
    // directory be opened and synced; elsewhere this is best left to the OS.
    #[cfg(unix)]
    if let Ok(d) = std::fs::File::open(dir.unwrap_or_else(|| std::path::Path::new("."))) {
        let _ = d.sync_all();
    }
    Ok((stats, true))
}

/// Export at an explicit gzip level (0-9).
///
/// Lower is faster and larger. Use 1 when the snapshot is a local capture whose size does
/// not matter; the default trades almost no size for most of the speed.
/// Records serialized per batch by `write_in_parallel`: enough to keep every
/// core busy, few enough that a batch of serialized lines stays a few MB.
const EXPORT_BATCH_RECORDS: usize = 32 * 1024;

/// Serialize `items` on every core and write the lines to `out` in order.
///
/// Export spent most of its time single-threaded on work that does not need
/// ordering: building each record's property map and turning it into JSON --
/// per-record allocation and `serde_json`, measured at 3-4 µs a record (#314).
/// Batches of records are serialized in parallel, each into its own buffer,
/// and the buffers are written in batch order on this thread while the next
/// batch is being serialized, so compression -- which must stay one stream,
/// because a multi-member gzip would be read as truncated by every
/// `GzDecoder` already deployed -- overlaps the serialization of what comes
/// after. The file is byte-for-byte what the sequential loop wrote: same
/// lines, same order, one gzip member.
fn write_in_parallel<T: Sync, W: Write>(
    out: &mut W,
    items: &[T],
    serialize: impl Fn(&T, &mut Vec<u8>) -> serde_json::Result<()> + Sync,
) -> Result<(), Box<dyn std::error::Error>> {
    use rayon::prelude::*;
    let serialize_batch = |batch: &[T]| -> serde_json::Result<Vec<u8>> {
        // Sub-chunks so each core writes one buffer, then concatenate in order.
        let parts: Vec<Vec<u8>> = batch
            .par_chunks(512)
            .map(|chunk| {
                let mut buf = Vec::with_capacity(chunk.len() * 128);
                for item in chunk {
                    serialize(item, &mut buf)?;
                }
                Ok(buf)
            })
            .collect::<serde_json::Result<_>>()?;
        Ok(parts.concat())
    };
    let mut batches = items.chunks(EXPORT_BATCH_RECORDS);
    let Some(first) = batches.next() else { return Ok(()) };
    let mut ready = serialize_batch(first)?;
    for batch in batches {
        // Serialize the next batch on the pool while this thread compresses
        // the one already serialized. A scoped thread rather than
        // `rayon::join`, because the writer need not be `Send` and only the
        // serializing side has to move.
        let (written, next) = std::thread::scope(|scope| {
            let next = scope.spawn(|| serialize_batch(batch));
            let written = out.write_all(&ready);
            (written, next.join())
        });
        written?;
        ready = next.map_err(|_| "a serializing thread panicked")??;
    }
    out.write_all(&ready)?;
    Ok(())
}

/// Bytes buffered in front of the export's gzip encoder; see the comment where
/// it is used (#314).
const EXPORT_BUFFER_BYTES: usize = 1 << 20;

pub fn export_tenant_with_compression(
    store: &GraphStore,
    writer: impl Write,
    compression_level: u32,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    export_v2(store, writer, compression_level, false)
}

/// The v2 export every v2 entry point calls, agent memory left out unless
/// `include_agent_memory` (#2242).
fn export_v2(
    store: &GraphStore,
    writer: impl Write,
    compression_level: u32,
    include_agent_memory: bool,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    export_v2_with_catalog(store, writer, compression_level, include_agent_memory, None)
}

fn export_v2_with_catalog(
    store: &GraphStore,
    writer: impl Write,
    compression_level: u32,
    include_agent_memory: bool,
    catalog: Option<&verify::QueryCatalog>,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    // `snapshot__io` (#2219): every v2 export passes here, encrypted ones too.
    let started = std::time::Instant::now();
    let mut counted = Counted { inner: writer, bytes: 0 };
    let memory = MemoryFilter::new(store, include_agent_memory);
    let out =
        export_tenant_counted(store, &mut counted, compression_level, &memory, catalog);
    crate::usdt::snapshot_io(crate::usdt::SnapshotOp::Export, counted.bytes, started);
    out
}

/// A reader or writer that counts the bytes through it, for `snapshot__io`.
struct Counted<T> {
    inner: T,
    bytes: u64,
}

impl<W: Write> Write for Counted<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.bytes += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl<R: Read> Read for Counted<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.bytes += n as u64;
        Ok(n)
    }
}

fn export_tenant_counted(
    store: &GraphStore,
    writer: impl Write,
    compression_level: u32,
    memory: &MemoryFilter,
    catalog: Option<&verify::QueryCatalog>,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    // Agent memory, unless asked for (#2242): these nodes are not written, and
    // neither is any relationship with one of them at either end.
    let all_nodes = store.all_nodes();
    let nodes: Vec<&crate::graph::Node> =
        all_nodes.iter().copied().filter(|n| !memory.excludes(n.id)).collect();
    let all_full_edges = store.all_edges(); // Full Edge objects (may be empty for stub-loaded)
    // Every full edge id, kept or not, so a memory edge is never mistaken for
    // an adjacency-only one below.
    let full_edge_ids = EdgeIdSet::from_ids(all_full_edges.iter().map(|e| e.id.as_u64()));
    let (full_edges, memory_full_edges): (Vec<_>, Vec<_>) = all_full_edges
        .into_iter()
        .partition(|e| !memory.excludes_edge(e.source, e.target));
    let mut memory_edge_count = memory_full_edges.len() as u64;

    // Collect unique labels
    let mut label_set: HashSet<String> = HashSet::new();
    for node in &nodes {
        for label in &node.labels {
            label_set.insert(label.as_str().to_string());
        }
    }

    // Count edges from adjacency lists (includes both full and stub edges)
    let mut edge_type_set: HashSet<String> = HashSet::new();
    let mut adjacency_edge_count: u64 = 0;

    // Count adjacency-only (stub) edges, over every node: one out of or into
    // a memory node is left out and counted as such (#2242).
    for node in &all_nodes {
        let idx = node.id.as_u64() as usize;
        // Frozen outgoing neighbors, then the write buffer.
        let frozen = store.frozen_outgoing_neighbors(idx);
        let buf = store.get_outgoing_neighbor_slice(node.id);
        for &(tgt, eid) in frozen.iter().chain(buf.iter()) {
            if full_edge_ids.contains(eid.as_u64()) {
                continue;
            }
            // A frozen entry whose type misses is a relationship deleted
            // after compaction, kept only behind its tombstone. It is not
            // in the graph, so it is not counted or written (#1096).
            let Some(et) = store.get_edge_type(eid) else { continue };
            if memory.excludes_edge(node.id, tgt) {
                memory_edge_count += 1;
                continue;
            }
            adjacency_edge_count += 1;
            edge_type_set.insert(et.as_str().to_string());
        }
    }

    // Add full edge types
    for edge in &full_edges {
        edge_type_set.insert(edge.edge_type.as_str().to_string());
    }

    let mut labels: Vec<String> = label_set.into_iter().collect();
    labels.sort();
    let mut edge_types: Vec<String> = edge_type_set.into_iter().collect();
    edge_types.sort();

    let node_count = nodes.len() as u64;
    let total_edge_count = full_edges.len() as u64 + adjacency_edge_count;


    // Create gzip encoder, behind a buffer.
    //
    // Every record is two `write_all` calls -- the line, then the newline --
    // and flate2's writer zero-fills its whole output buffer on each call,
    // however few bytes it is handed. At ~100 bytes a record that was most of
    // the export: on 300K nodes / 2.4M edges, uncompressed, 13.6 s of which a
    // third was `bzero` under `GzEncoder::write_all` (#314). One buffered write
    // per megabyte does the same compression and none of the zeroing. The
    // bytes reaching the encoder are identical, so the file is too.
    let mut gz = std::io::BufWriter::with_capacity(
        EXPORT_BUFFER_BYTES,
        GzEncoder::new(CountingWriter::new(writer), Compression::new(compression_level.min(9))),
    );

    let (mut dropped, sources) = export_losses(store, total_edge_count);
    dropped.extend(memory.dropped(memory_edge_count));

    // Write header (v2)
    let header = SnapshotHeader {
        format: "sgsnap".to_string(),
        version: SNAPSHOT_VERSION,
        tenant: "default".to_string(),
        node_count,
        edge_count: total_edge_count,
        labels: labels.clone(),
        edge_types: edge_types.clone(),
        created_at: chrono::Utc::now().to_rfc3339(),
        samyama_version: crate::VERSION.to_string(),
        dropped: dropped.clone(),
        queries: None,
        read_only: false,
        results: None,
        sources,
        structures: store.structure_registry.list(),
        icons: store.icon_style().cloned(),
        catalog: catalog.cloned(),
    };
    let header_json = serde_json::to_string(&header)?;
    gz.write_all(header_json.as_bytes())?;
    gz.write_all(b"\n")?;

    // Write the index catalog (#1506): what `SHOW INDEXES` lists, as the same
    // declarations the RocksDB catalog persists (#1477). Always written, empty
    // or not -- its presence is what tells import "these and no others", so a
    // store with no vector index does not get one invented by rediscovery.
    let catalog = SnapshotIndexCatalog {
        t: "i".to_string(),
        // Hierarchies travel in their own `"t":"h"` lines below, which every
        // importer reads; a `Hierarchy` record here would be a variant an older
        // importer cannot decode, failing the whole line (#2254).
        definitions: store
            .index_catalog()
            .definitions
            .into_iter()
            .filter(|d| !matches!(d, crate::index::catalog::IndexDefinition::Hierarchy { .. }))
            .collect(),
    };
    let json = serde_json::to_string(&catalog)?;
    gz.write_all(json.as_bytes())?;
    gz.write_all(b"\n")?;

    // Write hierarchy index declarations (ADR-035). Declarations only — the structures
    // rebuild on import. Declined hierarchies are exported too: the probe is a property of
    // the data, so a hierarchy that declines here may be in regime after the import that
    // reshapes it, and dropping the declaration would silently lose the user's intent.
    for record in hierarchy_records(store) {
        let json = serde_json::to_string(&record)?;
        gz.write_all(json.as_bytes())?;
        gz.write_all(b"\n")?;
    }

    // Nodes, then full edges, then adjacency-only edges, each serialized in
    // parallel batches and written in order (#314). See `write_in_parallel`.
    write_in_parallel(&mut gz, &nodes, |node, out| {
        // Every property wherever it is held, the column winning a clash as on
        // every read (#2000). This let the row win, so a value a store write had
        // replaced in the column was exported in place of the current one.
        let props: HashMap<String, serde_json::Value> = store
            .node_properties_full(node.id)
            .iter()
            .map(|(key, value)| (key.clone(), property_to_json(value)))
            .collect();

        let snap_node = SnapshotNode {
            t: "n".to_string(),
            id: node.id.as_u64(),
            labels: node.labels.iter().map(|l| l.as_str().to_string()).collect(),
            props,
            created_at: node.created_at,
            updated_at: node.updated_at,
        };
        serde_json::to_writer(&mut *out, &snap_node)?;
        out.push(b'\n');
        Ok(())
    })?;

    // Write full edges (from Edge arena — have properties)
    write_in_parallel(&mut gz, &full_edges, |edge, out| {
        let mut props = HashMap::new();
        for (key, value) in &edge.properties {
            props.insert(key.clone(), property_to_json(value));
        }

        let snap_edge = SnapshotEdge {
            t: "e".to_string(),
            id: edge.id.as_u64(),
            src: edge.source.as_u64(),
            tgt: edge.target.as_u64(),
            edge_type: edge.edge_type.as_str().to_string(),
            props,
        };
        serde_json::to_writer(&mut *out, &snap_edge)?;
        out.push(b'\n');
        Ok(())
    })?;

    // Write stub edges (from adjacency lists — no properties, just topology + type)
    write_in_parallel(&mut gz, &nodes, |node, out| {
        let src_id = node.id.as_u64();
        let idx = src_id as usize;
        let one = |tgt_nid: NodeId, eid: crate::graph::EdgeId, out: &mut Vec<u8>| -> serde_json::Result<()> {
            // Written as full edges, or into agent memory that is not written.
            if full_edge_ids.contains(eid.as_u64()) || memory.excludes(tgt_nid) {
                return Ok(());
            }
            // Same rule as the count above: no type means deleted. Writing it
            // with `edge_type: ""` brought it back on import, live (#1096).
            let Some(et) = store.get_edge_type(eid).map(|e| e.as_str().to_string()) else {
                return Ok(());
            };
            let snap_edge = SnapshotEdge {
                t: "e".to_string(),
                id: eid.as_u64(),
                src: src_id,
                tgt: tgt_nid.as_u64(),
                edge_type: et,
                props: HashMap::new(),
            };
            serde_json::to_writer(&mut *out, &snap_edge)?;
            out.push(b'\n');
            Ok(())
        };
        // Frozen outgoing, then the write buffer.
        for &(tgt_nid, eid) in &store.frozen_outgoing_neighbors(idx) {
            one(tgt_nid, eid, out)?;
        }
        for &(tgt_nid, eid) in store.get_outgoing_neighbor_slice(node.id) {
            one(tgt_nid, eid, out)?;
        }
        Ok(())
    })?;

    let mut finished = gz.into_inner().map_err(|e| e.into_error())?.finish()?;
    // Flushed here, not on drop: a buffered writer's drop discards the error of
    // its last write, and an export that lost its tail must not report success.
    finished.flush()?;

    Ok(ExportStats {
        node_count,
        edge_count: total_edge_count,
        labels,
        edge_types,
        bytes_written: finished.count,
        dropped,
    })
}

/// Counts the bytes that pass through it to `inner`: the size of the file an
/// export produced. `ExportStats::bytes_written` was a literal 0 from the first
/// version of the export, so every caller was told an export wrote nothing
/// (found by #2092's Python round-trip test).
struct CountingWriter<W> {
    inner: W,
    count: u64,
}

impl<W> CountingWriter<W> {
    fn new(inner: W) -> Self {
        Self { inner, count: 0 }
    }
}

impl<W: Write> Write for CountingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        // The export's destination failing a write: a full disk, a dead
        // volume (#2208).
        failpoint!(crate::failpoints::SNAPSHOT_EXPORT_WRITE, |arg: Option<String>| {
            Err(crate::failpoints::io_error(arg.as_deref()))
        });
        let n = self.inner.write(buf)?;
        self.count += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// What this export will not carry, for this graph (INT-06).
///
/// Only things that are actually there: a graph with no edges produces no
/// edge-timestamp row. A standing list of everything the format *could* drop
/// is a disclaimer, and nobody reads those; a list of what happened to this
/// graph is a finding.
///
/// Each row says what it means for the restored graph rather than naming an
/// internal structure, because the reader of this is deciding whether the
/// restore is good enough.
/// The loss report and the sources a header carries, shared by v2 and v3 so
/// the two say the same thing about the same graph.
fn export_losses(
    store: &GraphStore,
    edge_count: u64,
) -> (Vec<crate::snapshot::format::Dropped>, Vec<crate::snapshot::format::SnapshotSource>) {
    let mut dropped = losses(edge_count);
    // The store's sources go forward with its data (#1911). When the graph
    // changed after they were recorded, they describe where it started, not
    // what it is now: said in the loss report rather than claimed silently.
    let sources = store.snapshot_sources().to_vec();
    if !sources.is_empty() && !store.snapshot_sources_are_current() {
        dropped.push(crate::snapshot::format::Dropped {
            what: "sources_may_be_stale".to_string(),
            count: sources.len() as u64,
            detail: "The graph changed after it was converted from the sources in this \
                     header, so they say where the data started, not that it still \
                     matches them."
                .to_string(),
        });
    }
    (dropped, sources)
}

/// Hierarchy-index declarations as snapshot records (ADR-035), for v2 lines
/// and the v3 manifest alike.
// From the declarations, not `list()`: `HierarchyInfo` has neither the
// direction nor the measure's label, which were exported as `false` and
// `None` whatever the index was declared with (#2254).
fn hierarchy_records(store: &GraphStore) -> Vec<SnapshotHierarchyIndex> {
    store
        .hierarchy_index
        .specs()
        .into_iter()
        .map(|spec| {
            let (measure_label, measure_property) = match &spec.measure {
                Some(m) => (m.label.as_ref().map(|l| l.as_str().to_string()), Some(m.property.clone())),
                None => (None, None),
            };
            SnapshotHierarchyIndex {
                t: "h".to_string(),
                name: spec.name.clone(),
                edge_types: spec.edge_types.iter().map(|t| t.as_str().to_string()).collect(),
                reverse: spec.reverse,
                measure_label,
                measure_property,
                ops: spec.ops.iter().map(|o| o.name().to_string()).collect(),
            }
        })
        .collect()
}

fn losses(edge_count: u64) -> Vec<crate::snapshot::format::Dropped> {
    use crate::snapshot::format::Dropped;
    let mut out = Vec::new();

    // Index, constraint, full-text and vector declarations used to be reported
    // here. They travel in the file's index catalog now (#1506) and are
    // re-declared on import, so they are no longer a loss.

    if edge_count > 0 {
        out.push(Dropped {
            what: "edge_creation_timestamps".to_string(),
            count: edge_count,
            detail: "Edges carry id, endpoints, type and properties. Creation time \
                     is not among them, so a temporal query over edge age answers \
                     differently after a round trip. Node timestamps do survive."
                .to_string(),
        });
    }

    out
}

/// Import nodes and edges from a .sgsnap stream into the store.
/// Node IDs are remapped (old ID -> new ID) so the snapshot can be imported
/// into a store that already has data.
///
/// If `dedup_keys` is non-empty, nodes with matching (label, key, value) will
/// be merged with existing nodes instead of creating duplicates. This enables
/// cross-snapshot federation (e.g., Country nodes shared across KGs).
/// The caller decides which properties are unique identifiers for their domain.
pub fn import_tenant(
    store: &mut GraphStore,
    reader: impl Read,
) -> Result<ImportStats, Box<dyn std::error::Error>> {
    import_tenant_with_dedup(store, reader, &[])
}

/// Where a restore's time went, phase by phase (#1174).
///
/// Restore is 95-99.8% of time to first answer, and #1181 showed it is
/// linear in nodes and edges rather than in bytes. Which *phase* dominates
/// decides the fix: a faster decompressor, a cheaper parse (the v3 Parquet
/// container, #1099), or cheaper node and edge construction (a mapped
/// snapshot). The phases add up to `total`; `other` is what none of them
/// covers (the header, a dedup pre-scan, bookkeeping).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
#[non_exhaustive]
pub struct ImportPhases {
    /// Reading the file and decompressing it into lines.
    pub read_decompress: std::time::Duration,
    /// Parsing lines into records (JSON), on the rayon pool.
    pub parse: std::time::Duration,
    /// Creating, or merging, the nodes.
    pub nodes: std::time::Duration,
    /// Creating the edges.
    pub edges: std::time::Duration,
    /// `finish_bulk_load`: CSR compaction, the edge-type index, the catalog's
    /// statistics and the HNSW vector index.
    pub finish_bulk_load: std::time::Duration,
    /// Rebuilding hierarchy indexes and the snapshot's declared indexes.
    pub indexes: std::time::Duration,
    /// Everything else, so the phases add up to `total`.
    pub other: std::time::Duration,
    /// The whole import.
    pub total: std::time::Duration,
}

impl ImportPhases {
    /// Each phase by name, in the order a restore meets them.
    pub fn named(&self) -> [(&'static str, std::time::Duration); 7] {
        [
            ("read_decompress", self.read_decompress),
            ("parse", self.parse),
            ("nodes", self.nodes),
            ("edges", self.edges),
            ("finish_bulk_load", self.finish_bulk_load),
            ("indexes", self.indexes),
            ("other", self.other),
        ]
    }
}

/// [`import_tenant`], also reporting where the time went (#1174).
///
/// The same import -- the same records, the same graph, the same undo on
/// failure -- with a clock around each phase. Timing a record costs two clock
/// reads, about 1% on a large restore, which is why the plain import does not.
pub fn import_tenant_profiled(
    store: &mut GraphStore,
    reader: impl Read,
) -> Result<(ImportStats, ImportPhases), Box<dyn std::error::Error>> {
    let mut phases = ImportPhases::default();
    // The same policy `import_tenant` reaches; with no dedup keys nothing merges.
    let policy = MergePolicy { allow_conflicts: false, merge_edges: MergeEdges::default(), provenance: true };
    let stats = import_counted(store, reader, &[], policy, None, Some(&mut phases))?;
    Ok((stats, phases))
}

/// Export encrypted at rest (REL-09).
///
/// The encryption wraps the ordinary snapshot stream rather than replacing it,
/// so what is sealed is byte-for-byte what would otherwise have been written.
pub fn export_tenant_encrypted(
    store: &GraphStore,
    writer: impl Write,
    key: &[u8; encryption::KEY_BYTES],
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    let mut enc = encryption::EncryptingWriter::new(writer, key)?;
    let stats = export_tenant(store, &mut enc)?;
    // `finish` and not `Drop`: the terminator is what tells a reader the file
    // is whole, and a `Drop` that failed to write it on a full disk could not
    // say so. A snapshot without its terminator does not import.
    enc.finish()?;
    Ok(stats)
}

/// [`export_tenant_encrypted`] in the version `opts` names. A v3 file is
/// sealed exactly as a v2 one is: the archive is the plaintext stream.
pub fn export_tenant_encrypted_with_options(
    store: &GraphStore,
    writer: impl Write,
    key: &[u8; encryption::KEY_BYTES],
    opts: &WriteOptions,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    export_tenant_encrypted_with_options_and_catalog(store, writer, key, opts, None)
}

/// [`export_tenant_encrypted_with_options`], embedding `catalog` into the
/// sealed snapshot header when present (#2680).
pub fn export_tenant_encrypted_with_options_and_catalog(
    store: &GraphStore,
    writer: impl Write,
    key: &[u8; encryption::KEY_BYTES],
    opts: &WriteOptions,
    catalog: Option<&verify::QueryCatalog>,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    let mut enc = encryption::EncryptingWriter::new(writer, key)?;
    let stats = export_tenant_with_options_and_catalog(store, &mut enc, opts, catalog)?;
    enc.finish()?;
    Ok(stats)
}

/// Export encrypted using the `SGSNAPENC\0\0\x02` crypto-agility header (#2458),
/// supporting `ChaCha20-Poly1305` or `AES-256-GCM` and either a raw symmetric
/// key or a hybrid `X25519 + ML-KEM-768` recipient public key.
pub fn export_tenant_encrypted_v2(
    store: &GraphStore,
    writer: impl Write,
    aead_alg: encryption::AeadAlgorithm,
    recipient: &encryption::SnapshotEncryptionRecipient,
    opts: &WriteOptions,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    let mut enc = encryption::EncryptingWriter::new_v2(writer, aead_alg, recipient)?;
    let stats = export_tenant_with_options(store, &mut enc, opts)?;
    enc.finish()?;
    Ok(stats)
}

/// Import a snapshot that may be unencrypted, `SGSNAPENC v1`, or `SGSNAPENC v2`
/// (symmetric or hybrid `X25519 + ML-KEM-768`, #2458).
pub fn import_tenant_with_decryption_key(
    store: &mut GraphStore,
    mut reader: impl Read,
    credential: Option<&encryption::SnapshotDecryptionKey>,
) -> Result<ImportStats, Box<dyn std::error::Error>> {
    let mut head = [0u8; 12];
    let mut filled = 0usize;
    while filled < head.len() {
        match reader.read(&mut head[filled..])? {
            0 => break,
            n => filled += n,
        }
    }
    let head = &head[..filled];

    if !encryption::looks_encrypted(head) {
        return import_tenant_with_dedup(store, head.chain(reader), &[]);
    }
    let cred = credential.ok_or(
        "this snapshot is encrypted and no key was given: pass --snapshot-key or --decrypt-key",
    )?;
    let dec = encryption::DecryptingReader::with_decryption_key(reader, cred, head)?;
    import_tenant_with_dedup(store, dec, &[])
}

/// Import a snapshot that may or may not be encrypted.
///
/// The first bytes decide: an encrypted file starts with a magic string, and
/// anything else is read exactly as before. Sniffing rather than requiring the
/// caller to say means an operator who turns encryption on does not have to
/// migrate the snapshots they already have.
///
/// A file that *is* encrypted and no key was given is an error naming that,
/// rather than a gzip failure -- the two look identical otherwise, and the
/// difference is what the operator needs to act on.
pub fn import_tenant_maybe_encrypted(
    store: &mut GraphStore,
    mut reader: impl Read,
    key: Option<&[u8; encryption::KEY_BYTES]>,
) -> Result<ImportStats, Box<dyn std::error::Error>> {
    let mut head = [0u8; 12];
    let mut filled = 0usize;
    while filled < head.len() {
        match reader.read(&mut head[filled..])? {
            0 => break,
            n => filled += n,
        }
    }
    let head = &head[..filled];

    if !encryption::looks_encrypted(head) {
        return import_tenant_with_dedup(store, head.chain(reader), &[]);
    }
    let key = key.ok_or(
        "this snapshot is encrypted and no key was given: pass --snapshot-key",
    )?;
    let dec = encryption::DecryptingReader::new(reader, key, head)?;
    import_tenant_with_dedup(store, dec, &[])
}

/// The longest line a snapshot may carry, in bytes, not counting its newline.
///
/// `BufRead::lines` has no limit: a gzip body that inflates to one line with no
/// newline in it is read into a single `String` until memory runs out, whatever
/// the header declares. One record per line means a line is one node, edge or
/// declaration, and 64 MiB is far past any of those that a real export writes —
/// a 4,096-dimension embedding is under 100 KB as JSON.
pub const MAX_LINE_BYTES: usize = 64 * 1024 * 1024;

/// `BufRead::lines`, refusing a line longer than `max` bytes instead of
/// buffering it.
///
/// The line is refused as soon as it passes `max`, before the rest of it is
/// read. Line endings are stripped as `lines` strips them: `\n`, and a `\r`
/// before it.
pub(crate) struct BoundedLines<R> {
    reader: R,
    max: usize,
}

impl<R: BufRead> BoundedLines<R> {
    pub(crate) fn new(reader: R, max: usize) -> Self {
        Self { reader, max }
    }

    fn read_line(&mut self) -> std::io::Result<Option<String>> {
        let mut line = Vec::new();
        loop {
            let available = match self.reader.fill_buf() {
                Ok(buf) => buf,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            if available.is_empty() {
                if line.is_empty() {
                    return Ok(None);
                }
                break;
            }
            let (take, done) = match available.iter().position(|&b| b == b'\n') {
                Some(i) => (i, true),
                None => (available.len(), false),
            };
            if line.len() + take > self.max {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("snapshot line longer than {} bytes", self.max),
                ));
            }
            line.extend_from_slice(&available[..take]);
            self.reader.consume(take + done as usize);
            if done {
                break;
            }
        }
        if line.last() == Some(&b'\r') {
            line.pop();
        }
        String::from_utf8(line)
            .map(Some)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
    }
}

impl<R: BufRead> Iterator for BoundedLines<R> {
    type Item = std::io::Result<String>;

    fn next(&mut self) -> Option<Self::Item> {
        self.read_line().transpose()
    }
}

/// Lines parsed together by [`ParsedRecords`]: enough that each core gets a
/// few hundred, few enough that a batch of ordinary records stays a few MB.
const IMPORT_BATCH_LINES: usize = 8192;

/// Bytes of line text after which a batch is cut short, whatever its line
/// count, so a file of large records (embeddings) does not hold 8,192 of them
/// at once. A single line may exceed it; that line is then a batch alone.
const IMPORT_BATCH_BYTES: usize = 16 * 1024 * 1024;

/// Fewer lines than this are parsed on the calling thread: below it, handing
/// work to the pool costs more than the parse.
const IMPORT_PARALLEL_MIN_LINES: usize = 64;

/// One body line of a snapshot, parsed and classified.
enum ParsedRecord {
    /// A blank line, skipped before anything else looks at it.
    Empty,
    Node(SnapshotNode),
    Hierarchy(SnapshotHierarchyIndex),
    Edge(SnapshotEdge),
    Catalog(SnapshotIndexCatalog),
    /// A record type this build does not know. Skipped, as it always was.
    Unknown,
    /// A line that claimed a known type and did not parse as it. Reported
    /// where it stands in the file, not when the parse happened.
    Malformed(serde_json::Error),
}

/// Classify a line and parse it. The order of the checks is the order the
/// import always used: `"t":"i"` last, so that a property spelled that way
/// cannot divert a node or an edge.
fn parse_record(line: &str) -> ParsedRecord {
    fn parse<T: serde::de::DeserializeOwned>(line: &str, wrap: fn(T) -> ParsedRecord) -> ParsedRecord {
        match serde_json::from_str(line) {
            Ok(v) => wrap(v),
            Err(e) => ParsedRecord::Malformed(e),
        }
    }
    if line.is_empty() {
        ParsedRecord::Empty
    } else if line.contains("\"t\":\"n\"") {
        parse(line, ParsedRecord::Node)
    } else if line.contains("\"t\":\"h\"") {
        parse(line, ParsedRecord::Hierarchy)
    } else if line.contains("\"t\":\"e\"") {
        parse(line, ParsedRecord::Edge)
    } else if line.contains("\"t\":\"i\"") {
        parse(line, ParsedRecord::Catalog)
    } else {
        ParsedRecord::Unknown
    }
}

/// A snapshot body as parsed records, in file order, with the JSON parsing
/// spread over the rayon pool (#329).
///
/// Parsing was more than half of import time on one profiled file (#329's
/// first comment: 54% JSON, 33% store, 14% gzip), and it ran on one core
/// however many the host had (#503). Lines are independent, so a batch of
/// them is parsed in parallel. Applying the records is not: id remapping and
/// entity dedup depend on every record before, so the caller still applies
/// them one at a time, in order. Only the parse moved.
///
/// Nothing observable about a failure changes. A line that does not parse,
/// or a read that fails, comes out at its own position, after every record
/// before it, exactly as the line-at-a-time loop produced it. A parse error
/// later in the same batch costs some wasted parsing, nothing else.
struct ParsedRecords<I> {
    lines: I,
    ready: std::vec::IntoIter<ParsedRecord>,
    /// A read error met while filling a batch, held until the lines read
    /// before it have been handed out.
    failed: Option<std::io::Error>,
    finished: bool,
    batch_lines: usize,
    batch_bytes: usize,
    /// Time spent pulling lines: reading and decompressing the file (#1174).
    read: std::time::Duration,
    /// Time spent parsing those lines into records, on the rayon pool.
    parse: std::time::Duration,
}

impl<I: Iterator<Item = std::io::Result<String>>> ParsedRecords<I> {
    fn new(lines: I) -> Self {
        Self::with_batch(lines, IMPORT_BATCH_LINES, IMPORT_BATCH_BYTES)
    }

    fn with_batch(lines: I, batch_lines: usize, batch_bytes: usize) -> Self {
        Self {
            lines,
            ready: Vec::new().into_iter(),
            failed: None,
            finished: false,
            batch_lines: batch_lines.max(1),
            batch_bytes,
            read: std::time::Duration::ZERO,
            parse: std::time::Duration::ZERO,
        }
    }

    fn fill(&mut self) {
        let reading = std::time::Instant::now();
        let mut batch = Vec::new();
        let mut bytes = 0usize;
        while batch.len() < self.batch_lines && bytes < self.batch_bytes {
            match self.lines.next() {
                Some(Ok(line)) => {
                    bytes += line.len();
                    batch.push(line);
                }
                Some(Err(e)) => {
                    self.failed = Some(e);
                    self.finished = true;
                    break;
                }
                None => {
                    self.finished = true;
                    break;
                }
            }
        }
        self.read += reading.elapsed();
        let parsing = std::time::Instant::now();
        let parsed: Vec<ParsedRecord> = if batch.len() >= IMPORT_PARALLEL_MIN_LINES {
            use rayon::prelude::*;
            batch.par_iter().map(|line| parse_record(line)).collect()
        } else {
            batch.iter().map(|line| parse_record(line)).collect()
        };
        self.parse += parsing.elapsed();
        self.ready = parsed.into_iter();
    }
}

impl<I: Iterator<Item = std::io::Result<String>>> Iterator for ParsedRecords<I> {
    type Item = std::io::Result<ParsedRecord>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(record) = self.ready.next() {
                return Some(Ok(record));
            }
            if let Some(e) = self.failed.take() {
                return Some(Err(e));
            }
            if self.finished {
                return None;
            }
            self.fill();
        }
    }
}

/// Read only line 0 of a snapshot and return its header.
///
/// The header declares `node_count` and `edge_count`, so a caller can refuse a
/// file that says it will not fit before any of it is written. That is an early
/// answer, not the limit: the header is whatever the uploader wrote, and a body
/// longer than its header declares is held to the quota row by row inside the
/// import, where each node asks `admit_node` and each edge `admit_edge`.
///
/// Reads one line and stops; the rest of a hundred-million-node file is never
/// decompressed.
pub fn peek_header(reader: impl Read) -> Result<SnapshotHeader, Box<dyn std::error::Error>> {
    let decoder = open_lines(reader)?;
    let header_line = BoundedLines::new(BufReader::new(decoder), MAX_LINE_BYTES)
        .next()
        .ok_or("empty snapshot file: missing header")??;
    let header: SnapshotHeader = serde_json::from_str(&header_line)?;
    if header.format != "sgsnap" {
        return Err(format!(
            "invalid snapshot format: expected \"sgsnap\", got \"{}\"",
            header.format
        )
        .into());
    }
    validate_header_catalog_fields(&header)?;
    Ok(header)
}

/// The first bytes of a stream, up to `n`, read without losing any: the
/// caller chains them back in front of the rest.
fn read_head(reader: &mut impl Read, n: usize) -> std::io::Result<Vec<u8>> {
    let mut head = vec![0u8; n];
    let mut filled = 0usize;
    while filled < n {
        match reader.read(&mut head[filled..]) {
            Ok(0) => break,
            Ok(k) => filled += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    head.truncate(filled);
    Ok(head)
}

/// A decrypted snapshot stream as the JSON lines every version reads as:
/// a v1/v2 file through gzip, a v3 file ([`v3`]) through its Parquet reader.
///
/// The version is decided by the file's first block, not its header, so a
/// file that is neither fails in the gzip decoder with the error it always
/// did. Everything that reads a snapshot -- import, `peek_header`, the key
/// and PII scans, the schema diagram -- goes through here, so none of them
/// has a v3 path of its own.
pub fn open_lines<'a>(
    mut reader: impl Read + 'a,
) -> Result<Box<dyn Read + 'a>, Box<dyn std::error::Error>> {
    let head = read_head(&mut reader, HEAD_BYTES)?;
    let stream = std::io::Cursor::new(head.clone()).chain(reader);
    if v3::looks_like_v3(&head) {
        Ok(Box::new(v3::LineReader::new(stream)?))
    } else {
        Ok(Box::new(GzDecoder::new(stream)))
    }
}

/// How much of a file [`open_lines`] looks at: one tar header block.
const HEAD_BYTES: usize = 512;

/// `peek_header` for a file that may be encrypted, sniffed the same way
/// `import_tenant_maybe_encrypted` sniffs it.
pub fn peek_header_maybe_encrypted(
    mut reader: impl Read,
    key: Option<&[u8; encryption::KEY_BYTES]>,
) -> Result<SnapshotHeader, Box<dyn std::error::Error>> {
    let mut head = [0u8; 12];
    let mut filled = 0usize;
    while filled < head.len() {
        match reader.read(&mut head[filled..])? {
            0 => break,
            n => filled += n,
        }
    }
    let head = &head[..filled];

    if !encryption::looks_encrypted(head) {
        return peek_header(head.chain(reader));
    }
    let key = key.ok_or(
        "this snapshot is encrypted and no key was given: pass --snapshot-key",
    )?;
    peek_header(encryption::DecryptingReader::new(reader, key, head)?)
}

/// Rewrite a snapshot's header to reference its query catalog, or to stop
/// referencing one (#1154).
///
/// Only line 0 changes. Every later line -- index catalog, hierarchies, nodes,
/// edges -- is copied through as decompressed bytes, so the graph a restore
/// produces is the graph it produced before. The catalog is built *from* the
/// snapshot, so the header cannot name it at export time; linking is the step
/// after the catalog exists.
///
/// The header is edited as a JSON object rather than round-tripped through
/// `SnapshotHeader`, so a field written by a newer build survives a relink by
/// an older one -- the header grows additively, and a rewrite that dropped what
/// it did not recognise would be a silent loss of its own.
///
/// Refuses an encrypted snapshot: re-sealing needs the key and would be a
/// second place that writes ciphertext. Link before encrypting.
pub fn relink_queries(
    reader: impl Read,
    writer: impl Write,
    queries: Option<format::QueriesRef>,
) -> Result<SnapshotHeader, Box<dyn std::error::Error>> {
    edit_header(reader, writer, |obj| {
        match &queries {
            Some(q) => {
                if obj.get("catalog").is_some_and(|v| !v.is_null()) {
                    return Err(
                        "snapshot header already embeds a `catalog`; clear it with \
                         `samyama snapshot-catalog <snap> --clear` before linking a sidecar"
                            .into(),
                    );
                }
                obj.insert("queries".to_string(), serde_json::to_value(q)?);
            }
            None => {
                obj.remove("queries");
            }
        };
        Ok(())
    })
}

/// Validate that an embedded [`verify::QueryCatalog`] fits within
/// [`crate::http::queries::MAX_CATALOG_BYTES`] and passes the same shape and
/// read-only checks as `POST /api/queries/import` (#2680).
pub fn check_embedded_catalog_limits(
    catalog: &verify::QueryCatalog,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let bytes = verify::embedded_catalog_bytes(catalog)?;
    crate::http::queries::parse_catalog(&bytes)?;
    Ok(bytes)
}

/// Validate that `header` does not carry both an embedded `catalog` and a
/// linked `queries` sidecar (#2680), and that any embedded catalog fits within
/// [`crate::http::queries::MAX_CATALOG_BYTES`].
pub(crate) fn validate_header_catalog_fields(
    header: &SnapshotHeader,
) -> Result<(), Box<dyn std::error::Error>> {
    if header.queries.is_some() && header.catalog.is_some() {
        return Err(
            "snapshot header carries both `catalog` (embedded) and `queries` (linked sidecar); \
             a snapshot may carry one or the other, not both"
                .into(),
        );
    }
    if let Some(cat) = &header.catalog {
        crate::http::queries::check_catalog_size(cat)?;
    }
    Ok(())
}

/// Canonical field declaration order of [`SnapshotHeader`], so [`edit_header`]
/// emits keys in the exact order `serde_json::to_string(&SnapshotHeader)` does
/// without re-serializing individual values through lossy reader sanitizers
/// (such as `IconStyle`'s lenient `Deserialize`).
const HEADER_KEY_ORDER: &[&str] = &[
    "format",
    "version",
    "tenant",
    "node_count",
    "edge_count",
    "labels",
    "edge_types",
    "created_at",
    "samyama_version",
    "dropped",
    "queries",
    "read_only",
    "results",
    "sources",
    "structures",
    "icons",
    "catalog",
];

/// Serialize an edited header map in [`SnapshotHeader`]'s canonical struct
/// field order (including nested structs such as [`format::Dropped`]) while
/// preserving malformed raw `"icons"` payloads (#2029) and any unknown
/// forward-compatible keys from newer builds (#1154, #2680).
pub(crate) fn serialize_header_preserving_unknown(
    obj: &serde_json::Map<String, serde_json::Value>,
) -> Result<(SnapshotHeader, String), Box<dyn std::error::Error>> {
    let mut header: SnapshotHeader =
        serde_json::from_value(serde_json::Value::Object(obj.clone()))?;
    validate_header_catalog_fields(&header)?;

    // Detect whether `obj["icons"]` had raw unparsed entries that `IconStyle`'s
    // lenient reader sanitized during `from_value` (so import-time warning
    // tests and raw header edits pass through untouched).
    let raw_icons_override = match obj.get("icons") {
        Some(raw) if !raw.is_null() => {
            let round_tripped = match &header.icons {
                Some(ic) => Some(serde_json::to_value(ic)?),
                None => None,
            };
            if round_tripped.as_ref() != Some(raw) {
                Some(raw)
            } else {
                None
            }
        }
        _ => None,
    };

    let saved_icons = if raw_icons_override.is_some() {
        header.icons.take()
    } else {
        None
    };
    let mut canonical = serde_json::to_string(&header)?;
    if saved_icons.is_some() {
        header.icons = saved_icons;
    }

    let mut extras = String::new();
    if let Some(raw_icons) = raw_icons_override {
        extras.push_str(",\"icons\":");
        extras.push_str(&serde_json::to_string(raw_icons)?);
    }
    for (k, v) in obj {
        if !HEADER_KEY_ORDER.contains(&k.as_str()) {
            extras.push(',');
            extras.push_str(&serde_json::to_string(k)?);
            extras.push(':');
            extras.push_str(&serde_json::to_string(v)?);
        }
    }
    if !extras.is_empty() && canonical.ends_with('}') {
        canonical.pop();
        canonical.push_str(&extras);
        canonical.push('}');
    }
    Ok((header, canonical))
}

#[cfg(test)]
mod header_key_order {
    /// A field missing from the list would be written twice by [`super::edit_header`].
    #[test]
    fn header_key_order_names_every_field_that_is_always_written() {
        let mut out = Vec::new();
        super::export_tenant(&crate::graph::GraphStore::new(), &mut out).unwrap();
        let header = serde_json::to_value(super::peek_header(&out[..]).unwrap()).unwrap();
        for key in header.as_object().unwrap().keys() {
            assert!(super::HEADER_KEY_ORDER.contains(&key.as_str()), "{key}");
        }
    }
}

/// Rewrite a snapshot's header to embed `catalog`, or to remove an embedded
/// catalog when `None` (#2680).
///
/// Refuses an encrypted snapshot, a catalog past
/// [`crate::http::queries::MAX_CATALOG_BYTES`], a catalog with writing or
/// non-parameterized entries, and a header that already links a sidecar via
/// `queries`.
pub fn embed_catalog(
    reader: impl Read,
    writer: impl Write,
    catalog: Option<&verify::QueryCatalog>,
) -> Result<SnapshotHeader, Box<dyn std::error::Error>> {
    if let Some(cat) = catalog {
        check_embedded_catalog_limits(cat)?;
    }
    edit_header(reader, writer, |obj| {
        match catalog {
            Some(cat) => {
                if obj.get("queries").is_some_and(|v| !v.is_null()) {
                    return Err(
                        "snapshot header already links a `queries` sidecar; unlink it \
                         before embedding a catalog"
                            .into(),
                    );
                }
                obj.insert("catalog".to_string(), serde_json::to_value(cat)?);
            }
            None => {
                obj.remove("catalog");
            }
        }
        Ok(())
    })
}

/// Rewrite a snapshot with its header changed by `edit`, and everything after
/// the header copied through. [`relink_queries`] is one such edit; marking a
/// snapshot read-only and linking its results (#1158) are the others. The
/// same guarantees hold for all of them: the header is edited as a JSON object
/// so fields this build does not know survive, the body is copied byte for
/// byte, a truncated source fails rather than producing a partial file, and an
/// encrypted snapshot is refused.
pub fn edit_header(
    mut reader: impl Read,
    writer: impl Write,
    edit: impl FnOnce(
        &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), Box<dyn std::error::Error>>,
) -> Result<SnapshotHeader, Box<dyn std::error::Error>> {
    let head = read_head(&mut reader, HEAD_BYTES)?;
    if encryption::looks_encrypted(&head) {
        return Err(
            "this snapshot is encrypted; edit its header (link a catalog or results, \
             mark it read-only) before encrypting it"
                .into(),
        );
    }
    let reader = std::io::Cursor::new(head.clone()).chain(reader);
    if v3::looks_like_v3(&head) {
        return v3::edit_header(reader, writer, edit);
    }

    let mut src = BufReader::new(GzDecoder::new(reader));
    let mut header_line = String::new();
    if src.read_line(&mut header_line)? == 0 {
        return Err("empty snapshot file: missing header".into());
    }
    let mut obj: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(header_line.trim_end())?;
    let format = obj.get("format").cloned().unwrap_or_default();
    if format != "sgsnap" {
        return Err(format!("invalid snapshot format: expected \"sgsnap\", got {format}").into());
    }
    edit(&mut obj)?;
    let (header, header_json) = serialize_header_preserving_unknown(&obj)?;

    // Use the exact same `EXPORT_BUFFER_BYTES` buffer in front of `GzEncoder`
    // that `export_v2` uses (#314), so adding and then clearing an optional
    // header field (`snapshot-catalog --clear`) produces a file byte-identical
    // to the original export (#2680).
    let mut gz = std::io::BufWriter::with_capacity(
        EXPORT_BUFFER_BYTES,
        GzEncoder::new(writer, Compression::new(DEFAULT_SNAPSHOT_COMPRESSION)),
    );
    gz.write_all(header_json.as_bytes())?;
    gz.write_all(b"\n")?;
    // Reading to the end also checks the gzip trailer, so a truncated source
    // fails here instead of being relinked into a well-formed partial file.
    std::io::copy(&mut src, &mut gz)?;
    let gz = gz.into_inner().map_err(|e| e.into_error())?;
    gz.finish()?;
    Ok(header)
}

/// A dedup rule, `[Label.]name[=alias|alias...]`.
///
/// A label scopes it to that label (#1946). Aliases are other property names
/// for the same identifier (#1948): UMLS writes `cui` and SIDER `umls_cui`,
/// so `cui=umls_cui` lets the two meet. Every name's values are indexed under
/// the rule, so a value found under one name matches the same value under
/// another. The names are tried in the order given, the first one first.
struct DedupRule<'a> {
    label: Option<&'a str>,
    names: Vec<&'a str>,
}

fn parse_dedup_rule(rule: &str) -> DedupRule<'_> {
    let (head, aliases) = match rule.split_once('=') {
        Some((head, aliases)) => (head, Some(aliases)),
        None => (rule, None),
    };
    let (label, name) = match head.split_once('.') {
        Some((label, name)) => (Some(label.trim()), name.trim()),
        None => (None, head.trim()),
    };
    let mut names = vec![name];
    if let Some(aliases) = aliases {
        names.extend(aliases.split('|').map(str::trim));
    }
    DedupRule { label, names }
}

/// The property names a rule reads on a node with these labels. A qualified
/// rule is eligible only for its named label; bare keys retain the historical
/// behavior for every label.
fn dedup_properties<'a>(rule: &'a str, labels: &[String]) -> Vec<&'a str> {
    let rule = parse_dedup_rule(rule);
    match rule.label {
        Some(label) if !labels.iter().any(|l| l == label) => Vec::new(),
        _ => rule.names,
    }
}

/// The dedup keys a store node already carries, as `(key, normalized value)`.
///
/// One value per property, read through `node_property` (#2000). This read the
/// row and then the column and registered both, so a row value a store write
/// had since replaced in the column still deduplicated incoming nodes onto this
/// one. Every entry names the same node, so the order they are inserted in is
/// immaterial.
fn existing_dedup_entries(
    store: &GraphStore,
    id: NodeId,
    dedup_keys: &[&str],
) -> Vec<(String, String)> {
    let normalize_dedup = |s: &str| -> String { s.trim().to_lowercase() };
    let mut out = Vec::new();
    let Some(node) = store.get_node(id) else { return out };
    let labels: Vec<String> = node.labels.iter().map(|l| l.as_str().to_string()).collect();
    for &key in dedup_keys {
        for property in dedup_properties(key, &labels) {
            match store.node_property(id, property) {
                Some(PropertyValue::String(s)) if !s.is_empty() => {
                    out.push((key.to_string(), normalize_dedup(&s)))
                }
                Some(PropertyValue::Integer(i)) => out.push((key.to_string(), i.to_string())),
                _ => {}
            }
        }
    }
    out
}

#[cfg(test)]
pub(crate) mod test_hooks {
    use std::cell::Cell;
    thread_local! {
        /// Store nodes the dedup pre-populate visited on this thread (#316).
        pub static PREPOPULATE_VISITS: Cell<u64> = const { Cell::new(0) };
        /// Pre-populate by walking every node under every label: the behaviour before the
        /// scan was scoped, kept as the reference the differential tests compare against.
        pub static FORCE_FULL_SCAN: Cell<bool> = const { Cell::new(false) };
    }
}

/// Builds an import's dedup index from the store one label at a time, and only for labels
/// the snapshot carries (#316).
///
/// The result must equal indexing every pre-import node under every label it carried,
/// because that is what decides which nodes merge. A label is indexed at the latest when
/// the first incoming node carrying it is reached, and at that moment the store's members
/// of that label are exactly its pre-import members: a created node's labels are all
/// indexed when it is created, and a merge only adds the incoming node's labels, which were
/// indexed just before. What *can* have moved is a value: a merge through another label may
/// have given a dedup key to a node that had none before the import. Such nodes are
/// remembered as they were (`before_merge`) and indexed from that record.
///
/// Insertion order is preserved too: within a label nodes go in ascending id, the order the
/// full scan visited them, and entries under different labels never collide.
#[derive(Default)]
struct DedupPrepopulate {
    indexed: HashSet<String>,
    before_merge: HashMap<NodeId, Vec<(String, String)>>,
}

impl DedupPrepopulate {
    fn ensure_label_indexed(
        &mut self,
        store: &GraphStore,
        label: &str,
        dedup_keys: &[&str],
        dedup_index: &mut HashMap<(String, String, String), NodeId>,
    ) {
        if !self.indexed.insert(label.to_string()) {
            return;
        }
        for id in store.node_ids_by_label(&Label::new(label), None) {
            #[cfg(test)]
            test_hooks::PREPOPULATE_VISITS.with(|c| c.set(c.get() + 1));
            let entries = match self.before_merge.get(&id) {
                Some(e) => e.clone(),
                None => existing_dedup_entries(store, id, dedup_keys),
            };
            for (key, val) in entries {
                dedup_index.insert((label.to_string(), key, val), id);
            }
        }
    }

    /// Record `eid`'s dedup values before a merge changes them. Only needed while it has a
    /// label not indexed yet; with a complete header those are labels the snapshot does not
    /// carry, which are never indexed, so the record is small and usually skipped.
    fn remember_before_merge(&mut self, store: &GraphStore, eid: NodeId, dedup_keys: &[&str]) {
        if self.before_merge.contains_key(&eid) {
            return;
        }
        let Some(node) = store.get_node(eid) else { return };
        if node.labels.iter().all(|l| self.indexed.contains(l.as_str())) {
            return;
        }
        let entries = existing_dedup_entries(store, eid, dedup_keys);
        self.before_merge.insert(eid, entries);
    }

    /// Every node under every label, marking all of them indexed. Test reference only.
    #[cfg(test)]
    fn index_everything(
        &mut self,
        store: &GraphStore,
        dedup_keys: &[&str],
        dedup_index: &mut HashMap<(String, String, String), NodeId>,
    ) {
        for node in store.all_nodes() {
            test_hooks::PREPOPULATE_VISITS.with(|c| c.set(c.get() + 1));
            let entries = existing_dedup_entries(store, node.id, dedup_keys);
            for label in &node.labels {
                self.indexed.insert(label.as_str().to_string());
                for (key, val) in &entries {
                    dedup_index.insert((label.as_str().to_string(), key.clone(), val.clone()), node.id);
                }
            }
        }
    }
}

/// How parallel edges manufactured by node merging are handled.
#[derive(Debug, Clone, Copy, Default, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MergeEdges {
    Never,
    #[default]
    Unpropertied,
    Always,
}

/// Import with entity deduplication on specified property keys.
pub fn import_tenant_with_dedup(
    store: &mut GraphStore,
    reader: impl Read,
    dedup_keys: &[&str],
) -> Result<ImportStats, Box<dyn std::error::Error>> {
    import_tenant_with_dedup_options(store, reader, dedup_keys, false)
}

/// Import with an explicit opt-out from identifier conflict protection (#1947).
pub fn import_tenant_with_dedup_options(
    store: &mut GraphStore,
    reader: impl Read,
    dedup_keys: &[&str],
    allow_conflicts: bool,
) -> Result<ImportStats, Box<dyn std::error::Error>> {
    import_tenant_with_merge_policy(store, reader, dedup_keys, allow_conflicts, MergeEdges::default())
}

/// Import with explicit node-conflict and parallel-edge policies.
///
/// Every merge is recorded on the node it merged into, so it can be undone
/// (`unmerge::unmerge`, KG-10). `import_tenant_with_merge_options` can turn
/// that off.
pub fn import_tenant_with_merge_policy(
    store: &mut GraphStore,
    reader: impl Read,
    dedup_keys: &[&str],
    allow_conflicts: bool,
    merge_edges: MergeEdges,
) -> Result<ImportStats, Box<dyn std::error::Error>> {
    import_tenant_with_merge_options(store, reader, dedup_keys, allow_conflicts, merge_edges, true)
}

/// As `import_tenant_with_merge_policy`, choosing whether merges are recorded.
///
/// With `provenance`, each node an incoming node is folded into gets one
/// [`unmerge::MergeRecord`] appended to its `_merged_from` property: the
/// source, the absorbed snapshot id, what the merge added and what it
/// overruled, and the edges it attached (#1796). Without it the merge is
/// one-way, as every merge was before.
pub fn import_tenant_with_merge_options(
    store: &mut GraphStore,
    reader: impl Read,
    dedup_keys: &[&str],
    allow_conflicts: bool,
    merge_edges: MergeEdges,
    provenance: bool,
) -> Result<ImportStats, Box<dyn std::error::Error>> {
    let policy = MergePolicy { allow_conflicts, merge_edges, provenance };
    import_counted(store, reader, dedup_keys, policy, None, None)
}

/// Import with a rewrite applied to every node record before dedup sees it (#319).
///
/// This is how a reviewed entity mapping reaches the merge: the rewrite stamps
/// matched nodes with a canonical id (and adds equivalent labels), and that id
/// is passed as one more dedup key, so the ordinary dedup path does the
/// merging. The rewrite must be deterministic; the import is only as
/// reproducible as it is. See [`mapping`].
pub fn import_tenant_with_node_rewrite(
    store: &mut GraphStore,
    reader: impl Read,
    dedup_keys: &[&str],
    allow_conflicts: bool,
    merge_edges: MergeEdges,
    rewrite: &dyn Fn(&mut SnapshotNode),
) -> Result<ImportStats, Box<dyn std::error::Error>> {
    let policy = MergePolicy { allow_conflicts, merge_edges, provenance: true };
    import_counted(store, reader, dedup_keys, policy, Some(rewrite), None)
}

fn import_counted(
    store: &mut GraphStore,
    reader: impl Read,
    dedup_keys: &[&str],
    policy: MergePolicy,
    rewrite: Option<&dyn Fn(&mut SnapshotNode)>,
    phases: Option<&mut ImportPhases>,
) -> Result<ImportStats, Box<dyn std::error::Error>> {
    // `snapshot__io` (#2219): every import reaches here.
    let started = std::time::Instant::now();
    let mut counted = Counted { inner: reader, bytes: 0 };
    let out = import_with_undo(store, &mut counted, dedup_keys, policy, rewrite, phases);
    crate::usdt::snapshot_io(crate::usdt::SnapshotOp::Import, counted.bytes, started);
    out
}

fn import_with_undo(
    store: &mut GraphStore,
    reader: impl Read,
    dedup_keys: &[&str],
    policy: MergePolicy,
    rewrite: Option<&dyn Fn(&mut SnapshotNode)>,
    phases: Option<&mut ImportPhases>,
) -> Result<ImportStats, Box<dyn std::error::Error>> {
    // A failed import used to leave whatever it had already applied in the graph: a
    // truncated snapshot returned "unexpected end of file" *and* several million nodes,
    // so the caller saw an error and a partially-populated graph, with no way to tell how
    // much of it had landed (#199). Track what this import creates and undo it on failure.
    let log_start = store.write_log_len();
    let mut created_nodes: Vec<crate::graph::NodeId> = Vec::new();
    // What a dedup merge added to nodes that existed before this import, undone
    // too: a refused import must leave existing nodes as it found them (#1604).
    let mut merged: Vec<MergeUndo> = Vec::new();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        import_tenant_inner(
            store,
            reader,
            dedup_keys,
            policy,
            rewrite,
            &mut created_nodes,
            &mut merged,
            phases,
        )
    }));
    let err: Box<dyn std::error::Error> = match outcome {
        Ok(Ok(stats)) => return Ok(stats),
        Ok(Err(e)) => e,
        Err(payload) => {
            let msg = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_string()))
                .unwrap_or_else(|| "internal snapshot import panic".to_string());
            format!("snapshot import aborted unexpectedly: {msg}").into()
        }
    };
    for undo in merged.into_iter().rev() {
        match undo {
            MergeUndo::Label(id, label) => {
                let _ = store.remove_label_from_node(id, &label);
            }
            MergeUndo::Property(id, key) => {
                store.remove_node_property(id, &key);
            }
            MergeUndo::Value(id, key, old) => {
                let _ = store.set_node_property("default", id, key, old);
            }
        }
    }
    // Reverse order so edges go with their endpoints.
    for id in created_nodes.iter().rev() {
        let _ = store.delete_node("default", *id);
    }
    store.truncate_write_log(log_start);
    Err(err)
}

/// Add an edge the import created to the merge record of an absorbed end.
fn note_edge(
    records: &mut HashMap<NodeId, Vec<unmerge::MergeRecord>>,
    at: Option<(NodeId, usize)>,
    edge: crate::graph::types::EdgeId,
    end: &str,
    edge_type: &str,
) {
    if let Some((node, i)) = at {
        if let Some(r) = records.get_mut(&node).and_then(|l| l.get_mut(i)) {
            r.edges.push((edge.as_u64(), end.to_string(), edge_type.to_string()));
        }
    }
}

/// Which phase a record's application is timed under (#1174).
#[derive(Clone, Copy)]
enum RecordPhase {
    Node,
    Edge,
}

/// One addition a dedup merge made to a node that existed before the import.
enum MergeUndo {
    Label(NodeId, Label),
    Property(NodeId, String),
    /// A property that held something else before: the merge records list
    /// a node already had from an earlier import.
    Value(NodeId, String, PropertyValue),
}

/// How a dedup import treats what it merges.
#[derive(Clone, Copy)]
struct MergePolicy {
    allow_conflicts: bool,
    merge_edges: MergeEdges,
    provenance: bool,
}

fn import_tenant_inner(
    store: &mut GraphStore,
    reader: impl Read,
    dedup_keys: &[&str],
    policy: MergePolicy,
    rewrite: Option<&dyn Fn(&mut SnapshotNode)>,
    created_nodes: &mut Vec<crate::graph::NodeId>,
    merged: &mut Vec<MergeUndo>,
    mut phases: Option<&mut ImportPhases>,
) -> Result<ImportStats, Box<dyn std::error::Error>> {
    let MergePolicy { allow_conflicts, merge_edges, provenance } = policy;
    let started = std::time::Instant::now();
    let decoder = open_lines(reader)?;
    let mut lines = BoundedLines::new(BufReader::new(decoder), MAX_LINE_BYTES);

    // Parse header (first line)
    let header_line = lines
        .next()
        .ok_or("empty snapshot file: missing header")??;
    let header: SnapshotHeader = serde_json::from_str(&header_line)?;
    // Validate rules before creating or merging any rows.
    for rule in dedup_keys {
        let parsed = parse_dedup_rule(rule);
        if let Some(label) = parsed.label {
            if label.is_empty() || !header.labels.iter().any(|l| l == label) {
                return Err(format!("unknown snapshot label or empty property in dedup rule {rule:?}").into());
            }
        }
        if parsed.names.iter().any(|name| name.is_empty()) {
            return Err(format!("empty property in dedup rule {rule:?}").into());
        }
    }

    // Judged before this import writes anything: whether sources the store
    // already holds still describe its data (#1911). Afterwards the import's
    // own writes would make them all look changed.
    let earlier_sources_current = store.snapshot_sources_are_current();

    if header.format != "sgsnap" {
        return Err(format!(
            "invalid snapshot format: expected \"sgsnap\", got \"{}\"",
            header.format
        )
        .into());
    }
    if !(1..=v3::VERSION).contains(&header.version) {
        return Err(format!(
            "unsupported snapshot version: expected 1, 2 or 3, got {}",
            header.version
        )
        .into());
    }
    validate_header_catalog_fields(&header)?;
    let use_stubs = header.version >= 2;

    let mut id_remap: HashMap<u64, NodeId> = HashMap::new();
    let mut imported_node_count: u64 = 0;
    let mut imported_edge_count: u64 = 0;
    let mut merged_node_count: u64 = 0;
    let mut merges_refused_conflicting: u64 = 0;
    let mut edges_deduplicated = 0u64;
    let mut parallel_edges_kept = 0u64;
    let mut merged_targets = HashSet::new();
    let mut indexed_edge_sources = HashSet::new();
    // Presence plus whether any existing parallel has no properties.
    let mut merge_edge_index: HashMap<(NodeId, NodeId, String), bool> = HashMap::new();
    // Which key did the merging, and how many records landed on each target
    // (#1808). A bare count cannot distinguish duplicate pairs from a collapse.
    let mut merges_by_key: HashMap<String, u64> = HashMap::new();
    // Properties a merge kept from the existing node over a different incoming
    // value, per key, with a few examples (#1951).
    let mut property_conflicts: HashMap<String, u64> = HashMap::new();
    let mut property_conflict_samples: Vec<PropertyConflict> = Vec::new();
    // Incoming nodes carrying a value for each rule, so a rule that merged
    // nothing can say whether it had anything to merge on (#1948).
    let mut dedup_key_carriers: HashMap<&str, u64> = HashMap::new();
    let mut merge_group_sizes: HashMap<NodeId, u64> = HashMap::new();
    let mut imported_labels: HashSet<String> = HashSet::new();
    let mut imported_edge_types: HashSet<String> = HashSet::new();
    let mut hierarchy_decls: Vec<SnapshotHierarchyIndex> = Vec::new();
    let mut index_catalog: Option<SnapshotIndexCatalog> = None;
    // Merge records (#1796), written onto their nodes once the edges are in,
    // because a record lists the edges its merge attached.
    let imported_at = chrono::Utc::now().to_rfc3339();
    let mut merge_records: HashMap<NodeId, Vec<unmerge::MergeRecord>> = HashMap::new();
    // Snapshot id of an absorbed node -> where its record is.
    let mut absorbed: HashMap<u64, (NodeId, usize)> = HashMap::new();

    // Normalize dedup values: lowercase + trim for case-insensitive matching
    let normalize_dedup = |s: &str| -> String { s.trim().to_lowercase() };

    // Entity dedup index: (label, dedup_key, normalized_value) → existing NodeId.
    // Only populated when the caller provides dedup_keys.
    let mut dedup_index: HashMap<(String, String, String), NodeId> = HashMap::new();

    // Pre-populate dedup index from existing store nodes (only if dedup requested).
    //
    // Only labels this snapshot actually carries are indexed, reached through the label
    // index rather than by walking the whole store. A node whose label does not appear in
    // the incoming file can never merge with anything in it, so indexing it is pure cost
    // -- and that cost was O(store) on *every* import, which for a federation growing
    // 66M -> 266M nodes means re-scanning a store that gets larger each time and indexing
    // hundreds of millions of nodes that can never match (#316).
    //
    // Each node is indexed under every label it carries, not "whichever label iterated
    // first": a dual-labelled :ChemblTarget:Protein must match on either (#317).
    //
    // The header's `labels` is the pre-pass: `export_tenant` materialises it by scanning
    // the data it writes, so for our own exports it is exact. It is a *hint*, though, not
    // something correctness rests on. `/api/snapshot/import` accepts any uploaded file, and
    // a header written by another tool -- or hand-edited, or with `labels: []` -- can omit
    // a label its nodes carry. Trusting it silently skipped merges the full scan made. So a
    // label first met in the body that the header did not list is indexed on the spot; see
    // `DedupPrepopulate` for why that is exactly what the up-front scan would have built.
    let mut prepop = DedupPrepopulate::default();
    if !dedup_keys.is_empty() {
        #[cfg(test)]
        let full_scan = test_hooks::FORCE_FULL_SCAN.with(|f| f.get());
        #[cfg(not(test))]
        let full_scan = false;
        if full_scan {
            // Reference behaviour for the differential tests: every node, every label.
            #[cfg(test)]
            prepop.index_everything(store, dedup_keys, &mut dedup_index);
        } else {
            for label in &header.labels {
                prepop.ensure_label_indexed(store, label, dedup_keys, &mut dedup_index);
            }
        }
    } // end if !dedup_keys.is_empty()

    // Parsed on the rayon pool a batch at a time, applied here one record at
    // a time in file order (#329).
    let mut records = ParsedRecords::new(lines);
    // The record being applied and when it started, flushed into `phases`
    // before the next record is pulled: a `continue` inside a branch still
    // lands here, and the pull's own time (read + parse) is never counted.
    let mut applying: Option<(RecordPhase, std::time::Instant)> = None;
    loop {
        if let (Some(p), Some((phase, since))) = (phases.as_deref_mut(), applying.take()) {
            match phase {
                RecordPhase::Node => p.nodes += since.elapsed(),
                RecordPhase::Edge => p.edges += since.elapsed(),
            }
        }
        let Some(record) = records.next() else { break };
        let record = record?;
        if matches!(record, ParsedRecord::Empty) {
            continue;
        }
        if phases.is_some() {
            applying = match record {
                ParsedRecord::Node(_) => Some((RecordPhase::Node, std::time::Instant::now())),
                ParsedRecord::Edge(_) => Some((RecordPhase::Edge, std::time::Instant::now())),
                _ => None,
            };
        }
        // A read that fails part-way through the body (#2208).
        failpoint!(crate::failpoints::SNAPSHOT_IMPORT_RECORD, |arg: Option<String>| {
            Err(Box::new(crate::failpoints::io_error(arg.as_deref())) as Box<dyn std::error::Error>)
        });

        if let ParsedRecord::Malformed(e) = record {
            return Err(e.into());
        } else if let ParsedRecord::Node(mut snap_node) = record {
            if let Some(rewrite) = rewrite {
                rewrite(&mut snap_node);
            }

            // A node with no labels is legal -- Neo4j allows it, `CREATE (n)`
            // makes one, and `create_node_with_labels` takes an empty
            // iterator. Defaulting to `""` and creating the node *with* that
            // label is how a snapshot round trip turned an unlabelled node
            // into one labelled with the empty string: before the trip
            // `MATCH (n) WHERE size(labels(n)) = 0` counted it, and after the
            // trip it did not. (A clone of the first label, made here and
            // never read, went too: one allocation per node (#329).)

            // --- Entity dedup: check if this node already exists (only if dedup requested) ---
            // Try every label the incoming node carries, for the same reason the index
            // holds every label: a match on any shared label is a match.
            // An unlabelled node has no label to match on. The empty string
            // is not a label it carries, and using it as one would let two
            // unrelated unlabelled nodes dedup against each other.
            let snap_labels: &[String] = &snap_node.labels;
            if !dedup_keys.is_empty() {
                // A label the header did not list: index its existing nodes now, before
                // this node can match against (or be registered under) it.
                for label in snap_labels {
                    prepop.ensure_label_indexed(store, label, dedup_keys, &mut dedup_index);
                }
            }
            let mut existing_id: Option<NodeId> = None;
            // The key that matched, not the first key given: the loop breaks on
            // the first value *found*, so an identifier listed first does not
            // shield a free-text key listed after it (#1808).
            let mut matched_key: Option<&str> = None;
            for &key in dedup_keys.iter() {
                let carried = dedup_properties(key, snap_labels).iter().any(|p| {
                    matches!(
                        snap_node.props.get(*p),
                        Some(serde_json::Value::String(_) | serde_json::Value::Number(_))
                    )
                });
                if carried {
                    *dedup_key_carriers.entry(key).or_insert(0) += 1;
                }
            }
            'dedup: for &key in dedup_keys.iter() {
                for property in dedup_properties(key, snap_labels) {
                    let Some(json_val) = snap_node.props.get(property) else { continue };
                    let val_str = match json_val {
                        serde_json::Value::String(s) => normalize_dedup(s),
                        serde_json::Value::Number(n) => n.to_string(),
                        _ => continue,
                    };
                    for label in snap_labels {
                        let lookup = (label.clone(), key.to_string(), val_str.clone());
                        if let Some(&eid) = dedup_index.get(&lookup) {
                            existing_id = Some(eid);
                            matched_key = Some(key);
                            break 'dedup;
                        }
                    }
                }
            }

            // Matching one identifier is insufficient when another one disagrees.
            if !allow_conflicts {
                if let Some(eid) = existing_id {
                    let conflict = dedup_keys.iter().any(|key| {
                        // Each side's value under the first of the rule's
                        // names it carries: with aliases the two sides may
                        // spell the key differently (#1948).
                        let properties = dedup_properties(key, snap_labels);
                        let Some(incoming) = properties
                            .iter()
                            .find_map(|p| snap_node.props.get(*p).filter(|v| !v.is_null()))
                        else {
                            return false;
                        };
                        let Some(existing) = properties
                            .iter()
                            .find_map(|p| store.node_property(eid, p).filter(|v| *v != PropertyValue::Null))
                        else {
                            return false;
                        };
                        let old = existing.to_json();
                        match (&old, incoming) {
                            (serde_json::Value::String(a), serde_json::Value::String(b)) =>
                                normalize_dedup(a) != normalize_dedup(b),
                            _ => old != *incoming,
                        }
                    });
                    if conflict {
                        merges_refused_conflicting += 1;
                        existing_id = None;
                        matched_key = None;
                    }
                }
            }

            if let Some(eid) = existing_id {
                // Reuse existing node — remap the ID AND merge properties
                id_remap.insert(snap_node.id, eid);
                merged_node_count += 1;
                merged_targets.insert(eid);
                if let Some(key) = matched_key {
                    *merges_by_key.entry(key.to_string()).or_insert(0) += 1;
                }
                *merge_group_sizes.entry(eid).or_insert(0) += 1;
                // The merge below may add dedup-key values to `eid`. If `eid` also
                // carries a label not indexed yet, a later on-the-spot index of that label
                // must see it as it was before this import, not with those additions.
                if !dedup_keys.is_empty() {
                    prepop.remember_before_merge(store, eid, dedup_keys);
                }

                let mut record = unmerge::MergeRecord {
                    source: header.tenant.clone(),
                    snapshot_created_at: header.created_at.clone(),
                    imported_at: imported_at.clone(),
                    absorbed_id: snap_node.id,
                    key: matched_key.unwrap_or_default().to_string(),
                    labels: snap_node.labels.clone(),
                    labels_added: Vec::new(),
                    properties_added: Vec::new(),
                    properties_shared: Vec::new(),
                    properties_discarded: serde_json::Map::new(),
                    edges: Vec::new(),
                    edges_collapsed: Vec::new(),
                };

                // Merge properties from snapshot into existing node (additive only)
                for (key, json_val) in &snap_node.props {
                    // The absorbed node's own merge history is not merged
                    // into the survivor's: it is kept in this record, so an
                    // un-merge gives it back with the node.
                    if provenance && key == unmerge::MERGE_PROVENANCE_KEY {
                        record.properties_discarded.insert(key.clone(), json_val.clone());
                        continue;
                    }
                    // First writer wins. When both sides have the key and
                    // disagree, count what is dropped (#1951).
                    let held = store.node_columns.get_property(eid.as_u64() as usize, key);
                    if provenance && !json_val.is_null() {
                        if held == PropertyValue::Null {
                            record.properties_added.push(key.clone());
                        } else if held.to_json() == json_to_property(json_val).to_json() {
                            record.properties_shared.push(key.clone());
                        } else {
                            // Exactly as the snapshot had it, even when the
                            // two differ only in case and count as the same.
                            record.properties_discarded.insert(key.clone(), json_val.clone());
                        }
                    }
                    if held != PropertyValue::Null && !json_val.is_null() {
                        // Both sides through the same rendering, so a value
                        // the snapshot encodes (a date, say) compares as the
                        // store holds it.
                        let kept = held.to_json();
                        let incoming = json_to_property(json_val).to_json();
                        if !same_merged_value(&kept, &incoming) {
                            let n = property_conflicts.entry(key.clone()).or_insert(0);
                            *n += 1;
                            if *n <= PROPERTY_CONFLICT_SAMPLES as u64 {
                                property_conflict_samples.push(PropertyConflict {
                                    key: key.clone(),
                                    kept: sample_value(kept),
                                    discarded: sample_value(incoming),
                                });
                            }
                        }
                    }
                    let pv = json_to_property(json_val);
                    match &pv {
                        PropertyValue::String(_) | PropertyValue::Integer(_)
                        | PropertyValue::Float(_) | PropertyValue::Boolean(_) => {
                            // Only set if not already present in ColumnStore
                            let existing = store.node_columns.get_property(eid.as_u64() as usize, key);
                            match existing {
                                PropertyValue::Null => {
                                    store.set_column_property(eid, key, pv);
                                    merged.push(MergeUndo::Property(eid, key.clone()));
                                }
                                _ => {} // Keep existing value
                            }
                        }
                        _ => {
                            // Complex types: into the column, as the scalars are.
                            // They also went into the row, a second copy of the
                            // value nothing read first (#2000).
                            if matches!(
                                store.node_columns.get_property(eid.as_u64() as usize, key),
                                PropertyValue::Null
                            ) {
                                store.set_column_property(eid, key, pv);
                                merged.push(MergeUndo::Property(eid, key.clone()));
                            }
                        }
                    }
                }

                // Same reason as above: through the store, so `label_index`
                // learns about a label a deduped node did not already carry.
                //
                // A label the store refuses -- one that would give a UNIQUE key a
                // second holder (#1590) -- refuses the import: the node would
                // otherwise arrive short of a label, and the import report success
                // (#1604).
                for label in &snap_node.labels {
                    let label = Label::new(label.as_str());
                    let had = store
                        .get_node(eid)
                        .is_some_and(|n| n.labels.contains(&label));
                    store
                        .add_label_to_node("default", eid, label.clone())
                        .map_err(|e| {
                            format!(
                                "snapshot node {} merged into node {}: label :{} refused: {e}",
                                snap_node.id,
                                eid.as_u64(),
                                label.as_str()
                            )
                        })?;
                    if !had {
                        record.labels_added.push(label.as_str().to_string());
                        merged.push(MergeUndo::Label(eid, label));
                    }
                }
                if provenance {
                    // Sorted, so the record does not depend on the order a
                    // snapshot format hands properties and labels over: v2
                    // and v3 give them in different orders, and the same
                    // merge must leave the same record.
                    record.labels.sort();
                    record.labels_added.sort();
                    record.properties_added.sort();
                    record.properties_shared.sort();
                    let list = merge_records.entry(eid).or_default();
                    absorbed.insert(snap_node.id, (eid, list.len()));
                    list.push(record);
                }

                // Track labels
                for label in &snap_node.labels {
                    imported_labels.insert(label.clone());
                }
                continue; // Skip node creation (but properties are merged)
            }

            // --- Create new node ---
            if use_stubs {
                // v2: use lightweight stubs + column properties
                // Every label at once, through the store, because
                // `Node::add_label` writes to the struct and not to
                // `label_index`. Adding the second and later labels that way
                // left them on the node and invisible to `MATCH (n:Label)`:
                // after a round trip a `:Person:Employee` node was findable
                // by exactly one of its labels, and **which one was
                // arbitrary** -- the snapshot's label order comes from a
                // HashSet. `create_node_with_labels` indexes all of them.
                store.admit_node()?;
                let new_id = store.create_node_with_labels(
                    snap_node.labels.iter().map(|l| Label::new(l.as_str())),
                );
                created_nodes.push(new_id);
                if let Some(node) = store.get_node_mut(new_id) {
                    // Restore the timestamps the snapshot carries (#1124).
                    //
                    // Zero means the snapshot predates the fields. `create_node_stub`
                    // left the node at zero too, so "keep whatever it has" was the
                    // same thing as "zero"; `create_node_with_labels` stamps `now`,
                    // so the node has to be zeroed explicitly or an old file's nodes
                    // come back claiming to have been created at import time.
                    // `a_snapshot_without_the_fields_still_imports` caught exactly
                    // that.
                    node.created_at = snap_node.created_at;
                    node.updated_at = snap_node.updated_at;
                }
                // Every property reaches the ColumnStore, whatever its type.
                //
                // This used to route `String`/`Integer`/`Float`/`Boolean` to the
                // column and everything else to the row map alone, from when the
                // column had no representation for the rest. `Column::Other`
                // holds every variant now (#545), so the split left arrays, maps
                // and temporals readable only through the row fallback — a
                // snapshot round trip returned `Null` from the column for them
                // while the row still had the value.
                //
                // Queries were unaffected, because `resolve_property` reads the
                // column and falls back to the row. That fallback is exactly the
                // copy #545 proposes to delete, so this had to be true before
                // that becomes safe.
                // Register in dedup index.
                for &key in dedup_keys {
                    for property in dedup_properties(key, snap_labels) {
                        let Some(json_val) = snap_node.props.get(property) else { continue };
                        let val_str = match json_val {
                            serde_json::Value::String(s) => normalize_dedup(s),
                            serde_json::Value::Number(n) => n.to_string(),
                            _ => continue,
                        };
                        for label in snap_labels {
                            dedup_index.insert(
                                (label.clone(), key.to_string(), val_str.clone()),
                                new_id,
                            );
                        }
                    }
                }
                // Registered before the properties below take the values
                // by move.
                //
                // By value: the record is dropped after this, so decoding
                // from a borrow copied every string only to free the original
                // (#329). Every value moves straight into its column.
                //
                // The non-scalars were written to the row as well, for MVCC and
                // the persistence encoder. Both read the merged view now
                // (`node_materialized`, `get_node_at_version`), so the row copy
                // was a second one nothing needed (#2000).
                for (key, json_val) in snap_node.props {
                    store.set_column_property(new_id, &key, codec::json_into_property(json_val));
                }
                id_remap.insert(snap_node.id, new_id);
            } else {
                // v1: use full create_node with HashMap properties
                store.admit_node()?;
                let new_id = store.create_node_with_labels(
                    snap_node.labels.iter().map(|l| Label::new(l.as_str())),
                );
                created_nodes.push(new_id);
                // Into the column, as the v2 path does: the row is no copy any
                // store write keeps (#2000).
                for (key, json_val) in &snap_node.props {
                    store.set_column_property(new_id, key, json_to_property(json_val));
                }
                // Register in dedup index
                for &key in dedup_keys {
                    for property in dedup_properties(key, snap_labels) {
                        let Some(pv) = store.node_property(new_id, property) else {
                            continue;
                        };
                        let val_str = match pv {
                            PropertyValue::String(s) => normalize_dedup(&s),
                            PropertyValue::Integer(i) => i.to_string(),
                            _ => continue,
                        };
                        for label in snap_labels {
                            dedup_index.insert(
                                (label.clone(), key.to_string(), val_str.clone()),
                                new_id,
                            );
                        }
                    }
                }
                id_remap.insert(snap_node.id, new_id);
            }

            // Track labels. Looked up before inserting: a load has a handful
            // of labels and millions of nodes, and `insert` takes an owned
            // key, so inserting unconditionally copied the label on every
            // node to find it already there (#329).
            for label in &snap_node.labels {
                if !imported_labels.contains(label) {
                    imported_labels.insert(label.clone());
                }
            }

            imported_node_count += 1;
        } else if let ParsedRecord::Hierarchy(decl) = record {
            // Hierarchy index declaration (ADR-035). Deferred until nodes and edges are
            // in, because building the poset reads the covering relation we are still
            // importing.
            hierarchy_decls.push(decl);
        } else if let ParsedRecord::Edge(mut snap_edge) = record {
            let new_src = id_remap.get(&snap_edge.src).ok_or_else(|| {
                format!(
                    "edge references unknown source node ID {}",
                    snap_edge.src
                )
            })?;
            let new_tgt = id_remap.get(&snap_edge.tgt).ok_or_else(|| {
                format!(
                    "edge references unknown target node ID {}",
                    snap_edge.tgt
                )
            })?;

            // Ordinary multigraph writes are unchanged. Only endpoints reused
            // through entity deduplication can manufacture merge duplicates.
            if merged_targets.contains(new_src) && merged_targets.contains(new_tgt) {
                if indexed_edge_sources.insert(*new_src) {
                    for edge in store.get_outgoing_edges(*new_src) {
                        if merged_targets.contains(&edge.target) {
                            let unpropertied = store.edge_properties_merged(edge.id).is_empty();
                            merge_edge_index.entry((*new_src, edge.target, edge.edge_type.as_str().to_string()))
                                .and_modify(|empty| *empty |= unpropertied).or_insert(unpropertied);
                        }
                    }
                }
                if let Some(&has_unpropertied) = merge_edge_index.get(&(*new_src, *new_tgt, snap_edge.edge_type.clone())) {
                    let collapse = match merge_edges {
                        MergeEdges::Never => false,
                        MergeEdges::Always => true,
                        MergeEdges::Unpropertied => snap_edge.props.is_empty() && has_unpropertied,
                    };
                    if collapse {
                        edges_deduplicated += 1;
                        // Kept on the record of the end that was absorbed,
                        // so an un-merge can create the edge again.
                        let src_end = absorbed.get(&snap_edge.src).copied();
                        let (end, other, outgoing) = match src_end {
                            Some(at) => (Some(at), *new_tgt, true),
                            None => (absorbed.get(&snap_edge.tgt).copied(), *new_src, false),
                        };
                        if let Some((node, i)) = end {
                            if let Some(r) = merge_records.get_mut(&node).and_then(|l| l.get_mut(i)) {
                                r.edges_collapsed.push(unmerge::CollapsedEdge {
                                    edge_type: snap_edge.edge_type.clone(),
                                    other: other.as_u64(),
                                    outgoing,
                                    properties: snap_edge.props.clone().into_iter().collect(),
                                });
                            }
                        }
                        continue;
                    }
                    parallel_edges_kept += 1;
                }
            }

            let unpropertied = snap_edge.props.is_empty();
            let new_edge = if use_stubs && unpropertied {
                // v2: use lightweight stub (adjacency-only, no Edge object)
                store.create_edge_stub(*new_src, *new_tgt, snap_edge.edge_type.as_str())?
            } else {
                // v1 or edge with properties: use full create_edge. The
                // properties by value, as for nodes (#329).
                let mut props = crate::graph::property::PropertyMap::new();
                for (key, json_val) in std::mem::take(&mut snap_edge.props) {
                    props.insert(key, codec::json_into_property(json_val));
                }

                if props.is_empty() {
                    store.create_edge(*new_src, *new_tgt, snap_edge.edge_type.as_str())?
                } else {
                    store.create_edge_with_properties(
                        *new_src,
                        *new_tgt,
                        snap_edge.edge_type.as_str(),
                        props,
                    )?
                }
            };
            // Which ends came through an absorbed node, on that node's record.
            // Skipped when nothing merged: a plain import pays nothing per
            // edge for merge records (PERF-18 instruction counts).
            if !absorbed.is_empty() {
                let src_end = absorbed.get(&snap_edge.src).copied();
                let tgt_end = absorbed.get(&snap_edge.tgt).copied();
                let edge_type = snap_edge.edge_type.as_str();
                if src_end.is_some() && src_end == tgt_end {
                    note_edge(&mut merge_records, src_end, new_edge, "both", edge_type);
                } else {
                    note_edge(&mut merge_records, src_end, new_edge, "src", edge_type);
                    note_edge(&mut merge_records, tgt_end, new_edge, "tgt", edge_type);
                }
            }

            // Looked up before inserting, for the reason given for labels.
            if !imported_edge_types.contains(&snap_edge.edge_type) {
                imported_edge_types.insert(snap_edge.edge_type.clone());
            }
            if indexed_edge_sources.contains(new_src) && merged_targets.contains(new_tgt) {
                merge_edge_index.entry((*new_src, *new_tgt, snap_edge.edge_type.clone()))
                    .and_modify(|empty| *empty |= unpropertied)
                    .or_insert(unpropertied);
            }
            imported_edge_count += 1;
        } else if let ParsedRecord::Catalog(catalog) = record {
            // Index catalog (#1506). Deferred like the hierarchy declarations:
            // every definition is built from the rows, so it has to wait for
            // them. `parse_record` checks for it after nodes and edges so a
            // property that happens to be spelled `"t":"i"` cannot divert one
            // of those.
            index_catalog
                .get_or_insert_with(|| SnapshotIndexCatalog {
                    t: "i".to_string(),
                    definitions: Vec::new(),
                })
                .definitions
                .extend(catalog.definitions);
        }
        // Skip unrecognized lines
    }

    // The merge records, appended to whatever an earlier import left.
    let mut recorded: Vec<(NodeId, Vec<unmerge::MergeRecord>)> = merge_records.into_iter().collect();
    recorded.sort_by_key(|(id, _)| *id);
    for (id, records) in recorded {
        let before = store.node_property(id, unmerge::MERGE_PROVENANCE_KEY);
        let mut list = match &before {
            Some(PropertyValue::Array(items)) => items.clone(),
            _ => Vec::new(),
        };
        for r in &records {
            list.push(PropertyValue::String(serde_json::to_string(r)?));
        }
        // Through `set_node_property`, not the column alone: a list lives in
        // the row too, and the row is what persistence writes.
        store.set_node_property("default", id, unmerge::MERGE_PROVENANCE_KEY, PropertyValue::Array(list))?;
        merged.push(match before {
            Some(old) => MergeUndo::Value(id, unmerge::MERGE_PROVENANCE_KEY.to_string(), old),
            None => MergeUndo::Property(id, unmerge::MERGE_PROVENANCE_KEY.to_string()),
        });
    }

    // Everything the stub inserts skipped: CSR compaction, the edge-type index,
    // the catalog's triple statistics, and the HNSW vector index. Kept as one
    // call because taking half of this list is exactly how the edge-type index
    // and then the catalog each came to be missing after import -- both times
    // leaving data that was entirely correct and a planner that was not.
    if let Some(p) = phases.as_deref_mut() {
        p.read_decompress = records.read;
        p.parse = records.parse;
    }
    let finishing = std::time::Instant::now();
    if imported_node_count > 0 || imported_edge_count > 0 {
        store.finish_bulk_load();
    }
    if let Some(p) = phases.as_deref_mut() {
        p.finish_bulk_load = finishing.elapsed();
    }
    let indexing = std::time::Instant::now();

    // Derived merge shape, and the bound that would have caught #1808.
    let merge_groups = merge_group_sizes.len() as u64;
    // Group size counts the node that first claimed the value, so a duplicate
    // pair is 2.
    let largest_merge_group = merge_group_sizes.values().copied().max().map_or(0, |m| m + 1);
    let mut merges_by_key_sorted: Vec<(String, u64)> = merges_by_key.into_iter().collect();
    merges_by_key_sorted.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let mut property_conflicts_by_key: Vec<(String, u64)> = property_conflicts.into_iter().collect();
    property_conflicts_by_key.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let dedup_keys_unused: Vec<UnusedDedupKey> = dedup_keys
        .iter()
        .filter(|key| !merges_by_key_sorted.iter().any(|(k, _)| k == *key))
        .map(|key| UnusedDedupKey {
            key: key.to_string(),
            incoming_nodes_with_key: dedup_key_carriers.get(key).copied().unwrap_or(0),
        })
        .collect();
    // Printed whether or not anything merged: a load where every key is dead
    // is the one that most needs to say so (#1948).
    if !dedup_keys_unused.is_empty() {
        let unused = dedup_keys_unused
            .iter()
            .map(|u| match u.incoming_nodes_with_key {
                0 => format!("{} (on no incoming node)", u.key),
                n => format!("{} (on {n} incoming nodes, none matched)", u.key),
            })
            .collect::<Vec<_>>()
            .join(", ");
        eprintln!(
            "[dedup] keys that merged nothing: {unused}. A key on no incoming node is a typo, \
             an absent property or a label the rule does not name; one that never matched may \
             be spelled differently in the existing data (alias it: `cui=umls_cui`)."
        );
    }

    if merged_node_count > 0 {
        // Not "duplicate nodes": that is the claim under test. A merge means two
        // records shared a dedup value, which is only the same thing when the key
        // is an entity identifier.
        let incoming = imported_node_count + merged_node_count;
        let lost_pct = if incoming > 0 {
            (merged_node_count as f64 / incoming as f64) * 100.0
        } else {
            0.0
        };
        let by_key = merges_by_key_sorted
            .iter()
            .map(|(k, n)| format!("{k}={n}"))
            .collect::<Vec<_>>()
            .join(" ");
        eprintln!(
            "[dedup] merged {merged_node_count} of {incoming} incoming nodes ({lost_pct:.1}%)              into {merge_groups} group(s); largest group {largest_merge_group}; by key: {by_key}"
        );
        // A source losing most of its nodes to a merge is far more likely to be a
        // bad key than a well-deduplicated corpus. Passing `symbol` alongside 13
        // identifier keys took UniProt from 618,093 proteins to 143,003 and
        // reported it as a bigger success than the identifier-only run (#1808).
        // Warn rather than refuse: an import is not the place to overrule a
        // caller, and some corpora legitimately overlap heavily.
        const SUSPECT_MERGE_FRACTION: f64 = 20.0;
        if lost_pct > SUSPECT_MERGE_FRACTION {
            let worst = merges_by_key_sorted
                .first()
                .map(|(k, n)| format!("'{k}' ({n} merges)"))
                .unwrap_or_else(|| "unknown".to_string());
            eprintln!(
                "[dedup] WARNING: {lost_pct:.1}% of this source merged away, above the                  {SUSPECT_MERGE_FRACTION:.0}% a well-identified corpus would show. Most merges                  came from {worst}. If that key is not an entity identifier -- a gene symbol, a                  display name -- it is collapsing distinct entities, and a larger merge count is                  the symptom, not the result. Re-run with identifier keys only to compare."
            );
        }
        // Which source's value survived depends on the order the sources
        // were imported in; this says how often that mattered (#1951).
        if !property_conflicts_by_key.is_empty() {
            let by_key = property_conflicts_by_key
                .iter()
                .map(|(k, n)| format!("{k}={n}"))
                .collect::<Vec<_>>()
                .join(" ");
            eprintln!(
                "[dedup] property conflicts (existing value kept, incoming dropped): {by_key}"
            );
        }
        if largest_merge_group > 2 {
            eprintln!(
                "[dedup] note: largest group collapsed {largest_merge_group} records into one                  node. An entity identifier normally merges pairs; a group this size means one                  value is shared by {largest_merge_group} records."
            );
        }
    }

    let mut labels: Vec<String> = imported_labels.into_iter().collect();
    labels.sort();
    let mut edge_types: Vec<String> = imported_edge_types.into_iter().collect();
    edge_types.sort();

    // Rebuild hierarchy indexes from their declarations, now that the covering relation
    // exists. A hierarchy that declines on the imported data is registered with its
    // diagnostic rather than dropped; a hierarchy over a cycle is skipped with a warning,
    // because refusing the whole import over one bad declaration would be the wrong
    // trade — the graph itself is fine.
    let mut hierarchy_count: u64 = 0;
    if !hierarchy_decls.is_empty() {
        let mgr = std::sync::Arc::clone(&store.hierarchy_index);
        for decl in hierarchy_decls {
            let mut spec = crate::index::hierarchy::HierarchySpec::new(
                decl.name.clone(),
                decl.edge_types
                    .iter()
                    .map(|t| crate::graph::types::EdgeType::new(t.as_str()))
                    .collect(),
            );
            spec.reverse = decl.reverse;
            if let Some(prop) = &decl.measure_property {
                let ops: Vec<crate::index::hierarchy::RollupOp> = decl
                    .ops
                    .iter()
                    .filter_map(|o| crate::index::hierarchy::RollupOp::parse(o))
                    .collect();
                spec = spec.with_measure(
                    decl.measure_label
                        .as_ref()
                        .map(|l| crate::graph::types::Label::new(l.as_str())),
                    prop.clone(),
                    if ops.is_empty() {
                        vec![crate::index::hierarchy::RollupOp::Sum]
                    } else {
                        ops
                    },
                );
            }
            match mgr.create(store, spec) {
                Ok(_) => hierarchy_count += 1,
                Err(e) => eprintln!(
                    "[hierarchy] skipped index '{}' from snapshot: {}",
                    decl.name, e
                ),
            }
        }
        // New to this data directory, so persisted with the next write (#2254).
        if hierarchy_count > 0 {
            store.mark_index_catalog_changed();
        }
    }

    // Re-declare the snapshot's indexes (#1506), after the rows so each one is
    // built from what was imported plus whatever the target already held.
    // Declaring and rebuilding rather than trusting contents in the file: the
    // file has none, so the index cannot disagree with the rows.
    let mut index_conflicts: u64 = 0;
    let indexes = match index_catalog {
        None => None,
        Some(snap) => {
            let existing = store.index_catalog().definitions;
            let mut accepted = crate::index::catalog::IndexCatalog::default();
            // A vector index's HNSW parameters live in a `VectorParams` record
            // that is written only when they are not the defaults (#1971), so
            // two catalogs can declare the same `Vector` and still build it
            // differently. Compare the parameters each side would build with,
            // and skip a vector index's parameters along with the index.
            let ours = effective_vector_params(&existing);
            let theirs = effective_vector_params(&snap.definitions);
            let skipped_vectors: std::collections::HashSet<(String, String)> = snap
                .definitions
                .iter()
                .filter_map(|def| match def {
                    crate::index::catalog::IndexDefinition::Vector { label, property, .. } => {
                        let key = (label.clone(), property.clone());
                        let differs = ours
                            .get(&key)
                            .is_some_and(|o| Some(o) != theirs.get(&key));
                        (differs || conflicting_definition(&existing, def).is_some())
                            .then_some(key)
                    }
                    _ => None,
                })
                .collect();
            for def in snap.definitions {
                if let Some(key) = vector_key(&def).filter(|k| skipped_vectors.contains(k)) {
                    // Counted once per index, on its `Vector` record.
                    if matches!(def, crate::index::catalog::IndexDefinition::Vector { .. }) {
                        eprintln!(
                            "[snapshot] kept the target's vector index on {}.{} ({}); \
                             skipped the snapshot's ({})",
                            key.0,
                            key.1,
                            ours.get(&key).map_or("absent".to_string(), describe_vector_params),
                            theirs.get(&key).map_or("absent".to_string(), describe_vector_params),
                        );
                        index_conflicts += 1;
                    }
                } else if let Some(theirs) = conflicting_definition(&existing, &def) {
                    eprintln!(
                        "[snapshot] kept the target's index {:?}; skipped the snapshot's {:?}",
                        theirs, def
                    );
                    index_conflicts += 1;
                } else if !accepted.definitions.contains(&def) {
                    accepted.definitions.push(def);
                }
            }
            if accepted.is_empty() {
                // Not a call with an empty catalog: `restore_index_catalog`
                // clears the dirty flag, which would drop a DDL change the
                // target had not persisted yet.
                Some(crate::index::catalog::RestoredIndexes::default())
            } else {
                let restored = store.restore_index_catalog(&accepted);
                // `restore_index_catalog` clears the dirty flag because on boot
                // the definitions were just read from disk. Here they came from
                // a file, so they are new to this data directory and must be
                // persisted.
                store.mark_index_catalog_changed();
                Some(restored)
            }
        }
    };

    // Where this data came from travels with it, so the next export says so
    // (#1911). Recorded last, once nothing else in the import can change the
    // graph: the store compares against this point to tell whether the data
    // still is what the sources describe.
    // A snapshot whose export already flagged its sources as possibly stale
    // stays flagged: importing it does not make it match them again.
    if !header.sources.is_empty() {
        let incoming_stale = header
            .dropped
            .iter()
            .any(|d| d.what == "sources_may_be_stale");
        store.record_snapshot_sources(
            header.sources.clone(),
            earlier_sources_current,
            incoming_stale,
        );
    }

    for convention in &header.structures {
        store.structure_registry.upsert(convention.clone());
    }

    // The header's style replaces the graph's, and a header without one
    // clears it (#2029), the same rule as the catalog in #2026: a style left
    // from the previous snapshot would draw this one's labels.
    let mut schema_labels: Vec<String> = store
        .all_labels()
        .into_iter()
        .map(|l| l.as_str().to_string())
        .collect();
    let schema_edge_types: Vec<String> = store
        .all_edge_types()
        .into_iter()
        .map(|t| t.as_str().to_string())
        .collect();
    schema_labels.sort_unstable();
    let (icon_style, icons) = crate::snapshot::icons::IconStyle::for_import(
        header.icons.as_ref(),
        &schema_labels,
        &schema_edge_types,
    );
    let icon_source = if icon_style.is_some() {
        "header"
    } else {
        "none"
    };
    store.set_icon_style(icon_style, icon_source);

    if let Some(p) = phases {
        p.indexes = indexing.elapsed();
        p.total = started.elapsed();
        let covered = p.read_decompress + p.parse + p.nodes + p.edges + p.finish_bulk_load + p.indexes;
        p.other = p.total.saturating_sub(covered);
    }

    Ok(ImportStats {
        node_count: imported_node_count,
        edge_count: imported_edge_count,
        merged_count: merged_node_count,
        merges_refused_conflicting,
        edges_deduplicated,
        parallel_edges_kept,
        merge_groups,
        largest_merge_group,
        merges_by_key: merges_by_key_sorted,
        property_conflicts_by_key,
        property_conflict_samples,
        dedup_keys_unused,
        labels,
        edge_types,
        hierarchy_count,
        indexes,
        index_conflicts,
        icons: Box::new(icons),
    })
}

/// How many conflicts per key [`ImportStats::property_conflict_samples`]
/// keeps (#1951).
pub const PROPERTY_CONFLICT_SAMPLES: usize = 5;

/// Whether a merge's existing and incoming values are the same value: strings
/// as the dedup lookup compares them, numbers by value, anything else exactly
/// (#1951).
fn same_merged_value(kept: &serde_json::Value, incoming: &serde_json::Value) -> bool {
    use serde_json::Value as J;
    match (kept, incoming) {
        (J::String(a), J::String(b)) => a.trim().to_lowercase() == b.trim().to_lowercase(),
        (J::Number(a), J::Number(b)) => match (a.as_i64(), b.as_i64()) {
            (Some(x), Some(y)) => x == y,
            _ => a.as_f64() == b.as_f64(),
        },
        _ => kept == incoming,
    }
}

/// A value as a conflict sample shows it. Long strings are cut, so a sample
/// stays small whatever the property holds.
fn sample_value(value: serde_json::Value) -> serde_json::Value {
    const MAX_CHARS: usize = 200;
    match value {
        serde_json::Value::String(s) if s.chars().count() > MAX_CHARS => {
            serde_json::Value::String(format!("{}…", s.chars().take(MAX_CHARS).collect::<String>()))
        }
        other => other,
    }
}

/// The `(label, property)` a vector index or its parameters are declared on.
fn vector_key(def: &crate::index::catalog::IndexDefinition) -> Option<(String, String)> {
    use crate::index::catalog::IndexDefinition as D;
    match def {
        D::Vector { label, property, .. }
        | D::VectorParams { label, property, .. }
        | D::VectorKind { label, property, .. } => Some((label.clone(), property.clone())),
        _ => None,
    }
}

/// The HNSW parameters and the kind (#1975) each declared vector index is
/// built with. An index with no `VectorParams` record has the default
/// parameters, and one with no `VectorKind` record is HNSW, which is why
/// those records are not written for them (#1971).
fn effective_vector_params(
    defs: &[crate::index::catalog::IndexDefinition],
) -> std::collections::HashMap<(String, String), (crate::vector::HnswParams, crate::vector::IndexKind)> {
    use crate::index::catalog::IndexDefinition as D;
    let mut out: std::collections::HashMap<_, (crate::vector::HnswParams, crate::vector::IndexKind)> =
        std::collections::HashMap::new();
    for def in defs {
        if let D::Vector { label, property, .. } = def {
            out.entry((label.clone(), property.clone()))
                .or_insert_with(Default::default);
        }
    }
    for def in defs {
        match def {
            D::VectorParams { label, property, m, ef_construction, ef } => {
                if let Some(p) = out.get_mut(&(label.clone(), property.clone())) {
                    p.0 = crate::vector::HnswParams { m: *m, ef_construction: *ef_construction, ef: *ef };
                }
            }
            D::VectorKind { label, property, kind } => {
                if let Some(p) = out.get_mut(&(label.clone(), property.clone())) {
                    p.1 = *kind;
                }
            }
            _ => {}
        }
    }
    out
}

/// How a conflict message names a vector index's build parameters.
fn describe_vector_params(
    (params, kind): &(crate::vector::HnswParams, crate::vector::IndexKind),
) -> String {
    match kind {
        crate::vector::IndexKind::Hnsw => params.to_string(),
        crate::vector::IndexKind::Ivf(p) => format!("kind=ivf, nlist={:?}, nprobe={:?}", p.nlist, p.nprobe),
    }
}

/// The target's definition that `incoming` would silently replace, if any.
///
/// Identical definitions are not conflicts: re-declaring one rebuilds it over
/// every row, including the ones just imported. Property indexes and unique
/// constraints have no parameters beyond their key, so they never conflict.
fn conflicting_definition<'a>(
    existing: &'a [crate::index::catalog::IndexDefinition],
    incoming: &crate::index::catalog::IndexDefinition,
) -> Option<&'a crate::index::catalog::IndexDefinition> {
    use crate::index::catalog::IndexDefinition as D;
    existing.iter().find(|ours| {
        if *ours == incoming {
            return false;
        }
        match (ours, incoming) {
            (D::FullText { name: a, .. }, D::FullText { name: b, .. }) => a == b,
            (
                D::Vector { name: na, label: la, property: pa, .. },
                D::Vector { name: nb, label: lb, property: pb, .. },
            ) => {
                (la == lb && pa == pb)
                    || (na.is_some() && na == nb)
            }
            // Other HNSW parameters for the same index (#1971).
            (
                D::VectorParams { label: la, property: pa, .. },
                D::VectorParams { label: lb, property: pb, .. },
            ) => la == lb && pa == pb,
            // Another kind for the same index (#1975).
            (
                D::VectorKind { label: la, property: pa, .. },
                D::VectorKind { label: lb, property: pb, .. },
            ) => la == lb && pa == pb,
            // Another retention rule for the same label (#2217).
            (D::Retention { label: a, .. }, D::Retention { label: b, .. }) => a == b,
            // Another definition of the same named subgraph (#337).
            (D::Subgraph { name: a, .. }, D::Subgraph { name: b, .. }) => a == b,
            _ => false,
        }
    })
}

#[cfg(test)]
mod tests {
    /// `bytes_written` is the size of what the export wrote (#2092). It was a
    /// literal 0 before, whatever the graph held.
    #[test]
    fn export_reports_the_bytes_it_wrote() {
        let mut store = GraphStore::new();
        for i in 0..50 {
            let id = store.create_node("Item");
            store
                .set_node_property("default", id, "name", PropertyValue::String(format!("item-{i}")))
                .unwrap();
        }
        let mut out = Vec::new();
        let stats = export_tenant(&store, &mut out).unwrap();
        assert!(!out.is_empty());
        assert_eq!(stats.bytes_written, out.len() as u64);

        // And it changes with what is written: a larger graph, more bytes.
        for _ in 0..500 {
            store.create_node("Item");
        }
        let mut bigger = Vec::new();
        let stats = export_tenant(&store, &mut bigger).unwrap();
        assert_eq!(stats.bytes_written, bigger.len() as u64);
        assert!(bigger.len() > out.len());
    }

    #[test]
    fn bounded_lines_reads_lines_as_lines_does() {
        let text = "a\r\nbb\n\nccc";
        let got: Vec<String> = BoundedLines::new(text.as_bytes(), 3)
            .map(Result::unwrap)
            .collect();
        let want: Vec<String> = text.lines().map(str::to_string).collect();
        assert_eq!(got, want);
    }

    #[test]
    fn bounded_lines_refuses_a_line_past_the_limit() {
        let mut lines = BoundedLines::new(std::io::BufReader::with_capacity(2, &b"abc\nabcd\n"[..]), 3);
        assert_eq!(lines.next().unwrap().unwrap(), "abc");
        let err = lines.next().unwrap().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[test]
    fn a_line_with_no_newline_is_refused_not_buffered() {
        // The decompression-bomb shape: a body that inflates to one long line.
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(&vec![b'x'; MAX_LINE_BYTES + 1]).unwrap();
        let data = gz.finish().unwrap();
        let err = peek_header(data.as_slice()).unwrap_err();
        assert!(err.to_string().contains("longer than"), "{err}");
        let mut store = GraphStore::new();
        let err = import_tenant(&mut store, data.as_slice()).unwrap_err();
        assert!(err.to_string().contains("longer than"), "{err}");
    }

    /// A body of every line kind `parse_record` tells apart, long enough
    /// that a batch of 64 or more is parsed on the pool (#329).
    fn mixed_body() -> Vec<String> {
        let mut lines = Vec::new();
        lines.push(r#"{"t":"i","definitions":[]}"#.to_string());
        for i in 0..200u64 {
            lines.push(format!(r#"{{"t":"n","id":{i},"labels":["L"],"props":{{"k":" v{i} "}}}}"#));
            if i % 50 == 0 {
                lines.push(String::new());
                lines.push(r#"{"t":"zz","future":"record"}"#.to_string());
            }
        }
        for i in 0..199u64 {
            lines.push(format!(r#"{{"t":"e","id":{i},"src":{i},"tgt":{},"type":"NEXT","props":{{}}}}"#, i + 1));
        }
        lines
    }

    /// What a record is, and the id it carries, so two parses can be compared.
    fn shape(record: &ParsedRecord) -> String {
        match record {
            ParsedRecord::Empty => "empty".into(),
            ParsedRecord::Unknown => "unknown".into(),
            ParsedRecord::Catalog(_) => "catalog".into(),
            ParsedRecord::Hierarchy(h) => format!("h:{}", h.name),
            ParsedRecord::Node(n) => format!("n:{}", n.id),
            ParsedRecord::Edge(e) => format!("e:{}:{}->{}", e.id, e.src, e.tgt),
            ParsedRecord::Malformed(_) => "malformed".into(),
        }
    }

    fn shapes(lines: &[String], batch: usize) -> Vec<String> {
        let source = lines.iter().cloned().map(Ok);
        ParsedRecords::with_batch(source, batch, usize::MAX)
            .map(|r| shape(&r.unwrap()))
            .collect()
    }

    #[test]
    fn parsed_records_come_out_in_file_order_whatever_the_batch() {
        let lines = mixed_body();
        // One line at a time is the old loop's order.
        let serial = shapes(&lines, 1);
        assert_eq!(serial.len(), lines.len());
        assert_eq!(serial[0], "catalog");
        assert_eq!(serial.iter().filter(|s| *s == "empty").count(), 4);
        assert_eq!(serial.iter().filter(|s| *s == "unknown").count(), 4);
        for batch in [2, 7, 63, 64, 65, 128, IMPORT_BATCH_LINES] {
            assert_eq!(shapes(&lines, batch), serial, "batch of {batch}");
        }
    }

    #[test]
    fn a_batch_is_cut_at_its_byte_budget() {
        let lines = mixed_body();
        let source = lines.iter().cloned().map(Ok);
        // A budget smaller than any line: every batch holds one line, and
        // nothing is lost or reordered by cutting there.
        let got: Vec<String> = ParsedRecords::with_batch(source, IMPORT_BATCH_LINES, 1)
            .map(|r| shape(&r.unwrap()))
            .collect();
        assert_eq!(got, shapes(&lines, 1));
    }

    #[test]
    fn a_malformed_line_is_reported_at_its_own_position() {
        let mut lines = mixed_body();
        // Claims to be a node, is not one. Deep enough into a parallel batch
        // that later lines of the same batch parse before it is reported.
        lines.insert(100, r#"{"t":"n","id":"not a number"}"#.to_string());
        let mut without = lines.clone();
        without.remove(100);
        let want = shapes(&without, 1);
        // 128: inside the first batch. 64: inside the second, after a whole
        // batch has been parsed and handed out. 1: the old line-at-a-time loop.
        for batch in [1, 64, 128] {
            let source = lines.iter().cloned().map(Ok);
            let got: Vec<String> = ParsedRecords::with_batch(source, batch, usize::MAX)
                .map(|r| shape(&r.unwrap()))
                .collect();
            assert_eq!(got[100], "malformed", "batch of {batch}");
            assert_eq!(got[..100], want[..100], "batch of {batch}");
            assert_eq!(got[101..], want[100..], "batch of {batch}");
        }
    }

    #[test]
    fn a_read_error_follows_every_line_read_before_it() {
        let lines = mixed_body();
        let mut source: Vec<std::io::Result<String>> = lines[..70].iter().cloned().map(Ok).collect();
        source.push(Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "torn")));
        // Lines after the failure must not be read at all.
        source.extend(lines[70..].iter().cloned().map(Ok));
        let mut records = ParsedRecords::with_batch(source.into_iter(), 128, usize::MAX);
        let want = shapes(&lines[..70], 1);
        for (i, expected) in want.iter().enumerate() {
            let got = records.next().unwrap().unwrap_or_else(|e| panic!("line {i}: {e}"));
            assert_eq!(&shape(&got), expected, "line {i}");
        }
        match records.next() {
            Some(Err(err)) => assert_eq!(err.to_string(), "torn"),
            Some(Ok(r)) => panic!("expected the read error, got {}", shape(&r)),
            None => panic!("expected the read error, got the end"),
        }
        assert!(records.next().is_none());
    }

    /// A malformed node line in the second parse batch fails the import with
    /// the error that parsing that one line gives, as the serial loop did;
    /// the same file without it loads every node (#329).
    #[test]
    fn a_malformed_body_line_in_a_later_batch_fails_the_import() {
        let n = IMPORT_BATCH_LINES + 200;
        let header = format!(
            r#"{{"format":"sgsnap","version":2,"tenant":"default","node_count":{n},"edge_count":0,"labels":["L"],"edge_types":[],"created_at":"","samyama_version":""}}"#
        );
        let mut lines = vec![header];
        for i in 0..n as u64 {
            lines.push(format!(r#"{{"t":"n","id":{i},"labels":["L"],"props":{{}}}}"#));
        }
        let gz = |lines: &[String]| {
            let mut gz = GzEncoder::new(Vec::new(), Compression::default());
            gz.write_all(lines.join("\n").as_bytes()).unwrap();
            gz.finish().unwrap()
        };

        // Body line IMPORT_BATCH_LINES + 100 opens no batch and ends none.
        let bad = r#"{"t":"n","id":"bad"}"#;
        let want = serde_json::from_str::<SnapshotNode>(bad).unwrap_err().to_string();
        let mut broken = lines.clone();
        broken.insert(1 + IMPORT_BATCH_LINES + 100, bad.to_string());
        let mut store = GraphStore::new();
        let err = import_tenant(&mut store, gz(&broken).as_slice())
            .expect_err("a malformed node line must fail the import");
        assert!(err.to_string().contains(&want), "got {err}, want {want}");

        let mut store = GraphStore::new();
        let stats = import_tenant(&mut store, gz(&lines).as_slice()).unwrap();
        assert_eq!(stats.node_count, n as u64);
        assert_eq!(store.node_count(), n);
    }

    /// A graph larger than one parse batch round-trips record for record:
    /// ids remapped across batch boundaries, edges wired to the right nodes,
    /// and properties -- now decoded by value -- exactly as before (#329).
    #[test]
    fn a_snapshot_larger_than_one_batch_round_trips() {
        let n = IMPORT_BATCH_LINES + 500;
        let mut store = GraphStore::new();
        let mut ids = Vec::with_capacity(n);
        for i in 0..n {
            let id = store.create_node("Item");
            store.set_node_property("default", id, "i", PropertyValue::Integer(i as i64)).unwrap();
            store
                .set_node_property("default", id, "name", PropertyValue::String(format!("item-{i}")))
                .unwrap();
            if i % 1000 == 0 {
                store
                    .set_node_property(
                        "default",
                        id,
                        "tags",
                        PropertyValue::Array(vec![PropertyValue::String(format!("t{i}"))]),
                    )
                    .unwrap();
            }
            ids.push(id);
        }
        for w in ids.windows(2) {
            store.create_edge(w[0], w[1], "NEXT").unwrap();
        }
        let mut props = crate::graph::property::PropertyMap::new();
        props.insert("w".to_string(), PropertyValue::String("heavy".to_string()));
        store.create_edge_with_properties(ids[n - 1], ids[0], "BACK", props).unwrap();

        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();
        let mut back = GraphStore::new();
        let stats = import_tenant(&mut back, Cursor::new(&buf)).unwrap();
        assert_eq!(stats.node_count, n as u64);
        assert_eq!(stats.edge_count, n as u64);
        assert_eq!(back.node_count(), n);
        assert_eq!(back.edge_count(), n);

        // Every node's `i` names it; each NEXT edge must go from i to i + 1.
        let by_i: HashMap<i64, NodeId> = back
            .all_nodes()
            .iter()
            .map(|node| match back.node_property(node.id, "i") {
                Some(PropertyValue::Integer(i)) => (i, node.id),
                other => panic!("node {:?} has i = {other:?}", node.id),
            })
            .collect();
        assert_eq!(by_i.len(), n);
        for i in 0..n as i64 {
            let id = by_i[&i];
            assert_eq!(
                back.node_property(id, "name"),
                Some(PropertyValue::String(format!("item-{i}")))
            );
            let next: Vec<NodeId> = back
                .get_outgoing_edges(id)
                .iter()
                .filter(|e| e.edge_type.as_str() == "NEXT")
                .map(|e| e.target)
                .collect();
            if i + 1 < n as i64 {
                assert_eq!(next, vec![by_i[&(i + 1)]], "NEXT from {i}");
            } else {
                assert!(next.is_empty());
            }
            if i % 1000 == 0 {
                assert_eq!(
                    back.node_property(id, "tags"),
                    Some(PropertyValue::Array(vec![PropertyValue::String(format!("t{i}"))]))
                );
            }
        }
        let backs: Vec<_> = back
            .get_outgoing_edges(by_i[&(n as i64 - 1)])
            .into_iter()
            .filter(|e| e.edge_type.as_str() == "BACK")
            .collect();
        assert_eq!(backs.len(), 1);
        assert_eq!(backs[0].target, by_i[&0]);
        assert_eq!(
            back.edge_properties_merged(backs[0].id).get("w"),
            Some(&PropertyValue::String("heavy".to_string()))
        );
    }

    use super::*;
    use std::io::Cursor;

    /// A hierarchy that survives a snapshot round-trip, measure and all.
    ///
    /// This is the test that defends the columnar-read rule in ADR-035 §5: an imported
    /// graph has nothing in the sparse property map, so a roll-up that read
    /// `node.properties` would come back zero here while every other assertion still
    /// passed. Asserting the *value* after import — not merely the index's existence — is
    /// what makes that failure mode visible.
    #[test]
    fn hierarchy_declaration_survives_round_trip_and_rolls_up_after_import() {
        use crate::graph::types::EdgeType;
        use crate::index::hierarchy::{HierarchySpec, RollupOp, RollupValue};

        let mut store = GraphStore::new();
        let root = store.create_node("Class");
        for i in 1..=4i64 {
            let leaf = store.create_node("Drug");
            store.create_edge(leaf, root, "IS_A").unwrap();
            store
                .get_node_mut(leaf)
                .unwrap()
                .set_property("units", PropertyValue::Integer(i));
        }
        let mgr = std::sync::Arc::clone(&store.hierarchy_index);
        mgr.create(
            &store,
            HierarchySpec::new("atc", vec![EdgeType::new("IS_A")]).with_measure(
                None,
                "units",
                vec![RollupOp::Sum, RollupOp::Count],
            ),
        )
        .unwrap();

        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();

        let mut restored = GraphStore::new();
        let stats = import_tenant(&mut restored, Cursor::new(buf)).unwrap();
        assert_eq!(stats.hierarchy_count, 1, "declaration must survive the round trip");

        let entry = restored.hierarchy_index.get("atc").expect("index rebuilt on import");
        let guard = entry.read().unwrap();
        assert!(guard.usable(), "a freshly rebuilt index is not stale");
        let idx = guard.index.as_ref().unwrap();

        // Node ids are remapped on import, so find the root by its subtree size.
        let root_idx = (0..idx.poset().n() as u32)
            .find(|&i| idx.descendant_count(i) == 5)
            .expect("the root subsumes all five nodes");
        assert_eq!(idx.rollup(root_idx, RollupOp::Sum), Some(RollupValue::Int(10)));
        assert_eq!(idx.rollup(root_idx, RollupOp::Count), Some(RollupValue::Int(5)));
    }

    /// The direction and the measure's label cross an export and import (#2254).
    /// Both used to be written as `false` and `None` whatever was declared, so a
    /// `()<-[:HAS_CHILD]-()` hierarchy came back covering the inverted relation.
    #[test]
    fn a_reversed_hierarchy_keeps_its_direction_and_measure_label() {
        use crate::graph::types::{EdgeType, Label};
        use crate::index::hierarchy::{HierarchySpec, RollupOp};

        let mut store = GraphStore::new();
        let root = store.create_node("Class");
        let kid = store.create_node("Class");
        store.create_edge(root, kid, "HAS_CHILD").unwrap();
        let mut spec = HierarchySpec::new("h", vec![EdgeType::new("HAS_CHILD")]).with_measure(
            Some(Label::new("Class")),
            "units",
            vec![RollupOp::Sum],
        );
        spec.reverse = true;
        let mgr = std::sync::Arc::clone(&store.hierarchy_index);
        mgr.create(&store, spec.clone()).unwrap();

        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();
        let mut restored = GraphStore::new();
        let stats = import_tenant(&mut restored, Cursor::new(buf)).unwrap();
        assert_eq!(stats.hierarchy_count, 1);
        assert_eq!(restored.hierarchy_index.specs(), vec![spec]);
        assert!(
            restored.index_catalog_is_dirty(),
            "an imported hierarchy is new to this data directory and must be persisted"
        );
    }

    #[test]
    fn snapshot_without_hierarchies_reports_none() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("Person");
        store.create_edge(a, b, "KNOWS").unwrap();
        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();
        let mut restored = GraphStore::new();
        let stats = import_tenant(&mut restored, Cursor::new(buf)).unwrap();
        assert_eq!(stats.hierarchy_count, 0);
    }

    #[test]
    fn test_round_trip_basic() {
        // Create a store with nodes and edges
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        store
            .get_node_mut(a)
            .unwrap()
            .set_property("name", PropertyValue::String("Alice".to_string()));
        store
            .get_node_mut(a)
            .unwrap()
            .set_property("age", PropertyValue::Integer(30));
        let b = store.create_node("Person");
        store
            .get_node_mut(b)
            .unwrap()
            .set_property("name", PropertyValue::String("Bob".to_string()));
        let c = store.create_node("City");
        store
            .get_node_mut(c)
            .unwrap()
            .set_property("name", PropertyValue::String("NYC".to_string()));
        store.create_edge(a, b, "KNOWS").unwrap();
        store.create_edge(a, c, "LIVES_IN").unwrap();

        // Export
        let mut buf = Vec::new();
        let export_stats = export_tenant(&store, &mut buf).unwrap();
        assert_eq!(export_stats.node_count, 3);
        assert_eq!(export_stats.edge_count, 2);

        // Import into fresh store
        let mut store2 = GraphStore::new();
        let import_stats = import_tenant(&mut store2, Cursor::new(&buf)).unwrap();
        assert_eq!(import_stats.node_count, 3);
        assert_eq!(import_stats.edge_count, 2);

        // Verify counts match
        assert_eq!(store2.node_count(), 3);
        assert_eq!(store2.edge_count(), 2);
    }

    #[test]
    fn test_round_trip_properties() {
        let mut store = GraphStore::new();
        let n = store.create_node("Test");
        if let Some(node) = store.get_node_mut(n) {
            node.set_property("str", PropertyValue::String("hello".to_string()));
            node.set_property("int", PropertyValue::Integer(42));
            node.set_property("float", PropertyValue::Float(3.14));
            node.set_property("bool", PropertyValue::Boolean(true));
        }

        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();

        let mut store2 = GraphStore::new();
        import_tenant(&mut store2, Cursor::new(&buf)).unwrap();

        let nodes = store2.all_nodes();
        assert_eq!(nodes.len(), 1);
        let node = nodes[0];
        // v2 stores simple types in ColumnStore, check via node_columns
        let nid = node.id.as_u64() as usize;
        assert_eq!(
            store2.node_columns.get_property(nid, "str"),
            PropertyValue::String("hello".to_string())
        );
        assert_eq!(
            store2.node_columns.get_property(nid, "int"),
            PropertyValue::Integer(42)
        );
        assert_eq!(
            store2.node_columns.get_property(nid, "float"),
            PropertyValue::Float(3.14)
        );
        assert_eq!(
            store2.node_columns.get_property(nid, "bool"),
            PropertyValue::Boolean(true)
        );
    }

    #[test]
    fn test_id_remapping() {
        // Create store with specific node IDs, then import into a non-empty store
        let mut store1 = GraphStore::new();
        let a = store1.create_node("A");
        let b = store1.create_node("B");
        store1.create_edge(a, b, "REL").unwrap();

        let mut buf = Vec::new();
        export_tenant(&store1, &mut buf).unwrap();

        // Import into a store that already has nodes
        let mut store2 = GraphStore::new();
        store2.create_node("Existing"); // Takes ID 0

        let stats = import_tenant(&mut store2, Cursor::new(&buf)).unwrap();
        assert_eq!(stats.node_count, 2);
        assert_eq!(stats.edge_count, 1);
        assert_eq!(store2.node_count(), 3); // 1 existing + 2 imported
        assert_eq!(store2.edge_count(), 1);

        // Verify edge connectivity via adjacency (works for both full and stub edges)
        // Find the two imported nodes (not the "Existing" one)
        let imported: Vec<_> = store2.all_nodes().iter()
            .filter(|n| n.labels.iter().any(|l| l.as_str() == "A" || l.as_str() == "B"))
            .map(|n| n.id)
            .collect();
        assert_eq!(imported.len(), 2, "Should have 2 imported nodes (A, B)");
    }

    #[test]
    fn test_gzip_compression() {
        let mut store = GraphStore::new();
        for i in 0..100 {
            let n = store.create_node("Node");
            store
                .get_node_mut(n)
                .unwrap()
                .set_property("id", PropertyValue::Integer(i));
        }

        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();

        // Verify it's actually gzip (magic bytes 0x1f, 0x8b)
        assert!(buf.len() >= 2);
        assert_eq!(buf[0], 0x1f);
        assert_eq!(buf[1], 0x8b);
    }

    #[test]
    fn test_empty_store_export() {
        let store = GraphStore::new();
        let mut buf = Vec::new();
        let stats = export_tenant(&store, &mut buf).unwrap();
        assert_eq!(stats.node_count, 0);
        assert_eq!(stats.edge_count, 0);

        // Should still import fine
        let mut store2 = GraphStore::new();
        let import_stats = import_tenant(&mut store2, Cursor::new(&buf)).unwrap();
        assert_eq!(import_stats.node_count, 0);
        assert_eq!(import_stats.edge_count, 0);
    }

    #[test]
    fn test_property_to_json_roundtrip() {
        let cases = vec![
            PropertyValue::String("hello".to_string()),
            PropertyValue::Integer(42),
            PropertyValue::Float(3.14),
            PropertyValue::Boolean(true),
            PropertyValue::Null,
        ];
        for pv in cases {
            let json = property_to_json(&pv);
            let back = json_to_property(&json);
            assert_eq!(pv, back);
        }
    }

    #[test]
    fn test_edge_properties_roundtrip() {
        let mut store = GraphStore::new();
        let a = store.create_node("A");
        let b = store.create_node("B");
        let mut props = crate::graph::property::PropertyMap::new();
        props.insert("weight".to_string(), PropertyValue::Float(0.75));
        props.insert("since".to_string(), PropertyValue::Integer(2020));
        store
            .create_edge_with_properties(a, b, "REL", props)
            .unwrap();

        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();

        let mut store2 = GraphStore::new();
        import_tenant(&mut store2, Cursor::new(&buf)).unwrap();

        let edges = store2.all_edges();
        assert_eq!(edges.len(), 1);
        assert_eq!(
            edges[0].get_property("weight"),
            Some(&PropertyValue::Float(0.75))
        );
        assert_eq!(
            edges[0].get_property("since"),
            Some(&PropertyValue::Integer(2020))
        );
    }

    #[test]
    fn test_datetime_property_roundtrip() {
        let mut store = GraphStore::new();
        let n = store.create_node("Test");
        store
            .get_node_mut(n)
            .unwrap()
            .set_property("ts", PropertyValue::DateTime(1710000000000));

        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();

        let mut store2 = GraphStore::new();
        import_tenant(&mut store2, Cursor::new(&buf)).unwrap();

        let nodes = store2.all_nodes();
        assert_eq!(nodes.len(), 1);
        assert_eq!(
            store2.node_property(nodes[0].id, "ts").as_ref(),
            Some(&PropertyValue::DateTime(1710000000000))
        );
    }

    #[test]
    fn test_vector_property_roundtrip() {
        let mut store = GraphStore::new();
        let n = store.create_node("Test");
        store
            .get_node_mut(n)
            .unwrap()
            .set_property("embedding", PropertyValue::Vector(vec![1.0, 2.5, 3.0]));

        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();

        let mut store2 = GraphStore::new();
        import_tenant(&mut store2, Cursor::new(&buf)).unwrap();

        let nodes = store2.all_nodes();
        assert_eq!(nodes.len(), 1);
        assert_eq!(
            store2.node_property(nodes[0].id, "embedding").as_ref(),
            Some(&PropertyValue::Vector(vec![1.0, 2.5, 3.0]))
        );
    }

    #[test]
    fn test_vector_index_populated_after_import() {
        // Regression: snapshot import stored Vector props in node.properties but
        // never called add_vector, so queryNodes returned 0 rows even when the
        // vector index existed. rebuild_vector_index() at import end fixes this.
        use crate::vector::index::DistanceMetric;

        // Source store: vector index + one Problem node with a 4-dim embedding
        let mut src = GraphStore::new();
        src.vector_index
            .create_index("Problem", "embedding", 4, DistanceMetric::Cosine)
            .unwrap();
        let nid = src.create_node("Problem");
        src.get_node_mut(nid)
            .unwrap()
            .set_property("embedding", PropertyValue::Vector(vec![1.0, 0.0, 0.0, 0.0]));
        src.get_node_mut(nid)
            .unwrap()
            .set_property("title", PropertyValue::String("Test Problem".into()));

        // Export to snapshot
        let mut buf = Vec::new();
        export_tenant(&src, &mut buf).unwrap();

        // Import into a fresh store that has the same index pre-registered
        let mut dst = GraphStore::new();
        dst.vector_index
            .create_index("Problem", "embedding", 4, DistanceMetric::Cosine)
            .unwrap();
        let stats = import_tenant(&mut dst, Cursor::new(&buf)).unwrap();
        assert_eq!(stats.node_count, 1);

        // Vector property must be readable (was already working before the fix)
        let nodes = dst.all_nodes();
        assert_eq!(
            dst.node_property(nodes[0].id, "embedding").as_ref(),
            Some(&PropertyValue::Vector(vec![1.0, 0.0, 0.0, 0.0]))
        );

        // HNSW index must now be populated — this was the bug (returned 0 results)
        let results = dst
            .vector_index
            .search("Problem", "embedding", &[1.0, 0.0, 0.0, 0.0], 1)
            .unwrap();
        assert_eq!(
            results.len(),
            1,
            "queryNodes must return 1 hit after import — HNSW index was empty before fix"
        );
    }

    #[test]
    fn test_duration_property_roundtrip() {
        let mut store = GraphStore::new();
        let n = store.create_node("Test");
        store.get_node_mut(n).unwrap().set_property(
            "interval",
            PropertyValue::Duration {
                months: 14,
                days: 5,
                seconds: 3600,
                nanos: 500,
            },
        );

        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();

        let mut store2 = GraphStore::new();
        import_tenant(&mut store2, Cursor::new(&buf)).unwrap();

        let nodes = store2.all_nodes();
        assert_eq!(nodes.len(), 1);
        assert_eq!(
            store2.node_property(nodes[0].id, "interval").as_ref(),
            Some(&PropertyValue::Duration {
                months: 14,
                days: 5,
                seconds: 3600,
                nanos: 500,
            })
        );
    }

    #[test]
    fn test_multi_label_roundtrip() {
        let mut store = GraphStore::new();
        let n = store.create_node("Person");
        store.get_node_mut(n).unwrap().add_label("Employee");
        store.get_node_mut(n).unwrap().add_label("Manager");

        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();

        let mut store2 = GraphStore::new();
        import_tenant(&mut store2, Cursor::new(&buf)).unwrap();

        let nodes = store2.all_nodes();
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].labels.len(), 3);

        let label_strs: HashSet<String> = nodes[0]
            .labels
            .iter()
            .map(|l| l.as_str().to_string())
            .collect();
        assert!(label_strs.contains("Person"));
        assert!(label_strs.contains("Employee"));
        assert!(label_strs.contains("Manager"));
    }

    #[test]
    fn test_array_and_map_property_roundtrip() {
        let mut store = GraphStore::new();
        let n = store.create_node("Test");

        // Array property
        store.get_node_mut(n).unwrap().set_property(
            "tags",
            PropertyValue::Array(vec![
                PropertyValue::String("a".to_string()),
                PropertyValue::Integer(1),
            ]),
        );

        // Map property
        let mut map = HashMap::new();
        map.insert("x".to_string(), PropertyValue::Float(1.5));
        map.insert("y".to_string(), PropertyValue::Float(2.5));
        store
            .get_node_mut(n)
            .unwrap()
            .set_property("coords", PropertyValue::Map(map));

        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();

        let mut store2 = GraphStore::new();
        import_tenant(&mut store2, Cursor::new(&buf)).unwrap();

        let nodes = store2.all_nodes();
        assert_eq!(nodes.len(), 1);

        // Verify array
        if let Some(PropertyValue::Array(arr)) = store2.node_property(nodes[0].id, "tags").as_ref() {
            assert_eq!(arr.len(), 2);
            assert_eq!(arr[0], PropertyValue::String("a".to_string()));
            assert_eq!(arr[1], PropertyValue::Integer(1));
        } else {
            panic!("expected Array property for 'tags'");
        }

        // Verify map
        if let Some(PropertyValue::Map(m)) = store2.node_property(nodes[0].id, "coords").as_ref() {
            assert_eq!(m.len(), 2);
            assert_eq!(m.get("x"), Some(&PropertyValue::Float(1.5)));
            assert_eq!(m.get("y"), Some(&PropertyValue::Float(2.5)));
        } else {
            panic!("expected Map property for 'coords'");
        }
    }

    #[test]
    fn test_invalid_format_rejected() {
        // Craft a gzip stream with bad format field
        let header = SnapshotHeader {
            format: "badformat".to_string(),
            version: 1,
            tenant: "default".to_string(),
            node_count: 0,
            edge_count: 0,
            labels: vec![],
            edge_types: vec![],
            created_at: "2026-01-01T00:00:00Z".to_string(),
            samyama_version: "0.6.1".to_string(),
            dropped: Vec::new(),
            queries: None,
            read_only: false,
            results: None,
            sources: Vec::new(),
            structures: Vec::new(),
            icons: None,
            catalog: None,
        };
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        let header_json = serde_json::to_string(&header).unwrap();
        gz.write_all(header_json.as_bytes()).unwrap();
        gz.write_all(b"\n").unwrap();
        let buf = gz.finish().unwrap();

        let mut store = GraphStore::new();
        let result = import_tenant(&mut store, Cursor::new(&buf));
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(err_msg.contains("invalid snapshot format"));
    }

    #[test]
    fn test_unsupported_version_rejected() {
        let header = SnapshotHeader {
            format: "sgsnap".to_string(),
            version: 99,
            tenant: "default".to_string(),
            node_count: 0,
            edge_count: 0,
            labels: vec![],
            edge_types: vec![],
            created_at: "2026-01-01T00:00:00Z".to_string(),
            samyama_version: "0.6.1".to_string(),
            dropped: Vec::new(),
            queries: None,
            read_only: false,
            results: None,
            sources: Vec::new(),
            structures: Vec::new(),
            icons: None,
            catalog: None,
        };
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        let header_json = serde_json::to_string(&header).unwrap();
        gz.write_all(header_json.as_bytes()).unwrap();
        gz.write_all(b"\n").unwrap();
        let buf = gz.finish().unwrap();

        let mut store = GraphStore::new();
        let result = import_tenant(&mut store, Cursor::new(&buf));
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(err_msg.contains("unsupported snapshot version"));
    }

    #[test]
    fn test_export_stats_labels_and_edge_types() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("City");
        store.create_edge(a, b, "LIVES_IN").unwrap();

        let mut buf = Vec::new();
        let stats = export_tenant(&store, &mut buf).unwrap();

        assert!(stats.labels.contains(&"Person".to_string()));
        assert!(stats.labels.contains(&"City".to_string()));
        assert!(stats.edge_types.contains(&"LIVES_IN".to_string()));
    }

    #[test]
    fn test_import_stats_labels_and_edge_types() {
        let mut store = GraphStore::new();
        let a = store.create_node("Person");
        let b = store.create_node("City");
        store.create_edge(a, b, "LIVES_IN").unwrap();

        let mut buf = Vec::new();
        export_tenant(&store, &mut buf).unwrap();

        let mut store2 = GraphStore::new();
        let stats = import_tenant(&mut store2, Cursor::new(&buf)).unwrap();

        assert!(stats.labels.contains(&"Person".to_string()));
        assert!(stats.labels.contains(&"City".to_string()));
        assert!(stats.edge_types.contains(&"LIVES_IN".to_string()));
    }

    #[test]
    fn test_v2_stub_roundtrip() {
        // Test the v2 path: create_node_stub + set_column_property + create_edge_stub
        let mut store = GraphStore::new();

        // Create stub nodes with column properties
        let a = store.create_node_stub("Article");
        store.set_column_property(a, "pmid", PropertyValue::String("12345".to_string()));
        store.set_column_property(a, "title", PropertyValue::String("Test Paper".to_string()));
        store.set_column_property(a, "year", PropertyValue::Integer(2024));

        let b = store.create_node_stub("Author");
        store.set_column_property(b, "name", PropertyValue::String("Dr. Smith".to_string()));

        let c = store.create_node_stub("Article");
        store.set_column_property(c, "pmid", PropertyValue::String("67890".to_string()));

        // Create stub edges (no Edge objects)
        store.create_edge_stub(a, b, "AUTHORED_BY").unwrap();
        store.create_edge_stub(c, a, "CITES").unwrap();
        store.compact_adjacency();

        assert_eq!(store.node_count(), 3);
        assert_eq!(store.edge_count(), 2);
        // With arena removal, stubs are now reconstructed via DS-07c
        assert_eq!(store.all_edges().len(), 2);

        // Export v2
        let mut buf = Vec::new();
        let export_stats = export_tenant(&store, &mut buf).unwrap();
        assert_eq!(export_stats.node_count, 3);
        assert_eq!(export_stats.edge_count, 2, "v2 export should capture stub edges");

        // Import into fresh store
        let mut store2 = GraphStore::new();
        let import_stats = import_tenant(&mut store2, Cursor::new(&buf)).unwrap();
        assert_eq!(import_stats.node_count, 3);
        assert_eq!(import_stats.edge_count, 2);
        assert_eq!(store2.node_count(), 3);
        assert_eq!(store2.edge_count(), 2);

        // Verify column properties survived
        // Node IDs are remapped, find them by label
        let articles: Vec<_> = store2.get_nodes_by_label(&crate::graph::types::Label::new("Article"))
            .into_iter().collect();
        assert_eq!(articles.len(), 2);

        // Check column property on first article (remapped ID)
        let aid = articles[0].id.as_u64() as usize;
        let pmid = store2.node_columns.get_property(aid, "pmid");
        assert!(!pmid.is_null(), "Column property 'pmid' should survive v2 roundtrip");

        let authors: Vec<_> = store2.get_nodes_by_label(&crate::graph::types::Label::new("Author"))
            .into_iter().collect();
        assert_eq!(authors.len(), 1);
        let author_id = authors[0].id.as_u64() as usize;
        let name = store2.node_columns.get_property(author_id, "name");
        assert_eq!(name, PropertyValue::String("Dr. Smith".to_string()));

        // Verify edge type survived
        let eid = crate::graph::types::EdgeId::new(1);
        let et = store2.get_edge_type(eid);
        assert!(et.is_some(), "Edge type should survive v2 roundtrip");

        // Verify traversal works
        let article_id = articles[0].id;
        let targets = store2.get_outgoing_edge_targets_owned(article_id);
        assert!(!targets.is_empty() || {
            // Second article might be the one with outgoing edges
            let targets2 = store2.get_outgoing_edge_targets_owned(articles[1].id);
            !targets2.is_empty()
        }, "At least one article should have outgoing edges after v2 import");
    }

    #[test]
    fn test_import_rebuilds_edge_type_index() {
        // Regression: snapshot import previously used create_edge_stub which
        // skipped edge_type_index, leaving the planner blind to imported
        // edge types. The fix calls rebuild_edge_type_index after compact.
        use crate::graph::EdgeType;

        let mut producer = GraphStore::new();
        let a = producer.create_node_stub("Person");
        let b = producer.create_node_stub("Person");
        let c = producer.create_node_stub("City");
        producer.set_column_property(a, "name", PropertyValue::String("Alice".into()));
        producer.set_column_property(b, "name", PropertyValue::String("Bob".into()));
        producer.set_column_property(c, "name", PropertyValue::String("NYC".into()));
        producer.create_edge_stub(a, b, "KNOWS").unwrap();
        producer.create_edge_stub(b, a, "KNOWS").unwrap();
        producer.create_edge_stub(a, c, "LIVES_IN").unwrap();
        producer.compact_adjacency();

        let mut buf = Vec::new();
        export_tenant(&producer, &mut buf).unwrap();

        let mut consumer = GraphStore::new();
        import_tenant(&mut consumer, std::io::Cursor::new(&buf)).unwrap();

        assert_eq!(consumer.edge_type_count(&EdgeType::new("KNOWS")), 2);
        assert_eq!(consumer.edge_type_count(&EdgeType::new("LIVES_IN")), 1);
        let stats = consumer.compute_statistics();
        assert_eq!(stats.edge_type_counts.get(&EdgeType::new("KNOWS")), Some(&2));
        assert_eq!(stats.edge_type_counts.get(&EdgeType::new("LIVES_IN")), Some(&1));
    }
}

#[cfg(test)]
mod stub_cypher_tests {
    use crate::graph::GraphStore;
    use crate::graph::PropertyValue;
    use crate::query::QueryEngine;

    #[test]
    fn test_cypher_traversal_on_stub_edges() {
        let mut g = GraphStore::new();
        let a = g.create_node_stub("Article");
        g.set_column_property(a, "pmid", PropertyValue::String("12345".to_string()));
        let au = g.create_node_stub("Author");
        g.set_column_property(au, "name", PropertyValue::String("Dr. Smith".to_string()));
        let m = g.create_node_stub("MeSHTerm");
        g.set_column_property(m, "name", PropertyValue::String("Cancer".to_string()));

        g.create_edge_stub(a, au, "AUTHORED_BY").unwrap();
        g.create_edge_stub(a, m, "ANNOTATED_WITH").unwrap();
        g.compact_adjacency();

        let engine = QueryEngine::new();

        // 1-hop forward
        let r = engine.execute("MATCH (a:Article)-[:AUTHORED_BY]->(au:Author) RETURN au.name", &g).unwrap();
        assert_eq!(r.records.len(), 1, "Should find 1 author via stub edge, got {}", r.records.len());

        // 1-hop with filter
        let r = engine.execute("MATCH (a:Article)-[:ANNOTATED_WITH]->(m:MeSHTerm) WHERE a.pmid = '12345' RETURN m.name", &g).unwrap();
        assert_eq!(r.records.len(), 1, "Should find 1 MeSH via filtered stub edge");

        // Reverse traversal
        let r = engine.execute("MATCH (au:Author)<-[:AUTHORED_BY]-(a:Article) RETURN a.pmid", &g).unwrap();
        assert_eq!(r.records.len(), 1, "Should find 1 article via reverse stub edge");
    }
}

#[cfg(test)]
mod mixed_edge_tests {
    use crate::graph::GraphStore;
    use crate::graph::PropertyValue;
    use crate::query::QueryEngine;

    #[test]
    fn test_v1_edges_visible_after_v2_stubs() {
        // Simulate: import v1 snapshot (full edges) then v2 (stubs)
        let mut g = GraphStore::new();

        // v1 edges: full create_edge (like Clinical Trials import)
        let t = g.create_node("ClinicalTrial");
        g.get_node_mut(t).unwrap().set_property("nct_id", PropertyValue::String("NCT001".to_string()));
        let i = g.create_node("Intervention");
        g.get_node_mut(i).unwrap().set_property("name", PropertyValue::String("Aspirin".to_string()));
        g.create_edge(t, i, "TESTS").unwrap();
        g.compact_adjacency();

        // v2 stubs: create_edge_stub (like PubMed import after Clinical Trials)
        let a = g.create_node_stub("Article");
        g.set_column_property(a, "pmid", PropertyValue::String("12345".to_string()));
        let au = g.create_node_stub("Author");
        g.set_column_property(au, "name", PropertyValue::String("Dr. Smith".to_string()));
        g.create_edge_stub(a, au, "AUTHORED_BY").unwrap();
        g.compact_adjacency();

        let engine = QueryEngine::new();

        // v1 edges should still be traversable
        let r = engine.execute("MATCH (t:ClinicalTrial)-[:TESTS]->(i:Intervention) RETURN i.name", &g).unwrap();
        assert_eq!(r.records.len(), 1, "v1 full edge should be traversable after v2 stubs added, got {}", r.records.len());

        // v2 stub edges should also work
        let r = engine.execute("MATCH (a:Article)-[:AUTHORED_BY]->(au:Author) RETURN au.name", &g).unwrap();
        assert_eq!(r.records.len(), 1, "v2 stub edge should be traversable");
    }
}

#[cfg(test)]
mod v1_v2_import_order_tests {
    use super::*;
    use std::io::Cursor;
    use crate::graph::GraphStore;
    use crate::graph::PropertyValue;
    use crate::query::QueryEngine;

    #[test]
    fn test_v1_snapshot_then_v2_snapshot_edges_traversable() {
        // Step 1: Create a v1 snapshot (full edges, like Clinical Trials)
        let mut store1 = GraphStore::new();
        let t = store1.create_node("ClinicalTrial");
        store1.get_node_mut(t).unwrap().set_property("nct_id", PropertyValue::String("NCT001".to_string()));
        let i = store1.create_node("Intervention");
        store1.get_node_mut(i).unwrap().set_property("name", PropertyValue::String("Aspirin".to_string()));
        let s = store1.create_node("Site");
        store1.get_node_mut(s).unwrap().set_property("country", PropertyValue::String("USA".to_string()));
        store1.create_edge(t, i, "TESTS").unwrap();
        store1.create_edge(t, s, "CONDUCTED_AT").unwrap();

        let mut v1_buf = Vec::new();
        export_tenant(&store1, &mut v1_buf).unwrap();

        // Step 2: Create a v2 snapshot (stubs, like PubMed)
        let mut store2 = GraphStore::new();
        let a = store2.create_node_stub("Article");
        store2.set_column_property(a, "pmid", PropertyValue::String("12345".to_string()));
        let au = store2.create_node_stub("Author");
        store2.set_column_property(au, "name", PropertyValue::String("Dr. Smith".to_string()));
        store2.create_edge_stub(a, au, "AUTHORED_BY").unwrap();
        store2.compact_adjacency();

        let mut v2_buf = Vec::new();
        export_tenant(&store2, &mut v2_buf).unwrap();

        // Step 3: Import v1 THEN v2 into a fresh store (same order as trifecta)
        let mut combined = GraphStore::new();
        let s1 = import_tenant(&mut combined, Cursor::new(&v1_buf)).unwrap();
        assert_eq!(s1.edge_count, 2, "v1 import should have 2 edges");

        let s2 = import_tenant(&mut combined, Cursor::new(&v2_buf)).unwrap();
        assert_eq!(s2.edge_count, 1, "v2 import should have 1 edge");

        assert!(combined.node_count() >= 5, "Should have at least 5 nodes, got {}", combined.node_count());

        let engine = QueryEngine::new();

        // v1 edges should be traversable
        let r = engine.execute(
            "MATCH (t:ClinicalTrial)-[:TESTS]->(i:Intervention) RETURN i.name", &combined
        ).unwrap();
        assert!(r.records.len() > 0,
            "v1 TESTS edge should be traversable after v2 import. Got {} rows. \
             Trial nodes: {}, Intervention nodes: {}",
            r.records.len(),
            combined.get_nodes_by_label(&crate::graph::types::Label::new("ClinicalTrial")).len(),
            combined.get_nodes_by_label(&crate::graph::types::Label::new("Intervention")).len(),
        );

        let r = engine.execute(
            "MATCH (t:ClinicalTrial)-[:CONDUCTED_AT]->(s:Site) RETURN s.country", &combined
        ).unwrap();
        assert!(r.records.len() > 0, "v1 CONDUCTED_AT edge should be traversable");

        // v2 stub edges should also work
        let r = engine.execute(
            "MATCH (a:Article)-[:AUTHORED_BY]->(au:Author) RETURN au.name", &combined
        ).unwrap();
        assert!(r.records.len() > 0, "v2 stub AUTHORED_BY edge should be traversable");
    }
}

#[cfg(test)]
mod nct_bridge_edge_tests {
    use crate::graph::GraphStore;
    use crate::graph::PropertyValue;
    use crate::query::QueryEngine;

    #[test]
    fn test_referenced_in_edge_traversal() {
        let mut g = GraphStore::new();

        // Create Article stubs (PubMed)
        let a1 = g.create_node_stub("Article");
        g.set_column_property(a1, "pmid", PropertyValue::String("111".to_string()));
        g.set_column_property(a1, "title", PropertyValue::String("Cancer study".to_string()));
        let a2 = g.create_node_stub("Article");
        g.set_column_property(a2, "pmid", PropertyValue::String("222".to_string()));

        // Create MeSH stub
        let m = g.create_node_stub("MeSHTerm");
        g.set_column_property(m, "name", PropertyValue::String("Neoplasms".to_string()));
        g.create_edge_stub(a1, m, "ANNOTATED_WITH").unwrap();

        // Create ClinicalTrial (v1 full edge style)
        let t = g.create_node("ClinicalTrial");
        g.get_node_mut(t).unwrap().set_property("nct_id", PropertyValue::String("NCT001".to_string()));
        let i = g.create_node("Intervention");
        g.get_node_mut(i).unwrap().set_property("name", PropertyValue::String("Chemo".to_string()));
        g.create_edge(t, i, "TESTS").unwrap();

        // Create REFERENCED_IN edge (the NCT bridge)
        g.create_edge_stub(a1, t, "REFERENCED_IN").unwrap();
        g.compact_adjacency();

        let engine = QueryEngine::new();

        // Simple cross-KG: Article → Trial
        let r = engine.execute(
            "MATCH (a:Article)-[:REFERENCED_IN]->(t:ClinicalTrial) RETURN a.pmid, t.nct_id", &g
        ).unwrap();
        assert_eq!(r.records.len(), 1, "Should find Article→Trial via REFERENCED_IN");

        // Deep cross-KG: MeSH → Article → Trial → Intervention
        let r = engine.execute(
            "MATCH (m:MeSHTerm)<-[:ANNOTATED_WITH]-(a:Article)-[:REFERENCED_IN]->(t:ClinicalTrial)-[:TESTS]->(i:Intervention) WHERE m.name = 'Neoplasms' RETURN i.name", &g
        ).unwrap();
        assert_eq!(r.records.len(), 1, "Should traverse MeSH→Article→Trial→Intervention");
    }
}

#[cfg(test)]
mod dedup_tests {
    use super::*;
    use std::io::Cursor;
    use crate::graph::store::GraphStore;
    use crate::graph::PropertyValue;
    use crate::query::{parser::parse_query, executor::QueryExecutor};

    #[test]
    fn test_index_backfill_on_imported_snapshot() {
        // Create a store, add a node via stub + column property, create index, query via index
        let mut store = GraphStore::new();
        
        // Simulate snapshot import: stub node + column property
        let nid = store.create_node_stub("Country");
        store.set_column_property(nid, "iso_code", PropertyValue::String("IND".to_string()));
        store.set_column_property(nid, "name", PropertyValue::String("India".to_string()));
        
        // Create index (simulates CREATE INDEX ON :Country(iso_code))
        store.property_index.create_index("Country".into(), "iso_code".to_string());
        
        // Backfill (same logic as CreateIndexOperator)
        let nodes = store.get_nodes_by_label(&"Country".into());
        let mut entries = Vec::new();
        for node in &nodes {
            if let Some(val) = node.get_property("iso_code") {
                entries.push((node.id, val.clone()));
            } else {
                let col_val = store.node_columns.get_property(node.id.as_u64() as usize, "iso_code");
                if !col_val.is_null() {
                    entries.push((node.id, col_val));
                }
            }
        }
        for (node_id, val) in &entries {
            store.property_index.index_insert(&"Country".into(), &"iso_code".to_string(), val.clone(), *node_id);
        }
        
        // Now query via index
        let index_lock = store.property_index.get_index(&"Country".into(), &"iso_code".to_string()).unwrap();
        let index = index_lock.read().unwrap();
        let results = index.get(&PropertyValue::String("IND".to_string()));
        
        assert_eq!(results.len(), 1, "Index should find 1 Country with iso_code='IND'");
        assert_eq!(results[0], nid);
    }
    
    #[test]
    fn test_snapshot_import_then_index_then_query() {
        // Full round-trip: export → import → create index → query via Cypher
        let mut store1 = GraphStore::new();
        let nid = store1.create_node("Country");
        if let Some(n) = store1.get_node_mut(nid) {
            n.set_property("iso_code", PropertyValue::String("IND".to_string()));
            n.set_property("name", PropertyValue::String("India".to_string()));
        }
        
        // Export
        let mut buf = Vec::new();
        export_tenant(&store1, &mut buf).unwrap();
        
        // Import into new store
        let mut store2 = GraphStore::new();
        let stats = import_tenant(&mut store2, &buf[..]).unwrap();
        assert_eq!(stats.node_count, 1);
        
        // Create index on imported store
        store2.property_index.create_index("Country".into(), "iso_code".to_string());
        
        // Backfill
        let nodes = store2.get_nodes_by_label(&"Country".into());
        let mut found = false;
        for node in &nodes {
            // Check HashMap
            if let Some(val) = node.get_property("iso_code") {
                store2.property_index.index_insert(&"Country".into(), &"iso_code".to_string(), val.clone(), node.id);
                found = true;
            }
            // Check ColumnStore
            if !found {
                let col_val = store2.node_columns.get_property(node.id.as_u64() as usize, "iso_code");
                if !col_val.is_null() {
                    store2.property_index.index_insert(&"Country".into(), &"iso_code".to_string(), col_val, node.id);
                    found = true;
                }
            }
        }
        
        assert!(found, "Should have found iso_code in either HashMap or ColumnStore");
        
        // Query via index
        let index_lock = store2.property_index.get_index(&"Country".into(), &"iso_code".to_string()).unwrap();
        let index = index_lock.read().unwrap();
        let results = index.get(&PropertyValue::String("IND".to_string()));
        assert_eq!(results.len(), 1, "Index should find Country after import");
    }

    #[test]
    fn test_cypher_query_after_snapshot_import() {
        use crate::query::parser::parse_query;
        use crate::query::executor::MutQueryExecutor;
        use crate::query::executor::QueryExecutor;

        // Create original store with Country node
        let mut store1 = GraphStore::new();
        let nid = store1.create_node("Country");
        if let Some(n) = store1.get_node_mut(nid) {
            n.set_property("iso_code", PropertyValue::String("IND".to_string()));
            n.set_property("name", PropertyValue::String("India".to_string()));
        }

        // Export
        let mut buf = Vec::new();
        export_tenant(&store1, &mut buf).unwrap();

        // Import into fresh store
        let mut store2 = GraphStore::new();
        import_tenant(&mut store2, &buf[..]).unwrap();

        // Create index via Cypher engine
        let create_idx = parse_query("CREATE INDEX ON :Country(iso_code)").unwrap();
        let mut executor = MutQueryExecutor::new(&mut store2, "default".to_string());
        executor.execute(&create_idx).unwrap();

        // Query via Cypher — this uses IndexScan if index exists
        let query = parse_query("MATCH (c:Country {iso_code: 'IND'}) RETURN c.name").unwrap();
        let exec = QueryExecutor::new(&store2);
        let result = exec.execute(&query).unwrap();

        assert!(!result.records.is_empty(),
            "Cypher query should find Country with iso_code='IND' after snapshot import + CREATE INDEX. Got {} rows.",
            result.records.len());
    }

    #[test]
    fn test_cross_kg_dedup_merges_shared_nodes() {
        // Snapshot 1: Drug "Methotrexate" with source=faers
        let mut store1 = GraphStore::new();
        let d1 = store1.create_node("Drug");
        store1.get_node_mut(d1).unwrap().set_property("name", PropertyValue::String("Methotrexate".to_string()));
        store1.get_node_mut(d1).unwrap().set_property("source", PropertyValue::String("faers".to_string()));
        let ae = store1.create_node("AdverseEvent");
        store1.get_node_mut(ae).unwrap().set_property("name", PropertyValue::String("Nausea".to_string()));
        store1.create_edge(ae, d1, "REPORTED_DRUG").unwrap();

        let mut buf1 = Vec::new();
        export_tenant(&store1, &mut buf1).unwrap();

        // Snapshot 2: Drug "Methotrexate" with source=clinicaltrials (same name, different case)
        let mut store2 = GraphStore::new();
        let d2 = store2.create_node("Drug");
        store2.get_node_mut(d2).unwrap().set_property("name", PropertyValue::String("methotrexate".to_string()));
        store2.get_node_mut(d2).unwrap().set_property("source", PropertyValue::String("clinicaltrials".to_string()));
        let ct = store2.create_node("ClinicalTrial");
        store2.get_node_mut(ct).unwrap().set_property("name", PropertyValue::String("NCT001".to_string()));
        store2.create_edge(ct, d2, "TESTS").unwrap();

        let mut buf2 = Vec::new();
        export_tenant(&store2, &mut buf2).unwrap();

        // Import both into a combined store with dedup on "name"
        let mut combined = GraphStore::new();
        let s1 = import_tenant_with_dedup(&mut combined, Cursor::new(&buf1), &["name"]).unwrap();
        assert_eq!(s1.node_count, 2); // Drug + AdverseEvent
        assert_eq!(s1.merged_count, 0);

        let s2 = import_tenant_with_dedup(&mut combined, Cursor::new(&buf2), &["name"]).unwrap();
        assert_eq!(s2.node_count, 1); // Only ClinicalTrial is new
        assert_eq!(s2.merged_count, 1); // Drug "methotrexate" merged with "Methotrexate"

        // Should have 3 nodes total: Drug, AdverseEvent, ClinicalTrial
        assert_eq!(combined.node_count(), 3);
        // Should have 2 edges: both pointing to the same Drug node
        assert_eq!(combined.edge_count(), 2);
    }

    #[test]
    fn test_dedup_properties_merged_additively() {
        let mut store1 = GraphStore::new();
        let d = store1.create_node("Drug");
        store1.get_node_mut(d).unwrap().set_property("name", PropertyValue::String("Aspirin".to_string()));
        store1.get_node_mut(d).unwrap().set_property("source", PropertyValue::String("faers".to_string()));

        let mut buf1 = Vec::new();
        export_tenant(&store1, &mut buf1).unwrap();

        let mut store2 = GraphStore::new();
        let d2 = store2.create_node("Drug");
        store2.get_node_mut(d2).unwrap().set_property("name", PropertyValue::String("aspirin".to_string()));
        store2.get_node_mut(d2).unwrap().set_property("mechanism", PropertyValue::String("COX inhibitor".to_string()));

        let mut buf2 = Vec::new();
        export_tenant(&store2, &mut buf2).unwrap();

        let mut combined = GraphStore::new();
        import_tenant_with_dedup(&mut combined, Cursor::new(&buf1), &["name"]).unwrap();
        import_tenant_with_dedup(&mut combined, Cursor::new(&buf2), &["name"]).unwrap();

        assert_eq!(combined.node_count(), 1);

        // Original property kept
        let nodes = combined.all_nodes();
        let nid = nodes[0].id.as_u64() as usize;
        assert_eq!(
            combined.node_columns.get_property(nid, "source"),
            PropertyValue::String("faers".to_string())
        );
        // New property added
        assert_eq!(
            combined.node_columns.get_property(nid, "mechanism"),
            PropertyValue::String("COX inhibitor".to_string())
        );
    }

    #[test]
    fn test_dedup_cross_domain_cypher_query() {
        // Build two KGs with shared Drug, import with dedup, run cross-domain query
        let mut store1 = GraphStore::new();
        let d1 = store1.create_node("Drug");
        store1.get_node_mut(d1).unwrap().set_property("name", PropertyValue::String("Methotrexate".to_string()));
        let ae = store1.create_node("AdverseEventCase");
        store1.get_node_mut(ae).unwrap().set_property("case_id", PropertyValue::String("AE001".to_string()));
        store1.create_edge(ae, d1, "REPORTED_DRUG").unwrap();

        let mut buf1 = Vec::new();
        export_tenant(&store1, &mut buf1).unwrap();

        let mut store2 = GraphStore::new();
        let d2 = store2.create_node("Drug");
        store2.get_node_mut(d2).unwrap().set_property("name", PropertyValue::String("  Methotrexate  ".to_string()));
        let ct = store2.create_node("ClinicalTrial");
        store2.get_node_mut(ct).unwrap().set_property("nct_id", PropertyValue::String("NCT001".to_string()));
        store2.create_edge(ct, d2, "TESTS").unwrap();

        let mut buf2 = Vec::new();
        export_tenant(&store2, &mut buf2).unwrap();

        let mut combined = GraphStore::new();
        import_tenant_with_dedup(&mut combined, Cursor::new(&buf1), &["name"]).unwrap();
        import_tenant_with_dedup(&mut combined, Cursor::new(&buf2), &["name"]).unwrap();

        // Cross-domain query: ClinicalTrial -TESTS-> Drug <-REPORTED_DRUG- AdverseEventCase
        let query = parse_query(
            "MATCH (ct:ClinicalTrial)-[:TESTS]->(d:Drug)<-[:REPORTED_DRUG]-(aec:AdverseEventCase) RETURN ct.nct_id, aec.case_id"
        ).unwrap();
        let exec = QueryExecutor::new(&combined);
        let result = exec.execute(&query).unwrap();

        assert_eq!(result.records.len(), 1, "Cross-domain query should return 1 result");
    }

    #[test]
    fn test_dedup_no_keys_no_merge() {
        // Without dedup_keys, same-name nodes should NOT be merged
        let mut store1 = GraphStore::new();
        let d = store1.create_node("Drug");
        store1.get_node_mut(d).unwrap().set_property("name", PropertyValue::String("Aspirin".to_string()));
        let mut buf1 = Vec::new();
        export_tenant(&store1, &mut buf1).unwrap();

        let mut combined = GraphStore::new();
        import_tenant(&mut combined, Cursor::new(&buf1)).unwrap();
        import_tenant(&mut combined, Cursor::new(&buf1)).unwrap();

        // Without dedup, we get 2 Drug nodes
        assert_eq!(combined.node_count(), 2);
    }
}

#[cfg(test)]
mod temporal_snapshot_tests {
    use super::{json_to_property, property_to_json};
    use crate::graph::PropertyValue as P;

    /// The snapshot's own `__type` scheme, round-tripped through the two
    /// functions that actually write and read it.
    ///
    /// This lives here rather than in `tests/` because both functions are
    /// private, and making them public purely to test them would widen the
    /// API for no caller. The integration test in
    /// `tests/temporal_representation.rs` covers serde; this covers disk, and
    /// they are genuinely different encodings — a value can survive one and be
    /// destroyed by the other.
    #[test]
    fn temporal_values_survive_the_snapshot_encoding() {
        let values = vec![
            P::Date(16637),
            P::Date(-25567),
            P::LocalTime(45_074_645_876_123),
            P::Time { nanos: 45_074_645_876_123, offset_seconds: 19_800 },
            P::Time { nanos: 0, offset_seconds: -18_000 },
            P::LocalDateTime { secs: 1_437_514_832, nanos: 142_000_000 },
            P::ZonedDateTime {
                secs: 1_437_514_832,
                nanos: 999_999_999,
                offset_seconds: 3600,
                zone: Some("Europe/London".to_string()),
            },
            P::ZonedDateTime { secs: 0, nanos: 0, offset_seconds: 0, zone: None },
            // Nested, because properties can be arrays and maps of temporals
            // and the recursion is a separate thing to get wrong.
            P::Array(vec![P::Date(1), P::LocalTime(2)]),
        ];
        for v in values {
            let encoded = property_to_json(&v);
            let back = json_to_property(&encoded);
            assert_eq!(back, v, "{v:?} did not survive the snapshot encoding: {encoded}");
        }
    }

    /// A snapshot written before #689 still reads back. This is the
    /// compatibility promise; nothing else would catch breaking it.
    #[test]
    fn a_pre_689_snapshot_still_loads() {
        let legacy = serde_json::json!({"__type": "DateTime", "value": 1_437_514_832_142i64});
        assert_eq!(json_to_property(&legacy), P::DateTime(1_437_514_832_142));
        // And it still writes in the old shape, so a downgrade reads it too.
        assert_eq!(property_to_json(&P::DateTime(1_437_514_832_142)), legacy);
    }

    /// An unknown or malformed `__type` must not be silently read as something
    /// else. A truncated temporal that came back as `Null` would look like a
    /// missing property rather than a corrupt one.
    #[test]
    fn a_malformed_temporal_tag_does_not_become_a_plausible_value() {
        let broken = serde_json::json!({"__type": "Date"});          // no `days`
        assert_ne!(json_to_property(&broken), P::Date(0), "must not default to the epoch");

        // What it does become (#1311): nothing refuses it. The object is kept
        // as the map it is, `__type` and all, so the corrupt value is still
        // visible as corrupt -- not a `Date`, not `Null`, not dropped. The same
        // holds for every tag whose required field is missing.
        let as_map = |tag: &str| {
            P::Map(std::collections::HashMap::from([(
                "__type".to_string(),
                P::String(tag.to_string()),
            )]))
        };
        let tags = [
            "Date",
            "DateTime",
            "LocalTime",
            "Time",
            "LocalDateTime",
            "ZonedDateTime",
        ];
        for tag in tags {
            let broken = serde_json::json!({ "__type": tag });
            let back = json_to_property(&broken);
            assert_eq!(back, as_map(tag), "{tag} with no value");
        }
        // A required field of the wrong type is the same case, not a zero.
        let wrong = serde_json::json!({"__type": "Date", "days": "12"});
        match json_to_property(&wrong) {
            P::Map(m) => {
                assert_eq!(m.get("__type"), Some(&P::String("Date".into())));
                assert_eq!(m.get("days"), Some(&P::String("12".into())));
            }
            other => panic!("a Date with a string `days` became {other:?}"),
        }
    }
}

/// The dedup pre-populate is scoped to the snapshot's labels (#316). These pin that the
/// scoping changes *how much* is scanned and nothing about *what merges*: every import is
/// run twice, once scoped and once against the reference full scan, and the resulting
/// graphs must be identical.
#[cfg(test)]
mod dedup_scoped_scan_tests {
    use super::*;
    use crate::graph::PropertyValue;

    const KEYS: [&str; 3] = ["k1", "k2", "name"];

    fn node(store: &mut GraphStore, labels: &[&str], props: &[(&str, PropertyValue)]) -> NodeId {
        let id = store.create_node_with_labels(labels.iter().map(|l| Label::new(*l)));
        let n = store.get_node_mut(id).unwrap();
        for (k, v) in props {
            n.set_property(k.to_string(), v.clone());
        }
        id
    }

    fn s(v: &str) -> PropertyValue {
        PropertyValue::String(v.to_string())
    }

    /// Export `store`, optionally replacing the header's `labels` with `header_labels`.
    fn snapshot(store: &GraphStore, header_labels: Option<&[&str]>) -> Vec<u8> {
        let mut buf = Vec::new();
        export_tenant(store, &mut buf).unwrap();
        let Some(labels) = header_labels else { return buf };
        let mut plain = String::new();
        GzDecoder::new(&buf[..]).read_to_string(&mut plain).unwrap();
        let (head, rest) = plain.split_once('\n').unwrap();
        let mut header: serde_json::Value = serde_json::from_str(head).unwrap();
        header["labels"] = serde_json::json!(labels);
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(format!("{header}\n{rest}").as_bytes()).unwrap();
        enc.finish().unwrap()
    }

    /// A graph as data: every node's sorted labels and dedup-relevant properties (row and
    /// column), and every edge by endpoints and type.
    fn canon(store: &GraphStore) -> Vec<String> {
        let mut out = Vec::new();
        for n in store.all_nodes() {
            let mut labels: Vec<&str> = n.labels.iter().map(|l| l.as_str()).collect();
            labels.sort();
            let mut props = Vec::new();
            for k in KEYS.iter().chain(["src"].iter()) {
                let row = n.get_property(k).cloned();
                let col = store.node_columns.get_property(n.id.as_u64() as usize, k);
                props.push(format!("{k}={row:?}/{col:?}"));
            }
            out.push(format!("n{} {labels:?} {props:?}", n.id.as_u64()));
            for (_, src, tgt, ty) in store.get_outgoing_edge_targets(n.id) {
                out.push(format!("e{}-{}->{}", src.as_u64(), ty.as_str(), tgt.as_u64()));
            }
        }
        out.sort();
        out
    }

    fn import(store: &mut GraphStore, snap: &[u8], keys: &[&str], full: bool) -> (u64, u64) {
        test_hooks::FORCE_FULL_SCAN.with(|f| f.set(full));
        test_hooks::PREPOPULATE_VISITS.with(|c| c.set(0));
        let stats = import_tenant_with_dedup(store, snap, keys).unwrap();
        test_hooks::FORCE_FULL_SCAN.with(|f| f.set(false));
        (stats.merged_count, test_hooks::PREPOPULATE_VISITS.with(|c| c.get()))
    }

    /// The target store: Proteins, a dual-labelled target, a Gene sharing an accession,
    /// and a pile of unrelated Articles that also carry the dedup keys.
    fn base() -> GraphStore {
        let mut st = GraphStore::new();
        node(&mut st, &["Protein"], &[("k1", s("P1")), ("src", s("uniprot"))]);
        node(&mut st, &["Protein", "ChemblTarget"], &[("k1", s(" p2 ")), ("src", s("chembl"))]);
        // Has k1 but no k2: a merge through :Protein gives it a k2, which the :Target index
        // must not see, because the full scan would not have (see `DedupPrepopulate`).
        node(&mut st, &["Protein", "Target"], &[("k1", s("P3"))]);
        node(&mut st, &["Gene"], &[("k1", s("P1")), ("k2", PropertyValue::Integer(7))]);
        node(&mut st, &["Country"], &[("name", s("India"))]);
        for i in 0..200 {
            node(&mut st, &["Article"], &[("k1", s(&format!("P{i}"))), ("name", s("India"))]);
        }
        st
    }

    /// The incoming snapshot, exercising every label shape the scoping could get wrong.
    fn incoming() -> GraphStore {
        let mut st = GraphStore::new();
        let a = node(&mut st, &["Protein"], &[("k1", s("p1")), ("src", s("snap"))]);
        let b = node(&mut st, &["ChemblTarget"], &[("k1", s("P2"))]);
        node(&mut st, &["Protein"], &[("k1", s("P3")), ("k2", s("v"))]);
        node(&mut st, &["Target"], &[("k2", s("v"))]);
        node(&mut st, &["Gene"], &[("k2", PropertyValue::Integer(7))]);
        let c = node(&mut st, &["Country"], &[("name", s(" INDIA"))]);
        node(&mut st, &["Disease"], &[("name", s("India"))]);
        node(&mut st, &[], &[("name", s("India"))]);
        // an intra-snapshot duplicate
        node(&mut st, &["Disease"], &[("name", s("india"))]);
        st.create_edge(a, c, "IN").unwrap();
        st.create_edge(b, a, "SAME_AS").unwrap();
        st
    }

    #[test]
    fn scoped_prepopulate_merges_exactly_like_the_full_scan() {
        let src = incoming();
        let all = ["Protein", "ChemblTarget", "Target", "Gene", "Country", "Disease"];
        let headers: [(&str, Option<&[&str]>); 5] = [
            ("as exported", None),
            ("empty (foreign writer)", Some(&[])),
            ("missing the dual-labelled side", Some(&["Protein", "Gene", "Country", "Disease"])),
            ("missing :Target", Some(&["Protein", "ChemblTarget", "Gene", "Country", "Disease"])),
            ("over-inclusive", Some(&[&all[..], &["Article", "Nope"]].concat())),
        ];
        let key_sets: [&[&str]; 3] = [&["k1"], &["k1", "k2"], &KEYS];
        for (what, header) in headers {
            let snap = snapshot(&src, header);
            for keys in key_sets {
                let mut scoped = base();
                let mut full = base();
                let (m_scoped, _) = import(&mut scoped, &snap, keys, false);
                let (m_full, _) = import(&mut full, &snap, keys, true);
                assert_eq!(m_scoped, m_full, "header {what}, keys {keys:?}: merged count");
                assert_eq!(canon(&scoped), canon(&full), "header {what}, keys {keys:?}: graph");
                // and a second import on top, as federation does
                let (m_scoped, _) = import(&mut scoped, &snap, keys, false);
                let (m_full, _) = import(&mut full, &snap, keys, true);
                assert_eq!(m_scoped, m_full, "header {what}, keys {keys:?}: re-import merges");
                assert_eq!(canon(&scoped), canon(&full), "header {what}, keys {keys:?}: re-import");
            }
        }
    }

    #[test]
    fn a_merge_does_not_leak_into_a_label_indexed_later() {
        // The case `before_merge` exists for, pinned on its own: header missing :Target, so
        // :Target is indexed only when the body reaches it -- after the :Protein merge gave
        // the shared node a k2 it did not have before the import.
        let snap = snapshot(&incoming(), Some(&["Protein"]));
        let mut scoped = base();
        let mut full = base();
        let (m_scoped, _) = import(&mut scoped, &snap, &["k1", "k2"], false);
        let (m_full, _) = import(&mut full, &snap, &["k1", "k2"], true);
        assert_eq!(m_scoped, m_full);
        let targets = |st: &GraphStore| st.get_nodes_by_label(&Label::new("Target")).len();
        assert_eq!(targets(&scoped), targets(&full));
        assert_eq!(targets(&scoped), 2, "the incoming :Target {{k2:v}} must not merge");
    }

    #[test]
    fn the_prepopulate_visits_only_labels_the_snapshot_carries() {
        // One :Country in the snapshot; the store holds a :Country and thousands of nodes
        // under labels the snapshot does not carry. Before #316 every one of them was
        // visited on every import.
        let big = || {
            let mut st = base();
            for i in 0..5_000 {
                node(&mut st, &["Occurrence"], &[("name", s(&format!("o{i}")))]);
            }
            st
        };
        let mut st = big();
        let total = st.all_nodes().len() as u64;
        let mut src = GraphStore::new();
        node(&mut src, &["Country"], &[("name", s("India"))]);
        let snap = snapshot(&src, None);

        let mut reference = big();
        let (_, full_visits) = import(&mut reference, &snap, &["name"], true);
        let (merged, visits) = import(&mut st, &snap, &["name"], false);

        assert_eq!(merged, 1);
        assert_eq!(full_visits, total, "the reference walks the whole store");
        assert_eq!(visits, 1, "only the one existing :Country should be visited");

        // Same bound when the header does not name the label and it is found in the body.
        let mut st2 = base();
        let (merged, visits) = import(&mut st2, &snapshot(&src, Some(&[])), &["name"], false);
        assert_eq!((merged, visits), (1, 1));
    }
}

#[cfg(test)]
#[path = "snapshot_cov_tests.rs"]
mod cov_tests;

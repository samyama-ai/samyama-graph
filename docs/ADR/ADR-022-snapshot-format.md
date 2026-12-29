# ADR-022: Snapshot Format (`.sgsnap`)

## Status
**Shipped** (v1.0.0, 2026-04-11)

## Date
2026-05-05

## Context

Samyama needs a portable, point-in-time, single-tenant graph export usable for:

- Distribution of pre-built KGs via GitHub Releases / S3.
- Cold-start of fresh AWS spot VMs in minutes vs hours.
- Tenant migration between clusters without reconciling Raft logs.
- Backup.

Existing options either lock us to a vendor (Neo4j dump-load), to a RocksDB major version (`BackupEngine`), or to a binary format that's hard to inspect without tooling (Cap'n Proto, Parquet).

## Decision

We will use a **gzip-compressed JSON-Lines** format with a header line and one record per node/edge.

```
gzip( header\n catalog\n [hierarchy\n ...] node\n node\n ... edge\n edge\n ... )
```

Format version is currently **v2** (see [[storage-snapshot-format.md]] §How it works for v1 → v2 migration history). The header carries: `format`, `version`, `tenant`, counts, label/edge-type lists, ISO timestamp, samyama version.

**The header carries a loss report** (`dropped`, added 2026-09-20 for INT-06).
One row per thing this export did not carry, with a count and what it means for
the restored graph — today that is edge creation timestamps. A row appears only
when there was something to lose, so an empty graph produces an empty list: a
standing list of everything the format *could* drop is a disclaimer, and nobody
reads those. The field is additive and the format version does not move.

**The header can name or embed its query catalog** (`queries: {file, sha256}`,
added 2026-09-30 for #1154; `catalog: {format: "samyama.queries/1", ...}`,
added 2026-12-25 for #2680). A snapshot carries one or the other, never both:

- **Embedded (`catalog`, #2680).** Holds the full `samyama.queries/1` document
  inside line 0, just as `icons` (#2029) holds the node style, capped at
  `MAX_CATALOG_BYTES` (8 MiB, measured as compact JSON, as every loaded catalog
  is, so a catalog that was accepted can always be exported). A knowledge graph ships as one `.sgsnap` file
  carrying data, icons and queries together.
  - Set at build time with `samyama catalog-build <snap> --queries q.json --out c.sgqueries --embed [--release]`,
    or edited offline with `samyama snapshot-catalog <snap> --from c.sgqueries`
    and `samyama snapshot-catalog <snap> --clear` (which restores a file
    byte-identical to the snapshot before embedding).
  - `samyama verify <snap>` and `samyama catalog-gate [--kg08] --snapshot <snap>`
    read the embedded catalog directly when no catalog file is given.
  - `POST /api/snapshot/import` with only the `.sgsnap` validates and loads the
    embedded catalog (`queries: {embedded: true, loaded: true, sha256}`); if a
    `queries` multipart part is also sent and differs, it refuses with 409
    `catalog_mismatch` and writes nothing. `POST /api/queries/import` still
    replaces a live graph's catalog without reloading the snapshot, and
    `POST /api/snapshot/export` writes the graph's loaded catalog back into
    `header.catalog`.
  - As with `--link`, embed before encrypting (`edit_header` refuses an
    encrypted snapshot).
- **Linked sidecar (`queries: {file, sha256}`, #1154).** Kept as an option for
  multi-GB snapshots where templates are edited far more often than the data
  changes, and streaming a multi-GB artifact through `edit_header` to fix a
  Cypher string is not a good trade. The header records the catalog's bare file
  name (resolved against the snapshot's directory) and the SHA-256 of its bytes
  as published, so `sha256sum` on the release asset gives the same string.

- **Set after export, by `samyama catalog-build … --link`.** The catalog is
  built by running queries against the snapshot, so it cannot exist when the
  snapshot is written. `--link` rewrites line 0 only; every later line is copied
  through unchanged, so the restored graph is the same. An encrypted snapshot
  is refused — link before encrypting.
- **Checked by `samyama verify`.** With a link, `--queries` may be omitted and
  the named file beside the snapshot is used; either way a catalog whose SHA-256
  differs is refused before any query runs, and a named catalog that is missing
  is an error, not a skipped check. `samyama catalog-gate <catalog> --snapshot
  <file>` refuses a pair that is unlinked or mismatched.
- **Additive, no version bump.** Absent means no catalog is promised, and the
  key is not written at all, so a snapshot without a catalog is byte-for-byte
  what it was before. Older readers ignore the key.
- **Editing the catalog means re-linking.** That rewrites the header (a
  recompression pass, not a re-import); the old digest no longer matching is
  the point of the field.
- **The catalog, not the header, says whether it may be published** (#1159).
  `catalog-build` stamps it with the snapshot's `tenant` and `publishable`
  (`true` only under `--release`), and `catalog-gate` refuses anything else.
  Stamped in the catalog because the stamp is about the questions, and the
  header's SHA-256 already binds the two; see `docs/DATA-HANDLING.md`.
- **A release catalog's samples are checked against the data's licence**
  (#1159, TRUST-03). A sample is drawn from the graph, so it is an excerpt:
  `catalog-build --release`, and `catalog-gate --snapshot`, refuse a string
  sample or enum value found only on rows marked `__redistributable = false`
  or derived from one (`samyama::provenance`).

**Each catalog entry records its work** (`work`, added 2026-10-01 for #1156):
the rows every operator produced, summed, when the entry ran with its sample
values at build time. `run_template` holds a call with caller-supplied values to
`max(10 x work, 10,000)` rows and refuses past it, naming the values. Measured
rather than read off the planner because the default planner path records no
plan cost. Optional in the file, so older catalogs still load and verify, but
`catalog-gate` refuses a release catalog with an entry that lacks it.

**Catalogs ship with three published KGs** (#1154): `case_studies/<kg>/<kg>.sgqueries`
for health-systems, dbms-research and surveillance, built from each
`questions.json` with `--release`, and checked weekly against the pinned
published snapshot by `.github/workflows/kg-catalogs.yml` (`catalog-gate
--kg08` and `verify`). `samyama queries run <catalog> --snapshot <s> --entry
<id> --param k=v` runs one template through `run_template`. The published
snapshots predate the header link, so linking them is a re-upload of each
asset with `catalog-build ... --link`; until then `verify` takes `--queries`.

**A server serves a graph's catalog over HTTP** (#2026).
- `POST /api/queries/import` (multipart `file`, needs write) loads a catalog for a graph. Every entry is checked as at build time, and an entry whose query writes is refused, so the whole file is refused.
- `GET /api/queries?q=&difficulty=` lists the entries with their parameters. `q` keeps an entry when every word appears in its question or one of its paraphrases.
- `GET /api/queries/:id` adds the entry's Cypher and its work ceiling.
- `POST /api/queries/:id/run` with `{params}` runs the entry through `run_template_in` in `RunMode::Api`. Over HTTP an omitted parameter is refused (`param_missing`) instead of taking its sample, as the CLI does. Refusals carry a `code` (`param_missing`, `param_unknown`, `param_type`, `param_not_allowed`, `work_ceiling`, `no_catalog`, `query_not_found`) and the fields that name the input at fault.
- `POST /api/snapshot/import` takes an optional `queries` part. It is checked against the header's `queries.sha256` before anything is written, and a mismatch is a 409 `catalog_mismatch`. Every import drops the graph's previous catalog. The response's `queries: {linked, expected_file, sha256, loaded}` tells a client whether to ask for the file.
- On persistent (non-`--ephemeral`) servers, loaded catalogs are saved per graph in RocksDB (preserving the exact uploaded bytes and SHA-256), restored and re-validated at start-up, and deleted when a snapshot import drops the graph's catalog (#2679).

**A read-only snapshot may carry materialized results** (`read_only`,
`results: {file, sha256}`, added 2026-10-01 for #1158). A second sidecar,
`<kg>.sgresults` (`samyama.results/1`), beside the catalog; the body format does
not change, and neither key is written unless set, so every existing snapshot
is byte-for-byte what it was.

- **Read-only only.** `samyama snapshot-read-only` sets the flag; `results-build`
  refuses without it, and nothing is served for a snapshot without it.
  `snapshot-read-only --off` withdraws the flag and unlinks the results.
- **Bound to the epoch.** The loaded results bind to the store's epoch right
  after restore. The first write bumps it, and from then on nothing is served
  and a warning is logged once — the result cache's coarse rule, with no
  dependency tracking.
- **Capped, smallest first.** A per-result cap (64 KiB by default) and a total
  cap: the lesser of `--max-total-bytes` and `--max-total-pct` of the snapshot
  file (5% by default). Answers are admitted smallest first, so scalars and
  aggregates go in before row sets, and what did not fit is listed with the
  reason. `results-build` and `verify` both print what was used against both caps.
- **Re-verified.** The build executes every entry and refuses the whole file
  if any answer disagrees with the catalog. `verify` re-executes every stored
  answer. Loading refuses a file whose bytes are not the linked ones, which
  answers a different catalog, or whose stored rows no longer match their own
  SHA-256.
- **Exact match, bypassable, disclosed.** An answer is served only for its own
  Cypher with exactly its sample values. `queries run --computed` bypasses it,
  and the trailer line says `"source": "materialized"` or `"computed"`
  (TRUST-06). Only `queries run` consults the file: the query engine, the
  server and every benchmark never do, so a benchmark measures the engine, not
  the file.

**The file carries the index catalog** (`"t":"i"`, added 2026-09-29 for #1506).
One line right after the header, holding every property index, unique
constraint, full-text index and vector index the exporting store declared, as
the same `IndexDefinition` records the RocksDB catalog persists (ADR-029). Until
then the loss report listed these declarations as dropped, and the HTTP import
*rediscovered* vector indexes from embedding-shaped properties — which lost the
index's name and quantization, forced the metric to cosine, and invented an
index over any float list nobody had indexed.

- **Declarations only; import rebuilds.** Import re-declares each definition
  after the rows are in and builds it from them. No index contents are in the
  file, so a restored index cannot disagree with the rows it indexes.
- **Written even when empty.** Presence is the signal: a file with the line says
  exactly which indexes exist, including "none", and import declares those and
  no others. A file without it (written before #1506, or by another tool) says
  nothing, and `/api/snapshot/import` keeps the old rediscovery for it.
- **No version bump.** The line is additive, like the hierarchy declarations
  (`"t":"h"`, ADR-035): an older reader skips it and behaves exactly as it did
  before — it rediscovers vector indexes and restores nothing else — so a new
  file on an old build is no worse than an old file was.
- **Collisions keep the target's definition.** A definition identical to one on
  the target is re-declared (which rebuilds it over old and imported rows
  alike). One that differs — the same vector (label, property) at another
  dimension, metric, quantization or name, or a full-text name bound to another
  label or property — is skipped and counted in `ImportStats::index_conflicts`:
  the rows already there were indexed under the target's definition.

**The header can say where the data came from** (`sources`, added 2026-10-21 for
#1911). One entry per input a converter read (`samyama convert`, #1905), so a
converted file explains itself and can be converted back:

```json
"sources": [{"format": "turtle", "file": "cso.ttl", "sha256": "…",
             "converter": "samyama-convert 1.12.0", "mapping": {…}}]
```

- **Additive, no version bump.** Absent when empty, as `queries` and
  `read_only` are, so a header with no sources is written exactly as before
  and a header written before #1911 reads with none. `mapping` is the resolved
  mapping (#1910), omitted when none applied. `file` is a bare name, never a
  path, for the same reason as `queries.file`.
- **A list, carried by the graph.** Import adds a snapshot's sources to the
  store (`GraphStore::snapshot_sources`), only once the import has succeeded,
  and every export writes them back. Two converted files imported into one
  tenant and exported again keep both entries.
- **Never claimed silently.** The store remembers its data epoch when sources
  were recorded. An export at a later epoch -- the graph changed after it was
  converted -- keeps the sources and adds `sources_may_be_stale` to `dropped`,
  so the header says where the data started, not that it still matches.
- **Once stale, stale.** The flag is kept until the graph is cleared: an
  import of a snapshot whose header already carries `sources_may_be_stale`
  stays flagged, and adding sources after an edit does not make the earlier
  ones current. Two imports with no edit between them stay current, because an
  import judges the sources already held before its own writes.
- **Shown by `samyama verify`**, one line per source.

**The header can carry the graph's node style** (`icons`, added 2026-11-23 for
#2029): icon, colour and caption per label, colour per relationship type, so
every client draws a label the same way:

```json
"icons": {"format": "samyama.icons/1",
          "nodes": {"Country": {"color": "#2563EB", "icon": "lucide:Flag", "caption": "name"}},
          "edges": {"IN_REGION": {"color": "#94A3B8"}}}
```

- **Embedded, not a sidecar.** Unlike `queries` and `results`, a style is
  small (capped at 64 KiB and 1024 entries) and rarely changes, and losing it
  because a second file was left behind is the failure it exists to prevent.
  Additive like `sources`: absent when the graph has no style, so such a
  header is written exactly as before. The version stays 2.
- **Never fails an import.** An unknown `format`, or a style over the cap, is
  skipped whole; a bad field (a colour that is not `#RRGGBB`, an icon that is
  not `lucide:<Name>`) is dropped, and an entry with no valid field left is
  dropped. Each is a warning in the import's `icons` report.
- **Replaced, not merged.** Import loads the header's style as the graph's
  (`GraphStore::icon_style`), leaving out labels and relationship types the
  schema lacks and listing them as `unknown_labels` / `unknown_edge_types`. A
  header without a style clears the graph's, the same rule as the catalog
  (#2026). Every export writes the current style back.
- **Set offline or live.** `samyama snapshot-icons <snap> --init | --from
  <style.json> | --clear` rewrites only the header; `--init` fills every
  unstyled label with Insight's default colour and icon and keeps the rest.
  `GET /api/icons` serves the style and `PUT /api/icons` (write role) replaces
  it, refusing a body with any mistake; the next export carries it.

Properties are encoded as JSON values. Edge records ("stub edges") carry only `id, src, tgt, type, props` — endpoint/type metadata, no creation timestamps in v2.

### Typed values

A string, integer, finite float, boolean, null, list or map property is the JSON value
of the same kind; lists and map values are encoded recursively. Every other
`PropertyValue` is a JSON object whose `__type` names it (#1907). The codec is
`samyama::snapshot::codec::{property_to_json, json_to_property}`, public so a
converter outside the server calls it rather than copying this table.

| `__type` | Fields | `PropertyValue` | Meaning |
|---|---|---|---|
| `DateTime` | `value` (i64) | `DateTime` | milliseconds since the Unix epoch, UTC. The original temporal form, kept unchanged so snapshots written before #689 still read |
| `Date` | `days` (i32) | `Date` | days since 1970-01-01 |
| `LocalTime` | `nanos` (i64) | `LocalTime` | nanoseconds since midnight |
| `Time` | `nanos` (i64), `offset` (i32) | `Time` | nanoseconds since midnight; offset from UTC in seconds |
| `LocalDateTime` | `secs` (i64), `nanos` (u32) | `LocalDateTime` | seconds since the epoch with no zone, plus a sub-second part |
| `ZonedDateTime` | `secs` (i64), `nanos` (u32), `offset` (i32), `zone` (string or null) | `ZonedDateTime` | an instant, its offset in seconds, and the IANA zone name when there was one |
| `Duration` | `months`, `days`, `seconds` (i64), `nanos` (i32) | `Duration` | the four components kept apart, as Cypher keeps them |
| `Vector` | `value` (array of numbers) | `Vector` | an `f32` embedding |
| `Float` | `value` (`"INF"`, `"-INF"` or `"NaN"`) | `Float` | a non-finite `f64`, which JSON cannot hold as a number. A finite float stays a plain JSON number |

Reading rules, which a second implementation must follow to agree with this one:

- **A missing or mistyped required field is not defaulted.** For every tag except
  `Duration`, the object is then read as a plain map, so a damaged record does
  not become the epoch. `Duration`'s four fields each default to `0`;
  `offset` defaults to `0` and `nanos` (for `LocalDateTime` / `ZonedDateTime`) to
  `0` when absent.
- **An unknown `__type` is a plain map.** That keeps a newer writer's tag
  readable as data by an older reader, with the tag visible.
- **Strings are trimmed on import.**
- **One ambiguity is inherent.** A user's map property that holds a `__type` key
  naming one of these tags, with that tag's fields, reads back as the typed
  value. No tag is reserved against user data; a map shaped exactly like a typed
  value is the one input that does not round-trip.

### Writing a file from a standalone store

`samyama::snapshot::write_file(&store, path, &WriteOptions)` writes any
`GraphStore`, with no server (#1907). It creates parent directories, writes
`<path>.tmp`, syncs it, and renames it over `path`, so a crash or an export
error never leaves a truncated `.sgsnap` that a later import would read as
short. It returns the export's `ExportStats`, `dropped` included.

### v3: Parquet, opt-in (#1099)

v3 is a second container for the same content, written only when asked for:
`WriteOptions { version: 3, .. }`, `samyama convert --sgsnap-version 3`, or
`POST /api/snapshot/export?version=3`. **v2 stays the default** everywhere, and
import reads v1, v2 and v3 without being told which, by looking at the file's
first block.

```
tar(  manifest.json
      nodes/00000-<label>.parquet ...     one per first label (sorted); unlabelled last
      edges/00000-<type>.parquet ...      one per relationship type
      <end-of-archive> )
```

- **One file, not a directory.** Every path that moves a snapshot -- HTTP
  upload, `gh release upload`, S3, encryption at rest -- moves one stream. The
  container is plain ustar (GNU base-256 sizes past 8 GiB), so `tar xf` gives
  the directory back and DuckDB or Polars read each member as ordinary
  Parquet: `SELECT * FROM 'nodes/00000-Person.parquet'`.
- **`manifest.json` comes first** and carries everything a v2 file says
  before its first node line: the header (the same `SnapshotHeader`, with
  `version: 3`, so the loss report, sources, structures, `queries`,
  `read_only` and `results` all mean what they mean in v2), the index catalog,
  the hierarchy declarations, and the member list with each file's label or
  type and row count. `layout` is `samyama.sgsnap.v3/parquet`. Reading the
  header reads one small member and none of the data.
- **Columns mirror the store's columns (ADR-021).** One column per property key
  the file's rows carry. A key whose values all have one simple type in that
  file is typed: String `Utf8`, Integer `Int64`, Float `Float64`, Boolean,
  Date `Date32`, DateTime `Timestamp(ms, UTC)`, LocalTime `Time64(ns)`, Vector
  `List<Float32>`. Anything else -- arrays, maps, durations, zoned and offset
  times, explicit nulls, or a key whose type differs between rows of one file
  -- is a `Utf8` column holding the same JSON codec as v2 (§Typed values). An
  absent property is a Parquet null. Each column's Arrow metadata carries
  `samyama.key` (the property name) and `samyama.type`; the reader goes by the
  metadata, never the column name, which differs from the key only when the
  key collides with a system column.
- **System columns.** Nodes: `_id`, `_labels` (all labels, sorted),
  `_created_at`, `_updated_at`. Edges: `_id`, `_src`, `_tgt`; the rows that
  came from the edge arena (with properties) come first, in id order, and the
  manifest's `full_rows` says how many; the bulk-loaded (stub) rows follow.
- **Compression** is zstd inside Parquet. `compression_level` is a gzip
  setting and does not apply.
- **Import has one implementation.** A v3 file is read as the JSON-lines
  stream a v2 file decompresses to: header, catalog, hierarchies, nodes merged
  back into id order across the label files, the arena edges merged into id
  order, then the stub edges. The v2 importer reads that, so dedup, merge
  policies, quotas, rollback and the index catalog behave identically. A v3
  file imports to the same graph as the v2 export of the same store -- with
  one exception: stub edges of different types are read type by type, so when
  their types interleave a fresh import numbers them in a different order than
  a v2 import would. The relationships are the same.
- **Integrity.** Every member must be present and listed, every row count must
  match the manifest, tar header checksums are checked, Parquet checks its own
  footers, and the end-of-archive marker is required: a truncated or damaged
  file is refused, and the import rolls back. Encryption (REL-09) wraps a v3
  file exactly as it wraps a v2 one. `edit_header` (relinking a query
  catalog, results, `read_only`) rewrites the manifest and copies every data
  member byte for byte. `samyama verify`, the content hash, the key and PII
  scans and the schema diagram read v3 through the same stream as import.

## Consequences

### Positive
- Streamable in O(1) memory per line on both export and import.
- Human-debuggable (`zcat foo.sgsnap | head | jq`).
- Works with existing `gh release upload` / S3 tooling.
- v2 is 30–60 % smaller than v1 because edge stubs replace fully-populated edge records.

### Negative
- **2–3× larger** than a binary equivalent (Cap'n Proto). At KG sizes >100 GB this is real S3 egress money.
- **No checksum** on the body. A truncated upload decompresses cleanly to a partial graph and silently imports.
- **No explicit format-version magic** beyond the header line; if a tool strips the header (e.g., concatenation) the importer has no way to detect it.
- **Edge timestamps are dropped** in v2 (`created_at` / `updated_at` for edges).
- JSON typing flattens Cypher types (Int 32 vs 64; Date vs DateTime).

## Alternatives Considered

| Option | Rejected because |
|--------|------------------|
| RocksDB `BackupEngine` | Bit-perfect but locked to RocksDB major version, blocks columnar-on-import. |
| Cap'n Proto / FlatBuffers | Faster, smaller, schema-versioned — but no human-readable debug story. Re-evaluate as `binary: true` mode in v3. |
| Parquet / Arrow as the only format | Columnar export — strong analytics fit, awkward for high-cardinality edge type. Shipped as the opt-in v3 container (#1099) beside v2, not instead of it. |
| Neo4j-style dump-load | Closed format, vendor lock-in. |

## Follow-ups

v3 (#1099) is the Parquet container above. It settles two of the items this
list used to propose for "v3": zstd compression (inside Parquet), and a
structure that survives damage at the file head (the tar checksums, the
manifest's member list and the required end marker). The rest still stand:

1. **SHA-256 footer line** over the body. CLI `sgsnap verify`.
2. **Optional binary mode** via header flag `binary: true` → length-prefixed Cap'n Proto frames.
3. **Round-trip edge timestamps** (additive — v2 readers ignore the new fields).
4. **Making v3 the default**, once it has been measured against v2 on the
   published KGs for size and import time. Not done here: nothing that reads
   `.sgsnap` today should meet a new format it did not ask for.

## References

- Code: `samyama-graph/src/snapshot/format.rs`, `src/snapshot/persist.rs`
- Wiki: [[storage-snapshot-format.md]], [[reference_snapshots_s3.md]]
- Related ADRs: ADR-024 (Edge Arena Removal — drove the v1 → v2 stub-edge transition), ADR-021 (Columnar Property Store — properties land in columns on import).

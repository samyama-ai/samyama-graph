# Moving data in and out

Current converter support on this branch · `samyama convert` (#1905)

Every route in and out of Samyama goes through one file format, `.sgsnap`, in
two steps:

1. **File ↔ `.sgsnap`**, offline, with `samyama convert`. No server, no
   network, one command per file.
2. **`.sgsnap` ↔ server**, with the snapshot endpoints.

```bash
# In: someone else's format -> a snapshot -> a running server
samyama convert graph.json graph.sgsnap --report report.json
curl -X POST http://localhost:8080/api/snapshot/import -F file=@graph.sgsnap

# Out: a running server -> a snapshot -> someone else's format
curl -X POST http://localhost:8080/api/snapshot/export -o graph.sgsnap
samyama convert graph.sgsnap copy.sgsnap
```

Keeping the two apart is deliberate. A conversion can be run, checked and
re-run without touching a database, and the snapshot in the middle is a file
you can diff, checksum, keep and import into more than one server.

`/api/snapshot/import` needs the `admin` role. See
[LEAVING-SAMYAMA.md](./LEAVING-SAMYAMA.md) for what a snapshot carries and
[DATA-HANDLING.md](./DATA-HANDLING.md) for encrypted snapshots.

---

## What converts to what

`samyama convert --formats` prints this table from the converter itself. It
is the authority, and `crates/samyama-convert/tests/readme.rs` holds the crate
README's copy of it to the code.

| Format | Extensions | Read | Write |
|---|---|---|---|
| `.sgsnap` | `.sgsnap` | yes | yes |
| Turtle | `.ttl` | no | no |
| N-Triples | `.nt` | no | no |
| RDF/XML | `.rdf`, `.owl`, `.xml` | no | no |
| JSON-LD | `.jsonld` | no | no |
| Neo4j `apoc.export.json` | `.json` | yes | no |
| GraphML | `.graphml` | no | no |
| CSV directory (`neo4j-admin import` layout) | a path with no extension | no | no |

Every conversion has `.sgsnap` at one end or the other. Convert A → B as
A → `.sgsnap` → B, so each step's losses are reported separately.

A "no" is refused by name, with exit 2, before the input is opened. It never
reads approximately. JSON-LD is not read because the engine's JSON-LD parser
does not exist yet. N-Quads and TriG are not offered: a Samyama graph is one
graph, and named graphs would be dropped.

---

## The command

```bash
samyama convert <input> <output> [--from FMT] [--to FMT]
                                 [--missing-endpoints fail|placeholder|drop]
                                 [--report report.json] [--require-lossless]
samyama convert --formats
```

- The format comes from each file's extension. `--from` and `--to` override
  it, for example for an output named `graph.bin`.
- `--missing-endpoints` decides what happens to a Neo4j relationship whose
  endpoint the file never defines. `fail` (the default) exits 65 and names the
  id. `drop` leaves the relationship out and reports it. `placeholder` keeps
  it against an `Unresolved` node holding the missing id as `neo4j_id`, which
  is also reported.
- `--report` writes what each step read, wrote and dropped as JSON. It is
  refused (exit 2) when it names the input or the output, under any spelling
  of the path.
- Outputs are written whole or not at all: to a new staging file beside the
  output, then renamed into place. An existing `<output>.tmp` is never
  touched.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | Converted. |
| 1 | Converted, but `--require-lossless` was given and something was dropped. The output and the report are still written. |
| 2 | Usage: an unknown or unsupported format, a bad flag, a bad mapping file, a report path that is a graph path. Nothing was read. |
| 65 | The input could not be parsed as its format, or a Neo4j relationship's endpoint is missing under `--missing-endpoints fail`. |
| 66 | The input could not be opened. |
| 73 | The output could not be written. |

---

## Parquet tables into a graph

`convert` moves one graph file to another. A **set of Parquet tables** --
one file per kind of node, one per kind of relationship, the way a lakehouse
keeps them -- becomes one graph with a mapping (#2101):

```yaml
nodes:
  - file: people.parquet
    label: Person
    id: person_id                 # the key relationships refer to; unique per label
    properties: [person_id, name, emb]   # optional; default every column
    rename: {person_id: id}       # optional
  - file: cities.parquet
    label: City
    id: code
edges:
  - file: lives_in.parquet
    type: LIVES_IN
    source: {label: Person, column: person}
    target: {label: City, column: city}
    properties: [since]           # optional; default every column but the two ends
    on_missing: fail              # or skip: a row whose end no node has
```

```bash
samyama import parquet --mapping graph.yaml --out graph.sgsnap
```

or, against a running server, with the files under its import directory
(`LOAD CSV`'s rules):

```cypher
CALL db.lakehouse.project({
  nodes: [{file: 'people.parquet', label: 'Person', id: 'person_id', rename: {person_id: 'id'}},
          {file: 'cities.parquet', label: 'City', id: 'code'}],
  edges: [{file: 'lives_in.parquet', type: 'LIVES_IN',
           source: {label: 'Person', column: 'person'},
           target: {label: 'City', column: 'city'}}]
})
YIELD nodes_projected, edges_projected, edges_skipped, files, elapsed_ms
```

The map is the YAML mapping above, written as a Cypher map.

- Columns keep their Arrow types as `LOAD PARQUET` reads them: integers,
  floats, dates, timestamps (with their zone) -- and an embedding column
  (`FixedSizeList<Float32>`) as a **vector**, ready for a vector index.
- Every node table is loaded before any relationship table, so a
  relationship may name a node from any file.
- **All or nothing.** A missing column, a column with no property type, a
  duplicate key, or a relationship end no node has (under `on_missing: fail`)
  refuses the projection with the file and column named, and the nodes it had
  already made are removed.
- The CLI's exit codes are `convert`'s: 0 written, 2 usage, 65 the mapping or
  a table refused, 66 the mapping unreadable, 73 the output unwritable.

- It creates nodes and relationships directly rather than running a
  statement per row: 100,000 nodes and 300,000 relationships in 0.91 s against
  5.95 s for the equivalent `LOAD CSV` statements, 6.5x faster
  (`benches/parquet_vs_csv_ingest.rs`, release, on a loaded host -- compare
  ratios, not seconds).

Local files only: `s3://`, `gs://`, Iceberg and Delta tables are not read.

## Pending converter extensions

RDF mapping and presets (#1952), RDF input/output (#1954), and GraphML/CSV
output (#1942) are separate pull requests. Their commands and loss-report
fields are not available at this branch's head. Use `samyama convert --formats`
to inspect the capabilities of the binary you actually run; do not assume
that a v1.12.0 version string includes these pending extensions.

For the supported Neo4j route, review the JSON report for null properties,
unknown records, malformed lines, and missing endpoints before importing the
snapshot. `--require-lossless` exits 1 when a conversion reports a loss.

---

## Library use

The command is a thin layer over `samyama_convert` (and `samyama::convert`
inside the engine):

```rust,ignore
use samyama_convert::{convert, Options};

let report = convert("graph.json".as_ref(), "graph.sgsnap".as_ref(), &Options::default())?;
for loss in report.dropped() {
    eprintln!("{} {}: {}", loss.count, loss.what, loss.detail);
}
```

`read` and `write` work on a `GraphStore` and any reader or writer, for a
conversion that is part of a larger program. See the crate's
[README](../crates/samyama-convert/README.md).

---

## Where to go next

- [MIGRATING-FROM-NEO4J.md](./MIGRATING-FROM-NEO4J.md): bringing a Neo4j
  graph across, and the queries with it.
- [LEAVING-SAMYAMA.md](./LEAVING-SAMYAMA.md): every way out, and what each
  costs.

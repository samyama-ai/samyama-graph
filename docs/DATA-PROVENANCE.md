# Where a row came from, and whether it may leave

Two different things are called provenance and only one of them is on this page.

| | Question | Where it lives |
|---|---|---|
| **Execution** provenance | which build, which snapshot answered this query | `engine_version` and `snapshot_version` on every query response ([#1035](https://github.com/samyama-ai/samyama-graph/issues/1035)) |
| **Data** provenance | which source this fact came from, under what licence | this page |

Execution provenance is a fact about a run. Data provenance outlives every run
and follows the row into an export, which is why it lives in the data.

---

## Five reserved property keys

```cypher
CREATE (f:Fact {
  name: 'median_income_2026',
  __source_uri:     'https://census.example/2026',
  __source_version: 'release-2026-03',
  __retrieved_at:   '2026-04-01T00:00:00Z',
  __license:        'CC0-1.0',
  __redistributable: true
})
```

| Key | Meaning |
|---|---|
| `__source_uri` | where the fact came from |
| `__source_version` | the version, revision or release of that source |
| `__retrieved_at` | when it was fetched |
| `__license` | the licence the source grants |
| `__redistributable` | whether this row may leave, as a boolean |

They are properties, not a parallel store, for one reason: **properties survive
every path a row already takes.** A snapshot, an RDF export, a CSV, a GraphML
file and a plain `RETURN n` all carry properties. A sidecar table would have to
be threaded through each of those and would be forgotten by the sixth.

`__source_uri` without `__source_version` is **not reproducible**. "From
Wikidata" does not let anyone fetch what the row was built from; "from Wikidata,
dump 2026-08-01" does. The report counts these separately.

---

## Absence is not permission

`__redistributable` has three states, not two:

| Value | Meaning |
|---|---|
| `true` | may leave |
| `false` | may not |
| *absent* | **unknown** — nobody has said |

Unknown is a real answer. Every row in an existing graph is unknown, so reading
that silence as `true` would mark a whole database redistributable because
nobody said otherwise, and reading it as `false` would empty every export on the
day this shipped.

So the caller chooses:

```bash
cargo run --release --example provenance_report -- --policy require-permission
```

| Policy | Emits | Is it a guarantee? |
|---|---|---|
| `count-only` (default) | everything, counting what is unmarked or forbidden | no — it changes nothing, by design |
| `withhold-forbidden` | drops rows marked `false`; **unmarked rows still leave** | no |
| `require-permission` | only rows marked `true` | **yes** |

Only the third is a guarantee, and the difference is the unmarked row — which is
most rows in most graphs. The report always prints how many, so the gap between
the policy you chose and the guarantee you wanted is a number rather than an
assumption.

A misspelt policy is an error, not the default. `--policy require-permision`
exits non-zero rather than quietly emitting everything, because that is how a
licence guarantee is lost to a typo.

---

## The derivation path

A derived fact names what it rests on with `DERIVED_FROM`:

```cypher
CREATE (d:Derived {name: 'median_income'})
CREATE (d)-[:DERIVED_FROM]->(census)
CREATE (d)-[:DERIVED_FROM]->(survey)
```

`provenance::derivation_path` walks those edges breadth-first and returns every
step with its own provenance and redistribution marking:

```
  depth 0 node 1    Derived    (no source)                  [no licence]
  depth 1 node 2    Source     https://census.example/2026  [CC0-1.0]
  depth 1 node 3    Source     https://panel.example        [proprietary]
  depth 2 node 4    Source     (no source)                  [no licence]
```

Three things it deliberately does:

- **Only `DERIVED_FROM` edges.** A walk over every edge would return the whole
  connected component and call it a derivation — an answer that is always
  available and never true.
- **Returns steps that recorded nothing.** The derived fact above has no
  provenance of its own. An empty entry says "this step recorded nothing", which
  *is* the answer; dropping it would silently shorten the chain.
- **Terminates on a cycle.** A derivation graph is a claim made by whoever built
  it, and nothing stops them claiming a cycle. A governance query that hangs is
  the worst way for one to fail.

---

## The other provenance: what a model wrote (`_generated`)

The keys above say where data came *from*. They say nothing about whether a
human or a language model put it there, and until #1413 nothing did: a value
promoted out of enrichment quarantine was written onto the real property with no
marker at all, and an edge materialized from a model's list of targets carried
nothing whatsoever.

`_generated` is the reserved key for that question. It is a map, so **one**
predicate answers it for every shape:

```cypher
// no model wrote this node's data
MATCH (n) WHERE n._generated IS NULL RETURN n
// no model drew this edge
MATCH (a)-[r]->(b) WHERE r._generated IS NULL RETURN r
```

| field | meaning |
|---|---|
| `created` | the node or edge itself was produced by a model |
| `properties` | the properties whose *current* value was produced by a model |

Three rules decide where it goes.

- **Written at promotion, not at quarantine.** A quarantined answer is not in
  the graph. Marking it would mark a value the engine has not believed.
- **On the artifact the model made, and no further.** A node the model drew an
  edge *from* is not marked: its own data is ingested. Tainting it would make
  the exclusion predicate hide real rows and make a retraction look like a
  delete.
- **Off again on retraction.** `agent::enrich::retract` removes promoted
  properties, deletes materialized edges, and deletes target nodes the model
  created once nothing else points at them — a node the model merely *named*
  stays. The quarantine entry survives with its status back at
  `pending_verification`: retraction withdraws the belief, not the evidence.

`retract` is a compensating pass, not a transaction. The engine has no
statement-level rollback (LANG-07), so a failure part-way through leaves a
partly-retracted graph.

`examples/agentic_enrichment_demo.rs` used to bypass this path entirely,
asking a model for Cypher and executing the lines that began `CREATE` or
`MATCH` (#1413). It now runs `detect_gaps → fill → quarantine → verify →
retract` and nothing else, and `tests/gak_demo_writes_are_governed.rs` runs the
demo binary and asserts the graph it leaves behind. The demo takes `--offline`,
which substitutes fixed answers at the point `fill` would have returned so the
shipped path can be checked without a model.

Still not done: no HTTP endpoint exposes `retract` (`/api/enrich` and
`/api/verify` exist), and the confidence written into quarantine is the constant
`LLM_DEFAULT_CONFIDENCE = 0.4` for every answer rather than anything the model
reports.

---

## What a merge folded together (`_merged_from`)

A snapshot import with `dedup_key` folds an incoming node into an existing one
that shares the key. Until #1796 the result was a single flat node: both sides'
properties in one map, with nothing to say which came from where, which node
was absorbed, or that a merge had happened at all. A wrong merge (two drugs that
share a name) could not be taken back.

Now each merge appends one record to the surviving node's `_merged_from`
property, oldest first:

```cypher
MATCH (n) WHERE n._merged_from IS NOT NULL
RETURN n.name, size(n._merged_from) AS merges
```

Each entry is a JSON object, stored as a string, because a property holds
scalars or lists of scalars and a list of maps is refused.

| field | meaning |
|---|---|
| `source`, `snapshot_created_at` | the snapshot's tenant and when it was written (its header) |
| `imported_at` | when the merging import ran |
| `absorbed_id` | the absorbed node's id inside the snapshot |
| `key` | the dedup key that matched |
| `labels`, `labels_added` | the absorbed node's labels, and the ones the survivor gained from it |
| `properties_added` | properties the survivor did not have and took from it |
| `properties_shared` | properties both held with exactly the same value |
| `properties_discarded` | properties where the survivor's value was kept: the absorbed node's value |
| `edges` | edges the import attached through the absorbed node: id, which end, type |
| `edges_collapsed` | incoming edges dropped as parallel to an existing one (`merge_edges`) |

`POST /api/snapshot/unmerge` reverses the newest record. The body names the node
by `{"node_id": 7}` or by properties it carries, `{"name": "Pregabalin"}`. Only
nodes with a record are candidates, and two candidates are refused with their
ids rather than guessed between. The absorbed node comes back as a node of its
own, with its labels, its properties (including the values the merge had
overruled) and its edges. The survivor loses exactly what the merge added.
From Rust: `samyama::snapshot::unmerge::unmerge(&mut store, node)`.

Rules:

- **Newest first.** A later merge can rest on an earlier one: a property the
  first merge added is already there for the second, which records it as
  shared. Undoing the first while the second stays would pull it from under
  the second.
- **Moved, not copied back.** A property the merge added goes back to the
  restored node with its value *now*, so an edit made after the merge goes
  with it.
- **On by default.** `?merge_provenance=false` on the import (or
  `import_tenant_with_merge_options(.., false)`) merges as before, one way.
- **Journalled.** The record and the un-merge are ordinary writes. With a
  persistence layer both survive a restart.

Limits:

- Edge ids are this store's. The record travels with the node in an export,
  but in another store its edge ids name nothing useful. An edge whose type or
  ends no longer match is skipped and counted in `edges_missing`, never moved.
- The restored node gets a new id, and moved edges get new ids.
- There is no Cypher procedure for it yet. The record can be read from Cypher;
  undoing a merge goes through HTTP or Rust.

---

## How much of a published graph is traced (TRUST-04, KG-04)

```bash
samyama-cli snapshot provenance graph.sgsnap               # a table per snapshot
samyama-cli snapshot provenance *.sgsnap --min-ratio 0.99  # exit 1 below 99%
```

This reads a snapshot and reports, separately for nodes and edges, the share
traced to a source. A row can be traced in two ways:

- **On the row.** It carries the reserved keys above: `__source_uri`,
  `__source_version` and `__retrieved_at`.
- **By reference.** It carries `source` (or `__source`) naming the `id` of a
  `:Source` node, and that node, the source record, holds `uri`, `version`
  and `retrieved_at`. The details are then stored once per source rather than
  once per row. This is how cybersec-kg records them: ten source records, and
  a `source` on every node and edge.

A row is **traceable** when its source file, version and retrieval date are
known. That is TRUST-04's ratio. It is **fully traceable** when its
transformation step is known too, as `__transform` on the row or `transform`
on the record; that is KG-04's ratio. Each fact is also counted on its own.

The report also lists every source name rows use, and what its record lacks.
A name with no record at all is listed too. The row then says where it came
from, but nothing says what that source is.

Measured over twelve published snapshots on 2026-12-03:

| Snapshot | Nodes traced | Edges traced |
|---|---|---|
| cybersec-kg | 99.6% | 99.1% |
| the other eleven | 0% | 0% |

- **cybersec-kg:** the gap is one source, the synthetic OpenSecOps twin. Its
  record has no `uri` and no `retrieved_at`, because it is generated, not
  downloaded. Recording the generator and its run date as those facts would
  close it.
- **drug-interactions:** its edges carry `source` values (ChEMBL, PharmGKB
  and others) that name no record.
- **Transformation step:** no KG records one yet, so every KG's fully-traced
  share is 0%.

---

## What this does not do yet

- **Nothing enforces the keys.** `__license: 42` is accepted, as any property
  is. The reader coerces a string `"false"` to `false` because CSV, JSON and RDF
  imports all deliver booleans as text, but there is no schema and no validation.
- **Relationships carry no source provenance.** This model is node-level. An
  edge asserting a relationship between two differently-licensed sources has no
  licence of its own. The one exception is an edge a *model* drew: see below.
- **No export applies a policy by default.** `screen()` is available to every
  export path and `count-only` is the default everywhere, so nothing changes
  until a caller asks. Wiring `require-permission` into the snapshot and RDF
  exports is the obvious next step and is not done.

# Edge tier: the 1M-edge graph, the 50-query set, and the p95 harness (HW-03)

HW-03 asks a **Raspberry Pi 5 (8 GB)** to load a 1M-edge knowledge graph and
serve Cypher plus vector search at **p95 under 100 ms on a defined 50-query
set**. Three of those four things need no Pi, and they are here. The fourth —
the Pi — is the only thing still missing, so **HW-03 is not measured yet**.

## The graph

`examples/edge_tier_kg` writes it, deterministically (`--seed 1678`):

```text
cargo run --release --example edge_tier_kg -- --out edge-1m.sgsnap
```

| | count |
|---|---:|
| `Document {id, title, year, embedding}` — 64-d `Vector`, cosine index | 50,000 |
| `Author {id, name}` | 20,000 |
| `Topic {id, name, depth}` | 2,000 |
| `CITES` Document→Document | 700,000 |
| `ABOUT` Document→Topic (3 per document) | 150,000 |
| `SUBTOPIC_OF` Topic→Topic (a tree ten wide) | 1,999 |
| `WROTE` Author→Document | 148,001 |
| **edges** | **1,000,000** |

Property indexes on every `id`, carried in the snapshot. A document's embedding
is its first topic's centroid plus noise, so a vector search near a topic finds
that topic's documents (a test checks 9 of 10 hits at least).

## The 50-query set

`benches/edge_tier/queries.json`, generated from `examples/edge_tier_kg/graph.rs`
(`--queries`), so the parameters always name nodes the graph has:

| kind | queries | e.g. |
|---|---:|---|
| `lookup` | 10 | `MATCH (d:Document {id: $id}) RETURN …` |
| `one_hop` | 10 | citations, citing documents, authors, topics |
| `two_hop` | 8 | citation reach, co-authors, documents under a topic's subtopics |
| `aggregate` | 8 | per-year counts, most-cited in a topic, min/max |
| `vector` | 10 | `db.index.vector.queryNodes` top-10, half of them filtered by year |
| `vector_expand` | 4 | top-10 by vector, then to their authors |

`tests/edge_tier_query_set.rs` checks that the committed file is the generated
one, that the mix is as stated, and that **every query runs and returns rows** on
the same graph at 2% scale (which keeps every id the set names).

## The harness

```text
python3 scripts/edge_tier_p95.py --binary target/release/samyama \
    --snapshot edge-1m.sgsnap --json edge-p95.json
```

It starts the binary with no data directory, imports the snapshot over
`POST /api/snapshot/import`, runs each query once to warm it, then 20 passes of
the set (1,000 samples), timing each HTTP round trip with the query cache off.
A query that answers anything but 200 with rows fails the run: a fast empty
answer is not a fast answer. The record names the host; anywhere but a Pi 5 it
says `"is_pi5": false`, and its verdict is about that host, not HW-03.

## On a Raspberry Pi 5

1. Raspberry Pi OS 64-bit, 8 GB model, on its normal SD card or NVMe — what an
   edge site would run, not a tuned bench host.
2. `cargo build --release --bin samyama --example edge_tier_kg` on the Pi (or
   cross-build for `aarch64-unknown-linux-gnu`).
3. Write the snapshot and run the harness as above, with `--json`.
4. Publish the record next to this page, with the board's cooling (a Pi 5
   throttles at 85 °C without a fan) and the storage.

## What has been run

- The set, at 2% scale, in `tests/edge_tier_query_set.rs`: every query returns
  rows, in CI on x86-64 and ARM64.
- End to end at full scale with a **debug** build: the 1M-edge snapshot written,
  imported over HTTP into a server, and all 50 queries answered with rows. That
  shows the harness works; its timings are a debug build's and are not reported.
- **No latency figure is published yet**, from a Pi or anywhere else. A release
  baseline on the development machine was not recorded because that machine was
  heavily loaded by other work at the time, and a latency figure from a loaded
  host would mislead.

## Throughput per watt (HW-15)

HW-15 asks for sustained query throughput per watt, published for each tier.
`scripts/throughput_per_watt.py` measures it on the same graph and query set:

```text
sudo python3 scripts/throughput_per_watt.py --tier edge \
    --binary target/release/samyama --snapshot edge-1m.sgsnap \
    --energy rapl --json edge-tpw.json
```

It measures idle power first (the server loaded, nothing running), then runs
the set from `--clients` closed-loop clients for `--seconds` (5 minutes by
default), and reports queries/s, watts under load and at idle, **queries per
joule** in total (what a power budget pays for) and **above idle** (what the
run adds), and the same energy as **joules per 1,000 queries**,
the figure COST-08 (#1791) asks for per tier. One run answers both HW-15 and
COST-08. COST-08's other half, a constrained-client pattern and reference
sketch, is [CONSTRAINED-CLIENTS.md](./CONSTRAINED-CLIENTS.md) and
[`examples/esp32/samyama_esp32.ino`](../examples/esp32/samyama_esp32.ino).

| `--energy` | covers | reads | needs |
|---|---|---|---|
| `rapl` | CPU package | Linux powercap `package` domains, wrap-around undone; not `psys`, which already includes them | x86 Linux, usually root |
| `meter:FILE` | whole machine | an external meter's `unix_seconds,watts` CSV, trapezoid-integrated over each window | a USB meter or smart plug logging during the run; the only option on a Pi |
| `powermetrics` | CPU, GPU and ANE | macOS `Combined Power` | root |

**Compare only rows that cover the same thing.** A meter sees the whole machine;
RAPL sees the CPU package and leaves out memory, disk and power supply, so a Pi
on a meter and a server on RAPL are not comparable. The table says which it was.

**The clients run on the same machine as the server**, so their CPU time and
energy count against the engine. That matters most on a four-core Pi.

**With no readable source it exits 2 and writes nothing.** A per-watt figure
without an energy measurement is not a figure, so the script never estimates
one. On the hosts this was written on, none is readable (no RAPL on macOS, and
`powermetrics` needs root; the CI runners expose no counter), which is why
HW-15 is still unmeasured.

Publish one row per tier:

| tier | host | energy covers | queries/s | load W | idle W | queries/J | queries/J above idle | J/1,000 queries | J/1,000 above idle |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| _no measured row yet_ | | | | | | | | | |

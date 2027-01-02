# What it costs to run

Two figures and how to measure them:

- [Dollars per million queries](#dollars-per-million-queries) (COST-02, #1714):
  **$0.0011** for a point read, **$0.0067** for a 3-hop traversal and **$1.00**
  for an aggregation over the whole graph.
- [The smallest machine for 10 million relationships](#the-smallest-machine-for-10-million-relationships)
  (COST-05, #1789): **a `t3.medium` with 4 GB, $34.16 a month**.

Both were measured on 2026-12-31 on `dev` at `8eb304df`, on on-demand AWS
instances in Mumbai (`ap-south-1`), at that day's
[on-demand prices](https://aws.amazon.com/ec2/pricing/on-demand/). Prices differ
by region and change; the commands below give the figure for another machine.

# Dollars per million queries

## The workloads

All three run against a real server over HTTP, on a made-up graph of 100,000
people who each know about 10 others.

| Workload | Query |
|---|---|
| Point read | `MATCH (p:Person {uid: $uid}) RETURN p.name AS name, p.age AS age, p.city AS city`, with an index on `uid` |
| 3-hop traversal | `MATCH (p:Person {uid: $uid})-[:KNOWS]->()-[:KNOWS]->()-[:KNOWS]->(f) RETURN count(DISTINCT f) AS people` |
| Analytical aggregation | `MATCH (p:Person) RETURN p.city AS city, count(*) AS people, avg(p.age) AS age ORDER BY city`, over every person |

The first two ask about 1,000 different people in turn.

## Results

One `m7i.2xlarge` (8 vCPUs, 32 GB) at $0.4242 an hour, 5 minutes a workload:

| Workload | Queries per second | p50 | p99 | Clients | Dollars per million queries |
|---|---|---|---|---|---|
| Point read | 111,450 | 0.14 ms | 0.24 ms | 16 | $0.0011 |
| 3-hop traversal | 17,704 | 0.90 ms | 1.71 ms | 16 | $0.0067 |
| Analytical aggregation | 118.2 | 67.5 ms | 75.3 ms | 8 | $0.9965 |

These are for a machine kept fully busy. See
[what the figure includes](#what-the-figure-includes).

## Measure it

```bash
cargo bench --bench cost_per_million -- --json cost.json \
    --instance "m7i.2xlarge us-east-1 on-demand" \
    --price-per-hour <dollars> --price-source <https link to the price> --price-date <YYYY-MM-DD>
```

It takes about 20 minutes and does this for each workload:

1. Sends 1,000 requests and checks the rows against answers worked out without
   the server.
2. Tries 1, 2, 4 ... clients for 3 seconds each, up to four for each core, and
   takes the fewest that come within 5% of the best rate.
3. Holds that load for 5 minutes. Every reply must repeat the checked one.
4. Prices it: `1,000,000 / queries per second / 3600 x dollars per hour`.

It gives no cost for a workload if any reply was wrong, or if the last third of
the run was more than 10% slower than the first. The result cache is off.

**The price has to be real.** The instance, its price, a link to that price and
its date go together or not at all, and are saved with the result. On EC2 the
run stops if the host is not the instance named.

`cost_02_measured` in the JSON is true only for a priced run of 5 minutes or
more a workload in which all three held.

## What the figure includes

- **The load generator's own work.** It shares the host with the server, so the
  figure is a little higher than the server alone would cost.
- **Host time at full load only.** Storage, network traffic, backups and idle
  hours are extra. At half load each query costs twice as much.
- **This graph.** A larger one costs more for the aggregation, which reads
  every person, and may cost more for the others once it outgrows the CPU
  cache.

## Rates seen on a laptop

From before the priced run, to show that the measurement works. They have no
price, so no cost.

2026-12-27, 40 seconds a workload, on a laptop in normal use: Intel i9-9880H, 16
threads, 32 GB, macOS. Built without link-time optimisation.

| Workload | Queries per second | p50 | p99 | Clients |
|---|---|---|---|---|
| Point read | 48,643 | 0.6 ms | 2.1 ms | 32 |
| 3-hop traversal | 11,133 | 5.4 ms | 14.2 ms | 64 |
| Analytical aggregation | 69 | 219.1 ms | 386.4 ms | 16 |

An earlier 20-second run did not count for the aggregation: its last third ran
at 79% of its first. macOS was holding the CPU to between 54% and 79% of its
speed because of heat, and the 40-second run above held its rate. Measure on a
server, not a laptop.

# The smallest machine for 10 million relationships

The cheapest machine that serves a graph of 10 million relationships with a p95
under 50 ms.

## What it has to serve

1,010,000 people with about 10 million `KNOWS` between them, from a data folder
on disk, so the graph is still there after a restart. 20 queries a second for 5
minutes, in this mix:

| Share | Query |
|---|---|
| 60% | Point read, as above |
| 30% | 3-hop traversal, as above |
| 10% | Aggregation: how many of the people three `KNOWS` away live in each city, and their average age |

- **Each kind needs its own p95 under 50 ms.** One p95 over the whole mix would
  let half of the aggregations be slow.
- **The aggregation is around one person**, not over the whole graph as in
  COST-02. Reading a million people is a report, not something to expect of a
  small machine in 50 ms.
- **Queries are sent on a timetable**, whether or not earlier ones have been
  answered. Time spent waiting for a busy server counts.

The requirement gives the size and the p95. The rate, the graph and the
aggregation are choices made here; change them for all machines or none.

## Results

10,096,571 relationships, 5 minutes on each machine. The price is 730 hours and
a 16 GB gp3 disk ($1.46).

| Instance | Memory | A month | Memory at its peak | Slowest p95 | Result |
|---|---|---|---|---|---|
| `t3.small` | 2 GB | $17.81 | not known | none | failed: Linux killed the server while it loaded the graph |
| **`t3.medium`** | 4 GB | **$34.16** | 3.13 GiB | 4.8 ms | **passed** |
| `c7i.large` | 4 GB | $66.61 | 3.07 GiB | 3.0 ms | passed |
| `t3.large` | 8 GB | $66.87 | 3.18 GiB | 4.2 ms | passed |
| `m7i.large` | 8 GB | $78.88 | 3.24 GiB | 3.1 ms | passed |

- **Memory decides it, not speed.** Every machine that could hold the graph
  answered about ten times faster than the 50 ms limit.
- **4 GB leaves little to spare.** The server peaked at about 3.1 GiB, so a
  graph that will grow, or longer strings on each person, needs 8 GB.
- **The `t3` machines stayed within their CPU credits** at 20 queries a second.
  A steady higher rate may not.

## Measure it

Once, on a machine with plenty of memory (tried with 32 GB) and the same architecture (x86
or Arm) and operating system as the candidates:

```bash
cargo bench --bench minimum_deployment -- prepare --dir kit
```

That fills `kit` (about 1.4 GB) with the graph, 1,000 questions and their
answers, the server and this program. Copy it to each candidate, which needs no
Rust, and run:

```bash
kit/minimum_deployment measure --dir kit --json <instance>.json \
    --instance "<type region on-demand>" --price-per-hour <dollars> --disk-per-month <dollars> \
    --price-source <https link to the price> --price-date <YYYY-MM-DD>
```

Use a fresh copy of `kit` on each one. Then, with all the results in one place:

```bash
kit/minimum_deployment pick *.json
```

`pick` names the cheapest machine that passed, **only if a cheaper one was tried
and failed**. Otherwise it is just the cheapest one tried.

A machine fails if any reply is wrong, any p95 is 50 ms or more, or Linux kills
the server, which is what it does when memory runs out. A server that stops for
another reason is an error, not a result.

**Machines on CPU credits** (AWS `t3`, `t4g` and the like) can run fast for five
minutes and then slow down for the rest of the month. For those the run asks for
`--baseline-cpu`, the percentage they may use without spending credits, and
fails one that used more.

The monthly price is 730 hours plus the disk. Network traffic, a public address
and backups are extra.

## Seen on a laptop

From before the priced runs, to show that the measurement works. It has no price
and ran for one minute, so it is not a result.

2026-12-27, on the same laptop: 10,096,571 relationships, 20 queries a second.

| Query | p50 | p95 |
|---|---|---|
| Point read | 0.6 ms | 0.9 ms |
| 3-hop traversal | 1.5 ms | 2.4 ms |
| Aggregation | 3.5 ms | 5.4 ms |

The server took 26 seconds to load the graph and then held 4.2 GiB of memory on
macOS. **On Linux it peaks at about 3.1 GiB**, as in the results above, so do
not size a Linux machine from the laptop figure.

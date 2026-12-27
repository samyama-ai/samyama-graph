# What queries cost

Dollars per million queries for three workloads, and how to measure them
(COST-02, #1714).

**No dollar figure is published yet.** One needs a run on a host with a known
price, and there has not been one. The command below makes it.

## The workloads

All three run against a real server over HTTP, on a made-up graph of 100,000
people who each know about 10 others.

| Workload | Query |
|---|---|
| Point read | `MATCH (p:Person {uid: $uid}) RETURN p.name AS name, p.age AS age, p.city AS city`, with an index on `uid` |
| 3-hop traversal | `MATCH (p:Person {uid: $uid})-[:KNOWS]->()-[:KNOWS]->()-[:KNOWS]->(f) RETURN count(DISTINCT f) AS people` |
| Analytical aggregation | `MATCH (p:Person) RETURN p.city AS city, count(*) AS people, avg(p.age) AS age ORDER BY city`, over every person |

The first two ask about 1,000 different people in turn.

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

These show that the measurement works. They have no price, so no cost.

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

# Algorithms at a billion edges

What PageRank, WCC, Louvain and sampled betweenness may take on a graph of
1 billion edges, how to check it, and what has been measured (ALGO-07, #1685).

**No run at 1 billion edges has been made yet.** The largest measured is 250
million. The budgets below are targets set from those runs, not results.

## Time budget

For 1,000,000,000 directed edges on a Server-tier host
([HARDWARE-TIERS.md](./HARDWARE-TIERS.md): 16 or more cores, 64 GB or more).
The time is the algorithm's own, once the graph is in memory.

<!-- budgets:start -->
| Algorithm | What is run | Budget |
|---|---|---|
| `pagerank` | 20 iterations, no early stop | 300 s |
| `wcc` | to completion | 60 s |
| `louvain` | up to 20 passes, as `algo.louvain` runs it | 1800 s |
| `betweenness` | sampled: 32 sources, read as undirected | 1800 s |
<!-- budgets:end -->

Each budget is about five to ten times what the 250M run suggests by straight
proportion. The room is for memory being slower on a larger graph and for a
host with slower cores.

A run counts only if its answer also passes a check: PageRank's scores sum to
1; both ends of every edge are in one component, named by its smallest member;
Louvain's modularity is above 0; betweenness is finite, never negative and not
all zero. These catch a broken run. They do not prove an answer exact: that is
done on smaller graphs, against NetworkX and LDBC's reference outputs.

`tests/algorithm_scale.rs` fails if this table and the benchmark disagree.

## Check it

```bash
cargo bench --bench algorithm_scale_benchmark -- --edges 1000000000 \
    --host "what this ran on" --json algo-scale-1b.json
```

It makes its own graph, so there is nothing to download. It needs about 20 GiB
of free memory, and refuses to start where Linux reports less than that and a
tenth to spare. The exit code is
0 only if every check passed and every budget was met. A run below 1 billion
edges is reported as `NOT EVIDENCE`, however fast.

The graph is a Graph500 Kronecker graph (probabilities 0.57, 0.19, 0.19, 0.05)
of 2^24 nodes with node numbers shuffled. It has a few very large hubs, and
almost no community structure, so Louvain's modularity on it is low (about
0.04) by nature.

## Measured so far

2026-12-27, on a laptop in normal use: Intel i9-9880H, 16 threads, 32 GB,
macOS. One run of each, built without link-time optimisation.

| | 100M edges | 250M edges |
|---|---|---|
| Nodes | 2.1M | 4.2M |
| `pagerank` | 2.3 s | 7.3 s |
| `wcc` | 0.14 s | 0.63 s |
| `louvain` | 31 s | 75 s |
| `betweenness` | 30 s | 88 s |
| Most memory held | 1.9 GiB | 4.7 GiB |

## Not covered

- **1 billion edges**, until the command above is run on a large enough host.
- **The same through a server.** The benchmark runs the algorithms on their
  in-memory graph view. A server also holds the stored graph the view is built
  from, at up to 256 bytes an edge (COST-04), so that needs a host with some
  300 GB. The write quota has to be raised too (`--max-nodes`, `--max-edges`).
- **Exact betweenness**, which walks the graph once from every node and does
  not finish at this size. See `samplingSize` in
  [ALGORITHM-CONVENTIONS.md](./ALGORITHM-CONVENTIONS.md).

# Algorithm conventions

Every graph algorithm answers a question the mathematics does not fully settle.
Does it follow edge direction? Does it use weights? Is a self-loop a triangle?
What does it return for a node nothing can reach? When two answers tie, which
one comes back? Is the result normalised, and by what?

Two implementations that disagree on any of these return different numbers from
the same graph, and both are right. So the answers are written down here, one
row per algorithm, for every algorithm callable from Cypher.

**These rows were read from the implementation, not from its documentation.**
Where a doc comment and the body disagreed, the body won and the mismatch was
filed. A convention here is therefore a statement about what the code does
today, and CI holds it to that: `CH-ALGO-COV` fails when a callable algorithm
has no row, or has a row with a cell it has not filled in.

What this document does **not** claim is that every convention is the *right*
one. Several are inherited from a first implementation and differ from NetworkX
or from LDBC; those are marked **(differs)** and each has an issue. Writing them
down is what made them visible.

Conventions are stated for the algorithm as the engine calls it. `algo.*`,
`samyama.*`, `gds.*` and the bare name are one algorithm: the dispatcher strips
the namespace and lower-cases, so `algo.pageRank`, `pagerank` and
`gds.pageRank` are the same row.

## One walk, two neighbour readings

Fifteen of the algorithms below walk the graph through one shared module,
`samyama_graph_algorithms::frontier` (ALGO-13): closeness, harmonic,
betweenness, eccentricity (and so diameter and radius), average neighbour
degree, all-pairs shortest path (and so the Wiener index), transitive closure,
global efficiency, bipartite, shortest path (unweighted), all shortest paths
and k-hop negative sampling. Where the rows below say "BFS", it is that walk:
breadth-first, nodes expanded in the order they were reached, neighbours in
stored order with successors before predecessors.

Two readings of "neighbour" are in use, and the rows say which:

- **Every edge** (`neighbours`): a parallel relationship is two neighbours.
  Betweenness, closeness and harmonic read the graph this way, so two
  parallel edges are two shortest paths.
- **Each neighbour once** (`distinct_neighbours`): a parallel pair or a
  reciprocal `a -> b`, `b -> a` is one adjacency and a self-loop none, as in
  NetworkX's `nx.Graph(D)`. Bipartite, matching and global efficiency read the
  graph this way. Average neighbour degree and degree assortativity do too when
  undirected (the default); with `undirected: false` they count every outgoing
  edge except a self-loop, so a parallel pair still counts twice.

Moving these algorithms onto the shared walk changed no answer:
`frontier_parity_tests` holds each to the output it gave before, bit for bit.

## How to read the columns

| Column | Means |
|---|---|
| **Directedness** | Which edges the algorithm walks. "Out-edges" follows direction; "both" walks out- and in-edges; "symmetrised" builds an undirected neighbour set first. A `bidirectional` argument, where one exists, is named. |
| **Weights** | Whether an edge property is read, and what stands in when it is absent. The view holds one weight array aligned to out-edges, so **nothing that walks in-edges can be weighted**. |
| **Self-loops** | Whether an edge from a node to itself contributes. |
| **Disconnected** | What comes back for a node, or a pair, that cannot be reached. |
| **Tie-breaking** | What fixes the answer when several are equally good. "Node id ascending" means reproducible across runs; anything else is called out. |
| **Normalisation** | Whether the score is divided by something, and by what. |

## Centrality

| Algorithm | Cypher name | Directedness | Weights | Self-loops | Disconnected | Tie-breaking | Normalisation |
|---|---|---|---|---|---|---|---|
| PageRank | pageRank | Out-edges: rank flows to successors, divided by out-degree | Ignored | Counted: a self-loop feeds its own node | Every node is returned, at least `(1-d)/n` | Returned as a map; ranking is the caller's | Starts at `1/n`; sums to 1 only when dangling mass is redistributed |
| Degree centrality | degree, degreeCentrality | Both, always: out-degree + in-degree. The `bidirectional` argument is ignored **(differs)** | Ignored | Counted twice, once per direction | Isolated node scores 0 | None produced | Divided by `n-1` |
| Closeness | closeness, closenessCentrality | `bidirectional` true walks both; false walks in-edges only, so the score is "how near everything is **to** this node" | Ignored: hop counts | Never re-entered; the source is at distance 0 | Unreachable nodes leave the sum; a node that reaches nothing scores 0 | None produced | Wasserman-Faust: `reachable/total × reachable/(n-1)` |
| Betweenness | betweenness, betweennessCentrality | Follows `bidirectional` | Ignored: hop counts | Excluded by the shortest-path level test | Unreachable nodes contribute nothing and stay 0 | None produced | `1/((n-1)(n-2))` always, with no halving for an undirected reading **(differs)** |
| Betweenness, sampled | betweenness with `samplingSize` | As betweenness | Ignored: hop counts | As betweenness | As betweenness | Seeded (`samplingSeed`, default 42): the same call gives the same scores at any thread count | As betweenness, times eligible / sampled sources, so it estimates the same number. Sources are drawn without replacement from the nodes that have an edge to leave by. A sample of all of them is the exact score. Not GDS's sampling, which picks by degree |
| Harmonic | harmonic, harmonicCentrality | Follows `bidirectional`; false walks in-edges only | Ignored: hop counts | Excluded (`d > 0`) | Unreachable adds 0; isolated node scores 0 | None produced | None: the raw sum of `1/d`, not divided by `n-1` |
| Eigenvector | eigenvector, eigenvectorCentrality | Out-edges; `bidirectional` adds the reverse pass | Ignored | Counted | A node with no in-edges settles to 0; an all-zero iterate refuses | None produced | Unit L2 each iteration; refuses if it has not converged |
| Katz | katz, katzCentrality | In-edges only; no `bidirectional` | Ignored | Counted | A node with no in-edges keeps `beta`, not 0 | None produced | Unit L2 on the converged result; refuses otherwise |
| HITS | hits, hubsAndAuthorities | Out-edges for both passes | Ignored | Counted | A sink gets authority 0; both vectors always full length | None produced | Each vector to L1 sum 1 |
| Personalised PageRank | personalizedPageRank, personalisedPageRank | Out-edges | Ignored | Counted | A component the teleport never touches converges to ~0 and is still returned | None produced | Mass-conserving; duplicate source ids get double teleport weight **(differs)** |
| ArticleRank | articleRank | Out-edges | Ignored | Counted | Dangling nodes are skipped and their mass is dropped **(differs)** | None produced | None: scores do not sum to 1 |
| VoteRank | voteRank | Votes arrive from in-edges; suppression applies to the elected node's voters | Ignored | Counted: a node can vote for itself | A node with no in-edges is never elected, so fewer than `k` may come back | Strict `>` keeps the lowest node index among ties | None; the decrement is `edges/n` |
| k-core | kcore, coreNumber | Both directions by degree, not deduplicated | Ignored | Removed before peeling | An isolated node peels first, at the core number then current | Lowest index among equal minimum degree | None: integer core numbers |

## Community and clustering

| Algorithm | Cypher name | Directedness | Weights | Self-loops | Disconnected | Tie-breaking | Normalisation |
|---|---|---|---|---|---|---|---|
| Label propagation | cdlp, labelPropagation | Both: a label is counted over successors and predecessors, so a reciprocal edge counts twice **(differs)** | Ignored | Counted twice, once per direction | An isolated node keeps its initial label, its own node id | Deterministic: among the most frequent labels, the smallest node id wins; updates are synchronous | None; labels are raw node ids, never renumbered |
| Louvain | louvain | Symmetrised adjacency; a reciprocal pair collapses to one entry by `max`, not sum **(differs)** | Used: the edge weight property, 1.0 when absent or non-numeric | Input self-loops dropped; contraction creates self-loops that are excluded from the move gain but kept in the degree | A node with no edges stays a singleton; an edgeless graph returns the identity partition | Deterministic: nodes swept in index order, candidate communities sorted by id, a move needs a gain above `1e-12` | Labels renumbered from 0 in order of first appearance |
| Modularity | modularity | Symmetrised adjacency | Used: 1.0 when absent or non-numeric | Skipped explicitly | Isolated nodes contribute nothing; an edgeless graph refuses | Nothing to break: it scores a given partition. Community sums are ordered by id so the float sum is reproducible | Newman's Q, divided by the total adjacency weight |
| WCC | wcc | Undirected in effect: union over successors is enough, since every edge appears once | Ignored | Irrelevant: a union of a node with itself does nothing | Every node is assigned; an isolated node is its own component | The component id is the union-find root, chosen by rank — deterministic but arbitrary **(differs)** | None |
| SCC | scc | Out-edges (Tarjan) | Ignored | Irrelevant to membership | Every node is in exactly one component; an isolated node is a singleton | Component ids in DFS-completion order, driven by index order | None |
| LCC | lcc | Undirected by default: the neighbour set is the union of successors and predecessors. A directed reading is available and uses Fagiolo's formula | Ignored | Excluded from the neighbour set | Degree below 2 scores 0, and those nodes are **in** the average's denominator | Nothing to break: integer counts per node | Undirected `2t/(d(d-1))`; directed divides by `d_tot(d_tot-1) - 2d_bi`, times 2 |
| Triangle count | triangleCount | Symmetrises itself; the caller cannot ask for a directed count | Ignored | Cannot contribute: the `u<v<w` enumeration excludes them | No effect | Each triangle enumerated once; parallel edges collapsed | None: a raw count |
| Transitivity | transitivity | Follows `bidirectional` | Ignored | Removed from the neighbour set | No effect | Fixed by the enumeration order | `3 × triangles / triples`; refuses when there are no triples |
| Square clustering | squareClustering | Follows `bidirectional` | Ignored | Removed from the neighbour set | No effect: it is a local measure | Nothing to break | Lind's ratio; refuses when the denominator is 0 |
| k-truss | kTruss, truss | Follows `bidirectional` | Ignored: support is a triangle count | Removed from the neighbour set | No effect: peeling is local to an edge | Drops are batched per round, so hash order cannot change the result | None: surviving nodes |
| Rich club | richClub, richClubCoefficient | Follows `bidirectional` | Ignored | Removed from the neighbour set | No effect | Each edge counted once | `2E/(m(m-1))`; refuses with fewer than two members |

## Paths and traversal

| Algorithm | Cypher name | Directedness | Weights | Self-loops | Disconnected | Tie-breaking | Normalisation |
|---|---|---|---|---|---|---|---|
| Shortest path | shortestPath | Out-edges | Ignored: hop counts | Never re-entered | No path: nothing comes back | The first parent to reach a node wins, in FIFO order over adjacency — deterministic for a given graph | Cost is the hop count; the path is returned source-first |
| Weighted path | weightedPath | Out-edges | Used, 1.0 when absent. A negative weight is **refused** by the Cypher call, which names `bellmanFord`; the algorithm itself would skip it and return a path through a different graph | Never improves a distance | No path: nothing comes back | Equal-cost pops are in heap order, which is not defined by node id **(differs)** | None: the raw sum of weights |
| A* | aStar | Out-edges | Used, 1.0 when absent. A negative weight is **refused** by the Cypher call; the algorithm itself has no guard, and its quantised heap key would order a negative edge wrongly | No effect when non-negative | No path: nothing comes back | Ties break to the smaller node index. Costs within `1e-6` tie artificially, since the heap key is quantised **(differs)** | None: the exact f64 sum |
| Constrained shortest path (OPT-06) | or.constrainedShortestPath, or.shortestPathWithConstraints | Out-edges | Two properties, both summed along the path: the cost (`costProperty`, or 1.0 per relationship when it is not given, a hop count) and the resource (`resourceProperty`); each is 1.0 on a relationship where it is absent or non-numeric. A negative or NaN cost or resource is **refused**: the search is exact only when neither can fall along a path. Parallel relationships are separate choices | Never part of an answer: it adds cost and resource, and an equal partial path is pruned | No path within `maxResource`: one row with `feasible` false and the path, `cost`, `resource`, `objective` and `gap` null | Exact: the cheapest path within the limit. Among equally cheap ones, the lower resource, then the one found first; deterministic for a given graph | None: raw sums; the limit is `<=` `maxResource`, compared exactly. Every row carries the OPT-09 envelope: `objective` (the cost), `feasible`, `gap` (0, the search being exact), `iterations` (partial paths expanded) and `total_time_ms` |
| Exact LP/MILP (OPT-05) | or.lp, or.milp, or.linearProgram | Not applicable: reads no graph | Not applicable: the program's own coefficients | Not applicable | Not applicable | HiGHS returns one optimal vertex; when several are optimal, which one is HiGHS's choice. `status` says whether it is proven: `optimal`, `infeasible`, `unbounded`, `infeasible_or_unbounded`, `time_limit` or `not_solved`; a point is returned only for `optimal` and `time_limit` | `gap` is 0 exactly for a proven optimum, null otherwise; `mip_gap` is HiGHS's relative gap for a MILP its time limit stopped. A variable with no bounds entry is non-negative |
| Remediation cut (OPT-06) | or.remediationCut | Out-edges: an attacker moves along a relationship's direction, from any source towards any target | Costs, not weights: `nodeCost` on nodes and `edgeCost` on relationships, each the price of cutting that node or relationship. One without the property (or a null) **cannot be cut**; a non-numeric value, a negative one or NaN is **refused**. Sources and targets have costs like any node, so the answer may cut an entry point or a target itself. Parallel relationships are separate cuts | Never part of an answer: a self-loop leads nowhere new, so cutting it never separates anything | Sources that already reach no target: one row, `cost` 0 and both lists empty. No finite cut (a path made only of things that cannot be cut): one row with `feasible` false and `nodes`, `relationships`, `cost`, `objective` and `gap` null | Exact: a minimum cut, by max-flow (Dinic) on the node-split graph. Among cuts of equal cost, the one nearest the sources (the residual graph's reachable side); deterministic for a given graph. Checked against every subset of cuttable items on 1,500 random graphs | None: raw sums of the costs. Every row carries the OPT-09 envelope: `objective` (the cost), `feasible`, `gap` (0, the cut being exact), `iterations` (augmenting paths) and `total_time_ms` |
| Facility location, p-median (OPT-06) | or.facilityLocation, or.pMedian | Out-edges, from a facility towards a customer | Distance is the shortest path summing `distanceProperty` (1.0 per relationship without it, a hop count); demand is `demandProperty` on the customer (1.0 without it). A negative or NaN distance or demand is **refused**; a present non-numeric demand is refused, naming the node | Never shortens a distance, so never changes an answer | A customer no candidate reaches: one row with `feasible` false, `objective` and `gap` null, and the customer in `unserved`; the rest are still served | Fewest customers left unreached first, then least demand-weighted distance. Exact when the choices of `p` number at most 200,000 (all are tried, the first best in index order wins); above that, greedy then swaps, and `gap` is null. Each customer is served by its nearest open facility, the lower node id on a tie | None: raw demand times distance. OPT-09 envelope: `objective` (the weighted distance), `feasible`, `gap` (0 when enumerated, null when heuristic), `iterations` (choices evaluated), `total_time_ms` |
| Set cover (OPT-06) | or.setCover | Out-edges, from a set node to an element node | `costProperty` on the set node (1.0 without it: the fewest sets). A negative or NaN cost is **refused**; a present non-numeric one is refused, naming the node | A set node is not an element unless it also has the element label | An element no set reaches: one row with `feasible` false, `objective` and `gap` null, the element in `uncoverable`, and the cheapest cover of the rest | Exact by branch and bound from a greedy start; when the search passes 2,000,000 partial covers it returns the best found with `gap` null. Among equally cheap covers, the first found; `chosen` is in node-id order | None: raw cost sum. OPT-09 envelope: `objective` (the cost), `feasible`, `gap`, `iterations` (partial covers expanded), `total_time_ms` |
| Max coverage under a budget (OPT-06) | or.maxCoverage | Out-edges, from a set node to an element node | `costProperty` on the set node (1.0 without it, so `budget` is a count) and `weightProperty` on the element (1.0 without it). Negative or NaN values and a negative budget are **refused** | As for set cover | Not applicable: choosing nothing is within any budget, so the row is always `feasible`; an element no set reaches is simply never covered | Most covered weight, then least cost, then the first found. Exact by branch and bound from a greedy start (the better of cost-effective greedy and the best single set); past 2,000,000 partial choices, the best found with `gap` null | None: raw weight sum; the budget is `<=`, compared exactly. OPT-09 envelope: `objective` (the covered weight), `feasible` (always true), `gap`, `iterations`, `total_time_ms` |
| Assignment (OPT-06) | or.assignment | Out-edges, from a worker node to a task node; a pair with no relationship is never used | `costProperty` on the relationship (1.0 without it: the most pairs, any cost). Of parallel relationships, the cheapest. A negative or NaN cost is **refused**. At most 2,000 workers or tasks | A node with both labels and a relationship to itself may be paired with itself | Not every worker (or task, whichever side is smaller) can be paired: one row with `feasible` false, `objective` and `gap` null, and the pairs that can be made, at least cost | Exact (Hungarian algorithm): the most pairs, then the least total cost; among equal assignments, the one the algorithm settles on, deterministic for a given graph. `assignments` is in worker-id order | None: raw cost sum. OPT-09 envelope: `objective` (the cost), `feasible`, `gap` (0), `iterations` (augmenting steps), `total_time_ms` |
| Min-cost flow (OPT-06) | or.minCostFlow | Out-edges: flow moves along a relationship's direction only | `supplyProperty` on each node (positive supplies, negative demands, absent is 0); `capacityProperty` on the relationship (no limit without it); `costProperty` per unit (1.0 without it). A negative or NaN cost or capacity is **refused**, as is a graph where every supply is 0 | Carries no flow: with non-negative costs a loop never lowers the cost | Supply that cannot reach a demand, or supply and demand that do not balance: one row with `feasible` false, `objective` and `gap` null, and the most that could be moved (`shipped`) at least cost | Exact (successive shortest paths with potentials): least total cost for the flow moved; among equally cheap flows, the one found, deterministic for a given graph. `flows` lists only relationships that carry flow | None: raw cost sum. OPT-09 envelope: `objective` (the cost), `feasible`, `gap` (0), `iterations` (augmenting paths), `total_time_ms` |
| All shortest paths | allShortestPaths | Out-edges | Ignored: hop counts | Never a predecessor | No path: an empty result | Every tied path is returned, then sorted lexicographically by node id | Cost is the hop count per path |
| Yen's k shortest | yens | Out-edges | Used, 1.0 when absent; a parallel edge contributes its **minimum** weight. A negative weight is **refused** by the Cypher call | Not special-cased | Empty when the first path fails; fewer than `k` when candidates run out | Sorted by cost, then by the path lexicographically | None: raw weight sums |
| Bellman-Ford | bellmanFord | Out-edges | Used, 1.0 when absent. Negative weights are correct here; a negative cycle reachable from the source refuses | An ordinary edge; a negative self-loop is a negative cycle | Unreachable nodes come back as "no distance" | Nothing to break: distances only | None: raw distances |
| All-pairs hops | allPairs, allPairsShortestPath, allPairsHops | Out-edges: `(u,v)` and `(v,u)` are different pairs | Ignored: hop counts | Excluded: `(s,s)` is never emitted | Unreachable pairs are **absent**, not infinity | Nothing to break | None |
| Wiener index | wienerIndex | Out-edges, over ordered pairs | Ignored: hop counts | Excluded | Refuses when any ordered pair is unreachable **(differs)** | Nothing to break | None: the raw sum over ordered pairs, so twice the undirected convention |
| Transitive closure | transitiveClosure | Out-edges | Ignored | `(s,s)` appears when a real cycle, including a self-loop, returns to `s` | Unreachable pairs are absent | All pairs returned, sorted | None |
| DAG longest path | dagLongestPath, longestPath | Out-edges | Ignored: longest by edge count | A self-loop makes the graph cyclic, and the call refuses | The best endpoint is chosen across all components | Smallest index among equally long endpoints | None |
| Random walk | randomWalk | Out-edges | **Ignored**: the step is uniform over successors, not weight-proportional **(differs)** | Traversed like any edge | A dead end ends the walk early; there is no restart | Not applicable | Reproducible from the seed: a fixed xorshift, no clock. Seeds `2k` and `2k+1` give the same walk **(differs)** |
| Neighbour sampling | sample.neighbors, sample.neighbours, sampleNeighbors, sampleNeighbours, neighbourSampling, neighborSampling | `direction`: `'out'` (default) follows each relationship, `'in'` goes against it, `'both'` ignores it | Uniform unless `weightProperty` is given; then drawn in proportion to the weight, without replacement (Efraimidis-Spirakis). Weight 0 is never drawn; a negative, infinite or NaN weight is refused; a relationship without the property counts as 1, as in every weighted algorithm here. Parallel relationships are one neighbour, their weights added | A self-loop is a relationship like any other: a node can be drawn as its own neighbour. It is not expanded again | A node with no neighbours gives no rows; a seed outside the projection is refused | Seeded (`seed`, default 42), with a fixed SplitMix64 rather than `rand`: the same seed returns the same rows in the same order. A node is expanded at most once per batch | None: one row per sampled relationship, `batch, hop, node, neighbour`, grouped by batch, then hop; at most `fanout` neighbours per node per hop, all of them when it has fewer |
| Forest fire | sample.forestFire, forestFire, forestFireSample, forestFireSampling | `direction`: `'out'` (default) follows each relationship, `'in'` goes against it, `'both'` ignores it | Ignored | A self-loop is never burnt: its node is already alight | When the fire dies before `size` it restarts at the next unburnt seed, else at a uniformly chosen unburnt node, so it always reaches `size` | Seeded (`seed`, default 42), with the fixed SplitMix64 neighbour sampling uses: the same seed returns the same rows in the same order; neighbours are taken in id order before the draw | None: `node, position`, one row per node in the order it caught fire; mean burnt per node `p/(1-p)` for `forwardProbability` p (default 0.7) |
| Snowball sampling | sample.snowball, snowball, snowballSample, snowballSampling | `direction`: `'out'` (default) follows each relationship, `'in'` goes against it, `'both'` ignores it | Ignored | A self-loop adds nothing: its node is already in the sample | Stays within the seeds' reach; fewer rows when it is smaller than `maxNodes` | Seeded (`seed`, default 42), with the fixed SplitMix64 neighbour sampling uses: the same seed returns the same rows in the same order; with `perNode: -1` (default) nothing is random | None: `node, hop`, seeds at hop 0, at most `perNode` new neighbours per node per wave |
| Ego network | sample.egoNetwork, egoNetwork, ego, egoGraph | `direction`: `'out'` (default) follows each relationship, `'in'` goes against it, `'both'` ignores it | Ignored: hops, not weighted distance | A self-loop adds nothing | Only the seeds' own components | Not random; ordered by distance, then node id | None: `node, distance`, each node at its smallest number of hops from a seed, up to `hops` (default 1) |
| Random walk sampling | sample.randomWalk, randomWalkSample, randomWalkSampling | `direction`: `'out'` (default) follows each relationship, `'in'` goes against it, `'both'` ignores it | Ignored: each step is uniform over neighbours | A self-loop is a step like any other | A walk cannot leave its seeds' components: fewer than `size` rows when they hold fewer nodes, or `maxSteps` (default `100 * size`) runs out | Seeded (`seed`, default 42), with the fixed SplitMix64 neighbour sampling uses: the same seed returns the same rows in the same order | None: `node, position`, first-visit order; restarts at a uniformly chosen seed with `restartProbability` (default 0.15) or at a dead end |
| Stratified sampling | sample.stratified, stratifiedSample, stratifiedSampling | Not applicable: reads node labels, not relationships | Not applicable | Not applicable | Every node is in exactly one stratum, its labels sorted and joined with `:`; an unlabelled node is in `""` | Seeded (`seed`, default 42), with the fixed SplitMix64 neighbour sampling uses: the same seed returns the same rows in the same order; members are taken in id order before the draw | `fraction`: the nearest whole number of each stratum (a stratum can round to 0); `perStratum`: that many, or the whole stratum when it is smaller. `node, stratum`, by stratum, then node id |
| Topological sort | topologicalSort, toposort | Out-edges | Ignored | A self-loop keeps the in-degree above 0 forever, so the graph reports as cyclic | All components emitted in one order, interleaved by index | The smallest ready index | None |
| Cycle detection | cycleDetection, findCycle | Out-edges | Ignored | Detected: a self-loop is a one-node cycle | The search restarts from every unvisited node | The first back edge, from the lowest start index | None |
| Max flow | maxFlow | Out-edges; each arc gets a reverse arc at capacity 0 | Used as capacity, 1.0 when absent; parallel edges sum | Inert | An unreachable sink is a flow of 0. A node that is not in the graph, and a source equal to the sink, are refused | The augmenting path comes from a hash-ordered scan, so **which** path is chosen varies; the flow value does not **(differs)** | None: the raw flow |
| MST | mst | Undirected: grows over both directions | Used, 1.0 when absent | Never added | **Only the component holding index 0 is returned**, silently **(differs)** | Equal weights are resolved by heap order, not by node id **(differs)** | None: the raw total |
| Bridges | bridges | Symmetrises itself; a reciprocal pair is **one** undirected edge, parallel edges are **many** (see below) | Ignored | Skipped explicitly | Every component gets its own search | All bridges returned, sorted | None |
| Articulation points | articulationPoints | As bridges: the same traversal and the same multiplicity rule | Ignored | Skipped explicitly | A root is judged per component | Ascending node index | None |

| Biconnected components | biconnected, biconnectedComponents | Follows `bidirectional` | Ignored | Removed from the neighbour set | Every component searched; isolated nodes produce none | Each component sorted, then the list sorted and deduplicated | None |


### What "symmetrises itself" counts as one edge

The column above had no room for this and the question had not been asked, so
`bridges` reported two parallel `a -> b` edges as a bridge: removing either
leaves the graph connected, so it is not one (samyama-graph#1308).

The multiplicity between two nodes under an undirected reading is
**`max(forward, reverse)`**:

| forward | reverse | undirected | why |
|---|---|---|---|
| 1 | 0 | 1 | a plain edge |
| 1 | 1 | 1 | a reciprocal pair is **one** undirected edge |
| 2 | 0 | 2 | genuinely parallel |
| 2 | 1 | 2 | one pair collapses; the leftover stands on its own |

**A reciprocal pair is one edge** because that is how the graph is drawn and how
the data was written: `x -> y` with `y -> x` is a single connection, and cutting
it disconnects the graph, so `x <-> y` is a bridge. It is also what the
traversal already did, so adopting it moves no answer except the defect.

The alternative — a reciprocal pair counting as **two**, which is what Neo4j
GDS's undirected projection does — would stop `x <-> y` being a bridge and
would change every algorithm that symmetrises: `bridges`,
`articulationPoints`, `countTriangles` and everything reached through
`neighbours()`. That is a larger product decision; it is recorded here as the
road not taken rather than left implicit.

## Shape, similarity and link prediction

| Algorithm | Cypher name | Directedness | Weights | Self-loops | Disconnected | Tie-breaking | Normalisation |
|---|---|---|---|---|---|---|---|
| Eccentricity | eccentricity | Follows `bidirectional` | Ignored: hop counts | Irrelevant | Refuses for any node that cannot reach every node | Nothing to break | None |
| Diameter | diameter | Follows `bidirectional` | Ignored: hop counts | Irrelevant | Refuses unless the graph is connected under the chosen reading | Nothing to break | None |
| Radius | radius | Follows `bidirectional` | Ignored: hop counts | Irrelevant | Refuses under the same test as diameter | Nothing to break | None |
| Average neighbour degree | averageNeighborDegree, averageNeighbourDegree | Follows `bidirectional`; the neighbour set is deduplicated **only** when bidirectional, so parallel edges inflate the directed reading **(differs)** | Ignored | Excluded | An isolated node scores 0 rather than refusing | Nothing to break | The mean over the node's own neighbours |
| Degree assortativity | degreeAssortativity | Follows `bidirectional`; each undirected edge taken once, then both orderings added | Ignored | Excluded | Computed over whatever edges exist | Nothing to break | Pearson r in [-1,1]; refuses on a regular graph, where it is undefined |
| Global efficiency | globalEfficiency | Follows `bidirectional` | Ignored: hop counts | Excluded | Unreachable ordered pairs contribute 0, so the result stays finite | Nothing to break | Divided by `n(n-1)`; refuses below two nodes |
| Bipartite check | bipartite, bipartiteSets | Follows `bidirectional` | Ignored | Removed, so a self-loop never makes a graph non-bipartite **(differs)** | Each component coloured from its lowest unvisited index; all merged into two sets | Component seed is the lowest index, coloured 0 | None |
| Maximal matching | maximalMatching, matching | Follows `bidirectional` | Ignored | Removed | Matches independently per component | Edges normalised to `(min,max)` and taken in sorted order | None; maximal, not maximum |
| Greedy colouring | colouring, coloring, greedyColouring | Follows `bidirectional` | Ignored | Removed, so a self-loop never blocks a colour | Colours are reused across components | Nodes by descending degree then index; the smallest unused colour | None: colour indices from 0 |
| Dominating set | dominatingSet | Follows `bidirectional` | Ignored | Removed; an isolated node is always chosen | Every component is covered | Strict `>` keeps the lowest index; output sorted | None |
| Reciprocity | reciprocity | Out-edges, both for the edge and for its reverse | Ignored | Excluded | Graph-level; refuses when there are no non-self edges | Nothing to break | `mutual / edges`, where parallel edges count once **(differs)** |
| Node similarity | nodeSimilarity, jaccard | Symmetrised neighbour sets | Ignored | Excluded from the neighbour set | A node with no neighbours is skipped; pairs scoring 0 are dropped | Score descending, then target index ascending | Jaccard: intersection over union |
| Cosine similarity | cosine, cosineSimilarity | Symmetrised neighbour sets | Ignored | Excluded from the neighbour set | Refuses when either neighbour set is empty | Nothing to break | Intersection over `sqrt(\|A\|\|B\|)` |
| Overlap coefficient | overlap, overlapCoefficient | Symmetrised neighbour sets | Ignored | Excluded from the neighbour set | Refuses when the smaller set is empty | Nothing to break | Divided by `min(\|A\|,\|B\|)` |
| Common neighbours | commonNeighbors, commonNeighbours | Symmetrised neighbour sets | Ignored | Excluded from the neighbour set | Pairs scoring 0 never appear | Score descending, then both node ids ascending | None: a raw count |
| Adamic-Adar | adamicAdar | Symmetrised neighbour sets | Ignored | Excluded from the neighbour set | Pairs scoring 0 never appear | Score descending, then both node ids ascending; the sum is taken in sorted order so the float is reproducible | None: the raw sum of `1/ln(deg)` |
| Negative sampling | negativeSampling, negativeSamples | Symmetrised: a pair connected in either direction is never a negative | Ignored | Never a negative: a node is not paired with itself | Pairs may span components, except `khop`, which stays within one by definition | Seeded (`seed`, default 42): the same seed returns the same pairs in the same order | None: `node1, node2` with the smaller id first, no pair twice; fewer than `count` rows when fewer exist |
| Effective size | effectiveSize | Symmetrised neighbour sets | Ignored: the unweighted form | Excluded from the neighbour set | Refuses for an isolated node | Nothing to break | None: `n - 2t/n`, between 1 and the degree |
| Constraint | constraint, burtConstraint | Symmetrised neighbour sets | Ignored: each tie is a uniform `1/\|N\|` **(differs)** | Excluded from the neighbour set | Refuses for an isolated node | The summation order is sorted so the float sum is reproducible | None: Burt's sum of squared proportions |

## Temporal and causal

These four walk edge timestamps, so reachability is not transitive: an edge that
fired before you arrived is not traversable. Times come from an edge property,
falling back to the edge's own `created_at`.

### Which walk each one shows you

All four yield `path` and `times`, and the choice of *which* walk is part of the
answer rather than an implementation detail (ALGO-15):

| Algorithm | The walk it returns |
|---|---|
| `temporalReachability`, `propagationRanking` | The walk that produced the **earliest arrival** at that node. Not a walk that exists — the one the traversal took to get there first, so the last edge time equals the reported arrival. |
| `temporalShortestPath` | The same walk, to one named target. |
| `symptomExplanation` | The walk to the symptom whose constraint set `onset`. A candidate may explain five symptoms by five walks and a row can show one; showing the **binding** one keeps the path and the onset describing the same journey, and it is the walk that explains why the fit is no tighter than it is. |

`times[i]` is the moment the edge between `path[i]` and `path[i+1]` fired, so it
is one shorter than `path`, and the sequence never decreases. The times are
returned beside the path because otherwise the path is a claim the caller has to
take on trust; with them it can be checked against their own edges.

| Algorithm | Cypher name | Directedness | Weights | Self-loops | Disconnected | Tie-breaking | Normalisation |
|---|---|---|---|---|---|---|---|
| Temporal reachability | temporalReachability | Out-edges, forward in time | Ignored: timestamps are used instead | Traversed, but can never lower an arrival time | Unreachable nodes are omitted, and so are the sources | Arrival time ascending, then node id ascending | None: raw timestamps |
| Temporal shortest path | temporalShortestPath | Out-edges, forward in time | Ignored: timestamps are used instead | Never becomes a parent edge | No time-respecting path: nothing comes back. Target equal to source gives a one-node path | The edge that last improved the arrival time, in slot order | None: "shortest" is earliest arrival, not hops or duration |
| Propagation ranking | propagationRanking | As temporal reachability, which it delegates to | Ignored | As temporal reachability | As temporal reachability | Arrival time ascending, then node id ascending | None |
| Symptom explanation | symptomExplanation | In-edges, backward in time | Ignored: timestamps are used instead | Only the symptom under consideration is skipped | Nodes explaining nothing are omitted | Symptoms explained descending, then latest onset descending, then node id ascending | None: a count, a timestamp and the binding walk |

## Write-back

`writeProperty` stores each node's result as a node property (ALGO-06):

```cypher
CALL algo.pageRank({writeProperty: 'rank'}) YIELD node, score
RETURN node.name, node.rank, score
```

It is accepted by every algorithm that returns exactly one value per node, and
stores the column below. The call still returns the same rows a plain call
returns, and `node` in those rows carries the written property.

| Algorithm | Procedure | Column stored |
|---|---|---|
| PageRank | pageRank | score |
| ArticleRank | articleRank | score |
| Katz | katz | score |
| Personalised PageRank | personalizedPageRank | score |
| Degree, closeness, betweenness, harmonic, eigenvector centrality | degree, closeness, betweenness, harmonic, eigenvector | score |
| Core number | kcore | score |
| Average neighbour degree | averageNeighborDegree | score |
| Weakly connected components | wcc | componentId |
| Strongly connected components | scc | componentId |
| Label propagation | cdlp | communityId |
| Louvain | louvain | communityId |
| Local clustering coefficient | lcc | coefficient |
| Square clustering | squareClustering | coefficient |
| Eccentricity | eccentricity | eccentricity |
| Bipartite sides | bipartite | side |
| Greedy colouring | colouring | colour |
| Effective size, Burt's constraint | effectiveSize, constraint | value |
| Bellman-Ford | bellmanFord | distance |
| Train/val/test split | split, trainTestSplit | split |

The list is `AlgorithmOperator::WRITE_BACK`; `tests/algorithm_write_back.rs`
runs every entry, under every alias, and fails if this table misses one.

What it does, exactly:

- **It is a write.** The call is routed like a `SET`: through the write
  executor, journalled for persistence, refused by `GRAPH.RO_QUERY` and by
  `read_only` requests.
- **All or nothing.** Each value is set the way `SET` sets it, so indexes and
  constraints apply. A value the store refuses (a unique constraint, say)
  fails the statement, and the statement is undone whole.
- **Computed first, written after.** The algorithm finishes on the graph as it
  was before any value is written.
- **Only the nodes it returns.** A label filter, a source node or an
  unreachable node limits the rows, and nodes with no row are left as they
  were. Re-running Bellman-Ford from a different source leaves the old
  distance on a node the new source cannot reach.
- **A null result removes the property**, as `SET n.p = null` does: a node
  with no eccentricity keeps no stale value from an earlier run.

What it refuses, before anything is written:

- an algorithm with no single value per node (paths, pairs, node sets,
  whole-graph numbers, `hits` with its two scores) -- write its rows with
  `SET`;
- a `writeProperty` that is not a non-empty string;
- `gds.<name>.stream({writeProperty: ...})`: stream mode does not write;
- `writeProperty` together with `mutateProperty`: they are two modes, so the
  call picks one (see "Mutate mode" below).

Config is read from a literal map. A config map passed as a parameter
(`$config`) is not read by any algorithm here, so a `writeProperty` inside one
is not honoured either.

## Mutate mode

`mutateProperty` keeps the result **in the graph projection the algorithm ran
on**, and nowhere else (ALGO-06, #2263). It is GDS's mutate mode:

```cypher
CREATE GRAPH PROJECTION social NODES :Person RELATIONSHIPS :KNOWS
```

```cypher
CALL algo.pageRank({graph: 'social', mutateProperty: 'rank'}) YIELD node, score
```

```cypher
CALL algo.graph.nodeProperty('social', 'rank') YIELD node, value
```

- **The same algorithms as `writeProperty`**, and the same column: one value
  per node. The call streams its rows as well, as a write does.
- **The store is not touched.** `MATCH (n) RETURN n.rank` finds nothing; that
  is the difference from `writeProperty`.
- **`graph` is required**: mutate is projection-only, so without one there is
  nowhere to keep the result.
- **It describes the view it was computed on.** `REFRESH` and `DROP` discard
  it with that view, and `SHOW GRAPH PROJECTIONS` lists what a projection
  holds in `node_properties`. Mutating the same name again replaces it.
- **GDS's spelling** `gds.pageRank.mutate('social', {mutateProperty: 'rank'})`
  answers as GDS does, with one summary row (`nodePropertiesWritten`,
  `mutateMillis`) instead of the per-node rows.
- **Not yet:** no algorithm reads a projection's node property as an input,
  so mutate does not yet chain one algorithm into the next, as it does in GDS.
  The value is read back with `algo.graph.nodeProperty`.
- Refused: `fastRP`, `node2vec` and `or.solve`, which write the store by
  design; `writeProperty` and `mutateProperty` together; a `gds.*.stream` call.

## Graph projections

A projection keeps an algorithm's view of the graph under a name, so several
algorithms run on one build of it instead of each building its own (ALGO-05):

```cypher
CREATE GRAPH PROJECTION social NODES :Person RELATIONSHIPS :KNOWS WEIGHT cost

CALL algo.pageRank({graph: 'social'}) YIELD node, score

CALL algo.louvain({graph: 'social'}) YIELD node, communityId

SHOW GRAPH PROJECTIONS

REFRESH GRAPH PROJECTION social

DROP GRAPH PROJECTION social
```

| Statement | What it does |
|---|---|
| `CREATE GRAPH PROJECTION name [IF NOT EXISTS] [NODES :L] [RELATIONSHIPS :T] [WEIGHT p]` | Builds and keeps the view. A filter left out takes all of it. `IF NOT EXISTS` leaves an existing one as it is and reports it. |
| `REFRESH GRAPH PROJECTION name` | Rebuilds it from the data as it is now, with the filters it was created with. |
| `DROP GRAPH PROJECTION name [IF EXISTS]` | Releases it. |
| `SHOW GRAPH PROJECTIONS` | One row each, by name: `name`, `node_label`, `relationship_type`, `weight_property`, `nodes`, `relationships`, `bytes`, `stale`, `status`. |

The filters are the ones every algorithm's view is built from: one node label,
one relationship type, one numeric weight property. A relationship whose weight
is missing or not a number weighs 1.0.

What it promises:

- **The same answer.** An algorithm on a projection returns exactly the rows it
  returns on the graph the projection was built from;
  `tests/graph_projections.rs` checks this algorithm by algorithm.
- **A snapshot.** Writes after the build do not reach it. `stale` turns true
  once data may have changed since: any change counts, inside the projection
  or not, so it can be true after a write the projection does not hold, and
  is never false after one it does. `REFRESH` brings it up to date.
- **Memory is reported, not capped.** `bytes` is the view's resident size,
  also listed as kind `graph_projection` in `/api/memory` and `/metrics`. No
  budget limits it yet (ALGO-12).
- **In memory only.** A restart forgets projections, as it forgets hierarchy
  indexes.
- **Writes, except SHOW.** `CREATE`, `REFRESH` and `DROP` need the write path,
  because they hold or free memory for every later query; a read-only
  connection can list projections and run algorithms on them.

What it refuses:

- `graph` together with a label, a relationship type or a weight, positional
  or in the config map: the projection already decides those;
- `graph` on the algorithms that read more than a projection keeps: the four
  temporal primitives (relationship times), `pca` (node properties) and
  `or.solve`;
- a `graph` that names no projection, or is not a non-empty string;
- a `graph` an algorithm never takes a view from, rather than ignoring it.

## Incremental updates

`incremental: true` keeps an algorithm's result with the graph between calls
and updates it from what was added since, instead of computing it again from
the whole graph (ALGO-14):

```cypher
CALL algo.pageRank({incremental: true}) YIELD node, score

CALL algo.wcc({incremental: true}) YIELD node, componentId

CALL algo.degree({incremental: true}) YIELD node, score
```

The first call builds the result as a plain call does and keeps it. A later
call reads the nodes and relationships created since and applies just those,
so one new relationship costs about what it changes rather than a full run.
`label` and `edgeType` work as they do without the key; each combination of
them -- and, for PageRank, each `damping` -- keeps its own result.

What it promises against a plain call on the same graph:

| Algorithm | Same answer? |
|---|---|
| `algo.degree` | Exactly the same scores. |
| `algo.wcc` | The same components. The first call's `componentId`s are the plain call's; after that an untouched component keeps its id, and two components that merge take one of their ids, which a plain call may number differently. Compare which nodes share an id, not the ids. |
| `algo.pageRank` | The same fixed point, to within an L1 distance of `2 * 1e-4 / (1 - damping)` (1.3e-3 at 0.85) on a graph with no dangling nodes. A plain call stops after `iterations` (20), which leaves more error than that; `iterations: 1000` is the plain call to compare against. |

When it computes from scratch instead -- still the right answer, at a plain
call's cost:

- **anything was deleted** -- a node or a relationship -- **or a node gained or
  lost a label**, since the last call. Deletions are not applied as updates: a
  removed relationship can split a component or move PageRank mass anywhere;
- more nodes and relationships were added since the last call than the graph's
  log of additions keeps -- between half a million and a million, depending on
  when it last made room (`MAX_RECORDED_ADDITIONS`);
- after the update, the result's node count (or, with no filter, its
  relationship count) differs from the graph's. Every write is meant to reach
  the update; this check turns one that did not into a recompute rather than
  a wrong answer.

What it keeps, and where:

- with the graph, in memory, per tenant. A restart forgets it, as it forgets
  projections;
- at most 8 results per graph; the least recently used goes first. A PageRank
  result holds a copy of the graph's adjacency, so this bounds the memory it
  can hold to a few times the graph's own relationship arrays.

What it refuses:

- `incremental` on any other algorithm (`unknown config key`). Closeness,
  betweenness and the like depend on paths through the whole graph, which one
  new relationship can change anywhere;
- an `incremental` that is not `true` or `false`;
- `incremental: true` with `graph`: a projection is a snapshot, and the
  incremental result follows the live graph;
- `incremental: true` with `iterations` on PageRank: it runs until every
  residual is small, not for a number of iterations;
- a `damping` that is not above 0 and below 1.

## Embeddings

**`gds.fastRP` and `gds.node2vec` are the one exception to "`gds.*` is the
same row" in the introduction above.** Both names are deliberately refused
rather than resolved (`GDS_DIVERGENT` in `operator.rs`): GDS's node2vec is
skip-gram-trained and ours is not, and FastRP's resemblance to GDS's has not
been checked against GDS's own defaults and knobs. `algo.fastRP`,
`samyama.fastRP`, the bare `fastRP`, and the `node2vec` equivalents are
unaffected -- only the `gds.` spelling is blocked, the same way an unrelated
name like `gds.alpha.triangles` is.

Both write a vector as a node property (`writeProperty`, default `embedding`)
rather than only streaming it -- ML-06 asks for the result "stored as vector
properties". They write whether or not `writeProperty` is given, which the
algorithms under "Write-back" above do only when asked; that is the
deliberate exception, documented at the call site. Both require write access
(`CALL ... YIELD node, embedding` through `MutQueryExecutor`) for that reason,
and both are seeded and reproducible: no call to a clock or a process RNG,
every random draw is a pure function of `(seed, node index, dimension index)`
computed with SplitMix64.

| Config | Effect | Access |
|---|---|---|
| (none), or `write: true` | Stores `embedding` on every node in scope and yields it | Write |
| `writeProperty: 'p'` | Stores `p` instead | Write |
| `write: false` | Yields the rows and stores nothing (#1736) | Read |
| `write: false, writeProperty: 'p'` | Refused: it asks for no write and for one | -- |

The stored value is a `Vector` (`f32` per dimension), the type the vector index
reads directly, so an index on the property finds a node by its own embedding
with no conversion (`tests/graph_embeddings.rs`). The yielded
`embedding` carries the same `f32` values widened back to floats, so a stream
returns exactly what a write would have stored. A list literal stays 64-bit
(#628); the narrowing applies to stored embeddings only.

Running the call again overwrites the stored vectors, which is how they are
refreshed. Nothing records which run, config or seed produced a stored vector:
versioning (ML-06's "versioned") is not built. `mutate` mode is refused for both:
they write their embedding to the nodes in the store, not into a projection.

**node2vec here runs the real biased 2nd-order random walks (`returnFactor` =
p, `inOutFactor` = q) but embeds them with a random-projection of the walks'
co-occurrence counts, not skip-gram/word2vec training** -- see
`samyama_graph_algorithms::embeddings` for what that means. It is not a
drop-in replacement for a from-scratch SGNS-trained node2vec.

| Algorithm | Cypher name | Directedness | Weights | Self-loops | Disconnected | Tie-breaking | Normalisation |
|---|---|---|---|---|---|---|---|
| FastRP | fastRP | Both, symmetrised: successors and predecessors are merged into one neighbour list before propagating | Ignored | Counted twice: a self-loop's target appears in both the out- and in-neighbour list that gets merged | An isolated node's row is the zero vector: nothing propagates into it at any depth | Not applicable: one row per node, no ranking | L2-normalised per row by default (`normalize: true`); deterministic given `seed`, no RNG |
| node2vec | node2vec | Both, symmetrised, the same way as FastRP, for both the walk and the co-occurrence projection | Ignored | A self-loop is a neighbour like any other and can be walked to and from | An isolated node's walk never leaves it, so it records no co-occurrence pair and its row is the zero vector | Not applicable: one row per node, no ranking | L2-normalised per row; deterministic given `seed`, no RNG. **Not skip-gram-trained (differs)** -- see above |

## Training datasets

A split that puts the same entity, the same community, the same source or a
later timestamp on both sides of the train/test boundary lets a model score
well by recognising what it was trained on (ML-05). `split` keeps whole groups
on one side; `splitLeakage` reads a stored split back and lists every leak
across it, so a clean split returns no rows and a naive one is measured.

```cypher
CALL algo.split({strategy: 'entity', label: 'Record', edgeType: 'SAME_AS',
                 ratios: [0.8, 0.1, 0.1], seed: 7, writeProperty: 'split'})
YIELD node, split RETURN split, count(*);

CALL algo.splitLeakage({strategy: 'entity', label: 'Record', edgeType: 'SAME_AS', hops: 3})
YIELD node1, node2, split1, split2, reason RETURN count(*) AS leaks;
```

Strategies: `entity` (components of `edgeType`), `community` (Louvain),
`source` (a value of `property`), `time` (`property` as a number or a
date/datetime: earliest to train, latest to test) and `random`, the negative
control, which `splitLeakage` refuses because it keeps nothing together.
A node missing the `property` a strategy reads is refused, not dropped.
**Sizes are approximate when groups are large**: a group is never cut to hit a
ratio, and placing them largest first keeps the overshoot to one group per split.

| Algorithm | Cypher name | Directedness | Weights | Self-loops | Disconnected | Tie-breaking | Normalisation |
|---|---|---|---|---|---|---|---|
| Train/val/test split | split, trainTestSplit | entity: weak components of `edgeType`, direction ignored; community: Louvain's symmetrised graph; time, source, random: edges unused | Ignored | entity: a self-loop links a record to itself, so it changes no group | Each component, community or source is a group of its own; an isolated node is a group of one | Groups are shuffled by `seed`, placed largest first, each into the split furthest below its target, the earlier split on a tie; time: ordered by time then node id, and equal times share a split | Ratios must sum to 1; `[train, test]` or `[train, val, test]`. Reproducible from `seed` |
| Split leakage check | splitLeakage, leakageCheck | entity: walks `edgeType` in both directions up to `hops` (default 3); community: Louvain recomputed on the graph as it is now; time, source: edges unused | Ignored | entity: a self-loop is walked like any edge and never pairs a node with itself | Nodes in different components are never a leak; every node in scope must hold a split, or the call is refused | Rows ordered by node ids; community and source report one row per group and pair of splits it spans, with its smallest node on each side | None: one row per leak, so `count(*)` is the leakage figure; an equal time across a boundary is not a leak |
| Benchmark contamination | contamination, ngramOverlap, contaminationCheck | No edges: it compares the text property of the `corpusLabel` nodes with that of the `benchmarkLabel` nodes | Ignored | Not applicable; a node with both labels is never paired with itself | Not applicable: every corpus text is compared with every benchmark item; an empty text (no tokens) never matches; a label with no nodes, or a node without a string text, is refused | Rows by overlap, highest first, then corpus node id, then benchmark node id | `overlap` = the benchmark item's distinct word n-grams found in the corpus text / all of its distinct n-grams, in (0, 1]; text lower-cased and split on every non-alphanumeric character; an item shorter than `n` tokens is one gram, its whole sequence |

`contamination` checks the other direction (ML-12): whether a training corpus
already contains the items of a test set. The benchmark is whatever is loaded
under `benchmarkLabel`; none ships with the engine. A pair is reported when at
least `minOverlap` (default 0.5) of the benchmark item's word `n`-grams
(default 8) occur in the corpus text, so a question quoted verbatim inside a
long document scores 1.0.

```cypher graph=benchmark-contamination
CALL algo.contamination({corpusLabel: 'Doc', benchmarkLabel: 'Question',
                         property: 'text', n: 8, minOverlap: 0.5})
YIELD corpus, benchmark, shared, ngrams, overlap
RETURN count(DISTINCT benchmark) AS seenQuestions;
```

Exact overlap only: a paraphrase shares no long n-grams and is not found, and
a small `n` (2 or 3) reports common phrases rather than copying.

## Retrieval (GraphRAG)

`algo.graphRag` (also `algo.retrieve`) is GraphRAG retrieval in one call
(AI-07): a vector search for the nodes nearest the question, then the graph
around them.

```cypher
CALL algo.graphRag({query: [0.12, 0.33, 0.05], label: 'Chunk', property: 'embedding', strategy: 'local', k: 5, hops: 2}) YIELD node, score, hops, seed, community, path
```

| Key | Default | What it does |
|---|---|---|
| `query`, `label`, `property` | required | The question's embedding, and the vector index to search: `:label(property)`. The engine does not embed text: embed the question with the model that embedded `property` |
| `strategy` | `local` | `local`: each seed and the nodes within `hops` of it. `global`: every member of the `communities` communities (Louvain) whose seeds are most similar in total. `drift`: `local`, then the rest of each seed's community |
| `k` | 5 | Seeds: the `k` nearest nodes (1 to 1,000) |
| `hops`, `decay` | 2, 0.5 | How far the walk goes (0 to 10), and what each hop multiplies a score by (above 0, at most 1) |
| `communities` | 3 | How many communities `global` returns |
| `limit` | 50 | The most rows |
| `edgeType` | all | Walk, and form communities, over this relationship type only |
| `timeProperty` with `since` and/or `until` | none | Keep every node, seed or reached, to a window on that property. A node without it is outside. The walk does not pass through a node outside the window. Compared as numbers: an integer or float as it is, a `DateTime` as milliseconds since the epoch, a `Date` as days |
| `hierarchy` with `under` | none | Take seeds only from the subtree under node `under` in that hierarchy index. The walk may leave the subtree: what is connected to a fact need not be in its branch |

Rows, highest `score` first, then fewer `hops`, then node id:

| Column | Meaning |
|---|---|
| `node` | The retrieved node |
| `score` | `local` and `drift`: the seed's similarity times `decay^hops`; a node reached through its community scores one hop past `hops`. `global`: the community's total seed similarity |
| `hops`, `path` | Hops from the seed, and the node ids from the seed to here. `null` and `[]` for a node reached through its community |
| `seed` | The id of the seed it was reached from; `null` in `global` |
| `community` | Its Louvain community, in `global` and `drift`; `null` in `local` |

A node near two seeds is returned once, for its best score; on a tie, the
seed nearer the question wins.

| Algorithm | Cypher name | Directedness | Weights | Self-loops | Disconnected | Tie-breaking | Normalisation |
|---|---|---|---|---|---|---|---|
| GraphRAG retrieval | graphRag, retrieve | The walk and the communities are undirected: what is connected to a fact does not depend on which way an edge was written | Ignored: relationship weights do not change the walk or the communities | Walked, but they reach nothing new; a self-loop never makes a node its own seed twice | The walk stays in each seed's component; `global` returns only communities that contain a seed | By score, then fewer hops, then node id; a node near several seeds keeps its best score, the earlier (nearer) seed on a tie | Scores are similarities from the vector index's metric times `decay^hops`, not normalised to sum to 1; `global` scores are sums of seed similarities |

## Structure-aware (positions in space)

For graphs whose nodes have 3D or geographic positions, declared with
`CREATE STRUCTURE INDEX` or detected (#2037):

```cypher
CREATE STRUCTURE INDEX pdb ON :Residue(x, y, z) CONTACT_RADIUS 8.0
```

```cypher
CALL algo.structural.astar(1, 42, {structure: 'pdb', cost: 'length'}) YIELD path, hops, length, direct, stretch, expanded, expandedUnguided
```

```cypher
CALL algo.structural.stress({structure: 'pdb', radius: 8.0}) YIELD source, target, distance, pathLength, hops, stretch
```

- **`algo.structural.astar(source, target, {...})`** is the shortest path, guided
  by the straight line to the target. `cost: 'length'` (the default) minimises
  total distance, each relationship as long as the straight line between its
  ends; `cost: 'hops'` minimises relationships, guided by the straight-line
  distance over the longest relationship. Either way the path is a shortest
  one: the guide only decides the order nodes are looked at. `expanded` is the
  number of nodes the guided search looked at, and `expandedUnguided` the
  number the same search looked at without a guide, on the same call.
- **`algo.structural.stress({...})`** returns every pair of nodes within
  `radius` of each other that no relationship joins, with the shortest path
  between them through the graph. `stretch` is that path's length over the
  straight line: 1 means the graph goes straight there, 10 means a ten-times
  detour. Pairs no path joins come first, with `pathLength`, `hops` and
  `stretch` null -- a close pair the graph cannot connect at all is the
  strongest sign of a missing link.

- **`algo.structural.spatialLouvain({...})`** is Louvain against a null
  model that expects near nodes to link more: `P_ij = k_i k_j f(d_ij)`, with
  the deterrence `f` measured from the graph in `bins` distance bands (default
  20), so the model expects exactly as many edges at each distance as there
  are (Expert et al., PNAS 2011). Communities are groups more connected than
  their distances explain, rather than the spatial blobs ordinary Louvain
  tends to find. On Expert's benchmark with about 23 links per node it found
  two groups mixed in space exactly (NMI 1.00) where `algo.louvain` scored
  0.69; on a sparse graph (5 per node) neither does, and on a dense one both
  do. It gives every pair a value, so it is limited to 2,000 positioned nodes.

- **`algo.structural.motif({...})`** finds every placement of a small
  pattern: up to 8 nodes, each a label or a map of `label` and property
  values, the distances between them as `[a, b, min, max]`, and optionally
  relationships as `[a, b]` or `[a, b, 'TYPE']` (either way). Only distances
  are compared, so a match does not depend on how the structure is turned or
  moved (SE(3)-invariant): a catalytic triad is found in any protein whatever
  its orientation. Each row is `nodes` (node ids in pattern order) and
  `distances` (in the order given). Every node must be tied to the others by
  a distance -- an untied node could be anywhere -- and the bounds prune the
  search: each node after the first is looked for only near one already
  placed. A pattern that still tests more than 10 million placements is
  refused as too loose.

```cypher
CALL algo.structural.motif({structure: 'pdb',
  nodes: [{label: 'Residue', name: 'HIS'}, {name: 'ASP'}, {name: 'SER'}],
  distances: [[0, 1, 4.0, 7.0], [0, 2, 4.0, 7.0], [1, 2, 5.0, 9.0]],
  limit: 100}) YIELD nodes, distances
```

All four walk, group or place **only nodes with a position** under the structure, over relationships
between two such nodes (`edgeType` narrows them further). A node without a
position could be a shortcut the guide cannot measure, which would make a path
that is not shortest look shortest. Distances are the structure's own:
Euclidean in its units for 3D, great-circle metres plus elevation for
geographic positions. Hierarchy and space-time structures have no such
distance and are refused. `structure` may be left out when the graph has
exactly one 3D or geographic structure.

| Algorithm | Cypher name | Directedness | Weights | Self-loops | Disconnected | Tie-breaking | Normalisation |
|---|---|---|---|---|---|---|---|
| Structure-guided shortest path | structural.astar | Undirected by default; `undirected: false` follows relationships as stored | The straight-line length between a relationship's ends (`cost: 'length'`), or 1 per relationship (`cost: 'hops'`); property weights are not read | Walked at length 0; never on a shortest path | No row when no path joins source and target | Equal routes: the one reached by the lower-priority, longer-so-far entry, then the lower node index, the same on every run | `stretch` = path length / straight-line distance, null when source and target coincide |
| Spatial Louvain | structural.spatialLouvain | Undirected: a relationship either way joins a pair once | Ignored: the null model counts pairs, so property weights are not read | Ignored | Each component is grouped on its own; an isolated node is its own community | Nodes are moved in id order and ties go to the lower community id, so the same graph gives the same communities; ids are numbered from 0 in order of first appearance | `modularity` is spatial modularity: (edges inside communities - their expected number under the measured deterrence) / 2m; null with no relationships |
| Structural motif | structural.motif | Distances are symmetric; a pattern edge matches a relationship either way | Straight-line distances between positions; property weights are not read | A pattern node is never placed on the same graph node as another | A node with no position is never placed; matches need not be connected by relationships unless `edges` asks | Node id order of the first placed node, then of each next; two pattern nodes asking for the same thing give each match in both orders | `distances` are the structure's own distances, in its units (metres for geographic positions) |
| Structural stress | structural.stress | Undirected: closeness in space is symmetric | Straight-line lengths, as above | Ignored: a node is never paired with itself; coincident nodes are skipped | Pairs no path joins are returned first, with null `pathLength`, `hops`, `stretch` | Unreachable first, then highest stretch, then node ids | `stretch` = shortest path length / straight-line distance, at least 1 |

## Not a graph algorithm

| Algorithm | Cypher name | Directedness | Weights | Self-loops | Disconnected | Tie-breaking | Normalisation |
|---|---|---|---|---|---|---|---|
| PCA | pca | No edges: it reads numeric node properties | Node properties, not edge weights; a non-numeric or missing value is the caller's to handle | Not applicable | Not applicable: there is no graph | Components in eigenvalue-descending order; equal eigenvalues give an arbitrary but reproducible basis | Centred by default, scaled on request. **Component sign is not fixed** **(differs)**. Deterministic: a fixed start vector and a seeded RNG |
| Optimisation solvers | or.solve | Not applicable | Not applicable | Not applicable | Not applicable | Solver-specific; every solver is seed-reproducible (OPT-08) | Solver-specific. Every row carries `objective`, `feasible`, `gap`, `iterations`, `max_iterations` and `total_time_ms` (OPT-09), multi-objective rows included, and `evaluations` and `stopped_by` (`iterations`, `time_budget` or `evaluation_budget`) for the optional `timeBudgetMs` and `maxEvaluations` limits (OPT-11); `fitness` includes the constraint penalty, `objective` does not |

## Where a convention differs from the obvious one

The rows marked **(differs)** are the ones a user coming from NetworkX, LDBC or
Neo4j would get wrong by assuming. They are not all defects — counting a
reciprocal edge twice in label propagation is a choice — but each is a place
where our number and another engine's number disagree for a reason that is not
the graph. `CH-ALGO-PARITY` checks the ones that have a reference
implementation; this document is where the rest are at least visible.

The strongest of them, in the order that would surprise a user most:

1. **MST returns a forest, not a tree.** A disconnected graph has no spanning
   tree, so `algo.mst` spans every component and yields `components` beside
   `total_weight`. The edge rows look the same either way; that number is what
   tells them apart.
2. **Weighted path, A\* and Yen's refuse negative edges.** The algorithms skip
   them, which answers over a different graph, so the Cypher calls refuse and
   name `bellmanFord`. A library caller reaching past Cypher still gets the
   skip (#1303).
3. **Degree centrality ignores its own `bidirectional` argument.** It is always
   out-degree plus in-degree.
4. **ArticleRank drops dangling mass**, so its scores do not sum to 1 and are
   not comparable with PageRank's.
5. **Max flow's augmenting path is hash-ordered.** The flow value is unique and
   stable; the path chosen to carry it is not.

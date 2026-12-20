# ADR-045: Two-Planner Investment Policy and Exit Criteria for Cost-Based Default

## Status
Accepted

## Date
2026-12-10

## Context

Samyama currently ships two `MATCH` planning paths inside `src/query/executor/planner.rs` (`Planner::dispatch_plan_match_inner`):

1. **Rule-based planner (`plan_match`, forced via `CYPHER planner=legacy` or `SAMYAMA_GRAPH_NATIVE=false`):** Deterministic single-plan compiler covering the entire Cypher surface (including variable-length `*min..max` paths, `shortestPath`, non-`TRAIL` restrictors, undirected and multi-type relationships, named subgraphs, OEH hierarchy `subsumes()`, spatial `point.*` / `nearest` k-NN scans, WCO `TrieJoin` on cyclic patterns with parallel edges, and clause-level rewrites such as far-end-anchored `HashJoin`).
2. **Cost-based graph-native enumerator (`plan_match_native`, ADR-015, forced via `CYPHER planner=cost`, `CYPHER plan=N`, or `SAMYAMA_GRAPH_NATIVE=true`):** Enumerates starting anchors, traversal directions, and `ExpandInto` placements over `LogicalPlanNode` and prices candidates against `GraphCatalog` triple-level degree statistics (`src/query/executor/{plan_enumerator.rs,cost_model.rs}`).

The cost-based planner was briefly enabled by default in `#1729` (2026-11-19), then reverted to **opt-in** on `main` in `#2455` (`v1.0.2` release gate) and on `dev` in `#2516` after benchmark gating (`#2515`) exposed four concrete gaps:

1. **Analytical latency regressions (`CH-REGRESS` & `LDBC SNB-BI` SF1):** `12/62` `CH-REGRESS` queries and `13/20` `SNB-BI` queries regressed under `SAMYAMA_GRAPH_NATIVE=true` (including `BI-3` `136–199×`, `BI-6` `139×`, `BI-8` `41×`, and `BI-9` `8×`). Root causes:
   - Placeholder selectivities in `cost_model.rs` (`Filter = 0.5`, `IndexLookup = 10.0`, untyped `ExpandInto = 0.1`, `TrieJoin = 0.1^k`) mis-rank selective filters and multi-hop joins against `GraphCatalog` degree skew.
   - Multi-`MATCH` and `WITH` pipeline boundaries where chaining into a selective second `MATCH` beats or loses to an independently anchored `HashJoin` (`#2518`) depending on selectivity, and post-`WITH` `WHERE` predicates are not pushed into enumerator cost estimation.
2. **Cyclic pattern WCO `TrieJoin` carve-out (`Planner::is_cyclic`, `#2249` / `PERF-07`):** `plan_match` closes cycles with a worst-case-optimal `TrieJoin` that preserves parallel-edge multiplicity. `plan_match_native` closes cycles with `ExpandInto` behind synthesized relationship-uniqueness `Filter`s (`__iso_rel_*`), preventing its `TrieJoin` rewrite from merging across the filter. `dispatch_plan_match_inner` therefore bypasses `plan_match_native` on cyclic patterns unless `CYPHER planner=cost` is requested explicitly.
3. **Domain-index carve-out (`Planner::uses_default_only_index` & `nearest_pending`, `NDS-04`):** OEH hierarchy `subsumes()` (ADR-035), spatial `point.*` index predicates, and `ORDER BY point.distance(...) LIMIT k` (`nearest`) are only recognized by `plan_match`; `plan_match_native` treats them as generic `0.5`-selectivity post-scan filters.
4. **Non-enumerable AST shapes (`Planner::not_enumerable`) and Named Subgraphs (`#337`):** Variable-length relationships, `shortestPath` / selectors, non-`TRAIL` restrictors, undirected edges, multi-type edges (`[:A|B]`), inline edge properties, non-literal inline node property expressions, named paths (`p = ...`), and `GRAPH` / named-subgraph queries (`self.subgraph.is_some()`) fall back to `plan_match`.

Without written exit criteria and an explicit two-planner investment policy:
- Engineers fixing query regressions (e.g., anchored `HashJoin` in `#2518`, operator type-index startup in `#2528`, aggregation pushdown in ADR-027) face ambiguity over whether improvements to `plan_match` are throwaway work.
- Re-enabling `SAMYAMA_GRAPH_NATIVE=true` by default risks becoming a subjective judgment call rather than an objective, regression-tested gate.

## Decision

### 1. Strategic Direction & Permanent Role of Both Planners

- **Target default:** The cost-based graph-native planner (`plan_match_native`) **will** become the default planner again once all five objective exit criteria (`EC-1` through `EC-5` below) pass simultaneously on `dev`.
- **Permanent retention of `plan_match` (`CYPHER planner=legacy`):** Even after `SAMYAMA_GRAPH_NATIVE` flips back to `true` by default, `plan_match` is **retained permanently** (not deprecated or deleted) for three roles:
  1. **Total-coverage deterministic fallback** for `Planner::not_enumerable` AST shapes, scoped named-subgraph queries (`#337`) until WCO operators are subgraph-confined, and zero-statistics cold graphs.
  2. **Differential correctness oracle** in CI (`tests/plan_equivalence.rs` and `tests/planner_parity_and_exit_gates.rs`), checking that every forceable enumerated plan (`CYPHER plan=1..K`) returns the exact same row multiset as `CYPHER planner=legacy`.
  3. **Production escape hatch** (`CYPHER planner=legacy` per query, `"planner": "legacy"` over HTTP, or `SAMYAMA_GRAPH_NATIVE=false` process-wide) so an unexpected cost mis-estimate in production has an immediate zero-redeploy mitigation.

### 2. Two-Planner Investment Policy ("No-Stranded-Rule Parity Policy")

While `SAMYAMA_GRAPH_NATIVE` remains opt-in (`false` by default):

1. **Invest first in planner-agnostic layers (zero duplication):**
   - Physical Volcano/vectorized operators (`src/query/executor/operator.rs`, `HashJoin`, `TrieJoin`, `ExpandInto`, `IndexScan`, type-index fast paths like `#2528`).
   - `GraphCatalog` statistics collection, histograms, and persistence across `.sgsnap` / WAL recovery.
   - Clause-level AST / pipeline rewrites above `dispatch_plan_match` (such as multi-`MATCH` anchored `HashJoin` splitting in `#2518` or `WITH` predicate pushdown) that automatically feed smaller, better-anchored `MatchClause`s into whichever `MATCH` planner runs underneath.
2. **No stranded `plan_match`-only optimizations on enumerable shapes:**
   - If a performance fix applies to a single enumerable `MatchClause` (where `Planner::not_enumerable(clause).is_none()`), landing a heuristic in `plan_match` is **allowed and encouraged** to unblock current default users, **provided** the PR either:
     - (a) exposes the same operator/rewrite in `plan_enumerator.rs` + `cost_model.rs` in the same PR, **or**
     - (b) opens/updates a linked `planner-parity` issue referencing the exact `EC-*` gate and adds the query shape to `tests/planner_parity_and_exit_gates.rs` so correctness parity between `CYPHER planner=legacy` and `CYPHER planner=cost` (`plan=1..K`) is locked in immediately.
3. **Syntax extensions for non-enumerable Cypher features** (e.g., new path selectors, GQL quantifiers, SQL/PGQ `GRAPH_TABLE` lowering in ADR-044) may target `plan_match` (or clause-level lowering) first, as long as `Planner::not_enumerable` classifies any unsupported `MatchClause` explicitly so `CYPHER plan=N` (`N > 1`) refuses cleanly instead of silently mis-planning.

### 3. Objective Exit Criteria to Flip `SAMYAMA_GRAPH_NATIVE=true` by Default

Flipping `PlannerConfig::default().graph_native` back to `true` requires a dedicated PR whose description attaches passing evidence for all five gates below:

| Gate | Requirement | Verification Artifact / Command |
|------|-------------|---------------------------------|
| **`EC-1`: Differential Multiset Correctness** | 100% row-multiset parity across `CYPHER planner=legacy`, `CYPHER planner=cost`, and **every** `CYPHER plan=1..K` candidate across the full equivalence and exit-gate corpora (covering cyclic triangles/4-cycles with parallel edges & self-loops, far-end-anchored two-`MATCH` joins, `WITH` aggregation + post-`WITH` `WHERE`, `OPTIONAL MATCH` + `count`, composite labels, and relationship uniqueness). Zero panics or planning errors on valid Cypher. | `cargo test --test plan_equivalence --test planner_parity_and_exit_gates` in mandatory CI. |
| **`EC-2`: Elimination of `is_cyclic` & `uses_default_only_index` Carve-Outs** | (a) `plan_match_native` lowers cyclic patterns to WCO `TrieJoin` while preserving parallel-edge and self-loop relationship uniqueness (`#2249` / `PERF-07`), allowing `Self::is_cyclic` bypass in `dispatch_plan_match_inner` to be deleted.<br>(b) `plan_enumerator` + `cost_model` natively generate and price OEH `subsumes()` (`HIERARCHY_ROLLUP_COST` / `HIERARCHY_DESCENDANT_SCAN_COST`, ADR-035), spatial `point.*` index scans, and `nearest` k-NN scans (`NDS-04`), allowing `Self::uses_default_only_index` and `nearest_pending` bypasses to be deleted. | `tests/wco_cyclic_planning.rs`, OEH hierarchy tests, spatial index tests running with `CYPHER planner=cost` and `is_cyclic` / `uses_default_only_index` carve-outs removed. |
| **`EC-3`: Calibrated Selectivity & Multi-Clause Costing** | (a) Replace hardcoded `Filter = 0.5` and `IndexLookup = 10.0` constants in `cost_model.rs` with catalog-backed selectivity estimates (distinct-value / index-cardinality ratios for `=`, `IN`, range, and label predicates, plus `GraphCatalog` statistics persisted/rebuilt after snapshot import).<br>(b) Cost-compare chained pipeline expansion vs far-end-anchored `HashJoin` (`#2518`) and push post-`WITH` `WHERE` filters into upstream `MATCH` cardinality estimation. | Unit & integration tests in `cost_model_cov_tests.rs`, `tests/anchored_scan_after_import.rs`, `tests/anchored_join_planning.rs`, and `tests/planner_parity_and_exit_gates.rs`. |
| **`EC-4`: Benchmark Non-Regression on `CH-REGRESS` & `LDBC SNB-BI` SF1** | Comparing `SAMYAMA_GRAPH_NATIVE=true` against `SAMYAMA_GRAPH_NATIVE=false` on identical hardware and warmed snapshots:<br>- **`CH-REGRESS` (62-query suite):** `0` queries slower than `1.20×` legacy latency (noise floor `5 ms` excluded), geometric-mean latency ratio `<= 0.95×`.<br>- **`LDBC SNB-BI` SF1 (all 20 BI queries, `#2515`):** `0` timeouts, `0` queries slower than `1.25×` legacy latency (specifically verifying former regressions `BI-3`, `BI-6`, `BI-8`, `BI-9`), and geometric-mean latency ratio `<= 0.85×`. | Benchmark report committed/attached to the default-flip PR (`#2515` closure table). |
| **`EC-5`: Observability & Escape-Hatch Readiness** | `EXPLAIN` and `PROFILE` report the active planner (`cost` vs `legacy`), estimated vs actual row counts (`PROFILE`), `Forceable plans: K`, and the exact fallback reason whenever `not_enumerable` or `subgraph` routing triggers. `CYPHER planner=legacy` and `SAMYAMA_GRAPH_NATIVE=false` remain covered by `tests/graph_native_default.rs`. | `cargo test --test graph_native_default --test planner_parity_and_exit_gates`. |

## Consequences

### Positive
- **Clear daily engineering rule:** Clause-level and operator-level work (`#2518`, `#2528`) proceeds at full speed without fear of wasted effort, while `MatchClause`-local heuristics never silently diverge from the cost planner.
- **No repeat of the `#1729 -> #2455` flip-flop:** Re-enabling `SAMYAMA_GRAPH_NATIVE=true` requires `EC-1..EC-5` quantitative proof, especially on `LDBC SNB-BI` SF1 and `CH-REGRESS`.
- **Continuous correctness testing today:** Even while `SAMYAMA_GRAPH_NATIVE` is opt-in, CI exercises `CYPHER planner=cost` and `CYPHER plan=1..K` on every PR via `tests/plan_equivalence.rs` and `tests/planner_parity_and_exit_gates.rs`.

### Negative
- Dual-path maintenance continues for `MatchClause`-local index recognition until `EC-2` removes the `is_cyclic` and `uses_default_only_index` carve-outs.
- Slightly longer integration test suite (`planner_parity_and_exit_gates.rs` runs every query across `legacy`, `cost`, and all `1..=K` forceable plans, though runtime is `< 0.5 s` in-memory).

## Alternatives Considered

1. **Freeze `plan_match` completely until `plan_match_native` is ready:** Rejected. Production and benchmark workloads run the default planner today; refusing low-risk clause/operator wins (such as `#2518` and `#2528`) hurts current users unnecessarily when clause-level/operator-level improvements lift both planners.
2. **Delete `plan_match` once `SAMYAMA_GRAPH_NATIVE=true` flips:** Rejected. `plan_match` costs very little to retain once feature-frozen for enumerable shapes, provides total Cypher surface coverage for `not_enumerable` patterns, serves as a differential test oracle for `CYPHER plan=1..K`, and gives operators a zero-downtime `CYPHER planner=legacy` escape hatch.
3. **Flip `SAMYAMA_GRAPH_NATIVE=true` per query shape via growing whitelist heuristics:** Rejected. Implicit shape whitelists invert the carve-out problem into opaque plan instability; explicit `EC-1..EC-5` exit gates with `EXPLAIN` provenance are far easier to reason about.

## Related Decisions

- [ADR-014: EXPLAIN and PROFILE Query Plan Visualization](./ADR-014-explain-profile-queries.md)
- [ADR-015: Graph-Native Query Planning](./ADR-015-graph-native-query-planning.md)
- [ADR-017: Adjacency-Aware Aggregation Planning](./ADR-017-adjacency-aware-aggregation-planning.md)
- [ADR-027: Aggregation Push-Down and WITH Push-Down](./ADR-027-aggregation-with-pushdown.md)
- [ADR-035: OEH — Order-Embedded Hierarchy Index](./ADR-035-oeh-hierarchy-index.md)
- [ADR-040: Multi-Hop Query Optimization](./ADR-040-multi-hop-query-optimization.md)

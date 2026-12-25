//! Network-Aware Operator Cost Algebra for Sharded and Federated Graph Execution (PERF-13, #2591).
//!
//! Extends the single-node `LogicalPlanNode` cardinality estimator with a multi-dimensional
//! `(cpu_cost, net_bytes, net_rtts)` cost vector parameterized by [`NetworkCostProfile`] and
//! [`PartitionCutCatalog`]:
//! - **Zero-overhead single-node identity**: when `NetworkCostProfile::is_zero()` (or `None`),
//!   [`estimate_plan_cost_with_network`] delegates directly to [`estimate_plan_cost`] with
//!   `net_bytes = 0`, `net_rtts = 0`, and identical `total_cost == cpu_cost`.
//! - **Distributed physical strategies**:
//!   1. `RemoteExpand`: batched cross-shard frontier RPCs governed by
//!      $p_{\text{cut}}(L_{\text{src}}, T, L_{\text{tgt}})$.
//!   2. `ShipBindings`: ship compact frontier bindings to a co-located shard or federated
//!      remote KG (`#320`) so subsequent multi-hop joins execute 100% locally on the remote host.
//!   3. `DistributedSemiJoin`: push a compact **BloomFilter** (`10 bits/key`, 1% FPR) or
//!      **RoaringBitmap** (`2 bytes/id`) in `1 RTT` to prune a remote scan/frontier before
//!      transferring wide binding rows.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;

use crate::graph::catalog::{GraphCatalog, TriplePattern};
use crate::graph::{GraphStore, Label};
use crate::index::manager::IndexManager;
use crate::query::ast::{MatchClause, Query, WhereClause};
use crate::query::executor::cost_model::estimate_plan_cost;
use crate::query::executor::logical_plan::{ExpandDirection, LogicalPlanNode, PatternGraph};
use crate::query::executor::plan_enumerator::{enumerate_plans, EnumerationConfig};
use crate::query::executor::{ExecutionError, ExecutionResult};
use crate::sharding::placement::{PartitionCutCatalog, ShardPlacement};

/// Network latency and bandwidth cost parameters in nanoseconds.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NetworkCostProfile {
    /// Round-trip latency per cross-shard or federated RPC (`ns`).
    pub rtt_ns: f64,
    /// Serialization + wire transfer cost per byte (`ns / byte`).
    pub byte_transfer_ns: f64,
    /// Local CPU cost per abstract catalog row unit (`ns / row`) when combining CPU and network.
    pub local_row_cpu_ns: f64,
    /// Maximum frontier bindings packed into one shard RPC batch before pipelining additional RTTs.
    pub rpc_batch_capacity: usize,
    /// Average serialized byte width of one intermediate binding row (`NodeId` + bound properties).
    pub binding_row_bytes: usize,
}

impl Default for NetworkCostProfile {
    fn default() -> Self {
        Self::single_node_zero()
    }
}

impl NetworkCostProfile {
    /// Single-node shared-memory execution (`rtt_ns = 0`, `byte_transfer_ns = 0`).
    pub const fn single_node_zero() -> Self {
        Self {
            rtt_ns: 0.0,
            byte_transfer_ns: 0.0,
            local_row_cpu_ns: 1.0,
            rpc_batch_capacity: 1_024,
            binding_row_bytes: 64,
        }
    }

    /// Same-host loopback / Unix-socket multi-process profile (`25 µs` RTT, `20 GB/s` = `0.05 ns/B`).
    pub const fn loopback() -> Self {
        Self {
            rtt_ns: 25_000.0,
            byte_transfer_ns: 0.05,
            local_row_cpu_ns: 25.0,
            rpc_batch_capacity: 2_048,
            binding_row_bytes: 64,
        }
    }

    /// Intra-AZ datacenter profile (`0.2 ms` = `200,000 ns` RTT, `10 Gbps` = `0.8 ns/B`).
    pub const fn intra_az_10gbps() -> Self {
        Self {
            rtt_ns: 200_000.0,
            byte_transfer_ns: 0.8,
            local_row_cpu_ns: 25.0,
            rpc_batch_capacity: 1_024,
            binding_row_bytes: 64,
        }
    }

    /// Cross-region WAN / federated multi-KG profile (`40 ms` = `40,000,000 ns` RTT, `1 Gbps` = `8.0 ns/B`).
    pub const fn cross_region_40ms() -> Self {
        Self {
            rtt_ns: 40_000_000.0,
            byte_transfer_ns: 8.0,
            local_row_cpu_ns: 25.0,
            rpc_batch_capacity: 1_024,
            binding_row_bytes: 64,
        }
    }

    /// Returns `true` when both RTT and byte-transfer costs are zero (single-node identity mode).
    #[inline]
    pub fn is_zero(&self) -> bool {
        self.rtt_ns == 0.0 && self.byte_transfer_ns == 0.0
    }
}

/// Multi-dimensional distributed cost vector `(cpu_cost, net_bytes, net_rtts)`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DistributedCostVector {
    /// Local operator work in catalog row-probe units (identical to `estimate_plan_cost` when `is_zero()`).
    pub cpu_cost: f64,
    /// Estimated bytes serialized and shipped across shards / federated endpoints.
    pub net_bytes: u64,
    /// Estimated sequential / batched RPC round-trips.
    pub net_rtts: u64,
    /// Combined objective minimized by the planner (`cpu_cost` when `is_zero()`, else normalized `ns`).
    pub total_cost: f64,
}

impl DistributedCostVector {
    pub fn combine(cpu_cost: f64, net_bytes: u64, net_rtts: u64, profile: &NetworkCostProfile) -> Self {
        if profile.is_zero() {
            Self {
                cpu_cost,
                net_bytes: 0,
                net_rtts: 0,
                total_cost: cpu_cost,
            }
        } else {
            let total_cost = cpu_cost * profile.local_row_cpu_ns
                + (net_bytes as f64) * profile.byte_transfer_ns
                + (net_rtts as f64) * profile.rtt_ns;
            Self {
                cpu_cost,
                net_bytes,
                net_rtts,
                total_cost,
            }
        }
    }
}

/// Compact semi-join membership summary pushed across shards in 1 RTT.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SemiJoinSketchKind {
    /// Compact 32-bit chunked bitmap (`~2 bytes/id` when sparse, capped at `8 KB` per 65k chunk).
    RoaringBitmap,
    /// Space-optimal probabilistic filter (`10 bits/key` = `1.25 bytes/id` at `~1%` FPR).
    BloomFilter1Pct,
}

impl SemiJoinSketchKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::RoaringBitmap => "RoaringBitmap",
            Self::BloomFilter1Pct => "BloomFilter(1%FPR)",
        }
    }

    /// Choose the smaller sketch representation for `cardinality` keys and return `(kind, bytes, fpr)`.
    pub fn choose_for_cardinality(cardinality: f64) -> (Self, u64, f64) {
        let n = cardinality.ceil().max(1.0) as u64;
        let roaring_bytes = (n * 2 + 16).min(16_384.max(n / 8 + 64));
        let bloom_bytes = ((n * 10 + 7) / 8).max(16) + 16;
        if roaring_bytes <= bloom_bytes {
            (Self::RoaringBitmap, roaring_bytes, 0.0)
        } else {
            (Self::BloomFilter1Pct, bloom_bytes, 0.01)
        }
    }
}

/// Distributed physical execution strategy chosen for a plan tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DistributedStrategy {
    /// Standard frontier-at-a-time execution (`LocalExpand` where `p_cut = 0`, `RemoteExpand` where `p_cut > 0`).
    StandardFrontierRpc,
    /// Push a compact RoaringBitmap / BloomFilter sketch across shards to filter a remote scan/join (`DistributedSemiJoin`).
    SemiJoinSketchPushdown,
    /// Ship seed bindings to a remote co-located shard or federated KG endpoint (`#320`) so downstream hops run locally there.
    ShipBindingsCoLocatedSubplan,
}

impl DistributedStrategy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::StandardFrontierRpc => "standard-frontier-rpc",
            Self::SemiJoinSketchPushdown => "distributed-semijoin-pushdown",
            Self::ShipBindingsCoLocatedSubplan => "ship-bindings-colocated-subplan",
        }
    }
}

/// Per-operator distributed network telemetry rendered in `EXPLAIN`.
#[derive(Debug, Clone)]
pub struct DistributedOperatorAnnotation {
    pub operator: String,
    pub details: String,
    pub estimated_rows: f64,
    pub p_cut: f64,
    pub cpu_cost: f64,
    pub net_bytes: u64,
    pub net_rtts: u64,
}

/// Complete priced distributed candidate plan.
#[derive(Debug, Clone)]
pub struct DistributedCandidatePlan {
    pub logical_plan: LogicalPlanNode,
    pub strategy: DistributedStrategy,
    pub cost: DistributedCostVector,
    pub operators: Vec<DistributedOperatorAnnotation>,
}

impl DistributedCandidatePlan {
    /// Multi-line summary with per-operator `net_bytes` and `net_rtts` for `EXPLAIN`.
    pub fn format_explain(&self) -> String {
        let mut out = format!(
            "Strategy: {} (total_cost={:.0}ns, cpu_work={:.1}, net_bytes={}, net_rtts={})\n",
            self.strategy.as_str(),
            self.cost.total_cost,
            self.cost.cpu_cost,
            self.cost.net_bytes,
            self.cost.net_rtts
        );
        for op in &self.operators {
            out.push_str(&format!(
                "  - {} [{}]: est_rows={:.1}, p_cut={:.2}, cpu={:.1}, net_bytes={}, net_rtts={}\n",
                op.operator,
                op.details,
                op.estimated_rows,
                op.p_cut,
                op.cpu_cost,
                op.net_bytes,
                op.net_rtts
            ));
        }
        out
    }
}

/// Estimate the distributed `(cpu_cost, net_bytes, net_rtts, total_cost)` of `plan`.
///
/// **Zero-overhead single-node guarantee**: when `profile` is `None` or `profile.is_zero()`,
/// returns `estimate_plan_cost(plan, catalog)` directly with zero network bytes/RTTs and
/// zero extra allocations.
pub fn estimate_plan_cost_with_network(
    plan: &LogicalPlanNode,
    catalog: &GraphCatalog,
    placement: Option<&PartitionCutCatalog>,
    profile: Option<&NetworkCostProfile>,
) -> DistributedCostVector {
    let Some(prof) = profile.filter(|p| !p.is_zero()) else {
        let cpu = estimate_plan_cost(plan, catalog);
        return DistributedCostVector {
            cpu_cost: cpu,
            net_bytes: 0,
            net_rtts: 0,
            total_cost: cpu,
        };
    };
    let default_cat;
    let place = match placement {
        Some(p) => p,
        None => {
            default_cat = PartitionCutCatalog::single_node();
            &default_cat
        }
    };
    let mut ops = Vec::new();
    let mut var_labels = HashMap::new();
    collect_plan_labels(plan, &mut var_labels);
    let (_, cost) = price_distributed_tree(
        plan,
        catalog,
        place,
        prof,
        &var_labels,
        DistributedStrategy::StandardFrontierRpc,
        &mut ops,
    );
    cost
}

/// Collect `variable -> Label` bindings known across a `LogicalPlanNode` (including pattern hints).
fn collect_plan_labels(plan: &LogicalPlanNode, out: &mut HashMap<String, Label>) {
    match plan {
        LogicalPlanNode::LabelScan {
            variable,
            label: Some(l),
        } => {
            out.insert(variable.clone(), l.clone());
        }
        LogicalPlanNode::IndexLookup {
            variable, label, ..
        } => {
            out.insert(variable.clone(), label.clone());
        }
        LogicalPlanNode::Expand { input, .. }
        | LogicalPlanNode::ExpandInto { input, .. }
        | LogicalPlanNode::TrieJoin { input, .. }
        | LogicalPlanNode::Filter { input, .. }
        | LogicalPlanNode::AdjacencyCountAggregate { input, .. } => {
            collect_plan_labels(input, out);
        }
        LogicalPlanNode::Join { left, right, .. }
        | LogicalPlanNode::CartesianProduct { left, right } => {
            collect_plan_labels(left, out);
            collect_plan_labels(right, out);
        }
        LogicalPlanNode::LabelScan { label: None, .. } => {}
    }
}

fn batched_rtts(cross_shard_items: f64, batch_cap: usize, remote_shards: u64) -> u64 {
    if cross_shard_items <= 0.0 {
        return 0;
    }
    let cap = batch_cap.max(1) as f64;
    let waves = (cross_shard_items / cap).ceil() as u64;
    waves.max(1).max(u64::from(remote_shards > 0))
}

#[allow(clippy::too_many_arguments)]
fn price_distributed_tree(
    plan: &LogicalPlanNode,
    catalog: &GraphCatalog,
    placement: &PartitionCutCatalog,
    profile: &NetworkCostProfile,
    var_labels: &HashMap<String, Label>,
    strategy: DistributedStrategy,
    ops: &mut Vec<DistributedOperatorAnnotation>,
) -> (f64, DistributedCostVector) {
    let row_bytes = profile.binding_row_bytes.max(16) as f64;
    match plan {
        LogicalPlanNode::LabelScan { variable, label } => {
            let rows = match label {
                Some(l) => catalog.estimate_label_scan(l).max(1.0),
                None => (catalog.label_counts.values().sum::<usize>() as f64).max(1.0),
            };
            let remote_frac = placement.remote_scan_fraction(label.as_ref());
            let (op_name, net_bytes, net_rtts) =
                if matches!(strategy, DistributedStrategy::ShipBindingsCoLocatedSubplan)
                    && matches!(
                        placement.placement_for(label.as_ref()),
                        ShardPlacement::FederatedRemote { .. } | ShardPlacement::CoLocated { .. }
                    )
                    && remote_frac > 0.0
                {
                    // ShipBindings executes on the remote host and only streams final results at root;
                    // scanning on that host itself is local to that host!
                    ("RemoteHostLocalScan", 0, 0)
                } else if remote_frac > 0.0 {
                    let shipped = (rows * remote_frac * row_bytes).ceil() as u64;
                    let rtts = batched_rtts(
                        rows * remote_frac,
                        profile.rpc_batch_capacity,
                        placement.remote_fanout_shards(label.as_ref()),
                    );
                    ("DistributedScan", shipped, rtts)
                } else {
                    ("LocalScan", 0, 0)
                };
            ops.push(DistributedOperatorAnnotation {
                operator: op_name.to_string(),
                details: format!(
                    "{}:{}",
                    variable,
                    label.as_ref().map_or("*", |l| l.as_str())
                ),
                estimated_rows: rows,
                p_cut: remote_frac,
                cpu_cost: rows,
                net_bytes,
                net_rtts,
            });
            (rows, DistributedCostVector::combine(rows, net_bytes, net_rtts, profile))
        }

        LogicalPlanNode::IndexLookup {
            variable,
            label,
            property,
            ..
        } => {
            let rows = 10.0_f64.min(catalog.estimate_label_scan(label).max(1.0));
            let remote_frac = placement.remote_scan_fraction(Some(label));
            let (op_name, net_bytes, net_rtts) = if remote_frac > 0.0 {
                let shipped = (rows * remote_frac * row_bytes).ceil() as u64 + 64;
                ("RemoteIndexLookup", shipped, 1)
            } else {
                ("LocalIndexLookup", 0, 0)
            };
            ops.push(DistributedOperatorAnnotation {
                operator: op_name.to_string(),
                details: format!("{}:{}.{}", variable, label.as_str(), property),
                estimated_rows: rows,
                p_cut: remote_frac,
                cpu_cost: rows,
                net_bytes,
                net_rtts,
            });
            (rows, DistributedCostVector::combine(rows, net_bytes, net_rtts, profile))
        }

        LogicalPlanNode::Filter { input, predicate } => {
            let (in_rows, in_cost) = price_distributed_tree(
                input, catalog, placement, profile, var_labels, strategy, ops,
            );
            // Equality literal predicates are substantially more selective than generic range/boolean filters.
            let sel = estimate_filter_selectivity(predicate, catalog, var_labels);
            let out_rows = (in_rows * sel).max(1.0);
            let self_cpu = in_rows * 0.25;
            let cpu = in_cost.cpu_cost + self_cpu;
            ops.push(DistributedOperatorAnnotation {
                operator: "LocalFilter".to_string(),
                details: format!("sel={sel:.4}"),
                estimated_rows: out_rows,
                p_cut: 0.0,
                cpu_cost: self_cpu,
                net_bytes: 0,
                net_rtts: 0,
            });
            (
                out_rows,
                DistributedCostVector::combine(cpu, in_cost.net_bytes, in_cost.net_rtts, profile),
            )
        }

        LogicalPlanNode::Expand {
            input,
            source_var,
            target_var,
            edge_types,
            direction,
            ..
        } => {
            let (in_rows, in_cost) = price_distributed_tree(
                input, catalog, placement, profile, var_labels, strategy, ops,
            );
            let src_lbl = var_labels.get(source_var);
            let tgt_lbl = var_labels.get(target_var);
            let first_et = edge_types.first();

            let degree = if edge_types.is_empty() {
                2.0
            } else {
                let mut sum = 0.0;
                for et in edge_types {
                    let d = match (direction, src_lbl, tgt_lbl) {
                        (ExpandDirection::Forward, Some(sl), Some(tl)) => catalog
                            .get_triple_stats(&TriplePattern::new(sl.clone(), et.clone(), tl.clone()))
                            .map(|s| s.avg_out_degree)
                            .filter(|&v| v > 0.0)
                            .unwrap_or_else(|| catalog.estimate_expand_out(sl, et)),
                        (ExpandDirection::Reverse, Some(sl), Some(tl)) => catalog
                            .get_triple_stats(&TriplePattern::new(tl.clone(), et.clone(), sl.clone()))
                            .map(|s| s.avg_in_degree)
                            .filter(|&v| v > 0.0)
                            .unwrap_or_else(|| catalog.estimate_expand_in(sl, et)),
                        (ExpandDirection::Forward, Some(sl), None) => catalog.estimate_expand_out(sl, et),
                        (ExpandDirection::Reverse, Some(sl), None) => catalog.estimate_expand_in(sl, et),
                        _ => 1.0,
                    };
                    sum += d;
                }
                sum.max(0.1)
            };

            let out_rows = in_rows * degree;
            let pair_p_cut = placement.cut_probability(src_lbl, first_et, tgt_lbl);
            // Coordinator-driven strategies (`StandardFrontierRpc`, `SemiJoinSketchPushdown`) only
            // avoid an RPC when the target data is resident on the coordinator (`remote_scan_fraction == 0`);
            // `ShipBindingsCoLocatedSubplan` delegates execution to `src`'s host so co-located remote hops
            // (`pair_p_cut == 0`, e.g. inside a federated remote KG #320) run with zero further RTTs!
            let raw_p_cut = match strategy {
                DistributedStrategy::ShipBindingsCoLocatedSubplan => pair_p_cut,
                DistributedStrategy::StandardFrontierRpc
                | DistributedStrategy::SemiJoinSketchPushdown => {
                    pair_p_cut.max(placement.remote_scan_fraction(tgt_lbl))
                }
            };

            let (op_name, step_bytes, step_rtts, eff_cut) = if raw_p_cut <= 0.0 {
                let name = if matches!(placement.placement_for(tgt_lbl), ShardPlacement::Replicated) {
                    "ReplicatedLocalExpand"
                } else {
                    "LocalExpand"
                };
                (name, 0u64, 0u64, 0.0)
            } else {
                match strategy {
                    DistributedStrategy::StandardFrontierRpc => {
                        // Frontier bindings crossing shard boundary require remote RPC + response rows.
                        let cross_frontier = in_rows * raw_p_cut;
                        let cross_results = out_rows * raw_p_cut;
                        let req_bytes = (cross_frontier * 16.0).ceil() as u64;
                        let resp_bytes = (cross_results * row_bytes).ceil() as u64;
                        let rtts = batched_rtts(
                            cross_frontier.max(cross_results),
                            profile.rpc_batch_capacity,
                            placement.remote_fanout_shards(tgt_lbl).max(1),
                        );
                        ("RemoteExpand", req_bytes + resp_bytes, rtts, raw_p_cut)
                    }
                    DistributedStrategy::SemiJoinSketchPushdown => {
                        // Push compact sketch of `in_rows` frontier IDs in 1 RTT, returning only deduplicated
                        // unique target neighbors with column projection (24 B/row instead of 64 B full record).
                        let (sketch_kind, sketch_bytes, _) =
                            SemiJoinSketchKind::choose_for_cardinality(in_rows * raw_p_cut);
                        let resp_bytes = (out_rows * raw_p_cut * 24.0).ceil() as u64;
                        let name = match sketch_kind {
                            SemiJoinSketchKind::RoaringBitmap => "DistributedSemiJoin(RoaringBitmap)",
                            SemiJoinSketchKind::BloomFilter1Pct => "DistributedSemiJoin(BloomFilter)",
                        };
                        (name, sketch_bytes + resp_bytes, 1, raw_p_cut)
                    }
                    DistributedStrategy::ShipBindingsCoLocatedSubplan => {
                        // Ship the current frontier bindings ONCE (1 RTT) to the remote shard / federated KG;
                        // if subsequent hops stay on that same remote endpoint, their p_cut becomes 0!
                        let src_place = placement.placement_for(src_lbl);
                        let tgt_place = placement.placement_for(tgt_lbl);
                        if src_place == tgt_place {
                            ("CoLocatedRemoteExpand", 0, 0, 0.0)
                        } else {
                            let ship_bytes = (in_rows * row_bytes).ceil() as u64
                                + (out_rows.min(in_rows * 4.0) * 24.0).ceil() as u64;
                            ("ShipBindings", ship_bytes, 1, raw_p_cut)
                        }
                    }
                }
            };

            let step_cpu = out_rows;
            let total_cpu = in_cost.cpu_cost + step_cpu;
            let total_bytes = in_cost.net_bytes + step_bytes;
            let total_rtts = in_cost.net_rtts + step_rtts;

            ops.push(DistributedOperatorAnnotation {
                operator: op_name.to_string(),
                details: format!(
                    "{} -[:{} {:?}]-> {}",
                    source_var,
                    first_et.map_or("*", |e| e.as_str()),
                    direction,
                    target_var
                ),
                estimated_rows: out_rows,
                p_cut: eff_cut,
                cpu_cost: step_cpu,
                net_bytes: step_bytes,
                net_rtts: step_rtts,
            });
            (
                out_rows,
                DistributedCostVector::combine(total_cpu, total_bytes, total_rtts, profile),
            )
        }

        LogicalPlanNode::ExpandInto {
            input,
            source_var,
            target_var,
            edge_types,
            ..
        } => {
            let (in_rows, in_cost) = price_distributed_tree(
                input, catalog, placement, profile, var_labels, strategy, ops,
            );
            let src_lbl = var_labels.get(source_var);
            let tgt_lbl = var_labels.get(target_var);
            let first_et = edge_types.first();
            let p_cut = placement.cut_probability(src_lbl, first_et, tgt_lbl);
            let out_rows = (in_rows * 0.1).max(1.0);
            let (op_name, step_bytes, step_rtts) = if p_cut <= 0.0 {
                ("LocalExpandInto", 0, 0)
            } else if matches!(strategy, DistributedStrategy::SemiJoinSketchPushdown) {
                let (_, sketch_bytes, _) =
                    SemiJoinSketchKind::choose_for_cardinality(in_rows * p_cut);
                ("DistributedSemiJoin(EdgeVerify)", sketch_bytes + (out_rows as u64 * 8), 1)
            } else {
                let req = (in_rows * p_cut * 16.0).ceil() as u64;
                let rtts = batched_rtts(in_rows * p_cut, profile.rpc_batch_capacity, 1);
                ("RemoteExpandInto", req, rtts)
            };
            let total_cpu = in_cost.cpu_cost + in_rows * 0.5;
            let total_bytes = in_cost.net_bytes + step_bytes;
            let total_rtts = in_cost.net_rtts + step_rtts;
            ops.push(DistributedOperatorAnnotation {
                operator: op_name.to_string(),
                details: format!("{source_var} <-> {target_var}"),
                estimated_rows: out_rows,
                p_cut,
                cpu_cost: in_rows * 0.5,
                net_bytes: step_bytes,
                net_rtts: step_rtts,
            });
            (
                out_rows,
                DistributedCostVector::combine(total_cpu, total_bytes, total_rtts, profile),
            )
        }

        LogicalPlanNode::Join {
            left,
            right,
            join_keys,
        } => {
            let (l_rows, l_cost) = price_distributed_tree(
                left, catalog, placement, profile, var_labels, strategy, ops,
            );
            let (r_rows, r_cost) = price_distributed_tree(
                right, catalog, placement, profile, var_labels, strategy, ops,
            );
            let smaller = l_rows.min(r_rows);
            let larger = l_rows.max(r_rows);
            let jv = join_keys.first().cloned().unwrap_or_default();
            let p_cut = placement.remote_scan_fraction(var_labels.get(&jv));
            let out_rows = (smaller * 0.25).max(1.0);

            let (op_name, step_bytes, step_rtts) = if p_cut <= 0.0 {
                ("LocalHashJoin", 0, 0)
            } else if matches!(strategy, DistributedStrategy::SemiJoinSketchPushdown) {
                let (kind, sketch_bytes, fpr) = SemiJoinSketchKind::choose_for_cardinality(smaller);
                let surviving = out_rows + larger * fpr;
                let fetched_bytes = (surviving * row_bytes).ceil() as u64;
                (
                    match kind {
                        SemiJoinSketchKind::RoaringBitmap => "DistributedSemiJoin(RoaringBitmap)",
                        SemiJoinSketchKind::BloomFilter1Pct => "DistributedSemiJoin(BloomFilter)",
                    },
                    sketch_bytes + fetched_bytes,
                    2,
                )
            } else {
                let shipped = ((smaller + larger * p_cut) * row_bytes).ceil() as u64;
                let rtts = batched_rtts(larger * p_cut, profile.rpc_batch_capacity, 1);
                ("ShipBindingsJoin", shipped, rtts)
            };

            let step_cpu = l_rows + r_rows;
            let total_cpu = l_cost.cpu_cost + r_cost.cpu_cost + step_cpu;
            let total_bytes = l_cost.net_bytes + r_cost.net_bytes + step_bytes;
            let total_rtts = l_cost.net_rtts + r_cost.net_rtts + step_rtts;
            ops.push(DistributedOperatorAnnotation {
                operator: op_name.to_string(),
                details: format!("on {:?}", join_keys),
                estimated_rows: out_rows,
                p_cut,
                cpu_cost: step_cpu,
                net_bytes: step_bytes,
                net_rtts: step_rtts,
            });
            (
                out_rows,
                DistributedCostVector::combine(total_cpu, total_bytes, total_rtts, profile),
            )
        }

        LogicalPlanNode::TrieJoin { input, constraints, .. } => {
            let (in_rows, in_cost) = price_distributed_tree(
                input, catalog, placement, profile, var_labels, strategy, ops,
            );
            let k = constraints.len() as f64;
            let out_rows = (in_rows * 0.1_f64.powf(k.max(1.0))).max(1.0);
            let step_cpu = in_rows * k;
            let total_cpu = in_cost.cpu_cost + step_cpu;
            ops.push(DistributedOperatorAnnotation {
                operator: "DistributedTrieJoin".to_string(),
                details: format!("{k} constraints"),
                estimated_rows: out_rows,
                p_cut: 0.0,
                cpu_cost: step_cpu,
                net_bytes: 0,
                net_rtts: 0,
            });
            (
                out_rows,
                DistributedCostVector::combine(
                    total_cpu,
                    in_cost.net_bytes,
                    in_cost.net_rtts,
                    profile,
                ),
            )
        }

        LogicalPlanNode::CartesianProduct { left, right } => {
            let (l_rows, l_cost) = price_distributed_tree(
                left, catalog, placement, profile, var_labels, strategy, ops,
            );
            let (r_rows, r_cost) = price_distributed_tree(
                right, catalog, placement, profile, var_labels, strategy, ops,
            );
            let out_rows = l_rows * r_rows;
            let shipped = (l_rows.min(r_rows) * row_bytes).ceil() as u64;
            let total_cpu = l_cost.cpu_cost + r_cost.cpu_cost + out_rows;
            let total_bytes = l_cost.net_bytes + r_cost.net_bytes + shipped;
            let total_rtts = l_cost.net_rtts + r_cost.net_rtts + u64::from(shipped > 0);
            ops.push(DistributedOperatorAnnotation {
                operator: "ShipBindingsCartesian".to_string(),
                details: "broadcast smaller side".to_string(),
                estimated_rows: out_rows,
                p_cut: 1.0,
                cpu_cost: out_rows,
                net_bytes: shipped,
                net_rtts: u64::from(shipped > 0),
            });
            (
                out_rows,
                DistributedCostVector::combine(total_cpu, total_bytes, total_rtts, profile),
            )
        }

        LogicalPlanNode::AdjacencyCountAggregate { input, .. } => {
            price_distributed_tree(input, catalog, placement, profile, var_labels, strategy, ops)
        }
    }
}

fn estimate_filter_selectivity(
    predicate: &crate::query::ast::Expression,
    catalog: &GraphCatalog,
    var_labels: &HashMap<String, Label>,
) -> f64 {
    use crate::query::ast::{BinaryOp, Expression};
    match predicate {
        Expression::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            (estimate_filter_selectivity(left, catalog, var_labels)
                * estimate_filter_selectivity(right, catalog, var_labels))
            .max(1e-4)
        }
        Expression::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } => {
            let var_opt = match (left.as_ref(), right.as_ref()) {
                (Expression::Property { variable, .. }, Expression::Literal(_)) => Some(variable),
                (Expression::Literal(_), Expression::Property { variable, .. }) => Some(variable),
                _ => None,
            };
            if let Some(lbl) = var_opt.and_then(|v| var_labels.get(v)) {
                let n = catalog.estimate_label_scan(lbl).max(1.0);
                // Selective equality filter (~1..5 matching entities when unindexed, or 2% cap)
                return (2.0 / n).clamp(1e-4, 0.05);
            }
            0.05
        }
        Expression::Binary {
            op: BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge,
            ..
        } => 0.15,
        _ => 0.5,
    }
}

/// Enumerate candidate distributed plans across start anchors AND distributed communication
/// strategies (`StandardFrontierRpc`, `SemiJoinSketchPushdown`, `ShipBindingsCoLocatedSubplan`),
/// sorted by ascending `total_cost`.
pub fn enumerate_distributed_plans(
    match_clause: &MatchClause,
    where_clause: Option<&WhereClause>,
    catalog: &GraphCatalog,
    index: &IndexManager,
    placement: &PartitionCutCatalog,
    profile: &NetworkCostProfile,
    max_candidates: usize,
) -> Vec<DistributedCandidatePlan> {
    let pg = PatternGraph::from_match_clause(match_clause);
    let base_candidates = enumerate_plans(
        &pg,
        where_clause,
        catalog,
        index,
        &EnumerationConfig {
            max_candidate_plans: max_candidates.max(16),
        },
    );

    // Seed `var -> Label` map from the full `PatternGraph` so target labels of every Expand are known!
    let mut pattern_labels: HashMap<String, Label> = HashMap::new();
    for (var, pnode) in &pg.nodes {
        if let Some(lbl) = pnode.labels.first() {
            pattern_labels.insert(var.clone(), lbl.clone());
        }
    }

    let strategies: &[DistributedStrategy] = if profile.is_zero() {
        &[DistributedStrategy::StandardFrontierRpc]
    } else {
        &[
            DistributedStrategy::StandardFrontierRpc,
            DistributedStrategy::SemiJoinSketchPushdown,
            DistributedStrategy::ShipBindingsCoLocatedSubplan,
        ]
    };

    let mut out = Vec::with_capacity(base_candidates.len() * strategies.len());
    for (logical, _) in base_candidates {
        if profile.is_zero() {
            let cpu = estimate_plan_cost(&logical, catalog);
            out.push(DistributedCandidatePlan {
                logical_plan: logical,
                strategy: DistributedStrategy::StandardFrontierRpc,
                cost: DistributedCostVector {
                    cpu_cost: cpu,
                    net_bytes: 0,
                    net_rtts: 0,
                    total_cost: cpu,
                },
                operators: Vec::new(),
            });
            continue;
        }
        let mut labels = pattern_labels.clone();
        collect_plan_labels(&logical, &mut labels);
        for &strat in strategies {
            let mut ops = Vec::new();
            let (_, cost) = price_distributed_tree(
                &logical, catalog, placement, profile, &labels, strat, &mut ops,
            );
            out.push(DistributedCandidatePlan {
                logical_plan: logical.clone(),
                strategy: strat,
                cost,
                operators: ops,
            });
        }
    }

    out.sort_by(|a, b| {
        a.cost
            .total_cost
            .partial_cmp(&b.cost.total_cost)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    out.truncate(max_candidates.max(1));
    out
}

// ---------------------------------------------------------------------------
// Scoped Active Network Cost Context for `CYPHER planner=cost EXPLAIN` (#2591)
// ---------------------------------------------------------------------------

thread_local! {
    static HAS_ACTIVE_NET_CTX: Cell<bool> = const { Cell::new(false) };
    static ACTIVE_NET_CTX: RefCell<Option<(NetworkCostProfile, PartitionCutCatalog)>> = const { RefCell::new(None) };
    /// Formatted distributed operator telemetry consumed by `explain_plan_with_stats`.
    pub static DISTRIBUTED_EXPLAIN_SECTION: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// Fast zero-allocation thread-local check (`false` on default single-node execution).
#[inline]
pub fn has_active_network_profile() -> bool {
    HAS_ACTIVE_NET_CTX.with(Cell::get)
}

/// Run `f` (e.g. `engine.execute("CYPHER planner=cost EXPLAIN ...", &store)`) under an
/// explicit [`NetworkCostProfile`] and [`PartitionCutCatalog`], restoring previous state on exit.
pub fn with_network_cost_context<R>(
    profile: NetworkCostProfile,
    placement: PartitionCutCatalog,
    f: impl FnOnce() -> R,
) -> R {
    struct ResetGuard {
        prev_flag: bool,
        prev_ctx: Option<(NetworkCostProfile, PartitionCutCatalog)>,
    }
    impl Drop for ResetGuard {
        fn drop(&mut self) {
            HAS_ACTIVE_NET_CTX.with(|c| c.set(self.prev_flag));
            ACTIVE_NET_CTX.with(|ctx| *ctx.borrow_mut() = self.prev_ctx.take());
        }
    }

    let prev_flag = HAS_ACTIVE_NET_CTX.with(|c| {
        let old = c.get();
        c.set(!profile.is_zero());
        old
    });
    let prev_ctx = ACTIVE_NET_CTX.with(|ctx| {
        ctx.borrow_mut().replace((profile, placement))
    });
    let _guard = ResetGuard {
        prev_flag,
        prev_ctx,
    };
    f()
}

/// Populate `PLAN_DIAGNOSTICS`, `FORCEABLE_PLANS`, and `DISTRIBUTED_EXPLAIN_SECTION`
/// when an active non-zero [`NetworkCostProfile`] is configured on this thread.
pub fn maybe_attach_network_plan_diagnostics(
    query: &Query,
    store: &GraphStore,
    forced_plan: Option<usize>,
) -> ExecutionResult<Option<(super::planner::PlanDiagnostics, usize)>> {
    if !has_active_network_profile() {
        return Ok(None);
    }
    let Some(mc) = query
        .match_clauses
        .first()
        .or_else(|| {
            query.clauses.iter().find_map(|c| match c {
                crate::query::ast::Clause::Match(m) => Some(m),
                _ => None,
            })
        })
    else {
        return Ok(None);
    };

    let ctx = ACTIVE_NET_CTX.with(|c| c.borrow().clone());
    let Some((profile, placement)) = ctx else {
        return Ok(None);
    };
    if profile.is_zero() {
        return Ok(None);
    }

    let catalog = store.catalog();
    let candidates = enumerate_distributed_plans(
        mc,
        query.where_clause.as_ref(),
        catalog,
        &store.property_index,
        &placement,
        &profile,
        32,
    );
    if candidates.is_empty() {
        return Ok(None);
    }

    let pick = match forced_plan {
        Some(0) => {
            return Err(ExecutionError::PlanningError(
                "CYPHER plan=N is 1-based (plan=1 ..)".to_string(),
            ))
        }
        Some(n) if n > candidates.len() => {
            return Err(ExecutionError::PlanningError(format!(
                "cannot honour CYPHER plan={n}: distributed cost planner enumerated {} plans",
                candidates.len()
            )))
        }
        Some(n) => n - 1,
        None => 0,
    };

    let chosen = &candidates[pick];
    let mut section = format!(
        "\n--- Distributed Network Cost (rtt={:.0}ns, byte_ns={:.2}) ---\n",
        profile.rtt_ns, profile.byte_transfer_ns
    );
    section.push_str(&chosen.format_explain());
    DISTRIBUTED_EXPLAIN_SECTION.with(|s| *s.borrow_mut() = Some(section));

    let summaries: Vec<(String, f64)> = candidates
        .iter()
        .map(|c| (c.format_explain(), c.cost.total_cost))
        .collect();
    let count = candidates.len();
    let diag = super::planner::PlanDiagnostics {
        candidates_evaluated: count,
        chosen_plan_cost: chosen.cost.total_cost,
        candidate_costs: summaries,
        chosen: pick,
    };
    Ok(Some((diag, count)))
}

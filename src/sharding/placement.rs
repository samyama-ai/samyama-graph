//! Partition- and Cut-Aware Placement Catalog for Sharded & Federated Graphs (PERF-13, #2591).
//!
//! Records per-label shard placement / replication topology and per-triple
//! `(L_src, T, L_tgt)` cross-shard cut probability
//! $p_{\text{cut}}(L_{\text{src}}, T, L_{\text{tgt}}) \in [0.0, 1.0]$:
//! - `0.0` for co-located shards or expansions targeting `Replicated` reference labels,
//! - `(K - 1) / K` default for uniform `K`-way hash vertex-cut / edge-cut sharding,
//! - `1.0` for cross-instance federated knowledge graphs (#320),
//! - or exact empirical cut ratios observed from a partitioned [`GraphStore`].

use std::collections::HashMap;

use crate::graph::{EdgeType, GraphStore, Label, NodeId};

/// Placement & replication topology of a node label across shards or federated instances.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShardPlacement {
    /// All vertices of this label reside on a single fixed shard (`shard_id`).
    CoLocated { shard_id: u32 },
    /// Vertices of this label are hash-partitioned across `shard_count` shards.
    HashPartitioned { shard_count: u32 },
    /// Reference / dimension vertices replicated onto every shard (`p_cut = 0.0` as target).
    Replicated,
    /// Vertices hosted on an independent remote federated instance (`#320`).
    FederatedRemote { endpoint_id: String },
}

/// Partition- and cut-aware catalog metadata consumed by the network-aware cost model.
#[derive(Debug, Clone)]
pub struct PartitionCutCatalog {
    /// Shard ID of the coordinator / local execution node.
    pub local_shard_id: u32,
    /// Default cluster shard count (`1` = single-node unsharded).
    pub default_shard_count: u32,
    /// Explicit placement policy per node label.
    pub label_placements: HashMap<Label, ShardPlacement>,
    /// Explicit or empirically measured cross-shard cut probability
    /// $p_{\text{cut}}(L_{\text{src}}, T, L_{\text{tgt}}) \in [0.0, 1.0]$.
    pub triple_cut_probs: HashMap<(Label, EdgeType, Label), f64>,
    /// Optional fallback cut probability per edge type when endpoint labels are untyped.
    pub edge_type_cut_probs: HashMap<EdgeType, f64>,
}

impl Default for PartitionCutCatalog {
    fn default() -> Self {
        Self::single_node()
    }
}

impl PartitionCutCatalog {
    /// Single-node shared-memory catalog (`default_shard_count = 1`, all `p_cut = 0.0`).
    pub fn single_node() -> Self {
        Self {
            local_shard_id: 0,
            default_shard_count: 1,
            label_placements: HashMap::new(),
            triple_cut_probs: HashMap::new(),
            edge_type_cut_probs: HashMap::new(),
        }
    }

    /// Create a sharded cluster catalog with `shard_count` shards and `local_shard_id`.
    pub fn with_shards(local_shard_id: u32, shard_count: u32) -> Self {
        Self {
            local_shard_id,
            default_shard_count: shard_count.max(1),
            label_placements: HashMap::new(),
            triple_cut_probs: HashMap::new(),
            edge_type_cut_probs: HashMap::new(),
        }
    }

    /// Set placement for `label`.
    pub fn set_label_placement(&mut self, label: impl Into<Label>, placement: ShardPlacement) {
        self.label_placements.insert(label.into(), placement);
    }

    /// Record explicit cross-shard cut probability $p_{\text{cut}}(L_{\text{src}}, T, L_{\text{tgt}}) \in [0.0, 1.0]$.
    pub fn set_triple_cut_probability(
        &mut self,
        src_label: impl Into<Label>,
        edge_type: impl Into<EdgeType>,
        tgt_label: impl Into<Label>,
        p_cut: f64,
    ) {
        let clamped = p_cut.clamp(0.0, 1.0);
        let s = src_label.into();
        let e = edge_type.into();
        let t = tgt_label.into();
        self.triple_cut_probs.insert((s, e.clone(), t), clamped);
        self.edge_type_cut_probs.entry(e).or_insert(clamped);
    }

    /// Placement of `label`, falling back to `CoLocated(0)` when single-node or
    /// `HashPartitioned(default_shard_count)` when sharded.
    pub fn placement_for(&self, label: Option<&Label>) -> ShardPlacement {
        if let Some(l) = label {
            if let Some(p) = self.label_placements.get(l) {
                return p.clone();
            }
        }
        if self.default_shard_count <= 1 {
            ShardPlacement::CoLocated {
                shard_id: self.local_shard_id,
            }
        } else {
            ShardPlacement::HashPartitioned {
                shard_count: self.default_shard_count,
            }
        }
    }

    /// Fraction of `label`'s vertices that must be fetched from remote shards/endpoints
    /// when starting a scan from the coordinator (`local_shard_id`).
    pub fn remote_scan_fraction(&self, label: Option<&Label>) -> f64 {
        match self.placement_for(label) {
            ShardPlacement::Replicated => 0.0,
            ShardPlacement::CoLocated { shard_id } => {
                if shard_id == self.local_shard_id {
                    0.0
                } else {
                    1.0
                }
            }
            ShardPlacement::FederatedRemote { .. } => 1.0,
            ShardPlacement::HashPartitioned { shard_count } => {
                let k = shard_count.max(1);
                if k <= 1 {
                    0.0
                } else {
                    ((k - 1) as f64) / (k as f64)
                }
            }
        }
    }

    /// Number of remote shards/endpoints touched by a scan or broadcast on `label`.
    pub fn remote_fanout_shards(&self, label: Option<&Label>) -> u64 {
        match self.placement_for(label) {
            ShardPlacement::Replicated => 0,
            ShardPlacement::CoLocated { shard_id } => u64::from(shard_id != self.local_shard_id),
            ShardPlacement::FederatedRemote { .. } => 1,
            ShardPlacement::HashPartitioned { shard_count } => u64::from(shard_count.saturating_sub(1)),
        }
    }

    /// Cross-shard cut probability $p_{\text{cut}}(L_{\text{src}}, T, L_{\text{tgt}}) \in [0.0, 1.0]$
    /// for traversing an edge of `edge_type` from `src_label` to `tgt_label`.
    pub fn cut_probability(
        &self,
        src_label: Option<&Label>,
        edge_type: Option<&EdgeType>,
        tgt_label: Option<&Label>,
    ) -> f64 {
        let tgt_place = self.placement_for(tgt_label);
        // Expanding into a fully replicated dimension label is always a 100% local read!
        if matches!(tgt_place, ShardPlacement::Replicated) {
            return 0.0;
        }

        if let (Some(s), Some(e), Some(t)) = (src_label, edge_type, tgt_label) {
            if let Some(&p) = self.triple_cut_probs.get(&(s.clone(), e.clone(), t.clone())) {
                return p;
            }
            // Symmetric lookup if reverse direction `(t, e, s)` was recorded
            if let Some(&p) = self.triple_cut_probs.get(&(t.clone(), e.clone(), s.clone())) {
                return p;
            }
        }

        let src_place = self.placement_for(src_label);
        match (&src_place, &tgt_place) {
            (ShardPlacement::CoLocated { shard_id: a }, ShardPlacement::CoLocated { shard_id: b }) => {
                if a == b {
                    0.0
                } else {
                    1.0
                }
            }
            (
                ShardPlacement::FederatedRemote { endpoint_id: a },
                ShardPlacement::FederatedRemote { endpoint_id: b },
            ) => {
                if a == b {
                    0.0
                } else {
                    1.0
                }
            }
            (ShardPlacement::FederatedRemote { .. }, _)
            | (_, ShardPlacement::FederatedRemote { .. }) => 1.0,
            (ShardPlacement::HashPartitioned { shard_count: k }, _)
            | (_, ShardPlacement::HashPartitioned { shard_count: k }) => {
                if let Some(e) = edge_type {
                    if let Some(&p) = self.edge_type_cut_probs.get(e) {
                        return p;
                    }
                }
                let shards = (*k).max(1);
                if shards <= 1 {
                    0.0
                } else {
                    ((shards - 1) as f64) / (shards as f64)
                }
            }
            _ => 0.0,
        }
    }

    /// Empirically measure all `(L_src, T, L_tgt)` cut probabilities from `store`
    /// given a vertex-to-shard partition assignment `shard_of`.
    pub fn observe_from_store(
        store: &GraphStore,
        local_shard_id: u32,
        shard_count: u32,
        shard_of: impl Fn(NodeId) -> u32,
    ) -> Self {
        let mut cat = Self::with_shards(local_shard_id, shard_count);
        let mut label_shards: HashMap<Label, Option<u32>> = HashMap::new();
        let mut triple_totals: HashMap<(Label, EdgeType, Label), (usize, usize)> = HashMap::new();
        let mut edge_totals: HashMap<EdgeType, (usize, usize)> = HashMap::new();

        for node in store.all_nodes() {
            let s_id = shard_of(node.id);
            for sl in node.labels.iter() {
                label_shards
                    .entry(sl.clone())
                    .and_modify(|prev| {
                        if *prev != Some(s_id) {
                            *prev = None;
                        }
                    })
                    .or_insert(Some(s_id));
            }
            for edge in store.get_outgoing_edges(node.id) {
                let t_id = shard_of(edge.target);
                let is_cut = usize::from(s_id != t_id);
                let e_entry = edge_totals.entry(edge.edge_type.clone()).or_insert((0, 0));
                e_entry.0 += is_cut;
                e_entry.1 += 1;

                if let Some(tgt_node) = store.get_node(edge.target) {
                    for sl in node.labels.iter() {
                        for tl in tgt_node.labels.iter() {
                            let entry = triple_totals
                                .entry((sl.clone(), edge.edge_type.clone(), tl.clone()))
                                .or_insert((0, 0));
                            entry.0 += is_cut;
                            entry.1 += 1;
                        }
                    }
                }
            }
        }

        for (lbl, unique_shard) in label_shards {
            match unique_shard {
                Some(sid) => {
                    cat.label_placements
                        .insert(lbl, ShardPlacement::CoLocated { shard_id: sid });
                }
                None => {
                    cat.label_placements.insert(
                        lbl,
                        ShardPlacement::HashPartitioned {
                            shard_count: shard_count.max(1),
                        },
                    );
                }
            }
        }

        for ((sl, et, tl), (cuts, total)) in triple_totals {
            if total > 0 {
                cat.triple_cut_probs
                    .insert((sl, et, tl), (cuts as f64) / (total as f64));
            }
        }
        for (et, (cuts, total)) in edge_totals {
            if total > 0 {
                cat.edge_type_cut_probs
                    .insert(et, (cuts as f64) / (total as f64));
            }
        }

        cat
    }
}

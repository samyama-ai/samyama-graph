//! Cross-Paradigm Operator Algebra and Calibrated Cost Comparability (NDS-07 / NDS-12, #2586).
//!
//! Samyama executes four data paradigms inside one Rust process:
//! 1. **Property-Graph traversal & WCOJ** (`ExpandOperator`, `TrieJoin`)
//! 2. **Vector k-NN / filtered ANN** (`VectorSearchOperator`, HNSW / IVF)
//! 3. **Spatial R-tree & geodesic distance predicates** (`PointIndex`, `point.distance`, `point.withinBBox`)
//! 4. **Full-Text BM25 inverted search & columnar predicates** (`FullTextIndex`, `AggregateOperator`)
//!
//! Without a unified cross-paradigm algebra and normalized CPU-nanosecond cost calibration,
//! physical operators emit work estimates in incomparable units (HNSW distance evaluations
//! vs. R-tree bounding-box descents vs. BM25 posting decodes vs. CSR adjacency hops), and
//! the planner cannot price **paradigm-conversion boundaries**:
//! - [`CrossParadigmOp::BitsetMaskSeed`]: materialize a dense `NodeId` bitmask from one or
//!   more non-vector paradigms (Spatial $\cap$ Full-Text $\cap$ Graph reachability) to drive
//!   HNSW single-pass `in-filter` beam traversal above the navigable small-world percolation
//!   cliff $s_c \approx 0.83 / M$.
//! - [`CrossParadigmOp::CandidateSetProbe`]: enumerate a small surviving candidate set from
//!   a selective Spatial, Full-Text, or Graph anchor and probe exact vector distance or
//!   secondary predicates directly when combined selectivity drops below $s_c$.

use std::collections::{HashMap, HashSet};
use crate::clock::Instant;

use crate::graph::{EdgeType, GraphStore, Label, NodeId, PropertyValue};
use crate::index::point::{geographic_box, haversine_m, point_coords, Rect};
use crate::query::ast::{BinaryOp, CallClause, Clause, Direction, Expression, MatchClause, Query};
use crate::query::executor::logical_plan::LogicalPlanNode;
use crate::query::executor::operator::eval_expression;
use crate::query::executor::point_ops::spatial_region;
use crate::query::executor::{ExecutionError, ExecutionResult, Record, Value};
use crate::vector::strategy::FilterStrategy;

/// Data paradigm tag for cross-paradigm operator algebra nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DataParadigm {
    Graph,
    Vector,
    Spatial,
    FullText,
    Conversion,
}

/// Traversal direction for a cross-paradigm CSR step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpandDir {
    Outgoing,
    Incoming,
    Both,
}

/// Filtered HNSW execution regime governed by the small-world percolation cliff $s_c \approx 0.83 / M$.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorFilterMode {
    /// Unfiltered or post-widened HNSW search (`s` high, geometric doubling rounds).
    PostWiden,
    /// Single-walk HNSW beam traversal testing an O(1) bitset inside layer-0 expansion ($s \ge s_c$).
    InFilter,
    /// Exact SIMD distance scoring over an enumerated candidate set ($s < s_c$).
    PreExact,
}

impl VectorFilterMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PostWiden => "post-widen",
            Self::InFilter => "in-filter",
            Self::PreExact => "pre-exact",
        }
    }
}

/// Secondary paradigm probe applied per candidate in [`CrossParadigmOp::CandidateSetProbe`].
#[derive(Debug, Clone)]
pub enum ProbeKind {
    /// Score exact vector distance on each surviving candidate and keep top-`k`.
    ExactVectorTopK {
        label: String,
        property: String,
        dimensions: usize,
        k: usize,
    },
    /// Verify exact geodesic/planar spatial distance `< radius_m` (or bounding box) on each candidate.
    SpatialPredicate {
        label: String,
        property: String,
        selectivity: f64,
        geographic: bool,
    },
    /// Verify full-text BM25 / token match on each candidate (`O(1)` bitset or term lookup).
    FullTextLookup {
        index_name: String,
        term_count: usize,
        selectivity: f64,
    },
    /// Verify CSR graph reachability to a target satisfying an endpoint predicate.
    GraphReachability {
        edge_type: Option<String>,
        avg_fanout: f64,
        target_selectivity: f64,
    },
}

/// Paradigm-tagged logical operator tree spanning Graph, Vector, Spatial, Full-Text,
/// and explicit paradigm-conversion boundaries (`BitsetMaskSeed`, `CandidateSetProbe`).
#[derive(Debug, Clone)]
pub enum CrossParadigmOp {
    /// Property-graph pattern or anchor scan wrapping [`LogicalPlanNode`].
    GraphPattern {
        plan: Box<LogicalPlanNode>,
        label: Option<String>,
        estimated_rows: f64,
        selectivity: f64,
    },
    /// CSR adjacency expansion across `(L_src, T, L_tgt)`.
    GraphExpand {
        input: Box<CrossParadigmOp>,
        edge_type: Option<String>,
        direction: ExpandDir,
        target_label: Option<String>,
        avg_fanout: f64,
        target_selectivity: f64,
        dedup_targets: bool,
    },
    /// Vector k-NN search over an HNSW / IVF index.
    VectorKnn {
        index_name: Option<String>,
        label: String,
        property: String,
        k: usize,
        ef_search: usize,
        dimensions: usize,
        hnsw_m: usize,
        index_size: usize,
        post_filter_selectivity: f64,
    },
    /// Spatial R-tree bounding-box / geodesic radius scan.
    SpatialRange {
        label: String,
        property: String,
        region: Rect,
        radius_m: Option<f64>,
        geographic: bool,
        box_selectivity: f64,
        index_size: usize,
    },
    /// Full-text BM25 inverted-index search.
    FullTextMatch {
        index_name: String,
        label: String,
        property: String,
        query_text: String,
        limit: usize,
        term_count: usize,
        postings_touched: usize,
        posting_selectivity: f64,
        doc_count: usize,
    },
    /// Explicit conversion boundary: materialize a `NodeId` bitmask from `mask_source`
    /// and inject it into `target_vector` HNSW search (`in-filter` above $s_c$, `pre-exact` below $s_c$).
    BitsetMaskSeed {
        mask_source: Box<CrossParadigmOp>,
        target_vector: Box<CrossParadigmOp>,
        mask_selectivity: f64,
        mode: VectorFilterMode,
    },
    /// Explicit seed-passing boundary: probe `probe` for each candidate emitted by `seed`.
    CandidateSetProbe {
        seed: Box<CrossParadigmOp>,
        probe: ProbeKind,
    },
    /// Hash / bitset intersection join across two paradigm subplans on a shared node variable.
    ParadigmJoin {
        left: Box<CrossParadigmOp>,
        right: Box<CrossParadigmOp>,
        join_var: String,
        domain_size: f64,
    },
}

impl CrossParadigmOp {
    /// Distinct data paradigms present in this logical plan tree.
    pub fn paradigms_used(&self) -> HashSet<DataParadigm> {
        let mut set = HashSet::new();
        self.collect_paradigms(&mut set);
        set
    }

    fn collect_paradigms(&self, out: &mut HashSet<DataParadigm>) {
        match self {
            Self::GraphPattern { .. } => {
                out.insert(DataParadigm::Graph);
            }
            Self::GraphExpand { input, .. } => {
                out.insert(DataParadigm::Graph);
                input.collect_paradigms(out);
            }
            Self::VectorKnn { .. } => {
                out.insert(DataParadigm::Vector);
            }
            Self::SpatialRange { .. } => {
                out.insert(DataParadigm::Spatial);
            }
            Self::FullTextMatch { .. } => {
                out.insert(DataParadigm::FullText);
            }
            Self::BitsetMaskSeed {
                mask_source,
                target_vector,
                ..
            } => {
                out.insert(DataParadigm::Conversion);
                mask_source.collect_paradigms(out);
                target_vector.collect_paradigms(out);
            }
            Self::CandidateSetProbe { seed, probe } => {
                out.insert(DataParadigm::Conversion);
                seed.collect_paradigms(out);
                match probe {
                    ProbeKind::ExactVectorTopK { .. } => {
                        out.insert(DataParadigm::Vector);
                    }
                    ProbeKind::SpatialPredicate { .. } => {
                        out.insert(DataParadigm::Spatial);
                    }
                    ProbeKind::FullTextLookup { .. } => {
                        out.insert(DataParadigm::FullText);
                    }
                    ProbeKind::GraphReachability { .. } => {
                        out.insert(DataParadigm::Graph);
                    }
                }
            }
            Self::ParadigmJoin { left, right, .. } => {
                left.collect_paradigms(out);
                right.collect_paradigms(out);
            }
        }
    }

    /// Human-readable multi-line rendering for `CYPHER planner=cost EXPLAIN`.
    pub fn display_plan(&self, indent: usize) -> String {
        let pad = "  ".repeat(indent);
        match self {
            Self::GraphPattern {
                label,
                estimated_rows,
                selectivity,
                ..
            } => format!(
                "{pad}[Graph] GraphPattern(:{}, rows={:.1}, sel={:.4})",
                label.as_deref().unwrap_or("*"),
                estimated_rows,
                selectivity
            ),
            Self::GraphExpand {
                input,
                edge_type,
                direction,
                target_label,
                avg_fanout,
                ..
            } => format!(
                "{pad}[Graph] GraphExpand({:?} :{} -> :{}, fanout={:.2})\n{}",
                direction,
                edge_type.as_deref().unwrap_or("*"),
                target_label.as_deref().unwrap_or("*"),
                avg_fanout,
                input.display_plan(indent + 1)
            ),
            Self::VectorKnn {
                label,
                property,
                k,
                ef_search,
                dimensions,
                hnsw_m,
                post_filter_selectivity,
                ..
            } => format!(
                "{pad}[Vector] VectorKnn(:{label}({property}), k={k}, ef={ef_search}, dim={dimensions}, M={hnsw_m}, s={post_filter_selectivity:.4})"
            ),
            Self::SpatialRange {
                label,
                property,
                radius_m,
                box_selectivity,
                index_size,
                ..
            } => match radius_m {
                Some(r) => format!(
                    "{pad}[Spatial] SpatialRange(:{label}({property}), r={r:.0}m, box_sel={box_selectivity:.4}, N={index_size})"
                ),
                None => format!(
                    "{pad}[Spatial] SpatialRange(:{label}({property}), bbox, box_sel={box_selectivity:.4}, N={index_size})"
                ),
            },
            Self::FullTextMatch {
                index_name,
                query_text,
                limit,
                postings_touched,
                posting_selectivity,
                ..
            } => format!(
                "{pad}[FullText] FullTextMatch({index_name} ~ {query_text:?}, limit={limit}, postings={postings_touched}, sel={posting_selectivity:.4})"
            ),
            Self::BitsetMaskSeed {
                mask_source,
                target_vector,
                mask_selectivity,
                mode,
            } => format!(
                "{pad}[Conversion] BitsetMaskSeed(mode={}, mask_sel={mask_selectivity:.4})\n{}\n{}",
                mode.as_str(),
                mask_source.display_plan(indent + 1),
                target_vector.display_plan(indent + 1)
            ),
            Self::CandidateSetProbe { seed, probe } => {
                let probe_desc = match probe {
                    ProbeKind::ExactVectorTopK {
                        label,
                        property,
                        dimensions,
                        k,
                    } => format!("ExactVectorTopK(:{label}({property}), dim={dimensions}, k={k})"),
                    ProbeKind::SpatialPredicate {
                        label,
                        property,
                        selectivity,
                        ..
                    } => format!("SpatialPredicate(:{label}({property}), sel={selectivity:.4})"),
                    ProbeKind::FullTextLookup {
                        index_name,
                        selectivity,
                        ..
                    } => format!("FullTextLookup({index_name}, sel={selectivity:.4})"),
                    ProbeKind::GraphReachability {
                        edge_type,
                        avg_fanout,
                        target_selectivity,
                    } => format!(
                        "GraphReachability(:{}, fanout={avg_fanout:.2}, sel={target_selectivity:.4})",
                        edge_type.as_deref().unwrap_or("*")
                    ),
                };
                format!(
                    "{pad}[Conversion] CandidateSetProbe({probe_desc})\n{}",
                    seed.display_plan(indent + 1)
                )
            }
            Self::ParadigmJoin {
                left,
                right,
                join_var,
                ..
            } => format!(
                "{pad}[Conversion] ParadigmJoin(on `{join_var}`)\n{}\n{}",
                left.display_plan(indent + 1),
                right.display_plan(indent + 1)
            ),
        }
    }
}

/// Calibrated operator cost constants in unified normalized CPU-nanoseconds (`ns`).
///
/// Every paradigm's physical operator cost is expressed in the same normalized `ns` scale
/// so the cost-based optimizer can compare HNSW distance loops, R-tree range probes,
/// BM25 inverted-index scans, CSR adjacency walks, and bitset conversion boundaries directly.
#[derive(Debug, Clone, Copy)]
pub struct ParadigmCostCalibration {
    /// One CSR adjacency step + neighbor `NodeId` touch (`ns`).
    pub c_csr_step_ns: f64,
    /// Fixed function/prefetch overhead of one vector distance evaluation (`ns`).
    pub c_hnsw_dist_base_ns: f64,
    /// Per-float SIMD FMA cost of one vector distance evaluation (`ns / dim`).
    pub c_hnsw_dist_per_dim_ns: f64,
    /// One R-tree bounding-box entry intersection test (`ns`).
    pub c_spatial_cell_ns: f64,
    /// Exact great-circle haversine trigonometric refinement (`ns`).
    pub c_haversine_refine_ns: f64,
    /// One inverted-index posting decode + BM25 TF-IDF score accumulation (`ns`).
    pub c_bm25_posting_ns: f64,
    /// One node/columnar property gather (`ns`).
    pub c_col_gather_ns: f64,
    /// One dense `u64`-word bitset membership test or set (`ns`).
    pub c_bitset_test_ns: f64,
    /// One hash-table build/probe step (`ns`).
    pub c_hash_probe_ns: f64,
}

impl Default for ParadigmCostCalibration {
    fn default() -> Self {
        Self {
            c_csr_step_ns: 14.0,
            c_hnsw_dist_base_ns: 9.0,
            c_hnsw_dist_per_dim_ns: 0.38,
            c_spatial_cell_ns: 24.0,
            c_haversine_refine_ns: 38.0,
            c_bm25_posting_ns: 20.0,
            c_col_gather_ns: 22.0,
            c_bitset_test_ns: 1.8,
            c_hash_probe_ns: 16.0,
        }
    }
}

/// Estimated cardinality and normalized CPU-nanosecond breakdown of a [`CrossParadigmOp`].
#[derive(Debug, Clone, Copy)]
pub struct ParadigmCostBreakdown {
    pub estimated_rows: f64,
    pub graph_ns: f64,
    pub vector_ns: f64,
    pub spatial_ns: f64,
    pub fulltext_ns: f64,
    pub conversion_ns: f64,
    pub total_ns: f64,
}

impl ParadigmCostCalibration {
    /// Calibrate cache-residency scaling against the live [`GraphStore`] footprint.
    ///
    /// As working sets grow past L2 (`~1 MB`) into L3/DRAM, random pointer-chasing
    /// steps (CSR hops, HNSW upper/layer-0 random reads, R-tree nodes) stretch more
    /// steeply than sequential SIMD/bitset scans.
    pub fn for_store(store: &GraphStore) -> Self {
        let mut cal = Self::default();
        let nodes = store.node_count().max(1) as f64;
        // Smooth cache-miss factor: 1.0 up to ~4k nodes, ~1.8x at 1M nodes.
        let cache_scale = (1.0 + (nodes / 4_096.0).ln_1p() * 0.14).clamp(1.0, 2.4);
        cal.c_csr_step_ns *= cache_scale;
        cal.c_hnsw_dist_base_ns *= cache_scale;
        cal.c_spatial_cell_ns *= cache_scale;
        cal.c_col_gather_ns *= cache_scale;
        cal.c_hash_probe_ns *= cache_scale.sqrt();
        cal
    }

    /// Cost in `ns` of one vector distance computation at dimension `dim`.
    #[inline]
    pub fn c_hnsw_dist_ns(&self, dim: usize) -> f64 {
        self.c_hnsw_dist_base_ns + self.c_hnsw_dist_per_dim_ns * (dim as f64)
    }

    /// Navigable small-world percolation cliff $s_c \approx 0.83 / M$.
    ///
    /// Below $s_c$, an in-filter HNSW walk loses giant-component connectivity in
    /// layer 0 and degrades toward exhaustive disconnected expansion.
    #[inline]
    pub fn percolation_cliff(hnsw_m: usize) -> f64 {
        0.83 / (hnsw_m.max(2) as f64)
    }

    /// Choose the optimal filtered vector regime given selectivity `s` and HNSW parameters.
    pub fn choose_vector_filter_mode(
        &self,
        index_size: usize,
        dim: usize,
        k: usize,
        ef_search: usize,
        hnsw_m: usize,
        selectivity: f64,
    ) -> VectorFilterMode {
        let s = selectivity.clamp(0.0, 1.0);
        let cliff = Self::percolation_cliff(hnsw_m);
        if s < cliff {
            return VectorFilterMode::PreExact;
        }
        let exact_ns = (index_size as f64) * self.c_bitset_test_ns
            + (index_size as f64 * s) * self.c_hnsw_dist_ns(dim);
        let in_filter_ns = self.hnsw_in_filter_ns(index_size, dim, k, ef_search, hnsw_m, s);
        let widen_ns = self.hnsw_post_widen_ns(index_size, dim, k, ef_search, hnsw_m, s, self.c_bitset_test_ns);
        if exact_ns <= in_filter_ns.min(widen_ns) {
            VectorFilterMode::PreExact
        } else if in_filter_ns <= widen_ns {
            VectorFilterMode::InFilter
        } else {
            VectorFilterMode::PostWiden
        }
    }

    fn hnsw_upper_layers_ns(&self, index_size: usize, dim: usize, hnsw_m: usize) -> f64 {
        let n = index_size.max(1) as f64;
        let layers = (n.ln() / (hnsw_m.max(2) as f64).ln()).max(1.0);
        layers * (hnsw_m as f64) * self.c_hnsw_dist_ns(dim)
    }

    fn hnsw_post_widen_ns(
        &self,
        index_size: usize,
        dim: usize,
        k: usize,
        ef_search: usize,
        hnsw_m: usize,
        selectivity: f64,
        per_candidate_check_ns: f64,
    ) -> f64 {
        if index_size == 0 {
            return 0.0;
        }
        let nf = index_size as f64;
        let s = selectivity.clamp(1.0 / nf, 1.0);
        let target_fetch = ((k.max(1) as f64) / s).ceil().min(nf);
        let links = (2 * hnsw_m.max(2)) as f64;
        let dist_ns = self.c_hnsw_dist_ns(dim);
        let upper_ns = self.hnsw_upper_layers_ns(index_size, dim, hnsw_m);

        let mut total = 0.0;
        let mut round = ((k.max(1) as f64) * 1.35).ceil().min(target_fetch);
        loop {
            let beam = (ef_search as f64).max(2.0 * round).min(nf);
            let visited = (beam * links * 0.35).min(nf);
            total += upper_ns + visited * dist_ns + round * per_candidate_check_ns;
            if round >= target_fetch {
                break;
            }
            round = (2.0 * round).min(target_fetch);
        }
        total
    }

    fn hnsw_in_filter_ns(
        &self,
        index_size: usize,
        dim: usize,
        k: usize,
        ef_search: usize,
        hnsw_m: usize,
        selectivity: f64,
    ) -> f64 {
        if index_size == 0 {
            return 0.0;
        }
        let nf = index_size as f64;
        let s = selectivity.clamp(1.0 / nf, 1.0);
        let cliff = Self::percolation_cliff(hnsw_m);
        let beam = (ef_search.max(k).max(1) as f64).min(nf);
        let links = (2 * hnsw_m.max(2)) as f64;
        // Above the percolation cliff s_c, navigable small-world greedy routing expands
        // ~beam / sqrt(s) hubs; below s_c, giant-component fragmentation inflates expansion.
        let cliff_penalty = if s < cliff {
            (cliff / s).powf(0.85)
        } else {
            1.0
        };
        let expanded = ((beam / s.sqrt()) * cliff_penalty).min(nf);
        let reached = (expanded * links * 0.35).min(nf);
        self.hnsw_upper_layers_ns(index_size, dim, hnsw_m)
            + reached * (self.c_hnsw_dist_ns(dim) + self.c_bitset_test_ns)
    }

    /// Recursively price a [`CrossParadigmOp`] in normalized CPU-nanoseconds.
    pub fn estimate_cost(&self, op: &CrossParadigmOp) -> ParadigmCostBreakdown {
        match op {
            CrossParadigmOp::GraphPattern {
                estimated_rows,
                selectivity,
                ..
            } => {
                let s = selectivity.clamp(1e-6, 1.0);
                // When selectivity < 1, accounts for index lookup or scan+filter work.
                let touched = if s < 0.25 {
                    // Indexed or selective anchor probe + gather.
                    estimated_rows.max(1.0) * 1.5
                } else {
                    (estimated_rows / s).max(*estimated_rows)
                };
                let graph_ns = touched * self.c_col_gather_ns;
                ParadigmCostBreakdown {
                    estimated_rows: *estimated_rows,
                    graph_ns,
                    vector_ns: 0.0,
                    spatial_ns: 0.0,
                    fulltext_ns: 0.0,
                    conversion_ns: 0.0,
                    total_ns: graph_ns,
                }
            }
            CrossParadigmOp::GraphExpand {
                input,
                avg_fanout,
                target_selectivity,
                dedup_targets,
                ..
            } => {
                let child = self.estimate_cost(input);
                let steps = child.estimated_rows * avg_fanout.max(0.0);
                let step_ns = steps * self.c_csr_step_ns;
                let dedup_ns = if *dedup_targets {
                    steps * self.c_bitset_test_ns
                } else {
                    0.0
                };
                let raw_out = steps * target_selectivity.clamp(0.0, 1.0);
                let out_rows = if *dedup_targets {
                    // Birthday-occupancy damping when many edges converge onto shared targets.
                    raw_out
                } else {
                    raw_out
                };
                let graph_ns = child.graph_ns + step_ns;
                let conversion_ns = child.conversion_ns + dedup_ns;
                let total_ns = graph_ns + child.vector_ns + child.spatial_ns + child.fulltext_ns + conversion_ns;
                ParadigmCostBreakdown {
                    estimated_rows: out_rows,
                    graph_ns,
                    vector_ns: child.vector_ns,
                    spatial_ns: child.spatial_ns,
                    fulltext_ns: child.fulltext_ns,
                    conversion_ns,
                    total_ns,
                }
            }
            CrossParadigmOp::VectorKnn {
                k,
                ef_search,
                dimensions,
                hnsw_m,
                index_size,
                post_filter_selectivity,
                ..
            } => {
                let vector_ns = self.hnsw_post_widen_ns(
                    *index_size,
                    *dimensions,
                    *k,
                    *ef_search,
                    *hnsw_m,
                    *post_filter_selectivity,
                    0.0,
                );
                let max_passing = ((*index_size as f64) * post_filter_selectivity.clamp(0.0, 1.0)).ceil();
                let rows = (*k as f64).min(max_passing);
                ParadigmCostBreakdown {
                    estimated_rows: rows,
                    graph_ns: 0.0,
                    vector_ns,
                    spatial_ns: 0.0,
                    fulltext_ns: 0.0,
                    conversion_ns: 0.0,
                    total_ns: vector_ns,
                }
            }
            CrossParadigmOp::SpatialRange {
                geographic,
                box_selectivity,
                index_size,
                radius_m,
                ..
            } => {
                let n = *index_size as f64;
                let s = box_selectivity.clamp(0.0, 1.0);
                // R-tree fanout 16: internal descent + leaf entries intersecting query box.
                let tree_height = if n <= 1.0 { 1.0 } else { (n.ln() / 16.0_f64.ln()).ceil() };
                let box_candidates = (n * s).max(if s > 0.0 { 1.0 } else { 0.0 });
                let internal_cells = tree_height * 16.0 + box_candidates * 1.25;
                let refine_ns = match (radius_m.is_some(), *geographic) {
                    (true, true) => box_candidates * self.c_haversine_refine_ns,
                    (true, false) => box_candidates * (self.c_spatial_cell_ns * 0.5),
                    (false, _) => 0.0,
                };
                // Circle inscribed in bounding box retains pi/4 (~0.785) of box points.
                let out_rows = if radius_m.is_some() {
                    box_candidates * std::f64::consts::FRAC_PI_4
                } else {
                    box_candidates
                };
                let spatial_ns = internal_cells * self.c_spatial_cell_ns + refine_ns;
                ParadigmCostBreakdown {
                    estimated_rows: out_rows,
                    graph_ns: 0.0,
                    vector_ns: 0.0,
                    spatial_ns,
                    fulltext_ns: 0.0,
                    conversion_ns: 0.0,
                    total_ns: spatial_ns,
                }
            }
            CrossParadigmOp::FullTextMatch {
                limit,
                postings_touched,
                posting_selectivity,
                doc_count,
                ..
            } => {
                let matched = ((*doc_count as f64) * posting_selectivity.clamp(0.0, 1.0)).ceil();
                let sort_ns = if matched > 1.0 {
                    matched * ((*limit).max(1) as f64).ln_1p() * 5.0
                } else {
                    0.0
                };
                let fulltext_ns = (*postings_touched as f64) * self.c_bm25_posting_ns + sort_ns;
                ParadigmCostBreakdown {
                    estimated_rows: matched.min(*limit as f64),
                    graph_ns: 0.0,
                    vector_ns: 0.0,
                    spatial_ns: 0.0,
                    fulltext_ns,
                    conversion_ns: 0.0,
                    total_ns: fulltext_ns,
                }
            }
            CrossParadigmOp::BitsetMaskSeed {
                mask_source,
                target_vector,
                mask_selectivity,
                mode,
            } => {
                let mask_cost = self.estimate_cost(mask_source);
                let mask_build_ns = mask_cost.estimated_rows * self.c_bitset_test_ns;
                let (vec_ns, out_rows) = match target_vector.as_ref() {
                    CrossParadigmOp::VectorKnn {
                        k,
                        ef_search,
                        dimensions,
                        hnsw_m,
                        index_size,
                        ..
                    } => {
                        let s = mask_selectivity.clamp(0.0, 1.0);
                        let candidates = ((*index_size as f64) * s).ceil();
                        let v_ns = match mode {
                            VectorFilterMode::PreExact => {
                                candidates * self.c_hnsw_dist_ns(*dimensions)
                            }
                            VectorFilterMode::InFilter => self.hnsw_in_filter_ns(
                                *index_size,
                                *dimensions,
                                *k,
                                *ef_search,
                                *hnsw_m,
                                s,
                            ),
                            VectorFilterMode::PostWiden => self.hnsw_post_widen_ns(
                                *index_size,
                                *dimensions,
                                *k,
                                *ef_search,
                                *hnsw_m,
                                s,
                                self.c_bitset_test_ns,
                            ),
                        };
                        (v_ns, (*k as f64).min(candidates))
                    }
                    other => {
                        let c = self.estimate_cost(other);
                        (c.vector_ns, c.estimated_rows)
                    }
                };
                let conversion_ns = mask_cost.conversion_ns + mask_build_ns;
                let vector_ns = mask_cost.vector_ns + vec_ns;
                let total_ns = mask_cost.graph_ns
                    + vector_ns
                    + mask_cost.spatial_ns
                    + mask_cost.fulltext_ns
                    + conversion_ns;
                ParadigmCostBreakdown {
                    estimated_rows: out_rows,
                    graph_ns: mask_cost.graph_ns,
                    vector_ns,
                    spatial_ns: mask_cost.spatial_ns,
                    fulltext_ns: mask_cost.fulltext_ns,
                    conversion_ns,
                    total_ns,
                }
            }
            CrossParadigmOp::CandidateSetProbe { seed, probe } => {
                let mut base = self.estimate_cost(seed);
                let cands = base.estimated_rows.max(0.0);
                match probe {
                    ProbeKind::ExactVectorTopK { dimensions, k, .. } => {
                        let dist_ns = cands * self.c_hnsw_dist_ns(*dimensions);
                        let heap_ns = cands * ((*k).max(1) as f64).ln_1p() * 3.0;
                        base.vector_ns += dist_ns;
                        base.conversion_ns += heap_ns;
                        base.estimated_rows = cands.min(*k as f64);
                    }
                    ProbeKind::SpatialPredicate {
                        selectivity,
                        geographic,
                        ..
                    } => {
                        let check_ns = if *geographic {
                            self.c_col_gather_ns + self.c_haversine_refine_ns
                        } else {
                            self.c_col_gather_ns + self.c_spatial_cell_ns * 0.5
                        };
                        base.spatial_ns += cands * check_ns;
                        base.estimated_rows = cands * selectivity.clamp(0.0, 1.0);
                    }
                    ProbeKind::FullTextLookup {
                        term_count,
                        selectivity,
                        ..
                    } => {
                        let per_doc_ns =
                            self.c_col_gather_ns + (*term_count.max(&1) as f64) * self.c_hash_probe_ns;
                        base.fulltext_ns += cands * per_doc_ns;
                        base.estimated_rows = cands * selectivity.clamp(0.0, 1.0);
                    }
                    ProbeKind::GraphReachability {
                        avg_fanout,
                        target_selectivity,
                        ..
                    } => {
                        // Early-exit existential neighbor check stops on first passing neighbor.
                        let p = target_selectivity.clamp(0.0, 1.0);
                        let expected_steps = if p <= 1e-9 {
                            *avg_fanout
                        } else {
                            ((1.0 - (1.0 - p).powf(*avg_fanout)) / p).min(*avg_fanout)
                        };
                        base.graph_ns += cands * expected_steps * (self.c_csr_step_ns + self.c_col_gather_ns);
                        let reach_prob = 1.0 - (1.0 - p).powf(avg_fanout.max(0.0));
                        base.estimated_rows = cands * reach_prob;
                    }
                }
                base.total_ns = base.graph_ns
                    + base.vector_ns
                    + base.spatial_ns
                    + base.fulltext_ns
                    + base.conversion_ns;
                base
            }
            CrossParadigmOp::ParadigmJoin {
                left,
                right,
                domain_size,
            ..
            } => {
                let l = self.estimate_cost(left);
                let r = self.estimate_cost(right);
                let build = l.estimated_rows.min(r.estimated_rows);
                let probe = l.estimated_rows.max(r.estimated_rows);
                let join_ns = (build + probe) * self.c_hash_probe_ns;
                let dom = domain_size.max(1.0);
                let out_rows = ((l.estimated_rows * r.estimated_rows) / dom)
                    .min(build);
                let conversion_ns = l.conversion_ns + r.conversion_ns + join_ns;
                let graph_ns = l.graph_ns + r.graph_ns;
                let vector_ns = l.vector_ns + r.vector_ns;
                let spatial_ns = l.spatial_ns + r.spatial_ns;
                let fulltext_ns = l.fulltext_ns + r.fulltext_ns;
                ParadigmCostBreakdown {
                    estimated_rows: out_rows,
                    graph_ns,
                    vector_ns,
                    spatial_ns,
                    fulltext_ns,
                    conversion_ns,
                    total_ns: graph_ns + vector_ns + spatial_ns + fulltext_ns + conversion_ns,
                }
            }
        }
    }
}

/// Canonical paradigm execution order enumerated by the cross-paradigm optimizer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CrossParadigmOrder {
    /// Start from HNSW vector k-NN (widening as needed), then verify full-text + CSR graph + spatial.
    VectorFirstPostFilter,
    /// Start from Spatial R-tree range scan, walk CSR edges backward/forward, filter full-text, exact vector top-k.
    SpatialFirstCandidateProbe,
    /// Start from Full-Text BM25 inverted index, check CSR graph + spatial radius, exact vector top-k.
    FullTextFirstCandidateProbe,
    /// Start from selective Graph pattern / anchor scan + CSR expand, check spatial + full-text, exact vector top-k.
    GraphFirstCandidateProbe,
    /// Materialize intersected `NodeId` bitmask across non-vector paradigms and drive HNSW `in-filter` (or `pre-exact` below $s_c$).
    BitsetIntersectionInFilter,
}

impl CrossParadigmOrder {
    pub fn name(&self) -> &'static str {
        match self {
            Self::VectorFirstPostFilter => "vector-first-post-filter",
            Self::SpatialFirstCandidateProbe => "spatial-first-candidate-probe",
            Self::FullTextFirstCandidateProbe => "fulltext-first-candidate-probe",
            Self::GraphFirstCandidateProbe => "graph-first-candidate-probe",
            Self::BitsetIntersectionInFilter => "bitset-intersection-in-filter",
        }
    }
}

/// Spatial constraint on either the vector-indexed node itself or a graph-connected neighbor.
#[derive(Debug, Clone)]
pub struct SpatialConstraintSpec {
    pub label: String,
    pub property: String,
    pub region: Rect,
    /// Optional `(lon_or_x, lat_or_y, radius_m_or_planar, geographic)` for exact circle refinement.
    pub circle: Option<(f64, f64, f64, bool)>,
    /// True when the spatial property sits on the graph-expanded neighbor rather than the primary vector node.
    pub on_neighbor: bool,
}

/// Full-text constraint via either a named `FullTextIndex` or a fallback property `CONTAINS` token.
#[derive(Debug, Clone)]
pub struct FullTextConstraintSpec {
    pub index_name: Option<String>,
    pub label: String,
    pub property: String,
    pub query_text: String,
    pub limit: usize,
}

/// Graph traversal & optional selective property filter connecting the primary node to neighbors.
#[derive(Debug, Clone)]
pub struct GraphConstraintSpec {
    pub source_label: String,
    pub edge_type: Option<String>,
    pub direction: ExpandDir,
    pub target_label: Option<String>,
    /// Optional selective equality filter `(property, value)` on the primary or neighbor node.
    pub selective_filter: Option<(bool, String, PropertyValue)>,
}

/// Declarative specification of a multi-paradigm query combining Vector + Graph + Spatial (+ Full-Text).
#[derive(Debug, Clone)]
pub struct CrossParadigmSpec {
    pub vector_index_name: Option<String>,
    pub vector_label: String,
    pub vector_property: String,
    pub query_vector: Vec<f32>,
    pub k: usize,
    pub ef_search: Option<usize>,
    pub graph: Option<GraphConstraintSpec>,
    pub spatial: Option<SpatialConstraintSpec>,
    pub fulltext: Option<FullTextConstraintSpec>,
}

/// One enumerated and priced cross-paradigm candidate plan.
#[derive(Debug, Clone)]
pub struct EnumeratedCrossParadigmPlan {
    pub order: CrossParadigmOrder,
    pub root: CrossParadigmOp,
    pub breakdown: ParadigmCostBreakdown,
}

impl CrossParadigmSpec {
    /// Count how many distinct paradigms (`Graph`, `Vector`, `Spatial`, `FullText`) this query combines.
    pub fn paradigm_count(&self) -> usize {
        1 // Vector
            + usize::from(self.graph.is_some())
            + usize::from(self.spatial.is_some())
            + usize::from(self.fulltext.is_some())
    }
}

/// Enumerate and price competing cross-paradigm execution orders in ascending order of calibrated `total_ns`.
pub fn enumerate_cross_paradigm_plans(
    spec: &CrossParadigmSpec,
    store: &GraphStore,
    calibration: &ParadigmCostCalibration,
) -> Vec<EnumeratedCrossParadigmPlan> {
    let vec_label = Label::new(spec.vector_label.as_str());
    let (vec_n, dim, hnsw_m, default_ef) = store
        .vector_index
        .get_index(&spec.vector_label, &spec.vector_property)
        .and_then(|idx| {
            let g = idx.read().ok()?;
            let p = g.params();
            Some((
                g.len(),
                g.dimensions(),
                p.m,
                spec.ef_search.or(p.ef).unwrap_or((2 * spec.k).max(64)),
            ))
        })
        .unwrap_or_else(|| {
            (
                store.label_node_count(&vec_label).max(1),
                spec.query_vector.len().max(1),
                16,
                spec.ef_search.unwrap_or((2 * spec.k).max(64)),
            )
        });
    let vec_n_f = vec_n.max(1) as f64;

    // 1. Spatial selectivity & R-tree stats
    let (spatial_n, box_sel, spatial_circle_sel) = if let Some(sp) = &spec.spatial {
        let sp_label = Label::new(sp.label.as_str());
        let (n, bsel) = store
            .point_index
            .with(&sp.label, &sp.property, |i| {
                (i.len(), i.estimate_box_selectivity(&sp.region))
            })
            .unwrap_or_else(|| (store.label_node_count(&sp_label).max(1), 0.1));
        let csel = if sp.circle.is_some() {
            (bsel * std::f64::consts::FRAC_PI_4).clamp(if bsel > 0.0 { 1.0 / n.max(1) as f64 } else { 0.0 }, 1.0)
        } else {
            bsel
        };
        (n.max(1), bsel, csel)
    } else {
        (vec_n.max(1), 1.0, 1.0)
    };

    // 2. Full-text selectivity & posting stats
    let (ft_docs, ft_terms, ft_postings, ft_sel) = if let Some(ft) = &spec.fulltext {
        if let Some(idx_name) = &ft.index_name {
            store
                .fulltext
                .estimate_query_postings(idx_name, &ft.query_text)
                .unwrap_or((vec_n.max(1), 1, (vec_n / 10).max(1), 0.1))
        } else {
            // Unindexed CONTAINS fallback touches every node property on scan, ~0.1 heuristic selectivity.
            let tokens = crate::index::fulltext::tokenize(&ft.query_text).len().max(1);
            (vec_n.max(1), tokens, vec_n.max(1), 0.1)
        }
    } else {
        (vec_n.max(1), 0, 0, 1.0)
    };

    // 3. Graph fanout & selective filter stats
    let (fwd_fanout, rev_fanout, graph_filter_sel, filter_on_neighbor) = if let Some(gr) = &spec.graph {
        let src_count = store.label_node_count(&Label::new(gr.source_label.as_str())).max(1) as f64;
        let tgt_count = gr
            .target_label
            .as_ref()
            .map(|l| store.label_node_count(&Label::new(l.as_str())).max(1) as f64)
            .unwrap_or(src_count);
        let edge_count = match &gr.edge_type {
            Some(et) => store.edge_type_count(&EdgeType::new(et.as_str())).max(1) as f64,
            None => store.edge_count().max(1) as f64,
        };
        let fwd = match gr.direction {
            ExpandDir::Outgoing => (edge_count / src_count).max(0.25),
            ExpandDir::Incoming => (edge_count / tgt_count).max(0.25),
            ExpandDir::Both => ((2.0 * edge_count) / src_count).max(0.5),
        };
        let rev = match gr.direction {
            ExpandDir::Outgoing => (edge_count / tgt_count).max(0.25),
            ExpandDir::Incoming => (edge_count / src_count).max(0.25),
            ExpandDir::Both => ((2.0 * edge_count) / tgt_count).max(0.5),
        };
        let (on_neigh, fsel) = match &gr.selective_filter {
            Some((on_n, prop, val)) => {
                let lbl = if *on_n {
                    gr.target_label.as_deref().unwrap_or(&gr.source_label)
                } else {
                    &gr.source_label
                };
                let label_obj = Label::new(lbl);
                let lbl_count = store.label_node_count(&label_obj).max(1) as f64;
                let s = store
                    .property_index
                    .get_index(&label_obj, prop)
                    .and_then(|idx| idx.read().ok().map(|g| (g.get(val).len().max(1) as f64) / lbl_count))
                    .unwrap_or_else(|| store.statistics().estimate_equality_selectivity(&label_obj, prop))
                    .clamp(1.0 / vec_n_f, 1.0);
                (*on_n, s)
            }
            None => (false, 1.0),
        };
        (fwd, rev, fsel, on_neigh)
    } else {
        (1.0, 1.0, 1.0, false)
    };

    // Probability a primary vector node survives the graph + spatial constraint:
    let neighbor_pass_prob = match (&spec.spatial, filter_on_neighbor) {
        (Some(sp), true) if sp.on_neighbor => spatial_circle_sel * graph_filter_sel,
        (Some(sp), false) if sp.on_neighbor => spatial_circle_sel,
        (_, true) => graph_filter_sel,
        _ => 1.0,
    };
    let primary_spatial_sel = match &spec.spatial {
        Some(sp) if !sp.on_neighbor => spatial_circle_sel,
        _ => 1.0,
    };
    let primary_graph_sel = if filter_on_neighbor { 1.0 } else { graph_filter_sel };
    let graph_reach_prob = if spec.graph.is_some() {
        (1.0 - (1.0 - neighbor_pass_prob.clamp(0.0, 1.0)).powf(fwd_fanout)).clamp(1.0 / vec_n_f, 1.0)
    } else {
        1.0
    };

    let combined_selectivity =
        (ft_sel * primary_spatial_sel * primary_graph_sel * graph_reach_prob).clamp(1.0 / vec_n_f, 1.0);

    let mut candidates = Vec::new();

    // --- Plan A: Vector-First Post-Filter ---
    {
        let mut op = CrossParadigmOp::VectorKnn {
            index_name: spec.vector_index_name.clone(),
            label: spec.vector_label.clone(),
            property: spec.vector_property.clone(),
            k: spec.k,
            ef_search: default_ef,
            dimensions: dim,
            hnsw_m,
            index_size: vec_n,
            post_filter_selectivity: combined_selectivity,
        };
        // Price the post-filter checks evaluated across widened vector candidates `(k / combined_selectivity)`.
        let widened_candidates = ((spec.k.max(1) as f64) / combined_selectivity).min(vec_n_f);
        if let Some(ft) = &spec.fulltext {
            op = CrossParadigmOp::CandidateSetProbe {
                seed: Box::new(op),
                probe: ProbeKind::FullTextLookup {
                    index_name: ft
                        .index_name
                        .clone()
                        .unwrap_or_else(|| format!("{}.{}", ft.label, ft.property)),
                    term_count: ft_terms.max(1),
                    selectivity: ft_sel,
                },
            };
        }
        if let Some(gr) = &spec.graph {
            op = CrossParadigmOp::CandidateSetProbe {
                seed: Box::new(op),
                probe: ProbeKind::GraphReachability {
                    edge_type: gr.edge_type.clone(),
                    avg_fanout: fwd_fanout,
                    target_selectivity: neighbor_pass_prob,
                },
            };
        } else if let Some(sp) = &spec.spatial {
            op = CrossParadigmOp::CandidateSetProbe {
                seed: Box::new(op),
                probe: ProbeKind::SpatialPredicate {
                    label: sp.label.clone(),
                    property: sp.property.clone(),
                    selectivity: spatial_circle_sel,
                    geographic: sp.circle.map_or(false, |(_, _, _, g)| g),
                },
            };
        }
        let mut breakdown = calibration.estimate_cost(&op);
        // Scale probe cost by actual widened candidate checks performed inside `vector_search_where`.
        let probe_extra_factor = (widened_candidates / (spec.k.max(1) as f64)).max(1.0);
        let extra_probe_ns = (breakdown.graph_ns + breakdown.spatial_ns + breakdown.fulltext_ns)
            * (probe_extra_factor - 1.0);
        breakdown.conversion_ns += extra_probe_ns;
        breakdown.total_ns += extra_probe_ns;
        breakdown.estimated_rows = (spec.k as f64).min((vec_n_f * combined_selectivity).ceil());
        candidates.push(EnumeratedCrossParadigmPlan {
            order: CrossParadigmOrder::VectorFirstPostFilter,
            root: op,
            breakdown,
        });
    }

    // --- Plan B: Spatial-First Candidate Probe ---
    if let Some(sp) = &spec.spatial {
        let mut op = CrossParadigmOp::SpatialRange {
            label: sp.label.clone(),
            property: sp.property.clone(),
            region: sp.region,
            radius_m: sp.circle.map(|(_, _, r, _)| r),
            geographic: sp.circle.map_or(false, |(_, _, _, g)| g),
            box_selectivity: box_sel,
            index_size: spatial_n,
        };
        if sp.on_neighbor {
            if let Some(gr) = &spec.graph {
                let rev_dir = match gr.direction {
                    ExpandDir::Outgoing => ExpandDir::Incoming,
                    ExpandDir::Incoming => ExpandDir::Outgoing,
                    ExpandDir::Both => ExpandDir::Both,
                };
                op = CrossParadigmOp::GraphExpand {
                    input: Box::new(op),
                    edge_type: gr.edge_type.clone(),
                    direction: rev_dir,
                    target_label: Some(spec.vector_label.clone()),
                    avg_fanout: rev_fanout,
                    target_selectivity: primary_graph_sel,
                    dedup_targets: true,
                };
            }
        } else if let Some(gr) = &spec.graph {
            op = CrossParadigmOp::CandidateSetProbe {
                seed: Box::new(op),
                probe: ProbeKind::GraphReachability {
                    edge_type: gr.edge_type.clone(),
                    avg_fanout: fwd_fanout,
                    target_selectivity: if filter_on_neighbor { graph_filter_sel } else { 1.0 },
                },
            };
        }
        if let Some(ft) = &spec.fulltext {
            op = CrossParadigmOp::CandidateSetProbe {
                seed: Box::new(op),
                probe: ProbeKind::FullTextLookup {
                    index_name: ft
                        .index_name
                        .clone()
                        .unwrap_or_else(|| format!("{}.{}", ft.label, ft.property)),
                    term_count: ft_terms.max(1),
                    selectivity: ft_sel,
                },
            };
        }
        op = CrossParadigmOp::CandidateSetProbe {
            seed: Box::new(op),
            probe: ProbeKind::ExactVectorTopK {
                label: spec.vector_label.clone(),
                property: spec.vector_property.clone(),
                dimensions: dim,
                k: spec.k,
            },
        };
        let breakdown = calibration.estimate_cost(&op);
        candidates.push(EnumeratedCrossParadigmPlan {
            order: CrossParadigmOrder::SpatialFirstCandidateProbe,
            root: op,
            breakdown,
        });
    }

    // --- Plan C: FullText-First Candidate Probe ---
    if let Some(ft) = &spec.fulltext {
        if let Some(idx_name) = &ft.index_name {
            let mut op = CrossParadigmOp::FullTextMatch {
                index_name: idx_name.clone(),
                label: ft.label.clone(),
                property: ft.property.clone(),
                query_text: ft.query_text.clone(),
                limit: ft_docs.max(ft.limit),
                term_count: ft_terms.max(1),
                postings_touched: ft_postings,
                posting_selectivity: ft_sel,
                doc_count: ft_docs,
            };
            if let Some(gr) = &spec.graph {
                op = CrossParadigmOp::CandidateSetProbe {
                    seed: Box::new(op),
                    probe: ProbeKind::GraphReachability {
                        edge_type: gr.edge_type.clone(),
                        avg_fanout: fwd_fanout,
                        target_selectivity: neighbor_pass_prob,
                    },
                };
            }
            if let Some(sp) = &spec.spatial {
                if !sp.on_neighbor {
                    op = CrossParadigmOp::CandidateSetProbe {
                        seed: Box::new(op),
                        probe: ProbeKind::SpatialPredicate {
                            label: sp.label.clone(),
                            property: sp.property.clone(),
                            selectivity: spatial_circle_sel,
                            geographic: sp.circle.map_or(false, |(_, _, _, g)| g),
                        },
                    };
                }
            }
            op = CrossParadigmOp::CandidateSetProbe {
                seed: Box::new(op),
                probe: ProbeKind::ExactVectorTopK {
                    label: spec.vector_label.clone(),
                    property: spec.vector_property.clone(),
                    dimensions: dim,
                    k: spec.k,
                },
            };
            let breakdown = calibration.estimate_cost(&op);
            candidates.push(EnumeratedCrossParadigmPlan {
                order: CrossParadigmOrder::FullTextFirstCandidateProbe,
                root: op,
                breakdown,
            });
        }
    }

    // --- Plan D: Graph-First Candidate Probe ---
    if let Some(gr) = &spec.graph {
        let anchor_on_neighbor = filter_on_neighbor && gr.target_label.is_some();
        let anchor_label = if anchor_on_neighbor {
            gr.target_label.clone().unwrap_or_else(|| gr.source_label.clone())
        } else {
            gr.source_label.clone()
        };
        let anchor_total = store.label_node_count(&Label::new(anchor_label.as_str())).max(1) as f64;
        let anchor_sel = if (anchor_on_neighbor && filter_on_neighbor)
            || (!anchor_on_neighbor && !filter_on_neighbor)
        {
            graph_filter_sel
        } else {
            1.0
        };
        let base_plan = LogicalPlanNode::LabelScan {
            variable: "n".to_string(),
            label: Some(Label::new(anchor_label.as_str())),
        };
        let mut op = CrossParadigmOp::GraphPattern {
            plan: Box::new(base_plan),
            label: Some(anchor_label),
            estimated_rows: (anchor_total * anchor_sel).max(1.0),
            selectivity: anchor_sel,
        };
        if anchor_on_neighbor {
            if let Some(sp) = &spec.spatial {
                if sp.on_neighbor {
                    op = CrossParadigmOp::CandidateSetProbe {
                        seed: Box::new(op),
                        probe: ProbeKind::SpatialPredicate {
                            label: sp.label.clone(),
                            property: sp.property.clone(),
                            selectivity: spatial_circle_sel,
                            geographic: sp.circle.map_or(false, |(_, _, _, g)| g),
                        },
                    };
                }
            }
            let rev_dir = match gr.direction {
                ExpandDir::Outgoing => ExpandDir::Incoming,
                ExpandDir::Incoming => ExpandDir::Outgoing,
                ExpandDir::Both => ExpandDir::Both,
            };
            op = CrossParadigmOp::GraphExpand {
                input: Box::new(op),
                edge_type: gr.edge_type.clone(),
                direction: rev_dir,
                target_label: Some(spec.vector_label.clone()),
                avg_fanout: rev_fanout,
                target_selectivity: 1.0,
                dedup_targets: true,
            };
        } else {
            op = CrossParadigmOp::CandidateSetProbe {
                seed: Box::new(op),
                probe: ProbeKind::GraphReachability {
                    edge_type: gr.edge_type.clone(),
                    avg_fanout: fwd_fanout,
                    target_selectivity: neighbor_pass_prob,
                },
            };
        }
        if let Some(sp) = &spec.spatial {
            if !sp.on_neighbor {
                op = CrossParadigmOp::CandidateSetProbe {
                    seed: Box::new(op),
                    probe: ProbeKind::SpatialPredicate {
                        label: sp.label.clone(),
                        property: sp.property.clone(),
                        selectivity: spatial_circle_sel,
                        geographic: sp.circle.map_or(false, |(_, _, _, g)| g),
                    },
                };
            }
        }
        if let Some(ft) = &spec.fulltext {
            op = CrossParadigmOp::CandidateSetProbe {
                seed: Box::new(op),
                probe: ProbeKind::FullTextLookup {
                    index_name: ft
                        .index_name
                        .clone()
                        .unwrap_or_else(|| format!("{}.{}", ft.label, ft.property)),
                    term_count: ft_terms.max(1),
                    selectivity: ft_sel,
                },
            };
        }
        op = CrossParadigmOp::CandidateSetProbe {
            seed: Box::new(op),
            probe: ProbeKind::ExactVectorTopK {
                label: spec.vector_label.clone(),
                property: spec.vector_property.clone(),
                dimensions: dim,
                k: spec.k,
            },
        };
        let breakdown = calibration.estimate_cost(&op);
        candidates.push(EnumeratedCrossParadigmPlan {
            order: CrossParadigmOrder::GraphFirstCandidateProbe,
            root: op,
            breakdown,
        });
    }

    // --- Plan E: Bitset-Intersection Seed -> HNSW In-Filter / Pre-Exact ---
    if spec.spatial.is_some() || spec.fulltext.is_some() {
        let mut mask_parts: Vec<CrossParadigmOp> = Vec::new();
        if let Some(sp) = &spec.spatial {
            let sp_op = CrossParadigmOp::SpatialRange {
                label: sp.label.clone(),
                property: sp.property.clone(),
                region: sp.region,
                radius_m: sp.circle.map(|(_, _, r, _)| r),
                geographic: sp.circle.map_or(false, |(_, _, _, g)| g),
                box_selectivity: box_sel,
                index_size: spatial_n,
            };
            if sp.on_neighbor {
                if let Some(gr) = &spec.graph {
                    let rev_dir = match gr.direction {
                        ExpandDir::Outgoing => ExpandDir::Incoming,
                        ExpandDir::Incoming => ExpandDir::Outgoing,
                        ExpandDir::Both => ExpandDir::Both,
                    };
                    mask_parts.push(CrossParadigmOp::GraphExpand {
                        input: Box::new(sp_op),
                        edge_type: gr.edge_type.clone(),
                        direction: rev_dir,
                        target_label: Some(spec.vector_label.clone()),
                        avg_fanout: rev_fanout,
                        target_selectivity: primary_graph_sel,
                        dedup_targets: true,
                    });
                } else {
                    mask_parts.push(sp_op);
                }
            } else {
                mask_parts.push(sp_op);
            }
        }
        if let Some(ft) = &spec.fulltext {
            if let Some(idx_name) = &ft.index_name {
                mask_parts.push(CrossParadigmOp::FullTextMatch {
                    index_name: idx_name.clone(),
                    label: ft.label.clone(),
                    property: ft.property.clone(),
                    query_text: ft.query_text.clone(),
                    limit: ft_docs.max(ft.limit),
                    term_count: ft_terms.max(1),
                    postings_touched: ft_postings,
                    posting_selectivity: ft_sel,
                    doc_count: ft_docs,
                });
            }
        }
        if let Some(mut mask_tree) = mask_parts.into_iter().reduce(|left, right| {
            CrossParadigmOp::ParadigmJoin {
                left: Box::new(left),
                right: Box::new(right),
                join_var: "node".to_string(),
                domain_size: vec_n_f,
            }
        }) {
            // If spatial wasn't on neighbor, still apply any neighbor graph reachability onto the mask.
            if spec.graph.is_some() && !spec.spatial.as_ref().is_some_and(|s| s.on_neighbor) {
                if let Some(gr) = &spec.graph {
                    mask_tree = CrossParadigmOp::CandidateSetProbe {
                        seed: Box::new(mask_tree),
                        probe: ProbeKind::GraphReachability {
                            edge_type: gr.edge_type.clone(),
                            avg_fanout: fwd_fanout,
                            target_selectivity: neighbor_pass_prob,
                        },
                    };
                }
            }
            let mode = calibration.choose_vector_filter_mode(
                vec_n,
                dim,
                spec.k,
                default_ef,
                hnsw_m,
                combined_selectivity,
            );
            let vec_op = CrossParadigmOp::VectorKnn {
                index_name: spec.vector_index_name.clone(),
                label: spec.vector_label.clone(),
                property: spec.vector_property.clone(),
                k: spec.k,
                ef_search: default_ef,
                dimensions: dim,
                hnsw_m,
                index_size: vec_n,
                post_filter_selectivity: combined_selectivity,
            };
            let op = CrossParadigmOp::BitsetMaskSeed {
                mask_source: Box::new(mask_tree),
                target_vector: Box::new(vec_op),
                mask_selectivity: combined_selectivity,
                mode,
            };
            let breakdown = calibration.estimate_cost(&op);
            candidates.push(EnumeratedCrossParadigmPlan {
                order: CrossParadigmOrder::BitsetIntersectionInFilter,
                root: op,
                breakdown,
            });
        }
    }

    candidates.sort_by(|a, b| {
        a.breakdown
            .total_ns
            .partial_cmp(&b.breakdown.total_ns)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    candidates
}

/// Compact `u64`-word `NodeId` bitset used at `BitsetMaskSeed` conversion boundaries.
#[derive(Debug, Clone)]
pub struct NodeBitMask {
    words: Vec<u64>,
    count: usize,
}

impl NodeBitMask {
    pub fn with_max_id(max_id: usize) -> Self {
        Self {
            words: vec![0u64; (max_id / 64) + 1],
            count: 0,
        }
    }

    #[inline]
    pub fn insert(&mut self, id: NodeId) {
        let idx = id.as_u64() as usize;
        let word = idx / 64;
        if word >= self.words.len() {
            self.words.resize(word + 1, 0);
        }
        let mask = 1u64 << (idx % 64);
        if (self.words[word] & mask) == 0 {
            self.words[word] |= mask;
            self.count += 1;
        }
    }

    #[inline]
    pub fn contains(&self, id: NodeId) -> bool {
        let idx = id.as_u64() as usize;
        let word = idx / 64;
        word < self.words.len() && ((self.words[word] >> (idx % 64)) & 1) != 0
    }

    pub fn intersect_with(&mut self, other: &Self) {
        let common = self.words.len().min(other.words.len());
        let mut new_count = 0usize;
        for i in 0..common {
            self.words[i] &= other.words[i];
            new_count += self.words[i].count_ones() as usize;
        }
        for w in &mut self.words[common..] {
            *w = 0;
        }
        self.count = new_count;
    }

    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn to_node_ids(&self) -> Vec<NodeId> {
        let mut out = Vec::with_capacity(self.count);
        for (wi, &w) in self.words.iter().enumerate() {
            let mut bits = w;
            while bits != 0 {
                let tz = bits.trailing_zeros() as usize;
                out.push(NodeId::new((wi * 64 + tz) as u64));
                bits &= bits - 1;
            }
        }
        out
    }
}

fn node_matches_spatial(store: &GraphStore, id: NodeId, sp: &SpatialConstraintSpec) -> bool {
    let Some(val) = store.node_property(id, &sp.property) else {
        return false;
    };
    let Some((x, y, _)) = point_coords(&val) else {
        return false;
    };
    if !(x >= sp.region.min_x && x <= sp.region.max_x && y >= sp.region.min_y && y <= sp.region.max_y) {
        return false;
    }
    if let Some((cx, cy, r, geographic)) = sp.circle {
        let d = if geographic {
            haversine_m((x, y), (cx, cy))
        } else {
            ((x - cx).powi(2) + (y - cy).powi(2)).sqrt()
        };
        if !(d < r) {
            return false;
        }
    }
    true
}

fn node_matches_selective_filter(
    store: &GraphStore,
    id: NodeId,
    on_neighbor_flag: bool,
    gr: &GraphConstraintSpec,
) -> bool {
    let Some((on_neigh, prop, expected)) = &gr.selective_filter else {
        return true;
    };
    if *on_neigh != on_neighbor_flag {
        return true;
    }
    store.node_property(id, prop).as_ref() == Some(expected)
}

fn neighbors_of(
    store: &GraphStore,
    id: NodeId,
    dir: ExpandDir,
    edge_type: Option<&EdgeType>,
    target_label: Option<&Label>,
) -> Vec<NodeId> {
    let mut out = Vec::new();
    if matches!(dir, ExpandDir::Outgoing | ExpandDir::Both) {
        for e in store.get_outgoing_edges(id) {
            if edge_type.is_none_or(|et| &e.edge_type == et)
                && target_label.is_none_or(|lbl| store.get_node(e.target).is_some_and(|n| n.labels.contains(lbl)))
            {
                out.push(e.target);
            }
        }
    }
    if matches!(dir, ExpandDir::Incoming | ExpandDir::Both) {
        for e in store.get_incoming_edges(id) {
            if edge_type.is_none_or(|et| &e.edge_type == et)
                && target_label.is_none_or(|lbl| store.get_node(e.source).is_some_and(|n| n.labels.contains(lbl)))
            {
                out.push(e.source);
            }
        }
    }
    out
}

fn primary_passes_all_non_vector(
    store: &GraphStore,
    doc_id: NodeId,
    spec: &CrossParadigmSpec,
    ft_mask: Option<&NodeBitMask>,
    edge_type: Option<&EdgeType>,
    target_label: Option<&Label>,
) -> bool {
    let vec_lbl = Label::new(spec.vector_label.as_str());
    if !store.get_node(doc_id).is_some_and(|n| n.labels.contains(&vec_lbl)) {
        return false;
    }
    if let Some(mask) = ft_mask {
        if !mask.contains(doc_id) {
            return false;
        }
    } else if let Some(ft) = &spec.fulltext {
        let needle = ft.query_text.to_lowercase();
        let ok = match store.node_property(doc_id, &ft.property) {
            Some(PropertyValue::String(s)) => s.to_lowercase().contains(&needle),
            _ => false,
        };
        if !ok {
            return false;
        }
    }
    if let Some(sp) = &spec.spatial {
        if !sp.on_neighbor && !node_matches_spatial(store, doc_id, sp) {
            return false;
        }
    }
    if let Some(gr) = &spec.graph {
        if !node_matches_selective_filter(store, doc_id, false, gr) {
            return false;
        }
        let neighs = neighbors_of(store, doc_id, gr.direction, edge_type, target_label);
        let any_ok = neighs.into_iter().any(|nid| {
            node_matches_selective_filter(store, nid, true, gr)
                && spec
                    .spatial
                    .as_ref()
                    .filter(|s| s.on_neighbor)
                    .is_none_or(|sp| node_matches_spatial(store, nid, sp))
        });
        if !any_ok {
            return false;
        }
    }
    true
}

fn build_fulltext_mask(store: &GraphStore, ft: &FullTextConstraintSpec, max_id: usize) -> Option<NodeBitMask> {
    let idx_name = ft.index_name.as_ref()?;
    let doc_count = store.fulltext.stats(idx_name).map_or(ft.limit.max(1024), |(d, _)| d.max(1));
    let hits = store.fulltext.search(idx_name, &ft.query_text, doc_count)?;
    let mut mask = NodeBitMask::with_max_id(max_id);
    for h in hits {
        mask.insert(h.node);
    }
    Some(mask)
}

fn scan_spatial_candidates(store: &GraphStore, sp: &SpatialConstraintSpec) -> Vec<NodeId> {
    let raw = store
        .point_index
        .with(&sp.label, &sp.property, |idx| idx.within(&sp.region))
        .unwrap_or_else(|| {
            store
                .get_nodes_by_label(&Label::new(sp.label.as_str()))
                .into_iter()
                .map(|n| n.id)
                .collect()
        });
    raw.into_iter()
        .filter(|&id| node_matches_spatial(store, id, sp))
        .collect()
}

/// Physically execute a specific [`CrossParadigmOrder`] against `store`, returning the
/// top-`k` `(NodeId, distance)` vector results satisfying every paradigm constraint.
pub fn execute_cross_paradigm_order(
    spec: &CrossParadigmSpec,
    order: CrossParadigmOrder,
    store: &GraphStore,
) -> ExecutionResult<Vec<(NodeId, f32)>> {
    let max_id = store.node_count().saturating_add(64);
    let edge_type = spec
        .graph
        .as_ref()
        .and_then(|g| g.edge_type.as_ref().map(|s| EdgeType::new(s.as_str())));
    let target_label = spec
        .graph
        .as_ref()
        .and_then(|g| g.target_label.as_ref().map(|s| Label::new(s.as_str())));
    let vec_label = Label::new(spec.vector_label.as_str());

    match order {
        CrossParadigmOrder::VectorFirstPostFilter => {
            let ft_mask = spec
                .fulltext
                .as_ref()
                .and_then(|ft| build_fulltext_mask(store, ft, max_id));
            store
                .vector_search_where(
                    &spec.vector_label,
                    &spec.vector_property,
                    &spec.query_vector,
                    spec.k,
                    spec.ef_search,
                    |id| {
                        primary_passes_all_non_vector(
                            store,
                            id,
                            spec,
                            ft_mask.as_ref(),
                            edge_type.as_ref(),
                            target_label.as_ref(),
                        )
                    },
                )
                .map_err(|e| ExecutionError::GraphError(e.to_string()))
        }
        CrossParadigmOrder::SpatialFirstCandidateProbe => {
            let Some(sp) = &spec.spatial else {
                return execute_cross_paradigm_order(
                    spec,
                    CrossParadigmOrder::VectorFirstPostFilter,
                    store,
                );
            };
            let ft_mask = spec
                .fulltext
                .as_ref()
                .and_then(|ft| build_fulltext_mask(store, ft, max_id));
            let spatial_hits = scan_spatial_candidates(store, sp);
            let mut primary_mask = NodeBitMask::with_max_id(max_id);
            if sp.on_neighbor {
                if let Some(gr) = &spec.graph {
                    let rev_dir = match gr.direction {
                        ExpandDir::Outgoing => ExpandDir::Incoming,
                        ExpandDir::Incoming => ExpandDir::Outgoing,
                        ExpandDir::Both => ExpandDir::Both,
                    };
                    for nid in spatial_hits {
                        if !node_matches_selective_filter(store, nid, true, gr) {
                            continue;
                        }
                        for doc_id in neighbors_of(
                            store,
                            nid,
                            rev_dir,
                            edge_type.as_ref(),
                            Some(&vec_label),
                        ) {
                            if node_matches_selective_filter(store, doc_id, false, gr)
                                && ft_mask.as_ref().is_none_or(|m| m.contains(doc_id))
                            {
                                primary_mask.insert(doc_id);
                            }
                        }
                    }
                }
            } else {
                for doc_id in spatial_hits {
                    if primary_passes_all_non_vector(
                        store,
                        doc_id,
                        spec,
                        ft_mask.as_ref(),
                        edge_type.as_ref(),
                        target_label.as_ref(),
                    ) {
                        primary_mask.insert(doc_id);
                    }
                }
            }
            let candidates = primary_mask.to_node_ids();
            store
                .vector_search_among(
                    &spec.vector_label,
                    &spec.vector_property,
                    &spec.query_vector,
                    spec.k,
                    &candidates,
                    |_| true,
                )
                .map_err(|e| ExecutionError::GraphError(e.to_string()))
        }
        CrossParadigmOrder::FullTextFirstCandidateProbe => {
            let Some(ft) = &spec.fulltext else {
                return execute_cross_paradigm_order(
                    spec,
                    CrossParadigmOrder::VectorFirstPostFilter,
                    store,
                );
            };
            let ft_candidates: Vec<NodeId> = if let Some(mask) = build_fulltext_mask(store, ft, max_id) {
                mask.to_node_ids()
            } else {
                store
                    .get_nodes_by_label(&vec_label)
                    .into_iter()
                    .map(|n| n.id)
                    .collect()
            };
            let surviving: Vec<NodeId> = ft_candidates
                .into_iter()
                .filter(|&doc_id| {
                    // FT already checked when index existed
                    let ft_ok = if ft.index_name.is_some() {
                        true
                    } else {
                        let needle = ft.query_text.to_lowercase();
                        matches!(
                            store.node_property(doc_id, &ft.property),
                            Some(PropertyValue::String(s)) if s.to_lowercase().contains(&needle)
                        )
                    };
                    ft_ok
                        && primary_passes_all_non_vector(
                            store,
                            doc_id,
                            &CrossParadigmSpec {
                                fulltext: None,
                                ..spec.clone()
                            },
                            None,
                            edge_type.as_ref(),
                            target_label.as_ref(),
                        )
                })
                .collect();
            store
                .vector_search_among(
                    &spec.vector_label,
                    &spec.vector_property,
                    &spec.query_vector,
                    spec.k,
                    &surviving,
                    |_| true,
                )
                .map_err(|e| ExecutionError::GraphError(e.to_string()))
        }
        CrossParadigmOrder::GraphFirstCandidateProbe => {
            let Some(gr) = &spec.graph else {
                return execute_cross_paradigm_order(
                    spec,
                    CrossParadigmOrder::VectorFirstPostFilter,
                    store,
                );
            };
            let ft_mask = spec
                .fulltext
                .as_ref()
                .and_then(|ft| build_fulltext_mask(store, ft, max_id));
            let mut primary_mask = NodeBitMask::with_max_id(max_id);
            let anchor_on_neighbor =
                gr.selective_filter.as_ref().is_some_and(|(on_n, _, _)| *on_n) && target_label.is_some();
            if anchor_on_neighbor {
                let n_lbl = target_label.clone().unwrap_or_else(|| vec_label.clone());
                let rev_dir = match gr.direction {
                    ExpandDir::Outgoing => ExpandDir::Incoming,
                    ExpandDir::Incoming => ExpandDir::Outgoing,
                    ExpandDir::Both => ExpandDir::Both,
                };
                let seed_neighbors: Vec<NodeId> = match &gr.selective_filter {
                    Some((true, prop, val)) => store
                        .property_index
                        .get_index(&n_lbl, prop)
                        .and_then(|idx| idx.read().ok().map(|g| g.get(val)))
                        .unwrap_or_else(|| {
                            store
                                .get_nodes_by_label(&n_lbl)
                                .into_iter()
                                .filter(|n| store.node_property(n.id, prop).as_ref() == Some(val))
                                .map(|n| n.id)
                                .collect()
                        }),
                    _ => store.get_nodes_by_label(&n_lbl).into_iter().map(|n| n.id).collect(),
                };
                for nid in seed_neighbors {
                    if spec
                        .spatial
                        .as_ref()
                        .filter(|s| s.on_neighbor)
                        .is_some_and(|sp| !node_matches_spatial(store, nid, sp))
                    {
                        continue;
                    }
                    for doc_id in neighbors_of(store, nid, rev_dir, edge_type.as_ref(), Some(&vec_label)) {
                        if ft_mask.as_ref().is_none_or(|m| m.contains(doc_id))
                            && spec
                                .spatial
                                .as_ref()
                                .filter(|s| !s.on_neighbor)
                                .is_none_or(|sp| node_matches_spatial(store, doc_id, sp))
                        {
                            primary_mask.insert(doc_id);
                        }
                    }
                }
            } else {
                let seed_docs: Vec<NodeId> = match &gr.selective_filter {
                    Some((false, prop, val)) => store
                        .property_index
                        .get_index(&vec_label, prop)
                        .and_then(|idx| idx.read().ok().map(|g| g.get(val)))
                        .unwrap_or_else(|| {
                            store
                                .get_nodes_by_label(&vec_label)
                                .into_iter()
                                .filter(|n| store.node_property(n.id, prop).as_ref() == Some(val))
                                .map(|n| n.id)
                                .collect()
                        }),
                    _ => store.get_nodes_by_label(&vec_label).into_iter().map(|n| n.id).collect(),
                };
                for doc_id in seed_docs {
                    if primary_passes_all_non_vector(
                        store,
                        doc_id,
                        spec,
                        ft_mask.as_ref(),
                        edge_type.as_ref(),
                        target_label.as_ref(),
                    ) {
                        primary_mask.insert(doc_id);
                    }
                }
            }
            let candidates = primary_mask.to_node_ids();
            store
                .vector_search_among(
                    &spec.vector_label,
                    &spec.vector_property,
                    &spec.query_vector,
                    spec.k,
                    &candidates,
                    |_| true,
                )
                .map_err(|e| ExecutionError::GraphError(e.to_string()))
        }
        CrossParadigmOrder::BitsetIntersectionInFilter => {
            let mut combined_mask: Option<NodeBitMask> = None;

            if let Some(sp) = &spec.spatial {
                let spatial_hits = scan_spatial_candidates(store, sp);
                let mut sp_mask = NodeBitMask::with_max_id(max_id);
                if sp.on_neighbor {
                    if let Some(gr) = &spec.graph {
                        let rev_dir = match gr.direction {
                            ExpandDir::Outgoing => ExpandDir::Incoming,
                            ExpandDir::Incoming => ExpandDir::Outgoing,
                            ExpandDir::Both => ExpandDir::Both,
                        };
                        for nid in spatial_hits {
                            if !node_matches_selective_filter(store, nid, true, gr) {
                                continue;
                            }
                            for doc_id in neighbors_of(
                                store,
                                nid,
                                rev_dir,
                                edge_type.as_ref(),
                                Some(&vec_label),
                            ) {
                                if node_matches_selective_filter(store, doc_id, false, gr) {
                                    sp_mask.insert(doc_id);
                                }
                            }
                        }
                    }
                } else {
                    for doc_id in spatial_hits {
                        sp_mask.insert(doc_id);
                    }
                }
                combined_mask = Some(sp_mask);
            }

            if let Some(ft) = &spec.fulltext {
                if let Some(ft_mask) = build_fulltext_mask(store, ft, max_id) {
                    match &mut combined_mask {
                        Some(existing) => existing.intersect_with(&ft_mask),
                        None => combined_mask = Some(ft_mask),
                    }
                }
            }

            let Some(mut mask) = combined_mask else {
                return execute_cross_paradigm_order(
                    spec,
                    CrossParadigmOrder::VectorFirstPostFilter,
                    store,
                );
            };

            // If graph constraint was not folded via `sp.on_neighbor`, refine set bits now.
            if spec.graph.is_some() && !spec.spatial.as_ref().is_some_and(|s| s.on_neighbor) {
                let mut refined = NodeBitMask::with_max_id(max_id);
                for doc_id in mask.to_node_ids() {
                    if primary_passes_all_non_vector(
                        store,
                        doc_id,
                        &CrossParadigmSpec {
                            fulltext: None,
                            spatial: None,
                            ..spec.clone()
                        },
                        None,
                        edge_type.as_ref(),
                        target_label.as_ref(),
                    ) {
                        refined.insert(doc_id);
                    }
                }
                mask = refined;
            }

            if mask.is_empty() {
                return Ok(Vec::new());
            }

            let (vec_n, hnsw_m) = store
                .vector_index
                .get_index(&spec.vector_label, &spec.vector_property)
                .and_then(|idx| idx.read().ok().map(|g| (g.len(), g.params().m)))
                .unwrap_or((store.label_node_count(&vec_label).max(1), 16));
            let actual_sel = (mask.len() as f64) / (vec_n.max(1) as f64);
            let cliff = ParadigmCostCalibration::percolation_cliff(hnsw_m);

            if actual_sel < cliff {
                let candidates = mask.to_node_ids();
                store
                    .vector_search_among(
                        &spec.vector_label,
                        &spec.vector_property,
                        &spec.query_vector,
                        spec.k,
                        &candidates,
                        |_| true,
                    )
                    .map_err(|e| ExecutionError::GraphError(e.to_string()))
            } else {
                let strategy = if actual_sel > 0.30 {
                    FilterStrategy::Widen
                } else {
                    FilterStrategy::Inline
                };
                store
                    .vector_search_where_planned(
                        &spec.vector_label,
                        &spec.vector_property,
                        &spec.query_vector,
                        spec.k,
                        spec.ef_search,
                        Some(strategy),
                        |id| mask.contains(id),
                    )
                    .map_err(|e| ExecutionError::GraphError(e.to_string()))
            }
        }
    }
}

/// Measure empirical plan regret: `latency(chosen_by_cost_model) / min_order(latency(order))`.
pub fn measure_plan_regret(
    spec: &CrossParadigmSpec,
    store: &GraphStore,
    calibration: &ParadigmCostCalibration,
    repeats: usize,
) -> ExecutionResult<(CrossParadigmOrder, CrossParadigmOrder, f64, Vec<(CrossParadigmOrder, f64, f64)>)> {
    let plans = enumerate_cross_paradigm_plans(spec, store, calibration);
    let chosen_order = plans
        .first()
        .map(|p| p.order)
        .unwrap_or(CrossParadigmOrder::VectorFirstPostFilter);

    let runs = repeats.max(1);
    let mut measurements = Vec::with_capacity(plans.len());

    for p in &plans {
        // Warmup & result check
        let _ = execute_cross_paradigm_order(spec, p.order, store)?;
        let mut samples = Vec::with_capacity(runs);
        for _ in 0..runs {
            let t0 = Instant::now();
            let _ = execute_cross_paradigm_order(spec, p.order, store)?;
            samples.push(t0.elapsed().as_secs_f64() * 1e9);
        }
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let median_ns = samples[samples.len() / 2];
        measurements.push((p.order, p.breakdown.total_ns, median_ns));
    }

    let (oracle_order, _, oracle_ns) = measurements
        .iter()
        .copied()
        .min_by(|a, b| a.2.partial_cmp(&b.2).unwrap_or(std::cmp::Ordering::Equal))
        .unwrap_or((chosen_order, 1.0, 1.0));
    let chosen_ns = measurements
        .iter()
        .find(|(o, _, _)| *o == chosen_order)
        .map_or(oracle_ns, |(_, _, ns)| *ns);

    let regret = (chosen_ns / oracle_ns.max(1.0)).max(1.0);
    Ok((chosen_order, oracle_order, regret, measurements))
}

// ---------------------------------------------------------------------------
// Cypher AST Extraction & `CYPHER planner=cost EXPLAIN` Integration (#2586)
// ---------------------------------------------------------------------------

fn flatten_conjuncts(expr: &Expression, out: &mut Vec<Expression>) {
    match expr {
        Expression::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            flatten_conjuncts(left, out);
            flatten_conjuncts(right, out);
        }
        other => out.push(other.clone()),
    }
}

fn eval_const_prop(e: &Expression, store: &GraphStore) -> Option<PropertyValue> {
    match e {
        Expression::Literal(pv) => Some(pv.clone()),
        _ => match eval_expression(e, &Record::new(), store).ok()? {
            Value::Property(pv) => Some(pv),
            Value::List(items) => {
                let mut arr = Vec::with_capacity(items.len());
                for it in items {
                    if let Value::Property(p) = it {
                        arr.push(p);
                    } else {
                        return None;
                    }
                }
                Some(PropertyValue::Array(arr))
            }
            _ => None,
        },
    }
}

fn parse_vector_call(
    call: &CallClause,
    store: &GraphStore,
) -> Option<(Option<String>, String, String, Vec<f32>, usize, Option<usize>, String)> {
    if !call.procedure_name.eq_ignore_ascii_case("db.index.vector.queryNodes") {
        return None;
    }
    let args = &call.arguments;
    let (idx_name, label, prop, k, qvec, ef) = match args.len() {
        3 => {
            let PropertyValue::String(name) = eval_const_prop(&args[0], store)? else {
                return None;
            };
            let (lbl, pr) = store.vector_index.resolve_name(&name)?;
            let PropertyValue::Integer(kv) = eval_const_prop(&args[1], store)? else {
                return None;
            };
            if kv < 0 {
                return None;
            }
            let vec_f = eval_const_prop(&args[2], store)?.to_vector()?;
            (Some(name), lbl, pr, kv as usize, vec_f, None)
        }
        4 | 5 => {
            // Neo4j 4-arg `(name, k, vec, {ef: ...})` OR Samyama 4-arg `(label, prop, vec, k)`
            let first = eval_const_prop(&args[0], store)?;
            let second = eval_const_prop(&args[1], store)?;
            if let (PropertyValue::String(name), PropertyValue::Integer(kv)) = (&first, &second) {
                let (lbl, pr) = store.vector_index.resolve_name(name)?;
                let vec_f = eval_const_prop(&args[2], store)?.to_vector()?;
                let ef = args.get(3).and_then(|m| match eval_const_prop(m, store)? {
                    PropertyValue::Map(map) => match map.get("ef")? {
                        PropertyValue::Integer(i) if *i > 0 => Some(*i as usize),
                        _ => None,
                    },
                    PropertyValue::Integer(i) if i > 0 => Some(i as usize),
                    _ => None,
                });
                (Some(name.clone()), lbl, pr, (*kv).max(0) as usize, vec_f, ef)
            } else if let (PropertyValue::String(lbl), PropertyValue::String(pr)) = (first, second) {
                let vec_f = eval_const_prop(&args[2], store)?.to_vector()?;
                let PropertyValue::Integer(kv) = eval_const_prop(&args[3], store)? else {
                    return None;
                };
                (None, lbl, pr, kv.max(0) as usize, vec_f, None)
            } else {
                return None;
            }
        }
        _ => return None,
    };

    let node_var = call
        .yield_items
        .iter()
        .find(|i| i.name == "node")
        .map(|i| i.alias.clone().unwrap_or_else(|| i.name.clone()))
        .unwrap_or_else(|| "node".to_string());

    Some((idx_name, label, prop, qvec, k, ef, node_var))
}

fn parse_fulltext_call(call: &CallClause, store: &GraphStore) -> Option<(FullTextConstraintSpec, String)> {
    if !call
        .procedure_name
        .eq_ignore_ascii_case("db.index.fulltext.queryNodes")
        || call.arguments.len() < 2
    {
        return None;
    }
    let PropertyValue::String(index_name) = eval_const_prop(&call.arguments[0], store)? else {
        return None;
    };
    let PropertyValue::String(query_text) = eval_const_prop(&call.arguments[1], store)? else {
        return None;
    };
    let limit = call
        .arguments
        .get(2)
        .and_then(|e| match eval_const_prop(e, store)? {
            PropertyValue::Integer(i) if i > 0 => Some(i as usize),
            _ => None,
        })
        .unwrap_or(100);
    let (label, property) = store.fulltext.covers(&index_name)?;
    let node_var = call
        .yield_items
        .iter()
        .find(|i| i.name == "node")
        .map(|i| i.alias.clone().unwrap_or_else(|| i.name.clone()))
        .unwrap_or_else(|| "node".to_string());
    Some((
        FullTextConstraintSpec {
            index_name: Some(index_name),
            label,
            property,
            query_text,
            limit,
        },
        node_var,
    ))
}

fn parse_point_nearest_call(call: &CallClause, store: &GraphStore) -> Option<(SpatialConstraintSpec, String)> {
    if !call
        .procedure_name
        .eq_ignore_ascii_case("db.index.point.nearest")
        || call.arguments.len() != 4
    {
        return None;
    }
    let PropertyValue::String(label) = eval_const_prop(&call.arguments[0], store)? else {
        return None;
    };
    let PropertyValue::String(property) = eval_const_prop(&call.arguments[1], store)? else {
        return None;
    };
    let centre = eval_const_prop(&call.arguments[2], store)?;
    let (cx, cy, geographic) = point_coords(&centre)?;
    let PropertyValue::Integer(kv) = eval_const_prop(&call.arguments[3], store)? else {
        return None;
    };
    let k = kv.max(1) as usize;
    let total = store
        .point_index
        .with(&label, &property, |i| i.len())
        .unwrap_or(100)
        .max(1);
    let frac = ((k as f64) / (total as f64)).clamp(1.0 / total as f64, 1.0).sqrt();
    let region = store
        .point_index
        .with(&label, &property, |i| {
            let b = i.bounds()?;
            let hx = ((b.max_x - b.min_x) * frac * 0.5).max(1e-4);
            let hy = ((b.max_y - b.min_y) * frac * 0.5).max(1e-4);
            Some(Rect {
                min_x: cx - hx,
                min_y: cy - hy,
                max_x: cx + hx,
                max_y: cy + hy,
            })
        })
        .flatten()
        .unwrap_or_else(|| {
            if geographic {
                geographic_box(cx, cy, 10_000.0)
            } else {
                Rect {
                    min_x: cx - 10.0,
                    min_y: cy - 10.0,
                    max_x: cx + 10.0,
                    max_y: cy + 10.0,
                }
            }
        });
    let node_var = call
        .yield_items
        .iter()
        .find(|i| i.name == "node")
        .map(|i| i.alias.clone().unwrap_or_else(|| i.name.clone()))
        .unwrap_or_else(|| "node".to_string());
    Some((
        SpatialConstraintSpec {
            label,
            property,
            region,
            circle: None,
            on_neighbor: false,
        },
        node_var,
    ))
}

fn extract_circle_details(var: &str, pred: &Expression, store: &GraphStore) -> Option<(f64, f64, f64, bool)> {
    let Expression::Binary { left, op, right } = pred else {
        return None;
    };
    let (dist, bound) = match op {
        BinaryOp::Lt | BinaryOp::Le => (left.as_ref(), right.as_ref()),
        BinaryOp::Gt | BinaryOp::Ge => (right.as_ref(), left.as_ref()),
        _ => return None,
    };
    let Expression::Function { name, args, .. } = dist else {
        return None;
    };
    if !(name.eq_ignore_ascii_case("point.distance") || name.eq_ignore_ascii_case("distance"))
        || args.len() != 2
    {
        return None;
    }
    let is_var_prop = |e: &Expression| matches!(e, Expression::Property { variable, .. } if variable == var);
    let centre_expr = if is_var_prop(&args[0]) && !is_var_prop(&args[1]) {
        &args[1]
    } else if is_var_prop(&args[1]) && !is_var_prop(&args[0]) {
        &args[0]
    } else {
        return None;
    };
    let centre_val = eval_const_prop(centre_expr, store)?;
    let (cx, cy, geographic) = point_coords(&centre_val)?;
    let r = match eval_const_prop(bound, store)? {
        PropertyValue::Float(f) => f,
        PropertyValue::Integer(i) => i as f64,
        _ => return None,
    };
    if r.is_nan() || r < 0.0 {
        return None;
    }
    Some((cx, cy, r, geographic))
}

/// Extract a [`CrossParadigmSpec`] from a Cypher [`Query`] when it combines at least
/// **3 distinct paradigms** (`Vector` + at least two of `Graph`, `Spatial`, `FullText`).
pub fn extract_from_cypher_query(query: &Query, store: &GraphStore) -> Option<CrossParadigmSpec> {
    let mut all_calls: Vec<&CallClause> = Vec::new();
    if let Some(c) = &query.call_clause {
        all_calls.push(c);
    }
    let mut all_matches: Vec<&MatchClause> = query.match_clauses.iter().collect();
    let mut all_conjuncts: Vec<Expression> = Vec::new();
    if let Some(w) = &query.where_clause {
        flatten_conjuncts(&w.predicate, &mut all_conjuncts);
    }
    for clause in &query.clauses {
        match clause {
            Clause::Call(c) => all_calls.push(c),
            Clause::Match(m) => all_matches.push(m),
            Clause::Where(w) => flatten_conjuncts(&w.predicate, &mut all_conjuncts),
            _ => {}
        }
    }

    // Require a Vector paradigm call
    let (vec_idx_name, vec_label, vec_prop, qvec, k, ef, vec_var) =
        all_calls.iter().find_map(|c| parse_vector_call(c, store))?;

    // Collect variable labels and graph hop `(vec_var)-[r]->(neighbor_var)` from MATCH clauses
    let mut var_labels: HashMap<String, String> = HashMap::new();
    var_labels.insert(vec_var.clone(), vec_label.clone());
    let mut neighbor_var: Option<String> = None;
    let mut graph_spec: Option<GraphConstraintSpec> = None;

    for mc in &all_matches {
        for path in &mc.pattern.paths {
            if let Some(v) = &path.start.variable {
                if let Some(l) = path.start.labels.first() {
                    var_labels.entry(v.clone()).or_insert_with(|| l.as_str().to_string());
                }
            }
            for seg in &path.segments {
                if let Some(v) = &seg.node.variable {
                    if let Some(l) = seg.node.labels.first() {
                        var_labels.entry(v.clone()).or_insert_with(|| l.as_str().to_string());
                    }
                }
            }
            if let Some(first_seg) = path.segments.first() {
                let start_v = path.start.variable.as_deref();
                let end_v = first_seg.node.variable.as_deref();
                let et = first_seg.edge.types.first().map(|t| t.as_str().to_string());
                if start_v == Some(vec_var.as_str()) {
                    let dir = match first_seg.edge.direction {
                        Direction::Outgoing => ExpandDir::Outgoing,
                        Direction::Incoming => ExpandDir::Incoming,
                        Direction::Both => ExpandDir::Both,
                    };
                    let n_var = end_v.map(str::to_string);
                    let tgt_lbl = first_seg
                        .node
                        .labels
                        .first()
                        .map(|l| l.as_str().to_string())
                        .or_else(|| n_var.as_ref().and_then(|v| var_labels.get(v).cloned()));
                    neighbor_var = n_var;
                    graph_spec = Some(GraphConstraintSpec {
                        source_label: vec_label.clone(),
                        edge_type: et,
                        direction: dir,
                        target_label: tgt_lbl,
                        selective_filter: None,
                    });
                } else if end_v == Some(vec_var.as_str()) {
                    let dir = match first_seg.edge.direction {
                        Direction::Outgoing => ExpandDir::Incoming,
                        Direction::Incoming => ExpandDir::Outgoing,
                        Direction::Both => ExpandDir::Both,
                    };
                    let n_var = start_v.map(str::to_string);
                    let tgt_lbl = path
                        .start
                        .labels
                        .first()
                        .map(|l| l.as_str().to_string())
                        .or_else(|| n_var.as_ref().and_then(|v| var_labels.get(v).cloned()));
                    neighbor_var = n_var;
                    graph_spec = Some(GraphConstraintSpec {
                        source_label: vec_label.clone(),
                        edge_type: et,
                        direction: dir,
                        target_label: tgt_lbl,
                        selective_filter: None,
                    });
                }
            }
        }
    }

    // Even a multi-node / single-node MATCH alongside two other paradigms counts as Graph if present
    if graph_spec.is_none() && !all_matches.is_empty() {
        let has_segments = all_matches
            .iter()
            .any(|m| m.pattern.paths.iter().any(|p| !p.segments.is_empty()));
        if has_segments {
            let first_path = &all_matches[0].pattern.paths[0];
            let seg = &first_path.segments[0];
            graph_spec = Some(GraphConstraintSpec {
                source_label: vec_label.clone(),
                edge_type: seg.edge.types.first().map(|t| t.as_str().to_string()),
                direction: match seg.edge.direction {
                    Direction::Outgoing => ExpandDir::Outgoing,
                    Direction::Incoming => ExpandDir::Incoming,
                    Direction::Both => ExpandDir::Both,
                },
                target_label: seg.node.labels.first().map(|l| l.as_str().to_string()),
                selective_filter: None,
            });
        }
    }

    // Detect Full-Text paradigm (via `db.index.fulltext.queryNodes` or `CONTAINS`)
    let mut fulltext_spec = all_calls
        .iter()
        .find_map(|c| parse_fulltext_call(c, store).map(|(ft, _)| ft));

    // Detect Spatial paradigm (via `db.index.point.nearest` or `point.distance` / `point.withinBBox`)
    let mut spatial_spec = all_calls
        .iter()
        .find_map(|c| parse_point_nearest_call(c, store).map(|(sp, _)| sp));

    let mut candidate_vars = vec![vec_var.clone()];
    if let Some(nv) = &neighbor_var {
        candidate_vars.push(nv.clone());
    }
    for v in var_labels.keys() {
        if !candidate_vars.contains(v) {
            candidate_vars.push(v.clone());
        }
    }

    for conj in &all_conjuncts {
        // Spatial predicate in WHERE
        if spatial_spec.is_none() {
            for v in &candidate_vars {
                if let Some((prop, region)) = spatial_region(v, conj, store) {
                    let on_neighbor = v != &vec_var;
                    let lbl = var_labels
                        .get(v)
                        .cloned()
                        .or_else(|| {
                            store
                                .point_index
                                .listing()
                                .into_iter()
                                .find(|(_, _, p)| p == &prop)
                                .map(|(_, l, _)| l)
                        })
                        .unwrap_or_else(|| vec_label.clone());
                    let circle = extract_circle_details(v, conj, store);
                    spatial_spec = Some(SpatialConstraintSpec {
                        label: lbl,
                        property: prop,
                        region,
                        circle,
                        on_neighbor,
                    });
                    break;
                }
            }
        }

        // Full-text / CONTAINS predicate in WHERE
        if fulltext_spec.is_none() {
            if let Expression::Binary {
                left,
                op: BinaryOp::Contains,
                right,
            } = conj
            {
                if let (
                    Expression::Property { variable, property },
                    Some(PropertyValue::String(text)),
                ) = (left.as_ref(), eval_const_prop(right, store))
                {
                    let lbl = var_labels
                        .get(variable)
                        .cloned()
                        .unwrap_or_else(|| vec_label.clone());
                    let matched_ft_idx = store
                        .fulltext
                        .listing()
                        .into_iter()
                        .find(|(_, l, p)| l == &lbl && p == property)
                        .map(|(name, _, _)| name);
                    fulltext_spec = Some(FullTextConstraintSpec {
                        index_name: matched_ft_idx,
                        label: lbl,
                        property: property.clone(),
                        query_text: text,
                        limit: k.max(100),
                    });
                }
            }
        }

        // Equality filter on primary or neighbor node
        if let Some(gr) = &mut graph_spec {
            if gr.selective_filter.is_none() {
                if let Expression::Binary {
                    left,
                    op: BinaryOp::Eq,
                    right,
                } = conj
                {
                    if let (Expression::Property { variable, property }, Some(val)) =
                        (left.as_ref(), eval_const_prop(right, store))
                    {
                        if variable == &vec_var {
                            gr.selective_filter = Some((false, property.clone(), val));
                        } else if neighbor_var.as_deref() == Some(variable.as_str()) {
                            gr.selective_filter = Some((true, property.clone(), val));
                        }
                    }
                }
            }
        }
    }

    let spec = CrossParadigmSpec {
        vector_index_name: vec_idx_name,
        vector_label: vec_label,
        vector_property: vec_prop,
        query_vector: qvec,
        k,
        ef_search: ef,
        graph: graph_spec,
        spatial: spatial_spec,
        fulltext: fulltext_spec,
    };

    if spec.paradigm_count() >= 3 {
        Some(spec)
    } else {
        None
    }
}

/// Format enumerated cross-paradigm candidate plans for [`super::planner::PlanDiagnostics`].
pub fn build_cross_paradigm_diagnostics(
    spec: &CrossParadigmSpec,
    store: &GraphStore,
    forced_plan: Option<usize>,
) -> ExecutionResult<(super::planner::PlanDiagnostics, usize)> {
    let calibration = ParadigmCostCalibration::for_store(store);
    let plans = enumerate_cross_paradigm_plans(spec, store, &calibration);
    if plans.is_empty() {
        return Err(ExecutionError::PlanningError(
            "No cross-paradigm candidate plans enumerated".to_string(),
        ));
    }
    let pick = match forced_plan {
        Some(0) => {
            return Err(ExecutionError::PlanningError(
                "CYPHER plan=N is 1-based (plan=1 ..)".to_string(),
            ))
        }
        Some(n) if n > plans.len() => {
            return Err(ExecutionError::PlanningError(format!(
                "cannot honour CYPHER plan={n}: this cross-paradigm query has {} candidate plans; \
                 EXPLAIN under CYPHER planner=cost lists them",
                plans.len()
            )))
        }
        Some(n) => n - 1,
        None => 0,
    };

    let candidate_costs: Vec<(String, f64)> = plans
        .iter()
        .map(|p| {
            let summary = format!(
                "Order: {} [est_rows={:.1}, graph={:.0}ns, vec={:.0}ns, spatial={:.0}ns, ft={:.0}ns, conv={:.0}ns]\n{}",
                p.order.name(),
                p.breakdown.estimated_rows,
                p.breakdown.graph_ns,
                p.breakdown.vector_ns,
                p.breakdown.spatial_ns,
                p.breakdown.fulltext_ns,
                p.breakdown.conversion_ns,
                p.root.display_plan(1)
            );
            (summary, p.breakdown.total_ns)
        })
        .collect();

    let count = plans.len();
    let diag = super::planner::PlanDiagnostics {
        candidates_evaluated: count,
        chosen_plan_cost: plans[pick].breakdown.total_ns,
        candidate_costs,
        chosen: pick,
    };
    Ok((diag, count))
}

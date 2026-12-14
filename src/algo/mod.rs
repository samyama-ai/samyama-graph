//! Graph algorithms module
//!
//! Implements analytics algorithms for Phase 7.
//! Algorithms are implemented in `samyama-graph-algorithms` crate.
//! This module provides the integration/adapter layer.

pub mod structural;
pub mod incremental;

use crate::graph::{GraphStore, EdgeType, Label, PropertyValue};
pub use samyama_graph_algorithms::GraphView;
use samyama_graph_algorithms::NodeId as AlgoNodeId;
use std::collections::HashMap;

// Re-export algorithms
pub use samyama_graph_algorithms::{
    page_rank, page_rank_with, PageRankConfig,
    constrained_shortest_path, constrained_shortest_path_search, ConstrainedPath, ConstrainedPathError, ConstrainedSearch,
    min_remediation_cut, CutError, CutNetwork, RemediationCut,
    Progress, NoProgress, Stopped,
    RESIDUAL_TOLERANCE,
    weakly_connected_components, weakly_connected_component_labels, WccResult,
    strongly_connected_components, SccResult,
    bfs, dijkstra, bfs_all_shortest_paths, PathResult,
    edmonds_karp, FlowResult,
    prim_mst, MSTResult,
    count_triangles,
    cdlp, CdlpResult, CdlpConfig,
    local_clustering_coefficient, local_clustering_coefficient_directed, LccResult,
    pca, PcaConfig, PcaResult, PcaSolver,
    temporal_reachability, temporal_shortest_path, symptom_explanation,
    TemporalEdges, Explanation, TemporalPath,
    betweenness_centrality, closeness_centrality, core_number, degree_centrality,
    eigenvector_centrality, harmonic_centrality, ranked,
    predict_links, score_one, LinkScore, PairScore,
    sample_neighbours, Fanout, SampleDirection, SampleError, SampleSpec, SampledEdge,
    ego_network, forest_fire, random_walk_sample, snowball, stratified, StratumAllocation,
    negative_samples, NegativeStrategy,
    articulation_points, bridges, find_cycle, topological_sort, TopoResult,
    average_neighbour_degree, degree_assortativity, diameter, eccentricity, radius, ranked_opt,
    louvain, louvain_with, modularity, with_ids,
    hits, index_of, katz_centrality, personalised_page_rank, ranked_scores, vote_rank,
    all_pairs_hops, bellman_ford, dag_longest_path, transitive_closure, wiener_index,
    biconnected_components, bipartite_sets, dominating_set, global_efficiency,
    greedy_colouring, k_truss, maximal_matching, rich_club_coefficient,
    square_clustering, transitivity,
    constraint, cosine_similarity, effective_size, node_similarity, overlap_coefficient,
    reciprocity,
    a_star, all_shortest_paths, article_rank, random_walk, yens_k_shortest,
    fastrp, node2vec, FastRpConfig, Node2VecConfig,
    assign_groups, entity_leaks, group_leaks, split_names, time_leaks, time_split, GroupLeak,
    ngram_contamination, Contamination, DEFAULT_NGRAM,
};

/// Build a GraphView from the store for algorithm execution
pub fn build_view(
    store: &GraphStore,
    node_label: Option<&str>,
    edge_type: Option<&str>,
    weight_property: Option<&str>,
) -> GraphView {
    match build_view_with(store, node_label, edge_type, weight_property, &NoProgress) {
        Ok(view) => view,
        Err(_) => unreachable!("NoProgress never stops a build"),
    }
}

/// How many nodes' edges are read between two reports to `progress`. A report
/// reads the clock, so not on every node.
const VIEW_PROGRESS_EVERY: usize = 4096;

/// [`build_view`], reporting the nodes whose edges have been read to
/// `progress` and stopping when it answers `false` (ALGO-12, #1693).
///
/// Building the view is often most of an algorithm's time: `algo.pageRank`
/// on 50,000 nodes and 500,000 edges spent about 750 ms here and about 100 ms
/// iterating (debug build). Every algorithm the engine runs goes through it,
/// so this is where a deadline stops all of them, not only those that report
/// their own iterations.
pub fn build_view_with(
    store: &GraphStore,
    node_label: Option<&str>,
    edge_type: Option<&str>,
    weight_property: Option<&str>,
    progress: &dyn Progress,
) -> Result<GraphView, Stopped> {
    build_view_inner(store, node_label, edge_type, weight_property, None, progress).map(|(view, _)| view)
}

/// A view plus edge timestamps aligned with its `out_targets`, for the
/// temporal primitives (ALGO-15).
///
/// `time_property` names an edge property holding an integer or a temporal
/// value; when it is `None`, or an edge does not carry it, the edge's own
/// `created_at` is used. That fallback is what makes the primitives usable on
/// an ordinary graph nobody prepared for them.
///
/// The times **must** be collected in the same pass that builds the CSR.
/// Recovering them afterwards by matching `(source, target)` is wrong wherever
/// two nodes have more than one edge between them -- and a graph of service
/// calls is nothing but parallel edges. The alignment is then checked again by
/// `TemporalEdges::new`, because a silent misalignment answers a different
/// question on every edge and still returns plausible times.
pub fn build_temporal_view(
    store: &GraphStore,
    node_label: Option<&str>,
    edge_type: Option<&str>,
    time_property: Option<&str>,
) -> (GraphView, Vec<i64>) {
    let (view, times) = match build_view_inner(store, node_label, edge_type, None, Some(time_property), &NoProgress) {
        Ok(built) => built,
        Err(_) => unreachable!("NoProgress never stops a build"),
    };
    (view, times.unwrap_or_default())
}

/// One implementation behind both. `time_property` is `Some(None)` to collect
/// times using the `created_at` fallback, and `None` to collect none at all --
/// a second copy of this loop would be a second place for the CSR ordering to
/// drift out of step with what is aligned against it.
fn build_view_inner(
    store: &GraphStore,
    node_label: Option<&str>,
    edge_type: Option<&str>,
    weight_property: Option<&str>,
    time_property: Option<Option<&str>>,
    progress: &dyn Progress,
) -> Result<(GraphView, Option<Vec<i64>>), Stopped> {
    // 1. Collect relevant nodes
    //
    // Sorted by id regardless of source. `get_nodes_by_label` walks a
    // `HashSet<NodeId>` (`label_index`), and `std`'s default hasher is keyed
    // per `HashSet` instance -- so the *same* label on two graphs built the
    // same way, or the same store's index rebuilt, iterates in a different
    // order. Every algorithm below assigns a dense index by position in this
    // vector, and several of them (FastRP, node2vec, PCA) seed per-index
    // randomness from that position -- so an unsorted vector made "same seed,
    // same graph" produce a different embedding depending on which HashSet
    // iteration order happened to come back, which is exactly the
    // determinism ML-06 asks for and silently broke whenever a label filter
    // was used. `all_nodes()` is already id-ordered (a flattened `Vec`), so
    // this sort is a no-op there and only pays for itself on the label path.
    let mut nodes: Vec<AlgoNodeId> = if let Some(label_str) = node_label {
        let label = Label::new(label_str);
        store.get_nodes_by_label(&label)
            .iter()
            .map(|n| n.id.as_u64())
            .collect()
    } else {
        store.all_nodes()
            .iter()
            .map(|n| n.id.as_u64())
            .collect()
    };
    nodes.sort_unstable();

    // 2. Build index mappings
    let mut index_to_node = Vec::with_capacity(nodes.len());
    let mut node_to_index = HashMap::with_capacity(nodes.len());

    for (idx, &node_id) in nodes.iter().enumerate() {
        index_to_node.push(node_id);
        node_to_index.insert(node_id, idx);
    }

    let node_count = index_to_node.len();

    // 3. Build adjacency lists (Intermediate step)
    let filter_edge_type = edge_type.map(EdgeType::new);

    // Temp storage
    let mut temp_outgoing: Vec<Vec<usize>> = vec![Vec::new(); node_count];
    let mut temp_incoming: Vec<Vec<usize>> = vec![Vec::new(); node_count];
    let mut temp_weights: Option<Vec<Vec<f64>>> = if weight_property.is_some() {
        Some(vec![Vec::new(); node_count])
    } else {
        None
    };
    let mut temp_times: Option<Vec<Vec<i64>>> = time_property.map(|_| vec![Vec::new(); node_count]);

    for (u_idx, &u_id) in index_to_node.iter().enumerate() {
        if u_idx % VIEW_PROGRESS_EVERY == 0 && !progress.step(u_idx, node_count) {
            return Err(Stopped { done: u_idx, total: node_count });
        }
        let u_node_id = crate::graph::NodeId::new(u_id);
        let edges = store.get_outgoing_edges(u_node_id);
        
        for edge in edges {
            // Apply edge filter if present
            if let Some(ref et) = filter_edge_type {
                if edge.edge_type != *et {
                    continue;
                }
            }

            // If target is in our subgraph, add the connection
            if let Some(&v_idx) = node_to_index.get(&edge.target.as_u64()) {
                temp_outgoing[u_idx].push(v_idx);
                temp_incoming[v_idx].push(u_idx);

                // Handle weights
                if let Some(ref mut w_vec) = temp_weights {
                    let prop_name = weight_property.unwrap();
                    let w = match edge.get_property(prop_name) {
                        Some(PropertyValue::Integer(i)) => *i as f64,
                        Some(PropertyValue::Float(f)) => *f,
                        _ => 1.0, 
                    };
                    w_vec[u_idx].push(w);
                }

                // Pushed inside the same `if let Some(v_idx)` as the target,
                // so an edge leaving the subgraph contributes to neither and
                // the two arrays stay the same length.
                if let Some(ref mut t_vec) = temp_times {
                    t_vec[u_idx].push(edge_time(&edge, time_property.flatten()));
                }
            }
        }
    }

    // 4. Convert to CSR
    let mut out_offsets = Vec::with_capacity(node_count + 1);
    let mut out_targets = Vec::new();
    let mut in_offsets = Vec::with_capacity(node_count + 1);
    let mut in_sources = Vec::new();
    let mut weights = if temp_weights.is_some() { Some(Vec::new()) } else { None };
    let mut times: Option<Vec<i64>> = if temp_times.is_some() { Some(Vec::new()) } else { None };

    // Flatten Outgoing
    out_offsets.push(0);
    for (i, neighbors) in temp_outgoing.into_iter().enumerate() {
        out_targets.extend(neighbors);
        out_offsets.push(out_targets.len());
        
        if let Some(ref mut w_flat) = weights {
            if let Some(w_row) = temp_weights.as_mut().map(|w| &mut w[i]) {
                w_flat.extend(w_row.iter());
            }
        }
        // Flattened in the same loop and the same node order as the targets,
        // which is what the alignment means.
        if let Some(ref mut t_flat) = times {
            if let Some(t_row) = temp_times.as_mut().map(|t| &mut t[i]) {
                t_flat.extend(t_row.iter());
            }
        }
    }

    // Flatten Incoming
    in_offsets.push(0);
    for sources in temp_incoming {
        in_sources.extend(sources);
        in_offsets.push(in_sources.len());
    }

    Ok((
        GraphView {
            node_count,
            index_to_node,
            node_to_index,
            out_offsets,
            out_targets,
            in_offsets,
            in_sources,
            weights,
        },
        times,
    ))
}

/// The time an edge fired: a named property if it has one, else `created_at`.
///
/// A temporal value is read as its own instant rather than coerced through a
/// float, so a `DateTime` and an integer epoch sort together.
fn edge_time(edge: &crate::graph::Edge, property: Option<&str>) -> i64 {
    if let Some(name) = property {
        match edge.get_property(name) {
            Some(PropertyValue::Integer(i)) => return *i,
            Some(PropertyValue::DateTime(ms)) => return *ms,
            Some(PropertyValue::LocalDateTime { secs, .. }) => return *secs,
            Some(PropertyValue::ZonedDateTime { secs, .. }) => return *secs,
            Some(PropertyValue::Date(days)) => return days.saturating_mul(86_400),
            Some(PropertyValue::Float(f)) => return *f as i64,
            // A property that is present but not a time is not silently
            // treated as zero -- zero is a real instant, and using it would
            // place the edge at the epoch and quietly change every answer.
            // Falling back to `created_at` is the honest reading of "this
            // edge has no usable timestamp".
            _ => {}
        }
    }
    edge.created_at
}
#[cfg(test)] #[path = "algo_cov_tests.rs"] mod cov_tests;

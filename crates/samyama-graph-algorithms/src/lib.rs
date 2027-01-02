pub mod common;
pub mod constrained_path;
pub mod remediation_cut;
pub mod or_templates;
pub mod cpu_fallback;
#[cfg(feature = "gpu")]
pub mod gpu_dispatch;
#[cfg(test)]
mod gpu_parity_coverage;
#[cfg(all(test, feature = "gpu"))]
mod gpu_parity_tests;
pub mod pagerank;
pub mod guided_path;
pub mod spatial_louvain;
pub mod incremental;
pub mod frontier;
pub mod graphrag;
pub mod progress;
pub mod community;
pub mod pathfinding;
pub mod paths_extra;
pub mod structure_extra;
pub mod similarity_extra;
pub mod flow;
pub mod mst;
pub mod topology;
pub mod cdlp;
pub mod lcc;
pub mod pca;
pub mod gsp;
pub mod centrality;
pub mod centrality_extra;
pub mod link_prediction;
pub mod neighbour_sampling;
pub mod ctdg_sampler;
pub mod subgraph_sampling;
pub mod negative_sampling;
pub mod community_detect;
mod undirected;
pub mod betweenness_sampled;
pub mod metrics;
pub mod pathfinding_extra;
pub mod td_routing;
pub mod traversal;
pub mod temporal;
pub mod cascade;
pub mod embeddings;
pub mod split;
pub mod contamination;

pub use common::{GraphView, NodeId};
pub use remediation_cut::{min_remediation_cut, CutError, CutNetwork, RemediationCut};
pub use constrained_path::{
    constrained_shortest_path, constrained_shortest_path_search, ConstrainedPath, ConstrainedPathError, ConstrainedSearch,
};
pub use pagerank::{page_rank, page_rank_with, PageRankConfig};
pub use progress::{NoProgress, Progress, Stopped};
pub use guided_path::{guided_shortest_path, GuidedPath};
pub use spatial_louvain::{spatial_louvain, spatial_modularity, SpatialCommunities, SpatialError};
pub use incremental::{
    IncrementalDegree, IncrementalPageRank, IncrementalPageRankError, IncrementalWcc, RESIDUAL_TOLERANCE,
};
pub use community::{weakly_connected_components, weakly_connected_component_labels, WccResult, strongly_connected_components, SccResult};
pub use pathfinding::{bfs, dijkstra, bfs_all_shortest_paths, PathResult};
pub use flow::{edmonds_karp, FlowResult};
pub use mst::{prim_mst, MSTResult};
pub use topology::count_triangles;
pub use cdlp::{cdlp, CdlpResult, CdlpConfig};
pub use lcc::{
    local_clustering_coefficient, local_clustering_coefficient_directed,
    local_clustering_coefficient_with, DirectedLcc, LccResult,
};
pub use pca::{pca, PcaConfig, PcaResult, PcaSolver};
pub use centrality::{
    betweenness_centrality, closeness_centrality, core_number, degree_centrality,
    eigenvector_centrality, harmonic_centrality, ranked, Scores,
};
pub use betweenness_sampled::{
    betweenness_centrality_sampled, betweenness_centrality_sampled_with, betweenness_sources,
    BetweennessSources,
};
pub use link_prediction::{predict_links, score_one, LinkScore, PairScore};
pub use neighbour_sampling::{
    sample_neighbours, Direction as SampleDirection, Fanout, SampleError, SampleSpec, SampledEdge,
};
pub use subgraph_sampling::{
    ego_network, forest_fire, random_walk_sample, snowball, stratified, Allocation as StratumAllocation,
};
pub use negative_sampling::{negative_samples, NegativeStrategy};
pub use similarity_extra::{
    constraint, cosine_similarity, effective_size, node_similarity, overlap_coefficient,
    reciprocity,
};
pub use structure_extra::{
    biconnected_components, global_efficiency, rich_club_coefficient, square_clustering,
    bipartite_sets, dominating_set, greedy_colouring, k_truss, maximal_matching,
    transitivity, undirected_degree,
};
pub use paths_extra::{
    all_pairs_hops, bellman_ford, dag_longest_path, transitive_closure, wiener_index,
};
pub use centrality_extra::{
    hits, index_of, katz_centrality, personalised_page_rank, ranked_scores, vote_rank,
};
pub use community_detect::{
    louvain, louvain_with, modularity, with_ids, Communities,
};
pub use pathfinding_extra::{
    a_star, all_shortest_paths, article_rank, random_walk, yens_k_shortest,
};
pub use metrics::{
    average_neighbour_degree, degree_assortativity, diameter, eccentricity, radius,
    ranked_opt,
};
pub use traversal::{
    articulation_points, bridges, find_cycle, topological_sort, TopoResult,
};
pub use temporal::{
    earliest_arrival, propagation_ranking, symptom_explanation, temporal_reachability,
    temporal_shortest_path, ArrivalTimes, Explanation, TemporalEdges, TemporalError,
    TemporalPath,
};
pub use embeddings::{fastrp, node2vec, FastRpConfig, Node2VecConfig};

#[cfg(test)]
#[path = "lib_cov_tests.rs"]
mod cov_tests;
pub use contamination::{ngram_contamination, tokenize, Contamination, DEFAULT_NGRAM};
pub use split::{assign_groups, entity_leaks, group_leaks, split_names, time_leaks, time_split, GroupLeak};
#[cfg(test)]
mod frontier_parity_tests;

//! The billion-edge benchmark's own logic, on graphs small enough for CI
//! (ALGO-07, #1685).
//!
//! `benches/algorithm_scale_benchmark.rs` decides whether a run counts as
//! evidence. The graph it makes, the budgets it holds a run to and the checks
//! it puts a result through are in `benches/algorithm_scale_common` and are
//! tested here, together with the document that publishes the budgets. Nothing
//! here times anything.

#[path = "../benches/algorithm_scale_common/mod.rs"]
mod algorithm_scale_common;

use algorithm_scale_common::*;
use samyama_graph_algorithms::{
    betweenness_centrality_sampled, louvain, modularity, page_rank, weakly_connected_component_labels,
    PageRankConfig,
};
use std::collections::HashSet;

const DOC: &str = include_str!("../docs/ALGORITHM-SCALE.md");

// ------------------------------------------------------------------- graph

#[test]
fn the_graph_holds_exactly_the_edges_generated_both_ways_round() {
    let (scale, edges) = (8, 5_000);
    let g = build_graph(scale, edges, 1);
    assert_eq!((g.node_count, g.edge_count(), g.in_sources.len()), (256, edges, edges));

    let mut want: Vec<_> = (0..edges).map(|i| edge(i, scale, 1)).collect();
    want.sort_unstable();
    let out: Vec<_> = (0..256).flat_map(|u| g.successors(u).iter().map(move |&v| (u, v))).collect();
    assert_eq!(out, want);
    let mut incoming: Vec<_> = (0..256).flat_map(|v| g.predecessors(v).iter().map(move |&u| (u, v))).collect();
    incoming.sort_unstable();
    assert_eq!(incoming, want);
}

#[test]
fn the_same_seed_gives_the_same_graph_at_any_thread_count() {
    let build = |threads| {
        let pool = rayon::ThreadPoolBuilder::new().num_threads(threads).build().unwrap();
        pool.install(|| build_graph(12, 40_000, 7))
    };
    let (one, many) = (build(1), build(8));
    assert_eq!(one.out_targets, many.out_targets);
    assert_eq!(one.in_sources, many.in_sources);
    assert_ne!(one.out_targets, build_graph(12, 40_000, 8).out_targets, "the seed changes it");
}

#[test]
fn the_graph_has_hubs_and_they_are_not_the_lowest_numbers() {
    let g = build_graph(14, 200_000, 1685);
    let mut by_degree: Vec<usize> = (0..g.node_count).collect();
    by_degree.sort_by_key(|&u| std::cmp::Reverse(g.out_degree(u)));
    let top = &by_degree[..g.node_count / 100];
    let share = top.iter().map(|&u| g.out_degree(u)).sum::<usize>() as f64 / g.edge_count() as f64;
    assert!(share > 0.10, "the busiest 1% of nodes hold {share:.3} of the edges");
    let low = top.iter().filter(|&&u| u < g.node_count / 2).count() as f64 / top.len() as f64;
    assert!((0.3..0.7).contains(&low), "{low:.2} of the hubs are in the lower half");
}

#[test]
fn node_numbers_are_shuffled_one_to_one() {
    // Every corner of the generator's square, so every node, is reachable
    // only if the shuffle never sends two nodes to one number.
    for scale in [1, 2, 3, 7, 10] {
        let seen: HashSet<_> = (0..1usize << scale).map(|x| shuffled(x, scale)).collect();
        assert_eq!(seen.len(), 1 << scale, "scale {scale}");
    }
}

// ------------------------------------------------------------------ memory

#[test]
fn the_graph_estimate_covers_what_the_graph_holds_without_overshooting() {
    for (scale, edges) in [(10, 50_000), (14, 300_000), (15, 40_000)] {
        let held = build_graph(scale, edges, 1).heap_bytes() as f64;
        let estimate = graph_bytes(1 << scale, edges) as f64;
        assert!((held * 0.99..held * 1.35).contains(&estimate), "scale {scale}: {estimate} for {held}");
    }
}

// ------------------------------------------------------------------- checks

#[test]
fn all_four_algorithms_pass_their_checks() {
    let g = build_graph(12, 60_000, 1685);
    let n = g.node_count;
    let scores = page_rank(&g, PageRankConfig { tolerance: 0.0, ..Default::default() });
    check_pagerank(n, &scores).unwrap();
    check_wcc(&g, &weakly_connected_component_labels(&g)).unwrap();
    let communities = louvain(&g, LOUVAIN_PASSES);
    check_louvain(n, &communities, modularity(&g, &communities)).unwrap();
    let scores = betweenness_centrality_sampled(&g, true, BETWEENNESS_SOURCES, BETWEENNESS_SEED);
    check_betweenness(n, &scores).unwrap();
}

#[test]
fn a_wrong_answer_fails_its_check() {
    let g = build_graph(10, 8_000, 3);
    let n = g.node_count;

    let mut scores = page_rank(&g, PageRankConfig::default());
    *scores.get_mut(&5).unwrap() += 0.01;
    assert!(check_pagerank(n, &scores).unwrap_err().contains("sum to"));
    scores.insert(5, f64::NAN);
    assert!(check_pagerank(n, &scores).unwrap_err().contains("NaN"));
    scores.remove(&5);
    assert!(check_pagerank(n, &scores).is_err());

    // A member of the largest component moved out of it, then every node alone.
    let mut labels = weakly_connected_component_labels(&g);
    let moved = (1..n).rev().find(|&u| labels[u] != u && g.out_degree(u) > 0).unwrap();
    labels[moved] = moved;
    assert!(check_wcc(&g, &labels).is_err());
    assert!(check_wcc(&g, &(0..n).collect::<Vec<_>>()).is_err());
    assert!(check_wcc(&g, &labels[1..]).is_err());

    let alone: Vec<usize> = (0..n).collect();
    assert!(check_louvain(n, &alone, modularity(&g, &alone)).is_err());
    assert!(check_louvain(n, &alone, None).is_err());

    assert!(check_betweenness(3, &[0.0, 0.0, 0.0]).is_err());
    assert!(check_betweenness(3, &[0.1, f64::INFINITY, 0.0]).is_err());
    assert!(check_betweenness(3, &[0.1, 0.2]).is_err());
}

#[test]
fn only_a_full_size_run_is_evidence() {
    assert_eq!(Verdict::of(TARGET_EDGES, 10.0, 60.0, true), Verdict::Met);
    assert_eq!(Verdict::of(TARGET_EDGES, 60.1, 60.0, true), Verdict::NotMet);
    assert_eq!(Verdict::of(TARGET_EDGES, 10.0, 60.0, false), Verdict::NotMet);
    assert_eq!(Verdict::of(TARGET_EDGES - 1, 0.1, 60.0, true), Verdict::NotEvidence);
}

// ----------------------------------------------------------------- document

#[test]
fn the_published_budgets_are_the_ones_the_benchmark_enforces() {
    let table = DOC
        .split("<!-- budgets:start -->")
        .nth(1)
        .and_then(|rest| rest.split("<!-- budgets:end -->").next())
        .expect("docs/ALGORITHM-SCALE.md has a budgets table");
    let published: Vec<(String, f64)> = table
        .lines()
        .filter(|l| l.starts_with("| `"))
        .map(|l| {
            let cells: Vec<&str> = l.split('|').map(str::trim).collect();
            let seconds = cells[3].trim_end_matches(" s").replace(',', "");
            (cells[1].trim_matches('`').to_string(), seconds.parse().expect("a budget in seconds"))
        })
        .collect();
    let enforced: Vec<(String, f64)> = BUDGETS.iter().map(|b| (b.algorithm.to_string(), b.seconds)).collect();
    assert_eq!(published, enforced);
    assert!(DOC.contains(&format!("{BETWEENNESS_SOURCES} sources")), "the sample size is part of the budget");
}

//! Integration & Regret Benchmark Tests for Cross-Paradigm Operator Algebra
//! and Calibrated Cost Comparability (NDS-07 / NDS-12, #2586).

use std::collections::HashMap;

use samyama::graph::{GraphStore, Label, NodeId, PropertyValue};
use samyama::index::point::geographic_box;
use samyama::query::executor::cross_paradigm::{
    enumerate_cross_paradigm_plans, execute_cross_paradigm_order, measure_plan_regret,
    CrossParadigmOrder, CrossParadigmSpec, DataParadigm, ExpandDir, FullTextConstraintSpec,
    GraphConstraintSpec, ParadigmCostCalibration, SpatialConstraintSpec, VectorFilterMode,
};
use samyama::query::QueryEngine;
use samyama::vector::index::Quantization;
use samyama::vector::{DistanceMetric, HnswParams};

fn make_geo_point(lon: f64, lat: f64) -> PropertyValue {
    let mut m = HashMap::new();
    m.insert("longitude".to_string(), PropertyValue::Float(lon));
    m.insert("latitude".to_string(), PropertyValue::Float(lat));
    m.insert("crs".to_string(), PropertyValue::String("wgs-84".to_string()));
    PropertyValue::Map(Box::new(m))
}

fn deterministic_unit_vec(seed: u64, dim: usize) -> Vec<f32> {
    let mut state = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
    let mut v = Vec::with_capacity(dim);
    let mut norm_sq = 0.0_f32;
    for _ in 0..dim {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let x = (((state >> 33) as f32) / ((1u64 << 31) as f32)) * 2.0 - 1.0;
        norm_sq += x * x;
        v.push(x);
    }
    let norm = norm_sq.sqrt().max(1e-6);
    for x in &mut v {
        *x /= norm;
    }
    v
}

/// Build a 4-paradigm scholarly knowledge graph:
/// - `num_papers` `:Paper` nodes with `dim`-D HNSW embeddings (`paper_emb`),
///   BM25 full-text abstracts (`paper_ft`) covering 4 orders of magnitude in term frequency,
///   and selective `topic_id` property index.
/// - `num_authors` `:Author` nodes distributed geographically with R-tree point index (`author_loc`)
///   and selective `tier` property index.
/// - `:CO_AUTHOR` edges linking each `:Paper` to 2 `:Author` nodes.
fn build_four_paradigm_corpus(num_papers: usize, num_authors: usize, dim: usize) -> (GraphStore, Vec<NodeId>) {
    let mut store = GraphStore::new();
    store
        .vector_index
        .create_index_with_params(
            Some("paper_emb"),
            "Paper",
            "embedding",
            dim,
            DistanceMetric::Cosine,
            Quantization::None,
            HnswParams {
                m: 16,
                ef_construction: 64,
                ef: Some(48),
            },
        )
        .expect("create vector index");
    store.create_fulltext_index("paper_ft", "Paper", "abstract");
    store.create_point_index("author_loc", "Author", "loc");
    store.create_property_index(&Label::new("Author"), "tier");
    store.create_property_index(&Label::new("Paper"), "topic_id");

    let mut authors = Vec::with_capacity(num_authors);
    let side = (num_authors as f64).sqrt().ceil().max(1.0) as usize;
    for a in 0..num_authors {
        let aid = store.create_node("Author");
        // Spread uniformly over lon [70.0 .. 90.0], lat [10.0 .. 30.0] (~2,200 km x 2,200 km box)
        let gx = (a % side) as f64 / (side as f64);
        let gy = (a / side) as f64 / (side as f64);
        let lon = 70.0 + gx * 20.0;
        let lat = 10.0 + gy * 20.0;
        store
            .set_node_property("default", aid, "loc", make_geo_point(lon, lat))
            .expect("set loc");
        store
            .set_node_property("default", aid, "tier", PropertyValue::Integer((a % 250) as i64))
            .expect("set tier");
        authors.push(aid);
    }

    let mut papers = Vec::with_capacity(num_papers);
    for i in 0..num_papers {
        let pid = store.create_node("Paper");
        let emb = deterministic_unit_vec(10_000 + i as u64, dim);
        store
            .set_node_property("default", pid, "embedding", PropertyValue::Vector(emb.clone()))
            .expect("set embedding");
        store
            .vector_index
            .add_vector("Paper", "embedding", pid, &emb)
            .expect("index vector");

        // Multi-scale Zipfian terms spanning ~10^-4 to 10^0 selectivity:
        let mut words = vec!["research", "system", "model"];
        if i % 2 == 0 {
            words.push("distributed"); // s = 0.50
        }
        if i % 8 == 0 {
            words.push("spatiotemporal"); // s = 0.125 (above HNSW cliff s_c = 0.052)
        }
        if i % 20 == 0 {
            words.push("hypergraph"); // s = 0.05 (near HNSW cliff)
        }
        if i % 125 == 0 {
            words.push("leptospirosis"); // s = 0.008
        }
        if i == 7 || i == num_papers / 2 {
            words.push("quasicrystal"); // s ~ 0.0008 (ultra-rare)
        }
        let abstract_text = words.join(" ");
        store
            .set_node_property("default", pid, "abstract", PropertyValue::String(abstract_text))
            .expect("set abstract");
        store
            .set_node_property("default", pid, "topic_id", PropertyValue::Integer((i % 500) as i64))
            .expect("set topic_id");

        let a1 = authors[i % num_authors];
        let a2 = authors[(i * 7 + 3) % num_authors];
        store.create_edge(pid, a1, "CO_AUTHOR").expect("edge 1");
        if a2 != a1 {
            store.create_edge(pid, a2, "CO_AUTHOR").expect("edge 2");
        }
        papers.push(pid);
    }

    (store, papers)
}

#[test]
fn paradigm_algebra_percolation_cliff_and_conversion_boundaries() {
    let (store, _) = build_four_paradigm_corpus(400, 100, 16);
    let cal = ParadigmCostCalibration::for_store(&store);

    // M = 16 -> percolation cliff s_c = 0.83 / 16 = 0.051875
    let cliff = ParadigmCostCalibration::percolation_cliff(16);
    assert!((cliff - 0.051875).abs() < 1e-6);

    // Below percolation cliff (s = 0.005 < 0.051875): PreExact wins cleanly
    let below = cal.choose_vector_filter_mode(100_000, 64, 10, 64, 16, 0.005);
    assert_eq!(below, VectorFilterMode::PreExact);

    // Moderately above percolation cliff (s = 0.10 >= 0.051875 on N = 100k): InFilter single-pass beam walk wins
    let mid = cal.choose_vector_filter_mode(100_000, 64, 10, 64, 16, 0.10);
    assert_eq!(
        mid,
        VectorFilterMode::InFilter,
        "expected InFilter HNSW walk above percolation cliff, got {mid:?}"
    );

    // High selectivity (s = 0.80): PostWiden wins
    let high = cal.choose_vector_filter_mode(100_000, 64, 10, 64, 16, 0.80);
    assert_eq!(high, VectorFilterMode::PostWiden);

    // Verify a 4-paradigm spec enumerates all 5 paradigm execution orders and tags every paradigm
    let center = (75.0, 15.0);
    let radius_m = 250_000.0;
    let spec = CrossParadigmSpec {
        vector_index_name: Some("paper_emb".to_string()),
        vector_label: "Paper".to_string(),
        vector_property: "embedding".to_string(),
        query_vector: deterministic_unit_vec(999, 16),
        k: 5,
        ef_search: Some(48),
        graph: Some(GraphConstraintSpec {
            source_label: "Paper".to_string(),
            edge_type: Some("CO_AUTHOR".to_string()),
            direction: ExpandDir::Outgoing,
            target_label: Some("Author".to_string()),
            selective_filter: None,
        }),
        spatial: Some(SpatialConstraintSpec {
            label: "Author".to_string(),
            property: "loc".to_string(),
            region: geographic_box(center.0, center.1, radius_m),
            circle: Some((center.0, center.1, radius_m, true)),
            on_neighbor: true,
        }),
        fulltext: Some(FullTextConstraintSpec {
            index_name: Some("paper_ft".to_string()),
            label: "Paper".to_string(),
            property: "abstract".to_string(),
            query_text: "spatiotemporal".to_string(),
            limit: 100,
        }),
    };

    let plans = enumerate_cross_paradigm_plans(&spec, &store, &cal);
    assert_eq!(plans.len(), 5, "4-paradigm query should enumerate all 5 cross-paradigm orders");

    let bitset_plan = plans
        .iter()
        .find(|p| p.order == CrossParadigmOrder::BitsetIntersectionInFilter)
        .expect("bitset intersection plan present");
    let used = bitset_plan.root.paradigms_used();
    assert!(used.contains(&DataParadigm::Graph));
    assert!(used.contains(&DataParadigm::Vector));
    assert!(used.contains(&DataParadigm::Spatial));
    assert!(used.contains(&DataParadigm::FullText));
    assert!(used.contains(&DataParadigm::Conversion));
}

/// The operator names of the tree at the top of an EXPLAIN, or of a PROFILE.
fn plan_text(engine: &QueryEngine, store: &GraphStore, cypher: &str) -> String {
    let out = engine.execute(cypher, store).unwrap_or_else(|e| panic!("{cypher}: {e}"));
    match out.records[0].get("plan") {
        Some(samyama::query::Value::Property(PropertyValue::String(s))) => s.clone(),
        other => panic!("no plan text: {other:?}"),
    }
}

/// The plan EXPLAIN draws, without its row and cost estimates.
fn operator_tree(explain: &str) -> String {
    explain.split("\n---").next().unwrap_or_default().to_string()
}

const Q3: &str = "CALL db.index.vector.queryNodes('paper_emb', 5, [0.5, 0.2, -0.1, 0.4, 0.3, -0.2, 0.1, 0.6]) \
     YIELD node, score \
     MATCH (node)-[:CO_AUTHOR]->(a:Author) \
     WHERE point.distance(a.loc, point({latitude: 15.0, longitude: 75.0})) < 300000 \
     RETURN node, score";
const Q4: &str = "CALL db.index.vector.queryNodes('paper_emb', 5, [0.5, 0.2, -0.1, 0.4, 0.3, -0.2, 0.1, 0.6]) \
     YIELD node, score \
     MATCH (node)-[:CO_AUTHOR]->(a:Author) \
     WHERE point.distance(a.loc, point({latitude: 15.0, longitude: 75.0})) < 300000 \
       AND node.abstract CONTAINS 'spatiotemporal' \
     RETURN DISTINCT node";

#[test]
fn cypher_planner_cost_explain_prices_three_and_four_paradigm_orders() {
    let (store, _) = build_four_paradigm_corpus(300, 100, 8);
    let engine = QueryEngine::new();
    for (q, orders) in [(Q3, 4), (Q4, 5)] {
        let text = plan_text(&engine, &store, &format!("CYPHER planner=cost EXPLAIN {q}"));
        let section = text
            .split("--- Cross-paradigm cost model (advisory) ---")
            .nth(1)
            .unwrap_or_else(|| panic!("no cross-paradigm section in:\n{text}"));
        assert!(section.contains(&format!("Orders priced: {orders}")), "{section}");
        assert!(section.contains("BitsetMaskSeed") || section.contains("CandidateSetProbe"), "{section}");
        assert!(section.contains("not run"), "says the orders are not what runs:\n{section}");
        assert!(!operator_tree(&text).contains("estimated rows=?"), "{text}");

        // Only where the cost planner was asked for.
        let plain = plan_text(&engine, &store, &format!("EXPLAIN {q}"));
        assert!(!plain.contains("Cross-paradigm"), "{plain}");
    }
}

/// `plan=N` runs the N-th plan EXPLAIN offers or is refused; it never runs
/// another one under that number. The offered count is the count of *different*
/// operator trees, so a harness comparing them is not comparing one with itself.
#[test]
fn forced_plan_numbers_are_the_plans_that_run() {
    let (store, _) = build_four_paradigm_corpus(300, 100, 8);
    let engine = QueryEngine::new();
    for q in [Q3, Q4] {
        let text = plan_text(&engine, &store, &format!("CYPHER planner=cost EXPLAIN {q}"));
        let offered: usize = text
            .split("Forceable plans: ")
            .nth(1)
            .and_then(|t| t.split(|c: char| !c.is_ascii_digit()).next())
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("no forceable count in:\n{text}"));
        assert!(offered >= 1);

        let mut trees = std::collections::BTreeSet::new();
        let mut rows = std::collections::BTreeSet::new();
        for n in 1..=offered {
            let forced = plan_text(&engine, &store, &format!("CYPHER planner=cost plan={n} EXPLAIN {q}"));
            assert!(trees.insert(operator_tree(&forced)), "plan={n} repeats another plan:\n{forced}");
            rows.insert(
                engine.execute(&format!("CYPHER planner=cost plan={n} {q}"), &store).unwrap().records.len(),
            );
        }
        assert_eq!(rows.len(), 1, "every plan answers the same query: {rows:?}");

        let past = format!("CYPHER planner=cost plan={} {q}", offered + 1);
        let err = engine.execute(&past, &store).expect_err("a plan past the offered range");
        assert!(err.to_string().contains("plan="), "names the option: {err}");
    }
}

#[test]
fn all_five_cross_paradigm_orders_produce_equivalent_topk_results() {
    let (store, _) = build_four_paradigm_corpus(600, 144, 16);
    let center = (78.0, 18.0);
    let radius_m = 450_000.0;
    let spec = CrossParadigmSpec {
        vector_index_name: Some("paper_emb".to_string()),
        vector_label: "Paper".to_string(),
        vector_property: "embedding".to_string(),
        query_vector: deterministic_unit_vec(42, 16),
        k: 5,
        ef_search: Some(128),
        graph: Some(GraphConstraintSpec {
            source_label: "Paper".to_string(),
            edge_type: Some("CO_AUTHOR".to_string()),
            direction: ExpandDir::Outgoing,
            target_label: Some("Author".to_string()),
            selective_filter: None,
        }),
        spatial: Some(SpatialConstraintSpec {
            label: "Author".to_string(),
            property: "loc".to_string(),
            region: geographic_box(center.0, center.1, radius_m),
            circle: Some((center.0, center.1, radius_m, true)),
            on_neighbor: true,
        }),
        fulltext: Some(FullTextConstraintSpec {
            index_name: Some("paper_ft".to_string()),
            label: "Paper".to_string(),
            property: "abstract".to_string(),
            query_text: "spatiotemporal".to_string(),
            limit: 200,
        }),
    };

    // Exact candidate-probe orders must agree 100% bit-for-bit on the top-k NodeIds
    let sp_res = execute_cross_paradigm_order(&spec, CrossParadigmOrder::SpatialFirstCandidateProbe, &store)
        .expect("spatial-first");
    let ft_res = execute_cross_paradigm_order(&spec, CrossParadigmOrder::FullTextFirstCandidateProbe, &store)
        .expect("fulltext-first");
    let gr_res = execute_cross_paradigm_order(&spec, CrossParadigmOrder::GraphFirstCandidateProbe, &store)
        .expect("graph-first");
    assert!(!sp_res.is_empty(), "query should return matching top-k papers");

    let sp_ids: Vec<NodeId> = sp_res.iter().map(|(id, _)| *id).collect();
    let ft_ids: Vec<NodeId> = ft_res.iter().map(|(id, _)| *id).collect();
    let gr_ids: Vec<NodeId> = gr_res.iter().map(|(id, _)| *id).collect();
    assert_eq!(sp_ids, ft_ids, "SpatialFirst vs FullTextFirst mismatch");
    assert_eq!(sp_ids, gr_ids, "SpatialFirst vs GraphFirst mismatch");

    // HNSW ANN orders (VectorFirst & BitsetIntersectionInFilter) at ef=128 should achieve >= 80% recall@5 against exact
    let vec_res = execute_cross_paradigm_order(&spec, CrossParadigmOrder::VectorFirstPostFilter, &store)
        .expect("vector-first");
    let bit_res = execute_cross_paradigm_order(&spec, CrossParadigmOrder::BitsetIntersectionInFilter, &store)
        .expect("bitset-in-filter");
    let recall_vec = vec_res.iter().filter(|(id, _)| sp_ids.contains(id)).count();
    let recall_bit = bit_res.iter().filter(|(id, _)| sp_ids.contains(id)).count();
    assert!(
        recall_vec * 5 >= sp_ids.len() * 4,
        "VectorFirst recall too low: {recall_vec}/{}",
        sp_ids.len()
    );
    assert!(
        recall_bit * 5 >= sp_ids.len() * 4,
        "BitsetInFilter recall too low: {recall_bit}/{}",
        sp_ids.len()
    );
}

#[test]
fn calibrated_cost_model_achieves_under_2x_median_regret_across_4_orders_of_magnitude() {
    // 2,500 papers (32-D embeddings + Zipfian BM25 index) & 900 authors (30x30 geographic grid)
    // Selectivities span ~4e-4 (1-2 nodes out of 2,500) up to ~0.95 (4 orders of magnitude).
    let (store, _) = build_four_paradigm_corpus(2_500, 900, 32);
    let cal = ParadigmCostCalibration::for_store(&store);
    let qvec = deterministic_unit_vec(2026, 32);

    let make_spec = |radius_m: f64, ft_term: &str, author_tier: Option<i64>| CrossParadigmSpec {
        vector_index_name: Some("paper_emb".to_string()),
        vector_label: "Paper".to_string(),
        vector_property: "embedding".to_string(),
        query_vector: qvec.clone(),
        k: 10,
        ef_search: Some(48),
        graph: Some(GraphConstraintSpec {
            source_label: "Paper".to_string(),
            edge_type: Some("CO_AUTHOR".to_string()),
            direction: ExpandDir::Outgoing,
            target_label: Some("Author".to_string()),
            selective_filter: author_tier.map(|t| (true, "tier".to_string(), PropertyValue::Integer(t))),
        }),
        spatial: Some(SpatialConstraintSpec {
            label: "Author".to_string(),
            property: "loc".to_string(),
            region: geographic_box(80.0, 20.0, radius_m),
            circle: Some((80.0, 20.0, radius_m, true)),
            on_neighbor: true,
        }),
        fulltext: Some(FullTextConstraintSpec {
            index_name: Some("paper_ft".to_string()),
            label: "Paper".to_string(),
            property: "abstract".to_string(),
            query_text: ft_term.to_string(),
            limit: 2_500,
        }),
    };

    // 15 selectivity points spanning ~4e-4 to ~0.95 across all 4 paradigms:
    let workload: Vec<(&str, CrossParadigmSpec)> = vec![
        // Regime 1: Ultra-tight Spatial (~10^-4 .. 10^-3), broad FT
        ("s~4e-4 tight-spatial-15km", make_spec(15_000.0, "research", None)),
        ("s~1e-3 tight-spatial-45km", make_spec(45_000.0, "research", None)),
        ("s~3e-3 tight-spatial-85km", make_spec(85_000.0, "distributed", None)),
        // Regime 2: Ultra-rare & rare Full-Text (~8e-4 .. 8e-3), wide Spatial
        ("s~8e-4 ultra-rare-ft-quasicrystal", make_spec(2_500_000.0, "quasicrystal", None)),
        ("s~8e-3 rare-ft-leptospirosis", make_spec(2_500_000.0, "leptospirosis", None)),
        ("s~4e-3 rare-ft-and-broad-spatial", make_spec(1_200_000.0, "leptospirosis", None)),
        // Regime 3: Selective Graph anchor (`a.tier = T`, s ~ 4e-3), wide Spatial & broad FT
        ("s~4e-3 selective-graph-tier-1", make_spec(2_500_000.0, "research", Some(1))),
        ("s~2e-3 selective-graph-tier-7", make_spec(2_000_000.0, "distributed", Some(7))),
        ("s~1e-3 selective-graph-tier-19", make_spec(900_000.0, "research", Some(19))),
        // Regime 4: Medium joint selectivity near/above HNSW percolation cliff (s ~ 0.02 .. 0.12)
        ("s~2e-2 joint-hypergraph-600km", make_spec(600_000.0, "hypergraph", None)),
        ("s~5e-2 cliff-hypergraph-wide", make_spec(2_500_000.0, "hypergraph", None)),
        ("s~8e-2 spatiotemporal-900km", make_spec(900_000.0, "spatiotemporal", None)),
        // Regime 5: High combined selectivity (s ~ 0.125 .. 0.95) where Vector-first / In-filter dominates
        ("s~1.2e-1 spatiotemporal-wide", make_spec(2_500_000.0, "spatiotemporal", None)),
        ("s~5.0e-1 distributed-wide", make_spec(2_500_000.0, "distributed", None)),
        ("s~9.5e-1 all-research-wide", make_spec(3_000_000.0, "research", None)),
    ];

    let mut regrets = Vec::with_capacity(workload.len());
    let mut chosen_orders = std::collections::HashSet::new();

    for (label, spec) in &workload {
        let (chosen, oracle, regret, _) =
            measure_plan_regret(spec, &store, &cal, 3).expect("measure regret");
        chosen_orders.insert(chosen);
        eprintln!(
            "[#2586 sweep] {:<34} chosen={:<30} oracle={:<30} regret={:.3}x",
            label,
            chosen.name(),
            oracle.name(),
            regret
        );
        regrets.push(regret);
    }

    regrets.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let median_regret = regrets[regrets.len() / 2];
    eprintln!(
        "[#2586 summary] distinct chosen orders = {}, median plan regret = {:.3}x (all regrets = {:?})",
        chosen_orders.len(),
        median_regret,
        regrets
    );

    assert!(
        chosen_orders.len() >= 3,
        "cost model must switch across at least 3 distinct paradigm execution orders over 4 orders of magnitude, chose only: {chosen_orders:?}"
    );
    assert!(
        median_regret < 2.0,
        "Acceptance criterion violated: median plan regret {:.3}x >= 2.0x across 4-order-of-magnitude sweep",
        median_regret
    );
}

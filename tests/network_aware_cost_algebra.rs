//! Integration & Plan-Switch Verification Suite for Network-Aware Operator Cost Algebra
//! on Sharded LDBC and Federated Multi-KG Topologies (PERF-13, #2591).

use samyama::graph::{EdgeType, GraphStore, Label, PropertyValue};
use samyama::query::executor::cost_model::estimate_plan_cost;
use samyama::query::executor::logical_plan::{LogicalPlanNode, PatternGraph};
use samyama::query::executor::network_cost::{
    enumerate_distributed_plans, estimate_plan_cost_with_network, with_network_cost_context,
    DistributedStrategy, NetworkCostProfile,
};
use samyama::query::executor::plan_enumerator::{enumerate_plans, EnumerationConfig};
use samyama::query::parser::parse_query;
use samyama::query::QueryEngine;
use samyama::sharding::placement::{PartitionCutCatalog, ShardPlacement};

fn root_start_var(plan: &LogicalPlanNode) -> Option<String> {
    match plan {
        LogicalPlanNode::LabelScan { variable, .. }
        | LogicalPlanNode::IndexLookup { variable, .. } => Some(variable.clone()),
        LogicalPlanNode::Expand { input, .. }
        | LogicalPlanNode::ExpandInto { input, .. }
        | LogicalPlanNode::TrieJoin { input, .. }
        | LogicalPlanNode::Filter { input, .. }
        | LogicalPlanNode::AdjacencyCountAggregate { input, .. } => root_start_var(input),
        LogicalPlanNode::Join { left, .. } | LogicalPlanNode::CartesianProduct { left, .. } => {
            root_start_var(left)
        }
    }
}

/// Build a sharded LDBC-style social graph:
/// - `400` `:Person` nodes (co-located by creator shard on local shard `0`, `country` property)
/// - `4,000` `:Post` nodes (co-located with their creator `:Person` on shard `0`, `10` posts/person)
/// - `40` `:Forum` nodes (hash-partitioned across `16` remote shards, `100` posts/forum -> high cross-shard cut `15/16`)
/// - `16` `:TagClass` nodes (`Replicated` on all shards -> `p_cut = 0.0` as target!)
fn build_sharded_ldbc_graph() -> (GraphStore, PartitionCutCatalog) {
    let mut store = GraphStore::new();
    let mut persons = Vec::with_capacity(400);
    for i in 0..400 {
        let p = store.create_node("Person");
        let country = if i < 8 { "CH" } else { "US" };
        store
            .set_node_property("default", p, "country", PropertyValue::String(country.to_string()))
            .expect("set country");
        persons.push(p);
    }

    let mut forums = Vec::with_capacity(40);
    for i in 0..40 {
        let f = store.create_node("Forum");
        store
            .set_node_property("default", f, "title", PropertyValue::String(format!("Forum-{i}")))
            .expect("set title");
        forums.push(f);
    }

    let mut tag_classes = Vec::with_capacity(16);
    for i in 0..16 {
        let tc = store.create_node("TagClass");
        store
            .set_node_property("default", tc, "code", PropertyValue::String(format!("TC-{i}")))
            .expect("set code");
        tag_classes.push(tc);
    }

    for i in 0..8_000 {
        let post = store.create_node("Post");
        let creator = persons[i % persons.len()];
        let forum = forums[i % forums.len()];
        let tc = tag_classes[i % tag_classes.len()];
        store.create_edge(creator, post, "CREATED").expect("CREATED");
        store.create_edge(post, forum, "IN_FORUM").expect("IN_FORUM");
        store.create_edge(post, tc, "HAS_TAGCLASS").expect("HAS_TAGCLASS");
    }

    let mut placement = PartitionCutCatalog::with_shards(0, 16);
    // Creator-affinity sharding: Person and their CREATED Posts live locally on shard 0 (`p_cut = 0.0`).
    placement.set_label_placement("Person", ShardPlacement::CoLocated { shard_id: 0 });
    placement.set_label_placement("Post", ShardPlacement::CoLocated { shard_id: 0 });
    // Forums are hash-partitioned across 16 shards (`p_cut = 15/16 = 0.9375`).
    placement.set_label_placement("Forum", ShardPlacement::HashPartitioned { shard_count: 16 });
    // Reference TagClass hierarchy is replicated on all shards (`p_cut = 0.0` when targeted).
    placement.set_label_placement("TagClass", ShardPlacement::Replicated);
    placement.set_triple_cut_probability("Person", "CREATED", "Post", 0.0);
    placement.set_triple_cut_probability("Post", "IN_FORUM", "Forum", 15.0 / 16.0);

    (store, placement)
}

/// Build a federated multi-KG clinical + biomedical workload (#320):
/// - Local hospital instance (`CoLocated { shard_id: 0 }`): `200` `:Patient` nodes (indexed on `cohort = 'ONCO-7'`, 4 patients)
/// - Remote federated Bio-KG (`FederatedRemote { endpoint_id: "biokg-eu" }`):
///   `1,500` `:Drug` nodes -> `4,500` `:TARGETS` edges -> `900` `:Protein` nodes -> `900` `:IN_PATHWAY` edges -> `60` `:Pathway` nodes.
fn build_federated_multi_kg() -> (GraphStore, PartitionCutCatalog) {
    let mut store = GraphStore::new();
    store.create_property_index(&Label::new("Patient"), "cohort");

    let mut patients = Vec::with_capacity(200);
    for i in 0..200 {
        let pat = store.create_node("Patient");
        let cohort = if i < 4 { "ONCO-7" } else { "GENERAL" };
        store
            .set_node_property("default", pat, "cohort", PropertyValue::String(cohort.to_string()))
            .expect("set cohort");
        patients.push(pat);
    }

    let mut pathways = Vec::with_capacity(60);
    for i in 0..60 {
        let pw = store.create_node("Pathway");
        store
            .set_node_property("default", pw, "id", PropertyValue::String(format!("PW-{i}")))
            .expect("set pathway id");
        pathways.push(pw);
    }

    let mut proteins = Vec::with_capacity(900);
    for i in 0..900 {
        let pr = store.create_node("Protein");
        store
            .create_edge(pr, pathways[i % pathways.len()], "IN_PATHWAY")
            .expect("IN_PATHWAY");
        proteins.push(pr);
    }

    let mut drugs = Vec::with_capacity(1_500);
    for i in 0..1_500 {
        let dr = store.create_node("Drug");
        for k in 0..3 {
            let pr = proteins[(i * 3 + k) % proteins.len()];
            store.create_edge(dr, pr, "TARGETS").expect("TARGETS");
        }
        drugs.push(dr);
    }

    for (i, &pat) in patients.iter().enumerate() {
        store
            .create_edge(pat, drugs[(i * 7) % drugs.len()], "PRESCRIBED")
            .expect("PRESCRIBED");
        store
            .create_edge(pat, drugs[(i * 7 + 1) % drugs.len()], "PRESCRIBED")
            .expect("PRESCRIBED 2");
    }

    let mut placement = PartitionCutCatalog::with_shards(0, 2);
    placement.set_label_placement("Patient", ShardPlacement::CoLocated { shard_id: 0 });
    let remote = ShardPlacement::FederatedRemote {
        endpoint_id: "biokg-eu".to_string(),
    };
    placement.set_label_placement("Drug", remote.clone());
    placement.set_label_placement("Protein", remote.clone());
    placement.set_label_placement("Pathway", remote);
    // Cross-federation bridge edge has p_cut = 1.0; edges inside `biokg-eu` have p_cut = 0.0!
    placement.set_triple_cut_probability("Patient", "PRESCRIBED", "Drug", 1.0);
    placement.set_triple_cut_probability("Drug", "TARGETS", "Protein", 0.0);
    placement.set_triple_cut_probability("Protein", "IN_PATHWAY", "Pathway", 0.0);

    (store, placement)
}

#[test]
fn single_node_zero_network_profile_is_exact_identity_with_zero_overhead() {
    let (store, placement) = build_sharded_ldbc_graph();
    let parsed = parse_query(
        "MATCH (p:Person)-[:CREATED]->(post:Post)-[:IN_FORUM]->(f:Forum) \
         WHERE p.country = 'CH' RETURN post",
    )
    .expect("parse");
    let mc = &parsed.match_clauses[0];
    let pg = PatternGraph::from_match_clause(mc);
    let catalog = store.catalog();
    let candidates = enumerate_plans(
        &pg,
        parsed.where_clause.as_ref(),
        catalog,
        &store.property_index,
        &EnumerationConfig::default(),
    );
    assert!(!candidates.is_empty());

    let zero_prof = NetworkCostProfile::single_node_zero();
    for (plan, base_cost) in &candidates {
        let none_vec = estimate_plan_cost_with_network(plan, catalog, None, None);
        let zero_vec =
            estimate_plan_cost_with_network(plan, catalog, Some(&placement), Some(&zero_prof));
        let direct = estimate_plan_cost(plan, catalog);
        assert_eq!(none_vec.cpu_cost, direct);
        assert_eq!(none_vec.total_cost, direct);
        assert_eq!(none_vec.net_bytes, 0);
        assert_eq!(none_vec.net_rtts, 0);

        assert_eq!(zero_vec.cpu_cost, *base_cost);
        assert_eq!(zero_vec.total_cost, *base_cost);
        assert_eq!(zero_vec.net_bytes, 0);
        assert_eq!(zero_vec.net_rtts, 0);
    }
}

#[test]
fn partition_cut_catalog_observes_empirical_cuts_and_replicated_federated_topologies() {
    let (store, explicit) = build_sharded_ldbc_graph();

    // Replicated target always yields p_cut = 0.0
    assert_eq!(
        explicit.cut_probability(
            Some(&Label::new("Post")),
            Some(&EdgeType::new("HAS_TAGCLASS")),
            Some(&Label::new("TagClass"))
        ),
        0.0
    );
    // Co-located creator -> post yields p_cut = 0.0
    assert_eq!(
        explicit.cut_probability(
            Some(&Label::new("Person")),
            Some(&EdgeType::new("CREATED")),
            Some(&Label::new("Post"))
        ),
        0.0
    );
    // 16-shard Forum cut probability = 15/16 = 0.9375
    let forum_cut = explicit.cut_probability(
        Some(&Label::new("Post")),
        Some(&EdgeType::new("IN_FORUM")),
        Some(&Label::new("Forum")),
    );
    assert!((forum_cut - 0.9375).abs() < 1e-9);

    // Observe empirical cut ratios from an 8-way SplitMix64 hash partitioning of NodeId
    let observed = PartitionCutCatalog::observe_from_store(&store, 0, 8, |id| {
        let mut z = id.as_u64().wrapping_add(0x9e3779b97f4a7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        ((z ^ (z >> 31)) % 8) as u32
    });
    let empirical_cut = observed.cut_probability(
        Some(&Label::new("Person")),
        Some(&EdgeType::new("CREATED")),
        Some(&Label::new("Post")),
    );
    assert!(
        empirical_cut > 0.75 && empirical_cut <= 1.0,
        "8-way hash partition should exhibit ~0.875 empirical cut ratio, got {empirical_cut}"
    );
}

#[test]
fn structural_plan_switches_across_profiles_and_outperforms_network_blind_by_over_5x() {
    // 1. Sharded LDBC: Direction flip + semi-join sketch pushdown
    let (ldbc_store, ldbc_place) = build_sharded_ldbc_graph();
    let ldbc_q = parse_query(
        "MATCH (p:Person)-[:CREATED]->(post:Post)-[:IN_FORUM]->(f:Forum) \
         WHERE p.country = 'CH' RETURN post",
    )
    .expect("parse ldbc");
    let ldbc_mc = &ldbc_q.match_clauses[0];
    let ldbc_cat = ldbc_store.catalog();

    // Single-node, network-blind candidates.
    let blind_plans = enumerate_distributed_plans(
        ldbc_mc,
        ldbc_q.where_clause.as_ref(),
        ldbc_cat,
        &ldbc_store.property_index,
        &ldbc_place,
        &NetworkCostProfile::single_node_zero(),
        16,
    );
    // Ranked by estimated work (#2807), even the network-blind planner starts
    // from `p:Person`: 400 scanned, 8 kept by `country = 'CH'`, ~160 posts,
    // against 40 forums fanning out to all 8,000 posts and their creators.
    // Ranked by output rows it started from `f:Forum` (40 < 400), the plan
    // this test measures the network-aware planner against.
    assert_eq!(
        root_start_var(&blind_plans[0].logical_plan).as_deref(),
        Some("p"),
        "the work-ranked single-node planner starts from the filtered Person side"
    );
    let blind_logical = &blind_plans
        .iter()
        .find(|c| root_start_var(&c.logical_plan).as_deref() == Some("f"))
        .expect("a Forum-start candidate")
        .logical_plan;

    for (prof_name, prof) in [
        ("loopback", NetworkCostProfile::loopback()),
        ("intra_az_10gbps", NetworkCostProfile::intra_az_10gbps()),
        ("cross_region_40ms", NetworkCostProfile::cross_region_40ms()),
    ] {
        let dist_plans = enumerate_distributed_plans(
            ldbc_mc,
            ldbc_q.where_clause.as_ref(),
            ldbc_cat,
            &ldbc_store.property_index,
            &ldbc_place,
            &prof,
            16,
        );
        let best = &dist_plans[0];
        let blind_priced_under_net =
            estimate_plan_cost_with_network(blind_logical, ldbc_cat, Some(&ldbc_place), Some(&prof));
        let speedup = blind_priced_under_net.total_cost / best.cost.total_cost.max(1.0);
        eprintln!(
            "[#2591 LDBC {prof_name}] start={:?} strategy={} best={:.0}ns (bytes={}, rtts={}) vs blind={:.0}ns (bytes={}, rtts={}) -> {:.2}x",
            root_start_var(&best.logical_plan),
            best.strategy.as_str(),
            best.cost.total_cost,
            best.cost.net_bytes,
            best.cost.net_rtts,
            blind_priced_under_net.total_cost,
            blind_priced_under_net.net_bytes,
            blind_priced_under_net.net_rtts,
            speedup
        );
        // Under intra-AZ and WAN latencies, the planner structurally flips start anchor to local `p:Person`
        // (where `Person -> Post` has p_cut = 0.0 and `p.country = 'CH'` prunes to ~8 rows locally before touching remote Forums!)
        if prof.rtt_ns >= 200_000.0 {
            assert_eq!(
                root_start_var(&best.logical_plan).as_deref(),
                Some("p"),
                "expected structural direction flip to local shard-0 Person under {prof_name}"
            );
            assert!(
                speedup >= 5.0,
                "expected >= 5x distributed cost reduction over network-blind plan under {prof_name}, got {speedup:.2}x"
            );
        }
    }

    // 2. Federated Multi-KG (#320): ShipBindings co-located subplan pushdown on 40ms WAN
    let (fed_store, fed_place) = build_federated_multi_kg();
    let fed_q = parse_query(
        "MATCH (pat:Patient)-[:PRESCRIBED]->(d:Drug)-[:TARGETS]->(pr:Protein)-[:IN_PATHWAY]->(pw:Pathway) \
         WHERE pat.cohort = 'ONCO-7' RETURN pw",
    )
    .expect("parse federated");
    let fed_mc = &fed_q.match_clauses[0];
    let fed_cat = fed_store.catalog();
    let wan = NetworkCostProfile::cross_region_40ms();

    let fed_plans = enumerate_distributed_plans(
        fed_mc,
        fed_q.where_clause.as_ref(),
        fed_cat,
        &fed_store.property_index,
        &fed_place,
        &wan,
        24,
    );
    let best_fed = &fed_plans[0];
    // Compare against network-blind plan starting from `pw:Pathway` (60 nodes) under StandardFrontierRpc
    let blind_fed_plans = enumerate_distributed_plans(
        fed_mc,
        fed_q.where_clause.as_ref(),
        fed_cat,
        &fed_store.property_index,
        &fed_place,
        &NetworkCostProfile::single_node_zero(),
        24,
    );
    // Find worst naive remote pull plan or price network-blind under StandardFrontierRpc
    let naive_rpc_cost = fed_plans
        .iter()
        .find(|c| {
            root_start_var(&c.logical_plan).as_deref() == Some("pw")
                && c.strategy == DistributedStrategy::StandardFrontierRpc
        })
        .map(|c| c.cost.total_cost)
        .unwrap_or_else(|| {
            estimate_plan_cost_with_network(
                &blind_fed_plans[0].logical_plan,
                fed_cat,
                Some(&fed_place),
                Some(&wan),
            )
            .total_cost
        });
    let fed_speedup = naive_rpc_cost / best_fed.cost.total_cost.max(1.0);
    eprintln!(
        "[#2591 Federated WAN] best_start={:?} strategy={} cost={:.0}ns (bytes={}, rtts={}) vs remote-pull={:.0}ns -> {:.2}x",
        root_start_var(&best_fed.logical_plan),
        best_fed.strategy.as_str(),
        best_fed.cost.total_cost,
        best_fed.cost.net_bytes,
        best_fed.cost.net_rtts,
        naive_rpc_cost,
        fed_speedup
    );
    assert_eq!(
        root_start_var(&best_fed.logical_plan).as_deref(),
        Some("pat"),
        "federated WAN plan must start at local indexed Patient anchor"
    );
    assert_eq!(
        best_fed.strategy,
        DistributedStrategy::ShipBindingsCoLocatedSubplan,
        "federated multi-hop subplan on biokg-eu must select ShipBindingsCoLocatedSubplan"
    );
    assert_eq!(
        best_fed.cost.net_rtts, 1,
        "ShipBindings pushes local Patient->Drug frontier in 1 WAN RTT and runs Drug->Protein->Pathway co-located on biokg-eu"
    );
    assert!(
        fed_speedup >= 5.0,
        "expected >= 5x improvement over remote-pull federated execution, got {fed_speedup:.2}x"
    );
}

#[test]
fn explain_displays_net_bytes_and_net_rtts_per_distributed_operator() {
    let (store, placement) = build_sharded_ldbc_graph();
    let engine = QueryEngine::new();
    let cypher = "CYPHER planner=cost EXPLAIN \
                  MATCH (p:Person)-[:CREATED]->(post:Post)-[:IN_FORUM]->(f:Forum) \
                  WHERE p.country = 'CH' RETURN post";

    // Under non-zero NetworkCostProfile, EXPLAIN displays distributed operator net_bytes and net_rtts
    let explain_net = with_network_cost_context(
        NetworkCostProfile::cross_region_40ms(),
        placement,
        || {
            let batch = engine.execute(cypher, &store).expect("distributed EXPLAIN");
            format!("{:?}", batch.records[0])
        },
    );
    assert!(
        explain_net.contains("--- Distributed Network Cost"),
        "missing Distributed Network Cost section in:\n{explain_net}"
    );
    assert!(
        explain_net.contains("net_bytes=") && explain_net.contains("net_rtts="),
        "EXPLAIN must report net_bytes and net_rtts per distributed operator:\n{explain_net}"
    );
    assert!(
        explain_net.contains("--- Planner Diagnostics ---"),
        "EXPLAIN must include distributed candidate plan diagnostics:\n{explain_net}"
    );

    // Outside `with_network_cost_context` (default single-node), no distributed section leaks
    let explain_single = {
        let batch = engine.execute(cypher, &store).expect("single-node EXPLAIN");
        format!("{:?}", batch.records[0])
    };
    assert!(
        !explain_single.contains("--- Distributed Network Cost"),
        "single-node EXPLAIN must have zero distributed section leakage:\n{explain_single}"
    );
}

//! Integration, Statistical DP Indistinguishability, & Privacy–Plan-Quality Frontier
//! Verification Suite for Differentially-Private `GraphCatalog` (TRUST-13, #2592).

use samyama::graph::dp_catalog::{
    evaluate_privacy_plan_frontier, isotonic_pava_cdf, DpCatalogConfig, DpCatalogError,
    DpGraphCatalog, DpNoiseMechanism, DpPrivacyModel, PrivacyBudgetLedger,
};
use samyama::graph::GraphStore;
use samyama::query::ast::MatchClause;
use samyama::query::executor::cost_model::estimate_plan_cost;
use samyama::query::executor::logical_plan::PatternGraph;
use samyama::query::executor::plan_enumerator::{enumerate_plans, EnumerationConfig};
use samyama::query::parser::parse_query;

fn parse_match(cypher: &str) -> MatchClause {
    let q = parse_query(cypher).expect("parse match");
    q.match_clauses[0].clone()
}

/// Build three synthetic domain graphs spanning low, medium, and extreme hub-density skew:
/// 1. `hub_skew = Low` (LDBC SNB-like bounded social/forum topology)
/// 2. `hub_skew = Medium` (Synthea OMOP clinical Patient -> Encounter -> Condition)
/// 3. `hub_skew = Extreme` (Cybersecurity Alert -> Host -> IP super-hub star topology)
fn build_topology_by_hub_skew(kind: &str) -> (GraphStore, Vec<MatchClause>) {
    let mut store = GraphStore::new();
    match kind {
        "ldbc" => {
            let persons: Vec<_> = (0..300).map(|_| store.create_node("Person")).collect();
            let posts: Vec<_> = (0..1_200).map(|_| store.create_node("Post")).collect();
            let tags: Vec<_> = (0..30).map(|_| store.create_node("Tag")).collect();
            for (i, &post) in posts.iter().enumerate() {
                store.create_edge(persons[i % persons.len()], post, "CREATED").unwrap();
                store.create_edge(post, tags[i % tags.len()], "HAS_TAG").unwrap();
            }
            for i in 0..persons.len() {
                store
                    .create_edge(persons[i], persons[(i + 1) % persons.len()], "KNOWS")
                    .unwrap();
                store
                    .create_edge(persons[i], persons[(i + 7) % persons.len()], "KNOWS")
                    .unwrap();
            }
            let workload = vec![
                parse_match("MATCH (p:Person)-[:CREATED]->(m:Post)-[:HAS_TAG]->(t:Tag) RETURN m"),
                parse_match("MATCH (a:Person)-[:KNOWS]->(b:Person)-[:CREATED]->(m:Post) RETURN m"),
            ];
            (store, workload)
        }
        "synthea_omop" => {
            let patients: Vec<_> = (0..300).map(|_| store.create_node("Patient")).collect();
            let encounters: Vec<_> = (0..1_800).map(|_| store.create_node("Encounter")).collect();
            let conditions: Vec<_> = (0..60).map(|_| store.create_node("Condition")).collect();
            for (i, &enc) in encounters.iter().enumerate() {
                // Top 10 chronic patients account for ~25% of encounters (hub_skew ~ 7.5x, max_deg = 45)
                let pat = if i % 4 == 0 {
                    patients[i % 10]
                } else {
                    patients[10 + (i % (patients.len() - 10))]
                };
                store.create_edge(pat, enc, "HAD_ENCOUNTER").unwrap();
                // gcd(7, 60) == 1 so all 60 ICD-10 Condition codes are populated (`deg_in = 30`)
                store
                    .create_edge(enc, conditions[(i * 7) % conditions.len()], "DIAGNOSED")
                    .unwrap();
            }
            let workload = vec![parse_match(
                "MATCH (p:Patient)-[:HAD_ENCOUNTER]->(e:Encounter)-[:DIAGNOSED]->(c:Condition) RETURN e",
            )];
            (store, workload)
        }
        "cyber_hub" => {
            let hosts: Vec<_> = (0..400).map(|_| store.create_node("Host")).collect();
            let alerts: Vec<_> = (0..2_000).map(|_| store.create_node("Alert")).collect();
            let ips: Vec<_> = (0..80).map(|_| store.create_node("IpAddr")).collect();
            for (i, &al) in alerts.iter().enumerate() {
                // Extreme C2 beacon super-hub: Host[0] triggers 50% of all alerts (1,000 edges vs mean 5!)
                let h = if i % 2 == 0 {
                    hosts[0]
                } else {
                    hosts[1 + (i % (hosts.len() - 1))]
                };
                store.create_edge(h, al, "EMITTED_ALERT").unwrap();
                store.create_edge(al, ips[i % ips.len()], "CONTACTED_IP").unwrap();
            }
            let workload = vec![parse_match(
                "MATCH (h:Host)-[:EMITTED_ALERT]->(a:Alert)-[:CONTACTED_IP]->(ip:IpAddr) RETURN a",
            )];
            (store, workload)
        }
        other => panic!("unknown topology {other}"),
    }
}

#[test]
fn statistical_randomized_neighbor_indistinguishability_for_edge_dp_and_clipped_node_dp() {
    // 1. Edge-DP neighbor test: G1 and G2 differ by exactly 1 edge (`:Person -[:KNOWS]-> :Person`).
    let mut g1 = GraphStore::new();
    let mut p1 = Vec::new();
    for _ in 0..40 {
        p1.push(g1.create_node("Person"));
    }
    for i in 0..39 {
        g1.create_edge(p1[i], p1[i + 1], "KNOWS").unwrap();
    }

    let mut g2 = GraphStore::new();
    let mut p2 = Vec::new();
    for _ in 0..40 {
        p2.push(g2.create_node("Person"));
    }
    for i in 0..39 {
        g2.create_edge(p2[i], p2[i + 1], "KNOWS").unwrap();
    }
    // Single extra edge in G2!
    g2.create_edge(p2[0], p2[39], "KNOWS").unwrap();

    let eps = 1.0;
    let trials = 3_000usize;
    // Event S: exported `KNOWS` count >= 40
    let mut hits_g1 = 0usize;
    let mut hits_g2 = 0usize;
    for s in 0..trials {
        let cfg1 = DpCatalogConfig {
            epsilon: eps,
            delta: 0.0,
            model: DpPrivacyModel::EdgeDp,
            mechanism: DpNoiseMechanism::Laplace,
            max_labels_per_node: 1,
            max_triples_per_node: 1,
            seed: Some(100_000 + s as u64),
        };
        let cfg2 = DpCatalogConfig {
            seed: Some(500_000 + s as u64),
            ..cfg1.clone()
        };
        let c1 = DpGraphCatalog::export_from_store(&g1, &cfg1).unwrap();
        let c2 = DpGraphCatalog::export_from_store(&g2, &cfg2).unwrap();
        if c1.triples[0].count >= 40 {
            hits_g1 += 1;
        }
        if c2.triples[0].count >= 40 {
            hits_g2 += 1;
        }
    }
    let p_g1 = (hits_g1 as f64) / (trials as f64);
    let p_g2 = (hits_g2 as f64) / (trials as f64);
    // Note: eps_counts = 0.35 * eps (strictly stronger than eps!), so Pr[M(G2) in S] / Pr[M(G1) in S] <= exp(eps)
    let ratio_edge = p_g2.max(p_g1) / p_g1.min(p_g2).max(1e-6);
    assert!(
        ratio_edge <= (eps.exp() * 1.15),
        "Edge-DP empirical likelihood ratio {ratio_edge:.3} exceeded exp(eps)={:.3} (p1={p_g1:.3}, p2={p_g2:.3})",
        eps.exp()
    );

    // 2. Bounded-Degree Node-DP neighbor test: G_hub differs from G_base by adding ONE degree-200 super-hub!
    // Under degree_clip_tau = 4, the super-hub's 200 edges are clipped cleanly so the mechanism satisfies
    // (eps, delta)-Node-DP without blowing up sensitivity to 200!
    let mut g_base = GraphStore::new();
    let targets_base: Vec<_> = (0..200).map(|_| g_base.create_node("Target")).collect();
    let sources_base: Vec<_> = (0..50).map(|_| g_base.create_node("Actor")).collect();
    for (i, &src) in sources_base.iter().enumerate() {
        g_base.create_edge(src, targets_base[i * 2], "CALLED").unwrap();
        g_base.create_edge(src, targets_base[i * 2 + 1], "CALLED").unwrap();
    }

    let mut g_hub = GraphStore::new();
    let targets_hub: Vec<_> = (0..200).map(|_| g_hub.create_node("Target")).collect();
    let sources_hub: Vec<_> = (0..50).map(|_| g_hub.create_node("Actor")).collect();
    for (i, &src) in sources_hub.iter().enumerate() {
        g_hub.create_edge(src, targets_hub[i * 2], "CALLED").unwrap();
        g_hub.create_edge(src, targets_hub[i * 2 + 1], "CALLED").unwrap();
    }
    // Add 1 super-hub Actor connected to all 200 Targets!
    let super_hub = g_hub.create_node("Actor");
    for &t in &targets_hub {
        g_hub.create_edge(super_hub, t, "CALLED").unwrap();
    }

    let node_eps = 1.2;
    let mut hub_hits_base = 0usize;
    let mut hub_hits_plus = 0usize;
    for s in 0..trials {
        let cfg_b = DpCatalogConfig {
            epsilon: node_eps,
            delta: 1e-5,
            model: DpPrivacyModel::BoundedNodeDp { degree_clip_tau: 4 },
            mechanism: DpNoiseMechanism::Gaussian,
            max_labels_per_node: 1,
            max_triples_per_node: 1,
            seed: Some(900_000 + s as u64),
        };
        let cfg_h = DpCatalogConfig {
            seed: Some(1_300_000 + s as u64),
            ..cfg_b.clone()
        };
        let cb = DpGraphCatalog::export_from_store(&g_base, &cfg_b).unwrap();
        let ch = DpGraphCatalog::export_from_store(&g_hub, &cfg_h).unwrap();
        // Verify raw max_out_degree=200 is NEVER exposed (capped by tau=4!)
        assert!(
            ch.triples[0].dp_upper_degree_p99 <= 4,
            "BoundedNodeDp leaked unclipped super-hub degree: {}",
            ch.triples[0].dp_upper_degree_p99
        );
        if cb.triples[0].count >= 104 {
            hub_hits_base += 1;
        }
        if ch.triples[0].count >= 104 {
            hub_hits_plus += 1;
        }
    }
    let pb = (hub_hits_base as f64) / (trials as f64);
    let ph = (hub_hits_plus as f64) / (trials as f64);
    assert!(
        ph <= node_eps.exp() * pb + 0.05,
        "BoundedNodeDp empirical bound violated: ph={ph:.3} vs exp(eps)*pb={:.3}",
        node_eps.exp() * pb
    );
}

#[test]
fn structural_invariants_zero_raw_degree_leakage_and_budget_ledger_enforcement() {
    let (store, workload) = build_topology_by_hub_skew("cyber_hub");

    // Verify PAVA isotonic projection directly on non-monotonic noisy input
    let noisy = vec![0.35, 0.10, 0.60, 0.40, 1.25, -0.20, 0.90];
    let iso = isotonic_pava_cdf(&noisy);
    for w in iso.windows(2) {
        assert!(w[0] <= w[1], "PAVA output not monotonic: {iso:?}");
    }
    assert_eq!(iso.last().copied(), Some(1.0));

    // Even under extreme high-noise regime (epsilon = 0.05), all structural invariants hold
    // and cost_model produces finite, positive plan costs with zero NaNs!
    for trial in 0..40 {
        let cfg = DpCatalogConfig {
            epsilon: 0.05,
            delta: 0.0,
            model: DpPrivacyModel::BoundedNodeDp { degree_clip_tau: 8 },
            mechanism: DpNoiseMechanism::Laplace,
            max_labels_per_node: 1,
            max_triples_per_node: 2,
            seed: Some(77_000 + trial),
        };
        let dp = DpGraphCatalog::export_from_store(&store, &cfg).expect("dp export");
        dp.verify_structural_invariants()
            .expect("invariants must hold under extreme DP noise");

        // JSON wire payload must never expose `source_degrees`, `target_degrees`, or raw `max_out_degree` (1000)
        let json_payload = serde_json::to_string(&dp).expect("serialize");
        assert!(!json_payload.contains("source_degrees"));
        assert!(!json_payload.contains("target_degrees"));
        assert!(!json_payload.contains("max_out_degree"));

        let cat = dp.to_graph_catalog();
        let pg = PatternGraph::from_match_clause(&workload[0]);
        let plans = enumerate_plans(
            &pg,
            None,
            &cat,
            &store.property_index,
            &EnumerationConfig::default(),
        );
        assert!(!plans.is_empty());
        for (plan, cost) in &plans {
            let c = estimate_plan_cost(plan, &cat);
            assert!(c.is_finite() && c >= 0.0 && cost.is_finite() && *cost >= 0.0);
        }
    }

    // PrivacyBudgetLedger enforces cumulative per-peer (ε, δ) ceilings
    let ledger = PrivacyBudgetLedger::new(1.0, 1e-5);
    let req = DpCatalogConfig {
        epsilon: 0.4,
        delta: 4e-6,
        model: DpPrivacyModel::EdgeDp,
        mechanism: DpNoiseMechanism::Gaussian,
        seed: Some(1),
        ..DpCatalogConfig::default()
    };
    assert!(ledger.authorize_and_export("fed-peer-alpha", &store, &req).is_ok());
    assert!(ledger.authorize_and_export("fed-peer-alpha", &store, &req).is_ok());
    // 0.8 spent out of 1.0 -> third 0.4 export must fail with BudgetExhausted!
    let third = ledger.authorize_and_export("fed-peer-alpha", &store, &req);
    assert!(
        matches!(third, Err(DpCatalogError::BudgetExhausted { .. })),
        "expected BudgetExhausted on third 0.4 export, got {third:?}"
    );
    // Independent tenant/peer still has full budget
    assert!(ledger.authorize_and_export("fed-peer-beta", &store, &req).is_ok());
}

#[test]
fn privacy_plan_quality_frontier_across_epsilons_and_hub_densities() {
    let epsilons = [0.1, 0.5, 1.0, 2.0, 5.0, f64::INFINITY];

    for (topo, model, mech, delta) in [
        ("ldbc", DpPrivacyModel::EdgeDp, DpNoiseMechanism::Laplace, 0.0),
        (
            "synthea_omop",
            DpPrivacyModel::BoundedNodeDp { degree_clip_tau: 45 },
            DpNoiseMechanism::Gaussian,
            1e-5,
        ),
        ("cyber_hub", DpPrivacyModel::EdgeDp, DpNoiseMechanism::Laplace, 0.0),
        (
            "cyber_hub",
            DpPrivacyModel::BoundedNodeDp { degree_clip_tau: 35 },
            DpNoiseMechanism::Gaussian,
            1e-5,
        ),
    ] {
        let (store, workload) = build_topology_by_hub_skew(topo);
        let frontier = evaluate_privacy_plan_frontier(
            &store,
            &workload,
            &epsilons,
            model,
            mech,
            delta,
            15,
        )
        .expect("frontier eval");

        assert_eq!(frontier.len(), epsilons.len());
        for pt in &frontier {
            eprintln!(
                "[#2592 frontier {:<12}] hub_skew={:>6.1}x eps={:>5} -> median_Q={:.3} p90_Q={:.3} median_regret={:.3}x",
                topo,
                pt.hub_density_max_over_mean,
                if pt.epsilon.is_finite() {
                    format!("{:.1}", pt.epsilon)
                } else {
                    "inf".to_string()
                },
                pt.median_q_error,
                pt.p90_q_error,
                pt.median_plan_regret
            );
            assert!(pt.median_q_error >= 1.0 && pt.median_q_error.is_finite());
            assert!(pt.median_plan_regret >= 1.0 && pt.median_plan_regret.is_finite());
        }

        let low_eps = &frontier[0]; // eps = 0.1
        let high_eps = &frontier[4]; // eps = 5.0
        let inf_eps = &frontier[5]; // eps = inf
        if matches!(model, DpPrivacyModel::EdgeDp) {
            assert!(
                high_eps.p90_q_error <= low_eps.p90_q_error + 0.05,
                "{topo}: expected p90 Q-error at eps=5.0 ({:.3}) <= eps=0.1 ({:.3})",
                high_eps.p90_q_error,
                low_eps.p90_q_error
            );
            assert!(
                high_eps.median_plan_regret <= 1.25,
                "{topo}: expected <= 1.25x median plan regret at eps=5.0, got {:.3}x",
                high_eps.median_plan_regret
            );
            // Unclipped Edge-DP at eps = inf reproduces exact catalog (`Q-error == 1.0`, `regret == 1.0`)
            assert!((inf_eps.median_q_error - 1.0).abs() < 1e-6);
            assert!((inf_eps.median_plan_regret - 1.0).abs() < 1e-6);
        } else {
            // Clipped BoundedNodeDp trades bounded sensitivity Δ <= τ for tail-clipping bias on extreme hubs,
            // improving Q-error monotonically from eps=0.1 to eps=5.0 -> inf.
            assert!(
                high_eps.median_q_error <= low_eps.median_q_error + 0.10,
                "{topo} (NodeDP): expected median Q-error at eps=5.0 ({:.3}) <= eps=0.1 ({:.3})",
                high_eps.median_q_error,
                low_eps.median_q_error
            );
            assert!(
                inf_eps.median_plan_regret <= 1.50,
                "{topo} (NodeDP): expected clipped eps=inf regret <= 1.50x, got {:.3}x",
                inf_eps.median_plan_regret
            );
        }
    }
}

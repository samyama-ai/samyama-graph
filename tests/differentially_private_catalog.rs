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

fn triple(s: &str, e: &str, t: &str) -> (String, String, String) {
    (s.to_string(), e.to_string(), t.to_string())
}

/// 40 `Person` nodes in a `KNOWS` chain, plus `extra` edges between its ends.
fn chain(extra: &[&str]) -> GraphStore {
    let mut g = GraphStore::new();
    let p: Vec<_> = (0..40).map(|_| g.create_node("Person")).collect();
    for w in p.windows(2) {
        g.create_edge(w[0], w[1], "KNOWS").unwrap();
    }
    for ty in extra {
        g.create_edge(p[0], p[39], *ty).unwrap();
    }
    g
}

fn person_config(epsilon: f64) -> DpCatalogConfig {
    DpCatalogConfig {
        epsilon,
        triples: vec![triple("Person", "KNOWS", "Person"), triple("Person", "ACCUSED", "Person")],
        ..DpCatalogConfig::default()
    }
}

#[test]
fn one_edge_changes_output_odds_by_less_than_the_budget() {
    let (g1, g2) = (chain(&[]), chain(&["KNOWS"]));
    let cfg = person_config(1.0);
    let trials = 3_000usize;
    let share = |g: &GraphStore| {
        let hits = (0..trials)
            .filter(|_| {
                let c = DpGraphCatalog::export_from_store(g, &cfg).unwrap();
                c.triples.iter().any(|t| t.edge_type == "KNOWS" && t.count >= 40)
            })
            .count();
        hits as f64 / trials as f64
    };
    let (p1, p2) = (share(&g1), share(&g2));
    assert!(p1 > 0.0 && p1 < 1.0 && p2 > 0.0 && p2 < 1.0, "noise reaches both sides: {p1} {p2}");
    // The counts get 0.35 of epsilon; 1.15 is room for sampling error.
    let bound = 0.35_f64.exp() * 1.15;
    assert!(p2 / p1 <= bound && p1 / p2 <= bound, "p1={p1:.3} p2={p2:.3} bound={bound:.3}");
}

/// Which relationship types exist is private. A release that lists only the types the
/// store holds tells a reader, with certainty, that one `ACCUSED` edge exists.
#[test]
fn a_release_lists_the_declared_triples_and_not_the_ones_that_exist() {
    let cfg = person_config(1.0);
    let names = |g: &GraphStore| -> Vec<String> {
        let c = DpGraphCatalog::export_from_store(g, &cfg).unwrap();
        c.triples.into_iter().map(|t| t.edge_type).collect()
    };
    assert_eq!(names(&chain(&[])), ["ACCUSED", "KNOWS"]);
    assert_eq!(names(&chain(&["ACCUSED"])), ["ACCUSED", "KNOWS"]);
    // Undeclared, so absent rather than announced.
    assert_eq!(names(&chain(&["SECRET"])), ["ACCUSED", "KNOWS"]);

    // The zero is noised like any other count: over 200 releases of a graph with no
    // `ACCUSED` edge, some report one. (Each does with probability 0.42.)
    let g = chain(&[]);
    let nonzero = (0..200)
        .filter(|_| DpGraphCatalog::export_from_store(&g, &cfg).unwrap().triples[0].count > 0)
        .count();
    assert!(nonzero > 0, "an absent triple was released as an exact zero");

    let undeclared = DpCatalogConfig { triples: Vec::new(), ..cfg };
    assert!(DpGraphCatalog::export_from_store(&g, &undeclared).is_err());
}

/// The caller cannot fix the noise, in code or in a deserialized request.
#[test]
fn the_same_request_twice_gets_different_noise() {
    let g = chain(&[]);
    let mut request = serde_json::to_value(person_config(0.05)).unwrap();
    assert!(request.get("seed").is_none());
    request["seed"] = serde_json::json!(1);
    let cfg: DpCatalogConfig = serde_json::from_value(request).unwrap();
    let first = DpGraphCatalog::export_from_store(&g, &cfg).unwrap();
    assert!((0..5).any(|_| DpGraphCatalog::export_from_store(&g, &cfg).unwrap() != first));
}

#[test]
fn parameters_that_would_void_the_guarantee_are_refused() {
    let g = chain(&[]);
    let gaussian = |epsilon: f64, delta: f64| DpCatalogConfig {
        epsilon,
        delta,
        mechanism: DpNoiseMechanism::Gaussian,
        ..person_config(1.0)
    };
    for bad in [
        // The Gaussian formula is proven for epsilon < 1 in each share of the budget.
        gaussian(5.0, 1e-5),
        gaussian(2.86, 1e-5),
        // Scales that overflow, which used to be read as "no noise".
        gaussian(1.0, 1e-320),
        gaussian(1.0, 0.0),
        person_config(1e-320),
        person_config(f64::INFINITY),
        person_config(f64::NAN),
        person_config(0.0),
    ] {
        let got = DpGraphCatalog::export_from_store(&g, &bad);
        assert!(matches!(got, Err(DpCatalogError::InvalidParameter(_))), "{bad:?} gave {got:?}");
    }
    assert!(DpGraphCatalog::export_from_store(&g, &gaussian(2.8, 1e-5)).is_ok());
    assert!(DpGraphCatalog::export_from_store(&g, &person_config(5.0)).is_ok());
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
    for _ in 0..40 {
        let cfg = DpCatalogConfig {
            epsilon: 0.05,
            delta: 0.0,
            model: DpPrivacyModel::EdgeDp,
            mechanism: DpNoiseMechanism::Laplace,
            max_labels_per_node: 1,
            triples: vec![
                triple("Host", "EMITTED_ALERT", "Alert"),
                triple("Alert", "CONTACTED_IP", "IpAddr"),
            ],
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
        triples: vec![triple("Host", "EMITTED_ALERT", "Alert")],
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

    for topo in ["ldbc", "synthea_omop", "cyber_hub"] {
        let (store, workload) = build_topology_by_hub_skew(topo);
        let frontier = evaluate_privacy_plan_frontier(
            &store,
            &workload,
            &epsilons,
            DpPrivacyModel::EdgeDp,
            DpNoiseMechanism::Laplace,
            0.0,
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
        // Without noise the released statistics are the exact ones.
        assert!((inf_eps.median_q_error - 1.0).abs() < 1e-6);
        assert!((inf_eps.median_plan_regret - 1.0).abs() < 1e-6);
    }
}

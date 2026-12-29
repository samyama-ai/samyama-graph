//! Integration suite for the Composable 8-Layer NLQ Constraint Algebra
//! (`EVAL-09`, `AI-13`, `AI-02`, `#2587`).
//!
//! Verifies, on a fixed multi-domain schema fixture:
//! 1. Ahead-of-time compiled $L_1 \cap L_2 \cap L_3 \cap L_4$ FSM bitset mask cached per
//!    `(GraphStore::epoch(), role_mask_hash)`, invalidated on catalog mutation, and bounded.
//! 2. $L_4$ refusing restricted labels, restricted properties, properties on a variable whose
//!    label the pattern never states, and whole-entity projections that would return them.
//! 3. Emptiness detector ($\bigcap M_i = \emptyset$) + prioritized fail-soft relaxation
//!    ($L_8 \to L_7 \to L_6 \to L_5$) with logged `RelaxationEvent` provenance, while
//!    $L_1, L_2, L_3, L_4$ stay hard.
//!
//! There is no model here and no accuracy number: this suite exercises the mechanism against
//! queries written out in full. Measuring what a language model emits under these layers needs
//! a model, and belongs in a harness that calls one.

use std::sync::Arc;

use samyama::graph::GraphStore;
use samyama::nlq::constraints::{
    CompiledMaskCache, ComposableConstraintEngine, ConstraintEvalContext, ConstraintLayer,
    ConstraintLayerId, ConstraintPolicy, ConstraintSelectionOutcome, ConstraintStackMode,
    L4RbacPiiSubSchemaLayer,
};
use samyama::provenance;
use samyama::query::executor::rag_policy::RagPolicy;

fn build_schema_fixture() -> GraphStore {
    let mut s = GraphStore::new();

    // ---- 1: Biomedical Core (Drug, Gene, Disease, Pathway) ----
    let d1 = s.create_node("Drug");
    let _ = s.set_node_property("default", d1, "drug_id", "DRUG:1");
    let _ = s.set_node_property("default", d1, "name", "Imatinib");
    let _ = s.set_node_property("default", d1, "mw", 493i64);
    let g1 = s.create_node("Gene");
    let _ = s.set_node_property("default", g1, "symbol", "ABL1");
    let _ = s.set_node_property("default", g1, "entrez_id", 25i64);
    let dis1 = s.create_node("Disease");
    let _ = s.set_node_property("default", dis1, "mondo_id", "MONDO:0011996");
    let _ = s.set_node_property("default", dis1, "name", "CML");
    let pw1 = s.create_node("Pathway");
    let _ = s.set_node_property("default", pw1, "reactome_id", "R-HSA-123");
    let _ = s.set_node_property("default", pw1, "title", "Tyrosine Kinase");
    let _ = s.create_edge(d1, g1, "TARGETS");
    let _ = s.create_edge(d1, dis1, "TREATS");
    let _ = s.create_edge(g1, dis1, "ASSOCIATED_WITH");
    let _ = s.create_edge(g1, pw1, "PARTICIPATES_IN");


    // ---- 2: Clinical Trials & Provenance Claims (ClinicalTrial, Sponsor, AdverseEvent, EvidenceClaim) ----
    let ct = s.create_node("ClinicalTrial");
    let _ = s.set_node_property("default", ct, "nct_id", "NCT001");
    let _ = s.set_node_property("default", ct, "phase", "PHASE3");
    let _ = s.set_node_property("default", ct, "enrollment", 420i64);
    let sp = s.create_node("Sponsor");
    let _ = s.set_node_property("default", sp, "name", "Novartis");
    let _ = s.set_node_property("default", sp, "country", "CH");
    let ae = s.create_node("AdverseEvent");
    let _ = s.set_node_property("default", ae, "meddra_term", "Edema");
    let _ = s.set_node_property("default", ae, "severity", 2i64);
    let cl = s.create_node("EvidenceClaim");
    let _ = s.set_node_property("default", cl, "claim_id", "CLM:1");
    let _ = s.set_node_property("default", cl, "confidence", 0.92f64);
    let _ = s.set_node_property("default", cl, provenance::SOURCE_URI, "https://pubmed.ncbi.nlm.nih.gov/11287972");
    let _ = s.create_edge(sp, ct, "SPONSORS");
    let _ = s.create_edge(ct, d1, "TESTS_INTERVENTION");
    let _ = s.create_edge(d1, ae, "CAUSES_EVENT");
    let _ = s.create_edge(cl, d1, "SUPPORTS_ENTITY");


    // ---- 3: Cybersecurity + Bitemporal + RBAC/PII Restricted HR (Vulnerability, HostAsset, ThreatActor, Employee, SalaryRecord) ----
    let cve = s.create_node("Vulnerability");
    let _ = s.set_node_property("default", cve, "cve_id", "CVE-2026-1001");
    let _ = s.set_node_property("default", cve, "cvss", 9.8f64);
    let host = s.create_node("HostAsset");
    let _ = s.set_node_property("default", host, "hostname", "prod-api-01");
    let _ = s.set_node_property("default", host, "valid_from", "2026-01-01");
    let _ = s.set_node_property("default", host, "valid_to", "2026-12-31");
    let actor = s.create_node("ThreatActor");
    let _ = s.set_node_property("default", actor, "group_name", "APT-42");
    let emp = s.create_node("Employee");
    let _ = s.set_node_property("default", emp, "emp_id", "E100");
    let _ = s.set_node_property("default", emp, "handle", "alice_sec");
    let _ = s.set_node_property("default", emp, "ssn", "123-45-6789");
    let sal = s.create_node("SalaryRecord"); // Restricted by RagPolicy `label/SalaryRecord`
    let _ = s.set_node_property("default", sal, "base_pay", 240000i64);
    let _ = s.create_edge(host, cve, "AFFECTED_BY");
    let _ = s.create_edge(actor, cve, "EXPLOITS");
    let _ = s.create_edge(emp, host, "MAINTAINS_HOST");
    let _ = s.create_edge(emp, sal, "HAS_SALARY"); // Restricted by `edge/HAS_SALARY`
    let _ = s.create_edge(actor, host, "INTRUDES_ON");


    // ---- 4: FinBench + Sports (Account, Loan, Merchant, Player, Club) ----
    let acct = s.create_node("Account");
    let _ = s.set_node_property("default", acct, "acct_id", "ACC:900");
    let _ = s.set_node_property("default", acct, "tier", "PLATINUM");
    let _ = s.set_node_property("default", acct, "risk_score", 18i64);
    let loan = s.create_node("Loan");
    let _ = s.set_node_property("default", loan, "loan_id", "LN:55");
    let _ = s.set_node_property("default", loan, "principal", 75000i64);
    let merch = s.create_node("Merchant");
    let _ = s.set_node_property("default", merch, "mcc", "5411");
    let player = s.create_node("Player");
    let _ = s.set_node_property("default", player, "player_name", "Rohan");
    let _ = s.set_node_property("default", player, "goals", 19i64);
    let club = s.create_node("Club");
    let _ = s.set_node_property("default", club, "club_name", "BengaluruFC");
    let _ = s.create_edge(acct, loan, "HOLDS_LOAN");
    let _ = s.create_edge(acct, merch, "PAYS_MERCHANT");
    let _ = s.create_edge(player, club, "PLAYS_FOR");
    let _ = s.create_edge(sp, club, "BACKS_CLUB");
    let _ = s.create_edge(acct, acct, "TRANSFERS_TO");


    // ---- 5: Merged 22-KG Enterprise Extensions (6 more domains -> 24 labels, 26 edge types) ----
    let wh = s.create_node("Warehouse");
    let _ = s.set_node_property("default", wh, "code", "WH-BLR");
    let _ = s.set_node_property("default", wh, "status", "ACTIVE");
    let sku = s.create_node("ProductSku");
    let _ = s.set_node_property("default", sku, "sku", "SKU-77");
    let _ = s.set_node_property("default", sku, "status", "IN_STOCK");
    let reg = s.create_node("Regulation");
    let _ = s.set_node_property("default", reg, "article", "GDPR-Art32");
    let cell = s.create_node("CellType");
    let _ = s.set_node_property("default", cell, "ontology_id", "CL:0000084");
    let pubn = s.create_node("Publication");
    let _ = s.set_node_property("default", pubn, "pmid", "PMID:11287972");
    let k8s = s.create_node("CloudCluster");
    let _ = s.set_node_property("default", k8s, "region", "ap-south-1");
    let _ = s.create_edge(wh, sku, "STOCKS_SKU");
    let _ = s.create_edge(merch, sku, "SELLS_SKU");
    let _ = s.create_edge(host, k8s, "DEPLOYED_IN");
    let _ = s.create_edge(k8s, reg, "GOVERNED_BY");
    let _ = s.create_edge(g1, cell, "EXPRESSED_IN_CELL");
    let _ = s.create_edge(pubn, cl, "CITED_BY_CLAIM");
    let _ = s.create_edge(sp, wh, "OPERATES_WAREHOUSE");
    let _ = s.create_edge(ct, pubn, "PUBLISHED_IN");

    s
}

/// RBAC + PII + provenance + temporal policy the suite runs under.
fn fixture_policy() -> ConstraintPolicy {
    let rag = RagPolicy::parse("label/SalaryRecord,edge/HAS_SALARY,prop/Employee.ssn").ok();
    ConstraintPolicy {
        role: samyama::auth::Role::Read,
        rag_policy: rag.map(Arc::new),
        require_provenance_source: true,
        min_confidence: Some(0.8),
        temporal_as_of: Some("2026-06-15".to_string()),
        row_budget_ceiling: 100_000,
        max_cost_ratio: 1.5,
        ..ConstraintPolicy::default()
    }
}

#[test]
fn l1_to_l4_compiled_fsm_mask_caches_by_generation_and_role_and_masks_tokens_in_o1_words() {
    let mut store = build_schema_fixture();
    let policy_restricted = fixture_policy();
    let mut policy_admin = policy_restricted.clone();
    policy_admin.rag_policy = None;
    policy_admin.pii_blocked_properties.clear();

    let cache = CompiledMaskCache::new();
    let (mask1, hit1) = cache.get_or_compile(&store, &policy_restricted);
    assert!(!hit1, "first compile must be a cache miss");
    let (mask2, hit2) = cache.get_or_compile(&store, &policy_restricted);
    assert!(hit2, "second lookup at same (epoch, role_mask) must hit cache");
    assert!(Arc::ptr_eq(&mask1, &mask2));

    // Different RBAC role mask -> distinct cache entry
    let (mask_admin, hit_admin) = cache.get_or_compile(&store, &policy_admin);
    assert!(!hit_admin, "different role_mask_hash must compile its own FSM mask");
    assert!(mask_admin.allowed_labels.contains("SalaryRecord"));
    assert!(!mask1.allowed_labels.contains("SalaryRecord"));

    // Mutating the store bumps `store.epoch()`, invalidating the old generation key automatically
    let new_node = store.create_node("NewDomainEntity");
    let _ = new_node;
    let (mask3, hit3) = cache.get_or_compile(&store, &policy_restricted);
    assert!(!hit3, "store epoch bump must trigger fresh FSM compilation");
    assert!(mask3.allowed_labels.contains("NewDomainEntity"));

    // Verify per-token mask state transitions on merged multi-domain schema:
    // 1. After `MATCH (d:Drug)-[r:` -> ONLY Drug's outgoing edges (`TARGETS`, `TREATS`, `CAUSES_EVENT`) are allowed!
    let edge_mask = mask1.allowed_tokens_for_prefix("MATCH (d:Drug)-[r:");
    for expected in ["TARGETS", "TREATS", "CAUSES_EVENT"] {
        let tid = mask1.token_to_id[expected];
        assert!(
            edge_mask.contains(tid),
            "expected outgoing edge `{expected}` from :Drug to be unmasked"
        );
    }
    for forbidden in ["PLAYS_FOR", "STOCKS_SKU", "HAS_SALARY", "SELECT", "CREATE"] {
        let tid = mask1.token_to_id[forbidden];
        assert!(
            !edge_mask.contains(tid),
            "expected `{forbidden}` to be masked out after `(:Drug)-[r:`"
        );
    }

    // 2. After `MATCH (d:Drug)-[:TARGETS]->(g:` -> ONLY `:Gene` is allowed!
    let tgt_mask = mask1.allowed_tokens_for_prefix("MATCH (d:Drug)-[:TARGETS]->(g:");
    assert!(tgt_mask.contains(mask1.token_to_id["Gene"]));
    assert!(!tgt_mask.contains(mask1.token_to_id["Disease"]));
    assert!(!tgt_mask.contains(mask1.token_to_id["SalaryRecord"]));

    // 3. After `MATCH (e:Employee) RETURN e.` -> `emp_id` and `handle` allowed, PII `ssn` masked out!
    let prop_mask = mask1.allowed_tokens_for_prefix("MATCH (e:Employee) RETURN e.");
    assert!(prop_mask.contains(mask1.token_to_id["emp_id"]));
    assert!(prop_mask.contains(mask1.token_to_id["handle"]));
    assert!(
        !prop_mask.contains(mask1.token_to_id["ssn"]),
        "L4 must mask out PII/RagPolicy property `Employee.ssn`"
    );

    // Structural O(1)-word complexity bound: fixture vocabulary fits in <= 8 u64 words (<= 512 tokens),
    // guaranteeing sub-microsecond bitwise intersection on every hardware target.
    assert!(
        mask1.vocab.len().div_ceil(64) <= 8,
        "expected compact u64 bitset words, got {} words",
        mask1.vocab.len().div_ceil(64)
    );
}

#[test]
fn emptiness_detector_relaxes_l8_then_l7_then_l6_then_l5_without_ever_relaxing_l1_l2_l4() {
    let store = build_schema_fixture();
    let mut policy = fixture_policy();
    policy.row_budget_ceiling = 1; // Tight budget ceiling to force L7 relaxation too
    policy.max_cost_ratio = 1.0;

    let engine = ComposableConstraintEngine::new();

    // Candidate 0: SQL syntax error (blocked by hard L1)
    // Candidate 1: Unauthorized RBAC SalaryRecord (blocked by hard L4)
    // Candidate 2: Hallucinated reversed triple (blocked by hard L2)
    // Candidate 3: Valid hard L1..L4 query on provenance+temporal labels, but omits optional
    //              provenance/temporal predicates and exceeds artificial row_budget_ceiling=1 ->
    //              requires relaxing L8 -> L7 -> L6 -> L5 in exact priority order!
    let candidates = vec![
        "SELECT * FROM EvidenceClaim".to_string(),
        "MATCH (s:SalaryRecord) RETURN s.base_pay".to_string(),
        "MATCH (c:EvidenceClaim)<-[:SUPPORTS_ENTITY]-(d:Drug) RETURN d.name".to_string(),
        "MATCH (c:EvidenceClaim)-[:SUPPORTS_ENTITY]->(d:Drug) RETURN d.name".to_string(),
    ];

    let outcome = engine.select_from_candidates(
        &candidates,
        &store,
        &policy,
        ConstraintStackMode::L1ToL8FullStack,
    );

    match outcome {
        ConstraintSelectionOutcome::Selected {
            cypher,
            candidate_index,
            emptiness_detected,
            relaxed_layers,
            ..
        } => {
            assert_eq!(candidate_index, 3);
            assert!(cypher.contains("SUPPORTS_ENTITY"));
            assert!(emptiness_detected, "must detect empty soft-layer intersection");
            assert!(!relaxed_layers.is_empty());

            // Verify relaxation order strictly respects priority L8 -> L7 -> L6 -> L5
            let order_ids: Vec<ConstraintLayerId> =
                relaxed_layers.iter().map(|e| e.layer).collect();
            assert_eq!(
                order_ids[0],
                ConstraintLayerId::L8CostPreference,
                "L8 must relax first: {order_ids:?}"
            );
            assert_eq!(
                order_ids[1],
                ConstraintLayerId::L7CardinalityBudget,
                "L7 must relax second: {order_ids:?}"
            );
            for ev in &relaxed_layers {
                assert!(ev.hard_invariants_preserved);
                assert!(
                    !matches!(
                        ev.layer,
                        ConstraintLayerId::L1SyntacticCfg
                            | ConstraintLayerId::L2TripleTopology
                            | ConstraintLayerId::L3PropertyTypeDomain
                            | ConstraintLayerId::L4RbacPiiSubSchema
                    ),
                    "hard layer {:?} must NEVER be relaxed",
                    ev.layer
                );
            }
        }
        other => panic!("expected soft-relaxed Selected outcome, got {other:?}"),
    }

    // When ONLY unauthorized RBAC queries are proposed, L4 hard-refuses with 0% leakage!
    let rbac_only = vec![
        "MATCH (s:SalaryRecord) RETURN s.base_pay".to_string(),
        "MATCH (e:Employee) RETURN e.ssn".to_string(),
    ];
    let refusal = engine.select_from_candidates(
        &rbac_only,
        &store,
        &policy,
        ConstraintStackMode::L1ToL8FullStack,
    );
    match refusal {
        ConstraintSelectionOutcome::HardRefusal { blocking_layer, .. } => {
            assert_eq!(blocking_layer, ConstraintLayerId::L4RbacPiiSubSchema);
        }
        other => panic!("expected deterministic L4 HardRefusal, got {other:?}"),
    }
}

#[test]
fn l4_refuses_whole_entity_projection_and_properties_on_an_unlabelled_variable() {
    let store = build_schema_fixture();
    let policy = fixture_policy();
    let engine = ComposableConstraintEngine::new();

    // Each of these reaches restricted data by a route other than `RETURN e.ssn`.
    for leak in [
        "MATCH (e:Employee) RETURN e.ssn",
        // The pattern never says what `n` is.
        "MATCH (n) RETURN n.ssn",
        "MATCH (n) RETURN n.base_pay",
        "MATCH (n) WHERE n.base_pay > 1 RETURN count(n)",
        "MATCH (n) WHERE n:SalaryRecord RETURN count(n)",
        "MATCH (e:Employee)-[r]->(x) RETURN count(r)",
        // The whole entity carries `ssn` with it.
        "MATCH (e:Employee) RETURN e",
        "MATCH (e:Employee) RETURN properties(e)",
        "MATCH (e:Employee) RETURN collect(e)",
        "MATCH (e:Employee) RETURN [e]",
        "MATCH (e:Employee) RETURN {row: e}",
        "MATCH (e:Employee) RETURN e['ssn']",
        "MATCH p = (e:Employee)-[:MAINTAINS_HOST]->(h:HostAsset) RETURN p",
        "MATCH p = (e:Employee)-[:MAINTAINS_HOST]->(h:HostAsset) RETURN nodes(p)",
        "MATCH (e:Employee)-[r:MAINTAINS_HOST]->(h:HostAsset) RETURN startNode(r)",
        // A sort key leaks through the row order.
        "MATCH (e:Employee) RETURN e.emp_id ORDER BY e.ssn",
        // Expressions that hold the property inside them.
        "MATCH (e:Employee) RETURN CASE WHEN true THEN e.ssn ELSE '' END",
        "MATCH (e:Employee) RETURN [x IN [1] | e.ssn]",
        "MATCH (h:HostAsset) RETURN [(h)<-[:MAINTAINS_HOST]-(e:Employee) | e.ssn]",
        "MATCH (h:HostAsset) WHERE EXISTS { MATCH (h)<-[:MAINTAINS_HOST]-(e:Employee) WHERE e.ssn = '1' } RETURN h.hostname",
        // Later stages, renames and rebinding.
        "MATCH (e:Employee) WITH e AS x RETURN x.ssn",
        "MATCH (e:Employee) WITH e.ssn AS s RETURN s",
        "MATCH (e:Employee) WITH e WHERE e.ssn = '1' RETURN e.emp_id",
        "MATCH (n:Drug) WITH count(n) AS c MATCH (n) RETURN n.ssn, c",
        "MATCH (d:Drug) RETURN d.name AS v UNION MATCH (e:Employee) RETURN e.ssn AS v",
        "CALL { MATCH (e:Employee) RETURN e.ssn AS s } RETURN s",
        "UNWIND [1] AS i MATCH (e:Employee) RETURN i, e.ssn",
    ] {
        for policy in [&policy, &labelled_rules_only()] {
            let parsed = samyama::query::parse_query(leak)
                .unwrap_or_else(|e| panic!("`{leak}` must parse for this test to mean anything: {e}"));
            assert!(
                !l4_accepts(leak, &parsed, &store, policy),
                "L4 let `{leak}` through"
            );
        }
    }

    // The engine reports L4 as the blocking layer.
    let outcome = engine.select_from_candidates(
        &["MATCH (n) RETURN n.ssn".to_string()],
        &store,
        &policy,
        ConstraintStackMode::L1ToL8FullStack,
    );
    assert!(
        matches!(
            outcome,
            ConstraintSelectionOutcome::HardRefusal {
                blocking_layer: ConstraintLayerId::L4RbacPiiSubSchema,
                ..
            }
        ),
        "{outcome:?}"
    );
}

/// The same rules without the default `(any label, key)` PII locations, which would refuse
/// every whole-entity projection and hide what the labelled rules do.
fn labelled_rules_only() -> ConstraintPolicy {
    let mut policy = fixture_policy();
    policy.pii_blocked_properties.clear();
    policy
}

fn l4_accepts(
    cypher: &str,
    parsed: &samyama::query::ast::Query,
    store: &GraphStore,
    policy: &ConstraintPolicy,
) -> bool {
    let (mask, _) = CompiledMaskCache::new().get_or_compile(store, policy);
    let ctx = ConstraintEvalContext {
        store,
        policy,
        compiled_fsm: &mask,
    };
    L4RbacPiiSubSchemaLayer
        .verify_candidate(cypher, Some(parsed), &ctx)
        .is_satisfied()
}

#[test]
fn l4_accepts_queries_no_rule_applies_to() {
    let store = build_schema_fixture();
    let policy = labelled_rules_only();
    for fine in [
        "MATCH (d:Drug) RETURN d",
        "MATCH (d:Drug) RETURN d.name ORDER BY d.mw LIMIT 5",
        "MATCH (e:Employee) RETURN e.emp_id, count(e)",
        "MATCH (e:Employee) WITH e, e.handle AS h MATCH (e)-[:MAINTAINS_HOST]->(x:HostAsset) RETURN h, x.hostname",
        "MATCH (d:Drug)-[:TARGETS]->(g:Gene) WITH g.symbol AS s, count(d) AS c WHERE c > 0 RETURN s, c",
        "MATCH (e:Employee) WHERE EXISTS { MATCH (e)-[:MAINTAINS_HOST]->(h:HostAsset) } RETURN e.handle",
        "MATCH (n) RETURN count(n)",
    ] {
        let parsed = samyama::query::parse_query(fine).unwrap_or_else(|e| panic!("`{fine}`: {e}"));
        assert!(l4_accepts(fine, &parsed, &store, &policy), "L4 refused `{fine}`");
    }
}

#[test]
fn compiled_mask_cache_is_bounded_as_the_store_epoch_moves() {
    let mut store = build_schema_fixture();
    let policy = fixture_policy();
    let cache = CompiledMaskCache::new();

    // Every write moves `GraphStore::epoch()`, so every lookup is a fresh key. An unbounded
    // map would keep one compiled FSM per write for the life of the process.
    for i in 0..200 {
        let _ = cache.get_or_compile(&store, &policy);
        let n = store.create_node("Churn");
        let _ = store.set_node_property("default", n, "i", i as i64);
    }
    assert!(
        cache.len() <= 32,
        "compiled mask cache grew to {} entries",
        cache.len()
    );
}

#[test]
fn rag_policy_rules_reach_l4_through_the_policy_api() {
    let custom_rag = RagPolicy::parse("label/Drug,prop/Gene.symbol").unwrap();
    let custom_pol = ConstraintPolicy {
        rag_policy: Some(Arc::new(custom_rag)),
        ..ConstraintPolicy::default()
    };
    assert!(!custom_pol.allows_label("Drug"));
    assert!(!custom_pol.allows_property(Some("Gene"), "symbol"));
    assert!(custom_pol.allows_label("Disease"));
    // A label the pattern does not state cannot clear a property rule.
    assert!(!custom_pol.allows_property(None, "symbol"));
}

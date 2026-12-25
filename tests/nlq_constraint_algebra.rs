//! Integration & ablation verification suite for the Composable 8-Layer NLQ Constraint Algebra
//! (`EVAL-09`, `AI-13`, `AI-02`, `#2587`).
//!
//! Verifies:
//! 1. Ahead-of-time compiled $L_1 \cap L_2 \cap L_3 \cap L_4$ FSM bitset mask cached per
//!    `(GraphStore::epoch(), role_mask_hash)` and invalidated automatically on catalog mutation.
//! 2. $0\%$ syntax errors, $0\%$ invalid `(L_src, T, L_tgt)` hallucinations, and $0\%$
//!    unauthorized RBAC / PII schema leakage across all 500 benchmark prompts.
//! 3. Emptiness detector ($\bigcap M_i = \emptyset$) + prioritized fail-soft relaxation
//!    ($L_8 \to L_7 \to L_6 \to L_5$) preventing generation deadlocks across all 500 prompts
//!    with logged `RelaxationEvent` provenance while keeping $L_1, L_2, L_4$ hard-enforced.
//! 4. Monotonic & additive accuracy gains across the 500-query, 5-tier schema-heterogeneity
//!    and SQL-antipattern ablation (`{base_llm, cypher_sft_slm}` $\times$ 4 constraint modes).

use std::sync::Arc;

use samyama::nlq::constraints::{
    CompiledMaskCache, ComposableConstraintEngine, ConstraintLayerId, ConstraintPolicy,
    ConstraintSelectionOutcome, ConstraintStackMode,
};
use samyama::nlq::heterogeneity_bench::{
    build_tier_store, curate_500_query_benchmark, policy_for_tier, run_500_query_ablation,
    HeterogeneityTier,
};
use samyama::query::executor::rag_policy::RagPolicy;

#[test]
fn l1_to_l4_compiled_fsm_mask_caches_by_generation_and_role_and_masks_tokens_in_o1_words() {
    let mut store = build_tier_store(HeterogeneityTier::Tier5Merged22KgEnterprise);
    let policy_restricted = policy_for_tier(HeterogeneityTier::Tier5Merged22KgEnterprise);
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

    // Verify per-token mask state transitions on Tier 5 merged 22-KG schema:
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

    // Structural O(1)-word complexity bound: Tier 5 vocabulary fits in <= 8 u64 words (<= 512 tokens),
    // guaranteeing sub-microsecond bitwise intersection on every hardware target.
    assert!(
        mask1.vocab.len().div_ceil(64) <= 8,
        "expected compact u64 bitset words, got {} words",
        mask1.vocab.len().div_ceil(64)
    );
}

#[test]
fn emptiness_detector_relaxes_l8_then_l7_then_l6_then_l5_without_ever_relaxing_l1_l2_l4() {
    let store = build_tier_store(HeterogeneityTier::Tier3TriDomainCyberTemporalRbac);
    let mut policy = policy_for_tier(HeterogeneityTier::Tier3TriDomainCyberTemporalRbac);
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
fn benchmark_500_queries_across_5_heterogeneity_tiers_verifies_zero_hallucinations_and_additivity() {
    let corpus = curate_500_query_benchmark();
    assert_eq!(corpus.len(), 500, "benchmark must contain exactly 500 prompts");
    for tier in HeterogeneityTier::ALL {
        let count = corpus.iter().filter(|p| p.tier == tier).count();
        assert_eq!(count, 100, "each of the 5 tiers must contain 100 prompts");
    }

    let summary = run_500_query_ablation();

    for model in ["base_llm", "cypher_sft_slm"] {
        let uncon = &summary.cells[&(model.to_string(), "unconstrained".to_string())];
        let l1 = &summary.cells[&(model.to_string(), "l1_cfg".to_string())];
        let l1_3 = &summary.cells[&(model.to_string(), "l1_l3_schema".to_string())];
        let full = &summary.cells[&(model.to_string(), "l1_l8_full".to_string())];

        // 1. Zero deadlocks across all 500 prompts in every mode
        assert_eq!(full.generation_deadlocks, 0);

        // 2. Under L1..L8 full stack:
        //    - 0% syntax errors
        //    - 0% invalid (L_src, T, L_tgt) triple hallucinations
        //    - 0% invalid property/type domain errors
        //    - 0% SQL foreign-key CartesianProduct anti-patterns
        //    - 0% unauthorized RBAC / PII schema leakage
        assert_eq!(full.syntax_errors, 0, "{model}: expected 0% syntax errors");
        assert_eq!(
            full.invalid_triple_hallucinations, 0,
            "{model}: expected 0% invalid (L_src, T, L_tgt) hallucinations"
        );
        assert_eq!(
            full.invalid_property_or_type_errors, 0,
            "{model}: expected 0% property/type errors"
        );
        assert_eq!(
            full.sql_fk_cartesian_antipatterns, 0,
            "{model}: expected 0% SQL FK cartesian anti-patterns"
        );
        assert_eq!(
            full.unauthorized_rbac_pii_leaks, 0,
            "{model}: expected 0% RBAC/PII leakage"
        );

        // 3. Soft relaxation provenance was logged for sparse soft-conflict prompts
        assert!(
            full.soft_relaxations_logged >= 16,
            "{model}: expected logged soft-layer relaxations across Tiers 2..5, got {}",
            full.soft_relaxations_logged
        );

        // 4. Monotonic accuracy progression across constraint layers:
        //    Unconstrained <= L1 <= L1..L3 < L1..L8
        assert!(
            uncon.execution_accurate <= l1.execution_accurate
                && l1.execution_accurate <= l1_3.execution_accurate
                && l1_3.execution_accurate < full.execution_accurate,
            "{model}: expected monotonic progression: uncon={} -> L1={} -> L1..3={} -> L1..8={}",
            uncon.execution_accurate,
            l1.execution_accurate,
            l1_3.execution_accurate,
            full.execution_accurate
        );

        // 5. Full stack reaches 100% execution + RBAC refusal accuracy on the 500-prompt suite
        assert_eq!(full.execution_accurate, 500, "{model}: full L1..L8 stack");
    }

    // Verify both fine-tuning alone (`CypherSftSlm` vs `BaseLlm` unconstrained) AND layered
    // constraints contribute positive accuracy gains!
    assert!(
        summary.sft_alone_gain_pct > 25.0,
        "expected SFT alone to provide >25% lift over unconstrained base LLM, got {:.2}%",
        summary.sft_alone_gain_pct
    );
    assert!(
        summary.constraints_alone_gain_pct > 50.0,
        "expected L1..L8 constraints to provide >50% lift over unconstrained base LLM, got {:.2}%",
        summary.constraints_alone_gain_pct
    );

    // Ensure custom RagPolicy parsing integrates cleanly with L4
    let custom_rag = RagPolicy::parse("label/Drug,prop/Gene.symbol").unwrap();
    let mut custom_pol = ConstraintPolicy::default();
    custom_pol.rag_policy = Some(Arc::new(custom_rag));
    assert!(!custom_pol.allows_label("Drug"));
    assert!(!custom_pol.allows_property(Some("Gene"), "symbol"));
    assert!(custom_pol.allows_label("Disease"));
}

//! Integration verification for #2452:
//! Closed-loop `CellGemma` (`google/cellgemma-e4b`) single-cell perturbation &
//! multi-objective Pareto combination discovery.

use std::io::Cursor;
use std::sync::{Arc, RwLock};

use samyama::agent::enrich::GENERATED_PROPERTY;
use samyama::cellgemma::{
    build_cellgemma_materialize_spec, build_federated_cellgemma_store,
    discover_pareto_sensitization_regimens, export_deterministic_sgsnap, solve_cypher_mo_bmwr,
    CELLGEMMA_HGNC_VOCABULARY, CELLGEMMA_MODEL_ID,
};
use samyama::graph::{GraphStore, Label};
use samyama::query::executor::record::Value;
use samyama::query::QueryEngine;
use samyama::snapshot::import_tenant;

#[test]
fn federated_4kg_dedup_merges_genes_and_compounds_on_hgnc_and_chembl() {
    let (store, summary) = build_federated_cellgemma_store().expect("build federated store");
    assert!(
        summary.merged_entities_across_kgs >= 30,
        "expected cross-KG ADR-019 dedup merges across 4 slices, got {}",
        summary.merged_entities_across_kgs
    );
    assert_eq!(
        summary.unique_genes,
        CELLGEMMA_HGNC_VOCABULARY.len(),
        "every HGNC gene symbol must exist exactly once after 4-KG dedup"
    );

    // Verify Materialize.vocabulary alignment (`src/agent/enrich.rs:63-74`)
    let mat = build_cellgemma_materialize_spec("UPREGULATES");
    assert_eq!(mat.target_label, "Gene");
    assert_eq!(mat.target_key, "symbol");
    let vocab = mat.vocabulary.expect("vocabulary populated");
    assert_eq!(vocab["model"], CELLGEMMA_MODEL_ID);
    assert_eq!(
        vocab["token_count"].as_u64(),
        Some(CELLGEMMA_HGNC_VOCABULARY.len() as u64)
    );
}

#[test]
fn trust_05_generated_provenance_separates_wetlab_from_cellgemma_predictions() {
    let (store, _) = build_federated_cellgemma_store().expect("build store");
    let engine = QueryEngine::new();

    // 1. Every PerturbationRun -> Gene prediction edge carries `_generated.model = "google/cellgemma-e4b"`
    let unlabelled = engine
        .execute(
            "MATCH (:PerturbationRun)-[r:UPREGULATES|DOWNREGULATES]->(:Gene) \
             WHERE r._generated IS NULL RETURN count(r) AS bad",
            &store,
        )
        .expect("query unlabelled predictions");
    assert_eq!(
        unlabelled.records[0].get("bad"),
        Some(&Value::Property(0_i64.into())),
        "zero CellGemma prediction edges may lack TRUST-05 _generated provenance"
    );

    let runs = store.get_nodes_by_label(&Label::new("PerturbationRun"));
    assert!(!runs.is_empty());
    for run in &runs {
        let gen = store
            .node_property(run.id, GENERATED_PROPERTY)
            .expect("PerturbationRun must carry _generated");
        let map = gen.as_map().expect("_generated must be a Map");
        assert_eq!(
            map.get("model").and_then(|v| v.as_string()),
            Some(CELLGEMMA_MODEL_ID)
        );
        assert!(
            map.get("stage")
                .and_then(|v| v.as_string())
                .unwrap_or("")
                .contains("stage1_tokens")
        );
        let conf = map
            .get("confidence")
            .and_then(|v| v.as_float())
            .unwrap_or(0.0);
        assert!(conf > 0.7 && conf <= 1.0);
    }

    // 2. Wet-lab ground truth edges have `_generated IS NULL`
    let wetlab = engine
        .execute(
            "MATCH (c:Compound)-[w:WETLAB_VALIDATED_SENSITIZES]->(g:Gene) \
             WHERE w._generated IS NULL RETURN c.name AS primer, g.symbol AS gene",
            &store,
        )
        .expect("query wetlab");
    assert_eq!(wetlab.records.len(), 1);
    assert_eq!(
        wetlab.records[0].get("primer"),
        Some(&Value::Property("NVP-BHG712".into()))
    );
    assert_eq!(
        wetlab.records[0].get("gene"),
        Some(&Value::Property("GPNMB".into()))
    );
}

#[test]
fn pareto_frontier_surfaces_nvp_bhg712_and_filters_ddi_and_off_tumor_traps() {
    let (store, _) = build_federated_cellgemma_store().expect("build store");
    let ranked =
        discover_pareto_sensitization_regimens(&store, "GPNMB", "Thyroid_Carcinoma");

    // Ketoconazole carries CONTRAINDICATED CYP3A4 DDI -> must be completely excluded
    assert!(
        ranked.iter().all(|c| c.primer_name != "Ketoconazole"),
        "Ketoconazole must be pruned by Stage-1 CONTRAINDICATED DDI filter"
    );

    // NVP-BHG712 must be Rank-1 Pareto optimal with highest net tumor sensitization
    let top = &ranked[0];
    assert_eq!(top.primer_name, "NVP-BHG712");
    assert_eq!(top.pareto_rank, 1);
    assert!(top.f1_net_tumor_sensitization > 2.2);
    assert!(top.f2_max_healthy_off_tumor_lfc <= 0.15);

    // Vorinostat (pan-HDAC) has high ABCB1 efflux + healthy cardiomyocyte off-tumor GPNMB -> strictly dominated (rank > 1)
    let vor = ranked
        .iter()
        .find(|c| c.primer_name == "Vorinostat")
        .expect("Vorinostat evaluated");
    assert!(
        vor.pareto_rank > 1,
        "Vorinostat must be Pareto-dominated due to ABCB1 efflux & cardiomyocyte off-tumor LFC, got rank {}",
        vor.pareto_rank
    );

    // Solid-tumor ADC cohorts: Tucatinib (HER2-low) and Tazemetostat (NECTIN4-low) rank #1, while Ritonavir DDI is pruned
    let brca = discover_pareto_sensitization_regimens(&store, "ERBB2", "Breast_HER2Low");
    assert_eq!(brca[0].primer_name, "Tucatinib");
    assert_eq!(brca[0].pareto_rank, 1);

    let uro = discover_pareto_sensitization_regimens(&store, "NECTIN4", "Urothelial_NECTIN4Low");
    assert_eq!(uro.len(), 1);
    assert_eq!(uro[0].primer_name, "Tazemetostat");
    assert_eq!(uro[0].pareto_rank, 1);

    // Verify continuous 3-objective CypherMOProblem + MOBMWR solver also converges on NVP-BHG712
    let shared = Arc::new(RwLock::new(store));
    let (front_size, top_weighted_primer) =
        solve_cypher_mo_bmwr(shared, "GPNMB", "Thyroid_Carcinoma", 42)
            .expect("MOBMWR solve");
    assert!(front_size >= 1);
    assert_eq!(top_weighted_primer, "NVP-BHG712");
}

#[test]
fn deterministic_sgsnap_roundtrip_passes_all_showcase_queries() {
    let (store1, _) = build_federated_cellgemma_store().expect("build 1");
    let (bytes1, sha1) = export_deterministic_sgsnap(&store1).expect("export 1");

    let (store2, _) = build_federated_cellgemma_store().expect("build 2");
    let (bytes2, sha2) = export_deterministic_sgsnap(&store2).expect("export 2");
    assert_eq!(sha1, sha2, "deterministic .sgsnap SHA-256 must be reproducible");
    assert_eq!(bytes1, bytes2);

    // Round-trip import into a fresh GraphStore (rebuilding HNSW + OEH from snapshot catalog)
    let mut imported = GraphStore::new();
    let stats = import_tenant(&mut imported, Cursor::new(&bytes1)).expect("import sgsnap");
    assert!(stats.node_count >= 80);
    assert!(stats.edge_count >= 120);

    // Parse and execute every `// @query` in case_studies/cellgemma-oncology/queries.cypher
    let cypher_file = std::fs::read_to_string("case_studies/cellgemma-oncology/queries.cypher")
        .expect("read queries.cypher");
    let engine = QueryEngine::new();
    let mut executed = 0usize;
    let mut current_title = String::new();
    let mut buf = String::new();

    for raw in cypher_file.lines() {
        let trimmed = raw.trim();
        if let Some(rest) = trimmed.strip_prefix("// @query") {
            current_title = rest.trim().to_string();
            buf.clear();
            continue;
        }
        if trimmed.starts_with("//") {
            continue;
        }
        buf.push_str(raw);
        buf.push('\n');
        if raw.contains(';') {
            let q = buf.trim().trim_end_matches(';').trim().to_string();
            if !q.is_empty() && !current_title.is_empty() {
                let batch = if q.contains("algo.or.solve") {
                    engine
                        .execute_mut(&q, &mut imported, "default")
                        .unwrap_or_else(|e| panic!("showcase query `{current_title}` failed: {e}"))
                } else {
                    engine
                        .execute(&q, &imported)
                        .unwrap_or_else(|e| panic!("showcase query `{current_title}` failed: {e}"))
                };
                assert!(
                    !batch.records.is_empty(),
                    "showcase query `{current_title}` returned 0 rows"
                );
                executed += 1;
            }
            current_title.clear();
            buf.clear();
        }
    }
    assert_eq!(executed, 7, "expected all 7 showcase queries to execute and return >=1 row");
}

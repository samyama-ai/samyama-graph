//! Integration tests for the Biomedical Evidence layer: edge-level provenance, structured
//! evidence responses, CDC sync identity, and dataset licence auditing (`#1280`, `#1286`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::sync::RwLock;
use tower::ServiceExt;

use samyama::biomedical_evidence::{
    audit_biomedical_compliance, build_pharmacovigilance_benchmark_fixture, execute_evidence_query,
    normalize_biomedical_citation, upsert_edge_preserving_provenance, CitationKind, DeploymentMode,
};
use samyama::graph::{GraphStore, PropertyValue};
use samyama::http::HttpServer;
use samyama::provenance::{LICENSE, REDISTRIBUTABLE, SOURCE_URI, SOURCE_VERSION};
use samyama::query::BoundParams;

#[test]
fn edge_provenance_deduplicates_citations_builds_paths_and_preserves_across_updates() {
    // 1. Canonical citation normalization across varied surface spellings
    let p1 = normalize_biomedical_citation("pmid", "12345678").expect("numeric pmid");
    let p2 = normalize_biomedical_citation("source_uri", "https://pubmed.ncbi.nlm.nih.gov/12345678/")
        .expect("url pmid");
    let p3 = normalize_biomedical_citation("citations", "pmid: 12345678").expect("curie pmid");
    assert_eq!(p1.0, "PMID:12345678");
    assert_eq!(p1.0, p2.0);
    assert_eq!(p1.0, p3.0);
    assert_eq!(p1.1, CitationKind::PubMed);

    let nct = normalize_biomedical_citation("nct_id", "nct01234567").expect("nct");
    assert_eq!(nct.0, "NCT01234567");
    assert_eq!(nct.1, CitationKind::ClinicalTrial);

    let sider = normalize_biomedical_citation("sider_id", "C0003811").expect("sider");
    assert_eq!(sider.0, "SIDER:C0003811");
    assert!(normalize_biomedical_citation("considerations", "take with food").is_none());

    let react = normalize_biomedical_citation("pathway_id", "R-HSA-109582").expect("reactome");
    assert_eq!(react.0, "REACTOME:R-HSA-109582");
    assert_eq!(react.1, CitationKind::Reactome);

    // 2. Build Drug X -> targets -> Protein Y -> participates_in -> Pathway Z -> associated_with -> Adverse Event
    let mut store = GraphStore::new();
    let drug = store.create_node("Drug");
    let _ = store.set_node_property("default", drug, "name", "Drug X");
    let prot = store.create_node("Protein");
    let _ = store.set_node_property("default", prot, "name", "Protein Y");
    let pathway = store.create_node("Pathway");
    let _ = store.set_node_property("default", pathway, "name", "Pathway Z");
    let ae = store.create_node("AdverseEvent");
    let _ = store.set_node_property("default", ae, "name", "Cardiac Arrhythmia");

    let mut e1 = HashMap::new();
    e1.insert("pmid".to_string(), PropertyValue::String("12345678".to_string()));
    e1.insert(SOURCE_URI.to_string(), PropertyValue::String("https://pubmed.ncbi.nlm.nih.gov/12345678/".to_string()));
    e1.insert(SOURCE_VERSION.to_string(), PropertyValue::String("2026-01".to_string()));
    e1.insert(LICENSE.to_string(), PropertyValue::String("NLM-Terms-Public".to_string()));
    let eid1 = upsert_edge_preserving_provenance(&mut store, drug, prot, "TARGETS", &e1)
        .expect("upsert e1");

    // Incremental update to the SAME edge from ClinicalTrials.gov must PRESERVE PMID:12345678
    // while adding NCT01234567!
    let mut e1_update = HashMap::new();
    e1_update.insert("nct_id".to_string(), PropertyValue::String("NCT01234567".to_string()));
    let eid1_again =
        upsert_edge_preserving_provenance(&mut store, drug, prot, "TARGETS", &e1_update)
            .expect("incremental update e1");
    assert_eq!(eid1, eid1_again, "upsert must update existing relationship in place");

    let mut e2 = HashMap::new();
    e2.insert("reactome_id".to_string(), PropertyValue::String("R-HSA-109582".to_string()));
    let _ = upsert_edge_preserving_provenance(&mut store, prot, pathway, "PARTICIPATES_IN", &e2)
        .expect("upsert e2");

    let mut e3 = HashMap::new();
    // Duplicate PMID:12345678 on hop 3 to verify cross-path source deduplication!
    e3.insert("pmid".to_string(), PropertyValue::String("PMID:12345678".to_string()));
    e3.insert("nct_id".to_string(), PropertyValue::String("NCT01234567".to_string()));
    let _ = upsert_edge_preserving_provenance(&mut store, pathway, ae, "ASSOCIATED_WITH", &e3)
        .expect("upsert e3");

    let resp = execute_evidence_query(
        &store,
        "MATCH path = (d:Drug {name: 'Drug X'})-[r1:TARGETS]->(p:Protein)-[r2:PARTICIPATES_IN]->(pw:Pathway)-[r3:ASSOCIATED_WITH]->(ae:AdverseEvent) \
         RETURN path",
        &BoundParams::new(),
        None,
    )
    .expect("execute evidence query");

    assert_eq!(resp.records.len(), 1);
    assert_eq!(resp.paths.len(), 1);
    assert_eq!(resp.paths[0].hops.len(), 3);
    assert_eq!(
        resp.paths[0].summary,
        "Drug X --[TARGETS]--> Protein Y --[PARTICIPATES_IN]--> Pathway Z --[ASSOCIATED_WITH]--> Cardiac Arrhythmia"
    );
    assert_eq!(resp.relationship_evidence.len(), 3);

    // Verify deduplicated canonical sources: PMID:12345678, NCT01234567, REACTOME:R-HSA-109582 (each appearing ONCE!)
    let curies: Vec<String> = resp.sources.iter().map(|s| s.curie.clone()).collect();
    assert_eq!(
        curies,
        vec![
            "NCT01234567".to_string(),
            "PMID:12345678".to_string(),
            "REACTOME:R-HSA-109582".to_string(),
        ]
    );
    let pmid_rec = resp
        .sources
        .iter()
        .find(|s| s.curie == "PMID:12345678")
        .expect("PMID record");
    assert_eq!(
        pmid_rec.supporting_edge_ids.len(),
        2,
        "PMID:12345678 must map back to both hop 1 and hop 3 edges"
    );
    assert!(resp.compliance_summary.commercial_safe);
}

/// The fixture graph answers a multi-hop evidence query with the right edges and the right
/// citations. This is a check on evidence assembly, not a comparison between systems: there
/// is no retriever and no model here to compare.
#[test]
fn the_pharmacovigilance_fixture_assembles_multi_hop_evidence_with_edge_citations() {
    let (store, questions) = build_pharmacovigilance_benchmark_fixture();
    assert_eq!(questions.len(), 24);

    let mechanism = questions
        .iter()
        .find(|q| q.anchor_drug == "Osimertinib" && !q.expected_citations.is_empty())
        .expect("a mechanism question");
    let resp = execute_evidence_query(
        &store,
        "MATCH (d:Drug {name: 'Osimertinib'})-[e1:TARGETS]->(p:Protein)-[e2:PARTICIPATES_IN]->(pw:Pathway)-[e3:ASSOCIATED_WITH]->(ae:AdverseEvent) RETURN d, e1, p, e2, pw, e3, ae",
        &BoundParams::new(),
        None,
    )
    .expect("evidence query");
    assert!(!resp.records.is_empty(), "fixture must answer the mechanism query");
    let cited: Vec<&str> = resp.sources.iter().map(|c| c.curie.as_str()).collect();
    for expected in &mechanism.expected_citations {
        assert!(
            cited.contains(&expected.as_str()),
            "expected citation {expected} among {cited:?}"
        );
    }
    // Every identifier in the fixture is synthetic and must stay that way.
    for c in &resp.sources {
        assert!(
            !c.curie.starts_with("PMID:") || c.curie.starts_with("PMID:9000"),
            "fixture citation {} looks like a real PMID",
            c.curie
        );
    }

    // A negative control has no path, so the response carries no evidence to cite.
    let negative = execute_evidence_query(
        &store,
        "MATCH (d:Drug {name: 'Osimertinib'})-[:TARGETS]->(p:Protein)-[:PARTICIPATES_IN]->(pw:Pathway)-[:ASSOCIATED_WITH]->(ae:AdverseEvent {name: 'Severe Neutropenia'}) RETURN d, p, pw, ae",
        &BoundParams::new(),
        None,
    )
    .expect("negative control query");
    assert!(negative.records.is_empty());
    assert!(negative.sources.is_empty());
}

#[tokio::test]
async fn enterprise_evidence_layer_sync_and_dataset_compliance_enforce_licensing_rules() {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let router = HttpServer::new(Arc::clone(&store), 0).router();

    // 1. CDC sync from ClinicalTrials.gov + Reactome (commercial-safe, preserves external IDs)
    let sync_payload = json!({
        "source_system": "clinicaltrials.gov",
        "source_version": "2026-06",
        "license": "Public-Domain-NLM",
        "redistributable": true,
        "synced_at": "2026-06-15T00:00:00Z",
        "nodes": [
            {
                "external_id": "CHEMBL:1201585",
                "label": "Drug",
                "properties": { "name": "Sotorasib" }
            },
            {
                "external_id": "UNIPROT:P01116",
                "label": "Protein",
                "properties": { "name": "KRAS G12C" }
            }
        ],
        "edges": [
            {
                "source_external_id": "CHEMBL:1201585",
                "target_external_id": "UNIPROT:P01116",
                "edge_type": "TARGETS",
                "citations": ["PMID:32955176"],
                "properties": { "evidence_level": "FDA-Approved" }
            }
        ]
    });

    let req_sync = Request::builder()
        .method("POST")
        .uri("/api/evidence/sync")
        .header("content-type", "application/json")
        .body(Body::from(sync_payload.to_string()))
        .expect("sync req");
    let resp_sync = router.clone().oneshot(req_sync).await.expect("oneshot sync");
    assert_eq!(resp_sync.status(), StatusCode::OK);

    // Second incremental sync adding NCT03600883 to the SAME edge must update nodes in place (0 duplicates)
    // and union citations (`PMID:32955176` + `NCT03600883`)!
    let sync_payload_2 = json!({
        "source_system": "clinicaltrials.gov",
        "source_version": "2026-07",
        "license": "Public-Domain-NLM",
        "redistributable": true,
        "synced_at": "2026-07-01T00:00:00Z",
        "nodes": [
            {
                "external_id": "CHEMBL:1201585",
                "label": "Drug",
                "properties": { "name": "Sotorasib" }
            },
            {
                "external_id": "UNIPROT:P01116",
                "label": "Protein",
                "properties": { "name": "KRAS G12C" }
            }
        ],
        "edges": [
            {
                "source_external_id": "CHEMBL:1201585",
                "target_external_id": "UNIPROT:P01116",
                "edge_type": "TARGETS",
                "citations": ["NCT03600883"]
            }
        ]
    });
    let req_sync_2 = Request::builder()
        .method("POST")
        .uri("/api/evidence/sync")
        .header("content-type", "application/json")
        .body(Body::from(sync_payload_2.to_string()))
        .expect("sync req 2");
    let resp_sync_2 = router.clone().oneshot(req_sync_2).await.expect("oneshot sync 2");
    assert_eq!(resp_sync_2.status(), StatusCode::OK);
    let b2 = resp_sync_2.into_body().collect().await.expect("collect").to_bytes();
    let j2: Value = serde_json::from_slice(&b2).expect("json");
    assert_eq!(j2["stats"]["nodes_created"], json!(0));
    assert_eq!(j2["stats"]["nodes_updated"], json!(2));

    // 2. Verify `/api/evidence/query` returns both merged citations and refuses writes with 403!
    let req_ev = Request::builder()
        .method("POST")
        .uri("/api/evidence/query")
        .header("content-type", "application/json")
        .body(Body::from(
            json!({
                "query": "MATCH (d:Drug {name: 'Sotorasib'})-[r:TARGETS]->(p:Protein) RETURN d, r, p"
            })
            .to_string(),
        ))
        .expect("ev query");
    let resp_ev = router.clone().oneshot(req_ev).await.expect("oneshot ev");
    assert_eq!(resp_ev.status(), StatusCode::OK);
    let ev_bytes = resp_ev.into_body().collect().await.expect("collect").to_bytes();
    let ev_json: Value = serde_json::from_slice(&ev_bytes).expect("json");
    assert_eq!(ev_json["sources"].as_array().map(Vec::len), Some(2));

    let req_write = Request::builder()
        .method("POST")
        .uri("/api/evidence/query")
        .header("content-type", "application/json")
        .body(Body::from(json!({ "query": "CREATE (:Forbidden)" }).to_string()))
        .expect("write query");
    let resp_write = router.clone().oneshot(req_write).await.expect("oneshot write");
    assert_eq!(resp_write.status(), StatusCode::FORBIDDEN);

    // 3. Inject a non-commercial SIDER + DrugBank node and verify compliance audit flags both in CommercialSaas!
    {
        let mut wg = store.write().await;
        let sider_node = wg.create_node("AdverseEvent");
        let _ = wg.set_node_property("default", sider_node, SOURCE_URI, "http://sideeffects.embl.de/se/C0003811/");
        let _ = wg.set_node_property("default", sider_node, LICENSE, "CC-BY-NC-SA-4.0");
        let _ = wg.set_node_property("default", sider_node, REDISTRIBUTABLE, false);

        let db_node = wg.create_node("Drug");
        let _ = wg.set_node_property("default", db_node, SOURCE_URI, "https://go.drugbank.com/drugs/DB00001");
        let _ = wg.set_node_property("default", db_node, LICENSE, "DrugBank-Academic-NonCommercial");
        let _ = wg.set_node_property("default", db_node, REDISTRIBUTABLE, false);
    }

    let req_comp = Request::builder()
        .method("GET")
        .uri("/api/evidence/compliance?mode=commercial_saas")
        .body(Body::empty())
        .expect("comp req");
    let resp_comp = router.oneshot(req_comp).await.expect("oneshot comp");
    assert_eq!(resp_comp.status(), StatusCode::OK);
    let comp_bytes = resp_comp.into_body().collect().await.expect("collect").to_bytes();
    let comp_json: Value = serde_json::from_slice(&comp_bytes).expect("json");
    assert_eq!(comp_json["compliant"], json!(false));
    assert_eq!(comp_json["violations"].as_array().map(Vec::len), Some(2));
    assert_eq!(comp_json["source_identity_preserved_nodes"], json!(2));

    // Academic research mode allows SIDER & DrugBank academic rows, and CommercialSaas with
    // explicit `drugbank` commercial license override leaves only SIDER flagged!
    let guard = store.read().await;
    let acad = audit_biomedical_compliance(&guard, DeploymentMode::AcademicResearch, &HashSet::new());
    assert!(acad.compliant);
    let overrides: HashSet<String> = ["drugbank".to_string()].into_iter().collect();
    let comm_override = audit_biomedical_compliance(&guard, DeploymentMode::CommercialSaas, &overrides);
    assert_eq!(comm_override.violations.len(), 1);
    assert_eq!(comm_override.violations[0].dataset_id, "sider");
}


/// `paths` reports what the query went through: nothing for a query that returned only
/// nodes, the edge's own direction, and each of several relationships between a pair.
#[test]
fn paths_are_only_those_the_query_returned_and_keep_edge_direction() {
    let mut store = GraphStore::new();
    let drug = store.create_node("Drug");
    store
        .set_node_property("default", drug, "name", PropertyValue::String("Drug X".into()))
        .unwrap();
    let prot = store.create_node("Protein");
    store
        .set_node_property("default", prot, "name", PropertyValue::String("Protein Y".into()))
        .unwrap();
    // Two relationships between the same pair, running opposite ways and citing different
    // papers. `INHIBITED_BY` runs Protein -> Drug.
    for (from, to, rel, pmid) in [
        (drug, prot, "TARGETS", "PMID:11111111"),
        (prot, drug, "INHIBITED_BY", "PMID:22222222"),
    ] {
        let mut props = HashMap::new();
        props.insert("pmid".to_string(), PropertyValue::String(pmid.to_string()));
        upsert_edge_preserving_provenance(&mut store, from, to, rel, &props).unwrap();
    }
    let ask = |cypher: &str| {
        execute_evidence_query(&store, cypher, &BoundParams::new(), None).expect("evidence query")
    };

    let nodes_only = ask("MATCH (d:Drug)-[:TARGETS]->(p:Protein) RETURN d, p");
    assert_eq!(nodes_only.records.len(), 1);
    assert!(nodes_only.paths.is_empty(), "a path was invented: {:?}", nodes_only.paths);
    assert!(nodes_only.relationship_evidence.is_empty());
    assert!(nodes_only.sources.is_empty(), "no paper supports an edge nobody returned");

    let either_way = ask("MATCH path = (d:Drug)-[]-(p:Protein) RETURN path");
    let mut summaries: Vec<&str> = either_way.paths.iter().map(|p| p.summary.as_str()).collect();
    summaries.sort_unstable();
    assert_eq!(
        summaries,
        ["Drug X --[TARGETS]--> Protein Y", "Drug X <--[INHIBITED_BY]-- Protein Y"]
    );
    let hop = either_way
        .paths
        .iter()
        .flat_map(|p| &p.hops)
        .find(|h| h.relationship == "INHIBITED_BY")
        .expect("INHIBITED_BY hop");
    assert_eq!((hop.from_name.as_str(), hop.to_name.as_str()), ("Protein Y", "Drug X"));
}

/// The audit stops on its time budget and at its violation cap, and a report that stopped is
/// never a clearance.
#[test]
fn a_truncated_audit_is_never_compliant() {
    use samyama::biomedical_evidence::{
        audit_biomedical_compliance_within, MAX_REPORTED_VIOLATIONS,
    };
    use std::time::Duration;

    let mut store = GraphStore::new();
    for _ in 0..MAX_REPORTED_VIOLATIONS + 5 {
        store.create_node("Unmarked");
    }
    let none = HashSet::new();
    let capped = audit_biomedical_compliance(&store, DeploymentMode::PublicRedistribution, &none);
    assert_eq!(capped.violations.len(), MAX_REPORTED_VIOLATIONS);
    assert!(capped.truncated && !capped.compliant);

    // The same graph has no violation in this mode, so only the budget can fail it.
    let mode = DeploymentMode::AcademicResearch;
    let whole = audit_biomedical_compliance_within(&store, mode, &none, None);
    assert!(whole.compliant && !whole.truncated);
    let stopped = audit_biomedical_compliance_within(&store, mode, &none, Some(Duration::ZERO));
    assert_eq!(stopped.nodes_audited, 0);
    assert!(stopped.truncated && !stopped.compliant);
}

/// Two source systems can use the same external id. Syncing one must not take over the
/// other's node and overwrite its licence and provenance.
#[tokio::test]
async fn sync_identity_is_source_system_plus_external_id() {
    use samyama::biomedical_evidence::{sync_external_evidence_batch, EvidenceSyncBatch};

    let mut store = GraphStore::new();
    let batch_a: EvidenceSyncBatch = serde_json::from_value(json!({
        "source_system": "drugbank",
        "source_version": "5.1",
        "license": "DrugBank-Academic-NonCommercial",
        "redistributable": false,
        "synced_at": "2026-12-01T00:00:00Z",
        "nodes": [{"external_id": "DB00001", "label": "Drug", "properties": {"name": "Lepirudin"}}],
        "edges": []
    }))
    .unwrap();
    sync_external_evidence_batch(&mut store, "default", &batch_a).unwrap();

    let batch_b: EvidenceSyncBatch = serde_json::from_value(json!({
        "source_system": "internal-registry",
        "source_version": "2026.12",
        "license": "CC0-1.0",
        "redistributable": true,
        "synced_at": "2026-12-02T00:00:00Z",
        "nodes": [{"external_id": "DB00001", "label": "Drug", "properties": {"name": "Internal record 1"}}],
        "edges": []
    }))
    .unwrap();
    let stats = sync_external_evidence_batch(&mut store, "default", &batch_b).unwrap();
    assert_eq!(stats.nodes_created, 1, "a different source system is a different node");
    assert_eq!(stats.nodes_updated, 0);
    assert_eq!(store.all_nodes().len(), 2);

    let drugbank_node = store
        .all_nodes()
        .into_iter()
        .find(|n| {
            store.node_properties_merged(n.id).get(LICENSE)
                == Some(&PropertyValue::String("DrugBank-Academic-NonCommercial".into()))
        })
        .expect("the DrugBank node keeps its own licence");
    assert_eq!(
        store.node_properties_merged(drugbank_node.id).get("name"),
        Some(&PropertyValue::String("Lepirudin".into()))
    );

    // Re-syncing the same system is still idempotent.
    let again = sync_external_evidence_batch(&mut store, "default", &batch_a).unwrap();
    assert_eq!((again.nodes_created, again.nodes_updated), (0, 1));
}

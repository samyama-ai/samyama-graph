//! Integration & Fidelity Verification Tests for Parameterized Graph Benchmark &
//! Workload Synthesizer (`.sgsnap` + OpenCypher) and 3-Level Structural Auditor (EVAL-16, #2593).

use std::io::{BufReader, Cursor};
use std::path::Path;

use samyama::graph::{GraphStore, PropertyValue};
use samyama::pii::scan_snapshot;
use samyama::snapshot::bench_synth::{
    compare_structural_fidelity, compute_structural_signature,
    render_cross_domain_fidelity_report, synthesize_benchmark, verify_workload_on_snapshot,
    BenchmarkSpec, LabelSpec, PropertyProfile, QueryShapeFamily, SynthPropKind, TripleSpec,
};
use samyama::snapshot::import_tenant;

/// Build a clinical + social cohort containing realistic hub skew, triadic closure,
/// vector embeddings, AND planted raw PII strings (emails, US SSNs) to prove that
/// `BenchmarkSpec::extract_from_store` + `synthesize_benchmark` leaks **zero** PII
/// while preserving L1, L2, and L3 structural fidelity!
fn build_private_reference_cohort() -> GraphStore {
    let mut store = GraphStore::new();
    let mut clinicians = Vec::with_capacity(120);
    for i in 0..120 {
        let c = store.create_node("Clinician");
        // Plant real-looking PII (email + SSN) that `samyama::pii::scan_snapshot` detects!
        store
            .set_node_property(
                "default",
                c,
                "email",
                format!("dr.smith.{i}@hospital-private.org"),
            )
            .unwrap();
        store
            .set_node_property(
                "default",
                c,
                "ssn",
                format!("123-45-{:04}", 6700 + (i % 99)),
            )
            .unwrap();
        store
            .set_node_property("default", c, "specialty", format!("spec_{}", i % 6))
            .unwrap();
        store
            .set_node_property(
                "default",
                c,
                "embedding",
                PropertyValue::Vector(vec![0.6, 0.3, -0.2, 0.7]),
            )
            .unwrap();
        clinicians.push(c);
    }

    let mut trials = Vec::with_capacity(80);
    for i in 0..80 {
        let t = store.create_node("ClinicalTrial");
        store
            .set_node_property("default", t, "phase", (1 + (i % 4)) as i64)
            .unwrap();
        trials.push(t);
    }

    // Skewed referral network with triadic closure among clinicians
    for i in 0..120 {
        let next = (i + 1) % 120;
        let next2 = (i + 2) % 120;
        store.create_edge(clinicians[i], clinicians[next], "REFERS_TO").unwrap();
        if i % 2 == 0 {
            store.create_edge(clinicians[i], clinicians[next2], "REFERS_TO").unwrap();
        }
        // Hub clinicians
        if i >= 10 {
            store.create_edge(clinicians[i % 10], clinicians[i], "REFERS_TO").unwrap();
        }
        store
            .create_edge(clinicians[i], trials[(i * 3) % trials.len()], "INVESTIGATES")
            .unwrap();
    }

    store
}

/// Build four representative domain KGs matching the structural archetypes of
/// `clinicaltrials-kg`, `druginteractions-kg`, `amr-kg`, and `cybersec-kg`.
fn build_four_domain_kgs() -> Vec<(String, GraphStore)> {
    let mut out = Vec::new();

    // 1. `clinicaltrials-kg`: bipartite hub-heavy `Trial -> Intervention / Condition` (zero self-triangles)
    let spec_ct = BenchmarkSpec {
        name: "clinicaltrials-kg".to_string(),
        seed: 101,
        scale_factor: 1.0,
        labels: vec![
            LabelSpec {
                label: "Trial".to_string(),
                count: 160,
                properties: vec![PropertyProfile {
                    name: "syn_id".to_string(),
                    kind: SynthPropKind::SequentialKey,
                    indexed: true,
                }],
                vector_dim: None,
            },
            LabelSpec {
                label: "Condition".to_string(),
                count: 45,
                properties: vec![],
                vector_dim: None,
            },
            LabelSpec {
                label: "Drug".to_string(),
                count: 60,
                properties: vec![],
                vector_dim: None,
            },
        ],
        triples: vec![
            TripleSpec {
                source_label: "Trial".to_string(),
                edge_type: "STUDIES_CONDITION".to_string(),
                target_label: "Condition".to_string(),
                edge_count: 320,
                out_zipf_alpha: 0.2,
                in_zipf_alpha: 1.25,
                homophily: 0.2,
                triad_closure_prob: 0.0,
            },
            TripleSpec {
                source_label: "Trial".to_string(),
                edge_type: "TESTS_DRUG".to_string(),
                target_label: "Drug".to_string(),
                edge_count: 280,
                out_zipf_alpha: 0.2,
                in_zipf_alpha: 1.15,
                homophily: 0.2,
                triad_closure_prob: 0.0,
            },
        ],
        queries_per_family: 1,
    };
    out.push((
        "clinicaltrials-kg".to_string(),
        synthesize_benchmark(&spec_ct).unwrap().store,
    ));

    // 2. `druginteractions-kg`: dense homogeneous `Drug -[:INTERACTS_WITH]-> Drug` with high triadic closure!
    let spec_ddi = BenchmarkSpec {
        name: "druginteractions-kg".to_string(),
        seed: 202,
        scale_factor: 1.0,
        labels: vec![LabelSpec {
            label: "Drug".to_string(),
            count: 150,
            properties: vec![PropertyProfile {
                name: "syn_id".to_string(),
                kind: SynthPropKind::SequentialKey,
                indexed: true,
            }],
            vector_dim: None,
        }],
        triples: vec![TripleSpec {
            source_label: "Drug".to_string(),
            edge_type: "INTERACTS_WITH".to_string(),
            target_label: "Drug".to_string(),
            edge_count: 900,
            out_zipf_alpha: 0.85,
            in_zipf_alpha: 0.85,
            homophily: 0.65,
            triad_closure_prob: 0.55,
        }],
        queries_per_family: 1,
    };
    out.push((
        "druginteractions-kg".to_string(),
        synthesize_benchmark(&spec_ddi).unwrap().store,
    ));

    // 3. `amr-kg`: hierarchical 3-tier `Pathogen -> ResistanceGene -> Antibiotic`
    let spec_amr = BenchmarkSpec {
        name: "amr-kg".to_string(),
        seed: 303,
        scale_factor: 1.0,
        labels: vec![
            LabelSpec {
                label: "Pathogen".to_string(),
                count: 80,
                properties: vec![PropertyProfile {
                    name: "syn_id".to_string(),
                    kind: SynthPropKind::SequentialKey,
                    indexed: true,
                }],
                vector_dim: None,
            },
            LabelSpec {
                label: "ResistanceGene".to_string(),
                count: 120,
                properties: vec![],
                vector_dim: None,
            },
            LabelSpec {
                label: "Antibiotic".to_string(),
                count: 30,
                properties: vec![],
                vector_dim: None,
            },
        ],
        triples: vec![
            TripleSpec {
                source_label: "Pathogen".to_string(),
                edge_type: "CARRIES_GENE".to_string(),
                target_label: "ResistanceGene".to_string(),
                edge_count: 260,
                out_zipf_alpha: 0.6,
                in_zipf_alpha: 0.5,
                homophily: 0.5,
                triad_closure_prob: 0.0,
            },
            TripleSpec {
                source_label: "ResistanceGene".to_string(),
                edge_type: "CONFERS_RESISTANCE".to_string(),
                target_label: "Antibiotic".to_string(),
                edge_count: 240,
                out_zipf_alpha: 0.3,
                in_zipf_alpha: 1.1,
                homophily: 0.4,
                triad_closure_prob: 0.0,
            },
        ],
        queries_per_family: 1,
    };
    out.push((
        "amr-kg".to_string(),
        synthesize_benchmark(&spec_amr).unwrap().store,
    ));

    // 4. `cybersec-kg`: extreme power-law star `Cve -> Product` & `Technique -> Mitigation`
    let spec_cyber = BenchmarkSpec {
        name: "cybersec-kg".to_string(),
        seed: 404,
        scale_factor: 1.0,
        labels: vec![
            LabelSpec {
                label: "Cve".to_string(),
                count: 220,
                properties: vec![PropertyProfile {
                    name: "syn_id".to_string(),
                    kind: SynthPropKind::SequentialKey,
                    indexed: true,
                }],
                vector_dim: None,
            },
            LabelSpec {
                label: "Product".to_string(),
                count: 40,
                properties: vec![],
                vector_dim: None,
            },
        ],
        triples: vec![TripleSpec {
            source_label: "Cve".to_string(),
            edge_type: "AFFECTS_PRODUCT".to_string(),
            target_label: "Product".to_string(),
            edge_count: 440,
            out_zipf_alpha: 0.1,
            in_zipf_alpha: 1.75,
            homophily: 0.1,
            triad_closure_prob: 0.0,
        }],
        queries_per_family: 1,
    };
    out.push((
        "cybersec-kg".to_string(),
        synthesize_benchmark(&spec_cyber).unwrap().store,
    ));

    out
}

#[test]
fn pii_free_extraction_regeneration_and_planted_six_family_workload_fidelity() {
    let private_store = build_private_reference_cohort();

    // Confirm raw private snapshot DOES trigger PII scanner (`email` + `ssn`)
    let mut raw_snap = Vec::new();
    samyama::snapshot::export_tenant(&private_store, &mut raw_snap).unwrap();
    let raw_dec = flate2::read::GzDecoder::new(Cursor::new(&raw_snap));
    let raw_pii = scan_snapshot(BufReader::new(raw_dec)).unwrap();
    assert!(
        !raw_pii.findings.is_empty(),
        "reference cohort must contain planted PII to make the negative test meaningful"
    );

    // 1. Extract PII-free BenchmarkSpec, serialize/deserialize JSON cleanly, and synthesize `.sgsnap`
    let spec = BenchmarkSpec::extract_from_store(&private_store, "clinical-referral-synth", 1.0, 2026);
    let spec_json = serde_json::to_string_pretty(&spec).unwrap();
    assert!(
        !spec_json.contains("hospital-private.org") && !spec_json.contains("123-45-"),
        "BenchmarkSpec JSON leaked raw PII:\n{spec_json}"
    );
    let roundtrip_spec: BenchmarkSpec = serde_json::from_str(&spec_json).unwrap();
    assert_eq!(spec, roundtrip_spec);

    let synth_a = synthesize_benchmark(&spec).expect("synthesize A");
    let synth_b = synthesize_benchmark(&spec).expect("synthesize B");

    // Seed reproducibility: identical workload & node/edge counts
    assert_eq!(synth_a.store.node_count(), synth_b.store.node_count());
    assert_eq!(synth_a.store.edge_count(), synth_b.store.edge_count());
    assert_eq!(synth_a.workload, synth_b.workload);

    // Verify ZERO PII findings in the synthesized `.sgsnap`!
    let syn_dec = flate2::read::GzDecoder::new(Cursor::new(&synth_a.sgsnap_bytes));
    let syn_pii = scan_snapshot(BufReader::new(syn_dec)).unwrap();
    assert!(
        syn_pii.findings.is_empty(),
        "synthesized .sgsnap must contain ZERO PII findings, got: {:?}",
        syn_pii.findings
    );

    // Verify all 6 query-shape families (`Chain`, `Star`, `Tree`, `TriangleCycle`, `VarLenPath`, `HybridVector`)
    // were generated and match planted ground-truth row counts after `.sgsnap` reload!
    let families: std::collections::HashSet<QueryShapeFamily> =
        synth_a.workload.iter().map(|q| q.family).collect();
    assert_eq!(
        families.len(),
        6,
        "expected all 6 OpenCypher query-shape families, got {families:?}"
    );
    verify_workload_on_snapshot(&synth_a.sgsnap_bytes, &synth_a.workload)
        .expect("restored .sgsnap must match planted OpenCypher row counts");

    // Verify 3-Level Structural Fidelity (L1 Degree KS/EMD, L2 Motif JSD, L3 Structural MMD)
    // between original private cohort and regenerated synthetic `.sgsnap`!
    let ref_sig = compute_structural_signature(&private_store, "private-reference");
    let syn_sig = compute_structural_signature(&synth_a.store, "regenerated-synth");
    let fidelity = compare_structural_fidelity(&ref_sig, &syn_sig);
    eprintln!(
        "[#2593 regeneration fidelity] L1_KS={:.4} L1_EMD={:.4} L2_Motif_JSD={:.4} L3_MMD={:.4}",
        fidelity.l1_degree_ks,
        fidelity.l1_degree_emd,
        fidelity.l2_motif_jsd,
        fidelity.l3_structural_mmd
    );
    assert!(
        fidelity.passes_tolerance(0.30, 0.22, 0.40),
        "regenerated .sgsnap exceeded structural tolerance: {fidelity:?}"
    );

    // Also test 2.0x scaled synthesis
    let spec_2x = BenchmarkSpec::extract_from_store(&private_store, "clinical-2x", 2.0, 2027);
    let synth_2x = synthesize_benchmark(&spec_2x).expect("synthesize 2x");
    assert_eq!(synth_2x.store.node_count(), private_store.node_count() * 2);
}

#[test]
fn cross_domain_three_level_structural_auditor_across_published_kgs() {
    let mut kgs = build_four_domain_kgs();

    // Opportunistically include live published `.sgsnap` files when available locally on disk
    for (name, path_str) in [
        (
            "d3fend-live.sgsnap",
            "/home/vm-1/projects/graph_ws/cybersec-demo/snapshots/d3fend.sgsnap",
        ),
        (
            "assetops-live.sgsnap",
            "/home/vm-1/projects/graph_ws/assetops-kg/data/assetops.sgsnap",
        ),
    ] {
        let p = Path::new(path_str);
        if p.exists() {
            if let Ok(file) = std::fs::File::open(p) {
                let mut st = GraphStore::new();
                if import_tenant(&mut st, BufReader::new(file)).is_ok() && st.node_count() > 0 {
                    kgs.push((name.to_string(), st));
                }
            }
        }
    }

    let signatures: Vec<_> = kgs
        .iter()
        .map(|(name, st)| compute_structural_signature(st, name))
        .collect();
    let report_md = render_cross_domain_fidelity_report(&signatures);
    eprintln!("{report_md}");

    assert!(report_md.contains("clinicaltrials-kg"));
    assert!(report_md.contains("druginteractions-kg"));
    assert!(report_md.contains("amr-kg"));
    assert!(report_md.contains("cybersec-kg"));

    // Same-domain regeneration must have dramatically tighter L2 motif JSD than cross-domain
    // `druginteractions-kg` (high triangle closure) vs `clinicaltrials-kg` (bipartite zero triangles)!
    let sig_ct = &signatures[0];
    let sig_ddi = &signatures[1];
    let cross_cmp = compare_structural_fidelity(sig_ct, sig_ddi);

    let ddi_regen_spec = BenchmarkSpec::extract_from_store(&kgs[1].1, "ddi-regen", 1.0, 999);
    let ddi_regen = synthesize_benchmark(&ddi_regen_spec).unwrap();
    let sig_ddi_regen = compute_structural_signature(&ddi_regen.store, "ddi-regen");
    let same_domain_cmp = compare_structural_fidelity(sig_ddi, &sig_ddi_regen);

    assert!(
        same_domain_cmp.l2_motif_jsd < cross_cmp.l2_motif_jsd,
        "same-domain regenerated L2 motif JSD ({:.4}) should be smaller than cross-domain bipartite-vs-clustered JSD ({:.4})",
        same_domain_cmp.l2_motif_jsd,
        cross_cmp.l2_motif_jsd
    );
}

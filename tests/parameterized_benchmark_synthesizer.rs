//! Integration & Fidelity Verification Tests for Parameterized Graph Benchmark &
//! Workload Synthesizer (`.sgsnap` + OpenCypher) and 3-Level Structural Auditor (EVAL-16, #2593).

use std::io::{BufReader, Cursor};

use samyama::graph::{GraphStore, PropertyValue};
use samyama::pii::scan_snapshot;
use samyama::snapshot::bench_synth::{
    compare_structural_fidelity, compute_structural_signature,
    render_cross_domain_fidelity_report, synthesize_benchmark, verify_workload_on_snapshot,
    BenchmarkSpec, LabelSpec, PropertyProfile, QueryShapeFamily, SynthPropKind, TripleSpec,
};
/// Fidelity gate. Two tests hold it from both sides: regenerations must pass it, and a uniform
/// random graph with the same counts must fail it, each on several seeds.
///
/// Only the `L2` motif term separates the two. On graphs of this size a uniform random graph
/// scores about as well as a regeneration on `L1` and better on `L3`, so passing those two
/// terms is not evidence of fidelity.
///
/// `MAX_L2_JSD` was chosen after seeing regeneration seeds 2026 and 2027 and null seeds 1, 7,
/// 2026, 31337 and 99991. `HELD_OUT_SEEDS` were not looked at when it was chosen.
///
/// `MAX_L1_KS` bounds the average over the degree distributions. The worst single one is
/// printed and not gated: it was 0.41-0.50 for regenerations and 0.39-0.55 for random graphs.
const MAX_L1_KS: f64 = 0.30;
const MAX_L2_JSD: f64 = 0.03;
const MAX_L3_MMD: f64 = 0.40;
const HELD_OUT_SEEDS: [u64; 5] = [3, 42, 777, 65_537, 500_009];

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
        // The same SSN again, as an integer, plus a salary: integers are source values too,
        // and a spec that copies a column's exact minimum or maximum republishes two of them.
        store
            .set_node_property("default", c, "ssn_digits", 123_456_700_i64 + (i as i64 % 99))
            .unwrap();
        store
            .set_node_property("default", c, "salary", 240_000_i64 + (i as i64) * 13)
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
    // No integer property value of the source may appear in the spec either. The exact
    // minimum and maximum of a column are data: they used to be copied verbatim.
    let mut source_ints: std::collections::BTreeSet<i64> = std::collections::BTreeSet::new();
    for node in private_store.all_nodes() {
        for (_, v) in private_store.node_properties_merged(node.id) {
            if let PropertyValue::Integer(i) = v {
                // Values under 100 are a shared alphabet (a phase, a count, a bucket index),
                // not data: any generator will emit some of them. Everything above is a value.
                if i.abs() >= 100 {
                    source_ints.insert(i);
                }
            }
        }
    }
    assert!(
        source_ints.contains(&123_456_700) && source_ints.contains(&240_000),
        "fixture must plant integer values for the negative test to mean anything"
    );
    for i in &source_ints {
        assert!(
            !spec_json.contains(&i.to_string()),
            "BenchmarkSpec JSON leaked the source integer {i}:\n{spec_json}"
        );
    }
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

    // The default scanner passes identifier-shaped integers by design, so the synthetic
    // scan above cannot see `ssn_digits`. The strict scanner does flag it in the raw cohort.
    let raw_dec2 = flate2::read::GzDecoder::new(Cursor::new(&raw_snap));
    let raw_strict = samyama::pii::scan_snapshot_strict(BufReader::new(raw_dec2)).unwrap();
    assert!(
        raw_strict
            .findings
            .iter()
            .any(|f| f.kind == "bare-numeric-id"),
        "strict scan must flag the planted integer identifiers in the raw cohort"
    );
    // The spec is where a source value would be republished verbatim, and it carries none
    // (checked above). The synthetic graph draws from the bucketed range, which contains the
    // source range, so some drawn value may coincide with a real one by chance; nothing in
    // the artifact says which, and no bound is a source value.

    // All 6 query-shape families are generated; the reload check below covers the five
    // non-vector families (HNSW state is not rebuilt by an import).
    let families: std::collections::HashSet<QueryShapeFamily> =
        synth_a.workload.iter().map(|q| q.family).collect();
    assert_eq!(
        families.len(),
        6,
        "expected all 6 OpenCypher query-shape families, got {families:?}"
    );
    verify_workload_on_snapshot(&synth_a.sgsnap_bytes, &synth_a.workload)
        .expect("restored .sgsnap must reproduce the recorded row counts");

    // Verify 3-Level Structural Fidelity (L1 Degree KS/EMD, L2 Motif JSD, L3 Structural MMD)
    // between original private cohort and regenerated synthetic `.sgsnap`!
    let ref_sig = compute_structural_signature(&private_store, "private-reference");
    let syn_sig = compute_structural_signature(&synth_a.store, "regenerated-synth");
    let fidelity = compare_structural_fidelity(&ref_sig, &syn_sig);
    eprintln!(
        "[#2593 regeneration fidelity] {fidelity:?}"
    );
    assert!(
        fidelity.passes_tolerance(MAX_L1_KS, MAX_L2_JSD, MAX_L3_MMD),
        "regenerated .sgsnap exceeded structural tolerance: {fidelity:?}"
    );

    // Also test 2.0x scaled synthesis: counts scale on both axes, and the structure still
    // has to clear the same gate, which is what "regeneration at scale" means.
    let spec_2x = BenchmarkSpec::extract_from_store(&private_store, "clinical-2x", 2.0, 2027);
    let synth_2x = synthesize_benchmark(&spec_2x).expect("synthesize 2x");
    assert_eq!(synth_2x.store.node_count(), private_store.node_count() * 2);
    assert!(
        synth_2x.store.edge_count() >= private_store.edge_count() * 2 * 9 / 10,
        "2x synthesis dropped edges: {} vs {}",
        synth_2x.store.edge_count(),
        private_store.edge_count() * 2
    );
    let fidelity_2x =
        compare_structural_fidelity(&ref_sig, &compute_structural_signature(&synth_2x.store, "2x"));
    eprintln!("[#2593 2x fidelity] {fidelity_2x:?}");
    assert!(
        fidelity_2x.passes_tolerance(MAX_L1_KS, MAX_L2_JSD, MAX_L3_MMD),
        "2x regenerated graph exceeded structural tolerance: {fidelity_2x:?}"
    );
}

/// Cross-domain auditor over four **synthetic** domain archetypes.
///
/// These are hand-written specs shaped like `clinicaltrials-kg`, `druginteractions-kg`,
/// `amr-kg` and `cybersec-kg`; no published snapshot is read. An audit of the published
/// KGs themselves is not part of this test and must not be claimed from it.
#[test]
fn cross_domain_three_level_structural_auditor_across_synthetic_domain_archetypes() {
    let kgs = build_four_domain_kgs();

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

/// A uniform random graph with the same label counts and the same per-triple edge counts
/// as the reference must be **rejected** by the fidelity gate, on every seed tried.
///
/// Without this control the gate measured nothing: tolerances of `KS 0.30 / JSD 0.22 /
/// MMD 0.40` admitted noise as readily as the synthesizer, so "within tolerance" was not
/// evidence that the degree skew, homophily and triadic closure had been reproduced.
#[test]
fn fidelity_gate_rejects_a_uniform_random_null_model_on_every_seed() {
    let reference = build_private_reference_cohort();
    let ref_sig = compute_structural_signature(&reference, "private-reference");
    let base_spec = BenchmarkSpec::extract_from_store(&reference, "null-model", 1.0, 1);

    for seed in [1_u64, 7, 2026, 31_337, 99_991]
        .into_iter()
        .chain(HELD_OUT_SEEDS)
    {
        let mut null_spec = base_spec.clone();
        null_spec.seed = seed;
        // Strip every structural parameter the synthesizer is supposed to reproduce,
        // keeping only the cardinalities: this is the null model.
        for t in &mut null_spec.triples {
            t.out_zipf_alpha = 0.0;
            t.in_zipf_alpha = 0.0;
            t.homophily = 0.0;
            t.triad_closure_prob = 0.0;
        }
        let null = synthesize_benchmark(&null_spec).expect("synthesize null model");
        let null_sig = compute_structural_signature(&null.store, "uniform-random-null");
        let cmp = compare_structural_fidelity(&ref_sig, &null_sig);
        eprintln!("[#2593 null seed {seed}] {cmp:?}");
        assert!(
            !cmp.passes_tolerance(MAX_L1_KS, MAX_L2_JSD, MAX_L3_MMD),
            "fidelity gate certified a uniform random graph at seed {seed}: {cmp:?}"
        );
        // Say which term did the work, so a later change that drops L2 is caught here.
        assert!(
            cmp.l2_motif_jsd > MAX_L2_JSD,
            "the null model was rejected by something other than the motif spectrum at seed \
             {seed}; re-read the gate comment before changing it: {cmp:?}"
        );
    }
}

/// The other side of the gate: regenerations pass on seeds that played no part in choosing it.
#[test]
fn fidelity_gate_accepts_regenerations_on_held_out_seeds() {
    let reference = build_private_reference_cohort();
    let ref_sig = compute_structural_signature(&reference, "private-reference");
    let mut failures = Vec::new();
    for seed in HELD_OUT_SEEDS {
        let spec = BenchmarkSpec::extract_from_store(&reference, "held-out", 1.0, seed);
        let synth = synthesize_benchmark(&spec).expect("synthesize");
        let sig = compute_structural_signature(&synth.store, "held-out");
        let cmp = compare_structural_fidelity(&ref_sig, &sig);
        eprintln!("[#2593 held-out seed {seed}] {cmp:?}");
        if !cmp.passes_tolerance(MAX_L1_KS, MAX_L2_JSD, MAX_L3_MMD) {
            failures.push((seed, cmp));
        }
    }
    assert!(failures.is_empty(), "regenerations rejected: {failures:?}");
}

/// Columns below 100 used to publish their exact range, which is two source values.
#[test]
fn small_integer_columns_publish_a_fixed_bucket() {
    let mut store = GraphStore::new();
    for i in 0..20_i64 {
        let n = store.create_node("Patient");
        for (key, value) in [("age", 23 + i), ("visits", i % 8), ("delta", i - 37)] {
            store.set_node_property("default", n, key, value).unwrap();
        }
    }
    let spec = BenchmarkSpec::extract_from_store(&store, "small-domain", 1.0, 1);
    let range = |name: &str| {
        spec.labels[0]
            .properties
            .iter()
            .find_map(|p| match &p.kind {
                SynthPropKind::UniformInt { min, max } if p.name == name => Some((*min, *max)),
                _ => None,
            })
            .unwrap_or_else(|| panic!("no integer profile for {name}: {spec:?}"))
    };
    assert_eq!(range("num_age"), (0, 99));
    assert_eq!(range("num_visits"), (0, 9));
    assert_eq!(range("num_delta"), (-99, 99));
}

/// Labels and types that are not identifiers used to fail the whole synthesis.
#[test]
fn a_label_that_needs_quoting_still_synthesizes() {
    let mut store = GraphStore::new();
    for _ in 0..20 {
        let a = store.create_node("Adverse Event");
        let b = store.create_node("Body Part");
        store.create_edge(a, b, "SEEN-IN").unwrap();
    }
    let spec = BenchmarkSpec::extract_from_store(&store, "quoted", 1.0, 1);
    let bench = synthesize_benchmark(&spec).expect("synthesize");
    assert_eq!(bench.store.edge_count(), 20);
    assert_eq!(bench.workload.len(), 5);
}

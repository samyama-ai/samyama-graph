//! Integration & Multi-Domain Benchmark Tests for Three-Stage Neuro-Symbolic
//! Property-Graph Schema Induction with Ontology Alignment & MDL Pruning (AI-19, #2594).

use std::collections::BTreeSet;

use samyama::agent::enrich::EnrichConfig;
use samyama::agent::schema_induction::{
    evaluate_against_gold_schema, extract_candidates_from_documents, induce_schema,
    CorpusDocument, InductionMode, SchemaInductionConfig, UpperOntology,
};
use samyama::graph::{GraphStore, PropertyValue};
use samyama::provenance::{of as provenance_of, redistributable, Redistributable};

/// Build a multi-domain SKOS/OWL Turtle ontology and a hand-written corpus across 3 domains.
///
/// The corpus is written here, in the shape stage 1 reads (`Mention [Label] --REL--> ...`),
/// and some of its surface forms are the ontology's own synonyms. It exercises alignment and
/// pruning; it is not held-out text and says nothing about extraction from prose.
/// 1. Biomedical Literature (`Drug`, `Gene`, `Disease`, plus novel corpus relation `SENSITIZES_TO`)
/// 2. Industrial Maintenance Logs (`AssetOpsBench`: `Equipment`, `Sensor`, `FailureMode`, `WorkOrder`)
/// 3. Cybersecurity Advisories (`Vulnerability`, `SoftwareProduct`, `ThreatActor`, `Mitigation`)
fn build_domain_benchmark(
    domain: &str,
    num_docs: usize,
) -> (
    UpperOntology,
    Vec<CorpusDocument>,
    BTreeSet<String>,
    BTreeSet<(String, String, String)>,
) {
    match domain {
        "biomedical" => {
            let ttl = r#"
                @prefix bio: <https://samyama.ai/ontology/bio#> .
                @prefix owl: <http://www.w3.org/2002/07/owl#> .
                @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
                @prefix skos: <http://www.w3.org/2004/02/skos/core#> .

                bio:ChemicalEntity a owl:Class .
                bio:Drug a owl:Class ;
                    rdfs:subClassOf bio:ChemicalEntity ;
                    skos:altLabel "PharmaceuticalAgent, SmallMoleculeDrug, TherapeuticCompound, Medication, KinaseInhibitor" .
                bio:Gene a owl:Class ;
                    skos:altLabel "ProteinTarget, Oncogene, ReceptorGene, KinaseProtein, GeneSymbol" .
                bio:Disease a owl:Class ;
                    skos:altLabel "ClinicalDisorder, Pathology, Malignancy, CancerIndication, DiseasePhenotype" .

                bio:TARGETS a owl:ObjectProperty ;
                    rdfs:domain bio:Drug ;
                    rdfs:range bio:Gene ;
                    skos:altLabel "INHIBITS_ACTIVITY_OF, BINDS_RECEPTOR, ANTAGONIZES_TARGET, MODULATES_KINASE" .
                bio:TREATS a owl:ObjectProperty ;
                    rdfs:domain bio:Drug ;
                    rdfs:range bio:Disease ;
                    skos:altLabel "INDICATED_FOR, AMELIORATES_DISORDER, THERAPEUTIC_FOR" .
                bio:ASSOCIATED_WITH a owl:ObjectProperty ;
                    rdfs:domain bio:Gene ;
                    rdfs:range bio:Disease ;
                    skos:altLabel "IMPLICATED_IN_PATHOLOGY, DRIVES_MALIGNANCY, BIOMARKER_FOR" .
            "#;
            let ont = UpperOntology::from_turtle(ttl);

            let drug_syns = [
                "Drug",
                "PharmaceuticalAgent",
                "SmallMoleculeDrug",
                "TherapeuticCompound",
                "Medication",
                "KinaseInhibitor",
            ];
            let gene_syns = [
                "Gene",
                "ProteinTarget",
                "Oncogene",
                "ReceptorGene",
                "KinaseProtein",
            ];
            let dis_syns = [
                "Disease",
                "ClinicalDisorder",
                "Pathology",
                "Malignancy",
                "CancerIndication",
            ];
            let target_rels = [
                "TARGETS",
                "INHIBITS_ACTIVITY_OF",
                "BINDS_RECEPTOR",
                "ANTAGONIZES_TARGET",
                "MODULATES_KINASE",
            ];
            let treat_rels = [
                "TREATS",
                "INDICATED_FOR",
                "AMELIORATES_DISORDER",
                "THERAPEUTIC_FOR",
            ];
            let assoc_rels = [
                "ASSOCIATED_WITH",
                "IMPLICATED_IN_PATHOLOGY",
                "DRIVES_MALIGNANCY",
                "BIOMARKER_FOR",
            ];

            let mut docs = Vec::with_capacity(num_docs);
            for i in 0..num_docs {
                let d_lbl = drug_syns[i % drug_syns.len()];
                let g_lbl = gene_syns[(i * 3) % gene_syns.len()];
                let dis_lbl = dis_syns[(i * 5) % dis_syns.len()];
                let r1 = target_rels[i % target_rels.len()];
                let r2 = treat_rels[(i * 2) % treat_rels.len()];
                let r3 = assoc_rels[(i * 3) % assoc_rels.len()];

                // Every document also emits a unique noisy LLM singleton attribute edge (proliferating linearly!)
                let noisy_attr_rel = format!("RECORDED_IC50_BATCH_{i}");
                let noisy_attr_lbl = format!("Ic50MeasurementCode{i}");
                let mut lines = vec![
                    format!("NVP-BHG712-{} [{d_lbl}] --{r1}--> EPHB4-{} [{g_lbl}]", i % 12, i % 8),
                    format!("NVP-BHG712-{} [{d_lbl}] --{r2}--> ThyroidCarcinoma-{} [{dis_lbl}]", i % 12, i % 5),
                    format!("EPHB4-{} [{g_lbl}] --{r3}--> ThyroidCarcinoma-{} [{dis_lbl}]", i % 8, i % 5),
                    format!("NVP-BHG712-{} [{d_lbl}] --{noisy_attr_rel}--> {i}4.2nM [{noisy_attr_lbl}]", i % 12),
                ];
                // Genuine novel high-support corpus relation not in seed ontology:
                if i % 2 == 0 {
                    let novel_var = if i % 4 == 0 {
                        "CO_EXPRESSED_WITH"
                    } else {
                        "CO_EXPRESSED_ALONGSIDE"
                    };
                    lines.push(format!(
                        "EPHB4-{} [{g_lbl}] --{novel_var}--> GPNMB-{} [{g_lbl}]",
                        i % 8,
                        (i + 1) % 8
                    ));
                }

                docs.push(CorpusDocument {
                    doc_id: format!("pmid-{}", 38_000_000 + i),
                    source_uri: format!("https://pubmed.ncbi.nlm.nih.gov/{}/", 38_000_000 + i),
                    source_version: "2026-12".to_string(),
                    license: Some("CC-BY-4.0".to_string()),
                    text: lines.join("\n"),
                });
            }

            let gold_labels = BTreeSet::from([
                "Drug".to_string(),
                "Gene".to_string(),
                "Disease".to_string(),
            ]);
            let gold_triples = BTreeSet::from([
                ("Drug".to_string(), "TARGETS".to_string(), "Gene".to_string()),
                ("Drug".to_string(), "TREATS".to_string(), "Disease".to_string()),
                (
                    "Gene".to_string(),
                    "ASSOCIATED_WITH".to_string(),
                    "Disease".to_string(),
                ),
                (
                    "Gene".to_string(),
                    "CO_EXPRESSED_WITH".to_string(),
                    "Gene".to_string(),
                ),
            ]);
            (ont, docs, gold_labels, gold_triples)
        }
        "industrial" => {
            let mut ont = UpperOntology::new();
            ont.add_class(
                "Equipment",
                None,
                &[
                    "CentrifugalChiller",
                    "HvacAsset",
                    "CompressorUnit",
                    "CoolingEquipment",
                ],
            );
            ont.add_class(
                "Sensor",
                None,
                &[
                    "TemperatureSensor",
                    "VibrationProbe",
                    "PressureTransducer",
                    "TelemetrySensor",
                ],
            );
            ont.add_class(
                "FailureMode",
                None,
                &[
                    "FaultCondition",
                    "DegradationFailure",
                    "FoulingAnomaly",
                    "MechanicalFault",
                ],
            );
            ont.add_relation(
                "HAS_SENSOR",
                Some("Equipment"),
                Some("Sensor"),
                &["INSTRUMENTED_WITH_SENSOR", "CARRIES_TRANSDUCER", "EQUIPPED_WITH_PROBE"],
            );
            ont.add_relation(
                "EXHIBITS_FAILURE",
                Some("Equipment"),
                Some("FailureMode"),
                &["SUFFERS_FAULT_MODE", "TRIGGERS_FAILURE", "DIAGNOSED_WITH_ANOMALY"],
            );

            let eq_s = ["Equipment", "CentrifugalChiller", "HvacAsset", "CompressorUnit"];
            let sn_s = ["Sensor", "TemperatureSensor", "VibrationProbe", "PressureTransducer"];
            let fm_s = ["FailureMode", "FaultCondition", "DegradationFailure", "FoulingAnomaly"];
            let r_hs = ["HAS_SENSOR", "INSTRUMENTED_WITH_SENSOR", "CARRIES_TRANSDUCER"];
            let r_ef = ["EXHIBITS_FAILURE", "SUFFERS_FAULT_MODE", "TRIGGERS_FAILURE"];

            let mut docs = Vec::with_capacity(num_docs);
            for i in 0..num_docs {
                let el = eq_s[i % eq_s.len()];
                let sl = sn_s[(i * 3) % sn_s.len()];
                let fl = fm_s[(i * 5) % fm_s.len()];
                let lines = vec![
                    format!(
                        "Chiller-{} [{el}] --{}--> SupplyTemp-{} [{sl}]",
                        i % 6,
                        r_hs[i % r_hs.len()],
                        i % 10
                    ),
                    format!(
                        "Chiller-{} [{el}] --{}--> CondenserFouling-{} [{fl}]",
                        i % 6,
                        r_ef[i % r_ef.len()],
                        i % 4
                    ),
                    format!(
                        "Chiller-{} [{el}] --LOGGED_SERIAL_STAMP_{i}--> 99812{i} [SerialCodeTag{i}]",
                        i % 6
                    ),
                ];
                docs.push(CorpusDocument {
                    doc_id: format!("maint-log-{i}"),
                    source_uri: format!("urn:assetops:workorder:{i}"),
                    source_version: "2026.4".to_string(),
                    license: Some("Apache-2.0".to_string()),
                    text: lines.join("\n"),
                });
            }

            let gold_labels = BTreeSet::from([
                "Equipment".to_string(),
                "Sensor".to_string(),
                "FailureMode".to_string(),
            ]);
            let gold_triples = BTreeSet::from([
                (
                    "Equipment".to_string(),
                    "HAS_SENSOR".to_string(),
                    "Sensor".to_string(),
                ),
                (
                    "Equipment".to_string(),
                    "EXHIBITS_FAILURE".to_string(),
                    "FailureMode".to_string(),
                ),
            ]);
            (ont, docs, gold_labels, gold_triples)
        }
        "cybersecurity" => {
            let mut ont = UpperOntology::new();
            ont.add_class(
                "Vulnerability",
                None,
                &["CveVulnerability", "SecurityFlaw", "SoftwareWeakness"],
            );
            ont.add_class(
                "SoftwareProduct",
                None,
                &["AffectedPackage", "ApplicationBinary", "VendorFirmware"],
            );
            ont.add_class(
                "ThreatActor",
                None,
                &["AptGroup", "AdversaryCluster", "IntrusionSet"],
            );
            ont.add_relation(
                "AFFECTS",
                Some("Vulnerability"),
                Some("SoftwareProduct"),
                &["IMPACTS_PACKAGE", "PRESENT_IN_FIRMWARE", "VULNERABLE_COMPONENT"],
            );
            ont.add_relation(
                "EXPLOITED_BY",
                Some("Vulnerability"),
                Some("ThreatActor"),
                &["WEAPONIZED_BY_APT", "ABUSED_BY_INTRUSION_SET"],
            );

            let v_s = ["Vulnerability", "CveVulnerability", "SecurityFlaw", "SoftwareWeakness"];
            let p_s = ["SoftwareProduct", "AffectedPackage", "ApplicationBinary", "VendorFirmware"];
            let a_s = ["ThreatActor", "AptGroup", "AdversaryCluster", "IntrusionSet"];
            let r_af = ["AFFECTS", "IMPACTS_PACKAGE", "PRESENT_IN_FIRMWARE"];
            let r_ex = ["EXPLOITED_BY", "WEAPONIZED_BY_APT", "ABUSED_BY_INTRUSION_SET"];

            let mut docs = Vec::with_capacity(num_docs);
            for i in 0..num_docs {
                let vl = v_s[i % v_s.len()];
                let pl = p_s[(i * 2) % p_s.len()];
                let al = a_s[(i * 3) % a_s.len()];
                let lines = vec![
                    format!(
                        "CVE-2026-10{} [{vl}] --{}--> OpenGateway-{} [{pl}]",
                        i % 9,
                        r_af[i % r_af.len()],
                        i % 5
                    ),
                    format!(
                        "CVE-2026-10{} [{vl}] --{}--> StormCluster-{} [{al}]",
                        i % 9,
                        r_ex[i % r_ex.len()],
                        i % 3
                    ),
                    format!(
                        "CVE-2026-10{} [{vl}] --CVSS_VECTOR_BUILD_{i}--> 9.8.{i} [CvssScoreNumber{i}]",
                        i % 9
                    ),
                ];
                docs.push(CorpusDocument {
                    doc_id: format!("cisa-adv-{i}"),
                    source_uri: format!("https://cisa.gov/advisories/2026-{i}"),
                    source_version: "v1.0".to_string(),
                    license: Some("CC0-1.0".to_string()),
                    text: lines.join("\n"),
                });
            }

            let gold_labels = BTreeSet::from([
                "Vulnerability".to_string(),
                "SoftwareProduct".to_string(),
                "ThreatActor".to_string(),
            ]);
            let gold_triples = BTreeSet::from([
                (
                    "Vulnerability".to_string(),
                    "AFFECTS".to_string(),
                    "SoftwareProduct".to_string(),
                ),
                (
                    "Vulnerability".to_string(),
                    "EXPLOITED_BY".to_string(),
                    "ThreatActor".to_string(),
                ),
            ]);
            (ont, docs, gold_labels, gold_triples)
        }
        other => panic!("unknown domain {other}"),
    }
}

#[test]
fn ontology_alignment_and_mdl_beat_unconstrained_extraction_on_the_handwritten_corpora() {
    // What this shows: on the three corpora written out in this file, aligning to the seed
    // ontology and pruning by MDL recovers more of the gold schema than taking surface
    // phrases as types, and keeps the type count flat as the corpus grows tenfold.
    // What it does not show: how any extractor behaves on text it has not seen. There is no
    // model in this pipeline -- stage 1 reads tuples that are already typed -- so these F1
    // numbers measure the alignment and pruning stages, not extraction.
    for domain in ["biomedical", "industrial", "cybersecurity"] {
        let (ont, docs_100, gold_labels, gold_triples) = build_domain_benchmark(domain, 100);
        let tuples_100 = extract_candidates_from_documents(&docs_100);
        assert!(!tuples_100.is_empty());

        let neural_report = induce_schema(
            &tuples_100,
            None,
            &SchemaInductionConfig {
                mode: InductionMode::UnconstrainedNeural,
                ..SchemaInductionConfig::default()
            },
        );
        let ont_only_report = induce_schema(
            &tuples_100,
            Some(&ont),
            &SchemaInductionConfig {
                mode: InductionMode::OntologyAlignedOnly,
                ..SchemaInductionConfig::default()
            },
        );
        let mdl_report = induce_schema(
            &tuples_100,
            Some(&ont),
            &SchemaInductionConfig {
                mode: InductionMode::NeuroSymbolicMdl,
                ..SchemaInductionConfig::default()
            },
        );

        let m_neural =
            evaluate_against_gold_schema(&neural_report.schema_doc, &gold_labels, &gold_triples);
        let m_ont =
            evaluate_against_gold_schema(&ont_only_report.schema_doc, &gold_labels, &gold_triples);
        let m_mdl =
            evaluate_against_gold_schema(&mdl_report.schema_doc, &gold_labels, &gold_triples);

        eprintln!(
            "[#2594 {:<13}] Neural: F1={:.3} (types={}) | OntOnly: F1={:.3} (types={}) | Ont+MDL: F1={:.3} (types={}, MDL {:.0} -> {:.0} bits)",
            domain,
            m_neural.combined_f1,
            m_neural.distinct_type_count,
            m_ont.combined_f1,
            m_ont.distinct_type_count,
            m_mdl.combined_f1,
            m_mdl.distinct_type_count,
            mdl_report.mdl_bits_before,
            mdl_report.mdl_bits_after
        );

        // Acceptance Criterion #2: {Ontology Alignment + MDL Pruning} improves canonical label/edge F1
        // by >= 15 percentage points (0.15) over unconstrained neural extraction!
        let f1_gain = m_mdl.combined_f1 - m_neural.combined_f1;
        assert!(
            f1_gain >= 0.15,
            "{domain}: expected >= +0.15 F1 gain over unconstrained neural, got +{f1_gain:.3} ({:.3} vs {:.3})",
            m_mdl.combined_f1,
            m_neural.combined_f1
        );
        assert!(
            m_mdl.combined_f1 >= m_ont.combined_f1,
            "{domain}: MDL pruning must improve or match Ontology-only F1 ({:.3} vs {:.3})",
            m_mdl.combined_f1,
            m_ont.combined_f1
        );
        assert!(
            mdl_report.mdl_bits_after < mdl_report.mdl_bits_before,
            "{domain}: MDL pruning must strictly reduce total description length ({:.1} vs {:.1})",
            mdl_report.mdl_bits_after,
            mdl_report.mdl_bits_before
        );

        // Bounded *type* growth across D = 10 -> 100 documents. Property keys are not
        // counted here and do grow with the corpus; the bound is on labels and edge types.
        let (_, docs_10, _, _) = build_domain_benchmark(domain, 10);
        let tuples_10 = extract_candidates_from_documents(&docs_10);
        let neural_10 = induce_schema(
            &tuples_10,
            None,
            &SchemaInductionConfig {
                mode: InductionMode::UnconstrainedNeural,
                ..SchemaInductionConfig::default()
            },
        );
        let mdl_10 = induce_schema(
            &tuples_10,
            Some(&ont),
            &SchemaInductionConfig::default(),
        );
        let neural_types_10 =
            neural_10.schema_doc.labels.len() + neural_10.schema_doc.edge_types.len();
        let mdl_types_10 = mdl_10.schema_doc.labels.len() + mdl_10.schema_doc.edge_types.len();
        // Over a 10x corpus increase (10 -> 100 docs) the unconstrained baseline proliferates
        // types, while Ont+MDL stays flat on canonical + novel types.
        assert!(
            m_neural.distinct_type_count > neural_types_10 * 3,
            "{domain}: unconstrained baseline should proliferate as corpus grows"
        );
        assert!(
            m_mdl.distinct_type_count <= mdl_types_10 + 2,
            "{domain}: Ont+MDL schema must remain sub-linearly bounded (D=10 had {mdl_types_10}, D=100 had {})",
            m_mdl.distinct_type_count
        );
    }
}

#[test]
fn deterministic_schema_doc_provenance_ingestion_and_typed_mcp_tool_generation() {
    let (ont, docs, _, _) = build_domain_benchmark("biomedical", 24);
    let tuples = extract_candidates_from_documents(&docs);

    let cfg = SchemaInductionConfig::default();
    let r1 = induce_schema(&tuples, Some(&ont), &cfg);
    let r2 = induce_schema(&tuples, Some(&ont), &cfg);

    // Byte-deterministic Mermaid & Markdown SchemaDoc outputs
    assert_eq!(r1.schema_doc.to_mermaid(), r2.schema_doc.to_mermaid());
    assert_eq!(r1.schema_doc.to_markdown(), r2.schema_doc.to_markdown());

    // Novel high-support relation `CO_EXPRESSED_WITH` (absent from seed Turtle ontology!) is preserved
    // and its variant `CO_EXPRESSED_ALONGSIDE` is merged into it by Stage-3 MDL!
    assert!(
        r1.schema_doc.edge_types.contains_key("CO_EXPRESSED_WITH")
            || r1.schema_doc.edge_types.contains_key("CO_EXPRESSED_ALONGSIDE"),
        "novel high-support relation must not be dropped: {:?}",
        r1.schema_doc.edge_types
    );
    assert!(
        !r1.reified_relations.is_empty(),
        "singleton IC50 attribute edges must be reified into node properties"
    );

    // Ingest into GraphStore and verify SGAF dedup, provenance.rs fields, and TRUST-05 `_generated`
    let mut store = GraphStore::new();
    let summary = r1
        .ingest_into_store(&tuples, &mut store, "default")
        .expect("ingest induced schema");
    assert!(summary.nodes_created > 0 && summary.edges_created > 0);
    assert!(summary.properties_reified > 0);

    for node in store.all_nodes() {
        let prov = provenance_of(&store, node.id);
        assert!(
            prov.is_reproducible(),
            "ingested node {:?} missing reproducible provenance: {prov:?}",
            node.id
        );
        assert_eq!(redistributable(&store, node.id), Redistributable::Yes);
        assert!(
            store.node_property(node.id, "_generated").is_some(),
            "ingested node {:?} missing TRUST-05 _generated marker",
            node.id
        );
    }

    // Typed MCP tool generation & governed EnrichConfig bootstrap
    let mcp_tools = r1.generate_typed_mcp_tools();
    assert_eq!(
        mcp_tools.len(),
        r1.schema_doc.labels.len() + r1.schema_doc.triples.len()
    );
    let enrich_cfg = EnrichConfig::from_induced_schema(&r1, 0.75);
    assert!(enrich_cfg.policies.contains_key("Drug"));

    // Also verify `UpperOntology::from_store_hierarchy` integration
    let mut tax_store = GraphStore::new();
    let root = tax_store.create_node("Concept");
    tax_store
        .set_node_property("default", root, "name", "ChemicalEntity")
        .unwrap();
    let child = tax_store.create_node("Concept");
    tax_store
        .set_node_property("default", child, "name", "Drug")
        .unwrap();
    tax_store.create_edge(child, root, "IS_A").unwrap();
    let store_ont = UpperOntology::from_store_hierarchy(&tax_store, "Concept", "name", "IS_A");
    assert!(store_ont.subsumes("Drug", "ChemicalEntity"));
    assert_eq!(
        store_ont.lowest_common_ancestor("Drug", "ChemicalEntity"),
        Some("ChemicalEntity".to_string())
    );
}


/// A phrase that asserts the opposite of an ontology relation must not be aligned onto it.
#[test]
fn alignment_refuses_to_flip_polarity_and_keeps_the_raw_phrase() {
    let ttl = r#"
        @prefix ex: <http://example.org/onto#> .
        ex:Drug a owl:Class .
        ex:Disease a owl:Class .
        ex:TREATS a owl:ObjectProperty ; rdfs:domain ex:Drug ; rdfs:range ex:Disease .
        ex:ASSOCIATED_WITH a owl:ObjectProperty ; rdfs:domain ex:Drug ; rdfs:range ex:Disease .
    "#;
    let ont = UpperOntology::from_turtle(ttl);
    assert!(ont.relations.contains_key("TREATS"));

    let docs = vec![CorpusDocument {
        doc_id: "d1".to_string(),
        source_uri: "urn:test:d1".to_string(),
        source_version: "v1".to_string(),
        license: Some("CC-BY-4.0".to_string()),
        text: [
            "Thalidomide [Drug] --CONTRAINDICATED_FOR--> Pregnancy [Disease]",
            "Aspirin [Drug] --NOT_ASSOCIATED_WITH--> Asthma [Disease]",
        ]
        .join("\n"),
    }];
    let tuples = extract_candidates_from_documents(&docs);
    assert_eq!(tuples.len(), 2);
    let report = induce_schema(&tuples, Some(&ont), &SchemaInductionConfig::default());

    for phrase in ["CONTRAINDICATED_FOR", "NOT_ASSOCIATED_WITH"] {
        let dec = report
            .relation_alignments
            .get(phrase)
            .unwrap_or_else(|| panic!("no alignment decision for {phrase}"));
        assert!(
            dec.stage != "stage2-ontology-aligned",
            "{phrase} was aligned to {} -- that is the opposite claim",
            dec.canonical_target
        );
        assert_eq!(
            dec.canonical_target, phrase,
            "an unaligned phrase must keep its own name"
        );
    }
}

/// Each phrase on its own against one ontology relation: only same-polarity ones may align.
#[test]
fn alignment_needs_the_same_polarity_not_just_similar_words() {
    // (relation, its synonyms, phrase, may it align)
    let cases = [
        ("ACTIVATES_EXPRESSION_OF", "", "INHIBITS_EXPRESSION_OF", false),
        ("ACTIVATES_EXPRESSION_OF", "", "INACTIVATES_EXPRESSION_OF", false),
        ("INCREASES_RISK_OF", "", "DECREASES_RISK_OF", false),
        ("UPREGULATES_GENE", "", "DOWNREGULATES_GENE", false),
        // The ontology relation states no direction, so mapping onto it would lose one.
        ("AFFECTS_EXPRESSION_OF", "", "INHIBITS_EXPRESSION_OF", false),
        // ... unless the ontology lists the phrase itself.
        ("AFFECTS_EXPRESSION_OF", "INHIBITS_EXPRESSION_OF", "INHIBITS_EXPRESSION_OF", true),
        // The synonym is checked even when the canonical name is of the other polarity.
        ("INHIBITS_EXPRESSION_OF", "ACTIVATES_EXPRESSION_OF", "ACTIVATES_EXPRESSION_OF", true),
        ("HAS_SIDE_EFFECT", "", "LACKS_SIDE_EFFECT", false),
        ("INCREASES_RISK_OF", "", "INCREASED_RISK_OF", true),
        // `de` and `dis` start ordinary words too.
        ("DETECTS_DISEASE", "", "DETECTS_DISEASE_IN", true),
    ];
    for (relation, synonyms, phrase, may_align) in cases {
        let alt = if synonyms.is_empty() {
            String::new()
        } else {
            format!(" ; skos:altLabel \"{synonyms}\"")
        };
        let ont = UpperOntology::from_turtle(&format!(
            "ex:Thing a owl:Class .\nex:{relation} a owl:ObjectProperty{alt} .\n"
        ));
        assert!(ont.relations.contains_key(relation), "{relation} did not load");
        let docs = vec![one_doc(&format!("A1 [Thing] --{phrase}--> B1 [Thing]"))];
        let tuples = extract_candidates_from_documents(&docs);
        let report = induce_schema(&tuples, Some(&ont), &SchemaInductionConfig::default());
        let dec = &report.relation_alignments[phrase];
        assert_eq!(
            dec.stage == "stage2-ontology-aligned",
            may_align,
            "{phrase} against {relation} [{synonyms}]: {dec:?}"
        );
        if !may_align {
            assert_eq!(dec.canonical_target, phrase, "the raw phrase must be kept");
        }
    }
}

/// The MDL stage merges near-duplicates by the same similarity, so it needs the same guard.
#[test]
fn mdl_merging_does_not_flip_polarity() {
    let docs = vec![one_doc(
        "A1 [Protein] --BINDS_TO_RECEPTOR_SITE--> B1 [Receptor]\n\
         A2 [Protein] --BINDS_TO_RECEPTOR_SITE--> B2 [Receptor]\n\
         A3 [Protein] --NOT_BINDS_TO_RECEPTOR_SITE--> B3 [Receptor]\n\
         A4 [Protein] --BINDS_TO_THE_RECEPTOR_SITE--> B4 [Receptor]",
    )];
    let tuples = extract_candidates_from_documents(&docs);
    let report = induce_schema(&tuples, None, &SchemaInductionConfig::default());
    let target = |phrase: &str| report.relation_alignments[phrase].canonical_target.as_str();
    assert_eq!(target("NOT_BINDS_TO_RECEPTOR_SITE"), "NOT_BINDS_TO_RECEPTOR_SITE");
    // The control: a harmless near-duplicate is still merged, so the guard is what decided.
    assert_eq!(target("BINDS_TO_THE_RECEPTOR_SITE"), "BINDS_TO_RECEPTOR_SITE");
}

fn one_doc(text: &str) -> CorpusDocument {
    CorpusDocument {
        doc_id: "d1".to_string(),
        source_uri: "urn:test:d1".to_string(),
        source_version: "v1".to_string(),
        license: Some("CC-BY-4.0".to_string()),
        text: text.to_string(),
    }
}

/// An unrecognised licence is not permission to redistribute.
#[test]
fn an_unknown_licence_is_not_redistributable() {
    use samyama::agent::schema_induction::redistributable_for_license;
    assert_eq!(
        redistributable_for_license(Some("All rights reserved")),
        Redistributable::No
    );
    assert_eq!(
        redistributable_for_license(Some("Internal-Use-Only-2026")),
        Redistributable::Unknown
    );
    assert_eq!(redistributable_for_license(None), Redistributable::Unknown);
    // Both contain the letters MIT.
    for not_mit in ["Limited use", "Redistribution permitted on request"] {
        assert_eq!(
            redistributable_for_license(Some(not_mit)),
            Redistributable::Unknown,
            "{not_mit}"
        );
    }
    assert_eq!(redistributable_for_license(Some("MIT License")), Redistributable::Yes);
    assert_eq!(
        redistributable_for_license(Some("CC-BY-4.0")),
        Redistributable::Yes
    );

    let docs = vec![CorpusDocument {
        doc_id: "d1".to_string(),
        source_uri: "urn:test:d1".to_string(),
        source_version: "v1".to_string(),
        license: Some("All rights reserved".to_string()),
        text: "AcmeDrug [Drug] --TREATS--> Flu [Disease]".to_string(),
    }];
    let tuples = extract_candidates_from_documents(&docs);
    assert_eq!(
        tuples[0].span.redistributable,
        Redistributable::No,
        "a licence string is not a grant"
    );
    assert!(
        !tuples[0].span.retrieved_at.starts_with("2026-12-26T00:00:00"),
        "retrieved_at must be the time of the run, not a constant"
    );

    let report = induce_schema(&tuples, None, &SchemaInductionConfig::default());
    let mut store = GraphStore::new();
    report.ingest_into_store(&tuples, &mut store, "default").unwrap();
    for node in store.all_nodes() {
        assert_eq!(redistributable(&store, node.id), Redistributable::No);
    }
}

/// Reification turns an attribute-like target into a property; it must not overwrite the
/// entity's own name, lose a second value, or delete a real entity.
#[test]
fn reification_keeps_the_entity_name_every_value_and_every_real_node() {
    let docs = vec![CorpusDocument {
        doc_id: "d1".to_string(),
        source_uri: "urn:test:d1".to_string(),
        source_version: "v1".to_string(),
        license: Some("CC-BY-4.0".to_string()),
        text: [
            "Chiller-1 [Chiller] --HAS_NAME--> CH-ONE [NameLiteral]",
            "Chiller-1 [Chiller] --HAS_READING--> 4.1 [MeasurementValue]",
            "Chiller-1 [Chiller] --HAS_READING--> 4.7 [MeasurementValue]",
            "Chiller-1 [Chiller] --SERVICED_BY--> Acme Field Services [ServiceVendor]",
            // Digits in a name, attribute words inside a label, and a phrase whose first
            // target is a value and whose second is an entity.
            "Chiller-1 [Chiller] --HAS_VARIANT--> TP53 [Marker]",
            "Chiller-1 [Chiller] --PLACED_IN--> North Wing [Residence]",
            "Chiller-1 [Chiller] --LINKED_TO--> 7 [MeasurementValue]",
            "Chiller-1 [Chiller] --LINKED_TO--> Pump-1 [Pump]",
        ]
        .join("\n"),
    }];
    let tuples = extract_candidates_from_documents(&docs);
    let report = induce_schema(&tuples, None, &SchemaInductionConfig::default());
    let mut store = GraphStore::new();
    report.ingest_into_store(&tuples, &mut store, "default").unwrap();

    let chiller = store
        .all_nodes()
        .into_iter()
        .find(|n| n.labels.iter().any(|l| l.as_str() == "Chiller"))
        .expect("chiller node");
    assert_eq!(
        store.node_property(chiller.id, "name"),
        Some(PropertyValue::String("Chiller-1".to_string())),
        "reifying HAS_NAME must not replace the entity's own name"
    );
    match store.node_property(chiller.id, "reading") {
        Some(PropertyValue::Array(vals)) => assert_eq!(vals.len(), 2, "both readings kept"),
        other => panic!("expected both reified readings, got {other:?}"),
    }
    for label in ["ServiceVendor", "Marker", "Residence", "Pump"] {
        assert!(
            store
                .all_nodes()
                .iter()
                .any(|n| n.labels.iter().any(|l| l.as_str() == label)),
            "reification deleted the :{label} entity"
        );
    }
}

/// Full IRIs contain dots; splitting a Turtle file on every dot parsed nothing and said so
/// to no one.
#[test]
fn turtle_with_full_iris_parses() {
    let ttl = r#"
        <http://purl.obolibrary.org/obo/CHEBI_23888> a <http://www.w3.org/2002/07/owl#Class> .
        <http://purl.obolibrary.org/obo/MONDO_0000001> a <http://www.w3.org/2002/07/owl#Class> .
        <http://example.org/v1.2/TREATS> a <http://www.w3.org/2002/07/owl#ObjectProperty> ;
            <http://www.w3.org/2000/01/rdf-schema#domain> <http://purl.obolibrary.org/obo/CHEBI_23888> .
    "#;
    let ont = UpperOntology::from_turtle(ttl);
    assert!(
        ont.classes.contains_key("CHEBI_23888") && ont.classes.contains_key("MONDO_0000001"),
        "classes from full-IRI statements must be parsed, got {:?}",
        ont.classes.keys().collect::<Vec<_>>()
    );
    assert!(
        ont.relations.contains_key("TREATS"),
        "object property declared with a dotted IRI must be parsed"
    );
}

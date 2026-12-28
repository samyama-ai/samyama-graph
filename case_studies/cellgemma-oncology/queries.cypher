// CellGemma Oncology & Cross-Therapeutic Closed-Loop Perturbation KG (#2452)
// Schema:
//   Gene{symbol,hgnc_id,description,in_cellgemma_vocab,druggable_tier,oncology_resistance_role}
//   Compound{compound_id,name,modality,mechanism,clinical_phase}
//   CellState{state_id,name,lineage,tissue_uberon,disease_mondo,indication,is_healthy,cell_sentence,state_vector}
//   PerturbationRun{run_id,compound_id,cell_state_id,dose_um,duration_hours,model,confidence,_generated}
//   CandidateRegimen{regimen_id,primer_id,primer_name,backbone_name,target_gene,indication,clinical_phase,
//                    is_ddi_safe,pareto_rank,net_tumor_sensitization,neg_tumor_sensitization,
//                    off_tumor_toxicity,clinical_risk_burden}
//   Pathway{pathway_id,name,domain,is_escape_pathway}  ClinicalTrial{nct_id,phase,title}
//   GOTerm{code,name,escape_weight}  MedDRATerm{code,name,toxicity_burden}
// Edges:
//   TARGETS INTERACTS_WITH EVALUATED_IN_TRIAL IN_PATHWAY REGULATES_PATHWAY_PEER
//   WETLAB_VALIDATED_SENSITIZES PERTURBS_IN EVALUATED_ON UPREGULATES DOWNREGULATES
//   USES_PRIMER PAIRED_WITH_BACKBONE IS_A_GO IS_A_MEDDRA

// @query Stage-1 federated DDI pruning | Prune candidate primers carrying CONTRAINDICATED or SEVERE CYP3A4/payload drug-drug interactions before GPU simulation
MATCH (c:Compound)-[d:INTERACTS_WITH]->(backbone:Compound)
WHERE d.severity = "CONTRAINDICATED" OR d.severity = "SEVERE"
RETURN c.name AS rejected_primer, backbone.name AS targeted_backbone, d.severity AS ddi_severity, d.mechanism AS clinical_rationale
ORDER BY ddi_severity, rejected_primer;

// @query TRUST-05 wet-lab vs CellGemma provenance split | Separate wet-lab validated sensitization facts (_generated IS NULL) from in-silico google/cellgemma-e4b predictions
MATCH (c:Compound)-[w:WETLAB_VALIDATED_SENSITIZES]->(g:Gene)
WHERE w._generated IS NULL
MATCH (c)-[:PERTURBS_IN]->(run:PerturbationRun)-[p:UPREGULATES]->(g)
WHERE p._generated IS NOT NULL
RETURN c.name AS primer, g.symbol AS antigen, w.cell_lines AS wetlab_lines, avg(p.lfc) AS mean_cellgemma_lfc, count(run) AS simulated_runs;

// @query GPNMB CAR-T thyroid sensitization vs efflux trap | Compare NVP-BHG712 against Vorinostat across B-CPAP, IHH-4, TPC-1 and healthy cardiomyocytes
MATCH (r:CandidateRegimen)
WHERE r.target_gene = "GPNMB" AND r.indication = "Thyroid_Carcinoma" AND r.is_ddi_safe = true
RETURN r.pareto_rank AS pareto_rank, r.primer_name AS primer, r.backbone_name AS backbone, r.net_tumor_sensitization AS net_tumor_lfc, r.off_tumor_toxicity AS max_healthy_lfc, r.clinical_phase AS phase
ORDER BY pareto_rank ASC, net_tumor_lfc DESC;

// @query Solid-tumor ADC priming (HER2-low & NECTIN4-low) | Selective surface antigen boosting for Trastuzumab-Deruxtecan and Enfortumab-Vedotin without ABCB1 efflux induction
MATCH (r:CandidateRegimen)
WHERE (r.target_gene = "ERBB2" OR r.target_gene = "NECTIN4") AND r.is_ddi_safe = true
RETURN r.indication AS cohort, r.target_gene AS antigen, r.primer_name AS primer, r.backbone_name AS adc_backbone, r.pareto_rank AS pareto_rank, r.net_tumor_sensitization AS net_tumor_lfc, r.off_tumor_toxicity AS healthy_off_tumor_lfc
ORDER BY cohort, pareto_rank ASC;

// @query OEH MedDRA organ-toxicity subtree roll-up | Sub-microsecond hierarchical roll-up of cardiac dose-limiting toxicity burden via ADR-035 OEH index
MATCH (pt)-[:IS_A_MEDDRA*0..]->(soc:MedDRATerm {code: "SOC_CARDIAC"})
RETURN sum(pt.toxicity_burden) AS cardiac_subtree_toxicity_burden;

// @query HNSW T-cell phenotypic state reversal (I&I) | Nearest single-cell states to healthy homeostatic FOXP3+ Tregs after TYK2, TL1A, and JAK1 perturbation
CALL db.index.vector.queryNodes("CellState", "state_vector", [0.02, 0.03, 0.02, 0.30, 0.04, 0.05, 0.96, 0.94, 0.22, 0.91, 0.88, 0.10, 0.04, 0.05, 0.25, 0.28], 4)
YIELD node, score
RETURN node.name AS cell_state, node.lineage AS lineage, score AS cosine_distance
ORDER BY cosine_distance ASC;

// @query Native MO-BMWR multi-objective Pareto solve | Run parameter-free multi-objective Best-Mean-Worst-Random optimization over regimen sensitization, off-tumor toxicity, and clinical risk
CALL algo.or.solve({label: "CandidateRegimen", property: "pareto_weight", costProperties: ["neg_tumor_sensitization", "off_tumor_toxicity", "clinical_risk_burden"], algorithm: "MOBMWR", populationSize: 30, maxIterations: 40, lowerBound: 0.0, upperBound: 1.0, seed: 42})
YIELD algorithm, front_size, feasible, iterations
RETURN algorithm, front_size, feasible, iterations;

# CellGemma Closed-Loop Perturbation & Pareto Combination Discovery (`#2452`)

Pairing **Samyama Graph** (Apache 2.0, single Rust binary) with Google DeepMind's **`CellGemma`** (`google/cellgemma-e4b`, Apache 2.0, Gemma 4 E4B ~4.5B active parameters) turns single-cell perturbation prediction into a governed, multi-objective translational combination-discovery engine on a single air-gapped workstation.

Standalone single-cell perturbation models predict $\Delta\text{transcriptome} = f(\text{cell\_state}, \text{perturbation})$, but hit three clinical walls: combinatorial explosion across $10^4$ compounds $\times$ cell states, blindness to off-tumor healthy bystander toxicity / payload-efflux bypass (`ABCB1`, `MET`, `BCL2L1`) / severe drug-drug interactions (`CYP3A4`), and multi-objective trade-offs across tumor sensitization, healthy-lineage selectivity, and clinical maturity. This case study demonstrates the complete 5-stage closed loop:

1. **Federated 4-KG Entity Dedup (`ADR-019`)**: Merges `:Gene` on HGNC `symbol` and `:Compound` on `compound_id` across `pathways-kg`, `druginteractions-kg`, `clinicaltrials-kg`, and `breast-cancer-pathway-kg` slices (38 cross-KG entity merges, aligned to `CellGemma`'s HGNC gene-token vocabulary).
2. **Governed `TRUST-05` Write-Back (`_generated`)**: Stamps every *in silico* `:PerturbationRun` node and `[:UPREGULATES]` / `[:DOWNREGULATES]` edge with `_generated = {created: true, model: "google/cellgemma-e4b", stage: "stage1_tokens+stage2_mlp", confidence: ...}` so `WHERE r._generated IS NULL` cleanly separates wet-lab validated facts from model predictions.
3. **HNSW Vector Search (`cell_state_hnsw`)**: Ranks post-perturbation single-cell states (`TYK2`, `TL1A`, `JAK1`) by cosine proximity to healthy homeostatic `FOXP3+` regulatory T-cells.
4. **OEH Hierarchy Index (`ADR-035`)**: Sub-microsecond reflexive poset roll-ups over GO drug-resistance subtrees (`go_resistance_hierarchy`) and MedDRA System Organ Class toxicity burden (`meddra_organ_toxicity`).
5. **Multi-Objective Pareto Discovery (`CALL algo.or.solve` `MOBMWR`)**: Reproduces `CellGemma`'s wet-lab validated **`NVP-BHG712`** discovery on the Rank-1 Pareto frontier for `+GPNMB` solid-tumor CAR-T sensitization across thyroid carcinoma lines (`B-CPAP`, `IHH-4`, `TPC-1`), while pruning `Ketoconazole` (`CONTRAINDICATED` `CYP3A4` DDI) and dominating `Vorinostat` (`ABCB1` efflux + healthy cardiomyocyte off-tumor upregulation).

## Schema & Scale

- **Snapshot**: `cellgemma-oncology.sgsnap` (`12 KB` gzipped JSONL, SHA-256 `103e3f12ec2e438ed7bbb1574ab2cf39e955dac2c030b5abc90e3e054522f863`), built deterministically by [`examples/cellgemma_build_snapshot.rs`](../../examples/cellgemma_build_snapshot.rs).
- **Nodes (`135`)**: `:Gene` (32 HGNC symbols), `:Compound` (15 small-molecule primers & CAR-T/ADC backbones), `:CellState` (16 tumor, healthy CellxGene bystander, I&I, and cardiometabolic states with 16-D HNSW `state_vector`), `:PerturbationRun` (36 paired runs), `:CandidateRegimen` (9 regimens), `:ClinicalTrial` (15 NCT trials), `:Pathway` (7 Reactome pathways), `:GOTerm` (9), `:MedDRATerm` (9).
- **Edges (`238`)**: `TARGETS`, `INTERACTS_WITH`, `EVALUATED_IN_TRIAL`, `IN_PATHWAY`, `REGULATES_PATHWAY_PEER`, `WETLAB_VALIDATED_SENSITIZES`, `PERTURBS_IN`, `EVALUATED_ON`, `UPREGULATES`, `DOWNREGULATES`, `USES_PRIMER`, `PAIRED_WITH_BACKBONE`, `IS_A_GO`, `IS_A_MEDDRA`.
- **Indices**: 1 HNSW cosine vector index (`cell_state_hnsw`), 2 OEH hierarchy roll-up indices (`go_resistance_hierarchy`, `meddra_organ_toxicity`).

## Run & Verify

```bash
cd case_studies/cellgemma-oncology
./run.sh
```

To run live GPU perturbations with `google/cellgemma-e4b` (or `--mock` dry-run), see [`examples/cellgemma_perturbation/cellgemma_bridge.py`](../../examples/cellgemma_perturbation/cellgemma_bridge.py).

## Showcase Queries (`queries.cypher`)

1. **Stage-1 federated DDI pruning** — filters primers carrying `CONTRAINDICATED` or `SEVERE` DDIs against the targeted backbone.
2. **TRUST-05 wet-lab vs `CellGemma` provenance split** — contrasts `WHERE w._generated IS NULL` ground truth against *in silico* `google/cellgemma-e4b` runs.
3. **`+GPNMB` CAR-T thyroid sensitization vs efflux trap** — surfaces `NVP-BHG712` and `Trametinib` on Rank 1 while penalizing `Vorinostat`.
4. **Solid-tumor ADC priming (`ERBB2`-low & `NECTIN4`-low)** — identifies `Tucatinib + T-DXd` and `Tazemetostat + Enfortumab-Vedotin` without `ABCB1` efflux induction.
5. **OEH MedDRA organ-toxicity subtree roll-up** — aggregates `SOC_CARDIAC` toxicity burden via `[:IS_A_MEDDRA*0..]`.
6. **HNSW T-cell phenotypic state reversal (I&I)** — queries `db.index.vector.queryNodes` around `Homeostatic-Treg-Healthy`.
7. **Native `MO-BMWR` multi-objective Pareto solve** — executes `CALL algo.or.solve({algorithm: "MOBMWR", ...})` over 3-objective regimen costs.

## Data Sources & Attribution

- **Pathways & Ontology**: Reactome & Gene Ontology (`CC-BY 4.0`), STRING (`CC-BY 4.0`).
- **Compounds & Pharmacology**: ChEMBL v34 (`CC-BY-SA 3.0`), OpenFDA / DailyMed DDI summaries (`CC0` public domain).
- **Clinical Trials**: ClinicalTrials.gov / AACT (`CC0` public domain).
- **Resistance & Perturbation Benchmark**: CIViC / OpenTargets (`CC0` / `CC-BY 4.0`) and Google DeepMind `CellGemma` (`google/cellgemma-e4b`, `Apache-2.0`) thyroid `GPNMB` sensitization referenceslice.

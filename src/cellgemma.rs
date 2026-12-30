//! Closed-loop single-cell perturbation & multi-objective Pareto combination discovery
//! pairing Samyama Graph with Google DeepMind's Apache-2.0 `CellGemma` (`google/cellgemma-e4b`) (#2452).
//!
//! Architecture stages:
//! 1. **Federated Biomedical KG (`.sgsnap`)**: Cross-KG dedup (`ADR-019`) merging `:Gene` on HGNC
//!    `symbol` and `:Compound` on `compound_id` across `pathways-kg`, `druginteractions-kg`,
//!    `clinicaltrials-kg`, and `breast-cancer-pathway-kg` slices, aligned to `CellGemma`'s HGNC
//!    gene-token vocabulary via [`crate::agent::enrich::Materialize::vocabulary`].
//! 2. **Governed `CellGemma` Perturbation Write-Back (`TRUST-05`)**: Paired simulation over
//!    resistant tumor `:CellState` and healthy bystander `:CellState` cell sentences, stamping
//!    all *in silico* `:PerturbationRun` nodes and `[:UPREGULATES]` / `[:DOWNREGULATES]` edges
//!    with `_generated` provenance (`model: "google/cellgemma-e4b"`, `stage`, `confidence`) so
//!    `WHERE r._generated IS NULL` cleanly separates wet-lab ground truth from predictions.
//! 3. **HNSW Vector Index**: `CellState.state_vector` nearest-neighbor search for phenotypic
//!    state reversal (e.g., steering pathogenic Th17/Th2 T-cells back to homeostatic Treg states).
//! 4. **OEH Hierarchy Index (`ADR-035`)**: ~16 ns GO resistance/bypass and MedDRA organ-toxicity
//!    poset subtree roll-ups.
//! 5. **Multi-Objective Pareto Optimization (`MO-BMWR` / `CypherMOProblem`)**: Discovers
//!    non-dominated `(Primer + Targeted Backbone)` regimens balancing tumor antigen upregulation
//!    minus efflux/bypass escape (`f_1`), healthy bystander off-tumor selectivity (`f_2`), and
//!    clinical phase maturity + zero severe DDI + low MedDRA organ-toxicity burden (`f_3`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, Cursor, Write};
use std::sync::{Arc, RwLock};

use flate2::read::GzDecoder;
use flate2::{Compression, GzBuilder};
use ndarray::Array1;
use samyama_optimization::algorithms::{MOBMWRSolver, MOBMWRVariant};
use samyama_optimization::common::SolverConfig;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::agent::enrich::{Materialize, GENERATED_PROPERTY};
use crate::graph::{EdgeId, EdgeType, GraphError, GraphStore, Label, NodeId, PropertyValue};
use crate::index::hierarchy::{HierarchySpec, RollupOp};
use crate::optimization::CypherMOProblem;
use crate::query::QueryEngine;
use crate::snapshot::{export_tenant, import_tenant_with_dedup_options};
use crate::vector::index::Quantization;
use crate::vector::DistanceMetric;

/// Canonical HuggingFace model identifier for Apache-2.0 `CellGemma` (Gemma 4 E4B).
pub const CELLGEMMA_MODEL_ID: &str = "google/cellgemma-e4b";
/// Default stage descriptor covering Stage-1 residual DE gene tokens + Stage-2 `ExpressionDecoder` MLP.
pub const CELLGEMMA_DEFAULT_STAGE: &str = "stage1_tokens+stage2_mlp";
/// Default HNSW embedding dimension for latent single-cell transcriptomic state vectors in the reference slice.
pub const CELLSTATE_VECTOR_DIM: usize = 16;

/// Curated HGNC protein-coding gene symbols aligned to `CellGemma`'s dedicated single-token vocabulary.
pub const CELLGEMMA_HGNC_VOCABULARY: &[(&str, &str, &str)] = &[
    // Oncology surface antigens (CAR-T / ADC / Bispecific targets)
    ("GPNMB", "HGNC:4462", "Osteoactivin / glycoprotein NMB solid-tumor CAR-T & ADC surface antigen"),
    ("ERBB2", "HGNC:3430", "Receptor tyrosine-protein kinase erbB-2 (HER2) ADC target"),
    ("NECTIN4", "HGNC:19688", "Nectin cell adhesion molecule 4 urothelial ADC target"),
    ("TACSTD2", "HGNC:11530", "Tumor-associated calcium signal transducer 2 (TROP2) ADC target"),
    ("TNFRSF17", "HGNC:11913", "B-cell maturation antigen (BCMA) myeloma bispecific/CAR-T target"),
    ("GPRC5D", "HGNC:13309", "G protein-coupled receptor class C group 5 member D myeloma target"),
    ("CD274", "HGNC:17635", "Programmed cell death 1 ligand 1 (PD-L1) immune checkpoint"),
    // Drug efflux, RTK bypass, and anti-apoptotic survival escape pathways
    ("ABCB1", "HGNC:40", "ATP-binding cassette sub-family B member 1 (MDR1 / P-gp payload efflux pump)"),
    ("ABCG2", "HGNC:74", "ATP-binding cassette sub-family G member 2 (BCRP efflux transporter)"),
    ("MET", "HGNC:7029", "MET proto-oncogene receptor tyrosine kinase bypass pathway"),
    ("AXL", "HGNC:905", "AXL receptor tyrosine kinase EMT & bypass resistance driver"),
    ("BCL2L1", "HGNC:992", "BCL-XL anti-apoptotic mitochondrial survival bypass"),
    ("MCL1", "HGNC:6943", "MCL1 apoptosis regulator survival resistance gene"),
    ("ESR1", "HGNC:3467", "Estrogen receptor 1 endocrine signaling & mutant escape driver"),
    // Small-molecule primer targets (kinases & epigenetic regulators)
    ("EPHB4", "HGNC:3395", "EPH receptor B4 tyrosine kinase (primary target of NVP-BHG712)"),
    ("KDR", "HGNC:6307", "Kinase insert domain receptor VEGFR2"),
    ("MAP2K1", "HGNC:6840", "Mitogen-activated protein kinase kinase 1 (MEK1)"),
    ("EZH2", "HGNC:3527", "Enhancer of zeste 2 polycomb repressive complex 2 subunit"),
    ("HDAC1", "HGNC:4852", "Histone deacetylase 1"),
    ("CYP3A4", "HGNC:2637", "Cytochrome P450 family 3 subfamily A member 4 metabolic DDI hub"),
    // Inflammation & Immunology (I&I) state-reversal targets & markers
    ("TYK2", "HGNC:12440", "Tyrosine kinase 2 IL-23/IL-12/Type-I IFN signaling kinase"),
    ("JAK1", "HGNC:6190", "Janus kinase 1 cytokine receptor transducer"),
    ("TNFSF15", "HGNC:11931", "TNF superfamily member 15 (TL1A) mucosal inflammation & fibrosis driver"),
    ("IL4R", "HGNC:6015", "Interleukin 4 receptor Th2 atopic inflammation axis"),
    ("IL17A", "HGNC:5981", "Interleukin 17A pathogenic Th17 effector cytokine"),
    ("FOXP3", "HGNC:6106", "Forkhead box P3 homeostatic regulatory T-cell master transcription factor"),
    // Cardiometabolic MASH fibrosis & skeletal-muscle preservation markers
    ("GLP1R", "HGNC:4324", "Glucagon-like peptide 1 receptor incretin axis"),
    ("TGFB1", "HGNC:11766", "Transforming growth factor beta 1 hepatic/renal fibrotic driver"),
    ("COL1A1", "HGNC:2197", "Collagen type I alpha 1 chain extracellular matrix fibrosis marker"),
    ("TRIM63", "HGNC:16020", "Muscle RING-finger protein-1 (MuRF1) skeletal-muscle atrophy marker"),
    ("FBXO32", "HGNC:16731", "Atrogin-1 skeletal-muscle proteolysis marker"),
    ("MYH7", "HGNC:7577", "Myosin heavy chain 7 sarcomeric structural integrity transcript"),
];

/// Errors returned by the `CellGemma` closed-loop perturbation & Pareto discovery pipeline.
#[derive(Debug, thiserror::Error)]
pub enum CellGemmaError {
    #[error("graph store error: {0}")]
    Graph(#[from] GraphError),
    #[error("vector index error: {0}")]
    Vector(String),
    #[error("hierarchy index error: {0}")]
    Hierarchy(String),
    #[error("snapshot serialization/import error: {0}")]
    Snapshot(String),
    #[error("invalid perturbation specification: {0}")]
    InvalidSpec(String),
}

/// Build an ADR-031 [`Materialize`] specification whose `vocabulary` constrains relationship
/// materialization to `CellGemma`'s HGNC protein-coding gene token space (`src/agent/enrich.rs:63-74`).
pub fn build_cellgemma_materialize_spec(edge_type: &str) -> Materialize {
    let symbols: Vec<serde_json::Value> = CELLGEMMA_HGNC_VOCABULARY
        .iter()
        .map(|(sym, _, _)| serde_json::Value::String((*sym).to_string()))
        .collect();
    Materialize {
        edge_type: edge_type.to_string(),
        target_label: "Gene".to_string(),
        target_key: "symbol".to_string(),
        vocabulary: Some(serde_json::json!({
            "model": CELLGEMMA_MODEL_ID,
            "namespace": "HGNC",
            "token_count": CELLGEMMA_HGNC_VOCABULARY.len(),
            "gene_symbols": symbols,
        })),
    }
}

/// Build the `TRUST-05` `_generated` provenance map (`#1413`) stamped on every *in silico*
/// `CellGemma`-predicted node and edge so `WHERE r._generated IS NULL` excludes model predictions.
pub fn build_generated_provenance(stage: &str, confidence: f64, properties: &[&str]) -> PropertyValue {
    let mut map = HashMap::new();
    map.insert("created".to_string(), PropertyValue::Boolean(true));
    map.insert(
        "model".to_string(),
        PropertyValue::String(CELLGEMMA_MODEL_ID.to_string()),
    );
    map.insert("stage".to_string(), PropertyValue::String(stage.to_string()));
    map.insert("confidence".to_string(), PropertyValue::Float(confidence));
    map.insert(
        "properties".to_string(),
        PropertyValue::Array(
            properties
                .iter()
                .map(|p| PropertyValue::String((*p).to_string()))
                .collect(),
        ),
    );
    PropertyValue::Map(map)
}

/// One gene differential-expression prediction emitted by `CellGemma` Stage 1 + Stage 2.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PredictedGeneDelta {
    /// Canonical HGNC gene symbol (must exist in `CellGemma`'s vocabulary).
    pub symbol: String,
    /// Stage-2 continuous log2 fold-change (`> 0` upregulates, `< 0` downregulates).
    pub lfc: f64,
    /// Stage-1 residual token rank (`1` = strongest DE token).
    pub rank: i64,
    /// Stage-2 post-perturbation log1p-normalized expression.
    pub post_expr: f64,
}

/// Specification for recording one *in silico* `CellGemma` perturbation run in `GraphStore`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerturbationWriteSpec {
    pub run_id: String,
    pub compound_id: String,
    pub cell_state_id: String,
    pub dose_um: f64,
    pub duration_hours: i64,
    pub confidence: f64,
    pub stage: String,
    pub gene_deltas: Vec<PredictedGeneDelta>,
}

/// Record a governed `CellGemma` `:PerturbationRun` in `store`, stamping `_generated` (`TRUST-05`)
/// on both the `:PerturbationRun` node and every predicted `[:UPREGULATES]` / `[:DOWNREGULATES]` edge.
pub fn record_perturbation_run(
    store: &mut GraphStore,
    spec: &PerturbationWriteSpec,
) -> Result<(NodeId, Vec<EdgeId>), CellGemmaError> {
    if !(0.0..=1.0).contains(&spec.confidence) {
        return Err(CellGemmaError::InvalidSpec(format!(
            "confidence {} must lie in [0.0, 1.0]",
            spec.confidence
        )));
    }
    let compound_nid = find_node_by_prop(store, "Compound", "compound_id", &spec.compound_id)
        .ok_or_else(|| {
            CellGemmaError::InvalidSpec(format!("unknown Compound `{}`", spec.compound_id))
        })?;
    let state_nid = find_node_by_prop(store, "CellState", "state_id", &spec.cell_state_id)
        .ok_or_else(|| {
            CellGemmaError::InvalidSpec(format!("unknown CellState `{}`", spec.cell_state_id))
        })?;

    let run_nid = store.create_node("PerturbationRun");
    store.set_node_property("default", run_nid, "run_id", spec.run_id.as_str())?;
    store.set_node_property("default", run_nid, "compound_id", spec.compound_id.as_str())?;
    store.set_node_property("default", run_nid, "cell_state_id", spec.cell_state_id.as_str())?;
    store.set_node_property("default", run_nid, "dose_um", spec.dose_um)?;
    store.set_node_property("default", run_nid, "duration_hours", spec.duration_hours)?;
    store.set_node_property("default", run_nid, "model", CELLGEMMA_MODEL_ID)?;
    store.set_node_property("default", run_nid, "confidence", spec.confidence)?;
    let node_prov = build_generated_provenance(
        &spec.stage,
        spec.confidence,
        &["dose_um", "duration_hours", "confidence"],
    );
    store.set_node_property("default", run_nid, GENERATED_PROPERTY, node_prov)?;

    store.create_edge(compound_nid, run_nid, "PERTURBS_IN")?;
    store.create_edge(run_nid, state_nid, "EVALUATED_ON")?;

    let mut edge_ids = Vec::with_capacity(spec.gene_deltas.len());
    for delta in &spec.gene_deltas {
        let gene_nid = find_node_by_prop(store, "Gene", "symbol", &delta.symbol).ok_or_else(|| {
            CellGemmaError::InvalidSpec(format!(
                "predicted gene `{}` is missing from federated :Gene vocabulary",
                delta.symbol
            ))
        })?;
        let edge_type = if delta.lfc >= 0.0 {
            "UPREGULATES"
        } else {
            "DOWNREGULATES"
        };
        let eid = store.create_edge(run_nid, gene_nid, edge_type)?;
        store.set_edge_property(eid, "lfc", delta.lfc)?;
        store.set_edge_property(eid, "abs_lfc", delta.lfc.abs())?;
        store.set_edge_property(eid, "rank", delta.rank)?;
        store.set_edge_property(eid, "post_expr", delta.post_expr)?;
        store.set_edge_property(
            eid,
            GENERATED_PROPERTY,
            build_generated_provenance(&spec.stage, spec.confidence, &["lfc", "abs_lfc", "rank", "post_expr"]),
        )?;
        edge_ids.push(eid);
    }
    Ok((run_nid, edge_ids))
}

/// Summary of the 4-KG federated `.sgsnap` merge and closed-loop enrichment build.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FederatedBuildSummary {
    pub merged_entities_across_kgs: u64,
    pub unique_genes: usize,
    pub unique_compounds: usize,
    pub cell_states: usize,
    pub perturbation_runs: usize,
    pub candidate_regimens: usize,
}

/// Scored multi-objective combination candidate `(Primer + Targeted Backbone -> Target Antigen)`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ParetoSensitizationCandidate {
    pub regimen_id: String,
    pub primer_id: String,
    pub primer_name: String,
    pub backbone_name: String,
    pub target_gene: String,
    pub indication: String,
    pub clinical_phase: i64,
    /// Mean tumor target upregulation $\Delta\text{LFC}_{\text{tumor}}(d, g^\star)$.
    pub mean_tumor_target_lfc: f64,
    /// Escape/efflux activation penalty across `ABCB1`, `MET`, `BCL2L1`, `CD274`.
    pub bypass_efflux_activation: f64,
    /// Objective 1 (maximized conceptually; negated for minimization):
    /// `f1_net_tumor_sensitization = mean_tumor_target_lfc - bypass_efflux_activation`.
    pub f1_net_tumor_sensitization: f64,
    /// Objective 2 (minimized): $\max_{c \in \mathcal{C}_{\text{healthy}}} \max(0, \Delta\text{LFC}_c(d, g^\star))$.
    pub f2_max_healthy_off_tumor_lfc: f64,
    /// Objective 3 (minimized): `(4 - clinical_phase) * 0.25 + meddra_organ_toxicity_burden * 0.1`.
    pub f3_clinical_risk_burden: f64,
    /// Number of `SEVERE` or `CONTRAINDICATED` DDI edges against the backbone or lymphodepletion regimen.
    pub severe_ddi_count: usize,
    /// Non-dominated Pareto rank (`1` = true Pareto frontier among DDI-safe candidates).
    pub pareto_rank: usize,
}

/// Evaluate all candidate `(Primer + Backbone)` regimens for a given `target_gene` and `indication`,
/// pruning any candidate with `SEVERE`/`CONTRAINDICATED` DDIs and computing exact non-dominated
/// Pareto ranks across `(minimize -f1, minimize f2, minimize f3)`.
pub fn discover_pareto_sensitization_regimens(
    store: &GraphStore,
    target_gene: &str,
    indication: &str,
) -> Vec<ParetoSensitizationCandidate> {
    let bypass_genes: HashSet<&str> = ["ABCB1", "ABCG2", "MET", "AXL", "BCL2L1", "CD274"]
        .into_iter()
        .collect();

    // Map NodeId -> Gene symbol
    let mut gene_symbol_by_id: HashMap<NodeId, String> = HashMap::new();
    for g in store.get_nodes_by_label(&Label::new("Gene")) {
        if let Some(sym) = store
            .node_property(g.id, "symbol")
            .and_then(|v| v.as_string().map(str::to_string))
        {
            gene_symbol_by_id.insert(g.id, sym);
        }
    }

    // Map NodeId -> (state_id, is_healthy, indication_tag)
    let mut cell_states: HashMap<NodeId, (String, bool, String)> = HashMap::new();
    for cs in store.get_nodes_by_label(&Label::new("CellState")) {
        let sid = store
            .node_property(cs.id, "state_id")
            .and_then(|v| v.as_string().map(str::to_string))
            .unwrap_or_default();
        let is_healthy = store
            .node_property(cs.id, "is_healthy")
            .and_then(|v| v.as_boolean())
            .unwrap_or(false);
        let ind = store
            .node_property(cs.id, "indication")
            .and_then(|v| v.as_string().map(str::to_string))
            .unwrap_or_default();
        cell_states.insert(cs.id, (sid, is_healthy, ind));
    }

    // Index PerturbationRun metrics per compound_id
    #[derive(Default)]
    struct CompoundSimAgg {
        tumor_target_lfcs: Vec<f64>,
        bypass_positive_lfcs: Vec<f64>,
        healthy_target_lfcs: Vec<f64>,
    }
    let mut sim_by_compound: HashMap<String, CompoundSimAgg> = HashMap::new();

    for run in store.get_nodes_by_label(&Label::new("PerturbationRun")) {
        let cid = match store
            .node_property(run.id, "compound_id")
            .and_then(|v| v.as_string().map(str::to_string))
        {
            Some(s) => s,
            None => continue,
        };
        // Identify evaluated CellState
        let mut eval_state: Option<(bool, String)> = None;
        for edge in store.get_outgoing_edges(run.id) {
            if edge.edge_type.as_str() == "EVALUATED_ON" {
                if let Some((_, is_healthy, ind)) = cell_states.get(&edge.target) {
                    eval_state = Some((*is_healthy, ind.clone()));
                    break;
                }
            }
        }
        let (is_healthy, state_ind) = match eval_state {
            Some(x) => x,
            None => continue,
        };
        if !is_healthy && state_ind != indication {
            continue;
        }

        let entry = sim_by_compound.entry(cid).or_default();
        for edge in store.get_outgoing_edges(run.id) {
            let et = edge.edge_type.as_str();
            if et != "UPREGULATES" && et != "DOWNREGULATES" {
                continue;
            }
            let sym = match gene_symbol_by_id.get(&edge.target) {
                Some(s) => s.as_str(),
                None => continue,
            };
            let lfc = store
                .edge_property(edge.id, "lfc")
                .and_then(|v| v.as_float())
                .unwrap_or(0.0);
            if is_healthy {
                if sym == target_gene {
                    entry.healthy_target_lfcs.push(lfc.max(0.0));
                }
            } else if sym == target_gene {
                entry.tumor_target_lfcs.push(lfc);
            } else if bypass_genes.contains(sym) && lfc > 0.0 {
                entry.bypass_positive_lfcs.push(lfc);
            }
        }
    }

    // Gather CandidateRegimen / Compound pairs matching (target_gene, indication)
    let mut candidates = Vec::new();
    for reg in store.get_nodes_by_label(&Label::new("CandidateRegimen")) {
        let reg_target = store
            .node_property(reg.id, "target_gene")
            .and_then(|v| v.as_string().map(str::to_string))
            .unwrap_or_default();
        let reg_ind = store
            .node_property(reg.id, "indication")
            .and_then(|v| v.as_string().map(str::to_string))
            .unwrap_or_default();
        if reg_target != target_gene || reg_ind != indication {
            continue;
        }
        let regimen_id = store
            .node_property(reg.id, "regimen_id")
            .and_then(|v| v.as_string().map(str::to_string))
            .unwrap_or_default();
        let primer_id = store
            .node_property(reg.id, "primer_id")
            .and_then(|v| v.as_string().map(str::to_string))
            .unwrap_or_default();
        let primer_name = store
            .node_property(reg.id, "primer_name")
            .and_then(|v| v.as_string().map(str::to_string))
            .unwrap_or_default();
        let backbone_name = store
            .node_property(reg.id, "backbone_name")
            .and_then(|v| v.as_string().map(str::to_string))
            .unwrap_or_default();
        let clinical_phase = store
            .node_property(reg.id, "clinical_phase")
            .and_then(|v| v.as_integer())
            .unwrap_or(1);
        let meddra_burden = store
            .node_property(reg.id, "meddra_toxicity_burden")
            .and_then(|v| v.as_float())
            .unwrap_or(0.0);

        // Count SEVERE / CONTRAINDICATED DDIs on primer Compound
        let mut severe_ddi_count = 0usize;
        if let Some(primer_nid) = find_node_by_prop(store, "Compound", "compound_id", &primer_id) {
            for edge in store.get_outgoing_edges(primer_nid) {
                if edge.edge_type.as_str() == "INTERACTS_WITH" {
                    if let Some(sev) = store
                        .edge_property(edge.id, "severity")
                        .and_then(|v| v.as_string().map(str::to_string))
                    {
                        if sev == "CONTRAINDICATED" || sev == "SEVERE" {
                            severe_ddi_count += 1;
                        }
                    }
                }
            }
        }
        if severe_ddi_count > 0 {
            // Hard clinical safety filter (Stage-1 Cypher DDI gate)
            continue;
        }

        let agg = match sim_by_compound.get(&primer_id) {
            Some(a) if !a.tumor_target_lfcs.is_empty() => a,
            _ => continue,
        };
        let mean_tumor = agg.tumor_target_lfcs.iter().sum::<f64>() / (agg.tumor_target_lfcs.len() as f64);
        let bypass_sum: f64 = agg.bypass_positive_lfcs.iter().sum();
        let f1_net = mean_tumor - bypass_sum;
        let f2_healthy = agg
            .healthy_target_lfcs
            .iter()
            .copied()
            .fold(0.0_f64, f64::max);
        let f3_risk = ((4 - clinical_phase).max(0) as f64) * 0.25 + meddra_burden * 0.10;

        candidates.push(ParetoSensitizationCandidate {
            regimen_id,
            primer_id,
            primer_name,
            backbone_name,
            target_gene: target_gene.to_string(),
            indication: indication.to_string(),
            clinical_phase,
            mean_tumor_target_lfc: round4(mean_tumor),
            bypass_efflux_activation: round4(bypass_sum),
            f1_net_tumor_sensitization: round4(f1_net),
            f2_max_healthy_off_tumor_lfc: round4(f2_healthy),
            f3_clinical_risk_burden: round4(f3_risk),
            severe_ddi_count,
            pareto_rank: 0,
        });
    }

    assign_pareto_ranks(&mut candidates);
    candidates.sort_by(|a, b| {
        a.pareto_rank
            .cmp(&b.pareto_rank)
            .then_with(|| {
                b.f1_net_tumor_sensitization
                    .partial_cmp(&a.f1_net_tumor_sensitization)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| a.primer_name.cmp(&b.primer_name))
    });
    candidates
}

/// Run [`MOBMWRSolver`] over a 3-objective [`CypherMOProblem`] evaluating combination weights across
/// the DDI-safe `:CandidateRegimen` nodes for `(target_gene, indication)`, returning the continuous
/// Pareto front size and top weighted primer name.
pub fn solve_cypher_mo_bmwr(
    graph: Arc<RwLock<GraphStore>>,
    target_gene: &str,
    indication: &str,
    seed: u64,
) -> Result<(usize, String), CellGemmaError> {
    let regimens: Vec<(String, f64, f64, f64)> = {
        let store = graph
            .read()
            .map_err(|e| CellGemmaError::Snapshot(format!("lock poisoned: {e}")))?;
        let mut rows = Vec::new();
        for n in store.get_nodes_by_label(&Label::new("CandidateRegimen")) {
            let tg = store
                .node_property(n.id, "target_gene")
                .and_then(|v| v.as_string().map(str::to_string))
                .unwrap_or_default();
            let ind = store
                .node_property(n.id, "indication")
                .and_then(|v| v.as_string().map(str::to_string))
                .unwrap_or_default();
            let safe = store
                .node_property(n.id, "is_ddi_safe")
                .and_then(|v| v.as_boolean())
                .unwrap_or(false);
            if tg == target_gene && ind == indication && safe {
                let name = store
                    .node_property(n.id, "primer_name")
                    .and_then(|v| v.as_string().map(str::to_string))
                    .unwrap_or_default();
                let c1 = store
                    .node_property(n.id, "neg_tumor_sensitization")
                    .and_then(|v| v.as_float())
                    .unwrap_or(0.0);
                let c2 = store
                    .node_property(n.id, "off_tumor_toxicity")
                    .and_then(|v| v.as_float())
                    .unwrap_or(0.0);
                let c3 = store
                    .node_property(n.id, "clinical_risk_burden")
                    .and_then(|v| v.as_float())
                    .unwrap_or(0.0);
                rows.push((name, c1, c2, c3));
            }
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    };

    if regimens.is_empty() {
        return Err(CellGemmaError::InvalidSpec(format!(
            "no DDI-safe CandidateRegimen nodes for ({target_gene}, {indication})"
        )));
    }

    let dim = regimens.len();
    let lower = Array1::from_elem(dim, 0.01);
    let upper = Array1::from_elem(dim, 1.0);

    // Build normalized convex-combination Cypher objective templates grounded on CandidateRegimen properties
    let denom = (0..dim)
        .map(|i| format!("$x{i}"))
        .collect::<Vec<_>>()
        .join(" + ");
    let build_obj = |prop: &str| -> String {
        let terms = regimens
            .iter()
            .enumerate()
            .map(|(i, (name, _, _, _))| {
                format!(
                    "CASE WHEN r.primer_name = \"{name}\" THEN $x{i} * r.{prop} ELSE 0.0 END"
                )
            })
            .collect::<Vec<_>>()
            .join(" + ");
        format!(
            "MATCH (r:CandidateRegimen) WHERE r.target_gene = \"{target_gene}\" AND r.indication = \"{indication}\" AND r.is_ddi_safe = true RETURN sum({terms}) / ({denom}) AS obj"
        )
    };

    let templates = vec![
        build_obj("neg_tumor_sensitization"),
        build_obj("off_tumor_toxicity"),
        build_obj("clinical_risk_burden"),
    ];

    let engine = Arc::new(QueryEngine::new());
    let problem = CypherMOProblem::new(dim, lower, upper, templates, graph, engine);
    let solver = MOBMWRSolver::new(
        SolverConfig {
            population_size: 24,
            max_iterations: 25,
        },
        MOBMWRVariant::MOBMR,
    )
    .with_seed(seed);
    let result = solver.solve(&problem);

    // Identify the primer receiving highest weight on the best-sensitization Pareto point
    let best_ind = result
        .pareto_front
        .iter()
        .min_by(|a, b| {
            a.fitness[0]
                .partial_cmp(&b.fitness[0])
                .unwrap_or(std::cmp::Ordering::Equal)
        })
        .ok_or_else(|| CellGemmaError::Snapshot("empty MOBMWR Pareto front".to_string()))?;

    let mut top_idx = 0usize;
    let mut top_w = f64::NEG_INFINITY;
    for (i, &w) in best_ind.variables.iter().enumerate() {
        if w > top_w {
            top_w = w;
            top_idx = i;
        }
    }
    Ok((result.pareto_front.len(), regimens[top_idx].0.clone()))
}

/// Construct the complete federated 4-KG + `CellGemma` perturbation + HNSW + OEH reference [`GraphStore`].
///
/// Exports 4 separate `.sgsnap` slices (`pathways-kg`, `druginteractions-kg`, `clinicaltrials-kg`,
/// `breast-cancer-pathway-kg`) and merges them via [`import_tenant_with_dedup_options`] on
/// `["symbol", "compound_id"]` (`ADR-019`), then builds HNSW (`CellState.state_vector`), OEH
/// (`go_resistance_hierarchy` & `meddra_organ_toxicity`), paired `CellGemma` `:PerturbationRun`s,
/// and `:CandidateRegimen` multi-objective nodes.
pub fn build_federated_cellgemma_store() -> Result<(GraphStore, FederatedBuildSummary), CellGemmaError> {
    let slice_pathways = export_slice_bytes(&build_pathways_kg_slice()?)?;
    let slice_ddi = export_slice_bytes(&build_druginteractions_kg_slice()?)?;
    let slice_trials = export_slice_bytes(&build_clinicaltrials_kg_slice()?)?;
    let slice_breast = export_slice_bytes(&build_breast_cancer_pathway_kg_slice()?)?;

    let mut store = GraphStore::new();
    let mut merged_entities_across_kgs = 0u64;
    for slice in [&slice_pathways, &slice_ddi, &slice_trials, &slice_breast] {
        let stats = import_tenant_with_dedup_options(
            &mut store,
            Cursor::new(slice),
            &["symbol", "compound_id"],
            true,
        )
        .map_err(|e| CellGemmaError::Snapshot(e.to_string()))?;
        merged_entities_across_kgs += stats.merged_count;
    }

    // Declare HNSW vector index on :CellState(state_vector) before inserting CellState vectors
    store
        .create_vector_index_named(
            Some("cell_state_hnsw"),
            "CellState",
            "state_vector",
            CELLSTATE_VECTOR_DIM,
            DistanceMetric::Cosine,
            Quantization::None,
        )
        .map_err(|e| CellGemmaError::Vector(e.to_string()))?;

    // Populate GO resistance/bypass & MedDRA organ-toxicity posets and declare OEH indices (ADR-035)
    populate_oeh_hierarchies(&mut store)?;

    // Populate resistant tumor, healthy bystander, I&I, and cardiometabolic :CellState nodes
    let cell_states = populate_cell_states(&mut store)?;

    // Populate paired CellGemma perturbation runs (TRUST-05 `_generated` stamped) + wet-lab ground truth
    let perturbation_runs = populate_perturbation_runs(&mut store)?;

    // Populate :CandidateRegimen nodes for native `CALL algo.or.solve` (`MOBMWR` / `NSGA2`)
    let candidate_regimens = populate_candidate_regimens(&mut store)?;

    let unique_genes = store.get_nodes_by_label(&Label::new("Gene")).len();
    let unique_compounds = store.get_nodes_by_label(&Label::new("Compound")).len();

    Ok((
        store,
        FederatedBuildSummary {
            merged_entities_across_kgs,
            unique_genes,
            unique_compounds,
            cell_states,
            perturbation_runs,
            candidate_regimens,
        },
    ))
}

/// The `created_at` every deterministic export carries, in the header and in
/// each merge record, so the bytes do not depend on when the build ran.
const PINNED_TIME: &str = "2026-12-25T00:00:00Z";

/// Export `store` as a byte-for-byte deterministic `.sgsnap` archive (`mtime = 0`, canonical sorted JSON keys,
/// pinned `created_at` header, pinned merge-record times) and return `(bytes, lowercase_sha256_hex)`.
pub fn export_deterministic_sgsnap(store: &GraphStore) -> Result<(Vec<u8>, String), CellGemmaError> {
    let mut raw_gz = Vec::new();
    export_tenant(store, &mut raw_gz).map_err(|e| CellGemmaError::Snapshot(e.to_string()))?;

    let decoder = GzDecoder::new(Cursor::new(&raw_gz));
    let reader = BufReader::new(decoder);

    let mut header_line = String::new();
    let mut catalog_line = String::new();
    let mut hierarchy_lines: Vec<(String, String)> = Vec::new();
    let mut node_lines: Vec<(u64, String)> = Vec::new();
    let mut edge_lines: Vec<(u64, String)> = Vec::new();

    for (idx, line_res) in reader.lines().enumerate() {
        let line = line_res.map_err(|e| CellGemmaError::Snapshot(e.to_string()))?;
        if line.trim().is_empty() {
            continue;
        }
        let mut val: serde_json::Value =
            serde_json::from_str(&line).map_err(|e| CellGemmaError::Snapshot(e.to_string()))?;
        if idx == 0 {
            if let Some(obj) = val.as_object_mut() {
                obj.insert(
                    "created_at".to_string(),
                    serde_json::Value::String(PINNED_TIME.to_string()),
                );
                if let Some(serde_json::Value::Array(arr)) = obj.get_mut("labels") {
                    sort_json_strings(arr);
                }
                if let Some(serde_json::Value::Array(arr)) = obj.get_mut("edge_types") {
                    sort_json_strings(arr);
                }
            }
            header_line = canonical_json_line(&val)?;
            continue;
        }

        let tag = val
            .get("t")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        match tag.as_str() {
            "i" => {
                catalog_line = canonical_json_line(&val)?;
            }
            "h" => {
                let name = val
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                hierarchy_lines.push((name, canonical_json_line(&val)?));
            }
            "n" => {
                let id = val.get("id").and_then(|v| v.as_u64()).unwrap_or(0);
                if let Some(obj) = val.as_object_mut() {
                    obj.remove("created_at");
                    obj.remove("updated_at");
                    if let Some(serde_json::Value::Array(arr)) = obj.get_mut("labels") {
                        sort_json_strings(arr);
                    }
                    // The federation merges nodes, and each merge is recorded
                    // on the survivor (`_merged_from`, KG-10) with the clock
                    // times of the import and of the absorbed snapshot. Pin
                    // them like the header's `created_at`, or two builds of
                    // the same graph export different bytes.
                    if let Some(props) = obj.get_mut("props").and_then(|p| p.as_object_mut()) {
                        if let Some(records) = props.get_mut(crate::snapshot::unmerge::MERGE_PROVENANCE_KEY) {
                            pin_merge_record_times(records);
                        }
                    }
                }
                node_lines.push((id, canonical_json_line(&val)?));
            }
            "e" => {
                let id = val.get("id").and_then(|v| v.as_u64()).unwrap_or(0);
                edge_lines.push((id, canonical_json_line(&val)?));
            }
            _ => {}
        }
    }

    hierarchy_lines.sort_by(|a, b| a.0.cmp(&b.0));
    node_lines.sort_by_key(|a| a.0);
    edge_lines.sort_by_key(|a| a.0);

    let mut out = Vec::new();
    {
        let mut gz = GzBuilder::new()
            .mtime(0)
            .operating_system(3)
            .write(&mut out, Compression::new(3));
        gz.write_all(header_line.as_bytes())
            .and_then(|_| gz.write_all(b"\n"))
            .map_err(|e| CellGemmaError::Snapshot(e.to_string()))?;
        if !catalog_line.is_empty() {
            gz.write_all(catalog_line.as_bytes())
                .and_then(|_| gz.write_all(b"\n"))
                .map_err(|e| CellGemmaError::Snapshot(e.to_string()))?;
        }
        for (_, l) in &hierarchy_lines {
            gz.write_all(l.as_bytes())
                .and_then(|_| gz.write_all(b"\n"))
                .map_err(|e| CellGemmaError::Snapshot(e.to_string()))?;
        }
        for (_, l) in &node_lines {
            gz.write_all(l.as_bytes())
                .and_then(|_| gz.write_all(b"\n"))
                .map_err(|e| CellGemmaError::Snapshot(e.to_string()))?;
        }
        for (_, l) in &edge_lines {
            gz.write_all(l.as_bytes())
                .and_then(|_| gz.write_all(b"\n"))
                .map_err(|e| CellGemmaError::Snapshot(e.to_string()))?;
        }
        gz.finish()
            .map_err(|e| CellGemmaError::Snapshot(e.to_string()))?;
    }

    let mut hasher = Sha256::new();
    hasher.update(&out);
    let sha = format!("{:x}", hasher.finalize());
    Ok((out, sha))
}

// ---------------------------------------------------------------------------
// Internal helpers & federated 4-KG slice builders
// ---------------------------------------------------------------------------

fn round4(v: f64) -> f64 {
    (v * 10_000.0).round() / 10_000.0
}

fn sort_json_strings(arr: &mut [serde_json::Value]) {
    arr.sort_by(|a, b| a.as_str().unwrap_or("").cmp(b.as_str().unwrap_or("")));
}

fn canonicalize_value(v: &serde_json::Value) -> serde_json::Value {
    match v {
        serde_json::Value::Object(map) => {
            let mut sorted: BTreeMap<String, serde_json::Value> = BTreeMap::new();
            for (k, child) in map {
                sorted.insert(k.clone(), canonicalize_value(child));
            }
            let mut out = serde_json::Map::new();
            for (k, child) in sorted {
                out.insert(k, child);
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(canonicalize_value).collect())
        }
        other => other.clone(),
    }
}

/// Clock fields of a merge record (`snapshot::unmerge::MergeRecord`).
const MERGE_RECORD_TIMES: [&str; 2] = ["imported_at", "snapshot_created_at"];

/// Set the clock fields of every merge record under `v` to the pinned date.
///
/// A record is stored as a JSON string inside the node's list property; the
/// list's own encoding is walked rather than assumed, so a string, an array
/// or a tagged wrapper around either is handled the same way.
fn pin_merge_record_times(v: &mut serde_json::Value) {
    match v {
        serde_json::Value::String(s) => {
            if let Ok(serde_json::Value::Object(mut rec)) = serde_json::from_str::<serde_json::Value>(s) {
                if MERGE_RECORD_TIMES.iter().any(|k| rec.contains_key(*k)) {
                    for k in MERGE_RECORD_TIMES {
                        if rec.contains_key(k) {
                            rec.insert(k.to_string(), serde_json::Value::String(PINNED_TIME.to_string()));
                        }
                    }
                    if let Ok(out) = serde_json::to_string(&serde_json::Value::Object(rec)) {
                        *s = out;
                    }
                }
            }
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(pin_merge_record_times),
        serde_json::Value::Object(map) => {
            for k in MERGE_RECORD_TIMES {
                if map.contains_key(k) {
                    map.insert(k.to_string(), serde_json::Value::String(PINNED_TIME.to_string()));
                }
            }
            map.values_mut().for_each(pin_merge_record_times);
        }
        _ => {}
    }
}

fn canonical_json_line(v: &serde_json::Value) -> Result<String, CellGemmaError> {
    let c = canonicalize_value(v);
    serde_json::to_string(&c).map_err(|e| CellGemmaError::Snapshot(e.to_string()))
}

fn export_slice_bytes(store: &GraphStore) -> Result<Vec<u8>, CellGemmaError> {
    let mut buf = Vec::new();
    export_tenant(store, &mut buf).map_err(|e| CellGemmaError::Snapshot(e.to_string()))?;
    Ok(buf)
}

fn find_node_by_prop(store: &GraphStore, label: &str, key: &str, want: &str) -> Option<NodeId> {
    for node in store.get_nodes_by_label(&Label::new(label)) {
        if let Some(val) = store.node_property(node.id, key) {
            if val.as_string() == Some(want) {
                return Some(node.id);
            }
        }
    }
    None
}

fn assign_pareto_ranks(candidates: &mut [ParetoSensitizationCandidate]) {
    let n = candidates.len();
    let mut assigned = vec![0usize; n];
    let mut current_rank = 1usize;
    let mut remaining = n;

    while remaining > 0 {
        let mut front = Vec::new();
        for i in 0..n {
            if assigned[i] != 0 {
                continue;
            }
            let mut dominated = false;
            for j in 0..n {
                if i == j || assigned[j] != 0 && assigned[j] < current_rank {
                    if assigned[j] != 0 {
                        continue;
                    }
                }
                if assigned[j] != 0 {
                    continue;
                }
                if dominates(&candidates[j], &candidates[i]) {
                    dominated = true;
                    break;
                }
            }
            if !dominated {
                front.push(i);
            }
        }
        if front.is_empty() {
            for r in &mut assigned {
                if *r == 0 {
                    *r = current_rank;
                }
            }
            break;
        }
        for idx in front {
            assigned[idx] = current_rank;
            remaining -= 1;
        }
        current_rank += 1;
    }

    for (cand, rank) in candidates.iter_mut().zip(assigned) {
        cand.pareto_rank = rank;
    }
}

/// True iff `a` Pareto-dominates `b` across `(maximize f1, minimize f2, minimize f3)`.
fn dominates(a: &ParetoSensitizationCandidate, b: &ParetoSensitizationCandidate) -> bool {
    let better_or_eq_all = a.f1_net_tumor_sensitization >= b.f1_net_tumor_sensitization - 1e-9
        && a.f2_max_healthy_off_tumor_lfc <= b.f2_max_healthy_off_tumor_lfc + 1e-9
        && a.f3_clinical_risk_burden <= b.f3_clinical_risk_burden + 1e-9;
    let strictly_better_one = a.f1_net_tumor_sensitization > b.f1_net_tumor_sensitization + 1e-6
        || a.f2_max_healthy_off_tumor_lfc < b.f2_max_healthy_off_tumor_lfc - 1e-6
        || a.f3_clinical_risk_burden < b.f3_clinical_risk_burden - 1e-6;
    better_or_eq_all && strictly_better_one
}

/// Slice 1: `pathways-kg` (Reactome + Gene Ontology + STRING PPI, CC-BY 4.0).
fn build_pathways_kg_slice() -> Result<GraphStore, CellGemmaError> {
    let mut s = GraphStore::new();
    let mut genes = HashMap::new();
    for &(symbol, hgnc_id, desc) in CELLGEMMA_HGNC_VOCABULARY {
        let nid = s.create_node("Gene");
        s.set_node_property("default", nid, "symbol", symbol)?;
        s.set_node_property("default", nid, "hgnc_id", hgnc_id)?;
        s.set_node_property("default", nid, "description", desc)?;
        s.set_node_property("default", nid, "in_cellgemma_vocab", true)?;
        s.set_node_property("default", nid, "source_kg", "pathways-kg")?;
        genes.insert(symbol, nid);
    }

    let pathways = [
        ("R-HSA-3858494", "EPH-Ephrin & GPNMB Surface Trafficking", "Signaling", false),
        ("R-HSA-1227986", "ERBB2 Receptor Signaling & Endocytosis", "Signaling", false),
        ("R-HSA-1454944", "ABC-Family Multidrug Efflux Transport", "DrugResistance", true),
        ("R-HSA-6806834", "MET Receptor Tyrosine Kinase Bypass", "DrugResistance", true),
        ("R-HSA-109581", "BCL2L1 / MCL1 Intrinsic Anti-Apoptotic Survival", "DrugResistance", true),
        ("R-HSA-6785807", "TYK2 / JAK1 / IL-23 Th17 Cytokine Cascade", "Immunology", false),
        ("R-HSA-2187338", "TGFB1 / COL1A1 Hepatic Stellate Fibrogenesis", "Cardiometabolic", false),
    ];
    let mut pw_ids = HashMap::new();
    for (pid, name, domain, is_escape) in pathways {
        let p = s.create_node("Pathway");
        s.set_node_property("default", p, "pathway_id", pid)?;
        s.set_node_property("default", p, "name", name)?;
        s.set_node_property("default", p, "domain", domain)?;
        s.set_node_property("default", p, "is_escape_pathway", is_escape)?;
        pw_ids.insert(pid, p);
    }

    let memberships = [
        ("EPHB4", "R-HSA-3858494"),
        ("KDR", "R-HSA-3858494"),
        ("GPNMB", "R-HSA-3858494"),
        ("MAP2K1", "R-HSA-3858494"),
        ("ERBB2", "R-HSA-1227986"),
        ("NECTIN4", "R-HSA-1227986"),
        ("EZH2", "R-HSA-1227986"),
        ("ABCB1", "R-HSA-1454944"),
        ("ABCG2", "R-HSA-1454944"),
        ("MET", "R-HSA-6806834"),
        ("AXL", "R-HSA-6806834"),
        ("BCL2L1", "R-HSA-109581"),
        ("MCL1", "R-HSA-109581"),
        ("TYK2", "R-HSA-6785807"),
        ("JAK1", "R-HSA-6785807"),
        ("TNFSF15", "R-HSA-6785807"),
        ("IL17A", "R-HSA-6785807"),
        ("FOXP3", "R-HSA-6785807"),
        ("GLP1R", "R-HSA-2187338"),
        ("TGFB1", "R-HSA-2187338"),
        ("COL1A1", "R-HSA-2187338"),
        ("TRIM63", "R-HSA-2187338"),
    ];
    for (sym, pid) in memberships {
        if let (Some(&g), Some(&p)) = (genes.get(sym), pw_ids.get(pid)) {
            s.create_edge(g, p, "IN_PATHWAY")?;
        }
    }

    // STRING functional crosstalk edges (curated wet-lab PPIs: `_generated` is NULL)
    let ppis = [
        ("EPHB4", "GPNMB", 0.89),
        ("MAP2K1", "GPNMB", 0.78),
        ("EZH2", "NECTIN4", 0.84),
        ("ERBB2", "MET", 0.92),
        ("TYK2", "IL17A", 0.94),
        ("JAK1", "IL4R", 0.96),
        ("TGFB1", "COL1A1", 0.97),
    ];
    for (a, b, score) in ppis {
        if let (Some(&ga), Some(&gb)) = (genes.get(a), genes.get(b)) {
            let e = s.create_edge(ga, gb, "REGULATES_PATHWAY_PEER")?;
            s.set_edge_property(e, "string_score", score)?;
        }
    }
    Ok(s)
}

/// Slice 2: `druginteractions-kg` (ChEMBL + OpenFDA DDI & enzyme metabolism, CC-BY-SA / CC0).
/// Carries overlapping `:Gene` nodes (`symbol`) and `:Compound` nodes (`compound_id`) to test ADR-019 dedup.
fn build_druginteractions_kg_slice() -> Result<GraphStore, CellGemmaError> {
    let mut s = GraphStore::new();
    let shared_genes = [
        "EPHB4", "KDR", "MAP2K1", "HDAC1", "MET", "ERBB2", "EZH2", "CYP3A4", "TYK2", "JAK1",
        "TNFSF15", "GLP1R", "TGFB1", "GPNMB", "NECTIN4",
    ];
    let mut gmap = HashMap::new();
    for sym in shared_genes {
        let g = s.create_node("Gene");
        s.set_node_property("default", g, "symbol", sym)?;
        s.set_node_property("default", g, "druggable_tier", "Tclin")?;
        gmap.insert(sym, g);
    }

    // (compound_id, name, modality, mechanism, target_symbol)
    let compounds = [
        ("CHEMBL1231351", "NVP-BHG712", "SmallMolecule", "Selective EPHB4/VEGFR2 kinase primer", "EPHB4"),
        ("CHEMBL2103875", "Trametinib", "SmallMolecule", "Allosteric MEK1/2 inhibitor", "MAP2K1"),
        ("CHEMBL941", "Vorinostat", "SmallMolecule", "Pan-HDAC epigenetic inhibitor", "HDAC1"),
        ("CHEMBL157635", "Ketoconazole", "SmallMolecule", "Potent CYP3A4 inhibitor (DDI control)", "CYP3A4"),
        ("CHEMBL2105717", "Cabozantinib", "SmallMolecule", "MET/VEGFR2/AXL kinase inhibitor", "MET"),
        ("CHEMBL4297528", "Tucatinib", "SmallMolecule", "Selective HER2 tyrosine kinase inhibitor", "ERBB2"),
        ("CHEMBL180022", "Neratinib", "SmallMolecule", "Irreversible pan-HER kinase inhibitor", "ERBB2"),
        ("CHEMBL3425773", "Tazemetostat", "SmallMolecule", "Selective EZH2 methyltransferase primer", "EZH2"),
        ("CHEMBL163", "Ritonavir-Boosted-Primer", "SmallMolecule", "CYP3A4-inhibiting protease regimen", "CYP3A4"),
        ("CHEMBL4297538", "Deucravacitinib", "SmallMolecule", "Allosteric JH2 pseudokinase TYK2 inhibitor", "TYK2"),
        ("CHEMBL3764809", "Upadacitinib", "SmallMolecule", "Selective JAK1 kinase inhibitor", "JAK1"),
        ("BIO-TL1A-001", "Tulisokibart", "Biologic", "Anti-TL1A neutralizing mAb", "TNFSF15"),
        ("BIO-CART-GPNMB", "Glembatumumab-CAR-T", "CART_Backbone", "GPNMB-directed solid-tumor CAR-T + Fludarabine/Cyclophosphamide", "GPNMB"),
        ("BIO-ADC-TDXD", "Trastuzumab-Deruxtecan", "ADC_Backbone", "HER2-directed DXd topoisomerase-I ADC", "ERBB2"),
        ("BIO-ADC-EV", "Enfortumab-Vedotin", "ADC_Backbone", "NECTIN4-directed MMAE microtubule ADC", "NECTIN4"),
    ];
    let mut cmap = HashMap::new();
    for (cid, name, modality, mech, target) in compounds {
        let c = s.create_node("Compound");
        s.set_node_property("default", c, "compound_id", cid)?;
        s.set_node_property("default", c, "name", name)?;
        s.set_node_property("default", c, "modality", modality)?;
        s.set_node_property("default", c, "mechanism", mech)?;
        cmap.insert(cid, c);
        if let Some(&g) = gmap.get(target) {
            let e = s.create_edge(c, g, "TARGETS")?;
            s.set_edge_property(e, "evidence_source", "ChEMBL_v34")?;
        }
    }

    // DDI edges (`CONTRAINDICATED` / `SEVERE` vs `MINOR`)
    let ddis = [
        (
            "CHEMBL157635",
            "BIO-CART-GPNMB",
            "CONTRAINDICATED",
            "Strong CYP3A4 blockade spikes cyclophosphamide neuro/cardiotoxic metabolites during CAR-T lymphodepletion",
        ),
        (
            "CHEMBL163",
            "BIO-ADC-EV",
            "SEVERE",
            "Strong CYP3A4 inhibition doubles unconjugated MMAE payload systemic exposure causing severe neutropenia",
        ),
        (
            "CHEMBL4297528",
            "BIO-ADC-TDXD",
            "MINOR",
            "Clinically validated HER2CLIMB-04 combination with manageable PK profile",
        ),
    ];
    for (src, dst, severity, rationale) in ddis {
        if let (Some(&ca), Some(&cb)) = (cmap.get(src), cmap.get(dst)) {
            let e = s.create_edge(ca, cb, "INTERACTS_WITH")?;
            s.set_edge_property(e, "severity", severity)?;
            s.set_edge_property(e, "mechanism", rationale)?;
        }
    }
    Ok(s)
}

/// Slice 3: `clinicaltrials-kg` (AACT / ClinicalTrials.gov public domain).
/// Merges onto `:Compound {compound_id}` and `:Gene {symbol}` via ADR-019 dedup.
fn build_clinicaltrials_kg_slice() -> Result<GraphStore, CellGemmaError> {
    let mut s = GraphStore::new();
    let phases: &[(&str, i64, &str, &str)] = &[
        ("CHEMBL1231351", 2, "NCT02581890", "Translational EPHB4/GPNMB solid-tumor priming"),
        ("CHEMBL2103875", 4, "NCT01636622", "FDA-approved MEK1/2 oncology differentiation therapy"),
        ("CHEMBL941", 4, "NCT00128102", "FDA-approved CTCL HDAC inhibitor"),
        ("CHEMBL157635", 4, "NCT00001234", "Antifungal CYP3A4 probe inhibitor"),
        ("CHEMBL2105717", 4, "NCT01817751", "FDA-approved thyroid carcinoma TKI"),
        ("CHEMBL4297528", 4, "NCT02614794", "FDA-approved HER2+ metastatic breast cancer TKI"),
        ("CHEMBL180022", 4, "NCT00878709", "FDA-approved pan-HER adjuvant breast cancer TKI"),
        ("CHEMBL3425773", 4, "NCT02601950", "FDA-approved EZH2 inhibitor"),
        ("CHEMBL163", 4, "NCT00004321", "CYP3A4 pharmacokinetic booster"),
        ("CHEMBL4297538", 4, "NCT03624127", "FDA-approved oral allosteric TYK2 inhibitor"),
        ("CHEMBL3764809", 4, "NCT02782663", "FDA-approved selective JAK1 inhibitor"),
        ("BIO-TL1A-001", 3, "NCT06052059", "Phase-3 ulcerative colitis & Crohn's TL1A trial"),
        ("BIO-CART-GPNMB", 2, "NCT04100022", "GPNMB solid-tumor cellular therapy program"),
        ("BIO-ADC-TDXD", 4, "NCT03734029", "DESTINY-Breast04 HER2-low ADC standard of care"),
        ("BIO-ADC-EV", 4, "NCT04223856", "EV-302 urothelial carcinoma ADC standard of care"),
    ];
    for &(cid, phase, nct_id, title) in phases {
        let c = s.create_node("Compound");
        s.set_node_property("default", c, "compound_id", cid)?;
        s.set_node_property("default", c, "clinical_phase", phase)?;

        let t = s.create_node("ClinicalTrial");
        s.set_node_property("default", t, "nct_id", nct_id)?;
        s.set_node_property("default", t, "phase", phase)?;
        s.set_node_property("default", t, "title", title)?;
        s.create_edge(c, t, "EVALUATED_IN_TRIAL")?;
    }
    Ok(s)
}

/// Slice 4: `breast-cancer-pathway-kg` (CIViC / OpenTargets HER2-low & bypass resistance, CC0 / CC-BY).
fn build_breast_cancer_pathway_kg_slice() -> Result<GraphStore, CellGemmaError> {
    let mut s = GraphStore::new();
    let resistance_drivers = [
        ("ERBB2", "HER2-low heterogeneous surface density limits ADC bystander threshold"),
        ("ABCB1", "MDR1 efflux exports hydrophobic ADC payloads (MMAE, DM1)"),
        ("MET", "Hepatocyte growth factor RTK amplification drives HER2/EGFR bypass"),
        ("BCL2L1", "BCL-XL upregulation blunts mitochondrial apoptosis post payload cleavage"),
        ("ESR1", "Y537S/D538G ligand-independent ER transcriptional plasticity"),
        ("GPNMB", "GPNMB-low transcriptional silencing causes CAR-T antigen-density escape"),
        ("NECTIN4", "Epigenetic EZH2-mediated NECTIN4 downregulation in urothelial subclones"),
    ];
    for (sym, note) in resistance_drivers {
        let g = s.create_node("Gene");
        s.set_node_property("default", g, "symbol", sym)?;
        s.set_node_property("default", g, "oncology_resistance_role", note)?;
    }

    // Wet-lab ground-truth validation edge (`_generated` is NULL!)
    let nvp = s.create_node("Compound");
    s.set_node_property("default", nvp, "compound_id", "CHEMBL1231351")?;
    let gpnmb = find_node_by_prop(&s, "Gene", "symbol", "GPNMB").ok_or_else(|| {
        CellGemmaError::InvalidSpec("GPNMB missing in breast-cancer-pathway-kg slice".to_string())
    })?;
    let wet = s.create_edge(nvp, gpnmb, "WETLAB_VALIDATED_SENSITIZES")?;
    s.set_edge_property(wet, "assay", "Flow cytometry surface GPNMB + CAR-T cytotoxicity")?;
    s.set_edge_property(wet, "cell_lines", "B-CPAP, IHH-4, TPC-1")?;
    s.set_edge_property(wet, "source", "CellGemma Apache-2.0 wet-lab benchmark")?;
    Ok(s)
}

/// Declare OEH (`ADR-035`) posets for GO resistance subtrees and MedDRA organ-toxicity roll-ups.
fn populate_oeh_hierarchies(store: &mut GraphStore) -> Result<(), CellGemmaError> {
    // 1. Gene Ontology resistance poset (`:GOTerm`, `[:IS_A_GO]`, measure `escape_weight`)
    let go_root = store.create_node("GOTerm");
    store.set_node_property("default", go_root, "code", "GO:RESISTANCE_ROOT")?;
    store.set_node_property("default", go_root, "name", "Therapeutic Resistance & Antigen Escape")?;
    store.set_node_property("default", go_root, "escape_weight", 0.0_f64)?;

    let go_branches = [
        ("GO:0042908", "Xenobiotic Efflux Transport", &[("GO:ABCB1_EFFLUX", "P-gp Payload Efflux", 4.5_f64), ("GO:ABCG2_EFFLUX", "BCRP Payload Efflux", 3.2_f64)][..]),
        ("GO:0007169", "Transmembrane RTK Bypass Signaling", &[("GO:MET_BYPASS", "c-MET Kinase Amplification", 3.8_f64), ("GO:AXL_EMT", "AXL Plasticity Escape", 3.1_f64)][..]),
        ("GO:0043066", "Negative Regulation of Apoptotic Process", &[("GO:BCL2L1_SURVIVAL", "BCL-XL Survival Gate", 2.9_f64)][..]),
    ];
    for (bcode, bname, leaves) in go_branches {
        let mid = store.create_node("GOTerm");
        store.set_node_property("default", mid, "code", bcode)?;
        store.set_node_property("default", mid, "name", bname)?;
        store.set_node_property("default", mid, "escape_weight", 1.0_f64)?;
        store.create_edge(mid, go_root, "IS_A_GO")?;
        for &(lcode, lname, w) in leaves {
            let leaf = store.create_node("GOTerm");
            store.set_node_property("default", leaf, "code", lcode)?;
            store.set_node_property("default", leaf, "name", lname)?;
            store.set_node_property("default", leaf, "escape_weight", w)?;
            store.create_edge(leaf, mid, "IS_A_GO")?;
        }
    }

    // 2. MedDRA organ-toxicity poset (`:MedDRATerm`, `[:IS_A_MEDDRA]`, measure `toxicity_burden`)
    let med_root = store.create_node("MedDRATerm");
    store.set_node_property("default", med_root, "code", "SOC_ORGAN_TOX")?;
    store.set_node_property("default", med_root, "name", "All Dose-Limiting Organ Toxicities")?;
    store.set_node_property("default", med_root, "toxicity_burden", 0.0_f64)?;

    let med_socs = [
        ("SOC_CARDIAC", "Cardiac Disorders", &[("PT_LVEF_DECLINE", "Ejection fraction decreased", 3.4_f64), ("PT_MYOCARDITIS", "On-target off-tumor cardiomyocyte injury", 4.6_f64)][..]),
        ("SOC_HEPATOBILIARY", "Hepatobiliary Disorders", &[("PT_TRANSAMINITIS", "ALT/AST elevation grade >=3", 2.5_f64)][..]),
        ("SOC_HEMATOLOGIC", "Blood and Lymphatic System Disorders", &[("PT_NEUTROPENIA", "Myeloid progenitor depletion", 3.9_f64), ("PT_THROMBOCYTOPENIA", "Megakaryocyte off-tumor toxicity", 3.1_f64)][..]),
    ];
    for (scode, sname, pts) in med_socs {
        let soc = store.create_node("MedDRATerm");
        store.set_node_property("default", soc, "code", scode)?;
        store.set_node_property("default", soc, "name", sname)?;
        store.set_node_property("default", soc, "toxicity_burden", 0.5_f64)?;
        store.create_edge(soc, med_root, "IS_A_MEDDRA")?;
        for &(pcode, pname, burden) in pts {
            let pt = store.create_node("MedDRATerm");
            store.set_node_property("default", pt, "code", pcode)?;
            store.set_node_property("default", pt, "name", pname)?;
            store.set_node_property("default", pt, "toxicity_burden", burden)?;
            store.create_edge(pt, soc, "IS_A_MEDDRA")?;
        }
    }

    let mgr = Arc::clone(&store.hierarchy_index);
    mgr.create(
        store,
        HierarchySpec::new("go_resistance_hierarchy", vec![EdgeType::new("IS_A_GO")]).with_measure(
            None,
            "escape_weight",
            vec![RollupOp::Sum, RollupOp::Max, RollupOp::Count],
        ),
    )
    .map_err(|e| CellGemmaError::Hierarchy(e.to_string()))?;

    mgr.create(
        store,
        HierarchySpec::new("meddra_organ_toxicity", vec![EdgeType::new("IS_A_MEDDRA")])
            .with_measure(
                None,
                "toxicity_burden",
                vec![RollupOp::Sum, RollupOp::Max, RollupOp::Count],
            ),
    )
    .map_err(|e| CellGemmaError::Hierarchy(e.to_string()))?;

    Ok(())
}

/// Populate single-cell `:CellState` nodes with CellxGene lineage metadata, rank-ordered HGNC
/// cell sentences, and 16-D HNSW `state_vector` embeddings.
fn populate_cell_states(store: &mut GraphStore) -> Result<usize, CellGemmaError> {
    struct CellStateRow {
        state_id: &'static str,
        name: &'static str,
        lineage: &'static str,
        tissue_uberon: &'static str,
        disease_mondo: &'static str,
        indication: &'static str,
        is_healthy: bool,
        cell_sentence: &'static str,
        vec16: [f32; CELLSTATE_VECTOR_DIM],
    }

    let states = [
        // Thyroid carcinoma GPNMB-low resistant tumor states (wet-lab CellGemma benchmark lines)
        CellStateRow {
            state_id: "CS_THYROID_BCPAP",
            name: "B-CPAP",
            lineage: "Thyroid follicular carcinoma epithelial",
            tissue_uberon: "UBERON:0002046",
            disease_mondo: "MONDO:0015075",
            indication: "Thyroid_Carcinoma",
            is_healthy: false,
            cell_sentence: "EPHB4 MAP2K1 KDR MET BCL2L1 MCL1 CD274 GPNMB",
            vec16: [0.85, 0.72, 0.14, 0.08, 0.63, 0.41, 0.05, 0.09, 0.12, 0.10, 0.04, 0.02, 0.30, 0.25, 0.11, 0.07],
        },
        CellStateRow {
            state_id: "CS_THYROID_IHH4",
            name: "IHH-4",
            lineage: "Anaplastic/papillary thyroid carcinoma",
            tissue_uberon: "UBERON:0002046",
            disease_mondo: "MONDO:0015075",
            indication: "Thyroid_Carcinoma",
            is_healthy: false,
            cell_sentence: "EPHB4 MAP2K1 AXL MET BCL2L1 KDR HDAC1 GPNMB",
            vec16: [0.82, 0.75, 0.16, 0.10, 0.66, 0.39, 0.06, 0.08, 0.14, 0.11, 0.05, 0.03, 0.28, 0.27, 0.12, 0.08],
        },
        CellStateRow {
            state_id: "CS_THYROID_TPC1",
            name: "TPC-1",
            lineage: "Papillary thyroid carcinoma",
            tissue_uberon: "UBERON:0002046",
            disease_mondo: "MONDO:0015075",
            indication: "Thyroid_Carcinoma",
            is_healthy: false,
            cell_sentence: "EPHB4 KDR MAP2K1 MET MCL1 BCL2L1 EZH2 GPNMB",
            vec16: [0.84, 0.70, 0.15, 0.09, 0.61, 0.43, 0.05, 0.07, 0.11, 0.12, 0.04, 0.02, 0.31, 0.24, 0.10, 0.06],
        },
        // Solid-tumor ADC antigen-low subclones
        CellStateRow {
            state_id: "CS_BREAST_HER2LOW",
            name: "HCC1954-HER2low",
            lineage: "Mammary luminal/HER2-low carcinoma subclone",
            tissue_uberon: "UBERON:0000310",
            disease_mondo: "MONDO:0007254",
            indication: "Breast_HER2Low",
            is_healthy: false,
            cell_sentence: "ESR1 MET BCL2L1 MCL1 AXL HDAC1 ERBB2 ABCB1",
            vec16: [0.40, 0.88, 0.55, 0.12, 0.71, 0.35, 0.08, 0.04, 0.19, 0.15, 0.06, 0.05, 0.44, 0.20, 0.09, 0.10],
        },
        CellStateRow {
            state_id: "CS_URO_NECTIN4LOW",
            name: "RT112-NECTIN4low",
            lineage: "Urothelial transitional cell carcinoma subclone",
            tissue_uberon: "UBERON:0001255",
            disease_mondo: "MONDO:0001187",
            indication: "Urothelial_NECTIN4Low",
            is_healthy: false,
            cell_sentence: "EZH2 HDAC1 TACSTD2 AXL BCL2L1 MCL1 NECTIN4 ABCB1",
            vec16: [0.35, 0.52, 0.86, 0.18, 0.64, 0.48, 0.07, 0.06, 0.21, 0.17, 0.05, 0.04, 0.39, 0.31, 0.14, 0.09],
        },
        // Healthy human bystander states (CellxGene normal organ reference atlas)
        CellStateRow {
            state_id: "CS_HEALTHY_CARDIOMYOCYTE",
            name: "Healthy-Cardiomyocyte",
            lineage: "Ventricular cardiomyocyte (CellxGene normal heart)",
            tissue_uberon: "UBERON:0000948",
            disease_mondo: "PATO:0000461",
            indication: "Healthy_Reference",
            is_healthy: true,
            cell_sentence: "MYH7 KDR BCL2L1 MCL1 FOXP3 GLP1R ERBB2 GPNMB",
            vec16: [0.06, 0.09, 0.05, 0.92, 0.08, 0.11, 0.14, 0.10, 0.84, 0.12, 0.09, 0.07, 0.05, 0.08, 0.78, 0.81],
        },
        CellStateRow {
            state_id: "CS_HEALTHY_EPITHELIAL",
            name: "Healthy-Bronchial-Epithelial",
            lineage: "Normal mucosal/bronchial epithelial cell (CellxGene)",
            tissue_uberon: "UBERON:0002031",
            disease_mondo: "PATO:0000461",
            indication: "Healthy_Reference",
            is_healthy: true,
            cell_sentence: "TACSTD2 NECTIN4 ERBB2 ABCG2 BCL2L1 MCL1 EPHB4 GPNMB",
            vec16: [0.09, 0.12, 0.14, 0.86, 0.10, 0.09, 0.16, 0.12, 0.79, 0.18, 0.11, 0.08, 0.07, 0.10, 0.72, 0.75],
        },
        CellStateRow {
            state_id: "CS_HEALTHY_HEPATOCYTE",
            name: "Healthy-Hepatocyte",
            lineage: "Zone-2 parenchymal hepatocyte (CellxGene normal liver)",
            tissue_uberon: "UBERON:0002107",
            disease_mondo: "PATO:0000461",
            indication: "Healthy_Reference",
            is_healthy: true,
            cell_sentence: "CYP3A4 ABCB1 ABCG2 MET GLP1R BCL2L1 MCL1 GPNMB",
            vec16: [0.07, 0.08, 0.06, 0.89, 0.11, 0.07, 0.12, 0.15, 0.81, 0.14, 0.10, 0.09, 0.06, 0.09, 0.74, 0.79],
        },
        CellStateRow {
            state_id: "CS_HEALTHY_MYELOID",
            name: "Healthy-Myeloid-Progenitor",
            lineage: "CD34+ bone-marrow myeloid progenitor (CellxGene)",
            tissue_uberon: "UBERON:0002371",
            disease_mondo: "PATO:0000461",
            indication: "Healthy_Reference",
            is_healthy: true,
            cell_sentence: "JAK1 TYK2 MCL1 BCL2L1 HDAC1 EZH2 TNFRSF17 GPNMB",
            vec16: [0.08, 0.10, 0.09, 0.85, 0.09, 0.13, 0.22, 0.19, 0.77, 0.20, 0.14, 0.11, 0.08, 0.11, 0.70, 0.74],
        },
        // Cross-therapeutic I&I T-cell states (for HNSW phenotypic state-reversal queries)
        CellStateRow {
            state_id: "CS_II_TREG_HOMEOSTATIC",
            name: "Homeostatic-Treg-Healthy",
            lineage: "Mucosal FOXP3+ regulatory T-cell centroid",
            tissue_uberon: "UBERON:0001155",
            disease_mondo: "PATO:0000461",
            indication: "II_Tcell_Reversal",
            is_healthy: true,
            cell_sentence: "FOXP3 BCL2L1 MCL1 IL4R JAK1 TYK2 CD274 IL17A",
            vec16: [0.02, 0.03, 0.02, 0.30, 0.04, 0.05, 0.96, 0.94, 0.22, 0.91, 0.88, 0.10, 0.04, 0.05, 0.25, 0.28],
        },
        CellStateRow {
            state_id: "CS_II_TH17_PATHOGENIC",
            name: "Pathogenic-Th17-IBD-Baseline",
            lineage: "Inflamed lamina propria IL17A+/TL1A+ Th17 state",
            tissue_uberon: "UBERON:0001155",
            disease_mondo: "MONDO:0005011",
            indication: "II_Tcell_Reversal",
            is_healthy: false,
            cell_sentence: "IL17A TNFSF15 TYK2 JAK1 TGFB1 COL1A1 CD274 FOXP3",
            vec16: [0.45, 0.38, 0.42, 0.10, 0.55, 0.60, 0.18, 0.15, 0.12, 0.14, 0.19, 0.89, 0.62, 0.58, 0.10, 0.09],
        },
        CellStateRow {
            state_id: "CS_II_DEUCRAVACITINIB_POST",
            name: "Th17-Post-Deucravacitinib-TYK2i",
            lineage: "CellGemma post-TYK2 allosteric inhibition T-cell state",
            tissue_uberon: "UBERON:0001155",
            disease_mondo: "MONDO:0005011",
            indication: "II_Tcell_Reversal",
            is_healthy: false,
            cell_sentence: "FOXP3 BCL2L1 CD274 JAK1 IL4R TYK2 TNFSF15 IL17A",
            vec16: [0.04, 0.05, 0.03, 0.29, 0.06, 0.07, 0.95, 0.92, 0.23, 0.89, 0.86, 0.14, 0.06, 0.07, 0.24, 0.27],
        },
        CellStateRow {
            state_id: "CS_II_TULISOKIBART_POST",
            name: "Th17-Post-Tulisokibart-TL1Ai",
            lineage: "CellGemma post-TL1A neutralization T-cell state",
            tissue_uberon: "UBERON:0001155",
            disease_mondo: "MONDO:0005011",
            indication: "II_Tcell_Reversal",
            is_healthy: false,
            cell_sentence: "FOXP3 BCL2L1 MCL1 JAK1 TYK2 IL4R IL17A TNFSF15",
            vec16: [0.06, 0.07, 0.05, 0.27, 0.09, 0.08, 0.91, 0.89, 0.21, 0.86, 0.83, 0.18, 0.09, 0.08, 0.23, 0.25],
        },
        CellStateRow {
            state_id: "CS_II_UPADACITINIB_POST",
            name: "Th17-Post-Upadacitinib-JAK1i",
            lineage: "CellGemma post-JAK1 inhibition T-cell state",
            tissue_uberon: "UBERON:0001155",
            disease_mondo: "MONDO:0005011",
            indication: "II_Tcell_Reversal",
            is_healthy: false,
            cell_sentence: "FOXP3 MCL1 BCL2L1 TYK2 CD274 IL17A TNFSF15 JAK1",
            vec16: [0.09, 0.08, 0.07, 0.25, 0.11, 0.10, 0.87, 0.84, 0.19, 0.81, 0.78, 0.24, 0.12, 0.11, 0.21, 0.22],
        },
        // Cardiometabolic MASH hepatocyte & skeletal-myocyte preservation states
        CellStateRow {
            state_id: "CS_CM_MASH_HEPATOCYTE",
            name: "MASH-Fibrotic-Hepatocyte",
            lineage: "Steatohepatitic pericentral hepatocyte (CellxGene MASH)",
            tissue_uberon: "UBERON:0002107",
            disease_mondo: "MONDO:0013282",
            indication: "Cardiometabolic_MASH",
            is_healthy: false,
            cell_sentence: "TGFB1 COL1A1 CYP3A4 MET BCL2L1 ABCB1 GLP1R FOXP3",
            vec16: [0.22, 0.19, 0.25, 0.48, 0.37, 0.33, 0.14, 0.12, 0.45, 0.18, 0.15, 0.39, 0.78, 0.81, 0.42, 0.40],
        },
        CellStateRow {
            state_id: "CS_CM_SKELETAL_MYOCYTE",
            name: "Healthy-Skeletal-Myocyte",
            lineage: "Type-IIa fast-twitch skeletal myofiber (CellxGene muscle)",
            tissue_uberon: "UBERON:0001134",
            disease_mondo: "PATO:0000461",
            indication: "Healthy_Reference",
            is_healthy: true,
            cell_sentence: "MYH7 BCL2L1 MCL1 GLP1R KDR EPHB4 TRIM63 FBXO32",
            vec16: [0.05, 0.06, 0.04, 0.90, 0.07, 0.08, 0.15, 0.13, 0.83, 0.16, 0.12, 0.06, 0.05, 0.07, 0.88, 0.86],
        },
    ];

    for row in &states {
        let nid = store.create_node("CellState");
        store.set_node_property("default", nid, "state_id", row.state_id)?;
        store.set_node_property("default", nid, "name", row.name)?;
        store.set_node_property("default", nid, "lineage", row.lineage)?;
        store.set_node_property("default", nid, "tissue_uberon", row.tissue_uberon)?;
        store.set_node_property("default", nid, "disease_mondo", row.disease_mondo)?;
        store.set_node_property("default", nid, "indication", row.indication)?;
        store.set_node_property("default", nid, "is_healthy", row.is_healthy)?;
        store.set_node_property("default", nid, "cell_sentence", row.cell_sentence)?;
        store.set_node_property(
            "default",
            nid,
            "state_vector",
            PropertyValue::Vector(row.vec16.to_vec()),
        )?;
    }

    Ok(states.len())
}

/// Record paired tumor + healthy bystander `CellGemma` perturbation simulations across cohorts.
fn populate_perturbation_runs(store: &mut GraphStore) -> Result<usize, CellGemmaError> {
    let healthy_states = [
        "CS_HEALTHY_CARDIOMYOCYTE",
        "CS_HEALTHY_EPITHELIAL",
        "CS_HEALTHY_HEPATOCYTE",
        "CS_HEALTHY_MYELOID",
    ];
    let thyroid_states = ["CS_THYROID_BCPAP", "CS_THYROID_IHH4", "CS_THYROID_TPC1"];

    let mut runs: Vec<PerturbationWriteSpec> = Vec::new();

    // 1. NVP-BHG712 on Thyroid Carcinoma (B-CPAP, IHH-4, TPC-1) + 4 healthy bystander states
    let nvp_thyroid_lfcs = [2.45_f64, 2.28_f64, 2.36_f64];
    for (idx, (&cs, &gpnmb_lfc)) in thyroid_states.iter().zip(&nvp_thyroid_lfcs).enumerate() {
        runs.push(PerturbationWriteSpec {
            run_id: format!("RUN_NVP_THY_{idx}"),
            compound_id: "CHEMBL1231351".to_string(),
            cell_state_id: cs.to_string(),
            dose_um: 1.0,
            duration_hours: 24,
            confidence: 0.93,
            stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
            gene_deltas: vec![
                PredictedGeneDelta { symbol: "GPNMB".into(), lfc: gpnmb_lfc, rank: 1, post_expr: 6.4 },
                PredictedGeneDelta { symbol: "EPHB4".into(), lfc: -1.15, rank: 2, post_expr: 2.1 },
                PredictedGeneDelta { symbol: "ABCB1".into(), lfc: 0.04, rank: 18, post_expr: 1.1 },
                PredictedGeneDelta { symbol: "MET".into(), lfc: -0.32, rank: 7, post_expr: 2.4 },
            ],
        });
    }
    let nvp_healthy_lfcs = [0.08_f64, 0.12_f64, 0.06_f64, 0.09_f64];
    for (idx, (&cs, &hlfc)) in healthy_states.iter().zip(&nvp_healthy_lfcs).enumerate() {
        runs.push(PerturbationWriteSpec {
            run_id: format!("RUN_NVP_HLTH_{idx}"),
            compound_id: "CHEMBL1231351".to_string(),
            cell_state_id: cs.to_string(),
            dose_um: 1.0,
            duration_hours: 24,
            confidence: 0.91,
            stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
            gene_deltas: vec![
                PredictedGeneDelta { symbol: "GPNMB".into(), lfc: hlfc, rank: 14, post_expr: 1.3 },
                PredictedGeneDelta { symbol: "ERBB2".into(), lfc: 0.05, rank: 19, post_expr: 1.5 },
            ],
        });
    }

    // 2. Trametinib (Phase 4 MEK1/2 primer): moderate +GPNMB, very low off-tumor, highest clinical phase
    for (idx, &cs) in thyroid_states.iter().enumerate() {
        runs.push(PerturbationWriteSpec {
            run_id: format!("RUN_TRAM_THY_{idx}"),
            compound_id: "CHEMBL2103875".to_string(),
            cell_state_id: cs.to_string(),
            dose_um: 0.1,
            duration_hours: 24,
            confidence: 0.90,
            stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
            gene_deltas: vec![
                PredictedGeneDelta { symbol: "GPNMB".into(), lfc: 1.55, rank: 1, post_expr: 5.1 },
                PredictedGeneDelta { symbol: "ABCB1".into(), lfc: 0.03, rank: 20, post_expr: 1.0 },
            ],
        });
    }
    for (idx, &cs) in healthy_states.iter().enumerate() {
        runs.push(PerturbationWriteSpec {
            run_id: format!("RUN_TRAM_HLTH_{idx}"),
            compound_id: "CHEMBL2103875".to_string(),
            cell_state_id: cs.to_string(),
            dose_um: 0.1,
            duration_hours: 24,
            confidence: 0.89,
            stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
            gene_deltas: vec![PredictedGeneDelta {
                symbol: "GPNMB".into(),
                lfc: 0.15,
                rank: 11,
                post_expr: 1.4,
            }],
        });
    }

    // 3. Vorinostat (pan-HDAC trap): high raw tumor +GPNMB (+2.50), BUT severe ABCB1 efflux (+1.85) & cardiomyocyte off-tumor (+1.62)
    for (idx, &cs) in thyroid_states.iter().enumerate() {
        runs.push(PerturbationWriteSpec {
            run_id: format!("RUN_VOR_THY_{idx}"),
            compound_id: "CHEMBL941".to_string(),
            cell_state_id: cs.to_string(),
            dose_um: 2.5,
            duration_hours: 24,
            confidence: 0.88,
            stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
            gene_deltas: vec![
                PredictedGeneDelta { symbol: "GPNMB".into(), lfc: 2.50, rank: 1, post_expr: 6.5 },
                PredictedGeneDelta { symbol: "ABCB1".into(), lfc: 0.62, rank: 2, post_expr: 4.3 },
                PredictedGeneDelta { symbol: "BCL2L1".into(), lfc: 0.25, rank: 5, post_expr: 3.8 },
            ],
        });
    }
    let vor_healthy = [1.62_f64, 1.15_f64, 0.94_f64, 1.48_f64];
    for (idx, (&cs, &hlfc)) in healthy_states.iter().zip(&vor_healthy).enumerate() {
        runs.push(PerturbationWriteSpec {
            run_id: format!("RUN_VOR_HLTH_{idx}"),
            compound_id: "CHEMBL941".to_string(),
            cell_state_id: cs.to_string(),
            dose_um: 2.5,
            duration_hours: 24,
            confidence: 0.87,
            stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
            gene_deltas: vec![PredictedGeneDelta {
                symbol: "GPNMB".into(),
                lfc: hlfc,
                rank: 2,
                post_expr: 4.2,
            }],
        });
    }

    // 4. Cabozantinib on Thyroid Carcinoma
    for (idx, &cs) in thyroid_states.iter().enumerate() {
        runs.push(PerturbationWriteSpec {
            run_id: format!("RUN_CABO_THY_{idx}"),
            compound_id: "CHEMBL2105717".to_string(),
            cell_state_id: cs.to_string(),
            dose_um: 0.5,
            duration_hours: 24,
            confidence: 0.89,
            stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
            gene_deltas: vec![
                PredictedGeneDelta { symbol: "GPNMB".into(), lfc: 1.32, rank: 2, post_expr: 4.8 },
                PredictedGeneDelta { symbol: "MET".into(), lfc: -1.45, rank: 1, post_expr: 1.2 },
            ],
        });
    }
    for (idx, &cs) in healthy_states.iter().enumerate() {
        runs.push(PerturbationWriteSpec {
            run_id: format!("RUN_CABO_HLTH_{idx}"),
            compound_id: "CHEMBL2105717".to_string(),
            cell_state_id: cs.to_string(),
            dose_um: 0.5,
            duration_hours: 24,
            confidence: 0.88,
            stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
            gene_deltas: vec![PredictedGeneDelta {
                symbol: "GPNMB".into(),
                lfc: 0.31,
                rank: 8,
                post_expr: 1.7,
            }],
        });
    }

    // 5. Ketoconazole (DDI positive-control): even if simulated, Stage-1 DDI gate prunes it
    runs.push(PerturbationWriteSpec {
        run_id: "RUN_KETO_THY_0".to_string(),
        compound_id: "CHEMBL157635".to_string(),
        cell_state_id: "CS_THYROID_BCPAP".to_string(),
        dose_um: 5.0,
        duration_hours: 24,
        confidence: 0.76,
        stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
        gene_deltas: vec![PredictedGeneDelta {
            symbol: "GPNMB".into(),
            lfc: 1.80,
            rank: 1,
            post_expr: 5.4,
        }],
    });

    // 6. Solid-tumor ADC priming: Tucatinib + T-DXd on HER2-low breast & Tazemetostat + EV on NECTIN4-low urothelial
    runs.push(PerturbationWriteSpec {
        run_id: "RUN_TUCA_HER2LOW".to_string(),
        compound_id: "CHEMBL4297528".to_string(),
        cell_state_id: "CS_BREAST_HER2LOW".to_string(),
        dose_um: 0.5,
        duration_hours: 24,
        confidence: 0.94,
        stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
        gene_deltas: vec![
            PredictedGeneDelta { symbol: "ERBB2".into(), lfc: 1.92, rank: 1, post_expr: 5.9 },
            PredictedGeneDelta { symbol: "ABCB1".into(), lfc: 0.05, rank: 19, post_expr: 1.1 },
            PredictedGeneDelta { symbol: "MET".into(), lfc: -0.48, rank: 4, post_expr: 1.9 },
        ],
    });
    runs.push(PerturbationWriteSpec {
        run_id: "RUN_TUCA_CARDIO".to_string(),
        compound_id: "CHEMBL4297528".to_string(),
        cell_state_id: "CS_HEALTHY_CARDIOMYOCYTE".to_string(),
        dose_um: 0.5,
        duration_hours: 24,
        confidence: 0.92,
        stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
        gene_deltas: vec![PredictedGeneDelta {
            symbol: "ERBB2".into(),
            lfc: 0.14,
            rank: 15,
            post_expr: 1.6,
        }],
    });

    runs.push(PerturbationWriteSpec {
        run_id: "RUN_NERA_HER2LOW".to_string(),
        compound_id: "CHEMBL180022".to_string(),
        cell_state_id: "CS_BREAST_HER2LOW".to_string(),
        dose_um: 0.5,
        duration_hours: 24,
        confidence: 0.89,
        stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
        gene_deltas: vec![
            PredictedGeneDelta { symbol: "ERBB2".into(), lfc: 1.45, rank: 1, post_expr: 5.0 },
            PredictedGeneDelta { symbol: "ABCB1".into(), lfc: 0.62, rank: 3, post_expr: 3.1 },
        ],
    });
    runs.push(PerturbationWriteSpec {
        run_id: "RUN_NERA_EPI".to_string(),
        compound_id: "CHEMBL180022".to_string(),
        cell_state_id: "CS_HEALTHY_EPITHELIAL".to_string(),
        dose_um: 0.5,
        duration_hours: 24,
        confidence: 0.88,
        stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
        gene_deltas: vec![PredictedGeneDelta {
            symbol: "ERBB2".into(),
            lfc: 0.88,
            rank: 3,
            post_expr: 3.5,
        }],
    });

    runs.push(PerturbationWriteSpec {
        run_id: "RUN_TAZE_NECTIN4LOW".to_string(),
        compound_id: "CHEMBL3425773".to_string(),
        cell_state_id: "CS_URO_NECTIN4LOW".to_string(),
        dose_um: 1.0,
        duration_hours: 48,
        confidence: 0.92,
        stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
        gene_deltas: vec![
            PredictedGeneDelta { symbol: "NECTIN4".into(), lfc: 2.08, rank: 1, post_expr: 6.1 },
            PredictedGeneDelta { symbol: "ABCB1".into(), lfc: 0.03, rank: 22, post_expr: 1.0 },
            PredictedGeneDelta { symbol: "EZH2".into(), lfc: -1.30, rank: 2, post_expr: 1.4 },
        ],
    });
    runs.push(PerturbationWriteSpec {
        run_id: "RUN_TAZE_EPI".to_string(),
        compound_id: "CHEMBL3425773".to_string(),
        cell_state_id: "CS_HEALTHY_EPITHELIAL".to_string(),
        dose_um: 1.0,
        duration_hours: 48,
        confidence: 0.90,
        stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
        gene_deltas: vec![PredictedGeneDelta {
            symbol: "NECTIN4".into(),
            lfc: 0.16,
            rank: 12,
            post_expr: 1.8,
        }],
    });

    // 7. I&I TYK2 / TL1A state-reversal perturbation run
    runs.push(PerturbationWriteSpec {
        run_id: "RUN_DEUCRA_TH17".to_string(),
        compound_id: "CHEMBL4297538".to_string(),
        cell_state_id: "CS_II_TH17_PATHOGENIC".to_string(),
        dose_um: 0.2,
        duration_hours: 24,
        confidence: 0.95,
        stage: CELLGEMMA_DEFAULT_STAGE.to_string(),
        gene_deltas: vec![
            PredictedGeneDelta { symbol: "IL17A".into(), lfc: -2.35, rank: 1, post_expr: 0.9 },
            PredictedGeneDelta { symbol: "FOXP3".into(), lfc: 1.74, rank: 2, post_expr: 5.2 },
            PredictedGeneDelta { symbol: "TNFSF15".into(), lfc: -1.42, rank: 3, post_expr: 1.4 },
        ],
    });

    for spec in &runs {
        record_perturbation_run(store, spec)?;
    }
    Ok(runs.len())
}

/// Create `:CandidateRegimen` nodes and populate their 3-objective minimization costs + Pareto rank
/// so both Cypher `MATCH (r:CandidateRegimen)` and `CALL algo.or.solve({algorithm: "MOBMWR", ...})`
/// execute directly over the imported `.sgsnap` snapshot.
fn populate_candidate_regimens(store: &mut GraphStore) -> Result<usize, CellGemmaError> {
    struct RegSeed {
        regimen_id: &'static str,
        primer_id: &'static str,
        primer_name: &'static str,
        backbone_id: &'static str,
        backbone_name: &'static str,
        target_gene: &'static str,
        indication: &'static str,
        clinical_phase: i64,
        meddra_burden: f64,
    }

    let seeds = [
        RegSeed {
            regimen_id: "REG_THY_NVP_CART",
            primer_id: "CHEMBL1231351",
            primer_name: "NVP-BHG712",
            backbone_id: "BIO-CART-GPNMB",
            backbone_name: "Glembatumumab-CAR-T",
            target_gene: "GPNMB",
            indication: "Thyroid_Carcinoma",
            clinical_phase: 2,
            meddra_burden: 0.8,
        },
        RegSeed {
            regimen_id: "REG_THY_TRAM_CART",
            primer_id: "CHEMBL2103875",
            primer_name: "Trametinib",
            backbone_id: "BIO-CART-GPNMB",
            backbone_name: "Glembatumumab-CAR-T",
            target_gene: "GPNMB",
            indication: "Thyroid_Carcinoma",
            clinical_phase: 4,
            meddra_burden: 1.1,
        },
        RegSeed {
            regimen_id: "REG_THY_VOR_CART",
            primer_id: "CHEMBL941",
            primer_name: "Vorinostat",
            backbone_id: "BIO-CART-GPNMB",
            backbone_name: "Glembatumumab-CAR-T",
            target_gene: "GPNMB",
            indication: "Thyroid_Carcinoma",
            clinical_phase: 4,
            meddra_burden: 4.6,
        },
        RegSeed {
            regimen_id: "REG_THY_CABO_CART",
            primer_id: "CHEMBL2105717",
            primer_name: "Cabozantinib",
            backbone_id: "BIO-CART-GPNMB",
            backbone_name: "Glembatumumab-CAR-T",
            target_gene: "GPNMB",
            indication: "Thyroid_Carcinoma",
            clinical_phase: 4,
            meddra_burden: 2.2,
        },
        RegSeed {
            regimen_id: "REG_THY_KETO_CART",
            primer_id: "CHEMBL157635",
            primer_name: "Ketoconazole",
            backbone_id: "BIO-CART-GPNMB",
            backbone_name: "Glembatumumab-CAR-T",
            target_gene: "GPNMB",
            indication: "Thyroid_Carcinoma",
            clinical_phase: 4,
            meddra_burden: 5.5,
        },
        RegSeed {
            regimen_id: "REG_BRCA_TUCA_TDXD",
            primer_id: "CHEMBL4297528",
            primer_name: "Tucatinib",
            backbone_id: "BIO-ADC-TDXD",
            backbone_name: "Trastuzumab-Deruxtecan",
            target_gene: "ERBB2",
            indication: "Breast_HER2Low",
            clinical_phase: 4,
            meddra_burden: 1.0,
        },
        RegSeed {
            regimen_id: "REG_BRCA_NERA_TDXD",
            primer_id: "CHEMBL180022",
            primer_name: "Neratinib",
            backbone_id: "BIO-ADC-TDXD",
            backbone_name: "Trastuzumab-Deruxtecan",
            target_gene: "ERBB2",
            indication: "Breast_HER2Low",
            clinical_phase: 4,
            meddra_burden: 3.2,
        },
        RegSeed {
            regimen_id: "REG_URO_TAZE_EV",
            primer_id: "CHEMBL3425773",
            primer_name: "Tazemetostat",
            backbone_id: "BIO-ADC-EV",
            backbone_name: "Enfortumab-Vedotin",
            target_gene: "NECTIN4",
            indication: "Urothelial_NECTIN4Low",
            clinical_phase: 4,
            meddra_burden: 0.9,
        },
        RegSeed {
            regimen_id: "REG_URO_RITO_EV",
            primer_id: "CHEMBL163",
            primer_name: "Ritonavir-Boosted-Primer",
            backbone_id: "BIO-ADC-EV",
            backbone_name: "Enfortumab-Vedotin",
            target_gene: "NECTIN4",
            indication: "Urothelial_NECTIN4Low",
            clinical_phase: 4,
            meddra_burden: 5.0,
        },
    ];

    let mut reg_nids = HashMap::new();
    for seed in &seeds {
        let nid = store.create_node("CandidateRegimen");
        store.set_node_property("default", nid, "regimen_id", seed.regimen_id)?;
        store.set_node_property("default", nid, "primer_id", seed.primer_id)?;
        store.set_node_property("default", nid, "primer_name", seed.primer_name)?;
        store.set_node_property("default", nid, "backbone_id", seed.backbone_id)?;
        store.set_node_property("default", nid, "backbone_name", seed.backbone_name)?;
        store.set_node_property("default", nid, "target_gene", seed.target_gene)?;
        store.set_node_property("default", nid, "indication", seed.indication)?;
        store.set_node_property("default", nid, "clinical_phase", seed.clinical_phase)?;
        store.set_node_property("default", nid, "meddra_toxicity_burden", seed.meddra_burden)?;
        // Default high-penalty values for DDI-unsafe regimens so `algo.or.solve` drives their weight toward 0
        store.set_node_property("default", nid, "is_ddi_safe", false)?;
        store.set_node_property("default", nid, "pareto_rank", 99_i64)?;
        store.set_node_property("default", nid, "net_tumor_sensitization", -10.0_f64)?;
        store.set_node_property("default", nid, "neg_tumor_sensitization", 10.0_f64)?;
        store.set_node_property("default", nid, "off_tumor_toxicity", 10.0_f64)?;
        store.set_node_property("default", nid, "clinical_risk_burden", 10.0_f64)?;

        if let Some(p_nid) = find_node_by_prop(store, "Compound", "compound_id", seed.primer_id) {
            store.create_edge(nid, p_nid, "USES_PRIMER")?;
        }
        if let Some(b_nid) = find_node_by_prop(store, "Compound", "compound_id", seed.backbone_id) {
            store.create_edge(nid, b_nid, "PAIRED_WITH_BACKBONE")?;
        }
        reg_nids.insert(seed.regimen_id.to_string(), nid);
    }

    // Compute analytical 3-objective scores & Pareto ranks per cohort and stamp back onto CandidateRegimen
    for (target, ind) in [
        ("GPNMB", "Thyroid_Carcinoma"),
        ("ERBB2", "Breast_HER2Low"),
        ("NECTIN4", "Urothelial_NECTIN4Low"),
    ] {
        let evaluated = discover_pareto_sensitization_regimens(store, target, ind);
        for cand in evaluated {
            if let Some(&nid) = reg_nids.get(&cand.regimen_id) {
                store.set_node_property("default", nid, "is_ddi_safe", true)?;
                store.set_node_property("default", nid, "pareto_rank", cand.pareto_rank as i64)?;
                store.set_node_property(
                    "default",
                    nid,
                    "net_tumor_sensitization",
                    cand.f1_net_tumor_sensitization,
                )?;
                store.set_node_property(
                    "default",
                    nid,
                    "neg_tumor_sensitization",
                    round4(5.0 - cand.f1_net_tumor_sensitization),
                )?;
                store.set_node_property(
                    "default",
                    nid,
                    "off_tumor_toxicity",
                    cand.f2_max_healthy_off_tumor_lfc,
                )?;
                store.set_node_property(
                    "default",
                    nid,
                    "clinical_risk_burden",
                    cand.f3_clinical_risk_burden,
                )?;
            }
        }
    }

    Ok(seeds.len())
}

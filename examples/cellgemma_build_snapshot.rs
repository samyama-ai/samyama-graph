//! Build the deterministic federated `cellgemma-oncology.sgsnap` snapshot and verify
//! multi-objective Pareto combination discovery (#2452).
//!
//! Usage:
//!   cargo run --release --example cellgemma_build_snapshot -- [output_path]

use std::env;
use std::fs;
use std::path::PathBuf;

use samyama::cellgemma::{
    build_federated_cellgemma_store, discover_pareto_sensitization_regimens,
    export_deterministic_sgsnap,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let out_path = env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("case_studies/.snapshots/cellgemma-oncology.sgsnap"));

    if let Some(parent) = out_path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }

    let (store, summary) = build_federated_cellgemma_store()?;
    let (bytes, sha256) = export_deterministic_sgsnap(&store)?;
    fs::write(&out_path, &bytes)?;

    println!(
        "Built deterministic CellGemma federated snapshot: {}",
        out_path.display()
    );
    println!("  SHA-256 : {sha256}");
    println!("  Bytes   : {}", bytes.len());
    println!(
        "  Scale   : {} unique :Gene, {} unique :Compound, {} :CellState, {} :PerturbationRun ({} cross-KG dedup merges)",
        summary.unique_genes,
        summary.unique_compounds,
        summary.cell_states,
        summary.perturbation_runs,
        summary.merged_entities_across_kgs,
    );

    let thyroid_front =
        discover_pareto_sensitization_regimens(&store, "GPNMB", "Thyroid_Carcinoma");
    println!("\nThyroid Carcinoma +GPNMB CAR-T Sensitization Ranking (DDI-safe):");
    for c in &thyroid_front {
        println!(
            "  [Pareto Rank {}] {:<14} + {:<20} | f1_net_LFC={:+.3} (bypass={:.3}) | f2_healthy_max={:.3} | f3_risk={:.3}",
            c.pareto_rank,
            c.primer_name,
            c.backbone_name,
            c.f1_net_tumor_sensitization,
            c.bypass_efflux_activation,
            c.f2_max_healthy_off_tumor_lfc,
            c.f3_clinical_risk_burden,
        );
    }

    Ok(())
}

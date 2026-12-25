//! 500-Query, 5-Tier Schema-Heterogeneity & SQL-Antipattern Benchmark Runner (`#2587`).
//!
//! Prints per-cell and per-tier failure-mode decomposition across
//! `{base_llm, cypher_sft_slm}` $\times$ `{unconstrained, l1_cfg, l1_l3_schema, l1_l8_full}`
//! together with measured ahead-of-time $L_1 \cap L_2 \cap L_3 \cap L_4$ token-mask overhead.

use samyama::nlq::heterogeneity_bench::{run_500_query_ablation, HeterogeneityTier};

fn main() {
    let summary = run_500_query_ablation();

    println!("=== Composable 8-Layer NLQ Constraint Algebra — 500-Query Benchmark (#2587) ===");
    println!(
        "L1..L4 compiled FSM token-mask evaluations: {} (avg {:.2} us/token — target < 1000 us/token)",
        summary.token_mask_evals, summary.avg_token_mask_micros
    );
    println!();
    println!(
        "{:<16} {:<15} {:>8} {:>9} {:>10} {:>10} {:>10} {:>9} {:>8}",
        "Model",
        "ConstraintMode",
        "Acc(%)",
        "Syntax%",
        "BadTrip%",
        "SQL_FK%",
        "RBACLeak%",
        "Relaxed",
        "Deadlk"
    );
    println!("{}", "-".repeat(102));

    for model in ["base_llm", "cypher_sft_slm"] {
        for mode in ["unconstrained", "l1_cfg", "l1_l3_schema", "l1_l8_full"] {
            let c = &summary.cells[&(model.to_string(), mode.to_string())];
            let fk_pct =
                100.0 * (c.sql_fk_cartesian_antipatterns as f64) / (c.total_prompts.max(1) as f64);
            println!(
                "{:<16} {:<15} {:>7.2}% {:>8.2}% {:>9.2}% {:>9.2}% {:>9.2}% {:>9} {:>8}",
                model,
                mode,
                c.accuracy_pct(),
                c.syntax_error_pct(),
                c.triple_hallucination_pct(),
                fk_pct,
                c.rbac_leak_pct(),
                c.soft_relaxations_logged,
                c.generation_deadlocks,
            );
        }
    }

    println!();
    println!("=== Per-Tier Execution Accuracy Decomposition (100 prompts/tier) ===");
    for tier in HeterogeneityTier::ALL {
        let t = tier as u8;
        let b_u = summary.cells[&("base_llm".into(), "unconstrained".into())].per_tier_accuracy[&t];
        let b_f = summary.cells[&("base_llm".into(), "l1_l8_full".into())].per_tier_accuracy[&t];
        let s_u = summary.cells[&("cypher_sft_slm".into(), "unconstrained".into())]
            .per_tier_accuracy[&t];
        let s_f =
            summary.cells[&("cypher_sft_slm".into(), "l1_l8_full".into())].per_tier_accuracy[&t];
        println!(
            "  {:<44} | Base: {:>3}/{} -> {:>3}/{} | SFT: {:>3}/{} -> {:>3}/{}",
            tier.name(),
            b_u.0,
            b_u.1,
            b_f.0,
            b_f.1,
            s_u.0,
            s_u.1,
            s_f.0,
            s_f.1
        );
    }

    println!();
    println!(
        "Additivity Summary: SFT alone +{:.2}% | L1..L8 constraints alone +{:.2}% | Combined +{:.2}%",
        summary.sft_alone_gain_pct, summary.constraints_alone_gain_pct, summary.combined_gain_pct
    );
}

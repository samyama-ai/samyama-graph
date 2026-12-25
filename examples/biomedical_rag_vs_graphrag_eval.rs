//! Reproducible Plain Vector RAG vs. Hybrid GraphRAG Biomedical Pharmacovigilance
//! Evaluation Runner (`#1283`).

use samyama::biomedical_evidence::{
    build_pharmacovigilance_benchmark_fixture, run_biomedical_rag_vs_graphrag_benchmark,
};

fn main() {
    let (store, questions) = build_pharmacovigilance_benchmark_fixture();
    let report = run_biomedical_rag_vs_graphrag_benchmark(&store, &questions);

    println!(
        "Biomedical Pharmacovigilance RAG vs. Hybrid GraphRAG Benchmark ({} questions):",
        report.total_questions
    );
    println!("| Metric | Plain Vector RAG | Samyama Hybrid GraphRAG |");
    println!("|---|---:|---:|");
    println!(
        "| Correctness | {:.1}% | {:.1}% |",
        report.vector_rag.correctness * 100.0,
        report.hybrid_graphrag.correctness * 100.0
    );
    println!(
        "| Partial Correctness | {:.1}% | {:.1}% |",
        report.vector_rag.partial_correctness * 100.0,
        report.hybrid_graphrag.partial_correctness * 100.0
    );
    println!(
        "| Evidence Coverage | {:.1}% | {:.1}% |",
        report.vector_rag.evidence_coverage * 100.0,
        report.hybrid_graphrag.evidence_coverage * 100.0
    );
    println!(
        "| Citation Accuracy (F1) | {:.1}% | {:.1}% |",
        report.vector_rag.citation_accuracy * 100.0,
        report.hybrid_graphrag.citation_accuracy * 100.0
    );
    println!(
        "| Hallucination Rate | {:.1}% | {:.1}% |",
        report.vector_rag.hallucination_rate * 100.0,
        report.hybrid_graphrag.hallucination_rate * 100.0
    );
    println!(
        "| Multi-Hop Reasoning Success | {:.1}% | {:.1}% |",
        report.vector_rag.multi_hop_reasoning_success * 100.0,
        report.hybrid_graphrag.multi_hop_reasoning_success * 100.0
    );
    println!(
        "| Mean Latency | {:.3} ms | {:.3} ms |",
        report.vector_rag.mean_latency_ms, report.hybrid_graphrag.mean_latency_ms
    );
    println!(
        "| Cost / 1K Questions | ${:.2} | ${:.2} |",
        report.vector_rag.cost_per_1k_questions_usd,
        report.hybrid_graphrag.cost_per_1k_questions_usd
    );
}

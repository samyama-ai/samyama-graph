//! Writes the Edge-tier knowledge graph (HW-03, #1678) as a `.sgsnap`, and
//! the 50-query set that is measured against it.
//!
//! ```text
//! cargo run --release --example edge_tier_kg -- --out edge-1m.sgsnap
//! cargo run --release --example edge_tier_kg -- --queries benches/edge_tier/queries.json
//! ```
//!
//! `scripts/edge_tier_p95.py` loads the snapshot into a server and reports
//! the set's p95. See `graph.rs` for the graph and the set.

mod graph;

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1).cloned())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if let Some(path) = arg(&args, "--queries") {
        std::fs::write(&path, graph::query_set_json())?;
        println!("{path}: {} queries", graph::query_set().len());
        return Ok(());
    }
    let out = arg(&args, "--out").unwrap_or_else(|| "edge-1m.sgsnap".into());
    let scale: f64 = arg(&args, "--scale").unwrap_or_else(|| "1.0".into()).parse()?;
    let seed: u64 = arg(&args, "--seed").unwrap_or_else(|| "1678".into()).parse()?;
    let t = std::time::Instant::now();
    let store = graph::build(scale, seed)?;
    let stats = samyama::snapshot::export_tenant(&store, std::fs::File::create(&out)?)?;
    println!(
        "{out}: {} nodes, {} edges, {} bytes, built and written in {:.1}s",
        stats.node_count,
        stats.edge_count,
        std::fs::metadata(&out)?.len(),
        t.elapsed().as_secs_f64()
    );
    Ok(())
}

//! Restore of real snapshots, phase by phase, with peak memory (#1174).
//!
//! `restore_curve` answered *which term* restore is linear in (nodes and
//! edges, not bytes) on synthetic graphs. #1174 asks two more things of the
//! snapshots we actually publish: the curve on them, and **where the time
//! goes** -- read and decompress, parse, node build, edge build, the bulk-load
//! finish, index rebuild -- because which phase dominates decides the fix.
//!
//! Each snapshot is restored in a **fresh process** (this binary re-runs
//! itself with `--one`), so each one's peak RSS is its own and not the
//! largest seen so far in a shared process.
//!
//! Usage:
//!   cargo bench --bench restore_phases -- [--json out.json] FILE.sgsnap...
//!
//! Per file it prints the size, nodes and edges, the restore time, each phase
//! and its share, peak RSS and its ratio to the file, and what #1181's model
//! (1.33 us/node + 0.78 us/edge) predicted, so the model is checked against
//! real data rather than restated.

use std::process::Command;
use std::time::Instant;

use samyama::graph::GraphStore;
use samyama::snapshot::import_tenant_profiled;

/// #1181's marginal costs, measured on synthetic graphs on one host.
const MODEL_US_PER_NODE: f64 = 1.33;
const MODEL_US_PER_EDGE: f64 = 0.78;

/// Peak resident set of this process, in bytes, where the kernel says:
/// `VmHWM` on Linux. Elsewhere `None`, and the parent reads the child's peak
/// from `/usr/bin/time -l` instead (macOS), so no dependency is added.
fn peak_rss_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let kb: u64 = status
        .lines()
        .find(|l| l.starts_with("VmHWM:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()?;
    Some(kb * 1024)
}

/// The peak RSS `/usr/bin/time -l` reports for a child, in bytes (macOS).
fn time_l_peak(stderr: &str) -> Option<u64> {
    stderr
        .lines()
        .find(|l| l.contains("maximum resident set size"))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

/// Restore one file in this process and print one JSON line.
fn one(path: &str) -> Result<(), Box<dyn std::error::Error>> {
    let bytes = std::fs::metadata(path)?.len();
    let file = std::io::BufReader::new(std::fs::File::open(path)?);
    let mut store = GraphStore::new();
    let started = Instant::now();
    let (stats, phases) = import_tenant_profiled(&mut store, file)?;
    let wall = started.elapsed().as_secs_f64();
    let model_s = (stats.node_count as f64 * MODEL_US_PER_NODE
        + stats.edge_count as f64 * MODEL_US_PER_EDGE)
        / 1e6;
    let named: serde_json::Map<String, serde_json::Value> = phases
        .named()
        .iter()
        .map(|(k, d)| (k.to_string(), serde_json::json!(d.as_secs_f64())))
        .collect();
    let line = serde_json::json!({
        "file": path,
        "bytes": bytes,
        "nodes": stats.node_count,
        "edges": stats.edge_count,
        "restore_s": phases.total.as_secs_f64(),
        "wall_s": wall,
        "phases_s": named,
        "peak_rss_bytes": peak_rss_bytes(),
        "model_s": model_s,
    });
    println!("{line}");
    Ok(())
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).filter(|a| a != "--bench").collect();
    if let Some(i) = args.iter().position(|a| a == "--one") {
        let path = args.get(i + 1).expect("--one needs a file");
        if let Err(e) = one(path) {
            eprintln!("{path}: {e}");
            std::process::exit(1);
        }
        return;
    }
    let mut json_out: Option<String> = None;
    let mut files = Vec::new();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--json" => json_out = it.next().cloned(),
            other => files.push(other.to_string()),
        }
    }
    if files.is_empty() {
        eprintln!("usage: cargo bench --bench restore_phases -- [--json out.json] FILE.sgsnap...");
        std::process::exit(2);
    }

    let me = std::env::current_exe().expect("own path");
    let mut rows: Vec<serde_json::Value> = Vec::new();
    for f in &files {
        // On macOS the child's peak comes from `time -l`; on Linux the child
        // reads its own VmHWM.
        let timed = cfg!(target_os = "macos") && std::path::Path::new("/usr/bin/time").exists();
        let out = if timed {
            Command::new("/usr/bin/time").arg("-l").arg(&me).args(["--one", f]).output()
        } else {
            Command::new(&me).args(["--one", f]).output()
        }
        .expect("re-run self");
        if !out.status.success() {
            // An OOM kill is a finding, not a crash of the bench: record it.
            let code = out.status.code().map_or("signal".to_string(), |c| c.to_string());
            eprintln!("{f}: restore failed (exit {code}): {}", String::from_utf8_lossy(&out.stderr).trim());
            rows.push(serde_json::json!({"file": f, "failed": code}));
            continue;
        }
        let line = String::from_utf8_lossy(&out.stdout);
        let mut row: serde_json::Value = serde_json::from_str(line.trim().lines().last().unwrap_or("{}"))
            .expect("one JSON line per file");
        if row["peak_rss_bytes"].is_null() {
            if let Some(peak) = time_l_peak(&String::from_utf8_lossy(&out.stderr)) {
                row["peak_rss_bytes"] = serde_json::json!(peak);
            }
        }
        rows.push(row);
    }

    println!("| snapshot | MB | nodes | edges | restore s | model s | read+decompress | parse | nodes | edges | finish | indexes | other | peak RSS GB | RSS / file |");
    println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    for r in &rows {
        if r.get("failed").is_some() {
            println!("| {} | failed: exit {} |", r["file"].as_str().unwrap_or("?"), r["failed"]);
            continue;
        }
        let total = r["restore_s"].as_f64().unwrap_or(0.0);
        let share = |k: &str| {
            let v = r["phases_s"][k].as_f64().unwrap_or(0.0);
            if total > 0.0 { format!("{:.0}%", 100.0 * v / total) } else { "-".into() }
        };
        let bytes = r["bytes"].as_f64().unwrap_or(0.0);
        let rss = r["peak_rss_bytes"].as_f64().unwrap_or(0.0);
        let name = std::path::Path::new(r["file"].as_str().unwrap_or("?"))
            .file_name()
            .map_or("?".into(), |n| n.to_string_lossy().into_owned());
        println!(
            "| {name} | {:.1} | {} | {} | {:.3} | {:.3} | {} | {} | {} | {} | {} | {} | {} | {:.2} | {:.0}x |",
            bytes / 1048576.0,
            r["nodes"], r["edges"], total, r["model_s"].as_f64().unwrap_or(0.0),
            share("read_decompress"), share("parse"), share("nodes"), share("edges"),
            share("finish_bulk_load"), share("indexes"), share("other"),
            rss / 1e9, if bytes > 0.0 { rss / bytes } else { 0.0 },
        );
    }
    if let Some(path) = json_out {
        std::fs::write(&path, serde_json::to_string_pretty(&rows).unwrap() + "\n").expect("write --json");
        eprintln!("wrote {path}");
    }
}

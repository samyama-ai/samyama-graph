use comfy_table::{ContentArrangement, Table};
use std::error::Error;
use std::path::PathBuf;

pub fn run_snapshot_keys(
    files: &[PathBuf],
    label: Option<&str>,
    json: bool,
) -> Result<(), Box<dyn Error>> {
    let report = samyama::snapshot::keys::analyze_snapshot_keys(files, label)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }

    if report.keys.is_empty() {
        println!("No string or numeric properties found for dedup analysis.");
        return Ok(());
    }

    let mut table = Table::new();
    table.set_content_arrangement(ContentArrangement::Dynamic);
    table.set_header([
        "label.property",
        "snapshot",
        "nodes with key / label nodes",
        "coverage",
        "distinct / injectivity",
        "shared values",
        "largest shared group",
        "shape",
        "recommendation",
    ]);

    for key in &report.keys {
        for snapshot in &key.snapshots {
            let largest = key.largest_collision_group.as_ref().map_or_else(
                || "—".to_string(),
                |group| {
                    let sample: String = group.value.chars().take(80).collect();
                    let sample = if group.value.chars().count() > 80 {
                        format!("{sample}…")
                    } else {
                        sample
                    };
                    format!("{sample} ({})", group.records)
                },
            );
            table.add_row([
                format!("{}.{}", key.label, key.property),
                snapshot.file.clone(),
                format!("{} / {}", snapshot.nodes_with_key, snapshot.label_nodes),
                format!("{:.1}%", snapshot.coverage * 100.0),
                format!(
                    "{} / {:.1}%",
                    snapshot.distinct_values,
                    snapshot.injectivity * 100.0
                ),
                key.cross_source_collisions.to_string(),
                largest,
                key.value_shape.clone(),
                key.recommendation.clone(),
            ]);
        }
    }
    println!("{table}");
    println!(
        "Recommended --dedup-keys: {}",
        if report.recommended_keys.is_empty() {
            "(none)".to_string()
        } else {
            report.recommended_keys.join(",")
        }
    );
    println!("Predicted merges: {}", report.predicted_merge_count);
    println!(
        "Recommendation thresholds: coverage ≥ {:.0}%, injectivity ≥ {:.0}% in every source carrying the key, and ≥ {:.0}% namespace-like values.",
        samyama::snapshot::keys::RECOMMENDED_MIN_COVERAGE * 100.0,
        samyama::snapshot::keys::RECOMMENDED_MIN_INJECTIVITY * 100.0,
        samyama::snapshot::keys::RECOMMENDED_MIN_NAMESPACE_SHAPE * 100.0,
    );
    Ok(())
}

/// `snapshot audit`: properties present but empty of meaning (#1815).
pub fn run_snapshot_audit(files: &[PathBuf], json: bool) -> Result<(), Box<dyn Error>> {
    let reports = samyama::snapshot::content::audit_snapshots(files)?;
    let defects: usize = reports.iter().map(|r| r.defects).sum();
    if json {
        println!("{}", serde_json::to_string_pretty(&reports)?);
    } else {
        for report in &reports {
            println!(
                "{}: {} nodes, {} labels, {} properties; {} defect(s), {} note(s)",
                report.file, report.nodes, report.labels, report.properties, report.defects, report.notes
            );
            if report.findings.is_empty() {
                continue;
            }
            let mut table = Table::new();
            table.set_content_arrangement(ContentArrangement::Dynamic);
            table.set_header(["severity", "kind", "label.property", "present / nodes", "non-empty", "distinct", "detail"]);
            for f in &report.findings {
                table.add_row([
                    format!("{:?}", f.severity).to_lowercase(),
                    f.kind.to_string(),
                    format!("{}.{}", f.label, f.property),
                    format!("{} / {}", f.present, f.label_nodes),
                    f.non_empty.to_string(),
                    f.distinct.to_string(),
                    f.detail.clone(),
                ]);
            }
            println!("{table}");
        }
    }
    if defects > 0 {
        return Err(format!(
            "{defects} defect(s) across {} snapshot(s): present but carrying no content",
            reports.iter().filter(|r| r.defects > 0).count()
        )
        .into());
    }
    Ok(())
}

/// `snapshot provenance`: the share of rows traced to a source (#1703, #1765).
pub fn run_snapshot_provenance(files: &[PathBuf], min_ratio: Option<f64>, json: bool) -> Result<(), Box<dyn Error>> {
    if let Some(r) = min_ratio {
        if !(0.0..=1.0).contains(&r) {
            return Err(format!("--min-ratio must be between 0 and 1, got {r}").into());
        }
    }
    let reports = samyama::snapshot::provenance_coverage::provenance_coverage_all(files)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&reports)?);
    } else {
        let pct = |x: f64| format!("{:.1}%", x * 100.0);
        let mut table = Table::new();
        table.set_content_arrangement(ContentArrangement::Dynamic);
        table.set_header([
            "snapshot", "nodes", "traceable", "+ transformation", "edges", "traceable", "+ transformation",
            "source records", "sources with no record",
        ]);
        for r in &reports {
            let unrecorded: Vec<String> = r
                .sources
                .iter()
                .filter(|s| !s.has_record)
                .map(|s| format!("{} ({})", s.name, s.nodes + s.edges))
                .collect();
            table.add_row([
                r.file.rsplit('/').next().unwrap_or(&r.file).to_string(),
                r.nodes.total.to_string(),
                pct(r.nodes.traceable_ratio),
                pct(r.nodes.fully_traceable_ratio),
                r.edges.total.to_string(),
                pct(r.edges.traceable_ratio),
                pct(r.edges.fully_traceable_ratio),
                r.source_records.to_string(),
                if unrecorded.is_empty() { "-".to_string() } else { unrecorded.join(", ") },
            ]);
        }
        println!("{table}");
    }
    if let Some(min) = min_ratio {
        let short: Vec<String> = reports
            .iter()
            .filter(|r| r.nodes.traceable_ratio < min || r.edges.traceable_ratio < min)
            .map(|r| {
                format!(
                    "{} (nodes {:.4}, edges {:.4})",
                    r.file, r.nodes.traceable_ratio, r.edges.traceable_ratio
                )
            })
            .collect();
        if !short.is_empty() {
            return Err(format!("traceable below {min}: {}", short.join("; ")).into());
        }
    }
    Ok(())
}

//! `samyama-observability <path>... -o <out.json>`: read traces, metrics,
//! Kubernetes objects and alerts from files and directories, and write one
//! graph as Neo4j JSON lines for `samyama convert` to turn into a `.sgsnap`.
//!
//! What was read and what could not be placed goes to stderr. The exit status
//! is 2 for a usage error, 1 when nothing was recognised or the output could
//! not be written, and 0 otherwise.

use samyama_observability::{export, Loader};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::PathBuf;

const USAGE: &str = "usage: samyama-observability <file or directory>... -o <out.json>\n\
\n\
Reads OTLP JSON traces, Prometheus/OpenMetrics text, Kubernetes YAML/JSON and\n\
Alertmanager/Prometheus alert JSON, recognised by content, and writes one graph\n\
as Neo4j apoc.export.json lines. Then:\n\
\n\
    samyama convert <out.json> <out.sgsnap>";

fn main() {
    std::process::exit(run(std::env::args().skip(1).collect()));
}

fn run(args: Vec<String>) -> i32 {
    let mut inputs = Vec::new();
    let mut out: Option<PathBuf> = None;
    let mut it = args.into_iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-o" | "--out" => match it.next() {
                Some(p) => out = Some(p.into()),
                None => return usage("-o needs a path"),
            },
            "-h" | "--help" => {
                println!("{USAGE}");
                return 0;
            }
            s if s.starts_with('-') => return usage(&format!("unknown option {s}")),
            _ => inputs.push(PathBuf::from(a)),
        }
    }
    let Some(out) = out else {
        return usage("no output: pass -o <out.json>");
    };
    if inputs.is_empty() {
        return usage("no input");
    }

    let mut loader = Loader::new();
    for p in &inputs {
        if p.is_dir() {
            loader.add_dir(p);
        } else {
            loader.add_file(p);
        }
    }
    let (graph, report) = loader.finish();
    eprint!("{report}");
    if report.k8s_objects + report.spans + report.samples + report.alerts == 0 {
        eprintln!("nothing recognised; no output written");
        return 1;
    }

    let written = File::create(&out).and_then(|f| {
        let mut w = BufWriter::new(f);
        let n = export::write_neo4j_jsonl(&graph, &mut w)?;
        w.flush()?;
        Ok(n)
    });
    match written {
        Ok(w) => {
            eprintln!(
                "wrote {} nodes and {} relationships to {}{}",
                w.nodes,
                w.relationships,
                out.display(),
                if w.non_finite_values > 0 {
                    format!(
                        " ({} NaN or infinite values as `<name>_special`)",
                        w.non_finite_values
                    )
                } else {
                    String::new()
                }
            );
            0
        }
        Err(e) => {
            eprintln!("could not write {}: {e}", out.display());
            1
        }
    }
}

fn usage(why: &str) -> i32 {
    eprintln!("{why}\n\n{USAGE}");
    2
}

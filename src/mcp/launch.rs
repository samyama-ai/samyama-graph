//! Starting the stdio server from snapshot files (#2215, #2523): what
//! `samyama mcp` and the Python package's `samyama mcp` both do, so the two
//! load, name and refuse the same things.

use std::io::{BufRead, Write};
use std::path::Path;

use super::graphs::{valid_name, Graph, Graphs};
use super::resources::GRAPH;
use super::guard::GuardMode;
use super::{McpConfig, ToolMode};
use crate::graph::GraphStore;
use crate::query::QueryEngine;
use crate::snapshot::verify::QueryCatalog;

// The BSD sysexits codes, as docs/MCP.md documents them.
/// The command line is wrong.
pub const EX_USAGE: i32 = 64;
/// A snapshot or catalogue could not be read.
pub const EX_DATAERR: i32 = 65;
/// stdin or stdout failed while serving.
pub const EX_IOERR: i32 = 74;

pub const USAGE: &str = "usage: samyama mcp --snapshot [name=]<graph.sgsnap>... [--graph name] [--catalog [name=]<queries.json>]... \
    [--tool-mode lazy|progressive|eager|auto] [--max-rows N] [--inline-budget-bytes N] [--max-row-bytes N] [--timeout-ms N] \
    [--injection-guard off|flag|wrap|wrap-all]";

/// `samyama mcp` with the arguments after `mcp`: one JSON-RPC message per line
/// on `input`, one reply per line on `output`, everything else on `log`.
/// Returns the process's exit status, once `input` ends.
pub fn main(args: &[String], input: impl BufRead, output: impl Write, log: &mut dyn Write) -> i32 {
    match parse(args) {
        Ok(launch) => run(launch, input, output, log),
        Err(why) => {
            let _ = writeln!(log, "{why}");
            EX_USAGE
        }
    }
}

fn parse(args: &[String]) -> Result<Launch, String> {
    // The process is the caller's own, so its slow-query log is too.
    let config = McpConfig { diagnostics: true, ..McpConfig::default() };
    let mut launch = Launch { config, ..Launch::default() };
    let config = &mut launch.config;
    let mut it = args.iter();
    while let Some(name) = it.next() {
        let mut value = || it.next().cloned().ok_or_else(|| format!("{name} needs a value\n{USAGE}"));
        let number = |v: String| {
            v.parse::<usize>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| format!("{name} takes a positive integer, not {v:?}"))
        };
        match name.as_str() {
            "--snapshot" => launch.snapshots.push(value()?),
            "--graph" => launch.graph = Some(value()?),
            "--catalog" => launch.catalogs.push(value()?),
            "--tool-mode" => config.tool_mode = ToolMode::parse(&value()?).map_err(|e| format!("{e}\n{USAGE}"))?,
            "--max-rows" => config.max_rows = number(value()?)?,
            "--inline-budget-bytes" => config.inline_budget_bytes = number(value()?)?,
            "--max-row-bytes" => config.max_row_bytes = number(value()?)?,
            "--injection-guard" => {
                config.injection_guard = GuardMode::parse(&value()?).map_err(|e| format!("{e}\n{USAGE}"))?
            }
            "--timeout-ms" => {
                config.time_limit = Some(std::time::Duration::from_millis(number(value()?)? as u64))
            }
            other => return Err(format!("unknown argument {other}\n{USAGE}")),
        }
    }
    if launch.snapshots.is_empty() {
        return Err(USAGE.to_string());
    }
    Ok(launch)
}

/// What to serve.
#[derive(Default)]
pub struct Launch {
    /// `file`, or `name=file`, which every one must be when there are several.
    pub snapshots: Vec<String>,
    /// `file` for the only graph, or `name=file` for the graph of that name.
    pub catalogs: Vec<String>,
    /// The only graph's name; `default` when it has none.
    pub graph: Option<String>,
    pub config: McpConfig,
}

/// `name=file` split, when it is that. A file whose own name holds an `=` is
/// still a file.
fn named(arg: &str) -> (Option<&str>, &str) {
    match arg.split_once('=') {
        Some((name, file)) if valid_name(name) && !Path::new(arg).exists() => (Some(name), file),
        _ => (None, arg),
    }
}

/// Each snapshot's name and file, and each catalogue's.
type Named<'a> = Vec<(String, &'a str)>;

fn names(launch: &Launch) -> Result<(Named<'_>, Named<'_>), String> {
    let several = launch.snapshots.len() > 1;
    if several && launch.graph.is_some() {
        return Err("--graph names a single snapshot; name several as --snapshot name=file".into());
    }
    let mut snapshots: Named = Vec::new();
    for arg in &launch.snapshots {
        let (name, file) = named(arg);
        let name = match (name, &launch.graph) {
            (Some(n), Some(g)) if n != g => return Err(format!("the snapshot is named both {n} and {g}")),
            (Some(n), _) => n.to_string(),
            (None, _) if several => return Err(format!("with several snapshots each needs a name: --snapshot name={arg}")),
            (None, g) => g.clone().unwrap_or_else(|| GRAPH.to_string()),
        };
        snapshots.push((name, file));
    }
    let mut catalogs: Named = Vec::new();
    for arg in &launch.catalogs {
        let (name, file) = named(arg);
        let name = match name {
            Some(n) if snapshots.iter().any(|(s, _)| s == n) => n.to_string(),
            Some(n) => return Err(format!("--catalog {arg}: no snapshot is named {n}")),
            None if several => return Err(format!("with several snapshots say whose catalogue it is: --catalog name={arg}")),
            None => snapshots.first().map_or_else(|| GRAPH.to_string(), |(name, _)| name.clone()),
        };
        if catalogs.iter().any(|(c, _)| *c == name) {
            return Err(format!("the graph {name} has two catalogues"));
        }
        catalogs.push((name, file));
    }
    Ok((snapshots, catalogs))
}

fn read_catalog(file: &str) -> Result<QueryCatalog, String> {
    std::fs::read(file)
        .map_err(|e| e.to_string())
        .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()))
        .map_err(|e| format!("could not read catalogue {file}: {e}"))
}

fn read_snapshot(file: &str) -> Result<GraphStore, String> {
    let mut store = GraphStore::new();
    std::fs::File::open(file)
        .map_err(|e| e.to_string())
        .and_then(|f| crate::snapshot::import_tenant(&mut store, f).map_err(|e| e.to_string()))
        .map_err(|e| format!("could not load {file}: {e}"))?;
    Ok(store)
}

/// Load the snapshots and serve them until `input` ends. What was loaded, and
/// any error, goes to `log`: `output` carries only protocol messages. Returns
/// the process's exit status.
pub fn run(launch: Launch, input: impl BufRead, output: impl Write, log: &mut dyn Write) -> i32 {
    // A log nobody reads is no reason to stop serving.
    let mut say = |line: String| {
        let _ = writeln!(log, "{line}");
    };
    let (snapshots, catalogs) = match names(&launch) {
        Ok(n) => n,
        Err(why) => {
            say(format!("samyama mcp: {why}"));
            return EX_USAGE;
        }
    };
    let mut graphs = Vec::new();
    // Catalogues first: they are small, and a wrong path is better said before
    // a large snapshot is read than after.
    let mut read = Vec::new();
    for (name, file) in &catalogs {
        match read_catalog(file) {
            Ok(c) => read.push((name, c)),
            Err(why) => {
                say(why);
                return EX_DATAERR;
            }
        }
    }
    for (name, file) in &snapshots {
        let store = match read_snapshot(file) {
            Ok(s) => s,
            Err(why) => {
                say(why);
                return EX_DATAERR;
            }
        };
        let catalog = read.iter().position(|(n, _)| *n == name).map(|i| read.swap_remove(i).1);
        graphs.push(Graph { name: name.clone(), store, catalog });
    }
    let graphs = match Graphs::new(launch.config.clone(), graphs) {
        Ok(g) => g,
        Err(why) => {
            say(format!("samyama mcp: {why}"));
            return EX_USAGE;
        }
    };
    for ((name, store, mode), (_, file)) in graphs.iter().zip(&snapshots) {
        let what = if name == GRAPH { file.to_string() } else { format!("{file} as {name}") };
        say(format!(
            "samyama mcp: serving {what} read-only over stdio ({} nodes, {} edges, {} tools)",
            store.node_count(),
            store.edge_count(),
            mode.as_str()
        ));
    }
    match graphs.serve_stdio(&QueryEngine::new(), input, output) {
        Ok(()) => 0,
        Err(e) => {
            say(format!("samyama mcp: {e}"));
            EX_IOERR
        }
    }
}

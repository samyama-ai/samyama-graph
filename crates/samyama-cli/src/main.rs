//! Samyama CLI — command-line interface for the Samyama Graph Database
//!
//! Uses the samyama-sdk RemoteClient to connect to a running server.

use crate::snapshot_keys::{run_snapshot_audit, run_snapshot_keys, run_snapshot_provenance};
use clap::{CommandFactory, Parser, Subcommand};
use clap_complete::Shell;
use comfy_table::{Table, ContentArrangement};
use samyama_sdk::{RemoteClient, SamyamaClient};

mod doctor;
mod eval_replay;
mod load;
mod snapshot_keys;
mod export;

#[derive(Parser)]
#[command(name = "samyama", version, about = "Samyama Graph Database CLI")]
struct Cli {
    /// Server HTTP URL
    #[arg(long, default_value = "http://localhost:8080", global = true, env = "SAMYAMA_URL")]
    url: String,

    /// Output format
    #[arg(long, default_value = "table", global = true)]
    format: OutputFormat,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Clone, clap::ValueEnum)]
enum OutputFormat {
    Table,
    Json,
    Csv,
}

#[derive(Subcommand)]
enum Commands {
    /// Execute a Cypher query
    Query {
        /// The Cypher query string
        cypher: String,

        /// Graph name
        #[arg(long, default_value = "default")]
        graph: String,

        /// Use read-only mode
        #[arg(long)]
        readonly: bool,
    },
    /// Translate a natural-language question into Cypher (NLQ)
    ///
    /// Prints the generated query. With `--execute` it is then run read-only
    /// and the results printed too. The server picks the LLM provider
    /// (`NLQ_PROVIDER`) and refuses any generated query that writes.
    Nlq {
        /// The question, in plain language
        question: String,

        /// Run the generated Cypher (read-only) and print its results
        #[arg(long)]
        execute: bool,

        /// Graph name, used with --execute
        #[arg(long, default_value = "default")]
        graph: String,
    },
    /// Get server status
    Status,
    /// Ping the server
    Ping,
    /// Start an interactive REPL
    Shell {
        /// Graph/tenant name
        #[arg(long, default_value = "default")]
        graph: String,
    },
    /// Check environment, server, memory and permissions (DX-09)
    Doctor {
        /// Data directory to test for writability
        #[arg(long, default_value = "./samyama_data", env = "SAMYAMA_DATA")]
        data_dir: std::path::PathBuf,
        /// RESP port on the server's host to test for a listener
        #[arg(long)]
        resp_port: Option<u16>,
    },
    /// Print a shell completion script to stdout
    ///
    /// Install with e.g. `samyama-cli completions bash > \
    /// /etc/bash_completion.d/samyama-cli`.
    Completions {
        /// Shell to generate for
        shell: Shell,
    },
    /// Download a published knowledge graph and load it into the server (KG-03)
    ///
    /// `samyama-cli load cricket` fetches the KG's snapshot from the release it
    /// is published on, checks its SHA-256, and imports it into the server at
    /// `--url`. It loads into an empty server and stops before downloading if
    /// the server already holds data (pass `--force` to add anyway). Run
    /// `load --list` for the KGs published as snapshots.
    Load {
        /// Which KG, e.g. cricket (see --list)
        #[arg(required_unless_present = "list", conflicts_with = "list")]
        kg: Option<String>,

        /// Print the KGs that can be loaded, then exit
        #[arg(long)]
        list: bool,

        /// Add to a server that already holds data instead of refusing
        #[arg(long)]
        force: bool,

        /// Where snapshots are fetched from, as `<base>/<release tag>/<file>`
        #[arg(long, default_value = load::DEFAULT_SOURCE, env = "SAMYAMA_KG_SOURCE")]
        source: String,
    },
    /// Download a published knowledge graph to a file, checked, without a server
    ///
    /// `samyama-cli pull cricket` fetches the same snapshot `load` does and
    /// checks the same SHA-256, then keeps it as `./cricket.sgsnap` instead of
    /// importing it. A file already there that matches is kept and nothing is
    /// downloaded; one that does not match is refused and left alone. See
    /// `load --list` for the KGs.
    Pull {
        /// Which KG, e.g. cricket (see `load --list`)
        kg: String,

        /// File to write, or a directory to write it into (default: the
        /// snapshot's own name in the current directory)
        #[arg(long, short)]
        output: Option<std::path::PathBuf>,

        /// Where snapshots are fetched from, as `<base>/<release tag>/<file>`
        #[arg(long, default_value = load::DEFAULT_SOURCE, env = "SAMYAMA_KG_SOURCE")]
        source: String,
    },
    /// Replay recorded agent episodes and check each earns its recorded reward
    ///
    /// Reads a trace file (one episode per line, as `SamyamaEnv::record` writes
    /// it), replays every episode against the snapshot and tasks in this
    /// process, and compares rewards. Exits 1 if any reward differs, an
    /// episode was recorded on another snapshot, or one cannot be replayed.
    /// No server is needed.
    EvalReplay {
        /// The `.sgsnap` the episodes ran on
        #[arg(long)]
        snapshot: std::path::PathBuf,
        /// The tasks file (JSON lines) that scored them
        #[arg(long)]
        tasks: std::path::PathBuf,
        /// The trace file: one recorded episode per line
        #[arg(long)]
        trace: std::path::PathBuf,
        /// The seed the run was drawn with. When given, each episode must have
        /// run the task `reset()` draws under this seed, in order (AI-18)
        #[arg(long)]
        seed: Option<u64>,
    },
    /// Inspect snapshot files, or export the server's graph as one
    Snapshot {
        #[command(subcommand)]
        command: SnapshotCommands,
    },
}

#[derive(Subcommand)]
enum SnapshotCommands {
    /// Save the server's graph as a .sgsnap file
    ///
    /// Agent memory (decisions, agent questions and tools, extraction
    /// telemetry) is left out unless `--include-agent-memory` is given: it can
    /// hold personal data. What was left out is reported.
    Export {
        /// The file to write; replaced only once the export is complete
        output: std::path::PathBuf,

        /// Include agent memory, for a full backup that loses nothing
        #[arg(long)]
        include_agent_memory: bool,
    },
    /// Analyze dedup keys across snapshots before a federation load
    Keys {
        /// Snapshot files, processed in this order when predicting merges
        #[arg(required = true, num_args = 1..)]
        files: Vec<std::path::PathBuf>,

        /// Restrict the report to this node label
        #[arg(long)]
        label: Option<String>,

        /// Emit a machine-readable JSON report
        #[arg(long)]
        json: bool,
    },
    /// Find properties that are present but say nothing (#1815)
    ///
    /// Reads each snapshot and reports, per label and property, the shapes
    /// that passed every structural check in a published snapshot: a key on
    /// every node and empty on all of them, a name with a handful of values
    /// across many nodes, and an `<ns>_id` field holding another namespace.
    /// Exits 1 when any snapshot has a defect; a constant value is a note and
    /// does not fail.
    Audit {
        /// Snapshot files to audit
        #[arg(required = true, num_args = 1..)]
        files: Vec<std::path::PathBuf>,

        /// Emit a machine-readable JSON report
        #[arg(long)]
        json: bool,
    },
    /// Measure how much of a snapshot traces to a source record (#1703, #1765)
    ///
    /// Counts the nodes and edges whose source file, version and retrieval
    /// date are known, on the row (`__source_uri`, `__source_version`,
    /// `__retrieved_at`) or through the `:Source` record its `source` names,
    /// and separately those whose transformation step is known too. With
    /// `--min-ratio`, exits 1 when a snapshot's traceable share of nodes or
    /// edges is below it (TRUST-04 asks for 0.99).
    Provenance {
        /// Snapshot files to measure
        #[arg(required = true, num_args = 1..)]
        files: Vec<std::path::PathBuf>,

        /// Fail when a snapshot's traceable ratio is below this (0.0 to 1.0)
        #[arg(long)]
        min_ratio: Option<f64>,

        /// Emit a machine-readable JSON report
        #[arg(long)]
        json: bool,
    },
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let json_errors = matches!(&cli.format, OutputFormat::Json)
        || matches!(
            &cli.command,
            Commands::Snapshot {
                command: SnapshotCommands::Keys { json: true, .. }
                    | SnapshotCommands::Audit { json: true, .. }
                    | SnapshotCommands::Provenance { json: true, .. }
            }
        );
    let client = RemoteClient::new(&cli.url);

    let result = match cli.command {
        Commands::Query { cypher, graph, readonly } => {
            run_query(&client, &graph, &cypher, readonly, &cli.format).await
        }
        Commands::Nlq { question, execute, graph } => {
            run_nlq(&client, &graph, &question, execute, &cli.format).await
        }
        Commands::Status => run_status(&client, &cli.format).await,
        Commands::Ping => run_ping(&client, &cli.format).await,
        Commands::Shell { graph } => run_shell(&client, &graph, &cli.format).await,
        Commands::Doctor { data_dir, resp_port } => {
            // `doctor` reports its findings and exits on its own code: an
            // unreachable server is a finding, not a CLI error, and routing it
            // through the error path below would print it twice and lose the
            // checks that did run.
            let code = run_doctor(&client, &cli.url, &data_dir, resp_port, &cli.format).await;
            std::process::exit(code);
        }
        Commands::Completions { shell } => {
            let mut cmd = Cli::command();
            // `CARGO_BIN_NAME`, not `cmd.get_name()`. The clap command is named
            // "samyama" while the installed binary is `samyama-cli`, so
            // generating for the command name emits `complete ... samyama` --
            // a completion script that binds to a name the user does not type
            // and therefore never fires. It looks shipped and does nothing,
            // which is worse than not shipping it.
            let name = option_env!("CARGO_BIN_NAME").unwrap_or("samyama-cli");
            clap_complete::generate(shell, &mut cmd, name, &mut std::io::stdout());
            Ok(())
        }
        Commands::Load {
            kg,
            list,
            force,
            source,
        } => {
            let json = matches!(&cli.format, OutputFormat::Json);
            if list {
                load::run_list(json)
            } else {
                // `kg` is present whenever `--list` is not (clap enforces it).
                load::run_load(
                    kg.as_deref().unwrap_or_default(),
                    &cli.url,
                    &source,
                    force,
                    json,
                )
                .await
            }
        }
        Commands::Pull { kg, output, source } => {
            let json = matches!(&cli.format, OutputFormat::Json);
            load::run_pull(&kg, output.as_deref(), &cli.url, &source, json).await
        }
        Commands::EvalReplay {
            snapshot,
            tasks,
            trace,
            seed,
        } => {
            // Like `doctor`, it reports per episode and exits on its own code:
            // a reward that differs is a finding, not a CLI error.
            let json = matches!(&cli.format, OutputFormat::Json);
            let code = eval_replay::run_eval_replay(&snapshot, &tasks, &trace, seed, json);
            std::process::exit(code);
        }
        Commands::Snapshot { command } => match command {
            SnapshotCommands::Export { output, include_agent_memory } => export::run_export(
                &cli.url,
                &output,
                include_agent_memory,
                matches!(&cli.format, OutputFormat::Json),
            )
            .await
            .map_err(|e| e.into()),
            SnapshotCommands::Keys { files, label, json } => {
                run_snapshot_keys(
                    &files,
                    label.as_deref(),
                    json || matches!(&cli.format, OutputFormat::Json),
                )
            }
            SnapshotCommands::Audit { files, json } => {
                run_snapshot_audit(&files, json || matches!(&cli.format, OutputFormat::Json))
            }
            SnapshotCommands::Provenance { files, min_ratio, json } => run_snapshot_provenance(
                &files,
                min_ratio,
                json || matches!(&cli.format, OutputFormat::Json),
            ),
        },
    };

    if let Err(e) = result {
        // API-14 asks for `--json` output *everywhere*. An error printed as
        // prose while the caller asked for JSON is the case that breaks a
        // script, because the failure is exactly when it is parsing output.
        if json_errors {
            let body = serde_json::json!({"error": e.to_string()});
            eprintln!("{}", serde_json::to_string_pretty(&body)
                .unwrap_or_else(|_| format!("{{\"error\": \"{e}\"}}")));
        } else {
            eprintln!("Error: {}", e);
        }
        std::process::exit(1);
    }
}

async fn run_query(
    client: &RemoteClient,
    graph: &str,
    cypher: &str,
    readonly: bool,
    format: &OutputFormat,
) -> Result<(), Box<dyn std::error::Error>> {
    let result = if readonly {
        client.query_readonly(graph, cypher).await?
    } else {
        client.query(graph, cypher).await?
    };

    match format {
        OutputFormat::Json => {
            println!("{}", serde_json::to_string_pretty(&result)?);
        }
        OutputFormat::Csv => {
            if !result.columns.is_empty() {
                println!("{}", result.columns.join(","));
                for row in &result.records {
                    let cells: Vec<String> = row.iter().map(|v| format_csv_value(v)).collect();
                    println!("{}", cells.join(","));
                }
            }
        }
        OutputFormat::Table => {
            if result.columns.is_empty() {
                println!("(no results)");
                return Ok(());
            }

            let mut table = Table::new();
            table.set_content_arrangement(ContentArrangement::Dynamic);
            table.set_header(&result.columns);

            for row in &result.records {
                let cells: Vec<String> = row.iter().map(|v| format_table_value(v)).collect();
                table.add_row(cells);
            }

            println!("{}", table);
            println!("{} row(s)", result.records.len());
        }
    }

    Ok(())
}

async fn run_nlq(
    client: &RemoteClient,
    graph: &str,
    question: &str,
    execute: bool,
    format: &OutputFormat,
) -> Result<(), Box<dyn std::error::Error>> {
    let cypher = client.nlq(question).await?;

    match format {
        // One JSON document, not the Cypher followed by a second document for
        // the results: a script parsing stdout gets exactly one value.
        OutputFormat::Json => {
            let mut out = serde_json::json!({ "question": question, "cypher": cypher });
            if execute {
                let result = client.query_readonly(graph, &cypher).await?;
                out["result"] = serde_json::to_value(&result)?;
            }
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        _ => {
            if execute {
                // The query goes to stderr so that the results on stdout stay
                // valid CSV (or a clean table) for whatever reads them.
                eprintln!("Cypher: {}", cypher);
                run_query(client, graph, &cypher, true, format).await?;
            } else {
                println!("{}", cypher);
            }
        }
    }

    Ok(())
}

async fn run_status(
    client: &RemoteClient,
    format: &OutputFormat,
) -> Result<(), Box<dyn std::error::Error>> {
    let status = client.status().await?;

    match format {
        OutputFormat::Json => {
            println!("{}", serde_json::to_string_pretty(&status)?);
        }
        _ => {
            println!("Status:  {}", status.status);
            println!("Version: {}", status.version);
            println!("Nodes:   {}", status.storage.nodes);
            println!("Edges:   {}", status.storage.edges);
        }
    }

    Ok(())
}

async fn run_ping(
    client: &RemoteClient,
    format: &OutputFormat,
) -> Result<(), Box<dyn std::error::Error>> {
    let result = client.ping().await?;
    // `ping` used to print its reply as bare text whatever `--format` said,
    // so `--format json` produced output no JSON parser could read. It was the
    // only subcommand that ignored the flag.
    match format {
        OutputFormat::Json => println!("{}",
            serde_json::to_string_pretty(&serde_json::json!({"ping": result}))?),
        _ => println!("{}", result),
    }
    Ok(())
}

/// Words the shell can complete: the Cypher a beginner reaches for first, and the
/// shell's own commands. Schema-aware completion — labels, relationship types and
/// property keys from the connected graph — needs a round trip and is deliberately not
/// here yet; this is the half that works offline and on an empty graph.
const COMPLETIONS: &[&str] = &[
    ":help", ":status", ":ping", ":quit", ":exit",
    "MATCH", "OPTIONAL MATCH", "WHERE", "RETURN", "CREATE", "MERGE", "DELETE",
    "DETACH DELETE", "SET", "REMOVE", "WITH", "UNWIND", "ORDER BY", "SKIP", "LIMIT",
    "UNION", "CALL", "YIELD", "FOREACH", "EXPLAIN", "PROFILE",
    "count(", "collect(", "avg(", "sum(", "min(", "max(", "DISTINCT",
];

/// Completion and hinting for the shell. `rustyline` wants one type that implements
/// the whole family, so the derive brings in the traits this does not customise.
#[derive(rustyline::Helper, rustyline::Hinter, rustyline::Validator, rustyline::Highlighter)]
struct ShellHelper;

impl rustyline::completion::Completer for ShellHelper {
    type Candidate = String;

    fn complete(
        &self,
        line: &str,
        pos: usize,
        _ctx: &rustyline::Context<'_>,
    ) -> rustyline::Result<(usize, Vec<String>)> {
        // Complete the word under the cursor, not the whole line: `MATCH (n) RET<tab>`
        // should offer RETURN without discarding what precedes it.
        let start = line[..pos].rfind(|c: char| c.is_whitespace() || c == '(')
            .map(|i| i + 1).unwrap_or(0);
        let word = &line[start..pos];
        if word.is_empty() {
            return Ok((start, Vec::new()));
        }
        let upper = word.to_uppercase();
        let hits = COMPLETIONS.iter()
            .filter(|c| c.to_uppercase().starts_with(&upper))
            .map(|c| c.to_string())
            .collect();
        Ok((start, hits))
    }
}

/// Where history lives. `~/.samyama_history`, as #1058 asked; falls back to the
/// working directory when there is no home, rather than losing history silently.
fn history_path() -> std::path::PathBuf {
    dirs::home_dir().unwrap_or_else(|| std::path::PathBuf::from("."))
        .join(".samyama_history")
}

async fn run_shell(
    client: &RemoteClient,
    graph: &str,
    format: &OutputFormat,
) -> Result<(), Box<dyn std::error::Error>> {
    println!("Samyama Interactive Shell (graph: {})", graph);
    println!("Type Cypher queries, or :help for commands. :quit to exit.");
    println!("History is kept in {}; Tab completes.\n", history_path().display());

    // The editor owns the terminal, so a non-tty (a pipe, a test, CI) has to keep
    // working: rustyline returns an error at construction there, and the loop falls
    // back to plain reads rather than refusing to run.
    let config = rustyline::Config::builder()
        .history_ignore_space(true)
        .max_history_size(10_000)?
        .completion_type(rustyline::CompletionType::List)
        .build();
    let mut editor = rustyline::Editor::<ShellHelper, rustyline::history::FileHistory>::with_config(config).ok();
    if let Some(ed) = editor.as_mut() {
        ed.set_helper(Some(ShellHelper));
        let _ = ed.load_history(&history_path());
    }
    let stdin = std::io::stdin();
    let mut line = String::new();

    loop {
        let input = match editor.as_mut() {
            Some(ed) => match ed.readline("samyama> ") {
                Ok(l) => l,
                // Ctrl-C clears the line and carries on; Ctrl-D ends the session.
                Err(rustyline::error::ReadlineError::Interrupted) => continue,
                Err(rustyline::error::ReadlineError::Eof) => break,
                Err(e) => return Err(Box::new(e)),
            },
            None => {
                eprint!("samyama> ");
                line.clear();
                if stdin.read_line(&mut line)? == 0 {
                    break; // EOF
                }
                line.clone()
            }
        };

        let trimmed = input.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(ed) = editor.as_mut() {
            let _ = ed.add_history_entry(trimmed);
        }

        match trimmed {
            ":quit" | ":exit" | ":q" => break,
            ":help" | ":h" => {
                println!("Commands:");
                println!("  :status   — Show server status");
                println!("  :ping     — Ping server");
                println!("  :quit     — Exit shell");
                println!("  <cypher>  — Execute a Cypher query");
                println!();
                println!("Up/down walk history, Tab completes, ctrl-a/ctrl-e/ctrl-w edit,");
                println!("ctrl-c clears the line and ctrl-d exits.");
            }
            ":status" => {
                if let Err(e) = run_status(client, format).await {
                    eprintln!("Error: {}", e);
                }
            }
            ":ping" => {
                if let Err(e) = run_ping(client, format).await {
                    eprintln!("Error: {}", e);
                }
            }
            cypher => {
                if let Err(e) = run_query(client, graph, cypher, false, format).await {
                    eprintln!("Error: {}", e);
                }
            }
        }
    }

    if let Some(ed) = editor.as_mut() {
        // Best effort: a shell that cannot write history should still exit cleanly.
        let _ = ed.save_history(&history_path());
    }
    println!("Bye!");
    Ok(())
}

fn format_table_value(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => "null".to_string(),
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Object(map) => {
            // If it looks like a node/edge, show a compact representation
            if let Some(id) = map.get("id") {
                if let Some(labels) = map.get("labels") {
                    return format!("({}:{})", id, labels);
                }
                if let Some(t) = map.get("type") {
                    return format!("[{}:{}]", id, t);
                }
            }
            serde_json::to_string(v).unwrap_or_default()
        }
        serde_json::Value::Array(_) => serde_json::to_string(v).unwrap_or_default(),
    }
}

fn format_csv_value(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => "".to_string(),
        serde_json::Value::String(s) => {
            if s.contains(',') || s.contains('"') || s.contains('\n') {
                format!("\"{}\"", s.replace('"', "\"\""))
            } else {
                s.clone()
            }
        }
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::Bool(b) => b.to_string(),
        _ => {
            let json = serde_json::to_string(v).unwrap_or_default();
            format!("\"{}\"", json.replace('"', "\"\""))
        }
    }
}

/// Time `RETURN 1` round trips. The first is not counted: it pays for the
/// connection and the parse, which is not what is being measured.
async fn probe_latency(client: &RemoteClient) -> Result<Vec<std::time::Duration>, String> {
    let mut samples = Vec::with_capacity(doctor::PROBES);
    for i in 0..=doctor::PROBES {
        let start = std::time::Instant::now();
        client.query_readonly("default", "RETURN 1").await.map_err(|e| e.to_string())?;
        if i > 0 {
            samples.push(start.elapsed());
        }
    }
    Ok(samples)
}

/// Run the doctor checks and print them. Returns the process exit code.
async fn run_doctor(
    client: &RemoteClient,
    url: &str,
    data_dir: &std::path::Path,
    resp_port: Option<u16>,
    format: &OutputFormat,
) -> i32 {
    let mut checks = doctor::local_checks(url, data_dir);
    let get = |path| async move { client.get_raw(path).await.map_err(|e| e.to_string()) };
    // A server that wants a credential answers every endpoint the same way, and
    // that is one finding, not five: it is up, and nothing else was observed.
    let status_raw = get("/api/status").await;
    if let Some(code) = doctor::wants_credential(&status_raw) {
        checks.extend(doctor::credential_required(code));
        checks.push(doctor::check_resp_port(url, resp_port));
        return print_doctor(doctor::report(checks), format);
    }
    // The server's own version, or the error that came back instead. Both are
    // findings; neither aborts the local checks, which is the point of running
    // `doctor` when the server is the thing that is broken.
    let status = client
        .status()
        .await
        .map(|s| s.version)
        .map_err(|e| e.to_string());
    let reachable = status.is_ok();
    checks.extend(doctor::server_checks(status, env!("CARGO_PKG_VERSION")));
    if reachable {
        checks.push(doctor::check_persistence(&status_raw));
        checks.push(doctor::check_server_memory(&get("/api/memory").await, doctor::local_ram_mib(url)));
        checks.push(doctor::check_metrics(&get("/metrics").await));
        checks.push(doctor::check_latency(probe_latency(client).await));
    } else {
        checks.extend(doctor::server_only_skipped());
    }
    checks.push(doctor::check_resp_port(url, resp_port));
    print_doctor(doctor::report(checks), format)
}

/// Print a doctor report in the chosen format. Returns the process exit code.
fn print_doctor(report: doctor::Report, format: &OutputFormat) -> i32 {
    match format {
        OutputFormat::Json => {
            match serde_json::to_string_pretty(&report) {
                Ok(j) => println!("{j}"),
                Err(e) => {
                    eprintln!("{{\"error\": \"could not serialise report: {e}\"}}");
                    return 1;
                }
            }
        }
        _ => {
            for c in &report.checks {
                println!("  {:<7} {:<18} {}", c.verdict.to_string(), c.name, c.detail);
            }
            println!(
                "\n{} check(s): {} failed, {} warned, {} skipped",
                report.checks.len(), report.failed, report.warned, report.skipped
            );
        }
    }
    report.exit_code()
}

#[cfg(test)]
mod cli_tests {
    use super::*;

    #[test]
    fn the_argument_parser_is_internally_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn completions_bind_to_the_installed_binary_name() {
        // The clap command is named "samyama" while the binary is
        // `samyama-cli`. Generating for the command name produced
        // `complete ... samyama`, which binds to a name nobody types: the
        // script installs, reports success, and never fires. Assert on the
        // name the shell will actually match against.
        let bin = option_env!("CARGO_BIN_NAME").unwrap_or("samyama-cli");
        for shell in [Shell::Bash, Shell::Zsh, Shell::Fish] {
            let mut out = Vec::new();
            clap_complete::generate(shell, &mut Cli::command(), bin, &mut out);
            let script = String::from_utf8(out).expect("completion script is not UTF-8");
            assert!(!script.is_empty(), "{shell} produced an empty script");
            assert!(script.contains(bin), "{shell} script never mentions `{bin}`");
        }
    }

    #[test]
    fn nlq_takes_a_question_and_defaults_to_translate_only() {
        let cli = Cli::try_parse_from(["samyama", "nlq", "Who knows Alice?"]).expect("parse");
        match cli.command {
            Commands::Nlq { question, execute, graph } => {
                assert_eq!(question, "Who knows Alice?");
                // Running generated Cypher is opt-in.
                assert!(!execute);
                assert_eq!(graph, "default");
            }
            _ => panic!("parsed as a different subcommand"),
        }
    }

    #[test]
    fn nlq_accepts_execute_and_graph() {
        let cli = Cli::try_parse_from([
            "samyama", "--format", "json", "nlq", "--execute", "--graph", "social", "top people",
        ])
        .expect("parse");
        assert!(matches!(cli.format, OutputFormat::Json));
        match cli.command {
            Commands::Nlq { question, execute, graph } => {
                assert_eq!(question, "top people");
                assert!(execute);
                assert_eq!(graph, "social");
            }
            _ => panic!("parsed as a different subcommand"),
        }
    }

    #[test]
    fn nlq_requires_a_question() {
        assert!(Cli::try_parse_from(["samyama", "nlq"]).is_err());
    }

    #[test]
    fn load_takes_a_kg_or_list_but_not_both() {
        let cli = Cli::try_parse_from(["samyama", "load", "cricket"]).expect("parse");
        match cli.command {
            Commands::Load {
                kg,
                list,
                force,
                source,
            } => {
                assert_eq!(kg.as_deref(), Some("cricket"));
                assert!(!list);
                // Adding to a graph that holds data is opt-in.
                assert!(!force);
                assert_eq!(source, load::DEFAULT_SOURCE);
            }
            _ => panic!("parsed as a different subcommand"),
        }
        assert!(Cli::try_parse_from(["samyama", "load", "--list"]).is_ok());
        assert!(
            Cli::try_parse_from(["samyama", "load"]).is_err(),
            "no KG and no --list"
        );
        assert!(
            Cli::try_parse_from(["samyama", "load", "cricket", "--list"]).is_err(),
            "a KG and --list together"
        );
    }

    #[test]
    fn pull_takes_a_kg_and_an_optional_output() {
        let cli = Cli::try_parse_from(["samyama", "pull", "cricket"]).expect("parse");
        match cli.command {
            Commands::Pull { kg, output, source } => {
                assert_eq!(kg, "cricket");
                assert!(output.is_none());
                assert_eq!(source, load::DEFAULT_SOURCE);
            }
            _ => panic!("parsed as a different subcommand"),
        }
        let cli =
            Cli::try_parse_from(["samyama", "pull", "imdb", "-o", "/data/kgs"]).expect("parse");
        match cli.command {
            Commands::Pull { output, .. } => {
                assert_eq!(output.as_deref(), Some(std::path::Path::new("/data/kgs")));
            }
            _ => panic!("parsed as a different subcommand"),
        }
        assert!(Cli::try_parse_from(["samyama", "pull"]).is_err(), "no KG");
    }

    #[test]
    fn every_subcommand_is_reachable_by_name() {
        // A subcommand that exists in the enum but is not registered would be
        // invisible; `doctor` and `completions` are the new ones and the two
        // this test was written for.
        let names: Vec<String> = Cli::command()
            .get_subcommands()
            .map(|c| c.get_name().to_string())
            .collect();
        for want in [
            "query",
            "nlq",
            "status",
            "ping",
            "shell",
            "doctor",
            "completions",
            "load",
            "pull",
        ] {
            assert!(names.iter().any(|n| n == want), "missing subcommand `{want}` in {names:?}");
        }
    }
}

#[cfg(test)]
mod shell_completion_tests {
    use super::*;
    use rustyline::completion::Completer;
    use rustyline::history::DefaultHistory;

    fn complete(line: &str) -> (usize, Vec<String>) {
        let h = rustyline::history::MemHistory::new();
        let ctx = rustyline::Context::new(&h);
        let _ = std::marker::PhantomData::<DefaultHistory>;
        ShellHelper.complete(line, line.len(), &ctx).unwrap()
    }

    #[test]
    fn completes_a_shell_command() {
        let (start, hits) = complete(":qu");
        assert_eq!(start, 0);
        assert!(hits.contains(&":quit".to_string()), "{hits:?}");
    }

    #[test]
    fn completes_the_word_under_the_cursor_not_the_line() {
        // The prefix must survive: offering RETURN should not propose replacing
        // everything typed so far, which is what a start offset of 0 would mean.
        let line = "MATCH (n) RET";
        let (start, hits) = complete(line);
        assert_eq!(&line[start..], "RET");
        assert!(hits.contains(&"RETURN".to_string()), "{hits:?}");
    }

    #[test]
    fn completion_is_case_insensitive_and_opens_after_a_paren() {
        assert!(complete("mat").1.contains(&"MATCH".to_string()));
        // `count(` is a candidate, so a word starting after `(` must be seen as a word.
        let (start, hits) = complete("RETURN count(n) , col");
        assert_eq!(start, "RETURN count(n) , ".len());
        assert!(hits.contains(&"collect(".to_string()), "{hits:?}");
    }

    #[test]
    fn an_empty_word_offers_nothing() {
        // Tab on an empty prompt should not dump the whole keyword list.
        assert!(complete("MATCH ").1.is_empty());
    }
}

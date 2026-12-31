// The shipped allocator (ADR-038): mimalloc unless built with --no-default-features.
#[global_allocator]
static GLOBAL: samyama::allocator::Shipped = samyama::allocator::SHIPPED;

use samyama::{GraphStore, NodeId, PropertyValue, QueryEngine, RespServer, ServerConfig};
use samyama::http::HttpServer;
use samyama::persistence::{AutoEmbedConfig, LLMProvider};
use samyama::embed::EmbedPipeline;
use std::sync::Arc;
use tokio::sync::RwLock;
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader};

/// `samyama healthcheck [--url U] [--timeout S] [--token T]`: exit 0 when the
/// server at `U` is healthy, 1 when it is not, 64 on arguments it cannot use
/// (#2202). One line on stdout says why. See `samyama::healthcheck`.
async fn cmd_healthcheck(argv: &[String]) -> i32 {
    use samyama::healthcheck::{check, parse_args, EXIT_USAGE};
    let args = match parse_args(&argv[2..], |k| std::env::var(k).ok()) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("samyama healthcheck: {e}
usage: samyama healthcheck [--url <url>] [--timeout <seconds>] [--token <token>]");
            return EXIT_USAGE;
        }
    };
    let (code, why) = check(&args).await;
    println!("{why}");
    code
}

/// `samyama estimate-memory` — version-pinned graph memory sizing estimator (#2524).
///
/// Accepts parametric graph shape flags (`--nodes N --edges E ...`) or probes an
/// unloaded `.sgsnap` header and sample stream (`--snapshot path.sgsnap`).
fn cmd_estimate_memory(argv: &[String]) -> i32 {
    use samyama::memory_estimator::{
        estimate, probe_snapshot_file, MemoryEstimateInput, VectorDtype,
    };
    use samyama::persistence::budget::RuntimeProfile;
    use std::str::FromStr;

    const USAGE: &str = "\
usage: samyama estimate-memory --nodes <N> --edges <E> [options]\n       \
       samyama estimate-memory --snapshot <path.sgsnap> [options]\n\
options:\n  \
  --avg-props-per-node <F>   average non-vector properties per node (default: 2.0)\n  \
  --avg-string-bytes <F>     average UTF-8 bytes per string property (default: 24.0)\n  \
  --string-prop-ratio <F>    fraction of properties that are strings 0..1 (default: 0.5)\n  \
  --vector-count <N>         vectors indexed in HNSW (default: 0)\n  \
  --vector-dim <D>           vector dimensions (default: 0)\n  \
  --vector-dtype <T>         f32 | fp16 | int8 (default: f32)\n  \
  --vector-property          also count PropertyValue::Vector stored on nodes\n  \
  --btree-indexes <K>        B-tree / unique-constraint indexed properties (default: 0)\n  \
  --hierarchies <H>          OEH hierarchy index count (default: 0)\n  \
  --edge-types <T>           distinct relationship types (default: 4)\n  \
  --profile <P>              server | workstation | edge | micro (default: server)\n  \
  --include-rocksdb          include RocksDB memtable + block-cache ceiling\n  \
  --reserved                 assume reserve_nodes/reserve_edges pre-allocation\n  \
  --sample-nodes <S>         records to sample with --snapshot (default: 4096)\n  \
  --json                     emit JSON only";

    let mut input = MemoryEstimateInput::default();
    let mut nodes_set = false;
    let mut edges_set = false;
    let mut snapshot_path: Option<String> = None;
    let mut sample_nodes: usize = 4096;
    let mut json_only = false;

    let mut i = 2usize;
    while i < argv.len() {
        let arg = argv[i].as_str();
        let next_val = |i: &mut usize, flag: &str| -> Result<String, i32> {
            *i += 1;
            match argv.get(*i) {
                Some(v) => Ok(v.clone()),
                None => {
                    eprintln!("estimate-memory: {flag} requires a value\n{USAGE}");
                    Err(64)
                }
            }
        };
        match arg {
            "--help" | "-h" => {
                println!("{USAGE}");
                return 0;
            }
            "--json" => json_only = true,
            "--include-rocksdb" => input.include_rocksdb_budget = true,
            "--reserved" => input.reserved_capacity = true,
            "--vector-property" => input.vector_stored_as_property = true,
            "--snapshot" => match next_val(&mut i, arg) {
                Ok(v) => snapshot_path = Some(v),
                Err(c) => return c,
            },
            "--sample-nodes" => match next_val(&mut i, arg) {
                Ok(v) => match v.parse::<usize>() {
                    Ok(n) if n > 0 => sample_nodes = n,
                    _ => {
                        eprintln!("estimate-memory: invalid --sample-nodes {v:?}");
                        return 64;
                    }
                },
                Err(c) => return c,
            },
            "--nodes" => match next_val(&mut i, arg) {
                Ok(v) => match v.replace('_', "").parse::<u64>() {
                    Ok(n) => {
                        input.nodes = n;
                        nodes_set = true;
                    }
                    Err(_) => {
                        eprintln!("estimate-memory: invalid --nodes {v:?}");
                        return 64;
                    }
                },
                Err(c) => return c,
            },
            "--edges" => match next_val(&mut i, arg) {
                Ok(v) => match v.replace('_', "").parse::<u64>() {
                    Ok(n) => {
                        input.edges = n;
                        edges_set = true;
                    }
                    Err(_) => {
                        eprintln!("estimate-memory: invalid --edges {v:?}");
                        return 64;
                    }
                },
                Err(c) => return c,
            },
            "--avg-props-per-node" => match next_val(&mut i, arg) {
                Ok(v) => match v.parse::<f64>() {
                    Ok(x) if x.is_finite() && x >= 0.0 => input.avg_props_per_node = x,
                    _ => {
                        eprintln!("estimate-memory: invalid --avg-props-per-node {v:?}");
                        return 64;
                    }
                },
                Err(c) => return c,
            },
            "--avg-string-bytes" => match next_val(&mut i, arg) {
                Ok(v) => match v.parse::<f64>() {
                    Ok(x) if x.is_finite() && x >= 0.0 => input.avg_string_bytes = x,
                    _ => {
                        eprintln!("estimate-memory: invalid --avg-string-bytes {v:?}");
                        return 64;
                    }
                },
                Err(c) => return c,
            },
            "--string-prop-ratio" => match next_val(&mut i, arg) {
                Ok(v) => match v.parse::<f64>() {
                    Ok(x) if x.is_finite() && (0.0..=1.0).contains(&x) => {
                        input.string_prop_ratio = x
                    }
                    _ => {
                        eprintln!("estimate-memory: --string-prop-ratio must be in 0.0..=1.0");
                        return 64;
                    }
                },
                Err(c) => return c,
            },
            "--vector-count" => match next_val(&mut i, arg) {
                Ok(v) => match v.replace('_', "").parse::<u64>() {
                    Ok(n) => input.vector_count = n,
                    Err(_) => {
                        eprintln!("estimate-memory: invalid --vector-count {v:?}");
                        return 64;
                    }
                },
                Err(c) => return c,
            },
            "--vector-dim" => match next_val(&mut i, arg) {
                Ok(v) => match v.parse::<u32>() {
                    Ok(n) => input.vector_dim = n,
                    Err(_) => {
                        eprintln!("estimate-memory: invalid --vector-dim {v:?}");
                        return 64;
                    }
                },
                Err(c) => return c,
            },
            "--vector-dtype" => match next_val(&mut i, arg) {
                Ok(v) => match VectorDtype::from_str(&v) {
                    Ok(dt) => input.vector_dtype = dt,
                    Err(e) => {
                        eprintln!("estimate-memory: {e}");
                        return 64;
                    }
                },
                Err(c) => return c,
            },
            "--btree-indexes" => match next_val(&mut i, arg) {
                Ok(v) => match v.parse::<u32>() {
                    Ok(n) => input.btree_indexed_props = n,
                    Err(_) => {
                        eprintln!("estimate-memory: invalid --btree-indexes {v:?}");
                        return 64;
                    }
                },
                Err(c) => return c,
            },
            "--hierarchies" => match next_val(&mut i, arg) {
                Ok(v) => match v.parse::<u32>() {
                    Ok(n) => input.hierarchy_count = n,
                    Err(_) => {
                        eprintln!("estimate-memory: invalid --hierarchies {v:?}");
                        return 64;
                    }
                },
                Err(c) => return c,
            },
            "--edge-types" => match next_val(&mut i, arg) {
                Ok(v) => match v.parse::<u32>() {
                    Ok(n) if n > 0 => input.edge_types_count = n,
                    _ => {
                        eprintln!("estimate-memory: invalid --edge-types {v:?}");
                        return 64;
                    }
                },
                Err(c) => return c,
            },
            "--profile" => match next_val(&mut i, arg) {
                Ok(v) => match RuntimeProfile::from_str(&v) {
                    Ok(p) => input.profile = p,
                    Err(e) => {
                        eprintln!("estimate-memory: {e}");
                        return 64;
                    }
                },
                Err(c) => return c,
            },
            other => {
                eprintln!("estimate-memory: unknown option {other:?}\n{USAGE}");
                return 64;
            }
        }
        i += 1;
    }

    if let Some(path) = snapshot_path {
        if nodes_set || edges_set {
            eprintln!("estimate-memory: --snapshot cannot be combined with --nodes/--edges");
            return 64;
        }
        let summary = match probe_snapshot_file(
            &path,
            sample_nodes,
            input.profile,
            input.include_rocksdb_budget,
        ) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("estimate-memory: could not probe {path}: {e}");
                return 66;
            }
        };
        if json_only {
            println!("{}", serde_json::to_string_pretty(&summary.estimate).unwrap());
        } else {
            print!("{}", summary.estimate.render_text());
            println!(
                "  Probed snapshot:        {path} (v{}, sampled {} nodes, {} edges)",
                summary.version, summary.sampled_nodes, summary.sampled_edges
            );
            println!("{}", serde_json::to_string(&summary.estimate).unwrap());
        }
        return 0;
    }

    if !nodes_set && !edges_set {
        eprintln!("{USAGE}");
        return 64;
    }

    let est = estimate(&input);
    if json_only {
        println!("{}", serde_json::to_string_pretty(&est).unwrap());
    } else {
        print!("{}", est.render_text());
        println!("{}", serde_json::to_string(&est).unwrap());
    }
    0
}

fn main() {
    let argv: Vec<String> = std::env::args().collect();
    // `--sandbox` (#2218) confines the process before the async runtime
    // exists: Landlock binds the calling thread and the threads created after
    // it, so the Tokio workers have to be created after it, not before. That
    // is why this is not `#[tokio::main]`. Server mode only: a subcommand is
    // a bare word, and the server's arguments are all flags.
    let server_mode = argv.get(1).is_none_or(|a| a.starts_with("--"));
    let sandboxed = if server_mode && argv.iter().any(|a| a == "--sandbox") {
        let env = |k: &str| std::env::var(k).ok();
        let outcome = match samyama::sandbox::incompatible(env) {
            Some(why) => Err(why),
            None => samyama::sandbox::plan(&argv, env).and_then(|p| samyama::sandbox::apply(&p)),
        };
        match outcome {
            Ok(applied) => Some(applied),
            Err(e) => {
                eprintln!("FATAL: {e}");
                std::process::exit(2);
            }
        }
    } else {
        None
    };
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build the async runtime")
        .block_on(async_main(argv, sandboxed));
}

async fn async_main(argv: Vec<String>, sandboxed: Option<samyama::sandbox::Applied>) {
    // Before the logger: over stdio, stdout *is* the MCP channel, and text
    // logs go to stdout. One log line there would be a malformed message to
    // the client. With no subscriber installed, tracing writes nothing.
    if argv.get(1).map(String::as_str) == Some("mcp") {
        std::process::exit(cmd_mcp(&argv));
    }
    match samyama::logging::LogFormat::from_args_and_env(&argv) {
        Ok(format) => samyama::logging::init(format),
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    }
    // `FAILPOINTS` (#1652): a server built with the `failpoints` feature arms
    // the points it names before it opens any storage, so a fault can be
    // injected into a running server from outside. A spec it cannot read is
    // fatal rather than ignored: a fault run that starts unarmed tests nothing.
    // Without the feature there are no points and the variable means nothing.
    #[cfg(feature = "failpoints")]
    if let Ok(spec) = std::env::var("FAILPOINTS") {
        match samyama::failpoints::arm(&spec) {
            Ok(armed) if !armed.is_empty() => {
                tracing::warn!(failpoints = %armed.join(";"), "FAILPOINTS armed: this server injects faults");
            }
            Ok(_) => {}
            Err(e) => {
                eprintln!("FATAL: {e}");
                std::process::exit(2);
            }
        }
    }
    // Reported through the logger once it exists, so it is JSON in JSON mode.
    if let Some(a) = &sandboxed {
        tracing::info!(
            landlock = a.landlock,
            denied_syscalls = a.denied_syscalls,
            "sandbox in force: filesystem limited to the configured paths, programs cannot be started"
        );
    }

    // Subcommands are handled before the demo and the server, so `verify` is a
    // tool that exits with a status rather than a database that starts up.
    match argv.get(1).map(|s| s.as_str()) {
        Some("verify") => std::process::exit(cmd_verify(&argv)),
        Some("catalog-build") => std::process::exit(cmd_catalog_build(&argv)),
        Some("eval-gen") => std::process::exit(cmd_eval_gen(&argv)),
        Some("catalog-gate") => std::process::exit(cmd_catalog_gate(&argv)),
        Some("auth-token") => std::process::exit(cmd_auth_token(&argv)),
        Some("snapshot-key") => std::process::exit(cmd_snapshot_key()),
        Some("snapshot-keygen") => std::process::exit(cmd_snapshot_keygen(&argv)),
        Some("snapshot-encrypt") => std::process::exit(cmd_snapshot_encrypt(&argv)),
        Some("snapshot-decrypt") => std::process::exit(cmd_snapshot_decrypt(&argv)),
        Some("grant-key") => std::process::exit(cmd_grant_key()),
        Some("grant-attenuate") => std::process::exit(cmd_grant_attenuate(&argv)),
        Some("schema") => std::process::exit(cmd_schema(&argv)),
        Some("auth-user") => std::process::exit(cmd_auth_user(&argv)),
        Some("pii-scan") => std::process::exit(cmd_pii_scan(&argv)),
        Some("queries") => std::process::exit(cmd_queries(&argv)),
        Some("snapshot-read-only") => std::process::exit(cmd_snapshot_read_only(&argv)),
        Some("snapshot-icons") => std::process::exit(cmd_snapshot_icons(&argv)),
        Some("snapshot-catalog") => std::process::exit(cmd_snapshot_catalog(&argv)),
        Some("results-build") => std::process::exit(cmd_results_build(&argv)),
        Some("convert") => std::process::exit(cmd_convert(&argv)),
        Some("import") => std::process::exit(cmd_import(&argv)),
        Some("estimate-memory") => std::process::exit(cmd_estimate_memory(&argv)),
        Some("healthcheck") => std::process::exit(cmd_healthcheck(&argv).await),
        _ => {}
    }

    // The runtime profile and RocksDB budget (#2374), resolved before anything
    // else runs so a bad value stops the process at once, with status 2 like
    // the other usage errors, rather than after the demos have printed.
    let budget = match samyama::persistence::budget::resolve(&argv, |k| std::env::var(k).ok()) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("FATAL: {e}");
            std::process::exit(2);
        }
    };

    println!("Samyama Graph Database v{}", samyama::version());
    println!("==========================================");
    println!();

    // Not when serving a snapshot (#1679): each demo builds a graph of its
    // own, and on a 512 MB device the memory a run measures should be what
    // serving costs.
    if !argv.iter().any(|a| a == "--serve-snapshot") {
        demo_property_graph();
        demo_cypher_queries();
    }

    println!("\n=== Starting RESP Server ===");
    println!("Connect with: redis-cli");
    println!("Try: GRAPH.QUERY default \"MATCH (n) RETURN labels(n), count(n)\"");
    println!();

    start_server(budget).await;
    // Spans still waiting in the export batch (#2077).
    samyama::logging::shutdown();
}

/// `samyama mcp --snapshot <g.sgsnap> [--catalog <queries.json>]
/// [--tool-mode lazy|progressive|eager|auto] [--max-rows N]
/// [--inline-budget-bytes N] [--max-row-bytes N] [--timeout-ms N]`
///
/// Serves the snapshot read-only over MCP's stdio transport (#2215): one
/// JSON-RPC message per line on stdin, one reply per line on stdout,
/// diagnostics on stderr. Exits when stdin closes.
fn cmd_mcp(argv: &[String]) -> i32 {
    // The BSD sysexits codes, as docs/MCP.md documents them.
    /// The command line is wrong.
    const EX_USAGE: i32 = 64;
    /// The snapshot or catalogue could not be read.
    const EX_DATAERR: i32 = 65;
    /// stdin or stdout failed while serving.
    const EX_IOERR: i32 = 74;
    const USAGE: &str = "usage: samyama mcp --snapshot <graph.sgsnap> [--catalog <queries.json>] \
        [--tool-mode lazy|progressive|eager|auto] [--max-rows N] [--inline-budget-bytes N] [--max-row-bytes N] [--timeout-ms N] \
        [--injection-guard off|flag|wrap|wrap-all]";
    // The process is the caller's own, so its slow-query log is too.
    let mut config = samyama::mcp::McpConfig { diagnostics: true, ..samyama::mcp::McpConfig::default() };
    let mut snapshot: Option<String> = None;
    let mut it = argv.iter().skip(2);
    while let Some(a) = it.next() {
        let mut value = |name: &str| -> Result<String, i32> {
            it.next().cloned().ok_or_else(|| {
                eprintln!("{name} needs a value\n{USAGE}");
                EX_USAGE
            })
        };
        let number = |name: &str, v: String| -> Result<usize, i32> {
            v.parse::<usize>().ok().filter(|n| *n > 0).ok_or_else(|| {
                eprintln!("{name} takes a positive integer, not {v:?}");
                EX_USAGE
            })
        };
        let step = match a.as_str() {
            "--snapshot" => value(a).map(|v| snapshot = Some(v)),
            "--catalog" => value(a).and_then(|path| {
                std::fs::read(&path)
                    .map_err(|e| e.to_string())
                    .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()))
                    .map(|c| config.catalog = Some(c))
                    .map_err(|e| {
                        eprintln!("could not read catalogue {path}: {e}");
                        EX_DATAERR
                    })
            }),
            "--tool-mode" => value(a).and_then(|v| {
                samyama::mcp::ToolMode::parse(&v).map(|m| config.tool_mode = m).map_err(|e| {
                    eprintln!("{e}\n{USAGE}");
                    64
                })
            }),
            "--max-rows" => value(a).and_then(|v| number(a, v)).map(|n| config.max_rows = n),
            "--inline-budget-bytes" => {
                value(a).and_then(|v| number(a, v)).map(|n| config.inline_budget_bytes = n)
            }
            "--max-row-bytes" => value(a).and_then(|v| number(a, v)).map(|n| config.max_row_bytes = n),
            "--injection-guard" => value(a).and_then(|v| {
                samyama::mcp::guard::GuardMode::parse(&v).map(|m| config.injection_guard = m).map_err(|e| {
                    eprintln!("{e}\n{USAGE}");
                    EX_USAGE
                })
            }),
            "--timeout-ms" => value(a)
                .and_then(|v| number(a, v))
                .map(|n| config.time_limit = Some(std::time::Duration::from_millis(n as u64))),
            other => {
                eprintln!("unknown argument {other}\n{USAGE}");
                Err(EX_USAGE)
            }
        };
        if let Err(code) = step {
            return code;
        }
    }
    let Some(path) = snapshot else {
        eprintln!("{USAGE}");
        return EX_USAGE;
    };
    let mut store = samyama::GraphStore::new();
    let loaded = std::fs::File::open(&path)
        .map_err(|e| e.to_string())
        .and_then(|f| samyama::snapshot::import_tenant(&mut store, f).map_err(|e| e.to_string()));
    if let Err(e) = loaded {
        eprintln!("could not load {path}: {e}");
        return EX_DATAERR;
    }
    let mode = config.tool_mode.unwrap_or_else(|| samyama::mcp::auto_mode(&store));
    eprintln!(
        "samyama mcp: serving {path} read-only over stdio ({} nodes, {} edges, {} tools)",
        store.node_count(),
        store.edge_count(),
        mode.as_str()
    );
    let server = samyama::mcp::McpServer::new(config);
    let engine = samyama::query::QueryEngine::new();
    let stdin = std::io::stdin();
    match samyama::mcp::serve_stdio(&server, &store, &engine, stdin.lock(), std::io::stdout().lock()) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("samyama mcp: {e}");
            EX_IOERR
        }
    }
}

/// `samyama queries list <catalog>`
/// `samyama queries run <catalog> --snapshot <snapshot.sgsnap> --entry <id> [--param name=value]... [--computed]`
///
/// Runs one template from a question catalog against a snapshot with the
/// caller's values (#1154). The values are bound, never substituted, and held
/// to the template's declared contract and to its recorded cost ceiling
/// (`run_template`, #1156), so this runs exactly what was published and
/// nothing a value could turn it into. A parameter not given keeps its sample.
///
/// Prints one JSON object per row on stdout, then a trailer
/// `{"done": true, "rows": n, "source": "materialized" | "computed"}`: a
/// read-only snapshot's stored answer is served for exactly its sample values
/// unless `--computed` is given (#1158). Exits 64 on a usage error, 65
/// when the catalog cannot be read, 66 when the snapshot cannot be restored,
/// and 1 when the template refuses the call or fails.
fn cmd_queries(argv: &[String]) -> i32 {
    const USAGE: &str = "usage: samyama queries list <catalog>\n       \
        samyama queries run <catalog> --snapshot <snapshot.sgsnap> --entry <id> \
        [--param name=value]... [--computed]";
    let (Some(verb), Some(path)) = (
        argv.get(2).map(String::as_str),
        argv.get(3).filter(|s| !s.starts_with("--")),
    ) else {
        eprintln!("{USAGE}");
        return 64;
    };
    if verb != "list" && verb != "run" {
        eprintln!("{USAGE}");
        return 64;
    }
    let catalog: samyama::snapshot::verify::QueryCatalog = match std::fs::read(path)
        .map_err(|e| e.to_string())
        .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()))
    {
        Ok(c) => c,
        Err(e) => {
            eprintln!("could not read {path}: {e}");
            return 65;
        }
    };

    if verb == "list" {
        for e in &catalog.entries {
            let params: Vec<String> = e
                .params
                .iter()
                .map(|p| format!("{}:{}={}", p.name, p.kind, p.sample))
                .collect();
            println!(
                "{}\t{}\t{}\t{}",
                e.id,
                if e.difficulty.is_empty() {
                    "-"
                } else {
                    &e.difficulty
                },
                if params.is_empty() {
                    "-".to_string()
                } else {
                    params.join(" ")
                },
                e.question
            );
        }
        return 0;
    }

    let flag = |name: &str| -> Result<Option<&str>, String> {
        match argv.iter().position(|a| a == name) {
            None => Ok(None),
            Some(i) => argv
                .get(i + 1)
                .filter(|v| !v.starts_with("--"))
                .map(|v| Some(v.as_str()))
                .ok_or_else(|| format!("{name} needs a value")),
        }
    };
    let (snapshot, id) = match (flag("--snapshot"), flag("--entry")) {
        (Ok(Some(s)), Ok(Some(e))) => (s, e),
        (Err(e), _) | (_, Err(e)) => {
            eprintln!("queries run: {e}");
            return 64;
        }
        _ => {
            eprintln!("{USAGE}");
            return 64;
        }
    };
    let Some(entry) = catalog.entries.iter().find(|e| e.id == id) else {
        let ids: Vec<&str> = catalog.entries.iter().map(|e| e.id.as_str()).collect();
        eprintln!("{path} has no entry {id:?}. Entries: {}", ids.join(", "));
        return 64;
    };

    let mut values: std::collections::BTreeMap<String, serde_json::Value> =
        std::collections::BTreeMap::new();
    for (i, a) in argv.iter().enumerate() {
        if a != "--param" {
            continue;
        }
        let Some((name, raw)) = argv.get(i + 1).and_then(|kv| kv.split_once('=')) else {
            eprintln!("queries run: --param needs name=value");
            return 64;
        };
        values.insert(name.to_string(), param_value(entry, name, raw));
    }

    let mut store = GraphStore::new();
    if let Err(e) = std::fs::File::open(snapshot)
        .map_err(|e| e.to_string())
        .and_then(|f| samyama::snapshot::import_tenant(&mut store, f).map_err(|e| e.to_string()))
    {
        eprintln!("could not restore {snapshot}: {e}");
        return 66;
    }
    // A read-only snapshot may carry stored answers (#1158). They answer only
    // the exact Cypher with exactly its sample values, and `--computed` asks
    // for execution regardless. A results file that does not check out is
    // reported and not used: the question is still answered, by executing.
    use samyama::snapshot::results::{self, Source};
    let materialized = if argv.iter().any(|a| a == "--computed") {
        None
    } else {
        materialized_beside(snapshot).map(|m| m.bind(&store))
    };
    let mut full = results::sample_values(&entry.params);
    full.extend(values.iter().map(|(k, v)| (k.clone(), v.clone())));
    let (rows, source) = match materialized
        .as_ref()
        .and_then(|m| m.lookup(&store, &entry.cypher, &full))
    {
        Some(stored) => (stored.rows.clone(), Source::Materialized),
        None => match samyama::snapshot::verify::run_template(&store, entry, &values) {
            Err(e) => {
                eprintln!("{e}");
                return 1;
            }
            Ok(batch) => (results::rows_json(&batch), Source::Computed),
        },
    };
    for row in &rows {
        println!("{}", serde_json::Value::Object(row.clone()));
    }
    // The trailer says where the answer came from (TRUST-06), as the HTTP
    // stream's trailer does.
    println!(
        "{}",
        serde_json::json!({ "done": true, "rows": rows.len(), "source": source.as_str() })
    );
    0
}

/// The results published beside `snapshot`, loaded and checked, or `None`
/// when it links none or they do not check out (said on stderr).
fn materialized_beside(snapshot: &str) -> Option<samyama::snapshot::results::Materialized> {
    let header = std::fs::File::open(snapshot)
        .ok()
        .and_then(|f| samyama::snapshot::peek_header(f).ok())?;
    let link = header.results.as_ref()?;
    let path = std::path::Path::new(snapshot)
        .parent()
        .unwrap_or(std::path::Path::new(""))
        .join(&link.file);
    let loaded = std::fs::read(&path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))
        .and_then(|b| samyama::snapshot::results::Materialized::load(&b, &header));
    match loaded {
        Ok(m) => Some(m),
        Err(e) => {
            eprintln!("note: not serving stored results: {e}");
            None
        }
    }
}

/// A `--param` value read as its declared type. One that does not parse as
/// that type is passed on as text, so `run_template` refuses it with the
/// declared type in the message rather than this parser guessing.
fn param_value(
    entry: &samyama::snapshot::verify::CatalogEntry,
    name: &str,
    raw: &str,
) -> serde_json::Value {
    use serde_json::json;
    let kind = entry
        .params
        .iter()
        .find(|p| p.name == name)
        .map(|p| p.kind.as_str());
    match kind {
        Some("int") => raw
            .parse::<i64>()
            .map(|v| json!(v))
            .unwrap_or_else(|_| json!(raw)),
        Some("float") => raw
            .parse::<f64>()
            .map(|v| json!(v))
            .unwrap_or_else(|_| json!(raw)),
        Some("bool") => raw
            .parse::<bool>()
            .map(|v| json!(v))
            .unwrap_or_else(|_| json!(raw)),
        _ => json!(raw),
    }
}

/// Rewrite `snapshot`'s header with `edit`, through a temporary file renamed
/// into place, so a failure leaves the original as it was.
fn rewrite_header(
    snapshot: &str,
    edit: impl FnOnce(
        &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), Box<dyn std::error::Error>>,
) -> Result<samyama::snapshot::format::SnapshotHeader, String> {
    let tmp = format!("{snapshot}.header.tmp");
    let result = std::fs::File::open(snapshot)
        .map_err(|e| e.to_string())
        .and_then(|src| {
            let dst = std::fs::File::create(&tmp).map_err(|e| e.to_string())?;
            let mut dst = std::io::BufWriter::new(dst);
            let header = samyama::snapshot::edit_header(BufReader::new(src), &mut dst, edit)
                .map_err(|e| e.to_string())?;
            use std::io::Write;
            dst.flush().map_err(|e| e.to_string())?;
            Ok(header)
        })
        .and_then(|h| {
            std::fs::rename(&tmp, snapshot)
                .map(|()| h)
                .map_err(|e| e.to_string())
        });
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

/// `samyama snapshot-read-only <snapshot.sgsnap> [--off]`
///
/// Marks a snapshot as served without writes, which is what allows results to
/// be materialized for it (#1158). `--off` withdraws the promise and unlinks
/// any results with it: stored answers are only true of a graph nobody writes.
fn cmd_snapshot_read_only(argv: &[String]) -> i32 {
    let Some(snapshot) = argv.get(2).filter(|s| !s.starts_with("--")) else {
        eprintln!("usage: samyama snapshot-read-only <snapshot.sgsnap> [--off]");
        return 64;
    };
    let on = !argv.iter().any(|a| a == "--off");
    match rewrite_header(snapshot, |h| {
        if on {
            h.insert("read_only".into(), serde_json::Value::Bool(true));
        } else {
            h.remove("read_only");
            h.remove("results");
        }
        Ok(())
    }) {
        Ok(_) => {
            println!(
                "{snapshot}: {}",
                if on {
                    "marked read-only"
                } else {
                    "no longer read-only; any linked results were unlinked"
                }
            );
            0
        }
        Err(e) => {
            eprintln!("could not rewrite {snapshot}: {e}");
            74
        }
    }
}

/// `samyama snapshot-icons <snapshot.sgsnap> --init | --from <style.json> | --clear`
///
/// Writes the graph's node style into the header (#2029), the same way
/// `snapshot-read-only` does: only the header is rewritten. `--init` gives
/// every label in the header's schema today's default colour and icon, keeping
/// any label the style already has, so running it again after labels are added
/// never moves the others. `--from` writes the given `samyama.icons/1` style,
/// refusing it if anything in it is invalid. `--clear` removes the style.
fn cmd_snapshot_icons(argv: &[String]) -> i32 {
    use samyama::snapshot::icons::{IconStyle, MAX_STYLE_BYTES};
    const USAGE: &str =
        "usage: samyama snapshot-icons <snapshot.sgsnap> --init | --from <style.json> | --clear";
    let Some(snapshot) = argv.get(2).filter(|s| !s.starts_with("--")) else {
        eprintln!("{USAGE}");
        return 64;
    };
    let init = argv.iter().any(|a| a == "--init");
    let clear = argv.iter().any(|a| a == "--clear");
    let from = argv
        .iter()
        .position(|a| a == "--from")
        .map(|i| argv.get(i + 1));
    if usize::from(init) + usize::from(clear) + usize::from(from.is_some()) != 1 {
        eprintln!("{USAGE}");
        return 64;
    }
    let given = match from {
        None => None,
        Some(None) => {
            eprintln!("{USAGE}");
            return 64;
        }
        Some(Some(path)) => {
            let read = std::fs::metadata(path)
                .map_err(|e| e.to_string())
                .and_then(|m| {
                    if m.len() > MAX_STYLE_BYTES as u64 {
                        Err(format!(
                            "{} bytes; a style may be at most {MAX_STYLE_BYTES}",
                            m.len()
                        ))
                    } else {
                        std::fs::read(path).map_err(|e| e.to_string())
                    }
                })
                .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()));
            let raw: serde_json::Value = match read {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("could not read {path}: {e}");
                    return 66;
                }
            };
            match IconStyle::strict(&raw) {
                Ok(s) => Some(s),
                Err(problems) => {
                    eprintln!("{path} is not a valid style; nothing was written:");
                    for p in problems {
                        eprintln!("  {p}");
                    }
                    return 65;
                }
            }
        }
    };

    let mut report = None;
    let rewritten = rewrite_header(snapshot, |h| {
        let names = |key: &str| -> Vec<String> {
            let mut v: Vec<String> = h
                .get(key)
                .and_then(|v| v.as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(|s| s.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            v.sort_unstable();
            v
        };
        let (labels, edge_types) = (names("labels"), names("edge_types"));
        let style = if clear {
            None
        } else if init {
            let existing = h.get("icons").map(IconStyle::read);
            Some(IconStyle::initial(&labels, existing.as_ref()))
        } else {
            given
        };
        match style {
            None => {
                h.remove("icons");
            }
            Some(s) => {
                let json = serde_json::to_value(&s)?;
                let size = serde_json::to_vec(&json)?.len();
                if size > MAX_STYLE_BYTES {
                    return Err(format!(
                        "the style would be {size} bytes; at most {MAX_STYLE_BYTES} are allowed"
                    )
                    .into());
                }
                report = Some(s.report("header", &labels, &edge_types));
                h.insert("icons".into(), json);
            }
        }
        Ok(())
    });
    match rewritten {
        Ok(_) => {
            match report {
                None => println!("{snapshot}: style removed"),
                Some(r) => {
                    println!(
                        "{snapshot}: style written; {} of {} labels styled",
                        r.styled,
                        r.styled + r.unstyled.len()
                    );
                    if !r.unstyled.is_empty() {
                        println!("  unstyled: {}", r.unstyled.join(", "));
                    }
                    if !r.unknown_labels.is_empty() {
                        println!(
                            "  not in this snapshot's schema (ignored on import): {}",
                            r.unknown_labels.join(", ")
                        );
                    }
                    if !r.unknown_edge_types.is_empty() {
                        println!(
                            "  relationship types not in the schema (ignored on import): {}",
                            r.unknown_edge_types.join(", ")
                        );
                    }
                }
            }
            0
        }
        Err(e) => {
            eprintln!("could not rewrite {snapshot}: {e}");
            74
        }
    }
}

/// `samyama snapshot-catalog <snapshot.sgsnap> --from <catalog.sgqueries> | --clear`
///
/// Embeds a query catalog (`samyama.queries/1`, #2680) into `snapshot`'s
/// header, or removes one (`--clear`), rewriting only the header as
/// `snapshot-icons` does. Refuses a catalog over 8 MiB as compact JSON,
/// a catalog with writing or non-parameterized entries, or a snapshot whose
/// header already links a separate `queries` sidecar.
fn cmd_snapshot_catalog(argv: &[String]) -> i32 {
    use samyama::http::queries::parse_catalog;
    const USAGE: &str =
        "usage: samyama snapshot-catalog <snapshot.sgsnap> --from <catalog.sgqueries> | --clear";
    let Some(snapshot) = argv.get(2).filter(|s| !s.starts_with("--")) else {
        eprintln!("{USAGE}");
        return 64;
    };
    let clear = argv.iter().any(|a| a == "--clear");
    let from = argv
        .iter()
        .position(|a| a == "--from")
        .map(|i| argv.get(i + 1));
    if usize::from(clear) + usize::from(from.is_some()) != 1 {
        eprintln!("{USAGE}");
        return 64;
    }
    let given = match from {
        None => None,
        Some(None) => {
            eprintln!("{USAGE}");
            return 64;
        }
        Some(Some(path)) if path.starts_with("--") => {
            eprintln!("{USAGE}");
            return 64;
        }
        Some(Some(path)) => {
            let bytes = match std::fs::read(path) {
                Ok(b) => b,
                Err(e) => {
                    eprintln!("could not read {path}: {e}");
                    return 66;
                }
            };
            let catalog = match parse_catalog(&bytes) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("{path} is not a valid query catalog; nothing was written: {e}");
                    return 65;
                }
            };
            let canonical = match samyama::snapshot::verify::embedded_catalog_bytes(&catalog) {
                Ok(b) => b,
                Err(e) => {
                    eprintln!("could not serialise {path}: {e}");
                    return 65;
                }
            };
            let sha = samyama::snapshot::verify::queries_sha256(&canonical);
            Some((catalog, sha))
        }
    };

    let rewritten = rewrite_header(snapshot, |h| {
        match &given {
            None => {
                h.remove("catalog");
            }
            Some((cat, _)) => {
                if h.get("queries").is_some_and(|v| !v.is_null()) {
                    return Err(
                        "snapshot header already links a `queries` sidecar; unlink it \
                         before embedding a catalog"
                            .into(),
                    );
                }
                h.insert("catalog".into(), serde_json::to_value(cat)?);
            }
        }
        Ok(())
    });
    match rewritten {
        Ok(_) => {
            match given {
                None => println!("{snapshot}: embedded catalog removed"),
                Some((cat, sha)) => println!(
                    "{snapshot}: embedded catalog ({} entries, sha256 {sha})",
                    cat.entries.len()
                ),
            }
            0
        }
        Err(e) => {
            eprintln!("could not rewrite {snapshot}: {e}");
            74
        }
    }
}

/// `samyama results-build <snapshot.sgsnap> --queries <catalog> --out <file.sgresults>
///  [--max-result-bytes N] [--max-total-bytes N] [--max-total-pct P] [--link]`
///
/// Materializes the answers to a read-only snapshot's catalog (#1158). Every
/// entry is executed with its samples and checked against the catalog before it
/// is stored; the smallest answers are admitted first, within a per-result and
/// a total cap, and what did not fit is printed with the reason. `--link`
/// records the file in the snapshot header by name and SHA-256.
fn cmd_results_build(argv: &[String]) -> i32 {
    use samyama::snapshot::results::{self, Limits};
    let flag = |name: &str| {
        argv.iter()
            .position(|a| a == name)
            .and_then(|i| argv.get(i + 1))
    };
    let (Some(snapshot), Some(catalog_path), Some(out)) = (
        argv.get(2).filter(|s| !s.starts_with("--")),
        flag("--queries"),
        flag("--out"),
    ) else {
        eprintln!(
            "usage: samyama results-build <snapshot.sgsnap> --queries <catalog> \
             --out <file.sgresults> [--max-result-bytes N] [--max-total-bytes N] \
             [--max-total-pct P] [--link]"
        );
        return 64;
    };
    let mut limits = Limits::default();
    for (name, slot) in [("--max-result-bytes", 0), ("--max-total-bytes", 1)] {
        if let Some(v) = flag(name) {
            match v.parse::<u64>() {
                Ok(n) if slot == 0 => limits.max_result_bytes = n,
                Ok(n) => limits.max_total_bytes = Some(n),
                Err(_) => {
                    eprintln!("results-build: {name} needs a byte count, got {v:?}");
                    return 64;
                }
            }
        }
    }
    if let Some(v) = flag("--max-total-pct") {
        match v.parse::<f64>() {
            Ok(p) => limits.max_total_pct = p,
            Err(_) => {
                eprintln!("results-build: --max-total-pct needs a percentage, got {v:?}");
                return 64;
            }
        }
    }

    let catalog_bytes = match std::fs::read(catalog_path) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("could not read {catalog_path}: {e}");
            return 65;
        }
    };
    let catalog: samyama::snapshot::verify::QueryCatalog =
        match serde_json::from_slice(&catalog_bytes) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("could not read {catalog_path}: {e}");
                return 65;
            }
        };
    let (header, snapshot_bytes) = match std::fs::File::open(snapshot)
        .map_err(|e| e.to_string())
        .and_then(|f| {
            let len = f.metadata().map(|m| m.len()).unwrap_or(0);
            samyama::snapshot::peek_header(f)
                .map(|h| (h, len))
                .map_err(|e| e.to_string())
        }) {
        Ok(pair) => pair,
        Err(e) => {
            eprintln!("could not read {snapshot}: {e}");
            return 66;
        }
    };
    // The results answer the snapshot's own catalog, so the snapshot must
    // name it: otherwise nothing ties these answers to these questions.
    match &header.queries {
        None => {
            eprintln!(
                "{snapshot} names no catalog in its header. Link one first with \
                 `samyama catalog-build ... --link`; stored answers to an unlinked \
                 catalog could not be checked against anything."
            );
            return 1;
        }
        Some(link) => {
            if let Err(e) = samyama::snapshot::verify::check_queries_ref(link, &catalog_bytes) {
                eprintln!("refusing {catalog_path}: {e}");
                return 1;
            }
        }
    }
    let mut store = GraphStore::new();
    if let Err(e) = std::fs::File::open(snapshot)
        .map_err(|e| e.to_string())
        .and_then(|f| samyama::snapshot::import_tenant(&mut store, f).map_err(|e| e.to_string()))
    {
        eprintln!("could not restore {snapshot}: {e}");
        return 66;
    }
    let sha = samyama::snapshot::verify::queries_sha256(&catalog_bytes);
    let file = match results::build(&store, &header, snapshot_bytes, &catalog, &sha, limits) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    let json = serde_json::to_string_pretty(&file).expect("serialize");
    if let Err(e) = std::fs::write(out, &json) {
        eprintln!("could not write {out}: {e}");
        return 74;
    }
    print_results_summary(out, &file);
    for s in &file.skipped {
        println!("  skipped {}: {}", s.id, s.reason);
    }
    if argv.iter().any(|a| a == "--link") {
        let Some(name) = std::path::Path::new(out)
            .file_name()
            .and_then(|f| f.to_str())
        else {
            eprintln!("cannot link {out}: it has no file name");
            return 64;
        };
        let link = samyama::snapshot::format::QueriesRef {
            file: name.to_string(),
            sha256: samyama::snapshot::verify::queries_sha256(json.as_bytes()),
        };
        let value = match serde_json::to_value(&link) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("cannot link {out}: {e}");
                return 74;
            }
        };
        if let Err(e) = rewrite_header(snapshot, |h| {
            h.insert("results".into(), value);
            Ok(())
        }) {
            eprintln!("could not link {out} into {snapshot}: {e}");
            return 74;
        }
        println!("linked {snapshot} -> {name} (sha256 {})", link.sha256);
    }
    0
}

/// The two numbers #1158 asks to be printed wherever results are: what the
/// stored answers cost, against the caps they were built under.
fn print_results_summary(path: &str, file: &samyama::snapshot::results::ResultsFile) {
    let c = &file.caps;
    println!(
        "results {path}: {} stored, {} skipped; {} of {} bytes ({:.2}% of a {}-byte \
         snapshot, cap {}%), per-result cap {} bytes",
        file.entries.len(),
        file.skipped.len(),
        c.used_bytes,
        c.max_total_bytes,
        if c.snapshot_bytes == 0 {
            0.0
        } else {
            100.0 * c.used_bytes as f64 / c.snapshot_bytes as f64
        },
        c.snapshot_bytes,
        c.max_total_pct,
        c.max_result_bytes
    );
}

/// `samyama pii-scan [--waivers <file>] <snapshot.sgsnap>...`
///
/// Scans each snapshot for personal identifiers and exits non-zero if any
/// un-waived ones are found (TRUST-10). Intended for CI over the artifacts
/// that are published.
///
/// Exits 2 -- not 0 -- when a file cannot be read. A scan that could not look
/// at the artifact must not report it clean; that is how a control passes on
/// something it never opened.
///
/// A waived finding is still **printed**. A waiver that hid its finding would
/// be indistinguishable from deleting the check, and the point of accepting
/// something is that the next reader can see what was accepted and why.
fn cmd_pii_scan(argv: &[String]) -> i32 {
    let waiver_path = argv
        .iter()
        .position(|a| a == "--waivers")
        .and_then(|i| argv.get(i + 1).cloned());
    let paths: Vec<&String> = argv
        .iter()
        .skip(2)
        .filter(|a| !a.starts_with('-'))
        .filter(|a| Some((*a).clone()) != waiver_path)
        .collect();
    if paths.is_empty() {
        eprintln!("usage: samyama pii-scan [--waivers <file>] <snapshot.sgsnap>...");
        return 2;
    }

    let waivers = match &waiver_path {
        None => Vec::new(),
        Some(p) => match samyama::pii::read_waivers(std::path::Path::new(p)) {
            Ok(w) => w,
            // A waiver file that cannot be parsed stops the scan rather than
            // running without it: running unwaived would flood the log and
            // running as if it were empty would be a different check.
            Err(e) => {
                eprintln!("ERROR {e}");
                return 2;
            }
        },
    };

    let mut worst = 0;
    // Which waivers fired, across every file. Tracked here and not per file,
    // because a waiver for one snapshot is legitimately unused while another
    // is being scanned.
    let mut used: std::collections::HashSet<(String, String)> = Default::default();

    for path in paths {
        match samyama::pii::scan_snapshot_path(std::path::Path::new(path)) {
            Err(e) => {
                eprintln!("ERROR {path}: {e}");
                worst = worst.max(2);
            }
            Ok(report) => {
                println!(
                    "{path}: {} nodes, {} edges, {} values scanned",
                    report.nodes_scanned, report.edges_scanned, report.values_scanned
                );
                let t = samyama::pii::triage(&report, &waivers);
                for (_, w) in &t.accepted {
                    used.insert((w.kind.clone(), w.location.clone()));
                }

                for (f, w) in &t.accepted {
                    println!(
                        "  accepted  {:<12} {:<34} {} of {} distinct -- {}",
                        f.kind, f.location, f.distinct, w.max_distinct, w.decided_in
                    );
                }
                for f in &t.unwaived {
                    println!(
                        "  FINDING   {:<12} {:<34} {} distinct, e.g. {}",
                        f.kind,
                        f.location,
                        f.distinct,
                        f.samples.join(", ")
                    );
                }
                // Agent memory refuses publication whatever the waivers say
                // (#2242): the label is what it is, so there is nothing to
                // accept as a false positive.
                for (label, n) in &report.agent_memory {
                    println!(
                        "  REFUSED   agent memory  {label:<34} {n} node(s) -- export without \
                         include_agent_memory before publishing"
                    );
                }
                if report.agent_memory_nodes() > 0 {
                    worst = worst.max(1);
                }
                if report.is_clean() {
                    println!("  clean -- no identifier patterns and no agent memory found");
                }
                if !t.unwaived.is_empty() {
                    worst = worst.max(1);
                }
            }
        }
    }

    // A waiver nobody needed is either a finding that went away or a waiver
    // aimed at the wrong place, and both are worth seeing. Not a failure: this
    // run may simply not have scanned the artifact it belongs to.
    let stale: Vec<&samyama::pii::Waiver> = waivers
        .iter()
        .filter(|w| !used.contains(&(w.kind.clone(), w.location.clone())))
        .collect();
    if !stale.is_empty() {
        println!();
        println!("{} waiver(s) matched nothing in this run:", stale.len());
        for w in stale {
            println!("  {:<12} {:<34} {}", w.kind, w.location, w.decided_in);
        }
        println!("  Either the finding is gone -- in which case delete the waiver --");
        println!("  or the scan did not cover the artifact it belongs to.");
    }
    worst
}

/// `samyama schema <snapshot.sgsnap> [--markdown]`
///
/// Prints the schema the snapshot actually contains, as a mermaid diagram or a
/// table (KG-02). Every relationship shown is one that occurs, with the number
/// of times it does.
fn cmd_schema(argv: &[String]) -> i32 {
    let markdown = argv.iter().any(|a| a == "--markdown");
    let Some(path) = argv.iter().skip(2).find(|a| !a.starts_with('-')) else {
        eprintln!("usage: samyama schema <snapshot.sgsnap> [--markdown]");
        return 2;
    };
    match samyama::schema_doc::derive_from_path(std::path::Path::new(path)) {
        Ok(s) => {
            eprintln!(
                "{path}: {} nodes, {} edges, {} labels, {} edge types, {} distinct relationships",
                s.nodes,
                s.edges,
                s.labels.len(),
                s.edge_types.len(),
                s.triples.len()
            );
            if s.dangling_edges > 0 {
                eprintln!(
                    "warning: {} edge(s) point at a node this snapshot does not contain",
                    s.dangling_edges
                );
            }
            print!("{}", if markdown { s.to_markdown() } else { s.to_mermaid() });
            0
        }
        Err(e) => {
            eprintln!("ERROR {path}: {e}");
            2
        }
    }
}

/// `samyama snapshot-key`
///
/// Prints a fresh 32-byte snapshot encryption key, as hex, from the OS random
/// source. Write it to a file and pass that file to `--snapshot-key`.
///
/// Hex rather than raw bytes so it can be pasted into a secret manager: a key
/// an operator can move is a key they can rotate, and REL-09 asks for rotation
/// without downtime.
fn cmd_snapshot_key() -> i32 {
    match samyama::snapshot::encryption::generate_key() {
        Ok(k) => {
            println!("# write this to a file and pass it to --snapshot-key");
            println!("{k}");
            0
        }
        Err(e) => {
            eprintln!("{e}");
            1
        }
    }
}

/// Write a file that must not exist yet, readable as `mode` says on Unix.
///
/// Refusing an existing path is the point for a key: replacing a private key
/// makes every archive sealed to the old one unreadable.
fn write_new_file(path: &str, contents: &str, mode: u32) -> std::io::Result<()> {
    use std::io::Write;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, mode);
    #[cfg(not(unix))]
    let _ = mode;
    let mut file = opts.open(path)?;
    let written = file.write_all(contents.as_bytes()).and_then(|()| file.sync_all());
    if written.is_err() {
        // Ours: `create_new` made it a moment ago.
        let _ = std::fs::remove_file(path);
    }
    written
}

/// Produce `output` from `input` through a temporary file beside `output`,
/// renamed into place once it is complete and synced. A failure leaves whatever
/// was at `output` as it was. `input` and `output` may not be the same file.
fn transform_file(
    cmd: &str,
    input: &str,
    output: &str,
    transform: impl FnOnce(BufReader<File>, &mut std::io::BufWriter<File>) -> Result<u64, String>,
) -> Result<u64, i32> {
    let src = File::open(input).map_err(|e| {
        eprintln!("{cmd}: could not open {input}: {e}");
        66
    })?;
    if let (Ok(a), Ok(b)) = (std::fs::canonicalize(input), std::fs::canonicalize(output)) {
        if a == b {
            eprintln!("{cmd}: the input and the output are the same file: {input}");
            return Err(64);
        }
    }
    let parent = std::path::Path::new(output)
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    let could_not_create = |e: std::io::Error| {
        eprintln!("{cmd}: could not create {output}: {e}");
        73
    };
    // Removed on drop, so every early return below cleans up after itself.
    let staging = tempfile::Builder::new()
        .prefix(".samyama-")
        .suffix(".tmp")
        .tempfile_in(parent)
        .map_err(could_not_create)?;
    let (file, staged) = staging.into_parts();
    let mut out = std::io::BufWriter::new(file);
    let bytes = transform(BufReader::new(src), &mut out).map_err(|e| {
        eprintln!("{cmd}: {e}");
        1
    })?;
    let file = out.into_inner().map_err(|e| could_not_create(e.into_error()))?;
    file.sync_all().map_err(could_not_create)?;
    staged.persist(output).map_err(|e| could_not_create(e.error))?;
    Ok(bytes)
}

/// `samyama snapshot-keygen [--hybrid-pqc] [--out-public <pub.key> --out-private <priv.key>]`
///
/// Generates a hybrid `X25519 + ML-KEM-768` (FIPS 203) public/private keypair
/// via `aws-lc-rs` (#2458) so CI/export pipelines can seal archival snapshots
/// using only `--encrypt-pubkey` without holding decryption authority.
fn cmd_snapshot_keygen(argv: &[String]) -> i32 {
    const USAGE: &str = "usage: samyama snapshot-keygen --hybrid-pqc \
        [--out-public <pub.key> --out-private <priv.key>]";
    let flag = |name: &str| argv.iter().position(|a| a == name).and_then(|i| argv.get(i + 1));
    let hybrid = argv.iter().any(|a| a == "--hybrid-pqc");
    if !hybrid {
        eprintln!("{USAGE}");
        return 64;
    }
    let out_pub = flag("--out-public");
    let out_priv = flag("--out-private");
    if out_pub.is_some() != out_priv.is_some() {
        eprintln!("snapshot-keygen: pass both --out-public and --out-private (or neither)\n{USAGE}");
        return 64;
    }
    let (pub_key, priv_key) = match samyama::snapshot::encryption::generate_hybrid_keypair() {
        Ok(pair) => pair,
        Err(e) => {
            eprintln!("snapshot-keygen: {e}");
            return 1;
        }
    };
    if let (Some(pub_path), Some(priv_path)) = (out_pub, out_priv) {
        // The private key first: it is the one that must not be overwritten.
        if let Err(e) = write_new_file(priv_path, &priv_key.to_hex_file(), 0o600) {
            eprintln!("snapshot-keygen: could not create {priv_path}: {e}");
            return 73;
        }
        if let Err(e) = write_new_file(pub_path, &pub_key.to_hex_file(), 0o644) {
            // Ours: `write_new_file` made it a moment ago.
            let _ = std::fs::remove_file(priv_path);
            eprintln!("snapshot-keygen: could not create {pub_path}: {e}");
            return 73;
        }
        println!("wrote hybrid X25519+ML-KEM-768 public key to {pub_path} and private key to {priv_path}");
    } else {
        print!("{}", pub_key.to_hex_file());
        print!("{}", priv_key.to_hex_file());
    }
    0
}

/// `samyama snapshot-encrypt <in.sgsnap> <out.sgsnap.enc> (--encrypt-pubkey <pub.key> | --key <sym.key>) [--aead chacha20-poly1305|aes-256-gcm]`
fn cmd_snapshot_encrypt(argv: &[String]) -> i32 {
    use samyama::snapshot::encryption::{
        encrypt_stream_v2, read_hybrid_public_key, read_key, AeadAlgorithm,
        SnapshotEncryptionRecipient,
    };
    use std::str::FromStr;

    const USAGE: &str = "usage: samyama snapshot-encrypt <in.sgsnap> <out.sgsnap.enc> \
        (--encrypt-pubkey <pub.key> | --key <sym.key>) [--aead chacha20-poly1305|aes-256-gcm]";
    let (Some(input), Some(output)) = (
        argv.get(2).filter(|s| !s.starts_with("--")),
        argv.get(3).filter(|s| !s.starts_with("--")),
    ) else {
        eprintln!("{USAGE}");
        return 64;
    };
    let flag = |name: &str| argv.iter().position(|a| a == name).and_then(|i| argv.get(i + 1));
    let pubkey_path = flag("--encrypt-pubkey");
    let symkey_path = flag("--key");
    if pubkey_path.is_some() == symkey_path.is_some() {
        eprintln!("snapshot-encrypt: specify exactly one of --encrypt-pubkey or --key\n{USAGE}");
        return 64;
    }
    let aead = match flag("--aead") {
        None => AeadAlgorithm::ChaCha20Poly1305,
        Some(raw) => match AeadAlgorithm::from_str(raw) {
            Ok(a) => a,
            Err(e) => {
                eprintln!("snapshot-encrypt: {e}");
                return 64;
            }
        },
    };
    let recipient = if let Some(p) = pubkey_path {
        match read_hybrid_public_key(std::path::Path::new(p)) {
            Ok(pk) => SnapshotEncryptionRecipient::HybridPublic(pk),
            Err(e) => {
                eprintln!("snapshot-encrypt: {e}");
                return 66;
            }
        }
    } else if let Some(p) = symkey_path {
        match read_key(std::path::Path::new(p)) {
            Ok(k) => SnapshotEncryptionRecipient::Symmetric(k),
            Err(e) => {
                eprintln!("snapshot-encrypt: {e}");
                return 66;
            }
        }
    } else {
        unreachable!()
    };

    let done = transform_file("snapshot-encrypt", input, output, |src, dst| {
        encrypt_stream_v2(src, dst, aead, &recipient)
    });
    match done {
        Ok(bytes) => {
            println!("encrypted {input} -> {output} (SGSNAPENC v2, {}, {bytes} plaintext bytes)", aead.as_str());
            0
        }
        Err(code) => code,
    }
}

/// `samyama snapshot-decrypt <in.sgsnap.enc> <out.sgsnap> --decrypt-key <priv_or_sym.key>`
fn cmd_snapshot_decrypt(argv: &[String]) -> i32 {
    use samyama::snapshot::encryption::{decrypt_stream, read_decryption_key};

    const USAGE: &str =
        "usage: samyama snapshot-decrypt <in.sgsnap.enc> <out.sgsnap> --decrypt-key <key>";
    let (Some(input), Some(output)) = (
        argv.get(2).filter(|s| !s.starts_with("--")),
        argv.get(3).filter(|s| !s.starts_with("--")),
    ) else {
        eprintln!("{USAGE}");
        return 64;
    };
    let Some(key_path) = argv
        .iter()
        .position(|a| a == "--decrypt-key" || a == "--snapshot-key")
        .and_then(|i| argv.get(i + 1))
    else {
        eprintln!("{USAGE}");
        return 64;
    };
    let cred = match read_decryption_key(std::path::Path::new(key_path)) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("snapshot-decrypt: {e}");
            return 66;
        }
    };
    let done = transform_file("snapshot-decrypt", input, output, |src, dst| {
        decrypt_stream(src, dst, &cred)
    });
    match done {
        Ok(bytes) => {
            println!("decrypted {input} -> {output} ({bytes} plaintext bytes)");
            0
        }
        Err(code) => code,
    }
}

/// `samyama grant-key`
///
/// Prints a fresh Ed25519 seed for `--grant-key`, and the public key the
/// server will report, from the OS random source (#2216).
fn cmd_grant_key() -> i32 {
    let made = samyama::snapshot::encryption::generate_key().and_then(|seed_hex| {
        let mut seed = [0u8; 32];
        for (i, b) in seed.iter_mut().enumerate() {
            *b = u8::from_str_radix(&seed_hex[i * 2..i * 2 + 2], 16).map_err(|e| e.to_string())?;
        }
        Ok((seed_hex, samyama::auth::grant::public_key(&seed)?))
    });
    match made {
        Ok((seed_hex, public)) => {
            println!("# write this to a file and pass it to --grant-key");
            println!("# public key: {}", samyama::auth::grant::hex(&public));
            println!("{seed_hex}");
            0
        }
        Err(e) => {
            eprintln!("{e}");
            1
        }
    }
}

/// `samyama grant-attenuate '<caveats JSON>'` — reads a grant token on stdin,
/// prints a narrower one (#2216).
///
/// Needs no server and no key: the token carries what extending it takes.
/// The token is read from stdin for the reason a password is: on the command
/// line it is visible in `ps`.
fn cmd_grant_attenuate(argv: &[String]) -> i32 {
    let Some(json) = argv.get(2) else {
        eprintln!("usage: samyama grant-attenuate '<caveats JSON>'   (the token is read from stdin)");
        return 2;
    };
    let caveats: samyama::auth::grant::Caveats = match serde_json::from_str(json) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("caveats: {e}");
            return 2;
        }
    };
    let mut token = String::new();
    if let Err(e) = std::io::Read::read_to_string(&mut std::io::stdin(), &mut token) {
        eprintln!("cannot read the token from stdin: {e}");
        return 1;
    }
    match samyama::auth::grant::attenuate(token.trim(), &caveats) {
        Ok((token, id)) => {
            println!("# id (revokes this attenuation alone): {id}");
            println!("{token}");
            0
        }
        Err(e) => {
            eprintln!("{e}");
            1
        }
    }
}

/// `samyama auth-user <name>` — reads a password from stdin, prints a credential line.
///
/// Stdin and not an argument: a password on the command line is visible in
/// `ps` to every user on the box, and lands in the shell history of the person
/// who typed it.
///
/// The output is an argon2id hash. That is the slow hash, and the reason the
/// two kinds of credential differ: against a stolen file the defence for a
/// human-chosen password is the cost of each guess, while a 32-byte random
/// token has nothing to guess and gets the fast one.
fn cmd_auth_user(argv: &[String]) -> i32 {
    use argon2::password_hash::{rand_core::OsRng, PasswordHasher, SaltString};

    let Some(name) = argv.get(2) else {
        eprintln!("usage: samyama auth-user <name>   (the password is read from stdin)");
        return 2;
    };
    if name.contains(':') {
        eprintln!("a credential name cannot contain `:` -- it separates the name from the hash");
        return 2;
    }

    let mut password = String::new();
    if std::io::stdin().read_line(&mut password).is_err() {
        eprintln!("could not read the password from stdin");
        return 1;
    }
    let password = password.trim_end_matches(['\n', '\r']);
    if password.is_empty() {
        eprintln!("refusing to hash an empty password");
        return 2;
    }

    let salt = SaltString::generate(&mut OsRng);
    match argon2::Argon2::default().hash_password(password.as_bytes(), &salt) {
        Ok(h) => {
            println!("# add this line to the file you pass to --auth-file");
            println!("{name}:{h}");
            0
        }
        Err(e) => {
            eprintln!("hashing failed: {e}");
            1
        }
    }
}

/// `samyama auth-token [name]`
///
/// Prints a credential line for `--auth-file`, and the token itself once.
///
/// It generates the token rather than taking one, because a token an operator
/// thinks of is a password, and a password is the thing a SHA-256 credential
/// file is *not* built for: a fast hash is the right choice against a stolen
/// file only when there is nothing to guess. 32 bytes from the OS random source
/// leaves nothing to guess.
///
/// The token is printed to stdout and never stored. What goes in the file is
/// the digest, so the file is not usable as a credential itself.
fn cmd_auth_token(argv: &[String]) -> i32 {
    use sha2::{Digest, Sha256};

    let name = argv.get(2).cloned().unwrap_or_else(|| "operator".to_string());
    if name.contains(':') {
        eprintln!("a credential name cannot contain `:` -- it separates the name from the digest");
        return 2;
    }

    // The OS random source, through `getrandom`. This read /dev/urandom by path,
    // which does not exist on Windows, so `auth-token` failed there (#1696).
    let mut raw = [0u8; 32];
    if let Err(e) = samyama::snapshot::encryption::os_random(&mut raw) {
        eprintln!("{e}");
        return 1;
    }
    let token: String = raw.iter().map(|b| format!("{b:02x}")).collect();
    let digest: String =
        Sha256::digest(token.as_bytes()).iter().map(|b| format!("{b:02x}")).collect();

    println!("# add this line to the file you pass to --auth-file");
    println!("{name}:{digest}");
    println!();
    println!("# the token itself, shown once -- the server stores only the digest above");
    println!("{token}");
    0
}

/// `samyama verify <snapshot.sgsnap> [--queries <catalog>]`
///
/// Restores the snapshot into a fresh store and runs its shipped catalog. Exits
/// non-zero on any mismatch, naming the entries that failed and the probable
/// class -- not a diff, which tells the reader what changed rather than what
/// broke (#1157).
///
/// When the snapshot's header names its catalog (`catalog-build --link`,
/// #1154), `--queries` may be left out and the named file beside the snapshot
/// is used. Either way the catalog's SHA-256 must match the header's, or the
/// run is refused before any query executes: a catalog from another build
/// checks another graph's answers. A snapshot whose header names no catalog
/// verifies exactly as before.
/// `samyama import parquet --mapping <mapping.yaml> --out <graph.sgsnap>`:
/// project a set of Parquet tables into a graph, offline, and write it as a
/// snapshot (#2101). The mapping is `samyama::lakehouse`'s; relative file
/// names are beside the mapping file. Prints what was projected as JSON.
///
/// Exit codes, as `convert`'s: 0 written; 2 usage; 65 the mapping or a file
/// was refused (named in the message); 66 the mapping could not be read; 73
/// the output could not be written.
fn cmd_import(argv: &[String]) -> i32 {
    let usage = "usage: samyama import parquet --mapping <mapping.yaml> --out <graph.sgsnap>";
    let rest = &argv[2..];
    if rest.first().map(String::as_str) != Some("parquet") {
        eprintln!("{usage}\n(the one source format is parquet)");
        return 2;
    }
    let (mut mapping_path, mut out) = (None, None);
    let mut it = rest[1..].iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--mapping" => mapping_path = it.next().cloned(),
            "--out" => out = it.next().cloned(),
            "--help" | "-h" => {
                println!("{usage}");
                return 0;
            }
            other => {
                eprintln!("unknown argument {other}\n{usage}");
                return 2;
            }
        }
    }
    let (Some(mapping_path), Some(out)) = (mapping_path, out) else {
        eprintln!("{usage}");
        return 2;
    };
    let text = match std::fs::read_to_string(&mapping_path) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("could not read {mapping_path}: {e}");
            return 66;
        }
    };
    let mapping = match samyama::lakehouse::Mapping::parse(&text) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("{mapping_path}: {e}");
            return 65;
        }
    };
    let base = std::path::Path::new(&mapping_path)
        .parent()
        .map(std::path::Path::to_path_buf)
        .unwrap_or_default();
    let mut store = samyama::GraphStore::new();
    let open = samyama::lakehouse::beside(&base);
    let done = match samyama::lakehouse::project(&mut store, "default", &mapping, &open) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("{e}");
            return 65;
        }
    };
    let written = std::fs::File::create(&out)
        .map_err(|e| e.to_string())
        .and_then(|f| samyama::snapshot::export_tenant(&store, f).map_err(|e| e.to_string()));
    if let Err(e) = written {
        eprintln!("could not write {out}: {e}");
        return 73;
    }
    println!(
        "{}",
        serde_json::json!({
            "nodes_projected": done.nodes_projected,
            "edges_projected": done.edges_projected,
            "edges_skipped": done.edges_skipped,
            "files": done.files,
            "elapsed_ms": done.elapsed_ms,
            "out": out,
        })
    );
    0
}

/// `samyama convert <input> <output>`: convert a graph file to another format,
/// offline, with a loss report (#1909, #1905). A thin command over
/// [`samyama::convert`].
///
/// Exit codes: 0 converted (the report may list losses); 1 converted, but
/// `--require-lossless` was given and something was dropped; 2 usage (unknown
/// or unsupported format, missing argument); 65 the input could not be
/// parsed; 66 the input could not be opened; 73 the output could not be
/// written. 0 and 2 match `samyama queries run`; 65, 66 and 73 are the
/// sysexits codes `verify` already uses.
fn cmd_convert(argv: &[String]) -> i32 {
    use samyama::convert::{self, EndpointPolicy, Format, Options};

    let usage = || {
        eprintln!(
            "usage: samyama convert <input> <output> [--from FMT] [--to FMT]\n\
             \x20                      [--missing-endpoints fail|placeholder|drop]\n\
             \x20                      [--report report.json] [--require-lossless]\n\
             \x20                      [--mapping mapping.yaml | --preset generic|skos|owl|samyama]\n\
             \x20                      [--sgsnap-version 2|3] [--include-agent-memory]\n\
             \x20      samyama convert --formats\n\n\
             The format comes from each file's extension; --from / --to override it.\n\
             A path with no extension is a CSV directory.\n\
             RDF input is mapped by --mapping or --preset (default: generic).\n\
             A .sgsnap output is written as v2 (gzip JSON lines) unless --sgsnap-version 3\n\
             asks for the Parquet layout; any version is read.\n\
             Agent memory is left out of every output unless --include-agent-memory.\n\n{}",
            convert::format_matrix()
        );
    };
    let rest = &argv[2..];
    if rest.iter().any(|a| a == "--help" || a == "-h") {
        usage();
        return 0;
    }
    if rest.iter().any(|a| a == "--formats") {
        print!("{}", convert::format_matrix());
        return 0;
    }

    // Flags that take a value, and the positional arguments around them.
    const VALUED: [&str; 7] = [
        "--from",
        "--to",
        "--missing-endpoints",
        "--report",
        "--mapping",
        "--preset",
        "--sgsnap-version",
    ];
    let mut positional = Vec::new();
    let mut values = std::collections::HashMap::new();
    let mut require_lossless = false;
    let mut include_agent_memory = false;
    let mut i = 0;
    while i < rest.len() {
        let a = rest[i].as_str();
        if VALUED.contains(&a) {
            match rest.get(i + 1).filter(|v| !v.starts_with("--")) {
                Some(v) => {
                    values.insert(a, v.as_str());
                    i += 2;
                }
                None => {
                    eprintln!("convert: {a} needs a value");
                    return 2;
                }
            }
        } else if a == "--require-lossless" {
            require_lossless = true;
            i += 1;
        } else if a == "--include-agent-memory" {
            include_agent_memory = true;
            i += 1;
        } else if a.starts_with("--") {
            eprintln!("convert: unknown option {a}");
            usage();
            return 2;
        } else {
            positional.push(a);
            i += 1;
        }
    }
    let [input, output] = positional[..] else {
        eprintln!("convert: needs exactly an <input> and an <output>, got {}", positional.len());
        usage();
        return 2;
    };
    let on_missing_endpoint = match values.get("--missing-endpoints").copied() {
        None | Some("fail") => EndpointPolicy::Fail,
        Some("placeholder") => EndpointPolicy::Placeholder,
        Some("drop") => EndpointPolicy::Drop,
        Some(other) => {
            eprintln!("convert: --missing-endpoints is fail, placeholder or drop, not {other:?}");
            return 2;
        }
    };
    let pick = |flag: &str, path: &str| -> Result<Format, i32> {
        match values.get(flag) {
            Some(name) => Format::from_name(name).ok_or_else(|| {
                eprintln!("convert: {flag} {name:?} is not a format; see --formats");
                2
            }),
            None => Format::from_path(std::path::Path::new(path)).ok_or_else(|| {
                eprintln!("convert: cannot tell the format of {path} from its extension; pass {flag}");
                2
            }),
        }
    };
    let from = match pick("--from", input) {
        Ok(f) => f,
        Err(code) => return code,
    };
    let to = match pick("--to", output) {
        Ok(f) => f,
        Err(code) => return code,
    };
    // Both checked before the input is opened: an unsupported output must not
    // cost a read of a large input.
    if !from.can_read() {
        eprintln!("convert: {}", convert::ConvertError::CannotRead(from));
        return 2;
    }
    if !to.can_write() {
        eprintln!("convert: {}", convert::ConvertError::CannotWrite(to));
        return 2;
    }

    // The report is written last and unconditionally, so a report path that is
    // the input or the output would replace that graph with JSON. Refused
    // before anything is read or written.
    if let Some(report) = values.get("--report") {
        for (role, graph) in [("input", input), ("output", output)] {
            if same_path(std::path::Path::new(report), std::path::Path::new(graph)) {
                eprintln!("convert: --report {report} is the {role} {graph}; name a different file");
                return 2;
            }
        }
    }

    // How RDF input becomes a graph (#1910): a mapping file, a preset, or
    // neither (the `generic` preset). Both at once, or either for input that
    // is not RDF, would be ignored, so it is refused instead.
    let is_rdf = matches!(from, Format::Turtle | Format::NTriples | Format::RdfXml);
    let mapping = match (values.get("--mapping"), values.get("--preset")) {
        (Some(_), Some(_)) => {
            eprintln!("convert: give --mapping or --preset, not both; a mapping file can name its preset");
            return 2;
        }
        (Some(_), None) | (None, Some(_)) if !is_rdf => {
            eprintln!("convert: --mapping and --preset apply to RDF input, not {from}");
            return 2;
        }
        (Some(path), None) => match convert::rdf_mapping::Mapping::from_path(std::path::Path::new(path)) {
            Ok(m) => Some(m),
            Err(e) => {
                eprintln!("convert: {e}");
                return 2;
            }
        },
        (None, Some(name)) => match convert::rdf_mapping::Mapping::preset(name) {
            Ok(m) => Some(m),
            Err(e) => {
                eprintln!("convert: {e}");
                return 2;
            }
        },
        (None, None) => None,
    };

    // Losses are judged here, after writing, so exit 1 means "converted, and
    // something was dropped" -- the report is still written.
    let sgsnap_version = match values.get("--sgsnap-version").copied() {
        None => None,
        Some(v) => match v.parse::<u32>() {
            Ok(n) if samyama::snapshot::WRITABLE_VERSIONS.contains(&n) => Some(n),
            _ => {
                eprintln!("convert: --sgsnap-version is 2 or 3, not {v:?}");
                return 2;
            }
        },
    };
    if sgsnap_version.is_some() && to != Format::Sgsnap {
        eprintln!("convert: --sgsnap-version applies to .sgsnap output, not {to}");
        return 2;
    }
    let opts = Options {
        on_missing_endpoint,
        require_lossless: false,
        mapping,
        sgsnap_version,
        include_agent_memory,
    };
    let file = match std::fs::File::open(input) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("convert: could not open {input}: {e}");
            return 66;
        }
    };
    let mut store = samyama::graph::GraphStore::new();
    let name = std::path::Path::new(input).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let read = match convert::read_named(from, std::io::BufReader::new(file), &name, &mut store, &opts) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("convert: could not read {input} as {from}: {e}");
            return 65;
        }
    };
    eprintln!("read {from}: {} nodes, {} edges", read.node_count(), read.edge_count());
    let written = if Format::from_path(std::path::Path::new(output)) == Some(to) {
        convert::write_path(&store, std::path::Path::new(output), &opts)
    } else {
        // `--to` overrides the extension (or names a format for a path that has
        // none we know), so the writer is chosen by format and the file is
        // still replaced whole: written to a new, uniquely named file beside
        // it, then renamed. An existing `<output>.tmp` or a symlink is never
        // truncated or followed, and the staging file removes itself on error.
        write_as(&store, to, std::path::Path::new(output), &opts)
    };
    let written = match written {
        Ok(r) => r,
        Err(e) => {
            eprintln!("convert: could not write {output} as {to}: {e}");
            return 73;
        }
    };
    let report = convert::ConvertReport { input_format: from, output_format: to, input: read, output: written };
    let dropped: Vec<String> = report.dropped().iter().map(|d| format!("{} {}", d.count, d.what)).collect();
    eprintln!(
        "{from} → {to}: {} nodes, {} edges; dropped: {}",
        report.output.node_count(),
        report.output.edge_count(),
        if dropped.is_empty() { "nothing".to_string() } else { dropped.join(", ") }
    );

    if let Some(path) = values.get("--report") {
        let side = |r: &convert::FormatReport| {
            serde_json::json!({
                "nodes": r.node_count(),
                "edges": r.edge_count(),
                "dropped": r.dropped(),
            })
        };
        let json = serde_json::json!({
            "input": { "path": input, "format": from.to_string(), "report": side(&report.input) },
            "output": { "path": output, "format": to.to_string(), "report": side(&report.output) },
            "lossless": report.lossless(),
        });
        // Checked again now that the output exists and the report's directory
        // has been made: both resolve to real files, so no spelling of either
        // path can hide that they are the same one. The graph stays as written.
        let report_path = std::path::Path::new(path);
        if let Some(dir) = report_path.parent().filter(|d| !d.as_os_str().is_empty()) {
            let _ = std::fs::create_dir_all(dir);
        }
        for (role, graph) in [("input", input), ("output", output)] {
            if same_path(report_path, std::path::Path::new(graph)) {
                eprintln!("convert: --report {path} is the {role} {graph}; the report was not written");
                return 2;
            }
        }
        // Staged and renamed, so a symlink at the report path is replaced
        // rather than followed onto a graph file.
        let bytes = serde_json::to_vec_pretty(&json).unwrap_or_default();
        let written = write_staged(std::path::Path::new(path), |out| {
            std::io::Write::write_all(out, &bytes).map_err(|e| samyama::convert::ConvertError::Io { path: path.into(), source: e })
        });
        if let Err(e) = written {
            eprintln!("convert: could not write the report {path}: {e}");
            return 73;
        }
    }

    if require_lossless && !report.lossless() {
        eprintln!("convert: --require-lossless was given and the conversion dropped {}", dropped.join(", "));
        return 1;
    }
    0
}

/// Write `store` as `format` to `output` whatever its extension says, through
/// a fresh staging file beside it renamed into place.
fn write_as(
    store: &samyama::graph::GraphStore,
    format: samyama::convert::Format,
    output: &std::path::Path,
    opts: &samyama::convert::Options,
) -> Result<samyama::convert::FormatReport, samyama::convert::ConvertError> {
    write_staged(output, |out| samyama::convert::write(format, store, out, opts))
}

/// Write `path` through a new, uniquely named staging file beside it
/// (`.<name>.XXXXXX.tmp`), synced and then renamed over `path`. An existing
/// `<path>.tmp` is never truncated, and a symlink at `path` is replaced by the
/// rename, not written through, so it cannot redirect the write onto another
/// file. The staging file removes itself on error.
fn write_staged<T>(
    path: &std::path::Path,
    write: impl FnOnce(&mut std::io::BufWriter<std::fs::File>) -> Result<T, samyama::convert::ConvertError>,
) -> Result<T, samyama::convert::ConvertError> {
    use samyama::convert::ConvertError;
    let io = |p: &std::path::Path, source: std::io::Error| ConvertError::Io { path: p.into(), source };
    let parent = path
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    std::fs::create_dir_all(parent).map_err(|e| io(parent, e))?;
    let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let staging = tempfile::Builder::new()
        .prefix(&format!(".{name}."))
        .suffix(".tmp")
        .tempfile_in(parent)
        .map_err(|e| io(parent, e))?;
    let (file, staged) = staging.into_parts();
    let mut out = std::io::BufWriter::new(file);
    let written = write(&mut out)?;
    let file = out.into_inner().map_err(|e| io(&staged, e.into_error()))?;
    file.sync_all().map_err(|e| io(&staged, e))?;
    staged.persist(path).map_err(|e| io(path, e.error))?;
    Ok(written)
}

/// Whether `a` and `b` name the same file: the same path once symlinks and
/// `.`/`..` are resolved, or, on Unix, the same inode, which catches hard
/// links. A path that does not exist yet -- an output whose directory the
/// writer will create -- is resolved through its nearest existing ancestor,
/// with the rest normalized by name.
fn same_path(a: &std::path::Path, b: &std::path::Path) -> bool {
    fn resolved(p: &std::path::Path) -> Option<std::path::PathBuf> {
        use std::path::Component;
        let mut absolute = if p.is_absolute() { p.to_path_buf() } else { std::env::current_dir().ok()?.join(p) };
        // A dangling symlink does not canonicalize, but what it names is where
        // a write through it lands: follow it, by hand, to its target. Bounded
        // like the OS's own limit, so a loop of links cannot hang this.
        for _ in 0..40 {
            let is_link = std::fs::symlink_metadata(&absolute).map(|m| m.file_type().is_symlink()).unwrap_or(false);
            if !is_link || std::fs::canonicalize(&absolute).is_ok() {
                break;
            }
            let target = std::fs::read_link(&absolute).ok()?;
            absolute = absolute.parent()?.join(target);
        }
        // Walk up to the deepest ancestor that exists, so its symlinks resolve.
        let mut base = absolute.as_path();
        let mut full = loop {
            if let Ok(c) = std::fs::canonicalize(base) {
                break c;
            }
            base = base.parent()?;
        };
        // The rest is walked a component at a time. A `..` can climb back out
        // of a missing directory into ones that exist, so wherever the path so
        // far exists it is canonicalized again, and a symlink met there is
        // followed (`new/../alias/x` with `alias -> real` is `real/x`).
        let tail = absolute.strip_prefix(base).ok()?;
        for part in tail.components() {
            match part {
                Component::CurDir => {}
                Component::ParentDir => {
                    full.pop();
                }
                Component::Normal(name) => full.push(name),
                Component::RootDir | Component::Prefix(_) => return None,
            }
            if let Ok(c) = std::fs::canonicalize(&full) {
                full = c;
            }
        }
        Some(full)
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if let (Ok(ma), Ok(mb)) = (std::fs::metadata(a), std::fs::metadata(b)) {
            if (ma.dev(), ma.ino()) == (mb.dev(), mb.ino()) {
                return true;
            }
        }
    }
    match (resolved(a), resolved(b)) {
        (Some(ra), Some(rb)) => ra == rb,
        _ => a == b,
    }
}

fn cmd_verify(argv: &[String]) -> i32 {
    let flag = |name: &str| argv.iter().position(|a| a == name).and_then(|i| argv.get(i + 1));
    let Some(snapshot) = argv.get(2).filter(|s| !s.starts_with("--")) else {
        eprintln!("usage: samyama verify <snapshot.sgsnap> [--queries <catalog>]");
        return 64;
    };
    if argv.iter().any(|a| a == "--queries") && flag("--queries").is_none() {
        eprintln!("verify: --queries needs a catalog file");
        return 64;
    }

    // An explicit catalog is read first, so an unreadable one is reported as
    // such whatever state the snapshot is in.
    let explicit: Option<(String, Vec<u8>)> = match flag("--queries") {
        None => None,
        Some(p) => match std::fs::read(p) {
            Ok(b) => Some((p.clone(), b)),
            Err(e) => {
                eprintln!("could not read catalog {p}: {e}");
                return 65;
            }
        },
    };

    let header = match std::fs::File::open(snapshot) {
        Ok(f) => samyama::snapshot::peek_header(f),
        Err(e) => {
            eprintln!("could not open {snapshot}: {e}");
            return 66;
        }
    };
    let header = match header {
        Ok(h) => h,
        Err(e) => {
            eprintln!("restore failed before any query ran: {e}");
            return 1;
        }
    };

    let (catalog_path, catalog_bytes) = match (explicit, &header.queries, &header.catalog) {
        (Some(pair), _, _) => pair,
        (None, None, Some(embedded)) => match samyama::snapshot::verify::embedded_catalog_bytes(
            embedded,
        ) {
            Ok(b) => (format!("{snapshot} (embedded)"), b),
            Err(e) => {
                eprintln!("could not read embedded catalog in {snapshot}: {e}");
                return 65;
            }
        },
        (None, None, None) => {
            eprintln!(
                "verify needs --queries <catalog>: {snapshot} names no catalog in its header"
            );
            return 64;
        }
        (None, Some(link), _) => {
            let beside = std::path::Path::new(snapshot)
                .parent()
                .unwrap_or(std::path::Path::new(""))
                .join(&link.file);
            let shown = beside.display().to_string();
            // Refused, not skipped: the header promises this file, and a verify
            // that quietly ran nothing would read as a restore that passed.
            match std::fs::read(&beside) {
                Ok(b) => (shown, b),
                Err(e) => {
                    eprintln!(
                        "{snapshot} names its catalog {:?}, but {shown} cannot be read: \
                         {e}. The pair was published together; fetch the catalog or \
                         pass one with --queries.",
                        link.file
                    );
                    return 66;
                }
            }
        }
    };
    if let Some(link) = &header.queries {
        if let Err(e) = samyama::snapshot::verify::check_queries_ref(link, &catalog_bytes) {
            eprintln!("refusing catalog {catalog_path}: {e}");
            return 1;
        }
    }
    if let Some(embedded) = &header.catalog {
        if let Err((_, _, e)) =
            samyama::snapshot::verify::check_embedded_catalog(embedded, &catalog_bytes)
        {
            eprintln!("refusing catalog {catalog_path}: {e}");
            return 1;
        }
    }

    let catalog: samyama::snapshot::verify::QueryCatalog =
        match serde_json::from_slice(&catalog_bytes) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("could not read catalog {catalog_path}: {e}");
                return 65;
            }
        };

    let mut store = GraphStore::new();
    let file = match std::fs::File::open(snapshot) {
        Ok(f) => f,
        Err(e) => { eprintln!("could not open {snapshot}: {e}"); return 66; }
    };
    if let Err(e) = samyama::snapshot::import_tenant(&mut store, file) {
        // An import that fails is already a failed restore; say so plainly
        // rather than going on to report every query as broken.
        eprintln!("restore failed before any query ran: {e}");
        return 1;
    }

    let report = match samyama::snapshot::verify::verify(&store, &catalog) {
        Ok(r) => r,
        Err(e) => { eprintln!("{e}"); return 65; }
    };

    let total = report.results.len();
    let failed: Vec<_> = report.failed().collect();
    println!("verify {snapshot}");
    // Where the data came from, when a converter recorded it (#1911).
    for src in &header.sources {
        println!(
            "  source {} ({}), sha256 {}, by {}{}",
            src.file,
            src.format,
            src.sha256,
            src.converter,
            if src.mapping.is_some() { ", with a mapping" } else { "" }
        );
    }
    println!("  catalog {catalog_path}: {total} entries");
    if header.queries.is_some() || header.catalog.is_some() {
        println!("  catalog sha256 matches the snapshot header");
    }
    for r in &failed {
        let class = r.failure.expect("failed entries carry a class");
        println!("  FAIL {}  expected {} rows, got {}{}",
                 r.id, r.expected_rows, r.actual_rows,
                 if r.detail.is_empty() { String::new() } else { format!("  [{}]", r.detail) });
        println!("       {}", class.explain());
    }
    if report.everything_empty {
        println!("  FAIL every entry returned zero rows. That is what this catalog \
                  looks like run against an empty graph, so the run is not evidence \
                  of a good restore whatever the expectations say.");
    }
    // Stored answers are re-executed too (#1158): one that disagrees with
    // execution is the worst failure that design has, and verify is where a
    // release finds it. Refused, not skipped, when the header promises a file
    // that is not there.
    let mut results_ok = true;
    if let Some(link) = &header.results {
        let beside = std::path::Path::new(snapshot)
            .parent()
            .unwrap_or(std::path::Path::new(""))
            .join(&link.file);
        let shown = beside.display().to_string();
        match std::fs::read(&beside)
            .map_err(|e| {
                format!(
                    "{snapshot} names results {:?}, but {shown} cannot be read: {e}",
                    link.file
                )
            })
            .and_then(|b| samyama::snapshot::results::read_checked(&b, &header))
        {
            Err(e) => {
                println!("  FAIL results: {e}");
                results_ok = false;
            }
            Ok(file) => {
                print!("  ");
                print_results_summary(&shown, &file);
                let problems = samyama::snapshot::results::reverify(&store, &file);
                for p in &problems {
                    println!("  FAIL {p}");
                }
                if problems.is_empty() {
                    println!("  OK  {} stored results reproduced", file.entries.len());
                } else {
                    results_ok = false;
                }
            }
        }
    }

    if report.is_ok() && results_ok {
        println!("  OK  {total} entries reproduced");
        0
    } else if report.is_ok() {
        1
    } else {
        println!("  {} of {total} entries failed", failed.len().max(1));
        1
    }
}

/// `samyama eval-gen <snapshot.sgsnap> --out <eval.sgqueries> [--count N] [--seed S]`
///
/// Generates an evaluation set from the snapshot's graph (ML-14, #1772):
/// templated questions with gold answers the engine computed, difficulty
/// labels and unanswerable items, as a question catalog `verify` can re-check.
/// Exits 0 when the file was written, even short of `--count` (the report says
/// why); 64 on usage, 66 if the snapshot cannot be opened, 74 if the output
/// cannot be written, 1 on any other failure.
fn cmd_eval_gen(argv: &[String]) -> i32 {
    const USAGE: &str = "usage: samyama eval-gen <snapshot.sgsnap> --out <eval.sgqueries> \
                         [--count N] [--seed S]";
    let flag = |name: &str| argv.iter().position(|a| a == name).and_then(|i| argv.get(i + 1));
    let Some(snapshot) = argv.get(2).filter(|s| !s.starts_with("--")) else {
        eprintln!("{USAGE}");
        return 64;
    };
    let Some(out) = flag("--out") else {
        eprintln!("eval-gen needs --out <eval.sgqueries>\n{USAGE}");
        return 64;
    };
    let number = |name: &str| -> Result<Option<u64>, String> {
        flag(name)
            .map(|raw| raw.parse::<u64>().map_err(|_| format!("{name} {raw:?} is not a whole number >= 0")))
            .transpose()
    };
    let mut opts = samyama::snapshot::eval_gen::EvalGenOptions::default();
    match (number("--count"), number("--seed")) {
        (Ok(count), Ok(seed)) => {
            if let Some(c) = count {
                opts.count = c as usize;
            }
            if let Some(s) = seed {
                opts.seed = s;
            }
        }
        (Err(e), _) | (_, Err(e)) => {
            eprintln!("{e}\n{USAGE}");
            return 64;
        }
    }

    let file = match std::fs::File::open(snapshot) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("could not open {snapshot}: {e}");
            return 66;
        }
    };
    let mut store = GraphStore::new();
    if let Err(e) = samyama::snapshot::import_tenant(&mut store, file) {
        eprintln!("could not restore {snapshot}: {e}");
        return 1;
    }
    let set = match samyama::snapshot::eval_gen::generate(&store, &opts) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("could not generate from {snapshot}: {e}");
            return 1;
        }
    };
    let mut catalog = set.catalog;
    catalog.tenant = std::fs::File::open(snapshot)
        .ok()
        .and_then(|f| samyama::snapshot::peek_header(f).ok())
        .map(|h| h.tenant);
    let json = match serde_json::to_string_pretty(&catalog) {
        Ok(j) => j,
        Err(e) => {
            eprintln!("could not serialise the set: {e}");
            return 1;
        }
    };
    if let Err(e) = std::fs::write(out, &json) {
        eprintln!("could not write {out}: {e}");
        return 74;
    }
    let r = &set.report;
    println!("wrote {out}: {} of {} questions (seed {})", r.generated, r.requested, opts.seed);
    for (d, n) in &r.by_difficulty {
        println!("  {d:<13} {n}");
    }
    println!("  {:<13} {}", "unanswerable", r.unanswerable);
    for (t, n) in &r.by_template {
        println!("    {t:<34} {n}");
    }
    println!("  {} candidate(s) tried and not kept", r.rejected);
    for s in &r.shortfall {
        println!("  short: {s}");
    }
    let problems = samyama::snapshot::verify::kg08_conformance(&catalog);
    if problems.is_empty() {
        println!("  KG-08: meets the catalog shape (>=30 questions, difficulty labels, unanswerable items)");
    } else {
        for p in problems {
            println!("  KG-08: {p}");
        }
    }
    0
}

/// `samyama catalog-build <snapshot.sgsnap> --queries <queries.json> --out <catalog> [--link | --embed] [--release]`
///
/// Runs a list of queries against a snapshot and records what they returned, so
/// the snapshot can later prove it still returns it.
///
/// The catalog is stamped with the snapshot's tenant and with `publishable`,
/// which is `true` only under `--release` (#1159). Private by default:
/// `catalog-gate` refuses any other catalog for publication, and whether to
/// release is decided here, explicitly, never inferred from the tenant's name.
///
/// `--link` then rewrites the snapshot's header to name the catalog and its
/// SHA-256 (#1154), while `--embed` writes the catalog directly into the
/// snapshot's `catalog` header field (#2680) so data, style and queries travel
/// in one file. Only line 0 changes; the snapshot is rewritten beside itself
/// and renamed into place.
/// Rebuild with `--link` or `--embed` whenever the catalog changes -- the old
/// digest no longer matches, which is the point.
fn cmd_catalog_build(argv: &[String]) -> i32 {
    let flag = |name: &str| argv.iter().position(|a| a == name).and_then(|i| argv.get(i + 1));
    let Some(snapshot) = argv.get(2).filter(|s| !s.starts_with("--")) else {
        eprintln!("usage: samyama catalog-build <snapshot.sgsnap> --queries <queries.json> \
                   --out <catalog.sgqueries> [--link | --embed] [--release]");
        return 64;
    };
    let link = argv.iter().any(|a| a == "--link");
    let embed = argv.iter().any(|a| a == "--embed");
    if link && embed {
        eprintln!(
            "catalog-build: --link and --embed are mutually exclusive; a snapshot \
             carries either an embedded catalog or a link to a separate file"
        );
        return 64;
    }
    let release = argv.iter().any(|a| a == "--release");
    let (Some(queries_path), Some(out)) = (flag("--queries"), flag("--out")) else {
        eprintln!("catalog-build needs --queries <queries.json> and --out <catalog.json>");
        return 64;
    };

    // Input shape: [{"id", "cypher", "unanswerable"?, "params"?}, ...]
    use samyama::snapshot::verify::QuerySpec;
    let queries: Vec<QuerySpec> = match std::fs::File::open(queries_path)
        .map_err(|e| e.to_string())
        .and_then(|f| serde_json::from_reader(f).map_err(|e| e.to_string()))
    {
        Ok(q) => q,
        Err(e) => { eprintln!("could not read {queries_path}: {e}"); return 65; }
    };

    let mut store = GraphStore::new();
    let file = match std::fs::File::open(snapshot) {
        Ok(f) => f,
        Err(e) => { eprintln!("could not open {snapshot}: {e}"); return 66; }
    };
    if let Err(e) = samyama::snapshot::import_tenant(&mut store, file) {
        eprintln!("could not restore {snapshot}: {e}");
        return 1;
    }
    // The snapshot restored, so its header reads; a failure here only loses
    // the informational tenant stamp.
    let tenant = std::fs::File::open(snapshot)
        .ok()
        .and_then(|f| samyama::snapshot::peek_header(f).ok())
        .map(|h| h.tenant);

    match samyama::snapshot::verify::build_catalog(&store, &queries, &[]) {
        Err(e) => { eprintln!("{e}"); 1 }
        Ok(mut catalog) => {
            // A release catalog leaves the building, and its sample values
            // are excerpts of the graph: one taken from a row that may not be
            // redistributed fails the check an export of that row fails
            // (#1159, TRUST-03). A private build is not refused.
            if release {
                let withheld =
                    samyama::snapshot::verify::withheld_samples(&store, &catalog.entries);
                if !withheld.is_empty() {
                    for w in &withheld {
                        eprintln!("refused: {w}");
                    }
                    eprintln!(
                        "not written: {} sample value(s) come from rows that may not be \
                         redistributed, and --release was given",
                        withheld.len()
                    );
                    return 1;
                }
            }
            catalog.tenant = tenant;
            catalog.publishable = Some(release);
            let json = serde_json::to_string_pretty(&catalog).expect("serialize");
            if embed {
                if let Err(e) = samyama::snapshot::check_embedded_catalog_limits(&catalog) {
                    eprintln!("could not embed catalog into {snapshot}: {e}");
                    return 65;
                }
            }
            if let Err(e) = std::fs::write(out, &json) {
                eprintln!("could not write {out}: {e}");
                return 74;
            }
            println!(
                "wrote {out}: {} entries, {}",
                catalog.entries.len(),
                if release {
                    "publishable (--release)"
                } else {
                    "private (not built with --release)"
                }
            );
            if link {
                return link_catalog(snapshot, out, json.as_bytes());
            }
            if embed {
                return embed_built_catalog(snapshot, &catalog, json.as_bytes());
            }
            0
        }
    }
}

/// Why `entries` may not be published from `snap`: each sample value that is
/// an excerpt of a row marked not redistributable, or why the snapshot could
/// not be read to tell. Empty when there is nothing to refuse.
fn withheld_sample_reasons(
    snap: &str,
    entries: &[samyama::snapshot::verify::CatalogEntry],
) -> Vec<String> {
    let mut store = GraphStore::new();
    let restored = std::fs::File::open(snap)
        .map_err(|e| e.to_string())
        .and_then(|f| samyama::snapshot::import_tenant(&mut store, f).map_err(|e| e.to_string()));
    match restored {
        Err(e) => vec![format!(
            "cannot restore {snap} to check the samples against it: {e}"
        )],
        Ok(_) => samyama::snapshot::verify::withheld_samples(&store, entries),
    }
}

/// Record `catalog` in `snapshot`'s header by name and SHA-256 (#1154).
fn link_catalog(snapshot: &str, catalog: &str, bytes: &[u8]) -> i32 {
    use std::path::Path;
    let Some(file) = Path::new(catalog).file_name().and_then(|f| f.to_str()) else {
        eprintln!("cannot link {catalog}: it has no file name");
        return 64;
    };
    let dir_of = |p: &str| {
        let parent = Path::new(p).parent().unwrap_or(Path::new(""));
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        std::fs::canonicalize(parent).ok()
    };
    if dir_of(snapshot) != dir_of(catalog) {
        // The header records a bare name, resolved beside the snapshot. Linked
        // from elsewhere it still checks a catalog passed with --queries, but
        // verify cannot find it on its own until the two are side by side.
        eprintln!(
            "note: {catalog} is not beside {snapshot}; publish them together, \
             or verify will need --queries"
        );
    }
    let queries = samyama::snapshot::format::QueriesRef {
        file: file.to_string(),
        sha256: samyama::snapshot::verify::queries_sha256(bytes),
    };

    let tmp = format!("{snapshot}.link.tmp");
    let result = std::fs::File::open(snapshot)
        .map_err(|e| e.to_string())
        .and_then(|src| {
            let dst = std::fs::File::create(&tmp).map_err(|e| e.to_string())?;
            let mut dst = std::io::BufWriter::new(dst);
            samyama::snapshot::relink_queries(BufReader::new(src), &mut dst, Some(queries.clone()))
                .map_err(|e| e.to_string())?;
            use std::io::Write;
            dst.flush().map_err(|e| e.to_string())
        })
        .and_then(|()| std::fs::rename(&tmp, snapshot).map_err(|e| e.to_string()));
    match result {
        Ok(()) => {
            println!("linked {snapshot} -> {file} (sha256 {})", queries.sha256);
            0
        }
        Err(e) => {
            let _ = std::fs::remove_file(&tmp);
            eprintln!("could not link {catalog} into {snapshot}: {e}");
            74
        }
    }
}

/// Embed `catalog` directly into `snapshot`'s `catalog` header field (#2680).
fn embed_built_catalog(
    snapshot: &str,
    catalog: &samyama::snapshot::verify::QueryCatalog,
    bytes: &[u8],
) -> i32 {
    let sha = samyama::snapshot::verify::queries_sha256(bytes);
    let tmp = format!("{snapshot}.embed.tmp");
    let result = std::fs::File::open(snapshot)
        .map_err(|e| e.to_string())
        .and_then(|src| {
            let dst = std::fs::File::create(&tmp).map_err(|e| e.to_string())?;
            let mut dst = std::io::BufWriter::new(dst);
            samyama::snapshot::embed_catalog(BufReader::new(src), &mut dst, Some(catalog))
                .map_err(|e| e.to_string())?;
            use std::io::Write;
            dst.flush().map_err(|e| e.to_string())
        })
        .and_then(|()| std::fs::rename(&tmp, snapshot).map_err(|e| e.to_string()));
    match result {
        Ok(()) => {
            println!(
                "embedded catalog into {snapshot} ({} entries, sha256 {sha})",
                catalog.entries.len()
            );
            0
        }
        Err(e) => {
            let _ = std::fs::remove_file(&tmp);
            eprintln!("could not embed catalog into {snapshot}: {e}");
            74
        }
    }
}

/// `samyama catalog-gate [<catalog>] [--allow-observed --signoff <text>] [--kg08] [--snapshot <snapshot.sgsnap>]`
///
/// Refuses to publish a catalog drawn from traffic without an explicit flag,
/// and scans every question and every parameter sample for personal data
/// (#1159). `--allow-observed` is a usage error without `--signoff`; the text
/// is printed as a `SIGNOFF` line bound to the catalog's SHA-256, so the
/// release log records who approved which file. It is not written into the
/// catalog: that would change the bytes a linked snapshot's header vouches for.
///
/// Refuses, too, a catalog not stamped `publishable` by `catalog-build
/// --release`, including one that predates the stamp. No flag here overrides
/// that; the decision to release is made when the catalog is built. A parameter sample is a data excerpt: it exists so the build-time
/// execution gate has something to run, and on a KG holding personal data it is
/// a real value about to be published.
///
/// With `--snapshot`, also refuses a pair that does not match: the snapshot's
/// header must name this catalog's SHA-256 (#1154). A pair published unlinked
/// is one whose mismatch nothing downstream can detect.
fn cmd_catalog_gate(argv: &[String]) -> i32 {
    use samyama::snapshot::publish_gate::gate;
    let explicit_path = argv.get(2).filter(|s| !s.starts_with("--"));
    let allow_observed = argv.iter().any(|a| a == "--allow-observed");
    let signoff_arg = argv
        .iter()
        .position(|a| a == "--signoff")
        .map(|i| argv.get(i + 1).map(String::as_str));
    if signoff_arg == Some(None) {
        eprintln!("catalog-gate: --signoff needs the sign-off text");
        return 64;
    }
    let signoff = if allow_observed {
        match samyama::snapshot::publish_gate::signoff_text(signoff_arg.flatten()) {
            Ok(t) => Some(t),
            Err(e) => {
                eprintln!("catalog-gate: {e}");
                return 64;
            }
        }
    } else {
        None
    };
    let snapshot = argv
        .iter()
        .position(|a| a == "--snapshot")
        .map(|i| argv.get(i + 1));
    if snapshot == Some(None) {
        eprintln!("catalog-gate: --snapshot needs a snapshot file");
        return 64;
    }

    let (shown_path, bytes, catalog) = match (explicit_path, snapshot) {
        (Some(path), _) => {
            let bytes = match std::fs::read(path) {
                Ok(b) => b,
                Err(e) => {
                    eprintln!("could not read {path}: {e}");
                    return 65;
                }
            };
            let catalog: samyama::snapshot::verify::QueryCatalog =
                match serde_json::from_slice(&bytes) {
                    Ok(c) => c,
                    Err(e) => {
                        eprintln!("could not read {path}: {e}");
                        return 65;
                    }
                };
            (path.clone(), bytes, catalog)
        }
        (None, Some(Some(snap))) => {
            let header = match std::fs::File::open(snap) {
                Ok(f) => samyama::snapshot::peek_header(f),
                Err(e) => {
                    eprintln!("could not open {snap}: {e}");
                    return 66;
                }
            };
            let header = match header {
                Ok(h) => h,
                Err(e) => {
                    eprintln!("cannot read the header of {snap}: {e}");
                    return 1;
                }
            };
            let Some(embedded) = header.catalog else {
                eprintln!(
                    "catalog-gate needs a catalog file or an embedded catalog in {snap}\n\
                     usage: samyama catalog-gate [<catalog>] [--allow-observed --signoff <text>] \
                     [--kg08] [--snapshot <snapshot.sgsnap>]"
                );
                return 64;
            };
            let bytes = match samyama::snapshot::verify::embedded_catalog_bytes(&embedded) {
                Ok(b) => b,
                Err(e) => {
                    eprintln!("could not read embedded catalog in {snap}: {e}");
                    return 65;
                }
            };
            (format!("{snap} (embedded)"), bytes, embedded)
        }
        _ => {
            eprintln!(
                "usage: samyama catalog-gate [<catalog>] [--allow-observed --signoff <text>] \
                 [--kg08] [--snapshot <snapshot.sgsnap>]"
            );
            return 64;
        }
    };
    let path = &shown_path;

    let mut texts: Vec<(String, String)> = Vec::new();
    for e in &catalog.entries {
        texts.push((e.id.clone(), e.cypher.clone()));
        for p in &e.params {
            texts.push((format!("{}.params.{}", e.id, p.name), p.sample.to_string()));
        }
    }

    let mut v = gate(catalog.provenance, &texts, allow_observed);
    if let Some(r) = samyama::snapshot::publish_gate::release_refusal(catalog.publishable) {
        v.reasons.push(r);
        v.publishable = false;
    }
    // Every published template carries the work it did at build time, or a
    // caller's value could not be held to a ceiling (#1156).
    let unmetered: Vec<&str> = catalog
        .entries
        .iter()
        .filter(|e| e.work.is_none())
        .map(|e| e.id.as_str())
        .collect();
    if !unmetered.is_empty() {
        v.reasons.push(format!(
            "{} entr{} record no work ({}), so a call could not be held to a cost \
             ceiling. The catalog was built before #1156; rebuild it with \
             `samyama catalog-build`.",
            unmetered.len(),
            if unmetered.len() == 1 { "y" } else { "ies" },
            unmetered.join(", ")
        ));
        v.publishable = false;
    }
    println!("catalog-gate {path}");
    println!("  provenance: {:?}, {} entries", catalog.provenance, catalog.entries.len());
    println!("  digest: {}", samyama::snapshot::verify::catalog_digest(
        &serde_json::to_string(&catalog).unwrap_or_default()));
    let sha256 = samyama::snapshot::verify::queries_sha256(&bytes);
    println!("  sha256: {sha256}");
    println!(
        "  release: {}, tenant: {}",
        match catalog.publishable {
            Some(true) => "publishable",
            Some(false) => "private",
            None => "unstamped",
        },
        catalog.tenant.as_deref().unwrap_or("unrecorded")
    );
    if let Some(t) = &signoff {
        println!(
            "  SIGNOFF {:?} catalog sha256 {sha256}: {t}",
            catalog.provenance
        );
    }
    let mut pair_refusal: Option<String> = None;
    if let Some(Some(snap)) = snapshot {
        let header = match std::fs::File::open(snap) {
            Ok(f) => samyama::snapshot::peek_header(f),
            Err(e) => {
                eprintln!("could not open {snap}: {e}");
                return 66;
            }
        };
        // A snapshot carrying agent memory is never published, however it was
        // exported (#2242): the header lists every label in the file.
        if let Ok(h) = &header {
            let memory: Vec<&str> = h
                .labels
                .iter()
                .map(String::as_str)
                .filter(|l| samyama::agent::memory_labels::is_memory_label(l))
                .collect();
            if !memory.is_empty() {
                v.reasons.push(format!(
                    "{snap} holds agent memory ({}), which is never published; \
                     export it without --include-agent-memory",
                    memory.join(", ")
                ));
                v.publishable = false;
            }
        }
        let linked = match header {
            Err(e) => Err(format!("cannot read the header of {snap}: {e}")),
            Ok(h) => match (&h.queries, &h.catalog) {
                (Some(_), Some(_)) => Err(format!(
                    "{snap} carries both `catalog` (embedded) and `queries` (linked sidecar); \
                     only one is allowed"
                )),
                (Some(link), None) => samyama::snapshot::verify::check_queries_ref(link, &bytes),
                (None, Some(embedded)) => {
                    samyama::snapshot::verify::check_embedded_catalog(embedded, &bytes)
                        .map(|_| ())
                        .map_err(|(_, _, e)| e)
                }
                (None, None) => Err(format!(
                    "{snap} names no catalog in its header, so a mismatched pair would go \
                     undetected. Link them with `samyama catalog-build ... --link`, or embed \
                     one with `samyama catalog-build ... --embed`."
                )),
            },
        };
        match linked {
            Ok(()) => println!("  snapshot {snap} names this catalog"),
            Err(e) => pair_refusal = Some(e),
        }
        // The pair is checked, so the graph is at hand: check the samples
        // against it too, which also covers a catalog edited after its build
        // (#1159, TRUST-03).
        let withheld = withheld_sample_reasons(snap, &catalog.entries);
        if !withheld.is_empty() {
            v.reasons.extend(withheld);
            v.publishable = false;
        }
    }

    // KG-08 conformance, reported always and enforced on request. Reported
    // always because a catalog that does not meet it is still worth publishing
    // and the gap should be visible; enforced on request because KG-08 is a
    // release requirement rather than a safety one.
    let kg08 = samyama::snapshot::verify::kg08_conformance(&catalog);
    for p in &kg08 {
        println!("  KG-08 {p}");
    }
    let require_kg08 = argv.iter().any(|a| a == "--kg08");
    if require_kg08 && !kg08.is_empty() {
        println!("  REFUSED {} KG-08 problem(s), and --kg08 was given", kg08.len());
        return 1;
    }
    for f in &v.findings {
        println!("  FINDING {:<16} in {}  {}", f.kind, f.where_, f.excerpt);
    }
    for r in v.reasons.iter().chain(&pair_refusal) {
        println!("  REFUSED {r}");
    }
    if v.publishable && pair_refusal.is_none() {
        println!("  OK  publishable");
        0
    } else {
        1
    }
}

fn demo_property_graph() {
    println!("=== Demo 1: Property Graph ===");
    let mut store = GraphStore::new();

    let alice = store.create_node("Person");
    let _ = store.set_node_property("default", alice, "name", "Alice");
    let _ = store.set_node_property("default", alice, "age", 30i64);
    println!("Created Person: Alice");

    let bob = store.create_node("Person");
    let _ = store.set_node_property("default", bob, "name", "Bob");
    let _ = store.set_node_property("default", bob, "age", 25i64);
    println!("Created Person: Bob");

    store.create_edge(alice, bob, "KNOWS").unwrap();
    println!("Created: Alice -[KNOWS]-> Bob");
    println!("Total nodes: {}, edges: {}", store.node_count(), store.edge_count());
}

fn demo_cypher_queries() {
    println!("\n=== Demo 2: OpenCypher Queries ===");
    let mut store = GraphStore::new();

    let alice = store.create_node("Person");
    let _ = store.set_node_property("default", alice, "name", "Alice");
    let _ = store.set_node_property("default", alice, "age", 30i64);

    let bob = store.create_node("Person");
    let _ = store.set_node_property("default", bob, "name", "Bob");
    let _ = store.set_node_property("default", bob, "age", 25i64);

    store.create_edge(alice, bob, "KNOWS").unwrap();

    let engine = QueryEngine::new();
    if let Ok(result) = engine.execute("MATCH (n:Person) RETURN n", &store) {
        println!("Query executed: Found {} persons", result.len());
    }
}

/// Build a synthetic social network with rich schema.
///
/// Creates 6 node labels (Person, Company, City, Post, Comment, Tag) and
/// 8 edge types (KNOWS, WORKS_AT, LIVES_IN, WROTE, COMMENTED, REPLIED_TO,
/// LIKES, HAS_TAG) for a total of ~5,250 nodes and ~10,000 edges.
fn build_social_network(store: &mut GraphStore) {
    println!("Building synthetic social network...");

    // --- Reference data ---
    let first_names = [
        "Alice", "Bob", "Carol", "David", "Eve", "Frank", "Grace", "Hank",
        "Iris", "Jack", "Karen", "Leo", "Mia", "Noah", "Olivia", "Paul",
        "Quinn", "Rosa", "Sam", "Tara", "Uma", "Vic", "Wendy", "Xander",
        "Yara", "Zane",
    ];
    let last_names = [
        "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller",
        "Davis", "Rodriguez", "Martinez", "Anderson", "Taylor", "Thomas",
        "Moore", "Jackson", "Martin", "Lee", "Perez", "Thompson", "White",
    ];
    let city_data = [
        ("New York", "US", 8_336_817i64), ("Los Angeles", "US", 3_979_576),
        ("Chicago", "US", 2_693_976), ("Houston", "US", 2_320_268),
        ("San Francisco", "US", 873_965), ("Seattle", "US", 737_015),
        ("Austin", "US", 978_908), ("Boston", "US", 675_647),
        ("Denver", "US", 715_522), ("Portland", "US", 652_503),
        ("London", "UK", 8_982_000), ("Manchester", "UK", 553_230),
        ("Edinburgh", "UK", 524_930), ("Berlin", "DE", 3_644_826),
        ("Munich", "DE", 1_471_508), ("Hamburg", "DE", 1_841_179),
        ("Paris", "FR", 2_161_000), ("Lyon", "FR", 513_275),
        ("Toronto", "CA", 2_794_356), ("Vancouver", "CA", 662_248),
        ("Sydney", "AU", 5_312_163), ("Melbourne", "AU", 5_078_193),
        ("Tokyo", "JP", 13_960_000), ("Singapore", "SG", 5_454_000),
        ("Bangalore", "IN", 8_443_675), ("Mumbai", "IN", 12_442_373),
        ("São Paulo", "BR", 12_325_232), ("Dublin", "IE", 544_107),
        ("Amsterdam", "NL", 872_680), ("Stockholm", "SE", 975_551),
    ];
    let company_data = [
        ("Acme Corp", "Technology", 5000i64), ("GlobalBank", "Finance", 12000),
        ("MediCare Plus", "Healthcare", 3500), ("EcoEnergy", "Energy", 2200),
        ("DataStream", "Technology", 800), ("CloudNine", "Technology", 1500),
        ("BioGenesis", "Healthcare", 4200), ("QuantumLeap", "Technology", 350),
        ("GreenField", "Agriculture", 6000), ("SkyRoute", "Logistics", 9000),
        ("NexGen AI", "Technology", 600), ("FinEdge", "Finance", 2800),
        ("UrbanBuild", "Construction", 7500), ("MediaPulse", "Media", 1200),
        ("AeroSpace X", "Aerospace", 4500), ("FoodChain", "Retail", 15000),
        ("CyberShield", "Security", 900), ("EduPath", "Education", 1800),
        ("TravelWise", "Travel", 3200), ("PharmaCore", "Healthcare", 5500),
    ];
    let tags = [
        "rust", "python", "javascript", "database", "graphdb", "ai",
        "machinelearning", "cloud", "devops", "kubernetes", "startup",
        "opensource", "performance", "security", "data", "engineering",
        "product", "design", "career", "remote",
    ];
    let post_topics = [
        "Just shipped a new feature for our graph database!",
        "Thoughts on knowledge graphs vs vector databases?",
        "Anyone using Cypher in production? Share your experience!",
        "The future of AI-native databases",
        "Graph algorithms that changed how we think about data",
        "Why property graphs beat RDF for most use cases",
        "Performance tuning tips for large-scale graph traversals",
        "How we reduced query latency by 10x with late materialization",
        "Building a real-time fraud detection system with graphs",
        "Open-source graph databases: a comparison",
        "The rise of multi-model databases",
        "Why every data engineer should learn graph theory",
        "Scaling graph analytics to billions of edges",
        "Our journey from PostgreSQL to a native graph database",
        "Community detection algorithms explained simply",
        "Vector search meets graph traversal: the best of both worlds",
        "What I learned building a distributed graph database in Rust",
        "Graph-powered recommendation engines",
        "The inverted LLM pattern: let graphs handle the data",
        "LDBC benchmark results: what they really mean",
    ];

    // --- Phase 1: Create City nodes ---
    let mut city_ids: Vec<NodeId> = Vec::with_capacity(30);
    for (name, country, population) in &city_data {
        let id = store.create_node("City");
        let _ = store.set_node_property("default", id, "name", *name);
        let _ = store.set_node_property("default", id, "country", *country);
        let _ = store.set_node_property("default", id, "population", *population);
        city_ids.push(id);
    }

    // --- Phase 2: Create Company nodes ---
    let mut company_ids: Vec<NodeId> = Vec::with_capacity(20);
    for (i, (name, industry, size)) in company_data.iter().enumerate() {
        let id = store.create_node("Company");
        let _ = store.set_node_property("default", id, "name", *name);
        let _ = store.set_node_property("default", id, "industry", *industry);
        let _ = store.set_node_property("default", id, "employees", *size);
        let _ = store.set_node_property("default", id, "founded", 1990i64 + (i as i64 * 3) % 35);
        // LOCATED_IN edge: company → city
        let city = city_ids[i % city_ids.len()];
        let _ = store.create_edge(id, city, "LOCATED_IN");
        company_ids.push(id);
    }

    // --- Phase 3: Create Tag nodes ---
    let mut tag_ids: Vec<NodeId> = Vec::with_capacity(20);
    for tag in &tags {
        let id = store.create_node("Tag");
        let _ = store.set_node_property("default", id, "name", *tag);
        tag_ids.push(id);
    }

    // --- Phase 4: Create Person nodes ---
    let num_persons = 200;
    let mut person_ids: Vec<NodeId> = Vec::with_capacity(num_persons);
    for i in 0..num_persons {
        let first = first_names[i % first_names.len()];
        let last = last_names[i / first_names.len() % last_names.len()];
        let id = store.create_node("Person");
        let _ = store.set_node_property("default", id, "name", format!("{} {}", first, last));
        let _ = store.set_node_property("default", id, "age", 22i64 + (i as i64 * 7) % 45);
        let _ = store.set_node_property("default", id, "email", format!("{}.{}@example.com", first.to_lowercase(), last.to_lowercase()));
        // LIVES_IN edge: person → city
        let city = city_ids[i % city_ids.len()];
        let _ = store.create_edge(id, city, "LIVES_IN");
        // WORKS_AT edge: person → company
        let company = company_ids[i % company_ids.len()];
        if let Ok(eid) = store.create_edge(id, company, "WORKS_AT") {
            store.set_edge_property_sparse(eid, "since", PropertyValue::Integer(2015i64 + (i as i64 * 3) % 11));
            store.set_edge_property_sparse(eid, "role", PropertyValue::String(match i % 5 {
                0 => "Engineer",
                1 => "Manager",
                2 => "Analyst",
                3 => "Designer",
                _ => "Director",
            }.to_string()));
        }
        person_ids.push(id);
    }

    // --- Phase 5: KNOWS edges (social connections) ---
    let mut knows_count = 0usize;
    for i in 0..num_persons {
        // Each person knows 5-8 others (deterministic spread)
        let degree = 5 + i % 4;
        for d in 0..degree {
            let j = (i + 1 + d * 7 + i * 3) % num_persons;
            if i != j {
                if store.create_edge(person_ids[i], person_ids[j], "KNOWS").is_ok() {
                    knows_count += 1;
                }
            }
        }
    }

    // --- Phase 6: Create Post nodes ---
    let num_posts = 2000;
    let mut post_ids: Vec<NodeId> = Vec::with_capacity(num_posts);
    for i in 0..num_posts {
        let id = store.create_node("Post");
        {
            let topic = post_topics[i % post_topics.len()];
            let repeat = i / post_topics.len();
            let title = if repeat == 0 {
                topic.to_string()
            } else {
                format!("{} #{}", topic, repeat + 1)
            };
            let _ = store.set_node_property("default", id, "title", title.as_str());
            let _ = store.set_node_property("default", id, "content", format!("{}. This is post #{} with detailed thoughts on the topic.", topic, i));
            let _ = store.set_node_property("default", id, "created_at", 1700000000000i64 + (i as i64 * 3_600_000));
            let _ = store.set_node_property("default", id, "views", (i as i64 * 17) % 5000);
        }
        // WROTE edge: person → post
        let author = person_ids[i % num_persons];
        let _ = store.create_edge(author, id, "WROTE");
        // HAS_TAG edges: 1-3 tags per post
        let num_tags = 1 + i % 3;
        for t in 0..num_tags {
            let tag = tag_ids[(i + t * 7) % tag_ids.len()];
            let _ = store.create_edge(id, tag, "HAS_TAG");
        }
        post_ids.push(id);
    }

    // --- Phase 7: Create Comment nodes ---
    let num_comments = 3000;
    let mut comment_ids: Vec<NodeId> = Vec::with_capacity(num_comments);
    for i in 0..num_comments {
        let id = store.create_node("Comment");
        let _ = store.set_node_property("default", id, "text", format!("Comment #{}: Great point! Here are my thoughts...", i));
        let _ = store.set_node_property("default", id, "created_at", 1700100000000i64 + (i as i64 * 1_800_000));
        // WROTE edge: person → comment
        let author = person_ids[i % num_persons];
        let _ = store.create_edge(author, id, "WROTE");
        // COMMENTED edge: comment → post (most comments reply to posts)
        if i % 3 != 0 || comment_ids.is_empty() {
            let post = post_ids[i % num_posts];
            let _ = store.create_edge(id, post, "COMMENTED");
        } else {
            // REPLIED_TO edge: comment → comment (threaded replies)
            let parent = comment_ids[(i * 7) % comment_ids.len()];
            let _ = store.create_edge(id, parent, "REPLIED_TO");
        }
        comment_ids.push(id);
    }

    // --- Phase 8: LIKES edges (person → post) ---
    let mut likes_count = 0usize;
    for i in 0..num_persons {
        // Each person likes 5-15 posts
        let num_likes = 5 + (i * 7) % 11;
        for l in 0..num_likes {
            let post = post_ids[(i * 13 + l * 37) % num_posts];
            if store.create_edge(person_ids[i], post, "LIKES").is_ok() {
                likes_count += 1;
            }
        }
    }

    let total_nodes = city_ids.len() + company_ids.len() + tag_ids.len()
        + person_ids.len() + post_ids.len() + comment_ids.len();
    println!("  Schema: 6 labels (Person, Company, City, Post, Comment, Tag)");
    println!("          8 edge types (KNOWS, WORKS_AT, LIVES_IN, LOCATED_IN, WROTE, COMMENTED, REPLIED_TO, LIKES, HAS_TAG)");
    println!("  Nodes:  {} Person, {} Company, {} City, {} Tag, {} Post, {} Comment",
             person_ids.len(), company_ids.len(), city_ids.len(),
             tag_ids.len(), post_ids.len(), comment_ids.len());
    println!("  Edges:  {} KNOWS, {} LIKES, {} Posts, {} Comments (total: {})",
             knows_count, likes_count, num_posts, num_comments,
             store.edge_count());
    println!("  Total:  {} nodes, {} edges", total_nodes, store.edge_count());
}

/// Load a single LDBC Graphalytics dataset into the graph store.
///
/// `max_vertices` caps the number of vertices loaded (edges are only created
/// when both endpoints are in the loaded set).
fn load_graphalytics_dataset(
    store: &mut GraphStore,
    dataset: &str,
    directed: bool,
    max_vertices: Option<usize>,
) -> bool {
    let data_dir = std::path::Path::new("data/graphalytics");

    // Try subdirectory first (XS layout), then flat (S-size tar extraction)
    let sub_v = data_dir.join(dataset).join(format!("{}.v", dataset));
    let sub_e = data_dir.join(dataset).join(format!("{}.e", dataset));
    let flat_v = data_dir.join(format!("{}.v", dataset));
    let flat_e = data_dir.join(format!("{}.e", dataset));

    let (v_path, e_path) = if sub_v.exists() && sub_e.exists() {
        (sub_v, sub_e)
    } else if flat_v.exists() && flat_e.exists() {
        (flat_v, flat_e)
    } else {
        println!("  Dataset '{}' not found in data/graphalytics/", dataset);
        println!("  Download with: ./scripts/download_graphalytics.sh --size S");
        return false;
    };

    let limit_str = match max_vertices {
        Some(n) => format!(" (limit: {} vertices)", n),
        None => String::new(),
    };
    println!("Loading LDBC Graphalytics: {}{}...", dataset, limit_str);

    // Phase 1: Read vertices
    let mut vid_to_node: HashMap<u64, NodeId> = HashMap::new();
    if let Ok(file) = File::open(&v_path) {
        let reader = BufReader::new(file);
        for line in reader.lines().filter_map(|l| l.ok()) {
            if let Some(cap) = max_vertices {
                if vid_to_node.len() >= cap {
                    break;
                }
            }
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if let Ok(vid) = trimmed.parse::<u64>() {
                let node_id = store.create_node("Vertex");
                let _ = store.set_node_property("default", node_id, "vid", vid as i64);
                let _ = store.set_node_property("default", node_id, "dataset", dataset);
                vid_to_node.insert(vid, node_id);
            }
        }
    }

    // Phase 2: Read edges (only where both endpoints are loaded)
    let edge_type = if directed { "LINKS" } else { "CONNECTS" };
    let mut edge_count: usize = 0;
    if let Ok(file) = File::open(&e_path) {
        let reader = BufReader::new(file);
        for line in reader.lines().filter_map(|l| l.ok()) {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }

            let parts: Vec<&str> = if trimmed.contains('|') {
                trimmed.split('|').collect()
            } else {
                trimmed.split_whitespace().collect()
            };

            if parts.len() < 2 {
                continue;
            }

            let src = match parts[0].parse::<u64>() {
                Ok(v) => v,
                Err(_) => continue,
            };
            let tgt = match parts[1].parse::<u64>() {
                Ok(v) => v,
                Err(_) => continue,
            };

            if let (Some(&s), Some(&t)) = (vid_to_node.get(&src), vid_to_node.get(&tgt)) {
                if let Ok(eid) = store.create_edge(s, t, edge_type) {
                    if parts.len() >= 3 {
                        if let Ok(w) = parts[2].parse::<f64>() {
                            store.set_edge_property_sparse(eid, "weight", PropertyValue::Float(w));
                        }
                    }
                    edge_count += 1;
                }
            }
        }
    }

    println!("  Loaded {} vertices, {} edges ({})",
             vid_to_node.len(), edge_count,
             if directed { "directed" } else { "undirected" });
    true
}

async fn start_server(budget: samyama::persistence::RuntimeBudget) {
    let (mut graph, rx) = GraphStore::with_async_indexing();

    let mut config = ServerConfig::default();
    config.address = std::env::args().find(|a| a.starts_with("--host"))
        .and_then(|_| std::env::args().skip_while(|a| a != "--host").nth(1))
        .unwrap_or_else(|| "127.0.0.1".to_string());
    config.port = std::env::args().find(|a| a.starts_with("--port"))
        .and_then(|_| std::env::args().skip_while(|a| a != "--port").nth(1))
        .and_then(|p| p.parse().ok())
        .unwrap_or(6379);

    // Parse --http-port (HTTP REST API port; default 8080).
    let http_port: u16 = std::env::args()
        .position(|a| a == "--http-port")
        .and_then(|pos| std::env::args().nth(pos + 1))
        .and_then(|p| p.parse().ok())
        .unwrap_or(8080);

    // Origins allowed to call the HTTP API from a browser, and the only origins
    // the Private Network Access opt-in is echoed to. Repeatable `--cors-origin`,
    // or `SAMYAMA_CORS_ORIGINS` as a comma-separated list. Empty by default:
    // before #1328 the server accepted every origin and echoed PNA to whoever
    // asked, so a page on the open web could drive `/api/query`.
    let mut cors_origins: Vec<String> = Vec::new();
    {
        let args: Vec<String> = std::env::args().collect();
        for (i, a) in args.iter().enumerate() {
            if a == "--cors-origin" {
                if let Some(v) = args.get(i + 1) {
                    cors_origins.push(v.clone());
                }
            }
        }
        if let Ok(env) = std::env::var("SAMYAMA_CORS_ORIGINS") {
            cors_origins.extend(
                env.split(',').map(|o| o.trim().to_string()).filter(|o| !o.is_empty()),
            );
        }
    }

    // Largest body the HTTP import routes accept (#336). `--import-max-bytes`
    // or `SAMYAMA_IMPORT_MAX_BYTES`; 1 GiB unless set. The routes used to have
    // axum's 2 MB default, which no bulk import fits in.
    let import_max_bytes: usize = {
        let args: Vec<String> = std::env::args().collect();
        let raw = args
            .iter()
            .position(|a| a == "--import-max-bytes")
            .map(|i| args.get(i + 1).cloned().unwrap_or_default())
            .or_else(|| std::env::var("SAMYAMA_IMPORT_MAX_BYTES").ok());
        match raw {
            None => samyama::http::server::DEFAULT_IMPORT_BODY_LIMIT,
            // A value that does not parse stops the server rather than falling
            // back to the default the operator was trying to change.
            Some(v) => match v.replace('_', "").parse::<usize>() {
                Ok(n) if n > 0 => n,
                _ => {
                    eprintln!("FATAL: --import-max-bytes expects a number of bytes, got {v:?}");
                    std::process::exit(1);
                }
            },
        }
    };

    // TLS for the HTTP listener (REL-09). Paths, like the credential file:
    // a private key is a secret and belongs in a file with file permissions,
    // not in argv where `ps` shows it to every user on the box.
    let tls_pem: Option<(String, String)> = {
        let args: Vec<String> = std::env::args().collect();
        let pick = |flag: &str, env: &str| -> Option<String> {
            args.iter()
                .position(|a| a == flag)
                .and_then(|i| args.get(i + 1).cloned())
                .or_else(|| std::env::var(env).ok())
        };
        let cert = pick("--tls-cert", "SAMYAMA_TLS_CERT");
        let key = pick("--tls-key", "SAMYAMA_TLS_KEY");
        match (cert, key) {
            (None, None) => None,
            // One without the other is a misconfiguration, not a default. A
            // server that fell back to plain HTTP here would look like it had
            // TLS to the operator who asked for it.
            (Some(_), None) | (None, Some(_)) => {
                eprintln!("FATAL: --tls-cert and --tls-key must be given together");
                std::process::exit(1);
            }
            (Some(c), Some(k)) => {
                let read = |p: &str| match std::fs::read_to_string(p) {
                    Ok(t) => t,
                    Err(e) => {
                        eprintln!("FATAL: cannot read {p}: {e}");
                        std::process::exit(1);
                    }
                };
                Some((read(&c), read(&k)))
            }
        }
    };

    // Audit log for state-changing HTTP requests (REL-08).
    let audit_log: Option<std::sync::Arc<samyama::http::server::AuditLog>> = {
        let args: Vec<String> = std::env::args().collect();
        let path = args
            .iter()
            .position(|a| a == "--audit-log")
            .and_then(|i| args.get(i + 1).cloned())
            .or_else(|| std::env::var("SAMYAMA_AUDIT_LOG").ok());
        match path {
            None => None,
            // A configured audit log that cannot be opened stops the server.
            // Starting without it would run unaudited for an operator who
            // asked to be audited, which is the state the flag exists to leave.
            Some(p) => match samyama::http::server::AuditLog::open(&p) {
                Ok(l) => {
                    println!("HTTP and RESP: auditing state-changing requests to {p}");
                    Some(std::sync::Arc::new(l))
                }
                Err(e) => {
                    eprintln!("FATAL: --audit-log {p}: {e}");
                    std::process::exit(1);
                }
            },
        }
    };

    // Snapshot encryption key (REL-09). A path: a key on the command line is
    // visible in `ps` to every user on the box.
    let snapshot_key: Option<std::sync::Arc<[u8; samyama::snapshot::encryption::KEY_BYTES]>> = {
        let args: Vec<String> = std::env::args().collect();
        let path = args
            .iter()
            .position(|a| a == "--snapshot-key")
            .and_then(|i| args.get(i + 1).cloned())
            .or_else(|| std::env::var("SAMYAMA_SNAPSHOT_KEY").ok());
        match path {
            None => None,
            // A configured key that cannot be read stops the server, rather
            // than exporting plaintext for an operator who asked for
            // encryption.
            Some(p) => match samyama::snapshot::encryption::read_key(std::path::Path::new(&p)) {
                Ok(k) => {
                    println!("HTTP API: snapshots exported encrypted, key from {p}");
                    Some(std::sync::Arc::new(k))
                }
                Err(e) => {
                    eprintln!("FATAL: --snapshot-key {p}: {e}");
                    std::process::exit(1);
                }
            },
        }
    };

    // Credentials for the HTTP API (REL-08, #1328). A path, not a token: a
    // secret passed on the command line is visible in `ps` to every user on the
    // box, and one in the environment is inherited by every child process.
    let credentials: Vec<samyama::auth::Credential> = {
        let args: Vec<String> = std::env::args().collect();
        let path = args
            .iter()
            .position(|a| a == "--auth-file")
            .and_then(|i| args.get(i + 1).cloned())
            .or_else(|| std::env::var("SAMYAMA_AUTH_FILE").ok());
        match path {
            None => Vec::new(),
            // A configured file that cannot be read stops the server. Starting
            // anyway would publish an unauthenticated API to an operator who
            // had just asked for the opposite, and the log line saying so would
            // scroll past.
            Some(p) => match samyama::auth::read_credentials(std::path::Path::new(&p)) {
                Ok(c) => {
                    println!("HTTP API: {} credential(s) loaded from {p}", c.len());
                    // A credential with retrieval rules (#2233): from here on a
                    // query path that does not say whose rules apply cannot
                    // retrieve, rather than retrieving with none.
                    if c.iter().any(|c| c.rag_hide.is_some()) {
                        samyama::query::executor::rag_policy::require_scope();
                    }
                    c
                }
                Err(e) => {
                    eprintln!("FATAL: --auth-file {p}: {e}");
                    std::process::exit(1);
                }
            },
        }
    };

    // Capability grants for agents (#2216). The key signs grants; the
    // revocation file keeps revocations across a restart. Paths, not values,
    // for the reason --auth-file is one.
    {
        let args: Vec<String> = std::env::args().collect();
        let flag = |name: &str, env: &str| {
            args.iter()
                .position(|a| a == name)
                .and_then(|i| args.get(i + 1).cloned())
                .or_else(|| std::env::var(env).ok())
        };
        if let Some(p) = flag("--grant-key", "SAMYAMA_GRANT_KEY") {
            // Grants narrow what an authenticated caller may do. Without
            // credentials nothing is authenticated, so a grant would narrow
            // nothing and a deployment that thought it had confined its agents
            // would not have.
            if credentials.is_empty() {
                eprintln!("FATAL: --grant-key needs --auth-file: grants are checked only where credentials are");
                std::process::exit(1);
            }
            let registry = match flag("--grant-revocations", "SAMYAMA_GRANT_REVOCATIONS") {
                Some(r) => samyama::auth::grant::GrantRegistry::with_revocation_log(std::path::Path::new(&r)),
                None => Ok(samyama::auth::grant::GrantRegistry::new()),
            };
            let authority = samyama::snapshot::encryption::read_key(std::path::Path::new(&p))
                .and_then(|seed| samyama::auth::grant::GrantAuthority::new(seed, registry?));
            match authority.and_then(|a| {
                let public = a.public_key();
                samyama::auth::grant::install(std::sync::Arc::new(a)).map(|()| public)
            }) {
                Ok(public) => println!(
                    "Capability grants: enabled, public key {}",
                    samyama::auth::grant::hex(&public)
                ),
                Err(e) => {
                    eprintln!("FATAL: --grant-key {p}: {e}");
                    std::process::exit(1);
                }
            }
        }
    }

    // Parse --data-path <dir> (snapshot/RocksDB persistence dir) and --ephemeral
    // (no persistence — guarantees an empty store, no CWD-relative ./samyama_data
    // recovery). --ephemeral wins if both are given.
    if std::env::args().any(|a| a == "--ephemeral") {
        config.data_path = None;
    } else if let Some(path) = std::env::args()
        .position(|a| a == "--data-path")
        .and_then(|pos| std::env::args().nth(pos + 1))
    {
        config.data_path = Some(path);
    }

    // `--serve-snapshot <file.sgsnap>` (HW-04, #1679): load the snapshot into
    // memory and serve it read-only. Nothing is written anywhere -- no data
    // directory, no WAL, no RocksDB -- and every request that would change the
    // graph is refused, over HTTP and RESP. What a Micro-tier device (one core,
    // 512 MB) runs: docs/HARDWARE-TIERS.md.
    let serve_snapshot: Option<String> = if std::env::args().any(|a| a == "--serve-snapshot") {
        let path = std::env::args()
            .position(|a| a == "--serve-snapshot")
            .and_then(|pos| std::env::args().nth(pos + 1))
            .filter(|p| !p.starts_with("--"));
        let Some(path) = path else {
            eprintln!("FATAL: --serve-snapshot needs a .sgsnap file");
            std::process::exit(2);
        };
        for clash in ["--data-path", "--demo"] {
            if std::env::args().any(|a| a == clash) {
                eprintln!(
                    "FATAL: --serve-snapshot serves {path} read-only from memory, so {clash} \
                     has nothing to do; leave one of them out"
                );
                std::process::exit(2);
            }
        }
        config.data_path = None;
        Some(path)
    } else {
        None
    };

    // Parse --import-dir <dir>: the directory `LOAD CSV` and `LOAD PARQUET` may read
    // under (LANG-09).
    //
    // Absent by default, and absent means the clause is refused rather than reading
    // from the working directory. `LOAD CSV FROM 'file:///etc/passwd'` on a server
    // reachable over the network is an arbitrary local file read for anyone who can
    // send a query, so this is a gate that must be opened deliberately.
    if let Some(dir) = std::env::args()
        .position(|a| a == "--import-dir")
        .and_then(|pos| std::env::args().nth(pos + 1))
    {
        match samyama::query::csv_source::set_import_root(Some(std::path::Path::new(&dir))) {
            Ok(()) => println!("LOAD CSV enabled, reading under {}", dir),
            Err(e) => {
                eprintln!("--import-dir: {e}");
                std::process::exit(2);
            }
        }
    }

    // Parse --demo flag: social (rich schema) or large (scale stress test)
    let demo_mode: Option<String> = std::env::args()
        .position(|a| a == "--demo")
        .and_then(|pos| std::env::args().nth(pos + 1));

    // Logged once, here, where it is known whether RocksDB is opened at all.
    if config.data_path.is_some() || budget.tiering.is_enabled() {
        println!("{}", budget.describe());
    } else {
        println!(
            "runtime profile {}: --ephemeral, so no RocksDB is opened and its budget does not apply",
            budget.profile
        );
    }

    // Configure hybrid RAM/disk columnar string tiering (#1656, #2420, PERF-11)
    // before recovering or loading data so tiered columns stream straight into `.strblob`.
    if let Err(e) = graph.configure_tiering(
        &budget.tiering,
        config.data_path.as_deref().map(std::path::Path::new),
    ) {
        eprintln!("FATAL: cannot initialize cold string tiering directory: {e}");
        std::process::exit(2);
    }

    // Initialize persistence FIRST (before loading data)
    // A data directory that cannot be opened stops the server. It used to
    // print the error and carry on with persistence off: the process answered
    // queries against an empty graph while the operator's data sat unread on
    // disk, and every write it acknowledged was lost on the next restart. A
    // format mismatch looked exactly like an empty database (#1657). Starting
    // without the data is a choice an operator makes with `--ephemeral`, not
    // one the server makes for them.
    // The change feed (#2025): `--cdc-retention <events>` or
    // `SAMYAMA_CDC_RETENTION`, the events kept per tenant. Off (0) unless
    // set: it costs a decode of each touched row and a second write per
    // changed entity, which a deployment that never reads it should not pay.
    let cdc_retention: u64 = {
        let args: Vec<String> = std::env::args().collect();
        let raw = args
            .iter()
            .position(|a| a == "--cdc-retention")
            .map(|i| args.get(i + 1).cloned().unwrap_or_default())
            .or_else(|| std::env::var("SAMYAMA_CDC_RETENTION").ok());
        match raw {
            None => 0,
            Some(v) => match v.replace('_', "").parse::<u64>() {
                Ok(n) => n,
                Err(_) => {
                    eprintln!("FATAL: --cdc-retention expects a number of events, got {v:?}");
                    std::process::exit(1);
                }
            },
        }
    };
    let persistence = if let Some(path) = &config.data_path {
        match samyama::PersistenceManager::with_budget(path, &budget.storage) {
            Ok(pm) => {
                if cdc_retention > 0 {
                    pm.set_cdc_retention(cdc_retention);
                    println!("Change data capture on, keeping {cdc_retention} events per tenant");
                }
                Some(Arc::new(pm))
            }
            Err(e) => refuse_to_start(&format!(
                "cannot open the data directory {}: {e}",
                path
            )),
        }
    } else {
        None
    };

    // Recover persisted data from RocksDB
    let mut recovered = false;
    // A recovery failure, carried out of the borrow of `persistence` so the
    // refusal can close it first: exiting with RocksDB open segfaults about
    // one run in ten (#1577).
    let mut refusal: Option<String> = None;
    if let Some(ref pm) = persistence {
        match pm.list_persisted_tenants() {
            Ok(tenants) if !tenants.is_empty() => {
                println!("Recovering data for {} tenant(s)...", tenants.len());
                for tenant in &tenants {
                    match pm.recover(tenant) {
                        Ok((nodes, edges)) => {
                            println!("  Tenant '{}': {} nodes, {} edges", tenant, nodes.len(), edges.len());
                            for node in nodes {
                                graph.insert_recovered_node(node);
                            }
                            for edge in edges {
                                if let Err(e) = graph.insert_recovered_edge(edge) {
                                    eprintln!("  Warning: edge recovery error: {}", e);
                                }
                            }
                            recovered = true;
                        }
                        // Serving the other tenants with this one missing is
                        // the same empty-database answer, one tenant at a time.
                        Err(e) => {
                            refusal = Some(format!(
                                "cannot recover tenant '{tenant}' from the data directory: {e}"
                            ));
                            break;
                        }
                    }
                }
                if refusal.is_none() {
                // The index definitions, after every tenant's rows are in
                // (#1477). A second pass rather than part of the loop above
                // because all tenants share one `graph` here: an index restored
                // at the end of tenant A's turn would not contain tenant B's
                // rows, and nothing maintains it as they arrive.
                //
                // Definitions were lost entirely before this. `SHOW INDEXES`
                // was empty on a directory that had three indexes in it, a
                // B-tree predicate replanned as a scan, a full-text search
                // errored, and a vector search returned an empty result set
                // with no error to say why.
                let mut restored_indexes = 0usize;
                for tenant in &tenants {
                    match pm.restore_index_catalog(tenant, &mut graph) {
                        Ok(r) => {
                            restored_indexes += r.total();
                            if r.failed > 0 {
                                eprintln!(
                                    "  Warning: {} index definition(s) for '{}' could not be rebuilt",
                                    r.failed, tenant
                                );
                            }
                        }
                        Err(e) => eprintln!("  Error restoring indexes for '{}': {}", tenant, e),
                    }
                    // Idempotency keys (#2176). Without them a client retrying
                    // a write whose reply was lost in the restart would run it
                    // a second time -- the duplicate the key exists to stop.
                    if let Err(e) = pm.restore_idempotency(tenant, &mut graph) {
                        eprintln!("  Error restoring idempotency keys for '{}': {}", tenant, e);
                    }
                }
                println!(
                    "Recovery complete. Total: {} nodes, {} edges, {} indexes in-memory",
                    graph.node_count(), graph.edge_count(), restored_indexes
                );
                }
            }
            Ok(_) => println!("No persisted tenants found."),
            Err(e) => {
                refusal = Some(format!("cannot list the tenants in the data directory: {e}"));
            }
        }
    }
    if let Some(reason) = refusal {
        explain_refusal(&reason);
        exit_closing(persistence, 3);
    }

    // Load demo data based on --demo flag (skip if persisted data was recovered)
    if !recovered {
        match demo_mode.as_deref() {
            Some("social") => {
                // Rich schema: 6 labels, 9 edge types, ~5K nodes, ~10K edges
                build_social_network(&mut graph);
            }
            Some("large") => {
                // Full wiki-Talk dataset (2.4M vertices, 5M edges)
                load_graphalytics_dataset(&mut graph, "wiki-Talk", true, None);
            }
            Some(other) => {
                eprintln!("Unknown --demo mode '{}'. Use: --demo social  or  --demo large", other);
                eprintln!("  social  — synthetic social network (5K nodes, 6 labels, 9 edge types)");
                eprintln!("  large   — wiki-Talk (2.4M vertices, directed discussion graph)");
            }
            None => {
                // Default: empty graph
            }
        }
    }

    // HA-08: If no RocksDB recovery happened, replay the last committed .sgsnap
    // snapshot from <data_path>/snapshots/ so imports survive restart.
    if !recovered {
        if let Some(path) = &config.data_path {
            match samyama::snapshot::persist::restore_persisted_snapshots(path, &mut graph) {
                Ok(Some(stats)) => println!(
                    "[snapshot-persist] Restored {} nodes, {} edges from {}/snapshots",
                    stats.node_count, stats.edge_count, path
                ),
                Ok(None) => {}
                Err(e) => eprintln!("[snapshot-persist] Restore error: {}", e),
            }
        }
    }

    if let Some(path) = &serve_snapshot {
        let loaded = std::fs::File::open(path)
            .map_err(|e| e.to_string())
            .and_then(|f| {
                samyama::snapshot::import_tenant_maybe_encrypted(
                    &mut graph,
                    std::io::BufReader::new(f),
                    snapshot_key.as_deref(),
                )
                .map_err(|e| e.to_string())
            });
        match loaded {
            Ok(stats) => println!(
                "Serving {path} read-only: {} nodes, {} edges",
                stats.node_count, stats.edge_count
            ),
            Err(e) => {
                eprintln!("FATAL: cannot load {path}: {e}");
                std::process::exit(2);
            }
        }
    }
    // The agent_memory/ folder (#2244): a file a crash left without its
    // `.committed` marker is removed before anything reads the folder. It is
    // not created here -- only by the first file written to it -- and
    // `--ephemeral` has no data path, so no folder at all.
    let agent_memory_dir = samyama::agent::memory_dir::AgentMemoryDir::for_data_path(
        config.data_path.as_deref().map(std::path::Path::new),
    );
    if let Some(dir) = &agent_memory_dir {
        match dir.remove_uncommitted() {
            Ok(c) if !c.uncommitted.is_empty() || !c.orphan_markers.is_empty() => println!(
                "[agent-memory] Removed {} uncommitted file(s) and {} orphan marker(s) from {}",
                c.uncommitted.len(),
                c.orphan_markers.len(),
                dir.root().display()
            ),
            Ok(_) => {}
            Err(e) => eprintln!(
                "[agent-memory] Start-up cleanup of {} failed: {e}",
                dir.root().display()
            ),
        }
    }
    samyama::agent::memory_dir::set_server_dir(agent_memory_dir.clone());

    println!("\nGraph Statistics:");
    println!("  Total nodes: {}", graph.node_count());
    println!("  Total edges: {}", graph.edge_count());

    let store = Arc::new(RwLock::new(graph));
    let http_data_path = config.data_path.clone();

    // HA-09: one TenantManager shared between RESP and HTTP so a tenant
    // created via either path is visible to both.
    let shared_tenants: Arc<samyama::persistence::TenantManager> = persistence
        .as_ref()
        .map(|pm| pm.tenants_arc())
        .unwrap_or_else(|| Arc::new(samyama::persistence::TenantManager::new()));

    // The default tenant's quotas, from the command line.
    //
    // They were `ResourceQuotas::default()` and nothing could change them: no
    // flag, no environment variable, and `update_quotas` had no HTTP route. A
    // stock server therefore stopped accepting writes at 1M nodes on any
    // hardware, which is 1% of the node count PERF-12 is written against — so
    // three scale requirements were unmeasurable for a reason that had nothing
    // to do with the machine (#1483).
    //
    // Unset flags leave the shipped defaults exactly as they were. This adds a
    // way to raise the ceiling; it does not move it.
    let quota_overrides = match quota_overrides_from_args() {
        Ok(q) => q,
        Err(e) => {
            eprintln!("{e}");
            exit_closing(persistence, 2);
        }
    };
    if let Some(q) = quota_overrides {
        match shared_tenants.update_quotas("default", q) {
            Ok(()) => tracing::info!("default tenant quotas overridden from the command line"),
            Err(e) => {
                eprintln!("error: could not apply quota overrides: {e}");
                exit_closing(persistence, 2);
            }
        }
    }

    let global_embed_pipeline: Option<Arc<EmbedPipeline>> =
        if std::env::var("EMBED_ENABLED").map(|v| v.eq_ignore_ascii_case("true")).unwrap_or(false) {
            // Refused, not defaulted — and this is the path that matters most,
            // because embedding sends the property **value**, not the schema.
            // The old arm list did not even carry `azure`, so that spelling
            // meant OpenAI, and so did every typo.
            let provider = match LLMProvider::parse_named(
                "EMBED_PROVIDER",
                &std::env::var("EMBED_PROVIDER").unwrap_or_default(),
            ) {
                Ok(p) => p,
                Err(e) => {
                    eprintln!("EMBED_ENABLED is true but the provider is unusable: {e}");
                    exit_closing(persistence, 2);
                }
            };
            let model     = std::env::var("EMBED_MODEL").unwrap_or_else(|_| "text-embedding-3-small".to_string());
            let api_key   = std::env::var("EMBED_API_KEY").ok();
            let base_url  = std::env::var("EMBED_API_BASE_URL").ok();
            let dimension = std::env::var("EMBED_DIMENSION").ok()
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(1536);
            let chunk_size    = std::env::var("EMBED_CHUNK_SIZE").ok()
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(512);
            let chunk_overlap = std::env::var("EMBED_CHUNK_OVERLAP").ok()
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(64);

            let embed_config = AutoEmbedConfig {
                provider,
                embedding_model: model.clone(),
                api_key,
                api_base_url: base_url,
                chunk_size,
                chunk_overlap,
                vector_dimension: dimension,
                embedding_policies: HashMap::new(),
                embedding_property: "embedding".to_string(),
            };

            match EmbedPipeline::new(embed_config) {
                Ok(pipeline) => {
                    println!(
                        "Global embed pipeline: model={} dimension={} chunk_size={} chunk_overlap={}",
                        model, dimension, chunk_size, chunk_overlap
                    );
                    Some(Arc::new(pipeline))
                }
                Err(e) => {
                    eprintln!("Warning: failed to build embed pipeline from EMBED_* vars: {}", e);
                    None
                }
            }
        } else {
            None
        };

    println!("\nServer starting on {}:{}", config.address, config.port);

    // Start the background indexer, with or without persistence.
    //
    // It only ran under persistence. `main.rs` arms `index_sender` for every
    // server, so on `--ephemeral` every index event was sent to a channel with
    // nobody on the other end: the HNSW insert never happened, auto-embed and
    // the agentic trigger never fired, and the events accumulated for the life
    // of the process. `/api/vector-search` answered `200` with no rows for
    // vectors that were in the graph, which reads as "nothing is similar"
    // rather than "there is no index" (#1469).
    //
    // Nothing in the indexer needs persistence. It wants the store's two index
    // handles and a `TenantManager`, and `shared_tenants` exists either way —
    // `PersistenceManager::start_indexer` is a thin wrapper that supplies its
    // own. So the no-persistence arm does the same work with the manager the
    // rest of the process already shares.
    if let Some(ref pm) = persistence {
        pm.start_indexer(Arc::clone(&store), rx);
    } else {
        let indexer_store = Arc::clone(&store);
        let indexer_tenants = Arc::clone(&shared_tenants);
        tokio::spawn(async move {
            let (vector_index, property_index) = {
                let guard = samyama::store_lock::read(&indexer_store).await;
                (Arc::clone(&guard.vector_index), Arc::clone(&guard.property_index))
            };
            samyama::graph::GraphStore::start_background_indexer_with_store(
                rx,
                vector_index,
                property_index,
                indexer_tenants,
                Some(indexer_store),
            )
            .await;
        });
    }

    // Retention sweeps (#2217). `--retention-interval-secs` or
    // `SAMYAMA_RETENTION_INTERVAL_SECS`; every 5 s unless set, and 0 turns
    // the sweeper off. A sweep with no `db.retention.set` rule is one read
    // lock and nothing else.
    let retention_every: u64 = {
        let args: Vec<String> = std::env::args().collect();
        let raw = args
            .iter()
            .position(|a| a == "--retention-interval-secs")
            .map(|i| args.get(i + 1).cloned().unwrap_or_default())
            .or_else(|| std::env::var("SAMYAMA_RETENTION_INTERVAL_SECS").ok());
        match raw {
            None => 5,
            Some(v) => match v.parse::<u64>() {
                Ok(n) => n,
                Err(_) => {
                    eprintln!("FATAL: --retention-interval-secs expects a whole number of seconds, got {v:?}");
                    std::process::exit(1);
                }
            },
        }
    };
    if retention_every > 0 {
        samyama::graph::retention::spawn_sweeper(
            Arc::clone(&store),
            persistence.clone(),
            "default".to_string(),
            std::time::Duration::from_secs(retention_every),
        );
    }

    // Agent memory lifetime (#2244): every `--agent-memory-interval-mins`
    // (or `SAMYAMA_AGENT_MEMORY_INTERVAL_MINS`) minutes, each tenant's memory
    // is snapshotted to agent_memory/snapshots/ and its retention applied.
    // Off unless set, because retention deletes idle episodes; it needs a
    // data path, so `--ephemeral` never runs it.
    let agent_memory_every: u64 = {
        let args: Vec<String> = std::env::args().collect();
        let raw = args
            .iter()
            .position(|a| a == "--agent-memory-interval-mins")
            .map(|i| args.get(i + 1).cloned().unwrap_or_default())
            .or_else(|| std::env::var("SAMYAMA_AGENT_MEMORY_INTERVAL_MINS").ok());
        match raw {
            None => 0,
            Some(v) => match v.parse::<u64>() {
                Ok(n) => n,
                Err(_) => {
                    eprintln!("FATAL: --agent-memory-interval-mins expects a whole number of minutes, got {v:?}");
                    std::process::exit(1);
                }
            },
        }
    };
    if let (true, Some(dir)) = (agent_memory_every > 0, agent_memory_dir.clone()) {
        let writer =
            samyama::persistence::PersistedWriter::new(Arc::clone(&store), persistence.clone());
        let tenants = Arc::clone(&shared_tenants);
        tokio::spawn(async move {
            let mut every =
                tokio::time::interval(std::time::Duration::from_secs(agent_memory_every * 60));
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                every.tick().await;
                for (tenant, result) in
                    samyama::agent::lifetime::run_scheduled_pass(&writer, &dir, &tenants).await
                {
                    match result {
                        Ok(r)
                            if !r.retained.deleted.is_empty()
                                || r.retained.archived.file.is_some() =>
                        {
                            tracing::info!(
                                tenant = %tenant,
                                archived = r.retained.archived.episodes.len(),
                                deleted = r.retained.deleted.len(),
                                pruned_files = r.pruned_files.len(),
                                "agent memory lifetime pass"
                            )
                        }
                        Ok(_) => {}
                        Err(e) => {
                            tracing::warn!(tenant = %tenant, "agent memory lifetime pass failed: {e}")
                        }
                    }
                }
            }
        });
    }

    // Start HTTP server for Visualizer API (port from --http-port, default 8080)
    let http_store = Arc::clone(&store);
    let http_tenants = Arc::clone(&shared_tenants);
    let http_persistence = persistence.clone();
    let http_bind_host = config.address.clone();
    let http_cors_origins = cors_origins.clone();
    let http_credentials = credentials.clone();
    let http_tls = tls_pem.clone();
    let http_audit = audit_log.clone();
    let http_snapshot_key = snapshot_key.clone();
    let http_read_only = serve_snapshot.clone();
    tokio::spawn(async move {
        let mut http_server = HttpServer::new(http_store, http_port)
            .with_data_path(http_data_path)
            .with_import_body_limit(import_max_bytes)
            // The same host as the RESP listener. The HTTP server used to bind
            // 0.0.0.0 unconditionally while RESP defaulted to loopback, so
            // `--host` said one thing and half the server did another (#1328).
            .with_bind_host(http_bind_host)
            .with_allowed_origins(http_cors_origins)
            .with_credentials(http_credentials)
            .with_tenant_manager(http_tenants);
        if let Some((cert, key)) = http_tls {
            http_server = http_server.with_tls(cert, key);
        }
        if let Some(log) = http_audit {
            http_server = http_server.with_audit_log(log);
        }
        if let Some(what) = http_read_only {
            http_server = http_server.with_read_only(what);
        }
        if let Some(k) = http_snapshot_key {
            http_server = http_server.with_snapshot_key(k);
        }
        if let Some(pm) = http_persistence {
            http_server = http_server.with_persistence(pm);
        }
        if let Some(ref pipeline) = global_embed_pipeline {
            http_server = http_server.with_embed_pipeline(Arc::clone(pipeline));
        }
        println!("HTTP server starting on port {} (REST API; bundled visualizer deprecated — use https://graph.samyama.cloud)", http_port);
        if let Err(e) = http_server.start().await {
            eprintln!("HTTP server error: {}", e);
        }
    });

    let mut server = RespServer::new_with_tenants(config, store, persistence, shared_tenants);
    // The RESP port answers the same graph as HTTP, so it takes the same
    // credentials. Leaving it open while HTTP asks for a token would make the
    // token a formality (#1328).
    if !credentials.is_empty() {
        server = server.with_credentials(Arc::new(credentials));
    }
    if let Some(log) = audit_log {
        server = server.with_audit_log(log);
    }
    if let Some(what) = serve_snapshot {
        server = server.with_read_only(what);
    }

    println!("Server ready. Press Ctrl+C to stop.\n");

    if let Err(e) = server.start().await {
        eprintln!("Server error: {}", e);
    }
}

/// A `--max-*` value: a number, or `unlimited`/`none` for no limit.
///
/// Returns `None` when the flag is absent, so an unset flag is distinguishable
/// from one explicitly set to unlimited. `Some(None)` is "no ceiling".
fn quota_arg(name: &str) -> Result<Option<Option<usize>>, String> {
    let args: Vec<String> = std::env::args().collect();
    let Some(i) = args.iter().position(|a| a == name) else {
        return Ok(None);
    };
    // A following token that is itself a flag means the value was omitted.
    // Without this, `--max-nodes --http-port 8080` reports that `--http-port`
    // is not a number, which sends the reader after the wrong argument.
    let raw = match args.get(i + 1) {
        Some(v) if !v.starts_with("--") => v,
        _ => {
            return Err(format!(
                "error: {name} requires a value (a number, or `unlimited`)"
            ))
        }
    };
    if raw.eq_ignore_ascii_case("unlimited") || raw.eq_ignore_ascii_case("none") {
        return Ok(Some(None));
    }
    match raw.replace('_', "").parse::<usize>() {
        Ok(v) => Ok(Some(Some(v))),
        Err(_) => Err(format!(
            "error: {name} expects a number or `unlimited`, got {raw:?}"
        )),
    }
}

/// The default tenant's quotas with any `--max-*` flag applied, or `None` when
/// no flag was given so the shipped defaults are left untouched.
fn quota_overrides_from_args(
) -> Result<Option<samyama::persistence::tenant::ResourceQuotas>, String> {
    let nodes = quota_arg("--max-nodes")?;
    let edges = quota_arg("--max-edges")?;
    let memory = quota_arg("--max-memory-bytes")?;
    let storage = quota_arg("--max-storage-bytes")?;
    // The one quota that had no flag, so the default tenant's query time limit
    // could not be changed without code (#2046). Zero is refused rather than
    // taken literally: a limit of 0 ms times out every statement, which is
    // never what an operator typing it meant. `unlimited` is the way to say
    // "no limit".
    let query_time = quota_arg("--max-query-time-ms")?;
    if query_time == Some(Some(0)) {
        return Err(
            "error: --max-query-time-ms 0 would time out every query; \
             use `unlimited` for no limit"
                .to_string(),
        );
    }
    if nodes.is_none()
        && edges.is_none()
        && memory.is_none()
        && storage.is_none()
        && query_time.is_none()
    {
        return Ok(None);
    }
    let mut q = samyama::persistence::tenant::ResourceQuotas::default();
    if let Some(v) = nodes { q.max_nodes = v; }
    if let Some(v) = edges { q.max_edges = v; }
    if let Some(v) = memory { q.max_memory_bytes = v; }
    if let Some(v) = storage { q.max_storage_bytes = v; }
    if let Some(v) = query_time { q.max_query_time_ms = v.map(|ms| ms as u64); }
    Ok(Some(q))
}

/// Exit with `code`, closing persistence first.
///
/// `std::process::exit` with RocksDB still open runs the process's static
/// destructors while RocksDB's background threads are working, and the process
/// segfaulted about one run in ten instead of exiting with `code` (#1577).
/// Every exit taken after persistence is opened goes through here. `main`
/// holds the only reference to the manager at those points, so dropping it
/// closes the database.
fn exit_closing(persistence: Option<Arc<samyama::PersistenceManager>>, code: i32) -> ! {
    drop(persistence);
    std::process::exit(code)
}

#[cfg(test)]
#[path = "main_cov_tests.rs"]
mod cov_tests;

/// Why the server will not start, and the way out.
fn explain_refusal(reason: &str) {
    eprintln!("Refusing to start: {reason}");
    eprintln!(
        "  The server has not served any request and has not changed the directory. \
         Fix the cause above and start again, or pass --ephemeral to run without it."
    );
}

/// Stop before serving anything, when persistence never opened.
///
/// Exit status 3, distinct from a usage error, so a supervisor can tell
/// "the data could not be read" from "the flags were wrong" (#1657). Once
/// persistence *is* open, use `explain_refusal` and `exit_closing` instead.
fn refuse_to_start(reason: &str) -> ! {
    explain_refusal(reason);
    std::process::exit(3)
}

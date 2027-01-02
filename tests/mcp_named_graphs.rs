//! `samyama mcp` serving several snapshots, as a client drives it (#2523).

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use samyama::graph::GraphStore;
use samyama::query::QueryEngine;
use serde_json::{json, Value as J};

fn snapshot(dir: &Path, file: &str, stmt: &str) -> PathBuf {
    let mut store = GraphStore::new();
    QueryEngine::new().execute_mut(stmt, &mut store, "default").unwrap();
    let path = dir.join(file);
    samyama::snapshot::export_tenant(&store, std::fs::File::create(&path).unwrap()).unwrap();
    path
}

/// Run `samyama mcp` with `args`, send `messages`, close stdin.
fn run(args: &[String], messages: &[J]) -> (Option<i32>, Vec<J>, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_samyama"))
        .arg("mcp")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    for m in messages {
        // A usage error ends the process before it reads.
        let _ = writeln!(stdin, "{m}");
    }
    drop(stdin);
    let out = child.wait_with_output().unwrap();
    let lines = String::from_utf8(out.stdout).unwrap().lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    (out.status.code(), lines, String::from_utf8(out.stderr).unwrap())
}

fn count(id: u64, graph: Option<&str>) -> J {
    let mut args = json!({"cypher": "MATCH (n) RETURN count(n) AS n"});
    if let Some(g) = graph {
        args["graph"] = json!(g);
    }
    json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {"name": "graph_query_readonly", "arguments": args}})
}

#[test]
fn two_snapshots_are_served_by_name_from_one_process() {
    let dir = tempfile::tempdir().unwrap();
    let a = snapshot(dir.path(), "a.sgsnap", "CREATE (:A), (:A), (:A)");
    let b = snapshot(dir.path(), "b.sgsnap", "CREATE (:B)");
    let catalog = dir.path().join("b.json");
    std::fs::write(&catalog, json!({
        "format": "samyama.queries/1", "generated_by": "test", "provenance": "authored",
        "entries": [{"id": "all", "question": "All?", "cypher": "MATCH (n:B) RETURN count(n) AS n", "rows": 1, "hash": "x", "work": 1, "params": []}]
    }).to_string()).unwrap();
    let args = [
        "--snapshot".into(), format!("alpha={}", a.display()),
        "--snapshot".into(), format!("beta={}", b.display()),
        "--catalog".into(), format!("beta={}", catalog.display()),
    ];
    let invoke = json!({"jsonrpc": "2.0", "id": 4, "method": "tools/call",
        "params": {"name": "graph_invoke_catalog_query", "arguments": {"graph": "beta", "entry_id": "all"}}});
    let (code, out, err) = run(&args, &[count(1, Some("alpha")), count(2, Some("beta")), count(3, None), invoke]);
    assert_eq!(code, Some(0), "{err}");
    let n = |i: usize| out[i]["result"]["structuredContent"]["rows"][0]["n"].clone();
    assert_eq!((n(0), n(1), n(3)), (json!(3), json!(1), json!(1)));
    assert_eq!(out[2]["result"]["isError"], true, "{}", out[2]);
    assert!(err.contains("as alpha read-only over stdio (3 nodes") && err.contains("as beta read-only over stdio (1 nodes"), "{err}");
}

#[test]
fn one_snapshot_can_be_named_and_its_path_can_hold_an_equals_sign() {
    let dir = tempfile::tempdir().unwrap();
    let path = snapshot(dir.path(), "x=y.sgsnap", "CREATE (:A)").display().to_string();
    let schema = |g: &str| json!({"jsonrpc": "2.0", "id": 1, "method": "resources/read", "params": {"uri": format!("samyama://{g}/schema")}});
    for (args, name) in [
        (vec!["--snapshot".into(), path.clone()], "default"),
        (vec!["--snapshot".into(), path.clone(), "--graph".into(), "clinical".into()], "clinical"),
        (vec!["--snapshot".into(), format!("clinical={path}")], "clinical"),
    ] {
        let (code, out, err) = run(&args, &[schema(name)]);
        assert_eq!(code, Some(0), "{args:?}: {err}");
        assert!(out[0]["result"]["contents"].is_array(), "{args:?}: {}", out[0]);
    }
}

#[test]
fn a_command_line_that_leaves_a_graph_unnamed_or_named_twice_exits_64() {
    let dir = tempfile::tempdir().unwrap();
    let p = snapshot(dir.path(), "a.sgsnap", "CREATE (:A)").display().to_string();
    let named = |n: &str| format!("{n}={p}");
    for (args, why) in [
        (vec!["--snapshot", &p, "--snapshot", &p], "each needs a name"),
        (vec!["--snapshot", &named("a"), "--snapshot", &named("a")], "two graphs are named"),
        (vec!["--snapshot", &named("a"), "--snapshot", &named("b"), "--graph", "c"], "--graph names a single snapshot"),
        (vec!["--snapshot", &named("a"), "--graph", "b"], "named both a and b"),
        (vec!["--snapshot", &named("a"), "--snapshot", &named("b"), "--catalog", "c.json"], "say whose catalogue"),
        (vec!["--snapshot", &named("a"), "--catalog", "z=c.json"], "no snapshot is named z"),
        (vec!["--snapshot", &named("a"), "--catalog", "c.json", "--catalog", "a=d.json"], "has two catalogues"),
        (vec!["--snapshot", &p, "--graph", "a b"], "cannot name a graph"),
        (vec!["--snapshot", &named("a"), "--snapshot", &named("b"), "--tool-mode", "eager"], "use progressive or lazy"),
        (vec!["--graph", "a"], "usage: samyama mcp"),
    ] {
        let args: Vec<String> = args.into_iter().map(String::from).collect();
        let (code, out, err) = run(&args, &[]);
        assert_eq!(code, Some(64), "{args:?}: {err}");
        assert!(err.contains(why) && out.is_empty(), "{args:?}: {err}");
    }
    let (code, _, err) = run(&["--snapshot".into(), named("a"), "--snapshot".into(), "b=/no/such.sgsnap".into()], &[]);
    assert!(code == Some(65) && err.contains("could not load /no/such.sgsnap"), "{code:?} {err}");
}

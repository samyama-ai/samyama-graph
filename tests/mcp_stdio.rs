//! `samyama mcp` over stdio, as an MCP client drives it (#2215).
//!
//! The binary is started on a snapshot, sent the handshake, a tool listing
//! and a tool call on stdin, and stdin is closed. Over stdio, stdout is the
//! protocol channel, and the server's text logs go to stdout -- so the check
//! that matters as much as the answers is that **every** stdout line is a
//! JSON-RPC message, and that the binary exits when the client goes away.

use serde_json::{json, Value};
use std::io::Write;
use std::process::{Command, Stdio};

fn snapshot(dir: &std::path::Path) -> std::path::PathBuf {
    let engine = samyama::query::QueryEngine::new();
    let mut store = samyama::GraphStore::new();
    engine
        .execute_mut(
            "CREATE (:Drug {name: 'warfarin'})-[:INTERACTS_WITH]->(:Drug {name: 'aspirin'})",
            &mut store,
            "default",
        )
        .unwrap();
    let path = dir.join("g.sgsnap");
    samyama::snapshot::export_tenant(&store, std::fs::File::create(&path).unwrap()).unwrap();
    path
}

#[test]
fn a_client_session_over_stdio_gets_only_protocol_messages_on_stdout() {
    let dir = tempfile::tempdir().unwrap();
    let snap = snapshot(dir.path());
    let mut child = Command::new(env!("CARGO_BIN_EXE_samyama"))
        .args(["mcp", "--snapshot", snap.to_str().unwrap(), "--max-rows", "5"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start samyama mcp");
    let messages = [
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize",
               "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                          "clientInfo": {"name": "test", "version": "0"}}}),
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
        json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
               "params": {"name": "graph_lookup_entity",
                          "arguments": {"label": "Drug", "key": "name", "value": "warfarin"}}}),
    ];
    {
        let mut stdin = child.stdin.take().unwrap();
        for m in &messages {
            writeln!(stdin, "{m}").unwrap();
        }
        // Dropping stdin is the client going away; the server must exit.
    }
    let out = child.wait_with_output().unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "exit {:?}; stderr: {stderr}", out.status);

    let replies: Vec<Value> = stdout
        .lines()
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("stdout line is not JSON ({e}): {l:?}")))
        .collect();
    for r in &replies {
        assert_eq!(r["jsonrpc"], "2.0", "{r}");
    }
    assert_eq!(replies.len(), 3, "three requests, one notification: {stdout}");
    assert_eq!(replies[0]["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(replies[1]["result"]["tools"].as_array().unwrap().len(), 7);
    let found = &replies[2]["result"]["structuredContent"];
    assert_eq!(found["row_count"], 1, "{found}");
    assert_eq!(found["rows"][0]["n"]["properties"]["name"], "warfarin");
    // What it served goes to stderr, where a client shows diagnostics.
    assert!(stderr.contains("2 nodes"), "{stderr}");
}

#[test]
fn a_missing_snapshot_is_a_usage_error_not_a_silent_empty_graph() {
    let out = Command::new(env!("CARGO_BIN_EXE_samyama")).arg("mcp").output().unwrap();
    assert_eq!(out.status.code(), Some(64));
    assert!(out.stdout.is_empty(), "nothing on the protocol channel");
    let out = Command::new(env!("CARGO_BIN_EXE_samyama"))
        .args(["mcp", "--snapshot", "/nonexistent/g.sgsnap"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(65));
}

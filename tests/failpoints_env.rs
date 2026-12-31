//! The server arms the failpoints `FAILPOINTS` names, at startup (#1652).
//!
//! Before this a `failpoints` build of the server ignored the variable: only
//! `fail::FailScenario::setup` reads it, and nothing in the binary called it, so
//! a fault could be injected only from inside a Rust test. REL-02's disk-stall
//! check needs a *running* server whose WAL fsync stalls, so this starts the
//! real binary, as that check does.
//!
//! Needs the `failpoints` feature: `cargo test --features failpoints --test failpoints_env`.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn post(http: u16, query: &str) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", http)).ok()?;
    let body = format!(r#"{{"query":{}}}"#, serde_json::to_string(query).unwrap());
    let req = format!(
        "POST /api/query HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).ok()?;
    let mut r = String::new();
    s.read_to_string(&mut r).ok()?;
    Some(r)
}

/// A server with durable storage, under `failpoints` (or none), up and answering.
fn start(failpoints: Option<&str>) -> (Child, u16) {
    let (http, resp) = (free_port(), free_port());
    let data = tempfile::tempdir().unwrap().keep();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_samyama"));
    cmd.args([
        "--port",
        &resp.to_string(),
        "--http-port",
        &http.to_string(),
    ])
    .arg("--data-path")
    .arg(data.join("data"))
    .current_dir(&data)
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .env_remove("FAILPOINTS");
    if let Some(f) = failpoints {
        cmd.env("FAILPOINTS", f);
    }
    let mut child = cmd.spawn().expect("spawn samyama");
    let deadline = Instant::now() + Duration::from_secs(120);
    while !post(http, "RETURN 1").is_some_and(|r| r.starts_with("HTTP/1.1 200")) {
        assert!(Instant::now() < deadline, "the server did not answer");
        assert!(child.try_wait().unwrap().is_none(), "the server exited");
        std::thread::sleep(Duration::from_millis(100));
    }
    (child, http)
}

fn stop(mut child: Child) {
    let _ = child.kill();
    let _ = child.wait();
}

const WRITE: &str = "CREATE (:Probe {v: 1}) RETURN 1";

#[test]
fn a_write_succeeds_without_failpoints() {
    let (child, http) = start(None);
    let r = post(http, WRITE).unwrap();
    stop(child);
    assert!(r.starts_with("HTTP/1.1 200"), "{r}");
}

/// The fault fires in the running server. Checked by its documented
/// after-effect, not by the failing statement's own reply: over HTTP that reply
/// is still a success (docs/ACID-GUARANTEES.md, "A single write statement
/// outside a transaction"), and pinning it here would pin that gap. What
/// follows a failed commit is the process marked degraded and the next write
/// refused with 503, naming why.
#[test]
fn an_armed_commit_fault_degrades_the_running_server() {
    let (child, http) = start(Some("storage::commit_rows=return(eio)"));
    let _first = post(http, WRITE).unwrap();
    let second = post(http, WRITE).unwrap();
    stop(child);
    assert!(
        second.starts_with("HTTP/1.1 503"),
        "the armed fault did not fire: {second}"
    );
    assert!(second.contains("did not reach disk"), "{second}");
}

#[test]
fn a_failpoint_that_does_not_exist_stops_the_server_from_starting() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_samyama"))
        .args([
            "--ephemeral",
            "--port",
            &free_port().to_string(),
            "--http-port",
            &free_port().to_string(),
        ])
        .env("FAILPOINTS", "wal::synk=sleep(10)")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn samyama");
    // A server that ignored the variable would start and serve: bounded, so
    // that failure is a failed test and not a hung one.
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            stop(child);
            panic!("the server started despite FAILPOINTS naming a point that does not exist");
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let mut err = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut err)
        .unwrap();
    assert_eq!(status.code(), Some(2), "{err}");
    assert!(
        err.contains("wal::synk") && err.contains("wal::sync"),
        "{err}"
    );
}

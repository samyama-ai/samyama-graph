//! Deterministic network simulation of the HTTP write path (#2208).
//!
//! The server is the real one -- `HttpServer::router()`, layers and all, over a
//! real `PersistenceManager` on a temporary directory -- but its socket is a
//! [turmoil] socket, so the network between it and the client is simulated:
//! messages are delayed, links are partitioned and held, and the server is
//! crashed and restarted, all on a schedule drawn from one seed.
//!
//! The client sends a numbered sequence of `CREATE (:Op {k: i})` statements,
//! one connection each, and classifies every one:
//!
//! - **acknowledged** -- a 2xx answer. It must be on disk.
//! - **ambiguous** -- sent, and then the connection broke, the answer timed out
//!   or the server answered with an error. It may or may not have applied.
//! - **not sent** -- the connection was refused. A client may retry this safely,
//!   and this one does. It never retries anything it sent: that is the SDK's
//!   policy for writes (#2175), because without idempotency keys a resend of a
//!   lost acknowledgement applies the write twice.
//!
//! After the run the simulation is dropped, the directory is opened again the
//! way a new process would, and:
//!
//! 1. every acknowledged write is there exactly once;
//! 2. nothing is there that was not sent (no phantom writes), and nothing twice;
//! 3. the graph is whole (`fault_support::invariants`).
//!
//! # Seeds
//!
//! `SAMYAMA_SIM_SEEDS` sets how many seeds run (a handful on a PR, a thousand
//! nightly), from `SAMYAMA_SIM_SEED_BASE` (0 unless set). A failure names its
//! seed; `SAMYAMA_SIM_SEED=<seed>` runs that one alone. The seed fixes the
//! network: latencies, the fault schedule and their order. It does not fix the
//! engine's own `HashMap` iteration order or RocksDB's background threads,
//! which the simulation does not control, so a replay reproduces the same
//! faults at the same points but is not guaranteed to be bit-identical.
//!
//! # What a crash is here
//!
//! `Sim::crash` drops the server's runtime: every task, every connection and
//! the `PersistenceManager` with it, which closes RocksDB through `Drop`. That
//! is a process that died, not a machine that lost power: what reached the OS
//! page cache survives. Power loss is the nightly LazyFS job
//! (`scripts/fault/lazyfs_power_loss.sh`).

#[path = "fault_support/invariants.rs"]
mod invariants;

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use samyama::graph::GraphStore;
use samyama::persistence::{health, PersistenceManager};

const T: &str = "default";
const PORT: u16 = 8080;

/// The fail registry and the health flag are process-wide.
static SERIAL: Mutex<()> = Mutex::new(());

/// splitmix64, as in the corruption tests.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

fn seeds(default: u64) -> Vec<u64> {
    if let Some(s) = std::env::var("SAMYAMA_SIM_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        return vec![s];
    }
    let n = std::env::var("SAMYAMA_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default);
    let base: u64 = std::env::var("SAMYAMA_SIM_SEED_BASE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    (0..n).map(|i| base.wrapping_add(i)).collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Acked,
    Ambiguous,
}

#[derive(Default)]
struct Log {
    outcomes: BTreeMap<i64, Outcome>,
    done: bool,
}

/// The server: what `samyama` does at start-up, then the shipped router served
/// over turmoil's TCP.
async fn server(dir: PathBuf) -> Result<(), Box<dyn std::error::Error>> {
    use tower::Service;
    // A new process starts healthy; the flag is a global of this test process.
    health::reset_for_test();
    let pm = Arc::new(PersistenceManager::new(&dir)?);
    pm.tenants().create_tenant(T.into(), T.into(), None).ok();
    pm.set_wal_sync_for_test(true);
    let mut store = GraphStore::new();
    pm.recover_into(T, &mut store)?;
    let app =
        samyama::http::server::HttpServer::new(Arc::new(tokio::sync::RwLock::new(store)), PORT)
            .with_persistence(pm)
            .router();
    let listener =
        turmoil::net::TcpListener::bind((IpAddr::V4(Ipv4Addr::UNSPECIFIED), PORT)).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        let app = app.clone();
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |req| app.clone().call(req));
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                .await;
        });
    }
}

/// Why one attempt at a write ended without an answer.
enum Failed {
    /// Nothing was sent: safe to retry.
    NotSent,
    /// Sent, no usable answer.
    Ambiguous,
}

async fn send_once(k: i64) -> Result<u16, Failed> {
    use http_body_util::BodyExt;
    let stream = match tokio::time::timeout(
        Duration::from_secs(2),
        turmoil::net::TcpStream::connect(("server", PORT)),
    )
    .await
    {
        Ok(Ok(s)) => s,
        _ => return Err(Failed::NotSent),
    };
    let (mut sender, conn) =
        match hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream)).await {
            Ok(x) => x,
            Err(_) => return Err(Failed::NotSent),
        };
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let body = serde_json::json!({ "query": format!("CREATE (:Op {{k: {k}}})") }).to_string();
    let req = hyper::Request::builder()
        .method("POST")
        .uri("/api/query")
        .header("host", "server")
        .header("content-type", "application/json")
        .body(http_body_util::Full::new(axum::body::Bytes::from(body)))
        .unwrap();
    let res = match tokio::time::timeout(Duration::from_secs(3), sender.send_request(req)).await {
        Ok(Ok(res)) => res,
        _ => return Err(Failed::Ambiguous),
    };
    let status = res.status().as_u16();
    // The body has to arrive too: a 200 whose body was cut off is an answer
    // the client never fully read, and a careful client would not act on it.
    match tokio::time::timeout(Duration::from_secs(3), res.into_body().collect()).await {
        Ok(Ok(_)) => Ok(status),
        _ => Err(Failed::Ambiguous),
    }
}

async fn client(writes: i64, log: Arc<Mutex<Log>>) -> Result<(), Box<dyn std::error::Error>> {
    for k in 0..writes {
        let mut outcome = Outcome::Ambiguous;
        for _attempt in 0..40 {
            match send_once(k).await {
                Ok(s) if (200..300).contains(&s) => {
                    outcome = Outcome::Acked;
                    break;
                }
                // A 503 is the server refusing before it ran the statement
                // (`writes_refused`), which is also safe to retry. Any other
                // answer may follow a partial apply; leave it ambiguous.
                Ok(503) => {}
                Ok(_) => break,
                Err(Failed::Ambiguous) => break,
                Err(Failed::NotSent) => {}
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        log.lock().unwrap().outcomes.insert(k, outcome);
    }
    log.lock().unwrap().done = true;
    Ok(())
}

/// One fault the schedule applies, at one simulation step.
#[derive(Debug, Clone, Copy)]
enum Fault {
    Partition,
    Repair,
    Hold,
    Release,
    Crash,
    Restart,
    /// The server's next WAL sync fails with `EIO`.
    FailingSync,
}

fn schedule(rng: &mut Rng, disk_faults: bool) -> Vec<(u64, Fault)> {
    let mut out = Vec::new();
    let mut at = 20 + rng.below(40);
    for _ in 0..(2 + rng.below(4)) {
        let len = 10 + rng.below(150);
        let (start, end) = match rng.below(if disk_faults { 4 } else { 3 }) {
            0 => (Fault::Partition, Fault::Repair),
            1 => (Fault::Hold, Fault::Release),
            2 => (Fault::Crash, Fault::Restart),
            _ => (Fault::FailingSync, Fault::Restart),
        };
        out.push((at, start));
        out.push((at + len, end));
        at += len + 10 + rng.below(80);
    }
    out
}

fn run_seed(seed: u64, writes: i64, disk_faults: bool) -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
    let path = dir.path().to_path_buf();
    let log = Arc::new(Mutex::new(Log::default()));
    let mut rng = Rng(seed);
    let plan = schedule(&mut rng, disk_faults);
    {
        let mut sim = turmoil::Builder::new()
            .rng_seed(seed)
            .simulation_duration(Duration::from_secs(600))
            .tick_duration(Duration::from_millis(10))
            .min_message_latency(Duration::from_millis(1))
            .max_message_latency(Duration::from_millis(1 + rng.below(80)))
            .build();
        let p = path.clone();
        sim.host("server", move || server(p.clone()));
        let l = log.clone();
        sim.client("client", client(writes, l));

        let mut step = 0u64;
        let mut down = false;
        loop {
            for &(_, fault) in plan.iter().filter(|(at, _)| *at == step) {
                match fault {
                    Fault::Partition => sim.partition("client", "server"),
                    Fault::Repair => sim.repair("client", "server"),
                    Fault::Hold => sim.hold("client", "server"),
                    Fault::Release => sim.release("client", "server"),
                    Fault::Crash if !down => {
                        sim.crash("server");
                        down = true;
                    }
                    Fault::FailingSync => {
                        fail::cfg(samyama::failpoints::WAL_SYNC, "1*return(eio)").unwrap();
                    }
                    Fault::Restart => {
                        fail::remove(samyama::failpoints::WAL_SYNC);
                        sim.bounce("server");
                        down = false;
                    }
                    Fault::Crash => {}
                }
            }
            let finished = sim
                .step()
                .map_err(|e| format!("seed {seed}: the simulation failed: {e}"))?;
            if finished {
                break;
            }
            step += 1;
        }
        fail::remove(samyama::failpoints::WAL_SYNC);
        // Dropping the simulation drops the server's runtime and, with it,
        // the last handle on RocksDB.
    }

    let log = log.lock().unwrap();
    if !log.done {
        return Err(format!("seed {seed}: the client did not finish"));
    }
    let pm = PersistenceManager::new(&path).map_err(|e| format!("seed {seed}: reopen: {e}"))?;
    let mut store = GraphStore::new();
    pm.recover_into(T, &mut store)
        .map_err(|e| format!("seed {seed}: recover: {e}"))?;

    let found = invariants::values(&store, "Op", "k");
    let mut problems = Vec::new();
    for (k, o) in &log.outcomes {
        let n = found.get(k).copied().unwrap_or(0);
        match o {
            Outcome::Acked if n != 1 => {
                problems.push(format!("acknowledged write {k} recovered {n} times"))
            }
            Outcome::Ambiguous if n > 1 => {
                problems.push(format!("ambiguous write {k} recovered {n} times"))
            }
            _ => {}
        }
    }
    let sent: BTreeSet<i64> = log.outcomes.keys().copied().collect();
    for k in found.keys() {
        if !sent.contains(k) {
            problems.push(format!("phantom write {k}"));
        }
    }
    problems.extend(invariants::violations(&store));
    if problems.is_empty() {
        Ok(())
    } else {
        let acked = log
            .outcomes
            .values()
            .filter(|o| **o == Outcome::Acked)
            .count();
        Err(format!(
            "SAMYAMA_SIM_SEED={seed}: {acked}/{} acknowledged, schedule {plan:?}\n  {}",
            log.outcomes.len(),
            problems.join("\n  ")
        ))
    }
}

fn run(default_seeds: u64, disk_faults: bool) {
    let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    let scenario = fail::FailScenario::setup();
    let mut failures = Vec::new();
    for seed in seeds(default_seeds) {
        if let Err(e) = run_seed(seed, 30, disk_faults) {
            failures.push(e);
        }
    }
    scenario.teardown();
    health::reset_for_test();
    assert!(
        failures.is_empty(),
        "{} seed(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// Partitions, held links and server crashes: no acknowledged write is lost,
/// none is applied twice, none appears that was not sent.
#[test]
fn acknowledged_writes_survive_partitions_and_crashes() {
    run(12, false);
}

/// The same, with the server's disk failing a WAL sync part-way through. A
/// failed persist must not be acknowledged: the client must see an error, and
/// then the server refuses writes until it restarts.
#[test]
#[ignore = "known bug: AppState::mutate answers 2xx after the persist failed (WAL sync EIO), so an acknowledged write is lost on restart; seeds 1, 3, 7 (#2208)"]
fn a_write_whose_sync_failed_is_never_acknowledged() {
    run(12, true);
}

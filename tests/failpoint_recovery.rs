//! Faults injected at the engine's storage boundaries, and what a restart
//! finds afterwards (#2208).
//!
//! Each test arms one named point from `samyama::failpoints` -- WAL append,
//! WAL sync, the RocksDB batch write, `.sgsnap` export and import -- with an
//! error (`EIO`, `ENOSPC`, a short write) or a panic, and then checks the
//! promises that matter to a client:
//!
//! 1. The faulted call returns a typed error. Nothing panics on a request path.
//! 2. A restart on the same directory succeeds.
//! 3. Every write that was acknowledged is there after the restart, exactly
//!    once, and the one that failed is not.
//! 4. A failed import leaves nothing of itself, in memory or on disk.
//! 5. The recovered graph is whole (`fault_support::invariants`): referential
//!    integrity, index-to-property parity, counts.
//!
//! Needs `--features failpoints` (the `[[test]]` entry says so). The fail
//! registry is process-wide and so is the persistence health flag, so every
//! test takes `SERIAL` and the CI step also passes `--test-threads=1`.
//!
//! A case that fails because the engine breaks a promise is marked
//! `#[ignore = "known bug: ..."]` with what it found, not weakened: running it
//! with `--ignored` reproduces the bug.

#[path = "fault_support/invariants.rs"]
mod invariants;

use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use samyama::failpoints as fp;
use samyama::graph::{GraphStore, Label};
use samyama::persistence::{health, PersistenceManager};
use samyama::query::QueryEngine;

const T: &str = "default";

static SERIAL: Mutex<()> = Mutex::new(());

/// One test's hold on the process-wide fault state: the fail registry and the
/// health flag start clean and are left clean, whatever the test did.
struct Faults {
    _scenario: fail::FailScenario<'static>,
    _serial: MutexGuard<'static, ()>,
}

fn faults() -> Faults {
    let serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    let scenario = fail::FailScenario::setup();
    health::reset_for_test();
    Faults {
        _scenario: scenario,
        _serial: serial,
    }
}

impl Drop for Faults {
    fn drop(&mut self) {
        health::reset_for_test();
    }
}

/// A process over `dir`: the persistence manager and the graph its start-up
/// recovered, persisting each statement the way the server's write path does.
struct Process {
    pm: PersistenceManager,
    store: GraphStore,
}

impl Process {
    fn start(dir: &Path) -> Self {
        let pm = PersistenceManager::new(dir).expect("the restart opens the directory");
        pm.tenants().create_tenant(T.into(), T.into(), None).ok();
        // Every acknowledged write is forced to disk, so the WAL's sync point
        // is on the path and "acknowledged" means what a client relies on.
        pm.set_wal_sync_for_test(true);
        let mut store = GraphStore::new();
        pm.recover_into(T, &mut store).expect("recovery");
        store.enable_write_log();
        Process { pm, store }
    }

    /// Run and persist one statement; `Ok` is an acknowledgement.
    fn write(&mut self, q: &str) -> Result<(), String> {
        QueryEngine::new()
            .execute_mut(q, &mut self.store, T)
            .map_err(|e| format!("{q}: {e}"))?;
        let muts = self.store.take_write_log();
        self.pm
            .apply_mutations(T, &self.store, &muts)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    /// `write`, with any panic caught and reported as `Err("panic: ..")`.
    fn write_catching(&mut self, q: &str) -> Result<(), String> {
        match std::panic::catch_unwind(AssertUnwindSafe(|| self.write(q))) {
            Ok(r) => r,
            Err(p) => Err(format!("panic: {}", panic_text(&*p))),
        }
    }
}

fn panic_text(p: &(dyn std::any::Any + Send)) -> String {
    p.downcast_ref::<String>()
        .cloned()
        .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_else(|| "<non-string panic>".into())
}

/// What a restart on `dir` recovers.
fn recovered(dir: &Path) -> GraphStore {
    let pm = PersistenceManager::new(dir).expect("the restart opens the directory");
    let mut store = GraphStore::new();
    pm.recover_into(T, &mut store).expect("recovery");
    store
}

/// The `:Op` keys a restart finds, each with how often it appears.
fn ops(store: &GraphStore) -> std::collections::BTreeMap<i64, usize> {
    invariants::values(store, "Op", "k")
}

fn expect_exactly(store: &GraphStore, acked: &[i64], context: &str) {
    let want: std::collections::BTreeMap<i64, usize> = acked.iter().map(|&k| (k, 1)).collect();
    assert_eq!(
        ops(store),
        want,
        "{context}: the restart must find every acknowledged write once, and nothing else"
    );
    invariants::assert_whole(store, context);
}

/// The common shape: acknowledged writes, one faulted write, more writes after
/// the fault is cleared, then a restart.
///
/// `expect_error` holds the faulted write's error up to inspection, so each
/// caller can say which error it must be.
fn fault_one_write(point: &str, action: &str, expect_error: impl Fn(&str)) {
    let _f = faults();
    let dir = tempfile::tempdir().unwrap();
    let mut acked = Vec::new();
    {
        let mut p = Process::start(dir.path());
        p.write("CREATE INDEX ON :Op(k)").expect("index");
        for k in 0..5 {
            p.write(&format!("CREATE (:Op {{k: {k}}})"))
                .expect("before the fault");
            acked.push(k);
        }
        p.write("MATCH (a:Op {k: 0}), (b:Op {k: 1}) CREATE (a)-[:NEXT]->(b)")
            .expect("edge");

        fail::cfg(point, action).unwrap();
        let err = p
            .write_catching("CREATE (:Op {k: 100})")
            .expect_err("the faulted write must fail");
        fail::remove(point);
        assert!(
            !err.starts_with("panic:"),
            "{point}={action}: the fault escaped as a panic: {err}"
        );
        expect_error(&err);

        // The process carries on. What the server would do here is refuse
        // writes (the degraded flag); this drives the persistence layer
        // directly, so the next write shows whether it is still usable.
        for k in 5..8 {
            p.write(&format!("CREATE (:Op {{k: {k}}})"))
                .expect("after the fault is cleared");
            acked.push(k);
        }
    }
    let store = recovered(dir.path());
    expect_exactly(&store, &acked, &format!("{point}={action}"));
    assert_eq!(
        store.edge_count(),
        1,
        "{point}={action}: the relationship written before the fault"
    );
}

fn is_os_error(code: i32) -> impl Fn(&str) {
    let want = std::io::Error::from_raw_os_error(code).to_string();
    move |err: &str| {
        assert!(
            err.contains(&want),
            "expected an error naming {want:?}, got {err:?}"
        )
    }
}

const EIO: i32 = 5;
const ENOSPC: i32 = 28;

#[test]
fn wal_append_eio_is_a_typed_error_and_loses_no_acknowledged_write() {
    fault_one_write(fp::WAL_APPEND, "return(eio)", is_os_error(EIO));
}

#[test]
fn wal_append_enospc_is_a_typed_error_and_loses_no_acknowledged_write() {
    fault_one_write(fp::WAL_APPEND, "return(enospc)", is_os_error(ENOSPC));
}

#[test]
fn a_short_wal_write_is_a_typed_error_and_loses_no_acknowledged_write() {
    fault_one_write(fp::WAL_APPEND, "return(short-enospc)", is_os_error(ENOSPC));
}

#[test]
fn wal_sync_eio_is_a_typed_error_and_loses_no_acknowledged_write() {
    fault_one_write(fp::WAL_SYNC, "return(eio)", is_os_error(EIO));
}

#[test]
fn a_failed_rocksdb_batch_write_is_a_typed_error_and_loses_no_acknowledged_write() {
    fault_one_write(fp::STORAGE_COMMIT, "return(enospc)", is_os_error(ENOSPC));
}

/// The fault on the second of several rows: a statement that is part-way
/// through its storage writes when the disk fails.
#[test]
fn a_fault_mid_statement_is_a_typed_error_and_the_restart_is_whole() {
    let _f = faults();
    let dir = tempfile::tempdir().unwrap();
    {
        let mut p = Process::start(dir.path());
        p.write("CREATE INDEX ON :Op(k)").expect("index");
        p.write("CREATE (:Op {k: 1})").expect("acked");
        fail::cfg(fp::WAL_APPEND, "1*off->return(eio)").unwrap();
        let err = p
            .write_catching("UNWIND range(10, 19) AS k CREATE (:Op {k: k})")
            .expect_err("the faulted statement must fail");
        fail::remove(fp::WAL_APPEND);
        assert!(!err.starts_with("panic:"), "{err}");
    }
    let store = recovered(dir.path());
    // The statement failed, and what it had staged before the failing row is
    // committed by design (`write_batch`: "the rows staged before the failure
    // are the ones the old per-row writes had already put on disk"). So the
    // restart may hold a prefix of it -- never a row it did not reach, and the
    // acknowledged write always.
    let found = ops(&store);
    assert_eq!(found.get(&1), Some(&1), "the acknowledged write: {found:?}");
    for (k, n) in &found {
        assert_eq!(*n, 1, "key {k} recovered {n} times");
        assert!(*k == 1 || (10..20).contains(k), "a key nothing wrote: {k}");
    }
    assert!(
        found.len() <= 2,
        "more of the statement than reached the WAL: {found:?}"
    );
    invariants::assert_whole(&store, "mid-statement WAL fault");
}

/// A panic under the WAL's mutex. The lock is taken with `.unwrap()`, so a
/// panic while it is held poisons it, and every later write would then panic
/// at the lock instead of returning an error.
#[test]
fn a_panic_during_a_wal_append_leaves_later_writes_working() {
    let _f = faults();
    let dir = tempfile::tempdir().unwrap();
    let mut acked = vec![];
    {
        let mut p = Process::start(dir.path());
        p.write("CREATE (:Op {k: 1})").expect("acked");
        acked.push(1);
        fail::cfg(fp::WAL_APPEND, "panic").unwrap();
        let _ = p.write_catching("CREATE (:Op {k: 2})");
        fail::remove(fp::WAL_APPEND);
        let next = p.write_catching("CREATE (:Op {k: 3})");
        assert!(
            next.is_ok(),
            "a write after a panicked one must succeed or fail with an error, not panic: {next:?}"
        );
        acked.push(3);
    }
    let store = recovered(dir.path());
    let found = ops(&store);
    for k in &acked {
        assert_eq!(found.get(k), Some(&1), "acknowledged key {k}: {found:?}");
    }
    invariants::assert_whole(&store, "after a panic in the WAL");
}

/// A WAL record cut short by a failed write is not left in front of the next
/// record. The logical WAL is not what recovery reads (#1592) -- RocksDB is --
/// but it is what audit and CDC readers replay, and a torn record in the
/// middle of the file makes every record after it unreadable to them.
#[test]
fn a_short_wal_write_does_not_hide_the_records_after_it() {
    let _f = faults();
    let dir = tempfile::tempdir().unwrap();
    {
        let mut p = Process::start(dir.path());
        p.write("CREATE (:Op {k: 1})").expect("acked");
        fail::cfg(fp::WAL_APPEND, "return(short-eio)").unwrap();
        let _ = p.write_catching("CREATE (:Op {k: 2})");
        fail::remove(fp::WAL_APPEND);
        p.write("CREATE (:Op {k: 3})")
            .expect("acked after the fault");
        p.pm.flush().ok();
    }
    let wal = samyama::persistence::Wal::new(dir.path().join("wal")).expect("open the WAL");
    let mut created = Vec::new();
    let replay = wal.replay(0, |e| {
        if let samyama::persistence::WalEntry::CreateNode { node_id, .. } = e {
            created.push(*node_id);
        }
        Ok(())
    });
    assert!(
        replay.is_ok(),
        "the WAL must replay past a failed append: {replay:?}"
    );
    assert_eq!(
        created.len(),
        2,
        "both acknowledged creates are in the WAL: {created:?}"
    );
}

/// A failed append closes the segment, and the segment's size and path go with
/// it: rotation and pruning (#2506) read both. Records already appended but
/// still buffered survive it whole.
#[test]
fn a_failed_append_keeps_buffered_records_and_the_segment_size_right() {
    use samyama::persistence::{Wal, WalEntry};
    let _f = faults();
    let dir = tempfile::tempdir().unwrap();
    let entry = |sequence| WalEntry::Checkpoint { sequence, timestamp: 0 };
    let mut wal = Wal::new(dir.path()).unwrap();
    for i in 1..=3 {
        wal.append_unsynced(entry(i)).unwrap();
    }
    fail::cfg(fp::WAL_APPEND, "return(short-enospc)").unwrap();
    wal.append_unsynced(entry(99)).unwrap_err();
    fail::remove(fp::WAL_APPEND);
    let on_disk = || -> u64 {
        std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().metadata().unwrap().len())
            .sum()
    };
    assert_eq!(wal.total_disk_bytes().unwrap(), on_disk(), "after the failure");
    wal.append_unsynced(entry(4)).unwrap();
    wal.flush().unwrap();
    assert_eq!(wal.total_disk_bytes().unwrap(), on_disk(), "after the next append");

    let mut seen = Vec::new();
    wal.replay(0, |e| {
        if let WalEntry::Checkpoint { sequence, .. } = e {
            seen.push(*sequence);
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(seen, vec![1, 2, 3, 4]);
}

// ---------------------------------------------------------------- snapshots

fn graph_for_export() -> GraphStore {
    let mut s = GraphStore::new();
    let mut prev = None;
    for i in 0..50i64 {
        let id = s.create_node("Imported");
        s.set_node_property(T, id, "i", i).unwrap();
        if let Some(p) = prev {
            s.create_edge(p, id, "NEXT").unwrap();
        }
        prev = Some(id);
    }
    s
}

/// A failed export leaves the previous snapshot at the path untouched and no
/// temporary file behind, whether the destination fails a write or the
/// final `fsync`.
#[test]
fn a_failed_export_keeps_the_previous_snapshot_and_leaves_no_temp_file() {
    let _f = faults();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("g.sgsnap");
    let g = graph_for_export();
    let opts = samyama::snapshot::WriteOptions::default();
    samyama::snapshot::write_file(&g, &path, &opts).expect("the first export");
    let before = std::fs::read(&path).unwrap();

    for (point, action) in [
        (fp::SNAPSHOT_EXPORT_WRITE, "return(enospc)"),
        (fp::SNAPSHOT_EXPORT_WRITE, "2*off->return(eio)"),
        (fp::SNAPSHOT_FILE_SYNC, "return(eio)"),
    ] {
        fail::cfg(point, action).unwrap();
        let r = std::panic::catch_unwind(AssertUnwindSafe(|| {
            samyama::snapshot::write_file(&g, &path, &opts)
        }));
        fail::remove(point);
        let r =
            r.unwrap_or_else(|p| panic!("{point}={action}: export panicked: {}", panic_text(&*p)));
        assert!(
            r.is_err(),
            "{point}={action}: the export must report the failure"
        );
        assert_eq!(
            std::fs::read(&path).unwrap(),
            before,
            "{point}={action}: the previous snapshot changed"
        );
        let left: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name())
            .collect();
        assert_eq!(
            left.len(),
            1,
            "{point}={action}: something was left beside the snapshot: {left:?}"
        );
    }
    let mut back = GraphStore::new();
    samyama::snapshot::import_tenant(&mut back, std::fs::File::open(&path).unwrap())
        .expect("still readable");
    assert_eq!(back.node_count(), 50);
    invariants::assert_whole(&back, "the snapshot kept after failed exports");
}

/// Library-level import: an error part-way through the body rolls back.
#[test]
fn an_import_that_fails_part_way_leaves_nothing_of_itself() {
    let _f = faults();
    let mut bytes = Vec::new();
    samyama::snapshot::export_tenant(&graph_for_export(), &mut bytes).unwrap();

    let mut store = GraphStore::new();
    store.create_node("Before");
    fail::cfg(fp::SNAPSHOT_IMPORT_RECORD, "20*off->return(eio)").unwrap();
    let r = std::panic::catch_unwind(AssertUnwindSafe(|| {
        samyama::snapshot::import_tenant(&mut store, &bytes[..])
    }));
    fail::remove(fp::SNAPSHOT_IMPORT_RECORD);
    let r = r.unwrap_or_else(|p| panic!("import panicked: {}", panic_text(&*p)));
    assert!(r.is_err(), "the import must report the failure");
    assert_eq!(
        store.get_nodes_by_label(&Label::new("Imported")).len(),
        0,
        "a partial import is visible"
    );
    assert_eq!(store.node_count(), 1, "the node that was there before");
    invariants::assert_whole(&store, "after a failed import");
}

// ------------------------------------------------------------- HTTP server

struct Server {
    state: samyama::http::server::AppState,
    pm: Arc<PersistenceManager>,
}

fn boot(dir: &Path) -> Server {
    health::reset_for_test();
    let pm = Arc::new(PersistenceManager::new(dir).expect("persistence"));
    pm.tenants().create_tenant(T.into(), T.into(), None).ok();
    pm.set_wal_sync_for_test(true);
    let mut store = GraphStore::new();
    pm.recover_into(T, &mut store).expect("recover");
    let state = samyama::http::server::AppState {
        store: Arc::new(tokio::sync::RwLock::new(store)),
        engine: Arc::new(QueryEngine::new()),
        data_path: None,
        tenant_manager: None,
        embed_pipeline: None,
        embed_cache: Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
        persistence: Some(pm.clone()),
        snapshot_key: None,
        transactions: Default::default(),
        query_catalogs: Default::default(),
    };
    Server { state, pm }
}

fn stop(server: Server) {
    let Server { state, pm } = server;
    pm.flush().ok();
    drop(state);
    assert_eq!(
        Arc::strong_count(&pm),
        1,
        "something still holds the database"
    );
}

async fn post(
    state: &samyama::http::server::AppState,
    uri: &str,
    content_type: &str,
    body: Vec<u8>,
) -> (u16, String) {
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;
    let app = axum::Router::new()
        .route(
            "/api/query",
            axum::routing::post(samyama::http::handler::query_handler),
        )
        .route(
            "/api/snapshot/import",
            axum::routing::post(samyama::http::handler::restore_snapshot_handler),
        )
        .with_state(state.clone());
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", content_type)
        .body(Body::from(body))
        .unwrap();
    // On its own task, so a panic in the handler comes back as a `JoinError`
    // -- what hyper's connection task sees -- instead of unwinding the test.
    match tokio::spawn(async move { app.oneshot(req).await }).await {
        Ok(res) => {
            let res = res.unwrap();
            let status = res.status().as_u16();
            let b = res.into_body().collect().await.unwrap().to_bytes();
            (status, String::from_utf8_lossy(&b).into_owned())
        }
        Err(e) if e.is_panic() => (0, format!("panic: {}", panic_text(&*e.into_panic()))),
        Err(e) => panic!("{e}"),
    }
}

async fn query(state: &samyama::http::server::AppState, q: &str) -> (u16, String) {
    post(
        state,
        "/api/query",
        "application/json",
        serde_json::json!({ "query": q }).to_string().into_bytes(),
    )
    .await
}

async fn import(state: &samyama::http::server::AppState, bytes: &[u8]) -> (u16, String) {
    let boundary = "----samyamafaultboundary";
    let mut body = Vec::new();
    body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    body.extend_from_slice(
        b"Content-Disposition: form-data; name=\"file\"; filename=\"g.sgsnap\"\r\n\r\n",
    );
    body.extend_from_slice(bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    post(
        state,
        "/api/snapshot/import",
        &format!("multipart/form-data; boundary={boundary}"),
        body,
    )
    .await
}

fn is_success(status: u16) -> bool {
    (200..300).contains(&status)
}

/// The client-facing promise: a 2xx from `/api/query` means the write is on
/// disk. The disk fails during the persist; whatever the server answers, a
/// success must survive the restart, and the server must refuse writes
/// afterwards rather than let memory run further ahead of the disk.
#[tokio::test(flavor = "current_thread")]
async fn a_write_the_server_acknowledges_survives_a_disk_fault() {
    let _f = faults();
    let dir = tempfile::tempdir().unwrap();
    let server = boot(dir.path());
    let (s, b) = query(&server.state, "CREATE (:Op {k: 1})").await;
    assert!(is_success(s), "{s} {b}");

    fail::cfg(fp::STORAGE_COMMIT, "return(eio)").unwrap();
    let (faulted, body) = query(&server.state, "CREATE (:Op {k: 2})").await;
    fail::remove(fp::STORAGE_COMMIT);
    assert_ne!(
        faulted, 0,
        "the fault escaped the handler as a panic: {body}"
    );

    let (after, body_after) = query(&server.state, "CREATE (:Op {k: 3})").await;
    assert_eq!(
        after, 503,
        "writes after a failed persist are refused: {body_after}"
    );
    stop(server);

    let store = recovered(dir.path());
    let found = ops(&store);
    assert_eq!(found.get(&1), Some(&1), "{found:?}");
    if is_success(faulted) {
        assert_eq!(
            found.get(&2),
            Some(&1),
            "the server answered {faulted} to a write that is not on disk after the restart: {body}"
        );
    }
    invariants::assert_whole(&store, "HTTP write under a disk fault");
}

/// The same promise for a write sent with an `Idempotency-Key` (#2176): it is
/// refused, and a retry is not answered with the success it never had.
#[tokio::test(flavor = "current_thread")]
async fn a_keyed_write_that_misses_the_disk_is_refused_and_so_is_its_retry() {
    let _f = faults();
    let dir = tempfile::tempdir().unwrap();
    let server = boot(dir.path());
    let send = || async {
        use tower::ServiceExt;
        let app = axum::Router::new()
            .route("/api/query", axum::routing::post(samyama::http::handler::query_handler))
            .with_state(server.state.clone());
        let body = serde_json::json!({ "query": "CREATE (:Op {k: 7})" }).to_string();
        let req = axum::http::Request::post("/api/query")
            .header("content-type", "application/json")
            .header("idempotency-key", "k7")
            .body(axum::body::Body::from(body))
            .unwrap();
        app.oneshot(req).await.unwrap().status().as_u16()
    };
    fail::cfg(fp::STORAGE_COMMIT, "return(enospc)").unwrap();
    let first = send().await;
    fail::remove(fp::STORAGE_COMMIT);
    let retry = send().await;
    stop(server);
    let found = ops(&recovered(dir.path()));
    assert_eq!(found.get(&7), None, "the write never reached disk");
    assert_eq!((first, retry), (500, 503));
}

/// An import whose persist fails is refused, and the restart has none of it.
#[tokio::test(flavor = "current_thread")]
async fn an_import_whose_persist_fails_is_refused_and_leaves_nothing_on_disk() {
    let _f = faults();
    let dir = tempfile::tempdir().unwrap();
    let mut bytes = Vec::new();
    samyama::snapshot::export_tenant(&graph_for_export(), &mut bytes).unwrap();

    let server = boot(dir.path());
    let (s, b) = query(&server.state, "CREATE (:Op {k: 1})").await;
    assert!(is_success(s), "{s} {b}");
    fail::cfg(fp::STORAGE_COMMIT, "return(enospc)").unwrap();
    let (status, body) = import(&server.state, &bytes).await;
    fail::remove(fp::STORAGE_COMMIT);
    assert_ne!(status, 0, "the fault escaped as a panic: {body}");
    assert!(
        !is_success(status),
        "an import that did not reach disk was acknowledged: {status} {body}"
    );
    stop(server);

    let store = recovered(dir.path());
    assert_eq!(
        store.get_nodes_by_label(&Label::new("Imported")).len(),
        0,
        "part of a refused import came back"
    );
    assert_eq!(ops(&store).get(&1), Some(&1));
    invariants::assert_whole(&store, "after a refused import");
}

/// An import that fails reading its body is refused, leaves nothing in
/// memory, and the next write does not carry any of it to disk.
#[tokio::test(flavor = "current_thread")]
async fn an_import_that_fails_mid_body_leaves_nothing_in_memory_or_on_disk() {
    let _f = faults();
    let dir = tempfile::tempdir().unwrap();
    let mut bytes = Vec::new();
    samyama::snapshot::export_tenant(&graph_for_export(), &mut bytes).unwrap();

    let server = boot(dir.path());
    fail::cfg(fp::SNAPSHOT_IMPORT_RECORD, "20*off->return(eio)").unwrap();
    let (status, body) = import(&server.state, &bytes).await;
    fail::remove(fp::SNAPSHOT_IMPORT_RECORD);
    assert_ne!(status, 0, "the fault escaped as a panic: {body}");
    assert!(!is_success(status), "{status} {body}");
    assert_eq!(
        server
            .state
            .store
            .read()
            .await
            .get_nodes_by_label(&Label::new("Imported"))
            .len(),
        0,
        "a partial import is visible"
    );
    let (s, b) = query(&server.state, "CREATE (:Op {k: 1})").await;
    assert!(
        is_success(s),
        "an import that failed before persisting does not degrade the server: {s} {b}"
    );
    stop(server);

    let store = recovered(dir.path());
    assert_eq!(
        store.get_nodes_by_label(&Label::new("Imported")).len(),
        0,
        "part of a failed import reached disk"
    );
    assert_eq!(ops(&store).get(&1), Some(&1));
    invariants::assert_whole(&store, "after a failed import");
}

/// A panic part-way through an import. The handler holds the store's write
/// lock with the write log enabled; nothing catches the panic, so whatever the
/// import had created stays in memory, and its journal is still in the log for
/// the next write to persist.
#[tokio::test(flavor = "current_thread")]
async fn a_panic_mid_import_leaves_nothing_in_memory_or_on_disk() {
    let _f = faults();
    let dir = tempfile::tempdir().unwrap();
    let mut bytes = Vec::new();
    samyama::snapshot::export_tenant(&graph_for_export(), &mut bytes).unwrap();

    let server = boot(dir.path());
    fail::cfg(fp::SNAPSHOT_IMPORT_RECORD, "20*off->panic").unwrap();
    let (status, body) = import(&server.state, &bytes).await;
    fail::remove(fp::SNAPSHOT_IMPORT_RECORD);
    let visible = server
        .state
        .store
        .read()
        .await
        .get_nodes_by_label(&Label::new("Imported"))
        .len();
    let (s, b) = query(&server.state, "CREATE (:Op {k: 1})").await;
    stop(server);
    let store = recovered(dir.path());
    let on_disk = store.get_nodes_by_label(&Label::new("Imported")).len();

    assert_ne!(
        status, 0,
        "the panic escaped the handler instead of becoming an error response: {body}"
    );
    assert_eq!(visible, 0, "a partial import is visible in memory");
    assert!(is_success(s), "{s} {b}");
    assert_eq!(
        on_disk, 0,
        "the next write persisted part of the panicked import"
    );
    invariants::assert_whole(&store, "after a panicked import");
}

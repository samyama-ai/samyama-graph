//! #2276: waiting for in-flight query memory must not stop the server, and a
//! cap must not make small queries run one at a time.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::{BoundParams, QueryEngine, QueryMemoryPool};

const NODES: usize = 20_000;
const SORT: &str = "MATCH (a:P) RETURN a.name AS n ORDER BY n DESC";

fn build_graph() -> GraphStore {
    let mut g = GraphStore::new();
    let mut prev = None;
    for i in 0..NODES {
        let id = g.create_node("P");
        g.set_node_property("default", id, "i", PropertyValue::Integer(i as i64)).unwrap();
        g.set_node_property("default", id, "name", PropertyValue::String(format!("person_{i:08}")))
            .unwrap();
        if let Some(p) = prev {
            g.create_edge(p, id, "R").unwrap();
        }
        prev = Some(id);
    }
    g
}

/// Bytes the pool holds for `q` while its rows are being streamed.
fn reserved_while_streaming(g: &GraphStore, q: &str) -> usize {
    let pool = Arc::new(QueryMemoryPool::new(1 << 30));
    let engine = QueryEngine::new().with_memory_pool(Arc::clone(&pool));
    let mut peak = 0;
    engine
        .execute_streaming_with_params(q, g, &BoundParams::new(), 512, &mut |_, _| {
            peak = peak.max(pool.reserved_bytes());
            Ok(())
        })
        .unwrap();
    peak
}

/// A streamed read holds pool memory while it waits for its consumer, which is
/// a task on the same runtime. More reads than there are workers then wait for
/// that memory. If the wait parks the workers, the consumer never runs, the
/// stream never ends and nothing is ever released.
#[test]
fn reads_waiting_for_memory_do_not_starve_the_consumer_of_a_streamed_read() {
    let g = Arc::new(build_graph());
    // Room for one sort, not for two.
    let cap = reserved_while_streaming(&g, SORT) * 6 / 5;
    let engine = Arc::new(QueryEngine::new().with_in_flight_memory_cap(cap));

    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let handle = rt.handle().clone();
    let (chunk_tx, mut chunk_rx) = tokio::sync::mpsc::channel::<usize>(1);
    let (first_tx, first_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<usize>();

    let (e, store, h) = (Arc::clone(&engine), Arc::clone(&g), handle.clone());
    rt.spawn_blocking(move || {
        let mut first = Some(first_tx);
        e.execute_streaming_with_params(SORT, &store, &BoundParams::new(), 512, &mut |_, rows| {
            h.block_on(chunk_tx.send(rows.len())).map_err(|e| e.to_string())?;
            if let Some(tx) = first.take() {
                let _ = tx.send(());
            }
            Ok(())
        })
        .unwrap();
    });
    first_rx.recv_timeout(Duration::from_secs(30)).expect("the stream sends its first chunk");

    // As the server runs them: on the workers, not on blocking threads.
    let started = Arc::new(AtomicUsize::new(0));
    for _ in 0..4 {
        let (e, store, tx, s) =
            (Arc::clone(&engine), Arc::clone(&g), done_tx.clone(), Arc::clone(&started));
        rt.spawn(async move {
            s.fetch_add(1, Ordering::SeqCst);
            let _ = tx.send(e.execute_with_params(SORT, &store, &BoundParams::new()).unwrap().len());
        });
    }
    let until = Instant::now() + Duration::from_secs(5);
    while started.load(Ordering::SeqCst) < 2 && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_millis(200));

    let (streamed_tx, streamed_rx) = mpsc::channel::<usize>();
    rt.spawn(async move {
        let mut n = 0;
        while let Some(k) = chunk_rx.recv().await {
            n += k;
        }
        let _ = streamed_tx.send(n);
    });

    let streamed = streamed_rx.recv_timeout(Duration::from_secs(30));
    let sorts: Vec<_> = (0..4).map(|_| done_rx.recv_timeout(Duration::from_secs(30))).collect();
    // Before the asserts: a failing run has parked workers, and dropping the
    // runtime would wait for them.
    rt.shutdown_background();
    assert_eq!(streamed, Ok(NODES), "the streamed read never finished");
    assert_eq!(sorts, vec![Ok(NODES); 4], "the waiting reads never finished");
}

/// `n` streamed point reads, each holding its admission until all `n` are
/// admitted. Returns how many were in flight together.
fn point_reads_together(engine: &QueryEngine, g: &GraphStore, n: usize) -> usize {
    let gate = (Mutex::new(0usize), Condvar::new());
    std::thread::scope(|s| {
        for _ in 0..n {
            s.spawn(|| {
                engine
                    .execute_streaming_with_params(
                        "MATCH (a:P {i: 7}) RETURN a.name",
                        g,
                        &BoundParams::new(),
                        512,
                        &mut |_, _| {
                            let mut seen = gate.0.lock().unwrap();
                            *seen += 1;
                            gate.1.notify_all();
                            let _ = gate.1.wait_timeout_while(seen, Duration::from_secs(3), |k| *k < n);
                            Err("done".into())
                        },
                    )
                    .unwrap_err();
            });
        }
        std::thread::sleep(Duration::from_secs(2));
        let together = *gate.0.lock().unwrap();
        together
    })
}

#[test]
fn small_reads_run_together_under_a_cap() {
    let g = build_graph();
    let engine = QueryEngine::new().with_in_flight_memory_cap(64 * 1024 * 1024);
    assert_eq!(point_reads_together(&engine, &g, 6), 6, "on a cold pool");

    // One heavy query must not size every later small one.
    engine.execute_with_params(SORT, &g, &BoundParams::new()).unwrap();
    assert_eq!(point_reads_together(&engine, &g, 6), 6, "after a heavy query");
}

/// A budget counts what an aggregate holds, not every row it has read.
#[test]
fn aggregates_that_hold_little_are_not_refused() {
    let g = build_graph();
    let engine = QueryEngine::new().with_memory_budget(700 * 1024);
    for q in [
        "MATCH (a:P)-[:R]->(b) WITH a.i % 2 AS g, count(b) AS c, sum(b.i) AS s RETURN g, c, s ORDER BY g",
        "MATCH (a:P)-[:R]->(b) RETURN count(DISTINCT a.i % 3) AS c",
        "MATCH (a:P)-[:R]->(b) RETURN a.i % 2 AS g, collect(DISTINCT b.i % 5) AS c",
    ] {
        let out = engine.execute_with_params(q, &g, &BoundParams::new());
        assert!(out.is_ok(), "{q}: {}", out.unwrap_err());
    }
}

//! Agent memory against the graph it lives in (#2243, Samyama Smriti Phase 0).
//!
//! The Smriti spec (§13) says agent memory "must not noticeably degrade
//! normal Samyama Graph workloads", and that the latencies quoted in the
//! Smriti issues are hypotheses to test, not targets. This measures them, on
//! a stated synthetic workload, so the targets can be set from numbers:
//!
//! 1. **RAM** per episode, fact and entity, at growing sizes (linear or not).
//! 2. **`remember`** latency: in process, and persisted through RocksDB.
//! 3. **`recall`** latency: hot memory only, and with consolidated episodes
//!    included -- the cost of history.
//! 4. **Consolidation** run time against the number of episodes.
//! 5. **Cypher P95/P99 while memory is written and consolidated** at the same
//!    time. Consolidation takes the store's one write lock (§10), so this is
//!    the measurement the spec requires.
//! 6. **Vector index** over episode embeddings: its size, and its rebuild
//!    time, which is what recovery pays.
//!
//! Checkpoint + rollback is measured by `checkpoint_rollback_benchmark`
//! (#2093) and not repeated here.
//!
//! `cargo bench --bench smriti_memory_benchmark -- [--sizes 1000,10000,50000] [--json out.json]`
//!
//! Release only, on a quiet host, and compare the calibration line before the
//! timings (#529).

use std::sync::Arc;
use std::time::{Duration, Instant};

use samyama::agent::consolidate::{consolidate_in, new_run_id, CommonWords, ConsolidateParams};
use samyama::agent::memory_labels::agent_memory_use;
use samyama::agent::smriti::{
    labels, recall, remember, remember_in, EntityInput, EpisodeInput, RecallQuery, RelationInput,
    RememberInput,
};
use samyama::graph::{GraphStore, Label, PropertyMap, PropertyValue};
use samyama::persistence::{PersistedWriter, PersistenceManager};
use samyama::query::{BoundParams, QueryEngine};
use tokio::sync::RwLock;

#[path = "common/bench_setup.rs"]
mod bench_setup;

const TENANT: &str = "default";
const DIMS: usize = 128;
const TOOLS: [&[&str]; 3] = [
    &["search_flights", "hold_seat", "pay"],
    &["lookup_account", "reset_password"],
    &["query_graph", "summarise"],
];
const WORDS: [&str; 12] = [
    "flight", "delhi", "refund", "password", "invoice", "graph", "summary", "seat", "account",
    "mumbai", "policy", "report",
];

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1)).cloned()
}

/// Episode `i`: 50 sessions, two entities, one fact, a tool trajectory, an
/// embedding. The same input for the same `i` on every run.
fn episode(i: usize, with_embedding: bool) -> RememberInput {
    let w = |k: usize| WORDS[(i * 7 + k * 3) % WORDS.len()];
    let person = format!("user{}", i % 500);
    let thing = format!("{}-{}", w(1), i % 97);
    RememberInput {
        episode: EpisodeInput {
            session_id: format!("s{}", i % 50),
            content: format!("{} asked about {} {} {}", person, w(0), w(1), w(2)),
            observed_at: Some(1_700_000_000_000 + i as i64 * 1000),
            task: Some(format!("help with {}", w(0))),
            tools: TOOLS[i % TOOLS.len()].iter().map(|t| t.to_string()).collect(),
            reward: Some(0.9),
            ..EpisodeInput::default()
        },
        entities: vec![
            EntityInput { name: person.clone(), ..EntityInput::default() },
            EntityInput { name: thing.clone(), ..EntityInput::default() },
        ],
        relations: vec![RelationInput {
            subject: person,
            relation: "asked_about".into(),
            object: thing,
            ..RelationInput::default()
        }],
        embedding: with_embedding
            .then(|| (0..DIMS).map(|d| (((i * 31 + d * 17) % 97) as f32) / 97.0).collect()),
    }
}

fn count(store: &GraphStore, label: &str) -> usize {
    store.nodes_with_label(&Label::new(label)).map_or(0, |s| s.len())
}

/// `n` people, each knowing three others, with an index on `id`: the
/// domain workload agent memory shares a store with.
fn domain(n: usize) -> GraphStore {
    let mut store = GraphStore::new();
    let ids: Vec<_> = (0..n)
        .map(|i| {
            let mut p = PropertyMap::new();
            p.insert("id".into(), PropertyValue::Integer(i as i64));
            store.create_node_with_properties(TENANT, vec![Label::new("Person")], p)
        })
        .collect();
    for i in 0..n {
        for k in 1..=3 {
            store.create_edge(ids[i], ids[(i * 13 + k) % n], "KNOWS").unwrap();
        }
    }
    QueryEngine::new().execute_mut("CREATE INDEX ON :Person(id)", &mut store, TENANT).unwrap();
    store
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(f64::total_cmp);
    v[((v.len() as f64 - 1.0) * p).round() as usize]
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

/// A store holding `n` episodes written in process; and the `remember`
/// latencies, in ms.
fn remembered(n: usize, with_embedding: bool) -> (GraphStore, Vec<f64>) {
    let mut store = GraphStore::new();
    let mut lat = Vec::with_capacity(n);
    for i in 0..n {
        let input = episode(i, with_embedding);
        let t = Instant::now();
        remember_in(&mut store, TENANT, &input, 1_800_000_000_000).expect("remember");
        lat.push(ms(t.elapsed()));
    }
    (store, lat)
}

fn main() {
    bench_setup::init();
    let args: Vec<String> = std::env::args().collect();
    let sizes: Vec<usize> = arg(&args, "--sizes")
        .unwrap_or_else(|| "1000,10000,50000".into())
        .split(',')
        .map(|s| s.trim().parse().expect("--sizes takes numbers"))
        .collect();
    let json_out = arg(&args, "--json");
    let calibration = bench_setup::report_calibration();
    let mut record = serde_json::json!({
        "calibration_ms": ms(calibration),
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "sizes": sizes,
    });

    // 1-3: RAM, remember, recall.
    println!("\n## 1-3. RAM per item, remember and recall\n");
    println!("| episodes | facts | entities | agent bytes | B/episode (all memory) | remember p50 ms | p99 ms | recall hot p50 ms | recall +consolidated p50 ms |");
    println!("|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    let mut rows = Vec::new();
    for &n in &sizes {
        let (mut store, mut lat) = remembered(n, true);
        let used = agent_memory_use(&store);
        let (eps, facts, ents) = (count(&store, labels::EPISODE), count(&store, labels::FACT), count(&store, labels::ENTITY));
        let q = |include: bool| RecallQuery {
            text: Some("refund flight".into()),
            k: 10,
            include_consolidated: include,
            ..RecallQuery::default()
        };
        // Consolidate first, so "hot" leaves the distilled episodes out and
        // "+consolidated" reads them too: the cost of reading history.
        consolidate_in(&mut store, TENANT, &ConsolidateParams::default(), 1_900_000_000_000,
                       &new_run_id(1_900_000_000_000), &CommonWords).expect("consolidate");
        let time_recall = |include: bool| {
            let mut v: Vec<f64> = (0..20)
                .map(|_| {
                    let t = Instant::now();
                    std::hint::black_box(recall(&store, &q(include)).expect("recall"));
                    ms(t.elapsed())
                })
                .collect();
            pct(&mut v, 0.5)
        };
        let (hot, all) = (time_recall(false), time_recall(true));
        let (p50, p99) = (pct(&mut lat, 0.5), pct(&mut lat, 0.99));
        println!(
            "| {n} | {facts} | {ents} | {} | {:.0} | {p50:.3} | {p99:.3} | {hot:.2} | {all:.2} |",
            used.bytes, used.bytes as f64 / eps as f64
        );
        rows.push(serde_json::json!({"episodes": n, "facts": facts, "entities": ents,
            "agent_bytes": used.bytes, "agent_nodes": used.nodes, "agent_edges": used.edges,
            "remember_p50_ms": p50, "remember_p99_ms": p99,
            "recall_hot_p50_ms": hot, "recall_with_consolidated_p50_ms": all}));
    }
    record["ram_remember_recall"] = serde_json::json!(rows);

    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();

    // 2b: remember persisted through RocksDB.
    println!("\n## 2b. remember, persisted (RocksDB, one transaction each)\n");
    let persisted = rt.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let pm = PersistenceManager::new(dir.path()).expect("persistence");
        pm.tenants().create_tenant(TENANT.into(), TENANT.into(), None).ok();
        let writer = PersistedWriter::new(Arc::new(RwLock::new(GraphStore::new())), Some(Arc::new(pm)));
        let mut v = Vec::new();
        for i in 0..500 {
            let t = Instant::now();
            remember(&writer, TENANT, episode(i, true)).await.expect("remember");
            v.push(ms(t.elapsed()));
        }
        v
    });
    let mut p = persisted.clone();
    let (pp50, pp99) = (pct(&mut p, 0.5), pct(&mut p, 0.99));
    println!("500 episodes: p50 {pp50:.3} ms, p99 {pp99:.3} ms");
    record["remember_persisted"] = serde_json::json!({"episodes": 500, "p50_ms": pp50, "p99_ms": pp99});

    // 4: consolidation against episodes.
    println!("\n## 4. Consolidation run time\n\n| episodes | run ms | consolidated | new rules | new facts |\n|---:|---:|---:|---:|---:|");
    let mut cons = Vec::new();
    for &n in &sizes {
        let (mut store, _) = remembered(n, false);
        let t = Instant::now();
        let out = consolidate_in(&mut store, TENANT, &ConsolidateParams::default(), 1_900_000_000_000,
                                 &new_run_id(1_900_000_000_000), &CommonWords).expect("consolidate");
        let run = ms(t.elapsed());
        println!("| {n} | {run:.1} | {} | {} | {} |", out.consolidated_episodes, out.new_procedural_rules, out.new_semantic_facts);
        cons.push(serde_json::json!({"episodes": n, "run_ms": run, "consolidated": out.consolidated_episodes,
            "new_rules": out.new_procedural_rules, "new_facts": out.new_semantic_facts}));
    }
    record["consolidation"] = serde_json::json!(cons);

    // 5: Cypher latency while memory is written and consolidated.
    println!("\n## 5. Cypher latency, alone and while memory is written and consolidated\n");
    let (alone, busy, writes) = rt.block_on(async {
        let store = Arc::new(RwLock::new(domain(20_000)));
        let engine = Arc::new(QueryEngine::new());
        let reads = |store: Arc<RwLock<GraphStore>>, engine: Arc<QueryEngine>, n: usize| async move {
            let mut v = Vec::with_capacity(n);
            for i in 0..n {
                let mut params = BoundParams::new();
                params.insert("id".into(), PropertyValue::Integer((i * 37 % 20_000) as i64));
                let t = Instant::now();
                {
                    let s = store.read().await;
                    std::hint::black_box(engine.execute_with_params(
                        "MATCH (p:Person {id: $id})-[:KNOWS]->(f) RETURN count(f) AS c", &s, &params).unwrap());
                }
                v.push(ms(t.elapsed()));
                tokio::task::yield_now().await;
            }
            v
        };
        let alone = reads(store.clone(), engine.clone(), 4000).await;
        let writer = PersistedWriter::in_memory(store.clone());
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let w = {
            let stop = stop.clone();
            tokio::spawn(async move {
                let mut i = 0usize;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    remember(&writer, TENANT, episode(i, true)).await.expect("remember");
                    i += 1;
                    if i.is_multiple_of(500) {
                        let now = 1_900_000_000_000 + i as i64;
                        writer.write(TENANT, |s| consolidate_in(s, TENANT, &ConsolidateParams::default(), now,
                            &new_run_id(now), &CommonWords)).await.expect("consolidate");
                    }
                    tokio::task::yield_now().await;
                }
                i
            })
        };
        let busy = reads(store.clone(), engine.clone(), 4000).await;
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        (alone, busy, w.await.unwrap())
    });
    let (mut a, mut b) = (alone, busy);
    let row = |v: &mut Vec<f64>| (pct(v, 0.5), pct(v, 0.95), pct(v, 0.99));
    let (a50, a95, a99) = row(&mut a);
    let (b50, b95, b99) = row(&mut b);
    println!("| | p50 ms | p95 ms | p99 ms |\n|---|---:|---:|---:|");
    println!("| Cypher alone | {a50:.3} | {a95:.3} | {a99:.3} |");
    println!("| Cypher while {writes} episodes were remembered (consolidating every 500) | {b50:.3} | {b95:.3} | {b99:.3} |");
    println!("| ratio | {:.2}x | {:.2}x | {:.2}x |", b50 / a50, b95 / a95, b99 / a99);
    record["cypher_under_memory_writes"] = serde_json::json!({
        "query": "MATCH (p:Person {id: $id})-[:KNOWS]->(f) RETURN count(f), 20,000 people, 4,000 reads",
        "alone": {"p50_ms": a50, "p95_ms": a95, "p99_ms": a99},
        "with_memory_writes": {"p50_ms": b50, "p95_ms": b95, "p99_ms": b99, "episodes_written": writes},
        "p99_ratio": b99 / a99,
    });

    // 6: vector index over episode embeddings.
    println!("\n## 6. Vector index over episode embeddings ({DIMS}-d)\n\n| episodes | build (= rebuild on recovery) ms | index bytes |\n|---:|---:|---:|");
    let mut vec_rows = Vec::new();
    for &n in &sizes {
        let (mut store, _) = remembered(n, true);
        let t = Instant::now();
        QueryEngine::new()
            .execute_mut(&format!("CREATE VECTOR INDEX agent_ep FOR (e:{}) ON (e.embedding) OPTIONS {{dimensions: {DIMS}, similarity: 'cosine'}}",
                labels::EPISODE), &mut store, TENANT)
            .expect("vector index");
        let build = ms(t.elapsed());
        let bytes: usize = store.index_memory().iter().filter(|i| i.kind == "vector").map(|i| i.bytes).sum();
        println!("| {n} | {build:.1} | {bytes} |");
        vec_rows.push(serde_json::json!({"episodes": n, "build_ms": build, "index_bytes": bytes}));
    }
    record["vector_index"] = serde_json::json!(vec_rows);

    bench_setup::report_drift(calibration);
    if let Some(path) = json_out {
        std::fs::write(&path, serde_json::to_string_pretty(&record).unwrap() + "\n").expect("write --json");
        eprintln!("wrote {path}");
    }
}

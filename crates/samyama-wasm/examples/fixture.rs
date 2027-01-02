//! Writes the graph `tests/node.mjs` loads, and this machine's own answers to
//! the queries it runs, so that the browser build is compared with the native
//! one and not with numbers typed in by hand.
//!
//! `cargo run -p samyama-wasm --example fixture -- <directory>`

use samyama::{GraphStore, QueryEngine};

const QUERIES: &[&str] = &[
    "MATCH (n) RETURN count(n) AS nodes",
    "MATCH ()-[r]->() RETURN type(r) AS type, count(r) AS edges ORDER BY type",
    "MATCH (p:Person {id: 42})-[:KNOWS]->(q) RETURN q.id AS id, q.name AS name ORDER BY id",
    "MATCH (p:Person)-[:KNOWS*1..3]->(q:Person) WHERE p.id < 200 RETURN count(q) AS reached",
    "MATCH (p:Person)-[:LIVES_IN]->(c:City) RETURN c.name AS city, count(p) AS people, avg(p.age) AS age ORDER BY people DESC, city LIMIT 5",
    "MATCH (p:Person) WHERE p.name STARTS WITH 'person-12' RETURN p ORDER BY p.id LIMIT 3",
    "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*1..6]->(b:Person {id: 900})) RETURN length(path) AS hops",
    "CALL db.index.vector.queryNodes('faces', 5, [0.1, 0.9, 0.3]) YIELD node, score RETURN node.id AS id, score",
    "CALL algo.pageRank('Person', 'KNOWS') YIELD node, score RETURN node.id AS id ORDER BY score DESC, id LIMIT 5",
    "RETURN date('2026-12-24') + duration('P1M') AS next",
    // Refused, and with the same words.
    "CREATE (x:Person)",
    "MATCH (n RETURN n",
];

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::path::PathBuf::from(std::env::args().nth(1).ok_or("usage: fixture <directory>")?);
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    for statement in [
        "CREATE VECTOR INDEX faces FOR (p:Person) ON (p.face) OPTIONS {dimensions: 3, similarity: 'cosine'}",
        "UNWIND range(0, 19) AS i CREATE (:City {id: i, name: 'city-' + toString(i)})",
        "UNWIND range(0, 1999) AS i CREATE (:Person {id: i, name: 'person-' + toString(i), age: 18 + i % 60, \
         face: [toFloat(i % 7), toFloat(i % 11), toFloat(i % 13 + 1)]})",
        // 2,000 + 4 * 2,000 = 10,000 edges.
        "MATCH (p:Person), (c:City) WHERE c.id = p.id * 7 % 20 CREATE (p)-[:LIVES_IN]->(c)",
    ] {
        engine.execute_mut(statement, &mut store, "default").map_err(|e| format!("{statement}: {e}"))?;
    }
    // One statement a step: each tries 4 million pairs, and all four in one
    // can pass the engine's 120 s limit in a debug build on a busy machine.
    for step in [1, 13, 101, 977] {
        let statement = format!(
            "MATCH (p:Person), (q:Person) WHERE q.id = (p.id * 3 + {step}) % 2000 CREATE (p)-[:KNOWS]->(q)"
        );
        engine.execute_mut(&statement, &mut store, "default").map_err(|e| format!("{statement}: {e}"))?;
    }
    assert_eq!(store.edge_count(), 10_000);

    let mut sgsnap = Vec::new();
    samyama::snapshot::export_tenant(&store, &mut sgsnap)?;
    let graph = samyama_wasm::Graph::load(&sgsnap)?;
    let answers: Vec<_> = QUERIES
        .iter()
        .map(|q| match graph.answer(q) {
            Ok(json) => (q, "answer", json),
            Err(e) => (q, "error", e),
        })
        .collect();

    std::fs::create_dir_all(&dir)?;
    std::fs::write(dir.join("graph.sgsnap"), &sgsnap)?;
    let quoted = |s: &str| format!("{s:?}").replace("\\'", "'");
    let lines: Vec<String> = answers
        .iter()
        .map(|(q, kind, text)| format!("[{}, {}, {}]", quoted(q), quoted(kind), quoted(text)))
        .collect();
    std::fs::write(dir.join("answers.json"), format!("[\n{}\n]\n", lines.join(",\n")))?;
    println!("{} bytes of snapshot, {} queries", sgsnap.len(), lines.len());
    Ok(())
}

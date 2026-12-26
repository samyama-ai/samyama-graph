//! The Edge-tier knowledge graph (HW-03, #1678), shared by
//! `examples/edge_tier_kg` (which writes it as a `.sgsnap`) and
//! `tests/edge_tier_query_set.rs` (which runs the 50-query set on a small copy).
//!
//! A citation graph of the kind an on-premise gateway or a clinic serves:
//!
//! | | at `scale = 1.0` |
//! |---|---:|
//! | `Document {id, title, year, embedding}` (64-d `Vector`, cosine index) | 50,000 |
//! | `Author {id, name}` | 20,000 |
//! | `Topic {id, name, depth}` | 2,000 |
//! | `CITES` Document→Document | 700,000 |
//! | `ABOUT` Document→Topic (3 per document) | 150,000 |
//! | `SUBTOPIC_OF` Topic→Topic (a tree) | 1,999 |
//! | `WROTE` Author→Document (the rest) | 148,001 |
//! | **edges** | **1,000,000** |
//!
//! Deterministic: the same `scale` and `seed` build the same graph on every
//! platform. A document's embedding is its first topic's centroid plus noise,
//! so a vector search near a topic finds that topic's documents.
//!
//! Every id the query set names is below 1,000 (documents), 500 (authors) and
//! 50 (topics), which every `scale` the test uses keeps.

use samyama::graph::{GraphStore, NodeId, PropertyValue};
use samyama::vector::DistanceMetric;

/// Embedding width.
pub const DIMS: usize = 64;

/// xorshift64*: the same sequence on every platform.
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
    /// A float in `[-1, 1)`.
    pub fn unit(&mut self) -> f32 {
        (self.next() >> 40) as f32 / (1u64 << 23) as f32 - 1.0
    }
}

/// Topic `t`'s centroid: fixed by `t` alone, so the query set can name it.
pub fn topic_centroid(t: usize) -> Vec<f32> {
    let mut r = Rng(0x9E37_79B9_7F4A_7C15 ^ (t as u64 + 1));
    (0..DIMS).map(|_| r.unit()).collect()
}

/// Sizes at `scale`; edges always total `scale * 1,000,000` (rounded).
pub struct Shape {
    pub documents: usize,
    pub authors: usize,
    pub topics: usize,
    pub cites: usize,
    pub about_per_doc: usize,
    pub wrote: usize,
}

impl Shape {
    pub fn at(scale: f64) -> Shape {
        let s = |n: f64| ((n * scale).round() as usize).max(1);
        let documents = s(50_000.0);
        let topics = s(2_000.0).max(50);
        let edges = s(1_000_000.0);
        let cites = s(700_000.0);
        let about_per_doc = 3;
        let subtopic = topics - 1;
        let wrote = edges.saturating_sub(cites + documents * about_per_doc + subtopic).max(documents);
        Shape { documents, authors: s(20_000.0).max(500), topics, cites, about_per_doc, wrote }
    }

    pub fn edges(&self) -> usize {
        self.cites + self.documents * self.about_per_doc + (self.topics - 1) + self.wrote
    }
}

/// Build the graph, with property indexes on every `id` and a cosine vector
/// index on `Document.embedding`.
pub fn build(scale: f64, seed: u64) -> Result<GraphStore, Box<dyn std::error::Error>> {
    let shape = Shape::at(scale);
    let mut rng = Rng(seed.max(1));
    let mut store = GraphStore::new();
    let t = "default";

    let mut topic: Vec<NodeId> = Vec::with_capacity(shape.topics);
    for i in 0..shape.topics {
        let id = store.create_node("Topic");
        store.set_node_property(t, id, "id", PropertyValue::Integer(i as i64))?;
        store.set_node_property(t, id, "name", PropertyValue::String(format!("topic-{i}")))?;
        // Topic i's parent is (i - 1) / 10: a tree ten wide, rooted at 0.
        let depth = std::iter::successors(Some(i), |&x| (x > 0).then(|| (x - 1) / 10)).count() - 1;
        store.set_node_property(t, id, "depth", PropertyValue::Integer(depth as i64))?;
        topic.push(id);
    }
    for i in 1..shape.topics {
        store.create_edge(topic[i], topic[(i - 1) / 10], "SUBTOPIC_OF")?;
    }

    let mut author: Vec<NodeId> = Vec::with_capacity(shape.authors);
    for i in 0..shape.authors {
        let id = store.create_node("Author");
        store.set_node_property(t, id, "id", PropertyValue::Integer(i as i64))?;
        store.set_node_property(t, id, "name", PropertyValue::String(format!("author-{i}")))?;
        author.push(id);
    }

    store.create_vector_index("Document", "embedding", DIMS, DistanceMetric::Cosine)?;
    let centroids: Vec<Vec<f32>> = (0..shape.topics).map(topic_centroid).collect();
    let mut doc: Vec<NodeId> = Vec::with_capacity(shape.documents);
    for i in 0..shape.documents {
        let id = store.create_node("Document");
        store.set_node_property(t, id, "id", PropertyValue::Integer(i as i64))?;
        store.set_node_property(t, id, "title", PropertyValue::String(format!("document-{i}")))?;
        store.set_node_property(t, id, "year", PropertyValue::Integer(1990 + rng.below(35) as i64))?;
        // The first topic is i % topics, so every topic has documents.
        let first = i % shape.topics;
        let emb: Vec<f32> = centroids[first].iter().map(|c| c + 0.15 * rng.unit()).collect();
        store.set_node_property(t, id, "embedding", PropertyValue::Vector(emb))?;
        store.create_edge(id, topic[first], "ABOUT")?;
        for _ in 1..shape.about_per_doc {
            store.create_edge(id, topic[rng.below(shape.topics)], "ABOUT")?;
        }
        doc.push(id);
    }
    // Every document has at least one author.
    for (i, &d) in doc.iter().enumerate() {
        store.create_edge(author[i % shape.authors], d, "WROTE")?;
    }
    for _ in shape.documents..shape.wrote {
        store.create_edge(author[rng.below(shape.authors)], doc[rng.below(shape.documents)], "WROTE")?;
    }
    // Citations point backwards in id, as papers cite older ones; document 0
    // is cited, never citing.
    for _ in 0..shape.cites {
        let a = 1 + rng.below(shape.documents - 1);
        store.create_edge(doc[a], doc[rng.below(a)], "CITES")?;
    }

    for label in ["Document", "Author", "Topic"] {
        store.create_property_index(&label.into(), "id");
    }
    Ok(store)
}

/// One query of the set: `params` may hold `{"topic_centroid": t}`, which
/// [`query_set`] has already expanded into topic `t`'s 64 floats.
pub struct Query {
    pub id: String,
    pub kind: &'static str,
    pub cypher: String,
    pub params: serde_json::Value,
}

fn centroid_json(t: usize) -> serde_json::Value {
    // Rounded to 6 places: a JSON file a reader can diff; the search is
    // approximate anyway.
    serde_json::Value::Array(
        topic_centroid(t)
            .iter()
            .map(|x| serde_json::json!(((*x as f64) * 1e6).round() / 1e6))
            .collect(),
    )
}

/// The 50-query set HW-03 asks for: Cypher and vector search over the graph
/// [`build`] makes, each kind weighted as an edge gateway's mix would be.
///
/// | kind | queries |
/// |---|---:|
/// | `lookup` (indexed point read) | 10 |
/// | `one_hop` | 10 |
/// | `two_hop` | 8 |
/// | `aggregate` | 8 |
/// | `vector` (top-k by cosine) | 10 |
/// | `vector_expand` (top-k, then a hop) | 4 |
pub fn query_set() -> Vec<Query> {
    use serde_json::json;
    let mut q = Vec::new();
    let mut add = |kind: &'static str, cypher: &str, params: serde_json::Value| {
        let n = q.iter().filter(|x: &&Query| x.kind == kind).count() + 1;
        q.push(Query { id: format!("{kind}-{n:02}"), kind, cypher: cypher.to_string(), params });
    };

    for d in [0, 7, 42, 99, 123, 256, 400, 512, 777, 999] {
        add("lookup", "MATCH (d:Document {id: $id}) RETURN d.id AS id, d.title AS title, d.year AS year", json!({"id": d}));
    }
    for (i, x) in [3, 17, 58, 101, 250, 333, 444, 610, 808, 990].into_iter().enumerate() {
        let cypher = match i % 5 {
            0 => "MATCH (d:Document {id: $id})-[:CITES]->(c:Document) RETURN c.id AS cited ORDER BY cited LIMIT 20",
            1 => "MATCH (d:Document {id: $id})<-[:CITES]-(c:Document) RETURN c.id AS citing ORDER BY citing LIMIT 20",
            2 => "MATCH (a:Author)-[:WROTE]->(d:Document {id: $id}) RETURN a.name AS author ORDER BY author",
            3 => "MATCH (d:Document {id: $id})-[:ABOUT]->(t:Topic) RETURN t.name AS topic ORDER BY topic",
            _ => "MATCH (a:Author {id: $id})-[:WROTE]->(d:Document) RETURN d.id AS doc ORDER BY doc LIMIT 20",
        };
        let id = if i % 5 == 4 { x % 500 } else { x };
        add("one_hop", cypher, json!({"id": id}));
    }
    for (i, x) in [5, 64, 128, 300, 450, 700, 850, 975].into_iter().enumerate() {
        let (cypher, id) = match i % 4 {
            0 => ("MATCH (d:Document {id: $id})-[:CITES]->(:Document)-[:CITES]->(c:Document) RETURN count(DISTINCT c) AS reach", x),
            1 => ("MATCH (a:Author {id: $id})-[:WROTE]->(:Document)<-[:WROTE]-(co:Author) WHERE co <> a RETURN DISTINCT co.id AS coauthor ORDER BY coauthor LIMIT 20", x % 500),
            2 => ("MATCH (t:Topic {id: $id})<-[:SUBTOPIC_OF]-(s:Topic)<-[:ABOUT]-(d:Document) RETURN count(DISTINCT d) AS docs", x % 5),
            _ => ("MATCH (d:Document {id: $id})-[:ABOUT]->(t:Topic)<-[:ABOUT]-(o:Document) WHERE o <> d RETURN o.id AS related ORDER BY related LIMIT 20", x),
        };
        add("two_hop", cypher, json!({"id": id}));
    }
    for (i, x) in [1, 2, 3, 4, 10, 20, 30, 40].into_iter().enumerate() {
        let cypher = match i % 4 {
            0 => "MATCH (t:Topic {id: $id})<-[:ABOUT]-(d:Document) RETURN d.year AS year, count(*) AS n ORDER BY year",
            1 => "MATCH (t:Topic {id: $id})<-[:ABOUT]-(d:Document)<-[:CITES]-(c:Document) RETURN d.id AS doc, count(c) AS citations ORDER BY citations DESC, doc LIMIT 10",
            2 => "MATCH (t:Topic {id: $id})<-[:ABOUT]-(d:Document)<-[:WROTE]-(a:Author) RETURN a.id AS author, count(d) AS docs ORDER BY docs DESC, author LIMIT 10",
            _ => "MATCH (t:Topic {id: $id})<-[:ABOUT]-(d:Document) RETURN min(d.year) AS first, max(d.year) AS last, count(d) AS docs",
        };
        add("aggregate", cypher, json!({"id": x}));
    }
    for t in [0, 3, 8, 13, 21, 27, 31, 38, 44, 49] {
        let cypher = if t % 2 == 0 {
            "CALL db.index.vector.queryNodes('Document', 'embedding', $v, 10) YIELD node, score RETURN node.id AS id, score"
        } else {
            "CALL db.index.vector.queryNodes('Document', 'embedding', $v, 25) YIELD node, score WHERE node.year >= 2005 RETURN node.id AS id, score LIMIT 10"
        };
        add("vector", cypher, json!({"v": centroid_json(t)}));
    }
    for t in [2, 11, 25, 47] {
        add(
            "vector_expand",
            "CALL db.index.vector.queryNodes('Document', 'embedding', $v, 10) YIELD node, score \
             MATCH (a:Author)-[:WROTE]->(node) RETURN a.name AS author, count(node) AS hits ORDER BY hits DESC, author LIMIT 10",
            json!({"v": centroid_json(t)}),
        );
    }
    q
}

/// The set as the JSON the harness reads.
pub fn query_set_json() -> String {
    let set: Vec<serde_json::Value> = query_set()
        .into_iter()
        .map(|q| serde_json::json!({"id": q.id, "kind": q.kind, "cypher": q.cypher, "params": q.params}))
        .collect();
    let mut s = serde_json::to_string_pretty(&serde_json::json!({
        "requirement": "HW-03 (#1678): Raspberry Pi 5 8 GB, 1M-edge KG, p95 < 100 ms on this set",
        "graph": "examples/edge_tier_kg (scale 1.0, seed 1678)",
        "queries": set,
    }))
    .expect("serialisable");
    s.push('\n');
    s
}

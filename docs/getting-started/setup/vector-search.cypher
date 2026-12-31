// Samyama Graph — Vector Search Getting Started
// Run each statement on its own, in order, on a fresh graph.
// Guide: docs/getting-started/setup/vector-search.md

// Step 2: create a 3-dimensional cosine vector index
CREATE VECTOR INDEX document_idx
FOR (d:Document) ON (d.embedding)
OPTIONS {dimensions: 3, similarity: 'cosine'};

// Step 3: insert three documents with predefined vectors
CREATE
  (:Document {title: 'Graph Database', embedding: [0.9, 0.8, 0.1]}),
  (:Document {title: 'Knowledge Graph', embedding: [0.8, 0.9, 0.1]}),
  (:Document {title: 'Cooking Recipes', embedding: [0.1, 0.2, 0.9]});

// Step 4: the two documents closest to the query vector
// Expected: Graph Database ≈ 1.0, Knowledge Graph ≈ 0.9966
CALL db.index.vector.queryNodes('Document', 'embedding', [0.9, 0.8, 0.1], 2)
YIELD node, score
RETURN node.title AS document, score;

// Optional: shorter scores
CALL db.index.vector.queryNodes('Document', 'embedding', [0.9, 0.8, 0.1], 2)
YIELD node, score
RETURN node.title AS document, round(score, 4) AS score;

// Optional: score and raw distance (distance = 1 - cosine)
CALL db.index.vector.queryNodes('Document', 'embedding', [0.9, 0.8, 0.1], 3)
YIELD node, score, distance
RETURN node.title AS document, score, distance;

// Optional: Neo4j form (index name, k, vector)
CALL db.index.vector.queryNodes('document_idx', 2, [0.9, 0.8, 0.1])
YIELD node, score
RETURN node.title AS document, score;

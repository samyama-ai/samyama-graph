# Getting started: AI / agent developer

For an **AI or agent developer** building retrieval (RAG), GraphRAG or an
agent that queries a graph. In about ten minutes you will store documents with
embeddings, search them by meaning and by keyword, widen the hits through the
graph, and give a model the schema it needs to write its own queries. Then you
will connect an agent over MCP.

Every Cypher block on this page runs in CI, top to bottom, against a fresh
server ([how](README.md#how-these-pages-are-tested)). If a step stops working,
the build fails before you notice.

## Before you start

Start a server with Docker or from source, as in the
[README quickstart](../../README.md#getting-started), and start on an empty graph:
the steps build on each other.

## 1. Store documents and how they connect

A small help-centre: three articles, each with an **embedding** (a list of
numbers that stands for its meaning), and the topics they are about. Real
embeddings are wider (a typical sentence model gives 384 numbers); three keep
the example readable. Your model computes them; Samyama stores and searches
them.

```cypher
CREATE (d1:Doc {title: 'Refund policy', body: 'Refunds are paid within 14 days of a return', embedding: [0.9, 0.1, 0.0]}),
       (d2:Doc {title: 'Shipping times', body: 'Orders ship within 2 days', embedding: [0.1, 0.9, 0.0]}),
       (d3:Doc {title: 'Returns', body: 'Items can be returned within 30 days', embedding: [0.8, 0.2, 0.1]}),
       (t1:Topic {name: 'Payments'}),
       (t2:Topic {name: 'Logistics'}),
       (d1)-[:ABOUT]->(t1),
       (d2)-[:ABOUT]->(t2),
       (d3)-[:ABOUT]->(t2),
       (d3)-[:SEE_ALSO]->(d1)
RETURN count(*) AS created;
```

## 2. Search by meaning

A **vector index** finds the nearest embeddings fast (HNSW). Its `dimensions`
must match your embeddings' width.

```cypher
CREATE VECTOR INDEX doc_embedding FOR (d:Doc) ON (d.embedding)
  OPTIONS {dimensions: 3, similarity: 'cosine'};

CALL db.index.vector.queryNodes('Doc', 'embedding', [0.85, 0.15, 0.05], 2)
YIELD node, score
RETURN node.title AS title, score
ORDER BY score DESC;
```

The query vector stands for a question like "how do I get my money back?".

## 3. Widen the hits through the graph

This is what a graph adds to vector search: the same query can follow
relationships from each hit, so the model also gets what the hit is connected
to.

```cypher
CALL db.index.vector.queryNodes('Doc', 'embedding', [0.85, 0.15, 0.05], 2)
YIELD node, score
MATCH (node)-[:ABOUT]->(t:Topic)
RETURN node.title AS title, t.name AS topic, score
ORDER BY score DESC;
```

## 4. Search by keyword, then both at once

Embeddings miss exact words a model never saw: an order number, a product
code. A **full-text index** (BM25) finds them. **Hybrid search** runs both and
fuses the two rankings, and `hops` adds the neighbours of the best hits.
`foundBy` says which search found each row.

```cypher
CREATE FULLTEXT INDEX doc_text FOR (d:Doc) ON (d.body);

CALL db.index.fulltext.queryNodes('doc_text', 'refund')
YIELD node, score
RETURN node.title AS title, score;

CALL db.hybrid.search('doc_text', 'refund', 'doc_embedding', [0.85, 0.15, 0.05], {k: 3, hops: 1})
YIELD node, score, foundBy, hops
RETURN coalesce(node.title, node.name) AS hit, score, foundBy, hops
ORDER BY score DESC;
```

## 5. GraphRAG in one call

`algo.graphRag` does steps 2 and 3 together: vector seeds, then a bounded walk,
each result scored by similarity and distance from its seed.

```cypher
CALL algo.graphRag({query: [0.85, 0.15, 0.05], label: 'Doc', property: 'embedding', strategy: 'local', k: 2, hops: 1})
YIELD node, score, hops
RETURN coalesce(node.title, node.name) AS context, score, hops
ORDER BY score DESC;
```

The rows are the context you hand to the language model.

## 6. Give the model the schema

A model writes correct Cypher only if it knows the labels, properties and
relationships. `db.schema.forLLM` describes them in compact text, with types
and sample values, sized for a prompt:

```cypher
CALL db.schema.forLLM()
YIELD schema
RETURN schema;
```

## 7. Connect an agent over MCP

MCP (Model Context Protocol) lets an agent such as Claude call tools. The
Python package generates an MCP server from your graph's schema:

```bash
pip install samyama[mcp]
samyama-mcp-serve --demo cricket
```

`NLQ "<question>"` turns English into Cypher through a model you configure;
see [CONSTRAINED-CLIENTS.md](../CONSTRAINED-CLIENTS.md) for keeping its output
safe.

## Where to go next

- [AGENT-CONTRACT.md](../AGENT-CONTRACT.md): what an agent may rely on.
- [HYBRID-RETRIEVAL.md](../HYBRID-RETRIEVAL.md) and
  [FULL-TEXT-SEARCH.md](../FULL-TEXT-SEARCH.md): every option of steps 2 to 4.
- [ALGORITHM-CONVENTIONS.md](../ALGORITHM-CONVENTIONS.md): how `algo.graphRag`
  scores and breaks ties.
- The other getting-started paths: [application developer](application-developer.md),
  [data scientist](data-scientist.md), [DBA](dba.md).

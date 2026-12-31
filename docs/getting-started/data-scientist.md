# Getting started: data scientist

For a **data scientist** who wants graph features for analysis or a model. In
about ten minutes you will load a small co-authorship network from rows,
describe it, run centrality and community detection, write the results back,
and pull them out as one table ready for pandas or a notebook.

Every Cypher block on this page runs in CI, top to bottom, against a fresh
server ([how](README.md#how-these-pages-are-tested)). If a step stops working,
the build fails before you notice.

## Before you start

Start a server with Docker or from source, as in the
[README quickstart](../../README.md#getting-started), and start on an empty graph:
the steps build on each other.

## 1. Load rows

`UNWIND` turns a list into rows, the way you would iterate over a DataFrame.
One statement loads the researchers, a second loads who wrote with whom:

```cypher
UNWIND [['Asha', 'ML', 41], ['Ravi', 'ML', 12], ['Meera', 'ML', 30],
        ['Kiran', 'Systems', 8], ['Divya', 'Systems', 25], ['Arjun', 'Systems', 5],
        ['Neha', 'Bio', 19], ['Vikram', 'Bio', 3]] AS row
CREATE (:Researcher {name: row[0], field: row[1], citations: row[2]})
RETURN count(*) AS researchers;

UNWIND [['Asha', 'Ravi'], ['Asha', 'Meera'], ['Ravi', 'Meera'], ['Meera', 'Divya'],
        ['Kiran', 'Divya'], ['Divya', 'Arjun'], ['Kiran', 'Arjun'], ['Neha', 'Vikram']] AS pair
MATCH (a:Researcher {name: pair[0]}), (b:Researcher {name: pair[1]})
CREATE (a)-[:COAUTHORED]->(b)
RETURN count(*) AS collaborations;
```

For data that does not fit in a query, `samyama-cli convert` reads CSV,
GraphML and other formats ([MOVING-DATA.md](../MOVING-DATA.md)).

## 2. Describe it

Aggregations work as in SQL, grouped by whatever you return beside them:

```cypher
MATCH (r:Researcher)
RETURN r.field AS field, count(*) AS researchers, avg(r.citations) AS mean_citations
ORDER BY field;

MATCH (r:Researcher)
RETURN min(r.citations) AS low, percentileCont(r.citations, 0.5) AS median,
       max(r.citations) AS high, stDev(r.citations) AS spread;
```

## 3. Centrality

Who is central depends on the question. **Degree** counts connections,
**PageRank** rewards being connected to well-connected people, and
**betweenness** finds the bridges between groups.

```cypher
CALL algo.degree('Researcher', 'COAUTHORED') YIELD node, score
RETURN node.name AS researcher, score
ORDER BY score DESC, researcher LIMIT 3;

CALL algo.pageRank('Researcher', 'COAUTHORED') YIELD node, score
RETURN node.name AS researcher, score
ORDER BY score DESC, researcher LIMIT 3;

CALL algo.betweenness('Researcher', 'COAUTHORED') YIELD node, score
RETURN node.name AS researcher, score
ORDER BY score DESC, researcher LIMIT 3;
```

Meera and Divya link the ML group to the Systems group, so they lead on
betweenness.

## 4. Communities

**Weakly connected components** finds the islands; **Louvain** finds tighter
groups inside them.

```cypher
CALL algo.wcc('Researcher', 'COAUTHORED') YIELD node, componentId
RETURN componentId, collect(node.name) AS members
ORDER BY size(members) DESC;

CALL algo.louvain('Researcher', 'COAUTHORED') YIELD node, communityId
RETURN communityId, collect(node.name) AS members
ORDER BY size(members) DESC;
```

## 5. Write the results back

An algorithm's output can be stored on the nodes with `SET`, so later queries
and other people can use it without re-running it:

```cypher
CALL algo.pageRank('Researcher', 'COAUTHORED') YIELD node, score
SET node.pagerank = score
RETURN count(node) AS scored;

CALL algo.louvain('Researcher', 'COAUTHORED') YIELD node, communityId
SET node.community = communityId
RETURN count(node) AS grouped;
```

## 6. One table for pandas

Return one row per researcher with every feature as a column. This is the
DataFrame you would train on or plot:

```cypher
MATCH (r:Researcher)
OPTIONAL MATCH (r)-[:COAUTHORED]-(peer:Researcher)
RETURN r.name AS researcher, r.field AS field, r.citations AS citations,
       count(peer) AS coauthors, r.pagerank AS pagerank, r.community AS community
ORDER BY researcher;
```

And a path, for the "how are these two connected?" question:

```cypher
MATCH p = shortestPath((a:Researcher {name: 'Asha'})-[:COAUTHORED*..6]-(b:Researcher {name: 'Arjun'}))
RETURN [n IN nodes(p) | n.name] AS route, length(p) AS hops;
```

## 7. Into a notebook

- `pip install samyama` gives the Python client. `SamyamaClient.embedded()`
  runs the engine inside your notebook with no server; see the
  [Python SDK README](../../sdk/python/README.md).
- `POST /api/query/export` returns any read query as Arrow or Parquet, which
  pandas reads directly ([BI-CONNECTIVITY.md](../BI-CONNECTIVITY.md)).

## Where to go next

- [ALGORITHM-CONVENTIONS.md](../ALGORITHM-CONVENTIONS.md): what each algorithm
  assumes about direction, weights and ties, and the full list.
- [GDS-COMPATIBILITY.md](../GDS-COMPATIBILITY.md): if you know Neo4j GDS.
- [NAMED-SUBGRAPHS.md](../NAMED-SUBGRAPHS.md): running an algorithm on part of
  a graph.
- The other getting-started paths: [application developer](application-developer.md),
  [AI / agent developer](ai-agent-developer.md), [DBA](dba.md).

# Getting started: DBA

For a **DBA** (database administrator) or operator who runs Samyama for other
people. In about ten minutes you will load data, inspect what is in the
database, read a query plan, make a slow lookup fast with a constraint, and
check the store's integrity. It ends with where to find backups, metrics and
security settings.

Every Cypher block on this page runs in CI, top to bottom, against a fresh
server ([how](README.md#how-these-pages-are-tested)). If a step stops working,
the build fails before you notice.

## Before you start

Start a server with Docker or from source, as in the
[README quickstart](../../README.md#getting-started), and start on an empty graph:
the steps build on each other.

## 1. Load some data

Two hundred customers, one in ten on the gold tier, and an order for each of
the first fifty:

```cypher
UNWIND range(1, 200) AS i
CREATE (:Customer {id: i, email: 'user' + toString(i) + '@example.com', tier: CASE WHEN i % 10 = 0 THEN 'gold' ELSE 'standard' END})
RETURN count(*) AS customers;

UNWIND range(1, 50) AS i
MATCH (c:Customer {id: i})
CREATE (c)-[:PLACED]->(:Order {number: 1000 + i, total: i * 10})
RETURN count(*) AS orders;
```

## 2. See what is in the database

```cypher
CALL db.labels()
YIELD label
RETURN label
ORDER BY label;

CALL db.relationshipTypes()
YIELD relationshipType
RETURN relationshipType;

CALL db.propertyKeys()
YIELD propertyKey
RETURN propertyKey
ORDER BY propertyKey;

MATCH (c:Customer)
RETURN c.tier AS tier, count(*) AS customers
ORDER BY tier;
```

## 3. Read a query plan

`EXPLAIN` shows how a query will run without running it. Looking a customer up
by email has no index yet, so the plan scans every `Customer`
(`FilteredNodeScan`):

```cypher
EXPLAIN MATCH (c:Customer)
WHERE c.email = 'user42@example.com'
RETURN c.id;
```

## 4. Make it fast, and keep it correct

A **unique constraint** does two jobs: it refuses a second customer with the
same email, and it builds the index the lookup needs. After it, the same
`EXPLAIN` shows an `IndexScan` that reads one row. A plain index serves a
property that is not unique.

```cypher
CREATE CONSTRAINT customer_email IF NOT EXISTS FOR (c:Customer) REQUIRE c.email IS UNIQUE;

CREATE INDEX FOR (o:Order) ON (o.number);

SHOW CONSTRAINTS;

SHOW INDEXES;

EXPLAIN MATCH (c:Customer)
WHERE c.email = 'user42@example.com'
RETURN c.id;
```

The constraint now refuses a duplicate. This block is not run, because it
fails on purpose:

```cypher,ignore
CREATE (:Customer {id: 999, email: 'user42@example.com'});
```

```text
Graph error: Constraint violation: :Customer(email) already has value String("user42@example.com") on node NodeId(42)
```

## 5. Measure a query

`PROFILE` runs the query and reports rows and time per operator:

```cypher
PROFILE MATCH (c:Customer)-[:PLACED]->(o:Order)
WHERE c.tier = 'gold'
RETURN c.email, o.total;
```

## 6. Check the store's integrity

`db.checkIntegrity` returns one row per problem it finds, such as a
relationship whose end node is missing. Counting them gives one number to
alert on; it should be 0.

```cypher
CALL db.checkIntegrity()
YIELD kind, detail
RETURN count(kind) AS problems;
```

## Running it for real

This is the operator guide's map. Each page says what is promised and how it
is measured:

- **Kubernetes:** a Helm chart, one replica on a persistent volume with
  optional bearer-token auth; [`ops/helm/samyama/`](../../ops/helm/samyama/README.md).
- **Backups and moving data:** snapshots (`.sgsnap`) export and import a whole
  graph; [MOVING-DATA.md](../MOVING-DATA.md).
- **Transactions and durability:** [ACID-GUARANTEES.md](../ACID-GUARANTEES.md).
- **Monitoring:** Prometheus metrics at `/metrics`, with a Grafana dashboard in
  [`ops/grafana/`](../../ops/grafana/).
- **Security:** bearer tokens, TLS and what is stored where;
  [DATA-HANDLING.md](../DATA-HANDLING.md).
- **Upgrades:** [VERSIONING.md](../VERSIONING.md) and the
  [release notes](../release-notes/).
- **When something is wrong:** [TROUBLESHOOTING.md](../TROUBLESHOOTING.md) and
  [FAILURE-MODES.md](../FAILURE-MODES.md).
- **Indexes in depth:** [INDEX-CONTRACT.md](../INDEX-CONTRACT.md).

## Where to go next

The other getting-started paths: [application developer](application-developer.md),
[data scientist](data-scientist.md), [AI / agent developer](ai-agent-developer.md).

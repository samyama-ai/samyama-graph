# Getting started: application developer

For an **application developer** building an app or a backend service on
Samyama. In about ten minutes you will model a small bookstore, read and
update it, recommend a book, and add the index and constraint a real app
needs. Then you will see how the same queries are sent from your code.

Every Cypher block on this page runs in CI, top to bottom, against a fresh
server ([how](README.md#how-these-pages-are-tested)). If a step stops working,
the build fails before you notice.

## Before you start

Start a server with Docker or from source, as in the
[README quickstart](../../README.md#quickstart). Run each block below in the
query console at <https://graph.samyama.cloud/> (connected to
`http://localhost:8080`), or send it to `POST /api/query` as shown at the end.
Start on an empty graph: the steps build on each other.

## 1. Create some data

A graph stores **nodes** (things) and **relationships** (how they connect).
Both can carry properties. Here, customers buy books:

```cypher
CREATE (asha:Customer {id: 'c1', name: 'Asha', city: 'Pune'}),
       (ravi:Customer {id: 'c2', name: 'Ravi', city: 'Delhi'}),
       (b1:Book {isbn: '978-1', title: 'Graph Basics', price: 450}),
       (b2:Book {isbn: '978-2', title: 'Cypher in Practice', price: 600}),
       (b3:Book {isbn: '978-3', title: 'Vectors for Search', price: 550}),
       (asha)-[:BOUGHT {on: '2026-11-02'}]->(b1),
       (asha)-[:BOUGHT {on: '2026-11-20'}]->(b2),
       (ravi)-[:BOUGHT {on: '2026-11-21'}]->(b2)
RETURN count(*) AS created;
```

## 2. Read it back

`MATCH` describes a shape to find; `RETURN` says what to send back.

```cypher
MATCH (c:Customer)-[:BOUGHT]->(b:Book)
RETURN c.name AS customer, b.title AS book
ORDER BY customer, book;

MATCH (b:Book)
WHERE b.price < 500
RETURN b.title AS title, b.price AS price;
```

## 3. Change it

`SET` updates a property. `MERGE` creates something only if it is not there
yet, so a retried request does not create a duplicate. The second `MERGE` below
finds the customer the first one created, and the count stays at one.

```cypher
MATCH (b:Book {isbn: '978-3'})
SET b.price = 499
RETURN b.title AS title, b.price AS price;

MERGE (c:Customer {id: 'c3'})
ON CREATE SET c.name = 'Meera', c.city = 'Chennai'
RETURN c.name AS name;

MERGE (c:Customer {id: 'c3'})
ON CREATE SET c.name = 'Meera', c.city = 'Chennai'
RETURN c.name AS name;

MATCH (c:Customer {id: 'c3'})
RETURN count(c) AS customers_with_id_c3;
```

Record a purchase by matching both ends and merging the relationship:

```cypher
MATCH (c:Customer {id: 'c3'}), (b:Book {isbn: '978-3'})
MERGE (c)-[:BOUGHT {on: '2026-12-01'}]->(b)
RETURN c.name AS customer, b.title AS book;
```

## 4. Recommend a book

This is where a graph earns its place. "People who bought what you bought also
bought" is one pattern, not three joins:

```cypher
MATCH (me:Customer {id: 'c2'})-[:BOUGHT]->(:Book)<-[:BOUGHT]-(other:Customer)-[:BOUGHT]->(rec:Book)
WHERE NOT (me)-[:BOUGHT]->(rec)
RETURN rec.title AS recommended, count(DISTINCT other) AS because_of
ORDER BY because_of DESC, recommended;
```

Ravi bought *Cypher in Practice*; so did Asha, who also bought *Graph Basics*.
That is the recommendation.

## 5. Add an index and a constraint

An app looks things up by key. A **unique constraint** stops two customers
sharing an id and gives the lookup an index. A plain **index** speeds up a
property you search by often.

```cypher
CREATE CONSTRAINT customer_id IF NOT EXISTS FOR (c:Customer) REQUIRE c.id IS UNIQUE;

CREATE INDEX FOR (b:Book) ON (b.isbn);

SHOW INDEXES;
```

## 6. Delete

`DETACH DELETE` removes a node and its relationships together:

```cypher
MATCH (c:Customer {id: 'c3'})
DETACH DELETE c;

MATCH (c:Customer)
RETURN count(c) AS customers;
```

## 7. Call it from your app

Over HTTP, every query is a `POST` to `/api/query`. Put runtime values in
`params`, never in the query text: they are bound, so a value typed by a user
is never read as Cypher.

```bash
curl -X POST http://localhost:8080/api/query \
  -H 'content-type: application/json' \
  -d '{"query":"MATCH (c:Customer {id: $id})-[:BOUGHT]->(b:Book) RETURN b.title AS book ORDER BY book","params":{"id":"c1"}}'
```

The clients for Python, TypeScript and Rust wrap the same call; install lines
are in the [README](../../README.md#clients). Any Redis client also works, over
RESP on port 6379.

## Where to go next

- [ACID-GUARANTEES.md](../ACID-GUARANTEES.md): `BEGIN` / `COMMIT` /
  `ROLLBACK` and what each isolation level promises.
- [CYPHER-COMPATIBILITY.md](../CYPHER-COMPATIBILITY.md): which Cypher is
  supported.
- [FAILURE-MODES.md](../FAILURE-MODES.md) and
  [TROUBLESHOOTING.md](../TROUBLESHOOTING.md): what errors mean and what to do.
- The other getting-started paths: [data scientist](data-scientist.md),
  [AI / agent developer](ai-agent-developer.md), [DBA](dba.md).

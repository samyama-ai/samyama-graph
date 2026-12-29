//! A MATCH answers from the graph before the clauses after it ran, whether or
//! not an index lets it probe per row; and an OPTIONAL MATCH after a
//! `LOAD CSV` that is not the first clause keeps the rows it finds nothing for
//! (#2640).
//!
//! Every write case runs on two stores that differ only in the index and must
//! leave the same graph, which is also checked against the counts Cypher gives.

use std::sync::Mutex;

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::csv_source::set_import_root;
use samyama::query::executor::Value;
use samyama::query::QueryEngine;

static IMPORT_ROOT_LOCK: Mutex<()> = Mutex::new(());
const T: &str = "default";

fn run(engine: &QueryEngine, store: &mut GraphStore, q: &str) {
    engine.execute_mut(q, store, T).unwrap_or_else(|e| panic!("`{q}`: {e}"));
}

/// One sorted line per row, so two stores compare as text.
fn rows(engine: &QueryEngine, store: &GraphStore, q: &str, cols: &[&str]) -> Vec<String> {
    let mut out: Vec<String> = engine
        .execute(q, store)
        .unwrap_or_else(|e| panic!("`{q}`: {e}"))
        .records
        .iter()
        .map(|r| {
            let cell = |c: &&str| match r.get(c) {
                None | Some(Value::Null) | Some(Value::Property(PropertyValue::Null)) => "null".into(),
                Some(Value::Property(PropertyValue::Integer(i))) => i.to_string(),
                Some(Value::Property(PropertyValue::String(s))) => s.clone(),
                Some(other) => format!("{other:?}"),
            };
            cols.iter().map(cell).collect::<Vec<String>>().join(",")
        })
        .collect();
    out.sort();
    out
}

fn plan(engine: &QueryEngine, store: &GraphStore, q: &str) -> String {
    match engine.execute(&format!("EXPLAIN {q}"), store).unwrap().records[0].get("plan") {
        Some(Value::Property(PropertyValue::String(s))) => s.clone(),
        other => panic!("{other:?}"),
    }
}

fn with_files<R>(files: &[(&str, &str)], f: impl FnOnce() -> R) -> R {
    let _guard = IMPORT_ROOT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    for (name, body) in files {
        std::fs::write(dir.path().join(name), body).unwrap();
    }
    set_import_root(Some(dir.path())).unwrap();
    f()
}

/// Run `q` on `seed` with and without an index on `:Cat(id)`; the rows of
/// `check` must be `want` both times.
fn same_with_and_without_index(seed: &[&str], q: &str, check: &str, cols: &[&str], want: &[&str]) {
    let engine = QueryEngine::new();
    for indexed in [false, true] {
        let mut store = GraphStore::new();
        for s in seed {
            run(&engine, &mut store, s);
        }
        if indexed {
            run(&engine, &mut store, "CREATE INDEX ON :Cat(id)");
            let p = plan(&engine, &store, q);
            assert!(p.contains("CorrelatedIndexLookup"), "the case must use the index:\n{p}");
        }
        run(&engine, &mut store, q);
        assert_eq!(rows(&engine, &store, check, cols), want, "indexed={indexed}: {q}");
    }
}

const TREE: (&str, &str) = ("tree.csv", "id,parent\n1,0\n2,1\n3,2\n4,0\n");
const EDGES: &str = "MATCH (c)-[:CHILD_OF]->(p) RETURN c.id AS c, p.id AS p";
const LOAD: &str = "LOAD CSV WITH HEADERS FROM 'tree.csv' AS row ";

#[test]
fn a_self_referencing_import_does_not_match_its_own_nodes() {
    let tail = "MATCH (p:Cat {id: toInteger(row.parent)}) \
                CREATE (:Cat {id: toInteger(row.id)})-[:CHILD_OF]->(p)";
    with_files(&[TREE], || {
        for head in [LOAD.to_string(), format!("{LOAD} WITH row ")] {
            let q = format!("{head}{tail}");
            // Only node 0 was there before the statement.
            same_with_and_without_index(&["CREATE (:Cat {id: 0})"], &q, EDGES, &["c", "p"], &["1,0", "4,0"]);
        }
    });
    let q = "UNWIND [{id: 1, parent: 0}, {id: 2, parent: 1}] AS row \
             MATCH (p:Cat {id: row.parent}) CREATE (:Cat {id: row.id})-[:CHILD_OF]->(p)";
    same_with_and_without_index(&["CREATE (:Cat {id: 0})"], q, EDGES, &["c", "p"], &["1,0"]);
}

#[test]
fn a_merge_or_a_set_does_not_feed_the_lookup_before_it() {
    let ids = "MATCH (c:Cat) RETURN c.id AS id";
    with_files(&[TREE, ("move.csv", "old,new\n1,2\n2,3\n3,4\n")], || {
        for head in [LOAD.to_string(), format!("{LOAD} WITH row ")] {
            let q = format!(
                "{head}MATCH (p:Cat {{id: toInteger(row.parent)}}) MERGE (:Cat {{id: toInteger(row.id)}})"
            );
            same_with_and_without_index(&["CREATE (:Cat {id: 0})"], &q, ids, &["id"], &["0", "1", "4"]);
        }
        // Each node moves once; a live read moves node 1 all the way to 4.
        for with in ["", "WITH row "] {
            let q = format!(
                "LOAD CSV WITH HEADERS FROM 'move.csv' AS row {with}\
                 MATCH (c:Cat {{id: toInteger(row.old)}}) SET c.id = toInteger(row.new)"
            );
            same_with_and_without_index(
                &["UNWIND [1, 2, 3] AS i CREATE (:Cat {id: i, was: i})"],
                &q,
                "MATCH (c:Cat) RETURN c.was AS was, c.id AS id",
                &["was", "id"],
                &["1,2", "2,3", "3,4"],
            );
        }
    });
}

#[test]
fn the_clause_pipeline_isolates_reads_the_same_way() {
    with_files(&[TREE], || {
        // Two updating clauses with a WITH between them: the clause pipeline.
        let q = format!(
            "{LOAD}MATCH (p:Cat {{id: toInteger(row.parent)}}) \
             CREATE (c:Cat {{id: toInteger(row.id)}})-[:CHILD_OF]->(p) WITH c SET c.seen = true"
        );
        same_with_and_without_index(&["CREATE (:Cat {id: 0})"], &q, EDGES, &["c", "p"], &["1,0", "4,0"]);
    });
    // The other way round: a MATCH after a write sees all of it, including
    // what later rows wrote.
    let q = "UNWIND [1, 2, 3] AS i CREATE (c:Cat {id: i, next: i + 1}) WITH c \
             MATCH (n:Cat) WHERE n.id = c.next CREATE (c)-[:CHILD_OF]->(n)";
    same_with_and_without_index(&[], q, EDGES, &["c", "p"], &["1,2", "2,3"]);
}

#[test]
fn a_write_the_reads_cannot_see_keeps_streaming() {
    with_files(&[TREE], || {
        let engine = QueryEngine::new();
        let mut store = GraphStore::new();
        run(&engine, &mut store, "CREATE (:Cat {id: 0})");
        run(&engine, &mut store, "CREATE INDEX ON :Cat(id)");
        let m = "MATCH (a:Cat {id: toInteger(row.id)}), (b:Cat {id: toInteger(row.parent)}) ";
        for (write, eager) in [
            ("CREATE (a)-[:CHILD_OF]->(b)", false),
            ("SET a.name = row.name", false),
            ("SET a.parent = row.parent", false),
            ("CREATE (:Dog {id: toInteger(row.id)})-[:LIKES]->(a)", false),
            ("CREATE (:Cat {name: row.id})", false),
            ("MERGE (a)-[:CHILD_OF]->(b)", false),
            ("CREATE (:Cat {id: toInteger(row.id)})", true),
            ("SET a.id = 7", true),
            ("SET a += {id: 7}", true),
            ("REMOVE a.id", true),
        ] {
            let p = plan(&engine, &store, &format!("{LOAD}{m}{write}"));
            assert_eq!(p.contains("Eager"), eager, "{write}:\n{p}");
        }
        let hop = "MATCH (a:Cat {id: toInteger(row.id)})-[:KNOWS]->(b) ";
        let far = "MATCH (a:Cat {id: toInteger(row.id)})-[:KNOWS]->(b {seen: false}) ";
        let walk = "MATCH (a:Cat {id: toInteger(row.id)})-[:KNOWS*1..3]->(b) ";
        for (hop, write, eager) in [
            (hop, "CREATE (a)-[:KNOWS]->(:Dog)", true),
            (hop, "CREATE (a)-[:LIKES]->(:Dog)", false),
            (hop, "SET b.seen = true", false),
            (far, "SET b.seen = true", true),
            (walk, "CREATE (b)-[:KNOWS]->(:Dog)", true),
            (walk, "CREATE (b)-[:LIKES]->(:Dog)", false),
        ] {
            let p = plan(&engine, &store, &format!("{LOAD}{hop}{write}"));
            assert_eq!(p.contains("Eager"), eager, "{write}:\n{p}");
        }
    });
}

#[test]
fn optional_match_after_a_later_load_csv_keeps_unmatched_rows() {
    with_files(&[("a.csv", "k\n1\n2\n"), ("b.csv", "k\n3\n")], || {
        let engine = QueryEngine::new();
        for indexed in [false, true] {
            let mut store = GraphStore::new();
            run(&engine, &mut store, "CREATE (:File {path: 'a.csv'})-[:OWNED_BY]->(:Owner {name: 'x', active: true})");
            run(&engine, &mut store, "CREATE (:File {path: 'b.csv'})-[:OWNED_BY]->(:Owner {name: 'y', active: false})");
            run(&engine, &mut store, "CREATE (:Cat {id: 1})");
            if indexed {
                run(&engine, &mut store, "CREATE INDEX ON :Cat(id)");
            }
            let head = "MATCH (f:File) LOAD CSV WITH HEADERS FROM f.path AS row ";
            for (tail, want) in [
                ("OPTIONAL MATCH (f)-[:OWNED_BY]->(o) WHERE o.active = true RETURN row.k AS k, o.name AS v", ["1,x", "2,x", "3,null"]),
                ("OPTIONAL MATCH (n:Nope) RETURN row.k AS k, n.id AS v", ["1,null", "2,null", "3,null"]),
                ("OPTIONAL MATCH (n:Cat {id: toInteger(row.k)}) RETURN row.k AS k, n.id AS v", ["1,1", "2,null", "3,null"]),
                ("OPTIONAL MATCH (n:Cat) WHERE n.id = toInteger(row.k) AND n.id > 0 RETURN row.k AS k, n.id AS v", ["1,1", "2,null", "3,null"]),
                ("OPTIONAL MATCH (n:Cat) WHERE row.k = '3' RETURN row.k AS k, n.id AS v", ["1,null", "2,null", "3,1"]),
            ] {
                let q = format!("{head}{tail}");
                assert_eq!(rows(&engine, &store, &q, &["k", "v"]), want, "indexed={indexed}: {q}");
            }
        }
    });
}

/// NaN, and a list holding a null, are not equal to themselves in Cypher; the
/// index files each under a key that is.
#[test]
fn a_value_not_equal_to_itself_matches_nothing_through_the_index() {
    let engine = QueryEngine::new();
    for indexed in [false, true] {
        let mut store = GraphStore::new();
        run(&engine, &mut store, "CREATE (:Cat {id: 1}), (:Cat {id: 2}), (:Cat {id: 3}), (:Src {k: 1}), (:Src {k: 2}), (:Src {k: 3})");
        let ids = |s: &GraphStore, l: &str| -> Vec<_> { s.get_nodes_by_label(&l.into()).iter().map(|n| n.id).collect() };
        let values = [
            PropertyValue::Float(f64::NAN),
            PropertyValue::Array(vec![PropertyValue::Integer(1), PropertyValue::Null]),
            PropertyValue::Integer(5),
        ];
        if indexed {
            run(&engine, &mut store, "CREATE INDEX ON :Cat(id)");
        }
        for label in ["Cat", "Src"] {
            let key = if label == "Cat" { "id" } else { "k" };
            for (id, v) in ids(&store, label).into_iter().zip(&values) {
                store.set_node_property(T, id, key, v.clone()).unwrap();
            }
        }
        let q = "MATCH (s:Src) MATCH (c:Cat) WHERE c.id = s.k RETURN c.id AS id";
        assert_eq!(plan(&engine, &store, q).contains("CorrelatedIndexLookup"), indexed);
        assert_eq!(rows(&engine, &store, q, &["id"]), ["5"], "indexed={indexed}");
        let literal = "MATCH (c:Cat) WHERE c.id = [1, null] RETURN c.id AS id";
        assert!(rows(&engine, &store, literal, &["id"]).is_empty(), "indexed={indexed}");
    }
}

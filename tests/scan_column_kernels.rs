//! A scan's filter and an ungrouped aggregate answered from whole columns
//! (HW-12, #1688) give the row path's answer: same rows, same order, same bits,
//! same errors, same work charged.

use samyama::graph::{GraphStore, NodeId, PropertyValue};
use samyama::query::executor::budget::WorkMeter;
use samyama::query::executor::{MutQueryExecutor, QueryExecutor, Value};
use samyama::query::parser::parse_query;

/// Enough that a scan passes the 4,096 rows it tests one at a time first.
const ROWS: i64 = 6_000;

/// Columns of every kind the kernels meet or must refuse, on nodes that share
/// their ids with another label and with deleted nodes.
fn fixture() -> GraphStore {
    let mut s = GraphStore::new();
    for _ in 0..37 {
        s.create_node("Q");
    }
    let mut seed = 0x9E37_79B9u64;
    let mut doomed: Vec<NodeId> = Vec::new();
    for i in 0..ROWS {
        let id = s.create_node(if i % 11 == 3 { "Q" } else { "P" });
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let r = (seed >> 33) as i64;
        let mut set = |key: &str, v: PropertyValue| s.set_node_property("default", id, key, v).unwrap();
        set("i", PropertyValue::Integer(r % 1000 - 500));
        set("f", PropertyValue::Float((r % 100_003) as f64 * 0.1 - 5000.0));
        set("city", PropertyValue::String(["a", "b", "c"][(r % 3) as usize].into()));
        // A third have no value.
        if i % 3 != 0 {
            set("gap", PropertyValue::Integer(r % 10));
        }
        // Special floats, zero of both signs among them.
        set("odd", PropertyValue::Float(match r % 7 {
            0 => f64::NAN,
            1 => f64::INFINITY,
            2 => f64::NEG_INFINITY,
            3 => -0.0,
            4 => 0.0,
            n => n as f64,
        }));
        set("zeros", PropertyValue::Float(if r % 2 == 0 { -0.0 } else { 0.0 }));
        // Past 2^53, where i64 and f64 part ways.
        set("big", PropertyValue::Integer((1 << 53) + r % 5));
        // Integers and floats in one column, so it is not a typed one.
        set("mixed", if i % 2 == 0 { PropertyValue::Integer(r % 50) } else { PropertyValue::Float((r % 50) as f64 + 0.5) });
        // Too few to be stored densely.
        if i % 500 == 7 {
            set("rare", PropertyValue::Integer(i));
        }
        set("at", PropertyValue::DateTime(1_700_000_000_000 + i));
        if i % 97 == 5 {
            doomed.push(id);
        }
    }
    for id in doomed {
        s.delete_node("default", id).unwrap();
    }
    s
}

/// The rows as text or the error, and the work charged.
type Outcome = (Result<Vec<String>, String>, u64);

fn answer(store: &GraphStore, cypher: &str) -> Outcome {
    let query = parse_query(cypher).unwrap_or_else(|e| panic!("{cypher}: {e}"));
    let meter = WorkMeter::new(None);
    let out = QueryExecutor::new(store)
        .with_work_meter(std::sync::Arc::clone(&meter))
        .execute(&query)
        .map(|out| out.records.iter().map(|r| format!("{r:?}")).collect())
        .map_err(|e| e.to_string());
    (out, meter.produced())
}

/// The answers in order, asked on a few threads: there are over a thousand.
fn answers(store: &GraphStore, queries: &[String]) -> Vec<Outcome> {
    std::thread::scope(|scope| {
        let parts: Vec<_> = queries
            .chunks(queries.len().div_ceil(8))
            .map(|part| scope.spawn(move || part.iter().map(|q| answer(store, q)).collect::<Vec<_>>()))
            .collect();
        parts.into_iter().flat_map(|p| p.join().unwrap()).collect()
    })
}

/// Whether PROFILE says a column decided any row.
fn used_columns(store: &GraphStore, cypher: &str) -> bool {
    let query = parse_query(&format!("PROFILE {cypher}")).unwrap();
    let out = QueryExecutor::new(store).execute(&query).unwrap();
    out.records.iter().any(|r| format!("{r:?}").contains("rows_by_column"))
}

fn row_path<T>(f: impl FnOnce() -> T) -> T {
    std::env::set_var("SAMYAMA_COLUMN_KERNELS", "off");
    let out = f();
    std::env::remove_var("SAMYAMA_COLUMN_KERNELS");
    out
}

/// One test, because the switch is an environment variable and the tests of a
/// binary share it.
#[test]
fn columns_and_rows_answer_the_same() {
    let store = fixture();

    let constants = ["-500", "0", "3", "250", "0.0", "-0.0", "3.5", "9007199254740993", "1.0e300", "'a'", "null"];
    let mut predicates: Vec<String> = Vec::new();
    for property in ["i", "f", "gap", "odd", "zeros", "big", "mixed", "rare", "at", "city", "nope"] {
        for op in ["=", "<>", "<", "<=", ">", ">="] {
            for k in constants {
                predicates.push(format!("n.{property} {op} {k}"));
            }
        }
    }
    predicates.extend(
        [
            "250 > n.i",
            "0 <= n.f",
            "n.i > 0 AND n.f < 100.0",
            "n.i > 0 AND n.gap = 3 AND n.f >= -1000",
            "n.i > 0 AND n.city = 'a'",
            "n.city = 'a' AND n.i > 0",
            "n.i > 0 AND n.gap IS NULL",
            "n.i > 0 AND n.mixed < 10",
            "n.i > 0 AND (n.gap = 1 OR n.city = 'b')",
            "n.i > 0 OR n.gap = 1",
            "NOT n.i > 0",
            "n.i > 0 AND NOT n.gap = 1",
            "n.i > 400 AND n.i < -400",
            // Each raises, or would if a false first side hid the second.
            "n.i > 10000 AND 1 / 0 = 1",
            "n.i > 0 AND n.city",
            "n.i > 0 AND n.i / (n.gap - n.gap) = 1",
            "n.i > 0 AND n.city STARTS WITH 'a'",
        ]
        .map(String::from),
    );

    let returns = [
        "id(n), n.i LIMIT 5000",
        "count(*), count(n), count(n.gap), sum(n.i), avg(n.i), min(n.i), max(n.i)",
        "sum(n.f), avg(n.f), min(n.f), max(n.f), sum(n.gap), min(n.gap), avg(n.big), max(n.big)",
        "min(n.odd), max(n.odd), sum(n.odd), min(n.zeros), max(n.zeros), count(n.odd)",
    ];
    let mut queries: Vec<String> = returns.iter().map(|r| format!("MATCH (n:P) RETURN {r}")).collect();
    for p in &predicates {
        // Rows for every predicate, aggregates in turn.
        queries.push(format!("MATCH (n:P) WHERE {p} RETURN id(n)"));
        queries.push(format!("MATCH (n:P) WHERE {p} RETURN {}", returns[1 + queries.len() / 2 % 3]));
    }
    for shape in [
        "MATCH (n) WHERE n.i > 0 RETURN count(*), sum(n.i)",
        "MATCH (n:P) WHERE n.i > 0 RETURN n.i ORDER BY n.i, id(n)",
        "MATCH (n:P) WHERE n.i > 0 RETURN n.i ORDER BY n.i DESC LIMIT 9",
        "MATCH (n:P) WHERE n.i > 499 RETURN id(n) LIMIT 3",
        "MATCH (n:P) WHERE n.i > 100 RETURN id(n) SKIP 1500 LIMIT 7",
        "MATCH (n:P) WHERE n.i > 0 RETURN n.city, count(*) AS c, sum(n.f) ORDER BY c, n.city",
        "MATCH (n:P) WHERE n.i > 0 RETURN count(DISTINCT n.i), sum(n.i)",
        "MATCH (n:P) WHERE n.i > 0 RETURN sum(n.i + 1), count(null)",
        "MATCH (n:P) WHERE n.i > 0 WITH sum(n.i) AS s RETURN s * 2",
        "MATCH (n:P) RETURN count(n.nope), sum(n.city), max(n.at), min(n.mixed)",
    ] {
        queries.push(shape.to_string());
    }

    let fast = answers(&store, &queries);
    let slow = row_path(|| answers(&store, &queries));
    let mut errors = 0;
    for ((q, f), s) in queries.iter().zip(&fast).zip(&slow) {
        assert_eq!(f.0, s.0, "{q}");
        if f.0.is_ok() {
            assert_eq!(f.1, s.1, "work charged for {q}");
        }
        errors += usize::from(f.0.is_err());
    }
    assert!(errors >= 4, "the predicates written to raise did not: {errors}");

    // The comparison above means something only if the columns were read.
    for q in [
        "MATCH (n:P) WHERE n.i > 0 RETURN id(n)",
        "MATCH (n:P) WHERE n.f > 0 RETURN count(*)",
        "MATCH (n:P) WHERE n.gap > 5 AND n.city = 'a' RETURN sum(n.i)",
        "MATCH (n:P) RETURN sum(n.f)",
    ] {
        assert!(used_columns(&store, q), "read no column: {q}");
        assert!(!row_path(|| used_columns(&store, q)), "the switch did not turn it off: {q}");
    }
    // And nothing is read for a scan that stops at once, or that could raise.
    for q in [
        "MATCH (n:P) WHERE n.i > 0 RETURN id(n) LIMIT 3",
        "MATCH (n:P) WHERE n.rare > 0 RETURN count(*)",
        "MATCH (n:P) WHERE n.i > 0 AND n.city STARTS WITH 'a' RETURN count(*)",
    ] {
        assert!(!used_columns(&store, q), "read a column: {q}");
    }
}

/// A write changes the column its own scan is reading. The row path sees each
/// change as it reaches the row; a mask built earlier would not.
#[test]
fn a_write_never_filters_by_an_old_picture() {
    let mut store = GraphStore::new();
    let ids: Vec<NodeId> = (0..ROWS).map(|_| store.create_node("P")).collect();
    for (i, id) in ids.iter().enumerate() {
        store.set_node_property("default", *id, "v", PropertyValue::Integer(i as i64)).unwrap();
    }
    for q in [
        "MATCH (n:P) WHERE n.v >= 100 SET n.v = -1",
        "MATCH (n:P) WHERE n.v < 0 SET n.w = 1",
    ] {
        MutQueryExecutor::new(&mut store, "default".to_string())
            .execute(&parse_query(q).unwrap())
            .unwrap();
    }
    let out = QueryExecutor::new(&store)
        .execute(&parse_query("MATCH (n:P) WHERE n.w = 1 RETURN count(*) AS c, min(n.v) AS v").unwrap())
        .unwrap();
    for (name, want) in [("c", ROWS - 100), ("v", -1)] {
        match out.records[0].get(name) {
            Some(Value::Property(PropertyValue::Integer(got))) => assert_eq!(*got, want, "{name}"),
            other => panic!("{name}: {other:?}"),
        }
    }
}

//! The bi-temporal index stays cached across writes that cannot change it (#2777).
//!
//! It used to be keyed on the store epoch, which every write moves, so a write
//! to any label or type threw away every index and the next `AS OF` rebuilt the
//! whole partition. Now a write drops only the label or type it touches, and
//! only when it can move something in that index. These tests pin both halves:
//! a write elsewhere costs no rebuild, and every write that does matter still
//! changes the answer.

use samyama::graph::GraphStore;
use samyama::query::QueryEngine;

fn write(engine: &QueryEngine, s: &mut GraphStore, q: &str) {
    engine
        .execute_mut(q, s, "default")
        .unwrap_or_else(|e| panic!("{q}: {e}"));
}

/// Every row as text, sorted.
fn rows(engine: &QueryEngine, s: &GraphStore, q: &str) -> Vec<String> {
    let batch = engine.execute(q, s).unwrap_or_else(|e| panic!("{q}: {e}"));
    let mut out: Vec<String> = batch
        .records
        .iter()
        .map(|r| {
            batch
                .columns
                .iter()
                .map(|c| format!("{:?};", r.get(c)))
                .collect()
        })
        .collect();
    out.sort();
    out
}

fn holds(v: &str, at: i64) -> String {
    format!("({v}.valid_from IS NULL OR {v}.valid_from <= {at}) AND ({v}.valid_to IS NULL OR {v}.valid_to > {at})")
}

/// The two shapes the index answers, as `AS OF` and as the written-out predicate.
fn queries(at: i64) -> [(String, String); 2] {
    [
        (
            format!("MATCH (n:E) AS OF VALID {at} RETURN n.id AS id"),
            format!("MATCH (n:E) WHERE {} RETURN n.id AS id", holds("n", at)),
        ),
        (
            format!("MATCH (n:E)-[r:R]->(m:E) AS OF VALID {at} RETURN r.id AS id"),
            format!(
                "MATCH (n:E)-[r:R]->(m:E) WHERE {} AND {} AND {} RETURN r.id AS id",
                holds("n", at),
                holds("r", at),
                holds("m", at)
            ),
        ),
    ]
}

/// `AS OF` answers what the predicate answers, from the cache and from a fresh build.
fn assert_agrees(engine: &QueryEngine, s: &GraphStore, after: &str) {
    for at in [0, 3, 7, 12] {
        for (as_of, written) in queries(at) {
            let cached = rows(engine, s, &as_of);
            assert_eq!(
                cached,
                rows(engine, s, &written),
                "after `{after}`: {as_of}"
            );
            s.bitemporal.invalidate_all();
            assert_eq!(
                cached,
                rows(engine, s, &as_of),
                "after `{after}`, rebuilt: {as_of}"
            );
        }
    }
}

fn graph() -> (GraphStore, QueryEngine) {
    let (mut s, engine) = (GraphStore::new(), QueryEngine::new());
    write(
        &engine,
        &mut s,
        "CREATE (a:E {id: 1, valid_from: 0, valid_to: 10}), (b:E {id: 2, valid_from: 5}), \
                (c:E {id: 3}), \
                (a)-[:R {id: 10, valid_from: 3, valid_to: 8}]->(b), \
                (b)-[:R {id: 11, valid_from: 6}]->(a), (a)-[:R {id: 12}]->(c)",
    );
    (s, engine)
}

#[test]
fn a_write_elsewhere_does_not_rebuild_the_index() {
    let (mut s, engine) = graph();
    let warm = |s: &GraphStore| {
        for at in [0, 3, 7, 12] {
            for (as_of, _) in queries(at) {
                rows(&engine, s, &as_of);
            }
        }
    };
    warm(&s);
    let mut built = s.bitemporal.index_builds();
    warm(&s);
    assert_eq!(
        s.bitemporal.index_builds(),
        built,
        "a second read rebuilt the index"
    );

    for q in [
        "CREATE (:Other {x: 1})",
        "MATCH (o:Other) SET o.x = 2",
        // A temporal key, but on a label no `AS OF` here reads.
        "MATCH (o:Other) SET o.valid_from = 1",
        "MATCH (o:Other) REMOVE o.valid_from",
        "CREATE (:Other)-[:OTHER {valid_from: 1}]->(:Other)",
        "MATCH ()-[o:OTHER]->() SET o.valid_to = 9",
        "MATCH ()-[o:OTHER]->() DELETE o",
        "MATCH (o:Other) DETACH DELETE o",
        // The indexed label and type, but keys the index does not hold.
        "MATCH (n:E) SET n.name = 'e'",
        "MATCH (n:E) REMOVE n.name",
        "MATCH ()-[r:R]->() SET r.note = 'x'",
        "MATCH ()-[r:R]->() REMOVE r.note",
    ] {
        let before: Vec<_> = (0..4)
            .map(|i| rows(&engine, &s, &queries([0, 3, 7, 12][i])[1].0))
            .collect();
        write(&engine, &mut s, q);
        warm(&s);
        assert_eq!(
            s.bitemporal.index_builds(),
            built,
            "`{q}` rebuilt the index"
        );
        let after: Vec<_> = (0..4)
            .map(|i| rows(&engine, &s, &queries([0, 3, 7, 12][i])[1].0))
            .collect();
        assert_eq!(before, after, "`{q}` changed an answer it cannot change");
        assert_agrees(&engine, &s, q);
        // `assert_agrees` dropped the indexes to compare with a fresh build.
        warm(&s);
        built = s.bitemporal.index_builds();
    }
}

#[test]
fn every_write_that_moves_an_interval_changes_the_answer() {
    let (mut s, engine) = graph();
    for (q, changes) in [
        ("MATCH ()-[r:R {id: 10}]->() SET r.valid_to = 6", true),
        ("MATCH ()-[r:R {id: 12}]->() SET r.valid_from = 5", true),
        ("MATCH ()-[r:R {id: 10}]->() REMOVE r.valid_to", true),
        ("MATCH (n:E {id: 2}) SET n.valid_from = 9", true),
        // Widening matters most: a stale index never offers the row at all,
        // while a narrowed one offers a row the live re-check then drops.
        ("MATCH (n:E {id: 2}) SET n.valid_from = 1", true),
        ("MATCH ()-[r:R {id: 12}]->() SET r.valid_from = 0", true),
        ("MATCH (n:E {id: 1}) REMOVE n.valid_to", true),
        ("CREATE (:E {id: 4, valid_from: 1, valid_to: 4})", true),
        (
            "MATCH (a:E {id: 4}), (b:E {id: 3}) CREATE (a)-[:R {id: 13, valid_from: 3}]->(b)",
            true,
        ),
        ("MATCH (n:E {id: 4}) REMOVE n:E", true),
        ("MATCH (n {id: 4}) SET n:E", true),
        ("MATCH ()-[r:R {id: 13}]->() DELETE r", true),
        ("MATCH (n:E {id: 3}) DETACH DELETE n", true),
    ] {
        let read = |s: &GraphStore| -> Vec<Vec<String>> {
            [0, 3, 7, 12]
                .iter()
                .flat_map(|&at| queries(at).map(|(as_of, _)| rows(&engine, s, &as_of)))
                .collect()
        };
        // Read first, so the index is cached when the write lands: an answer
        // that then moves came from an index the write dropped.
        let before = read(&s);
        write(&engine, &mut s, q);
        let after = read(&s);
        assert_eq!(before != after, changes, "`{q}`");
        assert_agrees(&engine, &s, q);
    }
}

/// Random interleaved writes: after each, the cached index, a fresh build and
/// the written-out predicate all answer alike.
#[test]
fn random_writes_never_leave_a_stale_index() {
    let (mut s, engine) = graph();
    let mut seed: u64 = 0x2777;
    let mut next = |n: u64| {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) % n
    };
    let mut ids = 100;
    for _ in 0..120 {
        let (a, b, t) = (next(12) + 1, next(12) + 1, next(14) as i64);
        let key = ["valid_from", "valid_to"][next(2) as usize];
        let q = match next(11) {
            0 => {
                ids += 1;
                format!("CREATE (:E {{id: {ids}, {key}: {t}}})")
            }
            1 => {
                ids += 1;
                format!(
                    "MATCH (a:E), (b:E) WHERE a.id % 12 = {a} AND b.id % 12 = {b} \
                         CREATE (a)-[:R {{id: {ids}, {key}: {t}}}]->(b)"
                )
            }
            2 => format!("MATCH (n:E) WHERE n.id % 12 = {a} SET n.{key} = {t}"),
            3 => format!("MATCH ()-[r:R]->() WHERE r.id % 12 = {a} SET r.{key} = {t}"),
            4 => format!("MATCH (n:E) WHERE n.id % 12 = {a} REMOVE n.{key}"),
            5 => format!("MATCH ()-[r:R]->() WHERE r.id % 12 = {a} REMOVE r.{key}"),
            6 => format!("MATCH ()-[r:R]->() WHERE r.id % 12 = {a} DELETE r"),
            7 => format!("MATCH (n:E) WHERE n.id % 12 = {a} DETACH DELETE n"),
            8 => format!("MATCH (n:E) WHERE n.id % 12 = {a} REMOVE n:E SET n:F"),
            9 => format!("MATCH (n:F) WHERE n.id % 12 = {a} REMOVE n:F SET n:E"),
            _ => {
                format!("CREATE (:Other {{valid_from: {t}}})-[:OTHER {{valid_to: {t}}}]->(:Other)")
            }
        };
        write(&engine, &mut s, &q);
        assert_agrees(&engine, &s, &q);
    }
}

/// Widening an interval on a warm index. A stale index never offers the row,
/// so this is the write a missing invalidation shows up on; a narrowed
/// interval is hidden by the live re-check of every row the index offers.
#[test]
fn a_widened_interval_is_found_from_a_warm_index() {
    for (setup, widen, query, rows_after) in [
        (
            "CREATE (a:E {id: 1, valid_from: 0, valid_to: 10}), (b:E {id: 2, valid_from: 9}), (c:E {id: 3}), \
                    (a)-[:R {id: 10, valid_from: 3, valid_to: 8}]->(b)",
            "MATCH (n:E {id: 2}) SET n.valid_from = 1",
            "MATCH (n:E) AS OF VALID 3 RETURN n.id AS id",
            3,
        ),
        (
            "CREATE (a:E {id: 1, valid_from: 0, valid_to: 10}), (b:E {id: 2, valid_from: 9}), (c:E {id: 3}), \
                    (a)-[:R {id: 10, valid_from: 3, valid_to: 8}]->(b)",
            "MATCH (n:E {id: 2}) REMOVE n.valid_from",
            "MATCH (n:E) AS OF VALID 3 RETURN n.id AS id",
            3,
        ),
        (
            "CREATE (a:E {id: 1})-[:R {id: 10, valid_from: 9}]->(b:E {id: 2})",
            "MATCH ()-[r:R]->() SET r.valid_from = 1",
            "MATCH ()-[r:R]->() AS OF VALID 3 RETURN r.id AS id",
            1,
        ),
        (
            "CREATE (a:E {id: 1})-[:R {id: 10, valid_from: 9}]->(b:E {id: 2})",
            "MATCH ()-[r:R]->() REMOVE r.valid_from",
            "MATCH ()-[r:R]->() AS OF VALID 3 RETURN r.id AS id",
            1,
        ),
    ] {
        let (mut s, engine) = (GraphStore::new(), QueryEngine::new());
        write(&engine, &mut s, setup);
        rows(&engine, &s, query);
        assert!(s.bitemporal.has_cached_index(), "{query} did not use the index");
        write(&engine, &mut s, widen);
        assert_eq!(rows(&engine, &s, query).len(), rows_after, "after `{widen}`: {query}");
    }
}

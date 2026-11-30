//! Property tests over the engine's untrusted-input boundaries (#2206,
//! LANG-03, CH-FUZZ).
//!
//! What every test here asserts is the same: **arbitrary bytes get an answer**
//! -- a value or an error -- and never a panic or an allocation the input did
//! not pay for. The boundaries are the ones a stranger can reach: the Cypher,
//! SPARQL and RDF parsers, RESP framing, `.sgsnap` import (plain and
//! encrypted), WAL replay and the bincode property codec.
//!
//! The per-input properties are in `fuzz/src/checks.rs`, shared with the
//! cargo-fuzz targets, so an input either side finds replays on the other:
//! drop a crashing input into `fuzz/regressions/<target>/` and
//! `cargo test --test fuzz_properties` replays it (see docs/FUZZING.md).
//!
//! # Cost in CI
//!
//! CI runs this in debug. The proptest blocks run 64 cases each by default --
//! `PROPTEST_CASES` raises that, and the nightly lane does -- and the
//! exhaustive sweeps are over a deliberately tiny snapshot and WAL, so the
//! whole binary is a few seconds on top of its link time.
//!
//! # Known failures
//!
//! The `known_*` tests at the bottom are `#[ignore]`d reproductions of defects
//! these properties reach and that are not fixed yet; the sweeps skip exactly
//! those inputs (`checks::known`). `cargo test --test fuzz_properties --
//! --ignored` runs them, and each fails today.

#[path = "../fuzz/src/checks.rs"]
mod checks;

use proptest::prelude::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::panic::{catch_unwind, AssertUnwindSafe};

use samyama::graph::{GraphStore, PropertyMap, PropertyValue};
use samyama::persistence::{Wal, WalEntry};
use samyama::protocol::RespValue;
use samyama::query::QueryEngine;

// ---------------------------------------------------------------------------
// Allocation ceiling
// ---------------------------------------------------------------------------

/// Records the largest single allocation each thread asks for.
///
/// Per thread, not global, so the tests in this binary can run in parallel
/// without seeing each other's allocations; every decoder checked against the
/// ceiling runs on the calling thread. `const`-initialised `Cell<usize>` has no
/// destructor and never allocates, which is what makes it usable from inside an
/// allocator.
struct LargestRequest;

thread_local! {
    static LARGEST: Cell<usize> = const { Cell::new(0) };
}

fn note(size: usize) {
    let _ = LARGEST.try_with(|c| {
        if size > c.get() {
            c.set(size);
        }
    });
}

// SAFETY: every method forwards to `System` with the arguments it was given;
// the only addition is a thread-local store of a `usize`.
unsafe impl GlobalAlloc for LargestRequest {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        System.alloc(layout)
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        System.alloc_zeroed(layout)
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note(new_size);
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static ALLOCATOR: LargestRequest = LargestRequest;

/// No single allocation while decoding a few hundred bytes may exceed this.
///
/// Generous on purpose: a snapshot line may legitimately be up to
/// `MAX_LINE_BYTES` (64 MiB), and a buffer growing towards it doubles once
/// past it. What the ceiling catches is a length field taken on trust -- those
/// ask for gigabytes.
const ALLOCATION_CEILING: usize = 128 * 1024 * 1024;

/// Run `f` and return the largest single allocation it requested.
fn largest_allocation_during(f: impl FnOnce()) -> usize {
    LARGEST.with(|c| c.set(0));
    f();
    LARGEST.with(|c| c.get())
}

/// Run `f`, failing the property if it panicked or allocated past the ceiling.
fn bounded(label: &str, f: impl FnOnce()) -> Result<(), String> {
    let mut largest = 0;
    let outcome = catch_unwind(AssertUnwindSafe(|| largest = largest_allocation_during(f)));
    if outcome.is_err() {
        return Err(format!("{label}: panicked"));
    }
    if largest > ALLOCATION_CEILING {
        return Err(format!("{label}: asked for a {largest}-byte allocation"));
    }
    Ok(())
}

/// Collect sweep failures and report the first few, rather than stopping at
/// the first: one CI run should say how wide a defect is.
fn report(what: &str, failures: Vec<String>) {
    assert!(
        failures.is_empty(),
        "{} {what} failed; the first {}:\n  {}",
        failures.len(),
        failures.len().min(12),
        failures
            .iter()
            .take(12)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n  ")
    );
}

/// `PROPTEST_CASES` when set, else `default`. The nightly lane sets it.
fn config(default: u32) -> ProptestConfig {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default);
    ProptestConfig {
        cases,
        ..ProptestConfig::default()
    }
}

// ---------------------------------------------------------------------------
// Strategies
// ---------------------------------------------------------------------------

/// Cypher fragments, so a generated input gets past the first token often
/// enough to reach the clause builders and the planner. Uniformly random text
/// almost never does.
const CYPHER_TOKENS: &[&str] = &[
    "MATCH",
    "OPTIONAL MATCH",
    "WHERE",
    "RETURN",
    "WITH",
    "UNWIND",
    "AS",
    "ORDER BY",
    "LIMIT",
    "SKIP",
    "CREATE",
    "MERGE",
    "SET",
    "DELETE",
    "DETACH",
    "REMOVE",
    "UNION",
    "ALL",
    "DISTINCT",
    "CALL",
    "YIELD",
    "EXISTS",
    "CASE",
    "WHEN",
    "THEN",
    "ELSE",
    "END",
    "AND",
    "OR",
    "XOR",
    "NOT",
    "IS NULL",
    "IS NOT NULL",
    "IN",
    "STARTS WITH",
    "ENDS WITH",
    "CONTAINS",
    "(",
    ")",
    "[",
    "]",
    "{",
    "}",
    "(n)",
    "(m:L)",
    "(n:Person {name: 'a'})",
    "-[r]->",
    "<-[:T]-",
    "-[*0..]-",
    "-[*1..3]->",
    "-->",
    "--",
    ",",
    ".",
    ":",
    "|",
    "=",
    "<>",
    "<",
    "<=",
    ">",
    ">=",
    "+",
    "-",
    "*",
    "/",
    "%",
    "^",
    "=~",
    "n",
    "m",
    "r",
    "x",
    "n.name",
    "n.age",
    "count(*)",
    "count(n)",
    "collect(x)",
    "sum(n.age)",
    "size(x)",
    "range(0, 3)",
    "shortestPath((a)-[*]-(b))",
    "reduce(s = 0, i IN x | s + i)",
    "[i IN x WHERE i > 0 | i]",
    "$p",
    "0",
    "1",
    "-1",
    "1.5",
    "1e308",
    "9223372036854775807",
    "-9223372036854775808",
    "null",
    "true",
    "false",
    "'s'",
    "''",
    "\"\\u0000\"",
    "`a b`",
    "n:L",
];

fn cypher_soup() -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(CYPHER_TOKENS), 0..32).prop_map(|t| t.join(" "))
}

/// A real query with a random stretch replaced by token soup: mostly-valid
/// input, which is where the grammar ends and the AST builder starts trusting.
fn cypher_spliced() -> impl Strategy<Value = String> {
    const SEEDS: &[&str] = &[
        "MATCH (n:Person)-[:KNOWS*1..3]->(m) WHERE n.age > 30 RETURN m.name, count(*) ORDER BY m.name LIMIT 5",
        "UNWIND [1, null, 2.5] AS x WITH x WHERE x IS NOT NULL RETURN CASE WHEN x > 1 THEN 'big' ELSE 'small' END AS s",
        "MATCH (a), (b) WHERE id(a) < id(b) MERGE (a)-[r:T {w: 1}]->(b) ON CREATE SET r.n = 0 RETURN r",
        "MATCH p = shortestPath((a:L {k: 1})-[*..4]-(b:L {k: 2})) RETURN length(p), [x IN nodes(p) | x.k]",
        "MATCH (n) WITH n.k AS k, collect(n) AS ns WHERE size(ns) > 1 RETURN k ORDER BY k DESC SKIP 1",
    ];
    (
        prop::sample::select(SEEDS),
        any::<prop::sample::Index>(),
        0usize..24,
        cypher_soup(),
    )
        .prop_map(|(seed, at, cut, soup)| {
            let start = at.index(seed.len() + 1);
            let start = (0..=start)
                .rev()
                .find(|&i| seed.is_char_boundary(i))
                .unwrap_or(0);
            let end = (start + cut).min(seed.len());
            let end = (end..=seed.len())
                .find(|&i| seed.is_char_boundary(i))
                .unwrap_or(seed.len());
            format!("{}{}{}", &seed[..start], soup, &seed[end..])
        })
}

const SPARQL_TOKENS: &[&str] = &[
    "SELECT",
    "ASK",
    "CONSTRUCT",
    "DESCRIBE",
    "WHERE",
    "{",
    "}",
    "(",
    ")",
    "?s",
    "?p",
    "?o",
    "*",
    ".",
    ";",
    ",",
    "OPTIONAL",
    "UNION",
    "MINUS",
    "FILTER",
    "BIND",
    "AS",
    "VALUES",
    "GRAPH",
    "SERVICE",
    "ORDER BY",
    "GROUP BY",
    "HAVING",
    "LIMIT",
    "OFFSET",
    "DISTINCT",
    "COUNT(?s)",
    "<http://e/x>",
    "ex:a",
    "PREFIX ex: <http://e/>",
    "\"lit\"",
    "\"x\"@en",
    "1",
    "1.5",
    "true",
    "a",
    "!",
    "&&",
    "||",
    "=",
    "!=",
    "<",
    ">",
    "REGEX(?o, \"a\")",
    "BOUND(?o)",
    "^",
    "/",
    "|",
    "+",
];

const RDF_TOKENS: &[&str] = &[
    "@prefix ex: <http://e/> .",
    "@base <http://e/> .",
    "ex:a",
    "ex:b",
    "<http://e/x>",
    "_:b1",
    "[",
    "]",
    "(",
    ")",
    ";",
    ",",
    ".",
    "a",
    "\"s\"",
    "\"s\"@en",
    "\"1\"^^<http://www.w3.org/2001/XMLSchema#integer>",
    "1",
    "1.5",
    "true",
    "\"\"\"long\"\"\"",
    "<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\">",
    "</rdf:RDF>",
    "<rdf:Description rdf:about=\"http://e/a\">",
    "</rdf:Description>",
    "\n",
];

fn soup(tokens: &'static [&'static str]) -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(tokens), 0..32).prop_map(|t| t.join(" "))
}

/// RESP fragments, including the header values that sit on boundaries.
const RESP_CHUNKS: &[&[u8]] = &[
    b"*",
    b"$",
    b":",
    b"+",
    b"-",
    b"_",
    b"\r\n",
    b"\r",
    b"\n",
    b"0",
    b"1",
    b"2",
    b"3",
    b"-1",
    b"-2",
    b"10",
    b"999999",
    b"9223372036854775807",
    b"-9223372036854775808",
    b"18446744073709551615",
    b"OK",
    b"GRAPH.QUERY",
    b"\"",
    b"\\",
    b" ",
    b"\t",
    b"\xc3\xa9",
    b"\xff",
];

fn resp_bytes() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        prop::collection::vec(prop::sample::select(RESP_CHUNKS), 0..24).prop_map(|c| c.concat()),
        prop::collection::vec(any::<u8>(), 0..64),
    ]
}

fn resp_value() -> impl Strategy<Value = RespValue> {
    let leaf = prop_oneof![
        any::<String>().prop_map(RespValue::SimpleString),
        any::<String>().prop_map(RespValue::Error),
        any::<i64>().prop_map(RespValue::Integer),
        prop::option::of(prop::collection::vec(any::<u8>(), 0..32)).prop_map(RespValue::BulkString),
        Just(RespValue::Null),
    ];
    leaf.prop_recursive(3, 24, 6, |inner| {
        prop::collection::vec(inner, 0..6).prop_map(RespValue::Array)
    })
}

/// Overwrite `damage` positions of `bytes` with the given values.
fn damaged(bytes: &[u8], damage: &[(prop::sample::Index, u8)]) -> Vec<u8> {
    let mut out = bytes.to_vec();
    if out.is_empty() {
        return out;
    }
    for (at, value) in damage {
        let i = at.index(out.len());
        out[i] = *value;
    }
    out
}

// ---------------------------------------------------------------------------
// Parsers
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(config(64))]

    #[test]
    fn cypher_parser_and_planner_never_panic_on_token_soup(q in cypher_soup()) {
        checks::cypher(q.as_bytes());
    }

    #[test]
    fn cypher_parser_and_planner_never_panic_on_damaged_queries(q in cypher_spliced()) {
        checks::cypher(q.as_bytes());
    }

    #[test]
    fn cypher_parser_never_panics_on_arbitrary_text(q in any::<String>()) {
        checks::cypher(q.as_bytes());
    }

    #[test]
    fn sparql_parser_and_evaluator_never_panic(q in prop_oneof![soup(SPARQL_TOKENS), any::<String>()]) {
        checks::sparql(q.as_bytes());
    }

    #[test]
    fn rdf_parsers_never_panic(doc in prop_oneof![soup(RDF_TOKENS), any::<String>()]) {
        checks::rdf(doc.as_bytes());
    }
}

// ---------------------------------------------------------------------------
// RESP
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(config(128))]

    #[test]
    fn resp_decoder_never_panics_and_what_it_returns_round_trips(bytes in resp_bytes()) {
        checks::resp(&bytes);
    }

    #[test]
    fn resp_encode_then_decode_is_the_identity(value in resp_value()) {
        checks::resp_round_trip(&value);
    }

    #[test]
    fn resp_values_back_to_back_decode_one_at_a_time(values in prop::collection::vec(resp_value(), 1..5)) {
        // A pipelining client writes several frames in one packet; each
        // decode must take exactly one of them.
        let values: Vec<_> = values.into_iter().filter(checks::resp_representable).collect();
        let mut wire = Vec::new();
        for v in &values {
            v.encode(&mut wire).unwrap();
        }
        let mut buf = bytes::BytesMut::from(&wire[..]);
        for v in &values {
            let got = RespValue::decode(&mut buf).expect("own encoding decodes");
            prop_assert_eq!(got.as_ref(), Some(v));
        }
        prop_assert!(buf.is_empty());
    }
}

// ---------------------------------------------------------------------------
// .sgsnap
// ---------------------------------------------------------------------------

/// A small store with a property of every kind the snapshot codec writes.
fn snapshot_fixture() -> GraphStore {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();
    for q in [
        "CREATE (:P {name: 'a', age: 3, score: 1.5, ok: true, tags: ['x', 'y'], born: date('2020-01-02')})",
        "CREATE (:P {name: 'é', age: -7}), (:Q {xs: [1, 2, 3]})",
        "MATCH (a:P {name: 'a'}), (b:Q) CREATE (a)-[:K {w: 0.25, since: 2019}]->(b)",
        "MATCH (a:P {name: 'a'}), (b:P {name: 'é'}) CREATE (a)-[:K]->(b)",
    ] {
        engine.execute_mut(q, &mut store, "default").unwrap_or_else(|e| panic!("{q}: {e}"));
    }
    store
}

fn plain_snapshot() -> Vec<u8> {
    let mut out = Vec::new();
    samyama::snapshot::export_tenant(&snapshot_fixture(), &mut out).expect("export");
    out
}

fn encrypted_snapshot() -> Vec<u8> {
    let mut out = Vec::new();
    samyama::snapshot::export_tenant_encrypted(
        &snapshot_fixture(),
        &mut out,
        &checks::SNAPSHOT_KEY,
    )
    .expect("encrypted export");
    out
}

/// KNOWN FAILURE (#2206, S2): an encrypted snapshot imports although its frame
/// stream is damaged, provided the damage lies after the end of the gzip
/// stream inside it -- in practice, anywhere in the terminator frame. The
/// importer stops pulling from `DecryptingReader` once `GzDecoder` has read the
/// gzip trailer, so the terminator that `encryption.rs` says "tells a reader the
/// file is whole" is never read, never authenticated, and its absence is never
/// noticed. A snapshot truncated inside its terminator, or with its terminator
/// altered, imports. The data that did import is still covered by AEAD and the
/// gzip CRC, which is why this is a broken guarantee rather than corruption.
///
/// This recognises exactly that case: the import succeeded, and reading the
/// same bytes through the decrypting reader to its end fails. Any other
/// damaged input that imports is still reported.
fn s2_terminator_never_read(damaged: &[u8]) -> bool {
    use std::io::Read;
    let head = &damaged[..damaged.len().min(12)];
    let Ok(mut frames) = samyama::snapshot::encryption::DecryptingReader::new(
        &damaged[head.len()..],
        &checks::SNAPSHOT_KEY,
        head,
    ) else {
        return false;
    };
    frames.read_to_end(&mut Vec::new()).is_err()
}

fn import(bytes: &[u8]) -> Result<u64, String> {
    let mut store = GraphStore::new();
    samyama::snapshot::import_tenant_maybe_encrypted(&mut store, bytes, Some(&checks::SNAPSHOT_KEY))
        .map(|s| s.node_count)
        .map_err(|e| e.to_string())
}

#[test]
fn the_snapshots_under_test_import_whole_before_they_are_damaged() {
    // Without this, every sweep below could pass by damaging something that
    // never imported in the first place.
    assert_eq!(import(&plain_snapshot()), Ok(3));
    assert_eq!(import(&encrypted_snapshot()), Ok(3));
}

#[test]
fn every_truncation_of_a_snapshot_is_refused() {
    let mut failures = Vec::new();
    for (kind, bytes) in [
        ("plain", plain_snapshot()),
        ("encrypted", encrypted_snapshot()),
    ] {
        for cut in 0..bytes.len() {
            let part = &bytes[..cut];
            if checks::known::sgsnap(part).is_some() {
                continue;
            }
            let mut got = None;
            if let Err(e) = bounded(&format!("{kind} cut at {cut}"), || got = Some(import(part))) {
                failures.push(e);
            } else if let Some(Ok(n)) = got {
                if kind == "encrypted" && s2_terminator_never_read(part) {
                    continue;
                }
                failures.push(format!(
                    "{kind} snapshot cut to {cut} of {} bytes imported {n} node(s) without an error",
                    bytes.len()
                ));
            }
        }
    }
    report("truncations", failures);
}

#[test]
fn every_single_bit_flip_in_a_snapshot_is_survived() {
    // Plain: the gzip header has fields no checksum covers (MTIME, OS), so a
    // flip there may import; all that is asserted is an answer. Encrypted:
    // every byte after the magic is authenticated or feeds the nonce, so a
    // flip anywhere must be refused.
    let mut failures = Vec::new();
    for (kind, bytes) in [
        ("plain", plain_snapshot()),
        ("encrypted", encrypted_snapshot()),
    ] {
        for bit in 0..bytes.len() * 8 {
            let mut flipped = bytes.clone();
            flipped[bit / 8] ^= 1 << (bit % 8);
            if checks::known::sgsnap(&flipped).is_some() {
                continue;
            }
            let label = format!("{kind} bit {bit} (byte {})", bit / 8);
            let mut got = None;
            if let Err(e) = bounded(&label, || got = Some(import(&flipped))) {
                failures.push(e);
            } else if kind == "encrypted"
                && matches!(got, Some(Ok(_)))
                && !s2_terminator_never_read(&flipped)
            {
                failures.push(format!("{label}: an altered encrypted snapshot imported"));
            }
        }
    }
    report("bit flips", failures);
}

fn snapshot_body() -> String {
    use std::io::Read;
    let mut body = String::new();
    flate2::read::GzDecoder::new(&plain_snapshot()[..])
        .read_to_string(&mut body)
        .expect("our own snapshot decompresses");
    body
}

const JSON_TOKENS: &[&str] = &[
    "",
    "0",
    "-1",
    "1e400",
    "-0",
    "18446744073709551615",
    "null",
    "true",
    "\"\"",
    "\"n\"",
    "\"e\"",
    "\"i\"",
    "\"h\"",
    "[",
    "]",
    "{",
    "}",
    ",",
    ":",
    "\n",
    "\"t\"",
    "\"id\"",
    "\"src\"",
    "\"tgt\"",
    "\"labels\"",
    "\"props\"",
    "\"type\"",
    "\"version\"",
    "\"format\"",
    "\"$date\"",
    "\"\\u0000\"",
    "[[[[[[[[",
    "{\"a\":{\"a\":",
    "\"\\ud800\"",
];

proptest! {
    #![proptest_config(config(64))]

    #[test]
    fn damaged_snapshot_bytes_are_answered_within_the_ceiling(
        damage in prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 1..8),
        encrypted in any::<bool>(),
    ) {
        let bytes = if encrypted { encrypted_snapshot() } else { plain_snapshot() };
        let bytes = damaged(&bytes, &damage);
        if checks::known::sgsnap(&bytes).is_none() {
            bounded("damaged snapshot", || checks::sgsnap(&bytes)).map_err(TestCaseError::fail)?;
        }
    }

    #[test]
    fn damaged_snapshot_lines_are_answered_within_the_ceiling(
        edits in prop::collection::vec(
            (any::<prop::sample::Index>(), 0usize..16, prop::sample::select(JSON_TOKENS)),
            1..6,
        ),
    ) {
        // Damage *inside* the gzip, where the importer reads it: a flip in the
        // compressed bytes mostly exercises flate2's checks instead.
        let mut body = snapshot_body().into_bytes();
        for (at, cut, token) in edits {
            let start = at.index(body.len() + 1);
            let end = (start + cut).min(body.len());
            body.splice(start..end, token.bytes());
        }
        bounded("damaged body", || checks::sgsnap_body(&body)).map_err(TestCaseError::fail)?;
    }
}

// ---------------------------------------------------------------------------
// WAL replay and the bincode codec
// ---------------------------------------------------------------------------

fn wal_entries() -> Vec<WalEntry> {
    let mut props = PropertyMap::new();
    props.insert("name".into(), PropertyValue::String("a".into()));
    props.insert(
        "xs".into(),
        PropertyValue::Array(vec![PropertyValue::Integer(1), PropertyValue::Null]),
    );
    let props = bincode::serialize(&props).unwrap();
    vec![
        WalEntry::CreateNode {
            tenant: "default".into(),
            node_id: 1,
            labels: vec!["P".into()],
            properties: props.clone(),
        },
        WalEntry::CreateEdge {
            tenant: "default".into(),
            edge_id: 9,
            source: 1,
            target: 1,
            edge_type: "K".into(),
            properties: props.clone(),
        },
        WalEntry::UpdateNodeProperties {
            tenant: "default".into(),
            node_id: 1,
            properties: props,
            version: 3,
        },
    ]
}

/// The bytes of a WAL holding [`wal_entries`], as the engine writes them.
fn wal_file() -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = Wal::new(dir.path()).unwrap();
    for e in wal_entries() {
        wal.append(e).unwrap();
    }
    wal.flush().unwrap();
    drop(wal);
    let files: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .collect();
    assert_eq!(files.len(), 1, "one WAL file expected: {files:?}");
    std::fs::read(&files[0]).unwrap()
}

/// Replay `bytes` as the only WAL file in a fresh directory.
fn replay(dir: &std::path::Path, bytes: &[u8]) -> Result<usize, String> {
    std::fs::write(dir.join("wal-0000000000000000.log"), bytes).unwrap();
    let wal = Wal::new(dir).map_err(|e| e.to_string())?;
    let mut n = 0;
    wal.replay(0, |_| {
        n += 1;
        Ok(())
    })
    .map_err(|e| e.to_string())?;
    Ok(n)
}

#[test]
fn every_truncation_and_bit_flip_of_a_wal_is_survived() {
    let bytes = wal_file();
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        replay(dir.path(), &bytes),
        Ok(3),
        "the undamaged WAL must replay whole"
    );

    let mut failures = Vec::new();
    for cut in 0..bytes.len() {
        let part = &bytes[..cut];
        let mut got = None;
        if let Err(e) = bounded(&format!("WAL cut at {cut}"), || {
            got = Some(replay(dir.path(), part))
        }) {
            failures.push(e);
        } else if let Some(Ok(n)) = got {
            // A torn tail is dropped, not an error (#1311): fewer entries, never more.
            if n >= 3 {
                failures.push(format!("WAL cut at {cut} replayed {n} entries"));
            }
        }
    }
    for bit in 0..bytes.len() * 8 {
        let mut flipped = bytes.clone();
        flipped[bit / 8] ^= 1 << (bit % 8);
        if checks::known::wal(&flipped).is_some() {
            continue;
        }
        if let Err(e) = bounded(&format!("WAL bit {bit}"), || {
            let _ = replay(dir.path(), &flipped);
        }) {
            failures.push(e);
        }
    }
    report("WAL damages", failures);
}

proptest! {
    #![proptest_config(config(128))]

    #[test]
    fn bincode_property_decoding_never_panics(bytes in prop::collection::vec(any::<u8>(), 0..96)) {
        bounded("bincode", || {
            let _ = bincode::deserialize::<PropertyMap>(&bytes);
            let _ = bincode::deserialize::<PropertyValue>(&bytes);
            let _ = bincode::deserialize::<WalEntry>(&bytes);
        })
        .map_err(TestCaseError::fail)?;
    }

    #[test]
    fn damaged_bincode_properties_never_panic(
        damage in prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 1..4),
    ) {
        let entries = wal_entries();
        let valid = bincode::serialize(&entries).unwrap();
        let bytes = damaged(&valid, &damage);
        bounded("damaged bincode", || {
            let _ = bincode::deserialize::<Vec<WalEntry>>(&bytes);
        })
        .map_err(TestCaseError::fail)?;
    }
}

// ---------------------------------------------------------------------------
// Saved inputs
// ---------------------------------------------------------------------------

#[test]
fn every_saved_fuzz_input_replays() {
    // `fuzz/regressions/<target>/<file>`: inputs the fuzzer found, or seeds.
    // A file named `known-*` reproduces a defect in `checks::known`, and must
    // still be recognised as one -- when the defect is fixed, the filter goes
    // and the file is renamed, and this keeps the two in step.
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz/regressions");
    let mut replayed = 0;
    let mut failures = Vec::new();
    for dir in std::fs::read_dir(&root)
        .expect("fuzz/regressions exists")
        .flatten()
    {
        let target = dir.file_name().to_string_lossy().into_owned();
        let check: fn(&[u8]) = match target.as_str() {
            "cypher" => checks::cypher,
            "sparql" => checks::sparql,
            "rdf" => checks::rdf,
            "resp" => checks::resp,
            "sgsnap" => checks::sgsnap,
            "sgsnap_body" => checks::sgsnap_body,
            other => panic!("fuzz/regressions/{other} names no fuzz target"),
        };
        for file in std::fs::read_dir(dir.path()).unwrap().flatten() {
            let name = file.file_name().to_string_lossy().into_owned();
            let bytes = std::fs::read(file.path()).unwrap();
            if name.starts_with("known-") {
                let known = match target.as_str() {
                    "resp" => checks::known::resp(&bytes),
                    "sgsnap" => checks::known::sgsnap(&bytes),
                    _ => None,
                };
                if known.is_none() {
                    failures.push(format!(
                        "{target}/{name} is named known- but no `checks::known` entry matches it"
                    ));
                }
            }
            if let Err(e) = bounded(&format!("{target}/{name}"), || check(&bytes)) {
                failures.push(e);
            }
            replayed += 1;
        }
    }
    assert!(replayed > 0, "no saved inputs under {}", root.display());
    report("saved inputs", failures);
}

// ---------------------------------------------------------------------------
// Known failures: each fails today. See `checks::known` for what each is.
// ---------------------------------------------------------------------------

#[test]
#[ignore = "known failure R1 (#2206): a RESP bulk length below -1 panics the decoder"]
fn known_r1_a_negative_bulk_length_is_an_error() {
    let mut buf = bytes::BytesMut::from(&b"$-2\r\n"[..]);
    let outcome = catch_unwind(AssertUnwindSafe(|| RespValue::decode(&mut buf).map(|_| ())));
    assert!(
        matches!(outcome, Ok(Err(_))),
        "`$-2` must be a protocol error, not a panic"
    );
}

#[test]
#[ignore = "known failure R2 (#2206): a RESP array header preallocates its declared length"]
fn known_r2_an_array_header_does_not_reserve_its_declared_length() {
    let mut buf = bytes::BytesMut::from(&b"*18446744073709551615\r\n"[..]);
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        largest_allocation_during(|| {
            let _ = RespValue::decode(&mut buf);
        })
    }));
    match outcome {
        Ok(largest) => assert!(
            largest <= ALLOCATION_CEILING,
            "reserved {largest} bytes for 23 bytes of input"
        ),
        Err(_) => panic!("a 23-byte array header panicked the decoder (capacity overflow)"),
    }
}

#[test]
#[ignore = "known failure S1 (#2206): an encrypted snapshot frame length is allocated before authentication"]
fn known_s1_an_unauthenticated_frame_length_is_bounded() {
    let mut bytes = encrypted_snapshot();
    // The first frame's length word, at 12 (magic) + 8 (prefix).
    bytes[20..24].copy_from_slice(&u32::MAX.to_le_bytes());
    let largest = largest_allocation_during(|| assert!(import(&bytes).is_err()));
    assert!(
        largest <= ALLOCATION_CEILING,
        "allocated {largest} bytes for an unauthenticated length"
    );
}

#[test]
#[ignore = "known failure S2 (#2206): an encrypted snapshot imports without its terminator being read"]
fn known_s2_an_encrypted_snapshot_without_its_terminator_is_refused() {
    let bytes = encrypted_snapshot();
    // One byte short: the terminator frame is incomplete, every data frame is
    // intact. `export_tenant_encrypted` says such a file does not import.
    assert!(import(&bytes[..bytes.len() - 1]).is_err());
    // The terminator's tag altered: it fails authentication if it is ever read.
    let mut altered = bytes.clone();
    *altered.last_mut().unwrap() ^= 1;
    assert!(import(&altered).is_err());
}

#[test]
#[ignore = "known failure W1 (#2206): a WAL length word is zero-filled before the body is read"]
fn known_w1_a_damaged_wal_length_word_is_bounded() {
    let mut bytes = wal_file();
    // Top bit is the format flag; set the 31 length bits.
    bytes[0..4].copy_from_slice(&(0x8000_0000u32 | 0x7FFF_FFFF).to_le_bytes());
    let dir = tempfile::tempdir().unwrap();
    let largest = largest_allocation_during(|| {
        let _ = replay(dir.path(), &bytes);
    });
    assert!(
        largest <= ALLOCATION_CEILING,
        "replay allocated {largest} bytes for a damaged length word"
    );
}

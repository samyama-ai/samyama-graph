//! The parallel LDBC load path builds the same graph as the serial one (#1662).
//!
//! ADR-036 step 1 moves reading, parsing and id resolution off the writer and
//! keeps the writes serial, in file order, through the same store calls. The
//! claim that follows is identity, not equivalence: the same `NodeId` for the
//! same row, the same `EdgeId` for the same edge, the same properties, the same
//! adjacency order, the same rows skipped. This loads one small LDBC-shaped
//! fixture through both paths and compares all of it.
//!
//! The parallel path is run at several chunk sizes, down to one line per
//! chunk, so the fixture crosses many chunk boundaries -- which is where a
//! reordering or a dropped or doubled line would show.
//!
//! No timing is asserted (CLAUDE.md, "Do not assert wall-clock times").

#[allow(dead_code)]
#[path = "../benches/ldbc_common/mod.rs"]
mod ldbc_common;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use ldbc_common::{load_dataset_with, LoadOptions, LoadPath, LoadResult};
use samyama_sdk::{GraphStore, NodeId};

/// A deterministic pseudo-random sequence, so the fixture is the same on
/// every run without a dependency on `rand`'s algorithm staying put.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

fn write(dir: &Path, rel: &str, header: &str, rows: &[String], crlf: bool) {
    let eol = if crlf { "\r\n" } else { "\n" };
    let mut s = String::new();
    s.push_str(header);
    s.push_str(eol);
    for r in rows {
        s.push_str(r);
        s.push_str(eol);
    }
    let path = dir.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, s).unwrap();
}

/// LDBC ids are large and sparse; offset each entity so a lookup in the wrong
/// map misses instead of silently hitting.
const PLACE: i64 = 1_000;
const ORG: i64 = 2_000;
const TAG: i64 = 3_000;
const TAGCLASS: i64 = 4_000;
const PERSON: i64 = 10_000_000_000;
const FORUM: i64 = 20_000_000_000;
const POST: i64 = 30_000_000_000;
const COMMENT: i64 = 40_000_000_000;

const N_PLACE: i64 = 30;
const N_ORG: i64 = 20;
const N_TAG: i64 = 50;
const N_TAGCLASS: i64 = 10;
const N_PERSON: i64 = 200;
const N_FORUM: i64 = 40;
const N_POST: i64 = 500;
const N_COMMENT: i64 = 1_500;

fn edges(
    rng: &mut Lcg,
    n: usize,
    a: (i64, i64),
    b: (i64, i64),
    extra: Option<(i64, i64)>,
) -> Vec<String> {
    let mut rows: Vec<String> = (0..n)
        .map(|_| {
            let s = a.0 + rng.next(a.1 as u64) as i64;
            let t = b.0 + rng.next(b.1 as u64) as i64;
            match extra {
                Some((lo, span)) => format!("{s}|{t}|{}", lo + rng.next(span as u64) as i64),
                None => format!("{s}|{t}"),
            }
        })
        .collect();
    // An endpoint no node has, a row too short to be an edge, and an id that
    // does not parse: skipped, ignored and skipped, on both paths.
    rows.insert(n / 2, format!("{}|{}", a.0 + 999_999, b.0));
    rows.insert(n / 3, "7".to_string());
    rows.insert(n / 4, format!("x{}|{}", a.0, b.0));
    rows
}

fn fixture(dir: &Path) {
    let mut rng = Lcg(0x1662);
    let r = &mut rng;

    let places: Vec<String> = (0..N_PLACE)
        .map(|i| {
            format!(
                "{}|Place{i}|http://p/{i}|{}",
                PLACE + i,
                ["city", "country", "continent"][i as usize % 3]
            )
        })
        .collect();
    write(
        dir,
        "static/place_0_0.csv",
        "id|name|url|type",
        &places,
        false,
    );
    let orgs: Vec<String> = (0..N_ORG)
        .map(|i| {
            format!(
                "{}|{}|Org{i}|http://o/{i}",
                ORG + i,
                ["company", "university"][i as usize % 2]
            )
        })
        .collect();
    write(
        dir,
        "static/organisation_0_0.csv",
        "id|type|name|url",
        &orgs,
        false,
    );
    let tags: Vec<String> = (0..N_TAG)
        .map(|i| format!("{}|Tag{i}|http://t/{i}", TAG + i))
        .collect();
    write(dir, "static/tag_0_0.csv", "id|name|url", &tags, false);
    let tcs: Vec<String> = (0..N_TAGCLASS)
        .map(|i| format!("{}|Class{i}|http://c/{i}", TAGCLASS + i))
        .collect();
    write(dir, "static/tagclass_0_0.csv", "id|name|url", &tcs, false);

    // CRLF on one file: `BufRead::lines` and `par_lines` must both strip it.
    let persons: Vec<String> = (0..N_PERSON)
        .map(|i| {
            // Every seventh person has no locationIP: an empty field is no property.
            let ip = if i % 7 == 0 {
                String::new()
            } else {
                format!("10.0.{}.{}", i / 256, i % 256)
            };
            format!(
                "{}|First{}|Last{i}|{}|{}|{}|{ip}|Firefox",
                PERSON + i,
                i % 17,
                ["male", "female"][i as usize % 2],
                315_532_800_000 + i * 86_400_000,
                1_262_304_000_000 + i * 1_000,
            )
        })
        .collect();
    write(
        dir,
        "dynamic/person_0_0.csv",
        "id|firstName|lastName|gender|birthday|creationDate|locationIP|browserUsed",
        &persons,
        true,
    );
    let forums: Vec<String> = (0..N_FORUM)
        .map(|i| format!("{}|Wall of {i}|{}", FORUM + i, 1_262_304_000_000 + i))
        .collect();
    write(
        dir,
        "dynamic/forum_0_0.csv",
        "id|title|creationDate",
        &forums,
        false,
    );
    let posts: Vec<String> = (0..N_POST)
        .map(|i| {
            let (img, content) = if i % 5 == 0 {
                (format!("photo{i}.jpg"), String::new())
            } else {
                (String::new(), format!("post body {i}"))
            };
            format!(
                "{}|{img}|{}|1.2.3.4|Chrome|en|{content}|{}",
                POST + i,
                1_300_000_000_000 + i,
                content.len()
            )
        })
        .collect();
    write(
        dir,
        "dynamic/post_0_0.csv",
        "id|imageFile|creationDate|locationIP|browserUsed|language|content|length",
        &posts,
        false,
    );
    let comments: Vec<String> = (0..N_COMMENT)
        .map(|i| {
            format!(
                "{}|{}|5.6.7.8|Safari|comment {i}|{}",
                COMMENT + i,
                1_310_000_000_000 + i,
                9 + i % 10
            )
        })
        .collect();
    write(
        dir,
        "dynamic/comment_0_0.csv",
        "id|creationDate|locationIP|browserUsed|content|length",
        &comments,
        false,
    );

    // Multi-valued person attributes: some persons have several.
    let mut emails = Vec::new();
    let mut langs = Vec::new();
    for i in 0..N_PERSON {
        for k in 0..(i % 3) {
            emails.push(format!("{}|p{i}.{k}@example.org", PERSON + i));
        }
        langs.push(format!(
            "{}|{}",
            PERSON + i,
            ["en", "de", "te"][i as usize % 3]
        ));
        if i % 4 == 0 {
            langs.push(format!("{}|hi", PERSON + i));
        }
    }
    write(
        dir,
        "dynamic/person_email_emailaddress_0_0.csv",
        "Person.id|email",
        &emails,
        false,
    );
    write(
        dir,
        "dynamic/person_speaks_language_0_0.csv",
        "Person.id|language",
        &langs,
        false,
    );

    let date = Some((1_262_304_000_000, 100_000_000));
    let e = |r: &mut Lcg, n, a, b, x| edges(r, n, a, b, x);
    write(
        dir,
        "static/place_isPartOf_place_0_0.csv",
        "Place.id|Place.id",
        &e(r, 25, (PLACE, N_PLACE), (PLACE, N_PLACE), None),
        false,
    );
    write(
        dir,
        "static/organisation_isLocatedIn_place_0_0.csv",
        "Organisation.id|Place.id",
        &e(r, 20, (ORG, N_ORG), (PLACE, N_PLACE), None),
        false,
    );
    write(
        dir,
        "static/tag_hasType_tagclass_0_0.csv",
        "Tag.id|TagClass.id",
        &e(r, 50, (TAG, N_TAG), (TAGCLASS, N_TAGCLASS), None),
        false,
    );
    write(
        dir,
        "static/tagclass_isSubclassOf_tagclass_0_0.csv",
        "TagClass.id|TagClass.id",
        &e(r, 9, (TAGCLASS, N_TAGCLASS), (TAGCLASS, N_TAGCLASS), None),
        false,
    );
    write(
        dir,
        "dynamic/person_isLocatedIn_place_0_0.csv",
        "Person.id|Place.id",
        &e(r, 200, (PERSON, N_PERSON), (PLACE, N_PLACE), None),
        false,
    );
    write(
        dir,
        "dynamic/person_knows_person_0_0.csv",
        "Person.id|Person.id|creationDate",
        &e(r, 800, (PERSON, N_PERSON), (PERSON, N_PERSON), date),
        false,
    );
    write(
        dir,
        "dynamic/person_hasInterest_tag_0_0.csv",
        "Person.id|Tag.id",
        &e(r, 600, (PERSON, N_PERSON), (TAG, N_TAG), None),
        false,
    );
    write(
        dir,
        "dynamic/person_studyAt_organisation_0_0.csv",
        "Person.id|Organisation.id|classYear",
        &e(r, 150, (PERSON, N_PERSON), (ORG, N_ORG), Some((1990, 30))),
        false,
    );
    write(
        dir,
        "dynamic/person_workAt_organisation_0_0.csv",
        "Person.id|Organisation.id|workFrom",
        &e(r, 250, (PERSON, N_PERSON), (ORG, N_ORG), Some((2000, 20))),
        false,
    );
    write(
        dir,
        "dynamic/person_likes_post_0_0.csv",
        "Person.id|Post.id|creationDate",
        &e(r, 1_200, (PERSON, N_PERSON), (POST, N_POST), date),
        false,
    );
    write(
        dir,
        "dynamic/person_likes_comment_0_0.csv",
        "Person.id|Comment.id|creationDate",
        &e(r, 2_000, (PERSON, N_PERSON), (COMMENT, N_COMMENT), date),
        false,
    );
    write(
        dir,
        "dynamic/forum_hasModerator_person_0_0.csv",
        "Forum.id|Person.id",
        &e(r, 40, (FORUM, N_FORUM), (PERSON, N_PERSON), None),
        false,
    );
    write(
        dir,
        "dynamic/forum_hasMember_person_0_0.csv",
        "Forum.id|Person.id|joinDate",
        &e(r, 900, (FORUM, N_FORUM), (PERSON, N_PERSON), date),
        false,
    );
    write(
        dir,
        "dynamic/forum_hasTag_tag_0_0.csv",
        "Forum.id|Tag.id",
        &e(r, 120, (FORUM, N_FORUM), (TAG, N_TAG), None),
        false,
    );
    write(
        dir,
        "dynamic/forum_containerOf_post_0_0.csv",
        "Forum.id|Post.id",
        &e(r, 500, (FORUM, N_FORUM), (POST, N_POST), None),
        false,
    );
    write(
        dir,
        "dynamic/post_hasCreator_person_0_0.csv",
        "Post.id|Person.id",
        &e(r, 500, (POST, N_POST), (PERSON, N_PERSON), None),
        false,
    );
    write(
        dir,
        "dynamic/post_hasTag_tag_0_0.csv",
        "Post.id|Tag.id",
        &e(r, 700, (POST, N_POST), (TAG, N_TAG), None),
        false,
    );
    write(
        dir,
        "dynamic/post_isLocatedIn_place_0_0.csv",
        "Post.id|Place.id",
        &e(r, 500, (POST, N_POST), (PLACE, N_PLACE), None),
        false,
    );
    write(
        dir,
        "dynamic/comment_hasCreator_person_0_0.csv",
        "Comment.id|Person.id",
        &e(r, 1_500, (COMMENT, N_COMMENT), (PERSON, N_PERSON), None),
        false,
    );
    write(
        dir,
        "dynamic/comment_hasTag_tag_0_0.csv",
        "Comment.id|Tag.id",
        &e(r, 2_200, (COMMENT, N_COMMENT), (TAG, N_TAG), None),
        false,
    );
    write(
        dir,
        "dynamic/comment_isLocatedIn_place_0_0.csv",
        "Comment.id|Place.id",
        &e(r, 1_500, (COMMENT, N_COMMENT), (PLACE, N_PLACE), None),
        false,
    );
    // The `.0` suffix datagen writes on some ids, which both paths must strip.
    let mut reply: Vec<String> = e(r, 900, (COMMENT, N_COMMENT), (COMMENT, N_COMMENT), None);
    for (i, row) in reply.iter_mut().enumerate() {
        if i % 3 == 0 && row.contains('|') && !row.starts_with('x') {
            let mut parts: Vec<String> = row.split('|').map(String::from).collect();
            parts[1].push_str(".0");
            *row = parts.join("|");
        }
    }
    write(
        dir,
        "dynamic/comment_replyOf_comment_0_0.csv",
        "Comment.id|Comment.id",
        &reply,
        false,
    );
    write(
        dir,
        "dynamic/comment_replyOf_post_0_0.csv",
        "Comment.id|Post.id",
        &e(r, 600, (COMMENT, N_COMMENT), (POST, N_POST), None),
        false,
    );
}

/// Everything observable about a loaded graph, in a form `assert_eq!` can
/// compare and print.
fn snapshot(g: &GraphStore) -> String {
    let mut nodes: Vec<_> = g.all_nodes();
    nodes.sort_by_key(|n| n.id);
    let mut out = String::new();
    writeln!(out, "nodes={} edges={}", g.node_count(), g.edge_count()).unwrap();
    for n in nodes {
        let mut labels: Vec<String> = n.labels.iter().map(|l| l.as_str().to_string()).collect();
        labels.sort();
        let props: BTreeMap<String, String> = g
            .node_properties_full(n.id)
            .into_iter()
            .map(|(k, v)| (k, format!("{v:?}")))
            .collect();
        writeln!(out, "N {:?} {:?} {:?}", n.id, labels, props).unwrap();
        let id: NodeId = n.id;
        for &(other, e) in g.get_outgoing_neighbor_slice(id) {
            let props: BTreeMap<String, String> = g
                .edge_properties_merged(e)
                .into_iter()
                .map(|(k, v)| (k, format!("{v:?}")))
                .collect();
            writeln!(
                out,
                "  out {:?} -> {:?} {:?} {:?} {:?}",
                e,
                other,
                g.get_edge_type(e).map(|t| t.as_str().to_string()),
                g.get_edge_endpoints(e),
                props
            )
            .unwrap();
        }
        for &(other, e) in g.get_incoming_neighbor_slice(id) {
            writeln!(out, "  in {:?} <- {:?}", e, other).unwrap();
        }
    }
    out
}

fn per_file(r: &LoadResult) -> Vec<(String, usize, usize)> {
    r.files
        .iter()
        .map(|f| (f.file.clone(), f.rows, f.skipped))
        .collect()
}

fn load(dir: &Path, opts: LoadOptions) -> (GraphStore, LoadResult) {
    let mut g = GraphStore::new();
    let r = load_dataset_with(&mut g, dir, &opts).expect("fixture loads");
    (g, r)
}

#[test]
fn parallel_load_builds_the_same_graph_as_serial() {
    let tmp = tempfile::tempdir().unwrap();
    fixture(tmp.path());

    let (serial_g, serial_r) = load(tmp.path(), LoadOptions::serial());
    assert_eq!(serial_r.path, LoadPath::Serial);
    let expected = snapshot(&serial_g);

    // The fixture is only a check if it exercises what it claims to.
    let total_nodes =
        (N_PLACE + N_ORG + N_TAG + N_TAGCLASS + N_PERSON + N_FORUM + N_POST + N_COMMENT) as usize;
    assert_eq!(serial_r.total_nodes, total_nodes);
    assert!(
        serial_r.total_edges > 15_000,
        "only {} edges",
        serial_r.total_edges
    );
    assert!(
        serial_r
            .files
            .iter()
            .all(|f| f.kind != "edges" || f.skipped == 2),
        "{:?}",
        per_file(&serial_r)
    );
    let reply = serial_r
        .files
        .iter()
        .find(|f| f.file == "comment_replyOf_comment_0_0.csv")
        .unwrap();
    assert_eq!(reply.rows, 900, "the `.0` ids were not all resolved");
    assert!(
        expected.contains("\"creationDate\""),
        "no edge or node property in the fixture"
    );
    assert!(expected.contains("\"email\"") && expected.contains("\"speaks\""));

    for chunk_bytes in [1, 97, 4096, ldbc_common::parallel::DEFAULT_CHUNK_BYTES] {
        let (g, r) = load(
            tmp.path(),
            LoadOptions {
                path: LoadPath::Parallel,
                chunk_bytes,
            },
        );
        assert_eq!(r.path, LoadPath::Parallel);
        assert_eq!(
            (r.total_nodes, r.total_edges),
            (serial_r.total_nodes, serial_r.total_edges),
            "chunk {chunk_bytes}"
        );
        assert_eq!(per_file(&r), per_file(&serial_r), "chunk {chunk_bytes}");
        assert!(
            r.files.iter().all(|f| f.split.is_some())
                && serial_r.files.iter().all(|f| f.split.is_none())
        );
        let got = snapshot(&g);
        if got != expected {
            let first = got
                .lines()
                .zip(expected.lines())
                .find(|(a, b)| a != b)
                .map(|(a, b)| format!("parallel: {a}\nserial:   {b}"))
                .unwrap_or_else(|| "one snapshot is a prefix of the other".into());
            panic!("chunk {chunk_bytes}: parallel graph differs from serial\n{first}");
        }
    }
}

/// An id that does not parse fails the load on both paths; the parallel path
/// must not drop the row and carry on.
#[test]
fn a_bad_node_id_fails_both_paths() {
    let tmp = tempfile::tempdir().unwrap();
    fixture(tmp.path());
    write(
        tmp.path(),
        "static/tag_0_0.csv",
        "id|name|url",
        &["3000|a|u".into(), "notanid|b|u".into()],
        false,
    );
    for opts in [
        LoadOptions::serial(),
        LoadOptions {
            path: LoadPath::Parallel,
            chunk_bytes: 1,
        },
    ] {
        let mut g = GraphStore::new();
        assert!(
            load_dataset_with(&mut g, tmp.path(), &opts).is_err(),
            "{:?} accepted a bad id",
            opts.path
        );
    }
}

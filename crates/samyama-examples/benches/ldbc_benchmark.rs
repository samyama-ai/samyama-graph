//! LDBC SNB Interactive Query Benchmark — Samyama Graph Database
//!
//! Benchmarks Samyama's query engine against all 21 LDBC SNB Interactive workload queries
//! (IS1-IS7, IC1-IC14) plus 8 update operations (INS1-INS8) via --updates flag.
//!
//! Prerequisites:
//!   Download and extract LDBC SF1 data to:
//!     data/ldbc-sf1/social_network-sf1-CsvBasic-LongDateFormatter/
//!
//! Usage:
//!   cargo bench --bench ldbc_benchmark
//!   cargo bench --bench ldbc_benchmark -- --runs 10
//!   cargo bench --bench ldbc_benchmark -- --query IS1
//!   cargo bench --bench ldbc_benchmark -- --data-dir /path/to/data
//!   cargo bench --bench ldbc_benchmark -- --warmup 3 --runs 5 --print-runs
//!   cargo bench --bench ldbc_benchmark -- --data-dir /path/to/sf10 --time-to-ready
//!
//! Time-to-ready (`--time-to-ready`, PERF-15 / #1662): load, index and
//! statistics, each timed and then totalled, and no queries. Prints a stage
//! table and one JSON line on stdout. The run is labelled the PERF-15 result
//! (`sf10_time_to_ready_seconds`, target 300 s) only when the person count says
//! the extract is SF10; any other extract is reported under the scale it is.
//! `scripts/download_ldbc_snb_sf10.sh` fetches the extract.
//!
//! Load path: the dataset is parsed in parallel and written serially (ADR-036
//! step 1), which builds the same graph as the serial loader. `--serial-load`
//! takes the serial path instead, for comparison.
//!
//! Warm-up: `--warmup N` discarded runs before timing (default **1**; updates
//! warm up once at most). The default is 1 because every published figure was
//! taken with 1, not because 1 is enough: at SF10 the first *timed* run is the
//! slowest in ~15 of 21 reads and IC4 needs three runs to settle (#752). With
//! the default, the reported max and max/min spread include that cold run, and
//! a 3-run median is biased high by up to 17% on IC4. The bench discloses this
//! on every run: the header states the warm-up count, and the summary prints a
//! `Cold first run:` line counting the reads whose first timed run was their
//! slowest. Use `--warmup 3` for steady-state numbers.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use samyama_sdk::{EmbeddedClient, SamyamaClient};

// Measure what ships: the server's allocator, not the system default (ADR-038).
#[global_allocator]
static GLOBAL: samyama::allocator::Shipped = samyama::allocator::SHIPPED;

// Shared with the engine crate's own benches, so it stays there (#1757).
// Each program uses only part of it; the rest is not dead, just not used here.
#[allow(dead_code)]
#[path = "../../../benches/common/bench_setup.rs"]
mod bench_setup;

mod ldbc_common;
use ldbc_common::{format_duration, format_num};

type Error = Box<dyn std::error::Error>;

// ============================================================================
// QUERY DEFINITIONS
// ============================================================================

struct LdbcQuery {
    id: &'static str,
    name: &'static str,
    cypher: &'static str,
    category: &'static str,
}

/// LDBC SNB query substitution parameters, externalized per scale factor.
///
/// Query templates use `{{placeholder}}` tokens; these are filled from a
/// `--params-file <json>` (see the competitor-benchmarks repo,
/// `config/ldbc-snb-interactive/<sf>.json`). Omitted fields fall back to the
/// SF1 defaults below (person 933 = "Mahinda Perera"). Static reference data
/// (countries, tag class) and the dataset's time span are scale-independent, so
/// a larger-scale config need only override the entity ids, `firstName`, and `tagName`.
#[derive(serde::Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Params {
    person_id: i64,
    person2_id: i64,
    message_id: i64,
    post_id: i64,
    first_name: String,
    country_x: String,
    country_y: String,
    tag_name: String,
    tag_class_name: String,
    /// IC11's employer. This was hard-coded in the query template as
    /// `"MDLR_Airlines"` -- a substitution parameter that was never
    /// parameterised, so IC11 returned nothing on any extract but the one it
    /// was written against (#505).
    organisation_name: String,
    max_date: i64,
    start_date: i64,
    end_date: i64,
}

impl Default for Params {
    fn default() -> Self {
        Params {
            person_id: 933,
            person2_id: 4139,
            message_id: 1236950581249,
            post_id: 1236950581248,
            first_name: "Mahinda".into(),
            country_x: "India".into(),
            country_y: "Pakistan".into(),
            tag_name: "Hamid_Karzai".into(),
            tag_class_name: "MusicalArtist".into(),
            organisation_name: "MDLR_Airlines".into(),
            max_date: 1354320000000,
            start_date: 1338508800000,
            end_date: 1341100800000,
        }
    }
}

impl From<ldbc_common::params::Derived> for Params {
    fn from(d: ldbc_common::params::Derived) -> Self {
        Params {
            person_id: d.person_id,
            person2_id: d.person2_id,
            message_id: d.message_id,
            post_id: d.post_id,
            first_name: d.first_name,
            country_x: d.country_x,
            country_y: d.country_y,
            tag_name: d.tag_name,
            tag_class_name: d.tag_class_name,
            organisation_name: d.organisation_name,
            max_date: d.max_date,
            start_date: d.start_date,
            end_date: d.end_date,
        }
    }
}

impl Params {
    fn load(path: &str) -> Result<Self, String> {
        let s = std::fs::read_to_string(path).map_err(|e| format!("read {}: {}", path, e))?;
        serde_json::from_str(&s).map_err(|e| format!("parse {}: {}", path, e))
    }

    /// Substitute `{{token}}` placeholders in a query template.
    fn apply(&self, template: &str) -> String {
        template
            .replace("{{personId}}", &self.person_id.to_string())
            .replace("{{person2Id}}", &self.person2_id.to_string())
            .replace("{{messageId}}", &self.message_id.to_string())
            .replace("{{postId}}", &self.post_id.to_string())
            .replace("{{firstName}}", &self.first_name)
            .replace("{{countryX}}", &self.country_x)
            .replace("{{countryY}}", &self.country_y)
            .replace("{{tagName}}", &self.tag_name)
            .replace("{{tagClassName}}", &self.tag_class_name)
            .replace("{{organisationName}}", &self.organisation_name)
            .replace("{{maxDate}}", &self.max_date.to_string())
            .replace("{{startDate}}", &self.start_date.to_string())
            .replace("{{endDate}}", &self.end_date.to_string())
    }
}

/// Build the list of 21 LDBC SNB Interactive queries adapted for Samyama.
///
/// Parameter choices (from SF1 dataset):
///   personId    = {{personId}}              ({{firstName}} Perera)
///   person2Id   = {{person2Id}}             ({{firstName}}'s first KNOWS target)
///   messageId   = {{messageId}}    (first comment)
///   postId      = {{postId}}    (first post, by person {{personId}})
///   firstName   = "{{firstName}}"
///   countryX    = "{{countryX}}", countryY = "{{countryY}}"
///   tagName     = "{{tagName}}"
///   tagClassName = "{{tagClassName}}"
///   maxDate     = {{maxDate}}    (2012-12-01)
///   startDate   = {{startDate}}    (2012-06-01)
///   endDate     = {{endDate}}    (2012-07-01)
fn ldbc_queries() -> Vec<LdbcQuery> {
    vec![
        // ================================================================
        // SHORT READS (IS1 - IS7)
        // ================================================================

        LdbcQuery {
            id: "IS1",
            name: "Person Profile",
            category: "short",
            cypher: "\
MATCH (p:Person {id: {{personId}}})
RETURN p.firstName, p.lastName, p.birthday, p.locationIP, p.browserUsed, p.gender, p.creationDate",
        },

        LdbcQuery {
            id: "IS2",
            name: "Recent Posts by Person",
            category: "short",
            // Adapted: query Posts only (Comment variant would be a separate UNION)
            cypher: "\
MATCH (p:Person {id: {{personId}}})<-[:HAS_CREATOR]-(m:Post)
RETURN m.id, m.content, m.creationDate
ORDER BY m.creationDate DESC
LIMIT 10",
        },

        LdbcQuery {
            id: "IS3",
            name: "Friends of Person",
            category: "short",
            cypher: "\
MATCH (p:Person {id: {{personId}}})-[:KNOWS]-(friend:Person)
RETURN friend.id, friend.firstName, friend.lastName
ORDER BY friend.firstName, friend.lastName",
        },

        LdbcQuery {
            id: "IS4",
            name: "Post Content",
            category: "short",
            cypher: "\
MATCH (m:Post {id: {{postId}}})
RETURN m.creationDate, coalesce(m.content, m.imageFile)",
        },

        LdbcQuery {
            id: "IS5",
            name: "Post Creator",
            category: "short",
            cypher: "\
MATCH (m:Post {id: {{postId}}})-[:HAS_CREATOR]->(p:Person)
RETURN p.id, p.firstName, p.lastName",
        },

        LdbcQuery {
            id: "IS6",
            name: "Forum of Post",
            category: "short",
            cypher: "\
MATCH (m:Post {id: {{postId}}})<-[:CONTAINER_OF]-(f:Forum)-[:HAS_MODERATOR]->(mod:Person)
RETURN f.id, f.title, mod.id, mod.firstName, mod.lastName",
        },

        LdbcQuery {
            id: "IS7",
            name: "Replies to Post",
            category: "short",
            // LDBC IS7: replies, with an isKnows check on the original poster.
            //
            // This is the `OPTIONAL MATCH` form the competitor corpus uses,
            // character for character. It used to be an `EXISTS` subquery here
            // and the comment said why: "OPTIONAL MATCH version is
            // semantically correct but triggers full Post scan in planner".
            // That was true and it made the cross-engine ratio meaningless —
            // Samyama was answering an easier question than Neo4j and
            // FalkorDB, by 21,000x on the same data (#725). #726 removed the
            // reason, so the corpus can be one query again.
            cypher: "\
MATCH (m:Post {id: {{postId}}})<-[:REPLY_OF]-(c:Comment)-[:HAS_CREATOR]->(author:Person)
MATCH (m)-[:HAS_CREATOR]->(op:Person)
OPTIONAL MATCH (op)-[k:KNOWS]-(author)
RETURN c.id, c.content, c.creationDate, author.id, author.firstName, author.lastName, (k IS NOT NULL) AS isKnows
ORDER BY c.creationDate DESC
LIMIT 20",
        },

        // ================================================================
        // COMPLEX READS (IC1 - IC12)
        // ================================================================

        LdbcQuery {
            id: "IC1",
            name: "Transitive Friends by Name",
            category: "complex",
            // Friends up to distance 3 with a given first name
            cypher: "\
MATCH (p:Person {id: {{personId}}})-[:KNOWS*1..3]-(friend:Person {firstName: \"{{firstName}}\"})
WHERE friend.id <> {{personId}}
RETURN DISTINCT friend.id, friend.lastName, friend.birthday, friend.creationDate,
       friend.gender, friend.browserUsed, friend.locationIP
ORDER BY friend.lastName
LIMIT 20",
        },

        LdbcQuery {
            id: "IC2",
            name: "Recent Friend Posts",
            category: "complex",
            // Recent posts by direct friends
            cypher: "\
MATCH (p:Person {id: {{personId}}})-[:KNOWS]-(friend:Person)<-[:HAS_CREATOR]-(m:Post)
WHERE m.creationDate < {{maxDate}}
RETURN friend.id, friend.firstName, friend.lastName,
       m.id, m.content, m.creationDate
ORDER BY m.creationDate DESC
LIMIT 20",
        },

        LdbcQuery {
            id: "IC3",
            name: "Friends in Countries",
            category: "complex",
            // Friends who posted in two given countries within a date range
            cypher: "\
MATCH (p:Person {id: {{personId}}})-[:KNOWS*1..2]-(friend:Person)
WHERE friend.id <> {{personId}}
WITH DISTINCT friend
MATCH (friend)<-[:HAS_CREATOR]-(m:Post)-[:IS_LOCATED_IN]->(place:Place)
WHERE m.creationDate >= {{startDate}} AND m.creationDate < {{endDate}}
  AND (place.name = \"{{countryX}}\" OR place.name = \"{{countryY}}\")
RETURN friend.id, friend.firstName, friend.lastName, count(m) AS msgCount
ORDER BY msgCount DESC
LIMIT 20",
        },

        LdbcQuery {
            id: "IC4",
            name: "Popular Tags in Period",
            category: "complex",
            // Tags on posts created by friends within a date window
            cypher: "\
MATCH (p:Person {id: {{personId}}})-[:KNOWS]-(friend:Person)<-[:HAS_CREATOR]-(post:Post)-[:HAS_TAG]->(tag:Tag)
WHERE post.creationDate >= {{startDate}} AND post.creationDate < {{endDate}}
RETURN tag.name, count(post) AS postCount
ORDER BY postCount DESC
LIMIT 10",
        },

        LdbcQuery {
            id: "IC5",
            name: "New Forum Members",
            category: "complex",
            // Forums joined by friends-of-friends after a given date
            cypher: "\
MATCH (p:Person {id: {{personId}}})-[:KNOWS*1..2]-(friend:Person)
WHERE friend.id <> {{personId}}
WITH DISTINCT friend
MATCH (friend)<-[:HAS_MEMBER]-(forum:Forum)
RETURN forum.id, forum.title, count(friend) AS memberCount
ORDER BY memberCount DESC
LIMIT 20",
        },

        LdbcQuery {
            id: "IC6",
            name: "Tag Co-occurrence",
            category: "complex",
            // Tags that co-occur with a given tag on posts by friends-of-friends
            cypher: "\
MATCH (p:Person {id: {{personId}}})-[:KNOWS*1..2]-(friend:Person)<-[:HAS_CREATOR]-(post:Post)-[:HAS_TAG]->(tag:Tag {name: \"{{tagName}}\"})
WHERE friend.id <> {{personId}}
WITH DISTINCT post
MATCH (post)-[:HAS_TAG]->(otherTag:Tag)
WHERE otherTag.name <> \"{{tagName}}\"
RETURN otherTag.name, count(post) AS postCount
ORDER BY postCount DESC
LIMIT 10",
        },

        LdbcQuery {
            id: "IC7",
            name: "Recent Likers",
            category: "complex",
            // People who liked a person's posts, with recency
            cypher: "\
MATCH (p:Person {id: {{personId}}})<-[:HAS_CREATOR]-(m:Post)<-[:LIKES]-(liker:Person)
RETURN liker.id, liker.firstName, liker.lastName, m.id, m.creationDate
ORDER BY m.creationDate DESC
LIMIT 20",
        },

        LdbcQuery {
            id: "IC8",
            name: "Recent Replies",
            category: "complex",
            // Recent reply-comments to a person's posts
            cypher: "\
MATCH (p:Person {id: {{personId}}})<-[:HAS_CREATOR]-(m:Post)<-[:REPLY_OF]-(c:Comment)-[:HAS_CREATOR]->(author:Person)
RETURN author.id, author.firstName, author.lastName, c.creationDate, c.id, c.content
ORDER BY c.creationDate DESC
LIMIT 20",
        },

        LdbcQuery {
            id: "IC9",
            name: "Recent FoF Posts",
            category: "complex",
            // Recent posts by friends-of-friends
            cypher: "\
MATCH (p:Person {id: {{personId}}})-[:KNOWS*1..2]-(friend:Person)<-[:HAS_CREATOR]-(m:Post)
WHERE friend.id <> {{personId}} AND m.creationDate < {{maxDate}}
RETURN DISTINCT friend.id, friend.firstName, friend.lastName,
       m.id, coalesce(m.content, m.imageFile), m.creationDate
ORDER BY m.creationDate DESC
LIMIT 20",
        },

        LdbcQuery {
            id: "IC10",
            name: "Friend Recommendation",
            category: "complex",
            // Full LDBC IC10: friends-of-friends NOT already friends, ranked by shared interests
            cypher: "\
MATCH (p:Person {id: {{personId}}})-[:KNOWS*2..2]-(stranger:Person)
WHERE stranger.id <> {{personId}} AND NOT (p)-[:KNOWS]-(stranger)
WITH DISTINCT stranger
MATCH (stranger)-[:HAS_INTEREST]->(tag:Tag)
RETURN stranger.id, stranger.firstName, stranger.lastName, count(tag) AS commonInterests
ORDER BY commonInterests DESC
LIMIT 10",
        },

        LdbcQuery {
            id: "IC11",
            name: "Job Referral",
            category: "complex",
            // Friends-of-friends who worked at a company before a given year
            cypher: "\
MATCH (p:Person {id: {{personId}}})-[:KNOWS*1..2]-(friend:Person)-[wa:WORK_AT]->(org:Organisation)
WHERE friend.id <> {{personId}} AND org.name = \"{{organisationName}}\" AND wa.workFrom < 2012
RETURN DISTINCT friend.id, friend.firstName, friend.lastName, wa.workFrom, org.name
ORDER BY wa.workFrom
LIMIT 10",
        },

        LdbcQuery {
            id: "IC12",
            name: "Expert Reply",
            category: "complex",
            // Full LDBC IC12: friends who replied to posts tagged with a given tag class, count distinct replies
            cypher: "\
MATCH (p:Person {id: {{personId}}})-[:KNOWS]-(friend:Person)<-[:HAS_CREATOR]-(c:Comment)-[:REPLY_OF]->(post:Post)-[:HAS_TAG]->(tag:Tag)-[:HAS_TYPE]->(tc:TagClass)
WHERE tc.name = \"{{tagClassName}}\"
RETURN friend.id, friend.firstName, friend.lastName, count(DISTINCT c) AS replyCount
ORDER BY replyCount DESC
LIMIT 10",
        },

        // IC13: Shortest path (uses shortestPath pattern)
        LdbcQuery {
            id: "IC13",
            name: "Single Shortest Path",
            category: "complex",
            cypher: "\
MATCH p = shortestPath((p1:Person {id: {{personId}}})-[:KNOWS*]-(p2:Person {id: {{person2Id}}}))
RETURN length(p) AS pathLength",
        },

        // IC14: Weighted paths (uses allShortestPaths)
        LdbcQuery {
            id: "IC14",
            name: "Trusted Connection Paths",
            category: "complex",
            cypher: "\
MATCH p = allShortestPaths((p1:Person {id: {{personId}}})-[:KNOWS*]-(p2:Person {id: {{person2Id}}}))
RETURN length(p) AS pathLength, nodes(p) AS pathNodes",
        },
    ]
}

/// Build the list of 8 LDBC SNB Interactive update operations
fn ldbc_updates() -> Vec<LdbcQuery> {
    vec![
        LdbcQuery {
            id: "INS1",
            name: "Add Person",
            category: "update",
            cypher: "\
CREATE (p:Person {id: 999999, firstName: \"TestUser\", lastName: \"Benchmark\", gender: \"male\", birthday: 631152000000, creationDate: 1709251200000, locationIP: \"1.2.3.4\", browserUsed: \"Firefox\"})",
        },
        LdbcQuery {
            id: "INS2",
            name: "Add Like to Post",
            category: "update",
            cypher: "\
MATCH (p:Person {id: 999999}), (m:Post {id: {{postId}}})
CREATE (p)-[:LIKES {creationDate: 1709251200000}]->(m)",
        },
        LdbcQuery {
            id: "INS3",
            name: "Add Like to Comment",
            category: "update",
            cypher: "\
MATCH (p:Person {id: 999999}), (m:Comment {id: {{messageId}}})
CREATE (p)-[:LIKES {creationDate: 1709251200000}]->(m)",
        },
        LdbcQuery {
            id: "INS4",
            name: "Add Forum",
            category: "update",
            cypher: "\
CREATE (f:Forum {id: 999998, title: \"Benchmark Forum\", creationDate: 1709251200000})",
        },
        LdbcQuery {
            id: "INS5",
            name: "Add Forum Member",
            category: "update",
            cypher: "\
MATCH (f:Forum {id: 999998}), (p:Person {id: {{personId}}})
CREATE (f)-[:HAS_MEMBER {joinDate: 1709251200000}]->(p)",
        },
        LdbcQuery {
            id: "INS6",
            name: "Add Post",
            category: "update",
            cypher: "\
CREATE (m:Post {id: 999997, imageFile: \"\", creationDate: 1709251200000, locationIP: \"1.2.3.4\", browserUsed: \"Firefox\", language: \"en\", content: \"Benchmark post content\", length: 24})",
        },
        LdbcQuery {
            id: "INS7",
            name: "Add Comment",
            category: "update",
            cypher: "\
CREATE (c:Comment {id: 999996, creationDate: 1709251200000, locationIP: \"1.2.3.4\", browserUsed: \"Firefox\", content: \"Benchmark comment\", length: 18})",
        },
        LdbcQuery {
            id: "INS8",
            name: "Add Friendship",
            category: "update",
            cypher: "\
MATCH (p1:Person {id: {{personId}}}), (p2:Person {id: 999999})
CREATE (p1)-[:KNOWS {creationDate: 1709251200000}]->(p2)",
        },
    ]
}

/// Build the list of 8 LDBC SNB Interactive v2 delete operations.
///
/// These mirror the INS1-INS8 inserts: they delete the entities created by
/// the insert operations.  Execute order: reads -> INS1-8 -> DEL1-8.
fn ldbc_deletes() -> Vec<LdbcQuery> {
    vec![
        // DEL-1: Remove a Person (cascading via DETACH DELETE)
        LdbcQuery {
            id: "DEL1",
            name: "Delete Person",
            category: "delete",
            cypher: "\
MATCH (p:Person {id: 999999})
DETACH DELETE p",
        },
        // DEL-2: Remove LIKES edge from Person to Post
        LdbcQuery {
            id: "DEL2",
            name: "Delete Like (Post)",
            category: "delete",
            cypher: "\
MATCH (p:Person {id: {{personId}}})-[l:LIKES]->(m:Post {id: {{postId}}})
DELETE l",
        },
        // DEL-3: Remove LIKES edge from Person to Comment
        LdbcQuery {
            id: "DEL3",
            name: "Delete Like (Comment)",
            category: "delete",
            cypher: "\
MATCH (p:Person {id: {{personId}}})-[l:LIKES]->(c:Comment {id: {{messageId}}})
DELETE l",
        },
        // DEL-4: Remove a Forum (cascading via DETACH DELETE)
        LdbcQuery {
            id: "DEL4",
            name: "Delete Forum",
            category: "delete",
            cypher: "\
MATCH (f:Forum {id: 999998})
DETACH DELETE f",
        },
        // DEL-5: Remove HAS_MEMBER edge
        LdbcQuery {
            id: "DEL5",
            name: "Delete Forum Member",
            category: "delete",
            cypher: "\
MATCH (f:Forum {id: 999998})-[m:HAS_MEMBER]->(p:Person {id: {{personId}}})
DELETE m",
        },
        // DEL-6: Remove a Post (cascading via DETACH DELETE)
        LdbcQuery {
            id: "DEL6",
            name: "Delete Post",
            category: "delete",
            cypher: "\
MATCH (m:Post {id: 999997})
DETACH DELETE m",
        },
        // DEL-7: Remove a Comment (cascading via DETACH DELETE)
        LdbcQuery {
            id: "DEL7",
            name: "Delete Comment",
            category: "delete",
            cypher: "\
MATCH (c:Comment {id: 999996})
DETACH DELETE c",
        },
        // DEL-8: Remove KNOWS edge
        LdbcQuery {
            id: "DEL8",
            name: "Delete Friendship",
            category: "delete",
            cypher: "\
MATCH (p1:Person {id: {{personId}}})-[k:KNOWS]->(p2:Person {id: 999999})
DELETE k",
        },
    ]
}

// ============================================================================
// BENCHMARK RUNNER
// ============================================================================

#[derive(Clone)]
struct BenchResult {
    id: &'static str,
    name: &'static str,
    rows: usize,
    min: Duration,
    median: Duration,
    max: Duration,
    /// Every timing, **in the order it was run**.
    ///
    /// Min/median/max cannot distinguish a warm-up artefact (run 1 slow, the
    /// rest tight) from genuine per-execution variance (all n scattered), and
    /// those want opposite fixes. Both were measured here and only three
    /// numbers kept, which is how two claims in the adjacency-tier comparison
    /// survived long enough to be published and then fail to reproduce
    /// (#736, #746).
    ///
    /// Execution order, not sorted, because "the first one is the outlier" is
    /// the thing being looked for.
    series: Vec<Duration>,
    error: Option<String>,
}

/// True when the first timed run is strictly the slowest of two or more.
///
/// The signature of an unabsorbed warm-up (#752): under genuine per-execution
/// variance run 1 is the slowest about 1/n of the time, not in ~15 of 21.
fn first_run_slowest(series: &[Duration]) -> bool {
    match series.split_first() {
        Some((first, rest)) if !rest.is_empty() => rest.iter().all(|d| first > d),
        _ => false,
    }
}

fn format_ms(d: Duration) -> String {
    let ms = d.as_secs_f64() * 1000.0;
    if ms < 1.0 {
        format!("{:.2}ms", ms)
    } else if ms < 100.0 {
        format!("{:.1}ms", ms)
    } else if ms < 10_000.0 {
        format!("{:.0}ms", ms)
    } else {
        format!("{:.1}s", d.as_secs_f64())
    }
}

async fn run_benchmark(
    client: &EmbeddedClient,
    query: &LdbcQuery,
    cypher: &str,
    runs: usize,
    warmup_runs: usize,
) -> BenchResult {
    let is_update = query.category == "update" || query.category == "delete";
    // Warm-up runs, discarded. Skipped entirely for updates, which mutate
    // state and cannot be repeated.
    //
    // One is not always enough. Measured at SF10 with 21 runs and the series
    // printed (#749), the first *timed* run is the slowest in ~15 of 21
    // queries and IC4 takes **three** runs to settle — 27.7, 22.5, 19.9
    // against a steady ~19.3. With `--runs 3` the reported median is then the
    // middle of three warming runs, biased high by up to 17% and unevenly
    // across queries, which distorts ratios (#752).
    let passes = if is_update { 1 } else { warmup_runs.max(1) };
    let mut warmup_err: Option<String> = None;
    for _ in 0..passes {
        let r = if is_update {
            client.query("default", cypher).await
        } else {
            client.query_readonly("default", cypher).await
        };
        if let Err(e) = r {
            warmup_err = Some(e.to_string());
            break;
        }
    }
    if let Some(e) = &warmup_err {
        return BenchResult {
            id: query.id,
            name: query.name,

            rows: 0,
            min: Duration::ZERO,
            median: Duration::ZERO,
            max: Duration::ZERO,
            series: Vec::new(),
            error: Some(e.to_string()),
        };
    }

    let mut timings = Vec::with_capacity(runs);
    let mut row_count = 0;

    let actual_runs = if is_update { 1 } else { runs }; // updates run once
    for _ in 0..actual_runs {
        let start = Instant::now();
        let run_result = if is_update {
            client.query("default", cypher).await
        } else {
            client.query_readonly("default", cypher).await
        };
        match run_result {
            Ok(result) => {
                row_count = result.records.len();
                timings.push(start.elapsed());
            }
            Err(e) => {
                return BenchResult {
                    id: query.id,
                    name: query.name,
        
                    rows: 0,
                    min: Duration::ZERO,
                    median: Duration::ZERO,
                    max: Duration::ZERO,
                    series: Vec::new(),
                    error: Some(e.to_string()),
                };
            }
        }
    }

    let series = timings.clone();
    timings.sort();

    BenchResult {
        id: query.id,
        name: query.name,
        rows: row_count,
        min: timings[0],
        median: timings[timings.len() / 2],
        max: timings[timings.len() - 1],
        series,
        error: None,
    }
}

// ============================================================================
// MAIN
// ============================================================================

/// The property indexes built after the load. Why these and not others is
/// written beside the loop that builds them in `main`.
const ANCHOR_INDEXES: &[(&str, &str)] = &[
    ("Person", "id"),
    ("Person", "firstName"),
    ("Post", "id"),
    ("Comment", "id"),
    ("Forum", "id"),
    ("Place", "id"),
    ("Place", "name"),
    ("Organisation", "id"),
    ("Organisation", "name"),
    ("Tag", "id"),
    ("Tag", "name"),
    ("TagClass", "id"),
    ("TagClass", "name"),
];

/// `--time-to-ready`: time the statistics stage, then print the stage table
/// and the JSON record (#1662). Load and index were timed by the caller.
async fn report_time_to_ready(
    client: &EmbeddedClient,
    data_dir: &std::path::Path,
    load: &ldbc_common::LoadResult,
    index_time: Duration,
    indexes_built: usize,
) -> Result<(), Error> {
    use ldbc_common::time_to_ready::{self as ttr, ScaleCheck, Stages};

    // Statistics: what the cost-based planner reads. Every load mutation
    // invalidated the cache, so this is a full computation, not a cache hit.
    let stats_start = Instant::now();
    let stats = client.store_read().await.statistics();
    let statistics = stats_start.elapsed();

    // Read from the data after the clock stops; it is not part of readiness.
    let check = ScaleCheck::new(ttr::count_persons(data_dir)?, data_dir);
    let stages = Stages { load, index: index_time, statistics, indexes_built };
    let threads = rayon::current_num_threads();

    let secs = |d: Duration| d.as_secs_f64();
    eprintln!();
    eprintln!("=== Time to ready ({} load path, {} parser threads) ===", load.path.name(), threads);
    eprintln!("  load nodes             {:>10.3} s  {:>14.0} nodes/s", secs(load.nodes_time),
        load.total_nodes as f64 / secs(load.nodes_time).max(1e-9));
    eprintln!("  load multi-value attrs {:>10.3} s", secs(load.attrs_time));
    eprintln!("  load edges             {:>10.3} s  {:>14.0} edges/s", secs(load.edges_time),
        load.total_edges as f64 / secs(load.edges_time).max(1e-9));
    if let Some(c) = load.compact_time {
        eprintln!("  compact adjacency      {:>10.3} s", secs(c));
    }
    eprintln!("  index ({:>2} indexes)     {:>10.3} s", indexes_built, secs(index_time));
    eprintln!("  statistics             {:>10.3} s  ({} labels, {} edge types)", secs(statistics),
        stats.label_counts.len(), stats.edge_type_counts.len());
    eprintln!("  total                  {:>10.3} s  (target {} s at SF{})", secs(stages.total()),
        ttr::TARGET_SECONDS, ttr::TARGET_SCALE);
    eprintln!("  nodes {}  edges {}", format_num(load.total_nodes), format_num(load.total_edges));
    match (check.detected(), check.perf15_refusal()) {
        (_, None) => eprintln!(
            "  PERF-15: SF10 time-to-ready {:.1} s -- {}",
            secs(stages.total()),
            if secs(stages.total()) <= ttr::TARGET_SECONDS { "PASS" } else { "FAIL" }
        ),
        (sf, Some(why)) => eprintln!(
            "  PERF-15: not reported (scale factor detected: {}); {}",
            sf.map(|s| format!("SF{s}")).unwrap_or_else(|| "unrecognised".into()),
            why
        ),
    }
    // Per file: where the load time went. On the parallel path the reader and
    // writer busy times overlap; a writer close to the wall time is the
    // bottleneck ADR-036 asks profiling to find.
    eprintln!();
    eprintln!("  {:<46}{:>12}{:>10}{:>12}{:>12}", "file", "rows", "wall s", "parse s", "apply s");
    for f in &load.files {
        let (p, a) = match f.split {
            Some(s) => (format!("{:.3}", secs(s.read_parse)), format!("{:.3}", secs(s.apply))),
            None => ("-".into(), "-".into()),
        };
        eprintln!("  {:<46}{:>12}{:>10.3}{:>12}{:>12}", f.file, format_num(f.rows), secs(f.wall), p, a);
    }
    println!("{}", ttr::report_json(&stages, &check, threads));
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    // First, so it prints on every path: a run that measured anything says under which allocator.
    eprintln!("Allocator: {} (ADR-038)", samyama::allocator::NAME);
    bench_setup::init();
    // Opening calibration, before anything else competes for the CPU. Closed
    // out at the end of the suite so a host that changed speed mid-run says so
    // rather than being read as a code change (#529).
    let calibration = bench_setup::report_calibration();

    let args: Vec<String> = std::env::args().collect();

    // An unrecognised flag is a hard error, not something to skip past.
    //
    // Every option below is read with `args.iter().position(|a| a == "--x")`,
    // so a misspelling simply does not match and the bench runs with a default
    // instead. That is how an SF10 run was taken with `--params` (the flag is
    // `--params-file`): the built-in parameters were used, four reads came back
    // empty, IC11 answered in 122 ms and the summary said `OK`. A timing taken
    // against parameters nobody chose is not a measurement, and nothing in the
    // output said so (#660).
    const KNOWN: &[&str] = &[
        "--data-dir", "--deletes", "--derive-params", "--explain", "--params-file",
        "--print-runs", "--profile", "--query", "--runs", "--updates", "--warmup", "--write-params",
        "--serial-load", "--time-to-ready",
        // cargo passes this to bench targets.
        "--bench", "--nocapture", "--test-threads", "--color", "--format",
    ];
    let unknown: Vec<&String> = args[1..]
        .iter()
        .filter(|a| a.starts_with("--") && !KNOWN.contains(&a.as_str()))
        .collect();
    if !unknown.is_empty() {
        eprintln!("unknown option(s): {}", unknown.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(" "));
        eprintln!("known options: {}", KNOWN[..10].join(" "));
        eprintln!("\nRefusing to run: an ignored flag produces a number measured under\nsettings nobody chose, and the output cannot tell you that happened.");
        std::process::exit(64);
    }

    // A *known* flag given twice is the same defect as an unknown one, and the
    // refusal above did not cover it: every option is read with `position`,
    // which finds the first and drops the rest (#733).
    let repeated = ldbc_common::cli::repeated_single_valued(&args);
    if !repeated.is_empty() {
        eprintln!("option(s) given more than once: {}", repeated.join(" "));
        eprintln!(
            "\nRefusing to run: only the first is read and the rest are dropped, so the\n\
             run would use a setting you did not choose and the output could not say so.\n\
             (`--query` may repeat; these may not.)"
        );
        std::process::exit(64);
    }

    let default_dir = "data/ldbc-sf1/social_network-sf1-CsvBasic-LongDateFormatter";
    let explicit_data_dir = args.iter().any(|a| a == "--data-dir");
    let data_dir = if let Some(pos) = args.iter().position(|a| a == "--data-dir") {
        PathBuf::from(args.get(pos + 1).expect("--data-dir requires a path argument"))
    } else {
        PathBuf::from(default_dir)
    };

    let runs: usize = if let Some(pos) = args.iter().position(|a| a == "--runs") {
        args.get(pos + 1).expect("--runs requires a number").parse().expect("--runs must be a positive integer")
    } else {
        5
    };

    // Repeatable: `--query IC2 --query IC12` names two queries. It used to run
    // IC2 and drop IC12 without a word (#733).
    let filter_queries: Vec<String> = ldbc_common::cli::selected_query_ids(&args);

    // A named query that does not exist is a refusal, not a silent omission:
    // `--query IC2 --query IC99` would otherwise run IC2 and say nothing about
    // IC99, which is the same defect one level down (#733).
    //
    // Checked here rather than beside the query list below, because the list
    // is built after the dataset is loaded — a typo would otherwise cost a full
    // SF10 load before anything said so. The id set is a pure function of the
    // corpus and the two flags that extend it.
    {
        let mut known: Vec<&str> = ldbc_queries().iter().map(|q| q.id).collect();
        known.extend(ldbc_updates().iter().map(|q| q.id));
        known.extend(ldbc_deletes().iter().map(|q| q.id));
        let missing: Vec<&str> = filter_queries
            .iter()
            .filter(|f| !known.contains(&f.as_str()))
            .map(|s| s.as_str())
            .collect();
        if !missing.is_empty() {
            eprintln!("ERROR: no such query: {}", missing.join(" "));
            eprintln!("Available: IS1-IS7, IC1-IC14, INS1-INS8 (with --updates), DEL1-DEL8 (with --deletes)");
            std::process::exit(1);
        }
    }

    // `--profile` runs each selected query once under PROFILE and prints the
    // per-operator breakdown instead of a timing table. This is the
    // `CH-PROFILE-01` deliverable: the gate is "at least 90% of wall-clock
    // attributed" for IC1/IC6/IC9, and a total by itself attributes nothing.
    let profile_mode = args.iter().any(|a| a == "--profile");
    // Print every timing, in execution order, after the table.
    //
    // Off by default: the table is the headline and `ch_bench_ldbc.py` parses
    // it with a regex, so this is an extra block rather than a changed one.
    let print_runs = args.iter().any(|a| a == "--print-runs");
    // Warm-up runs before timing, discarded.
    //
    // Default 1, which is what every published number was taken with. It is
    // **not** enough — IC4 needs three (#752) — but raising the default shifts
    // every figure in the series downwards, so that is a decision to make and
    // re-run against, not one to slip in with the flag that makes it
    // measurable.
    let warmup_runs: usize = if let Some(pos) = args.iter().position(|a| a == "--warmup") {
        args.get(pos + 1)
            .expect("--warmup requires a count")
            .parse()
            .expect("--warmup must be a non-negative integer")
    } else {
        1
    };
    // `--explain` prints the plan **without running the query**. `--profile`
    // executes, which is useless for exactly the queries most worth looking at:
    // IC6 times out at SF10, so the one plan you most want to see is the one
    // PROFILE cannot show you.
    let explain_mode = args.iter().any(|a| a == "--explain");

    // Load + index + statistics, timed, then stop: PERF-15 (#1662).
    let time_to_ready = args.iter().any(|a| a == "--time-to-ready");
    let load_opts = if args.iter().any(|a| a == "--serial-load") {
        ldbc_common::LoadOptions::serial()
    } else {
        ldbc_common::LoadOptions::parallel()
    };

    let include_updates = args.iter().any(|a| a == "--updates");
    let include_deletes = args.iter().any(|a| a == "--deletes");

    // Substitution parameters, in precedence order:
    //   --derive-params [percentile]  sample them from this dataset (#505)
    //   --params-file <json>          a set someone already derived
    //   (neither)                     the built-in defaults, which resolve
    //                                 against exactly one extract
    //
    // `--write-params <path>` dumps whatever was derived, so a run can be
    // repeated later without re-deriving and the file records its own origin.
    let derive_percentile: Option<u8> = args.iter().position(|a| a == "--derive-params").map(|pos| {
        args.get(pos + 1)
            .and_then(|v| v.parse::<u8>().ok())
            .unwrap_or(50)
    });
    let write_params: Option<String> = args
        .iter()
        .position(|a| a == "--write-params")
        .map(|pos| args.get(pos + 1).expect("--write-params requires a path").clone());

    if !data_dir.exists() {
        // An explicitly requested directory that does not exist is a mistake worth failing
        // on. The *default* dataset simply not being present means this benchmark was not
        // run, which is not the same as it failing -- a clean host has no LDBC SF1 and
        // should report a skip, so "run every benchmark" is not permanently red.
        if explicit_data_dir {
            eprintln!("ERROR: Data directory not found: {}", data_dir.display());
            std::process::exit(1);
        }
        eprintln!("SKIP: LDBC SF1 dataset not present at {}", data_dir.display());
        eprintln!("      Download and extract it there, or pass --data-dir PATH.");
        eprintln!("      Skipping rather than failing: the benchmark did not run, it did not break.");
        return Ok(());
    }

    // Resolve the parameters now that the dataset is known to be present:
    // derivation reads the source CSVs, deliberately not the loaded graph, so
    // the same parameters can be handed to a competitor engine unchanged.
    let (params, param_provenance): (Params, String) = if let Some(pct) = derive_percentile {
        let derived = ldbc_common::params::derive(&data_dir, pct).unwrap_or_else(|e| {
            eprintln!("ERROR deriving parameters: {}", e);
            std::process::exit(1);
        });
        let provenance = derived.provenance.format();
        if let Some(path) = &write_params {
            if let Err(e) = std::fs::write(path, derived.to_json()) {
                eprintln!("WARN: could not write {}: {}", path, e);
            } else {
                eprintln!("Wrote derived parameters to {}", path);
            }
        }
        (derived.into(), provenance)
    } else if let Some(pos) = args.iter().position(|a| a == "--params-file") {
        let p = args.get(pos + 1).expect("--params-file requires a path argument");
        let loaded = Params::load(p).unwrap_or_else(|e| {
            eprintln!("ERROR loading params file: {}", e);
            std::process::exit(1);
        });
        (loaded, format!("Parameter provenance: file {}\n", p))
    } else {
        (
            Params::default(),
            "Parameter provenance: built-in defaults — these resolve against one \
             particular extract only.\n  Pass --derive-params to sample them from \
             the dataset in front of you instead (#505).\n"
                .to_string(),
        )
    };

    // ========================================================================
    // Load dataset
    // ========================================================================
    eprintln!(
        "LDBC SNB Interactive Benchmark — Samyama v{}",
        env!("CARGO_PKG_VERSION")
    );
    eprintln!();

    let client = EmbeddedClient::new();

    let load_start = Instant::now();
    let load_result = {
        let mut graph = client.store_write().await;
        ldbc_common::load_dataset_with(&mut graph, &data_dir, &load_opts)?
    };
    let load_time = load_start.elapsed();

    eprintln!();
    eprintln!("Dataset: {} nodes, {} edges (loaded in {})",
        format_num(load_result.total_nodes),
        format_num(load_result.total_edges),
        format_duration(load_time));

    // Build property indexes on `id` for the labels the bench queries
    // anchor on. Without these, `MATCH (m:Post {id: ...})` triggers a
    // full label scan (1.19M Posts on SF1, ~5–9s per IS4–7). With them
    // the inline-property MATCH lowers to an IndexScan.
    // Derived from what the 21 queries actually filter on, not from a guess and
    // not copied from a competitor's script.
    //
    // The previous list indexed six properties no query in the corpus anchors
    // on -- Comment.id, Forum.id, Place.id, Organisation.id, Tag.id,
    // TagClass.id -- and missed five that queries do:
    //
    //   Person.firstName   IC1    was 2.73x the best competitor
    //   Organisation.name  IC11   was 2.80x
    //   Tag.name           IC6
    //   Place.name         IC3
    //   TagClass.name      IC12
    //
    // Both SNB-I queries above SLT-2's "no single query > 2x" clause were in
    // that missing set, and both anchor on a *name* while we had indexed the
    // *id* of the same label. The six unused entries are kept: they cost load
    // time and nothing else, and dropping an index is a separate decision from
    // adding the ones the queries need.
    //
    // SF10 verdict on the above: the name indexes moved IC1 2.73x -> 2.63x and
    // IC11 2.80x -> 2.54x, both still over SLT-2's 2x clause. They are kept
    // because they are derived correctly and cost only load time, but they are
    // not what closes those two queries. IC1's plan filters on the name *after*
    // the expansion, so nothing scans by name; 88% of the query is
    // VarLengthExpand, which emits 505,660 path rows to reach 5,218 endpoints.
    // See #1054 and examples/ic1_anchor_probe.rs.
    let idx_start = Instant::now();
    let mut indexes_built = 0usize;
    for (label, prop) in ANCHOR_INDEXES {
        let stmt = format!("CREATE INDEX ON :{}({})", label, prop);
        match client.query("default", &stmt).await {
            Ok(_) => indexes_built += 1,
            Err(e) => eprintln!("  WARN: index {}({}) failed: {}", label, prop, e),
        }
    }
    let index_time = idx_start.elapsed();
    eprintln!(
        "Indexes built in {} (id for the 8 anchor labels, plus Person.firstName, \
Place/Organisation/Tag/TagClass .name -- the properties the 21 queries filter on)",
        format_duration(index_time)
    );

    if time_to_ready {
        return report_time_to_ready(&client, &data_dir, &load_result, index_time, indexes_built).await;
    }

    // `run_benchmark` always warms up at least once, so report what it does
    // rather than what was asked for: `--warmup 0` still runs one.
    let effective_warmup = warmup_runs.max(1);
    eprintln!("Runs per query: {} ({} warm-up, discarded)", runs, effective_warmup);
    if effective_warmup < 3 {
        // Disclose the cold-run bias up front: a log read without it takes a
        // warm-up ramp for variance (#752).
        eprintln!(
            "Warm-up: {} is the published-series default and does not settle every query \
(IC4 needs 3 at SF10, #752) -- max, spread and short-run medians include a cold \
first run; pass --warmup 3 for steady state",
            effective_warmup
        );
    }
    eprintln!(
        "Params: personId={} person2Id={} postId={} messageId={} firstName=\"{}\" tagName=\"{}\"",
        params.person_id, params.person2_id, params.post_id, params.message_id,
        params.first_name, params.tag_name
    );
    eprintln!(
        "        countryX=\"{}\" countryY=\"{}\" tagClass=\"{}\" org=\"{}\" window=[{}, {}) maxDate={}",
        params.country_x, params.country_y, params.tag_class_name, params.organisation_name,
        params.start_date, params.end_date, params.max_date
    );
    // A table of timings cannot be read without knowing what it measured, so
    // the provenance goes above it rather than in a separate artifact (#505).
    eprint!("{}", param_provenance);
    eprintln!();

    // ========================================================================
    // Run benchmarks
    // ========================================================================
    let mut all_queries = ldbc_queries();
    if include_updates {
        all_queries.extend(ldbc_updates());
    }
    if include_deletes {
        // Deletes require inserts to have run first (they delete INS-created entities)
        if !include_updates {
            eprintln!("NOTE: --deletes implies --updates (insert before delete)");
            all_queries.extend(ldbc_updates());
        }
        all_queries.extend(ldbc_deletes());
    }
    // Corpus order, not command-line order, so two runs asking for the same set
    // print the same table.
    let queries: Vec<&LdbcQuery> = if filter_queries.is_empty() {
        all_queries.iter().collect()
    } else {
        all_queries.iter().filter(|q| filter_queries.iter().any(|f| f == q.id)).collect()
    };

    if queries.is_empty() {
        eprintln!("ERROR: no query selected");
        eprintln!("Available: IS1-IS7, IC1-IC14, INS1-INS8 (with --updates), DEL1-DEL8 (with --deletes)");
        std::process::exit(1);
    }

    // Print header
    println!("{:<6}{:<32}{:>8}{:>12}{:>12}{:>12}  {}",
        "ID", "Name", "Rows", "Min", "Median", "Max", "Status");
    println!("{:<6}{:<32}{:>8}{:>12}{:>12}{:>12}  {}",
        "----", "------------------------------", "------", "----------", "----------", "----------", "------");

    let mut passed = 0usize;
    let mut errors = 0usize;
    let mut empty_reads = 0usize;
    // Reads timed at least twice, and how many of them had run 1 slowest (#752).
    let mut multi_run = 0usize;
    let mut cold_first = 0usize;
    let mut last_category = "";
    let bench_start = Instant::now();
    // Only collected when asked for, so the default path allocates nothing.
    let mut all_results: Vec<BenchResult> = Vec::new();

    for query in &queries {
        // Print section separator when category changes
        if query.category != last_category {
            if !last_category.is_empty() { println!(); }
            let label = match query.category {
                "short"   => "--- Short Reads ---",
                "complex" => "--- Complex Reads ---",
                "update"  => "--- Update Operations ---",
                "delete"  => "--- Delete Operations ---",
                other     => other,
            };
            println!("{}", label);
            last_category = query.category;
        }

        eprint!("  Running {}...\r", query.id);

        let cypher = params.apply(query.cypher);


        if explain_mode {
            println!("\n================ {} — {} ================", query.id, query.name);
            println!("{}", cypher);
            println!();
            match client.query("default", &format!("EXPLAIN {}", cypher)).await {
                Ok(batch) => {
                    for record in &batch.records {
                        for cell in record {
                            match cell.as_str() {
                                Some(text) => println!("{}", text),
                                None => println!("{}", cell),
                            }
                        }
                    }
                }
                Err(e) => {
                    println!("ERROR: {}", e);
                    errors += 1;
                }
            }
            continue;
        }

        if profile_mode {
            match client.query("default", &format!("PROFILE {}", cypher)).await {
                Ok(batch) => {
                    println!("\n================ {} — {} ================", query.id, query.name);
                    println!("{}", cypher);
                    println!();
                    // PROFILE returns a single row whose one column holds the
                    // annotated plan. Printing the JSON value directly would
                    // escape every newline and make the tree unreadable, so
                    // unwrap the string.
                    for record in &batch.records {
                        for cell in record {
                            match cell.as_str() {
                                Some(text) => println!("{}", text),
                                None => println!("{}", cell),
                            }
                        }
                    }
                }
                Err(e) => {
                    println!("\n================ {} — {} ================", query.id, query.name);
                    println!("ERROR: {}", e);
                    errors += 1;
                }
            }
            continue;
        }

        let result = run_benchmark(&client, query, &cypher, runs, warmup_runs).await;
        // Cold-run bias (#752): the first timed run strictly the slowest.
        // Counted always, not only under --print-runs, because the summary
        // line is the disclosure and must not depend on a flag.
        if result.error.is_none() && result.series.len() >= 2 {
            multi_run += 1;
            if first_run_slowest(&result.series) {
                cold_first += 1;
            }
        }
        if print_runs {
            all_results.push(result.clone());
        }

        if let Some(ref err) = result.error {
            println!("{:<6}{:<32}{:>8}{:>12}{:>12}{:>12}  ERROR",
                result.id, result.name, "-", "-", "-", "-");
            eprintln!("       {}", err);
            errors += 1;
        } else {
            // A read that returns nothing is not a passing benchmark. LDBC's short and
            // complex reads return rows by construction when their parameters resolve, so
            // 0 rows means the parameters missed the data -- and a 0.03 ms "OK" for a query
            // that traversed nothing is the most flattering possible wrong answer. Say so
            // in the status rather than reporting it as a pass (#449).
            let empty = result.rows == 0
                && matches!(query.category, "short" | "complex");
            println!("{:<6}{:<32}{:>8}{:>12}{:>12}{:>12}  {}",
                result.id, result.name,
                result.rows,
                format_ms(result.min),
                format_ms(result.median),
                format_ms(result.max),
                if empty { "EMPTY" } else { "OK" });
            if empty { empty_reads += 1; } else { passed += 1; }
        }
    }

    let bench_time = bench_start.elapsed();

    if profile_mode {
        println!();
        println!("Profiled {} query/queries in {}.", queries.len(), format_duration(bench_time));
        bench_setup::report_drift(calibration);
        // Same rule as the summary path below: a short or complex read that
        // returned nothing did not measure a traversal, and a profile of it is
        // a profile of an empty plan. Exiting 0 here is how `--query IS7
        // --profile` reported success against a postId with no replies.
        if errors > 0 || empty_reads > 0 {
            std::process::exit(1);
        }
        return Ok(());
    }


    // ========================================================================
    // Summary
    // ========================================================================
    // The series, when asked for. Ordered as executed, so a slow first run —
    // a warm-up artefact — is visible rather than inferred from where the
    // median sits between min and max. Those two want opposite fixes and
    // min/median/max cannot tell them apart (#736).
    if print_runs {
        println!();
        println!("Per-run timings, in execution order:");
        for r in &all_results {
            if r.series.is_empty() {
                continue;
            }
            let spread = if r.min.as_secs_f64() > 0.0 {
                r.max.as_secs_f64() / r.min.as_secs_f64()
            } else {
                1.0
            };
            let runs: Vec<String> = r.series.iter().map(|d| format_ms(*d)).collect();
            // `runs` first, deliberately. `ch_bench_ldbc.py` and
            // `analyse_noise.py` both scrape the results table with
            //   ^\s*(?:Running\s+\w+\.\.\.)?(I[SC]\d+)\s+.+?\s+(\d+)\s+…
            // and a line beginning `  IS3   …` is one format change away from
            // being ingested as a result row. A leading word that is not
            // `Running` and not a query id cannot match at all.
            let mark = if first_run_slowest(&r.series) { "  <- run 1 slowest" } else { "" };
            println!("  runs {:<6} spread {:>5.2}x  {}{}", r.id, spread, runs.join(" "), mark);
        }
    }

    println!();
    println!("Summary: {}/{} passed, {} empty, {} errors (total benchmark time: {})",
        passed, queries.len(), empty_reads, errors, format_duration(bench_time));
    // Starts with a word that is neither `Running` nor a query id, so the
    // result-row regex in `ch_bench_ldbc.py` / `analyse_noise.py` cannot match it.
    if multi_run > 0 {
        println!(
            "Cold first run: {}/{} queries had run 1 as their slowest ({} warm-up){}",
            cold_first,
            multi_run,
            effective_warmup,
            if cold_first * 2 > multi_run {
                " -- max and max/min spread are dominated by warm-up, not variance; \
re-run with --warmup 3 before reading spread (#752)"
            } else {
                ""
            }
        );
    }
    if empty_reads > 0 {
        println!();
        println!("WARNING: {empty_reads} read(s) returned 0 rows. LDBC reads return rows by");
        println!("         construction when their parameters resolve, so this almost certainly");
        println!("         means the substitution parameters do not match this dataset -- ids");
        println!("         are assigned per `datagen` run and are not portable between extracts.");
        println!("         Timings above are therefore not measuring traversal. Supply matching");
        println!("         parameters with --params-file <json>.");
    }

    // Cache stats
    let stats = client.cache_stats();
    println!("AST cache: {} hits, {} misses", stats.hits(), stats.misses());

    bench_setup::report_drift(calibration);

    // Any empty read is a configuration failure, not a pass. A run with 17 of 21 reads
    // returning nothing measured nothing, and exiting 0 on it is how "21/21 passed in 32 ms"
    // came to look like a result (#449).
    if errors > 0 || empty_reads > 0 {
        std::process::exit(1);
    }

    Ok(())
}

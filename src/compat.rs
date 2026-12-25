//! Which of a corpus of queries this engine accepts, and why not (INT-11).
//!
//! `docs/CYPHER-COMPATIBILITY.md` answers "which features exist". A user
//! deciding whether to migrate is asking something else: will *my* queries
//! run. A matrix of 78 supported features says nothing about the twelve
//! queries in their application that use the two that are missing.
//!
//! The logic lives here rather than in `examples/compatibility_report.rs` so
//! the report and the test that pins it cannot drift apart — two copies of a
//! classifier is how a report starts disagreeing with the suite that checks it.
//!
//! # What "accepted" means
//!
//! The query parses and a plan can be built for it. That is a statement about
//! the language, not about the data and not about the answer: an accepted
//! query can still return the wrong rows, and nothing here would know.
//!
//! Planning runs against whatever store the caller passes, so a refusal that
//! depends on the schema — a declared index, a registered procedure — belongs
//! to that store rather than to the engine. Pass the real one when there is
//! one.

use crate::graph::GraphStore;

/// One query's verdict.
#[derive(Debug, Clone, PartialEq)]
pub struct Verdict {
    /// The query, as written.
    pub query: String,
    /// `None` when the query was accepted.
    pub refusal: Option<Refusal>,
}

impl Verdict {
    /// Was the query accepted?
    pub fn accepted(&self) -> bool {
        self.refusal.is_none()
    }
}

/// Why a query was refused.
#[derive(Debug, Clone, PartialEq)]
pub struct Refusal {
    /// The engine's error code, e.g. `Samyama.ClientError.Statement.SyntaxError`.
    pub code: String,
    /// The part of the message a reader can act on.
    pub detail: String,
}

impl Refusal {
    /// The last segment of the code, for a table that has to fit on a line.
    pub fn short_code(&self) -> &str {
        self.code.rsplit('.').next().unwrap_or(&self.code)
    }

    /// A grouping key: the detail with quoted specifics removed.
    ///
    /// `Unknown function 'foo'` and `Unknown function 'bar'` are one cause with
    /// two instances, not two causes. Without this the commonest problem in a
    /// corpus reads as hundreds of singletons, and the report is a list rather
    /// than a plan.
    pub fn cause(&self) -> String {
        let mut out = String::new();
        let mut in_quote = false;
        for c in self.detail.chars() {
            match c {
                '\'' | '"' | '`' => {
                    if !in_quote {
                        out.push_str("'…'");
                    }
                    in_quote = !in_quote;
                }
                _ if in_quote => {}
                _ => out.push(c),
            }
        }
        out.split(" -->").next().unwrap_or(&out).trim().to_string()
    }
}

/// Judge one query without executing it.
pub fn judge(query: &str, store: &GraphStore) -> Verdict {
    let refusal = match crate::query::parse_query(query) {
        Err(e) => Some(refusal_from(&e.to_string())),
        Ok(parsed) => {
            let planner = crate::query::executor::planner::QueryPlanner::new();
            match planner.plan(&parsed, store) {
                Ok(_) => None,
                Err(e) => Some(refusal_from(&e.to_string())),
            }
        }
    };
    Verdict {
        query: query.to_string(),
        refusal,
    }
}

/// Judge a whole corpus.
pub fn judge_all(queries: &[String], store: &GraphStore) -> Vec<Verdict> {
    queries.iter().map(|q| judge(q, store)).collect()
}

/// Judge one SQL/PGQ query against `store` without executing it (`ADR-044`, `#2384`).
pub fn judge_sql(query: &str, store: &GraphStore) -> Verdict {
    let engine = crate::sql::SqlEngine::new();
    let refusal = match engine.parse_and_bind(query, store) {
        Ok(_) => None,
        Err(e) => Some(refusal_from(&e.to_string())),
    };
    Verdict {
        query: query.to_string(),
        refusal,
    }
}

/// Judge a whole corpus of SQL/PGQ queries (`ADR-044`, `#2384`).
pub fn judge_all_sql(queries: &[String], store: &GraphStore) -> Vec<Verdict> {
    queries.iter().map(|q| judge_sql(q, store)).collect()
}

/// Support classification for a construct in the documented `SQL/PGQ`-style subset (`ADR-044`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlConstructStatus {
    /// Supported in the read-only `src/sql/` frontend.
    Supported,
    /// Deterministically refused because `src/sql/` is strictly read-only.
    RefusedReadOnly,
    /// Deterministically refused as outside the documented `ADR-044` analytical subset.
    RefusedOutOfScope,
}

/// Entry in Samyama's published `SQL/PGQ` construct support matrix (`#2384`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqlConstructSupport {
    pub construct: &'static str,
    pub category: &'static str,
    pub status: SqlConstructStatus,
    /// Error code emitted when `status != Supported` (`None` when supported).
    pub error_code: Option<&'static str>,
}

const SQL_PGQ_MATRIX: &[SqlConstructSupport] = &[
    SqlConstructSupport {
        construct: "FROM GRAPH_TABLE (<graph> MATCH ... [WHERE ...] COLUMNS (...))",
        category: "SQL/PGQ Pattern Matching",
        status: SqlConstructStatus::Supported,
        error_code: None,
    },
    SqlConstructSupport {
        construct: "GPML Path Modes (WALK, TRAIL, ACYCLIC, SIMPLE) & Selectors (ALL, ANY, ALL SHORTEST, ANY SHORTEST)",
        category: "SQL/PGQ Pattern Matching",
        status: SqlConstructStatus::Supported,
        error_code: None,
    },
    SqlConstructSupport {
        construct: "Virtual Node-Label Views (_node_id + ColumnStore properties)",
        category: "Virtual Views",
        status: SqlConstructStatus::Supported,
        error_code: None,
    },
    SqlConstructSupport {
        construct: "Virtual Edge-Type Views (_edge_id, _src_id, _dst_id + edge properties)",
        category: "Virtual Views",
        status: SqlConstructStatus::Supported,
        error_code: None,
    },
    SqlConstructSupport {
        construct: "INFORMATION_SCHEMA.TABLES & INFORMATION_SCHEMA.COLUMNS",
        category: "Catalog Introspection",
        status: SqlConstructStatus::Supported,
        error_code: None,
    },
    SqlConstructSupport {
        construct: "SELECT [DISTINCT], CASE WHEN, COALESCE, NULLIF, CAST, EXTRACT",
        category: "Relational Projection",
        status: SqlConstructStatus::Supported,
        error_code: None,
    },
    SqlConstructSupport {
        construct: "INNER / LEFT OUTER / RIGHT OUTER / FULL OUTER / CROSS JOIN (ON / USING)",
        category: "Relational Joins",
        status: SqlConstructStatus::Supported,
        error_code: None,
    },
    SqlConstructSupport {
        construct: "WHERE [NOT] EXISTS (...), [NOT] IN (...), [NOT] BETWEEN, LIKE / ILIKE, IS [NOT] NULL",
        category: "Predicates & 3VL",
        status: SqlConstructStatus::Supported,
        error_code: None,
    },
    SqlConstructSupport {
        construct: "GROUP BY, HAVING, COUNT/SUM/AVG/MIN/MAX/ARRAY_AGG/STRING_AGG, FILTER (WHERE ...)",
        category: "Aggregation (ADR-017 Guarded)",
        status: SqlConstructStatus::Supported,
        error_code: None,
    },
    SqlConstructSupport {
        construct: "Window Functions (ROW_NUMBER, RANK, DENSE_RANK, SUM/AVG/COUNT OVER (PARTITION BY ... ORDER BY ...))",
        category: "Analytical Windows",
        status: SqlConstructStatus::Supported,
        error_code: None,
    },
    SqlConstructSupport {
        construct: "Non-Recursive WITH CTEs, UNION [ALL], INTERSECT, EXCEPT, ORDER BY [NULLS FIRST|LAST], LIMIT, OFFSET, EXPLAIN",
        category: "Query Composition",
        status: SqlConstructStatus::Supported,
        error_code: None,
    },
    SqlConstructSupport {
        construct: "SQL DDL (CREATE, ALTER, DROP, TRUNCATE, RENAME, GRANT, REVOKE)",
        category: "Anti-Scope (Read-Only)",
        status: SqlConstructStatus::RefusedReadOnly,
        error_code: Some(crate::query::error_code::WRITE_IN_READ),
    },
    SqlConstructSupport {
        construct: "SQL DML & Session Mutations (INSERT, UPDATE, DELETE, MERGE, COPY, SET, CALL, BEGIN, COMMIT, ROLLBACK)",
        category: "Anti-Scope (Read-Only)",
        status: SqlConstructStatus::RefusedReadOnly,
        error_code: Some(crate::query::error_code::WRITE_IN_READ),
    },
    SqlConstructSupport {
        construct: "WITH RECURSIVE, NATURAL JOIN, EXPLAIN ANALYZE, SHOW / DESCRIBE",
        category: "Out-of-Scope SQL Extensions",
        status: SqlConstructStatus::RefusedOutOfScope,
        error_code: Some(crate::query::error_code::UNSUPPORTED),
    },
    SqlConstructSupport {
        construct: "Unbounded WALK in GRAPH_TABLE without ANY / ANY SHORTEST (#1648)",
        category: "Cycle Safety",
        status: SqlConstructStatus::RefusedOutOfScope,
        error_code: Some(crate::query::error_code::INVALID_PATTERN),
    },
];

/// Return the published `SQL/PGQ` construct support and refusal matrix (`ADR-044`, `#2384`).
pub fn sql_pgq_support_matrix() -> &'static [SqlConstructSupport] {
    SQL_PGQ_MATRIX
}

fn refusal_from(message: &str) -> Refusal {
    let code = message
        .strip_prefix('[')
        .and_then(|r| r.split_once(']'))
        .map(|(code, _)| code.to_string())
        .unwrap_or_else(|| "Unclassified".to_string());
    Refusal {
        code,
        detail: actionable(message),
    }
}

/// The part of an error a reader can act on.
///
/// A parse failure's first line is "Parse error:" and a position; the line that
/// says what was wanted is further down. Grouping on the first line put every
/// syntax error in a corpus into one bucket called "Parse error", and
/// `expected label` and `expected expression` are different migration problems.
fn actionable(message: &str) -> String {
    if let Some(expected) = message
        .lines()
        .map(str::trim)
        .find(|l| l.starts_with("= expected"))
    {
        return format!("Parse error: {}", expected.trim_start_matches("= "));
    }
    let head = message.lines().next().unwrap_or("");
    head.split_once("] ")
        .map(|(_, rest)| rest.to_string())
        .unwrap_or_else(|| head.to_string())
}

/// Split a corpus file into queries.
///
/// Separated by a `;` at the end of a line, a line containing only `;`, or a
/// blank line. A line starting with `//`, `#` or `--` is a comment.
pub fn split_queries(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("//") || trimmed.starts_with('#') || trimmed.starts_with("--") {
            continue;
        }
        if trimmed == ";" || trimmed.is_empty() {
            push(&mut out, &mut current);
            continue;
        }
        if let Some(head) = trimmed.strip_suffix(';') {
            current.push_str(head);
            current.push(' ');
            push(&mut out, &mut current);
            continue;
        }
        current.push_str(trimmed);
        current.push(' ');
    }
    push(&mut out, &mut current);
    out
}

fn push(out: &mut Vec<String>, current: &mut String) {
    let q = current.trim();
    if !q.is_empty() {
        out.push(q.to_string());
    }
    current.clear();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_query_that_parses_and_plans_is_accepted() {
        let store = GraphStore::new();
        assert!(judge("MATCH (p:Person) RETURN p.name", &store).accepted());
    }

    #[test]
    fn a_syntax_error_carries_what_was_expected() {
        let store = GraphStore::new();
        let v = judge("MATCH (p:Person RETURN p", &store);
        let r = v.refusal.expect("must be refused");
        assert!(r.code.contains("SyntaxError"), "{r:?}");
        assert!(
            r.detail.contains("expected"),
            "the detail must say what was wanted, not just that parsing failed: {r:?}"
        );
    }

    #[test]
    fn two_unknown_functions_are_one_cause() {
        // The grouping this exists for. Without it a corpus using ten APOC
        // functions reports ten problems instead of one.
        let a = Refusal { code: "X".into(), detail: "Unknown function 'foo'".into() };
        let b = Refusal { code: "X".into(), detail: "Unknown function 'bar'".into() };
        assert_eq!(a.cause(), b.cause());
        assert!(a.cause().contains("Unknown function"), "{}", a.cause());
    }

    #[test]
    fn the_splitter_handles_the_shapes_a_corpus_comes_in() {
        let text = "// a comment\nMATCH (n) RETURN n;\n\nCREATE (:N)\n;\n# another\nRETURN 1;\n";
        assert_eq!(
            split_queries(text),
            vec![
                "MATCH (n) RETURN n".to_string(),
                "CREATE (:N)".to_string(),
                "RETURN 1".to_string()
            ]
        );
    }

    #[test]
    fn a_multi_line_query_stays_one_query() {
        let text = "MATCH (n:Person)\nWHERE n.age > 30\nRETURN n;\n";
        let qs = split_queries(text);
        assert_eq!(qs.len(), 1, "{qs:?}");
        assert!(qs[0].contains("WHERE"), "{qs:?}");
    }

    #[test]
    fn short_code_is_the_last_segment() {
        let r = Refusal { code: "Samyama.ClientError.Statement.SyntaxError".into(), detail: String::new() };
        assert_eq!(r.short_code(), "SyntaxError");
        let bare = Refusal { code: "Unclassified".into(), detail: String::new() };
        assert_eq!(bare.short_code(), "Unclassified");
    }

    #[test]
    fn cause_drops_quoted_specifics_and_trailing_position() {
        let r = Refusal {
            code: "X".into(),
            detail: "Unknown property \"a b\" on `N` --> 1:5".into(),
        };
        assert_eq!(r.cause(), "Unknown property '…' on '…'");
    }

    #[test]
    fn refusal_code_comes_from_a_bracketed_prefix_or_is_unclassified() {
        let r = refusal_from("[Samyama.X.Y] something broke\nsecond line");
        assert_eq!(r.code, "Samyama.X.Y");
        assert_eq!(r.detail, "something broke");
        let u = refusal_from("plain failure\nmore");
        assert_eq!(u.code, "Unclassified");
        assert_eq!(u.detail, "plain failure");
        let p = refusal_from("[C] Parse error\n  --> 1:1\n   = expected label");
        assert_eq!(p.detail, "Parse error: expected label");
        assert_eq!(actionable(""), "");
    }

    #[test]
    fn a_query_that_parses_but_cannot_be_planned_is_refused() {
        let store = GraphStore::new();
        let q = "MATCH (n) CALL { WITH m MATCH (x) RETURN x } RETURN n";
        assert!(crate::query::parse_query(q).is_ok(), "the premise: this parses");
        let r = judge(q, &store).refusal.expect("an import of an unbound name cannot be planned");
        assert!(r.detail.contains("is not defined before the subquery"), "{r:?}");
    }

    #[test]
    fn judge_all_keeps_order_and_query_text() {
        let store = GraphStore::new();
        let qs = vec!["RETURN 1".to_string(), "RETURN (".to_string()];
        let vs = judge_all(&qs, &store);
        assert_eq!(vs.len(), 2);
        assert_eq!(vs[0].query, "RETURN 1");
        assert!(vs[0].accepted());
        assert!(!vs[1].accepted());
        assert!(judge_all(&[], &store).is_empty());
    }

    #[test]
    fn splitter_handles_dash_comments_and_trailing_text() {
        assert_eq!(split_queries("-- c\nRETURN 1\nRETURN 2"), vec!["RETURN 1 RETURN 2".to_string()]);
        assert!(split_queries("\n;\n\n").is_empty());
    }
}

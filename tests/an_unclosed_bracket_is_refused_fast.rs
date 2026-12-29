//! An unclosed bracket is refused in one pass, not discovered by backtracking (#2626).
//!
//! The `cypher` fuzz target timed out (libFuzzer, >10 s) on a **114-byte** input
//! of twelve unclosed `[` (a thirteenth follows `//`, so it is in a comment):
//!
//! ```text
//! UNWIND [VVV[V^VVV[D1. VVIN [VVV[V[VVV[V^VVVV^V[D1. ...
//! ```
//!
//! The nesting-depth guard (#1475) did not catch it and was never meant to:
//! twelve is well inside the limit of 32. The cost was not stack depth but
//! pest backtracking over every way each unterminated list or subscript might
//! have continued, and `parse_query_checked` then parses a second time through
//! `parse_clause_pipeline` when the first attempt fails, paying it twice.
//!
//! Because the fuzz corpus is random, this failed unrelated pull requests at
//! random (#2404, #2416) — and unbounded parse time on short input is a
//! denial-of-service surface for any endpoint that parses user Cypher.
//!
//! Outside string literals and comments, an unclosed bracket cannot parse
//! whatever follows it, so the imbalance is decided in one O(n) pass.

use std::time::{Duration, Instant};

use samyama::query::parser::parse_query;

/// The exact fuzz input, as recovered from the `fuzz-crashes` artifact of
/// run 50609198991: thirteen `[`, twelve of them before the `//` that turns the
/// rest of the line into a comment, and no `]`.
const FUZZ_TIMEOUT_INPUT: &str = "UNWIND [VVV[V^VVV[D1. VVIN [VVV[V[VVV[V^VVVV^V[D1. \
                                  VVVVVVV^VVV[VVVVVVVVVVVVVVV^V[D1. VVVVVVVV[V^VVV[D1VVV///VVV[VV";

/// The two original #2626 reproductions. Keep the exact bytes in
/// `fuzz/regressions/cypher/` as well so the fuzz target retains both cases.
const ISSUE_TIMEOUT_INPUTS: &[&str] = &[
    "UNWIND IND [WINDNNWIND [WINDND [WND [D [WND[WINDNNWIND [WINDND [WND [D [WND [N",
    "UnWIND [WIND  [WIND [MA[ND [WIND  [WIND [MA[M[MATCH (1[MA[M[MATCH (1,UNWInM[MATCH (1[MA[M[MATCH (1,UNWIn:ND",
];

/// A balanced query of about the same length, parsed in the same process as
/// the yardstick. The repository asserts ratios, not wall-clock bounds
/// (CLAUDE.md): an absolute budget encodes the machine and the build profile.
const BALANCED_BASELINE: &str = "UNWIND [1, 2, 3, 4, 5, 6, 7, 8, 9, 10] AS x \
                                 WITH x WHERE x > 2 RETURN [y IN [x, x + 1] | y * 2] AS v";

/// Refusing the fuzz input may cost at most this multiple of parsing the
/// balanced query. The scan is one pass and refuses before the grammar runs, so
/// it is far cheaper than a full parse; the backtracking it replaces was over
/// 10 s, thousands of times the baseline. Generous enough that scheduling noise
/// on a loaded runner cannot reach it.
const MAX_RATIO: u32 = 10;

/// The fastest of a few runs: the minimum is the measurement least disturbed
/// by whatever else the runner is doing.
fn fastest(mut f: impl FnMut()) -> Duration {
    (0..5)
        .map(|_| {
            let t = Instant::now();
            f();
            t.elapsed()
        })
        .min()
        .unwrap()
}

#[test]
fn the_fuzz_timeout_input_is_refused_before_the_grammar_runs() {
    let err = parse_query(FUZZ_TIMEOUT_INPUT).expect_err("twelve unclosed '[' is not a query");
    // Twelve, not thirteen: the last `[` follows `//`, which the grammar reads
    // as a comment, and so does the scan. Only the pre-scan words its refusal
    // this way; a grammar error names the
    // position and the rules it expected. So this alone shows pest never ran.
    assert!(
        err.to_string().contains("12 brackets open"),
        "refused by the scan, not by the grammar: {err}"
    );

    parse_query(BALANCED_BASELINE).expect("the baseline is a valid query");
    let baseline = fastest(|| {
        parse_query(BALANCED_BASELINE).unwrap();
    });
    let refused = fastest(|| {
        parse_query(FUZZ_TIMEOUT_INPUT).unwrap_err();
    });
    assert!(
        refused <= baseline * MAX_RATIO,
        "refusing the fuzz input took {refused:?}, over {MAX_RATIO}x the {baseline:?} \
         a balanced query of the same length takes -- the backtracking is back"
    );
}

#[test]
fn both_issue_inputs_are_refused_faster_than_a_balanced_query() {
    parse_query(BALANCED_BASELINE).expect("the baseline is a valid query");
    let baseline = fastest(|| {
        parse_query(BALANCED_BASELINE).unwrap();
    });
    for input in ISSUE_TIMEOUT_INPUTS {
        let err = parse_query(input).expect_err("the issue's fuzz input is unbalanced");
        assert!(
            err.to_string().contains("bracket") && err.to_string().contains("open"),
            "the input must be refused by the pre-scan: {err}"
        );
        let refused = fastest(|| {
            parse_query(input).unwrap_err();
        });
        assert!(
            refused <= baseline * MAX_RATIO,
            "refusing a #2626 input took {refused:?}, over {MAX_RATIO}x the {baseline:?} baseline"
        );
    }
}

#[test]
fn an_unclosed_bracket_is_refused_whatever_the_kind() {
    for q in [
        "UNWIND [1, 2 RETURN 1",
        "RETURN (1",
        "RETURN {a: 1",
        "MATCH (n) RETURN n.p[0",
    ] {
        let err = parse_query(q).expect_err("an unclosed bracket is not a query");
        assert!(
            err.to_string().contains("bracket"),
            "the refusal should name the brackets for {q}: {err}"
        );
    }
}

#[test]
fn the_refusal_counts_the_brackets_it_left_open() {
    let err = parse_query("UNWIND [[[1 RETURN 1").expect_err("three unclosed '[' is not a query");
    let message = err.to_string();
    assert!(
        message.contains("3 brackets open"),
        "the count belongs in the message: {message}"
    );
}

/// One open bracket reads as singular. A message that says "1 brackets" is the
/// kind of thing a user quotes back at you.
#[test]
fn a_single_open_bracket_reads_as_one() {
    let err = parse_query("RETURN [1").expect_err("one unclosed '[' is not a query");
    let message = err.to_string();
    assert!(
        message.contains("1 bracket open"),
        "singular, not '1 brackets': {message}"
    );
}

/// The scan skips strings and comments, so brackets that are data or notes do
/// not make a balanced query look unbalanced. This is the regression that a
/// naive balance check would introduce.
#[test]
fn brackets_inside_strings_and_comments_are_not_counted() {
    for q in [
        "RETURN '[[[' AS s",
        "RETURN \"((((\" AS s",
        "// TODO: handle [x\nRETURN 1",
        "/* a [ left open in a block comment */ RETURN 1",
        "RETURN 1 // trailing [ comment",
        "MATCH (n) WHERE n.name = '{' RETURN n",
    ] {
        assert!(
            parse_query(q).is_ok(),
            "{q} is a valid query -- its brackets are data or a comment"
        );
    }
}

/// The ordinary shapes still parse: this guard must not cost the language
/// anything it had.
#[test]
fn balanced_queries_still_parse() {
    for q in [
        "UNWIND [1, 2, 3] AS x RETURN x",
        "MATCH (a)-[r:KNOWS]->(b) RETURN a, r, b",
        "RETURN {a: 1, b: [2, 3]} AS m",
        "MATCH (n) RETURN n.list[0] AS first",
        "RETURN ((1 + 2) * 3) AS v",
    ] {
        assert!(parse_query(q).is_ok(), "{q} should parse");
    }
}

/// The refusal says which bracket to close and where it was opened -- the
/// innermost one, since that is the closer the grammar was waiting for.
#[test]
fn the_refusal_names_the_bracket_and_where_it_was_opened() {
    let err = parse_query("MATCH (p:Person RETURN p").expect_err("one '(' left open");
    let message = err.to_string();
    assert!(
        message.contains("expected ')' to close the '(' at line 1, column 7"),
        "{message}"
    );

    let err =
        parse_query("MATCH (n)\nWITH [1, {a: 2\nRETURN n").expect_err("'[' and '{' left open");
    let message = err.to_string();
    assert!(
        message.contains("2 brackets open: expected '}' to close the '{' at line 2, column 10"),
        "{message}"
    );
}

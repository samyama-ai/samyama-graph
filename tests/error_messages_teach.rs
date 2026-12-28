//! Error messages that teach (DX-06, #2270): a code, a span, a cause and a
//! suggested repair, on the top 50 error classes.
//!
//! The classes are in `tests/fixtures/error_classes.json`, one list for this
//! test and for anything else that wants to probe the same faults. DX-06's H1
//! asks for "the top 50 error classes", and there is no error telemetry to say
//! which those are, so the list is built from sources outside this engine
//! rather than from the errors it already produces -- a list taken from our
//! own error variants would report full coverage of whatever we already do:
//!
//! - **CH-ERR**: the 17 fault classes the benchmarks harness probes
//!   (`harness/suites/ch_err.py`), with the same queries;
//! - **openCypher TCK**: every error detail the TCK expects that CH-ERR does
//!   not already cover, most-tested first -- the language's own catalogue of
//!   what a user can get wrong;
//! - **common mistake**: three habits from SQL and elsewhere.
//!
//! Each class carries the query the user meant as well as the broken one.
//! The intended query has to run: a class whose control fails is a defect in
//! the list, not in the engine, the same rule CH-ERR applies.
//!
//! The four parts are checked the way CH-ERR checks them, so this test and
//! the scorecard cannot disagree about what "carries a repair" means:
//!
//! - **code**: `[Samyama.…]`;
//! - **span**: a `--> line:column` pointer;
//! - **cause**: at least 30 characters of explanation before the span, with
//!   the code removed -- not just a restated fault name;
//! - **repair**: the message tells the reader what to write instead.
//!
//! CH-ERR's three traps (`backslash_escape_in_a_single_quoted_string`,
//! `call_yield_followed_by_with`, `date_component_by_index`) are not here:
//! all three now run, and a query that runs needs no error message.

use samyama::graph::GraphStore;
use samyama::query::QueryEngine;

/// The list, parsed once per test.
struct Class {
    name: String,
    source: String,
    broken: String,
    intended: String,
}

fn classes() -> (String, Vec<Class>) {
    let doc: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/error_classes.json")).expect("valid JSON");
    let text = |v: &serde_json::Value, k: &str| -> String {
        v[k].as_str().unwrap_or_else(|| panic!("`{k}` in {v}")).to_string()
    };
    let list = doc["classes"]
        .as_array()
        .expect("a `classes` array")
        .iter()
        .map(|c| Class {
            name: text(c, "class"),
            source: text(c, "source"),
            broken: text(c, "broken"),
            intended: text(c, "intended"),
        })
        .collect();
    (text(&doc, "fixture"), list)
}

/// Classes that do not carry all four yet, and which part they lack. A class
/// that gains it fails the test until it is moved off this list.
const KNOWN_GAPS: &[(&str, &str)] = &[];

/// The same words `CH-ERR` looks for.
const REPAIR_MARKERS: &[&str] = &[
    "did you mean",
    "try ",
    "use ",
    "instead",
    "expected ",
    "project ",
    "suggestion",
    "rewrite",
    "replace ",
    " in a with",
];

fn fixture() -> GraphStore {
    let mut store = GraphStore::new();
    QueryEngine::new()
        .execute_mut(&classes().0, &mut store, "default")
        .expect("fixture");
    store
}

fn parts(message: &str) -> Vec<(&'static str, bool)> {
    let code_end = message
        .starts_with("[Samyama.")
        .then(|| message.find(']'))
        .flatten();
    let without_code = code_end.map_or(message, |i| &message[i + 1..]);
    let cause = without_code
        .split("-->")
        .next()
        .unwrap_or("")
        .trim_matches(|c: char| c == ' ' || c == '\n' || c == ':');
    let lower = message.to_lowercase();
    vec![
        ("code", code_end.is_some()),
        // Parser-level unclosed-bracket refusals name the exact opening
        // bracket as a line/column instead of rendering pest's full diagram.
        ("span", message.contains("--> ") || message.contains(" at line ")),
        ("cause", cause.chars().count() >= 30),
        ("repair", REPAIR_MARKERS.iter().any(|m| lower.contains(m))),
    ]
}

#[test]
fn the_list_holds_at_least_50_classes_each_named_once_with_its_source() {
    let (_, list) = classes();
    assert!(list.len() >= 50, "DX-06's H1 is the top 50; the list has {}", list.len());
    let mut names: Vec<&str> = list.iter().map(|c| c.name.as_str()).collect();
    names.sort_unstable();
    let before = names.len();
    names.dedup();
    assert_eq!(names.len(), before, "a class is listed twice");
    for c in &list {
        assert!(
            ["CH-ERR", "openCypher TCK", "common mistake"].contains(&c.source.as_str()),
            "{}: unknown source `{}`",
            c.name,
            c.source
        );
    }
    // CH-ERR's 17 are all here, so the harness and this test measure the
    // same classes at least.
    assert_eq!(list.iter().filter(|c| c.source == "CH-ERR").count(), 17);
}

#[test]
fn the_query_the_user_meant_runs_for_every_class() {
    let engine = QueryEngine::new();
    let failures: Vec<String> = classes()
        .1
        .iter()
        .filter_map(|c| {
            let mut store = fixture();
            engine
                .execute_mut(&c.intended, &mut store, "default")
                .err()
                .map(|e| format!("{}: `{}` failed: {e}", c.name, c.intended))
        })
        .collect();
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[test]
fn every_fault_class_carries_a_code_span_cause_and_repair() {
    let engine = QueryEngine::new();
    let mut failures = Vec::new();
    for c in classes().1 {
        let mut store = fixture();
        let message = match engine.execute_mut(&c.broken, &mut store, "default") {
            Ok(_) => {
                failures.push(format!("{}: `{}` ran; it should be refused", c.name, c.broken));
                continue;
            }
            Err(e) => e.to_string(),
        };
        let missing: Vec<&str> = parts(&message)
            .into_iter()
            .filter(|(_, ok)| !ok)
            .map(|(name, _)| name)
            .collect();
        let expected: Vec<&str> = KNOWN_GAPS
            .iter()
            .filter(|(k, _)| *k == c.name)
            .map(|(_, part)| *part)
            .collect();
        if missing != expected {
            failures.push(format!(
                "{}: missing {missing:?}, expected {expected:?}\n{message}\n",
                c.name
            ));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[test]
fn an_unknown_function_lists_the_real_ones_with_its_initial_or_none() {
    let engine = QueryEngine::new();
    let err = engine.execute("RETURN nosuchfn(1)", &fixture()).unwrap_err().to_string();
    assert!(err.contains("`nodes()`"), "{err}");
    // A function some others share an initial with gets them all, up to a
    // dozen, and every one is a function that runs.
    let err = engine.execute("RETURN taxicab(1)", &fixture()).unwrap_err().to_string();
    assert!(err.contains("start with `t` are"), "{err}");
    assert!(err.contains("`tail()`"), "{err}");
    // An initial no function has: the spelling advice alone, not an
    // invented list.
    let err = engine.execute("RETURN qqq(1)", &fixture()).unwrap_err().to_string();
    assert!(err.contains("Check its spelling"), "{err}");
    assert!(!err.contains("start with"), "{err}");
    assert!(!err.contains("Did you mean"), "{err}");
}

#[test]
fn a_schema_procedure_given_an_argument_refuses_it() {
    // It used to drop the argument and return every label, which looks like
    // a filtered answer and is not one.
    for name in ["db.labels", "db.relationshipTypes", "db.propertyKeys"] {
        let err = QueryEngine::new()
            .execute(&format!("CALL {name}('P')"), &fixture())
            .unwrap_err()
            .to_string();
        assert!(err.contains(&format!("`{name}` takes no arguments")), "{err}");
    }
    assert!(QueryEngine::new().execute("CALL db.labels()", &fixture()).is_ok());
}

#[test]
fn a_nested_aggregate_is_named_as_one_not_as_an_unknown_function() {
    let err = QueryEngine::new()
        .execute("MATCH (n:P) RETURN sum(count(n)) AS c", &fixture())
        .unwrap_err()
        .to_string();
    assert!(err.contains("NestedAggregation: `sum` has another aggregate, count()"), "{err}");
    assert!(!err.contains("Unknown function"), "{err}");
}

#[test]
fn a_parse_error_states_its_cause_before_the_diagram() {
    let err = QueryEngine::new()
        .execute("MATCH (n:) RETURN n.name", &fixture())
        .unwrap_err()
        .to_string();
    let first = err.lines().next().unwrap_or("");
    assert!(
        first.ends_with("Parse error: expected label at line 1, column 10."),
        "{err}"
    );
    assert!(err.contains("--> 1:10"), "the diagram still follows: {err}");
    assert!(err.contains("= expected label"), "and its last line: {err}");
}

#[test]
fn a_string_index_from_a_variable_is_named_without_a_span() {
    // The value is not in the query text, so there is nothing to point at;
    // a caret on some other `'alice'` would be a guess.
    let err = QueryEngine::new()
        .execute(
            "MATCH (n:P) WITH n.name AS s RETURN [1, 2][s] AS x",
            &fixture(),
        )
        .unwrap_err()
        .to_string();
    assert!(err.contains("not String (`'alice'`)"), "{err}");
    assert!(!err.contains("-->"), "{err}");
}

#[test]
fn an_unclosed_list_is_refused_before_pest_builds_its_alternatives() {
    // The fast pre-scan should report the missing closer directly instead of
    // making pest backtrack and build a long alternatives list.
    let err = QueryEngine::new()
        .execute("RETURN [1, 2", &fixture())
        .unwrap_err()
        .to_string();
    let first = err.lines().next().unwrap_or("");
    assert!(
        first.ends_with("query leaves 1 bracket open: expected ']' to close the '[' at line 1, column 8"),
        "{err}"
    );
    assert!(!err.contains("= expected"), "pest's alternatives should not be built: {err}");
}

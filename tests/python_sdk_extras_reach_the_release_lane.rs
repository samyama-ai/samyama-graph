//! Every declared Python SDK extra is installed where the release lane tests the
//! wheel (#1285).
//!
//! `sdk/python` has two test lanes with two separate dependency lists, and they
//! are not symmetric:
//!
//! - the pull-request lane (`ci.yml`, step `python -- install test dependencies`)
//!   installs its packages **by name** and runs a **named list** of suites;
//! - the release lane (`publish-pypi.yml`, step `Test the built wheel`) installs
//!   the built wheel and runs `pytest tests/`, a **directory glob** that collects
//!   every suite in the directory.
//!
//! So the release lane always runs at least as many suites as the PR lane, with
//! fewer packages available. A suite whose imports are satisfied on a pull
//! request can therefore fail at collection on a tag, which withholds the whole
//! wheel matrix: `publish` uploads the sdist alone and `matrix-complete` turns
//! the run red, after the tag exists.
//!
//! That is not hypothetical. `samyama_integrations.langchain` and `.llamaindex`
//! re-raise `ImportError` when their backing package is absent. `ci.yml` was
//! updated for them and `publish-pypi.yml` was not, so v1.21.0 published an
//! sdist and no wheels, and the same shape cost v1.17.0, v1.18.0 and v1.19.0
//! their wheels before it.
//!
//! Adding a package to one lane is easy to remember; adding it to the other is
//! what nobody does. This asserts the release lane covers every extra, in the
//! manner of `tests/ci_gate_enumeration.rs`.

/// Extras deliberately absent from the release lane's install, each with its reason.
///
/// Keep this list short, and prefer installing the extra to excusing it: an entry
/// here means the suites that need it are collected on a tag without it.
const NOT_IN_THE_RELEASE_LANE: &[(&str, &str)] = &[
    (
        "mcp-legacy",
        "the deprecated Python MCP server (#2523); its suites importorskip fastmcp \
         rather than re-raising, so collection succeeds without it",
    ),
    (
        "torch",
        "samyama_torch imports torch inside the functions that need it, so \
         `from samyama_torch import GraphDataset` collects without it; \
         test_torch_dataset.py importorskips numpy at module level and torch in \
         each of the four tests that take a training step. Installing it would \
         pull gigabytes onto all five wheel platforms to skip the same tests",
    ),
    (
        "hf",
        "samyama_hf raises only inside _datasets(), and test_hf_loader.py \
         importorskips `datasets` at module level, so the whole suite skips \
         rather than failing collection",
    ),
];

fn repo_path(rel: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(rel)
}

fn read(rel: &str) -> String {
    let path = repo_path(rel);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// The keys of `[project.optional-dependencies]` in `sdk/python/pyproject.toml`.
///
/// Read as text rather than parsed: this crate has no TOML dependency, and the
/// block is a flat list of `name = [...]` keys.
fn declared_extras() -> Vec<String> {
    let text = read("sdk/python/pyproject.toml");
    let mut out = Vec::new();
    let mut inside = false;
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') {
            inside = trimmed == "[project.optional-dependencies]";
            continue;
        }
        if !inside || trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some((key, _)) = trimmed.split_once('=') {
            let key = key.trim();
            if !key.is_empty() && !key.starts_with('"') {
                out.push(key.to_string());
            }
        }
    }
    assert!(
        !out.is_empty(),
        "no [project.optional-dependencies] keys found in sdk/python/pyproject.toml -- \
         the block moved or was renamed, and this test is no longer reading it"
    );
    out
}

/// The shell of the `Test the built wheel` step in `publish-pypi.yml`.
fn release_lane_wheel_test() -> String {
    let doc: serde_yaml::Value = serde_yaml::from_str(&read(".github/workflows/publish-pypi.yml"))
        .expect("publish-pypi.yml is not valid YAML");
    let steps = doc["jobs"]["wheels"]["steps"]
        .as_sequence()
        .expect("publish-pypi.yml has no jobs.wheels.steps");
    for step in steps {
        if step["name"].as_str() == Some("Test the built wheel") {
            return step["run"]
                .as_str()
                .expect("the wheel test step has no `run`")
                .to_string();
        }
    }
    panic!("publish-pypi.yml has no `Test the built wheel` step -- it was renamed or removed");
}

#[test]
fn every_declared_extra_is_installed_where_the_wheel_is_tested() {
    let run = release_lane_wheel_test();
    let excused: std::collections::HashMap<&str, &str> =
        NOT_IN_THE_RELEASE_LANE.iter().copied().collect();

    let mut missing = Vec::new();
    for extra in declared_extras() {
        // `[langchain,llamaindex]` on the wheel, or the distribution installed by
        // name -- either makes the suites that need it importable.
        let as_extra = run.contains(&extra);
        let as_package = run.contains(&extra.replace('-', "_"));
        if as_extra || as_package {
            assert!(
                !excused.contains_key(extra.as_str()),
                "`{extra}` is installed in the release lane but still listed in \
                 NOT_IN_THE_RELEASE_LANE -- drop the entry"
            );
            continue;
        }
        if excused.contains_key(extra.as_str()) {
            continue;
        }
        missing.push(extra);
    }

    assert!(
        missing.is_empty(),
        "sdk/python/pyproject.toml declares extras that the release lane does not \
         install before it runs `pytest tests/`: {missing:?}\n\n\
         That glob collects every suite in sdk/python/tests/, so a suite needing one \
         of these fails at collection on the tag and withholds every wheel. Add the \
         extra to the `Test the built wheel` step in .github/workflows/publish-pypi.yml, \
         or add it to NOT_IN_THE_RELEASE_LANE with the reason it is safe to omit."
    );
}

/// The glob is the reason this test exists; if it ever becomes a named list the
/// asymmetry is gone and so is the failure mode.
#[test]
fn the_release_lane_still_collects_the_whole_tests_directory() {
    let run = release_lane_wheel_test();
    assert!(
        run.contains("pytest tests/"),
        "the release lane no longer runs `pytest tests/`. If it now names its suites, \
         this file's premise is stale: delete it, or rewrite it against the new list.\n\
         step was:\n{run}"
    );
}

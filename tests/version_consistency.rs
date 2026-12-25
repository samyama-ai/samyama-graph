//! One version of record, in every location that publishes one (API-10).
//!
//! This test exists because the drift it checks for had already happened and
//! nobody noticed: the engine was at `1.7.0` while `pip show samyama` and
//! `npm ls samyama` both reported **`0.7.0`**, and the OpenAPI document
//! advertised `0.7.0` as the server version in its own examples. A user
//! comparing the crate version against the SDK version would have concluded
//! they were a major release apart.
//!
//! The version of record is `CARGO_PKG_VERSION` — the root manifest — and
//! every other location is compared against it. There is no configuration and
//! no allowlist: a location that cannot be read is a failure, because the
//! usual way a check like this stops working is that a refactor moves a file
//! and the check quietly starts passing over nothing.
//!
//! Locations that *derive* the version at compile time (`VERSION`, the RESP
//! `INFO` payload) cannot drift and are deliberately not listed. Only the
//! places where a human typed the number are checked.

use std::path::{Path, PathBuf};

/// Repository root, from the manifest directory of this crate.
fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn read(rel: &str) -> String {
    let path: PathBuf = root().join(rel);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{rel} is named in the release checklist but could not be read: {e}"))
}

/// Every `X.Y.Z` in `text`, as a list.
///
/// Tokenised rather than pattern-matched, because the first version of this
/// function matched `127.0.0` inside `127.0.0.1` and reported the loopback
/// address as a stale version claim. A token is a maximal run of digits and
/// dots; it counts only if, once trailing dots are trimmed, it has exactly
/// three numeric components. That rejects dotted quads and accepts a version
/// at the end of a sentence.
fn semvers(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    for token in text.split(|c: char| !(c.is_ascii_digit() || c == '.')) {
        let t = token.trim_end_matches('.');
        if t.is_empty() {
            continue;
        }
        let parts: Vec<&str> = t.split('.').collect();
        if parts.len() == 3 && parts.iter().all(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit())) {
            out.push(t.to_string());
        }
    }
    out
}

/// Semvers appearing as the value of a `version` key, or in the example list
/// belonging to one.
///
/// The OpenAPI document declares its own *specification* version as
/// `openapi: 3.1.0`, which is not ours to keep in sync. Scanning every semver
/// in the file therefore fails on a correct document — so only version fields
/// are read.
fn yaml_version_values(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut in_version_examples = false;
    for line in text.lines() {
        let l = line.trim();
        if l.starts_with("openapi:") {
            continue;
        }
        if let Some(rest) = l.strip_prefix("version:") {
            let rest = rest.trim();
            if rest.is_empty() {
                in_version_examples = true; // an examples list follows
            } else {
                in_version_examples = false;
                out.extend(semvers(rest));
            }
            continue;
        }
        if in_version_examples {
            // Stay inside the block while indented list items or `examples:`
            // continue; any other key ends it.
            if l.starts_with('-') {
                out.extend(semvers(l));
                continue;
            }
            if l.is_empty() || l.starts_with("examples:") || l.starts_with("type:") || l.starts_with("description:") {
                continue;
            }
            in_version_examples = false;
        }
    }
    out
}

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The OpenAPI document, relative to the repository root.
const OPENAPI: &str = "openapi/openapi.yaml";

/// The Rust SDK's README, whose install line names a release tag.
const SDK_README: &str = "crates/samyama-sdk/README.md";

/// The `[package] version` of a Cargo manifest — not a dependency's version.
fn cargo_package_version(rel: &str) -> Option<String> {
    let text = read(rel);
    let mut section = String::new();
    for line in text.lines() {
        let l = line.trim();
        if l.starts_with('[') {
            section = l.trim_matches(|c| c == '[' || c == ']').to_string();
            continue;
        }
        if section == "package" && l.starts_with("version") && l.contains('=') {
            if l.contains("workspace") && l.contains("true") {
                return Some("workspace".into());
            }
            return l.split('"').nth(1).map(str::to_string);
        }
    }
    None
}

#[test]
fn every_cargo_manifest_carries_the_version_of_record() {
    for rel in [
        "Cargo.toml",
        "crates/samyama-cli/Cargo.toml",
        "crates/samyama-sdk/Cargo.toml",
        "crates/samyama-convert/Cargo.toml",
        "crates/samyama-optimization/Cargo.toml",
        "crates/samyama-graph-algorithms/Cargo.toml",
        "crates/samyama-examples/Cargo.toml",
        "sdk/python/Cargo.toml",
    ] {
        let found = cargo_package_version(rel)
            .unwrap_or_else(|| panic!("{rel}: no [package] version"));
        assert!(
            found == VERSION || found == "workspace",
            "{rel} declares {found}, the version of record is {VERSION}"
        );
    }
}

/// Every path dependency between workspace crates that pins a version pins
/// the version of record.
///
/// `prepare-release.yml` bumped each crate's own `version` and left these pins
/// alone, so on the v1.8.0 branch every crate still declared
/// `samyama-sdk = { path = ..., version = "1.7.1" }` and the like. It builds —
/// 1.8.0 satisfies `^1.7.1` — which is why nothing noticed, but the published
/// crates would each accept any 1.7.x-or-later sibling, and could pair
/// `samyama-sdk` 1.8.0 with an older algorithms crate on crates.io.
#[test]
fn every_internal_dependency_pin_names_the_version_of_record() {
    let mut checked = 0;
    for rel in [
        "Cargo.toml",
        "crates/samyama-cli/Cargo.toml",
        "crates/samyama-sdk/Cargo.toml",
        "crates/samyama-convert/Cargo.toml",
        "crates/samyama-optimization/Cargo.toml",
        "crates/samyama-graph-algorithms/Cargo.toml",
        "crates/samyama-gpu/Cargo.toml",
        "sdk/python/Cargo.toml",
    ] {
        for line in read(rel).lines() {
            let l = line.trim();
            if !(l.contains("path = ") && l.contains("version = \"")) {
                continue;
            }
            let pinned = l
                .split("version = \"")
                .nth(1)
                .and_then(|rest| rest.split('"').next())
                .unwrap_or("");
            checked += 1;
            assert_eq!(
                pinned, VERSION,
                "{rel}: `{l}` pins {pinned}; the version of record is {VERSION}"
            );
        }
    }
    // Ten pins exist today; a scan that finds none is not a check.
    assert!(checked >= 5, "found only {checked} pinned path dependencies — the scan is vacuous");
}

#[test]
fn the_python_wheel_reports_the_version_of_record() {
    // PEP 440 permits `1.7.0rc1` where cargo writes `1.7.0-rc1`; the release
    // segment is what `pip show` prints, and it must match.
    let text = read("sdk/python/pyproject.toml");
    let declared = text
        .lines()
        .find(|l| l.trim_start().starts_with("version"))
        .and_then(|l| l.split('"').nth(1))
        .expect("sdk/python/pyproject.toml has no version");
    assert_eq!(
        declared.replace('-', ""),
        VERSION.replace('-', ""),
        "pip would report {declared} for an engine at {VERSION}"
    );
}

#[test]
fn the_typescript_package_and_its_lockfile_agree_with_the_version_of_record() {
    for rel in ["sdk/typescript/package.json", "sdk/typescript/package-lock.json"] {
        let text = read(rel);
        // Only the top-level "version" keys — a lockfile's dependency
        // versions are not ours to hold in sync.
        let ours: Vec<String> = text
            .lines()
            .take(12)
            .filter(|l| l.contains("\"version\""))
            .filter_map(|l| l.split('"').nth(3).map(str::to_string))
            .collect();
        assert!(!ours.is_empty(), "{rel}: no top-level version key found");
        for v in ours {
            assert_eq!(v, VERSION, "{rel} declares {v}, the version of record is {VERSION}");
        }
    }
}

#[test]
fn the_openapi_document_advertises_the_version_of_record() {
    // Including the examples: an example is what a reader copies, and a
    // status example claiming 0.7.0 is a published claim about the server.
    let text = read(OPENAPI);
    let values = yaml_version_values(&text);
    assert!(!values.is_empty(), "no version fields found in {OPENAPI} — the scan is vacuous");
    let stale: Vec<String> = values.into_iter().filter(|v| v != VERSION).collect();
    assert!(
        stale.is_empty(),
        "{OPENAPI} mentions {stale:?}; the version of record is {VERSION}. \
         Examples count — they are what a reader copies."
    );
}

#[test]
fn the_prose_that_names_a_version_names_the_current_one() {
    // Two documents state the version in prose. They are checked for
    // *containing* the version of record rather than for containing nothing
    // else, because prose legitimately refers to history ("since 0.4").
    for rel in ["src/lib.rs", "CLAUDE.md"] {
        let text = read(rel);
        let mentions = semvers(&text);
        if mentions.is_empty() {
            continue; // no version claim to keep in sync
        }
        assert!(
            mentions.iter().any(|v| v == VERSION),
            "{rel} names {mentions:?} but never {VERSION} — the version of record"
        );
    }
}

/// The README's version badge.
///
/// v1.8.0 shipped with every manifest, the OpenAPI document and the prose
/// above all in agreement — and a README badge reading `1.1.0`, seven minor
/// releases stale. It is the first version number a visitor sees, and it was
/// the one location this file did not read. The badge is checked for
/// *equality*, not containment: it states exactly one version, and it is the
/// claim a reader takes as "what am I installing".
#[test]
fn the_readme_version_badge_is_the_version_of_record() {
    let text = read("README.md");
    let marker = "img.shields.io/badge/version-";
    let badges: Vec<String> = text
        .match_indices(marker)
        .map(|(i, _)| &text[i + marker.len()..])
        // shields.io writes a literal `-` as `--`, so `1.9.0-rc1` appears as
        // `1.9.0--rc1`; the value ends at the first *single* dash.
        .map(|rest| rest.replace("--", "\u{0}").split('-').next().unwrap_or("").replace('\u{0}', "-"))
        .collect();
    assert!(!badges.is_empty(), "README.md has no version badge — the scan is vacuous");
    for b in badges {
        assert_eq!(b, VERSION, "README.md's version badge reads {b}; the version of record is {VERSION}");
    }
}

/// The install line in the Rust SDK's README, which names a release tag.
///
/// It read `tag = "v1.9.0"` while the crate was at 1.16.0 (#1734): a Rust user
/// copying the one install instruction the README gives got an SDK seven minor
/// releases old, whose embedded mode is not the one the README documents.
/// Checked for equality: the line states exactly one version.
#[test]
fn the_rust_sdk_readme_installs_the_version_of_record() {
    let text = read(SDK_README);
    let marker = "github.com/samyama-ai/samyama-graph\", tag = \"v";
    let tags: Vec<&str> = text
        .match_indices(marker)
        .map(|(i, _)| {
            let rest = &text[i + marker.len()..];
            &rest[..rest.find('"').unwrap_or(rest.len())]
        })
        .collect();
    assert!(!tags.is_empty(), "{SDK_README} has no git install line with a tag -- the scan is vacuous");
    for t in tags {
        assert_eq!(t, VERSION, "{SDK_README} installs tag v{t}; the version of record is {VERSION}");
    }
}

/// The Helm chart (#1285): `version` is the chart's own, `appVersion` the image
/// tag it installs when none is given. Both follow the release, so a chart
/// from release X installs release X.
const HELM_CHART: &str = "ops/helm/samyama/Chart.yaml";

#[test]
fn the_helm_chart_installs_the_version_of_record() {
    let text = read(HELM_CHART);
    let field = |key: &str| -> String {
        text.lines()
            .find_map(|l| l.strip_prefix(key))
            .map(|v| v.trim().trim_matches('"').to_string())
            .unwrap_or_else(|| panic!("{HELM_CHART} has no `{key}` line"))
    };
    assert_eq!(field("version:"), VERSION, "{HELM_CHART}'s chart version is not the version of record");
    assert_eq!(field("appVersion:"), VERSION, "{HELM_CHART} would install image {}, not {VERSION}", field("appVersion:"));
}

#[test]
fn the_release_checklist_locations_all_exist() {
    // The failure mode this guards: a file is moved, the check above reads
    // nothing, and a green test means "nothing was checked".
    for rel in [
        "Cargo.toml",
        "crates/samyama-cli/Cargo.toml",
        "crates/samyama-sdk/Cargo.toml",
        "crates/samyama-convert/Cargo.toml",
        "crates/samyama-optimization/Cargo.toml",
        "crates/samyama-graph-algorithms/Cargo.toml",
        "sdk/python/Cargo.toml",
        "sdk/python/pyproject.toml",
        "sdk/typescript/package.json",
        "sdk/typescript/package-lock.json",
        OPENAPI,
        "src/lib.rs",
        "CLAUDE.md",
        "README.md",
        SDK_README,
        HELM_CHART,
    ] {
        assert!(
            Path::new(&root().join(rel)).exists(),
            "{rel} is in the release checklist but does not exist"
        );
    }
}

#[test]
fn the_semver_scanner_finds_what_it_claims_to() {
    // The scanner above decides whether the OpenAPI test can fail at all, so
    // it is worth pinning. A scanner that silently found nothing would make
    // that test vacuous — the exact failure this file is about.
    assert_eq!(semvers("version: 1.7.0"), vec!["1.7.0"]);
    assert_eq!(semvers("- 0.7.0\n- 1.2.3"), vec!["0.7.0", "1.2.3"]);
    assert_eq!(semvers("v1.7.0 and 1.7.0."), vec!["1.7.0", "1.7.0"]);
    assert!(semvers("no version here").is_empty());
    assert!(semvers("1.7").is_empty(), "two components is not a semver");
    // The bug this function was rewritten for.
    assert!(semvers("bound to 127.0.0.1:6379").is_empty(), "a dotted quad is not a version");
    assert!(semvers("10.0.0.255").is_empty());

    // And the OpenAPI reader must ignore the spec version while finding ours.
    let doc = "openapi: 3.1.0\ninfo:\n  version: 1.7.0\n  x:\n    version:\n      examples:\n        - 1.7.0\n";
    assert_eq!(yaml_version_values(doc), vec!["1.7.0", "1.7.0"]);
}

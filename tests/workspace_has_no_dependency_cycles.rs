//! No workspace crate depends on itself through another, counting
//! dev-dependencies (API-11, #1757).
//!
//! Cargo builds a dev-dependency cycle without complaint -- `samyama` had
//! `samyama-sdk` as a dev-dependency while `samyama-sdk` depends on `samyama`,
//! and every build passed -- but the two crates in such a loop cannot be
//! released independently: publishing either one first needs the other on
//! crates.io already. The SDK-driven examples, benches and tests now live in
//! `crates/samyama-examples`, which nothing depends on, and this test keeps
//! the graph a graph without loops.
//!
//! It asks Cargo, not a parser of its own: `cargo metadata --no-deps` lists
//! every workspace member's dependencies with their kind (normal, dev, build)
//! and, for path dependencies, where they point.

use std::collections::{BTreeMap, BTreeSet};

fn workspace_graph() -> BTreeMap<String, BTreeSet<(String, String)>> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let out = std::process::Command::new(cargo)
        .args([
            "metadata",
            "--format-version",
            "1",
            "--no-deps",
            "--offline",
        ])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("run cargo metadata");
    assert!(
        out.status.success(),
        "cargo metadata: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let meta: serde_json::Value = serde_json::from_slice(&out.stdout).expect("metadata JSON");
    let members: BTreeSet<String> = meta["packages"]
        .as_array()
        .expect("packages")
        .iter()
        .map(|p| p["name"].as_str().unwrap().to_string())
        .collect();
    let mut graph = BTreeMap::new();
    for p in meta["packages"].as_array().unwrap() {
        let name = p["name"].as_str().unwrap().to_string();
        let edges: BTreeSet<(String, String)> = p["dependencies"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|d| members.contains(d["name"].as_str().unwrap()))
            .map(|d| {
                let kind = d["kind"].as_str().unwrap_or("normal").to_string();
                (d["name"].as_str().unwrap().to_string(), kind)
            })
            .collect();
        graph.insert(name, edges);
    }
    graph
}

/// Every cycle through `start`, as the names along it.
fn cycles_through(
    graph: &BTreeMap<String, BTreeSet<(String, String)>>,
    start: &str,
) -> Vec<Vec<String>> {
    let mut found = Vec::new();
    let mut stack = vec![vec![start.to_string()]];
    while let Some(path) = stack.pop() {
        let last = path.last().unwrap();
        for (next, kind) in graph.get(last).into_iter().flatten() {
            let mut step = path.clone();
            step.push(format!("{next} ({kind})"));
            if next == start {
                found.push(step);
            } else if !path
                .iter()
                .any(|p| p.split(' ').next() == Some(next.as_str()))
            {
                let mut cont = path.clone();
                cont.push(next.clone());
                stack.push(cont);
            }
        }
    }
    found
}

#[test]
fn no_crate_depends_on_itself_through_another_dev_dependencies_included() {
    let graph = workspace_graph();
    assert!(
        graph.contains_key("samyama") && graph.contains_key("samyama-sdk"),
        "{graph:?}"
    );
    let cycles: Vec<Vec<String>> = graph
        .keys()
        .flat_map(|k| cycles_through(&graph, k))
        .collect();
    assert!(
        cycles.is_empty(),
        "dependency cycles (each crate in one cannot be published before the other):\n{}",
        cycles
            .iter()
            .map(|c| format!("  {}", c.join(" -> ")))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn the_engine_does_not_depend_on_the_sdk_in_any_way() {
    // The edge that made the cycle, named so its return fails here by name.
    let graph = workspace_graph();
    let back: Vec<_> = graph["samyama"]
        .iter()
        .filter(|(d, _)| d == "samyama-sdk")
        .collect();
    assert!(
        back.is_empty(),
        "samyama depends on samyama-sdk again: {back:?}"
    );
}

#[test]
fn the_sdk_driven_targets_crate_is_never_published() {
    // It may depend on anything, because nothing depends on it; publishing it
    // would make it a crate others could depend on.
    let manifest = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/crates/samyama-examples/Cargo.toml"
    ))
    .expect("crates/samyama-examples/Cargo.toml");
    assert!(
        manifest.lines().any(|l| l.trim() == "publish = false"),
        "samyama-examples must set publish = false"
    );
    let graph = workspace_graph();
    let dependents: Vec<_> = graph
        .iter()
        .filter(|(_, deps)| deps.iter().any(|(d, _)| d == "samyama-examples"))
        .map(|(k, _)| k)
        .collect();
    assert!(
        dependents.is_empty(),
        "nothing may depend on samyama-examples: {dependents:?}"
    );
}

/// `(major, minor, patch)` of a `rust-version` string such as "1.88".
fn version(v: &str) -> (u64, u64, u64) {
    let mut parts = v.split('.').map(|p| p.parse::<u64>().unwrap_or(0));
    (
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
    )
}

/// `cargo metadata` as JSON. `deps` adds the dependency graph -- for this host
/// only: without `--filter-platform` cargo wants every package in Cargo.lock,
/// including ones built only for other platforms, which CI never downloads, so
/// `--offline` failed there on `android_system_properties`.
fn metadata(deps: bool) -> serde_json::Value {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let mut args = vec![
        "metadata".to_string(),
        "--format-version".into(),
        "1".into(),
        "--offline".into(),
    ];
    if deps {
        let version = std::process::Command::new(&cargo)
            .arg("-vV")
            .output()
            .expect("cargo -vV");
        let host = String::from_utf8_lossy(&version.stdout)
            .lines()
            .find_map(|l| l.strip_prefix("host: ").map(str::to_string))
            .expect("cargo -vV names the host");
        args.extend(["--filter-platform".to_string(), host]);
    } else {
        args.push("--no-deps".into());
    }
    let out = std::process::Command::new(&cargo)
        .args(&args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("run cargo metadata");
    assert!(
        out.status.success(),
        "cargo {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("metadata JSON")
}

#[test]
fn every_crate_states_the_same_minimum_rust_version() {
    // API-11 asks for a stated MSRV. Stated in `rust-version`, Cargo enforces
    // it: an older compiler is refused with the version it needs, rather than
    // failing somewhere inside a dependency.
    let meta = metadata(false);
    let members: BTreeSet<&str> = meta["workspace_members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m.as_str().unwrap())
        .collect();
    let declared: BTreeMap<String, Option<String>> = meta["packages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|p| members.contains(p["id"].as_str().unwrap()))
        .map(|p| {
            (
                p["name"].as_str().unwrap().to_string(),
                p["rust_version"].as_str().map(str::to_string),
            )
        })
        .collect();
    let missing: Vec<_> = declared
        .iter()
        .filter(|(_, v)| v.is_none())
        .map(|(k, _)| k)
        .collect();
    assert!(
        missing.is_empty(),
        "no rust-version: {missing:?}; add `rust-version.workspace = true`"
    );
    let distinct: BTreeSet<_> = declared.values().flatten().collect();
    assert_eq!(
        distinct.len(),
        1,
        "crates disagree on the MSRV: {declared:?}"
    );
}

#[test]
fn no_dependency_needs_a_newer_rust_than_the_stated_minimum() {
    // The stated MSRV is only true while every dependency builds on it. A
    // dependency update that raises its own `rust-version` past ours makes the
    // statement false without any build failing on the CI toolchain, which is
    // newer; this is where it fails instead.
    let meta = metadata(true);
    let members: BTreeSet<&str> = meta["workspace_members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m.as_str().unwrap())
        .collect();
    let packages = meta["packages"].as_array().unwrap();
    let ours = packages
        .iter()
        .find(|p| p["name"] == "samyama")
        .and_then(|p| p["rust_version"].as_str())
        .expect("samyama states a rust-version");
    let used: BTreeSet<&str> = meta["resolve"]["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["id"].as_str().unwrap())
        .collect();
    let above: Vec<String> = packages
        .iter()
        .filter(|p| {
            used.contains(p["id"].as_str().unwrap()) && !members.contains(p["id"].as_str().unwrap())
        })
        .filter_map(|p| {
            let rv = p["rust_version"].as_str()?;
            (version(rv) > version(ours)).then(|| {
                format!(
                    "{} {} needs {rv}",
                    p["name"].as_str().unwrap(),
                    p["version"].as_str().unwrap()
                )
            })
        })
        .collect();
    assert!(
        above.is_empty(),
        "the stated MSRV is {ours}, but:\n  {}",
        above.join("\n  ")
    );
}

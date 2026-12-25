//! Platform durability & CI merge-queue guards (#2185, #2683).
//!
//! Three regression classes reached `dev` or evicted green PRs from the merge
//! queue before these invariants were enforced statically on every PR:
//!
//! 1. **Read-only fsync on Windows (`#2185` Part B)**: `File::open(p)?.sync_all()`
//!    (or `sync_data()`) succeeds on Linux and macOS, but on Windows `sync_all`
//!    calls `FlushFileBuffers`, which requires `GENERIC_WRITE` and fails with
//!    `ERROR_ACCESS_DENIED` (os error 5). Fsyncing an existing file must open
//!    it with `OpenOptions::new().write(true).open(...)`; fsyncing a *directory*
//!    after an atomic `rename` is Unix-only and must be gated with `#[cfg(unix)]`.
//! 2. **`PLATFORM_PATHS` drift (`#2185` Part A)**: `.github/workflows/ci.yml`
//!    runs the `platforms` matrix (`macos-15`, `windows-2022`) on a `dev` PR
//!    when a changed file matches `PLATFORM_PATHS`. Every source file in `src/`
//!    or `crates/*/src/` that uses `sync_all`, `sync_data`, `Mmap`, file
//!    locking, `target_os`, `cfg(unix)`, or `cfg(windows)` must match
//!    `PLATFORM_PATHS` so a new platform-sensitive file cannot quietly bypass
//!    cross-platform CI.
//! 3. **Merge-queue macOS eviction (`#2683`)**: No workflow triggered on
//!    `merge_group` may schedule a `macos-*` job (where hosted runner capacity
//!    shortages abandon the job with zero steps and evict passing PRs from the
//!    queue), and `ci.yml`'s `changes` filter must emit `platforms=false` on
//!    `merge_group`.

use std::path::{Path, PathBuf};
use regex::Regex;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<_> = entries.filter_map(Result::ok).collect();
    entries.sort_by_key(|e| e.path());
    for entry in entries {
        let path = entry.path();
        if path.is_dir() {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if name == "target" || name.starts_with('.') {
                continue;
            }
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

/// Strip `//` line comments from each line while preserving line numbers.
fn strip_line_comments(src: &str) -> Vec<String> {
    src.lines()
        .map(|line| {
            let mut in_str = false;
            let mut prev_escape = false;
            let bytes = line.as_bytes();
            let mut i = 0;
            while i < bytes.len() {
                let b = bytes[i];
                if in_str {
                    if prev_escape {
                        prev_escape = false;
                    } else if b == b'\\' {
                        prev_escape = true;
                    } else if b == b'"' {
                        in_str = false;
                    }
                } else if b == b'"' {
                    in_str = true;
                } else if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                    return line[..i].to_string();
                }
                i += 1;
            }
            line.to_string()
        })
        .collect()
}

/// Return human-readable `(1-based line, snippet)` violations where a read-only
/// `File::open(...)` handle calls `.sync_all()` or `.sync_data()` without a
/// `#[cfg(unix)]` guard directly preceding the statement or block.
fn find_readonly_fsync_violations(src: &str) -> Vec<(usize, String)> {
    let lines = strip_line_comments(src);
    let chained_re = Regex::new(
        r"File::open\s*\([^;{}]*?\)\s*\??\s*\.\s*sync_(?:all|data)\s*\(",
    )
    .expect("valid regex");
    let let_open_re = Regex::new(
        r"(?:let\s+(?:mut\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(?:std::fs::|fs::)?File::open\s*\(|if\s+let\s+Ok\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)\s*=\s*(?:std::fs::|fs::)?File::open\s*\()",
    )
    .expect("valid regex");

    let has_unix_cfg_near = |line_idx: usize| -> bool {
        let start = line_idx.saturating_sub(6);
        (start..=line_idx).any(|j| {
            let t = lines[j].trim();
            t.contains("#[cfg(unix)]")
                || t.contains("#![cfg(unix)]")
                || t.contains("target_family = \"unix\"")
                || t.contains("target_os = \"linux\"")
        })
    };

    let mut violations = Vec::new();

    // 1. Multi-line or single-line chained `File::open(...)?.sync_all()`
    for i in 0..lines.len() {
        if !lines[i].contains("File::open") {
            continue;
        }
        let end = (i + 4).min(lines.len());
        let joined = lines[i..end].join(" ");
        if chained_re.is_match(&joined) && !has_unix_cfg_near(i) {
            violations.push((i + 1, lines[i].trim().to_string()));
        }
    }

    // 2. Variable-bound `let f = File::open(...)?; ... f.sync_all()`
    for i in 0..lines.len() {
        let Some(caps) = let_open_re.captures(&lines[i]) else {
            continue;
        };
        let Some(var) = caps.get(1).or_else(|| caps.get(2)).map(|m| m.as_str()) else {
            continue;
        };
        if has_unix_cfg_near(i) {
            continue;
        }
        let call_re = Regex::new(&format!(
            r"\b{}\s*\.\s*sync_(?:all|data)\s*\(",
            regex::escape(var)
        ))
        .expect("valid var regex");
        let lookahead_end = (i + 15).min(lines.len());
        for (j, candidate) in lines.iter().enumerate().take(lookahead_end).skip(i) {
            // Stop if `var` is shadowed in the same scope
            if j > i && candidate.contains(&format!("let {var}")) {
                break;
            }
            if call_re.is_match(candidate) && !has_unix_cfg_near(j) {
                violations.push((j + 1, candidate.trim().to_string()));
                break;
            }
        }
    }

    violations
}

#[test]
fn detector_catches_chained_and_bound_readonly_fsync_and_allows_unix_dir_fsync() {
    let bad_chained = r#"
        fn seal(path: &Path) -> std::io::Result<()> {
            std::fs::File::open(path)?.sync_all()?;
            Ok(())
        }
    "#;
    assert_eq!(find_readonly_fsync_violations(bad_chained).len(), 1);

    let bad_multiline_and_bound = r#"
        fn seal(path: &Path) -> std::io::Result<()> {
            let f = File::open(path)?;
            f.sync_data()?;
            Ok(())
        }
    "#;
    assert_eq!(find_readonly_fsync_violations(bad_multiline_and_bound).len(), 1);

    let good_writable_and_unix_dir = r#"
        fn seal(dir: &Path, entry: &Path) -> std::io::Result<()> {
            // File::open(entry)?.sync_all() in a comment must be ignored.
            std::fs::OpenOptions::new().write(true).open(entry)?.sync_all()?;
            #[cfg(unix)]
            std::fs::File::open(dir)?.sync_all()?;
            Ok(())
        }
    "#;
    assert!(
        find_readonly_fsync_violations(good_writable_and_unix_dir).is_empty(),
        "writable OpenOptions and #[cfg(unix)] dir fsync must pass"
    );
}

#[test]
fn no_unguarded_readonly_file_open_fsync_exists_in_workspace() {
    let root = repo_root();
    let mut files = Vec::new();
    collect_rs_files(&root.join("src"), &mut files);
    collect_rs_files(&root.join("crates"), &mut files);

    let mut all_violations = Vec::new();
    for file in files {
        let src = std::fs::read_to_string(&file)
            .unwrap_or_else(|e| panic!("failed reading {}: {e}", file.display()));
        for (line, snippet) in find_readonly_fsync_violations(&src) {
            let rel = file.strip_prefix(&root).unwrap_or(&file);
            all_violations.push(format!("{}:{line}: {snippet}", rel.display()));
        }
    }

    assert!(
        all_violations.is_empty(),
        "Read-only `File::open(...)` followed by `sync_all()` / `sync_data()` fails on Windows \
         with ERROR_ACCESS_DENIED (os error 5, #2185). Use `OpenOptions::new().write(true).open(...)` \
         for files, or gate Unix directory fsyncs with `#[cfg(unix)]`:\n  {}",
        all_violations.join("\n  ")
    );
}

#[test]
fn ci_platform_paths_cover_every_platform_sensitive_source_file() {
    let root = repo_root();
    let ci_text = std::fs::read_to_string(root.join(".github/workflows/ci.yml"))
        .expect("read .github/workflows/ci.yml");

    let pattern = ci_text
        .lines()
        .find_map(|l| {
            let t = l.trim();
            t.strip_prefix("PLATFORM_PATHS='")
                .and_then(|rest| rest.strip_suffix('\''))
        })
        .expect("PLATFORM_PATHS='...' must be defined in .github/workflows/ci.yml");
    let platform_re = Regex::new(pattern).expect("PLATFORM_PATHS must be valid ERE/regex");

    let marker_re = Regex::new(
        r"\b(?:sync_all|sync_data|Mmap|MmapMut|MmapOptions|lock_exclusive|try_lock_exclusive)\b|#!?\[cfg\([^\]]*(?:target_os|unix|windows)",
    )
    .expect("valid marker regex");

    let mut files = Vec::new();
    collect_rs_files(&root.join("src"), &mut files);
    if let Ok(crates) = std::fs::read_dir(root.join("crates")) {
        for entry in crates.flatten() {
            let crate_src = entry.path().join("src");
            if crate_src.is_dir() {
                collect_rs_files(&crate_src, &mut files);
            }
        }
    }

    let mut uncovered = Vec::new();
    for file in files {
        let src = std::fs::read_to_string(&file).expect("read source");
        let code_only = strip_line_comments(&src).join("\n");
        if marker_re.is_match(&code_only) {
            let rel = file
                .strip_prefix(&root)
                .unwrap_or(&file)
                .to_string_lossy()
                .replace('\\', "/");
            if !platform_re.is_match(&rel) {
                uncovered.push(rel);
            }
        }
    }

    assert!(
        uncovered.is_empty(),
        "These platform-sensitive Rust source files use fsync/mmap/locking/OS-cfg primitives \
         but are NOT matched by `PLATFORM_PATHS` in `.github/workflows/ci.yml`, so PRs into \
         `dev` touching them would skip `platforms` (macOS + Windows, #2185):\n  {}",
        uncovered.join("\n  ")
    );
}

#[test]
fn merge_group_never_schedules_macos_runners() {
    let root = repo_root();
    let wf_dir = root.join(".github/workflows");
    for entry in std::fs::read_dir(&wf_dir).expect("workflows dir").flatten() {
        let path = entry.path();
        if !matches!(
            path.extension().and_then(|e| e.to_str()),
            Some("yml" | "yaml")
        ) {
            continue;
        }
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let text = std::fs::read_to_string(&path).expect("read workflow");
        let doc: serde_yaml::Value =
            serde_yaml::from_str(&text).unwrap_or_else(|e| panic!("{name}: {e}"));

        // `on` in YAML 1.1/serde_yaml can parse as String("on") or Bool(true) key; check raw mapping keys.
        let triggers_merge_group = doc
            .as_mapping()
            .and_then(|m| {
                m.iter().find_map(|(k, v)| {
                    let is_on = k.as_str() == Some("on") || k.as_bool() == Some(true);
                    is_on.then_some(v)
                })
            })
            .is_some_and(|on_val| {
                on_val.get("merge_group").is_some()
                    || on_val
                        .as_sequence()
                        .is_some_and(|seq| seq.iter().any(|v| v.as_str() == Some("merge_group")))
            });

        if !triggers_merge_group {
            continue;
        }

        if name == "ci.yml" {
            assert!(
                text.contains("if [ \"$EVENT\" = \"merge_group\" ]; then")
                    && text.contains("echo \"platforms=false\" >> \"$GITHUB_OUTPUT\""),
                "ci.yml triggers on merge_group and must keep `platforms=false` on merge_group \
                 so unacquired hosted macOS runners cannot evict passing PRs (#2683)"
            );
        } else {
            assert!(
                !text.contains("macos-"),
                "workflow `{name}` triggers on `merge_group` and references a `macos-` runner, \
                 which risks merge-queue evictions when hosted macOS capacity is unavailable (#2683)"
            );
        }
    }
}

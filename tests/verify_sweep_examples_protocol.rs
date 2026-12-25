//! Regression suite for `scripts/verify-sweep.sh` examples stage protocol (#2187).
//!
//! Verifies:
//! 1. `NEEDS-INPUT` is gone: any non-zero exit without `panicked at` or OOM (251)
//!    is classified as `FAIL<rc>` and fails the sweep gate — including `exit(1)`
//!    (e.g. `hier_benchmark` disagreements), `exit(64)`, and `exit(66)`.
//! 2. `SKIP` requires BOTH `rc == 0` AND a `^SKIP:` line in the example's output:
//!    a non-zero exit outranks `^SKIP:`, so an example that prints `SKIP:` and
//!    then exits non-zero still fails the gate.
//! 3. `.github/workflows/nightly.yml` uploads `sweep-logs-${{ matrix.stage }}`
//!    unconditionally (`if: always()`), so green runs retain auditable skip logs.

use std::fs;
use std::path::PathBuf;
use std::process::Command;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

#[test]
fn verify_sweep_script_eliminates_needs_input_and_nightly_uploads_logs_always() {
    let root = repo_root();
    let script = fs::read_to_string(root.join("scripts/verify-sweep.sh"))
        .expect("read scripts/verify-sweep.sh");
    assert!(
        !script.contains("NEEDS-INPUT"),
        "scripts/verify-sweep.sh must not classify non-zero exits as NEEDS-INPUT"
    );
    assert!(
        script.contains(r#"grep -cE '^(FAIL|PANIC|OOM)' "$E""#),
        "examples gate must fail on FAIL, PANIC, and OOM"
    );
    assert!(
        script.contains(r#"grep -q "^SKIP:" "${LOGS}/example-${ex}.log""#),
        "examples stage must require ^SKIP: marker for self-declared skips"
    );

    let nightly = fs::read_to_string(root.join(".github/workflows/nightly.yml"))
        .expect("read .github/workflows/nightly.yml");
    assert!(
        !nightly.contains("Upload logs on failure"),
        "nightly.yml should upload sweep-logs on green runs too, not only on failure"
    );
    let idx = nightly
        .find("name: sweep-logs-${{ matrix.stage }}")
        .expect("sweep-logs upload step present");
    let before = &nightly[idx.saturating_sub(320)..idx];
    assert!(
        before.contains("if: always()"),
        "sweep-logs upload step must use `if: always()`, got:\n{before}"
    );
}

#[cfg(unix)]
#[test]
fn verify_sweep_examples_classifier_enforces_skip_and_fail_precedence() {
    use std::os::unix::fs::PermissionsExt;

    let root = repo_root();
    let script = fs::read_to_string(root.join("scripts/verify-sweep.sh"))
        .expect("read scripts/verify-sweep.sh");

    // Extract the exact `if [ $rc -eq 251 ]; ... fi` block from the examples stage
    // and the `fails=0 ... exit $fails` gate from `scripts/verify-sweep.sh` so the
    // test exercises the real shell logic rather than a copy that could drift.
    let ex_start = script
        .find("# ---------------------------------------------------------------- examples")
        .expect("examples header");
    let ex_end = script[ex_start..]
        .find("# ---------------------------------------------------------------- benches")
        .map(|i| ex_start + i)
        .expect("benches header");
    let ex_section = &script[ex_start..ex_end];

    let classify_start = ex_section
        .find("if [ $rc -eq 251 ]; then")
        .expect("classifier start in examples section");
    let classify_end = ex_section[classify_start..]
        .find("\n    fi\n")
        .map(|i| classify_start + i + "\n    fi".len())
        .expect("classifier end");
    let classifier = &ex_section[classify_start..classify_end];

    let tmp = tempfile::tempdir().expect("tempdir");
    let logs = tmp.path().join("logs");
    let results = tmp.path().join("results");
    let bins = tmp.path().join("bins");
    fs::create_dir_all(&logs).unwrap();
    fs::create_dir_all(&results).unwrap();
    fs::create_dir_all(&bins).unwrap();

    let write_bin = |name: &str, body: &str| {
        let p = bins.join(name);
        fs::write(&p, format!("#!/usr/bin/env bash\n{body}\n")).unwrap();
        let mut perm = fs::metadata(&p).unwrap().permissions();
        perm.set_mode(0o755);
        fs::set_permissions(&p, perm).unwrap();
    };

    write_bin("ex_ok", "echo 'all good'; exit 0");
    write_bin("ex_skip", "echo 'SKIP: needs --data-dir PATH'; exit 0");
    write_bin(
        "ex_skip_then_fail",
        "echo 'SKIP: looked like a skip'; echo 'mismatch'; exit 1",
    );
    write_bin("ex_usage64", "echo 'usage: foo --bar'; exit 64");
    write_bin("ex_noinput66", "echo 'cannot read dir'; exit 66");
    write_bin(
        "ex_panic",
        "echo \"thread 'main' panicked at examples/foo.rs:10:5:\"; exit 101",
    );
    write_bin("ex_oom", "exit 251");

    let harness = tmp.path().join("run_classifier.sh");
    fs::write(
        &harness,
        format!(
            r#"#!/usr/bin/env bash
set -uo pipefail
LOGS="{logs}"
RESULTS="{results}"
echo "build=0" > "${{RESULTS}}/examples.txt"
for ex in "$@"; do
  "{bins}/${{ex}}" </dev/null >"${{LOGS}}/example-${{ex}}.log" 2>&1
  rc=$?
  {classifier}
  printf "%-14s %s\n" "$r" "$ex" >> "${{RESULTS}}/examples.txt"
done
E="${{RESULTS}}/examples.txt"
fails=0
[ ! -f "$E" ] || [ "$(grep -cE '^(FAIL|PANIC|OOM)' "$E")" -eq 0 ] || fails=1
[ ! -f "$E" ] || grep -q "^build=0" "$E" || fails=1
exit $fails
"#,
            logs = logs.display(),
            results = results.display(),
            bins = bins.display(),
            classifier = classifier,
        ),
    )
    .unwrap();

    // 1. Only OK + SKIP examples -> gate passes (exit 0).
    let status = Command::new("bash")
        .arg(&harness)
        .args(["ex_ok", "ex_skip"])
        .status()
        .unwrap();
    assert!(status.success(), "OK + valid SKIP should pass gate");
    let table = fs::read_to_string(results.join("examples.txt")).unwrap();
    assert!(table.contains("OK             ex_ok"), "{table}");
    assert!(table.contains("SKIP           ex_skip"), "{table}");

    // 2. Any non-zero exit (including SKIP: + exit 1, exit 64, exit 66) -> FAIL<rc> and gate fails.
    for (case, expected_tag) in [
        ("ex_skip_then_fail", "FAIL1"),
        ("ex_usage64", "FAIL64"),
        ("ex_noinput66", "FAIL66"),
        ("ex_panic", "PANIC101"),
        ("ex_oom", "OOM"),
    ] {
        let status = Command::new("bash")
            .arg(&harness)
            .args(["ex_ok", "ex_skip", case])
            .status()
            .unwrap();
        assert!(
            !status.success(),
            "case {case} ({expected_tag}) must fail the examples sweep gate"
        );
        let table = fs::read_to_string(results.join("examples.txt")).unwrap();
        assert!(
            table.contains(&format!("{expected_tag:<14} {case}")),
            "expected {expected_tag} for {case}, got:\n{table}"
        );
    }
}

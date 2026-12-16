#!/usr/bin/env python3
"""Tests for release_gate_predicate.py (#2513). No network: gh is faked.

    python3 scripts/test_release_gate_predicate.py
"""

from __future__ import annotations

import json
import sys
import tempfile
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import release_gate_predicate as rgp  # noqa: E402

COMMIT = "a" * 40
HEAD = "b" * 40
GATE = "c" * 40
VERDICT = {"suite": "CH-REGRESS", "status": "pass", "engine_commit": "d" * 40}


def pr(number=10, merge=COMMIT, base="main", merged=True):
    return {"number": number, "merge_commit_sha": merge, "base": {"ref": base},
            "merged_at": "2026-12-01T00:00:00Z" if merged else None,
            "head": {"sha": HEAD}, "html_url": f"https://github.com/x/pull/{number}"}


def run_(i, conclusion="success", app=rgp.ACTIONS_APP_ID, at="2026-12-01T00:00:00Z"):
    return {"id": i, "conclusion": conclusion, "app": {"id": app}, "completed_at": at,
            "html_url": f"https://github.com/x/runs/{i}"}


class Fake:
    def __init__(self, prs, runs, fail=None):
        self.prs, self.runs, self.fail = prs, runs, fail

    def __call__(self, cmd):
        path = cmd[-1]
        if self.fail and self.fail in path:
            return 1, "HTTP 502"
        if path.endswith("/pulls"):
            return 0, json.dumps(self.prs)
        if "/check-runs" in path:
            assert "check_name=ci-ok" in path, path
            assert f"commits/{HEAD}/" in path, "ci-ok must be read from the PR head"
            return 0, json.dumps({"check_runs": self.runs})
        raise AssertionError(f"unexpected call {cmd}")


def build(fake, verdict=VERDICT):
    return rgp.build("1.19.0", COMMIT, verdict, GATE, fake)


def refused(fake, needle, verdict=VERDICT):
    try:
        build(fake, verdict)
    except rgp.Refused as e:
        assert needle in str(e), f"{needle!r} not in {e}"
        return
    raise AssertionError("expected a refusal")


def test_a_passing_release_records_both_checks():
    p = build(Fake([pr()], [run_(1)]))
    assert p["release"] == {"repository": rgp.REPO, "version": "1.19.0", "commit": COMMIT}
    assert p["regression"]["verdict"] == VERDICT
    assert p["regression"]["source"] == {"ref": "refs/heads/release-gate", "commit": GATE}
    assert p["regression"]["result"] == "pass"
    assert p["ci"]["conclusion"] == "success"
    assert p["ci"]["pull_request"] == {"number": 10, "url": "https://github.com/x/pull/10", "head": HEAD}


def test_a_failing_verdict_refuses():
    refused(Fake([pr()], [run_(1)]), "'fail'", {**VERDICT, "status": "fail"})


def test_a_verdict_with_no_status_refuses():
    refused(Fake([pr()], [run_(1)]), "None", {"suite": "CH-REGRESS"})


def test_no_pr_refuses():
    refused(Fake([], [run_(1)]), "associated PRs: none")


def test_a_pr_that_did_not_produce_this_commit_is_not_the_release_pr():
    # A PR that merely contains the commit (e.g. a dev PR) is not the one that merged it.
    refused(Fake([pr(merge="e" * 40)], [run_(1)]), "#10")


def test_a_pr_into_another_branch_is_not_the_release_pr():
    refused(Fake([pr(base="dev")], [run_(1)]), "no PR merged into main")


def test_the_release_pr_is_found_among_several():
    p = build(Fake([pr(5, merge="e" * 40), pr(7)], [run_(1)]))
    assert p["ci"]["pull_request"]["number"] == 7


def test_no_ci_ok_refuses():
    refused(Fake([pr()], []), "no ci-ok check run")


def test_a_failed_ci_ok_refuses():
    refused(Fake([pr()], [run_(1, "failure")]), "'failure'")


def test_ci_ok_from_another_app_does_not_count():
    refused(Fake([pr()], [run_(1, app=999)]), "no ci-ok check run from GitHub Actions")


def test_the_latest_ci_ok_decides():
    old_fail = run_(1, "failure", at="2026-12-01T00:00:00Z")
    new_ok = run_(2, "success", at="2026-12-02T00:00:00Z")
    assert build(Fake([pr()], [old_fail, new_ok]))["ci"]["url"].endswith("/2")
    refused(Fake([pr()], [run_(1, "success", at="2026-12-01T00:00:00Z"),
                         run_(2, "failure", at="2026-12-02T00:00:00Z")]), "'failure'")


def test_an_api_failure_refuses_rather_than_passing():
    refused(Fake([pr()], [run_(1)], fail="/pulls"), "HTTP 502")


def test_main_writes_the_predicate_and_exit_codes():
    with tempfile.TemporaryDirectory() as d:
        v, out = Path(d) / "RELEASE-GATE.json", Path(d) / "p.json"
        v.write_text(json.dumps(VERDICT))
        args = ["--version", "1.19.0", "--commit", COMMIT, "--verdict", str(v),
                "--gate-commit", GATE, "-o", str(out)]
        assert rgp.main(args, Fake([pr()], [run_(1)])) == 0
        assert json.loads(out.read_text())["ci"]["conclusion"] == "success"
        out.unlink()
        assert rgp.main(args, Fake([pr()], [run_(1, "failure")])) == 1
        assert not out.exists(), "a refused predicate must not be written"
        assert rgp.main(["--version", "v1.19.0"] + args[2:], Fake([], [])) == 2
        v.write_text("not json")
        assert rgp.main(args, Fake([pr()], [run_(1)])) == 2


def main() -> int:
    tests = [(n, f) for n, f in globals().items() if n.startswith("test_") and callable(f)]
    failed = 0
    for name, fn in tests:
        try:
            fn()
            print(f"ok    {name}")
        except Exception:
            failed += 1
            print(f"FAIL  {name}")
            traceback.print_exc()
    print(f"\n{len(tests) - failed} passed, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

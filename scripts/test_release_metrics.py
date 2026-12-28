#!/usr/bin/env python3
"""The release-metrics ledger must report what its sources say, and nothing else.

Two failures look the same as success here: a number that was never read
written as if it had been (an unknown printed as 0, an old measurement printed
as this release's), and a count that counts the wrong thing (a doc comment
quoting `#[ignore = "known bug ..."]` counted as a test). Each rule is pinned
offline, against a throwaway git repository and fake HTTP answers: no network.

Run: python3 scripts/test_release_metrics.py
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import release_metrics as rm  # noqa: E402
from adoption_report import Unavailable  # noqa: E402

REPO = "acme/widget"
NOW = datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc)

TEST_RS = '''\
//! A suite that files what it finds as
//! `#[ignore = "known bug: ..."]` -- this doc comment is not a test.
/// #[ignore = "known failure Z9 (#2206): also only a comment"]
#[test]
#[ignore = "known bug: a torn WAL tail drops later records (#2208)"]
fn wal() {}

#[test]
    #[ignore = "known failure R1 (#2206): a bulk length below -1 panics"]
fn resp() {}

#[test]
#[ignore = "known bug: something unrelated (#9999)"]
fn other() {}

#[test]
#[ignore = "slow: needs a dataset"]
fn slow() {}
'''


def git(root: Path, *args: str, env=None) -> str:
    e = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t",
         "GIT_COMMITTER_EMAIL": "t@t", **(env or {})}
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True, text=True,
                          env=e).stdout.strip()


def write(root: Path, path: str, text: str) -> None:
    p = root / path
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text)


def make_repo(td: str) -> dict:
    """A repo with a v1.2.0 tag, main/dev remotes and a release-gate branch."""
    root = Path(td) / "repo"
    root.mkdir()
    git(root, "init", "-q", "-b", "main")
    write(root, "Cargo.toml", '[workspace]\nmembers = ["crates/*"]\n[workspace.package]\nversion = "1.2.0"\n'
                              '[package]\nname = "widget"\nversion.workspace = true\n')
    write(root, "crates/widget-core/Cargo.toml", '[package]\nname = "widget-core"\nversion = "1.2.0"\n')
    write(root, "crates/widget-bench/Cargo.toml",
          '[package]\nname = "widget-bench"\nversion = "1.2.0"\npublish = false\n')
    write(root, "sdk/python/pyproject.toml", '[project]\nname = "widget-py"\nversion = "1.2.0"\n')
    write(root, "sdk/typescript/package.json", json.dumps({"name": "@acme/widget", "version": "1.2.0"}))
    write(root, "tests/known.rs", TEST_RS)
    git(root, "add", "-A")
    git(root, "commit", "-qm", "engine")
    measured = git(root, "rev-parse", "HEAD")
    write(root, "README.md", "release\n")
    git(root, "add", "-A")
    git(root, "commit", "-qm", "release: v1.2.0")
    released = git(root, "rev-parse", "HEAD")
    git(root, "tag", "v1.2.0")
    # Something only on another line of development, measured by a newer verdict.
    git(root, "checkout", "-q", "-b", "elsewhere")
    write(root, "src.rs", "x\n")
    git(root, "add", "-A")
    git(root, "commit", "-qm", "unreleased engine change")
    unreleased = git(root, "rev-parse", "HEAD")
    # After the release, dev still says 1.1.0 (no back-merge yet); main has moved on.
    git(root, "update-ref", "refs/remotes/origin/main", released)
    git(root, "checkout", "-q", "--orphan", "devline")
    git(root, "rm", "-rqf", ".")
    write(root, "Cargo.toml", '[workspace.package]\nversion = "1.1.0"\n')
    git(root, "add", "-A")
    git(root, "commit", "-qm", "dev")
    git(root, "update-ref", "refs/remotes/origin/dev", "HEAD")
    # release-gate: an older verdict for the released build, a newer one for `elsewhere`.
    git(root, "checkout", "-q", "--orphan", "gate")
    git(root, "rm", "-rqf", ".")
    gates = {}
    for name, engine, status in (("old", measured, "pass"), ("new", unreleased, "fail")):
        write(root, "RELEASE-GATE.json", json.dumps({
            "suite": "CH-REGRESS", "status": status, "engine_commit": engine,
            "measured_at": "2026-12-20T00:00:00Z", "host": "h", "scope": ["PERF-18"],
            "envelope_status": "partial"}))
        git(root, "add", "-A")
        git(root, "commit", "-qm", f"verdict {name}")
        gates[name] = git(root, "rev-parse", "HEAD")
    git(root, "update-ref", "refs/remotes/origin/release-gate", "HEAD")
    git(root, "checkout", "-q", "main")
    return {"root": root, "released": released, "measured": measured, "gates": gates}


def j(obj, status=200):
    return status, json.dumps(obj).encode()


class Fake:
    """Answers by URL prefix, longest first; records every call."""

    def __init__(self, routes):
        self.routes = routes
        self.calls = []

    def __call__(self, url, headers):
        self.calls.append((url, dict(headers)))
        for prefix in sorted(self.routes, key=len, reverse=True):
            if url.startswith(prefix):
                resp = self.routes[prefix]
                if isinstance(resp, Exception):
                    raise resp
                return resp(url) if callable(resp) else resp
        return 404, b"{}"


def issue(n, created, updated, assignees=(), labels=(), pr=False):
    i = {"number": n, "created_at": created, "updated_at": updated,
         "assignees": [{"login": a} for a in assignees], "labels": [{"name": x} for x in labels]}
    if pr:
        i["pull_request"] = {}
    return i


def pr(n, ref, state, merged, repo=REPO, merge_sha=None, head_sha="h" * 40):
    return {"number": n, "state": state, "merged_at": "2026-12-01T00:00:00Z" if merged else None,
            "merge_commit_sha": merge_sha, "head": {"ref": ref, "sha": head_sha, "repo": {"full_name": repo}}}


def routes(released: str, **more):
    api = f"https://api.github.com/repos/{REPO}"
    r = {
        f"{api}/branches": j([{"name": n} for n in ("main", "dev", "release-gate", "feat/open",
                                                     "feat/merged", "feat/closed", "feat/orphan",
                                                     "fork-same-name")]),
        f"{api}/pulls?state=all": j([
            pr(1, "feat/open", "open", False),
            pr(2, "feat/open", "closed", True),           # an open PR wins over an older merged one
            pr(3, "feat/merged", "closed", True),
            pr(4, "feat/closed", "closed", False),
            pr(5, "fork-same-name", "open", False, repo="someone/fork"),   # not this repo's branch
            pr(6, "release", "closed", True, merge_sha=released, head_sha="a" * 40),
        ]),
        f"{api}/issues?state=open": j([
            issue(10, "2026-12-20T00:00:00Z", "2026-12-27T00:00:00Z", ["me"], ["bug"]),
            issue(11, "2026-10-01T00:00:00Z", "2026-10-02T00:00:00Z"),           # 88 d, idle
            issue(12, "2026-09-01T00:00:00Z", "2026-12-01T00:00:00Z", labels=["x"]),  # 118 d
            issue(13, "2026-12-27T00:00:00Z", "2026-12-27T00:00:00Z", pr=True),  # a PR: excluded
        ]),
        f"{api}/commits/{released}/pulls": j([pr(6, "release", "closed", True, merge_sha=released,
                                                  head_sha="a" * 40)]),
        f"{api}/commits/{'a' * 40}/check-runs": j({"check_runs": [
            {"id": 1, "conclusion": "failure", "completed_at": "2026-12-01T00:00:00Z", "html_url": "u1"},
            {"id": 2, "conclusion": "success", "completed_at": "2026-12-02T00:00:00Z", "html_url": "u2"},
        ]}),
        f"{api}/actions/workflows/triage-sla.yml/runs": j({"workflow_runs": [
            {"id": 77, "conclusion": "success", "html_url": "run77", "updated_at": "2026-12-25T00:00:00Z"}]}),
        "https://crates.io/api/v1/crates/widget-core": j({"crate": {"max_version": "1.2.0"},
                                                          "versions": [{"num": "1.2.0"}, {"num": "1.1.0"}]}),
        "https://crates.io/api/v1/crates/widget": j({"crate": {"max_version": "1.0.0"},
                                                     "versions": [{"num": "1.0.0"}]}),
        "https://pypi.org/pypi/widget-py/json": j({"info": {"version": "1.2.0"}, "releases": {"1.2.0": []}}),
        "https://registry.npmjs.org/@acme%2Fwidget": (404, b"{}"),
        "https://ghcr.io/token": j({"token": "anon"}),
        "https://ghcr.io/v2/acme/widget/manifests/1.2.0": (200, b"{}"),
    }
    for prefix in more:                       # an override replaces every route it covers
        for default in [k for k in r if k.startswith(prefix)]:
            del r[default]
    r.update(more)
    return r


def run(argv, fetch=None, env=None):
    out, err = io.StringIO(), io.StringIO()
    saved = {k: os.environ.pop(k, None) for k in ("GITHUB_TOKEN", "GH_TOKEN", "GITHUB_REPOSITORY")}
    os.environ.update(env or {})
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                rc = rm.main(list(argv), fetch=fetch or Fake({}), now=NOW, pause=lambda s: None)
            except SystemExit as e:
                rc = e.code
    finally:
        for k in ("GITHUB_TOKEN", "GH_TOKEN", "GITHUB_REPOSITORY"):
            os.environ.pop(k, None)
            if saved[k] is not None:
                os.environ[k] = saved[k]
    return rc, out.getvalue(), err.getvalue()


def by_id(ledger):
    return {m["id"]: m for s in ledger["sections"].values() for m in s["metrics"]}


class Base(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._td = tempfile.TemporaryDirectory()
        cls.r = make_repo(cls._td.name)

    @classmethod
    def tearDownClass(cls):
        cls._td.cleanup()

    def ledger(self, *extra, fetch=None, env=None, expect=0):
        rc, out, err = run(["--tag", "v1.2.0", "--repo", REPO, "--git-dir", str(self.r["root"]),
                            "--format", "json", "--check", *extra], fetch=fetch, env=env)
        self.assertEqual(rc, expect, err)
        return json.loads(out) if rc == 0 else None


class Offline(Base):
    def test_git_metrics_are_read_and_network_ones_are_skipped(self):
        led = self.ledger("--offline")
        m = by_id(led)
        self.assertEqual(led["commit"], self.r["released"])
        self.assertEqual(led["collected_at"], "2026-12-28T12:00:00Z")
        for mid in ("R3", "HY1", "HY2", "HY3", "HY4", "HY5", "HY9"):
            self.assertEqual(m[mid]["status"], "skipped", mid)
            self.assertIsNone(m[mid]["value"], mid)
        self.assertEqual(m["HY10"]["value"], {"main": "1.2.0", "dev": "1.1.0", "equal": False})

    def test_known_defects_count_attributes_not_comments(self):
        m = by_id(self.ledger("--offline"))
        # Three real attributes; the //! and /// mentions and the "slow" ignore are not counted.
        self.assertEqual(m["HY7"]["value"], {"total": 3, "known_bug": 2, "known_failure": 1})
        self.assertEqual(m["HY7"]["detail"], ["tests/known.rs:5", "tests/known.rs:9", "tests/known.rs:13"])
        # HY8: only the entries filed under #2206 / #2208, not #9999.
        self.assertEqual(m["HY8"]["value"], {"total": 2, "fuzz": 1, "fault_injection": 1})

    def test_r1_is_the_newest_verdict_that_measured_the_release(self):
        m = by_id(self.ledger("--offline"))["R1"]
        # The newer verdict measured a commit outside the tag's history and failed:
        # it says nothing about this release and must not be picked.
        self.assertEqual(m["status"], "ok")
        self.assertEqual(m["value"], "pass")
        self.assertEqual(m["detail"]["gate_commit"], self.r["gates"]["old"])
        self.assertEqual(m["detail"]["engine_commit"], self.r["measured"])

    def test_r1_uses_the_verdict_the_tag_job_checked(self):
        with tempfile.TemporaryDirectory() as td:
            v = Path(td) / "RELEASE-GATE.json"
            v.write_text(json.dumps({"status": "pass", "engine_commit": self.r["released"]}))
            m = by_id(self.ledger("--offline", "--gate-verdict", str(v), "--gate-commit", "c" * 40))["R1"]
        self.assertEqual(m["detail"]["gate_commit"], "c" * 40)
        self.assertIn("as checked by the tag job", m["source"])

    def test_r1_without_a_release_gate_ref_is_an_error_not_a_pass(self):
        m = by_id(self.ledger("--offline", "--gate-ref", "refs/heads/nope"))["R1"]
        self.assertEqual(m["status"], "error")
        self.assertIsNone(m["value"])

    def test_unmeasured_runtime_and_the_build_stub_carry_no_value(self):
        m = by_id(self.ledger("--offline"))
        for mid in ["R2"] + [f"R{i}" for i in range(4, 17)] + ["HY6"]:
            self.assertEqual(m[mid]["status"], "not_measured", mid)
            self.assertIsNone(m[mid]["value"], mid)
            self.assertTrue(m[mid]["reason"], mid)
        for i in range(1, 13):
            b = m[f"B{i}"]
            self.assertEqual((b["status"], b["value"], b["owner"]), ("not_measured", None, "Kalyan"))

    def test_no_network_call_is_made_offline(self):
        fake = Fake({})
        self.ledger("--offline", fetch=fake)
        self.assertEqual(fake.calls, [])


class Envelope(Base):
    def envelope(self, release, metrics):
        td = tempfile.mkdtemp()
        p = Path(td) / "full.json"
        p.write_text(json.dumps({"release": release, "commit": "f" * 40, "measured_at": "2026-12-05",
                                 "metrics": metrics}))
        return p

    def test_a_measurement_of_this_release_is_ok(self):
        p = self.envelope("v1.2.0", {"R6": {"value": 200.5, "note": "SF10"}})
        m = by_id(self.ledger("--offline", "--runtime-envelope", str(p)))
        self.assertEqual((m["R6"]["status"], m["R6"]["value"]), ("ok", 200.5))
        self.assertEqual(m["R6"]["detail"]["note"], "SF10")
        self.assertEqual(m["R7"]["status"], "not_measured")   # absent from the envelope

    def test_an_older_measurement_is_stale_and_says_which_release(self):
        p = self.envelope("v1.0.0", {"R9": {"value": 8.1}})
        r9 = by_id(self.ledger("--offline", "--runtime-envelope", str(p)))["R9"]
        self.assertEqual((r9["status"], r9["value"]), ("stale", 8.1))
        self.assertEqual(r9["detail"]["measured_release"], "v1.0.0")
        self.assertIn("not at v1.2.0", r9["reason"])


class Online(Base):
    def test_every_live_source_is_read_as_defined(self):
        fake = Fake(routes(self.r["released"]))
        m = by_id(self.ledger(fetch=fake, env={"GITHUB_TOKEN": "tok"}))
        self.assertEqual(m["HY1"]["value"], {"total": 8, "long_lived": 3, "open_pr": 1, "merged_pr": 1,
                                             "closed_pr": 1, "no_pr": 2})
        self.assertEqual(m["HY1"]["detail"]["no_pr_branches"], ["feat/orphan", "fork-same-name"])
        self.assertEqual(m["HY2"]["value"], 2)
        self.assertEqual(m["HY3"]["value"], {"open": 3, "median_age_days": 88, "oldest_age_days": 118,
                                             "older_than_30_days": 2, "older_than_90_days": 1,
                                             "idle_over_30_days": 1})
        self.assertEqual(m["HY4"]["value"], {"unassigned": 2, "unlabelled": 1})
        self.assertEqual((m["HY5"]["value"], m["HY5"]["detail"]["run"]), (0, 77))
        self.assertEqual((m["R3"]["value"], m["R3"]["detail"]["pull_request"]), ("success", 6))
        self.assertEqual(m["HY9"]["value"], {"release_version": "1.2.0", "at_release": 3,
                                             "not_at_release": 2, "total": 5})
        rows = {(r["registry"], r["name"]): r for r in m["HY9"]["detail"]}
        self.assertNotIn(("crates.io", "widget-bench"), rows)          # publish = false
        self.assertEqual(rows[("crates.io", "widget")], {"registry": "crates.io", "name": "widget",
                                                         "published": False, "latest": "1.0.0"})
        self.assertFalse(rows[("npm", "@acme/widget")]["published"])  # 404: not published
        self.assertTrue(rows[("ghcr.io", "acme/widget")]["published"])

    def test_the_token_goes_to_github_only(self):
        fake = Fake(routes(self.r["released"]))
        self.ledger(fetch=fake, env={"GITHUB_TOKEN": "tok"})
        for url, headers in fake.calls:
            sent = headers.get("Authorization") == "Bearer tok"
            self.assertEqual(sent, url.startswith("https://api.github.com/"), url)

    def test_a_source_that_is_down_is_an_error_and_the_rest_is_written(self):
        fake = Fake(routes(self.r["released"],
                           **{"https://api.github.com/": Unavailable("could not reach api.github.com")}))
        led = self.ledger(fetch=fake)
        m = by_id(led)
        for mid in ("R3", "HY1", "HY2", "HY3", "HY4", "HY5"):
            self.assertEqual(m[mid]["status"], "error", mid)
            self.assertIsNone(m[mid]["value"], mid)
            self.assertIn("could not reach", m[mid]["reason"])
        self.assertEqual(m["HY9"]["status"], "ok")
        self.assertEqual(m["HY7"]["status"], "ok")
        self.assertEqual(rm.problems(led), [])

    def test_one_registry_down_makes_hy9_an_error_with_the_rows_it_did_read(self):
        fake = Fake(routes(self.r["released"], **{"https://pypi.org/": (503, b"")}))
        h = by_id(self.ledger(fetch=fake))["HY9"]
        self.assertEqual(h["status"], "error")
        self.assertIsNone(h["value"])
        self.assertIn("pypi widget-py", h["reason"])
        self.assertEqual(len(h["detail"]), 5)

    def test_a_failed_triage_run_is_not_reported_as_zero_missed(self):
        api = f"https://api.github.com/repos/{REPO}"
        fake = Fake(routes(self.r["released"], **{f"{api}/actions/workflows/triage-sla.yml/runs": j(
            {"workflow_runs": [{"id": 9, "conclusion": "failure", "html_url": "x"}]})}))
        h = by_id(self.ledger(fetch=fake))["HY5"]
        self.assertEqual((h["status"], h["value"]), ("error", None))

    def test_no_release_pr_makes_r3_an_error(self):
        api = f"https://api.github.com/repos/{REPO}"
        fake = Fake(routes(self.r["released"], **{f"{api}/commits/{self.r['released']}/pulls": j([])}))
        self.assertEqual(by_id(self.ledger(fetch=fake))["R3"]["status"], "error")

    def test_pages_are_followed_until_a_short_page(self):
        api = f"https://api.github.com/repos/{REPO}"

        def branches(url):
            page = int(url.rsplit("page=", 1)[1])
            n = 100 if page == 1 else 7
            return j([{"name": f"b{page}-{i}"} for i in range(n)])
        fake = Fake(routes(self.r["released"], **{f"{api}/branches": branches}))
        self.assertEqual(by_id(self.ledger(fetch=fake))["HY1"]["value"]["total"], 107)


class Output(Base):
    def test_yaml_is_written_and_matches_the_json(self):
        rc, yaml_text, err = run(["--tag", "v1.2.0", "--git-dir", str(self.r["root"]), "--offline"])
        self.assertEqual(rc, 0, err)
        self.assertTrue(yaml_text.startswith("# Quality metrics ledger"))
        self.assertIn('release: "v1.2.0"', yaml_text)
        self.assertIn("      - id: \"HY7\"\n", yaml_text)
        try:
            import yaml  # optional: not a dependency of the script
        except ImportError:
            return
        rc, js, _ = run(["--tag", "v1.2.0", "--git-dir", str(self.r["root"]), "--offline", "--format", "json"])
        self.assertEqual(yaml.safe_load(yaml_text), json.loads(js))

    def test_awkward_strings_stay_one_quoted_scalar(self):
        text = rm.to_yaml({"a": 'x: "y"\n# not a comment', "b": [], "c": {}, "d": [{"e": None, "f": True}],
                           "g": [[1, 2]], "weird key": 1})
        self.assertEqual(text, 'a: "x: \\"y\\"\\n# not a comment"\nb: []\nc: {}\nd:\n  - e: null\n'
                               '    f: true\ng:\n  - - 1\n    - 2\n"weird key": 1\n')

    def test_summary_and_out_file(self):
        with tempfile.TemporaryDirectory() as td:
            out, summ = Path(td) / "ledger.yaml", Path(td) / "summary.md"
            summ.write_text("earlier\n")
            rc, _, err = run(["--tag", "v1.2.0", "--git-dir", str(self.r["root"]), "--offline",
                              "--out", str(out), "--summary", str(summ)])
            self.assertEqual(rc, 0, err)
            self.assertIn("schema: 1", out.read_text())
            s = summ.read_text()
        self.assertTrue(s.startswith("earlier\n### Quality metrics for v1.2.0"))
        self.assertIn("| HY7 | Known-defect ignored tests | total 3, known_bug 2, known_failure 1 | ok |", s)

    def test_bad_usage_exits_2(self):
        root = str(self.r["root"])
        self.assertEqual(run(["--tag", "1.2.0", "--git-dir", root, "--offline"])[0], 2)
        self.assertEqual(run(["--tag", "v9.9.9", "--git-dir", root, "--offline"])[0], 2)   # no such tag
        self.assertEqual(run(["--tag", "v1.2.0", "--git-dir", root, "--offline", "--gate-commit", "x"])[0], 2)
        self.assertEqual(run(["--tag", "v1.2.0", "--git-dir", root, "--offline", "--repo", "a/b/c"])[0], 2)


class Check(unittest.TestCase):
    def good(self):
        def stub(defs):
            return [rm.metric(d, "not_measured", source="s", reason="r") for d in defs]
        return {"schema": 1, "repository": REPO, "release": "v1.2.0", "commit": "a" * 40,
                "collected_at": "x", "sections": {"runtime": {"metrics": stub(rm.RUNTIME)},
                                                  "build": {"metrics": stub(rm.BUILD)},
                                                  "hygiene": {"metrics": stub(rm.HYGIENE)}}}

    def test_a_well_formed_ledger_passes(self):
        self.assertEqual(rm.problems(self.good()), [])

    def test_an_invented_value_is_caught(self):
        led = self.good()
        led["sections"]["runtime"]["metrics"][3]["value"] = 30.9
        self.assertTrue(any("values are never invented" in p for p in rm.problems(led)))

    def test_a_missing_metric_a_bad_status_and_a_missing_reason_are_caught(self):
        led = self.good()
        del led["sections"]["hygiene"]["metrics"][0]
        led["sections"]["runtime"]["metrics"][0]["status"] = "fine"
        del led["sections"]["build"]["metrics"][0]["reason"]
        found = " | ".join(rm.problems(led))
        self.assertIn("section hygiene has ids", found)
        self.assertIn("R1: status 'fine'", found)
        self.assertIn("B1: status not_measured without a reason", found)

    def test_ok_without_a_value_is_caught(self):
        led = self.good()
        led["sections"]["hygiene"]["metrics"][1].update(status="ok", value=None)
        self.assertIn("HY2: status ok but no value", rm.problems(led))


if __name__ == "__main__":
    unittest.main(verbosity=2)

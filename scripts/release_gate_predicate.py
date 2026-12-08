#!/usr/bin/env python3
"""Build the release-gate predicate: what this release passed, signed with it (#2513).

Build provenance says which workflow built a file from which commit. It does
not say the commit passed anything. A release here has to pass two checks
before it is tagged, and this records both, so a user holding a tarball can
verify the answer instead of digging through branch history and old CI runs:

  regression  the CH-REGRESS verdict (RELEASE-GATE.json) that
              scripts/check_release_gate.py accepted for this commit, and the
              release-gate branch commit it was read from: the branch moves on
              with every nightly, so the verdict is otherwise lost
  ci          the release PR that became this commit, and the ci-ok check run
              on its head: the check branch protection on main requires

The predicate type is PREDICATE_TYPE. tag-release.yml signs it over the same
files as the build provenance; scripts/verify_release.py checks its content.

**Missing evidence refuses, exactly as red does** (the rule check_release_gate.py
already applies). No release PR, a PR that did not produce this commit, or a
ci-ok that is absent or not `success` all exit 1, and the tag job runs this
before it pushes the tag.

    python3 scripts/release_gate_predicate.py --version 1.19.0 --commit SHA \\
        --verdict RELEASE-GATE.json --gate-commit SHA -o release-gate.predicate.json

Exit status: 0 with the predicate written, 1 when the evidence is missing or
not passing, 2 on bad usage.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from typing import Callable

PREDICATE_TYPE = "https://samyama.ai/attestations/release-gate/v1"
REPO = "samyama-ai/samyama-graph"
CI_CHECK = "ci-ok"
# The GitHub Actions app: the one branch protection on main accepts ci-ok from.
# A check run of the same name posted by any other app is not the gate.
ACTIONS_APP_ID = 15368
SHA = re.compile(r"^[0-9a-f]{40}$")
VERSION = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+$")

Runner = Callable[[list[str]], "tuple[int, str]"]


class Refused(Exception):
    """The evidence for this release is missing or not passing."""


def run(cmd: list[str]) -> tuple[int, str]:
    p = subprocess.run(cmd, capture_output=True, text=True)
    return p.returncode, (p.stdout + p.stderr).strip() if p.returncode else p.stdout


def gh_json(path: str, runner: Runner):
    rc, out = runner(["gh", "api", path])
    if rc != 0:
        raise Refused(f"GET {path} failed: {out}")
    return json.loads(out)


def regression(verdict: dict, gate_commit: str, commit: str) -> dict:
    if verdict.get("status") != "pass":
        raise Refused(f"the CH-REGRESS verdict is {verdict.get('status')!r}, not 'pass'")
    return {
        "verdict": verdict,
        "source": {"ref": "refs/heads/release-gate", "commit": gate_commit},
        "policy": f"scripts/check_release_gate.py --commit {commit}",
        "result": "pass",
    }


def release_pr(commit: str, runner: Runner, repo: str = REPO) -> dict:
    """The PR merged into main whose merge commit is the release commit."""
    prs = gh_json(f"repos/{repo}/commits/{commit}/pulls", runner)
    for pr in prs:
        if pr.get("merge_commit_sha") == commit and pr["base"]["ref"] == "main" and pr.get("merged_at"):
            return pr
    found = ", ".join(f"#{p['number']}" for p in prs) or "none"
    raise Refused(f"no PR merged into main produced {commit[:12]} (associated PRs: {found})")


def ci_ok(head: str, runner: Runner, repo: str = REPO) -> dict:
    """The latest ci-ok check run GitHub Actions posted on the PR's head."""
    data = gh_json(f"repos/{repo}/commits/{head}/check-runs?check_name={CI_CHECK}&filter=latest", runner)
    runs = [r for r in data.get("check_runs", []) if r.get("app", {}).get("id") == ACTIONS_APP_ID]
    if not runs:
        raise Refused(f"no {CI_CHECK} check run from GitHub Actions on {head[:12]}")
    latest = max(runs, key=lambda r: (r.get("completed_at") or "", r["id"]))
    if latest.get("conclusion") != "success":
        raise Refused(f"{CI_CHECK} on {head[:12]} concluded {latest.get('conclusion')!r}: {latest.get('html_url')}")
    return latest


def build(version: str, commit: str, verdict: dict, gate_commit: str,
          runner: Runner, repo: str = REPO) -> dict:
    reg = regression(verdict, gate_commit, commit)
    pr = release_pr(commit, runner, repo)
    head = pr["head"]["sha"]
    check = ci_ok(head, runner, repo)
    return {
        "release": {"repository": repo, "version": version, "commit": commit},
        "regression": reg,
        "ci": {
            "check": CI_CHECK,
            "conclusion": check["conclusion"],
            "url": check["html_url"],
            "completed_at": check["completed_at"],
            "pull_request": {"number": pr["number"], "url": pr["html_url"], "head": head},
        },
    }


def main(argv: list[str] | None = None, runner: Runner = run) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--version", required=True, help="e.g. 1.19.0, no leading v")
    ap.add_argument("--commit", required=True, help="the commit being released")
    ap.add_argument("--verdict", required=True, help="the RELEASE-GATE.json that was checked")
    ap.add_argument("--gate-commit", required=True, help="the release-gate commit it came from")
    ap.add_argument("--repo", default=REPO)
    ap.add_argument("-o", "--output", required=True)
    a = ap.parse_args(argv)
    bad = [f"--{n} {v!r}" for n, v, rx in (("version", a.version, VERSION), ("commit", a.commit, SHA),
                                          ("gate-commit", a.gate_commit, SHA)) if not rx.match(v)]
    if bad:
        print(f"error: malformed {', '.join(bad)}", file=sys.stderr)
        return 2
    try:
        with open(a.verdict) as f:
            verdict = json.load(f)
    except (OSError, ValueError) as e:
        print(f"error: cannot read the verdict: {e}", file=sys.stderr)
        return 2
    try:
        predicate = build(a.version, a.commit, verdict, a.gate_commit, runner, a.repo)
    except Refused as e:
        print(f"::error::release gate evidence refused: {e}", file=sys.stderr)
        return 1
    with open(a.output, "w") as f:
        json.dump(predicate, f, indent=2, sort_keys=True)
        f.write("\n")
    print(json.dumps(predicate, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())

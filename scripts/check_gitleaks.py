#!/usr/bin/env python3
"""SEC-GITLEAKS: no secret is committed, in any commit (#2209).

    python3 scripts/check_gitleaks.py [--gitleaks PATH]

Scans the whole git history, not just the tree: a key added in one commit and
removed in the next is still published. Accepted findings are listed in
`.gitleaksignore`, each with its reason.

Two ways this gate could pass while checking nothing, and both fail it:

* **The wrong gitleaks.** Another version has other rules and other
  thresholds, so the verdict would move without a change here. The version is
  pinned and checked.
* **A scan that finds nothing because it cannot.** Before the real scan,
  secrets of three kinds are planted in a scratch directory and each must be
  reported. They are generated at run time, so no secret-shaped string is
  committed for the real scan to trip on.
"""

from __future__ import annotations

import argparse
import json
import secrets
import shutil
import string
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PINNED = "8.21.2"


def rand(alphabet: str, n: int) -> str:
    return "".join(secrets.choice(alphabet) for _ in range(n))


NO_VOWELS = "BCDFGHJKLMNPQRSTVWXZbcdfghjklmnpqrstvwxz23456789"
SELF_TEST_DRAWS = 3


def planted() -> dict[str, str]:
    """Rule id -> a line that rule must report."""
    upper = string.ascii_uppercase + "234567"
    alnum = string.ascii_letters + string.digits
    return {
        "aws-access-token": f'aws_access_key_id = "AKIA{rand(upper, 16)}"',
        "github-pat": f'token = "ghp_{rand(alnum, 36)}"',
        # No vowels: generic-api-key drops a value under entropy 3.5 or holding
        # one of its stopwords, so a random draw can miss. Of 2,000 draws each
        # (2026-12-16): hex missed 109, letters and digits 27, this alphabet 4.
        # `main` redraws on a miss, so only a scanner that misses every draw fails.
        "generic-api-key": f'api_key = "{rand(NO_VOWELS, 40)}"',
    }


def run(exe: str, args: list[str], report: Path) -> list[dict]:
    out = subprocess.run(
        [exe, *args, "--no-banner", "--redact", "--exit-code", "0",
         "--report-format", "json", "--report-path", str(report)],
        capture_output=True, text=True,
    )
    if out.returncode != 0:
        sys.exit(f"FAIL: gitleaks exited {out.returncode}:\n{out.stderr[-2000:]}")
    return json.loads(report.read_text() or "[]")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--gitleaks", default=shutil.which("gitleaks"))
    exe = ap.parse_args().gitleaks
    if not exe:
        sys.exit("FAIL: gitleaks is not installed; the gate cannot run")

    version = subprocess.run([exe, "version"], capture_output=True, text=True).stdout.strip()
    if version.lstrip("v") != PINNED:
        sys.exit(f"FAIL: gitleaks {version!r}, the gate is pinned to {PINNED}")

    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        (tmp / "plant").mkdir()
        for _ in range(SELF_TEST_DRAWS):
            plant = planted()
            (tmp / "plant" / "config.py").write_text("\n".join(plant.values()) + "\n")
            found = {f["RuleID"] for f in run(exe, ["dir", str(tmp / "plant")], tmp / "self.json")}
            missed = sorted(set(plant) - found)
            if not missed:
                break
        if missed:
            sys.exit(f"FAIL: gitleaks did not report planted secrets for {missed}; it may be checking nothing")
        print(f"self-test: all {len(plant)} planted secrets reported")

        findings = run(exe, ["git", str(ROOT)], tmp / "repo.json")

    if findings:
        print(f"FAIL: {len(findings)} secret(s) in the git history:")
        for f in findings:
            print(f"  {f['File']}:{f['StartLine']}  {f['RuleID']}  commit {f['Commit'][:10]}")
            print(f"    fingerprint {f['Fingerprint']}")
        print("Remove and rotate a real secret. A false positive goes in .gitleaksignore with its reason.")
        sys.exit(1)
    print("no secrets in the git history")


if __name__ == "__main__":
    main()

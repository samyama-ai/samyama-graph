#!/usr/bin/env python3
"""Count the engine issues each KG build has filed (KG-12, #1797).

KG-12 asks that every KG build file the engine issues it finds, and that a
per-KG bug count be tracked. The filing happened before this, informally; what
did not exist was anything to count by. Now an issue opened with the
"Engine issue found while building a KG" form
(`.github/ISSUE_TEMPLATE/kg_build_finding.yml`) carries the `kg-build` label
and names its KG, and this reads them back.

Which KG an issue belongs to, in order:

1. a `kg:<name>` label, for an issue a maintainer labelled by hand;
2. the form's "Knowledge graph" field.

Names are compared as repository names: lower case, without a
`github.com/samyama-ai/` prefix or a trailing `.git`. An issue labelled
`kg-build` that names no KG is reported as unnamed rather than dropped, so it
can be fixed instead of disappearing from the count.

An unknown number is never printed as 0. If the `kg-build` label does not exist
on the repository, no issue can carry it, and 0 would read as "no KG ever hit
an engine bug". The script says the label is missing and exits 1. Exit 2 means
GitHub could not be read.

Run:  GITHUB_TOKEN=$(gh auth token) python3 scripts/kg_bug_count.py
      ... --json kg-bugs.json      (also write the counts as JSON)
Test: python3 scripts/test_kg_bug_count.py
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Callable, Optional

REPO = "samyama-ai/samyama-graph"
LABEL = "kg-build"
KG_LABEL_PREFIX = "kg:"
FORM_FIELD = "Knowledge graph"
NO_RESPONSE = "_No response_"
UNNAMED = "(unnamed)"


class Unreadable(Exception):
    """GitHub could not be read, so there is nothing to report."""


# ---------------------------------------------------------------- the rules --

def normalise(name: str) -> Optional[str]:
    """`https://github.com/samyama-ai/Cybersec-KG.git` -> `cybersec-kg`."""
    n = name.strip().strip("`").strip()
    n = re.sub(r"^(https?://)?(www\.)?github\.com/", "", n, flags=re.I)
    n = re.sub(r"^samyama-ai/", "", n, flags=re.I)
    n = re.sub(r"\.git$", "", n).strip("/").strip()
    # The repository name only: the first word, without trailing punctuation.
    n = n.split()[0] if n.split() else ""
    n = n.strip("`'\"").rstrip(".,;:").lower()
    return n or None


def form_field(body: Optional[str], label: str = FORM_FIELD) -> Optional[str]:
    """The answer under `### <label>` in an issue-form body, if there is one."""
    if not body:
        return None
    m = re.search(
        rf"^###\s+{re.escape(label)}\s*$\n(.*?)(?=^###\s|\Z)",
        body,
        flags=re.M | re.S,
    )
    if not m:
        return None
    value = m.group(1).strip()
    if not value or value == NO_RESPONSE:
        return None
    return value.splitlines()[0]


def kg_of(issue: dict) -> Optional[str]:
    """The KG an issue was filed from, or None if it names none."""
    for label in issue.get("labels", []):
        name = label["name"] if isinstance(label, dict) else str(label)
        if name.lower().startswith(KG_LABEL_PREFIX):
            kg = normalise(name[len(KG_LABEL_PREFIX):])
            if kg:
                return kg
    answer = form_field(issue.get("body"))
    return normalise(answer) if answer else None


@dataclass
class Count:
    open: int = 0
    closed: int = 0
    issues: list = field(default_factory=list)

    @property
    def total(self) -> int:
        return self.open + self.closed


def count(issues: list) -> dict:
    """Per KG: open, closed and the issue numbers. Pull requests are skipped."""
    out: dict = {}
    for issue in issues:
        if "pull_request" in issue:
            continue
        kg = kg_of(issue) or UNNAMED
        c = out.setdefault(kg, Count())
        if issue.get("state") == "closed":
            c.closed += 1
        else:
            c.open += 1
        c.issues.append(issue["number"])
    for c in out.values():
        c.issues.sort()
    return out


def render(counts: dict, repo: str) -> str:
    """A plain table: the KGs by total, then name; unnamed last."""
    named = sorted(
        ((k, c) for k, c in counts.items() if k != UNNAMED),
        key=lambda kc: (-kc[1].total, kc[0]),
    )
    lines = [f"Engine issues filed from KG builds ({repo}, label `{LABEL}`)", ""]
    if not counts:
        lines.append("No issue carries the label yet.")
        return "\n".join(lines) + "\n"
    width = max([len("KG")] + [len(k) for k in counts])
    lines.append(f"{'KG':<{width}}  {'open':>5}  {'closed':>6}  {'total':>5}  issues")
    rows = named + ([(UNNAMED, counts[UNNAMED])] if UNNAMED in counts else [])
    for kg, c in rows:
        nums = ", ".join(f"#{n}" for n in c.issues)
        lines.append(f"{kg:<{width}}  {c.open:>5}  {c.closed:>6}  {c.total:>5}  {nums}")
    total = sum(c.total for _, c in named)
    lines += ["", f"{total} issue(s) across {len(named)} KG(s)."]
    if UNNAMED in counts:
        lines.append(
            f"{counts[UNNAMED].total} issue(s) name no KG: add a `{KG_LABEL_PREFIX}<repo>` "
            "label or fill in the form's Knowledge graph field."
        )
    return "\n".join(lines) + "\n"


def as_json(counts: dict, repo: str) -> dict:
    return {
        "repo": repo,
        "label": LABEL,
        "kgs": {
            kg: {"open": c.open, "closed": c.closed, "total": c.total, "issues": c.issues}
            for kg, c in sorted(counts.items())
        },
        "unnamed": counts[UNNAMED].issues if UNNAMED in counts else [],
    }


# ------------------------------------------------------------------ GitHub --

Fetch = Callable[[str], Optional[object]]


def github_fetch(token: Optional[str]) -> Fetch:
    """GET a GitHub API path; None for 404, Unreadable for anything else."""

    def fetch(path: str):
        req = urllib.request.Request(
            "https://api.github.com" + path,
            headers={"Accept": "application/vnd.github+json", "User-Agent": "kg-bug-count"},
        )
        if token:
            req.add_header("Authorization", f"Bearer {token}")
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            raise Unreadable(f"GET {path}: HTTP {e.code}") from e
        except (urllib.error.URLError, OSError, ValueError) as e:
            raise Unreadable(f"GET {path}: {e}") from e

    return fetch


def labelled_issues(fetch: Fetch, repo: str) -> Optional[list]:
    """Every issue with the label, open and closed; None if the label is missing."""
    if fetch(f"/repos/{repo}/labels/{urllib.parse.quote(LABEL)}") is None:
        return None
    issues: list = []
    page = 1
    while True:
        batch = fetch(
            f"/repos/{repo}/issues?labels={urllib.parse.quote(LABEL)}"
            f"&state=all&per_page=100&page={page}"
        )
        if batch is None:
            raise Unreadable(f"{repo}: the issue list answered 404")
        if not isinstance(batch, list):
            raise Unreadable(f"{repo}: the issue list was not a list")
        issues += batch
        if len(batch) < 100:
            return issues
        page += 1


def main(argv=None, fetch: Optional[Fetch] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--repo", default=REPO)
    ap.add_argument("--json", metavar="FILE", help="also write the counts as JSON")
    args = ap.parse_args(argv)
    fetch = fetch or github_fetch(os.environ.get("GITHUB_TOKEN"))
    try:
        issues = labelled_issues(fetch, args.repo)
    except Unreadable as e:
        print(f"could not read GitHub: {e}", file=sys.stderr)
        return 2
    if issues is None:
        print(
            f"{args.repo} has no `{LABEL}` label, so no issue can carry it and there "
            "is nothing to count. This is not a count of 0. Create the label "
            "(the KG-build issue form applies it).",
            file=sys.stderr,
        )
        return 1
    counts = count(issues)
    sys.stdout.write(render(counts, args.repo))
    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump(as_json(counts, args.repo), f, indent=2)
            f.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())

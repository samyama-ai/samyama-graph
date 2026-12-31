#!/usr/bin/env python3
"""Closing an issue on promotion must be wrong in neither direction.

Too loose, and the team convention "For #N" -- which means "this PR is part of
#N, which stays open" -- closes half-done work. Too strict, and an issue a dev
PR really fixed stays open after it ships. Both look the same from outside, a
plausible list of numbers, so each rule is pinned here, offline.

Run: python3 scripts/test_close_promoted_issues.py
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from close_promoted_issues import (  # noqa: E402
    MARKER, apply, closing_refs, comment_text, is_promotion_head, plan, report,
)

REPO = "samyama-ai/samyama-graph"
failures: list[str] = []


def check(name: str, got, want) -> None:
    if got != want:
        failures.append(f"{name}: got {got!r}, want {want!r}")


# ------------------------------------------------------------ the keywords --

for kw in ("close", "closes", "closed", "fix", "fixes", "fixed",
           "resolve", "resolves", "resolved"):
    check(f"keyword {kw}", closing_refs(f"{kw} #12"), [12])
    check(f"keyword {kw.upper()}", closing_refs(f"{kw.upper()} #12"), [12])
    check(f"keyword {kw.title()}:", closing_refs(f"{kw.title()}: #12"), [12])

check("sentence", closing_refs("This PR fixes #7 and resolves #9."), [7, 9])
check("line start", closing_refs("Closes #1\nFixes #2\n"), [1, 2])
check("repeat", closing_refs("Fixes #3. Also fixes #3."), [3])
check("one keyword, one issue", closing_refs("Fixes #1, #2"), [1])

# Mentions are not closures: the team writes "For #N".
for mention in ("For #12", "Part of #12", "See #12", "Refs #12", "#12",
                "Related: #12", "follow-up to #12", "fixes nothing; see #12",
                "Closing #12 is out of scope"):
    check(f"mention {mention!r}", closing_refs(mention), [])
check("no body", closing_refs(None), [])
check("empty body", closing_refs(""), [])

# A keyword must be a whole word.
check("prefix", closing_refs("prefix #4"), [])
check("unfixed", closing_refs("unfixed #4"), [])
check("hyphenated", closing_refs("auto-fix #4"), [])
check("no space", closing_refs("fixes#4"), [])

# Same repository only.
check("qualified", closing_refs(f"Closes {REPO}#21"), [21])
check("qualified, case", closing_refs("Closes Samyama-AI/Samyama-Graph#21"), [21])
check("other repo", closing_refs("Closes samyama-ai/graphrag-rs#52"), [])
check("url", closing_refs(f"Fixes https://github.com/{REPO}/issues/33"), [33])
check("url, other repo", closing_refs("Fixes https://github.com/other/repo/issues/33"), [])
check("mixed", closing_refs(f"Fixes other/repo#1 and fixes #2 and closes {REPO}#3"), [2, 3])

# What GitHub does not read: code and HTML comments. The PR template says
# "e.g. `Closes #123`", and a PR that leaves it in must not close #123.
check("template", closing_refs("> Link the issue, e.g. `Closes #123`."), [])
check("double backticks", closing_refs("``Fixes #5``"), [])
check("fence", closing_refs("```\nFixes #5\n```\nFor #6"), [])
check("tilde fence", closing_refs("~~~text\nFixes #5\n~~~\n"), [])
check("after fence", closing_refs("```\nx\n```\nFixes #8"), [8])
check("html comment", closing_refs("<!-- Closes #5 -->\nFor #6"), [])
check("code then prose", closing_refs("`Closes #5` but fixes #6"), [6])


# ------------------------------------------------------------ the triggers --

for ref in ("promote/dev-to-main-v1.21.0", "release/v1.21.0", "hotfix/x", "dev"):
    check(f"head {ref}", is_promotion_head(ref), True)
for ref in ("fix/1-x", "feat/promote-thing", "developer", "main"):
    check(f"head {ref}", is_promotion_head(ref), False)


# -------------------------------------------------------- the plan, offline --

class FakeGitHub:
    """Promotion #100 brings in dev PRs #10, #11 and #12, and main PR #20."""

    repo = REPO

    def __init__(self):
        self.pr = {"number": 100, "merged_at": "t", "base": {"ref": "main"},
                   "commits": 4}
        self.commit_pulls = {
            "a": [self._p(10, "dev", "Fixes #1. For #2.")],
            "b": [self._p(10, "dev", "Fixes #1. For #2.")],          # same PR twice
            "c": [self._p(11, "dev", "Closes #3, closes #4, resolves #5, fixes #6"),
                  self.pr | {"body": "Fixes #7"}],                     # the promotion itself
            "d": [self._p(20, "main", "Fixes #8"),                    # merged into main
                  self._p(12, "dev", None, merged=False),             # closed unmerged
                  self._p(13, "dev", "Fixes #1")],                    # #1 again
        }
        self.issues = {
            1: self._i(1, "open"),
            3: self._i(3, "closed"),
            4: self._i(4, "open") | {"pull_request": {}},
            6: self._i(6, "open") | {"repository_url": "https://api.github.com/repos/x/y"},
        }
        self.marked = {1}            # an earlier run commented on #1 and stopped
        self.comments: list[tuple[int, str]] = []
        self.closed: list[int] = []

    @staticmethod
    def _p(n, base, body, merged=True):
        return {"number": n, "title": f"pr {n}", "body": body,
                "merged_at": "t" if merged else None, "base": {"ref": base}}

    @staticmethod
    def _i(n, state):
        return {"number": n, "state": state, "title": f"issue {n}",
                "repository_url": f"https://api.github.com/repos/{REPO}"}

    def pull(self, n):
        return self.pr

    def promotion_commits(self, pr):
        return list(self.commit_pulls)

    def pulls_of_commit(self, sha):
        return self.commit_pulls[sha]

    def issue(self, n):
        return self.issues.get(n)

    def has_marker(self, n):
        return n in self.marked

    def comment(self, n, body):
        self.comments.append((n, body))

    def close(self, n):
        self.closed.append(n)


gh = FakeGitHub()
p = plan(gh, 100)
check("dev PRs", [d.number for d in p.dev_prs], [10, 11, 13])
check("actions", [(a.issue, a.dev_pr, a.verdict) for a in p.actions], [
    (1, 10, "close"),
    (3, 11, "skip: already closed"),
    (4, 11, "skip: a pull request"),
    (5, 11, "skip: not found"),
    (6, 11, "skip: transferred"),
])
apply(gh, p)
check("closed", gh.closed, [1])
check("no second comment", gh.comments, [])

gh2 = FakeGitHub()
gh2.marked = set()
apply(gh2, plan(gh2, 100))
check("comment", gh2.comments, [(1, comment_text(10, 100))])
check("comment text", comment_text(10, 100).splitlines()[0],
      "Closed by #10, released to main in #100.")
check("marker", MARKER in comment_text(10, 100), True)

dry = report(p, dry_run=True)
check("dry report", "would close 1" in dry and "| #1 | #10 | would close |" in dry, True)

for state, why in (({"merged_at": None, "base": {"ref": "main"}}, "not merged"),
                   ({"merged_at": "t", "base": {"ref": "dev"}}, "not main")):
    g = FakeGitHub()
    g.pr = {"number": 100, **state}
    try:
        plan(g, 100)
        failures.append(f"refuses {why}: planned anyway")
    except SystemExit:
        pass


if failures:
    print("\n".join(failures))
    sys.exit(1)
print("close_promoted_issues: all checks pass")

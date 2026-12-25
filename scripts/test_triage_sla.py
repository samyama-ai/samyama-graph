#!/usr/bin/env python3
"""The SLA measurement must be wrong in neither direction.

A check that counts a label as a response passes an issue whose reporter heard
nothing; one that counts the weekend fails a Friday issue answered on Monday.
Both have the same shape -- a plausible number -- so each rule is pinned here,
offline, against hand-built issues rather than the live tracker.

Run: python3 scripts/test_triage_sla.py
"""

from __future__ import annotations

import sys
import os
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from triage_sla import (
    TZ,
    Event,
    GitHub,
    Issue,
    PendingWorkflowRun,
    business_days,
    filter_external_items,
    judge,
    policy_publication,
    render,
)

# release-bot has write access, as an app installed on the repo can.
TEAM = {"maint", "release-bot"}
is_maintainer = TEAM.__contains__


def ist(y, mo, d, h=0, mi=0):
    return datetime(y, mo, d, h, mi, tzinfo=TZ)


def issue(at, author="outsider"):
    return Issue(1, "t", author, at.astimezone(timezone.utc), "u")


def ev(kind, actor, at, bot=False, body="Thanks; we are investigating."):
    return Event(kind, actor, bot, at.astimezone(timezone.utc), body)


FAILURES = []


def check(name, cond):
    print(("ok   " if cond else "FAIL ") + name)
    if not cond:
        FAILURES.append(name)


# 2026-10-16 is a Friday, 2026-10-19 the Monday after.
FRI_15 = ist(2026, 10, 16, 15)
NOW = ist(2026, 12, 1)

check("a weekend does not count",
      abs(business_days(FRI_15, ist(2026, 10, 19, 15)) - 1.0) < 1e-9)
check("an issue opened on Saturday starts its clock on Monday",
      business_days(ist(2026, 10, 17, 10), ist(2026, 10, 19, 0)) == 0.0)
check("business days are counted in Asia/Kolkata, not UTC",
      # Sunday 20:00 UTC is Monday 01:30 IST: 1.5 business hours have passed.
      abs(business_days(ist(2026, 10, 18, 23, 59), datetime(2026, 10, 18, 20, tzinfo=timezone.utc))
          - 1.5 / 24) < 1e-9)

v = judge(issue(FRI_15), [ev("comment", "maint", ist(2026, 10, 20, 15))], is_maintainer, FRI_15, NOW)
check("Friday 15:00 answered Tuesday 15:00 is exactly 2 business days, and met",
      abs(v.elapsed_days - 2.0) < 1e-9 and v.met)

v = judge(issue(FRI_15), [ev("comment", "maint", ist(2026, 10, 20, 15, 1))], is_maintainer, FRI_15, NOW)
check("one minute past 2 business days is missed", not v.met and v.status == "missed")

v = judge(issue(FRI_15), [ev("comment", "outsider", ist(2026, 10, 16, 16)),
                          ev("comment", "someone", ist(2026, 10, 16, 17)),
                          ev("comment", "release-bot", ist(2026, 10, 16, 18), bot=True)],
          is_maintainer, FRI_15, NOW)
check("the author, a non-maintainer and a bot -- even one with write access -- are not a response",
      v.response is None and v.status == "no response (missed)")

v = judge(issue(FRI_15), [ev("closed", "maint", ist(2026, 10, 19, 9))], is_maintainer, FRI_15, NOW)
check("a maintainer closing without an explanation is not a response", v.response is None)

v = judge(issue(FRI_15), [ev("closed", "maint", ist(2026, 10, 19, 10)),
                         ev("comment", "maint", ist(2026, 10, 19, 9))], is_maintainer, FRI_15, NOW)
check("an explained closure counts its explanatory comment", v.response is not None and v.response.kind == "comment" and v.met)

v = judge(issue(FRI_15), [ev("comment", "maint", ist(2026, 10, 19, 9), body="  ")],
          is_maintainer, FRI_15, NOW)
check("an empty comment is not an explanation", v.response is None)

v = judge(issue(FRI_15), [ev("closed", "outsider", ist(2026, 10, 16, 16))], is_maintainer, FRI_15, NOW)
check("the author closing their own issue is not a response", v.response is None)

v = judge(issue(FRI_15), [], is_maintainer, FRI_15, ist(2026, 10, 19, 12))
check("an unanswered issue inside its window is waiting, not missed",
      v.met and v.status == "waiting (within SLA)")

v = judge(issue(FRI_15), [], is_maintainer, ist(2026, 10, 17), NOW)
check("an issue opened before the policy took effect is not in scope", not v.in_scope)

v = judge(issue(FRI_15), [], is_maintainer, None, NOW)
check("with no policy on the default branch, nothing is in scope", not v.in_scope)

v = judge(issue(FRI_15), [ev("comment", "maint", ist(2026, 10, 30)),
                          ev("comment", "maint", ist(2026, 10, 16, 16))], is_maintainer, FRI_15, NOW)
check("the earliest response is the one measured, whatever order the API returns",
      v.response.at == ist(2026, 10, 16, 16).astimezone(timezone.utc))

with tempfile.TemporaryDirectory(prefix="triage-policy-history-") as tmp:
    repo = Path(tmp) / "repo"
    repo.mkdir()
    def git(*args, at="2026-10-01T00:00:00+00:00"):
        return subprocess.check_output(
            ["git", "-C", str(repo), "-c", "user.name=Policy test",
             "-c", "user.email=policy@example.invalid", "-c", "commit.gpgsign=false",
             "-c", "core.hooksPath=/dev/null", *args],
            env={**os.environ, "GIT_AUTHOR_DATE": at, "GIT_COMMITTER_DATE": at},
            text=True, stderr=subprocess.PIPE).strip()
    git("init", "-b", "main")
    git("commit", "--allow-empty", "-m", "before policy")
    before = git("rev-parse", "HEAD")
    git("checkout", "-b", "dev")
    (repo / "SUPPORT.md").write_text("First-response policy\n")
    git("add", ".")
    git("commit", "-m", "draft policy", at="2026-10-02T00:00:00+00:00")
    git("checkout", "main")
    git("merge", "--no-ff", "dev", "-m", "publish policy", at="2026-10-22T00:00:00+00:00")
    effective = policy_publication(repo, "main")
    check("a delayed merge starts the policy on publication, not its source commit date",
          effective == datetime(2026, 10, 22, tzinfo=timezone.utc))
    check("an issue opened between drafting and publication is out of scope",
          not judge(issue(ist(2026, 10, 15)), [], is_maintainer, effective, NOW).in_scope)
    check("a branch without the policy has no effective date", policy_publication(repo, before) is None)
    shallow = Path(tmp) / "shallow"
    subprocess.run(["git", "clone", "--quiet", "--depth=1", repo.as_uri(), str(shallow)], check=True)
    try:
        policy_publication(shallow, "HEAD")
    except RuntimeError:
        check("a shallow history cannot silently invent an effective date", True)
    else:
        check("a shallow history cannot silently invent an effective date", False)

# GitHub returns custom role names separately from their underlying access.
for role, permission, expected in (
    ("custom-writer", "write", True), ("custom-admin", "admin", True),
    ("triage", "read", True), ("read", "read", False), ("none", "none", False),
):
    api = GitHub("owner/repo", None)
    api._get = lambda url, r=role, p=permission: ({"role_name": r, "permission": p}, None)
    check(f"role {role} with underlying {permission} is classified correctly",
          api.is_maintainer("person") is expected)

api = GitHub("owner/repo", None)
api._get = lambda url: ({"role_name": "custom-reader", "permission": "read"}, None)
try:
    api.is_maintainer("person")
except RuntimeError:
    check("ambiguous custom read-based roles cannot silently produce an SLA verdict", True)
else:
    check("ambiguous custom read-based roles cannot silently produce an SLA verdict", False)

# --- External PR tracking, PR response kinds & action_required runs (#2660) ---

ext_pr = Issue(
    number=2627,
    title="fix: external contributor PR",
    author="external-contributor",
    created_at=ist(2026, 12, 18, 11, 0).astimezone(timezone.utc),  # Friday 11:00 IST
    url="https://github.com/samyama-ai/samyama-graph/pull/2627",
    is_pr=True,
)
# Checked on Tuesday 2026-12-22 14:00 IST (> 2 business days, 0 comments/reviews):
pr_breach = judge(ext_pr, [], is_maintainer, ist(2026, 10, 1), ist(2026, 12, 22, 14, 0))
check(
    "unanswered external PR past 2 business days is flagged as an SLA breach",
    pr_breach.in_scope and not pr_breach.met and pr_breach.status == "no response (missed)",
)

# PR review (even an approval with empty prose body), inline review_comment, and merge count:
v_rev = judge(
    ext_pr,
    [ev("review", "maint", ist(2026, 12, 21, 10, 0), body="")],
    is_maintainer,
    ist(2026, 10, 1),
    ist(2026, 12, 22, 14, 0),
)
check("a maintainer PR review (even without prose body) counts as first response", v_rev.met and v_rev.response.kind == "review")

v_rc = judge(
    ext_pr,
    [ev("review_comment", "maint", ist(2026, 12, 21, 12, 0), body="Please target dev.")],
    is_maintainer,
    ist(2026, 10, 1),
    ist(2026, 12, 22, 14, 0),
)
check("a maintainer inline PR review comment counts as first response", v_rc.met and v_rc.response.kind == "review_comment")

v_merge = judge(
    ext_pr,
    [ev("merged", "maint", ist(2026, 12, 21, 13, 0), body="merged")],
    is_maintainer,
    ist(2026, 10, 1),
    ist(2026, 12, 22, 14, 0),
)
check("a maintainer merge counts as first response", v_merge.met and v_merge.response.kind == "merged")

# GitHub.issues() includes PRs; filter_external_items skips maintainer PRs and bots
stub_gh = GitHub("owner/repo", None)
stub_routes = {
    "issues?state=all&per_page=100&sort=created&direction=asc": [
        {
            "number": 10,
            "title": "Outside issue",
            "user": {"login": "outsider", "type": "User"},
            "created_at": "2026-12-18T05:30:00Z",
            "html_url": "https://example/issues/10",
        },
        {
            "number": 2627,
            "title": "Outside PR",
            "user": {"login": "outsider", "type": "User"},
            "created_at": "2026-12-18T06:00:00Z",
            "html_url": "https://example/pull/2627",
            "pull_request": {"url": "https://api.example/pulls/2627"},
        },
        {
            "number": 2630,
            "title": "Maintainer PR",
            "user": {"login": "maint", "type": "User"},
            "created_at": "2026-12-18T07:00:00Z",
            "html_url": "https://example/pull/2630",
            "pull_request": {"url": "https://api.example/pulls/2630"},
        },
        {
            "number": 2631,
            "title": "Dependabot PR",
            "user": {"login": "dependabot[bot]", "type": "Bot"},
            "created_at": "2026-12-18T08:00:00Z",
            "html_url": "https://example/pull/2631",
            "pull_request": {"url": "https://api.example/pulls/2631"},
        },
    ],
    "issues/2627/comments?per_page=100": [],
    "pulls/2627/reviews?per_page=100": [
        {
            "user": {"login": "maint", "type": "User"},
            "state": "COMMENTED",
            "body": "LGTM once rebased onto dev",
            "submitted_at": "2026-12-19T10:00:00Z",
        }
    ],
    "pulls/2627/comments?per_page=100": [],
    "pulls/2627": {"merged_at": None, "merged_by": None},
    "actions/runs?status=action_required&per_page=100": {
        "total_count": 1,
        "workflow_runs": [
            {
                "id": 999123,
                "name": "CI",
                "actor": {"login": "outsider"},
                "head_branch": "fix/typo",
                "created_at": "2026-12-18T06:01:00Z",
                "html_url": "https://example/actions/runs/999123",
            }
        ],
    },
}
stub_gh._get = lambda url: (stub_routes[url], None)
fetched_items = stub_gh.issues()
ext_items = filter_external_items(fetched_items, {"maint"})
check(
    "GitHub.issues() keeps outside issues and outside PRs while excluding maintainer and bot PRs",
    [(i.number, i.is_pr) for i in ext_items] == [(10, False), (2627, True)],
)
pr_events = stub_gh.events(2627, is_pr=True)
check(
    "GitHub.events(is_pr=True) collects PR reviews",
    len(pr_events) == 1 and pr_events[0].kind == "review" and pr_events[0].actor == "maint",
)
pending = stub_gh.action_required_runs()
rendered = render([pr_breach], ist(2026, 10, 1).astimezone(timezone.utc), pending)
check(
    "render() surfaces action_required fork workflow runs and PR rows",
    "action_required`): 1" in rendered and "CI #999123" in rendered and "| PR |" in rendered,
)

if FAILURES:
    print(f"\n{len(FAILURES)} failed")
    sys.exit(1)
print("\nall passed")

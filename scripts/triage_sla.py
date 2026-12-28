#!/usr/bin/env python3
"""Measure the first-response SLA that SUPPORT.md promises (DX-11, #1785).

The promise: an issue opened by someone outside the maintainer team gets a first
response within 2 business days. A promise nobody measures is a sentence, so
this reads the issue tracker and reports, for every such issue, how long the
first response took -- and exits non-zero if any issue opened since the policy
took effect missed it.

Who is a maintainer. Anyone whose role on this repository is triage or higher,
asked per person through the collaborator-permission endpoint. Not the
`author_association` field on issues: this organisation has no public members,
and a workflow's GITHUB_TOKEN cannot see private membership, so in CI every
maintainer would come back `CONTRIBUTOR` and every team issue would look like
an outside report. If the lookup finds no maintainer at all among the authors,
it is the lookup that is broken, and the script stops rather than report.

What counts as a response. A non-empty comment by a maintainer other than the
reporter, including the explanation accompanying a closure. A silent closure,
label, an
assignment or a milestone does not notify anyone, so it is not a response to
the person waiting, even though it is triage. Bot comments do not count.

Business days are Monday to Friday in Asia/Kolkata, where the maintainers are.
Public holidays are not excluded, which makes the measured promise stricter
than the written one, never looser.

When the policy took effect. The first-parent integration commit that added
SUPPORT.md to the default branch, rather than its earlier development-branch
commit. Issues opened before then are reported for the record but
cannot fail the check: the policy was not a promise yet.

Run:  GITHUB_TOKEN=$(gh auth token) python3 scripts/triage_sla.py
Test: python3 scripts/test_triage_sla.py
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import re
import sys
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from pathlib import Path

REPO = "samyama-ai/samyama-graph"
POLICY_FILE = "SUPPORT.md"
SLA_BUSINESS_DAYS = 2
TZ = ZoneInfo("Asia/Kolkata")
MAINTAINER_ROLES = {"admin", "maintain", "write", "triage"}


# ---------------------------------------------------------------- the rules --

def business_seconds(start: datetime, end: datetime) -> float:
    """Seconds between two instants that fall on a Monday-to-Friday in TZ."""
    if end <= start:
        return 0.0
    total = 0.0
    cur = start.astimezone(TZ)
    end = end.astimezone(TZ)
    while cur < end:
        next_midnight = (cur + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        stop = min(next_midnight, end)
        if cur.weekday() < 5:
            total += (stop - cur).total_seconds()
        cur = stop
    return total


def business_days(start: datetime, end: datetime) -> float:
    return business_seconds(start, end) / 86400.0


@dataclass
class Issue:
    number: int
    title: str
    author: str
    created_at: datetime
    url: str
    is_pr: bool = False
    author_is_bot: bool = False


@dataclass
class Event:
    """An issue/PR response or lifecycle action, reduced to who did it and when."""
    kind: str          # "comment" | "review" | "review_comment" | "merged" | "closed"
    actor: str
    actor_is_bot: bool
    at: datetime
    body: str = ""


@dataclass
class PendingWorkflowRun:
    """A fork workflow run held in `action_required` awaiting maintainer approval (#2660)."""
    run_id: int
    name: str
    actor: str
    head_branch: str
    created_at: datetime
    url: str


def first_response(issue: Issue, events: list[Event], is_maintainer) -> Event | None:
    """The earliest event that counts as a response under the policy, if any.

    Qualifying maintainer actions (#1785, #2660):
    - `comment`: non-empty issue/PR conversation comment (including commented closure)
    - `review`: a submitted PR review in any state (APPROVED, CHANGES_REQUESTED, COMMENTED)
    - `review_comment`: a non-empty inline code review comment on a PR diff
    - `merged`: merging the contributor's PR
    A silent `closed` event without an explanatory comment does not count.
    """
    for e in sorted(events, key=lambda e: e.at):
        if e.actor_is_bot or e.actor == issue.author:
            continue
        if e.kind in ("comment", "review_comment"):
            if not e.body.strip():
                continue
        elif e.kind in ("review", "merged"):
            pass
        else:
            continue
        if is_maintainer(e.actor):
            return e
    return None


@dataclass
class Verdict:
    issue: Issue
    response: Event | None
    elapsed_days: float      # to the response, or to `now` if there is none
    in_scope: bool           # opened on or after the policy took effect

    @property
    def met(self) -> bool:
        return self.elapsed_days <= SLA_BUSINESS_DAYS

    @property
    def status(self) -> str:
        if self.response is None:
            return "waiting (within SLA)" if self.met else "no response (missed)"
        return "met" if self.met else "missed"


def judge(issue: Issue, events: list[Event], is_maintainer, effective: datetime | None,
          now: datetime) -> Verdict:
    r = first_response(issue, events, is_maintainer)
    elapsed = business_days(issue.created_at, r.at if r else now)
    in_scope = effective is not None and issue.created_at >= effective
    return Verdict(issue, r, elapsed, in_scope)


# --------------------------------------------------------------- GitHub I/O --

def _ts(s: str) -> datetime:
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def policy_publication(repo_root: Path, ref: str) -> datetime | None:
    """Find the policy's entry onto the default branch's first-parent history."""
    def git(*args):
        return subprocess.check_output(["git", "-C", str(repo_root), *args],
                                       text=True, stderr=subprocess.PIPE, timeout=60).strip()

    if git("rev-parse", "--is-shallow-repository") == "true":
        raise RuntimeError("policy publication needs full Git history; fetch with depth 0")
    git("rev-parse", "--verify", f"{ref}^{{commit}}")
    present = subprocess.run(["git", "-C", str(repo_root), "cat-file", "-e",
                              f"{ref}:{POLICY_FILE}"], capture_output=True, timeout=60)
    if present.returncode:
        return None
    dates = git("log", "--first-parent", "--diff-merges=first-parent", "--diff-filter=A",
                "--reverse", "--format=%cI", ref, "--", POLICY_FILE).splitlines()
    if not dates:
        raise RuntimeError("could not locate the policy's introduction on the default branch")
    return datetime.fromisoformat(dates[0]).astimezone(timezone.utc)


class GitHub:
    def __init__(self, repo: str, token: str | None):
        self.repo = repo
        self.token = token
        self._roles: dict[str, tuple[str, str]] = {}

    def _get(self, url: str):
        if not url.startswith("https://"):
            url = f"https://api.github.com/repos/{self.repo}/{url}"
        req = urllib.request.Request(url, headers={
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            **({"Authorization": f"Bearer {self.token}"} if self.token else {}),
        })
        # A page of issues is ~600 KB of bodies, and a truncated read
        # (IncompleteRead) or a 5xx is a network fact, not a missed SLA. Retry
        # those; a 4xx is an answer and is raised.
        for attempt in range(4):
            try:
                with urllib.request.urlopen(req, timeout=60) as resp:
                    link = resp.headers.get("Link", "")
                    nxt = re.search(r'<([^>]+)>;\s*rel="next"', link)
                    return json.load(resp), (nxt.group(1) if nxt else None)
            except urllib.error.HTTPError as e:
                if e.code < 500 or attempt == 3:
                    raise
            except (http.client.IncompleteRead, urllib.error.URLError, TimeoutError):
                if attempt == 3:
                    raise
            time.sleep(2 ** attempt)

    def pages(self, path: str, list_key: str | None = None):
        url = path
        while url:
            data, url = self._get(url)
            items = data.get(list_key, []) if list_key else data
            yield from items

    def issues(self) -> list[Issue]:
        """All issues and pull requests in creation order (#1785, #2660)."""
        out = []
        for it in self.pages("issues?state=all&per_page=100&sort=created&direction=asc"):
            user = it.get("user") or {}
            out.append(Issue(
                number=it["number"],
                title=it["title"],
                author=user.get("login") or "ghost",
                created_at=_ts(it["created_at"]),
                url=it["html_url"],
                is_pr="pull_request" in it,
                author_is_bot=(user.get("type") == "Bot"),
            ))
        return out

    def events(self, number: int, is_pr: bool = False) -> list[Event]:
        out = []
        for c in self.pages(f"issues/{number}/comments?per_page=100"):
            user = c.get("user") or {}
            out.append(Event("comment", user.get("login") or "ghost", user.get("type") == "Bot",
                             _ts(c["created_at"]), c.get("body") or ""))
        if is_pr:
            for r in self.pages(f"pulls/{number}/reviews?per_page=100"):
                submitted = r.get("submitted_at")
                user = r.get("user") or {}
                state = (r.get("state") or "").upper()
                if not submitted or state == "PENDING":
                    continue
                out.append(Event("review", user.get("login") or "ghost", user.get("type") == "Bot",
                                 _ts(submitted), r.get("body") or state))
            for rc in self.pages(f"pulls/{number}/comments?per_page=100"):
                user = rc.get("user") or {}
                out.append(Event("review_comment", user.get("login") or "ghost",
                                 user.get("type") == "Bot", _ts(rc["created_at"]),
                                 rc.get("body") or ""))
            pr, _ = self._get(f"pulls/{number}")
            if pr.get("merged_at") and pr.get("merged_by"):
                mb = pr["merged_by"]
                out.append(Event("merged", mb.get("login") or "ghost", mb.get("type") == "Bot",
                                 _ts(pr["merged_at"]), "merged"))
        return out

    def action_required_runs(self) -> list[PendingWorkflowRun]:
        """Fork workflow runs awaiting maintainer approval (`status=action_required`, #2660)."""
        out = []
        for run in self.pages("actions/runs?status=action_required&per_page=100",
                              list_key="workflow_runs"):
            actor = (run.get("actor") or {}).get("login") or "unknown"
            out.append(PendingWorkflowRun(
                run_id=run["id"],
                name=run.get("name") or "workflow",
                actor=actor,
                head_branch=run.get("head_branch") or "",
                created_at=_ts(run["created_at"]),
                url=run.get("html_url") or "",
            ))
        return out

    def is_maintainer(self, login: str) -> bool:
        if login not in self._roles:
            try:
                data, _ = self._get(f"collaborators/{login}/permission")
            except urllib.error.HTTPError as e:
                if e.code != 404:   # a deleted account ("ghost") has no role; anything else is real
                    raise
                data = {}
            self._roles[login] = (data.get("role_name") or "", data.get("permission") or "none")
        role, permission = self._roles[login]
        if role in MAINTAINER_ROLES or permission in MAINTAINER_ROLES:
            return True
        if role not in {"", "none", "read"}:
            # A custom read-based role can carry additional triage capabilities.
            # This endpoint does not expose them; refuse an inaccurate report.
            raise RuntimeError(f"cannot determine triage access for custom role {role!r} "
                               f"held by {login}; underlying permission is {permission!r}")
        return False

    def policy_effective(self) -> datetime | None:
        info, _ = self._get(f"https://api.github.com/repos/{self.repo}")
        branch = info["default_branch"]
        repo_root = Path(__file__).resolve().parents[1]
        ref = "refs/triage-sla/default"
        subprocess.run(["git", "-C", str(repo_root), "fetch", "--quiet", "--no-tags",
                        f"https://github.com/{self.repo}.git", f"+refs/heads/{branch}:{ref}"],
                       check=True, capture_output=True, timeout=120)
        return policy_publication(repo_root, ref)


# ------------------------------------------------------------------ report --

def filter_external_items(items: list[Issue], team: set[str]) -> list[Issue]:
    """Keep issues and PRs opened by human contributors outside the maintainer team (#2660)."""
    return [i for i in items if i.author not in team and not i.author_is_bot]


def render(verdicts: list[Verdict], effective: datetime | None,
           pending_runs: list[PendingWorkflowRun] | None = None) -> str:
    lines = ["## First-response SLA (SUPPORT.md, DX-11)", ""]
    if effective is None:
        lines.append(f"Not in effect: `{POLICY_FILE}` is not on the default branch yet. "
                     "Nothing below can fail the check.")
    else:
        lines.append(f"In effect since {effective:%Y-%m-%d %H:%M} UTC.")
    lines += ["", (f"Target: a first response within {SLA_BUSINESS_DAYS} business days "
                   "(Mon-Fri, Asia/Kolkata) on issues and pull requests opened by people without triage access."), ""]
    if pending_runs:
        run_links = ", ".join(
            f"[{r.name} #{r.run_id} (@{r.actor}, `{r.head_branch}`)]({r.url})"
            for r in pending_runs
        )
        lines += [f"Pending fork CI approvals (`action_required`): {len(pending_runs)} — {run_links}", ""]
    else:
        lines += ["Pending fork CI approvals (`action_required`): 0", ""]
    if not verdicts:
        lines.append("No issues or pull requests from outside the maintainer team.")
        return "\n".join(lines)
    lines += ["| Item | Kind | Opened | First response | Business days | Status | Counts |",
              "|---|---|---|---|---:|---|---|"]
    for v in verdicts:
        kind = "PR" if v.issue.is_pr else "Issue"
        resp = f"{v.response.kind} by @{v.response.actor}, {v.response.at:%Y-%m-%d}" if v.response else "--"
        lines.append(f"| [#{v.issue.number}]({v.issue.url}) {v.issue.title[:60]} "
                     f"| {kind} | {v.issue.created_at:%Y-%m-%d} | {resp} | {v.elapsed_days:.1f} "
                     f"| {v.status} | {'yes' if v.in_scope else 'before policy'} |")
    scoped = [v for v in verdicts if v.in_scope]
    if scoped:
        met = sum(v.met for v in scoped)
        lines += ["", f"Since the policy took effect: {met} of {len(scoped)} met."]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--repo", default=REPO)
    ap.add_argument("--since", help="override the effective date (YYYY-MM-DD, UTC); for trying it out")
    args = ap.parse_args(argv)

    gh = GitHub(args.repo, os.environ.get("GITHUB_TOKEN"))
    now = datetime.now(timezone.utc)
    try:
        effective = (datetime.strptime(args.since, "%Y-%m-%d").replace(tzinfo=timezone.utc)
                     if args.since else gh.policy_effective())
        issues = gh.issues()
        human_authors = sorted({i.author for i in issues if not i.author_is_bot})
        team = {a for a in human_authors if gh.is_maintainer(a)}
        if human_authors and not team:
            print("error: no issue/PR author resolved as a maintainer -- the permission lookup is "
                  "not seeing roles, so every item would look external. Refusing to report.",
                  file=sys.stderr)
            return 2
        external = filter_external_items(issues, team)
        verdicts = [
            judge(i, gh.events(i.number, is_pr=i.is_pr), gh.is_maintainer, effective, now)
            for i in external
        ]
        pending_runs = gh.action_required_runs()
    except urllib.error.HTTPError as e:
        print(f"error: GitHub API {e.code} on {e.url}: {e.read()[:200]!r}", file=sys.stderr)
        return 2
    except (http.client.IncompleteRead, urllib.error.URLError, TimeoutError) as e:
        # Exit 2, not 1: "could not measure" must not read as "missed".
        print(f"error: could not read the issue tracker: {e!r}", file=sys.stderr)
        return 2
    except (OSError, RuntimeError, subprocess.SubprocessError) as e:
        print(f"error: could not measure SLA: {e}", file=sys.stderr)
        return 2

    report = render(verdicts, effective, pending_runs)
    print(report)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as f:
            f.write(report + "\n")
    missed = [v for v in verdicts if v.in_scope and not v.met]
    return 1 if missed else 0


if __name__ == "__main__":
    sys.exit(main())

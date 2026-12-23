#!/usr/bin/env python3
"""Close the issues a promotion to main resolves (#2669).

Pull requests merge into `dev`. GitHub acts on a closing keyword ("Closes #12")
only when the pull request merges into the default branch, so a dev PR that
says "Fixes #12" leaves #12 open -- and when the work reaches `main` it arrives
inside a `promote/*` PR whose own body names none of those issues. This script
does what GitHub would have done had the dev PR merged into main directly.

For one merged promotion PR (base `main`) it:

1. lists the commits the promotion brought in (the PR's commit list; the
   compare API past 250 commits, where that list stops);
2. maps each commit to the pull requests that contain it and keeps those that
   were merged into `dev`;
3. reads each such dev PR's body for closing keywords -- close, closes, closed,
   fix, fixes, fixed, resolve, resolves, resolved -- followed by `#N`,
   `samyama-ai/samyama-graph#N` or this repository's issue URL;
4. for every referenced issue that is still open and is an issue, not a pull
   request, comments "Closed by #<dev PR>, released to main in #<promotion>."
   and closes it as completed.

What does not close an issue. A mention: "For #N", "Part of #N", "See #N", a
`#N` in a title or a commit message. A reference to another repository. A
keyword inside a code span, a fenced block or an HTML comment -- the PR
template's "e.g. `Closes #123`" must not close #123. A keyword followed by a
list ("Fixes #1, #2") closes the first only, as on GitHub.

Running it twice changes nothing the second time: a closed issue is skipped,
and an open one that already carries this script's comment is closed without
commenting again.

Run:  GITHUB_TOKEN=$(gh auth token) python3 scripts/close_promoted_issues.py --pr 2644 --dry-run
Test: python3 scripts/test_close_promoted_issues.py
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field

REPO = "samyama-ai/samyama-graph"
MARKER = "<!-- close-promoted-issues -->"
KEYWORDS = ("close", "closes", "closed", "fix", "fixes", "fixed",
            "resolve", "resolves", "resolved")
# The PR commits endpoint returns at most this many commits.
PR_COMMITS_CAP = 250


# ---------------------------------------------------------------- the rules --

_FENCE = re.compile(r"^[ \t]*(```|~~~).*?^[ \t]*\1[^\n]*$", re.S | re.M)
_HTML_COMMENT = re.compile(r"<!--.*?-->", re.S)
_CODE_SPAN = re.compile(r"(`+)(?!`).*?(?<!`)\1(?!`)", re.S)


def strip_non_prose(body: str) -> str:
    """Remove the parts of Markdown GitHub does not read references from."""
    body = _FENCE.sub(" ", body)
    body = _HTML_COMMENT.sub(" ", body)
    return _CODE_SPAN.sub(" ", body)


def _ref_pattern() -> re.Pattern[str]:
    kw = "|".join(sorted(KEYWORDS, key=len, reverse=True))
    target = (
        r"(?:https?://github\.com/(?P<uowner>[\w-]+)/(?P<uname>[\w.-]+)/issues/(?P<unum>\d+)\b"
        r"|(?P<owner>[\w-]+)/(?P<name>[\w.-]+)#(?P<qnum>\d+)\b"
        r"|#(?P<num>\d+)\b)"
    )
    # The keyword must start a word ("prefix #3" is not "fix #3") and may be
    # followed by a colon, as GitHub allows ("Fixes: #3").
    return re.compile(r"(?<![\w/#-])(?:" + kw + r")\s*:?\s+" + target, re.I)


def closing_refs(body: str | None, repo: str = REPO) -> list[int]:
    """Issue numbers in `repo` that `body` closes, in order, without repeats."""
    if not body:
        return []
    want = repo.lower()
    out: list[int] = []
    for m in _ref_pattern().finditer(strip_non_prose(body)):
        if m.group("num"):
            n = int(m.group("num"))
        elif m.group("qnum"):
            if f"{m.group('owner')}/{m.group('name')}".lower() != want:
                continue
            n = int(m.group("qnum"))
        else:
            if f"{m.group('uowner')}/{m.group('uname')}".lower() != want:
                continue
            n = int(m.group("unum"))
        if n not in out:
            out.append(n)
    return out


def is_promotion_head(ref: str) -> bool:
    """Head branches that carry dev's work into main."""
    return ref == "dev" or ref.startswith(("promote/", "release/", "hotfix/"))


@dataclass
class DevPR:
    number: int
    title: str
    body: str


@dataclass
class Action:
    issue: int
    dev_pr: int
    verdict: str          # "close", or why it was skipped
    title: str = ""


@dataclass
class Plan:
    promotion: int
    dev_prs: list[DevPR] = field(default_factory=list)
    actions: list[Action] = field(default_factory=list)


def comment_text(dev_pr: int, promotion: int) -> str:
    return f"Closed by #{dev_pr}, released to main in #{promotion}.\n\n{MARKER}"


# ---------------------------------------------------------------- the API --

class GitHub:
    def __init__(self, repo: str, token: str | None):
        self.repo = repo
        self.token = token

    def _req(self, method: str, url: str, payload: dict | None = None):
        if not url.startswith("https://"):
            url = f"https://api.github.com/repos/{self.repo}/{url}"
        data = json.dumps(payload).encode() if payload is not None else None
        req = urllib.request.Request(url, data=data, method=method, headers={
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            **({"Authorization": f"Bearer {self.token}"} if self.token else {}),
            **({"Content-Type": "application/json"} if data else {}),
        })
        # A 5xx or a truncated read is the network; a 4xx is an answer.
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

    def get(self, path: str):
        return self._req("GET", path)[0]

    def pages(self, path: str):
        url = path
        while url:
            data, url = self._req("GET", url)
            yield from data

    def pull(self, n: int) -> dict:
        return self.get(f"pulls/{n}")

    def promotion_commits(self, pr: dict) -> list[str]:
        n = pr["number"]
        if pr.get("commits", 0) <= PR_COMMITS_CAP:
            return [c["sha"] for c in self.pages(f"pulls/{n}/commits?per_page=100")]
        base, head = pr["base"]["sha"], pr["head"]["sha"]
        shas: list[str] = []
        page = 1
        while True:
            data = self.get(f"compare/{base}...{head}?per_page=100&page={page}")
            chunk = [c["sha"] for c in data.get("commits", [])]
            shas += chunk
            if len(chunk) < 100 or len(shas) >= data.get("total_commits", 0):
                return shas
            page += 1

    def pulls_of_commit(self, sha: str) -> list[dict]:
        return list(self.pages(f"commits/{sha}/pulls?per_page=100"))

    def issue(self, n: int) -> dict | None:
        try:
            return self.get(f"issues/{n}")
        except urllib.error.HTTPError as e:
            if e.code in (404, 410):
                return None
            raise

    def has_marker(self, n: int) -> bool:
        return any(MARKER in (c.get("body") or "")
                   for c in self.pages(f"issues/{n}/comments?per_page=100"))

    def comment(self, n: int, body: str) -> None:
        self._req("POST", f"issues/{n}/comments", {"body": body})

    def close(self, n: int) -> None:
        self._req("PATCH", f"issues/{n}", {"state": "closed", "state_reason": "completed"})


# ---------------------------------------------------------------- the plan --

def dev_prs_in(gh: GitHub, pr: dict, dev_branch: str) -> list[DevPR]:
    found: dict[int, DevPR] = {}
    for sha in gh.promotion_commits(pr):
        for p in gh.pulls_of_commit(sha):
            if p["number"] in found or p["number"] == pr["number"]:
                continue
            if p.get("merged_at") and p["base"]["ref"] == dev_branch:
                found[p["number"]] = DevPR(p["number"], p.get("title") or "", p.get("body") or "")
    return sorted(found.values(), key=lambda d: d.number)


def plan(gh: GitHub, promotion: int, dev_branch: str = "dev") -> Plan:
    pr = gh.pull(promotion)
    if not pr.get("merged_at"):
        raise SystemExit(f"#{promotion} is not merged; nothing has been released.")
    if pr["base"]["ref"] != "main":
        raise SystemExit(f"#{promotion} merged into {pr['base']['ref']}, not main.")
    out = Plan(promotion, dev_prs_in(gh, pr, dev_branch))
    seen: set[int] = set()
    for d in out.dev_prs:
        for n in closing_refs(d.body, gh.repo):
            if n in seen:
                continue
            seen.add(n)
            it = gh.issue(n)
            if it is None:
                out.actions.append(Action(n, d.number, "skip: not found"))
            elif "pull_request" in it:
                out.actions.append(Action(n, d.number, "skip: a pull request", it.get("title", "")))
            elif not it.get("repository_url", "").lower().endswith("/" + gh.repo.lower()) \
                    or it.get("number") != n:
                out.actions.append(Action(n, d.number, "skip: transferred", it.get("title", "")))
            elif it.get("state") != "open":
                out.actions.append(Action(n, d.number, "skip: already closed", it.get("title", "")))
            else:
                out.actions.append(Action(n, d.number, "close", it.get("title", "")))
    return out


def apply(gh: GitHub, p: Plan) -> None:
    for a in p.actions:
        if a.verdict != "close":
            continue
        if not gh.has_marker(a.issue):
            gh.comment(a.issue, comment_text(a.dev_pr, p.promotion))
        gh.close(a.issue)


def report(p: Plan, dry_run: bool) -> str:
    verb = "would close" if dry_run else "closed"
    closing = [a for a in p.actions if a.verdict == "close"]
    lines = [
        f"### Issues closed by promotion #{p.promotion}" + (" (dry run)" if dry_run else ""),
        "",
        f"{len(p.dev_prs)} dev pull requests in the promotion; "
        f"{len(p.actions)} closing references; {verb} {len(closing)}.",
        "",
    ]
    if p.actions:
        lines += ["| Issue | Dev PR | Outcome | Title |", "|---|---|---|---|"]
        for a in p.actions:
            outcome = verb if a.verdict == "close" else a.verdict
            title = a.title.replace("|", "\\|")
            lines.append(f"| #{a.issue} | #{a.dev_pr} | {outcome} | {title} |")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", REPO))
    ap.add_argument("--pr", type=int, required=True, help="the merged promotion PR into main")
    ap.add_argument("--dev-branch", default="dev")
    ap.add_argument("--dry-run", action="store_true", help="report, change nothing")
    args = ap.parse_args(argv)

    gh = GitHub(args.repo, os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN"))
    p = plan(gh, args.pr, args.dev_branch)
    if not args.dry_run:
        apply(gh, p)
    text = report(p, args.dry_run)
    print(text)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())

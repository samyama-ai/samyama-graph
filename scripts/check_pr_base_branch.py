#!/usr/bin/env python3
"""Guard pull-request base branches and warn on main-contaminated diffs (#2659).

All normal contributor and engineering pull requests (`feat/*`, `fix/*`,
`docs/*`, `test/*`, `refactor/*`, `ci/*`, `chore/*`, etc.) must target `dev`
first and reach `main` through a release promotion.

Rules:
1. Non-`pull_request` events (`push`, `merge_group`, `workflow_dispatch`) pass.
2. On `pull_request`, targeting `main` is rejected unless the head branch name
   matches `promote/*`, `release/*`, or `hotfix/*`.
3. On `pull_request` targeting a non-`main` branch (e.g. `dev`), if git history
   is available and `BASE_SHA..HEAD_SHA` contains commits that are already on
   `origin/main` (or `main`) but not on `BASE_SHA`, emit a non-fatal GitHub
   Actions `::warning::` explaining how to rebase onto `upstream/dev`.
"""

from __future__ import annotations

import argparse
import dataclasses
import os
import pathlib
import re
import subprocess
import sys
from typing import Iterable, List, Optional, Sequence

ALLOWED_MAIN_HEAD_RE = re.compile(r"^(promote|release|hotfix)/.+")


@dataclasses.dataclass(frozen=True)
class CheckOutcome:
    ok: bool
    errors: List[str]
    warnings: List[str]


def is_allowed_on_main(head_ref: str) -> bool:
    return bool(ALLOWED_MAIN_HEAD_RE.match(head_ref.strip()))


def _git_rev_list(repo_dir: pathlib.Path, rev_range: str) -> Optional[List[str]]:
    proc = subprocess.run(
        ["git", "rev-list", rev_range],
        cwd=str(repo_dir),
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        return None
    return [line.strip() for line in proc.stdout.splitlines() if line.strip()]


def _git_ref_exists(repo_dir: pathlib.Path, ref: str) -> bool:
    if not ref:
        return False
    proc = subprocess.run(
        ["git", "cat-file", "-e", f"{ref}^{{commit}}"],
        cwd=str(repo_dir),
        capture_output=True,
        text=True,
        check=False,
    )
    return proc.returncode == 0


def find_main_only_commits_in_pr(
    repo_dir: pathlib.Path,
    base_sha: str,
    head_sha: str,
    main_refs: Sequence[str] = ("origin/main", "refs/remotes/origin/main", "main"),
) -> List[str]:
    """Return commits in base_sha..head_sha that are already on main but not base_sha."""
    if not base_sha or not head_sha:
        return []
    if not (_git_ref_exists(repo_dir, base_sha) and _git_ref_exists(repo_dir, head_sha)):
        return []

    main_ref = next((r for r in main_refs if _git_ref_exists(repo_dir, r)), None)
    if main_ref is None:
        return []

    pr_commits = _git_rev_list(repo_dir, f"{base_sha}..{head_sha}")
    main_only = _git_rev_list(repo_dir, f"{base_sha}..{main_ref}")
    if not pr_commits or not main_only:
        return []

    main_only_set = set(main_only)
    return [sha for sha in pr_commits if sha in main_only_set]


def evaluate_pr_base(
    event: str,
    base_ref: str,
    head_ref: str,
    *,
    repo_dir: Optional[pathlib.Path] = None,
    base_sha: str = "",
    head_sha: str = "",
    main_refs: Sequence[str] = ("origin/main", "refs/remotes/origin/main", "main"),
) -> CheckOutcome:
    if event != "pull_request":
        return CheckOutcome(ok=True, errors=[], warnings=[])

    base = base_ref.strip()
    head = head_ref.strip()

    if base == "main" and not is_allowed_on_main(head):
        msg = (
            f"Pull request head branch '{head or '<unknown>'}' targets 'main', "
            "which is reserved for 'promote/*', 'release/*', and 'hotfix/*' branches. "
            "Contributor and feature/fix PRs must target 'dev'. "
            "If you branched off 'main', rebase onto 'dev' first:\n"
            "  git fetch upstream\n"
            f"  git rebase --onto upstream/dev upstream/main\n"
            f"  git push --force-with-lease origin {head or '<your-branch>'}\n"
            "Then edit this Pull Request on GitHub and change the base branch dropdown from 'main' to 'dev'."
        )
        return CheckOutcome(ok=False, errors=[msg], warnings=[])

    warnings: List[str] = []
    if base and base != "main" and repo_dir is not None:
        leaked = find_main_only_commits_in_pr(
            repo_dir,
            base_sha=base_sha,
            head_sha=head_sha,
            main_refs=main_refs,
        )
        if leaked:
            sample = ", ".join(s[:8] for s in leaked[:5])
            suffix = "" if len(leaked) <= 5 else f", ... (+{len(leaked) - 5} more)"
            warnings.append(
                f"This PR targeting '{base}' includes {len(leaked)} commit(s) that are on 'main' "
                f"but not on '{base}' ({sample}{suffix}). "
                "This usually happens when a branch was cut from 'main' and retargeted to 'dev' without rebasing. "
                "To strip 'main'-only commits, run: "
                "git fetch upstream && git rebase --onto upstream/dev upstream/main && "
                f"git push --force-with-lease origin {head or '<your-branch>'}"
            )

    return CheckOutcome(ok=True, errors=[], warnings=warnings)


def _emit_github_annotation(kind: str, message: str) -> None:
    escaped = message.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    print(f"::{kind}::{escaped}")


def main(argv: Optional[Iterable[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--event", default=os.environ.get("EVENT", ""))
    parser.add_argument("--base-ref", default=os.environ.get("BASE_REF", ""))
    parser.add_argument("--head-ref", default=os.environ.get("HEAD_REF", ""))
    parser.add_argument("--base-sha", default=os.environ.get("BASE_SHA", ""))
    parser.add_argument("--head-sha", default=os.environ.get("HEAD_SHA", ""))
    parser.add_argument(
        "--repo-dir",
        default=os.environ.get("GITHUB_WORKSPACE", "."),
        help="Git workspace directory used to detect main-only commits in a dev PR.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)

    repo_dir = pathlib.Path(args.repo_dir) if args.repo_dir else None
    outcome = evaluate_pr_base(
        event=args.event,
        base_ref=args.base_ref,
        head_ref=args.head_ref,
        repo_dir=repo_dir,
        base_sha=args.base_sha,
        head_sha=args.head_sha,
    )

    for warning in outcome.warnings:
        _emit_github_annotation("warning", warning)
        print(f"WARNING: {warning}", file=sys.stderr)

    for error in outcome.errors:
        _emit_github_annotation("error", error)
        print(f"ERROR: {error}", file=sys.stderr)

    if outcome.ok:
        print(
            f"base-branch guard ok (event={args.event!r}, base={args.base_ref!r}, head={args.head_ref!r})"
        )
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())

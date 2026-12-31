#!/usr/bin/env python3
"""Offline unit tests for scripts/check_pr_base_branch.py (#2659)."""

from __future__ import annotations

import pathlib
import re
import subprocess
import tempfile
import unittest

import check_pr_base_branch as guard


def _git(cwd: pathlib.Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        check=True,
        capture_output=True,
        text=True,
    )
    return proc.stdout.strip()


class CheckPrBaseBranchTests(unittest.TestCase):
    def test_non_pull_request_events_pass(self) -> None:
        for event in ("push", "merge_group", "workflow_dispatch"):
            outcome = guard.evaluate_pr_base(event, base_ref="main", head_ref="feat/x")
            self.assertTrue(outcome.ok, event)
            self.assertEqual(outcome.errors, [])

    def test_feature_and_fix_branches_targeting_main_fail_with_rebase_guidance(self) -> None:
        for head in (
            "feat/2628-something",
            "fix/short-description",
            "docs/readme-typo",
            "main",
            "patch-1",
            "release",
            "promote/",
            "hotfix/",
        ):
            outcome = guard.evaluate_pr_base("pull_request", base_ref="main", head_ref=head)
            self.assertFalse(outcome.ok, head)
            self.assertEqual(len(outcome.errors), 1)
            self.assertIn("targets 'main'", outcome.errors[0])
            self.assertIn("git rebase --onto upstream/dev upstream/main", outcome.errors[0])

    def test_promote_release_and_hotfix_branches_targeting_main_pass(self) -> None:
        for head in (
            "promote/dev-to-main-v1.22.0",
            "release/v1.22.0",
            "hotfix/main-cve-fix",
        ):
            outcome = guard.evaluate_pr_base("pull_request", base_ref="main", head_ref=head)
            self.assertTrue(outcome.ok, head)
            self.assertEqual(outcome.errors, [])

    def test_any_branch_targeting_dev_passes(self) -> None:
        for head in ("feat/new-op", "fix/bug", "patch-1", "main"):
            outcome = guard.evaluate_pr_base("pull_request", base_ref="dev", head_ref=head)
            self.assertTrue(outcome.ok, head)
            self.assertEqual(outcome.errors, [])

    def test_warns_when_pr_into_dev_carries_main_only_commits(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = pathlib.Path(tmp)
            _git(repo, "init", "-b", "dev")
            _git(repo, "config", "user.email", "test@example.com")
            _git(repo, "config", "user.name", "Test")

            (repo / "base.txt").write_text("base\n", encoding="utf-8")
            _git(repo, "add", "base.txt")
            _git(repo, "commit", "-m", "common ancestor")

            # Advance dev by one commit
            (repo / "dev.txt").write_text("dev\n", encoding="utf-8")
            _git(repo, "add", "dev.txt")
            _git(repo, "commit", "-m", "dev commit")
            dev_sha = _git(repo, "rev-parse", "HEAD")

            # Create main from common ancestor with a main-only release commit
            _git(repo, "checkout", "-b", "main", "HEAD~1")
            (repo / "release.txt").write_text("v1.21.0\n", encoding="utf-8")
            _git(repo, "add", "release.txt")
            _git(repo, "commit", "-m", "release: v1.21.0")
            main_only_sha = _git(repo, "rev-parse", "HEAD")

            # Contributor cuts fix/retargeted off main instead of dev
            _git(repo, "checkout", "-b", "fix/retargeted", "main")
            (repo / "fix.txt").write_text("fix\n", encoding="utf-8")
            _git(repo, "add", "fix.txt")
            _git(repo, "commit", "-m", "fix: contributor change")
            head_sha = _git(repo, "rev-parse", "HEAD")

            outcome = guard.evaluate_pr_base(
                "pull_request",
                base_ref="dev",
                head_ref="fix/retargeted",
                repo_dir=repo,
                base_sha=dev_sha,
                head_sha=head_sha,
                main_refs=("main",),
            )
            self.assertTrue(outcome.ok)
            self.assertEqual(len(outcome.warnings), 1)
            self.assertIn(main_only_sha[:8], outcome.warnings[0])
            self.assertIn("1 commit(s) that are on 'main' but not on 'dev'", outcome.warnings[0])

            # Clean branch cut directly from dev emits zero warnings
            _git(repo, "checkout", "-b", "fix/clean", dev_sha)
            (repo / "clean.txt").write_text("clean\n", encoding="utf-8")
            _git(repo, "add", "clean.txt")
            _git(repo, "commit", "-m", "fix: clean change")
            clean_sha = _git(repo, "rev-parse", "HEAD")

            clean_outcome = guard.evaluate_pr_base(
                "pull_request",
                base_ref="dev",
                head_ref="fix/clean",
                repo_dir=repo,
                base_sha=dev_sha,
                head_sha=clean_sha,
                main_refs=("main",),
            )
            self.assertTrue(clean_outcome.ok)
            self.assertEqual(clean_outcome.warnings, [])

    def test_contributing_docs_have_no_upstream_main_workflow_instructions(self) -> None:
        repo_root = pathlib.Path(__file__).resolve().parent.parent
        contributing = (repo_root / "CONTRIBUTING.md").read_text(encoding="utf-8")
        self.assertNotIn("upstream/main\n", contributing.split("### Already branched")[0])
        self.assertIn("upstream/dev", contributing)
        pr_template = (repo_root / ".github" / "pull_request_template.md").read_text(
            encoding="utf-8"
        )
        self.assertIn("Base branch is **`dev`**", pr_template)


class WorkflowTriggerTests(unittest.TestCase):
    """A base change is checked; a title or body edit does not restart CI."""

    WORKFLOWS = pathlib.Path(__file__).resolve().parent.parent / ".github" / "workflows"

    def test_an_edit_does_not_start_the_full_ci_run(self) -> None:
        text = (self.WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
        types = re.search(r"^    types: \[([^\]]*)\]", text, re.MULTILINE)
        if types:
            self.assertNotIn("edited", types.group(1))
        self.assertIn("scripts/check_pr_base_branch.py", text)

    def test_a_base_change_runs_the_guard(self) -> None:
        text = (self.WORKFLOWS / "pr-base-retarget.yml").read_text(encoding="utf-8")
        self.assertIn("types: [edited]", text)
        self.assertIn("github.event.changes.base", text)
        self.assertIn("run: python3 scripts/check_pr_base_branch.py", text)


if __name__ == "__main__":
    unittest.main()

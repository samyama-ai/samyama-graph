#!/usr/bin/env python3
"""Tests for ci_semver.sh, with a stub `cargo` in place of the real one."""

import os
import pathlib
import subprocess
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parent / "ci_semver.sh"

# Each crate's behaviour comes from the environment: SEMVER_<crate> is the exit
# code of semver-checks, HEAD_/BASE_<crate> the outcome of `cargo check`.
STUB = r"""#!/usr/bin/env bash
crate="${@: -1}"
if [ "$1" = semver-checks ]; then v="SEMVER_$crate"; exit "${!v:-0}"; fi
if [ -n "${CARGO_TARGET_DIR:-}" ]; then v="BASE_$crate"; else v="HEAD_$crate"; fi
case "${!v:-ok}" in
  ok) exit 0 ;;
  rustc) echo 'error[E0061]: missing argument' >&2
         echo 'error: could not compile `x` (lib) due to 1 previous error' >&2 ;;
  killed) echo 'error: could not compile `x` (lib) (signal: 9, SIGKILL: kill)' >&2 ;;
  network) echo 'error: failed to download from registry' >&2 ;;
esac
exit 101
"""


class CiSemver(unittest.TestCase):
    def run_script(self, *crates, **env):
        with tempfile.TemporaryDirectory() as d:
            root = pathlib.Path(d)
            stub = root / "bin" / "cargo"
            stub.parent.mkdir()
            stub.write_text(STUB)
            stub.chmod(0o755)
            repo = root / "repo"
            git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid"]
            subprocess.run(["git", "init", "-q", str(repo)], check=True)
            subprocess.run(
                [*git, "commit", "-q", "--allow-empty", "-m", "base"], cwd=repo, check=True
            )
            full = {k: v for k, v in os.environ.items() if k != "CARGO_TARGET_DIR"}
            full.update(env, PATH=f"{stub.parent}:{os.environ['PATH']}")
            done = subprocess.run(
                [str(SCRIPT), "HEAD", *crates], cwd=repo, env=full, capture_output=True, text=True
            )
            trees = subprocess.run(
                ["git", "worktree", "list"], cwd=repo, capture_output=True, text=True, check=True
            ).stdout.splitlines()
            self.assertEqual(len(trees), 1, "the base worktree was left behind")
            return done

    def test_no_break_passes(self):
        done = self.run_script("a", "b")
        self.assertEqual(done.returncode, 0)
        self.assertNotIn("::warning::", done.stdout)

    def test_a_break_is_100_and_does_not_stop_the_other_crates(self):
        self.assertEqual(self.run_script("a", "b", SEMVER_a="100").returncode, 100)

    def test_a_base_that_does_not_compile_is_not_compared(self):
        done = self.run_script("a", SEMVER_a="101", BASE_a="rustc")
        self.assertEqual(done.returncode, 0)
        self.assertIn("::warning::a: base commit", done.stdout)

    def test_a_break_elsewhere_still_fails_when_one_base_does_not_compile(self):
        for crates in (("a", "b"), ("b", "a")):
            done = self.run_script(*crates, SEMVER_a="101", BASE_a="rustc", SEMVER_b="100")
            self.assertEqual(done.returncode, 100)

    def test_a_change_that_does_not_compile_fails(self):
        done = self.run_script("a", SEMVER_a="101", HEAD_a="rustc", BASE_a="rustc")
        self.assertEqual(done.returncode, 101)

    def test_a_tool_error_with_a_good_base_fails(self):
        self.assertEqual(self.run_script("a", SEMVER_a="101").returncode, 101)

    def test_a_base_that_fails_for_another_reason_fails(self):
        for why in ("killed", "network"):
            done = self.run_script("a", SEMVER_a="101", BASE_a=why)
            self.assertEqual(done.returncode, 101, why)


if __name__ == "__main__":
    unittest.main()

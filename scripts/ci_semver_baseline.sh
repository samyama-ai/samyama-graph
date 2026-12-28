#!/usr/bin/env bash
# Recover a semver verdict when the baseline commit does not build.
#
# `cargo semver-checks` builds rustdoc for BOTH sides. When the base commit of
# a pull request does not compile, the tool exits 101 (ERROR_EXIT_CODE) having
# compared nothing, and ci.yml turns that into a hard failure -- correctly, in
# general: an exit that is not a verdict must never be waved through by the
# breaking-change label.
#
# But it deadlocks. On 2026-12-28 `dev` was left not compiling, and the two-line
# pull request that fixed it could not merge: its own baseline was the broken
# commit, so its semver job could not run, and `ci-ok` could not go green. Every
# other pull request opened against that commit hit the same wall. One bad commit
# took the gate down for the branch, including for the change that repaired it.
#
# This script runs only on that error path and asks a narrower question: did the
# BASELINE fail, or did this pull request? It answers by building, not guessing.
#
#   1. HEAD does not build  -> not recoverable. The pull request is broken; the
#      caller keeps its hard failure.
#   2. HEAD builds, baseline builds -> the tool failed for some other reason.
#      Also not recoverable: the caller keeps its hard failure.
#   3. HEAD builds, baseline does not -> walk the baseline's first-parent
#      ancestors, at most MAX_WALK of them, to the nearest commit that does
#      build, and compare against that instead. The substitution is announced
#      with a ::warning:: naming both commits.
#   4. No ancestor within MAX_WALK builds -> no verdict is available. Warn
#      loudly and let the gate pass rather than block every pull request on a
#      breakage none of them introduced.
#
# Why first-parent and not `merge-base $BASE origin/main`: on 2026-12-28 dev was
# 252 commits ahead of main. Comparing against the divergence point reports every
# public-API change made across those commits as a break introduced by this pull
# request -- and each was already acknowledged when it landed. With
# `--release-type minor`, where any signature change counts, that is a flood of
# false failures on every pull request. A near ancestor on the same branch
# compares the pull request against what it was actually written on top of.
set -euo pipefail

BASE="${1:?usage: ci_semver_baseline.sh <base-sha> <crate> [crate...]}"
shift
CRATES=("$@")
[ "${#CRATES[@]}" -gt 0 ] || { echo "::error::no crates named"; exit 2; }

MAX_WALK="${MAX_WALK:-5}"
PKG_ARGS=(); for c in "${CRATES[@]}"; do PKG_ARGS+=(-p "$c"); done

# A cheap proxy for "rustdoc builds": if `cargo check` fails, rustdoc cannot
# succeed. The reverse is not guaranteed, so a candidate that passes here can
# still fail the comparison -- which the caller surfaces as the hard failure it
# already was.
builds_at() {
  local rev="$1" wt
  wt="$(mktemp -d)"
  if ! git worktree add --detach "$wt" "$rev" >/dev/null 2>&1; then
    git worktree remove --force "$wt" >/dev/null 2>&1 || true
    rm -rf "$wt"; return 1
  fi
  local ok=0
  ( cd "$wt" && CARGO_TARGET_DIR="$wt/.probe-target" cargo check --quiet "${PKG_ARGS[@]}" ) >/dev/null 2>&1 || ok=1
  git worktree remove --force "$wt" >/dev/null 2>&1 || true
  rm -rf "$wt"
  return "$ok"
}

echo "the comparison did not run; finding out which side failed to build"

if ! ( CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-target}" cargo check --quiet "${PKG_ARGS[@]}" ) >/dev/null 2>&1; then
  echo "::error::this branch does not build, so no comparison is possible"
  exit 101
fi
echo "this branch builds"

if builds_at "$BASE"; then
  echo "::error::both sides build, so cargo-semver-checks failed for another reason"
  exit 101
fi
echo "the baseline $BASE does not build: it is not this pull request's doing"

fallback=""
rev="$BASE"
for _ in $(seq 1 "$MAX_WALK"); do
  rev="$(git rev-parse --verify "${rev}^" 2>/dev/null)" || break
  echo "  trying $rev"
  if builds_at "$rev"; then fallback="$rev"; break; fi
done

if [ -z "$fallback" ]; then
  echo "::warning::the baseline $BASE does not build and no ancestor within $MAX_WALK does either; the public API was NOT compared for this pull request"
  { echo "## semver: not compared"
    echo
    echo "The baseline \`$BASE\` does not build, and nor does any of its $MAX_WALK nearest first-parent ancestors."
    echo "No verdict on the public API was available. This is not a statement that the API is unchanged."
  } >> "${GITHUB_STEP_SUMMARY:-/dev/null}"
  exit 0
fi

echo "::warning::baseline $BASE does not build; comparing against $fallback instead"
{ echo "## semver: compared against a substitute baseline"
  echo
  echo "The pull request's base \`$BASE\` does not build, so the public API was compared against \`$fallback\`, its nearest first-parent ancestor that does."
  echo "Changes made between those two commits are included in this comparison."
} >> "${GITHUB_STEP_SUMMARY:-/dev/null}"

set +e
cargo semver-checks --baseline-rev "$fallback" --release-type minor --default-features "${PKG_ARGS[@]}"
status=$?
set -e
exit "$status"

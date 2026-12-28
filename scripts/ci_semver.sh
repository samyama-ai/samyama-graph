#!/usr/bin/env bash
# Called by the `semver` CI job: compares each library crate's public API with
# the base commit's (#2205).
#
# cargo-semver-checks builds both sides. When the BASE commit does not compile
# it exits 101 without a verdict, so the pull request that repairs the branch
# could never pass. That one case is allowed, and only when all of it is shown:
# this change compiles the crate, and the base fails to with a rustc error.
# Such a base has no API to compare with. Any other failure to run still fails.
#
# exit 0: no break (or no buildable base); 100: a break; anything else: the
# check could not run, which the `breaking-change` label cannot wave through.
#
# usage: ci_semver.sh <base commit> <crate>...
set -uo pipefail

base="${1:?usage: ci_semver.sh <base commit> <crate>...}"
shift
[ "$#" -gt 0 ] || { echo "::error::no crates named"; exit 2; }

tmp=$(mktemp -d)
cleanup() {
  git worktree remove --force "$tmp/base" >/dev/null 2>&1
  rm -rf "$tmp"
}
trap cleanup EXIT

base_does_not_compile() {
  local crate="$1"
  # This change first: if it does not build either, the base is not the reason.
  cargo check --locked -p "$crate" || return 1
  if [ ! -d "$tmp/base" ]; then
    git worktree add --quiet --detach "$tmp/base" "$base" || return 1
  fi
  if (cd "$tmp/base" && CARGO_TARGET_DIR="$tmp/target" cargo check --locked -p "$crate") \
      >"$tmp/log" 2>&1; then
    return 1
  fi
  tail -n 40 "$tmp/log"
  # A coded rustc error, not a download, linker or out-of-memory failure.
  grep -qE '^error\[E[0-9]+\]' "$tmp/log" && grep -q '^error: could not compile' "$tmp/log"
}

broke=0
for crate in "$@"; do
  # --default-features: by default the tool enables every feature it does not
  # think unstable, which includes `cuda`, whose build script needs nvcc. The
  # `gpu`/`cuda` feature-gated API is therefore not compared; everything a
  # default build exposes is.
  cargo semver-checks --baseline-rev "$base" --release-type minor --default-features -p "$crate"
  status=$?
  case "$status" in
    0) ;;
    # LINT_FAILURE_EXIT_CODE in cargo-semver-checks' src/main.rs, at 0.51.0.
    100) broke=1 ;;
    *)
      if base_does_not_compile "$crate"; then
        echo "::warning::$crate: base commit $base does not compile, so it has no public API to compare with; not compared"
      else
        echo "::error::cargo-semver-checks exited $status on $crate without comparing the APIs"
        exit "$status"
      fi
      ;;
  esac
done
[ "$broke" -eq 0 ] || exit 100

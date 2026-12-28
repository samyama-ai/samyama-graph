#!/usr/bin/env bash
# Materialize the byte-deterministic federated snapshot locally if absent from cache,
# then exec the shared hash-verifying case-study runner (fetch → serve → import → DoD gate).
set -euo pipefail
CASE_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$CASE_DIR/../.." && pwd)"
CACHE_DIR="${SG_SNAPSHOT_CACHE:-$REPO_ROOT/case_studies/.snapshots}"
SNAP="$CACHE_DIR/cellgemma-oncology.sgsnap"

if [[ ! -f "$SNAP" ]]; then
  ( cd "$REPO_ROOT" && cargo run --release --example cellgemma_build_snapshot -- "$SNAP" )
fi

exec "$CASE_DIR/../_lib/run_case_study.sh" "$@"

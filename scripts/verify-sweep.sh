#!/usr/bin/env bash
#
# Full verification sweep: tests, examples, benches, case studies.
#
# This is the sweep that has been catching the things a plain `cargo test`
# does not -- an example that panics instead of explaining what data it needs,
# a bench that reports success while measuring nothing, a case study whose
# snapshot URL was never filled in. Each stage writes a one-line-per-item
# summary so two runs can be diffed directly.
#
# Resumable: every stage drops a marker, so re-running after an interruption
# picks up where it stopped. Delete the marker directory to force a full run.
#
#   scripts/verify-sweep.sh                  # against this checkout
#   scripts/verify-sweep.sh --provision      # also install toolchain + system deps
#   scripts/verify-sweep.sh --out DIR        # where results and logs go
#   scripts/verify-sweep.sh --jobs 4         # cargo -j (default: nproc-2, min 2)
#   scripts/verify-sweep.sh --only tests     # one stage (repeatable, or comma-separated):
#                                            # tests, examples, benches, casestudies
#
# On a clean cloud host the usual invocation is `--provision`, launched under
# `setsid nohup` so a dropped SSH connection does not take the run with it.

set -uo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="${REPO}/target/verify-sweep"
PROVISION=0
JOBS=""
ONLY=""

while [ $# -gt 0 ]; do
  case "$1" in
    --provision) PROVISION=1; shift ;;
    --out) OUT="$2"; shift 2 ;;
    --jobs) JOBS="$2"; shift 2 ;;
    --only) ONLY="${ONLY},$2"; shift 2 ;;
    -h|--help) sed -n '2,25p' "$0" | sed 's/^# \?//'; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

if [ -z "$JOBS" ]; then
  n="$(nproc 2>/dev/null || echo 4)"
  JOBS=$(( n > 3 ? n - 2 : 2 ))
fi

LOGS="${OUT}/logs"
RESULTS="${OUT}/results"
MARKS="${OUT}/.marks"
mkdir -p "$LOGS" "$RESULTS" "$MARKS"

# A stage is skipped when it already ran (its marker exists) or when --only
# names other stages. A skipped stage writes no results file, and the summary
# and exit code below count only the stages that ran.
# Run one example with a 300 s timeout and a resident-memory cap. Exit 251
# means the cap fired. Without it, one runaway example (#1633: 31 GB) takes the
# whole job down -- on a 16 GB hosted runner the job died with exit 143 and
# uploaded nothing, so every other example's result was lost with it. RSS is
# polled rather than capped with `ulimit -v`, because an address-space limit
# also counts mimalloc's reserved-but-unused ranges and would fire falsely.
EXAMPLE_MEM_MB="${EXAMPLE_MEM_MB:-6144}"
run_capped() {
  timeout 300 "$1" </dev/null >"$2" 2>&1 &
  local pid=$! child rss
  while kill -0 "$pid" 2>/dev/null; do
    child=$(pgrep -P "$pid" | head -1)
    rss=$(awk '/^VmRSS:/{print int($2/1024)}' "/proc/${child:-$pid}/status" 2>/dev/null)
    if [ -n "$rss" ] && [ "$rss" -gt "$EXAMPLE_MEM_MB" ]; then
      kill -9 "${child:-$pid}" "$pid" 2>/dev/null
      wait "$pid" 2>/dev/null
      echo "verify-sweep: killed at ${rss} MB RSS (cap EXAMPLE_MEM_MB=${EXAMPLE_MEM_MB})" >>"$2"
      return 251
    fi
    sleep 1
  done
  wait "$pid"
}

step() {
  [ -f "${MARKS}/$1" ] && return 0
  [ -n "$ONLY" ] && [[ ",${ONLY}," != *",$1,"* ]] && return 0
  return 1
}
mark() { touch "${MARKS}/$1"; }

if [ "$PROVISION" = "1" ] && ! step provision; then
  echo "provisioning toolchain and system dependencies..."
  export DEBIAN_FRONTEND=noninteractive
  # libclang is required by zstd-sys and is the single most common first-build
  # failure on a fresh host (documented in CONTRIBUTING).
  PKGS=(build-essential cmake pkg-config libssl-dev clang libclang-dev git curl jq)
  # Root already; otherwise escalate. Redirect outside the privileged command so
  # the log stays owned by the invoking user.
  if [ "$(id -u)" -eq 0 ]; then SUDO=(); else SUDO=(sudo -n); fi
  {
    "${SUDO[@]}" apt-get update -qq
    "${SUDO[@]}" apt-get install -y -qq "${PKGS[@]}"
  } >>"${LOGS}/provision.log" 2>&1
  command -v cargo >/dev/null 2>&1 || \
    curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal >>"${LOGS}/provision.log" 2>&1
  mark provision
fi

# shellcheck disable=SC1090,SC1091
[ -f "$HOME/.cargo/env" ] && . "$HOME/.cargo/env"
cd "$REPO" || { echo "cannot cd to ${REPO}" >&2; exit 1; }

{
  echo "commit:   $(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
  echo "host:     $(nproc 2>/dev/null || echo '?')vCPU $(free -g 2>/dev/null | awk '/Mem:/{print $2}' || echo '?')GB"
  echo "jobs:     ${JOBS}"
} | tee "${RESULTS}/run.txt"

# ---------------------------------------------------------------- tests
if ! step tests; then
  echo "==> tests"
  cargo test --workspace --release -j "$JOBS" >"${LOGS}/tests.log" 2>&1
  rc=$?
  {
    # `$7`, not `$6`. Splitting "test result: ok. 5 passed; 0 failed; ..." on
    # space *and* `;` leaves an empty field where the `;` was, so the failed
    # count is $7 and $6 is "". `f+=$6` therefore summed nothing and this file
    # reported `failed=0` for every run, including one with five failures
    # (2026-11-14). That matters beyond the summary: the gate below asserts
    # `failed=0`, so that check passed unconditionally and only the `exit=0`
    # line was holding the stage -- one live guard where there were meant to
    # be two.
    echo "exit=${rc}"
    grep -E "^test result" "${LOGS}/tests.log" \
      | awk -F'[ ;]' '{p+=$4; f+=$7} END {print "passed=" p " failed=" f}'
    grep -E "^test .* FAILED" "${LOGS}/tests.log" | head -20
  } > "${RESULTS}/tests.txt"
  mark tests
fi

# ---------------------------------------------------------------- examples
#
# An example that needs external data, a server, or CLI arguments prints
# `SKIP: <what it needs>` and exits 0 (#2187). Any non-zero exit is a failure
# whatever it printed — `rc -ne 0` is checked before the `SKIP:` marker,
# mirroring the benches and case-studies stages.
if ! step examples; then
  echo "==> examples"
  cargo build --release --examples -j "$JOBS" >"${LOGS}/build-examples.log" 2>&1
  echo "build=$?" > "${RESULTS}/examples.txt"
  # Both crates' examples (#1757): the SDK-driven ones live in
  # crates/samyama-examples, and every binary lands in target/release/examples.
  for ex in $(find examples crates/samyama-examples/examples -maxdepth 1 -name '*.rs' -exec basename {} .rs \; | sort); do
    case "$ex" in
      # Long-running servers, interactive clients, and loaders that require a
      # multi-gigabyte corpus. Skipped by name so the list is auditable.
      *_server*|server_*|*_client*|agentic_enrichment_demo|mesh_scale_bench|ontology_loader|hier_export_csv)
        printf "%-14s %s\n" "SKIP" "$ex" >> "${RESULTS}/examples.txt"; continue ;;
    esac
    run_capped "./target/release/examples/${ex}" "${LOGS}/example-${ex}.log"
    rc=$?
    if [ $rc -eq 251 ]; then
      r="OOM"
    elif grep -q "panicked at" "${LOGS}/example-${ex}.log"; then
      r="PANIC${rc}"
    elif [ $rc -ne 0 ]; then
      r="FAIL${rc}"
    elif grep -q "^SKIP:" "${LOGS}/example-${ex}.log"; then
      r="SKIP"
    else
      r="OK"
    fi
    printf "%-14s %s\n" "$r" "$ex" >> "${RESULTS}/examples.txt"
  done
  mark examples
fi

# ---------------------------------------------------------------- benches
#
# Short criterion settings: this checks that every bench still runs and
# measures something, not that its numbers are publication-grade.
if ! step benches; then
  echo "==> benches"
  echo "=== benches ===" > "${RESULTS}/benches.txt"
  for src in $(find benches crates/samyama-examples/benches -maxdepth 1 -name '*.rs' | sort); do
    b=$(basename "$src" .rs)
    start=$(date +%s)
    # instruction_counts (PERF-18) runs under Valgrind through gungraun-runner.
    # Where either is missing it cannot run at all, and failed the nightly
    # sweep for that alone (#2567); CI's instruction-counts job runs it with
    # both. Reported as a skip, with the reason in its log.
    if [ "$b" = instruction_counts ] && \
       ! { command -v valgrind && command -v gungraun-runner; } >/dev/null 2>&1; then
      echo "SKIP: needs valgrind and gungraun-runner (CI's instruction-counts job runs it)" \
        >"${LOGS}/bench-${b}.log"
      printf "%-10s %-34s %4ss\n" "SKIP" "$b" 0 >> "${RESULTS}/benches.txt"
      continue
    fi
    # The short settings are criterion flags. A bench with its own harness
    # (`harness = false` and no `criterion_main!`) refuses flags it does not
    # know -- deliberately, so an ignored setting cannot produce a number
    # nobody chose -- and ldbc_benchmark exited 64 here on every run.
    if grep -q "criterion_main!" "$src"; then
      flags=(--warm-up-time 1 --measurement-time 3 --sample-size 10)
    else
      flags=()
    fi
    timeout 1800 cargo bench --bench "$b" -- "${flags[@]}" \
      >"${LOGS}/bench-${b}.log" 2>&1
    rc=$?
    # A bench whose dataset is absent prints SKIP: and exits 0. Counting that
    # as OK would be the #449 defect again -- reporting success for a bench
    # that measured nothing -- so a skip is reported as a skip.
    #
    # `rc -eq 0` is required for a SKIP, and is checked FIRST, because a
    # non-zero exit must outrank the marker: a bench that skips one dataset
    # and then fails on another prints SKIP: and still broke. Testing the
    # marker first would file that as SKIP and pass the gate, which is the
    # same laundering in the other direction. Nothing in benches/ does this
    # today -- all eight SKIP: sites return immediately -- so this orders the
    # guarantee rather than fixing a live case.
    if [ $rc -ne 0 ]; then
      r="FAIL${rc}"
    elif grep -q "^SKIP:" "${LOGS}/bench-${b}.log"; then
      r="SKIP"
    else
      r="OK"
    fi
    printf "%-10s %-34s %4ss\n" "$r" "$b" "$(( $(date +%s) - start ))" \
      >> "${RESULTS}/benches.txt"
  done
  mark benches
fi

# ---------------------------------------------------------------- case studies
if ! step casestudies; then
  echo "==> case studies"
  echo "=== case studies ===" > "${RESULTS}/case-studies.txt"
  for cs in case_studies/*/; do
    n="$(basename "$cs")"
    [ "$n" = "_lib" ] && continue
    [ -f "${cs}run.sh" ] || continue
    start=$(date +%s)
    ( cd "$cs" && timeout 1200 bash ./run.sh ) >"${LOGS}/case-${n}.log" 2>&1
    rc=$?
    # A case study whose snapshot has not been published prints SKIP: and
    # exits 0; that is distinct from a failure and is reported as such.
    #
    # `rc -ne 0` is tested FIRST, for the reason given in the benches stage:
    # a non-zero exit must outrank the marker, or a run that skips one step
    # and then breaks on another is filed as a skip and passes the gate.
    # `_lib/run_case_study.sh` exits 0 immediately after its one SKIP: line,
    # so no case study reaches that path today -- this orders the guarantee
    # rather than fixing a live case, and keeps both stages classifying
    # identically.
    if [ $rc -ne 0 ]; then
      r="FAIL${rc}"
    elif grep -q "^SKIP:" "${LOGS}/case-${n}.log"; then
      r="SKIP"
    else
      r="OK"
    fi
    printf "%-8s %-24s %4ss\n" "$r" "$n" "$(( $(date +%s) - start ))" \
      >> "${RESULTS}/case-studies.txt"
  done
  mark casestudies
fi

echo "ALL DONE $(date -Is)" > "${RESULTS}/COMPLETE.txt"

echo
echo "===== summary ====="
cat "${RESULTS}/run.txt"
# Each line reports a stage only if it ran, so a one-stage run (--only) does not
# read as a failure of the others.
R="${RESULTS}"
c() { grep -c "$1" "$2"; }
# With --only, judge only the named stages. A results file another run left
# behind (a resumed local sweep) must not fail -- or pass -- this one.
judged() { [ -z "$ONLY" ] || [[ ",${ONLY}," == *",$1,"* ]]; }
T="$R/tests.txt";        judged tests       || T=/nonexistent
E="$R/examples.txt";     judged examples    || E=/nonexistent
B="$R/benches.txt";      judged benches     || B=/nonexistent
C="$R/case-studies.txt"; judged casestudies || C=/nonexistent
[ -f "$T" ] && echo "tests:        $(sed -n 2p "$T")"
[ -f "$E" ] && echo "examples:     OK=$(c '^OK' "$E") SKIP=$(c '^SKIP' "$E") FAIL=$(c '^FAIL' "$E") PANIC=$(c '^PANIC' "$E") OOM=$(c '^OOM' "$E")"
[ -f "$B" ] && echo "benches:      OK=$(c '^OK' "$B") SKIP=$(c '^SKIP' "$B") FAIL=$(c '^FAIL' "$B")"
[ -f "$C" ] && echo "case studies: OK=$(c '^OK' "$C") SKIP=$(c '^SKIP' "$C") FAIL=$(c '^FAIL' "$C")"
echo
echo "results in ${RESULTS}"

# Fail the run if anything actually broke. A self-declared SKIP (rc=0 + ^SKIP:)
# is not breakage; any non-zero exit, panic, OOM, failed bench, or failed test is.
fails=0
[ ! -f "$T" ] || grep -q "failed=0" "$T" || fails=1
[ ! -f "$T" ] || grep -q "^exit=0" "$T" || fails=1
[ ! -f "$E" ] || [ "$(grep -cE '^(FAIL|PANIC|OOM)' "$E")" -eq 0 ] || fails=1
[ ! -f "$E" ] || grep -q "^build=0" "$E" || fails=1
[ ! -f "$B" ] || [ "$(c '^FAIL' "$B")" -eq 0 ] || fails=1
[ ! -f "$C" ] || [ "$(c '^FAIL' "$C")" -eq 0 ] || fails=1
exit $fails

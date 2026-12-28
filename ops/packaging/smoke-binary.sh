#!/bin/sh
# The binary from a release tarball starts with no configuration and answers
# (DX-03, #1778): no arguments, no environment, an empty working directory.
#
#   ops/packaging/smoke-binary.sh <path/to/samyama> <expected version>
#   ops/packaging/smoke-binary.sh dl/samyama-v1.20.0-x86_64-unknown-linux-gnu/samyama 1.20.0
#
# Plain sh with curl, so the same file runs on the runner and inside a
# container with an older glibc (verify-release.yml). The defaults it relies on
# are the ones a first-time user gets: RESP on 6379, HTTP on 8080.
set -eu

bin=$1
want=$2
http=http://127.0.0.1:8080

[ -x "$bin" ] || { echo "not an executable: $bin" >&2; exit 2; }
bin=$(cd "$(dirname "$bin")" && pwd)/$(basename "$bin")

work=$(mktemp -d)
log="$work/server.log"
pid=

stop() {
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
}
trap stop EXIT

fail() {
    echo "FAIL: $*" >&2
    echo "--- server log" >&2
    tail -40 "$log" >&2 || true
    exit 1
}

# env -i: nothing from the caller's environment, so no SAMYAMA_* variable or
# config path can make it pass. HOME points at the empty directory.
(cd "$work" && exec env -i HOME="$work" PATH=/usr/bin:/bin "$bin" >"$log" 2>&1) &
pid=$!

up=
for _ in $(seq 1 60); do
    if curl -sf "$http/api/status" >"$work/status.json" 2>/dev/null; then
        up=1
        break
    fi
    kill -0 "$pid" 2>/dev/null || fail "the server exited before it answered"
    sleep 1
done
[ -n "$up" ] || fail "no answer on $http/api/status after 60 s"

# The tarball holds the version it says it does.
grep -q "\"version\":\"$want\"" "$work/status.json" \
    || fail "expected version $want, /api/status says $(cat "$work/status.json")"
grep -q '"status":"healthy"' "$work/status.json" \
    || fail "not healthy: $(cat "$work/status.json")"

query() {
    curl -sf -X POST "$http/api/query" -H 'Content-Type: application/json' \
        -d "{\"query\":\"$1\"}" || fail "query failed: $1"
}

out=$(query "CREATE (a:T {n:1})-[:R]->(b:T {n:2}) RETURN count(*) AS c")
echo "$out" | grep -q '"records":\[\[1\]\]' || fail "write returned $out"

out=$(query "MATCH (a:T)-[:R]->(b:T) RETURN a.n AS a, b.n AS b")
echo "$out" | grep -q '"records":\[\[1,2\]\]' || fail "read returned $out"

echo "ok: $bin v$want started with no configuration and answered a write and a read"

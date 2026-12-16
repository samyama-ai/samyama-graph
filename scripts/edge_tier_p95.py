#!/usr/bin/env python3
"""HW-03 (#1678): the Edge tier's p95 on the defined 50-query set.

HW-03 asks a Raspberry Pi 5 (8 GB) to load a 1M-edge knowledge graph and
serve Cypher plus vector search at p95 under 100 ms on a defined 50-query set.
This script is the measurement; the Pi is the one thing it cannot supply.

    cargo run --release --example edge_tier_kg -- --out edge-1m.sgsnap
    python3 scripts/edge_tier_p95.py --binary target/release/samyama \\
        --snapshot edge-1m.sgsnap --json edge-p95.json

It starts the binary on free ports (`--ephemeral`, no data directory), imports
the snapshot through `POST /api/snapshot/import`, runs each query of
`benches/edge_tier/queries.json` once to warm it, then `--rounds` times in
round-robin order, and reports p50 / p95 / p99 overall and by kind. Every
query must answer 200 with at least one row; a query that does not is a
failure, not a slow sample, because a fast empty answer is the classic way a
latency figure lies (see CLAUDE.md on `--derive-params`).

The record names the host (machine, CPU, memory, OS) next to the figure. A run
anywhere but a Pi 5 8 GB says so: `"is_pi5": false` and `"verdict"` is about
that host, not about HW-03. The query cache is turned off per request
(`"cache": false`), so a repeat is measured as a repeat of the work.

Exit status: 0 when every query ran and p95 < the budget, 1 otherwise.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

BUDGET_MS = 100.0
DEFAULT_QUERIES = Path(__file__).resolve().parent.parent / "benches" / "edge_tier" / "queries.json"


def percentile(values: List[float], q: float) -> Optional[float]:
    """Nearest-rank percentile; None for no values."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, -(-int(round(q * 1000)) * len(ordered) // 1000))  # ceil(q * n)
    return ordered[min(rank, len(ordered)) - 1]


def load_queries(path: Path) -> List[Dict[str, Any]]:
    """The set, checked: 50 queries, distinct ids, each with cypher and params."""
    doc = json.loads(path.read_text())
    queries = doc["queries"]
    ids = [q["id"] for q in queries]
    if len(queries) != 50 or len(set(ids)) != 50:
        raise ValueError(f"{path}: expected 50 queries with distinct ids, got {len(queries)} ({len(set(ids))} distinct)")
    for q in queries:
        if not isinstance(q.get("cypher"), str) or not isinstance(q.get("params"), dict):
            raise ValueError(f"{path}: {q.get('id')} needs a cypher string and a params object")
    return queries


def summarise(samples: Dict[str, List[float]], kinds: Dict[str, str]) -> Dict[str, Any]:
    """p50/p95/p99 overall, by kind, and the slowest queries by their own p95."""
    every = [ms for v in samples.values() for ms in v]
    by_kind: Dict[str, List[float]] = {}
    for qid, v in samples.items():
        by_kind.setdefault(kinds[qid], []).extend(v)
    per_query = {qid: percentile(v, 0.95) for qid, v in samples.items()}
    slowest = sorted(per_query.items(), key=lambda kv: -(kv[1] or 0))[:5]
    return {
        "samples": len(every),
        "p50_ms": percentile(every, 0.50),
        "p95_ms": percentile(every, 0.95),
        "p99_ms": percentile(every, 0.99),
        "by_kind_p95_ms": {k: percentile(v, 0.95) for k, v in sorted(by_kind.items())},
        "slowest_by_p95_ms": [{"id": qid, "p95_ms": ms} for qid, ms in slowest],
    }


def verdict(record: Dict[str, Any], budget_ms: float = BUDGET_MS) -> bool:
    """Every query answered with rows, and the overall p95 is under the budget."""
    p95 = record.get("p95_ms")
    return bool(record.get("loaded") and not record.get("failures") and p95 is not None and p95 < budget_ms)


def host() -> Dict[str, Any]:
    info: Dict[str, Any] = {"machine": platform.machine(), "system": platform.system(), "release": platform.release()}
    model = Path("/proc/device-tree/model")
    if model.exists():
        info["model"] = model.read_bytes().rstrip(b"\x00").decode(errors="replace")
    try:
        info["cpus"] = os.cpu_count()
        if hasattr(os, "sysconf") and "SC_PHYS_PAGES" in os.sysconf_names:
            info["memory_bytes"] = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (ValueError, OSError):
        pass
    if platform.system() == "Darwin":
        try:
            info["cpu"] = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True).stdout.strip()
        except OSError:
            pass
    info["is_pi5"] = "Raspberry Pi 5" in info.get("model", "")
    return info


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _request(port: int, path: str, body: bytes, ctype: str, timeout: float) -> Tuple[int, bytes]:
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=body, headers={"Content-Type": ctype})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def import_snapshot(port: int, snapshot: Path) -> Tuple[int, str]:
    boundary = "----edgetierp95"
    body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{snapshot.name}\"\r\n"
            f"Content-Type: application/octet-stream\r\n\r\n").encode() + snapshot.read_bytes() + f"\r\n--{boundary}--\r\n".encode()
    code, text = _request(port, "/api/snapshot/import", body, f"multipart/form-data; boundary={boundary}", 1800)
    return code, text.decode(errors="replace")


def run_query(port: int, q: Dict[str, Any], timeout: float) -> Tuple[float, Optional[str]]:
    """(milliseconds, failure or None), timed around the whole HTTP round trip."""
    body = json.dumps({"query": q["cypher"], "params": q["params"], "cache": False}).encode()
    t = time.perf_counter()
    code, text = _request(port, "/api/query", body, "application/json", timeout)
    ms = (time.perf_counter() - t) * 1000.0
    if code != 200:
        return ms, f"{q['id']}: HTTP {code}: {text[:200].decode(errors='replace')}"
    try:
        rows = json.loads(text).get("records")
    except ValueError:
        return ms, f"{q['id']}: not JSON"
    if not rows:
        return ms, f"{q['id']}: no rows"
    return ms, None


def start_and_load(binary: Path, snapshot: Path) -> Tuple[subprocess.Popen, int, Dict[str, Any]]:
    """Start `binary` on free ports with no data directory and import
    `snapshot`; (server, http port, record). `record["loaded"]` says whether
    the import succeeded and `record["failures"]` why not. Stop it with [`stop`]."""
    # The server runs in a scratch directory, so a relative path given on the
    # command line (`target/release/samyama`) is resolved here, not there.
    binary, snapshot = Path(binary).resolve(), Path(snapshot).resolve()
    work = Path(tempfile.mkdtemp(prefix="edge-p95-"))
    http = _free_port()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("SAMYAMA_", "NLQ_", "OTEL_"))}
    log = open(work / "server.log", "w")
    server = subprocess.Popen([str(binary), "--ephemeral", "--port", str(_free_port()), "--http-port", str(http)],
                              cwd=work, env=env, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    server._edge_log = log  # type: ignore[attr-defined]
    record: Dict[str, Any] = {"binary": str(binary), "snapshot": str(snapshot), "loaded": False,
                              "failures": [], "server_log": str(work / "server.log")}
    deadline = time.time() + 120
    while True:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{http}/api/status", timeout=5):
                break
        except OSError:
            if server.poll() is not None or time.time() > deadline:
                record["failures"].append("the server did not start")
                return server, http, record
            time.sleep(0.5)
    t = time.perf_counter()
    code, text = import_snapshot(http, snapshot)
    record["import_s"] = round(time.perf_counter() - t, 2)
    if code != 200:
        record["failures"].append(f"import: HTTP {code}: {text[:300]}")
        return server, http, record
    record["loaded"] = True
    record["import_response"] = json.loads(text) if text.startswith("{") else text[:300]
    return server, http, record


def stop(server: subprocess.Popen) -> None:
    server.terminate()
    try:
        server.wait(timeout=30)
    except subprocess.TimeoutExpired:
        server.kill()
    log = getattr(server, "_edge_log", None)
    if log:
        log.close()


def measure(binary: Path, snapshot: Path, queries: List[Dict[str, Any]], rounds: int, timeout: float) -> Dict[str, Any]:
    server, http, record = start_and_load(binary, snapshot)
    record["rounds"] = rounds
    try:
        if not record["loaded"]:
            return record
        kinds = {q["id"]: q["kind"] for q in queries}
        samples: Dict[str, List[float]] = {q["id"]: [] for q in queries}
        for q in queries:  # warm-up, not counted
            _, fail = run_query(http, q, timeout)
            if fail:
                record["failures"].append(fail)
        if record["failures"]:
            return record
        for _ in range(rounds):
            for q in queries:
                ms, fail = run_query(http, q, timeout)
                if fail:
                    record["failures"].append(fail)
                samples[q["id"]].append(ms)
        record.update(summarise(samples, kinds))
    finally:
        stop(server)
    return record


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--binary", type=Path, required=True)
    ap.add_argument("--snapshot", type=Path, required=True)
    ap.add_argument("--queries", type=Path, default=DEFAULT_QUERIES)
    ap.add_argument("--rounds", type=int, default=20, help="timed passes over the set (default 20: 1,000 samples)")
    ap.add_argument("--timeout", type=float, default=30.0, help="seconds per query")
    ap.add_argument("--budget-ms", type=float, default=BUDGET_MS)
    ap.add_argument("--json", type=Path, help="write the record here")
    args = ap.parse_args(argv)

    queries = load_queries(args.queries)
    record = {"requirement": "HW-03", "budget_ms": args.budget_ms, "host": host(),
              **measure(args.binary, args.snapshot, queries, args.rounds, args.timeout)}
    record["verdict"] = verdict(record, args.budget_ms)
    if args.json:
        args.json.write_text(json.dumps(record, indent=2) + "\n")
    h = record["host"]
    where = h.get("model") or h.get("cpu") or h["machine"]
    print(f"host: {where} ({h['machine']}, {h.get('cpus')} cpus){'' if h['is_pi5'] else '  -- not a Pi 5: this is not HW-03'}")
    if record.get("loaded"):
        print(f"import: {record.get('import_s')} s")
    if "p95_ms" in record:
        print(f"{record['samples']} samples: p50 {record['p50_ms']:.2f} ms, p95 {record['p95_ms']:.2f} ms, p99 {record['p99_ms']:.2f} ms (budget {args.budget_ms:g})")
        for kind, ms in record["by_kind_p95_ms"].items():
            print(f"  {kind:<14} p95 {ms:.2f} ms")
    for f in record["failures"][:10]:
        print(f"FAIL {f}", file=sys.stderr)
    print("verdict:", "met" if record["verdict"] else "not met")
    return 0 if record["verdict"] else 1


if __name__ == "__main__":
    sys.exit(main())

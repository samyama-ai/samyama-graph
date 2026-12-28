#!/usr/bin/env python3
"""HW-04's feasibility floor: a 100K-edge snapshot served read-only in 512 MB on one core (#1679).

    python3 scripts/micro_tier_floor.py --image samyama:dev --snapshot micro-100k.sgsnap

What it does, and nothing else:

1. Starts the image's ``samyama --serve-snapshot`` in a container held to the
   Micro tier's budget: ``--memory 512m --memory-swap 512m`` (no swap: the two
   are equal), ``--cpus 1 --cpuset-cpus 0`` (one core, pinned).
2. Waits for it to answer, then runs a fixed, deterministic set of 50 reads --
   point lookups, one- and two-hop expansions, a scan aggregate, a top-k -- and
   one write, which must be refused.
3. Reads the container's own cgroup: ``memory.peak`` (the high-water mark over
   load and queries), ``memory.current``, and ``memory.events``' ``oom_kill``.
4. Writes one JSON record, with ``micro_tier_512mb_readonly_floor`` true only if
   the server loaded the snapshot, answered every read correctly, refused the
   write, was never OOM-killed, and peaked under 512 MiB.

**A floor, not the requirement.** HW-04 asks for a Pi Zero 2 W or Jetson Nano
class device. A cgroup on a server CPU bounds memory and cores, not the speed
of one core or of the memory under it, so the memory figure carries over and
the latencies do not. The record says so in ``"kind"``.

Latency is the server's own ``stats.elapsed_ms`` -- parse, plan and run --
not the round trip, which on Docker Desktop crosses a VM boundary.

Standard library only; needs ``docker`` on PATH.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

BUDGET_BYTES = 512 * 1024 * 1024
LIMITS = ["--memory", "512m", "--memory-swap", "512m", "--cpus", "1", "--cpuset-cpus", "0"]
CONTAINER = "samyama-micro-floor"


def queries(people: int = 20000) -> List[Tuple[str, Dict[str, Any], str]]:
    """The 50 reads, as (cypher, params, kind). Deterministic: the same ids every run."""
    ids = [(i * 7919) % people for i in range(10)]
    out: List[Tuple[str, Dict[str, Any], str]] = []
    for i in ids:
        out.append(("MATCH (p:Person {id: $id}) RETURN p.name AS name, p.age AS age", {"id": i}, "lookup"))
        out.append(("MATCH (p:Person {id: $id})-[:KNOWS]->(f) RETURN count(f) AS n", {"id": i}, "1-hop"))
        out.append(("MATCH (p:Person {id: $id})-[:KNOWS]->()-[:KNOWS]->(g) RETURN count(DISTINCT g) AS n", {"id": i}, "2-hop"))
        out.append(("MATCH (p:Person {id: $id})-[:LIVES_IN]->(c:City) RETURN c.name AS city", {"id": i}, "lookup"))
    for _ in range(5):
        out.append(("MATCH (p:Person) RETURN avg(p.age) AS a, count(p) AS n", {}, "scan"))
        out.append(("MATCH (p:Person) RETURN p.name AS name ORDER BY p.score DESC LIMIT 10", {}, "top-k"))
    return out


def percentile(values: List[float], q: float) -> Optional[float]:
    """Nearest-rank percentile; None for no values."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, -(-int(q * 100) * len(ordered) // 100))  # ceil(q * n)
    return ordered[min(rank, len(ordered)) - 1]


def verdict(record: Dict[str, Any]) -> bool:
    """Whether the run meets the floor. Every condition is named in the record."""
    return bool(
        record.get("loaded")
        and record.get("reads_ok") == record.get("reads")
        and record.get("write_refused")
        and record.get("oom_kills") == 0
        and record.get("peak_bytes") is not None
        and record["peak_bytes"] < BUDGET_BYTES
    )


def post(port: int, body: Dict[str, Any], timeout: float = 60.0) -> Tuple[int, Dict[str, Any]]:
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/api/query",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def docker(*args: str, check: bool = True) -> str:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=check).stdout.strip()


def cgroup(name: str) -> Optional[str]:
    try:
        return docker("exec", CONTAINER, "cat", f"/sys/fs/cgroup/{name}")
    except subprocess.CalledProcessError:
        return None


def run(image: str, snapshot: str, port: int, ready_timeout: float) -> Dict[str, Any]:
    snapshot = os.path.abspath(snapshot)
    docker("rm", "-f", CONTAINER, check=False)
    docker(
        "run", "-d", "--name", CONTAINER, *LIMITS,
        "-v", f"{os.path.dirname(snapshot)}:/data:ro", "-p", f"127.0.0.1:{port}:8080",
        image, "samyama", "--serve-snapshot", f"/data/{os.path.basename(snapshot)}",
        "--host", "0.0.0.0", "--http-port", "8080",
    )
    record: Dict[str, Any] = {
        "kind": "feasibility floor: cgroup-confined container on a server CPU, not a Micro-tier device",
        "image": image,
        "image_id": docker("image", "inspect", "-f", "{{.Id}}", image, check=False),
        "snapshot": os.path.basename(snapshot),
        "snapshot_bytes": os.path.getsize(snapshot),
        "limits": {"memory": "512m", "memory_swap": "512m (no swap)", "cpus": 1, "cpuset": "0"},
        "budget_bytes": BUDGET_BYTES,
    }
    try:
        started = time.monotonic()
        while True:
            try:
                status, body = post(port, {"query": "MATCH (n) RETURN count(n) AS n"}, timeout=5)
                if status == 200:
                    record["nodes"] = body["records"][0][0]
                    break
            except (urllib.error.URLError, ConnectionError, OSError, KeyError, IndexError):
                pass
            if docker("inspect", "-f", "{{.State.Running}}", CONTAINER, check=False) != "true":
                break
            if time.monotonic() - started > ready_timeout:
                break
            time.sleep(0.5)
        record["ready_seconds"] = round(time.monotonic() - started, 2)
        record["loaded"] = bool(record.get("nodes"))
        if record["loaded"]:
            _, body = post(port, {"query": "MATCH ()-[r]->() RETURN count(r) AS n"})
            record["edges"] = body.get("records", [[None]])[0][0]
            record["memory_after_load_bytes"] = int(cgroup("memory.current") or 0)
            latencies: Dict[str, List[float]] = {}
            ok = 0
            reads = queries()
            for cypher, params, kind in reads:
                status, body = post(port, {"query": cypher, "params": params})
                if status == 200 and body.get("records"):
                    ok += 1
                    ms = (body.get("stats") or {}).get("elapsed_ms")
                    if ms is not None:
                        latencies.setdefault(kind, []).append(float(ms))
            record["reads"], record["reads_ok"] = len(reads), ok
            every = [v for vs in latencies.values() for v in vs]
            record["server_ms"] = {
                "p50": percentile(every, 0.50),
                "p95": percentile(every, 0.95),
                "max": max(every) if every else None,
                "by_kind_p95": {k: percentile(v, 0.95) for k, v in sorted(latencies.items())},
            }
            status, body = post(port, {"query": "CREATE (:Person {id: -1})"})
            record["write_refused"] = status == 403
        peak = cgroup("memory.peak")
        record["peak_bytes"] = int(peak) if peak and peak.isdigit() else None
        events = cgroup("memory.events") or ""
        record["oom_kills"] = next(
            (int(l.split()[1]) for l in events.splitlines() if l.startswith("oom_kill ")), None
        )
        record["oom_killed"] = docker("inspect", "-f", "{{.State.OOMKilled}}", CONTAINER, check=False) == "true"
        if record["oom_killed"] and record["oom_kills"] is None:
            record["oom_kills"] = 1
    finally:
        record["logs_tail"] = docker("logs", "--tail", "5", CONTAINER, check=False)
        docker("rm", "-f", CONTAINER, check=False)
    record["micro_tier_512mb_readonly_floor"] = verdict(record)
    return record


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--image", required=True, help="a samyama image with --serve-snapshot")
    ap.add_argument("--snapshot", required=True, help="the .sgsnap to serve (micro_tier_snapshot example)")
    ap.add_argument("--port", type=int, default=18080)
    ap.add_argument("--ready-timeout", type=float, default=300.0)
    ap.add_argument("--out", help="also write the record here")
    a = ap.parse_args()
    record = run(a.image, a.snapshot, a.port, a.ready_timeout)
    text = json.dumps(record, indent=2)
    print(text)
    if a.out:
        with open(a.out, "w") as f:
            f.write(text + "\n")
    return 0 if record["micro_tier_512mb_readonly_floor"] else 1


if __name__ == "__main__":
    sys.exit(main())

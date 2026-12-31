#!/usr/bin/env python3
"""HW-15 (#1694): sustained query throughput per watt, for one tier.

HW-15 asks for sustained query throughput per watt, published for each tier,
measured on a Pi and a server. This script is the measurement; it supplies
neither the device nor the energy counter, and it never invents a figure
without one.

    cargo run --release --example edge_tier_kg -- --out edge-1m.sgsnap
    sudo python3 scripts/throughput_per_watt.py --tier server \\
        --binary target/release/samyama --snapshot edge-1m.sgsnap \\
        --energy rapl --json server-tpw.json

It serves the snapshot as `scripts/edge_tier_p95.py` does (same server start,
import and 50-query set), then:

1. **idle**: reads the energy source for `--idle-seconds` with the server
   loaded and nothing running, giving the host's idle power;
2. **load**: runs the set round-robin from `--clients` closed-loop clients for
   `--seconds`, counting the queries that answered 200 with rows.

It reports queries/s, average watts under load, **queries per joule**
(= queries/s per watt) in total, and the same above idle, and **joules per
1,000 queries** (COST-08, #1791: the same measurement turned round, 1000 /
queries per joule). Both are published because they answer different
questions: the total is what a power budget pays for, above-idle is what the
run adds. The clients run on the same host as the server, so what they use is
in both.

**The sources do not cover the same parts of the machine**, so every record and
table row says what its source covers (`energy_covers`). Only a meter sees the
whole machine; compare rows that cover the same thing.

Energy sources (`--energy`):

- `rapl`: Linux powercap (`/sys/class/powercap/intel-rapl:*/energy_uj`), the
  CPU packages only. Some hosts also have a `psys` domain for the platform,
  which already includes the packages, so it is not added. Usually needs root.
  The counter wraps at `max_energy_range_uj`; a wrap is undone.
- `meter:FILE`: an external meter's log, CSV `unix_seconds,watts` (a USB power
  meter or a smart plug). Integrated over each window by the trapezoid rule;
  the log must cover the whole window.
- `powermetrics`: macOS `powermetrics` (root), the `Combined Power` lines: CPU,
  GPU and neural engine.

With no readable source the script exits 2, before the server starts when that
can be known, and writes no figure: a
throughput-per-watt number without an energy measurement is not a number.
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parent))
import edge_tier_p95 as p95  # noqa: E402

TIERS = ("server", "workstation", "edge", "micro", "browser")


# ─────────────────────────────────────────────── energy sources

POWERCAP = Path("/sys/class/powercap")


def rapl_delta(before: int, after: int, max_range: int) -> int:
    """Microjoules between two readings of a counter that wraps at `max_range`."""
    return after - before if after >= before else after + max_range - before


def rapl_domains(root: Path = POWERCAP) -> List[Path]:
    """The CPU package domains: `intel-rapl:N` named `package-*`, not their
    `:N:M` subzones. A `psys` domain sits beside them and already includes
    them, so adding it would count the same energy twice."""
    return sorted(d for d in root.glob("intel-rapl:*")
                  if re.fullmatch(r"intel-rapl:\d+", d.name) and Path(d, "energy_uj").exists()
                  and Path(d, "name").read_text().startswith("package"))


class Rapl:
    covers = "CPU package"

    def __init__(self, root: Path = POWERCAP) -> None:
        self.domains = rapl_domains(root)
        if not self.domains:
            raise RuntimeError(f"no RAPL package domain under {root}")
        self.max = [int(Path(d, "max_energy_range_uj").read_text()) for d in self.domains]
        self.read()  # fails here, not mid-run, when the counter is root-only

    def read(self) -> List[int]:
        try:
            return [int(Path(d, "energy_uj").read_text()) for d in self.domains]
        except PermissionError as e:
            raise RuntimeError(f"RAPL is not readable ({e}); run as root, or use --energy meter:FILE") from e

    def window(self, run: Callable[[], None]) -> float:
        """Joules spent while `run` runs."""
        a = self.read()
        run()
        b = self.read()
        return sum(rapl_delta(x, y, m) for x, y, m in zip(a, b, self.max)) / 1e6


def integrate(samples: List[Tuple[float, float]], t0: float, t1: float) -> float:
    """Joules between t0 and t1 from (unix_seconds, watts) samples, trapezoid
    rule, interpolating at the window's edges. The samples must cover it."""
    pts = sorted(samples)
    if not pts or pts[0][0] > t0 or pts[-1][0] < t1:
        raise ValueError(f"the meter log does not cover {t0:.1f}..{t1:.1f}")

    def at(t: float) -> float:
        for (ta, wa), (tb, wb) in zip(pts, pts[1:]):
            if ta <= t <= tb:
                return wa if tb == ta else wa + (wb - wa) * (t - ta) / (tb - ta)
        return pts[-1][1]

    inner = [(t, w) for t, w in pts if t0 < t < t1]
    seq = [(t0, at(t0))] + inner + [(t1, at(t1))]
    return sum((tb - ta) * (wa + wb) / 2 for (ta, wa), (tb, wb) in zip(seq, seq[1:]))


def read_meter_csv(path: Path) -> List[Tuple[float, float]]:
    out = []
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or line[0].isalpha():
            continue
        t, w = line.split(",")[:2]
        out.append((float(t), float(w)))
    return out


class Meter:
    covers = "whole machine"

    def __init__(self, path: Path) -> None:
        if not path.is_file():
            raise RuntimeError(f"no meter log at {path}; start the meter first")
        self.path = path

    def window(self, run: Callable[[], None]) -> float:
        t0 = time.time()
        run()
        t1 = time.time()
        time.sleep(2)  # let the meter log the end of the window
        return integrate(read_meter_csv(self.path), t0, t1)


POWER_LINE = re.compile(r"Combined Power \(CPU \+ GPU \+ ANE\):\s*([0-9.]+)\s*mW")


def parse_powermetrics(text: str) -> List[float]:
    """Milliwatt samples from `powermetrics` output."""
    return [float(m) for m in POWER_LINE.findall(text)]


class PowerMetrics:
    covers = "CPU, GPU and ANE"

    def __init__(self) -> None:
        try:
            probe = subprocess.run(["powermetrics", "--samplers", "cpu_power", "-i", "100", "-n", "1"],
                                   capture_output=True, text=True, timeout=30)
        except (OSError, subprocess.TimeoutExpired) as e:
            raise RuntimeError(f"powermetrics did not run: {e}") from e
        if not parse_powermetrics(probe.stdout):
            raise RuntimeError(f"powermetrics gave no power sample (needs root): {probe.stderr.strip()[:200]}")

    def window(self, run: Callable[[], None]) -> float:
        proc = subprocess.Popen(["powermetrics", "--samplers", "cpu_power", "-i", "500"],
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        t0 = time.time()
        run()
        t1 = time.time()
        proc.terminate()
        out, err = proc.communicate(timeout=10)
        mw = parse_powermetrics(out)
        if not mw:
            raise RuntimeError(f"powermetrics gave no power samples (needs root): {err.strip()[:200]}")
        return sum(mw) / len(mw) / 1000.0 * (t1 - t0)


def energy_source(spec: str):
    if spec == "rapl":
        return Rapl()
    if spec.startswith("meter:"):
        return Meter(Path(spec[len("meter:"):]))
    if spec == "powermetrics":
        return PowerMetrics()
    raise ValueError(f"--energy must be rapl, meter:FILE or powermetrics, not {spec!r}")


# ─────────────────────────────────────────────── the run

def summarise(tier: str, idle_j: float, idle_s: float, load_j: float, load_s: float, answered: int) -> Dict[str, Any]:
    idle_w = idle_j / idle_s
    load_w = load_j / load_s
    qps = answered / load_s
    above = load_w - idle_w
    return {
        "tier": tier,
        "idle_watts": round(idle_w, 3),
        "load_watts": round(load_w, 3),
        "queries": answered,
        "queries_per_second": round(qps, 3),
        "queries_per_joule": round(qps / load_w, 4) if load_w > 0 else None,
        "queries_per_joule_above_idle": round(qps / above, 4) if above > 0 else None,
        # COST-08 (#1791) asks for energy the other way round.
        "joules_per_1000_queries": round(1000 * load_w / qps, 3) if qps > 0 else None,
        "joules_per_1000_queries_above_idle": round(1000 * above / qps, 3) if qps > 0 and above > 0 else None,
    }


def table_row(r: Dict[str, Any]) -> str:
    h = r.get("host", {})
    where = h.get("model") or h.get("cpu") or h.get("machine", "?")
    return (f"| {r['tier']} | {where} | {r['energy_covers']} | {r['queries_per_second']} | {r['load_watts']} | {r['idle_watts']} | "
            f"{r['queries_per_joule']} | {r['queries_per_joule_above_idle']} | "
            f"{r['joules_per_1000_queries']} | {r['joules_per_1000_queries_above_idle']} |")


def load(port: int, queries: List[Dict[str, Any]], clients: int, seconds: float, timeout: float) -> Tuple[int, List[str]]:
    done = [0] * clients
    failures: List[str] = []
    stop = time.time() + seconds

    def client(i: int) -> None:
        k = i
        while time.time() < stop:
            _, fail = p95.run_query(port, queries[k % len(queries)], timeout)
            if fail:
                failures.append(fail)
            else:
                done[i] += 1
            k += 1

    threads = [threading.Thread(target=client, args=(i,)) for i in range(clients)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return sum(done), failures


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--tier", choices=TIERS, required=True)
    ap.add_argument("--binary", type=Path, required=True)
    ap.add_argument("--snapshot", type=Path, required=True)
    ap.add_argument("--energy", required=True, help="rapl, meter:FILE or powermetrics")
    ap.add_argument("--queries", type=Path, default=p95.DEFAULT_QUERIES)
    ap.add_argument("--seconds", type=float, default=300.0, help="sustained load (default 5 min)")
    ap.add_argument("--idle-seconds", type=float, default=30.0)
    ap.add_argument("--clients", type=int, default=4)
    ap.add_argument("--timeout", type=float, default=30.0)
    ap.add_argument("--json", type=Path)
    args = ap.parse_args(argv)

    try:
        source = energy_source(args.energy)
    except (RuntimeError, ValueError) as e:
        print(f"no energy measurement: {e}", file=sys.stderr)
        return 2
    queries = p95.load_queries(args.queries)
    server, port, record = p95.start_and_load(args.binary, args.snapshot)
    try:
        if not record["loaded"]:
            print("load failed:", record["failures"], file=sys.stderr)
            return 1
        for q in queries:  # warm-up, and every query must answer
            _, fail = p95.run_query(port, q, args.timeout)
            if fail:
                print("FAIL", fail, file=sys.stderr)
                return 1
        idle_j = source.window(lambda: time.sleep(args.idle_seconds))
        box: Dict[str, Any] = {}

        def run() -> None:
            box["t"] = time.time()
            box["answered"], box["failures"] = load(port, queries, args.clients, args.seconds, args.timeout)
            box["t"] = time.time() - box["t"]

        load_j = source.window(run)
    except (RuntimeError, ValueError, OSError) as e:
        print(f"no energy measurement: {e}", file=sys.stderr)
        return 2
    finally:
        p95.stop(server)
    if box["failures"]:
        print(f"{len(box['failures'])} failures, e.g. {box['failures'][0]}", file=sys.stderr)
        return 1
    rec = {"requirement": "HW-15", "energy": args.energy, "energy_covers": source.covers, "clients": args.clients, "host": p95.host(),
           **summarise(args.tier, idle_j, args.idle_seconds, load_j, box["t"], box["answered"])}
    if args.json:
        args.json.write_text(json.dumps(rec, indent=2) + "\n")
    print("| tier | host | energy covers | queries/s | load W | idle W | queries/J | queries/J above idle | J/1,000 queries | J/1,000 above idle |")
    print("|---|---|---|---:|---:|---:|---:|---:|---:|---:|")
    print(table_row(rec))
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Power loss under a real server: LazyFS drops every unsynced byte (#2208).

`crash_consistency.py` kills the server with SIGKILL. That is a process that
died, and what it had written to the OS page cache survives it: a write that
was acknowledged without an fsync still reaches disk, so a missing fsync is
invisible to it. A power cut is different -- the page cache goes too.

LazyFS (https://github.com/dsrhaslab/lazyfs) is a FUSE file system with its own
page cache that writes to the backing directory only on `fsync`. Writing
`lazyfs::clear-cache` to its fault FIFO throws away everything not yet synced,
which is what a power cut does to a machine. So each cycle here:

1. starts the server with `--data-path` on the LazyFS mount,
2. writes `CREATE (:Power {seq: i})` from a thread, recording every 200,
3. after a random delay, SIGKILLs the server *and* clears LazyFS's cache,
4. restarts the server on the same directory and reads back what survived.

With `SAMYAMA_FSYNC=1` every acknowledged write must survive; that is the
promise `docs/ACID-GUARANTEES.md` §4 makes for the mode, and the run fails if
one is lost. Without it the engine does not fsync, and losing acknowledged
writes is the documented cost: the `--control` cycles run that way and report
the loss, which is also the check that the harness can lose data at all -- a
"power cut" that loses nothing even without fsync is not one.

Needs Linux, FUSE 3 and a LazyFS build:

    python3 scripts/lazyfs_power_loss.py --lazyfs ~/lazyfs --cycles 20 \\
        --binary target/debug/samyama --json out.json

The nightly workflow builds LazyFS and runs this (docs/FAULT-INJECTION.md).
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import crash_consistency as cc  # noqa: E402  (the server helpers are shared)


def tail_of(path: Path, lines: int = 20) -> str:
    """The last lines of a log, for an error message."""
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return "(no output)"
    return "\n".join(text.splitlines()[-lines:]) or "(no output)"


def keep_server_logs(logs: Path, beside: Path) -> None:
    """Every server start's output, in one file next to the report (#2556)."""
    files = sorted(logs.glob("*.log")) if logs.is_dir() else []
    if not files:
        return
    with open(beside.with_name(f"{beside.stem}.server.log"), "w", encoding="utf-8") as out:
        for f in files:
            out.write(f"===== {f.stem} =====\n")
            out.write(f.read_text(encoding="utf-8", errors="replace"))
            out.write("\n")


class LazyFS:
    """One LazyFS mount, its fault FIFO and the FIFO it reports completion on."""

    def __init__(self, checkout: Path, work: Path):
        self.checkout = checkout
        self.mnt = work / "mnt"
        self.root = work / "root"
        self.fifo = work / "faults.fifo"
        self.done = work / "faults_completed.fifo"
        self.config = work / "lazyfs.toml"
        self.log = work / "lazyfs.log"
        self.output = work / "lazyfs.out"
        self.proc: subprocess.Popen | None = None
        for d in (self.mnt, self.root):
            d.mkdir(parents=True, exist_ok=True)
        self.config.write_text(
            "[faults]\n"
            f'fifo_path="{self.fifo}"\n'
            f'fifo_path_completed="{self.done}"\n'
            "[cache]\n"
            "apply_eviction=false\n"
            "[cache.simple]\n"
            'custom_size="1GB"\n'
            "blocks_per_page=1\n"
            # `filesystem`, one word: a TOML section name cannot hold a space, and
            # LazyFS aborts on the parse error before it mounts (#2556).
            "[filesystem]\n"
            "log_all_operations=false\n"
            f'logfile="{self.log}"\n',
            encoding="utf-8",
        )

    def mount(self) -> None:
        script = self.checkout / "lazyfs" / "scripts" / "mount-lazyfs.sh"
        # LazyFS reports a bad config on stderr and exits before it opens its own
        # log, so its output is kept: a mount failure must say why (#2556).
        with open(self.output, "wb") as out:
            self.proc = subprocess.Popen(
                [str(script), "-c", str(self.config), "-m", str(self.mnt), "-r", str(self.root),
                 "-f"],
                cwd=self.checkout / "lazyfs",
                stdout=out,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        end = time.time() + 30
        while time.time() < end:
            if os.path.ismount(self.mnt) and self.fifo.exists():
                return
            if self.proc.poll() is not None:
                raise RuntimeError(f"LazyFS exited while mounting (code {self.proc.returncode}):\n"
                                   f"{self.tail()}")
            time.sleep(0.1)
        raise RuntimeError(f"LazyFS did not mount within 30 s:\n{self.tail()}")

    def tail(self, lines: int = 20) -> str:
        """The last lines LazyFS printed, for an error message."""
        return tail_of(self.output, lines)

    def keep_logs(self, beside: Path) -> None:
        """Copy LazyFS's output and log next to the report, for the run's artifact."""
        for src in (self.output, self.log):
            if src.exists():
                shutil.copyfile(src, beside.with_name(f"{beside.stem}.{src.name}"))

    def clear_cache(self) -> None:
        """Drop every unsynced byte, and wait until LazyFS says it has."""
        # Open the completion FIFO first: LazyFS writes to it once the command
        # is done, and a writer with no reader would block it.
        reader = os.open(self.done, os.O_RDONLY | os.O_NONBLOCK)
        try:
            with open(self.fifo, "w", encoding="utf-8") as f:
                f.write("lazyfs::clear-cache\n")
            end = time.time() + 30
            got = b""
            while time.time() < end and b"finished" not in got:
                try:
                    got += os.read(reader, 256)
                except BlockingIOError:
                    pass
                time.sleep(0.05)
            if b"finished" not in got:
                raise RuntimeError("LazyFS did not confirm clear-cache within 30 s")
        finally:
            os.close(reader)

    def unmount(self) -> None:
        subprocess.run(["fusermount3", "-uz", str(self.mnt)], check=False,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if self.proc is not None:
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(os.getpgid(self.proc.pid), 9)


def one_cycle(fs: LazyFS, cycle: int, rng: random.Random, fsync: bool,
              min_delay: float, max_delay: float, logs: Path) -> dict:
    data_dir = fs.mnt / f"cycle-{cycle}"
    data_dir.mkdir()
    env = dict(os.environ)
    if fsync:
        env["SAMYAMA_FSYNC"] = "1"
    else:
        env.pop("SAMYAMA_FSYNC", None)
    resp_port, http_port = cc.free_port(), cc.free_port()

    # The server's own output is the only account of why a start failed, so it
    # is kept, outside the LazyFS mount the power cut clears (#2556).
    def start(when: str) -> tuple[subprocess.Popen, Path]:
        log = logs / f"cycle-{cycle:02d}-{when}.log"
        with open(log, "w", encoding="utf-8") as out:
            proc = subprocess.Popen(
                [str(cc.BINARY), "--port", str(resp_port), "--http-port", str(http_port),
                 "--data-path", str(data_dir)],
                stdout=out, stderr=subprocess.STDOUT,
                start_new_session=True, env=env,
            )
        return proc, log

    def failed(error: str, proc: subprocess.Popen, log: Path, **extra) -> dict:
        # None: still running when the wait gave up, rather than exited.
        code = proc.poll()
        cc.kill9(proc)
        return {"cycle": cycle, "fsync": fsync, "error": error, **extra,
                "exit_code": code, "server_tail": tail_of(log, 10)}

    proc, log = start("1-start")
    if not cc.wait_ready(http_port, proc):
        return failed("server did not start", proc, log)

    acked: list[int] = []
    in_flight: list[int] = []
    stop = threading.Event()

    def writer() -> None:
        i = 0
        while not stop.is_set():
            i += 1
            in_flight.append(i)
            try:
                cc.query(http_port, f"CREATE (:Power {{seq: {i}}})", timeout=10.0)
                acked.append(i)
            except Exception:
                return

    t = threading.Thread(target=writer, daemon=True)
    t.start()
    delay = rng.uniform(min_delay, max_delay)
    time.sleep(delay)
    # The power cut: the process and the page cache, together. The kill comes
    # first so nothing the server does after the cut can sync.
    cc.kill9(proc)
    stop.set()
    t.join(timeout=30)
    fs.clear_cache()

    proc2, log2 = start("2-restart")
    try:
        if not cc.wait_ready(http_port, proc2, deadline_s=60.0):
            return failed("server did not restart after the power cut", proc2, log2,
                          acked=len(acked))
        res = cc.query(http_port, "MATCH (n:Power) RETURN n.seq AS seq", timeout=60.0)
        survived = set()
        for row in res.get("data", res.get("records", [])):
            v = row.get("seq") if isinstance(row, dict) else row[0]
            if isinstance(v, (int, float)):
                survived.add(int(v))
    finally:
        cc.kill9(proc2)

    acked_set = set(acked)
    undecided = set(in_flight) - acked_set
    return {
        "cycle": cycle,
        "fsync": fsync,
        "delay_s": round(delay, 3),
        "acked": len(acked),
        "survived": len(survived),
        "acked_lost_count": len(acked_set - survived),
        "acked_lost": sorted(acked_set - survived)[:20],
        "unacked_present_count": len(survived - acked_set - undecided),
        "survivors_past_the_gap": len(survived) - cc.prefix_length(in_flight, survived),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lazyfs", required=True, help="a built LazyFS checkout")
    ap.add_argument("--binary", required=True, help="the samyama server binary")
    ap.add_argument("--cycles", type=int, default=20, help="power cuts with SAMYAMA_FSYNC=1")
    ap.add_argument("--control", type=int, default=3,
                    help="power cuts without fsync, reported and not judged")
    ap.add_argument("--min-delay", type=float, default=0.2)
    ap.add_argument("--max-delay", type=float, default=1.5)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--json", type=str)
    a = ap.parse_args()

    cc.BINARY = Path(a.binary).resolve()
    if not cc.BINARY.exists():
        print(f"{cc.BINARY} does not exist", file=sys.stderr)
        return 2
    rng = random.Random(a.seed)
    work = Path(tempfile.mkdtemp(prefix="samyama-lazyfs-"))
    fs = LazyFS(Path(a.lazyfs).resolve(), work)
    logs = work / "server"
    logs.mkdir()
    results = []
    try:
        fs.mount()
        plan = [True] * a.cycles + [False] * a.control
        for c, fsync in enumerate(plan, start=1):
            r = one_cycle(fs, c, rng, fsync, a.min_delay, a.max_delay, logs)
            results.append(r)
            print(f"  cycle {c}: {r}", file=sys.stderr)
    finally:
        fs.unmount()
        if a.json:
            fs.keep_logs(Path(a.json))
            keep_server_logs(logs, Path(a.json))
        shutil.rmtree(work, ignore_errors=True)

    judged = [r for r in results if r["fsync"]]
    control = [r for r in results if not r["fsync"]]
    errored = [r for r in judged if "error" in r]
    lost = [r for r in judged if r.get("acked_lost_count", 0) > 0]
    phantom = [r for r in judged if r.get("unacked_present_count", 0) > 0]
    gaps = [r for r in judged if r.get("survivors_past_the_gap", 0) > 0]
    control_lost = sum(r.get("acked_lost_count", 0) for r in control)
    doc = {
        "seed": a.seed,
        "cycles_fsync": len(judged),
        "cycles_errored": len(errored),
        "cycles_losing_acknowledged_writes": len(lost),
        "cycles_with_unacknowledged_writes_present": len(phantom),
        "cycles_not_a_prefix": len(gaps),
        "control_cycles": len(control),
        "control_acknowledged_writes_lost": control_lost,
        "cycles": results,
    }
    out = json.dumps(doc, indent=2)
    if a.json:
        Path(a.json).write_text(out, encoding="utf-8")
    print(out)
    if control and control_lost == 0:
        print("::warning::the control cycles (no fsync) lost nothing: the power cut may not be "
              "dropping the page cache, so the fsync cycles prove less than they appear to",
              file=sys.stderr)
    bad = len(errored) + len(lost) + len(phantom) + len(gaps)
    if bad:
        print(f"::error::{len(lost)} cycle(s) lost acknowledged writes under SAMYAMA_FSYNC=1, "
              f"{len(phantom)} recovered unacknowledged ones, {len(gaps)} were not a prefix, "
              f"{len(errored)} errored (seed {a.seed})", file=sys.stderr)
        return 1
    print(f"{len(judged)} power cuts with fsync: no acknowledged write lost", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

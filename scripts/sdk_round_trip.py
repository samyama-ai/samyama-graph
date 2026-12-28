#!/usr/bin/env python3
"""API-04: every value type round-trips through every SDK, against a server (#2268).

    python3 scripts/sdk_round_trip.py --bin target/release/samyama \\
        --python sdk/python/.venv/bin/python --json sdk_round_trip.json

The three suites have existed since #1728, sharing one fixture
(`sdk/fixtures/value_types.json`), but the halves that talk to a real engine
only run when `SAMYAMA_URL` names one, and nothing ever set it: CI ran the
TypeScript decoding tests with the engine half skipped, and the nightly
Python job did not select `test_value_types.py` at all. A suite that skips is a
green tick over a check that never ran. This starts a throwaway server, points
every suite at it and refuses to call a skip a pass.

| SDK | What runs | Against |
|---|---|---|
| Rust | `cargo test -p samyama-sdk --test value_types_round_trip` | the engine's own HTTP router (buffered and streamed) and the embedded client, in-process |
| TypeScript | `node --test dist/tests/value-types.test.js` after `npm ci && npm run build` | the server this script started |
| Python | `pytest tests/test_value_types.py`, with an interpreter that has the extension built | the embedded client and the server this script started |

The report says, per SDK, whether it ran, how many tests passed, failed and
were skipped, and how many of the fixture's cases reached the server. The
answer, `type_round_trip_suite`, is true only when all three ran, none failed,
none skipped, and each sent every case to the server.

Exit status: 0 when that answer is true, 1 when a suite failed or skipped, 2
when a suite could not be run at all (no server binary, no Node, no Python
extension) -- "we looked and it loses data" and "nobody could look" are
different claims, and a caller should be able to tell them apart.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FIXTURE = ROOT / "sdk" / "fixtures" / "value_types.json"
TS_DIR = ROOT / "sdk" / "typescript"
PY_DIR = ROOT / "sdk" / "python"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def fixture_cases() -> int:
    data = json.loads(FIXTURE.read_text())
    cases = data["cases"] if isinstance(data, dict) else data
    return len(cases)


def run(cmd: list[str], cwd: Path, env: dict | None = None, timeout: int = 3600) -> subprocess.CompletedProcess:
    print(f"$ {' '.join(cmd)}  (in {cwd.relative_to(ROOT) if cwd != ROOT else '.'})", flush=True)
    return subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout)


def tail(text: str, n: int = 40) -> str:
    return "\n".join(text.strip().splitlines()[-n:])


class Server:
    """A throwaway engine: no data directory, free ports, stopped on exit."""

    def __init__(self, binary: Path):
        self.http = free_port()
        self.resp = free_port()
        self.log = tempfile.NamedTemporaryFile("w+", suffix=".log", delete=False)
        self.proc = subprocess.Popen(
            [str(binary), "--ephemeral", "--port", str(self.resp), "--http-port", str(self.http)],
            stdout=self.log, stderr=subprocess.STDOUT,
        )
        self.url = f"http://127.0.0.1:{self.http}"

    def wait(self, seconds: int = 120) -> str | None:
        deadline = time.time() + seconds
        while time.time() < deadline:
            if self.proc.poll() is not None:
                return f"exited with {self.proc.returncode}: {tail(Path(self.log.name).read_text(), 20)}"
            try:
                with urllib.request.urlopen(f"{self.url}/api/status", timeout=2) as r:
                    if r.status == 200:
                        return None
            except OSError:
                time.sleep(0.5)
        return f"no answer on {self.url}/api/status after {seconds}s"

    def alive(self) -> bool:
        return self.proc.poll() is None

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        os.unlink(self.log.name)


def rust_suite() -> dict:
    """In-process: the SDK's remote client against the engine's router, and embedded."""
    cmd = ["cargo", "test", "-p", "samyama-sdk", "--test", "value_types_round_trip"]
    p = run(cmd, ROOT)
    counts = {"passed": 0, "failed": 0, "skipped": 0}
    for m in re.finditer(r"test result: \w+\. (\d+) passed; (\d+) failed; (\d+) ignored", p.stdout):
        counts["passed"] += int(m.group(1))
        counts["failed"] += int(m.group(2))
        counts["skipped"] += int(m.group(3))
    ran = p.returncode == 0 or counts["passed"] + counts["failed"] > 0
    return {
        "ran": ran,
        **counts,
        # The Rust suite checks every case through the remote client in-process;
        # it does not use the server this script started.
        "cases_sent_to_server": None,
        "against": "the engine's HTTP router in-process, buffered and streamed, and the embedded client",
        "command": " ".join(cmd),
        "exit": p.returncode,
        "output_tail": tail(p.stdout + p.stderr) if p.returncode else "",
        **({} if ran else {"why_not_run": tail(p.stderr, 20)}),
    }


def typescript_suite(url: str, cases: int) -> dict:
    cmd = ["node", "--test", "dist/tests/value-types.test.js"]
    if not shutil.which("node") or not shutil.which("npm"):
        return {"ran": False, "why_not_run": "node or npm is not on PATH", "command": " ".join(cmd)}
    build = run(["npm", "ci"], TS_DIR)
    if build.returncode != 0:
        build = run(["npm", "install"], TS_DIR)
    if build.returncode == 0:
        build = run(["npm", "run", "build"], TS_DIR)
    if build.returncode != 0:
        return {"ran": False, "why_not_run": "the TypeScript SDK did not build",
                "output_tail": tail(build.stdout + build.stderr), "command": " ".join(cmd)}

    p = run(cmd, TS_DIR, env={**os.environ, "SAMYAMA_URL": url})
    out = p.stdout

    def count(label: str) -> int:
        m = re.search(rf"^# {label} (\d+)$", out, re.MULTILINE)
        return int(m.group(1)) if m else 0

    # A skipped `describe` is reported as one `# SKIP` line and is not in the
    # `# skipped` total, which is how the engine half stayed invisible.
    suite_skips = len(re.findall(r"# SKIP", out))
    # Every test inside "against a real engine" is one case sent to the server.
    block = re.search(r"# Subtest: value types: against a real engine\n(.*?)\n(?:not )?ok \d+ - value types: against a real engine",
                      out, re.DOTALL)
    sent = len(re.findall(r"^\s+ok \d+ - ", block.group(1), re.MULTILINE)) if block else 0
    return {
        "ran": count("tests") > 0,
        "passed": count("pass"),
        "failed": count("fail"),
        "skipped": count("skipped") + suite_skips,
        "cases_sent_to_server": sent,
        "cases_expected": cases,
        "against": url,
        "command": " ".join(cmd),
        "exit": p.returncode,
        "output_tail": tail(out + p.stderr) if p.returncode else "",
    }


def python_suite(python: str | None, url: str, cases: int) -> dict:
    cmd = ["pytest", "-q", "-rs", "tests/test_value_types.py"]
    if not python:
        return {"ran": False, "why_not_run": "no --python interpreter with the SDK built (maturin develop)",
                "command": " ".join(cmd)}
    probe = run([python, "-c", "import samyama, pytest; samyama.SamyamaClient.embedded()"], PY_DIR)
    if probe.returncode != 0:
        return {"ran": False, "why_not_run": f"{python} cannot import the built SDK and pytest",
                "output_tail": tail(probe.stderr, 10), "command": " ".join(cmd)}
    with tempfile.TemporaryDirectory() as tmp:
        junit = Path(tmp) / "junit.xml"
        p = run([python, "-m", *cmd, f"--junitxml={junit}"], PY_DIR, env={**os.environ, "SAMYAMA_URL": url})
        counts = {"passed": 0, "failed": 0, "skipped": 0}
        sent = 0
        if junit.exists():
            for case in ET.parse(junit).getroot().iter("testcase"):
                if case.find("skipped") is not None:
                    counts["skipped"] += 1
                elif case.find("failure") is not None or case.find("error") is not None:
                    counts["failed"] += 1
                else:
                    counts["passed"] += 1
                    if case.get("name", "").startswith("test_remote_round_trip"):
                        sent += 1
    return {
        "ran": sum(counts.values()) > 0,
        **counts,
        "cases_sent_to_server": sent,
        "cases_expected": cases,
        "against": f"{url} and the embedded client",
        "command": " ".join([python, "-m", *cmd]),
        "exit": p.returncode,
        "output_tail": tail(p.stdout + p.stderr) if p.returncode else "",
    }


def judge(sdk: dict, cases: int, needs_server: bool) -> str:
    if not sdk.get("ran"):
        return "not_run"
    if sdk.get("failed") or sdk.get("exit"):
        return "fail"
    if sdk.get("skipped"):
        return "skipped"
    if needs_server and sdk.get("cases_sent_to_server", 0) < cases:
        return "incomplete"
    return "pass"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--bin", default=str(ROOT / "target" / "release" / "samyama"),
                    help="the server binary to run the remote halves against")
    ap.add_argument("--python", help="an interpreter with the Python SDK built into it")
    ap.add_argument("--json", help="write the report here")
    ap.add_argument("--only", choices=["rust", "typescript", "python"], action="append",
                    help="run only these SDKs (repeatable); the verdict then covers only them")
    args = ap.parse_args()
    # Absolute, because the Python suite runs it from sdk/python: a relative
    # path resolves against that directory and is not found (#2567). abspath,
    # not resolve(): the venv's python is a symlink, and following it would
    # leave the venv and lose the SDK built into it.
    if args.python:
        args.python = os.path.abspath(args.python)

    cases = fixture_cases()
    wanted = args.only or ["rust", "typescript", "python"]
    report: dict = {"requirement": "API-04", "fixture": str(FIXTURE.relative_to(ROOT)),
                    "fixture_cases": cases, "sdks": {}}

    binary = Path(args.bin)
    server = None
    if any(s in wanted for s in ("typescript", "python")):
        if not binary.is_file():
            print(f"FAIL: no server binary at {binary}; cargo build --release --bin samyama")
            report["error"] = f"no server binary at {binary}"
        else:
            server = Server(binary)
            err = server.wait()
            if err:
                report["error"] = f"the server did not start: {err}"
                server.stop()
                server = None

    try:
        if "rust" in wanted:
            report["sdks"]["rust"] = rust_suite()
        for name, fn in (("typescript", typescript_suite), ("python", python_suite)):
            if name not in wanted:
                continue
            if server is None:
                report["sdks"][name] = {"ran": False, "why_not_run": report.get("error", "no server")}
            elif name == "typescript":
                report["sdks"][name] = fn(server.url, cases)
            else:
                report["sdks"][name] = fn(args.python, server.url, cases)
        if server is not None and not server.alive():
            report["error"] = "the server died during the run"
    finally:
        if server is not None:
            server.stop()

    for name, sdk in report["sdks"].items():
        sdk["verdict"] = judge(sdk, cases, needs_server=name != "rust")
    verdicts = [s["verdict"] for s in report["sdks"].values()]
    report["type_round_trip_suite"] = (
        len(verdicts) == len(wanted) and all(v == "pass" for v in verdicts) and "error" not in report
    )

    for name, sdk in report["sdks"].items():
        extra = (f", {sdk['cases_sent_to_server']}/{cases} cases sent to the server"
                 if sdk.get("cases_sent_to_server") is not None else "")
        why = f" ({sdk['why_not_run']})" if sdk.get("why_not_run") else ""
        print(f"{sdk['verdict']:<10} {name:<11} {sdk.get('passed', 0)} passed, "
              f"{sdk.get('failed', 0)} failed, {sdk.get('skipped', 0)} skipped{extra}{why}")
        if sdk.get("output_tail") and sdk["verdict"] != "pass":
            print(sdk["output_tail"])
    print(f"type_round_trip_suite: {str(report['type_round_trip_suite']).lower()}")

    if args.json:
        Path(args.json).write_text(json.dumps(report, indent=2) + "\n")
    if report["type_round_trip_suite"]:
        return 0
    return 2 if "not_run" in verdicts or "error" in report else 1


if __name__ == "__main__":
    sys.exit(main())

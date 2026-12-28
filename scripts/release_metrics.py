#!/usr/bin/env python3
"""Write one release's quality-metrics ledger entry (#2669, item 6).

docs/QUALITY-METRICS-TRIFECTA.md defines three pillars of release quality --
Runtime (R1-R16), Build/CI/SAST (B1-B12) and Hygiene (HY1-HY10) -- and plans
their per-release collection. This is that collection for Runtime and Hygiene.
Build/CI/SAST has its own owner and is written as an explicit stub (every value
null, status not_measured) for that owner to fill in.

Where each value comes from:

  R1        RELEASE-GATE.json on the `release-gate` branch: the verdict the
            tag job checked (--gate-verdict/--gate-commit), or, re-run later,
            the newest verdict whose engine_commit is in the tag's history
  R3        the `instruction-counts` check run on the release PR's head
  R4-R16    the envelope of a full measurement (--runtime-envelope), if one is
            given; a measurement of an older release is written as `stale`
            with the release it measured, never as this release's value
  R2        not measured here: the changepoint series is kept in the
            benchmarks repository, which this workflow cannot read
  HY1-HY4   GitHub API (branches, pull requests, open issues), as of
            collected_at
  HY5       the latest completed run of triage-sla.yml
  HY6       not measured yet (needs the #2672 workflow)
  HY7, HY8  `git grep` of the tag's *.rs files for `#[ignore = "known bug ..."]`
            and `#[ignore = "known failure ..."]` attributes; doc comments that
            mention the form are not attributes and are not counted. HY8 is
            the HY7 entries filed under the fuzz/Miri/TLP-NoREC (#2206) and
            fault-injection (#2208) tracking issues
  HY9       crates.io, PyPI, npm and GHCR: is each package the tag's manifests
            mean to publish there at the tag's version
  HY10      `version` in Cargo.toml on origin/main and origin/dev

**Nothing is invented.** A value that was not read is `null`, with a status
saying why: `not_measured` (no source exists yet), `error` (the source could not
be read), `skipped` (an --offline run). `stale` is a real value of an older
release, labelled as such. Only `ok` and `stale` carry a value.

A source that is down does not stop the run: that metric is `error` and the rest
are still written. Exit 0 once the ledger is written; 1 when --check finds the
ledger malformed; 2 on bad usage.

The ledger is YAML, written without a YAML library: every string is emitted
JSON-quoted, which YAML reads as the same string. --format json writes JSON.

    GH_TOKEN=$(gh auth token) python3 scripts/release_metrics.py --tag v1.21.0 \\
        --out release-metrics-ledger.yaml --check
    python3 scripts/release_metrics.py --tag v1.21.0 --offline --format json

Test: python3 scripts/test_release_metrics.py
"""

from __future__ import annotations

import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import tempfile
import time
import tomllib
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

sys.path.insert(0, str(Path(__file__).resolve().parent))
import adoption_report  # noqa: E402  (http_get, get_json, packages)
from adoption_report import NotFound, Unavailable  # noqa: E402

REPO = "samyama-ai/samyama-graph"
SCHEMA = 1
LONG_LIVED = ("main", "dev", "release-gate")
INSTRUCTION_COUNTS_CHECK = "instruction-counts (hot loops under Valgrind)"
TRIAGE_WORKFLOW = "triage-sla.yml"
# HY8: the tracking issues the fuzz/Miri/TLP-NoREC (#2206) and the failpoint /
# network-simulation (#2208) suites file their known defects under.
ESCAPE_ISSUES = {"#2206": "fuzz", "#2208": "fault_injection"}
STATUSES = ("ok", "stale", "not_measured", "error", "skipped")
VALUED = ("ok", "stale")
TAG_OK = re.compile(r"v[0-9]+\.[0-9]+\.[0-9]+")
SHA_OK = re.compile(r"[0-9a-f]{40}")
GATE_SCAN_LIMIT = 200
# A real attribute: the line starts with it. `//! #[ignore = "known bug ..."]`
# in a doc comment starts with `//` and is not matched.
KNOWN_DEFECT = re.compile(r'^\s*#\[ignore\s*=\s*"known (bug|failure)\b(.*)"\s*\]')

Fetch = Callable[[str, dict], "tuple[int, bytes]"]


# --- definitions -----------------------------------------------------------

def _d(mid, name, unit, target, gate):
    return {"id": mid, "name": name, "unit": unit, "target": target, "gate": gate}


RUNTIME = [
    _d("R1", "Performance regression gate verdict (CH-REGRESS)", "pass / fail",
       "pass", "blocks a release tag"),
    _d("R2", "Benches drifting under the gate", "% change per bench since changepoint",
       None, "reports"),
    _d("R3", "Hot-loop instruction counts", "conclusion of the instruction-counts check on the release PR",
       "success", "blocks a merge (in ci-ok)"),
    _d("R4", "Concurrent read tail latency", "read p99 at N clients / single-client p50", "<= 3x", "reports"),
    _d("R5", "Intra-query parallelism", "cores used by one deep traversal", ">= 4", "reports"),
    _d("R6", "Memory per edge", "resident bytes / edge", "<= 256", "reports"),
    _d("R7", "Bulk ingest rate", "edges / s (CSV)", ">= 500000", "reports"),
    _d("R8", "Sustained write throughput", "node writes / s (8 clients, fsync off)", None, "reports"),
    _d("R9", "Cold start", "seconds to serve with 10M edges", "<= 2", "reports"),
    _d("R10", "LDBC suite completion", "queries complete / total", "all complete, 0 empty", "reports"),
    _d("R11", "LDBC per-query latency", "median ms per query, SF1", None, "reports"),
    _d("R12", "Crash safety", "acknowledged writes lost / kill points", "0", "reports"),
    _d("R13", "Isolation anomalies", "anomalies observed", "0", "reports"),
    _d("R14", "Determinism across thread counts", "identical answers at 1 / 8 / 32 threads",
       "identical", "reports"),
    _d("R15", "Snapshot backward compatibility", "older-release snapshots that load / total", "all", "reports"),
    _d("R16", "openCypher TCK pass rate (with coverage)", "passed / evaluated, evaluated / corpus",
       None, "reports"),
]

BUILD = [
    _d("B1", "CI wall-clock", "minutes per ci.yml run", None, "reports"),
    _d("B2", "Flake rate", "failed runs with no code change / runs", None, "nightly only"),
    _d("B3", "Workspace line coverage", "% lines", None, "reports"),
    _d("B4", "Diff coverage", "% changed lines executed", None, "reports"),
    _d("B5", "Mutation kill score", "caught / tested mutants", None, "reports"),
    _d("B6", "Clippy", "warning count", None, "blocks a rise"),
    _d("B7", "Semgrep", "findings per rule", None, "blocks a rise above the ceilings"),
    _d("B8", "CodeQL", "open alerts", None, "to confirm"),
    _d("B9", "SonarQube", "quality gate, issues, duplication", None, "reports"),
    _d("B10", "cargo-deny", "advisories, licences, sources failing", None, "blocks"),
    _d("B11", "Gitleaks", "secrets found in history", None, "blocks"),
    _d("B12", "SLSA provenance", "release has signed provenance and release-gate predicate",
       None, "blocks a release"),
]

HYGIENE = [
    _d("HY1", "Branches on GitHub, by state", "count of branches", "no branch whose PR is merged or closed",
       "reports"),
    _d("HY2", "Open pull requests", "count", None, "reports"),
    _d("HY3", "Open issues and age", "count; ages in whole days", None, "reports"),
    _d("HY4", "Untriaged issues", "count", "0", "reports"),
    _d("HY5", "First-response SLA", "outside issues missed since the policy took effect", "0", "reports"),
    _d("HY6", "Open issues whose PR has merged", "count", "0", "reports"),
    _d("HY7", "Known-defect ignored tests", "#[ignore = \"known bug|failure ...\"] attributes at the tag",
       "falling release on release", "reports"),
    _d("HY8", "Fuzz / fault-injection escapes", "HY7 entries filed under #2206 or #2208", "0", "reports"),
    _d("HY9", "Registry release parity", "packages published at the release version", "all", "reports"),
    _d("HY10", "main / dev version drift", "Cargo.toml version", "equal after each back-merge", "reports"),
]


def metric(defn: dict, status: str, value=None, source: str = "", reason: str | None = None,
           detail=None) -> dict:
    m = dict(defn)
    m.update({"value": value if status in VALUED else None, "status": status, "source": source})
    if reason:
        m["reason"] = reason
    if detail is not None:
        m["detail"] = detail
    return m


# --- git -------------------------------------------------------------------

class Git:
    def __init__(self, root: Path):
        self.root = root

    def run(self, *args: str, check: bool = True) -> str:
        p = subprocess.run(["git", "-C", str(self.root), *args], capture_output=True, text=True)
        if check and p.returncode != 0:
            raise RuntimeError(f"git {' '.join(args)}: {p.stderr.strip() or p.returncode}")
        return p.stdout

    def ok(self, *args: str) -> bool:
        return subprocess.run(["git", "-C", str(self.root), *args], capture_output=True).returncode == 0

    def commit_of(self, rev: str) -> str:
        return self.run("rev-parse", "--verify", f"{rev}^{{commit}}").strip()

    def show(self, rev: str, path: str) -> str:
        return self.run("show", f"{rev}:{path}")

    def first_ref(self, *names: str) -> str | None:
        for n in names:
            if self.ok("rev-parse", "--verify", "--quiet", f"{n}^{{commit}}"):
                return n
        return None


# --- runtime ---------------------------------------------------------------

def find_gate(git: Git, commit: str, gate_ref: str) -> tuple[str, dict] | None:
    """The newest release-gate commit whose verdict measured `commit` or an ancestor."""
    for h in git.run("log", "--format=%H", f"-n{GATE_SCAN_LIMIT}", gate_ref).split():
        try:
            verdict = json.loads(git.show(h, "RELEASE-GATE.json"))
        except (RuntimeError, ValueError):
            continue
        engine = verdict.get("engine_commit") if isinstance(verdict, dict) else None
        if not isinstance(engine, str) or not git.ok("cat-file", "-e", f"{engine}^{{commit}}"):
            continue
        if git.ok("merge-base", "--is-ancestor", engine, commit):
            return h, verdict
    return None


def r1(git: Git, commit: str, verdict_path: Path | None, gate_commit: str | None,
       gate_ref: str | None) -> dict:
    d = RUNTIME[0]
    try:
        if verdict_path:
            verdict = json.loads(verdict_path.read_text(encoding="utf-8"))
            source = f"{verdict_path} (release-gate @ {gate_commit or 'unknown'}), as checked by the tag job"
            found_commit = gate_commit
        else:
            ref = gate_ref or git.first_ref("origin/release-gate", "release-gate")
            if not ref:
                return metric(d, "error", source="RELEASE-GATE.json on release-gate",
                              reason="no release-gate ref in this checkout (git fetch origin release-gate)")
            hit = find_gate(git, commit, ref)
            if not hit:
                return metric(d, "error", source=f"RELEASE-GATE.json on {ref}",
                              reason=f"no verdict in the last {GATE_SCAN_LIMIT} {ref} commits measured "
                                     f"{commit[:12]} or an ancestor of it")
            found_commit, verdict = hit
            source = f"RELEASE-GATE.json @ {ref} {found_commit[:12]}"
    except (OSError, ValueError, RuntimeError) as e:
        return metric(d, "error", source="RELEASE-GATE.json", reason=f"unreadable: {e}")
    if not isinstance(verdict, dict) or "status" not in verdict:
        return metric(d, "error", source=source, reason="the verdict has no status")
    keep = ("engine_commit", "measured_at", "host", "scope", "envelope_status", "envelope_verdict", "run_id")
    detail = {k: verdict[k] for k in keep if k in verdict}
    detail["gate_commit"] = found_commit
    return metric(d, "ok", verdict["status"], source, detail=detail)


def r2() -> dict:
    return metric(RUNTIME[1], "not_measured", source="CHANGEPOINTS.md (CH-REGRESS series)",
                  reason="the changepoint series is kept in samyama-graph-competitor-benchmarks, which "
                         "this workflow cannot read; see the release notes' 'Known at release'")


def r4_r16(release: str, envelope: dict | None, envelope_name: str | None) -> list[dict]:
    out = []
    for d in RUNTIME[3:]:
        if envelope is None:
            out.append(metric(d, "not_measured", source="envelope of a full measurement",
                              reason="no full-measurement envelope was given for this run; the last full "
                                     "measurement (docs/QUALITY.md) is not carried forward as this "
                                     "release's value"))
            continue
        entry = (envelope.get("metrics") or {}).get(d["id"])
        measured = str(envelope.get("release", ""))
        src = f"{envelope_name} (full measurement of {measured or 'an unnamed release'})"
        if not isinstance(entry, dict) or entry.get("value") is None:
            out.append(metric(d, "not_measured", source=src, reason="the envelope has no value for it"))
            continue
        detail = {"measured_release": measured or None,
                  "measured_commit": envelope.get("commit"), "measured_at": envelope.get("measured_at")}
        detail.update({k: v for k, v in entry.items() if k not in ("value",)})
        if measured.lstrip("v") == release.lstrip("v"):
            out.append(metric(d, "ok", entry["value"], src, detail=detail))
        else:
            out.append(metric(d, "stale", entry["value"], src,
                              reason=f"measured at {measured or 'an unnamed release'}, not at {release}",
                              detail=detail))
    return out


# --- GitHub ------------------------------------------------------------------

class GitHub:
    def __init__(self, repo: str, fetch: Fetch, token: str | None):
        self.repo, self.fetch, self.token = repo, fetch, token
        self._cache: dict[str, object] = {}

    def get(self, path: str):
        headers = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        return adoption_report.get_json(self.fetch, f"https://api.github.com/{path}", headers)

    def pages(self, path: str, limit: int = 100) -> list:
        if path in self._cache:
            return self._cache[path]
        out: list = []
        sep = "&" if "?" in path else "?"
        for page in range(1, limit + 1):
            got = self.get(f"{path}{sep}per_page=100&page={page}")
            if not isinstance(got, list):
                raise Unavailable(f"{path} did not answer with a list")
            out.extend(got)
            if len(got) < 100:
                break
        else:
            raise Unavailable(f"{path} has more than {limit} pages")
        self._cache[path] = out
        return out

    def pulls(self) -> list:
        return self.pages(f"repos/{self.repo}/pulls?state=all")

    def open_issues(self) -> list:
        return [i for i in self.pages(f"repos/{self.repo}/issues?state=open") if "pull_request" not in i]


def _api_source(path: str) -> str:
    return f"GitHub API {path}"


def guarded(d: dict, source: str, read) -> dict:
    """Run one reader; a source that cannot be read gives an `error` metric."""
    try:
        return read()
    except (Unavailable, RuntimeError, KeyError, TypeError, ValueError) as e:
        return metric(d, "error", source=source, reason=str(e) or type(e).__name__)


def r3(gh: GitHub, commit: str) -> dict:
    d = RUNTIME[2]
    src = f"check run '{INSTRUCTION_COUNTS_CHECK}' on the release PR head"

    def read():
        prs = gh.get(f"repos/{gh.repo}/commits/{commit}/pulls")
        pr = next((p for p in prs if p.get("merge_commit_sha") == commit and p.get("merged_at")), None)
        if pr is None:
            return metric(d, "error", source=src, reason=f"no merged PR produced {commit[:12]}")
        head = pr["head"]["sha"]
        q = urllib.parse.quote(INSTRUCTION_COUNTS_CHECK)
        runs = gh.get(f"repos/{gh.repo}/commits/{head}/check-runs?check_name={q}&filter=latest")
        runs = runs.get("check_runs", [])
        if not runs:
            return metric(d, "error", source=src, reason=f"no such check run on #{pr['number']} head {head[:12]}")
        latest = max(runs, key=lambda r: (r.get("completed_at") or "", r.get("id", 0)))
        return metric(d, "ok", latest.get("conclusion"), f"{src} (#{pr['number']})",
                      detail={"pull_request": pr["number"], "head": head, "url": latest.get("html_url")})
    return guarded(d, src, read)


def hy1(gh: GitHub) -> dict:
    d = HYGIENE[0]
    src = _api_source(f"repos/{gh.repo}/branches + pulls?state=all")

    def read():
        branches = [b["name"] for b in gh.pages(f"repos/{gh.repo}/branches")]
        by_head: dict[str, set[str]] = {}
        for p in gh.pulls():
            head = p.get("head") or {}
            if ((head.get("repo") or {}).get("full_name")) != gh.repo:
                continue
            state = "open" if p.get("state") == "open" else ("merged" if p.get("merged_at") else "closed")
            by_head.setdefault(head.get("ref"), set()).add(state)
        counts = {"total": len(branches), "long_lived": 0, "open_pr": 0, "merged_pr": 0,
                  "closed_pr": 0, "no_pr": 0}
        no_pr = []
        for b in branches:
            states = by_head.get(b, set())
            if b in LONG_LIVED:
                counts["long_lived"] += 1
            elif "open" in states:
                counts["open_pr"] += 1
            elif "merged" in states:
                counts["merged_pr"] += 1
            elif "closed" in states:
                counts["closed_pr"] += 1
            else:
                counts["no_pr"] += 1
                no_pr.append(b)
        return metric(d, "ok", counts, src, detail={"no_pr_branches": sorted(no_pr)})
    return guarded(d, src, read)


def hy2(gh: GitHub) -> dict:
    d = HYGIENE[1]
    src = _api_source(f"repos/{gh.repo}/pulls?state=all")
    return guarded(d, src, lambda: metric(
        d, "ok", sum(1 for p in gh.pulls() if p.get("state") == "open"), src))


def _when(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def hy3(gh: GitHub, now: datetime) -> dict:
    d = HYGIENE[2]
    src = _api_source(f"repos/{gh.repo}/issues?state=open (pull requests excluded)")

    def read():
        issues = gh.open_issues()
        ages = [(now - _when(i["created_at"])).days for i in issues]
        idle = [(now - _when(i["updated_at"])).days for i in issues]
        value = {
            "open": len(issues),
            "median_age_days": statistics.median(ages) if ages else None,
            "oldest_age_days": max(ages) if ages else None,
            "older_than_30_days": sum(1 for a in ages if a > 30),
            "older_than_90_days": sum(1 for a in ages if a > 90),
            "idle_over_30_days": sum(1 for a in idle if a > 30),
        }
        return metric(d, "ok", value, src)
    return guarded(d, src, read)


def hy4(gh: GitHub) -> dict:
    d = HYGIENE[3]
    src = _api_source(f"repos/{gh.repo}/issues?state=open (pull requests excluded)")

    def read():
        issues = gh.open_issues()
        return metric(d, "ok", {"unassigned": sum(1 for i in issues if not i.get("assignees")),
                                "unlabelled": sum(1 for i in issues if not i.get("labels"))}, src)
    return guarded(d, src, read)


def hy5(gh: GitHub) -> dict:
    d = HYGIENE[4]
    path = f"repos/{gh.repo}/actions/workflows/{TRIAGE_WORKFLOW}/runs?status=completed&per_page=1"
    src = f"latest completed {TRIAGE_WORKFLOW} run (scripts/triage_sla.py)"

    def read():
        runs = gh.get(path).get("workflow_runs", [])
        if not runs:
            return metric(d, "error", source=src, reason=f"{TRIAGE_WORKFLOW} has no completed run")
        run = runs[0]
        detail = {"run": run.get("id"), "url": run.get("html_url"), "at": run.get("updated_at")}
        if run.get("conclusion") == "success":
            return metric(d, "ok", 0, src, detail=detail)
        return metric(d, "error", source=src, detail=detail,
                      reason=f"the latest run concluded {run.get('conclusion')!r}: either an SLA was "
                             f"missed or the tracker could not be read; the run's log says which")
    return guarded(d, src, read)


def hy6() -> dict:
    return metric(HYGIENE[5], "not_measured", source="the #2672 workflow",
                  reason="no script counts it yet; it comes from the #2672 workflow once that merges")


# --- git-based hygiene ---------------------------------------------------------

def known_defects(git: Git, tag: str) -> list[dict]:
    # A cheap ERE prefilter (POSIX classes: git grep -E has no \s), then the
    # exact rule in KNOWN_DEFECT. Exit 1 is "no match"; anything else failed.
    p = subprocess.run(["git", "-C", str(git.root), "grep", "-n", "-I", "-E",
                        r'#\[ignore[[:space:]]*=[[:space:]]*"known (bug|failure)', tag, "--", "*.rs"],
                       capture_output=True, text=True)
    if p.returncode not in (0, 1):
        raise RuntimeError(f"git grep at {tag}: {p.stderr.strip() or p.returncode}")
    found = []
    for line in p.stdout.splitlines():
        # <tag>:<path>:<line>:<text>
        _, path, lineno, text = line.split(":", 3)
        m = KNOWN_DEFECT.match(text)
        if m:
            found.append({"where": f"{path}:{lineno}", "kind": f"known {m.group(1)}", "text": text.strip()})
    return found


def hy7_hy8(git: Git, tag: str) -> list[dict]:
    src = f"git grep '#[ignore = \"known bug|failure ...\"]' {tag} -- '*.rs'"
    try:
        found = known_defects(git, tag)
    except (RuntimeError, ValueError) as e:
        return [metric(HYGIENE[6], "error", source=src, reason=str(e)),
                metric(HYGIENE[7], "error", source=src, reason=str(e))]
    seven = metric(HYGIENE[6], "ok", {
        "total": len(found),
        "known_bug": sum(1 for f in found if f["kind"] == "known bug"),
        "known_failure": sum(1 for f in found if f["kind"] == "known failure"),
    }, src, detail=[f["where"] for f in found])
    escapes = {name: [] for name in ESCAPE_ISSUES.values()}
    for f in found:
        for issue, name in ESCAPE_ISSUES.items():
            if re.search(re.escape(issue) + r"\b", f["text"]):
                escapes[name].append(f["where"])
                break
    eight = metric(HYGIENE[7], "ok", {"total": sum(len(v) for v in escapes.values()),
                                      **{k: len(v) for k, v in escapes.items()}},
                   src + " (entries naming #2206 or #2208)", detail=escapes)
    return [seven, eight]


def cargo_version(text: str) -> str:
    data = tomllib.loads(text)
    ws = (data.get("workspace") or {}).get("package") or {}
    v = ws.get("version") or (data.get("package") or {}).get("version")
    if not isinstance(v, str):
        raise ValueError("no workspace.package.version or package.version")
    return v


def hy10(git: Git) -> dict:
    d = HYGIENE[9]
    src = "git show origin/main:Cargo.toml, origin/dev:Cargo.toml (branch tips at collected_at)"
    try:
        versions = {}
        for b in ("main", "dev"):
            ref = git.first_ref(f"origin/{b}", b)
            if not ref:
                return metric(d, "error", source=src, reason=f"no {b} branch in this checkout")
            versions[b] = cargo_version(git.show(ref, "Cargo.toml"))
    except (RuntimeError, ValueError) as e:
        return metric(d, "error", source=src, reason=str(e))
    versions["equal"] = versions["main"] == versions["dev"]
    return metric(d, "ok", versions, src)


# --- registries ----------------------------------------------------------------

MANIFESTS = re.compile(r"(Cargo\.toml|crates/[^/]+/Cargo\.toml|sdk/python/pyproject\.toml|"
                       r"sdk/typescript/package\.json)")


def packages_at(git: Git, tag: str) -> dict[str, list[str]]:
    """What the tag's own manifests mean to publish (not the working tree's)."""
    with tempfile.TemporaryDirectory() as td:
        for path in git.run("ls-tree", "-r", "--name-only", tag).splitlines():
            if MANIFESTS.fullmatch(path):
                dest = Path(td) / path
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_text(git.show(tag, path), encoding="utf-8")
        return adoption_report.packages(Path(td))


def _published(fetch: Fetch, url: str, versions_of, version: str, headers=None) -> dict:
    try:
        data = adoption_report.get_json(fetch, url, headers or {})
    except NotFound:
        return {"published": False, "latest": None}
    latest, versions = versions_of(data)
    return {"published": version in versions, "latest": latest}


def crate_check(fetch, name, version):
    q = urllib.parse.quote(name, safe="")
    return _published(fetch, f"https://crates.io/api/v1/crates/{q}",
                      lambda d: (d["crate"].get("max_version"), {v["num"] for v in d.get("versions", [])}),
                      version)


def pypi_check(fetch, name, version):
    q = urllib.parse.quote(name, safe="")
    return _published(fetch, f"https://pypi.org/pypi/{q}/json",
                      lambda d: (d["info"].get("version"), set(d.get("releases", {}))), version)


def npm_check(fetch, name, version):
    q = urllib.parse.quote(name, safe="@")
    return _published(fetch, f"https://registry.npmjs.org/{q}",
                      lambda d: ((d.get("dist-tags") or {}).get("latest"), set(d.get("versions", {}))),
                      version)


def ghcr_check(fetch, image, version):
    tok = adoption_report.get_json(
        fetch, f"https://ghcr.io/token?scope=repository:{image}:pull&service=ghcr.io", {})
    headers = {"Authorization": f"Bearer {tok['token']}",
               "Accept": "application/vnd.oci.image.index.v1+json, "
                         "application/vnd.docker.distribution.manifest.list.v2+json, "
                         "application/vnd.oci.image.manifest.v1+json"}
    status, _ = fetch(f"https://ghcr.io/v2/{image}/manifests/{version}", headers)
    if status == 404:
        return {"published": False, "latest": None}
    if status != 200:
        raise Unavailable(f"ghcr.io answered HTTP {status}")
    return {"published": True, "latest": None}


def hy9(git: Git, tag: str, fetch: Fetch, repo: str, pause=time.sleep) -> dict:
    d = HYGIENE[8]
    version = tag.lstrip("v")
    src = "crates.io, PyPI, npm and GHCR, for the packages the tag's manifests publish"
    try:
        pkgs = packages_at(git, tag)
    except (RuntimeError, adoption_report.ConfigError) as e:
        return metric(d, "error", source=src, reason=f"could not read the tag's manifests: {e}")
    checks = [("crates.io", n, crate_check) for n in pkgs["crates"]]
    checks += [("pypi", n, pypi_check) for n in pkgs["pypi"]]
    checks += [("npm", n, npm_check) for n in pkgs["npm"]]
    checks.append(("ghcr.io", repo.lower(), ghcr_check))
    rows, errors = [], []
    for i, (registry, name, check) in enumerate(checks):
        if registry == "crates.io" and i:
            pause(adoption_report.CRATES_INTERVAL)   # crates.io asks for one request a second
        row = {"registry": registry, "name": name}
        try:
            row.update(check(fetch, name, version))
        except (Unavailable, KeyError, TypeError, AttributeError) as e:
            row["error"] = str(e) or type(e).__name__
            errors.append(f"{registry} {name}: {row['error']}")
        rows.append(row)
    if errors:
        return metric(d, "error", source=src, reason="; ".join(errors), detail=rows)
    at = sum(1 for r in rows if r["published"])
    return metric(d, "ok", {"release_version": version, "at_release": at, "not_at_release": len(rows) - at,
                            "total": len(rows)}, src, detail=rows)


# --- the ledger ------------------------------------------------------------------

def collect(*, tag: str, repo: str, root: Path, fetch: Fetch | None, token: str | None,
            now: datetime, gate_verdict: Path | None = None, gate_commit: str | None = None,
            gate_ref: str | None = None, envelope_path: Path | None = None, pause=time.sleep) -> dict:
    git = Git(root)
    commit = git.commit_of(tag)
    envelope = None
    if envelope_path:
        envelope = json.loads(envelope_path.read_text(encoding="utf-8"))
        if not isinstance(envelope, dict):
            raise ValueError(f"{envelope_path}: not a JSON object")

    offline = fetch is None
    gh = None if offline else GitHub(repo, fetch, token)

    def online(d: dict, source: str, read) -> dict:
        if offline:
            return metric(d, "skipped", source=source, reason="offline run: no network sources read")
        return read()

    runtime = [
        r1(git, commit, gate_verdict, gate_commit, gate_ref),
        r2(),
        online(RUNTIME[2], f"check run '{INSTRUCTION_COUNTS_CHECK}' on the release PR head",
               lambda: r3(gh, commit)),
        *r4_r16(tag, envelope, envelope_path.name if envelope_path else None),
    ]
    build = [dict(metric(d, "not_measured", source="owner: Kalyan",
                         reason="Pillar 2 (Build/CI/SAST) is not collected by this script yet; "
                                "its owner adds the collection to this section"), owner="Kalyan")
             for d in BUILD]
    hygiene = [
        online(HYGIENE[0], "GitHub API", lambda: hy1(gh)),
        online(HYGIENE[1], "GitHub API", lambda: hy2(gh)),
        online(HYGIENE[2], "GitHub API", lambda: hy3(gh, now)),
        online(HYGIENE[3], "GitHub API", lambda: hy4(gh)),
        online(HYGIENE[4], f"latest completed {TRIAGE_WORKFLOW} run", lambda: hy5(gh)),
        hy6(),
        *hy7_hy8(git, tag),
        online(HYGIENE[8], "crates.io, PyPI, npm and GHCR", lambda: hy9(git, tag, fetch, repo, pause)),
        hy10(git),
    ]
    return {
        "schema": SCHEMA,
        "repository": repo,
        "release": tag,
        "commit": commit,
        "collected_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "definitions": "docs/QUALITY-METRICS-TRIFECTA.md",
        "sections": {
            "runtime": {"owner": "Naresh", "metrics": runtime},
            "build": {"owner": "Kalyan", "status": "stub", "metrics": build},
            "hygiene": {"owner": "Naresh", "metrics": hygiene},
        },
    }


def problems(ledger: dict) -> list[str]:
    """Why this ledger is malformed; empty when it is well-formed."""
    out = []
    for key in ("schema", "repository", "release", "commit", "collected_at", "sections"):
        if key not in ledger:
            out.append(f"missing top-level {key!r}")
    if out:
        return out
    if not SHA_OK.fullmatch(str(ledger["commit"])):
        out.append(f"commit {ledger['commit']!r} is not a full SHA")
    expected = {"runtime": RUNTIME, "build": BUILD, "hygiene": HYGIENE}
    for section, defs in expected.items():
        got = (ledger["sections"].get(section) or {}).get("metrics")
        if not isinstance(got, list):
            out.append(f"section {section} has no metrics list")
            continue
        ids = [m.get("id") for m in got]
        if ids != [d["id"] for d in defs]:
            out.append(f"section {section} has ids {ids}, expected {[d['id'] for d in defs]}")
        for m in got:
            mid = m.get("id")
            if m.get("status") not in STATUSES:
                out.append(f"{mid}: status {m.get('status')!r} is not one of {STATUSES}")
                continue
            if not m.get("source"):
                out.append(f"{mid}: no source")
            if m["status"] in VALUED and m.get("value") is None:
                out.append(f"{mid}: status {m['status']} but no value")
            if m["status"] not in VALUED and m.get("value") is not None:
                out.append(f"{mid}: status {m['status']} but a value: values are never invented")
            if m["status"] not in ("ok",) and not m.get("reason"):
                out.append(f"{mid}: status {m['status']} without a reason")
            for k in ("unit", "value", "status", "source"):
                if k not in m:
                    out.append(f"{mid}: no {k!r}")
    return out


# --- output ------------------------------------------------------------------------

def _scalar(v) -> str:
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return json.dumps(v)
    return json.dumps(str(v))   # a JSON string is a YAML double-quoted string


def to_yaml(v, indent: int = 0) -> str:
    pad = "  " * indent
    if isinstance(v, dict):
        if not v:
            return pad + "{}\n"
        lines = []
        for k, x in v.items():
            key = _scalar(str(k)) if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(k)) else str(k)
            if isinstance(x, (dict, list)) and x:
                lines.append(f"{pad}{key}:\n{to_yaml(x, indent + 1)}")
            else:
                lines.append(f"{pad}{key}: {_inline(x)}\n")
        return "".join(lines)
    if isinstance(v, list):
        if not v:
            return pad + "[]\n"
        lines = []
        for x in v:
            if isinstance(x, (dict, list)) and x:
                body = to_yaml(x, indent + 1)
                lines.append(f"{pad}- {body[len(pad) + 2:]}")
            else:
                lines.append(f"{pad}- {_inline(x)}\n")
        return "".join(lines)
    return pad + _scalar(v) + "\n"


def _inline(x) -> str:
    if isinstance(x, dict):
        return "{}"
    if isinstance(x, list):
        return "[]"
    return _scalar(x)


def _short(v) -> str:
    if isinstance(v, dict):
        return ", ".join(f"{k} {x}" for k, x in v.items())
    return "" if v is None else str(v)


def summary(ledger: dict) -> str:
    lines = [f"### Quality metrics for {ledger['release']} (`{ledger['commit'][:12]}`)", "",
             f"Collected {ledger['collected_at']}. Definitions: {ledger.get('definitions', '')}.", "",
             "| ID | Metric | Value | Status | Source |", "|---|---|---|---|---|"]
    for section in ("runtime", "build", "hygiene"):
        for m in ledger["sections"][section]["metrics"]:
            shown = _short(m["value"]) if m["status"] in VALUED else m.get("reason", "")
            cell = lambda s: str(s).replace("|", "\\|").replace("\n", " ")  # noqa: E731
            lines.append(f"| {m['id']} | {cell(m['name'])} | {cell(shown)} | {m['status']} | {cell(m['source'])} |")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None, *, fetch: Fetch = adoption_report.http_get,
         now: datetime | None = None, pause=time.sleep) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--tag", required=True, help="the release tag, e.g. v1.21.0")
    ap.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY") or REPO)
    ap.add_argument("--git-dir", type=Path, default=Path("."), help="a checkout with the tag and branches")
    ap.add_argument("--gate-verdict", type=Path, help="the RELEASE-GATE.json the tag job checked")
    ap.add_argument("--gate-commit", help="the release-gate commit that verdict came from")
    ap.add_argument("--gate-ref", help="where to look for verdicts otherwise (default origin/release-gate)")
    ap.add_argument("--runtime-envelope", type=Path, help="JSON envelope of a full measurement (R4-R16)")
    ap.add_argument("--offline", action="store_true", help="read no network source; git-based metrics only")
    ap.add_argument("--format", choices=("yaml", "json"), default="yaml")
    ap.add_argument("--out", type=Path, help="write the ledger here (default stdout)")
    ap.add_argument("--summary", type=Path, help="append a Markdown table here (e.g. $GITHUB_STEP_SUMMARY)")
    ap.add_argument("--check", action="store_true", help="exit 1 if the ledger is malformed")
    a = ap.parse_args(argv)

    if not TAG_OK.fullmatch(a.tag):
        print(f"error: --tag {a.tag!r} is not vX.Y.Z", file=sys.stderr)
        return 2
    if a.gate_commit and not SHA_OK.fullmatch(a.gate_commit):
        print(f"error: --gate-commit {a.gate_commit!r} is not a full SHA", file=sys.stderr)
        return 2
    if not adoption_report.REPO_OK.fullmatch(a.repo):
        print(f"error: --repo {a.repo!r} is not owner/name", file=sys.stderr)
        return 2
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if token and not adoption_report.TOKEN_OK.fullmatch(token):
        token = None
    try:
        ledger = collect(tag=a.tag, repo=a.repo, root=a.git_dir, fetch=None if a.offline else fetch,
                         token=token, now=now or datetime.now(timezone.utc),
                         gate_verdict=a.gate_verdict, gate_commit=a.gate_commit, gate_ref=a.gate_ref,
                         envelope_path=a.runtime_envelope, pause=pause)
    except (RuntimeError, OSError, ValueError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 2

    text = json.dumps(ledger, indent=2) + "\n" if a.format == "json" else \
        "# Quality metrics ledger entry; definitions in docs/QUALITY-METRICS-TRIFECTA.md\n" + to_yaml(ledger)
    if a.out:
        a.out.write_text(text, encoding="utf-8")
    else:
        sys.stdout.write(text)
    if a.summary:
        with a.summary.open("a", encoding="utf-8") as f:
            f.write(summary(ledger))
    counts: dict[str, int] = {}
    for s in ledger["sections"].values():
        for m in s["metrics"]:
            counts[m["status"]] = counts.get(m["status"], 0) + 1
    print("metrics by status: " + ", ".join(f"{k} {v}" for k, v in sorted(counts.items())), file=sys.stderr)
    if a.check:
        bad = problems(ledger)
        for p in bad:
            print(f"::error::ledger: {p}", file=sys.stderr)
        if bad:
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

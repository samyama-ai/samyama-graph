#!/usr/bin/env python3
"""Verify every attested artifact of a release against the release policy (#2198).

Answers, for one version, the question a user downloading it should be able to
ask: was this file built by this repository's release workflow, from the commit
the tag names, on a GitHub-hosted runner? It runs `gh attestation verify` over

  release   the tarballs, .deb and .rpm on the GitHub Release
            (signer tag-release.yml): their build provenance and the
            release-gate predicate (#2513), whose content must say the
            CH-REGRESS verdict passed and ci-ok succeeded for this commit;
            the attested source SBOM; and the attested CBOM (#2459)
  image     the GHCR image: build provenance and its SBOM
            (signer publish-docker.yml)
  crates    every workspace crate that crates.io has at this version
            (signer publish-crate.yml)

The policy is pinned to the commit, not the ref. tag-release.yml runs on the
push to main that cuts the tag, so its attestations say refs/heads/main;
publish-*.yml run on the tag and say refs/tags/vX.Y.Z. Both name the commit
the tag points at, and that is the claim worth checking.

PyPI and npm are not here: their provenance lives on those registries and is
checked by their own tooling (`pypi-attestations`, `npm audit signatures`).

Exit status: 0 when every attested artifact verified, 1 when any did not, 2 on
bad usage. A crate that crates.io does not have at this version is reported as
not published and does not fail the run: publish-crate.yml's own red run is the
signal for that, and verifying the ones that did ship is still worth doing.

    python3 scripts/verify_release.py --version 1.19.0
    python3 scripts/verify_release.py --version 1.19.0 --only image --summary "$GITHUB_STEP_SUMMARY"

Only one verifier backend exists: GitHub's keyless attestations via `gh`. A
build that signs with its own key instead needs a second implementation of
`verify_subject`; the policy (signer, commit, runner) stays the same.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

REPO = "samyama-ai/samyama-graph"
IMAGE = "ghcr.io/samyama-ai/samyama-graph"
PROVENANCE = "https://slsa.dev/provenance/v1"
SPDX = "https://spdx.dev/Document/v2.3"
CYCLONEDX = "https://cyclonedx.org/bom"
CBOM = "cbom.cyclonedx.json"
RELEASE_GATE = "https://samyama.ai/attestations/release-gate/v1"
DOCS = "https://docs.rs"  # a crate's docs row: whether docs.rs built them, not an attestation
KINDS = ("release", "image", "crates")

# A release asset is a subject if a user installs it. The .sha256 files are
# digests of those same files, and the source SBOM and the CBOM are checked as
# SBOMs (SPDX and CycloneDX respectively).
INSTALLABLE = re.compile(r"\.(tar\.gz|deb|rpm)$")
VERSION = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+$")

Runner = Callable[[list[str]], "tuple[int, str]"]


def run(cmd: list[str]) -> tuple[int, str]:
    p = subprocess.run(cmd, capture_output=True, text=True)
    return p.returncode, (p.stdout + p.stderr).strip()


@dataclass(frozen=True)
class Check:
    kind: str
    subject: str  # a local path or an oci:// reference
    label: str  # what the report calls it
    workflow: str  # file name under .github/workflows/
    predicate: str = PROVENANCE


@dataclass
class Result:
    check: Check
    status: str  # "verified" | "failed" | "not published"
    detail: str = ""


def installable_assets(names: list[str]) -> list[str]:
    return sorted(n for n in names if INSTALLABLE.search(n))


def crate_names(publish_crate_yml: str) -> list[str]:
    """The crate list publish-crate.yml publishes, read from its CRATES line."""
    m = re.search(r"^\s*CRATES:\s*(.+?)\s*$", publish_crate_yml, re.M)
    if not m:
        raise ValueError("no CRATES: line in publish-crate.yml")
    return m.group(1).split()


def verify_command(check: Check, commit: str, repo: str = REPO) -> list[str]:
    return [
        "gh", "attestation", "verify", check.subject,
        "--repo", repo,
        "--signer-workflow", f"{repo}/.github/workflows/{check.workflow}",
        "--source-digest", commit,
        "--predicate-type", check.predicate,
        "--deny-self-hosted-runners",
        "--format", "json",
    ]


def gate_problem(predicate: dict, commit: str) -> str:
    """Why a release-gate predicate does not vouch for this commit; "" if it does.

    The signature proves tag-release.yml wrote it; this checks what it says.
    The tag job refuses to build one that is not passing, so a failure here
    means a predicate from somewhere else, or a builder that changed.
    """
    try:
        if predicate["release"]["commit"] != commit:
            return f"release-gate predicate is for commit {predicate['release']['commit'][:12]}"
        reg = predicate["regression"]
        if reg["result"] != "pass" or reg["verdict"].get("status") != "pass":
            return f"release-gate predicate records CH-REGRESS {reg['verdict'].get('status')!r}"
        if predicate["ci"]["conclusion"] != "success":
            return f"release-gate predicate records ci-ok {predicate['ci']['conclusion']!r}"
    except (KeyError, TypeError, AttributeError) as e:
        return f"release-gate predicate is malformed: missing {e}"
    return ""


def verify_subject(check: Check, commit: str, runner: Runner, repo: str = REPO) -> Result:
    rc, out = runner(verify_command(check, commit, repo))
    if rc == 0 and check.predicate == RELEASE_GATE:
        # The signature is good; one of the attestations must also say "passed".
        try:
            found = [a["verificationResult"]["statement"]["predicate"] for a in json.loads(out)]
        except (ValueError, KeyError, TypeError):
            return Result(check, "failed", "cannot read the verified attestations")
        problems = [gate_problem(p, commit) for p in found]
        if not found or all(problems):
            return Result(check, "failed", problems[0] if problems else "no attestation returned")
        return Result(check, "verified")
    if rc == 0:
        return Result(check, "verified")
    # gh's last line is the reason; the rest is progress text.
    reason = out.splitlines()[-1] if out else f"exit {rc}"
    if "HTTP 404" in reason:
        # The attestations API has nothing for this digest: never attested,
        # or the file is not the one that was.
        reason = "no attestation of this predicate type for this file's digest"
    return Result(check, "failed", reason)


def tag_commit(version: str, runner: Runner, repo: str = REPO) -> str:
    rc, out = runner(["gh", "api", f"repos/{repo}/commits/v{version}", "--jq", ".sha"])
    if rc != 0 or not re.fullmatch(r"[0-9a-f]{40}", out):
        raise RuntimeError(f"cannot resolve tag v{version}: {out}")
    return out


def release_checks(version: str, workdir: Path, runner: Runner, repo: str = REPO) -> list[Check]:
    rc, out = runner(["gh", "release", "view", f"v{version}", "-R", repo,
                      "--json", "assets", "--jq", ".assets[].name"])
    if rc != 0:
        raise RuntimeError(f"cannot list the assets of v{version}: {out}")
    names = out.split()
    wanted = installable_assets(names)
    has_sbom = "sbom-source.spdx.json" in names
    # Releases before #2459 have no CBOM; one that has it must verify.
    has_cbom = CBOM in names
    patterns = wanted + (["sbom-source.spdx.json"] if has_sbom else []) + ([CBOM] if has_cbom else [])
    if patterns:
        cmd = ["gh", "release", "download", f"v{version}", "-R", repo, "-D", str(workdir), "--clobber"]
        for p in patterns:
            cmd += ["-p", p]
        rc, out = runner(cmd)
        if rc != 0:
            raise RuntimeError(f"cannot download the assets of v{version}: {out}")
    checks = [Check("release", str(workdir / n), n, "tag-release.yml") for n in wanted]
    checks += [Check("release", str(workdir / n), f"{n} (release gate)", "tag-release.yml", RELEASE_GATE)
               for n in wanted]
    if has_sbom:
        checks.append(Check("release", str(workdir / "sbom-source.spdx.json"),
                            "sbom-source.spdx.json (SBOM)", "tag-release.yml", SPDX))
    if has_cbom:
        checks.append(Check("release", str(workdir / CBOM), f"{CBOM} (CBOM)", "tag-release.yml", CYCLONEDX))
    return checks


def image_checks(version: str, image: str = IMAGE) -> list[Check]:
    ref = f"oci://{image}:{version}"
    return [
        Check("image", ref, f"{image}:{version}", "publish-docker.yml"),
        Check("image", ref, f"{image}:{version} (SBOM)", "publish-docker.yml", SPDX),
    ]


def crate_published(name: str, version: str) -> bool:
    req = urllib.request.Request(
        f"https://crates.io/api/v1/crates/{name}/{version}",
        headers={"User-Agent": "samyama-graph verify_release.py"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status == 200
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return False
        raise


def docs_rs_built(name: str, version: str) -> bool | None:
    """Did docs.rs build this crate version's documentation? None: no build yet.

    docs.rs builds the docs some minutes after a publish, in its own image, so a
    crate that publishes cleanly can still have no docs page: its GCC 15 rejected
    RocksDB 8.10's C++, and samyama, samyama-cli and samyama-sdk had none from
    1.14.0 on (#1757).
    """
    req = urllib.request.Request(
        f"https://docs.rs/crate/{name}/{version}/status.json",
        headers={"User-Agent": "samyama-graph verify_release.py"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return bool(json.load(r).get("doc_status"))
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise


def crate_checks(version: str, crates: list[str], workdir: Path,
                 published: Callable[[str, str], bool], runner: Runner,
                 docs: Callable[[str, str], "bool | None"] = docs_rs_built) -> tuple[list[Check], list[Result]]:
    """The .crate files to verify, and the rows already decided: a version
    crates.io lacks, and whether docs.rs built each published crate's docs."""
    checks, reported = [], []
    for c in crates:
        f = f"{c}-{version}.crate"
        if not published(c, version):
            reported.append(Result(Check("crates", f, f, "publish-crate.yml"), "not published",
                                   "crates.io has no such version"))
            continue
        page = f"https://docs.rs/crate/{c}/{version}"
        built = docs(c, version)
        if built is not True:
            doc = Check("crates", page, f"docs.rs {c} {version}", "docs.rs", predicate=DOCS)
            reported.append(Result(doc, "failed", f"docs.rs could not build the docs: {page}/builds")
                            if built is False else
                            Result(doc, "not published", "docs.rs has not built the docs yet"))
        path = workdir / f
        rc, out = runner(["curl", "-sfL", "-o", str(path), f"https://static.crates.io/crates/{c}/{f}"])
        if rc != 0:
            raise RuntimeError(f"crates.io lists {f} but serving it failed: {out}")
        checks.append(Check("crates", str(path), f, "publish-crate.yml"))
    return checks, reported


def summarize(version: str, commit: str, results: list[Result]) -> str:
    icon = {"verified": "✅", "failed": "❌", "not published": "⚠️"}
    lines = [f"### Release v{version}: attestations", "",
             f"Policy: repo `{REPO}`, signer workflow per row, source commit `{commit[:12]}`, "
             "GitHub-hosted runner.", "",
             "| | artifact | signer | predicate | detail |", "|---|---|---|---|---|"]
    for r in results:
        pred = {SPDX: "SBOM", CYCLONEDX: "CBOM", RELEASE_GATE: "release gate", DOCS: "docs"}.get(r.check.predicate, "provenance")
        lines.append(f"| {icon[r.status]} | `{r.check.label}` | `{r.check.workflow}` | {pred} | {r.detail} |")
    n = {s: sum(r.status == s for r in results) for s in icon}
    lines += ["", f"{n['verified']} verified, {n['failed']} failed, {n['not published']} not published"]
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None, runner: Runner = run,
         published: Callable[[str, str], bool] = crate_published,
         docs: Callable[[str, str], "bool | None"] = docs_rs_built) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--version", required=True, help="e.g. 1.19.0, no leading v")
    ap.add_argument("--only", choices=KINDS, action="append",
                    help="verify only this kind (repeatable); default: all")
    ap.add_argument("--summary", help="append the markdown report to this file")
    ap.add_argument("--repo-root", default=str(Path(__file__).resolve().parent.parent))
    a = ap.parse_args(argv)
    if not VERSION.match(a.version):
        print(f"error: '{a.version}' is not a bare X.Y.Z version", file=sys.stderr)
        return 2
    kinds = a.only or list(KINDS)

    try:
        return _verify(a, kinds, runner, published, docs)
    except RuntimeError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1


def _verify(a: argparse.Namespace, kinds: list[str], runner: Runner,
            published: Callable[[str, str], bool],
            docs: Callable[[str, str], "bool | None"] = docs_rs_built) -> int:
    commit = tag_commit(a.version, runner)
    results: list[Result] = []
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        checks: list[Check] = []
        if "release" in kinds:
            checks += release_checks(a.version, work, runner)
        if "image" in kinds:
            checks += image_checks(a.version)
        if "crates" in kinds:
            yml = (Path(a.repo_root) / ".github/workflows/publish-crate.yml").read_text()
            c, reported = crate_checks(a.version, crate_names(yml), work, published, runner, docs)
            checks += c
            results += reported
            for r in reported:
                print(f"{r.status:>13}  {r.check.label}  ({r.detail})")
        if not checks and not results:
            print(f"error: v{a.version} has nothing to verify for {kinds}", file=sys.stderr)
            return 1
        for ch in checks:
            r = verify_subject(ch, commit, runner)
            print(f"{r.status:>13}  {ch.label}  ({ch.workflow}){'  ' + r.detail if r.detail else ''}")
            results.append(r)

    report = summarize(a.version, commit, results)
    if a.summary:
        with open(a.summary, "a") as f:
            f.write(report)
    return 1 if any(r.status == "failed" for r in results) else 0


if __name__ == "__main__":
    sys.exit(main())

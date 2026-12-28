#!/usr/bin/env python3
"""Put a KG's measured schema diagram in its README, or check that it is current (KG-02, #1754).

The diagram itself comes from the engine: `samyama schema <snapshot>` reads a
published snapshot and prints a Mermaid `graph LR` with the node count of every
label and the count of every `(source)-[TYPE]->(target)` that occurs. This
script does not draw anything. It finds the snapshot, runs that command, and
writes its output into the README between two markers under `## Schema`:

    <!-- schema:begin -->
    <!-- samyama schema pathways.sgsnap | Samyama Graph v1.20.0 | sha256 e4511f... | 2026-12-23 -->
    ```mermaid
    ...
    ```
    <!-- schema:end -->

The comment line is the regeneration recipe: the command, the engine version
that ran it, the snapshot's SHA-256 and the date. Anyone with that engine
version and that file gets the same diagram, so the README does not need to
point back at this script.

A diagram with more than --max-relationships relationships (default 40) is too
dense to read on GitHub: it goes into docs/schema.md instead, and the README
block links to it.

--check regenerates and compares, ignoring the date and the engine version. It
exits 1 when the block is missing or differs, so a KG repository's CI can run it.

The engine version is stated with --engine-version, not read from the binary:
the server binary has no flag that prints its version and exits.

Finding the snapshot, in order: --snapshot (a path or an https URL); the one
`*.sgsnap` file in the repository; the first https URL ending in `.sgsnap` in
the README. More than one local snapshot without --snapshot is an error, not a
guess.

Usage:
    python3 scripts/kg_schema_diagram.py ../pathways-kg --engine-version 1.20.0
    python3 scripts/kg_schema_diagram.py ../maths-research-kg --engine-version 1.20.0 \
        --snapshot ../maths-research-kg/snapshots/maths-research-kg.sgsnap
    python3 scripts/kg_schema_diagram.py ../pathways-kg --engine-version 1.20.0 --check

Exit codes: 0 written or current; 1 --check found the block missing or stale;
2 the snapshot could not be found, fetched or read.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import re
import shutil
import subprocess
import sys
import urllib.request
from dataclasses import dataclass
from pathlib import Path

BEGIN = "<!-- schema:begin -->"
END = "<!-- schema:end -->"
HEADING = "## Schema"
DOCS_FILE = Path("docs") / "schema.md"
SNAPSHOT_URL = re.compile(r"https://[^\s)\"'`<>]+\.sgsnap")
RECIPE = re.compile(r"^<!-- (?P<cmd>samyama schema \S+) \| (?P<engine>[^|]+?) \| sha256 (?P<sha>[0-9a-f]{64}) \| (?P<date>\d{4}-\d{2}-\d{2}) -->$")
# Where a new `## Schema` section goes when the README has none: before the
# first of these sections, which is where a reader starts using the graph.
BEFORE = re.compile(r"^## .*(quick ?start|getting started|install|load|usage|example|quer)", re.I)


class Failure(Exception):
    """The snapshot could not be found, fetched or read (exit 2)."""


@dataclass
class Diagram:
    snapshot: Path
    sha256: str
    engine: str
    mermaid: str
    summary: str
    relationships: int

    def recipe(self, date: str) -> str:
        return f"<!-- samyama schema {self.snapshot.name} | {self.engine} | sha256 {self.sha256} | {date} -->"


def find_snapshot(repo: Path, readme: Path, given: str | None) -> str:
    if given:
        return given
    local = sorted(p for p in repo.rglob("*.sgsnap")
                   if ".git" not in p.parts and p.is_file())
    if len(local) == 1:
        return str(local[0])
    if len(local) > 1:
        names = ", ".join(str(p.relative_to(repo)) for p in local)
        raise Failure(f"{len(local)} snapshots in {repo} ({names}); say which with --snapshot")
    if readme.is_file():
        m = SNAPSHOT_URL.search(readme.read_text())
        if m:
            return m.group(0)
    raise Failure(f"no snapshot in {repo} and no .sgsnap URL in {readme.name}; pass --snapshot")


def fetch(source: str, cache: Path) -> Path:
    if not source.startswith("https://"):
        p = Path(source)
        if not p.is_file():
            raise Failure(f"{source}: no such file")
        return p
    cache.mkdir(parents=True, exist_ok=True)
    dest = cache / source.rsplit("/", 1)[-1]
    if dest.is_file():
        return dest
    part = dest.with_suffix(dest.suffix + ".part")
    try:
        with urllib.request.urlopen(source, timeout=120) as r, part.open("wb") as f:
            shutil.copyfileobj(r, f, 1 << 20)
    except OSError as e:
        part.unlink(missing_ok=True)
        raise Failure(f"{source}: {e}") from e
    part.rename(dest)
    return dest


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def engine_label(version: str) -> str:
    # Stated, not probed: the server binary has no flag that prints its version
    # and exits -- `--version` starts a server -- so the caller says which
    # release they are running.
    m = re.fullmatch(r"v?(\d+\.\d+\.\d+\S*)", version.strip())
    if not m:
        raise Failure(f"--engine-version {version!r}: expected a release such as 1.20.0")
    return f"Samyama Graph v{m.group(1)}"


def diagram(samyama: str, snapshot: Path, version: str) -> Diagram:
    out = subprocess.run([samyama, "schema", str(snapshot)], capture_output=True, text=True)
    if out.returncode != 0:
        raise Failure(f"samyama schema {snapshot.name}: {out.stderr.strip()}")
    summary = next((ln for ln in out.stderr.splitlines() if " nodes, " in ln), "")
    m = re.search(r"(\d+) distinct relationships", summary)
    rels = int(m.group(1)) if m else out.stdout.count("-->")
    # The summary names the path it was given; keep only the file name.
    summary = summary.replace(str(snapshot), snapshot.name)
    return Diagram(snapshot, sha256(snapshot), engine_label(version),
                   out.stdout.strip() + "\n", summary, rels)


def blocks(d: Diagram, date: str, max_relationships: int) -> tuple[str, str | None]:
    """The README block, and the docs/schema.md block when the diagram goes there."""
    full = f"{BEGIN}\n{d.recipe(date)}\n{d.mermaid}{END}"
    if d.relationships <= max_relationships:
        return full, None
    pointer = (f"{BEGIN}\nThe schema has {d.relationships} relationships, too many to read "
               f"inline: see [docs/schema.md](docs/schema.md).\n{END}")
    return pointer, full


def current_block(text: str) -> str | None:
    if BEGIN not in text or END not in text:
        return None
    start = text.index(BEGIN)
    return text[start:text.index(END, start) + len(END)]


def place(text: str, block: str) -> str:
    """Replace the marked block, or add it under `## Schema`."""
    old = current_block(text)
    if old is not None:
        return text.replace(old, block, 1)
    lines = text.splitlines(keepends=True)
    for i, ln in enumerate(lines):
        if ln.rstrip() == HEADING:
            return "".join(lines[:i + 1]) + "\n" + block + "\n" + "".join(lines[i + 1:])
    section = f"{HEADING}\n\n{block}\n\n"
    for i, ln in enumerate(lines):
        if BEFORE.match(ln):
            return "".join(lines[:i]) + section + "".join(lines[i:])
    return text.rstrip("\n") + "\n\n" + section.rstrip("\n") + "\n"


def comparable(block: str | None) -> str | None:
    """The block without the date and the engine version.

    Neither changes what the diagram says. A check that failed on them would
    fail every KG repository on the day of each engine release, and then get
    switched off.
    """
    if block is None:
        return None
    out = []
    for ln in block.splitlines():
        m = RECIPE.match(ln)
        out.append(f"<!-- {m['cmd']} | sha256 {m['sha']} -->" if m else ln)
    return "\n".join(out)


def check(repo: Path, readme: Path, readme_block: str, docs_block: str | None) -> list[str]:
    problems = []
    targets = [(readme, readme_block)]
    if docs_block is not None:
        targets.append((repo / DOCS_FILE, docs_block))
    for path, want in targets:
        have = current_block(path.read_text()) if path.is_file() else None
        name = path.relative_to(repo)
        if have is None:
            problems.append(f"{name}: no {BEGIN} block")
        elif comparable(have) != comparable(want):
            problems.append(f"{name}: the schema block differs from a fresh `samyama schema` run")
    return problems


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("repo", type=Path, help="the KG repository's root")
    ap.add_argument("--snapshot", help="a .sgsnap path or https URL (default: found in the repo)")
    ap.add_argument("--samyama", default="samyama", help="the samyama binary (default: on PATH)")
    ap.add_argument("--engine-version", required=True,
                    help="the release that binary is, e.g. 1.20.0 (written into the block)")
    ap.add_argument("--readme", default="README.md", help="relative to the repo (default README.md)")
    ap.add_argument("--max-relationships", type=int, default=40)
    ap.add_argument("--cache", type=Path, default=Path.home() / ".cache" / "kg-schema-diagram")
    ap.add_argument("--date", default=dt.date.today().isoformat())
    ap.add_argument("--check", action="store_true", help="exit 1 if the block is missing or stale")
    a = ap.parse_args(argv)

    repo, readme = a.repo.resolve(), a.repo.resolve() / a.readme
    try:
        snap = fetch(find_snapshot(repo, readme, a.snapshot), a.cache)
        d = diagram(a.samyama, snap, a.engine_version)
    except (Failure, OSError, subprocess.SubprocessError) as e:
        print(f"ERROR {e}", file=sys.stderr)
        return 2
    readme_block, docs_block = blocks(d, a.date, a.max_relationships)
    print(d.summary)
    print(f"sha256 {d.sha256}  {d.engine}")

    if a.check:
        problems = check(repo, readme, readme_block, docs_block)
        for p in problems:
            print(f"STALE {p}", file=sys.stderr)
        return 1 if problems else 0

    readme.write_text(place(readme.read_text() if readme.is_file() else "", readme_block))
    if docs_block is not None:
        docs = repo / DOCS_FILE
        docs.parent.mkdir(exist_ok=True)
        docs.write_text(place(docs.read_text() if docs.is_file() else "# Schema\n", docs_block))
        print(f"wrote {readme.relative_to(repo)} (link) and {DOCS_FILE} (diagram)")
    else:
        print(f"wrote {readme.relative_to(repo)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

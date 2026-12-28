#!/usr/bin/env python3
"""The schema-diagram writer must put the engine's diagram in the README, and its --check must catch a stale one.

No engine and no real snapshot: a fake `samyama` prints a fixed diagram for
`samyama schema <file>`, so these cases test only what the script itself
decides -- where the block goes, what --check compares, and which snapshot it
picks.

Run: python3 scripts/test_kg_schema_diagram.py
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import os
import stat
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("kg_schema_diagram", HERE / "kg_schema_diagram.py")
mod = importlib.util.module_from_spec(spec)
sys.modules["kg_schema_diagram"] = mod  # dataclasses look the module up by name
spec.loader.exec_module(mod)

FAKE = '''#!/usr/bin/env python3
import os, sys
if sys.argv[1:2] != ["schema"]:
    sys.exit("fake samyama: only `schema` is implemented")
n = int(os.environ.get("FAKE_RELS", "2"))
label = os.environ.get("FAKE_LABEL", "Protein")
print(f"{sys.argv[2]}: 30 nodes, 40 edges, 2 labels, {n} edge types, {n} distinct relationships", file=sys.stderr)
print("```mermaid\\ngraph LR")
print(f'    {label}["{label}<br/>20"]')
print('    Pathway["Pathway<br/>10"]')
for i in range(n):
    print(f'    {label} -->|"R{i} (4)"| Pathway')
print("```")
'''

README = """# demo-kg

Intro.

## Data

Some data.

## Quick Start

Run it.
"""

results: list[tuple[str, bool]] = []


def case(name: str, ok: bool) -> None:
    results.append((name, bool(ok)))


def run(repo: Path, *extra: str, env: dict | None = None) -> tuple[int, str, str]:
    old = os.environ.copy()
    os.environ.update(env or {})
    out, err = io.StringIO(), io.StringIO()
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = mod.main([str(repo), "--samyama", str(FAKE_BIN), "--engine-version", "1.20.0",
                           "--date", "2026-12-23", *extra])
    finally:
        os.environ.clear()
        os.environ.update(old)
    return rc, out.getvalue(), err.getvalue()


def new_repo(readme: str = README, snapshots: tuple[str, ...] = ("data/demo.sgsnap",)) -> Path:
    repo = Path(tempfile.mkdtemp(dir=TMP))
    (repo / "README.md").write_text(readme)
    for s in snapshots:
        p = repo / s
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"not read by the fake, only hashed")
    return repo


with tempfile.TemporaryDirectory() as tmp:
    TMP = Path(tmp)
    FAKE_BIN = TMP / "samyama"
    FAKE_BIN.write_text(FAKE)
    FAKE_BIN.chmod(FAKE_BIN.stat().st_mode | stat.S_IEXEC)

    # 1. No `## Schema` section: one is added before Quick Start, with the recipe line.
    repo = new_repo()
    rc, out, _ = run(repo)
    text = (repo / "README.md").read_text()
    case("a README with no Schema section gets one, before Quick Start",
         rc == 0 and text.index("## Schema") < text.index("## Quick Start")
         and text.index("## Data") < text.index("## Schema"))
    case("the block opens with the command, engine version, sha256 and date",
         "<!-- samyama schema demo.sgsnap | Samyama Graph v1.20.0 | sha256 " in text
         and "| 2026-12-23 -->" in text and "```mermaid" in text)
    case("the engine's summary line is printed for the PR body",
         "demo.sgsnap: 30 nodes, 40 edges" in out and str(repo) not in out)

    # 2. Re-running replaces the block instead of adding a second one.
    run(repo)
    text2 = (repo / "README.md").read_text()
    case("a second run replaces the block, it does not add another",
         text2.count(mod.BEGIN) == 1 and text2.count("## Schema") == 1 and text2 == text)

    # 3. An existing `## Schema` heading is used where it is.
    repo = new_repo(README.replace("## Data", "## Schema\n\nHand-written prose stays.\n\n## Data"))
    run(repo)
    text = (repo / "README.md").read_text()
    case("an existing Schema heading gets the block under it; its prose stays",
         text.count("## Schema") == 1
         and text.index("## Schema") < text.index(mod.BEGIN) < text.index("Hand-written prose stays."))

    # 4. --check: current passes; date and engine version are not differences.
    repo = new_repo()
    run(repo)
    case("--check passes on a block it just wrote", run(repo, "--check")[0] == 0)
    rc_date = run(repo, "--check", "--date", "2027-01-31")[0]
    case("--check ignores the date", rc_date == 0)
    readme = repo / "README.md"
    readme.write_text(readme.read_text().replace("Samyama Graph v1.20.0", "Samyama Graph v1.19.0"))
    case("--check ignores the engine version", run(repo, "--check")[0] == 0)

    # 5. --check fails on a changed diagram, a changed snapshot and a missing block.
    case("--check fails when the diagram differs from a fresh run",
         run(repo, "--check", env={"FAKE_LABEL": "Gene"})[0] == 1)
    (repo / "data" / "demo.sgsnap").write_bytes(b"a different snapshot")
    case("--check fails when the snapshot's sha256 changed", run(repo, "--check")[0] == 1)
    repo = new_repo()
    rc, _, err = run(repo, "--check")
    case("--check fails when there is no block, and says so", rc == 1 and "no <!-- schema:begin -->" in err)
    case("--check does not write", mod.BEGIN not in (repo / "README.md").read_text())

    # 6. A dense diagram goes to docs/schema.md; the README links to it.
    repo = new_repo()
    rc, _, _ = run(repo, env={"FAKE_RELS": "41"})
    text = (repo / "README.md").read_text()
    docs = (repo / "docs" / "schema.md").read_text() if (repo / "docs" / "schema.md").is_file() else ""
    case("more than 40 relationships: diagram in docs/schema.md, link in README",
         rc == 0 and "[docs/schema.md](docs/schema.md)" in text and "```mermaid" not in text
         and "```mermaid" in docs and docs.count("-->|") == 41)
    case("--check covers docs/schema.md too",
         run(repo, "--check", env={"FAKE_RELS": "41"})[0] == 0
         and run(repo, "--check", env={"FAKE_RELS": "41", "FAKE_LABEL": "Gene"})[0] == 1)
    repo = new_repo()
    run(repo, env={"FAKE_RELS": "40"})
    case("exactly 40 relationships stays in the README",
         "```mermaid" in (repo / "README.md").read_text() and not (repo / "docs").exists())

    # 7. Finding the snapshot.
    repo = new_repo(snapshots=("a.sgsnap", "data/b.sgsnap"))
    rc, _, err = run(repo)
    case("two snapshots and no --snapshot is an error, not a guess",
         rc == 2 and "say which with --snapshot" in err)
    rc, _, _ = run(repo, "--snapshot", str(repo / "a.sgsnap"))
    case("--snapshot picks one of several", rc == 0 and "a.sgsnap |" in (repo / "README.md").read_text())
    repo = new_repo(README + "\ncurl -LO https://example.org/releases/demo.sgsnap\n", snapshots=())
    case("no local snapshot: the README's .sgsnap URL is used",
         mod.find_snapshot(repo, repo / "README.md", None) == "https://example.org/releases/demo.sgsnap")
    repo = new_repo(snapshots=())
    case("no snapshot anywhere fails with exit 2", run(repo)[0] == 2)

    # 8. Bad inputs fail with exit 2 and leave the README alone.
    repo = new_repo()
    before = (repo / "README.md").read_text()
    rc_v = run(repo, "--engine-version", "latest")[0]
    case("an engine version that is not a release number is refused",
         rc_v == 2 and (repo / "README.md").read_text() == before)
    FAKE_BIN.write_text("#!/bin/sh\necho 'ERROR bad snapshot' >&2\nexit 2\n")
    case("an engine that cannot read the snapshot fails with exit 2, README untouched",
         run(repo)[0] == 2 and (repo / "README.md").read_text() == before)

failed = [n for n, ok in results if not ok]
for name, ok in results:
    print(f"  {'ok  ' if ok else 'FAIL'} {name}")
print(f"\n{'PASS' if not failed else 'FAIL'}: test_kg_schema_diagram ({len(failed)} problem(s))")
sys.exit(1 if failed else 0)

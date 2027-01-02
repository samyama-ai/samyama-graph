#!/usr/bin/env python3
"""Rules of the versioned documentation site (scripts/build_docs_site.py, #1780).

Run: python3 scripts/test_build_docs_site.py

Checked without mdBook: the book source a release produces, and the index over
the versions published so far. mdBook itself runs in docs-site.yml.
"""

from __future__ import annotations

import json
import re
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_docs_site as S  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"  {'ok  ' if cond else 'FAIL'} {name}" + (f" -- {detail}" if detail and not cond else ""))
    if not cond:
        failures.append(name)


def docs_tree(root: Path) -> Path:
    d = root / "docs"
    (d / "ADR").mkdir(parents=True)
    (d / "getting-started").mkdir()
    (d / "images").mkdir()
    (d / "README.md").write_text("# Documentation Index\n\nSee [ACID](ACID.md).\n")
    (d / "ACID.md").write_text("# ACID [guarantees]\n\nText.\n")
    (d / "NO-HEADING.md").write_text("no heading here\n")
    (d / "ADR" / "ADR-001.md").write_text("# ADR-001: Rust\n")
    (d / "getting-started" / "README.md").write_text("# Getting started\n")
    (d / "getting-started" / "dba.md").write_text("# For a DBA\n")
    (d / "images" / "diagram.gif").write_bytes(b"GIF89a")
    return d


print("1. the version")
check("1.20.0 is accepted", S.parse_version("1.20.0") == "1.20.0")
check("a leading v is accepted", S.parse_version("v1.20.0") == "1.20.0")
check("a pre-release is accepted", S.parse_version("v1.21.0-rc.1") == "1.21.0-rc.1")
for bad in ("1.20", "latest", "1.20.0; rm -rf /", "../1.20.0", "1.20.0/x", " ", "v1.20.0\nx"):
    try:
        S.parse_version(bad)
        check(f"{bad!r} is refused", False)
    except ValueError:
        check(f"{bad!r} is refused", True)

print("2. the book source for one release")
with tempfile.TemporaryDirectory() as t:
    t = Path(t)
    docs = docs_tree(t)
    out = t / "book"
    n = S.build_book(docs, "v1.20.0", out)
    src = out / "src"
    pages = sorted(p for p in src.rglob("*.md") if p.name != "SUMMARY.md")
    check("every markdown page is counted", n == len(pages) == 6, f"{n} vs {len(pages)}")
    check("every page starts with the version banner",
          all(p.read_text().startswith(S.BANNER_START) for p in pages))
    check("the banner names the version and says 'you are reading'",
          "You are reading the documentation for Samyama Graph v1.20.0." in
          (src / "ACID.md").read_text())
    check("the page itself follows the banner, unchanged",
          (src / "ACID.md").read_text().endswith("# ACID [guarantees]\n\nText.\n"))
    check("non-markdown files are copied", (src / "images" / "diagram.gif").read_bytes() == b"GIF89a")
    check("the docs/ it was given is not modified",
          not (docs / "ACID.md").read_text().startswith(S.BANNER_START))

    summary = (src / "SUMMARY.md").read_text()
    linked = set(re.findall(r"\]\(([^)]+\.md)\)", summary))
    check("SUMMARY.md lists every page (mdBook renders only listed chapters)",
          linked == {p.relative_to(src).as_posix() for p in pages},
          f"{sorted(linked)}")
    check("README.md is the introduction, before any list item",
          summary.index("(README.md)") < summary.index("- ["))
    check("a heading with brackets cannot break the link text",
          "[ACID (guarantees)](ACID.md)" in summary)
    check("a page with no heading is titled from its file name",
          "[NO HEADING](NO-HEADING.md)" in summary)
    check("a directory with a README is a section with that page",
          "- [Getting started](getting-started/README.md)\n  - [For a DBA](getting-started/dba.md)" in summary)
    check("a directory without a README is a draft section", "- [ADR]()\n  - [ADR-001: Rust]" in summary)
    check("a directory with no markdown gets no section", "images" not in summary)

    toml = (out / "book.toml").read_text()
    check("book.toml: the title carries the version", 'title = "Samyama Graph v1.20.0"' in toml)
    check("book.toml: served under its version directory",
          'site-url = "/samyama-graph/v1.20.0/"' in toml)
    check("book.toml: a chapter missing from the tree is an error",
          "create-missing = false" in toml)

    S.build_book(src, "1.20.0", t / "again")
    check("building from a built tree does not stack a second banner",
          (t / "again" / "src" / "ACID.md").read_text().count(S.BANNER_START) == 1)

    try:
        S.build_book(t / "nowhere", "1.20.0", t / "x")
        check("a docs directory without README.md is refused", False)
    except FileNotFoundError:
        check("a docs directory without README.md is refused", True)

print("2b. links the site would break")
with tempfile.TemporaryDirectory() as t:
    repo = Path(t)
    (repo / "SECURITY.md").write_text("# Security\n")
    (repo / "examples").mkdir()
    (repo / "examples" / "dag.py").write_text("x = 1\n")
    (repo / "img.png").write_bytes(b"png")
    docs = docs_tree(repo)
    (docs / "getting-started" / "dba.md").write_text(
        "# For a DBA\n\n"
        "[policy](../../SECURITY.md) [dag](../../examples/dag.py#L3) ![logo](../../img.png)\n"
        "[index](../README.md) [section](README.md#top) [acid](../ACID.md) "
        "[gone](../../NOPE.md) [web](https://example.org/x.md) [anchor](#here)\n")
    S.build_book(docs, "1.20.0", repo / "book")
    page = (repo / "book" / "src" / "getting-started" / "dba.md").read_text()
    blob = "https://github.com/samyama-ai/samyama-graph/blob/v1.20.0/"
    check("a link leaving docs/ goes to the file on GitHub at the tag",
          f"[policy]({blob}SECURITY.md)" in page, page)
    check("...keeping its anchor", f"[dag]({blob}examples/dag.py#L3)" in page)
    check("an image leaving docs/ goes to the raw file",
          "![logo](https://raw.githubusercontent.com/samyama-ai/samyama-graph/v1.20.0/img.png)" in page)
    check("a README.md link points at index.md (mdBook's name for it)",
          "[index](../index.md)" in page and "[section](index.md#top)" in page)
    check("an ordinary link inside docs/ is unchanged", "[acid](../ACID.md)" in page)
    check("a link to a file that does not exist is left alone", "[gone](../../NOPE.md)" in page)
    check("external links and anchors are left alone",
          "[web](https://example.org/x.md)" in page and "[anchor](#here)" in page)
    check("the original docs/ is untouched",
          "(../../SECURITY.md)" in (docs / "getting-started" / "dba.md").read_text())

print("3. the index over published versions")
with tempfile.TemporaryDirectory() as t:
    site = Path(t)
    for v in ("v1.9.0", "v1.10.0", "v1.20.0", "v1.21.0-rc.1"):
        (site / v).mkdir()
        (site / v / "index.html").write_text("book")
    (site / "v1.22.0").mkdir()          # no index.html: a failed build
    (site / "assets").mkdir()           # not a version
    versions = S.write_index(site)
    check("newest first, numerically (v1.10.0 after v1.9.0), unbuilt ones left out",
          versions == ["v1.21.0-rc.1", "v1.20.0", "v1.10.0", "v1.9.0"], f"{versions}")
    data = json.loads((site / "versions.json").read_text())
    check("latest is the newest release, not a pre-release", data["latest"] == "v1.20.0")
    check("versions.json lists each with its URL",
          data["versions"][1] == {"version": "v1.20.0", "url": S.SITE_URL + "v1.20.0/"})
    check("index.html sends the reader to the latest release",
          'url=v1.20.0/' in (site / "index.html").read_text())
    vh = (site / "versions.html").read_text()
    check("versions.html links every version and marks the latest",
          all(f'href="{v}/"' in vh for v in versions) and "v1.20.0</a> (latest)" in vh)
    check(".nojekyll is written (Jekyll drops mdBook's _-prefixed files)",
          (site / ".nojekyll").is_file())
    S.write_index(site)
    check("re-indexing is idempotent",
          json.loads((site / "versions.json").read_text()) == data)

with tempfile.TemporaryDirectory() as t:
    try:
        S.write_index(Path(t))
        check("an empty site is refused rather than indexed as nothing", False)
    except ValueError:
        check("an empty site is refused rather than indexed as nothing", True)

print("4. the real docs/")
with tempfile.TemporaryDirectory() as t:
    n = S.build_book(REPO / "docs", "0.0.0", Path(t) / "book")
    real = [p for p in (REPO / "docs").rglob("*.md")]
    summary = (Path(t) / "book" / "src" / "SUMMARY.md").read_text()
    linked = set(re.findall(r"\]\(([^)]+\.md)\)", summary))
    check(f"every one of docs/'s {len(real)} markdown files is a chapter",
          n == len(real) and linked == {p.relative_to(REPO / "docs").as_posix() for p in real})

print("all passed" if not failures else f"{len(failures)} failed: {', '.join(failures)}")
sys.exit(1 if failures else 0)

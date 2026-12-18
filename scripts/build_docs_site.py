#!/usr/bin/env python3
"""Build the versioned documentation site (DX-05, #1780).

DX-05 asks for documentation that matches each release, with a visible "you are
reading vX" marker. `docs/` is current-state markdown with no version on it, so a
reader on an older release cannot tell whether a page describes their engine.

This turns `docs/` as it was at a release tag into an mdBook source tree, with
the version at the top of every page, and keeps an index of every version that
has been published. `.github/workflows/docs-site.yml` runs it for each release
and commits the result to the `gh-pages` branch, one directory per version:

    gh-pages/
      index.html        -> redirects to the newest release
      versions.html     every published version, newest first
      versions.json     the same, for tools
      v1.20.0/          the book for v1.20.0
      v1.21.0/          ...

Two steps, so each can be tested without mdBook installed:

    # docs/ at a tag -> an mdBook source tree with the banner on every page
    python3 scripts/build_docs_site.py book --docs docs --version 1.20.0 --out book
    mdbook build book -d site/v1.20.0

    # the version directories in site/ -> index.html, versions.html, versions.json
    python3 scripts/build_docs_site.py index --site site

Every markdown file under `docs/` becomes a chapter. `SUMMARY.md` is generated,
not maintained: `docs/README.md` already has to list every document
(tests/docs_index_lists_every_document.rs), and a second hand-kept list would
drift the way that one did before it was checked. mdBook renders only the
chapters SUMMARY.md lists, so a file left out of it would be a broken link.

Test: python3 scripts/test_build_docs_site.py
"""

from __future__ import annotations

import argparse
import html
import json
import re
import shutil
import sys
from pathlib import Path

SITE_URL = "https://samyama-ai.github.io/samyama-graph/"
REPO_URL = "https://github.com/samyama-ai/samyama-graph"

# A release version, with or without the leading v. Anything else is refused:
# the version becomes a directory name and a page title, so it is checked
# before it is used for either.
VERSION = re.compile(r"^v?(\d+\.\d+\.\d+(?:-[0-9A-Za-z.]+)?)$")
VERSION_DIR = re.compile(r"^v(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.]+))?$")

BANNER_START = "<!-- docs-site: version banner -->"


def parse_version(text: str) -> str:
    """`1.20.0` or `v1.20.0` -> `1.20.0`; anything else is a ValueError."""
    m = VERSION.fullmatch(text.strip())
    if not m:
        raise ValueError(f"not a release version: {text!r} (expected 1.20.0 or v1.20.0)")
    return m.group(1)


def banner(version: str, site_url: str = SITE_URL) -> str:
    """The marker DX-05 asks for, as markdown, so mdBook renders it like any
    other paragraph and it survives a theme change."""
    return (
        f"{BANNER_START}\n"
        f"> **You are reading the documentation for Samyama Graph v{version}.** "
        f"[Other versions]({site_url}versions.html) · "
        f"[Release notes]({REPO_URL}/releases/tag/v{version})\n\n"
    )


def title_of(path: Path) -> str:
    """The page's first `# ` heading, else its file name."""
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if line.startswith("# "):
            title = line[2:].strip()
            break
    else:
        title = path.stem.replace("-", " ").replace("_", " ")
    # SUMMARY.md link text: brackets would end the link early.
    return title.replace("[", "(").replace("]", ")")


# A markdown link or image: `[text](target)`, `![alt](target "title")`.
LINK = re.compile(r"(!?)\[([^\]\n]*)\]\(([^)\s]+)((?:\s+\"[^\"]*\")?)\)")


def rewrite_links(text: str, page: Path, docs: Path, version: str) -> str:
    """Make a page's relative links work on the site.

    - A link that leaves docs/ (`../SECURITY.md`, `../examples/x.py`) points at
      the file on GitHub at this release's tag: the site holds only docs/.
      An image goes to the raw file so it still displays.
    - A link to a README.md inside docs/ points at `index.md`: mdBook publishes
      a README as index.html and leaves a link to it pointing at README.html.

    External links, anchors and targets that do not exist are left alone: a
    link that was already broken in docs/ is not this script's to hide.
    """
    def fix(m: re.Match) -> str:
        bang, label, target, title = m.groups()
        if re.match(r"^([a-z][a-z0-9+.-]*:|#|/)", target, re.I):
            return m.group(0)
        path, _, anchor = target.partition("#")
        anchor = f"#{anchor}" if anchor else ""
        resolved = (page.parent / path).resolve()
        try:
            inside = resolved.relative_to(docs.resolve())
        except ValueError:
            inside = None
        if inside is None:
            repo_root = docs.resolve().parent
            try:
                rel = resolved.relative_to(repo_root).as_posix()
            except ValueError:
                return m.group(0)
            if not resolved.exists():
                return m.group(0)
            base = (f"https://raw.githubusercontent.com/samyama-ai/samyama-graph/v{version}/"
                    if bang else f"{REPO_URL}/blob/v{version}/")
            return f"{bang}[{label}]({base}{rel}{anchor}{title})"
        if resolved.name == "README.md" and resolved.is_file():
            new = path[: len(path) - len("README.md")] + "index.md"
            return f"{bang}[{label}]({new}{anchor}{title})"
        return m.group(0)

    return LINK.sub(fix, text)


def summary(src: Path) -> str:
    """SUMMARY.md for every markdown file under `src`: README.md first as the
    introduction, then top-level pages, then each directory as a section whose
    own README.md (if any) is the section page."""
    lines = ["# Summary", ""]
    if (src / "README.md").is_file():
        lines += [f"[{title_of(src / 'README.md')}](README.md)", ""]

    def walk(d: Path, depth: int) -> None:
        pad = "  " * depth
        files = sorted(p for p in d.glob("*.md") if p.name not in ("README.md", "SUMMARY.md"))
        for f in files:
            rel = f.relative_to(src).as_posix()
            lines.append(f"{pad}- [{title_of(f)}]({rel})")
        for sub in sorted(p for p in d.iterdir() if p.is_dir()):
            if not any(sub.rglob("*.md")):
                continue
            readme = sub / "README.md"
            if readme.is_file():
                lines.append(f"{pad}- [{title_of(readme)}]({readme.relative_to(src).as_posix()})")
            else:
                # A draft chapter: a section heading with no page of its own.
                lines.append(f"{pad}- [{sub.name}]()")
            walk(sub, depth + 1)

    walk(src, 0)
    return "\n".join(lines) + "\n"


def book_toml(version: str) -> str:
    return (
        "[book]\n"
        f'title = "Samyama Graph v{version}"\n'
        'src = "src"\n'
        "\n"
        "[build]\n"
        "# A chapter SUMMARY.md names but the tree lacks is an error, not a blank page.\n"
        "create-missing = false\n"
        "\n"
        "[output.html]\n"
        f'site-url = "/samyama-graph/v{version}/"\n'
        f'git-repository-url = "{REPO_URL}/tree/v{version}/docs"\n'
    )


def build_book(docs: Path, version: str, out: Path, site_url: str = SITE_URL) -> int:
    """Copy `docs` into `out/src`, put the banner at the top of every markdown
    page, fix links that the site would break (`rewrite_links`), and write
    SUMMARY.md and book.toml. Returns the number of pages.

    `docs` should be the docs/ directory of a checkout, so links that leave it
    can be checked against the rest of the repository."""
    version = parse_version(version)
    if not (docs / "README.md").is_file():
        raise FileNotFoundError(f"{docs}/README.md not found: is --docs the docs/ directory?")
    src = out / "src"
    if out.exists():
        shutil.rmtree(out)
    shutil.copytree(docs, src)
    pages = 0
    mark = banner(version, site_url)
    for page in sorted(src.rglob("*.md")):
        text = page.read_text(encoding="utf-8", errors="replace")
        # Links are resolved against the original tree, where `..` still
        # leads to the rest of the repository.
        text = rewrite_links(text, docs / page.relative_to(src), docs, version)
        if BANNER_START not in text:
            text = mark + text
        page.write_text(text, encoding="utf-8")
        pages += 1
    (src / "SUMMARY.md").write_text(summary(src), encoding="utf-8")
    (out / "book.toml").write_text(book_toml(version), encoding="utf-8")
    return pages


def _key(name: str) -> tuple:
    """Sort key for a version directory: numeric, and a pre-release before its
    release (v1.20.0-rc.1 < v1.20.0), so v1.10.0 sorts after v1.9.0."""
    m = VERSION_DIR.match(name)
    assert m, name
    major, minor, patch, pre = m.groups()
    return (int(major), int(minor), int(patch), pre is None, pre or "")


def versions_in(site: Path) -> list[str]:
    """Published versions, newest first: the `vX.Y.Z` directories that hold a
    built book (an index.html)."""
    names = [p.name for p in site.iterdir()
             if p.is_dir() and VERSION_DIR.match(p.name) and (p / "index.html").is_file()]
    return sorted(names, key=_key, reverse=True)


def write_index(site: Path, site_url: str = SITE_URL) -> list[str]:
    """index.html (to the newest release), versions.html and versions.json."""
    versions = versions_in(site)
    if not versions:
        raise ValueError(f"no built version under {site}: nothing to index")
    newest = next((v for v in versions if "-" not in v), versions[0])
    (site / "versions.json").write_text(json.dumps({
        "latest": newest,
        "versions": [{"version": v, "url": f"{site_url}{v}/"} for v in versions],
    }, indent=2) + "\n", encoding="utf-8")
    rows = "\n".join(
        f'<li><a href="{html.escape(v)}/">{html.escape(v)}</a>'
        + (" (latest)" if v == newest else "") + "</li>"
        for v in versions)
    (site / "versions.html").write_text(
        "<!DOCTYPE html>\n<html lang=\"en\"><head><meta charset=\"utf-8\">"
        "<title>Samyama Graph documentation: versions</title></head><body>\n"
        "<h1>Samyama Graph documentation</h1>\n"
        "<p>One copy of the documentation per release. Read the one that matches "
        "the engine you run (<code>samyama --version</code>).</p>\n"
        f"<ul>\n{rows}\n</ul>\n</body></html>\n", encoding="utf-8")
    (site / "index.html").write_text(
        "<!DOCTYPE html>\n<html lang=\"en\"><head><meta charset=\"utf-8\">"
        f'<meta http-equiv="refresh" content="0; url={html.escape(newest)}/">'
        "<title>Samyama Graph documentation</title></head><body>\n"
        f'<p>The newest documentation is <a href="{html.escape(newest)}/">{html.escape(newest)}</a>. '
        'Other releases: <a href="versions.html">all versions</a>.</p>\n'
        "</body></html>\n", encoding="utf-8")
    # GitHub Pages runs Jekyll unless told not to, and Jekyll drops files and
    # directories that start with an underscore -- mdBook writes some.
    (site / ".nojekyll").write_text("", encoding="utf-8")
    return versions


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("book", help="docs/ -> an mdBook source tree for one version")
    b.add_argument("--docs", type=Path, default=Path("docs"))
    b.add_argument("--version", required=True)
    b.add_argument("--out", type=Path, required=True)
    i = sub.add_parser("index", help="write index.html, versions.html, versions.json")
    i.add_argument("--site", type=Path, required=True)
    a = ap.parse_args(argv)
    try:
        if a.cmd == "book":
            n = build_book(a.docs, a.version, a.out)
            print(f"{n} pages for v{parse_version(a.version)} in {a.out}")
        else:
            vs = write_index(a.site)
            print(f"{len(vs)} version(s) indexed: {', '.join(vs)}")
    except (ValueError, FileNotFoundError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())

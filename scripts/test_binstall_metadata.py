#!/usr/bin/env python3
"""`cargo binstall samyama` must ask for the tarball the release actually uploads.

Cargo.toml's [package.metadata.binstall] and tag-release.yml's Package step name
the same file in two places (#2200). If they drift, `cargo binstall` asks for a
URL that does not exist and quietly falls back to a 15-minute source build, so
nobody notices. This renders binstall's templates the way binstall does, for
every target the release's `binaries` matrix builds, and compares them with the
names the workflow writes.

Offline: reads the two files only.
Run: python3 scripts/test_binstall_metadata.py
"""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
VERSION = "1.21.0"  # any X.Y.Z: the check is about the shape of the names


def render(template: str, values: dict[str, str]) -> str:
    """binstall's `{ key }` placeholders, spaces optional, as it expands them."""
    def sub(m: re.Match) -> str:
        key = m.group(1)
        if key not in values:
            raise KeyError(f"template uses {{ {key} }}, which this test does not know")
        return values[key]
    return re.sub(r"\{\s*([a-z-]+)\s*\}", sub, template)


def release_targets(workflow: str) -> list[str]:
    """The `target:` of every leg of the `binaries` job's matrix."""
    job = workflow.split("\n  binaries:\n", 1)[1]
    job = re.split(r"\n  [a-z_-]+:\n", job, maxsplit=1)[0]  # up to the next job
    return re.findall(r"^\s+target: (\S+)$", job, flags=re.M)


def main() -> int:
    cargo = tomllib.loads((ROOT / "Cargo.toml").read_text())
    package = cargo["package"]
    meta = package["metadata"]["binstall"]
    workflow = (ROOT / ".github/workflows/tag-release.yml").read_text()
    failures: list[str] = []

    def check(ok: bool, what: str) -> None:
        print(("ok    " if ok else "FAIL  ") + what)
        if not ok:
            failures.append(what)

    # The names the workflow writes. If these lines change, the expected names
    # below must change with them, so they are checked, not assumed.
    for line in ('NAME="samyama-v${VERSION}-${{ matrix.target }}"',
                 'cp target/release/samyama "$NAME/"',
                 'tar -czf "$NAME.tar.gz" "$NAME"'):
        check(line in workflow, f"tag-release.yml still writes {line}")

    targets = release_targets(workflow)
    check(len(targets) >= 2, f"found the release targets: {targets}")

    check(meta.get("pkg-fmt") == "tgz", "pkg-fmt is tgz, as the release's tar -czf writes")
    check("quick-install" in meta.get("disabled-strategies", []),
          "QuickInstall is off: no third-party, unattested binary")

    repo = package["repository"].rstrip("/")
    for target in targets:
        values = {"repo": repo, "version": VERSION, "name": package["name"], "target": target,
                  "archive-suffix": ".tar.gz", "bin": "samyama", "binary-ext": ""}
        name = f"samyama-v{VERSION}-{target}"
        check(render(meta["pkg-url"], values) == f"{repo}/releases/download/v{VERSION}/{name}.tar.gz",
              f"{target}: pkg-url is the uploaded {name}.tar.gz")
        check(render(meta["bin-dir"], values) == f"{name}/samyama",
              f"{target}: bin-dir is {name}/samyama inside it")

    if failures:
        print(f"\n{len(failures)} check(s) failed")
        return 1
    print(f"\nall checks pass for {len(targets)} targets")
    return 0


if __name__ == "__main__":
    sys.exit(main())

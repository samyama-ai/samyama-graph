#!/usr/bin/env python3
"""scripts/install.sh installs only a download it has checked, and says why when it will not (#2200).

An installer that writes an unchecked or broken binary to someone's PATH is
worse than none, so the refusals are tested as carefully as the install:
a checksum that does not match, a release with no checksum, a release with no
build for this machine, and a binary that does not run here each stop it with
nothing installed. Also: a fresh install, a `v`-prefixed version, and an
upgrade replacing the binary in place.

Offline: a fake release for this machine's target is served over file:// (curl),
with a stand-in `samyama` that answers the one subcommand the installer runs.
Run: python3 scripts/test_install_sh.py
"""

from __future__ import annotations

import hashlib
import os
import platform
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

INSTALL = Path(__file__).resolve().parent / "install.sh"
VERSION = "9.9.9"


def host_target() -> str:
    """The target install.sh picks on this machine (Rosetta aside, which CI never runs)."""
    os_part = {"Linux": "unknown-linux-gnu", "Darwin": "apple-darwin"}[platform.system()]
    arch = {"x86_64": "x86_64", "amd64": "x86_64", "arm64": "aarch64", "aarch64": "aarch64"}[platform.machine()]
    return f"{arch}-{os_part}"


def make_release(root: Path, binary: str, checksum: str | None = "right", build: bool = True) -> None:
    """samyama-v{VERSION}-{target}.tar.gz (+ .sha256) under root, as tag-release.yml lays it out."""
    name = f"samyama-v{VERSION}-{host_target()}"
    if not build:
        return
    src = root / "src" / name
    src.mkdir(parents=True)
    (src / "samyama").write_text(binary)
    (src / "samyama").chmod(0o755)
    tgz = root / f"{name}.tar.gz"
    with tarfile.open(tgz, "w:gz") as t:
        t.add(src, arcname=name)
    if checksum is None:
        return
    digest = hashlib.sha256(tgz.read_bytes()).hexdigest() if checksum == "right" else "0" * 64
    (root / f"{name}.tar.gz.sha256").write_text(f"{digest}  {tgz.name}\n")


WORKS = "#!/bin/sh\n[ \"$1\" = snapshot-key ] && echo key && exit 0\necho 'started a server'; exit 3\n"
BROKEN = "#!/bin/sh\nexit 1\n"


def install(release: Path, dest: Path, version: str = VERSION) -> subprocess.CompletedProcess:
    env = {**os.environ, "SAMYAMA_VERSION": version, "SAMYAMA_DOWNLOAD_URL": f"file://{release}",
           "SAMYAMA_INSTALL_DIR": str(dest)}
    return subprocess.run(["sh", str(INSTALL)], env=env, capture_output=True, text=True, timeout=60)


def main() -> int:
    failures: list[str] = []

    def check(ok: bool, what: str, detail: str = "") -> None:
        print(("ok    " if ok else "FAIL  ") + what)
        if not ok:
            failures.append(what)
            if detail:
                print("      " + detail.strip().replace("\n", "\n      "))

    def case(**release_args):
        tmp = Path(tempfile.mkdtemp(prefix="install_sh_"))
        make_release(tmp / "rel", **release_args) if release_args.get("build", True) else (tmp / "rel").mkdir()
        return tmp / "rel", tmp / "bin"

    rel, dest = case(binary=WORKS)
    r = install(rel, dest)
    check(r.returncode == 0 and (dest / "samyama").exists() and os.access(dest / "samyama", os.X_OK),
          "installs the checked binary, executable", r.stderr)
    check(f"installed {dest}/samyama (v{VERSION})" in r.stderr, "says what it installed where", r.stderr)

    r = install(rel, dest, version=f"v{VERSION}")
    check(r.returncode == 0, "accepts a v-prefixed version", r.stderr)

    (rel / f"samyama-v{VERSION}-{host_target()}.tar.gz").unlink()
    make_release(rel / "v2", binary=WORKS.replace("echo key", "echo key2"))
    for f in (rel / "v2").glob("*.tar.gz*"):
        f.replace(rel / f.name)
    r = install(rel, dest)
    upgraded = subprocess.run([str(dest / "samyama"), "snapshot-key"], capture_output=True, text=True).stdout.strip()
    check(r.returncode == 0 and upgraded == "key2", "an upgrade replaces the binary in place", r.stderr)
    check(not (dest / ".samyama.new").exists(), "leaves no half-written file behind")

    for label, args, expect in (
        ("refuses a checksum that does not match", dict(binary=WORKS, checksum="wrong"), "checksum mismatch"),
        ("refuses a release with no checksum", dict(binary=WORKS, checksum=None), "no checksum"),
        ("refuses a release with no build for this machine", dict(binary=WORKS, build=False), "has no build for"),
        ("refuses a binary that does not run here", dict(binary=BROKEN), "does not run on this machine"),
    ):
        rel, dest = case(**args)
        r = install(rel, dest)
        left = sorted(p.name for p in dest.iterdir()) if dest.exists() else []
        check(r.returncode != 0 and expect in r.stderr and not left, label + ", nothing installed",
              r.stderr + f"\nleft in {dest}: {left}")

    # A broken new build must not replace a working install.
    rel, dest = case(binary=WORKS)
    install(rel, dest)
    rel2, _ = case(binary=BROKEN)
    r = install(rel2, dest)
    still = subprocess.run([str(dest / "samyama"), "snapshot-key"], capture_output=True, text=True).stdout.strip()
    check(r.returncode != 0 and still == "key", "a broken new build leaves the working install alone", r.stderr)

    if failures:
        print(f"\n{len(failures)} check(s) failed")
        return 1
    print(f"\nall checks pass ({host_target()})")
    return 0


if __name__ == "__main__":
    sys.exit(main())

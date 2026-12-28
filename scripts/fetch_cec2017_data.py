#!/usr/bin/env python3
"""Download the CEC2017 shift, rotation and shuffle data (OPT-01, #1620).

    python3 scripts/fetch_cec2017_data.py                  # D10, D30, D50 into data/cec/cec2017/
    python3 scripts/fetch_cec2017_data.py --check          # verify what is already there
    python3 scripts/fetch_cec2017_data.py --with-reference-code   # also the official C code

The data comes from the competition organisers' repository,
https://github.com/P-N-Suganthan/CEC2017-BoundContrained, pinned to one commit
and checked twice: the archive against its SHA-256, and every file taken from
it against `scripts/cec2017_data.sha256`. A file that does not match is not
written.

**Why it is downloaded rather than committed:** the organisers' repository
states no licence, so redistributing its files is not something this
repository can decide on its own. `data/` is git-ignored.

The archive used is `CEC17_fast_pow-C++.zip`, the only one of the
repository's packages a Python standard library can open (the others are
RAR). Its `input_data/` is byte-for-byte the data in the original C package,
`codes.rar`; its `cec17_test_func.cpp` differs from the original only in
reading with `%lf` instead of `%Lf`, not including `WINDOWS.H`, and calling the
withdrawn F2 instead of refusing it, none of which changes F1 or F3-F30.

`--with-reference-code` also writes that `cec17_test_func.cpp` to
`data/cec/cec2017-reference/`, where `scripts/cec2017_reference.sh` compiles it
to regenerate the values the Rust port is tested against.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import sys
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
COMMIT = "2c54cad22f015e803edb09ea86d4c961f5bab644"
URL = (
    "https://raw.githubusercontent.com/P-N-Suganthan/CEC2017-BoundContrained/"
    f"{COMMIT}/CEC17_fast_pow-C%2B%2B.zip"
)
ARCHIVE_SHA256 = "51e7f55dc5cddf263ec128771dee1db6a2d0e2816b3d650160eb51960f269a1e"
MANIFEST = Path(__file__).resolve().parent / "cec2017_data.sha256"
DATA_PREFIX = "CEC17_fast_pow/input_data/"
CODE_MEMBER = "CEC17_fast_pow/cec17_test_func.cpp"

FUNCTIONS = [1] + list(range(3, 31))
SHUFFLED = set(range(11, 21)) | {29, 30}


def needed(dims: list[int]) -> list[str]:
    """The files the port reads for these dimensions, by their names in the package."""
    names = {f"shift_data_{f}.txt" for f in FUNCTIONS}
    for d in dims:
        names |= {f"M_{f}_D{d}.txt" for f in FUNCTIONS}
        names |= {f"shuffle_data_{f}_D{d}.txt" for f in SHUFFLED}
    return sorted(names)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read_manifest() -> dict[str, str]:
    out = {}
    for line in MANIFEST.read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            digest, name = line.split(maxsplit=1)
            out[name.strip()] = digest
    return out


def fetch(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=120) as r:  # noqa: S310 -- a pinned https URL
        return r.read()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--dims", default="10,30,50",
                    help="comma-separated dimensions (the package has 2,10,20,30,50,100)")
    ap.add_argument("--out", type=Path, default=ROOT / "data" / "cec" / "cec2017")
    ap.add_argument("--from-zip", type=Path, help="use a local copy of the archive")
    ap.add_argument("--check", action="store_true", help="verify the files already in --out")
    ap.add_argument("--with-reference-code", action="store_true",
                    help="also write the official cec17_test_func.cpp")
    a = ap.parse_args(argv)

    dims = [int(d) for d in a.dims.split(",")]
    if bad := [d for d in dims if d not in (2, 10, 20, 30, 50, 100)]:
        print(f"no CEC2017 data for D{bad}", file=sys.stderr)
        return 2
    want = needed(dims)
    manifest = read_manifest()

    if a.check:
        problems = []
        for name in want:
            p = a.out / name
            if not p.is_file():
                problems.append(f"missing {name}")
            elif name in manifest and sha256(p.read_bytes()) != manifest[name]:
                problems.append(f"{name} does not match its recorded SHA-256")
        for line in problems:
            print(line, file=sys.stderr)
        print(f"{len(want) - len(problems)} of {len(want)} files present and verified in {a.out}")
        return 1 if problems else 0

    blob = a.from_zip.read_bytes() if a.from_zip else fetch(URL)
    if (got := sha256(blob)) != ARCHIVE_SHA256:
        print(f"archive SHA-256 {got} is not the pinned {ARCHIVE_SHA256}; nothing written",
              file=sys.stderr)
        return 1

    unverified = []
    files: dict[str, bytes] = {}
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        members = set(z.namelist())
        for name in want:
            member = DATA_PREFIX + name
            if member not in members:
                print(f"{name} is not in the archive", file=sys.stderr)
                return 1
            data = z.read(member)
            if name in manifest:
                if sha256(data) != manifest[name]:
                    print(f"{name} does not match its recorded SHA-256; nothing written",
                          file=sys.stderr)
                    return 1
            else:
                unverified.append(name)
            files[name] = data
        code = z.read(CODE_MEMBER) if a.with_reference_code else None

    a.out.mkdir(parents=True, exist_ok=True)
    for name, data in files.items():
        (a.out / name).write_bytes(data)
    print(f"wrote {len(files)} files to {a.out}")
    if unverified:
        print(f"{len(unverified)} of them have no recorded SHA-256 (dimensions outside "
              f"10/30/50) and were checked only through the archive's")
    if code is not None:
        ref = a.out.parent / "cec2017-reference"
        ref.mkdir(parents=True, exist_ok=True)
        (ref / "cec17_test_func.cpp").write_bytes(code)
        print(f"wrote the official cec17_test_func.cpp to {ref}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

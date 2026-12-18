#!/usr/bin/env python3
"""CH-USDT-ABI (#2219): the release binary carries every documented USDT probe.

    python3 scripts/usdt_abi_check.py --bin target/release/samyama

Reads the binary's `.note.stapsdt` notes with `readelf -n` and compares them
with `PROBES` in src/usdt.rs: the same probe names under provider `samyama`,
each with the documented number of arguments, and no probe the list does not
document. Runs in the `gates` job on x86_64 and aarch64, against the
`--release` binary that ships, because `tests/usdt_probes.rs` reads the
debug binary and the bpftrace job only the x86_64 one: a release-only
linker or LTO change that dropped the notes on one architecture would pass
both.

Without readelf, or on a binary with no notes at all, it fails: a check that
cannot look has not passed.
"""
from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def documented(usdt_rs: str) -> dict[str, int]:
    """`name -> argument count` from the `PROBES` list in src/usdt.rs."""
    body = usdt_rs.split("pub const PROBES", 1)[1].split("];", 1)[0]
    return {name: len([a for a in args.split(",") if a.strip()])
            for name, args in re.findall(r'\(\s*"(\w+)"\s*,\s*"([^"]*)"\s*\)', body)}


def notes(readelf_n: str) -> dict[str, int]:
    """`name -> argument count` for provider `samyama` in `readelf -n --wide` output.

    readelf prints, per note: `Provider: samyama` / `Name: query__start` /
    `Location: ...` / `Arguments: -8@%rax -8@%rdx ...` (on aarch64 the
    operands are registers like `-8@x0`).
    """
    found: dict[str, int] = {}
    lines = [l.strip() for l in readelf_n.splitlines()]
    for i, line in enumerate(lines):
        if not line.endswith("Provider: samyama"):
            continue
        name = lines[i + 1].removeprefix("Name: ") if i + 1 < len(lines) else ""
        args = 0
        for follow in lines[i + 2:i + 5]:
            if follow.startswith("Arguments:"):
                args = len(follow.removeprefix("Arguments:").split())
                break
            if follow.endswith("Provider: samyama"):
                break
        found[name] = args
    return found


def compare(want: dict[str, int], have: dict[str, int]) -> list[str]:
    problems = []
    for name, n in sorted(want.items()):
        if name not in have:
            problems.append(f"samyama:{name} is documented in src/usdt.rs but not in the binary")
        elif have[name] != n:
            problems.append(f"samyama:{name} has {have[name]} arguments in the binary; src/usdt.rs documents {n}")
    for name in sorted(set(have) - set(want)):
        problems.append(f"samyama:{name} is in the binary but not documented in src/usdt.rs PROBES")
    return problems


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    args = ap.parse_args()
    want = documented((ROOT / "src/usdt.rs").read_text())
    if not want:
        print("FAIL  CH-USDT-ABI: no probes parsed from src/usdt.rs PROBES")
        return 1
    try:
        out = subprocess.run(["readelf", "-n", "--wide", args.bin], capture_output=True, text=True, check=True).stdout
        machine = subprocess.run(["readelf", "-h", args.bin], capture_output=True, text=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError) as e:
        print(f"FAIL  CH-USDT-ABI: readelf could not read {args.bin}: {e}")
        return 1
    arch = next((l.split(":", 1)[1].strip() for l in machine.splitlines() if l.strip().startswith("Machine:")), "?")
    have = notes(out)
    print(f"{args.bin} ({arch}): {len(have)} samyama probes in .note.stapsdt")
    for name, n in sorted(have.items()):
        print(f"  samyama:{name} ({n} arguments)")
    problems = compare(want, have)
    if problems:
        print("FAIL  CH-USDT-ABI:\n  " + "\n  ".join(problems))
        return 1
    print(f"PASS  CH-USDT-ABI: all {len(want)} documented probes, with their argument counts, on {arch}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

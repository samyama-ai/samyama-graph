#!/usr/bin/env python3
"""Our L-SHADE on CEC2017 against jSO's published results (OPT-01, #1620).

    python3 scripts/cec2017_compare_published.py            # fetch jSO's results, print the table
    python3 scripts/cec2017_compare_published.py --from-zip Codes-of-Top-Methods-and-results.zip

A check on the benchmark, not a claim about the solver. jSO (Brest, Sepesy
Maucec and Boskovic, CEC 2017) placed second in the CEC2017 competition and is
a tuned descendant of L-SHADE, which this crate ships. If our port of the
functions or our protocol were wrong, our L-SHADE would not land near jSO's
numbers -- on the composition functions especially, whose plateau values (100,
300, 389.4, ...) are particular to each function. It should land a little
above them, being the untuned 2014 algorithm.

jSO's per-function statistics (`D10.rez`, `D30.rez`, `D50.rez`: best, worst,
median, mean, std over 51 runs) come from the organisers' repository, inside
`Codes-of-Top-Methods-and-results.zip`, pinned to one commit and checked by
SHA-256. Like the data, they are downloaded, not committed: the repository
states no licence. The table quotes their means with attribution.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import sys
import tarfile
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
COMMIT = "2c54cad22f015e803edb09ea86d4c961f5bab644"
URL = (
    "https://raw.githubusercontent.com/P-N-Suganthan/CEC2017-BoundContrained/"
    f"{COMMIT}/Codes-of-Top-Methods-and-results.zip"
)
ARCHIVE_SHA256 = "0249e3cc39070cc9d16578fa64ddc88aa2abe1ee72c5147b595707ac6502e361"
JSO_MEMBER = "jSO-SOURCE-RESULTS-29May2017.tar.gz"
REZ_SHA256 = {
    10: "1c6ec5600bce78715818657c74c130afd883f4f48f804cbd5d8c636b3e60302e",
    30: "03e31fe64ff1ada98afab3688ca70ea4232248b78aa690cf8d94d6d4114df2f4",
    50: "2f4e36f23884d8a253d75ac0b2b3bb258c797cf496c80d2cc5dc52093c1b9497",
}


def jso_means(blob: bytes) -> dict[int, dict[int, float]]:
    """{dim: {function: mean}} from the archive, every file checked."""
    if hashlib.sha256(blob).hexdigest() != ARCHIVE_SHA256:
        raise SystemExit("archive is not the pinned one")
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        inner = z.read(JSO_MEMBER)
    out = {}
    with tarfile.open(fileobj=io.BytesIO(inner)) as t:
        for dim, digest in REZ_SHA256.items():
            data = t.extractfile(f"jSO-SOURCE-RESULTS/D{dim}.rez").read()
            if hashlib.sha256(data).hexdigest() != digest:
                raise SystemExit(f"D{dim}.rez does not match its recorded SHA-256")
            out[dim] = parse_rez(data.decode())
    return out


def parse_rez(text: str) -> dict[int, float]:
    """`fNN best worst median mean std` per line; F2 is in the file and skipped."""
    means = {}
    for line in text.splitlines():
        p = line.split()
        if len(p) == 6 and p[0].startswith("f") and int(p[0][1:]) != 2:
            means[int(p[0][1:])] = float(p[4])
    return means


def table(ours: dict[int, float], theirs: dict[int, float], dim: int) -> tuple[str, dict]:
    rows = [f"| F | jSO mean (51 runs, published) | our LSHADE mean (30 runs) |", "|---|---:|---:|"]
    tally = {"both_zero": 0, "ours_lower": 0, "ours_higher": 0, "equal": 0}
    for f in sorted(ours):
        a, b = theirs[f], ours[f]
        if a == 0 and b == 0:
            tally["both_zero"] += 1
        elif b < a:
            tally["ours_lower"] += 1
        elif b > a:
            tally["ours_higher"] += 1
        else:
            tally["equal"] += 1
        rows.append(f"| F{f} | {a:.4g} | {b:.4g} |")
    head = (f"D{dim}: both zero on {tally['both_zero']}, ours lower on {tally['ours_lower']}, "
            f"ours higher on {tally['ours_higher']}")
    return head + "\n\n" + "\n".join(rows), tally


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--summary", type=Path, default=ROOT / "docs/optimization/cec2017/summary.json")
    ap.add_argument("--solver", default="LSHADE")
    ap.add_argument("--from-zip", type=Path)
    a = ap.parse_args(argv)

    blob = a.from_zip.read_bytes() if a.from_zip else urllib.request.urlopen(URL, timeout=300).read()  # noqa: S310
    jso = jso_means(blob)
    summary = json.loads(a.summary.read_text())
    for dim in sorted(jso):
        ours = {c["function"]: c["mean"] for c in summary["cells"]
                if c["dim"] == dim and c["solver"] == a.solver}
        if not ours:
            print(f"D{dim}: no {a.solver} results in {a.summary}\n")
            continue
        text, _ = table(ours, jso[dim], dim)
        print(text + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())

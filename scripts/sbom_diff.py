#!/usr/bin/env python3
"""What changed in a release's dependencies: diff two SPDX JSON SBOMs (#2198).

The release attests `sbom-source.spdx.json`, but an SBOM on its own answers
"what is in this release", not "what is new in it", and the second question is
the one a reviewer of a release can act on: a crate nobody chose, a downgrade,
a GitHub Action that appeared.

Packages are compared by ecosystem and name, read from each package's purl
(`pkg:cargo/tokio@1.53.3` is cargo / tokio / 1.53.3). The source SBOM lists a
crate once per lockfile that resolves it and repeats workflow entries, so
duplicates are collapsed before comparing. A package with no purl is keyed by
its SPDX name under "other".

    python3 scripts/sbom_diff.py old.spdx.json new.spdx.json \\
        --old-label v1.18.0 --new-label v1.19.0 >> "$GITHUB_STEP_SUMMARY"

Always exits 0 on readable input; it reports, it does not judge. Exit 2 when
a file is not an SPDX JSON document.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from urllib.parse import unquote

Inventory = "dict[tuple[str, str], set[str]]"


def parse_purl(purl: str) -> tuple[str, str, str] | None:
    """`pkg:type/namespace/name@version?qualifiers#subpath` -> (type, name, version)."""
    if not purl.startswith("pkg:"):
        return None
    body = purl[4:].split("#", 1)[0].split("?", 1)[0]
    if "/" not in body:
        return None
    ptype, rest = body.split("/", 1)
    name, _, version = rest.rpartition("@") if "@" in rest else (rest, "", "")
    return ptype.lower(), unquote(name), unquote(version)


def inventory(doc: dict) -> dict[tuple[str, str], set[str]]:
    if "packages" not in doc or "spdxVersion" not in doc:
        raise ValueError("not an SPDX JSON document")
    inv: dict[tuple[str, str], set[str]] = defaultdict(set)
    for p in doc["packages"]:
        purls = [r.get("referenceLocator", "") for r in p.get("externalRefs", [])
                 if r.get("referenceType") == "purl"]
        parsed = next((x for x in map(parse_purl, purls) if x), None)
        if parsed:
            ptype, name, version = parsed
        else:
            ptype, name, version = "other", p.get("name", "?"), p.get("versionInfo", "")
        if version in ("", "UNKNOWN", "NOASSERTION"):
            version = "?"
        inv[(ptype, name)].add(version)
    return dict(inv)


def diff(old: dict, new: dict) -> dict[str, list]:
    added = sorted((k, new[k]) for k in new.keys() - old.keys())
    removed = sorted((k, old[k]) for k in old.keys() - new.keys())
    changed = sorted((k, old[k], new[k]) for k in old.keys() & new.keys() if old[k] != new[k])
    return {"added": added, "removed": removed, "changed": changed}


def vs(versions: set[str]) -> str:
    return ", ".join(sorted(versions))


def render(d: dict[str, list], old_label: str, new_label: str, n_old: int, n_new: int) -> str:
    out = [f"### Dependencies: {old_label} → {new_label}", "",
           f"{n_old} → {n_new} distinct packages: "
           f"**{len(d['added'])} added, {len(d['removed'])} removed, {len(d['changed'])} changed version**", ""]
    if not any(d.values()):
        return "\n".join(out + ["No dependency changed.", ""])
    out += ["| | ecosystem | package | " + f"{old_label} | {new_label} |", "|---|---|---|---|---|"]
    for (t, n), v in d["added"]:
        out.append(f"| ➕ | {t} | `{n}` | | {vs(v)} |")
    for (t, n), v in d["removed"]:
        out.append(f"| ➖ | {t} | `{n}` | {vs(v)} | |")
    for (t, n), o, v in d["changed"]:
        out.append(f"| 🔁 | {t} | `{n}` | {vs(o)} | {vs(v)} |")
    return "\n".join(out) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("old")
    ap.add_argument("new")
    ap.add_argument("--old-label", default="old")
    ap.add_argument("--new-label", default="new")
    ap.add_argument("--json", action="store_true", help="machine-readable output instead of markdown")
    a = ap.parse_args(argv)
    try:
        old = inventory(json.load(open(a.old)))
        new = inventory(json.load(open(a.new)))
    except (OSError, ValueError) as e:  # json.JSONDecodeError is a ValueError
        print(f"error: {e}", file=sys.stderr)
        return 2
    d = diff(old, new)
    if a.json:
        enc = lambda vals: sorted(vals)
        print(json.dumps({
            "old": a.old_label, "new": a.new_label,
            "added": [{"ecosystem": t, "name": n, "versions": enc(v)} for (t, n), v in d["added"]],
            "removed": [{"ecosystem": t, "name": n, "versions": enc(v)} for (t, n), v in d["removed"]],
            "changed": [{"ecosystem": t, "name": n, "old": enc(o), "new": enc(v)} for (t, n), o, v in d["changed"]],
        }, indent=2))
    else:
        sys.stdout.write(render(d, a.old_label, a.new_label, len(old), len(new)))
    return 0


if __name__ == "__main__":
    sys.exit(main())

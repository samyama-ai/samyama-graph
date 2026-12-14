#!/usr/bin/env python3
"""The SBOM diff must report what changed and nothing that did not.

The source SBOM lists a crate once per lockfile that resolves it and repeats
workflow entries, so a diff over raw package rows reports noise: a duplicate
looks like an addition, and two versions of one crate look like a change when
only one of them moved. These cases pin that down.

Run: python3 scripts/test_sbom_diff.py
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import sbom_diff as d  # noqa: E402


def pkg(purl: str | None, name: str = "", version: str = "") -> dict:
    p = {"name": name or (purl or "?"), "versionInfo": version}
    if purl:
        p["externalRefs"] = [{"referenceType": "purl", "referenceLocator": purl}]
    return p


def doc(*packages: dict) -> dict:
    return {"spdxVersion": "SPDX-2.3", "packages": list(packages)}


def test_purl_parsing():
    assert d.parse_purl("pkg:cargo/tokio@1.53.3") == ("cargo", "tokio", "1.53.3")
    assert d.parse_purl("pkg:github/actions/checkout@v4") == ("github", "actions/checkout", "v4")
    assert d.parse_purl("pkg:deb/ubuntu/clang?arch=amd64") == ("deb", "ubuntu/clang", "")
    assert d.parse_purl("pkg:npm/%40scope/pkg@1.0.0") == ("npm", "@scope/pkg", "1.0.0")
    assert d.parse_purl("not-a-purl") is None


def test_duplicates_are_not_changes():
    old = d.inventory(doc(pkg("pkg:cargo/serde@1.0.0"), pkg("pkg:cargo/serde@1.0.0")))
    new = d.inventory(doc(pkg("pkg:cargo/serde@1.0.0")))
    assert d.diff(old, new) == {"added": [], "removed": [], "changed": []}


def test_added_removed_changed():
    old = d.inventory(doc(pkg("pkg:cargo/a@1.0.0"), pkg("pkg:cargo/gone@0.1.0"), pkg("pkg:cargo/b@2.0.0")))
    new = d.inventory(doc(pkg("pkg:cargo/a@1.0.0"), pkg("pkg:cargo/b@2.1.0"), pkg("pkg:cargo/fresh@0.5.0")))
    r = d.diff(old, new)
    assert r["added"] == [(("cargo", "fresh"), {"0.5.0"})], r
    assert r["removed"] == [(("cargo", "gone"), {"0.1.0"})], r
    assert r["changed"] == [(("cargo", "b"), {"2.0.0"}, {"2.1.0"})], r


def test_same_name_in_two_ecosystems_is_two_packages():
    old = d.inventory(doc(pkg("pkg:cargo/samyama@1.0.0")))
    new = d.inventory(doc(pkg("pkg:cargo/samyama@1.0.0"), pkg("pkg:pypi/samyama@1.0.0")))
    assert d.diff(old, new)["added"] == [(("pypi", "samyama"), {"1.0.0"})]


def test_a_second_version_alongside_the_first_is_a_change():
    old = d.inventory(doc(pkg("pkg:cargo/syn@1.0.0")))
    new = d.inventory(doc(pkg("pkg:cargo/syn@1.0.0"), pkg("pkg:cargo/syn@2.0.0")))
    assert d.diff(old, new)["changed"] == [(("cargo", "syn"), {"1.0.0"}, {"1.0.0", "2.0.0"})]


def test_package_without_purl_is_keyed_by_name():
    old = d.inventory(doc(pkg(None, "./.github/workflows/ci.yml", "UNKNOWN")))
    new = d.inventory(doc(pkg(None, "./.github/workflows/ci.yml", "UNKNOWN"),
                          pkg(None, "./.github/workflows/snap.yml", "UNKNOWN")))
    assert d.diff(old, new)["added"] == [(("other", "./.github/workflows/snap.yml"), {"?"})]


def test_not_spdx_is_rejected():
    try:
        d.inventory({"bomFormat": "CycloneDX"})
    except ValueError:
        return
    raise AssertionError("a CycloneDX document was accepted as SPDX")


def test_cli_markdown_and_exit_codes():
    with tempfile.TemporaryDirectory() as td:
        a, b, bad = Path(td, "a.json"), Path(td, "b.json"), Path(td, "bad.json")
        a.write_text(json.dumps(doc(pkg("pkg:cargo/a@1.0.0"))))
        b.write_text(json.dumps(doc(pkg("pkg:cargo/a@1.1.0"))))
        bad.write_text("not json")
        cli = [sys.executable, str(HERE / "sbom_diff.py")]
        r = subprocess.run(cli + [str(a), str(b), "--old-label", "v1", "--new-label", "v2"],
                           capture_output=True, text=True)
        assert r.returncode == 0, r.stderr
        assert "0 added, 0 removed, 1 changed version" in r.stdout, r.stdout
        assert "| 🔁 | cargo | `a` | 1.0.0 | 1.1.0 |" in r.stdout, r.stdout
        same = subprocess.run(cli + [str(a), str(a)], capture_output=True, text=True)
        assert "No dependency changed." in same.stdout, same.stdout
        j = json.loads(subprocess.run(cli + [str(a), str(b), "--json"], capture_output=True, text=True).stdout)
        assert j["changed"] == [{"ecosystem": "cargo", "name": "a", "old": ["1.0.0"], "new": ["1.1.0"]}], j
        assert subprocess.run(cli + [str(a), str(bad)], capture_output=True).returncode == 2


if __name__ == "__main__":
    ok = True
    for name, fn in sorted((n, f) for n, f in globals().items() if n.startswith("test_")):
        try:
            fn()
            print(f"ok   {name}")
        except Exception as e:  # an exception is a failure too, not a crash of the runner
            ok = False
            print(f"FAIL {name}  -- {type(e).__name__}: {e}")
    print("\nPASS" if ok else "\nFAIL")
    sys.exit(0 if ok else 1)

#!/usr/bin/env python3
"""The cryptography gate must fail for every way the policy can be broken (#2459).

A gate that passes when it checked nothing is worse than none. The cases: a
disallowed crate in the shipped graph, with and without a waiver; a waiver that
outlived its crate; a disallowed crate only in dev-dependencies (a warning, not
a failure: it never reaches a user); rustls built without aws-lc-rs or with
ring; a cryptographic crate the policy does not describe. And the CBOM: it
lists what is shipped at the resolved version, nothing that is not, and every
reference in it resolves.

Offline: `cargo metadata` is replaced by a synthetic graph.
Run: python3 scripts/test_cbom.py
"""

from __future__ import annotations

import copy
import json
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import cbom  # noqa: E402

POLICY = cbom.load_policy()


def pid(name: str, version: str) -> str:
    return f"registry+https://github.com/rust-lang/crates.io-index#{name}@{version}"


ROOT = "path+file:///repo#samyama@1.21.0"


def meta(deps: dict[str, list[tuple[str, str]]], features: dict[str, list[str]] | None = None,
         versions: dict[str, str] | None = None) -> dict:
    """cargo metadata for a graph. `deps` maps a crate (or "root") to its
    (dependency, kind) edges; kind is None, "build" or "dev"."""
    features = features or {}
    versions = versions or {}
    names = set(deps) | {d for es in deps.values() for d, _ in es}
    names.discard("root")
    ident = {n: pid(n, versions.get(n, "1.0.0")) for n in names}
    ident["root"] = ROOT
    packages = [{"id": ROOT, "name": "samyama", "version": "1.21.0"}]
    packages += [{"id": ident[n], "name": n, "version": versions.get(n, "1.0.0")} for n in sorted(names)]
    nodes = []
    for n in ["root", *sorted(names)]:
        nodes.append({
            "id": ident[n],
            "deps": [{"pkg": ident[d], "dep_kinds": [{"kind": k}]} for d, k in deps.get(n, [])],
            "features": features.get(n, []),
        })
    return {"packages": packages, "workspace_members": [ROOT],
            "resolve": {"root": ROOT, "nodes": nodes}}


def healthy(extra: list[tuple[str, str]] | None = None, **kw) -> dict:
    """The shape of today's graph: rustls on aws-lc-rs, the snapshot cipher,
    sha2 and argon2 shipped; rcgen only as a dev-dependency."""
    deps = {
        "root": [("reqwest", None), ("chacha20poly1305", None), ("sha2", None),
                 ("argon2", None), ("ring", None), ("rcgen", "dev"), *(extra or [])],
        "reqwest": [("rustls", None)],
        "rustls": [("aws-lc-rs", None), ("rustls-webpki", None)],
        "rustls-webpki": [("aws-lc-rs", None)],
        "argon2": [("blake2", None)],
        "chacha20poly1305": [("chacha20", None), ("poly1305", None)],
        "rcgen": [("ring", None)],
    }
    deps.update(kw.pop("deps", {}))
    feats = {"rustls": ["aws_lc_rs", "aws-lc-rs", "std", "tls12"], "rustls-webpki": ["aws-lc-rs", "std"]}
    feats.update(kw.pop("features", {}))
    return meta(deps, feats, **kw)


def run_check(m: dict, policy: dict = POLICY) -> tuple[list[str], list[str]]:
    return cbom.check(cbom.Graph(m), policy)


def with_waiver(crate: str) -> dict:
    p = copy.deepcopy(POLICY)
    p["waiver"] = [{"crate": crate, "reason": "test", "remove_when": "test"}]
    return p


# ---- the policy file itself -------------------------------------------------


def test_the_policy_file_loads_and_every_reference_resolves():
    # load_policy raises on a library or protocol naming an unknown algorithm.
    assert POLICY["library"] and POLICY["algorithm"] and POLICY["protocol"]
    for want in ("md-5", "sha1", "rsa"):
        assert want in POLICY["disallowed"], want
    assert POLICY.get("waiver", []) == [], "a waiver landed: say why in the pull request"


def test_a_waiver_without_a_reason_is_refused():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "policy.toml"
        p.write_text((cbom.POLICY.read_text()) + '\n[[waiver]]\ncrate = "sha1"\nreason = ""\nremove_when = "x"\n')
        try:
            cbom.load_policy(p)
        except cbom.UsageError as e:
            assert "lacks reason" in str(e), e
        else:
            raise AssertionError("a waiver with an empty reason loaded")


# ---- check ------------------------------------------------------------------


def test_todays_shape_passes():
    errors, warnings = run_check(healthy())
    assert errors == [], errors


def test_each_disallowed_crate_fails_when_shipped():
    for crate in ("md-5", "sha1", "rsa"):
        errors, _ = run_check(healthy(deps={"reqwest": [("rustls", None), (crate, None)]}))
        assert len(errors) == 1 and crate in errors[0] and "waiver" in errors[0], (crate, errors)


def test_a_build_dependency_is_shipped():
    errors, _ = run_check(healthy(deps={"sha2": [("md-5", "build")]}))
    assert any("md-5" in e for e in errors), errors


def test_a_waived_crate_passes_with_a_warning():
    errors, warnings = run_check(healthy(extra=[("sha1", None)]), with_waiver("sha1"))
    assert errors == [], errors
    assert any("sha1" in w and "waived" in w for w in warnings), warnings


def test_a_waiver_that_outlived_its_crate_fails():
    errors, _ = run_check(healthy(), with_waiver("sha1"))
    assert any("no longer shipped" in e for e in errors), errors


def test_a_waiver_for_a_crate_not_disallowed_fails():
    errors, _ = run_check(healthy(), with_waiver("sha2"))
    assert any("not under [disallowed]" in e for e in errors), errors


def test_dev_only_is_a_warning_not_a_failure():
    errors, warnings = run_check(healthy(extra=[("md-5", "dev")]))
    assert errors == [], errors
    assert any("md-5" in w and "dev-dependency" in w for w in warnings), warnings


def test_a_dependencys_own_dev_dependencies_are_not_reached():
    # A crate's dev-dependencies are built only when that crate is tested.
    g = cbom.Graph(healthy(deps={"sha2": [("rsa", "dev")]}))
    assert "rsa" not in g.by_name(g.shipped) and "rsa" not in g.by_name(g.dev_only)


def test_rustls_on_ring_fails():
    errors, _ = run_check(healthy(features={"rustls": ["ring", "std", "tls12"]}))
    assert any("rustls" in e and "without the aws-lc-rs" in e for e in errors), errors
    assert any("rustls" in e and "ring provider" in e for e in errors), errors


def test_rustls_with_both_providers_fails():
    errors, _ = run_check(healthy(features={"rustls": ["aws_lc_rs", "aws-lc-rs", "ring", "std"]}))
    assert len(errors) == 1 and "ring provider" in errors[0], errors


def test_webpki_off_aws_lc_rs_fails():
    errors, _ = run_check(healthy(features={"rustls-webpki": ["ring", "std"]}))
    assert any(e.startswith("rustls-webpki") for e in errors), errors


def test_an_undescribed_cryptographic_crate_fails():
    errors, _ = run_check(healthy(extra=[("hmac", None)]))
    assert len(errors) == 1 and "hmac" in errors[0] and "[[library]]" in errors[0], errors


def test_main_exit_codes():
    with tempfile.TemporaryDirectory() as td:
        good, bad = Path(td) / "good.json", Path(td) / "bad.json"
        good.write_text(json.dumps(healthy()))
        bad.write_text(json.dumps(healthy(extra=[("sha1", None)])))
        assert cbom.main(["check", "--metadata", str(good)]) == 0
        assert cbom.main(["check", "--metadata", str(bad)]) == 1
        (Path(td) / "junk.json").write_text("{}")
        assert cbom.main(["check", "--metadata", str(Path(td) / "junk.json")]) == 2


# ---- generate ---------------------------------------------------------------


def generated(m: dict | None = None, **kw) -> dict:
    return cbom.build_cbom(cbom.Graph(m or healthy()), POLICY, timestamp="2026-12-23T00:00:00Z", **kw)


def by_name(bom: dict) -> dict[str, dict]:
    return {c["name"]: c for c in bom["components"]}


def test_cbom_header():
    bom = generated(version="1.21.0")
    assert bom["bomFormat"] == "CycloneDX" and bom["specVersion"] == "1.6", bom
    assert bom["serialNumber"].startswith("urn:uuid:")
    assert bom["metadata"]["component"]["version"] == "1.21.0"
    assert bom["metadata"]["component"]["purl"] == "pkg:cargo/samyama@1.21.0"


def test_cbom_lists_the_hybrid_pq_key_exchange():
    c = by_name(generated())["X25519MLKEM768"]
    props = c["cryptoProperties"]["algorithmProperties"]
    assert c["type"] == "cryptographic-asset" and props["primitive"] == "kem", c
    assert props["nistQuantumSecurityLevel"] == 3, props
    assert any(p["name"] == "samyama:tls-group-order" for p in c["properties"]), c


def test_cbom_lists_the_issue_algorithms():
    names = by_name(generated())
    for want in ("ChaCha20-Poly1305", "SHA-256", "Argon2id", "Ed25519", "X25519MLKEM768"):
        assert want in names, want
    assert names["SHA-256"]["cryptoProperties"]["oid"] == "2.16.840.1.101.3.4.2.1"


def test_cbom_libraries_are_the_resolved_versions():
    bom = generated(healthy(versions={"rustls": "0.23.46", "sha2": "0.10.9"}))
    names = by_name(bom)
    assert names["rustls"]["version"] == "0.23.46" and names["rustls"]["purl"] == "pkg:cargo/rustls@0.23.46"
    assert names["sha2"]["version"] == "0.10.9"
    assert "aws-lc-rs" in names["rustls"]["properties"][0]["value"]


def test_cbom_omits_what_is_not_shipped():
    # rcgen is a dev-dependency and pulls ring; ring is shipped here only
    # because root depends on it. Drop that edge and ring must disappear.
    m = healthy()
    m["resolve"]["nodes"][0]["deps"] = [d for d in m["resolve"]["nodes"][0]["deps"] if "#ring@" not in d["pkg"]]
    names = by_name(generated(m))
    assert "ring" not in names, sorted(names)
    # Ed25519 still comes from aws-lc-rs / webpki.
    assert "Ed25519" in names


def test_tls12_follows_the_feature():
    with12 = by_name(generated())
    without = by_name(generated(healthy(features={"rustls": ["aws_lc_rs", "aws-lc-rs", "std"]})))
    assert "TLS 1.2" in with12 and "TLS 1.3" in with12
    assert "TLS 1.2" not in without and "TLS 1.3" in without


def test_no_tls_means_no_tls_assets():
    m = healthy(deps={"reqwest": []})
    names = by_name(generated(m))
    assert "TLS 1.3" not in names and "X25519MLKEM768" not in names, sorted(names)


def test_every_reference_resolves():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "cbom.json"
        p.write_text(json.dumps(generated()))
        problems = [x for x in cbom.validate(p) if "not installed" not in x]
    assert problems == [], problems


def test_validate_catches_a_dangling_reference_and_the_wrong_spec():
    bom = generated()
    bom["specVersion"] = "1.5"
    bom["dependencies"][1]["provides"] = ["crypto/algorithm/ROT13"]
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "cbom.json"
        p.write_text(json.dumps(bom))
        problems = cbom.validate(p)
    assert any("not CycloneDX 1.6" in x for x in problems), problems
    assert any("ROT13" in x for x in problems), problems


def test_generate_writes_a_file():
    with tempfile.TemporaryDirectory() as td:
        m, out = Path(td) / "m.json", Path(td) / "cbom.json"
        m.write_text(json.dumps(healthy()))
        assert cbom.main(["generate", "--metadata", str(m), "--out", str(out),
                          "--version", "9.9.9", "--timestamp", "2026-12-23T00:00:00Z"]) == 0
        bom = json.loads(out.read_text())
    assert bom["metadata"]["component"]["version"] == "9.9.9"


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

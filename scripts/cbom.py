#!/usr/bin/env python3
"""Cryptography Bill of Materials and cryptographic-hygiene gate (#2459).

Two subcommands, both driven by crypto-policy.toml at the repository root and
by the dependency graph `cargo metadata` resolves from Cargo.lock:

  check     Fails (exit 1) if the shipped graph contains a disallowed crate
            without a waiver (MD5, SHA-1, software RSA, ...), a cryptographic
            crate the policy does not describe, or rustls / rustls-webpki not
            backed by aws-lc-rs. Run by the `supply-chain` job in ci.yml.
  generate  Writes a CycloneDX 1.6 CBOM (cbom.cyclonedx.json). Run by
            tag-release.yml, which attests it and attaches it to the Release
            next to sbom-source.spdx.json; `supply-chain` generates one on every
            pull request so a broken generator is found before a release.
  validate  Validates a CBOM against the CycloneDX 1.6 JSON schema (strict).
            Needs cyclonedx-python-lib[json-validation]; the workflows install
            a pinned version into a venv. The other two need nothing.

"Shipped" means reachable from a workspace member through normal or build
dependency edges, on any target platform. Dev-dependencies never reach a
user; a disallowed crate there is reported as a warning, not a failure.

    python3 scripts/cbom.py check
    python3 scripts/cbom.py generate --out cbom.cyclonedx.json
    python3 scripts/cbom.py generate --metadata meta.json --version 1.21.0 --out cbom.json
    python3 scripts/cbom.py validate cbom.cyclonedx.json

Exit status: 0 clean, 1 policy violation, 2 bad usage or unreadable input.
Standard library only (Python 3.11+, for tomllib).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tomllib
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
POLICY = ROOT / "crypto-policy.toml"
SPEC = "1.6"
SCHEMA = "http://cyclonedx.org/schema/bom-1.6.schema.json"


class UsageError(Exception):
    pass


# ---- the dependency graph ---------------------------------------------------


def cargo_metadata(manifest_dir: Path = ROOT) -> dict:
    p = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--locked"],
        cwd=manifest_dir, capture_output=True, text=True,
    )
    if p.returncode != 0:
        raise UsageError(f"cargo metadata failed:\n{p.stderr.strip()}")
    return json.loads(p.stdout)


class Graph:
    """The resolved packages, split into shipped and dev-only."""

    def __init__(self, meta: dict):
        try:
            self.packages = {p["id"]: p for p in meta["packages"]}
            nodes = {n["id"]: n for n in meta["resolve"]["nodes"]}
            members = list(meta["workspace_members"])
        except (KeyError, TypeError) as e:
            raise UsageError(f"not cargo metadata output: missing {e}") from e
        self.features = {i: set(n.get("features", [])) for i, n in nodes.items()}
        self.members = set(members)
        self.shipped = self._reach(nodes, members, dev=False)
        self.dev_only = self._reach(nodes, members, dev=True) - self.shipped
        self.root_id = (meta.get("resolve") or {}).get("root") or (members[0] if members else None)

    @staticmethod
    def _reach(nodes: dict, start: list[str], dev: bool) -> set[str]:
        seen, todo = set(), list(start)
        while todo:
            i = todo.pop()
            if i in seen or i not in nodes:
                continue
            seen.add(i)
            for d in nodes[i].get("deps", []):
                kinds = {k.get("kind") for k in d.get("dep_kinds", [])}
                # Dev edges count only out of a workspace member: a dependency's
                # own dev-dependencies are never built here.
                if kinds - {"dev"} or (dev and i in set(start)):
                    todo.append(d["pkg"])
        return seen

    def by_name(self, ids: set[str]) -> dict[str, list[str]]:
        out: dict[str, list[str]] = {}
        for i in ids:
            if i in self.members:
                continue
            out.setdefault(self.packages[i]["name"], []).append(i)
        return out

    def name(self, i: str) -> str:
        return self.packages[i]["name"]

    def version(self, i: str) -> str:
        return self.packages[i]["version"]


def load_policy(path: Path = POLICY) -> dict:
    try:
        with open(path, "rb") as f:
            policy = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError) as e:
        raise UsageError(f"cannot read {path}: {e}") from e
    algos = {a["name"] for a in policy.get("algorithm", [])}
    for lib in policy.get("library", []):
        for a in lib.get("algorithms", []):
            if a not in algos:
                raise UsageError(f"{path.name}: library {lib['crate']} names unknown algorithm {a!r}")
    for proto in policy.get("protocol", []):
        refs = list(proto.get("key_exchange", []))
        for cs in proto.get("cipher_suites", []):
            refs += cs.get("algorithms", [])
        for a in refs:
            if a not in algos:
                raise UsageError(f"{path.name}: protocol {proto['name']} names unknown algorithm {a!r}")
    for w in policy.get("waiver", []):
        missing = [k for k in ("crate", "reason", "remove_when") if not str(w.get(k, "")).strip()]
        if missing:
            raise UsageError(f"{path.name}: waiver {w.get('crate', '?')!r} lacks {', '.join(missing)}")
    return policy


# ---- check ------------------------------------------------------------------


def check(graph: Graph, policy: dict) -> tuple[list[str], list[str]]:
    """(errors, warnings). Any error fails the gate."""
    errors: list[str] = []
    warnings: list[str] = []
    shipped = graph.by_name(graph.shipped)
    dev = graph.by_name(graph.dev_only)
    disallowed: dict[str, str] = policy.get("disallowed", {})
    waived = {w["crate"]: w for w in policy.get("waiver", [])}

    for name, why in sorted(disallowed.items()):
        if name in shipped:
            vers = ", ".join(sorted(graph.version(i) for i in shipped[name]))
            if name in waived:
                warnings.append(f"{name} {vers} is disallowed ({why}) and waived: {waived[name]['reason']}")
            else:
                errors.append(f"{name} {vers} is in the shipped dependency graph: {why}. "
                              f"Remove it, or add a [[waiver]] to crypto-policy.toml saying why and what removes it.")
        elif name in dev:
            warnings.append(f"{name} is a dev-dependency only (not shipped): {why}")
    for name in sorted(waived):
        if name not in disallowed:
            errors.append(f"waiver for {name}, which is not under [disallowed]")
        elif name not in shipped:
            errors.append(f"waiver for {name}, which is no longer shipped: delete the waiver")

    described = {lib["crate"] for lib in policy.get("library", [])}
    for name in sorted(policy.get("watch", {}).get("crates", [])):
        if name in shipped and name not in described and name not in disallowed:
            errors.append(f"{name} implements cryptography and is shipped, but no [[library]] in "
                          f"crypto-policy.toml describes it, so the CBOM would leave it out")

    tls = policy.get("tls", {})
    need, forbid = tls.get("require_feature"), tls.get("forbid_feature")
    for name in tls.get("crates", []):
        for i in shipped.get(name, []):
            feats = graph.features.get(i, set())
            label = f"{name} {graph.version(i)}"
            if need and need not in feats and need.replace("-", "_") not in feats:
                errors.append(f"{label} is built without the {need} provider "
                              f"(features: {', '.join(sorted(feats)) or 'none'}): X25519MLKEM768 needs it")
            if forbid and (forbid in feats or forbid.replace("-", "_") in feats):
                errors.append(f"{label} is built with the {forbid} provider, which has no ML-KEM")
    if tls.get("crates") and not any(n in shipped for n in tls["crates"]):
        warnings.append("no TLS crate is shipped; the aws-lc-rs check had nothing to check")
    return errors, warnings


# ---- generate ---------------------------------------------------------------


def _alg_ref(name: str) -> str:
    return "crypto/algorithm/" + name


def _algorithm_component(a: dict, extra_props: list[dict]) -> dict:
    props: dict = {"primitive": a["primitive"]}
    if "parameter_set" in a:
        props["parameterSetIdentifier"] = a["parameter_set"]
    if "curve" in a:
        props["curve"] = a["curve"]
    if "mode" in a:
        props["mode"] = a["mode"]
    props["executionEnvironment"] = "software-plain-ram"
    props["certificationLevel"] = ["none"]
    props["cryptoFunctions"] = list(a.get("functions", []))
    if "classical_level" in a:
        props["classicalSecurityLevel"] = a["classical_level"]
    if "nist_quantum_level" in a:
        props["nistQuantumSecurityLevel"] = a["nist_quantum_level"]
    crypto: dict = {"assetType": "algorithm", "algorithmProperties": props}
    if "oid" in a:
        crypto["oid"] = a["oid"]
    c = {"type": "cryptographic-asset", "bom-ref": _alg_ref(a["name"]), "name": a["name"],
         "cryptoProperties": crypto}
    if a.get("note"):
        c["description"] = a["note"]
    if extra_props:
        c["properties"] = extra_props
    return c


def build_cbom(graph: Graph, policy: dict, version: str | None = None,
               timestamp: str | None = None) -> dict:
    shipped = graph.by_name(graph.shipped)
    root = graph.root_id
    app_name = graph.name(root) if root else "samyama"
    app_version = version or (graph.version(root) if root else "0.0.0")
    app_ref = f"pkg:cargo/{app_name}@{app_version}"

    libraries, provides, used = [], {}, set()
    for lib in policy.get("library", []):
        for i in sorted(shipped.get(lib["crate"], []), key=graph.version):
            name, ver = graph.name(i), graph.version(i)
            ref = f"pkg:cargo/{name}@{ver}"
            comp = {"type": "library", "bom-ref": ref, "name": name, "version": ver,
                    "purl": ref, "description": lib.get("usage", ""),
                    "properties": [{"name": "samyama:cargo-features",
                                    "value": ",".join(sorted(graph.features.get(i, set())))}]}
            libraries.append(comp)
            provides[ref] = [_alg_ref(a) for a in lib.get("algorithms", [])]
            used.update(lib.get("algorithms", []))

    protocols = []
    for proto in policy.get("protocol", []):
        ids = shipped.get(proto["crate"], [])
        if not ids:
            continue
        feat = proto.get("feature")
        if feat and not any(feat in graph.features.get(i, set()) for i in ids):
            continue
        suites = [{"name": cs["name"], "identifiers": [cs["id"]],
                   "algorithms": [_alg_ref(a) for a in cs.get("algorithms", [])]}
                  for cs in proto.get("cipher_suites", [])]
        kx = proto.get("key_exchange", [])
        used.update(kx)
        for cs in proto.get("cipher_suites", []):
            used.update(cs.get("algorithms", []))
        protocols.append({
            "type": "cryptographic-asset",
            "bom-ref": "crypto/protocol/" + proto["name"].lower().replace(" ", "-"),
            "name": proto["name"],
            "cryptoProperties": {
                "assetType": "protocol",
                "protocolProperties": {"type": "tls", "version": proto["version"],
                                       "cipherSuites": suites,
                                       "cryptoRefArray": [_alg_ref(a) for a in kx]},
            },
        })

    # Whether rustls *prefers* the post-quantum group is a feature of the
    # build, not of the algorithm, and it decides what a client negotiates.
    rustls_feats = set().union(*(graph.features.get(i, set()) for i in shipped.get("rustls", []))) \
        if shipped.get("rustls") else set()
    algorithms = []
    for a in policy.get("algorithm", []):
        if a["name"] not in used:
            continue
        extra = []
        if a["name"] == "X25519MLKEM768" and shipped.get("rustls"):
            pref = "prefer-post-quantum" in rustls_feats
            extra.append({"name": "samyama:tls-group-order", "value":
                          "offered first (rustls feature prefer-post-quantum)" if pref else
                          "offered after X25519, P-256 and P-384 (rustls feature prefer-post-quantum off): "
                          "the server follows the client's order, so a client preferring it gets it; "
                          "outbound connections offer X25519 first"})
        algorithms.append(_algorithm_component(a, extra))

    lock = ROOT / "Cargo.lock"
    seed = f"{app_name}@{app_version}:" + (lock.read_text() if lock.exists() else "")
    dependencies = [{"ref": app_ref, "dependsOn": [c["bom-ref"] for c in libraries]}]
    dependencies += [{"ref": r, "provides": p} for r, p in provides.items()]
    return {
        "$schema": SCHEMA,
        "bomFormat": "CycloneDX",
        "specVersion": SPEC,
        "serialNumber": f"urn:uuid:{uuid.uuid5(uuid.NAMESPACE_URL, seed)}",
        "version": 1,
        "metadata": {
            "timestamp": timestamp or _now(),
            "lifecycles": [{"phase": "build"}],
            "tools": {"components": [{"type": "application", "name": "scripts/cbom.py",
                                      "description": "samyama-graph CBOM generator (#2459)"}]},
            "component": {"type": "application", "bom-ref": app_ref, "name": app_name,
                          "version": app_version, "purl": app_ref},
            "properties": [{"name": "samyama:policy", "value": "crypto-policy.toml"}],
        },
        "components": libraries + algorithms + protocols,
        "dependencies": dependencies,
    }


def _now() -> str:
    epoch = os.environ.get("SOURCE_DATE_EPOCH")
    t = datetime.fromtimestamp(int(epoch), timezone.utc) if epoch else datetime.now(timezone.utc)
    return t.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def validate(path: Path) -> list[str]:
    """Problems with the CBOM at `path`; empty when it is valid CycloneDX 1.6."""
    try:
        text = path.read_text()
        bom = json.loads(text)
    except (OSError, ValueError) as e:
        return [f"cannot read {path}: {e}"]
    problems = []
    if bom.get("bomFormat") != "CycloneDX" or bom.get("specVersion") != SPEC:
        problems.append(f"not CycloneDX {SPEC}: bomFormat={bom.get('bomFormat')!r} "
                        f"specVersion={bom.get('specVersion')!r}")
    assets = [c for c in bom.get("components", []) if c.get("type") == "cryptographic-asset"]
    if not assets:
        problems.append("no cryptographic-asset components: a CBOM listing no cryptography")
    # The schema checks shapes, not references: a `provides` naming an
    # algorithm the BOM does not contain is schema-valid and useless.
    refs = {c.get("bom-ref") for c in bom.get("components", [])}
    refs.add((bom.get("metadata", {}).get("component") or {}).get("bom-ref"))
    dangling = set()
    for d in bom.get("dependencies", []):
        dangling.update(r for r in [d.get("ref"), *d.get("dependsOn", []), *d.get("provides", [])]
                        if r not in refs)
    for c in assets:
        pp = c.get("cryptoProperties", {}).get("protocolProperties", {})
        dangling.update(r for r in pp.get("cryptoRefArray", []) if r not in refs)
        for cs in pp.get("cipherSuites", []):
            dangling.update(r for r in cs.get("algorithms", []) if r not in refs)
    if dangling:
        problems.append(f"references to no component: {', '.join(sorted(map(str, dangling)))}")
    try:
        from cyclonedx.schema import SchemaVersion
        from cyclonedx.validation.json import JsonStrictValidator
    except ImportError:
        problems.append("cyclonedx-python-lib[json-validation] is not installed; schema not checked")
        return problems
    err = JsonStrictValidator(SchemaVersion.V1_6).validate_str(text)
    if err is not None:
        # The validator's message embeds the whole sub-schema; the first line
        # says what is wrong and the last says where.
        lines = [ln for ln in str(err).splitlines() if ln.strip()]
        where = next((ln for ln in reversed(lines) if ln.startswith("On instance")), "")
        problems.append(f"CycloneDX {SPEC} schema: {lines[0] if lines else err} {where}".strip())
    return problems


# ---- command line -----------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("check", "generate"):
        s = sub.add_parser(name)
        s.add_argument("--metadata", type=Path, help="cargo metadata JSON (default: run cargo metadata)")
        s.add_argument("--policy", type=Path, default=POLICY)
        if name == "generate":
            s.add_argument("--out", type=Path, required=True)
            s.add_argument("--version", help="release version (default: the root package's)")
            s.add_argument("--timestamp", help="ISO-8601 UTC (default: SOURCE_DATE_EPOCH or now)")
    v = sub.add_parser("validate")
    v.add_argument("cbom", type=Path)
    args = ap.parse_args(argv)
    if args.cmd == "validate":
        problems = validate(args.cbom)
        for p in problems:
            print(f"::error::{p}")
        if not problems:
            print(f"{args.cbom} is valid CycloneDX {SPEC}")
        return 1 if problems else 0
    try:
        policy = load_policy(args.policy)
        meta = json.loads(args.metadata.read_text()) if args.metadata else cargo_metadata()
        graph = Graph(meta)
    except (UsageError, OSError, ValueError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 2

    if args.cmd == "check":
        errors, warnings = check(graph, policy)
        for w in warnings:
            print(f"warning: {w}")
        for e in errors:
            print(f"::error::{e}")
        if errors:
            print(f"\n{len(errors)} cryptographic-policy violation(s); policy is in crypto-policy.toml")
            return 1
        names = graph.by_name(graph.shipped)
        present = sorted(lib["crate"] for lib in policy.get("library", []) if lib["crate"] in names)
        print(f"cryptographic policy holds: no disallowed crate shipped; rustls on aws-lc-rs; "
              f"{len(present)} cryptographic crates described ({', '.join(present)})")
        return 0

    bom = build_cbom(graph, policy, args.version, args.timestamp)
    args.out.write_text(json.dumps(bom, indent=2) + "\n")
    kinds = {}
    for c in bom["components"]:
        k = c.get("cryptoProperties", {}).get("assetType", c["type"])
        kinds[k] = kinds.get(k, 0) + 1
    print(f"wrote {args.out}: CycloneDX {SPEC}, " + ", ".join(f"{n} {k}" for k, n in sorted(kinds.items())))
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""The release verifier must fail for every reason a release can be unverifiable.

A verifier that passes when nothing was checked is worse than none. The cases
that matter: an installable asset with no attestation, the wrong signer or
commit (the policy is in the command, so the command is what is checked), a
release-gate predicate that is missing or says anything but "passed", a
tag that cannot be resolved, and an empty selection. A crate crates.io does not
have is reported, not failed: publish-crate.yml's own run is red for that.

Offline: `gh`, `curl` and crates.io are replaced by fakes.
Run: python3 scripts/test_verify_release.py
"""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import verify_release as v  # noqa: E402

COMMIT = "fb00fac1f92d0208e2166dcdbfdef804758d82fb"
ASSETS = [
    "samyama-v1.19.0-x86_64-unknown-linux-gnu.tar.gz",
    "samyama-v1.19.0-x86_64-unknown-linux-gnu.tar.gz.sha256",
    "samyama_1.19.0-1_amd64.deb", "samyama_1.19.0-1_amd64.deb.sha256",
    "samyama-1.19.0-1.x86_64.rpm", "samyama-1.19.0-1.x86_64.rpm.sha256",
    "sbom-source.spdx.json",
    "cbom.cyclonedx.json",
]


def gate(commit=COMMIT, status="pass", ci="success") -> dict:
    """A release-gate predicate as release_gate_predicate.py writes one."""
    return {"release": {"repository": v.REPO, "version": "1.19.0", "commit": commit},
            "regression": {"verdict": {"status": status}, "result": "pass" if status == "pass" else status},
            "ci": {"check": "ci-ok", "conclusion": ci}}


def attestations(*predicates) -> str:
    """`gh attestation verify --format json` output carrying these predicates."""
    return json.dumps([{"verificationResult": {"statement": {"predicate": p}}} for p in predicates])


class Fake:
    """Answers the commands verify_release.py runs; records every one."""

    def __init__(self, failing: set[str] = frozenset(), tag_ok: bool = True, gates=None):
        self.failing, self.tag_ok, self.calls = failing, tag_ok, []
        self.gates = [gate()] if gates is None else gates

    def __call__(self, cmd: list[str]) -> tuple[int, str]:
        self.calls.append(cmd)
        if cmd[:2] == ["gh", "api"]:
            return (0, COMMIT) if self.tag_ok else (1, "HTTP 404: Not Found")
        if cmd[:3] == ["gh", "release", "view"]:
            return 0, "\n".join(ASSETS)
        if cmd[:3] == ["gh", "release", "download"] or cmd[0] == "curl":
            return 0, ""
        if cmd[:3] == ["gh", "attestation", "verify"]:
            name = Path(cmd[3]).name if not cmd[3].startswith("oci://") else cmd[3]
            if any(f in name for f in self.failing):
                return 1, "Loading...\nError: HTTP 404: Not Found (https://api.github.com/...)"
            if cmd[cmd.index("--predicate-type") + 1] == v.RELEASE_GATE:
                return 0, attestations(*self.gates)
            return 0, "[]"
        raise AssertionError(f"unexpected command {cmd}")

    def verified(self) -> list[str]:
        return [c[3] for c in self.calls if c[:3] == ["gh", "attestation", "verify"]]


def all_published(name: str, version: str) -> bool:
    return True


def docs_all_built(name: str, version: str) -> bool:
    return True


def main_rc(argv: list[str], fake: Fake, published=all_published, summary: Path | None = None,
            docs=docs_all_built) -> int:
    extra = ["--summary", str(summary)] if summary else []
    return v.main(["--version", "1.19.0", *argv, *extra], runner=fake, published=published, docs=docs)


def test_only_installable_assets_are_subjects():
    got = v.installable_assets(ASSETS)
    assert got == sorted(["samyama-v1.19.0-x86_64-unknown-linux-gnu.tar.gz",
                          "samyama_1.19.0-1_amd64.deb", "samyama-1.19.0-1.x86_64.rpm"]), got


def test_crate_list_is_read_from_publish_crate_yml():
    yml = (HERE.parent / ".github/workflows/publish-crate.yml").read_text()
    got = v.crate_names(yml)
    assert got[0] == "samyama-gpu" and "samyama" in got and got[-1] == "samyama-cli", got
    assert len(got) == 7, got


def test_command_carries_the_whole_policy():
    ch = v.Check("image", "oci://x:1", "x", "publish-docker.yml")
    cmd = v.verify_command(ch, COMMIT)
    s = " ".join(cmd)
    for want in ("--repo samyama-ai/samyama-graph",
                 "--signer-workflow samyama-ai/samyama-graph/.github/workflows/publish-docker.yml",
                 f"--source-digest {COMMIT}", "--predicate-type https://slsa.dev/provenance/v1",
                 "--deny-self-hosted-runners"):
        assert want in s, (want, s)
    # The ref differs by workflow (refs/heads/main vs refs/tags/v*); pinning it
    # would reject good tag-release.yml attestations.
    assert "--source-ref" not in cmd


def test_everything_verified_exits_zero_and_writes_the_summary():
    fake = Fake()
    with tempfile.TemporaryDirectory() as td:
        summary = Path(td) / "summary.md"
        assert main_rc([], fake, summary=summary) == 0
        text = summary.read_text()
    assert "0 failed" in text and "✅" in text, text
    subjects = fake.verified()
    # 3 installable x (provenance + release gate) + source SBOM + CBOM
    # + image provenance + image SBOM + 7 crates
    assert len(subjects) == 17, subjects
    assert not any(s.endswith(".sha256") for s in subjects), subjects


def test_one_unattested_asset_fails_the_run():
    assert main_rc(["--only", "release"], Fake(failing={".deb"})) == 1


def test_404_reads_as_no_attestation():
    ch = v.Check("release", "/tmp/a.deb", "a.deb", "tag-release.yml")
    r = v.verify_subject(ch, COMMIT, Fake(failing={".deb"}))
    assert r.status == "failed" and "no attestation" in r.detail, r


def test_unpublished_crate_is_reported_not_failed():
    missing = {"samyama", "samyama-cli"}
    fake = Fake()
    with tempfile.TemporaryDirectory() as td:
        summary = Path(td) / "s.md"
        rc = main_rc(["--only", "crates"], fake, published=lambda n, ver: n not in missing, summary=summary)
        text = summary.read_text()
    assert rc == 0, rc
    assert "2 not published" in text, text
    assert len(fake.verified()) == 5, fake.verified()


def test_unpublished_crate_does_not_hide_a_failed_one():
    rc = main_rc(["--only", "crates"], Fake(failing={"samyama-gpu"}),
                 published=lambda n, ver: n != "samyama-cli")
    assert rc == 1, rc


def test_docs_rs_failing_to_build_a_crate_fails_the_run():
    # #1757: samyama, samyama-cli and samyama-sdk published, attested, and with
    # no docs page, because docs.rs could not compile RocksDB. That is a release
    # a user cannot read the API of, so it is a red row, not a note.
    with tempfile.TemporaryDirectory() as td:
        summary = Path(td) / "s.md"
        rc = main_rc(["--only", "crates"], Fake(), summary=summary,
                     docs=lambda n, ver: n not in {"samyama", "samyama-sdk"})
        text = summary.read_text()
    assert rc == 1, rc
    assert "docs.rs samyama 1.19.0" in text and "could not build the docs" in text, text
    assert "2 failed" in text, text


def test_docs_not_built_yet_is_reported_not_failed():
    # Right after a publish docs.rs has usually not built yet; that is a wait,
    # not a failure, and the weekly run sees the outcome.
    with tempfile.TemporaryDirectory() as td:
        summary = Path(td) / "s.md"
        rc = main_rc(["--only", "crates"], Fake(), summary=summary, docs=lambda n, ver: None)
        text = summary.read_text()
    assert rc == 0, rc
    assert "has not built the docs yet" in text, text


def test_docs_rs_is_not_asked_about_an_unpublished_crate():
    asked = []
    main_rc(["--only", "crates"], Fake(), published=lambda n, ver: n != "samyama-cli",
            docs=lambda n, ver: asked.append(n) or True)
    assert "samyama-cli" not in asked and "samyama" in asked, asked


def test_only_image_touches_nothing_else():
    fake = Fake()
    assert main_rc(["--only", "image"], fake) == 0
    assert not any(c[:3] == ["gh", "release", "view"] or c[0] == "curl" for c in fake.calls), fake.calls
    assert len(fake.verified()) == 2


def test_unresolvable_tag_fails():
    assert main_rc([], Fake(tag_ok=False)) == 1


def test_every_crate_unpublished_is_reported_not_failed():
    # A release whose crates all failed to publish: publish-crate.yml is the red
    # run; this one reports seven "not published" rows rather than a second red.
    fake = Fake()
    assert main_rc(["--only", "crates"], fake, published=lambda n, ver: False) == 0
    assert fake.verified() == []


def test_a_release_with_nothing_installable_fails():
    # Nothing to check is not the same as everything checked.
    global ASSETS
    saved, ASSETS = ASSETS, ["notes.txt"]
    try:
        assert main_rc(["--only", "release"], Fake()) == 1
    finally:
        ASSETS = saved


def test_every_installable_asset_needs_the_release_gate():
    fake = Fake()
    assert main_rc(["--only", "release"], fake) == 0
    gated = [c[3] for c in fake.calls
             if c[:3] == ["gh", "attestation", "verify"] and v.RELEASE_GATE in c]
    assert sorted(Path(g).name for g in gated) == v.installable_assets(ASSETS), gated


def test_a_release_without_the_gate_attestation_fails():
    # Every release before #2513: provenance yes, release gate no.
    class NoGate(Fake):
        def __call__(self, cmd):
            if cmd[:3] == ["gh", "attestation", "verify"] and v.RELEASE_GATE in cmd:
                self.calls.append(cmd)
                return 1, "Error: HTTP 404: Not Found"
            return super().__call__(cmd)
    assert main_rc(["--only", "release"], NoGate()) == 1


def test_a_signed_gate_is_judged_by_what_it_says():
    ch = v.Check("release", "/tmp/a.deb", "a.deb", "tag-release.yml", v.RELEASE_GATE)
    for bad, why in ((gate(commit="e" * 40), "for commit eeeeeeeeeeee"),
                     (gate(status="fail"), "CH-REGRESS 'fail'"),
                     (gate(ci="failure"), "ci-ok 'failure'"),
                     ({"release": {"commit": COMMIT}}, "malformed")):
        r = v.verify_subject(ch, COMMIT, Fake(gates=[bad]))
        assert r.status == "failed" and why in r.detail, (why, r)
    r = v.verify_subject(ch, COMMIT, Fake(gates=[]))
    assert r.status == "failed" and "no attestation returned" in r.detail, r
    # A rerun can leave two; one that vouches for this commit is enough.
    assert v.verify_subject(ch, COMMIT, Fake(gates=[gate(ci="failure"), gate()])).status == "verified"


def test_unreadable_verify_output_fails():
    class Garbage(Fake):
        def __call__(self, cmd):
            return (0, "not json") if v.RELEASE_GATE in cmd else super().__call__(cmd)
    ch = v.Check("release", "/tmp/a.deb", "a.deb", "tag-release.yml", v.RELEASE_GATE)
    assert v.verify_subject(ch, COMMIT, Garbage()).status == "failed"


def test_the_cbom_is_verified_as_cyclonedx():
    fake = Fake()
    assert main_rc(["--only", "release"], fake) == 0
    cbom = [c for c in fake.calls if c[:3] == ["gh", "attestation", "verify"] and c[3].endswith(v.CBOM)]
    assert len(cbom) == 1, cbom
    assert cbom[0][cbom[0].index("--predicate-type") + 1] == v.CYCLONEDX, cbom
    assert "tag-release.yml" in " ".join(cbom[0]), cbom


def test_an_unattested_cbom_fails_the_run():
    assert main_rc(["--only", "release"], Fake(failing={"cbom"})) == 1


def test_a_release_before_the_cbom_still_verifies():
    global ASSETS
    saved, ASSETS = ASSETS, [a for a in ASSETS if a != v.CBOM]
    try:
        fake = Fake()
        assert main_rc(["--only", "release"], fake) == 0
        assert not any(c[3].endswith(v.CBOM) for c in fake.calls if c[:3] == ["gh", "attestation", "verify"])
    finally:
        ASSETS = saved


def test_bad_version_is_usage_error():
    assert v.main(["--version", "v1.19.0"], runner=Fake(), published=all_published) == 2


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

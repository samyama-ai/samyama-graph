# Supply chain: verifying what you downloaded

**Verified against:** the release workflows after #2198. Releases before that carry attestations on the Docker image and the source SBOM only; see [Which releases](#which-releases).

Every file a release publishes is built by a GitHub Actions workflow in this repository and carries a signed [in-toto](https://in-toto.io/) attestation: an [SLSA v1 build provenance](https://slsa.dev/spec/v1.0/provenance) statement naming the repository, the workflow, the commit and the runner that produced it, signed through [Sigstore](https://www.sigstore.dev/) with the workflow's own short-lived identity. There is no long-lived signing key to steal or rotate.

A signature proves *who* built a file. Whether you accept it is a policy: the four checks below. `scripts/verify_release.py` applies the same policy to a whole release, and `.github/workflows/verify-release.yml` runs it after every publish and weekly.

## What is attested

| Artifact | Where | Signer workflow | Attestations |
|---|---|---|---|
| Server tarballs (`samyama-vX.Y.Z-<target>.tar.gz`): `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, and from the release after #2200 `aarch64-apple-darwin` and `x86_64-apple-darwin` (macOS 13 and newer) | GitHub Release | `tag-release.yml` | build provenance, [release gate](#what-the-release-passed) |
| `.deb` and `.rpm` packages | GitHub Release | `tag-release.yml` | build provenance, [release gate](#what-the-release-passed) |
| Source SBOM (`sbom-source.spdx.json`) | GitHub Release | `tag-release.yml` | SPDX SBOM |
| Cryptography BOM (`cbom.cyclonedx.json`) | GitHub Release | `tag-release.yml` | CycloneDX 1.6 BOM ([CBOM](#the-cryptography-inside-cbom)) |
| Docker image `ghcr.io/samyama-ai/samyama-graph` | GHCR | `publish-docker.yml` | build provenance, SPDX SBOM |
| Rust crates (`samyama`, `samyama-sdk`, …) | crates.io | `publish-crate.yml` | build provenance |
| Python package `samyama` | PyPI | `publish-pypi.yml` | PEP 740 provenance, stored on PyPI |
| TypeScript SDK `samyama-sdk` | npm | `publish-npm.yml` | npm provenance, stored on npm |

The ECR Public mirror of the image carries no attestations: they are stripped when the image is copied (see `publish-docker.yml`). Verify the GHCR image; its digest is the same.

## Verifying a file

You need the [GitHub CLI](https://cli.github.com/) (`gh`), recent enough to have `gh attestation verify --source-digest`. Resolve the commit the release tag names once:

```bash
V=1.20.0
COMMIT=$(gh api repos/samyama-ai/samyama-graph/commits/v$V --jq .sha)
```

A tarball, `.deb` or `.rpm`:

```bash
gh attestation verify samyama-v$V-x86_64-unknown-linux-gnu.tar.gz \
  --repo samyama-ai/samyama-graph \
  --signer-workflow samyama-ai/samyama-graph/.github/workflows/tag-release.yml \
  --source-digest "$COMMIT" \
  --deny-self-hosted-runners
```

The Docker image (by tag or, better, by the digest you run):

```bash
gh attestation verify oci://ghcr.io/samyama-ai/samyama-graph:$V \
  --repo samyama-ai/samyama-graph \
  --signer-workflow samyama-ai/samyama-graph/.github/workflows/publish-docker.yml \
  --source-digest "$COMMIT" \
  --deny-self-hosted-runners
```

A crate: cargo keeps the exact file it downloaded, so verify that one.

```bash
gh attestation verify ~/.cargo/registry/cache/index.crates.io-*/samyama-$V.crate \
  --repo samyama-ai/samyama-graph \
  --signer-workflow samyama-ai/samyama-graph/.github/workflows/publish-crate.yml \
  --source-digest "$COMMIT" \
  --deny-self-hosted-runners
```

Add `--predicate-type https://spdx.dev/Document/v2.3` to check an SBOM attestation instead of the build provenance, or `--predicate-type https://cyclonedx.org/bom` for the CBOM (`cbom.cyclonedx.json`).

### What the release passed

Build provenance says which workflow built a file from which commit, not that the commit passed anything. Before `tag-release.yml` cuts a tag it requires two things, and it signs a record of both over the tarballs, `.deb` and `.rpm`, under its own predicate type, `https://samyama.ai/attestations/release-gate/v1` (#2513):

- **`regression`:** the CH-REGRESS verdict (`RELEASE-GATE.json`) that `scripts/check_release_gate.py --commit <sha>` accepted, and the `release-gate` branch commit it was read from. That branch moves on with every nightly; the attestation keeps the verdict that let this release out.
- **`ci`:** the pull request whose merge produced the release commit, and the `ci-ok` check run on its head: the check branch protection on `main` requires.

If either is missing or not passing, the tag is not cut, so a release that has this attestation passed both. Releases cut before #2513, v1.20.0 included, do not carry it. To check it and read it:

```bash
gh attestation verify samyama-v$V-x86_64-unknown-linux-gnu.tar.gz \
  --repo samyama-ai/samyama-graph \
  --signer-workflow samyama-ai/samyama-graph/.github/workflows/tag-release.yml \
  --source-digest "$COMMIT" \
  --deny-self-hosted-runners \
  --predicate-type https://samyama.ai/attestations/release-gate/v1 \
  --format json --jq '.[].verificationResult.statement.predicate'
```

The signature proves `tag-release.yml` wrote the record; what the record says is a separate check. `scripts/verify_release.py` does both: the predicate must name this commit, a `pass` verdict and a `success` `ci-ok`.

### The policy, and why it pins the commit and not the tag

| Check | Flag | What it rules out |
|---|---|---|
| The file's digest has an attestation | (always) | a file swapped after the build, or never built by CI |
| Signed by this repository's release workflow | `--signer-workflow` | a valid signature from the wrong identity: another repository, or another workflow here |
| Built from the commit the tag names | `--source-digest` | a build from a fork, a branch or an unreviewed commit |
| Built on a GitHub-hosted runner | `--deny-self-hosted-runners` | a build on a machine nobody can vouch for |

Do not pin `--source-ref`. `tag-release.yml` runs on the push to `main` that cuts the tag, so its attestations name `refs/heads/main`; the publish workflows run on the tag and name `refs/tags/vX.Y.Z`. Both name the same commit, and the commit is the claim that matters.

### PyPI and npm

These registries store their own provenance, and their own tools check it: PyPI shows it on each file's page and the [`pypi-attestations`](https://pypi.org/project/pypi-attestations/) tool verifies it; for npm, `npm audit signatures` in a project that depends on `samyama-sdk` checks registry signatures and provenance.

## Verifying a whole release

```bash
python3 scripts/verify_release.py --version 1.20.0             # everything
python3 scripts/verify_release.py --version 1.20.0 --only image # release | image | crates
```

For the tarballs, `.deb` and `.rpm` it checks the build provenance and the [release gate](#what-the-release-passed); the source SBOM and, on releases that have one, the CBOM are checked as SBOM attestations. It reports each artifact as verified, failed (with the reason) or not published (a crate crates.io does not have at that version), and exits 1 if anything failed. A release cut before #2513, such as v1.20.0, fails the release-gate checks: it carries no such attestation, and the script does not exempt it. `verify-release.yml` runs it as the last job of `tag-release.yml`, `publish-docker.yml` and `publish-crate.yml`, every Monday against the latest release, and on demand. After `tag-release.yml` it also reports what changed in the dependencies since the previous release (`scripts/sbom_diff.py`).

## The dependency list inside the binary

Release binaries are built with [`cargo-auditable`](https://github.com/rust-secure-code/cargo-auditable), which embeds the crate list in a `.dep-v0` section. A scanner reads it from the binary alone, without the repository's `Cargo.lock`:

```bash
syft scan file:/usr/local/bin/samyama       # or: trivy rootfs, rust-audit-info
```

## The cryptography inside (CBOM)

From the first release that includes #2459, each GitHub Release carries `cbom.cyclonedx.json`: an [OWASP CycloneDX 1.6](https://cyclonedx.org/capabilities/cbom/) Cryptography Bill of Materials, for post-quantum readiness reviews (NIST IR 8547, CNSA 2.0). It lists

- each crate that implements cryptography, at the version `Cargo.lock` pins, with the Cargo features it is built with (`rustls` on `aws-lc-rs`, `aws-lc-rs`, `rustls-webpki`, `ring`, `chacha20poly1305`, `sha2`, `argon2`, and the crates inside them) and what the engine uses it for;
- the algorithms each provides (`provides` in `dependencies`), with OID, classical security bits and NIST quantum security category: `X25519MLKEM768` (hybrid ML-KEM-768, category 3) for TLS 1.3 key exchange, ChaCha20-Poly1305 for snapshot encryption at rest, SHA-256, Argon2id for stored passwords, Ed25519 for agent capability grants, and the AES-GCM, ECDHE, ECDSA and RSA (2048 bits and up, certificate verification only) that TLS negotiates;
- TLS 1.3 and 1.2 as protocol assets, with their cipher suites and key-exchange groups.

`X25519MLKEM768` carries a `samyama:tls-group-order` property. rustls is built without its `prefer-post-quantum` feature, so the group is offered after X25519, P-256 and P-384. The HTTPS listener follows the client's preference, so a client that prefers the hybrid group (current browsers do) gets it; outbound HTTPS offers X25519 first.

What each crate provides is written once in `crypto-policy.toml`; which crates ship, and at what version, is read from `Cargo.lock` through `cargo metadata` on every run (`scripts/cbom.py generate`). "Ships" means reachable from a workspace member through normal or build dependencies, on any platform; dev-dependencies are left out.

### The cryptography gate

The `supply-chain` job in `ci.yml` runs `scripts/cbom.py check` on every pull request and fails it when the shipped graph

- contains MD5 (`md-5`, `md5`), SHA-1 (`sha1`, `sha-1`, `sha1_smol`), software RSA (`rsa`, which accepts RSA-1024), DES, RC4 or MD4, unless `crypto-policy.toml` has a `[[waiver]]` naming the crate, why, and what removes it. A waiver for a crate that no longer ships fails too;
- builds `rustls` or `rustls-webpki` without the `aws-lc-rs` provider, or with `ring` as provider (no ML-KEM);
- contains a cryptographic crate (`[watch]`) that no `[[library]]` describes, which would leave it out of the CBOM.

The same job generates the CBOM and validates it against the CycloneDX 1.6 JSON schema, and keeps it as the `cbom` artifact of the run. `tag-release.yml` runs the check again before generating, validating, attesting and attaching the release CBOM.

## The workflows that do the signing

An attestation proves "this workflow ran". That is only as strong as what the workflow runs, so every action in `.github/workflows/` is pinned to a full commit SHA, CI fails a pull request that adds an unpinned one or a SHA that is not in the action's repository (`workflow-audit (zizmor)` in `ci.yml`), and Dependabot proposes pin updates weekly, for releases at least seven days old. The remaining workflow findings zizmor reports are tracked in #2482.

## What this does not tell you

Provenance says a file came from this source through this process. It does not say the source is free of bugs or vulnerabilities, and a maintainer who merges malicious code still gets valid provenance for it. Review, `cargo-deny` (advisories, licences, sources) and the CI gates are what speak to the code itself.

## Which releases

| Release | Attested |
|---|---|
| The first release that includes #2459, and later | everything in [What is attested](#what-is-attested) |
| The first release that includes #2513 | everything except the CBOM |
| v1.20.0, the first release that includes #2198 | everything except the release gate. `samyama-gpu`, `samyama-graph-algorithms` and `samyama-optimization` are on crates.io with provenance; `samyama`, `samyama-convert`, `samyama-sdk` and `samyama-cli` are not published at 1.20.0 |
| v1.9.0 – v1.18.0 | the Docker image (provenance and SBOM) and the source SBOM. Tarballs, packages and crates: none. PyPI and npm: whatever the registry shows for that version |
| v1.8.0 and earlier | nothing |

Measured 2026-12-04 with `gh attestation verify` against every release from v1.7.1 to v1.18.0, and 2026-12-15 against v1.20.0 with `scripts/verify_release.py`.

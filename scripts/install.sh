#!/bin/sh
# Install the Samyama server from a GitHub Release, without sudo (#2200).
#
#   curl -fsSL https://raw.githubusercontent.com/samyama-ai/samyama-graph/main/scripts/install.sh | sh
#
# Picks the tarball for this machine (Linux or macOS, x86_64 or arm64), checks it
# against the release's .sha256 before unpacking anything, and puts `samyama` in
# ~/.local/bin. Nothing is written outside that directory and a temporary one.
#
# Environment:
#   SAMYAMA_VERSION       a release, e.g. 1.21.0 (default: the latest)
#   SAMYAMA_INSTALL_DIR   where the binary goes (default: ~/.local/bin)
#   SAMYAMA_DOWNLOAD_URL  base URL of the release's files, for a mirror or a local
#                         copy (default: the GitHub Release of SAMYAMA_VERSION)
#
# The tarball and the .sha256 come from the same place, so a matching digest
# proves the download is intact, not who built it. For that, check the release's
# signed build provenance (docs/SUPPLY-CHAIN.md):
#   gh attestation verify samyama-vX.Y.Z-<target>.tar.gz --repo samyama-ai/samyama-graph
set -eu

REPO=samyama-ai/samyama-graph

say() { printf 'samyama-install: %s\n' "$*" >&2; }
fail() { say "error: $*"; exit 1; }

# fetch URL FILE: curl, else wget. A file:// URL works with curl only.
fetch() {
    if command -v curl >/dev/null 2>&1; then
        curl -fsSL --retry 3 -o "$2" "$1"
    elif command -v wget >/dev/null 2>&1; then
        wget -q -O "$2" "$1"
    else
        fail "needs curl or wget"
    fi
}

sha256_of() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{ print $1 }'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | awk '{ print $1 }'
    else
        fail "needs sha256sum or shasum to check the download"
    fi
}

# --- which build ------------------------------------------------------------
case "$(uname -s)" in
    Linux) os=unknown-linux-gnu ;;
    Darwin) os=apple-darwin ;;
    *) fail "no prebuilt server for $(uname -s); build from source: cargo install samyama" ;;
esac
case "$(uname -m)" in
    x86_64 | amd64) arch=x86_64 ;;
    arm64 | aarch64) arch=aarch64 ;;
    *) fail "no prebuilt server for $(uname -m); build from source: cargo install samyama" ;;
esac
# A shell under Rosetta reports x86_64 on an Apple Silicon Mac; the native build
# is the one to install there.
if [ "$os" = apple-darwin ] && [ "$arch" = x86_64 ] &&
    [ "$(sysctl -n sysctl.proc_translated 2>/dev/null || echo 0)" = 1 ]; then
    arch=aarch64
fi
target="$arch-$os"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT INT TERM

# --- which release ----------------------------------------------------------
version=${SAMYAMA_VERSION:-}
if [ -z "$version" ]; then
    fetch "https://api.github.com/repos/$REPO/releases/latest" "$tmp/latest.json" ||
        fail "could not ask GitHub for the latest release; set SAMYAMA_VERSION"
    version=$(sed -n 's/.*"tag_name": *"v\{0,1\}\([^"]*\)".*/\1/p' "$tmp/latest.json" | head -n 1)
    [ -n "$version" ] || fail "could not read the latest release's version; set SAMYAMA_VERSION"
fi
version=${version#v}

name="samyama-v$version-$target"
base=${SAMYAMA_DOWNLOAD_URL:-https://github.com/$REPO/releases/download/v$version}
say "installing samyama v$version for $target"

# --- download and check -----------------------------------------------------
fetch "$base/$name.tar.gz" "$tmp/$name.tar.gz" ||
    fail "v$version has no build for $target (see https://github.com/$REPO/releases). macOS builds start with the release after #2200."
fetch "$base/$name.tar.gz.sha256" "$tmp/$name.tar.gz.sha256" ||
    fail "v$version has no checksum for $name.tar.gz; not installing an unchecked download"

want=$(awk '{ print $1; exit }' "$tmp/$name.tar.gz.sha256")
got=$(sha256_of "$tmp/$name.tar.gz")
[ -n "$want" ] && [ "$want" = "$got" ] ||
    fail "checksum mismatch for $name.tar.gz (expected ${want:-nothing}, got $got); nothing installed"

tar -xzf "$tmp/$name.tar.gz" -C "$tmp"
[ -f "$tmp/$name/samyama" ] || fail "$name.tar.gz holds no $name/samyama"

# --- install ----------------------------------------------------------------
dir=${SAMYAMA_INSTALL_DIR:-$HOME/.local/bin}
mkdir -p "$dir"
# Copied beside the old one and renamed over it, so a server already running
# from $dir keeps its own file and the new one appears whole.
cp "$tmp/$name/samyama" "$dir/.samyama.new"
chmod 755 "$dir/.samyama.new"

# It has to start on this machine before it replaces anything, or a working
# install would be swapped for a file: a subcommand that exits at once with 0
# and touches nothing (it prints a fresh key, discarded here).
if ! "$dir/.samyama.new" snapshot-key >/dev/null 2>&1; then
    rm -f "$dir/.samyama.new"
    fail "the v$version build does not run on this machine; nothing installed"
fi
mv -f "$dir/.samyama.new" "$dir/samyama"

say "installed $dir/samyama (v$version)"
case ":$PATH:" in
    *":$dir:"*) ;;
    *) say "$dir is not on your PATH; add it with:  export PATH=\"$dir:\$PATH\"" ;;
esac
say "start it with:  samyama   (HTTP on http://127.0.0.1:8080)"

#!/bin/sh
# Builds target/release/samyama on macOS for the release tarballs (#2200): the
# macOS counterpart of build-portable.sh, for aarch64-apple-darwin and
# x86_64-apple-darwin, on the runner's own architecture.
#
# The checks are the same three ideas as the Linux build's:
#   - it runs on older systems: built with MACOSX_DEPLOYMENT_TARGET, and the
#     binary's minimum macOS (LC_BUILD_VERSION minos) must be no newer than
#     MACOS_MIN, the way the Linux binary must need no newer glibc than 2.34;
#   - it needs nothing a fresh Mac lacks: every library it links is under
#     /usr/lib or /System/Library, never Homebrew's /usr/local or /opt/homebrew;
#   - scanners can inventory it: built with cargo-auditable (#2198), which
#     embeds the crate list in a .dep-v0 section (segment __DATA on Mach-O).
#
# CARGO_AUDITABLE_VERSION is the one build-portable.sh and the Dockerfile use;
# change all three together.
#
#   ops/packaging/build-macos.sh
set -eu
MACOS_MIN=${MACOS_MIN:-13.0}
CARGO_AUDITABLE_VERSION=0.7.8
cd "$(dirname "$0")/../.."
BIN=${CARGO_TARGET_DIR:-target}/release/samyama

if [ "$(uname -s)" != Darwin ]; then
    echo "error: build-macos.sh builds on macOS; use build-portable.sh on Linux" >&2
    exit 1
fi

if ! cargo auditable --version 2>/dev/null | grep -q "$CARGO_AUDITABLE_VERSION"; then
    cargo install cargo-auditable --locked --version "$CARGO_AUDITABLE_VERSION" -q
fi
MACOSX_DEPLOYMENT_TARGET=$MACOS_MIN cargo auditable build --release --bin samyama

# A minimum of 10.14 and newer is LC_BUILD_VERSION's `minos`; an older one is
# LC_VERSION_MIN_MACOSX's `version`. Read whichever the linker wrote.
minos=$(otool -l "$BIN" | awk '
    $1 == "cmd" { f = ($2 == "LC_BUILD_VERSION" || $2 == "LC_VERSION_MIN_MACOSX") }
    f && ($1 == "minos" || $1 == "version") { print $2; exit }')
echo "$BIN runs on macOS $minos and newer (at most $MACOS_MIN allowed)"
if [ -z "$minos" ] || [ "$(printf '%s\n%s\n' "$minos" "$MACOS_MIN" | sort -V | tail -1)" != "$MACOS_MIN" ]; then
    echo "error: needs macOS ${minos:-unknown}, newer than $MACOS_MIN" >&2
    exit 1
fi

# otool -L prints the binary itself first, then one library per line.
foreign=$(otool -L "$BIN" | tail -n +2 | awk '{ print $1 }' | grep -v -e '^/usr/lib/' -e '^/System/Library/' || true)
if [ -n "$foreign" ]; then
    echo "error: links libraries a fresh Mac does not have:" >&2
    echo "$foreign" >&2
    exit 1
fi
echo "$BIN links only system libraries"

# The section is what the rest of the chain reads; a build that silently fell
# back to plain `cargo build` would ship a binary scanners cannot inventory.
if ! otool -l "$BIN" | grep -A1 'sectname .dep-v0' | grep -q 'segname __DATA'; then
    echo "error: $BIN carries no .dep-v0 section; was it built with cargo-auditable?" >&2
    exit 1
fi
echo "$BIN carries its crate list (.dep-v0)"

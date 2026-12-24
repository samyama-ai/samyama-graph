#!/usr/bin/env bash
# Builds the browser page (HW-14, #1692) into a directory any static web server
# can serve: the page, the engine, a 10,000-edge sample graph, and the native
# engine's answers, which the tests compare with.
#
#   crates/samyama-wasm/build.sh <directory>
#
# Needs the wasm32-unknown-unknown target, and wasm-bindgen at the version
# Cargo.lock names.
set -euo pipefail
[ $# -eq 1 ] || { sed -n '2,10p' "$0"; exit 2; }
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$1"
out=$(cd "$1" && pwd)
cd "$here/../.."
target=${CARGO_TARGET_DIR:-target}

cargo run -p samyama-wasm --example fixture -- "$out"
cargo build -p samyama-wasm --lib --target wasm32-unknown-unknown --profile browser
wasm-bindgen "$target/wasm32-unknown-unknown/browser/samyama_wasm.wasm" --target web --out-dir "$out"
cp "$here"/web/* "$out/"
echo "Built. To open it: python3 -m http.server --bind 127.0.0.1 -d $out"

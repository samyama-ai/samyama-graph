#!/usr/bin/env bash
# Print the official CEC2017 code's values at the points the Rust port is
# tested on (OPT-01, #1620). See scripts/cec2017_reference.c.
#
#   python3 scripts/fetch_cec2017_data.py --with-reference-code
#   scripts/cec2017_reference.sh > crates/samyama-optimization/tests/fixtures/cec2017_reference.txt
#
# Compiled with -ffp-contract=off so the compiler cannot fuse a multiply and an
# add that the Rust port computes as two roundings.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
code="${root}/data/cec/cec2017-reference/cec17_test_func.cpp"
data="${root}/data/cec/cec2017"
[[ -f "${code}" ]] || { echo "no ${code}; run scripts/fetch_cec2017_data.py --with-reference-code" >&2; exit 1; }
work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT
mkdir -p "${work}/shim"
# The official file includes <malloc.h>, which macOS does not have.
printf '#include <stdlib.h>\n' > "${work}/shim/malloc.h"
"${CXX:-c++}" -O2 -ffp-contract=off -w -I"${work}/shim" \
  -x c++ "${root}/scripts/cec2017_reference.c" -x c++ "${code}" -o "${work}/reference"
ln -s "${data}" "${work}/input_data"
cd "${work}" && ./reference

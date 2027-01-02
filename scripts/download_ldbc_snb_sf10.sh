#!/usr/bin/env bash
#
# Download the LDBC SNB Interactive v1 SF10 extract (CsvBasic, LongDateFormatter)
# for the PERF-15 time-to-ready harness (#1662).
#
# Used by:
#   cargo bench --bench ldbc_benchmark -- --data-dir <dir> --time-to-ready
#
# Requirements (check before starting):
#   Disk:  the archive is 2,510,064,341 bytes (2.5 GB, Content-Length checked
#          2026-12-30). The extracted CSVs are much larger than the archive;
#          the script refuses to start with less than 25 GB free in the target
#          filesystem, which covers archive and extract together.
#   Tools: curl, and zstd + tar (or 7z) to extract.
#   RAM:   not needed to download. Loading SF10 holds about 30M nodes and
#          ~200M edges in memory; the SF10 load has not been measured on a
#          32 GB machine and is not expected to fit there. Run the harness on
#          a host with 64 GB or more and record peak RSS (`/usr/bin/time -v` on
#          Linux, `/usr/bin/time -l` on macOS) beside the result.
#
# Other scale factors use the same layout and the same server, so this script
# takes the scale as an option; the harness reports whichever scale it ran and
# only labels an SF10 run as the PERF-15 result.
#
# To generate the extract instead of downloading it, use the Interactive v1
# Hadoop datagen (https://github.com/ldbc/ldbc_snb_datagen_hadoop) with the
# CsvBasic serializer and LongDateFormatter; the Spark datagen
# (https://github.com/ldbc/ldbc_snb_datagen_spark) produces the newer BI
# layout, which the loader does not read.
#
# Usage:
#   ./scripts/download_ldbc_snb_sf10.sh                       # SF10 into data/ldbc-sf10
#   ./scripts/download_ldbc_snb_sf10.sh --data-dir /big/disk  # somewhere else
#   ./scripts/download_ldbc_snb_sf10.sh --scale 1             # another scale factor
#   ./scripts/download_ldbc_snb_sf10.sh --check               # URL and disk check only

set -euo pipefail

SCALE="10"
DATA_DIR=""
CHECK_ONLY=0
MIN_FREE_GB=25

while [ $# -gt 0 ]; do
    case "$1" in
        --scale) SCALE="${2:?--scale needs a value (0.1, 1, 3, 10, 30, 100)}"; shift 2 ;;
        --data-dir) DATA_DIR="${2:?--data-dir needs a path}"; shift 2 ;;
        --check) CHECK_ONLY=1; shift ;;
        -h|--help) sed -n '2,36p' "$0"; exit 0 ;;
        *) echo "unknown option: $1 (see --help)" >&2; exit 64 ;;
    esac
done

case "$SCALE" in
    0.1|0.3|1|3|10|30|100) ;;
    *) echo "unsupported scale factor: $SCALE" >&2; exit 64 ;;
esac
if [ "$SCALE" != "10" ]; then
    # Only the SF10 disk floor is worked out; scale it roughly for the others.
    case "$SCALE" in
        0.1|0.3) MIN_FREE_GB=1 ;;
        1|3) MIN_FREE_GB=8 ;;
        30) MIN_FREE_GB=75 ;;
        100) MIN_FREE_GB=250 ;;
    esac
fi

DATA_DIR="${DATA_DIR:-data/ldbc-sf${SCALE}}"
DATASET_NAME="social_network-sf${SCALE}-CsvBasic-LongDateFormatter"
ARCHIVE_URL="https://datasets.ldbcouncil.org/snb-interactive-v1/${DATASET_NAME}.tar.zst"
ARCHIVE_PATH="${DATA_DIR}/${DATASET_NAME}.tar.zst"
EXTRACT_DIR="${DATA_DIR}/${DATASET_NAME}"

echo "LDBC SNB Interactive SF${SCALE} (CsvBasic, LongDateFormatter)"
echo "  source: ${ARCHIVE_URL}"
echo "  target: ${EXTRACT_DIR}"

if ! command -v curl >/dev/null 2>&1; then
    echo "ERROR: curl not found" >&2
    exit 1
fi

# The server answers HEAD with the size; a 404 here means the URL scheme moved.
SIZE=$(curl -sIL --max-time 60 "${ARCHIVE_URL}" | tr -d '\r' \
    | awk 'tolower($1)=="content-length:" {n=$2} END {print n}')
if [ -z "${SIZE}" ]; then
    echo "ERROR: no Content-Length from ${ARCHIVE_URL}; is the URL still valid?" >&2
    exit 1
fi
echo "  archive: ${SIZE} bytes"

mkdir -p "${DATA_DIR}"
FREE_KB=$(df -Pk "${DATA_DIR}" | awk 'NR==2 {print $4}')
FREE_GB=$((FREE_KB / 1024 / 1024))
echo "  free in target filesystem: ${FREE_GB} GB (need ${MIN_FREE_GB} GB)"

if [ "${CHECK_ONLY}" = 1 ]; then
    [ "${FREE_GB}" -ge "${MIN_FREE_GB}" ] && echo "OK" || echo "NOT ENOUGH DISK"
    exit 0
fi

if [ -d "${EXTRACT_DIR}/static" ] && [ -d "${EXTRACT_DIR}/dynamic" ]; then
    echo "  [SKIP] already extracted at ${EXTRACT_DIR}"
else
    if [ "${FREE_GB}" -lt "${MIN_FREE_GB}" ]; then
        echo "ERROR: ${FREE_GB} GB free, need ${MIN_FREE_GB} GB" >&2
        exit 1
    fi
    curl --location --continue-at - --retry 5 --retry-delay 10 \
         --retry-connrefused --retry-all-errors \
         -o "${ARCHIVE_PATH}" "${ARCHIVE_URL}"
    echo "  extracting..."
    if command -v zstd >/dev/null 2>&1; then
        tar -x --use-compress-program=unzstd -f "${ARCHIVE_PATH}" -C "${DATA_DIR}"
    elif command -v 7z >/dev/null 2>&1; then
        ( cd "${DATA_DIR}" && 7z x -aoa "$(basename "${ARCHIVE_PATH}")" -so | 7z x -aoa -si -ttar -o. )
    else
        echo "ERROR: need zstd (with tar) or 7z to extract" >&2
        exit 1
    fi
    if [ ! -d "${EXTRACT_DIR}/static" ] || [ ! -d "${EXTRACT_DIR}/dynamic" ]; then
        echo "ERROR: static/ and dynamic/ not found under ${EXTRACT_DIR}" >&2
        exit 1
    fi
    rm -f "${ARCHIVE_PATH}"
    echo "  extracted: $(du -sh "${EXTRACT_DIR}" | cut -f1)"
fi

echo ""
echo "Measure time-to-ready (release build, quiet host):"
echo "  cargo bench -p samyama-examples --bench ldbc_benchmark -- \\"
echo "      --data-dir ${EXTRACT_DIR} --time-to-ready"
echo "The last stdout line is the JSON record; sf10_time_to_ready_seconds is null"
echo "unless the extract is SF10."

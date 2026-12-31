#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# PyIceberg reads the MV tables Krishiv's Iceberg MV sink wrote by row deltas (0.4 M3 item 3b): step 1 the ignored
# Rust tests write a format v2 MV table through `commit_delta` (keyed update/delete/insert, a delete only, a bag
# change) and one that a restore put back to an earlier epoch, and record Krishiv's rows and summaries; step 2
# PyIceberg reads each table and compares rows and the summary totals with its own listing of the live files. Needs
# uv and network once (PyIceberg). No Docker. Run from the repository root; OUT defaults to a fresh temporary
# directory.
set -euo pipefail
if [ -z "${OUT:-}" ]; then
    OUT="$(mktemp -d)"
    # A failed run leaves nothing behind; a directory the caller named is the caller's.
    trap 'status=$?; [ "$status" -eq 0 ] || rm -rf -- "$OUT"' EXIT
fi
OUT="$(cd "$OUT" && pwd -P)"
export KRISHIV_ICEBERG_MV_OUT="$OUT"
cargo nextest run -p krishiv-connectors-iceberg --run-ignored only -E 'test(krishiv_writes_an_mv_table_by_row_deltas) + test(krishiv_restores_a_stream_sinks_table)'
for table in deltas restore; do
    uv run --no-project --with "pyiceberg[pyarrow]==0.12.*" python -I tests/scripts/iceberg_mv_delta_readback.py \
        "$OUT/$table"
done
echo "iceberg MV row-delta readback passed; artifacts in $OUT"

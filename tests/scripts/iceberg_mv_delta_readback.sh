#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# PyIceberg reads the MV table Krishiv's Iceberg MV sink wrote by row deltas (0.4 M3 item 3b): step 1 the ignored
# Rust test writes a format v2 MV table through `commit_delta` (keyed update/delete/insert, a delete only, a bag
# change) and records Krishiv's rows and summaries; step 2 PyIceberg reads the table and compares rows and the
# summary totals with its own listing of the live files. Needs uv and network once (PyIceberg). No Docker. Run from
# the repository root; OUT defaults to a fresh temporary directory.
set -euo pipefail
OUT="${OUT:-$(mktemp -d)}"
OUT="$(cd "$OUT" && pwd -P)"
export KRISHIV_ICEBERG_MV_OUT="$OUT"
rm -rf "$OUT/wh" "$OUT/KRISHIV-MV.json" "$OUT/PYICEBERG-MV.json"
cargo nextest run -p krishiv-connectors-iceberg --run-ignored only -E 'test(krishiv_writes_an_mv_table_by_row_deltas)'
uv run --no-project --with "pyiceberg[pyarrow]==0.12.*" python -I tests/scripts/iceberg_mv_delta_readback.py "$OUT"
echo "iceberg MV row-delta readback passed; artifacts in $OUT"

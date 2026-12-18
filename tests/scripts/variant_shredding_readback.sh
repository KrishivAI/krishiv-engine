#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Krishiv writes the shredded VARIANT files of the inference goldens; Spark 4.2.0 and 4.3.0 read
# them and compare with its own files (variant_shredding_readback.scala). Needs docker; $OUT (a
# directory) receives the files.
set -euo pipefail
cd "$(dirname "$0")/../.."
OUT="${OUT:?set OUT to an empty directory}"
KRISHIV_SHREDDED_OUT="$OUT" cargo nextest run -p krishiv-io --run-ignored only -E 'test(write_shredded_files_for_spark)'
chmod -R a+rX "$OUT"
for image in \
    "apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89" \
    "apache/spark:4.3.0@sha256:3dedc5c8665a6f472e2f0a3a828207a79a30785090ef325d3af219cb90a73d63"; do
    docker run --rm \
        -v "$PWD/tests/fixtures/parquet/variant-shredding-inference:/fixtures:ro" \
        -v "$OUT:/krishiv:ro" -v "$PWD/tests/scripts:/s:ro" \
        "$image" /opt/spark/bin/spark-shell --master 'local[1]' --conf spark.ui.enabled=false \
        -i /s/variant_shredding_readback.scala
done

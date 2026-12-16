#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Write conformance of the Iceberg connector (P3-T028b, PR-53b): Krishiv writes tables, Spark 4.1.0 + Iceberg 1.12.0
# reads them and appends on top, Krishiv reads Spark's result. Needs Docker and network (the Iceberg runtime jar is
# fetched by Spark's --packages). Run from the repository root; OUT defaults to a fresh temporary directory.
set -euo pipefail
OUT="${OUT:-$(mktemp -d)}"
OUT="$(cd "$OUT" && pwd -P)"
IMAGE="${SPARK_IMAGE:-apache/spark:4.1.0}"
export KRISHIV_ICEBERG_WRITE_OUT="$OUT"
rm -rf "$OUT/wh" "$OUT/KRISHIV.json" "$OUT/READBACK.json"
cargo nextest run -p krishiv-connectors-iceberg --run-ignored only -E 'test(krishiv_writes_the_warehouse)'
# <out> is mounted at the same path: the metadata Krishiv wrote holds absolute paths.
# Maven Central did not serve the Iceberg runtime jar once (nightly 2026-12-13, attempts 1 and 2), so Spark also gets
# Google's mirror of Central (--repositories), and the run repeats (3 attempts) ONLY when Ivy could not fetch the jar.
# Any other failure, a conformance mismatch included, fails at once.
log="$OUT/spark-submit.log"
attempt=1
while :; do
    if docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:$OUT" -v /etc/passwd:/etc/passwd:ro \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit "$IMAGE" \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 \
        --repositories https://maven-central.storage-download.googleapis.com/maven2 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_iceberg_write_readback.py "$OUT" 2>&1 | tee "$log"; then
        break
    fi
    if [ "$attempt" -ge 3 ] || ! grep -qE 'unresolved dependency|download failed|Download failed|Server returned HTTP response code' "$log"; then
        exit 1
    fi
    echo "iceberg_write_conformance.sh: the Iceberg runtime jar could not be fetched (attempt $attempt of 3); retrying" >&2
    attempt=$((attempt + 1))
    sleep 10
done
cargo nextest run -p krishiv-connectors-iceberg --run-ignored only -E 'test(krishiv_agrees_with_spark_readback)'
echo "write conformance passed; artifacts in $OUT"

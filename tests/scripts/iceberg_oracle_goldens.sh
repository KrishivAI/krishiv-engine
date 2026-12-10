#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Iceberg oracle goldens (0.4 W3, IF-9): runs gen_iceberg_oracle_goldens.py under real Spark + Iceberg. Needs Docker
# and network. Usage: tests/scripts/iceberg_oracle_goldens.sh <out-dir>   (from the repository root; one run at a time)
# KEEP_WAREHOUSE=1 keeps <out>/wh (the interop readback reads it). SPARK_IMAGE and ICEBERG_RT select the oracle (defaults: the current nightly pair; the 0.4 bump is Spark 4.2).
set -euo pipefail
OUT="${1:?usage: iceberg_oracle_goldens.sh <out-dir>}"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd -P)"
IMAGE="${SPARK_IMAGE:-apache/spark:4.1.0}"
RT="${ICEBERG_RT:-org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0}"
rm -rf "$OUT/wh"
# <out> is mounted at the same path: Iceberg metadata holds absolute paths.
docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:$OUT" -v /etc/passwd:/etc/passwd:ro \
    -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit "$IMAGE" \
    --packages "$RT" --conf spark.jars.ivy=/tmp/ivy /scripts/"${GEN:-gen_iceberg_oracle_goldens.py}" "$OUT"
if [ -z "${KEEP_WAREHOUSE:-}" ]; then rm -rf "$OUT/wh"; fi
echo "wrote $OUT/summaries.json and $OUT/metadata-tables.json"

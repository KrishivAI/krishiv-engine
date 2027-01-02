#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Records gen_iceberg_rest_ddl_goldens.py (or the generator named) from real Spark + Iceberg against a throw-away Iceberg REST fixture.
# Needs Docker and network. Usage: tests/scripts/iceberg_rest_ddl_goldens.sh <out-dir> [generator.py]   (from the repository root)
# Spark 4.1.0: the Iceberg 4.1 runtime does not load on Spark 4.2.0 (IncompatibleClassChangeError on SparkView).
set -euo pipefail
OUT="${1:?usage: iceberg_rest_ddl_goldens.sh <out-dir>}"
GEN="${2:-gen_iceberg_rest_ddl_goldens.py}"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd -P)"
IMAGE="${SPARK_IMAGE:-apache/spark:4.1.0}"
RT="${ICEBERG_RT:-org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0}"
REST="${ICEBERG_REST_IMAGE:-apache/iceberg-rest-fixture:1.10.0}"
name="krishiv-test-iceberg-rest-$$"
trap 'docker rm -f "$name" >/dev/null 2>&1 || true' EXIT INT TERM
# The warehouse is mounted at the same path in both containers: Spark reads the files the catalog writes.
rm -rf "$OUT/wh" && mkdir -p "$OUT/wh"
docker run -d --rm --name "$name" --user "$(id -u)" -p 127.0.0.1::8181 -v "$OUT:$OUT" -v /etc/passwd:/etc/passwd:ro -e CATALOG_WAREHOUSE="$OUT/wh" "$REST" >/dev/null
port="$(docker port "$name" 8181/tcp | head -n1 | sed 's/.*://')"
python3 -I - "http://127.0.0.1:${port}/v1/config" <<'PY'
import sys, time, urllib.request

for _ in range(60):
    try:
        urllib.request.urlopen(sys.argv[1], timeout=2)
        sys.exit(0)
    except OSError:
        time.sleep(1)
sys.exit("the fixture did not start")
PY
# Spark shares the fixture's network namespace, so the catalog is at its own localhost.
docker run --rm --network "container:$name" --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -e ICEBERG_REST_URL=http://127.0.0.1:8181 \
    -v "$OUT:$OUT" -v /etc/passwd:/etc/passwd:ro -v "$PWD/tests/scripts:/scripts:ro" \
    --entrypoint /opt/spark/bin/spark-submit "$IMAGE" --master "local[2]" --packages "$RT" --conf spark.jars.ivy=/tmp/ivy \
    "/scripts/$GEN" "$OUT"
rm -rf "$OUT/wh"
echo "recorded into $OUT"

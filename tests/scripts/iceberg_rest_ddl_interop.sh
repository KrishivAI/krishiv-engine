#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Krishiv runs DDL and a MERGE on a throw-away Iceberg REST fixture, then real Spark + Iceberg reads the result.
# Needs Docker, network and a Rust toolchain. Usage: tests/scripts/iceberg_rest_ddl_interop.sh <work-dir>
# (from the repository root). Images and Spark versions as iceberg_rest_ddl_goldens.sh.
set -euo pipefail
OUT="${1:?usage: iceberg_rest_ddl_interop.sh <work-dir>}"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd -P)"
IMAGE="${SPARK_IMAGE:-apache/spark:4.1.0}"
RT="${ICEBERG_RT:-org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0}"
REST="${ICEBERG_REST_IMAGE:-apache/iceberg-rest-fixture:1.10.0}"
name="krishiv-test-iceberg-rest-$$"
trap 'docker rm -f "$name" >/dev/null 2>&1 || true' EXIT INT TERM
# The warehouse is at the same path on the host and in both containers: all three read and write its files.
# Both containers get the host's user names: Hadoop's login fails for a user without one (HTTP 500 at the first table).
rm -rf "$OUT/wh" && mkdir -p "$OUT/wh"
docker run -d --rm --name "$name" --user "$(id -u)" -p 127.0.0.1::8181 -v "$OUT:$OUT" -v /etc/passwd:/etc/passwd:ro -e CATALOG_WAREHOUSE="file://$OUT/wh" "$REST" >/dev/null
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
KRISHIV_ICEBERG_REST_INTEROP_URL="http://127.0.0.1:${port}" cargo nextest run -p krishiv-catalogs --features session \
    -E 'test(krishiv_ddl_on_a_real_server_for_spark_to_check)' --no-tests=fail
docker run --rm --network "container:$name" --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -e ICEBERG_REST_URL=http://127.0.0.1:8181 \
    -v "$OUT:$OUT" -v /etc/passwd:/etc/passwd:ro -v "$PWD/tests/scripts:/scripts:ro" \
    --entrypoint /opt/spark/bin/spark-submit "$IMAGE" --master "local[2]" --packages "$RT" --conf spark.jars.ivy=/tmp/ivy \
    /scripts/check_iceberg_rest_ddl_interop.py
rm -rf "$OUT/wh"

#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Writes the encrypted Iceberg tables of gen_iceberg_encryption_fixtures.py into the empty folder $1.
# $2: iceberg-spark-runtime-4.1_2.13-1.12.0.jar. Run from the repository root.
set -euo pipefail
out=$(realpath "$1")
jar=$(realpath "$2")
[ -z "$(ls -A "$out")" ] || { echo "$out is not empty" >&2; exit 1; }
passwd=$(mktemp)
trap 'rm -f "$passwd"' EXIT
echo "spark:x:$(id -u):0::/tmp:/bin/sh" >"$passwd" # Hadoop refuses a uid without a passwd entry
docker run --rm --memory 6g --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -w /tmp \
  -v "$passwd:/etc/passwd:ro" -v "$out:/wh" -v "$jar:/iceberg.jar:ro" -v "$PWD/tests/scripts:/scripts:ro" \
  --entrypoint /bin/bash apache/spark:4.1.0 -c '
    set -e
    mkdir -p /tmp/classes
    javac -cp "/iceberg.jar:/opt/spark/jars/*" -d /tmp/classes /scripts/IcebergTestKms.java
    jar cf /tmp/kms.jar -C /tmp/classes .
    /opt/spark/bin/spark-submit --driver-memory 2g --jars /iceberg.jar,/tmp/kms.jar \
      /scripts/gen_iceberg_encryption_fixtures.py'
find "$out" -name '*.crc' -delete

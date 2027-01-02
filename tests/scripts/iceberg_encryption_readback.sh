#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Spark 4.1.0 + Iceberg 1.12.0 reads the encrypted tables Krishiv writes, with Iceberg's own encryption manager: step 1
# the ignored Rust test writes them, step 2 Spark reads every snapshot and compares. Needs Docker, and network unless
# ICEBERG_JAR names iceberg-spark-runtime-4.1_2.13-1.12.0.jar. Run from the repository root; OUT defaults to a fresh
# temporary directory and must have no wh/ yet.
set -euo pipefail
OUT="${OUT:-$(mktemp -d)}"
OUT="$(cd "$OUT" && pwd -P)"
IMAGE="${SPARK_IMAGE:-apache/spark:4.1.0}"
[ ! -e "$OUT/wh" ] || { echo "$OUT/wh exists" >&2; exit 1; }
export KRISHIV_ICEBERG_ENC_OUT="$OUT"
cargo nextest run -p krishiv-connectors-iceberg --run-ignored only -E 'test(krishiv_writes_encrypted_tables)'
# <out> is mounted at the same path: the metadata holds absolute paths.
spark=(docker run --rm --memory 4g --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -w /tmp -v "$OUT:$OUT"
    -v /etc/passwd:/etc/passwd:ro -v "$PWD/tests/scripts:/scripts:ro")
if [ -z "${ICEBERG_JAR:-}" ]; then
    mkdir -p "$OUT/ivy"
    echo "pass" >"$OUT/ivy/empty.py"
    # Maven Central sometimes does not serve the jar (see iceberg_write_conformance.sh): three attempts, for the
    # download alone.
    for attempt in 1 2 3; do
        "${spark[@]}" --entrypoint /opt/spark/bin/spark-submit "$IMAGE" \
            --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 \
            --repositories https://maven-central.storage-download.googleapis.com/maven2 \
            --conf "spark.jars.ivy=$OUT/ivy" "$OUT/ivy/empty.py" && break
        [ "$attempt" -lt 3 ] || exit 1
        sleep 10
    done
    ICEBERG_JAR="$OUT/ivy/jars/org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar"
fi
"${spark[@]}" -v "$(realpath "$ICEBERG_JAR"):/iceberg.jar:ro" --entrypoint /bin/bash "$IMAGE" -c '
    set -e
    mkdir -p /tmp/classes
    javac -cp "/iceberg.jar:/opt/spark/jars/*" -d /tmp/classes \
      /scripts/IcebergTestKms.java /scripts/KrishivEncryptedTables.java
    jar cf /tmp/kms.jar -C /tmp/classes .
    exec /opt/spark/bin/spark-submit --driver-memory 2g --jars /iceberg.jar,/tmp/kms.jar \
      /scripts/check_iceberg_encryption_readback.py "$1"' readback "$OUT"
echo "encryption readback passed; artifacts in $OUT"

#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# delta-spark reads the classic checkpoints Krishiv writes itself (design 0.4-delta-own-commit, test Q6): Spark 4.2.0 +
# delta-spark 4.4.1 makes tables of writer versions 3 to 7, Krishiv writes a checkpoint of each, and both engines read
# the table from the checkpoint with the commits before it gone. Needs Docker and network (delta-spark is fetched by
# Spark's --packages). Run from the repository root; OUT, an empty directory, defaults to a fresh
# temporary one.
set -euo pipefail
OUT="${OUT:-$(mktemp -d)}"
OUT="$(cd "$OUT" && pwd -P)"
IMAGE="${SPARK_IMAGE:-apache/spark:4.2.0}"
export KRISHIV_DELTA_CP_OUT="$OUT"
if [ -n "$(ls -A "$OUT")" ]; then
    echo "$OUT is not empty" >&2
    exit 1
fi
spark() {
    # <out> is mounted at the same path, so both engines name the tables alike.
    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:$OUT" -v /etc/passwd:/etc/passwd:ro \
        -v /etc/group:/etc/group:ro -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
        "$IMAGE" --packages io.delta:delta-spark_2.13:4.4.1 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/delta_checkpoint_readback.py "$1" "$OUT"
}
spark create
cargo nextest run -p krishiv-connectors-delta --run-ignored only -E 'test(krishiv_checkpoints_spark_tables)'
spark check
echo "delta checkpoint read-back passed; artifacts in $OUT"
